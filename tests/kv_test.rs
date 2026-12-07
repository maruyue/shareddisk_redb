//! One writer and several readers on one device image.

use metadb::format::{init_device, read_lease, write_lease, WriterLease, LEASE_MAGIC};
use metadb::io::open_device;
use metadb::{Options, Store, WriteOp};
use std::fs::OpenOptions;

/// A scratch directory on the real disk, not the VM's small tmpfs: these images are tens of
/// megabytes each, and tmpfs charges them to memory.
fn scratch() -> tempfile::TempDir {
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    tempfile::tempdir_in(home).expect("a scratch directory under HOME")
}


fn device(dir: &tempfile::TempDir) -> std::path::PathBuf {
    let path = dir.path().join("meta.img");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    file.set_len(16 * 1024 * 1024).unwrap();
    init_device(&file, "node-a", 0).unwrap();
    path
}

fn options(path: &std::path::Path) -> Options {
    let mut options = Options::new(path);
    // Test images live on tmpfs, which rejects O_DIRECT.
    options.direct = false;
    options.cache_bytes = 1 << 20;
    options
}

#[test]
fn writer_writes_and_reader_reads() {
    let dir = scratch();
    let path = device(&dir);

    let writer = Store::open_writer(&options(&path)).unwrap();
    let seq = writer
        .write(&[WriteOp::put("tables", b"users".to_vec(), b"schema-v1".to_vec())])
        .unwrap();
    assert!(seq > 0, "a commit has a sequence number");

    let reader = Store::open_reader(&options(&path)).unwrap();
    assert_eq!(
        reader.get("tables", b"users").unwrap().as_deref(),
        Some(b"schema-v1".as_slice())
    );
    assert_eq!(reader.get("tables", b"missing").unwrap(), None);
    assert_eq!(reader.seq(), seq);
}

#[test]
fn a_reader_opened_first_sees_later_commits() {
    let dir = scratch();
    let path = device(&dir);

    let writer = Store::open_writer(&options(&path)).unwrap();
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v1".to_vec())])
        .unwrap();

    let reader = Store::open_reader(&options(&path)).unwrap();
    assert_eq!(reader.get("t", b"k").unwrap().as_deref(), Some(b"v1".as_slice()));

    // Every read transaction in shared-disk mode re-reads the header from the device.
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v2".to_vec())])
        .unwrap();
    assert_eq!(reader.get("t", b"k").unwrap().as_deref(), Some(b"v2".as_slice()));
}

#[test]
fn deletes_are_visible_to_readers() {
    let dir = scratch();
    let path = device(&dir);
    let writer = Store::open_writer(&options(&path)).unwrap();
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v".to_vec())])
        .unwrap();
    let reader = Store::open_reader(&options(&path)).unwrap();
    assert!(reader.get("t", b"k").unwrap().is_some());

    writer.write(&[WriteOp::delete("t", b"k".to_vec())]).unwrap();
    assert_eq!(reader.get("t", b"k").unwrap(), None);
}

#[test]
fn scan_is_ordered_and_prefixed() {
    let dir = scratch();
    let path = device(&dir);
    let writer = Store::open_writer(&options(&path)).unwrap();
    writer
        .write(&[
            WriteOp::put("partitions", b"2026/01".to_vec(), b"a".to_vec()),
            WriteOp::put("partitions", b"2026/02".to_vec(), b"b".to_vec()),
            WriteOp::put("partitions", b"2025/12".to_vec(), b"c".to_vec()),
            WriteOp::put("other", b"2026/01".to_vec(), b"d".to_vec()),
        ])
        .unwrap();

    let reader = Store::open_reader(&options(&path)).unwrap();
    let rows = reader.scan("partitions", b"2026/").unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, b"2026/01".to_vec());
    assert_eq!(rows[1].0, b"2026/02".to_vec());
}

#[test]
fn the_epoch_written_by_the_writer_is_what_the_reader_sees() {
    let dir = scratch();
    let path = device(&dir);
    let writer = Store::open_writer(&options(&path)).unwrap();
    writer.set_epoch(7).unwrap();
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v".to_vec())])
        .unwrap();
    assert_eq!(writer.epoch(), 7);
    let reader = Store::open_reader(&options(&path)).unwrap();
    assert_eq!(reader.epoch(), 7);
}

#[test]
fn a_reader_never_returns_a_recycled_page() {
    // Overwrite one key many times while a reader keeps reading it. The writer recycles pages;
    // the reader's cache may hold an older version of a page that has since been rewritten. The
    // version check must either return a value the writer really committed or retry, never a
    // torn or recycled page's contents.
    let dir = scratch();
    let path = device(&dir);
    let writer = Store::open_writer(&options(&path)).unwrap();
    let reader = Store::open_reader(&options(&path)).unwrap();

    for round in 0u64..200 {
        let value = format!("value-{round:04}");
        writer
            .write(&[WriteOp::put("t", b"k".to_vec(), value.clone().into_bytes())])
            .unwrap();
        let seen = reader.get("t", b"k").unwrap().expect("the key exists");
        let text = String::from_utf8(seen).expect("a whole committed value");
        assert!(
            text.starts_with("value-"),
            "round {round}: got a value no commit wrote: {text:?}"
        );
    }
}

#[test]
fn a_pinned_reader_keeps_reading_the_snapshot_it_pinned() {
    let dir = scratch();
    let path = device(&dir);
    let writer = Store::open_writer(&options(&path)).unwrap();
    for i in 0..64u64 {
        writer
            .write(&[WriteOp::put(
                "t",
                format!("k{i:03}").into_bytes(),
                format!("v{i:03}").into_bytes(),
            )])
            .unwrap();
    }
    let reader = Store::open_reader(&options(&path)).unwrap();
    let pinned = reader.seq();

    // A reader that reports its snapshot lets the writer hold those pages back.
    writer.set_pin_floor(pinned);
    for round in 0..50u64 {
        writer
            .write(&[WriteOp::put(
                "t",
                b"hot".to_vec(),
                format!("round-{round}").into_bytes(),
            )])
            .unwrap();
    }

    // The pinned reader can still read the table it saw, without a single expiry.
    for i in 0..64u64 {
        let value = reader.get("t", format!("k{i:03}").as_bytes()).unwrap();
        assert_eq!(value, Some(format!("v{i:03}").into_bytes()));
    }
}

#[test]
fn a_lease_round_trips_and_expires() {
    let dir = scratch();
    let path = device(&dir);
    let file = open_device(&path, false).unwrap();
    assert!(read_lease(&file).unwrap().is_none());

    let lease = WriterLease {
        magic: LEASE_MAGIC.to_string(),
        epoch: 3,
        writer_id: "node-a".into(),
        writer_addr: "http://10.0.0.1:9100".into(),
        expires_ms: 1_000,
    };
    write_lease(&file, &lease).unwrap();
    let read = read_lease(&file).unwrap().unwrap();
    assert_eq!(read.epoch, 3);
    assert!(!read.is_expired(999));
    assert!(read.is_expired(1_000));
}
