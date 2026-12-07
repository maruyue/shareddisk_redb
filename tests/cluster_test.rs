//! The writer/reader protocol: attach hands out a snapshot, heartbeats move it forward, and the
//! writer holds pages back for whatever a reader says it is still using.

use metadb::cluster::{Follower, Leader};
use metadb::format::init_device;
use metadb::{Options, Store, WriteOp};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

fn scratch() -> tempfile::TempDir {
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    tempfile::tempdir_in(home).expect("a scratch directory under HOME")
}

fn options(path: &Path) -> Options {
    let mut options = Options::new(path);
    options.direct = false;
    options.cache_bytes = 1 << 20;
    options
}

fn init(path: &Path) {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .unwrap();
    file.set_len(16 * 1024 * 1024).unwrap();
    init_device(&file, "node-a", 0).unwrap();
}

fn setup() -> (tempfile::TempDir, PathBuf, Arc<Store>) {
    let dir = scratch();
    let device = dir.path().join("meta.img");
    init(&device);
    let writer = Arc::new(Store::open_writer(&options(&device)).unwrap());
    (dir, device, writer)
}

#[test]
fn attaching_hands_the_follower_a_snapshot_it_can_read() {
    let (_dir, device, writer) = setup();
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"before-attach".to_vec())])
        .unwrap();

    let leader = Leader::new(writer.clone(), 1_000);
    let reader = Arc::new(Store::open_reader(&options(&device)).unwrap());
    let follower = Follower::attach(reader.clone(), "node-b", &leader).unwrap();

    assert_eq!(
        reader.get("t", b"k").unwrap().as_deref(),
        Some(b"before-attach".as_slice())
    );
    // The writer is holding pages back for this reader's snapshot.
    assert_eq!(leader.floor(), follower.installed());
}

#[test]
fn a_follower_before_any_commit_reads_an_empty_database() {
    let (_dir, device, writer) = setup();
    let leader = Leader::new(writer.clone(), 1_000);
    let reader = Arc::new(Store::open_reader(&options(&device)).unwrap());

    // No commit has happened: the snapshot names no root, and reads see an empty store.
    let mut follower = Follower::attach(reader.clone(), "node-b", &leader).unwrap();
    assert_eq!(reader.get("t", b"k").unwrap(), None);
    assert!(reader.scan("t", b"").unwrap().is_empty());

    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v".to_vec())])
        .unwrap();
    assert!(follower.tick(&leader).unwrap(), "the tick returns a newer snapshot");
    assert_eq!(reader.get("t", b"k").unwrap().as_deref(), Some(b"v".as_slice()));
}

#[test]
fn heartbeats_move_the_follower_forward() {
    let (_dir, device, writer) = setup();
    let leader = Leader::new(writer.clone(), 1_000);
    let reader = Arc::new(Store::open_reader(&options(&device)).unwrap());
    let mut follower = Follower::attach(reader.clone(), "node-b", &leader).unwrap();

    for round in 0..20u64 {
        writer
            .write(&[WriteOp::put(
                "t",
                b"k".to_vec(),
                format!("v{round}").into_bytes(),
            )])
            .unwrap();
        follower.tick(&leader).unwrap();
        assert_eq!(
            reader.get("t", b"k").unwrap(),
            Some(format!("v{round}").into_bytes()),
            "round {round}"
        );
    }
}

#[test]
fn a_pinned_follower_reads_through_heavy_churn() {
    let (_dir, device, writer) = setup();
    for i in 0..64u64 {
        writer
            .write(&[WriteOp::put(
                "stable",
                format!("k{i:03}").into_bytes(),
                format!("v{i:03}").into_bytes(),
            )])
            .unwrap();
    }
    let leader = Leader::new(writer.clone(), 5_000);
    let reader = Arc::new(Store::open_reader(&options(&device)).unwrap());
    let mut follower = Follower::attach(reader.clone(), "node-b", &leader).unwrap();

    for round in 0..200u64 {
        writer
            .write(&[
                WriteOp::put(
                    "hot",
                    b"k".to_vec(),
                    format!("hot-{round:04}").into_bytes(),
                ),
                // Churn the stable table too, so its pages would be recycled without the pin.
                WriteOp::put(
                    "stable",
                    format!("k{:03}", round % 64).into_bytes(),
                    format!("v-{round}").into_bytes(),
                ),
            ])
            .unwrap();
        follower.tick(&leader).unwrap();
        let rows = reader.scan("stable", b"").unwrap();
        assert_eq!(rows.len(), 64);
        for (_, value) in rows {
            let text = String::from_utf8(value).expect("a whole value");
            assert!(text.starts_with('v'), "torn value: {text:?}");
        }
    }
}

#[test]
fn a_quiet_follower_loses_its_pin_and_reattaches() {
    let (_dir, device, writer) = setup();
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v1".to_vec())])
        .unwrap();
    let leader = Leader::new(writer.clone(), 50);
    let reader = Arc::new(Store::open_reader(&options(&device)).unwrap());
    let _follower = Follower::attach(reader.clone(), "node-b", &leader).unwrap();
    assert!(leader.floor() > 0);

    // The reader stops reporting. Once its pin expires the writer may reclaim again.
    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(leader.reap(), 0, "the quiet reader's pin was dropped");
    assert_eq!(leader.floor(), 0);

    // It comes back: attach hands it a fresh snapshot and it reads correctly.
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v2".to_vec())])
        .unwrap();
    let mut again = Follower::attach(reader.clone(), "node-b", &leader).unwrap();
    assert_eq!(reader.get("t", b"k").unwrap().as_deref(), Some(b"v2".as_slice()));
    // Ticking again is a no-op for the snapshot, but keeps the pin alive.
    assert!(!again.tick(&leader).unwrap());
}

#[test]
fn the_floor_is_the_oldest_snapshot_in_use() {
    let (_dir, device, writer) = setup();
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), b"v1".to_vec())])
        .unwrap();
    let leader = Leader::new(writer.clone(), 5_000);
    let r1 = Arc::new(Store::open_reader(&options(&device)).unwrap());
    let r2 = Arc::new(Store::open_reader(&options(&device)).unwrap());
    let slow = Follower::attach(r1.clone(), "slow", &leader).unwrap();
    let mut fast = Follower::attach(r2.clone(), "fast", &leader).unwrap();

    for round in 0..10u64 {
        writer
            .write(&[WriteOp::put(
                "t",
                b"k".to_vec(),
                format!("v{round}").into_bytes(),
            )])
            .unwrap();
        fast.tick(&leader).unwrap();
    }
    // The slow reader never ticked, so the floor still names its snapshot.
    assert_eq!(leader.floor(), slow.installed());
}
