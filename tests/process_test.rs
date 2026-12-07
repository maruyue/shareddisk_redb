//! A writer process and a reader process on the same device image, which is the deployment shape:
//! one host writes, the others read, and no kernel lock is shared between them.

use metadb::format::init_device;
use metadb::{Options, Store, WriteOp};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::process::Command;

/// A scratch directory on the real disk, not the VM's small tmpfs: these images are tens of
/// megabytes each, and tmpfs charges them to memory.
fn scratch() -> tempfile::TempDir {
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    tempfile::tempdir_in(home).expect("a scratch directory under HOME")
}


const ROLE: &str = "METADB_TEST_ROLE";
const DEVICE: &str = "METADB_TEST_DEVICE";
const ROUNDS: usize = 200;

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

/// The reader child: reads the hot key while the writer process overwrites it, and fails if it
/// ever sees a value no commit wrote.
fn reader_child() {
    let device = PathBuf::from(std::env::var(DEVICE).unwrap());
    let store = Store::open_reader(&options(&device)).unwrap();
    let mut seen = 0;
    while seen < ROUNDS {
        let Some(value) = store.get("t", b"hot").unwrap() else {
            continue;
        };
        let text = String::from_utf8(value).expect("a whole committed value");
        assert!(
            text.starts_with("writer-"),
            "a reader process saw a value no commit wrote: {text:?}"
        );
        seen += 1;
    }
    println!("reader-ok");
}

/// Child process entry point. Returns true when this process was a child and should exit.
fn run_as_child() -> bool {
    let Ok(role) = std::env::var(ROLE) else {
        return false;
    };
    match role.as_str() {
        "reader" => reader_child(),
        other => panic!("unknown role {other}"),
    }
    true
}

#[test]
fn a_reader_process_never_sees_a_recycled_page() {
    if run_as_child() {
        return;
    }

    let dir = scratch();
    let device = dir.path().join("meta.img");
    init(&device);

    let writer = Store::open_writer(&options(&device)).unwrap();
    writer
        .write(&[WriteOp::put("t", b"hot".to_vec(), b"writer-init".to_vec())])
        .unwrap();

    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_reader_process_never_sees_a_recycled_page",
            "--nocapture",
        ])
        .env(ROLE, "reader")
        .env(DEVICE, &device)
        .spawn()
        .expect("spawn the reader process");

    for round in 0..ROUNDS {
        writer
            .write(&[WriteOp::put(
                "t",
                b"hot".to_vec(),
                format!("writer-{round:04}").into_bytes(),
            )])
            .unwrap();
    }

    let status = child.wait_with_output().unwrap();
    assert!(
        status.status.success(),
        "the reader process failed: {status:?}"
    );
}
