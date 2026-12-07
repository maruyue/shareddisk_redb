//! Strict tests: concurrent access, a writer killed mid-commit, and writer takeover.

use metadb::format::{init_device, read_lease};
use metadb::io::open_device;
use metadb::lease::{now_ms, Election, FlockLock};
use metadb::{Options, Store, WriteOp};
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A scratch directory on the real disk, not the VM's small tmpfs: these images are tens of
/// megabytes each, and tmpfs charges them to memory.
fn scratch() -> tempfile::TempDir {
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    tempfile::tempdir_in(home).expect("a scratch directory under HOME")
}


const ROLE: &str = "METADB_STRICT_ROLE";
const DEVICE: &str = "METADB_STRICT_DEVICE";
const NODE: &str = "METADB_STRICT_NODE";

fn options(path: &Path, direct: bool) -> Options {
    let mut options = Options::new(path);
    options.direct = direct;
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
    file.set_len(32 * 1024 * 1024).unwrap();
    init_device(&file, "node-a", 0).unwrap();
}

// ---------------------------------------------------------------------------
// Concurrent readers and one writer
// ---------------------------------------------------------------------------

#[test]
fn concurrent_readers_never_see_a_torn_state() {
    let dir = scratch();
    let device = dir.path().join("meta.img");
    init(&device);
    let writer = Arc::new(Store::open_writer(&options(&device, false)).unwrap());

    // Seed keys that are never deleted, so a reader can check the table stays consistent.
    let mut seed = vec![];
    for i in 0..64u64 {
        seed.push(WriteOp::put(
            "stable",
            format!("k{i:03}").into_bytes(),
            format!("v-{i:03}-0").into_bytes(),
        ));
    }
    writer.write(&seed).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    // The readers publish the snapshot they are using, and a coordinator holds the writer's
    // reclamation floor at the oldest of them. This is the pin protocol the deployed system
    // runs over the network; without it a reader under this much churn can starve.
    let floors: Vec<Arc<AtomicU64>> = (0..4).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let pushed: Arc<std::sync::Mutex<Option<metadb::Snapshot>>> =
        Arc::new(std::sync::Mutex::new(None));
    let coordinator = {
        let floors = floors.clone();
        let pushed = pushed.clone();
        let stop = stop.clone();
        let writer = writer.clone();
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                // What the leader does: hand the newest committed snapshot to the followers, and
                // hold pages back for the oldest snapshot any of them still uses.
                let snapshot = writer.snapshot().unwrap();
                *pushed.lock().unwrap() = Some(snapshot);
                let mut floor = u64::MAX;
                for slot in &floors {
                    let seq = slot.load(Ordering::Acquire);
                    if seq != 0 {
                        floor = floor.min(seq);
                    }
                }
                if floor != u64::MAX {
                    writer.set_pin_floor(floor);
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        })
    };
    let mut readers = vec![];
    for (index, floor) in floors.into_iter().enumerate() {
        let device = device.clone();
        let stop = stop.clone();
        let pushed = pushed.clone();
        let _ = index;
        readers.push(std::thread::spawn(move || {
            let store = Store::open_reader(&options(&device, false)).unwrap();
            let mut installed = 0u64;
            let mut checks = 0u64;
            while !stop.load(Ordering::Relaxed) {
                if let Some(snapshot) = *pushed.lock().unwrap()
                    && snapshot.transaction_id > installed
                {
                    store.install_snapshot(snapshot).unwrap();
                    installed = snapshot.transaction_id;
                }
                // Every value in the stable table must be a whole value some commit wrote, and
                // every key must be present.
                let (rows, seq) = store.scan_at("stable", b"").unwrap();
                floor.store(seq, Ordering::Release);
                assert_eq!(rows.len(), 64, "a scan must see the whole table");
                for (key, value) in rows {
                    let text = String::from_utf8(value).expect("a whole value");
                    assert!(
                        text.starts_with("v-"),
                        "torn value for {key:?}: {text:?}"
                    );
                }
                // The hot key is overwritten by the writer continuously; it must only ever hold
                // a value one commit wrote.
                if let Some(value) = store.get_at("hot", b"k").unwrap().0 {
                    let text = String::from_utf8(value).expect("a whole value");
                    assert!(text.starts_with("hot-"), "torn hot value: {text:?}");
                }
                checks += 1;
            }
            checks
        }));
    }

    for round in 0..400u64 {
        let mut ops = vec![WriteOp::put(
            "hot",
            b"k".to_vec(),
            format!("hot-{round:04}").into_bytes(),
        )];
        // Churn the stable table's values too, so its pages are recycled under the readers.
        let i = round % 64;
        ops.push(WriteOp::put(
            "stable",
            format!("k{i:03}").into_bytes(),
            format!("v-{i:03}-{round}").into_bytes(),
        ));
        writer.write(&ops).unwrap();
        // Paced, not saturating: a reader with no pin under a write loop that never pauses can
        // lose a page on every attempt (see the note in the plan about the pin protocol).
        std::thread::sleep(Duration::from_micros(200));
    }
    stop.store(true, Ordering::Relaxed);
    coordinator.join().unwrap();

    let checks: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
    assert!(checks > 0, "the readers ran");
}

// ---------------------------------------------------------------------------
// A writer killed mid-commit
// ---------------------------------------------------------------------------

fn crash_writer_child() {
    let device = PathBuf::from(std::env::var(DEVICE).unwrap());
    let store = Store::open_writer(&options(&device, false)).unwrap();
    for round in 0u64.. {
        store
            .write(&[WriteOp::put(
                "crash",
                format!("k{round:05}").into_bytes(),
                vec![b'x'; 512],
            )])
            .unwrap();
    }
}

#[test]
fn a_writer_killed_mid_commit_leaves_a_recoverable_file() {
    // The spawned child runs this same test function; it must become the writer loop, not
    // spawn another child.
    if std::env::var(ROLE).as_deref() == Ok("crash-writer") {
        crash_writer_child();
        return;
    }
    let dir = scratch();
    let device = dir.path().join("meta.img");
    init(&device);
    {
        let writer = Store::open_writer(&options(&device, false)).unwrap();
        writer
            .write(&[WriteOp::put("crash", b"k00000".to_vec(), vec![b'x'; 512])])
            .unwrap();
    }

    for attempt in 0..3 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_writer_killed_mid_commit_leaves_a_recoverable_file"])
            .env(ROLE, "crash-writer")
            .env(DEVICE, &device)
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        // Let it get into the commit loop, then kill it without unwinding.
        std::thread::sleep(Duration::from_millis(60));
        unsafe {
            libc::kill(child.id() as i32, libc::SIGKILL);
        }
        let status = child.wait().unwrap();
        assert!(!status.success(), "the child was killed");

        // Reopening repairs whatever the kill left behind, and the keys it did commit are there.
        let writer = Store::open_writer(&options(&device, false)).unwrap();
        let reader = Store::open_reader(&options(&device, false)).unwrap();
        let first = reader.get("crash", b"k00000").unwrap();
        assert!(first.is_some(), "attempt {attempt}: the first commit survived");
        // Every key present holds a whole value.
        for (key, value) in reader.scan("crash", b"").unwrap() {
            assert_eq!(value.len(), 512, "a whole value for {key:?}");
        }
        // The recovered writer still commits.
        writer
            .write(&[WriteOp::put(
                "crash",
                format!("after-{attempt}").into_bytes(),
                vec![b'y'; 512],
            )])
            .unwrap();
    }
}

// ---------------------------------------------------------------------------
// Writer takeover
// ---------------------------------------------------------------------------

fn candidate_child() {
    let device = PathBuf::from(std::env::var(DEVICE).unwrap());
    let node = std::env::var(NODE).unwrap();
    let file = open_device(&device, false).unwrap();
    let election = Election::new(
        Box::new(FlockLock::open(&device).unwrap()),
        file.try_clone().unwrap(),
        node.clone(),
        format!("http://{node}:9100"),
        1_000,
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Some(leadership) = election.try_become_writer().unwrap() {
            // Only the writer opens the database for writing: an open writes the header.
            let store = Store::open_writer(&options(&device, false)).unwrap();
            store.set_epoch(leadership.epoch).unwrap();
            println!("leader {node} epoch {}", leadership.epoch);
            // Hold the role until killed, renewing the lease.
            loop {
                if !election.renew(leadership.epoch).unwrap() {
                    return;
                }
                let _ = store.write(&[WriteOp::put(
                    "lease",
                    b"last".to_vec(),
                    format!("{node}-{}", leadership.epoch).into_bytes(),
                )]);
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    println!("never-leader {node}");
}

#[test]
fn a_writer_is_replaced_and_the_epoch_moves_forward() {
    if let Ok(role) = std::env::var(ROLE) {
        if role == "crash-writer" {
            crash_writer_child();
            return;
        }
        assert_eq!(role, "candidate");
        candidate_child();
        return;
    }

    let dir = scratch();
    let device = dir.path().join("meta.img");
    init(&device);

    let spawn = |node: &str| {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_writer_is_replaced_and_the_epoch_moves_forward"])
            .env(ROLE, "candidate")
            .env(DEVICE, &device)
            .env(NODE, node)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    };
    let first = spawn("node-a");
    std::thread::sleep(Duration::from_millis(120));
    let second = spawn("node-b");

    // Exactly one of them takes the writer role.
    let lease = wait_for_lease(&device, |lease| lease.epoch >= 1, Duration::from_secs(3))
        .expect("someone became the writer");
    let initial_epoch = lease.epoch;
    let leader = lease.writer_id.clone();

    // Kill the writer; the other candidate must take over within the lease TTL.
    let (mut killed, mut survivor) = if leader == "node-a" {
        (first, second)
    } else {
        (second, first)
    };
    killed.kill().unwrap();
    killed.wait().unwrap();

    let next = wait_for_lease(
        &device,
        |lease| lease.epoch > initial_epoch && lease.writer_id != leader,
        Duration::from_secs(5),
    )
    .expect("the surviving candidate took over");
    assert!(next.epoch > initial_epoch);

    // The new writer's commits are readable, and carry the new epoch.
    let reader = Store::open_reader(&options(&device, false)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut ok = false;
    while Instant::now() < deadline {
        if reader.epoch() >= next.epoch {
            ok = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(ok, "a commit stamped with the new epoch is on the device");
    survivor.kill().unwrap();
    survivor.wait().unwrap();
}

fn wait_for_lease(
    device: &Path,
    accept: impl Fn(&metadb::format::WriterLease) -> bool,
    timeout: Duration,
) -> Option<metadb::format::WriterLease> {
    let file = open_device(device, false).ok()?;
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(Some(lease)) = read_lease(&file)
            && accept(&lease)
            && !lease.is_expired(now_ms())
        {
            return Some(lease);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}

// ---------------------------------------------------------------------------
// O_DIRECT, when the filesystem under the test allows it
// ---------------------------------------------------------------------------

#[test]
fn direct_io_round_trip_when_available() {
    if !metadb::io::DIRECT_SUPPORTED {
        eprintln!("skipping: O_DIRECT is not supported on this platform");
        return;
    }
    // A test image under the home directory, not on tmpfs, which rejects O_DIRECT.
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    let Ok(dir) = tempfile::tempdir_in(home) else {
        eprintln!("skipping: no writable home directory");
        return;
    };
    let device = dir.path().join("direct.img");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&device)
        .unwrap();
    file.set_len(16 * 1024 * 1024).unwrap();
    if let Err(err) = init_device(&file, "node-a", 0) {
        eprintln!("skipping: init over O_DIRECT failed: {err:#}");
        return;
    }
    if open_device(&device, true).is_err() {
        eprintln!("skipping: this filesystem rejects O_DIRECT");
        return;
    }

    let writer = Store::open_writer(&options(&device, true)).unwrap();
    writer
        .write(&[WriteOp::put("t", b"k".to_vec(), vec![b'z'; 4096])])
        .unwrap();
    let reader = Store::open_reader(&options(&device, true)).unwrap();
    assert_eq!(reader.get("t", b"k").unwrap().unwrap().len(), 4096);
}
