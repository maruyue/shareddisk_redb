//! End-to-end over HTTP: two node processes on one device. A write sent to the reader is
//! forwarded to the writer, and when the writer is killed the reader takes over.

use metadb::format::init_device;
use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn scratch() -> tempfile::TempDir {
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    tempfile::tempdir_in(home).expect("a scratch directory under HOME")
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

fn binary() -> PathBuf {
    // The test binary lives in target/debug/deps; the node binary is one directory up.
    let mut path = std::env::current_exe().unwrap();
    path.pop();
    if path.ends_with("deps") {
        path.pop();
    }
    path.join("metadb")
}

struct Node {
    child: Child,
    addr: String,
}

impl Node {
    fn start(id: &str, port: u16, device: &Path) -> Self {
        let addr = format!("http://127.0.0.1:{port}");
        let child = Command::new(binary())
            .args([
                "serve",
                "--node-id",
                id,
                "--listen",
                &format!("127.0.0.1:{port}"),
                "--advertise",
                &addr,
                "--device",
                device.to_str().unwrap(),
                "--lease-ttl-ms",
                "1000",
                "--tick-ms",
                "50",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn metadb");
        Self { child, addr }
    }

    fn status(&self) -> Option<serde_json::Value> {
        let response = reqwest::blocking::get(format!("{}/cluster/status", self.addr)).ok()?;
        response.json().ok()
    }

    fn wait_for<F: Fn(&serde_json::Value) -> bool>(&self, what: &str, accept: F) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Some(status) = self.status()
                && accept(&status)
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("{}: {what} did not happen", self.addr);
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn put(node: &Node, table: &str, key: &str, value: &[u8]) -> reqwest::blocking::Response {
    reqwest::blocking::Client::new()
        .put(format!("{}/kv/{table}/{key}", node.addr))
        .body(value.to_vec())
        .send()
        .unwrap()
}

fn get(node: &Node, table: &str, key: &str) -> Option<Vec<u8>> {
    reqwest::blocking::Client::new()
        .get(format!("{}/kv/{table}/{key}", node.addr))
        .send()
        .unwrap()
        .json()
        .unwrap()
}

#[test]
fn a_write_sent_to_a_reader_is_forwarded_and_the_reader_takes_over() {
    assert!(binary().exists(), "the metadb binary was not built");

    let dir = scratch();
    let device = dir.path().join("meta.img");
    init(&device);

    let writer = Node::start("node-a", 19101, &device);
    writer.wait_for("writer role", |status| status["role"] == "writer");
    assert!(put(&writer, "t", "k", b"v1").status().is_success());

    let reader = Node::start("node-b", 19102, &device);
    reader.wait_for("attached as a reader", |status| {
        status["role"] == "reader" && status["attached"] == true
    });

    // A write sent to the reader is forwarded to the writer, and lands.
    let response = put(&reader, "t", "k2", b"from-reader");
    assert!(response.status().is_success());
    let ack: serde_json::Value = response.json().unwrap();
    assert_eq!(ack["forwarded"], true);
    assert_eq!(ack["node"], "node-a");

    // The new key is visible on both nodes, once the reader's heartbeat picks up the commit.
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if reader.status().is_some() && get(&reader, "t", "k2").as_deref() == Some(b"from-reader") {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(get(&reader, "t", "k2").as_deref(), Some(b"from-reader".as_slice()));
    assert_eq!(get(&writer, "t", "k2").as_deref(), Some(b"from-reader".as_slice()));
    assert_eq!(get(&writer, "t", "k").as_deref(), Some(b"v1".as_slice()));

    // Kill the writer; the reader must take over within the lease TTL and keep accepting writes.
    drop(writer);
    reader.wait_for("writer role", |status| status["role"] == "writer");
    let response = put(&reader, "t", "k3", b"after-takeover");
    assert!(
        response.status().is_success(),
        "a write after takeover failed: {}",
        response.status()
    );
    assert_eq!(
        get(&reader, "t", "k3").as_deref(),
        Some(b"after-takeover".as_slice())
    );
    // What the old writer committed is still there.
    assert_eq!(get(&reader, "t", "k").as_deref(), Some(b"v1".as_slice()));
    assert_eq!(
        get(&reader, "t", "k2").as_deref(),
        Some(b"from-reader".as_slice())
    );
}
