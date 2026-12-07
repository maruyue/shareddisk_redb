//! What the writer and its readers exchange: the snapshot a reader reads at, and the pin that
//! keeps its pages alive.
//!
//! A reader that attaches gets the writer's current [`Snapshot`] and installs it. Every tick it
//! reports the snapshot it is still using, and gets the newest one back. The writer keeps one pin
//! per reader and holds page reclamation at the oldest of them, so the snapshot a reader is
//! reading cannot be recycled under it. A reader that stops reporting loses its pin after the
//! TTL; when it comes back it attaches again and installs a fresh snapshot.
//!
//! This is the protocol. The transport is a trait, so the same code serves an in-process test and
//! a network peer.

use crate::{Snapshot, Store};
use anyhow::{Result, bail};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy)]
struct Pin {
    /// The snapshot sequence number the reader says it is still reading at.
    retained_seq: u64,
    seen_ms: u64,
}

/// The writer side: hands out snapshots and holds pages back for the readers using them.
pub struct Leader {
    store: std::sync::Arc<Store>,
    pins: Mutex<HashMap<String, Pin>>,
    ttl_ms: u64,
}

impl Leader {
    pub fn new(store: std::sync::Arc<Store>, ttl_ms: u64) -> Self {
        Self {
            store,
            pins: Mutex::new(HashMap::new()),
            ttl_ms,
        }
    }

    /// A reader connected: give it the snapshot to start from, and a pin for it.
    pub fn connect(&self, node_id: &str) -> Result<Snapshot> {
        let snapshot = self.store.snapshot()?;
        self.pin(node_id, snapshot.transaction_id);
        Ok(snapshot)
    }

    /// A reader's periodic report: here is what I am still using, send me the newest.
    pub fn heartbeat(&self, node_id: &str, retained_seq: u64) -> Result<Snapshot> {
        self.pin(node_id, retained_seq);
        let snapshot = self.store.snapshot()?;
        if snapshot.transaction_id < retained_seq {
            bail!(
                "reader {node_id} reports snapshot {retained_seq}, but the writer is at {}",
                snapshot.transaction_id
            );
        }
        Ok(snapshot)
    }

    /// Drops pins that have gone quiet and moves the writer's reclamation floor to the oldest
    /// pin that is left. Call it on a timer as well as from the two entry points above.
    pub fn reap(&self) -> u64 {
        let now = now_ms();
        let mut pins = self.pins.lock().unwrap();
        pins.retain(|_, pin| now.saturating_sub(pin.seen_ms) < self.ttl_ms);
        let floor = pins.values().map(|pin| pin.retained_seq).min().unwrap_or(0);
        drop(pins);
        // A floor of zero means nothing is pinned: the writer may reclaim everything.
        self.store.set_pin_floor(floor);
        floor
    }

    /// The sequence number the writer is currently holding pages at, zero when nothing is pinned.
    pub fn floor(&self) -> u64 {
        self.store.pin_floor()
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        self.store.snapshot()
    }

    fn pin(&self, node_id: &str, retained_seq: u64) {
        let mut pins = self.pins.lock().unwrap();
        pins.insert(
            node_id.to_string(),
            Pin {
                retained_seq,
                seen_ms: now_ms(),
            },
        );
        let floor = pins.values().map(|pin| pin.retained_seq).min().unwrap_or(0);
        drop(pins);
        self.store.set_pin_floor(floor);
    }
}

/// The reader side: attach once, then tick.
pub struct Follower {
    store: std::sync::Arc<Store>,
    node_id: String,
    /// The snapshot this reader last installed.
    installed: u64,
}

impl Follower {
    /// Connects and installs the snapshot the writer hands out. Until this succeeds the reader
    /// must not read: it has no snapshot, and the one on the device may be mid-publish.
    pub fn attach(store: std::sync::Arc<Store>, node_id: &str, leader: &Leader) -> Result<Self> {
        let snapshot = leader.connect(node_id)?;
        store.install_snapshot(snapshot)?;
        Ok(Self {
            store,
            node_id: node_id.to_string(),
            installed: snapshot.transaction_id,
        })
    }

    /// Reports what this reader is still using, and installs a newer snapshot if the writer has
    /// one. Returns whether it advanced.
    pub fn tick(&mut self, leader: &Leader) -> Result<bool> {
        let snapshot = leader.heartbeat(&self.node_id, self.installed)?;
        if snapshot.transaction_id <= self.installed {
            return Ok(false);
        }
        self.store.install_snapshot(snapshot)?;
        self.installed = snapshot.transaction_id;
        Ok(true)
    }

    pub fn installed(&self) -> u64 {
        self.installed
    }

    pub fn store(&self) -> &std::sync::Arc<Store> {
        &self.store
    }
}
