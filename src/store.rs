//! The key-value store: one writer, any number of readers, on a shared device.
//!
//! Keys are grouped into named tables. A table name and a key are joined into one redb key
//! (`table`, `0x00`, `key`), so the whole store is one B-tree: a scan over a table is one
//! contiguous range, and no dynamic table creation is needed.
//!
//! A writer commits through redb's normal path: pages first, header last, one fsync. A reader
//! opens the same device read-only with redb's shared-disk mode: every read transaction starts
//! from the header currently on the device, and every page it reads is checked against the
//! version its parent names. A page recycled under the reader surfaces as
//! [`redb::StorageError::SnapshotExpired`] and the operation retries from a fresh header.

use anyhow::{Context, Result, bail};
use redb::{
    Database, Error, ReadOnlyDatabase, ReadableDatabase, ReadableTable, StorageError,
    TableDefinition,
};
use std::path::{Path, PathBuf};

use crate::backend::BlockDeviceBackend;
use crate::format::{read_superblock, REDB_DATA_START_BLOCK, REDB_HEADER_BLOCK};
use crate::io::{device_size, open_device};

const KV: TableDefinition<&[u8], &[u8]> = TableDefinition::new("kv");

/// Key-value pairs returned by a scan.
pub type Rows = Vec<(Vec<u8>, Vec<u8>)>;
const KEY_SEPARATOR: u8 = 0;

/// How often a reader retries an operation that hit a recycled page before giving up.
// Each retry starts a fresh read transaction at the newest header. Under continuous writes a
// reader can lose a page on every attempt, so the budget is generous; a handle that needs more
// than this is reading a table that is churning faster than it can scan it.
const READ_RETRIES: usize = 32;

#[derive(Debug, Clone)]
pub struct Options {
    pub device: PathBuf,
    /// Bypass the page cache. Required on a shared device: a local page cache would otherwise
    /// serve pages another host has rewritten.
    pub direct: bool,
    /// Page cache for reads, and read cache plus write buffer for a writer.
    pub cache_bytes: usize,
}

impl Options {
    pub fn new(device: impl Into<PathBuf>) -> Self {
        Self {
            device: device.into(),
            direct: crate::io::DIRECT_SUPPORTED,
            cache_bytes: 1024 * 1024 * 1024,
        }
    }
}

pub struct Store {
    inner: Inner,
    device: PathBuf,
}

enum Inner {
    Writer(Database),
    Reader(ReadOnlyDatabase),
}

fn backend(device: &Path, direct: bool) -> Result<BlockDeviceBackend> {
    let file = open_device(device, direct)?;
    let size = device_size(&file)?;
    BlockDeviceBackend::open(file, REDB_HEADER_BLOCK, REDB_DATA_START_BLOCK, size)
        .with_context(|| format!("opening the database region of {}", device.display()))
}

impl Store {
    /// Opens the device for writing, creating the database if the device is empty. Only the node
    /// holding the writer lock may call this: nothing in redb prevents a second writer.
    pub fn open_writer(options: &Options) -> Result<Self> {
        let superblock = read_superblock(&open_device(&options.device, options.direct)?)?;
        let _ = superblock;
        let db = Database::builder()
            .set_concurrency_mode(redb::ConcurrencyMode::SharedDisk)
            .set_cache_size(options.cache_bytes)
            .create_with_backend(backend(&options.device, options.direct)?)
            .with_context(|| format!("opening {} as the writer", options.device.display()))?;
        Ok(Self {
            inner: Inner::Writer(db),
            device: options.device.clone(),
        })
    }

    /// Opens the device for reading. Any number of nodes may do this beside the writer.
    pub fn open_reader(options: &Options) -> Result<Self> {
        let _ = read_superblock(&open_device(&options.device, options.direct)?)?;
        let db = Database::builder()
            .set_concurrency_mode(redb::ConcurrencyMode::SharedDisk)
            .set_cache_size(options.cache_bytes)
            .open_read_only_with_backend(backend(&options.device, options.direct)?)
            .with_context(|| format!("opening {} as a reader", options.device.display()))?;
        Ok(Self {
            inner: Inner::Reader(db),
            device: options.device.clone(),
        })
    }

    pub fn is_writer(&self) -> bool {
        matches!(self.inner, Inner::Writer(_))
    }

    pub fn device(&self) -> &Path {
        &self.device
    }

    /// The commit the writer last published, to hand to readers on other nodes. Only valid
    /// after a commit: every page it references is durable by then.
    pub fn snapshot(&self) -> Result<redb::Snapshot> {
        match &self.inner {
            Inner::Writer(db) => Ok(db.snapshot()),
            Inner::Reader(_) => bail!("a reader has no snapshot of its own to hand out"),
        }
    }

    /// Reads at `snapshot` from now on, instead of at the header on the device. The writer only
    /// sends one after the commit it names is durable, so its pages cannot be missing; and
    /// because the writer holds those pages back while the pin names this snapshot, they cannot
    /// be recycled under it either.
    pub fn install_snapshot(&self, snapshot: redb::Snapshot) -> Result<()> {
        match &self.inner {
            Inner::Reader(db) => {
                db.install_snapshot(snapshot);
                Ok(())
            }
            Inner::Writer(_) => bail!("only a reader installs snapshots"),
        }
    }

    /// Stamps the writer election epoch into every commit this store makes.
    pub fn set_epoch(&self, epoch: u64) -> Result<()> {
        match &self.inner {
            Inner::Writer(db) => {
                db.set_epoch(epoch);
                Ok(())
            }
            Inner::Reader(_) => bail!("a reader has no epoch to set"),
        }
    }

    /// The epoch of the commit the device currently publishes.
    pub fn epoch(&self) -> u64 {
        match &self.inner {
            Inner::Writer(db) => db.epoch(),
            Inner::Reader(db) => db.epoch(),
        }
    }

    /// Holds pages at or above `seq` back from recycling, for a reader that is using that
    /// snapshot. Zero clears the pin. Ignored by a reader: only the writer reclaims pages.
    /// The sequence number the writer currently holds pages at; zero when nothing is pinned.
    pub fn pin_floor(&self) -> u64 {
        match &self.inner {
            Inner::Writer(db) => db.pin_floor(),
            Inner::Reader(_) => 0,
        }
    }

    pub fn set_pin_floor(&self, seq: u64) {
        if let Inner::Writer(db) = &self.inner {
            db.set_pin_floor(seq);
        }
    }

    pub fn get(&self, table: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.get_at(table, key)?.0)
    }

    /// Reads a key, and reports the snapshot it was read at. A reader tells the writer that
    /// sequence number so the pages it may still use are not recycled (see `set_pin_floor`).
    pub fn get_at(&self, table: &str, key: &[u8]) -> Result<(Option<Vec<u8>>, u64)> {
        let composite = composite_key(table, key);
        self.with_retry(|| {
            let txn = self.begin_read()?;
            let seq = txn.commit_seq();
            let Ok(table) = txn.open_table(KV) else {
                return Ok((None, seq));
            };
            Ok((
                table
                    .get(composite.as_slice())?
                    .map(|guard| guard.value().to_vec()),
                seq,
            ))
        })
    }

    pub fn scan(&self, table: &str, prefix: &[u8]) -> Result<Rows> {
        Ok(self.scan_at(table, prefix)?.0)
    }

    /// Scans a table prefix, and reports the snapshot it was read at.
    pub fn scan_at(&self, table: &str, prefix: &[u8]) -> Result<(Rows, u64)> {
        let start = composite_key(table, prefix);
        let mut end = start.clone();
        end.extend_from_slice(&[0xFF]);
        self.with_retry(|| {
            let txn = self.begin_read()?;
            let seq = txn.commit_seq();
            let Ok(table) = txn.open_table(KV) else {
                return Ok((Vec::new(), seq));
            };
            let mut out = vec![];
            for entry in table.range(start.as_slice()..end.as_slice())? {
                let (k, v) = entry?;
                let raw = k.value();
                if let Some(key) = strip_composite(raw, table_name_len(&start)) {
                    out.push((key.to_vec(), v.value().to_vec()));
                }
            }
            Ok((out, seq))
        })
    }

    /// Applies a batch of puts and deletes in one commit, and returns the commit's sequence
    /// number. The whole batch becomes visible at once.
    pub fn write(&self, ops: &[WriteOp]) -> Result<u64> {
        let db = match &self.inner {
            Inner::Writer(db) => db,
            Inner::Reader(_) => bail!("this handle is a reader; forward the write to the writer"),
        };
        let txn = db.begin_write()?;
        {
            let mut table = txn.open_table(KV)?;
            for op in ops {
                match op {
                    WriteOp::Put { table: name, key, value } => {
                        let composite = composite_key(name, key);
                        table.insert(composite.as_slice(), value.as_slice())?;
                    }
                    WriteOp::Delete { table: name, key } => {
                        let composite = composite_key(name, key);
                        table.remove(composite.as_slice())?;
                    }
                }
            }
        }
        let seq = txn.commit_seq();
        txn.commit()?;
        Ok(seq)
    }

    /// The sequence number of the commit the device publishes.
    pub fn seq(&self) -> u64 {
        match &self.inner {
            Inner::Writer(db) => current_seq(db),
            Inner::Reader(db) => reader_seq(db),
        }
    }

    fn begin_read(&self) -> Result<redb::ReadTransaction> {
        match &self.inner {
            Inner::Writer(db) => Ok(db.begin_read()?),
            Inner::Reader(db) => Ok(db.begin_read()?),
        }
    }

    /// Runs a read, retrying from a fresh header when a page it followed was recycled. In
    /// shared-disk mode every `begin_read` re-reads the header, so a retry picks up the commit
    /// that recycled the page.
    fn with_retry<T>(&self, mut op: impl FnMut() -> Result<T>) -> Result<T> {
        let mut last = None;
        for _ in 0..READ_RETRIES {
            match op() {
                Ok(value) => return Ok(value),
                Err(err) if is_snapshot_expired(&err) => {
                    last = Some(err);
                    std::thread::yield_now();
                }
                Err(err) => return Err(err),
            }
        }
        Err(last.expect("a retry loop that never ran"))
    }
}

#[derive(Debug, Clone)]
pub enum WriteOp {
    Put {
        table: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        table: String,
        key: Vec<u8>,
    },
}

impl WriteOp {
    pub fn put(table: &str, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        WriteOp::Put {
            table: table.to_string(),
            key: key.into(),
            value: value.into(),
        }
    }

    pub fn delete(table: &str, key: impl Into<Vec<u8>>) -> Self {
        WriteOp::Delete {
            table: table.to_string(),
            key: key.into(),
        }
    }
}

fn composite_key(table: &str, key: &[u8]) -> Vec<u8> {
    let mut composite = Vec::with_capacity(table.len() + 1 + key.len());
    composite.extend_from_slice(table.as_bytes());
    composite.push(KEY_SEPARATOR);
    composite.extend_from_slice(key);
    composite
}

fn table_name_len(start: &[u8]) -> usize {
    start
        .iter()
        .position(|byte| *byte == KEY_SEPARATOR)
        .map(|index| index + 1)
        .unwrap_or(0)
}

fn strip_composite(raw: &[u8], prefix_len: usize) -> Option<&[u8]> {
    raw.get(prefix_len..)
}

/// Whether an error means "a page changed under this reader", which a retry can fix.
fn is_snapshot_expired(err: &anyhow::Error) -> bool {
    for cause in err.chain() {
        if let Some(StorageError::SnapshotExpired { .. }) = cause.downcast_ref::<StorageError>() {
            return true;
        }
        if let Some(redb::Error::SnapshotExpired { .. }) = cause.downcast_ref::<Error>() {
            return true;
        }
    }
    false
}

fn current_seq(db: &Database) -> u64 {
    match db.begin_read() {
        Ok(txn) => txn.commit_seq(),
        Err(_) => 0,
    }
}

fn reader_seq(db: &ReadOnlyDatabase) -> u64 {
    match db.begin_read() {
        Ok(txn) => txn.commit_seq(),
        Err(_) => 0,
    }
}
