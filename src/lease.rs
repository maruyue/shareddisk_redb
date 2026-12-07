//! Writer election: one writer at a time, with a lease block that lets the others find it.
//!
//! The exclusive lock is the guarantee. On EBS io2 Multi-Attach that is an NVMe reservation,
//! which the device enforces even against a writer that was merely suspended; on one host it is
//! `flock`, which is enough for tests. The lease block only tells the other nodes where the
//! writer is, and when to give up waiting for it.

use anyhow::{Context, Result, bail};
use std::fs::{File, OpenOptions};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::format::{read_lease, write_lease, WriterLease, LEASE_MAGIC};

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Exclusive write ownership of the shared device.
pub trait WriterLock: Send + Sync {
    /// Whether this node may write. Never blocks.
    fn try_acquire(&self) -> Result<bool>;
    fn release(&self) -> Result<()>;
}

/// `flock` on the device file. Only visible on one host; enough for tests and for a single
/// machine with several processes.
pub struct FlockLock {
    file: File,
}

impl FlockLock {
    pub fn open(device: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(device)
            .with_context(|| format!("failed to open {} for flock", device.display()))?;
        Ok(Self { file })
    }
}

impl WriterLock for FlockLock {
    fn try_acquire(&self) -> Result<bool> {
        let rc = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(true);
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
            Ok(false)
        } else {
            Err(err).context("flock LOCK_EX|LOCK_NB failed")
        }
    }

    fn release(&self) -> Result<()> {
        let rc = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error()).context("flock LOCK_UN failed")
        }
    }
}

/// NVMe reservation, `Write Exclusive`: the device itself refuses writes from every other host,
/// including one that was suspended and resumed holding a stale lease.
///
/// Needs `nvme-cli` and root (CAP_SYS_ADMIN) on the instance.
pub struct NvmeReservationLock {
    device: PathBuf,
    key: u64,
}

impl NvmeReservationLock {
    pub fn new(device: PathBuf, key: u64) -> Self {
        Self { device, key }
    }

    fn nvme(&self, args: &[String]) -> Result<bool> {
        let output = Command::new("nvme")
            .args(args)
            .output()
            .with_context(|| format!("failed to run `nvme {}`", args.join(" ")))?;
        if output.status.success() {
            return Ok(true);
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        // A reservation held by a peer shows up as a failed acquire, not a broken command.
        if stderr.contains("Reservation Conflict") || stderr.contains("reservation conflict") {
            return Ok(false);
        }
        bail!("nvme {} failed: {stderr}", args.join(" "))
    }
}

impl WriterLock for NvmeReservationLock {
    fn try_acquire(&self) -> Result<bool> {
        let dev = self.device.to_string_lossy().to_string();
        let key = format!("0x{:016x}", self.key);
        self.nvme(&[
            "resv-register".into(),
            dev.clone(),
            "--nrkey".into(),
            key.clone(),
            "--rrega".into(),
            "0".into(),
            "--iekey".into(),
        ])?;
        self.nvme(&[
            "resv-acquire".into(),
            dev,
            "--crkey".into(),
            key,
            "--rtype".into(),
            "1".into(),
            "--racqa".into(),
            "0".into(),
        ])
    }

    fn release(&self) -> Result<()> {
        let dev = self.device.to_string_lossy().to_string();
        let key = format!("0x{:016x}", self.key);
        self.nvme(&[
            "resv-release".into(),
            dev,
            "--crkey".into(),
            key,
            "--rtype".into(),
            "1".into(),
            "--rrela".into(),
            "0".into(),
        ])?;
        Ok(())
    }
}

/// Finds the writer, or becomes one.
pub struct Election {
    lock: Box<dyn WriterLock>,
    lease_file: File,
    node_id: String,
    addr: String,
    ttl_ms: u64,
}

pub struct Leadership {
    pub epoch: u64,
}

impl Election {
    pub fn new(
        lock: Box<dyn WriterLock>,
        lease_file: File,
        node_id: String,
        addr: String,
        ttl_ms: u64,
    ) -> Self {
        Self {
            lock,
            lease_file,
            node_id,
            addr,
            ttl_ms,
        }
    }

    /// Takes the writer role if nobody holds it. Returns the epoch every commit must carry.
    pub fn try_become_writer(&self) -> Result<Option<Leadership>> {
        if !self.lock.try_acquire()? {
            return Ok(None);
        }
        let epoch = read_lease(&self.lease_file)?
            .map(|lease| lease.epoch)
            .unwrap_or(0)
            + 1;
        let lease = WriterLease {
            magic: LEASE_MAGIC.to_string(),
            epoch,
            writer_id: self.node_id.clone(),
            writer_addr: self.addr.clone(),
            expires_ms: now_ms() + self.ttl_ms,
        };
        if let Err(e) = write_lease(&self.lease_file, &lease) {
            let _ = self.lock.release();
            return Err(e);
        }
        Ok(Some(Leadership { epoch }))
    }

    /// Pushes the expiry forward. Failing means another node may take over, so the caller must
    /// stop writing.
    pub fn renew(&self, epoch: u64) -> Result<bool> {
        let current = read_lease(&self.lease_file)?;
        match current {
            Some(mut lease) if lease.epoch == epoch => {
                lease.expires_ms = now_ms() + self.ttl_ms;
                write_lease(&self.lease_file, &lease)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub fn release(&self) -> Result<()> {
        self.lock.release()
    }

    /// The writer another node should forward to, if any.
    pub fn current_lease(&self) -> Result<Option<WriterLease>> {
        read_lease(&self.lease_file)
    }
}
