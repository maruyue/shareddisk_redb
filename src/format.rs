//! Fixed blocks on the shared device: the superblock and the writer lease.
//!
//! ```text
//! block 0   superblock: magic, format version, alloc unit
//! block 1   writer lease: epoch, leader id and address, expiry
//! block 2   redb backend header: logical length of the database region
//! block 3.. redb pages
//! ```

use crate::io::{AlignedBuf, BLOCK_SIZE, read_range, write_all_at};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::fs::File;

pub const SUPERBLOCK_MAGIC: &str = "METADB_V1";
pub const LEASE_MAGIC: &str = "METADB_LEASE_V1";

pub const SUPERBLOCK_BLOCK: u64 = 0;
pub const LEASE_BLOCK: u64 = 1;
pub const REDB_HEADER_BLOCK: u64 = 2;
pub const REDB_DATA_START_BLOCK: u64 = 3;

const MIN_BLOCKS: u64 = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Superblock {
    pub magic: String,
    pub node_id: String,
    pub created_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterLease {
    pub magic: String,
    /// Bumped by every writer that takes over. Stamped into each commit.
    pub epoch: u64,
    pub writer_id: String,
    /// Where other nodes send writes, e.g. `http://10.0.1.12:9100`.
    pub writer_addr: String,
    pub expires_ms: u64,
}

impl WriterLease {
    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_ms
    }
}

/// Initializes block 0 and clears the lease, so a fresh device starts with no writer.
pub fn init_device(file: &File, node_id: &str, now_ms: u64) -> Result<()> {
    let size = crate::io::device_size(file)?;
    if size < MIN_BLOCKS * BLOCK_SIZE {
        bail!(
            "device is too small: {} bytes, at least {} are needed",
            size,
            MIN_BLOCKS * BLOCK_SIZE
        );
    }
    let superblock = Superblock {
        magic: SUPERBLOCK_MAGIC.to_string(),
        node_id: node_id.to_string(),
        created_ms: now_ms,
    };
    write_block_json(file, SUPERBLOCK_BLOCK, &superblock)?;
    let block = AlignedBuf::new(BLOCK_SIZE as usize);
    write_all_at(file, block.as_slice(), LEASE_BLOCK * BLOCK_SIZE)?;
    file.sync_data()?;
    Ok(())
}

/// Reads and validates the superblock, refusing a device written by another format.
pub fn read_superblock(file: &File) -> Result<Superblock> {
    let superblock: Superblock = read_block_json(file, SUPERBLOCK_BLOCK)?
        .ok_or_else(|| anyhow::anyhow!("device is not initialized; run `metadb init` first"))?;
    if superblock.magic != SUPERBLOCK_MAGIC {
        bail!(
            "device carries format {:?}, this build reads {:?}",
            superblock.magic,
            SUPERBLOCK_MAGIC
        );
    }
    Ok(superblock)
}

pub fn read_lease(file: &File) -> Result<Option<WriterLease>> {
    let lease: Option<WriterLease> = read_block_json(file, LEASE_BLOCK)?;
    Ok(lease.filter(|lease| lease.magic == LEASE_MAGIC))
}

pub fn write_lease(file: &File, lease: &WriterLease) -> Result<()> {
    write_block_json(file, LEASE_BLOCK, lease)?;
    file.sync_data()?;
    Ok(())
}

fn write_block_json<T: Serialize>(file: &File, block: u64, value: &T) -> Result<()> {
    let payload = serde_json::to_vec(value)?;
    if payload.len() + 8 > BLOCK_SIZE as usize {
        bail!("block {block} payload too large: {} bytes", payload.len());
    }
    let mut buf = AlignedBuf::new(BLOCK_SIZE as usize);
    let b = buf.as_mut_slice();
    b[0..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    b[4..8].copy_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    b[8..8 + payload.len()].copy_from_slice(&payload);
    write_all_at(file, buf.as_slice(), block * BLOCK_SIZE)?;
    Ok(())
}

fn read_block_json<T: for<'de> Deserialize<'de>>(file: &File, block: u64) -> Result<Option<T>> {
    let buf = read_range(file, block * BLOCK_SIZE, BLOCK_SIZE as usize)?;
    let b = buf.as_slice();
    let len = u32::from_le_bytes(b[0..4].try_into().unwrap()) as usize;
    if len == 0 {
        return Ok(None);
    }
    if len + 8 > BLOCK_SIZE as usize {
        bail!("corrupt block {block}: invalid length {len}");
    }
    let expected_crc = u32::from_le_bytes(b[4..8].try_into().unwrap());
    let payload = &b[8..8 + len];
    if expected_crc != crc32fast::hash(payload) {
        bail!("corrupt block {block}: crc mismatch");
    }
    Ok(Some(serde_json::from_slice(payload)?))
}
