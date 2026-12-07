# metadb's redb fork

Base: redb 5.0.1 (crates.io), vendored from the cargo registry source.

The fork exists for one feature: one writer and many readers on a disk shared across hosts, where
kernel file locks are invisible to the other hosts.

## What changed

1. `ConcurrencyMode::SharedDisk` (`src/db.rs`). No kernel lock is taken: `lock_for_open` returns
   immediately, `database_writer_lock_for_mode` hands out an in-process token with no byte range,
   `mark_consistent` does nothing. The caller guarantees a single writer by a storage reservation
   or an election.
2. Readers follow the file. `externally_writable` is true for a read-only handle in this mode, so
   every read transaction re-reads the header (`read_snapshot_from_file`). Unlike the other
   shared modes it uses `record_transaction_id` instead of `update_transaction_id`: the page cache
   is kept, because every page is verified instead of invalidated wholesale.
3. Opening beside a live writer. `read_shared_disk_header` accepts the recovery flag a live
   writer keeps set, and treats a torn header read as a corrupted slot for the caller to retry.
   `ReadOnlyDatabase::new` takes the "reader beside a writer" path, so it never tries to repair.
   `page_capacity` uses the file length, not the layout read at open.
4. Per-page versions. Every page header carries the sequence number of the commit that wrote it
   (`PAGE_HEADER_SIZE` grew from 4/8 bytes to 12). A reference to a page carries the version it
   expects plus a 64-bit hash: `Checksum { seq, hash }`, which is exactly the old 16-byte slot, so
   the fanout is unchanged. Branch pages store one per child; `BtreeHeader` stores one for the root.
5. Verified reads. `PageResolver::get_page_checked` compares the page's version with the version
   its parent names. A cache hit whose version is wrong is dropped and re-read from the device; a
   device that still holds another version returns `StorageError::SnapshotExpired`, which the
   caller turns into a retry from a fresh header.
6. Writer epoch. The commit slot stores the writer election epoch (`TRANSACTION_SIZE` grew from
   128 to 144 bytes to fit it). `Database::set_epoch` stamps it, `Database::epoch` and
   `ReadOnlyDatabase::epoch` read it.
7. External pin floor. `Database::set_pin_floor` sets the oldest sequence number a remote reader
   still needs; `oldest_active_transaction` clamps the reclamation horizon to it.
8. Transaction ids are exposed: `ReadTransaction::commit_seq` and `WriteTransaction::commit_seq`.

## Removed

- `tests/backward_compatibility.rs` and `tests/niche_tests.rs`, which compare against redb 2.6:
  the file format changed, so opening an old file is not supported.

## Upgrading the base

Re-apply the seven changes above. The mechanical part is the layout constants: `PAGE_HEADER_SIZE`
in `btree_base.rs` replaced every hardcoded `4` (leaf) and `8` (branch) offset. `cargo test --lib
--tests` must pass before anything else.
