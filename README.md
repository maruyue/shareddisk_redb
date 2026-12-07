# shared-disk-redb

A key-value metadata store for a disk shared by several hosts: **one writer, many readers**.

It is built on a fork of [redb](https://github.com/cberner/redb) 5.0.1 (`vendor/redb`). The fork
adds a concurrency mode for shared disks, per-page version numbers, and a writer epoch. The
`metadb` crate on top adds the writer election, the snapshot/pin protocol between the writer and
its readers, and an HTTP API.

The intended use is metadata that a query engine or table format needs to look up constantly and
change rarely: tables, columns, schemas, partition lists, snapshot pointers. The store is a KV:
`get`, `put`, `delete`, range scan, batched commit. It does not know what a table is.

## Why not a normal embedded database

LMDB, redb and SQLite all lean on the operating system page cache, and on file locks to know who
else is reading. On a volume attached to several hosts:

- every host has its own page cache, and another host's write does not invalidate it, so a reader
  can silently return a page that has been rewritten;
- kernel file locks are per kernel, so a writer cannot see other hosts' readers and recycles pages
  they are still using.

This project works around both:

- **No page cache.** Every read reaches the device (`O_DIRECT`).
- **No kernel locks.** A single writer is guaranteed by an NVMe reservation (io2 Multi-Attach) or
  an election lease; readers take no lock at all.
- **Versions instead of invalidation.** Every page records the sequence number of the commit that
  wrote it, and every reference to a page records the version it expects. A reader compares the
  two: a page recycled under it is caught rather than returned, and a stale cache entry is
  dropped and re-read.
- **Snapshots pushed, not read.** A reader reads at the snapshot its writer hands it, never at the
  header block on the device, which the writer may be partway through publishing. The writer only
  hands out a snapshot after the commit it names is durable, so its pages are on the device.

## How it works

```
      clients
        │  GET/PUT /kv/{table}/{key}
        ▼
 ┌─────────────┐   snapshot + pin    ┌─────────────┐
 │  reader B   │◀───────────────────▶│   writer A  │
 │ (page cache)│   retained_seq      │ (only writer│
 └──────┬──────┘                     │  that writes)│
        │ O_DIRECT reads             └──────┬──────┘
        └──────────────┬────────────────────┘
                       ▼
              shared block device (EBS io2 Multi-Attach)
              block 0 superblock · block 1 lease · block 2 length · block 3.. pages
```

- A write that arrives at a reader is forwarded to the writer, with a request id so a retry after
  a lost response is not applied twice.
- Every reader heartbeats the snapshot it is still reading at. The writer holds page reclamation
  at the oldest of those, so the snapshot a reader is using cannot be recycled under it. A reader
  that goes quiet loses its pin after the TTL, and re-attaches with a fresh snapshot when it
  comes back.
- The writer holds a lease. When it dies or stalls, another node takes the lease within the TTL,
  bumps the epoch, and starts writing. Every commit is stamped with the epoch.
- A reader with no usable snapshot answers 503 rather than reading a header it cannot trust.

## Layout

```
src/            the metadb crate
  io.rs         aligned block I/O (O_DIRECT)
  backend.rs    redb::StorageBackend over the raw device
  format.rs     superblock and writer lease blocks
  lease.rs      election: flock (one host) or NVMe reservation (io2 Multi-Attach)
  store.rs      KV: get/put/delete/scan, snapshot export/install, pin floor
  cluster.rs    writer/reader protocol: connect, heartbeat, pins
  server.rs     HTTP/JSON node, write forwarding, cluster loop
  main.rs       `metadb init`, `metadb serve`
tests/          kv, cluster protocol, two-process, crash, election, HTTP end to end
vendor/redb/    the fork; see vendor/redb/FORK.md for what changed and why
DESIGN.md       the design, including what is not built yet
```

## Build and test

Rust 1.95 or newer.

```bash
cargo test            # 28 tests: KV, protocol, two processes, crash, election, HTTP end to end
cargo clippy --all-targets -- -D warnings
cd vendor/redb && cargo test --lib --tests   # the fork's own 673 tests
```

## Run

```bash
# Prepare a device. Destroys whatever is on it.
metadb init --device /dev/nvme1n1

# One node per host, all attached to the same volume.
metadb serve --node-id node-a --listen 0.0.0.0:9100 --advertise http://10.0.1.11:9100 \
    --device /dev/nvme1n1 --direct true --nvme-reservation true --nvme-key 1
metadb serve --node-id node-b --listen 0.0.0.0:9100 --advertise http://10.0.1.12:9100 \
    --device /dev/nvme1n1 --direct true
```

```bash
curl -X PUT --data-binary @schema.json http://10.0.1.12:9100/kv/tables/users
curl http://10.0.1.12:9100/kv/tables/users
curl "http://10.0.1.12:9100/kv/partitions?prefix=2026/"
curl http://10.0.1.12:9100/cluster/status
```

## Limits

- **One writer.** A second writer would corrupt the store; the reservation or the election is the
  only thing preventing it.
- **Up to 16 nodes**, because that is how many instances one io2 Multi-Attach volume supports.
  The code has no node limit; the volume does.
- **`O_DIRECT` is required.** A reader without it would serve pages from a page cache another host
  has already rewritten.
- **No offline reads.** A reader that loses the writer stops answering instead of serving a
  snapshot it can no longer verify.
- **Write forwarding costs a round trip.** A reader that receives many writes is acting as a
  proxy; send writes to the writer when that matters.

## Not built yet

- Validation on real EBS io2 Multi-Attach: `O_DIRECT`, NVMe reservations, and the device's write
  cache behaviour have not been exercised on AWS hardware.
- The write dedup table lives in the writer's memory, so a retry that spans a writer change can be
  applied twice. Harmless for `put` and `delete`; it matters for a read-modify-write caller.
- No authentication on the HTTP API. Put it behind a private network or a proxy.

## License

The `metadb` crate is under the MIT license. `vendor/redb` keeps its own MIT/Apache-2.0 dual
license (see `vendor/redb/LICENSE-MIT` and `LICENSE-APACHE`).
