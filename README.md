# cloud-sqlite

SQLite whose database lives in an object-storage bucket (S3, Google Cloud
Storage, Azure, R2, MinIO, or a local directory for testing). Any number of
machines can read it, one machine at a time writes it, and no machine needs a
copy of the whole database on its disk or in memory.

It is a plug-in for unmodified SQLite (a "VFS", the interface SQLite uses for
all file access), written in Rust. Your SQL, your indexes and your tools stay
the same; only where the bytes live changes.

Status: working prototype. Every claim below is backed by a test in `tests/`.
See [PLAN.md](PLAN.md) for the design reasoning.

## How it works, in five points

1. **The bucket is the only source of truth.** Pages are never overwritten.
   Each commit uploads its changed pages, then creates one small numbered log
   object (`log/00000000000000000042`) with an "only if it does not exist
   yet" request. That one request is the commit. If two writers race, exactly
   one wins; the loser gets an error and nothing of its work is visible.
2. **Big writes upload while you write.** Changed pages beyond a memory budget
   (64 MB by default) are uploaded early, in parallel, as their own objects,
   so a large transaction costs little extra time at `COMMIT` and bounded
   memory throughout.
3. **Readers see consistent snapshots.** A read transaction fixes the version
   it started on and keeps reading that version even while the writer moves
   on. A reader checks for newer versions at most once a second (configurable).
4. **Reads are fetched lazily and cached in a bounded buffer**, the way SQLite
   buffers disk reads: only the pages a query touches cross the network.
   Opening a database fetches the upper levels of every index in parallel so
   a cold lookup costs at most two round trips. Scans are detected and
   prefetched in parallel. Temporary files (sorts, big joins) spill to local
   disk or to the bucket instead of growing in memory.
5. **The writer keeps the bucket tidy.** Every so often it writes a
   checkpoint (a compact page map) and deletes objects that no version newer
   than the retention window (one hour by default) can reach.

## Quick start

```toml
[dependencies]
cloudsqlite = { git = "https://github.com/michaelenew/cloud-sqlite", features = ["s3"] }
rusqlite = "0.43"
```

```rust
use rusqlite::{Connection, OpenFlags};

// S3 credentials and region come from the usual AWS environment variables.
// For MinIO, R2 and similar, pass the endpoint: Some("http://localhost:9000").
let bucket = cloudsqlite::s3::ObjStore::s3("my-bucket", None).unwrap();
cloudsqlite::register("cloud", cloudsqlite::Config::new(bucket)).unwrap();

let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;
let db = Connection::open_with_flags_and_vfs("shop", flags, "cloud").unwrap();
db.execute_batch("CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, item TEXT)").unwrap();
```

A runnable version using a local directory as the bucket:
`cargo run --release --example quickstart`.

Useful settings on `Config` (all have defaults): `mem_cache_bytes`,
`disk_cache`, `write_buffer_bytes`, `scratch_mem_bytes`, `scratch_dir`,
`read_only`, `refresh_interval`, `gc_retention`, `checkpoint_log_entries`.

Extra pragmas:

| Pragma | Does |
|---|---|
| `PRAGMA cloudsqlite_version` | Version this connection reads |
| `PRAGMA cloudsqlite_refresh` | Look for newer versions now |
| `PRAGMA cloudsqlite_checkpoint` | Write a checkpoint now |
| `PRAGMA cloudsqlite_gc` / `= seconds` | Garbage-collect now, with the default or given retention |
| `PRAGMA cloudsqlite_stats` | Request, cache and commit counters |

Errors specific to the bucket arrive as SQLite I/O errors with these
extended codes: `IOERR_CONFLICT` (another writer committed first; retry the
transaction), `IOERR_IN_DOUBT` (the commit request failed in a way that does
not tell whether it landed; reopen or `PRAGMA cloudsqlite_refresh` and look),
and `IOERR_STORE` (the bucket could not be reached).

## What has been measured

All figures are from the tests in this repository, run on one machine.

| Claim | Evidence |
|---|---|
| Same results as stock SQLite | `tests/fuzz.rs`: random transactions run on both and compared after every few, including on freshly started machines. Across 240 seeds: about 7,400 commits, 1,100 simulated crashes, 2,400 transactions aborted by injected bucket failures, 139 commits whose outcome was unknown, 935 garbage collections deleting 90,000 objects. No difference found. |
| Exactly one of two racing writers wins | `tests/multi.rs` (in-memory bucket) and `tests/s3.rs` (S3 protocol, against the moto S3 emulator) |
| Readers never see a half-applied transaction | `tests/multi.rs`: concurrent readers check a bank total that every transaction preserves |
| Memory stays bounded on databases far larger than it | `tests/limits.rs` with `LIMITS_ROWS=1000000`: a 1,968 MiB database with 10 MiB of cache and buffers. Worst phase grew the process by 38.5 MiB (bulk load of all 2 GB in one transaction); full scan 14 MiB, full sort 9 MiB, lookups 3 MiB |
| Cold lookups cost at most two round trips after warm-up | `tests/perf.rs` with 20 ms per request: 27 ms per cold lookup on a 4-level index (worst case 2 requests), against 40 ms and up to 5 requests without warm-up |
| Scans stream quickly | `tests/perf.rs`: a cold full scan of a 139 MiB table at 144 MiB/s with 20 ms per request (6 MiB/s before parallel prefetch) |
| Garbage collection never deletes what a retained version needs | `tests/gc.rs`, plus garbage collection with zero retention inside the fuzz test. Two deliberately broken versions of the collector were each caught |

## Limits and known gaps

- **One writer at a time.** A second writer is detected and refused, not
  merged. Writers on the same machine queue on SQLite's normal locks.
- **No WAL mode.** `journal_mode=WAL` and `journal_mode=OFF` are refused.
  Readers already get snapshots without WAL.
- **Page size is fixed at creation** (8 KB by default for new databases).
- **Checkpoints run inside the commit that triggers them**, adding latency to
  one commit in every 64 or so.
- **A write transaction keeps an index of the pages it changed in memory**,
  about 20 bytes per page, plus about 100 bytes per page briefly while it
  commits: roughly 30 MB for a 2 GB transaction. Page contents themselves
  are uploaded as the transaction runs.
- **Rewriting a large table in one transaction is slow with tiny caches**:
  rewriting all 2 GB with 4 MB of cache took about two minutes against a
  local-disk bucket, because SQLite keeps re-reading index pages that no
  longer fit in its cache.
- **A read transaction longer than the garbage-collection retention** (one
  hour by default) can fail with an I/O error once its pages are deleted.
- **Bucket space grows until garbage collection runs**: with the default
  one-hour retention, a heavy write session keeps every superseded page for
  an hour.
- **Attaching several cloud databases** and committing to them in one
  transaction is not atomic across them.
- SQLite's own test suite has not been run against this VFS; the
  differential fuzz test stands in for it.
- Not yet built: merging small log objects into large sorted ones
  (compaction), parallel query execution across machines.

## Running the tests

```sh
cargo test --release                                  # everything below, small sizes
FUZZ_SEEDS=100 FUZZ_BLOCKS=60 cargo test --release --test fuzz -- --nocapture
LIMITS_ROWS=1000000 cargo test --release --test limits -- --nocapture
PERF_ROWS=200000 PERF_LATENCY_MS=20 cargo test --release --test perf -- --nocapture
cargo run --release --example spike                   # the original feasibility probe

# Against a real or emulated S3 bucket:
S3_TEST_ENDPOINT=http://127.0.0.1:5055 S3_TEST_BUCKET=csq \
  cargo test --release --features s3 --test s3 -- --nocapture
```
