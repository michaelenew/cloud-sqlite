# cloud-sqlite

SQLite whose database lives in an object-storage bucket. Any number of
machines can read it, one machine at a time writes it, and no machine needs a
copy of the whole database on its disk or in memory. Which object stores have
been tested, and how, is listed under [Object stores](#object-stores).

It is a plug-in for unmodified SQLite (a "VFS", the interface SQLite uses for
all file access), written in Rust. Your SQL, your indexes and your tools stay
the same; only where the bytes live changes.

Status: working prototype. Every claim below is backed by a test in `tests/`.
See [PLAN.md](PLAN.md) for the design reasoning.

## How it works, in six points

1. **The bucket is the only source of truth.** Pages are never overwritten.
   Each commit uploads its changed pages, then creates one small numbered log
   object (`log/00000000000000000042`) with an "only if it does not exist
   yet" request. That one request is the commit. If two writers race, exactly
   one wins; the loser gets an error and nothing of its work is visible.
2. **Big writes upload while you write.** Changed pages beyond a share of
   the memory budget (see [Memory](#memory)) are uploaded early, in parallel, as their own objects,
   so a large transaction costs little extra time at `COMMIT` and bounded
   memory throughout.
3. **Readers see consistent snapshots.** A read transaction fixes the version
   it started on and keeps reading that version even while the writer moves
   on. A reader checks for newer versions at most once a second (configurable).
4. **Reads are fetched lazily and cached in a bounded buffer**, the way SQLite
   buffers disk reads: only the pages a query touches cross the network.
   Opening a database fetches the upper levels of every index in parallel so
   a cold lookup costs at most two round trips. Scans are fetched ahead in
   tree order: the VFS asks SQLite's query plan which tables and indexes a
   statement will read from start to end, and also spots a scan from the
   pattern of pages SQLite asks for. Merging stores each table's pages
   together, so a scan reads few, large objects. Temporary files (sorts, big joins) spill to local
   disk or to the bucket instead of growing in memory.
   **A query fetches only the columns it reads.** Merging stores the rows
   of each large table column by column, in groups of about 1 MB, and a
   query that reads 1 column of a 256-column table fetches about 1/30 of
   the table (3.9 MiB of 127 MiB) (see [Column-shaped reads](#column-shaped-reads)). SQLite still
   sees ordinary pages; the file format inside SQLite is unchanged.
5. **The writer keeps the bucket tidy.** Every so often it writes a
   checkpoint (a compact page map), merges small objects into large sorted
   ones, and deletes what nobody can reach. It knows what is in use because
   every machine keeps a small record in the bucket ("readers tracker")
   saying which versions its open transactions read. There is no separate
   cleanup service to run.
6. **WAL mode works** (`PRAGMA journal_mode=WAL`), giving SQLite's usual
   benefit inside one machine: readers and the writer do not wait for each
   other. Every commit still reaches the bucket before SQLite reports it.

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

Google Cloud Storage and Azure are opened the same way with
`cloudsqlite::s3::ObjStore::gcs("my-bucket")` and
`cloudsqlite::s3::ObjStore::azure("my-container")`, taking credentials from
the usual `GOOGLE_*` and `AZURE_*` environment variables. Any other client
from the `object_store` library can be passed to `ObjStore::new`.

A runnable version using a local directory as the bucket:
`cargo run --release --example quickstart`.

By default each process uses the machine's temporary directory (when it is
writable and has at least 1 GB free) for two things: a disk cache of
fetched pages (a quarter of the free space, at most 16 GB) and the overflow
of SQLite's temporary files (sorts, GROUP BY, big transactions). If writing
there fails, temporary files overflow to the bucket's `tmp/` area instead.
The directory is removed when the process exits, and leftovers of crashed
processes are removed by the next one. Set `use_local_disk: false` to keep
nothing on local disk.

### Memory

cloud-sqlite works out how much memory it may use, with no setting: a
quarter of what the process may use, which is the container's memory limit
(its cgroup, v1 or v2) or else the machine's memory, at least 8 MiB and at
most 256 MiB per open database. The rest is left for SQLite, your program,
and the operating system's cache of local files, which a container's limit
also counts. Everything cloud-sqlite holds comes out of that budget:

| Share | For |
|---|---|
| 3/8 | cached pages and page-map pieces (`mem_cache_bytes`) |
| 1/4 | column data prepared ahead of a scan (read-ahead goes only as far as this holds) |
| 1/8 | changed pages before they are uploaded early (`write_buffer_bytes`) |
| 1/8 | pages copied by one merge (`merge_budget_bytes`) |
| 1/16 | each temporary file before it spills to disk (`scratch_mem_bytes`) |

Fetch and upload threads, and how much one read may fetch, scale with it
too. `Config::set_memory_bytes` sets a different total. Measured: every
test of the memory study (big GROUP BY, COUNT DISTINCT, sort, window
function, join, sorted copy of a 4M-row table) finished in a container
capped at 64 MiB, and 5 of 7 at 32 MiB (the join and the sorted copy are
killed there); see [BENCHMARKS.md](BENCHMARKS.md#after-the-memory-budget-december-2026).

Useful settings on `Config` (all have defaults): `set_memory_bytes`,
`disk_cache`, `use_local_disk` (on), `scratch_dir`,
`read_only`, `refresh_interval`, `gc_retention` (extra history to keep,
zero by default), `gc_grace`, `reader_lease`, `tracker_interval`,
`checkpoint_log_entries`, `merge_below_bytes`, `read_ahead` (on by
default), `project_columns` (on: see
[Column-shaped reads](#column-shaped-reads)), `relayout_min_leaves` (64: tables with at
least this many leaf pages get regrouped by merging when they are scattered).

Read-ahead installs a statement hook (`sqlite3_trace_v2`) on each
connection that uses the VFS, to learn which statements are about to run.
If your own code calls `sqlite3_trace_v2` on such a connection, it replaces
the hook: results stay correct but scans are then found only from the page
pattern. The hook plans each statement once (cached) on a separate
read-only connection, so it never changes `changes()`,
`last_insert_rowid()` or error messages on yours.

Extra pragmas:

| Pragma | Does |
|---|---|
| `PRAGMA cloudsqlite_version` | Version this connection reads |
| `PRAGMA cloudsqlite_refresh` | Look for newer versions now |
| `PRAGMA cloudsqlite_checkpoint` | Write a checkpoint now |
| `PRAGMA cloudsqlite_gc` / `= seconds` | Garbage-collect (and merge) now, with the default or given extra retention |
| `PRAGMA cloudsqlite_stats` | Request, cache and commit counters |

Errors specific to the bucket arrive as SQLite I/O errors with these
extended codes: `IOERR_CONFLICT` (another writer committed first; retry the
transaction), `IOERR_IN_DOUBT` (the commit request failed in a way that does
not tell whether it landed; reopen or `PRAGMA cloudsqlite_refresh` and look),
and `IOERR_STORE` (the bucket could not be reached).

## Column-shaped reads

A row store keeps each row's values together, so reading one column of a
wide table normally means fetching every column. cloud-sqlite avoids that
in two steps, with no settings and no change to your schema:

1. **Storage.** When the writer merges a table with at least 8 leaf pages,
   it stores its rows in *column groups*: up to 256 pages of one table,
   kept as a short "skeleton" (row ids and how many columns each row has)
   followed by one compressed block per column. A group can still be turned
   back into exact SQLite pages, so anything that wants a whole page (a
   lookup, `SELECT *`, an update) gets one.
   Neighbouring groups of a table are then laid out together as a *run*
   of up to 2 MB: first every group's directory and skeleton, then column
   0 of every group, column 1 of every group, and so on (like a Parquet
   row group). A scan of one column reads a run's directories in one
   request and that column for the whole run in another, rather than one
   small request per group. A lookup reads its group's whole run (at
   most 2 MB, in pieces fetched at once) and keeps it, so nearby lookups
   are free.
2. **Reading.** Before a statement runs, the VFS works out which columns of
   which tables it can touch (from SQLite's authorizer and its compiled
   program). While that statement runs, it hands SQLite *projected* pages:
   real leaf pages in which every column the statement does not read is
   NULL. Those pages are built from the skeleton and the needed column
   blocks only, so only those are fetched. They go to SQLite through its
   memory-mapping interface (`xFetch`), which never puts them in SQLite's
   page cache, so a later statement that reads more columns cannot see
   them.

Projection is used only when it is certain to be safe; otherwise the
statement gets ordinary whole pages. It needs a read-only `SELECT` (or
`WITH`/`VALUES`) running alone on its connection, outside a write
transaction and outside WAL mode, on tables without `VIRTUAL` generated
columns or `WITHOUT ROWID`, with no virtual tables and no temporary table
or view shadowing a name it uses. The full list of rules is in
`src/cloudvfs.rs` (`MainFile::fetch`) and `src/hints.rs`. A differential
fuzz test (`tests/projection_fuzz.rs`) runs random schemas and queries,
with writes, merges and shadowing temporary objects, against an identical
database with projection off, and checks that every result is the same.

Side effects to know about:

- The VFS sets `PRAGMA mmap_size` on each connection (that switches on
  `xFetch`; no file is actually memory-mapped).
- Before each query that could be projected, it runs a short query on
  your connection to list temporary tables and views
  (`temp.sqlite_schema`). An authorizer you set on the connection sees that
  read; if it refuses it, the statement simply gets whole pages. (Planning
  itself happens on a separate private connection.)
- Databases merged by this version contain column groups and runs, which
  older versions of cloud-sqlite cannot read.
- Set `project_columns: false` to turn projection off; column groups are
  still written and read whole.

## Object stores

The design needs one thing from a store: an upload that succeeds only if
the object does not exist yet. That single request is what makes exactly one
of two racing writers win. A store without it is not safe to use.

| Store | Constructor | Tested against | Result |
|---|---|---|---|
| In-memory (for tests) | `store::MemStore` | every test, with injected failures | passes |
| Local directory | `store::FsStore` | quickstart example, memory-limits test | passes |
| Amazon S3 API | `ObjStore::s3(bucket, None)` | moto 5.2 emulator (`tests/stores.rs`) | passes |
| Azure Blob Storage | `ObjStore::azure(container)` | Azurite emulator (`tests/stores.rs`) | passes |
| Google Cloud Storage | `ObjStore::gcs(bucket)` | **not run**: the fake-gcs-server emulator does not accept the upload method the client uses. The client does send the "only if absent" condition (`x-goog-if-generation-match: 0`). | untested |
| Cloudflare R2, MinIO | `ObjStore::s3(bucket, Some(endpoint))` | not run (same client as S3; documented to support "only if absent", MinIO only in recent releases) | untested |

None of these has been run against the real cloud services yet; only
emulators. `tests/stores.rs` checks the store's behaviour, including that a
second "create if absent" is refused, and then runs SQLite with two
competing writers on it. Run it against your own bucket before relying on
it (see [Running the tests](#running-the-tests)).

## What has been measured

All figures are from the tests in this repository, run on one machine.

| Claim | Evidence |
|---|---|
| Same results as stock SQLite | `tests/fuzz.rs`: random transactions run on both and compared after every few, including on freshly started machines, with simulated crashes, injected bucket failures, commits whose outcome is unknown, garbage collection with zero retention, and read transactions held open on other machines. Half the seeds run in WAL mode, some with the held reader on the writer's own machine. The last batch of 180 seeds: about 5,800 commits, 900 crashes, 1,700 transactions aborted by injected failures, 196 commits of unknown outcome, 950 garbage collections, 600 held read transactions verified. No difference found. |
| Exactly one of two racing writers wins | `tests/multi.rs` (in-memory bucket) and `tests/stores.rs` (against the moto S3 and Azurite Azure emulators) |
| Readers never see a half-applied transaction | `tests/multi.rs`: concurrent readers check a bank total that every transaction preserves |
| Memory stays bounded on databases far larger than it | `tests/limits.rs` with `LIMITS_ROWS=1000000`: a 1,968 MiB database with 10 MiB of cache and buffers. Worst phase grew the process by 38.5 MiB (bulk load of all 2 GB in one transaction); full scan 14 MiB, full sort 9 MiB, lookups 3 MiB |
| Cold lookups cost at most two round trips after warm-up | `tests/perf.rs` with 20 ms per request: 27 ms per cold lookup on a 4-level index (worst case 2 requests), against 40 ms and up to 5 requests without warm-up |
| Scans of scattered tables are fetched in tree order | `tests/prefetch.rs` with 20 ms per request, 60,000 rows: a cold scan of a table whose pages are scattered by inserts went from 2,067 ms to 334 ms, and to 122 ms (15 requests) once merging regrouped it. Cold point lookups start no read-ahead. A bank stress test with injected failures (110,668 checked scans) found no wrong total with read-ahead on |
| Scans stream quickly | `tests/perf.rs`: a cold full scan of a 139 MiB table at 144 MiB/s with 20 ms per request (6 MiB/s before parallel prefetch) |
| Garbage collection never deletes what a reader still uses | `tests/gc.rs` (pinned, heartbeating, expired and starting-up readers), plus collection with zero retention inside the fuzz test. Deliberately broken collectors were each caught |
| Merging turns many small objects into few large ones | `tests/merge.rs`: 162 objects holding a table became 1; a cold full scan went from 229 requests to 16. Two planted merge bugs were caught |
| Queries fetch only the columns they read | `tests/projection_fuzz.rs`: random schemas (generated columns, `WITHOUT ROWID`, added columns, indexes, views, temporary tables and views shadowing main ones) and about 24 query shapes, interleaved with writes and merges, run against an identical database with projection off and the whole database compared after each step. Last run: 40,548 queries, 313,485 projected pages (319,350 pages written in runs), no difference. Width benchmark: reading 1 column of a 256-column table fetched 3.9 MiB instead of 127 MiB (BENCHMARKS.md) |
| WAL mode: readers never see a mix of versions | `tests/wal.rs`: readers racing commits and SQLite's own checkpoints (with a pause hook that widens the race window), local and remote writers alternating, big transactions that spill log frames, conflicts, garbage collection with WAL readers. Four planted protocol bugs were each caught |

Comparison with stock SQLite and DuckDB, on local disk and on an S3 bucket:
[BENCHMARKS.md](BENCHMARKS.md).

## Limits and known gaps

- **One writer at a time.** A second writer is detected and refused, not
  merged. Writers on the same machine queue on SQLite's normal locks.
- **WAL mode helps within one machine only.** Across machines, readers get
  snapshots in every mode. `journal_mode=OFF` and `locking_mode=EXCLUSIVE`
  are refused.
- **In WAL mode a big transaction is stored twice while it runs**: SQLite
  writes its pages to the `-wal` file (local scratch, which overflows to
  local disk, or the bucket's `tmp/` area when there is none), and at `COMMIT` they are read
  back and uploaded. Rollback mode uploads large transactions as they run
  instead, so it commits big transactions faster.
- **A failure inside SQLite after a WAL commit was uploaded** is reported as
  `IOERR_IN_DOUBT` (it landed), and the machine picks up the landed version
  on its next read.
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
- **A machine that stops refreshing its readers-tracker record** for 5
  minutes (`reader_lease`) loses protection: its open read transactions may
  then fail with an I/O error (never return wrong data).
- **Attaching several cloud databases** and committing to them in one
  transaction is not atomic across them.
- SQLite's own test suite has not been run against this VFS; the
  differential fuzz test stands in for it.
- Not yet built: parallel query execution across machines.

## Running the tests

```sh
cargo test --release                                  # everything below, small sizes
FUZZ_SEEDS=100 FUZZ_BLOCKS=60 cargo test --release --test fuzz -- --nocapture   # FUZZ_WAL=0/1 forces the mode
LIMITS_ROWS=1000000 cargo test --release --test limits -- --nocapture   # LIMITS_WAL=1 for WAL mode
PERF_ROWS=200000 PERF_LATENCY_MS=20 cargo test --release --test perf -- --nocapture
cargo run --release --example spike                   # the original feasibility probe

# Against a real or emulated object store (the bucket or container must exist):
S3_TEST_BUCKET=csq S3_TEST_ENDPOINT=http://127.0.0.1:5055 \
  cargo test --release --features s3 --test stores -- --nocapture   # S3 / MinIO / R2 / moto
GCS_TEST_BUCKET=csq cargo test --release --features s3 --test stores -- --nocapture
AZURE_TEST_CONTAINER=csq AZURE_STORAGE_USE_EMULATOR=true \
  cargo test --release --features s3 --test stores -- --nocapture   # Azurite
```
