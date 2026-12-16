# cloud-sqlite: plan

Status: phases 0 to 3 are built and tested, plus WAL mode and writer-side
merging (see "Build status" below and
README.md). This document is the design reasoning; it is kept as written,
with deviations noted in the build status.

## The idea in one paragraph

SQLite stores a database as one file cut into fixed-size pages (4 KB by
default), arranged as search trees. It is fast because it only reads the few
pages a query touches and keeps recently used pages in memory. We keep
exactly that model, but the "disk" becomes a bucket in object storage (S3,
Google Cloud Storage, R2 and similar). A bounded cache sits between SQLite and
the bucket, the same way SQLite's own cache sits between queries and the disk.
Machines become disposable: any machine with the bucket credentials can open
the database, and only the pages it actually needs travel over the network.

## What already exists

| Project | What it does | Why it is not already the answer |
|---|---|---|
| Litestream (incl. its VFS) | Ships SQLite changes to a bucket; newer versions can also read and write a database directly from the bucket, fetching pages by byte range | Writes are buffered locally and uploaded about once a second, so a machine loss can lose recent commits; aimed at replicas and moderate load |
| turbolite | Rust plug-in for SQLite that reads from S3, grouping pages by which table or index they belong to, with compression | Self-described experimental; last commit June 2026; two writers on one bucket corrupt it; failover lives in a separate "very experimental" crate |
| Graft | Rust storage engine with lazy, partial page fetching and strong consistency | Self-described alpha; aimed at edge and mobile sync |
| Cloud Backed SQLite | From the SQLite authors; database split into blocks in a bucket with a local block cache | Azure and Google only out of the box; no replication or failover story; coarse blocks |
| Cloudflare Durable Objects | SQLite on local disk, change log sent to several nearby machines and then batched to object storage | Closed, Cloudflare only. The best architecture reference though |
| Rivet | Claims a no-local-disk SQLite engine with cold data tiered to S3 (July 2026) | Could not read the write-up from this environment; treat as unverified |
| Turso / libSQL | A SQLite fork (libSQL) and a ground-up Rust rewrite (Turso Database) | libSQL is in maintenance mode; the rewrite is pre-1.0; Turso was acquired by Supabase in October 2026, so direction is uncertain |
| rqlite, dqlite | Several machines agree on each write by majority vote before applying it | Every machine holds a full copy on its own disk; no object storage, no lazy loading |
| mvsqlite | SQLite on top of FoundationDB, with several simultaneous writers | Requires running FoundationDB, a heavy dependency |
| LiteFS | Primary/replica copying through a virtual file system | Full copy per machine; development has slowed |

The gap: nobody offers, as open and dependable software, all three of
(1) commits that are safe in the bucket before they are acknowledged,
(2) lazy, memory-bounded reading that understands SQLite's tree layout, and
(3) built-in protection against two writers, with any number of readers.
Each piece exists somewhere; the combination, done carefully, does not.

Honest caveat: this space is crowded and moving quickly. The value here is in
integration and correctness, not in a single new trick.

## Key design decisions

### 1. Plug in, do not fork

SQLite has an official plug-in point for storage called the VFS ("virtual
file system"): a small set of functions (read bytes, write bytes, lock, sync)
that SQLite calls instead of touching the disk. Implementing that interface
gives us everything this project needs while using unmodified SQLite, so we
inherit its testing and every future release for free.

A fork is only needed for things the plug-in cannot express: several writers
inside one database at once, or non-blocking reads. Neither is needed at the
start. Forking libSQL is unattractive given its maintenance status.

Recommended language: Rust. Mature libraries exist for both sides (a SQLite
plug-in interface, and a single `object_store` library that speaks S3, Google
and Azure including the conditional writes we rely on below).

### 2. Storage layout: never overwrite, always append

Object storage has three properties that shape everything:

- Each request is slow (roughly 10 to 50 ms on standard S3, single-digit ms on
  the premium low-latency tiers) but can return a lot of data.
- You pay per request, so many tiny objects are expensive.
- Objects cannot be edited in place, but you can cheaply read any byte range
  of one.

So the layout is:

- **Log segments.** Each commit (or small batch of commits) is uploaded as one
  new object containing the changed pages. Numbered 1, 2, 3, ...
- **Base segments.** A background job periodically merges log segments into
  large objects where pages that belong to the same table or index sit next
  to each other, compressed in small independently readable chunks.
- **Manifest.** One small object that says, for every page number, which
  segment and byte offset holds its current version. Replacing the manifest
  is the moment a change of layout takes effect.

Because old objects are never modified, a reader that noted the manifest
version at the start of its query sees a frozen, consistent picture no matter
what the writer does. Old versions are deleted only after a retention window,
which also gives point-in-time restore and instant database copies (copy the
manifest, share the segments) nearly for free.

### 3. Reading: the buffer the idea is named for

Three layers: SQLite's own page cache, then our cache with a fixed memory
budget (optionally spilling to local disk when there is one), then the bucket.

What makes it fast rather than merely correct:

- **Keep the upper tree levels local.** A lookup walks from the tree's root
  down to a leaf. The non-leaf pages are around 1% of the database but are on
  the path of every query. Fetch the top levels at open time and evict the rest last (see section 8). Then
  a cold lookup by key costs about one network round trip instead of one per
  tree level.
- **Fetch neighbours.** A miss fetches a chunk of adjacent pages, not one
  page. Since base segments are laid out by table, neighbours are likely to
  be wanted next.
- **Read ahead on scans.** When reads are sequential, fetch ahead in
  parallel, and release pages behind the scan so memory stays flat.
- **Bigger pages.** 16 to 64 KB pages cut round trips further.

Limit worth stating: a truly cold query still pays at least one round trip
per distinct region it touches. This design makes that number small; it
cannot make it zero.

### 4. Writing: upload first, commit last

Uploading data and committing are separate steps.

- **Upload while the transaction runs.** Changed pages stream to the bucket
  as new, invisible objects, in parallel and compressed, while SQLite is
  still working.
- **Commit is one small write.** "Replace the manifest only if it has not
  changed since I read it." It costs tens of ms whether the transaction was
  1 MB or 100 GB. A crash or rollback before that point leaves orphan
  objects and nothing else.
- **Small commits.** Commits arriving together share one upload. A
  per-database "fast" setting may acknowledge locally and upload every N ms,
  accepting the loss of the last N ms if the machine dies.
- **Fetch ahead when writing.** Changing a row means fetching its page
  first. With the upper tree levels held locally, a bulk write can work out
  which pages it needs and fetch them in parallel instead of one at a time.
- **Later: upload differences, not whole pages,** for scattered updates.

Cost note: uploads cost about $5 per million on S3. A database committing ten
times a second around the clock, one upload each, is roughly $130 a month, so
batching matters. An idle database costs only its storage.

### 5. The bucket is the authority

This follows the pattern used by Spark with Delta Lake or Iceberg: immutable
data objects plus an atomically replaced manifest, with compute that holds
no state of its own.

- **Many readers.** A reader is any process with bucket access and a cache.
  There are no replicas. A reader notes the manifest version when its query
  starts and sees exactly that version until it finishes.
- **One writer, enforced by the bucket.** Only the conditional manifest
  write can commit, so if two processes both believe they are the writer,
  exactly one succeeds and the other learns it has been replaced. No clocks
  or coordination service are needed for safety.
- **The writer cleans up.** Superseded and orphaned objects are deleted by
  the writer, but only once they are older than a retention window (say one
  hour). Readers do not register anywhere, so the window is what protects a
  running query; a query that runs longer than the window fails cleanly.
  Cleanup is never needed for correctness: if the writer dies, garbage just
  waits for the next one.
- **Many writers, later if needed.** Workers that only add new objects do
  not conflict, so many can upload at once while a single commit step
  adopts their work.

### 6. Parallel reads across workers, later

Every worker that opens the same manifest version sees an identical
database, so the hard part of distributed querying (a consistent picture
across machines) is already solved by the storage design.

- **Splitting.** The top of a table's tree divides its keys into ranges of
  roughly equal size. A coordinator reads that (it is already cached) and
  hands each worker one range.
- **Running.** Each worker runs the same SQL on unmodified SQLite with an
  extra "key between A and B" condition, against the pinned version.
  Because each worker can reach the whole database, including indexes,
  lookups into other tables just work with no data exchanged between
  workers.
- **Combining.** Filters concatenate; counts and sums add up; sorted output
  is merged.
- **Staging.** Threads in one process first, then separate machines. The
  mechanism is identical.
- **Limits.** This covers scan, filter, aggregate and lookup-join queries.
  Other shapes (joins of two huge tables with no useful index, window
  functions, recursive queries) fall back to a single worker, which is
  always correct. SQLite stores data row by row, so for pure analytics it
  stays several times slower per processor than column-oriented engines.

### 7. What must be right in the file format from day one

These are the things that would otherwise force a migration:

1. Every manifest version is immutable and has an identifier a reader can
   be told to use.
2. The manifest is itself a tree of small objects, not one object, so it
   scales to terabytes and a worker can load only the part for its range.
3. Page numbers are always looked up through the manifest, never computed
   from position.
4. The manifest carries a format version and room for optional sections
   (for example per-range row counts) that old readers ignore.
5. A larger default page size (16 KB suggested), since changing it later
   means rewriting the database.

### 8. Resource limits: a small machine, a huge database

Local memory and local disk are both caches with fixed budgets. The bucket
holds everything, so nothing local is precious except writes that have not
been uploaded yet.

- **Three tiers.** Memory, then local disk, then the bucket. Each of the
  first two has a size limit set by the user. The disk budget may be zero.
- **Pruned sync is the default.** Opening a database fetches only the top
  of the manifest and the top two levels of each tree (megabytes). The rest
  arrives when a query touches it.
- **Full sync is the same mechanism.** A disk budget larger than the
  database plus background fetching gives a complete local copy and fully
  local read speed. There is no separate mode.
- **Eviction is just deletion.** Objects never change, so a cached piece
  identified by (object, offset) can never be out of date. No invalidation
  logic is needed and the disk cache stays valid across restarts. Eviction
  order: pages behind a running scan go first, then least recently used
  leaf pages, then upper tree levels last.
- **Upper tree levels are prioritised, not pinned.** At a terabyte they are
  on the order of gigabytes, so they must live inside the budget too.
- **Streaming a scan.** A scan reads leaf pages in order. We keep a bounded
  window fetched ahead of it and drop what is behind, so memory use is the
  window size regardless of table size.
- **Writes larger than local storage.** Changed pages are uploaded as the
  transaction runs and then become evictable like any other page. The
  transaction's private page map is built as new manifest tree nodes, which
  can also be uploaded early; commit swaps the root. If the uploader falls
  behind, the writer is slowed rather than allowed to fill memory.
- **No undo copy.** SQLite normally saves the old version of every page it
  changes so it can roll back, which for a huge write would be a huge local
  file. Old versions already exist in the bucket, so the plug-in should
  record only which pages changed. How to do this with unmodified SQLite is
  a question for the phase 0 spike.
- **Working space for sorts.** Sorting or grouping without a suitable index
  makes SQLite write temporary files that can approach the size of the
  data. These go through the same plug-in, so they can overflow to a
  scratch area in the bucket that is deleted automatically. Sorting writes
  and reads these files front to back, which suits object storage.

Floor: one root-to-leaf path, the matching slice of the manifest and the
fetch-ahead window, i.e. tens of megabytes of memory and no disk.

Limit: local speed applies to whatever fits in the local budgets. Beyond
that, each miss costs a network round trip; the design keeps misses few and
large, it cannot remove them.

Future: a readers log, where readers record the manifest version they are
using so the writer knows exactly what is safe to delete, replacing the
fixed retention window.

## Phases

**Phase 0: spike (about 1 to 2 weeks).** Skeleton plug-in backed by a fake
in-memory bucket. Goal: prove we can reliably see where each transaction
starts and ends from inside the plug-in. Exit test: SQLite's own test suite
passes through the plug-in.

**Phase 1: simple, like SQLite.** One library; open a bucket address the way
you open a file. Immutable page objects, tree-shaped manifest, conditional
commit, upload-while-running, memory and disk budgets with eviction, many readers and one
writer. Exit test: a database 100 times larger than the memory budget stays
within budget; killing the process at random points loses no acknowledged
commit; a second writer is always rejected.

**Phase 2: read and write speed.** Pinned upper tree levels, neighbour
fetch, read-ahead, fetch-ahead for bulk writes, temporary files overflowing to the bucket,
the merge job with
table-aware layout, writer cleanup. Exit test: cold lookup by key in at most
two round trips; published numbers against turbolite and Litestream's VFS.

**Phase 3: hardening.** A simulator that injects crashes, pauses, slow and
failed network calls and duplicate writers, with a checker confirming no
lost commits and no inconsistent reads across thousands of randomised runs.

**Phase 4: parallel reads.** Range splitting across threads, then machines.

**Phase 5: as needed.** Parallel build with atomic adoption, many writers,
page differences, database branching.

## Build status (December 2026)

| Phase | State |
|---|---|
| 0. Spike | Done (`examples/spike.rs`). Commit point is SQLite's `COMMIT_PHASETWO` file control. SQLite's own test suite was not run; a differential fuzz test against stock SQLite stands in for it. |
| 1. Simple, like SQLite | Done. Exit tests pass: a 2 GB database with 10 MiB of budgets (see README for figures), crash injection loses no acknowledged commit, a second writer is always rejected. |
| 2. Speed | Mostly done: upper tree levels fetched in parallel on open (cold lookup in at most two round trips, measured), neighbour read-ahead kept compressed until used, parallel scan prefetch, early upload of large writes, temporary files overflowing to the bucket, garbage collection, merging of small log objects (done by the writer, see below), tree-order read-ahead driven by query plans and by the pattern of page requests, table-aware layout of merged objects, and column-shaped reads (column groups plus projected pages). Comparison numbers against stock SQLite, DuckDB and Stanchion are in BENCHMARKS.md. |
| 3. Hardening | Done in-process: the fuzz test injects crashes, failed and ambiguous requests and garbage collection, and compares every result with stock SQLite. Tested against an S3 emulator, not yet against real S3. |
| 4. Parallel reads | Not started. |

Deviations from the text above:

- Default page size is 8 KB, not 16 KB: SQLite's sector-size rule made 8 KB
  the natural fit, and it can be set per database at creation.
- Log entries hold their pages inline (one object per commit) unless the
  transaction outgrew the write buffer, in which case pages were uploaded
  early as segment objects.
- There is no separate compaction job. The writer does all cleanup, guided
  by a **readers tracker**: each machine keeps one small object,
  `readers/{machine id}`, saying which versions and checkpoints its open
  transactions use and how old its oldest write transaction is, refreshed
  every 15 seconds. Garbage collection keeps exactly what live records name
  (plus a 15-minute grace period for objects not yet referenced, and a
  "starting up" record pauses it), so the retention window defaults to zero.
  A machine whose record goes 5 minutes without a refresh stops protecting
  anything; its old transactions then fail with an I/O error rather than
  return wrong data.
- **Merging** happens inside garbage collection: when the newest checkpoint
  points at many small or mostly-dead objects, their live pages are copied,
  checksum-verified and sorted by page number, into large segment objects,
  and a checkpoint at the same version replaces the old one. 162 small
  objects became 1 in the test, and a cold scan needed 16 requests instead
  of 229.
- **Read-ahead** (`src/readahead.rs`, `src/hints.rs`) follows the b-tree
  rather than page numbers. A statement hook plans each statement on a
  private read-only connection and tells the VFS which trees it will scan
  start to end; misses that step forward through a tree also start a scan.
  A scan keeps a growing window of leaves in flight on background threads.
  Merging orders pages by tree, and regroups any large tree whose leaves
  are scattered across objects.
- **Column-shaped reads** (`src/colgroup.rs`, `src/groups.rs`,
  `src/projection.rs`). Merging stores the leaves of each table with at
  least 8 leaf pages as column groups: up to 256 pages (about 1 MiB) of one
  table as a skeleton of row ids plus one compressed block per column,
  from which exact pages can be rebuilt. While a read-only query runs, the
  VFS hands SQLite projected pages through `xFetch` (SQLite's memory-map
  interface, whose pages bypass its page cache): leaf pages with every
  column the query does not read set to NULL, built from the skeleton and
  the needed column blocks only. A query reading 1 column of 256 fetches
  about 1/60 of the table. Projection is used only under strict conditions
  (listed in the README); otherwise whole pages are served as before. This
  changes the bucket format (two new object-reference kinds), not SQLite's.
- **WAL mode** is supported (`src/wal.rs`). Commits still go to the bucket
  before SQLite reports them; the `-wal` file and shared memory only
  coordinate connections inside one process, so local readers never block
  the local writer. The design and its two invariants are written at the top
  of `src/wal.rs`.

## Open questions for the owner

1. Is tens of ms per small commit acceptable as the default?
2. Rust, or a preference for C, Zig or Go?
3. Which object stores must work on day one?

## Sources

- turbolite: https://github.com/russellromney/turbolite
- Litestream VFS: https://fly.io/blog/litestream-vfs/ and https://litestream.io/how-it-works/vfs/
- Graft: https://github.com/orbitinghail
- Cloud Backed SQLite: https://sqlite.org/cloudsqlite/doc/trunk/www/index.wiki
- Cloudflare: https://blog.cloudflare.com/sqlite-in-durable-objects
- Rivet: https://rivet.dev/blog/2026-07-31-how-we-built-the-first-zero-disk-s3-tiered-storage-engine-for-sqlite/
- Turso Database: https://github.com/tursodatabase/turso
- Leader election with S3 conditional writes: https://morling.dev/blog/leader-election-with-s3-conditional-writes

Verification note: turbolite's page was read directly. The Litestream, Fly
and Rivet pages were unreachable from the research environment, so claims
about them come from search summaries. Latency and price figures are
approximate and from memory; check current provider pages before relying
on them.
