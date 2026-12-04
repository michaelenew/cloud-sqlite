# cloud-sqlite: plan

Status: proposal, December 2026. Nothing is built yet.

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
(3) built-in protection against two writers plus replicas and failover.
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
  the path of every query. Fetch them at open time and never evict them. Then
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

### 4. Writing: when is a commit "done"?

This is the central trade-off and should be a per-database setting:

- **Safe mode (default).** Commit returns only after the log segment is
  stored in the bucket. Nothing acknowledged is ever lost. Costs one upload
  per commit batch: tens of ms on standard S3. Commits arriving together
  share one upload.
- **Fast mode.** Commit returns once written locally, uploads happen every
  N ms. Local-disk speed, but a machine loss can lose the last N ms. This is
  what Litestream does.
- **Fast and safe (later phase).** Send each commit to two or three peer
  machines and acknowledge once a majority has it, upload to the bucket in
  the background. This is Cloudflare's design and is where true distribution
  enters.

Cost note: uploads cost about $5 per million on S3. A database committing ten
times a second around the clock, one upload each, is roughly $130 a month, so
batching matters. An idle database costs only its storage.

### 5. Distribution, in stages

**One writer at a time, enforced by the bucket itself.** Modern object stores
support "write this only if it does not already exist" and "replace this only
if it has not changed since I read it" (S3 added these in 2024). So a writer
uploads log segment N+1 with the condition "only if N+1 does not exist". If
an old writer that everyone thought was dead wakes up and tries the same
number, exactly one of them succeeds and the other learns it has been
replaced. No clocks and no separate coordination service are needed for
safety; a time-limited lease is used only to decide who should try.

**Read replicas.** Any machine can open the same bucket read-only and poll
for new log segments. Staleness equals the polling interval.

**Failover.** A standby is just a replica that takes the lease when the
writer stops renewing it.

**Scale by number of databases.** One writer per database, but unlimited
databases, each free when idle. This is how Cloudflare and Turso scale too.

**Several writers on one database (optional, last).** Each writer records
which pages it read and wrote; at commit, it is rejected and retried if
another writer changed a page it read. This likely needs SQLite's
experimental concurrent-transaction branch, i.e. the one place a fork may be
justified. Deferred until there is a concrete need.

## Phases

**Phase 0: spike (about 1 to 2 weeks).** Skeleton plug-in backed by a fake
in-memory bucket. Goal: prove we can reliably see where each transaction
starts and ends from inside the plug-in. Two candidate methods: SQLite's
"batch atomic write" feature, where it hands the plug-in all changed pages of
a transaction in one bracket, or watching its rollback journal. Pick one.
Exit test: SQLite's own test suite passes through the plug-in.

**Phase 1: single machine, real bucket.** Log segments, manifest, safe-mode
commits, fixed-budget cache, byte-range reads. Exit test: open a database
100 times larger than the memory budget, run point lookups and a full scan,
memory stays within budget; kill the process at random points, no
acknowledged commit is lost.

**Phase 2: read speed.** Pinned upper tree levels, neighbour fetch,
read-ahead, the merge job with table-aware layout, compression. Exit test:
cold lookup by key in at most two round trips; publish numbers against
turbolite and Litestream's VFS on the same data.

**Phase 3: safety and replicas.** Conditional-write fencing, leases, read
replicas, failover, cleanup of old segments. Exit test: a simulator that
injects crashes, pauses, slow and failed network calls and duplicate
writers, with a checker confirming no lost commits and no inconsistent
reads across thousands of randomised runs.

**Phase 4: fast and safe.** Local log plus majority acknowledgement from
peers, bucket upload in the background.

**Phase 5: optional.** Several writers, database branching, time-travel
queries.

## Open questions for the owner

1. What does "distributed" need to mean first: replicas and failover
   (planned in phase 3), or several writers at once (much harder, phase 5)?
2. Is tens of ms per commit acceptable as the default, or is fast mode the
   expected default?
3. Rust, or a preference for C, Zig or Go?
4. Start fresh (recommended, borrowing ideas from turbolite, Graft and
   Litestream's file format), or build on top of one of them?
5. Which object stores must work on day one?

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
