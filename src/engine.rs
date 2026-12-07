//! The storage engine: versions, page lookup, commit, refresh, checkpoints.
//!
//! A [`Snapshot`] is one immutable version of the database: a checkpoint
//! (full page map, loaded lazily leaf by leaf) plus the page-map changes of
//! the log entries after it. Readers pin a snapshot for the length of a
//! read transaction. A writer collects changed pages in an [`Overlay`] and
//! commits by creating the next log entry with "only if absent": exactly one
//! of any number of competing writers can create a given version.

use crate::cache::{DiskCache, Entry, Key, MemCache};
use crate::format::{self, CkptRef, CkptRoot, Loc, LogHeader, ObjRef};
use crate::store::{Counting, PutMode, Store, StoreError, now_ms};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

pub const LEAF_SPAN: u32 = 2048;
const HEADER_PROBE: u64 = 64 * 1024;

#[derive(Clone)]
pub struct Config {
    pub store: Arc<dyn Store>,
    /// Prepended to every key, e.g. `"prod/"`. Database `x` lives under `{prefix}x/`.
    pub prefix: String,
    /// All the memory one open database may use: by default a quarter of
    /// what the process may use (see `memory`). The limits below are
    /// shares of it, set by `Config::new` and `set_memory_bytes`; set one
    /// directly only to test it.
    pub memory_bytes: usize,
    /// Memory for decoded pages and manifest leaves.
    pub mem_cache_bytes: usize,
    /// Local-disk tier for pages: directory and byte budget. `None`: on
    /// the machine's temporary directory (see `localdisk`) unless
    /// `use_local_disk` is off.
    pub disk_cache: Option<(PathBuf, u64)>,
    /// Changed pages held in memory before being uploaded early.
    pub write_buffer_bytes: usize,
    /// Size of each early-upload object.
    pub segment_bytes: usize,
    /// Memory per temporary file before it overflows.
    pub scratch_mem_bytes: usize,
    /// Where temporary files overflow. `None`: the machine's temporary
    /// directory unless `use_local_disk` is off; the bucket (`{prefix}tmp/`)
    /// when there is no usable local disk, or when a local write fails.
    pub scratch_dir: Option<PathBuf>,
    /// Use the machine's temporary directory for whatever `disk_cache` and
    /// `scratch_dir` leave unset. On by default.
    pub use_local_disk: bool,
    pub read_only: bool,
    /// A read transaction may start on a version at most this old.
    pub refresh_interval: Duration,
    /// On a cache miss, fetch at least this many bytes of the object.
    pub read_ahead_bytes: usize,
    /// zstd level for pages; 0 disables compression.
    pub compression_level: i32,
    /// Write a checkpoint after this many log entries...
    pub checkpoint_log_entries: u32,
    /// ...or once this many pages changed since the last one.
    pub checkpoint_pages: usize,
    pub upload_threads: usize,
    /// Background threads fetching pages ahead of scans (`readahead`).
    pub fetch_threads: usize,
    /// Read ahead of scans (`readahead`, `hints`). Off: fetch only what
    /// SQLite asks for (plus `read_ahead_bytes` around each miss).
    pub read_ahead: bool,
    /// Give read-only queries table pages holding only the columns they
    /// read (`projection`). On by default; off is for testing.
    pub project_columns: bool,
    pub commit_retries: u32,
    /// On open, fetch the page map and every b-tree interior page in the
    /// background, so cold lookups cost about one round trip.
    pub warm_on_open: bool,
    /// Garbage collection keeps what live machines report using (see
    /// `tracker`), and in addition every version committed within this
    /// window. Zero: only what machines report.
    pub gc_retention: Duration,
    /// Objects no version references yet (uploads of transactions in
    /// progress, half-written checkpoints) are kept while younger than this.
    pub gc_grace: Duration,
    /// How often each machine rewrites its readers-tracker record.
    pub tracker_interval: Duration,
    /// A record not rewritten for this long belongs to a machine that is
    /// gone; it stops protecting anything.
    pub reader_lease: Duration,
    /// Garbage collection merges live pages out of objects smaller than
    /// this (or less than half live) into large sorted ones. 0: never.
    pub merge_below_bytes: u64,
    /// At most this many bytes of pages are copied per collection.
    pub merge_budget_bytes: u64,
    /// Merge only when at least this many objects qualify.
    pub merge_min_objects: usize,
    /// Garbage collection also rewrites, in tree order, the objects holding
    /// a table or index of at least this many leaf pages whose leaves are
    /// mostly not stored one after another (scans would read them in many
    /// small pieces). 0 turns this off.
    pub relayout_min_leaves: usize,
    /// Column groups are cut at about this many bytes of pages (tests set
    /// it small to get many groups, and runs of them, from small tables).
    pub group_bytes: usize,
    /// Run garbage collection in the background after every this many
    /// checkpoints written by this machine; 0 turns automatic runs off.
    pub gc_every_checkpoints: u32,
    /// A reader idle for longer than this double-checks the "latest" hint
    /// before deciding nothing changed (the log entries right after its
    /// version may have been garbage collected).
    pub idle_recheck: Duration,
    /// Testing only: pause after granting a WAL read slot that uses the
    /// log, widening a race window so tests can reach it.
    #[doc(hidden)]
    pub wal_test_pause: Duration,
}

impl Config {
    pub fn new(store: Arc<dyn Store>) -> Config {
        let mut c = Config {
            store,
            prefix: String::new(),
            memory_bytes: 0,
            mem_cache_bytes: 0,
            disk_cache: None,
            write_buffer_bytes: 0,
            segment_bytes: 0,
            scratch_mem_bytes: 0,
            scratch_dir: None,
            use_local_disk: true,
            read_only: false,
            refresh_interval: Duration::from_secs(1),
            read_ahead_bytes: 128 << 10,
            compression_level: 1,
            checkpoint_log_entries: 64,
            checkpoint_pages: 50_000,
            upload_threads: 0,
            fetch_threads: 0,
            read_ahead: true,
            project_columns: true,
            commit_retries: 3,
            warm_on_open: true,
            gc_retention: Duration::ZERO,
            gc_grace: Duration::from_secs(15 * 60),
            tracker_interval: Duration::from_secs(15),
            reader_lease: Duration::from_secs(5 * 60),
            merge_below_bytes: 4 << 20,
            merge_budget_bytes: 0,
            merge_min_objects: 8,
            relayout_min_leaves: 64,
            group_bytes: crate::colgroup::TARGET_BYTES,
            gc_every_checkpoints: 16,
            idle_recheck: Duration::from_secs(30),
            wal_test_pause: Duration::ZERO,
        };
        c.set_memory_bytes(crate::memory::auto_budget());
        c
    }

    /// Use `bytes` of memory in all (at least `memory::MIN_BUDGET`), and
    /// share it out:
    ///
    /// - 3/8 for cached pages (`mem_cache_bytes`);
    /// - 1/4 for column data prepared ahead of scans (`ready_bytes`);
    /// - 1/8 for changed pages before they are uploaded early
    ///   (`write_buffer_bytes`), in objects of 1/16 (`segment_bytes`);
    /// - 1/8 for pages copied by one merge (`merge_budget_bytes`);
    /// - 1/16 for each temporary file before it spills (`scratch_mem_bytes`);
    /// - and threads fetching and uploading in proportion, so reads in
    ///   flight stay a small share too.
    pub fn set_memory_bytes(&mut self, bytes: usize) {
        let b = bytes.max(crate::memory::MIN_BUDGET);
        self.memory_bytes = b;
        self.mem_cache_bytes = b / 8 * 3;
        self.write_buffer_bytes = b / 8;
        self.segment_bytes = (b / 16).clamp(512 << 10, 16 << 20);
        self.merge_budget_bytes = (b / 8) as u64;
        self.scratch_mem_bytes = (b / 16).clamp(256 << 10, 8 << 20);
        self.fetch_threads = (b >> 22).clamp(2, 64);
        self.upload_threads = (b >> 25).clamp(2, 8);
    }

    /// Memory for column data prepared ahead of scans (`memory_bytes`/4):
    /// column groups ready to build pages from, and built pages.
    pub fn ready_bytes(&self) -> usize {
        self.memory_bytes / 4
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Format(#[from] format::FormatError),
    #[error("another writer committed version {0} first")]
    Conflict(u64),
    #[error("commit outcome unknown: {0}")]
    InDoubt(String),
    #[error("{0}")]
    Unsupported(String),
}
pub type Result<T> = std::result::Result<T, Error>;

/// One immutable version of the database.
#[derive(Clone)]
pub struct Snapshot {
    pub version: u64,
    pub page_size: u32,
    pub db_pages: u32,
    pub ckpt: Option<Arc<CkptRoot>>,
    pub delta: crate::pagemap::PageMap,
    /// Log entries applied on top of `ckpt`.
    pub chain: u32,
}

impl Snapshot {
    pub fn empty() -> Snapshot {
        Snapshot { version: 0, page_size: 0, db_pages: 0, ckpt: None, delta: crate::pagemap::PageMap::new(), chain: 0 }
    }
    pub fn ckpt_ref(&self) -> CkptRef {
        self.ckpt.as_ref().map(|c| c.r).unwrap_or(CkptRef::NONE)
    }
    fn apply(&self, h: &LogHeader) -> Snapshot {
        let mut s = self.clone();
        s.version = h.version;
        s.page_size = h.page_size;
        if h.db_pages < s.db_pages {
            let n = h.db_pages;
            s.delta.truncate_above(n);
        }
        s.db_pages = h.db_pages;
        for (p, l) in &h.delta {
            s.delta.insert(*p, *l);
        }
        s.chain += 1;
        s
    }
}

/// Pages changed by the current write transaction.
pub struct Overlay {
    pub page_size: u32,
    pub size_pages: u32,
    /// Smallest size the file had during the transaction. Pages above it
    /// that were not rewritten read as zeros, not as their old content.
    pub min_size: u32,
    /// Changed pages still in memory...
    pub mem: HashMap<u32, Box<[u8]>>,
    /// ...and changed pages already uploaded early. A page is in at most one.
    pub staged: crate::pagemap::PageMap,
    pub mem_bytes: usize,
    pub touched: bool,
}


impl Overlay {
    pub fn new(base: &Snapshot) -> Overlay {
        Overlay {
            page_size: base.page_size,
            size_pages: base.db_pages,
            min_size: base.db_pages,
            mem: HashMap::new(),
            staged: crate::pagemap::PageMap::new(),
            mem_bytes: 0,
            touched: false,
        }
    }
}

#[derive(Default, Debug)]
pub struct DbStats {
    pub commits: AtomicU64,
    pub conflicts: AtomicU64,
    pub checkpoints: AtomicU64,
    pub refreshes: AtomicU64,
    pub staged_pages: AtomicU64,
    pub page_fetches: AtomicU64,
    /// Pages brought in by read-ahead.
    pub prefetched_pages: AtomicU64,
    /// Pages handed to SQLite with only the columns a query reads.
    pub projected_pages: AtomicU64,
    /// Pages written into column groups by merges.
    pub grouped_pages: AtomicU64,
    /// Of those, pages in groups laid out in runs.
    pub run_pages: AtomicU64,
    /// Projected pages built from column groups (by readers and read-ahead).
    pub built_pages: AtomicU64,
    /// Column groups prepared for a column set (fetched and indexed).
    pub projected_groups: AtomicU64,
    /// Of those, prepared because a reader needed one that was not ready.
    pub reader_groups: AtomicU64,
    /// Read-ahead streams started because a statement's plan scans a tree.
    pub hinted_streams: AtomicU64,
    /// Read-ahead streams started because misses followed tree order.
    pub detected_streams: AtomicU64,
    pub gc_runs: AtomicU64,
    pub merges: AtomicU64,
}

/// What one garbage collection run did.
#[derive(Debug, Default, Clone)]
pub struct GcReport {
    pub oldest_version_kept: u64,
    pub oldest_checkpoint_kept: u64,
    pub objects_seen: u64,
    pub objects_deleted: u64,
    pub bytes_deleted: u64,
    pub delete_errors: u64,
    pub live_readers: u64,
    pub expired_readers: u64,
    /// Nothing was collected: a machine was starting up.
    pub skipped: bool,
    /// Objects whose live pages were merged into larger ones this run.
    pub merged_objects: u64,
    pub merged_pages: u64,
    pub merged_bytes: u64,
}

struct DbState {
    latest: Arc<Snapshot>,
    checked: Option<Instant>,
    /// Set after a failed or uncertain commit: the next reader must refresh.
    stale: bool,
}

pub struct Database {
    pub name: String,
    prefix: String,
    pub store: Arc<Counting>,
    pub cfg: Arc<Config>,
    pub cache: Arc<MemCache>,
    st: Mutex<DbState>,
    pub locks: crate::lock::LockTable,
    hint_tx: Mutex<mpsc::Sender<(u64, CkptRef)>>,
    pub stats: DbStats,
    /// Scan detector: the last missed page and the current prefetch window.
    scan: Mutex<(u32, u32)>,
    /// Background read-ahead.
    pub fetcher: crate::readahead::Fetcher,
    /// Which interior page lists which page (hints, see `readahead`).
    pub parents: Mutex<crate::readahead::Parents>,
    /// Column groups ready to hand out projected pages (see `groups`).
    pub groups: crate::groups::GroupState,
    me: std::sync::Weak<Database>,
    gc_running: std::sync::atomic::AtomicBool,
    /// Random id of this machine's readers-tracker record.
    pub machine_id: u64,
    /// What this machine's connections are using right now.
    pub usage: Arc<crate::tracker::Usage>,
    closed: std::sync::atomic::AtomicBool,
}

/// A snapshot registered as in use by this machine.
pub struct Pinned {
    pub snap: Arc<Snapshot>,
    _guard: crate::tracker::PinGuard,
}

/// Tables with at least this many leaf pages are stored in column groups.
const GROUP_MIN_LEAVES: usize = 8;
/// Neighbouring column groups of a table are laid out together, column by
/// column (`colgroup::lay_out_run`), until each column of the run holds
/// about this many bytes: a scan of one column then reads it in pieces of
/// about this size rather than one small piece per group.
const RUN_COLUMN_BYTES: usize = 128 << 10;
/// At most this many bytes in a run: a row read fetches its whole run
/// (`Database::runs_whole`), so a run this small costs a lookup about what a
/// lone group did. Wider tables get runs of fewer groups (scans then make
/// more, smaller reads). Runs must stay under 4 MiB (`Loc::in_run`).
const RUN_MAX_BYTES: usize = 2 << 20;
const RUN_MAX_GROUPS: usize = 128;

pub(crate) fn page_is_hot(pgno: u32, p: &[u8]) -> bool {
    let i = if pgno == 1 { 100 } else { 0 };
    pgno == 1 || matches!(p.get(i), Some(0x02) | Some(0x05))
}

/// The "latest" hint: `version` or `version ckpt_version ckpt_id`.
fn hint_text(v: u64, c: CkptRef) -> String {
    if c.is_none() { v.to_string() } else { format!("{v} {} {:016x}", c.version, c.id) }
}

fn parse_hint(s: &str) -> Option<(u64, Option<CkptRef>)> {
    let mut it = s.split_whitespace();
    let v = it.next()?.parse().ok()?;
    let c = match (it.next().and_then(|x| x.parse().ok()), it.next().and_then(|x| u64::from_str_radix(x, 16).ok())) {
        (Some(version), Some(id)) => Some(CkptRef { version, id }),
        _ => None,
    };
    Some((v, c))
}

/// Run `f` over `items` on up to `threads` threads, keeping order.
pub fn par_map<T: Send, U: Send>(items: Vec<T>, threads: usize, f: impl Fn(T) -> U + Sync) -> Vec<U> {
    if items.len() <= 1 || threads <= 1 {
        return items.into_iter().map(f).collect();
    }
    let n = items.len();
    let work: Mutex<std::iter::Enumerate<std::vec::IntoIter<T>>> = Mutex::new(items.into_iter().enumerate());
    let out: Mutex<Vec<Option<U>>> = Mutex::new((0..n).map(|_| None).collect());
    std::thread::scope(|s| {
        for _ in 0..threads.min(n) {
            s.spawn(|| {
                loop {
                    let next = work.lock().next();
                    let Some((i, t)) = next else { break };
                    let u = f(t);
                    out.lock()[i] = Some(u);
                }
            });
        }
    });
    out.into_inner().into_iter().map(|u| u.unwrap()).collect()
}

impl Database {
    pub fn open(name: &str, cfg: Arc<Config>) -> Result<Arc<Database>> {
        let disk = match &cfg.disk_cache {
            Some((dir, budget)) => Some(DiskCache::new(dir.join(name.replace('/', "_")), *budget).map_err(|e| StoreError::Other(e.to_string()))?),
            None if cfg.use_local_disk => crate::localdisk::base().and_then(|b| {
                let dir = b.join("cache");
                let budget = crate::localdisk::cache_budget(b)?;
                DiskCache::new(dir.join(name.replace('/', "_")), budget).map_err(|e| log::warn!("no local disk cache: {e}")).ok()
            }),
            None => None,
        };
        let store = Arc::new(Counting::new(cfg.store.clone()));
        let prefix = format!("{}{}/", cfg.prefix, name);
        let (tx, rx) = mpsc::channel::<(u64, CkptRef)>();
        {
            // Writes the "latest" hint in the background, coalescing bursts.
            let store = store.clone();
            let key = format!("{prefix}latest");
            std::thread::Builder::new()
                .name("cloudsqlite-hint".into())
                .spawn(move || {
                    while let Ok((mut v, mut c)) = rx.recv() {
                        while let Ok((n, nc)) = rx.try_recv() {
                            v = v.max(n);
                            if nc.version > c.version {
                                c = nc;
                            }
                        }
                        if let Err(e) = store.put(&key, hint_text(v, c).into_bytes(), PutMode::Overwrite) {
                            log::warn!("could not update latest hint: {e}");
                        }
                    }
                })
                .expect("spawn");
        }
        let db = Arc::new_cyclic(|me| Database {
            name: name.to_string(),
            prefix,
            store,
            cache: Arc::new(MemCache::new(cfg.mem_cache_bytes, disk)),
            cfg,
            st: Mutex::new(DbState { latest: Arc::new(Snapshot::empty()), checked: None, stale: false }),
            locks: Default::default(),
            hint_tx: Mutex::new(tx),
            stats: Default::default(),
            scan: Mutex::new((0, 0)),
            fetcher: Default::default(),
            parents: Default::default(),
            groups: Default::default(),
            me: me.clone(),
            gc_running: Default::default(),
            machine_id: rand::random(),
            usage: Default::default(),
            closed: Default::default(),
        });
        crate::readahead::Fetcher::start(&db, db.cfg.fetch_threads);
        // Register before reading anything: until the first real record,
        // "starting" stops garbage collection from deleting what we load.
        db.put_record(crate::tracker::Record::STARTING);
        let snap = db.load_latest()?;
        let mut st = db.st.lock();
        st.latest = Arc::new(snap);
        st.checked = Some(Instant::now());
        drop(st);
        db.heartbeat();
        {
            let weak = Arc::downgrade(&db);
            let every = db.cfg.tracker_interval;
            std::thread::Builder::new()
                .name("cloudsqlite-tracker".into())
                .spawn(move || {
                    loop {
                        std::thread::sleep(every);
                        let Some(d) = weak.upgrade() else { return };
                        if d.closed.load(Relaxed) {
                            return;
                        }
                        d.heartbeat();
                    }
                })
                .expect("spawn");
        }
        if db.cfg.warm_on_open {
            let d = db.clone();
            std::thread::Builder::new()
                .name("cloudsqlite-warm".into())
                .spawn(move || {
                    let s = d.latest();
                    match d.warm(&s) {
                        Ok(n) => log::debug!("warmed {n} interior pages of {}", d.name),
                        Err(e) => log::warn!("warm-up of {} stopped: {e}", d.name),
                    }
                })
                .expect("spawn");
        }
        Ok(db)
    }

    /// Register `snap` as in use until the returned value is dropped.
    pub fn pin(&self, snap: Arc<Snapshot>) -> Pinned {
        let c = snap.ckpt_ref();
        let g = crate::tracker::PinGuard::new(&self.usage, snap.version, (c.version, c.id));
        Pinned { snap, _guard: g }
    }

    fn record_key(&self) -> String {
        self.key(&format!("readers/{:016x}", self.machine_id))
    }

    fn put_record(&self, r: crate::tracker::Record) -> bool {
        match self.store.put(&self.record_key(), r.encode().into_bytes(), PutMode::Overwrite) {
            Ok(()) => true,
            Err(e) => {
                log::warn!("{}: could not write readers-tracker record: {e}", self.name);
                false
            }
        }
    }

    /// What this machine may still read, as a tracker record.
    pub fn current_record(&self) -> crate::tracker::Record {
        if !self.usage.has_pins() {
            // Idle: move to the newest version, so an idle machine does not
            // hold back garbage collection.
            let _ = self.refresh(false);
        }
        let l = self.latest();
        let (mut v, mut c) = (l.version, l.ckpt_ref().version);
        if let Some((pv, pc)) = self.usage.oldest_pin() {
            v = v.min(pv);
            c = c.min(pc);
        }
        let mut ckpts = self.usage.pinned_ckpts();
        let lc = l.ckpt_ref();
        ckpts.push((lc.version, lc.id));
        ckpts.sort_unstable();
        ckpts.dedup();
        crate::tracker::Record {
            // Version 0 is the empty database: it needs nothing.
            oldest_version: if v == 0 { u64::MAX } else { v },
            oldest_ckpt: c,
            write_txn_age_ms: self.usage.oldest_txn_age_ms(),
            ckpts,
        }
    }

    /// Rewrite this machine's tracker record now.
    pub fn heartbeat(&self) -> bool {
        if self.closed.load(Relaxed) {
            return false;
        }
        self.put_record(self.current_record())
    }

    /// Stop reporting: this machine will not read the database again.
    pub fn close(&self) {
        self.closed.store(true, Relaxed);
        self.fetcher.stop();
        let _ = self.store.delete(&self.record_key());
    }

    pub fn key(&self, rel: &str) -> String {
        format!("{}{}", self.prefix, rel)
    }

    pub fn latest(&self) -> Arc<Snapshot> {
        self.st.lock().latest.clone()
    }

    // ----- reading the log -------------------------------------------------

    fn read_log_header(&self, v: u64) -> Result<LogHeader> {
        let key = self.key(&format::log_key(v));
        let mut b = self.store.get_range(&key, 0, HEADER_PROBE)?;
        let hlen = LogHeader::header_len(&b)?;
        if hlen > b.len() {
            b.extend(self.store.get_range(&key, b.len() as u64, hlen as u64)?);
        }
        Ok(LogHeader::decode(&b)?)
    }

    fn load_ckpt(&self, r: CkptRef) -> Result<Option<Arc<CkptRoot>>> {
        if r.is_none() {
            return Ok(None);
        }
        let b = self.store.get(&self.key(&format::ckpt_key(r)))?;
        Ok(Some(Arc::new(CkptRoot::decode(&b)?)))
    }

    /// Find the newest version number: the hint, then probing forward.
    fn read_hint(&self) -> Result<Option<(u64, Option<CkptRef>)>> {
        match self.store.get(&self.key("latest")) {
            Ok(b) => Ok(parse_hint(&String::from_utf8_lossy(&b))),
            Err(StoreError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn load_latest(&self) -> Result<Snapshot> {
        let hinted = self.read_hint()?;
        let hint = hinted.map(|h| h.0);
        let hint_ckpt = hinted.and_then(|h| h.1);
        let start = match hint.map(|v| (v, self.read_log_header(v))) {
            Some((_, Ok(h))) => Some(h),
            Some((_, Err(Error::Store(StoreError::NotFound)))) | None => {
                // No usable hint: list the log.
                let keys = self.store.list(&self.key("log/"), None)?;
                match keys.last().and_then(|m| m.key.rsplit('/').next()?.parse::<u64>().ok()) {
                    Some(v) => Some(self.read_log_header(v)?),
                    None => None,
                }
            }
            Some((_, Err(e))) => return Err(e),
        };
        let Some(h) = start else { return Ok(Snapshot::empty()) };
        let (hv, hc) = (h.version, h.ckpt);
        let newer = self.discover(hv)?;
        // Build from the newest checkpoint any of these entries names, so
        // this machine never depends on a checkpoint the writer may delete.
        let (c, target) = match newer.last() {
            Some(l) => (if l.ckpt.version > hc.version { l.ckpt } else { hc }, l.version),
            None => (hc, hv),
        };
        let mut known = newer;
        known.push(h);
        // The hint may name a checkpoint written after the newest log entry
        // (checkpoints follow commits). Starting from it avoids replaying a
        // long list of changes.
        if let Some(hc2) = hint_ckpt
            && hc2.version > c.version
            && hc2.version <= target
        {
            match self.build(hc2, target, known.clone()) {
                Err(Error::Store(StoreError::NotFound)) => {}
                r => return r,
            }
        }
        self.build(c, target, known)
    }

    /// Headers of all versions after `from`, in order.
    fn discover(&self, from: u64) -> Result<Vec<LogHeader>> {
        let mut out = vec![];
        let mut v = from;
        loop {
            match self.read_log_header(v + 1) {
                Ok(h) => {
                    out.push(h);
                    v += 1;
                }
                Err(Error::Store(StoreError::NotFound)) => return Ok(out),
                Err(e) => return Err(e),
            }
            if out.len() >= 4 {
                break;
            }
        }
        // Far behind: list the rest and fetch their headers in parallel.
        let metas = self.store.list(&self.key("log/"), Some(&self.key(&format::log_key(v))))?;
        let vs: Vec<u64> = metas.iter().filter_map(|m| m.key.rsplit('/').next()?.parse().ok()).collect();
        let vs: Vec<u64> = vs.into_iter().enumerate().take_while(|(i, x)| *x == v + 1 + *i as u64).map(|(_, x)| x).collect();
        for h in par_map(vs, self.cfg.upload_threads, |x| self.read_log_header(x)) {
            out.push(h?);
        }
        Ok(out)
    }

    /// State at `target`, starting from checkpoint `c`. `known` may already
    /// hold some of the headers in between.
    fn build(&self, c: CkptRef, target: u64, known: Vec<LogHeader>) -> Result<Snapshot> {
        let root = self.load_ckpt(c)?;
        let mut snap = match &root {
            Some(r) => Snapshot { version: r.r.version, page_size: r.page_size, db_pages: r.db_pages, ckpt: root.clone(), delta: crate::pagemap::PageMap::new(), chain: 0 },
            None => Snapshot::empty(),
        };
        let mut have: HashMap<u64, LogHeader> = known.into_iter().map(|h| (h.version, h)).collect();
        let missing: Vec<u64> = (snap.version + 1..=target).filter(|v| !have.contains_key(v)).collect();
        for h in par_map(missing, self.cfg.upload_threads, |v| self.read_log_header(v)) {
            let h = h?;
            have.insert(h.version, h);
        }
        for v in snap.version + 1..=target {
            snap = snap.apply(&have[&v]);
        }
        Ok(snap)
    }

    /// The snapshot a new read transaction should use.
    pub fn snapshot_for_read(&self) -> Result<Arc<Snapshot>> {
        match self.refresh(false) {
            Ok(s) => Ok(s),
            Err(e) => {
                let st = self.st.lock();
                if st.stale {
                    return Err(e);
                }
                log::warn!("refresh failed, using cached version {}: {e}", st.latest.version);
                Ok(st.latest.clone())
            }
        }
    }

    pub fn refresh(&self, force: bool) -> Result<Arc<Snapshot>> {
        let mut st = self.st.lock();
        if !force && !st.stale && st.checked.is_some_and(|t| t.elapsed() < self.cfg.refresh_interval) {
            return Ok(st.latest.clone());
        }
        self.stats.refreshes.fetch_add(1, Relaxed);
        let cur = st.latest.clone();
        let news = self.discover(cur.version)?;
        if news.is_empty() && st.checked.is_none_or(|t| t.elapsed() >= self.cfg.idle_recheck) {
            // Nothing after our version: true, or the entries after it were
            // garbage collected while we were idle. The hint tells.
            let hint = self.read_hint()?.map(|h| h.0);
            if hint.is_some_and(|h| h > cur.version) {
                log::info!("{}: version {} is no longer in the log; reloading", self.name, cur.version + 1);
                st.latest = Arc::new(self.load_latest()?);
                st.checked = Some(Instant::now());
                st.stale = false;
                return Ok(st.latest.clone());
            }
        }
        if let Some(last) = news.last() {
            // Always move to the newest checkpoint: older ones (and their
            // manifest leaves) are what garbage collection deletes.
            let rebase = last.ckpt.version > cur.ckpt_ref().version;
            let snap = if rebase {
                let c = last.ckpt;
                let target = last.version;
                self.build(c, target, news)?
            } else {
                news.iter().fold((*cur).clone(), |s, h| s.apply(h))
            };
            st.latest = Arc::new(snap);
        }
        st.checked = Some(Instant::now());
        st.stale = false;
        Ok(st.latest.clone())
    }

    // ----- reading pages ---------------------------------------------------

    fn load_leaf(&self, loc: &Loc) -> Result<Arc<Vec<Loc>>> {
        let k = Key::from(loc);
        if let Some(Entry::Leaf(l)) = self.cache.get(&k) {
            return Ok(l);
        }
        let b = self.store.get_range(&self.key(&loc.obj.key()), loc.off as u64, loc.off as u64 + loc.len as u64)?;
        let l = Arc::new(format::decode_leaf(&b)?);
        self.cache.insert(k, Entry::Leaf(l.clone()), true);
        Ok(l)
    }

    /// Where page `pgno` of `snap` is stored. `None`: an all-zero page.
    pub fn locate(&self, snap: &Snapshot, pgno: u32) -> Result<Option<Loc>> {
        if pgno == 0 || pgno > snap.db_pages {
            return Ok(None);
        }
        let loc = match snap.delta.get(pgno) {
            Some(l) => *l,
            None => {
                let Some(root) = &snap.ckpt else { return Ok(None) };
                let i = ((pgno - 1) / root.leaf_span) as usize;
                let Some(leaf_loc) = root.leaves.get(i) else { return Ok(None) };
                if leaf_loc.len == 0 {
                    return Ok(None);
                }
                let leaf = self.load_leaf(leaf_loc)?;
                leaf.get(((pgno - 1) % root.leaf_span) as usize).copied().unwrap_or(Loc::ZERO)
            }
        };
        Ok(if loc.is_zero() { None } else { Some(loc) })
    }

    /// Bytes of the page stored at `loc`, from cache or the bucket. A miss
    /// reads ahead in the same object and caches every page it finds there.
    pub fn fetch(&self, loc: &Loc, pgno: u32) -> Result<Arc<[u8]>> {
        let k = Key::from(loc);
        if let Some(p) = self.cached(&k, pgno) {
            return Ok(p);
        }
        // Being read ahead: wait for it rather than fetching it twice.
        let fk = crate::readahead::fetch_key(loc);
        if self.fetcher.wait(&fk, Duration::from_secs(30))
            && let Some(p) = self.cached(&k, pgno)
        {
            return Ok(p);
        }
        // Others missing it meanwhile wait for this fetch.
        let _claim = self.fetcher.claim(&fk);
        if loc.obj.is_group() {
            let slot = loc.slot() as usize;
            let pages = self.group_whole(loc)?;
            return match pages.into_iter().nth(slot) {
                Some((p, page)) if p == pgno => {
                    self.note_page(k, pgno, &page);
                    Ok(page)
                }
                _ => Err(format::FormatError::Corrupt(format!("expected page {pgno} at {:?} in its group", loc)).into()),
            };
        }
        self.stats.page_fetches.fetch_add(1, Relaxed);
        let want = (loc.len as usize).max(self.cfg.read_ahead_bytes) as u64;
        let b = self.store.get_range(&self.key(&loc.obj.key()), loc.off as u64, loc.off as u64 + want)?;
        let (got_pgno, page, mut pos) = format::decode_page(&b)?;
        if got_pgno != pgno || pos != loc.len as usize {
            return Err(format::FormatError::Corrupt(format!("expected page {pgno} at {:?}, found page {got_pgno}", loc)).into());
        }
        let page: Arc<[u8]> = page.into();
        self.note_page(k, pgno, &page);
        self.cache.insert(k, Entry::Page(page.clone()), page_is_hot(pgno, &page));
        // Neighbours that came along with the read: keep them, but never
        // let read-ahead push out more than a quarter of the cache.
        let limit = b.len().min(loc.len as usize + self.cache.budget() / 4);
        while let Some(n) = format::blob_len(&b[pos..]) {
            if pos + n > limit {
                break;
            }
            let nk = Key { obj: loc.obj, off: loc.off + pos as u32 };
            // Kept compressed: most read-ahead pages are never used, so
            // decoding them all would waste CPU and cache space.
            if self.cache.get(&nk).is_none() {
                self.cache.insert(nk, Entry::Raw(b[pos..pos + n].into()), false);
            }
            pos += n;
        }
        Ok(page)
    }

    /// Page at `k` if cached, decoding it if it was read ahead.
    fn cached(&self, k: &Key, pgno: u32) -> Option<Arc<[u8]>> {
        let page = match self.cache.get(k)? {
            Entry::Page(p) => p,
            Entry::Raw(raw) => {
                let (got, page, _) = format::decode_page(&raw).ok()?;
                if got != pgno {
                    return None;
                }
                let page: Arc<[u8]> = page.into();
                self.cache.insert(*k, Entry::Page(page.clone()), page_is_hot(pgno, &page));
                page
            }
            Entry::Leaf(_) => return None,
        };
        self.note_page(*k, pgno, &page);
        Some(page)
    }

    pub fn page_arc(&self, snap: &Snapshot, pgno: u32) -> Result<Option<Arc<[u8]>>> {
        match self.locate(snap, pgno)? {
            None => Ok(None),
            Some(l) => self.fetch(&l, pgno).map(Some),
        }
    }

    /// Fetch the manifest leaves and the interior pages of every b-tree of
    /// `snap`, level by level and in parallel, while they fit in the hot
    /// share of the cache. Returns the number of b-tree pages fetched.
    pub fn warm(&self, snap: &Snapshot) -> Result<usize> {
        let t = self.cfg.upload_threads;
        let limit = self.cache.budget() / 2;
        let mut bytes = 0usize;
        if let Some(root) = &snap.ckpt {
            let per = LEAF_SPAN as usize * std::mem::size_of::<Loc>() + 64;
            let leaves: Vec<Loc> = root.leaves.iter().filter(|l| l.len > 0).copied().take(limit / 2 / per).collect();
            bytes += leaves.len() * per;
            for r in par_map(leaves, t, |l| self.load_leaf(&l)) {
                r?;
            }
        }
        let Some(p1) = self.page_arc(snap, 1)? else { return Ok(0) };
        let usable = crate::btree::usable_size(&p1);
        // The schema is itself a b-tree rooted at page 1; it is small.
        let mut roots = vec![1u32];
        let mut stack = vec![(1u32, p1)];
        while let Some((pg, data)) = stack.pop() {
            match crate::btree::children(pg, &data) {
                Some(ch) => {
                    for (c, d) in par_map(ch, t, |c| (c, self.page_arc(snap, c))) {
                        if let Some(d) = d? {
                            stack.push((c, d));
                        }
                    }
                }
                None => roots.extend(crate::btree::schema_roots(pg, &data, usable)),
            }
        }
        roots.sort_unstable();
        roots.dedup();
        let mut level = roots;
        let mut fetched = 0;
        while !level.is_empty() && bytes < limit {
            let mut below: Vec<Vec<u32>> = vec![];
            // Neighbours in one read, rather than one read each that would
            // fetch the same neighbourhood many times over.
            self.prefetch_pages(snap, level.iter().copied(), false)?;
            for (p, d) in par_map(level, t, |p| (p, self.page_arc(snap, p))) {
                let Some(d) = d? else { continue };
                fetched += 1;
                bytes += d.len();
                if let Some(ch) = crate::btree::children(p, &d) {
                    below.push(ch);
                }
            }
            // All children of a page sit at the same depth: if the first
            // one is a leaf, they all are, and the walk stops there.
            // (A page in a column group is always a leaf: no need to fetch it.)
            let firsts: Vec<u32> = below.iter().map(|c| c[0]).collect();
            let mut next = vec![];
            for ((p, d), ch) in par_map(firsts, t, |p| (p, if self.in_group(snap, p) { Ok(None) } else { self.page_arc(snap, p) })).into_iter().zip(below) {
                if let Some(d) = d?
                    && crate::btree::is_interior(p, &d)
                {
                    next.extend(ch);
                }
            }
            level = next;
        }
        Ok(fetched)
    }

    /// Whether page `pgno` of `snap` is stored in a column group, which
    /// makes it a table leaf, known without fetching it.
    pub fn in_group(&self, snap: &Snapshot, pgno: u32) -> bool {
        matches!(self.locate(snap, pgno), Ok(Some(l)) if l.obj.is_group())
    }

    /// Copy page `pgno` of `snap` into `out` (zeros if absent).
    pub fn read_page(&self, snap: &Snapshot, pgno: u32, out: &mut [u8]) -> Result<()> {
        match self.locate(snap, pgno)? {
            None => out.fill(0),
            Some(loc) => {
                if self.cache.get(&Key::from(&loc)).is_none() {
                    self.on_miss(snap, pgno);
                }
                let p = self.fetch(&loc, pgno)?;
                out.copy_from_slice(&p[..out.len()]);
            }
        }
        Ok(())
    }

    /// Called on a cache miss whose place in its tree is unknown (see
    /// `readahead` for the tree-order case). Misses that march forward
    /// through the page numbers are a scan: fetch the next stretch of pages
    /// in the background, doubling the stretch each time, up to a quarter of
    /// the cache. A random lookup prefetches nothing.
    pub(crate) fn on_miss(&self, snap: &Snapshot, pgno: u32) {
        let ps = snap.page_size.max(512) as usize;
        let max_window = ((self.cache.budget() / 4) / ps).max(1) as u32;
        let window = {
            let mut sc = self.scan.lock();
            let (last, w) = *sc;
            let seq = last != 0 && pgno > last && pgno - last <= w.max(64) + 64;
            let w = if seq { (w.max((self.cfg.read_ahead_bytes / ps) as u32) * 2).min(max_window) } else { 0 };
            *sc = (pgno, w);
            w
        };
        if window > 1 {
            let end = pgno.saturating_add(window).min(snap.db_pages);
            let pages: Vec<u32> = (pgno + 1..=end).collect();
            self.request(snap, &pages);
        }
    }

    /// Fetch pages `from .. from+n` of `snap` that are not cached, grouping
    /// neighbours stored next to each other into one range read each, and
    /// running the reads in parallel.
    pub fn prefetch(&self, snap: &Snapshot, from: u32, n: u32) -> Result<usize> {
        let end = from.saturating_add(n).min(snap.db_pages + 1);
        self.prefetch_pages(snap, from..end, true)
    }

    /// Fetch `pages` of `snap` not cached, as `prefetch` does; pages in
    /// column groups only if `groups`.
    fn prefetch_pages(&self, snap: &Snapshot, pages: impl IntoIterator<Item = u32>, with_groups: bool) -> Result<usize> {
        const GAP: u32 = 32 << 10;
        const MAX_READ: u32 = 1 << 20;
        let mut locs: Vec<(u32, Loc)> = vec![];
        let mut groups: Vec<Loc> = vec![];
        for p in pages {
            if let Some(l) = self.locate(snap, p)?
                && self.cache.get(&Key::from(&l)).is_none()
            {
                if l.obj.is_group() {
                    if !with_groups {
                        continue;
                    }
                    if !groups.iter().any(|g| g.obj == l.obj && g.off == l.off) {
                        groups.push(l);
                    }
                } else {
                    locs.push((p, l));
                }
            }
        }
        // Groups in runs: neighbours together.
        groups.sort_by_key(|g| (g.obj.0, g.off));
        let mut batches: Vec<Vec<Loc>> = vec![];
        for g in groups {
            match batches.last_mut() {
                Some(b) if g.obj.is_run() && b[0].obj == g.obj && b.len() < 64 && g.off - b.last().unwrap().off <= 1 << 20 => b.push(g),
                _ => batches.push(vec![g]),
            }
        }
        let mut in_groups = 0;
        for r in par_map(batches, self.cfg.upload_threads, |b| -> Result<usize> {
            Ok(if b[0].obj.is_run() { self.runs_whole(&b)?.iter().map(|v| v.len()).sum() } else { self.group_whole(&b[0])?.len() })
        }) {
            in_groups += r?;
        }
        locs.sort_by_key(|(_, l)| (l.obj.0, l.off));
        // Runs: (object, start offset, end offset).
        let mut runs: Vec<(ObjRef, u32, u32)> = vec![];
        for (_, l) in &locs {
            match runs.last_mut() {
                Some((o, s, e)) if *o == l.obj && l.off >= *e && l.off - *e <= GAP && l.off + l.len - *s <= MAX_READ => {
                    *e = l.off + l.len;
                }
                _ => runs.push((l.obj, l.off, l.off + l.len)),
            }
        }
        let wanted: std::collections::HashSet<(u64, u32)> = locs.iter().map(|(_, l)| (l.obj.0, l.off)).collect();
        let got = par_map(runs, self.cfg.upload_threads, |(obj, s, e)| -> Result<usize> {
            let b = self.store.get_range(&self.key(&obj.key()), s as u64, e as u64)?;
            let mut pos = 0usize;
            let mut k = 0;
            while let Some(len) = format::blob_len(&b[pos..]) {
                if pos + len > b.len() {
                    break;
                }
                let off = s + pos as u32;
                if wanted.contains(&(obj.0, off))
                    && let Ok((np, nb, _)) = format::decode_page(&b[pos..pos + len])
                {
                    let hot = page_is_hot(np, &nb);
                    self.cache.insert(Key { obj, off }, Entry::Page(nb.into()), hot);
                    k += 1;
                }
                pos += len;
            }
            Ok(k)
        });
        let mut total = in_groups;
        for g in got {
            total += g?;
        }
        self.stats.prefetched_pages.fetch_add(total as u64, Relaxed);
        Ok(total)
    }

    // ----- writing ---------------------------------------------------------

    /// Upload every in-memory overlay page now, as segment objects, so the
    /// transaction's memory use stays bounded.
    pub fn stage(&self, ov: &mut Overlay) -> Result<()> {
        let mut mem: Vec<(u32, Box<[u8]>)> = std::mem::take(&mut ov.mem).into_iter().collect();
        mem.sort_by_key(|(p, _)| *p);
        let level = self.cfg.compression_level;
        let per_seg = (self.cfg.segment_bytes / ov.page_size.max(1) as usize).max(1);
        let groups: Vec<Vec<(u32, Box<[u8]>)>> = {
            let mut g = vec![];
            let mut it = mem.into_iter().peekable();
            while it.peek().is_some() {
                g.push(it.by_ref().take(per_seg).collect());
            }
            g
        };
        let results = par_map(groups, self.cfg.upload_threads, |pages| -> Result<Vec<(u32, Loc, Box<[u8]>)>> {
            let id = format::new_id();
            let obj = ObjRef::seg(id);
            let mut body = vec![];
            let mut locs = vec![];
            for (p, data) in pages {
                let off = body.len();
                format::encode_page(p, &data, level, &mut body);
                locs.push((p, Loc { obj, off: off as u32, len: (body.len() - off) as u32 }, data));
            }
            self.store.put(&self.key(&obj.key()), body, PutMode::Overwrite)?;
            Ok(locs)
        });
        let mut first_err = None;
        for r in results {
            match r {
                Ok(locs) => {
                    for (p, l, data) in locs {
                        ov.mem_bytes -= data.len();
                        ov.staged.insert(p, l);
                        self.stats.staged_pages.fetch_add(1, Relaxed);
                        // The writer often reads back what it just wrote:
                        // keep it, so that costs no round trip.
                        let hot = page_is_hot(p, &data);
                        self.cache.insert(Key::from(&l), Entry::Page(Arc::from(data)), hot);
                    }
                }
                Err(e) => first_err = Some(e),
            }
        }
        // On failure, pages of failed groups are lost from the overlay: the
        // caller must abandon the transaction.
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Commit `ov` on top of `base`. On success the new version is the
    /// database's latest.
    pub fn commit(&self, base: &Arc<Snapshot>, ov: &Overlay) -> Result<Arc<Snapshot>> {
        if self.cfg.read_only {
            return Err(Error::Unsupported("database opened read-only".into()));
        }
        let v = base.version + 1;
        let level = self.cfg.compression_level;
        let mut inline: Vec<(u32, &[u8])> = vec![];
        let mut delta: Vec<(u32, Loc)> = vec![];
        for (p, b) in &ov.mem {
            if *p <= ov.size_pages {
                inline.push((*p, b));
            }
        }
        for (p, l) in ov.staged.iter() {
            if p <= ov.size_pages {
                delta.push((p, l));
            }
        }
        for p in ov.min_size + 1..=ov.size_pages {
            if !ov.mem.contains_key(&p) && ov.staged.get(p).is_none() {
                delta.push((p, Loc::ZERO));
            }
        }
        inline.sort_by_key(|(p, _)| *p);
        // Compress in parallel chunks, then lay out the body.
        let chunks: Vec<Vec<(u32, &[u8])>> = inline.chunks(64).map(|c| c.to_vec()).collect();
        let encoded = par_map(chunks, self.cfg.upload_threads, |c| {
            let mut out = vec![];
            for (p, d) in c {
                format::encode_page(p, d, level, &mut out);
            }
            out
        });
        let mut body = Vec::with_capacity(encoded.iter().map(|e| e.len()).sum());
        for e in &encoded {
            body.extend_from_slice(e);
        }
        let mut pos = 0usize;
        for (p, _) in &inline {
            let n = format::blob_len(&body[pos..]).expect("own encoding");
            delta.push((*p, Loc { obj: ObjRef::SELF_, off: pos as u32, len: n as u32 }));
            pos += n;
        }
        delta.sort_by_key(|(p, _)| *p);
        let txn_id: u128 = rand::random();
        let h = LogHeader {
            version: v,
            txn_id,
            page_size: ov.page_size,
            db_pages: ov.size_pages,
            ckpt: base.ckpt_ref(),
            timestamp_ms: now_ms(),
            delta,
        };
        let mut bytes = h.encode();
        bytes.extend_from_slice(&body);
        let resolved = LogHeader::decode(&bytes)?;

        let key = self.key(&format::log_key(v));
        let outcome = self.put_commit(&key, bytes, v, txn_id);
        let mut st = self.st.lock();
        if let Err(e) = outcome {
            st.stale = true;
            if matches!(e, Error::Conflict(_)) {
                self.stats.conflicts.fetch_add(1, Relaxed);
            }
            return Err(e);
        }
        self.stats.commits.fetch_add(1, Relaxed);
        // Seed the cache with what we just wrote, if it is small.
        if body.len() < self.cache.budget() / 8 {
            for (p, d) in &inline {
                if let Ok(i) = resolved.delta.binary_search_by_key(p, |e| e.0) {
                    let l = &resolved.delta[i].1;
                    self.cache.insert(Key::from(l), Entry::Page(Arc::from(*d)), page_is_hot(*p, d));
                }
            }
        }
        // Same version, same content: prefer the latest snapshot, whose
        // checkpoint may have been replaced by a merged one meanwhile.
        let mut snap = if st.latest.version == base.version { st.latest.apply(&resolved) } else { base.apply(&resolved) };
        if st.latest.version != base.version {
            // Someone in this process moved on without us: impossible under
            // the lock protocol, but never install an older state.
            st.stale = true;
        } else {
            if snap.chain >= self.cfg.checkpoint_log_entries || snap.delta.len() >= self.cfg.checkpoint_pages {
                match self.checkpoint(&snap) {
                    Ok(s) => {
                        snap = s;
                        self.maybe_auto_gc();
                    }
                    Err(e) => log::warn!("checkpoint of version {v} failed (will retry): {e}"),
                }
            }
            st.latest = Arc::new(snap);
            st.checked = Some(Instant::now());
        }
        let _ = self.hint_tx.lock().send((v, st.latest.ckpt_ref()));
        Ok(st.latest.clone())
    }

    fn put_commit(&self, key: &str, bytes: Vec<u8>, v: u64, txn_id: u128) -> Result<()> {
        let mut ambiguous = false;
        let mut last = String::new();
        for attempt in 0..=self.cfg.commit_retries {
            if attempt > 0 {
                std::thread::sleep(Duration::from_millis(20 << attempt.min(6)));
            }
            match self.store.put(key, bytes.clone(), PutMode::Create) {
                Ok(()) => return Ok(()),
                Err(StoreError::AlreadyExists) => {
                    if !ambiguous {
                        return Err(Error::Conflict(v));
                    }
                    // An earlier attempt may have landed: is it ours?
                    return match self.read_log_header(v) {
                        Ok(h) if h.txn_id == txn_id => Ok(()),
                        Ok(_) => Err(Error::Conflict(v)),
                        Err(e) => Err(Error::InDoubt(e.to_string())),
                    };
                }
                Err(e) => {
                    ambiguous = true;
                    last = e.to_string();
                }
            }
        }
        // Last resort: maybe one of the failed attempts actually landed.
        match self.read_log_header(v) {
            Ok(h) if h.txn_id == txn_id => Ok(()),
            Ok(_) => Err(Error::Conflict(v)),
            Err(Error::Store(StoreError::NotFound)) => Err(Error::InDoubt(format!("commit put failed: {last}"))),
            Err(e) => Err(Error::InDoubt(e.to_string())),
        }
    }

    /// Write the full page map of `snap` as a new checkpoint.
    pub fn checkpoint(&self, snap: &Snapshot) -> Result<Snapshot> {
        let span = LEAF_SPAN;
        let nleaves = snap.db_pages.div_ceil(span) as usize;
        let old = snap.ckpt.clone();
        let mut touched: Vec<usize> = snap.delta.keys().map(|p| ((p - 1) / span) as usize).filter(|i| *i < nleaves).collect();
        if nleaves > 0 {
            touched.push(nleaves - 1); // clears stale entries past the end
        }
        touched.sort();
        touched.dedup();
        let built = par_map(touched.clone(), self.cfg.upload_threads, |i| -> Result<Vec<u8>> {
            let mut entries = match old.as_ref().and_then(|r| r.leaves.get(i)) {
                Some(l) if l.len > 0 && old.as_ref().unwrap().leaf_span == span => (*self.load_leaf(l)?).clone(),
                _ => vec![Loc::ZERO; span as usize],
            };
            entries.resize(span as usize, Loc::ZERO);
            for (j, e) in entries.iter_mut().enumerate() {
                let p = i as u32 * span + j as u32 + 1;
                if p > snap.db_pages {
                    *e = Loc::ZERO;
                } else if let Some(l) = snap.delta.get(p) {
                    *e = *l;
                }
            }
            Ok(format::encode_leaf(&entries))
        });
        let id = format::new_id();
        let obj = ObjRef::leaf(id);
        let mut pack = vec![];
        let mut leaves: Vec<Loc> = (0..nleaves).map(|i| old.as_ref().and_then(|r| r.leaves.get(i).copied()).unwrap_or(Loc { obj: ObjRef::ZERO, off: 0, len: 0 })).collect();
        for (i, b) in touched.iter().zip(built) {
            let b = b?;
            leaves[*i] = Loc { obj, off: pack.len() as u32, len: b.len() as u32 };
            pack.extend_from_slice(&b);
        }
        if !pack.is_empty() {
            self.store.put(&self.key(&obj.key()), pack, PutMode::Overwrite)?;
        }
        let r = CkptRef { version: snap.version, id: format::new_id() };
        let root = CkptRoot { r, page_size: snap.page_size, db_pages: snap.db_pages, leaf_span: span, leaves };
        self.store.put(&self.key(&format::ckpt_key(r)), root.encode(), PutMode::Create)?;
        self.stats.checkpoints.fetch_add(1, Relaxed);
        Ok(Snapshot { version: snap.version, page_size: snap.page_size, db_pages: snap.db_pages, ckpt: Some(Arc::new(root)), delta: crate::pagemap::PageMap::new(), chain: 0 })
    }

    /// Force a checkpoint of the latest version now.
    pub fn checkpoint_now(&self) -> Result<()> {
        let mut st = self.st.lock();
        let s = self.checkpoint(&st.latest.clone())?;
        let _ = self.hint_tx.lock().send((s.version, s.ckpt_ref()));
        st.latest = Arc::new(s);
        Ok(())
    }

    /// Delete objects that no version committed within `retention` (nor the
    /// newest version) can reach. Safe to run while others read and write:
    /// anything created within `retention` is never deleted, so in-flight
    /// uploads and checkpoints are left alone.
    pub fn gc(&self, retention: Duration) -> Result<GcReport> {
        if self.cfg.read_only {
            return Err(Error::Unsupported("garbage collection needs a writer".into()));
        }
        let mut rep = GcReport::default();
        let latest = self.refresh(true)?;
        if latest.version == 0 {
            return Ok(rep);
        }
        // Our own record first: its timestamp is the bucket's clock, which
        // every other timestamp here is compared with.
        if !self.heartbeat() {
            return Err(Error::Unsupported("cannot write this machine's tracker record".into()));
        }
        let records = self.store.list(&self.key("readers/"), None)?;
        let now = records.iter().find(|m| m.key == self.record_key()).map(|m| m.modified_ms).unwrap_or_else(now_ms);
        let lease = self.cfg.reader_lease.as_millis() as u64;
        let mut reader_v = latest.version;
        let mut reader_c = u64::MAX;
        // Checkpoints someone names: live machines, the hint, ourselves, and
        // (below) every retained log entry.
        let mut named: std::collections::HashSet<(u64, u64)> = Default::default();
        let own = self.latest().ckpt_ref();
        named.insert((own.version, own.id));
        if let Some((_, Some(h))) = self.read_hint()? {
            named.insert((h.version, h.id));
        }
        // Unreferenced objects newer than this may belong to a transaction
        // in progress somewhere.
        let mut keep_since = now.saturating_sub(self.cfg.gc_grace.as_millis() as u64);
        for m in &records {
            if m.modified_ms + lease < now {
                rep.expired_readers += 1;
                // Long gone: tidy its record away.
                if m.modified_ms + 24 * 3600 * 1000 < now {
                    let _ = self.store.delete(&m.key);
                }
                continue;
            }
            let r = match self.store.get(&m.key) {
                Ok(b) => crate::tracker::Record::parse(&String::from_utf8_lossy(&b)),
                Err(StoreError::NotFound) => continue, // closed meanwhile
                Err(e) => return Err(e.into()),
            };
            let Some(r) = r else { continue };
            rep.live_readers += 1;
            if r.oldest_version == 0 {
                // A machine is starting up and does not know yet what it reads.
                rep.skipped = true;
                return Ok(rep);
            }
            reader_v = reader_v.min(r.oldest_version);
            reader_c = reader_c.min(r.oldest_ckpt);
            named.extend(r.ckpts.iter().copied());
            if let Some(age) = r.write_txn_age_ms {
                // Generous: a minute of slack for upload timestamps.
                keep_since = keep_since.min(m.modified_ms.saturating_sub(age + 60_000));
            }
        }
        let cutoff = now.saturating_sub(retention.as_millis() as u64);
        let logs = self.store.list(&self.key("log/"), None)?;
        let ver = |k: &str| k.rsplit('/').next().and_then(|x| x.parse::<u64>().ok());
        // Oldest version that must stay readable: the oldest any live machine
        // uses, and anything within the retention window.
        let vmin = logs
            .iter()
            .filter(|m| retention > Duration::ZERO && m.modified_ms >= cutoff)
            .filter_map(|m| ver(&m.key))
            .filter(|v| *v <= latest.version)
            .min()
            .unwrap_or(latest.version)
            .min(latest.version)
            .min(reader_v);
        // The checkpoint it was built from, or an older one a machine
        // reports using. Snapshots are always built on that or newer.
        let cmin = match self.read_log_header(vmin) {
            Ok(h) => h.ckpt.version,
            // Version 0 (no log) or already gone: rely on what readers report.
            Err(Error::Store(StoreError::NotFound)) if reader_c != u64::MAX => reader_c,
            Err(e) => return Err(e),
        }
        .min(reader_c);
        rep.oldest_version_kept = vmin;
        rep.oldest_checkpoint_kept = cmin;

        if self.cfg.merge_below_bytes > 0 {
            let mut sizes: HashMap<String, u64> = logs.iter().map(|m| (m.key.clone(), m.size)).collect();
            sizes.extend(self.store.list(&self.key("seg/"), None)?.into_iter().map(|m| (m.key, m.size)));
            match self.merge(&sizes) {
                Ok((objects, pages, bytes)) => {
                    rep.merged_objects = objects;
                    rep.merged_pages = pages;
                    rep.merged_bytes = bytes;
                }
                // Merging is an optimisation: a failure leaves things as they were.
                Err(e) => log::warn!("{}: merge stopped: {e}", self.name),
            }
        }

        let mut live: std::collections::HashSet<String> = Default::default();
        let mark = |l: &Loc, live: &mut std::collections::HashSet<String>| {
            if !l.is_zero() && l.obj != ObjRef::SELF_ {
                live.insert(self.key(&l.obj.key()));
            }
        };
        // Log entries after the oldest kept checkpoint: needed to rebuild
        // any retained version from it.
        let kept_logs: Vec<u64> = logs.iter().filter_map(|m| ver(&m.key)).filter(|v| *v > cmin).collect();
        for h in par_map(kept_logs, self.cfg.upload_threads, |v| self.read_log_header(v)) {
            let h = match h {
                Ok(h) => h,
                Err(Error::Store(StoreError::NotFound)) => continue,
                Err(e) => return Err(e),
            };
            live.insert(self.key(&format::log_key(h.version)));
            if h.version >= vmin {
                named.insert((h.ckpt.version, h.ckpt.id));
            }
            for (_, l) in &h.delta {
                mark(l, &mut live);
            }
        }
        // Checkpoints from cmin on, their manifest leaves, and every page
        // those leaves point at.
        let ckpts = self.store.list(&self.key("ckpt/"), None)?;
        let mut leaf_locs: std::collections::HashSet<Loc> = Default::default();
        for m in &ckpts {
            let name = m.key.rsplit('/').next().unwrap_or("");
            let v: Option<u64> = name.split('-').next().and_then(|x| x.parse().ok());
            let id: Option<u64> = name.split('-').nth(1).and_then(|x| u64::from_str_radix(x, 16).ok());
            // Newer than the oldest in use: kept. At (or below) it: only the
            // ones somebody names; a checkpoint replaced by a merged one of
            // the same version goes.
            let keep = match (v, id) {
                (Some(v), Some(id)) => v > cmin || named.contains(&(v, id)),
                _ => true,
            };
            if keep {
                live.insert(m.key.clone());
                let root = CkptRoot::decode(&self.store.get(&m.key)?)?;
                for l in root.leaves.iter().filter(|l| l.len > 0) {
                    mark(l, &mut live);
                    leaf_locs.insert(*l);
                }
            }
        }
        for leaf in par_map(leaf_locs.into_iter().collect(), self.cfg.upload_threads, |l| self.load_leaf(&l)) {
            for l in leaf?.iter() {
                mark(l, &mut live);
            }
        }
        // Sweep.
        let mut doomed: Vec<(String, u64)> = vec![];
        for dir in ["log/", "ckpt/", "leaf/", "seg/"] {
            let metas = if dir == "log/" { logs.clone() } else if dir == "ckpt/" { ckpts.clone() } else { self.store.list(&self.key(dir), None)? };
            for m in metas {
                rep.objects_seen += 1;
                if live.contains(&m.key) || m.modified_ms >= keep_since || (retention > Duration::ZERO && m.modified_ms >= cutoff) {
                    continue;
                }
                doomed.push((m.key, m.size));
            }
        }
        // Temporary-file overflow: only abandoned ones (a day old).
        let tmp_cutoff = now.saturating_sub(retention.max(Duration::from_secs(86_400)).as_millis() as u64);
        for m in self.store.list(&format!("{}tmp/", self.cfg.prefix), None)? {
            rep.objects_seen += 1;
            if m.modified_ms < tmp_cutoff {
                doomed.push((m.key, m.size));
            }
        }
        // Make sure readers that were idle can find the newest version even
        // if the log entries after theirs go away.
        let newest = self.latest();
        self.store.put(&self.key("latest"), hint_text(newest.version, newest.ckpt_ref()).into_bytes(), PutMode::Overwrite)?;
        let results = par_map(doomed, self.cfg.upload_threads, |(k, size)| (self.store.delete(&k), size));
        for (r, size) in results {
            match r {
                Ok(()) => {
                    rep.objects_deleted += 1;
                    rep.bytes_deleted += size;
                }
                Err(e) => {
                    rep.delete_errors += 1;
                    log::warn!("gc: delete failed: {e}");
                }
            }
        }
        self.stats.gc_runs.fetch_add(1, Relaxed);
        Ok(rep)
    }

    /// Every b-tree of `snap` walked in key order. Returns each page's rank
    /// in that order (`u32::MAX`: in no tree, such as overflow and free
    /// pages) and, per tree, its leaves in order. Each tree's interior
    /// pages come just before the leaves they list. Reads interior pages
    /// only (and the first leaf under each bottom interior page is never
    /// read: all children of a page are at the same depth).
    /// Each page's position in tree order, each tree's leaves in key order,
    /// and for each tree whether it is a table (rowid) tree.
    pub fn tree_order(&self, snap: &Snapshot) -> Result<(Vec<u32>, Vec<Vec<u32>>, Vec<bool>)> {
        let mut rank = vec![u32::MAX; snap.db_pages as usize + 1];
        let mut trees: Vec<Vec<u32>> = vec![];
        let mut tables: Vec<bool> = vec![];
        let Some(p1) = self.page_arc(snap, 1)? else { return Ok((rank, trees, tables)) };
        let usable = crate::btree::usable_size(&p1);
        // Roots: the schema tree (page 1) lists the others.
        let mut roots = vec![1u32];
        let mut stack = vec![(1u32, p1)];
        while let Some((pg, data)) = stack.pop() {
            match crate::btree::children(pg, &data) {
                Some(ch) => {
                    for c in ch {
                        if let Some(d) = self.page_arc(snap, c)? {
                            stack.push((c, d));
                        }
                    }
                }
                None => roots.extend(crate::btree::schema_roots(pg, &data, usable)),
            }
        }
        roots.sort_unstable();
        roots.dedup();
        let mut next = 0u32;
        let mut put = |p: u32, rank: &mut Vec<u32>| {
            if let Some(r) = rank.get_mut(p as usize)
                && *r == u32::MAX
            {
                *r = next;
                next += 1;
            }
        };
        for root in roots {
            let mut leaves = vec![];
            // (page, its children, whether those children are leaves)
            let mut stack: Vec<(Vec<u32>, usize, bool)> = vec![];
            put(root, &mut rank);
            let root_page = self.page_arc(snap, root)?;
            tables.push(root_page.as_ref().is_some_and(|d| {
                matches!(crate::btree::page_type(root, d), crate::btree::INTERIOR_TABLE | crate::btree::LEAF_TABLE)
            }));
            if let Some(d) = root_page
                && let Some(ch) = crate::btree::children(root, &d)
            {
                // Pages in column groups are table leaves: no need to read one.
                let leafy = self.in_group(snap, ch[0])
                    || match self.page_arc(snap, ch[0])? {
                        Some(c) => !crate::btree::is_interior(ch[0], &c),
                        None => true,
                    };
                stack.push((ch, 0, leafy));
            } else {
                leaves.push(root);
            }
            while let Some((ch, i, leafy)) = stack.last_mut() {
                if *i >= ch.len() {
                    stack.pop();
                    continue;
                }
                let c = ch[*i];
                *i += 1;
                put(c, &mut rank);
                if *leafy {
                    leaves.push(c);
                    continue;
                }
                let Some(d) = self.page_arc(snap, c)? else { continue };
                let Some(gc) = crate::btree::children(c, &d) else { continue };
                let leafy = self.in_group(snap, gc[0])
                    || match self.page_arc(snap, gc[0])? {
                        Some(x) => !crate::btree::is_interior(gc[0], &x),
                        None => true,
                    };
                stack.push((gc, 0, leafy));
            }
            trees.push(leaves);
        }
        Ok((rank, trees, tables))
    }

    /// Copy live pages into large objects laid out in tree order (each
    /// table's and index's pages together, in key order, so a scan reads
    /// long stretches), then write a checkpoint of the same version
    /// pointing at the copies. Objects copied: those that are small or
    /// mostly dead, and those holding a tree whose leaves are badly out of
    /// order in storage. Content is unchanged; the old objects become
    /// garbage once no reader uses the old checkpoint. `sizes`: object key
    /// -> size in bytes. Returns (objects merged, pages copied, bytes copied).
    pub fn merge(&self, sizes: &HashMap<String, u64>) -> Result<(u64, u64, u64)> {
        let snap = self.latest();
        let Some(root) = snap.ckpt.clone() else { return Ok((0, 0, 0)) };
        // Every page the checkpoint maps, grouped by the object holding it.
        let leaf_idx: Vec<usize> = (0..root.leaves.len()).filter(|i| root.leaves[*i].len > 0).collect();
        let leaves = par_map(leaf_idx.clone(), self.cfg.upload_threads, |i| self.load_leaf(&root.leaves[i]));
        let mut by_obj: HashMap<ObjRef, Vec<(u32, Loc)>> = HashMap::new();
        let mut loc_of: Vec<Loc> = vec![Loc::ZERO; root.db_pages as usize + 1];
        for (i, leaf) in leaf_idx.iter().zip(leaves) {
            for (j, l) in leaf?.iter().enumerate() {
                let p = *i as u32 * root.leaf_span + j as u32 + 1;
                if !l.is_zero() && p <= root.db_pages {
                    by_obj.entry(l.obj).or_default().push((p, *l));
                    loc_of[p as usize] = *l;
                }
            }
        }
        // The checkpoint alone (no log entries on top): its trees.
        let base = Snapshot { version: root.r.version, page_size: root.page_size, db_pages: root.db_pages, ckpt: Some(root.clone()), delta: Default::default(), chain: 0 };
        let (rank, trees, tables) = self.tree_order(&base)?;
        // Leaves of large tables are stored in column groups (`colgroup`):
        // page -> its tree, for those.
        let mut grouped_tree: HashMap<u32, usize> = HashMap::new();
        for (i, t) in trees.iter().enumerate() {
            if tables[i] && t.len() >= GROUP_MIN_LEAVES {
                grouped_tree.extend(t.iter().map(|&p| (p, i)));
            }
        }
        // Trees a scan would read in many small pieces: fewer than 3 in 4
        // of their consecutive leaves are stored one after the other.
        let mut disordered: std::collections::HashSet<ObjRef> = Default::default();
        for t in &trees {
            if t.len() < self.cfg.relayout_min_leaves.max(2) {
                continue;
            }
            let adjacent = t
                .windows(2)
                .filter(|w| {
                    let (a, b) = (loc_of[w[0] as usize], loc_of[w[1] as usize]);
                    a.obj == b.obj && (b.off == a.off && a.obj.is_group() || a.obj.is_run() && b.off > a.off && b.off - a.off <= 1 << 20 || b.off >= a.off + a.span() && b.off - (a.off + a.span()) <= 64 << 10)
                })
                .count();
            if adjacent * 4 < (t.len() - 1) * 3 {
                disordered.extend(t.iter().map(|p| loc_of[*p as usize]).filter(|l| !l.is_zero()).map(|l| l.obj));
            }
        }
        // Objects holding leaves of large tables not yet in column groups.
        for (&p, _) in &grouped_tree {
            let l = loc_of[p as usize];
            if !l.is_zero() && !l.obj.is_group() {
                disordered.insert(l.obj);
            }
        }
        // Pages of one object, whatever kind of reference (pages and column
        // groups) points into it.
        let mut by_key: HashMap<String, Vec<(u32, Loc)>> = HashMap::new();
        for (obj, pages) in by_obj {
            by_key.entry(obj.key()).or_default().extend(pages);
        }
        let by_obj: Vec<(ObjRef, Vec<(u32, Loc)>)> = by_key.into_values().map(|v| (v[0].1.obj, v)).collect();
        let disordered: std::collections::HashSet<String> = disordered.into_iter().map(|o| o.key()).collect();
        let mut cands: Vec<(u64, ObjRef, Vec<(u32, Loc)>)> = vec![];
        let mut small = 0;
        for (obj, pages) in by_obj {
            let Some(size) = sizes.get(&self.key(&obj.key())).copied() else { continue };
            let mut seen_groups = std::collections::HashSet::new();
            let live: u64 = pages.iter().filter(|(_, l)| !l.obj.is_group() || seen_groups.insert(if l.obj.is_run() { l.run_start() } else { l.off })).map(|(_, l)| l.span() as u64).sum();
            let small_or_dead = size < self.cfg.merge_below_bytes || live * 2 < size;
            small += small_or_dead as usize;
            if small_or_dead || disordered.contains(&obj.key()) {
                cands.push((size, obj, pages));
            }
        }
        if small < self.cfg.merge_min_objects.max(2) && disordered.is_empty() || cands.is_empty() {
            return Ok((0, 0, 0));
        }
        cands.sort_by_key(|c| c.0);
        let mut budget = self.cfg.merge_budget_bytes;
        let mut chosen = vec![];
        for (_, obj, pages) in cands {
            let mut seen_groups = std::collections::HashSet::new();
            let live: u64 = pages.iter().filter(|(_, l)| !l.obj.is_group() || seen_groups.insert(if l.obj.is_run() { l.run_start() } else { l.off })).map(|(_, l)| l.span() as u64).sum();
            if live > budget && !chosen.is_empty() {
                break;
            }
            budget = budget.saturating_sub(live);
            chosen.push((obj, pages));
        }
        let n_objects = chosen.len() as u64;
        // Fetch the page blobs as stored (no re-compression), one range read
        // per stretch of neighbouring pages; pages in column groups by
        // reading their groups whole.
        const GAP: u32 = 64 << 10;
        let mut reads: Vec<(ObjRef, u32, u32, Vec<(u32, Loc)>)> = vec![];
        let mut group_reads: Vec<(Loc, Vec<u32>)> = vec![];
        for (_, mut pages) in chosen {
            pages.sort_by_key(|(_, l)| (l.obj.kind(), l.off, l.slot()));
            for (p, l) in pages {
                if l.obj.is_group() {
                    match group_reads.last_mut() {
                        Some((g, ps)) if g.obj == l.obj && g.off == l.off => ps.push(p),
                        _ => group_reads.push((l, vec![p])),
                    }
                    continue;
                }
                match reads.last_mut() {
                    Some((o, _, e, ps)) if *o == l.obj && l.off >= *e && l.off - *e <= GAP => {
                        *e = l.off + l.len;
                        ps.push((p, l));
                    }
                    _ => reads.push((l.obj, l.off, l.off + l.len, vec![(p, l)])),
                }
            }
        }
        // (page, stored blob if it has one, page content)
        type Got = Vec<(u32, Option<Vec<u8>>, Vec<u8>)>;
        let fetched = par_map(reads, self.cfg.upload_threads, |(obj, s, e, ps)| -> Result<Got> {
            let b = self.store.get_range(&self.key(&obj.key()), s as u64, e as u64)?;
            let mut out = vec![];
            for (p, l) in ps {
                let blob = b.get((l.off - s) as usize..(l.off - s + l.len) as usize).ok_or_else(|| format::FormatError::Corrupt("short read while merging".into()))?;
                let (got, page, _) = format::decode_page(blob)?; // also checks the checksum
                if got != p {
                    return Err(format::FormatError::Corrupt(format!("merge: expected page {p}, found {got}")).into());
                }
                out.push((p, Some(blob.to_vec()), page));
            }
            Ok(out)
        });
        // Groups in runs: each run read whole, once.
        let (run_reads, group_reads): (Vec<(Loc, Vec<u32>)>, Vec<(Loc, Vec<u32>)>) = group_reads.into_iter().partition(|(l, _)| l.obj.is_run());
        let mut by_run_obj: HashMap<ObjRef, Vec<(Loc, Vec<u32>)>> = HashMap::new();
        for r in run_reads {
            by_run_obj.entry(r.0.obj).or_default().push(r);
        }
        let fetched_runs = par_map(by_run_obj.into_values().collect(), self.cfg.upload_threads, |mut v: Vec<(Loc, Vec<u32>)>| -> Result<Got> {
            v.sort_by_key(|(l, _)| l.off);
            let key = self.key(&v[0].0.obj.key());
            let mut out = vec![];
            // The run read last: its start, and its groups' pages by offset
            // of head.
            let mut cur: Option<(u32, HashMap<u32, HashMap<u32, Vec<u8>>>)> = None;
            for (l, ps) in v {
                let start = l.run_start();
                if cur.as_ref().map(|c| c.0) != Some(start) {
                    let b = self.store.get_range(&key, start as u64, (start + l.span()) as u64)?;
                    let groups = crate::colgroup::decode_run(&b)?.into_iter().map(|(h, pages)| (start + h, pages.into_iter().collect())).collect();
                    cur = Some((start, groups));
                }
                let (_, groups) = cur.as_ref().unwrap();
                let pages = groups.get(&l.off).ok_or_else(|| format::FormatError::Corrupt("merge: column group missing from its run".into()))?;
                for p in ps {
                    let page = pages.get(&p).ok_or_else(|| format::FormatError::Corrupt(format!("merge: page {p} missing from its column group")))?;
                    out.push((p, None, page.clone()));
                }
            }
            Ok(out)
        });
        let fetched_groups = par_map(group_reads, self.cfg.upload_threads, |(l, ps)| -> Result<Got> {
            let b = self.store.get_range(&self.key(&l.obj.key()), l.off as u64, (l.off + l.span()) as u64)?;
            let all: HashMap<u32, Vec<u8>> = crate::colgroup::decode_all(&b)?.into_iter().collect();
            ps.into_iter()
                .map(|p| match all.get(&p) {
                    Some(page) => Ok((p, None, page.clone())),
                    None => Err(format::FormatError::Corrupt(format!("merge: page {p} missing from its column group")).into()),
                })
                .collect()
        });
        let mut pages: Got = vec![];
        for f in fetched.into_iter().chain(fetched_groups).chain(fetched_runs) {
            pages.extend(f?);
        }
        // Tree order; pages in no tree (overflow, free) after, by number.
        pages.sort_by_key(|b| (rank.get(b.0 as usize).copied().unwrap_or(u32::MAX), b.0));
        let usable = self.page_arc(&base, 1)?.map(|p1| crate::btree::usable_size(&p1)).unwrap_or(0);
        let level = self.cfg.compression_level;
        // Items to store: single pages (as stored, or encoded now), column
        // groups (runs of neighbouring leaves of one large table), and runs
        // of such groups laid out column by column.
        enum Item {
            Page(u32, Vec<u8>),
            Group(Vec<u32>, Vec<u8>),
            /// (pages, head offset, own bytes) per group, and the bytes.
            Run(Vec<(Vec<u32>, u32, u32)>, Vec<u8>),
        }
        impl Item {
            fn len(&self) -> usize {
                match self {
                    Item::Page(_, b) | Item::Group(_, b) | Item::Run(_, b) => b.len(),
                }
            }
        }
        let mut items: Vec<Item> = vec![];
        let mut run: Vec<(u32, Vec<u8>)> = vec![];
        let mut run_tree = usize::MAX;
        let mut run_bytes = 0usize;
        // Encoded groups of one table waiting to be laid out together.
        let mut pending: Vec<(Vec<u32>, crate::colgroup::Encoded)> = vec![];
        let run_max = self.cfg.segment_bytes.min(RUN_MAX_BYTES);
        let emit = |pending: &mut Vec<(Vec<u32>, crate::colgroup::Encoded)>, items: &mut Vec<Item>| {
            match pending.len() {
                0 => {}
                1 => {
                    let (ps, e) = pending.pop().unwrap();
                    match crate::colgroup::lay_out(&e) {
                        Some((mut g, _)) => {
                            // Keys of pages in a group are its offset plus
                            // their index: groups must be at least 256 bytes
                            // apart.
                            g.resize(g.len().max(crate::colgroup::MAX_PAGES), 0);
                            items.push(Item::Group(ps, g));
                        }
                        None => unreachable!("a group too large to lay out"),
                    }
                }
                _ => {
                    let enc: Vec<crate::colgroup::Encoded> = pending.iter_mut().map(|(_, e)| std::mem::replace(e, crate::colgroup::Encoded { pages: 0, page_size: 0, reserve: 0, parts: vec![] })).collect();
                    let (bytes, shares) = crate::colgroup::lay_out_run(&enc).expect("run fits");
                    let groups = pending.drain(..).zip(shares).map(|((ps, _), (h, own))| (ps, h, own)).collect();
                    items.push(Item::Run(groups, bytes));
                }
            }
            pending.clear();
        };
        let flush = |run: &mut Vec<(u32, Vec<u8>)>, items: &mut Vec<Item>, pending: &mut Vec<(Vec<u32>, crate::colgroup::Encoded)>| {
            if run.is_empty() {
                return;
            }
            let refs: Vec<(u32, &[u8])> = run.iter().map(|(p, b)| (*p, b.as_slice())).collect();
            match crate::colgroup::encode_parts(&refs, usable, level) {
                Some(e) => {
                    // Lay neighbouring groups out together until each column
                    // of the run is a worthwhile read on its own.
                    let cols = pending.iter().map(|(_, e)| e.parts.len() - 1).max().unwrap_or(0).max(1);
                    let col_bytes: usize = pending.iter().map(|(_, e)| e.column_bytes()).sum();
                    let all: usize = pending.iter().map(|(_, e)| e.stored_bytes()).sum();
                    if !pending.is_empty() && (col_bytes / cols >= RUN_COLUMN_BYTES || all + e.stored_bytes() > run_max || pending.len() >= RUN_MAX_GROUPS) {
                        emit(pending, items);
                    }
                    pending.push((run.iter().map(|(p, _)| *p).collect(), e));
                }
                None => {
                    emit(pending, items);
                    for (p, page) in run.iter() {
                        let mut b = vec![];
                        format::encode_page(*p, page, level, &mut b);
                        items.push(Item::Page(*p, b));
                    }
                }
            }
            run.clear();
        };
        for (p, blob, page) in pages {
            let tree = grouped_tree.get(&p).copied();
            let leaf = page.first() == Some(&crate::btree::LEAF_TABLE) && p > 1;
            match tree {
                Some(t) if leaf && usable > 0 => {
                    if t != run_tree {
                        flush(&mut run, &mut items, &mut pending);
                        emit(&mut pending, &mut items);
                        run_bytes = 0;
                    } else if run.len() >= crate::colgroup::MAX_PAGES || run_bytes + page.len() > self.cfg.group_bytes {
                        flush(&mut run, &mut items, &mut pending);
                        run_bytes = 0;
                    }
                    run_tree = t;
                    run_bytes += page.len();
                    run.push((p, page));
                }
                _ => {
                    flush(&mut run, &mut items, &mut pending);
                    emit(&mut pending, &mut items);
                    run_bytes = 0;
                    run_tree = usize::MAX;
                    let b = blob.unwrap_or_else(|| {
                        let mut b = vec![];
                        format::encode_page(p, &page, level, &mut b);
                        b
                    });
                    items.push(Item::Page(p, b));
                }
            }
        }
        flush(&mut run, &mut items, &mut pending);
        emit(&mut pending, &mut items);
        // Single pages first, then groups: the interior pages of a tree then
        // sit together, and reading one with its neighbours brings the
        // others rather than the start of a group.
        let (mut items, groups): (Vec<Item>, Vec<Item>) = items.into_iter().partition(|it| matches!(it, Item::Page(..)));
        items.extend(groups);
        // Pack into large objects.
        let mut objects: Vec<Vec<Item>> = vec![];
        let mut cur_len = 0usize;
        for it in items {
            let n = it.len();
            if objects.is_empty() || cur_len + n > self.cfg.segment_bytes {
                objects.push(vec![]);
                cur_len = 0;
            }
            cur_len += n;
            objects.last_mut().unwrap().push(it);
        }
        let uploaded = par_map(objects, self.cfg.upload_threads, |g| -> Result<Vec<(u32, Loc)>> {
            let id = format::new_id();
            let obj = ObjRef::seg(id);
            let mut body = Vec::with_capacity(g.iter().map(|it| it.len()).sum());
            let mut locs = vec![];
            for it in g {
                match it {
                    Item::Page(p, blob) => {
                        locs.push((p, Loc { obj, off: body.len() as u32, len: blob.len() as u32 }));
                        body.extend_from_slice(&blob);
                    }
                    Item::Group(ps, bytes) => {
                        self.stats.grouped_pages.fetch_add(ps.len() as u64, Relaxed);
                        for (slot, p) in ps.into_iter().enumerate() {
                            locs.push((p, Loc::in_group(id, body.len() as u32, bytes.len() as u32, slot as u8)));
                        }
                        body.extend_from_slice(&bytes);
                    }
                    Item::Run(groups, bytes) => {
                        // Runs start and end on a multiple of RUN_UNIT: the
                        // page map then holds where each run is exactly.
                        let unit = format::RUN_UNIT as usize;
                        body.resize(body.len().div_ceil(unit) * unit, 0);
                        let base = body.len() as u32;
                        let len = (bytes.len().div_ceil(unit) * unit) as u32;
                        for (ps, h, _) in groups {
                            self.stats.grouped_pages.fetch_add(ps.len() as u64, Relaxed);
                            self.stats.run_pages.fetch_add(ps.len() as u64, Relaxed);
                            for (slot, p) in ps.into_iter().enumerate() {
                                locs.push((p, Loc::in_run(id, base + h, base, len, slot as u8)));
                            }
                        }
                        body.extend_from_slice(&bytes);
                        body.resize(base as usize + len as usize, 0);
                    }
                }
            }
            self.store.put(&self.key(&obj.key()), body, PutMode::Overwrite)?;
            Ok(locs)
        });
        let mut moved: crate::pagemap::PageMap = Default::default();
        for u in uploaded {
            for (p, l) in u? {
                moved.insert(p, l);
            }
        }
        let n_pages = moved.len() as u64;
        let n_bytes: u64 = moved.iter().map(|(_, l)| if l.obj.is_group() { 0 } else { l.len as u64 }).sum();
        // The same version, with the moved pages' new locations.
        let merged = Snapshot { version: root.r.version, page_size: root.page_size, db_pages: root.db_pages, ckpt: Some(root.clone()), delta: moved, chain: 0 };
        let mut new_snap = self.checkpoint(&merged)?;
        let new_root = new_snap.ckpt.clone().expect("checkpoint has a root");
        // Adopt it, if the writer has not moved to another checkpoint.
        let mut st = self.st.lock();
        let cur = st.latest.clone();
        if cur.ckpt.as_ref().is_some_and(|c| c.r == root.r) {
            new_snap.version = cur.version;
            new_snap.db_pages = cur.db_pages;
            new_snap.page_size = cur.page_size;
            new_snap.delta = cur.delta.clone();
            new_snap.chain = cur.chain;
            st.latest = Arc::new(new_snap);
            let _ = self.hint_tx.lock().send((cur.version, new_root.r));
        }
        drop(st);
        self.stats.merges.fetch_add(1, Relaxed);
        Ok((n_objects, n_pages, n_bytes))
    }

    /// Number of distinct objects the newest checkpoint points pages at.
    pub fn referenced_objects(&self) -> Result<usize> {
        let snap = self.latest();
        let Some(root) = snap.ckpt.clone() else { return Ok(0) };
        let mut objs = std::collections::HashSet::new();
        for l in root.leaves.iter().filter(|l| l.len > 0) {
            for e in self.load_leaf(l)?.iter() {
                if !e.is_zero() {
                    objs.insert(e.obj);
                }
            }
        }
        Ok(objs.len())
    }

    fn maybe_auto_gc(&self) {
        let every = self.cfg.gc_every_checkpoints as u64;
        if every == 0 || self.stats.checkpoints.load(Relaxed) % every != 0 {
            return;
        }
        let Some(me) = self.me.upgrade() else { return };
        if self.gc_running.swap(true, Relaxed) {
            return;
        }
        let spawned = std::thread::Builder::new().name("cloudsqlite-gc".into()).spawn(move || {
            match me.gc(me.cfg.gc_retention) {
                Ok(r) => log::info!("gc of {}: {r:?}", me.name),
                Err(e) => log::warn!("gc of {} stopped: {e}", me.name),
            }
            me.gc_running.store(false, Relaxed);
        });
        if spawned.is_err() {
            self.gc_running.store(false, Relaxed);
        }
    }

    pub fn mark_stale(&self) {
        self.st.lock().stale = true;
    }
}
