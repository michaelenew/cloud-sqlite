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
    /// Memory for decoded pages and manifest leaves.
    pub mem_cache_bytes: usize,
    /// Optional local-disk tier: directory and byte budget.
    pub disk_cache: Option<(PathBuf, u64)>,
    /// Changed pages held in memory before being uploaded early.
    pub write_buffer_bytes: usize,
    /// Size of each early-upload object.
    pub segment_bytes: usize,
    /// Memory per temporary file before it overflows.
    pub scratch_mem_bytes: usize,
    /// Where temporary files overflow. `None`: to `{prefix}tmp/` in the bucket.
    pub scratch_dir: Option<PathBuf>,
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
    pub commit_retries: u32,
    /// On open, fetch the page map and every b-tree interior page in the
    /// background, so cold lookups cost about one round trip.
    pub warm_on_open: bool,
}

impl Config {
    pub fn new(store: Arc<dyn Store>) -> Config {
        Config {
            store,
            prefix: String::new(),
            mem_cache_bytes: 64 << 20,
            disk_cache: None,
            write_buffer_bytes: 64 << 20,
            segment_bytes: 16 << 20,
            scratch_mem_bytes: 8 << 20,
            scratch_dir: None,
            read_only: false,
            refresh_interval: Duration::from_secs(1),
            read_ahead_bytes: 128 << 10,
            compression_level: 1,
            checkpoint_log_entries: 64,
            checkpoint_pages: 50_000,
            upload_threads: 8,
            commit_retries: 3,
            warm_on_open: true,
        }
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
    pub delta: im::HashMap<u32, Loc>,
    /// Log entries applied on top of `ckpt`.
    pub chain: u32,
}

impl Snapshot {
    pub fn empty() -> Snapshot {
        Snapshot { version: 0, page_size: 0, db_pages: 0, ckpt: None, delta: im::HashMap::new(), chain: 0 }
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
            s.delta.retain(|p, _| *p <= n);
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
    pub pages: HashMap<u32, OPage>,
    pub mem_bytes: usize,
    pub touched: bool,
}

pub enum OPage {
    Mem(Box<[u8]>),
    Staged(Loc),
}

impl Overlay {
    pub fn new(base: &Snapshot) -> Overlay {
        Overlay {
            page_size: base.page_size,
            size_pages: base.db_pages,
            min_size: base.db_pages,
            pages: HashMap::new(),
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
    /// Pages brought in by sequential-scan prefetch.
    pub prefetched_pages: AtomicU64,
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
    hint_tx: Mutex<mpsc::Sender<u64>>,
    pub stats: DbStats,
    /// Scan detector: the last missed page and the current prefetch window.
    scan: Mutex<(u32, u32)>,
}

fn page_is_hot(pgno: u32, p: &[u8]) -> bool {
    let i = if pgno == 1 { 100 } else { 0 };
    pgno == 1 || matches!(p.get(i), Some(0x02) | Some(0x05))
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
            None => None,
        };
        let store = Arc::new(Counting::new(cfg.store.clone()));
        let prefix = format!("{}{}/", cfg.prefix, name);
        let (tx, rx) = mpsc::channel::<u64>();
        {
            // Writes the "latest" hint in the background, coalescing bursts.
            let store = store.clone();
            let key = format!("{prefix}latest");
            std::thread::Builder::new()
                .name("cloudsqlite-hint".into())
                .spawn(move || {
                    while let Ok(mut v) = rx.recv() {
                        while let Ok(n) = rx.try_recv() {
                            v = v.max(n);
                        }
                        if let Err(e) = store.put(&key, v.to_string().into_bytes(), PutMode::Overwrite) {
                            log::warn!("could not update latest hint: {e}");
                        }
                    }
                })
                .expect("spawn");
        }
        let db = Arc::new(Database {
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
        });
        let snap = db.load_latest()?;
        let mut st = db.st.lock();
        st.latest = Arc::new(snap);
        st.checked = Some(Instant::now());
        drop(st);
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
    fn load_latest(&self) -> Result<Snapshot> {
        let hint = match self.store.get(&self.key("latest")) {
            Ok(b) => String::from_utf8_lossy(&b).trim().parse::<u64>().ok(),
            Err(StoreError::NotFound) => None,
            Err(e) => return Err(e.into()),
        };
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
        let base = self.build(h.ckpt, h.version, vec![h])?;
        let newer = self.discover(base.version)?;
        Ok(newer.iter().fold(base, |s, h| s.apply(h)))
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
            Some(r) => Snapshot { version: r.r.version, page_size: r.page_size, db_pages: r.db_pages, ckpt: root.clone(), delta: im::HashMap::new(), chain: 0 },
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
        if let Some(last) = news.last() {
            let grown = cur.delta.len() + news.iter().map(|h| h.delta.len()).sum::<usize>();
            let rebase = last.ckpt.version > cur.ckpt_ref().version
                && (grown > self.cfg.checkpoint_pages || cur.chain as usize + news.len() > 2 * self.cfg.checkpoint_log_entries as usize);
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
        let loc = match snap.delta.get(&pgno) {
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
        if let Some(Entry::Page(p)) = self.cache.get(&k) {
            return Ok(p);
        }
        self.stats.page_fetches.fetch_add(1, Relaxed);
        let want = (loc.len as usize).max(self.cfg.read_ahead_bytes) as u64;
        let b = self.store.get_range(&self.key(&loc.obj.key()), loc.off as u64, loc.off as u64 + want)?;
        let (got_pgno, page, mut pos) = format::decode_page(&b)?;
        if got_pgno != pgno || pos != loc.len as usize {
            return Err(format::FormatError::Corrupt(format!("expected page {pgno} at {:?}, found page {got_pgno}", loc)).into());
        }
        let page: Arc<[u8]> = page.into();
        self.cache.insert(k, Entry::Page(page.clone()), page_is_hot(pgno, &page));
        // Neighbours that came along with the read: keep them, but never
        // let read-ahead push out more than a quarter of the cache.
        let limit = b.len().min(loc.len as usize + self.cache.budget() / 4);
        while let Some(n) = format::blob_len(&b[pos..]) {
            if pos + n > limit {
                break;
            }
            let nk = Key { obj: loc.obj, off: loc.off + pos as u32 };
            if let Ok((np, nb, _)) = format::decode_page(&b[pos..pos + n]) {
                let hot = page_is_hot(np, &nb);
                self.cache.insert(nk, Entry::Page(nb.into()), hot);
            }
            pos += n;
        }
        Ok(page)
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
            let firsts: Vec<u32> = below.iter().map(|c| c[0]).collect();
            let mut next = vec![];
            for ((p, d), ch) in par_map(firsts, t, |p| (p, self.page_arc(snap, p))).into_iter().zip(below) {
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

    /// Called on a cache miss. Misses that march forward through the page
    /// numbers are a scan: fetch the next stretch of pages with parallel
    /// range reads, doubling the stretch each time, up to a quarter of the
    /// cache. A random lookup prefetches nothing.
    fn on_miss(&self, snap: &Snapshot, pgno: u32) {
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
            if let Err(e) = self.prefetch(snap, pgno, window) {
                log::debug!("prefetch from page {pgno} failed: {e}");
            }
        }
    }

    /// Fetch pages `from .. from+n` of `snap` that are not cached, grouping
    /// neighbours stored next to each other into one range read each, and
    /// running the reads in parallel.
    pub fn prefetch(&self, snap: &Snapshot, from: u32, n: u32) -> Result<usize> {
        const GAP: u32 = 32 << 10;
        const MAX_READ: u32 = 1 << 20;
        let end = from.saturating_add(n).min(snap.db_pages + 1);
        let mut locs: Vec<(u32, Loc)> = vec![];
        for p in from..end {
            if let Some(l) = self.locate(snap, p)?
                && self.cache.get(&Key::from(&l)).is_none()
            {
                locs.push((p, l));
            }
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
        let mut total = 0;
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
        let mut mem: Vec<(u32, Box<[u8]>)> = vec![];
        let pgnos: Vec<u32> = ov.pages.iter().filter(|(_, p)| matches!(p, OPage::Mem(_))).map(|(k, _)| *k).collect();
        for p in pgnos {
            if let Some(OPage::Mem(b)) = ov.pages.remove(&p) {
                mem.push((p, b));
            }
        }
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
                        ov.pages.insert(p, OPage::Staged(l));
                        self.stats.staged_pages.fetch_add(1, Relaxed);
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
        for (p, page) in &ov.pages {
            if *p > ov.size_pages {
                continue;
            }
            match page {
                OPage::Mem(b) => inline.push((*p, b)),
                OPage::Staged(l) => delta.push((*p, *l)),
            }
        }
        for p in ov.min_size + 1..=ov.size_pages {
            if !ov.pages.contains_key(&p) {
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
                if let Some((_, l)) = resolved.delta.iter().find(|(q, _)| q == p) {
                    self.cache.insert(Key::from(l), Entry::Page(Arc::from(*d)), page_is_hot(*p, d));
                }
            }
        }
        let mut snap = base.apply(&resolved);
        if st.latest.version != base.version {
            // Someone in this process moved on without us: impossible under
            // the lock protocol, but never install an older state.
            st.stale = true;
        } else {
            if snap.chain >= self.cfg.checkpoint_log_entries || snap.delta.len() >= self.cfg.checkpoint_pages {
                match self.checkpoint(&snap) {
                    Ok(s) => snap = s,
                    Err(e) => log::warn!("checkpoint of version {v} failed (will retry): {e}"),
                }
            }
            st.latest = Arc::new(snap);
            st.checked = Some(Instant::now());
        }
        let _ = self.hint_tx.lock().send(v);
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
                } else if let Some(l) = snap.delta.get(&p) {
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
        Ok(Snapshot { version: snap.version, page_size: snap.page_size, db_pages: snap.db_pages, ckpt: Some(Arc::new(root)), delta: im::HashMap::new(), chain: 0 })
    }

    /// Force a checkpoint of the latest version now.
    pub fn checkpoint_now(&self) -> Result<()> {
        let mut st = self.st.lock();
        let s = self.checkpoint(&st.latest.clone())?;
        st.latest = Arc::new(s);
        Ok(())
    }

    pub fn mark_stale(&self) {
        self.st.lock().stale = true;
    }
}
