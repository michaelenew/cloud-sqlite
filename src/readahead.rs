//! Reading ahead in tree order, in the background.
//!
//! A table or index is a b-tree. Its rows live in leaf pages, and the
//! interior pages above them list those leaves in key order. A scan reads
//! the leaves in that order, but after a table has seen updates the leaf
//! page *numbers* are scattered, so guessing "the next page number comes
//! next" fails. Here the next pages are taken from the interior pages
//! instead, which are almost always cached (see `Database::warm`), so
//! working out what a scan needs next costs no requests.
//!
//! Three parts:
//! - [`Fetcher`]: background threads that fetch pages and put them in the
//!   cache. A page being fetched is waited for, never fetched twice.
//! - The parent map: for each page, the interior page that lists it, learnt
//!   from interior pages as they pass through the cache. Only a hint: every
//!   use checks it against the current interior page.
//! - [`Reader`], one per connection: [`Stream`]s that walk a tree ahead of
//!   SQLite, started either by a query hint (the statement will scan tree X;
//!   see `hints.rs`) or by noticing that misses follow tree order.
//!
//! Memory: a stream keeps at most `max` pages ahead of what SQLite has read,
//! and the windows of a connection together stay within a quarter of the
//! cache. A stream that SQLite stops reading wastes at most its window.

use crate::btree;
use crate::cache::{Entry, Key};
use crate::engine::{Database, Snapshot};
use crate::format::{self, ObjRef};
use crate::store::Store;
use parking_lot::{Condvar, Mutex};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, mpsc};
use std::time::Duration;

// ---------------------------------------------------------------------------
// Background fetching
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Flight {
    done: Mutex<bool>,
    cv: Condvar,
}

struct Job {
    obj: ObjRef,
    start: u32,
    end: u32,
    /// Pages wanted from this range: where each starts, and its number.
    pages: Vec<(Key, u32)>,
    /// For a column group: only these columns (see `groups`).
    keep: Option<Arc<[bool]>>,
    /// For groups in runs: the groups, fetched together.
    runs: Vec<format::Loc>,
}

/// At most this many groups of a run in one read-ahead job.
const RUN_JOB_GROUPS: usize = 128;

/// Whether `l` (a group in a run) can join a job for the groups `runs`.
fn joins(runs: &[format::Loc], l: &format::Loc) -> bool {
    runs.last().is_some_and(|r| r.obj == l.obj && l.off > r.off && l.off - r.off <= 1 << 20) && runs.len() < RUN_JOB_GROUPS
}

/// The key marking the fetch of the page at `loc` in flight: for a page in
/// a run, the run's (runs are read whole); otherwise the page's.
pub fn fetch_key(loc: &format::Loc) -> Key {
    if loc.obj.is_run() { Key { obj: format::ObjRef::group_part(loc.obj.num()), off: loc.run_start() + 2 } } else { Key::from(loc) }
}

/// While the parts of the group at `loc` are being fetched for a projected
/// scan, this key is in flight.
pub fn projecting_key(loc: &format::Loc) -> Key {
    Key { obj: format::ObjRef::group_part(loc.obj.num()), off: loc.off + 1 }
}

#[derive(Default)]
pub struct Fetcher {
    tx: Mutex<Option<mpsc::Sender<Job>>>,
    inflight: Mutex<HashMap<Key, Arc<Flight>>>,
}

/// A fetch claimed with `Fetcher::claim`: others wait for it until dropped.
pub struct Claim<'a>(&'a Fetcher, Key);

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.0.finish(&self.1);
    }
}

impl Fetcher {
    /// Start `threads` workers for `db`. They hold only a weak reference and
    /// stop when the database is dropped or closed.
    pub fn start(db: &Arc<Database>, threads: usize) {
        let (tx, rx) = mpsc::channel::<Job>();
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..threads.max(1) {
            let rx = rx.clone();
            let weak = Arc::downgrade(db);
            std::thread::Builder::new()
                .name(format!("cloudsqlite-fetch-{i}"))
                .spawn(move || {
                    loop {
                        let job = { rx.lock().recv() };
                        let Ok(job) = job else { return };
                        let Some(db) = weak.upgrade() else { return };
                        db.run_job(job);
                    }
                })
                .expect("spawn");
        }
        *db.fetcher.tx.lock() = Some(tx);
    }

    /// Stop accepting work; workers exit once the queue is drained.
    pub fn stop(&self) {
        self.tx.lock().take();
    }

    pub fn in_flight(&self, k: &Key) -> bool {
        self.inflight.lock().contains_key(k)
    }

    /// If `k` is being fetched, wait (up to `limit`) until it is done.
    /// Returns whether there was anything to wait for.
    pub fn wait(&self, k: &Key, limit: Duration) -> bool {
        let Some(f) = self.inflight.lock().get(k).cloned() else { return false };
        let mut done = f.done.lock();
        if !*done {
            f.cv.wait_while_for(&mut done, |d| !*d, limit);
        }
        true
    }

    /// Mark `k` as being fetched by the caller, unless someone already is.
    /// Returns a guard that clears the mark, or `None`.
    pub fn claim(&self, k: &Key) -> Option<Claim<'_>> {
        let mut f = self.inflight.lock();
        if f.contains_key(k) {
            return None;
        }
        f.insert(*k, Arc::new(Flight::default()));
        Some(Claim(self, *k))
    }

    fn finish(&self, k: &Key) {
        if let Some(f) = self.inflight.lock().remove(k) {
            *f.done.lock() = true;
            f.cv.notify_all();
        }
    }
}

impl Database {
    /// Fetch `pages` of `snap` in the background, skipping any cached or
    /// already being fetched. Neighbours in the same object are fetched
    /// with one range read. Returns the number of pages requested.
    pub fn request(&self, snap: &Snapshot, pages: &[u32]) -> usize {
        const GAP: u32 = 32 << 10;
        const MAX_READ: u32 = 1 << 20;
        let mut locs = vec![];
        for &p in pages {
            // Already cached pages are marked recently used: a scan makes
            // the pages behind it the most recent, so without this the
            // pages just ahead of it would be the first to be evicted.
            if let Ok(Some(l)) = self.locate(snap, p)
                && !self.cache.touch(&Key::from(&l))
            {
                locs.push((p, l));
            }
        }
        if locs.is_empty() {
            return 0;
        }
        {
            // Pages in runs: a run is fetched whole, so it is in flight as one.
            let mut f = self.fetcher.inflight.lock();
            let mut mine = std::collections::HashSet::new();
            locs.retain(|(_, l)| {
                let k = fetch_key(l);
                if mine.contains(&k) {
                    return true;
                }
                if f.contains_key(&k) {
                    return false;
                }
                f.insert(k, Arc::new(Flight::default()));
                mine.insert(k);
                true
            });
        }
        locs.sort_by_key(|(_, l)| (l.obj.0, l.off, l.slot()));
        let n = locs.len();
        let mut jobs: Vec<Job> = vec![];
        for (p, l) in locs {
            let k = fetch_key(&l);
            // A page in a run: with neighbouring groups of the run.
            if l.obj.is_run() {
                match jobs.last_mut() {
                    Some(j) if j.obj == l.obj && j.runs.last().is_some_and(|r| r.off == l.off) => j.pages.push((k, p)),
                    Some(j) if j.obj == l.obj && joins(&j.runs, &l) => {
                        j.runs.push(l);
                        j.pages.push((k, p));
                    }
                    _ => jobs.push(Job { obj: l.obj, start: l.off, end: l.off + l.span(), pages: vec![(k, p)], keep: None, runs: vec![l] }),
                }
                continue;
            }
            // A page in a column group: its whole group, one job per group.
            if l.obj.is_group() {
                match jobs.last_mut() {
                    Some(j) if j.obj == l.obj && j.start == l.off => j.pages.push((k, p)),
                    _ => jobs.push(Job { obj: l.obj, start: l.off, end: l.off + l.span(), pages: vec![(k, p)], keep: None, runs: vec![] }),
                }
                continue;
            }
            match jobs.last_mut() {
                Some(j) if j.obj == l.obj && l.off >= j.end && l.off - j.end <= GAP && l.off + l.len - j.start <= MAX_READ => {
                    j.end = l.off + l.len;
                    j.pages.push((k, p));
                }
                _ => jobs.push(Job { obj: l.obj, start: l.off, end: l.off + l.len, pages: vec![(k, p)], keep: None, runs: vec![] }),
            }
        }
        let tx = self.fetcher.tx.lock().clone();
        for j in jobs {
            let failed = match &tx {
                Some(tx) => tx.send(j).err().map(|e| e.0),
                None => Some(j),
            };
            if let Some(j) = failed {
                for (k, _) in &j.pages {
                    self.fetcher.finish(k);
                }
            }
        }
        n
    }

    /// Like `request`, for a scan of a query that reads only the columns in
    /// `keep`: pages in column groups get only those columns' parts.
    pub fn request_parts(&self, snap: &Snapshot, pages: &[u32], keep: &Arc<[bool]>) -> usize {
        let mut plain = vec![];
        let mut jobs: Vec<Job> = vec![];
        for &p in pages {
            let Ok(Some(l)) = self.locate(snap, p) else { continue };
            if !l.obj.is_group() {
                plain.push(p);
                continue;
            }
            if jobs.last().is_some_and(|j| j.obj == l.obj && (j.start == l.off || j.runs.last().is_some_and(|r| r.off == l.off))) || self.cache.touch(&Key::from(&l)) || self.has_projected(&l, keep) {
                continue;
            }
            let k = projecting_key(&l);
            {
                let mut f = self.fetcher.inflight.lock();
                if f.contains_key(&k) {
                    continue;
                }
                f.insert(k, Arc::new(Flight::default()));
            }
            match jobs.last_mut() {
                Some(j) if l.obj.is_run() && j.obj == l.obj && joins(&j.runs, &l) => {
                    j.runs.push(l);
                    j.pages.push((k, p));
                }
                _ => jobs.push(Job { obj: l.obj, start: l.off, end: l.off + l.span(), pages: vec![(k, p)], keep: Some(keep.clone()), runs: if l.obj.is_run() { vec![l] } else { vec![] } }),
            }
        }
        let n = jobs.len() + self.request(snap, &plain);
        let tx = self.fetcher.tx.lock().clone();
        for j in jobs {
            let failed = match &tx {
                Some(tx) => tx.send(j).err().map(|e| e.0),
                None => Some(j),
            };
            if let Some(j) = failed {
                for (k, _) in &j.pages {
                    self.fetcher.finish(k);
                }
            }
        }
        n
    }

    fn run_job(&self, job: Job) {
        if job.obj.is_run() {
            let mut built = vec![];
            let r = match &job.keep {
                Some(keep) => self.runs_projected(&job.runs, keep, false).map(|g| built = g),
                None => self.runs_whole(&job.runs).map(|_| ()),
            };
            let got = match r {
                Ok(_) => job.pages.len() as u64,
                Err(e) => {
                    log::debug!("read-ahead of a column run in {} failed: {e}", job.obj.key());
                    0
                }
            };
            for (k, _) in &job.pages {
                self.fetcher.finish(k);
            }
            self.stats.prefetched_pages.fetch_add(got, Relaxed);
            // The groups are ready; build their pages ahead of the reader.
            self.prebuild(&job.runs, &built);
            return;
        }
        if job.obj.is_group() {
            let loc = format::Loc::in_group(job.obj.num(), job.start, job.end - job.start, 0);
            let r = match &job.keep {
                Some(keep) => self.group_projected(&loc, keep).map(|_| ()),
                None => self.group_whole(&loc).map(|_| ()),
            };
            let got = match r {
                Ok(_) => job.pages.len() as u64,
                Err(e) => {
                    log::debug!("read-ahead of a column group in {} failed: {e}", job.obj.key());
                    0
                }
            };
            for (k, _) in &job.pages {
                self.fetcher.finish(k);
            }
            self.stats.prefetched_pages.fetch_add(got, Relaxed);
            return;
        }
        let wanted: HashMap<u32, u32> = job.pages.iter().map(|(k, p)| (k.off, *p)).collect();
        let mut got = 0u64;
        match self.store.get_range(&self.key(&job.obj.key()), job.start as u64, job.end as u64) {
            Ok(b) => {
                let mut pos = 0usize;
                while let Some(len) = format::blob_len(&b[pos..]) {
                    if pos + len > b.len() {
                        break;
                    }
                    let off = job.start + pos as u32;
                    let key = Key { obj: job.obj, off };
                    if let Some(&pgno) = wanted.get(&off) {
                        if let Ok((np, page, _)) = format::decode_page(&b[pos..pos + len])
                            && np == pgno
                        {
                            self.note_page(key, pgno, &page);
                            let hot = crate::engine::page_is_hot(pgno, &page);
                            self.cache.insert(key, Entry::Page(page.into()), hot);
                            got += 1;
                        }
                    } else if !self.cache.contains(&key) {
                        // Came along in the gap between wanted pages. In a
                        // scattered tree it is usually wanted soon: keep it,
                        // compressed and first to go.
                        self.cache.insert(key, Entry::Raw(b[pos..pos + len].into()), false);
                    }
                    pos += len;
                }
            }
            Err(e) => log::debug!("read-ahead of {} failed: {e}", job.obj.key()),
        }
        for (k, _) in &job.pages {
            self.fetcher.finish(k);
        }
        self.stats.prefetched_pages.fetch_add(got, Relaxed);
    }

    /// Page `pgno` of `snap` if it is cached (never fetches the page).
    pub fn peek(&self, snap: &Snapshot, pgno: u32) -> Option<Arc<[u8]>> {
        let l = self.locate(snap, pgno).ok()??;
        let k = Key::from(&l);
        match self.cache.get(&k)? {
            Entry::Page(p) => Some(p),
            Entry::Raw(raw) => {
                let (got, page, _) = format::decode_page(&raw).ok()?;
                if got != pgno {
                    return None;
                }
                let page: Arc<[u8]> = page.into();
                self.cache.insert(k, Entry::Page(page.clone()), crate::engine::page_is_hot(pgno, &page));
                Some(page)
            }
            Entry::Leaf(_) => None,
        }
    }

    // ----- the parent map ----------------------------------------------------

    /// Learn the children of `page` if it is an interior b-tree page.
    pub fn note_page(&self, key: Key, pgno: u32, page: &[u8]) {
        if !btree::is_interior(pgno, page) {
            return;
        }
        let mut pm = self.parents.lock();
        if pm.seen.contains(&key) {
            return;
        }
        let Some(ch) = btree::children(pgno, page) else { return };
        let cap = (self.cache.budget() / 256).max(1 << 16);
        if pm.map.len() + ch.len() > cap {
            pm.map.clear();
            pm.seen.clear();
        }
        for c in ch {
            pm.map.insert(c, pgno);
        }
        pm.seen.insert(key);
    }

    /// The interior page listing `pgno` in `snap`, its children, and the
    /// position of `pgno` among them. Only from cached pages.
    fn parent_of(&self, snap: &Snapshot, pgno: u32) -> Option<(u32, Vec<u32>, usize)> {
        let par = *self.parents.lock().map.get(&pgno)?;
        let page = self.peek(snap, par)?;
        let ch = btree::children(par, &page)?;
        let i = ch.iter().position(|&c| c == pgno)?;
        Some((par, ch, i))
    }
}

/// Child to parent, for pages of interior pages seen so far.
#[derive(Default)]
pub struct Parents {
    map: HashMap<u32, u32>,
    seen: HashSet<Key>,
}

// ---------------------------------------------------------------------------
// Walking a tree in order
// ---------------------------------------------------------------------------

struct Frame {
    children: Vec<u32>,
    next: isize,
    /// 0: the children are leaves.
    level: u32,
}

/// The leaves of one b-tree in key order (or reverse), produced lazily:
/// memory is one interior page per tree level.
struct TreeIter {
    stack: Vec<Frame>,
    step: isize,
}

impl TreeIter {
    /// The leaf it will produce next, without moving.
    fn peek_leaf(&self) -> Option<u32> {
        let f = self.stack.iter().find(|f| f.level == 0)?;
        usize::try_from(f.next).ok().and_then(|i| f.children.get(i)).copied()
    }

    fn start(rev: bool, n: usize) -> isize {
        if rev { n as isize - 1 } else { 0 }
    }

    /// All leaves of the tree rooted at `root`, first to last (or last to
    /// first). Reads the interior pages down one edge of the tree, and the
    /// first leaf. `None` if the tree is a single page.
    fn from_root(db: &Database, snap: &Snapshot, root: u32, rev: bool) -> Option<TreeIter> {
        let step = if rev { -1 } else { 1 };
        let mut stack = vec![];
        let mut cur = root;
        let mut page = db.page_arc(snap, cur).ok()??;
        loop {
            let ch = btree::children(cur, &page)?;
            let i = Self::start(rev, ch.len());
            let first = ch[i as usize];
            stack.push(Frame { children: ch, next: i, level: 0 });
            // A page in a column group is a leaf: no need to fetch it.
            if db.in_group(snap, first) {
                break;
            }
            let p = db.page_arc(snap, first).ok()??;
            if !btree::is_interior(first, &p) {
                break;
            }
            cur = first;
            page = p;
        }
        let depth = stack.len() as u32;
        for (i, f) in stack.iter_mut().enumerate() {
            f.level = depth - 1 - i as u32;
        }
        Some(TreeIter { stack, step })
    }

    /// The leaves after `leaf` (before it, in reverse), as far up the tree
    /// as the parent map knows. `None` if `leaf`'s parent is unknown.
    fn after(db: &Database, snap: &Snapshot, leaf: u32, rev: bool) -> Option<TreeIter> {
        let step = if rev { -1 } else { 1 };
        let mut frames = vec![];
        let mut cur = leaf;
        let mut level = 0;
        while let Some((par, ch, i)) = db.parent_of(snap, cur) {
            frames.push(Frame { children: ch, next: i as isize + step, level });
            cur = par;
            level += 1;
            if level > 64 {
                return None; // a cycle in stale hints
            }
        }
        if frames.is_empty() {
            return None;
        }
        frames.reverse();
        Some(TreeIter { stack: frames, step })
    }

    fn next(&mut self, db: &Database, snap: &Snapshot) -> Option<u32> {
        loop {
            let top = self.stack.last_mut()?;
            if top.next < 0 || top.next as usize >= top.children.len() {
                self.stack.pop();
                continue;
            }
            let c = top.children[top.next as usize];
            top.next += self.step;
            if top.level == 0 {
                return Some(c);
            }
            let level = top.level - 1;
            let page = db.page_arc(snap, c).ok()??;
            let ch = btree::children(c, &page)?;
            let i = Self::start(self.step < 0, ch.len());
            self.stack.push(Frame { children: ch, next: i, level });
        }
    }
}

// ---------------------------------------------------------------------------
// Streams and the per-connection reader
// ---------------------------------------------------------------------------

/// A scan the database should run ahead of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanHint {
    pub root: u32,
    pub reverse: bool,
    /// The statement has a LIMIT and may stop early: start small.
    pub limited: bool,
}

struct Stream {
    root: Option<u32>,
    /// The scan's query reads only these columns of the tree's rows.
    keep: Option<Arc<[bool]>>,
    iter: TreeIter,
    /// Leaves requested and not yet read by SQLite, in scan order.
    ahead: VecDeque<u32>,
    set: HashSet<u32>,
    window: usize,
    max: usize,
    /// A projected scan of column groups: `max` follows what the memory
    /// for prepared column data holds, measured as the scan goes.
    by_memory: bool,
    consumed: usize,
    exhausted: bool,
}

impl Stream {
    fn new(root: Option<u32>, iter: TreeIter, window: usize, max: usize) -> Stream {
        Stream { root, keep: None, iter, ahead: VecDeque::new(), set: HashSet::new(), window: window.min(max).max(1), max, by_memory: false, consumed: 0, exhausted: false }
    }

    /// Keep `window` leaves requested ahead; refill in batches of at least
    /// half a window so that neighbours share range reads.
    fn top_up(&mut self, db: &Database, snap: &Snapshot) {
        if self.by_memory {
            self.max = db.projected_window(snap);
            self.window = self.window.min(self.max);
        }
        if self.exhausted || self.ahead.len() > self.window / 2 {
            return;
        }
        let mut new = vec![];
        while self.ahead.len() < self.window {
            match self.iter.next(db, snap) {
                Some(p) => {
                    if self.set.insert(p) {
                        self.ahead.push_back(p);
                        new.push(p);
                    }
                }
                None => {
                    self.exhausted = true;
                    break;
                }
            }
        }
        match &self.keep {
            Some(k) => db.request_parts(snap, &new, k),
            None => db.request(snap, &new),
        };
    }

    /// SQLite read `p`. Returns whether this stream was expecting it.
    fn consume(&mut self, p: u32) -> bool {
        if !self.set.contains(&p) {
            return false;
        }
        while let Some(q) = self.ahead.pop_front() {
            self.set.remove(&q);
            self.consumed += 1;
            if q == p {
                break;
            }
        }
        // Being read: grow the window, up to its limit.
        if self.consumed * 2 >= self.window {
            self.window = (self.window * 2).min(self.max);
            self.consumed = 0;
        }
        true
    }

    fn finished(&self) -> bool {
        self.exhausted && self.ahead.is_empty()
    }
}

/// Read-ahead state of one connection.
#[derive(Default)]
pub struct Reader {
    streams: Vec<Stream>,
    /// Last leaf miss outside any stream: (parent, index, number of
    /// children, value of `reads` then).
    last: Option<(u32, usize, usize, u64)>,
    /// Pages this connection has read.
    reads: u64,
    /// Scans announced for the statement about to run.
    pending: Vec<ScanHint>,
    /// Columns it reads, by tree root, if it gets projected pages.
    keep: HashMap<u32, Arc<[bool]>>,
    version: Option<u64>,
}

/// At most this many concurrent streams per connection.
const MAX_STREAMS: usize = 4;

impl Reader {
    /// The statement about to run will scan these trees.
    pub fn hint(&mut self, h: &[ScanHint]) {
        self.pending = h.to_vec();
    }

    /// The statement about to run reads only these columns (by tree root),
    /// or (empty) is not projected.
    pub fn project(&mut self, keep: HashMap<u32, Arc<[bool]>>) {
        self.keep = keep;
    }

    fn add(&mut self, s: Stream) {
        if self.streams.len() >= MAX_STREAMS {
            self.streams.remove(0);
        }
        self.streams.push(s);
    }
}

impl Database {
    /// Largest window of one stream, in pages.
    fn max_window(&self, snap: &Snapshot) -> usize {
        let ps = snap.page_size.max(512) as usize;
        (self.cache.budget() / 4 / ps / 2).max(4)
    }

    /// Largest window of a projected stream, in pages: as many as the
    /// memory for prepared column data holds (`Config::ready_bytes`), at
    /// what projected pages have been taking each, and at least one whole
    /// column group. Going further ahead would prepare pages only to drop
    /// them before the reader gets there, and prepare them again.
    fn projected_window(&self, snap: &Snapshot) -> usize {
        let ps = snap.page_size.max(512) as usize;
        (self.cfg.ready_bytes() / self.ready_per_page(ps)).max(crate::colgroup::MAX_PAGES)
    }

    /// `read_page` for a connection: keeps its read-ahead going.
    pub fn read_page_with(&self, rd: &mut Reader, snap: &Arc<Snapshot>, pgno: u32, out: &mut [u8]) -> crate::engine::Result<()> {
        let loc = if self.cfg.read_ahead { self.advance(rd, snap, pgno, None)? } else { self.locate(snap, pgno)? };
        let Some(loc) = loc else {
            out.fill(0);
            return Ok(());
        };
        let p = self.fetch(&loc, pgno)?;
        out.copy_from_slice(&p[..out.len()]);
        Ok(())
    }

    /// SQLite is reading `pgno` (whole, or projected to the columns in
    /// `projected`): move the connection's read-ahead along. Returns where
    /// the page is.
    pub fn advance(&self, rd: &mut Reader, snap: &Arc<Snapshot>, pgno: u32, projected: Option<&Arc<[bool]>>) -> crate::engine::Result<Option<crate::format::Loc>> {
        if !self.cfg.read_ahead {
            return self.locate(snap, pgno);
        }
        rd.reads += 1;
        if rd.version != Some(snap.version) {
            rd.streams.clear();
            rd.last = None;
            rd.version = Some(snap.version);
        }
        let max = self.max_window(snap);
        for h in std::mem::take(&mut rd.pending) {
            if rd.streams.iter().any(|s| s.root == Some(h.root)) {
                continue;
            }
            if let Some(it) = TreeIter::from_root(self, snap, h.root, h.reverse) {
                // Known to be a scan: start with a fair window, unless a
                // LIMIT may stop it after a few rows.
                let ps = snap.page_size.max(512) as usize;
                let first = if h.limited { (self.cfg.read_ahead_bytes / ps).max(8) } else { max / 8 };
                let mut s = Stream::new(Some(h.root), it, first, max);
                s.keep = rd.keep.get(&h.root).cloned();
                // A projected scan fetches a small part of each page: allow
                // a wider window, and start at it.
                // (Only where the table's leaves are in column groups: other
                // pages are fetched whole even when projected.)
                let grouped = s.iter.peek_leaf().is_some_and(|l| self.in_group(snap, l));
                if s.keep.is_some() && grouped {
                    s.max = self.projected_window(snap);
                    s.by_memory = true;
                    // Start at the whole window: until pages have been
                    // prepared, it assumes the worst (two whole pages
                    // each), so it fits in memory; it widens once what
                    // pages really take has been measured.
                    if !h.limited {
                        s.window = s.max;
                    }
                }
                s.top_up(self, snap);
                self.stats.hinted_streams.fetch_add(1, Relaxed);
                rd.add(s);
            }
        }
        let mut expected = None;
        for (i, s) in rd.streams.iter_mut().enumerate() {
            if s.consume(pgno) {
                s.top_up(self, snap);
                expected = Some(i);
                break;
            }
        }
        let loc = self.locate(snap, pgno)?;
        let missing = loc.is_some_and(|l| {
            let here = self.cache.contains(&Key::from(&l)) || self.fetcher.in_flight(&fetch_key(&l));
            // A projected page is never cached whole: it is here if its
            // group's parts are ready or being fetched.
            let parts_here = projected.is_some_and(|keep| l.obj.is_group() && (self.has_projected(&l, keep) || self.fetcher.in_flight(&projecting_key(&l))));
            !here && !parts_here
        });
        if missing && let Some(i) = expected {
            // Requested (or found cached) earlier, but evicted before SQLite
            // got to it: the cache is under pressure. Request again what the
            // stream still has ahead.
            let ahead: Vec<u32> = rd.streams[i].ahead.iter().copied().collect();
            match rd.streams[i].keep.clone() {
                Some(k) => self.request_parts(snap, &ahead, &k),
                None => self.request(snap, &ahead),
            };
        }
        rd.streams.retain(|s| !s.finished());
        if loc.is_some() && missing && expected.is_none() {
            self.on_leaf_miss(rd, snap, pgno, max, projected);
        }
        Ok(loc)
    }

    /// A miss no stream expected. If it continues the previous miss in tree
    /// order, a scan is under way: start a stream after it.
    /// `keep`: the columns SQLite reads, if it gets projected pages.
    fn on_leaf_miss(&self, rd: &mut Reader, snap: &Arc<Snapshot>, pgno: u32, max: usize, keep: Option<&Arc<[bool]>>) {
        let Some((par, ch, i)) = self.parent_of(snap, pgno) else {
            // Nothing known about this page's place: guess by page number
            // (not for projected pages, which a guess would fetch whole).
            if keep.is_none() {
                self.on_miss(snap, pgno);
            }
            return;
        };
        let n = ch.len();
        // Misses come further apart than one leaf when the leaves between
        // were cached (read along with an earlier miss). It is a scan if
        // this leaf follows the last miss in tree order and the connection
        // read at least as many pages as lie between them (a scan reads
        // every one; a lookup reads a few interior pages).
        let dir = match rd.last {
            Some((lp, li, ln, at)) => {
                let read = rd.reads - at - 1;
                let gap = |between: usize| between as u64 <= read;
                if lp == par && i > li && gap(i - li - 1) {
                    Some(false)
                } else if lp == par && li > i && gap(li - i - 1) {
                    Some(true)
                } else if lp != par && gap(ln - li - 1 + i) && i < ln.max(n) / 4 {
                    Some(false)
                } else if lp != par && gap(li + n - i - 1) && n - i - 1 < ln.max(n) / 4 {
                    Some(true)
                } else {
                    None
                }
            }
            None => None,
        };
        rd.last = Some((par, i, n, rd.reads));
        if let Some(rev) = dir
            && let Some(it) = TreeIter::after(self, snap, pgno, rev)
        {
            let ps = snap.page_size.max(512) as usize;
            // Projected pages cost little each: start wider.
            // (Only where the table's leaves are in column groups.)
            let grouped = keep.is_some() && self.in_group(snap, pgno);
            let max = if grouped { self.projected_window(snap) } else { max };
            let first = if grouped { max / 8 } else { self.cfg.read_ahead_bytes / ps };
            let mut s = Stream::new(None, it, first.max(8), max);
            s.keep = keep.cloned();
            s.by_memory = grouped;
            s.top_up(self, snap);
            self.stats.detected_streams.fetch_add(1, Relaxed);
            rd.add(s);
            rd.last = None;
        }
    }
}
