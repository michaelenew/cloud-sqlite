//! The VFS that SQLite sees: main database files backed by the engine,
//! everything else (journals, temp files) backed by scratch files.

use crate::engine::{Config, Database, Error, Overlay, Pinned, Snapshot};
use crate::scratch::{ScratchConfig, ScratchFile, ScratchStats, Spill};
use crate::vfs::{self, FileImpl, LOCK_NONE, LOCK_RESERVED, LOCK_SHARED, SQLITE_IOERR, SQLITE_OK, VfsImpl};
use crate::wal::{ShmConn, Wal, WalFile};
use libsqlite3_sys as ffi;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::ffi::{c_int, c_void};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

/// Commit failed because another writer committed first. Nothing was
/// applied; roll back and retry the transaction.
pub const IOERR_CONFLICT: c_int = SQLITE_IOERR | (100 << 8);
/// The commit request failed in a way that leaves its outcome unknown. The
/// next read transaction re-reads the bucket and shows the truth.
pub const IOERR_IN_DOUBT: c_int = SQLITE_IOERR | (101 << 8);
/// Reading or writing the bucket failed.
pub const IOERR_STORE: c_int = SQLITE_IOERR | (102 << 8);

pub struct CloudVfs {
    pub cfg: Arc<Config>,
    dbs: Mutex<HashMap<String, Arc<Database>>>,
    named: Mutex<HashMap<String, Arc<ScratchFile>>>,
    /// WAL state per database name (`-wal` content and shared memory).
    wals: Mutex<HashMap<String, Arc<Wal>>>,
    pub scratch_stats: Arc<ScratchStats>,
}

impl CloudVfs {
    pub fn new(cfg: Config) -> Arc<CloudVfs> {
        Arc::new(CloudVfs { cfg: Arc::new(cfg), dbs: Default::default(), named: Default::default(), wals: Default::default(), scratch_stats: Default::default() })
    }

    /// The engine object for an open (or previously opened) database.
    pub fn database(&self, name: &str) -> Option<Arc<Database>> {
        self.dbs.lock().get(name).cloned()
    }

    /// Forget all in-process state for `name`, as if this process restarted.
    /// Only safe when no connection has the database open.
    pub fn forget(&self, name: &str) {
        self.wals.lock().remove(name);
        if let Some(d) = self.dbs.lock().remove(name) {
            d.close();
        }
    }

    /// Withdraw this machine's readers-tracker records: it will not read
    /// these databases again (call before shutting down).
    pub fn close_all(&self) {
        for d in self.dbs.lock().values() {
            d.close();
        }
    }

    fn scratch_cfg(&self) -> ScratchConfig {
        let bucket = || (self.cfg.store.clone(), format!("{}tmp/{:016x}/", self.cfg.prefix, rand::random::<u64>()));
        let local = match &self.cfg.scratch_dir {
            Some(d) => Some(d.clone()),
            None if self.cfg.use_local_disk => crate::localdisk::base().map(|b| b.to_path_buf()),
            None => None,
        };
        // SQLite reads and writes temporary files a page at a time, often
        // all over the file (a temporary index). On local disk each chunk
        // that comes and goes is a cheap system call, so chunks are small,
        // a couple of pages: a page read then moves little more than the
        // page. In the bucket each one is a request, so they are large.
        let (spill, fallback, chunk) = match local {
            Some(d) => (Spill::Dir(d), Some(bucket()), 4 << 10),
            None => {
                let (store, prefix) = bucket();
                (Spill::Bucket { store, prefix }, None, 256 << 10)
            }
        };
        ScratchConfig { chunk, mem_per_file: self.cfg.scratch_mem_bytes, spill, fallback }
    }
}

impl CloudVfs {
    fn wal_for(&self, name: &str) -> Option<Arc<Wal>> {
        self.wals.lock().get(name.strip_suffix("-wal")?).cloned()
    }
}

/// Put a changed page into a write transaction, uploading early when the
/// memory budget is exceeded.
pub(crate) fn put_page(db: &Database, o: &mut Overlay, pgno: u32, data: Box<[u8]>) -> c_int {
    o.touched = true;
    if let Some(old) = o.mem.insert(pgno, data) {
        o.mem_bytes -= old.len();
    }
    o.staged.remove(pgno);
    o.mem_bytes += o.page_size as usize;
    o.size_pages = o.size_pages.max(pgno);
    if o.mem_bytes > db.cfg.write_buffer_bytes
        && let Err(e) = db.stage(o)
    {
        log::warn!("early upload failed: {e}");
        return IOERR_STORE;
    }
    SQLITE_OK
}

/// Set a write transaction's size in pages.
pub(crate) fn resize(o: &mut Overlay, n: u32) {
    if n != o.size_pages {
        o.touched = true;
    }
    o.size_pages = n;
    o.min_size = o.min_size.min(n);
    let drop: Vec<u32> = o.mem.keys().copied().filter(|p| *p > n).collect();
    for p in drop {
        if let Some(b) = o.mem.remove(&p) {
            o.mem_bytes -= b.len();
        }
    }
    o.staged.truncate_above(n);
}

pub(crate) fn err_code(e: &Error) -> c_int {
    match e {
        Error::Conflict(_) => IOERR_CONFLICT,
        Error::InDoubt(_) => IOERR_IN_DOUBT,
        _ => IOERR_STORE,
    }
}

impl VfsImpl for CloudVfs {
    fn open(&self, name: Option<&str>, flags: c_int) -> Result<(Box<dyn FileImpl>, c_int), c_int> {
        if flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
            let name = name.ok_or(vfs::SQLITE_CANTOPEN)?;
            let db = {
                let mut dbs = self.dbs.lock();
                match dbs.get(name) {
                    Some(d) => d.clone(),
                    None => {
                        let d = Database::open(name, self.cfg.clone()).map_err(|e| {
                            log::error!("cannot open {name}: {e}");
                            vfs::SQLITE_CANTOPEN
                        })?;
                        dbs.insert(name.to_string(), d.clone());
                        d
                    }
                }
            };
            let wal = {
                let mut wals = self.wals.lock();
                match wals.get(name) {
                    Some(w) if Arc::ptr_eq(&w.db, &db) => w.clone(),
                    _ => {
                        let w = Wal::new(db.clone(), ScratchFile::new(self.scratch_cfg(), self.scratch_stats.clone()));
                        wals.insert(name.to_string(), w.clone());
                        w
                    }
                }
            };
            let mut out = flags;
            if self.cfg.read_only {
                out = (out & !(ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE)) | ffi::SQLITE_OPEN_READONLY;
            }
            return Ok((Box::new(MainFile { db, level: LOCK_NONE, pin: None, overlay: None, txn: None, wal, shm: None, reader: Default::default(), proj: Default::default() }), out));
        }
        if flags & ffi::SQLITE_OPEN_WAL != 0 {
            let w = name.and_then(|n| self.wal_for(n)).ok_or(vfs::SQLITE_CANTOPEN)?;
            w.exists.store(true, Relaxed);
            return Ok((Box::new(WalFile(w)), flags));
        }
        let f = match name {
            Some(n) => {
                let mut named = self.named.lock();
                named.entry(n.to_string()).or_insert_with(|| ScratchFile::new(self.scratch_cfg(), self.scratch_stats.clone())).clone()
            }
            None => ScratchFile::new(self.scratch_cfg(), self.scratch_stats.clone()),
        };
        Ok((Box::new(ScratchHandle(f)), flags))
    }

    fn delete(&self, name: &str) -> c_int {
        if let Some(w) = self.wal_for(name) {
            w.exists.store(false, Relaxed);
            w.file.truncate(0);
            return SQLITE_OK;
        }
        self.named.lock().remove(name);
        SQLITE_OK
    }

    fn access(&self, name: &str, _flags: c_int) -> Result<bool, c_int> {
        if self.dbs.lock().contains_key(name) {
            return Ok(true);
        }
        if let Some(w) = self.wal_for(name) {
            return Ok(w.exists.load(Relaxed));
        }
        Ok(self.named.lock().get(name).is_some_and(|f| f.size() > 0))
    }
}

struct ScratchHandle(Arc<ScratchFile>);

impl FileImpl for ScratchHandle {
    fn read(&mut self, buf: &mut [u8], off: u64) -> c_int {
        self.0.read(buf, off)
    }
    fn write(&mut self, buf: &[u8], off: u64) -> c_int {
        self.0.write(buf, off)
    }
    fn truncate(&mut self, size: u64) -> c_int {
        self.0.truncate(size)
    }
    fn size(&mut self) -> Result<u64, c_int> {
        Ok(self.0.size())
    }
    fn device_characteristics(&self) -> c_int {
        ffi::SQLITE_IOCAP_SAFE_APPEND | ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
    }
}

/// One connection's handle on a database.
struct MainFile {
    db: Arc<Database>,
    level: c_int,
    /// The version this connection's current transaction reads.
    pin: Option<Pinned>,
    /// Changes of the current write transaction.
    overlay: Option<Overlay>,
    /// Registers the write transaction with the readers tracker.
    txn: Option<crate::tracker::TxnGuard>,
    wal: Arc<Wal>,
    /// Set while in WAL mode (shared memory mapped). Reads then come from
    /// the version pinned at the WAL read lock; writes go through the log.
    shm: Option<ShmConn>,
    /// Read-ahead state of this connection.
    reader: Mutex<crate::readahead::Reader>,
    /// Projected pages (see `projection`).
    proj: ProjState,
}

/// What the file knows to decide whether a page read may be projected.
#[derive(Default)]
struct ProjState {
    /// The statement that last started on the connection, if it may get
    /// projected pages.
    active: Option<Active>,
    /// The connection that sent it. A second one means a shared cache
    /// (several connections on one file): projection is then off for good.
    db: usize,
    shared: bool,
    /// Which table (by root page) each page belongs to, learned from the
    /// table interior pages SQLite read on its way down, in the version
    /// `version`. Only pages SQLite reached from a projected table's root
    /// are here.
    owner: HashMap<u32, u32>,
    walked: HashSet<u32>,
    version: u64,
    /// Page 1's schema cookie and the usable page size, in `version`.
    header: Option<(u32, usize)>,
    /// Pages handed out by `fetch` and not yet released.
    mapped: HashMap<usize, Box<[u8]>>,
    /// The column group the last projected page was built from (where it is
    /// stored, the columns kept): the next pages usually come from it too,
    /// and holding it here means they never wait for it to be prepared
    /// again, however busy the shared caches are.
    group: Option<((u64, u32), Arc<[bool]>, Arc<crate::groups::Projected>)>,
}

struct Active {
    db: *mut ffi::sqlite3,
    stmt: *mut ffi::sqlite3_stmt,
    sql: String,
    proj: Arc<crate::projection::Projection>,
}

// The pointers are only compared, and used to ask SQLite which statements
// are running, from SQLite's own calls on the connection's thread.
unsafe impl Send for Active {}

impl MainFile {
    fn snap(&self) -> Arc<Snapshot> {
        match &self.pin {
            Some(p) => p.snap.clone(),
            None if self.shm.is_some() => self.wal.current(),
            None => self.db.latest(),
        }
    }

    fn page_size(&self) -> u32 {
        match &self.overlay {
            Some(o) if o.page_size > 0 => o.page_size,
            _ => self.snap().page_size,
        }
    }

    fn size_pages(&self) -> u32 {
        match &self.overlay {
            Some(o) => o.size_pages,
            None => self.snap().db_pages,
        }
    }

    fn overlay(&mut self) -> &mut Overlay {
        if self.overlay.is_none() {
            self.overlay = Some(Overlay::new(&self.snap()));
            self.txn = Some(crate::tracker::TxnGuard::new(&self.db.usage));
        }
        self.overlay.as_mut().unwrap()
    }

    /// Current content of page `pgno` as this transaction sees it.
    fn page(&self, pgno: u32, out: &mut [u8]) -> Result<(), c_int> {
        let snap = self.snap();
        if let Some(o) = &self.overlay {
            if let Some(b) = o.mem.get(&pgno) {
                out.copy_from_slice(b);
                return Ok(());
            }
            if let Some(l) = o.staged.get(pgno) {
                let p = self.db.fetch(l, pgno).map_err(|e| err_code(&e))?;
                out.copy_from_slice(&p);
                return Ok(());
            }
            if pgno > o.min_size || pgno > o.size_pages {
                out.fill(0);
                return Ok(());
            }
        }
        self.db.read_page_with(&mut self.reader.lock(), &snap, pgno, out).map_err(|e| {
            log::warn!("read of page {pgno} failed: {e}");
            err_code(&e)
        })
    }

    fn commit(&mut self) -> c_int {
        let _txn = self.txn.take();
        let Some(ov) = self.overlay.take() else { return SQLITE_OK };
        if !ov.touched {
            return SQLITE_OK;
        }
        let base = self.snap();
        match self.db.commit(&base, &ov) {
            Ok(s) => {
                self.pin = Some(self.db.pin(s));
                SQLITE_OK
            }
            Err(e) => {
                log::warn!("commit of {} failed: {e}", self.db.name);
                err_code(&e)
            }
        }
    }
}

impl FileImpl for MainFile {
    fn read(&mut self, buf: &mut [u8], off: u64) -> c_int {
        let ps = self.page_size() as u64;
        let size = ps * self.size_pages() as u64;
        if ps == 0 || off >= size {
            buf.fill(0);
            return vfs::SQLITE_IOERR_SHORT_READ;
        }
        let mut page = vec![0u8; ps as usize];
        let mut pos = 0usize;
        while pos < buf.len() {
            let at = off + pos as u64;
            if at >= size {
                buf[pos..].fill(0);
                return vfs::SQLITE_IOERR_SHORT_READ;
            }
            let pgno = (at / ps) as u32 + 1;
            let po = (at % ps) as usize;
            let n = (buf.len() - pos).min(ps as usize - po);
            if po == 0 && n == ps as usize {
                if let Err(rc) = self.page(pgno, &mut buf[pos..pos + n]) {
                    return rc;
                }
            } else {
                if let Err(rc) = self.page(pgno, &mut page) {
                    return rc;
                }
                buf[pos..pos + n].copy_from_slice(&page[po..po + n]);
            }
            pos += n;
        }
        SQLITE_OK
    }

    fn write(&mut self, buf: &[u8], off: u64) -> c_int {
        if self.db.cfg.read_only {
            return vfs::SQLITE_READONLY;
        }
        if self.shm.is_some() {
            // A checkpoint copying log frames: the bucket has them already.
            return SQLITE_OK;
        }
        let mut ps = self.page_size();
        let header_ps = (off == 0 && buf.len() >= 100).then(|| match u16::from_be_bytes([buf[16], buf[17]]) {
            1 => 65536,
            n => n as u32,
        });
        if ps == 0 {
            // New database: learn the page size from the header being
            // written or, when SQLite writes other pages first (a first
            // transaction too big for its page cache spills pages before
            // page 1 is written), from the size of the write: SQLite writes
            // the main database in whole pages.
            let n = buf.len() as u64;
            ps = match header_ps {
                Some(h) => h,
                None if n.is_power_of_two() && (512..=65536).contains(&n) && off % n == 0 => n as u32,
                None => {
                    log::error!("write before the page size is known (off={off} len={})", buf.len());
                    return ffi::SQLITE_IOERR_WRITE;
                }
            };
            self.overlay().page_size = ps;
        } else if let Some(h) = header_ps
            && h != ps
        {
            log::error!("page 1 says page size {h}, but pages of {ps} bytes were written: changing page size is not supported");
            return ffi::SQLITE_IOERR_WRITE;
        }
        let ps64 = ps as u64;
        let pgno = (off / ps64) as u32 + 1;
        let po = (off % ps64) as usize;
        if po + buf.len() > ps as usize {
            log::error!("write spans pages (off={off} len={}, page size {ps}): changing page size is not supported", buf.len());
            return ffi::SQLITE_IOERR_WRITE;
        }
        let data: Box<[u8]> = if po == 0 && buf.len() == ps as usize {
            buf.into()
        } else {
            let mut p = vec![0u8; ps as usize];
            if pgno <= self.size_pages()
                && let Err(rc) = self.page(pgno, &mut p)
            {
                return rc;
            }
            p[po..po + buf.len()].copy_from_slice(buf);
            p.into_boxed_slice()
        };
        self.overlay().page_size = ps;
        let db = self.db.clone();
        put_page(&db, self.overlay.as_mut().unwrap(), pgno, data)
    }

    fn truncate(&mut self, size: u64) -> c_int {
        let ps = self.page_size() as u64;
        if ps == 0 || self.shm.is_some() {
            return SQLITE_OK;
        }
        let n = size.div_ceil(ps) as u32;
        resize(self.overlay(), n);
        SQLITE_OK
    }

    fn size(&mut self) -> Result<u64, c_int> {
        Ok(self.page_size() as u64 * self.size_pages() as u64)
    }

    /// Projected pages (see `projection`), and nothing else: for any page
    /// it does not project this returns null, and SQLite reads the page
    /// whole with `read`. A page is projected only if all of these hold:
    /// - the connection is reading, not writing (SHARED lock, no changes of
    ///   its own), in rollback mode, and no other connection shares the file;
    /// - exactly one statement is running on the connection, and it is the
    ///   read-only query whose plan was sent when it started (same text, same
    ///   schema version as the version read);
    /// - the page is a table leaf page reached, in this version, from the
    ///   root of a table in that plan.
    /// SQLite takes pages from `fetch` without putting them in its page
    /// cache, so no other statement can see a projected page.
    fn fetch(&mut self, off: u64, amt: usize) -> Result<*mut u8, c_int> {
        let none = Ok(std::ptr::null_mut());
        if self.proj.active.is_none() || self.proj.shared || self.shm.is_some() || self.overlay.is_some() || self.level != LOCK_SHARED {
            return none;
        }
        let ps = self.page_size() as usize;
        if ps == 0 || amt != ps || off % ps as u64 != 0 {
            return none;
        }
        let pgno = (off / ps as u64) as u32 + 1;
        if pgno <= 1 || self.proj.walked.contains(&pgno) {
            return none;
        }
        let snap = self.snap();
        if self.proj.version != snap.version {
            self.proj.version = snap.version;
            self.proj.owner.clear();
            self.proj.walked.clear();
            self.proj.header = None;
        }
        let a = self.proj.active.as_ref().unwrap();
        let root = if a.proj.tables.contains_key(&pgno) { pgno } else { match self.proj.owner.get(&pgno) { Some(&r) => r, None => return none } };
        let Some(keep) = a.proj.tables.get(&root) else { return none };
        // The statement running now must be that query, alone.
        unsafe {
            let mut s = ffi::sqlite3_next_stmt(a.db, std::ptr::null_mut());
            let mut busy = 0;
            while !s.is_null() {
                if ffi::sqlite3_stmt_busy(s) != 0 {
                    busy += 1;
                    if s != a.stmt {
                        return none;
                    }
                }
                s = ffi::sqlite3_next_stmt(a.db, s);
            }
            let sql = ffi::sqlite3_sql(a.stmt);
            if busy != 1 || sql.is_null() || std::ffi::CStr::from_ptr(sql).to_bytes() != a.sql.as_bytes() {
                return none;
            }
        }
        let keep = keep.clone();
        let (cookie, root_ok) = (a.proj.cookie, root);
        // Page 1 is the same throughout a version: read it once per version.
        let (db_cookie, usable) = match self.proj.header {
            Some(h) => h,
            None => {
                let mut p1 = vec![0u8; ps];
                if self.page(1, &mut p1).is_err() {
                    return none;
                }
                let h = (u32::from_be_bytes([p1[40], p1[41], p1[42], p1[43]]), ps - p1[20] as usize);
                self.proj.header = Some(h);
                h
            }
        };
        if db_cookie != cookie {
            return none;
        }
        // A leaf stored in a column group: fetch only the columns needed,
        // unless the whole page is already here.
        let snap = self.snap();
        let located = match self.db.locate(&snap, pgno) {
            // Read-ahead moves along here; for other pages, in `page`.
            Ok(Some(l)) if l.obj.is_group() => self.db.advance(&mut self.reader.lock(), &snap, pgno, Some(&keep)),
            other => other,
        };
        // Built before (pages are immutable where they are stored).
        if let Ok(Some(loc)) = &located
            && let Some(mut b) = self.db.built_page(loc, &keep, ps)
        {
            let ptr = b.as_mut_ptr();
            self.db.stats.projected_pages.fetch_add(1, Relaxed);
            self.proj.mapped.insert(ptr as usize, b);
            return Ok(ptr);
        }
        let projected = match located {
            Ok(Some(loc)) if loc.obj.is_group() => match self.db.peek(&snap, pgno) {
                Some(full) => crate::projection::project_leaf(&full, usable, &keep),
                None => match {
                    self.db.stats.built_pages.fetch_add(1, Relaxed);
                    let at = (loc.obj.0, loc.off);
                    match &self.proj.group {
                        Some((a, k, g)) if *a == at && **k == *keep => Ok(g.clone()),
                        _ => {
                            self.db.fetcher.wait(&crate::readahead::projecting_key(&loc), std::time::Duration::from_secs(30));
                            if !self.db.has_projected(&loc, &keep) {
                                self.db.stats.reader_groups.fetch_add(1, Relaxed);
                            }
                            self.db.group_projected(&loc, &keep).inspect(|g| self.proj.group = Some((at, keep.clone(), g.clone())))
                        }
                    }
                    .and_then(|g| g.page(loc.slot(), pgno))
                } {
                    Ok(p) => Some(p),
                    Err(e) => {
                        log::warn!("projected read of page {pgno} failed: {e}");
                        None
                    }
                },
            },
            _ => {
                let mut page = vec![0u8; ps];
                if self.page(pgno, &mut page).is_err() {
                    return none;
                }
                if let Some(children) = crate::projection::interior_children(&page) {
                    for c in children {
                        self.proj.owner.insert(c, root_ok);
                    }
                    self.proj.walked.insert(pgno);
                    return none;
                }
                crate::projection::project_leaf(&page, usable, &keep)
            }
        };
        match projected {
            Some(p) if p.len() == ps => {
                if let Ok(Some(loc)) = &located {
                    self.db.keep_built(loc, &keep, &p);
                }
                let mut b = p.into_boxed_slice();
                let ptr = b.as_mut_ptr();
                self.db.stats.projected_pages.fetch_add(1, Relaxed);
                self.proj.mapped.insert(ptr as usize, b);
                Ok(ptr)
            }
            _ => none,
        }
    }

    fn unfetch(&mut self, _off: u64, p: *mut u8) -> c_int {
        if !p.is_null() {
            self.proj.mapped.remove(&(p as usize));
        }
        SQLITE_OK
    }

    fn lock(&mut self, want: c_int) -> c_int {
        if want >= LOCK_RESERVED && self.db.cfg.read_only {
            return vfs::SQLITE_READONLY;
        }
        let (rc, got) = self.db.locks.lock(self.level, want);
        if rc == SQLITE_OK && self.level == LOCK_NONE && got >= LOCK_SHARED && self.shm.is_none() {
            match self.db.snapshot_for_read() {
                Ok(s) => self.pin = Some(self.db.pin(s)),
                Err(e) => {
                    log::warn!("cannot start a read of {}: {e}", self.db.name);
                    self.level = self.db.locks.unlock(got, LOCK_NONE);
                    return err_code(&e);
                }
            }
        }
        self.level = got;
        rc
    }

    fn unlock(&mut self, want: c_int) -> c_int {
        if want < LOCK_RESERVED {
            // No commit happened (or it already took the overlay): discard.
            self.overlay = None;
            self.txn = None;
        }
        if want == LOCK_NONE && self.shm.is_none() {
            self.pin = None;
        }
        self.level = self.db.locks.unlock(self.level, want);
        SQLITE_OK
    }

    fn check_reserved(&mut self) -> Result<bool, c_int> {
        Ok(self.db.locks.reserved())
    }

    fn file_control(&mut self, op: c_int, arg: *mut c_void) -> c_int {
        match op {
            ffi::SQLITE_FCNTL_COMMIT_PHASETWO => self.commit(),
            crate::hints::FCNTL_PROBE => {
                // Sent by each connection opening on this file, with itself.
                let d = arg as usize;
                if d != 0 {
                    if self.proj.db == 0 {
                        self.proj.db = d;
                    } else if self.proj.db != d {
                        self.proj.shared = true;
                        self.proj.active = None;
                    }
                }
                SQLITE_OK
            }
            crate::hints::FCNTL_SCHEMA_COOKIE if !self.db.cfg.read_ahead && !self.db.cfg.project_columns => vfs::SQLITE_NOTFOUND,
            crate::hints::FCNTL_SCHEMA_COOKIE => {
                // The cookie SQLite bumps on every schema change (page 1,
                // offset 40): plans cached under an old one are not used.
                let mut p1 = vec![0u8; self.page_size().max(512) as usize];
                let cookie = match self.page(1, &mut p1) {
                    Ok(()) => u32::from_be_bytes([p1[40], p1[41], p1[42], p1[43]]),
                    Err(_) => 0,
                };
                unsafe { *(arg as *mut u32) = cookie };
                SQLITE_OK
            }
            crate::hints::FCNTL_PROJECT => {
                self.proj.active = None;
                if !arg.is_null() && self.db.cfg.project_columns && !self.proj.shared {
                    let p = unsafe { &*(arg as *const crate::hints::Project) };
                    if self.proj.db == p.db as usize {
                        self.proj.active = Some(Active { db: p.db, stmt: p.stmt, sql: p.sql.clone(), proj: p.proj.clone() });
                    }
                }
                let keep = self.proj.active.as_ref().map(|a| a.proj.tables.clone()).unwrap_or_default();
                self.reader.lock().project(keep);
                SQLITE_OK
            }
            crate::hints::FCNTL_SCANS if !self.db.cfg.read_ahead => SQLITE_OK,
            crate::hints::FCNTL_SCANS => {
                let hints = unsafe { &*(arg as *const Vec<crate::readahead::ScanHint>) };
                self.reader.lock().hint(hints);
                SQLITE_OK
            }
            _ => vfs::SQLITE_NOTFOUND,
        }
    }

    fn pragma(&mut self, name: &str, value: Option<&str>) -> Option<Result<Option<String>, String>> {
        let name = name.to_ascii_lowercase();
        match name.as_str() {
            "journal_mode" => match value.map(|v| v.to_ascii_lowercase()) {
                Some(v) if v == "off" => {
                    Some(Err("cloudsqlite: journal_mode=OFF is not supported (use WAL, DELETE, TRUNCATE, PERSIST or MEMORY)".into()))
                }
                _ => None,
            },
            "locking_mode" => match value.map(|v| v.to_ascii_lowercase()) {
                Some(v) if v == "exclusive" => Some(Err("cloudsqlite: locking_mode=EXCLUSIVE is not supported".into())),
                _ => None,
            },
            "cloudsqlite_version" => Some(Ok(Some(self.snap().version.to_string()))),
            "cloudsqlite_refresh" => Some(match self.db.refresh(true) {
                Ok(s) => Ok(Some(s.version.to_string())),
                Err(e) => Err(e.to_string()),
            }),
            "cloudsqlite_gc" => {
                let retention = match value {
                    Some(v) => match v.trim().parse::<u64>() {
                        Ok(secs) => std::time::Duration::from_secs(secs),
                        Err(_) => return Some(Err("cloudsqlite_gc takes a retention in seconds".into())),
                    },
                    None => self.db.cfg.gc_retention,
                };
                Some(match self.db.gc(retention) {
                    Ok(r) => Ok(Some(format!(
                        "deleted={} bytes_deleted={} seen={} oldest_version_kept={} oldest_checkpoint_kept={} delete_errors={} live_readers={} expired_readers={} skipped={} merged_objects={} merged_pages={}",
                        r.objects_deleted, r.bytes_deleted, r.objects_seen, r.oldest_version_kept, r.oldest_checkpoint_kept, r.delete_errors,
                        r.live_readers, r.expired_readers, r.skipped, r.merged_objects, r.merged_pages
                    ))),
                    Err(e) => Err(e.to_string()),
                })
            }
            "cloudsqlite_checkpoint" => Some(self.db.checkpoint_now().map(|_| None).map_err(|e| e.to_string())),
            "cloudsqlite_stats" => {
                let s = &self.db.store.stats;
                let c = &self.db.cache.stats;
                let d = &self.db.stats;
                Some(Ok(Some(format!(
                    "version={} gets={} get_bytes={} puts={} put_bytes={} lists={} cache_hits={} cache_misses={} cache_used={} commits={} conflicts={} checkpoints={} staged_pages={} page_fetches={} prefetched_pages={} projected_pages={} grouped_pages={} run_pages={} built_pages={} projected_groups={} reader_groups={} hinted_streams={} detected_streams={}",
                    self.snap().version,
                    s.gets.load(Relaxed),
                    s.get_bytes.load(Relaxed),
                    s.puts.load(Relaxed),
                    s.put_bytes.load(Relaxed),
                    s.lists.load(Relaxed),
                    c.hits.load(Relaxed),
                    c.misses.load(Relaxed),
                    self.db.cache.used(),
                    d.commits.load(Relaxed),
                    d.conflicts.load(Relaxed),
                    d.checkpoints.load(Relaxed),
                    d.staged_pages.load(Relaxed),
                    d.page_fetches.load(Relaxed),
                    d.prefetched_pages.load(Relaxed),
                    d.projected_pages.load(Relaxed),
                    d.grouped_pages.load(Relaxed),
                    d.run_pages.load(Relaxed),
                    d.built_pages.load(Relaxed),
                    d.projected_groups.load(Relaxed),
                    d.reader_groups.load(Relaxed),
                    d.hinted_streams.load(Relaxed),
                    d.detected_streams.load(Relaxed),
                ))))
            }
            _ => None,
        }
    }

    fn sector_size(&self) -> c_int {
        // SQLite reads this when a connection opens. For a new database it
        // sets the default page size (capped at 8 KiB): bigger pages mean
        // fewer round trips. For an existing one, match its page size, or
        // SQLite journals every page sharing a "sector" on each write.
        match self.db.latest().page_size {
            0 => 8192,
            ps => ps.clamp(512, 65536) as c_int,
        }
    }

    fn shm_map(&mut self, region: usize, size: usize, extend: bool) -> Result<*mut u8, c_int> {
        if self.shm.is_none() {
            // Entering WAL mode: from now on the WAL read lock pins versions.
            self.shm = Some(self.wal.connect());
            self.pin = None;
            self.overlay = None;
            self.txn = None;
        }
        self.wal.map(region, size, extend)
    }

    fn shm_lock(&mut self, offset: usize, n: usize, flags: c_int) -> c_int {
        match self.shm.as_mut() {
            Some(c) => self.wal.lock(c, offset, n, flags, &mut self.pin),
            None => SQLITE_IOERR,
        }
    }

    fn shm_unmap(&mut self, delete: bool) -> c_int {
        if let Some(mut c) = self.shm.take() {
            self.wal.unmap(&mut c, delete, &mut self.pin);
            // Leaving WAL mode (or closing): back to lock-based pinning.
            if self.level >= LOCK_SHARED {
                self.pin = Some(self.db.pin(self.db.latest()));
            }
        }
        SQLITE_OK
    }

    fn device_characteristics(&self) -> c_int {
        // Not POWERSAFE_OVERWRITE: with it SQLite ignores sector_size().
        ffi::SQLITE_IOCAP_SAFE_APPEND
    }
}
