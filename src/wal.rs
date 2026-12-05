//! WAL mode.
//!
//! In SQLite's WAL ("write-ahead log") mode, a commit appends changed pages
//! to a `-wal` file instead of rewriting the database file, and a small
//! shared-memory index (the "wal-index") tells each reader which pages to
//! take from the log. Its benefit is concurrency: readers never wait for the
//! writer and the writer never waits for readers.
//!
//! Here the bucket stays the only place a commit lives. The `-wal` file and
//! the shared memory are local to this process and only coordinate the
//! connections inside it:
//!
//! * When SQLite writes the frame that marks a commit, the transaction's
//!   frames are read back from the log and published to the bucket right
//!   then, before SQLite tells any other connection about it. If publishing
//!   fails, the frame write fails and SQLite rolls back.
//! * `current` is the version the "database file" holds, as far as the WAL
//!   protocol is concerned. A connection's reads of the database file come
//!   from the version it pinned when it took its read lock, which is `current`
//!   at that moment. The log frames it then reads on top of that are, by
//!   construction, changes already contained in `current` or in the version the
//!   writer is publishing, so every reader sees exactly one version.
//! * Once no reader depends on the log, the frames are marked as copied
//!   into the database ("backfilled") without copying anything: `current`
//!   already contains them. Readers then ignore the log entirely.
//! * Versions committed by other machines are taken on when no local
//!   transaction depends on the log, by changing the wal-index header so
//!   SQLite discards its page cache.
//!
//! Invariants (checked by `tests/wal.rs` and the WAL seeds of the fuzz test):
//! (a) while no connection holds the WRITE lock, `current` is the version the
//!     wal-index header describes;
//! (b) the backfill mark only moves while no connection holds the WRITE
//!     lock and no reader holds a read slot that uses the log, so a reader
//!     never finds frames it relies on declared already in its pinned
//!     version when they are not.

use crate::cloudvfs::{IOERR_IN_DOUBT, err_code, put_page, resize};
use crate::engine::{Database, Overlay, Pinned, Snapshot};
use crate::scratch::ScratchFile;
use crate::tracker::TxnGuard;
use crate::vfs::{FileImpl, SQLITE_BUSY, SQLITE_IOERR, SQLITE_OK};
use libsqlite3_sys as ffi;
use parking_lot::Mutex;
use std::ffi::c_int;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Size of one shared-memory region, as SQLite asks for it.
pub const REGION: usize = 32768;
const WRITE: usize = 0;
const CKPT: usize = 1;
const RECOVER: usize = 2;
const READ0: usize = 3;
const NSLOT: usize = 8;

// Offsets in the wal-index (region 0).
const HDR_ICHANGE: usize = 8;
const HDR_ISINIT: usize = 12;
const HDR_MXFRAME: usize = 16;
const HDR_NPAGE: usize = 20;
const HDR_LEN: usize = 48;
const CKPT_NBACKFILL: usize = 96;
const CKPT_NBACKFILL_ATTEMPTED: usize = 128;

pub struct Wal {
    pub db: Arc<Database>,
    /// Content of the `-wal` file.
    pub file: Arc<ScratchFile>,
    /// Whether SQLite considers the `-wal` file to exist.
    pub exists: AtomicBool,
    st: Mutex<State>,
    writer: Mutex<Option<Writer>>,
    next_id: AtomicU64,
}

struct State {
    /// Shared-memory regions. `u64` for alignment; never moved or freed
    /// while the `Wal` lives, since connections keep raw pointers to them.
    regions: Vec<Region>,
    shared: [u32; NSLOT],
    /// Connection id holding the slot exclusively, or 0.
    excl: [u64; NSLOT],
    current: Arc<Snapshot>,
}

/// One region of shared memory. SQLite reads and writes it through raw
/// pointers from any thread, so it is only ever touched as raw memory here.
struct Region(*mut u8);
unsafe impl Send for Region {}

impl Region {
    fn new() -> Region {
        let b: Box<[u64]> = vec![0u64; REGION / 8].into_boxed_slice();
        Region(Box::into_raw(b) as *mut u64 as *mut u8)
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        unsafe { drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(self.0 as *mut u64, REGION / 8))) }
    }
}

struct Writer {
    base: Arc<Snapshot>,
    /// The wal-index's last frame when the commit was published. If it is
    /// unchanged when the write lock is released, SQLite failed after the
    /// publish and rolled back its side.
    start: u32,
    _txn: TxnGuard,
    /// Set once the commit frame has been published.
    published: Option<Arc<Snapshot>>,
}

/// One connection's view of the shared-memory locks.
pub struct ShmConn {
    id: u64,
    held: [u8; NSLOT], // 0 none, 1 shared, 2 exclusive
}

impl State {
    fn word(&self, off: usize) -> Option<u32> {
        let r = self.regions.first()?;
        // SAFETY: region 0 is REGION bytes, aligned; other connections may
        // write it concurrently, as with any shared memory.
        Some(unsafe { std::ptr::read_volatile(r.0.add(off) as *const u32) })
    }

    fn set_word(&self, off: usize, v: u32) {
        if let Some(r) = self.regions.first() {
            unsafe { std::ptr::write_volatile(r.0.add(off) as *mut u32, v) }
        }
    }

    fn initialised(&self) -> bool {
        self.word(HDR_ISINIT).is_some_and(|w| w.to_ne_bytes()[0] == 1)
    }

    fn log_in_use(&self) -> bool {
        self.excl[WRITE] != 0 || self.excl[CKPT] != 0 || self.excl[RECOVER] != 0 || self.shared[READ0 + 1..].iter().any(|n| *n > 0)
    }

    /// Mark every frame as already in the database: `current` contains them.
    fn backfill(&self) {
        if !self.initialised() || self.log_in_use() {
            return;
        }
        let mx = self.word(HDR_MXFRAME).unwrap_or(0);
        if self.word(CKPT_NBACKFILL) != Some(mx) {
            self.set_word(CKPT_NBACKFILL, mx);
            self.set_word(CKPT_NBACKFILL_ATTEMPTED, mx);
        }
    }

    /// Take on a newer version committed elsewhere, if nothing local depends
    /// on the log.
    fn take_newer(&mut self, s: Arc<Snapshot>) {
        if s.version <= self.current.version || s.page_size != self.current.page_size || !self.initialised() || self.log_in_use() {
            return;
        }
        if self.word(HDR_MXFRAME) != self.word(CKPT_NBACKFILL) {
            return;
        }
        // Change the header so every connection drops its page cache:
        // bump the change counter, set the size, recompute the checksum and
        // write the second copy before the first, as SQLite does.
        let mut h = [0u32; HDR_LEN / 4];
        for (i, w) in h.iter_mut().enumerate() {
            *w = self.word(i * 4).unwrap();
        }
        h[HDR_ICHANGE / 4] = h[HDR_ICHANGE / 4].wrapping_add(1);
        if h[HDR_NPAGE / 4] != 0 {
            h[HDR_NPAGE / 4] = s.db_pages;
        }
        let (mut s1, mut s2) = (0u32, 0u32);
        for pair in h[..10].chunks(2) {
            s1 = s1.wrapping_add(pair[0]).wrapping_add(s2);
            s2 = s2.wrapping_add(pair[1]).wrapping_add(s1);
        }
        h[10] = s1;
        h[11] = s2;
        for (i, w) in h.iter().enumerate() {
            self.set_word(HDR_LEN + i * 4, *w);
        }
        std::sync::atomic::fence(Ordering::SeqCst);
        for (i, w) in h.iter().enumerate() {
            self.set_word(i * 4, *w);
        }
        self.current = s;
    }
}

impl Wal {
    pub fn new(db: Arc<Database>, file: Arc<ScratchFile>) -> Arc<Wal> {
        let current = db.latest();
        Arc::new(Wal {
            db,
            file,
            exists: AtomicBool::new(false),
            st: Mutex::new(State { regions: vec![], shared: [0; NSLOT], excl: [0; NSLOT], current }),
            writer: Mutex::new(None),
            next_id: AtomicU64::new(1),
        })
    }

    pub fn connect(&self) -> ShmConn {
        ShmConn { id: self.next_id.fetch_add(1, Ordering::Relaxed), held: [0; NSLOT] }
    }

    /// The version the database file holds for a connection with no read lock.
    pub fn current(&self) -> Arc<Snapshot> {
        self.st.lock().current.clone()
    }

    pub fn map(&self, region: usize, size: usize, extend: bool) -> Result<*mut u8, c_int> {
        if size != REGION {
            return Err(SQLITE_IOERR);
        }
        let mut st = self.st.lock();
        while st.regions.len() <= region {
            if !extend {
                return Ok(std::ptr::null_mut());
            }
            st.regions.push(Region::new());
        }
        Ok(st.regions[region].0)
    }

    pub fn lock(&self, c: &mut ShmConn, off: usize, n: usize, flags: c_int, pin: &mut Option<Pinned>) -> c_int {
        if off + n > NSLOT || n == 0 {
            return SQLITE_IOERR;
        }
        let excl = flags & ffi::SQLITE_SHM_EXCLUSIVE != 0;
        if flags & ffi::SQLITE_SHM_UNLOCK != 0 {
            self.release(c, off, n, pin);
            return SQLITE_OK;
        }
        let recovering = excl && off <= RECOVER && RECOVER < off + n;
        // Fetched before taking the lock table: it may go to the bucket.
        let fresh = if (!excl && off == READ0) || recovering { self.db.snapshot_for_read().ok() } else { None };
        let mut st = self.st.lock();
        for i in off..off + n {
            match (c.held[i], excl) {
                (2, _) | (1, false) => continue,
                (1, true) => return SQLITE_BUSY,
                _ => {}
            }
            if st.excl[i] != 0 || (excl && st.shared[i] > 0) {
                return SQLITE_BUSY;
            }
        }
        if excl && off == CKPT && n == 1 {
            // A checkpointer may only run while nothing local depends on the
            // log, and holds off new writers while it runs (see invariant b).
            if (st.excl[WRITE] != 0 && st.excl[WRITE] != c.id) || st.shared[READ0 + 1..].iter().any(|n| *n > 0) {
                return SQLITE_BUSY;
            }
        }
        if excl && off == WRITE {
            // Also taken to rebuild the wal-index, so allowed on read-only
            // machines: SQLite has the file read-only and the engine refuses
            // to commit there.
            if st.excl[CKPT] != 0 && st.excl[CKPT] != c.id {
                return SQLITE_BUSY;
            }
        }
        for i in off..off + n {
            if c.held[i] != 0 {
                continue;
            }
            if excl {
                st.excl[i] = c.id;
                c.held[i] = 2;
            } else {
                st.shared[i] += 1;
                c.held[i] = 1;
            }
        }
        if recovering {
            // The wal-index is being rebuilt from scratch, so no reader is
            // using the log. Every frame in it was published already: start
            // from an empty log and the newest version.
            self.file.truncate(0);
            if let Some(s) = fresh.clone()
                && s.version >= st.current.version
            {
                st.current = s;
            }
        }
        if excl && off == WRITE {
            let base = st.current.clone();
            *self.writer.lock() = Some(Writer { base, start: 0, _txn: TxnGuard::new(&self.db.usage), published: None });
        }
        if !excl && off >= READ0 {
            if off == READ0
                && let Some(s) = fresh
            {
                st.take_newer(s);
            }
            *pin = Some(self.db.pin(st.current.clone()));
            let pause = self.db.cfg.wal_test_pause;
            if off > READ0 && !pause.is_zero() {
                drop(st);
                std::thread::sleep(pause);
            }
        }
        SQLITE_OK
    }

    fn release(&self, c: &mut ShmConn, off: usize, n: usize, pin: &mut Option<Pinned>) {
        let mut st = self.st.lock();
        let mut read_released = false;
        for i in off..off + n {
            match c.held[i] {
                1 => {
                    st.shared[i] -= 1;
                    read_released |= i >= READ0;
                }
                2 => {
                    st.excl[i] = 0;
                    if i == WRITE
                        && let Some(w) = self.writer.lock().take()
                        && let Some(s) = w.published
                    {
                        if st.word(HDR_MXFRAME) != Some(w.start) {
                            st.current = s;
                        } else {
                            // Published, but SQLite rolled back after an
                            // error (reported as in doubt). The version is
                            // taken on like one from another machine.
                            log::warn!("{}: version {} published but rolled back locally", self.db.name, s.version);
                        }
                    }
                }
                _ => {}
            }
            c.held[i] = 0;
        }
        if read_released {
            *pin = None;
        }
        st.backfill();
    }

    pub fn unmap(&self, c: &mut ShmConn, delete: bool, pin: &mut Option<Pinned>) {
        self.release(c, 0, NSLOT, pin);
        if delete {
            let st = self.st.lock();
            for r in &st.regions {
                unsafe { std::ptr::write_bytes(r.0, 0, REGION) }
            }
        }
    }

    /// A write to the `-wal` file. Frame contents feed the writer's
    /// transaction; the commit frame publishes it.
    fn write(&self, buf: &[u8], off: u64) -> c_int {
        let rc = self.file.write(buf, off);
        if rc != SQLITE_OK || off < 32 {
            return rc;
        }
        let mut h = [0u8; 32];
        if self.file.read(&mut h, 0) != SQLITE_OK {
            return SQLITE_IOERR;
        }
        let ps = u32::from_be_bytes([h[8], h[9], h[10], h[11]]);
        let frame = 24 + ps as u64;
        if ps == 0 || buf.len() != ps as usize || (off - 32) % frame != 24 {
            return SQLITE_OK; // a frame header: read back with the data
        }
        let mut fh = [0u8; 24];
        if self.file.read(&mut fh, off - 24) != SQLITE_OK {
            return SQLITE_IOERR;
        }
        let ntrunc = u32::from_be_bytes([fh[4], fh[5], fh[6], fh[7]]);
        if ntrunc == 0 {
            return SQLITE_OK; // not a commit: read back when the commit frame comes
        }
        // The commit frame. SQLite has not yet published it in the
        // wal-index, so the index's last frame is where this transaction
        // started. Frames from there to here are exactly the transaction:
        // statement and savepoint rollbacks rewind the log and overwrite
        // what they undid, so frames must not be taken as they are written.
        let start32 = self.st.lock().word(HDR_MXFRAME).unwrap_or(0);
        let start = start32 as u64;
        let this = (off - 32) / frame + 1;
        let mut g = self.writer.lock();
        let Some(w) = g.as_mut() else {
            log::error!("WAL frame written without the WAL write lock");
            return SQLITE_IOERR;
        };
        if w.published.is_some() {
            return SQLITE_OK; // padding repeats the commit frame
        }
        let mut ov = Overlay::new(&w.base);
        if ov.page_size == 0 {
            ov.page_size = ps;
        }
        if ov.page_size != ps {
            log::error!("WAL page size {ps} differs from the database's {}", ov.page_size);
            return SQLITE_IOERR;
        }
        // Newest frame of each page.
        let mut last: std::collections::BTreeMap<u32, u64> = Default::default();
        for k in start + 1..=this {
            let at = 32 + (k - 1) * frame;
            if self.file.read(&mut fh, at) != SQLITE_OK {
                return SQLITE_IOERR;
            }
            last.insert(u32::from_be_bytes([fh[0], fh[1], fh[2], fh[3]]), k);
        }
        let mut page = vec![0u8; ps as usize];
        for (pgno, k) in last {
            if pgno > ntrunc {
                continue;
            }
            if self.file.read(&mut page, 32 + (k - 1) * frame + 24) != SQLITE_OK {
                return SQLITE_IOERR;
            }
            let rc = put_page(&self.db, &mut ov, pgno, page.as_slice().into());
            if rc != SQLITE_OK {
                return rc;
            }
        }
        resize(&mut ov, ntrunc);
        ov.touched = true;
        match self.db.commit(&w.base, &ov) {
            Ok(s) => {
                w.start = start32;
                w.published = Some(s)
            }
            Err(e) => {
                log::warn!("commit of {} failed: {e}", self.db.name);
                return err_code(&e);
            }
        }
        SQLITE_OK
    }
}

/// A connection's handle on the `-wal` file.
pub struct WalFile(pub Arc<Wal>);

impl WalFile {
    /// Once the current transaction is published, a failure makes SQLite
    /// roll back what the bucket already holds: say so.
    fn outcome(&self, rc: c_int) -> c_int {
        if rc != SQLITE_OK && self.0.writer.lock().as_ref().is_some_and(|w| w.published.is_some()) {
            return IOERR_IN_DOUBT;
        }
        rc
    }
}

impl FileImpl for WalFile {
    fn read(&mut self, buf: &mut [u8], off: u64) -> c_int {
        let rc = self.0.file.read(buf, off);
        self.outcome(rc)
    }
    fn write(&mut self, buf: &[u8], off: u64) -> c_int {
        let rc = self.0.write(buf, off);
        self.outcome(rc)
    }
    fn truncate(&mut self, size: u64) -> c_int {
        let rc = self.0.file.truncate(size);
        self.outcome(rc)
    }
    fn size(&mut self) -> Result<u64, c_int> {
        Ok(self.0.file.size())
    }
    fn device_characteristics(&self) -> c_int {
        ffi::SQLITE_IOCAP_SAFE_APPEND | ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE | ffi::SQLITE_IOCAP_SEQUENTIAL
    }
}
