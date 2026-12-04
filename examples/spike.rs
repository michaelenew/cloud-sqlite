//! Phase 0 spike: validate how SQLite drives a VFS that keeps a private
//! "overlay" of written pages and commits it only on COMMIT_PHASETWO.
//!
//! The backend here is deliberately trivial (whole file in memory). Each
//! scenario runs the same SQL against this VFS and against stock in-memory
//! SQLite and compares the full table contents and integrity_check.

use cloudsqlite::lock::LockTable;
use cloudsqlite::vfs::{self, FileImpl, VfsImpl};
use libsqlite3_sys as ffi;
use parking_lot::Mutex;
use rusqlite::{Connection, OpenFlags};
use std::collections::HashMap;
use std::ffi::{c_int, c_void};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

static TRACE: Mutex<Vec<String>> = Mutex::new(Vec::new());
fn t(s: String) {
    TRACE.lock().push(s);
}

#[derive(Default)]
struct Db {
    committed: Mutex<Vec<u8>>,
    locks: LockTable,
    fail_next_commit: AtomicBool,
    commits: AtomicUsize,
}

#[derive(Default)]
struct Spike {
    dbs: Mutex<HashMap<String, Arc<Db>>>,
    scratch: Mutex<HashMap<String, Arc<Mutex<Vec<u8>>>>>,
}

struct MainFile {
    db: Arc<Db>,
    level: c_int,
    overlay: Option<Vec<u8>>,
}

struct Scratch {
    name: String,
    data: Arc<Mutex<Vec<u8>>>,
}

fn read_from(src: &[u8], buf: &mut [u8], off: u64) -> c_int {
    let off = off as usize;
    let n = buf.len();
    if off >= src.len() {
        buf.fill(0);
        return vfs::SQLITE_IOERR_SHORT_READ;
    }
    let avail = (src.len() - off).min(n);
    buf[..avail].copy_from_slice(&src[off..off + avail]);
    if avail < n {
        buf[avail..].fill(0);
        return vfs::SQLITE_IOERR_SHORT_READ;
    }
    vfs::SQLITE_OK
}

fn write_to(dst: &mut Vec<u8>, buf: &[u8], off: u64) {
    let end = off as usize + buf.len();
    if dst.len() < end {
        dst.resize(end, 0);
    }
    dst[off as usize..end].copy_from_slice(buf);
}

impl FileImpl for MainFile {
    fn read(&mut self, buf: &mut [u8], off: u64) -> c_int {
        match &self.overlay {
            Some(o) => read_from(o, buf, off),
            None => read_from(&self.db.committed.lock(), buf, off),
        }
    }
    fn write(&mut self, buf: &[u8], off: u64) -> c_int {
        t(format!("db.write off={off} len={} level={}", buf.len(), self.level));
        assert!(self.level >= vfs::LOCK_EXCLUSIVE, "write without EXCLUSIVE");
        let o = self.overlay.get_or_insert_with(|| self.db.committed.lock().clone());
        write_to(o, buf, off);
        vfs::SQLITE_OK
    }
    fn truncate(&mut self, size: u64) -> c_int {
        t(format!("db.truncate {size}"));
        let o = self.overlay.get_or_insert_with(|| self.db.committed.lock().clone());
        o.truncate(size as usize);
        vfs::SQLITE_OK
    }
    fn sync(&mut self, flags: c_int) -> c_int {
        t(format!("db.xSync flags={flags}"));
        vfs::SQLITE_OK
    }
    fn size(&mut self) -> Result<u64, c_int> {
        Ok(match &self.overlay {
            Some(o) => o.len(),
            None => self.db.committed.lock().len(),
        } as u64)
    }
    fn lock(&mut self, level: c_int) -> c_int {
        let (rc, got) = self.db.locks.lock(self.level, level);
        t(format!("db.lock {} -> {level} rc={rc}", self.level));
        self.level = got;
        rc
    }
    fn unlock(&mut self, level: c_int) -> c_int {
        t(format!("db.unlock {} -> {level}", self.level));
        if level < vfs::LOCK_RESERVED && self.overlay.take().is_some() {
            t("  overlay discarded (no commit)".into());
        }
        self.level = self.db.locks.unlock(self.level, level);
        vfs::SQLITE_OK
    }
    fn check_reserved(&mut self) -> Result<bool, c_int> {
        Ok(self.db.locks.reserved())
    }
    fn file_control(&mut self, op: c_int, _arg: *mut c_void) -> c_int {
        match op {
            ffi::SQLITE_FCNTL_SYNC => {
                t("db.FCNTL_SYNC".into());
                vfs::SQLITE_NOTFOUND
            }
            ffi::SQLITE_FCNTL_COMMIT_PHASETWO => {
                let Some(o) = self.overlay.take() else {
                    t("db.COMMIT_PHASETWO (nothing to commit)".into());
                    return vfs::SQLITE_OK;
                };
                if self.db.fail_next_commit.swap(false, SeqCst) {
                    t("db.COMMIT_PHASETWO -> injected failure, overlay dropped".into());
                    return vfs::SQLITE_IOERR | (100 << 8);
                }
                t(format!("db.COMMIT_PHASETWO commit size={}", o.len()));
                *self.db.committed.lock() = o;
                self.db.commits.fetch_add(1, SeqCst);
                vfs::SQLITE_OK
            }
            _ => vfs::SQLITE_NOTFOUND,
        }
    }
    fn device_characteristics(&self) -> c_int {
        ffi::SQLITE_IOCAP_SAFE_APPEND | ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
    }
}

impl FileImpl for Scratch {
    fn read(&mut self, buf: &mut [u8], off: u64) -> c_int {
        if self.name.ends_with("-journal") {
            t(format!("journal.read off={off} len={}", buf.len()));
        }
        read_from(&self.data.lock(), buf, off)
    }
    fn write(&mut self, buf: &[u8], off: u64) -> c_int {
        write_to(&mut self.data.lock(), buf, off);
        vfs::SQLITE_OK
    }
    fn truncate(&mut self, size: u64) -> c_int {
        self.data.lock().truncate(size as usize);
        vfs::SQLITE_OK
    }
    fn size(&mut self) -> Result<u64, c_int> {
        Ok(self.data.lock().len() as u64)
    }
}

impl VfsImpl for Spike {
    fn open(&self, name: Option<&str>, flags: c_int) -> Result<(Box<dyn FileImpl>, c_int), c_int> {
        if flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
            let name = name.unwrap();
            let db = self.dbs.lock().entry(name.to_string()).or_default().clone();
            return Ok((Box::new(MainFile { db, level: 0, overlay: None }), flags));
        }
        if flags & ffi::SQLITE_OPEN_WAL != 0 {
            return Err(vfs::SQLITE_CANTOPEN);
        }
        let key = name.map(|s| s.to_string()).unwrap_or_else(|| format!("anon-{}", rand::random::<u64>()));
        t(format!("open scratch {key} flags={flags:#x}"));
        let data = self.scratch.lock().entry(key.clone()).or_default().clone();
        Ok((Box::new(Scratch { name: key, data }), flags))
    }
    fn delete(&self, name: &str) -> c_int {
        t(format!("delete {name}"));
        self.scratch.lock().remove(name);
        vfs::SQLITE_OK
    }
    fn access(&self, name: &str, _flags: c_int) -> Result<bool, c_int> {
        Ok(self.scratch.lock().get(name).map(|d| !d.lock().is_empty()).unwrap_or(false))
    }
}

fn dump(c: &Connection) -> Vec<String> {
    let mut out = vec![];
    let mut s = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name").unwrap();
    let tables: Vec<String> = s.query_map([], |r| r.get(0)).unwrap().map(|x| x.unwrap()).collect();
    for tb in tables {
        let mut q = c.prepare(&format!("SELECT * FROM \"{tb}\" ORDER BY 1")).unwrap();
        let n = q.column_count();
        let rows = q
            .query_map([], |r| {
                let mut v = vec![];
                for i in 0..n {
                    v.push(format!("{:?}", r.get_ref(i).unwrap()));
                }
                Ok(v.join("|"))
            })
            .unwrap();
        for r in rows {
            out.push(format!("{tb}:{}", r.unwrap()));
        }
    }
    let ic: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    out.push(format!("integrity:{ic}"));
    out
}

struct Pair {
    ours: Connection,
    reference: Connection,
    name: String,
}

impl Pair {
    fn new(name: &str) -> Pair {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let ours = Connection::open_with_flags_and_vfs(name, flags, "spike").unwrap();
        let reference = Connection::open_in_memory().unwrap();
        Pair { ours, reference, name: name.into() }
    }
    /// Run on both; results (ok/err) must agree.
    fn run(&self, sql: &str) {
        let a = self.ours.execute_batch(sql).map_err(|e| e.to_string());
        let b = self.reference.execute_batch(sql).map_err(|e| e.to_string());
        assert_eq!(a, b, "{sql}");
        if let Err(e) = &a {
            println!("     (both failed as expected: {e})");
        }
    }
    fn check(&self, what: &str) {
        // Re-open a fresh connection so we read what was committed, not a cache.
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let fresh = Connection::open_with_flags_and_vfs(&self.name, flags, "spike").unwrap();
        let a = dump(&fresh);
        let b = dump(&self.reference);
        assert_eq!(a, b, "{what}: committed state differs from reference");
        assert_eq!(dump(&self.ours), b, "{what}: open connection state differs");
        println!("  ok: {what} ({} rows)", a.len() - 1);
    }
}

fn trace_has(s: &str) -> usize {
    TRACE.lock().iter().filter(|l| l.contains(s)).count()
}

fn main() {
    let spike = Arc::new(Spike::default());
    vfs::register("spike", spike.clone(), false).unwrap();

    println!("1. autocommit insert");
    let p = Pair::new("s1");
    p.run("CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT); INSERT INTO t(b) VALUES('x');");
    TRACE.lock().clear();
    p.run("INSERT INTO t(b) VALUES('y')");
    for l in TRACE.lock().iter() {
        println!("     {l}");
    }
    p.check("autocommit");

    println!("2. small transaction rolled back");
    TRACE.lock().clear();
    p.run("BEGIN; INSERT INTO t(b) VALUES('rolled'); ROLLBACK;");
    assert_eq!(trace_has("commit size"), 0);
    p.check("small rollback");

    println!("3. large transaction that spills from cache, rolled back");
    p.run("PRAGMA cache_size=10");
    p.reference.execute_batch("PRAGMA cache_size=10").unwrap();
    TRACE.lock().clear();
    p.run("BEGIN; INSERT INTO t(b) SELECT hex(randomblob(500)) FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<3000) SELECT value FROM c); ROLLBACK;");
    println!(
        "     db writes during txn={} FCNTL_SYNC={} PHASETWO commits={} journal reads={}",
        trace_has("db.write"),
        trace_has("FCNTL_SYNC"),
        trace_has("commit size"),
        trace_has("journal.read")
    );
    assert!(trace_has("db.write") > 0, "expected the cache to spill");
    assert_eq!(trace_has("commit size"), 0);
    p.check("spilled rollback");

    println!("4. large transaction that spills, committed");
    TRACE.lock().clear();
    p.run("BEGIN; INSERT INTO t(b) SELECT 'v'||value FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<3000) SELECT value FROM c); COMMIT;");
    assert_eq!(trace_has("commit size"), 1);
    p.check("spilled commit");

    println!("5. savepoint rollback inside a spilled txn, then commit");
    p.run(
        "BEGIN; UPDATE t SET b=b||'-1' WHERE a%2=0; SAVEPOINT s; DELETE FROM t WHERE a%3=0; \
         INSERT INTO t(b) SELECT 'w'||value FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<2000) SELECT value FROM c); ROLLBACK TO s; \
         UPDATE t SET b=b||'-2' WHERE a%5=0; RELEASE s; COMMIT;",
    );
    p.check("savepoint");

    println!("6. constraint failure in the middle of a multi-row statement");
    p.run("CREATE TABLE u(k INTEGER PRIMARY KEY, v UNIQUE); INSERT INTO u VALUES(1,1),(2,2);");
    p.run("INSERT INTO u SELECT value+10, value FROM (WITH RECURSIVE c(value) AS (SELECT 3 UNION ALL SELECT value+1 FROM c WHERE value<2000) SELECT value FROM c) UNION ALL SELECT 99999, 1;");
    p.run("BEGIN; INSERT INTO u SELECT value+5000, value+5000 FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<2000) SELECT value FROM c); \
           UPDATE u SET v = 3 WHERE k > 1; COMMIT;");
    p.run("ROLLBACK");
    p.check("statement rollback");

    println!("7. failure injected at the commit point");
    let db = spike.dbs.lock().get("s1").unwrap().clone();
    db.fail_next_commit.store(true, SeqCst);
    let r = p.ours.execute_batch("BEGIN; DELETE FROM t WHERE a < 1000; INSERT INTO t(b) VALUES('lost'); COMMIT;");
    println!("     app sees: {r:?}");
    assert!(r.is_err());
    let _ = p.ours.execute_batch("ROLLBACK");
    // The reference did not run it: states must still match, also via the old connection.
    p.check("after failed commit");
    p.run("INSERT INTO t(b) VALUES('after-failure')");
    p.check("next transaction after failure");

    println!("8. exclusive locking mode: several commits and a rollback");
    p.run("PRAGMA locking_mode=EXCLUSIVE");
    let before = db.commits.load(SeqCst);
    p.run("INSERT INTO t(b) VALUES('e1')");
    p.run("INSERT INTO t(b) VALUES('e2')");
    p.run("BEGIN; INSERT INTO t(b) SELECT 'z'||value FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<3000) SELECT value FROM c); ROLLBACK;");
    p.run("UPDATE t SET b='e3' WHERE b='e2'");
    assert_eq!(db.commits.load(SeqCst) - before, 3);
    p.run("PRAGMA locking_mode=NORMAL; SELECT count(*) FROM t;");
    p.check("exclusive mode");

    println!("9. shrink: big delete + VACUUM");
    let size_before = db.committed.lock().len();
    p.run("DELETE FROM t WHERE a > 50; VACUUM;");
    let size_after = db.committed.lock().len();
    println!("     file {size_before} -> {size_after} bytes");
    assert!(size_after < size_before);
    p.check("vacuum");

    println!("10. auto_vacuum=FULL shrink on commit");
    let p2 = Pair::new("s2");
    p2.run("PRAGMA auto_vacuum=FULL; CREATE TABLE t(x); INSERT INTO t SELECT printf('%.3000c', value) FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<500) SELECT value FROM c);");
    p2.run("DELETE FROM t WHERE rowid > 10;");
    p2.check("auto_vacuum shrink");

    for mode in ["TRUNCATE", "PERSIST", "MEMORY", "OFF"] {
        println!("11. journal_mode={mode}: spilled rollback, savepoint, commit");
        let p = Pair::new(&format!("j-{mode}"));
        p.run(&format!("PRAGMA journal_mode={mode}; PRAGMA cache_size=10;"));
        p.reference.execute_batch(&format!("PRAGMA journal_mode={mode}; PRAGMA cache_size=10;")).unwrap();
        p.run("CREATE TABLE t(a INTEGER PRIMARY KEY, b); INSERT INTO t(b) SELECT value FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<500) SELECT value FROM c);");
        p.run("BEGIN; UPDATE t SET b=randomblob(400); ROLLBACK;");
        p.run("BEGIN; SAVEPOINT a; DELETE FROM t WHERE a%2=1; ROLLBACK TO a; RELEASE a; INSERT INTO t(b) VALUES(1); COMMIT;");
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| p.check(&format!("journal_mode={mode}"))));
        if r.is_err() {
            println!("  !! journal_mode={mode} does NOT match the reference");
        }
    }

    println!("12. sort larger than cache uses temp files through the VFS");
    TRACE.lock().clear();
    let p3 = Pair::new("s3");
    p3.run("PRAGMA cache_size=20; CREATE TABLE big(x, y); INSERT INTO big SELECT random(), randomblob(200) FROM (WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<20000) SELECT value FROM c);");
    let n: i64 = p3.ours.query_row("SELECT count(*) FROM (SELECT x FROM big ORDER BY y)", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 20000);
    println!("     temp files opened through VFS: {}", trace_has("open scratch anon"));

    println!("13. two connections: reader sees only committed data");
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let w = Connection::open_with_flags_and_vfs("s4", flags | OpenFlags::SQLITE_OPEN_CREATE, "spike").unwrap();
    let r = Connection::open_with_flags_and_vfs("s4", flags, "spike").unwrap();
    w.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES(1); BEGIN; INSERT INTO t VALUES(2);").unwrap();
    let c: i64 = r.query_row("SELECT count(*) FROM t", [], |x| x.get(0)).unwrap();
    assert_eq!(c, 1);
    w.execute_batch("COMMIT").unwrap();
    let c: i64 = r.query_row("SELECT count(*) FROM t", [], |x| x.get(0)).unwrap();
    assert_eq!(c, 2);
    println!("  ok");

    println!("\nSPIKE PASSED");
}
