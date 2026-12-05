#![allow(dead_code)]
use cloudsqlite::store::{MemStore, Store};
use cloudsqlite::{CloudVfs, Config};
use rusqlite::{Connection, OpenFlags};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

static N: AtomicUsize = AtomicUsize::new(0);

/// A simulated machine: its own VFS (own caches, own in-process state)
/// talking to a shared store.
pub struct Machine {
    pub vfs_name: String,
    pub vfs: Arc<CloudVfs>,
}

impl Machine {
    pub fn new(store: Arc<dyn Store>, tweak: impl FnOnce(&mut Config)) -> Machine {
        let mut cfg = Config::new(store);
        cfg.refresh_interval = std::time::Duration::ZERO;
        // Tests collect garbage while nothing else runs: no grace period.
        cfg.gc_grace = std::time::Duration::ZERO;
        tweak(&mut cfg);
        let vfs_name = format!("m{}", N.fetch_add(1, Ordering::SeqCst));
        let vfs = cloudsqlite::register(&vfs_name, cfg).unwrap();
        Machine { vfs_name, vfs }
    }
    pub fn open(&self, db: &str) -> Connection {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let c = Connection::open_with_flags_and_vfs(db, flags, self.vfs_name.as_str()).unwrap();
        c.busy_timeout(std::time::Duration::from_secs(10)).unwrap();
        c
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        // A machine going away withdraws its readers-tracker records.
        self.vfs.close_all();
    }
}

pub fn mem() -> Arc<MemStore> {
    MemStore::new()
}

/// Every row of every table, plus integrity_check, as comparable strings.
pub fn dump(c: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut out = vec![];
    let tables: Vec<String> = {
        let mut s = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")?;
        s.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?
    };
    for tb in tables {
        let mut q = c.prepare(&format!("SELECT * FROM \"{tb}\" ORDER BY 1, 2"))?;
        let n = q.column_count();
        let rows = q.query_map([], |r| {
            let mut v = vec![];
            for i in 0..n {
                v.push(match r.get_ref(i)? {
                    rusqlite::types::ValueRef::Blob(b) => format!("blob:{}:{:08x}", b.len(), crc(b)),
                    x => format!("{x:?}"),
                });
            }
            Ok(v.join("|"))
        })?;
        for r in rows {
            out.push(format!("{tb}:{}", r?));
        }
    }
    let idx: Vec<String> = {
        let mut s = c.prepare("SELECT name||':'||ifnull(sql,'') FROM sqlite_schema ORDER BY name")?;
        s.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?
    };
    out.extend(idx);
    let ic: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    out.push(format!("integrity:{ic}"));
    Ok(out)
}

fn crc(b: &[u8]) -> u32 {
    let mut h: u32 = 0x811c9dc5;
    for x in b {
        h = (h ^ *x as u32).wrapping_mul(0x01000193);
    }
    h
}
