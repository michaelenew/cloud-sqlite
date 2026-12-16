//! Drive the VFS file interface directly, for sequences ordinary SQL rarely
//! produces.

mod common;
use cloudsqlite::vfs::{FileImpl, LOCK_EXCLUSIVE, LOCK_NONE, LOCK_RESERVED, LOCK_SHARED, SQLITE_OK, VfsImpl};
use common::*;
use libsqlite3_sys as ffi;

fn page(f: &mut Box<dyn FileImpl>, pgno: u64) -> Vec<u8> {
    let mut b = vec![0u8; 1024];
    f.read(&mut b, (pgno - 1) * 1024);
    b
}

fn open(m: &Machine) -> Box<dyn FileImpl> {
    m.vfs.open(Some("r"), ffi::SQLITE_OPEN_MAIN_DB | ffi::SQLITE_OPEN_READWRITE).unwrap().0
}

#[test]
fn shrink_then_regrow_reads_zeros_not_old_pages() {
    let store = mem();
    let m = Machine::new(store.clone(), |_| {});
    let c = m.open("r");
    c.execute_batch(
        "PRAGMA page_size=1024; CREATE TABLE t(x);
         INSERT INTO t SELECT zeroblob(900) FROM (WITH RECURSIVE c(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM c WHERE v<30) SELECT v FROM c);
         UPDATE t SET x = randomblob(900);",
    )
    .unwrap();
    drop(c);

    let mut f = open(&m);
    assert_eq!(f.lock(LOCK_SHARED), SQLITE_OK);
    let old5 = page(&mut f, 5);
    assert!(old5.iter().any(|b| *b != 0));
    let old2 = page(&mut f, 2);
    assert_eq!(f.lock(LOCK_RESERVED), SQLITE_OK);
    assert_eq!(f.lock(LOCK_EXCLUSIVE), SQLITE_OK);
    // Shrink to 3 pages, then write page 10: pages 4..9 must now be zeros.
    assert_eq!(f.truncate(3 * 1024), SQLITE_OK);
    assert_eq!(f.write(&[7u8; 1024], 9 * 1024), SQLITE_OK);
    assert_eq!(f.size().unwrap(), 10 * 1024);
    assert!(page(&mut f, 5).iter().all(|b| *b == 0));
    assert_eq!(page(&mut f, 10), vec![7u8; 1024]);
    assert_eq!(page(&mut f, 2), old2);
    assert_eq!(f.file_control(ffi::SQLITE_FCNTL_COMMIT_PHASETWO, std::ptr::null_mut()), SQLITE_OK);
    f.unlock(LOCK_SHARED);
    f.unlock(LOCK_NONE);

    // Another machine sees the same committed file.
    let m2 = Machine::new(store, |c| c.checkpoint_log_entries = 1);
    let mut g = open(&m2);
    assert_eq!(g.lock(LOCK_SHARED), SQLITE_OK);
    assert_eq!(g.size().unwrap(), 10 * 1024);
    assert!(page(&mut g, 5).iter().all(|b| *b == 0));
    assert_eq!(page(&mut g, 10), vec![7u8; 1024]);
    assert_eq!(page(&mut g, 2), old2);
}

#[test]
fn rollback_without_commit_signal_leaves_nothing() {
    let store = mem();
    let m = Machine::new(store.clone(), |_| {});
    m.open("r").execute_batch("PRAGMA page_size=1024; CREATE TABLE t(x); INSERT INTO t VALUES(1);").unwrap();
    let before = store.keys().len();
    let mut f = open(&m);
    f.lock(LOCK_SHARED);
    f.lock(LOCK_RESERVED);
    f.lock(LOCK_EXCLUSIVE);
    f.write(&[9u8; 1024], 1024);
    // SQLite's rollback path still calls FCNTL_SYNC; only PHASETWO commits.
    assert_eq!(f.file_control(ffi::SQLITE_FCNTL_SYNC, std::ptr::null_mut()), ffi::SQLITE_NOTFOUND);
    f.unlock(LOCK_SHARED);
    f.unlock(LOCK_NONE);
    assert_eq!(store.keys().len(), before, "nothing may be written without a commit");
    let c = m.open("r");
    let x: i64 = c.query_row("SELECT x FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(x, 1);
}
