//! WAL mode: SQLite's write-ahead-log locking, with every commit still
//! published to the bucket.
mod common;
use common::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

fn wal(c: &rusqlite::Connection) {
    let m: String = c.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0)).unwrap();
    assert_eq!(m, "wal");
}

fn total(c: &rusqlite::Connection) -> rusqlite::Result<(i64, i64)> {
    c.query_row("SELECT sum(bal), count(*) FROM acct", [], |r| Ok((r.get(0)?, r.get(1)?)))
}

#[test]
fn wal_mode_commits_reach_the_bucket() {
    let store = mem();
    let a = Machine::new(store.clone(), |_| {});
    let c = a.open("w");
    wal(&c);
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t(v) VALUES ('one'),('two');").unwrap();
    for i in 0..50 {
        c.execute("INSERT INTO t(v) VALUES (?)", [format!("row {i}")]).unwrap();
    }
    let want = dump(&c).unwrap();
    // Another machine sees every commit, and opens in WAL mode itself.
    let b = Machine::new(store.clone(), |_| {});
    let cb = b.open("w");
    assert_eq!(dump(&cb).unwrap(), want);
    let m: String = cb.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
    assert_eq!(m, "wal");
    // It writes; the first machine sees that too (a version from elsewhere).
    cb.execute("INSERT INTO t(v) VALUES ('from b')", []).unwrap();
    let want = dump(&cb).unwrap();
    assert_eq!(dump(&c).unwrap(), want);
    // Fresh process, same result; and back to rollback mode works.
    drop((c, cb));
    let c2 = Machine::new(store.clone(), |_| {}).open("w");
    assert_eq!(dump(&c2).unwrap(), want);
    let m: String = c2.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get(0)).unwrap();
    assert_eq!(m, "delete");
    c2.execute("INSERT INTO t(v) VALUES ('rollback again')", []).unwrap();
    let want = dump(&c2).unwrap();
    assert_eq!(dump(&Machine::new(store.clone(), |_| {}).open("w")).unwrap(), want);
}

#[test]
fn readers_do_not_block_the_writer() {
    // In rollback mode a commit waits for every reader on this machine to
    // finish. In WAL mode it does not, and the reader keeps its version.
    let store = mem();
    let m = Machine::new(store.clone(), |_| {});
    let w = m.open("w");
    wal(&w);
    w.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t(v) VALUES (1);").unwrap();
    let r = m.open("w");
    r.execute_batch("BEGIN").unwrap();
    let before = dump(&r).unwrap();
    w.busy_timeout(Duration::ZERO).unwrap();
    for i in 0..20 {
        w.execute("INSERT INTO t(v) VALUES (?)", [i]).unwrap(); // would be SQLITE_BUSY in rollback mode
    }
    assert_eq!(dump(&r).unwrap(), before, "an open read transaction keeps its version");
    r.execute_batch("COMMIT").unwrap();
    assert_eq!(dump(&r).unwrap(), dump(&w).unwrap());
}

#[test]
fn big_transaction_spills_log_frames_before_commit() {
    // A transaction larger than SQLite's page cache writes log frames before
    // COMMIT, and rewrites some of them in place; and larger than the write
    // buffer it uploads early.
    let store = mem();
    let m = Machine::new(store.clone(), |c| c.write_buffer_bytes = 1 << 20);
    let c = m.open("w");
    wal(&c);
    c.execute_batch(
        "PRAGMA cache_size = 20;
         CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);
         BEGIN;
         INSERT INTO t(v) SELECT randomblob(900) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<5000) SELECT x FROM c);
         UPDATE t SET v = randomblob(800) WHERE id % 7 = 0;
         DELETE FROM t WHERE id % 11 = 0;
         COMMIT;",
    )
    .unwrap();
    let want = dump(&c).unwrap();
    let db = m.vfs.database("w").unwrap();
    assert!(db.stats.staged_pages.load(Ordering::Relaxed) > 0, "expected early uploads");
    assert_eq!(dump(&Machine::new(store.clone(), |_| {}).open("w")).unwrap(), want);
    // A rolled-back big transaction leaves nothing behind.
    c.execute_batch("BEGIN; DELETE FROM t; INSERT INTO t(v) SELECT randomblob(900) FROM t LIMIT 0; ROLLBACK;").unwrap();
    assert_eq!(dump(&c).unwrap(), want);
    assert_eq!(dump(&Machine::new(store.clone(), |_| {}).open("w")).unwrap(), want);
}

#[test]
fn concurrent_readers_and_writer_see_consistent_totals() {
    let store = mem();
    let m = Arc::new(Machine::new(store.clone(), |c| c.checkpoint_log_entries = 16));
    let c = m.open("bank");
    wal(&c);
    c.execute_batch(
        "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INT);
         INSERT INTO acct(bal) SELECT 100 FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<200) SELECT x FROM c);",
    )
    .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let checks = Arc::new(AtomicU64::new(0));
    let mut hs = vec![];
    for t in 0..4 {
        let (m, stop, checks) = (m.clone(), stop.clone(), checks.clone());
        hs.push(std::thread::spawn(move || {
            let r = m.open("bank");
            while !stop.load(Ordering::Relaxed) {
                if t % 2 == 0 {
                    assert_eq!(total(&r).unwrap(), (20000, 200));
                } else {
                    // Two reads in one transaction must agree.
                    r.execute_batch("BEGIN").unwrap();
                    let a = total(&r).unwrap();
                    std::thread::sleep(Duration::from_millis(1));
                    let b = total(&r).unwrap();
                    r.execute_batch("COMMIT").unwrap();
                    assert_eq!(a, (20000, 200));
                    assert_eq!(a, b);
                }
                checks.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    // A reader on another machine, following along.
    let other = Machine::new(store.clone(), |_| {});
    let o = other.open("bank");
    for i in 0..300 {
        let from = (i * 37) % 200 + 1;
        let to = (i * 91) % 200 + 1;
        c.execute_batch(&format!("BEGIN; UPDATE acct SET bal = bal - 5 WHERE id = {from}; UPDATE acct SET bal = bal + 5 WHERE id = {to}; COMMIT;")).unwrap();
        if i % 50 == 0 {
            assert_eq!(total(&o).unwrap(), (20000, 200));
        }
    }
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    eprintln!("consistent reads checked: {}", checks.load(Ordering::Relaxed));
    assert!(checks.load(Ordering::Relaxed) > 20);
    assert_eq!(dump(&o).unwrap(), dump(&c).unwrap());
}

#[test]
fn local_reader_picks_up_another_machines_commits() {
    let store = mem();
    let a = Machine::new(store.clone(), |_| {});
    let ca = a.open("w");
    wal(&ca);
    ca.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t(v) VALUES (1);").unwrap();
    let b = Machine::new(store.clone(), |_| {});
    let cb = b.open("w");
    let cb2 = b.open("w");
    for round in 0..10 {
        // Alternate writers between machines; each sees the other's work
        // through its own page cache.
        ca.execute("INSERT INTO t(v) VALUES (?)", [round]).unwrap();
        assert_eq!(dump(&cb).unwrap(), dump(&ca).unwrap(), "round {round}");
        cb.execute("UPDATE t SET v = v + 1", []).unwrap();
        assert_eq!(dump(&cb2).unwrap(), dump(&cb).unwrap(), "round {round}");
        assert_eq!(dump(&ca).unwrap(), dump(&cb).unwrap(), "round {round}");
    }
}

#[test]
fn gc_protects_wal_readers() {
    let store = mem();
    let w = Machine::new(store.clone(), |c| {
        c.checkpoint_log_entries = 8;
        c.gc_every_checkpoints = 0;
    });
    let wc = w.open("g");
    wal(&wc);
    wc.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t(v) SELECT printf('%0500d', x) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<2000) SELECT x FROM c);").unwrap();
    for r in 0..30 {
        wc.execute_batch(&format!("UPDATE t SET v = 'old{r}' || v WHERE id % 5 = {};", r % 5)).unwrap(); // history: garbage
    }
    let reader = Machine::new(store.clone(), |c| c.mem_cache_bytes = 0);
    let rc = reader.open("g");
    rc.execute_batch("PRAGMA cache_size = 1; BEGIN").unwrap();
    let snapshot = dump(&rc).unwrap();
    for r in 0..40 {
        wc.execute_batch(&format!("UPDATE t SET v = '{r}' || v WHERE id % 4 = {};", r % 4)).unwrap();
    }
    // Same machine as the writer, too.
    let local = w.open("g");
    local.execute_batch("PRAGMA cache_size = 1; BEGIN").unwrap();
    let local_snap = dump(&local).unwrap();
    for r in 0..20 {
        wc.execute_batch(&format!("UPDATE t SET v = 'x{r}' || v WHERE id % 3 = 0;")).unwrap();
    }
    wc.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    w.vfs.database("g").unwrap().heartbeat();
    let r: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("gc with WAL readers pinned: {r}");
    assert!(!r.starts_with("deleted=0 "), "{r}");
    assert_eq!(dump(&rc).unwrap(), snapshot);
    assert_eq!(dump(&local).unwrap(), local_snap);
    rc.execute_batch("COMMIT").unwrap();
    local.execute_batch("COMMIT").unwrap();
    assert_eq!(dump(&rc).unwrap(), dump(&wc).unwrap());
}

#[test]
fn conflicting_writers_in_wal_mode() {
    let store = mem();
    let a = Machine::new(store.clone(), |_| {});
    let b = Machine::new(store.clone(), |_| {});
    let ca = a.open("w");
    wal(&ca);
    ca.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t(v) VALUES (0);").unwrap();
    let cb = b.open("w");
    assert_eq!(dump(&cb).unwrap(), dump(&ca).unwrap());
    // Both start from the same version; the second to commit loses cleanly.
    ca.execute_batch("BEGIN; UPDATE t SET v = v + 1;").unwrap();
    cb.execute_batch("BEGIN; UPDATE t SET v = v + 10;").unwrap();
    ca.execute_batch("COMMIT").unwrap();
    let e = cb.execute_batch("COMMIT").unwrap_err();
    eprintln!("losing writer: {e}");
    let _ = cb.execute_batch("ROLLBACK");
    // Retrying works and nothing was lost.
    cb.execute("UPDATE t SET v = v + 10", []).unwrap();
    let v: i64 = ca.query_row("SELECT v FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(v, 11);
}

#[test]
fn readers_racing_commits_never_mix_versions() {
    // Readers that start while a commit is being finished take a read slot
    // that uses the log. A pause right after that slot is granted widens
    // the window in which the backfill mark could move under them.
    let store = mem();
    let m = Arc::new(Machine::new(store.clone(), |c| c.wal_test_pause = Duration::from_millis(3)));
    let c = m.open("race");
    wal(&c);
    c.execute_batch(
        "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INT, pad BLOB);
         INSERT INTO acct(bal, pad) SELECT 100, zeroblob(400) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<200) SELECT x FROM c);",
    )
    .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(AtomicU64::new(0));
    let mut hs = vec![];
    for _ in 0..6 {
        let (m, stop, seen) = (m.clone(), stop.clone(), seen.clone());
        hs.push(std::thread::spawn(move || {
            let r = m.open("race");
            let mut last = 0i64;
            while !stop.load(Ordering::Relaxed) {
                let (t, n): (i64, i64) = r.query_row("SELECT sum(bal), count(*) FROM acct", [], |x| Ok((x.get(0)?, x.get(1)?))).unwrap();
                assert_eq!((t, n), (20000, 200), "inconsistent snapshot");
                // Versions a reader sees never go backwards.
                let v: i64 = r.query_row("SELECT bal FROM acct WHERE id = 1", [], |x| x.get(0)).unwrap();
                assert!(v >= last, "went back from {last} to {v}");
                last = v;
                seen.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    {
        // SQLite's own checkpoints, as often as possible.
        let (m, stop) = (m.clone(), stop.clone());
        hs.push(std::thread::spawn(move || {
            let k = m.open("race");
            while !stop.load(Ordering::Relaxed) {
                let _ = k.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()));
            }
        }));
    }
    for i in 0..400 {
        let other = 2 + i % 199;
        c.execute_batch(&format!("BEGIN; UPDATE acct SET bal = bal + 1 WHERE id = 1; UPDATE acct SET bal = bal - 1 WHERE id = {other}; COMMIT;")).unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    eprintln!("reads checked: {}", seen.load(Ordering::Relaxed));
    let ic: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ic, "ok");
}
