//! Many machines on one bucket: readers stay consistent, writers never
//! lose each other's updates.

mod common;
use cloudsqlite::IOERR_CONFLICT;
use cloudsqlite::store::Faults;
use common::*;
use rand::Rng;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::Duration;

fn version(c: &rusqlite::Connection) -> u64 {
    c.query_row("PRAGMA cloudsqlite_version", [], |r| r.get::<_, String>(0)).unwrap().parse().unwrap()
}

#[test]
fn readers_always_see_a_consistent_total() {
    let store = mem();
    store.set_faults(Faults { latency: Duration::from_micros(300), ..Default::default() });
    let w = Machine::new(store.clone(), |c| c.checkpoint_log_entries = 10);
    let wc = w.open("bank");
    wc.execute_batch("CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL);").unwrap();
    wc.execute_batch(&format!(
        "INSERT INTO acct(bal) SELECT 1000 FROM (WITH RECURSIVE c(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM c WHERE v<200) SELECT v FROM c);"
    ))
    .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));
    let mut handles = vec![];
    // Readers on other machines, and one more connection on the writer's machine.
    for i in 0..5 {
        let store = store.clone();
        let stop = stop.clone();
        let reads = reads.clone();
        let w_vfs = w.vfs_name.clone();
        handles.push(std::thread::spawn(move || {
            let m = Machine::new(store, |c| c.mem_cache_bytes = 1 << 20);
            let name = if i == 0 { w_vfs } else { m.vfs_name.clone() };
            let c = rusqlite::Connection::open_with_flags_and_vfs(
                "bank",
                rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
                name.as_str(),
            )
            .unwrap();
            c.busy_timeout(Duration::from_secs(10)).unwrap();
            let mut last = 0;
            while !stop.load(SeqCst) {
                c.execute_batch("BEGIN").unwrap();
                let (sum, n): (i64, i64) = c.query_row("SELECT sum(bal), count(*) FROM acct", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
                let v = version(&c);
                // Same answer twice inside one transaction, whatever the writer does.
                std::thread::sleep(Duration::from_millis(2));
                let sum2: i64 = c.query_row("SELECT sum(bal) FROM acct", [], |r| r.get(0)).unwrap();
                c.execute_batch("COMMIT").unwrap();
                assert_eq!((sum, n, sum2), (200_000, 200, 200_000), "reader {i} saw an inconsistent total at version {v}");
                assert!(v >= last, "reader {i}: version went backwards {last} -> {v}");
                last = v;
                reads.fetch_add(1, SeqCst);
            }
            last
        }));
    }
    let mut rng = rand::rng();
    for _ in 0..300 {
        let (a, b, x) = (rng.random_range(1..=200), rng.random_range(1..=200), rng.random_range(1..50));
        wc.execute_batch(&format!("BEGIN; UPDATE acct SET bal=bal-{x} WHERE id={a}; UPDATE acct SET bal=bal+{x} WHERE id={b}; COMMIT;")).unwrap();
    }
    stop.store(true, SeqCst);
    for h in handles {
        h.join().unwrap();
    }
    let total = reads.load(SeqCst);
    eprintln!("{total} consistent read transactions across 5 readers during 300 commits");
    assert!(total > 50);
    assert_eq!(version(&wc), 302);
}

#[test]
fn competing_writers_lose_no_updates() {
    let store = mem();
    store.set_faults(Faults { latency: Duration::from_micros(500), ..Default::default() });
    let setup = Machine::new(store.clone(), |_| {});
    setup.open("ctr").execute_batch("CREATE TABLE c(n INTEGER); INSERT INTO c VALUES(0); CREATE TABLE log(who, i);").unwrap();
    let conflicts = Arc::new(AtomicU64::new(0));
    let per = 60;
    let mut hs = vec![];
    for who in 0..4 {
        let store = store.clone();
        let conflicts = conflicts.clone();
        hs.push(std::thread::spawn(move || {
            let m = Machine::new(store, |_| {});
            let c = m.open("ctr");
            let mut done = 0;
            while done < per {
                let r = c.execute_batch(&format!("BEGIN IMMEDIATE; UPDATE c SET n = n + 1; INSERT INTO log VALUES({who}, {done}); COMMIT;"));
                match r {
                    Ok(()) => done += 1,
                    Err(rusqlite::Error::SqliteFailure(e, _)) if e.extended_code == IOERR_CONFLICT => {
                        conflicts.fetch_add(1, SeqCst);
                        let _ = c.execute_batch("ROLLBACK");
                    }
                    Err(e) => panic!("writer {who}: {e}"),
                }
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    let check = Machine::new(store, |_| {});
    let c = check.open("ctr");
    let n: i64 = c.query_row("SELECT n FROM c", [], |r| r.get(0)).unwrap();
    let rows: i64 = c.query_row("SELECT count(*) FROM log", [], |r| r.get(0)).unwrap();
    let distinct: i64 = c.query_row("SELECT count(DISTINCT who||'-'||i) FROM log", [], |r| r.get(0)).unwrap();
    eprintln!("4 writers x {per} commits: n={n}, conflicts retried={}", conflicts.load(SeqCst));
    assert_eq!((n, rows, distinct), (4 * per, 4 * per, 4 * per));
    assert!(conflicts.load(SeqCst) > 0, "expected the writers to actually collide");
}

#[test]
fn long_read_transaction_keeps_its_version() {
    let store = mem();
    let w = Machine::new(store.clone(), |c| c.checkpoint_log_entries = 3);
    let wc = w.open("pin");
    wc.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES(1);").unwrap();
    let r = Machine::new(store, |_| {});
    let rc = r.open("pin");
    rc.execute_batch("BEGIN").unwrap();
    let a: i64 = rc.query_row("SELECT sum(x) FROM t", [], |r| r.get(0)).unwrap();
    for i in 0..20 {
        wc.execute("INSERT INTO t VALUES(?1)", [i + 10]).unwrap();
        wc.execute_batch("DELETE FROM t WHERE x % 3 = 0").unwrap();
    }
    let b: i64 = rc.query_row("SELECT sum(x) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(a, b);
    rc.execute_batch("COMMIT").unwrap();
    let now: i64 = rc.query_row("SELECT sum(x) FROM t", [], |r| r.get(0)).unwrap();
    let wnow: i64 = wc.query_row("SELECT sum(x) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(now, wnow);
    assert_ne!(now, a);
}
