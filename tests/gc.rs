//! Garbage collection: deletes what nothing can reach, never what a
//! retained version can.
mod common;
use common::*;
use std::time::Duration;

fn bytes(store: &cloudsqlite::store::MemStore) -> (usize, u64) {
    (store.keys().len(), store.total_bytes() as u64)
}

fn churn(c: &rusqlite::Connection, rounds: usize) {
    for r in 0..rounds {
        c.execute_batch(&format!(
            "UPDATE t SET v = printf('%0500d', {r}) || id WHERE id % 3 = {m};
             INSERT INTO t(v) VALUES (printf('%0800d', {r}));",
            m = r % 3
        ))
        .unwrap();
    }
}

fn setup(store: &std::sync::Arc<cloudsqlite::store::MemStore>) -> Machine {
    let w = Machine::new(store.clone(), |c| {
        c.checkpoint_log_entries = 8;
        c.gc_every_checkpoints = 0;
    });
    let c = w.open("g");
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
         INSERT INTO t(v) SELECT printf('%0500d', x) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<2000) SELECT x FROM c);",
    )
    .unwrap();
    churn(&c, 40);
    w
}

#[test]
fn gc_frees_space_and_changes_nothing_visible() {
    let store = mem();
    let w = setup(&store);
    let c = w.open("g");
    let before = dump(&c).unwrap();
    let (n0, b0) = bytes(&store);
    // Retention 1 hour: everything here is recent, nothing may go.
    let r: String = c.query_row("PRAGMA cloudsqlite_gc = 3600", [], |r| r.get(0)).unwrap();
    eprintln!("gc with 1h retention: {r}");
    assert!(r.starts_with("deleted=0 "), "{r}");
    // Retention 0: only what the newest version needs survives.
    let r: String = c.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    let (n1, b1) = bytes(&store);
    eprintln!("gc with 0 retention: {r}\n  objects {n0} -> {n1}, bytes {} KiB -> {} KiB", b0 / 1024, b1 / 1024);
    assert!(b1 * 2 < b0, "expected most of the bytes to be garbage");
    // The writer still works and still sees the same data.
    assert_eq!(dump(&c).unwrap(), before);
    churn(&c, 5);
    let after = dump(&c).unwrap();
    // A brand-new machine sees exactly the same thing.
    let fresh = Machine::new(store.clone(), |_| {});
    assert_eq!(dump(&fresh.open("g")).unwrap(), after);
    // And GC again is idempotent on what is left.
    c.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get::<_, String>(0)).unwrap();
    assert_eq!(dump(&Machine::new(store.clone(), |_| {}).open("g")).unwrap(), after);
}

#[test]
fn pinned_reader_is_protected_by_its_tracker_record() {
    // No retention window at all: only the reader's own record keeps its
    // version alive.
    let store = mem();
    let w = setup(&store); // old history: garbage
    let wc = w.open("g");
    let reader = Machine::new(store.clone(), |c| c.mem_cache_bytes = 0); // no cache: every read goes to the bucket
    let rc = reader.open("g");
    rc.execute_batch("BEGIN").unwrap();
    let snapshot = dump(&rc).unwrap();
    churn(&wc, 30);
    wc.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    let r: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("gc while a reader is pinned: {r}");
    assert!(r.contains("live_readers=2"), "{r}");
    assert!(!r.starts_with("deleted=0 "), "the history before the reader's version should go: {r}");
    // The pinned read transaction still sees its version, from the bucket.
    assert_eq!(dump(&rc).unwrap(), snapshot);
    rc.execute_batch("COMMIT").unwrap();
    assert_eq!(dump(&rc).unwrap(), dump(&wc).unwrap());
    // Once it has moved on, its old version can go too.
    reader.vfs.database("g").unwrap().heartbeat();
    let r2: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("gc after the reader moved on: {r2}");
    assert!(!r2.starts_with("deleted=0 "), "{r2}");
    assert_eq!(dump(&rc).unwrap(), dump(&wc).unwrap());
}

#[test]
fn live_reader_keeps_protecting_by_heartbeat() {
    let store = mem();
    let w = Machine::new(store.clone(), |c| {
        c.checkpoint_log_entries = 8;
        c.gc_every_checkpoints = 0;
        c.reader_lease = Duration::from_millis(400);
    });
    let wc = w.open("g");
    wc.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t(v) VALUES ('a')").unwrap();
    churn_small(&wc, 20);
    let reader = Machine::new(store.clone(), |c| {
        c.mem_cache_bytes = 0;
        c.tracker_interval = Duration::from_millis(50);
    });
    let rc = reader.open("g");
    rc.execute_batch("BEGIN").unwrap();
    let snapshot = dump(&rc).unwrap();
    churn_small(&wc, 20);
    wc.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    std::thread::sleep(Duration::from_millis(1000)); // well past the lease: only heartbeats keep it live
    let r: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("gc with a heartbeating reader: {r}");
    assert!(r.contains("live_readers=2"), "{r}");
    assert_eq!(dump(&rc).unwrap(), snapshot);
    rc.execute_batch("COMMIT").unwrap();
}

#[test]
fn expired_reader_stops_protecting_and_recovers_when_idle() {
    let store = mem();
    let w = Machine::new(store.clone(), |c| {
        c.checkpoint_log_entries = 8;
        c.gc_every_checkpoints = 0;
        c.reader_lease = Duration::from_millis(200);
    });
    let wc = w.open("g");
    wc.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t(v) VALUES ('a')").unwrap();
    churn_small(&wc, 20);
    // A reader that stops reporting (as if it lost its connection).
    let reader = Machine::new(store.clone(), |c| {
        c.mem_cache_bytes = 0;
        c.tracker_interval = Duration::from_secs(3600);
        c.idle_recheck = Duration::ZERO;
    });
    let rc = reader.open("g");
    rc.execute_batch("PRAGMA cache_size = 1; BEGIN").unwrap();
    let snapshot = dump(&rc).unwrap();
    churn_small(&wc, 30);
    wc.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let r: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("gc past the reader's lease: {r}");
    assert!(r.contains("expired_readers=1"), "{r}");
    // Its old transaction may have lost pages. It must then fail cleanly
    // with an I/O error, never return wrong data.
    match dump(&rc) {
        Ok(d) => assert_eq!(d, snapshot),
        Err(e) => eprintln!("expired reader's old transaction: {e}"),
    }
    let _ = rc.execute_batch("ROLLBACK");
    // A new transaction reads the current version normally.
    assert_eq!(dump(&rc).unwrap(), dump(&wc).unwrap());
}

#[test]
fn machine_starting_up_pauses_gc() {
    let store = mem();
    let w = setup(&store);
    let wc = w.open("g");
    // Plant a "starting" record, as a machine writes before it has loaded anything.
    use cloudsqlite::store::Store;
    store.put("g/readers/00000000000000ff", cloudsqlite::tracker::Record::STARTING.encode().into_bytes(), cloudsqlite::store::PutMode::Overwrite).unwrap();
    let r: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    assert!(r.starts_with("deleted=0 ") && r.contains("skipped=true"), "{r}");
    store.delete("g/readers/00000000000000ff").unwrap();
    let r: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    assert!(!r.starts_with("deleted=0 "), "{r}");
}

fn churn_small(c: &rusqlite::Connection, rounds: usize) {
    for r in 0..rounds {
        c.execute_batch(&format!("UPDATE t SET v = '{r}' || v; INSERT INTO t(v) VALUES (printf('%0900d', {r}));")).unwrap();
    }
}

#[test]
fn automatic_gc_runs_in_the_background() {
    let store = mem();
    let w = Machine::new(store.clone(), |c| {
        c.checkpoint_log_entries = 4;
        c.gc_every_checkpoints = 2;
        c.gc_retention = Duration::ZERO;
    });
    let c = w.open("g");
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)").unwrap();
    churn(&c, 60);
    std::thread::sleep(Duration::from_millis(300));
    let db = w.vfs.database("g").unwrap();
    let runs = db.stats.gc_runs.load(std::sync::atomic::Ordering::Relaxed);
    eprintln!("automatic gc runs: {runs}");
    assert!(runs > 0);
    let want = dump(&c).unwrap();
    assert_eq!(dump(&Machine::new(store.clone(), |_| {}).open("g")).unwrap(), want);
}

#[test]
fn active_reader_follows_checkpoints_through_gc() {
    // A reader that keeps up version by version must move onto each new
    // checkpoint; otherwise GC deletes the manifest it still relies on.
    let store = mem();
    let w = setup(&store);
    let wc = w.open("g");
    // A big table nobody changes: its pages are found only through the
    // checkpoint's manifest, never through recent log entries.
    wc.execute_batch("CREATE TABLE cold(id INTEGER PRIMARY KEY, x BLOB); INSERT INTO cold(x) SELECT randomblob(700) FROM (WITH RECURSIVE c(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM c WHERE v<4000) SELECT v FROM c); PRAGMA cloudsqlite_checkpoint;").unwrap();
    churn(&wc, 1); // its log entry names the checkpoint that holds `cold`
    let reader = Machine::new(store.clone(), |c| {
        c.mem_cache_bytes = 0; // nothing stays cached: every read goes to the bucket
        c.warm_on_open = false;
    });
    let rc = reader.open("g");
    for round in 0..12 {
        churn(&wc, 3);
        assert_eq!(dump(&rc).unwrap(), dump(&wc).unwrap(), "round {round}");
        if round % 3 == 2 {
            wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get::<_, String>(0)).unwrap();
        }
    }
}
