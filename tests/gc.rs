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
    let r: String = c.query_row("PRAGMA cloudsqlite_gc", [], |r| r.get(0)).unwrap();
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
fn open_read_transaction_survives_gc_within_retention() {
    let store = mem();
    let w = setup(&store); // old history: garbage once retention passes
    let wc = w.open("g");
    std::thread::sleep(Duration::from_millis(400));
    wc.execute_batch("UPDATE t SET v = 'pinned' WHERE id = 1").unwrap();
    let pinned_at = std::time::Instant::now();
    let reader = Machine::new(store.clone(), |c| c.mem_cache_bytes = 256 << 10); // tiny cache: must refetch
    let rc = reader.open("g");
    rc.execute_batch("BEGIN").unwrap();
    let snapshot = dump(&rc).unwrap();
    std::thread::sleep(Duration::from_millis(400));
    churn(&wc, 30);
    wc.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    // Retention reaches back just past the reader's version, not further.
    let db = w.vfs.database("g").unwrap();
    let r = db.gc(pinned_at.elapsed() + Duration::from_millis(150)).unwrap();
    eprintln!("gc while reading: {r:?}");
    assert!(r.objects_deleted > 0, "the old history should have been collected");
    // The pinned read transaction still sees its version, from the bucket.
    assert_eq!(dump(&rc).unwrap(), snapshot);
    rc.execute_batch("COMMIT").unwrap();
    assert_eq!(dump(&rc).unwrap(), dump(&wc).unwrap());
}

#[test]
fn idle_reader_catches_up_after_its_log_entries_are_gone() {
    let store = mem();
    let w = setup(&store);
    let wc = w.open("g");
    let reader = Machine::new(store.clone(), |c| {
        c.idle_recheck = Duration::ZERO;
        c.mem_cache_bytes = 256 << 10;
    });
    let rc = reader.open("g");
    dump(&rc).unwrap(); // the reader now sits on an old version
    churn(&wc, 30);
    wc.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    let r: String = wc.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("gc behind an idle reader: {r}");
    assert_eq!(dump(&rc).unwrap(), dump(&wc).unwrap());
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
