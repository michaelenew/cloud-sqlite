//! Log merging: after many small commits, garbage collection gathers the
//! scattered live pages into a few large sorted objects.
mod common;
use common::*;
use std::sync::atomic::Ordering::Relaxed;

#[test]
fn small_commits_are_merged_into_large_objects() {
    let store = mem();
    let w = Machine::new(store.clone(), |c| {
        c.checkpoint_log_entries = 16;
        c.gc_every_checkpoints = 0;
    });
    let c = w.open("m");
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);
         INSERT INTO t(v) SELECT randomblob(600) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<3000) SELECT x FROM c);",
    )
    .unwrap();
    // Many small transactions, each touching a few scattered rows.
    for i in 0..400u64 {
        let a = 1 + (i * 7919) % 3000;
        let b = 1 + (i * 104_729) % 3000;
        c.execute_batch(&format!("UPDATE t SET v = randomblob(600) WHERE id IN ({a}, {b})")).unwrap();
    }
    c.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    let db = w.vfs.database("m").unwrap();
    let before_objs = db.referenced_objects().unwrap();
    let want = dump(&c).unwrap();

    let scan = |label: &str| -> u64 {
        let m = Machine::new(store.clone(), |c| {
            c.mem_cache_bytes = 1 << 20;
            c.warm_on_open = false;
        });
        let x = m.open("m");
        let n: i64 = x.query_row("SELECT sum(length(v)) FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 3000 * 600);
        let gets = m.vfs.database("m").unwrap().store.stats.gets.load(Relaxed);
        eprintln!("{label}: cold full scan used {gets} requests");
        gets
    };
    let before_gets = scan("before merging");

    let r: String = c.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("gc: {r}");
    assert!(!r.contains("merged_objects=0 "), "{r}");
    let after_objs = db.referenced_objects().unwrap();
    eprintln!("objects holding the checkpoint's pages: {before_objs} -> {after_objs}");
    assert!(after_objs * 4 < before_objs, "{before_objs} -> {after_objs}");

    // Same content everywhere, and the writer carries on normally.
    assert_eq!(dump(&c).unwrap(), want);
    assert_eq!(dump(&Machine::new(store.clone(), |_| {}).open("m")).unwrap(), want);
    let after_gets = scan("after merging");
    assert!(after_gets * 2 < before_gets, "{before_gets} -> {after_gets}");
    c.execute_batch("UPDATE t SET v = zeroblob(600) WHERE id = 5; PRAGMA cloudsqlite_checkpoint;").unwrap();
    let want2 = dump(&c).unwrap();
    // A second collection removes the now-unreferenced small objects.
    let n0 = store.keys().len();
    let r2: String = c.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
    eprintln!("second gc: {r2}; objects in bucket {n0} -> {}", store.keys().len());
    assert_eq!(dump(&Machine::new(store.clone(), |_| {}).open("m")).unwrap(), want2);
    let mut kinds = std::collections::BTreeMap::new();
    for k in store.keys() {
        *kinds.entry(k.split('/').nth(1).unwrap_or("").to_string()).or_insert(0) += 1;
    }
    eprintln!("left: {kinds:?}");
    assert!(store.keys().len() < 20, "the merged-away small objects should be gone: {kinds:?}");
}
