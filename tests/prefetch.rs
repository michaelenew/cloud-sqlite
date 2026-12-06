//! How much a cold read fetches, and how long it takes, with simulated
//! object-store latency. Prints a table and checks the bounds the read-ahead
//! design promises.
//!
//!     cargo test --release --test prefetch -- --nocapture
//!
//! PREFETCH_ROWS (default 60000) and PREFETCH_LATENCY_MS (default 20).

mod common;
use cloudsqlite::store::{Faults, MemStore};
use common::*;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

fn env(n: &str, d: u64) -> u64 {
    std::env::var(n).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

/// Rows 1..=n, in key order or scattered. Scattered insertion makes SQLite
/// split pages all over the tree and append new pages at the end of the
/// file, so leaf pages are no longer in tree order: the state of any table
/// that has lived through updates.
fn build(store: Arc<MemStore>, n: u64) {
    let m = Machine::new(store, |c| c.warm_on_open = false);
    let c = m.open("p");
    let rows = format!("(WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<{n}) SELECT x FROM c)");
    c.execute_batch(&format!(
        "CREATE TABLE ordered(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, pad TEXT);
         CREATE TABLE scattered(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, pad TEXT);
         CREATE TABLE other(id INTEGER PRIMARY KEY, a INTEGER, pad TEXT);
         INSERT INTO ordered SELECT x, x % 97, 'b' || x, hex(randomblob(75)) FROM {rows};
         INSERT INTO scattered SELECT x, x % 97, 'b' || x, hex(randomblob(75)) FROM {rows} ORDER BY (x * 2654435761) % 4294967296;
         INSERT INTO other SELECT x, x % 13, hex(randomblob(75)) FROM {rows} WHERE x % 4 = 0;
         CREATE INDEX scattered_b ON scattered(b);
         UPDATE scattered SET b = b || 'x' WHERE id % 3 = 0;
         PRAGMA cloudsqlite_checkpoint;"
    ))
    .unwrap();
}

struct Cost {
    ms: f64,
    gets: u64,
    mib: f64,
    /// Read-ahead streams started by a query hint / by tree-order detection.
    hinted: u64,
    detected: u64,
}

/// Run `f` on a fresh machine (nothing cached) and report what it cost.
/// Whole pages only: this measures read-ahead and layout, not projection.
fn cold<T>(store: &Arc<MemStore>, f: impl FnOnce(&rusqlite::Connection) -> T) -> (T, Cost) {
    cold_with(store, false, f)
}

/// `cold`, with projected pages on or off.
fn cold_with<T>(store: &Arc<MemStore>, project: bool, f: impl FnOnce(&rusqlite::Connection) -> T) -> (T, Cost) {
    let m = Machine::new(store.clone(), |c| {
        c.refresh_interval = Duration::from_secs(60);
        c.project_columns = project;
    });
    let c = m.open("p");
    // Opening reads the schema and warms the upper tree levels: not counted.
    c.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get::<_, i64>(0)).unwrap();
    let db = m.vfs.database("p").unwrap();
    let (g0, b0) = (db.store.stats.gets.load(Relaxed), db.store.stats.get_bytes.load(Relaxed));
    let t = Instant::now();
    let v = f(&c);
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let cost = Cost {
        ms,
        gets: db.store.stats.gets.load(Relaxed) - g0,
        mib: (db.store.stats.get_bytes.load(Relaxed) - b0) as f64 / 1048576.0,
        hinted: db.stats.hinted_streams.load(Relaxed),
        detected: db.stats.detected_streams.load(Relaxed),
    };
    (v, cost)
}

fn table_pages(c: &rusqlite::Connection, t: &str) -> i64 {
    c.query_row("SELECT count(*) FROM dbstat WHERE name = ?1", [t], |r| r.get(0)).unwrap_or(-1)
}

#[test]
fn cold_scan_costs() {
    let n = env("PREFETCH_ROWS", 60_000);
    let lat = env("PREFETCH_LATENCY_MS", 20);
    let store = mem();
    build(store.clone(), n);
    let (pages, _) = cold(&store, |c| (table_pages(c, "ordered"), table_pages(c, "scattered")));
    store.set_faults(Faults { latency: Duration::from_millis(lat), ..Default::default() });
    eprintln!("{n} rows per table; table pages {pages:?}; {lat} ms per request\n");
    eprintln!("{:<36} {:>9} {:>9} {:>7} {:>7} {:>8}", "", "time", "requests", "MiB", "hinted", "detected");
    let show = |name: &str, c: &Cost| eprintln!("{name:<36} {:>7.0}ms {:>9} {:>7.1} {:>7} {:>8}", c.ms, c.gets, c.mib, c.hinted, c.detected);

    let sum = |t: &str| format!("SELECT sum(a) FROM {t}");
    let expect: i64 = (1..=n as i64).map(|x| x % 97).sum();
    let (v, ordered) = cold(&store, |c| c.query_row(&sum("ordered"), [], |r| r.get::<_, i64>(0)).unwrap());
    assert_eq!(v, expect);
    show("full scan, pages in tree order", &ordered);
    let (v, scattered) = cold(&store, |c| c.query_row(&sum("scattered"), [], |r| r.get::<_, i64>(0)).unwrap());
    assert_eq!(v, expect);
    show("full scan, pages scattered", &scattered);
    let (_, two) = cold(&store, |c| {
        c.query_row("SELECT (SELECT sum(a) FROM other) + (SELECT sum(a) FROM scattered)", [], |r| r.get::<_, i64>(0)).unwrap()
    });
    show("two tables, one after the other", &two);
    let (v, range) = cold(&store, |c| c.query_row(&format!("SELECT sum(a) FROM scattered WHERE id > {}", n / 4), [], |r| r.get::<_, i64>(0)).unwrap());
    assert_eq!(v, (n as i64 / 4 + 1..=n as i64).map(|x| x % 97).sum::<i64>());
    show("range scan from a key, scattered", &range);
    let (v, desc) = cold(&store, |c| {
        let mut s = c.prepare("SELECT a FROM scattered ORDER BY id DESC").unwrap();
        s.query_map([], |r| r.get::<_, i64>(0)).unwrap().map(|r| r.unwrap()).sum::<i64>()
    });
    assert_eq!(v, expect);
    show("reverse scan, scattered", &desc);
    let (v, idx) = cold(&store, |c| c.query_row("SELECT count(*) FROM scattered WHERE b > 'b5'", [], |r| r.get::<_, i64>(0)).unwrap());
    assert!(v > 0);
    show("index range scan", &idx);
    let (_, lookups) = cold(&store, |c| {
        let mut s = c.prepare("SELECT b FROM scattered WHERE id = ?1").unwrap();
        for i in 0..20u64 {
            let _: String = s.query_row([(1 + (i * 7919) % n) as i64], |r| r.get(0)).unwrap();
        }
    });
    show("20 point lookups", &lookups);
    let (_, limited) = cold(&store, |c| c.query_row("SELECT max(a) FROM (SELECT a FROM scattered LIMIT 50)", [], |r| r.get::<_, i64>(0)).unwrap());
    show("scan stopped after 50 rows", &limited);
    eprintln!();

    // The writer's cleanup pass lays scattered trees out in tree order.
    store.set_faults(Faults::default());
    let gc = {
        let m = Machine::new(store.clone(), |c| c.warm_on_open = false);
        let c = m.open("p");
        let r: String = c.query_row("PRAGMA cloudsqlite_gc", [], |r| r.get(0)).unwrap();
        r
    };
    eprintln!("cleanup pass: {gc}\n");
    store.set_faults(Faults { latency: Duration::from_millis(lat), ..Default::default() });
    let (v, laid) = cold(&store, |c| c.query_row(&sum("scattered"), [], |r| r.get::<_, i64>(0)).unwrap());
    assert_eq!(v, expect);
    show("full scan, after relayout", &laid);
    let (_, laid_range) = cold(&store, |c| c.query_row(&format!("SELECT sum(a) FROM scattered WHERE id > {}", n / 4), [], |r| r.get::<_, i64>(0)).unwrap());
    show("range scan from a key, after relayout", &laid_range);
    let (_, laid_two) = cold(&store, |c| {
        c.query_row("SELECT (SELECT sum(a) FROM other) + (SELECT sum(a) FROM scattered)", [], |r| r.get::<_, i64>(0)).unwrap()
    });
    show("two tables, after relayout", &laid_two);
    // With projected pages (the default): the leaves of `scattered` are now
    // in column groups, and these scans read one column of four.
    let (v, proj) = cold_with(&store, true, |c| c.query_row(&sum("scattered"), [], |r| r.get::<_, i64>(0)).unwrap());
    assert_eq!(v, expect);
    show("full scan, projected", &proj);
    let (v, proj_range) = cold_with(&store, true, |c| c.query_row(&format!("SELECT sum(a) FROM scattered WHERE id > {}", n / 4), [], |r| r.get::<_, i64>(0)).unwrap());
    assert_eq!(v, (n as i64 / 4 + 1..=n as i64).map(|x| x % 97).sum::<i64>());
    show("range scan from a key, projected", &proj_range);
    eprintln!();
    // Column `a` is a small part of each row.
    assert!(proj.mib * 4.0 < laid.mib, "projected scan should fetch far less: {:.1} -> {:.1} MiB", laid.mib, proj.mib);
    assert!(proj_range.mib * 4.0 < laid_range.mib, "projected range scan should fetch far less: {:.1} -> {:.1} MiB", laid_range.mib, proj_range.mib);
    assert!(proj_range.hinted + proj_range.detected >= 1, "projected range scan started no read-ahead");
    assert!(laid.gets * 3 < scattered.gets, "relayout should cut requests: {} -> {}", scattered.gets, laid.gets);
    assert!(laid_range.ms <= range.ms, "a range scan must not get slower after relayout: {:.0} -> {:.0} ms", range.ms, laid_range.ms);

    // A lookup reads one leaf (plus, rarely, an upper page not warmed):
    // about one request each, and no read-ahead stream.
    assert!(lookups.gets <= 20 * 3 / 2, "point lookups: {} requests", lookups.gets);
    assert_eq!(lookups.hinted + lookups.detected, 0, "point lookups must not start read-ahead");
    // Scans of scattered pages must not fall back to one request at a time.
    for (name, c) in [("full", &scattered), ("range", &range), ("reverse", &desc)] {
        assert!(c.hinted + c.detected >= 1, "{name} scan started no read-ahead");
        assert!(c.ms < scattered_serial_ms(lat, pages.1), "{name} scan took {:.0} ms", c.ms);
    }
    let _ = (ordered, two, limited, idx);
}

/// What a scan costs fetching about one page at a time (no read-ahead):
/// used as a ceiling the read-ahead must beat by far.
fn scattered_serial_ms(lat: u64, pages: i64) -> f64 {
    (lat as f64 * pages as f64 / 8.0).max(1.0)
}

/// Read-ahead racing everything it can race: a writer moving money between
/// accounts (the total never changes) while inserting and deleting rows,
/// readers on other machines scanning forward, backward and from a key with
/// a cache far smaller than the table (prefetched pages get evicted before
/// use), store latency, and injected read failures (background fetches
/// fail). A read may fail; it must never see a wrong total.
#[test]
fn read_ahead_never_changes_results() {
    use rand::{Rng, SeedableRng};
    let store = mem();
    const ACCOUNTS: i64 = 4000;
    const TOTAL: i64 = ACCOUNTS * 100;
    {
        let m = Machine::new(store.clone(), |c| c.warm_on_open = false);
        let c = m.open("bank");
        c.execute_batch(&format!(
            "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL, pad TEXT);
             CREATE INDEX acct_bal ON acct(bal);
             INSERT INTO acct SELECT x, 100, hex(randomblob(60)) FROM
               (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<{ACCOUNTS}) SELECT x FROM c)
               ORDER BY (x * 2654435761) % 4294967296;"
        ))
        .unwrap();
    }
    let errors = std::env::var("STRESS_ERRORS").map(|v| v.parse().unwrap()).unwrap_or(0.02);
    let ahead = std::env::var("STRESS_READ_AHEAD").map(|v| v != "0").unwrap_or(true);
    // Connections are opened before faults start: opening under faults is
    // tested elsewhere, and is not what this test is about.
    let relayout = std::env::var("STRESS_RELAYOUT").map(|v| v != "0").unwrap_or(true);
    let writer = Machine::new(store.clone(), |c| {
        c.warm_on_open = false;
        if !relayout {
            c.relayout_min_leaves = 0;
        }
        if std::env::var("STRESS_NO_MERGE").is_ok() {
            c.merge_below_bytes = 0;
            c.relayout_min_leaves = 0;
        }
    });
    let wc = writer.open("bank");
    let readers: Vec<(Machine, rusqlite::Connection)> = (0..4)
        .map(|_| {
            let m = Machine::new(store.clone(), |c| {
                c.mem_cache_bytes = 256 << 10;
                c.fetch_threads = 4;
                c.read_ahead = ahead;
            });
            let c = m.open("bank");
            (m, c)
        })
        .collect();
    store.set_faults(Faults { latency: Duration::from_millis(1), get_error: errors, ..Default::default() });
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let checked = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let failed = Arc::new(std::sync::atomic::AtomicU64::new(0));
    std::thread::scope(|sc| {
        // Writer.
        {
            let stop = stop.clone();
            let c = wc;
            sc.spawn(move || {
                let mut r = rand::rngs::StdRng::seed_from_u64(1);
                let mut next = ACCOUNTS + 1;
                while !stop.load(Relaxed) {
                    let (a, b, x) = (r.random_range(1..next), r.random_range(1..next), r.random_range(1..50));
                    let tx = format!(
                        "BEGIN; UPDATE acct SET bal = bal - {x} WHERE id = {a} AND bal >= {x} AND EXISTS (SELECT 1 FROM acct WHERE id = {b});
                         UPDATE acct SET bal = bal + {x} WHERE id = {b} AND changes() = 1;
                         INSERT INTO acct VALUES ({next}, 0, hex(randomblob(60)));
                         DELETE FROM acct WHERE bal = 0 AND id % 7 = {} ; COMMIT;",
                        r.random_range(0..7)
                    );
                    match c.execute_batch(&tx) {
                        Ok(()) => next += 1,
                        Err(_) => {
                            let _ = c.execute_batch("ROLLBACK");
                        }
                    }
                }
            });
        }
        // Readers.
        for (i, (_m, c)) in readers.into_iter().enumerate() {
            let (stop, checked, failed) = (stop.clone(), checked.clone(), failed.clone());
            sc.spawn(move || {
                let queries = [
                    "SELECT sum(bal) FROM acct",
                    "SELECT sum(bal) FROM (SELECT bal FROM acct ORDER BY id DESC)",
                    "SELECT (SELECT sum(bal) FROM acct WHERE id <= 2000) + (SELECT sum(bal) FROM acct WHERE id > 2000)",
                    "SELECT sum(bal) FROM acct INDEXED BY acct_bal WHERE bal >= 0",
                ];
                let mut k = i;
                while !stop.load(Relaxed) {
                    let q = queries[k % queries.len()];
                    k += 1;
                    match c.query_row(q, [], |r| r.get::<_, i64>(0)) {
                        Ok(v) => {
                            assert_eq!(v, TOTAL, "wrong total from {q}");
                            checked.fetch_add(1, Relaxed);
                        }
                        Err(_) => {
                            failed.fetch_add(1, Relaxed);
                        }
                    }
                }
            });
        }
        std::thread::sleep(Duration::from_secs(env("PREFETCH_STRESS_SECS", 20)));
        stop.store(true, Relaxed);
    });
    let (ok, bad) = (checked.load(Relaxed), failed.load(Relaxed));
    let wdb = writer.vfs.database("bank").unwrap();
    eprintln!(
        "{ok} scans checked, {bad} failed with an error (injected faults); writer: {} commits, {} merges, {} gc runs",
        wdb.stats.commits.load(Relaxed),
        wdb.stats.merges.load(Relaxed),
        wdb.stats.gc_runs.load(Relaxed)
    );
    assert!(ok > 40, "too few scans completed: {ok}");
}

/// After the schema changes, hints follow the new schema (the hook's
/// private connection is reopened), and leaving WAL mode is never blocked.
#[test]
fn hints_follow_schema_changes() {
    let store = mem();
    let m = Machine::new(store.clone(), |_| {});
    let c = m.open("s");
    let fill = |c: &rusqlite::Connection, t: &str| {
        c.execute_batch(&format!(
            "CREATE TABLE {t}(id INTEGER PRIMARY KEY, pad TEXT);
             INSERT INTO {t} SELECT x, hex(randomblob(200)) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<5000) SELECT x FROM c);"
        ))
        .unwrap();
    };
    fill(&c, "a");
    let hinted = |m: &Machine| m.vfs.database("s").unwrap().stats.hinted_streams.load(Relaxed);
    // Each scan on a fresh machine (nothing cached), the schema written by `c`.
    let scan = |t: &str| -> u64 {
        let r = Machine::new(store.clone(), |_| {});
        let rc = r.open("s");
        rc.execute_batch("PRAGMA journal_mode = WAL").unwrap();
        let before = hinted(&r);
        let n: i64 = rc.query_row(&format!("SELECT count(pad) FROM {t}"), [], |r| r.get(0)).unwrap();
        assert_eq!(n, 5000);
        // Leaving WAL mode works: the hook holds nothing open that blocks it.
        let mode: String = rc.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get(0)).unwrap();
        assert_eq!(mode, "delete");
        hinted(&r) - before
    };
    assert_eq!(scan("a"), 1);
    c.execute_batch("DROP TABLE a").unwrap();
    fill(&c, "b");
    assert_eq!(scan("b"), 1, "a scan of a table created after the first plan gets a hint");
    // Same connection across the change: its private connection is reopened.
    let s1: i64 = c.query_row("SELECT count(pad) FROM b", [], |r| r.get(0)).unwrap();
    c.execute_batch("CREATE TABLE z(x); DROP TABLE b;").unwrap();
    fill(&c, "b");
    let s2: i64 = c.query_row("SELECT count(pad) FROM b", [], |r| r.get(0)).unwrap();
    assert_eq!((s1, s2), (5000, 5000));
}

/// A scan on a machine whose cache is full of the table: the pages a
/// stream finds cached when it plans ahead must still be there when SQLite
/// reaches them. (They are the oldest in the cache, so a scan that makes
/// the pages behind it the most recent would evict exactly them, and every
/// one would then cost SQLite a round trip of its own.)
#[test]
fn full_cache_scan_keeps_pages_ahead() {
    let rows = env("FULLCACHE_ROWS", 250_000);
    let store = mem();
    let m = Machine::new(store.clone(), |c| {
        c.mem_cache_bytes = 4 << 20;
        c.write_buffer_bytes = 4 << 20;
        c.gc_every_checkpoints = 0;
    });
    let c = m.open("f");
    c.execute_batch(&format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b REAL, note TEXT);
         INSERT INTO t SELECT x, x % 10, (x * 31) % 10000 / 100.0, 'note ' || x
           FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<{rows}) SELECT x FROM c);"
    ))
    .unwrap();
    // Small commits spread some leaves over many small objects.
    for i in 0..300u64 {
        c.execute("UPDATE t SET a = a + 1 WHERE id = ?1", [((i * 2654435761) % rows + 1) as i64]).unwrap();
    }
    let pages: i64 = c.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
    let db = m.vfs.database("f").unwrap();
    store.set_faults(Faults { latency: Duration::from_millis(20), ..Default::default() });
    let (g0, f0) = (db.store.stats.gets.load(Relaxed), db.stats.page_fetches.load(Relaxed));
    let t = Instant::now();
    c.execute_batch("UPDATE t SET b = b * 1.01 WHERE id % 10 = 0").unwrap();
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    let (gets, waits) = (db.store.stats.gets.load(Relaxed) - g0, db.stats.page_fetches.load(Relaxed) - f0);
    println!("full-cache update over {pages} pages: {ms:.0} ms, {gets} requests, {waits} fetched while SQLite waited");
    assert!(waits <= 10, "{waits} pages fetched one at a time while SQLite waited");
}
