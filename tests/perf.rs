//! Cold-read performance with simulated object-store latency.
//! PERF_ROWS=n PERF_LATENCY_MS=m cargo test --release --test perf -- --nocapture

mod common;
use cloudsqlite::store::Faults;
use common::*;
use std::time::{Duration, Instant};

fn env(n: &str, d: u64) -> u64 {
    std::env::var(n).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

#[test]
fn cold_reads_with_latency() {
    let rows = env("PERF_ROWS", 200_000);
    let lat = env("PERF_LATENCY_MS", 20);
    let store = mem();
    let w = Machine::new(store.clone(), |c| c.warm_on_open = false);
    let c = w.open("p");
    c.execute_batch(&format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, name TEXT, payload BLOB);
         INSERT INTO t SELECT v, (v * 7919) % 1000003, printf('%0190d', (v * 7919) % 1000003), randomblob(300) FROM
           (WITH RECURSIVE c(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM c WHERE v<{rows}) SELECT v FROM c);
         CREATE INDEX t_k ON t(k);
         CREATE INDEX t_name ON t(name);
         PRAGMA cloudsqlite_checkpoint;"
    ))
    .unwrap();
    let pages: i64 = c.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
    eprintln!("database: {rows} rows, {pages} pages of 8 KiB ({} MiB); simulated latency {lat} ms per request\n", pages * 8 / 1024);
    store.set_faults(Faults { latency: Duration::from_millis(lat), ..Default::default() });

    // Each lookup goes through the deep name index and then the table.
    // Returns (total time, worst number of requests for one lookup, total requests).
    let lookups = |c: &rusqlite::Connection, db: &cloudsqlite::engine::Database, n: u64| -> (Duration, u64, u64) {
        // Requests for data, not counting the once-a-second check for a newer version.
        let gets = || {
            db.store.stats.gets.load(std::sync::atomic::Ordering::Relaxed) - db.stats.refreshes.load(std::sync::atomic::Ordering::Relaxed)
        };
        let t = Instant::now();
        let (mut worst, mut total) = (0, 0);
        for i in 0..n {
            let id = 1 + (7 + i * 104_729) % rows;
            let k = (id * 7919) % 1_000_003;
            let g = gets();
            let (got, len): (i64, i64) = c
                .query_row("SELECT id, length(payload) FROM t WHERE name = ?1", [format!("{k:0190}")], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap();
            assert_eq!((got as u64, len), (id, 300));
            let g = gets() - g;
            worst = worst.max(g);
            total += g;
        }
        (t.elapsed(), worst, total)
    };
    let n = 40;
    let mut worst_warm = 0;
    for warm in [false, true] {
        let m = Machine::new(store.clone(), |c| {
            c.warm_on_open = false;
            c.mem_cache_bytes = 32 << 20;
            c.refresh_interval = Duration::from_secs(1); // the default: check for new versions at most once a second
        });
        let conn = m.open("p");
        conn.query_row("SELECT count(*) FROM sqlite_schema", [], |r| r.get::<_, i64>(0)).unwrap();
        let db = m.vfs.database("p").unwrap();
        if warm {
            let g0 = db.store.stats.gets.load(std::sync::atomic::Ordering::Relaxed);
            let t = Instant::now();
            let fetched = db.warm(&db.latest()).unwrap();
            let g = db.store.stats.gets.load(std::sync::atomic::Ordering::Relaxed) - g0;
            eprintln!("warm-up: {fetched} interior pages + page map in {:.0} ms using {g} requests (parallel)", t.elapsed().as_secs_f64() * 1000.0);
        }
        let (el, worst, total) = lookups(&conn, &db, n);
        eprintln!(
            "{:<15} {n} cold lookups: {:>5.1} ms each, {:.2} data requests each on average, worst {worst}",
            if warm { "after warm-up:" } else { "no warm-up:" },
            el.as_secs_f64() * 1000.0 / n as f64,
            total as f64 / n as f64
        );
        if warm {
            worst_warm = worst;
        }
    }
    assert!(worst_warm <= 2, "after warm-up a cold lookup should need at most 2 requests (index leaf + table leaf), worst was {worst_warm}");

    let m = Machine::new(store.clone(), |c| c.warm_on_open = false);
    let conn = m.open("p");
    let t = Instant::now();
    let total: i64 = conn.query_row("SELECT sum(length(payload)) FROM t", [], |r| r.get(0)).unwrap();
    let el = t.elapsed().as_secs_f64();
    assert_eq!(total as u64, rows * 300);
    let db = m.vfs.database("p").unwrap();
    eprintln!(
        "cold full scan: {:.1} s, {:.1} MiB/s, {} requests, {} pages prefetched",
        el,
        pages as f64 * 8.0 / 1024.0 / el,
        db.store.stats.gets.load(std::sync::atomic::Ordering::Relaxed),
        db.stats.prefetched_pages.load(std::sync::atomic::Ordering::Relaxed)
    );
}
