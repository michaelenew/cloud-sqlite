//! Resource limits: a database far larger than the memory budget can be
//! written, scanned, sorted and rewritten while the process's peak memory
//! stays small. The bucket is a local directory, so it is not counted.
//!
//! Measured as peak resident memory (VmHWM), reset before each phase via
//! /proc/self/clear_refs. Includes SQLite's own allocations.
//!
//! LIMITS_ROWS=n cargo test --release --test limits -- --nocapture

mod common;
use cloudsqlite::store::{Counting, FsStore, Store};
use common::*;
use std::sync::Arc;
use std::time::Instant;

fn status(field: &str) -> u64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    s.lines().find(|l| l.starts_with(field)).and_then(|l| l.split_whitespace().nth(1)).unwrap().parse::<u64>().unwrap() * 1024
}

unsafe extern "C" {
    fn malloc_trim(pad: usize) -> i32;
}

/// Run `f`; return (result, peak RSS growth during it in MiB, seconds).
fn phase<T>(name: &str, f: impl FnOnce() -> T) -> (T, f64) {
    // Hand freed memory back to the OS first, so reuse of it cannot hide growth.
    unsafe { malloc_trim(0) };
    std::fs::write("/proc/self/clear_refs", "5").expect("reset peak RSS");
    let base = status("VmRSS:");
    let t = Instant::now();
    let r = f();
    let peak = status("VmHWM:");
    let grew = (peak.saturating_sub(base)) as f64 / (1 << 20) as f64;
    eprintln!(
        "{name:<44} {:>6.1}s  peak growth {grew:>5.1} MiB  (process peak {:>5.1} MiB)",
        t.elapsed().as_secs_f64(),
        peak as f64 / (1 << 20) as f64
    );
    (r, grew)
}

#[test]
fn database_far_larger_than_memory() {
    let rows: i64 = std::env::var("LIMITS_ROWS").ok().and_then(|v| v.parse().ok()).unwrap_or(100_000);
    let dir = std::env::temp_dir().join(format!("cloudsqlite-limits-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let fs: Arc<dyn Store> = FsStore::new(&dir).unwrap();
    let counted = Arc::new(Counting::new(fs));
    let budget = |c: &mut cloudsqlite::Config| {
        c.mem_cache_bytes = 2 << 20;
        c.write_buffer_bytes = 4 << 20;
        c.segment_bytes = 4 << 20;
        c.scratch_mem_bytes = 2 << 20;
        c.read_ahead_bytes = 256 << 10;
        c.upload_threads = 4;
    };
    let pragmas = "PRAGMA cache_size=-2000;"; // SQLite's own cache: 2 MB
    let budget_mib = 2.0 + 4.0 + 2.0 + 2.0;

    let w = Machine::new(counted.clone(), budget);
    let c = w.open("big");
    c.execute_batch(pragmas).unwrap();
    if std::env::var("LIMITS_WAL").is_ok_and(|v| v == "1") {
        let m: String = c.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0)).unwrap();
        eprintln!("journal mode: {m}");
    }
    c.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, b BLOB)").unwrap();

    let (_, m1) = phase(&format!("1. insert {rows} rows x 2 KB, one transaction"), || {
        c.execute_batch(&format!(
            "INSERT INTO t SELECT v, (v * 7919) % 1000003, randomblob(2000) FROM \
             (WITH RECURSIVE c(v) AS (SELECT 1 UNION ALL SELECT v+1 FROM c WHERE v<{rows}) SELECT v FROM c)"
        ))
        .unwrap();
    });
    let bytes: u64 = std::fs::read_dir(&dir).ok().map(|_| dir_size(&dir)).unwrap_or(0);
    let db_mib = bytes as f64 / (1 << 20) as f64;
    eprintln!("   database in bucket: {db_mib:.0} MiB; memory budgets total {budget_mib:.0} MiB");

    let (_, m2) = phase("2. build an index (sorts every row)", || {
        c.execute_batch("CREATE INDEX t_k ON t(k)").unwrap();
    });

    // A different machine with cold caches does the reads.
    let r = Machine::new(counted.clone(), budget);
    let rc = r.open("big");
    rc.execute_batch(pragmas).unwrap();
    let (sum, m3) = phase("3. cold full scan on another machine", || {
        rc.query_row("SELECT sum(length(b)), count(*) FROM t", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))).unwrap()
    });
    assert_eq!(sum, (rows * 2000, rows));

    let (n, m4) = phase("4. sort all rows by a non-indexed column", || {
        rc.query_row("SELECT count(*), max(x) FROM (SELECT b AS x FROM t ORDER BY b)", [], |r| r.get::<_, i64>(0)).unwrap()
    });
    assert_eq!(n, rows);

    let before = counted.stats.snapshot();
    let (_, m5) = phase("5. 200 random point lookups via the index", || {
        for i in 0..200 {
            let k = (i * 7_919 * 13) % 1_000_003;
            let _: Option<i64> = rc
                .query_row("SELECT id FROM t WHERE k = ?1", [k], |r| r.get(0))
                .map(Some)
                .or_else(|e| if matches!(e, rusqlite::Error::QueryReturnedNoRows) { Ok(None) } else { Err(e) })
                .unwrap();
        }
    });
    let after = counted.stats.snapshot();
    eprintln!("   object-store reads for 200 lookups: {}", after[0] - before[0]);

    let (_, m6) = phase("6. rewrite every row in one transaction", || {
        c.execute_batch("UPDATE t SET b = randomblob(2000), k = k + 1").unwrap();
    });
    let (sum2, _) = phase("7. verify the rewrite from a third machine", || {
        let m = Machine::new(counted.clone(), budget);
        let x = m.open("big");
        x.execute_batch(pragmas).unwrap();
        let ok: String = x.query_row("PRAGMA quick_check", [], |r| r.get(0)).unwrap();
        assert_eq!(ok, "ok");
        x.query_row("SELECT sum(length(b)), count(*) FROM t", [], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))).unwrap()
    });
    assert_eq!(sum2, (rows * 2000, rows));
    let s = &w.vfs.scratch_stats;
    eprintln!(
        "   temp-file memory peak {:.1} MiB, chunks overflowed to bucket {}",
        s.peak_mem_bytes.load(std::sync::atomic::Ordering::Relaxed) as f64 / (1 << 20) as f64,
        s.spilled_chunks.load(std::sync::atomic::Ordering::Relaxed)
    );

    let _ = std::fs::remove_dir_all(&dir);
    let worst = [m1, m2, m3, m4, m5, m6].into_iter().fold(0.0, f64::max);
    eprintln!("worst phase: {worst:.1} MiB of memory for a {db_mib:.0} MiB database");
    assert!(db_mib > 150.0 || rows < 100_000);
    // Generous bound: budgets + thread stacks + allocator slack.
    assert!(worst < 64.0, "peak memory growth {worst:.1} MiB is not bounded");
}

fn dir_size(p: &std::path::Path) -> u64 {
    let mut n = 0;
    // Background garbage collection may delete files while we walk.
    let Ok(rd) = std::fs::read_dir(p) else { return 0 };
    for e in rd.flatten() {
        let Ok(m) = e.metadata() else { continue };
        n += if m.is_dir() { dir_size(&e.path()) } else { m.len() };
    }
    n
}
