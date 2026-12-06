//! Read and write performance: stock SQLite, cloud-sqlite and DuckDB on the
//! same data and the same queries.
//!
//!     bench <system>          one JSON line per measurement on stdout
//!
//! Systems (one per process, so that caches start empty and peak memory is
//! per system):
//!
//!   sqlite-local       stock SQLite, local file (WAL, synchronous=FULL)
//!   duckdb-local       DuckDB, local file
//!   duckdb1-local      DuckDB, local file, 1 thread (reads only; run duckdb-local first)
//!   cloud-local        cloud-sqlite, bucket = local directory (no fsync)
//!   cloud-s3           cloud-sqlite, bucket = S3 API at $S3_ENDPOINT
//!   duckdb-s3-parquet  DuckDB writing and reading Parquet files on S3
//!   duckdb-s3-file     DuckDB reading its own database file from S3, read-only
//!                      (uploads duckdb-local's file first)
//!   stanchion-<x>      x = sqlite-local, cloud-local or cloud-s3, with the
//!                      orders table stored column by column by the
//!                      stanchion extension ($STANCHION: path of its library).
//!                      Stanchion cannot update rows: the update tests are
//!                      skipped.
//!
//! Environment: ROWS (default 1000000), DIR (work directory), S3_ENDPOINT,
//! BUCKET (default csq), HTTPFS (path of DuckDB's httpfs extension file),
//! LOOKUPS (point lookups to time, default 2000), STANCHION, SKIP_UPDATES,
//! S3_KEY and S3_SECRET (default "test"), MERGE (0: do not merge cloud
//! databases after loading), PROJECT (0: whole pages only), FETCH_THREADS,
//! PROXY_STATS (port of latency_proxy.go's totals endpoint: each result then
//! carries net_requests and net_mib, what crossed the network in its last
//! timed run), WARM_REPS (repeats of each warm query, default 3).

use std::sync::Arc;
use std::time::{Duration, Instant};

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

fn emit(system: &str, test: &str, ms: f64, extra: &str) {
    let net = net_since_start();
    MARK.set(None);
    println!("{{\"system\":\"{system}\",\"test\":\"{test}\",\"ms\":{ms:.3}{extra}{net}}}");
}

/// Request and byte totals of the latency proxy (`PROXY_STATS` = the port
/// of its totals endpoint), or `None` when not set.
fn proxy_totals() -> Option<(u64, u64, u64, u64)> {
    use std::io::{Read, Write};
    let port = std::env::var("PROXY_STATS").ok()?;
    let mut s = std::net::TcpStream::connect(("127.0.0.1", port.parse::<u16>().ok()?)).ok()?;
    s.write_all(b"GET / HTTP/1.0\r\n\r\n").ok()?;
    let mut body = String::new();
    s.read_to_string(&mut body).ok()?;
    let line = body.rsplit("\r\n\r\n").next()?.trim();
    let v: Vec<u64> = line.split(' ').filter_map(|x| x.parse().ok()).collect();
    // The fourth field (the proxy's clock) is there from latency_proxy.go's
    // second version on.
    (v.len() >= 3).then(|| (v[0], v[1], v[2], v.get(3).copied().unwrap_or(0)))
}

thread_local! {
    static MARK: std::cell::Cell<Option<(u64, u64, u64, u64)>> = const { std::cell::Cell::new(None) };
}

/// Start timing: also notes the proxy's totals, so the next `emit` can say
/// what crossed the network since.
fn start() -> Instant {
    MARK.set(proxy_totals());
    Instant::now()
}

/// What crossed the proxy since the last `start`, as JSON fields.
fn net_since_start() -> String {
    match (MARK.get(), proxy_totals()) {
        (Some(a), Some(b)) => format!(",\"net_requests\":{},\"net_mib\":{:.2},\"net_window_us\":[{},{}]", b.0 - a.0, (b.2 - a.2) as f64 / 1048576.0, a.3, b.3),
        _ => String::new(),
    }
}


fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn peak_rss_mib() -> f64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let kb: f64 = s.lines().find(|l| l.starts_with("VmHWM:")).unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
    kb / 1024.0
}

/// One connection, whichever engine.
enum Conn {
    Lite(rusqlite::Connection),
    Duck(duckdb::Connection),
}

impl Conn {
    fn batch(&self, sql: &str) {
        match self {
            Conn::Lite(c) => c.execute_batch(sql).unwrap_or_else(|e| panic!("{e}: {sql}")),
            Conn::Duck(c) => c.execute_batch(sql).unwrap_or_else(|e| panic!("{e}: {sql}")),
        }
    }
    fn f64(&self, sql: &str) -> f64 {
        match self {
            Conn::Lite(c) => c.query_row(sql, [], |r| r.get(0)).unwrap_or_else(|e| panic!("{e}: {sql}")),
            Conn::Duck(c) => c.query_row(sql, [], |r| r.get(0)).unwrap_or_else(|e| panic!("{e}: {sql}")),
        }
    }
    /// Run `sql` with one integer parameter; return the first column of
    /// the first row as f64 (or 0 for statements without rows).
    fn with_id(&self, sql: &str, id: i64) -> f64 {
        match self {
            Conn::Lite(c) => {
                let mut s = c.prepare_cached(sql).unwrap();
                let mut rows = s.query([id]).unwrap();
                match rows.next().unwrap() {
                    Some(r) => r.get::<_, f64>(0).unwrap_or(0.0),
                    None => 0.0,
                }
            }
            Conn::Duck(c) => {
                let mut s = c.prepare_cached(sql).unwrap();
                let mut rows = s.query([id]).unwrap();
                match rows.next().unwrap() {
                    Some(r) => r.get::<_, f64>(0).unwrap_or(0.0),
                    None => 0.0,
                }
            }
        }
    }
    fn exec_id(&self, sql: &str, id: i64) {
        match self {
            Conn::Lite(c) => {
                c.prepare_cached(sql).unwrap().execute([id]).unwrap();
            }
            Conn::Duck(c) => {
                c.prepare_cached(sql).unwrap().execute([id]).unwrap();
            }
        }
    }
}

/// The same rows in every engine, from the same formulas.
fn load_sql(duck: bool, rows: u64) -> String {
    let (src, src_c) = if duck {
        (format!("range(1, {rows} + 1) t(x)"), "range(1, 50001) t(x)".to_string())
    } else {
        (
            format!("(WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<{rows}) SELECT x FROM c)"),
            "(WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<50000) SELECT x FROM c)".to_string(),
        )
    };
    format!(
        "INSERT INTO customers SELECT x, 'region-' || (x % 20), CASE x % 4 WHEN 0 THEN 'retail' WHEN 1 THEN 'smb' WHEN 2 THEN 'enterprise' ELSE 'public' END FROM {src_c};
         INSERT INTO orders SELECT x, (x * 7919) % 50000 + 1, (x * 104729) % 5000 + 1, x % 10 + 1, ((x * 31) % 10000) / 100.0,
           CASE x % 5 WHEN 0 THEN 'new' WHEN 1 THEN 'paid' WHEN 2 THEN 'shipped' WHEN 3 THEN 'delivered' ELSE 'returned' END,
           1700000000 + (x * 37) % 31536000,
           'order ' || x || ' note ' || substr('abcdefghijklmnopqrstuvwxyz0123456789', 1, 10 + x % 26)
         FROM {src};"
    )
}

const SCHEMA: &str = "CREATE TABLE customers(id INTEGER PRIMARY KEY, region TEXT, segment TEXT);
     CREATE TABLE orders(id INTEGER PRIMARY KEY, customer_id INTEGER, product_id INTEGER, qty INTEGER, price DOUBLE, status TEXT, created_at INTEGER, note TEXT);";

/// Analytic queries: (name, sql returning one number).
const QUERIES: [(&str, &str); 3] = [
    ("agg_group_by", "SELECT CAST(sum(t) AS DOUBLE) FROM (SELECT status, count(*) AS n, sum(qty * price) AS t FROM orders GROUP BY status)"),
    ("filter_scan", "SELECT CAST(count(*) AS DOUBLE) FROM orders WHERE created_at BETWEEN 1700100000 AND 1700415360"),
    ("join_group_by", "SELECT CAST(sum(rev) AS DOUBLE) FROM (SELECT c.region, sum(o.qty * o.price) AS rev FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.region ORDER BY rev DESC LIMIT 10)"),
];

const LOOKUP: &str = "SELECT price FROM orders WHERE id = ?";
const RANGE: &str = "SELECT sum(price) FROM orders WHERE id BETWEEN $1 AND $1 + 999";

struct Ctx {
    system: String,
    /// Orders is a stanchion (column-oriented) table.
    col: bool,
    rows: u64,
    dir: std::path::PathBuf,
    lookups: usize,
}

fn rand_ids(n: usize, max: u64, seed: u64) -> Vec<i64> {
    use rand::{Rng, SeedableRng};
    let mut r = rand::rngs::StdRng::seed_from_u64(seed);
    (0..n).map(|_| r.random_range(1..=max) as i64).collect()
}

/// Stanchion has no primary key: the sort key is its one index.
const SCHEMA_COL: &str = "CREATE TABLE customers(id INTEGER PRIMARY KEY, region TEXT, segment TEXT);
     CREATE VIRTUAL TABLE orders USING stanchion(id INTEGER NOT NULL, customer_id INTEGER NOT NULL, product_id INTEGER NOT NULL,
       qty INTEGER NOT NULL, price FLOAT NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, note TEXT NOT NULL, SORT KEY (id));";

fn load_stanchion(c: &rusqlite::Connection) {
    let lib = std::env::var("STANCHION").expect("STANCHION: path of libstanchion.so");
    unsafe {
        let _g = rusqlite::LoadExtensionGuard::new(c).unwrap();
        c.load_extension(lib, None::<&str>).unwrap();
    }
}

/// A SQLite connection, with stanchion loaded when the system uses it.
fn lite(cx: &Ctx, c: rusqlite::Connection) -> Conn {
    if cx.col {
        load_stanchion(&c);
    }
    Conn::Lite(c)
}

fn writes(cx: &Ctx, c: &Conn, duck: bool) {
    let s = &cx.system;
    c.batch(if cx.col { SCHEMA_COL } else { SCHEMA });
    let t = start();
    c.batch(&format!("BEGIN; {} COMMIT;", load_sql(duck, cx.rows)));
    if duck {
        c.batch("CHECKPOINT");
    }
    emit(s, "bulk_load", ms(t.elapsed()), &format!(",\"rows\":{}", cx.rows));

    let n = 1000;
    let t = start();
    for i in 0..n {
        c.exec_id(
            "INSERT INTO orders VALUES (?, 1, 1, 1, 9.99, 'new', 1700000000, 'small transaction')",
            cx.rows as i64 + 1 + i,
        );
    }
    emit(s, "small_inserts", ms(t.elapsed()) / n as f64, ",\"per\":\"commit\"");
    // Stanchion cannot update rows. SKIP_UPDATES=1 leaves the others with
    // the same data as stanchion, to compare query results.
    if cx.col || std::env::var("SKIP_UPDATES").is_ok() {
        return;
    }

    let ids = rand_ids(n as usize, cx.rows, 7);
    let t = start();
    for id in &ids {
        c.exec_id("UPDATE orders SET qty = qty + 1 WHERE id = ?", *id);
    }
    emit(s, "small_updates", ms(t.elapsed()) / n as f64, ",\"per\":\"commit\"");

    let stats = |when: &str| {
        if let (Ok(_), Conn::Lite(l)) = (std::env::var("BENCH_STATS"), c) {
            let s: String = l.query_row("PRAGMA cloudsqlite_stats", [], |r| r.get(0)).unwrap_or_default();
            eprintln!("stats {when}: {s}");
        }
    };
    stats("before bulk update");
    let t = start();
    c.batch("UPDATE orders SET price = price * 1.01 WHERE id % 10 = 0");
    stats("after bulk update");
    emit(s, "bulk_update_10pct", ms(t.elapsed()), "");

    // Reference experiment, not a feature: indexes that hold every column
    // the analytic queries read, so those queries never touch full rows.
    if std::env::var("COVERING").as_deref() == Ok("1") {
        let t = start();
        c.batch(
            "CREATE INDEX orders_status_cover ON orders(status, qty, price);
             CREATE INDEX orders_created ON orders(created_at);
             CREATE INDEX orders_customer_cover ON orders(customer_id, qty, price);",
        );
        emit(s, "covering_index_build", ms(t.elapsed()), "");
    }
}

/// Reads. `open` returns a fresh instance with nothing cached in-process.
fn reads(cx: &Ctx, open: &dyn Fn() -> Conn) {
    let s = &cx.system;
    // Cold point lookups: each on a fresh instance.
    let mut cold = vec![];
    for (i, id) in rand_ids(5, cx.rows, 11).into_iter().enumerate() {
        let c = open();
        let t = start();
        let v = c.with_id(LOOKUP, id);
        cold.push(ms(t.elapsed()));
        assert!(v > 0.0, "lookup {i} found nothing");
    }
    emit(s, "point_lookup_cold", median(cold), ",\"per\":\"lookup\"");

    // Analytic queries: first run on a fresh instance (cold), then the
    // median of three more (warm).
    for (name, sql) in QUERIES {
        let c = open();
        let t = start();
        let first = c.f64(sql);
        emit(s, &format!("{name}_cold"), ms(t.elapsed()), &format!(",\"result\":{first:.2}"));
        let mut warm = vec![];
        // WARM_REPS: more repeats, e.g. to profile the warm path.
        for _ in 0..env("WARM_REPS", "3").parse::<usize>().unwrap() {
            let t = start();
            let v = c.f64(sql);
            warm.push(ms(t.elapsed()));
            assert!((v - first).abs() < 1e-6 * first.abs().max(1.0));
        }
        emit(s, &format!("{name}_warm"), median(warm), "");
    }

    // Point lookups and short range scans on one instance: a first pass
    // warms its cache, the second is timed.
    let c = open();
    let ids = rand_ids(cx.lookups, cx.rows, 13);
    for id in &ids {
        c.with_id(LOOKUP, *id);
    }
    let t = start();
    for id in &ids {
        c.with_id(LOOKUP, *id);
    }
    emit(s, "point_lookup_warm", ms(t.elapsed()) / ids.len() as f64, ",\"per\":\"lookup\"");
    let starts = rand_ids(cx.lookups / 10, cx.rows - 1000, 17);
    let t = start();
    for a in &starts {
        c.with_id(RANGE, *a);
    }
    emit(s, "range_1000_rows", ms(t.elapsed()) / starts.len() as f64, ",\"per\":\"query\"");
}

fn duck_s3_setup(c: &duckdb::Connection) {
    let ext = env("HTTPFS", "");
    let ep = env("S3_ENDPOINT", "http://127.0.0.1:5056");
    let host = ep.trim_start_matches("http://");
    let (key, secret) = (env("S3_KEY", "test"), env("S3_SECRET", "test"));
    c.execute_batch(&format!(
        "INSTALL '{ext}'; LOAD httpfs;
         CREATE SECRET (TYPE s3, KEY_ID '{key}', SECRET '{secret}', ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1');"
    ))
    .unwrap();
}

/// Machines opened so far. Each is a separate VFS with its own cache, and a
/// VFS registration lives for the whole process: release the previous
/// machine's database (its connections are closed by then) so that its
/// cache does not count against this one.
static MACHINES: std::sync::Mutex<Vec<Arc<cloudsqlite::CloudVfs>>> = std::sync::Mutex::new(Vec::new());

fn cloud_open(cx: &Ctx, store: Arc<dyn cloudsqlite::store::Store>, n: &std::sync::atomic::AtomicUsize) -> Conn {
    for m in MACHINES.lock().unwrap().drain(..) {
        m.forget("bench");
    }
    let name = format!("bench{}", n.fetch_add(1, std::sync::atomic::Ordering::SeqCst));
    let mut cfg = cloudsqlite::Config::new(store);
    cfg.prefix = run_prefix();
    if let Ok(d) = std::env::var("SCRATCH_DIR") {
        cfg.scratch_dir = Some(d.into());
    }
    if let Ok(mb) = std::env::var("CACHE_MB") {
        cfg.mem_cache_bytes = mb.parse::<usize>().unwrap() << 20;
    }
    if std::env::var("READ_AHEAD").as_deref() == Ok("0") {
        cfg.read_ahead = false;
    }
    // PROJECT=0: whole pages only, to compare.
    cfg.project_columns = env("PROJECT", "1") != "0";
    if let Ok(n) = std::env::var("FETCH_THREADS") {
        cfg.fetch_threads = n.parse().unwrap();
    }
    // So that cleanup after merging may delete what the merge replaced
    // (this process is the only writer; everything here is young).
    cfg.tracker_interval = Duration::from_millis(200);
    cfg.gc_grace = Duration::ZERO;
    MACHINES.lock().unwrap().push(cloudsqlite::register(&name, cfg).unwrap());
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE;
    lite(cx, rusqlite::Connection::open_with_flags_and_vfs("bench", flags, name.as_str()).unwrap())
}

/// Merge the loaded data into its long-term layout, as the writer's
/// background merge would over time (pass after pass, each bounded), then
/// delete what the merges replaced so the stored size counts live data.
fn merge_all(system: &str, c: &Conn) {
    let Conn::Lite(l) = c else { return };
    let t = start();
    l.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    let mut passes = 0;
    loop {
        passes += 1;
        let r: String = l.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
        if r.contains("merged_objects=0 ") || passes >= 50 {
            break;
        }
    }
    emit(system, "merge", ms(t.elapsed()), &format!(",\"passes\":{passes}"));
    // Cleanup keeps the checkpoint the newest commit was built on: one more
    // commit (that changes no data) lets it drop the pre-merge one.
    l.execute_batch("CREATE TABLE gc_nudge(x); DROP TABLE gc_nudge;").unwrap();
    std::thread::sleep(Duration::from_secs(1));
    l.execute_batch("PRAGMA cloudsqlite_gc = 0").unwrap();
}

/// Every run writes under its own prefix in the bucket.
fn run_prefix() -> String {
    format!("run-{}/", std::process::id())
}

fn s3_store(prefix_bucket: &str) -> Arc<dyn cloudsqlite::store::Store> {
    unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", env("S3_KEY", "test"));
        std::env::set_var("AWS_SECRET_ACCESS_KEY", env("S3_SECRET", "test"));
        std::env::set_var("AWS_REGION", "us-east-1");
    }
    cloudsqlite::s3::ObjStore::s3(prefix_bucket, Some(&env("S3_ENDPOINT", "http://127.0.0.1:5056"))).unwrap()
}

fn main() {
    let arg = std::env::args().nth(1).expect("system");
    let col = arg.starts_with("stanchion-");
    let system = arg.trim_start_matches("stanchion-").to_string();
    let cx = Ctx {
        system: std::env::var("LABEL").unwrap_or_else(|_| arg.clone()),
        col,
        rows: env("ROWS", "1000000").parse().unwrap(),
        dir: env("DIR", "/tmp/bench").into(),
        lookups: env("LOOKUPS", "2000").parse().unwrap(),
    };
    std::fs::create_dir_all(&cx.dir).unwrap();
    let n = std::sync::atomic::AtomicUsize::new(0);
    let size_mib;
    match system.as_str() {
        "sqlite-local" => {
            let path = cx.dir.join(if col { "stanchion.db" } else { "sqlite.db" });
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::remove_file(path.with_extension("db-wal"));
            let open = || {
                let c = rusqlite::Connection::open(&path).unwrap();
                c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;").unwrap();
                lite(&cx, c)
            };
            writes(&cx, &open(), false);
            open().batch("PRAGMA wal_checkpoint(TRUNCATE)");
            size_mib = std::fs::metadata(&path).unwrap().len() as f64 / 1048576.0;
            reads(&cx, &open);
        }
        "duckdb-local" | "duckdb1-local" => {
            let path = cx.dir.join("duck.duckdb");
            let threads = if system == "duckdb1-local" { "SET threads = 1;" } else { "" };
            if system == "duckdb-local" {
                let _ = std::fs::remove_file(&path);
                let _ = std::fs::remove_file(cx.dir.join("duck.duckdb.wal"));
                let c = duckdb::Connection::open(&path).unwrap();
                writes(&cx, &Conn::Duck(c), true);
            }
            size_mib = std::fs::metadata(&path).unwrap().len() as f64 / 1048576.0;
            let open = || {
                let c = duckdb::Connection::open(&path).unwrap();
                c.execute_batch(threads).unwrap();
                Conn::Duck(c)
            };
            reads(&cx, &open);
        }
        "cloud-local" | "cloud-s3" => {
            let store: Arc<dyn cloudsqlite::store::Store> = if system == "cloud-local" {
                let d = cx.dir.join("bucket");
                let _ = std::fs::remove_dir_all(&d);
                cloudsqlite::store::FsStore::new(&d).unwrap()
            } else {
                s3_store(&env("BUCKET", "csq"))
            };
            // A fresh database name per run, so S3 runs do not see old data.
            let c = cloud_open(&cx, store.clone(), &n);
            writes(&cx, &c, false);
            if env("MERGE", "1") != "0" {
                merge_all(&cx.system, &c);
            }
            drop(c);
            let bytes: u64 = store.list(&format!("{}bench/", run_prefix()), None).unwrap().iter().map(|m| m.size).sum();
            size_mib = bytes as f64 / 1048576.0;
            reads(&cx, &|| cloud_open(&cx, store.clone(), &n));
        }
        "duckdb-s3-parquet" => {
            let bucket = env("BUCKET", "csq");
            let c = duckdb::Connection::open_in_memory().unwrap();
            duck_s3_setup(&c);
            // Writes: build in memory, then export. Small transactions have
            // no equivalent on Parquet files.
            c.execute_batch(SCHEMA).unwrap();
            let t = start();
            c.execute_batch(&load_sql(true, cx.rows)).unwrap();
            c.execute_batch(&format!(
                "COPY orders TO 's3://{bucket}/pq/orders.parquet' (FORMAT parquet);
                 COPY customers TO 's3://{bucket}/pq/customers.parquet' (FORMAT parquet);"
            ))
            .unwrap();
            emit(&cx.system, "bulk_load", ms(t.elapsed()), &format!(",\"rows\":{}", cx.rows));
            drop(c);
            let st = s3_store(&bucket);
            size_mib = st.list("pq/", None).unwrap().iter().map(|m| m.size).sum::<u64>() as f64 / 1048576.0;
            let open = || {
                let c = duckdb::Connection::open_in_memory().unwrap();
                duck_s3_setup(&c);
                c.execute_batch(&format!(
                    "CREATE VIEW orders AS SELECT * FROM 's3://{bucket}/pq/orders.parquet';
                     CREATE VIEW customers AS SELECT * FROM 's3://{bucket}/pq/customers.parquet';"
                ))
                .unwrap();
                Conn::Duck(c)
            };
            reads(&cx, &open);
        }
        "duckdb-s3-file" => {
            let bucket = env("BUCKET", "csq");
            let path = cx.dir.join("duck.duckdb");
            let st = s3_store(&bucket);
            st.put("duckfile/duck.duckdb", std::fs::read(&path).expect("run duckdb-local first"), cloudsqlite::store::PutMode::Overwrite).unwrap();
            size_mib = std::fs::metadata(&path).unwrap().len() as f64 / 1048576.0;
            let open = || {
                let c = duckdb::Connection::open_in_memory().unwrap();
                duck_s3_setup(&c);
                c.execute_batch(&format!("ATTACH 's3://{bucket}/duckfile/duck.duckdb' AS r (READ_ONLY); USE r;")).unwrap();
                Conn::Duck(c)
            };
            reads(&cx, &open);
        }
        other => panic!("unknown system {other}"),
    }
    emit(&cx.system, "stored_size", 0.0, &format!(",\"mib\":{size_mib:.1}"));
    emit(&cx.system, "peak_memory", 0.0, &format!(",\"mib\":{:.1}", peak_rss_mib()));
}
