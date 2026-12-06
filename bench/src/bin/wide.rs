//! How stock SQLite, cloud-sqlite and DuckDB compare as a table gets wider.
//!
//!     wide <system>           one JSON line per measurement on stdout
//!
//! Systems: sqlite-local, duckdb-local, cloud-s3, duckdb-s3-parquet (see the
//! main benchmark). Environment: WIDTH (columns besides the key, a multiple
//! of 4, default 16), ROWS (default 200000), DIR, S3_ENDPOINT, BUCKET,
//! HTTPFS, SCRATCH_DIR and CACHE_MB (cloud-sqlite), LABEL.
//!
//! Column j (1-based) holds, by j % 4: 1 an integer below 1,000,000;
//! 2 a number with two decimals; 3 one of 20 categories; 0 a short text.
//! Values come from the same formula in every engine: a seeded,
//! squared-twice remainder that looks random, so no layout compresses it
//! unrealistically well. The queries read the same one or two columns
//! (c1..c4) at every width: work that does not grow with the width, so
//! anything that grows is the cost of the columns a query does not use.

use std::sync::Arc;
use std::time::{Duration, Instant};

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

fn emit(system: &str, width: usize, test: &str, ms: f64, extra: &str) {
    let net = net_since_start();
    MARK.set(None);
    println!("{{\"system\":\"{system}\",\"width\":{width},\"test\":\"{test}\",\"ms\":{ms:.3}{extra}{net}}}");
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

const P: u64 = 2147483647;

/// Value of column `j` for row `x` (an SQL expression over `x`).
fn col_expr(j: usize) -> String {
    let a = 48271 + 7919 * j as u64;
    let b = 12345 * j as u64;
    let e1 = format!("((x * {a} + {b}) % {P})");
    let e2 = format!("(({e1} * {e1} + {j}) % {P})");
    let v = format!("(({e2} * {e2}) % {P})");
    match j % 4 {
        1 => format!("{v} % 1000000"),
        2 => format!("({v} % 100000) / 100.0"),
        3 => format!("{v} % 20"),
        _ => format!("'k' || ({v} % 5000)"),
    }
}

fn schema(w: usize) -> String {
    let cols: Vec<String> = (1..=w)
        .map(|j| {
            let t = match j % 4 {
                1 | 3 => "INTEGER",
                2 => "DOUBLE",
                _ => "TEXT",
            };
            format!("c{j} {t}")
        })
        .collect();
    format!("CREATE TABLE t(id INTEGER PRIMARY KEY, {});", cols.join(", "))
}

fn select_row(w: usize) -> String {
    (1..=w).map(col_expr).collect::<Vec<_>>().join(", ")
}

fn load_sql(duck: bool, w: usize, rows: u64) -> String {
    let src = if duck {
        format!("range(1, {rows} + 1) r(x)")
    } else {
        format!("(WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r WHERE x<{rows}) SELECT x FROM r)")
    };
    format!("INSERT INTO t SELECT x, {} FROM {src};", select_row(w))
}

fn insert_sql(duck: bool, w: usize) -> String {
    let src = if duck { "(SELECT CAST(? AS BIGINT) AS x)" } else { "(SELECT ?1 AS x)" };
    format!("INSERT INTO t SELECT x, {} FROM {src}", select_row(w))
}

/// (name, sql returning one number). Each reads at most two columns.
const QUERIES: [(&str, &str); 3] = [
    ("sum_one_column", "SELECT CAST(sum(c2) AS DOUBLE) FROM t"),
    ("filter_one_column", "SELECT CAST(count(*) AS DOUBLE) FROM t WHERE c1 < 10000"),
    ("group_by_two_columns", "SELECT CAST(sum(s) AS DOUBLE) FROM (SELECT c3, sum(c2) AS s FROM t GROUP BY c3)"),
];

const ROW: &str = "SELECT * FROM t WHERE id = ?";

enum Conn {
    Lite(rusqlite::Connection),
    Duck(duckdb::Connection),
}

impl Conn {
    fn batch(&self, sql: &str) {
        match self {
            Conn::Lite(c) => c.execute_batch(sql).unwrap(),
            Conn::Duck(c) => c.execute_batch(sql).unwrap(),
        }
    }
    fn f64(&self, sql: &str) -> f64 {
        match self {
            Conn::Lite(c) => c.query_row(sql, [], |r| r.get(0)).unwrap(),
            Conn::Duck(c) => c.query_row(sql, [], |r| r.get(0)).unwrap(),
        }
    }
    /// Read the whole row with key `id`; returns how many columns were not null.
    /// Bytes and requests fetched from the bucket so far, for cloud databases.
    fn fetched(&self) -> Option<(u64, u64, u64)> {
        let Conn::Lite(c) = self else { return None };
        let s: String = c.query_row("PRAGMA cloudsqlite_stats", [], |r| r.get(0)).ok()?;
        let get = |k: &str| s.split(' ').find_map(|f| f.strip_prefix(k)?.strip_prefix('=')?.parse::<u64>().ok()).unwrap_or(0);
        Some((get("get_bytes"), get("gets"), get("projected_pages")))
    }
    fn row(&self, id: i64) -> usize {
        match self {
            Conn::Lite(c) => {
                let mut s = c.prepare_cached(ROW).unwrap();
                let n = s.column_count();
                s.query_row([id], |r| Ok((0..n).filter(|&i| !matches!(r.get_ref(i).unwrap(), rusqlite::types::ValueRef::Null)).count())).unwrap()
            }
            Conn::Duck(c) => {
                let mut s = c.prepare_cached(ROW).unwrap();
                let mut rows = s.query([id]).unwrap();
                let r = rows.next().unwrap().unwrap();
                let n = r.as_ref().column_count();
                (0..n).filter(|&i| !matches!(r.get_ref(i).unwrap(), duckdb::types::ValueRef::Null)).count()
            }
        }
    }
    fn insert(&self, sql: &str, x: i64) {
        match self {
            Conn::Lite(c) => {
                c.prepare_cached(sql).unwrap().execute([x]).unwrap();
            }
            Conn::Duck(c) => {
                c.prepare_cached(sql).unwrap().execute([x]).unwrap();
            }
        }
    }
}

struct Ctx {
    system: String,
    width: usize,
    rows: u64,
    dir: std::path::PathBuf,
}

fn rand_ids(n: usize, max: u64, seed: u64) -> Vec<i64> {
    use rand::{Rng, SeedableRng};
    let mut r = rand::rngs::StdRng::seed_from_u64(seed);
    (0..n).map(|_| r.random_range(1..=max) as i64).collect()
}

fn writes(cx: &Ctx, c: &Conn, duck: bool) {
    c.batch(&schema(cx.width));
    let t = start();
    c.batch(&format!("BEGIN; {} COMMIT;", load_sql(duck, cx.width, cx.rows)));
    if duck {
        c.batch("CHECKPOINT");
    }
    emit(&cx.system, cx.width, "bulk_load", ms(t.elapsed()), "");
    let sql = insert_sql(duck, cx.width);
    let n = 200;
    let t = start();
    for i in 0..n {
        c.insert(&sql, cx.rows as i64 + 1 + i);
    }
    emit(&cx.system, cx.width, "insert_one_row", ms(t.elapsed()) / n as f64, ",\"per\":\"commit\"");
}

fn reads(cx: &Ctx, open: &dyn Fn() -> Conn) {
    let (s, w) = (&cx.system, cx.width);
    for (name, sql) in QUERIES {
        let c = open();
        let before = c.fetched();
        let t = start();
        let first = c.f64(sql);
        let el = ms(t.elapsed());
        let extra = match (before, c.fetched()) {
            (Some(a), Some(b)) => format!(",\"result\":{first:.2},\"mib_fetched\":{:.2},\"requests\":{},\"projected_pages\":{}", (b.0 - a.0) as f64 / 1048576.0, b.1 - a.1, b.2 - a.2),
            _ => format!(",\"result\":{first:.2}"),
        };
        emit(s, w, &format!("{name}_first"), el, &extra);
        let mut again = vec![];
        for _ in 0..3 {
            let t = start();
            let v = c.f64(sql);
            again.push(ms(t.elapsed()));
            assert!((v - first).abs() < 1e-6 * first.abs().max(1.0));
        }
        emit(s, w, &format!("{name}_repeated"), median(again), "");
    }
    let mut cold = vec![];
    for id in rand_ids(5, cx.rows, 11) {
        let c = open();
        let t = start();
        assert_eq!(c.row(id), w + 1);
        cold.push(ms(t.elapsed()));
    }
    emit(s, w, "whole_row_by_key_first", median(cold), ",\"per\":\"lookup\"");
    let c = open();
    let ids = rand_ids(500, cx.rows, 13);
    for id in &ids {
        c.row(*id);
    }
    let t = start();
    for id in &ids {
        c.row(*id);
    }
    emit(s, w, "whole_row_by_key_repeated", ms(t.elapsed()) / ids.len() as f64, ",\"per\":\"lookup\"");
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

fn s3_store(bucket: &str) -> Arc<dyn cloudsqlite::store::Store> {
    unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", env("S3_KEY", "test"));
        std::env::set_var("AWS_SECRET_ACCESS_KEY", env("S3_SECRET", "test"));
        std::env::set_var("AWS_REGION", "us-east-1");
    }
    cloudsqlite::s3::ObjStore::s3(bucket, Some(&env("S3_ENDPOINT", "http://127.0.0.1:5056"))).unwrap()
}

static MACHINES: std::sync::Mutex<Vec<Arc<cloudsqlite::CloudVfs>>> = std::sync::Mutex::new(Vec::new());

fn cloud_open(store: Arc<dyn cloudsqlite::store::Store>, n: &std::sync::atomic::AtomicUsize) -> Conn {
    for m in MACHINES.lock().unwrap().drain(..) {
        m.forget("wide");
    }
    let name = format!("wide{}", n.fetch_add(1, std::sync::atomic::Ordering::SeqCst));
    let mut cfg = cloudsqlite::Config::new(store);
    cfg.prefix = format!("wide-{}/", std::process::id());
    if let Ok(d) = std::env::var("SCRATCH_DIR") {
        cfg.scratch_dir = Some(d.into());
    }
    // Refresh this machine's readers-tracker record often, so the cleanup
    // after merging may delete what the merge replaced.
    cfg.tracker_interval = Duration::from_millis(200);
    // Objects younger than the grace period are never deleted; everything
    // here is young, and this process is the only writer.
    cfg.gc_grace = Duration::ZERO;
    // PROJECT=0: whole pages only, to compare.
    cfg.project_columns = env("PROJECT", "1") != "0";
    if let Ok(n) = std::env::var("FETCH_THREADS") {
        cfg.fetch_threads = n.parse().unwrap();
    }
    if let Ok(mb) = std::env::var("CACHE_MB") {
        cfg.mem_cache_bytes = mb.parse::<usize>().unwrap() << 20;
    }
    MACHINES.lock().unwrap().push(cloudsqlite::register(&name, cfg).unwrap());
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE;
    Conn::Lite(rusqlite::Connection::open_with_flags_and_vfs("wide", flags, name.as_str()).unwrap())
}

fn main() {
    let arg = std::env::args().nth(1).expect("system");
    let width: usize = env("WIDTH", "16").parse().unwrap();
    assert!(width >= 4 && width % 4 == 0, "WIDTH must be a multiple of 4");
    let cx = Ctx {
        system: std::env::var("LABEL").unwrap_or_else(|_| arg.clone()),
        width,
        rows: env("ROWS", "200000").parse().unwrap(),
        dir: env("DIR", "/tmp/bench").into(),
    };
    std::fs::create_dir_all(&cx.dir).unwrap();
    let n = std::sync::atomic::AtomicUsize::new(0);
    let size_mib;
    match arg.as_str() {
        "sqlite-local" => {
            let path = cx.dir.join(format!("wide{width}.db"));
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::remove_file(path.with_extension("db-wal"));
            let open = || {
                let c = rusqlite::Connection::open(&path).unwrap();
                c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;").unwrap();
                Conn::Lite(c)
            };
            writes(&cx, &open(), false);
            open().batch("PRAGMA wal_checkpoint(TRUNCATE)");
            size_mib = std::fs::metadata(&path).unwrap().len() as f64 / 1048576.0;
            reads(&cx, &open);
        }
        "duckdb-local" => {
            let path = cx.dir.join(format!("wide{width}.duckdb"));
            let _ = std::fs::remove_file(&path);
            let _ = std::fs::remove_file(path.with_extension("duckdb.wal"));
            writes(&cx, &Conn::Duck(duckdb::Connection::open(&path).unwrap()), true);
            size_mib = std::fs::metadata(&path).unwrap().len() as f64 / 1048576.0;
            reads(&cx, &|| Conn::Duck(duckdb::Connection::open(&path).unwrap()));
        }
        "cloud-s3" => {
            let store = s3_store(&env("BUCKET", "csq"));
            let c = cloud_open(store.clone(), &n);
            writes(&cx, &c, false);
            // Merge the loaded data into its long-term layout, as the
            // background merge would; this is what lays big tables out in
            // column groups.
            let t = start();
            c.batch("PRAGMA cloudsqlite_checkpoint");
            // Each pass merges a bounded amount; the background merge would
            // keep going, pass after pass, until nothing is left.
            let mut passes = 0;
            loop {
                passes += 1;
                let Conn::Lite(l) = &c else { unreachable!() };
                let r: String = l.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
                if r.contains("merged_objects=0 ") || passes >= 50 {
                    break;
                }
            }
            emit(&cx.system, width, "merge", ms(t.elapsed()), &format!(",\"passes\":{passes}"));
            // Delete what the merges replaced, so the size below is what is live.
            // Cleanup keeps the checkpoint the newest commit was built on: one
            // more commit (that changes no data) lets it drop the pre-merge one.
            c.batch("CREATE TABLE gc_nudge(x); DROP TABLE gc_nudge;");
            std::thread::sleep(Duration::from_secs(1));
            c.batch("PRAGMA cloudsqlite_gc = 0");
            drop(c);
            let bytes: u64 = store.list(&format!("wide-{}/wide/", std::process::id()), None).unwrap().iter().map(|m| m.size).sum();
            size_mib = bytes as f64 / 1048576.0;
            reads(&cx, &|| cloud_open(store.clone(), &n));
        }
        "duckdb-s3-parquet" => {
            let bucket = env("BUCKET", "csq");
            let key = format!("widepq/{}/t{width}.parquet", std::process::id());
            let c = duckdb::Connection::open_in_memory().unwrap();
            duck_s3_setup(&c);
            c.execute_batch(&schema(width)).unwrap();
            let t = start();
            // Plus the rows the others insert one at a time (Parquet files
            // cannot take single-row inserts), so every system holds the
            // same data and gives the same answers.
            c.execute_batch(&load_sql(true, width, cx.rows + 200)).unwrap();
            c.execute_batch(&format!("COPY t TO 's3://{bucket}/{key}' (FORMAT parquet);")).unwrap();
            emit(&cx.system, width, "bulk_load", ms(t.elapsed()), "");
            drop(c);
            size_mib = s3_store(&bucket).list(&key, None).unwrap().iter().map(|m| m.size).sum::<u64>() as f64 / 1048576.0;
            let open = || {
                let c = duckdb::Connection::open_in_memory().unwrap();
                duck_s3_setup(&c);
                c.execute_batch(&format!("CREATE VIEW t AS SELECT * FROM 's3://{bucket}/{key}';")).unwrap();
                Conn::Duck(c)
            };
            reads(&cx, &open);
        }
        other => panic!("unknown system {other}"),
    }
    emit(&cx.system, width, "stored_size", 0.0, &format!(",\"mib\":{size_mib:.1}"));
}
