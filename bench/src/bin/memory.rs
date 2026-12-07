//! How stock SQLite, cloud-sqlite and DuckDB behave when memory is short.
//!
//!     memory <system> load       create the tables (run once, uncapped)
//!     memory <system> <test>     run one test; one JSON line on stdout
//!
//! Each test is meant to run in its own process under a hard memory cap
//! (see `memory.sh`, which puts the process in a memory-limited cgroup, as
//! a container limit would). The process reports its own peak memory; if it
//! is killed for going over the cap, the driver records that instead.
//!
//! Systems: sqlite-local, cloud-s3, duckdb-local, duckdb-s3-parquet.
//! Environment: ROWS (rows of t, default 4,000,000; u has half as many),
//! DIR, S3_ENDPOINT, S3_KEY, S3_SECRET, BUCKET, HTTPFS, PROXY_STATS, and the
//! optional settings DUCK_MEMORY_LIMIT_MB (DuckDB's `memory_limit`) and
//! DUCK_THREADS, and CACHE_MB / WRITE_BUFFER_MB (cloud-sqlite's memory
//! cache and write buffer). Without them every system runs on its defaults.
//!
//! Tables: t(id, k, g, v, s) with k one of ROWS/2 keys, g one of 100
//! groups, v a number, s a unique text of about 20 characters; and
//! u(id, k, w) with each key k exactly once. Values come from the same
//! formula in every engine.

use std::sync::Arc;
use std::time::{Duration, Instant};

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}

const P: u64 = 2147483647;

fn hash(x: &str, a: u64, b: u64) -> String {
    let e1 = format!("(({x} * {a} + {b}) % {P})");
    format!("(({e1} * {e1} + {b}) % {P})")
}

fn load_sql(duck: bool, rows: u64) -> String {
    let range = |n: u64| {
        if duck {
            format!("range(1, {n} + 1) r(x)")
        } else {
            format!("(WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r WHERE x<{n}) SELECT x FROM r)")
        }
    };
    let half = rows / 2;
    let (h1, h2, h3, h4) = (hash("x", 48271, 11), hash("x", 69621, 17), hash("x", 16807, 23), hash("x", 39373, 29));
    format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, g INTEGER, v DOUBLE, s TEXT);
         CREATE TABLE u(id INTEGER PRIMARY KEY, k INTEGER, w INTEGER);
         INSERT INTO t SELECT x, {h1} % {half}, {h2} % 100, ({h3} % 100000) / 100.0, 's' || {h4} || '-' || x FROM {};
         INSERT INTO u SELECT x, x - 1, {h2} % 1000 FROM {};",
        range(rows),
        range(half)
    )
}

/// (name, sql). Each returns one row of numbers, except `sort`, whose rows
/// are all read by the client.
const TESTS: [(&str, &str); 7] = [
    ("scan", "SELECT CAST(sum(v) AS DOUBLE) FROM t"),
    ("group_by_2m_keys", "SELECT CAST(count(*) AS DOUBLE), CAST(sum(sv) AS DOUBLE) FROM (SELECT k, sum(v) AS sv FROM t GROUP BY k)"),
    ("count_distinct_text", "SELECT CAST(count(DISTINCT s) AS DOUBLE) FROM t"),
    ("sort_all_rows", "SELECT id FROM t ORDER BY s"),
    ("window_rank", "SELECT CAST(sum(r * v) AS DOUBLE) FROM (SELECT v, row_number() OVER (PARTITION BY g ORDER BY v, id) AS r FROM t)"),
    ("join_2m", "SELECT CAST(count(*) AS DOUBLE), CAST(sum(t.v * u.w) AS DOUBLE) FROM t JOIN u ON t.k = u.k"),
    ("write_sorted_copy", ""),
];

enum Conn {
    Lite(rusqlite::Connection),
    Duck(duckdb::Connection),
}

impl Conn {
    fn batch(&self, sql: &str) -> Result<(), String> {
        match self {
            Conn::Lite(c) => c.execute_batch(sql).map_err(|e| format!("{e} {e:?}")),
            Conn::Duck(c) => c.execute_batch(sql).map_err(|e| e.to_string()),
        }
    }
    /// All numbers of the first row.
    fn nums(&self, sql: &str) -> Result<Vec<f64>, String> {
        match self {
            Conn::Lite(c) => {
                let mut s = c.prepare(sql).map_err(|e| e.to_string())?;
                let n = s.column_count();
                s.query_row([], |r| (0..n).map(|i| r.get::<_, f64>(i)).collect()).map_err(|e| e.to_string())
            }
            Conn::Duck(c) => {
                let mut s = c.prepare(sql).map_err(|e| e.to_string())?;
                let mut rows = s.query([]).map_err(|e| e.to_string())?;
                let r = rows.next().map_err(|e| e.to_string())?.ok_or("no row")?;
                let n = r.as_ref().column_count();
                (0..n).map(|i| r.get::<_, f64>(i).map_err(|e| e.to_string())).collect()
            }
        }
    }
    /// Read every row's id in order; returns (rows, order-sensitive checksum).
    fn ids(&self, sql: &str) -> Result<Vec<f64>, String> {
        const M: u64 = (1 << 61) - 1;
        let mut acc = 0u64;
        let mut n = 0u64;
        let mut step = |id: i64| {
            acc = ((acc as u128 * 31 + id as u128) % M as u128) as u64;
            n += 1;
        };
        match self {
            Conn::Lite(c) => {
                let mut s = c.prepare(sql).map_err(|e| e.to_string())?;
                let mut rows = s.query([]).map_err(|e| e.to_string())?;
                while let Some(r) = rows.next().map_err(|e| e.to_string())? {
                    step(r.get(0).map_err(|e| e.to_string())?);
                }
            }
            Conn::Duck(c) => {
                let mut s = c.prepare(sql).map_err(|e| e.to_string())?;
                let mut rows = s.query([]).map_err(|e| e.to_string())?;
                while let Some(r) = rows.next().map_err(|e| e.to_string())? {
                    step(r.get(0).map_err(|e| e.to_string())?);
                }
            }
        }
        Ok(vec![n as f64, acc as f64])
    }
}

fn peak_rss_mib() -> f64 {
    let s = std::fs::read_to_string("/proc/self/status").unwrap();
    let kb: f64 = s.lines().find(|l| l.starts_with("VmHWM:")).unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
    kb / 1024.0
}

/// Request and byte totals of the latency proxy, if `PROXY_STATS` is set.
fn proxy_totals() -> Option<(u64, u64)> {
    use std::io::{Read, Write};
    let port = std::env::var("PROXY_STATS").ok()?;
    let mut s = std::net::TcpStream::connect(("127.0.0.1", port.parse::<u16>().ok()?)).ok()?;
    s.write_all(b"GET / HTTP/1.0\r\n\r\n").ok()?;
    let mut body = String::new();
    s.read_to_string(&mut body).ok()?;
    let v: Vec<u64> = body.rsplit("\r\n\r\n").next()?.trim().split(' ').filter_map(|x| x.parse().ok()).collect();
    (v.len() >= 3).then(|| (v[0], v[2]))
}

fn duck_settings(c: &duckdb::Connection) {
    if let Ok(n) = std::env::var("DUCK_THREADS") {
        c.execute_batch(&format!("SET threads = {n};")).unwrap();
    }
    if let Ok(mb) = std::env::var("DUCK_MEMORY_LIMIT_MB") {
        c.execute_batch(&format!("SET memory_limit = '{mb}MB';")).unwrap();
    }
}

fn duck_s3_setup(c: &duckdb::Connection) {
    let ext = env("HTTPFS", "");
    let ep = env("S3_ENDPOINT", "http://127.0.0.1:9010");
    let host = ep.trim_start_matches("http://");
    let (key, secret) = (env("S3_KEY", "minioadmin"), env("S3_SECRET", "minioadmin"));
    c.execute_batch(&format!(
        "INSTALL '{ext}'; LOAD httpfs;
         CREATE SECRET (TYPE s3, KEY_ID '{key}', SECRET '{secret}', ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1');"
    ))
    .unwrap();
}

fn s3_store(bucket: &str) -> Arc<dyn cloudsqlite::store::Store> {
    unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", env("S3_KEY", "minioadmin"));
        std::env::set_var("AWS_SECRET_ACCESS_KEY", env("S3_SECRET", "minioadmin"));
        std::env::set_var("AWS_REGION", "us-east-1");
    }
    cloudsqlite::s3::ObjStore::s3(bucket, Some(&env("S3_ENDPOINT", "http://127.0.0.1:9010"))).unwrap()
}

fn cloud_open(store: Arc<dyn cloudsqlite::store::Store>) -> (Arc<cloudsqlite::CloudVfs>, Conn) {
    let mut cfg = cloudsqlite::Config::new(store);
    cfg.prefix = "memstudy/".into();
    cfg.tracker_interval = Duration::from_millis(200);
    cfg.gc_grace = Duration::ZERO;
    if let Ok(mb) = std::env::var("CACHE_MB") {
        cfg.mem_cache_bytes = mb.parse::<usize>().unwrap() << 20;
    }
    if let Ok(mb) = std::env::var("WRITE_BUFFER_MB") {
        cfg.write_buffer_bytes = mb.parse::<usize>().unwrap() << 20;
    }
    // Switches for finding where memory goes (not set in the study itself).
    if env("NO_DISK_CACHE", "0") == "1" {
        cfg.scratch_dir = Some(std::env::temp_dir());
        cfg.use_local_disk = false;
    }
    if let Ok(mb) = std::env::var("MEMORY_MB") {
        cfg.set_memory_bytes(mb.parse::<usize>().unwrap() << 20);
    }
    if let Ok(n) = std::env::var("FETCH_THREADS") {
        cfg.fetch_threads = n.parse().unwrap();
    }
    if env("READ_AHEAD", "1") == "0" {
        cfg.read_ahead = false;
    }
    if env("WARM", "1") == "0" {
        cfg.warm_on_open = false;
    }
    if env("PROJECT", "1") == "0" {
        cfg.project_columns = false;
    }
    let vfs = cloudsqlite::register("memvfs", cfg).unwrap();
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_CREATE;
    (vfs, Conn::Lite(rusqlite::Connection::open_with_flags_and_vfs("mem", flags, "memvfs").unwrap()))
}

/// Merge everything into its long-term layout and delete what was replaced.
fn cloud_settle(c: &Conn) {
    let Conn::Lite(l) = c else { unreachable!() };
    l.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
    for _ in 0..200 {
        let r: String = l.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
        if r.contains("merged_objects=0 ") {
            break;
        }
    }
    l.execute_batch("CREATE TABLE gc_nudge(x); DROP TABLE gc_nudge;").unwrap();
    std::thread::sleep(Duration::from_secs(1));
    let _: String = l.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get(0)).unwrap();
}

fn main() {
    let _ = env_logger::try_init();
    let system = std::env::args().nth(1).expect("system");
    let test = std::env::args().nth(2).expect("load or a test name");
    let rows: u64 = env("ROWS", "4000000").parse().unwrap();
    let dir: std::path::PathBuf = env("DIR", "/tmp/bench").into();
    std::fs::create_dir_all(&dir).unwrap();
    let bucket = env("BUCKET", "csq");
    let lite_path = dir.join("mem.db");
    let duck_path = dir.join("mem.duckdb");
    let pq = |name: &str| format!("s3://{bucket}/memstudy-pq/{name}.parquet");

    if test == "load" {
        let t = Instant::now();
        match system.as_str() {
            "sqlite-local" => {
                let _ = std::fs::remove_file(&lite_path);
                let c = rusqlite::Connection::open(&lite_path).unwrap();
                c.execute_batch(&format!("PRAGMA journal_mode=WAL; BEGIN; {} COMMIT; PRAGMA wal_checkpoint(TRUNCATE);", load_sql(false, rows))).unwrap();
            }
            "cloud-s3" => {
                let store = s3_store(&bucket);
                for m in store.list("memstudy/", None).unwrap() {
                    store.delete(&m.key).unwrap();
                }
                let (_vfs, c) = cloud_open(store);
                c.batch(&format!("BEGIN; {} COMMIT;", load_sql(false, rows))).unwrap();
                cloud_settle(&c);
            }
            "duckdb-local" => {
                let _ = std::fs::remove_file(&duck_path);
                let c = duckdb::Connection::open(&duck_path).unwrap();
                c.execute_batch(&load_sql(true, rows)).unwrap();
                c.execute_batch("CHECKPOINT").unwrap();
            }
            "duckdb-s3-parquet" => {
                let c = duckdb::Connection::open_in_memory().unwrap();
                duck_s3_setup(&c);
                c.execute_batch(&load_sql(true, rows)).unwrap();
                c.execute_batch(&format!("COPY t TO '{}' (FORMAT parquet); COPY u TO '{}' (FORMAT parquet);", pq("t"), pq("u"))).unwrap();
            }
            other => panic!("unknown system {other}"),
        }
        println!("{{\"system\":\"{system}\",\"test\":\"load\",\"ms\":{:.1},\"peak_mib\":{:.1}}}", t.elapsed().as_secs_f64() * 1e3, peak_rss_mib());
        return;
    }

    let (_, sql) = *TESTS.iter().find(|(n, _)| *n == test).unwrap_or_else(|| panic!("unknown test {test}"));
    let mut _vfs = None;
    let c = match system.as_str() {
        "sqlite-local" => Conn::Lite(rusqlite::Connection::open(&lite_path).unwrap()),
        "cloud-s3" => {
            let (v, c) = cloud_open(s3_store(&bucket));
            _vfs = Some(v);
            c
        }
        "duckdb-local" => {
            let c = duckdb::Connection::open(&duck_path).unwrap();
            duck_settings(&c);
            Conn::Duck(c)
        }
        "duckdb-s3-parquet" => {
            let c = duckdb::Connection::open_in_memory().unwrap();
            duck_s3_setup(&c);
            duck_settings(&c);
            c.execute_batch(&format!("CREATE VIEW t AS SELECT * FROM '{}'; CREATE VIEW u AS SELECT * FROM '{}';", pq("t"), pq("u"))).unwrap();
            Conn::Duck(c)
        }
        other => panic!("unknown system {other}"),
    };
    let net0 = proxy_totals();
    let t = Instant::now();
    let res = match test.as_str() {
        "sort_all_rows" => c.ids(sql),
        "write_sorted_copy" => {
            let w = match system.as_str() {
                "duckdb-s3-parquet" => c.batch(&format!("COPY (SELECT * FROM t ORDER BY s) TO '{}' (FORMAT parquet);", pq("t_sorted"))),
                _ => c.batch("DROP TABLE IF EXISTS t_sorted; CREATE TABLE t_sorted AS SELECT * FROM t ORDER BY s;"),
            };
            w.map(|_| vec![])
        }
        _ => c.nums(sql),
    };
    let ms = t.elapsed().as_secs_f64() * 1e3;
    let net = match (net0, proxy_totals()) {
        (Some(a), Some(b)) => format!(",\"net_requests\":{},\"net_mib\":{:.1}", b.0 - a.0, (b.1 - a.1) as f64 / 1048576.0),
        _ => String::new(),
    };
    let peak = peak_rss_mib();
    // cloud-sqlite's own counters, for finding where work and memory go.
    let net = match &c {
        Conn::Lite(l) if system == "cloud-s3" => match l.query_row("PRAGMA cloudsqlite_stats", [], |r| r.get::<_, String>(0)) {
            Ok(st) => format!("{net},\"stats\":{st:?}"),
            Err(_) => net,
        },
        _ => net,
    };
    match res {
        Ok(v) => println!(
            "{{\"system\":\"{system}\",\"test\":\"{test}\",\"ok\":true,\"ms\":{ms:.1},\"peak_mib\":{peak:.1},\"result\":{:?}{net}}}",
            v
        ),
        Err(e) => println!(
            "{{\"system\":\"{system}\",\"test\":\"{test}\",\"ok\":false,\"ms\":{ms:.1},\"peak_mib\":{peak:.1},\"error\":{:?}{net}}}",
            e.chars().take(200).collect::<String>()
        ),
    }
    // The sorted copy is not kept: the next test starts from the same data.
    if test == "write_sorted_copy" && system != "duckdb-s3-parquet" {
        let _ = c.batch("DROP TABLE IF EXISTS t_sorted;");
        if system == "cloud-s3" {
            cloud_settle(&c);
        }
    }
}
