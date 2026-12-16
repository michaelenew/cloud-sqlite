//! Differential fuzzing: random SQL runs against cloudsqlite and against
//! stock in-memory SQLite; results and full contents must agree.
//!
//! Along the way the store injects failures (requests that fail, and
//! requests that succeed but report failure), the process "crashes"
//! mid-transaction, and the database is reopened on fresh machines.
//!
//! FUZZ_SEEDS=n FUZZ_BLOCKS=m FUZZ_SEED0=s cargo test --release --test fuzz

mod common;
use cloudsqlite::store::{Faults, MemStore};
use cloudsqlite::{Config, IOERR_CONFLICT, IOERR_IN_DOUBT};
use common::*;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rusqlite::Connection;
use std::sync::Arc;

fn env(name: &str, d: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

#[derive(Clone, Copy)]
struct Tweak {
    write_buffer: usize,
    cache: usize,
    read_ahead: usize,
    ckpt_entries: u32,
    ckpt_pages: usize,
    compression: i32,
    scratch: usize,
    group: usize,
    memory: usize,
}

impl Tweak {
    fn random(r: &mut StdRng) -> Tweak {
        Tweak {
            write_buffer: [64 << 10, 1 << 20, 64 << 20][r.random_range(0..3)],
            cache: [128 << 10, 8 << 20][r.random_range(0..2)],
            read_ahead: [0, 64 << 10, 1 << 20][r.random_range(0..3)],
            ckpt_entries: [2, 7, 64][r.random_range(0..3)],
            ckpt_pages: [40, 5000][r.random_range(0..2)],
            compression: r.random_range(0..2),
            scratch: [256 << 10, 8 << 20][r.random_range(0..2)],
            group: [8 << 10, 64 << 10, 1 << 20][r.random_range(0..3)],
            memory: [8 << 20, 32 << 20, 256 << 20][r.random_range(0..3)],
        }
    }
    fn apply(self, c: &mut Config) {
        // The whole budget first (it sets everything below, thread counts
        // and shares included), then the extremes tried one by one.
        c.set_memory_bytes(self.memory);
        c.write_buffer_bytes = self.write_buffer;
        c.segment_bytes = self.write_buffer.max(256 << 10);
        c.mem_cache_bytes = self.cache;
        c.read_ahead_bytes = self.read_ahead;
        c.checkpoint_log_entries = self.ckpt_entries;
        c.checkpoint_pages = self.ckpt_pages;
        c.compression_level = self.compression;
        c.scratch_mem_bytes = self.scratch;
        c.group_bytes = self.group;
        c.commit_retries = 2;
    }
}

enum Outcome {
    Ok,
    SqlErr(String),
    Io(i32),
}

fn run(c: &Connection, sql: &str) -> Outcome {
    match c.execute_batch(sql) {
        Ok(()) => Outcome::Ok,
        Err(rusqlite::Error::SqliteFailure(e, msg)) if e.code == rusqlite::ErrorCode::SystemIoFailure => {
            let _ = msg;
            Outcome::Io(e.extended_code)
        }
        Err(e) => Outcome::SqlErr(e.to_string()),
    }
}

fn cte(n: u32) -> String {
    format!("(WITH RECURSIVE c(value) AS (SELECT 1 UNION ALL SELECT value+1 FROM c WHERE value<{n}) SELECT value FROM c)")
}

fn hex(r: &mut StdRng, n: usize) -> String {
    let mut s = String::with_capacity(n * 2 + 3);
    s.push_str("x'");
    for _ in 0..n {
        s.push_str(&format!("{:02x}", r.random::<u8>()));
    }
    s.push('\'');
    s
}

fn statement(r: &mut StdRng) -> String {
    match r.random_range(0..100) {
        0..=24 => {
            let id = if r.random_bool(0.3) { r.random_range(1..3000).to_string() } else { "NULL".into() };
            let b = match r.random_range(0..4) {
                0 => "NULL".to_string(),
                1 => format!("zeroblob({})", r.random_range(0..30000)),
                2 => {
                    let n = r.random_range(0..400);
                    hex(r, n)
                }
                _ => format!("printf('%.{}c', 'q')", r.random_range(0..20000)),
            };
            let (k, sv) = (r.random_range(0..1000), r.random_range(0..100000));
            format!("INSERT OR REPLACE INTO a(id,k,s,b) VALUES({id},{k},'s{sv}',{b})")
        }
        25..=29 => format!(
            "INSERT INTO a(k,s,b) SELECT (value*{}) % 1000, 'bulk'||value, zeroblob(value % {}) FROM {}",
            r.random_range(1..50),
            r.random_range(1..3000),
            cte(r.random_range(1..4000))
        ),
        30..=44 => {
            let lo = r.random_range(0..1000);
            format!("UPDATE a SET s = s||'u', b = CASE WHEN b IS NULL THEN zeroblob({}) ELSE substr(b, 1, {}) END WHERE k BETWEEN {lo} AND {}", r.random_range(0..5000), r.random_range(0..9000), lo + r.random_range(0..200))
        }
        45..=54 => format!("DELETE FROM a WHERE id % {} = {}", r.random_range(2..20), r.random_range(0..2)),
        55..=59 => format!("DELETE FROM a WHERE k > {}", r.random_range(500..1000)),
        60..=74 => {
            let x = r.random_range(0..500);
            let n = r.random_range(0..60);
            format!("INSERT OR REPLACE INTO w VALUES('{x}', {})", hex(r, n))
        }
        75..=79 => format!("DELETE FROM w WHERE x < '{}'", r.random_range(0..500)),
        80..=83 => "CREATE INDEX IF NOT EXISTS a_s ON a(s)".into(),
        84..=86 => "DROP INDEX IF EXISTS a_s".into(),
        87..=90 => format!("INSERT INTO a(id,k) VALUES({}, 1)", r.random_range(1..50)), // may hit PRIMARY KEY conflicts
        91..=94 => "UPDATE w SET y = NULL WHERE x LIKE '1%'".into(),
        _ => format!("INSERT INTO w SELECT 'z'||value, value FROM {}", cte(r.random_range(1..300))), // may conflict
    }
}

struct Run {
    seed: u64,
    r: StdRng,
    store: Arc<MemStore>,
    tweak: Tweak,
    faults: Faults,
    machine: Machine,
    ours: Connection,
    reference: Connection,
    small_cache: bool,
    wal: bool,
    /// Replaced machines, kept alive while a reader opened on one may still
    /// be holding a transaction.
    old: Vec<Machine>,
    stats: [u64; 10],
}

impl Run {
    fn new(seed: u64) -> Run {
        let mut r = StdRng::seed_from_u64(seed);
        let store = MemStore::with_seed(seed);
        let tweak = Tweak::random(&mut r);
        let faults = match r.random_range(0..10) {
            0..=4 => Faults { latency: Default::default(), get_error: 0.004, put_error: 0.03, put_ambiguous: 0.03 },
            // Harsh: most puts fail, forcing commits whose outcome is unknown.
            5..=6 => Faults { latency: Default::default(), get_error: 0.002, put_error: 0.5, put_ambiguous: 0.3 },
            _ => Faults::default(),
        };
        let machine = Machine::new(store.clone(), |c| tweak.apply(c));
        let ours = machine.open("f");
        let reference = Connection::open_in_memory().unwrap();
        let ps = [1024, 4096, 8192, 65536][r.random_range(0..4)];
        let small_cache = r.random_bool(0.5);
        // WAL mode on even seeds (FUZZ_WAL=0/1 forces it off/on).
        let wal = match std::env::var("FUZZ_WAL").ok().as_deref() {
            Some("0") => false,
            Some("1") => true,
            _ => seed % 2 == 0,
        };
        let mut run = Run { seed, r, store, tweak, faults, machine, ours, reference, small_cache, wal, old: vec![], stats: [0; 10] };
        let jm = if wal { "PRAGMA journal_mode=WAL;" } else { "" };
        let schema = format!(
            "PRAGMA page_size={ps}; {jm} CREATE TABLE a(id INTEGER PRIMARY KEY, k INTEGER, s TEXT, b BLOB); CREATE INDEX a_k ON a(k); \
             CREATE TABLE w(x TEXT PRIMARY KEY, y) WITHOUT ROWID;"
        );
        run.ours.execute_batch(&schema).unwrap();
        run.reference.execute_batch(&schema).unwrap();
        run.setup_conn();
        run
    }

    fn setup_conn(&mut self) {
        let pragmas = if self.small_cache { "PRAGMA cache_size=10;" } else { "" };
        self.ours.execute_batch(pragmas).unwrap();
        self.reference.execute_batch(pragmas).unwrap();
    }

    fn faults_on(&self) {
        if std::env::var("FUZZ_NOFAULTS").is_ok() {
            return;
        }
        self.store.set_faults(self.faults.clone());
    }
    fn faults_off(&self) {
        self.store.set_faults(Faults::default());
    }

    /// A brand-new machine (a restart, or a different host).
    fn restart(&mut self) {
        self.faults_off();
        let t = self.tweak;
        let m = std::mem::replace(&mut self.machine, Machine::new(self.store.clone(), |c| t.apply(c)));
        self.old.push(m);
        self.ours = self.machine.open("f");
        self.setup_conn();
    }

    fn check(&mut self, what: &str) {
        self.faults_off();
        let a = dump(&self.ours).unwrap();
        let b = dump(&self.reference).unwrap();
        assert!(a == b, "seed {}: {what}: contents differ\nours {} rows, ref {} rows\nfirst diff: {:?}", self.seed, a.len(), b.len(), a.iter().zip(&b).find(|(x, y)| x != y));
        // And a fresh machine must see the same.
        let m = Machine::new(self.store.clone(), |c| self.tweak.apply(c));
        let fresh = m.open("f");
        let c = dump(&fresh).unwrap();
        assert!(c == b, "seed {}: {what}: fresh machine differs", self.seed);
    }

    fn block(&mut self) {
        let n = self.r.random_range(1..8);
        let mut stmts: Vec<String> = (0..n).map(|_| statement(&mut self.r)).collect();
        if self.r.random_bool(0.2) {
            let at = self.r.random_range(0..stmts.len());
            stmts.insert(at, "SAVEPOINT sp".into());
            stmts.push(if self.r.random_bool(0.5) { "ROLLBACK TO sp".into() } else { "RELEASE sp".into() });
        }
        let end = match self.r.random_range(0..10) {
            0..=1 => "ROLLBACK",
            2 => "CRASH",
            _ => "COMMIT",
        };
        self.faults_on();
        assert!(matches!(run(&self.reference, "BEGIN"), Outcome::Ok));
        match run(&self.ours, "BEGIN") {
            Outcome::Ok => {}
            o => panic!("seed {}: BEGIN failed: {}", self.seed, desc(&o)),
        }
        for s in &stmts {
            let a = run(&self.ours, s);
            if let Outcome::Io(code) = a {
                // An injected store failure: abandon the transaction on both.
                self.stats[0] += 1;
                let _ = code;
                let _ = run(&self.ours, "ROLLBACK");
                let _ = run(&self.reference, "ROLLBACK");
                return;
            }
            let b = run(&self.reference, s);
            match (&a, &b) {
                (Outcome::Ok, Outcome::Ok) => {}
                (Outcome::SqlErr(x), Outcome::SqlErr(y)) if x == y => {}
                _ => panic!("seed {}: `{}` ours={} ref={}", self.seed, &s[..s.len().min(200)], desc(&a), desc(&b)),
            }
            if s == "ROLLBACK TO sp" || s == "RELEASE sp" {
                // Statement already applied on both.
            }
        }
        match end {
            "ROLLBACK" => {
                let _ = run(&self.ours, "ROLLBACK");
                let _ = run(&self.reference, "ROLLBACK");
            }
            "CRASH" => {
                // The process dies mid-transaction: nothing of it may survive.
                let _ = run(&self.reference, "ROLLBACK");
                self.stats[1] += 1;
                self.restart();
            }
            _ => match run(&self.ours, "COMMIT") {
                Outcome::Ok => {
                    assert!(matches!(run(&self.reference, "COMMIT"), Outcome::Ok));
                    self.stats[2] += 1;
                }
                Outcome::Io(code) if code == IOERR_IN_DOUBT => {
                    // Unknown outcome: find out which state the bucket holds.
                    self.stats[3] += 1;
                    let _ = run(&self.ours, "ROLLBACK");
                    let _ = run(&self.reference, "ROLLBACK");
                    self.faults_off();
                    let m = Machine::new(self.store.clone(), |c| self.tweak.apply(c));
                    let now = dump(&m.open("f")).unwrap();
                    if now != dump(&self.reference).unwrap() {
                        self.stats[4] += 1;
                        assert!(matches!(run(&self.reference, "BEGIN"), Outcome::Ok));
                        for s in &stmts {
                            let _ = run(&self.reference, s);
                        }
                        assert!(matches!(run(&self.reference, "COMMIT"), Outcome::Ok));
                        assert!(now == dump(&self.reference).unwrap(), "seed {}: in-doubt commit left neither state", self.seed);
                    }
                }
                Outcome::Io(code) => {
                    assert_ne!(code, IOERR_CONFLICT, "seed {}: conflict with a single writer", self.seed);
                    // Failed before the commit point: definitely not applied.
                    self.stats[5] += 1;
                    let _ = run(&self.ours, "ROLLBACK");
                    let _ = run(&self.reference, "ROLLBACK");
                }
                o => panic!("seed {}: COMMIT: {}", self.seed, desc(&o)),
            },
        }
    }
}

fn desc(o: &Outcome) -> String {
    match o {
        Outcome::Ok => "ok".into(),
        Outcome::SqlErr(e) => format!("error: {e}"),
        Outcome::Io(c) => format!("io error {c}"),
    }
}

#[test]
fn differential_fuzz() {
    let seeds = env("FUZZ_SEEDS", 24);
    let blocks = env("FUZZ_BLOCKS", 40);
    let seed0 = env("FUZZ_SEED0", 1);
    let mut total = [0u64; 10];
    for seed in seed0..seed0 + seeds {
        let mut run = Run::new(seed);
        // Sometimes a second machine holds a read transaction open across
        // several blocks (and garbage collections): it must keep seeing
        // exactly its snapshot.
        // In WAL mode the reader is sometimes on the writer's own machine
        // (`None`): it must then keep its snapshot while the writer commits.
        let mut held: Option<(Option<Machine>, Connection, Vec<String>, u64)> = None;
        for i in 0..blocks {
            if held.is_none() && run.r.random_bool(0.1) {
                run.faults_off();
                let t = run.tweak;
                let (m, c) = if run.wal && run.r.random_bool(0.5) {
                    (None, run.machine.open("f"))
                } else {
                    let m = Machine::new(run.store.clone(), |c| t.apply(c));
                    let c = m.open("f");
                    (Some(m), c)
                };
                if run.small_cache {
                    c.execute_batch("PRAGMA cache_size=10").unwrap();
                }
                c.execute_batch("BEGIN").unwrap();
                let snap = dump(&c).unwrap();
                let want = dump(&run.reference).unwrap();
                if snap != want {
                    let v1: String = run.ours.query_row("PRAGMA cloudsqlite_version", [], |r| r.get(0)).unwrap();
                    let v2: String = c.query_row("PRAGMA cloudsqlite_version", [], |r| r.get(0)).unwrap();
                    let logs: Vec<String> = run.store.keys().into_iter().filter(|k| k.contains("/log/")).collect();
                    let ours_rows = dump(&run.ours).unwrap().len();
                    eprintln!("mismatch: ours version {v1} rows {ours_rows}, reader version {v2}, last logs {:?}", &logs[logs.len().saturating_sub(3)..]);
                }
                assert!(snap == want, "seed {seed} block {i}: second reader (same machine: {}) sees a different state: {} vs {} rows, first diff {:?}", m.is_none(), snap.len(), want.len(), snap.iter().zip(&want).find(|(x, y)| x != y));
                held = Some((m, c, snap, i + run.r.random_range(2..12)));
            }
            if let Some((_, c, snap, until)) = &held
                && i >= *until
            {
                run.faults_off();
                assert!(dump(c).unwrap() == *snap, "seed {seed}: held read transaction changed or lost data");
                c.execute_batch("COMMIT").unwrap();
                run.stats[8] += 1;
                if held.as_ref().unwrap().0.is_none() {
                    run.stats[9] += 1;
                }
                held = None;
                run.old.clear();
            }
            run.block();
            if run.r.random_bool(0.12) {
                // Garbage collection with no retention at all, sometimes
                // while the store is failing requests.
                if run.r.random_bool(0.5) {
                    run.faults_on();
                }
                if let Ok(r) = run.ours.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get::<_, String>(0)) {
                    run.stats[6] += 1;
                    let n: u64 = r.split(' ').next().and_then(|x| x.strip_prefix("deleted=")).and_then(|x| x.parse().ok()).unwrap_or(0);
                    run.stats[7] += n;
                }
                run.faults_off();
            }
            if i % 10 == 9 {
                run.check(&format!("after block {i}"));
                if run.r.random_bool(0.3) {
                    run.restart();
                }
                if run.r.random_bool(0.2) {
                    run.faults_off();
                    let a = run.ours.execute_batch("VACUUM");
                    if a.is_ok() {
                        run.reference.execute_batch("VACUUM").unwrap();
                    }
                }
            }
        }
        run.check("end");
        for i in 0..10 {
            total[i] += run.stats[i];
        }
        eprintln!(
            "seed {seed}: ok (store: {} objects, {} KiB)",
            run.store.keys().len(),
            run.store.total_bytes() / 1024
        );
    }
    eprintln!(
        "totals: aborted-by-injected-fault={} crashes={} commits={} in-doubt={} (of which landed={}) failed-commits={} gc-runs={} objects-collected={} held-reads-verified={} (same-machine WAL reads={})",
        total[0], total[1], total[2], total[3], total[4], total[5], total[6], total[7], total[8], total[9]
    );
}
