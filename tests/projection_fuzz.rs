//! Differential fuzz of projected pages: the same random schema changes,
//! writes and queries run on two databases in two buckets, one handing
//! queries projected pages and one not, and every result must match.
//!
//! Queries are stepped in the ways that could expose a projected page to a
//! statement that reads more columns: several statements stepped in turn,
//! statements run from inside a user function while another is running,
//! writes between the steps of a read, explicit transactions, temporary
//! tables with the same names as main ones, views, generated columns, and
//! columns added after rows were written.
//!
//!     PFUZZ_SEEDS=200 cargo test --release --test projection_fuzz -- --nocapture

mod common;
use common::Machine;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rusqlite::functions::FunctionFlags;
use rusqlite::types::Value;
use rusqlite::{Connection, Rows};

fn env(n: &str, d: u64) -> u64 {
    std::env::var(n).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

#[derive(Clone)]
struct Table {
    name: String,
    /// Plain columns (c0, c1, ...), including added ones.
    cols: Vec<String>,
    /// Generated columns.
    gcols: Vec<String>,
    rowid: bool,
}

struct Schema {
    tables: Vec<Table>,
    views: Vec<String>,
    temp: Vec<String>,
}

fn value(r: &mut StdRng) -> String {
    match r.random_range(0..12) {
        0 | 1 => "NULL".into(),
        2 => r.random_range(-3i64..4).to_string(),
        3 => r.random_range(-500i64..500).to_string(),
        4 => r.random::<i64>().to_string(),
        5 => format!("{:.3}", r.random_range(-1e6..1e6)),
        6 => format!("'s{}'", r.random_range(0..300)),
        7 => format!("printf('%.{}c','y')", r.random_range(0..60)),
        8 => format!("x'{}'", (0..r.random_range(0..20)).map(|_| format!("{:02x}", r.random::<u8>())).collect::<String>()),
        9 => format!("zeroblob({})", r.random_range(0..6000)),
        _ => format!("'{}'", r.random_range(0..10)),
    }
}

fn pick<'a, T>(r: &mut StdRng, v: &'a [T]) -> &'a T {
    &v[r.random_range(0..v.len())]
}

fn cols(r: &mut StdRng, t: &Table, max: usize) -> Vec<String> {
    let all: Vec<&String> = t.cols.iter().chain(t.gcols.iter()).collect();
    (0..r.random_range(1..=max)).map(|_| pick(r, &all).to_string()).collect()
}

fn cond(r: &mut StdRng, t: &Table) -> String {
    let c = cols(r, t, 1).remove(0);
    match r.random_range(0..7) {
        0 => format!("{c} IS NOT NULL"),
        1 => format!("{c} > {}", r.random_range(-100..100)),
        2 => format!("id % {} = {}", r.random_range(2..9), r.random_range(0..2)),
        3 => format!("{c} LIKE 's1%'"),
        4 => format!("id BETWEEN {} AND {}", r.random_range(0..100), r.random_range(50..400)),
        5 => format!("length({c}) > {}", r.random_range(0..30)),
        _ => "1".into(),
    }
}

fn create_table(r: &mut StdRng, name: &str) -> (Table, String) {
    let n = r.random_range(1..30);
    let cols: Vec<String> = (0..n).map(|i| format!("c{i}")).collect();
    let rowid = r.random_bool(0.85);
    let mut defs: Vec<String> = cols.clone();
    let mut gcols = vec![];
    if r.random_bool(0.4) {
        let kind = if r.random_bool(0.5) { "VIRTUAL" } else { "STORED" };
        let a = pick(r, &cols).clone();
        defs.push(format!("g0 AS ({a} || '-g') {kind}"));
        gcols.push("g0".to_string());
    }
    let sql = if rowid {
        format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, {})", defs.join(", "))
    } else {
        format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, {}) WITHOUT ROWID", defs.join(", "))
    };
    (Table { name: name.into(), cols, gcols, rowid }, sql)
}

fn insert(r: &mut StdRng, t: &Table) -> String {
    let n = r.random_range(1..80);
    let vals: Vec<String> = t.cols.iter().map(|_| value(r)).collect();
    // Vary values per row with the row number.
    let vals: Vec<String> = vals.iter().enumerate().map(|(i, v)| if i % 3 == 0 { format!("CASE WHEN x % 5 = 0 THEN NULL ELSE {v} END") } else if i % 3 == 1 { format!("{v} || x") } else { v.clone() }).collect();
    let id = if t.rowid { "NULL".to_string() } else { format!("(SELECT coalesce(max(id),0) FROM {}) + x", t.name) };
    format!(
        "INSERT INTO {}(id, {}) SELECT {id}, {} FROM (WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM s WHERE x<{n}) SELECT x FROM s)",
        t.name,
        t.cols.join(", "),
        vals.join(", ")
    )
}

fn write(r: &mut StdRng, s: &mut Schema) -> String {
    let t = pick(r, &s.tables).clone();
    match r.random_range(0..20) {
        0..=7 => insert(r, &t),
        8..=10 => {
            let c = pick(r, &t.cols).clone();
            format!("UPDATE {} SET {c} = {} WHERE {}", t.name, value(r), cond(r, &t))
        }
        11 => format!("DELETE FROM {} WHERE {}", t.name, cond(r, &t)),
        12 => {
            let i = s.tables.iter().position(|x| x.name == t.name).unwrap();
            let c = format!("c{}", t.cols.len());
            s.tables[i].cols.push(c.clone());
            format!("ALTER TABLE {} ADD COLUMN {c} DEFAULT {}", t.name, r.random_range(0..9))
        }
        13 => {
            let c = cols(r, &t, 3);
            format!("CREATE INDEX IF NOT EXISTS i{}_{} ON {}({})", t.name, r.random_range(0..4), t.name, c.join(", "))
        }
        14 => format!("DROP INDEX IF EXISTS i{}_{}", t.name, r.random_range(0..4)),
        15 => {
            let v = format!("v{}", r.random_range(0..3));
            if !s.views.contains(&v) {
                s.views.push(v.clone());
            }
            let c = cols(r, &t, 4);
            format!("DROP VIEW IF EXISTS {v}; CREATE VIEW {v} AS SELECT id, {} FROM {} WHERE {}", c.iter().enumerate().map(|(i, c)| format!("{c} AS x{i}")).collect::<Vec<_>>().join(", "), t.name, cond(r, &t))
        }
        16 => {
            // A temporary table hiding a main one, with other columns.
            s.temp.push(t.name.clone());
            format!("DROP TABLE IF EXISTS temp.{0}; CREATE TEMP TABLE {0}(id INTEGER PRIMARY KEY, {1}); INSERT INTO temp.{0}(id) VALUES(1),(2)", t.name, t.cols.iter().chain(t.gcols.iter()).map(|c| format!("{c} DEFAULT 'temp'")).collect::<Vec<_>>().join(", "))
        }
        17 if r.random_bool(0.5) => {
            let n = s.temp.pop().unwrap_or_else(|| t.name.clone());
            format!("DROP TABLE IF EXISTS temp.{n}")
        }
        17 => {
            // A temporary view hiding a main one, reading other columns.
            let v = format!("v{}", r.random_range(0..3));
            if !s.views.contains(&v) {
                s.views.push(v.clone());
            }
            let c = cols(r, &t, 4);
            if r.random_bool(0.3) {
                format!("DROP VIEW IF EXISTS temp.{v}")
            } else {
                format!("DROP VIEW IF EXISTS temp.{v}; CREATE TEMP VIEW {v} AS SELECT id, {} FROM main.{}", c.iter().enumerate().map(|(i, c)| format!("{c} AS x{i}")).collect::<Vec<_>>().join(", "), t.name)
            }
        }
        _ => format!("UPDATE {} SET {} = {} WHERE id IN (SELECT id FROM {} ORDER BY id DESC LIMIT 3)", t.name, pick(r, &t.cols), value(r), t.name),
    }
}

fn query(r: &mut StdRng, s: &Schema) -> String {
    let t = pick(r, &s.tables).clone();
    let u = pick(r, &s.tables).clone();
    let a = cols(r, &t, 4).join(", ");
    let b = cols(r, &u, 1).remove(0);
    let c1 = cols(r, &t, 1).remove(0);
    match r.random_range(0..24) {
        0 | 1 => format!("SELECT {a} FROM {} WHERE {} ORDER BY id", t.name, cond(r, &t)),
        2 => format!("SELECT count(*), sum(length({c1})), max({c1}) FROM {} WHERE {}", t.name, cond(r, &t)),
        3 => format!("SELECT t.id, {}, u.{b} FROM {} t JOIN {} u ON u.id = t.id % 50 ORDER BY 1, 3", cols(r, &t, 2).iter().map(|c| format!("t.{c}")).collect::<Vec<_>>().join(", "), t.name, u.name),
        4 => format!("SELECT id, {c1}, (SELECT {b} FROM {} WHERE {}.id = x.id + 1) FROM {} x ORDER BY id", u.name, u.name, t.name),
        5 => format!("WITH w AS (SELECT id, {a} FROM {} WHERE {}) SELECT * FROM w ORDER BY id", t.name, cond(r, &t)),
        6 => match s.views.get(r.random_range(0..s.views.len().max(1))) {
            Some(v) => format!("SELECT * FROM {v} ORDER BY id"),
            None => format!("SELECT {a} FROM {} ORDER BY id", t.name),
        },
        7 => format!("SELECT {c1}, count(*), group_concat(id) FROM (SELECT * FROM {} ORDER BY id) GROUP BY {c1} ORDER BY 1", t.name),
        8 => format!("SELECT id, {a} FROM {} WHERE id IN (SELECT id FROM {} WHERE {}) ORDER BY id", t.name, u.name, cond(r, &u)),
        9 => format!("SELECT id, {c1} FROM {} UNION ALL SELECT id, {b} FROM {} ORDER BY 1, 2", t.name, u.name),
        10 => format!("SELECT id, {c1}, row_number() OVER (ORDER BY {c1}, id) FROM {} ORDER BY id", t.name),
        11 => format!("SELECT typeof({c1}), length({c1}), quote({c1}) FROM {} ORDER BY id", t.name),
        12 => format!("SELECT rowid, * FROM {} ORDER BY id LIMIT {} OFFSET {}", t.name, r.random_range(1..20), r.random_range(0..50)),
        13 => format!("SELECT * FROM {} ORDER BY id", t.name),
        14 => format!("SELECT id, sub_{}(id) FROM {} WHERE id % 7 = 0 ORDER BY id", if r.random_bool(0.5) { "a" } else { "b" }, t.name),
        15 => format!("SELECT min({c1}), max(id) FROM {}", t.name),
        16 => format!("SELECT DISTINCT {c1} FROM {} ORDER BY 1", t.name),
        17 => format!("SELECT name FROM pragma_table_info('{}') ORDER BY cid", t.name),
        18 => format!("SELECT json_object('k', {c1}, 'id', id) FROM {} ORDER BY id", t.name),
        19 => format!("SELECT {c1} FROM {} NOT INDEXED WHERE {} ORDER BY id", t.name, cond(r, &t)),
        20 => format!("SELECT count(*) FROM {}", t.name),
        21 => format!("SELECT id FROM {} WHERE {c1} IS NULL ORDER BY id DESC", t.name),
        22 => format!("SELECT * FROM {} WHERE id = {}", t.name, r.random_range(1..200)),
        _ => format!("VALUES((SELECT {c1} FROM {} ORDER BY id LIMIT 1))", t.name),
    }
}

fn row(r: &rusqlite::Row) -> Vec<Value> {
    use rusqlite::types::ValueRef;
    (0..r.as_ref().column_count())
        .map(|i| match r.get_ref(i).unwrap() {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(x) => Value::Integer(x),
            ValueRef::Real(x) => Value::Real(x),
            // Text may not be UTF-8 (a blob concatenated with text).
            ValueRef::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned() + if std::str::from_utf8(t).is_ok() { "" } else { "<not utf8>" }),
            ValueRef::Blob(b) => Value::Blob(b.to_vec()),
        })
        .collect()
}

fn add_functions(c: &Connection) {
    // sub_a(id): a nested query reading other columns of the same tables.
    for (name, sql) in [("sub_a", "SELECT group_concat(quote(c0)) FROM t0 WHERE id <= ?1"), ("sub_b", "SELECT sum(length(c1)) FROM t1 WHERE id >= ?1")] {
        c.create_scalar_function(name, 1, FunctionFlags::SQLITE_UTF8, move |ctx| {
            let id: i64 = ctx.get(0)?;
            let db = unsafe { ctx.get_connection()? };
            db.query_row(sql, [id], |r| r.get::<_, Value>(0)).or(Ok(Value::Null))
        })
        .unwrap();
    }
}

/// Run `f` on both connections; results must match.
fn both<T: PartialEq + std::fmt::Debug>(a: &Connection, b: &Connection, what: &str, f: impl Fn(&Connection) -> T) -> T {
    let x = f(a);
    let y = f(b);
    if x != y {
        let (xs, ys) = (format!("{x:#?}"), format!("{y:#?}"));
        let (xl, yl): (Vec<&str>, Vec<&str>) = (xs.lines().collect(), ys.lines().collect());
        let i = xl.iter().zip(&yl).position(|(p, q)| p != q).unwrap_or(xl.len().min(yl.len()));
        let lo = i.saturating_sub(12);
        panic!(
            "results differ\n{what}\n--- projected, from line {lo}:\n{}\n--- whole pages:\n{}",
            xl[lo..(i + 4).min(xl.len())].join("\n"),
            yl[lo..(i + 4).min(yl.len())].join("\n")
        );
    }
    x
}

fn run_sql(c: &Connection, sql: &str) -> Result<Vec<Vec<Value>>, String> {
    let mut out = vec![];
    for one in sql.split("; ") {
        let mut st = c.prepare(one).map_err(|e| e.to_string())?;
        let mut rows = st.query([]).map_err(|e| e.to_string())?;
        loop {
            match rows.next() {
                Ok(Some(r)) => out.push(row(r)),
                Ok(None) => break,
                Err(e) => return Err(e.to_string()),
            }
        }
    }
    Ok(out)
}

fn step(rows: &mut Rows) -> Result<Option<Vec<Value>>, String> {
    rows.next().map(|o| o.map(row)).map_err(|e| e.to_string())
}

fn stat(c: &Connection, name: &str) -> u64 {
    let s: String = c.query_row("PRAGMA cloudsqlite_stats", [], |r| r.get(0)).unwrap();
    s.split(' ').find_map(|kv| kv.strip_prefix(&format!("{name}="))).unwrap().parse().unwrap()
}

#[test]
fn projected_pages_change_no_result() {
    let seeds = env("PFUZZ_SEEDS", 12);
    let steps = env("PFUZZ_STEPS", 150);
    let mut projected = 0;
    let mut grouped = 0;
    let mut in_runs = 0;
    let mut queries = 0;
    for seed in 0..seeds {
        let mut r = StdRng::seed_from_u64(seed);
        let small = r.random_bool(0.5);
        // Small groups: tables of a few hundred rows get many, laid out in
        // runs.
        let group = [8 << 10, 32 << 10, 1 << 20][r.random_range(0..3)];
        // A small budget prepares little ahead of a scan.
        let memory = [8 << 20, 32 << 20, 256 << 20][r.random_range(0..3)];
        let ma = Machine::new(common::mem(), |c| {
            c.set_memory_bytes(memory);
            c.group_bytes = group;
            if small {
                c.mem_cache_bytes = 256 << 10;
            }
        });
        let mb = Machine::new(common::mem(), |c| {
            c.set_memory_bytes(memory);
            c.project_columns = false;
            c.group_bytes = group;
            if small {
                c.mem_cache_bytes = 256 << 10;
            }
        });
        let a = ma.open("f");
        let b = mb.open("f");
        if r.random_bool(0.5) {
            // A small SQLite page cache makes SQLite re-read pages often.
            both(&a, &b, "cache", |c| c.execute_batch("PRAGMA cache_size = 5").unwrap());
        }
        add_functions(&a);
        add_functions(&b);
        let mut s = Schema { tables: vec![], views: vec![], temp: vec![] };
        for i in 0..3 {
            let (t, sql) = create_table(&mut r, &format!("t{i}"));
            both(&a, &b, &sql, |c| c.execute_batch(&sql).unwrap());
            for _ in 0..r.random_range(1..4) {
                let q = insert(&mut r, &t);
                both(&a, &b, &q, |c| c.execute_batch(&q).unwrap());
            }
            s.tables.push(t);
        }
        // sub_a / sub_b read t0.c0 and t1.c1.
        for step_no in 0..steps {
            let what = format!("seed {seed} step {step_no}");
            if std::env::var("PFUZZ_CHECK").is_ok() {
                both(&a, &b, &format!("{what}: dump"), |c| common::dump(c).unwrap());
            }
            match r.random_range(0..10) {
                0..=2 => {
                    let w = write(&mut r, &mut s);
                    let _ = both(&a, &b, &format!("{what}: {w}"), |c| run_sql(c, &w).map(|_| ()));
                }
                3..=5 => {
                    let q = query(&mut r, &s);
                    queries += 1;
                    let _ = both(&a, &b, &format!("{what}: {q}"), |c| run_sql(c, &q));
                }
                6 | 7 => {
                    // Two or three queries stepped in turn, with writes in
                    // between some steps.
                    let qs: Vec<String> = (0..r.random_range(2..4)).map(|_| query(&mut r, &s)).collect();
                    let plan: Vec<(usize, Option<String>)> = (0..r.random_range(5..60))
                        .map(|_| (r.random_range(0..qs.len()), if r.random_bool(0.08) { Some(write(&mut r, &mut s)) } else { None }))
                        .collect();
                    queries += qs.len();
                    let in_txn = r.random_bool(0.3);
                    both(&a, &b, &format!("{what}: interleaved {qs:?} {plan:?}"), |c| {
                        if in_txn {
                            c.execute_batch("BEGIN").unwrap();
                        }
                        let mut sts: Vec<_> = qs.iter().map(|q| c.prepare(q).map_err(|e| e.to_string())).collect();
                        let mut rows: Vec<Option<Rows>> = sts.iter_mut().map(|s| s.as_mut().ok().map(|s| s.query([]).unwrap())).collect();
                        let mut out = vec![];
                        for (i, w) in &plan {
                            if let Some(rs) = rows[*i].as_mut() {
                                out.push(format!("{i}: {:?}", step(rs)));
                            }
                            if let Some(w) = w {
                                out.push(format!("w: {:?}", run_sql(c, w).map(|_| ())));
                            }
                        }
                        drop(rows);
                        drop(sts);
                        if in_txn {
                            out.push(format!("commit: {:?}", c.execute_batch("COMMIT").map_err(|e| e.to_string())));
                        }
                        out
                    });
                }
                8 => {
                    let q = query(&mut r, &s);
                    queries += 1;
                    let _ = both(&a, &b, &format!("{what}: txn {q}"), |c| {
                        c.execute_batch("BEGIN").unwrap();
                        let x = run_sql(c, &q);
                        c.execute_batch("COMMIT").unwrap();
                        x
                    });
                }
                _ if r.random_bool(0.5) => {
                    both(&a, &b, "integrity", |c| c.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap());
                }
                _ => {
                    // Merge: leaves of large tables move into column groups
                    // (the database without projection gets the same).
                    for c in [&a, &b] {
                        c.execute_batch("PRAGMA cloudsqlite_checkpoint").unwrap();
                        c.query_row("PRAGMA cloudsqlite_gc = 0", [], |r| r.get::<_, String>(0)).unwrap();
                    }
                }
            }
        }
        projected += stat(&a, "projected_pages");
        grouped += stat(&a, "grouped_pages");
        in_runs += stat(&a, "run_pages");
        assert_eq!(stat(&b, "projected_pages"), 0);
    }
    eprintln!("{queries} queries, {projected} projected pages, {grouped} pages written in column groups ({in_runs} in runs)");
    assert!(projected > 0);
    assert!(grouped > 0);
    assert!(in_runs > 0, "no column group was laid out in a run");
}
