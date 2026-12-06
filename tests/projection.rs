//! Projected pages, checked by SQLite itself: write a database with plain
//! SQLite, rewrite one table's leaf pages to keep only some columns, and
//! check that SQLite reads the kept columns unchanged and the others as NULL.

use cloudsqlite::colgroup;
use cloudsqlite::projection::{interior_children, project_leaf, TABLE_LEAF};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rusqlite::Connection;
use rusqlite::types::Value;

fn value(r: &mut StdRng) -> String {
    match r.random_range(0..10) {
        0 => "NULL".into(),
        1 => r.random_range(-2i64..3).to_string(),
        2 => r.random_range(-200i64..200).to_string(),
        3 => r.random::<i64>().to_string(),
        4 => format!("{}", r.random_range(-1e9..1e9)),
        5 => format!("'t{}'", r.random_range(0..100000)),
        6 => format!("printf('%.{}c','x')", r.random_range(0..40)),
        7 => format!("randomblob({})", r.random_range(0..30)),
        8 => format!("zeroblob({})", r.random_range(0..3000)), // may overflow
        _ => (r.random_range(0..1u64 << 40)).to_string(),
    }
}

fn pages_of(file: &[u8], ps: usize, root: u32) -> Vec<u32> {
    let mut out = vec![];
    let mut todo = vec![root];
    while let Some(p) = todo.pop() {
        out.push(p);
        let page = &file[(p as usize - 1) * ps..p as usize * ps];
        if let Some(c) = interior_children(page) {
            todo.extend(c);
        }
    }
    out
}

fn rows(c: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut s = c.prepare(sql).unwrap();
    let n = s.column_count();
    s.query_map([], |r| (0..n).map(|i| r.get::<_, Value>(i)).collect()).unwrap().map(|r| r.unwrap()).collect()
}

#[test]
fn projected_pages_read_back() {
    let dir = std::env::temp_dir().join(format!("cloudsqlite-proj-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let seeds: u64 = std::env::var("PROJ_SEEDS").ok().and_then(|v| v.parse().ok()).unwrap_or(40);
    let mut projected_pages = 0;
    for seed in 0..seeds {
        let mut r = StdRng::seed_from_u64(seed);
        let ps = [512usize, 1024, 4096, 65536][r.random_range(0..4)];
        let reserve = [0u8, 0, 8, 32][r.random_range(0..4)];
        let ncol = r.random_range(1..60);
        let path = dir.join(format!("{seed}.db"));
        let _ = std::fs::remove_file(&path);
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(&format!("PRAGMA page_size={ps}; PRAGMA journal_mode=DELETE;")).unwrap();
            if reserve > 0 {
                let mut n = reserve as i32;
                unsafe {
                    libsqlite3_sys::sqlite3_file_control(c.handle(), c"main".as_ptr(), libsqlite3_sys::SQLITE_FCNTL_RESERVE_BYTES, &mut n as *mut i32 as *mut _);
                }
            }
            let cols: Vec<String> = (0..ncol).map(|i| format!("c{i}")).collect();
            c.execute_batch(&format!("CREATE TABLE t(id INTEGER PRIMARY KEY, {})", cols.join(","))).unwrap();
            for _ in 0..r.random_range(1..400) {
                let vals: Vec<String> = (0..ncol).map(|_| value(&mut r)).collect();
                // Some rows are shorter: columns added later read as NULL.
                c.execute(&format!("INSERT INTO t VALUES(NULL, {})", vals.join(",")), []).unwrap();
            }
            if r.random_bool(0.3) {
                c.execute_batch(&format!("DELETE FROM t WHERE id % {} = 0", r.random_range(2..5))).unwrap();
            }
        }
        let keep: Vec<bool> = (0..=ncol).map(|i| i > 0 && r.random_bool(0.3)).collect();
        let orig = std::fs::read(&path).unwrap();
        let root: u32 = Connection::open(&path).unwrap().query_row("SELECT rootpage FROM sqlite_schema WHERE name='t'", [], |x| x.get(0)).unwrap();
        let usable = ps - orig[20] as usize;
        let mut copy = orig.clone();
        for p in pages_of(&orig, ps, root) {
            let at = (p as usize - 1) * ps;
            let page = &orig[at..at + ps];
            if page[0] == TABLE_LEAF {
                let q = project_leaf(page, usable, &keep).expect("well-formed leaf");
                copy[at..at + ps].copy_from_slice(&q);
                projected_pages += 1;
            }
        }
        let ppath = dir.join(format!("{seed}-p.db"));
        std::fs::write(&ppath, &copy).unwrap();
        let a = Connection::open(&path).unwrap();
        let b = Connection::open(&ppath).unwrap();
        b.execute_batch("PRAGMA cell_size_check=ON").unwrap();
        let kept: Vec<String> = (1..=ncol).filter(|&i| keep[i]).map(|i| format!("c{}", i - 1)).collect();
        let dropped: Vec<String> = (1..=ncol).filter(|&i| !keep[i]).map(|i| format!("c{}", i - 1)).collect();
        let sel = if kept.is_empty() { "id".to_string() } else { format!("id, {}", kept.join(",")) };
        for q in [format!("SELECT {sel} FROM t ORDER BY id"), format!("SELECT {sel} FROM t ORDER BY id DESC"), "SELECT count(*) FROM t".into()] {
            assert_eq!(rows(&a, &q), rows(&b, &q), "seed {seed} page {ps} reserve {reserve}: {q}");
        }
        // Lookups by key.
        for id in 0..20 {
            let q = format!("SELECT {sel} FROM t WHERE id = {}", id * 7 + 1);
            assert_eq!(rows(&a, &q), rows(&b, &q), "seed {seed}: {q}");
        }
        // Dropped columns read as NULL, except in cells kept whole because
        // they spill to overflow pages.
        if !dropped.is_empty() {
            let q = format!("SELECT {} FROM t ORDER BY id", dropped.join(","));
            for (x, y) in rows(&a, &q).iter().zip(rows(&b, &q)) {
                assert!(y.iter().all(|v| *v == Value::Null) || *x == y, "seed {seed}: dropped columns still read");
            }
        }
        let _ = std::fs::remove_file(&path);
        {
            let c = Connection::open(&path).unwrap();
            c.execute_batch(&format!("PRAGMA page_size={ps}; PRAGMA journal_mode=DELETE;")).unwrap();
            if reserve > 0 {
                let mut n = reserve as i32;
                unsafe {
                    libsqlite3_sys::sqlite3_file_control(c.handle(), c"main".as_ptr(), libsqlite3_sys::SQLITE_FCNTL_RESERVE_BYTES, &mut n as *mut i32 as *mut _);
                }
            }
            let cols: Vec<String> = (0..ncol).map(|i| format!("c{i}")).collect();
            c.execute_batch(&format!("CREATE TABLE t(id INTEGER PRIMARY KEY, {})", cols.join(","))).unwrap();
            for _ in 0..r.random_range(1..400) {
                let vals: Vec<String> = (0..ncol).map(|_| value(&mut r)).collect();
                // Some rows are shorter: columns added later read as NULL.
                c.execute(&format!("INSERT INTO t VALUES(NULL, {})", vals.join(",")), []).unwrap();
            }
            if r.random_bool(0.3) {
                c.execute_batch(&format!("DELETE FROM t WHERE id % {} = 0", r.random_range(2..5))).unwrap();
            }
        }
        let keep: Vec<bool> = (0..=ncol).map(|i| i > 0 && r.random_bool(0.3)).collect();
        let orig = std::fs::read(&path).unwrap();
        let root: u32 = Connection::open(&path).unwrap().query_row("SELECT rootpage FROM sqlite_schema WHERE name='t'", [], |x| x.get(0)).unwrap();
        let usable = ps - orig[20] as usize;
        let mut copy = orig.clone();
        for p in pages_of(&orig, ps, root) {
            let at = (p as usize - 1) * ps;
            let page = &orig[at..at + ps];
            if page[0] == TABLE_LEAF {
                let q = project_leaf(page, usable, &keep).expect("well-formed leaf");
                copy[at..at + ps].copy_from_slice(&q);
                projected_pages += 1;
            }
        }
        let ppath = dir.join(format!("{seed}-p.db"));
        std::fs::write(&ppath, &copy).unwrap();
        let a = Connection::open(&path).unwrap();
        let b = Connection::open(&ppath).unwrap();
        b.execute_batch("PRAGMA cell_size_check=ON").unwrap();
        let kept: Vec<String> = (1..=ncol).filter(|&i| keep[i]).map(|i| format!("c{}", i - 1)).collect();
        let dropped: Vec<String> = (1..=ncol).filter(|&i| !keep[i]).map(|i| format!("c{}", i - 1)).collect();
        let sel = if kept.is_empty() { "id".to_string() } else { format!("id, {}", kept.join(",")) };
        for q in [format!("SELECT {sel} FROM t ORDER BY id"), format!("SELECT {sel} FROM t ORDER BY id DESC"), "SELECT count(*) FROM t".into()] {
            assert_eq!(rows(&a, &q), rows(&b, &q), "seed {seed} page {ps} reserve {reserve}: {q}");
        }
        // Lookups by key.
        for id in 0..20 {
            let q = format!("SELECT {sel} FROM t WHERE id = {}", id * 7 + 1);
            assert_eq!(rows(&a, &q), rows(&b, &q), "seed {seed}: {q}");
        }
        // Dropped columns read as NULL, except in cells kept whole because
        // they spill to overflow pages.
        if !dropped.is_empty() {
            let q = format!("SELECT count(*) FROM t WHERE coalesce({}) IS NOT NULL", dropped.iter().map(|c| c.as_str()).chain(["NULL"]).collect::<Vec<_>>().join(","));
            let n: i64 = b.query_row(&q, [], |x| x.get(0)).unwrap();
            let spilled: i64 = a.query_row(&format!("SELECT count(*) FROM dbstat WHERE name='t' AND pagetype='overflow'"), [], |x| x.get(0)).unwrap_or(0);
            if spilled == 0 {
                assert_eq!(n, 0, "seed {seed}: dropped columns still read");
            }
        }
        // The same leaves stored as column groups and rebuilt: whole, and
        // with only the kept columns fetched.
        let leaves: Vec<u32> = pages_of(&orig, ps, root).into_iter().filter(|p| orig[(*p as usize - 1) * ps] == TABLE_LEAF).collect();
        let mut whole = orig.clone();
        let mut part = orig.clone();
        for chunk in leaves.chunks(r.random_range(1..40)) {
            let pages: Vec<(u32, &[u8])> = chunk.iter().map(|p| (*p, &orig[(*p as usize - 1) * ps..*p as usize * ps])).collect();
            let (g, head_len) = colgroup::encode(&pages, usable, 3).expect("encodable");
            let head = colgroup::parse_head(&g[..head_len as usize]).unwrap();
            assert_eq!(head.head_len, head_len);
            for (p, page) in colgroup::decode_all(&g).unwrap() {
                whole[(p as usize - 1) * ps..p as usize * ps].copy_from_slice(&page);
            }
            let skel = colgroup::decode_part(&head.parts[0], &g[head.parts[0].off as usize..(head.parts[0].off + head.parts[0].stored) as usize]).unwrap();
            let cols: Vec<Option<Vec<u8>>> = head.parts[1..]
                .iter()
                .enumerate()
                .map(|(j, pt)| keep.get(j).copied().unwrap_or(false).then(|| colgroup::decode_part(pt, &g[pt.off as usize..(pt.off + pt.stored) as usize]).unwrap()))
                .collect();
            let refs: Vec<Option<&[u8]>> = cols.iter().map(|c| c.as_deref()).collect();
            for (p, page) in colgroup::build(&head, &skel, &refs, Some(&keep)).unwrap() {
                part[(p as usize - 1) * ps..p as usize * ps].copy_from_slice(&page);
            }
        }
        // The same groups laid out in runs give the same pages.
        let chunks: Vec<&[u32]> = leaves.chunks(r.random_range(1..40)).collect();
        for run in chunks.chunks(r.random_range(1..8)) {
            let enc: Vec<colgroup::Encoded> = run
                .iter()
                .map(|chunk| {
                    let pages: Vec<(u32, &[u8])> = chunk.iter().map(|p| (*p, &orig[(*p as usize - 1) * ps..*p as usize * ps])).collect();
                    colgroup::encode_parts(&pages, usable, 3).expect("encodable")
                })
                .collect();
            let (b, shares) = colgroup::lay_out_run(&enc).unwrap();
            let decoded = colgroup::decode_run(&b).unwrap();
            assert_eq!(decoded.len(), run.len());
            let own: u32 = shares.iter().map(|s| s.1).sum();
            assert!(own as usize <= b.len() && shares.windows(2).all(|w| w[1].0 >= w[0].0 + 256), "seed {seed}: run shares");
            for ((h, pages), (sh, _)) in decoded.iter().zip(&shares) {
                assert_eq!(h, sh);
                for (p, page) in pages {
                    let at = (*p as usize - 1) * ps;
                    assert_eq!(&whole[at..at + ps], &page[..], "seed {seed}: page {p} from a run");
                }
                // Projected, from the head and the kept parts only.
                let h = *h as usize;
                let head = colgroup::parse_head(&b[h..]).unwrap();
                assert!(head.run.is_some());
                let part_of = |pt: &colgroup::Part| colgroup::decode_part(pt, &b[h + pt.off as usize..h + (pt.off + pt.stored) as usize]).unwrap();
                let skel = part_of(&head.parts[0]);
                let cols: Vec<Option<Vec<u8>>> = head.parts[1..].iter().enumerate().map(|(j, pt)| keep.get(j).copied().unwrap_or(false).then(|| part_of(pt))).collect();
                let refs: Vec<Option<&[u8]>> = cols.iter().map(|c| c.as_deref()).collect();
                for (p, page) in colgroup::build(&head, &skel, &refs, Some(&keep)).unwrap() {
                    let at = (p as usize - 1) * ps;
                    assert_eq!(&part[at..at + ps], &page[..], "seed {seed}: projected page {p} from a run");
                }
            }
        }
        let wpath = dir.join(format!("{seed}-w.db"));
        let gpath = dir.join(format!("{seed}-g.db"));
        std::fs::write(&wpath, &whole).unwrap();
        std::fs::write(&gpath, &part).unwrap();
        let w = Connection::open(&wpath).unwrap();
        let g = Connection::open(&gpath).unwrap();
        g.execute_batch("PRAGMA cell_size_check=ON").unwrap();
        let ic: String = w.query_row("PRAGMA integrity_check", [], |x| x.get(0)).unwrap();
        assert_eq!(ic, "ok", "seed {seed}: rebuilt pages");
        for q in ["SELECT * FROM t ORDER BY id".to_string(), "SELECT * FROM t ORDER BY id DESC".into(), "SELECT count(*), sum(length(t.*)) FROM t".into()] {
            if let (Ok(x), Ok(y)) = (a.prepare(&q), w.prepare(&q)) {
                drop((x, y));
                assert_eq!(rows(&a, &q), rows(&w, &q), "seed {seed}: whole rebuilt {q}");
            }
        }
        for q in [format!("SELECT {sel} FROM t ORDER BY id"), format!("SELECT {sel} FROM t WHERE id % 3 = 1"), "SELECT count(*) FROM t".into()] {
            assert_eq!(rows(&a, &q), rows(&g, &q), "seed {seed}: projected rebuilt {q}");
        }
        drop((w, g));
        for f in [&path, &ppath, &wpath, &gpath] {
            let _ = std::fs::remove_file(f);
        }
    }
    assert!(projected_pages > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

mod common;

fn stat(c: &Connection, name: &str) -> u64 {
    let s: String = c.query_row("PRAGMA cloudsqlite_stats", [], |r| r.get(0)).unwrap();
    s.split(' ').find_map(|kv| kv.strip_prefix(&format!("{name}="))).unwrap().parse().unwrap()
}

#[test]
fn queries_get_projected_pages() {
    let store = common::mem();
    let on = common::Machine::new(store.clone(), |_| {});
    let off = common::Machine::new(store.clone(), |c| c.project_columns = false);
    let c = on.open("w");
    let cols: Vec<String> = (0..40).map(|i| format!("c{i}")).collect();
    let vals: Vec<String> = (0..40).map(|i| format!("'v{i}-' || x")).collect();
    c.execute_batch(&format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, {});
         INSERT INTO t SELECT x, {} FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<3000) SELECT x FROM c);
         CREATE VIEW v AS SELECT id, c3, c7 FROM t;",
        cols.join(","),
        vals.join(",")
    ))
    .unwrap();
    let d = off.open("w");
    let before = stat(&c, "projected_pages");
    for q in [
        "SELECT sum(length(c5)) FROM t",
        "SELECT c1, c2 FROM t WHERE id % 97 = 0 ORDER BY c2",
        "SELECT count(*) FROM t",
        "SELECT * FROM v WHERE id < 50",
        "SELECT c39, (SELECT c4 FROM t AS u WHERE u.id = t.id + 1) FROM t WHERE id % 500 = 1",
        "SELECT * FROM t WHERE id = 1234",
    ] {
        let b = stat(&c, "projected_pages");
        assert_eq!(rows(&c, q), rows(&d, q), "{q}");
        eprintln!("{:5} projected pages: {q}", stat(&c, "projected_pages") - b);
    }
    assert!(stat(&c, "projected_pages") > before, "no page was projected");

    // A temporary view hiding the main one reads other columns of t. The
    // plan was made without it (on a separate connection), so this must
    // fall back to whole pages, after the plan was cached and before.
    for q in ["SELECT * FROM v WHERE id < 300", "SELECT id, c3 FROM v WHERE id < 300"] {
        assert_eq!(rows(&c, q), rows(&d, q), "{q}");
    }
    for x in [&c, &d] {
        x.execute_batch("CREATE TEMP VIEW v AS SELECT id, c20 AS c3, c21 AS c7 FROM t").unwrap();
    }
    for q in ["SELECT * FROM v WHERE id < 300", "SELECT id, c3 FROM v WHERE id < 300", "SELECT id, c3 FROM main.v WHERE id < 300"] {
        assert_eq!(rows(&c, q), rows(&d, q), "{q}");
    }
}
