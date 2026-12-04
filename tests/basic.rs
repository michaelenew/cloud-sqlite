mod common;
use common::*;

#[test]
fn create_write_reopen_on_another_machine() {
    let store = mem();
    let a = Machine::new(store.clone(), |_| {});
    let c = a.open("db1");
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, data BLOB);
         CREATE INDEX t_name ON t(name);",
    )
    .unwrap();
    for i in 0..2000 {
        c.execute("INSERT INTO t(name, data) VALUES(?1, zeroblob(?2))", (format!("n{i}"), i % 3000)).unwrap();
    }
    let ps: i64 = c.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
    assert_eq!(ps, 8192, "default page size comes from the VFS sector size");

    // A second machine sees exactly the same data.
    let b = Machine::new(store.clone(), |_| {});
    let c2 = b.open("db1");
    assert_eq!(dump(&c).unwrap(), dump(&c2).unwrap());
    let n: i64 = c2.query_row("SELECT count(*) FROM t WHERE name LIKE 'n1%'", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 1111);

    // Writes on A become visible to B's next read transaction.
    c.execute("DELETE FROM t WHERE id % 2 = 0", []).unwrap();
    let n: i64 = c2.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 1000);
    let keys = store.keys();
    assert!(keys.iter().any(|k| k.starts_with("db1/log/")), "{keys:?}");
    assert!(keys.iter().any(|k| k.starts_with("db1/ckpt/")), "expected a checkpoint after 2000 commits");
}

#[test]
fn unsupported_journal_modes_are_refused() {
    let m = Machine::new(mem(), |_| {});
    let c = m.open("j");
    assert!(c.execute_batch("PRAGMA journal_mode=WAL").is_err());
    assert!(c.execute_batch("PRAGMA journal_mode=OFF").is_err());
    c.execute_batch("PRAGMA journal_mode=TRUNCATE; CREATE TABLE x(a); INSERT INTO x VALUES(1);").unwrap();
}

#[test]
fn read_only_machine_cannot_write() {
    let store = mem();
    let w = Machine::new(store.clone(), |_| {});
    w.open("ro").execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES(1);").unwrap();
    let r = Machine::new(store, |c| c.read_only = true);
    let c = r.open("ro");
    let n: i64 = c.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 1);
    assert!(c.execute("INSERT INTO t VALUES(2)", []).is_err());
}
