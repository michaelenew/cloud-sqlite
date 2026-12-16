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
fn unsupported_journal_and_locking_modes_are_refused() {
    let m = Machine::new(mem(), |_| {});
    let c = m.open("j");
    assert!(c.execute_batch("PRAGMA journal_mode=OFF").is_err());
    assert!(c.execute_batch("PRAGMA locking_mode=EXCLUSIVE").is_err());
    c.execute_batch("PRAGMA journal_mode=TRUNCATE; CREATE TABLE x(a); INSERT INTO x VALUES(1);").unwrap();
}

#[test]
fn read_only_machine_reads_a_wal_database() {
    let store = mem();
    let w = Machine::new(store.clone(), |_| {});
    let wc = w.open("rw");
    wc.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(a); INSERT INTO t VALUES(1);").unwrap();
    let r = Machine::new(store, |c| c.read_only = true);
    let c = r.open("rw");
    let n: i64 = c.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 1);
    assert!(c.execute("INSERT INTO t VALUES(2)", []).is_err());
    wc.execute("INSERT INTO t VALUES(2)", []).unwrap();
    let n: i64 = c.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 2);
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

#[test]
fn in_doubt_commit_that_landed_is_seen_after_refresh() {
    use cloudsqlite::store::Faults;
    let store = mem();
    let m = Machine::new(store.clone(), |c| c.commit_retries = 1);
    let c = m.open("d");
    c.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES(1);").unwrap();
    c.execute_batch("BEGIN; INSERT INTO t VALUES(2);").unwrap();
    // Every put lands but reports failure, and nothing can be read back:
    // the writer cannot tell whether its commit happened.
    store.set_faults(Faults { put_ambiguous: 1.0, get_error: 1.0, ..Default::default() });
    let r = c.execute_batch("COMMIT");
    let code = match r {
        Err(rusqlite::Error::SqliteFailure(e, _)) => e.extended_code,
        other => panic!("expected an error, got {other:?}"),
    };
    assert_eq!(code, cloudsqlite::IOERR_IN_DOUBT);
    let _ = c.execute_batch("ROLLBACK");
    store.set_faults(Faults::default());
    // It did land: the same connection and a new machine both see it.
    let n: i64 = c.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 2);
    let other = Machine::new(store, |_| {});
    let n: i64 = other.open("d").query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 2);
    // And writing continues normally on top of it.
    c.execute_batch("INSERT INTO t VALUES(3)").unwrap();
    let n: i64 = other.open("d").query_row("SELECT sum(x) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 6);
}

/// Extensions are loaded through the connection's VFS. A load that fails
/// must report the failure (this used to crash on a missing VFS method).
#[test]
fn extension_loading_goes_through_the_default_vfs() {
    let a = Machine::new(mem(), |_| {});
    let c = a.open("ext");
    let err = unsafe {
        let _g = rusqlite::LoadExtensionGuard::new(&c).unwrap();
        c.load_extension("/nonexistent/libnothing", None::<&str>).unwrap_err()
    };
    assert!(err.to_string().contains("libnothing"), "unexpected error: {err}");
    c.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);").unwrap();
}

/// The read-ahead's statement hook must leave everything a connection
/// reports untouched: transactions depend on `changes()` and friends.
#[test]
fn statement_hook_leaves_connection_state_alone() {
    let a = Machine::new(mem(), |_| {});
    let c = a.open("state");
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);
         INSERT INTO t(v) SELECT x FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<500) SELECT x FROM c);",
    )
    .unwrap();
    c.execute("UPDATE t SET v = v + 1 WHERE id <= 7", []).unwrap();
    // A full scan (which the hook plans) between the UPDATE and changes().
    let (sum, ch): (i64, i64) = c.query_row("SELECT (SELECT sum(v) FROM t), changes()", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    assert_eq!(sum, 500 * 501 / 2 + 7);
    assert_eq!(ch, 7, "changes() must report the UPDATE");
    let total_before = c.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0)).unwrap();
    c.execute("INSERT INTO t(v) VALUES (42)", []).unwrap();
    let id = c.last_insert_rowid();
    let n: i64 = c.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 501);
    assert_eq!(c.last_insert_rowid(), id);
    assert_eq!(c.query_row("SELECT changes()", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
    assert_eq!(c.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0)).unwrap(), total_before + 1);
    // The same pattern inside one transaction, as a bank transfer does it.
    c.execute_batch(
        "BEGIN; UPDATE t SET v = v - 5 WHERE id = 100 AND v >= 5;
         UPDATE t SET v = v + 5 WHERE id = 2 AND changes() = 1; COMMIT;",
    )
    .unwrap();
    let s: i64 = c.query_row("SELECT sum(v) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(s, 500 * 501 / 2 + 7 + 42, "the transfer must move money, not destroy it");
    assert_eq!(c.query_row("SELECT v FROM t WHERE id = 100", [], |r| r.get::<_, i64>(0)).unwrap(), 95);
    // An error message belongs to the statement that failed.
    let e = c.execute("INSERT INTO nosuch VALUES (1)", []).unwrap_err();
    assert!(e.to_string().contains("nosuch"), "{e}");
}

/// A new database whose first transaction is too big for SQLite's page
/// cache: SQLite writes pages out before page 1 (which holds the page size),
/// so the page size has to be learned from those writes.
#[test]
fn first_transaction_bigger_than_the_page_cache() {
    for journal in ["DELETE", "WAL"] {
        let store = mem();
        let a = Machine::new(store.clone(), |_| {});
        let c = a.open("big");
        c.execute_batch(&format!(
            "PRAGMA journal_mode={journal}; PRAGMA cache_size=10;
             BEGIN;
             CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT);
             WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r WHERE x<20000)
             INSERT INTO t SELECT x, printf('%050d', x) FROM r;
             COMMIT;"
        ))
        .unwrap();
        let b = Machine::new(store, |_| {});
        let c2 = b.open("big");
        let (n, s): (i64, i64) = c2.query_row("SELECT count(*), sum(length(s)) FROM t", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!((n, s), (20000, 20000 * 50), "{journal}");
        assert_eq!(dump(&c).unwrap(), dump(&c2).unwrap());
        let ok: String = c2.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(ok, "ok");
    }
}
