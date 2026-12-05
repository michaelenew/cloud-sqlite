//! Against a real object store or an emulator. Skipped unless one of these
//! is set:
//!
//! * `S3_TEST_BUCKET` (+ `S3_TEST_ENDPOINT` for non-AWS services such as
//!   moto, MinIO or R2): S3, credentials from the `AWS_*` environment;
//! * `GCS_TEST_BUCKET`: Google Cloud Storage, credentials from `GOOGLE_*`;
//! * `AZURE_TEST_CONTAINER`: Azure Blob Storage, credentials from `AZURE_*`.
#![cfg(feature = "s3")]

mod common;
use cloudsqlite::IOERR_CONFLICT;
use cloudsqlite::store::{PutMode, Store, StoreError};
use common::*;
use std::sync::Arc;

fn store() -> Option<(Arc<dyn Store>, String)> {
    use cloudsqlite::s3::ObjStore;
    let var = |k: &str| std::env::var(k).ok();
    let s: Arc<dyn Store> = if let Some(b) = var("S3_TEST_BUCKET") {
        ObjStore::s3(&b, var("S3_TEST_ENDPOINT").as_deref()).unwrap()
    } else if let Some(b) = var("GCS_TEST_BUCKET") {
        ObjStore::gcs(&b).unwrap()
    } else if let Some(c) = var("AZURE_TEST_CONTAINER") {
        ObjStore::azure(&c).unwrap()
    } else {
        return None;
    };
    Some((s, format!("run-{:08x}/", rand::random::<u32>())))
}

#[test]
fn store_contract() {
    let Some((s, p)) = store() else { return eprintln!("no test bucket configured: skipped") };
    let k = format!("{p}a/one");
    s.put(&k, b"hello world".to_vec(), PutMode::Create).unwrap();
    assert_eq!(s.put(&k, b"again".to_vec(), PutMode::Create), Err(StoreError::AlreadyExists), "create-only must refuse an existing key");
    assert_eq!(s.get(&k).unwrap(), b"hello world");
    assert_eq!(s.get_range(&k, 6, 11).unwrap(), b"world");
    assert_eq!(s.get_range(&k, 6, 1 << 20).unwrap(), b"world", "ranges past the end are clamped");
    assert_eq!(s.get(&format!("{p}missing")), Err(StoreError::NotFound));
    s.put(&format!("{p}a/two"), vec![1], PutMode::Overwrite).unwrap();
    s.put(&format!("{p}a/two"), vec![2], PutMode::Overwrite).unwrap();
    s.put(&format!("{p}b/x"), vec![2], PutMode::Overwrite).unwrap();
    let l: Vec<String> = s.list(&format!("{p}a/"), None).unwrap().into_iter().map(|m| m.key).collect();
    assert_eq!(l, vec![format!("{p}a/one"), format!("{p}a/two")]);
    let l: Vec<String> = s.list(&format!("{p}a/"), Some(&k)).unwrap().into_iter().map(|m| m.key).collect();
    assert_eq!(l, vec![format!("{p}a/two")]);
    s.delete(&k).unwrap();
    s.delete(&k).unwrap();
    assert_eq!(s.get(&k), Err(StoreError::NotFound));
}

#[test]
fn sqlite_on_the_store() {
    let Some((s, p)) = store() else { return eprintln!("no test bucket configured: skipped") };
    let a = Machine::new(s.clone(), |c| {
        c.prefix = p.clone();
        c.write_buffer_bytes = 256 << 10;
        c.checkpoint_log_entries = 5;
    });
    let c = a.open("app");
    c.execute_batch(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, b BLOB); CREATE INDEX t_v ON t(v);
         INSERT INTO t(v, b) SELECT 'v'||x, randomblob(3000) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<2000) SELECT x FROM c);",
    )
    .unwrap();
    for i in 0..12 {
        c.execute("UPDATE t SET v = v||'!' WHERE id % 12 = ?1", [i]).unwrap();
    }
    let b = Machine::new(s.clone(), |c| c.prefix = p.clone());
    let c2 = b.open("app");
    assert_eq!(dump(&c).unwrap(), dump(&c2).unwrap());

    // Two machines race for the same version: exactly one wins each round.
    let mut conflicts = 0;
    for i in 0..10 {
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        c2.execute_batch("BEGIN IMMEDIATE").unwrap();
        c.execute("INSERT INTO t(v) VALUES(?1)", [format!("a{i}")]).unwrap();
        c2.execute("INSERT INTO t(v) VALUES(?1)", [format!("b{i}")]).unwrap();
        let r1 = c.execute_batch("COMMIT");
        let r2 = c2.execute_batch("COMMIT");
        for r in [&r1, &r2] {
            if let Err(rusqlite::Error::SqliteFailure(e, _)) = r {
                assert_eq!(e.extended_code, IOERR_CONFLICT);
                conflicts += 1;
            }
        }
        assert!(r1.is_ok() ^ r2.is_ok(), "round {i}: exactly one commit must win");
        let _ = c.execute_batch("ROLLBACK");
        let _ = c2.execute_batch("ROLLBACK");
    }
    assert_eq!(conflicts, 10);
    let fresh = Machine::new(s, |c| c.prefix = p.clone());
    let n: i64 = fresh.open("app").query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 2010);
}
