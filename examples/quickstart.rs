//! A database living in a "bucket" (a local directory here; see README for
//! S3), written by one machine and read by another.
//!
//!   cargo run --release --example quickstart -- /tmp/my-bucket

use rusqlite::{Connection, OpenFlags};

fn main() {
    let dir = std::env::args().nth(1).unwrap_or_else(|| std::env::temp_dir().join("cloudsqlite-quickstart").display().to_string());
    let bucket = cloudsqlite::store::FsStore::new(&dir).unwrap();
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE;

    // "Machine" one: the writer.
    cloudsqlite::register("writer", cloudsqlite::Config::new(bucket.clone())).unwrap();
    let w = Connection::open_with_flags_and_vfs("shop", flags, "writer").unwrap();
    w.execute_batch(
        "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, item TEXT, qty INTEGER);
         INSERT INTO orders(item, qty) VALUES ('apples', 3), ('pears', 5);",
    )
    .unwrap();

    // "Machine" two: a reader with its own cache, sharing only the bucket.
    let mut cfg = cloudsqlite::Config::new(bucket);
    cfg.read_only = true;
    cloudsqlite::register("reader", cfg).unwrap();
    let r = Connection::open_with_flags_and_vfs("shop", OpenFlags::SQLITE_OPEN_READ_ONLY, "reader").unwrap();
    let (n, total): (i64, i64) = r.query_row("SELECT count(*), sum(qty) FROM orders", [], |x| Ok((x.get(0)?, x.get(1)?))).unwrap();
    let version: String = r.query_row("PRAGMA cloudsqlite_version", [], |x| x.get(0)).unwrap();
    println!("reader sees {n} orders, {total} items, at version {version}");
    println!("bucket: {dir}");
}
