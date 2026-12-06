//! Telling the read-ahead which trees a statement will scan, before it runs.
//!
//! The VFS only ever sees page reads; it never sees the query. But SQLite
//! compiles each statement into a small program, and that program says
//! which tables and indexes it opens (by the page number of their root) and
//! whether it walks one from end to end (`Rewind` ... `Next`) or jumps to a
//! key (`SeekGE`, `SeekRowid`, ...). `EXPLAIN` lists that program.
//!
//! So on every connection whose main database is a cloud-sqlite file, a
//! trace callback runs when a statement starts. It reads the statement's
//! program once (`EXPLAIN`, cached per statement text and schema version)
//! and passes the full scans to the connection's file, whose read-ahead
//! then streams those trees from the first page (see `readahead`).
//!
//! The EXPLAIN runs on a private read-only connection to the same database,
//! never on the user's: running a statement on the user's connection would
//! change what it reports (`changes()`, the last error), and statements in
//! the middle of a transaction depend on those. The private connection is
//! opened `immutable`: it takes no locks and ignores the WAL file, so it
//! can never block the user (leaving WAL mode, checkpoints, writes). It
//! reads the newest version, so it is reopened whenever the schema version
//! it was opened at differs from the user's. A schema read across a commit
//! can at worst make EXPLAIN fail or give a wrong hint, which changes what
//! is fetched early, never a result. A statement it cannot prepare (one
//! using the user connection's temporary tables or functions) gets no
//! hints. Statements that cannot scan a table (`PRAGMA`, `BEGIN`, ...) are
//! not looked at.
//!
//! The same plan also says which columns of which tables a read-only
//! statement can read, so that the file can hand it projected pages (see
//! `projection`). That one can change results if it is wrong, so it is
//! built from two independent sources and any doubt turns it off: the
//! columns the statement's text names (reported by SQLite's authorizer
//! while the private connection compiles it, views and `*` already
//! expanded), plus every column its compiled program reads.
//!
//! Apart from projection, nothing here can change a result: a wrong or
//! missing hint only changes what is fetched early. The callback is installed for every connection
//! with an auto-extension; a connection that sets its own trace callback
//! (`sqlite3_trace_v2`) replaces it, and loses only these hints.

use crate::projection::Projection;
use crate::readahead::ScanHint;
use libsqlite3_sys as ffi;
use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString, c_char, c_int, c_uint, c_void};
use std::sync::{Arc, Once};

/// File-control operations answered only by cloud-sqlite database files.
pub const FCNTL_PROBE: c_int = 0x434c_5100;
pub const FCNTL_SCHEMA_COOKIE: c_int = 0x434c_5101;
pub const FCNTL_SCANS: c_int = 0x434c_5102;
/// Argument: a `*const Project`, or null for "the running statement gets no
/// projected pages".
pub const FCNTL_PROJECT: c_int = 0x434c_5103;

/// What the file needs to decide, at each page read, whether the statement
/// it is for may get projected pages.
pub struct Project {
    pub db: *mut ffi::sqlite3,
    pub stmt: *mut ffi::sqlite3_stmt,
    pub sql: String,
    pub proj: Arc<Projection>,
}

/// What one statement will do, as far as the file cares.
#[derive(Default)]
struct Plan {
    scans: Vec<ScanHint>,
    proj: Option<Arc<Projection>>,
    /// The tables and views the statement names, which a temporary table
    /// or view of the same name would hide.
    names: Vec<CString>,
}

/// One table of the main database, as the private connection sees it.
struct TableInfo {
    root: u32,
    /// Column name (lower case) -> position in the stored record.
    cols: HashMap<String, usize>,
    stored: usize,
    /// Rowid table without VIRTUAL generated columns: may be projected.
    plain: bool,
}

/// Plans kept per connection.
const MAX_PLANS: usize = 256;

struct Ctx {
    plans: HashMap<(String, u32), Arc<Plan>>,
    /// Tables of the private connection's schema, by lower-case name.
    tables: Option<(HashMap<String, TableInfo>, HashSet<String>)>,
    /// Private connection for EXPLAIN, and the schema version it read.
    private: *mut ffi::sqlite3,
    private_cookie: u32,
}

impl Drop for Ctx {
    fn drop(&mut self) {
        self.close_private();
    }
}

impl Ctx {
    fn close_private(&mut self) {
        if !self.private.is_null() {
            unsafe { ffi::sqlite3_close(self.private) };
            self.private = std::ptr::null_mut();
        }
        self.tables = None;
    }
}

thread_local! {
    /// Set while this thread opens a private connection: it gets no hook.
    static OPENING_PRIVATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Set while this thread reads a connection's temporary schema.
    static CHECKING_TEMP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether no temporary table or view of the user's connection has one of
/// `names`. Reads the temporary schema with a statement on that connection
/// (a read of `temp.sqlite_schema`, which changes nothing the user can see:
/// not `changes()`, not the last rowid, not the result of the statement
/// that is starting). Any failure counts as hiding.
unsafe fn temp_hides_none(db: *mut ffi::sqlite3, names: &[CString]) -> bool {
    unsafe {
        CHECKING_TEMP.set(true);
        let mut stmt: *mut ffi::sqlite3_stmt = std::ptr::null_mut();
        let mut ok = ffi::sqlite3_prepare_v2(db, c"SELECT lower(name) FROM temp.sqlite_schema WHERE type IN ('table', 'view')".as_ptr(), -1, &mut stmt, std::ptr::null_mut())
            == ffi::SQLITE_OK
            && !stmt.is_null();
        if ok {
            loop {
                match ffi::sqlite3_step(stmt) {
                    ffi::SQLITE_ROW => {
                        let t = ffi::sqlite3_column_text(stmt, 0);
                        if !t.is_null() && names.iter().any(|n| n.as_bytes() == CStr::from_ptr(t as *const c_char).to_bytes()) {
                            ok = false;
                            break;
                        }
                    }
                    ffi::SQLITE_DONE => break,
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
        }
        ffi::sqlite3_finalize(stmt);
        CHECKING_TEMP.set(false);
        ok
    }
}

/// Register the auto-extension (once per process).
pub fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| unsafe {
        ffi::sqlite3_auto_extension(Some(on_open));
    });
}

fn main_c() -> &'static CStr {
    c"main"
}

unsafe fn is_cloud(db: *mut ffi::sqlite3) -> bool {
    unsafe { ffi::sqlite3_file_control(db, main_c().as_ptr(), FCNTL_PROBE, db as *mut c_void) == ffi::SQLITE_OK }
}

unsafe extern "C" fn on_open(db: *mut ffi::sqlite3, _err: *mut *mut c_char, _api: *const ffi::sqlite3_api_routines) -> c_int {
    unsafe {
        if !OPENING_PRIVATE.get() && is_cloud(db) {
            let ctx = Box::into_raw(Box::new(Ctx { plans: HashMap::new(), tables: None, private: std::ptr::null_mut(), private_cookie: 0 }));
            ffi::sqlite3_trace_v2(db, (ffi::SQLITE_TRACE_STMT | ffi::SQLITE_TRACE_CLOSE) as c_uint, Some(on_trace), ctx as *mut c_void);
            // Projected pages reach SQLite through xFetch, which SQLite uses
            // only with memory mapping on. Nothing is actually mapped.
            ffi::sqlite3_exec(db, c"PRAGMA mmap_size = 1073741824".as_ptr(), None, std::ptr::null_mut(), std::ptr::null_mut());
        }
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn on_trace(kind: c_uint, ctx: *mut c_void, p: *mut c_void, x: *mut c_void) -> c_int {
    unsafe {
        let ctx = ctx as *mut Ctx;
        if kind == ffi::SQLITE_TRACE_CLOSE as c_uint {
            drop(Box::from_raw(ctx));
            return 0;
        }
        if kind != ffi::SQLITE_TRACE_STMT as c_uint || x.is_null() || CHECKING_TEMP.get() {
            return 0;
        }
        let stmt = p as *mut ffi::sqlite3_stmt;
        let db = ffi::sqlite3_db_handle(stmt);
        let Ok(sql) = CStr::from_ptr(x as *const c_char).to_str() else { return 0 };
        let head = sql.trim_start();
        // Only statements that can scan a table. (Triggers are reported as
        // a comment.)
        let word: String = head.chars().take_while(|c| c.is_ascii_alphabetic()).collect::<String>().to_ascii_uppercase();
        let query = matches!(word.as_str(), "SELECT" | "WITH" | "VALUES");
        let clear = || {
            ffi::sqlite3_file_control(db, main_c().as_ptr(), FCNTL_PROJECT, std::ptr::null_mut());
        };
        if !query && !matches!(word.as_str(), "INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "CREATE") {
            clear();
            return 0;
        }
        let mut cookie: u32 = 0;
        if ffi::sqlite3_file_control(db, main_c().as_ptr(), FCNTL_SCHEMA_COOKIE, &mut cookie as *mut u32 as *mut c_void) != ffi::SQLITE_OK {
            clear();
            return 0;
        }
        let key = (sql.to_string(), cookie);
        let plan = match (*ctx).plans.get(&key) {
            Some(p) => p.clone(),
            None => {
                let c = &mut *ctx;
                if !c.private.is_null() && c.private_cookie != cookie {
                    c.close_private();
                }
                if c.private.is_null() {
                    c.private = open_private(db);
                    if c.private.is_null() {
                        clear();
                        return 0;
                    }
                    let mut theirs: u32 = 0;
                    ffi::sqlite3_file_control(c.private, main_c().as_ptr(), FCNTL_SCHEMA_COOKIE, &mut theirs as *mut u32 as *mut c_void);
                    c.private_cookie = theirs;
                }
                // The private connection must have read the same schema.
                if c.private_cookie != cookie {
                    c.close_private();
                    clear();
                    return 0;
                }
                let plan = plan(c, sql, query, cookie).unwrap_or_default();
                let p = Arc::new(plan);
                if c.plans.len() >= MAX_PLANS {
                    c.plans.clear();
                }
                c.plans.insert(key, p.clone());
                p
            }
        };
        if !plan.scans.is_empty() {
            let v: &Vec<ScanHint> = &plan.scans;
            ffi::sqlite3_file_control(db, main_c().as_ptr(), FCNTL_SCANS, v as *const Vec<ScanHint> as *mut c_void);
        }
        // Projected pages only for a read-only query, on a connection whose
        // temporary schema hides none of the tables and views it names: the
        // plan was made on a connection without them.
        let mut tmp: *mut c_void = std::ptr::null_mut();
        let has_temp = ffi::sqlite3_file_control(db, c"temp".as_ptr(), ffi::SQLITE_FCNTL_FILE_POINTER, &mut tmp as *mut _ as *mut c_void) == ffi::SQLITE_OK;
        let no_temp = plan.proj.is_none() || !has_temp || temp_hides_none(db, &plan.names);
        match &plan.proj {
            Some(proj) if query && no_temp && ffi::sqlite3_stmt_readonly(stmt) != 0 && ffi::sqlite3_stmt_isexplain(stmt) == 0 => {
                let p = Project { db, stmt, sql: sql.to_string(), proj: proj.clone() };
                ffi::sqlite3_file_control(db, main_c().as_ptr(), FCNTL_PROJECT, &p as *const Project as *mut c_void);
            }
            _ => clear(),
        }
        0
    }
}

/// A read-only connection to the same database through the same VFS.
unsafe fn open_private(db: *mut ffi::sqlite3) -> *mut ffi::sqlite3 {
    unsafe {
        let mut vfs: *mut ffi::sqlite3_vfs = std::ptr::null_mut();
        if ffi::sqlite3_file_control(db, main_c().as_ptr(), ffi::SQLITE_FCNTL_VFS_POINTER, &mut vfs as *mut _ as *mut c_void) != ffi::SQLITE_OK
            || vfs.is_null()
        {
            return std::ptr::null_mut();
        }
        let name = ffi::sqlite3_db_filename(db, main_c().as_ptr());
        if name.is_null() {
            return std::ptr::null_mut();
        }
        // file:NAME?immutable=1 (NAME with URI special characters escaped).
        let mut uri = String::from("file:");
        for b in CStr::from_ptr(name).to_bytes() {
            match b {
                b'?' | b'#' | b'%' => uri.push_str(&format!("%{b:02X}")),
                _ => uri.push(*b as char),
            }
        }
        uri.push_str("?immutable=1");
        let Ok(uri) = CString::new(uri) else { return std::ptr::null_mut() };
        let mut p: *mut ffi::sqlite3 = std::ptr::null_mut();
        OPENING_PRIVATE.set(true);
        let rc = ffi::sqlite3_open_v2(uri.as_ptr(), &mut p, ffi::SQLITE_OPEN_READONLY | ffi::SQLITE_OPEN_NOMUTEX | ffi::SQLITE_OPEN_URI, (*vfs).zName);
        OPENING_PRIVATE.set(false);
        if rc != ffi::SQLITE_OK {
            if !p.is_null() {
                ffi::sqlite3_close(p);
            }
            return std::ptr::null_mut();
        }
        // Only its schema is ever read.
        ffi::sqlite3_exec(p, c"PRAGMA cache_size = 16".as_ptr(), None, std::ptr::null_mut(), std::ptr::null_mut());
        p
    }
}

/// One instruction of a statement's program, as EXPLAIN lists it.
pub struct Op {
    pub opcode: String,
    pub p1: i64,
    pub p2: i64,
    pub p3: i64,
    pub p5: i64,
}

unsafe extern "C" fn on_authorize(
    ctx: *mut c_void,
    action: c_int,
    a1: *const c_char,
    a2: *const c_char,
    a3: *const c_char,
    a4: *const c_char,
) -> c_int {
    unsafe {
        let reads = &mut *(ctx as *mut Vec<(String, String, String)>);
        if action == ffi::SQLITE_READ {
            let s = |p: *const c_char| if p.is_null() { String::new() } else { CStr::from_ptr(p).to_string_lossy().to_lowercase() };
            reads.push((s(a1), s(a2), s(a3)));
            // The view (or trigger) the read is made through.
            if !a4.is_null() {
                reads.push((s(a4), String::new(), String::new()));
            }
        }
        ffi::SQLITE_OK
    }
}

/// Compile `sql` on the private connection and read its plan.
unsafe fn plan(c: &mut Ctx, sql: &str, query: bool, cookie: u32) -> Option<Plan> {
    unsafe {
        let db = c.private;
        let q = CString::new(format!("EXPLAIN {sql}")).ok()?;
        let mut stmt: *mut ffi::sqlite3_stmt = std::ptr::null_mut();
        let mut reads: Vec<(String, String, String)> = vec![];
        ffi::sqlite3_set_authorizer(db, Some(on_authorize), &mut reads as *mut _ as *mut c_void);
        let rc = ffi::sqlite3_prepare_v2(db, q.as_ptr(), -1, &mut stmt, std::ptr::null_mut());
        ffi::sqlite3_set_authorizer(db, None, std::ptr::null_mut());
        if rc != ffi::SQLITE_OK || stmt.is_null() {
            if !stmt.is_null() {
                ffi::sqlite3_finalize(stmt);
            }
            return None;
        }
        let mut ops = vec![];
        while ffi::sqlite3_step(stmt) == ffi::SQLITE_ROW {
            let t = ffi::sqlite3_column_text(stmt, 1);
            if t.is_null() {
                continue;
            }
            ops.push(Op {
                opcode: CStr::from_ptr(t as *const c_char).to_string_lossy().into_owned(),
                p1: ffi::sqlite3_column_int64(stmt, 2),
                p2: ffi::sqlite3_column_int64(stmt, 3),
                p3: ffi::sqlite3_column_int64(stmt, 4),
                p5: ffi::sqlite3_column_int64(stmt, 6),
            });
        }
        ffi::sqlite3_finalize(stmt);
        let proj = if query {
            if c.tables.is_none() {
                c.tables = tables(db);
            }
            c.tables.as_ref().and_then(|(t, v)| projection(&ops, &reads, t, v, cookie)).map(Arc::new)
        } else {
            None
        };
        let mut names: Vec<CString> = reads.iter().filter_map(|(t, _, _)| CString::new(t.as_str()).ok()).collect();
        names.sort();
        names.dedup();
        Some(Plan { scans: scans(&ops), proj, names })
    }
}

/// The tables of the main database, read on the private connection.
unsafe fn tables(db: *mut ffi::sqlite3) -> Option<(HashMap<String, TableInfo>, HashSet<String>)> {
    unsafe {
        let mut out = HashMap::new();
        let mut list = vec![];
        let mut stmt: *mut ffi::sqlite3_stmt = std::ptr::null_mut();
        if ffi::sqlite3_prepare_v2(db, c"SELECT name, rootpage, sql, type FROM main.sqlite_schema WHERE type IN ('table', 'view')".as_ptr(), -1, &mut stmt, std::ptr::null_mut())
            != ffi::SQLITE_OK
        {
            ffi::sqlite3_finalize(stmt);
            return None;
        }
        let text = |s: *mut ffi::sqlite3_stmt, i: c_int| {
            let p = ffi::sqlite3_column_text(s, i);
            if p.is_null() { String::new() } else { CStr::from_ptr(p as *const c_char).to_string_lossy().into_owned() }
        };
        let mut views = HashSet::new();
        while ffi::sqlite3_step(stmt) == ffi::SQLITE_ROW {
            if text(stmt, 3) == "view" {
                views.insert(text(stmt, 0).to_lowercase());
            } else {
                list.push((text(stmt, 0), ffi::sqlite3_column_int64(stmt, 1), text(stmt, 2)));
            }
        }
        ffi::sqlite3_finalize(stmt);
        for (name, root, sql) in list {
            if root <= 0 || root > u32::MAX as i64 {
                continue; // virtual tables have no root
            }
            // A WITHOUT ROWID table is stored as an index: never projected.
            let mut plain = !sql.to_ascii_uppercase().contains("WITHOUT");
            let mut cols = HashMap::new();
            let mut stored = 0;
            let q = CString::new("SELECT name, hidden FROM pragma_table_xinfo(?1, 'main') ORDER BY cid").unwrap();
            if ffi::sqlite3_prepare_v2(db, q.as_ptr(), -1, &mut stmt, std::ptr::null_mut()) != ffi::SQLITE_OK {
                ffi::sqlite3_finalize(stmt);
                return None;
            }
            let n = CString::new(name.clone()).ok()?;
            ffi::sqlite3_bind_text(stmt, 1, n.as_ptr(), -1, ffi::SQLITE_TRANSIENT());
            while ffi::sqlite3_step(stmt) == ffi::SQLITE_ROW {
                let hidden = ffi::sqlite3_column_int64(stmt, 1);
                if hidden == 2 {
                    plain = false; // VIRTUAL generated column
                    continue;
                }
                cols.insert(text(stmt, 0).to_lowercase(), stored);
                stored += 1;
            }
            ffi::sqlite3_finalize(stmt);
            out.insert(name.to_lowercase(), TableInfo { root: root as u32, cols, stored, plain });
        }
        Some((out, views))
    }
}

/// Which columns of which tables a query's program can read, or `None` if
/// it does anything that makes that uncertain.
fn projection(ops: &[Op], reads: &[(String, String, String)], tables: &HashMap<String, TableInfo>, views: &HashSet<String>, cookie: u32) -> Option<Projection> {
    const P2_IS_REGISTER: i64 = 0x02;
    let mut cursor: HashMap<i64, u32> = HashMap::new();
    for o in ops {
        match o.opcode.as_str() {
            // Virtual tables, whole-record reads, record offsets, writes.
            "VOpen" | "VFilter" | "VColumn" | "VNext" | "VUpdate" | "RowData" | "Offset" | "OpenWrite" | "ParseSchema" | "SqlExec" => return None,
            "OpenRead" | "ReopenIdx" => {
                if o.p5 & P2_IS_REGISTER != 0 {
                    return None;
                }
                if o.p3 == 0 {
                    cursor.insert(o.p1, o.p2 as u32);
                }
            }
            _ => {}
        }
    }
    let by_root: HashMap<u32, &TableInfo> = tables.values().map(|t| (t.root, t)).collect();
    let mut keep: HashMap<u32, Vec<bool>> = HashMap::new();
    let mut excluded: HashSet<u32> = HashSet::new();
    // Projected pages never enter SQLite's page cache: a page SQLite comes
    // back to is rebuilt each time. Tables read again and again within one
    // statement get whole pages instead (see `repeated_reads`).
    for c in repeated_reads(ops) {
        if let Some(&root) = cursor.get(&c) {
            excluded.insert(root);
        }
    }
    for o in ops {
        if o.opcode == "Column"
            && let Some(&root) = cursor.get(&o.p1)
            && let Some(t) = by_root.get(&root)
        {
            if !t.plain || o.p2 < 0 || o.p2 as usize >= t.stored {
                excluded.insert(root);
                continue;
            }
            keep.entry(root).or_insert_with(|| vec![false; t.stored])[o.p2 as usize] = true;
        }
    }
    for (table, col, db) in reads {
        // (No database name: count(*).) The private connection has only the
        // main database.
        if !db.is_empty() && db != "main" {
            return None;
        }
        // Reading a view's columns is also reported as reading its tables.
        if views.contains(table) {
            continue;
        }
        // Any other table the private connection does not know: give up.
        let t = tables.get(table)?;
        if !t.plain {
            excluded.insert(t.root);
            continue;
        }
        let k = keep.entry(t.root).or_insert_with(|| vec![false; t.stored]);
        if let Some(&i) = t.cols.get(col) {
            k[i] = true;
        }
    }
    // Tables opened by the program but never named (none expected) are
    // read whole.
    for root in cursor.values() {
        if by_root.contains_key(root) && !keep.contains_key(root) {
            excluded.insert(*root);
        }
    }
    keep.retain(|r, k| !excluded.contains(r) && k.iter().any(|x| !x));
    if keep.is_empty() {
        return None;
    }
    Some(Projection { cookie, tables: keep.into_iter().map(|(r, k)| (r, k.into())).collect() })
}

/// Cursors (by number) that a program positions more than once, or may:
/// sought by row id (a lookup per outer row, as in a join), positioned
/// inside another cursor's loop (a scan repeated per outer row), or inside
/// a subroutine (which may run once per row, as a correlated subquery).
fn repeated_reads(ops: &[Op]) -> HashSet<i64> {
    let positions = |op: &str| op == "Rewind" || op == "Last" || op.starts_with("Seek") || matches!(op, "NotExists" | "DeferredSeek");
    let mut out = HashSet::new();
    // Loops: a backward jump at `a` to `p2` repeats ops p2..=a. The jump
    // at the end of every program back to its start (`Goto 0 1`, after
    // `Init`) is not a loop.
    let mut loops: Vec<(usize, usize, i64)> = vec![];
    // Subroutine bodies: from a `Gosub` target to the `Return` on the same
    // register.
    let mut subs: Vec<(usize, i64)> = vec![];
    for (a, o) in ops.iter().enumerate() {
        match o.opcode.as_str() {
            "Next" | "Prev" | "SorterNext" | "Goto" if o.p2 >= 0 && (o.p2 as usize) < a && !(o.opcode == "Goto" && o.p2 <= 1) => {
                loops.push((o.p2 as usize, a, if o.opcode == "Goto" { -1 } else { o.p1 }));
            }
            "Gosub" if o.p2 >= 0 => subs.push((o.p2 as usize, o.p1)),
            _ => {}
        }
    }
    let mut sub_ranges: Vec<(usize, usize)> = vec![];
    for (start, reg) in subs {
        if let Some(end) = ops.iter().enumerate().skip(start).find(|(_, o)| o.opcode == "Return" && o.p1 == reg).map(|(i, _)| i) {
            sub_ranges.push((start, end));
        }
    }
    for (a, o) in ops.iter().enumerate() {
        if !positions(&o.opcode) {
            continue;
        }
        // DeferredSeek: P1 is the index cursor, P3 the table cursor whose
        // row is fetched for each index entry.
        let cur = if o.opcode == "DeferredSeek" { o.p3 } else { o.p1 };
        let by_key = matches!(o.opcode.as_str(), "SeekRowid" | "NotExists" | "Seek" | "DeferredSeek");
        let in_loop = loops.iter().any(|&(b, e, c)| b <= a && a <= e && c != cur);
        let in_sub = sub_ranges.iter().any(|&(b, e)| b <= a && a <= e);
        if by_key || in_loop || in_sub {
            out.insert(cur);
        }
    }
    out
}

/// The trees a program walks from one end to the other. A cursor counts
/// when it is opened on a tree of the main database, positioned at an end
/// (`Rewind`, or `Last` for a reverse scan) and then stepped (`Next` or
/// `Prev`), or counted whole (`Count`), and never sought to a key. In a
/// program with a LIMIT (including the implicit LIMIT 1 of a scalar
/// subquery) the hints are marked `limited`: it may stop after a few rows,
/// so its read-ahead starts small and grows only as rows are read.
pub fn scans(ops: &[Op]) -> Vec<ScanHint> {
    const P2_IS_REGISTER: i64 = 0x02;
    let mut root: HashMap<i64, u32> = HashMap::new();
    let mut limited = false;
    let (mut rewind, mut last, mut next, mut prev, mut count, mut sought) =
        (HashSet::new(), HashSet::new(), HashSet::new(), HashSet::new(), HashSet::new(), HashSet::new());
    for o in ops {
        match o.opcode.as_str() {
            "OpenRead" | "OpenWrite" if o.p3 == 0 && o.p5 & P2_IS_REGISTER == 0 && o.p2 > 0 => {
                root.insert(o.p1, o.p2 as u32);
            }
            "Rewind" => {
                rewind.insert(o.p1);
            }
            "Last" => {
                last.insert(o.p1);
            }
            "Next" => {
                next.insert(o.p1);
            }
            "Prev" => {
                prev.insert(o.p1);
            }
            "Count" => {
                count.insert(o.p1);
            }
            "DecrJumpZero" => limited = true,
            op if op.starts_with("Seek") || op.starts_with("Idx") || matches!(op, "NotExists" | "NotFound" | "Found" | "NoConflict" | "DeferredSeek") => {
                sought.insert(o.p1);
            }
            _ => {}
        }
    }
    let mut out = vec![];
    let mut roots: Vec<(&i64, &u32)> = root.iter().collect();
    roots.sort();
    for (cur, &r) in roots {
        if sought.contains(cur) {
            continue;
        }
        let fwd = (rewind.contains(cur) && next.contains(cur)) || count.contains(cur);
        let rev = last.contains(cur) && prev.contains(cur);
        if fwd || rev {
            let h = ScanHint { root: r, reverse: !fwd, limited: false };
            if !out.contains(&h) {
                out.push(h);
            }
        }
    }
    for h in &mut out {
        h.limited = limited;
    }
    out
}
