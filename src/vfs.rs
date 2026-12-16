//! SQLite VFS glue.
//!
//! SQLite talks to storage through a small table of C functions (the "VFS").
//! This module turns those C callbacks into calls on two Rust traits,
//! [`VfsImpl`] (open/delete/access) and [`FileImpl`] (read/write/lock/...),
//! catching panics so that a bug never unwinds into C.

use libsqlite3_sys as ffi;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::Arc;

pub use ffi::{
    SQLITE_BUSY, SQLITE_CANTOPEN, SQLITE_IOERR, SQLITE_IOERR_SHORT_READ, SQLITE_NOTFOUND,
    SQLITE_OK, SQLITE_READONLY,
};

/// Lock levels, as SQLite numbers them.
pub const LOCK_NONE: c_int = ffi::SQLITE_LOCK_NONE;
pub const LOCK_SHARED: c_int = ffi::SQLITE_LOCK_SHARED;
pub const LOCK_RESERVED: c_int = ffi::SQLITE_LOCK_RESERVED;
pub const LOCK_PENDING: c_int = ffi::SQLITE_LOCK_PENDING;
pub const LOCK_EXCLUSIVE: c_int = ffi::SQLITE_LOCK_EXCLUSIVE;

/// One open file, as seen by SQLite.
pub trait FileImpl: Send {
    /// Fill `buf` from offset `off`. Past end of file: zero-fill the rest and
    /// return `SQLITE_IOERR_SHORT_READ`.
    fn read(&mut self, buf: &mut [u8], off: u64) -> c_int;
    fn write(&mut self, buf: &[u8], off: u64) -> c_int;
    fn truncate(&mut self, size: u64) -> c_int;
    fn sync(&mut self, _flags: c_int) -> c_int {
        SQLITE_OK
    }
    fn size(&mut self) -> Result<u64, c_int>;
    fn lock(&mut self, _level: c_int) -> c_int {
        SQLITE_OK
    }
    fn unlock(&mut self, _level: c_int) -> c_int {
        SQLITE_OK
    }
    fn check_reserved(&mut self) -> Result<bool, c_int> {
        Ok(false)
    }
    /// `SQLITE_FCNTL_*` operations other than PRAGMA. Return `SQLITE_NOTFOUND`
    /// for anything not handled.
    fn file_control(&mut self, _op: c_int, _arg: *mut c_void) -> c_int {
        SQLITE_NOTFOUND
    }
    /// `PRAGMA name = value` offered to the VFS first. `None` lets SQLite
    /// handle it; `Some(Ok(text))` answers it; `Some(Err(msg))` fails it.
    fn pragma(&mut self, _name: &str, _value: Option<&str>) -> Option<Result<Option<String>, String>> {
        None
    }
    fn sector_size(&self) -> c_int {
        4096
    }
    /// Memory-mapped style read (`xFetch`): return a pointer to `amt` bytes
    /// at `off` that stays valid until `unfetch` is called with it, or null
    /// to make SQLite fall back to `read`.
    fn fetch(&mut self, _off: u64, _amt: usize) -> Result<*mut u8, c_int> {
        Ok(ptr::null_mut())
    }
    /// Release a pointer `fetch` returned. A null pointer releases nothing.
    fn unfetch(&mut self, _off: u64, _p: *mut u8) -> c_int {
        SQLITE_OK
    }
    fn device_characteristics(&self) -> c_int {
        0
    }
    /// Shared memory for WAL mode: a pointer to region `region` (of `size`
    /// bytes), or null if it does not exist and `extend` is false. The
    /// memory must stay at that address until `shm_unmap`.
    fn shm_map(&mut self, _region: usize, _size: usize, _extend: bool) -> Result<*mut u8, c_int> {
        Err(SQLITE_IOERR)
    }
    /// Lock or unlock `n` of the eight shared-memory lock slots from
    /// `offset`; `flags` are `SQLITE_SHM_*`.
    fn shm_lock(&mut self, _offset: usize, _n: usize, _flags: c_int) -> c_int {
        SQLITE_IOERR
    }
    fn shm_unmap(&mut self, _delete: bool) -> c_int {
        SQLITE_OK
    }
}

/// The file system as a whole.
pub trait VfsImpl: Send + Sync + 'static {
    /// `name` is `None` for anonymous temporary files.
    fn open(&self, name: Option<&str>, flags: c_int) -> Result<(Box<dyn FileImpl>, c_int), c_int>;
    fn delete(&self, name: &str) -> c_int;
    fn access(&self, name: &str, flags: c_int) -> Result<bool, c_int>;
}

#[repr(C)]
struct RawFile {
    base: ffi::sqlite3_file,
    inner: *mut Box<dyn FileImpl>,
}

struct AppData {
    imp: Arc<dyn VfsImpl>,
    default_vfs: *mut ffi::sqlite3_vfs,
}

static IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 3,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: Some(x_shm_map),
    xShmLock: Some(x_shm_lock),
    xShmBarrier: Some(x_shm_barrier),
    xShmUnmap: Some(x_shm_unmap),
    xFetch: Some(x_fetch),
    xUnfetch: Some(x_unfetch),
};

/// Register a VFS under `name`. The registration lives for the rest of the
/// process (SQLite keeps raw pointers to it).
pub fn register(name: &str, imp: Arc<dyn VfsImpl>, make_default: bool) -> Result<(), c_int> {
    unsafe {
        let rc = ffi::sqlite3_initialize();
        if rc != SQLITE_OK {
            return Err(rc);
        }
        let default_vfs = ffi::sqlite3_vfs_find(ptr::null());
        if default_vfs.is_null() {
            return Err(SQLITE_IOERR);
        }
        let cname = CString::new(name).map_err(|_| SQLITE_IOERR)?;
        let app = Box::new(AppData { imp, default_vfs });
        let vfs = Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: std::mem::size_of::<RawFile>() as c_int,
            mxPathname: 1024,
            pNext: ptr::null_mut(),
            zName: cname.into_raw(),
            pAppData: Box::into_raw(app) as *mut c_void,
            xOpen: Some(x_open),
            xDelete: Some(x_delete),
            xAccess: Some(x_access),
            xFullPathname: Some(x_full_pathname),
            // Loading an extension goes through the connection's VFS.
            xDlOpen: Some(x_dl_open),
            xDlError: Some(x_dl_error),
            xDlSym: Some(x_dl_sym),
            xDlClose: Some(x_dl_close),
            xRandomness: Some(x_randomness),
            xSleep: Some(x_sleep),
            xCurrentTime: Some(x_current_time),
            xGetLastError: Some(x_get_last_error),
            xCurrentTimeInt64: Some(x_current_time_int64),
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        });
        let rc = ffi::sqlite3_vfs_register(Box::into_raw(vfs), make_default as c_int);
        if rc == SQLITE_OK { Ok(()) } else { Err(rc) }
    }
}

fn guard<F: FnOnce() -> c_int>(f: F) -> c_int {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(rc) => rc,
        Err(e) => {
            let msg = e
                .downcast_ref::<String>()
                .map(|s| s.as_str())
                .or_else(|| e.downcast_ref::<&str>().copied())
                .unwrap_or("?");
            log::error!("panic inside VFS callback: {msg}");
            SQLITE_IOERR
        }
    }
}

unsafe fn app<'a>(vfs: *mut ffi::sqlite3_vfs) -> &'a AppData {
    unsafe { &*((*vfs).pAppData as *const AppData) }
}

unsafe fn file<'a>(f: *mut ffi::sqlite3_file) -> &'a mut Box<dyn FileImpl> {
    unsafe { &mut *(*(f as *mut RawFile)).inner }
}

unsafe fn cstr<'a>(p: *const c_char) -> Option<&'a str> {
    if p.is_null() { None } else { unsafe { CStr::from_ptr(p) }.to_str().ok() }
}

unsafe extern "C" fn x_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    f: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    guard(|| unsafe {
        let raw = f as *mut RawFile;
        (*raw).base.pMethods = ptr::null();
        (*raw).inner = ptr::null_mut();
        match app(vfs).imp.open(cstr(name), flags) {
            Ok((imp, oflags)) => {
                (*raw).inner = Box::into_raw(Box::new(imp));
                (*raw).base.pMethods = &IO_METHODS;
                if !out_flags.is_null() {
                    *out_flags = oflags;
                }
                SQLITE_OK
            }
            Err(rc) => rc,
        }
    })
}

unsafe extern "C" fn x_delete(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, _sync: c_int) -> c_int {
    guard(|| unsafe {
        match cstr(name) {
            Some(n) => app(vfs).imp.delete(n),
            None => SQLITE_OK,
        }
    })
}

unsafe extern "C" fn x_access(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    flags: c_int,
    res: *mut c_int,
) -> c_int {
    guard(|| unsafe {
        let n = cstr(name).unwrap_or("");
        match app(vfs).imp.access(n, flags) {
            Ok(b) => {
                *res = b as c_int;
                SQLITE_OK
            }
            Err(rc) => rc,
        }
    })
}

unsafe extern "C" fn x_full_pathname(
    _vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    n_out: c_int,
    out: *mut c_char,
) -> c_int {
    guard(|| unsafe {
        let src = CStr::from_ptr(name).to_bytes();
        if src.len() + 1 > n_out as usize {
            return SQLITE_CANTOPEN;
        }
        ptr::copy_nonoverlapping(src.as_ptr() as *const c_char, out, src.len());
        *out.add(src.len()) = 0;
        SQLITE_OK
    })
}

// Not about files: passed to the default VFS, which may leave any of them
// out (SQLITE_OMIT_LOAD_EXTENSION, for one).
unsafe extern "C" fn x_dl_open(vfs: *mut ffi::sqlite3_vfs, path: *const c_char) -> *mut c_void {
    unsafe {
        let d = app(vfs).default_vfs;
        match (*d).xDlOpen {
            Some(f) => f(d, path),
            None => ptr::null_mut(),
        }
    }
}
unsafe extern "C" fn x_dl_error(vfs: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) {
    unsafe {
        let d = app(vfs).default_vfs;
        match (*d).xDlError {
            Some(f) => f(d, n, out),
            None if n > 0 => *out = 0,
            None => {}
        }
    }
}
/// The symbol's address, typed as the bindings type it (only passed through).
type DlSymbol = unsafe extern "C" fn(*mut ffi::sqlite3_vfs, *mut c_void, *const c_char);
unsafe extern "C" fn x_dl_sym(vfs: *mut ffi::sqlite3_vfs, h: *mut c_void, sym: *const c_char) -> Option<DlSymbol> {
    unsafe {
        let d = app(vfs).default_vfs;
        (*d).xDlSym.and_then(|f| f(d, h, sym))
    }
}
unsafe extern "C" fn x_dl_close(vfs: *mut ffi::sqlite3_vfs, h: *mut c_void) {
    unsafe {
        let d = app(vfs).default_vfs;
        if let Some(f) = (*d).xDlClose {
            f(d, h)
        }
    }
}
unsafe extern "C" fn x_get_last_error(vfs: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) -> c_int {
    unsafe {
        let d = app(vfs).default_vfs;
        match (*d).xGetLastError {
            Some(f) => f(d, n, out),
            None => 0,
        }
    }
}
unsafe extern "C" fn x_randomness(vfs: *mut ffi::sqlite3_vfs, n: c_int, out: *mut c_char) -> c_int {
    unsafe {
        let d = app(vfs).default_vfs;
        ((*d).xRandomness.unwrap())(d, n, out)
    }
}
unsafe extern "C" fn x_sleep(vfs: *mut ffi::sqlite3_vfs, us: c_int) -> c_int {
    unsafe {
        let d = app(vfs).default_vfs;
        ((*d).xSleep.unwrap())(d, us)
    }
}
unsafe extern "C" fn x_current_time(vfs: *mut ffi::sqlite3_vfs, t: *mut f64) -> c_int {
    unsafe {
        let d = app(vfs).default_vfs;
        ((*d).xCurrentTime.unwrap())(d, t)
    }
}
unsafe extern "C" fn x_current_time_int64(vfs: *mut ffi::sqlite3_vfs, t: *mut i64) -> c_int {
    unsafe {
        let d = app(vfs).default_vfs;
        match (*d).xCurrentTimeInt64 {
            Some(f) => f(d, t),
            None => {
                let mut x = 0f64;
                let rc = ((*d).xCurrentTime.unwrap())(d, &mut x);
                *t = (x * 86_400_000.0) as i64;
                rc
            }
        }
    }
}

unsafe extern "C" fn x_close(f: *mut ffi::sqlite3_file) -> c_int {
    guard(|| unsafe {
        let raw = f as *mut RawFile;
        if !(*raw).inner.is_null() {
            drop(Box::from_raw((*raw).inner));
            (*raw).inner = ptr::null_mut();
        }
        (*raw).base.pMethods = ptr::null();
        SQLITE_OK
    })
}

unsafe extern "C" fn x_read(f: *mut ffi::sqlite3_file, buf: *mut c_void, n: c_int, off: i64) -> c_int {
    guard(|| unsafe {
        let b = std::slice::from_raw_parts_mut(buf as *mut u8, n as usize);
        file(f).read(b, off as u64)
    })
}

unsafe extern "C" fn x_write(f: *mut ffi::sqlite3_file, buf: *const c_void, n: c_int, off: i64) -> c_int {
    guard(|| unsafe {
        let b = std::slice::from_raw_parts(buf as *const u8, n as usize);
        file(f).write(b, off as u64)
    })
}

unsafe extern "C" fn x_truncate(f: *mut ffi::sqlite3_file, size: i64) -> c_int {
    guard(|| unsafe { file(f).truncate(size as u64) })
}

unsafe extern "C" fn x_sync(f: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    guard(|| unsafe { file(f).sync(flags) })
}

unsafe extern "C" fn x_file_size(f: *mut ffi::sqlite3_file, out: *mut i64) -> c_int {
    guard(|| unsafe {
        match file(f).size() {
            Ok(s) => {
                *out = s as i64;
                SQLITE_OK
            }
            Err(rc) => rc,
        }
    })
}

unsafe extern "C" fn x_lock(f: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    guard(|| unsafe { file(f).lock(level) })
}

unsafe extern "C" fn x_unlock(f: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    guard(|| unsafe { file(f).unlock(level) })
}

unsafe extern "C" fn x_check_reserved_lock(f: *mut ffi::sqlite3_file, out: *mut c_int) -> c_int {
    guard(|| unsafe {
        match file(f).check_reserved() {
            Ok(b) => {
                *out = b as c_int;
                SQLITE_OK
            }
            Err(rc) => rc,
        }
    })
}

unsafe extern "C" fn x_file_control(f: *mut ffi::sqlite3_file, op: c_int, arg: *mut c_void) -> c_int {
    guard(|| unsafe {
        if op == ffi::SQLITE_FCNTL_PRAGMA {
            let a = arg as *mut *mut c_char;
            let name = cstr(*a.add(1)).unwrap_or("").to_string();
            let value = cstr(*a.add(2)).map(|s| s.to_string());
            return match file(f).pragma(&name, value.as_deref()) {
                None => SQLITE_NOTFOUND,
                Some(Ok(out)) => {
                    if let Some(s) = out {
                        *a = mprintf(&s);
                    }
                    SQLITE_OK
                }
                Some(Err(msg)) => {
                    *a = mprintf(&msg);
                    ffi::SQLITE_ERROR
                }
            };
        }
        file(f).file_control(op, arg)
    })
}

unsafe fn mprintf(s: &str) -> *mut c_char {
    let c = CString::new(s.replace('\0', "")).unwrap();
    unsafe { ffi::sqlite3_mprintf(c"%s".as_ptr(), c.as_ptr()) }
}

unsafe extern "C" fn x_sector_size(f: *mut ffi::sqlite3_file) -> c_int {
    guard(|| unsafe { file(f).sector_size() })
}

unsafe extern "C" fn x_device_characteristics(f: *mut ffi::sqlite3_file) -> c_int {
    guard(|| unsafe { file(f).device_characteristics() })
}

unsafe extern "C" fn x_shm_map(f: *mut ffi::sqlite3_file, region: c_int, size: c_int, extend: c_int, out: *mut *mut c_void) -> c_int {
    unsafe { *out = ptr::null_mut() };
    guard(|| unsafe {
        match file(f).shm_map(region as usize, size as usize, extend != 0) {
            Ok(p) => {
                *out = p as *mut c_void;
                SQLITE_OK
            }
            Err(rc) => {
                *out = ptr::null_mut();
                rc
            }
        }
    })
}

unsafe extern "C" fn x_shm_lock(f: *mut ffi::sqlite3_file, offset: c_int, n: c_int, flags: c_int) -> c_int {
    guard(|| unsafe { file(f).shm_lock(offset as usize, n as usize, flags) })
}

unsafe extern "C" fn x_shm_barrier(_f: *mut ffi::sqlite3_file) {
    std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
}

unsafe extern "C" fn x_shm_unmap(f: *mut ffi::sqlite3_file, delete: c_int) -> c_int {
    guard(|| unsafe { file(f).shm_unmap(delete != 0) })
}

unsafe extern "C" fn x_fetch(f: *mut ffi::sqlite3_file, off: i64, amt: c_int, out: *mut *mut c_void) -> c_int {
    guard(|| unsafe {
        *out = ptr::null_mut();
        match file(f).fetch(off as u64, amt as usize) {
            Ok(p) => {
                *out = p as *mut c_void;
                SQLITE_OK
            }
            Err(rc) => rc,
        }
    })
}

unsafe extern "C" fn x_unfetch(f: *mut ffi::sqlite3_file, off: i64, p: *mut c_void) -> c_int {
    guard(|| unsafe { file(f).unfetch(off as u64, p as *mut u8) })
}
