//! The machine's own disk, used by default for the second-level page cache
//! and for temporary files that outgrow memory (sorts, big joins, rollback
//! journals). Reading a local disk costs microseconds; the bucket costs a
//! round trip, so falling back to the bucket is only for machines without
//! a usable disk.
//!
//! Each process works in its own directory under the system's temporary
//! directory, `cloudsqlite-local-{pid}-{random}`, removed when the process exits.
//! Directories left by processes that died are removed by the next process
//! that starts.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

static BASE: OnceLock<Option<PathBuf>> = OnceLock::new();

/// This process's directory on the local disk, if one could be made.
pub fn base() -> Option<&'static Path> {
    BASE.get_or_init(init).as_deref()
}

fn init() -> Option<PathBuf> {
    let tmp = std::env::temp_dir();
    remove_stale(&tmp);
    let d = tmp.join(format!("cloudsqlite-local-{}-{:08x}", std::process::id(), rand::random::<u32>()));
    std::fs::create_dir_all(&d).ok()?;
    let probe = d.join(".probe");
    std::fs::write(&probe, b"ok").ok()?;
    std::fs::remove_file(&probe).ok()?;
    unsafe {
        libc::atexit(remove_base);
    }
    Some(d)
}

extern "C" fn remove_base() {
    if let Some(Some(d)) = BASE.get() {
        let _ = std::fs::remove_dir_all(d);
    }
}

/// Remove directories of processes that are gone. Only directories untouched
/// for ten minutes: a process id seen from another container may belong to
/// a live process there.
fn remove_stale(tmp: &Path) {
    let Ok(rd) = std::fs::read_dir(tmp) else { return };
    for e in rd.flatten() {
        let name = e.file_name();
        let Some(rest) = name.to_str().and_then(|n| n.strip_prefix("cloudsqlite-local-")) else { continue };
        let Some(pid) = rest.split('-').next().and_then(|p| p.parse::<i32>().ok()) else { continue };
        if pid as u32 == std::process::id() || alive(pid) {
            continue;
        }
        let old = e.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|age| age > Duration::from_secs(600));
        if old {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
}

fn alive(pid: i32) -> bool {
    if pid <= 0 {
        return true;
    }
    let r = unsafe { libc::kill(pid, 0) };
    r == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// Bytes free for this user on the file system holding `dir`.
pub fn available(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return None;
    }
    Some(s.f_bavail as u64 * s.f_frsize as u64)
}

/// Default size of one database's disk cache: a quarter of the free space,
/// at most 16 GiB; none if that is under 256 MiB.
pub fn cache_budget(dir: &Path) -> Option<u64> {
    let b = (available(dir)? / 4).min(16 << 30);
    (b >= 256 << 20).then_some(b)
}
