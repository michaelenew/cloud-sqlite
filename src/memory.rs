//! How much memory cloud-sqlite may use, worked out from the machine.
//!
//! One budget covers everything cloud-sqlite holds: cached pages, pages
//! prepared ahead of a scan, changed pages waiting to be uploaded,
//! temporary files, merging, and reads in flight. By default it is a
//! quarter of the memory the process may use: the container's limit (its
//! memory cgroup, v1 or v2, the smallest limit on the way up), or the
//! machine's memory when there is no limit; at least 8 MiB and at most
//! 256 MiB. The rest is left for SQLite itself, the application, and the
//! operating system's cache of local files (which a container's limit also
//! counts).

use std::path::{Path, PathBuf};

pub const MIN_BUDGET: usize = 8 << 20;
pub const MAX_BUDGET: usize = 256 << 20;

/// The memory this process may use: its cgroup's limit, else the
/// machine's memory. `None` if neither can be read.
pub fn limit() -> Option<u64> {
    let cg = cgroup_limit();
    let ram = machine_memory();
    match (cg, ram) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The default budget for a process with `limit` bytes of memory.
pub fn budget_for(limit: Option<u64>) -> usize {
    match limit {
        Some(l) => ((l / 4) as usize).clamp(MIN_BUDGET, MAX_BUDGET),
        None => MAX_BUDGET,
    }
}

/// The default budget for this process.
pub fn auto_budget() -> usize {
    static B: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *B.get_or_init(|| {
        let l = limit();
        let b = budget_for(l);
        log::debug!("memory limit {l:?}, cloud-sqlite budget {} MiB", b >> 20);
        b
    })
}

fn machine_memory() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kb: u64 = s.lines().find(|l| l.starts_with("MemTotal:"))?.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

fn cgroup_limit() -> Option<u64> {
    let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    cgroup_limit_in(Path::new("/sys/fs/cgroup"), &own)
}

/// The smallest memory limit on the way from this process's cgroup (as
/// `/proc/self/cgroup` names it) up to the root, under `root`.
fn cgroup_limit_in(root: &Path, own: &str) -> Option<u64> {
    let mut best: Option<u64> = None;
    let mut take = |v: Option<u64>| {
        if let Some(v) = v {
            best = Some(best.map_or(v, |b| b.min(v)));
        }
    };
    for line in own.lines() {
        let mut f = line.splitn(3, ':');
        let (_, ctrls, path) = (f.next()?, f.next()?, f.next()?);
        let path = path.trim_start_matches('/');
        if ctrls.split(',').any(|c| c == "memory") {
            // v1: the memory hierarchy has its own mount.
            for dir in up(&root.join("memory"), path) {
                take(read_limit(&dir.join("memory.limit_in_bytes")));
            }
        } else if ctrls.is_empty() {
            // v2: one unified hierarchy.
            for dir in up(root, path) {
                take(read_limit(&dir.join("memory.max")));
            }
        }
    }
    best
}

/// `base/path`, then each of its parents up to `base`.
fn up(base: &Path, path: &str) -> Vec<PathBuf> {
    let mut out = vec![];
    let mut p = PathBuf::from(path);
    loop {
        out.push(base.join(&p));
        if !p.pop() {
            break;
        }
    }
    out
}

/// A limit file's value; "max" and values near the largest number (what
/// v1 reports for "no limit") are no limit.
fn read_limit(f: &Path) -> Option<u64> {
    let s = std::fs::read_to_string(f).ok()?;
    let v: u64 = s.trim().parse().ok()?;
    (v < 1 << 60).then_some(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_follows_the_limit() {
        assert_eq!(budget_for(Some(64 << 20)), 16 << 20);
        assert_eq!(budget_for(Some(16 << 20)), MIN_BUDGET);
        assert_eq!(budget_for(Some(16 << 30)), MAX_BUDGET);
        assert_eq!(budget_for(None), MAX_BUDGET);
    }

    #[test]
    fn cgroup_limits_are_read_from_v1_and_v2() {
        let d = std::env::temp_dir().join(format!("csq-cgroup-test-{}", rand::random::<u64>()));
        // v1: a limit on a parent applies to its children.
        let leaf = d.join("memory/a/b");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::write(d.join("memory/memory.limit_in_bytes"), "9223372036854771712\n").unwrap();
        std::fs::write(d.join("memory/a/memory.limit_in_bytes"), "268435456\n").unwrap();
        std::fs::write(leaf.join("memory.limit_in_bytes"), "9223372036854771712\n").unwrap();
        assert_eq!(cgroup_limit_in(&d, "4:memory:/a/b\n1:cpu:/\n"), Some(256 << 20));
        // v2: "max" is no limit.
        let v2 = d.join("v2");
        std::fs::create_dir_all(v2.join("svc")).unwrap();
        std::fs::write(v2.join("svc/memory.max"), "max\n").unwrap();
        assert_eq!(cgroup_limit_in(&v2, "0::/svc\n"), None);
        std::fs::write(v2.join("svc/memory.max"), "134217728\n").unwrap();
        assert_eq!(cgroup_limit_in(&v2, "0::/svc\n"), Some(128 << 20));
        std::fs::remove_dir_all(&d).unwrap();
    }
}
