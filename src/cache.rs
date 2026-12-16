//! Local caches in front of the bucket.
//!
//! Everything cached is keyed by where it is stored in the bucket. Stored
//! objects never change, so a cached entry can never be stale: eviction is
//! just forgetting, and nothing ever needs invalidating.
//!
//! Memory holds two classes. "Hot" entries (b-tree interior pages, page 1,
//! manifest leaves) are on the path of every lookup and are evicted only
//! once they exceed their share of the budget; everything else is plain LRU.

use crate::format::{Loc, ObjRef};
use lru::LruCache;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Key {
    pub obj: ObjRef,
    pub off: u32,
}

impl From<&Loc> for Key {
    /// Pages of a column group share its offset: their keys add their index
    /// in it (groups are at least 256 bytes long, so keys never collide).
    fn from(l: &Loc) -> Key {
        Key { obj: l.obj, off: l.off + l.slot() as u32 }
    }
}

#[derive(Clone)]
pub enum Entry {
    Page(Arc<[u8]>),
    /// A page still in its stored (compressed) form: read ahead but not yet
    /// used. Decoded on first use.
    Raw(Arc<[u8]>),
    Leaf(Arc<Vec<Loc>>),
}

impl Entry {
    fn bytes(&self) -> usize {
        64 + match self {
            Entry::Page(p) | Entry::Raw(p) => p.len(),
            Entry::Leaf(l) => l.len() * std::mem::size_of::<Loc>(),
        }
    }
}

#[derive(Default, Debug)]
pub struct CacheStats {
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub disk_hits: AtomicU64,
    pub evictions: AtomicU64,
}

struct Inner {
    hot: LruCache<Key, Entry>,
    cold: LruCache<Key, Entry>,
    hot_bytes: usize,
    cold_bytes: usize,
}

pub struct MemCache {
    inner: Mutex<Inner>,
    budget: usize,
    /// Hot entries may use at most this share of the budget.
    hot_share: f64,
    pub stats: CacheStats,
    disk: Option<DiskCache>,
}

impl MemCache {
    pub fn new(budget: usize, disk: Option<DiskCache>) -> MemCache {
        MemCache {
            inner: Mutex::new(Inner { hot: LruCache::unbounded(), cold: LruCache::unbounded(), hot_bytes: 0, cold_bytes: 0 }),
            budget,
            hot_share: 0.5,
            stats: CacheStats::default(),
            disk,
        }
    }

    pub fn budget(&self) -> usize {
        self.budget
    }

    pub fn used(&self) -> usize {
        let i = self.inner.lock();
        i.hot_bytes + i.cold_bytes
    }

    /// Whether `k` is cached, without counting a hit or touching recency.
    pub fn contains(&self, k: &Key) -> bool {
        {
            let i = self.inner.lock();
            if i.hot.contains(k) || i.cold.contains(k) {
                return true;
            }
        }
        self.disk.as_ref().is_some_and(|d| d.contains(k))
    }

    /// Whether `k` is cached. If it is in memory, mark it recently used, so
    /// that a page read ahead of time stays until it is read. Counts no hit.
    pub fn touch(&self, k: &Key) -> bool {
        {
            let mut i = self.inner.lock();
            if i.hot.promote(k) || i.cold.promote(k) {
                return true;
            }
        }
        self.disk.as_ref().is_some_and(|d| d.contains(k))
    }

    pub fn get(&self, k: &Key) -> Option<Entry> {
        {
            let mut i = self.inner.lock();
            if let Some(e) = i.hot.get(k) {
                self.stats.hits.fetch_add(1, Relaxed);
                return Some(e.clone());
            }
            if let Some(e) = i.cold.get(k) {
                self.stats.hits.fetch_add(1, Relaxed);
                return Some(e.clone());
            }
        }
        if let Some(d) = &self.disk
            && let Some(p) = d.get(k)
        {
            self.stats.disk_hits.fetch_add(1, Relaxed);
            let e = Entry::Page(p.into());
            self.insert_mem(*k, e.clone(), false);
            return Some(e);
        }
        self.stats.misses.fetch_add(1, Relaxed);
        None
    }

    pub fn insert(&self, k: Key, e: Entry, hot: bool) {
        if let (Some(d), Entry::Page(p)) = (&self.disk, &e) {
            d.put(k, p);
        }
        self.insert_mem(k, e, hot);
    }

    fn insert_mem(&self, k: Key, e: Entry, hot: bool) {
        let sz = e.bytes();
        if sz > self.budget {
            return;
        }
        let mut i = self.inner.lock();
        if let Some(old) = i.hot.pop(&k) {
            i.hot_bytes -= old.bytes();
        }
        if let Some(old) = i.cold.pop(&k) {
            i.cold_bytes -= old.bytes();
        }
        if hot {
            i.hot.put(k, e);
            i.hot_bytes += sz;
        } else {
            i.cold.put(k, e);
            i.cold_bytes += sz;
        }
        let hot_cap = (self.budget as f64 * self.hot_share) as usize;
        while i.hot_bytes + i.cold_bytes > self.budget {
            let take_hot = i.hot_bytes > hot_cap || i.cold.is_empty();
            let popped = if take_hot { i.hot.pop_lru() } else { i.cold.pop_lru() };
            match popped {
                Some((_, v)) => {
                    if take_hot {
                        i.hot_bytes -= v.bytes();
                    } else {
                        i.cold_bytes -= v.bytes();
                    }
                    self.stats.evictions.fetch_add(1, Relaxed);
                }
                None => break,
            }
        }
    }

    /// Drop an entry early (for example a page a scan has moved past).
    pub fn demote(&self, k: &Key) {
        let mut i = self.inner.lock();
        if let Some(v) = i.cold.pop(k) {
            // Re-insert at the least-recently-used end by evicting it now.
            i.cold_bytes -= v.bytes();
        }
    }
}

/// Optional on-disk tier: append-only slab files with a fixed total budget.
/// When full, the oldest slab is deleted whole (first in, first out).
pub struct DiskCache {
    dir: PathBuf,
    slab_bytes: u64,
    max_slabs: usize,
    st: Mutex<DiskState>,
}

struct DiskState {
    index: HashMap<Key, (u64, u64, u32)>, // slab, offset, len
    slabs: std::collections::VecDeque<(u64, File, Vec<Key>)>,
    next_slab: u64,
    cur_len: u64,
}

impl Drop for DiskCache {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl DiskCache {
    /// A cache in a new subdirectory of `dir`, of its own: two caches never
    /// share files, even when given the same directory. It starts empty
    /// (entries are only useful with an index, which is in memory) and is
    /// removed when the cache is dropped.
    pub fn new(dir: PathBuf, budget: u64) -> std::io::Result<DiskCache> {
        let dir = dir.join(format!("{}-{:016x}", std::process::id(), rand::random::<u64>()));
        std::fs::create_dir_all(&dir)?;
        let slab_bytes = (budget / 8).clamp(1 << 20, 64 << 20);
        let max_slabs = (budget / slab_bytes).max(2) as usize;
        Ok(DiskCache {
            dir,
            slab_bytes,
            max_slabs,
            st: Mutex::new(DiskState { index: HashMap::new(), slabs: Default::default(), next_slab: 0, cur_len: u64::MAX }),
        })
    }

    fn contains(&self, k: &Key) -> bool {
        self.st.lock().index.contains_key(k)
    }

    fn get(&self, k: &Key) -> Option<Vec<u8>> {
        use std::os::unix::fs::FileExt;
        let st = self.st.lock();
        let &(slab, off, len) = st.index.get(k)?;
        let (_, f, _) = st.slabs.iter().find(|(n, _, _)| *n == slab)?;
        let mut buf = vec![0; len as usize];
        f.read_exact_at(&mut buf, off).ok()?;
        Some(buf)
    }

    fn put(&self, k: Key, data: &[u8]) {
        use std::os::unix::fs::FileExt;
        let mut st = self.st.lock();
        if st.index.contains_key(&k) {
            return;
        }
        if st.cur_len.saturating_add(data.len() as u64) > self.slab_bytes {
            if st.slabs.len() >= self.max_slabs
                && let Some((n, _, keys)) = st.slabs.pop_front()
            {
                for key in keys {
                    st.index.remove(&key);
                }
                let _ = std::fs::remove_file(self.dir.join(format!("{n}.slab")));
            }
            let n = st.next_slab;
            st.next_slab += 1;
            match std::fs::OpenOptions::new().create(true).truncate(true).read(true).write(true).open(self.dir.join(format!("{n}.slab"))) {
                Ok(f) => st.slabs.push_back((n, f, vec![])),
                Err(e) => {
                    log::warn!("disk cache disabled for this write: {e}");
                    return;
                }
            }
            st.cur_len = 0;
        }
        let off = st.cur_len;
        let (n, f, keys) = st.slabs.back_mut().unwrap();
        if f.write_all_at(data, off).is_err() {
            return;
        }
        keys.push(k);
        let n = *n;
        st.cur_len += data.len() as u64;
        st.index.insert(k, (n, off, data.len() as u32));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::ObjRef;

    #[test]
    fn disk_caches_sharing_a_directory_keep_apart() {
        let dir = std::env::temp_dir().join(format!("csq-cache-test-{}", rand::random::<u64>()));
        let a = DiskCache::new(dir.clone(), 8 << 20).unwrap();
        let k = Key { obj: ObjRef::seg(1), off: 0 };
        a.put(k, &[1u8; 100]);
        // A second cache on the same directory must not clobber the first.
        let b = DiskCache::new(dir.clone(), 8 << 20).unwrap();
        b.put(k, &[2u8; 100]);
        assert_eq!(a.get(&k).unwrap(), vec![1u8; 100]);
        assert_eq!(b.get(&k).unwrap(), vec![2u8; 100]);
        let sub = a.dir.clone();
        drop(a);
        assert!(!sub.exists(), "a cache removes its files when dropped");
        drop(b);
        let _ = std::fs::remove_dir_all(dir);
    }
}
