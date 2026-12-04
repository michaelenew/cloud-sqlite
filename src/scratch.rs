//! Temporary files: rollback journals, sort spill files, temp tables.
//!
//! Each file keeps at most `mem_per_file` bytes in memory, in fixed-size
//! chunks. Least-recently-used chunks overflow to a local directory, or, if
//! none is configured, to objects under `tmp/` in the bucket. Nothing here
//! needs to survive a crash: a crash simply abandons the transaction.

use crate::store::{PutMode, Store};
use crate::vfs::{SQLITE_IOERR, SQLITE_IOERR_SHORT_READ, SQLITE_OK};
use lru::LruCache;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::ffi::c_int;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Clone)]
pub enum Spill {
    Dir(PathBuf),
    Bucket { store: Arc<dyn Store>, prefix: String },
}

#[derive(Clone)]
pub struct ScratchConfig {
    pub chunk: usize,
    pub mem_per_file: usize,
    pub spill: Spill,
}

#[derive(Default, Debug)]
pub struct ScratchStats {
    pub mem_bytes: AtomicU64,
    pub peak_mem_bytes: AtomicU64,
    pub spilled_chunks: AtomicU64,
    pub reloaded_chunks: AtomicU64,
}

struct Chunk {
    data: Box<[u8]>,
    dirty: bool,
}

struct Data {
    size: u64,
    mem: LruCache<u64, Chunk>,
    spilled: HashSet<u64>,
    disk: Option<std::fs::File>,
}

pub struct ScratchFile {
    id: u64,
    cfg: ScratchConfig,
    stats: Arc<ScratchStats>,
    d: Mutex<Data>,
}

impl ScratchFile {
    pub fn new(cfg: ScratchConfig, stats: Arc<ScratchStats>) -> Arc<ScratchFile> {
        Arc::new(ScratchFile {
            id: rand::random(),
            cfg,
            stats,
            d: Mutex::new(Data { size: 0, mem: LruCache::unbounded(), spilled: HashSet::new(), disk: None }),
        })
    }

    fn key(&self, idx: u64) -> String {
        match &self.cfg.spill {
            Spill::Bucket { prefix, .. } => format!("{prefix}{:016x}/{idx:010}", self.id),
            Spill::Dir(_) => unreachable!(),
        }
    }

    pub fn size(&self) -> u64 {
        self.d.lock().size
    }

    fn account(&self, delta: i64) {
        let v = if delta >= 0 {
            self.stats.mem_bytes.fetch_add(delta as u64, Relaxed) + delta as u64
        } else {
            self.stats.mem_bytes.fetch_sub((-delta) as u64, Relaxed) - (-delta) as u64
        };
        self.stats.peak_mem_bytes.fetch_max(v, Relaxed);
    }

    fn spill_out(&self, d: &mut Data, idx: u64, data: &[u8]) -> Result<(), c_int> {
        match &self.cfg.spill {
            Spill::Dir(dir) => {
                use std::os::unix::fs::FileExt;
                if d.disk.is_none() {
                    let p = dir.join(format!("scratch-{:016x}", self.id));
                    let f = std::fs::OpenOptions::new().create(true).truncate(true).read(true).write(true).open(&p).map_err(|_| SQLITE_IOERR)?;
                    let _ = std::fs::remove_file(&p); // unlinked: vanishes on close
                    d.disk = Some(f);
                }
                d.disk.as_ref().unwrap().write_all_at(data, idx * self.cfg.chunk as u64).map_err(|_| SQLITE_IOERR)?;
            }
            Spill::Bucket { store, .. } => {
                store.put(&self.key(idx), data.to_vec(), PutMode::Overwrite).map_err(|e| {
                    log::warn!("scratch spill failed: {e}");
                    SQLITE_IOERR
                })?;
            }
        }
        self.stats.spilled_chunks.fetch_add(1, Relaxed);
        Ok(())
    }

    fn load(&self, d: &mut Data, idx: u64) -> Result<Box<[u8]>, c_int> {
        let mut buf = vec![0u8; self.cfg.chunk];
        match &self.cfg.spill {
            Spill::Dir(_) => {
                use std::os::unix::fs::FileExt;
                d.disk.as_ref().unwrap().read_exact_at(&mut buf, idx * self.cfg.chunk as u64).map_err(|_| SQLITE_IOERR)?;
            }
            Spill::Bucket { store, .. } => {
                let v = store.get(&self.key(idx)).map_err(|e| {
                    log::warn!("scratch reload failed: {e}");
                    SQLITE_IOERR
                })?;
                buf[..v.len()].copy_from_slice(&v);
            }
        }
        self.stats.reloaded_chunks.fetch_add(1, Relaxed);
        Ok(buf.into_boxed_slice())
    }

    /// Bring chunk `idx` into memory (loading or creating it), evicting others.
    fn with_chunk<T>(&self, d: &mut Data, idx: u64, f: impl FnOnce(&mut Chunk) -> T) -> Result<T, c_int> {
        if !d.mem.contains(&idx) {
            // Make room first, so memory never exceeds the budget.
            while !d.mem.is_empty() && (d.mem.len() + 1) * self.cfg.chunk > self.cfg.mem_per_file.max(self.cfg.chunk) {
                let (vidx, victim) = d.mem.pop_lru().unwrap();
                if victim.dirty {
                    if let Err(rc) = self.spill_out(d, vidx, &victim.data) {
                        d.mem.put(vidx, victim);
                        return Err(rc);
                    }
                    d.spilled.insert(vidx);
                }
                self.account(-(self.cfg.chunk as i64));
            }
            let data = if d.spilled.contains(&idx) {
                self.load(d, idx)?
            } else {
                vec![0u8; self.cfg.chunk].into_boxed_slice()
            };
            self.account(self.cfg.chunk as i64);
            d.mem.put(idx, Chunk { data, dirty: false });
        }
        Ok(f(d.mem.get_mut(&idx).unwrap()))
    }

    pub fn read(&self, buf: &mut [u8], off: u64) -> c_int {
        let mut d = self.d.lock();
        let size = d.size;
        let cs = self.cfg.chunk as u64;
        let mut pos = 0usize;
        while pos < buf.len() {
            let at = off + pos as u64;
            if at >= size {
                buf[pos..].fill(0);
                return SQLITE_IOERR_SHORT_READ;
            }
            let idx = at / cs;
            let co = (at % cs) as usize;
            let n = (buf.len() - pos).min(self.cfg.chunk - co).min((size - at) as usize);
            if !d.mem.contains(&idx) && !d.spilled.contains(&idx) {
                buf[pos..pos + n].fill(0);
            } else if let Err(rc) = self.with_chunk(&mut d, idx, |c| buf[pos..pos + n].copy_from_slice(&c.data[co..co + n])) {
                return rc;
            }
            pos += n;
        }
        SQLITE_OK
    }

    pub fn write(&self, buf: &[u8], off: u64) -> c_int {
        let mut d = self.d.lock();
        let cs = self.cfg.chunk as u64;
        let mut pos = 0usize;
        while pos < buf.len() {
            let at = off + pos as u64;
            let idx = at / cs;
            let co = (at % cs) as usize;
            let n = (buf.len() - pos).min(self.cfg.chunk - co);
            if let Err(rc) = self.with_chunk(&mut d, idx, |c| {
                c.data[co..co + n].copy_from_slice(&buf[pos..pos + n]);
                c.dirty = true;
            }) {
                return rc;
            }
            pos += n;
        }
        d.size = d.size.max(off + buf.len() as u64);
        SQLITE_OK
    }

    pub fn truncate(&self, size: u64) -> c_int {
        let mut d = self.d.lock();
        let cs = self.cfg.chunk as u64;
        let keep = size.div_ceil(cs);
        let drop_mem: Vec<u64> = d.mem.iter().map(|(k, _)| *k).filter(|k| *k >= keep).collect();
        for k in drop_mem {
            d.mem.pop(&k);
            self.account(-(self.cfg.chunk as i64));
        }
        d.spilled.retain(|k| *k < keep);
        // Zero the tail of the last chunk so growing again reads zeros.
        if size % cs != 0 && size < d.size {
            let idx = size / cs;
            let co = (size % cs) as usize;
            if (d.mem.contains(&idx) || d.spilled.contains(&idx))
                && let Err(rc) = self.with_chunk(&mut d, idx, |c| {
                    c.data[co..].fill(0);
                    c.dirty = true;
                })
            {
                return rc;
            }
        }
        d.size = size;
        SQLITE_OK
    }
}

impl Drop for ScratchFile {
    fn drop(&mut self) {
        let (n, spilled): (usize, Vec<u64>) = {
            let d = self.d.get_mut();
            (d.mem.len(), d.spilled.iter().copied().collect())
        };
        self.stats.mem_bytes.fetch_sub((n * self.cfg.chunk) as u64, Relaxed);
        if let Spill::Bucket { store, .. } = &self.cfg.spill {
            let keys: Vec<String> = spilled.iter().map(|i| self.key(*i)).collect();
            if !keys.is_empty() {
                let store = store.clone();
                std::thread::spawn(move || {
                    for k in keys {
                        let _ = store.delete(&k);
                    }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemStore;

    #[test]
    fn spills_and_reloads_to_bucket() {
        let store = MemStore::new();
        let stats = Arc::new(ScratchStats::default());
        let cfg = ScratchConfig { chunk: 1024, mem_per_file: 4096, spill: Spill::Bucket { store: store.clone(), prefix: "tmp/".into() } };
        let f = ScratchFile::new(cfg, stats.clone());
        let data: Vec<u8> = (0..100_000u32).map(|i| (i * 7 % 251) as u8).collect();
        assert_eq!(f.write(&data, 3), SQLITE_OK);
        assert!(stats.peak_mem_bytes.load(Relaxed) <= 4096);
        assert!(stats.spilled_chunks.load(Relaxed) > 0);
        let mut back = vec![0u8; data.len()];
        assert_eq!(f.read(&mut back, 3), SQLITE_OK);
        assert_eq!(back, data);
        assert_eq!(f.truncate(50), SQLITE_OK);
        assert_eq!(f.write(&[9], 60), SQLITE_OK);
        let mut t = vec![0u8; 61];
        assert_eq!(f.read(&mut t, 0), SQLITE_OK);
        assert_eq!(&t[3..50], &data[..47]);
        assert!(t[50..60].iter().all(|b| *b == 0));
        assert_eq!(t[60], 9);
        assert_eq!(f.read(&mut [0u8; 10], 60), SQLITE_IOERR_SHORT_READ);
    }
}
