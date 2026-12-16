//! Object storage abstraction.
//!
//! The engine needs only five operations: ranged read, whole put (with an
//! optional "only if absent" condition), delete, and list. Everything is
//! synchronous; parallelism is done with threads by the caller.

use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("object not found")]
    NotFound,
    /// A create-only put found the key already present.
    #[error("object already exists")]
    AlreadyExists,
    /// Anything else. The operation may or may not have taken effect.
    #[error("store error: {0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, StoreError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutMode {
    Overwrite,
    /// Succeed only if no object exists under the key (S3 `If-None-Match: *`).
    Create,
}

#[derive(Debug, Clone)]
pub struct ObjectMeta {
    pub key: String,
    pub size: u64,
    pub modified_ms: u64,
}

pub trait Store: Send + Sync + 'static {
    /// Bytes `[start, end)`, clamped to the object's size.
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>>;
    fn put(&self, key: &str, data: Vec<u8>, mode: PutMode) -> Result<()>;
    /// Deleting a missing object is not an error.
    fn delete(&self, key: &str) -> Result<()>;
    /// All objects under `prefix` with key > `start_after`, sorted by key.
    fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<ObjectMeta>>;

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.get_range(key, 0, u64::MAX)
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

// ---------------------------------------------------------------------------
// Request counting
// ---------------------------------------------------------------------------

#[derive(Default, Debug)]
pub struct StoreStats {
    pub gets: AtomicU64,
    pub get_bytes: AtomicU64,
    pub puts: AtomicU64,
    pub put_bytes: AtomicU64,
    pub lists: AtomicU64,
    pub deletes: AtomicU64,
}

impl StoreStats {
    pub fn snapshot(&self) -> [u64; 6] {
        [
            self.gets.load(Relaxed),
            self.get_bytes.load(Relaxed),
            self.puts.load(Relaxed),
            self.put_bytes.load(Relaxed),
            self.lists.load(Relaxed),
            self.deletes.load(Relaxed),
        ]
    }
}

/// Wraps a store and counts requests and bytes.
pub struct Counting {
    pub inner: Arc<dyn Store>,
    pub stats: StoreStats,
}

impl Counting {
    pub fn new(inner: Arc<dyn Store>) -> Self {
        Counting { inner, stats: StoreStats::default() }
    }
}

impl Store for Counting {
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>> {
        self.stats.gets.fetch_add(1, Relaxed);
        let r = self.inner.get_range(key, start, end);
        if let Ok(v) = &r {
            self.stats.get_bytes.fetch_add(v.len() as u64, Relaxed);
        }
        r
    }
    fn put(&self, key: &str, data: Vec<u8>, mode: PutMode) -> Result<()> {
        self.stats.puts.fetch_add(1, Relaxed);
        self.stats.put_bytes.fetch_add(data.len() as u64, Relaxed);
        self.inner.put(key, data, mode)
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.stats.deletes.fetch_add(1, Relaxed);
        self.inner.delete(key)
    }
    fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<ObjectMeta>> {
        self.stats.lists.fetch_add(1, Relaxed);
        self.inner.list(prefix, start_after)
    }
}

// ---------------------------------------------------------------------------
// In-memory store with fault injection (for tests and simulation)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct Faults {
    /// Added to every request.
    pub latency: Duration,
    /// Probability that a get fails.
    pub get_error: f64,
    /// Probability that a put fails without taking effect.
    pub put_error: f64,
    /// Probability that a put takes effect but still reports failure
    /// (a timeout after the server applied it).
    pub put_ambiguous: f64,
}

pub struct MemStore {
    objects: Mutex<BTreeMap<String, (Arc<Vec<u8>>, u64)>>,
    faults: Mutex<Faults>,
    rng: Mutex<StdRng>,
}

impl MemStore {
    pub fn new() -> Arc<MemStore> {
        Self::with_seed(rand::random())
    }
    pub fn with_seed(seed: u64) -> Arc<MemStore> {
        Arc::new(MemStore {
            objects: Mutex::new(BTreeMap::new()),
            faults: Mutex::new(Faults::default()),
            rng: Mutex::new(StdRng::seed_from_u64(seed)),
        })
    }
    pub fn set_faults(&self, f: Faults) {
        *self.faults.lock() = f;
    }
    pub fn faults(&self) -> Faults {
        self.faults.lock().clone()
    }
    pub fn total_bytes(&self) -> u64 {
        self.objects.lock().values().map(|(v, _)| v.len() as u64).sum()
    }
    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().keys().cloned().collect()
    }
    /// Test hook: set an object's modification time.
    pub fn set_modified(&self, key: &str, ms: u64) {
        if let Some(e) = self.objects.lock().get_mut(key) {
            e.1 = ms;
        }
    }
    fn roll(&self, p: f64) -> bool {
        p > 0.0 && self.rng.lock().random::<f64>() < p
    }
    fn delay(&self) {
        let l = self.faults.lock().latency;
        if !l.is_zero() {
            std::thread::sleep(l);
        }
    }
}

impl Store for MemStore {
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>> {
        self.delay();
        if self.roll(self.faults.lock().get_error) {
            return Err(StoreError::Other("injected get failure".into()));
        }
        let o = self.objects.lock();
        let (v, _) = o.get(key).ok_or(StoreError::NotFound)?;
        let s = (start as usize).min(v.len());
        let e = (end.min(v.len() as u64) as usize).max(s);
        Ok(v[s..e].to_vec())
    }
    fn put(&self, key: &str, data: Vec<u8>, mode: PutMode) -> Result<()> {
        self.delay();
        let f = self.faults.lock().clone();
        if self.roll(f.put_error) {
            return Err(StoreError::Other("injected put failure".into()));
        }
        {
            let mut o = self.objects.lock();
            if mode == PutMode::Create && o.contains_key(key) {
                return Err(StoreError::AlreadyExists);
            }
            o.insert(key.to_string(), (Arc::new(data), now_ms()));
        }
        if self.roll(f.put_ambiguous) {
            return Err(StoreError::Other("injected timeout after put applied".into()));
        }
        Ok(())
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.delay();
        self.objects.lock().remove(key);
        Ok(())
    }
    fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<ObjectMeta>> {
        self.delay();
        let o = self.objects.lock();
        Ok(o.range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .filter(|(k, _)| start_after.is_none_or(|s| k.as_str() > s))
            .map(|(k, (v, t))| ObjectMeta { key: k.clone(), size: v.len() as u64, modified_ms: *t })
            .collect())
    }
}

// ---------------------------------------------------------------------------
// Local directory store (for demos, and for the CLI without a cloud account)
// ---------------------------------------------------------------------------

pub struct FsStore {
    root: PathBuf,
}

impl FsStore {
    pub fn new(root: impl AsRef<Path>) -> std::io::Result<Arc<FsStore>> {
        std::fs::create_dir_all(root.as_ref())?;
        Ok(Arc::new(FsStore { root: root.as_ref().to_path_buf() }))
    }
    fn path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }
}

fn io(e: std::io::Error) -> StoreError {
    if e.kind() == std::io::ErrorKind::NotFound { StoreError::NotFound } else { StoreError::Other(e.to_string()) }
}

impl Store for FsStore {
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>> {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = std::fs::File::open(self.path(key)).map_err(io)?;
        let len = f.metadata().map_err(io)?.len();
        let s = start.min(len);
        let e = end.min(len).max(s);
        f.seek(SeekFrom::Start(s)).map_err(io)?;
        let mut buf = vec![0; (e - s) as usize];
        f.read_exact(&mut buf).map_err(io)?;
        Ok(buf)
    }
    fn put(&self, key: &str, data: Vec<u8>, mode: PutMode) -> Result<()> {
        let p = self.path(key);
        if let Some(d) = p.parent() {
            std::fs::create_dir_all(d).map_err(io)?;
        }
        let tmp = p.with_file_name(format!(".tmp-{:016x}", rand::random::<u64>()));
        std::fs::write(&tmp, &data).map_err(io)?;
        let r = match mode {
            // hard_link fails if the target exists: an atomic create-only.
            PutMode::Create => std::fs::hard_link(&tmp, &p).map_err(|e| {
                if e.kind() == std::io::ErrorKind::AlreadyExists { StoreError::AlreadyExists } else { io(e) }
            }),
            PutMode::Overwrite => std::fs::rename(&tmp, &p).map_err(io),
        };
        let _ = std::fs::remove_file(&tmp);
        r
    }
    fn delete(&self, key: &str) -> Result<()> {
        match std::fs::remove_file(self.path(key)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(io(e)),
            _ => Ok(()),
        }
    }
    fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<ObjectMeta>> {
        let mut out = vec![];
        let mut stack = vec![self.root.clone()];
        while let Some(dir) = stack.pop() {
            let rd = match std::fs::read_dir(&dir) {
                Ok(r) => r,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(io(e)),
            };
            for ent in rd {
                let ent = ent.map_err(io)?;
                let md = ent.metadata().map_err(io)?;
                if md.is_dir() {
                    stack.push(ent.path());
                    continue;
                }
                let rel = ent.path().strip_prefix(&self.root).unwrap().to_string_lossy().replace('\\', "/");
                if rel.rsplit('/').next().is_some_and(|n| n.starts_with(".tmp-")) {
                    continue;
                }
                if rel.starts_with(prefix) && start_after.is_none_or(|s| rel.as_str() > s) {
                    let modified_ms = md
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    out.push(ObjectMeta { key: rel, size: md.len(), modified_ms });
                }
            }
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}
