//! cloudsqlite: SQLite whose database lives in object storage.
//!
//! ```no_run
//! use std::sync::Arc;
//! let store = cloudsqlite::store::FsStore::new("/tmp/bucket").unwrap();
//! let vfs = cloudsqlite::register("cloud", cloudsqlite::Config::new(store)).unwrap();
//! // Then open "mydb" with SQLite using the VFS named "cloud".
//! ```

pub mod btree;
pub mod cache;
pub mod cloudvfs;
pub mod colgroup;
pub mod engine;
pub mod format;
pub mod groups;
pub mod hints;
pub mod localdisk;
pub mod memory;
pub mod projection;
pub mod lock;
pub mod pagemap;
pub mod readahead;
pub mod scratch;
pub mod store;
pub mod tracker;
#[cfg(feature = "s3")]
pub mod s3;
pub mod vfs;
pub mod wal;

pub use cloudvfs::{CloudVfs, IOERR_CONFLICT, IOERR_IN_DOUBT, IOERR_STORE};
pub use engine::Config;
use std::sync::Arc;

/// Register a VFS named `name` backed by `cfg`. Database `x` opened through
/// it lives under `{cfg.prefix}x/` in the store.
pub fn register(name: &str, cfg: Config) -> Result<Arc<CloudVfs>, std::ffi::c_int> {
    let v = CloudVfs::new(cfg);
    vfs::register(name, v.clone(), false)?;
    hints::install();
    Ok(v)
}
