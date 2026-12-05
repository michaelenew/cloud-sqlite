//! Real object stores (S3 and S3-compatible, Google Cloud Storage, Azure)
//! through the `object_store` crate. Enabled with the `s3` feature.
//!
//! The one hard requirement on a store is an upload that succeeds only if
//! the object does not exist yet: it is how exactly one of two racing
//! writers wins. `tests/stores.rs` checks it against a given bucket.

use crate::store::{ObjectMeta, PutMode, Result, Store, StoreError};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutOptions, PutPayload};
use std::sync::Arc;

pub struct ObjStore {
    inner: Arc<dyn ObjectStore>,
    rt: tokio::runtime::Runtime,
}

impl ObjStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Arc<ObjStore> {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().expect("tokio runtime");
        Arc::new(ObjStore { inner, rt })
    }

    /// S3 or an S3-compatible service. `endpoint` is for non-AWS services
    /// (MinIO, R2, ...); credentials come from the usual AWS environment.
    pub fn s3(bucket: &str, endpoint: Option<&str>) -> std::result::Result<Arc<ObjStore>, String> {
        let mut b = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
        if let Some(e) = endpoint {
            b = b.with_endpoint(e).with_allow_http(e.starts_with("http://")).with_virtual_hosted_style_request(false);
        }
        Ok(Self::new(Arc::new(b.build().map_err(|e| e.to_string())?)))
    }

    /// Google Cloud Storage. Credentials come from the usual `GOOGLE_*`
    /// environment variables (for example `GOOGLE_SERVICE_ACCOUNT` naming a
    /// service-account file). For an emulator, pass a service-account key
    /// with `"disable_oauth": true` and `"gcs_base_url"` in
    /// `GOOGLE_SERVICE_ACCOUNT_KEY`.
    pub fn gcs(bucket: &str) -> std::result::Result<Arc<ObjStore>, String> {
        let b = object_store::gcp::GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket);
        Ok(Self::new(Arc::new(b.build().map_err(|e| e.to_string())?)))
    }

    /// An Azure Blob Storage container. Account and credentials come from
    /// the usual `AZURE_*` environment variables (for example
    /// `AZURE_STORAGE_ACCOUNT_NAME` and `AZURE_STORAGE_ACCOUNT_KEY`). Set
    /// `AZURE_STORAGE_USE_EMULATOR=true` for the Azurite emulator.
    pub fn azure(container: &str) -> std::result::Result<Arc<ObjStore>, String> {
        let b = object_store::azure::MicrosoftAzureBuilder::from_env().with_container_name(container);
        Ok(Self::new(Arc::new(b.build().map_err(|e| e.to_string())?)))
    }

    fn run<F: std::future::Future>(&self, f: F) -> F::Output {
        self.rt.block_on(f)
    }
}

fn map(e: object_store::Error) -> StoreError {
    match e {
        object_store::Error::NotFound { .. } => StoreError::NotFound,
        object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. } => StoreError::AlreadyExists,
        e => StoreError::Other(e.to_string()),
    }
}

impl Store for ObjStore {
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>> {
        let p = Path::from(key);
        self.run(async {
            let range = if end == u64::MAX { GetRange::Offset(start) } else { GetRange::Bounded(start..end) };
            let r = self.inner.get_opts(&p, GetOptions { range: Some(range), ..Default::default() }).await;
            let r = match r {
                Ok(r) => r,
                Err(object_store::Error::NotFound { .. }) => return Err(StoreError::NotFound),
                Err(e) => {
                    // Probably a range past the end: clamp to the real size and retry.
                    let size = self.inner.head(&p).await.map_err(map)?.size;
                    let (s, e2) = (start.min(size), end.min(size));
                    if s >= e2 {
                        return Ok(vec![]);
                    }
                    let _ = e;
                    return Ok(self.inner.get_range(&p, s..e2).await.map_err(map)?.to_vec());
                }
            };
            Ok(r.bytes().await.map_err(map)?.to_vec())
        })
    }

    fn put(&self, key: &str, data: Vec<u8>, mode: PutMode) -> Result<()> {
        let p = Path::from(key);
        let mode = match mode {
            PutMode::Overwrite => object_store::PutMode::Overwrite,
            PutMode::Create => object_store::PutMode::Create,
        };
        self.run(async {
            self.inner
                .put_opts(&p, PutPayload::from(data), PutOptions { mode, ..Default::default() })
                .await
                .map(|_| ())
                .map_err(map)
        })
    }

    fn delete(&self, key: &str) -> Result<()> {
        match self.run(self.inner.delete(&Path::from(key))) {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(map(e)),
        }
    }

    fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<ObjectMeta>> {
        // object_store lists by path segment, so list the directory part and
        // filter on the full prefix.
        let dir = match prefix.rfind('/') {
            Some(i) => &prefix[..i],
            None => "",
        };
        let p = if dir.is_empty() { None } else { Some(Path::from(dir)) };
        self.run(async {
            let stream = match start_after {
                Some(s) => self.inner.list_with_offset(p.as_ref(), &Path::from(s)),
                None => self.inner.list(p.as_ref()),
            };
            let items: Vec<object_store::ObjectMeta> = stream.try_collect().await.map_err(map)?;
            let mut out: Vec<ObjectMeta> = items
                .into_iter()
                .map(|m| ObjectMeta { key: m.location.to_string(), size: m.size, modified_ms: m.last_modified.timestamp_millis() as u64 })
                .filter(|m| m.key.starts_with(prefix) && start_after.is_none_or(|s| m.key.as_str() > s))
                .collect();
            out.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(out)
        })
    }
}
