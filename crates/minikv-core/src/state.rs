//! Shared coordinator configuration and serialized object mutations.

use crate::Error;
use crate::replication::remote_delete;
use crate::storage::KeyValuePair;
use crate::volumes::{key_to_volume, validate_placement};
use crate::{body::Body, journal};

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::locking::KeyLock;
use crate::record::{Deleted, Record};
use crate::storage::MetadataStore;

/// Central application state, shared via `Arc<AppState>`.
pub struct AppState {
    /// Metadata backend. The server uses SQLite on a local disk.
    pub db: Arc<dyn MetadataStore>,

    /// Per-key write lock map. This is used to prevent concurrent PUT/DELETE on the same key.
    pub key_lock: KeyLock,

    /// Ordered list of all volume server addresses.
    pub volumes: Vec<String>,

    /// Optional fallback for absent keys in redirect mode.
    pub fallback: Option<String>,

    /// Number of replicas to write per PUT.
    pub replicas: usize,

    /// Number of subvolume shards per volume server (1 = no subvolumes).
    pub subvolumes: usize,

    /// If `true`, DELETE is only allowed after an UNLINK (soft-delete first).
    pub protect: bool,

    /// If `true`, compute and store a BLAKE3 checksum for each object body.
    pub checksum: bool,

    /// Timeout for HEAD requests to volume servers during GET redirect.
    pub vol_timeout: Duration,

    /// Shared HTTP client for all volume server communication.
    pub http_client: reqwest::Client,

    /// Maps internal volume address (e.g. `"volume1:8080"`) to its
    /// public-facing address (e.g. `"localhost:8001"`).
    ///
    /// Built once at startup from `--volumes` + `--public-volumes`.
    /// Empty when `--public-volumes` is not set. Location headers will
    /// then use internal addresses unchanged (correct for bare-metal).
    pub vol_rewrite: HashMap<String, String>,

    /// When `true`, GET/HEAD returns `X-Accel-Redirect` instead of `302`.
    ///
    /// Requires a frontend nginx configured with `proxy_pass` to the
    /// coordinator and an `internal` proxy location for `/accel/`.
    /// The frontend nginx then fetches the object from the volume server
    /// directly, serving the body with the coordinator's response headers
    /// (including `Content-Type` from stored metadata).
    ///
    /// When `false` (default), GET/HEAD returns a standard `302 Found`
    /// redirect to the volume server URL.
    pub accel_redirect: bool,
}

impl AppState {
    pub(crate) async fn storage<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&dyn MetadataStore) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let db = Arc::clone(&self.db);
        tokio::task::spawn_blocking(move || operation(db.as_ref())).await?
    }

    /// Read a record. Only a missing key yields the hard-deleted sentinel.
    pub async fn get_record(&self, key: &[u8]) -> Result<Record, Error> {
        let key = key.to_vec();
        self.storage(move |db| match db.get(&key)? {
            Some(bytes) => Record::decode(&bytes),
            None => Ok(Record::not_found()),
        })
        .await
    }

    /// Read a bounded page in byte order, including the start key.
    pub async fn scan_page(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KeyValuePair>, Error> {
        let prefix = prefix.to_vec();
        let start = start.to_vec();
        self.storage(move |db| db.scan_page(&prefix, &start, limit))
            .await
    }

    pub(crate) async fn put_record(&self, key: &[u8], record: &Record) -> Result<(), Error> {
        journal::publish(self, key, Some(record), &record.volumes).await?;
        let key = key.to_vec();
        let value = record.encode()?;
        self.storage(move |db| db.put(&key, &value)).await
    }

    /// Publish an object after all replicas acknowledge the write.
    ///
    /// An interrupted write leaves a hidden record that can be retried or deleted.
    pub async fn write_to_replicas(
        &self,
        key: &str,
        body: bytes::Bytes,
        content_type: Option<String>,
    ) -> Result<(), Error> {
        self.write_body(key, Body::Small(body), content_type).await
    }

    /// Replicate a seekable file without buffering it in memory.
    ///
    /// The caller must exclusively own the file and supply its verified digest.
    pub async fn write_file(
        &self,
        key: &str,
        file: tokio::fs::File,
        length: u64,
        digest: blake3::Hash,
        content_type: Option<String>,
    ) -> Result<(), Error> {
        if length == 0 || length > crate::MAX_OBJECT_BYTES || file.metadata().await?.len() != length
        {
            return Err(Error::Integrity("invalid staged object length"));
        }
        self.write_body(
            key,
            Body::File {
                file,
                length,
                digest,
            },
            content_type,
        )
        .await
    }

    async fn write_body(
        &self,
        key: &str,
        body: Body,
        content_type: Option<String>,
    ) -> Result<(), Error> {
        if key.is_empty() || key.len() > 3000 || key.chars().any(char::is_control) {
            return Err(Error::InvalidPath);
        }
        let _guard = self.key_lock.try_lock(key).ok_or(Error::Busy)?;
        let key = key.as_bytes();
        let current = self.get_record(key).await?;
        if current.deleted == Deleted::No {
            return Err(Error::Forbidden);
        }
        validate_placement(&self.volumes, self.replicas, self.subvolumes)?;
        let mut record = Record {
            generation: Some(uuid::Uuid::new_v4()),
            volumes: key_to_volume(key, &self.volumes, self.replicas, self.subvolumes),
            deleted: Deleted::Soft,
            hash: self.checksum.then(|| body.digest().to_hex().to_string()),
            content_type,
        };
        record.encode()?;
        if current.deleted == Deleted::Soft {
            // A previous publication may have reached disk on a volume just
            // before a crash interrupted its local commit.
            journal::publish(self, key, Some(&current), &current.volumes).await?;
            self.remove_bodies(key, &current).await?;
        }
        self.put_record(key, &record).await?;
        let path = record.path(key);
        for volume in &record.volumes {
            body.put(&self.http_client, &format!("http://{volume}{path}"))
                .await?;
        }
        record.deleted = Deleted::No;
        self.put_record(key, &record).await
    }

    /// Hide an object, or remove all replicas before deleting its metadata.
    pub async fn delete(&self, key: &str, unlink: bool) -> Result<(), Error> {
        let _guard = self.key_lock.try_lock(key).ok_or(Error::Busy)?;
        let key = key.as_bytes();
        let mut record = self.get_record(key).await?;
        match record.deleted {
            Deleted::Hard => return Err(Error::NotFound),
            Deleted::Soft if unlink => return Err(Error::NotFound),
            Deleted::No if self.protect && !unlink => return Err(Error::Forbidden),
            Deleted::No => {
                record.deleted = Deleted::Soft;
                self.put_record(key, &record).await?;
            }
            Deleted::Soft => {}
        }
        if unlink {
            return Ok(());
        }

        self.remove_bodies(key, &record).await?;
        journal::publish(self, key, None, &record.volumes).await?;
        let key = key.to_vec();
        self.storage(move |db| db.delete(&key)).await
    }

    async fn remove_bodies(&self, key: &[u8], record: &Record) -> Result<(), Error> {
        let path = record.path(key);
        for volume in &record.volumes {
            remote_delete(&self.http_client, &format!("http://{volume}{path}")).await?;
        }
        Ok(())
    }
}
