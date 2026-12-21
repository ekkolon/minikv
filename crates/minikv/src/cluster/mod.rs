//! Optional single-writer cluster. Only the lease owner binds a listener.
//! Catalog writes and revision allocation are conditional on that same lease.

mod gateway;
pub(crate) mod uploads;

use clap::Args;
use gateway::{Gateway, delete, put};
use minikv_core::{AppState, Error, KeyValuePair, MetadataStore, storage::sqlite::SqliteStore};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::time::{Duration, sleep};

const OBJECTS: &[u8] = b"/minikv/v1/objects/";
const CONFIG: &[u8] = b"/minikv/v1/config";
const IMPORTING: &[u8] = b"/minikv/v1/importing";
const REVISION: &[u8] = b"/minikv/v1/revision";

#[derive(Args, Debug)]
pub struct Options {
    /// Comma-separated etcd v3 gateway origins. Use HTTPS outside loopback.
    #[arg(
        long,
        env = "MINIKV_ETCD",
        value_delimiter = ',',
        requires = "etcd_cluster_id"
    )]
    pub etcd: Vec<url::Url>,
    /// Expected decimal cluster ID from the etcd response header.
    #[arg(long, env = "MINIKV_ETCD_CLUSTER_ID", requires = "etcd")]
    pub etcd_cluster_id: Option<u64>,
    /// PEM trust bundle for the private etcd cluster.
    #[arg(long, env = "MINIKV_ETCD_CA", requires = "etcd")]
    pub etcd_ca: Option<PathBuf>,
    /// PEM client certificate chain and private key for etcd.
    #[arg(long, env = "MINIKV_ETCD_IDENTITY", requires = "etcd")]
    pub etcd_identity: Option<PathBuf>,
    /// Initialize an empty catalog from an offline SQLite directory.
    #[arg(long, requires = "etcd")]
    pub etcd_seed: Option<PathBuf>,
}

#[derive(Clone)]
pub struct Cluster {
    gateway: Arc<Gateway>,
    scratch: PathBuf,
}

impl Cluster {
    /// Campaign without opening the listener. Every attempt uses a new token.
    pub async fn acquire(opts: &Options, scratch: PathBuf) -> Result<Self, Error> {
        std::fs::create_dir_all(&scratch)?;
        if scratch.join("initialized").try_exists()? || scratch.join("CURRENT").try_exists()? {
            return Err(Error::Configuration(
                "cluster scratch must be separate from local databases".into(),
            ));
        }
        loop {
            let gateway = Gateway::new(opts)?;
            match gateway.claim(false).await {
                Ok(true) => {
                    return Ok(Self {
                        gateway: Arc::new(gateway),
                        scratch,
                    });
                }
                Ok(false) => {}
                Err(Error::Quorum) => tracing::warn!("etcd election unavailable, retrying"),
                Err(error) => return Err(error),
            }
            sleep(Duration::from_secs(2)).await;
        }
    }

    /// Keep a lease alive only for this process incarnation. Renewal failure
    /// terminates the server. A supervisor may start a fresh candidate.
    pub async fn maintain(&self) -> Result<(), Error> {
        loop {
            sleep(Duration::from_secs(3)).await;
            if !self.gateway.claim(true).await? {
                return Err(Error::Quorum);
            }
        }
    }

    pub async fn ready(&self) -> Result<(), Error> {
        self.gateway.get(CONFIG).await?.ok_or(Error::Quorum)?;
        Ok(())
    }

    pub fn store(&self) -> Arc<dyn MetadataStore> {
        Arc::new(Catalog {
            cluster: self.clone(),
            counter: Mutex::new(()),
        })
    }

    pub async fn initialize(
        &self,
        state: &AppState,
        opts: &Options,
        budget: i64,
    ) -> Result<(), Error> {
        let config = serde_json::to_vec(&(
            &state.volumes,
            state.replicas,
            state.subvolumes,
            state.protect,
            state.checksum,
            budget,
            state.accel_redirect,
            &state.fallback,
            state
                .vol_rewrite
                .iter()
                .collect::<std::collections::BTreeMap<_, _>>(),
        ))?;
        let db = &self.gateway;
        if let Some(existing) = db.get(CONFIG).await? {
            if existing != config || opts.etcd_seed.is_some() {
                return Err(Error::Configuration("etcd catalog already initialized with different settings or --etcd-seed still present".into()));
            }
            return self.revision().await.map(|_| ());
        }
        let interrupted = db.get(IMPORTING).await?.is_some();
        if db.get(REVISION).await?.is_some()
            || (interrupted && opts.etcd_seed.is_none())
            || (!interrupted && !db.page(OBJECTS, OBJECTS, 1).await?.is_empty())
        {
            return Err(Error::Integrity(
                "incomplete or damaged cluster initialization",
            ));
        }
        let mut revision = 0;
        if let Some(path) = &opts.etcd_seed {
            if !path.join("initialized").try_exists()? {
                return Err(Error::Configuration(
                    "expected an offline SQLite database".into(),
                ));
            }
            let source = SqliteStore::open(path)?;
            revision = source.revision()?;
            if path.join("uploads.sqlite3").try_exists()? {
                let staged = rusqlite::Connection::open_with_flags(
                    path.join("uploads.sqlite3"),
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )?;
                if staged.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sessions WHERE touched>unixepoch()-3600)",
                    [],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Err(Error::Configuration(
                        "finish or abort local multipart sessions before seeding".into(),
                    ));
                }
            }
            // Only a failed seed may be restarted. Never clear a published catalog.
            if interrupted {
                db.txn(&[gateway::delete_prefix(OBJECTS)]).await?;
            }
            db.txn(&[put(IMPORTING, b"1")]).await?;
            let mut start = Vec::new();
            loop {
                let page = source.scan_page(b"", &start, 64)?;
                if page.is_empty() {
                    break;
                }
                let mut ops = Vec::new();
                let mut bytes = 0;
                for (key, value) in page {
                    let record = minikv_core::Record::decode(&value)?;
                    if record.volumes.iter().any(|v| {
                        !state
                            .volumes
                            .iter()
                            .any(|h| h == v.split('/').next().unwrap_or_default())
                    }) {
                        return Err(Error::Integrity("seed requires all recorded volumes"));
                    }
                    bytes += key.len() + value.len();
                    ops.push(put([OBJECTS, &key].concat(), pack(&key, &value)));
                    start = key;
                    start.push(0);
                    if bytes >= 512 * 1024 {
                        bytes = 0;
                        db.txn(&ops).await?;
                        ops.clear();
                    }
                }
                if !ops.is_empty() {
                    db.txn(&ops).await?;
                }
            }
        } else {
            minikv_core::rebuild::require_empty_volumes(state).await?;
        }
        db.txn(&[
            delete(IMPORTING),
            put(REVISION, revision.to_be_bytes()),
            put(CONFIG, config),
        ])
        .await?;
        Ok(())
    }

    async fn revision(&self) -> Result<i64, Error> {
        let raw = self
            .gateway
            .get(REVISION)
            .await?
            .ok_or(Error::Integrity("missing cluster revision"))?;
        let n = i64::from_be_bytes(
            raw.try_into()
                .map_err(|_| Error::Integrity("invalid revision"))?,
        );
        if n < 0 {
            return Err(Error::Integrity("negative revision"));
        }
        Ok(n)
    }
}

// AppState runs synchronous storage methods on blocking workers. Do not call
// this adapter directly on a Tokio runtime worker.
struct Catalog {
    cluster: Cluster,
    counter: Mutex<()>,
}

fn pack(key: &[u8], value: &[u8]) -> Vec<u8> {
    let digest = blake3::Hasher::new()
        .update(&(key.len() as u64).to_le_bytes())
        .update(key)
        .update(value)
        .finalize();
    [digest.as_bytes().as_slice(), value].concat()
}

fn unpack(key: &[u8], bytes: Vec<u8>) -> Result<Vec<u8>, Error> {
    let value = bytes.get(32..).ok_or(Error::Integrity("short metadata"))?;
    if pack(key, value) != bytes {
        return Err(Error::Integrity("metadata checksum mismatch"));
    }
    Ok(value.to_vec())
}

impl MetadataStore for Catalog {
    fn directory(&self) -> Option<&std::path::Path> {
        Some(&self.cluster.scratch)
    }
    fn reserve_revision(&self) -> Result<Option<i64>, Error> {
        let _counter = self.counter.lock().map_err(|_| Error::Quorum)?;
        tokio::runtime::Handle::current().block_on(async {
            let n = self
                .cluster
                .revision()
                .await?
                .checked_add(1)
                .ok_or(Error::Integrity("revision exhausted"))?;
            self.cluster
                .gateway
                .txn(&[put(REVISION, n.to_be_bytes())])
                .await?;
            Ok(Some(n))
        })
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        tokio::runtime::Handle::current()
            .block_on(self.cluster.gateway.get(&[OBJECTS, key].concat()))?
            .map(|bytes| unpack(key, bytes))
            .transpose()
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        tokio::runtime::Handle::current().block_on(
            self.cluster
                .gateway
                .txn(&[put([OBJECTS, key].concat(), pack(key, value))]),
        )?;
        Ok(())
    }
    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        tokio::runtime::Handle::current()
            .block_on(self.cluster.gateway.txn(&[delete([OBJECTS, key].concat())]))?;
        Ok(())
    }
    fn scan_page(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KeyValuePair>, Error> {
        let range = [OBJECTS, prefix].concat();
        let start = [OBJECTS, start.max(prefix)].concat();
        if !start.starts_with(&range) || limit == 0 {
            return Ok(Vec::new());
        }
        let page = tokio::runtime::Handle::current()
            .block_on(self.cluster.gateway.page(&range, &start, limit))?;
        page.into_iter()
            .map(|(raw, value)| {
                let key = &raw[OBJECTS.len()..];
                Ok((key.to_vec(), unpack(key, value)?))
            })
            .collect()
    }
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<KeyValuePair>, Error> {
        let mut items = Vec::new();
        let mut start = prefix.to_vec();
        loop {
            let page = self.scan_page(prefix, &start, 128)?;
            let Some((key, _)) = page.last() else {
                return Ok(items);
            };
            start.clone_from(key);
            start.push(0);
            items.extend(page);
        }
    }
    fn scan_all(&self) -> Result<Vec<KeyValuePair>, Error> {
        self.scan_prefix(b"")
    }
    fn delete_all(&self) -> Result<(), Error> {
        Err(Error::Forbidden)
    }
    fn begin_restore(&self) -> Result<(), Error> {
        Err(Error::Forbidden)
    }
}
