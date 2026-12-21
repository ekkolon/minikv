//! Store only descriptors in etcd. Part files have unique names so a late PUT
//! from an expired owner cannot overwrite a committed replacement.

use super::{
    Cluster,
    gateway::{Gateway, delete, delete_prefix, put},
};
use bytes::Bytes;
use minikv_core::{AppState, Error, KeyLock, key_to_volume, remote_delete, remote_put};
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::{io::AsyncWriteExt, sync::Mutex};
use uuid::Uuid;

const SESSIONS: &[u8] = b"/minikv/v1/sessions/";
const GARBAGE: &[u8] = b"/minikv/v1/garbage/";

#[derive(Serialize, Deserialize)]
struct Session {
    key: String,
    media: Option<String>,
    touched: u64,
    charged: i64,
}

#[derive(Serialize, Deserialize)]
struct Part {
    id: Uuid,
    length: usize,
    digest: [u8; 32],
}

fn now() -> Result<u64, Error> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|_| Error::Integrity("invalid system time"))
}

fn session_key(id: Uuid) -> Vec<u8> {
    [SESSIONS, id.to_string().as_bytes()].concat()
}
fn part_key(id: Uuid, number: u32) -> String {
    format!("/minikv/v1/parts/{id}/{number:05}")
}
fn garbage_key(id: Uuid) -> Vec<u8> {
    [GARBAGE, id.to_string().as_bytes()].concat()
}
fn path(volume: &str, id: Uuid) -> String {
    format!("http://{volume}/minikv-uploads/{id}/")
}

// Include concurrent transfers in admission without serializing volume I/O.
// After a crash only committed charges count on the newly elected process.
struct Reservation<'a> {
    pending: &'a AtomicI64,
    bytes: i64,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.pending.fetch_sub(self.bytes, Ordering::Release);
    }
}

pub(crate) struct Replicated {
    state: Arc<AppState>,
    db: Arc<Gateway>,
    locks: KeyLock,
    accounting: Mutex<()>,
    pending: AtomicI64,
    pub(crate) cleanup: Arc<tokio::sync::Notify>,
    budget: i64,
}

impl Replicated {
    pub fn new(state: Arc<AppState>, cluster: &Cluster, budget: i64) -> Self {
        Self {
            state,
            db: cluster.gateway.clone(),
            locks: KeyLock::new(),
            accounting: Mutex::new(()),
            pending: AtomicI64::new(0),
            cleanup: Arc::default(),
            budget,
        }
    }

    fn volumes(&self, id: Uuid) -> Vec<String> {
        key_to_volume(id.as_bytes(), &self.state.volumes, self.state.replicas, 1)
    }

    async fn lookup(&self, key: &str, id: Uuid) -> Result<Session, Error> {
        let raw = self
            .db
            .get(&session_key(id))
            .await?
            .ok_or(Error::Forbidden)?;
        let s: Session = serde_json::from_slice(&raw)?;
        if s.key != key || now()?.saturating_sub(s.touched) >= 3600 {
            return Err(Error::Forbidden);
        }
        Ok(s)
    }

    async fn sessions(&self) -> Result<Vec<(Uuid, Session)>, Error> {
        self.db
            .page(SESSIONS, SESSIONS, 129)
            .await?
            .into_iter()
            .map(|(key, value)| {
                let id = Uuid::try_parse_ascii(&key[SESSIONS.len()..])
                    .map_err(|_| Error::Integrity("invalid session id"))?;
                Ok((id, serde_json::from_slice(&value)?))
            })
            .collect()
    }

    pub async fn initiate(&self, key: String, media: Option<String>) -> Result<Uuid, Error> {
        let _accounting = self.accounting.lock().await;
        if self.sessions().await?.len() >= 128 {
            return Err(Error::Unavailable);
        }
        let id = Uuid::new_v4();
        let s = Session {
            key,
            media,
            touched: now()?,
            charged: 0,
        };
        self.db
            .txn(&[put(session_key(id), serde_json::to_vec(&s)?)])
            .await?;
        Ok(id)
    }

    pub async fn put(&self, key: &str, id: Uuid, number: u32, body: Bytes) -> Result<(), Error> {
        let _guard = self.locks.try_lock(&id.to_string()).ok_or(Error::Busy)?;
        let mut session = self.lookup(key, id).await?;
        let name = part_key(id, number);
        let old = self
            .db
            .get(name.as_bytes())
            .await?
            .map(|v| serde_json::from_slice::<Part>(&v))
            .transpose()?;
        let part = Part {
            id: Uuid::new_v4(),
            length: body.len(),
            digest: *blake3::hash(&body).as_bytes(),
        };
        let delta =
            part.length.max(1024) as i64 - old.as_ref().map_or(0, |p| p.length.max(1024) as i64);
        let hosts = self.volumes(id);
        let reservation = {
            let _accounting = self.accounting.lock().await;
            // Read pending first. If a transfer finishes during the lookup it
            // may be counted twice, but never missed by both snapshots.
            let pending = self.pending.load(Ordering::Acquire);
            let used = self
                .sessions()
                .await?
                .iter()
                .try_fold(pending, |total, (_, s)| {
                    total
                        .checked_add(s.charged)
                        .filter(|_| s.charged >= 0)
                        .ok_or(Error::Integrity("invalid staging charge"))
                })?;
            let bytes = delta.max(0);
            if used > self.budget - bytes {
                return Err(Error::Unavailable);
            }
            self.pending.fetch_add(bytes, Ordering::AcqRel);
            Reservation {
                pending: &self.pending,
                bytes,
            }
        };
        for host in &hosts {
            let url = format!("{}{}", path(host, id), part.id);
            if let Err(e) = remote_put(&self.state.http_client, &url, body.clone()).await {
                self.discard(&hosts, id, part.id).await;
                return Err(e);
            }
        }
        session.charged = session
            .charged
            .checked_add(delta)
            .filter(|n| *n >= 0)
            .ok_or(Error::Integrity("invalid staging charge"))?;
        session.touched = now()?;
        self.db
            .txn(&[
                put(session_key(id), serde_json::to_vec(&session)?),
                put(name, serde_json::to_vec(&part)?),
            ])
            .await?;
        drop(reservation);
        if let Some(old) = old {
            self.discard(&hosts, id, old.id).await;
        }
        Ok(())
    }

    async fn discard(&self, hosts: &[String], id: Uuid, part: Uuid) {
        for host in hosts {
            // The whole directory is swept again when this session ends.
            if remote_delete(
                &self.state.http_client,
                &format!("{}{part}", path(host, id)),
            )
            .await
            .is_err()
            {
                tracing::warn!("deferring superseded part cleanup");
            }
        }
    }

    async fn read_part(&self, id: Uuid, part: &Part) -> Result<Vec<u8>, Error> {
        if !(1..=2 * 1024 * 1024).contains(&part.length) {
            return Err(Error::Integrity("invalid part length"));
        }
        for host in self.volumes(id) {
            let url = format!("{}{}", path(&host, id), part.id);
            let Ok(mut response) = self.state.http_client.get(url).send().await else {
                continue;
            };
            if response.status() != reqwest::StatusCode::OK
                || response.content_length() != Some(part.length as u64)
            {
                continue;
            }
            let mut data = Vec::with_capacity(part.length);
            while let Ok(Some(chunk)) = response.chunk().await {
                if chunk.len() > part.length - data.len() {
                    break;
                }
                data.extend_from_slice(&chunk);
            }
            if data.len() == part.length && blake3::hash(&data).as_bytes() == &part.digest {
                return Ok(data);
            }
        }
        Err(Error::Unavailable)
    }

    pub async fn complete(&self, key: &str, id: Uuid, numbers: Vec<u32>) -> Result<(), Error> {
        let _guard = self.locks.try_lock(&id.to_string()).ok_or(Error::Busy)?;
        let mut session = self.lookup(key, id).await?;
        session.touched = now()?;
        self.db
            .txn(&[put(session_key(id), serde_json::to_vec(&session)?)])
            .await?;
        let root = self
            .state
            .db
            .directory()
            .ok_or(Error::Integrity("missing scratch directory"))?;
        let mut file = tokio::fs::File::from_std(tempfile::tempfile_in(root)?);
        let mut hash = blake3::Hasher::new();
        let mut length = 0;
        for number in numbers {
            let part = self
                .db
                .get(part_key(id, number).as_bytes())
                .await?
                .ok_or(Error::InvalidPath)?;
            let bytes = self.read_part(id, &serde_json::from_slice(&part)?).await?;
            file.write_all(&bytes).await?;
            hash.update(&bytes);
            length += bytes.len() as u64;
        }
        file.flush().await?;
        self.state
            .write_file(key, file, length, hash.finalize(), session.media)
            .await?;
        if let Err(error) = self.retire(id).await {
            tracing::warn!(%error,"deferring completed session cleanup");
        }
        Ok(())
    }

    pub async fn abort(&self, key: &str, id: Uuid) -> Result<(), Error> {
        let _guard = self.locks.try_lock(&id.to_string()).ok_or(Error::Busy)?;
        self.lookup(key, id).await?;
        self.retire(id).await
    }

    async fn retire(&self, id: Uuid) -> Result<(), Error> {
        self.db
            .txn(&[
                delete(session_key(id)),
                delete_prefix(format!("/minikv/v1/parts/{id}/").as_bytes()),
                put(garbage_key(id), b"1"),
            ])
            .await?;
        self.cleanup.notify_one();
        Ok(())
    }

    // Re-read after locking. A part could have refreshed the session since the scan.
    pub async fn sweep(&self) -> Result<(), Error> {
        for (id, s) in self.sessions().await? {
            if now()?.saturating_sub(s.touched) >= 3600
                && let Some(_guard) = self.locks.try_lock(&id.to_string())
                && let Some(value) = self.db.get(&session_key(id)).await?
                && now()?.saturating_sub(serde_json::from_slice::<Session>(&value)?.touched) >= 3600
            {
                self.retire(id).await?;
            }
        }
        for (key, _) in self.db.page(GARBAGE, GARBAGE, 128).await? {
            let id = Uuid::try_parse_ascii(&key[GARBAGE.len()..])
                .map_err(|_| Error::Integrity("invalid cleanup id"))?;
            let mut clean = true;
            for host in self.volumes(id) {
                if let Err(error) = remote_delete(&self.state.http_client, &path(&host, id)).await {
                    tracing::warn!(%error,"deferring upload cleanup");
                    clean = false;
                }
            }
            if clean {
                self.db.txn(&[delete(key)]).await?;
            }
        }
        Ok(())
    }
}
