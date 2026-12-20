//! Key-bound, in-memory upload sessions. Parts disappear on abort, expiry or restart.

use super::{s3::CompleteMultipartUpload, status, xml};
use axum::{http::StatusCode, response::Response};
use bytes::Bytes;
use minikv_core::AppState;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

const MAX_OBJECT: usize = 32 * 1024 * 1024;
const MAX_PART: u32 = 10_000;
const EXPIRED: Duration = Duration::from_secs(3600);
const INVALID: StatusCode = StatusCode::BAD_REQUEST;
const FULL: StatusCode = StatusCode::SERVICE_UNAVAILABLE;

struct Part {
    bytes: Bytes,
    _reservation: OwnedSemaphorePermit,
}

struct Upload {
    key: String,
    media_type: Option<String>,
    touched: Instant,
    parts: HashMap<u32, Part>,
    size: usize,
}

#[derive(Clone)]
pub(super) struct Uploads {
    sessions: Arc<Mutex<HashMap<Uuid, Arc<Mutex<Upload>>>>>,
    budget: Arc<Semaphore>,
}

impl Default for Uploads {
    fn default() -> Self {
        Self {
            sessions: Default::default(),
            budget: Arc::new(Semaphore::new(64 * 1024 * 1024)),
        }
    }
}

impl Uploads {
    pub async fn initiate(
        &self,
        key: String,
        media_type: Option<String>,
    ) -> Result<Response, StatusCode> {
        let mut sessions = self.sessions.lock().await;
        sessions.retain(|_, session| {
            session
                .try_lock()
                .map_or(true, |s| s.touched.elapsed() < EXPIRED)
        });
        if sessions.len() >= 128 {
            return Err(FULL);
        }
        let id = Uuid::new_v4();
        sessions.insert(
            id,
            Arc::new(Mutex::new(Upload {
                key,
                media_type,
                touched: Instant::now(),
                parts: HashMap::new(),
                size: 0,
            })),
        );
        Ok(xml(
            StatusCode::OK,
            format!(
                "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
            ),
        ))
    }

    async fn acquire(&self, key: &str, id: Uuid) -> Result<OwnedMutexGuard<Upload>, StatusCode> {
        let mut sessions = self.sessions.lock().await;
        let session = sessions.get(&id).ok_or(StatusCode::FORBIDDEN)?.clone();
        let mut upload = session.try_lock_owned().map_err(|_| StatusCode::CONFLICT)?;
        if upload.touched.elapsed() >= EXPIRED {
            sessions.remove(&id);
            return Err(StatusCode::FORBIDDEN);
        }
        if upload.key != key {
            return Err(StatusCode::FORBIDDEN);
        }
        upload.touched = Instant::now();
        Ok(upload)
    }

    pub async fn put(
        &self,
        key: &str,
        id: Uuid,
        number: u32,
        body: Bytes,
    ) -> Result<(), StatusCode> {
        if !(1..=MAX_PART).contains(&number) {
            return Err(INVALID);
        }
        let mut upload = self.acquire(key, id).await?;
        let old = upload.parts.get(&number).map_or(0, |p| p.bytes.len());
        let size = upload.size - old + body.len();
        if size > MAX_OBJECT {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        // Charge small parts for their map entries and detach from the HTTP receive buffer.
        let reservation = self
            .budget
            .clone()
            .try_acquire_many_owned(body.len().max(1024) as u32)
            .map_err(|_| FULL)?;
        upload.parts.insert(
            number,
            Part {
                bytes: Bytes::copy_from_slice(&body),
                _reservation: reservation,
            },
        );
        upload.size = size;
        Ok(())
    }

    pub async fn abort(&self, key: &str, id: Uuid) -> Result<(), StatusCode> {
        let _guard = self.acquire(key, id).await?;
        self.sessions.lock().await.remove(&id);
        Ok(())
    }

    pub async fn complete(
        &self,
        state: &AppState,
        key: &str,
        id: Uuid,
        body: &[u8],
    ) -> Result<Response, StatusCode> {
        let upload = self.acquire(key, id).await?;
        let manifest =
            CompleteMultipartUpload::parse(std::str::from_utf8(body).map_err(|_| INVALID)?)
                .map_err(|_| INVALID)?;
        if manifest.parts.is_empty() || manifest.parts.len() > MAX_PART as usize {
            return Err(INVALID);
        }
        let mut last = 0;
        let mut data = Vec::with_capacity(upload.size);
        for part in manifest.parts {
            if part.part_number <= last {
                return Err(INVALID);
            }
            last = part.part_number;
            data.extend_from_slice(&upload.parts.get(&last).ok_or(INVALID)?.bytes);
        }
        state
            .write_to_replicas(key, data.into(), upload.media_type.clone())
            .await
            .map_err(status)?;
        self.sessions.lock().await.remove(&id);
        Ok(xml(StatusCode::CREATED, "<CompleteMultipartUploadResult/>"))
    }
}
