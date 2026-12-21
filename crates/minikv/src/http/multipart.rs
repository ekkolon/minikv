//! Shared HTTP validation for key-bound uploads. The local backend commits
//! part data and quota charges in SQLite. Cluster sessions use replicated parts.

use super::{s3::CompleteMultipartUpload, status, xml};
use crate::cluster::uploads::Replicated;
use axum::{http::StatusCode, response::Response};
use bytes::Bytes;
use minikv_core::{AppState, Error, KeyLock};
use rusqlite::{Connection, OptionalExtension, params};
use std::{
    fs::File,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};
use uuid::Uuid;

const MAX_PART: u32 = 10_000;
const INVALID: StatusCode = StatusCode::BAD_REQUEST;

#[derive(Clone)]
pub(super) enum Uploads {
    Local(Local),
    Cluster(Arc<Replicated>),
}

impl Uploads {
    pub fn open(root: Option<&Path>, budget: i64) -> Result<Self, Error> {
        Ok(Self::Local(Local::open(root, budget)?))
    }

    pub async fn initiate(
        &self,
        key: String,
        media: Option<String>,
    ) -> Result<Response, StatusCode> {
        let id = match self {
            Self::Local(store) => store.initiate(key, media).await?,
            Self::Cluster(store) => store.initiate(key, media).await.map_err(status)?,
        };
        Ok(xml(
            StatusCode::OK,
            format!(
                "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
            ),
        ))
    }

    pub async fn put(
        &self,
        key: &str,
        id: Uuid,
        number: u32,
        body: Bytes,
    ) -> Result<(), StatusCode> {
        if !(1..=MAX_PART).contains(&number) || body.is_empty() || body.len() > 2 * 1024 * 1024 {
            return Err(INVALID);
        }

        match self {
            Self::Local(store) => store.put(key, id, number, body).await,
            Self::Cluster(store) => store.put(key, id, number, body).await.map_err(status),
        }
    }

    pub async fn abort(&self, key: &str, id: Uuid) -> Result<(), StatusCode> {
        match self {
            Self::Local(store) => store.abort(key, id).await,
            Self::Cluster(store) => store.abort(key, id).await.map_err(status),
        }
    }

    pub async fn complete(
        &self,
        state: &AppState,
        key: &str,
        id: Uuid,
        body: &[u8],
    ) -> Result<Response, StatusCode> {
        let manifest =
            CompleteMultipartUpload::parse(std::str::from_utf8(body).map_err(|_| INVALID)?)
                .map_err(|_| INVALID)?;
        if manifest.parts.is_empty()
            || manifest.parts.len() > MAX_PART as usize
            || manifest
                .parts
                .iter()
                .any(|p| !(1..=MAX_PART).contains(&p.part_number))
            || !manifest
                .parts
                .is_sorted_by(|a, b| a.part_number < b.part_number)
        {
            return Err(INVALID);
        }

        match self {
            Self::Local(store) => store.complete(state, key, id, manifest).await,
            Self::Cluster(store) => {
                store
                    .complete(
                        key,
                        id,
                        manifest.parts.into_iter().map(|p| p.part_number).collect(),
                    )
                    .await
                    .map_err(status)?;
                Ok(xml(StatusCode::CREATED, "<CompleteMultipartUploadResult/>"))
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Local {
    db: Arc<Mutex<Connection>>,
    locks: KeyLock,
    directory: PathBuf,
    budget: i64,
}

struct Staged {
    file: File,
    length: u64,
    digest: blake3::Hash,
    media: Option<String>,
}

impl Local {
    pub fn open(root: Option<&Path>, budget: i64) -> Result<Self, Error> {
        let db = match root {
            Some(dir) => Connection::open(dir.join("uploads.sqlite3"))?,
            None => Connection::open("")?,
        };
        db.execute_batch(
            "PRAGMA foreign_keys=ON;
             PRAGMA trusted_schema=OFF;
             PRAGMA synchronous=FULL;
             BEGIN;
             CREATE TABLE IF NOT EXISTS sessions(
                id TEXT PRIMARY KEY, key TEXT NOT NULL, media TEXT,
                touched INTEGER NOT NULL DEFAULT (unixepoch()),
                charged INTEGER NOT NULL DEFAULT 0 CHECK(charged>=0)
             ) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS parts(
                upload TEXT REFERENCES sessions(id) ON DELETE CASCADE,
                number INTEGER, data BLOB NOT NULL CHECK(length(data) BETWEEN 1 AND 2097152),
                digest BLOB NOT NULL, PRIMARY KEY(upload,number)
             ) WITHOUT ROWID;
             DELETE FROM sessions WHERE touched<=unixepoch()-3600;
             COMMIT;",
        )?;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            locks: KeyLock::new(),
            directory: root.map_or_else(std::env::temp_dir, Path::to_owned),
            budget,
        })
    }

    fn connection(&self) -> Result<MutexGuard<'_, Connection>, Error> {
        self.db
            .lock()
            .map_err(|_| Error::Integrity("upload worker panicked"))
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(Self) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, StatusCode> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || work(store))
            .await
            .map_err(|e| status(e.into()))?
            .map_err(status)
    }

    fn expire(&self, db: &Connection) -> Result<(), Error> {
        let mut stmt =
            db.prepare_cached("SELECT id FROM sessions WHERE touched<=unixepoch()-3600")?;
        let ids = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for id in ids {
            // A large completion can outlive the inactivity window.
            if let Some(_guard) = self.locks.try_lock(&id) {
                db.execute("DELETE FROM sessions WHERE id=?1", [id])?;
            }
        }
        Ok(())
    }

    pub async fn initiate(
        &self,
        key: String,
        media_type: Option<String>,
    ) -> Result<Uuid, StatusCode> {
        let id = Uuid::new_v4();
        self.run(move |store| {
            let db = store.connection()?;
            store.expire(&db)?;
            let inserted = db.execute(
                "INSERT INTO sessions(id,key,media) SELECT ?1,?2,?3
                 WHERE (SELECT count(*) FROM sessions)<128",
                params![id.to_string(), key, media_type],
            )?;
            if inserted == 0 {
                return Err(Error::Unavailable);
            }
            Ok(())
        })
        .await?;
        Ok(id)
    }

    fn touch(db: &Connection, key: &str, id: &str) -> Result<(), Error> {
        if db.execute(
            "UPDATE sessions SET touched=unixepoch()
             WHERE id=?1 AND key=?2 AND touched>unixepoch()-3600",
            [id, key],
        )? == 0
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    pub async fn put(
        &self,
        key: &str,
        id: Uuid,
        number: u32,
        body: Bytes,
    ) -> Result<(), StatusCode> {
        let id = id.to_string();
        let key = key.to_owned();
        self.run(move |store| {
            let _guard = store.locks.try_lock(&id).ok_or(Error::Busy)?;
            let digest = blake3::hash(&body);
            let mut db = store.connection()?;
            store.expire(&db)?;
            let tx = db.transaction()?;
            Self::touch(&tx, &key, &id)?;
            let old: Option<i64> = tx.query_row(
                "SELECT max(1024,length(data)) FROM parts WHERE upload=?1 AND number=?2",
                params![id,number], |row| row.get(0),
            ).optional()?;
            let delta = body.len().max(1024) as i64 - old.unwrap_or_default();
            if tx.execute(
                "UPDATE sessions SET charged=charged+?1 WHERE id=?2
                 AND (SELECT sum(charged) FROM sessions)+?1<=?3",
                params![delta,id,store.budget],
            )? == 0 {
                return Err(Error::Unavailable);
            }
            tx.execute(
                "INSERT INTO parts VALUES(?1,?2,?3,?4)
                 ON CONFLICT(upload,number) DO UPDATE SET data=excluded.data,digest=excluded.digest",
                params![id,number,body.as_ref(),digest.as_bytes()],
            )?;
            tx.commit()?;
            Ok(())
        }).await
    }

    pub async fn abort(&self, key: &str, id: Uuid) -> Result<(), StatusCode> {
        let id = id.to_string();
        let key = key.to_owned();
        self.run(move |store| {
            let _guard = store.locks.try_lock(&id).ok_or(Error::Busy)?;
            let db = store.connection()?;
            if db.execute(
                "DELETE FROM sessions WHERE id=?1 AND key=?2 AND touched>unixepoch()-3600",
                [id, key],
            )? == 0
            {
                return Err(Error::Forbidden);
            }
            Ok(())
        })
        .await
    }

    fn stage(
        &self,
        key: &str,
        id: &str,
        manifest: CompleteMultipartUpload,
    ) -> Result<Staged, Error> {
        let media = {
            let db = self.connection()?;
            Self::touch(&db, key, id)?;
            db.query_row("SELECT media FROM sessions WHERE id=?1", [id], |r| r.get(0))?
        };
        let mut file = tempfile::tempfile_in(&self.directory)?;
        let mut hash = blake3::Hasher::new();
        let mut length = 0;
        for part in manifest.parts {
            let (bytes, digest): (Vec<u8>, Vec<u8>) = self
                .connection()?
                .prepare_cached("SELECT data,digest FROM parts WHERE upload=?1 AND number=?2")?
                .query_row(params![id, part.part_number], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .optional()?
                .ok_or(Error::InvalidPath)?;
            if blake3::hash(&bytes).as_bytes().as_slice() != digest {
                return Err(Error::Integrity("multipart checksum mismatch"));
            }
            hash.update(&bytes);
            length += bytes.len() as u64;
            file.write_all(&bytes)?;
        }
        Ok(Staged {
            file,
            length,
            digest: hash.finalize(),
            media,
        })
    }

    pub async fn complete(
        &self,
        state: &AppState,
        key: &str,
        id: Uuid,
        manifest: CompleteMultipartUpload,
    ) -> Result<Response, StatusCode> {
        let id = id.to_string();
        let _guard = self.locks.try_lock(&id).ok_or(StatusCode::CONFLICT)?;
        let name = key.to_owned();
        let upload = id.clone();
        let staged = self
            .run(move |store| store.stage(&name, &upload, manifest))
            .await?;
        state
            .write_file(
                key,
                staged.file.into(),
                staged.length,
                staged.digest,
                staged.media,
            )
            .await
            .map_err(status)?;
        // Once published, cleanup errors must not make the client retry a committed PUT.
        if self
            .run(move |store| {
                store
                    .connection()?
                    .execute("DELETE FROM sessions WHERE id=?1", [id])?;
                Ok(())
            })
            .await
            .is_err()
        {
            tracing::warn!("completed upload retained until expiry");
        }
        Ok(xml(StatusCode::CREATED, "<CompleteMultipartUploadResult/>"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn session(store: &Local) -> Uuid {
        store
            .initiate("key".into(), Some("text/plain".into()))
            .await
            .unwrap();
        let id: String = store
            .connection()
            .unwrap()
            .query_row("SELECT id FROM sessions", [], |row| row.get(0))
            .unwrap();
        id.parse().unwrap()
    }

    fn manifest() -> CompleteMultipartUpload {
        CompleteMultipartUpload::parse(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>"
        ).unwrap()
    }

    #[tokio::test]
    async fn restart_keeps_parts_and_quota_replacement_is_atomic() {
        let root = tempfile::tempdir().unwrap();
        let uploads = Local::open(Some(root.path()), 1024).unwrap();
        let id = session(&uploads).await;
        uploads
            .put("key", id, 1, Bytes::from_static(b"old"))
            .await
            .unwrap();
        drop(uploads);
        let uploads = Local::open(Some(root.path()), 1024).unwrap();
        assert_eq!(
            uploads.put("key", id, 2, Bytes::from_static(b"x")).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        uploads
            .put("key", id, 1, Bytes::from_static(b"new"))
            .await
            .unwrap();
        assert_eq!(
            uploads.put("key", id, 1, Bytes::from(vec![0; 1025])).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        let staged = uploads.stage("key", &id.to_string(), manifest()).unwrap();
        assert_eq!(staged.digest, blake3::hash(b"new"));
        assert_eq!(staged.media.as_deref(), Some("text/plain"));
        uploads.abort("key", id).await.unwrap();
        let next = session(&uploads).await;
        uploads
            .put("key", next, 1, Bytes::from_static(b"x"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn corrupt_staged_bytes_cannot_be_published() {
        let uploads = Local::open(None, 1024).unwrap();
        let id = session(&uploads).await;
        uploads
            .put("key", id, 1, Bytes::from_static(b"x"))
            .await
            .unwrap();
        uploads
            .connection()
            .unwrap()
            .execute("UPDATE parts SET data=x'00'", [])
            .unwrap();
        assert!(matches!(
            uploads.stage("key", &id.to_string(), manifest()),
            Err(Error::Integrity(_))
        ));
    }

    #[tokio::test]
    async fn expiry_skips_an_active_completion_and_releases_idle_parts() {
        let uploads = Local::open(None, 1024).unwrap();
        let id = session(&uploads).await;
        uploads
            .put("key", id, 1, Bytes::from_static(b"x"))
            .await
            .unwrap();
        let guard = uploads.locks.try_lock(&id.to_string()).unwrap();
        assert_eq!(uploads.abort("key", id).await, Err(StatusCode::CONFLICT));
        let db = uploads.connection().unwrap();
        db.execute("UPDATE sessions SET touched=0", []).unwrap();
        let count = || {
            db.query_row("SELECT count(*) FROM parts", [], |row| row.get::<_, i64>(0))
                .unwrap()
        };
        uploads.expire(&db).unwrap();
        assert_eq!(count(), 1);
        drop(guard);
        uploads.expire(&db).unwrap();
        assert_eq!(count(), 0);
    }
}
