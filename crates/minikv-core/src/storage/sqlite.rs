//! Transactional metadata for a single active coordinator on local storage.
//!
//! The directory lock outlives the connection. A standby must acquire it before
//! opening the database or accepting requests.

use super::{KeyValuePair, MetadataStore};
use crate::Error;
use rusqlite::{Connection, OptionalExtension, params};
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

/// Persistent metadata, revision counter and exclusive coordinator lock.
pub struct SqliteStore {
    db: Mutex<Connection>,
    root: PathBuf,
    _lease: File,
}

impl SqliteStore {
    /// Open an existing store or initialize an empty directory.
    ///
    /// Returns [`Error::Busy`] while another process owns the directory.
    pub fn open(root: &Path) -> Result<Self, Error> {
        std::fs::create_dir_all(root)?;
        if root.join("CURRENT").try_exists()? {
            return Err(Error::Configuration(
                "LevelDB directory detected. Run migrate-leveldb into a new directory".into(),
            ));
        }
        let lease = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("coordinator.lock"))?;
        match lease.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(Error::Busy),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        let path = root.join("metadata.sqlite3");
        let initialized = root.join("initialized");
        let existing = initialized.try_exists()?;
        if existing && (!path.try_exists()? || path.metadata()?.len() == 0) {
            return Err(Error::Integrity("missing metadata database"));
        }
        if !existing
            && std::fs::read_dir(root)?
                .any(|item| item.map_or(true, |e| e.file_name() != "coordinator.lock"))
        {
            return Err(Error::Configuration(
                "new metadata directory must be empty".into(),
            ));
        }
        let db = Connection::open(path)?;
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA trusted_schema=OFF;")?;
        if !existing {
            db.execute_batch("BEGIN IMMEDIATE;
                CREATE TABLE objects(key BLOB PRIMARY KEY, value BLOB NOT NULL, digest BLOB NOT NULL) WITHOUT ROWID;
                CREATE TABLE state(id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL, restoring INTEGER NOT NULL);
                INSERT INTO state VALUES(1,0,0);
                PRAGMA user_version=1;
                COMMIT;")?;
            File::create_new(initialized)?.sync_all()?;
        }
        let version: i64 = db.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        db.prepare("SELECT key,value,digest FROM objects LIMIT 0")?;
        let check: String = db.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
        let restoring: bool =
            db.query_row("SELECT restoring FROM state WHERE id=1", [], |row| {
                row.get(0)
            })?;
        if version != 1 || check != "ok" || restoring {
            return Err(Error::Integrity(
                "unknown schema, damaged database or incomplete restore",
            ));
        }
        Ok(Self {
            db: Mutex::new(db),
            root: root.to_owned(),
            _lease: lease,
        })
    }

    /// Highest reserved revision, including interrupted writes.
    pub fn revision(&self) -> Result<i64, Error> {
        Ok(self
            .lock()?
            .query_row("SELECT revision FROM state WHERE id=1", [], |row| {
                row.get(0)
            })?)
    }

    /// True until the first durable revision has been allocated.
    pub fn is_new(&self) -> Result<bool, Error> {
        Ok(self
            .lock()?
            .query_row("SELECT revision=0 FROM state WHERE id=1", [], |row| {
                row.get(0)
            })?)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, Error> {
        self.db
            .lock()
            .map_err(|_| Error::Integrity("metadata worker panicked"))
    }
}

impl MetadataStore for SqliteStore {
    /// Mark this fresh destination unusable by a server until recovery finishes.
    fn begin_restore(&self) -> Result<(), Error> {
        if self.lock()?.execute("UPDATE state SET restoring=1 WHERE id=1 AND revision=0 AND restoring=0 AND NOT EXISTS(SELECT 1 FROM objects)", [])? != 1 {
            return Err(Error::NonEmptyDatabase);
        }
        Ok(())
    }

    /// Publish a completed restore. Future revisions must exceed all observed events.
    fn finish_restore(&self, revision: i64) -> Result<(), Error> {
        if self.lock()?.execute(
            "UPDATE state SET revision=max(revision,?1), restoring=0 WHERE id=1 AND restoring=1",
            [revision],
        )? != 1
        {
            return Err(Error::Integrity("no restore in progress"));
        }
        Ok(())
    }

    fn directory(&self) -> Option<&Path> {
        Some(&self.root)
    }

    fn reserve_revision(&self) -> Result<Option<i64>, Error> {
        Ok(Some(self.lock()?.query_row(
            "UPDATE state SET revision=revision+1 WHERE id=1 AND revision<9223372036854775807 RETURNING revision", [], |row| row.get(0))?))
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let db = self.lock()?;
        let mut stmt = db.prepare_cached("SELECT value,digest FROM objects WHERE key=?1")?;
        let result: Option<(Vec<u8>, Vec<u8>)> = stmt
            .query_row([key], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        match result {
            Some((value, expected)) if digest(key, &value).as_slice() == expected => {
                Ok(Some(value))
            }
            Some(_) => Err(Error::Integrity("metadata checksum mismatch")),
            None => Ok(None),
        }
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.lock()?
            .prepare_cached(
                "INSERT INTO objects VALUES(?1,?2,?3)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value,digest=excluded.digest",
            )?
            .execute(params![key, value, digest(key, value).as_slice()])?;
        Ok(())
    }

    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        self.lock()?
            .execute("DELETE FROM objects WHERE key=?1", [key])?;
        Ok(())
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<KeyValuePair>, Error> {
        self.scan_page(prefix, prefix, usize::MAX)
    }

    fn scan_page(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KeyValuePair>, Error> {
        let db = self.lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT key,value,digest FROM objects WHERE key>=?1 ORDER BY key LIMIT ?2",
        )?;
        let mut rows = stmt.query(params![
            start.max(prefix),
            i64::try_from(limit).unwrap_or(i64::MAX)
        ])?;
        let mut entries = Vec::new();
        while let Some(row) = rows.next()? {
            let key: Vec<u8> = row.get(0)?;
            if !key.starts_with(prefix) {
                break;
            }
            let value: Vec<u8> = row.get(1)?;
            if row.get_ref(2)?.as_blob().ok() != Some(digest(&key, &value).as_slice()) {
                return Err(Error::Integrity("metadata checksum mismatch"));
            }
            entries.push((key, value));
        }
        Ok(entries)
    }

    fn scan_all(&self) -> Result<Vec<KeyValuePair>, Error> {
        self.scan_prefix(b"")
    }
    fn delete_all(&self) -> Result<(), Error> {
        self.lock()?.execute("DELETE FROM objects", [])?;
        Ok(())
    }
}

fn digest(key: &[u8], value: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher
        .update(&(key.len() as u64).to_le_bytes())
        .update(key)
        .update(value);
    *hasher.finalize().as_bytes()
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupted_rows_never_look_absent() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteStore::open(dir.path()).unwrap();
        db.put(b"key", b"volume").unwrap();
        db.lock()
            .unwrap()
            .execute("UPDATE objects SET value=x'01'", [])
            .unwrap();
        assert!(matches!(db.get(b"key"), Err(Error::Integrity(_))));
        assert!(matches!(db.scan_all(), Err(Error::Integrity(_))));
    }

    #[test]
    fn a_standby_cannot_open_an_active_or_incomplete_store() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteStore::open(dir.path()).unwrap();
        assert!(matches!(SqliteStore::open(dir.path()), Err(Error::Busy)));
        db.begin_restore().unwrap();
        drop(db);
        assert!(matches!(
            SqliteStore::open(dir.path()),
            Err(Error::Integrity(_))
        ));
    }

    #[test]
    fn missing_table_is_neither_a_miss_nor_a_fresh_store() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteStore::open(dir.path()).unwrap();
        db.lock()
            .unwrap()
            .execute("DROP TABLE objects", [])
            .unwrap();
        assert!(db.get(b"key").is_err());
        assert!(db.scan_all().is_err());
        drop(db);
        assert!(SqliteStore::open(dir.path()).is_err());
    }

    #[test]
    fn missing_database_is_not_recreated() {
        let dir = tempfile::tempdir().unwrap();
        drop(SqliteStore::open(dir.path()).unwrap());
        std::fs::remove_file(dir.path().join("metadata.sqlite3")).unwrap();
        assert!(SqliteStore::open(dir.path()).is_err());
    }
}
