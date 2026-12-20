//! Synchronous LevelDB storage. Async callers should use a blocking worker.

use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use rusty_leveldb::{DB, LdbIterator, Options, WriteBatch};

use crate::error::Error;
use crate::storage::{KeyValuePair, MetadataStore};

/// A serialized LevelDB handle. Each mutation flushes the write log.
pub struct LevelDbStore {
    db: Mutex<Database>,
}

struct Database {
    handle: DB,
    failed: bool,
}

impl Database {
    fn commit(&mut self, batch: WriteBatch) -> Result<(), Error> {
        // The engine updates its memtable before flushing the log. After an
        // error we cannot know which writes survived. Keep the directory
        // lock but require recovery before serving further requests.
        self.handle.write(batch, true).map_err(|error| {
            self.failed = true;
            Error::from(error)
        })
    }
}

impl LevelDbStore {
    /// Open or create a database, taking its exclusive directory lock.
    pub fn open(path: &Path) -> Result<Self, Error> {
        if path.to_str().is_none() {
            return Err(Error::Configuration("database path must be UTF-8".into()));
        }
        let options = Options {
            paranoid_checks: true,
            ..Options::default()
        };
        Ok(Self {
            db: Mutex::new(Database {
                handle: DB::open(path, options)?,
                failed: false,
            }),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Database>, Error> {
        let db = self
            .db
            .lock()
            .map_err(|_| Error::LevelDb("database lock poisoned".into()))?;
        if db.failed {
            return Err(Error::LevelDb(
                "previous write failed, inspect storage and reopen the database".into(),
            ));
        }
        Ok(db)
    }
}

impl MetadataStore for LevelDbStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let mut db = self.lock()?;
        // DB::get discards read errors, making them indistinguishable from missing keys.
        let snapshot = db.handle.get_snapshot();
        Ok(db
            .handle
            .get_at(&snapshot, key)?
            .map(|value| value.to_vec()))
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        let mut batch = WriteBatch::default();
        batch.put(key, value);
        self.lock()?.commit(batch)
    }

    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        let mut batch = WriteBatch::default();
        batch.delete(key);
        self.lock()?.commit(batch)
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
        let mut db = self.lock()?;
        let mut iter = db.handle.new_iter()?;
        iter.seek(start.max(prefix));
        let mut results = Vec::new();
        while results.len() < limit {
            let Some((key, value)) = iter.current() else {
                break;
            };
            if !key.starts_with(prefix) {
                break;
            }
            results.push((key.to_vec(), value.to_vec()));
            if !iter.advance() {
                break;
            }
        }
        Ok(results)
    }

    fn scan_all(&self) -> Result<Vec<KeyValuePair>, Error> {
        self.scan_prefix(b"")
    }

    fn delete_all(&self) -> Result<(), Error> {
        let mut db = self.lock()?;
        let mut iter = db.handle.new_iter()?;
        let mut batch = WriteBatch::default();
        while iter.advance() {
            if let Some((key, _)) = iter.current() {
                batch.delete(&key);
            }
        }
        drop(iter);
        if batch.count() != 0 {
            db.commit(batch)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unavailable_store_rejects_reads_scans_and_writes_until_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let db = LevelDbStore::open(dir.path()).unwrap();
        db.put(b"live", b"volume").unwrap();
        db.lock().unwrap().failed = true;
        assert!(db.get(b"live").is_err());
        assert!(db.scan_all().is_err());
        assert!(db.put(b"new", b"volume").is_err());
        assert!(db.delete(b"live").is_err());
        drop(db);
        let reopened = LevelDbStore::open(dir.path()).unwrap();
        assert_eq!(reopened.get(b"live").unwrap().unwrap(), b"volume");
        assert_eq!(reopened.get(b"new").unwrap(), None);
    }
}
