//! Synchronous LevelDB storage. Async callers should use a blocking worker.

use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use rusty_leveldb::{DB, LdbIterator, Options, WriteBatch};

use crate::error::Error;
use crate::storage::{KeyValuePair, MetadataStore};

/// A serialized LevelDB handle. Each mutation flushes the write log.
pub struct LevelDbStore {
    db: Mutex<DB>,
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
            db: Mutex::new(DB::open(path, options)?),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, DB>, Error> {
        self.db
            .lock()
            .map_err(|_| Error::LevelDb("database lock poisoned".into()))
    }
}

impl MetadataStore for LevelDbStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let mut db = self.lock()?;
        // DB::get discards read errors, making them indistinguishable from missing keys.
        let snapshot = db.get_snapshot();
        Ok(db.get_at(&snapshot, key)?.map(|value| value.to_vec()))
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        let mut batch = WriteBatch::default();
        batch.put(key, value);
        self.lock()?.write(batch, true)?;
        Ok(())
    }

    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        let mut batch = WriteBatch::default();
        batch.delete(key);
        self.lock()?.write(batch, true)?;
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
        let mut db = self.lock()?;
        let mut iter = db.new_iter()?;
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
        let mut iter = db.new_iter()?;
        let mut batch = WriteBatch::default();
        while iter.advance() {
            if let Some((key, _)) = iter.current() {
                batch.delete(&key);
            }
        }
        drop(iter);
        if batch.count() != 0 {
            db.write(batch, true)?;
        }
        Ok(())
    }
}
