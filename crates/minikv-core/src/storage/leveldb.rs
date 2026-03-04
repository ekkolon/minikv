//! LevelDB-backed implementation of `MetadataStore`.
//!
//! This uses `rusty-leveldb`, a pure Rust LevelDB implementation with no C++
//! FFI dependency. It was chosen because it exposes no `unsafe`, is fully
//! auditable, requires no C++ compiler, and provides sufficient performance
//! for metadata workloads.
//!
//! # Thread safety
//!
//! `rusty_leveldb::DB` is `Send` but not `Sync`. We wrap it in a `Mutex` to
//! allow sharing across threads. LevelDB operations are fast, so mutex
//! contention is minimal for typical metadata access. For bulk scans, which
//! hold the lock longer, callers may use `spawn_blocking` to avoid blocking
//! async tasks.

use std::path::Path;
use std::sync::Mutex;

use rusty_leveldb::{DB, LdbIterator, Options};
use tracing::debug;

use crate::error::Error;
use crate::storage::{KeyValuePair, MetadataStore};

/// LevelDB-backed metadata store.
pub struct LevelDbStore {
    db: Mutex<DB>,
}

impl LevelDbStore {
    /// Open or create a LevelDB database at the specified `path`.
    pub fn open(path: &Path) -> Result<Self, Error> {
        let opts = Options::default();
        let db = DB::open(path, opts).map_err(Error::from)?;
        debug!(path = ?path, "LevelDB opened");
        Ok(LevelDbStore { db: Mutex::new(db) })
    }
}

impl MetadataStore for LevelDbStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let mut db = self.db.lock().expect("LevelDB mutex poisoned");
        Ok(db.get(key))
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        let mut db = self.db.lock().expect("LevelDB mutex poisoned");
        db.put(key, value).map_err(Error::from)
    }

    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        let mut db = self.db.lock().expect("LevelDB mutex poisoned");
        db.delete(key).map_err(Error::from)
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<KeyValuePair>, Error> {
        let mut db = self.db.lock().expect("LevelDB mutex poisoned");
        let mut iter = db.new_iter().map_err(Error::from)?;
        iter.seek(prefix);

        let mut results = Vec::new();
        let mut key_buf = Vec::new();
        let mut val_buf = Vec::new();

        while iter.current(&mut key_buf, &mut val_buf) {
            if !key_buf.starts_with(prefix) {
                break;
            }
            results.push((key_buf.clone(), val_buf.clone()));
            if !iter.advance() {
                break;
            }
        }

        Ok(results)
    }

    fn scan_all(&self) -> Result<Vec<KeyValuePair>, Error> {
        let mut db = self.db.lock().expect("LevelDB mutex poisoned");
        let mut iter = db.new_iter().map_err(Error::from)?;
        iter.seek(b"");

        let mut results = Vec::new();
        let mut key_buf = Vec::new();
        let mut val_buf = Vec::new();

        while iter.current(&mut key_buf, &mut val_buf) {
            results.push((key_buf.clone(), val_buf.clone()));
            if !iter.advance() {
                break;
            }
        }

        Ok(results)
    }

    fn delete_all(&self) -> Result<(), Error> {
        let mut db = self.db.lock().expect("LevelDB mutex poisoned");
        let mut iter = db.new_iter().map_err(Error::from)?;
        iter.seek(b"");

        let mut keys = Vec::new();
        let mut key_buf = Vec::new();
        let mut val_buf = Vec::new();

        while iter.current(&mut key_buf, &mut val_buf) {
            keys.push(key_buf.clone());
            if !iter.advance() {
                break;
            }
        }
        drop(iter); // release borrow before mutating

        for k in keys {
            db.delete(&k).map_err(Error::from)?;
        }
        Ok(())
    }
}
