//! Offline import only. LevelDB never serves live reads or writes.
//!
//! The legacy reader can skip damaged tables, so require an independent
//! key count and compare the scan with point reads. Work on a private copy
//! because opening LevelDB can mutate its log and manifest.

use crate::{Error, MetadataStore, Record};
use rusty_leveldb::{DB, LdbIterator, Options};
use std::{
    fs::{File, TryLockError},
    path::{Path, PathBuf},
};

/// Exclusive access to the previous minikv installation. Retain the guard
/// through cutover so the old writer cannot reopen the directory.
pub struct Source {
    directory: PathBuf,
    _lock: File,
}

impl Source {
    /// Acquire the same file lock as the legacy Rust server without opening its DB.
    pub fn acquire(path: &Path) -> Result<Self, Error> {
        if !path.join("CURRENT").is_file() {
            return Err(Error::Integrity("missing LevelDB CURRENT file"));
        }
        let lock = File::open(path.join("LOCK"))?;
        match lock.try_lock() {
            Ok(()) => Ok(Self {
                directory: path.to_owned(),
                _lock: lock,
            }),
            Err(TryLockError::WouldBlock) => Err(Error::Busy),
            Err(TryLockError::Error(e)) => Err(e.into()),
        }
    }

    /// Check the independent count and compare every entry to a point lookup.
    pub fn import(&self, destination: &dyn MetadataStore, expected: usize) -> Result<(), Error> {
        let source = &self.directory;
        let copy = tempfile::tempdir()?;
        for entry in source.read_dir()? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                return Err(Error::Integrity("expected only regular LevelDB files"));
            }
            // LOCK carries no data and is exclusively locked on Windows.
            if entry.file_name() == "LOCK" {
                continue;
            }
            std::fs::copy(entry.path(), copy.path().join(entry.file_name()))?;
        }
        let mut db = DB::open(
            copy.path(),
            Options {
                create_if_missing: false,
                paranoid_checks: true,
                ..Options::default()
            },
        )?;
        let snapshot = db.get_snapshot();
        let mut iter = db.new_iter()?;
        let mut count = 0;
        while iter.advance() {
            let (key, value) = iter
                .current()
                .ok_or(Error::Integrity("invalid LevelDB iterator"))?;
            if db.get_at(&snapshot, &key)?.as_deref() != Some(value.as_ref()) {
                return Err(Error::Integrity("LevelDB scan disagrees with point read"));
            }
            let name = std::str::from_utf8(&key).map_err(|_| Error::InvalidPath)?;
            if name.is_empty() || name.len() > 3000 || name.chars().any(char::is_control) {
                return Err(Error::InvalidPath);
            }
            Record::decode(&value)?;
            destination.put(&key, &value)?;
            count += 1;
        }
        if expected != count {
            return Err(Error::Integrity("unexpected LevelDB record count"));
        }
        Ok(())
    }
}

/// Import a stopped database into an empty destination.
pub fn import(
    source: &Path,
    destination: &dyn MetadataStore,
    expected: usize,
) -> Result<(), Error> {
    Source::acquire(source)?.import(destination, expected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::sqlite::SqliteStore;

    #[test]
    fn import_checks_count_and_preserves_hidden_records() {
        let old = tempfile::tempdir().unwrap();
        let new = tempfile::tempdir().unwrap();
        let mut source = DB::open(old.path(), Options::default()).unwrap();
        source.put(b"hidden", b"DELETEDTYPEimage/png|vol").unwrap();
        source.flush().unwrap();
        assert!(matches!(Source::acquire(old.path()), Err(Error::Busy)));
        drop(source);
        assert!(SqliteStore::open(old.path()).is_err());
        let target = SqliteStore::open(new.path()).unwrap();
        assert!(import(old.path(), &target, 2).is_err());
        import(old.path(), &target, 1).unwrap();
        assert_eq!(
            target.get(b"hidden").unwrap().unwrap(),
            b"DELETEDTYPEimage/png|vol"
        );
    }
}
