//! Offline import only. LevelDB never serves live reads or writes.
//!
//! The legacy reader can skip damaged tables, so require an independent
//! key count and compare the scan with point reads. Work on a private copy
//! because opening LevelDB can mutate its log and manifest.

use crate::{Error, MetadataStore, Record};
use rusty_leveldb::{DB, LdbIterator, Options};
use std::path::Path;

pub fn import(
    source: &Path,
    destination: &dyn MetadataStore,
    expected: usize,
) -> Result<(), Error> {
    if !source.join("CURRENT").is_file() {
        return Err(Error::Integrity("missing LevelDB CURRENT file"));
    }
    let copy = tempfile::tempdir()?;
    for entry in source.read_dir()? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            return Err(Error::Integrity("expected only regular LevelDB files"));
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
        if name.is_empty() || name.chars().any(char::is_control) {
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
