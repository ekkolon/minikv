//! Storage abstraction layer for metadata persistence.
//!
//! All interactions with SQLite or in-memory stores go through the
//! `MetadataStore` trait. This isolates storage concerns from business logic
//! and allows swapping backends in tests or future implementations.

pub mod leveldb;
pub mod sqlite;

use crate::error::Error;

/// A single key-value pair in a metadata store.
///
/// - The first element (`Vec<u8>`) is the key.
/// - The second element (`Vec<u8>`) is the associated value.
///
/// This type is used throughout `MetadataStore` APIs for operations that
/// return or manipulate multiple entries, such as `scan_prefix` or `scan_all`.
pub type KeyValuePair = (Vec<u8>, Vec<u8>);

/// Trait defining the interface for all metadata stores.
///
/// Implementors must be `Send + Sync` to allow sharing via `Arc<dyn MetadataStore>`
/// across async tasks.
pub trait MetadataStore: Send + Sync {
    /// Directory for persistent coordinator state. None for ephemeral backends.
    fn directory(&self) -> Option<&std::path::Path> {
        None
    }

    /// Allocate a durable, strictly increasing revision for volume recovery.
    /// Ephemeral stores without a journal return None.
    fn reserve_revision(&self) -> Result<Option<i64>, Error> {
        Ok(None)
    }

    /// Block normal opens while an offline import is incomplete.
    fn begin_restore(&self) -> Result<(), Error> {
        if self.scan_page(b"", b"", 1)?.is_empty() {
            Ok(())
        } else {
            Err(Error::NonEmptyDatabase)
        }
    }

    /// Finalize an offline import after advancing the revision floor.
    fn finish_restore(&self, _revision: i64) -> Result<(), Error> {
        Ok(())
    }

    /// Retrieve the value associated with `key`. Returns `None` if the key is absent.
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error>;

    /// Insert or update a key-value pair.
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error>;

    /// Delete the given key. Succeeds silently if the key does not exist.
    fn delete(&self, key: &[u8]) -> Result<(), Error>;

    /// Return all key-value pairs with keys starting with `prefix`,
    /// ordered lexicographically by key.
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<KeyValuePair>, Error>;

    /// Return at most `limit` matching entries, beginning at `start` (inclusive).
    /// Persistent backends should seek directly to the lower bound.
    fn scan_page(
        &self,
        prefix: &[u8],
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KeyValuePair>, Error> {
        Ok(self
            .scan_prefix(prefix)?
            .into_iter()
            .filter(|(key, _)| key.as_slice() >= start)
            .take(limit)
            .collect())
    }

    /// Return all key-value pairs in the store.
    fn scan_all(&self) -> Result<Vec<KeyValuePair>, Error>;

    /// Remove all entries in the store.
    fn delete_all(&self) -> Result<(), Error>;
}
