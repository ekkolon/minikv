//! Per-key locking for concurrent write serialization.
//!
//! `KeyLock` allows exclusive access to a named key. Locks are automatically
//! released when the returned `KeyGuard` is dropped.
//!
//! # Example
//!
//! ```rust
//! use minikv_core::locking::KeyLock;
//!
//! let lock = KeyLock::new();
//! let guard = lock.try_lock("my-key").unwrap(); // handle None value
//! // perform work on "my-key"
//! drop(guard); // lock released automatically
//! ```

use dashmap::DashMap;
use std::sync::Arc;

/// Shared per-key lock map.
#[derive(Debug, Clone, Default)]
pub struct KeyLock {
    inner: Arc<DashMap<String, ()>>,
}

/// RAII guard that unlocks a key on drop.
pub struct KeyGuard {
    map: Arc<DashMap<String, ()>>,
    key: String,
}

impl Drop for KeyGuard {
    fn drop(&mut self) {
        self.map.remove(&self.key);
    }
}

impl KeyLock {
    /// Create a new per-key lock manager.
    pub fn new() -> Self {
        KeyLock::default()
    }

    /// Attempt to acquire an exclusive lock on `key`.
    ///
    /// Returns `Some(KeyGuard)` if the lock is available.
    /// Returns `None` if the key is already locked (409 Conflict semantics).
    ///
    /// The lock acquisition is atomic; no race occurs between checking and inserting.
    pub fn try_lock(&self, key: &str) -> Option<KeyGuard> {
        use dashmap::mapref::entry::Entry;
        match self.inner.entry(key.to_string()) {
            Entry::Occupied(_) => None,
            Entry::Vacant(e) => {
                e.insert(());
                Some(KeyGuard {
                    map: Arc::clone(&self.inner),
                    key: key.to_string(),
                })
            }
        }
    }

    /// Returns the number of currently locked keys (testing utility).
    #[cfg(test)]
    pub fn locked_count(&self) -> usize {
        self.inner.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc as StdArc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn lock_acquire_and_release() {
        let kl = KeyLock::new();
        let guard = kl.try_lock("key1").expect("should lock");
        assert_eq!(kl.locked_count(), 1);
        drop(guard);
        assert_eq!(kl.locked_count(), 0);
    }

    #[test]
    fn double_lock_same_key_fails() {
        let kl = KeyLock::new();
        let _guard = kl.try_lock("key1").expect("first lock");
        assert!(kl.try_lock("key1").is_none(), "second lock must fail");
    }

    #[test]
    fn different_keys_can_be_locked_concurrently() {
        let kl = KeyLock::new();
        let _g1 = kl.try_lock("key1").expect("lock key1");
        let _g2 = kl.try_lock("key2").expect("lock key2");
        assert_eq!(kl.locked_count(), 2);
    }

    #[test]
    fn lock_reacquirable_after_drop() {
        let kl = KeyLock::new();
        {
            let _g = kl.try_lock("key1").unwrap();
        }
        let _g2 = kl.try_lock("key1").expect("should re-lock after drop");
    }

    #[tokio::test]
    async fn concurrent_lock_contention() {
        let kl = StdArc::new(KeyLock::new());
        let wins = StdArc::new(AtomicUsize::new(0));
        let mut handles = vec![];

        for _ in 0..16 {
            let kl = StdArc::clone(&kl);
            let wins = StdArc::clone(&wins);
            handles.push(tokio::spawn(async move {
                if kl.try_lock("shared-key").is_some() {
                    wins.fetch_add(1, Ordering::Relaxed);
                    tokio::time::sleep(tokio::time::Duration::from_millis(1)).await;
                }
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        assert!(wins.load(Ordering::Relaxed) >= 1);
    }
}
