//! Replica placement, metadata storage and recovery for minikv.
//!
//! Use [`AppState`] for object operations. Its mutations take a per-key lock
//! and return [`Error::Busy`] on contention. A [`MetadataStore`] is synchronous,
//! so the async operations run storage calls on blocking workers.
//!
//! [`Record::path`] locates each generation. [`key_to_path`] maps legacy keys.
//! [`rebalance_all`] moves live objects when the configured topology changes.
//! [`rebuild_all`] replays the replicated journal and verifies live replicas.

mod body;
mod journal;
pub use body::MAX_OBJECT_BYTES;
pub mod error;
pub mod hashing;
pub mod locking;
pub mod rebalance;
pub mod rebuild;
pub mod record;
pub mod replication;
pub mod state;
pub mod storage;
pub mod volumes;

pub use error::Error;
pub use hashing::{key_to_path, volume_score};
pub use locking::{KeyGuard, KeyLock};
pub use rebalance::{rebalance_all, rebalance_key};
pub use rebuild::{AutoindexEntry, rebuild_all};
pub use record::{Deleted, Record};
pub use replication::{build_volume_client, remote_delete, remote_get, remote_head, remote_put};
pub use state::AppState;
pub use storage::{KeyValuePair, MetadataStore};
pub use volumes::{key_to_volume, needs_rebalance};
