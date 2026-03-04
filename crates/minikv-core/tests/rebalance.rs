//! Rebalance unit tests.
//!
//! These tests validate:
//! - Pure `needs_rebalance` semantics (order and membership sensitivity).
//! - `rebalance_key` behaviour using HTTP mocks instead of real volume servers.
//! - Correct handling of no-op, migration, and missing-object scenarios.
//!
//! An in-memory `MemStore` is used as the metadata backend.

use dashmap::DashMap;
use minikv_core::Error;
use minikv_core::KeyValuePair;
use minikv_core::MetadataStore;
use minikv_core::locking::KeyLock;
use minikv_core::rebalance::rebalance_key;
use minikv_core::replication::build_volume_client;
use minikv_core::state::AppState;
use minikv_core::volumes::needs_rebalance;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

// In-memory `MetadataStore` backed by a `BTreeMap`.
#[derive(Default)]
pub struct MemStore {
    inner: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl MetadataStore for MemStore {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.inner.lock().unwrap().get(key).cloned())
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.inner
            .lock()
            .unwrap()
            .insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        self.inner.lock().unwrap().remove(key);
        Ok(())
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<KeyValuePair>, Error> {
        let store = self.inner.lock().unwrap();
        Ok(store
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    fn scan_all(&self) -> Result<Vec<KeyValuePair>, Error> {
        let store = self.inner.lock().unwrap();
        Ok(store.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
    }

    fn delete_all(&self) -> Result<(), Error> {
        self.inner.lock().unwrap().clear();
        Ok(())
    }
}

/// Build a test `AppState` backed by `MemStore` and pointing at `volumes`.
fn make_state(volumes: Vec<String>) -> Arc<AppState> {
    let replicas = volumes.len().min(2);
    Arc::new(AppState {
        db: Arc::new(MemStore::default()),
        key_lock: KeyLock::new(),
        upload_ids: DashMap::new(),
        volumes,
        vol_rewrite: HashMap::new(),
        fallback: None,
        replicas,
        subvolumes: 1,
        protect: false,
        checksum: false,
        accel_redirect: false,
        vol_timeout: Duration::from_secs(5),
        http_client: build_volume_client(),
    })
}

// ── needs_rebalance unit tests ────────────────────────────────────────────

#[test]
fn needs_rebalance_same_order_false() {
    let v = vec!["a".into(), "b".into()];
    assert!(!needs_rebalance(&v, &v));
}

#[test]
fn needs_rebalance_different_order_true() {
    let a = vec!["a".into(), "b".into()];
    let b = vec!["b".into(), "a".into()];
    assert!(needs_rebalance(&a, &b));
}

#[test]
fn needs_rebalance_different_members_true() {
    let a = vec!["a".into(), "b".into()];
    let b = vec!["a".into(), "c".into()];
    assert!(needs_rebalance(&a, &b));
}

#[test]
fn needs_rebalance_different_lengths_true() {
    let a = vec!["a".into(), "b".into()];
    let b = vec!["a".into()];
    assert!(needs_rebalance(&a, &b));
}

// ── rebalance_key integration tests with mock HTTP ────────────────────────

/// Returns the key2path for "testkey". We use this to build mock URL paths.
fn test_key_path() -> String {
    minikv_core::hashing::key_to_path(b"testkey")
}

#[tokio::test]
async fn rebalance_key_already_ideal_is_noop() {
    let server_a = MockServer::start().await;
    let server_b = MockServer::start().await;

    let host_a = server_a.uri().strip_prefix("http://").unwrap().to_string();
    let host_b = server_b.uri().strip_prefix("http://").unwrap().to_string();

    let _kp = test_key_path();

    // Both volumes respond 200 to HEAD.
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server_a)
        .await;
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server_b)
        .await;

    let state = make_state(vec![host_a.clone(), host_b.clone()]);
    let current = vec![host_a.clone(), host_b.clone()];
    let ideal = vec![host_a.clone(), host_b.clone()];

    let result = rebalance_key(&state, b"testkey", &current, &ideal).await;
    assert!(result.unwrap());
}

#[tokio::test]
async fn rebalance_key_missing_from_all_volumes_returns_false() {
    let server = MockServer::start().await;

    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    let host = server.uri().strip_prefix("http://").unwrap().to_string();
    let state = make_state(vec![host.clone()]);

    let result = rebalance_key(
        &state,
        b"testkey",
        std::slice::from_ref(&host),
        std::slice::from_ref(&host),
    )
    .await;
    assert!(!result.unwrap());
}

#[tokio::test]
async fn rebalance_key_moves_to_new_volume() {
    let server_old = MockServer::start().await;
    let server_new = MockServer::start().await;

    let _kp = test_key_path();

    // Old volume: responds 200 to HEAD and serves content.
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server_old)
        .await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello".to_vec()))
        .mount(&server_old)
        .await;

    // New volume: accepts PUT, old volume serves DELETE.
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&server_new)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server_old)
        .await;

    let host_old = server_old
        .uri()
        .strip_prefix("http://")
        .unwrap()
        .to_string();
    let host_new = server_new
        .uri()
        .strip_prefix("http://")
        .unwrap()
        .to_string();

    let state = make_state(vec![host_old.clone(), host_new.clone()]);

    // Write the record in DB as currently on old volume.
    state.db.put(b"testkey", b"hello,world").unwrap();

    let result = rebalance_key(
        &state,
        b"testkey",
        std::slice::from_ref(&host_old),
        std::slice::from_ref(&host_new),
    )
    .await;

    assert!(result.is_ok(), "rebalance should not error: {result:?}");
}
