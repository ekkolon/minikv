//! Rebalance unit tests.
//!
//! These tests validate:
//! - Pure `needs_rebalance` semantics (order and membership sensitivity).
//! - `rebalance_key` behaviour using HTTP mocks instead of real volume servers.
//! - Correct handling of no-op, migration, and missing-object scenarios.
//!
//! An in-memory `MemStore` is used as the metadata backend.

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
        volumes,
        vol_rewrite: HashMap::new(),
        fallback: None,
        replicas,
        subvolumes: 1,
        protect: false,
        checksum: false,
        accel_redirect: false,
        vol_timeout: Duration::from_secs(5),
        http_client: build_volume_client().unwrap(),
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
#[tokio::test]
async fn rebalance_key_already_ideal_is_noop() {
    let server_a = MockServer::start().await;
    let server_b = MockServer::start().await;

    let host_a = server_a.uri().strip_prefix("http://").unwrap().to_string();
    let host_b = server_b.uri().strip_prefix("http://").unwrap().to_string();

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

    // Seed in placement order so this path needs only HEAD probes.
    let ideal = minikv_core::key_to_volume(b"testkey", &state.volumes, 2, 1);
    state
        .db
        .put(b"testkey", ideal.join(",").as_bytes())
        .unwrap();
    rebalance_key(&state, "testkey").await.unwrap();
}

#[tokio::test]
async fn rebalance_key_missing_from_all_volumes_reports_unavailable() {
    let server = MockServer::start().await;

    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    let host = server.uri().strip_prefix("http://").unwrap().to_string();
    let state = make_state(vec![host.clone()]);

    state.db.put(b"testkey", host.as_bytes()).unwrap();
    assert!(matches!(
        rebalance_key(&state, "testkey").await,
        Err(Error::Unavailable)
    ));
}

#[tokio::test]
async fn rebalance_key_moves_to_new_volume() {
    let server_old = MockServer::start().await;
    let server_new = MockServer::start().await;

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

    let state = make_state(vec![host_new.clone()]);
    let hash = blake3::hash(b"hello").to_hex();
    state
        .db
        .put(
            b"testkey",
            format!("HASH{hash}TYPEtext/plain|{host_old}").as_bytes(),
        )
        .unwrap();
    rebalance_key(&state, "testkey").await.unwrap();
    let record = state.get_record(b"testkey").await.unwrap();
    assert_eq!(record.volumes, [host_new]);
    assert_eq!(record.hash.as_deref(), Some(hash.as_str()));
    assert_eq!(record.content_type.as_deref(), Some("text/plain"));
}

#[tokio::test]
async fn maintenance_never_revives_a_tombstone() {
    let state = make_state(vec!["offline:8080".into()]);
    let value = b"DELETEDTYPEimage/png|offline:8080";
    state.db.put(b"hidden", value).unwrap();
    minikv_core::rebalance_all(state.clone()).await.unwrap();
    assert!(matches!(
        minikv_core::rebuild_all(state.clone()).await,
        Err(Error::NonEmptyDatabase)
    ));
    assert_eq!(state.db.get(b"hidden").unwrap().unwrap(), value);
}

#[tokio::test]
async fn corrupt_source_cannot_replace_the_last_copy() {
    let old = MockServer::start().await;
    let new = MockServer::start().await;
    for verb in ["HEAD", "GET"] {
        Mock::given(method(verb))
            .respond_with(ResponseTemplate::new(200).set_body_bytes("bad"))
            .mount(&old)
            .await;
    }
    let state = make_state(vec![new.address().to_string()]);
    let record = format!("HASH{}{}", blake3::hash(b"good"), old.address());
    state.db.put(b"k", record.as_bytes()).unwrap();
    assert!(matches!(
        minikv_core::rebalance_all(state.clone()).await,
        Err(Error::RebalanceFailed(1))
    ));
    assert_eq!(state.db.get(b"k").unwrap().unwrap(), record.as_bytes());
    assert!(new.received_requests().await.unwrap().is_empty());
    assert!(
        old.received_requests()
            .await
            .unwrap()
            .iter()
            .all(|r| r.method != "DELETE")
    );
}

#[tokio::test]
async fn rebuild_validates_the_hash_directories_and_recovers_shards() {
    use wiremock::matchers::path;
    let server = MockServer::start().await;
    for (url, name, kind) in [
        ("/", "sv00", "directory"),
        ("/sv00/", "ea", "directory"),
        ("/sv00/ea/", "8f", "directory"),
        ("/sv00/ea/8f/", "aGVsbG8=", "file"),
    ] {
        Mock::given(method("GET"))
            .and(path(url))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!([{"name": name,"type":kind,"mtime":"now"}])),
            )
            .mount(&server)
            .await;
    }
    let state = make_state(vec![server.address().to_string()]);
    minikv_core::rebuild_all(state.clone()).await.unwrap();
    assert_eq!(
        state.get_record(b"hello").await.unwrap().volumes,
        [format!("{}/sv00", server.address())]
    );
}

#[tokio::test]
async fn listing_failure_is_reported() {
    let server = MockServer::start().await;
    let state = make_state(vec![server.address().to_string()]);
    assert!(minikv_core::rebuild_all(state).await.is_err());
}

#[tokio::test]
async fn corrupted_metadata_cannot_be_overwritten() {
    let state = make_state(vec!["offline:8080".into()]);
    state.db.put(b"broken", b"HASHbad").unwrap();
    assert!(matches!(
        state.write_to_replicas("broken", "body".into(), None).await,
        Err(Error::RecordDecode(_))
    ));
    assert_eq!(state.db.get(b"broken").unwrap().unwrap(), b"HASHbad");
}

#[test]
fn leveldb_pages_survive_reopen_and_deletions() {
    use minikv_core::storage::leveldb::LevelDbStore;
    let dir = tempfile::tempdir().unwrap();
    {
        let db = LevelDbStore::open(dir.path()).unwrap();
        for key in ["a", "ab", "ac", "ad", "b"] {
            db.put(key.as_bytes(), b"host").unwrap();
        }
        db.delete(b"ac").unwrap();
    }
    let db = LevelDbStore::open(dir.path()).unwrap();
    assert_eq!(db.scan_page(b"a", b"ab", 1).unwrap()[0].0, b"ab");
    assert_eq!(
        db.scan_page(b"a", b"ab\0", 3).unwrap(),
        [(b"ad".to_vec(), b"host".to_vec())]
    );
    assert_eq!(db.scan_all().unwrap().len(), 4);
    db.delete_all().unwrap();
    assert!(db.scan_all().unwrap().is_empty());
}
