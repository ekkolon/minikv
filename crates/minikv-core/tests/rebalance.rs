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
    Mock::given(method("GET"))
        .and(path("/sv00/ea/8f/aGVsbG8="))
        .respond_with(ResponseTemplate::new(200).set_body_bytes("body"))
        .mount(&server)
        .await;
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
    assert!(
        minikv_core::rebuild::require_empty_volumes(&state)
            .await
            .is_err()
    );
    minikv_core::rebuild::salvage_legacy(state.clone())
        .await
        .unwrap();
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
fn sqlite_pages_survive_reopen_and_deletions() {
    use minikv_core::storage::sqlite::SqliteStore;
    let dir = tempfile::tempdir().unwrap();
    {
        let db = SqliteStore::open(dir.path()).unwrap();
        for key in ["a", "ab", "ac", "ad", "b"] {
            db.put(key.as_bytes(), b"host").unwrap();
        }
        db.delete(b"ac").unwrap();
    }
    let db = SqliteStore::open(dir.path()).unwrap();
    assert_eq!(db.scan_page(b"a", b"ab", 1).unwrap()[0].0, b"ab");
    assert_eq!(
        db.scan_page(b"a", b"ab\0", 3).unwrap(),
        [(b"ad".to_vec(), b"host".to_vec())]
    );
    assert_eq!(db.scan_all().unwrap().len(), 4);
    db.delete_all().unwrap();
    assert!(db.scan_all().unwrap().is_empty());
}

/// Minimal WebDAV + autoindex for recovery tests. Directory order is deliberately reversed.
#[derive(Clone, Default)]
struct Volume(Arc<Mutex<BTreeMap<String, Vec<u8>>>>);

impl wiremock::Respond for Volume {
    fn respond(&self, req: &wiremock::Request) -> ResponseTemplate {
        let path = req.url.path();
        let mut files = self.0.lock().unwrap();
        match req.method.as_str() {
            "PUT" => {
                files.insert(path.to_owned(), req.body.clone());
                ResponseTemplate::new(201)
            }
            "DELETE" => {
                files.remove(path);
                ResponseTemplate::new(204)
            }
            "GET" if path.ends_with('/') => {
                let mut entries = BTreeMap::new();
                for name in files.keys().filter_map(|s| s.strip_prefix(path)) {
                    let (name, kind) = name
                        .split_once('/')
                        .map_or((name, "file"), |(dir, _)| (dir, "directory"));
                    entries.insert(
                        name,
                        serde_json::json!({"name":name,"type":kind,"mtime":"now"}),
                    );
                }
                ResponseTemplate::new(200)
                    .set_body_json(entries.into_values().rev().collect::<Vec<_>>())
            }
            "GET" => files.get(path).map_or_else(
                || ResponseTemplate::new(404),
                |bytes| ResponseTemplate::new(200).set_body_bytes(bytes.clone()),
            ),
            _ => ResponseTemplate::new(405),
        }
    }
}

fn persistent(host: &str, dir: &tempfile::TempDir) -> Arc<AppState> {
    let mut state = make_state(vec![host.to_owned()]);
    let app = Arc::get_mut(&mut state).unwrap();
    app.db = Arc::new(minikv_core::storage::sqlite::SqliteStore::open(dir.path()).unwrap());
    app.checksum = true;
    state
}

#[tokio::test]
async fn journal_preserves_metadata_deletions_and_revision_order() {
    let volume = Volume::default();
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(volume.clone())
        .mount(&server)
        .await;
    let host = server.address().to_string();
    let dir = tempfile::tempdir().unwrap();
    let state = persistent(&host, &dir);
    for key in ["live", "hidden", "gone"] {
        state
            .write_to_replicas(key, "hello".into(), Some("text/plain".into()))
            .await
            .unwrap();
    }
    state.delete("hidden", true).await.unwrap();
    state.delete("gone", false).await.unwrap();
    let live = state.get_record(b"live").await.unwrap();
    let hidden = state.get_record(b"hidden").await.unwrap();
    assert!(live.generation.is_some());
    drop(state);

    let restored_dir = tempfile::tempdir().unwrap();
    let restored = persistent(&host, &restored_dir);
    minikv_core::rebuild_all(restored.clone()).await.unwrap();
    assert_eq!(restored.get_record(b"live").await.unwrap(), live);
    assert_eq!(restored.get_record(b"hidden").await.unwrap(), hidden);
    assert_eq!(
        restored.get_record(b"gone").await.unwrap(),
        minikv_core::Record::not_found()
    );
    restored
        .write_to_replicas("gone", "new".into(), None)
        .await
        .unwrap();
    let second_dir = tempfile::tempdir().unwrap();
    let second = persistent(&host, &second_dir);
    minikv_core::rebuild_all(second.clone()).await.unwrap();
    assert_eq!(
        second.get_record(b"gone").await.unwrap().deleted,
        minikv_core::Deleted::No
    );
    volume
        .0
        .lock()
        .unwrap()
        .insert(live.path(b"live"), b"bad".to_vec());
    let bad_dir = tempfile::tempdir().unwrap();
    assert!(matches!(
        minikv_core::rebuild_all(persistent(&host, &bad_dir)).await,
        Err(Error::Integrity(_))
    ));
    assert!(minikv_core::storage::sqlite::SqliteStore::open(bad_dir.path()).is_err());
    let corrupt_dir = tempfile::tempdir().unwrap();
    for (name, bytes) in volume.0.lock().unwrap().iter_mut() {
        if name.ends_with(".json") {
            bytes.push(b' ');
        }
    }
    assert!(matches!(
        minikv_core::rebuild_all(persistent(&host, &corrupt_dir)).await,
        Err(Error::Integrity("recovery record checksum mismatch"))
    ));
}

#[tokio::test]
async fn recovery_rejects_missing_journal_copies_and_divergent_unhashed_replicas() {
    let a = MockServer::start().await;
    let b = MockServer::start().await;
    let first = Volume::default();
    let second = Volume::default();
    for (server, volume) in [(&a, &first), (&b, &second)] {
        Mock::given(wiremock::matchers::any())
            .respond_with(volume.clone())
            .mount(server)
            .await;
    }
    let hosts = vec![a.address().to_string(), b.address().to_string()];
    let open = |dir: &tempfile::TempDir| {
        let mut state = make_state(hosts.clone());
        Arc::get_mut(&mut state).unwrap().db =
            Arc::new(minikv_core::storage::sqlite::SqliteStore::open(dir.path()).unwrap());
        state
    };
    let dir = tempfile::tempdir().unwrap();
    let state = open(&dir);
    minikv_core::rebuild::require_empty_volumes(&state)
        .await
        .unwrap();
    state
        .write_to_replicas("live", "body".into(), None)
        .await
        .unwrap();
    let live = state.get_record(b"live").await.unwrap();
    assert!(live.hash.is_none());
    drop(state);

    let body = live.path(b"live");
    second.0.lock().unwrap().insert(body, b"different".to_vec());
    let bad = tempfile::tempdir().unwrap();
    assert!(matches!(
        minikv_core::rebuild_all(open(&bad)).await,
        Err(Error::Integrity("recovered object checksum mismatch"))
    ));
    second
        .0
        .lock()
        .unwrap()
        .retain(|path, _| !path.ends_with(".json"));
    let incomplete = tempfile::tempdir().unwrap();
    assert!(matches!(
        minikv_core::rebuild_all(open(&incomplete)).await,
        Err(Error::Integrity("incomplete live recovery record"))
    ));
}

#[tokio::test]
async fn legacy_inventory_is_authoritative_and_unknown_keys_stay_hidden() {
    use minikv_core::{Deleted, key_to_path, rebuild::salvage_with_inventory};
    let server = MockServer::start().await;
    let volume = Volume::default();
    for key in ["live", "unlinked", "deleted", "unknown"] {
        volume
            .0
            .lock()
            .unwrap()
            .insert(key_to_path(key.as_bytes()), b"original".to_vec());
    }
    Mock::given(wiremock::matchers::any())
        .respond_with(volume.clone())
        .mount(&server)
        .await;
    let host = server.address().to_string();
    let dir = tempfile::tempdir().unwrap();
    let inventory = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        inventory.path(),
        concat!(
            "{\"key\":\"live\",\"state\":\"live\",\"content_type\":\"image/png\"}\n",
            "{\"key\":\"unlinked\",\"state\":\"unlinked\"}\n",
            "{\"key\":\"deleted\",\"state\":\"deleted\"}\n",
            "{\"key\":\"gone\",\"state\":\"deleted\"}\n"
        ),
    )
    .unwrap();
    let state = persistent(&host, &dir);
    salvage_with_inventory(state.clone(), Some(inventory.path()))
        .await
        .unwrap();
    let fresh = tempfile::tempdir().unwrap();
    let recovered = persistent(&host, &fresh);
    minikv_core::rebuild_all(recovered.clone()).await.unwrap();
    for db in [state, recovered] {
        let live = db.get_record(b"live").await.unwrap();
        assert_eq!(live.deleted, Deleted::No);
        assert_eq!(live.content_type.as_deref(), Some("image/png"));
        assert_eq!(live.hash, Some(blake3::hash(b"original").to_string()));
        for name in [b"unknown".as_slice(), b"unlinked"] {
            let record = db.get_record(name).await.unwrap();
            assert_eq!(record.deleted, Deleted::Soft);
            assert_eq!(record.hash, live.hash);
        }
        for name in [b"deleted".as_slice(), b"gone"] {
            assert_eq!(db.get_record(name).await.unwrap().deleted, Deleted::Hard);
        }
    }
    let files = volume.0.lock().unwrap();
    assert!(files.contains_key(&key_to_path(b"deleted")));
    assert_eq!(
        files.keys().filter(|name| name.ends_with(".json")).count(),
        5
    );
}

#[tokio::test]
async fn invalid_inventory_is_rejected_before_publication() {
    use minikv_core::{key_to_path, rebuild::salvage_with_inventory};
    let server = MockServer::start().await;
    let volume = Volume::default();
    for key in ["a", "b"] {
        volume
            .0
            .lock()
            .unwrap()
            .insert(key_to_path(key.as_bytes()), b"original".to_vec());
    }
    Mock::given(wiremock::matchers::any())
        .respond_with(volume.clone())
        .mount(&server)
        .await;
    let host = server.address().to_string();
    for bad in [
        r#"{"key":"a","state":"deleted"}"#.to_owned(),
        r#"{"key":"absent","state":"live"}"#.to_owned(),
        r#"{"key":"b","state":"live","content_type":"invalid"}"#.to_owned(),
        format!(
            r#"{{"key":"b","state":"live","blake3":"{}"}}"#,
            blake3::hash(b"different")
        ),
        r#"{"key":"b","state":"live","typo":1}"#.to_owned(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            format!("{{\"key\":\"a\",\"state\":\"live\"}}\n{bad}\n"),
        )
        .unwrap();
        assert!(
            salvage_with_inventory(persistent(&host, &dir), Some(file.path()))
                .await
                .is_err()
        );
        assert!(minikv_core::storage::sqlite::SqliteStore::open(dir.path()).is_err());
        assert_eq!(volume.0.lock().unwrap().len(), 2);
    }
}
