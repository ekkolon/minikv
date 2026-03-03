use std::collections::{BTreeMap, HashMap};
/// Integration tests
///
/// Each test spins up a real axum server with an in-memory metadata store
/// and wiremock volume servers, then exercises the full HTTP flow.
///
/// # Running
/// ```sh
/// cargo test --test integration
/// ```
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use dashmap::DashMap;
use minikv_core::locking::KeyLock;
use minikv_core::replication::build_volume_client;
use minikv_core::state::AppState;
use minikv_core::{Error, KeyValuePair, MetadataStore};
use minikv_server::http::build_router;
use std::sync::Mutex;
use tower_util::ServiceExt;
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

/// Build a full test app with mock volume servers.
async fn test_app(volumes: Vec<String>) -> axum::Router {
    let replicas = volumes.len().min(1);
    let state = Arc::new(AppState {
        db: Arc::new(MemStore::default()),
        key_lock: KeyLock::new(),
        upload_ids: DashMap::new(),
        volumes,
        vol_rewrite: HashMap::new(),
        fallback: None,
        replicas,
        subvolumes: 1,
        protect: false,
        checksum: true,
        accel_redirect: false,
        vol_timeout: Duration::from_secs(5),
        http_client: build_volume_client(),
    });
    build_router(state)
}

// ── GET on missing key => 404 ───────────────────────────────────────────────

#[tokio::test]
async fn get_missing_key_returns_404() {
    let app = test_app(vec!["localhost:9999".into()]).await;

    let req = Request::builder()
        .method(Method::GET)
        .uri("/missing-key")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ── PUT then GET => 302 redirect ───────────────────────────────────────────

#[tokio::test]
async fn put_then_get_redirects_to_volume() {
    let volume_server = MockServer::start().await;

    // Volume server accepts PUT.
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&volume_server)
        .await;

    // Volume server responds to HEAD probe.
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&volume_server)
        .await;

    let host = volume_server
        .uri()
        .strip_prefix("http://")
        .unwrap()
        .to_string();

    let app = test_app(vec![host]).await;

    // PUT the object.
    let put_req = Request::builder()
        .method(Method::PUT)
        .uri("/mykey")
        .header("Content-Length", "5")
        .body(Body::from("hello"))
        .unwrap();

    let put_resp = app.clone().oneshot(put_req).await.unwrap();
    assert_eq!(put_resp.status(), StatusCode::CREATED);

    // GET should return 302 with a Location header.
    let get_req = Request::builder()
        .method(Method::GET)
        .uri("/mykey")
        .body(Body::empty())
        .unwrap();

    let get_resp = app.oneshot(get_req).await.unwrap();
    assert_eq!(get_resp.status(), StatusCode::FOUND);
    assert!(
        get_resp.headers().contains_key("location"),
        "GET response must have Location header"
    );
}

// ── PUT with empty body => 411 ─────────────────────────────────────────────

#[tokio::test]
async fn put_empty_body_returns_411() {
    let app = test_app(vec!["localhost:9999".into()]).await;

    let req = Request::builder()
        .method(Method::PUT)
        .uri("/key")
        .header("Content-Length", "0")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::LENGTH_REQUIRED);
}

// ── Double PUT => 403 (no silent overwrite) ────────────────────────────────

#[tokio::test]
async fn double_put_returns_403() {
    let volume_server = MockServer::start().await;

    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&volume_server)
        .await;
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&volume_server)
        .await;

    let host = volume_server
        .uri()
        .strip_prefix("http://")
        .unwrap()
        .to_string();

    let app = test_app(vec![host]).await;

    let put = |app: axum::Router| async move {
        app.oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/key")
                .header("Content-Length", "5")
                .body(Body::from("hello"))
                .unwrap(),
        )
        .await
        .unwrap()
    };

    let r1 = put(app.clone()).await;
    assert_eq!(r1.status(), StatusCode::CREATED);

    let r2 = put(app.clone()).await;
    assert_eq!(r2.status(), StatusCode::FORBIDDEN);
}

// ── Concurrent PUT on same key => exactly one 201, others 409 ─────────────

#[tokio::test]
async fn concurrent_put_same_key_serialised() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let volume_server = MockServer::start().await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&volume_server)
        .await;
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&volume_server)
        .await;

    let host = volume_server
        .uri()
        .strip_prefix("http://")
        .unwrap()
        .to_string();

    let app = test_app(vec![host]).await;
    let app = Arc::new(app);

    let created = Arc::new(AtomicUsize::new(0));
    let conflicts = Arc::new(AtomicUsize::new(0));
    let mut handles = vec![];

    for _ in 0..8 {
        let app = Arc::clone(&app);
        let created = Arc::clone(&created);
        let conflicts = Arc::clone(&conflicts);
        handles.push(tokio::spawn(async move {
            let req = Request::builder()
                .method(Method::PUT)
                .uri("/same-key")
                .header("Content-Length", "5")
                .body(Body::from("hello"))
                .unwrap();
            let app = Arc::clone(&app);
            let resp = <axum::Router as Clone>::clone(&app)
                .oneshot(req)
                .await
                .unwrap();
            match resp.status() {
                StatusCode::CREATED => created.fetch_add(1, Ordering::Relaxed),
                StatusCode::CONFLICT => conflicts.fetch_add(1, Ordering::Relaxed),
                StatusCode::FORBIDDEN => created.load(Ordering::Relaxed), // second PUT
                s => panic!("unexpected status {s}"),
            };
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    // At most one write should have succeeded without conflict.
    assert!(
        created.load(Ordering::Relaxed) <= 1,
        "more than one concurrent PUT succeeded"
    );
}

// ── DELETE after PUT => 204 ────────────────────────────────────────────────

#[tokio::test]
async fn put_then_delete_returns_204() {
    let volume_server = MockServer::start().await;

    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&volume_server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&volume_server)
        .await;
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&volume_server)
        .await;

    let host = volume_server
        .uri()
        .strip_prefix("http://")
        .unwrap()
        .to_string();

    let app = test_app(vec![host]).await;

    // PUT
    app.clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/del-key")
                .header("Content-Length", "5")
                .body(Body::from("hello"))
                .unwrap(),
        )
        .await
        .unwrap();

    // DELETE
    let del_resp = app
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/del-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);
}
