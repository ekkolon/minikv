//! Integration tests
//!
//! Each test spins up a real axum server with an in-memory metadata store
//! and wiremock volume servers, then exercises the full HTTP flow.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use minikv_core::locking::KeyLock;
use minikv_core::replication::build_volume_client;
use minikv_core::state::AppState;
use minikv_core::{Error, KeyValuePair, MetadataStore};
use minikv_server::http::build_router;
use std::sync::Mutex;
use tower::ServiceExt;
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
        volumes,
        vol_rewrite: HashMap::new(),
        fallback: None,
        replicas,
        subvolumes: 1,
        protect: false,
        checksum: true,
        accel_redirect: false,
        vol_timeout: Duration::from_secs(5),
        http_client: build_volume_client().unwrap(),
    });
    build_router(state, 64 * 1024 * 1024).unwrap()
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
        created.load(Ordering::Relaxed) == 1,
        "exactly one concurrent PUT must succeed"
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

async fn request(app: &axum::Router, method: &str, path: &str, body: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .body(Body::from(body.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap();
    let code = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (code, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn start_upload(app: &axum::Router) -> String {
    let (status, xml) = request(app, "POST", "/object?uploads", "").await;
    assert_eq!(status, StatusCode::OK);
    xml.split_once("<UploadId>")
        .unwrap()
        .1
        .split_once("</UploadId>")
        .unwrap()
        .0
        .to_owned()
}

#[tokio::test]
async fn multipart_is_key_bound_and_retryable() {
    let server = MockServer::start().await;
    let app = test_app(vec![server.address().to_string()]).await;
    let id = start_upload(&app).await;
    let part = format!("?uploadId={id}&partNumber=1");
    assert_eq!(
        request(&app, "PUT", &format!("/other{part}"), "bad")
            .await
            .0,
        403
    );
    assert_eq!(
        request(&app, "PUT", &format!("/object{part}"), "hello")
            .await
            .0,
        200
    );
    let path = format!("/object?uploadId={id}");
    let xml = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>";
    assert_eq!(request(&app, "POST", &path, "<Wrong/>").await.0, 400);
    assert_eq!(
        request(&app, "POST", &path, &xml.replace(">1<", ">2<"))
            .await
            .0,
        400
    );
    assert_eq!(request(&app, "POST", &path, xml).await.0, 500);
    Mock::given(method("PUT"))
        .and(wiremock::matchers::body_string("hello"))
        .respond_with(ResponseTemplate::new(201))
        .expect(1)
        .mount(&server)
        .await;
    assert_eq!(request(&app, "POST", &path, xml).await.0, 201);
    assert_eq!(request(&app, "POST", &path, xml).await.0, 403);
}

#[tokio::test]
async fn abort_never_deletes_the_published_object() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&server)
        .await;
    let app = test_app(vec![server.address().to_string()]).await;
    let id = start_upload(&app).await;
    assert_eq!(request(&app, "PUT", "/object", "data").await.0, 201);
    let path = format!("/object?uploadId={id}");
    assert_eq!(request(&app, "DELETE", &path, "").await.0, 204);
    assert_eq!(request(&app, "DELETE", &path, "").await.0, 403);
    assert_eq!(request(&app, "DELETE", "/object?typo", "").await.0, 400);
    assert_eq!(request(&app, "PUT", "/object", "other").await.0, 403);
    assert_eq!(request(&app, "GET", "/object", "").await.0, 503);
}

#[tokio::test]
async fn listing_escapes_keys_and_resumes_at_the_first_omitted_key() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .mount(&server)
        .await;
    let app = test_app(vec![server.address().to_string()]).await;
    for path in ["/bucket/a%26b", "/bucket/a%3Cx%3E"] {
        assert_eq!(request(&app, "PUT", path, "body").await.0, 201);
    }
    let (_, xml) = request(&app, "GET", "/bucket/?prefix=a&list-type=2", "").await;
    assert!(
        xml.contains("<Key>a&amp;b</Key>") && xml.contains("<Key>a&lt;x&gt;</Key>"),
        "{xml}"
    );
    let (_, first) = request(&app, "GET", "/bucket/?limit=1&list", "").await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&first).unwrap(),
        serde_json::json!({"next":"bucket/a<x>","keys":["bucket/a&b"]})
    );
    let (_, last) = request(&app, "GET", "/bucket/?list&start=bucket%2Fa%3Cx%3E", "").await;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&last).unwrap(),
        serde_json::json!({"next":"","keys":["bucket/a<x>"]})
    );
    for query in ["list&limit=0", "list&limit=1&limit=2", "x=list-type=2"] {
        assert_eq!(
            request(&app, "GET", &format!("/bucket/?{query}"), "")
                .await
                .0,
            400
        );
    }
}

#[tokio::test]
async fn invalid_mutations_have_no_side_effects() {
    let server = MockServer::start().await;
    let app = test_app(vec![server.address().to_string()]).await;
    assert_eq!(
        request(&app, "PUT", "/object?partNumber=1", "data").await.0,
        400
    );
    for xml in [
        "<Wrong><Object><Key>a</Key></Object></Wrong>",
        "<Delete/><Delete/>",
        "<Delete>",
    ] {
        assert_eq!(request(&app, "POST", "/prefix?delete", xml).await.0, 400);
    }
    let response = app
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/object")
                .header("Content-Type", "text/plain|bad")
                .body(Body::from("body"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 400);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn request_limit_rejects_an_oversized_part_before_storage() {
    let app = test_app(vec!["localhost:9999".into()]).await;
    assert_eq!(
        request(&app, "PUT", "/object", &"x".repeat(2 * 1024 * 1024 + 1))
            .await
            .0,
        413
    );
}

#[tokio::test]
async fn protected_batch_delete_honors_each_object_lock() {
    let server = MockServer::start().await;
    Mock::given(method("DELETE"))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    let host = server.address().to_string();
    let state = Arc::new(AppState {
        db: Arc::new(MemStore::default()),
        key_lock: KeyLock::new(),
        volumes: vec![host.clone()],
        vol_rewrite: HashMap::new(),
        fallback: Some("example.org".into()),
        replicas: 1,
        subvolumes: 1,
        protect: true,
        checksum: true,
        accel_redirect: false,
        vol_timeout: Duration::from_secs(1),
        http_client: build_volume_client().unwrap(),
    });
    state.db.put(b"prefix/key", host.as_bytes()).unwrap();
    let app = build_router(state.clone(), 64 * 1024 * 1024).unwrap();
    let xml = "<Delete><Object><Key>key</Key></Object></Delete>";
    let guard = state.key_lock.try_lock("prefix/key").unwrap();
    assert_eq!(request(&app, "POST", "/prefix?delete", xml).await.0, 409);
    drop(guard);
    assert_eq!(request(&app, "POST", "/prefix?delete", xml).await.0, 403);
    assert_eq!(request(&app, "UNLINK", "/prefix/key", "").await.0, 204);
    assert_eq!(request(&app, "GET", "/prefix/key", "").await.0, 404);
    assert_eq!(request(&app, "POST", "/prefix?delete", xml).await.0, 204);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/prefix/a%3Fb%23c")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.headers()["location"],
        "http://example.org/prefix/a%3Fb%23c"
    );
}
