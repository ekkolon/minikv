//! Start a replacement server while the legacy writer still owns its lock.

use minikv_core::{build_volume_client, key_to_path};
use rusty_leveldb::{DB, Options};
use std::process::{Child, Command};
use std::time::Duration;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn upgrade_waits_for_the_writer_and_publishes_only_verified_records() {
    let volume = MockServer::start().await;
    let host = volume.address().to_string();
    Mock::given(method("GET"))
        .and(path("/"))
        .respond_with(ResponseTemplate::new(200).set_body_string("[]"))
        .mount(&volume)
        .await;
    Mock::given(method("GET"))
        .and(path(key_to_path(b"live")))
        .respond_with(ResponseTemplate::new(200).set_body_bytes("original"))
        .mount(&volume)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(201))
        .expect(2)
        .mount(&volume)
        .await;
    Mock::given(method("HEAD"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&volume)
        .await;

    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let mut writer = DB::open(old.path(), Options::default()).unwrap();
    writer
        .put(b"live", format!("TYPEimage/png|{host}").as_bytes())
        .unwrap();
    writer.flush().unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_minikv"))
            .args(["server", "--wait-for-lock", "--db"])
            .arg(new.path())
            .arg("--upgrade-from-leveldb")
            .arg(old.path())
            .args([
                "--expected-keys",
                "2",
                "--volumes",
                &host,
                "--replicas",
                "1",
                "--port",
                &port.to_string(),
            ])
            .spawn()
            .unwrap(),
    );
    for _ in 0..100 {
        if new.path().join("initialized").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(new.path().join("initialized").exists());
    assert!(server.0.try_wait().unwrap().is_none());
    assert!(volume.received_requests().await.unwrap().is_empty());
    writer
        .put(b"hidden", format!("DELETED{host}").as_bytes())
        .unwrap();
    writer.flush().unwrap();
    drop(writer);

    let client = build_volume_client().unwrap();
    let live = format!("http://127.0.0.1:{port}/live");
    let response = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(server.0.try_wait().unwrap().is_none());
            if let Ok(resp) = client.get(&live).send().await {
                break resp;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(response.status(), 302);
    assert_eq!(response.headers()["content-type"], "image/png");
    assert_eq!(
        response.headers()["content-blake3"],
        blake3::hash(b"original").to_string()
    );
    assert_eq!(
        client
            .get(format!("http://127.0.0.1:{port}/hidden"))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert!(minikv_core::storage::leveldb::Source::acquire(old.path()).is_err());
}
