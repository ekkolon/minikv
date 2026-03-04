//! Remote volume server operations.
//!
//! This module contains the HTTP primitives used to communicate with
//! volume servers. Each function encodes strict success criteria and
//! converts all transport or unexpected status failures into `Error`.
//!
//! These functions are intentionally minimal and side-effect free beyond
//! logging. Higher-level retry or orchestration logic belongs in the
//! caller.

use std::time::Duration;

use bytes::Bytes;
use reqwest::StatusCode;
use tracing::{debug, warn};

use crate::error::Error;

/// Issue a DELETE request to a volume server for the object at `url`.
///
/// Success is defined as:
/// - `204 No Content` (object deleted)
/// - `404 Not Found` (object already absent)
///
/// Any other status is treated as a hard failure and returned as
/// `Error::RemoteStatus`. Transport-level errors are mapped to
/// `Error::HttpClient`.
pub async fn remote_delete(client: &reqwest::Client, url: &str) -> Result<(), Error> {
    debug!(url, "remote DELETE");
    let resp = client.delete(url).send().await.map_err(Error::HttpClient)?;

    match resp.status() {
        StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => Ok(()),
        s => Err(Error::RemoteStatus {
            status: s.as_u16(),
            url: url.to_string(),
        }),
    }
}

/// Issue a PUT request to store `body` at `url` on a volume server.
///
/// The `Content-Length` header is set explicitly to avoid chunked
/// transfer encoding and ensure predictable server behavior.
///
/// Success is defined as:
/// - `201 Created` (new object)
/// - `204 No Content` (overwritten object)
///
/// Any other status is treated as failure.
pub async fn remote_put(client: &reqwest::Client, url: &str, body: Bytes) -> Result<(), Error> {
    debug!(url, bytes = body.len(), "remote PUT");
    let len = body.len() as u64;

    let resp = client
        .put(url)
        .header(reqwest::header::CONTENT_LENGTH, len)
        .body(body)
        .send()
        .await
        .map_err(Error::HttpClient)?;

    match resp.status() {
        StatusCode::CREATED | StatusCode::NO_CONTENT => Ok(()),
        s => Err(Error::RemoteStatus {
            status: s.as_u16(),
            url: url.to_string(),
        }),
    }
}

/// Issue a GET request to retrieve the object at `url`.
///
/// Only `200 OK` is considered success. Any other status results in
/// `Error::RemoteStatus`.
///
/// On success, returns the full response body as `Bytes`.
pub async fn remote_get(client: &reqwest::Client, url: &str) -> Result<Bytes, Error> {
    debug!(url, "remote GET");
    let resp = client.get(url).send().await.map_err(Error::HttpClient)?;

    if resp.status() != StatusCode::OK {
        return Err(Error::RemoteStatus {
            status: resp.status().as_u16(),
            url: url.to_string(),
        });
    }

    resp.bytes().await.map_err(Error::HttpClient)
}

/// Issue a HEAD request to check object existence at `url`.
///
/// Returns:
/// - `Ok(true)`  if the server responds with `200 OK`.
/// - `Ok(false)` if the server responds with a non-200 status,
///   times out, or refuses the connection.
/// - `Err(_)`    for other transport-layer errors.
///
/// A timeout or connection refusal is treated as a volume being down,
/// not as a fatal coordinator error.
pub async fn remote_head(
    client: &reqwest::Client,
    url: &str,
    timeout: Duration,
) -> Result<bool, Error> {
    debug!(url, ?timeout, "remote HEAD");
    let result = client.head(url).timeout(timeout).send().await;

    match result {
        Ok(resp) => Ok(resp.status() == StatusCode::OK),
        Err(e) if e.is_timeout() => {
            warn!(url, "volume HEAD timed out; treating as down");
            Ok(false)
        }
        Err(e) if e.is_connect() => {
            warn!(url, "volume HEAD connection refused; treating as down");
            Ok(false)
        }
        Err(e) => Err(Error::HttpClient(e)),
    }
}

/// Build a `reqwest::Client` configured for volume server traffic.
///
/// Configuration choices:
/// - Redirects disabled (volume servers serve objects directly).
/// - Connection pool sized to 100 idle connections per host.
/// - Rustls TLS backend (no OpenSSL dependency).
///
/// This client is intended to be constructed once and shared.
pub fn build_volume_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(100)
        .build()
        .expect("failed to build reqwest client: TLS backend unavailable")
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn remote_head_returns_true_for_200() {
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;

        let client = build_volume_client();
        let result = remote_head(&client, &server.uri(), Duration::from_secs(5)).await;
        assert!(result.unwrap());
    }

    #[tokio::test]
    async fn remote_head_returns_false_for_404() {
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let client = build_volume_client();
        let result = remote_head(&client, &server.uri(), Duration::from_secs(5)).await;
        assert!(!result.unwrap());
    }

    #[tokio::test]
    async fn remote_delete_accepts_204() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/test"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let client = build_volume_client();
        let url = format!("{}/test", server.uri());
        remote_delete(&client, &url).await.unwrap();
    }

    #[tokio::test]
    async fn remote_delete_accepts_404() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/test"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let client = build_volume_client();
        let url = format!("{}/test", server.uri());
        remote_delete(&client, &url).await.unwrap();
    }

    #[tokio::test]
    async fn remote_put_accepts_201() {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/test"))
            .respond_with(ResponseTemplate::new(201))
            .mount(&server)
            .await;

        let client = build_volume_client();
        let url = format!("{}/test", server.uri());
        remote_put(&client, &url, Bytes::from("hello"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn remote_get_returns_body() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/test"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"hello".to_vec()))
            .mount(&server)
            .await;

        let client = build_volume_client();
        let url = format!("{}/test", server.uri());
        let body = remote_get(&client, &url).await.unwrap();
        assert_eq!(body, Bytes::from("hello"));
    }
}
