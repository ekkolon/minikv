//! HTTP request handlers.
//!
//! This module exposes the single entry point for all object routes
//! (`/*key`) and dispatches based on HTTP method and query parameters.
//!
//! The handler coordinates:
//! - per-key locking for mutating operations,
//! - metadata reads/writes via `AppState`,
//! - replica selection and rebalance,
//! - redirect construction (302 or X-Accel-Redirect),
//! - multipart upload lifecycle,
//! - soft and hard deletion.
//!
//! ## Method semantics
//!
//! GET / HEAD  
//!     Look up metadata, probe volumes, and redirect to a reachable
//!     replica. Returns 404 if the key is soft-deleted, hard-deleted,
//!     or unreachable on all volumes (unless a fallback is configured).
//!
//! PUT  
//!     Writes a new object to the ideal replica set. Overwrites are
//!     rejected. Also handles multipart part uploads.
//!
//! POST ?uploads  
//!     Initiates a multipart upload and returns an upload ID.
//!
//! POST ?uploadId=X  
//!     Completes a multipart upload by concatenating parts and writing
//!     the final object to replicas.
//!
//! POST ?delete  
//!     Batch delete under a prefix.
//!
//! DELETE  
//!     Hard delete. If `protect=true`, requires a prior UNLINK.
//!
//! UNLINK  
//!     Soft delete. Metadata remains but the key is treated as absent.
//!
//! REBALANCE  
//!     Moves the object to its ideal replica set if needed.
//!
//! GET ?list / ?unlinked  
//!     Query endpoints for active and soft-deleted keys.
//!
//! ## Concurrency model
//!
//! Mutating operations acquire a per-key lock using `KeyLock`.
//! Multipart part uploads are locked per `(key, partNumber)`.
//!
//! ## Redirect modes
//!
//! - In 302 mode, clients are redirected directly to a volume server.
//! - In X-Accel-Redirect mode, nginx performs an internal redirect and
//!   serves the object while preserving coordinator-provided headers.

use crate::http::query::handle_query;
use crate::http::s3::{CompleteMultipartUpload, Delete};

use axum::body::Body;
use axum::extract::{Path, RawQuery, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use minikv_core::hashing::key_to_path;
use minikv_core::rebalance::rebalance_key;
use minikv_core::record::Deleted;
use minikv_core::replication::remote_head;
use minikv_core::state::AppState;
use minikv_core::volumes::key_to_volume;
use rand::seq::SliceRandom;
use std::sync::Arc;
use tracing::{debug, info, instrument, warn};
use uuid::Uuid;

/// Top-level axum handler for all routes (`/*key`).
///
/// Non-standard methods (UNLINK, REBALANCE) are routed via `axum::routing::any`
/// and dispatched here by inspecting `req.method()`.
#[instrument(skip(state, headers, body), fields(method = %method, key = %key))]
pub async fn handle(
    method: Method,
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let key_bytes = key.as_bytes();
    let raw_query = raw_query.unwrap_or_default();

    info!(method = %method, key, "request");

    // GET with a non-empty query string → list/query handler.
    if method == Method::GET && !raw_query.is_empty() {
        return handle_query(state, key_bytes, &raw_query).await;
    }

    // Build the per-operation lock key.  For multipart part uploads
    // (PUT ?partNumber=N) we lock key+partNumber so concurrent part
    // uploads don't collide.
    let lock_key = if method == Method::PUT || method == Method::POST {
        let part_number = extract_query_param(&raw_query, "partNumber");
        if let Some(pn) = part_number {
            format!("{key}?partNumber={pn}")
        } else {
            key.clone()
        }
    } else {
        key.clone()
    };

    // Acquire per-key write lock for mutating methods.
    let needs_lock = method == Method::PUT
        || method == Method::POST
        || method == Method::DELETE
        || method.as_str() == "UNLINK"
        || method.as_str() == "REBALANCE";

    let _guard = if needs_lock {
        match state.key_lock.try_lock(&lock_key) {
            Some(g) => Some(g),
            None => {
                debug!(key, "key locked by concurrent operation");
                return StatusCode::CONFLICT.into_response();
            }
        }
    } else {
        None
    };

    match method.as_str() {
        "GET" | "HEAD" => handle_get_head(&state, key_bytes, &method).await,
        "PUT" => handle_put(&state, key_bytes, &raw_query, headers, body).await,
        "POST" => handle_post(&state, key_bytes, &raw_query, headers, body).await,
        "DELETE" => {
            let status = state.delete(key_bytes, false).await;
            StatusCode::from_u16(status)
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
                .into_response()
        }
        "UNLINK" => {
            let status = state.delete(key_bytes, true).await;
            StatusCode::from_u16(status)
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
                .into_response()
        }
        "REBALANCE" => handle_rebalance(&state, key_bytes).await,
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

/// Handle GET and HEAD. Return 302 redirect to the object on a volume server.
async fn handle_get_head(state: &AppState, key: &[u8], _method: &Method) -> Response {
    let rec = state.get_record(key).await;
    let kp = key_to_path(key);

    // Build response with optional hash header.
    let mut resp_builder = Response::builder();
    if let Some(ref hash) = rec.hash {
        resp_builder = resp_builder.header("Content-Blake3", hash);
    }

    let remote: String;

    if rec.deleted == Deleted::Soft || rec.deleted == Deleted::Hard {
        // Key doesn't exist; check fallback.
        if let Some(ref fb) = state.fallback {
            remote = format!("http://{fb}{}", String::from_utf8_lossy(key));
        } else {
            return (
                StatusCode::NOT_FOUND,
                [(axum::http::header::CONTENT_LENGTH, "0")],
            )
                .into_response();
        }
    } else {
        // Key exists. Check which volumes report it as present.
        let kvolumes = key_to_volume(key, &state.volumes, state.replicas, state.subvolumes);
        let balance = if minikv_core::volumes::needs_rebalance(&rec.volumes, &kvolumes) {
            "unbalanced"
        } else {
            "balanced"
        };

        resp_builder = resp_builder
            .header("Key-Balance", balance)
            .header("Key-Volumes", rec.volumes.join(","));

        // Probe volumes in random order; use the first responsive one.
        let mut shuffled = rec.volumes.clone();
        shuffled.shuffle(&mut rand::thread_rng());

        let mut found_remote: Option<String> = None;
        for vol in &shuffled {
            let candidate = format!("http://{vol}{kp}");
            match remote_head(&state.http_client, &candidate, state.vol_timeout).await {
                Ok(true) => {
                    found_remote = Some(candidate);
                    break;
                }
                Ok(false) => {}
                Err(e) => warn!(?e, vol, "HEAD probe error"),
            }
        }

        match found_remote {
            Some(r) => remote = r,
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    [(axum::http::header::CONTENT_LENGTH, "0")],
                )
                    .into_response();
            }
        }
    }

    // ------------------------------------------------------------------
    // Content-Type header strategy for X-Accel-Redirect mode:
    //
    // When nginx processes X-Accel-Redirect it makes an internal subrequest
    // to /accel/... and the client response comes from THAT subrequest (the
    // volume server), NOT from this coordinator response. Headers set here
    // are discarded by nginx unless we use the variable persistence trick:
    //
    //   1. We set X-Content-Type on the coordinator response.
    //   2. nginx captures it as $upstream_http_x_content_type. This variable
    //      persists across the internal redirect (same ngx_http_request_t).
    //   3. The internal /accel/ location uses:
    //        proxy_hide_header Content-Type;
    //        add_header Content-Type $upstream_http_x_content_type always;
    //      overriding the volume server's application/octet-stream with the
    //      coordinator's stored MIME type.
    //
    // In plain 302 mode, Content-Type on the coordinator response is
    // irrelevant (client follows the redirect to nginx directly), but
    // we emit it anyway for HEAD requests that inspect coordinator headers.
    // ------------------------------------------------------------------
    if let Some(ref ct) = rec.content_type {
        resp_builder = resp_builder
            .header(axum::http::header::CONTENT_TYPE, ct.as_str())
            // X-Content-Type persists as $upstream_http_x_content_type
            // across nginx's internal redirect. See nginx-frontend.conf.
            .header("X-Content-Type", ct.as_str());
    }

    let public_remote = rewrite_location(&remote, &state.vol_rewrite);

    if state.accel_redirect {
        let accel_path = build_accel_path(&remote);
        resp_builder
            .status(StatusCode::OK)
            .header("X-Accel-Redirect", accel_path)
            .header(axum::http::header::CONTENT_LENGTH, "0")
            .body(Body::empty())
            .unwrap()
            .into_response()
    } else {
        resp_builder
            .status(StatusCode::FOUND)
            .header(axum::http::header::LOCATION, &public_remote)
            .header(axum::http::header::CONTENT_LENGTH, "0")
            .body(Body::empty())
            .unwrap()
            .into_response()
    }
}

/// Handle PUT. Write a new object or a multipart part.
async fn handle_put(
    state: &AppState,
    key: &[u8],
    raw_query: &str,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if body.is_empty() {
        return StatusCode::LENGTH_REQUIRED.into_response(); // 411
    }

    let rec = state.get_record(key).await;
    if rec.deleted == Deleted::No {
        return StatusCode::FORBIDDEN.into_response(); // 403, no overwrites with PUT
    }

    // Multipart part upload?
    if let (Some(pn_str), Some(upload_id)) = (
        extract_query_param(raw_query, "partNumber"),
        extract_query_param(raw_query, "uploadId"),
    ) {
        if !state.upload_ids.contains_key(&upload_id) {
            return StatusCode::FORBIDDEN.into_response();
        }

        let part_num: u32 = match pn_str.parse() {
            Ok(n) => n,
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        };

        return handle_put_part(upload_id, part_num, body).await;
    }

    // Extract and store Content-Type from the PUT request headers.
    // Stripped of parameters: "image/jpeg; charset=utf-8" -> "image/jpeg".
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.split(';').next().unwrap_or(ct).trim().to_string());

    // Normal PUT.
    let status = state.write_to_replicas(key, body, content_type).await;
    StatusCode::from_u16(status)
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
        .into_response()
}

/// Write a multipart part to a temp file.
async fn handle_put_part(upload_id: String, part_num: u32, body: Bytes) -> Response {
    let path = std::env::temp_dir().join(format!("{upload_id}-{part_num}"));
    match tokio::fs::write(&path, &body).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(e) => {
            warn!(?e, ?path, "failed to write part file");
            StatusCode::FORBIDDEN.into_response()
        }
    }
}

/// Handle POST. Multipart initiation/completion or batch delete.
async fn handle_post(
    state: &AppState,
    key: &[u8],
    raw_query: &str,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let rec = state.get_record(key).await;
    if rec.deleted == Deleted::No {
        return StatusCode::FORBIDDEN.into_response();
    }

    // ?uploads => initiate multipart upload.
    if raw_query == "uploads" {
        let upload_id = Uuid::new_v4().to_string();
        state.upload_ids.insert(upload_id.clone(), ());
        let xml = format!(
            "<InitiateMultipartUploadResult><UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>"
        );
        return (StatusCode::OK, xml).into_response();
    }

    // ?delete => batch delete.
    if raw_query == "delete" {
        return handle_batch_delete(state, key, body).await;
    }

    // ?uploadId=X => complete multipart upload.
    if let Some(upload_id) = extract_query_param(raw_query, "uploadId") {
        return handle_complete_multipart(state, key, upload_id, headers, body).await;
    }

    StatusCode::BAD_REQUEST.into_response()
}

/// POST ?delete => batch-delete multiple keys.
async fn handle_batch_delete(state: &AppState, prefix: &[u8], body: Bytes) -> Response {
    let xml = match std::str::from_utf8(&body) {
        Ok(s) => s,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };

    let del = match Delete::parse(xml) {
        Ok(d) => d,
        Err(e) => {
            warn!(?e, "batch delete XML parse error");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };

    let prefix_str = String::from_utf8_lossy(prefix);
    for subkey in del.keys() {
        let full_key = format!("{prefix_str}/{subkey}");
        let status = state.delete(full_key.as_bytes(), false).await;
        if status != 204 {
            return StatusCode::from_u16(status)
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
                .into_response();
        }
    }

    StatusCode::NO_CONTENT.into_response()
}

/// POST ?uploadId=X => complete a multipart upload.
async fn handle_complete_multipart(
    state: &AppState,
    key: &[u8],
    upload_id: String,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !state.upload_ids.contains_key(&upload_id) {
        return StatusCode::FORBIDDEN.into_response();
    }
    state.upload_ids.remove(&upload_id);

    let xml = match std::str::from_utf8(&body) {
        Ok(s) => s,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };

    let cmu = match CompleteMultipartUpload::parse(xml) {
        Ok(c) => c,
        Err(e) => {
            warn!(?e, "complete multipart XML parse error");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };

    // Read and concatenate part files.
    let mut combined: Vec<u8> = Vec::new();
    let tmp = std::env::temp_dir();

    for part_num in cmu.part_numbers() {
        let path = tmp.join(format!("{upload_id}-{part_num}"));
        match tokio::fs::read(&path).await {
            Ok(data) => {
                combined.extend_from_slice(&data);
                // Clean up temp file immediately after reading.
                let _ = tokio::fs::remove_file(&path).await;
            }
            Err(e) => {
                warn!(?e, ?path, "multipart: missing part file");
                return StatusCode::FORBIDDEN.into_response();
            }
        }
    }

    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        // Strip parameters (e.g. "text/html; charset=utf-8" -> "text/html")
        // so we store a clean canonical MIME type.
        .map(|ct| ct.split(';').next().unwrap_or(ct).trim().to_string());

    let status = state
        .write_to_replicas(key, Bytes::from(combined), content_type)
        .await;
    let xml_resp = "<CompleteMultipartUploadResult></CompleteMultipartUploadResult>";
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        xml_resp,
    )
        .into_response()
}

/// Handle REBALANCE => move a key to its ideal volumes.
async fn handle_rebalance(state: &AppState, key: &[u8]) -> Response {
    let rec = state.get_record(key).await;
    if rec.deleted != Deleted::No {
        return StatusCode::NOT_FOUND.into_response();
    }

    let kvolumes = key_to_volume(key, &state.volumes, state.replicas, state.subvolumes);

    match rebalance_key(state, key, &rec.volumes, &kvolumes).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(), // 204
        Ok(false) => StatusCode::BAD_REQUEST.into_response(), // 400
        Err(e) => {
            warn!(?e, "REBALANCE error");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// Build the X-Accel-Redirect internal path from a full volume URL.
///
/// `http://volume1:8080/sv09/a2/38/abc=` → `/accel/volume1:8080/sv09/a2/38/abc=`
fn build_accel_path(url: &str) -> String {
    match url.strip_prefix("http://") {
        Some(rest) => format!("/accel/{rest}"),
        None => format!("/accel/{url}"),
    }
}

/// Rewrite an internal volume URL to its public-facing equivalent.
///
/// Used in 302 redirect mode. In X-Accel-Redirect mode this is a no-op
/// since the client never sees the volume URL.
fn rewrite_location(url: &str, vol_rewrite: &std::collections::HashMap<String, String>) -> String {
    if vol_rewrite.is_empty() {
        return url.to_string();
    }
    let without_scheme = match url.strip_prefix("http://") {
        Some(s) => s,
        None => return url.to_string(),
    };
    match without_scheme.split_once('/') {
        Some((host_port, path)) => {
            let public = vol_rewrite
                .get(host_port)
                .map(|s| s.as_str())
                .unwrap_or(host_port);
            format!("http://{public}/{path}")
        }
        None => {
            let public = vol_rewrite
                .get(without_scheme)
                .map(|s| s.as_str())
                .unwrap_or(without_scheme);
            format!("http://{public}")
        }
    }
}

/// Extract a named parameter from a raw query string.
fn extract_query_param(raw: &str, name: &str) -> Option<String> {
    for part in raw.split('&') {
        if let Some((k, v)) = part.split_once('=')
            && k == name
        {
            return Some(v.to_string());
        }
    }
    None
}
