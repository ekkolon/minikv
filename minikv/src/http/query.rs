/// Query parameter parsing and list/unlinked operations.
///
/// Handles GET requests with a query string, which are routing differently
/// from plain GET (redirect) requests.
///
/// Supported operations:
/// - `?list[&start=X][&limit=N]`       list active keys under prefix
/// - `?unlinked[&start=X][&limit=N]`   list soft-deleted keys
/// - `?list-type=2&prefix=X`           S3-style listing
use std::sync::Arc;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use tracing::debug;

use minikv_core::record::Deleted;
use minikv_core::state::AppState;

/// JSON response for list operations.
#[derive(Debug, Serialize)]
pub struct ListResponse {
    pub next: String,
    pub keys: Vec<String>,
}

/// Query parameters common to list and unlinked operations.
#[allow(unused)]
#[derive(Debug, Deserialize)]
pub struct ListParams {
    pub start: Option<String>,
    pub limit: Option<usize>,
}

/// Maximum number of keys returned in a single list response before a
/// 413 (Payload Too Large) is returned.  Matches Go's hard limit of 1,000,000.
const MAX_KEYS: usize = 1_000_000;

/// Handle a GET request that has a non-empty query string.
///
/// Dispatches to:
/// - S3-style listing (`?list-type=2`)
/// - Our own `?list` / `?unlinked` operations
pub async fn handle_query(state: Arc<AppState>, key_prefix: &[u8], raw_query: &str) -> Response {
    // S3-style listing: ?list-type=2&prefix=...
    if raw_query.contains("list-type=2") {
        return handle_s3_list(state, key_prefix, raw_query).await;
    }

    // Extract operation from the first query component (before any &).
    let operation = raw_query.split('&').next().unwrap_or("");

    match operation {
        "list" | "unlinked" => handle_list(state, key_prefix, raw_query, operation).await,
        _ => StatusCode::FORBIDDEN.into_response(),
    }
}

/// Handle `?list` and `?unlinked` queries.
async fn handle_list(
    state: Arc<AppState>,
    key_prefix: &[u8],
    raw_query: &str,
    operation: &str,
) -> Response {
    // Parse optional start and limit from query string.
    let start = extract_param(raw_query, "start");
    let limit = extract_param(raw_query, "limit").and_then(|s| s.parse::<usize>().ok());

    debug!(operation, ?start, ?limit, "list query");

    // Collect matching keys from the DB.
    let entries = match state.db.scan_prefix(key_prefix) {
        Ok(e) => e,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };

    let mut keys: Vec<String> = Vec::new();
    let mut next = String::new();

    for (raw_key, raw_val) in &entries {
        // Apply start cursor.
        if let Some(ref s) = start
            && raw_key.as_slice() < s.as_bytes()
        {
            continue;
        }

        // Decode and filter by deletion state.
        let rec = match minikv_core::record::Record::decode(raw_val) {
            Ok(r) => r,
            Err(_) => continue,
        };

        let include = match operation {
            "list" => rec.deleted == Deleted::No,
            "unlinked" => rec.deleted == Deleted::Soft,
            _ => false,
        };

        if !include {
            continue;
        }

        // Hard limit guard.
        if keys.len() >= MAX_KEYS {
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }

        // Soft limit: if reached, set `next` cursor and stop.
        if let Some(lim) = limit
            && keys.len() == lim
        {
            next = String::from_utf8_lossy(raw_key).into_owned();
            break;
        }

        keys.push(String::from_utf8_lossy(raw_key).into_owned());
    }

    let body = match serde_json::to_vec(&ListResponse { next, keys }) {
        Ok(b) => b,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };

    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// Handle `?list-type=2` S3-style listing.
async fn handle_s3_list(state: Arc<AppState>, key_prefix: &[u8], raw_query: &str) -> Response {
    // Append the S3 `prefix` parameter to our key prefix.
    let s3_prefix = extract_param(raw_query, "prefix").unwrap_or_default();
    let full_prefix = format!("{}{}", String::from_utf8_lossy(key_prefix), s3_prefix);

    let entries = match state.db.scan_prefix(full_prefix.as_bytes()) {
        Ok(e) => e,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };

    let mut xml = String::from("<ListBucketResult>");
    let prefix_len = full_prefix.len();

    for (raw_key, raw_val) in &entries {
        let rec = match minikv_core::record::Record::decode(raw_val) {
            Ok(r) => r,
            Err(_) => continue,
        };
        if rec.deleted != Deleted::No {
            continue;
        }
        let key_str = String::from_utf8_lossy(raw_key);
        let suffix = &key_str[prefix_len..];
        xml.push_str("<Contents><Key>");
        xml.push_str(suffix);
        xml.push_str("</Key></Contents>");
    }

    xml.push_str("</ListBucketResult>");

    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/xml")],
        xml,
    )
        .into_response()
}

/// Extract a named query parameter from a raw query string.
fn extract_param(raw_query: &str, name: &str) -> Option<String> {
    for part in raw_query.split('&') {
        if let Some((k, v)) = part.split_once('=')
            && k == name
        {
            return Some(v.to_string());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_param_simple() {
        assert_eq!(
            extract_param("list&start=foo&limit=10", "start"),
            Some("foo".to_string())
        );
    }

    #[test]
    fn extract_param_missing() {
        assert_eq!(extract_param("list", "start"), None);
    }

    #[test]
    fn extract_param_limit() {
        assert_eq!(
            extract_param("list&limit=50", "limit"),
            Some("50".to_string())
        );
    }
}
