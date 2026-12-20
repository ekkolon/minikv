//! Dispatch only recognized method and query combinations.

use super::{
    multipart::Uploads,
    query::{Params, list},
    s3::Delete,
    status,
};
use axum::{
    Extension,
    body::Body,
    extract::{Path, RawQuery, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use minikv_core::{
    AppState, Deleted, key_to_path, key_to_volume, rebalance_key, record::valid_content_type,
    remote_head,
};
use rand::seq::SliceRandom;
use std::sync::Arc;
use uuid::Uuid;

const BAD: StatusCode = StatusCode::BAD_REQUEST;

pub(super) async fn handle(
    State(state): State<Arc<AppState>>,
    Extension(uploads): Extension<Uploads>,
    Path(key): Path<String>,
    RawQuery(query): RawQuery,
    method: Method,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, StatusCode> {
    if key.chars().any(char::is_control) || key.len() > 3000 {
        return Err(BAD);
    }
    let params = Params::parse(query.as_deref().unwrap_or_default())?;
    let id = || {
        params
            .get("uploadId")
            .and_then(|v| Uuid::parse_str(v).ok())
            .ok_or(BAD)
    };
    let body = if matches!(method, Method::PUT | Method::POST) {
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            axum::body::to_bytes(body, 2 * 1024 * 1024),
        )
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
        .map_err(|error| {
            use std::error::Error;
            if error
                .source()
                .is_some_and(|e| e.is::<http_body_util::LengthLimitError>())
            {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                BAD
            }
        })?
    } else {
        Bytes::new()
    };
    let code = match method.as_str() {
        "GET" if !params.is_empty() => return list(&state, &key, &params).await,
        "GET" | "HEAD" if params.is_empty() => return read(&state, &key).await,
        "PUT" if body.is_empty() => return Err(StatusCode::LENGTH_REQUIRED),
        "PUT" if params.is_empty() => {
            state
                .write_to_replicas(&key, body, content_type(&headers)?)
                .await
                .map_err(status)?;
            StatusCode::CREATED
        }
        "PUT" if params.len() == 2 && params.contains_key("partNumber") => {
            let number = params["partNumber"].parse().map_err(|_| BAD)?;
            uploads.put(&key, id()?, number, body).await?;
            StatusCode::OK
        }
        "POST" if params.flag("uploads") => {
            if state
                .get_record(key.as_bytes())
                .await
                .map_err(status)?
                .deleted
                == Deleted::No
            {
                return Err(StatusCode::FORBIDDEN);
            }
            return uploads.initiate(key, content_type(&headers)?).await;
        }
        "POST" if params.flag("delete") => {
            let delete =
                Delete::parse(std::str::from_utf8(&body).map_err(|_| BAD)?).map_err(|_| BAD)?;
            if !(1..=1000).contains(&delete.objects.len())
                || delete.objects.iter().any(|o| {
                    o.key.is_empty()
                        || o.key.chars().any(char::is_control)
                        || key.len() + 1 + o.key.len() > 3000
                })
            {
                return Err(BAD);
            }
            for object in delete.objects {
                state
                    .delete(&format!("{key}/{}", object.key), false)
                    .await
                    .map_err(status)?;
            }
            StatusCode::NO_CONTENT
        }
        "POST" if params.len() == 1 => return uploads.complete(&state, &key, id()?, &body).await,
        "DELETE" if params.len() == 1 => {
            uploads.abort(&key, id()?).await?;
            StatusCode::NO_CONTENT
        }
        "DELETE" | "UNLINK" if params.is_empty() => {
            state
                .delete(&key, method == "UNLINK")
                .await
                .map_err(status)?;
            StatusCode::NO_CONTENT
        }
        "REBALANCE" if params.is_empty() => {
            rebalance_key(&state, &key).await.map_err(status)?;
            StatusCode::NO_CONTENT
        }
        "POST" | "PUT" | "DELETE" | "HEAD" | "UNLINK" | "REBALANCE" => return Err(BAD),
        _ => return Err(StatusCode::METHOD_NOT_ALLOWED),
    };
    Ok(code.into_response())
}

fn content_type(headers: &HeaderMap) -> Result<Option<String>, StatusCode> {
    let Some(value) = headers.get(header::CONTENT_TYPE) else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| BAD)?;
    let media = value.split(';').next().unwrap_or_default().trim();
    if !valid_content_type(media) {
        return Err(BAD);
    }
    Ok(Some(media.to_owned()))
}

async fn read(state: &AppState, key: &str) -> Result<Response, StatusCode> {
    let mut record = state.get_record(key.as_bytes()).await.map_err(status)?;
    let mut response = Response::builder().header(header::CONTENT_LENGTH, "0");
    if record.deleted != Deleted::No {
        let host = state
            .fallback
            .as_ref()
            .filter(|_| record.deleted == Deleted::Hard && !state.accel_redirect)
            .ok_or(StatusCode::NOT_FOUND)?;
        let mut url = url::Url::parse(&format!("http://{host}/"))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if key.split('/').any(|s| matches!(s, "." | "..")) {
            return Err(BAD);
        }
        url.path_segments_mut()
            .map_err(|_| BAD)?
            .pop_if_empty()
            .extend(key.split('/'));
        return response
            .status(StatusCode::FOUND)
            .header(header::LOCATION, url.as_str())
            .body(Body::empty())
            .map_err(|_| BAD);
    }
    let ideal = key_to_volume(
        key.as_bytes(),
        &state.volumes,
        state.replicas,
        state.subvolumes,
    );
    response = response
        .header(
            "Key-Balance",
            if record.volumes == ideal {
                "balanced"
            } else {
                "unbalanced"
            },
        )
        .header("Key-Volumes", record.volumes.join(","));
    if let Some(hash) = record.hash {
        response = response.header("Content-Blake3", hash);
    }
    response = response.header(
        header::CONTENT_TYPE,
        record
            .content_type
            .as_deref()
            .unwrap_or("application/octet-stream"),
    );

    record.volumes.shuffle(&mut rand::rng());
    let path = key_to_path(key.as_bytes());
    for volume in record.volumes {
        let target = format!("{volume}{path}");
        if !remote_head(
            &state.http_client,
            &format!("http://{target}"),
            state.vol_timeout,
        )
        .await
        .unwrap_or(false)
        {
            continue;
        }
        let response = if state.accel_redirect {
            response
                .status(StatusCode::OK)
                .header("X-Accel-Redirect", format!("/accel/{target}"))
        } else {
            let (host, rest) = target
                .split_once('/')
                .ok_or(StatusCode::INTERNAL_SERVER_ERROR)?;
            let public = state.vol_rewrite.get(host).map_or(host, String::as_str);
            response
                .status(StatusCode::FOUND)
                .header(header::LOCATION, format!("http://{public}/{rest}"))
        };
        return response
            .body(Body::empty())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR);
    }
    Err(StatusCode::SERVICE_UNAVAILABLE)
}
