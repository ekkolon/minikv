//! HTTP interface for a single coordinator. Mount behind an authenticated gateway.

mod handlers;
mod multipart;
mod query;
pub mod s3;

use axum::{
    Extension, Router,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::any,
};
use minikv_core::{AppState, Error};
use std::sync::Arc;
use tokio::sync::Semaphore;

use multipart::Uploads;

/// Route nonempty UTF-8 object paths. A router and its clones share upload sessions.
///
/// Uploads persist in the metadata directory when the backend provides one.
/// `upload_budget` limits the total charge for staged parts in bytes.
pub fn build_router(state: Arc<AppState>, upload_budget: i64) -> Result<Router, Error> {
    let uploads = Uploads::open(state.db.directory(), upload_budget)?;
    let capacity = Arc::new(Semaphore::new(32));
    Ok(Router::new()
        .route("/{*key}", any(handlers::handle))
        .layer(Extension(uploads))
        .layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let capacity = capacity.clone();
                async move {
                    let Ok(permit) = capacity.try_acquire_owned() else {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    };
                    if matches!(
                        *request.method(),
                        axum::http::Method::GET | axum::http::Method::HEAD
                    ) {
                        return next.run(request).await;
                    }
                    // Keep the lock and admission slot until a mutation finishes,
                    // even if its client disconnects after sending the body.
                    tokio::spawn(async move {
                        let _permit = permit;
                        next.run(request).await
                    })
                    .await
                    .unwrap_or_else(|error| {
                        tracing::error!(%error, "mutation task failed");
                        StatusCode::INTERNAL_SERVER_ERROR.into_response()
                    })
                }
            },
        ))
        .with_state(state))
}

fn status(error: Error) -> StatusCode {
    match error {
        Error::Forbidden => StatusCode::FORBIDDEN,
        Error::NotFound => StatusCode::NOT_FOUND,
        Error::Busy => StatusCode::CONFLICT,
        Error::InvalidPath => StatusCode::BAD_REQUEST,
        Error::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        Error::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        other => {
            tracing::error!(error = %other, "object operation failed");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

fn xml(code: StatusCode, body: impl Into<String>) -> Response {
    (
        code,
        [(axum::http::header::CONTENT_TYPE, "application/xml")],
        body.into(),
    )
        .into_response()
}
