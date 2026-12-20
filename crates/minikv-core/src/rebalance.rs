//! Reconcile live records with the configured replica placement.

use std::sync::Arc;
use tokio::task::JoinSet;
use tracing::warn;

use crate::body::{Body, download};
use crate::replication::{remote_delete, remote_head};
use crate::volumes::validate_placement;
use crate::{AppState, Deleted, Error, key_to_volume};

/// Move a live object under its write lock. Preserve its checksum and media type.
///
/// When retiring replicas, publish the union first. If cleanup fails, the
/// next run can still find the old copies and retry their removal.
pub async fn rebalance_key(state: &AppState, key: &str) -> Result<(), Error> {
    let _guard = state.key_lock.try_lock(key).ok_or(Error::Busy)?;
    validate_placement(&state.volumes, state.replicas, state.subvolumes)?;
    let key = key.as_bytes();
    let mut record = state.get_record(key).await?;
    if record.deleted != Deleted::No {
        return Err(Error::NotFound);
    }
    let ideal = key_to_volume(key, &state.volumes, state.replicas, state.subvolumes);
    let path = record.path(key);
    let url = |v: &str| format!("http://{v}{path}");
    let client = &state.http_client;
    let mut reachable = Vec::new();
    for volume in &record.volumes {
        if remote_head(client, &url(volume), state.vol_timeout)
            .await
            .unwrap_or(false)
        {
            reachable.push(volume.clone());
        }
    }
    if reachable.is_empty() {
        return Err(Error::Unavailable);
    }
    if record.volumes == ideal && reachable == ideal {
        return Ok(());
    }

    let mut body = None;
    let mut valid = Vec::new();
    for volume in &reachable {
        if body.is_some() && (record.hash.is_none() || !ideal.contains(volume)) {
            continue;
        }
        let mut file = if body.is_none() {
            let tmp = match state.db.directory() {
                Some(dir) => tempfile::tempfile_in(dir)?,
                None => tempfile::tempfile()?,
            };
            Some(tokio::fs::File::from_std(tmp))
        } else {
            None
        };
        let (length, digest) = match download(client, &url(volume), file.as_mut()).await {
            Ok(info) => info,
            Err(Error::HttpClient(_) | Error::RemoteStatus { .. }) => continue,
            Err(error) => return Err(error),
        };
        if let Some(expected) = &record.hash
            && !digest.to_hex().eq_ignore_ascii_case(expected)
        {
            warn!(volume, "replica checksum mismatch");
            continue;
        }
        valid.push(volume);
        if let Some(file) = file {
            body = Some(Body::File {
                file,
                length,
                digest,
            });
        }
    }
    let body = body.ok_or(Error::Unavailable)?;
    for v in &ideal {
        if !valid.contains(&v) && (record.hash.is_some() || !reachable.contains(v)) {
            body.put(client, &url(v)).await?;
        }
    }
    let retired: Vec<_> = record
        .volumes
        .iter()
        .filter(|v| !ideal.contains(v))
        .cloned()
        .collect();
    record.volumes = ideal;
    if !retired.is_empty() {
        let mut pending = record.clone();
        pending.volumes.extend_from_slice(&retired);
        state.put_record(key, &pending).await?;
        for v in retired {
            remote_delete(client, &url(&v)).await?;
        }
    }
    state.put_record(key, &record).await
}

/// Rebalance live keys in bounded pages. Report any incomplete moves.
pub async fn rebalance_all(state: Arc<AppState>) -> Result<(), Error> {
    const PAGE: usize = 128;
    const WORKERS: usize = 4;
    let mut start = Vec::new();
    let mut failures = 0;
    let mut tasks = JoinSet::new();
    loop {
        let entries = state.scan_page(b"", &start, PAGE).await?;
        if entries.is_empty() {
            break;
        }
        for (key, value) in entries {
            start.clone_from(&key);
            start.push(0);
            let record = match crate::Record::decode(&value) {
                Ok(record) => record,
                Err(error) => {
                    warn!(%error, "skipping corrupt metadata");
                    failures += 1;
                    continue;
                }
            };
            if record.deleted != Deleted::No {
                continue;
            }
            let key = String::from_utf8(key).map_err(|_| Error::InvalidPath)?;
            let state = Arc::clone(&state);
            tasks.spawn(async move { rebalance_key(&state, &key).await });
            if tasks.len() == WORKERS
                && let Some(result) = tasks.join_next().await
                && let Err(error) = result?
            {
                warn!(%error, "could not rebalance object");
                failures += 1;
            }
        }
    }
    while let Some(result) = tasks.join_next().await {
        if let Err(error) = result? {
            warn!(%error, "could not rebalance object");
            failures += 1;
        }
    }
    if failures > 0 {
        return Err(Error::RebalanceFailed(failures));
    }
    Ok(())
}
