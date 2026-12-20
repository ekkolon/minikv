//! Offline recovery of key placement from nginx JSON directory listings.
//!
//! Filenames contain standard Base64, so a slash can introduce another
//! directory below the two hash directories. Validate the entire path
//! before adding a replica.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use std::sync::Arc;

use crate::volumes::{is_shard, validate_placement};
use crate::{AppState, Deleted, Error, key_to_path, key_to_volume, remote_get};

/// A file or directory in an nginx autoindex response.
#[derive(Debug, Deserialize)]
pub struct AutoindexEntry {
    pub name: String,
    #[serde(rename = "type")]
    pub entry_type: String,
    pub mtime: String,
}

async fn listing(state: &AppState, url: String) -> Result<Vec<AutoindexEntry>, Error> {
    let body = remote_get(&state.http_client, &url).await?;
    serde_json::from_slice(&body).map_err(|source| Error::AutoindexParse { url, source })
}

async fn recover(state: &AppState, volume: &str, path: &str) -> Result<(), Error> {
    let encoded = path.get(7..).ok_or(Error::InvalidPath)?;
    let bytes = STANDARD.decode(encoded).map_err(|_| Error::InvalidPath)?;
    if bytes.is_empty() || key_to_path(&bytes) != path {
        return Err(Error::InvalidPath);
    }
    let key = std::str::from_utf8(&bytes).map_err(|_| Error::InvalidPath)?;
    let _guard = state.key_lock.try_lock(key).ok_or(Error::Busy)?;
    let mut record = state.get_record(&bytes).await?;
    if record.deleted == Deleted::Soft || record.volumes.iter().any(|v| v == volume) {
        return Ok(());
    }
    record.deleted = Deleted::No;
    record.volumes.push(volume.to_owned());
    let ideal = key_to_volume(&bytes, &state.volumes, state.replicas, state.subvolumes);
    record.volumes.sort_by_key(|v| {
        ideal
            .iter()
            .position(|target| target == v)
            .unwrap_or(usize::MAX)
    });
    state.put_record(&bytes, &record).await
}

async fn scan_volume(state: &AppState, host: &str) -> Result<(), Error> {
    let mut pending = vec![(host.to_owned(), String::from("/"), 0)];
    while let Some((volume, dir, depth)) = pending.pop() {
        let entries = listing(state, format!("http://{volume}{dir}")).await?;
        for entry in entries {
            let name = entry.name;
            let directory = entry.entry_type == "directory";
            if depth == 0 && volume == host && directory && is_shard(&name) {
                pending.push((format!("{host}/{name}"), String::from("/"), 0));
                continue;
            }
            if depth < 2 {
                if directory && name.len() == 2 && name.bytes().all(|c| c.is_ascii_hexdigit()) {
                    pending.push((volume.clone(), format!("{dir}{name}/"), depth + 1));
                }
                continue;
            }
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+=".contains(&b))
                || dir.len() + name.len() > 4096
            {
                return Err(Error::InvalidPath);
            }
            if directory {
                pending.push((volume.clone(), format!("{dir}{name}/"), depth + 1));
            } else if entry.entry_type == "file" {
                recover(state, &volume, &format!("{dir}{name}")).await?;
            }
        }
    }
    Ok(())
}

/// Recover into an empty, offline database. Discard partial output on error.
///
/// Checksums, media types and deletion state are absent from volume listings.
/// Inspect the recovered keys before serving them.
pub async fn rebuild_all(state: Arc<AppState>) -> Result<(), Error> {
    validate_placement(&state.volumes, state.replicas, state.subvolumes)?;
    if !state.scan_page(b"", b"", 1).await?.is_empty() {
        return Err(Error::NonEmptyDatabase);
    }
    for host in &state.volumes {
        scan_volume(&state, host).await?;
    }
    Ok(())
}
