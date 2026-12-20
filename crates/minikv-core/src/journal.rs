//! Immutable, checksummed metadata events replicated alongside object bodies.
//!
//! A revision is reserved durably before any network request. Files are never
//! overwritten, so a delayed request cannot replace a subsequent tombstone.

use crate::{AppState, Error, Record, remote_put};
use serde::{Deserialize, Serialize};

pub(crate) const ROOT: &str = "/minikv-v1";
pub(crate) const MAX_EVENT: usize = 256 * 1024;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Event {
    pub key: String,
    pub revision: i64,
    /// None is a permanent deletion marker.
    pub value: Option<String>,
    pub hosts: Vec<String>,
}

pub(crate) fn hosts(volumes: &[String]) -> Vec<String> {
    let mut hosts: Vec<_> = volumes
        .iter()
        .map(|v| v.split_once('/').map_or(v.as_str(), |(h, _)| h).to_owned())
        .collect();
    hosts.sort_unstable();
    hosts.dedup();
    hosts
}

pub(crate) fn path(bytes: &[u8]) -> String {
    let digest = blake3::hash(bytes).to_hex();
    format!("{ROOT}/{}/{}/{}.json", &digest[..2], &digest[2..4], digest)
}

pub(crate) async fn publish(
    state: &AppState,
    key: &[u8],
    record: Option<&Record>,
    volumes: &[String],
) -> Result<(), Error> {
    let Some(revision) = state.storage(|db| db.reserve_revision()).await? else {
        return Ok(());
    };
    let event = Event {
        key: std::str::from_utf8(key)
            .map_err(|_| Error::InvalidPath)?
            .to_owned(),
        revision,
        value: record
            .map(Record::encode)
            .transpose()?
            .map(String::from_utf8)
            .transpose()
            .map_err(|_| Error::InvalidPath)?,
        hosts: hosts(volumes),
    };
    let bytes = bytes::Bytes::from(serde_json::to_vec(&event)?);
    if bytes.len() > MAX_EVENT {
        return Err(Error::TooLarge);
    }
    let path = path(&bytes);
    for host in event.hosts {
        remote_put(
            &state.http_client,
            &format!("http://{host}{path}"),
            bytes.clone(),
        )
        .await?;
    }
    Ok(())
}
