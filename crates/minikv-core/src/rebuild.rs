//! Offline recovery of key placement from nginx JSON directory listings.
//!
//! Normal recovery uses only versioned events. Legacy filename salvage is
//! a separate operation because old bodies contain no visibility metadata.

mod inventory;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use std::sync::Arc;

use crate::Record;
use crate::journal::{self, Event};
use crate::volumes::{is_shard, validate_placement};
use crate::{AppState, Deleted, Error, key_to_path, key_to_volume, remote_get};
use rusqlite::{Connection, params};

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
    if bytes.is_empty() || bytes.len() > 3000 || key_to_path(&bytes) != path {
        return Err(Error::InvalidPath);
    }
    let key = std::str::from_utf8(&bytes).map_err(|_| Error::InvalidPath)?;
    if key.chars().any(char::is_control) {
        return Err(Error::InvalidPath);
    }
    let _guard = state.key_lock.try_lock(key).ok_or(Error::Busy)?;
    let mut record = state.get_record(&bytes).await?;
    if record.volumes.iter().any(|v| v == volume) {
        return Ok(());
    }
    record.deleted = Deleted::Soft;
    record.volumes.push(volume.to_owned());
    let ideal = key_to_volume(&bytes, &state.volumes, state.replicas, state.subvolumes);
    record.volumes.sort_by_key(|v| {
        ideal
            .iter()
            .position(|target| target == v)
            .unwrap_or(usize::MAX)
    });
    state.db.put(&bytes, &record.encode()?)
}

async fn scan_legacy_volume(state: &AppState, host: &str) -> Result<(), Error> {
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

/// Verify surviving legacy bodies and keep every key hidden.
pub async fn salvage_legacy(state: Arc<AppState>) -> Result<(), Error> {
    salvage_with_inventory(state, None).await
}

/// Recover into an empty directory. Only a trusted inventory may restore visibility.
///
/// Each JSON line names a key and state (`live`, `unlinked` or `deleted`).
/// Verify all surviving copies and any supplied BLAKE3 digest before publication.
pub async fn salvage_with_inventory(
    state: Arc<AppState>,
    inventory: Option<&std::path::Path>,
) -> Result<(), Error> {
    validate_placement(&state.volumes, state.replicas, state.subvolumes)?;
    require_unjournaled(&state).await?;
    state.db.begin_restore()?;
    for host in &state.volumes {
        scan_legacy_volume(&state, host).await?;
    }
    let entries = inventory
        .map(|path| inventory::Inventory::apply(&state, path))
        .transpose()?;
    verify_import(&state, true).await?;
    if let Some(entries) = entries {
        entries.publish_deletions(&state).await?;
    }
    publish_import(&state).await?;
    state.db.finish_restore(0)
}

/// Prevent a new coordinator from treating existing bodies as an empty cluster.
pub async fn require_empty_volumes(state: &AppState) -> Result<(), Error> {
    for host in &state.volumes {
        let entries = listing(state, format!("http://{host}/")).await?;
        if entries.iter().any(|entry| entry.name != ".staging") {
            return Err(Error::Integrity(
                "new metadata requires empty volumes, run rebuild or migrate-leveldb",
            ));
        }
    }
    Ok(())
}

/// Refuse to mix a new revision counter with an existing journal.
pub async fn require_unjournaled(state: &AppState) -> Result<(), Error> {
    for host in &state.volumes {
        let root = listing(state, format!("http://{host}/")).await?;
        if root.iter().any(|entry| {
            matches!(
                entry.name.as_str(),
                "minikv-v1" | "objects" | "minikv-uploads"
            )
        }) {
            return Err(Error::Integrity(
                "volume already contains a recovery journal, use rebuild",
            ));
        }
    }
    Ok(())
}

/// Export legacy metadata on the volumes before enabling writes.
pub async fn checkpoint(state: &AppState) -> Result<(), Error> {
    verify_import(state, false).await?;
    publish_import(state).await
}

// A bad final row must not leave the first rows in the recovery journal.
// Hidden LevelDB entries may refer to a write that never reached all replicas.
async fn verify_import(state: &AppState, include_hidden: bool) -> Result<(), Error> {
    let mut start = Vec::new();
    loop {
        let page = state.scan_page(b"", &start, 128).await?;
        if page.is_empty() {
            return Ok(());
        }
        for (key, value) in page {
            let mut record = Record::decode(&value)?;
            validate_hosts(state, &record)?;
            if include_hidden || record.deleted == Deleted::No {
                let digest = verify_replicas(state, &key, &record).await?;
                if record.hash.is_none() {
                    record.hash = Some(digest.to_hex().to_string());
                    state.db.put(&key, &record.encode()?)?;
                }
            }
            start = key;
            start.push(0);
        }
    }
}

async fn publish_import(state: &AppState) -> Result<(), Error> {
    let mut start = Vec::new();
    loop {
        let page = state.scan_page(b"", &start, 128).await?;
        if page.is_empty() {
            return Ok(());
        }
        for (key, value) in page {
            let record = Record::decode(&value)?;
            journal::publish(state, &key, Some(&record), &record.volumes).await?;
            start = key;
            start.push(0);
        }
    }
}

fn validate_hosts(state: &AppState, record: &Record) -> Result<(), Error> {
    if journal::hosts(&record.volumes)
        .iter()
        .any(|v| !state.volumes.contains(v))
    {
        return Err(Error::Integrity("recovery requires every recorded volume"));
    }
    Ok(())
}

// A legacy record can lack a digest. Refuse to pick a winner when the
// surviving copies disagree, even if checksums were disabled at write time.
async fn verify_replicas(
    state: &AppState,
    key: &[u8],
    record: &Record,
) -> Result<blake3::Hash, Error> {
    let path = record.path(key);
    let mut first = None;
    for volume in &record.volumes {
        let url = format!("http://{volume}{path}");
        let (_, actual) = crate::body::download(&state.http_client, &url, None).await?;
        if record
            .hash
            .as_ref()
            .is_some_and(|h| !actual.to_hex().eq_ignore_ascii_case(h))
            || first.is_some_and(|digest| digest != actual)
        {
            return Err(Error::Integrity("recovered object checksum mismatch"));
        }
        first = Some(actual);
    }
    first.ok_or(Error::Integrity("no replicas for recovered object"))
}

async fn read_event(state: &AppState, url: &str, path: &str) -> Result<Event, Error> {
    let mut response = state
        .http_client
        .get(url)
        .send()
        .await?
        .error_for_status()?;
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > journal::MAX_EVENT - data.len() {
            return Err(Error::TooLarge);
        }
        data.extend_from_slice(&chunk);
    }
    if journal::path(&data) != path {
        return Err(Error::Integrity("recovery record checksum mismatch"));
    }
    let event: Event = serde_json::from_slice(&data)?;
    if event.revision < 1
        || event.key.is_empty()
        || event.key.chars().any(char::is_control)
        || event.hosts.is_empty()
        || event.hosts.windows(2).any(|p| p[0] >= p[1])
    {
        return Err(Error::Integrity("invalid recovery record"));
    }
    if let Some(value) = &event.value {
        let record = Record::decode(value.as_bytes())?;
        if journal::hosts(&record.volumes) != event.hosts {
            return Err(Error::Integrity("inconsistent recovery locations"));
        }
    }
    Ok(event)
}

async fn collect(state: &AppState, host: &str, index: &Connection) -> Result<(), Error> {
    let root = listing(state, format!("http://{host}/")).await?;
    if !root
        .iter()
        .any(|e| e.entry_type == "directory" && e.name == "minikv-v1")
    {
        return Ok(());
    }
    let mut dirs = vec![(journal::ROOT.to_owned(), 0)];
    while let Some((dir, depth)) = dirs.pop() {
        let entries = listing(state, format!("http://{host}{dir}/")).await?;
        for entry in entries {
            let name = &entry.name;
            if depth < 2
                && entry.entry_type == "directory"
                && name.len() == 2
                && name.bytes().all(|b| b.is_ascii_hexdigit())
            {
                dirs.push((format!("{dir}/{name}"), depth + 1));
                continue;
            }
            if depth != 2
                || entry.entry_type != "file"
                || !name
                    .strip_suffix(".json")
                    .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return Err(Error::InvalidPath);
            }
            let path = format!("{dir}/{name}");
            let event = read_event(state, &format!("http://{host}{path}"), &path).await?;
            if !event.hosts.iter().any(|v| v == host) {
                return Err(Error::Integrity("unexpected journal host"));
            }
            // Never let traversal order break ties or count the same replica twice.
            index.execute(
                "INSERT INTO copies VALUES(?1,?2,?3,?4,?5,?6)",
                params![
                    event.key,
                    event.revision,
                    host,
                    name,
                    event.value,
                    event.hosts.len() as i64
                ],
            )?;
        }
    }
    Ok(())
}

/// Rebuild from immutable journal entries, never by inferring visibility from files.
///
/// Require all configured hosts, reject conflicting revisions, and verify every
/// live replica. Aborted restores leave a persistent marker in the destination.
pub async fn rebuild_all(state: Arc<AppState>) -> Result<(), Error> {
    validate_placement(&state.volumes, state.replicas, state.subvolumes)?;
    state.db.begin_restore()?;
    // SQLite temporary database keeps a large history off the Rust heap.
    let index = Connection::open("")?;
    index.execute_batch(
        "CREATE TABLE copies(
        key TEXT NOT NULL, revision INTEGER NOT NULL, host TEXT NOT NULL, digest TEXT NOT NULL,
        value TEXT, expected INTEGER NOT NULL, PRIMARY KEY(key,revision,host)) WITHOUT ROWID;
        BEGIN;",
    )?;
    for host in &state.volumes {
        collect(&state, host, &index).await?;
    }
    index.execute_batch("COMMIT;")?;
    let highest: Option<i64> =
        index.query_row("SELECT max(revision) FROM copies", [], |r| r.get(0))?;
    let highest = highest.ok_or(Error::Integrity("no recovery journal found"))?;
    let conflicts: bool = index.query_row(
        "SELECT EXISTS(SELECT 1 FROM copies GROUP BY revision HAVING min(digest)<>max(digest))",
        [],
        |r| r.get(0),
    )?;
    if conflicts {
        return Err(Error::Integrity("conflicting recovery revisions"));
    }

    let mut latest = index.prepare(
        "SELECT c.key,c.value,count(*),c.expected FROM copies c
        JOIN (SELECT key,max(revision) revision FROM copies GROUP BY key) last USING(key,revision)
        GROUP BY c.key",
    )?;
    let mut rows = latest.query([])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let Some(value) = row.get::<_, Option<String>>(1)? else {
            continue;
        };
        let record = Record::decode(value.as_bytes())?;
        validate_hosts(&state, &record)?;
        if record.deleted == Deleted::No {
            if row.get::<_, i64>(2)? != row.get::<_, i64>(3)? {
                return Err(Error::Integrity("incomplete live recovery record"));
            }
            verify_replicas(&state, key.as_bytes(), &record).await?;
        }
        state.db.put(key.as_bytes(), value.as_bytes())?;
    }
    state.db.finish_restore(highest)
}
