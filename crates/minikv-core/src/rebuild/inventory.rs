//! Apply an operator-supplied inventory before publishing any recovered keys.

use crate::{AppState, Deleted, Error, Record, journal};
use rusqlite::{Connection, params};
use serde::Deserialize;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: String,
    state: Visibility,
    content_type: Option<String>,
    blake3: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Visibility {
    Live,
    Unlinked,
    Deleted,
}

// Keep the duplicate check and tombstones on disk even for large inventories.
pub(super) struct Inventory(Connection);

impl Inventory {
    pub fn apply(state: &AppState, path: &Path) -> Result<Self, Error> {
        let db = Connection::open("")?;
        db.execute_batch("CREATE TABLE inventory(key BLOB PRIMARY KEY, deleted INTEGER NOT NULL) WITHOUT ROWID; BEGIN")?;
        let mut file = BufReader::new(std::fs::File::open(path)?);
        let mut line = Vec::new();
        loop {
            line.clear();
            const MAX_LINE: u64 = 32 * 1024;
            let n = file
                .by_ref()
                .take(MAX_LINE + 1)
                .read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if n as u64 > MAX_LINE {
                return Err(Error::Integrity("inventory line exceeds 32 KiB"));
            }
            let entry: Entry = serde_json::from_slice(&line)?;
            if entry.key.is_empty()
                || entry.key.len() > 3000
                || entry.key.chars().any(char::is_control)
            {
                return Err(Error::InvalidPath);
            }
            let key = entry.key.as_bytes();
            let deleted = matches!(entry.state, Visibility::Deleted);
            if db.execute(
                "INSERT OR IGNORE INTO inventory VALUES(?1,?2)",
                params![key, deleted],
            )? != 1
            {
                return Err(Error::Integrity("duplicate inventory key"));
            }
            if deleted {
                if entry.content_type.is_some() || entry.blake3.is_some() {
                    return Err(Error::Integrity(
                        "deleted inventory entry includes body metadata",
                    ));
                }
                // Never delete source files during salvage.
                state.db.delete(key)?;
                continue;
            }
            let raw = state
                .db
                .get(key)?
                .ok_or(Error::Integrity("inventory references a missing body"))?;
            let mut record = Record::decode(&raw)?;
            if matches!(entry.state, Visibility::Live) {
                record.deleted = Deleted::No;
            }
            record.hash = entry.blake3;
            record.content_type = entry.content_type;
            state.db.put(key, &record.encode()?)?;
        }
        db.execute_batch("COMMIT")?;
        Ok(Self(db))
    }

    pub async fn publish_deletions(&self, state: &AppState) -> Result<(), Error> {
        let mut stmt = self
            .0
            .prepare("SELECT key FROM inventory WHERE deleted=1 ORDER BY key")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let key: Vec<u8> = row.get(0)?;
            journal::publish(state, &key, None, &state.volumes).await?;
        }
        Ok(())
    }
}
