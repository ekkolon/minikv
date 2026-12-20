//! Volume selection. Deterministic mapping from key to replica volumes.
//!
//! # Stability
//! The output of `key_to_volume` must be **identical** for the same `(key, volumes,
//! replicas, subvolumes)` tuple across all crate versions, platforms, and time.
//! Any change will break stored data layout and requires a full data migration.
//!
//! Algorithm:
//! 1. For each volume: `score = BLAKE3(key || volume_bytes)`.
//! 2. Stable descending sort volumes by score (byte-wise, big-endian).
//! 3. Take the top `replicas` entries.
//! 4. For each entry, compute a subvolume index when `subvolumes > 1`:
//!    ```text
//!    sv_idx = u32_be(score[28..32]) % subvolumes
//!    ```
//! 5. Append `/sv{idx:02X}` if subvolumes > 1, otherwise return just the volume string.

use crate::hashing::volume_score;

/// Check a bare HTTP authority without allowing credentials, paths or record delimiters.
pub fn valid_authority(value: &str) -> bool {
    if value.is_empty()
        || value.len() > 255
        || value.ends_with(':')
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b".-_:[]".contains(&c))
        || ["HASH", "DELETED", "TYPE"]
            .iter()
            .any(|prefix| value.starts_with(prefix))
    {
        return false;
    }
    reqwest::Url::parse(&format!("http://{value}/"))
        .is_ok_and(|url| url.has_host() && url.port() != Some(0))
}

pub(crate) fn valid_volume(value: &str) -> bool {
    match value.split_once('/') {
        Some((host, shard)) => valid_authority(host) && is_shard(shard),
        None => valid_authority(value),
    }
}

pub(crate) fn is_shard(value: &str) -> bool {
    value
        .strip_prefix("sv")
        .is_some_and(|suffix| suffix.len() == 2 && suffix.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Validate the placement parameters before opening storage or contacting volumes.
pub fn validate_placement(
    volumes: &[String],
    replicas: usize,
    subvolumes: usize,
) -> Result<(), crate::Error> {
    if replicas == 0 || replicas > volumes.len() || !(1..=256).contains(&subvolumes) {
        return Err(crate::Error::Configuration(
            "replicas must be between 1 and the volume count, subvolumes between 1 and 256".into(),
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for host in volumes {
        if !valid_authority(host)
            || !seen.insert(reqwest::Url::parse(&format!("http://{host}/")).ok())
        {
            return Err(crate::Error::Configuration(
                "expected distinct volume hosts with optional ports".into(),
            ));
        }
    }
    Ok(())
}

/// Internal structure to store a volume with its score.
#[derive(Debug)]
struct ScoredVolume<'a> {
    score: [u8; 32],
    volume: &'a str,
}

/// Deterministically select `replicas` volume addresses for a given key.
///
/// - `volumes`: full list of available volume servers.
/// - `replicas`: number of replicas to select (≤ `volumes.len()`).
/// - `subvolumes`: number of sub-volume shards per machine (1 disables subvolumes).
///
/// Returns a `Vec<String>` of length `replicas`.
/// Each entry is either `"hostname:port"` (`subvolumes == 1`) or `"hostname:port/svXX"` (`subvolumes > 1`).
#[must_use]
pub fn key_to_volume(
    key: &[u8],
    volumes: &[String],
    replicas: usize,
    subvolumes: usize,
) -> Vec<String> {
    debug_assert!(replicas <= volumes.len(), "replicas must be ≤ volume count");
    debug_assert!(subvolumes >= 1, "subvolumes must be ≥ 1");

    let mut scored: Vec<ScoredVolume> = volumes
        .iter()
        .map(|v| ScoredVolume {
            score: volume_score(key, v),
            volume: v,
        })
        .collect();

    // Stable descending sort by score (big-endian byte-wise)
    scored.sort_by_key(|v| std::cmp::Reverse(v.score));

    scored
        .into_iter()
        .take(replicas)
        .map(|sv| {
            if subvolumes == 1 {
                sv.volume.to_owned()
            } else {
                let last4 = &sv.score[28..32];
                let svhash = u64::from(last4[0]) << 24
                    | u64::from(last4[1]) << 16
                    | u64::from(last4[2]) << 8
                    | u64::from(last4[3]);
                let sv_idx = svhash % subvolumes as u64;
                format!("{}/sv{:02X}", sv.volume, sv_idx)
            }
        })
        .collect()
}

/// Determine whether a key needs rebalancing.
///
/// Returns `true` if the currently recorded volumes differ from the ideal
/// volumes computed by `key_to_volume`.
#[must_use]
pub fn needs_rebalance(current: &[String], ideal: &[String]) -> bool {
    current != ideal
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vols() -> Vec<String> {
        vec!["larry".into(), "moe".into(), "curly".into()]
    }

    /// Stability tests for `key_to_volume`.
    #[test]
    fn key_to_volume_returns_correct_count() {
        let volumes = vols();
        for replicas in 1..=3 {
            let result = key_to_volume(b"hello", &volumes, replicas, 1);
            assert_eq!(result.len(), replicas);
        }
    }

    #[test]
    fn key_to_volume_no_duplicates() {
        let volumes = vols();
        let result = key_to_volume(b"hello", &volumes, 3, 1);
        let mut seen = std::collections::HashSet::new();
        for v in &result {
            assert!(seen.insert(v.clone()), "duplicate volume: {v}");
        }
    }

    #[test]
    fn key_to_volume_only_known_volumes() {
        let volumes = vols();
        let result = key_to_volume(b"hello", &volumes, 3, 1);
        for v in &result {
            let base = v.split('/').next().unwrap();
            assert!(volumes.contains(&base.to_string()), "unknown volume: {v}");
        }
    }

    #[test]
    fn key_to_volume_deterministic() {
        let volumes = vols();
        let r1 = key_to_volume(b"hello", &volumes, 2, 1);
        let r2 = key_to_volume(b"hello", &volumes, 2, 1);
        assert_eq!(r1, r2);
    }

    #[test]
    fn key_to_volume_stable_snapshot_hello_replicas1_sv1() {
        let volumes = vols();
        let result = key_to_volume(b"hello", &volumes, 1, 1);
        let top = &result[0];

        let mut scored: Vec<_> = volumes
            .iter()
            .map(|v| (volume_score(b"hello", v), v.clone()))
            .collect();
        scored.sort_by_key(|v| std::cmp::Reverse(v.0));

        assert_eq!(top, &scored[0].1);
    }

    #[test]
    fn key_to_volume_subvolumes_format() {
        let volumes = vols();
        let result = key_to_volume(b"hello", &volumes, 1, 10);
        let v = &result[0];
        assert!(v.contains("/sv"), "missing /sv: {v}");
        let suffix = v.split("/sv").last().unwrap();
        assert_eq!(suffix.len(), 2);
        assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn key_to_volume_subvolumes_range() {
        let volumes = vols();
        for key in [b"hello".as_ref(), b"world", b"foo", b"bar", b"baz"] {
            let result = key_to_volume(key, &volumes, 1, 4);
            let suffix = result[0].split("/sv").last().unwrap();
            let idx = u64::from_str_radix(suffix, 16).unwrap();
            assert!(idx < 4, "sv index {idx} out of range for svcount=4");
        }
    }

    #[test]
    fn needs_rebalance_equal_is_false() {
        let v = vec!["a".into(), "b".into()];
        assert!(!needs_rebalance(&v, &v));
    }

    #[test]
    fn needs_rebalance_different_is_true() {
        let a = vec!["a".into(), "b".into()];
        let b = vec!["a".into(), "c".into()];
        assert!(needs_rebalance(&a, &b));
    }

    #[test]
    fn needs_rebalance_different_length_is_true() {
        let a = vec!["a".into(), "b".into()];
        let b = vec!["a".into()];
        assert!(needs_rebalance(&a, &b));
    }
}
