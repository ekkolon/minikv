//! Hashing stability tests.
//!
//! These tests pin the exact outputs of `key_to_path` and the scoring function
//! used by `key_to_volume`. Any test failure indicates that stored data could
//! be misrouted. Such changes must be reverted or require a full data migration.

use base64::Engine;
use minikv_core::hashing::{key_to_path, volume_score};
use minikv_core::volumes::key_to_volume;

// ── key_to_path stability ─────────────────────────────────────────────────────

#[test]
fn key_to_path_hello_exact() {
    // Exact BLAKE3 hash prefix and Base64 filename for "hello".
    let path = key_to_path(b"hello");
    assert_eq!(path, "/ea/8f/aGVsbG8=");
}

#[test]
fn key_to_path_helloworld_format() {
    let path = key_to_path(b"helloworld");
    // Verify structure: /<2hex>/<2hex>/<base64>
    let parts: Vec<&str> = path.splitn(4, '/').collect();
    assert_eq!(parts.len(), 4, "path must contain exactly 3 slashes");
    assert_eq!(parts[0], "", "path must start with '/'");
    assert_eq!(
        parts[1].len(),
        2,
        "first directory component must be 2 hex chars"
    );
    assert_eq!(
        parts[2].len(),
        2,
        "second directory component must be 2 hex chars"
    );
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(parts[3])
        .expect("filename must be valid Base64");
    assert_eq!(decoded, b"helloworld");
}

#[test]
fn key_to_path_helloworld_prefix_snapshot() {
    let path = key_to_path(b"helloworld");
    let hash = blake3::hash(b"helloworld");
    let b = hash.as_bytes();
    assert!(
        path.starts_with(&format!("/{:02x}/{:02x}/", b[0], b[1])),
        "prefix changed: {path}"
    );
}

#[test]
fn key_to_path_empty_key() {
    let path = key_to_path(b"");
    // Empty input produces a valid deterministic path.
    let parts: Vec<&str> = path.splitn(4, '/').collect();
    assert_eq!(parts.len(), 4);
}

#[test]
fn key_to_path_binary_key_roundtrip() {
    let key: Vec<u8> = (0u8..=255u8).collect();
    let path = key_to_path(&key);
    let b64_part = path.splitn(4, '/').nth(3).unwrap();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(b64_part)
        .unwrap();
    assert_eq!(decoded, key);
}

// ── key_to_volume stability ───────────────────────────────────────────────────

#[test]
fn key_to_volume_hello_deterministic() {
    let vols: Vec<String> = vec!["larry".into(), "moe".into(), "curly".into()];
    let a = key_to_volume(b"hello", &vols, 1, 1);
    let b = key_to_volume(b"hello", &vols, 1, 1);
    assert_eq!(a, b);
}

#[test]
fn key_to_volume_returns_correct_count() {
    let vols: Vec<String> = vec!["larry".into(), "moe".into(), "curly".into()];
    assert_eq!(key_to_volume(b"hello", &vols, 1, 1).len(), 1);
    assert_eq!(key_to_volume(b"hello", &vols, 2, 1).len(), 2);
    assert_eq!(key_to_volume(b"hello", &vols, 3, 1).len(), 3);
}

#[test]
fn key_to_volume_no_duplicate_volumes() {
    let vols: Vec<String> = vec!["larry".into(), "moe".into(), "curly".into()];
    let result = key_to_volume(b"hello", &vols, 3, 1);
    let unique: std::collections::HashSet<_> = result.iter().collect();
    assert_eq!(unique.len(), 3);
}

#[test]
fn key_to_volume_winner_is_highest_scorer() {
    let vols: Vec<String> = vec!["larry".into(), "moe".into(), "curly".into()];
    let result = key_to_volume(b"hello", &vols, 1, 1);

    let mut scored: Vec<_> = vols
        .iter()
        .map(|v| (volume_score(b"hello", v), v.clone()))
        .collect();
    scored.sort_by_key(|v| std::cmp::Reverse(v.0));

    assert_eq!(result[0], scored[0].1);
}

#[test]
fn key_to_volume_subvolume_suffix_format() {
    let vols: Vec<String> = vec!["larry".into(), "moe".into(), "curly".into()];
    let result = key_to_volume(b"hello", &vols, 1, 10);
    let v = &result[0];
    assert!(v.contains("/sv"), "missing /sv suffix: {v}");
    let sv_part = v.split("/sv").last().unwrap();
    assert_eq!(sv_part.len(), 2, "sv suffix must be 2 hex chars");
    assert!(
        sv_part.chars().all(|c| c.is_ascii_hexdigit()),
        "sv suffix must be hex"
    );
}

#[test]
fn key_to_volume_subvolume_in_range() {
    let vols: Vec<String> = vec!["larry".into(), "moe".into(), "curly".into()];
    for key in [b"hello".as_ref(), b"world", b"foo", b"aaaa", b"zzzz"] {
        let result = key_to_volume(key, &vols, 1, 8);
        let sv_str = result[0].split("/sv").last().unwrap();
        let idx = u64::from_str_radix(sv_str, 16).unwrap();
        assert!(idx < 8, "sv index {idx} out of range for svcount=8");
    }
}

#[test]
fn key_to_volume_single_subvolume_no_suffix() {
    let vols: Vec<String> = vec!["larry".into(), "moe".into()];
    let result = key_to_volume(b"hello", &vols, 1, 1);
    assert!(
        !result[0].contains("/sv"),
        "should not have /sv when svcount=1"
    );
}
