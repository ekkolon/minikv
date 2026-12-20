//! Tests for `Record` encode/decode functionality.
//!
//! These tests ensure that all deletion states, hash fields, content types,
//! and volume lists round-trip correctly between the wire format and the
//! `Record` struct. They also verify that invalid or malformed inputs
//! produce decoding errors.

use minikv_core::record::{Deleted, Record};

/// Helper: encode `rec`, assert the wire bytes equal `expected`, then
/// decode back and assert round-trip equality.
fn check(rec: Record, expected: &str) {
    let encoded = rec.encode().expect("encode must succeed");
    assert_eq!(
        String::from_utf8(encoded.clone()).unwrap(),
        expected,
        "encoded bytes mismatch"
    );
    let decoded = Record::decode(&encoded).expect("decode must succeed");
    assert_eq!(decoded, rec, "round-trip failed");
}

#[test]
fn soft_deleted_multi_volume() {
    check(
        Record {
            generation: None,
            volumes: vec!["hello".into(), "world".into()],
            deleted: Deleted::Soft,
            hash: None,
            content_type: None,
        },
        "DELETEDhello,world",
    );
}

#[test]
fn not_deleted_multi_volume() {
    check(
        Record {
            generation: None,
            volumes: vec!["hello".into(), "world".into()],
            deleted: Deleted::No,
            hash: None,
            content_type: None,
        },
        "hello,world",
    );
}

#[test]
fn not_deleted_single_volume() {
    check(
        Record {
            generation: None,
            volumes: vec!["hello".into()],
            deleted: Deleted::No,
            hash: None,
            content_type: None,
        },
        "hello",
    );
}

#[test]
fn soft_deleted_single_volume() {
    check(
        Record {
            generation: None,
            volumes: vec!["hello".into()],
            deleted: Deleted::Soft,
            hash: None,
            content_type: None,
        },
        "DELETEDhello",
    );
}

#[test]
fn soft_deleted_with_blake3_hash() {
    // 64-char BLAKE3 hex
    let hash = "ea8f163db38682925e4491c5e58d4bb3506ef8c14eb78a86e908c5624a67200f";
    check(
        Record {
            generation: None,
            volumes: vec!["hello".into()],
            deleted: Deleted::Soft,
            hash: Some(hash.to_string()),
            content_type: None,
        },
        &format!("DELETEDHASH{hash}hello"),
    );
}

#[test]
fn not_deleted_with_blake3_hash() {
    let hash = "ea8f163db38682925e4491c5e58d4bb3506ef8c14eb78a86e908c5624a67200f";
    check(
        Record {
            generation: None,
            volumes: vec!["hello".into()],
            deleted: Deleted::No,
            hash: Some(hash.to_string()),
            content_type: None,
        },
        &format!("HASH{hash}hello"),
    );
}

// ── Additional edge-case tests ─────────────────────────────────────────────

#[test]
fn hard_delete_sentinel_cannot_be_encoded() {
    let rec = Record::not_found();
    assert!(rec.encode().is_err(), "HARD delete must not be encodable");
}

#[test]
fn not_found_sentinel_has_hard_deleted_state() {
    let rec = Record::not_found();
    assert_eq!(rec.deleted, Deleted::Hard);
    assert!(rec.volumes.is_empty());
    assert!(rec.hash.is_none());
}

#[test]
fn decode_unknown_prefix_treated_as_volume() {
    // A raw volume-only entry (no DELETED, no HASH prefix).
    let raw = b"vol1:8080,vol2:8080";
    let rec = Record::decode(raw).unwrap();
    assert_eq!(rec.deleted, Deleted::No);
    assert_eq!(rec.volumes, vec!["vol1:8080", "vol2:8080"]);
    assert!(rec.hash.is_none());
}

#[test]
fn decode_short_hash_returns_error() {
    // HASH prefix followed by only 10 hex chars.
    let bad = b"HASH0123456789hello";
    assert!(Record::decode(bad).is_err());
}

#[test]
fn decode_non_hex_hash_returns_error() {
    // HASH prefix followed by 64 non-hex chars.
    let bad = format!("HASH{}hello", "Z".repeat(64));
    assert!(Record::decode(bad.as_bytes()).is_err());
}

// ── Property-style round-trip tests ──────────────────────────────────────

#[test]
fn round_trip_many_volumes() {
    let volumes: Vec<String> = (0..50).map(|i| format!("vol{i}:808{}", i % 10)).collect();
    let rec = Record {
        generation: None,
        volumes,
        deleted: Deleted::No,
        hash: None,
        content_type: None,
    };
    let encoded = rec.encode().unwrap();
    let decoded = Record::decode(&encoded).unwrap();
    assert_eq!(rec, decoded);
}

#[test]
fn round_trip_all_deleted_states_without_hash() {
    for deleted in [Deleted::No, Deleted::Soft] {
        let rec = Record {
            generation: None,
            volumes: vec!["vol1:8080".into()],
            deleted,
            hash: None,
            content_type: None,
        };
        let encoded = rec.encode().unwrap();
        let decoded = Record::decode(&encoded).unwrap();
        assert_eq!(rec, decoded, "round-trip failed for {deleted:?}");
    }
}

#[test]
fn invalid_hash_boundary_and_header_bytes_are_errors() {
    let hash = format!("HASH{}éhost", "a".repeat(63));
    for raw in [
        hash.as_str(),
        "TYPEtext/plain\r\nX: value|host",
        "host,,host",
        "user@host",
        "host/other",
    ] {
        assert!(Record::decode(raw.as_bytes()).is_err(), "{raw:?}");
    }
}
