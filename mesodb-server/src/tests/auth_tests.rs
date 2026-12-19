// mesodb-server/src/auth_tests.rs

use super::*;
use tonic::{Code, metadata::MetadataValue};

#[test]
fn test_ct_eq_matrix() {
    assert!(ct_eq(b"my-secret-key", b"my-secret-key"));
    assert!(ct_eq(b"", b""));

    // Single-bit differences at start, middle, and end
    assert!(!ct_eq(b"ny-secret-key", b"my-secret-key"));
    assert!(!ct_eq(b"my-tecret-key", b"my-secret-key"));
    assert!(!ct_eq(b"my-secret-kez", b"my-secret-key"));

    // Prefix and suffix mismatches
    assert!(!ct_eq(b"secret", b"secret2"));
    assert!(!ct_eq(b"secret2", b"secret"));

    // Completely different lengths, including oversized attacker input
    assert!(!ct_eq(b"", b"secret"));
    let large = vec![b'A'; 10 * 1024];
    assert!(!ct_eq(&large, b"secret"));
}

#[test]
fn test_bearer_extraction_and_flight_auth() {
    // Auth disabled allows missing header
    let empty_meta = MetadataMap::new();
    assert!(verify_bearer_value(None, None));
    assert!(verify_flight_auth(&empty_meta, None).is_ok());

    // Auth enabled rejects missing, wrong scheme, empty token, and wrong token
    let expected = Some("my-secret");
    assert!(!verify_bearer_value(None, expected));
    assert!(!verify_bearer_value(Some("Basic abc"), expected));
    assert!(!verify_bearer_value(Some("Bearer"), expected));
    assert!(!verify_bearer_value(Some("Bearer   "), expected));
    assert!(!verify_bearer_value(Some("Bearer wrong"), expected));

    // Accepts case-insensitive Bearer scheme with valid token
    assert!(verify_bearer_value(Some("Bearer my-secret"), expected));
    assert!(verify_bearer_value(Some("bearer my-secret"), expected));

    // Flight metadata checks
    let err = verify_flight_auth(&empty_meta, expected).unwrap_err();
    assert_eq!(err.code(), Code::Unauthenticated);

    let mut valid_meta = MetadataMap::new();
    valid_meta.insert(
        "authorization",
        MetadataValue::from_static("Bearer my-secret"),
    );
    assert!(verify_flight_auth(&valid_meta, expected).is_ok());

    let mut lower_meta = MetadataMap::new();
    lower_meta.insert(
        "authorization",
        MetadataValue::from_static("bearer my-secret"),
    );
    assert!(verify_flight_auth(&lower_meta, expected).is_ok());
}
