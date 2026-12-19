// mesodb-server/src/auth.rs

//! Constant-time Bearer token verification and authentication middleware for HTTP and Arrow Flight.

use std::sync::Arc;

use axum::{
    extract::{Request, State},
    http::header,
    middleware::Next,
    response::Response,
};
use tonic::{Status, metadata::MetadataMap};

use crate::{error::ApiError, negotiate::negotiate_header_format, state::AppState};

/// Constant-time byte-slice equality hardened against LLVM LTO short-circuiting.
///
/// The loop iteration count depends exclusively on `expected.len()` (the server's
/// secret), never on the attacker-controlled `provided.len()`.
#[inline(never)]
pub fn ct_eq(provided: &[u8], expected: &[u8]) -> bool {
    let provided = std::hint::black_box(provided);
    let expected = std::hint::black_box(expected);

    let mut diff: usize = provided.len() ^ expected.len();

    for (i, &exp_byte) in expected.iter().enumerate() {
        let prov_byte = provided.get(i).copied().unwrap_or(0);
        diff |= (prov_byte ^ exp_byte) as usize;
    }

    std::hint::black_box(diff) == 0
}

/// Extracts the Bearer token from an `Authorization` header value.
///
/// Accepts the RFC 6750 case-insensitive `Bearer` scheme followed by ASCII space(s)
/// and a non-empty token.
pub fn extract_bearer_token(auth_header: &str) -> Option<&str> {
    let trimmed = auth_header.trim();
    let (scheme, rest) = trimmed.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = rest.trim();
    if token.is_empty() { None } else { Some(token) }
}

/// Verifies an optional `Authorization` header value against an optional expected API key.
///
/// Returns `true` immediately when authentication is disabled (`expected_api_key == None`).
pub fn verify_bearer_value(auth_header: Option<&str>, expected_api_key: Option<&str>) -> bool {
    let Some(expected) = expected_api_key else {
        return true;
    };

    if let Some(token) = auth_header.and_then(extract_bearer_token) {
        ct_eq(token.as_bytes(), expected.as_bytes())
    } else {
        let _ = ct_eq(b"", expected.as_bytes());
        false
    }
}

/// Axum middleware enforcing Bearer token authentication on protected HTTP routes.
pub async fn require_http_auth(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    let expected = state.config.api_key.as_deref();
    let header_val = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    if verify_bearer_value(header_val, expected) {
        next.run(request).await
    } else {
        let format = negotiate_header_format(request.headers());
        ApiError::Unauthorized("Missing or invalid Bearer token".to_string())
            .into_response_with_format(format)
    }
}

/// Tonic gRPC / Arrow Flight guard enforcing Bearer token authentication.
///
/// # Errors
///
/// Returns [`tonic::Status`] with `Code::Unauthenticated` if `expected_api_key` is `Some`
/// and the `authorization` metadata entry is missing, malformed, or does not match.
pub fn verify_flight_auth(
    metadata: &MetadataMap,
    expected_api_key: Option<&str>,
) -> Result<(), Status> {
    let header_val = metadata.get("authorization").and_then(|v| v.to_str().ok());

    if verify_bearer_value(header_val, expected_api_key) {
        Ok(())
    } else {
        Err(Status::unauthenticated("Missing or invalid Bearer token"))
    }
}

#[cfg(test)]
mod tests {
    use tonic::{Code, metadata::MetadataValue};

    use super::*;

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
}
