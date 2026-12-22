// mesodb-server/src/tests/error_tests.rs

use super::*;
use mesodb_core::{schema::ValueType, types::Value};
use tonic::Code;

#[tokio::test]
async fn test_meso_error_http_and_tonic_mapping() {
    // 400 Bad Request / InvalidArgument
    for err in [
        MesoError::ParseError("bad syntax".into()),
        MesoError::PlanError("bad plan".into()),
        MesoError::InvalidQuery("bad query".into()),
        MesoError::InvalidWirePayload("bad payload".into()),
        MesoError::TypeMismatch {
            expected: ValueType::Int64,
            found: Value::String("abc".into()),
        },
    ] {
        let api = ApiError::from(err);
        assert_eq!(api.status_code(), StatusCode::BAD_REQUEST);
        assert_eq!(api.into_tonic_status().code(), Code::InvalidArgument);
    }

    // 404 Not Found / NotFound
    for err in [
        MesoError::UndefinedAttribute(":x".into()),
        MesoError::Serialization("Unknown attribute: :x".into()),
        MesoError::Serialization("Attribute :x not found".into()),
    ] {
        let api = ApiError::from(err);
        assert_eq!(api.status_code(), StatusCode::NOT_FOUND);
        assert_eq!(api.into_tonic_status().code(), Code::NotFound);
    }

    // 408 Timeout / DeadlineExceeded
    let timeout_err = ApiError::Timeout("Query timed out".into());
    assert_eq!(timeout_err.status_code(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(
        timeout_err.into_tonic_status().code(),
        Code::DeadlineExceeded
    );

    // 409 Conflict / AlreadyExists
    for err in [
        MesoError::UniqueConstraintViolation {
            attr: ":user/email".into(),
            value: "a@b.com".into(),
            owner: 1,
        },
        MesoError::Serialization("CAS conflict for entity 1 attribute ':a'".into()),
    ] {
        let api = ApiError::from(err);
        assert_eq!(api.status_code(), StatusCode::CONFLICT);
        assert_eq!(api.into_tonic_status().code(), Code::AlreadyExists);
    }

    // 503 Service Unavailable / Unavailable
    let locked = ApiError::from(MesoError::DatabaseLocked("pid 42".into()));
    assert_eq!(locked.status_code(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(locked.into_tonic_status().code(), Code::Unavailable);

    let not_leader = ApiError::NotLeader {
        leader_hint: Some("10.0.0.2:8080".into()),
    };
    assert_eq!(not_leader.status_code(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(not_leader.into_tonic_status().code(), Code::Unavailable);

    // 500 Internal Server Error / Internal (must sanitize internal paths)
    let secret_path = "/secret/disk/path/wal.db";
    let io_err = MesoError::Io(std::io::Error::other(format!(
        "failed to open {secret_path}"
    )));
    let io_resp = ApiError::from(io_err).into_response_with_format(ResponseFormat::Json);
    assert_eq!(io_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let io_body = axum::body::to_bytes(io_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let io_body_str = std::str::from_utf8(&io_body).unwrap();
    assert!(!io_body_str.contains(secret_path));
    assert_eq!(io_body_str, r#"{"error":"Internal database error"}"#);

    let corrupt_status = map_meso_error_to_tonic(MesoError::CorruptedData(format!(
        "crc mismatch at {secret_path}"
    )));
    assert_eq!(corrupt_status.code(), Code::Internal);
    assert!(!corrupt_status.message().contains(secret_path));
    assert_eq!(corrupt_status.message(), "Internal database error");
}

#[tokio::test]
async fn test_error_body_edn_and_json_formatting() {
    let raw_msg = "bad \"quote\"\nline2";

    let edn_resp =
        ApiError::BadRequest(raw_msg.to_string()).into_response_with_format(ResponseFormat::Edn);
    assert_eq!(edn_resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        edn_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/edn"
    );
    assert_eq!(
        edn_resp.headers().get(header::VARY).unwrap(),
        "Accept, Content-Type"
    );
    let edn_bytes = axum::body::to_bytes(edn_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        std::str::from_utf8(&edn_bytes).unwrap(),
        r#"{:error "bad \"quote\"\nline2"}"#
    );

    let json_resp =
        ApiError::BadRequest(raw_msg.to_string()).into_response_with_format(ResponseFormat::Json);
    assert_eq!(
        json_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let json_bytes = axum::body::to_bytes(json_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        std::str::from_utf8(&json_bytes).unwrap(),
        r#"{"error":"bad \"quote\"\nline2"}"#
    );

    let unauth_resp = ApiError::Unauthorized("Missing token".into())
        .into_response_with_format(ResponseFormat::Edn);
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        unauth_resp.headers().get(header::WWW_AUTHENTICATE).unwrap(),
        "Bearer realm=\"mesodb\""
    );
}

#[tokio::test]
async fn test_schema_conflict_http_and_tonic_mapping() {
    let mk_err = || MesoError::SchemaConflict {
        ident: ":symbol/fqsn".into(),
        reason: "mismatched value_type (existing: String, requested: Int64)".into(),
    };

    // JSON 409 Conflict
    let json_resp = ApiError::from(mk_err()).into_response_with_format(ResponseFormat::Json);
    assert_eq!(json_resp.status(), StatusCode::CONFLICT);
    assert_eq!(
        json_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let json_bytes = axum::body::to_bytes(json_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&json_bytes).unwrap();
    let err_str = parsed["error"].as_str().unwrap();
    assert!(err_str.contains(":symbol/fqsn"));
    assert!(err_str.contains("value_type"));

    // EDN 409 Conflict
    let edn_resp = ApiError::from(mk_err()).into_response_with_format(ResponseFormat::Edn);
    assert_eq!(edn_resp.status(), StatusCode::CONFLICT);
    assert_eq!(
        edn_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/edn"
    );
    let edn_bytes = axum::body::to_bytes(edn_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let edn_str = std::str::from_utf8(&edn_bytes).unwrap();
    assert!(edn_str.starts_with("{:error \""));
    assert!(edn_str.contains(":symbol/fqsn"));

    // Tonic gRPC AlreadyExists
    let grpc_status = map_meso_error_to_tonic(mk_err());
    assert_eq!(grpc_status.code(), Code::AlreadyExists);
    assert!(grpc_status.message().contains(":symbol/fqsn"));
}
