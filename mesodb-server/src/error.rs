// mesodb-server/src/error.rs

//! Unified [`crate::error::ApiError`] classification and conversions to HTTP responses and Tonic gRPC statuses.

use axum::{
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use mesodb_core::error::MesoError;
use tonic::Status;

use crate::negotiate::{
    ResponseFormat, build_formatted_response, escape_edn_string, escape_json_string,
};

/// Unified HTTP and Arrow Flight API error classification.
#[derive(Debug)]
pub enum ApiError {
    /// Client supplied malformed input, invalid syntax, or a type mismatch (`400 Bad Request`).
    BadRequest(String),
    /// Missing or invalid Bearer authentication credentials (`401 Unauthorized`).
    Unauthorized(String),
    /// Referenced schema attribute or resource does not exist (`404 Not Found`).
    NotFound(String),
    /// Query execution exceeded its effective timeout (`408 Request Timeout`).
    Timeout(String),
    /// Unique constraint violation or compare-and-swap (CAS) conflict (`409 Conflict`).
    Conflict(String),
    /// Request body or Flight stream exceeded `max_body_bytes` (`413 Payload Too Large`).
    PayloadTooLarge(String),
    /// Request `Content-Type` is not supported by the endpoint (`415 Unsupported Media Type`).
    UnsupportedMediaType(String),
    /// Node is a read-only cluster follower and cannot accept writes (`503 Service Unavailable`).
    NotLeader {
        /// Optional network address hint of the current cluster leader.
        leader_hint: Option<String>,
    },
    /// Database is locked or temporarily unable to serve requests (`503 Service Unavailable`).
    ServiceUnavailable(String),
    /// Sanitized internal engine or I/O failure (`500 Internal Server Error`).
    Internal(String),
}

impl ApiError {
    /// Returns the HTTP [`StatusCode`] corresponding to this error.
    pub fn status_code(&self) -> StatusCode {
        match self {
            ApiError::BadRequest(_) => StatusCode::BAD_REQUEST,
            ApiError::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            ApiError::NotFound(_) => StatusCode::NOT_FOUND,
            ApiError::Timeout(_) => StatusCode::REQUEST_TIMEOUT,
            ApiError::Conflict(_) => StatusCode::CONFLICT,
            ApiError::PayloadTooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            ApiError::UnsupportedMediaType(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ApiError::NotLeader { .. } | ApiError::ServiceUnavailable(_) => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            ApiError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Returns the client-safe error message string.
    pub fn message(&self) -> &str {
        match self {
            ApiError::BadRequest(m)
            | ApiError::Unauthorized(m)
            | ApiError::NotFound(m)
            | ApiError::Timeout(m)
            | ApiError::Conflict(m)
            | ApiError::PayloadTooLarge(m)
            | ApiError::UnsupportedMediaType(m)
            | ApiError::ServiceUnavailable(m)
            | ApiError::Internal(m) => m.as_str(),
            ApiError::NotLeader { .. } => "Node is not the cluster leader",
        }
    }

    /// Serializes this error as an HTTP [`Response`] in the negotiated [`ResponseFormat`].
    ///
    /// Automatically attaches `WWW-Authenticate: Bearer realm="mesodb"` on [`ApiError::Unauthorized`].
    pub fn into_response_with_format(self, format: ResponseFormat) -> Response {
        let status = self.status_code();
        let is_unauthorized = matches!(self, ApiError::Unauthorized(_));
        let leader_hint = match &self {
            ApiError::NotLeader { leader_hint } => leader_hint.as_deref(),
            _ => None,
        };
        let msg = self.message();

        let (effective_format, body) = match format {
            ResponseFormat::Json => {
                let escaped_msg = escape_json_string(msg);
                let json = match leader_hint {
                    Some(hint) => format!(
                        "{{\"error\":\"{escaped_msg}\",\"leader_hint\":\"{}\"}}",
                        escape_json_string(hint)
                    ),
                    None => format!("{{\"error\":\"{escaped_msg}\"}}"),
                };
                (ResponseFormat::Json, json)
            }
            ResponseFormat::Edn | ResponseFormat::Tabular => {
                let escaped_msg = escape_edn_string(msg);
                let edn = match leader_hint {
                    Some(hint) => format!(
                        "{{:error \"{escaped_msg}\" :leader-hint \"{}\"}}",
                        escape_edn_string(hint)
                    ),
                    None => format!("{{:error \"{escaped_msg}\"}}"),
                };
                (ResponseFormat::Edn, edn)
            }
        };

        let mut response = build_formatted_response(status, effective_format, body);
        if is_unauthorized {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static("Bearer realm=\"mesodb\""),
            );
        }
        response
    }

    /// Converts this API error into a Tonic gRPC [`Status`].
    pub fn into_tonic_status(self) -> Status {
        match self {
            ApiError::BadRequest(m) | ApiError::UnsupportedMediaType(m) => {
                Status::invalid_argument(m)
            }
            ApiError::Unauthorized(m) => Status::unauthenticated(m),
            ApiError::NotFound(m) => Status::not_found(m),
            ApiError::Timeout(m) => Status::deadline_exceeded(m),
            ApiError::Conflict(m) => Status::already_exists(m),
            ApiError::PayloadTooLarge(m) => Status::resource_exhausted(m),
            ApiError::NotLeader { leader_hint } => {
                let msg = match leader_hint {
                    Some(hint) => format!("Node is not the cluster leader (leader: {hint})"),
                    None => "Node is not the cluster leader".to_string(),
                };
                Status::unavailable(msg)
            }
            ApiError::ServiceUnavailable(m) => Status::unavailable(m),
            ApiError::Internal(m) => Status::internal(m),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        self.into_response_with_format(ResponseFormat::Edn)
    }
}

impl From<MesoError> for ApiError {
    fn from(err: MesoError) -> Self {
        match err {
            MesoError::ParseError(msg)
            | MesoError::PlanError(msg)
            | MesoError::InvalidQuery(msg)
            | MesoError::InvalidWirePayload(msg) => ApiError::BadRequest(msg),

            MesoError::TypeMismatch { .. } => ApiError::BadRequest(err.to_string()),

            MesoError::UndefinedAttribute(attr) => {
                ApiError::NotFound(format!("Attribute '{attr}' is undefined"))
            }

            MesoError::UniqueConstraintViolation { .. } => ApiError::Conflict(err.to_string()),

            MesoError::DatabaseLocked(msg) => {
                ApiError::ServiceUnavailable(format!("Database is locked: {msg}"))
            }

            MesoError::Serialization(ref msg) => {
                if msg.starts_with("CAS conflict") || msg.starts_with("Duplicate unique in batch") {
                    ApiError::Conflict(msg.clone())
                } else if msg.starts_with("Unknown attribute:")
                    || (msg.starts_with("Attribute ") && msg.ends_with(" not found"))
                {
                    ApiError::NotFound(msg.clone())
                } else if msg.starts_with("Type mismatch for ")
                    || msg.starts_with("TOML Parse Error:")
                {
                    ApiError::BadRequest(msg.clone())
                } else {
                    tracing::error!(
                        error = %msg,
                        "Internal MesoDB serialization/storage error"
                    );
                    ApiError::Internal("Internal database error".to_string())
                }
            }

            MesoError::Arrow(_)
            | MesoError::Parquet(_)
            | MesoError::Io(_)
            | MesoError::CorruptedData(_) => {
                tracing::error!(error = ?err, "Internal MesoDB engine failure");
                ApiError::Internal("Internal database error".to_string())
            }
        }
    }
}

/// Maps a [`MesoError`] to a sanitized Tonic gRPC [`Status`] using the shared [`ApiError`] classifier.
pub fn map_meso_error_to_tonic(err: MesoError) -> Status {
    ApiError::from(err).into_tonic_status()
}

#[cfg(test)]
mod tests {
    use mesodb_core::{schema::ValueType, types::Value};
    use tonic::Code;

    use super::*;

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

        let edn_resp = ApiError::BadRequest(raw_msg.to_string())
            .into_response_with_format(ResponseFormat::Edn);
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

        let json_resp = ApiError::BadRequest(raw_msg.to_string())
            .into_response_with_format(ResponseFormat::Json);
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
}
