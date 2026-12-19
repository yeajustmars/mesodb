// mesodb-server/src/negotiate.rs

//! EDN-first HTTP content negotiation, request body format detection, and wire string escaping.

use std::fmt::Write as _;

use axum::{
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use mesodb_core::db::OutputFormat;

/// Unified response wire format negotiated across all HTTP endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ResponseFormat {
    /// Extensible Data Notation (`application/edn`), the native `MesoDB` default.
    #[default]
    Edn,
    /// JavaScript Object Notation (`application/json`).
    Json,
    /// Plain-text tabular output (`text/plain; charset=utf-8`), supported on query endpoints only.
    Tabular,
}

impl ResponseFormat {
    /// Returns the HTTP `Content-Type` header value for this format.
    pub const fn content_type(self) -> &'static str {
        match self {
            ResponseFormat::Edn => "application/edn",
            ResponseFormat::Json => "application/json",
            ResponseFormat::Tabular => "text/plain; charset=utf-8",
        }
    }

    /// Converts this HTTP format into the corresponding [`OutputFormat`].
    pub fn to_core_output_format(self) -> OutputFormat {
        match self {
            ResponseFormat::Edn => OutputFormat::Edn,
            ResponseFormat::Json => OutputFormat::Json,
            ResponseFormat::Tabular => OutputFormat::Tabular,
        }
    }

    /// Parses an explicit format parameter from a query string or request body field.
    pub fn parse_explicit(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "edn" | "application/edn" => Some(Self::Edn),
            "json" | "application/json" => Some(Self::Json),
            "tabular" | "table" | "text" | "text/plain" => Some(Self::Tabular),
            _ => None,
        }
    }
}

/// Detected wire format of an incoming HTTP request body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestBodyFormat {
    /// EDN request payload (`application/edn`).
    Edn,
    /// JSON request payload (`application/json`).
    Json,
}

/// Resolves the output format using the 4-step EDN-first negotiation ladder:
/// 1. Explicit `format` parameter
/// 2. HTTP `Accept` header (RFC 9110 media ranges + `;q=` weights; wildcards fall through)
/// 3. HTTP `Content-Type` mirroring (applies to all verbs)
/// 4. Native `MesoDB` default ([`ResponseFormat::Edn`])
///
/// # Errors
///
/// Returns `Err(String)` if `explicit_format` is unrecognized or requests `"tabular"` when
/// `allow_tabular` is `false`.
pub fn negotiate_format(
    headers: &HeaderMap,
    explicit_format: Option<&str>,
    allow_tabular: bool,
) -> Result<ResponseFormat, String> {
    // Step 1: Explicit format parameter
    if let Some(fmt_str) = explicit_format {
        let trimmed = fmt_str.trim();
        if !trimmed.is_empty() {
            let parsed = ResponseFormat::parse_explicit(trimmed).ok_or_else(|| {
                format!(
                    "Unsupported output format: '{fmt_str}'. Expected 'edn', 'json', or 'tabular'"
                )
            })?;
            if parsed == ResponseFormat::Tabular && !allow_tabular {
                return Err("Tabular format is only supported on query endpoints".to_string());
            }
            return Ok(parsed);
        }
    }

    // Step 2: HTTP Accept header with RFC 9110 quality weights
    if let Some(accept_raw) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok())
        && !accept_raw.trim().is_empty()
        && let Some(fmt) = parse_accept_header(accept_raw, allow_tabular)
    {
        return Ok(fmt);
    }

    // Step 3: Content-Type mirroring
    if let Some(ct_raw) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        let base = base_media_type(ct_raw);
        if base == "application/json" || base == "text/json" || base.ends_with("+json") {
            return Ok(ResponseFormat::Json);
        }
        if base == "application/edn" || base == "text/edn" {
            return Ok(ResponseFormat::Edn);
        }
    }

    // Step 4: Native MesoDB default
    Ok(ResponseFormat::Edn)
}

/// Performs infallible header-only format negotiation for middleware and error paths.
#[inline]
pub fn negotiate_header_format(headers: &HeaderMap) -> ResponseFormat {
    negotiate_format(headers, None, false).unwrap_or(ResponseFormat::Edn)
}

/// Detects whether an incoming request body is EDN or JSON from `Content-Type`,
/// falling back to payload sniffing for missing or generic media types.
///
/// # Errors
///
/// Returns `Err(String)` if the `Content-Type` header specifies an unsupported media type.
pub fn detect_request_body_format(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<RequestBodyFormat, String> {
    if let Some(ct_raw) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        let trimmed = ct_raw.trim();
        if !trimmed.is_empty() {
            let base = base_media_type(trimmed);
            return match base.as_str() {
                "application/edn" | "text/edn" => Ok(RequestBodyFormat::Edn),
                "application/json" | "text/json" => Ok(RequestBodyFormat::Json),
                b if b.ends_with("+json") => Ok(RequestBodyFormat::Json),
                "text/plain" | "application/octet-stream" => Ok(sniff_body_format(body)),
                _ => Err(format!(
                    "Unsupported Content-Type: '{trimmed}'. Expected 'application/edn' or 'application/json'"
                )),
            };
        }
    }

    Ok(sniff_body_format(body))
}

/// Builds an HTTP [`Response`] with `Content-Type` and `Vary: Accept, Content-Type` headers.
pub fn build_formatted_response(
    status: StatusCode,
    format: ResponseFormat,
    body: String,
) -> Response {
    (
        status,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static(format.content_type()),
            ),
            (
                header::VARY,
                HeaderValue::from_static("Accept, Content-Type"),
            ),
        ],
        body,
    )
        .into_response()
}

/// Escapes a string for embedding inside an EDN double-quoted string literal.
pub fn escape_edn_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

/// Escapes a string for embedding inside a JSON double-quoted string literal.
pub fn escape_json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

fn base_media_type(raw: &str) -> String {
    raw.split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

fn parse_accept_header(accept_raw: &str, allow_tabular: bool) -> Option<ResponseFormat> {
    let mut best: Option<(ResponseFormat, u8, f32)> = None;

    for item in accept_raw.split(',') {
        let mut parts = item.split(';');
        let Some(range_raw) = parts.next() else {
            continue;
        };
        let range = range_raw.trim().to_ascii_lowercase();
        if range.is_empty() {
            continue;
        }

        let mut q: f32 = 1.0;
        let mut valid_q = true;
        for param in parts {
            let Some((k, v)) = param.split_once('=') else {
                continue;
            };
            if k.trim().eq_ignore_ascii_case("q") {
                match v.trim().parse::<f32>() {
                    Ok(parsed) if parsed.is_finite() && (0.0..=1.0).contains(&parsed) => {
                        q = parsed;
                    }
                    _ => {
                        valid_q = false;
                        break;
                    }
                }
            }
        }

        if !valid_q || q <= 0.0 {
            continue;
        }

        let candidate = match range.as_str() {
            "application/edn" | "text/edn" => Some((ResponseFormat::Edn, 2u8)),
            "application/json" | "text/json" => Some((ResponseFormat::Json, 2u8)),
            "text/plain" if allow_tabular => Some((ResponseFormat::Tabular, 2u8)),
            // Wildcards (*/*, application/*) intentionally fall through to Step 3 / Step 4.
            _ => None,
        };

        if let Some((fmt, specificity)) = candidate {
            let replace = match best {
                None => true,
                Some((_, best_spec, best_q)) => {
                    q > best_q || ((q - best_q).abs() < f32::EPSILON && specificity > best_spec)
                }
            };
            if replace {
                best = Some((fmt, specificity, q));
            }
        }
    }

    best.map(|(fmt, _, _)| fmt)
}

fn sniff_body_format(body: &[u8]) -> RequestBodyFormat {
    let trimmed = body
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .map_or(&[][..], |idx| &body[idx..]);

    if trimmed.starts_with(b"[:") || trimmed.starts_with(b"{:") {
        return RequestBodyFormat::Edn;
    }
    if trimmed.starts_with(b"{\"") {
        return RequestBodyFormat::Json;
    }
    if let Some(after_brace) = trimmed.strip_prefix(b"{") {
        let next = after_brace
            .iter()
            .copied()
            .find(|b| !b.is_ascii_whitespace());
        if next == Some(b'"') {
            return RequestBodyFormat::Json;
        }
    }
    RequestBodyFormat::Edn
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    #[test]
    fn test_default_is_edn() {
        let headers = HeaderMap::new();
        assert_eq!(
            negotiate_format(&headers, None, false).unwrap(),
            ResponseFormat::Edn
        );
        assert_eq!(negotiate_header_format(&headers), ResponseFormat::Edn);
    }

    #[test]
    fn test_content_type_mirroring_all_verbs() {
        let mut json_headers = HeaderMap::new();
        json_headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert_eq!(
            negotiate_format(&json_headers, None, false).unwrap(),
            ResponseFormat::Json
        );

        json_headers.insert(header::ACCEPT, HeaderValue::from_static("*/*"));
        assert_eq!(
            negotiate_format(&json_headers, None, false).unwrap(),
            ResponseFormat::Json
        );

        let mut edn_headers = HeaderMap::new();
        edn_headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/edn; charset=utf-8"),
        );
        assert_eq!(
            negotiate_format(&edn_headers, None, false).unwrap(),
            ResponseFormat::Edn
        );
    }

    #[test]
    fn test_accept_overrides_content_type_permutations() {
        let mut h1 = HeaderMap::new();
        h1.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/edn"),
        );
        h1.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
        assert_eq!(
            negotiate_format(&h1, None, false).unwrap(),
            ResponseFormat::Json
        );

        let mut h2 = HeaderMap::new();
        h2.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        h2.insert(header::ACCEPT, HeaderValue::from_static("application/edn"));
        assert_eq!(
            negotiate_format(&h2, None, false).unwrap(),
            ResponseFormat::Edn
        );

        let mut h3 = HeaderMap::new();
        h3.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/json;q=0.5, application/edn;q=0.9"),
        );
        assert_eq!(
            negotiate_format(&h3, None, false).unwrap(),
            ResponseFormat::Edn
        );

        let mut h4 = HeaderMap::new();
        h4.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/json;q=0"),
        );
        assert_eq!(
            negotiate_format(&h4, None, false).unwrap(),
            ResponseFormat::Edn
        );
    }

    #[test]
    fn test_explicit_format_overrides_all_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );

        assert_eq!(
            negotiate_format(&headers, Some("tabular"), true).unwrap(),
            ResponseFormat::Tabular
        );
        assert!(negotiate_format(&headers, Some("tabular"), false).is_err());
        assert!(negotiate_format(&headers, Some("xml"), true).is_err());
    }

    #[test]
    fn test_vary_and_content_type_headers() {
        let resp = build_formatted_response(
            StatusCode::OK,
            ResponseFormat::Edn,
            "{:status :ok}".to_string(),
        );
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/edn"
        );
        assert_eq!(
            resp.headers().get(header::VARY).unwrap(),
            "Accept, Content-Type"
        );
    }
}
