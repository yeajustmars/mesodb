// mesodb-server/src/negotiate.rs

use super::*;
use axum::http::HeaderValue;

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
