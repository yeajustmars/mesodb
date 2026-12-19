// mesodb-server/src/routes.rs

use super::*;
use crate::config::ServerConfig;
use mesodb_core::{config::Config, db::MesoDb, schema::SchemaMap};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

async fn send_raw_http(addr: std::net::SocketAddr, raw_req: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(raw_req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    String::from_utf8_lossy(&buf).into_owned()
}

#[tokio::test]
async fn test_router_probes_auth_and_body_limit() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("routes_test.db");
    let db = Arc::new(MesoDb::open(&db_path, SchemaMap::new(), Config::embedded()).unwrap());

    let cfg = ServerConfig {
        api_key: Some("secret-token".to_string()),
        max_body_bytes: 128,
        ..ServerConfig::default()
    };
    let state = AppState::new(Arc::clone(&db), cfg);
    let app = build_router(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // 1. /health succeeds WITHOUT Authorization header
    let health_resp = send_raw_http(
        addr,
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(health_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(health_resp.contains("{:status \"ok\""));

    // 2. Protected route without token returns 401 Unauthorized + WWW-Authenticate
    let unauth_resp = send_raw_http(
            addr,
            "POST /api/v1/flush HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await;
    assert!(unauth_resp.starts_with("HTTP/1.1 401 Unauthorized"));
    assert!(
        unauth_resp
            .to_ascii_lowercase()
            .contains("www-authenticate: bearer")
    );

    // 3. Protected route WITH valid Bearer token succeeds
    let auth_resp = send_raw_http(
            addr,
            "POST /api/v1/flush HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret-token\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await;
    assert!(auth_resp.starts_with("HTTP/1.1 200 OK"));
    assert!(auth_resp.contains("{:status \"flushed\"}"));

    // 4. Oversized payload (> 128 bytes) triggers 413 Payload Too Large
    let big_body = "a".repeat(256);
    let req_413 = format!(
        "POST /api/v1/transact HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret-token\r\nContent-Type: application/edn\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        big_body.len(),
        big_body
    );
    let too_large_resp = send_raw_http(addr, &req_413).await;
    assert!(too_large_resp.starts_with("HTTP/1.1 413 Payload Too Large"));

    server_task.abort();
    db.shutdown().await.unwrap();
}
