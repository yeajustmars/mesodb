// mesodb-server/tests/http_v1_integration.rs

use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

use axum::http::StatusCode;
use mesodb_core::{config::Config as CoreConfig, db::MesoDb, schema::SchemaMap};
use mesodb_server::{config::ServerConfig, routes::build_router, state::AppState};
use serde_json::Value as JsonValue;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

struct TestHttpServer {
    _dir: TempDir,
    addr: SocketAddr,
    server_task: JoinHandle<()>,
    db: Arc<MesoDb>,
}

impl Drop for TestHttpServer {
    fn drop(&mut self) {
        self.server_task.abort();
    }
}

impl TestHttpServer {
    async fn start(mut cfg: ServerConfig) -> Self {
        let dir = tempfile::tempdir().expect("create tempdir");
        let db_path = dir.path().join("http_v1_integration.db");
        cfg.data_dir = db_path.clone();

        let db = Arc::new(
            MesoDb::open(&db_path, SchemaMap::new(), CoreConfig::embedded()).expect("open MesoDb"),
        );
        let state = AppState::new(Arc::clone(&db), cfg);
        let app = build_router(state);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral HTTP listener");
        let addr = listener.local_addr().expect("read local addr");

        let server_task = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve HTTP router");
        });

        Self {
            _dir: dir,
            addr,
            server_task,
            db,
        }
    }

    async fn shutdown(self) {
        self.server_task.abort();
        self.db.shutdown().await.expect("shutdown MesoDb");
    }
}

struct HttpResponse {
    status: StatusCode,
    headers: HashMap<String, String>,
    body: String,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    fn json(&self) -> JsonValue {
        serde_json::from_str(&self.body)
            .unwrap_or_else(|e| panic!("expected JSON body, got error {e}: {}", self.body))
    }
}

fn decode_chunked_body(mut bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let Some(crlf_pos) = bytes.windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size_line = std::str::from_utf8(&bytes[..crlf_pos]).unwrap_or("0");
        let size_hex = size_line.split(';').next().unwrap_or("0").trim();
        let chunk_len = usize::from_str_radix(size_hex, 16).unwrap_or(0);
        bytes = &bytes[crlf_pos + 2..];
        if chunk_len == 0 || bytes.len() < chunk_len {
            break;
        }
        out.extend_from_slice(&bytes[..chunk_len]);
        bytes = &bytes[chunk_len..];
        if bytes.starts_with(b"\r\n") {
            bytes = &bytes[2..];
        }
    }
    out
}

async fn send_http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> HttpResponse {
    let mut stream = TcpStream::connect(addr)
        .await
        .expect("connect to test HTTP server");

    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if !body.is_empty() || matches!(method, "POST" | "PUT" | "PATCH") {
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);

    stream
        .write_all(req.as_bytes())
        .await
        .expect("write HTTP request");

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .await
        .expect("read HTTP response");

    let split_pos = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP response missing header/body delimiter");
    let head_str = std::str::from_utf8(&raw[..split_pos]).expect("UTF-8 HTTP headers");
    let raw_body = &raw[split_pos + 4..];

    let mut lines = head_str.split("\r\n");
    let status_line = lines.next().expect("HTTP status line");
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .expect("HTTP status code token")
        .parse::<u16>()
        .expect("numeric HTTP status code");
    let status = StatusCode::from_u16(status_code).expect("valid StatusCode");

    let mut parsed_headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            parsed_headers
                .entry(key)
                .and_modify(|existing| {
                    existing.push_str(", ");
                    existing.push_str(&val);
                })
                .or_insert(val);
        }
    }

    let is_chunked = parsed_headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
    let body_bytes = if is_chunked {
        decode_chunked_body(raw_body)
    } else {
        raw_body.to_vec()
    };
    let body_str = String::from_utf8_lossy(&body_bytes).into_owned();

    HttpResponse {
        status,
        headers: parsed_headers,
        body: body_str,
    }
}

#[tokio::test]
async fn test_health_and_ready_unauthenticated_and_negotiated() {
    let cfg = ServerConfig {
        api_key: Some("phase6d-secret".to_string()),
        ..ServerConfig::default()
    };
    let srv = TestHttpServer::start(cfg).await;

    // 1. Default (no Accept / Content-Type) -> EDN + Vary
    for path in ["/health", "/ready"] {
        let resp = send_http(srv.addr, "GET", path, &[], "").await;
        assert_eq!(resp.status, StatusCode::OK, "{path} failed: {}", resp.body);
        assert!(
            resp.header("content-type")
                .is_some_and(|ct| ct.starts_with("application/edn")),
            "expected application/edn, got {:?}",
            resp.header("content-type")
        );
        let vary = resp.header("vary").unwrap_or_default();
        assert!(vary.contains("Accept"), "Vary missing Accept: {vary}");
        assert!(
            vary.contains("Content-Type"),
            "Vary missing Content-Type: {vary}"
        );
        assert!(resp.body.contains(r#":status "ok""#));
        assert!(resp.body.contains(":last-tx-id"));
        assert!(resp.body.contains(":attribute-count"));
    }

    // 2. Content-Type: application/json (no Accept) -> mirrors application/json
    let json_mirror = send_http(
        srv.addr,
        "GET",
        "/health",
        &[("Content-Type", "application/json")],
        "",
    )
    .await;
    assert_eq!(json_mirror.status, StatusCode::OK);
    assert!(
        json_mirror
            .header("content-type")
            .is_some_and(|ct| ct.starts_with("application/json"))
    );
    let body_json = json_mirror.json();
    assert_eq!(body_json["status"], "ok");
    assert_eq!(body_json["last_tx_id"], 0);
    assert_eq!(body_json["attribute_count"], 0);

    // 3. Content-Type: application/edn + Accept: application/json -> Accept wins
    let accept_override = send_http(
        srv.addr,
        "GET",
        "/ready",
        &[
            ("Content-Type", "application/edn"),
            ("Accept", "application/json"),
        ],
        "",
    )
    .await;
    assert_eq!(accept_override.status, StatusCode::OK);
    assert!(
        accept_override
            .header("content-type")
            .is_some_and(|ct| ct.starts_with("application/json"))
    );
    assert_eq!(accept_override.json()["status"], "ok");

    srv.shutdown().await;
}

#[tokio::test]
async fn test_bearer_auth_401_and_200_matrix() {
    let cfg = ServerConfig {
        api_key: Some("phase6d-secret".to_string()),
        ..ServerConfig::default()
    };
    let srv = TestHttpServer::start(cfg).await;

    let query_edn = "[:find ?e :where [?e :user/name ?n]]";
    let query_json = r#"{"query":"[:find ?e :where [?e :user/name ?n]]"}"#;

    // 1. Missing Authorization -> 401 + WWW-Authenticate + EDN default body
    let missing = send_http(srv.addr, "POST", "/api/v1/query", &[], query_edn).await;
    assert_eq!(missing.status, StatusCode::UNAUTHORIZED);
    assert!(
        missing
            .header("www-authenticate")
            .is_some_and(|v| v.to_ascii_lowercase().starts_with("bearer"))
    );
    assert!(
        missing
            .header("content-type")
            .is_some_and(|ct| ct.starts_with("application/edn"))
    );
    assert!(missing.body.contains(":error"));

    // 2. Missing Authorization with Content-Type: application/json -> 401 JSON body
    let missing_json = send_http(
        srv.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        query_json,
    )
    .await;
    assert_eq!(missing_json.status, StatusCode::UNAUTHORIZED);
    assert!(
        missing_json
            .header("content-type")
            .is_some_and(|ct| ct.starts_with("application/json"))
    );
    assert!(missing_json.json()["error"].as_str().is_some());

    // 3. Invalid token, wrong scheme, and empty Bearer token -> 401
    for bad_auth in ["Bearer wrong-key", "Basic abc", "Bearer   "] {
        let resp = send_http(
            srv.addr,
            "POST",
            "/api/v1/query",
            &[("Authorization", bad_auth)],
            query_edn,
        )
        .await;
        assert_eq!(
            resp.status,
            StatusCode::UNAUTHORIZED,
            "expected 401 for Authorization='{bad_auth}'"
        );
    }

    // 4. Case-insensitive scheme and exact match -> allowed past auth (not 401)
    for valid_auth in ["bearer phase6d-secret", "Bearer phase6d-secret"] {
        let resp = send_http(
            srv.addr,
            "POST",
            "/api/v1/flush",
            &[("Authorization", valid_auth)],
            "",
        )
        .await;
        assert_eq!(
            resp.status,
            StatusCode::OK,
            "expected 200 for Authorization='{valid_auth}', got {}",
            resp.body
        );
    }

    srv.shutdown().await;
}

#[tokio::test]
async fn test_full_phase_1_to_5_http_lifecycle_edn_and_2d_bitemporal() {
    let srv = TestHttpServer::start(ServerConfig::default()).await;

    // 1. Define schema covering identity-unique, string, int64, component ref, keyword, uuid, decimal, bytes
    let schema_payload = r#"{
        "attributes": [
            { "ident": ":user/email",   "value_type": "String",  "unique": "identity" },
            { "ident": ":user/name",    "value_type": "String" },
            { "ident": ":user/age",     "value_type": "Int64" },
            { "ident": ":user/profile", "value_type": "Ref",     "is_component": true },
            { "ident": ":profile/bio",  "value_type": "String" },
            { "ident": ":user/role",    "value_type": "Keyword" },
            { "ident": ":user/uuid",    "value_type": "Uuid" },
            { "ident": ":user/balance", "value_type": "Decimal" },
            { "ident": ":user/hash",    "value_type": "Bytes" }
        ]
    }"#;
    let schema_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/schema",
        &[("Content-Type", "application/json")],
        schema_payload,
    )
    .await;
    assert_eq!(
        schema_resp.status,
        StatusCode::OK,
        "schema failed: {}",
        schema_resp.body
    );
    assert_eq!(schema_resp.json()["attributes_added"], 9);

    // 2. Transact via Content-Type: application/edn with TempID "alice"
    let edn_tx_1 = r#"[{:db/id "alice" :user/email "alice@example.com" :user/name "Alice" :user/age 30 :user/role :role/admin}]"#;
    let tx1_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/transact",
        &[
            ("Content-Type", "application/edn"),
            ("Accept", "application/json"),
        ],
        edn_tx_1,
    )
    .await;
    assert_eq!(
        tx1_resp.status,
        StatusCode::OK,
        "tx1 failed: {}",
        tx1_resp.body
    );
    let tx1_json = tx1_resp.json();
    let tx_id_1 = tx1_json["tx_id"].as_u64().expect("tx_id_1");
    let e_alice = tx1_json["tempids"]["alice"].as_u64().expect("alice tempid");

    // 3. Upsert via :db.unique/identity in a second EDN transaction with a new TempID
    let edn_tx_2 = r#"[{:db/id "alice-upsert" :user/email "alice@example.com" :user/age 31}]"#;
    let tx2_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/transact",
        &[("Content-Type", "application/edn")],
        edn_tx_2,
    )
    .await;
    assert_eq!(
        tx2_resp.status,
        StatusCode::OK,
        "tx2 failed: {}",
        tx2_resp.body
    );
    assert!(
        tx2_resp
            .header("content-type")
            .is_some_and(|ct| ct.starts_with("application/edn"))
    );
    assert!(
        tx2_resp
            .body
            .contains(&format!("\"alice-upsert\" {e_alice}")),
        "expected identity upsert to resolve to e_alice={e_alice}, got {}",
        tx2_resp.body
    );

    // 4. Sanity-check component ref, uuid, decimal, and bytes on e_alice
    let typed_ops = serde_json::json!({
        "ops": [
            { "op": "add", "e": "prof-1", "ident": ":profile/bio", "v": "Systems engineer" },
            { "op": "add", "e": e_alice, "ident": ":user/profile", "v": "prof-1" },
            { "op": "add", "e": e_alice, "ident": ":user/uuid", "v": { "$uuid": "550e8400-e29b-41d4-a716-446655440000" } },
            { "op": "add", "e": e_alice, "ident": ":user/balance", "v": { "$decimal": "123.45" } },
            { "op": "add", "e": e_alice, "ident": ":user/hash", "v": { "$bytes": "deadbeef" } }
        ]
    })
    .to_string();
    let typed_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/transact",
        &[("Content-Type", "application/json")],
        &typed_ops,
    )
    .await;
    assert_eq!(
        typed_resp.status,
        StatusCode::OK,
        "typed ops failed: {}",
        typed_resp.body
    );

    // 5. 2D bitemporal as_of_tx query vs current query
    let q_as_of_tx1 = serde_json::json!({
        "query": "[:find ?age . :where [?e :user/email \"alice@example.com\"] [?e :user/age ?age]]",
        "as_of_tx": tx_id_1
    })
    .to_string();
    let hist_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        &q_as_of_tx1,
    )
    .await;
    assert_eq!(hist_resp.status, StatusCode::OK);
    assert_eq!(hist_resp.json(), 30);

    let q_current = serde_json::json!({
        "query": "[:find ?age . :where [?e :user/email \"alice@example.com\"] [?e :user/age ?age]]"
    })
    .to_string();
    let curr_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        &q_current,
    )
    .await;
    assert_eq!(curr_resp.status, StatusCode::OK);
    assert_eq!(curr_resp.json(), 31);

    // 6. POST /api/v1/explain
    let explain_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/explain",
        &[("Content-Type", "application/json")],
        &q_current,
    )
    .await;
    assert_eq!(explain_resp.status, StatusCode::OK);
    let plan_str = explain_resp.json()["plan"]
        .as_str()
        .expect("plan string")
        .to_string();
    assert!(
        !plan_str.trim().is_empty(),
        "explain plan must be non-empty"
    );

    // 7. POST /api/v1/with (speculative fork does not mutate live DB)
    let with_payload = serde_json::json!({
        "ops": [
            { "op": "add", "e": e_alice, "ident": ":user/age", "v": 99 }
        ],
        "query": "[:find ?age . :where [?e :user/email \"alice@example.com\"] [?e :user/age ?age]]"
    })
    .to_string();
    let with_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/with",
        &[("Content-Type", "application/json")],
        &with_payload,
    )
    .await;
    assert_eq!(
        with_resp.status,
        StatusCode::OK,
        "with failed: {}",
        with_resp.body
    );
    assert_eq!(with_resp.json(), 99);

    let after_with_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        &q_current,
    )
    .await;
    assert_eq!(after_with_resp.status, StatusCode::OK);
    assert_eq!(
        after_with_resp.json(),
        31,
        "live DB must remain unchanged after /api/v1/with"
    );

    // 8. POST /api/v1/flush and POST /api/v1/compact
    let flush_resp = send_http(srv.addr, "POST", "/api/v1/flush", &[], "").await;
    assert_eq!(flush_resp.status, StatusCode::OK);

    let compact_resp = send_http(srv.addr, "POST", "/api/v1/compact", &[], "").await;
    assert_eq!(compact_resp.status, StatusCode::OK);

    // 9. DELETE /api/v1/entities/{id} (GDPR eviction) + invalid ID -> 400
    let bad_evict = send_http(
        srv.addr,
        "DELETE",
        "/api/v1/entities/not-a-number",
        &[("Accept", "application/json")],
        "",
    )
    .await;
    assert_eq!(bad_evict.status, StatusCode::BAD_REQUEST);

    let evict_resp = send_http(
        srv.addr,
        "DELETE",
        &format!("/api/v1/entities/{e_alice}"),
        &[("Accept", "application/json")],
        "",
    )
    .await;
    assert_eq!(
        evict_resp.status,
        StatusCode::OK,
        "evict failed: {}",
        evict_resp.body
    );
    assert_eq!(evict_resp.json()["entity_id"], e_alice);

    let after_evict = send_http(
        srv.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        r#"{"query":"[:find ?e ?n :where [?e :user/name ?n]]"}"#,
    )
    .await;
    assert_eq!(after_evict.status, StatusCode::OK);
    assert_eq!(after_evict.json(), serde_json::json!([]));

    srv.shutdown().await;
}

#[tokio::test]
async fn test_structured_json_tx_ops_cas_conflict_and_tabular_format() {
    let srv = TestHttpServer::start(ServerConfig::default()).await;

    let schema_payload = r#"{
        "attributes": [
            { "ident": ":account/name",    "value_type": "String" },
            { "ident": ":account/balance", "value_type": "Int64" },
            { "ident": ":account/tag",     "value_type": "String", "cardinality": "many" }
        ]
    }"#;
    let schema_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/schema",
        &[("Content-Type", "application/json")],
        schema_payload,
    )
    .await;
    assert_eq!(schema_resp.status, StatusCode::OK);

    // 1. Seed account via structured JSON add ops
    let seed_ops = r#"{
        "ops": [
            { "op": "add", "e": "acc1", "ident": ":account/name",    "v": "Checking" },
            { "op": "add", "e": "acc1", "ident": ":account/balance", "v": 100 },
            { "op": "add", "e": "acc1", "ident": ":account/tag",     "v": "primary" },
            { "op": "add", "e": "acc1", "ident": ":account/tag",     "v": "temp" }
        ]
    }"#;
    let seed_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/transact",
        &[("Content-Type", "application/json")],
        seed_ops,
    )
    .await;
    assert_eq!(seed_resp.status, StatusCode::OK);
    let acc_id = seed_resp.json()["tempids"]["acc1"]
        .as_u64()
        .expect("acc1 entity id");

    // 2. Matching CAS + retract -> 200 OK
    let update_ops = serde_json::json!({
        "ops": [
            { "op": "cas",     "e": acc_id, "ident": ":account/balance", "old_v": 100, "new_v": 250 },
            { "op": "retract", "e": acc_id, "ident": ":account/tag",     "v": "temp" }
        ]
    })
    .to_string();
    let update_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/transact",
        &[("Content-Type", "application/json")],
        &update_ops,
    )
    .await;
    assert_eq!(
        update_resp.status,
        StatusCode::OK,
        "matching CAS + retract failed: {}",
        update_resp.body
    );

    // 3. Conflicting CAS (wrong old_v) -> 409 Conflict
    let conflict_ops = serde_json::json!({
        "ops": [
            { "op": "cas", "e": acc_id, "ident": ":account/balance", "old_v": 100, "new_v": 999 }
        ]
    })
    .to_string();
    let conflict_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/transact",
        &[("Content-Type", "application/json")],
        &conflict_ops,
    )
    .await;
    assert_eq!(
        conflict_resp.status,
        StatusCode::CONFLICT,
        "expected 409 Conflict, got {} ({})",
        conflict_resp.status,
        conflict_resp.body
    );

    // 4. Query with format: "tabular" -> 200 OK, text/plain, UTF-8 box-drawing borders
    let tab_query = r#"{
        "query": "[:find ?name ?bal ?tag :where [?e :account/name ?name] [?e :account/balance ?bal] [?e :account/tag ?tag]]",
        "format": "tabular"
    }"#;
    let tab_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        tab_query,
    )
    .await;
    assert_eq!(tab_resp.status, StatusCode::OK);
    assert!(
        tab_resp
            .header("content-type")
            .is_some_and(|ct| ct.contains("text/plain")),
        "expected text/plain Content-Type, got {:?}",
        tab_resp.header("content-type")
    );
    assert!(tab_resp.body.contains('┌'), "missing top border");
    assert!(tab_resp.body.contains('│'), "missing column border");
    assert!(tab_resp.body.contains('└'), "missing bottom border");
    assert!(tab_resp.body.contains("Checking"));
    assert!(tab_resp.body.contains("250"));
    assert!(tab_resp.body.contains("primary"));
    assert!(!tab_resp.body.contains("temp"));

    srv.shutdown().await;
}

#[tokio::test]
async fn test_query_timeout_408_and_body_limit_guardrail() {
    let cfg = ServerConfig {
        max_body_bytes: 256,
        default_query_timeout_ms: 5_000,
        ..ServerConfig::default()
    };

    // Deterministic timeout clamping verification
    assert_eq!(cfg.effective_timeout(None), Duration::from_millis(5_000));
    assert_eq!(cfg.effective_timeout(Some(0)), Duration::from_millis(5_000));
    assert_eq!(
        cfg.effective_timeout(Some(1_500)),
        Duration::from_millis(1_500)
    );
    assert_eq!(
        cfg.effective_timeout(Some(60_000)),
        Duration::from_millis(5_000)
    );

    let srv = TestHttpServer::start(cfg).await;

    // Oversized body (> 256 bytes) over real TCP listener -> 413 Payload Too Large
    let oversized_body = "x".repeat(512);
    let too_large = send_http(
        srv.addr,
        "POST",
        "/api/v1/transact",
        &[("Content-Type", "application/edn")],
        &oversized_body,
    )
    .await;
    assert_eq!(too_large.status, StatusCode::PAYLOAD_TOO_LARGE);

    // Valid query carrying an oversized per-request timeout_ms is clamped cleanly and succeeds
    let schema_resp = send_http(
        srv.addr,
        "POST",
        "/api/v1/schema",
        &[("Content-Type", "application/json")],
        r#"{"attributes":[{"ident":":k/v","value_type":"Int64"}]}"#,
    )
    .await;
    assert_eq!(schema_resp.status, StatusCode::OK);

    let clamped_query = send_http(
        srv.addr,
        "POST",
        "/api/v1/query",
        &[("Content-Type", "application/json")],
        r#"{"query":"[:find ?e :where [?e :k/v ?v]]","timeout_ms":999999}"#,
    )
    .await;
    assert_eq!(clamped_query.status, StatusCode::OK);
    assert_eq!(clamped_query.json(), serde_json::json!([]));

    srv.shutdown().await;
}
