// mesodb-server/src/handlers.rs

use super::*;
use axum::http::{HeaderValue, header};
use mesodb_core::{config::Config, db::MesoDb, schema::SchemaMap};
use serde_json::Value as JsonValue;
use tempfile::TempDir;

fn setup_test_state() -> (TempDir, Arc<AppState>) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("server_test.db");
    let db = Arc::new(MesoDb::open(db_path, SchemaMap::new(), Config::embedded()).unwrap());
    let state = AppState::with_default_config(db);
    (dir, state)
}

async fn extract_text(response: Response) -> (StatusCode, HeaderMap, String) {
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (status, headers, text)
}

async fn extract_json(response: Response) -> (StatusCode, JsonValue) {
    let (status, headers, text) = extract_text(response).await;
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let json: JsonValue = serde_json::from_str(&text).unwrap();
    (status, json)
}

fn json_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    h
}

fn edn_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/edn"),
    );
    h
}

#[tokio::test]
async fn test_server_handlers_end_to_end() {
    let (_dir, state) = setup_test_state();

    // 1. HEALTH & READY PROBES (Default EDN + Accept: application/json)
    let (h_status, h_hdrs, h_edn) =
        extract_text(handle_health(State(Arc::clone(&state)), HeaderMap::new()).await).await;
    assert_eq!(h_status, StatusCode::OK, "Health failed: {h_edn}");
    assert_eq!(h_hdrs.get(header::CONTENT_TYPE).unwrap(), "application/edn");
    assert_eq!(h_edn, r#"{:status "ok" :last-tx-id 0 :attribute-count 0}"#);

    let mut accept_json = HeaderMap::new();
    accept_json.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
    let (r_status, r_json) =
        extract_json(handle_ready(State(Arc::clone(&state)), accept_json.clone()).await).await;
    assert_eq!(r_status, StatusCode::OK, "Ready failed: {r_json}");
    assert_eq!(r_json["status"], "ok");
    assert_eq!(r_json["last_tx_id"], 0);
    assert_eq!(r_json["attribute_count"], 0);

    // 2. SCHEMA HANDLER (JSON + EDN)
    let schema_body = Bytes::from_static(
        br#"{
                "attributes": [
                    { "ident": ":user/email", "value_type": "String", "unique": "identity" },
                    { "ident": ":user/name", "value_type": "String" },
                    { "ident": ":user/age", "value_type": "Int64" }
                ]
            }"#,
    );
    let (s_status, s_json) =
        extract_json(handle_schema(State(Arc::clone(&state)), json_headers(), schema_body).await)
            .await;
    assert_eq!(s_status, StatusCode::OK, "JSON schema failed: {s_json}");
    assert_eq!(s_json["status"], "success");
    assert_eq!(s_json["attributes_added"], 3);

    let edn_schema_body = Bytes::from_static(
            br"[{:db/ident :user/tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}]",
        );
    let (es_status, _, es_edn) = extract_text(
        handle_schema(State(Arc::clone(&state)), edn_headers(), edn_schema_body).await,
    )
    .await;
    assert_eq!(es_status, StatusCode::OK, "EDN schema failed: {es_edn}");
    assert_eq!(es_edn, r#"{:status "success" :attributes-added 1}"#);

    // 3. TRANSACT HANDLER (JSON Structured TxOps + Native EDN)
    let tx_ops_body = Bytes::from_static(
        br#"{
                "ops": [
                    { "op": "add", "e": "alice", "ident": ":user/email", "v": "alice@example.com" },
                    { "op": "add", "e": "alice", "ident": ":user/name", "v": "Alice" },
                    { "op": "cas", "e": "alice", "ident": ":user/age", "old_v": null, "new_v": 30 }
                ]
            }"#,
    );
    let (tx_status, tx_json) =
        extract_json(handle_transact(State(Arc::clone(&state)), json_headers(), tx_ops_body).await)
            .await;
    assert_eq!(tx_status, StatusCode::OK, "JSON transact failed: {tx_json}");
    assert_eq!(tx_json["datom_count"], 3);
    assert_eq!(tx_json["datoms_written"], 3);
    let alice_id = tx_json["tempids"]["alice"].as_u64().unwrap();
    assert!(alice_id >= 1_000_000);

    let edn_tx_body = Bytes::from_static(
        br#"[{:db/id 2 :user/email "bob@example.com" :user/name "Bob" :user/age 40}]"#,
    );
    let (etx_status, _, etx_edn) =
        extract_text(handle_transact(State(Arc::clone(&state)), edn_headers(), edn_tx_body).await)
            .await;
    assert_eq!(etx_status, StatusCode::OK, "EDN transact failed: {etx_edn}");
    assert!(etx_edn.contains(":datom-count 3"));

    // 4. QUERY HANDLER (JSON, EDN, and Tabular)
    let q_json_body = Bytes::from_static(
        br#"{"query": "[:find ?n ?a :where [?e :user/name ?n] [?e :user/age ?a]]"}"#,
    );
    let (qj_status, qj_val) = extract_json(
        handle_query(
            State(Arc::clone(&state)),
            json_headers(),
            q_json_body.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(qj_status, StatusCode::OK, "JSON query failed: {qj_val}");
    let arr = qj_val.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert!(arr.iter().any(|r| r["n"] == "Alice" && r["a"] == 30));
    assert!(arr.iter().any(|r| r["n"] == "Bob" && r["a"] == 40));

    let q_edn_body = Bytes::from_static(
            br#"{:query "[:find ?n ?a :in $ ?min :where [?e :user/name ?n] [?e :user/age ?a] [(> ?a ?min)]]" :inputs [35]}"#,
        );
    let (qe_status, qe_hdrs, qe_str) =
        extract_text(handle_query(State(Arc::clone(&state)), edn_headers(), q_edn_body).await)
            .await;
    assert_eq!(qe_status, StatusCode::OK, "EDN query failed: {qe_str}");
    assert_eq!(
        qe_hdrs.get(header::CONTENT_TYPE).unwrap(),
        "application/edn"
    );
    assert!(qe_str.contains(r#":n "Bob""#));
    assert!(!qe_str.contains("Alice"));

    let q_tab_body = Bytes::from_static(
            br#"{"query": "[:find ?n ?a :where [?e :user/name ?n] [?e :user/age ?a]]", "format": "tabular"}"#,
        );
    let (qt_status, qt_hdrs, qt_str) =
        extract_text(handle_query(State(Arc::clone(&state)), json_headers(), q_tab_body).await)
            .await;
    assert_eq!(qt_status, StatusCode::OK, "Tabular query failed: {qt_str}");
    assert_eq!(
        qt_hdrs.get(header::CONTENT_TYPE).unwrap(),
        "text/plain; charset=utf-8"
    );
    assert!(qt_str.contains("┌"));
    assert!(qt_str.contains("│ Alice │ 30 │"));
    assert!(qt_str.contains("│ Bob   │ 40 │"));
    assert!(qt_str.contains("(2 rows)"));

    // 5. EXPLAIN HANDLER
    let (ex_status, ex_json) = extract_json(
        handle_explain(
            State(Arc::clone(&state)),
            json_headers(),
            q_json_body.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(ex_status, StatusCode::OK, "Explain failed: {ex_json}");
    assert_ne!(ex_json["plan"].as_str().unwrap(), "");

    // 6. SPECULATIVE `/with` HANDLER (Zero mutation to live DB!)
    let tx_before_with = state.health_snapshot().0;
    let with_body = Bytes::from_static(
        br#"{
                "ops": [
                    { "op": "add", "e": "charlie", "ident": ":user/name", "v": "Charlie" },
                    { "op": "add", "e": "charlie", "ident": ":user/age", "v": 25 }
                ],
                "query": "[:find (count ?e) . :where [?e :user/name ?n]]"
            }"#,
    );
    let (w_status, w_json) =
        extract_json(handle_with(State(Arc::clone(&state)), json_headers(), with_body).await).await;
    assert_eq!(
        w_status,
        StatusCode::OK,
        "Speculative /with failed: {w_json}"
    );
    assert_eq!(w_json, 3);

    // Verify live DB still has only 2 users and identical last_tx_id
    assert_eq!(state.health_snapshot().0, tx_before_with);
    let (_, live_count) = extract_json(
        handle_query(
            State(Arc::clone(&state)),
            json_headers(),
            Bytes::from_static(br#"{"query": "[:find (count ?e) . :where [?e :user/name ?n]]"}"#),
        )
        .await,
    )
    .await;
    assert_eq!(live_count, 2);

    // 7. FLUSH & COMPACT HANDLERS
    let (fl_status, _, fl_edn) =
        extract_text(handle_flush(State(Arc::clone(&state)), HeaderMap::new()).await).await;
    assert_eq!(fl_status, StatusCode::OK, "Flush failed: {fl_edn}");
    assert_eq!(fl_edn, r#"{:status "flushed"}"#);

    let (cp_status, cp_json) =
        extract_json(handle_compact(State(Arc::clone(&state)), accept_json).await).await;
    assert_eq!(cp_status, StatusCode::OK, "Compact failed: {cp_json}");
    assert_eq!(cp_json["status"], "compacted");

    // 8. EVICT ENTITY HANDLER (`DELETE /api/v1/entities/{id}`)
    let (bad_ev_status, _, bad_ev_edn) = extract_text(
        handle_evict_entity(
            State(Arc::clone(&state)),
            HeaderMap::new(),
            Path("not-a-number".to_string()),
        )
        .await,
    )
    .await;
    assert_eq!(bad_ev_status, StatusCode::BAD_REQUEST);
    assert!(bad_ev_edn.contains(":error"));

    let (ev_status, ev_json) = extract_json(
        handle_evict_entity(
            State(Arc::clone(&state)),
            json_headers(),
            Path("2".to_string()),
        )
        .await,
    )
    .await;
    assert_eq!(ev_status, StatusCode::OK, "Evict failed: {ev_json}");
    assert_eq!(ev_json["status"], "evicted");
    assert_eq!(ev_json["entity_id"], 2);

    let (_, remaining) = extract_json(
        handle_query(
            State(Arc::clone(&state)),
            json_headers(),
            Bytes::from_static(br#"{"query": "[:find [?n ...] :where [?e :user/name ?n]]"}"#),
        )
        .await,
    )
    .await;
    assert_eq!(remaining, serde_json::json!(["Alice"]));

    state.db.shutdown().await.unwrap();
}
