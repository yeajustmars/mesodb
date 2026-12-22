// mesodb-server/tests/schema_idempotency_integration.rs

use std::sync::Arc;

use arrow::{
    array::{Int64Array, StringArray, UInt64Array},
    record_batch::RecordBatch,
};
use arrow_flight::{
    Action, FlightData, FlightDescriptor, Ticket, decode::FlightRecordBatchStream,
    encode::FlightDataEncoderBuilder, error::FlightError,
    flight_service_client::FlightServiceClient, flight_service_server::FlightServiceServer,
};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
};
use futures::{Stream, StreamExt, TryStreamExt};
use mesodb_core::{
    db::MesoDb, schema::SchemaMap, transactor::Fact, types::Value, wire::WireBatchBuilder,
};
use mesodb_server::{
    config::ServerConfig,
    flight::{FlightQueryTicket, MesoFlightServer},
    handlers::{handle_health, handle_query, handle_schema, handle_transact},
    state::AppState,
};
use serde_json::Value as JsonValue;
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Streaming,
    transport::{Channel, Endpoint, Server},
};

struct TestHybridServerEnv {
    _dir: TempDir,
    state: Arc<AppState>,
    flight_handle: JoinHandle<()>,
    flight_client: FlightServiceClient<Channel>,
}

impl Drop for TestHybridServerEnv {
    fn drop(&mut self) {
        self.flight_handle.abort();
    }
}

impl TestHybridServerEnv {
    async fn start() -> Self {
        let dir = tempfile::tempdir().expect("create tempdir");
        let db_path = dir.path().join("schema_idempotency_server.db");
        let cfg = ServerConfig {
            data_dir: db_path.clone(),
            ..ServerConfig::default()
        };

        let db = Arc::new(
            MesoDb::open(&db_path, SchemaMap::new(), cfg.to_core_config()).expect("open MesoDb"),
        );
        let state = AppState::new(Arc::clone(&db), cfg);
        let flight_service = MesoFlightServer::from_state(Arc::clone(&state));

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral Flight listener");
        let addr = listener.local_addr().expect("read local addr");
        let incoming = TcpListenerStream::new(listener).map_ok(|socket| {
            let _ = socket.set_nodelay(true);
            socket
        });

        let flight_handle = tokio::spawn(async move {
            Server::builder()
                .tcp_nodelay(true)
                .add_service(FlightServiceServer::new(flight_service))
                .serve_with_incoming(incoming)
                .await
                .expect("serve Flight gRPC");
        });

        let endpoint = Endpoint::new(format!("http://{addr}"))
            .expect("valid Flight endpoint")
            .tcp_nodelay(true);

        let mut channel = None;
        let mut last_err = None;
        for _ in 0..40 {
            match endpoint.connect().await {
                Ok(ch) => {
                    channel = Some(ch);
                    break;
                }
                Err(e) => {
                    last_err = Some(e);
                    tokio::time::sleep(tokio::time::Duration::from_millis(5)).await;
                }
            }
        }

        let flight_client = FlightServiceClient::new(
            channel.unwrap_or_else(|| panic!("failed to connect test Flight client: {last_err:?}")),
        );

        Self {
            _dir: dir,
            state,
            flight_handle,
            flight_client,
        }
    }

    async fn shutdown(self) {
        self.flight_handle.abort();
        self.state.db.shutdown().await.expect("shutdown MesoDb");
    }
}

fn json_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    h.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
    h
}

fn edn_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/edn"),
    );
    h.insert(header::ACCEPT, HeaderValue::from_static("application/edn"));
    h
}

fn accept_json_only() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
    h
}

async fn extract_text(response: Response) -> (StatusCode, HeaderMap, String) {
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read response body");
    let text = String::from_utf8(bytes.to_vec()).expect("valid UTF-8 body");
    (status, headers, text)
}

async fn extract_json(response: Response) -> (StatusCode, JsonValue) {
    let (status, headers, text) = extract_text(response).await;
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let json: JsonValue = serde_json::from_str(&text).expect("valid JSON response");
    (status, json)
}

fn encode_batches(batches: Vec<RecordBatch>) -> impl Stream<Item = FlightData> + Send + 'static {
    let batch_stream = futures::stream::iter(batches.into_iter().map(Ok));
    FlightDataEncoderBuilder::new()
        .build(batch_stream)
        .map(|res| res.expect("Flight encoding failed"))
}

async fn decode_batches(stream: Streaming<FlightData>) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    let mut decoder = FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|e| FlightError::Tonic(Box::new(e))),
    );
    while let Some(batch) = decoder.next().await {
        out.push(batch.expect("decode Arrow RecordBatch"));
    }
    out
}

#[tokio::test]
async fn test_rest_schema_idempotency_json_and_edn_content_negotiation() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("rest_schema.db");
    let db = Arc::new(
        MesoDb::open(&db_path, SchemaMap::new(), mesodb_core::Config::embedded()).unwrap(),
    );
    let state = AppState::with_default_config(Arc::clone(&db));

    // Initial /health == 0 attributes
    let (h0_status, h0_json) =
        extract_json(handle_health(State(Arc::clone(&state)), accept_json_only()).await).await;
    assert_eq!(h0_status, StatusCode::OK);
    assert_eq!(h0_json["attribute_count"], 0);
    assert_eq!(h0_json["last_tx_id"], 0);

    let json_23_payload = serde_json::json!({
        "attributes": [
            { "ident": ":symbol/fqsn", "value_type": "String", "unique": "identity" },
            { "ident": ":symbol/name", "value_type": "String" },
            { "ident": ":symbol/kind", "value_type": "Keyword" },
            { "ident": ":symbol/visibility", "value_type": "Keyword" },
            { "ident": ":symbol/doc", "value_type": "String" },
            { "ident": ":symbol/defined-in", "value_type": "Ref" },
            { "ident": ":symbol/parent", "value_type": "Ref" },
            { "ident": ":symbol/calls", "value_type": "Ref", "cardinality": "many" },
            { "ident": ":symbol/references", "value_type": "Ref", "cardinality": "many" },
            { "ident": ":symbol/implements", "value_type": "Ref", "cardinality": "many" },
            { "ident": ":symbol/line-start", "value_type": "Int64" },
            { "ident": ":symbol/line-end", "value_type": "Int64" },
            { "ident": ":symbol/col-start", "value_type": "Int64" },
            { "ident": ":symbol/col-end", "value_type": "Int64" },
            { "ident": ":symbol/is-async", "value_type": "Boolean" },
            { "ident": ":symbol/is-unsafe", "value_type": "Boolean" },
            { "ident": ":symbol/tag", "value_type": "Keyword", "cardinality": "many" },
            { "ident": ":file/path", "value_type": "String", "unique": "identity" },
            { "ident": ":file/hash", "value_type": "String", "unique": "value" },
            { "ident": ":file/language", "value_type": "Keyword" },
            { "ident": ":file/contains", "value_type": "Ref", "cardinality": "many", "is_component": true },
            { "ident": ":module/fqmn", "value_type": "String", "unique": "identity" },
            { "ident": ":index/scratch", "value_type": "String", "no_history": true }
        ]
    });
    let json_23_bytes = Bytes::from(serde_json::to_vec(&json_23_payload).unwrap());

    // 1. First POST /api/v1/schema (JSON) with K = 23 attributes -> attributes_added == 23
    let (s1_status, s1_json) = extract_json(
        handle_schema(
            State(Arc::clone(&state)),
            json_headers(),
            json_23_bytes.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(s1_status, StatusCode::OK);
    assert_eq!(s1_json["status"], "success");
    assert_eq!(s1_json["attributes_added"], 23);

    let (_, h1_json) =
        extract_json(handle_health(State(Arc::clone(&state)), accept_json_only()).await).await;
    assert_eq!(h1_json["attribute_count"], 23);
    assert_eq!(h1_json["last_tx_id"], 23);

    // 2. Second POST /api/v1/schema (JSON) with same 23 attributes -> attributes_added == 0
    let (s2_status, s2_json) =
        extract_json(handle_schema(State(Arc::clone(&state)), json_headers(), json_23_bytes).await)
            .await;
    assert_eq!(s2_status, StatusCode::OK);
    assert_eq!(s2_json["status"], "success");
    assert_eq!(s2_json["attributes_added"], 0);

    let (_, h2_json) =
        extract_json(handle_health(State(Arc::clone(&state)), accept_json_only()).await).await;
    assert_eq!(h2_json["attribute_count"], 23);
    assert_eq!(h2_json["last_tx_id"], 23);

    // 3. Third POST /api/v1/schema (EDN) with same 23 attributes + 1 new attribute -> :attributes-added 1
    let edn_24_payload = Bytes::from_static(
        br"[
            {:db/ident :symbol/fqsn :db/valueType :db.type/string :db/unique :db.unique/identity}
            {:db/ident :symbol/name :db/valueType :db.type/string}
            {:db/ident :symbol/kind :db/valueType :db.type/keyword}
            {:db/ident :symbol/visibility :db/valueType :db.type/keyword}
            {:db/ident :symbol/doc :db/valueType :db.type/string}
            {:db/ident :symbol/defined-in :db/valueType :db.type/ref}
            {:db/ident :symbol/parent :db/valueType :db.type/ref}
            {:db/ident :symbol/calls :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
            {:db/ident :symbol/references :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
            {:db/ident :symbol/implements :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
            {:db/ident :symbol/line-start :db/valueType :db.type/long}
            {:db/ident :symbol/line-end :db/valueType :db.type/long}
            {:db/ident :symbol/col-start :db/valueType :db.type/long}
            {:db/ident :symbol/col-end :db/valueType :db.type/long}
            {:db/ident :symbol/is-async :db/valueType :db.type/boolean}
            {:db/ident :symbol/is-unsafe :db/valueType :db.type/boolean}
            {:db/ident :symbol/tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
            {:db/ident :file/path :db/valueType :db.type/string :db/unique :db.unique/identity}
            {:db/ident :file/hash :db/valueType :db.type/string :db/unique :db.unique/value}
            {:db/ident :file/language :db/valueType :db.type/keyword}
            {:db/ident :file/contains :db/valueType :db.type/ref :db/cardinality :db.cardinality/many :db/isComponent true}
            {:db/ident :module/fqmn :db/valueType :db.type/string :db/unique :db.unique/identity}
            {:db/ident :index/scratch :db/valueType :db.type/string :db/noHistory true}
            {:db/ident :index/epoch :db/valueType :db.type/long}
        ]",
    );

    let (s3_status, s3_hdrs, s3_edn) = extract_text(
        handle_schema(
            State(Arc::clone(&state)),
            edn_headers(),
            edn_24_payload.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(s3_status, StatusCode::OK);
    assert_eq!(
        s3_hdrs.get(header::CONTENT_TYPE).unwrap(),
        "application/edn"
    );
    assert_eq!(s3_edn, r#"{:status "success" :attributes-added 1}"#);

    let (h3_status, _, h3_edn) =
        extract_text(handle_health(State(Arc::clone(&state)), HeaderMap::new()).await).await;
    assert_eq!(h3_status, StatusCode::OK);
    assert_eq!(
        h3_edn,
        r#"{:status "ok" :last-tx-id 24 :attribute-count 24}"#
    );

    // 4. Fourth POST /api/v1/schema (EDN) with same 24 attributes -> :attributes-added 0
    let (s4_status, _, s4_edn) =
        extract_text(handle_schema(State(Arc::clone(&state)), edn_headers(), edn_24_payload).await)
            .await;
    assert_eq!(s4_status, StatusCode::OK);
    assert_eq!(s4_edn, r#"{:status "success" :attributes-added 0}"#);

    db.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_rest_and_arrow_flight_data_survival_across_schema_re_registration() {
    let mut env = TestHybridServerEnv::start().await;

    let schema_payload = Bytes::from_static(
        br#"{
            "attributes": [
                { "ident": ":symbol/fqsn", "value_type": "String", "unique": "identity" },
                { "ident": ":symbol/name", "value_type": "String" },
                { "ident": ":symbol/kind", "value_type": "Keyword" },
                { "ident": ":symbol/calls", "value_type": "Ref", "cardinality": "many" },
                { "ident": ":symbol/line", "value_type": "Int64" }
            ]
        }"#,
    );

    // 1. Register schema over REST POST /api/v1/schema
    let (s1_status, s1_json) = extract_json(
        handle_schema(
            State(Arc::clone(&env.state)),
            json_headers(),
            schema_payload.clone(),
        )
        .await,
    )
    .await;
    assert_eq!(s1_status, StatusCode::OK);
    assert_eq!(s1_json["attributes_added"], 5);

    // 2. Ingest Batch 1 over Arrow Flight `do_put` and flush to Tier-1 B+Trees + Parquet
    let mut b1 = WireBatchBuilder::new(9);
    for fact in [
        Fact {
            e: 10,
            ident: ":symbol/fqsn".into(),
            v: Value::String("lena::parser::parse".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 10,
            ident: ":symbol/name".into(),
            v: Value::String("parse".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 10,
            ident: ":symbol/kind".into(),
            v: Value::Keyword(":kind/fn".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 10,
            ident: ":symbol/line".into(),
            v: Value::Int64(42),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 20,
            ident: ":symbol/fqsn".into(),
            v: Value::String("lena::engine::index".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 20,
            ident: ":symbol/name".into(),
            v: Value::String("index".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 20,
            ident: ":symbol/kind".into(),
            v: Value::Keyword(":kind/fn".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 20,
            ident: ":symbol/calls".into(),
            v: Value::Ref(10),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 20,
            ident: ":symbol/line".into(),
            v: Value::Int64(108),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ] {
        b1.append(&fact).unwrap();
    }

    env.flight_client
        .do_put(encode_batches(vec![b1.finish().unwrap()]))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();

    env.flight_client
        .do_action(Action {
            r#type: "flush".to_string(),
            body: Vec::new().into(),
        })
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();

    // 3. Ingest Batch 2 over Arrow Flight `do_put` and leave unflushed in RAM overlay
    let mut b2 = WireBatchBuilder::new(5);
    for fact in [
        Fact {
            e: 30,
            ident: ":symbol/fqsn".into(),
            v: Value::String("lena::cli::run".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 30,
            ident: ":symbol/name".into(),
            v: Value::String("run".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 30,
            ident: ":symbol/kind".into(),
            v: Value::Keyword(":kind/fn".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 30,
            ident: ":symbol/calls".into(),
            v: Value::Ref(10),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 30,
            ident: ":symbol/line".into(),
            v: Value::Int64(250),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ] {
        b2.append(&fact).unwrap();
    }

    env.flight_client
        .do_put(encode_batches(vec![b2.finish().unwrap()]))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();

    let collect_flight_rows = |batches: &[RecordBatch]| -> Vec<(u64, String, String, i64)> {
        let mut rows = Vec::new();
        for batch in batches {
            let e_col = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let fqsn_col = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let name_col = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let line_col = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((
                    e_col.value(i),
                    fqsn_col.value(i).to_string(),
                    name_col.value(i).to_string(),
                    line_col.value(i),
                ));
            }
        }
        rows.sort();
        rows
    };

    let all_fns_query = "[:find ?e ?fqsn ?name ?line :where [?e :symbol/kind :kind/fn] [?e :symbol/fqsn ?fqsn] [?e :symbol/name ?name] [?e :symbol/line ?line]]";

    let before_batches = decode_batches(
        env.flight_client
            .do_get(Ticket::new(all_fns_query))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let rows_before = collect_flight_rows(&before_batches);
    assert_eq!(
        rows_before,
        vec![
            (10, "lena::parser::parse".into(), "parse".into(), 42),
            (20, "lena::engine::index".into(), "index".into(), 108),
            (30, "lena::cli::run".into(), "run".into(), 250),
        ]
    );

    // 4. Re-register identical schema twice over REST POST /api/v1/schema
    for _ in 0..2 {
        let (re_status, re_json) = extract_json(
            handle_schema(
                State(Arc::clone(&env.state)),
                json_headers(),
                schema_payload.clone(),
            )
            .await,
        )
        .await;
        assert_eq!(re_status, StatusCode::OK);
        assert_eq!(re_json["attributes_added"], 0);
    }

    let (_, health_after) =
        extract_json(handle_health(State(Arc::clone(&env.state)), accept_json_only()).await).await;
    assert_eq!(health_after["attribute_count"], 5);

    // 5. Query over Arrow Flight `get_flight_info` + `do_get` AND raw Datalog `do_get`
    let ticket_req = FlightQueryTicket {
        query: all_fns_query.to_string(),
        ..Default::default()
    };
    let info = env
        .flight_client
        .get_flight_info(FlightDescriptor::new_cmd(
            serde_json::to_vec(&ticket_req).unwrap(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.total_records, 3);
    let handoff_ticket = info.endpoint[0].ticket.clone().unwrap();

    let after_batches = decode_batches(
        env.flight_client
            .do_get(handoff_ticket)
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let rows_after = collect_flight_rows(&after_batches);
    assert_eq!(rows_after, rows_before);

    // Verify graph traversal across flushed (20 -> 10) and RAM (30 -> 10) edges over Flight `do_get`
    let callers_query = r#"[:find ?caller_fqsn :where [?callee :symbol/fqsn "lena::parser::parse"] [?caller :symbol/calls ?callee] [?caller :symbol/fqsn ?caller_fqsn]]"#;
    let caller_batches = decode_batches(
        env.flight_client
            .do_get(Ticket::new(callers_query))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let mut callers = Vec::new();
    for batch in &caller_batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            callers.push(col.value(i).to_string());
        }
    }
    callers.sort();
    assert_eq!(callers, vec!["lena::cli::run", "lena::engine::index"]);

    env.shutdown().await;
}

#[tokio::test]
async fn test_rest_schema_conflict_returns_409_and_preserves_atomicity_in_json_and_edn() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("conflict_rest.db");
    let db = Arc::new(
        MesoDb::open(&db_path, SchemaMap::new(), mesodb_core::Config::embedded()).unwrap(),
    );
    let state = AppState::with_default_config(Arc::clone(&db));

    // Seed 2 attributes and 1 entity
    let init_schema = Bytes::from_static(
        br#"{
            "attributes": [
                { "ident": ":user/email", "value_type": "String", "unique": "identity" },
                { "ident": ":user/age", "value_type": "Int64" }
            ]
        }"#,
    );
    let (init_status, init_json) =
        extract_json(handle_schema(State(Arc::clone(&state)), json_headers(), init_schema).await)
            .await;
    assert_eq!(init_status, StatusCode::OK);
    assert_eq!(init_json["attributes_added"], 2);

    let (tx_status, _) = extract_json(
        handle_transact(
            State(Arc::clone(&state)),
            json_headers(),
            Bytes::from_static(
                br#"{"ops":[{"op":"add","e":"alice","ident":":user/email","v":"alice@example.com"},{"op":"add","e":"alice","ident":":user/age","v":30}]}"#,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(tx_status, StatusCode::OK);

    let (_, h_before) =
        extract_json(handle_health(State(Arc::clone(&state)), accept_json_only()).await).await;
    assert_eq!(h_before["attribute_count"], 2);
    assert_eq!(h_before["last_tx_id"], 3);

    // 1. JSON conflict batch (`[valid_new, conflicting_existing]`) -> 409 Conflict, JSON body, zero partial mutation
    let json_conflict_body = Bytes::from_static(
        br#"{
            "attributes": [
                { "ident": ":user/bio", "value_type": "String" },
                { "ident": ":user/age", "value_type": "String" }
            ]
        }"#,
    );
    let (c1_status, c1_json) = extract_json(
        handle_schema(
            State(Arc::clone(&state)),
            json_headers(),
            json_conflict_body,
        )
        .await,
    )
    .await;
    assert_eq!(c1_status, StatusCode::CONFLICT);
    let c1_err = c1_json["error"].as_str().unwrap();
    assert!(c1_err.contains(":user/age"));
    assert!(c1_err.contains("value_type"));

    let (_, h_after_c1) =
        extract_json(handle_health(State(Arc::clone(&state)), accept_json_only()).await).await;
    assert_eq!(h_after_c1["attribute_count"], 2);
    assert_eq!(h_after_c1["last_tx_id"], 3);

    // 2. EDN conflict batch (`unique` mismatch: Identity -> Value) -> 409 Conflict, EDN body, zero partial mutation
    let edn_conflict_body = Bytes::from_static(
        br"[
            {:db/ident :user/role :db/valueType :db.type/keyword}
            {:db/ident :user/email :db/valueType :db.type/string :db/unique :db.unique/value}
        ]",
    );
    let (c2_status, c2_hdrs, c2_edn) = extract_text(
        handle_schema(State(Arc::clone(&state)), edn_headers(), edn_conflict_body).await,
    )
    .await;
    assert_eq!(c2_status, StatusCode::CONFLICT);
    assert_eq!(
        c2_hdrs.get(header::CONTENT_TYPE).unwrap(),
        "application/edn"
    );
    assert!(c2_edn.starts_with("{:error \""));
    assert!(c2_edn.contains(":user/email"));
    assert!(c2_edn.contains("unique"));

    // 3. Intra-batch conflict in EDN with `Accept: application/json` -> 409 Conflict, JSON error body
    let mut edn_to_json_hdrs = HeaderMap::new();
    edn_to_json_hdrs.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/edn"),
    );
    edn_to_json_hdrs.insert(header::ACCEPT, HeaderValue::from_static("application/json"));

    let intra_conflict_body = Bytes::from_static(
        br"[
            {:db/ident :dup/attr :db/valueType :db.type/string}
            {:db/ident :dup/attr :db/valueType :db.type/long}
        ]",
    );
    let (c3_status, c3_json) = extract_json(
        handle_schema(
            State(Arc::clone(&state)),
            edn_to_json_hdrs,
            intra_conflict_body,
        )
        .await,
    )
    .await;
    assert_eq!(c3_status, StatusCode::CONFLICT);
    assert!(c3_json["error"].as_str().unwrap().contains(":dup/attr"));

    // Verify /health and committed data remain completely intact
    let (_, h_final) =
        extract_json(handle_health(State(Arc::clone(&state)), accept_json_only()).await).await;
    assert_eq!(h_final["attribute_count"], 2);
    assert_eq!(h_final["last_tx_id"], 3);

    let (q_status, q_json) = extract_json(
        handle_query(
            State(Arc::clone(&state)),
            json_headers(),
            Bytes::from_static(
                br#"{"query":"[:find ?age . :where [?e :user/email \"alice@example.com\"] [?e :user/age ?age]]"}"#,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(q_status, StatusCode::OK);
    assert_eq!(q_json, 30);

    db.shutdown().await.unwrap();
}
