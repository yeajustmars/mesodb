// mesodb-server/src/flight_tests.rs

use super::*;
use arrow_flight::{
    FlightDescriptor, flight_service_client::FlightServiceClient,
    flight_service_server::FlightServiceServer,
};
use futures::TryStreamExt;
use mesodb_core::{
    config::Config as CoreConfig,
    db::MesoDb,
    schema::{SchemaMap, ValueType},
    transactor::Fact,
    types::Value,
    wire::WireBatchBuilder,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code,
    metadata::MetadataValue,
    transport::{Channel, Endpoint, Server},
};

use crate::config::ServerConfig;

struct TestFlightEnv {
    _dir: tempfile::TempDir,
    server_handle: tokio::task::JoinHandle<()>,
    client: FlightServiceClient<Channel>,
    db: Arc<MesoDb>,
}

impl Drop for TestFlightEnv {
    fn drop(&mut self) {
        self.server_handle.abort();
    }
}

async fn spawn_flight_env(
    dir: tempfile::TempDir,
    db: Arc<MesoDb>,
    flight_service: MesoFlightServer,
) -> TestFlightEnv {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stream = TcpListenerStream::new(listener).map_ok(|socket| {
        let _ = socket.set_nodelay(true);
        socket
    });

    let server_handle = tokio::spawn(async move {
        Server::builder()
            .add_service(FlightServiceServer::new(flight_service))
            .serve_with_incoming(stream)
            .await
            .unwrap();
    });

    let url = format!("http://{addr}");
    let endpoint = Endpoint::new(url).unwrap().tcp_nodelay(true);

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

    let client = FlightServiceClient::new(
        channel.unwrap_or_else(|| panic!("Failed to connect test Flight client: {last_err:?}")),
    );

    TestFlightEnv {
        _dir: dir,
        server_handle,
        client,
        db,
    }
}

async fn setup_test_server() -> TestFlightEnv {
    let dir = tempfile::tempdir().unwrap();
    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/name", ValueType::String, false);
    schema.add_attribute(":user/age", ValueType::Int64, false);

    let db =
        Arc::new(MesoDb::open(dir.path().join("test.db"), schema, CoreConfig::default()).unwrap());
    let flight_service = MesoFlightServer::new(Arc::clone(&db));
    assert!(Arc::ptr_eq(&flight_service.state().db, &db));

    spawn_flight_env(dir, db, flight_service).await
}

async fn setup_test_server_with_config(mut cfg: ServerConfig) -> TestFlightEnv {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");
    cfg.data_dir = db_path.clone();

    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/name", ValueType::String, false);
    schema.add_attribute(":user/age", ValueType::Int64, false);

    let db = Arc::new(MesoDb::open(&db_path, schema, cfg.to_core_config()).unwrap());
    let state = AppState::new(Arc::clone(&db), cfg);
    let flight_service = MesoFlightServer::from_state(state);

    spawn_flight_env(dir, db, flight_service).await
}

fn encode_batches_for_put(
    batches: Vec<RecordBatch>,
) -> impl Stream<Item = FlightData> + Send + 'static {
    let batch_stream = futures::stream::iter(batches.into_iter().map(Ok));
    FlightDataEncoderBuilder::new()
        .build(batch_stream)
        .map(|res| res.expect("Flight encoding failed"))
}

async fn decode_do_get_batches(flight_stream: Streaming<FlightData>) -> Vec<RecordBatch> {
    let mut received = Vec::new();
    let mut decoder = FlightRecordBatchStream::new_from_flight_data(
        flight_stream.map_err(|e| FlightError::Tonic(Box::new(e))),
    );
    while let Some(batch) = decoder.next().await {
        received.push(batch.unwrap());
    }
    received
}

#[tokio::test]
async fn test_flight_e2e_put_and_get() {
    let mut env = setup_test_server().await;

    // ==========================================
    // 1. INGESTION (do_put)
    // ==========================================
    let mut builder = WireBatchBuilder::new(2);

    let fact_name = Fact {
        e: 1,
        ident: ":user/name".into(),
        v: Value::String("Alice".into()),
        op: true,
        cas_old_v: None,
        valid_time: None,
    };
    builder.append(&fact_name).unwrap();

    let fact_age = Fact {
        e: 1,
        ident: ":user/age".into(),
        v: Value::Int64(30),
        op: true,
        cas_old_v: None,
        valid_time: None,
    };
    builder.append(&fact_age).unwrap();

    let record_batch = builder.finish().unwrap();
    let flight_data_stream = encode_batches_for_put(vec![record_batch]);

    let response = env.client.do_put(flight_data_stream).await.unwrap();
    let mut put_result_stream = response.into_inner();
    let put_result = put_result_stream
        .message()
        .await
        .unwrap()
        .expect("Expected PutResult");
    assert!(
        !put_result.app_metadata.is_empty(),
        "Tx ID should be returned in metadata"
    );

    // ==========================================
    // 2. QUERYING (get_flight_info -> do_get)
    // ==========================================
    let query_dto = crate::dto::QueryRequest {
        query: r"[:find ?name ?age :where [?e :user/name ?name] [?e :user/age ?age]]".to_string(),
        as_of: None,
        rules: None,
        format: None,
        ..Default::default()
    };

    let query_json = serde_json::to_vec(&query_dto).unwrap();

    // A. Handshake: Get schema and prepared ticket
    let descriptor = FlightDescriptor::new_cmd(query_json);
    let info_response = env
        .client
        .get_flight_info(descriptor)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info_response.total_records, 1);
    let endpoint = info_response.endpoint[0].clone();
    let ticket = endpoint.ticket.unwrap();

    // B. Execution: Stream the zero-copy Arrow data back
    let flight_stream = env.client.do_get(ticket).await.unwrap().into_inner();
    let received_batches = decode_do_get_batches(flight_stream).await;

    assert_eq!(
        received_batches.len(),
        1,
        "Should receive exactly one Result RecordBatch"
    );
    let result_batch = &received_batches[0];

    assert_eq!(
        result_batch.schema().fields().len(),
        2,
        "Query requested ?name and ?age"
    );
    assert_eq!(result_batch.num_rows(), 1, "Should be one row for Alice");

    let name_col = result_batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap();
    let age_col = result_batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();

    assert_eq!(name_col.value(0), "Alice");
    assert_eq!(age_col.value(0), 30);
}

// =====================================================================
// TEST 1: AGGREGATIONS & MATH OVER ARROW IPC
// =====================================================================
#[tokio::test]
async fn test_flight_aggregation_query() {
    let mut env = setup_test_server().await;

    let mut builder = WireBatchBuilder::new(2);
    builder
        .append(&Fact {
            e: 1,
            ident: ":user/age".into(),
            v: Value::Int64(30),
            op: true,
            cas_old_v: None,
            valid_time: None,
        })
        .unwrap();
    builder
        .append(&Fact {
            e: 2,
            ident: ":user/age".into(),
            v: Value::Int64(40),
            op: true,
            cas_old_v: None,
            valid_time: None,
        })
        .unwrap();

    let flight_data_stream = encode_batches_for_put(vec![builder.finish().unwrap()]);
    env.client.do_put(flight_data_stream).await.unwrap();

    let query_dto = crate::dto::QueryRequest {
        query: r"[:find (sum ?age) :where [?e :user/age ?age]]".to_string(),
        as_of: None,
        rules: None,
        format: None,
        ..Default::default()
    };

    let descriptor = FlightDescriptor::new_cmd(serde_json::to_vec(&query_dto).unwrap());
    let info = env
        .client
        .get_flight_info(descriptor)
        .await
        .unwrap()
        .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let flight_stream = env.client.do_get(ticket).await.unwrap().into_inner();
    let batches = decode_do_get_batches(flight_stream).await;
    let batch = &batches[0];

    assert_eq!(
        batch.num_rows(),
        1,
        "Sum aggregation should yield exactly one row"
    );
    let sum_col = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(
        sum_col.value(0),
        70,
        "30 + 40 should equal 70 over the wire"
    );
}

// =====================================================================
// TEST 2: SCHEMA HANDSHAKES FOR EMPTY RESULT SETS
// =====================================================================
#[tokio::test]
async fn test_flight_empty_result_schema() {
    let mut env = setup_test_server().await;

    let query_dto = crate::dto::QueryRequest {
        query: r#"[:find ?name :where [?e :user/name ?name] [(= ?name "Nonexistent")]]"#
            .to_string(),
        as_of: None,
        rules: None,
        format: None,
        ..Default::default()
    };

    let descriptor = FlightDescriptor::new_cmd(serde_json::to_vec(&query_dto).unwrap());
    let info = env
        .client
        .get_flight_info(descriptor)
        .await
        .unwrap()
        .into_inner();

    assert!(
        !info.schema.is_empty(),
        "Schema bytes must be populated for Arrow clients to initialize"
    );

    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let flight_stream = env.client.do_get(ticket).await.unwrap().into_inner();
    let mut decoder = FlightRecordBatchStream::new_from_flight_data(
        flight_stream.map_err(|e| FlightError::Tonic(Box::new(e))),
    );

    let next_result = decoder.next().await;
    assert!(
        next_result.is_none(),
        "The data stream should immediately yield None for an empty result set"
    );
}

// =====================================================================
// TEST 3: RPC ERROR PROPAGATION FOR MALFORMED QUERIES
// =====================================================================
#[tokio::test]
async fn test_flight_invalid_query_error_propagation() {
    let mut env = setup_test_server().await;

    let query_dto = crate::dto::QueryRequest {
        query: r"[:find ?name :where [?e :user/name ?name] WAIT THIS IS NOT DATALOG]".to_string(),
        as_of: None,
        rules: None,
        format: None,
        ..Default::default()
    };

    let descriptor = FlightDescriptor::new_cmd(serde_json::to_vec(&query_dto).unwrap());
    let response = env.client.get_flight_info(descriptor).await;

    assert!(response.is_err(), "Server should reject malformed queries");

    let status = response.unwrap_err();
    assert_eq!(
        status.code(),
        Code::InvalidArgument,
        "ParseError must map to InvalidArgument gRPC status"
    );
    assert!(
        status.message().to_lowercase().contains("parse error")
            || status.message().to_lowercase().contains("expected")
            || status.message().to_lowercase().contains("query"),
        "Error message should propagate parser context to the client. Got: {}",
        status.message()
    );
}

// =====================================================================
// CHUNK 2 TEST 1: MULTI-BATCH ATOMIC DO_PUT (SINGLE TRANSACTION)
// =====================================================================
#[tokio::test]
async fn test_flight_multi_batch_atomic_do_put_single_tx() {
    let mut env = setup_test_server().await;
    let tx_before = env.db.world_view().next_tx_id;

    let mut batches = Vec::with_capacity(3);
    for i in 1..=3u64 {
        let mut builder = WireBatchBuilder::new(1);
        builder
            .append(&Fact {
                e: i,
                ident: ":user/age".into(),
                v: Value::Int64((i * 10).cast_signed()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            })
            .unwrap();
        batches.push(builder.finish().unwrap());
    }

    let stream = encode_batches_for_put(batches);
    let put_resp = env.client.do_put(stream).await.unwrap();
    let ack = put_resp
        .into_inner()
        .message()
        .await
        .unwrap()
        .expect("Expected PutResult");
    let committed_tx_id = u64::from_be_bytes(ack.app_metadata.as_ref().try_into().unwrap());
    assert_eq!(committed_tx_id, tx_before);

    let tx_after = env.db.world_view().next_tx_id;
    assert_eq!(
        tx_after,
        tx_before + 1,
        "All 3 streamed batches must coalesce into exactly 1 atomic transaction"
    );

    let raw_ticket = Ticket::new("[:find (sum ?age) :where [?e :user/age ?age]]");
    let stream = env.client.do_get(raw_ticket).await.unwrap().into_inner();
    let res_batches = decode_do_get_batches(stream).await;
    let sum_col = res_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(sum_col.value(0), 60);
}

// =====================================================================
// CHUNK 2 TEST 2: DO_PUT CUMULATIVE MAX_BODY_BYTES GUARD & ATOMIC ABORT
// =====================================================================
#[tokio::test]
async fn test_flight_do_put_enforces_max_body_bytes() {
    let cfg = ServerConfig {
        max_body_bytes: 512,
        ..ServerConfig::default()
    };
    let mut env = setup_test_server_with_config(cfg).await;
    let tx_before = env.db.world_view().next_tx_id;

    let mut batches = Vec::with_capacity(3);
    for batch_idx in 0..3u64 {
        let mut builder = WireBatchBuilder::new(10);
        for row_idx in 0..10u64 {
            let eid = batch_idx * 10 + row_idx + 1;
            builder
                .append(&Fact {
                    e: eid,
                    ident: ":user/name".into(),
                    v: Value::String(format!("user-{eid}-payload")),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                })
                .unwrap();
        }
        batches.push(builder.finish().unwrap());
    }

    let stream = encode_batches_for_put(batches);
    let err = env.client.do_put(stream).await.unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Verify atomic abort: 0 facts committed and tx_id unchanged
    assert_eq!(env.db.world_view().next_tx_id, tx_before);
    let verify_batches = env
        .db
        .query("[:find ?e ?n :where [?e :user/name ?n]]")
        .await
        .unwrap();
    let total_rows: usize = verify_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 0);
}

// =====================================================================
// CHUNK 2 TEST 3: 2D BITEMPORAL JSON TICKET & RAW DATALOG TICKET
// =====================================================================
#[tokio::test]
async fn test_flight_2d_bitemporal_ticket_and_raw_datalog_ticket() {
    let mut env = setup_test_server().await;

    // Tx 1: Alice age 30
    let mut b1 = WireBatchBuilder::new(2);
    b1.append(&Fact {
        e: 1,
        ident: ":user/name".into(),
        v: Value::String("Alice".into()),
        op: true,
        cas_old_v: None,
        valid_time: None,
    })
    .unwrap();
    b1.append(&Fact {
        e: 1,
        ident: ":user/age".into(),
        v: Value::Int64(30),
        op: true,
        cas_old_v: None,
        valid_time: None,
    })
    .unwrap();
    let ack1 = env
        .client
        .do_put(encode_batches_for_put(vec![b1.finish().unwrap()]))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    let tx1_id = u64::from_be_bytes(ack1.app_metadata.as_ref().try_into().unwrap());

    // Tx 2: Alice age 31
    let mut b2 = WireBatchBuilder::new(1);
    b2.append(&Fact {
        e: 1,
        ident: ":user/age".into(),
        v: Value::Int64(31),
        op: true,
        cas_old_v: None,
        valid_time: None,
    })
    .unwrap();
    env.client
        .do_put(encode_batches_for_put(vec![b2.finish().unwrap()]))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();

    // 1. 2D JSON ticket with as_of_tx = Some(tx1_id) via get_flight_info -> do_get
    let as_of_ticket = FlightQueryTicket {
        query: "[:find ?age :where [1 :user/age ?age]]".to_string(),
        as_of_tx: Some(tx1_id),
        ..Default::default()
    };
    let ticket_json = serde_json::to_vec(&as_of_ticket).unwrap();

    let info = env
        .client
        .get_flight_info(FlightDescriptor::new_cmd(ticket_json.clone()))
        .await
        .unwrap()
        .into_inner();
    let handoff_ticket = info.endpoint[0].ticket.clone().unwrap();
    let parsed_handoff = parse_flight_ticket(&handoff_ticket.ticket).unwrap();
    assert!(
        parsed_handoff.prepared_id.is_some(),
        "get_flight_info should embed a single-use prepared_id"
    );

    let batches_handoff = decode_do_get_batches(
        env.client
            .do_get(handoff_ticket.clone())
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let age_handoff = batches_handoff[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(age_handoff, 30);

    // Re-using the consumed prepared ticket must still succeed via stateless fallback!
    let batches_fallback = decode_do_get_batches(
        env.client
            .do_get(handoff_ticket)
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let age_fallback = batches_fallback[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(age_fallback, 30);

    // 2. Direct do_get (without get_flight_info) using 2D JSON ticket
    let batches_direct_json = decode_do_get_batches(
        env.client
            .do_get(Ticket::new(ticket_json))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let age_direct_json = batches_direct_json[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(age_direct_json, 30);

    // 3. Direct do_get using raw plain-text Datalog Ticket -> current age 31
    let batches_raw = decode_do_get_batches(
        env.client
            .do_get(Ticket::new("[:find ?age :where [1 :user/age ?age]]"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let age_raw = batches_raw[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(age_raw, 31);
}

// =====================================================================
// CHUNK 2 TEST 4: 8,192-ROW ZERO-COPY SLICING & BOUNDED BACKPRESSURE
// =====================================================================
#[tokio::test]
async fn test_flight_do_get_slices_large_batches_8192_backpressure() {
    let mut env = setup_test_server().await;

    let total_entities = 20_000usize;
    let mut builder = WireBatchBuilder::new(total_entities);
    for i in 1..=(total_entities as u64) {
        builder
            .append(&Fact {
                e: i,
                ident: ":user/age".into(),
                v: Value::Int64(i.cast_signed()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            })
            .unwrap();
    }

    env.client
        .do_put(encode_batches_for_put(vec![builder.finish().unwrap()]))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();

    let stream = env
        .client
        .do_get(Ticket::new("[:find ?e ?age :where [?e :user/age ?age]]"))
        .await
        .unwrap()
        .into_inner();
    let received = decode_do_get_batches(stream).await;

    assert!(
        received.len() >= 3,
        "20,000 rows must be sliced into at least 3 chunks of <= 8,192 rows; got {}",
        received.len()
    );

    let mut row_sum = 0usize;
    for batch in &received {
        assert!(
            batch.num_rows() <= FLIGHT_SLICE_MAX_ROWS,
            "Received batch with {} rows exceeding FLIGHT_SLICE_MAX_ROWS ({})",
            batch.num_rows(),
            FLIGHT_SLICE_MAX_ROWS
        );
        row_sum += batch.num_rows();
    }
    assert_eq!(row_sum, total_entities);
}

// =====================================================================
// CHUNK 2 TEST 5: DO_ACTION FLUSH, COMPACT & EVICT (8-DIGIT COLLISION)
// =====================================================================
#[tokio::test]
async fn test_flight_do_action_flush_compact_and_evict_8digit_collision() {
    // Unit check on 8-byte decimal vs binary collision rule
    assert_eq!(parse_evict_entity_id(b"12345678").unwrap(), 12_345_678);
    assert_eq!(parse_evict_entity_id(&99u64.to_le_bytes()).unwrap(), 99);
    assert!(parse_evict_entity_id(b"").is_err());

    let mut env = setup_test_server().await;

    // Batch 1 -> flush (creates volatile Parquet #1)
    let mut b1 = WireBatchBuilder::new(1);
    b1.append(&Fact {
        e: 12_345_678,
        ident: ":user/age".into(),
        v: Value::Int64(50),
        op: true,
        cas_old_v: None,
        valid_time: None,
    })
    .unwrap();
    env.client
        .do_put(encode_batches_for_put(vec![b1.finish().unwrap()]))
        .await
        .unwrap();

    let flush_res = env
        .client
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
    assert_eq!(flush_res.body.as_ref(), b"ok");

    // Batch 2 -> compact (flushes volatile Parquet #2 and compacts both into compacted Parquet)
    let mut b2 = WireBatchBuilder::new(1);
    b2.append(&Fact {
        e: 99,
        ident: ":user/age".into(),
        v: Value::Int64(60),
        op: true,
        cas_old_v: None,
        valid_time: None,
    })
    .unwrap();
    env.client
        .do_put(encode_batches_for_put(vec![b2.finish().unwrap()]))
        .await
        .unwrap();

    let compact_res = env
        .client
        .do_action(Action {
            r#type: "compact".to_string(),
            body: Vec::new().into(),
        })
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(compact_res.body.as_ref(), b"ok");

    // Evict 8-digit decimal UTF-8 payload b"12345678" (8 bytes long!)
    let evict_dec_res = env
        .client
        .do_action(Action {
            r#type: "evict".to_string(),
            body: b"12345678".to_vec().into(),
        })
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evict_dec_res.body.as_ref(), 12_345_678u64.to_le_bytes());

    // Verify entity 12_345_678 is gone while entity 99 remains intact
    let after_first_evict = decode_do_get_batches(
        env.client
            .do_get(Ticket::new("[:find ?e ?age :where [?e :user/age ?age]]"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(after_first_evict.len(), 1);
    assert_eq!(after_first_evict[0].num_rows(), 1);
    let rem_e = after_first_evict[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .unwrap()
        .value(0);
    assert_eq!(rem_e, 99);

    // Evict entity 99 using 8-byte little-endian binary payload
    let evict_bin_res = env
        .client
        .do_action(Action {
            r#type: "evict".to_string(),
            body: 99u64.to_le_bytes().to_vec().into(),
        })
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evict_bin_res.body.as_ref(), 99u64.to_le_bytes());

    // Verify entity 99 is also physically erased
    let after_second_evict = decode_do_get_batches(
        env.client
            .do_get(Ticket::new("[:find ?e ?age :where [?e :user/age ?age]]"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(after_second_evict, [] as [arrow::array::RecordBatch; 0]);

    // Unsupported action returns InvalidArgument
    let bad_action = env
        .client
        .do_action(Action {
            r#type: "nonexistent".to_string(),
            body: Vec::new().into(),
        })
        .await
        .unwrap_err();
    assert_eq!(bad_action.code(), Code::InvalidArgument);
}

// =====================================================================
// CHUNK 2 TEST 6: BEARER AUTH ENFORCEMENT ACROSS ALL ACTIVE RPCS
// =====================================================================
#[tokio::test]
async fn test_flight_bearer_auth_enforcement() {
    let cfg = ServerConfig {
        api_key: Some("top-secret-key".to_string()),
        ..ServerConfig::default()
    };
    let mut env = setup_test_server_with_config(cfg).await;

    // 1. Unauthenticated calls must all fail with Code::Unauthenticated
    let err_info = env
        .client
        .get_flight_info(FlightDescriptor::new_cmd(
            "[:find ?e :where [?e :user/age ?a]]",
        ))
        .await
        .unwrap_err();
    assert_eq!(err_info.code(), Code::Unauthenticated);

    let err_get = env
        .client
        .do_get(Ticket::new("[:find ?e :where [?e :user/age ?a]]"))
        .await
        .unwrap_err();
    assert_eq!(err_get.code(), Code::Unauthenticated);

    let mut b = WireBatchBuilder::new(1);
    b.append(&Fact {
        e: 7,
        ident: ":user/age".into(),
        v: Value::Int64(42),
        op: true,
        cas_old_v: None,
        valid_time: None,
    })
    .unwrap();
    let batch = b.finish().unwrap();

    let err_put = env
        .client
        .do_put(encode_batches_for_put(vec![batch.clone()]))
        .await
        .unwrap_err();
    assert_eq!(err_put.code(), Code::Unauthenticated);

    let err_action = env
        .client
        .do_action(Action {
            r#type: "flush".to_string(),
            body: Vec::new().into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err_action.code(), Code::Unauthenticated);

    // 2. Authenticated requests with valid Bearer token must succeed
    let auth_header = MetadataValue::from_static("Bearer top-secret-key");

    let mut put_req = Request::new(encode_batches_for_put(vec![batch]));
    put_req
        .metadata_mut()
        .insert("authorization", auth_header.clone());
    env.client.do_put(put_req).await.unwrap();

    let mut info_req = Request::new(FlightDescriptor::new_cmd(
        "[:find ?age :where [7 :user/age ?age]]",
    ));
    info_req
        .metadata_mut()
        .insert("authorization", auth_header.clone());
    let info = env
        .client
        .get_flight_info(info_req)
        .await
        .unwrap()
        .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    let mut get_req = Request::new(ticket);
    get_req
        .metadata_mut()
        .insert("authorization", auth_header.clone());
    let batches =
        decode_do_get_batches(env.client.do_get(get_req).await.unwrap().into_inner()).await;
    assert_eq!(batches.len(), 1);
    let age = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(age, 42);

    let mut action_req = Request::new(Action {
        r#type: "flush".to_string(),
        body: Vec::new().into(),
    });
    action_req
        .metadata_mut()
        .insert("authorization", auth_header);
    env.client.do_action(action_req).await.unwrap();
}

// =====================================================================
// CHUNK 3 TEST 1: PARAMETERIZED `:in` INPUTS, RULES, EMPTY FRONTIER & FALLBACK
// =====================================================================
#[tokio::test]
async fn test_flight_parameterized_in_inputs_and_stateless_fallback() {
    let mut env = setup_test_server().await;

    let high_eid: u64 = i64::MAX.cast_unsigned() + 42;
    let mut builder = WireBatchBuilder::new(6);
    for (eid, name, age) in [
        (1u64, "Alice", 30i64),
        (2, "Bob", 40),
        (high_eid, "Carol", 50),
    ] {
        builder
            .append(&Fact {
                e: eid,
                ident: ":user/name".into(),
                v: Value::String(name.into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            })
            .unwrap();
        builder
            .append(&Fact {
                e: eid,
                ident: ":user/age".into(),
                v: Value::Int64(age),
                op: true,
                cas_old_v: None,
                valid_time: None,
            })
            .unwrap();
    }
    env.client
        .do_put(encode_batches_for_put(vec![builder.finish().unwrap()]))
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();

    // 1. Minimal raw JSON ticket (omitting `history` / `as_of`) with `$collection` frontier input
    let raw_json = serde_json::to_vec(&serde_json::json!({
        "query": "[:find ?name ?age :in $ [?name ...] :where [?e :user/name ?name] [?e :user/age ?age]]",
        "inputs": [
            { "$collection": ["Alice", "Carol"] }
        ]
    }))
    .unwrap();

    let direct_batches = decode_do_get_batches(
        env.client
            .do_get(Ticket::new(raw_json.clone()))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;

    let mut pairs: Vec<(String, i64)> = Vec::new();
    for batch in &direct_batches {
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        let ages = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            pairs.push((names.value(i).to_string(), ages.value(i)));
        }
    }
    pairs.sort();
    assert_eq!(pairs, vec![("Alice".into(), 30), ("Carol".into(), 50)]);

    // 2. Handshake `get_flight_info` -> `do_get` (prepared cache hit) -> second `do_get` (stateless fallback)
    let info = env
        .client
        .get_flight_info(FlightDescriptor::new_cmd(raw_json))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.total_records, 2);

    let handoff_ticket = info.endpoint[0].ticket.clone().unwrap();
    let parsed_handoff = parse_flight_ticket(&handoff_ticket.ticket).unwrap();
    assert!(parsed_handoff.prepared_id.is_some());
    assert_eq!(parsed_handoff.inputs.len(), 1);

    let first_rows: usize = decode_do_get_batches(
        env.client
            .do_get(handoff_ticket.clone())
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .iter()
    .map(RecordBatch::num_rows)
    .sum();
    assert_eq!(first_rows, 2);

    let fallback_rows: usize = decode_do_get_batches(
        env.client
            .do_get(handoff_ticket)
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .iter()
    .map(RecordBatch::num_rows)
    .sum();
    assert_eq!(fallback_rows, 2);

    // 3. Tagged `$ref` collection spanning both <= i64::MAX and > i64::MAX entity IDs
    let ref_ticket = serde_json::to_vec(&serde_json::json!({
        "query": "[:find ?name :in $ [?e ...] :where [?e :user/name ?name]]",
        "inputs": [
            { "$collection": [{ "$ref": 1 }, { "$ref": high_eid }] }
        ]
    }))
    .unwrap();
    let ref_batches = decode_do_get_batches(
        env.client
            .do_get(Ticket::new(ref_ticket))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    let mut ref_names: Vec<String> = Vec::new();
    for batch in &ref_batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            ref_names.push(col.value(i).to_string());
        }
    }
    ref_names.sort();
    assert_eq!(ref_names, vec!["Alice", "Carol"]);

    // 4. Out-of-band `rules` combined with `:in $ % [?name ...]` (via dto::QueryRequest compat)
    let rules_req = crate::dto::QueryRequest {
        query: "[:find ?age :in $ % [?name ...] :where (user_age ?name ?age)]".to_string(),
        rules: Some("[[(user_age ?n ?a) [?e :user/name ?n] [?e :user/age ?a]]]".to_string()),
        inputs: vec![crate::dto::WireQueryInput(
            serde_json::json!({ "$collection": ["Bob"] }),
        )],
        ..Default::default()
    };
    let rules_batches = decode_do_get_batches(
        env.client
            .do_get(Ticket::new(serde_json::to_vec(&rules_req).unwrap()))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(rules_batches.len(), 1);
    assert_eq!(
        rules_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0),
        40
    );

    // 5. Empty `$collection` frontier cleanly yields 0 batches
    let empty_ticket = serde_json::to_vec(&serde_json::json!({
        "query": "[:find ?age :in $ [?name ...] :where [?e :user/name ?name] [?e :user/age ?age]]",
        "inputs": [{ "$collection": [] }]
    }))
    .unwrap();
    let empty_batches = decode_do_get_batches(
        env.client
            .do_get(Ticket::new(empty_ticket))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert!(empty_batches.is_empty());
}

// =====================================================================
// CHUNK 3 TEST 2: INVALID `:in` INPUTS & MISSING `query` MAP TO INVALID_ARGUMENT
// =====================================================================
#[tokio::test]
async fn test_flight_invalid_in_inputs_error_propagation() {
    let mut env = setup_test_server().await;

    // Case A: Empty JSON object missing required `query` field
    let err_missing_query = env
        .client
        .do_get(Ticket::new(b"{}".as_slice()))
        .await
        .unwrap_err();
    assert_eq!(err_missing_query.code(), Code::InvalidArgument);

    // Case B: Malformed `$collection` wrapper (not an array)
    let bad_shape = serde_json::to_vec(&serde_json::json!({
        "query": "[:find ?e :in $ [?name ...] :where [?e :user/name ?name]]",
        "inputs": [{ "$collection": "not-an-array" }]
    }))
    .unwrap();
    let err_shape = env.client.do_get(Ticket::new(bad_shape)).await.unwrap_err();
    assert_eq!(err_shape.code(), Code::InvalidArgument);

    // Case C: Query declares `:in $ ?name` but ticket provides 0 inputs
    let missing_input = serde_json::to_vec(&serde_json::json!({
        "query": "[:find ?e :in $ ?name :where [?e :user/name ?name]]"
    }))
    .unwrap();
    let err_missing = env
        .client
        .get_flight_info(FlightDescriptor::new_cmd(missing_input))
        .await
        .unwrap_err();
    assert_eq!(err_missing.code(), Code::InvalidArgument);
}
