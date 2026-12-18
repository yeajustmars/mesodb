// mesodb-server/tests/flight_v1_integration.rs

use std::sync::Arc;

use arrow::{array::Int64Array, record_batch::RecordBatch};
use arrow_flight::{
    Action, FlightData, FlightDescriptor, Ticket, decode::FlightRecordBatchStream,
    encode::FlightDataEncoderBuilder, error::FlightError,
    flight_service_client::FlightServiceClient, flight_service_server::FlightServiceServer,
};
use futures::{Stream, StreamExt, TryStreamExt};
use mesodb_core::{
    db::MesoDb,
    schema::{SchemaMap, ValueType},
    transactor::Fact,
    types::Value,
    wire::WireBatchBuilder,
};
use mesodb_server::{
    config::ServerConfig,
    flight::{FLIGHT_SLICE_MAX_ROWS, FlightQueryTicket, MesoFlightServer},
    state::AppState,
};
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Streaming,
    metadata::MetadataValue,
    transport::{Channel, Endpoint, Server},
};

struct TestFlightEnv {
    _dir: TempDir,
    server_handle: JoinHandle<()>,
    client: FlightServiceClient<Channel>,
    db: Arc<MesoDb>,
}

impl Drop for TestFlightEnv {
    fn drop(&mut self) {
        self.server_handle.abort();
    }
}

impl TestFlightEnv {
    async fn start(mut cfg: ServerConfig) -> Self {
        let dir = tempfile::tempdir().expect("create tempdir");
        let db_path = dir.path().join("flight_v1_integration.db");
        cfg.data_dir = db_path.clone();

        let mut schema = SchemaMap::new();
        schema.add_attribute(":user/name", ValueType::String, false);
        schema.add_attribute(":user/age", ValueType::Int64, false);

        let db =
            Arc::new(MesoDb::open(&db_path, schema, cfg.to_core_config()).expect("open MesoDb"));
        let state = AppState::new(Arc::clone(&db), cfg);
        let flight_service = MesoFlightServer::from_state(state);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral Flight listener");
        let addr = listener.local_addr().expect("read local addr");
        let incoming = TcpListenerStream::new(listener).map_ok(|socket| {
            let _ = socket.set_nodelay(true);
            socket
        });

        let server_handle = tokio::spawn(async move {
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

        let client = FlightServiceClient::new(
            channel.unwrap_or_else(|| panic!("failed to connect test Flight client: {last_err:?}")),
        );

        Self {
            _dir: dir,
            server_handle,
            client,
            db,
        }
    }

    async fn shutdown(self) {
        self.server_handle.abort();
        self.db.shutdown().await.expect("shutdown MesoDb");
    }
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

fn single_age_batch(entity_id: u64, age: i64) -> RecordBatch {
    let mut builder = WireBatchBuilder::new(1);
    builder
        .append(&Fact {
            e: entity_id,
            ident: ":user/age".into(),
            v: Value::Int64(age),
            op: true,
            cas_old_v: None,
            valid_time: None,
        })
        .expect("append fact");
    builder.finish().expect("finish RecordBatch")
}

#[tokio::test]
async fn test_flight_auth_multi_batch_atomic_put_flush_and_2d_get() {
    let cfg = ServerConfig {
        api_key: Some("flight-secret".to_string()),
        ..ServerConfig::default()
    };
    let mut env = TestFlightEnv::start(cfg).await;

    // 1. Unauthenticated RPCs must all fail with Code::Unauthenticated
    let err_put = env
        .client
        .do_put(encode_batches(vec![single_age_batch(1, 10)]))
        .await
        .unwrap_err();
    assert_eq!(err_put.code(), Code::Unauthenticated);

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

    let err_action = env
        .client
        .do_action(Action {
            r#type: "flush".to_string(),
            body: Vec::new().into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err_action.code(), Code::Unauthenticated);

    // 2. Authenticated multi-batch do_put (3 separate RecordBatch frames -> 1 atomic tx)
    let auth_val = MetadataValue::from_static("Bearer flight-secret");
    let tx_before = env.db.world_view().next_tx_id;

    let mut put_req_1 = Request::new(encode_batches(vec![
        single_age_batch(1, 10),
        single_age_batch(2, 20),
        single_age_batch(3, 30),
    ]));
    put_req_1
        .metadata_mut()
        .insert("authorization", auth_val.clone());

    let put_ack_1 = env
        .client
        .do_put(put_req_1)
        .await
        .expect("authenticated multi-batch do_put")
        .into_inner()
        .message()
        .await
        .expect("read PutResult")
        .expect("non-empty PutResult");
    let tx_id_1 = u64::from_be_bytes(
        put_ack_1
            .app_metadata
            .as_ref()
            .try_into()
            .expect("8-byte big-endian tx_id"),
    );
    assert_eq!(tx_id_1, tx_before);
    assert_eq!(
        env.db.world_view().next_tx_id,
        tx_before + 1,
        "3 streamed RecordBatches must coalesce into exactly 1 atomic transaction"
    );

    // Second transaction updates entity 1's age from 10 -> 99 for 2D as_of_tx verification
    let mut put_req_2 = Request::new(encode_batches(vec![single_age_batch(1, 99)]));
    put_req_2
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    env.client
        .do_put(put_req_2)
        .await
        .expect("second do_put")
        .into_inner()
        .message()
        .await
        .expect("read second PutResult")
        .expect("non-empty second PutResult");

    // 3. Authenticated do_action("flush")
    let mut flush_req = Request::new(Action {
        r#type: "flush".to_string(),
        body: Vec::new().into(),
    });
    flush_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let flush_res = env
        .client
        .do_action(flush_req)
        .await
        .expect("flush action")
        .into_inner()
        .message()
        .await
        .expect("read flush result")
        .expect("non-empty flush result");
    assert_eq!(flush_res.body.as_ref(), b"ok");

    // 4. Query via get_flight_info + do_get using 2D JSON ticket (as_of_tx = tx_id_1 -> age 10)
    let ticket_2d = FlightQueryTicket {
        query: "[:find ?age :where [1 :user/age ?age]]".to_string(),
        as_of_tx: Some(tx_id_1),
        ..Default::default()
    };
    let mut info_req = Request::new(FlightDescriptor::new_cmd(
        serde_json::to_vec(&ticket_2d).expect("serialize 2D ticket"),
    ));
    info_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let info = env
        .client
        .get_flight_info(info_req)
        .await
        .expect("get_flight_info")
        .into_inner();
    assert_eq!(info.total_records, 1);

    let handoff_ticket = info.endpoint[0].ticket.clone().expect("handoff ticket");
    let mut get_2d_req = Request::new(handoff_ticket);
    get_2d_req
        .metadata_mut()
        .insert("authorization", auth_val.clone());
    let batches_2d = decode_batches(
        env.client
            .do_get(get_2d_req)
            .await
            .expect("do_get 2D")
            .into_inner(),
    )
    .await;
    assert_eq!(batches_2d.len(), 1);
    let hist_age = batches_2d[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64Array")
        .value(0);
    assert_eq!(hist_age, 10);

    // 5. Direct do_get using raw plain-text Datalog string ticket (current state -> age 99)
    let mut get_raw_req = Request::new(Ticket::new("[:find ?age :where [1 :user/age ?age]]"));
    get_raw_req.metadata_mut().insert("authorization", auth_val);
    let batches_raw = decode_batches(
        env.client
            .do_get(get_raw_req)
            .await
            .expect("do_get raw Datalog")
            .into_inner(),
    )
    .await;
    assert_eq!(batches_raw.len(), 1);
    let current_age = batches_raw[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64Array")
        .value(0);
    assert_eq!(current_age, 99);

    env.shutdown().await;
}

#[tokio::test]
async fn test_flight_do_put_cumulative_byte_limit_is_atomic() {
    let cfg = ServerConfig {
        max_body_bytes: 512,
        ..ServerConfig::default()
    };
    let mut env = TestFlightEnv::start(cfg).await;
    let tx_before = env.db.world_view().next_tx_id;

    let mut batches = Vec::with_capacity(4);
    for batch_idx in 0..4u64 {
        let mut builder = WireBatchBuilder::new(8);
        for row_idx in 0..8u64 {
            let eid = batch_idx * 8 + row_idx + 1;
            builder
                .append(&Fact {
                    e: eid,
                    ident: ":user/name".into(),
                    v: Value::String(format!("oversized-user-payload-{eid}")),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                })
                .expect("append fact");
        }
        batches.push(builder.finish().expect("finish batch"));
    }

    let err = env
        .client
        .do_put(encode_batches(batches))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Atomic abort: next_tx_id unchanged and 0 facts committed
    assert_eq!(env.db.world_view().next_tx_id, tx_before);
    let remaining = env
        .db
        .query("[:find ?e ?n :where [?e :user/name ?n]]")
        .await
        .expect("verify empty db");
    let total_rows: usize = remaining.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 0);

    env.shutdown().await;
}

#[tokio::test]
async fn test_flight_do_get_chunking_and_do_action_evict_collision_safe() {
    let mut env = TestFlightEnv::start(ServerConfig::default()).await;

    // 20,000 unique entities: 1..=19_999 (includes 77) plus 12_345_678
    let total_entities = 20_000usize;
    let mut builder = WireBatchBuilder::new(total_entities);
    for eid in 1..=19_999u64 {
        builder
            .append(&Fact {
                e: eid,
                ident: ":user/age".into(),
                v: Value::Int64(eid.cast_signed()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            })
            .expect("append fact");
    }
    builder
        .append(&Fact {
            e: 12_345_678,
            ident: ":user/age".into(),
            v: Value::Int64(88),
            op: true,
            cas_old_v: None,
            valid_time: None,
        })
        .expect("append 8-digit entity");

    env.client
        .do_put(encode_batches(vec![
            builder.finish().expect("finish batch"),
        ]))
        .await
        .expect("ingest 20,000 facts")
        .into_inner()
        .message()
        .await
        .expect("read PutResult")
        .expect("non-empty PutResult");

    // 1. Verify do_get chunking (total == 20,000, every batch <= 8,192 rows)
    let batches = decode_batches(
        env.client
            .do_get(Ticket::new("[:find ?e ?age :where [?e :user/age ?age]]"))
            .await
            .expect("do_get 20,000 rows")
            .into_inner(),
    )
    .await;

    assert!(
        batches.len() >= 3,
        "expected at least 3 chunks for 20,000 rows, got {}",
        batches.len()
    );
    let mut row_count = 0usize;
    for batch in &batches {
        assert!(
            batch.num_rows() <= FLIGHT_SLICE_MAX_ROWS,
            "batch row count {} exceeded FLIGHT_SLICE_MAX_ROWS ({})",
            batch.num_rows(),
            FLIGHT_SLICE_MAX_ROWS
        );
        row_count += batch.num_rows();
    }
    assert_eq!(row_count, total_entities);

    // 2. Evict 12_345_678 via 8-byte UTF-8 decimal payload b"12345678" (collision-safe)
    let evict_dec = env
        .client
        .do_action(Action {
            r#type: "evict".to_string(),
            body: b"12345678".to_vec().into(),
        })
        .await
        .expect("evict 12345678")
        .into_inner()
        .message()
        .await
        .expect("read evict result")
        .expect("non-empty evict result");
    assert_eq!(evict_dec.body.as_ref(), 12_345_678u64.to_le_bytes());

    let check_12345678 = decode_batches(
        env.client
            .do_get(Ticket::new("[:find ?a :where [12345678 :user/age ?a]]"))
            .await
            .expect("query evicted 12345678")
            .into_inner(),
    )
    .await;
    assert_eq!(check_12345678, [] as [arrow::array::RecordBatch; 0]);

    // Confirm entity 77 is still present before binary eviction
    let check_77_before = decode_batches(
        env.client
            .do_get(Ticket::new("[:find ?a :where [77 :user/age ?a]]"))
            .await
            .expect("query entity 77 before eviction")
            .into_inner(),
    )
    .await;
    assert_eq!(check_77_before.len(), 1);
    let age_77 = check_77_before[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64Array")
        .value(0);
    assert_eq!(age_77, 77);

    // 3. Evict 77 via 8-byte little-endian binary payload
    let evict_bin = env
        .client
        .do_action(Action {
            r#type: "evict".to_string(),
            body: 77u64.to_le_bytes().to_vec().into(),
        })
        .await
        .expect("evict 77")
        .into_inner()
        .message()
        .await
        .expect("read evict result")
        .expect("non-empty evict result");
    assert_eq!(evict_bin.body.as_ref(), 77u64.to_le_bytes());

    let check_77_after = decode_batches(
        env.client
            .do_get(Ticket::new("[:find ?a :where [77 :user/age ?a]]"))
            .await
            .expect("query evicted 77")
            .into_inner(),
    )
    .await;
    assert_eq!(check_77_after, [] as [arrow::array::RecordBatch; 0]);

    env.shutdown().await;
}
