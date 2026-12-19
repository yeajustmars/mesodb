// mesodb-server/src/flight.rs

//! Apache Arrow Flight gRPC service implementation for high-throughput `MesoDB` ingestion and queries.

use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use arrow::{datatypes::SchemaRef, ipc::writer::IpcWriteOptions, record_batch::RecordBatch};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, Result as ArrowFlightResult,
    SchemaAsIpc, SchemaResult, Ticket, decode::FlightRecordBatchStream,
    encode::FlightDataEncoderBuilder, error::FlightError, flight_service_server::FlightService,
};
use futures::{Stream, StreamExt};
use mesodb_core::{
    db::{MesoDb, OutputFormat, QueryOptions},
    transactor::Fact,
    wire::parse_wire_batch,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::{auth::verify_flight_auth, error::map_meso_error_to_tonic, state::AppState};

const PREPARED_CACHE_MAX_ENTRIES: usize = 16;
const PREPARED_CACHE_MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;

/// Maximum rows per outbound Arrow Flight `RecordBatch` frame.
pub const FLIGHT_SLICE_MAX_ROWS: usize = 8_192;

/// Bounded MPSC channel capacity providing consumer backpressure on `do_get` streams.
pub const FLIGHT_STREAM_CHANNEL_CAP: usize = 4;

struct PreparedFlightResult {
    id: u64,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

/// Wire envelope accepted by `get_flight_info` (`FlightDescriptor.cmd`) and `do_get` (`Ticket.ticket`).
///
/// Backwards-compatible with [`crate::dto::QueryRequest`] JSON payloads while adding
/// 2D bitemporal coordinates (`as_of_tx`, `as_of_tx_time`), `history`, `timeout_ms`,
/// and internal single-use `prepared_id` handoff tokens.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FlightQueryTicket {
    /// Datalog query string to execute.
    pub query: String,
    /// Optional valid-time coordinate in Unix microseconds.
    pub as_of: Option<i64>,
    /// Optional transaction-ID coordinate for 2D bitemporal time travel.
    pub as_of_tx: Option<u64>,
    /// Optional transaction-timestamp coordinate (Unix microseconds) for 2D bitemporal time travel.
    pub as_of_tx_time: Option<i64>,
    /// When `true`, queries complete bitemporal history (assertions and retractions).
    pub history: bool,
    /// Optional Datalog ruleset source string.
    pub rules: Option<String>,
    /// Optional per-request timeout in milliseconds (clamped by `ServerConfig::default_query_timeout_ms`).
    pub timeout_ms: Option<u64>,
    /// Internal single-use token linking a `get_flight_info` pre-execution result to a subsequent `do_get`.
    pub prepared_id: Option<u64>,
}

/// Parses an Arrow Flight `Ticket` or `FlightDescriptor.cmd` byte payload into a [`FlightQueryTicket`].
///
/// Supports:
/// 1. Internal prepared handoff JSON envelopes (`prepared_id` + query options)
/// 2. 2D bitemporal JSON tickets ([`crate::dto::QueryRequest`] / [`FlightQueryTicket`])
/// 3. Raw plain-text UTF-8 Datalog strings (e.g., `[:find ?e :where [?e :user/name ?n]]`)
///
/// # Errors
///
/// Returns [`Status`] with `Code::InvalidArgument` if `bytes` is empty, invalid JSON, non-UTF-8,
/// or contains an empty query string.
pub fn parse_flight_ticket(bytes: &[u8]) -> Result<FlightQueryTicket, Status> {
    let trimmed = bytes.trim_ascii();
    if trimmed.is_empty() {
        return Err(Status::invalid_argument("Empty Flight query ticket"));
    }

    if trimmed.first() == Some(&b'{') {
        let ticket: FlightQueryTicket = serde_json::from_slice(trimmed)
            .map_err(|e| Status::invalid_argument(format!("Invalid JSON Flight ticket: {e}")))?;
        if ticket.query.trim().is_empty() {
            return Err(Status::invalid_argument("Query string cannot be empty"));
        }
        Ok(ticket)
    } else {
        let raw_str = std::str::from_utf8(trimmed).map_err(|_| {
            Status::invalid_argument("Ticket is neither valid JSON nor UTF-8 Datalog")
        })?;
        Ok(FlightQueryTicket {
            query: raw_str.to_string(),
            ..Default::default()
        })
    }
}

/// Parses an `"evict"` `do_action` payload as either a UTF-8 decimal `EntityId`
/// or an 8-byte little-endian binary `u64`.
///
/// ASCII decimal digits are checked before the 8-byte binary fallback so 8-digit
/// decimal strings (such as `b"12345678"`) never collide with binary `u64` payloads.
///
/// # Errors
///
/// Returns [`Status`] with `Code::InvalidArgument` if `bytes` is empty, not valid decimal digits
/// within `u64` range, and not an 8-byte binary slice.
pub fn parse_evict_entity_id(bytes: &[u8]) -> Result<u64, Status> {
    if bytes.is_empty() {
        return Err(Status::invalid_argument(
            "Empty evict payload: expected UTF-8 decimal EntityId or 8-byte LE u64",
        ));
    }

    let trimmed = bytes.trim_ascii();
    if !trimmed.is_empty() && trimmed.iter().all(u8::is_ascii_digit) {
        let s = std::str::from_utf8(trimmed).map_err(|_| {
            Status::invalid_argument(
                "Invalid evict payload: expected UTF-8 decimal EntityId or 8-byte LE u64",
            )
        })?;
        s.parse::<u64>().map_err(|e| {
            Status::invalid_argument(format!(
                "Invalid decimal EntityId '{s}' in evict payload: {e}"
            ))
        })
    } else if let Ok(arr) = <[u8; 8]>::try_from(bytes) {
        Ok(u64::from_le_bytes(arr))
    } else {
        Err(Status::invalid_argument(
            "Invalid evict payload: expected UTF-8 decimal EntityId or 8-byte LE u64",
        ))
    }
}

/// Tonic Apache Arrow [`FlightService`] implementation backed by [`AppState`].
///
/// Supports `get_flight_info`, `do_get` (with zero-copy 8,192-row slicing and bounded backpressure),
/// `do_put` (atomic multi-batch ingestion with cumulative `max_body_bytes` enforcement),
/// `list_actions`, and `do_action` (`"flush"`, `"compact"`, `"evict"`).
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let rt = tokio::runtime::Runtime::new()?;
/// # rt.block_on(async {
/// use std::sync::Arc;
/// use mesodb_core::{Config, MesoDb, SchemaMap};
/// use mesodb_server::{flight::MesoFlightServer, state::AppState};
///
/// let dir = tempfile::tempdir()?;
/// let db = Arc::new(MesoDb::open(
///     dir.path().join("flight.db"),
///     SchemaMap::new(),
///     Config::embedded(),
/// )?);
/// let state = AppState::with_default_config(Arc::clone(&db));
/// let flight = MesoFlightServer::from_state(state);
/// assert!(Arc::ptr_eq(&flight.state().db, &db));
/// db.shutdown().await?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })
/// # }
/// ```
pub struct MesoFlightServer {
    state: Arc<AppState>,
    prepared_cache: Mutex<VecDeque<PreparedFlightResult>>,
    next_prepared_id: AtomicU64,
}

impl MesoFlightServer {
    /// Creates a [`MesoFlightServer`] backed by [`crate::config::ServerConfig::default`].
    pub fn new(db: Arc<MesoDb>) -> Self {
        Self::from_state(AppState::with_default_config(db))
    }

    /// Creates a [`MesoFlightServer`] sharing the unified [`AppState`].
    pub fn from_state(state: Arc<AppState>) -> Self {
        Self {
            state,
            prepared_cache: Mutex::new(VecDeque::with_capacity(PREPARED_CACHE_MAX_ENTRIES)),
            next_prepared_id: AtomicU64::new(1),
        }
    }

    /// Returns a reference to the underlying [`AppState`].
    pub fn state(&self) -> &Arc<AppState> {
        &self.state
    }

    fn store_prepared(&self, schema: SchemaRef, batches: Vec<RecordBatch>) -> Option<u64> {
        let total_mem: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        if total_mem > PREPARED_CACHE_MAX_BATCH_BYTES {
            return None;
        }

        let id = self.next_prepared_id.fetch_add(1, Ordering::Relaxed);
        let mut cache = self.prepared_cache.lock();
        while cache.len() >= PREPARED_CACHE_MAX_ENTRIES {
            cache.pop_front();
        }
        cache.push_back(PreparedFlightResult {
            id,
            schema,
            batches,
        });
        Some(id)
    }

    fn take_prepared(&self, id: u64) -> Option<(SchemaRef, Vec<RecordBatch>)> {
        let mut cache = self.prepared_cache.lock();
        let pos = cache.iter().position(|entry| entry.id == id)?;
        cache.remove(pos).map(|entry| (entry.schema, entry.batches))
    }

    async fn execute_ticket_query(
        &self,
        ticket: &FlightQueryTicket,
    ) -> Result<(SchemaRef, Vec<RecordBatch>), Status> {
        let timeout = self.state.config.effective_timeout(ticket.timeout_ms);
        let opts = QueryOptions {
            as_of: ticket.as_of,
            as_of_tx: ticket.as_of_tx,
            as_of_tx_time: ticket.as_of_tx_time,
            format: OutputFormat::Arrow,
            rules: ticket.rules.clone(),
            history: ticket.history,
            inputs: Vec::new(),
        };

        let query_res = tokio::time::timeout(
            timeout,
            self.state.db.query_with_options(&ticket.query, opts),
        )
        .await
        .map_err(|_| {
            Status::deadline_exceeded(format!("Query timed out after {} ms", timeout.as_millis()))
        })?;

        let batches = query_res.map_err(map_meso_error_to_tonic)?;
        let schema = match batches.first() {
            Some(first) => first.schema(),
            None => Arc::new(arrow::datatypes::Schema::empty()),
        };

        Ok((schema, batches))
    }
}

#[tonic::async_trait]
impl FlightService for MesoFlightServer {
    type HandshakeStream =
        Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send + 'static>>;
    type ListFlightsStream =
        Pin<Box<dyn Stream<Item = Result<FlightInfo, Status>> + Send + 'static>>;
    type DoGetStream = Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;
    type DoPutStream = Pin<Box<dyn Stream<Item = Result<PutResult, Status>> + Send + 'static>>;
    type DoActionStream =
        Pin<Box<dyn Stream<Item = Result<ArrowFlightResult, Status>> + Send + 'static>>;
    type ListActionsStream =
        Pin<Box<dyn Stream<Item = Result<ActionType, Status>> + Send + 'static>>;
    type DoExchangeStream =
        Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send + 'static>>;

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        verify_flight_auth(request.metadata(), self.state.config.api_key.as_deref())?;

        let raw_ticket = request.into_inner().ticket;
        let ticket_req = parse_flight_ticket(&raw_ticket)?;

        let (schema, mut batches) =
            match ticket_req.prepared_id.and_then(|id| self.take_prepared(id)) {
                Some(prepared) => prepared,
                None => self.execute_ticket_query(&ticket_req).await?,
            };

        batches.retain(|b| b.num_rows() > 0);
        if batches.is_empty() {
            return Ok(Response::new(Box::pin(futures::stream::empty())));
        }

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch, FlightError>>(
            FLIGHT_STREAM_CHANNEL_CAP,
        );

        tokio::spawn(async move {
            for batch in batches {
                let total = batch.num_rows();
                if total <= FLIGHT_SLICE_MAX_ROWS {
                    if tx.send(Ok(batch)).await.is_err() {
                        return;
                    }
                } else {
                    let mut offset = 0;
                    while offset < total {
                        let len = (total - offset).min(FLIGHT_SLICE_MAX_ROWS);
                        let chunk = batch.slice(offset, len);
                        if tx.send(Ok(chunk)).await.is_err() {
                            return;
                        }
                        offset += len;
                    }
                }
            }
        });

        let batch_stream = ReceiverStream::new(rx);
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map(|res| res.map_err(|e| Status::internal(format!("Flight encoding error: {e}"))));

        Ok(Response::new(Box::pin(flight_data_stream)))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        verify_flight_auth(request.metadata(), self.state.config.api_key.as_deref())?;

        let tx_time = match request.metadata().get("x-mesodb-tx-time") {
            Some(raw_val) => {
                let raw_str = raw_val.to_str().map_err(|_| {
                    Status::invalid_argument("Invalid x-mesodb-tx-time metadata header: non-ASCII")
                })?;
                let ts = raw_str.trim().parse::<i64>().map_err(|e| {
                    Status::invalid_argument(format!(
                        "Invalid x-mesodb-tx-time metadata header '{raw_str}': {e}"
                    ))
                })?;
                Some(ts)
            }
            None => None,
        };

        let max_bytes = self.state.config.max_body_bytes;
        let stream = request.into_inner();

        let mut cumulative_bytes: usize = 0;
        let mapped_stream = stream.map(move |res| match res {
            Ok(frame) => {
                let frame_bytes = frame
                    .data_header
                    .len()
                    .saturating_add(frame.data_body.len());
                cumulative_bytes = cumulative_bytes.saturating_add(frame_bytes);
                if cumulative_bytes > max_bytes {
                    Err(FlightError::Tonic(Box::new(Status::resource_exhausted(
                        format!(
                            "Flight do_put stream exceeded max_body_bytes limit ({cumulative_bytes} > {max_bytes})"
                        ),
                    ))))
                } else {
                    Ok(frame)
                }
            }
            Err(status) => Err(FlightError::Tonic(Box::new(status))),
        });

        let mut batch_stream = FlightRecordBatchStream::new_from_flight_data(mapped_stream);
        let mut all_facts: Vec<Fact> = Vec::new();

        while let Some(batch_result) = batch_stream.next().await {
            let batch = match batch_result {
                Ok(b) => b,
                Err(FlightError::Tonic(boxed_status)) => return Err(*boxed_status),
                Err(other) => {
                    return Err(Status::invalid_argument(format!(
                        "Failed to decode Arrow Flight batch: {other}"
                    )));
                }
            };

            if batch.num_rows() == 0 {
                continue;
            }

            let mut batch_facts = parse_wire_batch(&batch).map_err(map_meso_error_to_tonic)?;
            all_facts.reserve(batch_facts.len());
            all_facts.append(&mut batch_facts);
        }

        let report = self
            .state
            .propose_facts(all_facts, tx_time)
            .await
            .map_err(super::error::ApiError::into_tonic_status)?;

        let put_result = PutResult {
            app_metadata: report.tx_id.to_be_bytes().to_vec().into(),
        };

        let output_stream = futures::stream::iter([Ok(put_result)]);
        Ok(Response::new(Box::pin(output_stream)))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        verify_flight_auth(request.metadata(), self.state.config.api_key.as_deref())?;

        let action = request.into_inner();
        let result = match action.r#type.trim() {
            "flush" => {
                self.state
                    .flush_local()
                    .await
                    .map_err(super::error::ApiError::into_tonic_status)?;
                ArrowFlightResult {
                    body: b"ok".to_vec().into(),
                }
            }
            "compact" => {
                self.state
                    .compact_local()
                    .await
                    .map_err(super::error::ApiError::into_tonic_status)?;
                ArrowFlightResult {
                    body: b"ok".to_vec().into(),
                }
            }
            "evict" => {
                let entity_id = parse_evict_entity_id(action.body.as_ref())?;
                self.state
                    .propose_evict(entity_id)
                    .await
                    .map_err(super::error::ApiError::into_tonic_status)?;
                ArrowFlightResult {
                    body: entity_id.to_le_bytes().to_vec().into(),
                }
            }
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Unsupported Flight action: '{}'. Supported actions: flush, compact, evict",
                    action.r#type
                )));
            }
        };

        let output_stream = futures::stream::iter([Ok(result)]);
        Ok(Response::new(Box::pin(output_stream)))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not implemented"))
    }

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake not implemented"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights not implemented"))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        verify_flight_auth(request.metadata(), self.state.config.api_key.as_deref())?;

        let descriptor = request.into_inner();
        let mut ticket_req = parse_flight_ticket(&descriptor.cmd)?;
        ticket_req.prepared_id = None;

        let (schema, batches) = self.execute_ticket_query(&ticket_req).await?;
        let total_rows: i64 = batches
            .iter()
            .map(|b| i64::try_from(b.num_rows()).unwrap_or(i64::MAX))
            .sum();

        ticket_req.prepared_id = self.store_prepared(Arc::clone(&schema), batches);
        let ticket_bytes = serde_json::to_vec(&ticket_req)
            .map_err(|e| Status::internal(format!("Failed to serialize Flight ticket: {e}")))?;

        let options = IpcWriteOptions::default();
        let schema_bytes = FlightData::from(SchemaAsIpc::new(&schema, &options)).data_header;

        let ticket = Ticket {
            ticket: ticket_bytes.into(),
        };

        let endpoint = FlightEndpoint {
            ticket: Some(ticket),
            location: vec![],
            app_metadata: tonic::codegen::Bytes::new(),
            expiration_time: None,
        };

        let info = FlightInfo {
            schema: schema_bytes,
            flight_descriptor: Some(descriptor),
            endpoint: vec![endpoint],
            total_records: total_rows,
            total_bytes: -1,
            app_metadata: tonic::codegen::Bytes::new(),
            ordered: false,
        };

        Ok(Response::new(info))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema not implemented"))
    }

    async fn list_actions(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        verify_flight_auth(request.metadata(), self.state.config.api_key.as_deref())?;

        let actions = [
            Ok(ActionType {
                r#type: "flush".to_string(),
                description: "Flush pending RAM batches to Parquet and Tier-1 indexes".to_string(),
            }),
            Ok(ActionType {
                r#type: "compact".to_string(),
                description: "Flush RAM batches and compact bitemporal Parquet files".to_string(),
            }),
            Ok(ActionType {
                r#type: "evict".to_string(),
                description: "Physically erase an EntityId across WAL, indexes, and Parquet"
                    .to_string(),
            }),
        ];

        Ok(Response::new(Box::pin(futures::stream::iter(actions))))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not implemented"))
    }
}

#[cfg(test)]
mod tests {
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

        let db = Arc::new(
            MesoDb::open(dir.path().join("test.db"), schema, CoreConfig::default()).unwrap(),
        );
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
            query: r"[:find ?name ?age :where [?e :user/name ?name] [?e :user/age ?age]]"
                .to_string(),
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
            query: r"[:find ?name :where [?e :user/name ?name] WAIT THIS IS NOT DATALOG]"
                .to_string(),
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
}
