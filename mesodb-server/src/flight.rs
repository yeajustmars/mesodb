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

use crate::{
    auth::verify_flight_auth,
    dto::{WireQueryInput, resolve_wire_inputs},
    error::{ApiError, map_meso_error_to_tonic},
    state::AppState,
};

#[cfg(test)]
#[path = "tests/flight_tests.rs"]
mod tests;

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
/// 2D bitemporal coordinates (`as_of_tx`, `as_of_tx_time`), `history`, `:in` `inputs`,
/// `timeout_ms`, and internal single-use `prepared_id` handoff tokens.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FlightQueryTicket {
    /// Datalog query string to execute.
    pub query: String,
    /// Optional valid-time coordinate in Unix microseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<i64>,
    /// Optional transaction-ID coordinate for 2D bitemporal time travel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of_tx: Option<u64>,
    /// Optional transaction-timestamp coordinate (Unix microseconds) for 2D bitemporal time travel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of_tx_time: Option<i64>,
    /// When `true`, queries complete bitemporal history (assertions and retractions).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history: bool,
    /// Optional Datalog ruleset source string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules: Option<String>,
    /// Positional `:in` parameter bindings (`Scalar`, `Collection`, `Tuple`, `Relation`, or `Rules`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<WireQueryInput>,
    /// Optional per-request timeout in milliseconds (clamped by `ServerConfig::default_query_timeout_ms`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Internal single-use token linking a `get_flight_info` pre-execution result to a subsequent `do_get`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
        let core_inputs =
            resolve_wire_inputs(&ticket.inputs).map_err(ApiError::into_tonic_status)?;

        let timeout = self.state.config.effective_timeout(ticket.timeout_ms);
        let opts = QueryOptions {
            as_of: ticket.as_of,
            as_of_tx: ticket.as_of_tx,
            as_of_tx_time: ticket.as_of_tx_time,
            format: OutputFormat::Arrow,
            rules: ticket.rules.clone(),
            history: ticket.history,
            inputs: core_inputs,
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
