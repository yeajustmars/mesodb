// mesodb-server/src/handlers.rs

use std::{fmt::Write as _, sync::Arc};

use arrow::{
    array::{
        Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array,
        LargeBinaryArray, LargeListArray, LargeStringArray, ListArray, StringArray,
        StringViewArray, StructArray, TimestampMicrosecondArray, UInt64Array,
    },
    datatypes::DataType,
    record_batch::RecordBatch,
};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use chrono::{DateTime, SecondsFormat};
use mesodb_core::{
    db::{AttributeSpec, QueryOptions},
    edn::parse_transaction_ops,
    types::{decode_decimal_bytes, format_decimal},
};

use crate::{
    dto::{
        QueryRequest, ResolvedJsonTx, ResolvedWithRequest, SchemaAttributeDto, SchemaRequest,
        SpeculativeTxSource, WithRequest, format_tx_report, parse_edn_query, parse_edn_schema,
        parse_edn_with_request, parse_json_transaction,
    },
    error::ApiError,
    negotiate::{
        RequestBodyFormat, ResponseFormat, build_formatted_response, detect_request_body_format,
        escape_edn_string, escape_json_string, negotiate_format, negotiate_header_format,
    },
    state::AppState,
};

// =============================================================================
// 1. DEPENDENCY-FREE UTF-8 TABULAR FORMATTER
// =============================================================================

/// Renders Arrow `RecordBatch`es into a zero-dependency UTF-8 box-drawing table.
pub fn format_batches_tabular(batches: &[RecordBatch]) -> String {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if total_rows == 0 {
        return "(0 rows)\n".to_string();
    }

    let Some(first_batch) = batches.first() else {
        return "(0 rows)\n".to_string();
    };
    let schema = first_batch.schema();
    let num_cols = schema.fields().len();
    if num_cols == 0 {
        return format!("({total_rows} rows)\n");
    }

    let headers: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    let mut formatted_rows: Vec<Vec<String>> = Vec::with_capacity(total_rows);

    for batch in batches {
        for row_idx in 0..batch.num_rows() {
            let mut row_cells = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                let cell_str = match batch.columns().get(col_idx) {
                    Some(col) => {
                        let mut buf = String::new();
                        format_tabular_cell(&mut buf, col.as_ref(), row_idx, true);
                        buf
                    }
                    None => "nil".to_string(),
                };
                let char_width = cell_str.chars().count();
                if let Some(w) = widths.get_mut(col_idx)
                    && char_width > *w
                {
                    *w = char_width;
                }
                row_cells.push(cell_str);
            }
            formatted_rows.push(row_cells);
        }
    }

    let row_char_est: usize = widths.iter().map(|w| w + 3).sum::<usize>() + 4;
    let mut out = String::with_capacity((total_rows + 5) * row_char_est);

    // Top border: ┌───┬───┐
    push_horizontal_border(&mut out, &widths, '┌', '┬', '┐');

    // Header row: │ col │ col │
    out.push('│');
    for (col_idx, header) in headers.iter().enumerate() {
        out.push(' ');
        out.push_str(header);
        let target_w = widths.get(col_idx).copied().unwrap_or(0);
        let pad = target_w.saturating_sub(header.chars().count());
        for _ in 0..pad {
            out.push(' ');
        }
        out.push_str(" │");
    }
    out.push('\n');

    // Header separator: ├───┼───┤
    push_horizontal_border(&mut out, &widths, '├', '┼', '┤');

    // Data rows
    for row in &formatted_rows {
        out.push('│');
        for (col_idx, cell) in row.iter().enumerate() {
            out.push(' ');
            out.push_str(cell);
            let target_w = widths.get(col_idx).copied().unwrap_or(0);
            let pad = target_w.saturating_sub(cell.chars().count());
            for _ in 0..pad {
                out.push(' ');
            }
            out.push_str(" │");
        }
        out.push('\n');
    }

    // Bottom border: └───┴───┘
    push_horizontal_border(&mut out, &widths, '└', '┴', '┘');
    let _ = writeln!(out, "({total_rows} rows)");

    out
}

fn push_horizontal_border(out: &mut String, widths: &[usize], left: char, mid: char, right: char) {
    out.push(left);
    for (idx, &w) in widths.iter().enumerate() {
        if idx > 0 {
            out.push(mid);
        }
        for _ in 0..(w + 2) {
            out.push('─');
        }
    }
    out.push(right);
    out.push('\n');
}

fn push_sanitized_single_line(out: &mut String, s: &str) {
    for c in s.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
}

fn format_tabular_cell(out: &mut String, column: &dyn Array, row: usize, top_level: bool) {
    if column.is_null(row) {
        out.push_str("nil");
        return;
    }

    match column.data_type() {
        DataType::Boolean => {
            if let Some(arr) = column.as_any().downcast_ref::<BooleanArray>() {
                out.push_str(if arr.value(row) { "true" } else { "false" });
            } else {
                out.push_str("nil");
            }
        }
        DataType::Int64 => {
            if let Some(arr) = column.as_any().downcast_ref::<Int64Array>() {
                let _ = write!(out, "{}", arr.value(row));
            } else {
                out.push_str("nil");
            }
        }
        DataType::UInt64 => {
            if let Some(arr) = column.as_any().downcast_ref::<UInt64Array>() {
                let _ = write!(out, "{}", arr.value(row));
            } else {
                out.push_str("nil");
            }
        }
        DataType::Float64 => {
            if let Some(arr) = column.as_any().downcast_ref::<Float64Array>() {
                let _ = write!(out, "{}", arr.value(row));
            } else {
                out.push_str("nil");
            }
        }
        DataType::Timestamp(_, _) => {
            if let Some(arr) = column.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                let us = arr.value(row);
                if let Some(dt) = DateTime::from_timestamp_micros(us) {
                    out.push_str("#inst \"");
                    out.push_str(&dt.to_rfc3339_opts(SecondsFormat::AutoSi, true));
                    out.push('"');
                } else {
                    let _ = write!(out, "{us}");
                }
            } else if let Some(arr) = column.as_any().downcast_ref::<Int64Array>() {
                let _ = write!(out, "{}", arr.value(row));
            } else {
                out.push_str("nil");
            }
        }
        DataType::Utf8 => {
            if let Some(arr) = column.as_any().downcast_ref::<StringArray>() {
                format_tabular_str(out, arr.value(row), top_level);
            } else {
                out.push_str("nil");
            }
        }
        DataType::Utf8View => {
            if let Some(arr) = column.as_any().downcast_ref::<StringViewArray>() {
                format_tabular_str(out, arr.value(row), top_level);
            } else {
                out.push_str("nil");
            }
        }
        DataType::LargeUtf8 => {
            if let Some(arr) = column.as_any().downcast_ref::<LargeStringArray>() {
                format_tabular_str(out, arr.value(row), top_level);
            } else {
                out.push_str("nil");
            }
        }
        DataType::FixedSizeBinary(16) => {
            if let Some(arr) = column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                && let Ok(b) = <[u8; 16]>::try_from(arr.value(row))
            {
                let _ = write!(
                    out,
                    "#uuid \"{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}\"",
                    b[0],
                    b[1],
                    b[2],
                    b[3],
                    b[4],
                    b[5],
                    b[6],
                    b[7],
                    b[8],
                    b[9],
                    b[10],
                    b[11],
                    b[12],
                    b[13],
                    b[14],
                    b[15]
                );
            } else {
                out.push_str("nil");
            }
        }
        DataType::FixedSizeBinary(17) => {
            if let Some(arr) = column.as_any().downcast_ref::<FixedSizeBinaryArray>()
                && let Ok((mantissa, scale)) = decode_decimal_bytes(arr.value(row))
            {
                out.push_str(&format_decimal(mantissa, scale));
            } else {
                out.push_str("nil");
            }
        }
        DataType::Binary => {
            if let Some(arr) = column.as_any().downcast_ref::<BinaryArray>() {
                out.push_str("#bytes \"");
                for byte in arr.value(row) {
                    let _ = write!(out, "{byte:02x}");
                }
                out.push('"');
            } else {
                out.push_str("nil");
            }
        }
        DataType::LargeBinary => {
            if let Some(arr) = column.as_any().downcast_ref::<LargeBinaryArray>() {
                out.push_str("#bytes \"");
                for byte in arr.value(row) {
                    let _ = write!(out, "{byte:02x}");
                }
                out.push('"');
            } else {
                out.push_str("nil");
            }
        }
        DataType::List(_) => {
            if let Some(arr) = column.as_any().downcast_ref::<ListArray>() {
                let child = arr.value(row);
                out.push('[');
                for i in 0..child.len() {
                    if i > 0 {
                        out.push(' ');
                    }
                    format_tabular_cell(out, child.as_ref(), i, false);
                }
                out.push(']');
            } else {
                out.push_str("nil");
            }
        }
        DataType::LargeList(_) => {
            if let Some(arr) = column.as_any().downcast_ref::<LargeListArray>() {
                let child = arr.value(row);
                out.push('[');
                for i in 0..child.len() {
                    if i > 0 {
                        out.push(' ');
                    }
                    format_tabular_cell(out, child.as_ref(), i, false);
                }
                out.push(']');
            } else {
                out.push_str("nil");
            }
        }
        DataType::Struct(_) => {
            if let Some(arr) = column.as_any().downcast_ref::<StructArray>() {
                out.push('[');
                for (i, field_col) in arr.columns().iter().enumerate() {
                    if i > 0 {
                        out.push(' ');
                    }
                    format_tabular_cell(out, field_col.as_ref(), row, false);
                }
                out.push(']');
            } else {
                out.push_str("nil");
            }
        }
        _ => out.push_str("nil"),
    }
}

fn format_tabular_str(out: &mut String, val: &str, top_level: bool) {
    if top_level {
        push_sanitized_single_line(out, val);
    } else {
        out.push('"');
        out.push_str(&escape_edn_string(val));
        out.push('"');
    }
}

// =============================================================================
// 2. UNAUTHENTICATED LIVENESS & READINESS PROBES
// =============================================================================

/// GET /health
pub async fn handle_health(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    build_probe_response(&state, &headers)
}

/// GET /ready
pub async fn handle_ready(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    build_probe_response(&state, &headers)
}

fn build_probe_response(state: &AppState, headers: &HeaderMap) -> Response {
    let (last_tx_id, attribute_count) = state.health_snapshot();
    let format = negotiate_header_format(headers);
    let body = match format {
        ResponseFormat::Json => format!(
            "{{\"status\":\"ok\",\"last_tx_id\":{last_tx_id},\"attribute_count\":{attribute_count}}}"
        ),
        ResponseFormat::Edn | ResponseFormat::Tabular => format!(
            "{{:status \"ok\" :last-tx-id {last_tx_id} :attribute-count {attribute_count}}}"
        ),
    };
    build_formatted_response(StatusCode::OK, format, body)
}

// =============================================================================
// 3. AUTHENTICATED V1 & LEGACY ENDPOINTS
// =============================================================================

fn ensure_body_within_limit(state: &AppState, body: &[u8]) -> Result<(), ApiError> {
    let max_bytes = state.config.max_body_bytes;
    if body.len() > max_bytes {
        Err(ApiError::PayloadTooLarge(format!(
            "Request body exceeded max_body_bytes limit ({} > {max_bytes})",
            body.len()
        )))
    } else {
        Ok(())
    }
}

fn parse_query_payload(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(QueryRequest, Vec<mesodb_core::db::QueryInput>), ApiError> {
    let body_fmt =
        detect_request_body_format(headers, body).map_err(ApiError::UnsupportedMediaType)?;

    match body_fmt {
        RequestBodyFormat::Edn => {
            let edn_str = std::str::from_utf8(body).map_err(|_| {
                ApiError::BadRequest("EDN query payload is not valid UTF-8".to_string())
            })?;
            let parsed = parse_edn_query(edn_str)?;
            Ok((parsed.request, parsed.core_inputs))
        }
        RequestBodyFormat::Json => {
            let req: QueryRequest = serde_json::from_slice(body)
                .map_err(|e| ApiError::BadRequest(format!("Invalid JSON query request: {e}")))?;
            if req.query.trim().is_empty() {
                return Err(ApiError::BadRequest(
                    "Query string cannot be empty".to_string(),
                ));
            }
            let inputs = req.resolve_core_inputs()?;
            Ok((req, inputs))
        }
    }
}

fn parse_schema_payload(headers: &HeaderMap, body: &[u8]) -> Result<Vec<AttributeSpec>, ApiError> {
    let body_fmt =
        detect_request_body_format(headers, body).map_err(ApiError::UnsupportedMediaType)?;

    match body_fmt {
        RequestBodyFormat::Edn => {
            let edn_str = std::str::from_utf8(body).map_err(|_| {
                ApiError::BadRequest("EDN schema payload is not valid UTF-8".to_string())
            })?;
            parse_edn_schema(edn_str)
        }
        RequestBodyFormat::Json => {
            let trimmed = body.trim_ascii();
            let dtos: Vec<SchemaAttributeDto> = if trimmed.first() == Some(&b'[') {
                serde_json::from_slice(trimmed)
                    .map_err(|e| ApiError::BadRequest(format!("Invalid JSON schema array: {e}")))?
            } else {
                let req: SchemaRequest = serde_json::from_slice(trimmed).map_err(|e| {
                    ApiError::BadRequest(format!("Invalid JSON schema request: {e}"))
                })?;
                req.attributes
            };

            let mut specs = Vec::with_capacity(dtos.len());
            for dto in dtos {
                specs.push(dto.into_attribute_spec()?);
            }
            Ok(specs)
        }
    }
}

fn parse_with_payload(
    state: &AppState,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<ResolvedWithRequest, ApiError> {
    let body_fmt =
        detect_request_body_format(headers, body).map_err(ApiError::UnsupportedMediaType)?;

    match body_fmt {
        RequestBodyFormat::Edn => {
            let edn_str = std::str::from_utf8(body).map_err(|_| {
                ApiError::BadRequest("EDN /with payload is not valid UTF-8".to_string())
            })?;
            parse_edn_with_request(edn_str)
        }
        RequestBodyFormat::Json => {
            let req: WithRequest = serde_json::from_slice(body).map_err(|e| {
                ApiError::BadRequest(format!("Invalid JSON /api/v1/with request: {e}"))
            })?;
            if req.query.trim().is_empty() {
                return Err(ApiError::BadRequest(
                    "Query string cannot be empty".to_string(),
                ));
            }
            let view = state.db.world_view();
            req.into_resolved(&view.schema)
        }
    }
}

/// POST /api/v1/schema (and legacy POST /schema)
pub async fn handle_schema(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    if let Err(err) = ensure_body_within_limit(&state, &body) {
        return err.into_response_with_format(err_fmt);
    }

    let resp_fmt = match negotiate_format(&headers, None, false) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    let specs = match parse_schema_payload(&headers, &body) {
        Ok(s) => s,
        Err(err) => return err.into_response_with_format(resp_fmt),
    };

    match state.propose_schema_full(specs).await {
        Ok(added) => {
            let count = added.len();
            let out = match resp_fmt {
                ResponseFormat::Json => {
                    format!("{{\"status\":\"success\",\"attributes_added\":{count}}}")
                }
                ResponseFormat::Edn | ResponseFormat::Tabular => {
                    format!("{{:status \"success\" :attributes-added {count}}}")
                }
            };
            build_formatted_response(StatusCode::OK, resp_fmt, out)
        }
        Err(err) => err.into_response_with_format(resp_fmt),
    }
}

/// POST /api/v1/transact (and legacy POST /transact)
pub async fn handle_transact(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    if let Err(err) = ensure_body_within_limit(&state, &body) {
        return err.into_response_with_format(err_fmt);
    }

    let resp_fmt = match negotiate_format(&headers, None, false) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    let body_fmt = match detect_request_body_format(&headers, &body) {
        Ok(fmt) => fmt,
        Err(msg) => {
            return ApiError::UnsupportedMediaType(msg).into_response_with_format(resp_fmt);
        }
    };

    let tx_res = match body_fmt {
        RequestBodyFormat::Edn => match std::str::from_utf8(&body) {
            Ok(edn_str) => state.propose_edn(edn_str, None).await,
            Err(_) => Err(ApiError::BadRequest(
                "EDN transaction payload is not valid UTF-8".to_string(),
            )),
        },
        RequestBodyFormat::Json => {
            let view = state.db.world_view();
            match parse_json_transaction(&body, &view.schema) {
                Ok(ResolvedJsonTx::Facts { facts, tx_time }) => {
                    state.propose_facts(facts, tx_time).await
                }
                Ok(ResolvedJsonTx::Ops { ops, tx_time }) => state.propose_ops(ops, tx_time).await,
                Err(err) => Err(err),
            }
        }
    };

    match tx_res {
        Ok(report) => {
            let out = format_tx_report(&report, resp_fmt);
            build_formatted_response(StatusCode::OK, resp_fmt, out)
        }
        Err(err) => err.into_response_with_format(resp_fmt),
    }
}

/// POST /api/v1/query (and legacy POST /query)
pub async fn handle_query(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    if let Err(err) = ensure_body_within_limit(&state, &body) {
        return err.into_response_with_format(err_fmt);
    }

    let (req, core_inputs) = match parse_query_payload(&headers, &body) {
        Ok(parsed) => parsed,
        Err(err) => return err.into_response_with_format(err_fmt),
    };

    let resp_fmt = match negotiate_format(&headers, req.format.as_deref(), true) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    let timeout = state.config.effective_timeout(req.timeout_ms);
    let opts = QueryOptions {
        as_of: req.as_of,
        as_of_tx: req.as_of_tx,
        as_of_tx_time: req.as_of_tx_time,
        format: resp_fmt.to_core_output_format(),
        rules: req.rules,
        history: req.history,
        inputs: core_inputs,
    };

    let query_fut = async {
        match resp_fmt {
            ResponseFormat::Edn => state.db.query_edn_with_options(&req.query, opts).await,
            ResponseFormat::Json => state.db.query_json_with_options(&req.query, opts).await,
            ResponseFormat::Tabular => state
                .db
                .query_with_options(&req.query, opts)
                .await
                .map(|batches| format_batches_tabular(&batches)),
        }
    };

    match tokio::time::timeout(timeout, query_fut).await {
        Ok(Ok(out_str)) => build_formatted_response(StatusCode::OK, resp_fmt, out_str),
        Ok(Err(meso_err)) => ApiError::from(meso_err).into_response_with_format(resp_fmt),
        Err(_) => ApiError::Timeout(format!("Query timed out after {} ms", timeout.as_millis()))
            .into_response_with_format(resp_fmt),
    }
}

/// POST /api/v1/explain
pub async fn handle_explain(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    if let Err(err) = ensure_body_within_limit(&state, &body) {
        return err.into_response_with_format(err_fmt);
    }

    let (req, core_inputs) = match parse_query_payload(&headers, &body) {
        Ok(parsed) => parsed,
        Err(err) => return err.into_response_with_format(err_fmt),
    };

    let resp_fmt = match negotiate_format(&headers, req.format.as_deref(), false) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    let opts = QueryOptions {
        as_of: req.as_of,
        as_of_tx: req.as_of_tx,
        as_of_tx_time: req.as_of_tx_time,
        format: resp_fmt.to_core_output_format(),
        rules: req.rules,
        history: req.history,
        inputs: core_inputs,
    };

    match state.db.explain(&req.query, opts) {
        Ok(plan) => {
            let out = match resp_fmt {
                ResponseFormat::Json => {
                    format!("{{\"plan\":\"{}\"}}", escape_json_string(&plan))
                }
                ResponseFormat::Edn | ResponseFormat::Tabular => {
                    format!("{{:plan \"{}\"}}", escape_edn_string(&plan))
                }
            };
            build_formatted_response(StatusCode::OK, resp_fmt, out)
        }
        Err(meso_err) => ApiError::from(meso_err).into_response_with_format(resp_fmt),
    }
}

/// POST /api/v1/with
pub async fn handle_with(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    if let Err(err) = ensure_body_within_limit(&state, &body) {
        return err.into_response_with_format(err_fmt);
    }

    let resolved = match parse_with_payload(&state, &headers, &body) {
        Ok(r) => r,
        Err(err) => return err.into_response_with_format(err_fmt),
    };

    let resp_fmt = match negotiate_format(&headers, resolved.query.format.as_deref(), true) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    let spec_res = match (resolved.tx, resolved.tx_time) {
        (SpeculativeTxSource::Edn(edn_str), None) => state.db.with_edn(&edn_str),
        (SpeculativeTxSource::Edn(edn_str), Some(t)) => {
            parse_transaction_ops(&edn_str).and_then(|ops| state.db.with_at(ops, t))
        }
        (SpeculativeTxSource::Ops(ops), None) => state.db.with(ops),
        (SpeculativeTxSource::Ops(ops), Some(t)) => state.db.with_at(ops, t),
    };

    let spec_db = match spec_res {
        Ok(s) => s,
        Err(meso_err) => return ApiError::from(meso_err).into_response_with_format(resp_fmt),
    };

    let timeout = state.config.effective_timeout(resolved.query.timeout_ms);
    let opts = QueryOptions {
        as_of: resolved.query.as_of,
        as_of_tx: resolved.query.as_of_tx,
        as_of_tx_time: resolved.query.as_of_tx_time,
        format: resp_fmt.to_core_output_format(),
        rules: resolved.query.rules,
        history: resolved.query.history,
        inputs: resolved.core_inputs,
    };

    let query_str = resolved.query.query;
    let query_fut = async move {
        match resp_fmt {
            ResponseFormat::Edn => spec_db.query_edn_with_options(&query_str, opts).await,
            ResponseFormat::Json => spec_db.query_json_with_options(&query_str, opts).await,
            ResponseFormat::Tabular => spec_db
                .query_with_options(&query_str, opts)
                .await
                .map(|batches| format_batches_tabular(&batches)),
        }
    };

    match tokio::time::timeout(timeout, query_fut).await {
        Ok(Ok(out_str)) => build_formatted_response(StatusCode::OK, resp_fmt, out_str),
        Ok(Err(meso_err)) => ApiError::from(meso_err).into_response_with_format(resp_fmt),
        Err(_) => ApiError::Timeout(format!("Query timed out after {} ms", timeout.as_millis()))
            .into_response_with_format(resp_fmt),
    }
}

/// POST /api/v1/flush
pub async fn handle_flush(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    let resp_fmt = match negotiate_format(&headers, None, false) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    match state.flush_local().await {
        Ok(()) => {
            let out = match resp_fmt {
                ResponseFormat::Json => "{\"status\":\"flushed\"}".to_string(),
                ResponseFormat::Edn | ResponseFormat::Tabular => {
                    "{:status \"flushed\"}".to_string()
                }
            };
            build_formatted_response(StatusCode::OK, resp_fmt, out)
        }
        Err(err) => err.into_response_with_format(resp_fmt),
    }
}

/// POST /api/v1/compact
pub async fn handle_compact(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    let resp_fmt = match negotiate_format(&headers, None, false) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    match state.compact_local().await {
        Ok(()) => {
            let out = match resp_fmt {
                ResponseFormat::Json => "{\"status\":\"compacted\"}".to_string(),
                ResponseFormat::Edn | ResponseFormat::Tabular => {
                    "{:status \"compacted\"}".to_string()
                }
            };
            build_formatted_response(StatusCode::OK, resp_fmt, out)
        }
        Err(err) => err.into_response_with_format(resp_fmt),
    }
}

/// DELETE /api/v1/entities/{id}
pub async fn handle_evict_entity(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(raw_id): Path<String>,
) -> Response {
    let err_fmt = negotiate_header_format(&headers);
    let resp_fmt = match negotiate_format(&headers, None, false) {
        Ok(fmt) => fmt,
        Err(msg) => return ApiError::BadRequest(msg).into_response_with_format(err_fmt),
    };

    let Ok(entity_id) = raw_id.trim().parse::<u64>() else {
        return ApiError::BadRequest(format!("Invalid entity ID: '{raw_id}'"))
            .into_response_with_format(resp_fmt);
    };

    match state.propose_evict(entity_id).await {
        Ok(()) => {
            let out = match resp_fmt {
                ResponseFormat::Json => {
                    format!("{{\"status\":\"evicted\",\"entity_id\":{entity_id}}}")
                }
                ResponseFormat::Edn | ResponseFormat::Tabular => {
                    format!("{{:status \"evicted\" :entity-id {entity_id}}}")
                }
            };
            build_formatted_response(StatusCode::OK, resp_fmt, out)
        }
        Err(err) => err.into_response_with_format(resp_fmt),
    }
}

#[cfg(test)]
mod tests {
    use axum::http::{HeaderValue, header};
    use mesodb_core::{config::Config, db::MesoDb, schema::SchemaMap};
    use serde_json::Value as JsonValue;
    use tempfile::TempDir;

    use super::*;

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
        let (s_status, s_json) = extract_json(
            handle_schema(State(Arc::clone(&state)), json_headers(), schema_body).await,
        )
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
        let (tx_status, tx_json) = extract_json(
            handle_transact(State(Arc::clone(&state)), json_headers(), tx_ops_body).await,
        )
        .await;
        assert_eq!(tx_status, StatusCode::OK, "JSON transact failed: {tx_json}");
        assert_eq!(tx_json["datom_count"], 3);
        assert_eq!(tx_json["datoms_written"], 3);
        let alice_id = tx_json["tempids"]["alice"].as_u64().unwrap();
        assert!(alice_id >= 1_000_000);

        let edn_tx_body = Bytes::from_static(
            br#"[{:db/id 2 :user/email "bob@example.com" :user/name "Bob" :user/age 40}]"#,
        );
        let (etx_status, _, etx_edn) = extract_text(
            handle_transact(State(Arc::clone(&state)), edn_headers(), edn_tx_body).await,
        )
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
            extract_json(handle_with(State(Arc::clone(&state)), json_headers(), with_body).await)
                .await;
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
                Bytes::from_static(
                    br#"{"query": "[:find (count ?e) . :where [?e :user/name ?n]]"}"#,
                ),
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
}
