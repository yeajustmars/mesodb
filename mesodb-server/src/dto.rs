// mesodb-server/src/dto.rs

//! JSON and EDN request/response DTOs and value parsers for schema, transaction, query, and `with` endpoints.

use std::{borrow::Cow, collections::BTreeMap, fmt::Write as _};

use chrono::{DateTime, NaiveDate};
use mesodb_core::{
    db::{AttributeSpec, QueryInput},
    edn::parse_transaction_ops,
    schema::{Cardinality, SchemaMap, UniqueMode, ValueType},
    transactor::{EntityRef, Fact, TxOp, TxReport, TxValue},
    types::{MAX_DECIMAL_SCALE, Value},
};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::{
    error::ApiError,
    negotiate::{ResponseFormat, escape_edn_string, escape_json_string},
};

/// JSON error response envelope.
#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    /// Human-readable error message.
    pub error: String,
}

// =============================================================================
// 1. SCHEMA DTOs (JSON & EDN)
// =============================================================================

/// JSON request payload for `POST /api/v1/schema`.
#[derive(Debug, Clone, Deserialize)]
pub struct SchemaRequest {
    /// List of attribute definitions to register.
    pub attributes: Vec<SchemaAttributeDto>,
}

/// JSON attribute definition accepted inside [`SchemaRequest`].
#[derive(Debug, Clone, Deserialize)]
pub struct SchemaAttributeDto {
    /// Namespaced keyword identifier starting with `:` (e.g., `":user/email"`).
    pub ident: String,
    /// Declared value type name (e.g., `"String"`, `":db.type/string"`, `"Int64"`).
    pub value_type: String,
    /// Optional cardinality (`"one"` or `"many"`); defaults to `"one"`.
    pub cardinality: Option<String>,
    /// Optional uniqueness mode (`"none"`, `"value"`, or `"identity"`).
    pub unique: Option<String>,
    /// Legacy boolean uniqueness flag used when `unique` is omitted.
    pub is_unique: bool,
    /// Marks a `Ref` attribute as owning child component entities.
    pub is_component: bool,
    /// Marks whether historical versions of this attribute may be omitted during compaction.
    pub no_history: bool,
}

impl SchemaAttributeDto {
    /// Validates and converts this DTO into a core [`AttributeSpec`].
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::BadRequest`] if `ident` is empty or does not start with `:`, or if
    /// `value_type`, `cardinality`, or `unique` contains an unrecognized value.
    pub fn into_attribute_spec(self) -> Result<AttributeSpec, ApiError> {
        let ident = self.ident.trim();
        if ident.is_empty() {
            return Err(ApiError::BadRequest(
                "Schema attribute 'ident' cannot be empty".to_string(),
            ));
        }
        if !ident.starts_with(':') || ident.len() < 2 {
            return Err(ApiError::BadRequest(format!(
                "Schema attribute ident '{ident}' must start with ':'"
            )));
        }

        let value_type = parse_value_type_str(&self.value_type)?;
        let cardinality = match self.cardinality.as_deref() {
            None => Cardinality::One,
            Some(raw) => parse_cardinality_str(raw)?,
        };
        let unique = match self.unique.as_deref() {
            None => {
                if self.is_unique {
                    UniqueMode::Value
                } else {
                    UniqueMode::None
                }
            }
            Some(raw) => parse_unique_mode_str(raw)?,
        };

        Ok(AttributeSpec::new(ident.to_string(), value_type)
            .cardinality(cardinality)
            .unique(unique)
            .is_component(self.is_component)
            .no_history(self.no_history))
    }
}

/// Parses a JSON or EDN value-type name into a core [`ValueType`].
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `raw` does not match any of the 10 supported `ValueType`s.
pub fn parse_value_type_str(raw: &str) -> Result<ValueType, ApiError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "boolean" | "bool" | ":boolean" | ":bool" | ":db.type/boolean" => Ok(ValueType::Boolean),
        "int64" | "int" | "long" | ":int64" | ":int" | ":long" | ":db.type/long"
        | ":db.type/int64" => Ok(ValueType::Int64),
        "float64" | "float" | "double" | ":float64" | ":float" | ":double" | ":db.type/double"
        | ":db.type/float64" => Ok(ValueType::Float64),
        "string" | ":string" | ":db.type/string" => Ok(ValueType::String),
        "ref" | ":ref" | ":db.type/ref" => Ok(ValueType::Ref),
        "timestamp" | "instant" | ":timestamp" | ":instant" | ":db.type/instant"
        | ":db.type/timestamp" => Ok(ValueType::Timestamp),
        "uuid" | ":uuid" | ":db.type/uuid" => Ok(ValueType::Uuid),
        "keyword" | ":keyword" | ":db.type/keyword" => Ok(ValueType::Keyword),
        "decimal" | "bigdec" | ":decimal" | ":bigdec" | ":db.type/bigdec" | ":db.type/decimal" => {
            Ok(ValueType::Decimal)
        }
        "bytes" | ":bytes" | ":db.type/bytes" => Ok(ValueType::Bytes),
        _ => Err(ApiError::BadRequest(format!("Unknown value_type: '{raw}'"))),
    }
}

/// Parses a cardinality string (`"one"`, `"many"`, or `:db.cardinality/*`) into [`Cardinality`].
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `raw` is not a recognized cardinality.
pub fn parse_cardinality_str(raw: &str) -> Result<Cardinality, ApiError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "one" | ":one" | ":db.cardinality/one" => Ok(Cardinality::One),
        "many" | ":many" | ":db.cardinality/many" => Ok(Cardinality::Many),
        _ => Err(ApiError::BadRequest(format!(
            "Unknown cardinality: '{raw}'. Expected 'one' or 'many'"
        ))),
    }
}

/// Parses a uniqueness mode string (`"none"`, `"value"`, `"identity"`, or `:db.unique/*`) into [`UniqueMode`].
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `raw` is not a recognized uniqueness mode.
pub fn parse_unique_mode_str(raw: &str) -> Result<UniqueMode, ApiError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "none" | ":none" | ":db.unique/none" => Ok(UniqueMode::None),
        "value" | ":value" | ":db.unique/value" => Ok(UniqueMode::Value),
        "identity" | ":identity" | ":db.unique/identity" => Ok(UniqueMode::Identity),
        _ => Err(ApiError::BadRequest(format!(
            "Unknown unique mode: '{raw}'. Expected 'none', 'value', or 'identity'"
        ))),
    }
}

// =============================================================================
// 2. JSON VALUE ENCODING FOR ALL 10 VALUE TYPES
// =============================================================================

/// Parses a 32-hex-digit UUID string (with or without hyphens) into 16 raw bytes.
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `raw` does not contain exactly 32 valid hexadecimal digits.
pub fn parse_uuid_hex_str(raw: &str) -> Result<[u8; 16], ApiError> {
    let trimmed = raw.trim();
    let mut hex_buf = [0u8; 32];
    let mut len = 0usize;

    for b in trimmed.bytes() {
        if b == b'-' {
            continue;
        }
        if len >= 32 {
            return Err(ApiError::BadRequest(format!(
                "Invalid UUID '{raw}': expected 32 hex digits"
            )));
        }
        hex_buf[len] = b;
        len += 1;
    }

    if len != 32 {
        return Err(ApiError::BadRequest(format!(
            "Invalid UUID '{raw}': expected 32 hex digits"
        )));
    }

    let mut out = [0u8; 16];
    let (chunks, _) = hex_buf.as_chunks::<2>();
    for (idx, &[c0, c1]) in chunks.iter().enumerate() {
        let hi = decode_hex_nibble(c0).ok_or_else(|| {
            ApiError::BadRequest(format!("Invalid hex character in UUID '{raw}'"))
        })?;
        let lo = decode_hex_nibble(c1).ok_or_else(|| {
            ApiError::BadRequest(format!("Invalid hex character in UUID '{raw}'"))
        })?;
        out[idx] = (hi << 4) | lo;
    }
    Ok(out)
}

/// Decodes an even-length hexadecimal string (with optional `0x` prefix) into raw bytes.
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `raw` has odd length or contains non-hexadecimal characters.
pub fn decode_hex_bytes(raw: &str) -> Result<Vec<u8>, ApiError> {
    let trimmed = raw.trim();
    let hex_str = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);

    let (pairs, rem) = hex_str.as_bytes().as_chunks::<2>();
    if !rem.is_empty() {
        return Err(ApiError::BadRequest(format!(
            "Invalid hex byte string '{raw}': length must be even"
        )));
    }

    let mut out = Vec::with_capacity(pairs.len());
    for &[c0, c1] in pairs {
        let hi = decode_hex_nibble(c0).ok_or_else(|| {
            ApiError::BadRequest(format!("Invalid hex character in bytes '{raw}'"))
        })?;
        let lo = decode_hex_nibble(c1).ok_or_else(|| {
            ApiError::BadRequest(format!("Invalid hex character in bytes '{raw}'"))
        })?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

#[inline]
const fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Parses a base-10 decimal string into a normalized [`Value::Decimal`].
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `raw` is empty, malformed, exceeds [`MAX_DECIMAL_SCALE`],
/// or overflows `i128`.
pub fn parse_decimal_str(raw: &str) -> Result<Value, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ApiError::BadRequest(
            "Decimal string cannot be empty".to_string(),
        ));
    }

    let (neg, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };

    if unsigned.is_empty() {
        return Err(ApiError::BadRequest(format!(
            "Invalid decimal literal: '{raw}'"
        )));
    }

    let (int_part, frac_part) = match unsigned.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (unsigned, None),
    };

    if int_part.is_empty() && frac_part.is_none_or(str::is_empty) {
        return Err(ApiError::BadRequest(format!(
            "Invalid decimal literal: '{raw}'"
        )));
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ApiError::BadRequest(format!(
            "Invalid decimal literal: '{raw}'"
        )));
    }

    let frac_trimmed = match frac_part {
        Some(f) => {
            if !f.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ApiError::BadRequest(format!(
                    "Invalid decimal literal: '{raw}'"
                )));
            }
            f.trim_end_matches('0')
        }
        None => "",
    };

    if frac_trimmed.len() > usize::from(MAX_DECIMAL_SCALE) {
        return Err(ApiError::BadRequest(format!(
            "Decimal scale {} exceeds maximum supported scale {}",
            frac_trimmed.len(),
            MAX_DECIMAL_SCALE
        )));
    }
    let scale = u8::try_from(frac_trimmed.len())
        .map_err(|_| ApiError::BadRequest("Decimal scale exceeds u8::MAX".into()))?;

    let mut combined = String::with_capacity(int_part.len() + frac_trimmed.len() + 1);
    if neg {
        combined.push('-');
    }
    let stripped_int = int_part.trim_start_matches('0');
    if stripped_int.is_empty() && frac_trimmed.is_empty() {
        return Ok(Value::decimal(0, 0));
    }
    combined.push_str(stripped_int);
    combined.push_str(frac_trimmed);

    let mantissa = combined
        .parse::<i128>()
        .map_err(|e| ApiError::BadRequest(format!("Decimal overflow in '{raw}': {e}")))?;

    Ok(Value::decimal(mantissa, scale))
}

/// Parses an RFC 3339 timestamp, `YYYY-MM-DD` date, or signed microsecond integer string into Unix microseconds.
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `raw` cannot be parsed in any supported timestamp format.
pub fn parse_timestamp_str(raw: &str) -> Result<i64, ApiError> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_micros());
    }
    if let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
        && let Some(dt) = date.and_hms_opt(0, 0, 0)
    {
        return Ok(dt.and_utc().timestamp_micros());
    }
    if let Ok(micros) = trimmed.parse::<i64>() {
        return Ok(micros);
    }
    Err(ApiError::BadRequest(format!(
        "Invalid timestamp '{raw}': expected integer microseconds or RFC3339 string"
    )))
}

fn parse_timestamp_json(val: &JsonValue) -> Result<i64, ApiError> {
    match val {
        JsonValue::Number(n) => n.as_i64().ok_or_else(|| {
            ApiError::BadRequest(format!("Timestamp integer out of i64 range: {n}"))
        }),
        JsonValue::String(s) => parse_timestamp_str(s),
        _ => Err(ApiError::BadRequest(
            "Timestamp must be an i64 microsecond number or RFC3339 string".to_string(),
        )),
    }
}

fn normalize_keyword_str(raw: &str) -> Result<String, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == ":" {
        return Err(ApiError::BadRequest(
            "Keyword value cannot be empty".to_string(),
        ));
    }
    if trimmed.starts_with(':') {
        Ok(trimmed.to_string())
    } else {
        Ok(format!(":{trimmed}"))
    }
}

fn parse_bytes_json(val: &JsonValue) -> Result<Vec<u8>, ApiError> {
    match val {
        JsonValue::String(s) => decode_hex_bytes(s),
        JsonValue::Array(items) => {
            let mut bytes = Vec::with_capacity(items.len());
            for item in items {
                let Some(n) = item.as_u64() else {
                    return Err(ApiError::BadRequest(
                        "Byte array elements must be integers in 0..=255".to_string(),
                    ));
                };
                let b = u8::try_from(n).map_err(|_| {
                    ApiError::BadRequest(format!("Byte value {n} out of range 0..=255"))
                })?;
                bytes.push(b);
            }
            Ok(bytes)
        }
        _ => Err(ApiError::BadRequest(
            "Bytes value must be a hex string or array of byte integers".to_string(),
        )),
    }
}

fn parse_tagged_json_object(
    map: &serde_json::Map<String, JsonValue>,
) -> Result<Option<Value>, ApiError> {
    if map.len() == 1
        && let Some((key, inner)) = map.iter().next()
    {
        return match key.as_str() {
            "$ref" | "ref" => {
                let id = inner.as_u64().ok_or_else(|| {
                    ApiError::BadRequest(format!("Invalid $ref entity ID: {inner}"))
                })?;
                Ok(Some(Value::Ref(id)))
            }
            "$keyword" | "keyword" => {
                let s = inner.as_str().ok_or_else(|| {
                    ApiError::BadRequest("$keyword value must be a string".to_string())
                })?;
                Ok(Some(Value::Keyword(normalize_keyword_str(s)?)))
            }
            "$timestamp" | "timestamp" => Ok(Some(Value::Timestamp(parse_timestamp_json(inner)?))),
            "$uuid" | "uuid" => {
                let s = inner.as_str().ok_or_else(|| {
                    ApiError::BadRequest("$uuid value must be a string".to_string())
                })?;
                Ok(Some(Value::Uuid(parse_uuid_hex_str(s)?)))
            }
            "$decimal" | "decimal" => match inner {
                JsonValue::String(s) => Ok(Some(parse_decimal_str(s)?)),
                JsonValue::Number(n) => Ok(Some(parse_decimal_str(&n.to_string())?)),
                _ => Err(ApiError::BadRequest(
                    "$decimal value must be a string or number".to_string(),
                )),
            },
            "$bytes" | "bytes" => Ok(Some(Value::Bytes(parse_bytes_json(inner)?))),
            _ => Ok(None),
        };
    }

    if map.len() == 2
        && let (Some(type_val), Some(inner)) = (map.get("type"), map.get("value"))
        && let Some(type_str) = type_val.as_str()
    {
        let vt = parse_value_type_str(type_str)?;
        return parse_json_value(inner, Some(&vt)).map(Some);
    }

    Ok(None)
}

/// Converts a JSON value into a [`Value`], supporting all 10 [`ValueType`]s via tagged JSON objects
/// as well as schema-guided coercion for untagged primitives.
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `val` is `null`, an unrecognized JSON object, or fails
/// type-specific parsing (e.g., invalid UUID, decimal, timestamp, or hex bytes).
pub fn parse_json_value(
    val: &JsonValue,
    expected_type: Option<&ValueType>,
) -> Result<Value, ApiError> {
    if let JsonValue::Object(map) = val {
        if let Some(parsed) = parse_tagged_json_object(map)? {
            return Ok(parsed);
        }
        return Err(ApiError::BadRequest(format!(
            "Unsupported JSON object value: {val}"
        )));
    }

    if let Some(vt) = expected_type {
        match (vt, val) {
            (ValueType::Keyword, JsonValue::String(s)) => {
                return Ok(Value::Keyword(normalize_keyword_str(s)?));
            }
            (ValueType::Uuid, JsonValue::String(s)) => {
                return Ok(Value::Uuid(parse_uuid_hex_str(s)?));
            }
            (ValueType::Timestamp, JsonValue::Number(_) | JsonValue::String(_)) => {
                return Ok(Value::Timestamp(parse_timestamp_json(val)?));
            }
            (ValueType::Decimal, JsonValue::String(s)) => {
                return parse_decimal_str(s);
            }
            (ValueType::Decimal, JsonValue::Number(n)) => {
                return parse_decimal_str(&n.to_string());
            }
            (ValueType::Bytes, JsonValue::String(_) | JsonValue::Array(_)) => {
                return Ok(Value::Bytes(parse_bytes_json(val)?));
            }
            (ValueType::Ref, JsonValue::Number(n)) => {
                if let Some(u) = n.as_u64() {
                    return Ok(Value::Ref(u));
                }
                if let Some(i) = n.as_i64() {
                    return Ok(Value::Int64(i));
                }
            }
            (ValueType::Float64, JsonValue::Number(n)) => {
                if let Some(f) = n.as_f64() {
                    return Ok(Value::Float64(f));
                }
            }
            _ => {}
        }
    }

    match val {
        JsonValue::Bool(b) => Ok(Value::Boolean(*b)),
        JsonValue::Number(num) => {
            if let Some(i) = num.as_i64() {
                Ok(Value::Int64(i))
            } else if let Some(u) = num.as_u64() {
                Ok(Value::Ref(u))
            } else if let Some(f) = num.as_f64() {
                Ok(Value::Float64(f))
            } else {
                Err(ApiError::BadRequest(format!(
                    "Invalid numeric literal: {num}"
                )))
            }
        }
        JsonValue::String(s) => Ok(Value::String(s.clone())),
        JsonValue::Array(items) => {
            let mut list = Vec::with_capacity(items.len());
            for item in items {
                list.push(parse_json_value(item, None)?);
            }
            Ok(Value::List(list))
        }
        JsonValue::Null => Err(ApiError::BadRequest(
            "Null is not a valid attribute value".to_string(),
        )),
        JsonValue::Object(_) => Err(ApiError::BadRequest(
            "Unsupported JSON object value".to_string(),
        )),
    }
}

// =============================================================================
// 3. TRANSACTIONS: STRUCTURED JSON TxOps + LEGACY WireFacts
// =============================================================================

/// JSON request payload for `POST /api/v1/transact`.
#[derive(Debug, Default, Deserialize)]
pub struct TransactionRequest {
    /// Expressive transaction operations (`add`, `retract`, `cas`, `retract_entity`, `retract_range`).
    pub ops: Vec<WireTxOp>,
    /// Legacy low-level fact clauses targeting numeric entity IDs.
    pub facts: Vec<WireFact>,
    /// Optional explicit transaction timestamp in Unix microseconds.
    pub tx_time: Option<i64>,
}

/// Legacy JSON fact representation targeting a numeric entity ID.
#[derive(Debug, Clone, Deserialize)]
pub struct WireFact {
    /// Target entity ID.
    pub e: u64,
    /// Attribute keyword identifier (also accepts alias `"a"`).
    pub ident: String,
    /// JSON value payload coerced according to the attribute's schema type.
    pub v: JsonValue,
    /// Operation flag (`true` = assert, `false` = retract).
    pub op: bool,
    /// Optional expected current value for compare-and-swap validation.
    pub cas_old_v: Option<JsonValue>,
    /// Optional valid-time timestamp in Unix microseconds.
    pub valid_time: Option<i64>,
}

impl WireFact {
    /// Converts this [`WireFact`] into a core [`Fact`] using `schema` for type-guided coercion.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::BadRequest`] if `v` or `cas_old_v` cannot be parsed as a valid [`Value`].
    pub fn into_core_fact(self, schema: &SchemaMap) -> Result<Fact, ApiError> {
        let expected_vt = schema
            .get_by_ident(&self.ident)
            .map(|a| a.value_type.clone());
        let v = parse_json_value(&self.v, expected_vt.as_ref())?;
        let cas_old_v = match self.cas_old_v {
            None | Some(JsonValue::Null) => None,
            Some(ref old) => Some(parse_json_value(old, expected_vt.as_ref())?),
        };

        Ok(Fact {
            e: self.e,
            ident: self.ident,
            v,
            op: self.op,
            cas_old_v,
            valid_time: self.valid_time,
        })
    }
}

/// Transparent JSON wrapper for an entity reference (numeric ID, `TempId`, or `[:attr, val]` lookup ref).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(transparent)]
pub struct WireEntityRef(pub JsonValue);

impl WireEntityRef {
    /// Parses the inner JSON value into a core [`EntityRef`].
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::BadRequest`] if the JSON value is not a valid entity ID, tempid, or lookup ref.
    pub fn to_entity_ref(&self, schema: &SchemaMap) -> Result<EntityRef, ApiError> {
        parse_json_entity_ref(&self.0, schema)
    }
}

/// Parses a JSON value into a core [`EntityRef`] (unsigned ID, negative int/string tempid, or lookup ref).
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `val` is empty, malformed, or not a supported entity reference form.
pub fn parse_json_entity_ref(val: &JsonValue, schema: &SchemaMap) -> Result<EntityRef, ApiError> {
    match val {
        JsonValue::Number(n) => {
            if let Some(u) = n.as_u64() {
                Ok(EntityRef::Id(u))
            } else if let Some(i) = n.as_i64() {
                Ok(EntityRef::TempId(i.to_string()))
            } else {
                Err(ApiError::BadRequest(format!(
                    "Entity ID number must be an integer, got {n}"
                )))
            }
        }
        JsonValue::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Err(ApiError::BadRequest(
                    "TempID string cannot be empty".to_string(),
                ));
            }
            Ok(EntityRef::TempId(trimmed.to_string()))
        }
        JsonValue::Array(arr) => parse_lookup_ref_array(arr, schema),
        JsonValue::Object(map) if map.len() == 1 => {
            if let Some(inner) = map.get("lookup_ref").or_else(|| map.get("$lookup_ref")) {
                let arr = inner.as_array().ok_or_else(|| {
                    ApiError::BadRequest(
                        "lookup_ref must be a 2-element [\":attr\", value] array".to_string(),
                    )
                })?;
                parse_lookup_ref_array(arr, schema)
            } else {
                Err(ApiError::BadRequest(format!(
                    "Invalid entity reference object: {val}"
                )))
            }
        }
        _ => Err(ApiError::BadRequest(format!(
            "Invalid entity reference: {val}. Expected u64 ID, negative int/string TempID, or [\":attr\", val] lookup ref"
        ))),
    }
}

fn parse_lookup_ref_array(arr: &[JsonValue], schema: &SchemaMap) -> Result<EntityRef, ApiError> {
    if arr.len() != 2 {
        return Err(ApiError::BadRequest(
            "Lookup ref must be a 2-element array [\":attr\", value]".to_string(),
        ));
    }
    let raw_attr = arr[0].as_str().ok_or_else(|| {
        ApiError::BadRequest("Lookup ref first element must be an attribute string".to_string())
    })?;
    let attr = normalize_keyword_str(raw_attr)?;
    let expected_vt = schema.get_by_ident(&attr).map(|a| a.value_type.clone());
    let val = parse_json_value(&arr[1], expected_vt.as_ref())?;
    Ok(EntityRef::LookupRef(attr, Box::new(val)))
}

fn parse_json_tx_value(
    val: &JsonValue,
    ident: &str,
    schema: &SchemaMap,
) -> Result<TxValue, ApiError> {
    if let JsonValue::Object(map) = val
        && map.len() == 1
        && let Some(ref_target) = map.get("$ref").or_else(|| map.get("ref"))
    {
        let entity_ref = parse_json_entity_ref(ref_target, schema)?;
        return Ok(TxValue::Ref(entity_ref));
    }

    let expected_vt = schema.get_by_ident(ident).map(|a| a.value_type.clone());
    if expected_vt == Some(ValueType::Ref) {
        match val {
            JsonValue::String(s) => {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    return Err(ApiError::BadRequest(
                        "Ref TempID string cannot be empty".to_string(),
                    ));
                }
                return Ok(TxValue::Ref(EntityRef::TempId(trimmed.to_string())));
            }
            JsonValue::Number(n) => {
                if let Some(u) = n.as_u64() {
                    return Ok(TxValue::Ref(EntityRef::Id(u)));
                }
                if let Some(neg) = n.as_i64() {
                    return Ok(TxValue::Ref(EntityRef::TempId(neg.to_string())));
                }
            }
            JsonValue::Array(arr) if arr.len() == 2 => {
                return Ok(TxValue::Ref(parse_lookup_ref_array(arr, schema)?));
            }
            _ => {}
        }
    }

    Ok(TxValue::Literal(parse_json_value(
        val,
        expected_vt.as_ref(),
    )?))
}

/// Tagged JSON representation of an expressive transaction operation.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "op")]
pub enum WireTxOp {
    /// Asserts `(e, ident, v)` at optional `valid_time`.
    #[serde(rename = "add", alias = "assert", alias = ":db/add", alias = "Add")]
    Add {
        /// Target entity reference.
        e: WireEntityRef,
        /// Attribute keyword identifier.
        #[serde(alias = "a")]
        ident: String,
        /// Value or reference operand.
        v: JsonValue,
        /// Optional valid-time timestamp (Unix microseconds or RFC 3339 string).
        #[serde(default, deserialize_with = "deserialize_opt_timestamp")]
        valid_time: Option<i64>,
    },
    /// Retracts `(e, ident, v)` at optional `valid_time`.
    #[serde(rename = "retract", alias = ":db/retract", alias = "Retract")]
    Retract {
        /// Target entity reference.
        e: WireEntityRef,
        /// Attribute keyword identifier.
        #[serde(alias = "a")]
        ident: String,
        /// Value or reference operand.
        v: JsonValue,
        /// Optional valid-time timestamp (Unix microseconds or RFC 3339 string).
        #[serde(default, deserialize_with = "deserialize_opt_timestamp")]
        valid_time: Option<i64>,
    },
    /// Compare-and-swap operation validating `old_v` before asserting `new_v`.
    #[serde(rename = "cas", alias = ":db/cas", alias = "Cas")]
    Cas {
        /// Target entity reference.
        e: WireEntityRef,
        /// Attribute keyword identifier.
        #[serde(alias = "a")]
        ident: String,
        /// Expected current value (`None` or JSON `null` requires absence).
        #[serde(default)]
        old_v: Option<JsonValue>,
        /// Replacement value to assert.
        new_v: JsonValue,
        /// Optional valid-time timestamp (Unix microseconds or RFC 3339 string).
        #[serde(default, deserialize_with = "deserialize_opt_timestamp")]
        valid_time: Option<i64>,
    },
    /// Retracts all attributes, incoming references, and component children of `e`.
    #[serde(
        rename = "retract_entity",
        alias = "retractEntity",
        alias = "retract-entity",
        alias = ":db/retractEntity",
        alias = "RetractEntity"
    )]
    RetractEntity {
        /// Target entity reference.
        e: WireEntityRef,
        /// Optional valid-time timestamp (Unix microseconds or RFC 3339 string).
        #[serde(default, deserialize_with = "deserialize_opt_timestamp")]
        valid_time: Option<i64>,
    },
    /// Retracts `(e, ident)` over the half-open valid-time interval `[valid_from, valid_to)`.
    #[serde(
        rename = "retract_range",
        alias = "retractRange",
        alias = "retract-range",
        alias = ":db/retractRange",
        alias = "RetractRange"
    )]
    RetractRange {
        /// Target entity reference.
        e: WireEntityRef,
        /// Attribute keyword identifier.
        #[serde(alias = "a")]
        ident: String,
        /// Inclusive valid-time start (Unix microseconds or RFC 3339 string).
        #[serde(deserialize_with = "deserialize_timestamp")]
        valid_from: i64,
        /// Exclusive valid-time end (Unix microseconds or RFC 3339 string).
        #[serde(deserialize_with = "deserialize_timestamp")]
        valid_to: i64,
    },
}

fn deserialize_timestamp<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = JsonValue::deserialize(deserializer)?;
    parse_timestamp_json(&val).map_err(|e| serde::de::Error::custom(e.message()))
}

fn deserialize_opt_timestamp<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<JsonValue>::deserialize(deserializer)?;
    match opt {
        None | Some(JsonValue::Null) => Ok(None),
        Some(val) => parse_timestamp_json(&val)
            .map(Some)
            .map_err(|e| serde::de::Error::custom(e.message())),
    }
}

impl WireTxOp {
    /// Converts this [`WireTxOp`] into a core [`TxOp`] using `schema` for type-guided value parsing.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::BadRequest`] if any attribute ident, entity ref, or value payload is invalid.
    pub fn into_core_op(self, schema: &SchemaMap) -> Result<TxOp, ApiError> {
        match self {
            WireTxOp::Add {
                e,
                ident,
                v,
                valid_time,
            } => {
                let ident = normalize_keyword_str(&ident)?;
                let e_ref = e.to_entity_ref(schema)?;
                let tx_v = parse_json_tx_value(&v, &ident, schema)?;
                Ok(TxOp::Add {
                    e: e_ref,
                    ident,
                    v: tx_v,
                    valid_time,
                })
            }
            WireTxOp::Retract {
                e,
                ident,
                v,
                valid_time,
            } => {
                let ident = normalize_keyword_str(&ident)?;
                let e_ref = e.to_entity_ref(schema)?;
                let tx_v = parse_json_tx_value(&v, &ident, schema)?;
                Ok(TxOp::Retract {
                    e: e_ref,
                    ident,
                    v: tx_v,
                    valid_time,
                })
            }
            WireTxOp::Cas {
                e,
                ident,
                old_v,
                new_v,
                valid_time,
            } => {
                let ident = normalize_keyword_str(&ident)?;
                let e_ref = e.to_entity_ref(schema)?;
                let expected_vt = schema.get_by_ident(&ident).map(|a| a.value_type.clone());
                let parsed_old = match old_v {
                    None | Some(JsonValue::Null) => None,
                    Some(ref ov) => Some(parse_json_value(ov, expected_vt.as_ref())?),
                };
                let parsed_new = parse_json_value(&new_v, expected_vt.as_ref())?;
                Ok(TxOp::Cas {
                    e: e_ref,
                    ident,
                    old_v: parsed_old,
                    new_v: parsed_new,
                    valid_time,
                })
            }
            WireTxOp::RetractEntity { e, valid_time } => Ok(TxOp::RetractEntity {
                e: e.to_entity_ref(schema)?,
                valid_time,
            }),
            WireTxOp::RetractRange {
                e,
                ident,
                valid_from,
                valid_to,
            } => {
                let ident = normalize_keyword_str(&ident)?;
                Ok(TxOp::RetractRange {
                    e: e.to_entity_ref(schema)?,
                    ident,
                    valid_from,
                    valid_to,
                })
            }
        }
    }
}

/// Resolved JSON transaction payload ready for [`crate::state::AppState::propose_facts`] or
/// [`crate::state::AppState::propose_ops`].
pub enum ResolvedJsonTx {
    /// Legacy fact-only batch.
    Facts {
        /// Concrete [`Fact`]s to execute.
        facts: Vec<Fact>,
        /// Optional explicit transaction timestamp in Unix microseconds.
        tx_time: Option<i64>,
    },
    /// Expressive [`TxOp`] batch.
    Ops {
        /// Expressive [`TxOp`]s to execute.
        ops: Vec<TxOp>,
        /// Optional explicit transaction timestamp in Unix microseconds.
        tx_time: Option<i64>,
    },
}

/// Parses a JSON transaction body (either a top-level `WireTxOp` array or a [`TransactionRequest`] object).
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `bytes` is empty, invalid JSON, or contains invalid ops/facts.
pub fn parse_json_transaction(
    bytes: &[u8],
    schema: &SchemaMap,
) -> Result<ResolvedJsonTx, ApiError> {
    let trimmed = bytes.trim_ascii();
    if trimmed.is_empty() {
        return Err(ApiError::BadRequest(
            "Empty JSON transaction request body".to_string(),
        ));
    }

    if trimmed.first() == Some(&b'[') {
        let wire_ops: Vec<WireTxOp> = serde_json::from_slice(trimmed).map_err(|e| {
            ApiError::BadRequest(format!("Invalid JSON transaction ops array: {e}"))
        })?;
        let mut ops = Vec::with_capacity(wire_ops.len());
        for wop in wire_ops {
            ops.push(wop.into_core_op(schema)?);
        }
        return Ok(ResolvedJsonTx::Ops { ops, tx_time: None });
    }

    let req: TransactionRequest = serde_json::from_slice(trimmed)
        .map_err(|e| ApiError::BadRequest(format!("Invalid JSON transaction request: {e}")))?;

    if req.ops.is_empty() {
        let mut core_facts = Vec::with_capacity(req.facts.len());
        for wf in req.facts {
            core_facts.push(wf.into_core_fact(schema)?);
        }
        Ok(ResolvedJsonTx::Facts {
            facts: core_facts,
            tx_time: req.tx_time,
        })
    } else {
        let mut all_ops = Vec::with_capacity(req.facts.len() + req.ops.len());
        for wf in req.facts {
            all_ops.push(TxOp::from(wf.into_core_fact(schema)?));
        }
        for wop in req.ops {
            all_ops.push(wop.into_core_op(schema)?);
        }
        Ok(ResolvedJsonTx::Ops {
            ops: all_ops,
            tx_time: req.tx_time,
        })
    }
}

/// Formats a [`TxReport`] deterministically in EDN or JSON (including backwards-compatible JSON fields).
pub fn format_tx_report(report: &TxReport, format: ResponseFormat) -> String {
    let sorted_tempids: BTreeMap<&str, u64> = report
        .tempids
        .iter()
        .map(|(k, &v)| (k.as_str(), v))
        .collect();

    match format {
        ResponseFormat::Json => {
            let mut out = String::with_capacity(128 + sorted_tempids.len() * 24);
            let _ = write!(
                out,
                "{{\"tx_id\":{},\"tx_time\":{},\"datom_count\":{},\"tempids\":{{",
                report.tx_id, report.timestamp, report.datoms_written
            );
            for (idx, (tid, eid)) in sorted_tempids.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                let _ = write!(out, "\"{}\":{}", escape_json_string(tid), eid);
            }
            let _ = write!(
                out,
                "}},\"timestamp\":{},\"datoms_written\":{}}}",
                report.timestamp, report.datoms_written
            );
            out
        }
        ResponseFormat::Edn | ResponseFormat::Tabular => {
            let mut out = String::with_capacity(128 + sorted_tempids.len() * 24);
            let _ = write!(
                out,
                "{{:tx-id {} :tx-time {} :datom-count {} :tempids {{",
                report.tx_id, report.timestamp, report.datoms_written
            );
            for (idx, (tid, eid)) in sorted_tempids.iter().enumerate() {
                if idx > 0 {
                    out.push(' ');
                }
                let _ = write!(out, "\"{}\" {}", escape_edn_string(tid), eid);
            }
            out.push_str("}}");
            out
        }
    }
}

// =============================================================================
// 4. QUERY, EXPLAIN & SPECULATIVE `WITH` DTOs
// =============================================================================

/// JSON/EDN request payload for `POST /api/v1/query` and `POST /api/v1/explain`.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct QueryRequest {
    /// Datalog query string to execute or explain.
    pub query: String,
    /// Optional valid-time coordinate in Unix microseconds.
    pub as_of: Option<i64>,
    /// Optional transaction-ID coordinate for 2D bitemporal time travel.
    pub as_of_tx: Option<u64>,
    /// Optional transaction-timestamp coordinate (Unix microseconds) for 2D bitemporal time travel.
    pub as_of_tx_time: Option<i64>,
    /// When `true`, scans complete bitemporal history.
    pub history: bool,
    /// Optional Datalog ruleset source string.
    pub rules: Option<String>,
    /// Positional `:in` parameter bindings.
    pub inputs: Vec<WireQueryInput>,
    /// Optional explicit output format override (`"edn"`, `"json"`, or `"tabular"`).
    pub format: Option<String>,
    /// Optional per-request timeout in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// Transparent JSON wrapper for a positional `:in` query parameter binding.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WireQueryInput(pub JsonValue);

impl WireQueryInput {
    /// Parses this JSON input into a core [`QueryInput`] (`Scalar`, `Collection`, `Tuple`, `Relation`, or `Rules`).
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::BadRequest`] if a tagged input wrapper has an incompatible JSON shape
    /// or contains an invalid value.
    pub fn to_core_input(&self) -> Result<QueryInput, ApiError> {
        if let JsonValue::Object(map) = &self.0
            && map.len() == 1
            && let Some((k, v)) = map.iter().next()
        {
            match k.as_str() {
                "scalar" | "$scalar" => {
                    return Ok(QueryInput::Scalar(parse_json_value(v, None)?));
                }
                "collection" | "$collection" => {
                    let arr = v.as_array().ok_or_else(|| {
                        ApiError::BadRequest(
                            "QueryInput 'collection' must be a JSON array".to_string(),
                        )
                    })?;
                    let mut items = Vec::with_capacity(arr.len());
                    for elem in arr {
                        items.push(parse_json_value(elem, None)?);
                    }
                    return Ok(QueryInput::Collection(items));
                }
                "tuple" | "$tuple" => {
                    let arr = v.as_array().ok_or_else(|| {
                        ApiError::BadRequest("QueryInput 'tuple' must be a JSON array".to_string())
                    })?;
                    let mut items = Vec::with_capacity(arr.len());
                    for elem in arr {
                        items.push(parse_json_value(elem, None)?);
                    }
                    return Ok(QueryInput::Tuple(items));
                }
                "relation" | "$relation" => {
                    let outer = v.as_array().ok_or_else(|| {
                        ApiError::BadRequest(
                            "QueryInput 'relation' must be a JSON array of tuples".to_string(),
                        )
                    })?;
                    let mut rows = Vec::with_capacity(outer.len());
                    for row_val in outer {
                        let row_arr = row_val.as_array().ok_or_else(|| {
                            ApiError::BadRequest(
                                "Each row in QueryInput 'relation' must be a JSON array"
                                    .to_string(),
                            )
                        })?;
                        let mut tuple = Vec::with_capacity(row_arr.len());
                        for cell in row_arr {
                            tuple.push(parse_json_value(cell, None)?);
                        }
                        rows.push(tuple);
                    }
                    return Ok(QueryInput::Relation(rows));
                }
                "rules" | "$rules" => {
                    let s = v.as_str().ok_or_else(|| {
                        ApiError::BadRequest(
                            "QueryInput 'rules' must be a Datalog rules string".to_string(),
                        )
                    })?;
                    return Ok(QueryInput::Rules(s.to_string()));
                }
                _ => {}
            }
        }

        // Untagged fallback: single JSON value (primitive or tagged value object like {"$uuid": ...})
        Ok(QueryInput::Scalar(parse_json_value(&self.0, None)?))
    }
}

impl QueryRequest {
    /// Resolves all [`WireQueryInput`] entries in `self.inputs` into core [`QueryInput`]s.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::BadRequest`] if any input fails conversion.
    pub fn resolve_core_inputs(&self) -> Result<Vec<QueryInput>, ApiError> {
        let mut out = Vec::with_capacity(self.inputs.len());
        for inp in &self.inputs {
            out.push(inp.to_core_input()?);
        }
        Ok(out)
    }
}

/// JSON request payload for zero-IO speculative `POST /api/v1/with` execution.
#[derive(Debug, Default, Deserialize)]
pub struct WithRequest {
    /// Optional structured transaction operations to apply speculatively.
    pub ops: Vec<WireTxOp>,
    /// Optional legacy facts to apply speculatively.
    pub facts: Vec<WireFact>,
    /// Optional EDN transaction string to apply speculatively.
    pub edn: Option<String>,
    /// Optional explicit transaction timestamp for the speculative fork.
    pub tx_time: Option<i64>,
    /// Datalog query string to evaluate against the speculative snapshot.
    pub query: String,
    /// Optional valid-time coordinate in Unix microseconds.
    pub as_of: Option<i64>,
    /// Optional transaction-ID coordinate for 2D bitemporal time travel.
    pub as_of_tx: Option<u64>,
    /// Optional transaction-timestamp coordinate in Unix microseconds.
    pub as_of_tx_time: Option<i64>,
    /// When `true`, scans complete bitemporal history on the speculative snapshot.
    pub history: bool,
    /// Optional Datalog ruleset source string.
    pub rules: Option<String>,
    /// Positional `:in` parameter bindings.
    pub inputs: Vec<WireQueryInput>,
    /// Optional explicit output format override.
    pub format: Option<String>,
    /// Optional per-request timeout in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// Normalized speculative transaction payload used by `POST /api/v1/with`.
pub enum SpeculativeTxSource {
    /// Pre-parsed core [`TxOp`] list.
    Ops(Vec<TxOp>),
    /// Raw EDN transaction vector string.
    Edn(String),
}

/// Validated and normalized speculative `POST /api/v1/with` request ready for execution.
pub struct ResolvedWithRequest {
    /// Speculative transaction to layer onto the current `WorldView`.
    pub tx: SpeculativeTxSource,
    /// Optional explicit transaction timestamp for the speculative fork.
    pub tx_time: Option<i64>,
    /// Query options and Datalog query string to run against the speculative fork.
    pub query: QueryRequest,
    /// Resolved positional `:in` parameter bindings.
    pub core_inputs: Vec<QueryInput>,
}

impl WithRequest {
    /// Validates and resolves this [`WithRequest`] into a [`ResolvedWithRequest`].
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::BadRequest`] if the EDN transaction, `ops`, `facts`, or `inputs` fail parsing.
    pub fn into_resolved(self, schema: &SchemaMap) -> Result<ResolvedWithRequest, ApiError> {
        let tx = if let Some(edn_str) = self.edn.filter(|s| !s.trim().is_empty()) {
            if self.ops.is_empty() && self.facts.is_empty() {
                SpeculativeTxSource::Edn(edn_str)
            } else {
                let mut all_ops = parse_transaction_ops(&edn_str).map_err(ApiError::from)?;
                for wf in self.facts {
                    all_ops.push(TxOp::from(wf.into_core_fact(schema)?));
                }
                for wop in self.ops {
                    all_ops.push(wop.into_core_op(schema)?);
                }
                SpeculativeTxSource::Ops(all_ops)
            }
        } else {
            let mut all_ops = Vec::with_capacity(self.facts.len() + self.ops.len());
            for wf in self.facts {
                all_ops.push(TxOp::from(wf.into_core_fact(schema)?));
            }
            for wop in self.ops {
                all_ops.push(wop.into_core_op(schema)?);
            }
            SpeculativeTxSource::Ops(all_ops)
        };

        let query_req = QueryRequest {
            query: self.query,
            as_of: self.as_of,
            as_of_tx: self.as_of_tx,
            as_of_tx_time: self.as_of_tx_time,
            history: self.history,
            rules: self.rules,
            inputs: self.inputs,
            format: self.format,
            timeout_ms: self.timeout_ms,
        };
        let core_inputs = query_req.resolve_core_inputs()?;

        Ok(ResolvedWithRequest {
            tx,
            tx_time: self.tx_time,
            query: query_req,
            core_inputs,
        })
    }
}

// =============================================================================
// 5. LIGHTWEIGHT ZERO-PANIC EDN PARSER FOR SCHEMA, QUERY & WITH ENVELOPES
// =============================================================================

#[derive(Debug)]
enum EdnKind<'a> {
    Keyword(&'a str),
    Symbol(&'a str),
    String(Cow<'a, str>),
    Int(i64),
    Float(f64),
    Bool(bool),
    Nil,
    Tagged(&'a str, Box<EdnNode<'a>>),
    Vector(Vec<EdnNode<'a>>),
    List(Vec<EdnNode<'a>>),
    Set(Vec<EdnNode<'a>>),
    Map(Vec<(EdnNode<'a>, EdnNode<'a>)>),
}

#[derive(Debug)]
struct EdnNode<'a> {
    kind: EdnKind<'a>,
    start: usize,
    end: usize,
}

impl<'a> EdnNode<'a> {
    fn raw_slice(&self, src: &'a str) -> &'a str {
        &src[self.start..self.end]
    }

    fn as_keyword_or_str(&self) -> Option<&str> {
        match &self.kind {
            EdnKind::Keyword(k) => Some(k),
            EdnKind::String(s) => Some(s.as_ref()),
            EdnKind::Symbol(s) => Some(s),
            _ => None,
        }
    }
}

struct MiniEdnParser<'a> {
    src: &'a str,
    pos: usize,
}

impl<'a> MiniEdnParser<'a> {
    fn new(src: &'a str) -> Self {
        Self { src, pos: 0 }
    }

    fn peek_char(&self) -> Option<char> {
        self.src[self.pos..].chars().next()
    }

    fn next_char(&mut self) -> Option<char> {
        let ch = self.peek_char()?;
        self.pos += ch.len_utf8();
        Some(ch)
    }

    fn skip_ws(&mut self) {
        while let Some(c) = self.peek_char() {
            if c.is_whitespace() || c == ',' {
                self.next_char();
            } else if c == ';' {
                while let Some(ch) = self.next_char() {
                    if ch == '\n' {
                        break;
                    }
                }
            } else {
                break;
            }
        }
    }

    fn parse_all(&mut self) -> Result<EdnNode<'a>, ApiError> {
        let node = self.parse_value(0)?;
        self.skip_ws();
        if self.pos < self.src.len() {
            return Err(ApiError::BadRequest(
                "Unexpected trailing tokens in EDN request payload".to_string(),
            ));
        }
        Ok(node)
    }

    fn parse_value(&mut self, depth: usize) -> Result<EdnNode<'a>, ApiError> {
        if depth > 64 {
            return Err(ApiError::BadRequest(
                "EDN nesting depth exceeded maximum limit (64)".to_string(),
            ));
        }

        self.skip_ws();
        let start = self.pos;
        let Some(ch) = self.peek_char() else {
            return Err(ApiError::BadRequest(
                "Unexpected end of EDN payload".to_string(),
            ));
        };

        match ch {
            '[' => {
                self.next_char();
                let items = self.parse_seq(']', depth + 1)?;
                Ok(EdnNode {
                    kind: EdnKind::Vector(items),
                    start,
                    end: self.pos,
                })
            }
            '(' => {
                self.next_char();
                let items = self.parse_seq(')', depth + 1)?;
                Ok(EdnNode {
                    kind: EdnKind::List(items),
                    start,
                    end: self.pos,
                })
            }
            '{' => {
                self.next_char();
                let entries = self.parse_map(depth + 1)?;
                Ok(EdnNode {
                    kind: EdnKind::Map(entries),
                    start,
                    end: self.pos,
                })
            }
            '"' => {
                let s = self.parse_string()?;
                Ok(EdnNode {
                    kind: EdnKind::String(s),
                    start,
                    end: self.pos,
                })
            }
            '#' => {
                self.next_char();
                if self.peek_char() == Some('{') {
                    self.next_char();
                    let items = self.parse_seq('}', depth + 1)?;
                    return Ok(EdnNode {
                        kind: EdnKind::Set(items),
                        start,
                        end: self.pos,
                    });
                }
                if self.peek_char() == Some('_') {
                    self.next_char();
                    let _discarded = self.parse_value(depth + 1)?;
                    return self.parse_value(depth);
                }
                let tag_start = self.pos;
                while let Some(c) = self.peek_char() {
                    if is_edn_delim(c) {
                        break;
                    }
                    self.next_char();
                }
                let tag = &self.src[tag_start..self.pos];
                if tag.is_empty() {
                    return Err(ApiError::BadRequest(
                        "Invalid '#' reader tag in EDN payload".to_string(),
                    ));
                }
                let inner = self.parse_value(depth + 1)?;
                let end = inner.end;
                Ok(EdnNode {
                    kind: EdnKind::Tagged(tag, Box::new(inner)),
                    start,
                    end,
                })
            }
            ']' | '}' | ')' => Err(ApiError::BadRequest(format!(
                "Unexpected closing delimiter '{ch}' in EDN payload"
            ))),
            _ => {
                while let Some(c) = self.peek_char() {
                    if is_edn_delim(c) {
                        break;
                    }
                    self.next_char();
                }
                let end = self.pos;
                let token = &self.src[start..end];
                let kind = if token.starts_with(':') {
                    EdnKind::Keyword(token)
                } else if token == "true" {
                    EdnKind::Bool(true)
                } else if token == "false" {
                    EdnKind::Bool(false)
                } else if token == "nil" {
                    EdnKind::Nil
                } else if let Ok(i) = token.parse::<i64>() {
                    EdnKind::Int(i)
                } else if let Ok(f) = token.parse::<f64>() {
                    EdnKind::Float(f)
                } else {
                    EdnKind::Symbol(token)
                };
                Ok(EdnNode { kind, start, end })
            }
        }
    }

    fn parse_seq(&mut self, closing: char, depth: usize) -> Result<Vec<EdnNode<'a>>, ApiError> {
        let mut items = Vec::new();
        loop {
            self.skip_ws();
            match self.peek_char() {
                Some(c) if c == closing => {
                    self.next_char();
                    return Ok(items);
                }
                None => {
                    return Err(ApiError::BadRequest(format!(
                        "Unterminated EDN collection: expected '{closing}'"
                    )));
                }
                _ => items.push(self.parse_value(depth)?),
            }
        }
    }

    fn parse_map(&mut self, depth: usize) -> Result<Vec<(EdnNode<'a>, EdnNode<'a>)>, ApiError> {
        let mut entries = Vec::new();
        loop {
            self.skip_ws();
            match self.peek_char() {
                Some('}') => {
                    self.next_char();
                    return Ok(entries);
                }
                None => {
                    return Err(ApiError::BadRequest(
                        "Unterminated EDN map: expected '}'".to_string(),
                    ));
                }
                _ => {
                    let k = self.parse_value(depth)?;
                    self.skip_ws();
                    if self.peek_char() == Some('}') || self.peek_char().is_none() {
                        return Err(ApiError::BadRequest(
                            "EDN map must contain an even number of forms".to_string(),
                        ));
                    }
                    let v = self.parse_value(depth)?;
                    entries.push((k, v));
                }
            }
        }
    }

    fn parse_string(&mut self) -> Result<Cow<'a, str>, ApiError> {
        self.next_char(); // opening '"'
        let content_start = self.pos;
        let mut has_escapes = false;

        while let Some(c) = self.next_char() {
            if c == '\\' {
                has_escapes = true;
                if self.next_char().is_none() {
                    return Err(ApiError::BadRequest(
                        "Unterminated escape sequence in EDN string".to_string(),
                    ));
                }
            } else if c == '"' {
                let content_end = self.pos - 1;
                let raw = &self.src[content_start..content_end];
                if !has_escapes {
                    return Ok(Cow::Borrowed(raw));
                }
                return unescape_edn_cow(raw);
            }
        }

        Err(ApiError::BadRequest(
            "Unterminated string literal in EDN payload".to_string(),
        ))
    }
}

fn is_edn_delim(c: char) -> bool {
    c.is_whitespace() || matches!(c, ',' | ';' | '[' | ']' | '{' | '}' | '(' | ')' | '"')
}

fn unescape_edn_cow(raw: &str) -> Result<Cow<'_, str>, ApiError> {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some(other) => {
                    return Err(ApiError::BadRequest(format!(
                        "Unsupported escape sequence '\\{other}' in EDN string"
                    )));
                }
                None => {
                    return Err(ApiError::BadRequest(
                        "Unterminated escape sequence in EDN string".to_string(),
                    ));
                }
            }
        } else {
            out.push(c);
        }
    }
    Ok(Cow::Owned(out))
}

fn edn_node_to_timestamp(node: &EdnNode<'_>) -> Result<i64, ApiError> {
    match &node.kind {
        EdnKind::Int(i) => Ok(*i),
        EdnKind::String(s) => parse_timestamp_str(s),
        EdnKind::Tagged(tag, inner) if *tag == "inst" => match &inner.kind {
            EdnKind::String(s) => parse_timestamp_str(s),
            _ => Err(ApiError::BadRequest(
                "#inst tag must wrap an RFC3339 timestamp string".to_string(),
            )),
        },
        _ => Err(ApiError::BadRequest(
            "Expected integer timestamp or #inst \"...\" literal".to_string(),
        )),
    }
}

fn edn_node_to_u64(node: &EdnNode<'_>, field: &str) -> Result<u64, ApiError> {
    match &node.kind {
        EdnKind::Int(i) if *i >= 0 => Ok((*i).cast_unsigned()),
        _ => Err(ApiError::BadRequest(format!(
            "Field '{field}' must be a non-negative integer"
        ))),
    }
}

fn edn_node_to_bool(node: &EdnNode<'_>, field: &str) -> Result<bool, ApiError> {
    match &node.kind {
        EdnKind::Bool(b) => Ok(*b),
        _ => Err(ApiError::BadRequest(format!(
            "Field '{field}' must be a boolean (true or false)"
        ))),
    }
}

fn edn_node_to_value(node: &EdnNode<'_>) -> Result<Value, ApiError> {
    match &node.kind {
        EdnKind::Bool(b) => Ok(Value::Boolean(*b)),
        EdnKind::Int(i) => Ok(Value::Int64(*i)),
        EdnKind::Float(f) => Ok(Value::Float64(*f)),
        EdnKind::String(s) => Ok(Value::String(s.to_string())),
        EdnKind::Keyword(k) => Ok(Value::Keyword((*k).to_string())),
        EdnKind::Tagged(tag, inner) => match *tag {
            "inst" => Ok(Value::Timestamp(edn_node_to_timestamp(node)?)),
            "uuid" => match &inner.kind {
                EdnKind::String(s) => Ok(Value::Uuid(parse_uuid_hex_str(s)?)),
                _ => Err(ApiError::BadRequest(
                    "#uuid tag must wrap a UUID string".to_string(),
                )),
            },
            "bytes" => match &inner.kind {
                EdnKind::String(s) => Ok(Value::Bytes(decode_hex_bytes(s)?)),
                _ => Err(ApiError::BadRequest(
                    "#bytes tag must wrap a hex string".to_string(),
                )),
            },
            "dec" | "decimal" | "bigdec" => match &inner.kind {
                EdnKind::String(s) => parse_decimal_str(s),
                _ => Err(ApiError::BadRequest(
                    "#dec tag must wrap a decimal string".to_string(),
                )),
            },
            "ref" => Ok(Value::Ref(edn_node_to_u64(inner, "#ref")?)),
            other => Err(ApiError::BadRequest(format!("Unknown EDN tag '#{other}'"))),
        },
        EdnKind::Vector(items) | EdnKind::List(items) => {
            let mut list = Vec::with_capacity(items.len());
            for item in items {
                list.push(edn_node_to_value(item)?);
            }
            Ok(Value::List(list))
        }
        _ => Err(ApiError::BadRequest(
            "Unsupported EDN value inside query input".to_string(),
        )),
    }
}

fn edn_node_to_query_input(node: &EdnNode<'_>, src: &str) -> Result<QueryInput, ApiError> {
    if let EdnKind::Map(entries) = &node.kind
        && entries.len() == 1
    {
        let (k_node, v_node) = &entries[0];
        if let Some(k) = k_node.as_keyword_or_str() {
            let norm = k.trim_start_matches(':');
            match norm {
                "scalar" => return Ok(QueryInput::Scalar(edn_node_to_value(v_node)?)),
                "collection" => {
                    let EdnKind::Vector(items) = &v_node.kind else {
                        return Err(ApiError::BadRequest(
                            ":collection query input must be an EDN vector".to_string(),
                        ));
                    };
                    let mut vals = Vec::with_capacity(items.len());
                    for item in items {
                        vals.push(edn_node_to_value(item)?);
                    }
                    return Ok(QueryInput::Collection(vals));
                }
                "tuple" => {
                    let EdnKind::Vector(items) = &v_node.kind else {
                        return Err(ApiError::BadRequest(
                            ":tuple query input must be an EDN vector".to_string(),
                        ));
                    };
                    let mut vals = Vec::with_capacity(items.len());
                    for item in items {
                        vals.push(edn_node_to_value(item)?);
                    }
                    return Ok(QueryInput::Tuple(vals));
                }
                "relation" => {
                    let EdnKind::Vector(rows) = &v_node.kind else {
                        return Err(ApiError::BadRequest(
                            ":relation query input must be an EDN vector of vectors".to_string(),
                        ));
                    };
                    let mut out_rows = Vec::with_capacity(rows.len());
                    for row in rows {
                        let EdnKind::Vector(cells) = &row.kind else {
                            return Err(ApiError::BadRequest(
                                "Each row in :relation must be an EDN vector".to_string(),
                            ));
                        };
                        let mut tup = Vec::with_capacity(cells.len());
                        for c in cells {
                            tup.push(edn_node_to_value(c)?);
                        }
                        out_rows.push(tup);
                    }
                    return Ok(QueryInput::Relation(out_rows));
                }
                "rules" => {
                    let rules_str = match &v_node.kind {
                        EdnKind::String(s) => s.to_string(),
                        EdnKind::Vector(_) => v_node.raw_slice(src).to_string(),
                        _ => {
                            return Err(ApiError::BadRequest(
                                ":rules query input must be a string or EDN vector".to_string(),
                            ));
                        }
                    };
                    return Ok(QueryInput::Rules(rules_str));
                }
                _ => {}
            }
        }
    }

    Ok(QueryInput::Scalar(edn_node_to_value(node)?))
}

fn parse_edn_schema_map(entries: &[(EdnNode<'_>, EdnNode<'_>)]) -> Result<AttributeSpec, ApiError> {
    let mut ident: Option<String> = None;
    let mut value_type: Option<String> = None;
    let mut cardinality: Option<String> = None;
    let mut unique: Option<String> = None;
    let mut is_unique = false;
    let mut is_component = false;
    let mut no_history = false;

    for (k_node, v_node) in entries {
        let Some(raw_key) = k_node.as_keyword_or_str() else {
            return Err(ApiError::BadRequest(
                "EDN schema map keys must be keywords or strings".to_string(),
            ));
        };

        match raw_key {
            ":db/ident" | ":ident" | "ident" => {
                let Some(val) = v_node.as_keyword_or_str() else {
                    return Err(ApiError::BadRequest(
                        "Schema :db/ident must be a keyword or string".to_string(),
                    ));
                };
                ident = Some(normalize_keyword_str(val)?);
            }
            ":db/valueType" | ":db/value-type" | ":value-type" | ":value_type" | ":valueType"
            | "value_type" => {
                let Some(val) = v_node.as_keyword_or_str() else {
                    return Err(ApiError::BadRequest(
                        "Schema :db/valueType must be a keyword or string".to_string(),
                    ));
                };
                value_type = Some(val.to_string());
            }
            ":db/cardinality" | ":cardinality" | "cardinality" => {
                let Some(val) = v_node.as_keyword_or_str() else {
                    return Err(ApiError::BadRequest(
                        "Schema :db/cardinality must be a keyword or string".to_string(),
                    ));
                };
                cardinality = Some(val.to_string());
            }
            ":db/unique" | ":unique" | "unique" => {
                if matches!(v_node.kind, EdnKind::Nil) {
                    unique = Some("none".to_string());
                } else if let Some(val) = v_node.as_keyword_or_str() {
                    unique = Some(val.to_string());
                } else {
                    return Err(ApiError::BadRequest(
                        "Schema :db/unique must be a keyword or string".to_string(),
                    ));
                }
            }
            ":is-unique" | ":is_unique" | ":isUnique" | "is_unique" => {
                is_unique = edn_node_to_bool(v_node, ":is-unique")?;
            }
            ":db/isComponent" | ":is-component" | ":is_component" | ":isComponent"
            | "is_component" => {
                is_component = edn_node_to_bool(v_node, ":db/isComponent")?;
            }
            ":db/noHistory" | ":no-history" | ":no_history" | ":noHistory" | "no_history" => {
                no_history = edn_node_to_bool(v_node, ":db/noHistory")?;
            }
            other => {
                return Err(ApiError::BadRequest(format!(
                    "Unknown schema attribute field: '{other}'"
                )));
            }
        }
    }

    let dto = SchemaAttributeDto {
        ident: ident.ok_or_else(|| {
            ApiError::BadRequest("EDN schema map missing required :db/ident".to_string())
        })?,
        value_type: value_type.ok_or_else(|| {
            ApiError::BadRequest("EDN schema map missing required :db/valueType".to_string())
        })?,
        cardinality,
        unique,
        is_unique,
        is_component,
        no_history,
    };
    dto.into_attribute_spec()
}

/// Parses an EDN schema definition body (vector of maps, single map, or `{:attributes [...]}`).
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `input` is empty, malformed EDN, or contains invalid
/// attribute definitions.
pub fn parse_edn_schema(input: &str) -> Result<Vec<AttributeSpec>, ApiError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ApiError::BadRequest(
            "Empty EDN schema request body".to_string(),
        ));
    }

    let root = MiniEdnParser::new(trimmed).parse_all()?;
    match &root.kind {
        EdnKind::Vector(items) => {
            let mut specs = Vec::with_capacity(items.len());
            for item in items {
                let EdnKind::Map(entries) = &item.kind else {
                    return Err(ApiError::BadRequest(
                        "Each element in EDN schema vector must be a map".to_string(),
                    ));
                };
                specs.push(parse_edn_schema_map(entries)?);
            }
            Ok(specs)
        }
        EdnKind::Map(entries) => {
            if entries.len() == 1
                && entries[0]
                    .0
                    .as_keyword_or_str()
                    .is_some_and(|k| matches!(k, ":attributes" | "attributes"))
            {
                let EdnKind::Vector(items) = &entries[0].1.kind else {
                    return Err(ApiError::BadRequest(
                        ":attributes must be an EDN vector of schema maps".to_string(),
                    ));
                };
                let mut specs = Vec::with_capacity(items.len());
                for item in items {
                    let EdnKind::Map(map_entries) = &item.kind else {
                        return Err(ApiError::BadRequest(
                            "Each element in :attributes vector must be a map".to_string(),
                        ));
                    };
                    specs.push(parse_edn_schema_map(map_entries)?);
                }
                Ok(specs)
            } else {
                Ok(vec![parse_edn_schema_map(entries)?])
            }
        }
        _ => Err(ApiError::BadRequest(
            "EDN schema payload must be a vector of attribute maps or an attribute map".to_string(),
        )),
    }
}

/// Parsed EDN query request containing both the [`QueryRequest`] metadata and resolved [`QueryInput`]s.
pub struct ParsedEdnQuery {
    /// Parsed query string and bitemporal/formatting options.
    pub request: QueryRequest,
    /// Positional `:in` parameter bindings parsed from `:inputs`.
    pub core_inputs: Vec<QueryInput>,
}

/// Parses an EDN query request body (either a raw `[:find ...]` Datalog vector or a `{:query ...}` map).
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `input` is empty, malformed EDN, missing `:query`, or
/// contains unknown or mistyped option fields.
pub fn parse_edn_query(input: &str) -> Result<ParsedEdnQuery, ApiError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ApiError::BadRequest("Empty query request body".to_string()));
    }

    if trimmed.starts_with('[') {
        return Ok(ParsedEdnQuery {
            request: QueryRequest {
                query: trimmed.to_string(),
                ..Default::default()
            },
            core_inputs: Vec::new(),
        });
    }

    let root = MiniEdnParser::new(trimmed).parse_all()?;
    let EdnKind::Map(entries) = &root.kind else {
        return Err(ApiError::BadRequest(
            "EDN query payload must be a Datalog vector '[:find ...]' or an EDN map '{:query ...}'"
                .to_string(),
        ));
    };

    parse_edn_query_map_entries(entries, trimmed)
}

fn parse_edn_query_map_entries(
    entries: &[(EdnNode<'_>, EdnNode<'_>)],
    src: &str,
) -> Result<ParsedEdnQuery, ApiError> {
    let mut req = QueryRequest::default();
    let mut core_inputs = Vec::new();
    let mut has_query = false;

    for (k_node, v_node) in entries {
        let Some(raw_key) = k_node.as_keyword_or_str() else {
            return Err(ApiError::BadRequest(
                "EDN query map keys must be keywords or strings".to_string(),
            ));
        };

        match raw_key {
            ":query" | "query" | ":q" => {
                has_query = true;
                req.query = match &v_node.kind {
                    EdnKind::String(s) => s.to_string(),
                    EdnKind::Vector(_) => v_node.raw_slice(src).to_string(),
                    _ => {
                        return Err(ApiError::BadRequest(
                            ":query must be a Datalog string or inline EDN vector".to_string(),
                        ));
                    }
                };
            }
            ":as-of" | ":as_of" | "as_of" => {
                if !matches!(v_node.kind, EdnKind::Nil) {
                    req.as_of = Some(edn_node_to_timestamp(v_node)?);
                }
            }
            ":as-of-tx" | ":as_of_tx" | "as_of_tx" => {
                if !matches!(v_node.kind, EdnKind::Nil) {
                    req.as_of_tx = Some(edn_node_to_u64(v_node, ":as-of-tx")?);
                }
            }
            ":as-of-tx-time" | ":as_of_tx_time" | "as_of_tx_time" => {
                if !matches!(v_node.kind, EdnKind::Nil) {
                    req.as_of_tx_time = Some(edn_node_to_timestamp(v_node)?);
                }
            }
            ":history" | "history" => {
                req.history = edn_node_to_bool(v_node, ":history")?;
            }
            ":rules" | "rules" => {
                if !matches!(v_node.kind, EdnKind::Nil) {
                    req.rules = Some(match &v_node.kind {
                        EdnKind::String(s) => s.to_string(),
                        EdnKind::Vector(_) => v_node.raw_slice(src).to_string(),
                        _ => {
                            return Err(ApiError::BadRequest(
                                ":rules must be a Datalog rules string or inline EDN vector"
                                    .to_string(),
                            ));
                        }
                    });
                }
            }
            ":inputs" | "inputs" => {
                let EdnKind::Vector(items) = &v_node.kind else {
                    return Err(ApiError::BadRequest(
                        ":inputs must be an EDN vector".to_string(),
                    ));
                };
                core_inputs.reserve(items.len());
                for item in items {
                    core_inputs.push(edn_node_to_query_input(item, src)?);
                }
            }
            ":format" | "format" => {
                if !matches!(v_node.kind, EdnKind::Nil) {
                    let Some(fmt) = v_node.as_keyword_or_str() else {
                        return Err(ApiError::BadRequest(
                            ":format must be a keyword or string".to_string(),
                        ));
                    };
                    req.format = Some(fmt.trim_start_matches(':').to_string());
                }
            }
            ":timeout-ms" | ":timeout_ms" | "timeout_ms" => {
                if !matches!(v_node.kind, EdnKind::Nil) {
                    req.timeout_ms = Some(edn_node_to_u64(v_node, ":timeout-ms")?);
                }
            }
            other => {
                return Err(ApiError::BadRequest(format!(
                    "Unknown query request field: '{other}'"
                )));
            }
        }
    }

    if !has_query || req.query.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "Query request missing non-empty :query field".to_string(),
        ));
    }

    Ok(ParsedEdnQuery {
        request: req,
        core_inputs,
    })
}

/// Parses an EDN speculative `POST /api/v1/with` request map (`{:tx [...] :query ...}`).
///
/// # Errors
///
/// Returns [`ApiError::BadRequest`] if `input` is empty, malformed EDN, not a map, or missing a
/// valid `:query` field.
pub fn parse_edn_with_request(input: &str) -> Result<ResolvedWithRequest, ApiError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ApiError::BadRequest(
            "Empty speculative /with request body".to_string(),
        ));
    }

    let root = MiniEdnParser::new(trimmed).parse_all()?;
    let EdnKind::Map(entries) = &root.kind else {
        return Err(ApiError::BadRequest(
            "EDN /api/v1/with payload must be a map '{:tx [...] :query ...}'".to_string(),
        ));
    };

    let mut tx_edn: Option<String> = None;
    let mut tx_time: Option<i64> = None;
    let mut query_entries: Vec<(EdnNode<'_>, EdnNode<'_>)> = Vec::with_capacity(entries.len());

    for (k_node, v_node) in entries {
        let Some(raw_key) = k_node.as_keyword_or_str() else {
            return Err(ApiError::BadRequest(
                "EDN /with map keys must be keywords or strings".to_string(),
            ));
        };

        match raw_key {
            ":tx" | ":ops" | ":tx-data" | ":tx_data" | ":edn" | "tx" | "ops" | "edn" => {
                let s = match &v_node.kind {
                    EdnKind::String(s) => s.to_string(),
                    EdnKind::Vector(_) => v_node.raw_slice(trimmed).to_string(),
                    _ => {
                        return Err(ApiError::BadRequest(
                            ":tx must be an EDN transaction vector or string".to_string(),
                        ));
                    }
                };
                tx_edn = Some(s);
            }
            ":tx-time" | ":tx_time" | "tx_time" => {
                if !matches!(v_node.kind, EdnKind::Nil) {
                    tx_time = Some(edn_node_to_timestamp(v_node)?);
                }
            }
            _ => {
                let k_copy = shallow_clone_key(k_node);
                let v_copy = shallow_clone_node(v_node);
                query_entries.push((k_copy, v_copy));
            }
        }
    }

    let parsed_query = parse_edn_query_map_entries(&query_entries, trimmed)?;
    let tx = match tx_edn {
        Some(edn_str) => SpeculativeTxSource::Edn(edn_str),
        None => SpeculativeTxSource::Ops(Vec::new()),
    };

    Ok(ResolvedWithRequest {
        tx,
        tx_time,
        query: parsed_query.request,
        core_inputs: parsed_query.core_inputs,
    })
}

fn shallow_clone_key<'a>(node: &EdnNode<'a>) -> EdnNode<'a> {
    shallow_clone_node(node)
}

fn shallow_clone_node<'a>(node: &EdnNode<'a>) -> EdnNode<'a> {
    let kind = match &node.kind {
        EdnKind::Keyword(k) => EdnKind::Keyword(k),
        EdnKind::Symbol(s) => EdnKind::Symbol(s),
        EdnKind::String(s) => EdnKind::String(s.clone()),
        EdnKind::Int(i) => EdnKind::Int(*i),
        EdnKind::Float(f) => EdnKind::Float(*f),
        EdnKind::Bool(b) => EdnKind::Bool(*b),
        EdnKind::Nil => EdnKind::Nil,
        EdnKind::Tagged(tag, inner) => EdnKind::Tagged(tag, Box::new(shallow_clone_node(inner))),
        EdnKind::Vector(items) => EdnKind::Vector(items.iter().map(shallow_clone_node).collect()),
        EdnKind::List(items) => EdnKind::List(items.iter().map(shallow_clone_node).collect()),
        EdnKind::Set(items) => EdnKind::Set(items.iter().map(shallow_clone_node).collect()),
        EdnKind::Map(entries) => EdnKind::Map(
            entries
                .iter()
                .map(|(k, v)| (shallow_clone_node(k), shallow_clone_node(v)))
                .collect(),
        ),
    };
    EdnNode {
        kind,
        start: node.start,
        end: node.end,
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::*;

    #[test]
    fn test_schema_all_10_value_types_and_invalid_rejection() {
        let cases = [
            ("Boolean", ValueType::Boolean),
            (":db.type/boolean", ValueType::Boolean),
            ("Int64", ValueType::Int64),
            (":db.type/long", ValueType::Int64),
            ("Float64", ValueType::Float64),
            (":db.type/double", ValueType::Float64),
            ("String", ValueType::String),
            (":db.type/string", ValueType::String),
            ("Ref", ValueType::Ref),
            (":db.type/ref", ValueType::Ref),
            ("Timestamp", ValueType::Timestamp),
            (":db.type/instant", ValueType::Timestamp),
            ("Uuid", ValueType::Uuid),
            (":db.type/uuid", ValueType::Uuid),
            ("Keyword", ValueType::Keyword),
            (":db.type/keyword", ValueType::Keyword),
            ("Decimal", ValueType::Decimal),
            (":db.type/bigdec", ValueType::Decimal),
            ("Bytes", ValueType::Bytes),
            (":db.type/bytes", ValueType::Bytes),
        ];

        for (raw_vt, expected_vt) in cases {
            let dto = SchemaAttributeDto {
                ident: ":test/attr".to_string(),
                value_type: raw_vt.to_string(),
                cardinality: Some("many".to_string()),
                unique: Some("identity".to_string()),
                is_unique: false,
                is_component: true,
                no_history: true,
            };
            let spec = dto.into_attribute_spec().unwrap();
            assert_eq!(spec.value_type, expected_vt);
            assert_eq!(spec.cardinality, Cardinality::Many);
            assert_eq!(spec.unique, UniqueMode::Identity);
            assert!(spec.is_component);
            assert!(spec.no_history);
        }

        // Legacy is_unique fallback
        let legacy = SchemaAttributeDto {
            ident: ":user/email".to_string(),
            value_type: "String".to_string(),
            cardinality: None,
            unique: None,
            is_unique: true,
            is_component: false,
            no_history: false,
        }
        .into_attribute_spec()
        .unwrap();
        assert_eq!(legacy.cardinality, Cardinality::One);
        assert_eq!(legacy.unique, UniqueMode::Value);

        // Reject typo value_type with 400 BadRequest (never silently fall back to String!)
        let bad_vt = SchemaAttributeDto {
            ident: ":user/age".to_string(),
            value_type: "Int65".to_string(),
            cardinality: None,
            unique: None,
            is_unique: false,
            is_component: false,
            no_history: false,
        }
        .into_attribute_spec()
        .unwrap_err();
        assert_eq!(bad_vt.status_code(), StatusCode::BAD_REQUEST);

        // EDN schema vector parsing
        let edn_specs = parse_edn_schema(
            r"[{:db/ident :user/email
                 :db/valueType :db.type/string
                 :db/unique :db.unique/identity
                 :db/cardinality :db.cardinality/one
                 :db/isComponent false
                 :db/noHistory true}]",
        )
        .unwrap();
        assert_eq!(edn_specs.len(), 1);
        assert_eq!(edn_specs[0].ident, ":user/email");
        assert_eq!(edn_specs[0].value_type, ValueType::String);
        assert_eq!(edn_specs[0].unique, UniqueMode::Identity);
        assert!(edn_specs[0].no_history);
    }

    #[test]
    fn test_json_value_parsing_all_10_types() {
        assert_eq!(
            parse_json_value(&serde_json::json!(true), None).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            parse_json_value(&serde_json::json!(42), None).unwrap(),
            Value::Int64(42)
        );
        assert_eq!(
            parse_json_value(&serde_json::json!(3.25), None).unwrap(),
            Value::Float64(3.25)
        );
        assert_eq!(
            parse_json_value(&serde_json::json!("hello"), None).unwrap(),
            Value::String("hello".to_string())
        );
        assert_eq!(
            parse_json_value(&serde_json::json!({"$ref": 99}), None).unwrap(),
            Value::Ref(99)
        );
        assert_eq!(
            parse_json_value(&serde_json::json!({"$keyword": ":role/admin"}), None).unwrap(),
            Value::Keyword(":role/admin".to_string())
        );
        assert_eq!(
            parse_json_value(
                &serde_json::json!({"$timestamp": "2025-01-01T00:00:00Z"}),
                None
            )
            .unwrap(),
            Value::Timestamp(1_735_689_600_000_000)
        );
        assert_eq!(
            parse_json_value(
                &serde_json::json!({"$uuid": "550e8400-e29b-41d4-a716-446655440000"}),
                None
            )
            .unwrap(),
            Value::Uuid([
                0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
                0x00, 0x00
            ])
        );
        assert_eq!(
            parse_json_value(&serde_json::json!({"$decimal": "123.450"}), None).unwrap(),
            Value::decimal(12345, 2)
        );
        assert_eq!(
            parse_json_value(&serde_json::json!({"$bytes": "deadbeef"}), None).unwrap(),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
        assert_eq!(
            parse_json_value(&serde_json::json!({"$bytes": [222, 173, 190, 239]}), None).unwrap(),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
    }

    #[test]
    fn test_wire_tx_ops_parsing_all_variants() {
        let mut schema = SchemaMap::new();
        schema.add_attribute_full(
            ":user/email",
            ValueType::String,
            UniqueMode::Identity,
            Cardinality::One,
            false,
            false,
        );
        schema.add_attribute(":user/manager", ValueType::Ref, false);
        schema.add_attribute(":user/age", ValueType::Int64, false);

        let payload = br#"{
            "tx_time": 5000,
            "ops": [
                { "op": "add", "e": "alice", "ident": ":user/email", "v": "alice@example.com" },
                { "op": "add", "e": [":user/email", "alice@example.com"], "ident": ":user/manager", "v": {"$ref": 42} },
                { "op": "retract", "e": 42, "ident": ":user/age", "v": 29, "valid_time": 1000 },
                { "op": "cas", "e": "alice", "ident": ":user/age", "old_v": null, "new_v": 30 },
                { "op": "retract_entity", "e": 99 },
                { "op": "retract_range", "e": 42, "ident": ":user/age", "valid_from": 100, "valid_to": 200 }
            ]
        }"#;

        let resolved = parse_json_transaction(payload, &schema).unwrap();
        let ResolvedJsonTx::Ops { ops, tx_time } = resolved else {
            panic!("Expected Ops variant");
        };
        assert_eq!(tx_time, Some(5000));
        assert_eq!(ops.len(), 6);

        assert_eq!(
            ops[0],
            TxOp::Add {
                e: EntityRef::TempId("alice".to_string()),
                ident: ":user/email".to_string(),
                v: TxValue::Literal(Value::String("alice@example.com".to_string())),
                valid_time: None,
            }
        );
        assert_eq!(
            ops[1],
            TxOp::Add {
                e: EntityRef::LookupRef(
                    ":user/email".to_string(),
                    Box::new(Value::String("alice@example.com".to_string()))
                ),
                ident: ":user/manager".to_string(),
                v: TxValue::Ref(EntityRef::Id(42)),
                valid_time: None,
            }
        );
        assert_eq!(
            ops[2],
            TxOp::Retract {
                e: EntityRef::Id(42),
                ident: ":user/age".to_string(),
                v: TxValue::Literal(Value::Int64(29)),
                valid_time: Some(1000),
            }
        );
        assert_eq!(
            ops[3],
            TxOp::Cas {
                e: EntityRef::TempId("alice".to_string()),
                ident: ":user/age".to_string(),
                old_v: None,
                new_v: Value::Int64(30),
                valid_time: None,
            }
        );
        assert_eq!(
            ops[4],
            TxOp::RetractEntity {
                e: EntityRef::Id(99),
                valid_time: None,
            }
        );
        assert_eq!(
            ops[5],
            TxOp::RetractRange {
                e: EntityRef::Id(42),
                ident: ":user/age".to_string(),
                valid_from: 100,
                valid_to: 200,
            }
        );
    }

    #[test]
    fn test_edn_query_map_and_raw_vector_parsing() {
        let raw_q = parse_edn_query("[:find ?e :where [?e :user/name ?n]]").unwrap();
        assert_eq!(raw_q.request.query, "[:find ?e :where [?e :user/name ?n]]");
        assert_eq!(raw_q.core_inputs, [] as [mesodb_core::QueryInput; 0]);

        let map_q = parse_edn_query(
            r#"{:query "[:find ?e :in $ ?name :where [?e :user/name ?name]]"
                :as-of 100
                :as-of-tx 2
                :as-of-tx-time #inst "2025-01-01T00:00:00Z"
                :history true
                :inputs ["Alice"]
                :format :tabular
                :timeout-ms 2500}"#,
        )
        .unwrap();
        assert_eq!(
            map_q.request.query,
            "[:find ?e :in $ ?name :where [?e :user/name ?name]]"
        );
        assert_eq!(map_q.request.as_of, Some(100));
        assert_eq!(map_q.request.as_of_tx, Some(2));
        assert_eq!(map_q.request.as_of_tx_time, Some(1_735_689_600_000_000));
        assert!(map_q.request.history);
        assert_eq!(map_q.request.format.as_deref(), Some("tabular"));
        assert_eq!(map_q.request.timeout_ms, Some(2500));
        assert_eq!(
            map_q.core_inputs,
            vec![QueryInput::Scalar(Value::String("Alice".to_string()))]
        );
    }
}
