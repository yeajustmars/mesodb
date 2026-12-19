// mesodb-core/src/schema.rs

//! Schema attribute definitions, [`SchemaMap`] registry, and versioned [`crate::schema::SchemaTimeline`].

use std::{collections::BTreeMap, sync::Arc};

use ahash::AHashMap;
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    error::MesoError,
    types::{AttributeId, Result, Value},
};

#[cfg(test)]
#[path = "tests/schema_tests.rs"]
mod tests;

/// Declared storage and validation type for an [`Attribute`].
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum ValueType {
    /// Boolean (`bool`).
    Boolean,
    /// Signed 64-bit integer (`i64`).
    Int64,
    /// 64-bit floating-point number (`f64`).
    Float64,
    /// UTF-8 string (`String`).
    String,
    /// Entity reference ([`crate::types::EntityId`]).
    Ref,
    /// Microsecond Unix timestamp ([`crate::types::TimestampMicros`]).
    Timestamp,
    /// 16-byte UUID (`[u8; 16]`).
    Uuid,
    /// EDN keyword (`String`).
    Keyword,
    /// Exact base-10 decimal (`i128` mantissa + `u8` scale).
    Decimal,
    /// Raw byte buffer (`Vec<u8>`).
    Bytes,
}

/// Maximum number of concurrent values an entity may hold for a given [`Attribute`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, Serialize, Deserialize)]
pub enum Cardinality {
    /// Single-valued attribute; asserting a new value automatically retracts the previous value.
    #[default]
    One,
    /// Multi-valued set attribute; an entity may hold multiple distinct values simultaneously.
    Many,
}

/// Uniqueness enforcement mode for an [`Attribute`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, Serialize, Deserialize)]
pub enum UniqueMode {
    /// No uniqueness constraint.
    #[default]
    None,
    /// `:db.unique/value` — rejects transactions that assert a value already owned by another entity.
    Value,
    /// `:db.unique/identity` — upserts by resolving a `TempId` to the existing owner of the value.
    Identity,
}

/// Full metadata record for a registered schema attribute.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct Attribute {
    /// Internal compact [`AttributeId`] assigned by [`SchemaMap`].
    pub id: AttributeId,
    /// Namespaced keyword identifier (e.g., `":user/email"`).
    pub ident: String,
    /// Declared [`ValueType`] enforced on all datoms for this attribute.
    pub value_type: ValueType,
    /// Legacy boolean flag mirroring `unique != UniqueMode::None`.
    pub is_unique: bool,
    /// Uniqueness constraint mode (`None`, `Value`, or `Identity`).
    pub unique: UniqueMode,
    /// Single-valued (`One`) or multi-valued (`Many`) cardinality.
    pub cardinality: Cardinality,
    /// Marks a [`ValueType::Ref`] attribute as owning child component entities (retracted on `[:db/retractEntity]`).
    pub is_component: bool,
    /// Indicates whether historical versions of this attribute may be omitted during compaction.
    pub no_history: bool,
}

impl Attribute {
    /// Returns `true` if this attribute enforces either [`UniqueMode::Value`] or [`UniqueMode::Identity`].
    pub fn is_unique(&self) -> bool {
        self.is_unique || self.unique != UniqueMode::None
    }
}

/// Persistent WAL record capturing an atomic schema evolution event.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum SchemaMutation {
    /// Registers a new [`Attribute`] at the given transaction ID and timestamp.
    AddAttribute {
        /// Transaction ID at which the attribute was committed.
        tx_id: u64,
        /// Transaction commit timestamp in Unix microseconds.
        timestamp: i64,
        /// Newly added [`Attribute`] definition.
        attribute: Attribute,
    },
}

/// Versioned history of [`SchemaMap`] snapshots indexed by both transaction ID and commit timestamp.
#[derive(Debug, Clone)]
pub struct SchemaTimeline {
    versions: BTreeMap<u64, Arc<SchemaMap>>,
    time_index: BTreeMap<i64, u64>,
    latest_tx: u64,
}

impl Default for SchemaTimeline {
    fn default() -> Self {
        let mut versions = BTreeMap::new();
        versions.insert(0, Arc::new(SchemaMap::new()));

        let mut time_index = BTreeMap::new();
        time_index.insert(0, 0);

        Self {
            versions,
            time_index,
            latest_tx: 0,
        }
    }
}

impl SchemaTimeline {
    /// Creates a new [`SchemaTimeline`] seeded with an empty schema at transaction `0`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a new schema snapshot committed at `tx_id` and `timestamp`.
    pub fn append_version(&mut self, tx_id: u64, timestamp: i64, new_schema: SchemaMap) {
        self.versions.insert(tx_id, Arc::new(new_schema));
        self.time_index.insert(timestamp, tx_id);
        self.latest_tx = tx_id;
    }

    /// Converts a wall-clock microsecond `timestamp` into the latest active `TxId` at or before that instant.
    pub fn tx_for_timestamp(&self, timestamp: i64) -> u64 {
        self.time_index
            .range(..=timestamp)
            .next_back()
            .map_or(0, |(_, &tx)| tx)
    }

    /// Returns the [`SchemaMap`] snapshot active at transaction `tx_id`.
    pub fn get_schema_at(&self, tx_id: u64) -> Arc<SchemaMap> {
        let (_, schema) = self.versions.range(..=tx_id).next_back().unwrap();
        Arc::clone(schema)
    }

    /// Returns all `(tx_id, schema)` snapshots active across the inclusive range `start_tx..=end_tx`.
    ///
    /// # Panics
    ///
    /// Panics if `start_tx == u64::MAX` due to arithmetic overflow in `start_tx + 1`.
    pub fn get_versions_in_range(&self, start_tx: u64, end_tx: u64) -> Vec<(u64, Arc<SchemaMap>)> {
        let mut active_versions = Vec::new();
        let (&base_tx, base_schema) = self.versions.range(..=start_tx).next_back().unwrap();
        active_versions.push((base_tx, Arc::clone(base_schema)));

        for (&tx, schema) in self.versions.range((start_tx + 1)..=end_tx) {
            active_versions.push((tx, Arc::clone(schema)));
        }
        active_versions
    }

    /// Returns the highest transaction ID recorded in this timeline.
    pub fn latest_tx(&self) -> u64 {
        self.latest_tx
    }
}

/// Bidirectional registry mapping attribute keyword idents to compact [`AttributeId`] definitions.
///
/// IDs `1..=99` are reserved for internal system attributes; user attributes start at `100`.
///
/// # Examples
///
/// ```
/// use mesodb_core::{Cardinality, SchemaMap, UniqueMode, Value, ValueType};
///
/// let mut schema = SchemaMap::new();
/// let attr = schema.add_attribute_full(
///     ":user/email",
///     ValueType::String,
///     UniqueMode::Identity,
///     Cardinality::One,
///     false,
///     false,
/// );
/// assert!(attr.is_unique());
/// assert!(schema.validate_value(":user/email", &Value::String("a@b.com".into())).is_ok());
/// ```
#[derive(Debug, Default, Clone)]
pub struct SchemaMap {
    by_ident: AHashMap<String, Arc<Attribute>>,
    by_id: AHashMap<AttributeId, Arc<Attribute>>,
    next_id: AttributeId,
}

impl SchemaMap {
    /// Creates an empty [`SchemaMap`] with the user attribute ID allocator starting at `100`.
    pub fn new() -> Self {
        Self {
            by_ident: AHashMap::new(),
            by_id: AHashMap::new(),
            next_id: 100, // Reserve 1-99 for internal system attributes
        }
    }

    #[inline]
    /// Returns the number of registered attributes.
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    #[inline]
    /// Returns `true` if no attributes are registered.
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    /// Registers a [`Cardinality::One`] attribute with optional [`UniqueMode::Value`] uniqueness.
    pub fn add_attribute(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
    ) -> Arc<Attribute> {
        self.add_attribute_with_cardinality(ident, value_type, is_unique, Cardinality::One)
    }

    /// Registers an attribute with explicit [`Cardinality`] and optional [`UniqueMode::Value`] uniqueness.
    pub fn add_attribute_with_cardinality(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
        cardinality: Cardinality,
    ) -> Arc<Attribute> {
        let unique = if is_unique {
            UniqueMode::Value
        } else {
            UniqueMode::None
        };
        self.add_attribute_full(ident, value_type, unique, cardinality, false, false)
    }

    /// Registers an attribute with full configuration for uniqueness, cardinality, component ownership, and history retention.
    pub fn add_attribute_full(
        &mut self,
        ident: &str,
        value_type: ValueType,
        unique: UniqueMode,
        cardinality: Cardinality,
        is_component: bool,
        no_history: bool,
    ) -> Arc<Attribute> {
        let id = self.next_id;
        self.next_id += 1;

        let attr = Arc::new(Attribute {
            id,
            ident: ident.to_string(),
            value_type,
            is_unique: unique != UniqueMode::None,
            unique,
            cardinality,
            is_component,
            no_history,
        });

        self.by_ident.insert(ident.to_string(), Arc::clone(&attr));
        self.by_id.insert(id, Arc::clone(&attr));

        attr
    }

    /// Looks up an [`Attribute`] by its keyword `ident`.
    pub fn get_by_ident(&self, ident: &str) -> Option<Arc<Attribute>> {
        self.by_ident.get(ident).cloned()
    }

    /// Looks up an [`Attribute`] by its compact [`AttributeId`].
    pub fn get_by_id(&self, id: AttributeId) -> Option<Arc<Attribute>> {
        self.by_id.get(&id).cloned()
    }

    /// Returns the compact [`AttributeId`] for `ident`, if registered.
    pub fn get_id(&self, ident: &str) -> Option<u32> {
        self.by_ident.get(ident).map(|a| a.id)
    }

    /// Returns `true` if `ident` is registered in this schema.
    pub fn contains_ident(&self, ident: &str) -> bool {
        self.by_ident.contains_key(ident)
    }

    /// Returns a sorted list of all [`AttributeId`]s configured with [`Cardinality::Many`].
    pub fn many_attribute_ids(&self) -> Vec<AttributeId> {
        let mut ids: Vec<AttributeId> = self
            .by_id
            .values()
            .filter(|attr| attr.cardinality == Cardinality::Many)
            .map(|attr| attr.id)
            .collect();
        ids.sort_unstable();
        ids
    }

    /// Validates that `value` matches the [`ValueType`] declared for `ident`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if `ident` is not registered or if `value` does not
    /// match the attribute's declared [`ValueType`].
    pub fn validate_value(&self, ident: &str, value: &Value) -> Result<()> {
        let attr = self
            .by_ident
            .get(ident)
            .ok_or_else(|| MesoError::Serialization(format!("Attribute {ident} not found")))?;
        match (&attr.value_type, value) {
            (ValueType::Int64, Value::Int64(_))
            | (ValueType::String, Value::String(_))
            | (ValueType::Boolean, Value::Boolean(_))
            | (ValueType::Float64, Value::Float64(_))
            | (ValueType::Uuid, Value::Uuid(_))
            | (ValueType::Ref, Value::Ref(_))
            | (ValueType::Timestamp, Value::Timestamp(_))
            | (ValueType::Keyword, Value::Keyword(_))
            | (ValueType::Decimal, Value::Decimal { .. })
            | (ValueType::Bytes, Value::Bytes(_)) => Ok(()),
            (expected, found) => Err(MesoError::Serialization(format!(
                "Type mismatch for {ident}: expected {expected:?}, found {found:?}"
            ))),
        }
    }

    /// Ingests an existing [`Attribute`] (such as one recovered from the WAL) and advances the ID allocator if needed.
    pub fn ingest_attribute(&mut self, attr: Attribute) {
        if attr.id >= self.next_id {
            self.next_id = attr.id + 1;
        }
        let arc_attr = Arc::new(attr);
        self.by_ident
            .insert(arc_attr.ident.clone(), Arc::clone(&arc_attr));
        self.by_id.insert(arc_attr.id, arc_attr);
    }
}
