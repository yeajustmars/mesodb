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

    /// Returns the canonical [`UniqueMode`] for this attribute, normalizing legacy `is_unique` flags.
    #[inline]
    pub fn effective_unique(&self) -> UniqueMode {
        if self.unique == UniqueMode::None && self.is_unique {
            UniqueMode::Value
        } else {
            self.unique
        }
    }

    /// Checks whether this attribute's semantic configuration matches the given properties.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] enumerating all mismatched properties if any
    /// semantic schema setting differs.
    pub fn check_compatibility(
        &self,
        value_type: &ValueType,
        unique: UniqueMode,
        cardinality: Cardinality,
        is_component: bool,
        no_history: bool,
    ) -> Result<()> {
        let existing_unique = self.effective_unique();
        if &self.value_type == value_type
            && existing_unique == unique
            && self.cardinality == cardinality
            && self.is_component == is_component
            && self.no_history == no_history
        {
            return Ok(());
        }

        let mut diffs = Vec::new();
        if &self.value_type != value_type {
            diffs.push(format!(
                "value_type (existing: {:?}, requested: {value_type:?})",
                self.value_type
            ));
        }
        if existing_unique != unique {
            diffs.push(format!(
                "unique (existing: {existing_unique:?}, requested: {unique:?})"
            ));
        }
        if self.cardinality != cardinality {
            diffs.push(format!(
                "cardinality (existing: {:?}, requested: {cardinality:?})",
                self.cardinality
            ));
        }
        if self.is_component != is_component {
            diffs.push(format!(
                "is_component (existing: {}, requested: {is_component})",
                self.is_component
            ));
        }
        if self.no_history != no_history {
            diffs.push(format!(
                "no_history (existing: {}, requested: {no_history})",
                self.no_history
            ));
        }

        Err(MesoError::SchemaConflict {
            ident: self.ident.clone(),
            reason: format!("mismatched {}", diffs.join(", ")),
        })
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
#[derive(Debug, Clone)]
pub struct SchemaMap {
    by_ident: AHashMap<String, Arc<Attribute>>,
    by_id: AHashMap<AttributeId, Arc<Attribute>>,
    next_id: AttributeId,
}

impl Default for SchemaMap {
    fn default() -> Self {
        Self::new()
    }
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
        debug_assert_eq!(self.by_ident.len(), self.by_id.len());
        self.by_id.len()
    }

    #[inline]
    /// Returns `true` if no attributes are registered.
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    #[inline]
    /// Returns the next [`AttributeId`] that will be assigned to a newly registered attribute.
    pub fn next_attribute_id(&self) -> AttributeId {
        self.next_id
    }

    /// Checks whether `ident` is already registered and validates property compatibility if present.
    ///
    /// Returns `Ok(Some(existing))` on an exact match, `Ok(None)` if `ident` is not registered,
    /// or `Err(MesoError::SchemaConflict)` if `ident` exists with different schema properties.
    pub fn validate_attribute_full(
        &self,
        ident: &str,
        value_type: &ValueType,
        unique: UniqueMode,
        cardinality: Cardinality,
        is_component: bool,
        no_history: bool,
    ) -> Result<Option<Arc<Attribute>>> {
        let Some(existing) = self.by_ident.get(ident) else {
            return Ok(None);
        };
        existing.check_compatibility(value_type, unique, cardinality, is_component, no_history)?;
        Ok(Some(Arc::clone(existing)))
    }

    /// Fallibly registers a [`Cardinality::One`] attribute with optional [`UniqueMode::Value`] uniqueness.
    ///
    /// Idempotent when called with an identical existing definition; returns [`MesoError::SchemaConflict`]
    /// if `ident` is already registered with incompatible properties.
    pub fn try_add_attribute(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
    ) -> Result<Arc<Attribute>> {
        self.try_add_attribute_with_cardinality(ident, value_type, is_unique, Cardinality::One)
    }

    /// Fallibly registers an attribute with explicit [`Cardinality`] and optional [`UniqueMode::Value`] uniqueness.
    ///
    /// Idempotent when called with an identical existing definition; returns [`MesoError::SchemaConflict`]
    /// if `ident` is already registered with incompatible properties.
    pub fn try_add_attribute_with_cardinality(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
        cardinality: Cardinality,
    ) -> Result<Arc<Attribute>> {
        let unique = if is_unique {
            UniqueMode::Value
        } else {
            UniqueMode::None
        };
        self.try_add_attribute_full(ident, value_type, unique, cardinality, false, false)
    }

    /// Fallibly registers an attribute with full configuration for uniqueness, cardinality, component ownership, and history retention.
    ///
    /// If `ident` already exists with identical properties, returns the existing [`Arc<Attribute>`]
    /// without incrementing the internal [`AttributeId`] counter.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] if `ident` already exists with different properties,
    /// or [`MesoError::Serialization`] if the [`AttributeId`] counter overflows `u32::MAX`.
    pub fn try_add_attribute_full(
        &mut self,
        ident: &str,
        value_type: ValueType,
        unique: UniqueMode,
        cardinality: Cardinality,
        is_component: bool,
        no_history: bool,
    ) -> Result<Arc<Attribute>> {
        if let Some(existing) = self.validate_attribute_full(
            ident,
            &value_type,
            unique,
            cardinality,
            is_component,
            no_history,
        )? {
            return Ok(existing);
        }

        let id = self.next_id;
        let next_id = id
            .checked_add(1)
            .ok_or_else(|| MesoError::Serialization("AttributeId allocator overflow".into()))?;
        self.next_id = next_id;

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
        debug_assert_eq!(self.by_ident.len(), self.by_id.len());

        Ok(attr)
    }

    /// Registers a [`Cardinality::One`] attribute with optional [`UniqueMode::Value`] uniqueness.
    ///
    /// Idempotent when `ident` already exists with identical properties; panics if `ident` is
    /// already registered with conflicting properties.
    pub fn add_attribute(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
    ) -> Arc<Attribute> {
        self.add_attribute_with_cardinality(ident, value_type, is_unique, Cardinality::One)
    }

    /// Registers an attribute with explicit [`Cardinality`] and optional [`UniqueMode::Value`] uniqueness.
    ///
    /// Idempotent when `ident` already exists with identical properties; panics if `ident` is
    /// already registered with conflicting properties.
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
    ///
    /// Idempotent when `ident` already exists with identical properties; panics if `ident` is
    /// already registered with conflicting properties. Use [`SchemaMap::try_add_attribute_full`]
    /// for fallible registration.
    pub fn add_attribute_full(
        &mut self,
        ident: &str,
        value_type: ValueType,
        unique: UniqueMode,
        cardinality: Cardinality,
        is_component: bool,
        no_history: bool,
    ) -> Arc<Attribute> {
        self.try_add_attribute_full(
            ident,
            value_type,
            unique,
            cardinality,
            is_component,
            no_history,
        )
        .unwrap_or_else(|err| panic!("{err}"))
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

    /// Ingests an existing [`Attribute`], preserves the `by_ident`/`by_id` bijection (including
    /// when replaying legacy duplicate WAL entries), advances `next_id`, and returns the stored [`Arc<Attribute>`].
    pub(crate) fn ingest_attribute_arc(&mut self, mut attr: Attribute) -> Arc<Attribute> {
        if attr.id >= self.next_id {
            self.next_id = attr.id.saturating_add(1);
        }

        let effective_unique = attr.effective_unique();
        attr.unique = effective_unique;
        attr.is_unique = effective_unique != UniqueMode::None;

        if let Some(prev_by_ident) = self.by_ident.remove(&attr.ident) {
            self.by_id.remove(&prev_by_ident.id);
        }
        if let Some(prev_by_id) = self.by_id.remove(&attr.id) {
            self.by_ident.remove(&prev_by_id.ident);
        }

        let arc_attr = Arc::new(attr);
        self.by_ident
            .insert(arc_attr.ident.clone(), Arc::clone(&arc_attr));
        self.by_id.insert(arc_attr.id, Arc::clone(&arc_attr));
        debug_assert_eq!(self.by_ident.len(), self.by_id.len());

        arc_attr
    }

    /// Ingests an existing [`Attribute`] (such as one recovered from the WAL) and advances the ID allocator if needed.
    pub fn ingest_attribute(&mut self, attr: Attribute) {
        let _ = self.ingest_attribute_arc(attr);
    }
}
