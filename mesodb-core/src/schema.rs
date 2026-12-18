use ahash::AHashMap;
use rkyv::{Archive, Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

use crate::{
    error::MesoError,
    types::{AttributeId, Result, Value},
};

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum ValueType {
    Boolean,
    Int64,
    Float64,
    String,
    Ref,
    Timestamp,
    Uuid,
    Keyword,
    Decimal,
    Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, Serialize, Deserialize)]
pub enum Cardinality {
    #[default]
    One,
    Many,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, Serialize, Deserialize)]
pub enum UniqueMode {
    #[default]
    None,
    Value,    // :db.unique/value (error on conflict)
    Identity, // :db.unique/identity (upsert in Phase 5)
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub struct Attribute {
    pub id: AttributeId,
    pub ident: String,
    pub value_type: ValueType,
    pub is_unique: bool,
    pub unique: UniqueMode,
    pub cardinality: Cardinality,
    pub is_component: bool,
    pub no_history: bool,
}

impl Attribute {
    pub fn is_unique(&self) -> bool {
        self.is_unique || self.unique != UniqueMode::None
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum SchemaMutation {
    AddAttribute {
        tx_id: u64,
        timestamp: i64,
        attribute: Attribute,
    },
}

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
    pub fn new() -> Self {
        Self::default()
    }

    pub fn append_version(&mut self, tx_id: u64, timestamp: i64, new_schema: SchemaMap) {
        self.versions.insert(tx_id, Arc::new(new_schema));
        self.time_index.insert(timestamp, tx_id);
        self.latest_tx = tx_id;
    }

    /// Converts a wall-clock microsecond timestamp into the active TxId
    pub fn tx_for_timestamp(&self, timestamp: i64) -> u64 {
        self.time_index
            .range(..=timestamp)
            .next_back()
            .map(|(_, &tx)| tx)
            .unwrap_or(0)
    }

    pub fn get_schema_at(&self, tx_id: u64) -> Arc<SchemaMap> {
        let (_, schema) = self.versions.range(..=tx_id).next_back().unwrap();
        Arc::clone(schema)
    }

    pub fn get_versions_in_range(&self, start_tx: u64, end_tx: u64) -> Vec<(u64, Arc<SchemaMap>)> {
        let mut active_versions = Vec::new();
        let (&base_tx, base_schema) = self.versions.range(..=start_tx).next_back().unwrap();
        active_versions.push((base_tx, Arc::clone(base_schema)));

        for (&tx, schema) in self.versions.range((start_tx + 1)..=end_tx) {
            active_versions.push((tx, Arc::clone(schema)));
        }
        active_versions
    }

    pub fn latest_tx(&self) -> u64 {
        self.latest_tx
    }
}

#[derive(Debug, Default, Clone)]
pub struct SchemaMap {
    by_ident: AHashMap<String, Arc<Attribute>>,
    by_id: AHashMap<AttributeId, Arc<Attribute>>,
    next_id: AttributeId,
}

impl SchemaMap {
    pub fn new() -> Self {
        Self {
            by_ident: AHashMap::new(),
            by_id: AHashMap::new(),
            next_id: 100, // Reserve 1-99 for internal system attributes
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }

    pub fn add_attribute(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
    ) -> Arc<Attribute> {
        self.add_attribute_with_cardinality(ident, value_type, is_unique, Cardinality::One)
    }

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

        self.by_ident.insert(ident.to_string(), attr.clone());
        self.by_id.insert(id, attr.clone());

        attr
    }

    pub fn get_by_ident(&self, ident: &str) -> Option<Arc<Attribute>> {
        self.by_ident.get(ident).cloned()
    }

    pub fn get_by_id(&self, id: AttributeId) -> Option<Arc<Attribute>> {
        self.by_id.get(&id).cloned()
    }

    pub fn get_id(&self, ident: &str) -> Option<u32> {
        self.by_ident.get(ident).map(|a| a.id)
    }

    pub fn contains_ident(&self, ident: &str) -> bool {
        self.by_ident.contains_key(ident)
    }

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

    pub fn validate_value(&self, ident: &str, value: &Value) -> Result<()> {
        let attr = self
            .by_ident
            .get(ident)
            .ok_or_else(|| MesoError::Serialization(format!("Attribute {} not found", ident)))?;

        match (&attr.value_type, value) {
            (ValueType::Int64, Value::Int64(_)) => Ok(()),
            (ValueType::String, Value::String(_)) => Ok(()),
            (ValueType::Boolean, Value::Boolean(_)) => Ok(()),
            (ValueType::Float64, Value::Float64(_)) => Ok(()),
            (ValueType::Uuid, Value::Uuid(_)) => Ok(()),
            (ValueType::Ref, Value::Ref(_)) => Ok(()),
            (ValueType::Timestamp, Value::Timestamp(_)) => Ok(()),
            (ValueType::Keyword, Value::Keyword(_)) => Ok(()),
            (ValueType::Decimal, Value::Decimal { .. }) => Ok(()),
            (ValueType::Bytes, Value::Bytes(_)) => Ok(()),
            (expected, found) => Err(MesoError::Serialization(format!(
                "Type mismatch for {}: expected {:?}, found {:?}",
                ident, expected, found
            ))),
        }
    }

    /// Safely ingests an attribute recovered from the WAL
    pub fn ingest_attribute(&mut self, attr: Attribute) {
        if attr.id >= self.next_id {
            self.next_id = attr.id + 1;
        }
        let arc_attr = Arc::new(attr);
        self.by_ident
            .insert(arc_attr.ident.clone(), arc_attr.clone());
        self.by_id.insert(arc_attr.id, arc_attr);
    }
}
