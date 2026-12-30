// mesodb-core/src/transactor.rs

//! Single-writer [`crate::transactor::Transactor`], transaction operation types, and atomic two-pass transaction planner.

use std::{
    collections::{HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use ahash::{AHashMap, AHashSet};
use arrow::record_batch::RecordBatch;
use tokio::sync::oneshot;

use crate::{
    bitmap::hash_value,
    btree::{AvetSnapshot, EavtSnapshot, VaetSnapshot},
    config::{Config, WalSyncMode},
    datom::Datom,
    db::AttributeSpec,
    error::MesoError,
    index::IndexManager,
    memtable::MemTable,
    overlay::NowVtTracker,
    schema::{
        Attribute, Cardinality, SchemaMap, SchemaMutation, SchemaTimeline, UniqueMode, ValueType,
    },
    storage::{DatomRow, read_parquet_with_sidecar},
    types::{AttributeId, EntityId, Result, Value},
    wal::{Wal, WalEntry},
};

#[cfg(test)]
#[path = "tests/transactor_tests.rs"]
mod tests;

/// Lowest entity ID automatically allocated for unbound `TempId` references.
pub const MIN_AUTO_ENTITY_ID: u64 = 1_000_000;

/// Reference to an entity in a [`TxOp`], resolved during transaction planning.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EntityRef {
    /// Concrete [`EntityId`] (`0` resolves to the current reified transaction entity ID).
    Id(EntityId), // Concrete u64 entity ID (0 = current reified tx entity)
    /// Symbolic temporary ID (e.g., `"alice"` or `"-1"`) allocated or upserted during planning.
    TempId(String), // String tempid ("alice") or negative int ("-1")
    /// Unique attribute lookup ref (`[:attr value]`) resolved against live database state.
    LookupRef(String, Box<Value>), // [:user/email "alice@example.com"]
}

impl From<EntityId> for EntityRef {
    fn from(id: EntityId) -> Self {
        EntityRef::Id(id)
    }
}

/// Value operand in [`TxOp::Add`] or [`TxOp::Retract`], supporting either literals or entity references.
#[derive(Debug, Clone, PartialEq)]
pub enum TxValue {
    /// Concrete typed [`Value`].
    Literal(Value),
    /// [`EntityRef`] (including `TempId` or `LookupRef`) resolved to a [`Value::Ref`] for reference attributes.
    Ref(EntityRef), // Allows TempIds or LookupRefs in Value position for ValueType::Ref attributes
}

impl From<Value> for TxValue {
    fn from(v: Value) -> Self {
        TxValue::Literal(v)
    }
}

impl From<EntityRef> for TxValue {
    fn from(r: EntityRef) -> Self {
        TxValue::Ref(r)
    }
}

/// Expressive atomic transaction operation supported by [`crate::MesoDb::transact_ops`] and [`Transactor::transact_ops`].
#[derive(Debug, Clone, PartialEq)]
pub enum TxOp {
    /// Asserts `(e, ident, v)` at `valid_time` (or transaction time if `None`).
    Add {
        /// Target entity reference.
        e: EntityRef,
        /// Attribute keyword identifier.
        ident: String,
        /// Value or entity reference to assert.
        v: TxValue,
        /// Optional valid-time timestamp in Unix microseconds; defaults to transaction time.
        valid_time: Option<i64>,
    },
    /// Retracts `(e, ident, v)` at `valid_time` (or transaction time if `None`).
    Retract {
        /// Target entity reference.
        e: EntityRef,
        /// Attribute keyword identifier.
        ident: String,
        /// Value or entity reference to retract.
        v: TxValue,
        /// Optional valid-time timestamp in Unix microseconds; defaults to transaction time.
        valid_time: Option<i64>,
    },
    /// Compare-and-swap: asserts `new_v` only if the current value at `valid_time` equals `old_v` (`None` requires absence).
    Cas {
        /// Target entity reference.
        e: EntityRef,
        /// Attribute keyword identifier.
        ident: String,
        /// Expected existing value, or `None` to require that the attribute is currently unset.
        old_v: Option<Value>,
        /// Replacement value to assert if the check succeeds.
        new_v: Value,
        /// Optional valid-time timestamp in Unix microseconds; defaults to transaction time.
        valid_time: Option<i64>,
    },
    /// Retracts all forward attributes, incoming `Ref` edges, and recursive `is_component` child entities of `e`.
    RetractEntity {
        /// Root entity reference to retract.
        e: EntityRef,
        /// Optional valid-time timestamp in Unix microseconds; defaults to transaction time.
        valid_time: Option<i64>,
    },
    /// Retracts all values of `(e, ident)` over the half-open valid-time interval `[valid_from, valid_to)`.
    RetractRange {
        /// Target entity reference.
        e: EntityRef,
        /// Attribute keyword identifier.
        ident: String,
        /// Inclusive start of the valid-time retraction window (Unix microseconds).
        valid_from: i64,
        /// Exclusive end of the valid-time retraction window (Unix microseconds).
        valid_to: i64,
    },
}

/// Concrete low-level transaction fact targeting a numeric [`EntityId`].
#[derive(Debug, Clone, PartialEq)]
pub struct Fact {
    /// Target entity ID (`0` resolves to the current reified transaction entity ID).
    pub e: EntityId,
    /// Attribute keyword identifier.
    pub ident: String,
    /// Value to assert or retract.
    pub v: Value,
    /// Operation flag (`true` = assert, `false` = retract).
    pub op: bool,
    /// Optional expected current value for compare-and-swap validation.
    pub cas_old_v: Option<Value>,
    /// Optional valid-time timestamp in Unix microseconds; defaults to transaction time.
    pub valid_time: Option<i64>,
}

impl From<Fact> for TxOp {
    fn from(f: Fact) -> Self {
        if let Some(old_v) = f.cas_old_v {
            TxOp::Cas {
                e: EntityRef::Id(f.e),
                ident: f.ident,
                old_v: Some(old_v),
                new_v: f.v,
                valid_time: f.valid_time,
            }
        } else if f.op {
            TxOp::Add {
                e: EntityRef::Id(f.e),
                ident: f.ident,
                v: TxValue::Literal(f.v),
                valid_time: f.valid_time,
            }
        } else {
            TxOp::Retract {
                e: EntityRef::Id(f.e),
                ident: f.ident,
                v: TxValue::Literal(f.v),
                valid_time: f.valid_time,
            }
        }
    }
}

/// Summary returned after committing a transaction or evaluating a speculative fork.
#[derive(Debug, Clone)]
pub struct TxReport {
    /// Assigned monotonically increasing transaction ID.
    pub tx_id: u64,
    /// Commit timestamp in Unix microseconds.
    pub timestamp: i64,
    /// Number of concrete datoms materialized and written.
    pub datoms_written: usize,
    /// Arrow `RecordBatch` containing the committed datoms.
    pub batch: RecordBatch,
    /// Mapping from symbolic `TempId` strings to their allocated or upserted concrete [`EntityId`]s.
    pub tempids: AHashMap<String, EntityId>,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedOne {
    pub value: Option<Value>,
    pub valid_time: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ResolvedMany {
    pub present: bool,
    pub valid_time: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct TxPlanContext {
    pub allow_jit_schema: bool,
    pub tx_id: u64,
    pub now: i64,
    pub start_next_entity_id: u64,
}

/// Read-only state interface shared between `Transactor::execute_ops` and zero-IO `MesoDb::with()`.
pub(crate) trait TxStateReader {
    fn resolve_current_value_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        valid_time: i64,
    ) -> Result<ResolvedOne>;

    fn resolve_has_many_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<ResolvedMany>;

    fn resolve_unique_owner(
        &self,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<Option<EntityId>>;

    fn get_future_unique_conflict(
        &self,
        a: AttributeId,
        v: &Value,
        requester: EntityId,
        valid_time: i64,
    ) -> Option<EntityId>;

    fn current_forward_attrs(
        &self,
        e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(AttributeId, Value)>>;

    fn current_incoming_refs(
        &self,
        target_e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(EntityId, AttributeId)>>;

    fn assertions_in_open_range(
        &self,
        e: EntityId,
        a: AttributeId,
        start_vt: i64,
        end_vt: i64,
    ) -> Result<Vec<(i64, Value)>>;
}

pub(crate) struct PlannedTx {
    pub datoms: Vec<Datom>,
    pub tempids: AHashMap<String, EntityId>,
    pub new_jit_attrs: Vec<Arc<Attribute>>,
    pub next_entity_id: u64,
}

/// Layered overlay tracking in-flight writes within a single transaction so multi-op
/// batches observe earlier ops in the same transaction without mutating `Transactor`
/// until WAL commit, while respecting bitemporal valid-time precedence against `base`.
struct BatchOverlay<'a, R: TxStateReader> {
    base: &'a R,
    indices: IndexManager,
    touched_one: AHashMap<(EntityId, AttributeId), i64>,
    touched_many: AHashMap<(EntityId, AttributeId, Value), i64>,
    touched_unique: AHashMap<(AttributeId, Value), i64>,
}

impl<'a, R: TxStateReader> BatchOverlay<'a, R> {
    fn new(base: &'a R) -> Self {
        Self {
            base,
            indices: IndexManager::new(),
            touched_one: AHashMap::new(),
            touched_many: AHashMap::new(),
            touched_unique: AHashMap::new(),
        }
    }

    fn record_datom(&mut self, datom: &Datom, attr: &Attribute) {
        let is_unique = attr.is_unique();
        let is_many = attr.cardinality == Cardinality::Many;

        if is_many {
            self.touched_many
                .entry((datom.e, datom.a, datom.v.clone()))
                .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                .or_insert(datom.valid_from);
            if is_unique {
                self.touched_unique
                    .entry((datom.a, datom.v.clone()))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                    .or_insert(datom.valid_from);
            }
            if datom.op {
                self.indices.insert_many_with_unique(
                    datom.e,
                    datom.a,
                    datom.v.clone(),
                    is_unique,
                    datom.valid_from,
                );
            } else {
                self.indices.remove_many_with_unique(
                    datom.e,
                    datom.a,
                    datom.v.clone(),
                    is_unique,
                    datom.valid_from,
                );
            }
        } else {
            self.touched_one
                .entry((datom.e, datom.a))
                .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                .or_insert(datom.valid_from);
            if is_unique {
                self.touched_unique
                    .entry((datom.a, datom.v.clone()))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                    .or_insert(datom.valid_from);
            }
            if datom.op {
                self.indices.insert(
                    datom.e,
                    datom.a,
                    datom.v.clone(),
                    is_unique,
                    datom.valid_from,
                );
            } else {
                self.indices
                    .remove(datom.e, datom.a, &datom.v, is_unique, datom.valid_from);
            }
        }
    }

    fn resolve_current_value_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        valid_time: i64,
    ) -> Result<ResolvedOne> {
        let base_res = self.base.resolve_current_value_with_vt(e, a, valid_time)?;

        if let Some(&min_vt) = self.touched_one.get(&(e, a))
            && min_vt <= valid_time
            && let Some((batch_vt, batch_opt_v)) = self
                .indices
                .eavt
                .get(&(e, a))
                .and_then(|tl| tl.iter().rev().find(|(t, _)| *t <= valid_time))
        {
            let base_supersedes = base_res
                .valid_time
                .is_some_and(|base_vt| base_vt > *batch_vt && base_vt <= valid_time);
            if !base_supersedes {
                return Ok(ResolvedOne {
                    value: batch_opt_v.clone(),
                    valid_time: Some(*batch_vt),
                });
            }
        }

        Ok(base_res)
    }

    fn resolve_current_value(
        &self,
        e: EntityId,
        a: AttributeId,
        valid_time: i64,
    ) -> Result<Option<Value>> {
        Ok(self.resolve_current_value_with_vt(e, a, valid_time)?.value)
    }

    fn resolve_has_many_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<ResolvedMany> {
        let base_res = self.base.resolve_has_many_with_vt(e, a, v, valid_time)?;

        if let Some(&min_vt) = self.touched_many.get(&(e, a, v.clone()))
            && min_vt <= valid_time
            && let Some((batch_vt, batch_opt_present)) = self
                .indices
                .eavt_many
                .get(&(e, a, v.clone()))
                .and_then(|tl| tl.iter().rev().find(|(t, _)| *t <= valid_time))
        {
            let base_supersedes = base_res
                .valid_time
                .is_some_and(|base_vt| base_vt > *batch_vt && base_vt <= valid_time);
            if !base_supersedes {
                return Ok(ResolvedMany {
                    present: batch_opt_present.is_some(),
                    valid_time: Some(*batch_vt),
                });
            }
        }

        Ok(base_res)
    }

    fn resolve_has_many(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<bool> {
        Ok(self.resolve_has_many_with_vt(e, a, v, valid_time)?.present)
    }

    fn resolve_unique_owner(
        &self,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
        is_many: bool,
    ) -> Result<Option<EntityId>> {
        if let Some(&min_vt) = self.touched_unique.get(&(a, v.clone()))
            && min_vt <= valid_time
            && let Some(owner) = self.indices.get_owner_of_unique_at(a, v, valid_time)
        {
            let still_held = if is_many {
                self.resolve_has_many(owner, a, v, valid_time)?
            } else {
                self.resolve_current_value(owner, a, valid_time)?.as_ref() == Some(v)
            };
            if still_held {
                return Ok(Some(owner));
            }
        }

        if let Some(base_owner) = self.base.resolve_unique_owner(a, v, valid_time)? {
            let still_held = if is_many {
                self.resolve_has_many(base_owner, a, v, valid_time)?
            } else {
                self.resolve_current_value(base_owner, a, valid_time)?
                    .as_ref()
                    == Some(v)
            };
            if still_held {
                return Ok(Some(base_owner));
            }
        }

        Ok(None)
    }

    fn get_future_unique_conflict(
        &self,
        a: AttributeId,
        v: &Value,
        requester: EntityId,
        valid_time: i64,
    ) -> Option<EntityId> {
        if let Some(conflict) = self
            .indices
            .get_future_unique_conflict(a, v, requester, valid_time)
        {
            return Some(conflict);
        }
        self.base
            .get_future_unique_conflict(a, v, requester, valid_time)
    }

    fn current_forward_attrs(
        &self,
        e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(AttributeId, Value)>> {
        let mut one_attrs: AHashSet<AttributeId> = AHashSet::new();
        let mut many_candidates: AHashSet<(AttributeId, Value)> = AHashSet::new();

        for (a, v) in self.base.current_forward_attrs(e, valid_time, schema)? {
            let is_many = schema
                .get_by_id(a)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);
            if is_many {
                many_candidates.insert((a, v));
            } else {
                one_attrs.insert(a);
            }
        }

        for (a, opt_v) in self.indices.entity_attr_candidates(e) {
            match opt_v {
                None => {
                    one_attrs.insert(a);
                }
                Some(v) => {
                    many_candidates.insert((a, v));
                }
            }
        }

        let mut live = Vec::new();
        for a in one_attrs {
            if let Some(v) = self.resolve_current_value(e, a, valid_time)? {
                live.push((a, v));
            }
        }
        for (a, v) in many_candidates {
            if self.resolve_has_many(e, a, &v, valid_time)? {
                live.push((a, v));
            }
        }
        Ok(live)
    }

    fn current_incoming_refs(
        &self,
        target_e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(EntityId, AttributeId)>> {
        let mut candidates: AHashSet<(EntityId, AttributeId)> = self
            .base
            .current_incoming_refs(target_e, valid_time, schema)?
            .into_iter()
            .collect();
        for pair in self.indices.incoming_ref_candidates(target_e) {
            candidates.insert(pair);
        }

        let target_val = Value::Ref(target_e);
        let mut live = Vec::new();
        for (src_e, a) in candidates {
            let is_many = schema
                .get_by_id(a)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);
            let is_live = if is_many {
                self.resolve_has_many(src_e, a, &target_val, valid_time)?
            } else {
                self.resolve_current_value(src_e, a, valid_time)?.as_ref() == Some(&target_val)
            };
            if is_live {
                live.push((src_e, a));
            }
        }
        Ok(live)
    }

    fn assertions_in_open_range(
        &self,
        e: EntityId,
        a: AttributeId,
        start_vt: i64,
        end_vt: i64,
    ) -> Result<Vec<(i64, Value)>> {
        let mut events = self.base.assertions_in_open_range(e, a, start_vt, end_vt)?;
        events.extend(
            self.indices
                .assertions_in_open_range(e, a, start_vt, end_vt),
        );
        events.sort_unstable_by(|lhs, rhs| (lhs.0, &lhs.1).cmp(&(rhs.0, &rhs.1)));
        events.dedup();
        Ok(events)
    }
}

fn infer_value_type(v: &Value) -> ValueType {
    match v {
        Value::Boolean(_) => ValueType::Boolean,
        Value::Int64(_) => ValueType::Int64,
        Value::Float64(_) => ValueType::Float64,
        Value::String(_) => ValueType::String,
        Value::Ref(_) => ValueType::Ref,
        Value::Timestamp(_) => ValueType::Timestamp,
        Value::Uuid(_) => ValueType::Uuid,
        Value::Keyword(_) => ValueType::Keyword,
        Value::Decimal { .. } => ValueType::Decimal,
        Value::Bytes(_) | Value::List(_) => ValueType::Bytes,
    }
}

fn coerce_literal_for_attr(
    val: Value,
    attr: &Attribute,
    tx_id: u64,
    tempid_map: &AHashMap<String, EntityId>,
) -> Result<Value> {
    if attr.value_type != ValueType::Ref {
        return Ok(val);
    }
    match val {
        Value::Ref(id) => Ok(Value::Ref(if id == 0 { tx_id } else { id })),
        Value::Int64(i) if i >= 0 => {
            let id = i.cast_unsigned();
            Ok(Value::Ref(if id == 0 { tx_id } else { id }))
        }
        Value::Int64(neg) => {
            let key = neg.to_string();
            let resolved =
                tempid_map
                    .get(&key)
                    .copied()
                    .ok_or_else(|| MesoError::TypeMismatch {
                        expected: ValueType::Ref,
                        found: Value::Int64(neg),
                    })?;
            Ok(Value::Ref(resolved))
        }
        Value::String(s) => {
            let resolved = tempid_map
                .get(&s)
                .copied()
                .ok_or_else(|| MesoError::TypeMismatch {
                    expected: ValueType::Ref,
                    found: Value::String(s),
                })?;
            Ok(Value::Ref(resolved))
        }
        other => Ok(other),
    }
}

fn resolve_lookup_ref_against_reader<R: TxStateReader>(
    reader: &R,
    schema: &SchemaMap,
    attr_ident: &str,
    val: &Value,
    valid_time: i64,
    tx_id: u64,
    cache: &mut AHashMap<(String, Value, i64), EntityId>,
) -> Result<EntityId> {
    let cache_key = (attr_ident.to_string(), val.clone(), valid_time);
    if let Some(&cached) = cache.get(&cache_key) {
        return Ok(cached);
    }

    let attr = schema.get_by_ident(attr_ident).ok_or_else(|| {
        MesoError::InvalidQuery(format!(
            "Lookup ref requires unique attribute: '{attr_ident}' is undefined"
        ))
    })?;
    if !attr.is_unique() {
        return Err(MesoError::InvalidQuery(format!(
            "Lookup ref requires unique attribute: '{attr_ident}'"
        )));
    }

    let coerced = if attr.value_type == ValueType::Ref {
        match val {
            Value::Int64(i) if *i >= 0 => {
                let id = (*i).cast_unsigned();
                Value::Ref(if id == 0 { tx_id } else { id })
            }
            Value::Ref(0) => Value::Ref(tx_id),
            other => other.clone(),
        }
    } else {
        val.clone()
    };

    schema.validate_value(attr_ident, &coerced)?;

    let owner = reader
        .resolve_unique_owner(attr.id, &coerced, valid_time)?
        .ok_or_else(|| {
            MesoError::InvalidQuery(format!("Lookup ref not found: [{attr_ident} {coerced}]"))
        })?;

    cache.insert(cache_key, owner);
    Ok(owner)
}

fn resolve_entity_ref_concrete(
    eref: &EntityRef,
    valid_time: i64,
    tx_id: u64,
    tempid_map: &AHashMap<String, EntityId>,
    lookup_cache: &AHashMap<(String, Value, i64), EntityId>,
) -> Result<EntityId> {
    match eref {
        EntityRef::Id(0) => Ok(tx_id),
        EntityRef::Id(id) => Ok(*id),
        EntityRef::TempId(tid) => tempid_map
            .get(tid)
            .copied()
            .ok_or_else(|| MesoError::InvalidQuery(format!("Unresolved tempid: '{tid}'"))),
        EntityRef::LookupRef(attr, val) => lookup_cache
            .get(&(attr.clone(), (**val).clone(), valid_time))
            .copied()
            .ok_or_else(|| {
                MesoError::InvalidQuery(format!("Lookup ref not found: [{attr} {val}]"))
            }),
    }
}

/// Pure, two-pass atomic transaction planner shared by `Transactor::execute_ops` and
/// zero-IO speculative `MesoDb::with()` / `SpeculativeDb::with()`.
pub(crate) fn plan_ops<R: TxStateReader>(
    reader: &R,
    base_schema: &SchemaMap,
    ctx: TxPlanContext,
    ops: Vec<TxOp>,
) -> Result<PlannedTx> {
    if ops.is_empty() {
        return Ok(PlannedTx {
            datoms: Vec::new(),
            tempids: AHashMap::new(),
            new_jit_attrs: Vec::new(),
            next_entity_id: ctx.start_next_entity_id,
        });
    }

    let mut working_schema = base_schema.clone();
    let mut new_jit_attrs: Vec<Arc<Attribute>> = Vec::new();
    let mut lookup_cache: AHashMap<(String, Value, i64), EntityId> = AHashMap::new();
    let mut tempid_map: AHashMap<String, EntityId> = AHashMap::new();
    let mut local_next_entity_id = ctx.start_next_entity_id.max(MIN_AUTO_ENTITY_ID);

    // =========================================================================
    // PASS 1A: Resolve all Lookup Refs across `e` and `TxValue::Ref` positions
    // =========================================================================
    for op in &ops {
        let op_vt = match op {
            TxOp::Add { valid_time, .. }
            | TxOp::Retract { valid_time, .. }
            | TxOp::Cas { valid_time, .. }
            | TxOp::RetractEntity { valid_time, .. } => valid_time.unwrap_or(ctx.now),
            TxOp::RetractRange { valid_from, .. } => *valid_from,
        };

        let e_ref = match op {
            TxOp::Add { e, .. }
            | TxOp::Retract { e, .. }
            | TxOp::Cas { e, .. }
            | TxOp::RetractEntity { e, .. }
            | TxOp::RetractRange { e, .. } => e,
        };
        if let EntityRef::LookupRef(attr, val) = e_ref {
            resolve_lookup_ref_against_reader(
                reader,
                &working_schema,
                attr,
                val,
                op_vt,
                ctx.tx_id,
                &mut lookup_cache,
            )?;
        }

        if let TxOp::Add {
            v: TxValue::Ref(EntityRef::LookupRef(attr, val)),
            ..
        }
        | TxOp::Retract {
            v: TxValue::Ref(EntityRef::LookupRef(attr, val)),
            ..
        } = op
        {
            resolve_lookup_ref_against_reader(
                reader,
                &working_schema,
                attr,
                val,
                op_vt,
                ctx.tx_id,
                &mut lookup_cache,
            )?;
        }
    }

    // =========================================================================
    // PASS 1B: `:db.unique/identity` Upsert Discovery for TempIDs
    // =========================================================================
    for op in &ops {
        if let TxOp::Add {
            e: EntityRef::TempId(tid),
            ident,
            v,
            valid_time,
        } = op
            && let Some(attr) = working_schema.get_by_ident(ident)
            && attr.unique == UniqueMode::Identity
        {
            let op_vt = valid_time.unwrap_or(ctx.now);
            let candidate_val = match v {
                TxValue::Literal(val) => {
                    if attr.value_type == ValueType::Ref {
                        match val {
                            Value::Int64(i) if *i >= 0 => {
                                let id = (*i).cast_unsigned();
                                Some(Value::Ref(if id == 0 { ctx.tx_id } else { id }))
                            }
                            Value::Int64(neg) => tempid_map
                                .get(&neg.to_string())
                                .map(|&owner| Value::Ref(owner)),
                            Value::String(s) => tempid_map.get(s).map(|&owner| Value::Ref(owner)),
                            Value::Ref(0) => Some(Value::Ref(ctx.tx_id)),
                            Value::Ref(id) => Some(Value::Ref(*id)),
                            _ => None,
                        }
                    } else {
                        Some(val.clone())
                    }
                }
                TxValue::Ref(EntityRef::Id(id)) => {
                    Some(Value::Ref(if *id == 0 { ctx.tx_id } else { *id }))
                }
                TxValue::Ref(EntityRef::LookupRef(la, lv)) => lookup_cache
                    .get(&(la.clone(), (**lv).clone(), op_vt))
                    .map(|&owner| Value::Ref(owner)),
                TxValue::Ref(EntityRef::TempId(v_tid)) => {
                    tempid_map.get(v_tid).map(|&owner| Value::Ref(owner))
                }
            };

            if let Some(val) = candidate_val {
                working_schema.validate_value(ident, &val)?;
                if let Some(owner) = reader.resolve_unique_owner(attr.id, &val, op_vt)? {
                    if let Some(&existing_owner) = tempid_map.get(tid) {
                        if existing_owner != owner {
                            return Err(MesoError::UniqueConstraintViolation {
                                attr: ident.clone(),
                                value: val.to_string(),
                                owner,
                            });
                        }
                    } else {
                        tempid_map.insert(tid.clone(), owner);
                    }
                }
            }
        }
    }

    // =========================================================================
    // PASS 1C: Allocate Concrete Entity IDs for All Unbound TempIDs
    // =========================================================================
    let mut allocate_if_tempid = |eref: &EntityRef| -> Result<()> {
        match eref {
            EntityRef::TempId(tid) => {
                let mut overflow = false;
                tempid_map.entry(tid.clone()).or_insert_with(|| {
                    let allocated = local_next_entity_id;
                    match local_next_entity_id.checked_add(1) {
                        Some(next) => local_next_entity_id = next,
                        None => overflow = true,
                    }
                    allocated
                });
                if overflow {
                    return Err(MesoError::Serialization(
                        "EntityId allocator overflow".into(),
                    ));
                }
            }
            EntityRef::Id(id) if *id != 0 && *id < u64::MAX && *id >= local_next_entity_id => {
                local_next_entity_id = id.saturating_add(1);
            }
            _ => {}
        }
        Ok(())
    };

    for op in &ops {
        let e_ref = match op {
            TxOp::Add { e, .. }
            | TxOp::Retract { e, .. }
            | TxOp::Cas { e, .. }
            | TxOp::RetractEntity { e, .. }
            | TxOp::RetractRange { e, .. } => e,
        };
        allocate_if_tempid(e_ref)?;

        match op {
            TxOp::Add { ident, v, .. } | TxOp::Retract { ident, v, .. } => match v {
                TxValue::Ref(v_ref) => allocate_if_tempid(v_ref)?,
                TxValue::Literal(val) => {
                    let is_ref_attr = working_schema
                        .get_by_ident(ident)
                        .is_some_and(|a| a.value_type == ValueType::Ref);
                    if is_ref_attr {
                        match val {
                            Value::String(s) => {
                                allocate_if_tempid(&EntityRef::TempId(s.clone()))?;
                            }
                            Value::Int64(neg) if *neg < 0 => {
                                allocate_if_tempid(&EntityRef::TempId(neg.to_string()))?;
                            }
                            Value::Int64(pos) if *pos > 0 => {
                                allocate_if_tempid(&EntityRef::Id((*pos).cast_unsigned()))?;
                            }
                            Value::Ref(id) => allocate_if_tempid(&EntityRef::Id(*id))?,
                            _ => {}
                        }
                    }
                }
            },
            TxOp::Cas { ident, new_v, .. } => {
                let is_ref_attr = working_schema
                    .get_by_ident(ident)
                    .is_some_and(|a| a.value_type == ValueType::Ref);
                if is_ref_attr {
                    match new_v {
                        Value::String(s) => {
                            allocate_if_tempid(&EntityRef::TempId(s.clone()))?;
                        }
                        Value::Int64(neg) if *neg < 0 => {
                            allocate_if_tempid(&EntityRef::TempId(neg.to_string()))?;
                        }
                        Value::Int64(pos) if *pos > 0 => {
                            allocate_if_tempid(&EntityRef::Id((*pos).cast_unsigned()))?;
                        }
                        Value::Ref(id) => allocate_if_tempid(&EntityRef::Id(*id))?,
                        _ => {}
                    }
                }
            }
            TxOp::RetractEntity { .. } | TxOp::RetractRange { .. } => {}
        }
    }

    // =========================================================================
    // PASS 2: Materialize Concrete Datoms, Validate CAS/Uniqueness, Expand Cascades
    // =========================================================================
    let mut overlay = BatchOverlay::new(reader);
    let mut pending_datoms: Vec<Datom> = Vec::with_capacity(ops.len() * 2);

    let ensure_attr = |working_schema: &mut SchemaMap,
                       new_jit_attrs: &mut Vec<Arc<Attribute>>,
                       ident: &str,
                       inferred_type: Option<ValueType>|
     -> Result<Arc<Attribute>> {
        if let Some(attr) = working_schema.get_by_ident(ident) {
            return Ok(attr);
        }
        if ctx.allow_jit_schema
            && let Some(vt) = inferred_type
        {
            let attr = working_schema.add_attribute(ident, vt, false);
            new_jit_attrs.push(Arc::clone(&attr));
            return Ok(attr);
        }
        Err(MesoError::Serialization(format!(
            "Unknown attribute: {ident}"
        )))
    };

    let emit_assert = |overlay: &mut BatchOverlay<'_, R>,
                       pending_datoms: &mut Vec<Datom>,
                       e_id: EntityId,
                       attr: &Attribute,
                       val: Value,
                       vt: i64|
     -> Result<()> {
        let is_unique = attr.is_unique();
        let is_many = attr.cardinality == Cardinality::Many;

        if is_unique {
            if let Some(owner) = overlay.resolve_unique_owner(attr.id, &val, vt, is_many)?
                && owner != e_id
            {
                return Err(MesoError::UniqueConstraintViolation {
                    attr: attr.ident.clone(),
                    value: val.to_string(),
                    owner,
                });
            }
            if let Some(future_owner) = overlay.get_future_unique_conflict(attr.id, &val, e_id, vt)
            {
                return Err(MesoError::UniqueConstraintViolation {
                    attr: attr.ident.clone(),
                    value: val.to_string(),
                    owner: future_owner,
                });
            }
        }

        if is_many {
            if overlay.resolve_has_many(e_id, attr.id, &val, vt)? {
                return Ok(());
            }
        } else if let Some(existing_v) = overlay.resolve_current_value(e_id, attr.id, vt)? {
            if existing_v == val {
                return Ok(());
            }
            let retract = Datom::retract(e_id, attr.id, existing_v, ctx.tx_id, ctx.now, vt);
            overlay.record_datom(&retract, attr);
            pending_datoms.push(retract);
        }

        let assert_datom = Datom::assert(e_id, attr.id, val, ctx.tx_id, ctx.now, vt);
        overlay.record_datom(&assert_datom, attr);
        pending_datoms.push(assert_datom);
        Ok(())
    };

    let emit_retract = |overlay: &mut BatchOverlay<'_, R>,
                        pending_datoms: &mut Vec<Datom>,
                        e_id: EntityId,
                        attr: &Attribute,
                        val: Value,
                        vt: i64|
     -> Result<()> {
        let is_many = attr.cardinality == Cardinality::Many;
        if is_many {
            if overlay.resolve_has_many(e_id, attr.id, &val, vt)? {
                let retract = Datom::retract(e_id, attr.id, val, ctx.tx_id, ctx.now, vt);
                overlay.record_datom(&retract, attr);
                pending_datoms.push(retract);
            }
        } else if overlay.resolve_current_value(e_id, attr.id, vt)?.as_ref() == Some(&val) {
            let retract = Datom::retract(e_id, attr.id, val, ctx.tx_id, ctx.now, vt);
            overlay.record_datom(&retract, attr);
            pending_datoms.push(retract);
        }
        Ok(())
    };

    for op in ops {
        match op {
            TxOp::Add {
                e,
                ident,
                v,
                valid_time,
            } => {
                let vt = valid_time.unwrap_or(ctx.now);
                let e_id =
                    resolve_entity_ref_concrete(&e, vt, ctx.tx_id, &tempid_map, &lookup_cache)?;

                let inferred = match &v {
                    TxValue::Literal(val) => Some(infer_value_type(val)),
                    TxValue::Ref(_) => Some(ValueType::Ref),
                };
                let attr = ensure_attr(&mut working_schema, &mut new_jit_attrs, &ident, inferred)?;

                let concrete_v = match v {
                    TxValue::Literal(val) => {
                        coerce_literal_for_attr(val, &attr, ctx.tx_id, &tempid_map)?
                    }
                    TxValue::Ref(v_ref) => {
                        let target_id = resolve_entity_ref_concrete(
                            &v_ref,
                            vt,
                            ctx.tx_id,
                            &tempid_map,
                            &lookup_cache,
                        )?;
                        Value::Ref(target_id)
                    }
                };
                working_schema.validate_value(&ident, &concrete_v)?;
                emit_assert(
                    &mut overlay,
                    &mut pending_datoms,
                    e_id,
                    &attr,
                    concrete_v,
                    vt,
                )?;
            }

            TxOp::Retract {
                e,
                ident,
                v,
                valid_time,
            } => {
                let vt = valid_time.unwrap_or(ctx.now);
                let e_id =
                    resolve_entity_ref_concrete(&e, vt, ctx.tx_id, &tempid_map, &lookup_cache)?;

                let inferred = match &v {
                    TxValue::Literal(val) => Some(infer_value_type(val)),
                    TxValue::Ref(_) => Some(ValueType::Ref),
                };
                let attr = ensure_attr(&mut working_schema, &mut new_jit_attrs, &ident, inferred)?;

                let concrete_v = match v {
                    TxValue::Literal(val) => {
                        coerce_literal_for_attr(val, &attr, ctx.tx_id, &tempid_map)?
                    }
                    TxValue::Ref(v_ref) => {
                        let target_id = resolve_entity_ref_concrete(
                            &v_ref,
                            vt,
                            ctx.tx_id,
                            &tempid_map,
                            &lookup_cache,
                        )?;
                        Value::Ref(target_id)
                    }
                };
                working_schema.validate_value(&ident, &concrete_v)?;
                emit_retract(
                    &mut overlay,
                    &mut pending_datoms,
                    e_id,
                    &attr,
                    concrete_v,
                    vt,
                )?;
            }

            TxOp::Cas {
                e,
                ident,
                old_v,
                new_v,
                valid_time,
            } => {
                let vt = valid_time.unwrap_or(ctx.now);
                let e_id =
                    resolve_entity_ref_concrete(&e, vt, ctx.tx_id, &tempid_map, &lookup_cache)?;

                let inferred = if old_v.is_none() {
                    Some(infer_value_type(&new_v))
                } else {
                    None
                };
                let attr = match working_schema.get_by_ident(&ident) {
                    Some(a) => a,
                    None if old_v.is_some() => {
                        return Err(MesoError::Serialization(format!(
                            "CAS conflict for entity {e_id} attribute '{ident}': expected {old_v:?}, found None"
                        )));
                    }
                    None => ensure_attr(&mut working_schema, &mut new_jit_attrs, &ident, inferred)?,
                };

                let concrete_new = coerce_literal_for_attr(new_v, &attr, ctx.tx_id, &tempid_map)?;
                working_schema.validate_value(&ident, &concrete_new)?;

                let concrete_old = match old_v {
                    Some(ov) => {
                        let c = coerce_literal_for_attr(ov, &attr, ctx.tx_id, &tempid_map)?;
                        working_schema.validate_value(&ident, &c)?;
                        Some(c)
                    }
                    None => None,
                };

                let is_many = attr.cardinality == Cardinality::Many;
                match &concrete_old {
                    None => {
                        if is_many {
                            let existing_any = overlay
                                .current_forward_attrs(e_id, vt, &working_schema)?
                                .into_iter()
                                .any(|(a_id, _)| a_id == attr.id);
                            if existing_any {
                                return Err(MesoError::Serialization(format!(
                                    "CAS conflict for entity {e_id} attribute '{ident}': expected None, found existing values"
                                )));
                            }
                        } else if let Some(curr) =
                            overlay.resolve_current_value(e_id, attr.id, vt)?
                        {
                            return Err(MesoError::Serialization(format!(
                                "CAS conflict for entity {e_id} attribute '{ident}': expected None, found Some({curr:?})"
                            )));
                        }
                    }
                    Some(expected) => {
                        let matches = if is_many {
                            overlay.resolve_has_many(e_id, attr.id, expected, vt)?
                        } else {
                            overlay.resolve_current_value(e_id, attr.id, vt)?.as_ref()
                                == Some(expected)
                        };
                        if !matches {
                            let actual = overlay.resolve_current_value(e_id, attr.id, vt)?;
                            return Err(MesoError::Serialization(format!(
                                "CAS conflict for entity {e_id} attribute '{ident}': expected {expected:?}, found {actual:?}"
                            )));
                        }
                    }
                }

                if is_many
                    && let Some(prev) = concrete_old
                    && prev != concrete_new
                {
                    emit_retract(&mut overlay, &mut pending_datoms, e_id, &attr, prev, vt)?;
                }

                emit_assert(
                    &mut overlay,
                    &mut pending_datoms,
                    e_id,
                    &attr,
                    concrete_new,
                    vt,
                )?;
            }

            TxOp::RetractEntity { e, valid_time } => {
                let vt = valid_time.unwrap_or(ctx.now);
                let root_e =
                    resolve_entity_ref_concrete(&e, vt, ctx.tx_id, &tempid_map, &lookup_cache)?;

                // Recursively collect `root_e` and all `:is_component = true` children with cycle guard.
                let mut to_retract: Vec<EntityId> = Vec::new();
                let mut visited: HashSet<EntityId> = HashSet::new();
                let mut queue: VecDeque<EntityId> = VecDeque::new();
                visited.insert(root_e);
                queue.push_back(root_e);

                while let Some(curr) = queue.pop_front() {
                    to_retract.push(curr);
                    for (a_id, val) in overlay.current_forward_attrs(curr, vt, &working_schema)? {
                        if let Value::Ref(child_e) = val
                            && working_schema
                                .get_by_id(a_id)
                                .is_some_and(|attr| attr.is_component)
                            && visited.insert(child_e)
                        {
                            queue.push_back(child_e);
                        }
                    }
                }

                // Retract all forward attributes AND all incoming Ref edges for every collected entity.
                for target in to_retract {
                    let forward = overlay.current_forward_attrs(target, vt, &working_schema)?;
                    for (a_id, val) in forward {
                        if let Some(attr) = working_schema.get_by_id(a_id) {
                            emit_retract(
                                &mut overlay,
                                &mut pending_datoms,
                                target,
                                &attr,
                                val,
                                vt,
                            )?;
                        }
                    }

                    let incoming = overlay.current_incoming_refs(target, vt, &working_schema)?;
                    for (src_e, a_id) in incoming {
                        if let Some(attr) = working_schema.get_by_id(a_id) {
                            emit_retract(
                                &mut overlay,
                                &mut pending_datoms,
                                src_e,
                                &attr,
                                Value::Ref(target),
                                vt,
                            )?;
                        }
                    }
                }
            }

            TxOp::RetractRange {
                e,
                ident,
                valid_from,
                valid_to,
            } => {
                if valid_from > valid_to {
                    return Err(MesoError::InvalidQuery(format!(
                        "RetractRange requires valid_from ({valid_from}) <= valid_to ({valid_to})"
                    )));
                }
                if valid_from == valid_to {
                    continue;
                }
                let e_id = resolve_entity_ref_concrete(
                    &e,
                    valid_from,
                    ctx.tx_id,
                    &tempid_map,
                    &lookup_cache,
                )?;
                let attr = working_schema
                    .get_by_ident(&ident)
                    .ok_or_else(|| MesoError::UndefinedAttribute(ident.clone()))?;

                let mid_events =
                    overlay.assertions_in_open_range(e_id, attr.id, valid_from, valid_to)?;

                if attr.cardinality == Cardinality::Many {
                    let live_at_start: Vec<Value> = overlay
                        .current_forward_attrs(e_id, valid_from, &working_schema)?
                        .into_iter()
                        .filter_map(|(a_id, v)| if a_id == attr.id { Some(v) } else { None })
                        .collect();

                    let mut resume_vals: Vec<Value> = Vec::new();
                    if valid_to < i64::MAX {
                        for (a_id, v) in overlay.current_forward_attrs(
                            e_id,
                            valid_to.saturating_sub(1),
                            &working_schema,
                        )? {
                            if a_id == attr.id {
                                let at_end = overlay
                                    .resolve_has_many_with_vt(e_id, attr.id, &v, valid_to)?;
                                if at_end.valid_time != Some(valid_to) {
                                    resume_vals.push(v);
                                }
                            }
                        }
                    }

                    for v in live_at_start {
                        emit_retract(
                            &mut overlay,
                            &mut pending_datoms,
                            e_id,
                            &attr,
                            v,
                            valid_from,
                        )?;
                    }
                    for (ev_vt, ev_v) in mid_events {
                        emit_retract(&mut overlay, &mut pending_datoms, e_id, &attr, ev_v, ev_vt)?;
                    }
                    for v in resume_vals {
                        emit_assert(&mut overlay, &mut pending_datoms, e_id, &attr, v, valid_to)?;
                    }
                } else {
                    let val_at_start = overlay.resolve_current_value(e_id, attr.id, valid_from)?;
                    let resume_val = if valid_to < i64::MAX {
                        let at_end =
                            overlay.resolve_current_value_with_vt(e_id, attr.id, valid_to)?;
                        if at_end.valid_time == Some(valid_to) {
                            None
                        } else {
                            overlay.resolve_current_value(
                                e_id,
                                attr.id,
                                valid_to.saturating_sub(1),
                            )?
                        }
                    } else {
                        None
                    };

                    if let Some(v) = val_at_start {
                        emit_retract(
                            &mut overlay,
                            &mut pending_datoms,
                            e_id,
                            &attr,
                            v,
                            valid_from,
                        )?;
                    }
                    for (ev_vt, ev_v) in mid_events {
                        emit_retract(&mut overlay, &mut pending_datoms, e_id, &attr, ev_v, ev_vt)?;
                    }
                    if let Some(v_resume) = resume_val {
                        emit_assert(
                            &mut overlay,
                            &mut pending_datoms,
                            e_id,
                            &attr,
                            v_resume,
                            valid_to,
                        )?;
                    }
                }
            }
        }
    }

    Ok(PlannedTx {
        datoms: pending_datoms,
        tempids: tempid_map,
        new_jit_attrs,
        next_entity_id: local_next_entity_id,
    })
}

fn check_intra_batch_spec_compatibility(
    first: &AttributeSpec,
    second: &AttributeSpec,
) -> Result<()> {
    if first.value_type == second.value_type
        && first.unique == second.unique
        && first.cardinality == second.cardinality
        && first.is_component == second.is_component
        && first.no_history == second.no_history
    {
        return Ok(());
    }

    let mut diffs = Vec::new();
    if first.value_type != second.value_type {
        diffs.push(format!(
            "value_type (first: {:?}, second: {:?})",
            first.value_type, second.value_type
        ));
    }
    if first.unique != second.unique {
        diffs.push(format!(
            "unique (first: {:?}, second: {:?})",
            first.unique, second.unique
        ));
    }
    if first.cardinality != second.cardinality {
        diffs.push(format!(
            "cardinality (first: {:?}, second: {:?})",
            first.cardinality, second.cardinality
        ));
    }
    if first.is_component != second.is_component {
        diffs.push(format!(
            "is_component (first: {}, second: {})",
            first.is_component, second.is_component
        ));
    }
    if first.no_history != second.no_history {
        diffs.push(format!(
            "no_history (first: {}, second: {})",
            first.no_history, second.no_history
        ));
    }

    Err(MesoError::SchemaConflict {
        ident: first.ident.clone(),
        reason: format!(
            "conflicting definitions in same schema batch: mismatched {}",
            diffs.join(", ")
        ),
    })
}

pub(crate) type NowVtLoader = Arc<dyn Fn() -> Result<Arc<NowVtTracker>> + Send + Sync>;

struct PendingParquetHydration {
    compacted_files: Arc<Vec<PathBuf>>,
    volatile_files: Arc<Vec<PathBuf>>,
}

pub(crate) struct LazyTransactorInit {
    pub max_persisted_tx_id: u64,
    pub persisted_eavt: Option<Arc<EavtSnapshot>>,
    pub persisted_avet: Option<Arc<AvetSnapshot>>,
    pub persisted_vaet: Option<Arc<VaetSnapshot>>,
    pub compacted_files: Arc<Vec<PathBuf>>,
    pub volatile_files: Arc<Vec<PathBuf>>,
    pub parquet_max_entity_id: Option<EntityId>,
    pub allow_lazy: bool,
    pub now_vt_loader: Option<NowVtLoader>,
}

#[derive(Default)]
struct HydratedValidationState {
    indices: IndexManager,
    touched_one: AHashMap<(EntityId, AttributeId), i64>,
    touched_many: AHashMap<(EntityId, AttributeId, Value), i64>,
    touched_unique: AHashMap<(AttributeId, Value), i64>,
    max_seen_entity_id: u64,
}

/// Single-writer transaction coordinator owning the WAL, schema timeline, and validation indexes.
pub struct Transactor {
    /// Active database configuration.
    pub config: Config,
    /// Write-ahead log handle for durable transaction persistence.
    pub wal: Wal,
    /// Latest committed [`SchemaMap`].
    pub schema: SchemaMap,
    /// Versioned [`SchemaTimeline`] recording all schema mutations.
    pub timeline: SchemaTimeline,
    /// In-memory bitemporal validation index for uniqueness, CAS, and cardinality checks.
    pub indices: IndexManager,
    /// Next transaction ID to assign.
    pub current_tx_id: u64,
    /// Next auto-allocated [`EntityId`] for unbound `TempId`s.
    pub next_entity_id: u64,
    /// Latest persisted Tier-1 `EAVT` snapshot used as fallback during validation.
    pub persisted_eavt: Option<Arc<EavtSnapshot>>,
    /// Latest persisted Tier-1 `AVET` snapshot used for unique constraint lookups.
    pub persisted_avet: Option<Arc<AvetSnapshot>>,
    /// Latest persisted Tier-1 `VAET` snapshot used for reverse-reference cascading retractions.
    pub persisted_vaet: Option<Arc<VaetSnapshot>>,
    /// Latest persisted valid-time watermark tracker guarding retroactive writes.
    pub persisted_now_vt: Option<Arc<NowVtTracker>>,
    /// Earliest `valid_from` recorded in `self.indices` for each `(e, a)` since startup.
    /// Allows distinguishing an in-memory retraction (`None`) from an untouched disk key.
    touched_one: AHashMap<(EntityId, AttributeId), i64>,
    /// Earliest `valid_from` recorded in `self.indices` for each `(e, a, v)` (`Cardinality::Many`).
    touched_many: AHashMap<(EntityId, AttributeId, Value), i64>,
    /// Earliest `valid_from` recorded in `self.indices` for each unique `(a, v)`.
    touched_unique: AHashMap<(AttributeId, Value), i64>,
    /// Deferred Parquet manifest pin hydrated on first write when opened cleanly.
    unhydrated_parquet: Option<PendingParquetHydration>,
    /// Shared on-demand loader for `now_vt.idx` when opened cleanly.
    now_vt_loader: Option<NowVtLoader>,
}

impl TxStateReader for Transactor {
    fn resolve_current_value_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        valid_time: i64,
    ) -> Result<ResolvedOne> {
        let disk_vt = self
            .persisted_now_vt
            .as_ref()
            .and_then(|vt_map| vt_map.one.get(&(e, a)).copied());

        if let Some(&min_vt) = self.touched_one.get(&(e, a))
            && min_vt <= valid_time
            && let Some((mem_vt, mem_opt_v)) = self
                .indices
                .eavt
                .get(&(e, a))
                .and_then(|tl| tl.iter().rev().find(|(t, _)| *t <= valid_time))
        {
            let disk_supersedes = disk_vt.is_some_and(|d_vt| d_vt > *mem_vt && d_vt <= valid_time);
            if !disk_supersedes {
                return Ok(ResolvedOne {
                    value: mem_opt_v.clone(),
                    valid_time: Some(*mem_vt),
                });
            }
        }

        if disk_vt.is_some_and(|d_vt| d_vt > valid_time) {
            return Ok(ResolvedOne {
                value: None,
                valid_time: None,
            });
        }
        if let Some(ref eavt) = self.persisted_eavt {
            return Ok(ResolvedOne {
                value: eavt.get_one(e, a)?,
                valid_time: disk_vt,
            });
        }
        Ok(ResolvedOne {
            value: None,
            valid_time: None,
        })
    }

    fn resolve_has_many_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<ResolvedMany> {
        let disk_vt = self
            .persisted_now_vt
            .as_ref()
            .and_then(|vt_map| vt_map.many.get(&(e, a, hash_value(v))).copied());

        if let Some(&min_vt) = self.touched_many.get(&(e, a, v.clone()))
            && min_vt <= valid_time
            && let Some((mem_vt, mem_opt_present)) = self
                .indices
                .eavt_many
                .get(&(e, a, v.clone()))
                .and_then(|tl| tl.iter().rev().find(|(t, _)| *t <= valid_time))
        {
            let disk_supersedes = disk_vt.is_some_and(|d_vt| d_vt > *mem_vt && d_vt <= valid_time);
            if !disk_supersedes {
                return Ok(ResolvedMany {
                    present: mem_opt_present.is_some(),
                    valid_time: Some(*mem_vt),
                });
            }
        }

        if disk_vt.is_some_and(|d_vt| d_vt > valid_time) {
            return Ok(ResolvedMany {
                present: false,
                valid_time: None,
            });
        }
        if let Some(ref eavt) = self.persisted_eavt {
            let disk_vals = eavt.get_many(e, a)?;
            return Ok(ResolvedMany {
                present: disk_vals.iter().any(|dv| dv == v),
                valid_time: disk_vt,
            });
        }
        Ok(ResolvedMany {
            present: false,
            valid_time: None,
        })
    }

    fn resolve_unique_owner(
        &self,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<Option<EntityId>> {
        Transactor::resolve_unique_owner(self, a, v, valid_time)
    }

    fn get_future_unique_conflict(
        &self,
        a: AttributeId,
        v: &Value,
        requester: EntityId,
        valid_time: i64,
    ) -> Option<EntityId> {
        self.indices
            .get_future_unique_conflict(a, v, requester, valid_time)
    }

    fn current_forward_attrs(
        &self,
        e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(AttributeId, Value)>> {
        let mut one_attrs: AHashSet<AttributeId> = AHashSet::new();
        let mut many_candidates: AHashSet<(AttributeId, Value)> = AHashSet::new();

        if let Some(ref eavt) = self.persisted_eavt {
            for (a, v) in eavt.scan_entity(e)? {
                let is_many = schema
                    .get_by_id(a)
                    .is_some_and(|attr| attr.cardinality == Cardinality::Many);
                if is_many {
                    many_candidates.insert((a, v));
                } else {
                    one_attrs.insert(a);
                }
            }
        }

        for (a, opt_v) in self.indices.entity_attr_candidates(e) {
            match opt_v {
                None => {
                    one_attrs.insert(a);
                }
                Some(v) => {
                    many_candidates.insert((a, v));
                }
            }
        }

        let mut live = Vec::new();
        for a in one_attrs {
            if let Some(v) = self.resolve_current_value(e, a, valid_time)? {
                live.push((a, v));
            }
        }
        for (a, v) in many_candidates {
            if self.resolve_has_many(e, a, &v, valid_time)? {
                live.push((a, v));
            }
        }
        Ok(live)
    }

    fn current_incoming_refs(
        &self,
        target_e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(EntityId, AttributeId)>> {
        let mut candidates: AHashSet<(EntityId, AttributeId)> = AHashSet::new();

        if let Some(ref vaet) = self.persisted_vaet {
            for (a, src_e) in vaet.get_all_reverse_refs(target_e)? {
                candidates.insert((src_e, a));
            }
        }
        for pair in self.indices.incoming_ref_candidates(target_e) {
            candidates.insert(pair);
        }

        let target_val = Value::Ref(target_e);
        let mut live = Vec::new();
        for (src_e, a) in candidates {
            let is_many = schema
                .get_by_id(a)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);
            let is_live = if is_many {
                self.resolve_has_many(src_e, a, &target_val, valid_time)?
            } else {
                self.resolve_current_value(src_e, a, valid_time)?.as_ref() == Some(&target_val)
            };
            if is_live {
                live.push((src_e, a));
            }
        }
        Ok(live)
    }

    fn assertions_in_open_range(
        &self,
        e: EntityId,
        a: AttributeId,
        start_vt: i64,
        end_vt: i64,
    ) -> Result<Vec<(i64, Value)>> {
        Ok(self
            .indices
            .assertions_in_open_range(e, a, start_vt, end_vt))
    }
}

impl Transactor {
    /// Opens a [`Transactor`] backed by the WAL at `wal_path` with no pre-existing persisted snapshots.
    ///
    /// Returns the initialized [`Transactor`] and a `RecordBatch` of recovered WAL datoms.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`], [`MesoError::CorruptedData`], or [`MesoError::Arrow`] if WAL
    /// opening, recovery, or `MemTable` construction fails.
    pub fn new<P: AsRef<Path>>(
        wal_path: P,
        schema: SchemaMap,
        config: Config,
    ) -> Result<(Self, RecordBatch)> {
        Self::new_with_persisted_tx(wal_path, schema, config, 0, None, None)
    }

    /// Opens a [`Transactor`] resuming after `max_persisted_tx_id` with optional persisted `EAVT`/`AVET` snapshots.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`], [`MesoError::CorruptedData`], or [`MesoError::Arrow`] if WAL
    /// recovery or snapshot hydration fails.
    pub fn new_with_persisted_tx<P: AsRef<Path>>(
        wal_path: P,
        schema: SchemaMap,
        config: Config,
        max_persisted_tx_id: u64,
        persisted_eavt: Option<Arc<EavtSnapshot>>,
        persisted_avet: Option<Arc<AvetSnapshot>>,
    ) -> Result<(Self, RecordBatch)> {
        Self::new_with_persisted_parquet(
            wal_path,
            schema,
            config,
            max_persisted_tx_id,
            persisted_eavt,
            persisted_avet,
            &[],
            &[],
        )
    }

    fn apply_validation_event(
        schema: &SchemaMap,
        state: &mut HydratedValidationState,
        e: EntityId,
        a: AttributeId,
        v: Value,
        op: bool,
        valid_from: i64,
    ) {
        state.max_seen_entity_id = state.max_seen_entity_id.max(e);
        if let Value::Ref(r) = v {
            state.max_seen_entity_id = state.max_seen_entity_id.max(r);
        }
        let Some(attr) = schema.get_by_id(a) else {
            return;
        };
        let is_unique = attr.is_unique();
        if attr.cardinality == Cardinality::Many {
            state
                .touched_many
                .entry((e, a, v.clone()))
                .and_modify(|min_vt| *min_vt = (*min_vt).min(valid_from))
                .or_insert(valid_from);
            if is_unique {
                state
                    .touched_unique
                    .entry((a, v.clone()))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(valid_from))
                    .or_insert(valid_from);
            }
            if op {
                state
                    .indices
                    .insert_many_with_unique(e, a, v, is_unique, valid_from);
            } else {
                state
                    .indices
                    .remove_many_with_unique(e, a, v, is_unique, valid_from);
            }
        } else {
            state
                .touched_one
                .entry((e, a))
                .and_modify(|min_vt| *min_vt = (*min_vt).min(valid_from))
                .or_insert(valid_from);
            if is_unique {
                state
                    .touched_unique
                    .entry((a, v.clone()))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(valid_from))
                    .or_insert(valid_from);
            }
            if op {
                state.indices.insert(e, a, v, is_unique, valid_from);
            } else {
                state.indices.remove(e, a, &v, is_unique, valid_from);
            }
        }
    }

    /// Sorts and deduplicates `persisted_rows` in exact `(t, phase, valid_from, &v)` commit order
    /// in $O(N \log N)$ time with zero `Value` clones.
    fn sort_and_dedup_persisted_rows(mut persisted_rows: Vec<DatomRow>) -> Vec<DatomRow> {
        let dedup_fn = |dup: &mut DatomRow, kept: &mut DatomRow| {
            kept.e == dup.e
                && kept.a == dup.a
                && kept.v == dup.v
                && kept.t == dup.t
                && kept.op == dup.op
                && kept.valid_from == dup.valid_from
        };

        if persisted_rows.len() <= 1 {
            return persisted_rows;
        }

        let phases: Option<Vec<u8>> = {
            let mut retracted_ea_vt_t: AHashSet<(EntityId, AttributeId, i64, u64)> =
                AHashSet::new();
            let mut retracted_exact: AHashSet<(EntityId, AttributeId, i64, u64, &Value)> =
                AHashSet::new();

            for r in &persisted_rows {
                if !r.op {
                    retracted_ea_vt_t.insert((r.e, r.a, r.valid_from, r.t));
                    retracted_exact.insert((r.e, r.a, r.valid_from, r.t, &r.v));
                }
            }

            if retracted_exact.is_empty() {
                None
            } else {
                let mut cancel_exact: AHashSet<(EntityId, AttributeId, i64, u64, &Value)> =
                    AHashSet::new();
                for r in &persisted_rows {
                    if r.op
                        && retracted_ea_vt_t.contains(&(r.e, r.a, r.valid_from, r.t))
                        && retracted_exact.contains(&(r.e, r.a, r.valid_from, r.t, &r.v))
                    {
                        cancel_exact.insert((r.e, r.a, r.valid_from, r.t, &r.v));
                    }
                }

                if cancel_exact.is_empty() {
                    None
                } else {
                    Some(
                        persisted_rows
                            .iter()
                            .map(|r| {
                                if r.op {
                                    1u8
                                } else if cancel_exact.contains(&(
                                    r.e,
                                    r.a,
                                    r.valid_from,
                                    r.t,
                                    &r.v,
                                )) {
                                    2u8
                                } else {
                                    0u8
                                }
                            })
                            .collect(),
                    )
                }
            }
        };

        if let Some(phase_vec) = phases {
            let mut phased: Vec<(u8, DatomRow)> =
                phase_vec.into_iter().zip(persisted_rows).collect();
            phased.sort_unstable_by(|(lp, lhs), (rp, rhs)| {
                (lhs.t, *lp, lhs.valid_from, &lhs.v).cmp(&(rhs.t, *rp, rhs.valid_from, &rhs.v))
            });
            persisted_rows = phased.into_iter().map(|(_, r)| r).collect();
        } else {
            persisted_rows.sort_unstable_by(|lhs, rhs| {
                (lhs.t, lhs.op, lhs.valid_from, &lhs.v).cmp(&(
                    rhs.t,
                    rhs.op,
                    rhs.valid_from,
                    &rhs.v,
                ))
            });
        }

        persisted_rows.dedup_by(dedup_fn);
        persisted_rows
    }

    fn hydrate_validation_state_from_parquet(
        schema: &SchemaMap,
        compacted_files: &[PathBuf],
        volatile_files: &[PathBuf],
    ) -> Result<HydratedValidationState> {
        let mut state = HydratedValidationState::default();
        let mut persisted_rows: Vec<DatomRow> = Vec::new();
        let mut legacy_compacted_events: Vec<(EntityId, AttributeId, Value, bool, i64)> =
            Vec::new();
        let mut max_compacted_tx_id = 0u64;

        for path in compacted_files {
            if let Some(stem) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix("compacted-"))
                .and_then(|s| s.strip_suffix(".parquet"))
                && let Some((tx_id, _)) = crate::storage::parse_parquet_stem_tx_and_gen(stem)
            {
                max_compacted_tx_id = max_compacted_tx_id.max(tx_id);
            }

            let (rows, sidecar_retractions) = read_parquet_with_sidecar(path)?;
            if let Some(retractions) = sidecar_retractions {
                persisted_rows.extend(rows);
                persisted_rows.extend(retractions);
            } else {
                for row in rows {
                    if !row.op {
                        continue;
                    }
                    if row.valid_from < row.valid_to {
                        legacy_compacted_events.push((
                            row.e,
                            row.a,
                            row.v.clone(),
                            true,
                            row.valid_from,
                        ));
                        if row.valid_to < i64::MAX {
                            legacy_compacted_events.push((
                                row.e,
                                row.a,
                                row.v,
                                false,
                                row.valid_to,
                            ));
                        }
                    } else {
                        legacy_compacted_events.push((row.e, row.a, row.v, false, row.valid_from));
                    }
                }
            }
        }

        if !legacy_compacted_events.is_empty() {
            legacy_compacted_events.sort_unstable_by_key(|lhs| (lhs.4, lhs.3));
            for (e, a, v, op, valid_from) in legacy_compacted_events {
                Self::apply_validation_event(schema, &mut state, e, a, v, op, valid_from);
            }
        }

        for path in volatile_files {
            let (rows, _) = read_parquet_with_sidecar(path)?;
            for row in rows {
                if row.t > max_compacted_tx_id {
                    persisted_rows.push(row);
                }
            }
        }

        for row in Self::sort_and_dedup_persisted_rows(persisted_rows) {
            Self::apply_validation_event(
                schema,
                &mut state,
                row.e,
                row.a,
                row.v,
                row.op,
                row.valid_from,
            );
        }

        Ok(state)
    }

    /// Opens a [`Transactor`] and hydrates validation indexes from compacted/volatile Parquet files plus unpersisted WAL entries.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`], [`MesoError::Parquet`], [`MesoError::CorruptedData`], or
    /// [`MesoError::Arrow`] if WAL or Parquet recovery fails.
    #[allow(
        clippy::too_many_arguments,
        reason = "startup hydration accepts persisted snapshots and Parquet manifests"
    )]
    pub fn new_with_persisted_parquet<P: AsRef<Path>>(
        wal_path: P,
        schema: SchemaMap,
        config: Config,
        max_persisted_tx_id: u64,
        persisted_eavt: Option<Arc<EavtSnapshot>>,
        persisted_avet: Option<Arc<AvetSnapshot>>,
        compacted_files: &[PathBuf],
        volatile_files: &[PathBuf],
    ) -> Result<(Self, RecordBatch)> {
        Self::new_lazy_with_persisted_parquet(
            wal_path,
            schema,
            config,
            LazyTransactorInit {
                max_persisted_tx_id,
                persisted_eavt,
                persisted_avet,
                persisted_vaet: None,
                compacted_files: Arc::new(compacted_files.to_vec()),
                volatile_files: Arc::new(volatile_files.to_vec()),
                parquet_max_entity_id: None,
                allow_lazy: false,
                now_vt_loader: None,
            },
        )
    }

    pub(crate) fn new_lazy_with_persisted_parquet<P: AsRef<Path>>(
        wal_path: P,
        mut schema: SchemaMap,
        config: Config,
        init: LazyTransactorInit,
    ) -> Result<(Self, RecordBatch)> {
        let mut wal = Wal::open(wal_path)?;
        let mut current_tx_id = init.max_persisted_tx_id.saturating_add(1).max(1);
        let mut max_seen_entity_id = init.parquet_max_entity_id.unwrap_or(0);
        let mut timeline = SchemaTimeline::new();

        if let Some(ref eavt) = init.persisted_eavt
            && let Some(max_e) = eavt.max_entity_id()?
        {
            max_seen_entity_id = max_seen_entity_id.max(max_e);
        }
        if let Some(ref vaet) = init.persisted_vaet
            && let Some(last_k) = vaet.core.last_live_key()?
        {
            max_seen_entity_id = max_seen_entity_id.max(last_k.target_e).max(last_k.source_e);
        }

        timeline.append_version(0, 0, schema.clone());

        // 1. Recover WAL schema mutations immediately so `schema` is complete on open,
        //    and stage unpersisted WAL datoms (`t > max_persisted_tx_id`).
        let recovered_entries = wal.recover()?;
        let mut pending_wal_datoms = Vec::new();
        for entry in recovered_entries {
            match entry {
                WalEntry::SchemaMutation(mutation) => match mutation {
                    SchemaMutation::AddAttribute {
                        tx_id,
                        timestamp,
                        attribute,
                    } => {
                        schema.ingest_attribute(attribute);
                        timeline.append_version(tx_id, timestamp, schema.clone());
                        if tx_id >= current_tx_id {
                            current_tx_id = tx_id + 1;
                        }
                    }
                },
                WalEntry::DataBatch(datoms) => {
                    for datom in datoms {
                        max_seen_entity_id = max_seen_entity_id.max(datom.e);
                        if let Value::Ref(r) = datom.v {
                            max_seen_entity_id = max_seen_entity_id.max(r);
                        }
                        if datom.t >= current_tx_id {
                            current_tx_id = datom.t + 1;
                        }
                        if datom.t > init.max_persisted_tx_id {
                            pending_wal_datoms.push(datom);
                        }
                    }
                }
            }
        }

        // 2. Defer Parquet replay when opened cleanly (`allow_lazy && pending_wal_datoms.is_empty()`).
        let (state, unhydrated_parquet, recovered_batch) =
            if init.allow_lazy && pending_wal_datoms.is_empty() {
                let pending = if init.compacted_files.is_empty() && init.volatile_files.is_empty() {
                    None
                } else {
                    Some(PendingParquetHydration {
                        compacted_files: init.compacted_files,
                        volatile_files: init.volatile_files,
                    })
                };
                let empty_batch = MemTable::new(0).finish()?;
                (HydratedValidationState::default(), pending, empty_batch)
            } else {
                let mut hydrated = Self::hydrate_validation_state_from_parquet(
                    &schema,
                    &init.compacted_files,
                    &init.volatile_files,
                )?;
                max_seen_entity_id = max_seen_entity_id.max(hydrated.max_seen_entity_id);

                let mut recovery_memtable = MemTable::new(pending_wal_datoms.len());
                for datom in pending_wal_datoms {
                    Self::apply_validation_event(
                        &schema,
                        &mut hydrated,
                        datom.e,
                        datom.a,
                        datom.v.clone(),
                        datom.op,
                        datom.valid_from,
                    );
                    max_seen_entity_id = max_seen_entity_id.max(hydrated.max_seen_entity_id);
                    recovery_memtable.append(datom);
                }

                let batch = recovery_memtable.finish()?;
                (hydrated, None, batch)
            };

        let next_entity_id = MIN_AUTO_ENTITY_ID.max(max_seen_entity_id.saturating_add(1));

        Ok((
            Self {
                config,
                wal,
                schema,
                timeline,
                indices: state.indices,
                current_tx_id,
                next_entity_id,
                persisted_eavt: init.persisted_eavt,
                persisted_avet: init.persisted_avet,
                persisted_vaet: init.persisted_vaet,
                persisted_now_vt: None,
                touched_one: state.touched_one,
                touched_many: state.touched_many,
                touched_unique: state.touched_unique,
                unhydrated_parquet,
                now_vt_loader: init.now_vt_loader,
            },
            recovered_batch,
        ))
    }

    /// Returns `true` once persisted Parquet validation timelines have been hydrated in memory.
    #[inline]
    pub(crate) fn is_hydrated(&self) -> bool {
        self.unhydrated_parquet.is_none()
    }

    /// Replaces the pinned Parquet manifests on an unhydrated [`Transactor`] after compaction or eviction.
    pub(crate) fn update_unhydrated_manifests(
        &mut self,
        compacted_files: Arc<Vec<PathBuf>>,
        volatile_files: Arc<Vec<PathBuf>>,
    ) {
        if self.unhydrated_parquet.is_some() {
            if compacted_files.is_empty() && volatile_files.is_empty() {
                self.unhydrated_parquet = None;
            } else {
                self.unhydrated_parquet = Some(PendingParquetHydration {
                    compacted_files,
                    volatile_files,
                });
            }
        }
    }

    /// Ensures both `persisted_now_vt` and persisted Parquet validation timelines are loaded before mutating data.
    pub(crate) fn ensure_hydrated(&mut self) -> Result<()> {
        if self.persisted_now_vt.is_none()
            && let Some(ref loader) = self.now_vt_loader
        {
            self.persisted_now_vt = Some(loader()?);
        }

        if let Some(ref pending) = self.unhydrated_parquet {
            let hydrated = Self::hydrate_validation_state_from_parquet(
                &self.schema,
                &pending.compacted_files,
                &pending.volatile_files,
            )?;
            self.next_entity_id = self
                .next_entity_id
                .max(MIN_AUTO_ENTITY_ID.max(hydrated.max_seen_entity_id.saturating_add(1)));
            self.indices = hydrated.indices;
            self.touched_one = hydrated.touched_one;
            self.touched_many = hydrated.touched_many;
            self.touched_unique = hydrated.touched_unique;
            self.unhydrated_parquet = None;
        }

        Ok(())
    }

    /// Takes the pending WAL disk-sync notification receiver from the most recent write, if any.
    pub fn take_sync_rx(&mut self) -> Option<oneshot::Receiver<()>> {
        self.wal.take_last_sync_rx()
    }

    /// Scrubs all in-memory validation index entries and watermarks for `entity_id`
    /// and any incoming `Value::Ref(entity_id)` references.
    pub fn evict_entity(&mut self, entity_id: EntityId) {
        self.indices.evict_entity(entity_id);
        self.touched_one
            .retain(|k, _| k.0 != entity_id && self.indices.eavt.contains_key(k));
        self.touched_many
            .retain(|k, _| k.0 != entity_id && self.indices.eavt_many.contains_key(k));
        self.touched_unique.retain(|(a, v), _| {
            *v != Value::Ref(entity_id)
                && self
                    .indices
                    .unique_index
                    .get(a)
                    .is_some_and(|m| m.contains_key(v))
        });
    }

    /// Resolves the active [`Cardinality::One`] value for `(e, a)` at `valid_time`.
    ///
    /// Checks in-memory `indices` first (unless superseded by a newer persisted `disk_vt <= valid_time`)
    /// and falls back to the persisted [`EavtSnapshot`].
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if the persisted `EAVT` read fails.
    pub fn resolve_current_value(
        &self,
        e: EntityId,
        a: AttributeId,
        valid_time: i64,
    ) -> Result<Option<Value>> {
        Ok(self.resolve_current_value_with_vt(e, a, valid_time)?.value)
    }

    /// Resolves the current owner of a unique `(a, v)` at `valid_time`.
    ///
    /// Checks in-memory `indices` first and falls back to the persisted [`AvetSnapshot`].
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if persisted index reads fail.
    pub fn resolve_unique_owner(
        &self,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<Option<EntityId>> {
        let is_many = self
            .schema
            .get_by_id(a)
            .is_some_and(|attr| attr.cardinality == Cardinality::Many);

        if let Some(&min_vt) = self.touched_unique.get(&(a, v.clone()))
            && min_vt <= valid_time
            && let Some(owner) = self.indices.get_owner_of_unique_at(a, v, valid_time)
        {
            let still_held = if is_many {
                self.resolve_has_many(owner, a, v, valid_time)?
            } else {
                self.resolve_current_value(owner, a, valid_time)?.as_ref() == Some(v)
            };
            if still_held {
                return Ok(Some(owner));
            }
        }

        if let Some(ref avet) = self.persisted_avet {
            for owner in avet.get_exact(a, v)? {
                let still_held = if is_many {
                    self.resolve_has_many(owner, a, v, valid_time)?
                } else {
                    self.resolve_current_value(owner, a, valid_time)?.as_ref() == Some(v)
                };
                if still_held {
                    return Ok(Some(owner));
                }
            }
        }
        Ok(None)
    }

    /// Resolves whether `(e, a, v)` is currently asserted for a [`Cardinality::Many`] attribute at `valid_time`.
    ///
    /// Checks in-memory `indices` first (unless superseded by a newer persisted `disk_vt <= valid_time`)
    /// and falls back to the persisted [`EavtSnapshot`].
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if the persisted `EAVT` read fails.
    pub fn resolve_has_many(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<bool> {
        Ok(self.resolve_has_many_with_vt(e, a, v, valid_time)?.present)
    }

    fn current_unix_micros() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
    }

    /// Executes a batch of concrete [`Fact`]s using the current system wall-clock timestamp.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::TypeMismatch`], [`MesoError::UniqueConstraintViolation`],
    /// [`MesoError::Serialization`] (e.g., CAS conflict or unknown attribute), [`MesoError::Io`],
    /// or [`MesoError::Arrow`] if validation or persistence fails.
    pub fn transact(&mut self, facts: Vec<Fact>) -> Result<TxReport> {
        self.execute(facts, Self::current_unix_micros())
    }

    /// Executes a batch of concrete [`Fact`]s at an explicit transaction timestamp `tx_time` (Unix microseconds).
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::TypeMismatch`], [`MesoError::UniqueConstraintViolation`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] if validation or
    /// persistence fails.
    pub fn transact_at(&mut self, facts: Vec<Fact>, tx_time: i64) -> Result<TxReport> {
        self.execute(facts, tx_time)
    }

    /// Executes a batch of expressive [`TxOp`]s using the current system wall-clock timestamp.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::InvalidQuery`], [`MesoError::TypeMismatch`],
    /// [`MesoError::UniqueConstraintViolation`], [`MesoError::UndefinedAttribute`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] on failure.
    pub fn transact_ops(&mut self, ops: Vec<TxOp>) -> Result<TxReport> {
        self.execute_ops(ops, Self::current_unix_micros())
    }

    /// Executes a batch of expressive [`TxOp`]s at an explicit transaction timestamp `tx_time` (Unix microseconds).
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::InvalidQuery`], [`MesoError::TypeMismatch`],
    /// [`MesoError::UniqueConstraintViolation`], [`MesoError::UndefinedAttribute`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] on failure.
    pub fn transact_ops_at(&mut self, ops: Vec<TxOp>, tx_time: i64) -> Result<TxReport> {
        self.execute_ops(ops, tx_time)
    }

    /// Persists a new [`Cardinality::One`] schema attribute to the WAL and updates the schema timeline.
    ///
    /// Idempotent when `ident` is already registered with identical properties; returns
    /// [`MesoError::SchemaConflict`] if `ident` is already registered with different properties.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] on conflicting re-registration, or
    /// [`MesoError::Io`] / [`MesoError::Serialization`] if the WAL append fails.
    pub fn transact_schema(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
    ) -> Result<Arc<Attribute>> {
        self.transact_schema_with_cardinality(ident, value_type, is_unique, Cardinality::One)
    }

    /// Persists a new schema attribute with explicit [`Cardinality`] to the WAL and updates the schema timeline.
    ///
    /// Idempotent when `ident` is already registered with identical properties; returns
    /// [`MesoError::SchemaConflict`] if `ident` is already registered with different properties.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] on conflicting re-registration, or
    /// [`MesoError::Io`] / [`MesoError::Serialization`] if the WAL append fails.
    pub fn transact_schema_with_cardinality(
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
        self.transact_schema_full(ident, value_type, unique, cardinality, false, false)
    }

    /// Persists a fully configured schema attribute to the WAL and updates the schema timeline.
    ///
    /// Idempotent when `ident` is already registered with identical properties; returns
    /// [`MesoError::SchemaConflict`] if `ident` is already registered with different properties.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] on conflicting re-registration, or
    /// [`MesoError::Io`] / [`MesoError::Serialization`] if the WAL append fails.
    pub fn transact_schema_full(
        &mut self,
        ident: &str,
        value_type: ValueType,
        unique: UniqueMode,
        cardinality: Cardinality,
        is_component: bool,
        no_history: bool,
    ) -> Result<Arc<Attribute>> {
        if let Some(existing) = self.schema.validate_attribute_full(
            ident,
            &value_type,
            unique,
            cardinality,
            is_component,
            no_history,
        )? {
            return Ok(existing);
        }

        let mut added = self.transact_schema_batch(vec![AttributeSpec {
            ident: ident.to_string(),
            value_type,
            unique,
            cardinality,
            is_component,
            no_history,
        }])?;

        added.pop().ok_or_else(|| {
            MesoError::Serialization("Expected net-new attribute from transact_schema_batch".into())
        })
    }

    /// Atomically validates and persists a batch of [`AttributeSpec`] definitions, returning only
    /// the net-new [`Attribute`]s added to the schema.
    ///
    /// Existing attributes with identical definitions (and duplicate identical specs within the
    /// same batch) are treated as idempotent no-ops without writing to the WAL or advancing
    /// `current_tx_id`. If any spec conflicts with the existing [`SchemaMap`] or with an earlier
    /// spec in `specs`, the entire batch is rejected before mutating memory or the WAL.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] on any conflicting re-definition, or
    /// [`MesoError::Io`] / [`MesoError::Serialization`] if allocator bounds or WAL persistence fail.
    pub fn transact_schema_batch(
        &mut self,
        specs: Vec<AttributeSpec>,
    ) -> Result<Vec<Arc<Attribute>>> {
        if specs.is_empty() {
            return Ok(Vec::new());
        }

        // --- PHASE 1: Atomic Pre-Validation & Intra-Batch Deduplication (Zero Mutation) ---
        let mut seen_in_batch: AHashMap<String, AttributeSpec> = AHashMap::new();
        let mut net_new: Vec<AttributeSpec> = Vec::new();

        for spec in specs {
            if self
                .schema
                .validate_attribute_full(
                    &spec.ident,
                    &spec.value_type,
                    spec.unique,
                    spec.cardinality,
                    spec.is_component,
                    spec.no_history,
                )?
                .is_some()
            {
                continue;
            }

            if let Some(prev_spec) = seen_in_batch.get(&spec.ident) {
                check_intra_batch_spec_compatibility(prev_spec, &spec)?;
                continue;
            }

            seen_in_batch.insert(spec.ident.clone(), spec.clone());
            net_new.push(spec);
        }

        if net_new.is_empty() {
            return Ok(Vec::new());
        }

        let count_u32 = u32::try_from(net_new.len())
            .map_err(|_| MesoError::Serialization("Schema batch size exceeds u32::MAX".into()))?;
        let start_attr_id = self.schema.next_attribute_id();
        let _end_attr_id = start_attr_id
            .checked_add(count_u32)
            .ok_or_else(|| MesoError::Serialization("AttributeId allocator overflow".into()))?;

        let start_tx_id = self.current_tx_id;
        let _end_tx_id = start_tx_id
            .checked_add(u64::from(count_u32))
            .ok_or_else(|| MesoError::Serialization("TxId allocator overflow".into()))?;

        // --- PHASE 2: Build Staged Attributes & Persist to WAL Before Mutating Memory ---
        let now = Self::current_unix_micros();
        let total_new = net_new.len();
        let mut staged: Vec<(u64, Attribute)> = Vec::with_capacity(total_new);

        for (idx, spec) in net_new.into_iter().enumerate() {
            let offset_u32 = u32::try_from(idx).map_err(|_| {
                MesoError::Serialization("Schema batch index exceeds u32::MAX".into())
            })?;
            let attr_id = start_attr_id + offset_u32;
            let tx_id = start_tx_id + u64::from(offset_u32);

            let attribute = Attribute {
                id: attr_id,
                ident: spec.ident,
                value_type: spec.value_type,
                is_unique: spec.unique != UniqueMode::None,
                unique: spec.unique,
                cardinality: spec.cardinality,
                is_component: spec.is_component,
                no_history: spec.no_history,
            };

            let mutation = SchemaMutation::AddAttribute {
                tx_id,
                timestamp: now,
                attribute: attribute.clone(),
            };

            let sync_mode = if idx + 1 == total_new {
                &self.config.storage.wal_sync_mode
            } else {
                &WalSyncMode::Background
            };

            self.wal
                .append_entry(&WalEntry::SchemaMutation(mutation), sync_mode)?;
            staged.push((tx_id, attribute));
        }

        // --- PHASE 3: Commit Staged Attributes to SchemaMap, SchemaTimeline & TxId ---
        let mut added_attrs = Vec::with_capacity(staged.len());
        for (tx_id, attribute) in staged {
            let arc_attr = self.schema.ingest_attribute_arc(attribute);
            self.timeline
                .append_version(tx_id, now, self.schema.clone());
            self.current_tx_id = tx_id + 1;
            added_attrs.push(arc_attr);
        }

        Ok(added_attrs)
    }

    fn apply_committed_datoms(&mut self, datoms: &[Datom]) -> Result<RecordBatch> {
        let mut tx_memtable = MemTable::new(datoms.len());

        for datom in datoms {
            if datom.e < u64::MAX && datom.e >= self.next_entity_id {
                self.next_entity_id = datom.e.saturating_add(1);
            }
            if let Value::Ref(r) = datom.v
                && r < u64::MAX
                && r >= self.next_entity_id
            {
                self.next_entity_id = r.saturating_add(1);
            }

            let attr_meta = self.schema.get_by_id(datom.a).ok_or_else(|| {
                MesoError::Serialization(format!(
                    "Missing schema metadata for attribute {}",
                    datom.a
                ))
            })?;
            let is_unique = attr_meta.is_unique();
            let is_many = attr_meta.cardinality == Cardinality::Many;

            if is_many {
                self.touched_many
                    .entry((datom.e, datom.a, datom.v.clone()))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                    .or_insert(datom.valid_from);
                if is_unique {
                    self.touched_unique
                        .entry((datom.a, datom.v.clone()))
                        .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                        .or_insert(datom.valid_from);
                }
                if datom.op {
                    self.indices.insert_many_with_unique(
                        datom.e,
                        datom.a,
                        datom.v.clone(),
                        is_unique,
                        datom.valid_from,
                    );
                } else {
                    self.indices.remove_many_with_unique(
                        datom.e,
                        datom.a,
                        datom.v.clone(),
                        is_unique,
                        datom.valid_from,
                    );
                }
            } else {
                self.touched_one
                    .entry((datom.e, datom.a))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                    .or_insert(datom.valid_from);
                if is_unique {
                    self.touched_unique
                        .entry((datom.a, datom.v.clone()))
                        .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                        .or_insert(datom.valid_from);
                }
                if datom.op {
                    self.indices.insert(
                        datom.e,
                        datom.a,
                        datom.v.clone(),
                        is_unique,
                        datom.valid_from,
                    );
                } else {
                    self.indices
                        .remove(datom.e, datom.a, &datom.v, is_unique, datom.valid_from);
                }
            }

            tx_memtable.append(datom.clone());
        }

        tx_memtable.finish()
    }

    /// Plans, validates, WAL-persists, and commits `ops` atomically at transaction timestamp `now`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::InvalidQuery`], [`MesoError::TypeMismatch`],
    /// [`MesoError::UniqueConstraintViolation`], [`MesoError::UndefinedAttribute`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] if planning,
    /// WAL persistence, or Arrow batch construction fails.
    pub fn execute_ops(&mut self, ops: Vec<TxOp>, now: i64) -> Result<TxReport> {
        if ops.is_empty() {
            let empty_batch = MemTable::new(0).finish()?;
            return Ok(TxReport {
                tx_id: self.current_tx_id,
                timestamp: now,
                datoms_written: 0,
                batch: empty_batch,
                tempids: AHashMap::new(),
            });
        }

        self.ensure_hydrated()?;
        let tx_id = self.current_tx_id;
        let ctx = TxPlanContext {
            allow_jit_schema: self.config.storage.allow_jit_schema,
            tx_id,
            now,
            start_next_entity_id: self.next_entity_id,
        };
        let planned = plan_ops(self, &self.schema, ctx, ops)?;

        // --- PHASE 2: WAL Persistence (JIT Schema Mutations + DataBatch) ---
        for attr in &planned.new_jit_attrs {
            let mutation = SchemaMutation::AddAttribute {
                tx_id,
                timestamp: now,
                attribute: (**attr).clone(),
            };
            self.wal.append_entry(
                &WalEntry::SchemaMutation(mutation),
                &self.config.storage.wal_sync_mode,
            )?;
        }

        if !planned.datoms.is_empty() {
            self.wal.append_entry(
                &WalEntry::DataBatch(planned.datoms.clone()),
                &self.config.storage.wal_sync_mode,
            )?;
        }

        // --- PHASE 3: Commit Schema, Entity ID Allocator, Indices & Arrow Batch ---
        if !planned.new_jit_attrs.is_empty() {
            for attr in &planned.new_jit_attrs {
                self.schema.ingest_attribute((**attr).clone());
            }
            self.timeline
                .append_version(tx_id, now, self.schema.clone());
        }

        self.next_entity_id = self.next_entity_id.max(planned.next_entity_id);
        let batch = self.apply_committed_datoms(&planned.datoms)?;
        if !planned.datoms.is_empty() || !planned.new_jit_attrs.is_empty() {
            self.current_tx_id += 1;
        }

        Ok(TxReport {
            tx_id,
            timestamp: now,
            datoms_written: planned.datoms.len(),
            batch,
            tempids: planned.tempids,
        })
    }

    fn execute(&mut self, facts: Vec<Fact>, now: i64) -> Result<TxReport> {
        if facts.is_empty() {
            let empty_batch = MemTable::new(0).finish()?;
            return Ok(TxReport {
                tx_id: self.current_tx_id,
                timestamp: now,
                datoms_written: 0,
                batch: empty_batch,
                tempids: AHashMap::new(),
            });
        }

        self.ensure_hydrated()?;
        let tx_id = self.current_tx_id;
        let mut pending_datoms = Vec::with_capacity(facts.len() * 2);
        let mut batch_uniques = HashSet::new();

        // --- PHASE 1: Validation & Bitemporal Resolution ---
        for mut fact in facts {
            let resolved_valid_time = fact.valid_time.unwrap_or(now);

            // Reified Transactions: Entity ID 0 points to current transaction
            if fact.e == 0 {
                fact.e = tx_id;
            }

            let attr_id = if let Some(id) = self.schema.get_id(&fact.ident) {
                id
            } else if self.config.storage.allow_jit_schema {
                let inferred_type = infer_value_type(&fact.v);
                let new_attr = self.schema.add_attribute(&fact.ident, inferred_type, false);

                let mutation = SchemaMutation::AddAttribute {
                    tx_id,
                    timestamp: now,
                    attribute: (*new_attr).clone(),
                };

                self.wal.append_entry(
                    &WalEntry::SchemaMutation(mutation),
                    &self.config.storage.wal_sync_mode,
                )?;
                self.timeline
                    .append_version(tx_id, now, self.schema.clone());

                new_attr.id
            } else {
                return Err(MesoError::Serialization(format!(
                    "Unknown attribute: {}",
                    fact.ident
                )));
            };

            // JIT Type Coercion
            if let Some(attr) = self.schema.get_by_id(attr_id)
                && attr.value_type == ValueType::Ref
                && let Value::Int64(i) = fact.v
            {
                if i < 0 {
                    return Err(MesoError::TypeMismatch {
                        expected: ValueType::Ref,
                        found: Value::Int64(i),
                    });
                }
                fact.v = Value::Ref(i.cast_unsigned());
            }

            self.schema.validate_value(&fact.ident, &fact.v)?;
            let attr_meta = self.schema.get_by_id(attr_id).ok_or_else(|| {
                MesoError::Serialization(format!("Missing schema metadata for attribute {attr_id}"))
            })?;
            let is_unique = attr_meta.is_unique();
            let is_many = attr_meta.cardinality == Cardinality::Many;

            // --- CAS VALIDATION ---
            if let Some(expected_v) = &fact.cas_old_v {
                let current_v = self.resolve_current_value(fact.e, attr_id, resolved_valid_time)?;
                let current_matches = if is_many {
                    self.resolve_has_many(fact.e, attr_id, expected_v, resolved_valid_time)?
                } else {
                    current_v.as_ref() == Some(expected_v)
                };

                if !current_matches {
                    return Err(MesoError::Serialization(format!(
                        "CAS conflict for entity {} attribute '{}': expected {:?}, found {:?}",
                        fact.e, fact.ident, expected_v, current_v
                    )));
                }
            }

            if fact.op {
                // --- UNIQUE CONSTRAINT VALIDATION ---
                if is_unique {
                    let key = (attr_id, fact.v.clone());

                    if let Some(owner) =
                        self.resolve_unique_owner(attr_id, &fact.v, resolved_valid_time)?
                        && owner != fact.e
                    {
                        return Err(MesoError::UniqueConstraintViolation {
                            attr: fact.ident,
                            value: fact.v.to_string(),
                            owner,
                        });
                    }
                    if let Some(future_owner) = self.indices.get_future_unique_conflict(
                        attr_id,
                        &fact.v,
                        fact.e,
                        resolved_valid_time,
                    ) {
                        return Err(MesoError::UniqueConstraintViolation {
                            attr: fact.ident,
                            value: fact.v.to_string(),
                            owner: future_owner,
                        });
                    }

                    if !batch_uniques.insert(key) {
                        return Err(MesoError::Serialization(format!(
                            "Duplicate unique in batch: {}",
                            fact.ident
                        )));
                    }
                }

                if is_many {
                    if self.resolve_has_many(fact.e, attr_id, &fact.v, resolved_valid_time)? {
                        continue;
                    }
                } else if let Some(existing_v) =
                    self.resolve_current_value(fact.e, attr_id, resolved_valid_time)?
                {
                    if existing_v == fact.v {
                        continue;
                    }
                    pending_datoms.push(Datom::retract(
                        fact.e,
                        attr_id,
                        existing_v,
                        tx_id,
                        now,
                        resolved_valid_time,
                    ));
                }

                pending_datoms.push(Datom::assert(
                    fact.e,
                    attr_id,
                    fact.v,
                    tx_id,
                    now,
                    resolved_valid_time,
                ));
            } else if is_many {
                if self.resolve_has_many(fact.e, attr_id, &fact.v, resolved_valid_time)? {
                    pending_datoms.push(Datom::retract(
                        fact.e,
                        attr_id,
                        fact.v,
                        tx_id,
                        now,
                        resolved_valid_time,
                    ));
                }
            } else if let Some(existing_v) =
                self.resolve_current_value(fact.e, attr_id, resolved_valid_time)?
                && existing_v == fact.v
            {
                pending_datoms.push(Datom::retract(
                    fact.e,
                    attr_id,
                    fact.v,
                    tx_id,
                    now,
                    resolved_valid_time,
                ));
            }
        }

        // --- PHASE 2: WAL Persistence ---
        self.wal.append_entry(
            &WalEntry::DataBatch(pending_datoms.clone()),
            &self.config.storage.wal_sync_mode,
        )?;

        // --- PHASE 3: Build Arrow Batch & Maintain Validation Index ---
        let batch = self.apply_committed_datoms(&pending_datoms)?;
        self.current_tx_id += 1;

        Ok(TxReport {
            tx_id,
            timestamp: now,
            datoms_written: pending_datoms.len(),
            batch,
            tempids: AHashMap::new(),
        })
    }
}
