// mesodb-core/src/transactor.rs

use ahash::AHashMap;
use arrow::record_batch::RecordBatch;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;

use crate::{
    bitmap::hash_value,
    btree::{AvetSnapshot, EavtSnapshot},
    config::Config,
    datom::Datom,
    error::MesoError,
    index::IndexManager,
    memtable::MemTable,
    overlay::NowVtTracker,
    schema::{Attribute, Cardinality, SchemaMap, SchemaMutation, SchemaTimeline, ValueType},
    storage::{DatomRow, read_parquet_with_sidecar},
    types::{AttributeId, EntityId, Result, Value},
    wal::{Wal, WalEntry},
};

#[cfg(test)]
#[path = "transactor_tests.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq)]
pub struct Fact {
    pub e: EntityId,
    pub ident: String,
    pub v: Value,
    pub op: bool,
    pub cas_old_v: Option<Value>,
    pub valid_time: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct TxReport {
    pub tx_id: u64,
    pub timestamp: i64,
    pub datoms_written: usize,
    pub batch: RecordBatch,
}

pub struct Transactor {
    pub config: Config,
    pub wal: Wal,
    pub schema: SchemaMap,
    pub timeline: SchemaTimeline,
    pub indices: IndexManager,
    pub current_tx_id: u64,
    pub persisted_eavt: Option<Arc<EavtSnapshot>>,
    pub persisted_avet: Option<Arc<AvetSnapshot>>,
    pub persisted_now_vt: Option<Arc<NowVtTracker>>,
    /// Earliest `valid_from` recorded in `self.indices` for each `(e, a)` since startup.
    /// Allows distinguishing an in-memory retraction (`None`) from an untouched disk key.
    touched_one: AHashMap<(EntityId, AttributeId), i64>,
    /// Earliest `valid_from` recorded in `self.indices` for each `(e, a, v)` (`Cardinality::Many`).
    touched_many: AHashMap<(EntityId, AttributeId, Value), i64>,
    /// Earliest `valid_from` recorded in `self.indices` for each unique `(a, v)`.
    touched_unique: AHashMap<(AttributeId, Value), i64>,
}

impl Transactor {
    pub fn new<P: AsRef<Path>>(
        wal_path: P,
        schema: SchemaMap,
        config: Config,
    ) -> Result<(Self, RecordBatch)> {
        Self::new_with_persisted_tx(wal_path, schema, config, 0, None, None)
    }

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

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_persisted_parquet<P: AsRef<Path>>(
        wal_path: P,
        mut schema: SchemaMap,
        config: Config,
        max_persisted_tx_id: u64,
        persisted_eavt: Option<Arc<EavtSnapshot>>,
        persisted_avet: Option<Arc<AvetSnapshot>>,
        compacted_files: &[PathBuf],
        volatile_files: &[PathBuf],
    ) -> Result<(Self, RecordBatch)> {
        let mut wal = Wal::open(wal_path)?;
        let mut indices = IndexManager::new();
        let mut current_tx_id = max_persisted_tx_id.saturating_add(1).max(1);
        let mut timeline = SchemaTimeline::new();
        let mut touched_one: AHashMap<(EntityId, AttributeId), i64> = AHashMap::new();
        let mut touched_many: AHashMap<(EntityId, AttributeId, Value), i64> = AHashMap::new();
        let mut touched_unique: AHashMap<(AttributeId, Value), i64> = AHashMap::new();

        timeline.append_version(0, 0, schema.clone());

        // 1. Recover WAL schema mutations first so `schema` is complete before Parquet hydration,
        //    and stage unpersisted WAL datoms (`t > max_persisted_tx_id`) for replay after Parquet.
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
                        if datom.t >= current_tx_id {
                            current_tx_id = datom.t + 1;
                        }
                        if datom.t > max_persisted_tx_id {
                            pending_wal_datoms.push(datom);
                        }
                    }
                }
            }
        }

        let mut apply_event = |e: EntityId, a: AttributeId, v: Value, op: bool, valid_from: i64| {
            let Some(attr) = schema.get_by_id(a) else {
                return;
            };
            let is_unique = attr.is_unique();
            if attr.cardinality == Cardinality::Many {
                touched_many
                    .entry((e, a, v.clone()))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(valid_from))
                    .or_insert(valid_from);
                if op {
                    indices.insert_many(e, a, v, valid_from);
                } else {
                    indices.remove_many(e, a, v, valid_from);
                }
            } else {
                touched_one
                    .entry((e, a))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(valid_from))
                    .or_insert(valid_from);
                if is_unique {
                    touched_unique
                        .entry((a, v.clone()))
                        .and_modify(|min_vt| *min_vt = (*min_vt).min(valid_from))
                        .or_insert(valid_from);
                }
                if op {
                    indices.insert(e, a, v, is_unique, valid_from);
                } else {
                    indices.remove(e, a, &v, is_unique, valid_from);
                }
            }
        };

        // 2. Hydrate compacted + volatile Parquet files in exact `(t, op, valid_from)` commit order.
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
                && let Ok(tx_id) = stem.parse::<u64>()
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
                apply_event(e, a, v, op, valid_from);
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

        // Sort persisted_rows in exact commit order with 3-phase same-tx tie-breaking:
        let asserted_same_tx: HashSet<(EntityId, AttributeId, i64, u64)> = persisted_rows
            .iter()
            .filter(|r| r.op)
            .map(|r| (r.e, r.a, r.valid_from, r.t))
            .collect();
        let mut same_tx_cancels: HashSet<(EntityId, AttributeId, i64, u64, Value)> = HashSet::new();
        for r in &persisted_rows {
            if !r.op
                && asserted_same_tx.contains(&(r.e, r.a, r.valid_from, r.t))
                && persisted_rows.iter().any(|a| {
                    a.op && a.e == r.e
                        && a.a == r.a
                        && a.valid_from == r.valid_from
                        && a.t == r.t
                        && a.v == r.v
                })
            {
                same_tx_cancels.insert((r.e, r.a, r.valid_from, r.t, r.v.clone()));
            }
        }
        persisted_rows.sort_unstable_by(|lhs, rhs| {
            let l_phase: u8 = if lhs.op {
                1
            } else if !same_tx_cancels.is_empty()
                && same_tx_cancels.contains(&(lhs.e, lhs.a, lhs.valid_from, lhs.t, lhs.v.clone()))
            {
                2
            } else {
                0
            };
            let r_phase: u8 = if rhs.op {
                1
            } else if !same_tx_cancels.is_empty()
                && same_tx_cancels.contains(&(rhs.e, rhs.a, rhs.valid_from, rhs.t, rhs.v.clone()))
            {
                2
            } else {
                0
            };
            (lhs.t, l_phase, lhs.valid_from, &lhs.v).cmp(&(rhs.t, r_phase, rhs.valid_from, &rhs.v))
        });
        persisted_rows.dedup_by(|dup, kept| {
            kept.e == dup.e
                && kept.a == dup.a
                && kept.v == dup.v
                && kept.t == dup.t
                && kept.op == dup.op
                && kept.valid_from == dup.valid_from
        });
        for row in persisted_rows {
            apply_event(row.e, row.a, row.v, row.op, row.valid_from);
        }

        // 4. Replay unpersisted WAL datoms into both `indices` and `recovery_memtable`.
        let mut recovery_memtable = MemTable::new(pending_wal_datoms.len().max(10_000));
        for datom in pending_wal_datoms {
            apply_event(
                datom.e,
                datom.a,
                datom.v.clone(),
                datom.op,
                datom.valid_from,
            );
            recovery_memtable.append(datom);
        }

        let recovered_batch = recovery_memtable.finish()?;

        Ok((
            Self {
                config,
                wal,
                schema,
                timeline,
                indices,
                current_tx_id,
                persisted_eavt,
                persisted_avet,
                persisted_now_vt: None,
                touched_one,
                touched_many,
                touched_unique,
            },
            recovered_batch,
        ))
    }

    pub fn take_sync_rx(&mut self) -> Option<oneshot::Receiver<()>> {
        self.wal.take_last_sync_rx()
    }

    /// Resolves the active `Cardinality::One` value for `(e, a)` at `valid_time`,
    /// checking in-memory `indices` first (unless superseded by a newer persisted
    /// `disk_vt <= valid_time`) and falling back to `EavtSnapshot` on disk.
    pub fn resolve_current_value(
        &self,
        e: EntityId,
        a: AttributeId,
        valid_time: i64,
    ) -> Result<Option<Value>> {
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
                return Ok(mem_opt_v.clone());
            }
        }

        if disk_vt.is_some_and(|d_vt| d_vt > valid_time) {
            return Ok(None);
        }
        if let Some(ref eavt) = self.persisted_eavt {
            return eavt.get_one(e, a);
        }
        Ok(None)
    }

    /// Resolves the current owner of a unique `(a, v)` at `valid_time`, checking
    /// in-memory `indices` first and falling back to the persisted `AvetSnapshot`.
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

    /// Resolves whether `(e, a, v)` is currently asserted for a `Cardinality::Many`
    /// attribute at `valid_time`, checking in-memory `indices` first (unless superseded
    /// by a newer persisted `disk_vt <= valid_time`) and falling back to `EavtSnapshot`.
    pub fn resolve_has_many(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<bool> {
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
                return Ok(mem_opt_present.is_some());
            }
        }

        if disk_vt.is_some_and(|d_vt| d_vt > valid_time) {
            return Ok(false);
        }
        if let Some(ref eavt) = self.persisted_eavt {
            let disk_vals = eavt.get_many(e, a)?;
            return Ok(disk_vals.iter().any(|dv| dv == v));
        }
        Ok(false)
    }

    pub fn transact(&mut self, facts: Vec<Fact>) -> Result<TxReport> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64;
        self.execute(facts, now)
    }

    pub fn transact_at(&mut self, facts: Vec<Fact>, tx_time: i64) -> Result<TxReport> {
        self.execute(facts, tx_time)
    }

    pub fn transact_schema(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
    ) -> Result<Arc<Attribute>> {
        self.transact_schema_with_cardinality(ident, value_type, is_unique, Cardinality::One)
    }

    pub fn transact_schema_with_cardinality(
        &mut self,
        ident: &str,
        value_type: ValueType,
        is_unique: bool,
        cardinality: Cardinality,
    ) -> Result<Arc<Attribute>> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64;
        let tx_id = self.current_tx_id;
        self.current_tx_id += 1;

        let attr =
            self.schema
                .add_attribute_with_cardinality(ident, value_type, is_unique, cardinality);

        let mutation = SchemaMutation::AddAttribute {
            tx_id,
            timestamp: now,
            attribute: (*attr).clone(),
        };

        self.wal.append_entry(
            &WalEntry::SchemaMutation(mutation),
            &self.config.storage.wal_sync_mode,
        )?;
        self.timeline
            .append_version(tx_id, now, self.schema.clone());

        Ok(attr)
    }

    fn execute(&mut self, facts: Vec<Fact>, now: i64) -> Result<TxReport> {
        if facts.is_empty() {
            let empty_batch = MemTable::new(0).finish()?;
            return Ok(TxReport {
                tx_id: self.current_tx_id,
                timestamp: now,
                datoms_written: 0,
                batch: empty_batch,
            });
        }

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
                let inferred_type = match fact.v {
                    Value::Boolean(_) => ValueType::Boolean,
                    Value::Int64(_) => ValueType::Int64,
                    Value::Float64(_) => ValueType::Float64,
                    Value::String(_) => ValueType::String,
                    Value::Ref(_) => ValueType::Ref,
                    Value::Timestamp(_) => ValueType::Timestamp,
                    Value::Uuid(_) => ValueType::Uuid,
                    Value::Keyword(_) => ValueType::Keyword,
                    Value::Decimal { .. } => ValueType::Decimal,
                    Value::Bytes(_) => ValueType::Bytes,
                };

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
                fact.v = Value::Ref(i as u64);
            }

            self.schema.validate_value(&fact.ident, &fact.v)?;
            let attr_meta = self.schema.get_by_id(attr_id).unwrap();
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
                    if existing_v != fact.v {
                        pending_datoms.push(Datom::retract(
                            fact.e,
                            attr_id,
                            existing_v,
                            tx_id,
                            now,
                            resolved_valid_time,
                        ));
                    } else {
                        continue;
                    }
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
        let mut tx_memtable = MemTable::new(pending_datoms.len());

        for datom in &pending_datoms {
            let attr_meta = self.schema.get_by_id(datom.a).unwrap();
            let is_unique = attr_meta.is_unique();
            let is_many = attr_meta.cardinality == Cardinality::Many;

            if is_many {
                self.touched_many
                    .entry((datom.e, datom.a, datom.v.clone()))
                    .and_modify(|min_vt| *min_vt = (*min_vt).min(datom.valid_from))
                    .or_insert(datom.valid_from);
                if datom.op {
                    self.indices
                        .insert_many(datom.e, datom.a, datom.v.clone(), datom.valid_from);
                } else {
                    self.indices
                        .remove_many(datom.e, datom.a, datom.v.clone(), datom.valid_from);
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

        let batch = tx_memtable.finish()?;
        self.current_tx_id += 1;

        Ok(TxReport {
            tx_id,
            timestamp: now,
            datoms_written: pending_datoms.len(),
            batch,
        })
    }
}
