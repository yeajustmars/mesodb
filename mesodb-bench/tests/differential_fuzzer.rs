// mesodb-bench/tests/differential_fuzzer.rs

use proptest::prelude::*;
use serde_json::Value as JsonValue;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::OpenOptions,
    io::Write,
    path::Path,
};
use tempfile::tempdir;

use mesodb_core::{
    config::Config,
    db::{MesoDb, QueryOptions, SpeculativeDb},
    schema::{Cardinality, SchemaMap, UniqueMode, ValueType},
    transactor::{EntityRef, Fact, MIN_AUTO_ENTITY_ID, TxOp, TxValue},
    types::Value,
};

// =========================================================================
// 1. Fixed High-Collision Fuzz Schema & Keyspace
// =========================================================================

const ENTITY_IDS: [u64; 6] = [1, 2, 3, 4, 5, 6];

/// Deliberately includes strings crossing the 22-byte SSO / overflow boundary.
const STR_POOL: [&str; 5] = [
    "a",
    "b",
    "c",
    "long_string_exceeding_22_byte_sso_cap_1",
    "long_string_exceeding_22_byte_sso_cap_2",
];

/// Compact score values spanning `-50..=50` so overwrites, retractions, and CAS
/// operations collide frequently while hitting boundary and negative values.
const SCORE_POOL: [i64; 9] = [-50, -25, -10, -1, 0, 1, 10, 25, 50];

/// Discrete valid-time grid kept below monotonic `tx_time` (1000, 1100, ...)
/// to heavily exercise valid-time vs. transaction-time divergence.
const VALID_TIME_GRID: [i64; 5] = [100, 200, 300, 400, 500];

const QUERY_VALID_AT_GRID: [i64; 13] = [
    50, 100, 150, 200, 250, 300, 350, 400, 450, 500, 600, 1500, 5000,
];

const ONE_ATTRS: [&str; 4] = [":u/name", ":u/email", ":u/score", ":u/parent"];

const ALL_ATTRS: [(&str, ValueType); 6] = [
    (":u/name", ValueType::String),
    (":u/email", ValueType::String),
    (":u/score", ValueType::Int64),
    (":u/tag", ValueType::String),
    (":u/parent", ValueType::Ref),
    (":u/handle", ValueType::String),
];

fn build_fuzz_schema() -> SchemaMap {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":u/name", ValueType::String, false);
    schema.add_attribute(":u/email", ValueType::String, true);
    schema.add_attribute(":u/score", ValueType::Int64, false);
    schema.add_attribute_with_cardinality(":u/tag", ValueType::String, false, Cardinality::Many);
    schema.add_attribute(":u/parent", ValueType::Ref, false);
    schema.add_attribute_full(
        ":u/handle",
        ValueType::String,
        UniqueMode::Identity,
        Cardinality::One,
        false,
        false,
    );
    schema
}

fn fuzz_proptest_config() -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(32);
    ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

// =========================================================================
// 2. Pure In-Memory Reference Oracle (First Principles, Zero Shared Logic)
// =========================================================================

#[derive(Debug, Clone)]
struct RefAttrMeta {
    value_type: ValueType,
    cardinality: Cardinality,
    unique: UniqueMode,
}

impl RefAttrMeta {
    fn is_unique(&self) -> bool {
        self.unique != UniqueMode::None
    }
}

#[derive(Debug, Clone)]
struct RefEvent {
    e: u64,
    ident: String,
    v: Value,
    tx_id: u64,
    tx_time: i64,
    op: bool,
    valid_from: i64,
}

#[derive(Debug, Clone)]
struct ReferenceDb {
    schema: BTreeMap<String, RefAttrMeta>,
    events: Vec<RefEvent>,
    next_tx_id: u64,
    next_entity_id: u64,
}

impl ReferenceDb {
    fn new() -> Self {
        let mut schema = BTreeMap::new();
        schema.insert(
            ":u/name".to_string(),
            RefAttrMeta {
                value_type: ValueType::String,
                cardinality: Cardinality::One,
                unique: UniqueMode::None,
            },
        );
        schema.insert(
            ":u/email".to_string(),
            RefAttrMeta {
                value_type: ValueType::String,
                cardinality: Cardinality::One,
                unique: UniqueMode::Value,
            },
        );
        schema.insert(
            ":u/score".to_string(),
            RefAttrMeta {
                value_type: ValueType::Int64,
                cardinality: Cardinality::One,
                unique: UniqueMode::None,
            },
        );
        schema.insert(
            ":u/tag".to_string(),
            RefAttrMeta {
                value_type: ValueType::String,
                cardinality: Cardinality::Many,
                unique: UniqueMode::None,
            },
        );
        schema.insert(
            ":u/parent".to_string(),
            RefAttrMeta {
                value_type: ValueType::Ref,
                cardinality: Cardinality::One,
                unique: UniqueMode::None,
            },
        );
        schema.insert(
            ":u/handle".to_string(),
            RefAttrMeta {
                value_type: ValueType::String,
                cardinality: Cardinality::One,
                unique: UniqueMode::Identity,
            },
        );

        Self {
            schema,
            events: Vec::new(),
            next_tx_id: 1,
            next_entity_id: MIN_AUTO_ENTITY_ID,
        }
    }

    /// Mirrors `MesoDb::open`'s `current_tx_id` and `next_entity_id` restoration after reopen.
    fn on_reopen(&mut self) {
        self.next_tx_id = self
            .events
            .iter()
            .map(|ev| ev.tx_id)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let max_seen_e = self
            .events
            .iter()
            .map(|ev| match ev.v {
                Value::Ref(r) => ev.e.max(r),
                _ => ev.e,
            })
            .max()
            .unwrap_or(0);
        self.next_entity_id = MIN_AUTO_ENTITY_ID.max(max_seen_e.saturating_add(1));
    }

    fn known_entity_ids(&self) -> BTreeSet<u64> {
        let mut ids: BTreeSet<u64> = ENTITY_IDS.into_iter().collect();
        for ev in &self.events {
            ids.insert(ev.e);
            if let Value::Ref(r) = ev.v {
                ids.insert(r);
            }
        }
        ids
    }

    fn value_matches_type(v: &Value, expected: &ValueType) -> bool {
        matches!(
            (expected, v),
            (ValueType::Boolean, Value::Boolean(_))
                | (ValueType::Int64, Value::Int64(_))
                | (ValueType::Float64, Value::Float64(_))
                | (ValueType::String, Value::String(_))
                | (ValueType::Ref, Value::Ref(_))
                | (ValueType::Timestamp, Value::Timestamp(_))
                | (ValueType::Uuid, Value::Uuid(_))
                | (ValueType::Keyword, Value::Keyword(_))
                | (ValueType::Decimal, Value::Decimal { .. })
                | (ValueType::Bytes, Value::Bytes(_))
        )
    }

    fn resolve_one_at(
        &self,
        e: u64,
        ident: &str,
        valid_at: i64,
        as_of_tx: Option<u64>,
    ) -> Option<Value> {
        let max_tx = as_of_tx.unwrap_or(u64::MAX);
        let mut group: Vec<&RefEvent> = self
            .events
            .iter()
            .filter(|ev| {
                ev.e == e && ev.ident == ident && ev.tx_id <= max_tx && ev.valid_from <= valid_at
            })
            .collect();
        group.sort_by_key(|ev| (ev.valid_from, ev.tx_id, ev.op));
        group
            .last()
            .and_then(|ev| if ev.op { Some(ev.v.clone()) } else { None })
    }

    fn has_many_at(
        &self,
        e: u64,
        ident: &str,
        v: &Value,
        valid_at: i64,
        as_of_tx: Option<u64>,
    ) -> bool {
        let max_tx = as_of_tx.unwrap_or(u64::MAX);
        let mut group: Vec<&RefEvent> = self
            .events
            .iter()
            .filter(|ev| {
                ev.e == e
                    && ev.ident == ident
                    && &ev.v == v
                    && ev.tx_id <= max_tx
                    && ev.valid_from <= valid_at
            })
            .collect();
        group.sort_by_key(|ev| (ev.valid_from, ev.tx_id, ev.op));
        group.last().is_some_and(|ev| ev.op)
    }

    /// Exact `WITHOUT OVERLAPS` uniqueness check over `[vt, end_vt)`, where `end_vt`
    /// is the earliest strictly-later event on `(e, ident)` (or `i64::MAX`).
    fn has_unique_overlap(&self, e: u64, ident: &str, v: &Value, vt: i64) -> bool {
        let end_vt = self
            .events
            .iter()
            .filter(|ev| ev.e == e && ev.ident == ident && ev.valid_from > vt)
            .map(|ev| ev.valid_from)
            .min()
            .unwrap_or(i64::MAX);

        let mut other_entities: BTreeSet<u64> = BTreeSet::new();
        let mut check_times: BTreeSet<i64> = BTreeSet::new();
        check_times.insert(vt);

        for ev in &self.events {
            if ev.ident == ident && ev.e != e {
                other_entities.insert(ev.e);
                if ev.valid_from > vt && ev.valid_from < end_vt {
                    check_times.insert(ev.valid_from);
                }
            }
        }

        for other in other_entities {
            for &t in &check_times {
                if self.resolve_one_at(other, ident, t, None).as_ref() == Some(v) {
                    return true;
                }
            }
        }
        false
    }

    fn apply_tx(&mut self, facts: &[Fact], tx_time: i64) -> Result<u64, ()> {
        if facts.is_empty() {
            return Ok(self.next_tx_id);
        }

        let tx_id = self.next_tx_id;
        let mut pending: Vec<RefEvent> = Vec::new();
        let mut batch_uniques: HashSet<(String, Value)> = HashSet::new();

        for fact in facts {
            let meta = self.schema.get(&fact.ident).ok_or(())?;
            if !Self::value_matches_type(&fact.v, &meta.value_type) {
                return Err(());
            }

            let vt = fact.valid_time.unwrap_or(tx_time);

            // 1. Validate CAS at `valid_time`
            if let Some(expected_v) = &fact.cas_old_v {
                let matches = match meta.cardinality {
                    Cardinality::One => {
                        self.resolve_one_at(fact.e, &fact.ident, vt, None).as_ref()
                            == Some(expected_v)
                    }
                    Cardinality::Many => {
                        self.has_many_at(fact.e, &fact.ident, expected_v, vt, None)
                    }
                };
                if !matches {
                    return Err(());
                }
            }

            // 2. Validate uniqueness & compute atomic datom mutations
            if fact.op {
                if meta.is_unique() {
                    if self.has_unique_overlap(fact.e, &fact.ident, &fact.v, vt) {
                        return Err(());
                    }
                    if !batch_uniques.insert((fact.ident.clone(), fact.v.clone())) {
                        return Err(());
                    }
                }

                match meta.cardinality {
                    Cardinality::Many => {
                        if self.has_many_at(fact.e, &fact.ident, &fact.v, vt, None) {
                            continue;
                        }
                        pending.push(RefEvent {
                            e: fact.e,
                            ident: fact.ident.clone(),
                            v: fact.v.clone(),
                            tx_id,
                            tx_time,
                            op: true,
                            valid_from: vt,
                        });
                    }
                    Cardinality::One => {
                        if let Some(existing_v) = self.resolve_one_at(fact.e, &fact.ident, vt, None)
                        {
                            if existing_v == fact.v {
                                continue;
                            }
                            pending.push(RefEvent {
                                e: fact.e,
                                ident: fact.ident.clone(),
                                v: existing_v,
                                tx_id,
                                tx_time,
                                op: false,
                                valid_from: vt,
                            });
                        }
                        pending.push(RefEvent {
                            e: fact.e,
                            ident: fact.ident.clone(),
                            v: fact.v.clone(),
                            tx_id,
                            tx_time,
                            op: true,
                            valid_from: vt,
                        });
                    }
                }
            } else {
                match meta.cardinality {
                    Cardinality::Many => {
                        if self.has_many_at(fact.e, &fact.ident, &fact.v, vt, None) {
                            pending.push(RefEvent {
                                e: fact.e,
                                ident: fact.ident.clone(),
                                v: fact.v.clone(),
                                tx_id,
                                tx_time,
                                op: false,
                                valid_from: vt,
                            });
                        }
                    }
                    Cardinality::One => {
                        if let Some(existing_v) = self.resolve_one_at(fact.e, &fact.ident, vt, None)
                            && existing_v == fact.v
                        {
                            pending.push(RefEvent {
                                e: fact.e,
                                ident: fact.ident.clone(),
                                v: fact.v.clone(),
                                tx_id,
                                tx_time,
                                op: false,
                                valid_from: vt,
                            });
                        }
                    }
                }
            }
        }

        // Atomic commit: events are only appended if every fact in the batch succeeded.
        for ev in &pending {
            if ev.e < u64::MAX && ev.e >= self.next_entity_id {
                self.next_entity_id = ev.e.saturating_add(1);
            }
            if let Value::Ref(r) = ev.v
                && r < u64::MAX
                && r >= self.next_entity_id
            {
                self.next_entity_id = r.saturating_add(1);
            }
        }
        self.events.extend(pending);
        self.next_tx_id += 1;
        Ok(tx_id)
    }

    fn resolve_unique_owner_at(&self, ident: &str, v: &Value, vt: i64) -> Option<u64> {
        let meta = self.schema.get(ident)?;
        let entities: BTreeSet<u64> = self
            .events
            .iter()
            .filter(|ev| ev.ident == ident)
            .map(|ev| ev.e)
            .collect();
        for e in entities {
            let matches = match meta.cardinality {
                Cardinality::One => self.resolve_one_at(e, ident, vt, None).as_ref() == Some(v),
                Cardinality::Many => self.has_many_at(e, ident, v, vt, None),
            };
            if matches {
                return Some(e);
            }
        }
        None
    }

    /// Two-pass atomic oracle for `Transactor::execute_ops` / `MesoDb::with_at`.
    fn apply_ops(&mut self, ops: &[TxOp], tx_time: i64) -> Result<(u64, HashMap<String, u64>), ()> {
        if ops.is_empty() {
            return Ok((self.next_tx_id, HashMap::new()));
        }

        let tx_id = self.next_tx_id;
        let mut lookup_cache: HashMap<(String, Value, i64), u64> = HashMap::new();
        let mut tempid_map: HashMap<String, u64> = HashMap::new();
        let mut local_next_e = self.next_entity_id.max(MIN_AUTO_ENTITY_ID);

        let resolve_lookup = |this: &Self,
                              attr: &str,
                              val: &Value,
                              vt: i64,
                              cache: &mut HashMap<(String, Value, i64), u64>|
         -> Result<u64, ()> {
            let key = (attr.to_string(), val.clone(), vt);
            if let Some(&id) = cache.get(&key) {
                return Ok(id);
            }
            let meta = this.schema.get(attr).ok_or(())?;
            if !meta.is_unique() || !Self::value_matches_type(val, &meta.value_type) {
                return Err(());
            }
            let owner = this.resolve_unique_owner_at(attr, val, vt).ok_or(())?;
            cache.insert(key, owner);
            Ok(owner)
        };

        // Pass 1A: Resolve LookupRefs
        for op in ops {
            let op_vt = match op {
                TxOp::Add { valid_time, .. }
                | TxOp::Retract { valid_time, .. }
                | TxOp::Cas { valid_time, .. }
                | TxOp::RetractEntity { valid_time, .. } => valid_time.unwrap_or(tx_time),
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
                resolve_lookup(self, attr, val, op_vt, &mut lookup_cache)?;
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
                resolve_lookup(self, attr, val, op_vt, &mut lookup_cache)?;
            }
        }

        // Pass 1B: `:db.unique/identity` Upsert Discovery for TempIDs
        for op in ops {
            if let TxOp::Add {
                e: EntityRef::TempId(tid),
                ident,
                v,
                valid_time,
            } = op
                && let Some(meta) = self.schema.get(ident)
                && meta.unique == UniqueMode::Identity
            {
                let op_vt = valid_time.unwrap_or(tx_time);
                let candidate_val = match v {
                    TxValue::Literal(val) => Some(val.clone()),
                    TxValue::Ref(EntityRef::Id(id)) => {
                        Some(Value::Ref(if *id == 0 { tx_id } else { *id }))
                    }
                    TxValue::Ref(EntityRef::LookupRef(la, lv)) => lookup_cache
                        .get(&(la.clone(), (**lv).clone(), op_vt))
                        .map(|&owner| Value::Ref(owner)),
                    TxValue::Ref(EntityRef::TempId(v_tid)) => {
                        tempid_map.get(v_tid).map(|&owner| Value::Ref(owner))
                    }
                };
                if let Some(val) = candidate_val {
                    if !Self::value_matches_type(&val, &meta.value_type) {
                        return Err(());
                    }
                    if let Some(owner) = self.resolve_unique_owner_at(ident, &val, op_vt) {
                        if let Some(&existing) = tempid_map.get(tid) {
                            if existing != owner {
                                return Err(());
                            }
                        } else {
                            tempid_map.insert(tid.clone(), owner);
                        }
                    }
                }
            }
        }

        // Pass 1C: Allocate Entity IDs for Unbound TempIDs
        let mut alloc_ref = |eref: &EntityRef| match eref {
            EntityRef::TempId(tid) => {
                tempid_map.entry(tid.clone()).or_insert_with(|| {
                    let id = local_next_e;
                    local_next_e += 1;
                    id
                });
            }
            EntityRef::Id(id) if *id != 0 && *id < u64::MAX && *id >= local_next_e => {
                local_next_e = id.saturating_add(1);
            }
            _ => {}
        };
        for op in ops {
            let e_ref = match op {
                TxOp::Add { e, .. }
                | TxOp::Retract { e, .. }
                | TxOp::Cas { e, .. }
                | TxOp::RetractEntity { e, .. }
                | TxOp::RetractRange { e, .. } => e,
            };
            alloc_ref(e_ref);
            if let TxOp::Add {
                v: TxValue::Ref(vr),
                ..
            }
            | TxOp::Retract {
                v: TxValue::Ref(vr),
                ..
            } = op
            {
                alloc_ref(vr);
            }
        }

        let resolve_e = |eref: &EntityRef, vt: i64| -> Result<u64, ()> {
            match eref {
                EntityRef::Id(0) => Ok(tx_id),
                EntityRef::Id(id) => Ok(*id),
                EntityRef::TempId(tid) => tempid_map.get(tid).copied().ok_or(()),
                EntityRef::LookupRef(attr, val) => lookup_cache
                    .get(&(attr.clone(), (**val).clone(), vt))
                    .copied()
                    .ok_or(()),
            }
        };

        // Pass 2: Materialize events sequentially on a working clone for intra-batch visibility
        // and full atomicity on error.
        let mut working = self.clone();
        let initial_len = working.events.len();

        for op in ops {
            match op {
                TxOp::Add {
                    e,
                    ident,
                    v,
                    valid_time,
                } => {
                    let vt = valid_time.unwrap_or(tx_time);
                    let e_id = resolve_e(e, vt)?;
                    let meta = working.schema.get(ident).cloned().ok_or(())?;
                    let concrete_v = match v {
                        TxValue::Literal(val) => val.clone(),
                        TxValue::Ref(vr) => Value::Ref(resolve_e(vr, vt)?),
                    };
                    if !Self::value_matches_type(&concrete_v, &meta.value_type) {
                        return Err(());
                    }
                    if meta.is_unique() && working.has_unique_overlap(e_id, ident, &concrete_v, vt)
                    {
                        return Err(());
                    }
                    match meta.cardinality {
                        Cardinality::Many => {
                            if !working.has_many_at(e_id, ident, &concrete_v, vt, None) {
                                working.events.push(RefEvent {
                                    e: e_id,
                                    ident: ident.clone(),
                                    v: concrete_v,
                                    tx_id,
                                    tx_time,
                                    op: true,
                                    valid_from: vt,
                                });
                            }
                        }
                        Cardinality::One => {
                            if let Some(existing) = working.resolve_one_at(e_id, ident, vt, None) {
                                if existing == concrete_v {
                                    continue;
                                }
                                working.events.push(RefEvent {
                                    e: e_id,
                                    ident: ident.clone(),
                                    v: existing,
                                    tx_id,
                                    tx_time,
                                    op: false,
                                    valid_from: vt,
                                });
                            }
                            working.events.push(RefEvent {
                                e: e_id,
                                ident: ident.clone(),
                                v: concrete_v,
                                tx_id,
                                tx_time,
                                op: true,
                                valid_from: vt,
                            });
                        }
                    }
                }
                TxOp::Retract {
                    e,
                    ident,
                    v,
                    valid_time,
                } => {
                    let vt = valid_time.unwrap_or(tx_time);
                    let e_id = resolve_e(e, vt)?;
                    let meta = working.schema.get(ident).cloned().ok_or(())?;
                    let concrete_v = match v {
                        TxValue::Literal(val) => val.clone(),
                        TxValue::Ref(vr) => Value::Ref(resolve_e(vr, vt)?),
                    };
                    if !Self::value_matches_type(&concrete_v, &meta.value_type) {
                        return Err(());
                    }
                    match meta.cardinality {
                        Cardinality::Many => {
                            if working.has_many_at(e_id, ident, &concrete_v, vt, None) {
                                working.events.push(RefEvent {
                                    e: e_id,
                                    ident: ident.clone(),
                                    v: concrete_v,
                                    tx_id,
                                    tx_time,
                                    op: false,
                                    valid_from: vt,
                                });
                            }
                        }
                        Cardinality::One => {
                            if working.resolve_one_at(e_id, ident, vt, None).as_ref()
                                == Some(&concrete_v)
                            {
                                working.events.push(RefEvent {
                                    e: e_id,
                                    ident: ident.clone(),
                                    v: concrete_v,
                                    tx_id,
                                    tx_time,
                                    op: false,
                                    valid_from: vt,
                                });
                            }
                        }
                    }
                }
                TxOp::Cas {
                    e,
                    ident,
                    old_v,
                    new_v,
                    valid_time,
                } => {
                    let vt = valid_time.unwrap_or(tx_time);
                    let e_id = resolve_e(e, vt)?;
                    let meta = working.schema.get(ident).cloned().ok_or(())?;
                    if !Self::value_matches_type(new_v, &meta.value_type) {
                        return Err(());
                    }
                    match old_v {
                        None => {
                            if working.resolve_one_at(e_id, ident, vt, None).is_some() {
                                return Err(());
                            }
                        }
                        Some(expected) => {
                            if !Self::value_matches_type(expected, &meta.value_type) {
                                return Err(());
                            }
                            let ok = match meta.cardinality {
                                Cardinality::One => {
                                    working.resolve_one_at(e_id, ident, vt, None).as_ref()
                                        == Some(expected)
                                }
                                Cardinality::Many => {
                                    working.has_many_at(e_id, ident, expected, vt, None)
                                }
                            };
                            if !ok {
                                return Err(());
                            }
                        }
                    }
                    if meta.is_unique() && working.has_unique_overlap(e_id, ident, new_v, vt) {
                        return Err(());
                    }
                    if let Some(existing) = working.resolve_one_at(e_id, ident, vt, None) {
                        if existing == *new_v {
                            continue;
                        }
                        working.events.push(RefEvent {
                            e: e_id,
                            ident: ident.clone(),
                            v: existing,
                            tx_id,
                            tx_time,
                            op: false,
                            valid_from: vt,
                        });
                    }
                    working.events.push(RefEvent {
                        e: e_id,
                        ident: ident.clone(),
                        v: new_v.clone(),
                        tx_id,
                        tx_time,
                        op: true,
                        valid_from: vt,
                    });
                }
                TxOp::RetractEntity { e, valid_time } => {
                    let vt = valid_time.unwrap_or(tx_time);
                    let target_e = resolve_e(e, vt)?;

                    // 1. Retract all live forward attributes on `target_e`
                    let live_now = working.resolve_at(Some(vt), None);
                    for (ent, ident, val) in &live_now {
                        if *ent == target_e {
                            working.events.push(RefEvent {
                                e: target_e,
                                ident: ident.clone(),
                                v: val.clone(),
                                tx_id,
                                tx_time,
                                op: false,
                                valid_from: vt,
                            });
                        }
                    }

                    // 2. Retract all remaining live incoming Ref edges pointing to `target_e`
                    //    (re-resolved after forward retractions so self-refs are not emitted twice)
                    let live_after_fwd = working.resolve_at(Some(vt), None);
                    for (src_e, ident, val) in live_after_fwd {
                        if val == Value::Ref(target_e) {
                            working.events.push(RefEvent {
                                e: src_e,
                                ident,
                                v: val,
                                tx_id,
                                tx_time,
                                op: false,
                                valid_from: vt,
                            });
                        }
                    }
                }
                TxOp::RetractRange { .. } => return Err(()),
            }
        }

        let emitted = working.events.len() > initial_len;
        self.events = working.events;
        self.next_entity_id = self.next_entity_id.max(local_next_e);
        if emitted {
            self.next_tx_id += 1;
        }
        Ok((tx_id, tempid_map))
    }

    fn resolve_at(
        &self,
        valid_at: Option<i64>,
        as_of_tx: Option<u64>,
    ) -> BTreeSet<(u64, String, Value)> {
        let vt = valid_at.unwrap_or(i64::MAX);
        let max_tx = as_of_tx.unwrap_or(u64::MAX);

        let mut groups_one: BTreeMap<(u64, String), Vec<&RefEvent>> = BTreeMap::new();
        let mut groups_many: BTreeMap<(u64, String, Value), Vec<&RefEvent>> = BTreeMap::new();

        for ev in &self.events {
            if ev.tx_id > max_tx || ev.valid_from > vt {
                continue;
            }
            let is_many = self
                .schema
                .get(&ev.ident)
                .is_some_and(|m| m.cardinality == Cardinality::Many);
            if is_many {
                groups_many
                    .entry((ev.e, ev.ident.clone(), ev.v.clone()))
                    .or_default()
                    .push(ev);
            } else {
                groups_one
                    .entry((ev.e, ev.ident.clone()))
                    .or_default()
                    .push(ev);
            }
        }

        let mut out = BTreeSet::new();

        for ((e, ident), mut group) in groups_one {
            group.sort_by_key(|ev| (ev.valid_from, ev.tx_id, ev.op));
            if let Some(last) = group.last()
                && last.op
            {
                out.insert((e, ident, last.v.clone()));
            }
        }

        for ((e, ident, v), mut group) in groups_many {
            group.sort_by_key(|ev| (ev.valid_from, ev.tx_id, ev.op));
            if let Some(last) = group.last()
                && last.op
            {
                out.insert((e, ident, v));
            }
        }

        out
    }

    fn resolve_history(&self, e: u64, ident: &str) -> Vec<(Value, bool)> {
        let mut out: Vec<(Value, bool)> = self
            .events
            .iter()
            .filter(|ev| ev.e == e && ev.ident == ident && ev.tx_time >= 0)
            .map(|ev| (ev.v.clone(), ev.op))
            .collect();
        out.sort();
        out
    }

    fn evict_entity(&mut self, entity_id: u64) {
        self.events
            .retain(|ev| ev.e != entity_id && ev.v != Value::Ref(entity_id));
    }
}

// =========================================================================
// 3. Randomized Operation Generator (`FuzzOp` + Strategies)
// =========================================================================

#[derive(Debug, Clone)]
enum FuzzOp {
    AssertOne {
        e: u64,
        attr_idx: usize,
        val_idx: usize,
        valid_time: Option<i64>,
    },
    RetractOne {
        e: u64,
        attr_idx: usize,
        val_idx: usize,
        valid_time: Option<i64>,
    },
    AssertMany {
        e: u64,
        tag_idx: usize,
        valid_time: Option<i64>,
    },
    RetractMany {
        e: u64,
        tag_idx: usize,
        valid_time: Option<i64>,
    },
    CasScore {
        e: u64,
        expected: i64,
        next: i64,
    },
    Flush,
    Compact,
    Reopen,
    VerifyAllNow,
    Verify2DAsOf {
        valid_at: i64,
        tx_offset: usize,
    },
    VerifyRangeAndJoin {
        min_score: i64,
        max_score: i64,
        target_parent: u64,
    },
    UpsertViaIdentity {
        handle_idx: usize,
        name_idx: usize,
        score_idx: usize,
        parent_idx: Option<usize>,
    },
    RetractEntity {
        e_slot: usize,
    },
    SpeculativeWith {
        target_slot: usize,
        handle_idx: usize,
        score_idx: usize,
        do_retract_entity: bool,
    },
    EvictEntity {
        e_slot: usize,
    },
    VerifyReversePull {
        e_slot: usize,
    },
}

fn make_one_fact(
    e: u64,
    attr_idx: usize,
    val_idx: usize,
    op: bool,
    valid_time: Option<i64>,
) -> Fact {
    let idx = attr_idx % ONE_ATTRS.len();
    let ident = ONE_ATTRS[idx].to_string();
    let v = match idx {
        0 | 1 => Value::String(STR_POOL[val_idx % STR_POOL.len()].to_string()),
        2 => Value::Int64(SCORE_POOL[val_idx % SCORE_POOL.len()]),
        3 => Value::Ref(ENTITY_IDS[val_idx % ENTITY_IDS.len()]),
        _ => unreachable!(),
    };
    Fact {
        e,
        ident,
        v,
        op,
        cas_old_v: None,
        valid_time,
    }
}

fn arb_valid_time() -> impl Strategy<Value = Option<i64>> {
    prop_oneof![
        3 => Just(None),
        5 => prop::sample::select(&VALID_TIME_GRID[..]).prop_map(Some),
    ]
}

fn arb_score() -> impl Strategy<Value = i64> {
    prop_oneof![
        4 => prop::sample::select(&SCORE_POOL[..]),
        1 => -50i64..=50i64,
    ]
}

fn arb_query_valid_at() -> impl Strategy<Value = i64> {
    prop::sample::select(&QUERY_VALID_AT_GRID[..])
}

fn arb_fuzz_op() -> impl Strategy<Value = FuzzOp> {
    prop_oneof![
        5 => (1u64..=6, 0usize..4, 0usize..16, arb_valid_time()).prop_map(
            |(e, attr_idx, val_idx, valid_time)| FuzzOp::AssertOne {
                e,
                attr_idx,
                val_idx,
                valid_time,
            }
        ),
        3 => (1u64..=6, 0usize..4, 0usize..16, arb_valid_time()).prop_map(
            |(e, attr_idx, val_idx, valid_time)| FuzzOp::RetractOne {
                e,
                attr_idx,
                val_idx,
                valid_time,
            }
        ),
        3 => (1u64..=6, 0usize..STR_POOL.len(), arb_valid_time()).prop_map(
            |(e, tag_idx, valid_time)| FuzzOp::AssertMany {
                e,
                tag_idx,
                valid_time,
            }
        ),
        2 => (1u64..=6, 0usize..STR_POOL.len(), arb_valid_time()).prop_map(
            |(e, tag_idx, valid_time)| FuzzOp::RetractMany {
                e,
                tag_idx,
                valid_time,
            }
        ),
        2 => (1u64..=6, arb_score(), arb_score()).prop_map(
            |(e, expected, next)| FuzzOp::CasScore { e, expected, next }
        ),
        2 => Just(FuzzOp::Flush),
        2 => Just(FuzzOp::Compact),
        1 => Just(FuzzOp::Reopen),
        2 => Just(FuzzOp::VerifyAllNow),
        2 => (arb_query_valid_at(), 0usize..64).prop_map(
            |(valid_at, tx_offset)| FuzzOp::Verify2DAsOf { valid_at, tx_offset }
        ),
        2 => (-50i64..=50, -50i64..=50, 1u64..=6).prop_map(
            |(min_score, max_score, target_parent)| FuzzOp::VerifyRangeAndJoin {
                min_score,
                max_score,
                target_parent,
            }
        ),
        2 => (
            0usize..STR_POOL.len(),
            0usize..STR_POOL.len(),
            0usize..SCORE_POOL.len(),
            prop::option::of(0usize..ENTITY_IDS.len()),
        )
            .prop_map(|(handle_idx, name_idx, score_idx, parent_idx)| {
                FuzzOp::UpsertViaIdentity {
                    handle_idx,
                    name_idx,
                    score_idx,
                    parent_idx,
                }
            }),
        2 => (0usize..12).prop_map(|e_slot| FuzzOp::RetractEntity { e_slot }),
        2 => (
            0usize..12,
            0usize..STR_POOL.len(),
            0usize..SCORE_POOL.len(),
            any::<bool>(),
        )
            .prop_map(
                |(target_slot, handle_idx, score_idx, do_retract_entity)| FuzzOp::SpeculativeWith {
                    target_slot,
                    handle_idx,
                    score_idx,
                    do_retract_entity,
                },
            ),
        1 => (0usize..12).prop_map(|e_slot| FuzzOp::EvictEntity { e_slot }),
        2 => (0usize..12).prop_map(|e_slot| FuzzOp::VerifyReversePull { e_slot }),
    ]
}

// =========================================================================
// 4. Query Extraction & Differential Assertion Helpers
// =========================================================================

fn row_get<'a>(row: &'a HashMap<String, Value>, var: &str) -> Option<&'a Value> {
    row.get(var)
        .or_else(|| var.strip_prefix('?').and_then(|s| row.get(s)))
        .or_else(|| row.get(&format!("?{var}")))
}

fn value_as_u64(v: &Value) -> u64 {
    match v {
        Value::Ref(id) => *id,
        Value::Int64(i) => *i as u64,
        other => panic!("Expected u64/Ref/Int64 value, got {other:?}"),
    }
}

fn normalize_value(v: &Value, expected_type: &ValueType) -> Value {
    match (expected_type, v) {
        (ValueType::Ref, Value::Int64(i)) if *i >= 0 => Value::Ref(*i as u64),
        (ValueType::Int64, Value::Ref(u)) => Value::Int64(*u as i64),
        _ => v.clone(),
    }
}

async fn query_all_attrs(
    db: &MesoDb,
    opts: Option<QueryOptions>,
) -> BTreeSet<(u64, String, Value)> {
    let mut actual = BTreeSet::new();
    for (ident, vtype) in &ALL_ATTRS {
        let q = format!("[:find ?e ?v :where [?e {ident} ?v]]");
        let rows = match &opts {
            Some(o) => db
                .query_native_with_options(&q, o.clone())
                .await
                .unwrap_or_else(|err| panic!("Query failed for `{q}` with opts {o:?}: {err:?}")),
            None => db
                .query_native(&q)
                .await
                .unwrap_or_else(|err| panic!("Query failed for `{q}`: {err:?}")),
        };

        for row in rows {
            let e = value_as_u64(
                row_get(&row, "?e")
                    .unwrap_or_else(|| panic!("Missing ?e in row {row:?} for `{q}`")),
            );
            let raw_v = row_get(&row, "?v")
                .unwrap_or_else(|| panic!("Missing ?v in row {row:?} for `{q}`"));
            let v = normalize_value(raw_v, vtype);
            actual.insert((e, (*ident).to_string(), v));
        }
    }
    actual
}

fn pull_map_get<'a>(
    map: &'a serde_json::Map<String, JsonValue>,
    ident: &str,
) -> Option<&'a JsonValue> {
    map.get(ident)
        .or_else(|| ident.strip_prefix(':').and_then(|s| map.get(s)))
}

fn extract_pull_entity_map(json: &JsonValue) -> Option<serde_json::Map<String, JsonValue>> {
    let unwrap_val = |v: &JsonValue| -> Option<serde_json::Map<String, JsonValue>> {
        match v {
            JsonValue::Null => None,
            JsonValue::String(s) => serde_json::from_str::<JsonValue>(s)
                .ok()
                .and_then(|parsed| parsed.as_object().cloned()),
            JsonValue::Object(map) => {
                if map.len() == 1 {
                    let (k, inner) = map.iter().next().unwrap();
                    if !k.starts_with(':') && !k.contains('/') {
                        return match inner {
                            JsonValue::Object(inner_map) => Some(inner_map.clone()),
                            JsonValue::String(s) => serde_json::from_str::<JsonValue>(s)
                                .ok()
                                .and_then(|parsed| parsed.as_object().cloned()),
                            JsonValue::Null => None,
                            _ => Some(map.clone()),
                        };
                    }
                }
                Some(map.clone())
            }
            _ => None,
        }
    };

    match json {
        JsonValue::Array(rows) => {
            if rows.is_empty() {
                return None;
            }
            assert_eq!(
                rows.len(),
                1,
                "Expected at most 1 row for Entity 1 Pull, got: {json}"
            );
            match &rows[0] {
                JsonValue::Array(cols) => {
                    if cols.is_empty() {
                        None
                    } else {
                        assert_eq!(
                            cols.len(),
                            1,
                            "Expected 1 column in Pull tuple, got: {json}"
                        );
                        unwrap_val(&cols[0])
                    }
                }
                other => unwrap_val(other),
            }
        }
        other => unwrap_val(other),
    }
}

fn json_matches_ref(val: &JsonValue, target: u64) -> bool {
    if val.as_u64() == Some(target) {
        return true;
    }
    if let Some(obj) = val.as_object()
        && (obj.get(":db/id").and_then(JsonValue::as_u64) == Some(target)
            || obj.get("db/id").and_then(JsonValue::as_u64) == Some(target))
    {
        return true;
    }
    val.as_str() == Some(&format!("Ref({target})"))
}

async fn verify_pull_entity_1(
    db: &MesoDb,
    expected_now: &BTreeSet<(u64, String, Value)>,
    ctx: &str,
) {
    let pull_q =
        "[:find (pull ?e [:u/name :u/email :u/score :u/tag :u/parent]) :where [(ground 1) ?e]]";
    let json_str = db
        .query_json(pull_q)
        .await
        .unwrap_or_else(|err| panic!("[{ctx}] Pull JSON query failed: {err:?}"));
    let parsed: JsonValue = serde_json::from_str(&json_str)
        .unwrap_or_else(|err| panic!("[{ctx}] Pull returned invalid JSON `{json_str}`: {err:?}"));
    let entity_map = extract_pull_entity_map(&parsed);

    let e1_one = |ident: &str| -> Option<&Value> {
        expected_now
            .iter()
            .find(|(e, a, _)| *e == 1 && a == ident)
            .map(|(_, _, v)| v)
    };
    let e1_tags: BTreeSet<String> = expected_now
        .iter()
        .filter(|(e, a, _)| *e == 1 && a == ":u/tag")
        .map(|(_, _, v)| match v {
            Value::String(s) => s.clone(),
            other => panic!("Unexpected tag value: {other:?}"),
        })
        .collect();

    let has_any_expected = e1_one(":u/name").is_some()
        || e1_one(":u/email").is_some()
        || e1_one(":u/score").is_some()
        || e1_one(":u/parent").is_some()
        || !e1_tags.is_empty();

    if !has_any_expected {
        if let Some(map) = entity_map {
            for (ident, _) in &ALL_ATTRS {
                if let Some(v) = pull_map_get(&map, ident) {
                    let is_empty_val = v.is_null() || v.as_array().is_some_and(Vec::is_empty);
                    assert!(
                        is_empty_val,
                        "[{ctx}] Pull Entity 1 expected no `{ident}`, got `{v}` in `{json_str}`"
                    );
                }
            }
        }
        return;
    }

    let map = entity_map.unwrap_or_else(|| {
        panic!("[{ctx}] Pull Entity 1 expected attributes but got empty JSON `{json_str}`")
    });

    // String Cardinality::One attributes
    for ident in [":u/name", ":u/email"] {
        match e1_one(ident) {
            Some(Value::String(exp)) => {
                let got = pull_map_get(&map, ident).and_then(JsonValue::as_str);
                assert_eq!(
                    got,
                    Some(exp.as_str()),
                    "[{ctx}] Pull Entity 1 mismatch on `{ident}` in `{json_str}`"
                );
            }
            None => {
                assert!(
                    pull_map_get(&map, ident).is_none_or(JsonValue::is_null),
                    "[{ctx}] Pull Entity 1 expected absent `{ident}`, got `{json_str}`"
                );
            }
            other => panic!("Unexpected oracle value for {ident}: {other:?}"),
        }
    }

    // Int64 Cardinality::One attribute
    match e1_one(":u/score") {
        Some(Value::Int64(exp)) => {
            let got = pull_map_get(&map, ":u/score").and_then(JsonValue::as_i64);
            assert_eq!(
                got,
                Some(*exp),
                "[{ctx}] Pull Entity 1 mismatch on `:u/score` in `{json_str}`"
            );
        }
        None => {
            assert!(
                pull_map_get(&map, ":u/score").is_none_or(JsonValue::is_null),
                "[{ctx}] Pull Entity 1 expected absent `:u/score`, got `{json_str}`"
            );
        }
        other => panic!("Unexpected oracle value for :u/score: {other:?}"),
    }

    // Ref Cardinality::One attribute
    match e1_one(":u/parent") {
        Some(Value::Ref(exp)) => {
            let got = pull_map_get(&map, ":u/parent").unwrap_or_else(|| {
                panic!("[{ctx}] Pull Entity 1 missing `:u/parent`={exp} in `{json_str}`")
            });
            assert!(
                json_matches_ref(got, *exp),
                "[{ctx}] Pull Entity 1 `:u/parent` mismatch: expected Ref({exp}), got `{got}` in `{json_str}`"
            );
        }
        None => {
            assert!(
                pull_map_get(&map, ":u/parent").is_none_or(JsonValue::is_null),
                "[{ctx}] Pull Entity 1 expected absent `:u/parent`, got `{json_str}`"
            );
        }
        other => panic!("Unexpected oracle value for :u/parent: {other:?}"),
    }

    // String Cardinality::Many attribute
    if e1_tags.is_empty() {
        let ok_empty = pull_map_get(&map, ":u/tag")
            .is_none_or(|v| v.is_null() || v.as_array().is_some_and(Vec::is_empty));
        assert!(
            ok_empty,
            "[{ctx}] Pull Entity 1 expected empty `:u/tag`, got `{json_str}`"
        );
    } else {
        let got_val = pull_map_get(&map, ":u/tag").unwrap_or_else(|| {
            panic!("[{ctx}] Pull Entity 1 missing `:u/tag`={e1_tags:?} in `{json_str}`")
        });
        let got_tags: BTreeSet<String> = match got_val {
            JsonValue::Array(arr) => arr
                .iter()
                .map(|item| {
                    item.as_str()
                        .unwrap_or_else(|| {
                            panic!("[{ctx}] Pull Entity 1 non-string tag `{item}` in `{json_str}`")
                        })
                        .to_string()
                })
                .collect(),
            JsonValue::String(s) => [s.clone()].into_iter().collect(),
            other => panic!("[{ctx}] Pull Entity 1 unexpected `:u/tag` JSON `{other}`"),
        };
        assert_eq!(
            got_tags, e1_tags,
            "[{ctx}] Pull Entity 1 `:u/tag` mismatch in `{json_str}`"
        );
    }
}

async fn query_all_attrs_spec(
    db: &SpeculativeDb,
    opts: Option<QueryOptions>,
) -> BTreeSet<(u64, String, Value)> {
    let mut actual = BTreeSet::new();
    for (ident, vtype) in &ALL_ATTRS {
        let q = format!("[:find ?e ?v :where [?e {ident} ?v]]");
        let rows = match &opts {
            Some(o) => db
                .query_native_with_options(&q, o.clone())
                .await
                .unwrap_or_else(|err| {
                    panic!("Speculative query failed for `{q}` with opts {o:?}: {err:?}")
                }),
            None => db
                .query_native(&q)
                .await
                .unwrap_or_else(|err| panic!("Speculative query failed for `{q}`: {err:?}")),
        };

        for row in rows {
            let e = value_as_u64(
                row_get(&row, "?e")
                    .unwrap_or_else(|| panic!("Missing ?e in row {row:?} for `{q}`")),
            );
            let raw_v = row_get(&row, "?v")
                .unwrap_or_else(|| panic!("Missing ?v in row {row:?} for `{q}`"));
            let v = normalize_value(raw_v, vtype);
            actual.insert((e, (*ident).to_string(), v));
        }
    }
    actual
}

async fn verify_history(db: &MesoDb, oracle: &ReferenceDb, ctx: &str) {
    for (ident, vtype) in &ALL_ATTRS {
        let q = format!("[:find ?e ?v ?tx ?op :where [?e {ident} ?v ?tx ?op]]");
        let rows = db
            .history_native(&q)
            .await
            .unwrap_or_else(|err| panic!("[{ctx}] History query `{q}` failed: {err:?}"));

        let mut by_entity: BTreeMap<u64, Vec<(Value, bool)>> = BTreeMap::new();
        for row in rows {
            let e = value_as_u64(
                row_get(&row, "?e")
                    .unwrap_or_else(|| panic!("[{ctx}] Missing ?e in history row {row:?}")),
            );
            let v = normalize_value(
                row_get(&row, "?v")
                    .unwrap_or_else(|| panic!("[{ctx}] Missing ?v in history row {row:?}")),
                vtype,
            );
            let op = match row_get(&row, "?op")
                .unwrap_or_else(|| panic!("[{ctx}] Missing ?op in history row {row:?}"))
            {
                Value::Boolean(b) => *b,
                other => panic!("[{ctx}] Expected Boolean ?op, got {other:?}"),
            };
            by_entity.entry(e).or_default().push((v, op));
        }

        let mut all_entities = oracle.known_entity_ids();
        all_entities.extend(by_entity.keys().copied());

        for e in all_entities {
            let mut actual = by_entity.remove(&e).unwrap_or_default();
            actual.sort();
            let expected = oracle.resolve_history(e, ident);
            assert_eq!(
                actual, expected,
                "[{ctx}] History mismatch for entity {e} attr `{ident}`"
            );
        }
    }
}

async fn verify_all_now(db: &MesoDb, oracle: &ReferenceDb, ctx: &str) {
    let expected_now = oracle.resolve_at(None, None);

    // 1. Full Now scan across all 5 attributes (EAVT / AEVT / Cardinality::Many)
    let actual_now = query_all_attrs(db, None).await;
    assert_eq!(
        actual_now, expected_now,
        "[{ctx}] Now state mismatch between MesoDb and ReferenceDb"
    );

    // 2. AVET exact lookups on `:u/email` and `:u/handle` across the entire string pool (including >22-byte SSO)
    for unique_attr in [":u/email", ":u/handle"] {
        for s in STR_POOL {
            let q = format!("[:find ?e :where [?e {unique_attr} {s:?}]]");
            let rows = db
                .query_native(&q)
                .await
                .unwrap_or_else(|err| panic!("[{ctx}] AVET query `{q}` failed: {err:?}"));
            let actual_owners: BTreeSet<u64> = rows
                .iter()
                .map(|r| value_as_u64(row_get(r, "?e").unwrap()))
                .collect();
            let expected_owners: BTreeSet<u64> = expected_now
                .iter()
                .filter(|(_, a, v)| a == unique_attr && *v == Value::String(s.to_string()))
                .map(|(e, _, _)| *e)
                .collect();
            assert_eq!(
                actual_owners, expected_owners,
                "[{ctx}] AVET exact lookup mismatch for {unique_attr} = {s:?}"
            );
        }
    }

    // 3. VAET reverse lookups on `:u/parent` across all static + dynamically allocated entities
    for target in oracle.known_entity_ids() {
        let q = format!("[:find ?e :where [?e :u/parent {target}]]");
        let rows = db
            .query_native(&q)
            .await
            .unwrap_or_else(|err| panic!("[{ctx}] VAET query `{q}` failed: {err:?}"));
        let actual_children: BTreeSet<u64> = rows
            .iter()
            .map(|r| value_as_u64(row_get(r, "?e").unwrap()))
            .collect();
        let expected_children: BTreeSet<u64> = expected_now
            .iter()
            .filter(|(_, a, v)| a == ":u/parent" && *v == Value::Ref(target))
            .map(|(e, _, _)| *e)
            .collect();
        assert_eq!(
            actual_children, expected_children,
            "[{ctx}] VAET reverse lookup mismatch for :u/parent = {target}"
        );
    }

    // 4. Pull JSON on Entity 1
    verify_pull_entity_1(db, &expected_now, ctx).await;

    // 5. History audit parity across all attributes
    verify_history(db, oracle, ctx).await;
}

async fn verify_2d_as_of(
    db: &MesoDb,
    oracle: &ReferenceDb,
    valid_at: i64,
    as_of_tx: u64,
    ctx: &str,
) {
    let opts = QueryOptions {
        as_of: Some(valid_at),
        as_of_tx: Some(as_of_tx),
        ..Default::default()
    };
    let actual = query_all_attrs(db, Some(opts)).await;
    let expected = oracle.resolve_at(Some(valid_at), Some(as_of_tx));
    assert_eq!(
        actual, expected,
        "[{ctx}] 2D Bitemporal mismatch at valid_at={valid_at}, as_of_tx={as_of_tx}"
    );
}

async fn verify_range_and_join(
    db: &MesoDb,
    oracle: &ReferenceDb,
    min_score: i64,
    max_score: i64,
    target_parent: u64,
    ctx: &str,
) {
    let expected_now = oracle.resolve_at(None, None);
    let lo = min_score.min(max_score);
    let hi = min_score.max(max_score);

    // 1. AVET score range filter
    let range_q = format!("[:find ?e :where [?e :u/score ?s] [(>= ?s {lo})] [(<= ?s {hi})]]");
    let range_rows = db
        .query_native(&range_q)
        .await
        .unwrap_or_else(|err| panic!("[{ctx}] Range query `{range_q}` failed: {err:?}"));
    let actual_in_range: BTreeSet<u64> = range_rows
        .iter()
        .map(|r| value_as_u64(row_get(r, "?e").unwrap()))
        .collect();
    let expected_in_range: BTreeSet<u64> = expected_now
        .iter()
        .filter(|(_, a, v)| {
            a == ":u/score" && matches!(v, Value::Int64(s) if (lo..=hi).contains(s))
        })
        .map(|(e, _, _)| *e)
        .collect();
    assert_eq!(
        actual_in_range, expected_in_range,
        "[{ctx}] Score range mismatch for [{lo}, {hi}]"
    );

    // 2. VAET reverse parent lookup
    let vaet_q = format!("[:find ?e :where [?e :u/parent {target_parent}]]");
    let vaet_rows = db
        .query_native(&vaet_q)
        .await
        .unwrap_or_else(|err| panic!("[{ctx}] VAET query `{vaet_q}` failed: {err:?}"));
    let actual_children: BTreeSet<u64> = vaet_rows
        .iter()
        .map(|r| value_as_u64(row_get(r, "?e").unwrap()))
        .collect();
    let expected_children: BTreeSet<u64> = expected_now
        .iter()
        .filter(|(_, a, v)| a == ":u/parent" && *v == Value::Ref(target_parent))
        .map(|(e, _, _)| *e)
        .collect();
    assert_eq!(
        actual_children, expected_children,
        "[{ctx}] VAET reverse parent mismatch for target_parent={target_parent}"
    );

    // 3. Multi-clause join across :u/parent and parent's :u/score (exercises cyclic graphs)
    let join_q = "[:find ?e ?p :where [?e :u/parent ?p] [?p :u/score ?ps]]";
    let join_rows = db
        .query_native(join_q)
        .await
        .unwrap_or_else(|err| panic!("[{ctx}] Join query `{join_q}` failed: {err:?}"));
    let actual_pairs: BTreeSet<(u64, u64)> = join_rows
        .iter()
        .map(|r| {
            (
                value_as_u64(row_get(r, "?e").unwrap()),
                value_as_u64(row_get(r, "?p").unwrap()),
            )
        })
        .collect();
    let scored_entities: BTreeSet<u64> = expected_now
        .iter()
        .filter(|(_, a, _)| a == ":u/score")
        .map(|(e, _, _)| *e)
        .collect();
    let expected_pairs: BTreeSet<(u64, u64)> = expected_now
        .iter()
        .filter_map(|(e, a, v)| {
            if a == ":u/parent"
                && let Value::Ref(p) = v
                && scored_entities.contains(p)
            {
                Some((*e, *p))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(
        actual_pairs, expected_pairs,
        "[{ctx}] Parent-score join mismatch"
    );
}

async fn verify_reverse_pull(db: &MesoDb, oracle: &ReferenceDb, target_e: u64, ctx: &str) {
    let expected_now = oracle.resolve_at(None, None);
    let pull_q = format!(
        "[:find (pull ?e [:db/id :u/name {{:u/_parent [:u/name]}}]) :where [(ground {target_e}) ?e]]"
    );
    let json_str = db
        .query_json(&pull_q)
        .await
        .unwrap_or_else(|err| panic!("[{ctx}] Reverse Pull JSON query failed: {err:?}"));
    let parsed: JsonValue = serde_json::from_str(&json_str).unwrap_or_else(|err| {
        panic!("[{ctx}] Reverse Pull returned invalid JSON `{json_str}`: {err:?}")
    });
    let map = extract_pull_entity_map(&parsed).unwrap_or_else(|| {
        panic!(
            "[{ctx}] Reverse Pull expected object with db/id for entity {target_e}, got `{json_str}`"
        )
    });

    // 1. Verify `:db/id`
    assert_eq!(
        pull_map_get(&map, ":db/id").and_then(JsonValue::as_u64),
        Some(target_e),
        "[{ctx}] Reverse Pull :db/id mismatch for entity {target_e} in `{json_str}`"
    );

    // 2. Verify `:u/name`
    let expected_name = expected_now.iter().find_map(|(e, a, v)| {
        if *e == target_e && a == ":u/name" {
            match v {
                Value::String(s) => Some(s.as_str()),
                _ => None,
            }
        } else {
            None
        }
    });
    match expected_name {
        Some(exp) => {
            assert_eq!(
                pull_map_get(&map, ":u/name").and_then(JsonValue::as_str),
                Some(exp),
                "[{ctx}] Reverse Pull :u/name mismatch for entity {target_e} in `{json_str}`"
            );
        }
        None => {
            assert!(
                pull_map_get(&map, ":u/name").is_none_or(JsonValue::is_null),
                "[{ctx}] Reverse Pull expected absent :u/name for entity {target_e}, got `{json_str}`"
            );
        }
    }

    // 3. Verify `{:u/_parent [:u/name]}` (deterministically sorted by child entity ID)
    let child_ids: BTreeSet<u64> = expected_now
        .iter()
        .filter_map(|(e, a, v)| {
            if a == ":u/parent" && *v == Value::Ref(target_e) {
                Some(*e)
            } else {
                None
            }
        })
        .collect();
    let expected_children: Vec<Option<String>> = child_ids
        .into_iter()
        .map(|cid| {
            expected_now.iter().find_map(|(e, a, v)| {
                if *e == cid && a == ":u/name" {
                    match v {
                        Value::String(s) => Some(s.clone()),
                        _ => None,
                    }
                } else {
                    None
                }
            })
        })
        .collect();

    if expected_children.is_empty() {
        let ok_empty = pull_map_get(&map, ":u/_parent")
            .is_none_or(|v| v.is_null() || v.as_array().is_some_and(Vec::is_empty));
        assert!(
            ok_empty,
            "[{ctx}] Reverse Pull expected no :u/_parent for entity {target_e}, got `{json_str}`"
        );
    } else {
        let arr = pull_map_get(&map, ":u/_parent")
            .and_then(JsonValue::as_array)
            .unwrap_or_else(|| {
                panic!(
                    "[{ctx}] Reverse Pull missing :u/_parent array for entity {target_e} in `{json_str}`"
                )
            });
        let got_children: Vec<Option<String>> = arr
            .iter()
            .map(|item| {
                let obj = item.as_object().unwrap_or_else(|| {
                    panic!("[{ctx}] Reverse Pull child entry not an object: `{item}`")
                });
                pull_map_get(obj, ":u/name")
                    .and_then(JsonValue::as_str)
                    .map(ToString::to_string)
            })
            .collect();
        assert_eq!(
            got_children, expected_children,
            "[{ctx}] Reverse Pull :u/_parent mismatch for entity {target_e} in `{json_str}`"
        );
    }
}

// =========================================================================
// 5. Stateful Differential Oracle Fuzz Test
// =========================================================================

fn pick_entity(oracle: &ReferenceDb, slot: usize) -> u64 {
    let known: Vec<u64> = oracle.known_entity_ids().into_iter().collect();
    known[slot % known.len()]
}

async fn run_differential_sequence(ops: Vec<FuzzOp>) {
    let dir = tempdir().expect("failed to create tempdir");
    let wal_path = dir.path().join("wal");

    let mut db = MesoDb::open(&wal_path, build_fuzz_schema(), Config::default())
        .expect("initial MesoDb::open failed");
    let mut oracle = ReferenceDb::new();
    let mut tx_time: i64 = 1000;
    let mut recorded_tx_ids: Vec<u64> = Vec::new();
    let mut any_evictions = false;

    for (step, op) in ops.iter().enumerate() {
        let ctx = format!("step={step}, op={op:?}");
        match op.clone() {
            FuzzOp::AssertOne {
                e,
                attr_idx,
                val_idx,
                valid_time,
            } => {
                let fact = make_one_fact(e, attr_idx, val_idx, true, valid_time);
                let cur_tx_time = tx_time;
                tx_time += 100;

                let db_res = db.transact_at(vec![fact.clone()], cur_tx_time).await;
                let oracle_res = oracle.apply_tx(&[fact], cur_tx_time);

                assert_eq!(
                    db_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] Write parity mismatch: db={db_res:?}, oracle={oracle_res:?}"
                );
                if let (Ok(report), Ok(oracle_tx_id)) = (db_res, oracle_res) {
                    assert_eq!(report.tx_id, oracle_tx_id, "[{ctx}] TxId parity mismatch");
                    recorded_tx_ids.push(report.tx_id);
                }
            }
            FuzzOp::RetractOne {
                e,
                attr_idx,
                val_idx,
                valid_time,
            } => {
                let fact = make_one_fact(e, attr_idx, val_idx, false, valid_time);
                let cur_tx_time = tx_time;
                tx_time += 100;

                let db_res = db.transact_at(vec![fact.clone()], cur_tx_time).await;
                let oracle_res = oracle.apply_tx(&[fact], cur_tx_time);

                assert_eq!(
                    db_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] Retract parity mismatch: db={db_res:?}, oracle={oracle_res:?}"
                );
                if let (Ok(report), Ok(oracle_tx_id)) = (db_res, oracle_res) {
                    assert_eq!(report.tx_id, oracle_tx_id, "[{ctx}] TxId parity mismatch");
                    recorded_tx_ids.push(report.tx_id);
                }
            }
            FuzzOp::AssertMany {
                e,
                tag_idx,
                valid_time,
            } => {
                let fact = Fact {
                    e,
                    ident: ":u/tag".to_string(),
                    v: Value::String(STR_POOL[tag_idx % STR_POOL.len()].to_string()),
                    op: true,
                    cas_old_v: None,
                    valid_time,
                };
                let cur_tx_time = tx_time;
                tx_time += 100;

                let db_res = db.transact_at(vec![fact.clone()], cur_tx_time).await;
                let oracle_res = oracle.apply_tx(&[fact], cur_tx_time);

                assert_eq!(
                    db_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] AssertMany parity mismatch: db={db_res:?}, oracle={oracle_res:?}"
                );
                if let (Ok(report), Ok(oracle_tx_id)) = (db_res, oracle_res) {
                    assert_eq!(report.tx_id, oracle_tx_id, "[{ctx}] TxId parity mismatch");
                    recorded_tx_ids.push(report.tx_id);
                }
            }
            FuzzOp::RetractMany {
                e,
                tag_idx,
                valid_time,
            } => {
                let fact = Fact {
                    e,
                    ident: ":u/tag".to_string(),
                    v: Value::String(STR_POOL[tag_idx % STR_POOL.len()].to_string()),
                    op: false,
                    cas_old_v: None,
                    valid_time,
                };
                let cur_tx_time = tx_time;
                tx_time += 100;

                let db_res = db.transact_at(vec![fact.clone()], cur_tx_time).await;
                let oracle_res = oracle.apply_tx(&[fact], cur_tx_time);

                assert_eq!(
                    db_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] RetractMany parity mismatch: db={db_res:?}, oracle={oracle_res:?}"
                );
                if let (Ok(report), Ok(oracle_tx_id)) = (db_res, oracle_res) {
                    assert_eq!(report.tx_id, oracle_tx_id, "[{ctx}] TxId parity mismatch");
                    recorded_tx_ids.push(report.tx_id);
                }
            }
            FuzzOp::CasScore { e, expected, next } => {
                let fact = Fact {
                    e,
                    ident: ":u/score".to_string(),
                    v: Value::Int64(next),
                    op: true,
                    cas_old_v: Some(Value::Int64(expected)),
                    valid_time: None,
                };
                let cur_tx_time = tx_time;
                tx_time += 100;

                let db_res = db.transact_at(vec![fact.clone()], cur_tx_time).await;
                let oracle_res = oracle.apply_tx(&[fact], cur_tx_time);

                assert_eq!(
                    db_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] CasScore parity mismatch: db={db_res:?}, oracle={oracle_res:?}"
                );
                if let (Ok(report), Ok(oracle_tx_id)) = (db_res, oracle_res) {
                    assert_eq!(report.tx_id, oracle_tx_id, "[{ctx}] TxId parity mismatch");
                    recorded_tx_ids.push(report.tx_id);
                }
            }
            FuzzOp::Flush => {
                db.flush()
                    .await
                    .unwrap_or_else(|err| panic!("[{ctx}] Flush failed: {err:?}"));
            }
            FuzzOp::Compact => {
                db.compact()
                    .await
                    .unwrap_or_else(|err| panic!("[{ctx}] Compact failed: {err:?}"));
            }
            FuzzOp::Reopen => {
                db.shutdown()
                    .await
                    .unwrap_or_else(|err| panic!("[{ctx}] Shutdown before reopen failed: {err:?}"));
                drop(db);
                db = MesoDb::open(&wal_path, build_fuzz_schema(), Config::default())
                    .unwrap_or_else(|err| panic!("[{ctx}] Reopen failed: {err:?}"));
                oracle.on_reopen();
                if any_evictions {
                    // Surviving Parquet filename stems may retain a higher `max_persisted_tx_id`
                    // than remaining post-eviction datoms.
                    let view = db.world_view();
                    oracle.next_tx_id = oracle.next_tx_id.max(view.next_tx_id);
                    oracle.next_entity_id = oracle.next_entity_id.max(view.next_entity_id);
                }
            }
            FuzzOp::EvictEntity { e_slot } => {
                let target_e = pick_entity(&oracle, e_slot);
                db.evict(target_e)
                    .await
                    .unwrap_or_else(|err| panic!("[{ctx}] Evict({target_e}) failed: {err:?}"));
                oracle.evict_entity(target_e);
                any_evictions = true;

                // Immediately verify complete current + historical erasure
                verify_all_now(&db, &oracle, &ctx).await;
            }
            FuzzOp::VerifyReversePull { e_slot } => {
                let target_e = pick_entity(&oracle, e_slot);
                verify_reverse_pull(&db, &oracle, target_e, &ctx).await;
            }
            FuzzOp::VerifyAllNow => {
                verify_all_now(&db, &oracle, &ctx).await;
            }
            FuzzOp::Verify2DAsOf {
                valid_at,
                tx_offset,
            } => {
                let as_of_tx = if recorded_tx_ids.is_empty() {
                    0
                } else {
                    recorded_tx_ids[tx_offset % recorded_tx_ids.len()]
                };
                verify_2d_as_of(&db, &oracle, valid_at, as_of_tx, &ctx).await;
            }
            FuzzOp::VerifyRangeAndJoin {
                min_score,
                max_score,
                target_parent,
            } => {
                verify_range_and_join(&db, &oracle, min_score, max_score, target_parent, &ctx)
                    .await;
            }
            FuzzOp::UpsertViaIdentity {
                handle_idx,
                name_idx,
                score_idx,
                parent_idx,
            } => {
                let tid = EntityRef::TempId("upsert_user".to_string());
                let mut tx_ops = vec![
                    TxOp::Add {
                        e: tid.clone(),
                        ident: ":u/handle".to_string(),
                        v: TxValue::Literal(Value::String(
                            STR_POOL[handle_idx % STR_POOL.len()].to_string(),
                        )),
                        valid_time: None,
                    },
                    TxOp::Add {
                        e: tid.clone(),
                        ident: ":u/name".to_string(),
                        v: TxValue::Literal(Value::String(
                            STR_POOL[name_idx % STR_POOL.len()].to_string(),
                        )),
                        valid_time: None,
                    },
                    TxOp::Add {
                        e: tid.clone(),
                        ident: ":u/score".to_string(),
                        v: TxValue::Literal(Value::Int64(SCORE_POOL[score_idx % SCORE_POOL.len()])),
                        valid_time: None,
                    },
                ];
                if let Some(p_idx) = parent_idx {
                    tx_ops.push(TxOp::Add {
                        e: tid,
                        ident: ":u/parent".to_string(),
                        v: TxValue::Ref(EntityRef::Id(ENTITY_IDS[p_idx % ENTITY_IDS.len()])),
                        valid_time: None,
                    });
                }

                let cur_tx_time = tx_time;
                tx_time += 100;

                let db_res = db.transact_ops_at(tx_ops.clone(), cur_tx_time).await;
                let oracle_res = oracle.apply_ops(&tx_ops, cur_tx_time);

                assert_eq!(
                    db_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] UpsertViaIdentity parity mismatch: db={db_res:?}, oracle={oracle_res:?}"
                );
                if let (Ok(report), Ok((oracle_tx_id, oracle_tempids))) = (db_res, oracle_res) {
                    assert_eq!(report.tx_id, oracle_tx_id, "[{ctx}] Upsert TxId mismatch");
                    assert_eq!(
                        report.tempids.get("upsert_user").copied(),
                        oracle_tempids.get("upsert_user").copied(),
                        "[{ctx}] Upsert tempid resolution mismatch"
                    );
                    if report.datoms_written > 0 {
                        recorded_tx_ids.push(report.tx_id);
                    }
                }
            }
            FuzzOp::RetractEntity { e_slot } => {
                let target_e = pick_entity(&oracle, e_slot);
                let tx_ops = vec![TxOp::RetractEntity {
                    e: EntityRef::Id(target_e),
                    valid_time: None,
                }];
                let cur_tx_time = tx_time;
                tx_time += 100;

                let db_res = db.transact_ops_at(tx_ops.clone(), cur_tx_time).await;
                let oracle_res = oracle.apply_ops(&tx_ops, cur_tx_time);

                assert_eq!(
                    db_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] RetractEntity parity mismatch: db={db_res:?}, oracle={oracle_res:?}"
                );
                if let (Ok(report), Ok((oracle_tx_id, _))) = (db_res, oracle_res) {
                    assert_eq!(
                        report.tx_id, oracle_tx_id,
                        "[{ctx}] RetractEntity TxId mismatch"
                    );
                    if report.datoms_written > 0 {
                        recorded_tx_ids.push(report.tx_id);
                    }
                }
            }
            FuzzOp::SpeculativeWith {
                target_slot,
                handle_idx,
                score_idx,
                do_retract_entity,
            } => {
                let target_e = pick_entity(&oracle, target_slot);
                let tx_ops = if do_retract_entity {
                    vec![TxOp::RetractEntity {
                        e: EntityRef::Id(target_e),
                        valid_time: None,
                    }]
                } else {
                    let tid = EntityRef::TempId("spec_user".to_string());
                    vec![
                        TxOp::Add {
                            e: tid.clone(),
                            ident: ":u/handle".to_string(),
                            v: TxValue::Literal(Value::String(
                                STR_POOL[handle_idx % STR_POOL.len()].to_string(),
                            )),
                            valid_time: None,
                        },
                        TxOp::Add {
                            e: tid,
                            ident: ":u/score".to_string(),
                            v: TxValue::Literal(Value::Int64(
                                SCORE_POOL[score_idx % SCORE_POOL.len()],
                            )),
                            valid_time: None,
                        },
                    ]
                };

                let spec_time = tx_time;
                let mut oracle_clone = oracle.clone();
                let spec_res = db.with_at(tx_ops.clone(), spec_time);
                let oracle_res = oracle_clone.apply_ops(&tx_ops, spec_time);

                assert_eq!(
                    spec_res.is_ok(),
                    oracle_res.is_ok(),
                    "[{ctx}] SpeculativeWith parity mismatch: db_err={:?}, oracle={oracle_res:?}",
                    spec_res.as_ref().err()
                );

                if let (Ok(spec_db), Ok((oracle_tx_id, oracle_tempids))) = (spec_res, oracle_res) {
                    assert_eq!(
                        spec_db.tx_report.tx_id, oracle_tx_id,
                        "[{ctx}] SpeculativeWith TxId mismatch"
                    );
                    assert_eq!(
                        spec_db.tx_report.tempids.get("spec_user").copied(),
                        oracle_tempids.get("spec_user").copied(),
                        "[{ctx}] SpeculativeWith tempid mismatch"
                    );

                    let spec_actual = query_all_attrs_spec(&spec_db, None).await;
                    let spec_expected = oracle_clone.resolve_at(None, None);
                    assert_eq!(
                        spec_actual, spec_expected,
                        "[{ctx}] SpeculativeDb Now state diverged from cloned ReferenceDb"
                    );
                }

                // Confirm live DB was completely unaffected by speculative fork
                let live_actual = query_all_attrs(&db, None).await;
                let live_expected = oracle.resolve_at(None, None);
                assert_eq!(
                    live_actual, live_expected,
                    "[{ctx}] Live MesoDb was mutated by SpeculativeWith"
                );
            }
        }
    }

    // Final exhaustive verification at end of every sequence
    verify_all_now(&db, &oracle, "final_now").await;
    verify_reverse_pull(&db, &oracle, 1, "final_reverse_pull_1").await;
    verify_range_and_join(&db, &oracle, -25, 25, 1, "final_range_join").await;

    if let Some(&last_tx) = recorded_tx_ids.last() {
        let mid_tx = recorded_tx_ids[recorded_tx_ids.len() / 2];
        verify_2d_as_of(&db, &oracle, 250, mid_tx, "final_2d_mid").await;
        verify_2d_as_of(&db, &oracle, 450, last_tx, "final_2d_last").await;
    }

    db.shutdown().await.expect("final shutdown failed");
}

// =========================================================================
// 6. Crash & Torn-Tail Recovery Fuzz Test
// =========================================================================

#[derive(Debug, Clone)]
struct SimpleWrite {
    e: u64,
    attr_idx: usize,
    val_idx: usize,
    is_many: bool,
    op: bool,
}

impl SimpleWrite {
    fn to_fact(&self) -> Fact {
        if self.is_many {
            Fact {
                e: self.e,
                ident: ":u/tag".to_string(),
                v: Value::String(STR_POOL[self.val_idx % STR_POOL.len()].to_string()),
                op: self.op,
                cas_old_v: None,
                valid_time: None,
            }
        } else {
            make_one_fact(self.e, self.attr_idx, self.val_idx, self.op, None)
        }
    }
}

#[derive(Debug, Clone)]
enum WalCorruption {
    Truncate(usize),
    AppendGarbage(Vec<u8>),
    FlipLastBit { byte_from_end: usize, bit: u8 },
}

fn arb_simple_write() -> impl Strategy<Value = SimpleWrite> {
    (
        1u64..=6,
        0usize..4,
        0usize..16,
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(|(e, attr_idx, val_idx, is_many, op)| SimpleWrite {
            e,
            attr_idx,
            val_idx,
            is_many,
            op,
        })
}

fn arb_wal_corruption() -> impl Strategy<Value = WalCorruption> {
    prop_oneof![
        (1usize..=32).prop_map(WalCorruption::Truncate),
        prop::collection::vec(any::<u8>(), 1..=64).prop_map(WalCorruption::AppendGarbage),
        (1usize..=8, 0u8..8)
            .prop_map(|(byte_from_end, bit)| WalCorruption::FlipLastBit { byte_from_end, bit }),
    ]
}

fn apply_wal_corruption(wal_path: &Path, corruption: &WalCorruption) {
    let mut bytes = std::fs::read(wal_path).expect("failed to read WAL file for corruption");
    assert!(
        !bytes.is_empty(),
        "WAL file must be non-empty before injecting torn-tail corruption"
    );

    match corruption {
        WalCorruption::Truncate(n) => {
            let cut = (*n).min(bytes.len());
            let new_len = bytes.len() - cut;
            bytes.truncate(new_len);
            std::fs::write(wal_path, &bytes).expect("failed to write truncated WAL");
        }
        WalCorruption::AppendGarbage(garbage) => {
            let mut f = OpenOptions::new()
                .append(true)
                .open(wal_path)
                .expect("failed to open WAL for garbage append");
            f.write_all(garbage)
                .expect("failed to append garbage to WAL");
            f.sync_all().expect("failed to sync corrupted WAL");
        }
        WalCorruption::FlipLastBit { byte_from_end, bit } => {
            let idx = bytes.len().saturating_sub(*byte_from_end);
            bytes[idx] ^= 1u8 << bit;
            std::fs::write(wal_path, &bytes).expect("failed to write bit-flipped WAL");
        }
    }
}

fn run_torn_tail_survival(
    pre_flush_writes: Vec<SimpleWrite>,
    do_mid_flush: bool,
    post_flush_writes: Vec<SimpleWrite>,
    corruption: WalCorruption,
) {
    let dir = tempdir().expect("failed to create tempdir");
    let wal_path = dir.path().join("wal");

    let rt1 = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build rt1");

    let (flushed_snapshot, post_flush_snapshots, touched_post_flush) = rt1.block_on(async {
        let db = MesoDb::open(&wal_path, build_fuzz_schema(), Config::default())
            .expect("initial MesoDb::open failed");
        let mut oracle = ReferenceDb::new();
        let mut tx_time: i64 = 1000;
        let mid_idx = pre_flush_writes.len() / 2;

        // 1. Pre-flush transactions + 1..=2 flushes
        for (idx, w) in pre_flush_writes.iter().enumerate() {
            let fact = w.to_fact();
            let cur_ts = tx_time;
            tx_time += 100;
            let db_res = db.transact_at(vec![fact.clone()], cur_ts).await;
            let oracle_res = oracle.apply_tx(&[fact], cur_ts);
            assert_eq!(db_res.is_ok(), oracle_res.is_ok());

            if do_mid_flush && idx == mid_idx {
                db.flush().await.expect("mid flush failed");
            }
        }
        db.flush().await.expect("pre-crash flush failed");

        let flushed_snapshot = oracle.resolve_at(None, None);
        let mut post_flush_snapshots = vec![flushed_snapshot.clone()];
        let mut touched_post_flush: BTreeSet<u64> = BTreeSet::new();
        let mut wrote_any_post_flush_datom = false;

        // 2. Post-flush unflushed transactions (remain in WAL only)
        for w in &post_flush_writes {
            let fact = w.to_fact();
            let cur_ts = tx_time;
            tx_time += 100;
            let db_res = db.transact_at(vec![fact.clone()], cur_ts).await;
            let oracle_res = oracle.apply_tx(std::slice::from_ref(&fact), cur_ts);
            assert_eq!(db_res.is_ok(), oracle_res.is_ok());
            if let Ok(report) = db_res
                && report.datoms_written > 0
            {
                wrote_any_post_flush_datom = true;
                touched_post_flush.insert(fact.e);
                post_flush_snapshots.push(oracle.resolve_at(None, None));
            }
        }

        // Guarantee at least 1 unflushed WAL frame exists before tearing the tail
        if !wrote_any_post_flush_datom {
            let sentinel_score = match oracle.resolve_one_at(6, ":u/score", i64::MAX, None) {
                Some(Value::Int64(42)) => 43,
                _ => 42,
            };
            let fact = Fact {
                e: 6,
                ident: ":u/score".to_string(),
                v: Value::Int64(sentinel_score),
                op: true,
                cas_old_v: None,
                valid_time: None,
            };
            let cur_ts = tx_time;
            let report = db
                .transact_at(vec![fact.clone()], cur_ts)
                .await
                .expect("sentinel post-flush write failed");
            oracle
                .apply_tx(&[fact], cur_ts)
                .expect("oracle sentinel write failed");
            assert!(report.datoms_written > 0);
            touched_post_flush.insert(6);
            post_flush_snapshots.push(oracle.resolve_at(None, None));
        }

        // Drop MesoDb WITHOUT calling shutdown() to simulate an unclean crash
        drop(db);
        tokio::task::yield_now().await;

        (flushed_snapshot, post_flush_snapshots, touched_post_flush)
    });
    drop(rt1);

    // 3. Inject WAL tail corruption while the database is closed
    apply_wal_corruption(&wal_path, &corruption);

    // 4. Reopen in a fresh runtime: MUST succeed without panicking
    let rt2 = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build rt2");

    rt2.block_on(async {
        let recovered = MesoDb::open(&wal_path, build_fuzz_schema(), Config::default())
            .expect("MesoDb::open must cleanly survive WAL torn-tail corruption");

        let recovered_state = query_all_attrs(&recovered, None).await;

        // Every entity flushed before the torn tail (and not mutated post-flush)
        // MUST match the pre-crash flushed snapshot identically.
        for e in ENTITY_IDS {
            if !touched_post_flush.contains(&e) {
                let got_e: BTreeSet<_> = recovered_state
                    .iter()
                    .filter(|(eid, _, _)| *eid == e)
                    .cloned()
                    .collect();
                let exp_e: BTreeSet<_> = flushed_snapshot
                    .iter()
                    .filter(|(eid, _, _)| *eid == e)
                    .cloned()
                    .collect();
                assert_eq!(
                    got_e, exp_e,
                    "Flushed entity {e} diverged after WAL corruption {corruption:?}"
                );
            }
        }

        // The entire recovered database must equal an exact atomic prefix of
        // committed transactions (zero half-applied or corrupted frames).
        assert!(
            post_flush_snapshots.contains(&recovered_state),
            "Recovered state is not a valid atomic transaction prefix after corruption {corruption:?}.\nGot: {recovered_state:?}\nValid prefixes: {post_flush_snapshots:?}"
        );

        recovered
            .shutdown()
            .await
            .expect("post-recovery shutdown failed");
    });
}

// =========================================================================
// 7. Proptest Entry Points
// =========================================================================

proptest! {
    #![proptest_config(fuzz_proptest_config())]

    #[test]
    fn proptest_stateful_differential_oracle(
        ops in prop::collection::vec(arb_fuzz_op(), 15..=45)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime");
        rt.block_on(run_differential_sequence(ops));
    }

    #[test]
    fn proptest_wal_and_btree_torn_tail_survival(
        pre_flush in prop::collection::vec(arb_simple_write(), 5..=15),
        do_mid_flush in any::<bool>(),
        post_flush in prop::collection::vec(arb_simple_write(), 1..=3),
        corruption in arb_wal_corruption(),
    ) {
        run_torn_tail_survival(pre_flush, do_mid_flush, post_flush, corruption);
    }
}
