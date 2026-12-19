// mesodb-core/src/index.rs

//! In-memory bitemporal timeline index (`IndexManager`) for uncompacted writes and uniqueness checks.
//!
//! # Timeline & Uniqueness Invariants
//! - Each `Timeline` (`Vec<(i64, Option<T>)>`) is kept sorted in non-decreasing `valid_time` order.
//! - Chronological inserts append in O(1) amortized; out-of-order backdated inserts place the new
//!   event strictly *after* any existing events at the same `valid_time` (`partition_point(|&(t, _)| t <= valid_time)`)
//!   so newer transactions always win reverse-order lookups.
//! - The two-level `unique_index` (`AttributeId -> Value -> Timeline<EntityId>`) enables zero-clone
//!   `&Value` lookups for `SQL:2011 WITHOUT OVERLAPS` conflict validation.

use ahash::AHashMap;

use crate::types::{AttributeId, EntityId, Value};

#[cfg(test)]
#[path = "tests/index_tests.rs"]
mod tests;

/// Chronologically ordered `(valid_time, Option<T>)` event log where `None` marks a retraction.
pub type Timeline<T> = Vec<(i64, Option<T>)>;

/// In-memory bitemporal timeline index for recent uncompacted datoms, multi-valued sets, and unique constraints.
#[derive(Debug, Default, Clone)]
pub struct IndexManager {
    /// Flattened EAVT Index: (`EntityId`, `AttributeId`) -> flat timeline vector
    pub eavt: AHashMap<(EntityId, AttributeId), Timeline<Value>>,

    /// Multi-valued EAVT Index: (`EntityId`, `AttributeId`, Value) -> membership timeline
    pub eavt_many: AHashMap<(EntityId, AttributeId, Value), Timeline<()>>,

    /// Two-Level Unique Index: `AttributeId` -> Value -> flat timeline vector
    /// This structure allows us to query by `&Value` without cloning!
    pub unique_index: AHashMap<AttributeId, AHashMap<Value, Timeline<EntityId>>>,
}

impl IndexManager {
    /// Creates an empty [`IndexManager`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Fast-path chronological insertion. If an out-of-order time-travel fact arrives,
    /// it inserts strictly after any existing events at the same `valid_time` so newer
    /// transactions win reverse lookups.
    #[inline(always)]
    fn insert_timeline<T>(timeline: &mut Timeline<T>, valid_time: i64, val: Option<T>) {
        if timeline
            .last()
            .is_none_or(|(last_t, _)| *last_t <= valid_time)
        {
            timeline.push((valid_time, val));
        } else {
            let pos = timeline.partition_point(|&(t, _)| t <= valid_time);
            timeline.insert(pos, (valid_time, val));
        }
    }

    /// Inserts a `Cardinality::One` assertion `(e, a, v)` at `valid_time`, updating `unique_index` if `is_unique`.
    pub fn insert(
        &mut self,
        e: EntityId,
        a: AttributeId,
        v: Value,
        is_unique: bool,
        valid_time: i64,
    ) {
        let eavt_timeline = self.eavt.entry((e, a)).or_default();
        Self::insert_timeline(eavt_timeline, valid_time, Some(v.clone()));

        if is_unique {
            let unique_timeline = self
                .unique_index
                .entry(a)
                .or_default()
                .entry(v)
                .or_default();
            Self::insert_timeline(unique_timeline, valid_time, Some(e));
        }
    }

    /// Records a `Cardinality::One` retraction for `(e, a, v)` at `valid_time`, updating `unique_index` if `is_unique`.
    pub fn remove(
        &mut self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        is_unique: bool,
        valid_time: i64,
    ) {
        let eavt_timeline = self.eavt.entry((e, a)).or_default();
        Self::insert_timeline(eavt_timeline, valid_time, None);

        if is_unique && let Some(val_map) = self.unique_index.get_mut(&a) {
            let unique_timeline = val_map.entry(v.clone()).or_default();
            Self::insert_timeline(unique_timeline, valid_time, None);
        }
    }

    /// Records membership of `v` in the `Cardinality::Many` set `(e, a)` starting at `valid_time`.
    pub fn insert_many(&mut self, e: EntityId, a: AttributeId, v: Value, valid_time: i64) {
        let timeline = self.eavt_many.entry((e, a, v)).or_default();
        Self::insert_timeline(timeline, valid_time, Some(()));
    }

    /// Records retraction of `v` from the `Cardinality::Many` set `(e, a)` starting at `valid_time`.
    pub fn remove_many(&mut self, e: EntityId, a: AttributeId, v: Value, valid_time: i64) {
        let timeline = self.eavt_many.entry((e, a, v)).or_default();
        Self::insert_timeline(timeline, valid_time, None);
    }

    /// Returns `true` if `v` is currently a live member of `(e, a)` as of `valid_time`.
    pub fn has_many_value_at(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> bool {
        self.eavt_many
            .get(&(e, a, v.clone()))
            .and_then(|timeline| timeline.iter().rev().find(|(t, _)| *t <= valid_time))
            .is_some_and(|(_, opt_present)| opt_present.is_some())
    }

    /// Returns the effective `Cardinality::One` value for `(e, a)` at `valid_time`, or `None` if absent/retracted.
    pub fn get_value_at(&self, e: EntityId, a: AttributeId, valid_time: i64) -> Option<&Value> {
        self.eavt
            .get(&(e, a))
            .and_then(|timeline| {
                // Reverse search is instant because timelines are almost always 1-2 items long
                timeline.iter().rev().find(|(t, _)| *t <= valid_time)
            })
            .and_then(|(_, opt_v)| opt_v.as_ref())
    }

    /// Inserts a `Cardinality::Many` assertion `(e, a, v)` at `valid_time` and records `unique_index` ownership if `is_unique`.
    pub fn insert_many_with_unique(
        &mut self,
        e: EntityId,
        a: AttributeId,
        v: Value,
        is_unique: bool,
        valid_time: i64,
    ) {
        if is_unique {
            let unique_timeline = self
                .unique_index
                .entry(a)
                .or_default()
                .entry(v.clone())
                .or_default();
            Self::insert_timeline(unique_timeline, valid_time, Some(e));
        }
        self.insert_many(e, a, v, valid_time);
    }

    /// Retracts a `Cardinality::Many` assertion `(e, a, v)` at `valid_time` and clears `unique_index` ownership if `is_unique`.
    pub fn remove_many_with_unique(
        &mut self,
        e: EntityId,
        a: AttributeId,
        v: Value,
        is_unique: bool,
        valid_time: i64,
    ) {
        if is_unique {
            let unique_timeline = self
                .unique_index
                .entry(a)
                .or_default()
                .entry(v.clone())
                .or_default();
            Self::insert_timeline(unique_timeline, valid_time, None);
        }
        self.remove_many(e, a, v, valid_time);
    }

    /// Returns the live owner `EntityId` of unique `(a, v)` at `valid_time`, verifying the owner still holds `v`.
    pub fn get_owner_of_unique_at(
        &self,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Option<EntityId> {
        let timeline = self.unique_index.get(&a)?.get(v)?;
        for (t, opt_e) in timeline.iter().rev() {
            if *t <= valid_time
                && let Some(owner) = opt_e
                && (self.get_value_at(*owner, a, valid_time) == Some(v)
                    || self.has_many_value_at(*owner, a, v, valid_time))
            {
                return Some(*owner);
            }
        }
        None
    }

    /// Checks `SQL:2011 WITHOUT OVERLAPS` uniqueness over `[valid_time, next_requester_event)` for `(a, v)`.
    ///
    /// Returns `Some(conflicting_owner)` if another entity holds `(a, v)` at any point before
    /// `requester`'s next state transition on `(requester, a)` (or `i64::MAX` if none exists).
    /// *(replaces existing doc comment)*
    pub fn get_future_unique_conflict(
        &self,
        a: AttributeId,
        v: &Value,
        requester: EntityId,
        valid_time: i64,
    ) -> Option<EntityId> {
        let end_vt_one = self
            .eavt
            .get(&(requester, a))
            .and_then(|tl| tl.iter().find(|&&(t, _)| t > valid_time).map(|&(t, _)| t));
        let end_vt_many = self
            .eavt_many
            .get(&(requester, a, v.clone()))
            .and_then(|tl| tl.iter().find(|&&(t, _)| t > valid_time).map(|&(t, _)| t));
        let end_vt = match (end_vt_one, end_vt_many) {
            (Some(t1), Some(t2)) => t1.min(t2),
            (Some(t1), None) => t1,
            (None, Some(t2)) => t2,
            (None, None) => i64::MAX,
        };

        if let Some(timeline) = self.unique_index.get(&a).and_then(|m| m.get(v)) {
            for (t, opt_owner) in timeline {
                if *t >= valid_time
                    && *t < end_vt
                    && let Some(owner) = opt_owner
                    && *owner != requester
                    && (self.get_value_at(*owner, a, *t) == Some(v)
                        || self.has_many_value_at(*owner, a, v, *t))
                {
                    return Some(*owner);
                }
            }
        }
        None
    }

    /// Returns all `(AttributeId, Option<Value>)` candidate keys currently tracked in memory for `e`.
    /// - `None` indicates a `Cardinality::One` key `(e, a)`.
    /// - `Some(v)` indicates a `Cardinality::Many` key `(e, a, v)`.
    pub fn entity_attr_candidates(&self, e: EntityId) -> Vec<(AttributeId, Option<Value>)> {
        let mut out = Vec::new();
        for &(ent, a) in self.eavt.keys() {
            if ent == e {
                out.push((a, None));
            }
        }
        for (ent, a, v) in self.eavt_many.keys() {
            if *ent == e {
                out.push((*a, Some(v.clone())));
            }
        }
        out
    }

    /// Returns all `(source_entity, attr_id)` pairs in memory that have referenced `target_e`.
    pub fn incoming_ref_candidates(&self, target_e: EntityId) -> Vec<(EntityId, AttributeId)> {
        let mut out = Vec::new();
        for (&(src_e, a), timeline) in &self.eavt {
            if timeline
                .iter()
                .any(|(_, opt_v)| matches!(opt_v, Some(Value::Ref(r)) if *r == target_e))
            {
                out.push((src_e, a));
            }
        }
        for (src_e, a, v) in self.eavt_many.keys() {
            if matches!(v, Value::Ref(r) if *r == target_e) {
                out.push((*src_e, *a));
            }
        }
        out
    }

    /// Returns all `(valid_from, Value)` assertions in memory for `(e, a)` whose `valid_from`
    /// lies strictly within `(start_vt, end_vt)`.
    pub fn assertions_in_open_range(
        &self,
        e: EntityId,
        a: AttributeId,
        start_vt: i64,
        end_vt: i64,
    ) -> Vec<(i64, Value)> {
        let mut out = Vec::new();
        if let Some(tl) = self.eavt.get(&(e, a)) {
            for (t, opt_v) in tl {
                if *t > start_vt
                    && *t < end_vt
                    && let Some(v) = opt_v
                {
                    out.push((*t, v.clone()));
                }
            }
        }
        for ((ent, attr, v), tl) in &self.eavt_many {
            if *ent == e && *attr == a {
                for (t, opt_present) in tl {
                    if *t > start_vt && *t < end_vt && opt_present.is_some() {
                        out.push((*t, v.clone()));
                    }
                }
            }
        }
        out.sort_unstable_by(|lhs, rhs| (lhs.0, &lhs.1).cmp(&(rhs.0, &rhs.1)));
        out.dedup();
        out
    }

    /// Convenience method: gets the latest known value by querying at the end of time.
    pub fn get_current_value(&self, e: EntityId, a: AttributeId) -> Option<&Value> {
        self.get_value_at(e, a, i64::MAX)
    }

    /// Convenience method: gets the latest known owner by querying at the end of time.
    pub fn get_owner_of_unique(&self, a: AttributeId, v: &Value) -> Option<EntityId> {
        self.get_owner_of_unique_at(a, v, i64::MAX)
    }

    /// Physically removes all in-memory index entries belonging to `entity_id`
    /// or referencing `Value::Ref(entity_id)`.
    pub fn evict_entity(&mut self, entity_id: EntityId) {
        self.eavt.retain(|&(ent, _), tl| {
            if ent == entity_id {
                return false;
            }
            tl.retain(|(_, opt_v)| !matches!(opt_v, Some(Value::Ref(r)) if *r == entity_id));
            !tl.is_empty()
        });

        self.eavt_many
            .retain(|(ent, _, v), _| *ent != entity_id && *v != Value::Ref(entity_id));

        for val_map in self.unique_index.values_mut() {
            val_map.retain(|v, tl| {
                if *v == Value::Ref(entity_id) {
                    return false;
                }
                tl.retain(|(_, opt_owner)| *opt_owner != Some(entity_id));
                tl.iter().any(|(_, opt_owner)| opt_owner.is_some())
            });
        }
        self.unique_index.retain(|_, val_map| !val_map.is_empty());
    }
}
