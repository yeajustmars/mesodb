// mesodb-core/src/index.rs

use ahash::AHashMap;

use crate::types::{AttributeId, EntityId, Value};

#[cfg(test)]
#[path = "index_tests.rs"]
mod tests;

pub type Timeline<T> = Vec<(i64, Option<T>)>;

#[derive(Debug, Default, Clone)]
pub struct IndexManager {
    /// Flattened EAVT Index: (EntityId, AttributeId) -> flat timeline vector
    pub eavt: AHashMap<(EntityId, AttributeId), Timeline<Value>>,

    /// Multi-valued EAVT Index: (EntityId, AttributeId, Value) -> membership timeline
    pub eavt_many: AHashMap<(EntityId, AttributeId, Value), Timeline<()>>,

    /// Two-Level Unique Index: AttributeId -> Value -> flat timeline vector
    /// This structure allows us to query by `&Value` without cloning!
    pub unique_index: AHashMap<AttributeId, AHashMap<Value, Timeline<EntityId>>>,
}

impl IndexManager {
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

    pub fn insert_many(&mut self, e: EntityId, a: AttributeId, v: Value, valid_time: i64) {
        let timeline = self.eavt_many.entry((e, a, v)).or_default();
        Self::insert_timeline(timeline, valid_time, Some(()));
    }

    pub fn remove_many(&mut self, e: EntityId, a: AttributeId, v: Value, valid_time: i64) {
        let timeline = self.eavt_many.entry((e, a, v)).or_default();
        Self::insert_timeline(timeline, valid_time, None);
    }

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

    pub fn get_value_at(&self, e: EntityId, a: AttributeId, valid_time: i64) -> Option<&Value> {
        self.eavt
            .get(&(e, a))
            .and_then(|timeline| {
                // Reverse search is instant because timelines are almost always 1-2 items long
                timeline.iter().rev().find(|(t, _)| *t <= valid_time)
            })
            .and_then(|(_, opt_v)| opt_v.as_ref())
    }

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
                && self.get_value_at(*owner, a, valid_time) == Some(v)
            {
                return Some(*owner);
            }
        }
        None
    }

    /// SQL:2011 WITHOUT OVERLAPS validation bounded by `requester`'s next event on `(requester, a)`.
    pub fn get_future_unique_conflict(
        &self,
        a: AttributeId,
        v: &Value,
        requester: EntityId,
        valid_time: i64,
    ) -> Option<EntityId> {
        let end_vt = self
            .eavt
            .get(&(requester, a))
            .and_then(|tl| tl.iter().find(|&&(t, _)| t > valid_time).map(|&(t, _)| t))
            .unwrap_or(i64::MAX);

        if let Some(timeline) = self.unique_index.get(&a).and_then(|m| m.get(v)) {
            for (t, opt_owner) in timeline.iter() {
                if *t >= valid_time
                    && *t < end_vt
                    && let Some(owner) = opt_owner
                    && *owner != requester
                    && self.get_value_at(*owner, a, *t) == Some(v)
                {
                    return Some(*owner);
                }
            }
        }
        None
    }

    /// Convenience method: gets the latest known value by querying at the end of time.
    pub fn get_current_value(&self, e: EntityId, a: AttributeId) -> Option<&Value> {
        self.get_value_at(e, a, i64::MAX)
    }

    /// Convenience method: gets the latest known owner by querying at the end of time.
    pub fn get_owner_of_unique(&self, a: AttributeId, v: &Value) -> Option<EntityId> {
        self.get_owner_of_unique_at(a, v, i64::MAX)
    }
}
