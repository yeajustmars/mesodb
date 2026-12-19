// mesodb-core/src/datom.rs

use rkyv::{Archive, Deserialize, Serialize};

use crate::types::{AttributeId, EntityId, TimestampMicros, TxId, Value};

#[cfg(test)]
#[path = "tests/datom_tests.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct Datom {
    pub e: EntityId,
    pub a: AttributeId,
    pub v: Value,
    pub t: TxId,
    pub tx_time: TimestampMicros,
    pub op: bool,
    pub valid_from: TimestampMicros,
    pub valid_to: TimestampMicros,
}

impl Datom {
    pub fn assert(
        e: EntityId,
        a: AttributeId,
        v: Value,
        t: TxId,
        tx_time: TimestampMicros,
        valid_from: TimestampMicros,
    ) -> Self {
        Self {
            e,
            a,
            v,
            t,
            tx_time,
            op: true,
            valid_from,
            valid_to: i64::MAX,
        }
        // Assertions are valid until the end of time (or until retracted)
    }

    pub fn retract(
        e: EntityId,
        a: AttributeId,
        v: Value,
        t: TxId,
        tx_time: TimestampMicros,
        valid_from: TimestampMicros,
    ) -> Self {
        Self {
            e,
            a,
            v,
            t,
            tx_time,
            op: false,
            valid_from,
            valid_to: valid_from, // Retractions immediately close their own interval
        }
    }
}
