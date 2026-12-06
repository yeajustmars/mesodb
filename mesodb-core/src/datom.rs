// mesodb-core/src/datom.rs

use rkyv::{Archive, Deserialize, Serialize};

use crate::types::{AttributeId, EntityId, TimestampMicros, TxId, Value};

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;

    #[test]
    fn test_datom_assertion_creation() {
        let tx_time = 1_600_000_000;
        let valid_from = 1_599_000_000;
        let datom = Datom::assert(
            1001,
            50,
            Value::String("Alice".to_string()),
            1,
            tx_time,
            valid_from,
        );

        assert_eq!(datom.e, 1001);
        assert!(datom.op);
        assert_eq!(datom.tx_time, tx_time);
        assert_eq!(datom.valid_from, valid_from);
        assert_eq!(datom.valid_to, i64::MAX);
    }

    #[test]
    fn test_datom_retraction_creation() {
        let tx_time = 1_600_000_500;
        let ret_time = 1_600_000_400;
        let datom = Datom::retract(
            1001,
            50,
            Value::String("Alice".to_string()),
            2,
            tx_time,
            ret_time,
        );

        assert!(!datom.op);
        assert_eq!(datom.tx_time, tx_time);
        assert_eq!(datom.valid_from, ret_time);
        assert_eq!(datom.valid_to, ret_time);
    }

    #[test]
    fn test_datom_equality() {
        let d1 = Datom::assert(1, 10, Value::Int64(100), 1, 5000, 5000);
        let d2 = Datom::assert(1, 10, Value::Int64(100), 1, 5000, 5000);
        let d3 = Datom::assert(1, 10, Value::Int64(101), 1, 5000, 5000);

        assert_eq!(d1, d2);
        assert_ne!(d1, d3);
    }
}
