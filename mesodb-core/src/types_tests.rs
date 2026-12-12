// mesodb-core/src/types_tests.rs

use super::*;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

fn std_hash(v: &Value) -> u64 {
    let mut hasher = DefaultHasher::new();
    v.hash(&mut hasher);
    hasher.finish()
}

#[test]
fn test_canonical_float_zero_and_nan() {
    let neg_zero = Value::Float64(-0.0);
    let pos_zero = Value::Float64(0.0);

    assert_eq!(neg_zero, pos_zero);
    assert_eq!(std_hash(&neg_zero), std_hash(&pos_zero));
    assert_eq!(neg_zero.cmp(&pos_zero), Ordering::Equal);

    let nan_a = Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001));
    let nan_b = Value::Float64(f64::from_bits(0xfff8_0000_0000_0042));

    assert_eq!(nan_a, nan_b);
    assert_eq!(std_hash(&nan_a), std_hash(&nan_b));
    assert_eq!(nan_a.cmp(&nan_b), Ordering::Equal);
    assert_eq!(
        canonicalize_f64(f64::from_bits(0xfff8_0000_0000_0042)).to_bits(),
        CANONICAL_NAN_BITS
    );
}

#[test]
fn test_decimal_normalization_and_ordering() {
    let d_1_50 = Value::decimal(150, 2);
    let d_1_5 = Value::decimal(15, 1);
    assert_eq!(d_1_50, d_1_5);
    assert_eq!(std_hash(&d_1_50), std_hash(&d_1_5));
    assert_eq!(d_1_50.cmp(&d_1_5), Ordering::Equal);

    let d_zero_2 = Value::decimal(0, 2);
    let d_zero_0 = Value::decimal(0, 0);
    assert_eq!(d_zero_2, d_zero_0);
    assert_eq!(std_hash(&d_zero_2), std_hash(&d_zero_0));

    let d_1_55 = Value::decimal(155, 2);
    let d_neg_1_5 = Value::decimal(-15, 1);
    let d_neg_1_55 = Value::decimal(-155, 2);
    assert!(d_1_5 < d_1_55);
    assert!(d_neg_1_55 < d_neg_1_5);
    assert!(d_neg_1_5 < d_zero_0);
    assert!(d_zero_0 < d_1_5);

    let encoded = encode_decimal_bytes(150, 2);
    let (m, s) = decode_decimal_bytes(&encoded).unwrap();
    assert_eq!((m, s), (15, 1));
    assert_eq!(format_decimal(12345, 2), "123.45");
    assert_eq!(format_decimal(-5, 2), "-0.05");
    assert_eq!(format_decimal(150, 2), "1.5");
}

#[test]
fn test_keyword_distinct_from_string() {
    let kw = Value::Keyword(":a".into());
    let s = Value::String(":a".into());
    assert_ne!(kw, s);
    assert_ne!(kw.cmp(&s), Ordering::Equal);
}
