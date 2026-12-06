use rkyv::{Archive, Deserialize, Serialize};
use std::{cmp::Ordering, fmt};

use crate::error::MesoError;

pub type Result<T> = std::result::Result<T, MesoError>;

pub type EntityId = u64;
pub type AttributeId = u32;
pub type TxId = u64;
pub type TimestampMicros = i64;

pub const CANONICAL_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;
pub const MAX_DECIMAL_SCALE: u8 = 38;

#[inline(always)]
pub fn canonicalize_f64(v: f64) -> f64 {
    if v == 0.0 {
        0.0 // Collapses -0.0 -> +0.0
    } else if v.is_nan() {
        f64::from_bits(CANONICAL_NAN_BITS)
    } else {
        v
    }
}

#[inline]
pub fn normalize_decimal(mut mantissa: i128, mut scale: u8) -> (i128, u8) {
    if scale > MAX_DECIMAL_SCALE {
        scale = MAX_DECIMAL_SCALE;
    }
    if mantissa == 0 {
        return (0, 0);
    }
    while scale > 0 && mantissa % 10 == 0 {
        mantissa /= 10;
        scale -= 1;
    }
    (mantissa, scale)
}

pub fn encode_decimal_bytes(mantissa: i128, scale: u8) -> [u8; 17] {
    let (m, s) = normalize_decimal(mantissa, scale);
    let mut out = [0u8; 17];
    out[..16].copy_from_slice(&m.to_le_bytes());
    out[16] = s;
    out
}

pub fn decode_decimal_bytes(bytes: &[u8]) -> Result<(i128, u8)> {
    if bytes.len() != 17 {
        return Err(MesoError::CorruptedData(format!(
            "Invalid decimal byte length: expected 17, got {}",
            bytes.len()
        )));
    }
    let mut mantissa_bytes = [0u8; 16];
    mantissa_bytes.copy_from_slice(&bytes[..16]);
    let mantissa = i128::from_le_bytes(mantissa_bytes);
    let scale = bytes[16];
    if scale > MAX_DECIMAL_SCALE {
        return Err(MesoError::CorruptedData(format!(
            "Invalid decimal scale: {} exceeds maximum {}",
            scale, MAX_DECIMAL_SCALE
        )));
    }
    Ok(normalize_decimal(mantissa, scale))
}

pub fn format_decimal(mantissa: i128, scale: u8) -> String {
    let (m, s) = normalize_decimal(mantissa, scale);
    if s == 0 {
        return m.to_string();
    }
    let neg = m < 0;
    let digits = m.unsigned_abs().to_string();
    let scale_usize = s as usize;
    let sign = if neg { "-" } else { "" };

    if digits.len() <= scale_usize {
        let zeros = "0".repeat(scale_usize - digits.len());
        format!("{sign}0.{zeros}{digits}")
    } else {
        let split = digits.len() - scale_usize;
        format!("{sign}{}.{}", &digits[..split], &digits[split..])
    }
}

fn cmp_decimal(m1: i128, s1: u8, m2: i128, s2: u8) -> Ordering {
    let (m1, s1) = normalize_decimal(m1, s1);
    let (m2, s2) = normalize_decimal(m2, s2);

    if m1 == 0 && m2 == 0 {
        return Ordering::Equal;
    }
    match (m1.cmp(&0), m2.cmp(&0)) {
        (Ordering::Less, Ordering::Equal | Ordering::Greater) => return Ordering::Less,
        (Ordering::Equal, Ordering::Greater) => return Ordering::Less,
        (Ordering::Equal | Ordering::Greater, Ordering::Less) => return Ordering::Greater,
        (Ordering::Greater, Ordering::Equal) => return Ordering::Greater,
        _ => {}
    }

    // Both values have the same non-zero sign and scales <= 38.
    // 10_i128.pow(38) < i128::MAX, so splitting into integer and remainder parts
    // guarantees overflow-free exact comparison across all valid scales.
    let d1 = 10_i128.pow(u32::from(s1));
    let d2 = 10_i128.pow(u32::from(s2));

    let int1 = m1 / d1;
    let int2 = m2 / d2;
    match int1.cmp(&int2) {
        Ordering::Equal => {
            let rem1 = m1 % d1;
            let rem2 = m2 % d2;
            match s1.cmp(&s2) {
                Ordering::Equal => rem1.cmp(&rem2),
                Ordering::Less => {
                    let factor = 10_i128.pow(u32::from(s2 - s1));
                    (rem1 * factor).cmp(&rem2)
                }
                Ordering::Greater => {
                    let factor = 10_i128.pow(u32::from(s1 - s2));
                    rem1.cmp(&(rem2 * factor))
                }
            }
        }
        ord => ord,
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
pub enum Value {
    Boolean(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Ref(EntityId),
    Timestamp(TimestampMicros),
    Uuid([u8; 16]),
    Keyword(String),
    Decimal { mantissa: i128, scale: u8 },
    Bytes(Vec<u8>),
}

impl Value {
    pub fn decimal(mantissa: i128, scale: u8) -> Self {
        let (mantissa, scale) = normalize_decimal(mantissa, scale);
        Value::Decimal { mantissa, scale }
    }

    fn variant_order(&self) -> u8 {
        match self {
            Value::Boolean(_) => 0,
            Value::Int64(_) => 1,
            Value::Float64(_) => 2,
            Value::String(_) => 3,
            Value::Ref(_) => 4,
            Value::Timestamp(_) => 5,
            Value::Uuid(_) => 6,
            Value::Keyword(_) => 7,
            Value::Decimal { .. } => 8,
            Value::Bytes(_) => 9,
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Boolean(a), Value::Boolean(b)) => a == b,
            (Value::Int64(a), Value::Int64(b)) => a == b,
            (Value::Float64(a), Value::Float64(b)) => {
                canonicalize_f64(*a).to_bits() == canonicalize_f64(*b).to_bits()
            }
            (Value::String(a), Value::String(b)) => a == b,
            (Value::Ref(a), Value::Ref(b)) => a == b,
            (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
            (Value::Uuid(a), Value::Uuid(b)) => a == b,
            (Value::Keyword(a), Value::Keyword(b)) => a == b,
            (
                Value::Decimal {
                    mantissa: m1,
                    scale: s1,
                },
                Value::Decimal {
                    mantissa: m2,
                    scale: s2,
                },
            ) => normalize_decimal(*m1, *s1) == normalize_decimal(*m2, *s2),
            (Value::Bytes(a), Value::Bytes(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
            (Value::Int64(a), Value::Int64(b)) => a.cmp(b),
            (Value::Float64(a), Value::Float64(b)) => {
                canonicalize_f64(*a).total_cmp(&canonicalize_f64(*b))
            }
            (Value::String(a), Value::String(b)) => a.cmp(b),
            (Value::Ref(a), Value::Ref(b)) => a.cmp(b),
            (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
            (Value::Uuid(a), Value::Uuid(b)) => a.cmp(b),
            (Value::Keyword(a), Value::Keyword(b)) => a.cmp(b),
            (
                Value::Decimal {
                    mantissa: m1,
                    scale: s1,
                },
                Value::Decimal {
                    mantissa: m2,
                    scale: s2,
                },
            ) => cmp_decimal(*m1, *s1, *m2, *s2),
            (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
            _ => self.variant_order().cmp(&other.variant_order()),
        }
    }
}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl std::hash::Hash for Value {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Value::Boolean(b) => b.hash(state),
            Value::Int64(i) => i.hash(state),
            Value::Float64(f) => canonicalize_f64(*f).to_bits().hash(state),
            Value::String(s) => s.hash(state),
            Value::Ref(r) => r.hash(state),
            Value::Timestamp(t) => t.hash(state),
            Value::Uuid(u) => u.hash(state),
            Value::Keyword(k) => k.hash(state),
            Value::Decimal { mantissa, scale } => {
                let (m, s) = normalize_decimal(*mantissa, *scale);
                m.hash(state);
                s.hash(state);
            }
            Value::Bytes(b) => b.hash(state),
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Boolean(b) => write!(f, "{}", b),
            Value::Int64(i) => write!(f, "{}", i),
            Value::Float64(v) => write!(f, "{}", canonicalize_f64(*v)),
            Value::String(s) => write!(f, "\"{}\"", s),
            Value::Ref(r) => write!(f, "Ref({})", r),
            Value::Timestamp(t) => write!(f, "Inst({})", t),
            Value::Uuid(u) => write!(f, "Uuid({:?})", u),
            Value::Keyword(k) => write!(f, "{}", k),
            Value::Decimal { mantissa, scale } => {
                write!(f, "{}", format_decimal(*mantissa, *scale))
            }
            Value::Bytes(b) => {
                write!(f, "Bytes(")?;
                for byte in b {
                    write!(f, "{:02x}", byte)?;
                }
                write!(f, ")")
            }
        }
    }
}

#[cfg(test)]
mod tests {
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
}
