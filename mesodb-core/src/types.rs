// mesodb-core/src/types.rs

//! Core primitive aliases, [`Value`] representation, and canonical numeric encoding utilities.

use std::{cmp::Ordering, fmt};

use rkyv::{Archive, Deserialize, Serialize};

use crate::error::MesoError;

#[cfg(test)]
#[path = "tests/types_tests.rs"]
mod tests;

/// Crate-wide convenience `Result` alias parameterized with [`MesoError`].
pub type Result<T> = std::result::Result<T, MesoError>;

/// Unique 64-bit unsigned identifier for an entity.
pub type EntityId = u64;
/// Compact 32-bit unsigned internal identifier for a schema attribute.
pub type AttributeId = u32;
/// Monotonically increasing 64-bit transaction identifier.
pub type TxId = u64;
/// Signed 64-bit timestamp in microseconds since the Unix epoch.
pub type TimestampMicros = i64;

/// Canonical quiet `NaN` bit pattern used for deterministic `f64` equality, ordering, and hashing.
pub const CANONICAL_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;
/// Maximum supported base-10 fractional scale for [`Value::Decimal`].
pub const MAX_DECIMAL_SCALE: u8 = 38;

#[inline(always)]
/// Canonicalizes an `f64` by collapsing `-0.0` to `+0.0` and normalizing all `NaN` bit patterns to [`CANONICAL_NAN_BITS`].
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
/// Normalizes a decimal `(mantissa, scale)` pair by clamping `scale` to [`MAX_DECIMAL_SCALE`],
/// collapsing zero to `(0, 0)`, and stripping trailing base-10 zeros.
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

/// Encodes a normalized decimal `(mantissa, scale)` pair into a 17-byte little-endian array
/// (`16` bytes mantissa + `1` byte scale).
pub fn encode_decimal_bytes(mantissa: i128, scale: u8) -> [u8; 17] {
    let (m, s) = normalize_decimal(mantissa, scale);
    let mut out = [0u8; 17];
    out[..16].copy_from_slice(&m.to_le_bytes());
    out[16] = s;
    out
}

/// Decodes a 17-byte little-endian decimal buffer back into a normalized `(mantissa, scale)` pair.
///
/// # Errors
///
/// Returns [`MesoError::CorruptedData`] if `bytes.len() != 17` or if the encoded scale exceeds
/// [`MAX_DECIMAL_SCALE`].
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
            "Invalid decimal scale: {scale} exceeds maximum {MAX_DECIMAL_SCALE}"
        )));
    }
    Ok(normalize_decimal(mantissa, scale))
}

/// Formats a decimal `(mantissa, scale)` pair as a canonical base-10 string without trailing fractional zeros.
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
        (Ordering::Less, Ordering::Equal | Ordering::Greater)
        | (Ordering::Equal, Ordering::Greater) => return Ordering::Less,
        (Ordering::Equal | Ordering::Greater, Ordering::Less)
        | (Ordering::Greater, Ordering::Equal) => return Ordering::Greater,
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

/// Dynamically typed datom and query value with total ordering, deterministic hashing, and zero-copy `rkyv` support.
///
/// Floating-point values are canonicalized via [`canonicalize_f64`] and decimals are normalized
/// via [`normalize_decimal`] so `Eq`, `Ord`, and `Hash` remain consistent across storage tiers.
#[derive(Debug, Clone, Archive, Serialize, Deserialize)]
#[rkyv(
    serialize_bounds(
        __S: rkyv::ser::Writer + rkyv::ser::Allocator,
        __S::Error: rkyv::rancor::Source,
    ),
    deserialize_bounds(
        __D::Error: rkyv::rancor::Source,
    ),
    bytecheck(
        bounds(
            __C: rkyv::validation::ArchiveContext,
            __C::Error: rkyv::rancor::Source,
        )
    )
)]
pub enum Value {
    /// Boolean truth value.
    Boolean(bool),
    /// Signed 64-bit integer.
    Int64(i64),
    /// IEEE 754 64-bit floating-point number (canonicalized on comparison and hashing).
    Float64(f64),
    /// UTF-8 string.
    String(String),
    /// Reference pointing to another entity by [`EntityId`].
    Ref(EntityId),
    /// EDN keyword string (e.g., `":user/role"`).
    Timestamp(TimestampMicros),
    /// Timestamp in microseconds since the Unix epoch.
    Uuid([u8; 16]),
    /// 128-bit universally unique identifier stored as 16 raw bytes.
    Keyword(String),
    /// Arbitrary-scale exact base-10 decimal up to [`MAX_DECIMAL_SCALE`] fractional digits.
    Decimal {
        /// Signed 128-bit unscaled significand.
        mantissa: i128,
        /// Number of base-10 digits to the right of the decimal point.
        scale: u8,
    },
    /// Arbitrary binary byte sequence.
    Bytes(Vec<u8>),
    /// Ordered list of nested [`Value`] items (used for query aggregates, tuples, and collection results).
    List(#[rkyv(omit_bounds)] Vec<Value>),
}

impl Value {
    /// Constructs a normalized [`Value::Decimal`] from `mantissa` and `scale`.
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
            Value::List(_) => 10,
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Boolean(a), Value::Boolean(b)) => a == b,
            (Value::Int64(a), Value::Int64(b)) | (Value::Timestamp(a), Value::Timestamp(b)) => {
                a == b
            }
            (Value::Float64(a), Value::Float64(b)) => {
                canonicalize_f64(*a).to_bits() == canonicalize_f64(*b).to_bits()
            }
            (Value::String(a), Value::String(b)) | (Value::Keyword(a), Value::Keyword(b)) => a == b,
            (Value::Ref(a), Value::Ref(b)) => a == b,
            (Value::Uuid(a), Value::Uuid(b)) => a == b,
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
            (Value::List(a), Value::List(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
            (Value::Int64(a), Value::Int64(b)) | (Value::Timestamp(a), Value::Timestamp(b)) => {
                a.cmp(b)
            }
            (Value::Float64(a), Value::Float64(b)) => {
                canonicalize_f64(*a).total_cmp(&canonicalize_f64(*b))
            }
            (Value::String(a), Value::String(b)) | (Value::Keyword(a), Value::Keyword(b)) => {
                a.cmp(b)
            }
            (Value::Ref(a), Value::Ref(b)) => a.cmp(b),
            (Value::Uuid(a), Value::Uuid(b)) => a.cmp(b),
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
            (Value::List(a), Value::List(b)) => a.cmp(b),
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
            Value::List(items) => items.hash(state),
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Boolean(b) => write!(f, "{b}"),
            Value::Int64(i) => write!(f, "{i}"),
            Value::Float64(v) => write!(f, "{}", canonicalize_f64(*v)),
            Value::String(s) => write!(f, "\"{s}\""),
            Value::Ref(r) => write!(f, "Ref({r})"),
            Value::Timestamp(t) => write!(f, "Inst({t})"),
            Value::Uuid(u) => write!(f, "Uuid({u:?})"),
            Value::Keyword(k) => write!(f, "{k}"),
            Value::Decimal { mantissa, scale } => {
                write!(f, "{}", format_decimal(*mantissa, *scale))
            }
            Value::Bytes(b) => {
                write!(f, "Bytes(")?;
                for byte in b {
                    write!(f, "{byte:02x}")?;
                }
                write!(f, ")")
            }
            Value::List(items) => {
                write!(f, "[")?;
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, "]")
            }
        }
    }
}
