// mesodb-core/src/executor.rs

//! Relational execution primitives for Datalog evaluation and Arrow materialization.
//!
//! Provides compact variable interning (`VarInterner`), flat row-major `Relation` storage
//! (zero per-row heap allocations), cross-variant `Ref`/`Int64`/`Float64`/`Decimal`
//! coercion, hash join (with a zero-bucket-allocation `u64` intrusive-chain fast path),
//! anti-join, set union, built-in scalar/predicate/collection/relation functions,
//! Datomic-compliant aggregations, and Arrow `RecordBatch` conversion.

use std::{cmp::Ordering, collections::BTreeSet, sync::Arc, time::Instant};

use ahash::{AHashMap, AHashSet};
use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, FixedSizeBinaryBuilder,
        Float64Array, Int64Array, ListArray, StringArray, StructArray, TimestampMicrosecondArray,
        UInt64Array,
    },
    buffer::OffsetBuffer,
    datatypes::{DataType, Field, Fields, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use chrono::{DateTime, Datelike, Timelike};

use crate::{
    ast::{Binding, FindReturnShape, FindSpec, Query, SortDir, Term},
    db::{OutputFormat, WorldView},
    error::MesoError,
    pull::PullEngine,
    schema::SchemaMap,
    types::{
        EntityId, MAX_DECIMAL_SCALE, Value, canonicalize_f64, encode_decimal_bytes, format_decimal,
        normalize_decimal,
    },
};

/// Compact variable identifier (supports up to 65,536 distinct variables per query).
pub type VarId = u16;

/// Maps Datalog variable names (e.g. `"?e"`) to compact `VarId`s.
#[derive(Debug, Clone, Default)]
pub struct VarInterner {
    to_id: AHashMap<String, VarId>,
    names: Vec<String>,
}

impl VarInterner {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the existing `VarId` for `name` or interns a new one; errors if the `u16` limit is exceeded.
    pub fn get_or_intern(&mut self, name: &str) -> Result<VarId, MesoError> {
        if let Some(&id) = self.to_id.get(name) {
            return Ok(id);
        }
        let id = VarId::try_from(self.names.len())
            .map_err(|_| MesoError::PlanError("Query exceeded u16 variable limit".into()))?;
        let owned = name.to_string();
        self.names.push(owned.clone());
        self.to_id.insert(owned, id);
        Ok(id)
    }

    #[inline]
    pub fn lookup(&self, name: &str) -> Option<VarId> {
        self.to_id.get(name).copied()
    }

    #[inline]
    pub fn name(&self, id: VarId) -> Option<&str> {
        self.names.get(usize::from(id)).map(String::as_str)
    }
}

/// Flat contiguous Datalog relation (zero per-row heap allocations).
#[derive(Clone, Debug)]
pub struct Relation {
    pub vars: Vec<VarId>, // width = vars.len()
    pub data: Vec<Value>, // row r, col c => data[r * width + c]
    pub rows: usize,
}

impl Relation {
    /// Single 0-column unit tuple representing an unconstrained starting state.
    pub fn unit() -> Self {
        Self {
            vars: Vec::new(),
            data: Vec::new(),
            rows: 1,
        }
    }

    pub fn empty(vars: Vec<VarId>) -> Self {
        Self {
            vars,
            data: Vec::new(),
            rows: 0,
        }
    }

    pub fn with_capacity(vars: Vec<VarId>, row_cap: usize) -> Self {
        let width = vars.len();
        Self {
            vars,
            data: Vec::with_capacity(row_cap.saturating_mul(width)),
            rows: 0,
        }
    }

    #[inline]
    pub fn width(&self) -> usize {
        self.vars.len()
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.rows
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    #[inline]
    pub fn col_index(&self, var: VarId) -> Option<usize> {
        self.vars.iter().position(|&v| v == var)
    }

    /// Returns the contiguous slice of `self.width()` values for row `r` (`data[r * width..(r + 1) * width]`).
    #[inline]
    pub fn row(&self, r: usize) -> &[Value] {
        let w = self.vars.len();
        if w == 0 {
            &[]
        } else {
            let start = r * w;
            &self.data[start..start + w]
        }
    }

    #[inline]
    pub fn push_row_slice(&mut self, vals: &[Value]) {
        debug_assert_eq!(vals.len(), self.vars.len());
        if !vals.is_empty() {
            self.data.extend_from_slice(vals);
        }
        self.rows += 1;
    }

    /// Deduplicates all rows across `self.vars` using set semantics.
    #[must_use]
    pub fn deduplicate(&self) -> Self {
        if self.rows <= 1 {
            return self.clone();
        }
        if self.vars.is_empty() {
            return Self::unit();
        }
        let mut seen: AHashSet<Vec<Value>> = AHashSet::with_capacity(self.rows);
        let mut out = Self::with_capacity(self.vars.clone(), self.rows);
        for r in 0..self.rows {
            let slice = self.row(r);
            if seen.insert(slice.to_vec()) {
                out.push_row_slice(slice);
            }
        }
        out
    }

    /// Projects `proj_vars` in exact order and deduplicates the resulting tuples.
    pub fn project_and_dedup(&self, proj_vars: &[VarId]) -> Result<Self, MesoError> {
        if self.rows == 0 {
            return Ok(Self::empty(proj_vars.to_vec()));
        }
        if proj_vars.is_empty() {
            return Ok(Self::unit());
        }

        let mut col_indices = Vec::with_capacity(proj_vars.len());
        for &v in proj_vars {
            let idx = self.col_index(v).ok_or_else(|| {
                MesoError::PlanError(format!("Projected variable id {v} is unbound"))
            })?;
            col_indices.push(idx);
        }

        let mut seen: AHashSet<Vec<Value>> = AHashSet::with_capacity(self.rows);
        let mut out = Self::with_capacity(proj_vars.to_vec(), self.rows);
        let mut scratch = Vec::with_capacity(proj_vars.len());

        for r in 0..self.rows {
            let row = self.row(r);
            scratch.clear();
            for &ci in &col_indices {
                scratch.push(row[ci].clone());
            }
            if seen.insert(scratch.clone()) {
                out.push_row_slice(&scratch);
            }
        }

        Ok(out)
    }
}

// =============================================================================
// Cross-Variant Coercion & Canonical Join Keys
// =============================================================================

/// Extracts a valid `u64` `EntityId` / `TxId` from `Value::Ref(u)` or non-negative `Value::Int64(i)`.
/// Negative `Int64` values match nothing and return `None`.
#[inline]
pub fn value_as_entity_id(v: &Value) -> Option<EntityId> {
    match v {
        Value::Ref(u) => Some(*u),
        Value::Int64(i) if *i >= 0 => Some((*i).cast_unsigned()),
        _ => None,
    }
}

/// Join equality: exact `Value` equality PLUS `Value::Ref(u) == Value::Int64(i)` for `i >= 0`.
#[inline]
pub fn values_join_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Ref(u), Value::Int64(i)) | (Value::Int64(i), Value::Ref(u)) => {
            *i >= 0 && (*i).cast_unsigned() == *u
        }
        _ => a == b,
    }
}

/// Canonical hashable join key unifying `Value::Ref(u)` and non-negative `Value::Int64(i)` into `NonNegInt(u64)`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum JoinScalar {
    NonNegInt(u64),
    NegInt(i64),
    Other(Value),
}

impl JoinScalar {
    #[inline]
    pub fn from_value(v: &Value) -> Self {
        match v {
            Value::Ref(u) => JoinScalar::NonNegInt(*u),
            Value::Int64(i) if *i >= 0 => JoinScalar::NonNegInt((*i).cast_unsigned()),
            Value::Int64(i) => JoinScalar::NegInt(*i),
            other => JoinScalar::Other(other.clone()),
        }
    }
}

/// Multi-column composite join key built from `JoinScalar` values.
pub type JoinKey = Vec<JoinScalar>;

#[inline]
pub fn extract_join_key(row: &[Value], indices: &[usize]) -> JoinKey {
    let mut key = Vec::with_capacity(indices.len());
    for &idx in indices {
        key.push(JoinScalar::from_value(&row[idx]));
    }
    key
}

/// Predicate equality (`=`, `!=`): coerces across `(Ref, Int64)` via `i128`,
/// `(Int64/Ref, Float64)` via `f64` (returning `false` for `NaN`), and `(Decimal, Int64/Float64)`.
pub fn values_pred_equal(lhs: &Value, rhs: &Value) -> bool {
    if let (Value::Float64(a), Value::Float64(b)) = (lhs, rhs) {
        if a.is_nan() || b.is_nan() {
            return false;
        }
        #[allow(
            clippy::float_cmp,
            reason = "exact Datalog value equality on canonicalized floats"
        )]
        return canonicalize_f64(*a) == canonicalize_f64(*b);
    }
    match (lhs, rhs) {
        (Value::Ref(_) | Value::Float64(_) | Value::Decimal { .. }, Value::Int64(_))
        | (Value::Int64(_) | Value::Float64(_), Value::Ref(_))
        | (Value::Int64(_) | Value::Ref(_) | Value::Decimal { .. }, Value::Float64(_))
        | (Value::Int64(_), Value::Decimal { .. })
        | (Value::Float64(_), Value::Decimal { .. }) => {
            compare_values_pred(lhs, rhs) == Some(Ordering::Equal)
        }
        _ => lhs == rhs,
    }
}

/// Ordered comparison for `<`, `<=`, `>`, `>=` with cross-variant numeric coercion.
/// Returns `None` if types are incomparable or involve `NaN`.
#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog numeric promotion / floating-point comparison"
)]
pub fn compare_values_pred(lhs: &Value, rhs: &Value) -> Option<Ordering> {
    match (lhs, rhs) {
        (Value::Boolean(a), Value::Boolean(b)) => Some(a.cmp(b)),
        (Value::Int64(a), Value::Int64(b)) | (Value::Timestamp(a), Value::Timestamp(b)) => {
            Some(a.cmp(b))
        }
        (Value::Ref(a), Value::Ref(b)) => Some(a.cmp(b)),
        (Value::Ref(u), Value::Int64(i)) => Some(i128::from(*u).cmp(&i128::from(*i))),
        (Value::Int64(i), Value::Ref(u)) => Some(i128::from(*i).cmp(&i128::from(*u))),
        (Value::Float64(a), Value::Float64(b)) => a.partial_cmp(b),
        (Value::Int64(i), Value::Float64(f)) => (*i as f64).partial_cmp(f),
        (Value::Float64(f), Value::Int64(i)) => f.partial_cmp(&(*i as f64)),
        (Value::Ref(u), Value::Float64(f)) => (*u as f64).partial_cmp(f),
        (Value::Float64(f), Value::Ref(u)) => f.partial_cmp(&(*u as f64)),
        (Value::Decimal { .. }, Value::Decimal { .. }) => Some(lhs.cmp(rhs)),
        (Value::Decimal { mantissa, scale }, Value::Int64(i)) => {
            Some(Value::decimal(*mantissa, *scale).cmp(&Value::decimal(i128::from(*i), 0)))
        }
        (Value::Int64(i), Value::Decimal { mantissa, scale }) => {
            Some(Value::decimal(i128::from(*i), 0).cmp(&Value::decimal(*mantissa, *scale)))
        }
        (Value::Decimal { mantissa, scale }, Value::Float64(f)) => {
            decimal_to_f64(*mantissa, *scale).partial_cmp(f)
        }
        (Value::Float64(f), Value::Decimal { mantissa, scale }) => {
            f.partial_cmp(&decimal_to_f64(*mantissa, *scale))
        }
        (Value::String(a), Value::String(b)) | (Value::Keyword(a), Value::Keyword(b)) => {
            Some(a.cmp(b))
        }
        (Value::Uuid(a), Value::Uuid(b)) => Some(a.cmp(b)),
        (Value::Bytes(a), Value::Bytes(b)) => Some(a.cmp(b)),
        (Value::List(a), Value::List(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

#[inline]
#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog numeric promotion / floating-point aggregation"
)]
pub fn decimal_to_f64(mantissa: i128, scale: u8) -> f64 {
    let (m, s) = normalize_decimal(mantissa, scale);
    (m as f64) / 10_f64.powi(i32::from(s))
}

/// Plain unquoted string representation for `str` concatenation and heterogeneous Utf8 columns.
pub fn value_to_plain_string(v: &Value) -> String {
    match v {
        Value::Boolean(b) => b.to_string(),
        Value::Int64(i) => i.to_string(),
        Value::Float64(f) => canonicalize_f64(*f).to_string(),
        Value::String(s) => s.clone(),
        Value::Ref(r) => r.to_string(),
        Value::Timestamp(t) => t.to_string(),
        Value::Uuid(u) => format_uuid_string(u),
        Value::Keyword(k) => k.clone(),
        Value::Decimal { mantissa, scale } => format_decimal(*mantissa, *scale),
        Value::Bytes(b) => {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut s = String::with_capacity(b.len() * 2);
            for &byte in b {
                s.push(HEX[(byte >> 4) as usize] as char);
                s.push(HEX[(byte & 0x0F) as usize] as char);
            }
            s
        }
        Value::List(items) => {
            let mut out = String::from("[");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(&value_to_plain_string(item));
            }
            out.push(']');
            out
        }
    }
}

#[inline]
pub fn format_uuid_string(u: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        u[0],
        u[1],
        u[2],
        u[3],
        u[4],
        u[5],
        u[6],
        u[7],
        u[8],
        u[9],
        u[10],
        u[11],
        u[12],
        u[13],
        u[14],
        u[15]
    )
}

// =============================================================================
// Relational Join, Anti-Join & Set Union
// =============================================================================

/// Checks whether `deadline` has elapsed, returning `MesoError::InvalidQuery("Query timed out")` if expired.
#[inline]
pub fn check_deadline(deadline: Option<Instant>) -> Result<(), MesoError> {
    if let Some(d) = deadline
        && Instant::now() >= d
    {
        return Err(MesoError::InvalidQuery("Query timed out".into()));
    }
    Ok(())
}

pub fn hash_join(left: &Relation, right: &Relation) -> Relation {
    hash_join_with_deadline(left, right, None)
        .unwrap_or_else(|_| Relation::empty(left.vars.clone()))
}

/// Inner equi-join (or Cartesian product when disjoint) building on the smaller side, with an unboxed `u64` intrusive-chain fast path for single-column ID joins.
pub fn hash_join_with_deadline(
    left: &Relation,
    right: &Relation,
    deadline: Option<Instant>,
) -> Result<Relation, MesoError> {
    check_deadline(deadline)?;

    // Identify shared join columns and right-only extension columns
    let mut shared_left_idx = Vec::new();
    let mut shared_right_idx = Vec::new();
    let mut right_only_idx = Vec::new();
    let mut out_vars = left.vars.clone();

    for (r_idx, &r_var) in right.vars.iter().enumerate() {
        if let Some(l_idx) = left.col_index(r_var) {
            shared_left_idx.push(l_idx);
            shared_right_idx.push(r_idx);
        } else {
            right_only_idx.push(r_idx);
            out_vars.push(r_var);
        }
    }

    if left.is_empty() || right.is_empty() {
        return Ok(Relation::empty(out_vars));
    }

    // Fast path for 0-column unit relations
    if left.vars.is_empty() && left.rows == 1 {
        return Ok(right.clone());
    }
    if right.vars.is_empty() && right.rows == 1 {
        return Ok(left.clone());
    }

    let out_width = out_vars.len();

    // Cartesian product if no shared variables exist
    if shared_left_idx.is_empty() {
        let total = left.rows.saturating_mul(right.rows);
        let mut out = Relation::with_capacity(out_vars, total);
        let mut row_buf = Vec::with_capacity(out_width);
        let mut iter_count: usize = 0;
        for lr in 0..left.rows {
            let l_slice = left.row(lr);
            for rr in 0..right.rows {
                if (iter_count & 0xFF) == 0 {
                    check_deadline(deadline)?;
                }
                iter_count = iter_count.wrapping_add(1);
                let r_slice = right.row(rr);
                row_buf.clear();
                row_buf.extend_from_slice(l_slice);
                for &ri in &right_only_idx {
                    row_buf.push(r_slice[ri].clone());
                }
                out.push_row_slice(&row_buf);
            }
        }
        return Ok(out);
    }

    // Build hash table on the smaller side, probe with the larger side,
    // while always emitting columns in `[left.vars..., right_only_vars...]` order.
    let mut out = Relation::with_capacity(out_vars, left.rows.max(right.rows));

    // Unboxed single-column u64 intrusive-chain hash join (zero bucket Vec allocations).
    if shared_left_idx.len() == 1 {
        let (l_join_col, r_join_col) = (shared_left_idx[0], shared_right_idx[0]);
        let build_left = left.rows <= right.rows;
        let (build_rel, build_col, probe_rel, probe_col) = if build_left {
            (left, l_join_col, right, r_join_col)
        } else {
            (right, r_join_col, left, l_join_col)
        };

        if build_rel.rows < (u32::MAX as usize)
            && (0..build_rel.rows)
                .all(|r| value_as_entity_id(&build_rel.row(r)[build_col]).is_some())
        {
            let mut head: AHashMap<u64, u32> = AHashMap::with_capacity(build_rel.rows);
            let mut next: Vec<u32> = vec![u32::MAX; build_rel.rows];

            // Reverse insertion preserves ascending `0..build_rel.rows` order during chain walks.
            for br in (0..build_rel.rows).rev() {
                if (br & 0xFF) == 0 {
                    check_deadline(deadline)?;
                }
                let k = value_as_entity_id(&build_rel.row(br)[build_col]).unwrap();
                #[allow(
                    clippy::cast_possible_truncation,
                    reason = "hash join build-side row index fits in u32"
                )]
                let br_u32 = br as u32;
                if let Some(prev) = head.insert(k, br_u32) {
                    next[br] = prev;
                }
            }

            let mut emit_count: usize = 0;
            for pr in 0..probe_rel.rows {
                if (pr & 0xFF) == 0 {
                    check_deadline(deadline)?;
                }
                let probe_slice = probe_rel.row(pr);
                let Some(k) = value_as_entity_id(&probe_slice[probe_col]) else {
                    continue;
                };
                let mut cur = head.get(&k).copied().unwrap_or(u32::MAX);
                while cur != u32::MAX {
                    if (emit_count & 0xFF) == 0 {
                        check_deadline(deadline)?;
                    }
                    emit_count = emit_count.wrapping_add(1);
                    let (l_slice, r_slice) = if build_left {
                        (build_rel.row(cur as usize), probe_slice)
                    } else {
                        (probe_slice, build_rel.row(cur as usize))
                    };
                    out.data.extend_from_slice(l_slice);
                    for &ri in &right_only_idx {
                        out.data.push(r_slice[ri].clone());
                    }
                    out.rows += 1;
                    cur = next[cur as usize];
                }
            }
            return Ok(out);
        }
    }

    let mut row_buf = Vec::with_capacity(out_width);

    if left.rows <= right.rows {
        let mut map: AHashMap<JoinKey, Vec<usize>> = AHashMap::with_capacity(left.rows);
        for lr in 0..left.rows {
            if (lr & 0xFF) == 0 {
                check_deadline(deadline)?;
            }
            let key = extract_join_key(left.row(lr), &shared_left_idx);
            map.entry(key).or_default().push(lr);
        }

        let mut emit_count: usize = 0;
        for rr in 0..right.rows {
            if (rr & 0xFF) == 0 {
                check_deadline(deadline)?;
            }
            let r_slice = right.row(rr);
            let key = extract_join_key(r_slice, &shared_right_idx);
            if let Some(left_matches) = map.get(&key) {
                for &lr in left_matches {
                    if (emit_count & 0xFF) == 0 {
                        check_deadline(deadline)?;
                    }
                    emit_count = emit_count.wrapping_add(1);
                    row_buf.clear();
                    row_buf.extend_from_slice(left.row(lr));
                    for &ri in &right_only_idx {
                        row_buf.push(r_slice[ri].clone());
                    }
                    out.push_row_slice(&row_buf);
                }
            }
        }
    } else {
        let mut map: AHashMap<JoinKey, Vec<usize>> = AHashMap::with_capacity(right.rows);
        for rr in 0..right.rows {
            if (rr & 0xFF) == 0 {
                check_deadline(deadline)?;
            }
            let key = extract_join_key(right.row(rr), &shared_right_idx);
            map.entry(key).or_default().push(rr);
        }

        let mut emit_count: usize = 0;
        for lr in 0..left.rows {
            if (lr & 0xFF) == 0 {
                check_deadline(deadline)?;
            }
            let l_slice = left.row(lr);
            let key = extract_join_key(l_slice, &shared_left_idx);
            if let Some(right_matches) = map.get(&key) {
                for &rr in right_matches {
                    if (emit_count & 0xFF) == 0 {
                        check_deadline(deadline)?;
                    }
                    emit_count = emit_count.wrapping_add(1);
                    let r_slice = right.row(rr);
                    row_buf.clear();
                    row_buf.extend_from_slice(l_slice);
                    for &ri in &right_only_idx {
                        row_buf.push(r_slice[ri].clone());
                    }
                    out.push_row_slice(&row_buf);
                }
            }
        }
    }

    Ok(out)
}

/// Anti-join (`not` / `not-join`): filters out rows from `outer` whose `corr_vars` match `inner`.
pub fn anti_join(
    outer: &Relation,
    inner: &Relation,
    corr_vars: &[VarId],
) -> Result<Relation, MesoError> {
    anti_join_with_deadline(outer, inner, corr_vars, None)
}

/// Anti-join (`not` / `not-join`) with periodic deadline checks; an uncorrelated non-empty `inner` eliminates all `outer` rows.
pub fn anti_join_with_deadline(
    outer: &Relation,
    inner: &Relation,
    corr_vars: &[VarId],
    deadline: Option<Instant>,
) -> Result<Relation, MesoError> {
    check_deadline(deadline)?;

    if outer.is_empty() || inner.is_empty() {
        return Ok(outer.clone());
    }

    if corr_vars.is_empty() {
        // Uncorrelated `not` with non-empty inner relation eliminates all outer rows
        return Ok(Relation::empty(outer.vars.clone()));
    }

    let mut outer_indices = Vec::with_capacity(corr_vars.len());
    let mut inner_indices = Vec::with_capacity(corr_vars.len());

    for &v in corr_vars {
        let oi = outer.col_index(v).ok_or_else(|| {
            MesoError::PlanError("Anti-join correlation variable missing in outer relation".into())
        })?;
        let ii = inner.col_index(v).ok_or_else(|| {
            MesoError::PlanError("Anti-join correlation variable missing in inner relation".into())
        })?;
        outer_indices.push(oi);
        inner_indices.push(ii);
    }

    let mut excluded: AHashSet<JoinKey> = AHashSet::with_capacity(inner.rows);
    for ir in 0..inner.rows {
        if (ir & 0xFF) == 0 {
            check_deadline(deadline)?;
        }
        excluded.insert(extract_join_key(inner.row(ir), &inner_indices));
    }

    let mut out = Relation::with_capacity(outer.vars.clone(), outer.rows);
    for orow in 0..outer.rows {
        if (orow & 0xFF) == 0 {
            check_deadline(deadline)?;
        }
        let slice = outer.row(orow);
        let key = extract_join_key(slice, &outer_indices);
        if !excluded.contains(&key) {
            out.push_row_slice(slice);
        }
    }

    Ok(out)
}

/// Unions multiple branch relations projected onto `target_vars` (filling missing columns in
/// non-`or-join` branches if any) and deduplicates as a set.
pub fn union_relations_dedup(branches: &[Relation], target_vars: &[VarId]) -> Relation {
    if target_vars.is_empty() {
        let any_non_empty = branches.iter().any(|b| !b.is_empty());
        return if any_non_empty {
            Relation::unit()
        } else {
            Relation::empty(Vec::new())
        };
    }

    let total_est: usize = branches.iter().map(Relation::num_rows).sum();
    let mut seen: AHashSet<Vec<Value>> = AHashSet::with_capacity(total_est);
    let mut out = Relation::with_capacity(target_vars.to_vec(), total_est);
    let mut scratch = Vec::with_capacity(target_vars.len());

    for branch in branches {
        if branch.is_empty() {
            continue;
        }
        let col_map: Vec<Option<usize>> =
            target_vars.iter().map(|&v| branch.col_index(v)).collect();
        if col_map.iter().any(Option::is_none) {
            // Skip rows where a projected variable wasn't bound in a permissive `or` branch
            continue;
        }

        for r in 0..branch.rows {
            let row = branch.row(r);
            scratch.clear();
            for ci in &col_map {
                scratch.push(row[ci.unwrap()].clone());
            }
            if seen.insert(scratch.clone()) {
                out.push_row_slice(&scratch);
            }
        }
    }

    out
}

// =============================================================================
// Built-In Predicates & Scalar / Tuple / Relation Functions
// =============================================================================

pub fn is_known_function(fn_name: &str) -> bool {
    matches!(
        fn_name,
        "=" | "=="
            | "!="
            | "not="
            | "<>"
            | "<"
            | "<="
            | ">"
            | ">="
            | "and"
            | "or"
            | "not"
            | "starts-with?"
            | "starts_with"
            | "ends-with?"
            | "ends_with"
            | "contains?"
            | "includes?"
            | "contains"
            | "+"
            | "-"
            | "*"
            | "/"
            | "mod"
            | "abs"
            | "min"
            | "max"
            | "floor"
            | "ceil"
            | "round"
            | "str"
            | "upper"
            | "upper-case"
            | "lower"
            | "lower-case"
            | "trim"
            | "subs"
            | "length"
            | "year"
            | "month"
            | "day"
            | "hour"
            | "epoch"
            | "coalesce"
            | "ground"
            | "tuple"
            | "untuple"
            | "vector"
            | "split"
            | "range"
    )
}

#[inline]
pub fn is_predicate_function(fn_name: &str) -> bool {
    matches!(
        fn_name,
        "=" | "=="
            | "!="
            | "not="
            | "<>"
            | "<"
            | "<="
            | ">"
            | ">="
            | "and"
            | "or"
            | "not"
            | "starts-with?"
            | "starts_with"
            | "ends-with?"
            | "ends_with"
            | "contains?"
            | "includes?"
            | "contains"
    )
}

enum ResolvedArg {
    Const(Value),
    Col(usize),
    Vector(Vec<ResolvedArg>),
    Unbound,
}

fn resolve_term_arg(
    term: &Term,
    fn_name: &str,
    rel: &Relation,
    interner: &VarInterner,
) -> Result<ResolvedArg, MesoError> {
    match term {
        Term::Variable(v) => {
            if let Some(vid) = interner.lookup(v)
                && let Some(ci) = rel.col_index(vid)
            {
                Ok(ResolvedArg::Col(ci))
            } else if fn_name == "coalesce" {
                Ok(ResolvedArg::Unbound)
            } else {
                Err(MesoError::PlanError(format!(
                    "Unbound variable {v} in function {fn_name}"
                )))
            }
        }
        Term::Integer(i) => Ok(ResolvedArg::Const(Value::Int64(*i))),
        Term::Float(f) => Ok(ResolvedArg::Const(Value::Float64(canonicalize_f64(*f)))),
        Term::String(s) => Ok(ResolvedArg::Const(Value::String(s.clone()))),
        Term::Boolean(b) => Ok(ResolvedArg::Const(Value::Boolean(*b))),
        Term::Keyword(k) => Ok(ResolvedArg::Const(Value::Keyword(k.clone()))),
        Term::Timestamp(t) => Ok(ResolvedArg::Const(Value::Timestamp(*t))),
        Term::Uuid(u) => Ok(ResolvedArg::Const(Value::Uuid(*u))),
        Term::Vector(elems) => {
            let mut resolved = Vec::with_capacity(elems.len());
            for e in elems {
                resolved.push(resolve_term_arg(e, fn_name, rel, interner)?);
            }
            Ok(ResolvedArg::Vector(resolved))
        }
        Term::Blank | Term::DataSource(_) | Term::LookupRef(_, _) => Ok(ResolvedArg::Unbound),
    }
}

fn eval_resolved_arg(row: &[Value], spec: &ResolvedArg) -> Option<Value> {
    match spec {
        ResolvedArg::Const(v) => Some(v.clone()),
        ResolvedArg::Col(idx) => Some(row[*idx].clone()),
        ResolvedArg::Vector(elems) => {
            let mut out = Vec::with_capacity(elems.len());
            for e in elems {
                out.push(eval_resolved_arg(row, e)?);
            }
            Some(Value::List(out))
        }
        ResolvedArg::Unbound => None,
    }
}

/// Evaluates a built-in predicate or scalar/tuple/collection/relation function, filtering or extending `rel` per `binding`.
pub fn eval_function_clause(
    rel: &Relation,
    fn_name: &str,
    args: &[Term],
    binding: Option<&Binding>,
    interner: &mut VarInterner,
) -> Result<Relation, MesoError> {
    if !is_known_function(fn_name) {
        return Err(MesoError::PlanError(format!("Unknown function: {fn_name}")));
    }

    let mut resolved_args = Vec::with_capacity(args.len());
    for term in args {
        resolved_args.push(resolve_term_arg(term, fn_name, rel, interner)?);
    }

    match binding {
        None => {
            if rel.is_empty() {
                return Ok(rel.clone());
            }
            let mut out = Relation::with_capacity(rel.vars.clone(), rel.rows);
            let mut arg_vals: Vec<Option<Value>> = Vec::with_capacity(resolved_args.len());

            for r in 0..rel.rows {
                let row = rel.row(r);
                fill_row_args(row, &resolved_args, &mut arg_vals);
                let passed = if is_predicate_function(fn_name) {
                    eval_predicate(fn_name, &arg_vals)
                } else {
                    matches!(eval_scalar(fn_name, &arg_vals), Some(Value::Boolean(true)))
                };
                if passed {
                    out.push_row_slice(row);
                }
            }
            Ok(out)
        }
        Some(Binding::Scalar(var_name)) => {
            let target_vid = interner.get_or_intern(var_name)?;
            let existing_col = rel.col_index(target_vid);

            let mut out_vars = rel.vars.clone();
            if existing_col.is_none() {
                out_vars.push(target_vid);
            }

            if rel.is_empty() {
                return Ok(Relation::empty(out_vars));
            }

            let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
            let mut arg_vals: Vec<Option<Value>> = Vec::with_capacity(resolved_args.len());
            let mut row_buf = Vec::with_capacity(out_vars.len());

            for r in 0..rel.rows {
                let row = rel.row(r);
                fill_row_args(row, &resolved_args, &mut arg_vals);
                let computed = if is_predicate_function(fn_name) {
                    Some(Value::Boolean(eval_predicate(fn_name, &arg_vals)))
                } else {
                    eval_scalar(fn_name, &arg_vals)
                };

                if let Some(val) = computed {
                    if let Some(existing_idx) = existing_col {
                        if values_pred_equal(&row[existing_idx], &val) {
                            out.push_row_slice(row);
                        }
                    } else {
                        row_buf.clear();
                        row_buf.extend_from_slice(row);
                        row_buf.push(val);
                        out.push_row_slice(&row_buf);
                    }
                }
            }

            Ok(out)
        }
        Some(Binding::Tuple(var_names)) => {
            let mut target_cols: Vec<(VarId, Option<usize>)> = Vec::with_capacity(var_names.len());
            let mut out_vars = rel.vars.clone();
            for vname in var_names {
                let vid = interner.get_or_intern(vname)?;
                let existing = out_vars.iter().position(|&v| v == vid);
                if existing.is_none() {
                    out_vars.push(vid);
                }
                target_cols.push((vid, existing));
            }

            if rel.is_empty() {
                return Ok(Relation::empty(out_vars));
            }

            let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
            let mut arg_vals: Vec<Option<Value>> = Vec::with_capacity(resolved_args.len());
            let mut row_buf = Vec::with_capacity(out_vars.len());

            for r in 0..rel.rows {
                let row = rel.row(r);
                fill_row_args(row, &resolved_args, &mut arg_vals);
                if let Some(tuple_vals) = eval_tuple_fn(fn_name, &arg_vals, var_names.len())? {
                    row_buf.clear();
                    row_buf.extend_from_slice(row);
                    let mut matches_existing = true;
                    for ((_, existing), val) in target_cols.iter().zip(tuple_vals) {
                        if let Some(idx) = existing {
                            if !values_pred_equal(&row_buf[*idx], &val) {
                                matches_existing = false;
                                break;
                            }
                        } else {
                            row_buf.push(val);
                        }
                    }
                    if matches_existing {
                        out.push_row_slice(&row_buf);
                    }
                }
            }

            Ok(out)
        }
        Some(Binding::Collection(var_name)) => {
            let target_vid = interner.get_or_intern(var_name)?;
            let existing_col = rel.col_index(target_vid);

            let mut out_vars = rel.vars.clone();
            if existing_col.is_none() {
                out_vars.push(target_vid);
            }

            if rel.is_empty() {
                return Ok(Relation::empty(out_vars));
            }

            let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
            let mut arg_vals: Vec<Option<Value>> = Vec::with_capacity(resolved_args.len());
            let mut row_buf = Vec::with_capacity(out_vars.len());

            for r in 0..rel.rows {
                let row = rel.row(r);
                fill_row_args(row, &resolved_args, &mut arg_vals);
                let items = eval_collection_fn(fn_name, &arg_vals);
                for val in items {
                    if let Some(existing_idx) = existing_col {
                        if values_pred_equal(&row[existing_idx], &val) {
                            out.push_row_slice(row);
                        }
                    } else {
                        row_buf.clear();
                        row_buf.extend_from_slice(row);
                        row_buf.push(val);
                        out.push_row_slice(&row_buf);
                    }
                }
            }

            Ok(out)
        }
        Some(Binding::Relation(var_names)) => {
            let mut target_cols: Vec<(VarId, Option<usize>)> = Vec::with_capacity(var_names.len());
            let mut out_vars = rel.vars.clone();
            for vname in var_names {
                let vid = interner.get_or_intern(vname)?;
                let existing = out_vars.iter().position(|&v| v == vid);
                if existing.is_none() {
                    out_vars.push(vid);
                }
                target_cols.push((vid, existing));
            }

            if rel.is_empty() {
                return Ok(Relation::empty(out_vars));
            }

            let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
            let mut arg_vals: Vec<Option<Value>> = Vec::with_capacity(resolved_args.len());
            let mut row_buf = Vec::with_capacity(out_vars.len());

            for r in 0..rel.rows {
                let row = rel.row(r);
                fill_row_args(row, &resolved_args, &mut arg_vals);
                let produced_rows = eval_relation_fn(fn_name, &arg_vals, var_names.len())?;
                for tuple_vals in produced_rows {
                    row_buf.clear();
                    row_buf.extend_from_slice(row);
                    let mut matches_existing = true;
                    for ((_, existing), val) in target_cols.iter().zip(tuple_vals) {
                        if let Some(idx) = existing {
                            if !values_pred_equal(&row_buf[*idx], &val) {
                                matches_existing = false;
                                break;
                            }
                        } else {
                            row_buf.push(val);
                        }
                    }
                    if matches_existing {
                        out.push_row_slice(&row_buf);
                    }
                }
            }

            Ok(out)
        }
    }
}

#[inline]
fn fill_row_args(row: &[Value], specs: &[ResolvedArg], out: &mut Vec<Option<Value>>) {
    out.clear();
    for spec in specs {
        out.push(eval_resolved_arg(row, spec));
    }
}

fn eval_predicate(fn_name: &str, args: &[Option<Value>]) -> bool {
    match fn_name {
        "and" => {
            if args.is_empty() {
                return true;
            }
            args.iter().all(|a| matches!(a, Some(Value::Boolean(true))))
        }
        "or" => args.iter().any(|a| matches!(a, Some(Value::Boolean(true)))),
        "not" => args.len() == 1 && matches!(args[0], Some(Value::Boolean(false))),
        _ => {
            if args.len() != 2 {
                return false;
            }
            let (Some(lhs), Some(rhs)) = (&args[0], &args[1]) else {
                return false;
            };

            match fn_name {
                "=" | "==" => values_pred_equal(lhs, rhs),
                "!=" | "not=" | "<>" => {
                    if let (Value::Float64(a), Value::Float64(b)) = (lhs, rhs)
                        && (a.is_nan() || b.is_nan())
                    {
                        return false;
                    }
                    !values_pred_equal(lhs, rhs)
                }
                "<" => compare_values_pred(lhs, rhs) == Some(Ordering::Less),
                "<=" => matches!(
                    compare_values_pred(lhs, rhs),
                    Some(Ordering::Less | Ordering::Equal)
                ),
                ">" => compare_values_pred(lhs, rhs) == Some(Ordering::Greater),
                ">=" => matches!(
                    compare_values_pred(lhs, rhs),
                    Some(Ordering::Greater | Ordering::Equal)
                ),
                "starts-with?" | "starts_with" => match (lhs, rhs) {
                    (Value::String(s) | Value::Keyword(s), Value::String(pat)) => {
                        s.starts_with(pat)
                    }
                    _ => false,
                },
                "ends-with?" | "ends_with" => match (lhs, rhs) {
                    (Value::String(s) | Value::Keyword(s), Value::String(pat)) => s.ends_with(pat),
                    _ => false,
                },
                "contains?" | "includes?" | "contains" => match (lhs, rhs) {
                    (Value::String(s) | Value::Keyword(s), Value::String(pat)) => s.contains(pat),
                    (Value::List(items), target) => {
                        items.iter().any(|item| values_pred_equal(item, target))
                    }
                    _ => false,
                },
                _ => false,
            }
        }
    }
}

fn eval_scalar(fn_name: &str, args: &[Option<Value>]) -> Option<Value> {
    match fn_name {
        "coalesce" => args.iter().flatten().next().cloned(),
        "ground" => {
            if args.len() == 1 {
                args[0].clone()
            } else {
                None
            }
        }
        "tuple" | "vector" => {
            let mut items = Vec::with_capacity(args.len());
            for a in args {
                items.push(a.clone()?);
            }
            Some(Value::List(items))
        }
        "untuple" => {
            if args.len() == 1
                && let Some(Value::List(items)) = &args[0]
            {
                Some(Value::List(items.clone()))
            } else {
                None
            }
        }
        "str" => {
            let mut out = String::new();
            for v in args.iter().flatten() {
                out.push_str(&value_to_plain_string(v));
            }
            Some(Value::String(out))
        }
        "upper" | "upper-case" => match args.first()?.as_ref()? {
            Value::String(s) => Some(Value::String(s.to_uppercase())),
            Value::Keyword(k) => Some(Value::String(k.to_uppercase())),
            _ => None,
        },
        "lower" | "lower-case" => match args.first()?.as_ref()? {
            Value::String(s) => Some(Value::String(s.to_lowercase())),
            Value::Keyword(k) => Some(Value::String(k.to_lowercase())),
            _ => None,
        },
        "trim" => match args.first()?.as_ref()? {
            Value::String(s) => Some(Value::String(s.trim().to_string())),
            _ => None,
        },
        "subs" => {
            if args.len() != 2 && args.len() != 3 {
                return None;
            }
            let Value::String(s) = args[0].as_ref()? else {
                return None;
            };
            let Value::Int64(start_i) = args[1].as_ref()? else {
                return None;
            };
            if *start_i < 0 {
                return None;
            }
            let start = usize::try_from(*start_i).ok()?;
            if args.len() == 2 {
                let sliced: String = s.chars().skip(start).collect();
                Some(Value::String(sliced))
            } else {
                let Value::Int64(end_i) = args[2].as_ref()? else {
                    return None;
                };
                if *end_i < *start_i {
                    return None;
                }
                let end = usize::try_from(*end_i).ok()?;
                let sliced: String = s.chars().skip(start).take(end - start).collect();
                Some(Value::String(sliced))
            }
        }
        "length" => match args.first()?.as_ref()? {
            Value::String(s) => Some(Value::Int64(
                i64::try_from(s.chars().count()).unwrap_or(i64::MAX),
            )),
            Value::Keyword(k) => Some(Value::Int64(
                i64::try_from(k.chars().count()).unwrap_or(i64::MAX),
            )),
            Value::Bytes(b) => Some(Value::Int64(i64::try_from(b.len()).unwrap_or(i64::MAX))),
            Value::List(items) => {
                Some(Value::Int64(i64::try_from(items.len()).unwrap_or(i64::MAX)))
            }
            _ => None,
        },
        "abs" => match args.first()?.as_ref()? {
            Value::Int64(i) => i.checked_abs().map(Value::Int64),
            Value::Ref(u) => i64::try_from(*u).ok().map(Value::Int64),
            Value::Float64(f) => Some(Value::Float64(canonicalize_f64(f.abs()))),
            Value::Decimal { mantissa, scale } => {
                mantissa.checked_abs().map(|m| Value::decimal(m, *scale))
            }
            _ => None,
        },
        "floor" | "ceil" | "round" => {
            if args.len() != 1 {
                return None;
            }
            match args[0].as_ref()? {
                Value::Int64(i) => Some(Value::Int64(*i)),
                Value::Ref(u) => i64::try_from(*u).ok().map(Value::Int64),
                Value::Float64(f) => {
                    if !f.is_finite() {
                        return None;
                    }
                    let res = match fn_name {
                        "floor" => f.floor(),
                        "ceil" => f.ceil(),
                        _ => f.round(),
                    };
                    float_to_int_or_float(res)
                }
                Value::Decimal { mantissa, scale } => {
                    let f = decimal_to_f64(*mantissa, *scale);
                    if !f.is_finite() {
                        return None;
                    }
                    let res = match fn_name {
                        "floor" => f.floor(),
                        "ceil" => f.ceil(),
                        _ => f.round(),
                    };
                    float_to_int_or_float(res)
                }
                _ => None,
            }
        }
        "min" | "max" => {
            if args.is_empty() {
                return None;
            }
            let want = if fn_name == "min" {
                Ordering::Less
            } else {
                Ordering::Greater
            };
            let mut best = args[0].clone()?;
            if let Value::Float64(f) = best
                && f.is_nan()
            {
                return None;
            }
            for item in &args[1..] {
                let v = item.as_ref()?;
                if let Value::Float64(f) = v
                    && f.is_nan()
                {
                    return None;
                }
                if compare_values_pred(v, &best) == Some(want) {
                    best = v.clone();
                }
            }
            Some(best)
        }
        "year" | "month" | "day" | "hour" | "epoch" => {
            if args.len() != 1 {
                return None;
            }
            let Value::Timestamp(micros) = args[0].as_ref()? else {
                return None;
            };
            let dt = DateTime::from_timestamp_micros(*micros)?;
            let out = match fn_name {
                "year" => i64::from(dt.year()),
                "month" => i64::from(dt.month()),
                "day" => i64::from(dt.day()),
                "hour" => i64::from(dt.hour()),
                _ => dt.timestamp(),
            };
            Some(Value::Int64(out))
        }
        "-" if args.len() == 1 => match args[0].as_ref()? {
            Value::Int64(i) => i.checked_neg().map(Value::Int64),
            Value::Ref(u) => i64::try_from(*u)
                .ok()
                .and_then(i64::checked_neg)
                .map(Value::Int64),
            Value::Float64(f) => Some(Value::Float64(canonicalize_f64(-*f))),
            Value::Decimal { mantissa, scale } => {
                mantissa.checked_neg().map(|m| Value::decimal(m, *scale))
            }
            _ => None,
        },
        "+" | "-" | "*" | "/" | "mod" => {
            if args.len() < 2 {
                return None;
            }
            let mut acc = args[0].clone()?;
            for next_opt in &args[1..] {
                let rhs = next_opt.as_ref()?;
                acc = eval_binary_math(fn_name, &acc, rhs)?;
            }
            Some(acc)
        }
        _ => None,
    }
}

#[inline]
fn float_to_int_or_float(f: f64) -> Option<Value> {
    if !f.is_finite() {
        return None;
    }
    // Safe range where f64 -> i64 conversion never saturates/overflows
    if (-9_007_199_254_740_992.0..=9_007_199_254_740_992.0).contains(&f) {
        #[allow(
            clippy::cast_possible_truncation,
            reason = "explicit Datalog float-to-int truncation"
        )]
        Some(Value::Int64(f as i64))
    } else {
        Some(Value::Float64(canonicalize_f64(f)))
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog numeric promotion / floating-point aggregation"
)]
fn coerce_ref_numeric(v: &Value) -> Value {
    match v {
        Value::Ref(u) => {
            if let Ok(i) = i64::try_from(*u) {
                Value::Int64(i)
            } else {
                Value::Float64(*u as f64)
            }
        }
        other => other.clone(),
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog numeric promotion / floating-point aggregation"
)]
fn eval_binary_math(op: &str, lhs_raw: &Value, rhs_raw: &Value) -> Option<Value> {
    let lhs = coerce_ref_numeric(lhs_raw);
    let rhs = coerce_ref_numeric(rhs_raw);

    match (&lhs, &rhs) {
        (Value::Int64(a), Value::Int64(b)) => match op {
            "+" => a.checked_add(*b).map(Value::Int64),
            "-" => a.checked_sub(*b).map(Value::Int64),
            "*" => a.checked_mul(*b).map(Value::Int64),
            "/" => {
                if *b == 0 {
                    None
                } else {
                    a.checked_div(*b).map(Value::Int64)
                }
            }
            "mod" => {
                if *b == 0 {
                    None
                } else {
                    let rem = a.checked_rem(*b)?;
                    if (rem > 0 && *b < 0) || (rem < 0 && *b > 0) {
                        rem.checked_add(*b).map(Value::Int64)
                    } else {
                        Some(Value::Int64(rem))
                    }
                }
            }
            _ => None,
        },
        (Value::Float64(a), Value::Float64(b)) => eval_f64_math(op, *a, *b),
        (Value::Int64(a), Value::Float64(b)) => eval_f64_math(op, *a as f64, *b),
        (Value::Float64(a), Value::Int64(b)) => eval_f64_math(op, *a, *b as f64),
        (
            Value::Decimal {
                mantissa: m1,
                scale: s1,
            },
            Value::Decimal {
                mantissa: m2,
                scale: s2,
            },
        ) => eval_decimal_math(op, *m1, *s1, *m2, *s2),
        (Value::Decimal { mantissa, scale }, Value::Int64(b)) => {
            eval_decimal_math(op, *mantissa, *scale, i128::from(*b), 0)
        }
        (Value::Int64(a), Value::Decimal { mantissa, scale }) => {
            eval_decimal_math(op, i128::from(*a), 0, *mantissa, *scale)
        }
        (Value::Decimal { mantissa, scale }, Value::Float64(b)) => {
            eval_f64_math(op, decimal_to_f64(*mantissa, *scale), *b)
        }
        (Value::Float64(a), Value::Decimal { mantissa, scale }) => {
            eval_f64_math(op, *a, decimal_to_f64(*mantissa, *scale))
        }
        _ => None,
    }
}

#[inline]
fn eval_f64_math(op: &str, a: f64, b: f64) -> Option<Value> {
    match op {
        "+" => Some(Value::Float64(canonicalize_f64(a + b))),
        "-" => Some(Value::Float64(canonicalize_f64(a - b))),
        "*" => Some(Value::Float64(canonicalize_f64(a * b))),
        "/" => {
            if b == 0.0 {
                None
            } else {
                Some(Value::Float64(canonicalize_f64(a / b)))
            }
        }
        "mod" => {
            if b == 0.0 {
                None
            } else {
                let mut r = a % b;
                if (r > 0.0 && b < 0.0) || (r < 0.0 && b > 0.0) {
                    r += b;
                }
                Some(Value::Float64(canonicalize_f64(r)))
            }
        }
        _ => None,
    }
}

fn eval_decimal_math(op: &str, m1: i128, s1: u8, m2: i128, s2: u8) -> Option<Value> {
    let (m1, s1) = normalize_decimal(m1, s1);
    let (m2, s2) = normalize_decimal(m2, s2);

    match op {
        "+" | "-" => {
            let target_s = s1.max(s2);
            let f1 = 10_i128.checked_pow(u32::from(target_s - s1))?;
            let f2 = 10_i128.checked_pow(u32::from(target_s - s2))?;
            let lhs = m1.checked_mul(f1)?;
            let rhs = m2.checked_mul(f2)?;
            let res = if op == "+" {
                lhs.checked_add(rhs)?
            } else {
                lhs.checked_sub(rhs)?
            };
            Some(Value::decimal(res, target_s))
        }
        "*" => {
            let sum_s = s1.checked_add(s2)?;
            if sum_s <= MAX_DECIMAL_SCALE
                && let Some(prod) = m1.checked_mul(m2)
            {
                Some(Value::decimal(prod, sum_s))
            } else {
                eval_f64_math("*", decimal_to_f64(m1, s1), decimal_to_f64(m2, s2))
            }
        }
        "/" => {
            if m2 == 0 {
                return None;
            }
            let extra_scale: u8 = 6;
            let num_scale = s1
                .saturating_add(s2)
                .saturating_add(extra_scale)
                .min(MAX_DECIMAL_SCALE);
            let shift = num_scale.saturating_sub(s1);
            if let Some(factor) = 10_i128.checked_pow(u32::from(shift))
                && let Some(scaled_m1) = m1.checked_mul(factor)
            {
                let out_scale = num_scale.saturating_sub(s2);
                Some(Value::decimal(scaled_m1 / m2, out_scale))
            } else {
                eval_f64_math("/", decimal_to_f64(m1, s1), decimal_to_f64(m2, s2))
            }
        }
        "mod" => eval_f64_math("mod", decimal_to_f64(m1, s1), decimal_to_f64(m2, s2)),
        _ => None,
    }
}

fn eval_tuple_fn(
    fn_name: &str,
    args: &[Option<Value>],
    arity: usize,
) -> Result<Option<Vec<Value>>, MesoError> {
    match fn_name {
        "untuple" => {
            if args.len() != 1 {
                return Err(MesoError::PlanError(
                    "untuple expects exactly 1 argument".into(),
                ));
            }
            match &args[0] {
                Some(Value::List(items)) => {
                    if items.len() != arity {
                        return Err(MesoError::PlanError(format!(
                            "Tuple binding arity mismatch in untuple: expected {}, got {}",
                            arity,
                            items.len()
                        )));
                    }
                    Ok(Some(items.clone()))
                }
                _ => Ok(None),
            }
        }
        "ground" => {
            if args.len() == 1
                && let Some(Value::List(items)) = &args[0]
            {
                if items.len() != arity {
                    return Err(MesoError::PlanError(format!(
                        "Tuple binding arity mismatch in ground: expected {}, got {}",
                        arity,
                        items.len()
                    )));
                }
                return Ok(Some(items.clone()));
            }
            if args.len() != arity {
                return Err(MesoError::PlanError(format!(
                    "Tuple binding arity mismatch in ground: expected {}, got {}",
                    arity,
                    args.len()
                )));
            }
            let mut out = Vec::with_capacity(arity);
            for a in args {
                let Some(v) = a else {
                    return Ok(None);
                };
                out.push(v.clone());
            }
            Ok(Some(out))
        }
        "tuple" | "vector" => {
            if args.len() != arity {
                return Err(MesoError::PlanError(format!(
                    "Tuple binding arity mismatch in {}: expected {}, got {}",
                    fn_name,
                    arity,
                    args.len()
                )));
            }
            let mut out = Vec::with_capacity(arity);
            for a in args {
                let Some(v) = a else {
                    return Ok(None);
                };
                out.push(v.clone());
            }
            Ok(Some(out))
        }
        "split" => {
            if args.len() != 2 {
                return Ok(None);
            }
            let (Some(Value::String(s)), Some(Value::String(delim))) = (&args[0], &args[1]) else {
                return Ok(None);
            };
            let parts: Vec<Value> = s
                .split(delim.as_str())
                .map(|p| Value::String(p.to_string()))
                .collect();
            if parts.len() == arity {
                Ok(Some(parts))
            } else {
                Ok(None)
            }
        }
        _ => {
            if let Some(Value::List(items)) = eval_scalar(fn_name, args)
                && items.len() == arity
            {
                return Ok(Some(items));
            }
            Ok(None)
        }
    }
}

fn eval_collection_fn(fn_name: &str, args: &[Option<Value>]) -> Vec<Value> {
    match fn_name {
        "split" if args.len() == 2 => {
            let (Some(Value::String(s)), Some(Value::String(delim))) = (&args[0], &args[1]) else {
                return Vec::new();
            };
            s.split(delim.as_str())
                .map(|p| Value::String(p.to_string()))
                .collect()
        }
        "range" if args.len() == 2 => {
            let (Some(Value::Int64(start)), Some(Value::Int64(end))) = (&args[0], &args[1]) else {
                return Vec::new();
            };
            if start >= end {
                return Vec::new();
            }
            let cap = usize::try_from((*end - *start).min(100_000)).unwrap_or(0);
            let mut items = Vec::with_capacity(cap);
            for v in *start..*end {
                items.push(Value::Int64(v));
                if items.len() >= 1_000_000 {
                    break;
                }
            }
            items
        }
        "ground" | "untuple" | "tuple" | "vector" => {
            if args.len() == 1
                && let Some(Value::List(items)) = &args[0]
            {
                return items.clone();
            }
            if matches!(fn_name, "tuple" | "vector") {
                return args.iter().flatten().cloned().collect();
            }
            Vec::new()
        }
        _ => match eval_scalar(fn_name, args) {
            Some(Value::List(items)) => items,
            _ => Vec::new(),
        },
    }
}

fn eval_relation_fn(
    fn_name: &str,
    args: &[Option<Value>],
    arity: usize,
) -> Result<Vec<Vec<Value>>, MesoError> {
    match fn_name {
        "split" if arity == 1 && args.len() == 2 => {
            let (Some(Value::String(s)), Some(Value::String(delim))) = (&args[0], &args[1]) else {
                return Ok(Vec::new());
            };
            Ok(s.split(delim.as_str())
                .map(|p| vec![Value::String(p.to_string())])
                .collect())
        }
        "range" if arity == 1 && args.len() == 2 => {
            let (Some(Value::Int64(start)), Some(Value::Int64(end))) = (&args[0], &args[1]) else {
                return Ok(Vec::new());
            };
            if start >= end {
                return Ok(Vec::new());
            }
            let cap = usize::try_from((*end - *start).min(100_000)).unwrap_or(0);
            let mut rows = Vec::with_capacity(cap);
            for v in *start..*end {
                rows.push(vec![Value::Int64(v)]);
                if rows.len() >= 1_000_000 {
                    break;
                }
            }
            Ok(rows)
        }
        "ground" | "untuple" => {
            if args.len() != 1 {
                return Ok(Vec::new());
            }
            let Some(Value::List(outer)) = &args[0] else {
                return Ok(Vec::new());
            };
            let mut rows = Vec::with_capacity(outer.len());
            for elem in outer {
                match elem {
                    Value::List(inner) => {
                        if inner.len() != arity {
                            return Err(MesoError::PlanError(format!(
                                "Relation binding arity mismatch in {}: expected {}, got {}",
                                fn_name,
                                arity,
                                inner.len()
                            )));
                        }
                        rows.push(inner.clone());
                    }
                    other if arity == 1 => rows.push(vec![other.clone()]),
                    _ => {
                        return Err(MesoError::PlanError(format!(
                            "Relation binding in {fn_name} expects tuple rows of arity {arity}"
                        )));
                    }
                }
            }
            Ok(rows)
        }
        _ => Ok(Vec::new()),
    }
}

// =============================================================================
// Aggregations & Arrow RecordBatch Materialization
// =============================================================================

/// Supported Datalog aggregate functions, including parametric `MinN`, `MaxN`, and `SampleN`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggKind {
    Count,
    CountDistinct,
    Sum,
    Min,
    Max,
    Avg,
    Distinct,
    Median,
    Variance,
    Stddev,
    MinN(usize),
    MaxN(usize),
    SampleN(usize),
}

impl AggKind {
    pub fn parse(func: &str, param: Option<usize>) -> Result<Self, MesoError> {
        if param == Some(0) {
            return Err(MesoError::InvalidQuery(format!(
                "Parametric aggregate '{func}' count must be positive"
            )));
        }
        match (func.to_ascii_lowercase().as_str(), param) {
            ("count", None) => Ok(AggKind::Count),
            ("count-distinct" | "count_distinct", None) => Ok(AggKind::CountDistinct),
            ("sum", None) => Ok(AggKind::Sum),
            ("avg", None) => Ok(AggKind::Avg),
            ("distinct", None) => Ok(AggKind::Distinct),
            ("median", None) => Ok(AggKind::Median),
            ("variance", None) => Ok(AggKind::Variance),
            ("stddev", None) => Ok(AggKind::Stddev),
            ("min", None) => Ok(AggKind::Min),
            ("min", Some(n)) => Ok(AggKind::MinN(n)),
            ("max", None) => Ok(AggKind::Max),
            ("max", Some(n)) => Ok(AggKind::MaxN(n)),
            ("sample", Some(n)) => Ok(AggKind::SampleN(n)),
            ("sample", None) => Err(MesoError::PlanError(
                "Aggregate 'sample' requires a count parameter, e.g. (sample 5 ?x)".into(),
            )),
            (name, Some(_)) => Err(MesoError::PlanError(format!(
                "Aggregate '{name}' does not accept a count parameter"
            ))),
            _ => Err(MesoError::PlanError(format!(
                "Unknown aggregate function: {func}"
            ))),
        }
    }
}

#[inline]
#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog numeric promotion / floating-point aggregation"
)]
fn value_as_finite_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Int64(i) => Some(*i as f64),
        Value::Ref(u) => Some(*u as f64),
        Value::Float64(f) if f.is_finite() => Some(*f),
        Value::Decimal { mantissa, scale } => {
            let f = decimal_to_f64(*mantissa, *scale);
            f.is_finite().then_some(f)
        }
        _ => None,
    }
}

#[inline]
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Running numeric state for `sum`, promoting `Int64`/`Decimal` to `Float64` on overflow or mixed numeric inputs.
#[derive(Clone, Debug)]
pub enum SumState {
    Empty,
    Int(i64),
    Float(f64),
    Decimal { mantissa: i128, scale: u8 },
}

/// Per-group aggregate state machine (Welford online variance/stddev, deterministic `SplitMix64` reservoir sampling for `SampleN`).
#[derive(Clone, Debug)]
pub enum AggAccumulator {
    Count(i64),
    CountDistinct(AHashSet<JoinScalar>),
    Sum(SumState),
    Min(Option<Value>),
    Max(Option<Value>),
    Avg {
        sum: f64,
        count: u64,
    },
    Distinct(BTreeSet<Value>),
    Median(Vec<f64>),
    Welford {
        count: u64,
        mean: f64,
        m2: f64,
        is_stddev: bool,
    },
    MinN {
        n: usize,
        set: BTreeSet<Value>,
    },
    MaxN {
        n: usize,
        set: BTreeSet<Value>,
    },
    SampleN {
        k: usize,
        seen: u64,
        rng_state: u64,
        reservoir: Vec<Value>,
    },
}

impl AggAccumulator {
    pub fn new(kind: AggKind) -> Self {
        match kind {
            AggKind::Count => AggAccumulator::Count(0),
            AggKind::CountDistinct => AggAccumulator::CountDistinct(AHashSet::new()),
            AggKind::Sum => AggAccumulator::Sum(SumState::Empty),
            AggKind::Min => AggAccumulator::Min(None),
            AggKind::Max => AggAccumulator::Max(None),
            AggKind::Avg => AggAccumulator::Avg { sum: 0.0, count: 0 },
            AggKind::Distinct => AggAccumulator::Distinct(BTreeSet::new()),
            AggKind::Median => AggAccumulator::Median(Vec::new()),
            AggKind::Variance => AggAccumulator::Welford {
                count: 0,
                mean: 0.0,
                m2: 0.0,
                is_stddev: false,
            },
            AggKind::Stddev => AggAccumulator::Welford {
                count: 0,
                mean: 0.0,
                m2: 0.0,
                is_stddev: true,
            },
            AggKind::MinN(n) => AggAccumulator::MinN {
                n,
                set: BTreeSet::new(),
            },
            AggKind::MaxN(n) => AggAccumulator::MaxN {
                n,
                set: BTreeSet::new(),
            },
            AggKind::SampleN(k) => AggAccumulator::SampleN {
                k,
                seen: 0,
                rng_state: 0x243f_6a88_85a3_08d3 ^ (k as u64),
                reservoir: Vec::with_capacity(k.min(1024)),
            },
        }
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "Datalog numeric promotion / floating-point aggregation"
    )]
    pub fn update(&mut self, val: &Value) {
        match self {
            AggAccumulator::Count(n) => {
                *n += 1;
            }
            AggAccumulator::CountDistinct(set) => {
                set.insert(JoinScalar::from_value(val));
            }
            AggAccumulator::Sum(state) => {
                let next = match (&*state, val) {
                    (SumState::Empty, Value::Int64(i)) => SumState::Int(*i),
                    (SumState::Empty, Value::Ref(u)) => {
                        if let Ok(i) = i64::try_from(*u) {
                            SumState::Int(i)
                        } else {
                            SumState::Float(*u as f64)
                        }
                    }
                    (SumState::Empty, Value::Float64(f)) => SumState::Float(*f),
                    (SumState::Empty, Value::Decimal { mantissa, scale }) => {
                        let (m, s) = normalize_decimal(*mantissa, *scale);
                        SumState::Decimal {
                            mantissa: m,
                            scale: s,
                        }
                    }
                    (SumState::Int(acc), Value::Int64(i)) => {
                        if let Some(s) = acc.checked_add(*i) {
                            SumState::Int(s)
                        } else {
                            SumState::Float((*acc as f64) + (*i as f64))
                        }
                    }
                    (SumState::Int(acc), Value::Ref(u)) => {
                        if let Ok(i) = i64::try_from(*u)
                            && let Some(s) = acc.checked_add(i)
                        {
                            SumState::Int(s)
                        } else {
                            SumState::Float((*acc as f64) + (*u as f64))
                        }
                    }
                    (SumState::Int(acc), Value::Float64(f)) => SumState::Float((*acc as f64) + *f),
                    (SumState::Float(acc), Value::Int64(i)) => SumState::Float(*acc + (*i as f64)),
                    (SumState::Float(acc), Value::Ref(u)) => SumState::Float(*acc + (*u as f64)),
                    (SumState::Float(acc), Value::Float64(f)) => SumState::Float(*acc + *f),
                    (
                        SumState::Decimal {
                            mantissa: m1,
                            scale: s1,
                        },
                        Value::Decimal {
                            mantissa: m2,
                            scale: s2,
                        },
                    ) => {
                        if let Some(Value::Decimal { mantissa, scale }) =
                            eval_decimal_math("+", *m1, *s1, *m2, *s2)
                        {
                            SumState::Decimal { mantissa, scale }
                        } else {
                            SumState::Float(decimal_to_f64(*m1, *s1) + decimal_to_f64(*m2, *s2))
                        }
                    }
                    (
                        SumState::Decimal {
                            mantissa: m1,
                            scale: s1,
                        },
                        Value::Int64(i),
                    ) => {
                        if let Some(Value::Decimal { mantissa, scale }) =
                            eval_decimal_math("+", *m1, *s1, i128::from(*i), 0)
                        {
                            SumState::Decimal { mantissa, scale }
                        } else {
                            SumState::Float(decimal_to_f64(*m1, *s1) + (*i as f64))
                        }
                    }
                    (SumState::Int(acc), Value::Decimal { mantissa, scale }) => {
                        if let Some(Value::Decimal {
                            mantissa: m_out,
                            scale: s_out,
                        }) = eval_decimal_math("+", i128::from(*acc), 0, *mantissa, *scale)
                        {
                            SumState::Decimal {
                                mantissa: m_out,
                                scale: s_out,
                            }
                        } else {
                            SumState::Float((*acc as f64) + decimal_to_f64(*mantissa, *scale))
                        }
                    }
                    (other, _) => other.clone(),
                };
                *state = next;
            }
            AggAccumulator::Min(cur) => {
                if let Value::Float64(f) = val
                    && f.is_nan()
                {
                    return;
                }
                match cur {
                    None => *cur = Some(val.clone()),
                    Some(existing) => {
                        if compare_values_pred(val, existing) == Some(Ordering::Less) {
                            *cur = Some(val.clone());
                        }
                    }
                }
            }
            AggAccumulator::Max(cur) => {
                if let Value::Float64(f) = val
                    && f.is_nan()
                {
                    return;
                }
                match cur {
                    None => *cur = Some(val.clone()),
                    Some(existing) => {
                        if compare_values_pred(val, existing) == Some(Ordering::Greater) {
                            *cur = Some(val.clone());
                        }
                    }
                }
            }
            AggAccumulator::Avg { sum, count } => {
                if let Some(n) = value_as_finite_f64(val) {
                    *sum += n;
                    *count += 1;
                }
            }
            AggAccumulator::Distinct(set) => {
                set.insert(val.clone());
            }
            AggAccumulator::Median(vals) => {
                if let Some(n) = value_as_finite_f64(val) {
                    vals.push(n);
                }
            }
            AggAccumulator::Welford {
                count, mean, m2, ..
            } => {
                if let Some(x) = value_as_finite_f64(val) {
                    *count += 1;
                    let delta = x - *mean;
                    *mean += delta / (*count as f64);
                    let delta2 = x - *mean;
                    *m2 += delta * delta2;
                }
            }
            AggAccumulator::MinN { n, set } => {
                if let Value::Float64(f) = val
                    && f.is_nan()
                {
                    return;
                }
                set.insert(val.clone());
                while set.len() > *n {
                    let _ = set.pop_last();
                }
            }
            AggAccumulator::MaxN { n, set } => {
                if let Value::Float64(f) = val
                    && f.is_nan()
                {
                    return;
                }
                set.insert(val.clone());
                while set.len() > *n {
                    let _ = set.pop_first();
                }
            }
            AggAccumulator::SampleN {
                k,
                seen,
                rng_state,
                reservoir,
            } => {
                *seen += 1;
                if reservoir.len() < *k {
                    reservoir.push(val.clone());
                } else if *k > 0 {
                    #[allow(
                        clippy::cast_possible_truncation,
                        reason = "reservoir sample index bounded by sample size"
                    )]
                    let j = (splitmix64(rng_state) % *seen) as usize;
                    if j < *k {
                        reservoir[j] = val.clone();
                    }
                }
            }
        }
    }

    #[allow(
        clippy::cast_precision_loss,
        reason = "Datalog numeric promotion / floating-point aggregation"
    )]
    pub fn finalize(&self) -> Option<Value> {
        match self {
            AggAccumulator::Count(n) => Some(Value::Int64(*n)),
            AggAccumulator::CountDistinct(set) => {
                Some(Value::Int64(i64::try_from(set.len()).unwrap_or(i64::MAX)))
            }
            AggAccumulator::Sum(state) => match state {
                SumState::Empty => None,
                SumState::Int(i) => Some(Value::Int64(*i)),
                SumState::Float(f) => Some(Value::Float64(canonicalize_f64(*f))),
                SumState::Decimal { mantissa, scale } => Some(Value::decimal(*mantissa, *scale)),
            },
            AggAccumulator::Min(opt) | AggAccumulator::Max(opt) => opt.clone(),
            AggAccumulator::Avg { sum, count } => {
                if *count == 0 {
                    None
                } else {
                    Some(Value::Float64(canonicalize_f64(*sum / (*count as f64))))
                }
            }
            AggAccumulator::Distinct(set) | AggAccumulator::MinN { set, .. } => {
                if set.is_empty() {
                    None
                } else {
                    Some(Value::List(set.iter().cloned().collect()))
                }
            }
            AggAccumulator::Median(vals) => {
                if vals.is_empty() {
                    return None;
                }
                let mut sorted = vals.clone();
                sorted.sort_by(f64::total_cmp);
                let len = sorted.len();
                let med = if len % 2 == 1 {
                    sorted[len / 2]
                } else {
                    f64::midpoint(sorted[len / 2 - 1], sorted[len / 2])
                };
                Some(Value::Float64(canonicalize_f64(med)))
            }
            AggAccumulator::Welford {
                count,
                m2,
                is_stddev,
                ..
            } => {
                if *count == 0 {
                    return None;
                }
                let var = (*m2 / (*count as f64)).max(0.0);
                let out = if *is_stddev { var.sqrt() } else { var };
                Some(Value::Float64(canonicalize_f64(out)))
            }
            AggAccumulator::MaxN { set, .. } => {
                if set.is_empty() {
                    None
                } else {
                    Some(Value::List(set.iter().rev().cloned().collect()))
                }
            }
            AggAccumulator::SampleN { reservoir, .. } => {
                if reservoir.is_empty() {
                    None
                } else {
                    Some(Value::List(reservoir.clone()))
                }
            }
        }
    }
}

/// Row-major post-projection query output prior to Arrow `RecordBatch` conversion.
#[derive(Debug, Clone)]
pub struct ProjectedOutput {
    pub col_names: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// Column-major post-projection query output prior to Arrow `RecordBatch` conversion.
#[derive(Debug, Clone)]
pub struct ProjectedColumns {
    pub col_names: Vec<String>,
    pub cols: Vec<Vec<Value>>,
}

#[allow(
    clippy::too_many_arguments,
    reason = "query materialization requires snapshot view, schema, format, and temporal cutoffs"
)]
pub fn materialize_query_output(
    find_specs: &[FindSpec],
    rel: &Relation,
    interner: &VarInterner,
    view: &WorldView,
    active_schema: &SchemaMap,
    format: &OutputFormat,
    as_of: Option<i64>,
    as_of_tx: Option<u64>,
) -> Result<Vec<RecordBatch>, MesoError> {
    let dummy_query = Query {
        find: find_specs.to_vec(),
        ..Default::default()
    };
    let projected = project_query_columns(
        &dummy_query,
        rel,
        interner,
        view,
        active_schema,
        format,
        as_of,
        as_of_tx,
        false,
        None,
    )?;
    columns_to_record_batches(&projected)
}

#[allow(
    clippy::too_many_arguments,
    reason = "row projection requires query AST, relation, snapshot view, schema, format, temporal cutoffs, and deadline"
)]
pub fn project_query_rows(
    query: &Query,
    rel: &Relation,
    interner: &VarInterner,
    view: &WorldView,
    active_schema: &SchemaMap,
    format: &OutputFormat,
    as_of: Option<i64>,
    as_of_tx: Option<u64>,
    deadline: Option<Instant>,
) -> Result<ProjectedOutput, MesoError> {
    let projected = project_query_columns(
        query,
        rel,
        interner,
        view,
        active_schema,
        format,
        as_of,
        as_of_tx,
        false,
        deadline,
    )?;
    let num_rows = projected.cols.first().map_or(0, Vec::len);
    if num_rows == 0 {
        return Ok(ProjectedOutput {
            col_names: projected.col_names,
            rows: Vec::new(),
        });
    }
    let num_cols = projected.cols.len();
    let mut col_iters: Vec<_> = projected.cols.into_iter().map(Vec::into_iter).collect();
    let mut rows = Vec::with_capacity(num_rows);
    for _ in 0..num_rows {
        let mut row = Vec::with_capacity(num_cols);
        for it in &mut col_iters {
            row.push(it.next().unwrap());
        }
        rows.push(row);
    }
    Ok(ProjectedOutput {
        col_names: projected.col_names,
        rows,
    })
}

#[allow(
    clippy::too_many_arguments,
    reason = "column projection requires query AST, relation, snapshot view, schema, format, temporal cutoffs, dedup flag, and deadline"
)]
pub fn project_query_columns(
    query: &Query,
    rel: &Relation,
    interner: &VarInterner,
    view: &WorldView,
    active_schema: &SchemaMap,
    format: &OutputFormat,
    as_of: Option<i64>,
    as_of_tx: Option<u64>,
    skip_dedup: bool,
    deadline: Option<Instant>,
) -> Result<ProjectedColumns, MesoError> {
    enum ResolvedFind<'a> {
        Var {
            var_name: String,
            col_name: String,
            col_idx: usize,
        },
        PullVar {
            var_name: String,
            col_name: String,
            col_idx: usize,
            pattern: &'a crate::ast::PullPattern,
        },
        PullConst {
            col_name: String,
            entity_id: u64,
            pattern: &'a crate::ast::PullPattern,
        },
        Agg {
            col_name: String,
            kind: AggKind,
            col_idx: usize,
        },
    }

    check_deadline(deadline)?;

    let find_specs = &query.find;
    if find_specs.is_empty() {
        return Ok(ProjectedColumns {
            col_names: Vec::new(),
            cols: Vec::new(),
        });
    }

    if matches!(
        query.find_shape,
        FindReturnShape::Scalar | FindReturnShape::Collection
    ) && find_specs.len() != 1
    {
        return Err(MesoError::InvalidQuery(format!(
            "{:?} :find shape requires exactly 1 projection element, got {}",
            query.find_shape,
            find_specs.len()
        )));
    }

    if let Some(ref rk) = query.return_keys {
        if query.find_shape != FindReturnShape::Relation {
            return Err(MesoError::InvalidQuery(
                ":keys/:strs/:syms can only be used with relation :find shape".into(),
            ));
        }
        if rk.names().len() != find_specs.len() {
            return Err(MesoError::InvalidQuery(format!(
                "Return keys count ({}) does not match :find count ({})",
                rk.names().len(),
                find_specs.len()
            )));
        }
    }

    let has_pull = find_specs
        .iter()
        .any(|fs| matches!(fs, FindSpec::Pull(_, _)));
    if has_pull && *format == OutputFormat::Tabular {
        return Err(MesoError::InvalidQuery(
            "Cannot return nested 'pull' data in Tabular format.".into(),
        ));
    }

    let has_agg = find_specs
        .iter()
        .any(|fs| matches!(fs, FindSpec::Aggregate { .. }));

    let mut resolved_finds = Vec::with_capacity(find_specs.len());
    for (idx, spec) in find_specs.iter().enumerate() {
        let override_name = query
            .return_keys
            .as_ref()
            .and_then(|rk| rk.names().get(idx))
            .cloned();
        match spec {
            FindSpec::Variable(v) => {
                let vid = interner.lookup(v).ok_or_else(|| {
                    MesoError::PlanError(format!("Unbound variable in find: {v}"))
                })?;
                let ci = rel.col_index(vid).ok_or_else(|| {
                    MesoError::PlanError(format!("Unbound variable in find: {v}"))
                })?;
                resolved_finds.push(ResolvedFind::Var {
                    var_name: v.clone(),
                    col_name: override_name.unwrap_or_else(|| v.replace('?', "")),
                    col_idx: ci,
                });
            }
            FindSpec::Pull(target, pattern) => {
                if !target.starts_with('?')
                    && let Ok(eid) = target.parse::<u64>()
                {
                    resolved_finds.push(ResolvedFind::PullConst {
                        col_name: override_name.unwrap_or_else(|| target.clone()),
                        entity_id: eid,
                        pattern,
                    });
                } else {
                    let vid = interner.lookup(target).ok_or_else(|| {
                        MesoError::PlanError(format!("Unbound variable in find: {target}"))
                    })?;
                    let ci = rel.col_index(vid).ok_or_else(|| {
                        MesoError::PlanError(format!("Unbound variable in find: {target}"))
                    })?;
                    resolved_finds.push(ResolvedFind::PullVar {
                        var_name: target.clone(),
                        col_name: override_name.unwrap_or_else(|| target.replace('?', "")),
                        col_idx: ci,
                        pattern,
                    });
                }
            }
            FindSpec::Aggregate { func, arg, param } => {
                let kind = AggKind::parse(func, *param)?;
                let vid = interner.lookup(arg).ok_or_else(|| {
                    MesoError::PlanError(format!("Unbound aggregate variable: {arg}"))
                })?;
                let ci = rel.col_index(vid).ok_or_else(|| {
                    MesoError::PlanError(format!("Unbound aggregate variable: {arg}"))
                })?;
                let default_name = match param {
                    Some(n) => format!("{}_{}_{}", func, n, arg.replace('?', "")),
                    None => format!("{}_{}", func, arg.replace('?', "")),
                };
                resolved_finds.push(ResolvedFind::Agg {
                    col_name: override_name.unwrap_or(default_name),
                    kind,
                    col_idx: ci,
                });
            }
        }
    }

    let col_names: Vec<String> = resolved_finds
        .iter()
        .map(|rf| match rf {
            ResolvedFind::Var { col_name, .. }
            | ResolvedFind::PullVar { col_name, .. }
            | ResolvedFind::PullConst { col_name, .. }
            | ResolvedFind::Agg { col_name, .. } => col_name.clone(),
        })
        .collect();

    // Validate `:with` variables are bound in `rel`
    let mut with_col_indices: Vec<usize> = Vec::with_capacity(query.with_vars.len());
    for wv in &query.with_vars {
        let vid = interner
            .lookup(wv)
            .ok_or_else(|| MesoError::PlanError(format!("Unbound variable in :with: {wv}")))?;
        let ci = rel
            .col_index(vid)
            .ok_or_else(|| MesoError::PlanError(format!("Unbound variable in :with: {wv}")))?;
        if !with_col_indices.contains(&ci) {
            with_col_indices.push(ci);
        }
    }

    if !has_agg {
        // Validate `:order-by` variables against `:where` bindings before projection
        let mut order_specs: Vec<(usize, SortDir)> = Vec::with_capacity(query.order_by.len());
        for (var_name, dir) in &query.order_by {
            let vid = interner.lookup(var_name).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable in :order-by: {var_name}"))
            })?;
            let ci = rel.col_index(vid).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable in :order-by: {var_name}"))
            })?;
            order_specs.push((ci, *dir));
        }

        if rel.is_empty() {
            return Ok(ProjectedColumns {
                col_names,
                cols: Vec::new(),
            });
        }

        let mut key_col_indices = Vec::new();
        for rf in &resolved_finds {
            match rf {
                ResolvedFind::Var { col_idx, .. } | ResolvedFind::PullVar { col_idx, .. } => {
                    if !key_col_indices.contains(col_idx) {
                        key_col_indices.push(*col_idx);
                    }
                }
                ResolvedFind::PullConst { .. } | ResolvedFind::Agg { .. } => {}
            }
        }
        // Include `:with` columns in deduplication key so distinct `:with` tuples are retained
        for &wci in &with_col_indices {
            if !key_col_indices.contains(&wci) {
                key_col_indices.push(wci);
            }
        }

        let mut row_order: Vec<usize> = (0..rel.rows).collect();
        if !order_specs.is_empty() {
            row_order.sort_by(|&a, &b| {
                let ra = rel.row(a);
                let rb = rel.row(b);
                for &(ci, dir) in &order_specs {
                    let ord = match dir {
                        SortDir::Asc => ra[ci].cmp(&rb[ci]),
                        SortDir::Desc => rb[ci].cmp(&ra[ci]),
                    };
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                Ordering::Equal
            });
        }

        let unique_rows: Vec<usize> = if key_col_indices.is_empty() {
            vec![row_order[0]]
        } else if skip_dedup || row_order.len() <= 1 {
            row_order
        } else {
            let mut out_rows = Vec::with_capacity(row_order.len());
            match key_col_indices.as_slice() {
                [c0] => {
                    let mut seen: AHashSet<&Value> = AHashSet::with_capacity(row_order.len());
                    for (idx, &r) in row_order.iter().enumerate() {
                        if (idx & 0xFF) == 0 {
                            check_deadline(deadline)?;
                        }
                        if seen.insert(&rel.row(r)[*c0]) {
                            out_rows.push(r);
                        }
                    }
                }
                [c0, c1] => {
                    let mut seen: AHashSet<(&Value, &Value)> =
                        AHashSet::with_capacity(row_order.len());
                    for (idx, &r) in row_order.iter().enumerate() {
                        if (idx & 0xFF) == 0 {
                            check_deadline(deadline)?;
                        }
                        let row = rel.row(r);
                        if seen.insert((&row[*c0], &row[*c1])) {
                            out_rows.push(r);
                        }
                    }
                }
                [c0, c1, c2] => {
                    let mut seen: AHashSet<(&Value, &Value, &Value)> =
                        AHashSet::with_capacity(row_order.len());
                    for (idx, &r) in row_order.iter().enumerate() {
                        if (idx & 0xFF) == 0 {
                            check_deadline(deadline)?;
                        }
                        let row = rel.row(r);
                        if seen.insert((&row[*c0], &row[*c1], &row[*c2])) {
                            out_rows.push(r);
                        }
                    }
                }
                _ => {
                    let mut seen: AHashSet<Box<[&Value]>> =
                        AHashSet::with_capacity(row_order.len());
                    let mut key_buf: Vec<&Value> = Vec::with_capacity(key_col_indices.len());
                    for (idx, &r) in row_order.iter().enumerate() {
                        if (idx & 0xFF) == 0 {
                            check_deadline(deadline)?;
                        }
                        let row = rel.row(r);
                        key_buf.clear();
                        for &ci in &key_col_indices {
                            key_buf.push(&row[ci]);
                        }
                        if !seen.contains(key_buf.as_slice()) {
                            seen.insert(key_buf.as_slice().into());
                            out_rows.push(r);
                        }
                    }
                }
            }
            out_rows
        };

        let offset = query.offset.unwrap_or(0);
        let mut surviving: Vec<usize> = if offset >= unique_rows.len() {
            Vec::new()
        } else if offset > 0 {
            let mut v = unique_rows;
            v.drain(0..offset);
            v
        } else {
            unique_rows
        };
        if let Some(lim) = query.limit {
            surviving.truncate(lim);
        }
        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Tuple
        ) {
            surviving.truncate(1);
        }

        if surviving.is_empty() {
            return Ok(ProjectedColumns {
                col_names,
                cols: Vec::new(),
            });
        }

        let num_out = surviving.len();
        let mut col_data: Vec<Vec<Value>> = Vec::with_capacity(resolved_finds.len());
        for rf in &resolved_finds {
            check_deadline(deadline)?;
            match rf {
                ResolvedFind::Var { col_idx, .. } => {
                    let mut vals = Vec::with_capacity(num_out);
                    for &r in &surviving {
                        vals.push(rel.row(r)[*col_idx].clone());
                    }
                    col_data.push(vals);
                }
                ResolvedFind::PullVar {
                    col_idx, pattern, ..
                } => {
                    let mut e_ids = Vec::with_capacity(num_out);
                    for &r in &surviving {
                        e_ids.push(value_as_entity_id(&rel.row(r)[*col_idx]).unwrap_or(0));
                    }
                    let pull_engine = PullEngine::new(view, active_schema, format, as_of, as_of_tx);
                    let arr = pull_engine.execute_pull_sync(&e_ids, pattern)?;
                    let vals = (0..arr.len())
                        .map(|i| Value::String(arr.value(i).to_string()))
                        .collect();
                    col_data.push(vals);
                }
                ResolvedFind::PullConst {
                    entity_id, pattern, ..
                } => {
                    let e_ids = vec![*entity_id; num_out];
                    let pull_engine = PullEngine::new(view, active_schema, format, as_of, as_of_tx);
                    let arr = pull_engine.execute_pull_sync(&e_ids, pattern)?;
                    let vals = (0..arr.len())
                        .map(|i| Value::String(arr.value(i).to_string()))
                        .collect();
                    col_data.push(vals);
                }
                ResolvedFind::Agg { .. } => unreachable!(),
            }
        }

        return Ok(ProjectedColumns {
            col_names,
            cols: col_data,
        });
    }

    // --- Aggregation Path ---
    let mut group_col_indices: Vec<usize> = Vec::new();
    let mut group_var_to_pos: AHashMap<String, usize> = AHashMap::new();
    let mut agg_specs: Vec<(AggKind, usize)> = Vec::new();

    for rf in &resolved_finds {
        match rf {
            ResolvedFind::Var {
                var_name, col_idx, ..
            }
            | ResolvedFind::PullVar {
                var_name, col_idx, ..
            } => {
                group_var_to_pos
                    .entry(var_name.clone())
                    .or_insert(group_col_indices.len());
                group_col_indices.push(*col_idx);
            }
            ResolvedFind::PullConst { .. } => {}
            ResolvedFind::Agg { kind, col_idx, .. } => {
                agg_specs.push((*kind, *col_idx));
            }
        }
    }

    // Validate `:order-by` variables against grouping variables
    let mut agg_order_specs: Vec<(usize, SortDir)> = Vec::with_capacity(query.order_by.len());
    for (var_name, dir) in &query.order_by {
        let &gpos = group_var_to_pos.get(var_name).ok_or_else(|| {
            MesoError::PlanError(format!(
                "Unbound or non-grouping variable in :order-by: {var_name}"
            ))
        })?;
        agg_order_specs.push((gpos, *dir));
    }

    let has_grouping = resolved_finds.iter().any(|rf| {
        matches!(
            rf,
            ResolvedFind::Var { .. }
                | ResolvedFind::PullVar { .. }
                | ResolvedFind::PullConst { .. }
        )
    });

    if rel.is_empty() {
        if has_grouping {
            return Ok(ProjectedColumns {
                col_names,
                cols: Vec::new(),
            });
        }
        let all_counts = agg_specs
            .iter()
            .all(|(k, _)| matches!(k, AggKind::Count | AggKind::CountDistinct));
        if !all_counts {
            return Ok(ProjectedColumns {
                col_names,
                cols: Vec::new(),
            });
        }

        let offset = query.offset.unwrap_or(0);
        if offset > 0 || query.limit == Some(0) {
            return Ok(ProjectedColumns {
                col_names,
                cols: Vec::new(),
            });
        }

        let cols = vec![vec![Value::Int64(0)]; resolved_finds.len()];
        return Ok(ProjectedColumns { col_names, cols });
    }

    // Datomic pre-aggregation set deduplication over (group_vars ∪ agg_arg_vars ∪ with_vars)
    let mut pre_agg_key_cols: Vec<usize> = Vec::new();
    for &ci in &group_col_indices {
        if !pre_agg_key_cols.contains(&ci) {
            pre_agg_key_cols.push(ci);
        }
    }
    for &(_, ci) in &agg_specs {
        if !pre_agg_key_cols.contains(&ci) {
            pre_agg_key_cols.push(ci);
        }
    }
    for &ci in &with_col_indices {
        if !pre_agg_key_cols.contains(&ci) {
            pre_agg_key_cols.push(ci);
        }
    }

    let mut groups: AHashMap<Vec<Value>, Vec<AggAccumulator>> = AHashMap::new();
    let mut group_order: Vec<Vec<Value>> = Vec::new();
    let mut seen_pre_agg: AHashSet<Vec<Value>> = AHashSet::with_capacity(rel.rows);
    let mut pre_key_buf = Vec::with_capacity(pre_agg_key_cols.len());
    let mut gkey_buf = Vec::with_capacity(group_col_indices.len());

    for r in 0..rel.rows {
        if (r & 0xFF) == 0 {
            check_deadline(deadline)?;
        }
        let row = rel.row(r);

        pre_key_buf.clear();
        for &ci in &pre_agg_key_cols {
            pre_key_buf.push(row[ci].clone());
        }
        if !seen_pre_agg.insert(pre_key_buf.clone()) {
            continue;
        }

        gkey_buf.clear();
        for &ci in &group_col_indices {
            gkey_buf.push(row[ci].clone());
        }

        let accs = if let Some(existing) = groups.get_mut(&gkey_buf) {
            existing
        } else {
            let init_accs: Vec<AggAccumulator> = agg_specs
                .iter()
                .map(|(k, _)| AggAccumulator::new(*k))
                .collect();
            group_order.push(gkey_buf.clone());
            groups.entry(gkey_buf.clone()).or_insert(init_accs)
        };

        for (acc, &(_, val_ci)) in accs.iter_mut().zip(agg_specs.iter()) {
            acc.update(&row[val_ci]);
        }
    }

    let mut valid_groups: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(group_order.len());
    for gkey in group_order {
        if let Some(accs) = groups.remove(&gkey) {
            let mut finalized = Vec::with_capacity(accs.len());
            let mut all_present = true;
            for acc in &accs {
                if let Some(v) = acc.finalize() {
                    finalized.push(v);
                } else {
                    all_present = false;
                    break;
                }
            }
            if all_present {
                valid_groups.push((gkey, finalized));
            }
        }
    }

    if !agg_order_specs.is_empty() {
        valid_groups.sort_by(|(ka, _), (kb, _)| {
            for &(gpos, dir) in &agg_order_specs {
                let ord = match dir {
                    SortDir::Asc => ka[gpos].cmp(&kb[gpos]),
                    SortDir::Desc => kb[gpos].cmp(&ka[gpos]),
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
    }

    let offset = query.offset.unwrap_or(0);
    let mut valid_groups: Vec<(Vec<Value>, Vec<Value>)> = if offset >= valid_groups.len() {
        Vec::new()
    } else {
        valid_groups.into_iter().skip(offset).collect()
    };
    if let Some(lim) = query.limit {
        valid_groups.truncate(lim);
    }
    if matches!(
        query.find_shape,
        FindReturnShape::Scalar | FindReturnShape::Tuple
    ) {
        valid_groups.truncate(1);
    }

    if valid_groups.is_empty() {
        return Ok(ProjectedColumns {
            col_names,
            cols: Vec::new(),
        });
    }

    let num_out = valid_groups.len();
    let mut col_data: Vec<Vec<Value>> = Vec::with_capacity(resolved_finds.len());
    let mut grp_cursor = 0usize;
    let mut agg_cursor = 0usize;

    for rf in &resolved_finds {
        check_deadline(deadline)?;
        match rf {
            ResolvedFind::Var { .. } => {
                let mut vals = Vec::with_capacity(num_out);
                for (gkey, _) in &valid_groups {
                    vals.push(gkey[grp_cursor].clone());
                }
                grp_cursor += 1;
                col_data.push(vals);
            }
            ResolvedFind::PullVar { pattern, .. } => {
                let mut e_ids = Vec::with_capacity(num_out);
                for (gkey, _) in &valid_groups {
                    e_ids.push(value_as_entity_id(&gkey[grp_cursor]).unwrap_or(0));
                }
                grp_cursor += 1;
                let pull_engine = PullEngine::new(view, active_schema, format, as_of, as_of_tx);
                let arr = pull_engine.execute_pull_sync(&e_ids, pattern)?;
                let vals = (0..arr.len())
                    .map(|i| Value::String(arr.value(i).to_string()))
                    .collect();
                col_data.push(vals);
            }
            ResolvedFind::PullConst {
                entity_id, pattern, ..
            } => {
                let e_ids = vec![*entity_id; num_out];
                let pull_engine = PullEngine::new(view, active_schema, format, as_of, as_of_tx);
                let arr = pull_engine.execute_pull_sync(&e_ids, pattern)?;
                let vals = (0..arr.len())
                    .map(|i| Value::String(arr.value(i).to_string()))
                    .collect();
                col_data.push(vals);
            }
            ResolvedFind::Agg { kind, .. } => {
                let mut vals = Vec::with_capacity(num_out);
                for (_, aggs) in &valid_groups {
                    vals.push(aggs[agg_cursor].clone());
                }
                agg_cursor += 1;

                // Ensure mixed Int64/Float64 across groups in `sum` coerces cleanly to Float64
                if *kind == AggKind::Sum
                    && vals.iter().any(|v| matches!(v, Value::Float64(_)))
                    && vals
                        .iter()
                        .all(|v| matches!(v, Value::Float64(_) | Value::Int64(_)))
                {
                    for v in &mut vals {
                        if let Value::Int64(i) = *v {
                            #[allow(
                                clippy::cast_precision_loss,
                                reason = "Datalog numeric promotion / floating-point aggregation"
                            )]
                            {
                                *v = Value::Float64(canonicalize_f64(i as f64));
                            }
                        }
                    }
                }
                col_data.push(vals);
            }
        }
    }

    Ok(ProjectedColumns {
        col_names,
        cols: col_data,
    })
}

/// Materializes column-major `ProjectedColumns` into a single Arrow `RecordBatch` (or empty `Vec` when 0 rows).
pub fn columns_to_record_batches(
    projected: &ProjectedColumns,
) -> Result<Vec<RecordBatch>, MesoError> {
    if projected.col_names.is_empty() || projected.cols.is_empty() || projected.cols[0].is_empty() {
        return Ok(Vec::new());
    }

    let num_cols = projected.col_names.len();
    let mut fields = Vec::with_capacity(num_cols);
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(num_cols);

    for c in 0..num_cols {
        let (field, arr) = values_to_arrow_column(&projected.col_names[c], &projected.cols[c])?;
        fields.push(field);
        arrays.push(arr);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).map_err(MesoError::Arrow)?;
    Ok(vec![batch])
}

/// Materializes row-major `ProjectedOutput` into a single Arrow `RecordBatch` (or empty `Vec` when 0 rows).
pub fn rows_to_record_batches(projected: &ProjectedOutput) -> Result<Vec<RecordBatch>, MesoError> {
    if projected.rows.is_empty() || projected.col_names.is_empty() {
        return Ok(Vec::new());
    }

    let num_rows = projected.rows.len();
    let num_cols = projected.col_names.len();
    let mut fields = Vec::with_capacity(num_cols);
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(num_cols);

    for c in 0..num_cols {
        let mut col_vals = Vec::with_capacity(num_rows);
        for row in &projected.rows {
            col_vals.push(row[c].clone());
        }
        let (field, arr) = values_to_arrow_column(&projected.col_names[c], &col_vals)?;
        fields.push(field);
        arrays.push(arr);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).map_err(MesoError::Arrow)?;
    Ok(vec![batch])
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ColKind {
    Bool,
    Int64,
    Float64,
    Utf8,
    RefU64,
    Timestamp,
    Uuid,
    Decimal,
    Bytes,
    List,
}

impl ColKind {
    #[inline]
    fn of(v: &Value) -> Self {
        match v {
            Value::Boolean(_) => ColKind::Bool,
            Value::Int64(_) => ColKind::Int64,
            Value::Float64(_) => ColKind::Float64,
            Value::String(_) | Value::Keyword(_) => ColKind::Utf8,
            Value::Ref(_) => ColKind::RefU64,
            Value::Timestamp(_) => ColKind::Timestamp,
            Value::Uuid(_) => ColKind::Uuid,
            Value::Decimal { .. } => ColKind::Decimal,
            Value::Bytes(_) => ColKind::Bytes,
            Value::List(_) => ColKind::List,
        }
    }
}

/// Converts a slice of `Value`s into an Arrow `(Field, ArrayRef)`:
/// - Homogeneous columns map to their exact native Arrow type.
/// - Heterogeneous columns coerce cleanly to `DataType::Utf8` (`StringArray`).
pub fn values_to_arrow_column(name: &str, vals: &[Value]) -> Result<(Field, ArrayRef), MesoError> {
    let Some(first) = vals.first() else {
        return Ok((
            Field::new(name, DataType::Utf8, true),
            Arc::new(StringArray::from(Vec::<String>::new())),
        ));
    };

    let first_kind = ColKind::of(first);
    let homogeneous = vals.iter().all(|v| ColKind::of(v) == first_kind);

    if !homogeneous {
        let strs: Vec<String> = vals.iter().map(value_to_plain_string).collect();
        return Ok((
            Field::new(name, DataType::Utf8, true),
            Arc::new(StringArray::from(strs)),
        ));
    }

    match first_kind {
        ColKind::Bool => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                if let Value::Boolean(b) = v {
                    out.push(*b);
                }
            }
            Ok((
                Field::new(name, DataType::Boolean, true),
                Arc::new(BooleanArray::from(out)),
            ))
        }
        ColKind::Int64 => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                if let Value::Int64(i) = v {
                    out.push(*i);
                }
            }
            Ok((
                Field::new(name, DataType::Int64, true),
                Arc::new(Int64Array::from(out)),
            ))
        }
        ColKind::Float64 => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                if let Value::Float64(f) = v {
                    out.push(canonicalize_f64(*f));
                }
            }
            Ok((
                Field::new(name, DataType::Float64, true),
                Arc::new(Float64Array::from(out)),
            ))
        }
        ColKind::Utf8 => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                match v {
                    Value::String(s) => out.push(s.as_str()),
                    Value::Keyword(k) => out.push(k.as_str()),
                    _ => {}
                }
            }
            Ok((
                Field::new(name, DataType::Utf8, true),
                Arc::new(StringArray::from(out)),
            ))
        }
        ColKind::RefU64 => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                if let Value::Ref(r) = v {
                    out.push(*r);
                }
            }
            Ok((
                Field::new(name, DataType::UInt64, true),
                Arc::new(UInt64Array::from(out)),
            ))
        }
        ColKind::Timestamp => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                if let Value::Timestamp(t) = v {
                    out.push(*t);
                }
            }
            Ok((
                Field::new(name, DataType::Timestamp(TimeUnit::Microsecond, None), true),
                Arc::new(TimestampMicrosecondArray::from(out)),
            ))
        }
        ColKind::Uuid => {
            let mut builder = FixedSizeBinaryBuilder::with_capacity(vals.len(), 16);
            for v in vals {
                if let Value::Uuid(u) = v {
                    builder.append_value(u).map_err(MesoError::Arrow)?;
                }
            }
            let arr: FixedSizeBinaryArray = builder.finish();
            Ok((
                Field::new(name, DataType::FixedSizeBinary(16), true),
                Arc::new(arr),
            ))
        }
        ColKind::Decimal => {
            let mut builder = FixedSizeBinaryBuilder::with_capacity(vals.len(), 17);
            for v in vals {
                if let Value::Decimal { mantissa, scale } = v {
                    let encoded = encode_decimal_bytes(*mantissa, *scale);
                    builder.append_value(encoded).map_err(MesoError::Arrow)?;
                }
            }
            let arr: FixedSizeBinaryArray = builder.finish();
            Ok((
                Field::new(name, DataType::FixedSizeBinary(17), true),
                Arc::new(arr),
            ))
        }
        ColKind::Bytes => {
            let mut slices = Vec::with_capacity(vals.len());
            for v in vals {
                if let Value::Bytes(b) = v {
                    slices.push(b.as_slice());
                }
            }
            Ok((
                Field::new(name, DataType::Binary, true),
                Arc::new(BinaryArray::from_vec(slices)),
            ))
        }
        ColKind::List => {
            let mut list_slices: Vec<&[Value]> = Vec::with_capacity(vals.len());
            for v in vals {
                if let Value::List(items) = v {
                    list_slices.push(items.as_slice());
                }
            }

            // 1. Check if all non-empty elements share a single homogeneous scalar/list ColKind
            let mut first_elem_kind: Option<ColKind> = None;
            let mut homogeneous_elems = true;
            for slice in &list_slices {
                for elem in *slice {
                    let k = ColKind::of(elem);
                    match first_elem_kind {
                        None => first_elem_kind = Some(k),
                        Some(prev) if prev != k => {
                            homogeneous_elems = false;
                            break;
                        }
                        Some(_) => {}
                    }
                }
                if !homogeneous_elems {
                    break;
                }
            }

            if homogeneous_elems {
                let mut offsets: Vec<i32> = Vec::with_capacity(list_slices.len() + 1);
                offsets.push(0);
                let mut flat: Vec<Value> = Vec::new();
                for slice in &list_slices {
                    flat.extend_from_slice(slice);
                    let off = i32::try_from(flat.len()).map_err(|_| {
                        MesoError::PlanError("List column exceeded Arrow i32 offset limit".into())
                    })?;
                    offsets.push(off);
                }
                let (item_field, child_arr) = values_to_arrow_column("item", &flat)?;
                let item_field_arc = Arc::new(item_field);
                let list_arr = ListArray::try_new(
                    Arc::clone(&item_field_arc),
                    OffsetBuffer::new(offsets.into()),
                    child_arr,
                    None,
                )
                .map_err(MesoError::Arrow)?;
                return Ok((
                    Field::new(name, DataType::List(item_field_arc), true),
                    Arc::new(list_arr),
                ));
            }

            // 2. Fixed-arity heterogeneous tuples -> Arrow StructArray (`_0`, `_1`, ...)
            let fixed_arity = list_slices.first().map_or(0, |s| s.len());
            if fixed_arity > 0 && list_slices.iter().all(|s| s.len() == fixed_arity) {
                let mut sub_fields: Vec<Arc<Field>> = Vec::with_capacity(fixed_arity);
                let mut sub_arrays: Vec<ArrayRef> = Vec::with_capacity(fixed_arity);
                for pos in 0..fixed_arity {
                    let mut pos_vals = Vec::with_capacity(list_slices.len());
                    for slice in &list_slices {
                        pos_vals.push(slice[pos].clone());
                    }
                    let (sf, sa) = values_to_arrow_column(&format!("_{pos}"), &pos_vals)?;
                    sub_fields.push(Arc::new(sf));
                    sub_arrays.push(sa);
                }
                let fields_struct = Fields::from(sub_fields);
                let dt = DataType::Struct(fields_struct.clone());
                let struct_arr = StructArray::try_new(fields_struct, sub_arrays, None)
                    .map_err(MesoError::Arrow)?;
                return Ok((Field::new(name, dt, true), Arc::new(struct_arr)));
            }

            // 3. Variable-arity heterogeneous lists -> List<Utf8> fallback
            let mut offsets: Vec<i32> = Vec::with_capacity(list_slices.len() + 1);
            offsets.push(0);
            let mut flat_strs: Vec<String> = Vec::new();
            for slice in &list_slices {
                for elem in *slice {
                    flat_strs.push(value_to_plain_string(elem));
                }
                let off = i32::try_from(flat_strs.len()).map_err(|_| {
                    MesoError::PlanError("List column exceeded Arrow i32 offset limit".into())
                })?;
                offsets.push(off);
            }
            let item_field = Arc::new(Field::new("item", DataType::Utf8, true));
            let child_arr: ArrayRef = Arc::new(StringArray::from(flat_strs));
            let list_arr = ListArray::try_new(
                Arc::clone(&item_field),
                OffsetBuffer::new(offsets.into()),
                child_arr,
                None,
            )
            .map_err(MesoError::Arrow)?;
            Ok((
                Field::new(name, DataType::List(item_field), true),
                Arc::new(list_arr),
            ))
        }
    }
}
