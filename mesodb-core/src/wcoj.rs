// mesodb-core/src/wcoj.rs

//! Worst-Case Optimal Join (WCOJ) engine, bidirectional CSR graphs, and Leapfrog Triejoin.
//!
//! Builds immutable bidirectional Compressed Sparse Row graphs (`CsrGraph`) and dense
//! `u32` rank-remapped graphs (`RankCsr`) from `AEVT` + `RamOverlay` for `ValueType::Ref`
//! attributes. Detects 2-core cyclic join components (`>= 3` variables, `>= 3` patterns),
//! orders variables by maximum connectivity, and evaluates them via iterative stackless
//! Leapfrog Triejoin with galloping sorted-slice intersection in two modes:
//! - Mode A (`try_execute_pure_wcoj`): direct Arrow `UInt64Array` builder with zero `Relation` allocation.
//! - Mode B (`try_extract_and_run_wcoj_step`): residual-clause component step joined into `planner`'s active `Relation`.

use std::{
    cmp::{Ordering, Reverse},
    collections::{VecDeque, hash_map::Entry},
    ops::ControlFlow,
    sync::{Arc, OnceLock},
    time::Instant,
};

use ahash::{AHashMap, AHashSet};
use arrow::{
    array::{ArrayRef, UInt64Array, UInt64Builder},
    datatypes::{DataType, Field},
};

use crate::{
    ast::{FindReturnShape, FindSpec, Query, Term, WhereClause},
    db::WorldView,
    error::MesoError,
    executor::{Relation, VarId, VarInterner, check_deadline, hash_join_with_deadline},
    page::{CellValue, TAG_REF},
    schema::{Cardinality, SchemaMap, ValueType},
    types::{AttributeId, Value},
};

#[cfg(test)]
#[path = "tests/wcoj_tests.rs"]
mod tests;

/// Maximum entity ID (`262_144`) eligible for `O(1)` dense lookup arrays before falling back to binary search.
pub const DENSE_NODE_ID_CAP: u64 = 262_144;

#[inline]
#[allow(
    clippy::cast_possible_truncation,
    reason = "max_id is guarded by <= DENSE_NODE_ID_CAP (262_144)"
)]
fn is_dense_eligible(max_id: u64, count: usize) -> bool {
    count > 0
        && max_id <= DENSE_NODE_ID_CAP
        && (max_id as usize) <= count.saturating_mul(16).max(4096)
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "is_dense_eligible bounds max_id and dense table indices by DENSE_NODE_ID_CAP (262_144)"
)]
fn build_dense_index(sorted_ids: &[u64]) -> Vec<u32> {
    let Some(&max_id) = sorted_ids.last() else {
        return Vec::new();
    };
    if !is_dense_eligible(max_id, sorted_ids.len()) {
        return Vec::new();
    }
    let mut dense = vec![0u32; (max_id as usize) + 1];
    for (idx, &id) in sorted_ids.iter().enumerate() {
        dense[id as usize] = (idx as u32) + 1;
    }
    dense
}

/// Compact `u32` rank-remapped bidirectional CSR over the strictly sorted union of source and target nodes (`all_nodes`).
#[derive(Debug)]
pub struct RankCsr {
    pub all_nodes: Vec<u64>, // Strictly sorted union of `nodes` and `rev_nodes` (len = V)
    pub fwd_offsets: Vec<u32>, // len = V + 1
    pub fwd_targets: Vec<u32>, // target ranks in 0..V, sorted ascending per source rank
    pub rev_offsets: Vec<u32>, // len = V + 1
    pub rev_sources: Vec<u32>, // source ranks in 0..V, sorted ascending per target rank
}

impl RankCsr {
    #[allow(
        clippy::cast_possible_truncation,
        reason = "dense IDs are bounded by DENSE_NODE_ID_CAP and CSR vertex/edge counts fit in u32"
    )]
    fn build(csr: &CsrGraph) -> Self {
        let mut all_nodes = Vec::with_capacity(csr.nodes.len().max(csr.rev_nodes.len()));
        let (mut i, mut j) = (0usize, 0usize);
        while i < csr.nodes.len() && j < csr.rev_nodes.len() {
            match csr.nodes[i].cmp(&csr.rev_nodes[j]) {
                Ordering::Less => {
                    all_nodes.push(csr.nodes[i]);
                    i += 1;
                }
                Ordering::Greater => {
                    all_nodes.push(csr.rev_nodes[j]);
                    j += 1;
                }
                Ordering::Equal => {
                    all_nodes.push(csr.nodes[i]);
                    i += 1;
                    j += 1;
                }
            }
        }
        all_nodes.extend_from_slice(&csr.nodes[i..]);
        all_nodes.extend_from_slice(&csr.rev_nodes[j..]);

        let v = all_nodes.len();
        if v == 0 {
            return Self {
                all_nodes,
                fwd_offsets: vec![0],
                fwd_targets: Vec::new(),
                rev_offsets: vec![0],
                rev_sources: Vec::new(),
            };
        }

        let id_to_rank: Vec<u32> = if let Some(&max_id) = all_nodes.last()
            && max_id <= DENSE_NODE_ID_CAP
        {
            let mut map = vec![u32::MAX; (max_id as usize) + 1];
            for (rank, &id) in all_nodes.iter().enumerate() {
                map[id as usize] = rank as u32;
            }
            map
        } else {
            Vec::new()
        };

        let rank_of_existing = |id: u64| -> u32 {
            if id_to_rank.is_empty() {
                all_nodes
                    .binary_search(&id)
                    .expect("CSR endpoint must exist in all_nodes") as u32
            } else {
                id_to_rank[id as usize]
            }
        };

        let mut fwd_offsets = Vec::with_capacity(v + 1);
        let mut fwd_targets = Vec::with_capacity(csr.targets.len());
        fwd_offsets.push(0u32);
        let mut ni = 0usize;
        for &node_id in &all_nodes {
            if ni < csr.nodes.len() && csr.nodes[ni] == node_id {
                let start = csr.offsets[ni] as usize;
                let end = csr.offsets[ni + 1] as usize;
                for &target in &csr.targets[start..end] {
                    fwd_targets.push(rank_of_existing(target));
                }
                ni += 1;
            }
            fwd_offsets.push(fwd_targets.len() as u32);
        }

        let mut rev_offsets = Vec::with_capacity(v + 1);
        let mut rev_sources = Vec::with_capacity(csr.rev_sources.len());
        rev_offsets.push(0u32);
        let mut ri = 0usize;
        for &node_id in &all_nodes {
            if ri < csr.rev_nodes.len() && csr.rev_nodes[ri] == node_id {
                let start = csr.rev_offsets[ri] as usize;
                let end = csr.rev_offsets[ri + 1] as usize;
                for &source in &csr.rev_sources[start..end] {
                    rev_sources.push(rank_of_existing(source));
                }
                ri += 1;
            }
            rev_offsets.push(rev_sources.len() as u32);
        }

        Self {
            all_nodes,
            fwd_offsets,
            fwd_targets,
            rev_offsets,
            rev_sources,
        }
    }

    #[inline]
    pub fn num_vertices(&self) -> usize {
        self.all_nodes.len()
    }

    #[inline]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "RankCsr vertex ranks fit in u32"
    )]
    pub fn rank_of(&self, id: u64) -> Option<u32> {
        self.all_nodes.binary_search(&id).ok().map(|r| r as u32)
    }

    #[inline]
    pub fn fwd_neighbors(&self, r: u32) -> &[u32] {
        let idx = r as usize;
        if idx >= self.all_nodes.len() {
            return &[];
        }
        &self.fwd_targets[self.fwd_offsets[idx] as usize..self.fwd_offsets[idx + 1] as usize]
    }

    #[inline]
    pub fn rev_neighbors(&self, r: u32) -> &[u32] {
        let idx = r as usize;
        if idx >= self.all_nodes.len() {
            return &[];
        }
        &self.rev_sources[self.rev_offsets[idx] as usize..self.rev_offsets[idx + 1] as usize]
    }
}

/// Immutable bidirectional CSR adjacency graph for a single `ValueType::Ref` attribute with optional `O(1)` dense lookup tables and lazy `RankCsr`.
#[derive(Debug)]
pub struct CsrGraph {
    pub nodes: Vec<u64>, // Sorted unique source entity IDs (every node has out-degree >= 1)
    pub offsets: Vec<u32>, // len = nodes.len() + 1; neighbors(nodes[i]) = targets[offsets[i]..offsets[i+1]]
    pub targets: Vec<u64>, // Sorted unique target entity IDs per source
    pub rev_nodes: Vec<u64>, // Sorted unique target entity IDs (every rev_node has in-degree >= 1)
    pub rev_offsets: Vec<u32>, // len = rev_nodes.len() + 1
    pub rev_sources: Vec<u64>, // Sorted unique source entity IDs per target
    pub(crate) dense_fwd: Vec<u32>, // Stores `node_idx + 1` indexed by `src as usize` when eligible, else empty
    pub(crate) dense_rev: Vec<u32>, // Stores `rev_idx + 1` indexed by `dst as usize` when eligible, else empty
    rank_cache: OnceLock<RankCsr>,
}

impl CsrGraph {
    pub fn empty() -> Self {
        Self {
            nodes: Vec::new(),
            offsets: vec![0],
            targets: Vec::new(),
            rev_nodes: Vec::new(),
            rev_offsets: vec![0],
            rev_sources: Vec::new(),
            dense_fwd: Vec::new(),
            dense_rev: Vec::new(),
            rank_cache: OnceLock::new(),
        }
    }

    /// Returns the sorted unique outgoing target IDs for `src` (`O(1)` when dense-eligible, `O(log V)` otherwise).
    #[inline]
    pub fn neighbors(&self, src: u64) -> &[u64] {
        if !self.dense_fwd.is_empty() {
            let Ok(idx) = usize::try_from(src) else {
                return &[];
            };
            if idx >= self.dense_fwd.len() {
                return &[];
            }
            let enc = self.dense_fwd[idx];
            if enc == 0 {
                return &[];
            }
            let i = (enc - 1) as usize;
            return &self.targets[self.offsets[i] as usize..self.offsets[i + 1] as usize];
        }
        match self.nodes.binary_search(&src) {
            Ok(i) => &self.targets[self.offsets[i] as usize..self.offsets[i + 1] as usize],
            Err(_) => &[],
        }
    }

    /// Returns the sorted unique incoming source IDs for `dst` (`O(1)` when dense-eligible, `O(log V)` otherwise).
    #[inline]
    pub fn rev_neighbors(&self, dst: u64) -> &[u64] {
        if !self.dense_rev.is_empty() {
            let Ok(idx) = usize::try_from(dst) else {
                return &[];
            };
            if idx >= self.dense_rev.len() {
                return &[];
            }
            let enc = self.dense_rev[idx];
            if enc == 0 {
                return &[];
            }
            let i = (enc - 1) as usize;
            return &self.rev_sources
                [self.rev_offsets[i] as usize..self.rev_offsets[i + 1] as usize];
        }
        match self.rev_nodes.binary_search(&dst) {
            Ok(i) => {
                &self.rev_sources[self.rev_offsets[i] as usize..self.rev_offsets[i + 1] as usize]
            }
            Err(_) => &[],
        }
    }

    #[inline]
    pub fn num_edges(&self) -> usize {
        self.targets.len()
    }

    #[inline]
    pub fn rank_csr(&self) -> &RankCsr {
        self.rank_cache.get_or_init(|| RankCsr::build(self))
    }
}

#[inline]
fn decode_disk_ref(cell: &CellValue) -> Result<u64, MesoError> {
    if cell.type_tag == TAG_REF && cell.inline_len == 8 {
        let bytes: [u8; 8] = cell.payload[0..8]
            .try_into()
            .map_err(|_| MesoError::CorruptedData("Invalid Ref cell payload length".into()))?;
        Ok(u64::from_le_bytes(bytes))
    } else {
        Err(MesoError::CorruptedData(format!(
            "Expected TAG_REF (inline_len=8) in AEVT cell for CSR, got type_tag={} inline_len={}",
            cell.type_tag, cell.inline_len
        )))
    }
}

fn finalize_source_row(
    src: u64,
    row_start: usize,
    is_many: bool,
    nodes: &mut Vec<u64>,
    offsets: &mut Vec<u32>,
    targets: &mut Vec<u64>,
) -> Result<(), MesoError> {
    let len = targets.len() - row_start;
    if len == 0 {
        return Ok(());
    }
    if is_many && len > 1 {
        targets[row_start..].sort_unstable();
        let mut write_idx = row_start + 1;
        for read_idx in (row_start + 1)..targets.len() {
            if targets[read_idx] != targets[write_idx - 1] {
                targets[write_idx] = targets[read_idx];
                write_idx += 1;
            }
        }
        targets.truncate(write_idx);
    }
    nodes.push(src);
    let end_offset = u32::try_from(targets.len())
        .map_err(|_| MesoError::PlanError("CSR edge count exceeded u32::MAX".into()))?;
    offsets.push(end_offset);
    Ok(())
}

type FwdCsrParts = (Vec<u64>, Vec<u32>, Vec<u64>);

struct FwdCsrBuilder {
    is_many: bool,
    nodes: Vec<u64>,
    offsets: Vec<u32>,
    targets: Vec<u64>,
    cur_src: Option<u64>,
    row_start: usize,
}

impl FwdCsrBuilder {
    fn new(is_many: bool) -> Self {
        Self {
            is_many,
            nodes: Vec::new(),
            offsets: vec![0u32],
            targets: Vec::new(),
            cur_src: None,
            row_start: 0,
        }
    }

    #[inline]
    fn push(&mut self, src: u64, target: u64) -> Result<(), MesoError> {
        match self.cur_src {
            Some(prev_e) if prev_e == src => {
                self.targets.push(target);
            }
            Some(prev_e) => {
                finalize_source_row(
                    prev_e,
                    self.row_start,
                    self.is_many,
                    &mut self.nodes,
                    &mut self.offsets,
                    &mut self.targets,
                )?;
                self.cur_src = Some(src);
                self.row_start = self.targets.len();
                self.targets.push(target);
            }
            None => {
                self.cur_src = Some(src);
                self.row_start = self.targets.len();
                self.targets.push(target);
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<FwdCsrParts, MesoError> {
        if let Some(prev_e) = self.cur_src {
            finalize_source_row(
                prev_e,
                self.row_start,
                self.is_many,
                &mut self.nodes,
                &mut self.offsets,
                &mut self.targets,
            )?;
        }
        Ok((self.nodes, self.offsets, self.targets))
    }
}

/// Builds a `CsrGraph` from `AEVT` (+ lockstep `RamOverlay` merge when active), using `O(V + E)` counting sort for reverse edges when dense-eligible or `O(E log E)` sort otherwise.
pub(crate) fn build_csr_from_view(
    view: &WorldView,
    a: AttributeId,
    is_many: bool,
) -> Result<CsrGraph, MesoError> {
    let has_ram = view
        .ram_overlay
        .aevt
        .range((a, 0, 0)..=(a, u64::MAX, u128::MAX))
        .next()
        .is_some();

    let mut builder = FwdCsrBuilder::new(is_many);

    if has_ram {
        // Fast Path B: unified lockstep (e, u128) merge across AevtIndex and RamOverlay.
        let mut disk_cur = view.aevt_index.attr_cursor(a)?;
        let mut disk_peek = disk_cur.next_entry()?;
        let mut ram_iter = view
            .ram_overlay
            .aevt
            .range((a, 0, 0)..=(a, u64::MAX, u128::MAX))
            .peekable();

        loop {
            match (disk_peek.as_ref(), ram_iter.peek()) {
                (Some((dk, dcell)), Some(&(&(_, re, rh), opt_v))) => {
                    let de = dk.e;
                    let dh = (u128::from(dk.v_hi) << 64) | u128::from(dk.v_lo);
                    match (de, dh).cmp(&(re, rh)) {
                        Ordering::Less => {
                            let target = decode_disk_ref(dcell)?;
                            disk_peek = disk_cur.next_entry()?;
                            builder.push(de, target)?;
                        }
                        Ordering::Equal => {
                            let ram_target = match opt_v {
                                Some(Value::Ref(r)) => Some(*r),
                                _ => None,
                            };
                            disk_peek = disk_cur.next_entry()?;
                            ram_iter.next();
                            if let Some(r) = ram_target {
                                builder.push(re, r)?;
                            }
                        }
                        Ordering::Greater => {
                            let ram_target = match opt_v {
                                Some(Value::Ref(r)) => Some(*r),
                                _ => None,
                            };
                            ram_iter.next();
                            if let Some(r) = ram_target {
                                builder.push(re, r)?;
                            }
                        }
                    }
                }
                (Some((dk, dcell)), None) => {
                    let de = dk.e;
                    let target = decode_disk_ref(dcell)?;
                    disk_peek = disk_cur.next_entry()?;
                    builder.push(de, target)?;
                }
                (None, Some(&(&(_, re, _), opt_v))) => {
                    let ram_target = match opt_v {
                        Some(Value::Ref(r)) => Some(*r),
                        _ => None,
                    };
                    ram_iter.next();
                    if let Some(r) = ram_target {
                        builder.push(re, r)?;
                    }
                }
                (None, None) => break,
            }
        }
    } else {
        // Fast Path A: pure disk streaming scan without RAM overlay merge.
        view.aevt_index.for_each_attr(a, |disk_e, cell| {
            let target = decode_disk_ref(cell)?;
            builder.push(disk_e, target)?;
            Ok(true)
        })?;
    }

    let (nodes, offsets, targets) = builder.finish()?;
    if targets.is_empty() {
        return Ok(CsrGraph::empty());
    }

    let dense_fwd = build_dense_index(&nodes);
    let max_target = targets.iter().copied().max().unwrap_or(0);

    #[allow(
        clippy::cast_possible_truncation,
        reason = "dense target IDs are bounded by DENSE_NODE_ID_CAP and CSR edge counts are validated <= u32::MAX"
    )]
    let (rev_nodes, rev_offsets, rev_sources, dense_rev) =
        if is_dense_eligible(max_target, targets.len()) {
            // Linear counting-sort fast path: ascending `nodes` guarantees sorted unique buckets.
            let table_len = (max_target as usize) + 1;
            let mut counts = vec![0u32; table_len];
            for &t in &targets {
                counts[t as usize] += 1;
            }

            let mut rev_nodes = Vec::new();
            let mut rev_offsets = vec![0u32];
            let mut dense_rev = vec![0u32; table_len];
            let mut write_heads = vec![0u32; table_len];
            let mut running = 0u32;

            for (t, &c) in counts.iter().enumerate() {
                if c > 0 {
                    rev_nodes.push(t as u64);
                    write_heads[t] = running;
                    running += c;
                    rev_offsets.push(running);
                    dense_rev[t] = rev_nodes.len() as u32;
                }
            }

            let mut rev_sources = vec![0u64; targets.len()];
            for (i, &src) in nodes.iter().enumerate() {
                let start = offsets[i] as usize;
                let end = offsets[i + 1] as usize;
                for &t in &targets[start..end] {
                    let pos = &mut write_heads[t as usize];
                    rev_sources[*pos as usize] = src;
                    *pos += 1;
                }
            }

            (rev_nodes, rev_offsets, rev_sources, dense_rev)
        } else {
            // Sparse fallback: sort (target, src) pairs once and linear-scan into reverse CSR.
            let mut pairs: Vec<(u64, u64)> = Vec::with_capacity(targets.len());
            for (i, &src) in nodes.iter().enumerate() {
                let start = offsets[i] as usize;
                let end = offsets[i + 1] as usize;
                for &t in &targets[start..end] {
                    pairs.push((t, src));
                }
            }
            pairs.sort_unstable();

            let mut rev_nodes = Vec::new();
            let mut rev_offsets = vec![0u32];
            let mut rev_sources = Vec::with_capacity(pairs.len());

            let mut cur_dst: Option<u64> = None;
            for (dst, src) in pairs {
                match cur_dst {
                    Some(prev_dst) if prev_dst == dst => {
                        rev_sources.push(src);
                    }
                    Some(prev_dst) => {
                        rev_nodes.push(prev_dst);
                        rev_offsets.push(rev_sources.len() as u32);
                        cur_dst = Some(dst);
                        rev_sources.push(src);
                    }
                    None => {
                        cur_dst = Some(dst);
                        rev_sources.push(src);
                    }
                }
            }
            if let Some(prev_dst) = cur_dst {
                rev_nodes.push(prev_dst);
                rev_offsets.push(rev_sources.len() as u32);
            }

            let dense_rev = build_dense_index(&rev_nodes);
            (rev_nodes, rev_offsets, rev_sources, dense_rev)
        };

    Ok(CsrGraph {
        nodes,
        offsets,
        targets,
        rev_nodes,
        rev_offsets,
        rev_sources,
        dense_fwd,
        dense_rev,
        rank_cache: OnceLock::new(),
    })
}

/// Exponential-search (`O(log(dist))`) lower bound returning the first index `>= start` with `slice[idx] >= target`.
#[inline]
pub fn gallop_lower_bound(slice: &[u64], start: usize, target: u64) -> usize {
    let len = slice.len();
    if start >= len || slice[start] >= target {
        return start;
    }
    let mut lo = start;
    let mut step = 1usize;
    while lo.saturating_add(step) < len && slice[lo + step] < target {
        lo += step;
        step <<= 1;
    }
    let hi = lo.saturating_add(step).min(len);
    if hi < len && slice[hi] == target {
        return hi;
    }
    let search_lo = lo + 1;
    search_lo + slice[search_lo..hi].partition_point(|&x| x < target)
}

fn intersect_k_slices(ordered: &mut [(&[u64], usize)], max_first: u64, out: &mut Vec<u64>) {
    ordered.sort_unstable_by_key(|&(s, _)| s.len());
    ordered[0].1 = gallop_lower_bound(ordered[0].0, 0, max_first);
    if ordered[0].1 >= ordered[0].0.len() {
        return;
    }
    let mut cand = ordered[0].0[ordered[0].1];

    'outer: loop {
        for (slice, pos) in &mut ordered[1..] {
            let next_pos = gallop_lower_bound(slice, *pos, cand);
            if next_pos >= slice.len() {
                return;
            }
            *pos = next_pos;
            let val = slice[next_pos];
            if val > cand {
                cand = val;
                let p0 = gallop_lower_bound(ordered[0].0, ordered[0].1 + 1, cand);
                if p0 >= ordered[0].0.len() {
                    return;
                }
                ordered[0].1 = p0;
                cand = ordered[0].0[p0];
                continue 'outer;
            }
        }
        out.push(cand);
        ordered[0].1 += 1;
        if ordered[0].1 >= ordered[0].0.len() {
            return;
        }
        cand = ordered[0].0[ordered[0].1];
        for (slice, pos) in &mut ordered[1..] {
            *pos += 1;
            if *pos >= slice.len() {
                return;
            }
        }
    }
}

/// Leapfrog galloping intersection over `k` strictly sorted `u64` slices; uses a stack buffer for `k <= 8` and short-circuits on disjoint min/max bounds.
pub fn intersect_sorted_u64(slices: &[&[u64]], out: &mut Vec<u64>) {
    out.clear();
    if slices.is_empty() {
        return;
    }
    if slices.len() == 1 {
        out.extend_from_slice(slices[0]);
        return;
    }

    let mut max_first = 0u64;
    let mut min_last = u64::MAX;
    for &s in slices {
        let Some(&first) = s.first() else {
            return;
        };
        let last = *s.last().unwrap();
        if first > max_first {
            max_first = first;
        }
        if last < min_last {
            min_last = last;
        }
    }
    if max_first > min_last {
        return;
    }

    if slices.len() == 2 {
        let (a, b) = if slices[0].len() <= slices[1].len() {
            (slices[0], slices[1])
        } else {
            (slices[1], slices[0])
        };
        let mut ia = gallop_lower_bound(a, 0, max_first);
        let mut ib = gallop_lower_bound(b, 0, max_first);
        while ia < a.len() && ib < b.len() {
            let va = a[ia];
            let vb = b[ib];
            match va.cmp(&vb) {
                Ordering::Equal => {
                    out.push(va);
                    ia += 1;
                    ib += 1;
                }
                Ordering::Less => {
                    ia = gallop_lower_bound(a, ia + 1, vb);
                }
                Ordering::Greater => {
                    ib = gallop_lower_bound(b, ib + 1, va);
                }
            }
        }
        return;
    }

    if slices.len() <= 8 {
        let mut buf: [(&[u64], usize); 8] = [(&[], 0); 8];
        for (dst, &src) in buf.iter_mut().zip(slices.iter()) {
            *dst = (src, 0);
        }
        intersect_k_slices(&mut buf[..slices.len()], max_first, out);
    } else {
        let mut buf: Vec<(&[u64], usize)> = slices.iter().map(|&s| (s, 0)).collect();
        intersect_k_slices(&mut buf, max_first, out);
    }
}

pub fn intersect_sorted_u64_vec(slices: &[&[u64]]) -> Vec<u64> {
    let mut out = Vec::new();
    intersect_sorted_u64(slices, &mut out);
    out
}

// =============================================================================
// Cyclic Ref 2-Core Detection, Variable Ordering & Iterative Leapfrog Triejoin
// =============================================================================

#[derive(Debug, Clone)]
struct CandidatePattern<'a> {
    clause_idx: usize,
    src_opt: Option<&'a str>,
    e_var: &'a str,
    v_var: &'a str,
    attr_id: AttributeId,
    is_many: bool,
}

#[derive(Debug)]
struct DatasourceGroup<'a> {
    src_opt: Option<&'a str>,
    patterns: Vec<CandidatePattern<'a>>,
}

#[derive(Debug)]
struct CyclicComponent<'a> {
    src_opt: Option<&'a str>,
    vars: Vec<(&'a str, usize)>, // (var_name, first_seen_rank)
    patterns: Vec<CandidatePattern<'a>>,
    clause_indices: Vec<usize>,
}

/// Pre-compiled Leapfrog Triejoin schedule mapping ordered variable levels to root domains, self-loops, outgoing slices, and incoming intersections.
#[derive(Debug)]
struct CompiledWcojPlan {
    ordered_vars: Vec<String>,
    /// Distinct `(csr_idx, is_src_at_v0)` root domain slices for level 0.
    root_domains: Vec<(usize, bool)>,
    /// Self-loop CSR indices per level `0..d`.
    self_loops: Vec<Vec<usize>>,
    /// Binary edges leaving level `i` toward `j > i`: `(edge_id, csr_idx, dir_i_to_j)`.
    outgoing_from: Vec<Vec<(usize, usize, bool)>>,
    /// Binary edge IDs entering level `j` from levels `< j`.
    incoming_to: Vec<Vec<usize>>,
    num_binary_edges: usize,
}

enum ProjectedKeyDedup {
    None,
    Key1(usize, AHashSet<u64>),
    Key2(usize, usize, AHashSet<(u64, u64)>),
    Key3(usize, usize, usize, AHashSet<(u64, u64, u64)>),
    KeyN(Vec<usize>, AHashSet<Box<[u64]>>, Vec<u64>),
}

impl ProjectedKeyDedup {
    fn new(d: usize, key_var_positions: Vec<usize>) -> Self {
        if key_var_positions.len() == d {
            return Self::None;
        }
        match key_var_positions.as_slice() {
            [p0] => Self::Key1(*p0, AHashSet::new()),
            [p0, p1] => Self::Key2(*p0, *p1, AHashSet::new()),
            [p0, p1, p2] => Self::Key3(*p0, *p1, *p2, AHashSet::new()),
            _ => {
                let n = key_var_positions.len();
                Self::KeyN(key_var_positions, AHashSet::new(), Vec::with_capacity(n))
            }
        }
    }

    #[inline]
    fn insert(&mut self, tuple: &[u64]) -> bool {
        match self {
            Self::None => true,
            Self::Key1(p0, set) => set.insert(tuple[*p0]),
            Self::Key2(p0, p1, set) => set.insert((tuple[*p0], tuple[*p1])),
            Self::Key3(p0, p1, p2, set) => set.insert((tuple[*p0], tuple[*p1], tuple[*p2])),
            Self::KeyN(positions, set, scratch) => {
                scratch.clear();
                for &p in positions.iter() {
                    scratch.push(tuple[p]);
                }
                if set.contains(scratch.as_slice()) {
                    false
                } else {
                    set.insert(scratch.as_slice().into())
                }
            }
        }
    }
}

fn collect_candidate_patterns<'a, 'b, F>(
    clauses: &'a [WhereClause],
    scheduled: Option<&[bool]>,
    bound_vars: &AHashSet<VarId>,
    interner: Option<&VarInterner>,
    resolve_db: &F,
) -> Result<Vec<CandidatePattern<'a>>, MesoError>
where
    F: Fn(Option<&str>) -> Result<(&'b WorldView, &'b SchemaMap), MesoError>,
{
    let is_var_bound = |name: &str| -> bool {
        if bound_vars.is_empty() {
            return false;
        }
        interner
            .and_then(|int| int.lookup(name))
            .is_some_and(|vid| bound_vars.contains(&vid))
    };

    let mut candidates = Vec::new();
    for (idx, clause) in clauses.iter().enumerate() {
        if scheduled.is_some_and(|s| s[idx]) {
            continue;
        }
        let WhereClause::DataPattern {
            src,
            e: Term::Variable(ev),
            a: Term::Keyword(akw),
            v: Term::Variable(vv),
            tx: None,
            op: None,
        } = clause
        else {
            continue;
        };

        let (_, active_schema) = resolve_db(src.as_deref())?;
        let attr_id = active_schema
            .get_id(akw)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {akw}")))?;
        let attr = active_schema
            .get_by_id(attr_id)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute id: {attr_id}")))?;
        if attr.value_type != ValueType::Ref {
            continue;
        }
        if is_var_bound(ev) || is_var_bound(vv) {
            continue;
        }

        candidates.push(CandidatePattern {
            clause_idx: idx,
            src_opt: src.as_deref(),
            e_var: ev.as_str(),
            v_var: vv.as_str(),
            attr_id,
            is_many: attr.cardinality == Cardinality::Many,
        });
    }
    Ok(candidates)
}

/// Groups unbound `Ref` patterns by datasource, iteratively peels vertices with degree `< 2`, and extracts connected 2-core cyclic components (`>= 3` vars, `>= 3` patterns).
fn extract_2core_components_from_candidates<'a>(
    candidates: Vec<CandidatePattern<'a>>,
) -> Vec<CyclicComponent<'a>> {
    if candidates.len() < 3 {
        return Vec::new();
    }

    let mut group_order: Vec<&'a str> = Vec::new();
    let mut groups: AHashMap<&'a str, DatasourceGroup<'a>> = AHashMap::new();

    for cand in candidates {
        let key = cand.src_opt.unwrap_or("$");
        match groups.entry(key) {
            Entry::Vacant(e) => {
                group_order.push(key);
                e.insert(DatasourceGroup {
                    src_opt: cand.src_opt,
                    patterns: vec![cand],
                });
            }
            Entry::Occupied(mut e) => {
                let grp = e.get_mut();
                if cand.src_opt.is_none() {
                    grp.src_opt = None;
                }
                grp.patterns.push(cand);
            }
        }
    }

    let mut components = Vec::new();
    for key in group_order {
        let Some(grp) = groups.remove(key) else {
            continue;
        };
        if grp.patterns.len() < 3 {
            continue;
        }

        let mut var_to_idx: AHashMap<&'a str, usize> = AHashMap::new();
        let mut vars: Vec<(&'a str, usize)> = Vec::new();
        for pat in &grp.patterns {
            for vname in [pat.e_var, pat.v_var] {
                if let Entry::Vacant(e) = var_to_idx.entry(vname) {
                    let id = vars.len();
                    e.insert(id);
                    vars.push((vname, id));
                }
            }
        }

        let n_vars = vars.len();
        if n_vars < 3 {
            continue;
        }

        // Build simple undirected adjacency list over distinct variable endpoints (`ev != vv`).
        let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n_vars];
        for pat in &grp.patterns {
            let ei = var_to_idx[pat.e_var];
            let vi = var_to_idx[pat.v_var];
            if ei != vi {
                adj[ei].push(vi);
                adj[vi].push(ei);
            }
        }
        for nbrs in &mut adj {
            nbrs.sort_unstable();
            nbrs.dedup();
        }

        // Iterative 2-core peeling: remove any vertex with < 2 distinct remaining neighbors.
        let mut alive = vec![true; n_vars];
        let mut deg: Vec<usize> = adj.iter().map(Vec::len).collect();
        let mut queue: VecDeque<usize> = VecDeque::new();
        for (u, &d) in deg.iter().enumerate() {
            if d < 2 {
                queue.push_back(u);
            }
        }
        while let Some(u) = queue.pop_front() {
            if !alive[u] {
                continue;
            }
            alive[u] = false;
            for &w in &adj[u] {
                if alive[w] {
                    deg[w] -= 1;
                    if deg[w] < 2 {
                        queue.push_back(w);
                    }
                }
            }
        }

        // Extract connected components of surviving 2-core vertices.
        let mut visited = vec![false; n_vars];
        let mut bfs: VecDeque<usize> = VecDeque::new();
        for start in 0..n_vars {
            if !alive[start] || visited[start] {
                continue;
            }
            visited[start] = true;
            bfs.push_back(start);
            let mut comp_var_indices = Vec::new();
            while let Some(u) = bfs.pop_front() {
                comp_var_indices.push(u);
                for &w in &adj[u] {
                    if alive[w] && !visited[w] {
                        visited[w] = true;
                        bfs.push_back(w);
                    }
                }
            }

            if comp_var_indices.len() < 3 {
                continue;
            }
            comp_var_indices.sort_unstable();

            let mut in_comp = vec![false; n_vars];
            for &idx in &comp_var_indices {
                in_comp[idx] = true;
            }

            let mut comp_patterns = Vec::new();
            let mut clause_indices = Vec::new();
            for pat in &grp.patterns {
                let ei = var_to_idx[pat.e_var];
                let vi = var_to_idx[pat.v_var];
                if in_comp[ei] && in_comp[vi] {
                    clause_indices.push(pat.clause_idx);
                    comp_patterns.push(pat.clone());
                }
            }

            if comp_patterns.len() < 3 {
                continue;
            }

            let comp_vars = comp_var_indices.into_iter().map(|i| vars[i]).collect();
            components.push(CyclicComponent {
                src_opt: grp.src_opt,
                vars: comp_vars,
                patterns: comp_patterns,
                clause_indices,
            });
        }
    }

    components
}

fn find_rank_of(query_find: &[FindSpec], var_name: &str) -> usize {
    query_find
        .iter()
        .position(|fs| match fs {
            FindSpec::Variable(name)
            | FindSpec::Pull(name, _)
            | FindSpec::Aggregate { arg: name, .. } => name == var_name,
            #[allow(
                unreachable_patterns,
                reason = "defensive catch-all for future FindSpec variants"
            )]
            _ => false,
        })
        .unwrap_or(usize::MAX)
}

/// Orders cyclic component variables greedily by edges to already-placed variables, breaking ties by incident degree, `:find` rank, and first-seen order.
fn order_component_vars(comp: &CyclicComponent<'_>, query_find: &[FindSpec]) -> Vec<String> {
    let d = comp.vars.len();
    let var_to_local: AHashMap<&str, usize> = comp
        .vars
        .iter()
        .enumerate()
        .map(|(i, &(name, _))| (name, i))
        .collect();

    let mut incident_degree = vec![0usize; d];
    let mut bin_neighbors: Vec<Vec<usize>> = vec![Vec::new(); d];
    for pat in &comp.patterns {
        let ei = var_to_local[pat.e_var];
        let vi = var_to_local[pat.v_var];
        if ei == vi {
            incident_degree[ei] += 1;
        } else {
            incident_degree[ei] += 1;
            incident_degree[vi] += 1;
            bin_neighbors[ei].push(vi);
            bin_neighbors[vi].push(ei);
        }
    }

    let find_ranks: Vec<usize> = comp
        .vars
        .iter()
        .map(|&(name, _)| find_rank_of(query_find, name))
        .collect();
    let first_seen: Vec<usize> = comp.vars.iter().map(|&(_, seen)| seen).collect();

    let mut placed = vec![false; d];
    let mut edges_to_placed = vec![0usize; d];
    let mut ordered = Vec::with_capacity(d);

    let root = (0..d)
        .max_by_key(|&i| {
            (
                incident_degree[i],
                Reverse(find_ranks[i]),
                Reverse(first_seen[i]),
            )
        })
        .expect("non-empty cyclic component");

    placed[root] = true;
    for &nbr in &bin_neighbors[root] {
        edges_to_placed[nbr] += 1;
    }
    ordered.push(comp.vars[root].0.to_string());

    for _ in 1..d {
        let next = (0..d)
            .filter(|&i| !placed[i])
            .max_by_key(|&i| {
                (
                    edges_to_placed[i],
                    incident_degree[i],
                    Reverse(find_ranks[i]),
                    Reverse(first_seen[i]),
                )
            })
            .expect("remaining unplaced component variable");
        placed[next] = true;
        for &nbr in &bin_neighbors[next] {
            edges_to_placed[nbr] += 1;
        }
        ordered.push(comp.vars[next].0.to_string());
    }

    ordered
}

type LoadedComponentCsrs = (Vec<Arc<CsrGraph>>, AHashMap<AttributeId, usize>);

fn load_component_csrs(
    view: &WorldView,
    comp: &CyclicComponent<'_>,
) -> Result<LoadedComponentCsrs, MesoError> {
    let mut csrs = Vec::new();
    let mut attr_to_csr = AHashMap::new();
    for pat in &comp.patterns {
        if let Entry::Vacant(entry) = attr_to_csr.entry(pat.attr_id) {
            let csr = view.get_or_build_csr(pat.attr_id, pat.is_many)?;
            let idx = csrs.len();
            csrs.push(csr);
            entry.insert(idx);
        }
    }
    Ok((csrs, attr_to_csr))
}

fn compile_component_plan(
    comp: &CyclicComponent<'_>,
    ordered_vars: Vec<String>,
    attr_to_csr: &AHashMap<AttributeId, usize>,
) -> CompiledWcojPlan {
    let d = ordered_vars.len();
    let pos_of: AHashMap<&str, usize> = ordered_vars
        .iter()
        .enumerate()
        .map(|(i, s)| (s.as_str(), i))
        .collect();

    let mut self_loops: Vec<Vec<usize>> = vec![Vec::new(); d];
    let mut outgoing_from: Vec<Vec<(usize, usize, bool)>> = vec![Vec::new(); d];
    let mut incoming_to: Vec<Vec<usize>> = vec![Vec::new(); d];
    let mut seen_binary: AHashSet<(usize, usize, usize, bool)> = AHashSet::new();
    let mut root_domains: Vec<(usize, bool)> = Vec::new();
    let mut num_binary_edges = 0usize;

    for pat in &comp.patterns {
        let csr_idx = attr_to_csr[&pat.attr_id];
        let ei = pos_of[pat.e_var];
        let vi = pos_of[pat.v_var];

        if ei == vi {
            if !self_loops[ei].contains(&csr_idx) {
                self_loops[ei].push(csr_idx);
            }
            if ei == 0 {
                if !root_domains.contains(&(csr_idx, true)) {
                    root_domains.push((csr_idx, true));
                }
                if !root_domains.contains(&(csr_idx, false)) {
                    root_domains.push((csr_idx, false));
                }
            }
        } else {
            let (i, j, dir_i_to_j) = if ei < vi {
                (ei, vi, true)
            } else {
                (vi, ei, false)
            };
            if seen_binary.insert((i, j, csr_idx, dir_i_to_j)) {
                let edge_id = num_binary_edges;
                num_binary_edges += 1;
                outgoing_from[i].push((edge_id, csr_idx, dir_i_to_j));
                incoming_to[j].push(edge_id);
            }
            if i == 0 && !root_domains.contains(&(csr_idx, dir_i_to_j)) {
                root_domains.push((csr_idx, dir_i_to_j));
            }
        }
    }

    CompiledWcojPlan {
        ordered_vars,
        root_domains,
        self_loops,
        outgoing_from,
        incoming_to,
        num_binary_edges,
    }
}

/// Iterative stackless Leapfrog Triejoin over `plan`; eagerly prunes empty outgoing branches and checks `deadline` every 4,096 iterations.
fn execute_leapfrog<F>(
    plan: &CompiledWcojPlan,
    csrs: &[Arc<CsrGraph>],
    deadline: Option<Instant>,
    mut on_tuple: F,
) -> Result<(), MesoError>
where
    F: FnMut(&[u64]) -> ControlFlow<()>,
{
    check_deadline(deadline)?;

    let d = plan.ordered_vars.len();
    if d == 0 || plan.root_domains.is_empty() || csrs.iter().any(|c| c.num_edges() == 0) {
        return Ok(());
    }

    let mut level_bufs: Vec<Vec<u64>> = vec![Vec::new(); d];
    {
        let mut root_slices: Vec<&[u64]> = Vec::with_capacity(plan.root_domains.len());
        for &(csr_idx, is_src) in &plan.root_domains {
            let s = if is_src {
                csrs[csr_idx].nodes.as_slice()
            } else {
                csrs[csr_idx].rev_nodes.as_slice()
            };
            if s.is_empty() {
                return Ok(());
            }
            root_slices.push(s);
        }
        intersect_sorted_u64(&root_slices, &mut level_bufs[0]);
        if level_bufs[0].is_empty() {
            return Ok(());
        }
    }

    let mut active_slices: Vec<&[u64]> = vec![&[]; plan.num_binary_edges];
    let mut pos: Vec<usize> = vec![0; d];
    let mut tuple: Vec<u64> = vec![0; d];
    let mut k: usize = 0;
    let mut iter_steps: usize = 0;

    loop {
        let cand_opt = {
            let slice: &[u64] = if k == 0 || plan.incoming_to[k].len() >= 2 {
                &level_bufs[k]
            } else {
                active_slices[plan.incoming_to[k][0]]
            };
            let idx = pos[k];
            if idx < slice.len() {
                Some(slice[idx])
            } else {
                None
            }
        };

        let Some(u) = cand_opt else {
            if k == 0 {
                break;
            }
            k -= 1;
            continue;
        };
        pos[k] += 1;

        iter_steps = iter_steps.wrapping_add(1);
        if (iter_steps & 0xFFF) == 0 {
            check_deadline(deadline)?;
        }

        // Verify any self-loops on level k.
        let mut self_ok = true;
        for &csr_idx in &plan.self_loops[k] {
            let nbrs = csrs[csr_idx].neighbors(u);
            if nbrs.is_empty() || nbrs.binary_search(&u).is_err() {
                self_ok = false;
                break;
            }
        }
        if !self_ok {
            continue;
        }

        // Eagerly populate outgoing_from[k] and prune dead branches immediately.
        let mut branch_ok = true;
        for &(edge_id, csr_idx, dir_i_to_j) in &plan.outgoing_from[k] {
            let s = if dir_i_to_j {
                csrs[csr_idx].neighbors(u)
            } else {
                csrs[csr_idx].rev_neighbors(u)
            };
            if s.is_empty() {
                branch_ok = false;
                break;
            }
            active_slices[edge_id] = s;
        }
        if !branch_ok {
            continue;
        }

        tuple[k] = u;

        if k + 1 == d {
            if on_tuple(&tuple).is_break() {
                break;
            }
        } else {
            let next = k + 1;
            let inc = &plan.incoming_to[next];
            if inc.len() >= 2 {
                if inc.len() <= 8 {
                    let mut scratch: [&[u64]; 8] = [&[]; 8];
                    for (dst, &edge_id) in scratch.iter_mut().zip(inc.iter()) {
                        *dst = active_slices[edge_id];
                    }
                    intersect_sorted_u64(&scratch[..inc.len()], &mut level_bufs[next]);
                } else {
                    let mut scratch: Vec<&[u64]> = Vec::with_capacity(inc.len());
                    for &edge_id in inc {
                        scratch.push(active_slices[edge_id]);
                    }
                    intersect_sorted_u64(&scratch, &mut level_bufs[next]);
                }
                if level_bufs[next].is_empty() {
                    continue;
                }
            } else if active_slices[inc[0]].is_empty() {
                continue;
            }
            pos[next] = 0;
            k = next;
        }
    }

    Ok(())
}

fn is_pure_wcoj_shape(query: &Query) -> bool {
    if query.where_clauses.len() < 3 || query.find.is_empty() || !query.order_by.is_empty() {
        return false;
    }
    if !query
        .find
        .iter()
        .all(|fs| matches!(fs, FindSpec::Variable(_)))
    {
        return false;
    }
    query.where_clauses.iter().all(|c| {
        matches!(
            c,
            WhereClause::DataPattern {
                src: None,
                e: Term::Variable(_),
                a: Term::Keyword(_),
                v: Term::Variable(_),
                tx: None,
                op: None,
            }
        )
    })
}

/// Checks whether a Now-mode query is eligible for the pure WCOJ fast path (used by `explain()`).
pub(crate) fn is_pure_wcoj_query(query: &Query, active_schema: &SchemaMap) -> bool {
    if !is_pure_wcoj_shape(query) {
        return false;
    }
    let mut candidates = Vec::with_capacity(query.where_clauses.len());
    for (idx, clause) in query.where_clauses.iter().enumerate() {
        let WhereClause::DataPattern {
            e: Term::Variable(ev),
            a: Term::Keyword(akw),
            v: Term::Variable(vv),
            ..
        } = clause
        else {
            return false;
        };
        let Some(attr_id) = active_schema.get_id(akw) else {
            return false;
        };
        let Some(attr) = active_schema.get_by_id(attr_id) else {
            return false;
        };
        if attr.value_type != ValueType::Ref {
            return false;
        }
        candidates.push(CandidatePattern {
            clause_idx: idx,
            src_opt: None,
            e_var: ev.as_str(),
            v_var: vv.as_str(),
            attr_id,
            is_many: attr.cardinality == Cardinality::Many,
        });
    }
    let components = extract_2core_components_from_candidates(candidates);
    components.len() == 1 && components[0].clause_indices.len() == query.where_clauses.len()
}

pub(crate) type PureWcojColumns = (Vec<ArrayRef>, Vec<Field>);

/// Mode A — Pure WCOJ Direct Arrow Builder.
pub(crate) fn try_execute_pure_wcoj(
    view: &WorldView,
    query: &Query,
    active_schema: &SchemaMap,
    deadline: Option<Instant>,
) -> Result<Option<PureWcojColumns>, MesoError> {
    if !is_pure_wcoj_shape(query) {
        return Ok(None);
    }

    let empty_bound = AHashSet::new();
    let resolve_db = |_: Option<&str>| Ok((view, active_schema));
    let candidates =
        collect_candidate_patterns(&query.where_clauses, None, &empty_bound, None, &resolve_db)?;
    let components = extract_2core_components_from_candidates(candidates);
    if components.len() != 1 || components[0].clause_indices.len() != query.where_clauses.len() {
        return Ok(None);
    }
    let comp = &components[0];

    // Upfront validation before any empty/limit short-circuit.
    if matches!(
        query.find_shape,
        FindReturnShape::Scalar | FindReturnShape::Collection
    ) && query.find.len() != 1
    {
        return Err(MesoError::InvalidQuery(format!(
            "{:?} :find shape requires exactly 1 projection element, got {}",
            query.find_shape,
            query.find.len()
        )));
    }
    if let Some(ref rk) = query.return_keys {
        if query.find_shape != FindReturnShape::Relation {
            return Err(MesoError::InvalidQuery(
                ":keys/:strs/:syms can only be used with relation :find shape".into(),
            ));
        }
        if rk.names().len() != query.find.len() {
            return Err(MesoError::InvalidQuery(format!(
                "Return keys count ({}) does not match :find count ({})",
                rk.names().len(),
                query.find.len()
            )));
        }
    }

    let ordered_vars = order_component_vars(comp, &query.find);
    let d = ordered_vars.len();
    let var_to_pos: AHashMap<&str, usize> = ordered_vars
        .iter()
        .enumerate()
        .map(|(i, v)| (v.as_str(), i))
        .collect();

    let mut find_positions = Vec::with_capacity(query.find.len());
    let mut default_fields = Vec::with_capacity(query.find.len());
    for fs in &query.find {
        let FindSpec::Variable(v) = fs else {
            unreachable!();
        };
        let Some(&pos) = var_to_pos.get(v.as_str()) else {
            return Err(MesoError::PlanError(format!(
                "Unbound variable in find: {v}"
            )));
        };
        find_positions.push(pos);
        default_fields.push(Field::new(v.replace('?', ""), DataType::UInt64, true));
    }

    let mut with_positions = Vec::with_capacity(query.with_vars.len());
    for wv in &query.with_vars {
        let Some(&pos) = var_to_pos.get(wv.as_str()) else {
            return Err(MesoError::PlanError(format!(
                "Unbound variable in :with: {wv}"
            )));
        };
        with_positions.push(pos);
    }

    let offset = query.offset.unwrap_or(0);
    let eff_limit = match (query.limit, query.find_shape) {
        (Some(l), FindReturnShape::Scalar | FindReturnShape::Tuple) => l.min(1),
        (Some(l), _) => l,
        (None, FindReturnShape::Scalar | FindReturnShape::Tuple) => 1,
        (None, _) => usize::MAX,
    };

    if eff_limit == 0 {
        let empty_cols: Vec<ArrayRef> = (0..find_positions.len())
            .map(|_| Arc::new(UInt64Array::from(Vec::<u64>::new())) as ArrayRef)
            .collect();
        return Ok(Some((empty_cols, default_fields)));
    }

    let mut key_var_positions: Vec<usize> = Vec::with_capacity(d);
    for &p in find_positions.iter().chain(with_positions.iter()) {
        if !key_var_positions.contains(&p) {
            key_var_positions.push(p);
        }
    }
    let mut dedup = ProjectedKeyDedup::new(d, key_var_positions);

    let (csrs, attr_to_csr) = load_component_csrs(view, comp)?;
    let plan = compile_component_plan(comp, ordered_vars, &attr_to_csr);

    let init_cap = eff_limit.min(4_096);
    let mut builders: Vec<UInt64Builder> = (0..find_positions.len())
        .map(|_| UInt64Builder::with_capacity(init_cap))
        .collect();

    let mut matched_seen = 0usize;
    let mut emitted = 0usize;

    execute_leapfrog(&plan, &csrs, deadline, |tuple| {
        if !dedup.insert(tuple) {
            return ControlFlow::Continue(());
        }
        if matched_seen < offset {
            matched_seen += 1;
            return ControlFlow::Continue(());
        }
        for (builder, &pos) in builders.iter_mut().zip(find_positions.iter()) {
            builder.append_value(tuple[pos]);
        }
        matched_seen += 1;
        emitted += 1;
        if emitted >= eff_limit {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })?;

    let columns: Vec<ArrayRef> = builders
        .into_iter()
        .map(|mut b| Arc::new(b.finish()) as ArrayRef)
        .collect();
    Ok(Some((columns, default_fields)))
}

/// Mode B — Residual-Clause WCOJ Component Step.
#[allow(
    clippy::too_many_arguments,
    reason = "WCOJ step requires find specs, clauses, schedule state, relation, interner, resolver, and deadline"
)]
pub(crate) fn try_extract_and_run_wcoj_step<'a, F>(
    query_find: &[FindSpec],
    clauses: &[WhereClause],
    scheduled: &mut [bool],
    remaining_count: &mut usize,
    current_rel: &Relation,
    interner: &mut VarInterner,
    resolve_db: F,
    deadline: Option<Instant>,
) -> Result<Option<Relation>, MesoError>
where
    F: Fn(Option<&str>) -> Result<(&'a WorldView, &'a SchemaMap), MesoError>,
{
    let bound_vars: AHashSet<VarId> = current_rel.vars.iter().copied().collect();
    let candidates = collect_candidate_patterns(
        clauses,
        Some(scheduled),
        &bound_vars,
        Some(interner),
        &resolve_db,
    )?;
    let components = extract_2core_components_from_candidates(candidates);
    let Some(comp) = components.first() else {
        return Ok(None);
    };

    for &idx in &comp.clause_indices {
        debug_assert!(!scheduled[idx]);
        scheduled[idx] = true;
        *remaining_count -= 1;
    }

    let ordered_vars = order_component_vars(comp, query_find);
    let mut comp_var_ids = Vec::with_capacity(ordered_vars.len());
    for vname in &ordered_vars {
        comp_var_ids.push(interner.get_or_intern(vname)?);
    }

    if current_rel.is_empty() {
        let mut out_vars = current_rel.vars.clone();
        for vid in comp_var_ids {
            if !out_vars.contains(&vid) {
                out_vars.push(vid);
            }
        }
        return Ok(Some(Relation::empty(out_vars)));
    }

    let (view, _) = resolve_db(comp.src_opt)?;
    let (csrs, attr_to_csr) = load_component_csrs(view, comp)?;
    let plan = compile_component_plan(comp, ordered_vars, &attr_to_csr);

    let mut wcoj_rel = Relation::with_capacity(comp_var_ids, 64);
    execute_leapfrog(&plan, &csrs, deadline, |tuple| {
        for &u in tuple {
            wcoj_rel.data.push(Value::Ref(u));
        }
        wcoj_rel.rows += 1;
        ControlFlow::Continue(())
    })?;

    if current_rel.vars.is_empty() && current_rel.rows == 1 {
        Ok(Some(wcoj_rel))
    } else {
        Ok(Some(hash_join_with_deadline(
            current_rel,
            &wcoj_rel,
            deadline,
        )?))
    }
}
