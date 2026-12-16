// mesodb-core/src/wcoj.rs

use std::{cmp::Ordering, sync::OnceLock};

use crate::{
    db::WorldView,
    error::MesoError,
    page::{CellValue, TAG_REF},
    types::{AttributeId, Value},
};

#[cfg(test)]
#[path = "wcoj_tests.rs"]
mod tests;

pub const DENSE_NODE_ID_CAP: u64 = 262_144;

#[inline]
fn is_dense_eligible(max_id: u64, count: usize) -> bool {
    count > 0
        && max_id <= DENSE_NODE_ID_CAP
        && (max_id as usize) <= count.saturating_mul(16).max(4096)
}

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

#[derive(Debug)]
pub struct RankCsr {
    pub all_nodes: Vec<u64>, // Strictly sorted union of `nodes` and `rev_nodes` (len = V)
    pub fwd_offsets: Vec<u32>, // len = V + 1
    pub fwd_targets: Vec<u32>, // target ranks in 0..V, sorted ascending per source rank
    pub rev_offsets: Vec<u32>, // len = V + 1
    pub rev_sources: Vec<u32>, // source ranks in 0..V, sorted ascending per target rank
}

impl RankCsr {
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
            if !id_to_rank.is_empty() {
                id_to_rank[id as usize]
            } else {
                all_nodes
                    .binary_search(&id)
                    .expect("CSR endpoint must exist in all_nodes") as u32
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

    if !has_ram {
        // Fast Path A: pure disk streaming scan without RAM overlay merge.
        view.aevt_index.for_each_attr(a, |disk_e, cell| {
            let target = decode_disk_ref(cell)?;
            builder.push(disk_e, target)?;
            Ok(true)
        })?;
    } else {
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
                    let dh = ((dk.v_hi as u128) << 64) | (dk.v_lo as u128);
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
    }

    let (nodes, offsets, targets) = builder.finish()?;
    if targets.is_empty() {
        return Ok(CsrGraph::empty());
    }

    let dense_fwd = build_dense_index(&nodes);
    let max_target = targets.iter().copied().max().unwrap_or(0);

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
