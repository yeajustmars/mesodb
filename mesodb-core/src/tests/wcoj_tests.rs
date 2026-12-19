// mesodb-core/src/wcoj_tests.rs

use super::*;
use crate::{
    bitmap::BitmapStore,
    btree::{AevtIndex, AvetIndex, EavtIndex, VaetIndex},
    config::{Config, WalSyncMode},
    datom::Datom,
    db::MesoDb,
    memtable::MemTable,
    overlay::RamOverlay,
    schema::{Cardinality, SchemaMap, SchemaTimeline, ValueType},
    transactor::Fact,
};
use ahash::AHashMap;
use parking_lot::RwLock;
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn test_intersect_sorted_u64_edge_cases_and_skewed() {
    let mut out = vec![999];

    // Empty slice list
    intersect_sorted_u64(&[], &mut out);
    assert!(out.is_empty());

    // Single slice
    let single = [1, 3, 7, 15];
    intersect_sorted_u64(&[&single], &mut out);
    assert_eq!(out, vec![1, 3, 7, 15]);

    // Any empty slice -> empty result
    intersect_sorted_u64(&[&single, &[]], &mut out);
    assert!(out.is_empty());

    // Disjoint ranges (O(1) early exit)
    let lo = [1, 2, 3, 4];
    let hi = [5, 6, 7, 8];
    assert!(intersect_sorted_u64_vec(&[&lo, &hi]).is_empty());
    assert!(intersect_sorted_u64_vec(&[&lo, &hi, &[10, 20]]).is_empty());

    // Self-loop singletons
    let s1 = [42];
    let s2 = [42];
    let s3 = [42];
    assert_eq!(intersect_sorted_u64_vec(&[&s1, &s2]), vec![42]);
    assert_eq!(intersect_sorted_u64_vec(&[&s1, &s2, &s3]), vec![42]);
    assert!(intersect_sorted_u64_vec(&[&s1, &[43]]).is_empty());

    // 2-way skewed: 5 elements vs 10,000 elements
    let small = [0, 77, 5_000, 9_999, 12_000];
    let large: Vec<u64> = (0..10_000).collect();
    assert_eq!(
        intersect_sorted_u64_vec(&[&small, &large]),
        vec![0, 77, 5_000, 9_999]
    );
    assert_eq!(
        intersect_sorted_u64_vec(&[&large, &small]),
        vec![0, 77, 5_000, 9_999]
    );

    // 4-way intersection with mixed lengths
    let a = [2, 5, 10, 20, 50, 100];
    let b: Vec<u64> = (0..200).step_by(2).collect();
    let c = [1, 2, 10, 11, 50, 99, 100, 101];
    let d = [0, 2, 3, 10, 50, 60, 100, 500];
    assert_eq!(
        intersect_sorted_u64_vec(&[&a, &b, &c, &d]),
        vec![2, 10, 50, 100]
    );

    // > 8 slices (exercises Vec fallback)
    let base = [1, 5, 9, 13, 17];
    let slices: Vec<&[u64]> = vec![
        &base,
        &[0, 1, 5, 17, 20],
        &[1, 2, 5, 9, 17],
        &[1, 5, 17],
        &[1, 3, 5, 7, 17],
        &[1, 5, 6, 17],
        &[1, 4, 5, 17],
        &[1, 5, 8, 17],
        &[1, 5, 10, 17],
        &[1, 5, 12, 17],
    ];
    assert_eq!(intersect_sorted_u64_vec(&slices), vec![1, 5, 17]);
}

fn verify_csr_and_rank_parity(csr: &CsrGraph, expected_edges: &[(u64, u64)]) {
    let mut expected_sorted = expected_edges.to_vec();
    expected_sorted.sort_unstable();
    expected_sorted.dedup();
    assert_eq!(csr.num_edges(), expected_sorted.len());

    // Forward edges reconstructed from CSR match expected
    let mut fwd_pairs = Vec::new();
    for &src in &csr.nodes {
        let nbrs = csr.neighbors(src);
        assert!(!nbrs.is_empty());
        assert!(nbrs.windows(2).all(|w| w[0] < w[1]));
        for &dst in nbrs {
            fwd_pairs.push((src, dst));
        }
    }
    assert_eq!(fwd_pairs, expected_sorted);

    // Reverse edges reconstructed from CSR match expected
    let mut rev_pairs = Vec::new();
    for &dst in &csr.rev_nodes {
        let srcs = csr.rev_neighbors(dst);
        assert!(!srcs.is_empty());
        assert!(srcs.windows(2).all(|w| w[0] < w[1]));
        for &src in srcs {
            rev_pairs.push((src, dst));
        }
    }
    rev_pairs.sort_unstable();
    assert_eq!(rev_pairs, expected_sorted);

    // RankCsr forward and reverse parity
    let rank = csr.rank_csr();
    assert_eq!(rank.fwd_offsets.len(), rank.num_vertices() + 1);
    assert_eq!(rank.rev_offsets.len(), rank.num_vertices() + 1);
    assert!(rank.all_nodes.windows(2).all(|w| w[0] < w[1]));

    let mut rank_fwd_pairs = Vec::new();
    for (u_rank, &u_id) in rank.all_nodes.iter().enumerate() {
        let u_rank_u32 = u32::try_from(u_rank).unwrap();
        assert_eq!(rank.rank_of(u_id), Some(u_rank_u32));
        let nbr_ranks = rank.fwd_neighbors(u_rank_u32);
        assert!(nbr_ranks.windows(2).all(|w| w[0] < w[1]));
        for &v_rank in nbr_ranks {
            rank_fwd_pairs.push((u_id, rank.all_nodes[v_rank as usize]));
        }
    }
    assert_eq!(rank_fwd_pairs, expected_sorted);

    let mut rank_rev_pairs = Vec::new();
    for (v_rank, &v_id) in rank.all_nodes.iter().enumerate() {
        let src_ranks = rank.rev_neighbors(u32::try_from(v_rank).unwrap());
        assert!(src_ranks.windows(2).all(|w| w[0] < w[1]));
        for &u_rank in src_ranks {
            rank_rev_pairs.push((rank.all_nodes[u_rank as usize], v_id));
        }
    }
    rank_rev_pairs.sort_unstable();
    assert_eq!(rank_rev_pairs, expected_sorted);
}

#[test]
fn test_csr_rank_csr_and_world_view_cache_one_and_many() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();

    let mut schema = SchemaMap::new();
    let a_parent = schema
        .add_attribute(":node/parent", ValueType::Ref, false)
        .id;
    let a_follows = schema
        .add_attribute_with_cardinality(":user/follows", ValueType::Ref, false, Cardinality::Many)
        .id;
    let a_sparse = schema
        .add_attribute_with_cardinality(":sparse/edge", ValueType::Ref, false, Cardinality::Many)
        .id;
    let a_empty = schema
        .add_attribute(":node/empty", ValueType::Ref, false)
        .id;

    let mut eavt = EavtIndex::open(data_dir.join("eavt.idx")).unwrap();
    let mut aevt = AevtIndex::open(data_dir.join("aevt.idx")).unwrap();
    let avet = AvetIndex::open(data_dir.join("avet.idx")).unwrap();
    let vaet = VaetIndex::open(data_dir.join("vaet.idx")).unwrap();
    let bmp = BitmapStore::open(data_dir.join("bitmaps.idx")).unwrap();

    // Disk Cardinality::One: 1->10, 2->10, 3->20, 4->30
    for (src, dst) in [(1, 10), (2, 10), (3, 20), (4, 30)] {
        eavt.put_one(src, a_parent, &Value::Ref(dst)).unwrap();
        aevt.put_one(a_parent, src, &Value::Ref(dst)).unwrap();
    }

    // Disk Cardinality::Many: 1->{30,10,20}, 2->{10,20}, 3->{40}
    for (src, dst) in [(1, 30), (1, 10), (1, 20), (2, 10), (2, 20), (3, 40)] {
        eavt.put_many(src, a_follows, &Value::Ref(dst)).unwrap();
        aevt.put_many(a_follows, src, &Value::Ref(dst)).unwrap();
    }

    // Sparse IDs exceeding DENSE_NODE_ID_CAP to verify binary-search & sparse reverse CSR paths
    let big_a = DENSE_NODE_ID_CAP + 100;
    let big_b = DENSE_NODE_ID_CAP + 500;
    let big_c = DENSE_NODE_ID_CAP + 200;
    for (src, dst) in [(big_a, big_b), (big_a, big_c), (big_c, big_b)] {
        eavt.put_many(src, a_sparse, &Value::Ref(dst)).unwrap();
        aevt.put_many(a_sparse, src, &Value::Ref(dst)).unwrap();
    }

    eavt.flush().unwrap();
    aevt.flush().unwrap();

    // Live RamOverlay deltas:
    // - Card::One: overwrite 1->10 to 1->20; retract 3->20; add 5->10
    // - Card::Many: add 1->5; re-assert 1->10; partial retract 2->10; full retract 3->40; add 4->20, 4->5, 4->4
    let mut mt = MemTable::new(16);
    mt.append(Datom::assert(1, a_parent, Value::Ref(20), 2, 200, 200));
    mt.append(Datom::retract(3, a_parent, Value::Ref(20), 2, 200, 200));
    mt.append(Datom::assert(5, a_parent, Value::Ref(10), 2, 200, 200));

    mt.append(Datom::assert(1, a_follows, Value::Ref(5), 2, 200, 200));
    mt.append(Datom::assert(1, a_follows, Value::Ref(10), 2, 200, 200));
    mt.append(Datom::retract(2, a_follows, Value::Ref(10), 2, 200, 200));
    mt.append(Datom::retract(3, a_follows, Value::Ref(40), 2, 200, 200));
    mt.append(Datom::assert(4, a_follows, Value::Ref(20), 2, 200, 200));
    mt.append(Datom::assert(4, a_follows, Value::Ref(5), 2, 200, 200));
    mt.append(Datom::assert(4, a_follows, Value::Ref(4), 2, 200, 200));
    let delta_batch = mt.finish().unwrap();

    let mut overlay = RamOverlay::new();
    overlay.apply_batch(&delta_batch, &schema, 200).unwrap();

    let view = WorldView {
        ram_batches: Arc::new(Vec::new()),
        compacted_files: Arc::new(Vec::new()),
        volatile_files: Arc::new(Vec::new()),
        compacted_meta: Arc::new(Vec::new()),
        volatile_meta: Arc::new(Vec::new()),
        data_dir,
        schema: Arc::new(schema),
        timeline: Arc::new(SchemaTimeline::new()),
        eavt_index: Arc::new(eavt.snapshot()),
        aevt_index: Arc::new(aevt.snapshot()),
        avet_index: Arc::new(avet.snapshot()),
        vaet_index: Arc::new(vaet.snapshot()),
        bitmap_index: Arc::new(bmp.snapshot()),
        ram_overlay: Arc::new(overlay),
        dirty_entities: Arc::new(AHashMap::new()),
        persisted_now_vt: Arc::default(),
        next_tx_id: 3,
        next_entity_id: crate::transactor::MIN_AUTO_ENTITY_ID,
        last_tx_time: 200,
        allow_jit_schema: false,
        csr_cache: RwLock::new(AHashMap::new()),
    };

    assert!(view.get_cached_csr(a_parent).is_none());

    // 1. Cardinality::One verification & cache hit
    let csr_one = view.get_or_build_csr(a_parent, false).unwrap();
    let csr_one_cached = view.get_or_build_csr(a_parent, false).unwrap();
    assert!(Arc::ptr_eq(&csr_one, &csr_one_cached));
    assert!(Arc::ptr_eq(
        &csr_one,
        &view.get_cached_csr(a_parent).unwrap()
    ));
    assert!(!csr_one.dense_fwd.is_empty());
    assert!(!csr_one.dense_rev.is_empty());
    assert!(csr_one.neighbors(3).is_empty());
    assert!(csr_one.neighbors(999).is_empty());
    verify_csr_and_rank_parity(&csr_one, &[(1, 20), (2, 10), (4, 30), (5, 10)]);

    // 2. Cardinality::Many verification (sorting, dedup, partial & full retractions, self-loop)
    let csr_many = view.get_or_build_csr(a_follows, true).unwrap();
    let csr_many_cached = view.get_or_build_csr(a_follows, true).unwrap();
    assert!(Arc::ptr_eq(&csr_many, &csr_many_cached));
    assert!(csr_many.neighbors(3).is_empty());
    assert!(csr_many.rev_neighbors(40).is_empty());
    verify_csr_and_rank_parity(
        &csr_many,
        &[
            (1, 5),
            (1, 10),
            (1, 20),
            (1, 30),
            (2, 20),
            (4, 4),
            (4, 5),
            (4, 20),
        ],
    );

    // 3. Sparse (> DENSE_NODE_ID_CAP) verification
    let csr_sparse = view.get_or_build_csr(a_sparse, true).unwrap();
    assert!(csr_sparse.dense_fwd.is_empty());
    assert!(csr_sparse.dense_rev.is_empty());
    verify_csr_and_rank_parity(
        &csr_sparse,
        &[(big_a, big_b), (big_a, big_c), (big_c, big_b)],
    );

    // 4. Empty attribute graph
    let csr_empty = view.get_or_build_csr(a_empty, false).unwrap();
    assert_eq!(csr_empty.offsets, vec![0]);
    assert_eq!(csr_empty.rev_offsets, vec![0]);
    assert_eq!(csr_empty.num_edges(), 0);
    assert_eq!(csr_empty.rank_csr().num_vertices(), 0);
}

#[tokio::test]
async fn test_csr_cache_invalidation_on_mvcc_commit_and_flush() {
    let dir = tempdir().unwrap();
    let mut schema = SchemaMap::new();
    let a_edge = schema
        .add_attribute_with_cardinality(":g/edge", ValueType::Ref, false, Cardinality::Many)
        .id;

    let mut cfg = Config::default();
    cfg.storage.wal_sync_mode = WalSyncMode::Background;
    cfg.storage.memtable_max_rows = 1_000_000;

    let db = MesoDb::open(dir.path().join("csr_mvcc.db"), schema, cfg).unwrap();

    db.transact(vec![Fact {
        e: 1,
        ident: ":g/edge".into(),
        v: Value::Ref(2),
        op: true,
        cas_old_v: None,
        valid_time: None,
    }])
    .await
    .unwrap();

    let csr_v1 = db.world_view().get_or_build_csr(a_edge, true).unwrap();
    assert_eq!(csr_v1.neighbors(1), &[2]);

    // Temporary Arc<WorldView> drops at the semicolon (WorldView strong_count == 1),
    // while `csr_v1` stays alive on the stack so its heap address cannot be recycled.
    let wv_ptr_before = Arc::as_ptr(&db.world_view());

    db.transact(vec![Fact {
        e: 1,
        ident: ":g/edge".into(),
        v: Value::Ref(3),
        op: true,
        cas_old_v: None,
        valid_time: None,
    }])
    .await
    .unwrap();

    // 1. Prove `publish_committed_tx` mutated WorldView in-place (did NOT Clone).
    let wv_ptr_after = Arc::as_ptr(&db.world_view());
    assert_eq!(wv_ptr_before, wv_ptr_after);

    // 2. Prove in-place `Arc::make_mut` cleared `csr_cache`.
    assert!(db.world_view().get_cached_csr(a_edge).is_none());

    // 3. Because `csr_v1` is still live, `!Arc::ptr_eq` is 100% immune to allocator ABA,
    //    and `csr_v1` retains MVCC snapshot isolation (`&[2]`) while `csr_v2` sees `&[2, 3]`.
    let csr_v2 = db.world_view().get_or_build_csr(a_edge, true).unwrap();
    assert!(!Arc::ptr_eq(&csr_v1, &csr_v2));
    assert_eq!(csr_v1.neighbors(1), &[2]);
    assert_eq!(csr_v2.neighbors(1), &[2, 3]);

    // 4. Flush also clears `csr_cache` and preserves parity on disk-only Fast Path A.
    db.flush().await.unwrap();
    assert!(db.world_view().get_cached_csr(a_edge).is_none());
    let csr_flushed = db.world_view().get_or_build_csr(a_edge, true).unwrap();
    assert!(!Arc::ptr_eq(&csr_v2, &csr_flushed));
    assert_eq!(csr_flushed.neighbors(1), &[2, 3]);

    db.shutdown().await.unwrap();
}

// =============================================================================
// Galloping Leapfrog Triejoin Engine Unit Tests (Phase 6C Chunk 2)
// =============================================================================

fn make_leapfrog_csr(edges: &[(u64, u64)]) -> std::sync::Arc<super::CsrGraph> {
    let mut sorted: Vec<(u64, u64)> = edges.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.is_empty() {
        return std::sync::Arc::new(super::CsrGraph::empty());
    }

    let mut fwd = super::FwdCsrBuilder::new(true);
    for &(src, dst) in &sorted {
        fwd.push(src, dst).unwrap();
    }
    let (nodes, offsets, targets) = fwd.finish().unwrap();

    let mut rev_pairs: Vec<(u64, u64)> = sorted.iter().map(|&(s, d)| (d, s)).collect();
    rev_pairs.sort_unstable();
    let mut rev_nodes = Vec::new();
    let mut rev_offsets = vec![0u32];
    let mut rev_sources = Vec::with_capacity(rev_pairs.len());
    let mut cur_dst: Option<u64> = None;
    for (dst, src) in rev_pairs {
        match cur_dst {
            Some(prev) if prev == dst => rev_sources.push(src),
            Some(prev) => {
                rev_nodes.push(prev);
                rev_offsets.push(u32::try_from(rev_sources.len()).unwrap());
                cur_dst = Some(dst);
                rev_sources.push(src);
            }
            None => {
                cur_dst = Some(dst);
                rev_sources.push(src);
            }
        }
    }
    if let Some(prev) = cur_dst {
        rev_nodes.push(prev);
        rev_offsets.push(u32::try_from(rev_sources.len()).unwrap());
    }

    let dense_fwd = super::build_dense_index(&nodes);
    let dense_rev = super::build_dense_index(&rev_nodes);

    std::sync::Arc::new(super::CsrGraph {
        nodes,
        offsets,
        targets,
        rev_nodes,
        rev_offsets,
        rev_sources,
        dense_fwd,
        dense_rev,
        rank_cache: std::sync::OnceLock::new(),
    })
}

fn make_leapfrog_cand<'a>(
    idx: usize,
    e: &'a str,
    a: crate::types::AttributeId,
    v: &'a str,
) -> super::CandidatePattern<'a> {
    super::CandidatePattern {
        clause_idx: idx,
        src_opt: None,
        e_var: e,
        v_var: v,
        attr_id: a,
        is_many: true,
    }
}

#[test]
fn two_core_peeling_removes_chains_stars_dangling_leaves_and_2cycles() {
    // Acyclic chain + star + 2-node parallel edges -> 0 components
    let acyclic = vec![
        make_leapfrog_cand(0, "?a", 1, "?b"),
        make_leapfrog_cand(1, "?b", 1, "?c"),
        make_leapfrog_cand(2, "?c", 1, "?d"),
        make_leapfrog_cand(3, "?x", 1, "?y"),
        make_leapfrog_cand(4, "?y", 1, "?x"),
    ];
    assert!(super::extract_2core_components_from_candidates(acyclic).is_empty());

    // Triangle + dangling leaf + self-loop on triangle vertex -> triangle + self-loop kept, leaf peeled
    let hybrid = vec![
        make_leapfrog_cand(0, "?a", 1, "?b"),
        make_leapfrog_cand(1, "?b", 1, "?c"),
        make_leapfrog_cand(2, "?c", 1, "?a"),
        make_leapfrog_cand(3, "?c", 1, "?leaf"),
        make_leapfrog_cand(4, "?a", 1, "?a"),
    ];
    let comps = super::extract_2core_components_from_candidates(hybrid);
    assert_eq!(comps.len(), 1);
    assert_eq!(comps[0].clause_indices, vec![0, 1, 2, 4]);
    assert_eq!(comps[0].vars.len(), 3);
}

#[test]
fn variable_ordering_closes_diamond_chord_first() {
    use crate::ast::FindSpec;

    let diamond = vec![
        make_leapfrog_cand(0, "?a", 1, "?b"),
        make_leapfrog_cand(1, "?b", 1, "?c"),
        make_leapfrog_cand(2, "?c", 1, "?d"),
        make_leapfrog_cand(3, "?d", 1, "?a"),
        make_leapfrog_cand(4, "?a", 1, "?c"),
    ];
    let comps = super::extract_2core_components_from_candidates(diamond);
    assert_eq!(comps.len(), 1);
    let find = vec![
        FindSpec::Variable("?a".into()),
        FindSpec::Variable("?b".into()),
        FindSpec::Variable("?c".into()),
        FindSpec::Variable("?d".into()),
    ];
    let ordered = super::order_component_vars(&comps[0], &find);
    assert_eq!(ordered, vec!["?a", "?c", "?b", "?d"]);
}

#[test]
fn leapfrog_directed_triangle_with_dead_branches_and_limit() {
    use crate::ast::FindSpec;
    use ahash::AHashMap;
    use std::{ops::ControlFlow, sync::Arc};

    let csr = make_leapfrog_csr(&[
        (1, 2),
        (2, 3),
        (3, 1),
        (1, 99), // dead-end branch
        (99, 100),
        (2, 4),
        (4, 5),
        (5, 2),
    ]);
    let patterns = vec![
        make_leapfrog_cand(0, "?a", 1, "?b"),
        make_leapfrog_cand(1, "?b", 1, "?c"),
        make_leapfrog_cand(2, "?c", 1, "?a"),
    ];
    let comps = super::extract_2core_components_from_candidates(patterns);
    let ordered = super::order_component_vars(
        &comps[0],
        &[
            FindSpec::Variable("?a".into()),
            FindSpec::Variable("?b".into()),
            FindSpec::Variable("?c".into()),
        ],
    );
    let mut attr_to_csr = AHashMap::new();
    attr_to_csr.insert(1, 0);
    let plan = super::compile_component_plan(&comps[0], ordered, &attr_to_csr);

    let mut rows = Vec::new();
    super::execute_leapfrog(&plan, &[Arc::clone(&csr)], None, |t| {
        rows.push(t.to_vec());
        ControlFlow::Continue(())
    })
    .unwrap();

    assert_eq!(
        rows,
        vec![
            vec![1, 2, 3],
            vec![2, 3, 1],
            vec![2, 4, 5],
            vec![3, 1, 2],
            vec![4, 5, 2],
            vec![5, 2, 4],
        ]
    );

    // Verify early termination via ControlFlow::Break
    let mut limited = Vec::new();
    super::execute_leapfrog(&plan, &[csr], None, |t| {
        limited.push(t.to_vec());
        if limited.len() >= 2 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .unwrap();
    assert_eq!(limited, vec![vec![1, 2, 3], vec![2, 3, 1]]);
}

#[test]
fn leapfrog_multi_attribute_parallel_cycle_and_self_loop() {
    use crate::ast::FindSpec;
    use ahash::AHashMap;
    use std::ops::ControlFlow;

    let csr_follows =
        make_leapfrog_csr(&[(1, 1), (1, 2), (2, 3), (3, 1), (10, 20), (20, 30), (30, 10)]);
    let csr_likes = make_leapfrog_csr(&[(1, 2), (10, 20)]);
    let patterns = vec![
        make_leapfrog_cand(0, "?a", 1, "?b"),
        make_leapfrog_cand(1, "?a", 2, "?b"),
        make_leapfrog_cand(2, "?b", 1, "?c"),
        make_leapfrog_cand(3, "?c", 1, "?a"),
        make_leapfrog_cand(4, "?a", 1, "?a"),
    ];
    let comps = super::extract_2core_components_from_candidates(patterns);
    assert_eq!(comps.len(), 1);
    let ordered = super::order_component_vars(
        &comps[0],
        &[
            FindSpec::Variable("?a".into()),
            FindSpec::Variable("?b".into()),
            FindSpec::Variable("?c".into()),
        ],
    );
    let mut attr_to_csr = AHashMap::new();
    attr_to_csr.insert(1, 0);
    attr_to_csr.insert(2, 1);
    let plan = super::compile_component_plan(&comps[0], ordered, &attr_to_csr);

    let mut rows = Vec::new();
    super::execute_leapfrog(&plan, &[csr_follows, csr_likes], None, |t| {
        rows.push(t.to_vec());
        ControlFlow::Continue(())
    })
    .unwrap();
    // Only (1, 2, 3) survives because node 10 lacks a self-loop on attr 1.
    assert_eq!(rows, vec![vec![1, 2, 3]]);
}

#[test]
fn leapfrog_4_clique_and_projected_dedup_and_deadline() {
    use ahash::AHashMap;
    use std::{
        ops::ControlFlow,
        sync::Arc,
        time::{Duration, Instant},
    };

    let mut edges = Vec::new();
    for u in 1u64..=4 {
        for v in 1u64..=4 {
            if u != v {
                edges.push((u, v));
            }
        }
    }
    let csr = make_leapfrog_csr(&edges);
    let k4 = vec![
        make_leapfrog_cand(0, "?a", 1, "?b"),
        make_leapfrog_cand(1, "?a", 1, "?c"),
        make_leapfrog_cand(2, "?a", 1, "?d"),
        make_leapfrog_cand(3, "?b", 1, "?c"),
        make_leapfrog_cand(4, "?b", 1, "?d"),
        make_leapfrog_cand(5, "?c", 1, "?d"),
    ];
    let comps = super::extract_2core_components_from_candidates(k4);
    assert_eq!(comps.len(), 1);
    let ordered = super::order_component_vars(&comps[0], &[]);
    let mut attr_to_csr = AHashMap::new();
    attr_to_csr.insert(1, 0);
    let plan = super::compile_component_plan(&comps[0], ordered, &attr_to_csr);

    let mut total = 0usize;
    let mut dedup1 = super::ProjectedKeyDedup::new(4, vec![0]);
    let mut unique_v0 = 0usize;
    super::execute_leapfrog(&plan, &[Arc::clone(&csr)], None, |t| {
        total += 1;
        if dedup1.insert(t) {
            unique_v0 += 1;
        }
        ControlFlow::Continue(())
    })
    .unwrap();
    // K4 has 4! = 24 permutations and 4 unique roots.
    assert_eq!(total, 24);
    assert_eq!(unique_v0, 4);

    // Expired deadline errors immediately.
    if let Some(past) = Instant::now().checked_sub(Duration::from_secs(1)) {
        let err = super::execute_leapfrog(&plan, &[csr], Some(past), |_| ControlFlow::Continue(()));
        assert!(err.is_err());
    }
}
