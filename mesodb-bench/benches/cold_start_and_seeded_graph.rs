// mesodb-bench/benches/cold_start_and_seeded_graph.rs

use mesodb_bench as _; // Use compiler/allocator settings from ../src/lib.rs.

use std::{hint::black_box, path::PathBuf, time::Duration};

use criterion::{Criterion, criterion_group, criterion_main};
use tempfile::TempDir;

use mesodb_core::{
    config::{Config, WalSyncMode},
    db::{MesoDb, QueryInput, QueryOptions},
    schema::{Cardinality, SchemaMap, UniqueMode, ValueType},
    transactor::{EntityRef, Fact, TxOp, TxValue},
    types::Value,
};

const NUM_BG_SYMBOLS: u64 = 12_000;
const BASE_BG_SYM_ID: u64 = 1_000_000;
const BASE_BG_CS_ID: u64 = 5_000_000;
const SPARSE_STRIDE: u64 = 31;

/// Full codebase ruleset matching Leña's `STANDARD_RULES` (plus an unused rule so
/// unreachable-stratum pruning is exercised on every query).
const CODEBASE_RULES: &str = r"
[
  [(unused_stratum ?x ?y)
   [?x :symbol/name ?y]
   [?x :symbol/external true]]

  [(calls_rule ?caller ?callee)
   [?cs :entity/type :type/call-site]
   [?cs :call/caller ?caller]
   [?cs :call/callee ?callee]]

  [(calls_transitive ?caller ?callee)
   [?cs :entity/type :type/call-site]
   [?cs :call/caller ?caller]
   [?cs :call/callee ?callee]]

  [(calls_transitive ?caller ?callee)
   [?cs :entity/type :type/call-site]
   [?cs :call/caller ?caller]
   [?cs :call/callee ?mid]
   (calls_transitive ?mid ?callee)]

  [(calls_internal ?caller ?callee)
   [?cs :entity/type :type/call-site]
   [?cs :call/caller ?caller]
   [?cs :call/callee ?callee]
   (not [?caller :symbol/external true])
   (not [?callee :symbol/external true])]

  [(calls_internal_transitive ?caller ?callee)
   (calls_internal ?caller ?callee)]

  [(calls_internal_transitive ?caller ?callee)
   (calls_internal ?caller ?mid)
   (calls_internal_transitive ?mid ?callee)]

  [(parent_rule ?p ?c)
   [?c :parent/entity ?p]]

  [(parent_transitive ?p ?c)
   [?c :parent/entity ?p]]

  [(parent_transitive ?p ?c)
   [?mid :parent/entity ?p]
   (parent_transitive ?mid ?c)]
]
";

const SKELETON_FRONTIER_QUERY: &str = "[:find ?src_fqsn ?dst_fqsn
  :in $ [?src_fqsn ...]
  :where
  [?src :symbol/fqsn ?src_fqsn]
  [?cs :entity/type :type/call-site]
  [?cs :call/caller ?src]
  [?cs :call/callee ?dst]
  [?dst :symbol/fqsn ?dst_fqsn]
  (not [?dst :symbol/external true])]";

const CALLEES_TRANSITIVE_QUERY: &str = "[:find ?callee_fqsn
  :in $ % ?source_fqsn
  :where
  [?caller :symbol/fqsn ?source_fqsn]
  (calls_internal_transitive ?caller ?callee)
  [?callee :symbol/fqsn ?callee_fqsn]]";

const CALLERS_TRANSITIVE_QUERY: &str = "[:find ?caller_fqsn
  :in $ % ?target_fqsn
  :where
  [?callee :symbol/fqsn ?target_fqsn]
  (calls_internal_transitive ?caller ?callee)
  [?caller :symbol/fqsn ?caller_fqsn]]";

const MULTI_SEED_CALLEES_QUERY: &str = "[:find ?src ?dst
  :in $ % [?src ...]
  :where
  [?caller :symbol/fqsn ?src]
  (calls_internal_transitive ?caller ?callee)
  [?callee :symbol/fqsn ?dst]]";

const PARENT_TRANSITIVE_QUERY: &str = "[:find ?child_fqsn
  :in $ % ?root_fqsn
  :where
  [?root :symbol/fqsn ?root_fqsn]
  (parent_transitive ?root ?child)
  [?child :symbol/fqsn ?child_fqsn]]";

const STAR_JOIN_QUERY: &str = r#"[:find ?cs
  :where
  [?caller :symbol/fqsn "clj:data/worth-cpl-data"]
  [?cs :call/caller ?caller]]"#;

fn codebase_schema() -> SchemaMap {
    let mut schema = SchemaMap::new();
    schema.add_attribute_full(
        ":symbol/fqsn",
        ValueType::String,
        UniqueMode::Identity,
        Cardinality::One,
        false,
        false,
    );
    schema.add_attribute(":symbol/name", ValueType::String, false);
    schema.add_attribute(":symbol/external", ValueType::Boolean, false);
    schema.add_attribute(":entity/type", ValueType::Keyword, false);
    schema.add_attribute(":call/caller", ValueType::Ref, false);
    schema.add_attribute(":call/callee", ValueType::Ref, false);
    schema.add_attribute(":parent/entity", ValueType::Ref, false);
    schema.add_attribute(":code/raw", ValueType::String, false);
    schema
}

#[inline]
fn bg_sym_id(i: u64) -> u64 {
    BASE_BG_SYM_ID + i * SPARSE_STRIDE
}

#[inline]
fn fact(e: u64, ident: &str, v: Value) -> Fact {
    Fact {
        e,
        ident: ident.to_string(),
        v,
        op: true,
        cas_old_v: None,
        valid_time: None,
    }
}

fn push_symbol(out: &mut Vec<Fact>, e: u64, fqsn: &str, name: &str, external: bool) {
    out.push(fact(
        e,
        ":entity/type",
        Value::Keyword(":type/function".into()),
    ));
    out.push(fact(e, ":symbol/fqsn", Value::String(fqsn.to_string())));
    out.push(fact(e, ":symbol/name", Value::String(name.to_string())));
    out.push(fact(
        e,
        ":code/raw",
        Value::String(format!(
            "(defn {name} [ctx] (process-symbol \"{fqsn}\" ctx))"
        )),
    ));
    if external {
        out.push(fact(e, ":symbol/external", Value::Boolean(true)));
    }
}

fn push_call(out: &mut Vec<Fact>, cs_id: u64, caller: u64, callee: u64) {
    out.push(fact(
        cs_id,
        ":entity/type",
        Value::Keyword(":type/call-site".into()),
    ));
    out.push(fact(cs_id, ":call/caller", Value::Ref(caller)));
    out.push(fact(cs_id, ":call/callee", Value::Ref(callee)));
}

fn build_target_subgraph_facts() -> Vec<Fact> {
    let mut facts = Vec::with_capacity(128);

    // 5-node DAG call subgraph + 1 external stub
    for (id, fqsn, name, ext) in [
        (10u64, "clj:data/worth-cpl-data", "worth-cpl-data", false),
        (11, "clj:data/make-cpl-payload", "make-cpl-payload", false),
        (
            12,
            "clj:data/lighthouse-api-creds",
            "lighthouse-api-creds",
            false,
        ),
        (13, "clj:data/pulsar-api-creds", "pulsar-api-creds", false),
        (14, "clj:data/worth-api-creds", "worth-api-creds", false),
        (15, "clj:ext/http-post", "http-post", true),
        // Lollipop cycle: 22 -> 21 <-> 20
        (20, "clj:cyc/a", "a", false),
        (21, "clj:cyc/b", "b", false),
        (22, "clj:cyc/c", "c", false),
        // 5-node :parent/entity chain: 100 <- 101 <- 102 <- 103 <- 104
        (100, "mod:root", "root", false),
        (101, "mod:child1", "child1", false),
        (102, "mod:child2", "child2", false),
        (103, "mod:child3", "child3", false),
        (104, "mod:child4", "child4", false),
    ] {
        push_symbol(&mut facts, id, fqsn, name, ext);
    }

    let calls = [
        (10u64, 11u64),
        (10, 13),
        (11, 12),
        (11, 13),
        (11, 14),
        (11, 15),
        (20, 21),
        (21, 20),
        (22, 21),
    ];
    for (cs_id, (caller, callee)) in (4_000_000u64..).zip(calls) {
        push_call(&mut facts, cs_id, caller, callee);
    }

    for (child, parent) in [(101u64, 100u64), (102, 101), (103, 102), (104, 103)] {
        facts.push(fact(child, ":parent/entity", Value::Ref(parent)));
    }

    facts
}

fn setup_codebase_graph_db(dir: &TempDir, rt: &tokio::runtime::Runtime) -> PathBuf {
    let db_path = dir.path().join("codebase_graph.db");

    let mut config = Config::default();
    config.storage.wal_sync_mode = WalSyncMode::Background;
    config.storage.memtable_max_rows = 250_000;

    let db = MesoDb::open(&db_path, codebase_schema(), config).unwrap();

    rt.block_on(async {
        let mut facts = Vec::with_capacity(160_000);

        for i in 0..NUM_BG_SYMBOLS {
            let sym_id = bg_sym_id(i);
            let fqsn = format!("clj:bg.ns_{}/fn_{i}", i / 50);
            let name = format!("fn_{i}");
            push_symbol(&mut facts, sym_id, &fqsn, &name, i % 10 == 0);
            if i > 0 {
                facts.push(fact(sym_id, ":parent/entity", Value::Ref(bg_sym_id(i - 1))));
            }
            let cs_a = BASE_BG_CS_ID + (i * 2) * SPARSE_STRIDE;
            let cs_b = BASE_BG_CS_ID + (i * 2 + 1) * SPARSE_STRIDE;
            push_call(
                &mut facts,
                cs_a,
                sym_id,
                bg_sym_id((i + 1) % NUM_BG_SYMBOLS),
            );
            push_call(
                &mut facts,
                cs_b,
                sym_id,
                bg_sym_id((i + 7) % NUM_BG_SYMBOLS),
            );
        }
        facts.extend(build_target_subgraph_facts());

        for chunk in facts.chunks(25_000) {
            db.transact(chunk.to_vec()).await.unwrap();
        }
        db.flush().await.unwrap();

        // Wave 2 overwrites -> triggers real `retract-*.parquet` sidecar during compaction.
        let mut updates = Vec::with_capacity(1_000);
        for i in 0..1_000u64 {
            updates.push(fact(
                bg_sym_id(i),
                ":code/raw",
                Value::String(format!("(defn fn_{i} [ctx] (process-v2-symbol {i} ctx))")),
            ));
        }
        db.transact(updates).await.unwrap();
        db.compact().await.unwrap();

        // Wave 3 small volatile flush so both compacted + sidecar + volatile Parquet exist.
        let mut volatile_wave = Vec::with_capacity(200);
        for i in 0..50u64 {
            let sym_id = BASE_BG_SYM_ID + (NUM_BG_SYMBOLS + i) * SPARSE_STRIDE;
            push_symbol(
                &mut volatile_wave,
                sym_id,
                &format!("clj:recent/hot_{i}"),
                &format!("hot_{i}"),
                false,
            );
        }
        db.transact(volatile_wave).await.unwrap();
        db.flush().await.unwrap();

        db.shutdown().await.unwrap();
    });

    db_path
}

async fn run_skeleton_bfs_3_hops(db: &MesoDb) -> usize {
    let hops: [&[&str]; 3] = [
        &["clj:data/worth-cpl-data"],
        &["clj:data/make-cpl-payload", "clj:data/pulsar-api-creds"],
        &["clj:data/lighthouse-api-creds", "clj:data/worth-api-creds"],
    ];

    let mut total_edges = 0usize;
    for frontier in hops {
        let opts = QueryOptions {
            inputs: vec![QueryInput::Collection(
                frontier
                    .iter()
                    .map(|s| Value::String((*s).to_string()))
                    .collect(),
            )],
            ..Default::default()
        };
        let batches = db
            .query_with_options(black_box(SKELETON_FRONTIER_QUERY), opts)
            .await
            .unwrap();
        for batch in &batches {
            total_edges += batch.num_rows();
        }
    }
    total_edges
}

fn bench_cold_start_and_seeded_graph(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();

    let dir = tempfile::tempdir().unwrap();
    let db_path = setup_codebase_graph_db(&dir, &rt);

    // =========================================================================
    // GROUP 1: COLD-START CLI LIFECYCLE (PHASE A + PHASE B END-TO-END)
    // =========================================================================
    {
        let mut group = c.benchmark_group("Cold-Start CLI Lifecycle (~150k Facts)");
        group.sample_size(20);
        group.measurement_time(Duration::from_secs(6));

        // 1A: Pure cold open + clean shutdown (lazy Transactor + lazy now_vt.idx + fast BitmapStore)
        group.bench_function("1A/Cold Open + Shutdown (Lazy Hydration)", |b| {
            b.to_async(&rt).iter(|| async {
                let db = MesoDb::open(&db_path, codebase_schema(), Config::embedded()).unwrap();
                black_box(db.world_view().next_tx_id);
                db.shutdown().await.unwrap();
            });
        });

        // 1B: Cold open + 3-hop `lena skeleton` batched frontier BFS + shutdown
        group.bench_function("1B/Cold Open + 5-Node Skeleton Frontier BFS", |b| {
            b.to_async(&rt).iter(|| async {
                let db = MesoDb::open(&db_path, codebase_schema(), Config::embedded()).unwrap();
                let edges = run_skeleton_bfs_3_hops(&db).await;
                black_box(edges);
                db.shutdown().await.unwrap();
            });
        });

        // 1C: Cold open + seeded reified transitive callees (`STANDARD_RULES` + unused stratum)
        let callees_opts = QueryOptions {
            rules: Some(CODEBASE_RULES.to_string()),
            inputs: vec![QueryInput::Scalar(Value::String(
                "clj:data/worth-cpl-data".into(),
            ))],
            ..Default::default()
        };
        group.bench_function("1C/Cold Open + Seeded Reified Transitive Callees", |b| {
            b.to_async(&rt).iter(|| async {
                let db = MesoDb::open(&db_path, codebase_schema(), Config::embedded()).unwrap();
                let res = db
                    .query_with_options(black_box(CALLEES_TRANSITIVE_QUERY), callees_opts.clone())
                    .await
                    .unwrap();
                black_box(res);
                db.shutdown().await.unwrap();
            });
        });

        // 1D: Cold open + first speculative `db.with()` (on-demand `now_vt.idx` load, zero WAL/Parquet replay)
        group.bench_function("1D/Cold Open + First Speculative db.with()", |b| {
            b.to_async(&rt).iter(|| async {
                let db = MesoDb::open(&db_path, codebase_schema(), Config::embedded()).unwrap();
                let spec = db
                    .with(vec![TxOp::Add {
                        e: EntityRef::Id(10),
                        ident: ":symbol/name".into(),
                        v: TxValue::Literal(Value::String("worth-cpl-data-spec".into())),
                        valid_time: None,
                    }])
                    .unwrap();
                let res = spec
                    .query(black_box("[:find ?n :where [10 :symbol/name ?n]]"))
                    .await
                    .unwrap();
                black_box(res);
                db.shutdown().await.unwrap();
            });
        });

        group.finish();
    }

    // =========================================================================
    // GROUP 2: SEEDED RECURSIVE RULES & COLD-CSR GUARDS (WARM DB, COLD CSR)
    // =========================================================================
    let warm_db = MesoDb::open(&db_path, codebase_schema(), Config::embedded()).unwrap();
    let callees_opts = QueryOptions {
        rules: Some(CODEBASE_RULES.to_string()),
        inputs: vec![QueryInput::Scalar(Value::String(
            "clj:data/worth-cpl-data".into(),
        ))],
        ..Default::default()
    };
    let callers_opts = QueryOptions {
        rules: Some(CODEBASE_RULES.to_string()),
        inputs: vec![QueryInput::Scalar(Value::String(
            "clj:data/worth-api-creds".into(),
        ))],
        ..Default::default()
    };
    let multi_seed_opts = QueryOptions {
        rules: Some(CODEBASE_RULES.to_string()),
        inputs: vec![QueryInput::Collection(vec![
            Value::String("clj:data/worth-cpl-data".into()),
            Value::String("clj:data/make-cpl-payload".into()),
            Value::String("clj:cyc/a".into()),
            Value::String("clj:cyc/c".into()),
            Value::String("clj:data/lighthouse-api-creds".into()),
            Value::String("clj:data/worth-api-creds".into()),
        ])],
        ..Default::default()
    };
    let parent_opts = QueryOptions {
        rules: Some(CODEBASE_RULES.to_string()),
        inputs: vec![QueryInput::Scalar(Value::String("mod:root".into()))],
        ..Default::default()
    };

    // Sanity-verify exact row counts AND confirm zero cold CsrGraph builds occur.
    rt.block_on(async {
        let count_rows = |batches: &[arrow::record_batch::RecordBatch]| -> usize {
            batches
                .iter()
                .map(arrow::record_batch::RecordBatch::num_rows)
                .sum()
        };

        assert_eq!(run_skeleton_bfs_3_hops(&warm_db).await, 5);
        assert_eq!(
            count_rows(
                &warm_db
                    .query_with_options(CALLEES_TRANSITIVE_QUERY, callees_opts.clone())
                    .await
                    .unwrap()
            ),
            4
        );
        assert_eq!(
            count_rows(
                &warm_db
                    .query_with_options(CALLERS_TRANSITIVE_QUERY, callers_opts.clone())
                    .await
                    .unwrap()
            ),
            2
        );
        assert_eq!(
            count_rows(
                &warm_db
                    .query_with_options(MULTI_SEED_CALLEES_QUERY, multi_seed_opts.clone())
                    .await
                    .unwrap()
            ),
            11
        );
        assert_eq!(
            count_rows(
                &warm_db
                    .query_with_options(PARENT_TRANSITIVE_QUERY, parent_opts.clone())
                    .await
                    .unwrap()
            ),
            4
        );
        assert_eq!(
            count_rows(&warm_db.query(STAR_JOIN_QUERY).await.unwrap()),
            2
        );

        let view = warm_db.world_view();
        for attr_ident in [":call/caller", ":call/callee", ":parent/entity"] {
            let attr_id = view.schema.get_id(attr_ident).unwrap();
            assert!(
                view.get_cached_csr(attr_id).is_none(),
                "Seeded traversal must not trigger cold CsrGraph build on {attr_ident}"
            );
        }
    });

    {
        let mut group = c.benchmark_group("Seeded Recursive Rules & Cold-CSR Guards (~150k Facts)");

        group.bench_function(
            "2A/Seeded Reified Callees (calls_internal_transitive + STANDARD_RULES)",
            |b| {
                b.to_async(&rt).iter(|| async {
                    let res = warm_db
                        .query_with_options(
                            black_box(CALLEES_TRANSITIVE_QUERY),
                            callees_opts.clone(),
                        )
                        .await
                        .unwrap();
                    black_box(res);
                });
            },
        );

        group.bench_function(
            "2B/Seeded Reified Callers (calls_internal_transitive Backward)",
            |b| {
                b.to_async(&rt).iter(|| async {
                    let res = warm_db
                        .query_with_options(
                            black_box(CALLERS_TRANSITIVE_QUERY),
                            callers_opts.clone(),
                        )
                        .await
                        .unwrap();
                    black_box(res);
                });
            },
        );

        group.bench_function(
            "2C/Multi-Seed Collection Callees (6 Seeds, Bitmask BFS)",
            |b| {
                b.to_async(&rt).iter(|| async {
                    let res = warm_db
                        .query_with_options(
                            black_box(MULTI_SEED_CALLEES_QUERY),
                            multi_seed_opts.clone(),
                        )
                        .await
                        .unwrap();
                    black_box(res);
                });
            },
        );

        group.bench_function(
            "2D/Seeded 1-Pattern Ref Transitive (parent_transitive, Cold B+Tree)",
            |b| {
                b.to_async(&rt).iter(|| async {
                    let res = warm_db
                        .query_with_options(black_box(PARENT_TRANSITIVE_QUERY), parent_opts.clone())
                        .await
                        .unwrap();
                    black_box(res);
                });
            },
        );

        group.bench_function("2E/1-Seed Ref Star-Join (Cold B+Tree Guard)", |b| {
            b.to_async(&rt).iter(|| async {
                let res = warm_db.query(black_box(STAR_JOIN_QUERY)).await.unwrap();
                black_box(res);
            });
        });

        group.finish();
    }

    // =========================================================================
    // GROUP 3: ZERO-CLONE RAMOVERLAY SPECULATIVE FORK (~150k WATERMARKS)
    // =========================================================================
    // Pre-load `now_vt.idx` once so Group 3 isolates `RamOverlay` shared-base fork speed.
    let _warm_spec = warm_db
        .with(vec![TxOp::Add {
            e: EntityRef::Id(10),
            ident: ":symbol/name".into(),
            v: TxValue::Literal(Value::String("prewarm".into())),
            valid_time: None,
        }])
        .unwrap();

    {
        let mut group =
            c.benchmark_group("Zero-Clone RamOverlay Speculative Fork (~150k Watermarks)");

        group.bench_function("3A/Warm db.with() Fork + Point Query", |b| {
            b.to_async(&rt).iter(|| async {
                let spec = warm_db
                    .with(vec![TxOp::Add {
                        e: EntityRef::Id(10),
                        ident: ":symbol/name".into(),
                        v: TxValue::Literal(Value::String("worth-cpl-data-forked".into())),
                        valid_time: None,
                    }])
                    .unwrap();
                let res = spec
                    .query(black_box("[:find ?n :where [10 :symbol/name ?n]]"))
                    .await
                    .unwrap();
                black_box(res);
            });
        });

        group.finish();
    }

    rt.block_on(async {
        warm_db.shutdown().await.unwrap();
    });
}

criterion_group!(benches, bench_cold_start_and_seeded_graph);
criterion_main!(benches);
