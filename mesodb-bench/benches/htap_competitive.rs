// mesodb-bench/benches/htap_competitive.rs

use mesodb_bench as _; // Use compiler/allocator settings from ../src/lib.rs.

use criterion::{Criterion, criterion_group, criterion_main};
use std::hint::black_box;
use tempfile::TempDir;

use mesodb_core::config::{Config, WalSyncMode};
use mesodb_core::db::{AttributeDefinition, MesoDb, QueryOptions};
use mesodb_core::schema::{Cardinality, SchemaMap, ValueType};
use mesodb_core::transactor::Fact;
use mesodb_core::types::Value;

// =====================================================================
// GROUP 1: GRAPH TRAVERSALS (EAVT + VAET + SEMI-NAIVE)
// =====================================================================

fn setup_graph_db(dir: &TempDir, rt: &tokio::runtime::Runtime) -> MesoDb {
    let mut config = Config::default();
    config.storage.wal_sync_mode = WalSyncMode::Background;
    config.storage.memtable_max_rows = 100_000;

    let db = MesoDb::open(dir.path().join("graph.db"), SchemaMap::new(), config).unwrap();

    rt.block_on(async {
        db.transact_schema(vec![
            AttributeDefinition {
                ident: ":person/name".into(),
                value_type: ValueType::String,
                is_unique: false,
                cardinality: Cardinality::One,
            },
            AttributeDefinition {
                ident: ":person/follows".into(),
                value_type: ValueType::Ref,
                is_unique: false,
                cardinality: Cardinality::Many,
            },
        ])
        .await
        .unwrap();

        let num_nodes: u64 = 2_000;
        let mut facts = Vec::with_capacity(usize::try_from(num_nodes).unwrap() * 6);

        for i in 1..=num_nodes {
            facts.push(Fact {
                e: i,
                ident: ":person/name".into(),
                v: Value::String(format!("Person_{i}")),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });

            // 5 deterministic outgoing edges per node (average out-degree 5),
            // including a 100-node cyclic subgraph on nodes 1..=100 and triangles.
            let targets = if i <= 100 {
                [
                    (i % 100) + 1,
                    ((i + 1) % 100) + 1,
                    ((i + 2) % 100) + 1,
                    ((i + 41) % num_nodes) + 1,
                    ((i + 99) % num_nodes) + 1,
                ]
            } else {
                [
                    (i % num_nodes) + 1,
                    ((i + 6) % num_nodes) + 1,
                    ((i + 12) % num_nodes) + 1,
                    ((i + 36) % num_nodes) + 1,
                    ((i + 99) % num_nodes) + 1,
                ]
            };

            for target in targets {
                facts.push(Fact {
                    e: i,
                    ident: ":person/follows".into(),
                    v: Value::Ref(target),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                });
            }
        }

        for chunk in facts.chunks(10_000) {
            db.transact(chunk.to_vec()).await.unwrap();
        }
        db.flush().await.unwrap();
    });

    db
}

fn bench_graph_traversals(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();

    let dir = tempfile::tempdir().unwrap();
    let db = setup_graph_db(&dir, &rt);

    let mut group = c.benchmark_group("Graph Traversals (EAVT + VAET + Semi-Naive)");

    // 1A: 2-Hop Reverse-Ref Traversal (exercises VAET)
    group.bench_function("1A/2-Hop Reverse-Ref Traversal", |b| {
        let query = r"[:find ?follower_name
                        :where [?mid :person/follows 42]
                               [?f :person/follows ?mid]
                               [?f :person/name ?follower_name]]";
        b.to_async(&rt).iter(|| async {
            let res = db.query(black_box(query)).await.unwrap();
            black_box(res);
        });
    });

    // 1B: Triangle Graph Query
    group.bench_function("1B/Triangle Graph Query", |b| {
        let query = r"[:find ?a ?b ?c
                        :where [?a :person/follows ?b]
                               [?b :person/follows ?c]
                               [?c :person/follows ?a]]";
        b.to_async(&rt).iter(|| async {
            let res = db.query(black_box(query)).await.unwrap();
            black_box(res);
        });
    });

    // 1C: Cyclic Recursive Reachability (100-node cyclic subgraph)
    group.bench_function("1C/Cyclic Recursive Reachability", |b| {
        let rules = r"
        [
            [(reachable ?x ?y)
             [?x :person/follows ?y]
             [(<= ?y 100)]]
            [(reachable ?x ?z)
             [?x :person/follows ?y]
             [(<= ?y 100)]
             (reachable ?y ?z)]
        ]
        ";
        let query = r"[:find ?target :where (reachable 1 ?target)]";
        let opts = QueryOptions {
            rules: Some(rules.into()),
            ..Default::default()
        };
        b.to_async(&rt).iter(|| async {
            let res = db
                .query_with_options(black_box(query), opts.clone())
                .await
                .unwrap();
            black_box(res);
        });
    });

    group.finish();
}

// =====================================================================
// GROUP 2: 2D BITEMPORAL QUERIES (VALID TIME x TX TIME)
// =====================================================================

fn setup_bitemporal_db(dir: &TempDir, rt: &tokio::runtime::Runtime) -> MesoDb {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":metric/val", ValueType::Int64, false);

    let mut config = Config::default();
    config.storage.wal_sync_mode = WalSyncMode::Background;
    config.storage.memtable_max_rows = 100_000;

    let db = MesoDb::open(dir.path().join("bitemporal.db"), schema, config).unwrap();

    rt.block_on(async {
        let versions = [(1000i64, 100i64, 10i64), (2000, 500, 20), (3000, 900, 30)];

        for (tx_time, valid_time, base_val) in versions {
            let mut facts = Vec::with_capacity(5_000);
            for e in 1..=5_000u64 {
                facts.push(Fact {
                    e,
                    ident: ":metric/val".into(),
                    v: Value::Int64(base_val + (e % 100).cast_signed()),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(valid_time),
                });
            }
            db.transact_at(facts, tx_time).await.unwrap();
        }

        // Flush & compact Generation 1
        db.flush().await.unwrap();
        db.compact().await.unwrap();

        // 4th live RAM mutation (unflushed)
        let mut live_facts = Vec::with_capacity(5_000);
        for e in 1..=5_000u64 {
            live_facts.push(Fact {
                e,
                ident: ":metric/val".into(),
                v: Value::Int64(40 + (e % 100).cast_signed()),
                op: true,
                cas_old_v: None,
                valid_time: Some(1200),
            });
        }
        db.transact_at(live_facts, 4000).await.unwrap();
    });

    db
}

fn bench_bitemporal_queries(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();

    let dir = tempfile::tempdir().unwrap();
    let db = setup_bitemporal_db(&dir, &rt);

    let mut group = c.benchmark_group("2D Bitemporal Queries (Valid Time x Tx Time)");

    let opts = QueryOptions {
        as_of: Some(600),
        as_of_tx: Some(2),
        ..Default::default()
    };

    // 2A: 2D Point-in-Time Lookup
    group.bench_function("2A/2D Point-in-Time Lookup", |b| {
        let query = r"[:find ?val :where [2500 :metric/val ?val]]";
        b.to_async(&rt).iter(|| async {
            let res = db
                .query_with_options(black_box(query), opts.clone())
                .await
                .unwrap();
            black_box(res);
        });
    });

    // 2B: 2D Historical Analytical Sum
    group.bench_function("2B/2D Historical Analytical Sum", |b| {
        let query = r"[:find (sum ?val) :where [?e :metric/val ?val]]";
        b.to_async(&rt).iter(|| async {
            let res = db
                .query_with_options(black_box(query), opts.clone())
                .await
                .unwrap();
            black_box(res);
        });
    });

    group.finish();
}

// =====================================================================
// GROUP 3: COLD STARTUP & WARM MMAP LATENCY
// =====================================================================

fn cold_startup_schema() -> SchemaMap {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/name", ValueType::String, false);
    schema.add_attribute(":user/age", ValueType::Int64, false);
    schema.add_attribute(":user/tier", ValueType::String, false);
    schema
}

fn setup_cold_db(dir: &TempDir, rt: &tokio::runtime::Runtime) -> std::path::PathBuf {
    let db_path = dir.path().join("cold_20k.db");

    let mut config = Config::default();
    config.storage.wal_sync_mode = WalSyncMode::Background;
    config.storage.memtable_max_rows = 100_000;

    let db = MesoDb::open(&db_path, cold_startup_schema(), config).unwrap();

    rt.block_on(async {
        let mut facts = Vec::with_capacity(60_000);
        for i in 1..=20_000u64 {
            facts.push(Fact {
                e: i,
                ident: ":user/name".into(),
                v: Value::String(format!("User_{i}")),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            facts.push(Fact {
                e: i,
                ident: ":user/age".into(),
                v: Value::Int64(20 + (i % 60).cast_signed()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
            facts.push(Fact {
                e: i,
                ident: ":user/tier".into(),
                v: Value::String(if i <= 100 { "pro" } else { "free" }.into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            });
        }

        for chunk in facts.chunks(15_000) {
            db.transact(chunk.to_vec()).await.unwrap();
        }
        db.flush().await.unwrap();
        db.compact().await.unwrap();
        db.shutdown().await.unwrap();
    });

    db_path
}

fn bench_cold_and_warm_latency(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();

    let dir = tempfile::tempdir().unwrap();
    let db_path = setup_cold_db(&dir, &rt);

    let mut group = c.benchmark_group("Cold Startup & Warm Mmap Latency");

    // 3A: Cold Open + First Point Lookup
    group.bench_function("3A/Cold Open + First Point Lookup", |b| {
        let query = r"[:find ?n :where [1000 :user/name ?n]]";
        b.to_async(&rt).iter(|| async {
            let db = MesoDb::open(&db_path, cold_startup_schema(), Config::default()).unwrap();
            let res = db.query(black_box(query)).await.unwrap();
            black_box(res);
            db.shutdown().await.unwrap();
        });
    });

    // 3B: Warm Mmap 100-Entity Pull
    let warm_db = MesoDb::open(&db_path, cold_startup_schema(), Config::default()).unwrap();
    group.bench_function("3B/Warm Mmap 100-Entity Pull", |b| {
        let query = r#"[:find (pull ?e [:user/name :user/age]) :where [?e :user/tier "pro"]]"#;
        b.to_async(&rt).iter(|| async {
            let res = warm_db.query_json(black_box(query)).await.unwrap();
            black_box(res);
        });
    });

    rt.block_on(async {
        warm_db.shutdown().await.unwrap();
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_graph_traversals,
    bench_bitemporal_queries,
    bench_cold_and_warm_latency
);
criterion_main!(benches);
