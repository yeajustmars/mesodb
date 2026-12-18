// mesodb-bench/benches/query.rs

use mesodb_bench as _; // Use compiler/allocator settings from ../src/lib.rs.

use criterion::{Criterion, criterion_group, criterion_main};
use tempfile::TempDir;

use mesodb_core::config::{Config, WalSyncMode};
use mesodb_core::db::{MesoDb, OutputFormat, QueryOptions};
use mesodb_core::schema::{SchemaMap, ValueType};
use mesodb_core::transactor::Fact;
use mesodb_core::types::Value;

fn setup_populated_db(dir: &TempDir) -> MesoDb {
    let mut schema = SchemaMap::new();
    schema.add_attribute(":user/name", ValueType::String, false);
    schema.add_attribute(":user/age", ValueType::Int64, false);
    schema.add_attribute(":order/user", ValueType::Ref, false);
    schema.add_attribute(":order/amount", ValueType::Float64, false);

    let mut config = Config::default();
    config.storage.wal_sync_mode = WalSyncMode::Background; // Fast setup
    config.storage.memtable_max_rows = 1_000_000; // Keep in RAM for raw query speed

    let db = MesoDb::open(dir.path().join("bench_query.db"), schema, config).unwrap();

    // Populate with 100,000 facts (25,000 users + 25,000 orders)
    let mut facts = Vec::with_capacity(100_000);
    for i in 1u32..=25_000 {
        let e_user = u64::from(i);
        let e_order = u64::from(i + 25_000);

        facts.push(Fact {
            e: e_user,
            ident: ":user/name".into(),
            v: Value::String(format!("User_{i}")),
            op: true,
            cas_old_v: None,
            valid_time: None,
        });
        facts.push(Fact {
            e: e_user,
            ident: ":user/age".into(),
            v: Value::Int64(20 + i64::from(i % 50)),
            op: true,
            cas_old_v: None,
            valid_time: None,
        });

        facts.push(Fact {
            e: e_order,
            ident: ":order/user".into(),
            v: Value::Ref(e_user),
            op: true,
            cas_old_v: None,
            valid_time: None,
        });
        facts.push(Fact {
            e: e_order,
            ident: ":order/amount".into(),
            v: Value::Float64(10.0 + (f64::from(i) % 100.0)),
            op: true,
            cas_old_v: None,
            valid_time: None,
        });
    }

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        db.transact(facts).await.unwrap();
    });

    db
}

fn bench_queries(c: &mut Criterion) {
    let mut group = c.benchmark_group("Pure-Rust Query Engine (100k Facts)");

    let rt = tokio::runtime::Runtime::new().unwrap();
    let _guard = rt.enter();

    let dir = tempfile::tempdir().unwrap();
    let db = setup_populated_db(&dir);

    // 1. Standard Relational Join (Find all order amounts for users aged 30)
    group.bench_function("Relational Join", |b| {
        let query = r"[:find ?name ?amount
                        :where [?u :user/age 30]
                               [?u :user/name ?name]
                               [?o :order/user ?u]
                               [?o :order/amount ?amount]]";
        b.to_async(&rt).iter(|| async {
            db.query(query).await.unwrap();
        });
    });

    // 2. Aggregation (Sum of all orders per user age)
    group.bench_function("Aggregation (Sum/Group By)", |b| {
        let query = r"[:find ?age (sum ?amount)
                        :where [?u :user/age ?age]
                               [?o :order/user ?u]
                               [?o :order/amount ?amount]]";
        b.to_async(&rt).iter(|| async {
            db.query(query).await.unwrap();
        });
    });

    // 3. Graph Traversal (Pull nested JSON for a specific user block)
    group.bench_function("Pull (Nested Graph Traversal)", |b| {
        let query = r"[:find (pull ?u [:user/name :user/age])
                        :where [?u :user/age 30]]";
        let opts = QueryOptions {
            format: OutputFormat::Json,
            ..Default::default()
        };
        b.to_async(&rt).iter(|| async {
            db.query_with_options(query, opts.clone()).await.unwrap();
        });
    });

    // 4. Across-Time History Audit
    group.bench_function("Across-Time History Audit", |b| {
        // Pseudo-boxing the literal `25001` to force HashJoin
        let query = r"[:find ?amount ?tx ?op
                        :where [?e :order/amount ?amount ?tx ?op]
                               [(= ?e 25001)]]";
        let opts = QueryOptions {
            history: true,
            ..Default::default()
        };
        b.to_async(&rt).iter(|| async {
            db.query_with_options(query, opts.clone()).await.unwrap();
        });
    });

    group.finish();
}

criterion_group!(benches, bench_queries);
criterion_main!(benches);
