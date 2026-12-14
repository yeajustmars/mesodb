// mesodb-core/tests/phase_5b_integration.rs

use std::sync::Arc;
use tempfile::tempdir;

use mesodb_core::{
    config::Config,
    db::{AttributeSpec, MesoDb, QueryInput, QueryOptions},
    error::MesoError,
    schema::{Cardinality, SchemaMap, UniqueMode, ValueType},
    transactor::Fact,
    types::Value,
};

fn open_test_db() -> (tempfile::TempDir, MesoDb) {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("meso.wal");
    let db = MesoDb::open(&wal_path, SchemaMap::new(), Config::default()).unwrap();
    (dir, db)
}

// =============================================================================
// 1. `:find` Shapes & `:keys` / `:strs` / `:syms`
// =============================================================================

#[tokio::test]
async fn test_phase5b_find_shapes_and_return_keys() {
    let (_dir, db) = open_test_db();
    db.transact_schema_full(vec![
        AttributeSpec::new(":user/name", ValueType::String),
        AttributeSpec::new(":user/age", ValueType::Int64),
    ])
    .await
    .unwrap();

    db.transact_edn(
        r#"[
            {:db/id 1 :user/name "Alice" :user/age 30}
            {:db/id 2 :user/name "Bob"   :user/age 25}
        ]"#,
    )
    .await
    .unwrap();

    // Scalar `.` (hit)
    let q_scalar_hit = r#"[:find ?n . :where [1 :user/name ?n]]"#;
    assert_eq!(db.query_json(q_scalar_hit).await.unwrap(), "\"Alice\"");
    assert_eq!(db.query_edn(q_scalar_hit).await.unwrap(), "\"Alice\"");

    // Scalar `.` (empty -> null / nil)
    let q_scalar_miss = r#"[:find ?n . :where [999 :user/name ?n]]"#;
    assert_eq!(db.query_json(q_scalar_miss).await.unwrap(), "null");
    assert_eq!(db.query_edn(q_scalar_miss).await.unwrap(), "nil");

    // Collection `[?v ...]`
    let q_coll = r#"[:find [?n ...] :where [?e :user/name ?n] :order-by [[?n :asc]]]"#;
    assert_eq!(db.query_json(q_coll).await.unwrap(), "[\"Alice\",\"Bob\"]");
    assert_eq!(db.query_edn(q_coll).await.unwrap(), "[\"Alice\" \"Bob\"]");

    // Tuple `[?a ?b]` (hit & empty)
    let q_tuple_hit = r#"[:find [?n ?a] :where [1 :user/name ?n] [1 :user/age ?a]]"#;
    assert_eq!(db.query_json(q_tuple_hit).await.unwrap(), "[\"Alice\",30]");
    assert_eq!(db.query_edn(q_tuple_hit).await.unwrap(), "[\"Alice\" 30]");

    let q_tuple_miss = r#"[:find [?n ?a] :where [999 :user/name ?n] [999 :user/age ?a]]"#;
    assert_eq!(db.query_json(q_tuple_miss).await.unwrap(), "null");
    assert_eq!(db.query_edn(q_tuple_miss).await.unwrap(), "nil");

    // `:keys`, `:strs`, `:syms` in JSON and EDN
    let q_keys = r#"[:find ?n ?a :keys name age :where [1 :user/name ?n] [1 :user/age ?a]]"#;
    assert_eq!(
        db.query_json(q_keys).await.unwrap(),
        "[{\"name\":\"Alice\",\"age\":30}]"
    );
    assert_eq!(
        db.query_edn(q_keys).await.unwrap(),
        "[{:name \"Alice\" :age 30}]"
    );

    let q_strs = r#"[:find ?n ?a :strs name age :where [1 :user/name ?n] [1 :user/age ?a]]"#;
    assert_eq!(
        db.query_json(q_strs).await.unwrap(),
        "[{\"name\":\"Alice\",\"age\":30}]"
    );
    assert_eq!(
        db.query_edn(q_strs).await.unwrap(),
        "[{\"name\" \"Alice\" \"age\" 30}]"
    );

    let q_syms = r#"[:find ?n ?a :syms name age :where [1 :user/name ?n] [1 :user/age ?a]]"#;
    assert_eq!(
        db.query_edn(q_syms).await.unwrap(),
        "[{name \"Alice\" age 30}]"
    );

    // Return keys arity mismatch must error cleanly
    let q_bad_keys = r#"[:find ?n ?a :keys only_one :where [1 :user/name ?n] [1 :user/age ?a]]"#;
    assert!(db.query_json(q_bad_keys).await.is_err());

    db.shutdown().await.unwrap();
}

// =============================================================================
// 2. `:with` Semantics (Datomic Pre-Aggregation Set Deduplication)
// =============================================================================

#[tokio::test]
async fn test_phase5b_with_semantics_ram_and_flushed() {
    let (_dir, db) = open_test_db();
    db.transact_schema_full(vec![AttributeSpec::new(":order/total", ValueType::Int64)])
        .await
        .unwrap();

    db.transact_edn(
        r#"[
            {:db/id 1 :order/total 50}
            {:db/id 2 :order/total 50}
        ]"#,
    )
    .await
    .unwrap();

    let q_without_with = r#"[:find (sum ?t) . :where [?o :order/total ?t]]"#;
    let q_with_o = r#"[:find (sum ?t) . :with ?o :where [?o :order/total ?t]]"#;
    let q_bag_with = r#"[:find ?t :with ?o :where [?o :order/total ?t]]"#;

    // Verify in RAM before flush
    assert_eq!(db.query_json(q_without_with).await.unwrap(), "50");
    assert_eq!(db.query_json(q_with_o).await.unwrap(), "100");
    assert_eq!(db.query_native(q_bag_with).await.unwrap().len(), 2);

    // Verify after flush to B+Tree/Parquet (ensuring aggregate fast-path does NOT skip set dedup)
    db.flush().await.unwrap();
    assert_eq!(db.query_json(q_without_with).await.unwrap(), "50");
    assert_eq!(db.query_json(q_with_o).await.unwrap(), "100");
    assert_eq!(
        db.query_json(r#"[:find (sum ?t) :where [?o :order/total ?t]]"#)
            .await
            .unwrap(),
        "[{\"sum_t\":50}]"
    );

    db.shutdown().await.unwrap();
}

// =============================================================================
// 3. Modifiers, `(or (and ...) ...)`, Built-ins, Literals, Aggregates & `:timeout`
// =============================================================================

#[tokio::test]
async fn test_phase5b_modifiers_builtins_literals_aggregates_and_timeout() {
    let (_dir, db) = open_test_db();
    db.transact_schema_full(vec![
        AttributeSpec::new(":user/name", ValueType::String),
        AttributeSpec::new(":user/email", ValueType::String).unique(UniqueMode::Identity),
        AttributeSpec::new(":user/age", ValueType::Int64),
        AttributeSpec::new(":user/role", ValueType::String),
        AttributeSpec::new(":user/nick", ValueType::String),
        AttributeSpec::new(":user/tag", ValueType::String).cardinality(Cardinality::Many),
        AttributeSpec::new(":event/at", ValueType::Timestamp),
        AttributeSpec::new(":event/id", ValueType::Uuid),
    ])
    .await
    .unwrap();

    db.transact_edn(
        r#"[
            {:db/id 1 :user/name "Alice"   :user/email "a@b.com" :user/age 30 :user/role "eng" :user/nick "Ali" :user/tag #{"vip" "rust"} :event/at #inst "2026-01-15T14:30:00Z" :event/id #uuid "550e8400-e29b-41d4-a716-446655440000"}
            {:db/id 2 :user/name "Bob"     :user/email "b@b.com" :user/age 40 :user/role "mgr"}
            {:db/id 3 :user/name "Charlie" :user/email "c@b.com" :user/age 20 :user/role "eng"}
            {:db/id 4 :user/name "Dana"    :user/email "d@b.com" :user/age 35 :user/role "ops"}
        ]"#,
    )
    .await
    .unwrap();

    // :order-by + :limit + :offset (including non-projected `:order-by` on Collection shape)
    let q_page = r#"
        [:find [?name ...]
         :where [?e :user/name ?name] [?e :user/age ?age]
         :order-by [[?age :desc]]
         :limit 2
         :offset 1]
    "#;
    assert_eq!(db.query_json(q_page).await.unwrap(), "[\"Dana\",\"Alice\"]");

    // `(or (and ...) ...)`
    let q_or_and = r#"
        [:find [?name ...]
         :where
         [?e :user/name ?name]
         (or (and [?e :user/role "eng"] [?e :user/age 30])
             [?e :user/role "ops"])
         :order-by [[?name :asc]]]
    "#;
    assert_eq!(
        db.query_json(q_or_and).await.unwrap(),
        "[\"Alice\",\"Dana\"]"
    );

    // `get-else`, `get-some`, `missing?` (including Cardinality::Many in RAM)
    let q_get_else = r#"
        [:find ?name ?nick
         :keys name nick
         :where
         [?e :user/name ?name]
         [(get-else $ ?e :user/nick "N/A") ?nick]
         :order-by [[?name :asc]]]
    "#;
    assert_eq!(
        db.query_json(q_get_else).await.unwrap(),
        "[{\"name\":\"Alice\",\"nick\":\"Ali\"},{\"name\":\"Bob\",\"nick\":\"N/A\"},{\"name\":\"Charlie\",\"nick\":\"N/A\"},{\"name\":\"Dana\",\"nick\":\"N/A\"}]"
    );

    let q_get_some = r#"
        [:find [?attr ?v]
         :where
         [2 :user/name _]
         [(get-some $ 2 :user/nick :user/name) [?attr ?v]]]
    "#;
    assert_eq!(
        db.query_json(q_get_some).await.unwrap(),
        "[\":user/name\",\"Bob\"]"
    );

    let q_missing = r#"
        [:find [?name ...]
         :where
         [?e :user/name ?name]
         [(missing? $ ?e :user/tag)]
         :order-by [[?name :asc]]]
    "#;
    assert_eq!(
        db.query_json(q_missing).await.unwrap(),
        "[\"Bob\",\"Charlie\",\"Dana\"]"
    );

    // Lookup Ref `[:attr val]` + `#inst` / `#uuid` query literals + temporal extractors
    let q_lref_lit = r#"
        [:find [?name ?yr ?mo ?dy ?hr]
         :where
         [[:user/email "a@b.com"] :user/name ?name]
         [?e :event/at #inst "2026-01-15T14:30:00Z"]
         [?e :event/id #uuid "550e8400-e29b-41d4-a716-446655440000"]
         [?e :event/at ?ts]
         [(year ?ts) ?yr]
         [(month ?ts) ?mo]
         [(day ?ts) ?dy]
         [(hour ?ts) ?hr]]
    "#;
    assert_eq!(
        db.query_json(q_lref_lit).await.unwrap(),
        "[\"Alice\",2026,1,15,14]"
    );

    // 4-way function destructuring (`ground`, `tuple`, `untuple`), UTF-8 `subs`, math & logic
    let q_destructure = r#"
        [:find ?k ?v ?sub ?m
         :keys k v sub m
         :where
         [(ground [[1 "héllo"] [2 "world"]]) [[?k ?v]]]
         [(tuple ?k ?v) ?pair]
         [(untuple ?pair) [?k2 ?v2]]
         [(= ?k ?k2)]
         [(not= ?k 99)]
         [(subs ?v2 0 2) ?sub]
         [(mod ?k 2) ?m]
         :order-by [[?k :asc]]]
    "#;
    assert_eq!(
        db.query_json(q_destructure).await.unwrap(),
        "[{\"k\":1,\"v\":\"héllo\",\"sub\":\"hé\",\"m\":1},{\"k\":2,\"v\":\"world\",\"sub\":\"wo\",\"m\":0}]"
    );

    let q_coll_ground = r#"
        [:find [?x ...]
         :where
         [(ground [10 20 30]) [?x ...]]
         :order-by [[?x :asc]]]
    "#;
    assert_eq!(db.query_json(q_coll_ground).await.unwrap(), "[10,20,30]");

    // Aggregates: `median`, `count-distinct`, `variance`, `stddev`, `distinct`, `min n`, `max n`, `sample n`
    let q_aggs = r#"
        [:find (median ?age) (count-distinct ?role) (min 2 ?age) (max 2 ?age) (sample 2 ?age)
         :keys med roles top_min top_max samp
         :where
         [?e :user/age ?age]
         [?e :user/role ?role]]
    "#;
    let agg_rows = db.query_native(q_aggs).await.unwrap();
    assert_eq!(agg_rows.len(), 1);
    // Ages = [20, 30, 35, 40] -> median = 32.5, distinct roles = 3 (eng, mgr, ops)
    assert_eq!(agg_rows[0].get("med"), Some(&Value::Float64(32.5)));
    assert_eq!(agg_rows[0].get("roles"), Some(&Value::Int64(3)));
    assert_eq!(
        agg_rows[0].get("top_min"),
        Some(&Value::List(vec![Value::Int64(20), Value::Int64(30)]))
    );
    assert_eq!(
        agg_rows[0].get("top_max"),
        Some(&Value::List(vec![Value::Int64(40), Value::Int64(35)]))
    );
    match agg_rows[0].get("samp") {
        Some(Value::List(items)) => assert_eq!(items.len(), 2),
        other => panic!("Expected 2-element sample list, got {other:?}"),
    }

    // Grouped `median` across odd (1-row) and even (2-row) Int64 groups must remain homogeneous Float64
    let q_grouped_med = r#"
        [:find ?role (median ?age) (variance ?age) (stddev ?age)
         :keys role med var sd
         :where
         [?e :user/role ?role]
         [?e :user/age ?age]
         :order-by [[?role :asc]]]
    "#;
    let g_rows = db.query_native(q_grouped_med).await.unwrap();
    assert_eq!(g_rows.len(), 3);
    assert_eq!(g_rows[0].get("med"), Some(&Value::Float64(25.0))); // eng: [20, 30] -> 25.0
    assert_eq!(g_rows[1].get("var"), Some(&Value::Float64(0.0))); // mgr: [40] -> 0.0 (not NaN)

    // `:timeout` deterministic abort (0ms)
    let err = db
        .query("[:find ?e :where [?e :user/name _] :timeout 0]")
        .await
        .unwrap_err();
    assert!(
        matches!(err, MesoError::InvalidQuery(ref s) if s.contains("timed out")),
        "Expected timeout InvalidQuery, got: {err:?}"
    );

    db.shutdown().await.unwrap();
}

// =============================================================================
// 4. Multi-DB `$1 $2` / `$ $spec`, `%` Ruleset Input & Correlated `(q ...)` Subquery
// =============================================================================

#[tokio::test]
async fn test_phase5b_multi_db_diff_rules_input_and_nested_subquery() {
    let (_dir, db) = open_test_db();
    db.transact_schema_full(vec![
        AttributeSpec::new(":emp/name", ValueType::String),
        AttributeSpec::new(":emp/dept", ValueType::String),
        AttributeSpec::new(":emp/salary", ValueType::Int64),
        AttributeSpec::new(":emp/manager", ValueType::Ref),
    ])
    .await
    .unwrap();

    db.transact_edn(
        r#"[
            {:db/id 1 :emp/name "Alice"   :emp/dept "eng"   :emp/salary 150}
            {:db/id 2 :emp/name "Bob"     :emp/dept "eng"   :emp/salary 120}
            {:db/id 3 :emp/name "Charlie" :emp/dept "sales" :emp/salary 110}
            {:db/id 4 :emp/name "Dana"    :emp/dept "sales" :emp/salary 140}
        ]"#,
    )
    .await
    .unwrap();

    // Speculative fork raising Bob's salary to 160 and adding a JIT `:emp/bonus` attribute
    let spec = db
        .with_edn(r#"[[:db/add 2 :emp/salary 160] [:db/add 2 :emp/bonus 25]]"#)
        .unwrap();

    // Cross-DB diff via `:in $ $spec`
    let q_diff = r#"
        [:find ?name ?old_s ?new_s ?bonus
         :keys name old_salary new_salary bonus
         :in $ $spec
         :where
         [$ ?e :emp/name ?name]
         [$ ?e :emp/salary ?old_s]
         [$spec ?e :emp/salary ?new_s]
         [$spec ?e :emp/bonus ?bonus]
         [(not= ?old_s ?new_s)]]
    "#;
    let diff_json = db
        .query_json_with_options(
            q_diff,
            QueryOptions {
                inputs: vec![QueryInput::Database(Arc::clone(&spec.view))],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        diff_json,
        "[{\"name\":\"Bob\",\"old_salary\":120,\"new_salary\":160,\"bonus\":25}]"
    );

    // Explicit positional `$1 $2` multi-DB query
    let q_d1_d2 = r#"
        [:find ?s1 ?s2
         :keys live spec
         :in $1 $2
         :where
         [$1 2 :emp/salary ?s1]
         [$2 2 :emp/salary ?s2]]
    "#;
    let d1_d2_json = db
        .query_json_with_options(
            q_d1_d2,
            QueryOptions {
                inputs: vec![
                    QueryInput::Database(db.world_view()),
                    QueryInput::Database(Arc::clone(&spec.view)),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(d1_d2_json, "[{\"live\":120,\"spec\":160}]");

    // `%` ruleset binding via `QueryInput::Rules`
    let q_rules = r#"
        [:find [?name ...]
         :in $ %
         :where
         (high-earner ?e)
         [?e :emp/name ?name]
         :order-by [[?name :asc]]]
    "#;
    let rules_str = r#"[[(high-earner ?e) [?e :emp/salary ?s] [(>= ?s 140)]]]"#;
    let rules_json = db
        .query_json_with_options(
            q_rules,
            QueryOptions {
                inputs: vec![QueryInput::Rules(rules_str.to_string())],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(rules_json, "[\"Alice\",\"Dana\"]");

    // Correlated nested `(q ...)` subquery: find top earner(s) per department
    let q_sub = r#"
        [:find ?dept ?name ?max_s
         :keys dept name max_salary
         :where
         [?e :emp/dept ?dept]
         [?e :emp/name ?name]
         [?e :emp/salary ?s]
         [(q [:find (max ?sal)
              :in $ ?d
              :where
              [?p :emp/dept ?d]
              [?p :emp/salary ?sal]]
             $ ?dept)
          [[?max_s]]]
         [(= ?s ?max_s)]
         :order-by [[?dept :asc]]]
    "#;
    let sub_json = db.query_json(q_sub).await.unwrap();
    assert_eq!(
        sub_json,
        "[{\"dept\":\"eng\",\"name\":\"Alice\",\"max_salary\":150},{\"dept\":\"sales\",\"name\":\"Dana\",\"max_salary\":140}]"
    );

    db.shutdown().await.unwrap();
}

// =============================================================================
// 5. `db.explain()` Index Selection & Span-Aware Parse Diagnostics
// =============================================================================

#[tokio::test]
async fn test_phase5b_explain_and_span_diagnostics() {
    let (_dir, db) = open_test_db();
    db.transact_schema_full(vec![
        AttributeSpec::new(":user/name", ValueType::String),
        AttributeSpec::new(":order/user", ValueType::Ref),
    ])
    .await
    .unwrap();

    db.transact(vec![
        Fact {
            e: 1,
            ident: ":user/name".into(),
            v: Value::String("Alice".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 100,
            ident: ":order/user".into(),
            v: Value::Ref(1),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .await
    .unwrap();
    db.flush().await.unwrap();

    let plan = db
        .explain(
            r#"[:find ?o :where [?o :order/user ?u] [?u :user/name "Alice"] :limit 10]"#,
            QueryOptions::default(),
        )
        .unwrap();

    assert!(
        plan.contains("Bitmap + AVET"),
        "Expected Bitmap + AVET in explain plan, got:\n{plan}"
    );
    assert!(
        plan.contains("VAET"),
        "Expected VAET reverse-ref lookup in explain plan, got:\n{plan}"
    );
    assert!(
        plan.contains("IndexProbe"),
        "Expected IndexProbe join strategy in explain plan, got:\n{plan}"
    );
    assert!(
        plan.contains("limit=10"),
        "Expected limit modifier in explain plan, got:\n{plan}"
    );

    // Malformed syntax must report line & column diagnostic
    let err = db
        .query("[:find ?e\n :where [?e :user/name ]]]")
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        matches!(err, MesoError::ParseError(_)),
        "Expected ParseError, got: {err:?}"
    );
    assert!(
        msg.contains("line 2") && msg.contains("col "),
        "Expected line:col span diagnostic, got: {msg}"
    );

    db.shutdown().await.unwrap();
}
