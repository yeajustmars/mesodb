// mesodb-core/src/planner_tests.rs

use super::*;
use crate::{
    bitmap::BitmapStore,
    btree::{AevtIndex, AvetIndex, EavtIndex, VaetIndex},
    config::{Config, WalSyncMode},
    datom::Datom,
    db::{MesoDb, QueryOptions},
    formatter,
    memtable::MemTable,
    overlay::RamOverlay,
    parser,
    schema::SchemaTimeline,
    schema::{SchemaMap, ValueType},
    temporal::{
        CachedParquetFile, HistoryColSpec, HistoryStreamRequest, ScanFilter,
        count_history_distinct_u64, scan_temporal_cached, stream_history_columns,
    },
    transactor::Fact,
};

use arrow::array::{Array, BooleanArray, Int64Array, StringArray, UInt64Array};
use std::{collections::BTreeSet, path::PathBuf};
use tempfile::tempdir;

struct TestFixture {
    _dir: tempfile::TempDir,
    view: WorldView,
}
use parquet::arrow::arrow_writer::ArrowWriter;
use std::fs::File;

fn build_fixture<F>(setup: F) -> TestFixture
where
    F: FnOnce(
        &mut SchemaMap,
        &mut EavtIndex,
        &mut AevtIndex,
        &mut AvetIndex,
        &mut VaetIndex,
        &mut BitmapStore,
    ),
{
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();

    let mut schema = SchemaMap::new();
    let mut eavt = EavtIndex::open(data_dir.join("eavt.idx")).unwrap();
    let mut aevt = AevtIndex::open(data_dir.join("aevt.idx")).unwrap();
    let mut avet = AvetIndex::open(data_dir.join("avet.idx")).unwrap();
    let mut vaet = VaetIndex::open(data_dir.join("vaet.idx")).unwrap();
    let mut bmp = BitmapStore::open(data_dir.join("bitmaps.idx")).unwrap();

    setup(
        &mut schema,
        &mut eavt,
        &mut aevt,
        &mut avet,
        &mut vaet,
        &mut bmp,
    );

    eavt.flush().unwrap();
    aevt.flush().unwrap();
    avet.flush().unwrap();
    vaet.flush().unwrap();
    bmp.flush().unwrap();

    let mut timeline = SchemaTimeline::new();
    timeline.append_version(1, 100, schema.clone());

    // Bogus Parquet path proves Now-mode tests perform ZERO Parquet scans!
    let view = WorldView {
        ram_batches: Arc::new(Vec::new()),
        compacted_files: Arc::new(vec![PathBuf::from("__must_never_open_parquet__.parquet")]),
        volatile_files: Arc::new(Vec::new()),
        data_dir,
        schema: Arc::new(schema),
        timeline: Arc::new(timeline),
        eavt_index: Arc::new(eavt.snapshot()),
        aevt_index: Arc::new(aevt.snapshot()),
        avet_index: Arc::new(avet.snapshot()),
        vaet_index: Arc::new(vaet.snapshot()),
        bitmap_index: Arc::new(bmp.snapshot()),
        ram_overlay: Arc::new(RamOverlay::new()),
        dirty_entities: Arc::new(AHashMap::new()),
        persisted_now_vt: Arc::default(),
        next_tx_id: 1,
        next_entity_id: crate::transactor::MIN_AUTO_ENTITY_ID,
        last_tx_time: 0,
        allow_jit_schema: false,
        compacted_meta: Arc::new(Vec::new()),
        volatile_meta: Arc::new(Vec::new()),
        csr_cache: parking_lot::RwLock::new(AHashMap::new()),
    };

    TestFixture { _dir: dir, view }
}

#[allow(clippy::too_many_arguments)]
fn insert_datom(
    schema: &SchemaMap,
    eavt: &mut EavtIndex,
    aevt: &mut AevtIndex,
    avet: &mut AvetIndex,
    vaet: &mut VaetIndex,
    bmp: &mut BitmapStore,
    e: EntityId,
    a: AttributeId,
    val: Value,
) {
    let is_many = schema
        .get_by_id(a)
        .is_some_and(|m| m.cardinality == Cardinality::Many);
    if is_many {
        eavt.put_many(e, a, &val).unwrap();
        aevt.put_many(a, e, &val).unwrap();
    } else {
        eavt.put_one(e, a, &val).unwrap();
        aevt.put_one(a, e, &val).unwrap();
    }
    avet.put(a, &val, e, true).unwrap();
    bmp.put(a, &val, e, true).unwrap();
    if let Value::Ref(target) = val {
        vaet.put(target, a, e, true).unwrap();
    }
}

// -------------------------------------------------------------------------
// 1. Cyclic Recursive Rule Termination Test (`1 -> 2 -> 3 -> 1`)
// -------------------------------------------------------------------------
#[test]
fn test_1_cyclic_recursive_rule_termination() {
    let fx = build_fixture(|schema, eavt, aevt, avet, vaet, bmp| {
        let a_next = schema
            .add_attribute_with_cardinality(":edge/to", ValueType::Ref, false, Cardinality::Many)
            .id;
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1,
            a_next,
            Value::Ref(2),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            2,
            a_next,
            Value::Ref(3),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            3,
            a_next,
            Value::Ref(1),
        );
    });

    let rules_str = r#"
        [[(reachable ?a ?b)
          [?a :edge/to ?b]]
         [(reachable ?a ?b)
          [?a :edge/to ?mid]
          (reachable ?mid ?b)]]
        "#;
    let ruleset = parser::parse_ruleset(rules_str).unwrap();
    let query = parser::parse_query("[:find ?a ?b :where (reachable ?a ?b)]").unwrap();

    let planner = QueryPlanner::new(
        &fx.view,
        OutputFormat::Arrow,
        None,
        None,
        false,
        Some(ruleset),
        &[],
    );

    let batches = planner.execute_sync(&query).unwrap();
    let rows = formatter::to_native(&batches).unwrap();

    // Exact 3x3 = 9 pairs in the transitive closure of 1 -> 2 -> 3 -> 1, zero duplicates
    assert_eq!(rows.len(), 9);
    let mut pairs = BTreeSet::new();
    for row in rows {
        let (Some(Value::Ref(a)), Some(Value::Ref(b))) = (row.get("a"), row.get("b")) else {
            panic!("Expected Ref pairs, got {:?}", row);
        };
        assert!(pairs.insert((*a, *b)));
    }
    for a in 1..=3 {
        for b in 1..=3 {
            assert!(pairs.contains(&(a, b)));
        }
    }
}

// -------------------------------------------------------------------------
// 2. Index-Driven Join & Reverse-Ref (`VAET`) Test (Zero Parquet Scans)
// -------------------------------------------------------------------------
#[test]
fn test_2_index_driven_join_and_vaet_reverse_ref() {
    let fx = build_fixture(|schema, eavt, aevt, avet, vaet, bmp| {
        let a_name = schema
            .add_attribute(":user/name", ValueType::String, false)
            .id;
        let a_order_user = schema
            .add_attribute(":order/user", ValueType::Ref, false)
            .id;

        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            10,
            a_name,
            Value::String("Alice".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            20,
            a_name,
            Value::String("Bob".into()),
        );

        // 500 orders for Bob, 2 orders (1001, 1002) for Alice
        for oid in 2000..2500 {
            insert_datom(
                schema,
                eavt,
                aevt,
                avet,
                vaet,
                bmp,
                oid,
                a_order_user,
                Value::Ref(20),
            );
        }
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1001,
            a_order_user,
            Value::Ref(10),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1002,
            a_order_user,
            Value::Ref(10),
        );
    });

    // Order clause written FIRST so the cost optimizer must reorder `[?u :user/name "Alice"]`
    // (Bitmap cardinality = 1) ahead of `[?o :order/user ?u]` and probe VAET!
    let query =
        parser::parse_query(r#"[:find ?o :where [?o :order/user ?u] [?u :user/name "Alice"]]"#)
            .unwrap();

    let planner = QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[]);
    let batches = planner.execute_sync(&query).unwrap();
    let rows = formatter::to_native(&batches).unwrap();

    let got: BTreeSet<u64> = rows
        .into_iter()
        .map(|r| match r.get("o") {
            Some(Value::Ref(id)) => *id,
            other => panic!("Expected Ref, got {:?}", other),
        })
        .collect();
    assert_eq!(got, BTreeSet::from([1001, 1002]));
}

// -------------------------------------------------------------------------
// 3. Polymorphic `[1 ?a ?v]` & Quote Safety Test
// -------------------------------------------------------------------------
#[test]
fn test_3_polymorphic_entity_scan_and_quote_safety() {
    let mut name_id = 0;
    let mut age_id = 0;
    let fx = build_fixture(|schema, eavt, aevt, avet, vaet, bmp| {
        name_id = schema
            .add_attribute(":author/publisher", ValueType::String, false)
            .id;
        age_id = schema
            .add_attribute(":author/books", ValueType::Int64, false)
            .id;

        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1,
            name_id,
            Value::String("O'Reilly".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1,
            age_id,
            Value::Int64(42),
        );
    });

    let query = parser::parse_query("[:find ?a ?v :where [1 ?a ?v]]").unwrap();
    let planner = QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[]);
    let batches = planner.execute_sync(&query).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 2);

    let a_arr = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("?a column must be Int64Array");
    let v_arr = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("Polymorphic ?v column must coerce cleanly to Utf8 StringArray");

    let mut pairs = BTreeMap::new();
    for i in 0..batches[0].num_rows() {
        pairs.insert(a_arr.value(i), v_arr.value(i).to_string());
    }
    assert_eq!(
        pairs.get(&i64::from(name_id)).map(String::as_str),
        Some("O'Reilly")
    );
    assert_eq!(
        pairs.get(&i64::from(age_id)).map(String::as_str),
        Some("42")
    );
}

// -------------------------------------------------------------------------
// 4. Aggregations, `(or-join)`, `(not-join)` & `:in` Bindings Test
// -------------------------------------------------------------------------
#[test]
fn test_4_aggregations_or_join_not_join_and_in_bindings() {
    let fx = build_fixture(|schema, eavt, aevt, avet, vaet, bmp| {
        let a_name = schema
            .add_attribute(":user/name", ValueType::String, false)
            .id;
        let a_role = schema
            .add_attribute(":user/role", ValueType::String, false)
            .id;
        let a_salary = schema
            .add_attribute(":user/salary", ValueType::Int64, false)
            .id;
        let a_banned = schema
            .add_attribute(":user/banned", ValueType::Boolean, false)
            .id;

        // Entity 1: Alice, admin, 100
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1,
            a_name,
            Value::String("Alice".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1,
            a_role,
            Value::String("admin".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            1,
            a_salary,
            Value::Int64(100),
        );

        // Entity 2: Bob, staff, 250
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            2,
            a_name,
            Value::String("Bob".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            2,
            a_role,
            Value::String("staff".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            2,
            a_salary,
            Value::Int64(250),
        );

        // Entity 3: Mallory, admin, 400, banned = true
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            3,
            a_name,
            Value::String("Mallory".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            3,
            a_role,
            Value::String("admin".into()),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            3,
            a_salary,
            Value::Int64(400),
        );
        insert_datom(
            schema,
            eavt,
            aevt,
            avet,
            vaet,
            bmp,
            3,
            a_banned,
            Value::Boolean(true),
        );
    });

    // A. Single-pattern register fast-path `count` & `sum` (verifying `Int64Array`)
    let agg_q =
        parser::parse_query("[:find (count ?e) (sum ?s) :where [?e :user/salary ?s]]").unwrap();
    let agg_batches =
        QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[])
            .execute_sync(&agg_q)
            .unwrap();
    assert_eq!(agg_batches.len(), 1);
    let cnt_col = agg_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count must produce Int64Array");
    let sum_col = agg_batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("sum over Int64 must produce Int64Array");
    assert_eq!(cnt_col.value(0), 3);
    assert_eq!(sum_col.value(0), 750);

    // Empty `count` without grouping vars emits 1 row with `0i64`
    let zero_cnt_q =
        parser::parse_query(r#"[:find (count ?e) :where [?e :user/role "nonexistent"]]"#).unwrap();
    let zero_batches =
        QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[])
            .execute_sync(&zero_cnt_q)
            .unwrap();
    assert_eq!(
        zero_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        0
    );

    // B. `(or-join)` + `(not-join)`: admin OR salary == 250, excluding banned users
    let or_not_q = parser::parse_query(
        r#"[:find ?name
                :where [?e :user/name ?name]
                       (or-join [?e]
                         [?e :user/role "admin"]
                         [?e :user/salary 250])
                       (not-join [?e]
                         [?e :user/banned true])]"#,
    )
    .unwrap();

    // Unbound `or-join` variable in a branch must return MesoError::PlanError
    let bad_or_join = parser::parse_query(
        r#"[:find ?e
                :where [?e :user/salary ?s]
                       (or-join [?e ?s]
                         [?e :user/role "admin"]
                         [?e :user/salary ?s])]"#,
    )
    .unwrap();
    assert!(matches!(
        QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[])
            .execute_sync(&bad_or_join),
        Err(MesoError::PlanError(_))
    ));

    let or_not_rows = formatter::to_native(
        &QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[])
            .execute_sync(&or_not_q)
            .unwrap(),
    )
    .unwrap();
    let names: BTreeSet<String> = or_not_rows
        .into_iter()
        .map(|mut r| match r.remove("name") {
            Some(Value::String(s)) => s,
            other => panic!("Expected String, got {:?}", other),
        })
        .collect();
    assert_eq!(
        names,
        BTreeSet::from(["Alice".to_string(), "Bob".to_string()])
    );

    // C. All 4 `:in` shapes:
    // 1) Scalar
    let q_scalar =
        parser::parse_query("[:find ?e :in $ ?role :where [?e :user/role ?role]]").unwrap();
    let b_scalar = QueryPlanner::new(
        &fx.view,
        OutputFormat::Arrow,
        None,
        None,
        false,
        None,
        &[QueryInput::Scalar(Value::String("staff".into()))],
    )
    .execute_sync(&q_scalar)
    .unwrap();
    assert_eq!(b_scalar[0].num_rows(), 1);

    // 2) Collection with `Value::Int64` matching `EntityId` (and negative `-5` matching nothing!)
    let q_coll =
        parser::parse_query("[:find ?name :in $ [?e ...] :where [?e :user/name ?name]]").unwrap();
    let rows_coll = formatter::to_native(
        &QueryPlanner::new(
            &fx.view,
            OutputFormat::Arrow,
            None,
            None,
            false,
            None,
            &[QueryInput::Collection(vec![
                Value::Int64(-5),
                Value::Int64(1),
                Value::Int64(2),
            ])],
        )
        .execute_sync(&q_coll)
        .unwrap(),
    )
    .unwrap();
    let coll_names: BTreeSet<String> = rows_coll
        .into_iter()
        .map(|mut r| match r.remove("name") {
            Some(Value::String(s)) => s,
            other => panic!("Unexpected {:?}", other),
        })
        .collect();
    assert_eq!(
        coll_names,
        BTreeSet::from(["Alice".to_string(), "Bob".to_string()])
    );

    // 3) Tuple
    let q_tuple = parser::parse_query(
            "[:find ?e :in $ [?role ?min_sal] :where [?e :user/role ?role] [?e :user/salary ?s] [(>= ?s ?min_sal)]]",
        )
        .unwrap();
    let rows_tuple = formatter::to_native(
        &QueryPlanner::new(
            &fx.view,
            OutputFormat::Arrow,
            None,
            None,
            false,
            None,
            &[QueryInput::Tuple(vec![
                Value::String("admin".into()),
                Value::Int64(300),
            ])],
        )
        .execute_sync(&q_tuple)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(rows_tuple.len(), 1);
    assert_eq!(rows_tuple[0].get("e"), Some(&Value::Ref(3)));

    // 4) Relation
    let q_rel = parser::parse_query(
        "[:find ?name ?bonus :in $ [[?e ?bonus]] :where [?e :user/name ?name]]",
    )
    .unwrap();
    let rows_rel = formatter::to_native(
        &QueryPlanner::new(
            &fx.view,
            OutputFormat::Arrow,
            None,
            None,
            false,
            None,
            &[QueryInput::Relation(vec![
                vec![Value::Int64(1), Value::Int64(50)],
                vec![Value::Int64(2), Value::Int64(75)],
            ])],
        )
        .execute_sync(&q_rel)
        .unwrap(),
    )
    .unwrap();
    assert_eq!(rows_rel.len(), 2);
}

// -------------------------------------------------------------------------
// 5. Phase 6A: MVCC-Exact Bitmap Conjunctions, Direct Arrow Fast Paths & RAM Overlays
// -------------------------------------------------------------------------
#[test]
fn test_5_bitmap_fast_paths_flushed_and_live_ram_overwrites_and_retractions() {
    use crate::{datom::Datom, memtable::MemTable};
    use arrow::array::UInt64Array;

    let mut a_role = 0;
    let mut a_dept = 0;
    let mut a_active = 0;
    let mut a_name = 0;
    let mut a_score = 0;
    let mut a_tags = 0;

    let mut fx = build_fixture(|schema, eavt, aevt, avet, vaet, bmp| {
        a_role = schema
            .add_attribute(":user/role", ValueType::String, false)
            .id;
        a_dept = schema
            .add_attribute(":user/dept", ValueType::String, false)
            .id;
        a_active = schema
            .add_attribute(":user/active", ValueType::Boolean, false)
            .id;
        a_name = schema
            .add_attribute(":user/name", ValueType::String, false)
            .id;
        a_score = schema
            .add_attribute(":user/score", ValueType::Int64, false)
            .id;
        a_tags = schema
            .add_attribute_with_cardinality(
                ":user/tag",
                ValueType::String,
                false,
                Cardinality::Many,
            )
            .id;

        // Flushed disk entities:
        // 1: admin, eng, active=true,  name="Alice", score=10, tags=["rust", "db"]
        // 2: admin, eng, active=true,  name="Bob",   score=20, tags=["rust"]
        // 3: admin, eng, active=false, name="Carol", score=30, tags=["rust"]
        // 4: admin, ops, active=true,  name="Alice", score=40, tags=["ops"] (duplicate name "Alice"!)
        // 5: guest, eng, active=true,  name="Eve_long_overflow_name_exceeding_22_bytes", score=50
        let rows = [
            (1u64, "admin", "eng", true, "Alice", 10i64),
            (2, "admin", "eng", true, "Bob", 20),
            (3, "admin", "eng", false, "Carol", 30),
            (4, "admin", "ops", true, "Alice", 40),
            (
                5,
                "guest",
                "eng",
                true,
                "Eve_long_overflow_name_exceeding_22_bytes",
                50,
            ),
        ];
        for (e, role, dept, active, name, score) in rows {
            insert_datom(
                schema,
                eavt,
                aevt,
                avet,
                vaet,
                bmp,
                e,
                a_role,
                Value::String(role.into()),
            );
            insert_datom(
                schema,
                eavt,
                aevt,
                avet,
                vaet,
                bmp,
                e,
                a_dept,
                Value::String(dept.into()),
            );
            insert_datom(
                schema,
                eavt,
                aevt,
                avet,
                vaet,
                bmp,
                e,
                a_active,
                Value::Boolean(active),
            );
            insert_datom(
                schema,
                eavt,
                aevt,
                avet,
                vaet,
                bmp,
                e,
                a_name,
                Value::String(name.into()),
            );
            insert_datom(
                schema,
                eavt,
                aevt,
                avet,
                vaet,
                bmp,
                e,
                a_score,
                Value::Int64(score),
            );
        }

        for (e, tag) in [(1, "rust"), (1, "db"), (2, "rust"), (3, "rust"), (4, "ops")] {
            insert_datom(
                schema,
                eavt,
                aevt,
                avet,
                vaet,
                bmp,
                e,
                a_tags,
                Value::String(tag.into()),
            );
        }
    });

    let run = |view: &WorldView, q: &str| -> (Query, Vec<RecordBatch>) {
        let ast = parser::parse_query(q).unwrap();
        let batches = QueryPlanner::new(view, OutputFormat::Arrow, None, None, false, None, &[])
            .execute_sync(&ast)
            .unwrap();
        (ast, batches)
    };

    // === Part 1: Flushed Disk Bitmaps Only (`ram_overlay.aevt.is_empty()`) ===

    // 1-predicate: Relation, Scalar, Collection, Count, :keys, :limit/:offset
    let (_, b1) = run(&fx.view, r#"[:find ?e :where [?e :user/role "admin"]]"#);
    assert_eq!(b1.len(), 1);
    let e_col = b1[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(e_col.values(), &[1, 2, 3, 4]);
    assert_eq!(
        b1[0]
            .schema()
            .metadata()
            .get("mesodb.find_shape")
            .map(String::as_str),
        Some("relation")
    );

    let (q_scalar, b_scalar) = run(&fx.view, r#"[:find ?e . :where [?e :user/role "admin"]]"#);
    assert_eq!(b_scalar[0].num_rows(), 1);
    assert_eq!(
        formatter::to_json_string_for_query(&b_scalar, &q_scalar),
        "1"
    );
    assert_eq!(
        b_scalar[0]
            .schema()
            .metadata()
            .get("mesodb.find_shape")
            .map(String::as_str),
        Some("scalar")
    );

    let (q_coll, b_coll) = run(
        &fx.view,
        r#"[:find [?e ...] :where [?e :user/role "admin"]]"#,
    );
    assert_eq!(
        formatter::to_json_string_for_query(&b_coll, &q_coll),
        "[1,2,3,4]"
    );

    let (q_keys, b_keys) = run(
        &fx.view,
        r#"[:find ?e :keys user-id :where [?e :user/role "admin"] :offset 1 :limit 2]"#,
    );
    assert_eq!(b_keys[0].schema().field(0).name(), "user-id");
    assert_eq!(
        formatter::to_edn_string_for_query(&b_keys, &q_keys),
        "[{:user-id 2} {:user-id 3}]"
    );

    // 2-predicate (uses `intersection_len` for count when flushed!)
    let (_, b2_cnt) = run(
        &fx.view,
        r#"[:find (count ?e) :where [?e :user/role "admin"] [?e :user/dept "eng"]]"#,
    );
    assert_eq!(
        b2_cnt[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        3
    );

    // 3-predicate intersection -> entities [1, 2]
    let (q3, b3) = run(
        &fx.view,
        r#"[:find [?e ...] :where [?e :user/role "admin"] [?e :user/dept "eng"] [?e :user/active true]]"#,
    );
    assert_eq!(formatter::to_json_string_for_query(&b3, &q3), "[1,2]");

    let (_, b3_cnt) = run(
        &fx.view,
        r#"[:find (count ?e) :where [?e :user/role "admin"] [?e :user/dept "eng"] [?e :user/active true]]"#,
    );
    assert_eq!(
        b3_cnt[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );

    // Case C: `[?e :attr ?v]` join with `?e` in `:find` and `:keys`
    let (q_join_e, b_join_e) = run(
        &fx.view,
        r#"[:find ?e ?n ?s :keys id name score :where [?e :user/role "admin"] [?e :user/dept "eng"] [?e :user/active true] [?e :user/name ?n] [?e :user/score ?s]]"#,
    );
    assert_eq!(
        formatter::to_json_string_for_query(&b_join_e, &q_join_e),
        r#"[{"id":1,"name":"Alice","score":10},{"id":2,"name":"Bob","score":20}]"#
    );

    // Case C without `?e` in `:find`: duplicate "Alice" across entities 1 & 4 must deduplicate!
    let (_, b_dedup) = run(
        &fx.view,
        r#"[:find ?n :where [?e :user/role "admin"] [?e :user/name ?n]]"#,
    );
    let dedup_names: BTreeSet<String> = formatter::to_native(&b_dedup)
        .unwrap()
        .into_iter()
        .map(|mut m| match m.remove("n") {
            Some(Value::String(s)) => s,
            other => panic!("Unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        dedup_names,
        BTreeSet::from(["Alice".to_string(), "Bob".to_string(), "Carol".to_string()])
    );

    // Case C with `:with ?e`: duplicate "Alice" across entities 1 & 4 must BOTH be retained!
    let (_, b_with_e) = run(
        &fx.view,
        r#"[:find ?n :with ?e :where [?e :user/role "admin"] [?e :user/name ?n]]"#,
    );
    assert_eq!(b_with_e[0].num_rows(), 4);

    // === Part 2: Apply Live Unflushed `RamOverlay` Overwrites & Retractions ===
    // - Entity 1: overwrite `:user/role` "admin" -> "guest", overwrite `:user/name` -> "Alice_Live"
    // - Entity 2: retract `:user/role` "admin", retract `:user/tag` "rust"
    // - Entity 5: overwrite `:user/role` "guest" -> "admin" (now matches admin+eng+active=true!)
    // - Entity 6: brand-new entity in RAM: admin, eng, active=true, name="Frank", score=60, tag="rust"
    let mut mt = MemTable::new(16);
    mt.append(Datom::assert(
        1,
        a_role,
        Value::String("guest".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(
        1,
        a_name,
        Value::String("Alice_Live".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::retract(
        2,
        a_role,
        Value::String("admin".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::retract(
        2,
        a_tags,
        Value::String("rust".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(
        5,
        a_role,
        Value::String("admin".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(
        6,
        a_role,
        Value::String("admin".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(
        6,
        a_dept,
        Value::String("eng".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(
        6,
        a_active,
        Value::Boolean(true),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(
        6,
        a_name,
        Value::String("Frank".into()),
        2,
        200,
        200,
    ));
    mt.append(Datom::assert(6, a_score, Value::Int64(60), 2, 200, 200));
    mt.append(Datom::assert(
        6,
        a_tags,
        Value::String("rust".into()),
        2,
        200,
        200,
    ));
    let delta_batch = mt.finish().unwrap();

    let mut overlay = RamOverlay::new();
    overlay
        .apply_batch(&delta_batch, &fx.view.schema, 200)
        .unwrap();
    fx.view.ram_overlay = Arc::new(overlay);

    // 1-predicate live "admin": 1 overwritten to guest, 2 retracted, 5 promoted, 6 inserted -> [3, 4, 5, 6]
    let (q_live1, b_live1) = run(
        &fx.view,
        r#"[:find [?e ...] :where [?e :user/role "admin"]]"#,
    );
    assert_eq!(
        formatter::to_json_string_for_query(&b_live1, &q_live1),
        "[3,4,5,6]"
    );

    // 1-predicate live "guest": 1 overwritten from admin, 5 promoted to admin -> [1]
    let (q_guest, b_guest) = run(&fx.view, r#"[:find ?e . :where [?e :user/role "guest"]]"#);
    assert_eq!(formatter::to_json_string_for_query(&b_guest, &q_guest), "1");

    // 2-predicate live "admin" + "eng" -> [3, 5, 6]
    let (_, b_live2_cnt) = run(
        &fx.view,
        r#"[:find (count ?e) :where [?e :user/role "admin"] [?e :user/dept "eng"]]"#,
    );
    assert_eq!(
        b_live2_cnt[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        3
    );

    // 3-predicate live "admin" + "eng" + active=true + join `:user/name` (including overflow string on 5 & RAM-only 6!)
    let (q_live3, b_live3) = run(
        &fx.view,
        r#"[:find ?e ?n :keys id name :where [?e :user/role "admin"] [?e :user/dept "eng"] [?e :user/active true] [?e :user/name ?n]]"#,
    );
    assert_eq!(
        formatter::to_json_string_for_query(&b_live3, &q_live3),
        r#"[{"id":5,"name":"Eve_long_overflow_name_exceeding_22_bytes"},{"id":6,"name":"Frank"}]"#
    );

    // Cardinality::Many live tag="rust": 1 (disk), 2 retracted in RAM, 3 (disk), 6 added in RAM -> [1, 3, 6]
    let (q_many, b_many) = run(&fx.view, r#"[:find [?e ...] :where [?e :user/tag "rust"]]"#);
    assert_eq!(
        formatter::to_json_string_for_query(&b_many, &q_many),
        "[1,3,6]"
    );

    // Live RAM name overwrite visible in Case C join on guest entity 1
    let (q_guest_join, b_guest_join) = run(
        &fx.view,
        r#"[:find ?n . :where [?e :user/role "guest"] [?e :user/name ?n]]"#,
    );
    assert_eq!(
        formatter::to_json_string_for_query(&b_guest_join, &q_guest_join),
        r#""Alice_Live""#
    );

    // Pagination on Case C with live RAM state
    let (q_page, b_page) = run(
        &fx.view,
        r#"[:find ?e ?n :where [?e :user/role "admin"] [?e :user/name ?n] :offset 2 :limit 1]"#,
    );
    assert_eq!(
        formatter::to_json_string_for_query(&b_page, &q_page),
        r#"[{"e":5,"n":"Eve_long_overflow_name_exceeding_22_bytes"}]"#
    );

    // Error parity: unknown attribute after an empty bitmap predicate MUST still error
    let bad_attr =
        parser::parse_query(r#"[:find ?e :where [?e :user/role "nobody"] [?e :user/missing ?v]]"#)
            .unwrap();
    assert!(matches!(
        QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[])
            .execute_sync(&bad_attr),
        Err(MesoError::PlanError(_))
    ));

    // Error parity: `:keys` on Scalar shape MUST return InvalidQuery
    let bad_keys =
        parser::parse_query(r#"[:find ?e . :keys id :where [?e :user/role "admin"]]"#).unwrap();
    assert!(matches!(
        QueryPlanner::new(&fx.view, OutputFormat::Arrow, None, None, false, None, &[])
            .execute_sync(&bad_keys),
        Err(MesoError::InvalidQuery(_))
    ));
}

fn fast_test_config() -> Config {
    let mut cfg = Config::default();
    cfg.storage.wal_sync_mode = WalSyncMode::Background;
    cfg.storage.memtable_max_rows = 1_000_000;
    cfg
}

// 1. `:with` Set-Semantics Regression Test across Now (RAM & Disk, ungrouped & grouped) and `as_of` (compacted Parquet)
#[tokio::test]
async fn test_phase6b_with_set_semantics_now_and_as_of() {
    let dir = tempdir().unwrap();
    let mut schema = SchemaMap::new();
    schema.add_attribute(":order/dept", ValueType::String, false);
    schema.add_attribute(":order/total", ValueType::Int64, false);

    let db = MesoDb::open(dir.path().join("with_sem.db"), schema, fast_test_config()).unwrap();

    // Two distinct orders with identical total = 50 in the same department, split across two flushes for compaction.
    db.transact_at(
        vec![
            Fact {
                e: 1,
                ident: ":order/dept".into(),
                v: Value::String("eng".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
            Fact {
                e: 1,
                ident: ":order/total".into(),
                v: Value::Int64(50),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
        ],
        100,
    )
    .await
    .unwrap();

    db.transact_at(
        vec![
            Fact {
                e: 2,
                ident: ":order/dept".into(),
                v: Value::String("eng".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
            Fact {
                e: 2,
                ident: ":order/total".into(),
                v: Value::Int64(50),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
        ],
        110,
    )
    .await
    .unwrap();

    let q_ungrouped = "[:find (sum ?t) :where [?o :order/total ?t]]";
    let q_ungrouped_with = "[:find (sum ?t) :with ?o :where [?o :order/total ?t]]";
    let q_grouped = "[:find ?d (sum ?t) :where [?o :order/dept ?d] [?o :order/total ?t]]";
    let q_grouped_with =
        "[:find ?d (sum ?t) :with ?o :where [?o :order/dept ?d] [?o :order/total ?t]]";

    // A. Now mode (RAM overlay)
    assert_eq!(
        db.query_native(q_ungrouped).await.unwrap()[0]["sum_t"],
        Value::Int64(50)
    );
    assert_eq!(
        db.query_native(q_ungrouped_with).await.unwrap()[0]["sum_t"],
        Value::Int64(100)
    );
    assert_eq!(
        db.query_native(q_grouped).await.unwrap()[0]["sum_t"],
        Value::Int64(50)
    );
    assert_eq!(
        db.query_native(q_grouped_with).await.unwrap()[0]["sum_t"],
        Value::Int64(100)
    );

    // Flush batch 1, add a 3rd entity (later at vt=500) in batch 2, flush + compact -> compacted Parquet
    db.flush().await.unwrap();
    db.transact_at(
        vec![
            Fact {
                e: 3,
                ident: ":order/dept".into(),
                v: Value::String("eng".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(500),
            },
            Fact {
                e: 3,
                ident: ":order/total".into(),
                v: Value::Int64(75),
                op: true,
                cas_old_v: None,
                valid_time: Some(500),
            },
        ],
        500,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();
    db.compact().await.unwrap();
    assert_eq!(db.world_view().compacted_meta.len(), 1);

    // B. Now mode (flushed AEVT B+Tree on disk; orders 1,2=50 and order 3=75 -> 125 vs 175)
    assert_eq!(
        db.query_native(q_ungrouped).await.unwrap()[0]["sum_t"],
        Value::Int64(125)
    );
    assert_eq!(
        db.query_native(q_ungrouped_with).await.unwrap()[0]["sum_t"],
        Value::Int64(175)
    );
    assert_eq!(
        db.query_native(q_grouped).await.unwrap()[0]["sum_t"],
        Value::Int64(125)
    );
    assert_eq!(
        db.query_native(q_grouped_with).await.unwrap()[0]["sum_t"],
        Value::Int64(175)
    );

    // C. 1D `as_of` mode against compacted Parquet at vt=200 (only orders 1 & 2 active, both = 50)
    let as_of_200 = QueryOptions {
        as_of: Some(200),
        ..Default::default()
    };
    assert_eq!(
        db.query_native_with_options(q_ungrouped, as_of_200.clone())
            .await
            .unwrap()[0]["sum_t"],
        Value::Int64(50)
    );
    assert_eq!(
        db.query_native_with_options(q_ungrouped_with, as_of_200.clone())
            .await
            .unwrap()[0]["sum_t"],
        Value::Int64(100)
    );

    // D. Also verify 1D `as_of` with a live RAM shadow overriding entity 2 at vt=150 to 50 (re-shadow)
    db.transact_at(
        vec![Fact {
            e: 2,
            ident: ":order/total".into(),
            v: Value::Int64(50),
            op: true,
            cas_old_v: None,
            valid_time: Some(150),
        }],
        600,
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_native_with_options(q_ungrouped, as_of_200.clone())
            .await
            .unwrap()[0]["sum_t"],
        Value::Int64(50)
    );
    assert_eq!(
        db.query_native_with_options(q_ungrouped_with, as_of_200)
            .await
            .unwrap()[0]["sum_t"],
        Value::Int64(100)
    );

    db.shutdown().await.unwrap();
}

// 2. 2D `as_of_tx` Post-Compaction Regression Test (Spec §5.2)
#[tokio::test]
async fn test_phase6b_2d_as_of_tx_post_compaction_regression() {
    let dir = tempdir().unwrap();
    let mut schema = SchemaMap::new();
    schema.add_attribute(":emp/salary", ValueType::Int64, false);

    let db = MesoDb::open(dir.path().join("2d_tx.db"), schema, fast_test_config()).unwrap();

    let tx1 = db
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":emp/salary".into(),
                v: Value::Int64(90_000),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            }],
            100,
        )
        .await
        .unwrap();
    db.flush().await.unwrap();

    let _tx2 = db
        .transact_at(
            vec![Fact {
                e: 1,
                ident: ":emp/salary".into(),
                v: Value::Int64(125_000),
                op: true,
                cas_old_v: None,
                valid_time: Some(500),
            }],
            500,
        )
        .await
        .unwrap();
    db.flush().await.unwrap();
    db.compact().await.unwrap();

    assert_eq!(db.world_view().compacted_meta.len(), 1);
    assert!(db.world_view().volatile_meta.is_empty());

    let q = "[:find (sum ?s) :where [?e :emp/salary ?s]]";

    // 2D `as_of_tx`: at valid_time=600 as known at tx1, salary MUST be 90_000 (not 0 or 125_000).
    let res_tx1 = db
        .query_native_with_options(
            q,
            QueryOptions {
                as_of: Some(600),
                as_of_tx: Some(tx1.tx_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(res_tx1.len(), 1);
    assert_eq!(res_tx1[0]["sum_s"], Value::Int64(90_000));

    // 2D `as_of_tx_time`: at valid_time=600 as known at tx_time=100, salary MUST also be 90_000.
    let res_tt1 = db
        .query_native_with_options(
            q,
            QueryOptions {
                as_of: Some(600),
                as_of_tx_time: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(res_tt1.len(), 1);
    assert_eq!(res_tt1[0]["sum_s"], Value::Int64(90_000));

    // 1D `as_of` at vt=600 (latest tx) sees 125_000; at vt=200 sees 90_000.
    let res_1d_600 = db
        .query_native_with_options(
            q,
            QueryOptions {
                as_of: Some(600),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(res_1d_600[0]["sum_s"], Value::Int64(125_000));

    let res_1d_200 = db
        .query_native_with_options(
            q,
            QueryOptions {
                as_of: Some(200),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(res_1d_200[0]["sum_s"], Value::Int64(90_000));

    db.shutdown().await.unwrap();
}

// 3. Multi-Batch History Streamer Parity across Compacted (modern + legacy boundary synthesis) + Volatile + RAM
#[tokio::test]
async fn test_phase6b_multi_batch_history_streamer_parity() {
    let dir = tempdir().unwrap();

    // Part A: Full MesoDb parity across compacted (sidecar) + volatile + RAM
    let mut schema = SchemaMap::new();
    let a_val = schema
        .add_attribute(":metric/val", ValueType::Int64, false)
        .id;
    let db = MesoDb::open(dir.path().join("hist.db"), schema, fast_test_config()).unwrap();

    // Batch 1 -> flush
    db.transact_at(
        vec![
            Fact {
                e: 1,
                ident: ":metric/val".into(),
                v: Value::Int64(10),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
            Fact {
                e: 2,
                ident: ":metric/val".into(),
                v: Value::Int64(20),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            },
        ],
        100,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    // Batch 2 -> flush + compact (produces compacted + retraction sidecar)
    db.transact_at(
        vec![
            Fact {
                e: 1,
                ident: ":metric/val".into(),
                v: Value::Int64(15),
                op: true,
                cas_old_v: None,
                valid_time: Some(200),
            },
            Fact {
                e: 2,
                ident: ":metric/val".into(),
                v: Value::Int64(20),
                op: false,
                cas_old_v: None,
                valid_time: Some(200),
            },
        ],
        200,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();
    db.compact().await.unwrap();

    // Batch 3 -> flush (volatile Parquet)
    db.transact_at(
        vec![Fact {
            e: 3,
            ident: ":metric/val".into(),
            v: Value::Int64(30),
            op: true,
            cas_old_v: None,
            valid_time: Some(300),
        }],
        300,
    )
    .await
    .unwrap();
    db.flush().await.unwrap();

    // Batch 4 -> stays in RAM
    db.transact_at(
        vec![Fact {
            e: 1,
            ident: ":metric/val".into(),
            v: Value::Int64(25),
            op: true,
            cas_old_v: None,
            valid_time: Some(400),
        }],
        400,
    )
    .await
    .unwrap();

    let view = db.world_view();
    assert_eq!(view.compacted_meta.len(), 1);
    assert_eq!(view.volatile_meta.len(), 1);

    let general_rows = scan_temporal_cached(
        &view.compacted_meta,
        &view.volatile_meta,
        &view.ram_batches,
        &AHashSet::new(),
        &ScanFilter {
            attr_id: Some(a_val),
            history: true,
            ..Default::default()
        },
        Some(&ValueType::Int64),
    )
    .unwrap();
    let mut expected_tuples: Vec<(u64, i64, u64, bool)> = general_rows
        .iter()
        .map(|r| {
            let Value::Int64(v) = r.v else {
                panic!("expected i64");
            };
            (r.e, v, r.t, r.op)
        })
        .collect();
    expected_tuples.sort_unstable();
    expected_tuples.dedup();

    // Verify via full Datalog query (hits `try_history_stream_fast_path`)
    let hist_rows = db
        .history_native("[:find ?e ?v ?tx ?op :where [?e :metric/val ?v ?tx ?op]]")
        .await
        .unwrap();
    let mut actual_tuples: Vec<(u64, i64, u64, bool)> = hist_rows
        .into_iter()
        .map(|m| {
            let Value::Ref(e) = m["e"] else { panic!() };
            let Value::Int64(v) = m["v"] else { panic!() };
            let Value::Ref(tx) = m["tx"] else { panic!() };
            let Value::Boolean(op) = m["op"] else {
                panic!()
            };
            (e, v, tx, op)
        })
        .collect();
    actual_tuples.sort_unstable();
    assert_eq!(actual_tuples, expected_tuples);

    // Verify distinct count fast path (`Velocity Sentinel` pattern)
    let cnt_rows = db
        .history_native("[:find (count ?e) :where [?e :metric/val ?v _ true]]")
        .await
        .unwrap();
    assert_eq!(cnt_rows[0]["count_e"], Value::Int64(3));

    // Part B: Legacy compacted Parquet (no sidecar) with tiny `batch_size = 2` to force
    // cross-batch `PendingRetraction` synthesis on closed `[valid_from, valid_to)` intervals.
    let legacy_path = dir.path().join("legacy-compacted.parquet");
    {
        let mut mt = MemTable::new(6);
        // Entity 1: closed by next row at vf=200 (tx=2) right across batch boundary (row 1 -> row 2)!
        let mut d1 = Datom::assert(1, a_val, Value::Int64(100), 1, 100, 100);
        d1.valid_to = 200;
        mt.append(d1);
        let mut d2 = Datom::assert(1, a_val, Value::Int64(200), 2, 200, 200);
        d2.valid_to = 300; // closed at batch boundary (row 1 -> row 2) by explicit retraction (no next row at vf=300)
        mt.append(d2);
        // Entity 2: closed by next row at vf=150 (tx=4) across batch boundary (row 2 -> row 3)
        let mut d3 = Datom::assert(2, a_val, Value::Int64(500), 3, 100, 100);
        d3.valid_to = 150;
        mt.append(d3);
        let d4 = Datom::assert(2, a_val, Value::Int64(600), 4, 150, 150);
        mt.append(d4);
        let batch = mt.finish().unwrap();

        let file = File::create(&legacy_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    let legacy_cached = vec![CachedParquetFile::open(legacy_path).unwrap()];
    assert!(!legacy_cached[0].has_sidecar);

    let legacy_general = scan_temporal_cached(
        &legacy_cached,
        &[],
        &[],
        &AHashSet::new(),
        &ScanFilter {
            attr_id: Some(a_val),
            history: true,
            ..Default::default()
        },
        Some(&ValueType::Int64),
    )
    .unwrap();
    let mut legacy_expected: Vec<(u64, i64, u64, bool)> = legacy_general
        .iter()
        .map(|r| {
            let Value::Int64(v) = r.v else { panic!() };
            (r.e, v, r.t, r.op)
        })
        .collect();
    legacy_expected.sort_unstable();
    legacy_expected.dedup();

    // Stream with `batch_size = 2` so pending retractions cross Arrow batch boundaries!
    let req = HistoryStreamRequest {
        entity_id: None,
        attr_id: a_val,
        value_type: &ValueType::Int64,
        is_many: false,
        v_lit: None,
        tx_const: None,
        op_const: None,
        as_of_tx: None,
        as_of_tx_time: None,
        offset: 0,
        limit: usize::MAX,
        deadline: None,
        batch_size: 2,
    };
    let cols = stream_history_columns(
        &legacy_cached,
        &[],
        &[],
        &req,
        &[
            HistoryColSpec::Entity,
            HistoryColSpec::Value,
            HistoryColSpec::Tx,
            HistoryColSpec::Op,
        ],
        true,
    )
    .unwrap();
    let e_arr = cols[0].as_any().downcast_ref::<UInt64Array>().unwrap();
    let v_arr = cols[1].as_any().downcast_ref::<Int64Array>().unwrap();
    let t_arr = cols[2].as_any().downcast_ref::<UInt64Array>().unwrap();
    let op_arr = cols[3].as_any().downcast_ref::<BooleanArray>().unwrap();

    let mut legacy_actual: Vec<(u64, i64, u64, bool)> = (0..e_arr.len())
        .map(|i| {
            (
                e_arr.value(i),
                v_arr.value(i),
                t_arr.value(i),
                op_arr.value(i),
            )
        })
        .collect();
    legacy_actual.sort_unstable();
    assert_eq!(legacy_actual, legacy_expected);

    let distinct_e = count_history_distinct_u64(&legacy_cached, &[], &[], &req, false).unwrap();
    assert_eq!(distinct_e, 2);

    db.shutdown().await.unwrap();
}

// 4. Sorted `AEVT` Merge-Join Group-By Test (SSO strings, Overflow > 22B strings, RamOverlay updates/retractions, & FK Join)
#[tokio::test]
async fn test_phase6b_aevt_merge_join_group_by_sso_overflow_and_overlay() {
    let dir = tempdir().unwrap();
    let mut schema = SchemaMap::new();
    schema.add_attribute(":emp/dept", ValueType::String, false);
    schema.add_attribute(":emp/bonus", ValueType::Int64, false);
    schema.add_attribute(":user/age", ValueType::Int64, false);
    schema.add_attribute(":order/user", ValueType::Ref, false);
    schema.add_attribute(":order/amount", ValueType::Float64, false);

    let db = MesoDb::open(dir.path().join("groupby.db"), schema, fast_test_config()).unwrap();

    let sso_22 = "exact_22_byte_sso_dept".to_string();
    assert_eq!(sso_22.len(), 22);
    let overflow_dept = "overflow_department_name_strictly_over_22_bytes".to_string();
    assert!(overflow_dept.len() > 22);

    // Initial data -> flush to disk AEVT B+Tree
    db.transact(vec![
        // Entity 1: SSO ("eng"), bonus 100
        Fact {
            e: 1,
            ident: ":emp/dept".into(),
            v: Value::String("eng".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 1,
            ident: ":emp/bonus".into(),
            v: Value::Int64(100),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        // Entity 2: SSO (exact 22B), bonus 200
        Fact {
            e: 2,
            ident: ":emp/dept".into(),
            v: Value::String(sso_22.clone()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 2,
            ident: ":emp/bonus".into(),
            v: Value::Int64(200),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        // Entity 3: Overflow (> 22B), bonus 300
        Fact {
            e: 3,
            ident: ":emp/dept".into(),
            v: Value::String(overflow_dept.clone()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 3,
            ident: ":emp/bonus".into(),
            v: Value::Int64(300),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        // Entity 4: "doomed" group that will be retracted in RamOverlay
        Fact {
            e: 4,
            ident: ":emp/dept".into(),
            v: Value::String("doomed".into()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 4,
            ident: ":emp/bonus".into(),
            v: Value::Int64(999),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        // FK join data (users 100, 101; orders 200, 201, 202)
        Fact {
            e: 100,
            ident: ":user/age".into(),
            v: Value::Int64(30),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 101,
            ident: ":user/age".into(),
            v: Value::Int64(30),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 200,
            ident: ":order/user".into(),
            v: Value::Ref(100),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 200,
            ident: ":order/amount".into(),
            v: Value::Float64(25.0),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 201,
            ident: ":order/user".into(),
            v: Value::Ref(101),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 201,
            ident: ":order/amount".into(),
            v: Value::Float64(25.0),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .await
    .unwrap();
    db.flush().await.unwrap();

    // Live RamOverlay mutations (not flushed):
    // - Update entity 1 bonus 100 -> 150
    // - Retract entity 4 bonus ("doomed" group must disappear completely)
    // - Add entity 5 in overflow_dept with bonus 500 (merges with disk entity 3's overflow key!)
    // - Add entity 6 in sso_22 with bonus 200 (tests `:with` vs set-dedup on same value!)
    // - Add order 202 for user 100 with amount 15.0
    db.transact(vec![
        Fact {
            e: 1,
            ident: ":emp/bonus".into(),
            v: Value::Int64(150),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 4,
            ident: ":emp/bonus".into(),
            v: Value::Int64(999),
            op: false,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 5,
            ident: ":emp/dept".into(),
            v: Value::String(overflow_dept.clone()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 5,
            ident: ":emp/bonus".into(),
            v: Value::Int64(500),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 6,
            ident: ":emp/dept".into(),
            v: Value::String(sso_22.clone()),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 6,
            ident: ":emp/bonus".into(),
            v: Value::Int64(200),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 202,
            ident: ":order/user".into(),
            v: Value::Ref(100),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
        Fact {
            e: 202,
            ident: ":order/amount".into(),
            v: Value::Float64(15.0),
            op: true,
            cas_old_v: None,
            valid_time: None,
        },
    ])
    .await
    .unwrap();

    // A. Grouped sum/count/avg WITH `:with ?e` (preserves duplicate 200 in sso_22)
    let rows_with = db
        .query_native(
            "[:find ?d (sum ?b) (count ?b) (avg ?b)
                  :with ?e
                  :where [?e :emp/dept ?d] [?e :emp/bonus ?b]]",
        )
        .await
        .unwrap();
    assert_eq!(rows_with.len(), 3);
    let mut by_dept_with: AHashMap<String, (i64, i64, f64)> = AHashMap::new();
    for r in rows_with {
        let Value::String(d) = r["d"].clone() else {
            panic!();
        };
        let Value::Int64(s) = r["sum_b"] else {
            panic!()
        };
        let Value::Int64(c) = r["count_b"] else {
            panic!();
        };
        let Value::Float64(a) = r["avg_b"] else {
            panic!();
        };
        by_dept_with.insert(d, (s, c, a));
    }
    assert_eq!(by_dept_with["eng"], (150, 1, 150.0));
    assert_eq!(by_dept_with[&sso_22], (400, 2, 200.0));
    assert_eq!(by_dept_with[&overflow_dept], (800, 2, 400.0));
    assert!(!by_dept_with.contains_key("doomed"));

    // B. Grouped sum WITHOUT `:with ?e` (deduplicates identical (sso_22, 200) -> 200, count 1)
    let rows_dedup = db
        .query_native(
            "[:find ?d (sum ?b) (count ?b)
                  :where [?e :emp/dept ?d] [?e :emp/bonus ?b]]",
        )
        .await
        .unwrap();
    let mut by_dept_dedup: AHashMap<String, (i64, i64)> = AHashMap::new();
    for r in rows_dedup {
        let Value::String(d) = r["d"].clone() else {
            panic!();
        };
        let Value::Int64(s) = r["sum_b"] else {
            panic!()
        };
        let Value::Int64(c) = r["count_b"] else {
            panic!();
        };
        by_dept_dedup.insert(d, (s, c));
    }
    assert_eq!(by_dept_dedup["eng"], (150, 1));
    assert_eq!(by_dept_dedup[&sso_22], (200, 1));
    assert_eq!(by_dept_dedup[&overflow_dept], (800, 2));

    // C. 3-Attribute FK Join Group-By (matches `query.rs` Benchmark #2)
    // Orders for age 30: 25.0, 25.0, 15.0 -> without `:with ?o`: 40.0; with `:with ?o`: 65.0
    let fk_dedup = db
        .query_native(
            "[:find ?age (sum ?amount)
                  :where [?u :user/age ?age]
                         [?o :order/user ?u]
                         [?o :order/amount ?amount]]",
        )
        .await
        .unwrap();
    assert_eq!(fk_dedup.len(), 1);
    assert_eq!(fk_dedup[0]["age"], Value::Int64(30));
    assert_eq!(fk_dedup[0]["sum_amount"], Value::Float64(40.0));

    let fk_with = db
        .query_native(
            "[:find ?age (sum ?amount)
                  :with ?o
                  :where [?u :user/age ?age]
                         [?o :order/user ?u]
                         [?o :order/amount ?amount]]",
        )
        .await
        .unwrap();
    assert_eq!(fk_with.len(), 1);
    assert_eq!(fk_with[0]["age"], Value::Int64(30));
    assert_eq!(fk_with[0]["sum_amount"], Value::Float64(65.0));

    db.shutdown().await.unwrap();
}
