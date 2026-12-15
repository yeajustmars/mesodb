// mesodb-core/src/planner_tests.rs

use super::*;
use crate::{
    bitmap::BitmapStore,
    btree::{AevtIndex, AvetIndex, EavtIndex, VaetIndex},
    formatter,
    overlay::RamOverlay,
    parser,
    schema::SchemaTimeline,
};
use arrow::array::{Array, Int64Array, StringArray};
use std::{collections::BTreeSet, path::PathBuf};
use tempfile::tempdir;

struct TestFixture {
    _dir: tempfile::TempDir,
    view: WorldView,
}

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
