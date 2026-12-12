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
