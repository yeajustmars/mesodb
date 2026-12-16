// mesodb-core/src/pull_tests.rs

use super::*;
use crate::{
    bitmap::BitmapStore,
    btree::{AevtIndex, AvetIndex, EavtIndex, VaetIndex},
    datom::Datom,
    memtable::MemTable,
    overlay::RamOverlay,
    schema::{SchemaTimeline, ValueType},
};
use arrow::array::Array;
use std::{path::PathBuf, sync::Arc};
use tempfile::tempdir;

use crate::ast::PullAttrSpec;

#[test]
fn test_pull_engine_all_types_cardinality_many_and_cycles() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();

    let mut schema = SchemaMap::new();
    let a_bool = schema
        .add_attribute(":person/active", ValueType::Boolean, false)
        .id;
    let a_int = schema
        .add_attribute(":person/age", ValueType::Int64, false)
        .id;
    let a_float = schema
        .add_attribute(":person/score", ValueType::Float64, false)
        .id;
    let a_nan = schema
        .add_attribute(":person/nan_metric", ValueType::Float64, false)
        .id;
    let a_str = schema
        .add_attribute(":person/bio", ValueType::String, false)
        .id;
    let a_ts = schema
        .add_attribute(":person/created_at", ValueType::Timestamp, false)
        .id;
    let a_uuid = schema
        .add_attribute(":person/uuid", ValueType::Uuid, false)
        .id;
    let a_kw = schema
        .add_attribute(":person/role", ValueType::Keyword, false)
        .id;
    let a_dec = schema
        .add_attribute(":person/balance", ValueType::Decimal, false)
        .id;
    let a_bytes = schema
        .add_attribute(":person/sig", ValueType::Bytes, false)
        .id;
    let a_tags = schema
        .add_attribute_with_cardinality(":person/tags", ValueType::String, false, Cardinality::Many)
        .id;
    let a_friend = schema
        .add_attribute(":person/best_friend", ValueType::Ref, false)
        .id;

    let mut eavt = EavtIndex::open(data_dir.join("eavt.idx")).unwrap();
    let aevt = AevtIndex::open(data_dir.join("aevt.idx")).unwrap();
    let avet = AvetIndex::open(data_dir.join("avet.idx")).unwrap();
    let vaet = VaetIndex::open(data_dir.join("vaet.idx")).unwrap();
    let bmp = BitmapStore::open(data_dir.join("bitmaps.idx")).unwrap();

    let uuid_bytes: [u8; 16] = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc,
        0xfe,
    ];

    // Entity 1: All 10 Value types + Cardinality::Many + self-referential cycle (1 -> 1)
    eavt.put_one(1, a_bool, &Value::Boolean(true)).unwrap();
    eavt.put_one(1, a_int, &Value::Int64(42)).unwrap();
    eavt.put_one(1, a_float, &Value::Float64(98.5)).unwrap();
    eavt.put_one(1, a_nan, &Value::Float64(f64::NAN)).unwrap();
    eavt.put_one(
        1,
        a_str,
        &Value::String("O'Reilly \"Rust\"\nLine2\t\\End".into()),
    )
    .unwrap();
    eavt.put_one(1, a_ts, &Value::Timestamp(0)).unwrap();
    eavt.put_one(1, a_uuid, &Value::Uuid(uuid_bytes)).unwrap();
    eavt.put_one(1, a_kw, &Value::Keyword(":role/admin".into()))
        .unwrap();
    eavt.put_one(1, a_dec, &Value::decimal(12345, 2)).unwrap();
    eavt.put_one(1, a_bytes, &Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]))
        .unwrap();
    eavt.put_many(1, a_tags, &Value::String("rust".into()))
        .unwrap();
    eavt.put_many(1, a_tags, &Value::String("datalog".into()))
        .unwrap();
    eavt.put_one(1, a_friend, &Value::Ref(1)).unwrap();
    eavt.flush().unwrap();

    let view = WorldView {
        ram_batches: Arc::new(Vec::new()),
        compacted_files: Arc::new(vec![PathBuf::from("__must_not_open__.parquet")]),
        volatile_files: Arc::new(Vec::new()),
        compacted_meta: Arc::new(Vec::new()),
        volatile_meta: Arc::new(Vec::new()),
        data_dir,
        schema: Arc::new(schema.clone()),
        timeline: Arc::new(SchemaTimeline::new()),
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
        csr_cache: parking_lot::RwLock::new(AHashMap::new()),
    };

    // Build a 70-level deep PullPattern on `:person/best_friend` to exercise MAX_PULL_DEPTH = 64
    let mut deep_pattern = PullPattern(vec![PullAttribute::Wildcard]);
    for _ in 0..70 {
        deep_pattern = PullPattern(vec![
            PullAttribute::Wildcard,
            PullAttribute::Map(
                PullAttrSpec::simple(":person/best_friend"),
                PullRecursion::SubPattern(deep_pattern),
            ),
        ]);
    }

    // 1. JSON Mode (validates escaping, NaN -> null, all 10 types, Cardinality::Many, and cycle depth cap)
    let json_engine = PullEngine::new(&view, &schema, &OutputFormat::Json, None, None);
    let json_arr = json_engine.execute_pull_sync(&[1], &deep_pattern).unwrap();
    assert_eq!(json_arr.len(), 1);

    let parsed: serde_json::Value = serde_json::from_str(json_arr.value(0)).unwrap();
    assert_eq!(parsed["person/active"], serde_json::json!(true));
    assert_eq!(parsed["person/age"], serde_json::json!(42));
    assert_eq!(parsed["person/score"], serde_json::json!(98.5));
    assert!(parsed["person/nan_metric"].is_null());
    assert_eq!(
        parsed["person/bio"],
        serde_json::json!("O'Reilly \"Rust\"\nLine2\t\\End")
    );
    assert_eq!(parsed["person/created_at"], serde_json::json!(0));
    assert_eq!(
        parsed["person/uuid"],
        serde_json::json!("01234567-89ab-cdef-1032-547698badcfe")
    );
    assert_eq!(parsed["person/role"], serde_json::json!(":role/admin"));
    assert_eq!(parsed["person/balance"], serde_json::json!("123.45"));
    assert_eq!(parsed["person/sig"], serde_json::json!("deadbeef"));
    let tags = parsed["person/tags"].as_array().unwrap();
    assert_eq!(tags.len(), 2);
    assert!(tags.contains(&serde_json::json!("rust")));
    assert!(tags.contains(&serde_json::json!("datalog")));

    // Verify nested self-friend expanded up to MAX_PULL_DEPTH and terminated cleanly with `{}`
    let mut cursor = &parsed;
    for _ in 0..(MAX_PULL_DEPTH - 1) {
        cursor = &cursor["person/best_friend"];
        assert_eq!(cursor["person/age"], serde_json::json!(42));
    }
    assert_eq!(cursor["person/best_friend"], serde_json::json!({}));

    // 2. EDN Mode
    let shallow_pattern = PullPattern(vec![
        PullAttribute::Wildcard,
        PullAttribute::Map(
            PullAttrSpec::simple(":person/best_friend"),
            PullRecursion::SubPattern(PullPattern(vec![PullAttribute::Simple(
                PullAttrSpec::simple(":person/age"),
            )])),
        ),
    ]);
    let edn_engine = PullEngine::new(&view, &schema, &OutputFormat::Edn, None, None);
    let edn_arr = edn_engine
        .execute_pull_sync(&[1], &shallow_pattern)
        .unwrap();
    let edn_str = edn_arr.value(0);
    assert!(edn_str.contains(":person/nan_metric nil"));
    assert!(edn_str.contains(":person/created_at #inst \"1970-01-01T00:00:00.000000Z\""));
    assert!(edn_str.contains(":person/uuid #uuid \"01234567-89ab-cdef-1032-547698badcfe\""));
    assert!(edn_str.contains(":person/role :role/admin"));
    assert!(edn_str.contains(":person/balance 123.45M"));
    assert!(edn_str.contains(":person/sig #bytes \"deadbeef\""));
    assert!(edn_str.contains(":person/best_friend {:person/age 42}"));

    // 3. OutputFormat::Arrow defaults to JSON; OutputFormat::Tabular errors cleanly
    let arrow_engine = PullEngine::new(&view, &schema, &OutputFormat::Arrow, None, None);
    assert!(
        arrow_engine
            .execute_pull_sync(&[1], &shallow_pattern)
            .is_ok()
    );

    let tab_engine = PullEngine::new(&view, &schema, &OutputFormat::Tabular, None, None);
    assert!(matches!(
        tab_engine.execute_pull_sync(&[1], &shallow_pattern),
        Err(MesoError::InvalidQuery(_))
    ));

    // 4. Time-Travel Mode (`as_of`) via TemporalScanner
    let mut mt = MemTable::new(2);
    mt.append(Datom::assert(1, a_int, Value::Int64(21), 1, 100, 100));
    mt.append(Datom::assert(1, a_int, Value::Int64(42), 2, 200, 200));
    let mut tt_view = view.clone();
    tt_view.compacted_files = Arc::new(Vec::new());
    tt_view.ram_batches = Arc::new(vec![(2, mt.finish().unwrap())]);

    let tt_engine = PullEngine::new(&tt_view, &schema, &OutputFormat::Json, Some(150), None);
    let tt_arr = tt_engine
        .execute_pull_sync(
            &[1],
            &PullPattern(vec![PullAttribute::Simple(PullAttrSpec::simple(
                ":person/age",
            ))]),
        )
        .unwrap();
    let tt_json: serde_json::Value = serde_json::from_str(tt_arr.value(0)).unwrap();
    assert_eq!(tt_json["person/age"], serde_json::json!(21));
}

fn parse_first_pull_pattern(q: &str) -> PullPattern {
    let ast = crate::parser::parse_query(q).expect("query should parse");
    match ast.find.into_iter().next().expect("find spec") {
        crate::ast::FindSpec::Pull(_, pat) => pat,
        other => panic!("Expected FindSpec::Pull, got {other:?}"),
    }
}

#[test]
fn test_pull_db_id_reverse_vaet_options_and_time_travel() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();

    let mut schema = SchemaMap::new();
    let a_name = schema
        .add_attribute(":emp/name", ValueType::String, false)
        .id;
    let a_role = schema
        .add_attribute(":emp/role", ValueType::String, false)
        .id;
    let a_mgr = schema
        .add_attribute(":emp/manager", ValueType::Ref, false)
        .id;
    let a_tags = schema
        .add_attribute_with_cardinality(":emp/tags", ValueType::String, false, Cardinality::Many)
        .id;

    let mut eavt = EavtIndex::open(data_dir.join("eavt.idx")).unwrap();
    let aevt = AevtIndex::open(data_dir.join("aevt.idx")).unwrap();
    let avet = AvetIndex::open(data_dir.join("avet.idx")).unwrap();
    let mut vaet = VaetIndex::open(data_dir.join("vaet.idx")).unwrap();
    let bmp = BitmapStore::open(data_dir.join("bitmaps.idx")).unwrap();

    // Manager 1; Reports 2 (Bob), 3 (Carol), 4 (Dave) on disk
    eavt.put_one(1, a_name, &Value::String("Alice".into()))
        .unwrap();
    eavt.put_many(1, a_tags, &Value::String("zeta".into()))
        .unwrap();
    eavt.put_many(1, a_tags, &Value::String("alpha".into()))
        .unwrap();
    eavt.put_many(1, a_tags, &Value::String("mid".into()))
        .unwrap();

    eavt.put_one(2, a_name, &Value::String("Bob".into()))
        .unwrap();
    eavt.put_one(2, a_mgr, &Value::Ref(1)).unwrap();
    vaet.put(1, a_mgr, 2, true).unwrap();

    eavt.put_one(3, a_name, &Value::String("Carol".into()))
        .unwrap();
    eavt.put_one(3, a_mgr, &Value::Ref(1)).unwrap();
    vaet.put(1, a_mgr, 3, true).unwrap();

    eavt.put_one(4, a_name, &Value::String("Dave".into()))
        .unwrap();
    eavt.put_one(4, a_mgr, &Value::Ref(1)).unwrap();
    vaet.put(1, a_mgr, 4, true).unwrap();

    eavt.flush().unwrap();
    vaet.flush().unwrap();

    // Reassign Dave (4) in RamOverlay away from Alice (1) -> must be hidden by now_get_reverse_refs
    let mut ram_mt = MemTable::new(2);
    ram_mt.append(Datom::retract(4, a_mgr, Value::Ref(1), 2, 200, 200));
    ram_mt.append(Datom::assert(4, a_mgr, Value::Ref(2), 2, 200, 200));
    let ram_batch = ram_mt.finish().unwrap();
    let mut overlay = RamOverlay::new();
    overlay.apply_batch(&ram_batch, &schema, 200).unwrap();

    let view = WorldView {
        ram_batches: Arc::new(Vec::new()),
        // Sentinel path proves Now mode NEVER touches Parquet (zero full scans)
        compacted_files: Arc::new(vec![PathBuf::from("__must_not_open__.parquet")]),
        volatile_files: Arc::new(Vec::new()),
        compacted_meta: Arc::new(Vec::new()),
        volatile_meta: Arc::new(Vec::new()),
        data_dir,
        schema: Arc::new(schema.clone()),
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
        csr_cache: parking_lot::RwLock::new(AHashMap::new()),
    };

    // 1. :db/id, :as (keyword & string), :default (scalar & vector), :limit, reverse ref simple & map
    let pat = parse_first_pull_pattern(
        r#"[:find (pull ?e [:db/id
                            [:emp/name :as :full-name]
                            [:emp/role :as "job title" :default "IC"]
                            [:emp/tags :limit 2]
                            [:emp/_manager :as :report-ids]
                            {[:emp/_manager :as :reports :limit 1] [:db/id :emp/name]}])
            :where [?e :emp/name ?n]]"#,
    );

    let json_engine = PullEngine::new(&view, &schema, &OutputFormat::Json, None, None);
    let json_arr = json_engine.execute_pull_sync(&[1], &pat).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(json_arr.value(0)).unwrap();

    assert_eq!(parsed["db/id"], serde_json::json!(1));
    assert_eq!(parsed["full-name"], serde_json::json!("Alice"));
    assert_eq!(parsed["job title"], serde_json::json!("IC"));
    assert_eq!(parsed["emp/tags"], serde_json::json!(["alpha", "mid"]));
    assert_eq!(parsed["report-ids"], serde_json::json!([2, 3]));
    assert_eq!(
        parsed["reports"],
        serde_json::json!([{"db/id": 2, "emp/name": "Bob"}])
    );

    // 2. EDN output preserves string aliases with spaces & keyword keys
    let edn_engine = PullEngine::new(&view, &schema, &OutputFormat::Edn, None, None);
    let edn_arr = edn_engine.execute_pull_sync(&[1], &pat).unwrap();
    let edn_str = edn_arr.value(0);
    assert!(edn_str.contains(":db/id 1"));
    assert!(edn_str.contains(":full-name \"Alice\""));
    assert!(edn_str.contains("\"job title\" \"IC\""));
    assert!(edn_str.contains(":report-ids [2 3]"));
    assert!(edn_str.contains(":reports [{:db/id 2, :emp/name \"Bob\"}]"));

    // 3. Reverse ref on a non-Ref attribute errors cleanly
    let bad_rev =
        parse_first_pull_pattern(r#"[:find (pull ?e [:emp/_name]) :where [?e :emp/name ?n]]"#);
    assert!(matches!(
        json_engine.execute_pull_sync(&[1], &bad_rev),
        Err(MesoError::InvalidQuery(_))
    ));

    // 4. Time-travel reverse navigation via TemporalScanner
    let mut tt_mt = MemTable::new(6);
    tt_mt.append(Datom::assert(
        1,
        a_name,
        Value::String("Alice".into()),
        1,
        100,
        100,
    ));
    tt_mt.append(Datom::assert(
        2,
        a_name,
        Value::String("Bob".into()),
        1,
        100,
        100,
    ));
    tt_mt.append(Datom::assert(2, a_mgr, Value::Ref(1), 1, 100, 100));
    tt_mt.append(Datom::assert(
        3,
        a_name,
        Value::String("Carol".into()),
        1,
        100,
        100,
    ));
    tt_mt.append(Datom::assert(3, a_mgr, Value::Ref(1), 1, 100, 100));
    tt_mt.append(Datom::retract(3, a_mgr, Value::Ref(1), 2, 200, 200));

    let mut tt_view = view.clone();
    tt_view.compacted_files = Arc::new(Vec::new());
    tt_view.ram_batches = Arc::new(vec![(2, tt_mt.finish().unwrap())]);

    let rev_pat = parse_first_pull_pattern(
        r#"[:find (pull ?e [:db/id {:emp/_manager [:emp/name]}]) :where [?e :emp/name ?n]]"#,
    );

    let tt_t150 = PullEngine::new(&tt_view, &schema, &OutputFormat::Json, Some(150), None);
    let r150: serde_json::Value =
        serde_json::from_str(tt_t150.execute_pull_sync(&[1], &rev_pat).unwrap().value(0)).unwrap();
    assert_eq!(
        r150["emp/_manager"],
        serde_json::json!([{"emp/name": "Bob"}, {"emp/name": "Carol"}])
    );

    let tt_t250 = PullEngine::new(&tt_view, &schema, &OutputFormat::Json, Some(250), None);
    let r250: serde_json::Value =
        serde_json::from_str(tt_t250.execute_pull_sync(&[1], &rev_pat).unwrap().value(0)).unwrap();
    assert_eq!(
        r250["emp/_manager"],
        serde_json::json!([{"emp/name": "Bob"}])
    );

    // Silence unused variable warning for `a_role`
    assert!(a_role > 0);
}

#[test]
fn test_pull_component_auto_expansion_and_recursion() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();

    let mut schema = SchemaMap::new();
    let a_name = schema
        .add_attribute(":node/name", ValueType::String, false)
        .id;
    let a_parent = schema
        .add_attribute(":node/parent", ValueType::Ref, false)
        .id;
    let a_links = schema
        .add_attribute_with_cardinality(":node/links", ValueType::Ref, false, Cardinality::Many)
        .id;
    let a_items = schema
        .add_attribute_full(
            ":order/items",
            ValueType::Ref,
            crate::schema::UniqueMode::None,
            Cardinality::Many,
            true,
            false,
        )
        .id;
    let a_meta = schema
        .add_attribute_full(
            ":item/meta",
            ValueType::Ref,
            crate::schema::UniqueMode::None,
            Cardinality::One,
            true,
            false,
        )
        .id;
    let a_owner = schema
        .add_attribute(":order/owner", ValueType::Ref, false)
        .id;

    let mut eavt = EavtIndex::open(data_dir.join("eavt.idx")).unwrap();
    let aevt = AevtIndex::open(data_dir.join("aevt.idx")).unwrap();
    let avet = AvetIndex::open(data_dir.join("avet.idx")).unwrap();
    let vaet = VaetIndex::open(data_dir.join("vaet.idx")).unwrap();
    let bmp = BitmapStore::open(data_dir.join("bitmaps.idx")).unwrap();

    // 1. Component hierarchy with a nested component cycle:
    // Order 10 -> items [11, 12], owner 99 (non-component)
    // Item 11 -> meta 13; Meta 13 -> meta 11 (component cycle!)
    eavt.put_one(10, a_name, &Value::String("Order10".into()))
        .unwrap();
    eavt.put_one(10, a_owner, &Value::Ref(99)).unwrap();
    eavt.put_many(10, a_items, &Value::Ref(11)).unwrap();
    eavt.put_many(10, a_items, &Value::Ref(12)).unwrap();
    eavt.put_one(11, a_name, &Value::String("Item11".into()))
        .unwrap();
    eavt.put_one(11, a_meta, &Value::Ref(13)).unwrap();
    eavt.put_one(12, a_name, &Value::String("Item12".into()))
        .unwrap();
    eavt.put_one(13, a_name, &Value::String("Meta13".into()))
        .unwrap();
    eavt.put_one(13, a_meta, &Value::Ref(11)).unwrap();
    eavt.put_one(99, a_name, &Value::String("Customer99".into()))
        .unwrap();

    // 2. Linear chain: 1 -> 2 -> 3 -> 4
    eavt.put_one(1, a_name, &Value::String("n1".into()))
        .unwrap();
    eavt.put_one(1, a_parent, &Value::Ref(2)).unwrap();
    eavt.put_one(2, a_name, &Value::String("n2".into()))
        .unwrap();
    eavt.put_one(2, a_parent, &Value::Ref(3)).unwrap();
    eavt.put_one(3, a_name, &Value::String("n3".into()))
        .unwrap();
    eavt.put_one(3, a_parent, &Value::Ref(4)).unwrap();
    eavt.put_one(4, a_name, &Value::String("n4".into()))
        .unwrap();

    // 3. Cycle: 20 -> 21 -> 20
    eavt.put_one(20, a_name, &Value::String("c20".into()))
        .unwrap();
    eavt.put_one(20, a_parent, &Value::Ref(21)).unwrap();
    eavt.put_one(21, a_name, &Value::String("c21".into()))
        .unwrap();
    eavt.put_one(21, a_parent, &Value::Ref(20)).unwrap();

    // 4. Diamond DAG: 30 -> [31, 32], 31 -> [33], 32 -> [33]
    eavt.put_one(30, a_name, &Value::String("d30".into()))
        .unwrap();
    eavt.put_many(30, a_links, &Value::Ref(31)).unwrap();
    eavt.put_many(30, a_links, &Value::Ref(32)).unwrap();
    eavt.put_one(31, a_name, &Value::String("d31".into()))
        .unwrap();
    eavt.put_many(31, a_links, &Value::Ref(33)).unwrap();
    eavt.put_one(32, a_name, &Value::String("d32".into()))
        .unwrap();
    eavt.put_many(32, a_links, &Value::Ref(33)).unwrap();
    eavt.put_one(33, a_name, &Value::String("d33".into()))
        .unwrap();

    eavt.flush().unwrap();

    let view = WorldView {
        ram_batches: Arc::new(Vec::new()),
        compacted_files: Arc::new(Vec::new()),
        volatile_files: Arc::new(Vec::new()),
        compacted_meta: Arc::new(Vec::new()),
        volatile_meta: Arc::new(Vec::new()),
        data_dir,
        schema: Arc::new(schema.clone()),
        timeline: Arc::new(SchemaTimeline::new()),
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
        csr_cache: parking_lot::RwLock::new(AHashMap::new()),
    };

    let engine = PullEngine::new(&view, &schema, &OutputFormat::Json, None, None);

    // Test A: `[*]` auto-expands `:order/items` & `:item/meta`, terminates component cycle with `{"db/id": 11}`,
    // and leaves non-component `:order/owner` as bare integer `99`.
    let star_pat = parse_first_pull_pattern(r#"[:find (pull ?e [*]) :where [?e :node/name ?n]]"#);
    let comp_json: serde_json::Value =
        serde_json::from_str(engine.execute_pull_sync(&[10], &star_pat).unwrap().value(0)).unwrap();
    assert_eq!(comp_json["db/id"], serde_json::json!(10));
    assert_eq!(comp_json["order/owner"], serde_json::json!(99));
    assert_eq!(
        comp_json["order/items"],
        serde_json::json!([
            {
                "db/id": 11,
                "node/name": "Item11",
                "item/meta": {
                    "db/id": 13,
                    "node/name": "Meta13",
                    "item/meta": {"db/id": 11}
                }
            },
            {
                "db/id": 12,
                "node/name": "Item12"
            }
        ])
    );

    // Test B: Bounded(2) stops at depth 0 emitting `{"db/id": 4}`
    let bounded_2 = parse_first_pull_pattern(
        r#"[:find (pull ?e [:node/name {:node/parent 2}]) :where [?e :node/name ?n]]"#,
    );
    let b2: serde_json::Value =
        serde_json::from_str(engine.execute_pull_sync(&[1], &bounded_2).unwrap().value(0)).unwrap();
    assert_eq!(
        b2,
        serde_json::json!({
            "node/name": "n1",
            "node/parent": {
                "node/name": "n2",
                "node/parent": {
                    "node/name": "n3",
                    "node/parent": {"db/id": 4}
                }
            }
        })
    );

    // Test C: Bounded(0) immediately stops with `{"db/id": 2}`
    let bounded_0 = parse_first_pull_pattern(
        r#"[:find (pull ?e [:node/name {:node/parent 0}]) :where [?e :node/name ?n]]"#,
    );
    let b0: serde_json::Value =
        serde_json::from_str(engine.execute_pull_sync(&[1], &bounded_0).unwrap().value(0)).unwrap();
    assert_eq!(
        b0,
        serde_json::json!({"node/name": "n1", "node/parent": {"db/id": 2}})
    );

    // Test D: Unbounded `...` terminates cycles cleanly with `{"db/id": 20}`
    let unbounded = parse_first_pull_pattern(
        r#"[:find (pull ?e [:db/id :node/name {:node/parent ...}]) :where [?e :node/name ?n]]"#,
    );
    let cyc: serde_json::Value = serde_json::from_str(
        engine
            .execute_pull_sync(&[20], &unbounded)
            .unwrap()
            .value(0),
    )
    .unwrap();
    assert_eq!(
        cyc,
        serde_json::json!({
            "db/id": 20,
            "node/name": "c20",
            "node/parent": {
                "db/id": 21,
                "node/name": "c21",
                "node/parent": {"db/id": 20}
            }
        })
    );

    // Test E: Unbounded `...` expands diamond DAGs completely on both branches
    let dag_pat = parse_first_pull_pattern(
        r#"[:find (pull ?e [:node/name {:node/links ...}]) :where [?e :node/name ?n]]"#,
    );
    let dag: serde_json::Value =
        serde_json::from_str(engine.execute_pull_sync(&[30], &dag_pat).unwrap().value(0)).unwrap();
    assert_eq!(
        dag,
        serde_json::json!({
            "node/name": "d30",
            "node/links": [
                {"node/name": "d31", "node/links": [{"node/name": "d33"}]},
                {"node/name": "d32", "node/links": [{"node/name": "d33"}]}
            ]
        })
    );
}

#[test]
fn test_pull_db_id_json_and_edn_parity() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();

    let mut schema = SchemaMap::new();
    let a_name = schema
        .add_attribute(":node/name", ValueType::String, false)
        .id;
    let a_parent = schema
        .add_attribute(":node/parent", ValueType::Ref, false)
        .id;

    let mut eavt = EavtIndex::open(data_dir.join("eavt.idx")).unwrap();
    let aevt = AevtIndex::open(data_dir.join("aevt.idx")).unwrap();
    let avet = AvetIndex::open(data_dir.join("avet.idx")).unwrap();
    let vaet = VaetIndex::open(data_dir.join("vaet.idx")).unwrap();
    let bmp = BitmapStore::open(data_dir.join("bitmaps.idx")).unwrap();

    eavt.put_one(1, a_name, &Value::String("Root".into()))
        .unwrap();
    eavt.put_one(1, a_parent, &Value::Ref(2)).unwrap();
    eavt.put_one(2, a_name, &Value::String("Child".into()))
        .unwrap();
    eavt.put_one(2, a_parent, &Value::Ref(1)).unwrap();
    eavt.flush().unwrap();

    let view = WorldView {
        ram_batches: Arc::new(Vec::new()),
        compacted_files: Arc::new(Vec::new()),
        volatile_files: Arc::new(Vec::new()),
        compacted_meta: Arc::new(Vec::new()),
        volatile_meta: Arc::new(Vec::new()),
        data_dir,
        schema: Arc::new(schema.clone()),
        timeline: Arc::new(SchemaTimeline::new()),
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
        csr_cache: parking_lot::RwLock::new(AHashMap::new()),
    };

    let json_engine = PullEngine::new(&view, &schema, &OutputFormat::Json, None, None);
    let edn_engine = PullEngine::new(&view, &schema, &OutputFormat::Edn, None, None);

    // 1. Wildcard `[*]` emits `"db/id"` (JSON) and `:db/id` (EDN)
    let star = parse_first_pull_pattern(r#"[:find (pull ?e [*]) :where [?e :node/name ?n]]"#);
    let star_json: serde_json::Value =
        serde_json::from_str(json_engine.execute_pull_sync(&[1], &star).unwrap().value(0)).unwrap();
    assert_eq!(
        star_json,
        serde_json::json!({"db/id": 1, "node/name": "Root", "node/parent": 2})
    );
    assert_eq!(
        edn_engine.execute_pull_sync(&[1], &star).unwrap().value(0),
        r#"{:db/id 1, :node/name "Root", :node/parent 2}"#
    );

    // 2. Non-existent entity with `[*]` and explicit `[:db/id]`
    let explicit_id =
        parse_first_pull_pattern(r#"[:find (pull ?e [:db/id]) :where [?e :node/name ?n]]"#);
    for pat in [&star, &explicit_id] {
        let j: serde_json::Value =
            serde_json::from_str(json_engine.execute_pull_sync(&[999], pat).unwrap().value(0))
                .unwrap();
        assert_eq!(j, serde_json::json!({"db/id": 999}));
        assert_eq!(
            edn_engine.execute_pull_sync(&[999], pat).unwrap().value(0),
            "{:db/id 999}"
        );
    }

    // 3. Aliased `:db/id` (keyword and string aliases) in JSON & EDN
    let aliased_kw = parse_first_pull_pattern(
        r#"[:find (pull ?e [[:db/id :as :id] :node/name]) :where [?e :node/name ?n]]"#,
    );
    let kw_json: serde_json::Value = serde_json::from_str(
        json_engine
            .execute_pull_sync(&[1], &aliased_kw)
            .unwrap()
            .value(0),
    )
    .unwrap();
    assert_eq!(kw_json, serde_json::json!({"id": 1, "node/name": "Root"}));
    assert_eq!(
        edn_engine
            .execute_pull_sync(&[1], &aliased_kw)
            .unwrap()
            .value(0),
        r#"{:id 1, :node/name "Root"}"#
    );

    let aliased_str = parse_first_pull_pattern(
        r#"[:find (pull ?e [[:db/id :as "entity_id"] :node/name]) :where [?e :node/name ?n]]"#,
    );
    let str_json: serde_json::Value = serde_json::from_str(
        json_engine
            .execute_pull_sync(&[1], &aliased_str)
            .unwrap()
            .value(0),
    )
    .unwrap();
    assert_eq!(
        str_json,
        serde_json::json!({"entity_id": 1, "node/name": "Root"})
    );
    assert_eq!(
        edn_engine
            .execute_pull_sync(&[1], &aliased_str)
            .unwrap()
            .value(0),
        r#"{:node/name "Root", "entity_id" 1}"#
    );

    // 4. Recursion stubs (`Bounded(0)` and `Unbounded` cycle) in EDN mode
    let bounded_0 = parse_first_pull_pattern(
        r#"[:find (pull ?e [:node/name {:node/parent 0}]) :where [?e :node/name ?n]]"#,
    );
    assert_eq!(
        edn_engine
            .execute_pull_sync(&[1], &bounded_0)
            .unwrap()
            .value(0),
        r#"{:node/name "Root", :node/parent {:db/id 2}}"#
    );

    let unbounded = parse_first_pull_pattern(
        r#"[:find (pull ?e [:db/id :node/name {:node/parent ...}]) :where [?e :node/name ?n]]"#,
    );
    assert_eq!(
        edn_engine
            .execute_pull_sync(&[1], &unbounded)
            .unwrap()
            .value(0),
        r#"{:db/id 1, :node/name "Root", :node/parent {:db/id 2, :node/name "Child", :node/parent {:db/id 1}}}"#
    );
}
