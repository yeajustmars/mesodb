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
