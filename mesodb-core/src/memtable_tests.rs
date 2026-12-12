// mesodb-core/src/memtable_tests.rs

use super::*;

#[test]
fn test_memtable_append_and_finish() {
    let mut memtable = MemTable::new(100);
    memtable.append(Datom::assert(
        1001,
        50,
        Value::String("Alice".to_string()),
        1,
        1000,
        1000,
    ));
    memtable.append(Datom::assert(1001, 51, Value::Int64(35), 2, 2000, 2000));
    memtable.append(Datom::assert(
        1001,
        52,
        Value::Keyword(":role/admin".into()),
        3,
        3000,
        3000,
    ));
    memtable.append(Datom::assert(
        1001,
        53,
        Value::decimal(150, 2),
        4,
        4000,
        4000,
    ));
    memtable.append(Datom::assert(
        1001,
        54,
        Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
        5,
        5000,
        5000,
    ));

    let batch = memtable.finish().expect("Failed to build RecordBatch");
    assert_eq!(batch.num_rows(), 5);
    assert_eq!(batch.num_columns(), 17);
}
