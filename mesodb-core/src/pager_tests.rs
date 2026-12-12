// mesodb-core/src/pager_tests.rs

use super::*;
use crate::page::{CellValue, EavtKey, INLINE_SSO_CAP, MetaPage, TAG_INT64};
use bytemuck::Zeroable;
use tempfile::NamedTempFile;

#[test]
fn test_zero_copy_persistence_and_metapage_bounds_guard() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wp = WritePager::open(temp_file.path()).unwrap();

    // Reserve Pages 0 & 1 for dual metapages
    let mut meta = MetaPage::zeroed();
    wp.write_checked_page(0, &mut meta).unwrap();
    wp.write_checked_page(1, &mut meta).unwrap();

    // Write a valid NodePage<EavtKey> at Page 2 (FIRST_DATA_PAGE_ID)
    let mut node = NodePage::<EavtKey>::zeroed();
    node.header.page_type = PAGE_TYPE_NODE;
    node.header.is_leaf = 1;
    node.header.num_cells = 1;
    node.keys[0] = EavtKey::one(42, 99);

    let mut payload = [0u8; INLINE_SSO_CAP];
    payload[0..8].copy_from_slice(&35i64.to_le_bytes());
    node.values[0] = CellValue {
        type_tag: TAG_INT64,
        inline_len: 8,
        payload,
    };

    wp.write_checked_page(FIRST_DATA_PAGE_ID, &mut node)
        .unwrap();
    wp.flush().unwrap();

    let rp = ReadPager::open(wp.file()).unwrap();

    // ReadPager MUST reject Page 0, Page 1, and out-of-range page IDs
    assert!(matches!(
        rp.get_node::<EavtKey>(0),
        Err(MesoError::CorruptedData(_))
    ));
    assert!(matches!(
        rp.get_node::<EavtKey>(1),
        Err(MesoError::CorruptedData(_))
    ));
    assert!(matches!(
        rp.get_node::<EavtKey>(99),
        Err(MesoError::CorruptedData(_))
    ));

    // Valid zero-copy read at Page 2
    let recovered = rp.get_node::<EavtKey>(FIRST_DATA_PAGE_ID).unwrap();
    assert_eq!(recovered.header.is_leaf, 1);
    assert_eq!(recovered.header.num_cells, 1);
    assert_eq!(recovered.keys[0], EavtKey::one(42, 99));

    let age_bytes: [u8; 8] = [
        recovered.values[0].payload[0],
        recovered.values[0].payload[1],
        recovered.values[0].payload[2],
        recovered.values[0].payload[3],
        recovered.values[0].payload[4],
        recovered.values[0].payload[5],
        recovered.values[0].payload[6],
        recovered.values[0].payload[7],
    ];
    assert_eq!(i64::from_le_bytes(age_bytes), 35);
}
