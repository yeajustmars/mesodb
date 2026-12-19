// mesodb-core/src/pager_tests.rs

use super::*;
use crate::page::{CellValue, EavtKey, INLINE_SSO_CAP, MetaPage, TAG_INT64};
use bytemuck::Zeroable;
use tempfile::NamedTempFile;

fn flip_single_bit(path: &Path, byte_offset: u64, bit_mask: u8) {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    f.seek(SeekFrom::Start(byte_offset)).unwrap();
    let mut b = [0u8; 1];
    f.read_exact(&mut b).unwrap();
    b[0] ^= bit_mask;
    f.seek(SeekFrom::Start(byte_offset)).unwrap();
    f.write_all(&b).unwrap();
    f.sync_all().unwrap();
}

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

#[test]
fn test_single_bit_flip_unverified_node_page_returns_corrupted_data() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wp = WritePager::open(temp_file.path()).unwrap();

    let mut meta = MetaPage::zeroed();
    wp.write_checked_page(0, &mut meta).unwrap();
    wp.write_checked_page(1, &mut meta).unwrap();

    let mut node = NodePage::<EavtKey>::zeroed();
    node.header.page_type = PAGE_TYPE_NODE;
    node.header.is_leaf = 1;
    node.header.num_cells = 1;
    node.keys[0] = EavtKey::one(7, 11);
    wp.write_checked_page(FIRST_DATA_PAGE_ID, &mut node)
        .unwrap();
    wp.flush().unwrap();

    // Flip 1 bit inside the unverified NodePage payload on disk
    let byte_offset = u64::from(FIRST_DATA_PAGE_ID) * (PAGE_SIZE as u64) + 64;
    flip_single_bit(temp_file.path(), byte_offset, 0x01);

    let rp = ReadPager::open(wp.file()).unwrap();
    assert!(!rp.is_page_verified(FIRST_DATA_PAGE_ID));

    assert!(matches!(
        rp.get_node::<EavtKey>(FIRST_DATA_PAGE_ID),
        Err(MesoError::CorruptedData(_))
    ));
    // Failed CRC must NEVER set the verified bit
    assert!(!rp.is_page_verified(FIRST_DATA_PAGE_ID));
    assert!(matches!(
        rp.get_node::<EavtKey>(FIRST_DATA_PAGE_ID),
        Err(MesoError::CorruptedData(_))
    ));
}

#[test]
fn test_single_bit_flip_unverified_overflow_page_returns_corrupted_data() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wp = WritePager::open(temp_file.path()).unwrap();

    let mut meta = MetaPage::zeroed();
    wp.write_checked_page(0, &mut meta).unwrap();
    wp.write_checked_page(1, &mut meta).unwrap();

    let mut ov = OverflowPage::zeroed();
    ov.page_type = PAGE_TYPE_OVERFLOW;
    ov.length = 16;
    ov.data[..16].copy_from_slice(b"0123456789abcdef");
    wp.write_checked_page(FIRST_DATA_PAGE_ID, &mut ov).unwrap();
    wp.flush().unwrap();

    // Flip 1 bit inside the unverified OverflowPage payload on disk
    let byte_offset = u64::from(FIRST_DATA_PAGE_ID) * (PAGE_SIZE as u64) + 20;
    flip_single_bit(temp_file.path(), byte_offset, 0x04);

    let rp = ReadPager::open(wp.file()).unwrap();
    assert!(!rp.is_page_verified(FIRST_DATA_PAGE_ID));
    assert!(matches!(
        rp.get_overflow(FIRST_DATA_PAGE_ID),
        Err(MesoError::CorruptedData(_))
    ));
    assert!(!rp.is_page_verified(FIRST_DATA_PAGE_ID));
}

#[test]
fn test_verified_page_bitset_shared_multi_word_and_structural_checks_unconditional() {
    let temp_file = NamedTempFile::new().unwrap();
    let mut wp = WritePager::open(temp_file.path()).unwrap();

    let mut meta = MetaPage::zeroed();
    wp.write_checked_page(0, &mut meta).unwrap();
    wp.write_checked_page(1, &mut meta).unwrap();

    let mut node2 = NodePage::<EavtKey>::zeroed();
    node2.header.page_type = PAGE_TYPE_NODE;
    node2.header.is_leaf = 1;
    node2.header.num_cells = 1;
    node2.keys[0] = EavtKey::one(1, 1);
    wp.write_checked_page(2, &mut node2).unwrap();

    let mut ov3 = OverflowPage::zeroed();
    ov3.page_type = PAGE_TYPE_OVERFLOW;
    ov3.length = 8;
    ov3.data[..8].copy_from_slice(b"overflow");
    wp.write_checked_page(3, &mut ov3).unwrap();

    // Write a valid NodePage in bitset word 1 (page_id >= 64)
    let high_page_id = 66u32;
    let mut node66 = NodePage::<EavtKey>::zeroed();
    node66.header.page_type = PAGE_TYPE_NODE;
    node66.header.is_leaf = 1;
    node66.header.num_cells = 1;
    node66.keys[0] = EavtKey::one(66, 1);
    wp.write_checked_page(high_page_id, &mut node66).unwrap();
    wp.flush().unwrap();

    let rp = ReadPager::open(wp.file()).unwrap();
    let rp_clone = rp.clone();

    assert_eq!(rp.num_pages, 67);
    assert_eq!(rp.verified_pages.len(), 2);
    assert!(!rp.is_page_verified(2));
    assert!(!rp.is_page_verified(3));
    assert!(!rp.is_page_verified(high_page_id));

    assert_eq!(
        rp.get_node::<EavtKey>(2).unwrap().keys[0],
        EavtKey::one(1, 1)
    );
    assert_eq!(&rp.get_overflow(3).unwrap().data[..8], b"overflow");
    assert_eq!(
        rp.get_node::<EavtKey>(high_page_id).unwrap().keys[0],
        EavtKey::one(66, 1)
    );

    // Verification bits are published and shared lock-free across cloned snapshots
    assert!(rp.is_page_verified(2));
    assert!(rp_clone.is_page_verified(2));
    assert!(rp.is_page_verified(3));
    assert!(rp_clone.is_page_verified(3));
    assert!(rp.is_page_verified(high_page_id));
    assert!(rp_clone.is_page_verified(high_page_id));

    // Structural type/bounds checks MUST remain unconditional even after CRC bit is set
    assert!(matches!(
        rp.get_overflow(2),
        Err(MesoError::CorruptedData(_))
    ));
    assert!(matches!(
        rp.get_node::<EavtKey>(3),
        Err(MesoError::CorruptedData(_))
    ));

    // A newly opened ReadPager generation starts with a fresh zeroed bitset
    let rp_fresh = ReadPager::open(wp.file()).unwrap();
    assert!(!rp_fresh.is_page_verified(2));
    assert!(!rp_fresh.is_page_verified(high_page_id));
}
