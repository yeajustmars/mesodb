// mesodb-core/src/page_tests.rs

use super::*;

#[test]
fn test_all_4kb_page_struct_sizes_and_alignments() {
    assert_eq!(size_of::<MetaPage>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<EavtKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<AevtKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<AvetKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<NodePage<VaetKey>>(), PAGE_SIZE);
    assert_eq!(size_of::<OverflowPage>(), PAGE_SIZE);
    assert_eq!(size_of::<FreeListPage>(), PAGE_SIZE);

    assert_eq!(size_of::<PageHeader>(), 16);
    assert_eq!(size_of::<CellValue>(), 24);
    assert_eq!(size_of::<EavtKey>(), 32);
    assert_eq!(size_of::<AevtKey>(), 32);
    assert_eq!(size_of::<AvetKey>(), 32);
    assert_eq!(size_of::<VaetKey>(), 32);
}

#[test]
fn test_crc32_compute_and_verify() {
    let mut page = [0u8; PAGE_SIZE];
    page[4] = PAGE_TYPE_NODE;
    page[5] = 1;
    let crc = compute_page_crc(&page);
    page[0..4].copy_from_slice(&crc.to_le_bytes());

    assert!(verify_page_crc(&page).is_ok());

    // Flip 1 bit in payload
    page[128] ^= 0x01;
    assert!(matches!(
        verify_page_crc(&page),
        Err(MesoError::CorruptedData(_))
    ));
}

#[test]
fn test_i64_f64_and_decimal_sort_order() {
    assert!(encode_i64(-999_999) < encode_i64(-1));
    assert!(encode_i64(-1) < encode_i64(0));
    assert!(encode_i64(0) < encode_i64(1));
    assert!(encode_i64(1) < encode_i64(999_999));

    assert!(encode_f64(-999.99) < encode_f64(-0.01));
    assert!(encode_f64(-0.01) < encode_f64(0.0));
    assert_eq!(encode_f64(-0.0), encode_f64(0.0));
    assert!(encode_f64(0.0) < encode_f64(0.01));
    assert!(encode_f64(0.01) < encode_f64(999.99));

    let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan_b = f64::from_bits(0xfff8_0000_0000_0042);
    assert_eq!(encode_f64(nan_a), encode_f64(nan_b));

    assert_eq!(
        encode_decimal_sort_key(150, 2),
        encode_decimal_sort_key(15, 1)
    );
    assert!(encode_decimal_sort_key(-155, 2) < encode_decimal_sort_key(-15, 1));
    assert!(encode_decimal_sort_key(-15, 1) < encode_decimal_sort_key(0, 0));
    assert!(encode_decimal_sort_key(0, 0) < encode_decimal_sort_key(15, 1));
    assert!(encode_decimal_sort_key(15, 1) < encode_decimal_sort_key(155, 2));
}
