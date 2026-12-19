// mesodb-core/src/page.rs

//! On-disk 4 KiB (`PAGE_SIZE`) binary page layouts, `CRC32` checksumming, and sort-key encodings.
//!
//! # On-Disk Layout Invariants
//! - Every page is exactly `4096` bytes with a leading 4-byte little-endian `CRC32` over bytes `4..4096`.
//! - Pages `0` and `1` are permanently reserved for dual ping-pong `MetaPage`s; all data, overflow,
//!   and freelist pages start at `FIRST_DATA_PAGE_ID` (`2`).
//! - All page structs are `#[repr(C)]`, `bytemuck::Pod`, and `bytemuck::Zeroable` with compile-time
//!   `size_of`, `align_of`, and `offset_of!` assertions guaranteeing zero implicit padding.
//! - `BTreeKey` enforces a uniform 32-byte, 8-byte-aligned key layout so `NodePage` holds exactly
//!   `NODE_CELLS` (`72`) keys and 24-byte `CellValue`s with 22-byte inline Small String Optimization (`SSO`).

use std::mem::{align_of, offset_of, size_of};

use bytemuck::{Pod, Zeroable};

use crate::{
    bitmap::hash_value,
    error::MesoError,
    types::{AttributeId, EntityId, Value, canonicalize_f64, normalize_decimal},
};

#[cfg(test)]
#[path = "tests/page_tests.rs"]
mod tests;

/// Fixed 4 KiB page size shared by all `B+Tree` files.
pub const PAGE_SIZE: usize = 4096;

// --- Page Types & Reserved Page IDs ---

pub const PAGE_TYPE_NODE: u8 = 1;
pub const PAGE_TYPE_OVERFLOW: u8 = 2;
pub const PAGE_TYPE_FREELIST: u8 = 3;
pub const PAGE_TYPE_META: u8 = 4;
///// First allocatable data page ID; pages `0` and `1` are reserved for dual [`MetaPage`] slots.
pub const FIRST_DATA_PAGE_ID: u32 = 2; // Pages 0 & 1 are permanently reserved for dual metapages

// ==============================================================================
// 1.1 MetaPage (Pages 0 and 1 — 4096 bytes, align(8), zero implicit padding)
// ==============================================================================

pub const BTREE_MAGIC: [u8; 8] = *b"MESOBTR\0";
pub const BTREE_VERSION: u32 = 2;
pub const METAPAGE_INLINE_FREE_CAP: usize = 1014;

/// Dual ping-pong superblock stored at pages `0` and `1` (`4096` bytes, 8-byte aligned).
///
/// Commits alternate between slots `tx_gen % 2` after fsyncing data pages; recovery selects the
/// `CRC32`-valid metapage with the highest monotonic `tx_gen`. Holds up to
/// [`METAPAGE_INLINE_FREE_CAP`] (`1014`) free page IDs inline before spilling to a [`FreeListPage`] chain.
#[repr(C, align(8))]
#[derive(Copy, Clone)]
pub struct MetaPage {
    pub crc32: u32,                                   // 0..4
    pub magic: [u8; 8],                               // 4..12
    pub version: u32,                                 // 12..16
    pub tx_gen: u64,                                  // 16..24 (monotonic commit generation)
    pub root_page_id: u32,                            // 24..28
    pub next_page_id: u32,                            // 28..32
    pub inline_free_count: u32,                       // 32..36
    pub freelist_chain_head: u32,                     // 36..40
    pub inline_free: [u32; METAPAGE_INLINE_FREE_CAP], // 40..4096 (4056 bytes)
}

// SAFETY: MetaPage is #[repr(C, align(8))] with only integer/byte-array fields and zero uninitialized padding (verified by size/offset assertions below).
unsafe impl Zeroable for MetaPage {}
// SAFETY: MetaPage has no padding bytes, no invalid bit patterns, and is Copy + 'static.
unsafe impl Pod for MetaPage {}

const _: () = assert!(size_of::<MetaPage>() == PAGE_SIZE);
const _: () = assert!(align_of::<MetaPage>() == 8);
const _: () = assert!(offset_of!(MetaPage, crc32) == 0);
const _: () = assert!(offset_of!(MetaPage, magic) == 4);
const _: () = assert!(offset_of!(MetaPage, version) == 12);
const _: () = assert!(offset_of!(MetaPage, tx_gen) == 16);
const _: () = assert!(offset_of!(MetaPage, root_page_id) == 24);
const _: () = assert!(offset_of!(MetaPage, next_page_id) == 28);
const _: () = assert!(offset_of!(MetaPage, inline_free_count) == 32);
const _: () = assert!(offset_of!(MetaPage, freelist_chain_head) == 36);
const _: () = assert!(offset_of!(MetaPage, inline_free) == 40);

// ==============================================================================
// 1.2 PageHeader (16 bytes)
// ==============================================================================

/// 16-byte header at the start of every [`NodePage`].
///
/// Readers must validate `page_type == PAGE_TYPE_NODE`, `is_leaf <= 1`, and
/// `num_cells <= NODE_CELLS` before indexing into `keys` or `values`.
#[repr(C)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct PageHeader {
    pub crc32: u32,         // 0..4
    pub page_type: u8,      // 4..5 (PAGE_TYPE_NODE)
    pub is_leaf: u8,        // 5..6 (1 = leaf, 0 = internal)
    pub num_cells: u16,     // 6..8 (MUST be validated <= NODE_CELLS)
    pub right_sibling: u32, // 8..12 (0 = none)
    pub _pad: u32,          // 12..16
}

const _: () = assert!(size_of::<PageHeader>() == 16);
const _: () = assert!(offset_of!(PageHeader, crc32) == 0);
const _: () = assert!(offset_of!(PageHeader, page_type) == 4);
const _: () = assert!(offset_of!(PageHeader, is_leaf) == 5);
const _: () = assert!(offset_of!(PageHeader, num_cells) == 6);
const _: () = assert!(offset_of!(PageHeader, right_sibling) == 8);
const _: () = assert!(offset_of!(PageHeader, _pad) == 12);

// ==============================================================================
// 1.3 CellValue with Inline SSO (24 bytes, align(1), zero implicit padding)
// ==============================================================================

pub const INLINE_SSO_CAP: usize = 22;
pub const INLINE_LEN_OVERFLOW: u8 = 0xFF;

pub const TAG_BOOL: u8 = 0;
pub const TAG_INT64: u8 = 1;
pub const TAG_FLOAT64: u8 = 2;
pub const TAG_STRING: u8 = 3;
pub const TAG_REF: u8 = 4;
pub const TAG_TIMESTAMP: u8 = 5;
pub const TAG_UUID: u8 = 6;
pub const TAG_KEYWORD: u8 = 7;
pub const TAG_DECIMAL: u8 = 8;
pub const TAG_BYTES: u8 = 9;
pub const TAG_UNIT: u8 = 10; // For marker-only indexes (e.g., VAET)
pub const TAG_TOMBSTONE: u8 = 254;
pub const TAG_CHILD_PTR: u8 = 255;

/// 24-byte fixed-width cell stored in [`NodePage::values`] with 22-byte inline `SSO`.
///
/// - `inline_len <= INLINE_SSO_CAP` (`22`): payload bytes live inline in `payload[..inline_len]`.
/// - `inline_len == INLINE_LEN_OVERFLOW` (`0xFF`): `payload[0..4]` holds `first_page_id` and
///   `payload[4..8]` holds total byte length for a chained [`OverflowPage`] sequence.
/// - `type_tag == TAG_TOMBSTONE` marks logical deletions; `TAG_CHILD_PTR` stores a 4-byte child `page_id`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct CellValue {
    pub type_tag: u8,                  // 0..1
    pub inline_len: u8,                // 1..2 (0..=22 inline, 0xFF = overflow chain)
    pub payload: [u8; INLINE_SSO_CAP], // 2..24
}

const _: () = assert!(size_of::<CellValue>() == 24);
const _: () = assert!(align_of::<CellValue>() == 1);
const _: () = assert!(offset_of!(CellValue, type_tag) == 0);
const _: () = assert!(offset_of!(CellValue, inline_len) == 1);
const _: () = assert!(offset_of!(CellValue, payload) == 2);

impl CellValue {
    /// Returns a zero-payload marker cell used by key-only indexes such as `VAET`.
    #[inline(always)]
    pub const fn unit() -> Self {
        Self {
            type_tag: TAG_UNIT,
            inline_len: 0,
            payload: [0u8; INLINE_SSO_CAP],
        }
    }

    /// Returns a logical deletion marker cell (`TAG_TOMBSTONE`).
    #[inline(always)]
    pub const fn tombstone() -> Self {
        Self {
            type_tag: TAG_TOMBSTONE,
            inline_len: 0,
            payload: [0u8; INLINE_SSO_CAP],
        }
    }

    /// Encodes an internal-node child pointer cell targeting `page_id`.
    #[inline(always)]
    pub fn child_ptr(page_id: u32) -> Self {
        let mut payload = [0u8; INLINE_SSO_CAP];
        let id_bytes = page_id.to_le_bytes();
        payload[0] = id_bytes[0];
        payload[1] = id_bytes[1];
        payload[2] = id_bytes[2];
        payload[3] = id_bytes[3];
        Self {
            type_tag: TAG_CHILD_PTR,
            inline_len: 4,
            payload,
        }
    }

    /// Extracts the child `page_id` from an internal-node pointer cell.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if `type_tag != TAG_CHILD_PTR` or the decoded
    /// `page_id` points into the reserved metapage region (`< FIRST_DATA_PAGE_ID`).
    #[inline(always)]
    pub fn child_page_id(&self) -> Result<u32, MesoError> {
        if self.type_tag != TAG_CHILD_PTR {
            return Err(MesoError::CorruptedData(format!(
                "Expected TAG_CHILD_PTR ({}), found tag {}",
                TAG_CHILD_PTR, self.type_tag
            )));
        }
        let page_id = u32::from_le_bytes([
            self.payload[0],
            self.payload[1],
            self.payload[2],
            self.payload[3],
        ]);
        if page_id < FIRST_DATA_PAGE_ID {
            return Err(MesoError::CorruptedData(format!(
                "Invalid child page pointer {page_id} (< FIRST_DATA_PAGE_ID)"
            )));
        }
        Ok(page_id)
    }

    /// Encodes an overflow chain pointer for variable-length payloads exceeding [`INLINE_SSO_CAP`].
    #[inline(always)]
    pub fn overflow_ptr(type_tag: u8, first_page_id: u32, byte_len: u32) -> Self {
        let mut payload = [0u8; INLINE_SSO_CAP];
        payload[0..4].copy_from_slice(&first_page_id.to_le_bytes());
        payload[4..8].copy_from_slice(&byte_len.to_le_bytes());
        Self {
            type_tag,
            inline_len: INLINE_LEN_OVERFLOW,
            payload,
        }
    }

    /// Decodes `(first_page_id, total_byte_len)` from an overflow-tagged cell.
    #[inline(always)]
    pub fn overflow_meta(&self) -> (u32, usize) {
        let first_page_id = u32::from_le_bytes([
            self.payload[0],
            self.payload[1],
            self.payload[2],
            self.payload[3],
        ]);
        let total_len = u32::from_le_bytes([
            self.payload[4],
            self.payload[5],
            self.payload[6],
            self.payload[7],
        ]) as usize;
        (first_page_id, total_len)
    }
}

// ==============================================================================
// 1.4 Uniform 32-Byte Keys (BTreeKey Trait)
// ==============================================================================

/// Marker trait for fixed-size 32-byte, 8-byte-aligned `B+Tree` keys.
///
/// Compile-time assertions guarantee every implementor has identical size and alignment so
/// [`NodePage`] retains an exact `4096`-byte `Pod` layout across all four covering indexes.
pub trait BTreeKey: Pod + Zeroable + Ord + Copy + std::fmt::Debug {
    const _ASSERT_SIZE: () = assert!(size_of::<Self>() == 32);
    const _ASSERT_ALIGN: () = assert!(align_of::<Self>() == 8);
}

/// 32-byte primary key for the `EAVT` index, ordered by `(e, a, v_hi, v_lo)`.
///
/// Single-valued attributes use `v_hi = v_lo = 0`; multi-valued attributes store the 128-bit
/// `hash_value(v)` split across `(v_hi, v_lo)` for deterministic deduplication.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Pod, Zeroable)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct EavtKey {
    pub e: u64,
    pub a: u32,
    pub _pad: u32,
    pub v_hi: u64,
    pub v_lo: u64,
}

/// 32-byte key for the `AEVT` index, ordered by `(a, e, v_hi, v_lo)`.
///
/// Enables contiguous attribute-wide scans sorted by `EntityId`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Pod, Zeroable)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct AevtKey {
    pub a: u32,
    pub _pad: u32,
    pub e: u64,
    pub v_hi: u64,
    pub v_lo: u64,
}

/// 32-byte key for the `AVET` covering value index, ordered by `(a, v_sort, v_tie, e)`.
///
/// `v_sort` is an order-preserving 64-bit prefix from [`encode_value_sort_key`] and `v_tie` is
/// the low 64 bits of `hash_value(v)` to cluster equal values without hash-order collisions.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Pod, Zeroable)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct AvetKey {
    pub a: u32,
    pub _pad: u32,
    pub v_sort: u64,
    pub v_tie: u64,
    pub e: u64,
}

/// 32-byte key for the `VAET` reverse-reference index, ordered by `(target_e, a, source_e)`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Pod, Zeroable)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct VaetKey {
    pub target_e: u64,
    pub a: u32,
    pub _pad: u32,
    pub source_e: u64,
    pub _pad2: u64,
}

impl BTreeKey for EavtKey {}
impl BTreeKey for AevtKey {}
impl BTreeKey for AvetKey {}
impl BTreeKey for VaetKey {}

const _: () = <EavtKey as BTreeKey>::_ASSERT_SIZE;
const _: () = <EavtKey as BTreeKey>::_ASSERT_ALIGN;
const _: () = <AevtKey as BTreeKey>::_ASSERT_SIZE;
const _: () = <AevtKey as BTreeKey>::_ASSERT_ALIGN;
const _: () = <AvetKey as BTreeKey>::_ASSERT_SIZE;
const _: () = <AvetKey as BTreeKey>::_ASSERT_ALIGN;
const _: () = <VaetKey as BTreeKey>::_ASSERT_SIZE;
const _: () = <VaetKey as BTreeKey>::_ASSERT_ALIGN;

impl EavtKey {
    #[inline(always)]
    pub const fn one(e: EntityId, a: AttributeId) -> Self {
        Self {
            e,
            a,
            _pad: 0,
            v_hi: 0,
            v_lo: 0,
        }
    }

    #[inline(always)]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "splits 128-bit value hash into explicit high/low u64 halves"
    )]
    pub fn many(e: EntityId, a: AttributeId, v: &Value) -> Self {
        let h = hash_value(v);
        Self {
            e,
            a,
            _pad: 0,
            v_hi: (h >> 64) as u64,
            v_lo: h as u64,
        }
    }
}

impl AevtKey {
    #[inline(always)]
    pub const fn one(a: AttributeId, e: EntityId) -> Self {
        Self {
            a,
            _pad: 0,
            e,
            v_hi: 0,
            v_lo: 0,
        }
    }

    #[inline(always)]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "splits 128-bit value hash into explicit high/low u64 halves"
    )]
    pub fn many(a: AttributeId, e: EntityId, v: &Value) -> Self {
        let h = hash_value(v);
        Self {
            a,
            _pad: 0,
            e,
            v_hi: (h >> 64) as u64,
            v_lo: h as u64,
        }
    }
}

impl AvetKey {
    #[inline(always)]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "intentional low 64-bit tie-breaker from 128-bit value hash"
    )]
    pub fn new(a: AttributeId, v: &Value, e: EntityId) -> Self {
        let v_sort = encode_value_sort_key(v);
        let v_tie = hash_value(v) as u64;
        Self {
            a,
            _pad: 0,
            v_sort,
            v_tie,
            e,
        }
    }
}

impl VaetKey {
    #[inline(always)]
    pub const fn new(target_e: EntityId, a: AttributeId, source_e: EntityId) -> Self {
        Self {
            target_e,
            a,
            _pad: 0,
            source_e,
            _pad2: 0,
        }
    }
}

// ==============================================================================
// 1.5 Generic NodePage<K> (4096 bytes, NODE_CELLS = 72)
// ==============================================================================

pub const NODE_CELLS: usize = 72;

/// 4 KiB generic `B+Tree` leaf or internal node holding up to [`NODE_CELLS`] (`72`) sorted entries.
#[repr(C, align(64))]
#[derive(Copy, Clone)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct NodePage<K: BTreeKey> {
    pub header: PageHeader,              // 16 bytes (0..16)
    pub keys: [K; NODE_CELLS],           // 72 * 32 = 2304 bytes (16..2320)
    pub values: [CellValue; NODE_CELLS], // 72 * 24 = 1728 bytes (2320..4048)
    pub _padding: [u8; 48],              // 48 bytes (4048..4096)
}

// SAFETY: NodePage<K> is #[repr(C, align(64))] composed solely of Pod/Zeroable fields with explicit tail padding totaling 4096 bytes.
unsafe impl<K: BTreeKey> Zeroable for NodePage<K> {}
// SAFETY: K: BTreeKey guarantees K is Pod (32B, align 8), leaving zero uninitialized padding in NodePage<K>.
unsafe impl<K: BTreeKey> Pod for NodePage<K> {}

const _: () = assert!(size_of::<NodePage<EavtKey>>() == PAGE_SIZE);
const _: () = assert!(size_of::<NodePage<AevtKey>>() == PAGE_SIZE);
const _: () = assert!(size_of::<NodePage<AvetKey>>() == PAGE_SIZE);
const _: () = assert!(size_of::<NodePage<VaetKey>>() == PAGE_SIZE);
const _: () = assert!(offset_of!(NodePage<EavtKey>, header) == 0);
const _: () = assert!(offset_of!(NodePage<EavtKey>, keys) == 16);
const _: () = assert!(offset_of!(NodePage<EavtKey>, values) == 2320);
const _: () = assert!(offset_of!(NodePage<EavtKey>, _padding) == 4048);

// ==============================================================================
// 1.6 OverflowPage & FreeListPage (4096 bytes each)
// ==============================================================================

pub const OVERFLOW_DATA_CAP: usize = 4080;
pub const FREELIST_PAGE_CAP: usize = 1020;

/// 4 KiB linked-list overflow page storing up to [`OVERFLOW_DATA_CAP`] (`4080`) payload bytes.
///
/// `next_page_id == 0` terminates the chain; `length` must be validated `<= OVERFLOW_DATA_CAP`.
#[repr(C, align(64))]
#[derive(Copy, Clone)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct OverflowPage {
    pub crc32: u32,                    // 0..4
    pub page_type: u8,                 // 4..5 (PAGE_TYPE_OVERFLOW)
    pub _pad: [u8; 3],                 // 5..8
    pub next_page_id: u32,             // 8..12 (0 = end)
    pub length: u32,                   // 12..16 (MUST validate <= 4080)
    pub data: [u8; OVERFLOW_DATA_CAP], // 16..4096
}

// SAFETY: OverflowPage is #[repr(C, align(64))] composed exclusively of integer/byte-array fields with zero implicit padding.
unsafe impl Zeroable for OverflowPage {}
// SAFETY: OverflowPage has no uninitialized padding bytes or invalid bit patterns and is Copy + 'static.
unsafe impl Pod for OverflowPage {}

const _: () = assert!(size_of::<OverflowPage>() == PAGE_SIZE);
const _: () = assert!(offset_of!(OverflowPage, crc32) == 0);
const _: () = assert!(offset_of!(OverflowPage, page_type) == 4);
const _: () = assert!(offset_of!(OverflowPage, _pad) == 5);
const _: () = assert!(offset_of!(OverflowPage, next_page_id) == 8);
const _: () = assert!(offset_of!(OverflowPage, length) == 12);
const _: () = assert!(offset_of!(OverflowPage, data) == 16);

/// 4 KiB overflow freelist page holding up to [`FREELIST_PAGE_CAP`] (`1020`) reusable page IDs.
///
/// Linked from [`MetaPage::freelist_chain_head`] when the free-page count exceeds
/// [`METAPAGE_INLINE_FREE_CAP`]; `next_page_id == 0` terminates the chain.
#[repr(C, align(64))]
#[derive(Copy, Clone)]
#[allow(
    clippy::pub_underscore_fields,
    reason = "explicit repr(C) zero-padding field required for bytemuck::Pod layout"
)]
pub struct FreeListPage {
    pub crc32: u32,                      // 0..4
    pub page_type: u8,                   // 4..5 (PAGE_TYPE_FREELIST)
    pub _pad: [u8; 3],                   // 5..8
    pub next_page_id: u32,               // 8..12
    pub count: u32,                      // 12..16 (MUST validate <= 1020)
    pub pages: [u32; FREELIST_PAGE_CAP], // 16..4096
}

// SAFETY: FreeListPage is #[repr(C, align(64))] composed exclusively of integer/array fields with zero implicit padding.
unsafe impl Zeroable for FreeListPage {}
// SAFETY: FreeListPage has no uninitialized padding bytes or invalid bit patterns and is Copy + 'static.
unsafe impl Pod for FreeListPage {}

const _: () = assert!(size_of::<FreeListPage>() == PAGE_SIZE);
const _: () = assert!(offset_of!(FreeListPage, crc32) == 0);
const _: () = assert!(offset_of!(FreeListPage, page_type) == 4);
const _: () = assert!(offset_of!(FreeListPage, _pad) == 5);
const _: () = assert!(offset_of!(FreeListPage, next_page_id) == 8);
const _: () = assert!(offset_of!(FreeListPage, count) == 12);
const _: () = assert!(offset_of!(FreeListPage, pages) == 16);

// ==============================================================================
// Page CRC32 Checksum Verification
// ==============================================================================

/// Computes the `CRC32` checksum over bytes `4..PAGE_SIZE` of a 4 KiB page buffer.
#[inline]
pub fn compute_page_crc(page_bytes: &[u8]) -> u32 {
    let payload = page_bytes.get(4..PAGE_SIZE).unwrap_or(&[]);
    crc32fast::hash(payload)
}

/// Validates that `page_bytes` is exactly [`PAGE_SIZE`] bytes and matches its leading `CRC32`.
///
/// # Errors
/// Returns [`MesoError::CorruptedData`] on slice length mismatch or checksum verification failure.
#[inline]
pub fn verify_page_crc(page_bytes: &[u8]) -> Result<(), MesoError> {
    if page_bytes.len() != PAGE_SIZE {
        return Err(MesoError::CorruptedData(format!(
            "Invalid page byte slice length: expected {}, got {}",
            PAGE_SIZE,
            page_bytes.len()
        )));
    }
    let stored = u32::from_le_bytes([page_bytes[0], page_bytes[1], page_bytes[2], page_bytes[3]]);
    let computed = compute_page_crc(page_bytes);
    if stored != computed {
        return Err(MesoError::CorruptedData(format!(
            "Page CRC32 mismatch: stored {stored:#010x}, computed {computed:#010x}"
        )));
    }
    Ok(())
}

// ==============================================================================
// Order-Preserving Sort Key Encodings
// ==============================================================================

/// Flips the highest bit so negative i64s sort below positive i64s as u64s.
#[inline(always)]
pub fn encode_i64(v: i64) -> u64 {
    v.cast_unsigned() ^ 0x8000_0000_0000_0000
}

/// Reverses [`encode_i64`] to recover the original signed `i64`.
#[inline(always)]
pub fn decode_i64(v: u64) -> i64 {
    (v ^ 0x8000_0000_0000_0000).cast_signed()
}

/// Flips the sign bit for positive floats and all bits for negative floats,
/// mapping canonicalized IEEE 754 `f64` values onto a monotonic `u64` sort order.
#[inline(always)]
pub fn encode_f64(v: f64) -> u64 {
    let bits = canonicalize_f64(v).to_bits();
    if (bits & 0x8000_0000_0000_0000) == 0 {
        bits ^ 0x8000_0000_0000_0000
    } else {
        bits ^ 0xFFFF_FFFF_FFFF_FFFF
    }
}

/// Reverses [`encode_f64`] to recover the canonicalized IEEE 754 `f64`.
#[inline(always)]
pub fn decode_f64(v: u64) -> f64 {
    let bits = if (v & 0x8000_0000_0000_0000) != 0 {
        v ^ 0x8000_0000_0000_0000
    } else {
        v ^ 0xFFFF_FFFF_FFFF_FFFF
    };
    f64::from_bits(bits)
}

/// Packs up to the first 8 bytes in big-endian order so lexicographical byte order
/// maps monotonically to `u64` sort order.
#[inline(always)]
pub fn encode_bytes_prefix(bytes: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let len = bytes.len().min(8);
    buf[..len].copy_from_slice(&bytes[..len]);
    u64::from_be_bytes(buf)
}

/// Converts normalized `(mantissa, scale)` to an order-preserving `f64` approximation
/// for the coarse B+Tree sort prefix. Exact `Value::Decimal` comparison is then performed
/// against the inline 17-byte `CellValue` in the covering leaf.
#[inline]
#[allow(
    clippy::cast_precision_loss,
    reason = "coarse f64 sort-key prefix approximation; exact Decimal comparison is checked in leaf"
)]
pub fn encode_decimal_sort_key(mantissa: i128, scale: u8) -> u64 {
    let (m, s) = normalize_decimal(mantissa, scale);
    encode_f64((m as f64) / 10f64.powi(i32::from(s)))
}

/// Computes the canonical `v_sort` 64-bit order-preserving prefix for `AvetKey`.
#[inline]
pub fn encode_value_sort_key(v: &Value) -> u64 {
    match v {
        Value::Boolean(b) => u64::from(*b),
        Value::Int64(i) => encode_i64(*i),
        Value::Float64(f) => encode_f64(*f),
        Value::String(s) | Value::Keyword(s) => encode_bytes_prefix(s.as_bytes()),
        Value::Ref(r) => *r,
        Value::Timestamp(t) => encode_i64(*t),
        Value::Uuid(u) => encode_bytes_prefix(u),
        Value::Decimal { mantissa, scale } => encode_decimal_sort_key(*mantissa, *scale),
        Value::Bytes(b) => encode_bytes_prefix(b),
        Value::List(items) => items.first().map_or(0, encode_value_sort_key),
    }
}
