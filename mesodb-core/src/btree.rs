// mesodb-core/src/btree.rs

//! Copy-on-Write (`CoW`) 4 KiB paged `B+Tree` engine and covering index quartet (`EAVT`, `AEVT`, `AVET`, `VAET`).
//!
//! # Architecture & Crash-Safety Invariants
//! - **Atomic Commits:** `CowBTree::flush` writes and fsyncs all dirty `NodePage` and `OverflowPage`
//!   buffers *before* incrementing `tx_gen` and writing the alternating `MetaPage` slot (`tx_gen % 2`).
//! - **Lock-Free MVCC Readers:** `BTreeSnapshot` holds a cloned `ReadPager` (`Arc<Mmap>`) plus an
//!   immutable `root_page_id`. Overwritten pages are parked in `retired_generations` behind the prior
//!   `Arc<Mmap>` and only recycled into `free_pages` once `Arc::strong_count == 1`.
//! - **Zero-Allocation Traversal:** Range scans and `BTreeRangeCursor` walk leaves via a fixed
//!   stack-allocated parent cursor (`[_; MAX_TREE_DEPTH]`) instead of mutable sibling pointers,
//!   preserving strict `CoW` immutability and bounding tree height to `MAX_TREE_DEPTH` (`32`).
//! - **Tombstones & Compaction:** Deletions write `TAG_TOMBSTONE` cells in-place without rebalancing;
//!   `CowBTree::compact_file_filtered` rebuilds a clean file to physically purge tombstones and evicted entities.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
};

use bytemuck::Zeroable;

use crate::{
    error::MesoError,
    page::{
        AevtKey, AvetKey, BTREE_MAGIC, BTREE_VERSION, BTreeKey, CellValue, EavtKey,
        FIRST_DATA_PAGE_ID, FREELIST_PAGE_CAP, FreeListPage, INLINE_LEN_OVERFLOW, INLINE_SSO_CAP,
        METAPAGE_INLINE_FREE_CAP, MetaPage, NODE_CELLS, NodePage, OVERFLOW_DATA_CAP, OverflowPage,
        PAGE_SIZE, PAGE_TYPE_FREELIST, PAGE_TYPE_NODE, PAGE_TYPE_OVERFLOW, TAG_BOOL, TAG_BYTES,
        TAG_DECIMAL, TAG_FLOAT64, TAG_INT64, TAG_KEYWORD, TAG_REF, TAG_STRING, TAG_TIMESTAMP,
        TAG_TOMBSTONE, TAG_UUID, VaetKey, encode_value_sort_key, verify_page_crc,
    },
    pager::{ReadPager, WritePager},
    types::{
        AttributeId, EntityId, Value, canonicalize_f64, decode_decimal_bytes, encode_decimal_bytes,
    },
};

#[cfg(test)]
#[path = "tests/btree_tests.rs"]
mod tests;

/// Maximum supported `B+Tree` height; guards all traversals against cyclic page corruption.
pub const MAX_TREE_DEPTH: usize = 32;

type RetiredGeneration = (Arc<memmap2::Mmap>, Vec<u32>);

// ==============================================================================
// Dual Ping-Pong Metapage & Freelist Helpers
// ==============================================================================

/// Verifies `CRC32`, magic, version, and page-pointer bounds for a candidate [`MetaPage`].
///
/// Uses [`bytemuck::try_pod_read_unaligned`] because callers read disk pages into 1-byte-aligned
/// byte buffers whereas [`MetaPage`] is `#[repr(C, align(8))]`.
fn parse_valid_metapage(page_bytes: &[u8]) -> Result<MetaPage, MesoError> {
    verify_page_crc(page_bytes)?;
    let meta: MetaPage = bytemuck::try_pod_read_unaligned(page_bytes)
        .map_err(|e| MesoError::CorruptedData(format!("MetaPage size error: {e}")))?;

    if meta.magic != BTREE_MAGIC {
        return Err(MesoError::CorruptedData("Invalid MetaPage magic".into()));
    }
    if meta.version != BTREE_VERSION {
        return Err(MesoError::CorruptedData(format!(
            "Unsupported MetaPage version: expected {}, got {}",
            BTREE_VERSION, meta.version
        )));
    }
    if meta.root_page_id < FIRST_DATA_PAGE_ID {
        return Err(MesoError::CorruptedData(format!(
            "Invalid MetaPage root_page_id {} (< {})",
            meta.root_page_id, FIRST_DATA_PAGE_ID
        )));
    }
    if meta.next_page_id <= meta.root_page_id || meta.next_page_id < FIRST_DATA_PAGE_ID {
        return Err(MesoError::CorruptedData(format!(
            "Invalid MetaPage next_page_id {} for root_page_id {}",
            meta.next_page_id, meta.root_page_id
        )));
    }
    if (meta.inline_free_count as usize) > METAPAGE_INLINE_FREE_CAP {
        return Err(MesoError::CorruptedData(format!(
            "MetaPage inline_free_count {} exceeds cap {}",
            meta.inline_free_count, METAPAGE_INLINE_FREE_CAP
        )));
    }
    if meta.freelist_chain_head != 0 && meta.freelist_chain_head < FIRST_DATA_PAGE_ID {
        return Err(MesoError::CorruptedData(format!(
            "Invalid MetaPage freelist_chain_head {}",
            meta.freelist_chain_head
        )));
    }

    Ok(meta)
}

/// Verifies `CRC32`, `PAGE_TYPE_FREELIST` tag, and entry-count bounds for a [`FreeListPage`].
///
/// Uses [`bytemuck::try_pod_read_unaligned`] because `read_page_bytes` populates a 1-byte-aligned
/// `[u8; PAGE_SIZE]` buffer whereas [`FreeListPage`] is `#[repr(C, align(64))]`.
fn parse_valid_freelist_page(page_id: u32, page_bytes: &[u8]) -> Result<FreeListPage, MesoError> {
    verify_page_crc(page_bytes)?;
    let fl_page: FreeListPage = bytemuck::try_pod_read_unaligned(page_bytes).map_err(|e| {
        MesoError::CorruptedData(format!("FreeListPage decode error at page {page_id}: {e}"))
    })?;

    if fl_page.page_type != PAGE_TYPE_FREELIST {
        return Err(MesoError::CorruptedData(format!(
            "Expected PAGE_TYPE_FREELIST ({}) at page {}, got {}",
            PAGE_TYPE_FREELIST, page_id, fl_page.page_type
        )));
    }
    if (fl_page.count as usize) > FREELIST_PAGE_CAP {
        return Err(MesoError::CorruptedData(format!(
            "FreeListPage {} count {} exceeds cap {}",
            page_id, fl_page.count, FREELIST_PAGE_CAP
        )));
    }

    Ok(fl_page)
}

/// Recovers the highest-`tx_gen` valid [`MetaPage`] from slots `0`/`1` and traverses any
/// chained [`FreeListPage`]s with cycle detection, returning
/// `(tx_gen, root_page_id, free_pages, freelist_chain_pages)`.
fn load_metapages_and_freelist(
    write_pager: &mut WritePager,
) -> Result<(u64, u32, Vec<u32>, Vec<u32>), MesoError> {
    let winning_meta = {
        let mut buf0 = [0u8; PAGE_SIZE];
        let mut buf1 = [0u8; PAGE_SIZE];

        let res0 = write_pager
            .read_page_bytes(0, &mut buf0)
            .and_then(|()| parse_valid_metapage(&buf0));
        let res1 = write_pager
            .read_page_bytes(1, &mut buf1)
            .and_then(|()| parse_valid_metapage(&buf1));

        match (res0, res1) {
            (Ok(m0), Ok(m1)) => {
                if m1.tx_gen > m0.tx_gen {
                    m1
                } else {
                    m0
                }
            }
            (Ok(m0), Err(_)) => m0,
            (Err(_), Ok(m1)) => m1,
            (Err(_), Err(_)) => {
                return Err(MesoError::CorruptedData("Both metapages corrupted".into()));
            }
        }
    };

    write_pager.next_page_id = winning_meta.next_page_id;
    let inline_count = winning_meta.inline_free_count as usize;

    let mut free_pages = Vec::with_capacity(inline_count);
    let mut seen_free = HashSet::new();

    for &pid in &winning_meta.inline_free[..inline_count] {
        if pid >= FIRST_DATA_PAGE_ID && pid < winning_meta.next_page_id && seen_free.insert(pid) {
            free_pages.push(pid);
        }
    }

    let mut chain_head = winning_meta.freelist_chain_head;
    let mut visited_chain = HashSet::new();
    let mut chain_pages = Vec::new();
    let mut page_buf = [0u8; PAGE_SIZE];

    while chain_head != 0 {
        if chain_head < FIRST_DATA_PAGE_ID || chain_head >= winning_meta.next_page_id {
            return Err(MesoError::CorruptedData(format!(
                "FreeListPage {} out of valid range [{}..{})",
                chain_head, FIRST_DATA_PAGE_ID, winning_meta.next_page_id
            )));
        }
        if !visited_chain.insert(chain_head) {
            return Err(MesoError::CorruptedData(format!(
                "Cycle detected in FreeListPage chain at page {chain_head}"
            )));
        }
        chain_pages.push(chain_head);

        write_pager.read_page_bytes(chain_head, &mut page_buf)?;
        let fl_page = parse_valid_freelist_page(chain_head, &page_buf)?;

        let count = fl_page.count as usize;
        for &pid in &fl_page.pages[..count] {
            if pid >= FIRST_DATA_PAGE_ID && pid < winning_meta.next_page_id && seen_free.insert(pid)
            {
                free_pages.push(pid);
            }
        }

        chain_head = fl_page.next_page_id;
    }

    if !visited_chain.is_empty() {
        free_pages.retain(|pid| !visited_chain.contains(pid));
    }

    Ok((
        winning_meta.tx_gen,
        winning_meta.root_page_id,
        free_pages,
        chain_pages,
    ))
}

/// Persists the combined `live_free_pages`, `retired_generations`, and `prev_freelist_chain`
/// into [`MetaPage::inline_free`] plus any overflow [`FreeListPage`] chain, fsyncing chain pages
/// before updating slot `tx_gen % 2`, and returning the newly written chain container page IDs.
fn persist_metapage_and_freelist(
    write_pager: &mut WritePager,
    tx_gen: u64,
    root_page_id: u32,
    live_free_pages: &mut Vec<u32>,
    retired_generations: &[RetiredGeneration],
    prev_freelist_chain: &[u32],
) -> Result<Vec<u32>, MesoError> {
    live_free_pages.retain(|&pid| pid >= FIRST_DATA_PAGE_ID);

    let retired_count: usize = retired_generations
        .iter()
        .map(|(_, pages)| pages.iter().filter(|&&p| p >= FIRST_DATA_PAGE_ID).count())
        .sum();
    let prev_chain_count = prev_freelist_chain
        .iter()
        .filter(|&&p| p >= FIRST_DATA_PAGE_ID)
        .count();
    let deferred_free_count = retired_count + prev_chain_count;

    let mut chain_page_ids = Vec::new();

    // Pre-allocate freelist chain pages from `live_free_pages` (leaving `prev_freelist_chain`
    // untouched on disk while the fallback metapage slot still points to it) before building `all_free`.
    while live_free_pages.len() + deferred_free_count
        > METAPAGE_INLINE_FREE_CAP + chain_page_ids.len() * FREELIST_PAGE_CAP
    {
        let page_id = loop {
            if let Some(reused) = live_free_pages.pop() {
                if reused >= FIRST_DATA_PAGE_ID {
                    break reused;
                }
            } else {
                let id = write_pager.next_page_id;
                write_pager.next_page_id += 1;
                break id;
            }
        };
        chain_page_ids.push(page_id);
    }

    let mut all_free = Vec::with_capacity(live_free_pages.len() + deferred_free_count);
    all_free.extend_from_slice(live_free_pages);
    for (_, retired) in retired_generations {
        for &pid in retired {
            if pid >= FIRST_DATA_PAGE_ID {
                all_free.push(pid);
            }
        }
    }
    for &pid in prev_freelist_chain {
        if pid >= FIRST_DATA_PAGE_ID {
            all_free.push(pid);
        }
    }

    let mut chain_head = 0u32;
    if !chain_page_ids.is_empty() {
        let overflow_pages = if all_free.len() > METAPAGE_INLINE_FREE_CAP {
            all_free.split_off(METAPAGE_INLINE_FREE_CAP)
        } else {
            Vec::new()
        };

        for (idx, &page_id) in chain_page_ids.iter().enumerate().rev() {
            let start = idx * FREELIST_PAGE_CAP;
            let chunk = if start < overflow_pages.len() {
                let end = (start + FREELIST_PAGE_CAP).min(overflow_pages.len());
                &overflow_pages[start..end]
            } else {
                &[]
            };

            let mut fl_page = FreeListPage::zeroed();
            fl_page.page_type = PAGE_TYPE_FREELIST;
            fl_page.next_page_id = chain_head;
            #[allow(
                clippy::cast_possible_truncation,
                reason = "chunk length is bounded by FREELIST_PAGE_CAP (1020)"
            )]
            let chunk_count = chunk.len() as u32;
            fl_page.count = chunk_count;
            fl_page.pages[..chunk.len()].copy_from_slice(chunk);

            write_pager.write_checked_page(page_id, &mut fl_page)?;
            chain_head = page_id;
        }
        // Flush freelist chain pages before updating the target metapage slot
        write_pager.flush()?;
    }

    let final_inline = all_free.len().min(METAPAGE_INLINE_FREE_CAP);
    let mut meta = MetaPage::zeroed();
    meta.magic = BTREE_MAGIC;
    meta.version = BTREE_VERSION;
    meta.tx_gen = tx_gen;
    meta.root_page_id = root_page_id;
    meta.next_page_id = write_pager.next_page_id;
    #[allow(
        clippy::cast_possible_truncation,
        reason = "final_inline is bounded by METAPAGE_INLINE_FREE_CAP (1014)"
    )]
    let inline_free_count = final_inline as u32;
    meta.inline_free_count = inline_free_count;

    meta.freelist_chain_head = chain_head;
    meta.inline_free[..final_inline].copy_from_slice(&all_free[..final_inline]);

    let target_slot = (tx_gen % 2) as u32;
    write_pager.write_checked_page(target_slot, &mut meta)?;

    Ok(chain_page_ids)
}

// ==============================================================================
// Value <-> CellValue Decoding Helpers (Shared by CowBTree & BTreeSnapshot)
// ==============================================================================

/// Decodes a [`CellValue`] into a typed [`Value`], following [`OverflowPage`] chains with cycle
/// and `max_overflow_hops` protection via `fetch_overflow`.
fn decode_cell_with<'a, F>(
    cell: &CellValue,
    max_overflow_hops: usize,
    mut fetch_overflow: F,
) -> Result<Value, MesoError>
where
    F: FnMut(u32) -> Result<&'a OverflowPage, MesoError>,
{
    let read_var_bytes = |cell: &CellValue, fetch: &mut F| -> Result<Vec<u8>, MesoError> {
        if cell.inline_len == INLINE_LEN_OVERFLOW {
            let (mut current_page_id, expected_total_len) = cell.overflow_meta();
            if current_page_id < FIRST_DATA_PAGE_ID {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid overflow start page_id {current_page_id}"
                )));
            }
            let mut out = Vec::with_capacity(expected_total_len.min(65_536));
            let mut hops = 0usize;
            let mut visited = HashSet::new();

            while current_page_id != 0 {
                hops += 1;
                if hops > max_overflow_hops || !visited.insert(current_page_id) {
                    return Err(MesoError::CorruptedData(
                        "Cycle or excessive chain length detected in overflow chain".into(),
                    ));
                }
                let ov = fetch(current_page_id)?;
                let chunk_len = ov.length as usize;
                if chunk_len > OVERFLOW_DATA_CAP {
                    return Err(MesoError::CorruptedData(format!(
                        "Overflow page {current_page_id} chunk_len {chunk_len} exceeds cap {OVERFLOW_DATA_CAP}"
                    )));
                }
                out.extend_from_slice(&ov.data[..chunk_len]);
                current_page_id = ov.next_page_id;
            }

            if out.len() != expected_total_len {
                return Err(MesoError::CorruptedData(format!(
                    "Overflow chain byte length mismatch: expected {}, decoded {}",
                    expected_total_len,
                    out.len()
                )));
            }
            Ok(out)
        } else {
            let len = cell.inline_len as usize;
            if len > INLINE_SSO_CAP {
                return Err(MesoError::CorruptedData(format!(
                    "CellValue inline_len {len} exceeds INLINE_SSO_CAP ({INLINE_SSO_CAP})"
                )));
            }
            Ok(cell.payload[..len].to_vec())
        }
    };

    match cell.type_tag {
        TAG_BOOL => {
            if cell.inline_len != 1 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid inline_len {} for Boolean",
                    cell.inline_len
                )));
            }
            Ok(Value::Boolean(cell.payload[0] != 0))
        }
        TAG_INT64 => {
            if cell.inline_len != 8 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid inline_len {} for Int64",
                    cell.inline_len
                )));
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&cell.payload[0..8]);
            Ok(Value::Int64(i64::from_le_bytes(b)))
        }
        TAG_FLOAT64 => {
            if cell.inline_len != 8 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid inline_len {} for Float64",
                    cell.inline_len
                )));
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&cell.payload[0..8]);
            Ok(Value::Float64(canonicalize_f64(f64::from_le_bytes(b))))
        }
        TAG_STRING => {
            let bytes = read_var_bytes(cell, &mut fetch_overflow)?;
            let s = String::from_utf8(bytes).map_err(|_| {
                MesoError::CorruptedData("Invalid UTF-8 in String CellValue".into())
            })?;
            Ok(Value::String(s))
        }
        TAG_REF => {
            if cell.inline_len != 8 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid inline_len {} for Ref",
                    cell.inline_len
                )));
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&cell.payload[0..8]);
            Ok(Value::Ref(u64::from_le_bytes(b)))
        }
        TAG_TIMESTAMP => {
            if cell.inline_len != 8 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid inline_len {} for Timestamp",
                    cell.inline_len
                )));
            }
            let mut b = [0u8; 8];
            b.copy_from_slice(&cell.payload[0..8]);
            Ok(Value::Timestamp(i64::from_le_bytes(b)))
        }
        TAG_UUID => {
            if cell.inline_len != 16 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid inline_len {} for Uuid",
                    cell.inline_len
                )));
            }
            let mut u = [0u8; 16];
            u.copy_from_slice(&cell.payload[0..16]);
            Ok(Value::Uuid(u))
        }
        TAG_KEYWORD => {
            let bytes = read_var_bytes(cell, &mut fetch_overflow)?;
            let s = String::from_utf8(bytes).map_err(|_| {
                MesoError::CorruptedData("Invalid UTF-8 in Keyword CellValue".into())
            })?;
            Ok(Value::Keyword(s))
        }
        TAG_DECIMAL => {
            if cell.inline_len != 17 {
                return Err(MesoError::CorruptedData(format!(
                    "Invalid inline_len {} for Decimal",
                    cell.inline_len
                )));
            }
            let (mantissa, scale) = decode_decimal_bytes(&cell.payload[0..17])?;
            Ok(Value::Decimal { mantissa, scale })
        }
        TAG_BYTES => {
            let bytes = read_var_bytes(cell, &mut fetch_overflow)?;
            Ok(Value::Bytes(bytes))
        }
        other => Err(MesoError::CorruptedData(format!(
            "Cannot decode non-data or unknown CellValue type_tag {other}"
        ))),
    }
}

// ==============================================================================
// 3. Unified Generic CowBTree<K> & BTreeSnapshot<K>
// ==============================================================================

/// Single-writer Copy-on-Write (`CoW`) `B+Tree` backed by 4 KiB pages and dual ping-pong metapages.
pub struct CowBTree<K: BTreeKey> {
    pub read_pager: ReadPager,
    pub write_pager: WritePager,
    pub tx_gen: u64,
    pub root_page_id: u32,
    pub dirty_nodes: HashMap<u32, NodePage<K>>,
    pub dirty_overflows: HashMap<u32, OverflowPage>,
    pub free_pages: Vec<u32>,
    pub pending_free: Vec<u32>,
    retired_generations: Vec<RetiredGeneration>,
    last_freelist_chain: Vec<u32>,
}

impl<K: BTreeKey> CowBTree<K> {
    /// Opens an existing `B+Tree` file or bootstraps a new genesis root (Page `2`) and dual metapages.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] on filesystem failure or [`MesoError::CorruptedData`] if both
    /// metapages, the freelist chain, or the recovered root page are corrupted.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        let mut write_pager = WritePager::open(path)?;
        let file_len = write_pager.file().metadata().map_err(MesoError::Io)?.len();

        let tx_gen;
        let root_page_id;
        let free_pages;
        let last_freelist_chain;

        if file_len == 0 {
            // Bootstrap new database:
            // - Page 2 is the empty genesis leaf root (`next_page_id = 3`)
            // - Page 0 gets `tx_gen = 1` (active), Page 1 gets `tx_gen = 0` (backup)
            let mut empty_root = NodePage::<K>::zeroed();
            empty_root.header.page_type = PAGE_TYPE_NODE;
            empty_root.header.is_leaf = 1;
            empty_root.header.num_cells = 0;
            write_pager.write_checked_page(FIRST_DATA_PAGE_ID, &mut empty_root)?;

            let mut meta0 = MetaPage::zeroed();
            meta0.magic = BTREE_MAGIC;
            meta0.version = BTREE_VERSION;
            meta0.tx_gen = 1;
            meta0.root_page_id = FIRST_DATA_PAGE_ID;
            meta0.next_page_id = FIRST_DATA_PAGE_ID + 1;
            write_pager.write_checked_page(0, &mut meta0)?;

            let mut meta1 = meta0;
            meta1.tx_gen = 0;
            write_pager.write_checked_page(1, &mut meta1)?;

            write_pager.flush()?;

            tx_gen = 1;
            root_page_id = FIRST_DATA_PAGE_ID;
            write_pager.next_page_id = FIRST_DATA_PAGE_ID + 1;
            free_pages = Vec::new();
            last_freelist_chain = Vec::new();
        } else {
            let (recovered_gen, recovered_root, recovered_free, recovered_chain) =
                load_metapages_and_freelist(&mut write_pager)?;
            tx_gen = recovered_gen;
            root_page_id = recovered_root;
            free_pages = recovered_free;
            last_freelist_chain = recovered_chain;
        }

        let read_pager = ReadPager::open(write_pager.file())?;
        // Eagerly validate that the recovered root page is intact
        let _ = read_pager.get_node::<K>(root_page_id)?;

        Ok(Self {
            read_pager,
            write_pager,
            tx_gen,
            root_page_id,
            dirty_nodes: HashMap::new(),
            dirty_overflows: HashMap::new(),
            free_pages,
            pending_free: Vec::new(),
            retired_generations: Vec::new(),
            last_freelist_chain,
        })
    }

    /// Fetches a [`NodePage`] from uncommitted `dirty_nodes` if present, otherwise from `read_pager`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if `page_id < FIRST_DATA_PAGE_ID` or node validation fails.
    #[inline]
    pub fn get_node(&self, page_id: u32) -> Result<&NodePage<K>, MesoError> {
        if page_id < FIRST_DATA_PAGE_ID {
            return Err(MesoError::CorruptedData(format!(
                "Invalid node page_id {page_id} (< FIRST_DATA_PAGE_ID)"
            )));
        }
        if let Some(node) = self.dirty_nodes.get(&page_id) {
            if usize::from(node.header.num_cells) > NODE_CELLS {
                return Err(MesoError::CorruptedData(format!(
                    "Dirty NodePage {}: num_cells {} exceeds NODE_CELLS",
                    page_id, node.header.num_cells
                )));
            }
            Ok(node)
        } else {
            self.read_pager.get_node::<K>(page_id)
        }
    }

    /// Fetches an [`OverflowPage`] from uncommitted `dirty_overflows` if present, otherwise from `read_pager`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if `page_id < FIRST_DATA_PAGE_ID` or overflow validation fails.
    #[inline]
    pub fn get_overflow(&self, page_id: u32) -> Result<&OverflowPage, MesoError> {
        if page_id < FIRST_DATA_PAGE_ID {
            return Err(MesoError::CorruptedData(format!(
                "Invalid overflow page_id {page_id} (< FIRST_DATA_PAGE_ID)"
            )));
        }
        if let Some(overflow) = self.dirty_overflows.get(&page_id) {
            if (overflow.length as usize) > OVERFLOW_DATA_CAP {
                return Err(MesoError::CorruptedData(format!(
                    "Dirty OverflowPage {}: length {} exceeds OVERFLOW_DATA_CAP",
                    page_id, overflow.length
                )));
            }
            Ok(overflow)
        } else {
            self.read_pager.get_overflow(page_id)
        }
    }

    /// Moves retired pages back into `free_pages` once their generation's `Arc<Mmap>` has `strong_count == 1`.
    fn reclaim_retired(&mut self) {
        self.retired_generations.retain_mut(|(old_mmap, pages)| {
            if Arc::strong_count(old_mmap) == 1 {
                for &pid in pages.iter() {
                    if pid >= FIRST_DATA_PAGE_ID {
                        self.free_pages.push(pid);
                    }
                }
                pages.clear();
                false
            } else {
                true
            }
        });
    }

    /// Allocates a reusable data page ID (`>= FIRST_DATA_PAGE_ID`), reclaiming retired generations first.
    pub fn allocate_page(&mut self) -> u32 {
        self.reclaim_retired();
        while let Some(id) = self.free_pages.pop() {
            if id >= FIRST_DATA_PAGE_ID {
                return id;
            }
        }
        if self.write_pager.next_page_id < FIRST_DATA_PAGE_ID {
            self.write_pager.next_page_id = FIRST_DATA_PAGE_ID;
        }
        let id = self.write_pager.next_page_id;
        self.write_pager.next_page_id += 1;
        id
    }

    /// Frees an overflow page immediately if dirty-only, or schedules it in `pending_free` for post-commit retirement.
    pub fn free_overflow_page(&mut self, page_id: u32) {
        if page_id < FIRST_DATA_PAGE_ID {
            return;
        }
        if self.dirty_overflows.remove(&page_id).is_some() {
            self.free_pages.push(page_id);
        } else {
            self.pending_free.push(page_id);
        }
    }

    /// Walks and schedules for reclamation any existing [`OverflowPage`] chain attached to `key`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if a cycle or corrupt page is detected while walking the chain.
    pub fn reclaim_existing_overflow_if_any(&mut self, key: K) -> Result<(), MesoError> {
        if let Some(existing) = self.get_kv(key)?
            && existing.inline_len == INLINE_LEN_OVERFLOW
        {
            let (mut current_page_id, _) = existing.overflow_meta();
            let max_hops = (self.read_pager.num_pages as usize) + self.dirty_overflows.len() + 1;
            let mut hops = 0usize;
            let mut visited = HashSet::new();

            while current_page_id != 0 {
                hops += 1;
                if hops > max_hops || !visited.insert(current_page_id) {
                    return Err(MesoError::CorruptedData(
                        "Cycle detected while reclaiming overflow chain".into(),
                    ));
                }
                let next_page_id = self.get_overflow(current_page_id)?.next_page_id;
                self.free_overflow_page(current_page_id);
                current_page_id = next_page_id;
            }
        }
        Ok(())
    }

    /// Splits `bytes` into `OVERFLOW_DATA_CAP`-sized [`OverflowPage`] chunks and stages them in `dirty_overflows`.
    fn write_overflow_chain(&mut self, bytes: &[u8]) -> Result<u32, MesoError> {
        let mut first_page_id = 0u32;
        let mut prev_page_id = 0u32;

        for (i, chunk) in bytes.chunks(OVERFLOW_DATA_CAP).enumerate() {
            let page_id = self.allocate_page();
            let mut overflow = OverflowPage::zeroed();
            overflow.page_type = PAGE_TYPE_OVERFLOW;
            #[allow(
                clippy::cast_possible_truncation,
                reason = "chunk length is bounded by OVERFLOW_DATA_CAP (4080)"
            )]
            let chunk_len = chunk.len() as u32;
            overflow.length = chunk_len;
            overflow.next_page_id = 0;
            overflow.data[..chunk.len()].copy_from_slice(chunk);

            if i == 0 {
                first_page_id = page_id;
            } else {
                let mut prev = *self.get_overflow(prev_page_id)?;
                prev.next_page_id = page_id;
                self.dirty_overflows.insert(prev_page_id, prev);
            }
            self.dirty_overflows.insert(page_id, overflow);
            prev_page_id = page_id;
        }

        Ok(first_page_id)
    }

    /// Encodes a [`Value`] into a 24-byte [`CellValue`], spilling payloads `> 22` bytes to overflow pages.
    ///
    /// # Errors
    /// Returns [`MesoError::Serialization`] for unsupported [`Value::List`] values or payloads `> u32::MAX` bytes.
    pub fn encode_value(&mut self, v: &Value) -> Result<CellValue, MesoError> {
        let mut payload = [0u8; INLINE_SSO_CAP];
        match v {
            Value::Boolean(b) => {
                payload[0] = u8::from(*b);
                Ok(CellValue {
                    type_tag: TAG_BOOL,
                    inline_len: 1,
                    payload,
                })
            }
            Value::Int64(i) => {
                payload[0..8].copy_from_slice(&i.to_le_bytes());
                Ok(CellValue {
                    type_tag: TAG_INT64,
                    inline_len: 8,
                    payload,
                })
            }
            Value::Float64(f) => {
                payload[0..8].copy_from_slice(&canonicalize_f64(*f).to_le_bytes());
                Ok(CellValue {
                    type_tag: TAG_FLOAT64,
                    inline_len: 8,
                    payload,
                })
            }
            Value::Ref(r) => {
                payload[0..8].copy_from_slice(&r.to_le_bytes());
                Ok(CellValue {
                    type_tag: TAG_REF,
                    inline_len: 8,
                    payload,
                })
            }
            Value::Timestamp(t) => {
                payload[0..8].copy_from_slice(&t.to_le_bytes());
                Ok(CellValue {
                    type_tag: TAG_TIMESTAMP,
                    inline_len: 8,
                    payload,
                })
            }
            Value::Uuid(u) => {
                payload[0..16].copy_from_slice(u);
                Ok(CellValue {
                    type_tag: TAG_UUID,
                    inline_len: 16,
                    payload,
                })
            }
            Value::Decimal { mantissa, scale } => {
                let dec_bytes = encode_decimal_bytes(*mantissa, *scale);
                payload[0..17].copy_from_slice(&dec_bytes);
                Ok(CellValue {
                    type_tag: TAG_DECIMAL,
                    inline_len: 17,
                    payload,
                })
            }
            Value::String(s) => self.encode_var_bytes(TAG_STRING, s.as_bytes()),
            Value::Keyword(k) => self.encode_var_bytes(TAG_KEYWORD, k.as_bytes()),
            Value::Bytes(b) => self.encode_var_bytes(TAG_BYTES, b),
            Value::List(_) => Err(MesoError::Serialization(
                "List values cannot be stored in B+Tree index".into(),
            )),
        }
    }

    fn encode_var_bytes(&mut self, type_tag: u8, bytes: &[u8]) -> Result<CellValue, MesoError> {
        if bytes.len() <= INLINE_SSO_CAP {
            let mut payload = [0u8; INLINE_SSO_CAP];
            payload[..bytes.len()].copy_from_slice(bytes);
            #[allow(
                clippy::cast_possible_truncation,
                reason = "bytes.len() is guarded by <= INLINE_SSO_CAP (22)"
            )]
            let inline_len = bytes.len() as u8;
            Ok(CellValue {
                type_tag,
                inline_len,
                payload,
            })
        } else {
            let byte_len = u32::try_from(bytes.len()).map_err(|_| {
                MesoError::Serialization("Value exceeds u32 maximum byte length".into())
            })?;
            let first_page_id = self.write_overflow_chain(bytes)?;
            Ok(CellValue::overflow_ptr(type_tag, first_page_id, byte_len))
        }
    }

    /// Decodes a [`CellValue`] using both uncommitted `dirty_overflows` and persisted `read_pager` pages.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] on invalid tags, UTF-8 errors, or corrupt overflow chains.
    pub fn decode_value(&self, cell: &CellValue) -> Result<Value, MesoError> {
        let max_hops = (self.read_pager.num_pages as usize) + self.dirty_overflows.len() + 1;
        decode_cell_with(cell, max_hops, |pid| self.get_overflow(pid))
    }

    /// Inserts or updates `key` with encoded `v`, reclaiming any prior overflow chain for `key`.
    ///
    /// # Errors
    /// Returns [`MesoError::Serialization`] or [`MesoError::CorruptedData`] on encoding or tree corruption.
    pub fn put_value(&mut self, key: K, v: &Value) -> Result<(), MesoError> {
        self.reclaim_existing_overflow_if_any(key)?;
        let cell = self.encode_value(v)?;
        self.put_kv(key, cell)
    }

    /// Logically deletes `key` by writing a `TAG_TOMBSTONE` cell and reclaiming any prior overflow chain.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if tree descent or overflow reclamation encounters corruption.
    pub fn delete_key(&mut self, key: K) -> Result<(), MesoError> {
        self.reclaim_existing_overflow_if_any(key)?;
        self.put_kv(key, CellValue::tombstone())
    }

    /// Point-looks up `target_key` in O(log N), returning `Ok(None)` if absent or tombstoned.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if descent exceeds [`MAX_TREE_DEPTH`] or hits a corrupt page.
    pub fn get_kv(&self, target_key: K) -> Result<Option<CellValue>, MesoError> {
        let mut current_page_id = self.root_page_id;
        let mut depth = 0usize;

        loop {
            depth += 1;
            if depth > MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "B+Tree descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                )));
            }

            let node = self.get_node(current_page_id)?;
            let num_cells = usize::from(node.header.num_cells);
            if num_cells == 0 {
                return Ok(None);
            }

            if node.header.is_leaf == 1 {
                let idx = node.keys[..num_cells].partition_point(|k| *k < target_key);
                if idx < num_cells && node.keys[idx] == target_key {
                    let cell = node.values[idx];
                    if cell.type_tag == TAG_TOMBSTONE {
                        return Ok(None);
                    }
                    return Ok(Some(cell));
                }
                return Ok(None);
            }

            let mut child_idx = node.keys[..num_cells].partition_point(|k| *k <= target_key);
            if child_idx > 0 {
                child_idx = child_idx.saturating_sub(1);
            }
            current_page_id = node.values[child_idx].child_page_id()?;
        }
    }

    /// Inserts or overwrites `(key, val)` via Copy-on-Write path cloning, splitting the root if full.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if descent exceeds [`MAX_TREE_DEPTH`] or hits a corrupt page.
    pub fn put_kv(&mut self, key: K, val: CellValue) -> Result<(), MesoError> {
        let (new_root_id, split_opt) = self.insert_into_node(self.root_page_id, key, val, 0)?;

        if let Some((split_key, right_page_id)) = split_opt {
            let super_root_id = self.allocate_page();
            let mut super_root = NodePage::<K>::zeroed();
            super_root.header.page_type = PAGE_TYPE_NODE;
            super_root.header.is_leaf = 0;
            super_root.header.num_cells = 2;

            let left_min_key = self.get_node(new_root_id)?.keys[0];
            super_root.keys[0] = left_min_key;
            super_root.values[0] = CellValue::child_ptr(new_root_id);
            super_root.keys[1] = split_key;
            super_root.values[1] = CellValue::child_ptr(right_page_id);

            self.dirty_nodes.insert(super_root_id, super_root);
            self.root_page_id = super_root_id;
        } else {
            self.root_page_id = new_root_id;
        }

        Ok(())
    }

    /// Recursive `CoW` insert helper; clones clean pages on first touch and returns `Some((split_key, right_id))` on split.
    fn insert_into_node(
        &mut self,
        page_id: u32,
        target_key: K,
        target_val: CellValue,
        depth: usize,
    ) -> Result<(u32, Option<(K, u32)>), MesoError> {
        if depth > MAX_TREE_DEPTH {
            return Err(MesoError::CorruptedData(format!(
                "B+Tree insert descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
            )));
        }

        let mut new_node = *self.get_node(page_id)?;
        new_node.header.page_type = PAGE_TYPE_NODE;

        let new_page_id = if self.dirty_nodes.contains_key(&page_id) {
            page_id
        } else {
            let allocated = self.allocate_page();
            if page_id >= FIRST_DATA_PAGE_ID {
                self.pending_free.push(page_id);
            }
            allocated
        };

        let is_leaf = new_node.header.is_leaf == 1;
        let num_cells = usize::from(new_node.header.num_cells);

        if is_leaf {
            let insert_idx = new_node.keys[..num_cells].partition_point(|k| *k < target_key);

            if insert_idx < num_cells && new_node.keys[insert_idx] == target_key {
                new_node.values[insert_idx] = target_val;
                self.dirty_nodes.insert(new_page_id, new_node);
                return Ok((new_page_id, None));
            }

            if num_cells < NODE_CELLS {
                for i in (insert_idx..num_cells).rev() {
                    new_node.keys[i + 1] = new_node.keys[i];
                    new_node.values[i + 1] = new_node.values[i];
                }
                new_node.keys[insert_idx] = target_key;
                new_node.values[insert_idx] = target_val;
                new_node.header.num_cells += 1;
                self.dirty_nodes.insert(new_page_id, new_node);
                Ok((new_page_id, None))
            } else {
                let mut temp_keys = [K::zeroed(); NODE_CELLS + 1];
                let mut temp_vals = [CellValue::zeroed(); NODE_CELLS + 1];

                temp_keys[..insert_idx].copy_from_slice(&new_node.keys[..insert_idx]);
                temp_vals[..insert_idx].copy_from_slice(&new_node.values[..insert_idx]);
                temp_keys[insert_idx] = target_key;
                temp_vals[insert_idx] = target_val;
                if insert_idx < NODE_CELLS {
                    temp_keys[insert_idx + 1..]
                        .copy_from_slice(&new_node.keys[insert_idx..NODE_CELLS]);
                    temp_vals[insert_idx + 1..]
                        .copy_from_slice(&new_node.values[insert_idx..NODE_CELLS]);
                }

                let right_page_id = self.allocate_page();
                let split_idx = NODE_CELLS / 2;
                let left_count = split_idx;
                let right_count = (NODE_CELLS + 1) - split_idx;

                #[allow(
                    clippy::cast_possible_truncation,
                    reason = "split cell counts are bounded by NODE_CELLS + 1 (73)"
                )]
                let (left_cells, right_cells) = (left_count as u16, right_count as u16);

                let mut right_node = NodePage::<K>::zeroed();
                right_node.header.page_type = PAGE_TYPE_NODE;
                right_node.header.is_leaf = 1;
                right_node.header.num_cells = right_cells;
                right_node.keys[..right_count].copy_from_slice(&temp_keys[left_count..]);
                right_node.values[..right_count].copy_from_slice(&temp_vals[left_count..]);

                new_node.header.num_cells = left_cells;
                new_node.keys[..left_count].copy_from_slice(&temp_keys[..left_count]);
                new_node.values[..left_count].copy_from_slice(&temp_vals[..left_count]);
                for i in left_count..NODE_CELLS {
                    new_node.keys[i] = K::zeroed();
                    new_node.values[i] = CellValue::zeroed();
                }

                self.dirty_nodes.insert(new_page_id, new_node);
                self.dirty_nodes.insert(right_page_id, right_node);

                Ok((new_page_id, Some((temp_keys[left_count], right_page_id))))
            }
        } else {
            let mut child_idx = new_node.keys[..num_cells].partition_point(|k| *k <= target_key);
            if child_idx > 0 {
                child_idx = child_idx.saturating_sub(1);
            }
            let child_page_id = new_node.values[child_idx].child_page_id()?;

            let (new_child_id, split_opt) =
                self.insert_into_node(child_page_id, target_key, target_val, depth + 1)?;

            new_node.values[child_idx] = CellValue::child_ptr(new_child_id);
            if target_key < new_node.keys[child_idx] {
                new_node.keys[child_idx] = target_key;
            }

            if let Some((split_key, right_child_id)) = split_opt {
                let insert_idx = child_idx + 1;
                let target_ptr = CellValue::child_ptr(right_child_id);

                if num_cells < NODE_CELLS {
                    for i in (insert_idx..num_cells).rev() {
                        new_node.keys[i + 1] = new_node.keys[i];
                        new_node.values[i + 1] = new_node.values[i];
                    }
                    new_node.keys[insert_idx] = split_key;
                    new_node.values[insert_idx] = target_ptr;
                    new_node.header.num_cells += 1;

                    self.dirty_nodes.insert(new_page_id, new_node);
                    Ok((new_page_id, None))
                } else {
                    let mut temp_keys = [K::zeroed(); NODE_CELLS + 1];
                    let mut temp_vals = [CellValue::zeroed(); NODE_CELLS + 1];

                    temp_keys[..insert_idx].copy_from_slice(&new_node.keys[..insert_idx]);
                    temp_vals[..insert_idx].copy_from_slice(&new_node.values[..insert_idx]);
                    temp_keys[insert_idx] = split_key;
                    temp_vals[insert_idx] = target_ptr;
                    if insert_idx < NODE_CELLS {
                        temp_keys[insert_idx + 1..]
                            .copy_from_slice(&new_node.keys[insert_idx..NODE_CELLS]);
                        temp_vals[insert_idx + 1..]
                            .copy_from_slice(&new_node.values[insert_idx..NODE_CELLS]);
                    }

                    let right_internal_id = self.allocate_page();
                    let split_idx = NODE_CELLS / 2;
                    let left_count = split_idx;
                    let right_count = (NODE_CELLS + 1) - split_idx;

                    #[allow(
                        clippy::cast_possible_truncation,
                        reason = "split cell counts are bounded by NODE_CELLS + 1 (73)"
                    )]
                    let (left_cells, right_cells) = (left_count as u16, right_count as u16);

                    let mut right_node = NodePage::<K>::zeroed();
                    right_node.header.page_type = PAGE_TYPE_NODE;
                    right_node.header.is_leaf = 0;
                    right_node.header.num_cells = right_cells;
                    right_node.keys[..right_count].copy_from_slice(&temp_keys[left_count..]);
                    right_node.values[..right_count].copy_from_slice(&temp_vals[left_count..]);

                    new_node.header.num_cells = left_cells;
                    new_node.keys[..left_count].copy_from_slice(&temp_keys[..left_count]);
                    new_node.values[..left_count].copy_from_slice(&temp_vals[..left_count]);
                    for i in left_count..NODE_CELLS {
                        new_node.keys[i] = K::zeroed();
                        new_node.values[i] = CellValue::zeroed();
                    }

                    self.dirty_nodes.insert(new_page_id, new_node);
                    self.dirty_nodes.insert(right_internal_id, right_node);

                    Ok((
                        new_page_id,
                        Some((temp_keys[left_count], right_internal_id)),
                    ))
                }
            } else {
                self.dirty_nodes.insert(new_page_id, new_node);
                Ok((new_page_id, None))
            }
        }
    }

    /// Atomically commits all dirty nodes, overflows, and freelist updates via dual-metapage flip.
    ///
    /// Fsyncs data pages first, swaps the active [`ReadPager`], advances `tx_gen`, writes slot
    /// `tx_gen % 2`, and fsyncs again. No-op if there are no dirty pages or pending frees.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] on disk sync failure or [`MesoError::Serialization`] on `tx_gen` overflow.
    pub fn flush(&mut self) -> Result<(), MesoError> {
        if self.dirty_nodes.is_empty()
            && self.dirty_overflows.is_empty()
            && self.pending_free.is_empty()
        {
            return Ok(());
        }

        // 1. Write all dirty data and overflow pages with CRC32 stamped
        for (&page_id, node) in &mut self.dirty_nodes {
            node.header.page_type = PAGE_TYPE_NODE;
            self.write_pager.write_checked_page(page_id, node)?;
        }
        for (&page_id, overflow) in &mut self.dirty_overflows {
            overflow.page_type = PAGE_TYPE_OVERFLOW;
            self.write_pager.write_checked_page(page_id, overflow)?;
        }

        // 2. Fsync data pages BEFORE touching the inactive metapage slot
        self.write_pager.flush()?;

        // 3. Stage retired pages behind the old mmap generation
        let old_mmap = Arc::clone(&self.read_pager.mmap);
        let mut newly_retired = std::mem::take(&mut self.pending_free);
        newly_retired.retain(|&pid| pid >= FIRST_DATA_PAGE_ID);
        if !newly_retired.is_empty() {
            self.retired_generations.push((old_mmap, newly_retired));
        }

        // Swap active reader mmap first so unpinned old_mmap drops to strong_count == 1
        self.read_pager = ReadPager::open(self.write_pager.file())?;
        self.reclaim_retired();

        // 4. Advance monotonic tx_gen and write to strictly alternating slot `(tx_gen % 2)`
        self.tx_gen = self
            .tx_gen
            .checked_add(1)
            .ok_or_else(|| MesoError::Serialization("MetaPage tx_gen counter overflow".into()))?;

        let new_chain_pages = persist_metapage_and_freelist(
            &mut self.write_pager,
            self.tx_gen,
            self.root_page_id,
            &mut self.free_pages,
            &self.retired_generations,
            &self.last_freelist_chain,
        )?;
        self.write_pager.flush()?;

        // Once the new metapage slot is durably fsynced, the previous metapage's FreeListPage
        // container pages (recorded inside the new metapage's freelist) return to `free_pages`.
        for pid in std::mem::replace(&mut self.last_freelist_chain, new_chain_pages) {
            if pid >= FIRST_DATA_PAGE_ID {
                self.free_pages.push(pid);
            }
        }

        // 5. Refresh ReadPager in case freelist chain pages extended the file
        self.read_pager = ReadPager::open(self.write_pager.file())?;
        self.reclaim_retired();

        self.dirty_nodes.clear();
        self.dirty_overflows.clear();

        Ok(())
    }

    /// Captures a lock-free, O(1) [`BTreeSnapshot`] pinned to the latest flushed `ReadPager` and `root_page_id`.
    pub fn snapshot(&self) -> BTreeSnapshot<K> {
        BTreeSnapshot {
            pager: self.read_pager.clone(),
            root_page_id: self.root_page_id,
            _marker: std::marker::PhantomData,
        }
    }

    /// Rebuilds the `B+Tree` into a clean file at `path` retaining only live entries matching `keep`.
    ///
    /// Physically erases excluded entries, tombstones, freed overflow chains, and historical `CoW`
    /// pages in a single atomic `.idx.tmp` + `rename` pass.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`], [`MesoError::CorruptedData`], or [`MesoError::Serialization`] on rebuild failure.
    /// *(replaces existing doc comment)*
    pub fn compact_file_filtered<P, F>(
        &mut self,
        path: P,
        min_key: K,
        max_key: K,
        mut keep: F,
    ) -> Result<(), MesoError>
    where
        P: AsRef<Path>,
        F: FnMut(&K, Option<&Value>) -> bool,
    {
        self.flush()?;

        let path = path.as_ref();
        let tmp_path = path.with_extension("idx.tmp");
        let _ = std::fs::remove_file(&tmp_path);

        let unit_tag = CellValue::unit().type_tag;
        {
            let snap = self.snapshot();
            let live_entries = snap.range_scan(min_key, max_key)?;

            let mut fresh = Self::open(&tmp_path)?;
            for (k, cell) in live_entries {
                if cell.type_tag == unit_tag {
                    if keep(&k, None) {
                        fresh.put_kv(k, CellValue::unit())?;
                    }
                } else {
                    let val = snap.decode_value(&cell)?;
                    if keep(&k, Some(&val)) {
                        fresh.put_value(k, &val)?;
                    }
                }
            }
            fresh.flush()?;
        }

        std::fs::rename(&tmp_path, path).map_err(MesoError::Io)?;
        *self = Self::open(path)?;
        Ok(())
    }
}

/// Lock-free, immutable MVCC snapshot of a [`CowBTree`] pinned to a specific `root_page_id`.
pub struct BTreeSnapshot<K: BTreeKey> {
    pub pager: ReadPager,
    pub root_page_id: u32,
    _marker: std::marker::PhantomData<K>,
}

impl<K: BTreeKey> Clone for BTreeSnapshot<K> {
    fn clone(&self) -> Self {
        Self {
            pager: self.pager.clone(),
            root_page_id: self.root_page_id,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<K: BTreeKey> BTreeSnapshot<K> {
    /// Point-looks up `target_key` in O(log N), returning `Ok(None)` if absent or tombstoned.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if descent exceeds [`MAX_TREE_DEPTH`] or hits a corrupt page.
    pub fn get_kv(&self, target_key: K) -> Result<Option<CellValue>, MesoError> {
        let mut current_page_id = self.root_page_id;
        let mut depth = 0usize;

        loop {
            depth += 1;
            if depth > MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "BTreeSnapshot::get_kv exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                )));
            }

            let node = self.pager.get_node::<K>(current_page_id)?;
            let num_cells = usize::from(node.header.num_cells);
            if num_cells == 0 {
                return Ok(None);
            }

            if node.header.is_leaf == 1 {
                let idx = node.keys[..num_cells].partition_point(|k| *k < target_key);
                if idx < num_cells && node.keys[idx] == target_key {
                    let cell = node.values[idx];
                    if cell.type_tag == TAG_TOMBSTONE {
                        return Ok(None);
                    }
                    return Ok(Some(cell));
                }
                return Ok(None);
            }

            let mut child_idx = node.keys[..num_cells].partition_point(|k| *k <= target_key);
            if child_idx > 0 {
                child_idx = child_idx.saturating_sub(1);
            }
            current_page_id = node.values[child_idx].child_page_id()?;
        }
    }

    /// Streams all live `(K, &CellValue)` entries in `[start_key..=end_key]` in ascending key order.
    ///
    /// Uses a zero-allocation stack cursor (`[_; MAX_TREE_DEPTH]`); stops early if `f` returns `Ok(false)`.
    ///
    /// # Errors
    /// Propagates errors from `f` or returns [`MesoError::CorruptedData`] on corrupt tree structure.
    pub fn for_each_range<F>(&self, start_key: K, end_key: K, mut f: F) -> Result<(), MesoError>
    where
        F: FnMut(K, &CellValue) -> Result<bool, MesoError>,
    {
        if start_key > end_key {
            return Ok(());
        }

        let mut stack = [(0u32, 0usize); MAX_TREE_DEPTH];
        let mut stack_len = 0usize;
        let mut current_page_id = self.root_page_id;
        let mut depth = 0usize;

        // 1. Descend to the first candidate leaf while recording parent cursor frames
        loop {
            if depth >= MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "BTreeSnapshot::for_each_range descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                )));
            }

            let node = self.pager.get_node::<K>(current_page_id)?;
            let num_cells = usize::from(node.header.num_cells);
            if num_cells == 0 {
                return Ok(());
            }

            if node.header.is_leaf == 1 {
                break;
            }

            let child_idx = node.keys[..num_cells]
                .partition_point(|k| *k <= start_key)
                .saturating_sub(1);

            stack[stack_len] = (current_page_id, child_idx);
            stack_len += 1;
            current_page_id = node.values[child_idx].child_page_id()?;
            depth += 1;
        }

        // 2. Scan leaves and advance across subtrees via the zero-allocation parent stack
        let mut is_first_leaf = true;

        'leaf_scan: loop {
            let node = self.pager.get_node::<K>(current_page_id)?;
            if node.header.is_leaf != 1 {
                return Err(MesoError::CorruptedData(format!(
                    "Non-leaf page {current_page_id} encountered during for_each_range leaf traversal"
                )));
            }
            let num_cells = usize::from(node.header.num_cells);

            let start_idx = if is_first_leaf {
                is_first_leaf = false;
                node.keys[..num_cells].partition_point(|k| *k < start_key)
            } else {
                0
            };

            for i in start_idx..num_cells {
                let key = node.keys[i];
                if key > end_key {
                    return Ok(());
                }
                if node.values[i].type_tag != TAG_TOMBSTONE && !f(key, &node.values[i])? {
                    return Ok(());
                }
            }

            while stack_len > 0 {
                stack_len -= 1;
                let (parent_id, child_idx) = stack[stack_len];
                let parent = self.pager.get_node::<K>(parent_id)?;
                let p_cells = usize::from(parent.header.num_cells);
                let next_idx = child_idx + 1;

                if next_idx < p_cells {
                    if parent.keys[next_idx] > end_key {
                        return Ok(());
                    }

                    stack[stack_len] = (parent_id, next_idx);
                    stack_len += 1;
                    current_page_id = parent.values[next_idx].child_page_id()?;

                    loop {
                        if stack_len >= MAX_TREE_DEPTH {
                            return Err(MesoError::CorruptedData(format!(
                                "BTreeSnapshot::for_each_range descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                            )));
                        }
                        let sub_node = self.pager.get_node::<K>(current_page_id)?;
                        if sub_node.header.is_leaf == 1 {
                            break;
                        }
                        let sub_cells = usize::from(sub_node.header.num_cells);
                        if sub_cells == 0 {
                            return Err(MesoError::CorruptedData(format!(
                                "Empty internal node {current_page_id} encountered during for_each_range"
                            )));
                        }
                        stack[stack_len] = (current_page_id, 0);
                        stack_len += 1;
                        current_page_id = sub_node.values[0].child_page_id()?;
                    }

                    continue 'leaf_scan;
                }
            }

            break;
        }

        Ok(())
    }

    /// Collects all live `(K, CellValue)` entries in `[start_key..=end_key]` into a `Vec`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if traversal encounters corrupt pages.
    pub fn range_scan(&self, start_key: K, end_key: K) -> Result<Vec<(K, CellValue)>, MesoError> {
        let mut results = Vec::new();
        self.for_each_range(start_key, end_key, |k, cell| {
            results.push((k, *cell));
            Ok(true)
        })?;
        Ok(results)
    }

    /// Decodes a [`CellValue`] from this snapshot's immutable [`ReadPager`].
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] on invalid tags, UTF-8 errors, or corrupt overflow chains.
    pub fn decode_value(&self, cell: &CellValue) -> Result<Value, MesoError> {
        let max_hops = self.pager.num_pages as usize;
        decode_cell_with(cell, max_hops, |pid| self.pager.get_overflow(pid))
    }

    /// Returns the maximum live (non-tombstoned) key in O(log N) by descending the rightmost
    /// spine (`child_idx = num_cells - 1`) using a stack-allocated parent cursor, backtracking
    /// left only if an entire leaf is tombstoned.
    pub fn last_live_key(&self) -> Result<Option<K>, MesoError> {
        let mut stack = [(0u32, 0usize); MAX_TREE_DEPTH];
        let mut stack_len = 0usize;
        let mut current_page_id = self.root_page_id;
        let mut depth = 0usize;

        // 1. Descend child_idx = num_cells - 1 to the rightmost leaf
        loop {
            if depth >= MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "BTreeSnapshot::last_live_key descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                )));
            }

            let node = self.pager.get_node::<K>(current_page_id)?;
            let num_cells = usize::from(node.header.num_cells);
            if num_cells == 0 {
                if depth == 0 && node.header.is_leaf == 1 {
                    return Ok(None);
                }
                return Err(MesoError::CorruptedData(format!(
                    "Empty non-root or internal node {current_page_id} encountered during last_live_key"
                )));
            }

            if node.header.is_leaf == 1 {
                break;
            }

            let child_idx = num_cells - 1;
            stack[stack_len] = (current_page_id, child_idx);
            stack_len += 1;
            current_page_id = node.values[child_idx].child_page_id()?;
            depth += 1;
        }

        // 2. Scan leaf right-to-left; walk left via parent stack only if entirely tombstoned
        'leaf_scan: loop {
            let node = self.pager.get_node::<K>(current_page_id)?;
            if node.header.is_leaf != 1 {
                return Err(MesoError::CorruptedData(format!(
                    "Non-leaf page {current_page_id} encountered during last_live_key leaf traversal"
                )));
            }
            let num_cells = usize::from(node.header.num_cells);
            for i in (0..num_cells).rev() {
                if node.values[i].type_tag != TAG_TOMBSTONE {
                    return Ok(Some(node.keys[i]));
                }
            }

            while stack_len > 0 {
                stack_len -= 1;
                let (parent_id, child_idx) = stack[stack_len];
                if child_idx > 0 {
                    let parent = self.pager.get_node::<K>(parent_id)?;
                    let prev_idx = child_idx - 1;
                    if prev_idx >= usize::from(parent.header.num_cells) {
                        return Err(MesoError::CorruptedData(format!(
                            "Parent node {parent_id} child index {prev_idx} out of bounds"
                        )));
                    }

                    stack[stack_len] = (parent_id, prev_idx);
                    stack_len += 1;
                    current_page_id = parent.values[prev_idx].child_page_id()?;

                    loop {
                        if stack_len >= MAX_TREE_DEPTH {
                            return Err(MesoError::CorruptedData(format!(
                                "BTreeSnapshot::last_live_key descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                            )));
                        }
                        let sub_node = self.pager.get_node::<K>(current_page_id)?;
                        if sub_node.header.is_leaf == 1 {
                            break;
                        }
                        let sub_cells = usize::from(sub_node.header.num_cells);
                        if sub_cells == 0 {
                            return Err(MesoError::CorruptedData(format!(
                                "Empty internal node {current_page_id} encountered during last_live_key"
                            )));
                        }
                        let rightmost_idx = sub_cells - 1;
                        stack[stack_len] = (current_page_id, rightmost_idx);
                        stack_len += 1;
                        current_page_id = sub_node.values[rightmost_idx].child_page_id()?;
                    }

                    continue 'leaf_scan;
                }
            }

            return Ok(None);
        }
    }

    /// Returns the maximum live (non-tombstoned) key present in the B+Tree, if any.
    #[inline]
    pub fn max_key(&self) -> Result<Option<K>, MesoError> {
        self.last_live_key()
    }
}

// ==============================================================================
// 4. Covering Index Quartet (EAVT, AEVT, AVET, VAET)
// ==============================================================================

// --- 4.1 EavtIndex / EavtSnapshot ---

/// Mutable `EAVT` (`Entity -> Attribute -> Value`) `CoW` `B+Tree` index for "Now" state.
pub struct EavtIndex {
    pub core: CowBTree<EavtKey>,
}

/// Lock-free MVCC snapshot of [`EavtIndex`].
#[derive(Clone)]
pub struct EavtSnapshot {
    pub core: BTreeSnapshot<EavtKey>,
}

impl EavtIndex {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        Ok(Self {
            core: CowBTree::open(path)?,
        })
    }

    pub fn put_one(&mut self, e: EntityId, a: AttributeId, v: &Value) -> Result<(), MesoError> {
        self.core.put_value(EavtKey::one(e, a), v)
    }

    pub fn delete_one(&mut self, e: EntityId, a: AttributeId) -> Result<(), MesoError> {
        self.core.delete_key(EavtKey::one(e, a))
    }

    pub fn put_many(&mut self, e: EntityId, a: AttributeId, v: &Value) -> Result<(), MesoError> {
        self.core.put_value(EavtKey::many(e, a, v), v)
    }

    pub fn delete_many(&mut self, e: EntityId, a: AttributeId, v: &Value) -> Result<(), MesoError> {
        self.core.delete_key(EavtKey::many(e, a, v))
    }

    pub fn get_one(&self, e: EntityId, a: AttributeId) -> Result<Option<Value>, MesoError> {
        if let Some(cell) = self.core.get_kv(EavtKey::one(e, a))? {
            Ok(Some(self.core.decode_value(&cell)?))
        } else {
            Ok(None)
        }
    }

    pub fn flush(&mut self) -> Result<(), MesoError> {
        self.core.flush()
    }

    pub fn snapshot(&self) -> EavtSnapshot {
        EavtSnapshot {
            core: self.core.snapshot(),
        }
    }

    // --- Phase 2A Compatibility Shims for NowIndex (`db.rs` / `transactor.rs` wired in Phase 2B) ---

    #[inline]
    pub fn get(&self, e: EntityId, a: AttributeId) -> Result<Option<Value>, MesoError> {
        self.get_one(e, a)
    }

    #[inline]
    pub fn put(&mut self, e: EntityId, a: AttributeId, v: &Value) -> Result<(), MesoError> {
        self.put_one(e, a, v)
    }

    #[inline]
    pub fn delete(&mut self, e: EntityId, a: AttributeId) -> Result<(), MesoError> {
        self.delete_one(e, a)
    }

    pub fn evict_entity<P: AsRef<Path>>(
        &mut self,
        path: P,
        entity_id: EntityId,
    ) -> Result<(), MesoError> {
        let ref_val = Value::Ref(entity_id);
        let min_key = EavtKey {
            e: 0,
            a: 0,
            _pad: 0,
            v_hi: 0,
            v_lo: 0,
        };
        let max_key = EavtKey {
            e: u64::MAX,
            a: u32::MAX,
            _pad: 0,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        self.core
            .compact_file_filtered(path, min_key, max_key, |k, v| {
                k.e != entity_id && v != Some(&ref_val)
            })
    }
}

impl EavtSnapshot {
    #[inline]
    pub fn get_one_cell(
        &self,
        e: EntityId,
        a: AttributeId,
    ) -> Result<Option<CellValue>, MesoError> {
        self.core.get_kv(EavtKey::one(e, a))
    }

    pub fn get_one(&self, e: EntityId, a: AttributeId) -> Result<Option<Value>, MesoError> {
        if let Some(cell) = self.get_one_cell(e, a)? {
            Ok(Some(self.core.decode_value(&cell)?))
        } else {
            Ok(None)
        }
    }

    pub fn get_many(&self, e: EntityId, a: AttributeId) -> Result<Vec<Value>, MesoError> {
        let start = EavtKey {
            e,
            a,
            _pad: 0,
            v_hi: 0,
            v_lo: 0,
        };
        let end = EavtKey {
            e,
            a,
            _pad: 0,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        let mut out = Vec::new();
        self.core.for_each_range(start, end, |_, cell| {
            out.push(self.core.decode_value(cell)?);
            Ok(true)
        })?;
        Ok(out)
    }

    pub fn scan_entity(&self, e: EntityId) -> Result<Vec<(AttributeId, Value)>, MesoError> {
        let start = EavtKey {
            e,
            a: 0,
            _pad: 0,
            v_hi: 0,
            v_lo: 0,
        };
        let end = EavtKey {
            e,
            a: u32::MAX,
            _pad: 0,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        let mut out = Vec::new();
        self.core.for_each_range(start, end, |k, cell| {
            out.push((k.a, self.core.decode_value(cell)?));
            Ok(true)
        })?;
        Ok(out)
    }

    pub fn for_each_entity_range<F>(
        &self,
        start_e: EntityId,
        end_e: EntityId,
        a: AttributeId,
        mut f: F,
    ) -> Result<(), MesoError>
    where
        F: FnMut(EntityId, &CellValue) -> Result<bool, MesoError>,
    {
        if start_e > end_e {
            return Ok(());
        }
        let start = EavtKey {
            e: start_e,
            a,
            _pad: 0,
            v_hi: 0,
            v_lo: 0,
        };
        let end = EavtKey {
            e: end_e,
            a,
            _pad: 0,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        self.core.for_each_range(
            start,
            end,
            |k, cell| {
                if k.a == a { f(k.e, cell) } else { Ok(true) }
            },
        )
    }

    pub fn range_scan_entities(
        &self,
        start_e: EntityId,
        end_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<(EntityId, Value)>, MesoError> {
        let mut out = Vec::new();
        self.for_each_entity_range(start_e, end_e, a, |e, cell| {
            out.push((e, self.core.decode_value(cell)?));
            Ok(true)
        })?;
        Ok(out)
    }

    /// Returns the highest live `EntityId` recorded in the EAVT B+Tree, if non-empty.
    pub fn max_entity_id(&self) -> Result<Option<EntityId>, MesoError> {
        Ok(self.core.last_live_key()?.map(|k| k.e))
    }

    // --- Phase 2A Compatibility Shims for NowIndexSnapshot ---

    #[inline]
    pub fn get(&self, e: EntityId, a: AttributeId) -> Result<Option<Value>, MesoError> {
        self.get_one(e, a)
    }

    #[inline]
    pub fn range_scan(
        &self,
        start_e: EntityId,
        end_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<(EntityId, Value)>, MesoError> {
        self.range_scan_entities(start_e, end_e, a)
    }
}

// --- 4.2 AevtIndex / AevtSnapshot ---

/// Mutable `AEVT` (`Attribute -> Entity -> Value`) `CoW` `B+Tree` index for attribute-wide scans.
pub struct AevtIndex {
    pub core: CowBTree<AevtKey>,
}

/// Lock-free MVCC snapshot of [`AevtIndex`].
#[derive(Clone)]
pub struct AevtSnapshot {
    pub core: BTreeSnapshot<AevtKey>,
}

impl AevtIndex {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        Ok(Self {
            core: CowBTree::open(path)?,
        })
    }

    pub fn put_one(&mut self, a: AttributeId, e: EntityId, v: &Value) -> Result<(), MesoError> {
        self.core.put_value(AevtKey::one(a, e), v)
    }

    pub fn delete_one(&mut self, a: AttributeId, e: EntityId) -> Result<(), MesoError> {
        self.core.delete_key(AevtKey::one(a, e))
    }

    pub fn put_many(&mut self, a: AttributeId, e: EntityId, v: &Value) -> Result<(), MesoError> {
        self.core.put_value(AevtKey::many(a, e, v), v)
    }

    pub fn delete_many(&mut self, a: AttributeId, e: EntityId, v: &Value) -> Result<(), MesoError> {
        self.core.delete_key(AevtKey::many(a, e, v))
    }

    pub fn flush(&mut self) -> Result<(), MesoError> {
        self.core.flush()
    }

    pub fn snapshot(&self) -> AevtSnapshot {
        AevtSnapshot {
            core: self.core.snapshot(),
        }
    }

    pub fn evict_entity<P: AsRef<Path>>(
        &mut self,
        path: P,
        entity_id: EntityId,
    ) -> Result<(), MesoError> {
        let ref_val = Value::Ref(entity_id);
        let min_key = AevtKey {
            a: 0,
            _pad: 0,
            e: 0,
            v_hi: 0,
            v_lo: 0,
        };
        let max_key = AevtKey {
            a: u32::MAX,
            _pad: 0,
            e: u64::MAX,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        self.core
            .compact_file_filtered(path, min_key, max_key, |k, v| {
                k.e != entity_id && v != Some(&ref_val)
            })
    }
}

impl AevtSnapshot {
    pub fn attr_cursor(&self, a: AttributeId) -> Result<BTreeRangeCursor<'_, AevtKey>, MesoError> {
        let start = AevtKey {
            a,
            _pad: 0,
            e: 0,
            v_hi: 0,
            v_lo: 0,
        };
        let end = AevtKey {
            a,
            _pad: 0,
            e: u64::MAX,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        self.core.range_cursor(start, end)
    }

    pub fn get_one(&self, a: AttributeId, e: EntityId) -> Result<Option<Value>, MesoError> {
        if let Some(cell) = self.core.get_kv(AevtKey::one(a, e))? {
            Ok(Some(self.core.decode_value(&cell)?))
        } else {
            Ok(None)
        }
    }

    pub fn get_many(&self, a: AttributeId, e: EntityId) -> Result<Vec<Value>, MesoError> {
        let start = AevtKey {
            a,
            _pad: 0,
            e,
            v_hi: 0,
            v_lo: 0,
        };
        let end = AevtKey {
            a,
            _pad: 0,
            e,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        let mut out = Vec::new();
        self.core.for_each_range(start, end, |_, cell| {
            out.push(self.core.decode_value(cell)?);
            Ok(true)
        })?;
        Ok(out)
    }

    pub fn for_each_attr_range<F>(
        &self,
        a: AttributeId,
        start_e: EntityId,
        end_e: EntityId,
        mut f: F,
    ) -> Result<(), MesoError>
    where
        F: FnMut(EntityId, &CellValue) -> Result<bool, MesoError>,
    {
        if start_e > end_e {
            return Ok(());
        }
        let start = AevtKey {
            a,
            _pad: 0,
            e: start_e,
            v_hi: 0,
            v_lo: 0,
        };
        let end = AevtKey {
            a,
            _pad: 0,
            e: end_e,
            v_hi: u64::MAX,
            v_lo: u64::MAX,
        };
        self.core.for_each_range(start, end, |k, cell| f(k.e, cell))
    }

    pub fn for_each_attr<F>(&self, a: AttributeId, f: F) -> Result<(), MesoError>
    where
        F: FnMut(EntityId, &CellValue) -> Result<bool, MesoError>,
    {
        self.for_each_attr_range(a, 0, u64::MAX, f)
    }

    pub fn scan_attr(&self, a: AttributeId) -> Result<Vec<(EntityId, Value)>, MesoError> {
        self.range_scan(a, 0, u64::MAX)
    }

    pub fn range_scan(
        &self,
        a: AttributeId,
        start_e: EntityId,
        end_e: EntityId,
    ) -> Result<Vec<(EntityId, Value)>, MesoError> {
        let mut out = Vec::new();
        self.for_each_attr_range(a, start_e, end_e, |e, cell| {
            out.push((e, self.core.decode_value(cell)?));
            Ok(true)
        })?;
        Ok(out)
    }
}

// --- 4.3 AvetIndex / AvetSnapshot (Covering Value Index) ---

/// Mutable `AVET` (`Attribute -> Value -> Entity`) covering value index supporting equality and range scans.
pub struct AvetIndex {
    pub core: CowBTree<AvetKey>,
}

/// Lock-free MVCC snapshot of [`AvetIndex`].
#[derive(Clone)]
pub struct AvetSnapshot {
    pub core: BTreeSnapshot<AvetKey>,
}

impl AvetIndex {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        Ok(Self {
            core: CowBTree::open(path)?,
        })
    }

    pub fn put(
        &mut self,
        a: AttributeId,
        v: &Value,
        e: EntityId,
        is_add: bool,
    ) -> Result<(), MesoError> {
        let key = AvetKey::new(a, v, e);
        if is_add {
            self.core.put_value(key, v)
        } else {
            self.core.delete_key(key)
        }
    }

    pub fn flush(&mut self) -> Result<(), MesoError> {
        self.core.flush()
    }

    pub fn snapshot(&self) -> AvetSnapshot {
        AvetSnapshot {
            core: self.core.snapshot(),
        }
    }

    pub fn evict_entity<P: AsRef<Path>>(
        &mut self,
        path: P,
        entity_id: EntityId,
    ) -> Result<(), MesoError> {
        let ref_val = Value::Ref(entity_id);
        let min_key = AvetKey {
            a: 0,
            _pad: 0,
            v_sort: 0,
            v_tie: 0,
            e: 0,
        };
        let max_key = AvetKey {
            a: u32::MAX,
            _pad: 0,
            v_sort: u64::MAX,
            v_tie: u64::MAX,
            e: u64::MAX,
        };
        self.core
            .compact_file_filtered(path, min_key, max_key, |k, v| {
                k.e != entity_id && v != Some(&ref_val)
            })
    }
}

impl AvetSnapshot {
    pub fn get_exact(&self, a: AttributeId, v: &Value) -> Result<Vec<EntityId>, MesoError> {
        let v_sort = encode_value_sort_key(v);
        #[allow(
            clippy::cast_possible_truncation,
            reason = "intentional low 64-bit tie-breaker from 128-bit value hash"
        )]
        let v_tie = crate::bitmap::hash_value(v) as u64;

        let start = AvetKey {
            a,
            _pad: 0,
            v_sort,
            v_tie,
            e: 0,
        };
        let end = AvetKey {
            a,
            _pad: 0,
            v_sort,
            v_tie,
            e: u64::MAX,
        };

        let mut matches = Vec::new();
        self.core.for_each_range(start, end, |k, cell| {
            let decoded = self.core.decode_value(cell)?;
            if decoded == *v {
                matches.push(k.e);
            }
            Ok(true)
        })?;
        Ok(matches)
    }

    pub fn range_scan_values(
        &self,
        a: AttributeId,
        v_min_sort: u64,
        v_max_sort: u64,
    ) -> Result<Vec<(EntityId, Value)>, MesoError> {
        let start = AvetKey {
            a,
            _pad: 0,
            v_sort: v_min_sort,
            v_tie: 0,
            e: 0,
        };
        let end = AvetKey {
            a,
            _pad: 0,
            v_sort: v_max_sort,
            v_tie: u64::MAX,
            e: u64::MAX,
        };

        let mut out = Vec::new();
        self.core.for_each_range(start, end, |k, cell| {
            out.push((k.e, self.core.decode_value(cell)?));
            Ok(true)
        })?;
        Ok(out)
    }

    // --- Phase 2A Compatibility Shim for AvtIndexSnapshot (`db.rs` wired in Phase 2B) ---

    pub fn range_scan(
        &self,
        a: AttributeId,
        v_min_sort: u64,
        v_max_sort: u64,
    ) -> Result<Vec<EntityId>, MesoError> {
        let pairs = self.range_scan_values(a, v_min_sort, v_max_sort)?;
        Ok(pairs.into_iter().map(|(e, _)| e).collect())
    }
}

// --- 4.4 VaetIndex / VaetSnapshot (Reverse Reference Graph Index) ---

/// Mutable `VAET` (`TargetEntity -> Attribute -> SourceEntity`) reverse-reference graph index.
pub struct VaetIndex {
    pub core: CowBTree<VaetKey>,
}

/// Lock-free MVCC snapshot of [`VaetIndex`].
#[derive(Clone)]
pub struct VaetSnapshot {
    pub core: BTreeSnapshot<VaetKey>,
}

impl VaetIndex {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        Ok(Self {
            core: CowBTree::open(path)?,
        })
    }

    pub fn put(
        &mut self,
        target_e: EntityId,
        a: AttributeId,
        source_e: EntityId,
        is_add: bool,
    ) -> Result<(), MesoError> {
        let key = VaetKey::new(target_e, a, source_e);
        let cell = if is_add {
            CellValue::unit()
        } else {
            CellValue::tombstone()
        };
        self.core.put_kv(key, cell)
    }

    pub fn flush(&mut self) -> Result<(), MesoError> {
        self.core.flush()
    }

    pub fn snapshot(&self) -> VaetSnapshot {
        VaetSnapshot {
            core: self.core.snapshot(),
        }
    }

    pub fn evict_entity<P: AsRef<Path>>(
        &mut self,
        path: P,
        entity_id: EntityId,
    ) -> Result<(), MesoError> {
        let min_key = VaetKey::new(0, 0, 0);
        let max_key = VaetKey::new(u64::MAX, u32::MAX, u64::MAX);
        self.core
            .compact_file_filtered(path, min_key, max_key, |k, _| {
                k.target_e != entity_id && k.source_e != entity_id
            })
    }
}

impl VaetSnapshot {
    pub fn get_reverse_refs(
        &self,
        target_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<EntityId>, MesoError> {
        let start = VaetKey::new(target_e, a, 0);
        let end = VaetKey::new(target_e, a, u64::MAX);
        let mut out = Vec::new();
        self.core.for_each_range(start, end, |k, _| {
            out.push(k.source_e);
            Ok(true)
        })?;
        Ok(out)
    }

    pub fn get_all_reverse_refs(
        &self,
        target_e: EntityId,
    ) -> Result<Vec<(AttributeId, EntityId)>, MesoError> {
        let start = VaetKey::new(target_e, 0, 0);
        let end = VaetKey::new(target_e, u32::MAX, u64::MAX);
        let mut out = Vec::new();
        self.core.for_each_range(start, end, |k, _| {
            out.push((k.a, k.source_e));
            Ok(true)
        })?;
        Ok(out)
    }
}

pub type NowIndex = EavtIndex;
pub type NowIndexSnapshot = EavtSnapshot;
pub type AvtIndex = AvetIndex;
pub type AvtIndexSnapshot = AvetSnapshot;

/// Stateful, zero-allocation forward cursor over an inclusive key range of a [`BTreeSnapshot`].
///
/// Maintains a fixed-size parent stack (`[_; MAX_TREE_DEPTH]`) to cross leaf boundaries without
/// sibling pointers and skips `TAG_TOMBSTONE` cells transparently.
pub struct BTreeRangeCursor<'a, K: BTreeKey> {
    pager: &'a ReadPager,
    end_key: K,
    stack: [(u32, usize); MAX_TREE_DEPTH],
    stack_len: usize,
    leaf_page_id: u32,
    leaf_idx: usize,
    finished: bool,
}

impl<'a, K: BTreeKey> BTreeRangeCursor<'a, K> {
    fn new(
        pager: &'a ReadPager,
        root_page_id: u32,
        start_key: K,
        end_key: K,
    ) -> Result<Self, MesoError> {
        if start_key > end_key {
            return Ok(Self {
                pager,
                end_key,
                stack: [(0, 0); MAX_TREE_DEPTH],
                stack_len: 0,
                leaf_page_id: 0,
                leaf_idx: 0,
                finished: true,
            });
        }

        let mut stack = [(0u32, 0usize); MAX_TREE_DEPTH];
        let mut stack_len = 0usize;
        let mut current_page_id = root_page_id;
        let mut depth = 0usize;

        loop {
            if depth >= MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "BTreeRangeCursor descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                )));
            }

            let node = pager.get_node::<K>(current_page_id)?;
            let num_cells = usize::from(node.header.num_cells);
            if num_cells == 0 {
                return Ok(Self {
                    pager,
                    end_key,
                    stack,
                    stack_len: 0,
                    leaf_page_id: 0,
                    leaf_idx: 0,
                    finished: true,
                });
            }

            if node.header.is_leaf == 1 {
                let leaf_idx = node.keys[..num_cells].partition_point(|k| *k < start_key);
                return Ok(Self {
                    pager,
                    end_key,
                    stack,
                    stack_len,
                    leaf_page_id: current_page_id,
                    leaf_idx,
                    finished: false,
                });
            }

            let child_idx = node.keys[..num_cells]
                .partition_point(|k| *k <= start_key)
                .saturating_sub(1);

            stack[stack_len] = (current_page_id, child_idx);
            stack_len += 1;
            current_page_id = node.values[child_idx].child_page_id()?;
            depth += 1;
        }
    }

    /// Advances the cursor and returns the next live `(K, CellValue)` within `end_key`, or `Ok(None)` when exhausted.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if a non-leaf page, empty internal node, or depth overflow is encountered.
    pub fn next_entry(&mut self) -> Result<Option<(K, CellValue)>, MesoError> {
        while !self.finished {
            let node = self.pager.get_node::<K>(self.leaf_page_id)?;
            if node.header.is_leaf != 1 {
                return Err(MesoError::CorruptedData(format!(
                    "Non-leaf page {} encountered during BTreeRangeCursor traversal",
                    self.leaf_page_id
                )));
            }
            let num_cells = usize::from(node.header.num_cells);

            while self.leaf_idx < num_cells {
                let idx = self.leaf_idx;
                self.leaf_idx += 1;
                let key = node.keys[idx];
                if key > self.end_key {
                    self.finished = true;
                    return Ok(None);
                }
                let cell = node.values[idx];
                if cell.type_tag != TAG_TOMBSTONE {
                    return Ok(Some((key, cell)));
                }
            }

            let mut advanced = false;
            while self.stack_len > 0 {
                self.stack_len -= 1;
                let (parent_id, child_idx) = self.stack[self.stack_len];
                let parent = self.pager.get_node::<K>(parent_id)?;
                let p_cells = usize::from(parent.header.num_cells);
                let next_idx = child_idx + 1;

                if next_idx < p_cells {
                    if parent.keys[next_idx] > self.end_key {
                        self.finished = true;
                        return Ok(None);
                    }

                    self.stack[self.stack_len] = (parent_id, next_idx);
                    self.stack_len += 1;
                    let mut next_page_id = parent.values[next_idx].child_page_id()?;

                    loop {
                        if self.stack_len >= MAX_TREE_DEPTH {
                            return Err(MesoError::CorruptedData(format!(
                                "BTreeRangeCursor descent exceeded MAX_TREE_DEPTH ({MAX_TREE_DEPTH})"
                            )));
                        }
                        let sub_node = self.pager.get_node::<K>(next_page_id)?;
                        if sub_node.header.is_leaf == 1 {
                            break;
                        }
                        let sub_cells = usize::from(sub_node.header.num_cells);
                        if sub_cells == 0 {
                            return Err(MesoError::CorruptedData(format!(
                                "Empty internal node {next_page_id} encountered during BTreeRangeCursor"
                            )));
                        }
                        self.stack[self.stack_len] = (next_page_id, 0);
                        self.stack_len += 1;
                        next_page_id = sub_node.values[0].child_page_id()?;
                    }

                    self.leaf_page_id = next_page_id;
                    self.leaf_idx = 0;
                    advanced = true;
                    break;
                }
            }

            if !advanced {
                self.finished = true;
            }
        }

        Ok(None)
    }
}

impl<K: BTreeKey> BTreeSnapshot<K> {
    /// Creates a lazy, zero-allocation [`BTreeRangeCursor`] over `[start_key..=end_key]`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if initial descent to `start_key` hits a corrupt page.
    pub fn range_cursor(
        &self,
        start_key: K,
        end_key: K,
    ) -> Result<BTreeRangeCursor<'_, K>, MesoError> {
        BTreeRangeCursor::new(&self.pager, self.root_page_id, start_key, end_key)
    }
}
