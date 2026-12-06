// mesodb-core/src/btree.rs

use bytemuck::Zeroable;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
};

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

pub const MAX_TREE_DEPTH: usize = 32;

type RetiredGeneration = (Arc<memmap2::Mmap>, Vec<u32>);

// ==============================================================================
// Dual Ping-Pong Metapage & Freelist Helpers
// ==============================================================================

fn parse_valid_metapage(page_bytes: &[u8; PAGE_SIZE]) -> Result<MetaPage, MesoError> {
    verify_page_crc(page_bytes)?;
    let meta: &MetaPage = bytemuck::try_from_bytes(page_bytes).map_err(|e| {
        MesoError::CorruptedData(format!("MetaPage alignment or size error: {}", e))
    })?;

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

    Ok(*meta)
}

fn load_metapages_and_freelist(
    write_pager: &mut WritePager,
) -> Result<(u64, u32, Vec<u32>), MesoError> {
    let mut buf0 = [0u8; PAGE_SIZE];
    let mut buf1 = [0u8; PAGE_SIZE];

    let res0 = write_pager
        .read_page_bytes(0, &mut buf0)
        .and_then(|()| parse_valid_metapage(&buf0));
    let res1 = write_pager
        .read_page_bytes(1, &mut buf1)
        .and_then(|()| parse_valid_metapage(&buf1));

    let winning_meta = match (res0, res1) {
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

    while chain_head != 0 {
        if chain_head < FIRST_DATA_PAGE_ID || chain_head >= winning_meta.next_page_id {
            return Err(MesoError::CorruptedData(format!(
                "FreeListPage {} out of valid range [{}..{})",
                chain_head, FIRST_DATA_PAGE_ID, winning_meta.next_page_id
            )));
        }
        if !visited_chain.insert(chain_head) {
            return Err(MesoError::CorruptedData(format!(
                "Cycle detected in FreeListPage chain at page {}",
                chain_head
            )));
        }

        let mut page_buf = [0u8; PAGE_SIZE];
        write_pager.read_page_bytes(chain_head, &mut page_buf)?;
        verify_page_crc(&page_buf)?;

        let fl_page: &FreeListPage = bytemuck::try_from_bytes(&page_buf).map_err(|e| {
            MesoError::CorruptedData(format!(
                "FreeListPage alignment error at {}: {}",
                chain_head, e
            ))
        })?;

        if fl_page.page_type != PAGE_TYPE_FREELIST {
            return Err(MesoError::CorruptedData(format!(
                "Expected PAGE_TYPE_FREELIST ({}) at page {}, got {}",
                PAGE_TYPE_FREELIST, chain_head, fl_page.page_type
            )));
        }
        if (fl_page.count as usize) > FREELIST_PAGE_CAP {
            return Err(MesoError::CorruptedData(format!(
                "FreeListPage {} count {} exceeds cap {}",
                chain_head, fl_page.count, FREELIST_PAGE_CAP
            )));
        }

        let count = fl_page.count as usize;
        for &pid in &fl_page.pages[..count] {
            if pid >= FIRST_DATA_PAGE_ID && pid < winning_meta.next_page_id && seen_free.insert(pid)
            {
                free_pages.push(pid);
            }
        }

        let next = fl_page.next_page_id;
        if seen_free.insert(chain_head) {
            free_pages.push(chain_head);
        }
        chain_head = next;
    }

    Ok((winning_meta.tx_gen, winning_meta.root_page_id, free_pages))
}

fn persist_metapage_and_freelist(
    write_pager: &mut WritePager,
    tx_gen: u64,
    root_page_id: u32,
    live_free_pages: &mut Vec<u32>,
    retired_generations: &[RetiredGeneration],
) -> Result<(), MesoError> {
    live_free_pages.retain(|&pid| pid >= FIRST_DATA_PAGE_ID);

    let retired_count: usize = retired_generations
        .iter()
        .map(|(_, pages)| pages.iter().filter(|&&p| p >= FIRST_DATA_PAGE_ID).count())
        .sum();

    let mut chain_page_ids = Vec::new();

    // Pre-allocate freelist chain pages before building `all_free` so chain pages are never double-listed
    while live_free_pages.len() + retired_count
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

    let mut all_free = live_free_pages.clone();
    for (_, retired) in retired_generations {
        for &pid in retired {
            if pid >= FIRST_DATA_PAGE_ID {
                all_free.push(pid);
            }
        }
    }

    let mut chain_head = 0u32;
    if !chain_page_ids.is_empty() {
        let overflow_pages = all_free.split_off(METAPAGE_INLINE_FREE_CAP);
        for (chunk, &page_id) in overflow_pages
            .chunks(FREELIST_PAGE_CAP)
            .rev()
            .zip(chain_page_ids.iter().rev())
        {
            let mut fl_page = FreeListPage::zeroed();
            fl_page.page_type = PAGE_TYPE_FREELIST;
            fl_page.next_page_id = chain_head;
            fl_page.count = chunk.len() as u32;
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
    meta.inline_free_count = final_inline as u32;
    meta.freelist_chain_head = chain_head;
    meta.inline_free[..final_inline].copy_from_slice(&all_free[..final_inline]);

    let target_slot = (tx_gen % 2) as u32;
    write_pager.write_checked_page(target_slot, &mut meta)
}

// ==============================================================================
// Value <-> CellValue Decoding Helpers (Shared by CowBTree & BTreeSnapshot)
// ==============================================================================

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
                    "Invalid overflow start page_id {}",
                    current_page_id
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
                        "Overflow page {} chunk_len {} exceeds cap {}",
                        current_page_id, chunk_len, OVERFLOW_DATA_CAP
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
                    "CellValue inline_len {} exceeds INLINE_SSO_CAP ({})",
                    len, INLINE_SSO_CAP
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
            "Cannot decode non-data or unknown CellValue type_tag {}",
            other
        ))),
    }
}

// ==============================================================================
// 3. Unified Generic CowBTree<K> & BTreeSnapshot<K>
// ==============================================================================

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
}

impl<K: BTreeKey> CowBTree<K> {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        let mut write_pager = WritePager::open(path)?;
        let file_len = write_pager.file().metadata().map_err(MesoError::Io)?.len();

        let tx_gen;
        let root_page_id;
        let free_pages;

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
        } else {
            let (recovered_gen, recovered_root, recovered_free) =
                load_metapages_and_freelist(&mut write_pager)?;
            tx_gen = recovered_gen;
            root_page_id = recovered_root;
            free_pages = recovered_free;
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
        })
    }

    #[inline]
    pub fn get_node(&self, page_id: u32) -> Result<&NodePage<K>, MesoError> {
        if page_id < FIRST_DATA_PAGE_ID {
            return Err(MesoError::CorruptedData(format!(
                "Invalid node page_id {} (< FIRST_DATA_PAGE_ID)",
                page_id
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

    #[inline]
    pub fn get_overflow(&self, page_id: u32) -> Result<&OverflowPage, MesoError> {
        if page_id < FIRST_DATA_PAGE_ID {
            return Err(MesoError::CorruptedData(format!(
                "Invalid overflow page_id {} (< FIRST_DATA_PAGE_ID)",
                page_id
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

    pub fn reclaim_existing_overflow_if_any(&mut self, key: K) -> Result<(), MesoError> {
        if let Some(existing) = self.get_kv(key)? {
            if existing.inline_len == INLINE_LEN_OVERFLOW {
                let (mut current_page_id, _) = existing.overflow_meta();
                let max_hops =
                    (self.read_pager.num_pages as usize) + self.dirty_overflows.len() + 1;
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
        }
        Ok(())
    }

    fn write_overflow_chain(&mut self, bytes: &[u8]) -> Result<u32, MesoError> {
        let mut first_page_id = 0u32;
        let mut prev_page_id = 0u32;

        for (i, chunk) in bytes.chunks(OVERFLOW_DATA_CAP).enumerate() {
            let page_id = self.allocate_page();
            let mut overflow = OverflowPage::zeroed();
            overflow.page_type = PAGE_TYPE_OVERFLOW;
            overflow.length = chunk.len() as u32;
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
        }
    }

    fn encode_var_bytes(&mut self, type_tag: u8, bytes: &[u8]) -> Result<CellValue, MesoError> {
        if bytes.len() <= INLINE_SSO_CAP {
            let mut payload = [0u8; INLINE_SSO_CAP];
            payload[..bytes.len()].copy_from_slice(bytes);
            Ok(CellValue {
                type_tag,
                inline_len: bytes.len() as u8,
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

    pub fn decode_value(&self, cell: &CellValue) -> Result<Value, MesoError> {
        let max_hops = (self.read_pager.num_pages as usize) + self.dirty_overflows.len() + 1;
        decode_cell_with(cell, max_hops, |pid| self.get_overflow(pid))
    }

    pub fn put_value(&mut self, key: K, v: &Value) -> Result<(), MesoError> {
        self.reclaim_existing_overflow_if_any(key)?;
        let cell = self.encode_value(v)?;
        self.put_kv(key, cell)
    }

    pub fn delete_key(&mut self, key: K) -> Result<(), MesoError> {
        self.reclaim_existing_overflow_if_any(key)?;
        self.put_kv(key, CellValue::tombstone())
    }

    pub fn get_kv(&self, target_key: K) -> Result<Option<CellValue>, MesoError> {
        let mut current_page_id = self.root_page_id;
        let mut depth = 0usize;

        loop {
            depth += 1;
            if depth > MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "B+Tree descent exceeded MAX_TREE_DEPTH ({})",
                    MAX_TREE_DEPTH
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
            } else {
                let mut child_idx = node.keys[..num_cells].partition_point(|k| *k <= target_key);
                if child_idx > 0 {
                    child_idx -= 1;
                }
                current_page_id = node.values[child_idx].child_page_id()?;
            }
        }
    }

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

    fn insert_into_node(
        &mut self,
        page_id: u32,
        target_key: K,
        target_val: CellValue,
        depth: usize,
    ) -> Result<(u32, Option<(K, u32)>), MesoError> {
        if depth > MAX_TREE_DEPTH {
            return Err(MesoError::CorruptedData(format!(
                "B+Tree insert descent exceeded MAX_TREE_DEPTH ({})",
                MAX_TREE_DEPTH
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
                let right_sibling_of_left = new_node.header.right_sibling;

                let mut right_node = NodePage::<K>::zeroed();
                right_node.header.page_type = PAGE_TYPE_NODE;
                right_node.header.is_leaf = 1;
                right_node.header.num_cells = right_count as u16;
                right_node.header.right_sibling = right_sibling_of_left;
                right_node.keys[..right_count].copy_from_slice(&temp_keys[left_count..]);
                right_node.values[..right_count].copy_from_slice(&temp_vals[left_count..]);

                new_node.header.num_cells = left_count as u16;
                new_node.header.right_sibling = right_page_id;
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
                child_idx -= 1;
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

                    let mut right_node = NodePage::<K>::zeroed();
                    right_node.header.page_type = PAGE_TYPE_NODE;
                    right_node.header.is_leaf = 0;
                    right_node.header.num_cells = right_count as u16;
                    right_node.keys[..right_count].copy_from_slice(&temp_keys[left_count..]);
                    right_node.values[..right_count].copy_from_slice(&temp_vals[left_count..]);

                    new_node.header.num_cells = left_count as u16;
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
        let old_mmap = self.read_pager.mmap.clone();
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

        persist_metapage_and_freelist(
            &mut self.write_pager,
            self.tx_gen,
            self.root_page_id,
            &mut self.free_pages,
            &self.retired_generations,
        )?;
        self.write_pager.flush()?;

        // 5. Refresh ReadPager in case freelist chain pages extended the file
        self.read_pager = ReadPager::open(self.write_pager.file())?;
        self.reclaim_retired();

        self.dirty_nodes.clear();
        self.dirty_overflows.clear();

        Ok(())
    }

    pub fn snapshot(&self) -> BTreeSnapshot<K> {
        BTreeSnapshot {
            pager: self.read_pager.clone(),
            root_page_id: self.root_page_id,
            _marker: std::marker::PhantomData,
        }
    }
}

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
    pub fn get_kv(&self, target_key: K) -> Result<Option<CellValue>, MesoError> {
        let mut current_page_id = self.root_page_id;
        let mut depth = 0usize;

        loop {
            depth += 1;
            if depth > MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "BTreeSnapshot::get_kv exceeded MAX_TREE_DEPTH ({})",
                    MAX_TREE_DEPTH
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
            } else {
                let mut child_idx = node.keys[..num_cells].partition_point(|k| *k <= target_key);
                if child_idx > 0 {
                    child_idx -= 1;
                }
                current_page_id = node.values[child_idx].child_page_id()?;
            }
        }
    }

    pub fn range_scan(&self, start: K, end: K) -> Result<Vec<(K, CellValue)>, MesoError> {
        if start > end {
            return Ok(Vec::new());
        }

        let mut current_page_id = self.root_page_id;
        let mut depth = 0usize;

        // 1. Descend to the leaf page that could hold `start`
        loop {
            depth += 1;
            if depth > MAX_TREE_DEPTH {
                return Err(MesoError::CorruptedData(format!(
                    "BTreeSnapshot::range_scan descent exceeded MAX_TREE_DEPTH ({})",
                    MAX_TREE_DEPTH
                )));
            }

            let node = self.pager.get_node::<K>(current_page_id)?;
            let num_cells = usize::from(node.header.num_cells);
            if num_cells == 0 {
                return Ok(Vec::new());
            }

            if node.header.is_leaf == 1 {
                break;
            } else {
                let mut child_idx = node.keys[..num_cells].partition_point(|k| *k <= start);
                if child_idx > 0 {
                    child_idx -= 1;
                }
                current_page_id = node.values[child_idx].child_page_id()?;
            }
        }

        // 2. Walk leaf right_sibling pointers horizontally with cycle guard
        let mut results = Vec::new();
        let max_hops = self.pager.num_pages as usize;
        let mut hops = 0usize;
        let mut visited_leaves = HashSet::new();

        loop {
            hops += 1;
            if hops > max_hops || !visited_leaves.insert(current_page_id) {
                return Err(MesoError::CorruptedData(
                    "Cycle detected in leaf right_sibling chain during range_scan".into(),
                ));
            }

            let node = self.pager.get_node::<K>(current_page_id)?;
            if node.header.is_leaf != 1 {
                return Err(MesoError::CorruptedData(format!(
                    "Non-leaf page {} encountered in leaf sibling chain",
                    current_page_id
                )));
            }
            let num_cells = usize::from(node.header.num_cells);

            for i in 0..num_cells {
                let key = node.keys[i];
                if key > end {
                    return Ok(results);
                }
                if key >= start {
                    let cell = node.values[i];
                    if cell.type_tag != TAG_TOMBSTONE {
                        results.push((key, cell));
                    }
                }
            }

            if node.header.right_sibling == 0 {
                break;
            }
            current_page_id = node.header.right_sibling;
        }

        Ok(results)
    }

    pub fn decode_value(&self, cell: &CellValue) -> Result<Value, MesoError> {
        let max_hops = self.pager.num_pages as usize;
        decode_cell_with(cell, max_hops, |pid| self.pager.get_overflow(pid))
    }
}

// ==============================================================================
// 4. Covering Index Quartet (EAVT, AEVT, AVET, VAET)
// ==============================================================================

// --- 4.1 EavtIndex / EavtSnapshot ---

pub struct EavtIndex {
    pub core: CowBTree<EavtKey>,
}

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
}

impl EavtSnapshot {
    pub fn get_one(&self, e: EntityId, a: AttributeId) -> Result<Option<Value>, MesoError> {
        if let Some(cell) = self.core.get_kv(EavtKey::one(e, a))? {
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
        let kvs = self.core.range_scan(start, end)?;
        let mut out = Vec::with_capacity(kvs.len());
        for (_, cell) in kvs {
            out.push(self.core.decode_value(&cell)?);
        }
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
        let kvs = self.core.range_scan(start, end)?;
        let mut out = Vec::with_capacity(kvs.len());
        for (k, cell) in kvs {
            out.push((k.a, self.core.decode_value(&cell)?));
        }
        Ok(out)
    }

    pub fn range_scan_entities(
        &self,
        start_e: EntityId,
        end_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<(EntityId, Value)>, MesoError> {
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
        let kvs = self.core.range_scan(start, end)?;
        let mut out = Vec::with_capacity(kvs.len());
        for (k, cell) in kvs {
            if k.a == a {
                out.push((k.e, self.core.decode_value(&cell)?));
            }
        }
        Ok(out)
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

pub struct AevtIndex {
    pub core: CowBTree<AevtKey>,
}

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
}

impl AevtSnapshot {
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
        let kvs = self.core.range_scan(start, end)?;
        let mut out = Vec::with_capacity(kvs.len());
        for (_, cell) in kvs {
            out.push(self.core.decode_value(&cell)?);
        }
        Ok(out)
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
        let kvs = self.core.range_scan(start, end)?;
        let mut out = Vec::with_capacity(kvs.len());
        for (k, cell) in kvs {
            out.push((k.e, self.core.decode_value(&cell)?));
        }
        Ok(out)
    }
}

// --- 4.3 AvetIndex / AvetSnapshot (Covering Value Index) ---

pub struct AvetIndex {
    pub core: CowBTree<AvetKey>,
}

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
}

impl AvetSnapshot {
    pub fn get_exact(&self, a: AttributeId, v: &Value) -> Result<Vec<EntityId>, MesoError> {
        let v_sort = encode_value_sort_key(v);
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

        let kvs = self.core.range_scan(start, end)?;
        let mut matches = Vec::with_capacity(kvs.len());
        for (k, cell) in kvs {
            let decoded = self.core.decode_value(&cell)?;
            if decoded == *v {
                matches.push(k.e);
            }
        }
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

        let kvs = self.core.range_scan(start, end)?;
        let mut out = Vec::with_capacity(kvs.len());
        for (k, cell) in kvs {
            out.push((k.e, self.core.decode_value(&cell)?));
        }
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

pub struct VaetIndex {
    pub core: CowBTree<VaetKey>,
}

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
}

impl VaetSnapshot {
    pub fn get_reverse_refs(
        &self,
        target_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<EntityId>, MesoError> {
        let start = VaetKey::new(target_e, a, 0);
        let end = VaetKey::new(target_e, a, u64::MAX);
        let kvs = self.core.range_scan(start, end)?;
        Ok(kvs.into_iter().map(|(k, _)| k.source_e).collect())
    }

    pub fn get_all_reverse_refs(
        &self,
        target_e: EntityId,
    ) -> Result<Vec<(AttributeId, EntityId)>, MesoError> {
        let start = VaetKey::new(target_e, 0, 0);
        let end = VaetKey::new(target_e, u32::MAX, u64::MAX);
        let kvs = self.core.range_scan(start, end)?;
        Ok(kvs.into_iter().map(|(k, _)| (k.a, k.source_e)).collect())
    }
}

// ==============================================================================
// Phase 2A Type Aliases (Keeps `db.rs` & `transactor.rs` compiling until Phase 2B)
// ==============================================================================

pub type NowIndex = EavtIndex;
pub type NowIndexSnapshot = EavtSnapshot;
pub type AvtIndex = AvetIndex;
pub type AvtIndexSnapshot = AvetSnapshot;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::{encode_bytes_prefix, encode_decimal_sort_key, encode_f64, encode_i64};
    use std::{
        collections::BTreeSet,
        fs::OpenOptions,
        io::{Read, Seek, SeekFrom, Write},
        mem::size_of,
    };
    use tempfile::tempdir;

    // Compile-time 4096-byte guarantees across all Phase 2A page types
    const _: () = assert!(size_of::<MetaPage>() == 4096);
    const _: () = assert!(size_of::<NodePage<EavtKey>>() == 4096);
    const _: () = assert!(size_of::<NodePage<AevtKey>>() == 4096);
    const _: () = assert!(size_of::<NodePage<AvetKey>>() == 4096);
    const _: () = assert!(size_of::<NodePage<VaetKey>>() == 4096);
    const _: () = assert!(size_of::<OverflowPage>() == 4096);
    const _: () = assert!(size_of::<FreeListPage>() == 4096);

    // --------------------------------------------------------------------------
    // 1. Runtime + Compile-Time 4KB Page Layout Assertions
    // --------------------------------------------------------------------------
    #[test]
    fn test_1_page_sizes_and_key_layouts() {
        assert_eq!(size_of::<MetaPage>(), PAGE_SIZE);
        assert_eq!(size_of::<NodePage<EavtKey>>(), PAGE_SIZE);
        assert_eq!(size_of::<NodePage<AevtKey>>(), PAGE_SIZE);
        assert_eq!(size_of::<NodePage<AvetKey>>(), PAGE_SIZE);
        assert_eq!(size_of::<NodePage<VaetKey>>(), PAGE_SIZE);
        assert_eq!(size_of::<OverflowPage>(), PAGE_SIZE);
        assert_eq!(size_of::<FreeListPage>(), PAGE_SIZE);

        assert_eq!(size_of::<EavtKey>(), 32);
        assert_eq!(size_of::<AevtKey>(), 32);
        assert_eq!(size_of::<AvetKey>(), 32);
        assert_eq!(size_of::<VaetKey>(), 32);
        assert_eq!(size_of::<CellValue>(), 24);
    }

    // --------------------------------------------------------------------------
    // 2. Inline SSO & Overflow Boundary Tests (0, 22, 23, 4080, 10_000, Uuid, Decimal)
    // --------------------------------------------------------------------------
    #[test]
    fn test_2_sso_inline_and_overflow_boundaries() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sso_bounds.idx");
        let mut idx = EavtIndex::open(&path).unwrap();

        // Fresh bootstrap reserves Pages 0 & 1 (MetaPages) and Page 2 (root leaf) -> next_page_id == 3
        assert_eq!(idx.core.write_pager.next_page_id, 3);

        let s_0 = String::new();
        let s_22 = "A".repeat(22);
        let kw_22 = format!(":{}", "k".repeat(21)); // 22 bytes total
        let bytes_22 = vec![0x5Au8; 22];
        let uuid_val = [0xABu8; 16];
        let dec_val = Value::decimal(-123_456_789_012_345_678_901_234_567, 12);

        // Insert all inline-eligible types into the genesis root (dirty in-place on first COW)
        idx.put_one(1, 1, &Value::String(s_0.clone())).unwrap();
        let pages_after_first_root_cow = idx.core.write_pager.next_page_id;
        assert_eq!(
            idx.core.dirty_overflows.len(),
            0,
            "0-byte string must not allocate overflow pages"
        );

        idx.put_one(1, 2, &Value::String(s_22.clone())).unwrap();
        idx.put_one(1, 3, &Value::Keyword(kw_22.clone())).unwrap();
        idx.put_one(1, 4, &Value::Bytes(bytes_22.clone())).unwrap();
        idx.put_one(1, 5, &Value::Uuid(uuid_val)).unwrap();
        idx.put_one(1, 6, &dec_val).unwrap();
        idx.put_one(1, 7, &Value::Boolean(true)).unwrap();
        idx.put_one(1, 8, &Value::Int64(-999_999)).unwrap();
        idx.put_one(1, 9, &Value::Float64(3.125)).unwrap();
        idx.put_one(1, 10, &Value::Ref(777)).unwrap();
        idx.put_one(1, 11, &Value::Timestamp(1_700_000_000))
            .unwrap();

        // ZERO overflow pages may be allocated for any of the above (including Uuid & Decimal!)
        assert_eq!(idx.core.dirty_overflows.len(), 0);
        assert_eq!(
            idx.core.write_pager.next_page_id, pages_after_first_root_cow,
            "Uuid, Decimal, and <=22B strings/keywords/bytes must allocate zero overflow pages"
        );

        // 23-byte string -> crosses SSO boundary -> exactly 1 overflow page
        let s_23 = "B".repeat(23);
        let before_23 = idx.core.write_pager.next_page_id;
        idx.put_one(2, 1, &Value::String(s_23.clone())).unwrap();
        assert_eq!(idx.core.write_pager.next_page_id, before_23 + 1);

        // 4080-byte string (exact OVERFLOW_DATA_CAP) -> fits in 1 overflow page
        let s_4080 = "C".repeat(OVERFLOW_DATA_CAP);
        let before_4080 = idx.core.write_pager.next_page_id;
        idx.put_one(2, 2, &Value::String(s_4080.clone())).unwrap();
        assert_eq!(idx.core.write_pager.next_page_id, before_4080 + 1);

        // 10,000-byte string -> chains across ceil(10_000 / 4080) == 3 overflow pages
        let s_10000 = "D".repeat(10_000);
        let before_10000 = idx.core.write_pager.next_page_id;
        idx.put_one(2, 3, &Value::String(s_10000.clone())).unwrap();
        assert_eq!(idx.core.write_pager.next_page_id, before_10000 + 3);

        idx.flush().unwrap();
        drop(idx);

        // Reopen and verify every inline and overflow value round-trips bit-for-bit
        let reopened = EavtIndex::open(&path).unwrap();
        let snap = reopened.snapshot();
        assert_eq!(snap.get_one(1, 1).unwrap(), Some(Value::String(s_0)));
        assert_eq!(snap.get_one(1, 2).unwrap(), Some(Value::String(s_22)));
        assert_eq!(snap.get_one(1, 3).unwrap(), Some(Value::Keyword(kw_22)));
        assert_eq!(snap.get_one(1, 4).unwrap(), Some(Value::Bytes(bytes_22)));
        assert_eq!(snap.get_one(1, 5).unwrap(), Some(Value::Uuid(uuid_val)));
        assert_eq!(snap.get_one(1, 6).unwrap(), Some(dec_val));
        assert_eq!(snap.get_one(2, 1).unwrap(), Some(Value::String(s_23)));
        assert_eq!(snap.get_one(2, 2).unwrap(), Some(Value::String(s_4080)));
        assert_eq!(snap.get_one(2, 3).unwrap(), Some(Value::String(s_10000)));
    }

    // --------------------------------------------------------------------------
    // 3. Dual Metapage Ping-Pong Crash-Recovery Test
    // --------------------------------------------------------------------------
    #[test]
    fn test_3_dual_metapage_ping_pong_crash_recovery() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ping_pong_meta.idx");

        {
            let mut idx = EavtIndex::open(&path).unwrap();
            assert_eq!(idx.core.tx_gen, 1); // Bootstrap: Page 0 = gen 1, Page 1 = gen 0

            // Commit 1 -> tx_gen becomes 2 -> written to Page 0 (2 % 2 == 0)
            idx.put_one(100, 1, &Value::String("committed_v1".into()))
                .unwrap();
            idx.flush().unwrap();
            assert_eq!(idx.core.tx_gen, 2);

            // Commit 2 -> tx_gen becomes 3 -> written to Page 1 (3 % 2 == 1)
            idx.put_one(100, 1, &Value::String("committed_v2".into()))
                .unwrap();
            idx.put_one(200, 1, &Value::Int64(999)).unwrap();
            idx.flush().unwrap();
            assert_eq!(idx.core.tx_gen, 3);
        }

        // Simulate a torn write / crash mid-commit on Page 1 by overwriting Page 1 with garbage
        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            f.seek(SeekFrom::Start(PAGE_SIZE as u64)).unwrap();
            f.write_all(&[0xDEu8; PAGE_SIZE]).unwrap();
            f.sync_all().unwrap();
        }

        // Reopen: Page 1 fails CRC/magic validation, so Page 0 (tx_gen == 2) wins cleanly!
        let recovered = EavtIndex::open(&path).unwrap();
        assert_eq!(recovered.core.tx_gen, 2);
        let snap = recovered.snapshot();
        assert_eq!(
            snap.get_one(100, 1).unwrap(),
            Some(Value::String("committed_v1".into()))
        );
        assert_eq!(snap.get_one(200, 1).unwrap(), None);
        drop(snap);
        drop(recovered);

        // Now corrupt Page 0 as well -> opening MUST fail with MesoError::CorruptedData
        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            f.seek(SeekFrom::Start(0)).unwrap();
            f.write_all(&[0xADu8; PAGE_SIZE]).unwrap();
            f.sync_all().unwrap();
        }
        assert!(matches!(
            EavtIndex::open(&path),
            Err(MesoError::CorruptedData(_))
        ));
    }

    // --------------------------------------------------------------------------
    // 4. Page Corruption Detection (Single-Bit Flip in NodePage & OverflowPage)
    // --------------------------------------------------------------------------
    #[test]
    fn test_4_single_bit_corruption_detected_in_node_and_overflow_pages() {
        let dir = tempdir().unwrap();

        // Part A: Flip 1 bit in a leaf NodePage
        let node_path = dir.path().join("corrupt_node.idx");
        let root_page_id = {
            let mut idx = EavtIndex::open(&node_path).unwrap();
            idx.put_one(1, 10, &Value::Int64(12345)).unwrap();
            idx.flush().unwrap();
            idx.core.root_page_id
        };

        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&node_path)
                .unwrap();
            let byte_pos = u64::from(root_page_id) * (PAGE_SIZE as u64) + 64;
            f.seek(SeekFrom::Start(byte_pos)).unwrap();
            let mut b = [0u8; 1];
            f.read_exact(&mut b).unwrap();
            b[0] ^= 0x01;
            f.seek(SeekFrom::Start(byte_pos)).unwrap();
            f.write_all(&b).unwrap();
            f.sync_all().unwrap();
        }

        assert!(
            matches!(
                EavtIndex::open(&node_path),
                Err(MesoError::CorruptedData(_))
            ),
            "Corrupted root NodePage must return Err(MesoError::CorruptedData)"
        );

        // Part B: Flip 1 bit in an OverflowPage while leaving MetaPage & root NodePage valid
        let ov_path = dir.path().join("corrupt_overflow.idx");
        let overflow_page_id = {
            let mut idx = EavtIndex::open(&ov_path).unwrap();
            let big = "Z".repeat(200);
            idx.put_one(7, 70, &Value::String(big)).unwrap();
            idx.flush().unwrap();

            let cell = idx.core.get_kv(EavtKey::one(7, 70)).unwrap().unwrap();
            assert_eq!(cell.inline_len, INLINE_LEN_OVERFLOW);
            let (ov_pid, _) = cell.overflow_meta();
            ov_pid
        };

        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&ov_path)
                .unwrap();
            let byte_pos = u64::from(overflow_page_id) * (PAGE_SIZE as u64) + 32;
            f.seek(SeekFrom::Start(byte_pos)).unwrap();
            let mut b = [0u8; 1];
            f.read_exact(&mut b).unwrap();
            b[0] ^= 0x04;
            f.seek(SeekFrom::Start(byte_pos)).unwrap();
            f.write_all(&b).unwrap();
            f.sync_all().unwrap();
        }

        let reopened = EavtIndex::open(&ov_path).unwrap();
        let snap = reopened.snapshot();
        assert!(
            matches!(snap.get_one(7, 70), Err(MesoError::CorruptedData(_))),
            "Single-bit flip in OverflowPage must return Err(MesoError::CorruptedData)"
        );
    }

    // --------------------------------------------------------------------------
    // 5. Cardinality::Many in EavtIndex & AevtIndex
    // --------------------------------------------------------------------------
    #[test]
    fn test_5_cardinality_many_eavt_and_aevt() {
        let dir = tempdir().unwrap();
        let eavt_path = dir.path().join("eavt_many.idx");
        let aevt_path = dir.path().join("aevt_many.idx");

        let e: EntityId = 500;
        let a: AttributeId = 12;
        let vals = [
            Value::String("rust".into()),
            Value::String("datomic".into()),
            Value::String("arrow".into()),
            Value::String("btree_cow_engine_long_tag_overflow".into()),
            Value::String("mmap".into()),
        ];

        {
            let mut eavt = EavtIndex::open(&eavt_path).unwrap();
            let mut aevt = AevtIndex::open(&aevt_path).unwrap();

            for v in &vals {
                eavt.put_many(e, a, v).unwrap();
                aevt.put_many(a, e, v).unwrap();
            }
            // Also add a second attribute on `e` to verify `scan_entity` and `get_many` isolation
            eavt.put_one(e, 99, &Value::Int64(42)).unwrap();
            aevt.put_one(99, e, &Value::Int64(42)).unwrap();

            // Retract 2 of the 5 values
            eavt.delete_many(e, a, &vals[1]).unwrap();
            eavt.delete_many(e, a, &vals[3]).unwrap();
            aevt.delete_many(a, e, &vals[1]).unwrap();
            aevt.delete_many(a, e, &vals[3]).unwrap();

            eavt.flush().unwrap();
            aevt.flush().unwrap();
        }

        let eavt_reopened = EavtIndex::open(&eavt_path).unwrap();
        let aevt_reopened = AevtIndex::open(&aevt_path).unwrap();
        let eavt_snap = eavt_reopened.snapshot();
        let aevt_snap = aevt_reopened.snapshot();

        let expected: BTreeSet<Value> = [vals[0].clone(), vals[2].clone(), vals[4].clone()]
            .into_iter()
            .collect();

        let got_eavt: BTreeSet<Value> = eavt_snap.get_many(e, a).unwrap().into_iter().collect();
        let got_aevt: BTreeSet<Value> = aevt_snap.get_many(a, e).unwrap().into_iter().collect();
        assert_eq!(got_eavt, expected);
        assert_eq!(got_aevt, expected);

        let entity_attrs = eavt_snap.scan_entity(e).unwrap();
        assert_eq!(entity_attrs.len(), 4); // 3 surviving tags + 1 Int64(42)

        let attr_entries: BTreeSet<Value> = aevt_snap
            .scan_attr(a)
            .unwrap()
            .into_iter()
            .map(|(ent, v)| {
                assert_eq!(ent, e);
                v
            })
            .collect();
        assert_eq!(attr_entries, expected);
    }

    // --------------------------------------------------------------------------
    // 6. Covering AvetIndex & VaetIndex Across All Types
    // --------------------------------------------------------------------------
    #[test]
    fn test_6_covering_avet_and_vaet_indexes() {
        let dir = tempdir().unwrap();
        let avet_path = dir.path().join("avet_covering.idx");
        let vaet_path = dir.path().join("vaet_reverse.idx");

        let mut avet = AvetIndex::open(&avet_path).unwrap();
        let mut vaet = VaetIndex::open(&vaet_path).unwrap();

        // 1) Int64
        let a_int = 1;
        for (e, n) in [(1, -100i64), (2, -10), (3, 0), (4, 25), (5, 500)] {
            avet.put(a_int, &Value::Int64(n), e, true).unwrap();
        }

        // 2) Float64 (-0.0 / +0.0 & distinct NaN bit patterns canonicalized)
        let a_flt = 2;
        let nan_1 = Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001));
        let nan_2 = Value::Float64(f64::from_bits(0xfff8_0000_0000_0099));
        avet.put(a_flt, &Value::Float64(-25.5), 10, true).unwrap();
        avet.put(a_flt, &Value::Float64(-0.0), 11, true).unwrap();
        avet.put(a_flt, &Value::Float64(0.0), 12, true).unwrap();
        avet.put(a_flt, &Value::Float64(42.25), 13, true).unwrap();
        avet.put(a_flt, &nan_1, 14, true).unwrap();

        // 3) String with shared >8-byte prefix (including >22-byte overflow strings)
        let a_str = 3;
        let shared_a = Value::String("customer_profile_alpha_0001".into());
        let shared_b = Value::String("customer_profile_alpha_0002".into());
        let other_str = Value::String("zzz_other".into());
        avet.put(a_str, &shared_a, 21, true).unwrap();
        avet.put(a_str, &shared_b, 22, true).unwrap();
        avet.put(a_str, &other_str, 23, true).unwrap();

        // 4) Decimal (normalized equivalence + signed range order)
        let a_dec = 4;
        avet.put(a_dec, &Value::decimal(-250, 2), 31, true).unwrap(); // -2.5
        avet.put(a_dec, &Value::decimal(150, 2), 32, true).unwrap(); // 1.5
        avet.put(a_dec, &Value::decimal(9995, 2), 33, true).unwrap(); // 99.95

        // 5) Keyword & Uuid
        let a_kw = 5;
        let kw_active = Value::Keyword(":status/active".into());
        let kw_archived = Value::Keyword(":status/archived".into());
        avet.put(a_kw, &kw_active, 41, true).unwrap();
        avet.put(a_kw, &kw_archived, 42, true).unwrap();

        let a_uuid = 6;
        let u1 = [0x11u8; 16];
        let u2 = [0x22u8; 16];
        let u3 = [0x33u8; 16];
        avet.put(a_uuid, &Value::Uuid(u1), 51, true).unwrap();
        avet.put(a_uuid, &Value::Uuid(u2), 52, true).unwrap();
        avet.put(a_uuid, &Value::Uuid(u3), 53, true).unwrap();

        // 6) VAET reverse references + retraction
        let target_org = 9000;
        vaet.put(target_org, 77, 101, true).unwrap();
        vaet.put(target_org, 77, 102, true).unwrap();
        vaet.put(target_org, 77, 103, true).unwrap();
        vaet.put(target_org, 88, 201, true).unwrap();
        vaet.put(target_org, 77, 102, false).unwrap(); // retract source 102

        avet.flush().unwrap();
        vaet.flush().unwrap();

        let avet_snap = avet.snapshot();
        let vaet_snap = vaet.snapshot();

        // Verify Int64 exact & covering range scan
        assert_eq!(
            avet_snap.get_exact(a_int, &Value::Int64(-10)).unwrap(),
            vec![2]
        );
        let int_range = avet_snap
            .range_scan_values(a_int, encode_i64(-15), encode_i64(30))
            .unwrap();
        assert_eq!(
            int_range,
            vec![
                (2, Value::Int64(-10)),
                (3, Value::Int64(0)),
                (4, Value::Int64(25)),
            ]
        );

        // Verify Float64 (-0.0 == +0.0 and NaN == NaN)
        assert_eq!(
            avet_snap.get_exact(a_flt, &Value::Float64(0.0)).unwrap(),
            vec![11, 12]
        );
        assert_eq!(
            avet_snap.get_exact(a_flt, &Value::Float64(-0.0)).unwrap(),
            vec![11, 12]
        );
        assert_eq!(avet_snap.get_exact(a_flt, &nan_2).unwrap(), vec![14]);

        // Verify String with identical 8-byte prefix ("customer") resolves without false positives
        assert_eq!(avet_snap.get_exact(a_str, &shared_a).unwrap(), vec![21]);
        assert_eq!(avet_snap.get_exact(a_str, &shared_b).unwrap(), vec![22]);
        let str_prefix = encode_bytes_prefix(b"customer");
        let str_covering = avet_snap
            .range_scan_values(a_str, str_prefix, str_prefix)
            .unwrap();
        assert_eq!(str_covering.len(), 2);

        // Verify Decimal exact lookup (1.5 == 1.50) & range scan
        assert_eq!(
            avet_snap.get_exact(a_dec, &Value::decimal(15, 1)).unwrap(),
            vec![32]
        );
        let dec_range = avet_snap
            .range_scan_values(
                a_dec,
                encode_decimal_sort_key(-30, 1),
                encode_decimal_sort_key(20, 1),
            )
            .unwrap();
        assert_eq!(
            dec_range,
            vec![(31, Value::decimal(-25, 1)), (32, Value::decimal(15, 1)),]
        );

        // Verify Keyword & Uuid
        assert_eq!(avet_snap.get_exact(a_kw, &kw_active).unwrap(), vec![41]);
        assert_eq!(
            avet_snap.get_exact(a_uuid, &Value::Uuid(u2)).unwrap(),
            vec![52]
        );
        let uuid_range = avet_snap
            .range_scan_values(
                a_uuid,
                encode_bytes_prefix(&[0x15; 16]),
                encode_bytes_prefix(&[0x33; 16]),
            )
            .unwrap();
        assert_eq!(
            uuid_range,
            vec![(52, Value::Uuid(u2)), (53, Value::Uuid(u3))]
        );

        // Verify VAET reverse references after retraction
        assert_eq!(
            vaet_snap.get_reverse_refs(target_org, 77).unwrap(),
            vec![101, 103]
        );
        assert_eq!(
            vaet_snap.get_all_reverse_refs(target_org).unwrap(),
            vec![(77, 101), (77, 103), (88, 201)]
        );
    }

    // --------------------------------------------------------------------------
    // 7. Zero-Leak COW Reclamation + Snapshot Isolation Across 25 Cycles
    // --------------------------------------------------------------------------
    #[test]
    fn test_7_zero_leak_cow_reclamation_and_snapshot_isolation() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("cow_reclaim.idx");
        let mut idx = EavtIndex::open(&path).unwrap();

        let base_large = "X".repeat(9_000); // 3 overflow pages per entity

        // Seed both inline keys (1..=80, triggers leaf + internal splits across NODE_CELLS = 72)
        // and multi-page overflow keys (1001..=1015).
        for e in 1..=80 {
            idx.put_one(e, 1, &Value::Int64(e as i64)).unwrap();
        }
        for e in 1001..=1015 {
            idx.put_one(e, 2, &Value::String(format!("init_{}_{}", e, base_large)))
                .unwrap();
        }
        idx.flush().unwrap();

        // Pin a snapshot at initial state to verify snapshot isolation
        let pinned_snap = idx.snapshot();

        // Overwrite while `pinned_snap` is alive -> pages from the initial generation MUST NOT be reused yet
        for e in 1..=80 {
            idx.put_one(e, 1, &Value::Int64((e as i64) + 10_000))
                .unwrap();
        }
        for e in 1001..=1015 {
            idx.put_one(
                e,
                2,
                &Value::String(format!("pinned_round_{}_{}", e, base_large)),
            )
            .unwrap();
        }
        idx.flush().unwrap();

        assert_eq!(pinned_snap.get_one(40, 1).unwrap(), Some(Value::Int64(40)));
        assert_eq!(
            pinned_snap.get_one(1005, 2).unwrap(),
            Some(Value::String(format!("init_1005_{}", base_large)))
        );

        // Drop the pinned snapshot so retired generations become eligible for reclamation
        drop(pinned_snap);

        // Warm-up round 0 establishes the two-generation shadow working set
        for e in 1..=80 {
            idx.put_one(e, 1, &Value::Int64(e as i64)).unwrap();
        }
        for e in 1001..=1015 {
            idx.put_one(e, 2, &Value::String(format!("r0_{}_{}", e, base_large)))
                .unwrap();
        }
        idx.flush().unwrap();
        let steady_state_next_page_id = idx.core.write_pager.next_page_id;

        // Run 25 full overwrite + flush cycles across both inline and overflow records
        for round in 1..=25 {
            for e in 1..=80 {
                idx.put_one(e, 1, &Value::Int64((round * 1_000 + e) as i64))
                    .unwrap();
            }
            for e in 1001..=1015 {
                idx.put_one(
                    e,
                    2,
                    &Value::String(format!("r{:02}_{}_{}", round, e, base_large)),
                )
                .unwrap();
            }
            idx.flush().unwrap();
        }

        assert_eq!(
            idx.core.write_pager.next_page_id, steady_state_next_page_id,
            "25 COW overwrite/flush cycles must reach exact flat next_page_id steady state"
        );

        // Reopen from disk and confirm latest values + persisted freelist
        drop(idx);
        let reopened = EavtIndex::open(&path).unwrap();
        assert!(!reopened.core.free_pages.is_empty());
        let final_snap = reopened.snapshot();
        assert_eq!(
            final_snap.get_one(40, 1).unwrap(),
            Some(Value::Int64(25_040))
        );
        assert_eq!(
            final_snap.get_one(1010, 2).unwrap(),
            Some(Value::String(format!("r25_1010_{}", base_large)))
        );

        // Confirm no reserved metapages (0 or 1) ever entered free_pages
        assert!(
            reopened
                .core
                .free_pages
                .iter()
                .all(|&pid| pid >= FIRST_DATA_PAGE_ID)
        );
    }
}
