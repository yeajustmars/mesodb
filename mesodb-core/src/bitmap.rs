// mesodb-core/src/bitmap.rs

//! Append-only, `CRC32`-checksummed, auto-compacting `RoaringTreemap` bitmap index (`bitmaps.idx`).
//!
//! # On-Disk Format & Invariants
//! - **File Header (16 bytes):** `MESOBMP\0` magic (8 B), `version = 1` (4 B LE), `flags = 0` (4 B LE).
//! - **Record Framing (36-byte header + payload):** `(a_id: u32, val_hash: u128, cardinality: u64,
//!   payload_len: u32, crc32: u32)` followed by a serialized `RoaringTreemap` capped at `64 MiB`.
//! - **Crash Recovery:** `BitmapStore::open` scans forward and verifies `CRC32` backwards from the
//!   tail, truncating any torn or corrupted trailing records before memory-mapping.
//! - **Lock-Free Reads:** `BitmapSnapshot` clones an `Arc<Mmap>` and pointer map via RCU swap,
//!   serving O(1) exact cardinality lookups and lazily verifying each bitmap's `CRC32` once per
//!   snapshot generation via an `Arc<[AtomicU64]>` bitset.
//! - **Auto-Compaction:** `BitmapStore::flush` triggers `BitmapStore::compact` whenever the file
//!   exceeds `4 MiB` and live bytes drop below 50% of total file size.

use std::{
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use ahash::AHashMap;
use memmap2::{Mmap, MmapOptions};
use roaring::RoaringTreemap;

use crate::{
    error::MesoError,
    types::{AttributeId, EntityId, Value},
};

#[cfg(test)]
#[path = "tests/bitmap_tests.rs"]
mod tests;

const BITMAP_MAGIC: &[u8; 8] = b"MESOBMP\0";
const BITMAP_VERSION: u32 = 1;
const BITMAP_FLAGS: u32 = 0;

const FILE_HEADER_LEN: usize = 16;
const RECORD_HEADER_LEN: usize = 36;
const MAX_BITMAP_BYTES: u32 = 64 * 1024 * 1024;
const AUTO_COMPACT_MIN_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// Pointer to a committed `RoaringTreemap` payload inside `bitmaps.idx`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitmapPtr {
    /// Byte offset of the serialized `RoaringTreemap` payload (immediately after the 36-byte record header).
    pub offset: u64,
    /// Byte length of the serialized payload (`<= 64 MiB`).
    pub len: u32,
    /// Exact entity cardinality cached for O(1) selectivity estimation without deserialization.
    pub cardinality: u64,
    /// Dense slot index into `verified_bitmaps` for lazy per-bitmap `CRC32` memoization.
    pub(crate) slot: u32,
}

#[inline(always)]
fn fnv1a_update(mut state: u64, prime: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        state ^= u64::from(b);
        state = state.wrapping_mul(prime);
    }
    state
}

#[inline(always)]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Computes a deterministic, platform-independent 128-bit hash with explicit [`Value`] variant separation.
///
/// Uses dual-lane FNV-1a with `SplitMix64` finalization, canonicalized `f64` bits, and normalized
/// decimal encodings so equal values hash identically across platforms and architectures.
/// *(replaces existing doc comment)*
pub fn hash_value(value: &Value) -> u128 {
    const OFFSET_LO: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME_LO: u64 = 0x0000_0100_0000_01b3;
    const OFFSET_HI: u64 = 0x8422_2325_cbf2_9ce4;
    const PRIME_HI: u64 = 0x0000_01b3_0000_0100;

    let (tag, bytes_storage): (u8, [u8; 8]) = match value {
        Value::Boolean(b) => (0, [u8::from(*b), 0, 0, 0, 0, 0, 0, 0]),
        Value::Int64(i) => (1, i.to_le_bytes()),
        Value::Float64(f) => {
            let canonical_bits = crate::types::canonicalize_f64(*f).to_bits();
            (2, canonical_bits.to_le_bytes())
        }
        Value::String(_) => (3, [0; 8]),
        Value::Ref(r) => (4, r.to_le_bytes()),
        Value::Timestamp(t) => (5, t.to_le_bytes()),
        Value::Uuid(_) => (6, [0; 8]),
        Value::Keyword(_) => (7, [0; 8]),
        Value::Decimal { .. } => (8, [0; 8]),
        Value::Bytes(_) => (9, [0; 8]),
        Value::List(_) => (10, [0; 8]),
    };

    let mut lo = fnv1a_update(OFFSET_LO, PRIME_LO, &[tag]);
    let mut hi = fnv1a_update(OFFSET_HI, PRIME_HI, &[tag]);

    match value {
        Value::Boolean(_) => {
            lo = fnv1a_update(lo, PRIME_LO, &bytes_storage[..1]);
            hi = fnv1a_update(hi, PRIME_HI, &bytes_storage[..1]);
        }
        Value::Int64(_) | Value::Float64(_) | Value::Ref(_) | Value::Timestamp(_) => {
            lo = fnv1a_update(lo, PRIME_LO, &bytes_storage);
            hi = fnv1a_update(hi, PRIME_HI, &bytes_storage);
        }
        Value::String(s) | Value::Keyword(s) => {
            let len_bytes = (s.len() as u64).to_le_bytes();
            lo = fnv1a_update(lo, PRIME_LO, &len_bytes);
            hi = fnv1a_update(hi, PRIME_HI, &len_bytes);
            lo = fnv1a_update(lo, PRIME_LO, s.as_bytes());
            hi = fnv1a_update(hi, PRIME_HI, s.as_bytes());
        }
        Value::Uuid(u) => {
            lo = fnv1a_update(lo, PRIME_LO, u);
            hi = fnv1a_update(hi, PRIME_HI, u);
        }
        Value::Decimal { mantissa, scale } => {
            let dec_bytes = crate::types::encode_decimal_bytes(*mantissa, *scale);
            lo = fnv1a_update(lo, PRIME_LO, &dec_bytes);
            hi = fnv1a_update(hi, PRIME_HI, &dec_bytes);
        }
        Value::Bytes(b) => {
            let len_bytes = (b.len() as u64).to_le_bytes();
            lo = fnv1a_update(lo, PRIME_LO, &len_bytes);
            hi = fnv1a_update(hi, PRIME_HI, &len_bytes);
            lo = fnv1a_update(lo, PRIME_LO, b);
            hi = fnv1a_update(hi, PRIME_HI, b);
        }
        Value::List(items) => {
            let len_bytes = (items.len() as u64).to_le_bytes();
            lo = fnv1a_update(lo, PRIME_LO, &len_bytes);
            hi = fnv1a_update(hi, PRIME_HI, &len_bytes);
            for item in items {
                let h = hash_value(item).to_le_bytes();
                lo = fnv1a_update(lo, PRIME_LO, &h);
                hi = fnv1a_update(hi, PRIME_HI, &h);
            }
        }
    }

    let final_lo = mix64(lo ^ hi.rotate_left(17));
    let final_hi = mix64(hi ^ lo.rotate_right(23));
    (u128::from(final_hi) << 64) | u128::from(final_lo)
}

fn write_file_header(file: &mut File) -> Result<(), MesoError> {
    let mut header = [0u8; FILE_HEADER_LEN];
    header[0..8].copy_from_slice(BITMAP_MAGIC);
    header[8..12].copy_from_slice(&BITMAP_VERSION.to_le_bytes());
    header[12..16].copy_from_slice(&BITMAP_FLAGS.to_le_bytes());
    file.write_all(&header).map_err(MesoError::Io)
}

fn validate_file_header(header: &[u8; FILE_HEADER_LEN]) -> Result<(), MesoError> {
    if &header[0..8] != BITMAP_MAGIC {
        return Err(MesoError::CorruptedData(
            "Invalid BitmapStore file header magic".into(),
        ));
    }
    let version = u32::from_le_bytes(header[8..12].try_into().unwrap());
    if version != BITMAP_VERSION {
        return Err(MesoError::CorruptedData(format!(
            "Unsupported BitmapStore version: expected {BITMAP_VERSION}, got {version}"
        )));
    }
    let flags = u32::from_le_bytes(header[12..16].try_into().unwrap());
    if flags != BITMAP_FLAGS {
        return Err(MesoError::CorruptedData(format!(
            "Unsupported BitmapStore flags: expected {BITMAP_FLAGS}, got {flags}"
        )));
    }
    Ok(())
}

fn encode_record_header(
    a_id: AttributeId,
    val_hash: u128,
    cardinality: u64,
    payload_len: u32,
    crc32: u32,
) -> [u8; RECORD_HEADER_LEN] {
    let mut head = [0u8; RECORD_HEADER_LEN];
    head[0..4].copy_from_slice(&a_id.to_le_bytes());
    head[4..20].copy_from_slice(&val_hash.to_le_bytes());
    head[20..28].copy_from_slice(&cardinality.to_le_bytes());
    head[28..32].copy_from_slice(&payload_len.to_le_bytes());
    head[32..36].copy_from_slice(&crc32.to_le_bytes());
    head
}

/// Bounds-checks `ptr` against `mmap` and returns `(payload_slice, expected_crc32)` without hashing.
#[inline]
fn read_payload_slice(mmap: &Mmap, ptr: BitmapPtr) -> Result<(&[u8], u32), MesoError> {
    if ptr.len > MAX_BITMAP_BYTES {
        return Err(MesoError::CorruptedData(format!(
            "Bitmap payload length {} exceeds MAX_BITMAP_BYTES ({})",
            ptr.len, MAX_BITMAP_BYTES
        )));
    }
    let start = usize::try_from(ptr.offset)
        .map_err(|_| MesoError::CorruptedData("Bitmap offset overflow".into()))?;
    if start < FILE_HEADER_LEN + RECORD_HEADER_LEN {
        return Err(MesoError::CorruptedData(format!(
            "Bitmap payload offset {} lies inside header region",
            ptr.offset
        )));
    }
    let end = start
        .checked_add(ptr.len as usize)
        .ok_or_else(|| MesoError::CorruptedData("Bitmap slice overflow".into()))?;
    let crc_bytes = mmap
        .get((start - 4)..start)
        .ok_or_else(|| MesoError::CorruptedData("Bitmap CRC header out of bounds".into()))?;
    let expected_crc = u32::from_le_bytes(
        crc_bytes
            .try_into()
            .map_err(|_| MesoError::CorruptedData("Bitmap CRC header length mismatch".into()))?,
    );
    let payload = mmap
        .get(start..end)
        .ok_or_else(|| MesoError::CorruptedData("Bitmap slice out of bounds".into()))?;
    Ok((payload, expected_crc))
}

/// Reads and unconditionally `CRC32`-verifies the serialized bitmap payload at `ptr`.
fn read_verified_payload(mmap: &Mmap, ptr: BitmapPtr) -> Result<&[u8], MesoError> {
    let (payload, expected_crc) = read_payload_slice(mmap, ptr)?;
    let actual_crc = crc32fast::hash(payload);
    if actual_crc != expected_crc {
        return Err(MesoError::CorruptedData(format!(
            "Bitmap CRC32 mismatch at offset {}: expected {:#010x}, got {:#010x}",
            ptr.offset, expected_crc, actual_crc
        )));
    }
    Ok(payload)
}

// TODO: clean up complex return types.
#[allow(
    clippy::type_complexity,
    reason = "returns shared pointer map and atomic verification bitset"
)]
fn finalize_pointers(
    mut pointers: AHashMap<(AttributeId, u128), BitmapPtr>,
) -> Result<
    (
        Arc<AHashMap<(AttributeId, u128), BitmapPtr>>,
        Arc<[AtomicU64]>,
    ),
    MesoError,
> {
    for (idx, ptr) in pointers.values_mut().enumerate() {
        ptr.slot = u32::try_from(idx).map_err(|_| {
            MesoError::Serialization("BitmapStore exceeded u32 live bitmap count".into())
        })?;
    }
    let num_words = pointers.len().div_ceil(64);
    let verified_bitmaps: Arc<[AtomicU64]> = (0..num_words)
        .map(|_| AtomicU64::new(0))
        .collect::<Vec<_>>()
        .into();
    Ok((Arc::new(pointers), verified_bitmaps))
}

struct ScannedRecord {
    a_id: AttributeId,
    val_hash: u128,
    cardinality: u64,
    payload_offset: usize,
    payload_len: u32,
    expected_crc: u32,
    next_pos: usize,
}

/// Lock-free `Mmap` snapshot of active `(AttributeId, hash_value(v)) -> RoaringTreemap` bitmaps.
/// *(replaces existing doc comment)*
#[derive(Clone)]
pub struct BitmapSnapshot {
    mmap: Arc<Mmap>,
    pointers: Arc<AHashMap<(AttributeId, u128), BitmapPtr>>,
    verified_bitmaps: Arc<[AtomicU64]>,
}

impl BitmapSnapshot {
    /// Returns exact entity cardinality in O(1) without deserializing the bitmap.
    #[inline(always)]
    pub fn cardinality(&self, a: AttributeId, v: &Value) -> u64 {
        let val_hash = hash_value(v);
        self.pointers
            .get(&(a, val_hash))
            .map_or(0, |ptr| ptr.cardinality)
    }

    #[cfg(test)]
    pub(crate) fn is_bitmap_verified(&self, a: AttributeId, v: &Value) -> bool {
        let val_hash = hash_value(v);
        let Some(&ptr) = self.pointers.get(&(a, val_hash)) else {
            return false;
        };
        let slot = ptr.slot as usize;
        let word_idx = slot >> 6;
        let bit_mask = 1u64 << (slot & 63);
        self.verified_bitmaps
            .get(word_idx)
            .is_some_and(|w| (w.load(Ordering::Acquire) & bit_mask) != 0)
    }

    /// Deserializes and returns the `RoaringTreemap` for `(a, v)`, verifying its `CRC32` lazily on first access.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if the payload bounds, `CRC32` checksum, or `RoaringTreemap`
    /// binary encoding are invalid.
    #[inline(always)]
    pub fn get(&self, a: AttributeId, v: &Value) -> Result<Option<RoaringTreemap>, MesoError> {
        let val_hash = hash_value(v);
        if let Some(&ptr) = self.pointers.get(&(a, val_hash)) {
            let (slice, expected_crc) = read_payload_slice(&self.mmap, ptr)?;
            let slot = ptr.slot as usize;
            let word_idx = slot >> 6;
            let bit_mask = 1u64 << (slot & 63);
            let word = &self.verified_bitmaps[word_idx];
            if (word.load(Ordering::Acquire) & bit_mask) == 0 {
                let actual_crc = crc32fast::hash(slice);
                if actual_crc != expected_crc {
                    return Err(MesoError::CorruptedData(format!(
                        "Bitmap CRC32 mismatch at offset {}: expected {:#010x}, got {:#010x}",
                        ptr.offset, expected_crc, actual_crc
                    )));
                }
                word.fetch_or(bit_mask, Ordering::Release);
            }
            let treemap = RoaringTreemap::deserialize_from(slice)
                .map_err(|e| MesoError::CorruptedData(e.to_string()))?;
            Ok(Some(treemap))
        } else {
            Ok(None)
        }
    }
}

/// Append-only, `CRC32`-checksummed, auto-compacting log-structured bitmap store.
/// *(replaces existing doc comment)*
pub struct BitmapStore {
    file: File,
    path: PathBuf,
    current_offset: u64,
    live_bytes: u64,
    pointers: Arc<AHashMap<(AttributeId, u128), BitmapPtr>>,
    verified_bitmaps: Arc<[AtomicU64]>,
    dirty_bitmaps: AHashMap<(AttributeId, u128), RoaringTreemap>,
    read_mmap: Arc<Mmap>,
}

impl BitmapStore {
    /// Opens or creates a `bitmaps.idx` file at `path`, recovering from any torn tail via backward `CRC32` check.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] on filesystem/mmap failure, [`MesoError::CorruptedData`] on
    /// invalid file header, or [`MesoError::Serialization`] if live bitmap count exceeds `u32::MAX`.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(MesoError::Io)?;

        let file_len = file.metadata().map_err(MesoError::Io)?.len();
        let mut pointers: AHashMap<(AttributeId, u128), BitmapPtr> = AHashMap::new();
        let mut live_bytes = 0u64;

        let (current_offset, mmap) = if file_len == 0 {
            write_file_header(&mut file)?;
            file.sync_data().map_err(MesoError::Io)?;
            // SAFETY: File is exclusively owned by this BitmapStore writer and fsynced; readers only access immutable committed ranges via RCU snapshots.
            let mmap = unsafe { MmapOptions::new().map(&file).map_err(MesoError::Io)? };
            (FILE_HEADER_LEN as u64, mmap)
        } else if file_len < FILE_HEADER_LEN as u64 {
            return Err(MesoError::CorruptedData(format!(
                "BitmapStore file truncated inside header: {file_len} bytes (< {FILE_HEADER_LEN})"
            )));
        } else {
            // SAFETY: File is exclusively managed by this BitmapStore writer; mapping is read-only over committed bytes.
            let mmap = unsafe { MmapOptions::new().map(&file).map_err(MesoError::Io)? };
            if mmap.len() < FILE_HEADER_LEN {
                return Err(MesoError::CorruptedData(format!(
                    "BitmapStore mmap truncated inside header: {} bytes (< {})",
                    mmap.len(),
                    FILE_HEADER_LEN
                )));
            }
            let file_header: &[u8; FILE_HEADER_LEN] = mmap[0..FILE_HEADER_LEN]
                .try_into()
                .map_err(|_| MesoError::CorruptedData("Invalid BitmapStore header slice".into()))?;
            validate_file_header(file_header)?;

            let mmap_len = mmap.len();

            // Pass 1: Zero-allocation header stride to count records and locate the final record
            // for tail CRC32 verification.
            let mut pos = FILE_HEADER_LEN;
            let mut record_count = 0usize;
            let mut last_payload: Option<(usize, usize, u32)> = None;

            while pos.saturating_add(RECORD_HEADER_LEN) <= mmap_len {
                let head = &mmap[pos..pos + RECORD_HEADER_LEN];
                let payload_len = u32::from_le_bytes(head[28..32].try_into().unwrap());
                let expected_crc = u32::from_le_bytes(head[32..36].try_into().unwrap());

                if payload_len > MAX_BITMAP_BYTES {
                    break;
                }
                let Some(payload_offset) = pos.checked_add(RECORD_HEADER_LEN) else {
                    break;
                };
                let Some(next_pos) = payload_offset.checked_add(payload_len as usize) else {
                    break;
                };
                if next_pos > mmap_len {
                    break;
                }

                record_count += 1;
                last_payload = Some((payload_offset, next_pos, expected_crc));
                pos = next_pos;
            }

            let tail_clean = pos == mmap_len
                && last_payload.is_none_or(|(p_off, n_pos, exp_crc)| {
                    crc32fast::hash(&mmap[p_off..n_pos]) == exp_crc
                });

            if tail_clean {
                // Fast path: clean file with intact tail CRC. Pre-size `pointers` once and
                // populate directly without allocating `Vec<ScannedRecord>`.
                pointers.reserve(record_count);
                let mut p = FILE_HEADER_LEN;
                while p < mmap_len {
                    let head = &mmap[p..p + RECORD_HEADER_LEN];
                    let a_id = u32::from_le_bytes(head[0..4].try_into().unwrap());
                    let val_hash = u128::from_le_bytes(head[4..20].try_into().unwrap());
                    let cardinality = u64::from_le_bytes(head[20..28].try_into().unwrap());
                    let payload_len = u32::from_le_bytes(head[28..32].try_into().unwrap());
                    let payload_offset = p + RECORD_HEADER_LEN;
                    let next_pos = payload_offset + (payload_len as usize);

                    let key = (a_id, val_hash);
                    if cardinality > 0 {
                        let new_ptr = BitmapPtr {
                            offset: payload_offset as u64,
                            len: payload_len,
                            cardinality,
                            slot: 0,
                        };
                        let record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(payload_len);
                        if let Some(old_ptr) = pointers.insert(key, new_ptr) {
                            let old_record_bytes =
                                (RECORD_HEADER_LEN as u64) + u64::from(old_ptr.len);
                            live_bytes = live_bytes.saturating_sub(old_record_bytes);
                        }
                        live_bytes += record_bytes;
                    } else if let Some(old_ptr) = pointers.remove(&key) {
                        let old_record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(old_ptr.len);
                        live_bytes = live_bytes.saturating_sub(old_record_bytes);
                    }

                    p = next_pos;
                }

                (mmap_len as u64, mmap)
            } else {
                // Recovery path: torn or corrupted tail; collect records up to `pos` and run
                // backward CRC32 verification before truncating the file.
                let mut scanned: Vec<ScannedRecord> = Vec::with_capacity(record_count);
                let mut p = FILE_HEADER_LEN;
                while p < pos {
                    let head = &mmap[p..p + RECORD_HEADER_LEN];
                    let a_id = u32::from_le_bytes(head[0..4].try_into().unwrap());
                    let val_hash = u128::from_le_bytes(head[4..20].try_into().unwrap());
                    let cardinality = u64::from_le_bytes(head[20..28].try_into().unwrap());
                    let payload_len = u32::from_le_bytes(head[28..32].try_into().unwrap());
                    let expected_crc = u32::from_le_bytes(head[32..36].try_into().unwrap());
                    let payload_offset = p + RECORD_HEADER_LEN;
                    let next_pos = payload_offset + (payload_len as usize);

                    scanned.push(ScannedRecord {
                        a_id,
                        val_hash,
                        cardinality,
                        payload_offset,
                        payload_len,
                        expected_crc,
                        next_pos,
                    });
                    p = next_pos;
                }

                let mut valid_len = scanned.len();
                while valid_len > 0 {
                    let rec = &scanned[valid_len - 1];
                    let payload = &mmap[rec.payload_offset..rec.next_pos];
                    if crc32fast::hash(payload) == rec.expected_crc {
                        break;
                    }
                    valid_len -= 1;
                }

                let valid_offset = if valid_len == 0 {
                    FILE_HEADER_LEN as u64
                } else {
                    scanned[valid_len - 1].next_pos as u64
                };

                pointers.reserve(valid_len);
                for rec in &scanned[..valid_len] {
                    let key = (rec.a_id, rec.val_hash);
                    if rec.cardinality > 0 {
                        let new_ptr = BitmapPtr {
                            offset: rec.payload_offset as u64,
                            len: rec.payload_len,
                            cardinality: rec.cardinality,
                            slot: 0,
                        };
                        let record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(rec.payload_len);
                        if let Some(old_ptr) = pointers.insert(key, new_ptr) {
                            let old_record_bytes =
                                (RECORD_HEADER_LEN as u64) + u64::from(old_ptr.len);
                            live_bytes = live_bytes.saturating_sub(old_record_bytes);
                        }
                        live_bytes += record_bytes;
                    } else if let Some(old_ptr) = pointers.remove(&key) {
                        let old_record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(old_ptr.len);
                        live_bytes = live_bytes.saturating_sub(old_record_bytes);
                    }
                }

                let final_mmap = if valid_offset < file_len {
                    drop(mmap);
                    file.set_len(valid_offset).map_err(MesoError::Io)?;
                    file.sync_data().map_err(MesoError::Io)?;
                    // SAFETY: Previous mapping was dropped before truncating and fsyncing; no other writers mutate this file.
                    unsafe { MmapOptions::new().map(&file).map_err(MesoError::Io)? }
                } else {
                    mmap
                };

                (valid_offset, final_mmap)
            }
        };

        let (pointers, verified_bitmaps) = finalize_pointers(pointers)?;

        Ok(Self {
            file,
            path,
            current_offset,
            live_bytes,
            pointers,
            verified_bitmaps,
            dirty_bitmaps: AHashMap::new(),
            read_mmap: Arc::new(mmap),
        })
    }

    /// Captures an O(1) lock-free [`BitmapSnapshot`] over the currently flushed `Mmap` generation.
    pub fn snapshot(&self) -> BitmapSnapshot {
        BitmapSnapshot {
            mmap: Arc::clone(&self.read_mmap),
            pointers: Arc::clone(&self.pointers),
            verified_bitmaps: Arc::clone(&self.verified_bitmaps),
        }
    }

    /// Stages an entity insertion (`is_add = true`) or removal (`is_add = false`) in `dirty_bitmaps`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if an existing on-disk bitmap fails `CRC32` or deserialization.
    pub fn put(
        &mut self,
        a: AttributeId,
        v: &Value,
        e: EntityId,
        is_add: bool,
    ) -> Result<(), MesoError> {
        let val_hash = hash_value(v);
        let key = (a, val_hash);

        if let Some(treemap) = self.dirty_bitmaps.get_mut(&key) {
            if is_add {
                treemap.insert(e);
            } else {
                treemap.remove(e);
            }
        } else if let Some(&ptr) = self.pointers.get(&key) {
            let slice = read_verified_payload(&self.read_mmap, ptr)?;
            let mut treemap = RoaringTreemap::deserialize_from(slice)
                .map_err(|err| MesoError::CorruptedData(err.to_string()))?;

            if is_add {
                treemap.insert(e);
            } else {
                treemap.remove(e);
            }
            self.dirty_bitmaps.insert(key, treemap);
        } else {
            let mut treemap = RoaringTreemap::new();
            if is_add {
                treemap.insert(e);
            }
            self.dirty_bitmaps.insert(key, treemap);
        }
        Ok(())
    }

    /// Appends all `dirty_bitmaps` to the log, fsyncs, and RCU-swaps `read_mmap` without compacting.
    fn flush_dirty_only(&mut self) -> Result<(), MesoError> {
        if self.dirty_bitmaps.is_empty() {
            return Ok(());
        }

        self.file
            .seek(SeekFrom::Start(self.current_offset))
            .map_err(MesoError::Io)?;
        let mut new_pointers = (*self.pointers).clone();
        let mut new_live_bytes = self.live_bytes;

        for (&(a_id, val_hash), treemap) in &self.dirty_bitmaps {
            let mut buf = Vec::new();
            treemap
                .serialize_into(&mut buf)
                .map_err(|e| MesoError::Serialization(e.to_string()))?;

            let payload_len = u32::try_from(buf.len())
                .map_err(|_| MesoError::Serialization("Bitmap exceeds u32 max length".into()))?;
            if payload_len > MAX_BITMAP_BYTES {
                return Err(MesoError::Serialization(format!(
                    "Bitmap payload length {payload_len} exceeds MAX_BITMAP_BYTES ({MAX_BITMAP_BYTES})"
                )));
            }

            let cardinality = treemap.len();
            let crc32 = crc32fast::hash(&buf);
            let head = encode_record_header(a_id, val_hash, cardinality, payload_len, crc32);

            self.file.write_all(&head).map_err(MesoError::Io)?;
            self.file.write_all(&buf).map_err(MesoError::Io)?;

            let key = (a_id, val_hash);
            if let Some(old_ptr) = new_pointers.remove(&key) {
                let old_record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(old_ptr.len);
                new_live_bytes = new_live_bytes.saturating_sub(old_record_bytes);
            }

            let payload_offset = self.current_offset + (RECORD_HEADER_LEN as u64);
            let record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(payload_len);
            if cardinality > 0 {
                new_pointers.insert(
                    key,
                    BitmapPtr {
                        offset: payload_offset,
                        len: payload_len,
                        cardinality,
                        slot: 0,
                    },
                );
                new_live_bytes += record_bytes;
            }

            self.current_offset += record_bytes;
        }

        self.file.sync_data().map_err(MesoError::Io)?;
        let (pointers, verified_bitmaps) = finalize_pointers(new_pointers)?;
        self.pointers = pointers;
        self.verified_bitmaps = verified_bitmaps;
        self.live_bytes = new_live_bytes;
        self.dirty_bitmaps.clear();

        // RCU Swap for active mmap readers
        // SAFETY: Newly appended records are fsynced and append-only; existing snapshot mmaps remain valid over prior bytes.
        let new_mmap = unsafe { MmapOptions::new().map(&self.file).map_err(MesoError::Io)? };
        self.read_mmap = Arc::new(new_mmap);

        Ok(())
    }

    /// Appends dirty bitmaps to disk, RCU-swaps readers, and auto-compacts if dead space exceeds 50% above 4 MiB.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`], [`MesoError::Serialization`], or [`MesoError::CorruptedData`] on I/O or format error.
    pub fn flush(&mut self) -> Result<(), MesoError> {
        if self.dirty_bitmaps.is_empty() {
            return Ok(());
        }

        self.flush_dirty_only()?;

        if self.current_offset > AUTO_COMPACT_MIN_FILE_BYTES
            && self.live_bytes.saturating_mul(2) < self.current_offset
        {
            self.compact()?;
        }

        Ok(())
    }

    /// Rewrites only live non-empty bitmaps to `.idx.tmp`, fsyncs, atomically renames, and RCU-swaps `read_mmap`.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading live payloads or renaming fails.
    /// *(replaces existing doc comment)*
    pub fn compact(&mut self) -> Result<(), MesoError> {
        self.flush_dirty_only()?;

        let tmp_path = self.path.with_extension("idx.tmp");
        let mut tmp_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(MesoError::Io)?;

        write_file_header(&mut tmp_file)?;
        let mut offset = FILE_HEADER_LEN as u64;
        let mut new_pointers = AHashMap::with_capacity(self.pointers.len());
        let mut new_live_bytes = 0u64;

        for (&(a_id, val_hash), &ptr) in self.pointers.iter() {
            if ptr.cardinality == 0 {
                continue;
            }
            let payload = read_verified_payload(&self.read_mmap, ptr)?;
            let crc32 = crc32fast::hash(payload);
            let head = encode_record_header(a_id, val_hash, ptr.cardinality, ptr.len, crc32);

            tmp_file.write_all(&head).map_err(MesoError::Io)?;
            tmp_file.write_all(payload).map_err(MesoError::Io)?;

            let payload_offset = offset + (RECORD_HEADER_LEN as u64);
            let record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(ptr.len);
            new_pointers.insert(
                (a_id, val_hash),
                BitmapPtr {
                    offset: payload_offset,
                    len: ptr.len,
                    cardinality: ptr.cardinality,
                    slot: 0,
                },
            );
            offset += record_bytes;
            new_live_bytes += record_bytes;
        }

        tmp_file.sync_all().map_err(MesoError::Io)?;
        drop(tmp_file);

        fs::rename(&tmp_path, &self.path).map_err(MesoError::Io)?;

        let reopened = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)
            .map_err(MesoError::Io)?;
        // SAFETY: Compacted replacement file was fully written, fsynced, and atomically renamed before mapping.
        let new_mmap = unsafe { MmapOptions::new().map(&reopened).map_err(MesoError::Io)? };
        let (pointers, verified_bitmaps) = finalize_pointers(new_pointers)?;

        self.file = reopened;
        self.current_offset = offset;
        self.live_bytes = new_live_bytes;
        self.pointers = pointers;
        self.verified_bitmaps = verified_bitmaps;
        self.read_mmap = Arc::new(new_mmap);

        Ok(())
    }

    /// Physically erases all traces of `entity_id` (both as a member and as a `Value::Ref(entity_id)` key)
    /// and compacts `bitmaps.idx` so zero historical records containing `entity_id` remain on disk.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if loading or compacting bitmaps fails.
    /// *(replaces existing doc comment)*
    pub fn evict_entity(&mut self, entity_id: EntityId) -> Result<(), MesoError> {
        let ref_val_hash = hash_value(&Value::Ref(entity_id));

        for (&(_, val_hash), treemap) in &mut self.dirty_bitmaps {
            if val_hash == ref_val_hash {
                treemap.clear();
            } else {
                treemap.remove(entity_id);
            }
        }

        let persisted_keys: Vec<((AttributeId, u128), BitmapPtr)> = self
            .pointers
            .iter()
            .filter(|(k, _)| !self.dirty_bitmaps.contains_key(*k))
            .map(|(&k, &ptr)| (k, ptr))
            .collect();

        for (key @ (_, val_hash), ptr) in persisted_keys {
            if val_hash == ref_val_hash {
                self.dirty_bitmaps.insert(key, RoaringTreemap::new());
            } else {
                let slice = read_verified_payload(&self.read_mmap, ptr)?;
                let mut treemap = RoaringTreemap::deserialize_from(slice)
                    .map_err(|err| MesoError::CorruptedData(err.to_string()))?;
                if treemap.remove(entity_id) {
                    self.dirty_bitmaps.insert(key, treemap);
                }
            }
        }

        self.compact()
    }
}
