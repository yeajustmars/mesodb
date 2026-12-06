// mesodb-core/src/bitmap.rs

use ahash::AHashMap;
use memmap2::{Mmap, MmapOptions};
use roaring::RoaringTreemap;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    error::MesoError,
    types::{AttributeId, EntityId, Value},
};

const BITMAP_MAGIC: &[u8; 8] = b"MESOBMP\0";
const BITMAP_VERSION: u32 = 1;
const BITMAP_FLAGS: u32 = 0;

const FILE_HEADER_LEN: usize = 16;
const RECORD_HEADER_LEN: usize = 36;
const MAX_BITMAP_BYTES: u32 = 64 * 1024 * 1024;
const AUTO_COMPACT_MIN_FILE_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitmapPtr {
    pub offset: u64,
    pub len: u32,
    pub cardinality: u64,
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

/// Deterministic, platform-independent 128-bit hash with explicit `Value` variant separation.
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
            "Unsupported BitmapStore version: expected {}, got {}",
            BITMAP_VERSION, version
        )));
    }
    let flags = u32::from_le_bytes(header[12..16].try_into().unwrap());
    if flags != BITMAP_FLAGS {
        return Err(MesoError::CorruptedData(format!(
            "Unsupported BitmapStore flags: expected {}, got {}",
            BITMAP_FLAGS, flags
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

fn read_verified_payload(mmap: &Mmap, ptr: BitmapPtr) -> Result<&[u8], MesoError> {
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
    let expected_crc = u32::from_le_bytes(crc_bytes.try_into().unwrap());
    let payload = mmap
        .get(start..end)
        .ok_or_else(|| MesoError::CorruptedData("Bitmap slice out of bounds".into()))?;
    let actual_crc = crc32fast::hash(payload);
    if actual_crc != expected_crc {
        return Err(MesoError::CorruptedData(format!(
            "Bitmap CRC32 mismatch at offset {}: expected {:#010x}, got {:#010x}",
            ptr.offset, expected_crc, actual_crc
        )));
    }
    Ok(payload)
}

/// 100% Lock-Free Mmap Snapshot of the active bitmaps.
#[derive(Clone)]
pub struct BitmapSnapshot {
    mmap: Arc<Mmap>,
    pointers: Arc<AHashMap<(AttributeId, u128), BitmapPtr>>,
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

    #[inline(always)]
    pub fn get(&self, a: AttributeId, v: &Value) -> Result<Option<RoaringTreemap>, MesoError> {
        let val_hash = hash_value(v);
        if let Some(&ptr) = self.pointers.get(&(a, val_hash)) {
            let slice = read_verified_payload(&self.mmap, ptr)?;
            let treemap = RoaringTreemap::deserialize_from(slice)
                .map_err(|e| MesoError::CorruptedData(e.to_string()))?;
            Ok(Some(treemap))
        } else {
            Ok(None)
        }
    }
}

/// The append-only, checksummed, compacting Log-Structured Bitmap Writer.
pub struct BitmapStore {
    file: File,
    path: PathBuf,
    current_offset: u64,
    live_bytes: u64,
    pointers: Arc<AHashMap<(AttributeId, u128), BitmapPtr>>,
    dirty_bitmaps: AHashMap<(AttributeId, u128), RoaringTreemap>,
    read_mmap: Arc<Mmap>,
}

impl BitmapStore {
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

        let current_offset = if file_len == 0 {
            write_file_header(&mut file)?;
            file.sync_data().map_err(MesoError::Io)?;
            FILE_HEADER_LEN as u64
        } else if file_len < FILE_HEADER_LEN as u64 {
            return Err(MesoError::CorruptedData(format!(
                "BitmapStore file truncated inside header: {} bytes (< {})",
                file_len, FILE_HEADER_LEN
            )));
        } else {
            let mut file_header = [0u8; FILE_HEADER_LEN];
            file.seek(SeekFrom::Start(0)).map_err(MesoError::Io)?;
            file.read_exact(&mut file_header).map_err(MesoError::Io)?;
            validate_file_header(&file_header)?;

            let mut pos = FILE_HEADER_LEN as u64;
            while pos + (RECORD_HEADER_LEN as u64) <= file_len {
                let mut head = [0u8; RECORD_HEADER_LEN];
                if file.read_exact(&mut head).is_err() {
                    break;
                }
                let a_id = u32::from_le_bytes(head[0..4].try_into().unwrap());
                let val_hash = u128::from_le_bytes(head[4..20].try_into().unwrap());
                let cardinality = u64::from_le_bytes(head[20..28].try_into().unwrap());
                let payload_len = u32::from_le_bytes(head[28..32].try_into().unwrap());
                let expected_crc = u32::from_le_bytes(head[32..36].try_into().unwrap());

                if payload_len > MAX_BITMAP_BYTES {
                    break;
                }
                let Some(payload_offset) = pos.checked_add(RECORD_HEADER_LEN as u64) else {
                    break;
                };
                let Some(next_pos) = payload_offset.checked_add(u64::from(payload_len)) else {
                    break;
                };
                if next_pos > file_len {
                    break;
                }

                let mut payload_buf = vec![0u8; payload_len as usize];
                if file.read_exact(&mut payload_buf).is_err() {
                    break;
                }
                if crc32fast::hash(&payload_buf) != expected_crc {
                    break;
                }

                let key = (a_id, val_hash);
                if let Some(old_ptr) = pointers.remove(&key) {
                    let old_record_bytes = (RECORD_HEADER_LEN as u64) + u64::from(old_ptr.len);
                    live_bytes = live_bytes.saturating_sub(old_record_bytes);
                }

                if cardinality > 0 {
                    pointers.insert(
                        key,
                        BitmapPtr {
                            offset: payload_offset,
                            len: payload_len,
                            cardinality,
                        },
                    );
                    live_bytes += (RECORD_HEADER_LEN as u64) + u64::from(payload_len);
                }

                pos = next_pos;
            }

            if pos < file_len {
                file.set_len(pos).map_err(MesoError::Io)?;
                file.sync_data().map_err(MesoError::Io)?;
            }
            pos
        };

        let mmap = unsafe { MmapOptions::new().map(&file).map_err(MesoError::Io)? };

        Ok(Self {
            file,
            path,
            current_offset,
            live_bytes,
            pointers: Arc::new(pointers),
            dirty_bitmaps: AHashMap::new(),
            read_mmap: Arc::new(mmap),
        })
    }

    pub fn snapshot(&self) -> BitmapSnapshot {
        BitmapSnapshot {
            mmap: self.read_mmap.clone(),
            pointers: self.pointers.clone(),
        }
    }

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
                    "Bitmap payload length {} exceeds MAX_BITMAP_BYTES ({})",
                    payload_len, MAX_BITMAP_BYTES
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
                    },
                );
                new_live_bytes += record_bytes;
            }

            self.current_offset += record_bytes;
        }

        self.file.sync_data().map_err(MesoError::Io)?;
        self.pointers = Arc::new(new_pointers);
        self.live_bytes = new_live_bytes;
        self.dirty_bitmaps.clear();

        // RCU Swap for active mmap readers
        self.read_mmap =
            Arc::new(unsafe { MmapOptions::new().map(&self.file).map_err(MesoError::Io)? });

        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), MesoError> {
        self.flush_dirty_only()?;

        if self.current_offset > AUTO_COMPACT_MIN_FILE_BYTES
            && self.live_bytes.saturating_mul(2) < self.current_offset
        {
            self.compact()?;
        }

        Ok(())
    }

    /// Rewrites only live non-empty bitmaps to a temporary file, fsyncs, atomically renames,
    /// and RCU-swaps the active read mmap.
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
        let new_mmap = unsafe { MmapOptions::new().map(&reopened).map_err(MesoError::Io)? };

        self.file = reopened;
        self.current_offset = offset;
        self.live_bytes = new_live_bytes;
        self.pointers = Arc::new(new_pointers);
        self.read_mmap = Arc::new(new_mmap);

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_log_structured_bitmap_store() {
        let dir = tempdir().unwrap();
        let mut store = BitmapStore::open(dir.path().join("bitmaps.idx")).unwrap();

        // Entity 1 & 2 share "active" status
        store
            .put(100, &Value::String("active".into()), 1, true)
            .unwrap();
        store
            .put(100, &Value::String("active".into()), 2, true)
            .unwrap();

        // Entity 3 has "inactive" status
        store
            .put(100, &Value::String("inactive".into()), 3, true)
            .unwrap();

        store.flush().unwrap();

        let snap = store.snapshot();

        let active_map = snap
            .get(100, &Value::String("active".into()))
            .unwrap()
            .unwrap();
        assert_eq!(active_map.len(), 2);
        assert!(active_map.contains(1));
        assert!(active_map.contains(2));

        let inactive_map = snap
            .get(100, &Value::String("inactive".into()))
            .unwrap()
            .unwrap();
        assert_eq!(inactive_map.len(), 1);
        assert!(inactive_map.contains(3));
    }

    #[test]
    fn test_deterministic_128bit_hash_type_separation() {
        let h_int = hash_value(&Value::Int64(1));
        let h_ref = hash_value(&Value::Ref(1));
        let h_ts = hash_value(&Value::Timestamp(1));
        let h_bool = hash_value(&Value::Boolean(true));
        let h_float = hash_value(&Value::Float64(1.0));
        let h_str = hash_value(&Value::String("1".into()));

        let all = [h_int, h_ref, h_ts, h_bool, h_float, h_str];
        for i in 0..all.len() {
            for j in (i + 1)..all.len() {
                assert_ne!(all[i], all[j], "Distinct Value variants must not collide");
            }
        }

        // Canonical float zero normalization
        assert_eq!(
            hash_value(&Value::Float64(0.0)),
            hash_value(&Value::Float64(-0.0))
        );
    }

    #[test]
    fn test_bitmap_store_reopen_and_truncated_tail_recovery() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bitmaps_recover.idx");

        {
            let mut store = BitmapStore::open(&path).unwrap();
            store.put(10, &Value::Int64(42), 100, true).unwrap();
            store.put(10, &Value::Ref(42), 200, true).unwrap();
            store.flush().unwrap();
        }

        // Append a torn/partial header to simulate a crash mid-write
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0xAA; 10]).unwrap();
            f.sync_all().unwrap();
        }

        let reopened = BitmapStore::open(&path).unwrap();
        let snap = reopened.snapshot();

        let int_map = snap.get(10, &Value::Int64(42)).unwrap().unwrap();
        assert_eq!(int_map.len(), 1);
        assert!(int_map.contains(100));

        let ref_map = snap.get(10, &Value::Ref(42)).unwrap().unwrap();
        assert_eq!(ref_map.len(), 1);
        assert!(ref_map.contains(200));
    }

    #[test]
    fn test_hash_value_canonical_nan_decimal_and_keyword_separation() {
        let nan_a = Value::Float64(f64::from_bits(0x7ff8_0000_0000_0001));
        let nan_b = Value::Float64(f64::from_bits(0xfff8_0000_0000_0042));
        assert_eq!(hash_value(&nan_a), hash_value(&nan_b));

        assert_eq!(
            hash_value(&Value::decimal(150, 2)),
            hash_value(&Value::decimal(15, 1))
        );
        assert_ne!(
            hash_value(&Value::Keyword(":a".into())),
            hash_value(&Value::String(":a".into()))
        );
        assert_ne!(
            hash_value(&Value::Bytes(b":a".to_vec())),
            hash_value(&Value::String(":a".into()))
        );
    }

    #[test]
    fn test_o1_cardinality_before_and_after_flush_reopen() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bitmaps_card.idx");

        let val_active = Value::String("active".into());
        let val_missing = Value::String("missing".into());

        let mut store = BitmapStore::open(&path).unwrap();
        // Before flush, snapshot should report 0
        let snap_before = store.snapshot();
        assert_eq!(snap_before.cardinality(100, &val_active), 0);
        assert!(snap_before.get(100, &val_active).unwrap().is_none());

        for e in 1..=50 {
            store.put(100, &val_active, e, true).unwrap();
        }
        store.flush().unwrap();

        let snap_after = store.snapshot();
        let tm = snap_after.get(100, &val_active).unwrap().unwrap();
        assert_eq!(snap_after.cardinality(100, &val_active), tm.len());
        assert_eq!(snap_after.cardinality(100, &val_active), 50);
        assert_eq!(snap_after.cardinality(100, &val_missing), 0);

        // Remove 10 entities, flush, reopen, and verify cardinality matches
        for e in 1..=10 {
            store.put(100, &val_active, e, false).unwrap();
        }
        store.flush().unwrap();
        drop(store);

        let reopened = BitmapStore::open(&path).unwrap();
        let snap_reopened = reopened.snapshot();
        let tm_reopened = snap_reopened.get(100, &val_active).unwrap().unwrap();
        assert_eq!(
            snap_reopened.cardinality(100, &val_active),
            tm_reopened.len()
        );
        assert_eq!(snap_reopened.cardinality(100, &val_active), 40);
    }

    #[test]
    fn test_corrupted_header_and_single_bit_flip_payload() {
        let dir = tempdir().unwrap();

        // 1. Bad file header magic must be rejected with CorruptedData
        let bad_hdr_path = dir.path().join("bad_header.idx");
        fs::write(&bad_hdr_path, b"NOTMESO\0\x01\x00\x00\x00\x00\x00\x00\x00").unwrap();
        assert!(matches!(
            BitmapStore::open(&bad_hdr_path),
            Err(MesoError::CorruptedData(_))
        ));

        // 2. Single-bit flip in serialized bitmap payload must return Err(CorruptedData)
        let path = dir.path().join("corrupt_payload.idx");
        let val = Value::String("prod".into());
        let mut store = BitmapStore::open(&path).unwrap();
        for e in 1..=20 {
            store.put(10, &val, e, true).unwrap();
        }
        store.flush().unwrap();

        let snap = store.snapshot();
        let payload_offset = snap.pointers.get(&(10, hash_value(&val))).unwrap().offset;

        // Flip 1 bit inside the serialized payload on disk
        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            f.seek(SeekFrom::Start(payload_offset)).unwrap();
            let mut b = [0u8; 1];
            f.read_exact(&mut b).unwrap();
            b[0] ^= 0x01;
            f.seek(SeekFrom::Start(payload_offset)).unwrap();
            f.write_all(&b).unwrap();
            f.sync_all().unwrap();
        }

        assert!(
            matches!(snap.get(10, &val), Err(MesoError::CorruptedData(_))),
            "Single-bit flip in bitmap payload must return Err(MesoError::CorruptedData)"
        );
    }

    #[test]
    fn test_bitmap_store_compact_shrinks_file_and_preserves_membership() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bitmaps_compact.idx");
        let val_live = Value::String("live".into());
        let val_ephemeral = Value::String("ephemeral".into());

        let mut store = BitmapStore::open(&path).unwrap();

        // Repeatedly overwrite bitmaps across 30 flush cycles to accumulate dead log records
        for round in 0..30u64 {
            store.put(1, &val_live, round + 1, true).unwrap();
            store.put(2, &val_ephemeral, round + 1000, true).unwrap();
            if round > 0 {
                store.put(2, &val_ephemeral, round + 999, false).unwrap();
            }
            store.flush().unwrap();
        }
        // Remove the last ephemeral entity so it becomes empty and gets dropped during compaction
        store.put(2, &val_ephemeral, 1029, false).unwrap();
        store.flush().unwrap();

        let size_before = fs::metadata(&path).unwrap().len();
        store.compact().unwrap();
        let size_after = fs::metadata(&path).unwrap().len();

        assert!(
            size_after < size_before,
            "Compaction must shrink file size (before={}, after={})",
            size_before,
            size_after
        );

        let snap = store.snapshot();
        assert_eq!(snap.cardinality(1, &val_live), 30);
        assert_eq!(snap.cardinality(2, &val_ephemeral), 0);
        assert!(snap.get(2, &val_ephemeral).unwrap().is_none());

        let live_tm = snap.get(1, &val_live).unwrap().unwrap();
        assert_eq!(live_tm.len(), 30);
        for e in 1..=30 {
            assert!(live_tm.contains(e));
        }

        // Verify compacted file reopens cleanly
        drop(store);
        let reopened = BitmapStore::open(&path).unwrap();
        let snap2 = reopened.snapshot();
        assert_eq!(snap2.cardinality(1, &val_live), 30);
        assert_eq!(snap2.get(1, &val_live).unwrap().unwrap().len(), 30);
    }
}
