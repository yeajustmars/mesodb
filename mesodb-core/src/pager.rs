// mesodb-core/src/pager.rs

//! Zero-copy memory-mapped page reader (`ReadPager`) and crash-safe page writer (`WritePager`).
//!
//! # Concurrency & Safety Invariants
//! - `ReadPager` owns an immutable `Arc<Mmap>` and strictly rejects reads below `FIRST_DATA_PAGE_ID`,
//!   so concurrent readers never observe in-place updates to dual metapage slots (`0` and `1`).
//! - Data pages (`>= 2`) are strictly Copy-on-Write (`CoW`); a page is never overwritten while any
//!   `ReadPager` holds an `Arc<Mmap>` from its generation.
//! - `CRC32` verification is performed lazily on first access per page and memoized in a lock-free
//!   `Arc<[AtomicU64]>` bitset using `Acquire`/`Release` ordering.

use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use bytemuck::Pod;
use memmap2::{Mmap, MmapOptions};

use crate::{
    error::MesoError,
    page::{
        BTreeKey, FIRST_DATA_PAGE_ID, NODE_CELLS, NodePage, OVERFLOW_DATA_CAP, OverflowPage,
        PAGE_SIZE, PAGE_TYPE_NODE, PAGE_TYPE_OVERFLOW, compute_page_crc, verify_page_crc,
    },
};

#[cfg(test)]
#[path = "tests/pager_tests.rs"]
mod tests;

/// Lock-free, bounds- and checksum-validated zero-copy `Mmap` page reader.
///
/// Readers hold an immutable `Arc<Mmap>` and never access Pages `0` or `1` (dual metapages),
/// guaranteeing zero aliasing UB while [`WritePager`] updates the inactive metapage slot.
/// *(replaces existing doc comment)*
#[derive(Clone)]
pub struct ReadPager {
    pub(crate) mmap: Arc<Mmap>,
    pub num_pages: u32,
    pub verify_crc: bool,
    verified_pages: Arc<[AtomicU64]>,
}

impl ReadPager {
    /// Opens a [`ReadPager`] over `file` with lazy per-page `CRC32` verification enabled.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] if `file` is empty or cannot be memory-mapped, or
    /// [`MesoError::CorruptedData`] if the page count exceeds `u32::MAX`.
    pub fn open(file: &File) -> Result<Self, MesoError> {
        Self::open_with_options(file, true)
    }

    /// Opens a [`ReadPager`] over `file` with configurable `CRC32` verification.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] if `file` is empty or cannot be memory-mapped, or
    /// [`MesoError::CorruptedData`] if the page count exceeds `u32::MAX`.
    pub fn open_with_options(file: &File, verify_crc: bool) -> Result<Self, MesoError> {
        let file_len = file.metadata().map_err(MesoError::Io)?.len();
        if file_len == 0 {
            return Err(MesoError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Cannot mmap empty file",
            )));
        }
        // Safety: Data pages >= FIRST_DATA_PAGE_ID are strictly Copy-On-Write and are never
        // mutated in place while an active Mmap holds a reference to that generation.
        let mmap = unsafe { MmapOptions::new().map(file).map_err(MesoError::Io)? };
        let num_pages = u32::try_from(mmap.len() / PAGE_SIZE).map_err(|_| {
            MesoError::CorruptedData("Pager file exceeds u32 page address space".into())
        })?;
        let num_words = (num_pages as usize).div_ceil(64);
        let verified_pages: Arc<[AtomicU64]> = (0..num_words)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>()
            .into();

        Ok(Self {
            mmap: Arc::new(mmap),
            num_pages,
            verify_crc,
            verified_pages,
        })
    }

    // TODO: move this test?
    #[cfg(test)]
    pub(crate) fn is_page_verified(&self, page_id: u32) -> bool {
        if page_id >= self.num_pages {
            return false;
        }
        let word_idx = (page_id as usize) >> 6;
        let bit_mask = 1u64 << (page_id & 63);
        (self.verified_pages[word_idx].load(Ordering::Acquire) & bit_mask) != 0
    }

    /// Bounds-checks `page_id` against `[FIRST_DATA_PAGE_ID..num_pages)` and lazily verifies
    /// its `CRC32` once per pager generation via `verified_pages`.
    #[inline]
    fn slice_data_page(&self, page_id: u32) -> Result<&[u8], MesoError> {
        if page_id < FIRST_DATA_PAGE_ID || page_id >= self.num_pages {
            return Err(MesoError::CorruptedData(format!(
                "ReadPager page_id {} out of valid data bounds [{}..{})",
                page_id, FIRST_DATA_PAGE_ID, self.num_pages
            )));
        }
        let offset = (page_id as usize)
            .checked_mul(PAGE_SIZE)
            .ok_or_else(|| MesoError::CorruptedData("Page byte offset overflow".into()))?;
        let end = offset
            .checked_add(PAGE_SIZE)
            .ok_or_else(|| MesoError::CorruptedData("Page byte end overflow".into()))?;
        let page_bytes = self.mmap.get(offset..end).ok_or_else(|| {
            MesoError::CorruptedData(format!("Mmap slice out of bounds for page_id {page_id}"))
        })?;

        if self.verify_crc {
            let word_idx = (page_id as usize) >> 6;
            let bit_mask = 1u64 << (page_id & 63);
            let word = &self.verified_pages[word_idx];
            if (word.load(Ordering::Acquire) & bit_mask) == 0 {
                verify_page_crc(page_bytes)?;
                word.fetch_or(bit_mask, Ordering::Release);
            }
        }

        Ok(page_bytes)
    }

    /// Returns a validated zero-copy reference to the [`NodePage`] at `page_id`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if `page_id` is out of bounds, fails `CRC32`
    /// verification, has alignment/type mismatches, or violates header bounds (`is_leaf`, `num_cells`, `right_sibling`).
    #[inline]
    pub fn get_node<K: BTreeKey>(&self, page_id: u32) -> Result<&NodePage<K>, MesoError> {
        let page_bytes = self.slice_data_page(page_id)?;
        let node: &NodePage<K> = bytemuck::try_from_bytes(page_bytes).map_err(|e| {
            MesoError::CorruptedData(format!(
                "NodePage alignment or size error at page {page_id}: {e}"
            ))
        })?;

        if node.header.page_type != PAGE_TYPE_NODE {
            return Err(MesoError::CorruptedData(format!(
                "Invalid page_type at page {}: expected PAGE_TYPE_NODE ({}), got {}",
                page_id, PAGE_TYPE_NODE, node.header.page_type
            )));
        }
        if node.header.is_leaf > 1 {
            return Err(MesoError::CorruptedData(format!(
                "Invalid is_leaf flag at page {}: {}",
                page_id, node.header.is_leaf
            )));
        }
        if usize::from(node.header.num_cells) > NODE_CELLS {
            return Err(MesoError::CorruptedData(format!(
                "Corrupted NodePage {}: num_cells {} exceeds NODE_CELLS ({})",
                page_id, node.header.num_cells, NODE_CELLS
            )));
        }
        if node.header.right_sibling != 0 && node.header.right_sibling < FIRST_DATA_PAGE_ID {
            return Err(MesoError::CorruptedData(format!(
                "Corrupted NodePage {}: invalid right_sibling {}",
                page_id, node.header.right_sibling
            )));
        }

        Ok(node)
    }

    /// Returns a validated zero-copy reference to the [`OverflowPage`] at `page_id`.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if `page_id` is out of bounds, fails `CRC32`
    /// verification, or violates `page_type`, `length <= OVERFLOW_DATA_CAP`, or `next_page_id` invariants.
    #[inline]
    pub fn get_overflow(&self, page_id: u32) -> Result<&OverflowPage, MesoError> {
        let page_bytes = self.slice_data_page(page_id)?;
        let overflow: &OverflowPage = bytemuck::try_from_bytes(page_bytes).map_err(|e| {
            MesoError::CorruptedData(format!(
                "OverflowPage alignment or size error at page {page_id}: {e}"
            ))
        })?;

        if overflow.page_type != PAGE_TYPE_OVERFLOW {
            return Err(MesoError::CorruptedData(format!(
                "Invalid page_type at page {}: expected PAGE_TYPE_OVERFLOW ({}), got {}",
                page_id, PAGE_TYPE_OVERFLOW, overflow.page_type
            )));
        }
        if (overflow.length as usize) > OVERFLOW_DATA_CAP {
            return Err(MesoError::CorruptedData(format!(
                "Corrupted OverflowPage {}: length {} exceeds OVERFLOW_DATA_CAP ({})",
                page_id, overflow.length, OVERFLOW_DATA_CAP
            )));
        }
        if overflow.next_page_id != 0 && overflow.next_page_id < FIRST_DATA_PAGE_ID {
            return Err(MesoError::CorruptedData(format!(
                "Corrupted OverflowPage {}: invalid next_page_id {}",
                page_id, overflow.next_page_id
            )));
        }

        Ok(overflow)
    }
}

/// Single-writer 4 KiB page writer with automatic `CRC32` stamping.
///
/// Provides direct `File` I/O for dual metapages (Pages `0` and `1`) and freelist chains during
/// recovery and commit without conflicting with active reader `Mmap`s.
/// *(replaces existing doc comment)*
pub struct WritePager {
    pub file: File,
    pub next_page_id: u32,
}

impl WritePager {
    /// Opens or creates a paged index file at `path` for read/write access.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] if the file cannot be opened or created.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, MesoError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(MesoError::Io)?;

        Ok(Self {
            file,
            next_page_id: FIRST_DATA_PAGE_ID,
        })
    }

    /// Computes and stamps `crc32` directly into `page`'s leading 4 bytes, then writes it at `page_id`.
    ///
    /// # Errors
    /// Returns [`MesoError::Serialization`] if `size_of::<T>() != PAGE_SIZE`, or [`MesoError::Io`]
    /// if seeking or writing fails.
    /// *(replaces existing doc comment)*
    pub fn write_checked_page<T: Pod>(
        &mut self,
        page_id: u32,
        page: &mut T,
    ) -> Result<(), MesoError> {
        let bytes = bytemuck::bytes_of_mut(page);
        if bytes.len() != PAGE_SIZE {
            return Err(MesoError::Serialization(format!(
                "Invalid page struct size: expected {}, got {}",
                PAGE_SIZE,
                bytes.len()
            )));
        }
        let crc = compute_page_crc(bytes);
        bytes[0..4].copy_from_slice(&crc.to_le_bytes());

        let offset = u64::from(page_id) * (PAGE_SIZE as u64);
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(MesoError::Io)?;
        self.file.write_all(bytes).map_err(MesoError::Io)?;
        Ok(())
    }

    /// Stamps `crc32` over `bytes[4..PAGE_SIZE]` and writes a full 4 KiB page at `page_id`.
    ///
    /// # Errors
    /// Returns [`MesoError::Serialization`] if `bytes.len() != PAGE_SIZE`, or [`MesoError::Io`]
    /// if seeking or writing fails.
    /// *(replaces existing doc comment)*
    pub fn write_page_bytes(&mut self, page_id: u32, bytes: &[u8]) -> Result<(), MesoError> {
        if bytes.len() != PAGE_SIZE {
            return Err(MesoError::Serialization(format!(
                "Invalid page byte slice length: expected {}, got {}",
                PAGE_SIZE,
                bytes.len()
            )));
        }
        let mut buf = [0u8; PAGE_SIZE];
        buf.copy_from_slice(bytes);
        let crc = compute_page_crc(&buf);
        buf[0..4].copy_from_slice(&crc.to_le_bytes());

        let offset = u64::from(page_id) * (PAGE_SIZE as u64);
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(MesoError::Io)?;
        self.file.write_all(&buf).map_err(MesoError::Io)?;
        Ok(())
    }

    /// Reads an exact 4 KiB page from disk via `File` I/O (used for `MetaPage`s `0`/`1` and `FreeListPage` chains).
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] if seeking or reading fails (including unexpected EOF).
    /// *(replaces existing doc comment)*
    pub fn read_page_bytes(
        &mut self,
        page_id: u32,
        buf: &mut [u8; PAGE_SIZE],
    ) -> Result<(), MesoError> {
        let offset = u64::from(page_id) * (PAGE_SIZE as u64);
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(MesoError::Io)?;
        self.file.read_exact(buf).map_err(MesoError::Io)?;
        Ok(())
    }

    /// Persists all pending page writes to stable storage via `sync_data`.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] if the underlying `sync_data` call fails.
    pub fn flush(&mut self) -> Result<(), MesoError> {
        self.file.sync_data().map_err(MesoError::Io)
    }

    /// Returns a shared reference to the underlying file handle for constructing a [`ReadPager`].
    pub fn file(&self) -> &File {
        &self.file
    }
}
