// mesodb-core/src/wal.rs

//! Crash-safe, `CRC32`-framed Write-Ahead Log (`Wal`) with 2 ms asynchronous group commit.
//!
//! # On-Disk Format & Recovery Invariants
//! - **File Header (16 bytes):** `WAL_MAGIC` (`MESOWAL\0`), `WAL_VERSION` (`1`), and 4 reserved zero bytes.
//! - **Frame Format:** `[len: u32 LE][crc32: u32 LE][rkyv payload]`, where `0 < len <= MAX_WAL_FRAME_BYTES` (`64 MiB`).
//! - **Torn-Tail Recovery:** `Wal::recover` replays frames sequentially and stops at the first
//!   truncated length, `CRC32` mismatch, or `rkyv` decode error, truncating the file to `last_valid_offset`.
//! - **Group Commit:** `Wal::open` spawns a background Tokio task that micro-batches concurrent
//!   `WalSyncMode::Strict` sync waiters for up to 2 ms (or 1,000 waiters) into a single `sync_data`
//!   call on a blocking thread pool, guarded by an atomic `dirty_since_sync` flag.

use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use rkyv::{Archive, Deserialize, Serialize, util::AlignedVec};
use tokio::sync::{mpsc, oneshot};

use crate::{
    config::WalSyncMode,
    datom::Datom,
    error::MesoError,
    schema::SchemaMutation,
    types::{EntityId, Result, Value},
};

#[cfg(test)]
#[path = "tests/wal_tests.rs"]
mod tests;

/// 8-byte magic header identifying a `MesoDB` Write-Ahead Log file.
pub const WAL_MAGIC: &[u8; 8] = b"MESOWAL\0";
/// Current binary WAL format version.
pub const WAL_VERSION: u32 = 1;
/// Fixed length in bytes of the leading WAL file header.
pub const WAL_HEADER_LEN: u64 = 16;
/// Maximum allowed byte length of a single serialized [`WalEntry`] payload (`64 MiB`).
pub const MAX_WAL_FRAME_BYTES: u32 = 64 * 1024 * 1024; // 64 MiB

/// Atomic record persisted as a `CRC32`-protected `rkyv` frame in the [`Wal`].
#[derive(Debug, Archive, Serialize, Deserialize)]
pub enum WalEntry {
    /// Committed batch of bitemporal [`Datom`] assertions and retractions.
    DataBatch(Vec<Datom>),
    /// Durable schema attribute registration or alteration.
    SchemaMutation(SchemaMutation),
}

/// Control messages sent from the writer to the background group-commit flusher task.
pub enum WalMessage {
    /// Requests durability confirmation once the next batched `sync_data` completes.
    Sync(oneshot::Sender<()>),
    /// Replaces the flusher's file descriptor after an atomic checkpoint or eviction rewrite.
    UpdateFile(File),
    /// Flushes any remaining dirty bytes immediately, acknowledges, and exits the task.
    Shutdown(oneshot::Sender<()>),
}

/// Append-only Write-Ahead Log with asynchronous group-commit fsync batching.
pub struct Wal {
    file: File,
    path: PathBuf,
    dirty_since_sync: Arc<AtomicBool>,
    sync_tx: Option<mpsc::UnboundedSender<WalMessage>>,
    last_sync_rx: Option<oneshot::Receiver<()>>,
}

async fn sync_if_dirty(sync_file: &File, dirty_flag: &AtomicBool) {
    if dirty_flag.swap(false, Ordering::AcqRel)
        && let Ok(file_clone) = sync_file.try_clone()
    {
        let _ = tokio::task::spawn_blocking(move || file_clone.sync_data()).await;
    }
}

fn build_wal_header() -> [u8; 16] {
    let mut hdr = [0u8; 16];
    hdr[0..8].copy_from_slice(WAL_MAGIC);
    hdr[8..12].copy_from_slice(&WAL_VERSION.to_le_bytes());
    hdr[12..16].copy_from_slice(&0u32.to_le_bytes());
    hdr
}

fn validate_wal_header(file: &mut File) -> Result<()> {
    let file_len = file.metadata()?.len();
    if file_len < WAL_HEADER_LEN {
        return Err(MesoError::CorruptedData(format!(
            "WAL file truncated before 16-byte header (len={file_len})"
        )));
    }

    file.seek(SeekFrom::Start(0))?;
    let mut hdr = [0u8; 16];
    file.read_exact(&mut hdr)?;

    if &hdr[0..8] != WAL_MAGIC {
        return Err(MesoError::CorruptedData("Invalid WAL magic header".into()));
    }

    let version = u32::from_le_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]);
    if version != WAL_VERSION {
        return Err(MesoError::CorruptedData(format!(
            "Unsupported WAL version: expected {WAL_VERSION}, found {version}"
        )));
    }

    Ok(())
}

fn encode_wal_frame(entry: &WalEntry) -> Result<Vec<u8>> {
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(entry)
        .map_err(|e| MesoError::Serialization(e.to_string()))?;

    if bytes.is_empty() {
        return Err(MesoError::Serialization(
            "Serialized entry was empty".into(),
        ));
    }
    if bytes.len() > MAX_WAL_FRAME_BYTES as usize {
        return Err(MesoError::Serialization(format!(
            "WAL frame size {} exceeds maximum {}",
            bytes.len(),
            MAX_WAL_FRAME_BYTES
        )));
    }

    let len = u32::try_from(bytes.len())
        .map_err(|_| MesoError::Serialization("WAL record exceeds u32::MAX bytes".into()))?;
    let crc = crc32fast::hash(&bytes);

    let mut frame = Vec::with_capacity(8 + bytes.len());
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&bytes);
    Ok(frame)
}

impl Wal {
    /// Opens or creates a WAL file at `path`, validates its 16-byte header, and spawns the group-commit flusher.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`] on filesystem failure or [`MesoError::CorruptedData`] if an
    /// existing file has a truncated header, invalid magic, or unsupported version.
    #[allow(
        clippy::suspicious_open_options,
        reason = "WAL opens with read+append for crash recovery and sequential writes"
    )]
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let p = path.as_ref().to_path_buf();
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            // We intentionally avoid truncate/append here to allow manual seeking for recovery
            // Do NOT remove suspicious_open_options above and follow Clippy's advise.
            .open(&p)?;

        let file_len = file.metadata()?.len();
        if file_len == 0 {
            let hdr = build_wal_header();
            file.write_all(&hdr)?;
            file.sync_all()?;
        } else {
            validate_wal_header(&mut file)?;
        }
        file.seek(SeekFrom::End(0))?;

        let dirty_since_sync = Arc::new(AtomicBool::new(false));
        let dirty_flag = Arc::clone(&dirty_since_sync);

        // Setup the Group Commit Background Flusher
        let (sync_tx, mut sync_rx) = mpsc::unbounded_channel::<WalMessage>();
        let mut sync_file = file.try_clone().map_err(MesoError::Io)?;

        tokio::spawn(async move {
            let mut pending = Vec::with_capacity(1000);
            let mut shutdown_ack: Option<oneshot::Sender<()>> = None;
            let mut exiting = false;

            while !exiting {
                match sync_rx.recv().await {
                    Some(WalMessage::UpdateFile(new_file)) => {
                        sync_file = new_file;
                    }
                    Some(WalMessage::Shutdown(ack)) => {
                        sync_if_dirty(&sync_file, &dirty_flag).await;
                        let _ = ack.send(());
                        break;
                    }
                    Some(WalMessage::Sync(req)) => {
                        pending.push(req);
                        // Micro-batching window: collect concurrent writes for up to 2ms,
                        // waking immediately on Shutdown or channel close.
                        let sleep = tokio::time::sleep(tokio::time::Duration::from_millis(2));
                        tokio::pin!(sleep);

                        loop {
                            tokio::select! {
                                () = &mut sleep => break,
                                msg_opt = sync_rx.recv() => {
                                    match msg_opt {
                                        Some(WalMessage::Sync(r)) => {
                                            pending.push(r);
                                            if pending.len() >= 1000 {
                                                break;
                                            }
                                        }
                                        Some(WalMessage::UpdateFile(new_file)) => {
                                            sync_file = new_file;
                                        }
                                        Some(WalMessage::Shutdown(ack)) => {
                                            shutdown_ack = Some(ack);
                                            exiting = true;
                                            break;
                                        }
                                        None => {
                                            exiting = true;
                                            break;
                                        }
                                    }
                                }
                            }
                        }

                        // Execute a single physical fsync only if bytes were written since last sync
                        sync_if_dirty(&sync_file, &dirty_flag).await;

                        // Notify all waiting callers simultaneously
                        for tx in pending.drain(..) {
                            let _ = tx.send(());
                        }
                        if let Some(ack) = shutdown_ack.take() {
                            let _ = ack.send(());
                        }
                    }
                    None => {
                        sync_if_dirty(&sync_file, &dirty_flag).await;
                        break;
                    }
                }
            }
        });

        Ok(Self {
            file,
            path: p,
            dirty_since_sync,
            sync_tx: Some(sync_tx),
            last_sync_rx: None,
        })
    }

    /// Serializes and appends `entry` as a `CRC32`-framed record at EOF, queuing a group-commit sync in `Strict` mode.
    ///
    /// # Errors
    /// Returns [`MesoError::Serialization`] if `entry` is empty or exceeds [`MAX_WAL_FRAME_BYTES`],
    /// or [`MesoError::Io`] on write failure.
    pub fn append_entry(&mut self, entry: &WalEntry, sync_mode: &WalSyncMode) -> Result<()> {
        let frame = encode_wal_frame(entry)?;

        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&frame)?;
        self.dirty_since_sync.store(true, Ordering::Release);

        // Queue the sync request instead of blocking the thread
        if *sync_mode == WalSyncMode::Strict {
            if let Some(tx) = &self.sync_tx {
                let (req_tx, req_rx) = oneshot::channel();
                let _ = tx.send(WalMessage::Sync(req_tx));
                self.last_sync_rx = Some(req_rx);
            }
        } else {
            self.last_sync_rx = None;
        }

        Ok(())
    }

    /// Takes the oneshot receiver for the most recent [`WalSyncMode::Strict`] append so the caller can await durability.
    pub fn take_last_sync_rx(&mut self) -> Option<oneshot::Receiver<()>> {
        self.last_sync_rx.take()
    }

    /// Wakes the background WAL flusher immediately, syncing only if dirty bytes exist.
    pub async fn shutdown(&mut self) {
        if let Some(tx) = self.sync_tx.take() {
            let (ack_tx, ack_rx) = oneshot::channel();
            if tx.send(WalMessage::Shutdown(ack_tx)).is_ok() {
                let _ = ack_rx.await;
            }
        }
    }

    /// Replays all valid [`WalEntry`] frames from offset [`WAL_HEADER_LEN`], truncating any torn or corrupted tail.
    ///
    /// # Errors
    /// Returns [`MesoError::CorruptedData`] if the 16-byte file header is invalid, or [`MesoError::Io`] on I/O failure.
    pub fn recover(&mut self) -> Result<Vec<WalEntry>> {
        validate_wal_header(&mut self.file)?;

        let file_len = self.file.metadata()?.len();
        self.file.seek(SeekFrom::Start(WAL_HEADER_LEN))?;

        let mut all_entries = Vec::new();
        let mut last_valid_offset = WAL_HEADER_LEN;

        while self.file.stream_position()? < file_len {
            let mut frame_hdr = [0u8; 8];
            if self.file.read_exact(&mut frame_hdr).is_err() {
                break;
            }

            let len = u32::from_le_bytes([frame_hdr[0], frame_hdr[1], frame_hdr[2], frame_hdr[3]]);
            let expected_crc =
                u32::from_le_bytes([frame_hdr[4], frame_hdr[5], frame_hdr[6], frame_hdr[7]]);

            let current_pos = self.file.stream_position()?;
            if len == 0 || len > MAX_WAL_FRAME_BYTES || u64::from(len) > (file_len - current_pos) {
                eprintln!("WAL Recovery: Found invalid frame length {len}, stopping.");
                break;
            }

            let mut buffer = AlignedVec::<16>::with_capacity(len as usize);
            buffer.resize(len as usize, 0);
            if self.file.read_exact(&mut buffer).is_err() {
                break;
            }

            let actual_crc = crc32fast::hash(&buffer);
            if actual_crc != expected_crc {
                eprintln!(
                    "WAL Recovery: CRC32 mismatch (expected {expected_crc:#010x}, actual {actual_crc:#010x}), stopping."
                );
                break;
            }

            if let Ok(entry) = rkyv::from_bytes::<WalEntry, rkyv::rancor::Error>(&buffer) {
                all_entries.push(entry);
                last_valid_offset = self.file.stream_position()?;
            } else {
                eprintln!("WAL Recovery: Failed to deserialize entry, stopping.");
                break;
            }
        }

        // Truncate any torn or corrupted tail so future appends land cleanly
        if last_valid_offset < file_len {
            self.file.set_len(last_valid_offset)?;
            self.file.sync_data()?;
        }

        self.file.seek(SeekFrom::Start(last_valid_offset))?;
        Ok(all_entries)
    }

    /// Atomically rewrites `retained` entries via `.tmp` + `sync_all` + `rename` and updates the background flusher FD.
    fn rewrite_entries(&mut self, retained: &[WalEntry]) -> Result<()> {
        let tmp_path = self.path.with_extension("tmp");
        {
            let mut tmp_file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)?;

            tmp_file.write_all(&build_wal_header())?;
            for entry in retained {
                let frame = encode_wal_frame(entry)?;
                tmp_file.write_all(&frame)?;
            }
            tmp_file.sync_all()?;
        }

        std::fs::rename(&tmp_path, &self.path)?;

        self.file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.path)?;
        self.file.seek(SeekFrom::End(0))?;
        self.dirty_since_sync.store(false, Ordering::Release);

        if let Some(tx) = &self.sync_tx {
            let new_fd = self.file.try_clone().map_err(MesoError::Io)?;
            let _ = tx.send(WalMessage::UpdateFile(new_fd));
        }

        Ok(())
    }

    /// Rewrites the WAL dropping any [`WalEntry::DataBatch`] with `max(t) <= safe_tx_id` while keeping all schema mutations.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`], [`MesoError::CorruptedData`], or [`MesoError::Serialization`] if recovery or rewrite fails.
    /// *(replaces existing doc comment)*
    pub fn checkpoint(&mut self, safe_tx_id: u64) -> Result<()> {
        let entries = self.recover()?;
        let mut retained = Vec::new();

        for entry in entries {
            match &entry {
                WalEntry::DataBatch(datoms) => {
                    let max_t = datoms.iter().map(|d| d.t).max().unwrap_or(0);
                    if max_t > safe_tx_id {
                        retained.push(entry);
                    }
                }
                WalEntry::SchemaMutation(_) => {
                    retained.push(entry);
                }
            }
        }

        self.rewrite_entries(&retained)
    }

    /// Physically scrubs all datoms where `d.e == entity_id` or `d.v == Value::Ref(entity_id)` via atomic rewrite.
    ///
    /// Preserves all [`WalEntry::SchemaMutation`] records and updates the background flusher's file descriptor.
    ///
    /// # Errors
    /// Returns [`MesoError::Io`], [`MesoError::CorruptedData`], or [`MesoError::Serialization`] if recovery or rewrite fails.
    /// *(replaces existing doc comment)*
    pub fn evict_entity(&mut self, entity_id: EntityId) -> Result<()> {
        let entries = self.recover()?;
        let mut retained = Vec::with_capacity(entries.len());

        for entry in entries {
            match entry {
                WalEntry::SchemaMutation(m) => {
                    retained.push(WalEntry::SchemaMutation(m));
                }
                WalEntry::DataBatch(mut datoms) => {
                    datoms.retain(|d| d.e != entity_id && d.v != Value::Ref(entity_id));
                    if !datoms.is_empty() {
                        retained.push(WalEntry::DataBatch(datoms));
                    }
                }
            }
        }

        self.rewrite_entries(&retained)
    }

    /// Returns the parent directory containing this WAL file (defaulting to `"."`).
    pub fn data_dir(&self) -> PathBuf {
        self.path
            .parent()
            .map_or_else(|| PathBuf::from("."), std::path::Path::to_path_buf)
    }
}
