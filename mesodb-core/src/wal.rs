// mesodb-core/src/wal.rs

use rkyv::{Archive, Deserialize, Serialize};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
use tokio::sync::{mpsc, oneshot};

use crate::{
    config::WalSyncMode, datom::Datom, error::MesoError, schema::SchemaMutation, types::Result,
};

pub const WAL_MAGIC: &[u8; 8] = b"MESOWAL\0";
pub const WAL_VERSION: u32 = 1;
pub const WAL_HEADER_LEN: u64 = 16;
pub const MAX_WAL_FRAME_BYTES: u32 = 64 * 1024 * 1024; // 64 MiB

#[derive(Debug, Archive, Serialize, Deserialize)]
pub enum WalEntry {
    DataBatch(Vec<Datom>),
    SchemaMutation(SchemaMutation),
}

pub enum WalMessage {
    Sync(oneshot::Sender<()>),
    UpdateFile(File),
}

pub struct Wal {
    file: File,
    path: PathBuf,
    sync_tx: Option<mpsc::UnboundedSender<WalMessage>>,
    last_sync_rx: Option<oneshot::Receiver<()>>,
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
            "WAL file truncated before 16-byte header (len={})",
            file_len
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
            "Unsupported WAL version: expected {}, found {}",
            WAL_VERSION, version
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

    let len = bytes.len() as u32;
    let crc = crc32fast::hash(&bytes);

    let mut frame = Vec::with_capacity(8 + bytes.len());
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&bytes);
    Ok(frame)
}

impl Wal {
    #[allow(clippy::suspicious_open_options)]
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

        // Setup the Group Commit Background Flusher
        let (sync_tx, mut sync_rx) = mpsc::unbounded_channel::<WalMessage>();
        let mut sync_file = file.try_clone().map_err(MesoError::Io)?;

        tokio::spawn(async move {
            let mut pending = Vec::with_capacity(1000);
            loop {
                match sync_rx.recv().await {
                    Some(WalMessage::UpdateFile(new_file)) => {
                        sync_file = new_file;
                    }
                    Some(WalMessage::Sync(req)) => {
                        pending.push(req);
                        // Micro-batching window: Collect concurrent writes for 2ms
                        let sleep = tokio::time::sleep(tokio::time::Duration::from_millis(2));
                        tokio::pin!(sleep);

                        loop {
                            tokio::select! {
                                _ = &mut sleep => break,
                                msg_opt = sync_rx.recv() => {
                                    match msg_opt {
                                        Some(WalMessage::Sync(r)) => {
                                            pending.push(r);
                                            if pending.len() >= 1000 { break; } // Max batch size
                                        }
                                        Some(WalMessage::UpdateFile(new_file)) => {
                                            sync_file = new_file;
                                        }
                                        None => return, // Channel closed
                                    }
                                }
                            }
                        }

                        // Execute a single physical fsync for the entire group!
                        if let Ok(file_clone) = sync_file.try_clone() {
                            let _ =
                                tokio::task::spawn_blocking(move || file_clone.sync_all()).await;
                        }

                        // Notify all waiting callers simultaneously
                        for tx in pending.drain(..) {
                            let _ = tx.send(());
                        }
                    }
                    None => break, // Channel closed
                }
            }
        });

        Ok(Self {
            file,
            path: p,
            sync_tx: Some(sync_tx),
            last_sync_rx: None,
        })
    }

    pub fn append_entry(&mut self, entry: &WalEntry, sync_mode: &WalSyncMode) -> Result<()> {
        let frame = encode_wal_frame(entry)?;

        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(&frame)?;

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

    pub fn take_last_sync_rx(&mut self) -> Option<oneshot::Receiver<()>> {
        self.last_sync_rx.take()
    }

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
                eprintln!(
                    "WAL Recovery: Found invalid frame length {}, stopping.",
                    len
                );
                break;
            }

            let mut buffer = vec![0u8; len as usize];
            if self.file.read_exact(&mut buffer).is_err() {
                break;
            }

            let actual_crc = crc32fast::hash(&buffer);
            if actual_crc != expected_crc {
                eprintln!(
                    "WAL Recovery: CRC32 mismatch (expected {:#010x}, actual {:#010x}), stopping.",
                    expected_crc, actual_crc
                );
                break;
            }

            match rkyv::from_bytes::<WalEntry, rkyv::rancor::Error>(&buffer) {
                Ok(entry) => {
                    all_entries.push(entry);
                    last_valid_offset = self.file.stream_position()?;
                }
                Err(_) => {
                    eprintln!("WAL Recovery: Failed to deserialize entry, stopping.");
                    break;
                }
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

    /// Checkpoints the WAL by rewriting it.
    /// Drops any DataBatch with a transaction ID <= `safe_tx_id`.
    /// Retains all SchemaMutations and newer DataBatches.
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

        let tmp_path = self.path.with_extension("tmp");
        let mut tmp_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;

        tmp_file.write_all(&build_wal_header())?;
        for entry in &retained {
            let frame = encode_wal_frame(entry)?;
            tmp_file.write_all(&frame)?;
        }
        tmp_file.sync_all()?;

        std::fs::rename(&tmp_path, &self.path)?;

        self.file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.path)?;
        self.file.seek(SeekFrom::End(0))?;

        if let Some(tx) = &self.sync_tx {
            let new_fd = self.file.try_clone().map_err(MesoError::Io)?;
            let _ = tx.send(WalMessage::UpdateFile(new_fd));
        }

        Ok(())
    }

    pub fn data_dir(&self) -> PathBuf {
        self.path
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;
    use tempfile::NamedTempFile;

    #[tokio::test]
    async fn test_wal_append_and_recover() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();

        let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
        let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];

        wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
            .unwrap();
        if let Some(rx) = wal.take_last_sync_rx() {
            rx.await.unwrap();
        }

        wal.append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
            .unwrap();
        if let Some(rx) = wal.take_last_sync_rx() {
            rx.await.unwrap();
        }

        let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
        let recovered = recovering_wal.recover().unwrap();

        assert_eq!(recovered.len(), 2);

        if let WalEntry::DataBatch(datoms) = &recovered[0] {
            assert_eq!(datoms[0].e, 1);
        } else {
            panic!("Expected Envelope 1 to be a DataBatch");
        }

        if let WalEntry::DataBatch(datoms) = &recovered[1] {
            assert_eq!(datoms[0].e, 2);
        } else {
            panic!("Expected Envelope 2 to be a DataBatch");
        }
    }

    #[tokio::test]
    async fn test_wal_header_written_and_preserved_across_checkpoint() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();

        let initial_bytes = std::fs::read(temp_file.path()).unwrap();
        assert!(initial_bytes.len() >= 16);
        assert_eq!(&initial_bytes[0..8], WAL_MAGIC);
        assert_eq!(
            u32::from_le_bytes(initial_bytes[8..12].try_into().unwrap()),
            WAL_VERSION
        );

        let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
        let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];
        wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
            .unwrap();
        wal.append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
            .unwrap();
        wal.take_last_sync_rx().unwrap().await.unwrap();

        wal.checkpoint(1).unwrap();

        let after_bytes = std::fs::read(temp_file.path()).unwrap();
        assert!(after_bytes.len() >= 16);
        assert_eq!(&after_bytes[0..8], WAL_MAGIC);
        assert_eq!(
            u32::from_le_bytes(after_bytes[8..12].try_into().unwrap()),
            WAL_VERSION
        );
    }

    #[tokio::test]
    async fn test_wal_bit_flip_caught_by_crc32() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();

        let valid_batch = vec![Datom::assert(
            1,
            10,
            Value::Int64(0x1122_3344_5566_7788),
            1,
            1000,
            1000,
        )];
        wal.append_entry(&WalEntry::DataBatch(valid_batch), &WalSyncMode::Strict)
            .unwrap();
        wal.take_last_sync_rx().unwrap().await.unwrap();

        let second_batch = vec![Datom::assert(
            2,
            10,
            Value::Int64(0x1234_5678_9abc_def0),
            2,
            2000,
            2000,
        )];
        wal.append_entry(&WalEntry::DataBatch(second_batch), &WalSyncMode::Strict)
            .unwrap();
        wal.take_last_sync_rx().unwrap().await.unwrap();

        // Flip a single bit inside the second frame's Int64 payload
        let mut raw = std::fs::read(temp_file.path()).unwrap();
        let needle = 0x1234_5678_9abc_def0_i64.to_le_bytes();
        let pos = raw
            .windows(needle.len())
            .position(|w| w == needle)
            .expect("Int64 payload bytes not found in WAL");
        raw[pos] ^= 0x01;
        std::fs::write(temp_file.path(), &raw).unwrap();

        let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
        let recovered = recovering_wal.recover().unwrap();

        // Only the first uncorrupted frame survives
        assert_eq!(recovered.len(), 1);
        if let WalEntry::DataBatch(datoms) = &recovered[0] {
            assert_eq!(datoms[0].e, 1);
        } else {
            panic!("Expected DataBatch");
        }
    }

    #[tokio::test]
    async fn test_wal_corrupted_max_length_no_oom() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();

        let valid_batch = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
        wal.append_entry(&WalEntry::DataBatch(valid_batch), &WalSyncMode::Strict)
            .unwrap();
        wal.take_last_sync_rx().unwrap().await.unwrap();

        // Append a bogus frame header with len = u32::MAX
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(temp_file.path())
            .unwrap();
        file.write_all(&u32::MAX.to_le_bytes()).unwrap();
        file.write_all(&0u32.to_le_bytes()).unwrap();
        file.write_all(b"GARBAGE").unwrap();

        let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
        let recovered = recovering_wal.recover().unwrap();
        assert_eq!(recovered.len(), 1);
    }

    #[tokio::test]
    async fn test_wal_torn_tail_truncated_on_recovery() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();

        let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
        wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
            .unwrap();
        wal.take_last_sync_rx().unwrap().await.unwrap();

        let valid_len = std::fs::metadata(temp_file.path()).unwrap().len();

        // Simulate a torn write at the tail
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(temp_file.path())
            .unwrap();
        file.write_all(&100u32.to_le_bytes()).unwrap();
        file.write_all(&0xdead_beef_u32.to_le_bytes()).unwrap();
        file.write_all(b"PARTIAL").unwrap();
        drop(file);

        let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
        let recovered = recovering_wal.recover().unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            std::fs::metadata(temp_file.path()).unwrap().len(),
            valid_len,
            "Torn tail must be truncated back to last valid offset"
        );

        // Subsequent appends must succeed cleanly and recover intact
        let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];
        recovering_wal
            .append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
            .unwrap();
        recovering_wal.take_last_sync_rx().unwrap().await.unwrap();

        let mut final_wal = Wal::open(temp_file.path()).unwrap();
        let final_recovered = final_wal.recover().unwrap();
        assert_eq!(final_recovered.len(), 2);
    }

    #[tokio::test]
    async fn test_wal_checkpoint_pruning() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();

        wal.append_entry(
            &WalEntry::DataBatch(vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)]),
            &WalSyncMode::Strict,
        )
        .unwrap();

        let schema_mutation = crate::schema::SchemaMutation::AddAttribute {
            tx_id: 2,
            timestamp: 1500,
            attribute: crate::schema::Attribute {
                id: 11,
                ident: ":test/new".into(),
                value_type: crate::schema::ValueType::String,
                is_unique: false,
                unique: crate::schema::UniqueMode::None,
                cardinality: crate::schema::Cardinality::One,
                is_component: false,
                no_history: false,
            },
        };
        wal.append_entry(
            &WalEntry::SchemaMutation(schema_mutation),
            &WalSyncMode::Strict,
        )
        .unwrap();

        wal.append_entry(
            &WalEntry::DataBatch(vec![Datom::assert(
                2,
                11,
                Value::String("keep".into()),
                3,
                2000,
                2000,
            )]),
            &WalSyncMode::Strict,
        )
        .unwrap();

        if let Some(rx) = wal.take_last_sync_rx() {
            rx.await.unwrap();
        }

        wal.checkpoint(2).unwrap();

        let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
        let recovered = recovering_wal.recover().unwrap();

        assert_eq!(
            recovered.len(),
            2,
            "WAL should have pruned exactly 1 DataBatch"
        );

        match &recovered[0] {
            WalEntry::SchemaMutation(m) => match m {
                crate::schema::SchemaMutation::AddAttribute { tx_id, .. } => assert_eq!(*tx_id, 2),
            },
            _ => panic!("Expected first retained entry to be a SchemaMutation"),
        }

        match &recovered[1] {
            WalEntry::DataBatch(datoms) => assert_eq!(datoms[0].t, 3),
            _ => panic!("Expected second retained entry to be the newer DataBatch"),
        }
    }

    #[tokio::test]
    async fn test_wal_group_commit_batching() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();
        let mut receivers = Vec::new();

        for i in 1..=5 {
            let batch = vec![Datom::assert(
                i,
                10,
                Value::Int64(i as i64),
                i,
                1000 + i as i64,
                1000 + i as i64,
            )];
            wal.append_entry(&WalEntry::DataBatch(batch), &WalSyncMode::Strict)
                .unwrap();

            receivers.push(wal.take_last_sync_rx().unwrap());
        }

        for rx in receivers {
            assert!(
                rx.await.is_ok(),
                "The background flusher should successfully notify the waiting transaction"
            );
        }

        let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
        let recovered = recovering_wal.recover().unwrap();
        assert_eq!(
            recovered.len(),
            5,
            "All 5 concurrent transactions must be safely persisted"
        );
    }

    #[tokio::test]
    async fn test_wal_flusher_file_rotation() {
        let temp_file = NamedTempFile::new().unwrap();
        let mut wal = Wal::open(temp_file.path()).unwrap();

        let batch1 = vec![Datom::assert(1, 10, Value::Int64(100), 1, 1000, 1000)];
        wal.append_entry(&WalEntry::DataBatch(batch1), &WalSyncMode::Strict)
            .unwrap();
        wal.take_last_sync_rx().unwrap().await.unwrap();

        wal.checkpoint(1).unwrap();

        let batch2 = vec![Datom::assert(2, 10, Value::Int64(200), 2, 2000, 2000)];
        wal.append_entry(&WalEntry::DataBatch(batch2), &WalSyncMode::Strict)
            .unwrap();

        let sync_result = wal.take_last_sync_rx().unwrap().await;
        assert!(
            sync_result.is_ok(),
            "The background flusher must successfully sync against the rotated file descriptor"
        );

        let mut recovering_wal = Wal::open(temp_file.path()).unwrap();
        let recovered = recovering_wal.recover().unwrap();

        assert_eq!(recovered.len(), 1);
        if let WalEntry::DataBatch(datoms) = &recovered[0] {
            assert_eq!(datoms[0].e, 2);
        } else {
            panic!("Expected DataBatch");
        }
    }
}
