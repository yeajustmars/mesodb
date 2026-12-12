// mesodb-core/src/db.rs

use ahash::{AHashMap, AHashSet};
use arrow::{array::Array, record_batch::RecordBatch};
use parking_lot::RwLock;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::create_dir_all,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, mpsc};

use crate::{
    bitmap::{BitmapSnapshot, BitmapStore, hash_value},
    btree::{
        AevtIndex, AevtSnapshot, AvetIndex, AvetSnapshot, EavtIndex, EavtSnapshot, VaetIndex,
        VaetSnapshot,
    },
    config::Config,
    error::MesoError,
    formatter,
    lock::DirLock,
    memtable::{
        COL_A, COL_E, COL_OP, COL_TX_TIME, COL_V_BOOL, COL_V_BYTES, COL_V_DEC, COL_V_FLOAT,
        COL_V_INT, COL_V_KW, COL_V_REF, COL_V_STR, COL_V_TIME, COL_V_UUID, COL_VALID_FROM,
        MemTable,
    },
    overlay::{NowVtTracker, RamOverlay},
    page::encode_value_sort_key,
    parser,
    planner::QueryPlanner,
    schema::{Attribute, Cardinality, SchemaMap, SchemaTimeline, ValueType},
    storage::BackgroundCompactor,
    transactor::{Fact, Transactor, TxReport},
    types::{AttributeId, EntityId, Result, Value, decode_decimal_bytes},
};

struct PendingFlush {
    batches: Vec<(u64, RecordBatch)>,
    rows: usize,
    bytes: usize,
}

struct FlushPayload {
    max_tx_id: u64,
    evict_tx_ids: Vec<u64>,
    batch: RecordBatch,
}

enum WorkerCommand {
    Flush {
        payload: Option<FlushPayload>,
        ack: Option<tokio::sync::oneshot::Sender<Result<()>>>,
    },
    Compact {
        ack: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Shutdown {
        ack: tokio::sync::oneshot::Sender<()>,
    },
}

type RetiredManifestBatch = Vec<(Arc<Vec<PathBuf>>, Vec<PathBuf>)>;

pub struct MesoDb {
    /// Exclusive advisory lock on the database directory; released on drop.
    _dir_lock: DirLock,
    /// The transactor is the single writer, guarded by a Tokio Mutex.
    transactor: Arc<Mutex<Transactor>>,
    /// The WorldView is an atomic pointer. Swapping it takes nanoseconds.
    world_view: Arc<RwLock<Arc<WorldView>>>,
    /// Accumulates un-flushed batches until row or byte thresholds are reached.
    pending_flush: parking_lot::Mutex<PendingFlush>,
    /// The channel to send commands and sealed MemTable batches to the background worker.
    flush_tx: mpsc::Sender<WorkerCommand>,
}

impl MesoDb {
    fn scan_parquet_manifest(pq_dir: &Path) -> (Vec<PathBuf>, Vec<PathBuf>, u64) {
        let mut compacted = Vec::new();
        let mut volatile = Vec::new();
        let mut max_tx_id = 0u64;

        let mut orphan_retracts = Vec::new();
        if let Ok(entries) = std::fs::read_dir(pq_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().to_string();
                if name.ends_with(".tmp") {
                    let _ = std::fs::remove_file(&path);
                    continue;
                }
                if let Some(stem) = name
                    .strip_prefix("compacted-")
                    .and_then(|s| s.strip_suffix(".parquet"))
                {
                    if let Ok(tx_id) = stem.parse::<u64>() {
                        max_tx_id = max_tx_id.max(tx_id);
                    }
                    compacted.push(path);
                } else if let Some(stem) = name
                    .strip_prefix("part-")
                    .and_then(|s| s.strip_suffix(".parquet"))
                {
                    if let Ok(tx_id) = stem.parse::<u64>() {
                        max_tx_id = max_tx_id.max(tx_id);
                    }
                    volatile.push(path);
                } else if let Some(stem) = name
                    .strip_prefix("retract-")
                    .and_then(|s| s.strip_suffix(".parquet"))
                {
                    orphan_retracts.push((stem.to_string(), path));
                }
            }
        }

        for (stem, path) in orphan_retracts {
            if !pq_dir.join(format!("compacted-{stem}.parquet")).exists() {
                let _ = std::fs::remove_file(path);
            }
        }

        compacted.sort();
        volatile.sort();
        (compacted, volatile, max_tx_id)
    }

    fn batch_tx_watermark(batch: &RecordBatch) -> i64 {
        if batch.num_rows() == 0 {
            return SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_micros() as i64);
        }
        if let Some(tx_time_col) = batch
            .column(COL_TX_TIME)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
        {
            let mut max_ts = i64::MIN;
            for i in 0..batch.num_rows() {
                max_ts = max_ts.max(tx_time_col.value(i));
            }
            if max_ts != i64::MIN {
                return max_ts;
            }
        }
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros() as i64)
    }

    fn persist_now_vt(data_dir: &Path, tracker: &NowVtTracker) -> Result<()> {
        let final_path = data_dir.join("now_vt.idx");
        let tmp_path = data_dir.join("now_vt.idx.tmp");

        let cap = 24 + tracker.one.len() * 20 + tracker.many.len() * 36;
        let mut buf = Vec::with_capacity(cap);
        buf.extend_from_slice(b"MNVT0001");
        buf.extend_from_slice(&(tracker.one.len() as u64).to_le_bytes());
        for (&(e, a), &vt) in &tracker.one {
            buf.extend_from_slice(&e.to_le_bytes());
            buf.extend_from_slice(&a.to_le_bytes());
            buf.extend_from_slice(&vt.to_le_bytes());
        }
        buf.extend_from_slice(&(tracker.many.len() as u64).to_le_bytes());
        for (&(e, a, h), &vt) in &tracker.many {
            buf.extend_from_slice(&e.to_le_bytes());
            buf.extend_from_slice(&a.to_le_bytes());
            buf.extend_from_slice(&h.to_le_bytes());
            buf.extend_from_slice(&vt.to_le_bytes());
        }

        let mut file = std::fs::File::create(&tmp_path)?;
        std::io::Write::write_all(&mut file, &buf)?;
        file.sync_all()?;
        std::fs::rename(tmp_path, final_path)?;
        Ok(())
    }

    fn decode_now_vt_bytes(bytes: &[u8]) -> Option<NowVtTracker> {
        if bytes.len() < 24 || &bytes[0..8] != b"MNVT0001" {
            return None;
        }
        let one_len = u64::from_le_bytes(bytes[8..16].try_into().ok()?) as usize;
        let one_bytes = one_len.checked_mul(20)?;
        let many_len_offset = 16usize.checked_add(one_bytes)?;
        let many_start = many_len_offset.checked_add(8)?;
        if bytes.len() < many_start {
            return None;
        }
        let many_len =
            u64::from_le_bytes(bytes[many_len_offset..many_start].try_into().ok()?) as usize;
        let many_bytes = many_len.checked_mul(36)?;
        let total_expected = many_start.checked_add(many_bytes)?;
        if bytes.len() != total_expected {
            return None;
        }

        let mut one = AHashMap::new();
        one.reserve(one_len);
        let mut pos = 16;
        for _ in 0..one_len {
            let e = u64::from_le_bytes(bytes[pos..pos + 8].try_into().ok()?);
            let a = u32::from_le_bytes(bytes[pos + 8..pos + 12].try_into().ok()?);
            let vt = i64::from_le_bytes(bytes[pos + 12..pos + 20].try_into().ok()?);
            one.insert((e, a), vt);
            pos += 20;
        }

        let mut many = AHashMap::new();
        many.reserve(many_len);
        pos = many_start;
        for _ in 0..many_len {
            let e = u64::from_le_bytes(bytes[pos..pos + 8].try_into().ok()?);
            let a = u32::from_le_bytes(bytes[pos + 8..pos + 12].try_into().ok()?);
            let h = u128::from_le_bytes(bytes[pos + 12..pos + 28].try_into().ok()?);
            let vt = i64::from_le_bytes(bytes[pos + 28..pos + 36].try_into().ok()?);
            many.insert((e, a, h), vt);
            pos += 36;
        }

        Some(NowVtTracker { one, many })
    }

    fn load_or_hydrate_now_vt(
        data_dir: &Path,
        compacted_files: &[PathBuf],
        volatile_files: &[PathBuf],
        schema: &SchemaMap,
        eavt_snap: &EavtSnapshot,
    ) -> Result<NowVtTracker> {
        let _ = std::fs::remove_file(data_dir.join("now_vt.idx.tmp"));
        if let Ok(bytes) = std::fs::read(data_dir.join("now_vt.idx"))
            && let Some(tracker) = Self::decode_now_vt_bytes(&bytes)
        {
            return Ok(tracker);
        }

        let mut tracker = NowVtTracker::default();

        for path in compacted_files {
            let file = std::fs::File::open(path)?;
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)?
                    .build()?;
            for batch_res in reader {
                let batch = batch_res?;
                for row in crate::storage::decode_batch_rows(&batch)? {
                    let is_many = schema
                        .get_by_id(row.a)
                        .is_some_and(|attr| attr.cardinality == Cardinality::Many);
                    if row.valid_from <= row.tx_time {
                        if is_many {
                            let key = (row.e, row.a, hash_value(&row.v));
                            tracker
                                .many
                                .entry(key)
                                .and_modify(|cur| *cur = (*cur).max(row.valid_from))
                                .or_insert(row.valid_from);
                        } else {
                            let key = (row.e, row.a);
                            tracker
                                .one
                                .entry(key)
                                .and_modify(|cur| *cur = (*cur).max(row.valid_from))
                                .or_insert(row.valid_from);
                        }
                    }
                    if row.valid_to < i64::MAX {
                        if is_many {
                            let still_live = eavt_snap
                                .get_many(row.e, row.a)?
                                .iter()
                                .any(|dv| dv == &row.v);
                            if !still_live {
                                let key = (row.e, row.a, hash_value(&row.v));
                                tracker
                                    .many
                                    .entry(key)
                                    .and_modify(|cur| *cur = (*cur).max(row.valid_to))
                                    .or_insert(row.valid_to);
                            }
                        } else if eavt_snap.get_one(row.e, row.a)?.as_ref() != Some(&row.v) {
                            let key = (row.e, row.a);
                            tracker
                                .one
                                .entry(key)
                                .and_modify(|cur| *cur = (*cur).max(row.valid_to))
                                .or_insert(row.valid_to);
                        }
                    }
                }
            }
        }

        for path in volatile_files {
            let file = std::fs::File::open(path)?;
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)?
                    .build()?;
            for batch_res in reader {
                let batch = batch_res?;
                for row in crate::storage::decode_batch_rows(&batch)? {
                    if row.valid_from > row.tx_time {
                        continue;
                    }
                    let is_many = schema
                        .get_by_id(row.a)
                        .is_some_and(|attr| attr.cardinality == Cardinality::Many);
                    if is_many {
                        let key = (row.e, row.a, hash_value(&row.v));
                        tracker
                            .many
                            .entry(key)
                            .and_modify(|cur| *cur = (*cur).max(row.valid_from))
                            .or_insert(row.valid_from);
                    } else {
                        let key = (row.e, row.a);
                        tracker
                            .one
                            .entry(key)
                            .and_modify(|cur| *cur = (*cur).max(row.valid_from))
                            .or_insert(row.valid_from);
                    }
                }
            }
        }

        Ok(tracker)
    }

    fn rebuild_ram_overlay(
        ram_batches: &[(u64, RecordBatch)],
        schema: &SchemaMap,
        base_vt: &NowVtTracker,
    ) -> Result<RamOverlay> {
        let mut overlay = RamOverlay::with_base_vt(base_vt);
        for (_, batch) in ram_batches {
            if batch.num_rows() > 0 {
                let watermark = Self::batch_tx_watermark(batch);
                overlay.apply_batch(batch, schema, watermark)?;
            }
        }
        Ok(overlay)
    }

    fn rebuild_dirty_entities(
        ram_batches: &[(u64, RecordBatch)],
    ) -> AHashMap<AttributeId, AHashSet<EntityId>> {
        let mut dirty_map: AHashMap<AttributeId, AHashSet<EntityId>> = AHashMap::new();
        for (_, batch) in ram_batches {
            if let (Some(e_col), Some(a_col)) = (
                batch
                    .column(COL_E)
                    .as_any()
                    .downcast_ref::<arrow::array::UInt64Array>(),
                batch
                    .column(COL_A)
                    .as_any()
                    .downcast_ref::<arrow::array::UInt32Array>(),
            ) {
                for i in 0..batch.num_rows() {
                    dirty_map
                        .entry(a_col.value(i))
                        .or_default()
                        .insert(e_col.value(i));
                }
            }
        }
        dirty_map
    }

    pub fn open<P: AsRef<Path>>(path: P, schema: SchemaMap, config: Config) -> Result<Self> {
        let data_dir = path.as_ref().parent().unwrap().to_path_buf();
        let pq_dir = data_dir.join("parquet");
        create_dir_all(&data_dir)?;
        let dir_lock = DirLock::acquire(&data_dir)?;
        create_dir_all(&pq_dir)?;

        let (initial_compacted, initial_volatile, max_persisted_tx_id) =
            Self::scan_parquet_manifest(&pq_dir);

        // Initialize Tier 1 Covering Quartet B+Trees + BitmapStore (Owned by background worker)
        let eavt_index = EavtIndex::open(data_dir.join("eavt.idx"))?;
        let aevt_index = AevtIndex::open(data_dir.join("aevt.idx"))?;
        let avet_index = AvetIndex::open(data_dir.join("avet.idx"))?;
        let vaet_index = VaetIndex::open(data_dir.join("vaet.idx"))?;
        let bitmap_store = BitmapStore::open(data_dir.join("bitmaps.idx"))?;

        // Take initial immutable snapshots for WorldView & Transactor startup hydration
        let eavt_snap = Arc::new(eavt_index.snapshot());
        let aevt_snap = Arc::new(aevt_index.snapshot());
        let avet_snap = Arc::new(avet_index.snapshot());
        let vaet_snap = Arc::new(vaet_index.snapshot());
        let bitmap_snap = Arc::new(bitmap_store.snapshot());

        let (mut transactor, recovered_batch) = Transactor::new_with_persisted_parquet(
            path,
            schema,
            config.clone(),
            max_persisted_tx_id,
            Some(eavt_snap.clone()),
            Some(avet_snap.clone()),
            &initial_compacted,
            &initial_volatile,
        )?;

        let recovered_schema = transactor.schema.clone();
        let recovered_timeline = transactor.timeline.clone();

        let initial_now_vt = Arc::new(Self::load_or_hydrate_now_vt(
            &data_dir,
            &initial_compacted,
            &initial_volatile,
            &recovered_schema,
            &eavt_snap,
        )?);
        transactor.persisted_now_vt = Some(initial_now_vt.clone());

        let mut initial_ram = Vec::new();
        let empty_batch = MemTable::new(0).finish()?;
        initial_ram.push((0, empty_batch));

        let mut initial_flush_payload = None;
        if recovered_batch.num_rows() > 0 {
            let recovery_tx_id = transactor.current_tx_id.saturating_sub(1);
            initial_ram.push((recovery_tx_id, recovered_batch.clone()));

            initial_flush_payload = Some(FlushPayload {
                max_tx_id: recovery_tx_id,
                evict_tx_ids: vec![recovery_tx_id],
                batch: recovered_batch,
            });
        }

        let initial_overlay =
            Self::rebuild_ram_overlay(&initial_ram, &recovered_schema, &initial_now_vt)?;
        let initial_dirty = Self::rebuild_dirty_entities(&initial_ram);
        let transactor = Arc::new(Mutex::new(transactor));

        let world_view = Arc::new(RwLock::new(Arc::new(WorldView {
            ram_batches: Arc::new(initial_ram),
            compacted_files: Arc::new(initial_compacted),
            volatile_files: Arc::new(initial_volatile),
            data_dir: data_dir.clone(),
            schema: Arc::new(recovered_schema),
            timeline: Arc::new(recovered_timeline),
            eavt_index: eavt_snap,
            aevt_index: aevt_snap,
            avet_index: avet_snap,
            vaet_index: vaet_snap,
            bitmap_index: bitmap_snap,
            ram_overlay: Arc::new(initial_overlay),
            dirty_entities: Arc::new(initial_dirty),
            persisted_now_vt: initial_now_vt.clone(),
        })));

        let channel_cap = config.compactor.backpressure_threshold.max(1);
        let (flush_tx, flush_rx) = mpsc::channel(channel_cap);

        if let Some(payload) = initial_flush_payload {
            let _ = flush_tx.try_send(WorkerCommand::Flush {
                payload: Some(payload),
                ack: None,
            });
        }

        Self::spawn_background_worker(
            data_dir,
            max_persisted_tx_id,
            initial_now_vt,
            flush_rx,
            transactor.clone(),
            world_view.clone(),
            config,
            eavt_index,
            aevt_index,
            avet_index,
            vaet_index,
            bitmap_store,
        );

        Ok(Self {
            _dir_lock: dir_lock,
            transactor,
            world_view,
            pending_flush: parking_lot::Mutex::new(PendingFlush {
                batches: Vec::new(),
                rows: 0,
                bytes: 0,
            }),
            flush_tx,
        })
    }

    /// Returns a lock-free snapshot of the current `WorldView`.
    pub fn world_view(&self) -> Arc<WorldView> {
        self.world_view.read().clone()
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_background_worker(
        data_dir: PathBuf,
        initial_flushed_tx_id: u64,
        initial_now_vt: Arc<NowVtTracker>,
        mut flush_rx: mpsc::Receiver<WorkerCommand>,
        transactor: Arc<Mutex<Transactor>>,
        world_view: Arc<RwLock<Arc<WorldView>>>,
        config: Config,
        mut eavt_index: EavtIndex,
        mut aevt_index: AevtIndex,
        mut avet_index: AvetIndex,
        mut vaet_index: VaetIndex,
        mut bitmap_store: BitmapStore,
    ) {
        tokio::spawn(async move {
            let compactor = BackgroundCompactor::new(data_dir.clone());
            let mut last_flushed_tx_id = initial_flushed_tx_id;
            let mut retired_files: RetiredManifestBatch = Vec::new();
            let mut persisted_now_vt = initial_now_vt;

            let reap_retired = |retired: &mut RetiredManifestBatch| {
                retired.retain(|(old_manifest, files)| {
                    if Arc::strong_count(old_manifest) == 1 {
                        for path in files {
                            let _ = std::fs::remove_file(path);
                            if let Some(sidecar) = crate::storage::retraction_sidecar_path(path) {
                                let _ = std::fs::remove_file(sidecar);
                            }
                        }
                        false
                    } else {
                        true
                    }
                });
            };

            let run_compaction = |compactor: BackgroundCompactor,
                                  world_view: Arc<RwLock<Arc<WorldView>>>,
                                  output_id: u64,
                                  force: bool| async move {
                let (prev_compacted, prev_volatile, many_attr_ids) = {
                    let view = world_view.read();
                    (
                        view.compacted_files.as_ref().clone(),
                        view.volatile_files.as_ref().clone(),
                        view.schema.many_attribute_ids(),
                    )
                };

                let should_compact = if force {
                    prev_volatile.len() >= 2
                        || (!prev_volatile.is_empty() && !prev_compacted.is_empty())
                } else {
                    prev_volatile.len() >= 2
                };

                if !should_compact {
                    return Ok::<Option<RetiredManifestBatch>, MesoError>(None);
                }

                let mut all_inputs = Vec::with_capacity(prev_compacted.len() + prev_volatile.len());
                all_inputs.extend(prev_compacted.iter().cloned());
                all_inputs.extend(prev_volatile.iter().cloned());

                let compacted_path = compactor
                    .compact_retaining_sources(&all_inputs, output_id, &many_attr_ids)
                    .await?;

                let (old_compacted_arc, old_volatile_arc) = {
                    let mut writer = world_view.write();
                    let world_view_mut = Arc::make_mut(&mut *writer);

                    let old_compacted = world_view_mut.compacted_files.clone();
                    let old_volatile = world_view_mut.volatile_files.clone();

                    let mut next_volatile = old_volatile.as_ref().clone();
                    next_volatile.retain(|p| !prev_volatile.contains(p));
                    world_view_mut.volatile_files = Arc::new(next_volatile);

                    let mut next_compacted = old_compacted.as_ref().clone();
                    next_compacted.retain(|p| !prev_compacted.contains(p));
                    next_compacted.push(compacted_path.clone());
                    world_view_mut.compacted_files = Arc::new(next_compacted);

                    (old_compacted, old_volatile)
                };

                let mut retired_batch = Vec::with_capacity(2);
                let retire_compacted: Vec<PathBuf> = prev_compacted
                    .into_iter()
                    .filter(|p| p != &compacted_path)
                    .collect();
                if !retire_compacted.is_empty() {
                    retired_batch.push((old_compacted_arc, retire_compacted));
                }
                if !prev_volatile.is_empty() {
                    retired_batch.push((old_volatile_arc, prev_volatile));
                }

                Ok(Some(retired_batch))
            };

            while let Some(cmd) = flush_rx.recv().await {
                reap_retired(&mut retired_files);

                match cmd {
                    WorkerCommand::Flush { payload, ack } => {
                        let Some(FlushPayload {
                            max_tx_id,
                            evict_tx_ids,
                            batch,
                        }) = payload
                        else {
                            if let Some(tx) = ack {
                                let _ = tx.send(Ok(()));
                            }
                            continue;
                        };

                        let schema_snap = world_view.read().schema.clone();
                        let mut next_now_vt = (*persisted_now_vt).clone();
                        let mut flushed_snaps = None;
                        let step_res: Result<()> = (|| {
                            Self::update_indexes_from_batch(
                                &mut eavt_index,
                                &mut aevt_index,
                                &mut avet_index,
                                &mut vaet_index,
                                &mut bitmap_store,
                                &mut next_now_vt.one,
                                &mut next_now_vt.many,
                                &schema_snap,
                                &batch,
                            )?;

                            // 1. Persist all Tier-1 quartet indexes + BitmapStore + NowVtTracker before Parquet
                            eavt_index.flush()?;
                            aevt_index.flush()?;
                            avet_index.flush()?;
                            vaet_index.flush()?;
                            bitmap_store.flush()?;
                            Self::persist_now_vt(&data_dir, &next_now_vt)?;

                            // 2. Atomically write Parquet part file
                            let file_path = compactor.flush_to_parquet(batch, max_tx_id)?;

                            let new_eavt_snap = Arc::new(eavt_index.snapshot());
                            let new_aevt_snap = Arc::new(aevt_index.snapshot());
                            let new_avet_snap = Arc::new(avet_index.snapshot());
                            let new_vaet_snap = Arc::new(vaet_index.snapshot());
                            let new_bitmap_snap = Arc::new(bitmap_store.snapshot());
                            let new_now_vt = Arc::new(next_now_vt);

                            // 3. Atomically swap RAM batches, RamOverlay, Parquet manifest, and snapshots
                            {
                                let mut writer = world_view.write();
                                let world_view_mut = Arc::make_mut(&mut *writer);
                                let ram_vec_mut = Arc::make_mut(&mut world_view_mut.ram_batches);

                                ram_vec_mut.retain(|(id, _)| !evict_tx_ids.contains(id));

                                let next_overlay = Self::rebuild_ram_overlay(
                                    ram_vec_mut,
                                    &world_view_mut.schema,
                                    &new_now_vt,
                                )?;
                                let remaining_dirty = Self::rebuild_dirty_entities(ram_vec_mut);

                                let vol_mut = Arc::make_mut(&mut world_view_mut.volatile_files);
                                vol_mut.push(file_path);

                                world_view_mut.ram_overlay = Arc::new(next_overlay);
                                world_view_mut.dirty_entities = Arc::new(remaining_dirty);
                                world_view_mut.persisted_now_vt = new_now_vt.clone();

                                world_view_mut.eavt_index = new_eavt_snap.clone();
                                world_view_mut.aevt_index = new_aevt_snap;
                                world_view_mut.avet_index = new_avet_snap.clone();
                                world_view_mut.vaet_index = new_vaet_snap;
                                world_view_mut.bitmap_index = new_bitmap_snap;
                            }

                            flushed_snaps = Some((new_eavt_snap, new_avet_snap, new_now_vt));
                            Ok(())
                        })();

                        if step_res.is_ok() {
                            last_flushed_tx_id = last_flushed_tx_id.max(max_tx_id);

                            if let Some((eavt_s, avet_s, now_vt_s)) = flushed_snaps {
                                persisted_now_vt = now_vt_s.clone();

                                // 4. Refresh Transactor persisted snapshots/watermarks & checkpoint WAL
                                let mut tx_guard = transactor.lock().await;
                                tx_guard.persisted_eavt = Some(eavt_s);
                                tx_guard.persisted_avet = Some(avet_s);
                                tx_guard.persisted_now_vt = Some(now_vt_s);
                                if let Err(e) = tx_guard.wal.checkpoint(max_tx_id) {
                                    eprintln!(
                                        "Warning: WAL checkpoint failed at Tx {}: {:?}",
                                        max_tx_id, e
                                    );
                                }
                            }
                        } else if let Err(ref e) = step_res {
                            eprintln!(
                                "Error flushing Tx {}; retaining RAM batches: {:?}",
                                max_tx_id, e
                            );
                        }

                        if let Some(tx) = ack {
                            let _ = tx.send(step_res);
                        }

                        let volatile_count = world_view.read().volatile_files.len();
                        if volatile_count >= config.compactor.backpressure_threshold {
                            match run_compaction(
                                compactor.clone(),
                                world_view.clone(),
                                last_flushed_tx_id,
                                false,
                            )
                            .await
                            {
                                Ok(Some(retired_batch)) => {
                                    retired_files.extend(retired_batch);
                                    reap_retired(&mut retired_files);
                                }
                                Ok(None) => {}
                                Err(e) => {
                                    eprintln!(
                                        "Background compaction failed for Tx {}: {:?}",
                                        last_flushed_tx_id, e
                                    );
                                }
                            }
                        }
                    }
                    WorkerCommand::Compact { ack } => {
                        let res = match run_compaction(
                            compactor.clone(),
                            world_view.clone(),
                            last_flushed_tx_id,
                            true,
                        )
                        .await
                        {
                            Ok(Some(retired_batch)) => {
                                retired_files.extend(retired_batch);
                                reap_retired(&mut retired_files);
                                Ok(())
                            }
                            Ok(None) => Ok(()),
                            Err(e) => Err(e),
                        };
                        let _ = ack.send(res);
                    }
                    WorkerCommand::Shutdown { ack } => {
                        reap_retired(&mut retired_files);
                        let _ = ack.send(());
                        break;
                    }
                }
            }
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn update_indexes_from_batch(
        eavt_index: &mut EavtIndex,
        aevt_index: &mut AevtIndex,
        avet_index: &mut AvetIndex,
        vaet_index: &mut VaetIndex,
        bitmap_store: &mut BitmapStore,
        now_watermarks_one: &mut AHashMap<(EntityId, AttributeId), i64>,
        now_watermarks_many: &mut AHashMap<(EntityId, AttributeId, u128), i64>,
        schema: &SchemaMap,
        batch: &RecordBatch,
    ) -> Result<()> {
        let e_col = batch
            .column(COL_E)
            .as_any()
            .downcast_ref::<arrow::array::UInt64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing e column".into()))?;
        let a_col = batch
            .column(COL_A)
            .as_any()
            .downcast_ref::<arrow::array::UInt32Array>()
            .ok_or_else(|| MesoError::Serialization("Missing a column".into()))?;
        let v_bool = batch
            .column(COL_V_BOOL)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_bool".into()))?;
        let v_int = batch
            .column(COL_V_INT)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing v_int".into()))?;
        let v_float = batch
            .column(COL_V_FLOAT)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing v_float".into()))?;
        let v_str = batch
            .column(COL_V_STR)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_str".into()))?;
        let v_ref = batch
            .column(COL_V_REF)
            .as_any()
            .downcast_ref::<arrow::array::UInt64Array>()
            .ok_or_else(|| MesoError::Serialization("Missing v_ref".into()))?;
        let v_time = batch
            .column(COL_V_TIME)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_time".into()))?;
        let v_uuid = batch
            .column(COL_V_UUID)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_uuid".into()))?;
        let v_kw = batch
            .column(COL_V_KW)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_kw".into()))?;
        let v_dec = batch
            .column(COL_V_DEC)
            .as_any()
            .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_dec".into()))?;
        let v_bytes = batch
            .column(COL_V_BYTES)
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .ok_or_else(|| MesoError::Serialization("Missing v_bytes".into()))?;
        let tx_time_col = batch
            .column(COL_TX_TIME)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .ok_or_else(|| MesoError::Serialization("Missing tx_time".into()))?;
        let op_col = batch
            .column(COL_OP)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or_else(|| MesoError::Serialization("Missing op".into()))?;
        let valid_from_col = batch
            .column(COL_VALID_FROM)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .ok_or_else(|| MesoError::Serialization("Missing valid_from".into()))?;

        for i in 0..batch.num_rows() {
            // Rule 1 (Valid-Time Gating): Future-dated facts do NOT write to "Now" indexes.
            let valid_from = valid_from_col.value(i);
            let tx_time = tx_time_col.value(i);
            if valid_from > tx_time {
                continue;
            }

            let e = e_col.value(i);
            let a = a_col.value(i);
            let op = op_col.value(i);

            let val = if v_bool.is_valid(i) {
                Value::Boolean(v_bool.value(i))
            } else if v_int.is_valid(i) {
                Value::Int64(v_int.value(i))
            } else if v_float.is_valid(i) {
                Value::Float64(v_float.value(i))
            } else if v_str.is_valid(i) {
                Value::String(v_str.value(i).to_string())
            } else if v_ref.is_valid(i) {
                Value::Ref(v_ref.value(i))
            } else if v_time.is_valid(i) {
                Value::Timestamp(v_time.value(i))
            } else if v_uuid.is_valid(i) {
                let bytes: [u8; 16] = v_uuid
                    .value(i)
                    .try_into()
                    .map_err(|_| MesoError::Serialization("Invalid 16-byte UUID".into()))?;
                Value::Uuid(bytes)
            } else if v_kw.is_valid(i) {
                Value::Keyword(v_kw.value(i).to_string())
            } else if v_dec.is_valid(i) {
                let (mantissa, scale) = decode_decimal_bytes(v_dec.value(i))?;
                Value::Decimal { mantissa, scale }
            } else if v_bytes.is_valid(i) {
                Value::Bytes(v_bytes.value(i).to_vec())
            } else {
                continue;
            };

            let is_many = schema
                .get_by_id(a)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);

            // Retroactive Valid-Time Guard: never let an older valid_from overwrite a newer "Now" state.
            if is_many {
                let v_hash = hash_value(&val);
                if now_watermarks_many
                    .get(&(e, a, v_hash))
                    .is_some_and(|&latest| valid_from < latest)
                {
                    continue;
                }
                now_watermarks_many.insert((e, a, v_hash), valid_from);
            } else {
                if now_watermarks_one
                    .get(&(e, a))
                    .is_some_and(|&latest| valid_from < latest)
                {
                    continue;
                }
                now_watermarks_one.insert((e, a), valid_from);
            }

            // Rule 2 & 3: Propagate all errors with `?` and maintain all 4 quartet indexes + bitmap.
            if op {
                if is_many {
                    eavt_index.put_many(e, a, &val)?;
                    aevt_index.put_many(a, e, &val)?;
                } else {
                    eavt_index.put_one(e, a, &val)?;
                    aevt_index.put_one(a, e, &val)?;
                }
                avet_index.put(a, &val, e, true)?;
                bitmap_store.put(a, &val, e, true)?;
                if let Value::Ref(target_e) = val {
                    vaet_index.put(target_e, a, e, true)?;
                }
            } else {
                if is_many {
                    eavt_index.delete_many(e, a, &val)?;
                    aevt_index.delete_many(a, e, &val)?;
                } else {
                    eavt_index.delete_one(e, a)?;
                    aevt_index.delete_one(a, e)?;
                }
                avet_index.put(a, &val, e, false)?;
                bitmap_store.put(a, &val, e, false)?;
                if let Value::Ref(target_e) = val {
                    vaet_index.put(target_e, a, e, false)?;
                }
            }
        }
        Ok(())
    }

    /// Takes an IMMUTABLE reference (&self).
    /// Standard transaction using the current system time.
    pub async fn transact(&self, facts: Vec<Fact>) -> Result<TxReport> {
        self.execute(facts, None).await
    }

    /// Transaction that overrides the system time with a custom timestamp.
    /// Crucial for historical migrations, bitemporal testing, and syncing.
    pub async fn transact_at(&self, facts: Vec<Fact>, custom_now: i64) -> Result<TxReport> {
        self.execute(facts, Some(custom_now)).await
    }

    /// Exposes explicit schema definition to the outside world.
    pub async fn transact_schema(
        &self,
        attributes: Vec<AttributeDefinition>,
    ) -> Result<Vec<Arc<Attribute>>> {
        let (added_attrs, sync_rx) = {
            let mut tx = self.transactor.lock().await;
            let mut added_attrs = Vec::with_capacity(attributes.len());

            for attr in attributes {
                let added = tx.transact_schema_with_cardinality(
                    &attr.ident,
                    attr.value_type,
                    attr.is_unique,
                    attr.cardinality,
                )?;
                added_attrs.push(added);
            }

            if !added_attrs.is_empty() {
                let mut writer = self.world_view.write();
                let world_view_mut = Arc::make_mut(&mut *writer);
                world_view_mut.schema = Arc::new(tx.schema.clone());
                world_view_mut.timeline = Arc::new(tx.timeline.clone());
            }

            (added_attrs, tx.take_sync_rx())
        };

        if let Some(rx) = sync_rx {
            let _ = rx.await;
        }

        Ok(added_attrs)
    }

    /// DRY helper that handles the lock, the transaction, and the lock-free WorldView pointer swap.
    async fn execute(&self, facts: Vec<Fact>, custom_now: Option<i64>) -> Result<TxReport> {
        let (report, sync_rx, sealed_batches) = {
            let mut tx = self.transactor.lock().await;
            let report = match custom_now {
                Some(t) => tx.transact_at(facts, t)?,
                None => tx.transact(facts)?,
            };

            let mut sealed_batches = None;

            if report.datoms_written > 0 {
                let batch_clone = report.batch.clone();
                let new_schema = Arc::new(tx.schema.clone());
                let new_timeline = Arc::new(tx.timeline.clone());

                {
                    let mut writer = self.world_view.write();

                    let world_view_mut = Arc::make_mut(&mut *writer);
                    world_view_mut.schema = new_schema;
                    world_view_mut.timeline = new_timeline;

                    let ram_vec_mut = Arc::make_mut(&mut world_view_mut.ram_batches);
                    ram_vec_mut.push((report.tx_id, batch_clone.clone()));

                    let next_overlay = Self::rebuild_ram_overlay(
                        ram_vec_mut,
                        &world_view_mut.schema,
                        &world_view_mut.persisted_now_vt,
                    )?;
                    world_view_mut.ram_overlay = Arc::new(next_overlay);
                    world_view_mut.dirty_entities =
                        Arc::new(Self::rebuild_dirty_entities(ram_vec_mut));
                }

                let mut pending = self.pending_flush.lock();
                pending.rows += batch_clone.num_rows();
                pending.bytes += batch_clone.get_array_memory_size();
                pending.batches.push((report.tx_id, batch_clone));

                if pending.rows >= tx.config.storage.memtable_max_rows
                    || pending.bytes >= tx.config.storage.memtable_max_bytes
                {
                    pending.rows = 0;
                    pending.bytes = 0;
                    sealed_batches = Some(std::mem::take(&mut pending.batches));
                }
            }

            (report, tx.take_sync_rx(), sealed_batches)
        };

        // 1. Await the physical disk sync outside the Transactor lock
        if let Some(rx) = sync_rx {
            let _ = rx.await;
        }

        // 2. Coalesce and dispatch sealed batches outside the lock
        if let Some(batches) = sealed_batches {
            let max_tx_id = batches.last().map_or(report.tx_id, |(id, _)| *id);
            let evict_tx_ids: Vec<u64> = batches.iter().map(|(id, _)| *id).collect();
            let coalesced = if batches.len() == 1 {
                batches.into_iter().next().unwrap().1
            } else {
                let schema = batches[0].1.schema();
                let raw_batches: Vec<RecordBatch> = batches.into_iter().map(|(_, b)| b).collect();
                arrow::compute::concat_batches(&schema, &raw_batches).map_err(MesoError::Arrow)?
            };

            let payload = FlushPayload {
                max_tx_id,
                evict_tx_ids,
                batch: coalesced,
            };

            if self
                .flush_tx
                .send(WorkerCommand::Flush {
                    payload: Some(payload),
                    ack: None,
                })
                .await
                .is_err()
            {
                eprintln!("Warning: Background flusher disconnected.");
            }
        }

        Ok(report)
    }

    // =====================================================================
    // STANDARD QUERY API PIPELINE
    // =====================================================================

    pub async fn query(&self, query_str: &str) -> Result<Vec<RecordBatch>> {
        self.query_with_options(query_str, QueryOptions::default())
            .await
    }

    pub async fn query_with_options(
        &self,
        query_str: &str,
        options: QueryOptions,
    ) -> Result<Vec<RecordBatch>> {
        let mut ast = parser::parse_query(query_str)?;
        for fs in &ast.find {
            if let crate::ast::FindSpec::Pull(target, _) = fs
                && let Some(id_str) = target.strip_prefix("__lit_e_")
                && let Ok(id) = id_str.parse::<i64>()
            {
                ast.where_clauses.push(crate::ast::WhereClause::Function {
                    fn_name: "ground".to_string(),
                    args: vec![crate::ast::Term::Integer(id)],
                    binding: Some(crate::ast::Binding::Scalar(target.clone())),
                });
            }
        }

        let ruleset = match &options.rules {
            Some(r) => Some(parser::parse_ruleset(r)?),
            None => None,
        };
        let view = self.world_view.read().clone();

        let planner = QueryPlanner::new(
            &view,
            options.format,
            options.as_of,
            options.as_of_tx,
            options.history,
            ruleset,
            &options.inputs,
        );

        planner.execute(&ast).await
    }

    pub async fn query_native(
        &self,
        query_str: &str,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.query(query_str).await?;
        formatter::to_native(&batches)
    }

    pub async fn query_native_with_options(
        &self,
        query_str: &str,
        options: QueryOptions,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.query_with_options(query_str, options).await?;
        formatter::to_native(&batches)
    }

    pub async fn query_json(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Json,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_json_string(&batches, &ast.find))
    }

    pub async fn query_json_with_options(
        &self,
        query_str: &str,
        mut options: QueryOptions,
    ) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        options.format = OutputFormat::Json; // Enforce JSON for this pipeline
        let batches = self.query_with_options(query_str, options).await?;
        Ok(formatter::to_json_string(&batches, &ast.find))
    }

    pub async fn query_edn(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Edn,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_edn_string(&batches, &ast.find))
    }

    pub async fn query_edn_with_options(
        &self,
        query_str: &str,
        mut options: QueryOptions,
    ) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        options.format = OutputFormat::Edn; // Enforce EDN for this pipeline
        let batches = self.query_with_options(query_str, options).await?;
        Ok(formatter::to_edn_string(&batches, &ast.find))
    }

    // =====================================================================
    // HISTORY API PIPELINE
    // =====================================================================

    pub async fn history(&self, query_str: &str) -> Result<Vec<RecordBatch>> {
        self.query_with_options(
            query_str,
            QueryOptions {
                history: true,
                ..Default::default()
            },
        )
        .await
    }

    pub async fn history_native(
        &self,
        query_str: &str,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.history(query_str).await?;
        formatter::to_native(&batches)
    }

    pub async fn history_json(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Json,
            history: true,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_json_string(&batches, &ast.find))
    }

    pub async fn history_edn(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Edn,
            history: true,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_edn_string(&batches, &ast.find))
    }

    fn seal_pending_flush(&self) -> Result<Option<FlushPayload>> {
        let batches = {
            let mut pending = self.pending_flush.lock();
            if pending.batches.is_empty() {
                return Ok(None);
            }
            pending.rows = 0;
            pending.bytes = 0;
            std::mem::take(&mut pending.batches)
        };

        let max_tx_id = batches.last().map_or(0, |(id, _)| *id);
        let evict_tx_ids: Vec<u64> = batches.iter().map(|(id, _)| *id).collect();
        let coalesced = if batches.len() == 1 {
            batches.into_iter().next().unwrap().1
        } else {
            let schema = batches[0].1.schema();
            let raw_batches: Vec<RecordBatch> = batches.into_iter().map(|(_, b)| b).collect();
            arrow::compute::concat_batches(&schema, &raw_batches).map_err(MesoError::Arrow)?
        };

        Ok(Some(FlushPayload {
            max_tx_id,
            evict_tx_ids,
            batch: coalesced,
        }))
    }

    /// Forces all pending RAM batches to flush to disk and updates all Tier-1 quartet indexes + BitmapStore.
    pub async fn flush(&self) -> Result<()> {
        let payload = self.seal_pending_flush()?;
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        self.flush_tx
            .send(WorkerCommand::Flush {
                payload,
                ack: Some(ack_tx),
            })
            .await
            .map_err(|_| MesoError::Serialization("Background worker disconnected".into()))?;

        ack_rx
            .await
            .map_err(|_| MesoError::Serialization("Background flush aborted".into()))?
    }

    /// Flushes any pending RAM batches and runs Option A bitemporal compaction on Parquet files.
    pub async fn compact(&self) -> Result<()> {
        self.flush().await?;
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        self.flush_tx
            .send(WorkerCommand::Compact { ack: ack_tx })
            .await
            .map_err(|_| MesoError::Serialization("Background worker disconnected".into()))?;

        ack_rx
            .await
            .map_err(|_| MesoError::Serialization("Background compaction aborted".into()))?
    }

    /// Flushes all pending data and cleanly terminates the background worker.
    pub async fn shutdown(&self) -> Result<()> {
        self.flush().await?;
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        if self
            .flush_tx
            .send(WorkerCommand::Shutdown { ack: ack_tx })
            .await
            .is_ok()
        {
            let _ = ack_rx.await;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct WorldView {
    pub ram_batches: Arc<Vec<(u64, RecordBatch)>>,
    pub compacted_files: Arc<Vec<PathBuf>>,
    pub volatile_files: Arc<Vec<PathBuf>>,
    pub data_dir: PathBuf,
    pub schema: Arc<SchemaMap>,
    pub timeline: Arc<SchemaTimeline>,
    pub eavt_index: Arc<EavtSnapshot>,
    pub aevt_index: Arc<AevtSnapshot>,
    pub avet_index: Arc<AvetSnapshot>,
    pub vaet_index: Arc<VaetSnapshot>,
    pub bitmap_index: Arc<BitmapSnapshot>,
    pub ram_overlay: Arc<RamOverlay>,
    pub dirty_entities: Arc<AHashMap<AttributeId, AHashSet<EntityId>>>,
    pub persisted_now_vt: Arc<NowVtTracker>,
}

impl WorldView {
    #[inline]
    fn is_card_many(&self, a: AttributeId) -> bool {
        self.schema
            .get_by_id(a)
            .is_some_and(|attr| attr.cardinality == Cardinality::Many)
    }

    pub fn now_get_one(&self, e: EntityId, a: AttributeId) -> Result<Option<Value>> {
        match self.ram_overlay.eavt.get(&(e, a, 0)) {
            Some(Some(v)) => Ok(Some(v.clone())),
            Some(None) => Ok(None),
            None => self.eavt_index.get_one(e, a),
        }
    }

    pub fn now_get_many(&self, e: EntityId, a: AttributeId) -> Result<Vec<Value>> {
        let mut set: AHashSet<Value> = self.eavt_index.get_many(e, a)?.into_iter().collect();
        for (&(_, _, v_hash), opt_v) in self.ram_overlay.eavt.range((e, a, 0)..=(e, a, u128::MAX)) {
            match opt_v {
                Some(v) => {
                    set.insert(v.clone());
                }
                None => {
                    set.retain(|existing| hash_value(existing) != v_hash);
                }
            }
        }
        Ok(set.into_iter().collect())
    }

    pub fn now_scan_entity(&self, e: EntityId) -> Result<Vec<(AttributeId, Value)>> {
        let mut merged: BTreeMap<(AttributeId, u128), Value> = BTreeMap::new();
        for (a, v) in self.eavt_index.scan_entity(e)? {
            let h = if self.is_card_many(a) {
                hash_value(&v)
            } else {
                0
            };
            merged.insert((a, h), v);
        }

        for (&(_, a, h), opt_v) in self
            .ram_overlay
            .eavt
            .range((e, 0, 0)..=(e, u32::MAX, u128::MAX))
        {
            match opt_v {
                Some(v) => {
                    merged.insert((a, h), v.clone());
                }
                None => {
                    merged.remove(&(a, h));
                }
            }
        }

        Ok(merged.into_iter().map(|((a, _), v)| (a, v)).collect())
    }

    pub fn now_range_scan_entities(
        &self,
        start_e: EntityId,
        end_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<(EntityId, Value)>> {
        if start_e > end_e {
            return Ok(Vec::new());
        }
        let is_many = self.is_card_many(a);
        let mut merged: BTreeMap<(EntityId, u128), Value> = BTreeMap::new();

        for (e, v) in self.eavt_index.range_scan_entities(start_e, end_e, a)? {
            let h = if is_many { hash_value(&v) } else { 0 };
            merged.insert((e, h), v);
        }

        for (&(_, e, h), opt_v) in self
            .ram_overlay
            .aevt
            .range((a, start_e, 0)..=(a, end_e, u128::MAX))
        {
            match opt_v {
                Some(v) => {
                    merged.insert((e, h), v.clone());
                }
                None => {
                    merged.remove(&(e, h));
                }
            }
        }

        Ok(merged.into_iter().map(|((e, _), v)| (e, v)).collect())
    }

    pub fn now_get_avet_exact(&self, a: AttributeId, v: &Value) -> Result<Vec<EntityId>> {
        let mut entities: BTreeSet<EntityId> =
            self.avet_index.get_exact(a, v)?.into_iter().collect();

        let v_sort = encode_value_sort_key(v);
        let v_tie = hash_value(v) as u64;

        for (&(_, _, _, e), opt_v) in self
            .ram_overlay
            .avet
            .range((a, v_sort, v_tie, 0)..=(a, v_sort, v_tie, u64::MAX))
        {
            match opt_v {
                Some(ov_val) if ov_val == v => {
                    entities.insert(e);
                }
                Some(_) | None => {
                    entities.remove(&e);
                }
            }
        }

        // Guard against Cardinality::One disk values shadowed in RAM by an overwrite/retraction
        if !self.is_card_many(a) {
            entities.retain(|&e| match self.ram_overlay.eavt.get(&(e, a, 0)) {
                Some(Some(ram_v)) => ram_v == v,
                Some(None) => false,
                None => true,
            });
        }

        Ok(entities.into_iter().collect())
    }

    pub fn now_range_scan_avet(
        &self,
        a: AttributeId,
        v_min: u64,
        v_max: u64,
    ) -> Result<Vec<(EntityId, Value)>> {
        if v_min > v_max {
            return Ok(Vec::new());
        }

        let mut merged: BTreeMap<(u64, u64, EntityId), Value> = BTreeMap::new();
        for (e, v) in self.avet_index.range_scan_values(a, v_min, v_max)? {
            let v_sort = encode_value_sort_key(&v);
            let v_tie = hash_value(&v) as u64;
            merged.insert((v_sort, v_tie, e), v);
        }

        for (&(_, v_sort, v_tie, e), opt_v) in self
            .ram_overlay
            .avet
            .range((a, v_min, 0, 0)..=(a, v_max, u64::MAX, u64::MAX))
        {
            match opt_v {
                Some(v) => {
                    merged.insert((v_sort, v_tie, e), v.clone());
                }
                None => {
                    merged.remove(&(v_sort, v_tie, e));
                }
            }
        }

        if !self.is_card_many(a) {
            merged.retain(
                |&(_, _, e), val| match self.ram_overlay.eavt.get(&(e, a, 0)) {
                    Some(Some(ram_v)) => ram_v == val,
                    Some(None) => false,
                    None => true,
                },
            );
        }

        Ok(merged.into_iter().map(|((_, _, e), v)| (e, v)).collect())
    }

    pub fn now_get_reverse_refs(
        &self,
        target_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<EntityId>> {
        let mut sources: BTreeSet<EntityId> = self
            .vaet_index
            .get_reverse_refs(target_e, a)?
            .into_iter()
            .collect();

        for (&(_, _, source_e), &is_live) in self
            .ram_overlay
            .vaet
            .range((target_e, a, 0)..=(target_e, a, u64::MAX))
        {
            if is_live {
                sources.insert(source_e);
            } else {
                sources.remove(&source_e);
            }
        }

        Ok(sources.into_iter().collect())
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub enum OutputFormat {
    #[default]
    Arrow,
    Edn,
    Tabular,
    Json,
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryInput {
    Scalar(Value),
    Collection(Vec<Value>),
    Tuple(Vec<Value>),
    Relation(Vec<Vec<Value>>),
}

#[derive(Debug, Default, Clone)]
pub struct QueryOptions {
    pub as_of: Option<i64>,         // Valid-time coordinate
    pub as_of_tx: Option<u64>,      // Transaction-ID coordinate (2D bitemporal)
    pub as_of_tx_time: Option<i64>, // Transaction-timestamp coordinate (2D bitemporal)
    pub format: OutputFormat,
    pub rules: Option<String>,
    pub history: bool,
    pub inputs: Vec<QueryInput>,
}

#[derive(Debug, Clone)]
pub struct AttributeDefinition {
    pub ident: String,
    pub value_type: ValueType,
    pub is_unique: bool,
    pub cardinality: Cardinality,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::encode_i64;
    use tempfile::tempdir;

    fn test_schema() -> SchemaMap {
        let mut schema = SchemaMap::new();
        schema.add_attribute(":user/name", ValueType::String, false);
        schema.add_attribute(":user/email", ValueType::String, true);
        schema.add_attribute(":user/age", ValueType::Int64, false);
        schema.add_attribute(":user/org", ValueType::Ref, false);
        schema.add_attribute_with_cardinality(
            ":user/tag",
            ValueType::String,
            false,
            Cardinality::Many,
        );
        schema
    }

    #[tokio::test]
    async fn test_ram_overlay_shadows_disk_eavt_and_avet() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");
        let schema = test_schema();
        let a_name = schema.get_id(":user/name").unwrap();
        let a_age = schema.get_id(":user/age").unwrap();
        let a_tag = schema.get_id(":user/tag").unwrap();

        let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

        // 1. Seed initial state and flush to disk B+Trees
        db.transact(vec![
            Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 1,
                ident: ":user/age".into(),
                v: Value::Int64(30),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("rust".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 2,
                ident: ":user/name".into(),
                v: Value::String("Bob".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 2,
                ident: ":user/age".into(),
                v: Value::Int64(40),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
        ])
        .await
        .unwrap();
        db.flush().await.unwrap();

        // 2. Unflushed RAM mutations: assert Entity 3, overwrite Entity 1, retract Entity 2 & tag
        db.transact(vec![
            Fact {
                e: 3,
                ident: ":user/name".into(),
                v: Value::String("Carol".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 3,
                ident: ":user/age".into(),
                v: Value::Int64(35),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alicia".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("rust".into()),
                op: false,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 1,
                ident: ":user/tag".into(),
                v: Value::String("arrow".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 2,
                ident: ":user/name".into(),
                v: Value::String("Bob".into()),
                op: false,
                cas_old_v: None,
                valid_time: None,
            },
        ])
        .await
        .unwrap();

        let view = db.world_view();

        // EAVT merged reads: RAM assertion, overwrite, and retraction shadow disk
        assert_eq!(
            view.now_get_one(1, a_name).unwrap(),
            Some(Value::String("Alicia".into()))
        );
        assert_eq!(view.now_get_one(2, a_name).unwrap(), None);
        assert_eq!(
            view.now_get_one(3, a_name).unwrap(),
            Some(Value::String("Carol".into()))
        );
        assert_eq!(
            view.now_get_many(1, a_tag).unwrap(),
            vec![Value::String("arrow".into())]
        );

        // AVET merged reads: old value gone, overwritten/new values visible
        assert!(
            view.now_get_avet_exact(a_name, &Value::String("Alice".into()))
                .unwrap()
                .is_empty()
        );
        assert!(
            view.now_get_avet_exact(a_name, &Value::String("Bob".into()))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            view.now_get_avet_exact(a_name, &Value::String("Alicia".into()))
                .unwrap(),
            vec![1]
        );
        assert_eq!(
            view.now_get_avet_exact(a_name, &Value::String("Carol".into()))
                .unwrap(),
            vec![3]
        );

        // AVET range scan merges disk (30, 40) + RAM (35)
        let age_range = view
            .now_range_scan_avet(a_age, encode_i64(25), encode_i64(45))
            .unwrap();
        assert_eq!(
            age_range,
            vec![
                (1, Value::Int64(30)),
                (3, Value::Int64(35)),
                (2, Value::Int64(40)),
            ]
        );

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_future_dated_fact_does_not_pollute_now_indexes() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");
        let schema = test_schema();
        let a_name = schema.get_id(":user/name").unwrap();

        let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64;
        let future_vt = now + 10_000_000_000;

        db.transact_at(
            vec![Fact {
                e: 42,
                ident: ":user/name".into(),
                v: Value::String("FutureAlice".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(future_vt),
            }],
            now,
        )
        .await
        .unwrap();

        // Before flush: RamOverlay must gate out the future fact
        let view_before = db.world_view();
        assert_eq!(view_before.now_get_one(42, a_name).unwrap(), None);

        // After flush: EavtIndex on disk must also exclude the future fact
        db.flush().await.unwrap();
        let view_after = db.world_view();
        assert_eq!(view_after.eavt_index.get_one(42, a_name).unwrap(), None);
        assert_eq!(view_after.now_get_one(42, a_name).unwrap(), None);

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_vaet_reverse_refs_before_after_flush_and_retraction() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");
        let schema = test_schema();
        let a_org = schema.get_id(":user/org").unwrap();

        let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

        // Unflushed assertions in RAM
        db.transact(vec![
            Fact {
                e: 101,
                ident: ":user/org".into(),
                v: Value::Ref(900),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 102,
                ident: ":user/org".into(),
                v: Value::Ref(900),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
        ])
        .await
        .unwrap();

        assert_eq!(
            db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
            vec![101, 102]
        );

        // Flush to disk VAET B+Tree
        db.flush().await.unwrap();
        assert_eq!(
            db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
            vec![101, 102]
        );
        assert_eq!(
            db.world_view()
                .vaet_index
                .get_reverse_refs(900, a_org)
                .unwrap(),
            vec![101, 102]
        );

        // Retract 101 -> verify immediately in RAM overlay, then after flush on disk
        db.transact(vec![Fact {
            e: 101,
            ident: ":user/org".into(),
            v: Value::Ref(900),
            op: false,
            cas_old_v: None,
            valid_time: None,
        }])
        .await
        .unwrap();

        assert_eq!(
            db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
            vec![102]
        );

        db.flush().await.unwrap();
        assert_eq!(
            db.world_view().now_get_reverse_refs(900, a_org).unwrap(),
            vec![102]
        );
        assert_eq!(
            db.world_view()
                .vaet_index
                .get_reverse_refs(900, a_org)
                .unwrap(),
            vec![102]
        );

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_post_checkpoint_restart_amnesia_regression() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");

        // 1. Open DB with unique :user/email, transact Entity 1, flush (checkpoints/prunes WAL), shutdown, and drop
        {
            let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
            db.transact(vec![
                Fact {
                    e: 1,
                    ident: ":user/email".into(),
                    v: Value::String("alice@x.com".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
                Fact {
                    e: 1,
                    ident: ":user/name".into(),
                    v: Value::String("Alice".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                },
            ])
            .await
            .unwrap();

            db.flush().await.unwrap();
            db.shutdown().await.unwrap();
        }

        // 2. Reopen DB from disk after WAL has been checkpointed/pruned
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();

        // (a) Entity 2 attempting "alice@x.com" MUST FAIL with UniqueConstraintViolation
        let dup_err = db
            .transact(vec![Fact {
                e: 2,
                ident: ":user/email".into(),
                v: Value::String("alice@x.com".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }])
            .await;
        assert!(
            matches!(
                dup_err,
                Err(MesoError::UniqueConstraintViolation { owner: 1, .. })
            ),
            "Expected UniqueConstraintViolation owned by Entity 1, got {:?}",
            dup_err
        );

        // (b) CAS update on Entity 1 with wrong old value FAILS, and with right old value SUCCEEDS
        let bad_cas = db
            .transact(vec![Fact {
                e: 1,
                ident: ":user/email".into(),
                v: Value::String("alice2@x.com".into()),
                op: true,
                cas_old_v: Some(Value::String("wrong@x.com".into())),
                valid_time: None,
            }])
            .await;
        assert!(bad_cas.is_err(), "CAS with wrong old value must fail");

        let good_cas = db
            .transact(vec![Fact {
                e: 1,
                ident: ":user/email".into(),
                v: Value::String("alice2@x.com".into()),
                op: true,
                cas_old_v: Some(Value::String("alice@x.com".into())),
                valid_time: None,
            }])
            .await;
        assert!(good_cas.is_ok(), "CAS with right old value must succeed");

        // (c) Overwriting Entity 1's :user/name emits BOTH retraction of old value and assertion of new value
        let overwrite_report = db
            .transact(vec![Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice-Updated".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }])
            .await
            .unwrap();
        assert_eq!(overwrite_report.datoms_written, 2);
        assert_eq!(overwrite_report.batch.num_rows(), 2);

        let op_col = overwrite_report
            .batch
            .column(COL_OP)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap();
        let val_col = overwrite_report
            .batch
            .column(COL_V_STR)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert!(!op_col.value(0));
        assert_eq!(val_col.value(0), "Alice");
        assert!(op_col.value(1));
        assert_eq!(val_col.value(1), "Alice-Updated");

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_compaction_no_zombie_resurrection_across_generations() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();

        // Generation 1: Assert Alice -> flush -> Assert Bob -> compact
        db.transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            1_000,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();

        db.transact_at(
            vec![Fact {
                e: 2,
                ident: ":user/name".into(),
                v: Value::String("Bob".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            2_000,
        )
        .await
        .unwrap();
        db.compact().await.unwrap();
        assert_eq!(db.world_view().compacted_files.len(), 1);
        assert!(db.world_view().volatile_files.is_empty());

        // Generation 2: Retract Alice -> flush -> Assert Carol -> compact
        db.transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/name".into(),
                v: Value::String("Alice".into()),
                op: false,
                cas_old_v: None,
                valid_time: None,
            }],
            3_000,
        )
        .await
        .unwrap();
        db.flush().await.unwrap();

        db.transact_at(
            vec![Fact {
                e: 3,
                ident: ":user/name".into(),
                v: Value::String("Carol".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            4_000,
        )
        .await
        .unwrap();
        db.compact().await.unwrap();
        assert_eq!(db.world_view().compacted_files.len(), 1);
        assert!(db.world_view().volatile_files.is_empty());

        // Alice must NOT resurrect in Now indexes OR in the compacted Parquet file
        let alice_now = db
            .query_native("[:find ?n :where [1 :user/name ?n]]")
            .await
            .unwrap();
        assert!(
            alice_now.is_empty(),
            "Alice resurrected in Now query: {:?}",
            alice_now
        );

        let alice_parquet = db
            .query_native_with_options(
                "[:find ?n :where [1 :user/name ?n]]",
                QueryOptions {
                    as_of: Some(4_500),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(
            alice_parquet.is_empty(),
            "Alice resurrected from Generation 1 compacted Parquet: {:?}",
            alice_parquet
        );

        // Generation 3: Overwrite Bob -> Bob-v2 -> compact
        db.transact_at(
            vec![Fact {
                e: 2,
                ident: ":user/name".into(),
                v: Value::String("Bob-v2".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            5_000,
        )
        .await
        .unwrap();
        db.compact().await.unwrap();
        assert_eq!(db.world_view().compacted_files.len(), 1);
        assert!(db.world_view().volatile_files.is_empty());

        let bob_now = db
            .query_native("[:find ?n :where [2 :user/name ?n]]")
            .await
            .unwrap();
        assert_eq!(bob_now.len(), 1);
        assert_eq!(bob_now[0].get("n"), Some(&Value::String("Bob-v2".into())));

        let bob_parquet = db
            .query_native_with_options(
                "[:find ?n :where [2 :user/name ?n]]",
                QueryOptions {
                    as_of: Some(5_500),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(bob_parquet.len(), 1);
        assert_eq!(
            bob_parquet[0].get("n"),
            Some(&Value::String("Bob-v2".into()))
        );

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_2d_bitemporal_valid_and_tx_coordinates() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");

        let mut schema = SchemaMap::new();
        schema.add_attribute(":employee/salary", ValueType::Int64, false);

        let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

        // Tx 1 (tx_time = 1000): Assert (1, :employee/salary, 90_000) at valid_time = 100
        let r1 = db
            .transact_at(
                vec![Fact {
                    e: 1,
                    ident: ":employee/salary".into(),
                    v: Value::Int64(90_000),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(100),
                }],
                1_000,
            )
            .await
            .unwrap();
        assert_eq!(r1.tx_id, 1);

        // Tx 2 (tx_time = 2000): Retroactively assert (1, :employee/salary, 125_000) at valid_time = 500
        let r2 = db
            .transact_at(
                vec![Fact {
                    e: 1,
                    ident: ":employee/salary".into(),
                    v: Value::Int64(125_000),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(500),
                }],
                2_000,
            )
            .await
            .unwrap();
        assert_eq!(r2.tx_id, 2);

        // What did the system believe at Tx 1 for valid_time = 600? -> 90_000
        let at_tx1 = db
            .query_native_with_options(
                "[:find ?s :where [1 :employee/salary ?s]]",
                QueryOptions {
                    as_of: Some(600),
                    as_of_tx: Some(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(at_tx1.len(), 1);
        assert_eq!(at_tx1[0].get("s"), Some(&Value::Int64(90_000)));

        // What did the system believe at Tx 2 for valid_time = 600? -> 125_000
        let at_tx2 = db
            .query_native_with_options(
                "[:find ?s :where [1 :employee/salary ?s]]",
                QueryOptions {
                    as_of: Some(600),
                    as_of_tx: Some(2),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(at_tx2.len(), 1);
        assert_eq!(at_tx2[0].get("s"), Some(&Value::Int64(125_000)));

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_cyclic_recursive_rules_end_to_end() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");

        let mut schema = SchemaMap::new();
        schema.add_attribute_with_cardinality(
            ":node/edge",
            ValueType::Ref,
            false,
            Cardinality::Many,
        );

        let db = MesoDb::open(&wal_path, schema, Config::default()).unwrap();

        db.transact(vec![
            Fact {
                e: 1,
                ident: ":node/edge".into(),
                v: Value::Ref(2),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 2,
                ident: ":node/edge".into(),
                v: Value::Ref(3),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
            Fact {
                e: 3,
                ident: ":node/edge".into(),
                v: Value::Ref(1),
                op: true,
                cas_old_v: None,
                valid_time: None,
            },
        ])
        .await
        .unwrap();

        let rules = r#"
        [[(path ?x ?y)
          [?x :node/edge ?y]]
         [(path ?x ?y)
          [?x :node/edge ?z]
          (path ?z ?y)]]
        "#;

        let rows = db
            .query_native_with_options(
                "[:find ?x ?y :where (path ?x ?y)]",
                QueryOptions {
                    rules: Some(rules.to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        // Transitive closure of 3-cycle 1 -> 2 -> 3 -> 1 has exactly 3 * 3 = 9 distinct pairs
        assert_eq!(rows.len(), 9);
        let mut pairs = BTreeSet::new();
        for row in rows {
            let (Some(Value::Ref(x)), Some(Value::Ref(y))) = (row.get("x"), row.get("y")) else {
                panic!("Expected Ref pairs, got {:?}", row);
            };
            assert!(pairs.insert((*x, *y)));
        }
        for x in 1..=3 {
            for y in 1..=3 {
                assert!(pairs.contains(&(x, y)));
            }
        }

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_retroactive_write_after_compact_does_not_shadow_now() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");
        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        let a_name = db.world_view().schema.get_id(":user/name").unwrap();

        // 1. Assert "b" at tx_time = 1100 (valid_from = 1100)
        db.transact_at(
            vec![Fact {
                e: 6,
                ident: ":user/name".into(),
                v: Value::String("b".into()),
                op: true,
                cas_old_v: None,
                valid_time: None,
            }],
            1_100,
        )
        .await
        .unwrap();

        // 2. Compact (flushes to Tier-1 B+Trees and evicts RAM batch)
        db.compact().await.unwrap();

        // 3. Retroactive assert "a" at valid_from = 100 (tx_time = 1900)
        db.transact_at(
            vec![Fact {
                e: 6,
                ident: ":user/name".into(),
                v: Value::String("a".into()),
                op: true,
                cas_old_v: None,
                valid_time: Some(100),
            }],
            1_900,
        )
        .await
        .unwrap();

        // Now fast-path and Datalog query must still see "b"
        assert_eq!(
            db.world_view().now_get_one(6, a_name).unwrap(),
            Some(Value::String("b".into()))
        );
        let now_rows = db
            .query_native("[:find ?v :where [6 :user/name ?v]]")
            .await
            .unwrap();
        assert_eq!(now_rows.len(), 1);
        assert_eq!(now_rows[0].get("v"), Some(&Value::String("b".into())));

        // Point-in-time at 100 sees "a"; at 1100 sees "b"
        let at_100 = db
            .query_native_with_options(
                "[:find ?v :where [6 :user/name ?v]]",
                QueryOptions {
                    as_of: Some(100),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(at_100.len(), 1);
        assert_eq!(at_100[0].get("v"), Some(&Value::String("a".into())));

        let at_1100 = db
            .query_native_with_options(
                "[:find ?v :where [6 :user/name ?v]]",
                QueryOptions {
                    as_of: Some(1_100),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(at_1100.len(), 1);
        assert_eq!(at_1100[0].get("v"), Some(&Value::String("b".into())));

        // Flushing the retroactive write must also preserve "b" on disk
        db.flush().await.unwrap();
        assert_eq!(
            db.world_view().now_get_one(6, a_name).unwrap(),
            Some(Value::String("b".into()))
        );

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_now_vt_persists_across_reopen_one_and_many() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");

        {
            let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
            db.transact_at(
                vec![
                    Fact {
                        e: 1,
                        ident: ":user/name".into(),
                        v: Value::String("current".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                    Fact {
                        e: 1,
                        ident: ":user/tag".into(),
                        v: Value::String("keep".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                    Fact {
                        e: 1,
                        ident: ":user/tag".into(),
                        v: Value::String("removed".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                ],
                1_100,
            )
            .await
            .unwrap();
            db.transact_at(
                vec![Fact {
                    e: 1,
                    ident: ":user/tag".into(),
                    v: Value::String("removed".into()),
                    op: false,
                    cas_old_v: None,
                    valid_time: None,
                }],
                1_200,
            )
            .await
            .unwrap();
            db.flush().await.unwrap();
            db.shutdown().await.unwrap();
        }

        assert!(dir.path().join("now_vt.idx").exists());

        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
        let a_name = db.world_view().schema.get_id(":user/name").unwrap();
        let a_tag = db.world_view().schema.get_id(":user/tag").unwrap();

        // Retroactive writes at valid_from = 100 after reopen must not shadow Now
        db.transact_at(
            vec![
                Fact {
                    e: 1,
                    ident: ":user/name".into(),
                    v: Value::String("stale".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(100),
                },
                Fact {
                    e: 1,
                    ident: ":user/tag".into(),
                    v: Value::String("keep".into()),
                    op: false,
                    cas_old_v: None,
                    valid_time: Some(100),
                },
                Fact {
                    e: 1,
                    ident: ":user/tag".into(),
                    v: Value::String("removed".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(100),
                },
            ],
            1_900,
        )
        .await
        .unwrap();

        assert_eq!(
            db.world_view().now_get_one(1, a_name).unwrap(),
            Some(Value::String("current".into()))
        );
        assert_eq!(
            db.world_view().now_get_many(1, a_tag).unwrap(),
            vec![Value::String("keep".into())]
        );

        // Flush after reopen must also keep Tier-1 B+Trees intact
        db.flush().await.unwrap();
        assert_eq!(
            db.world_view().now_get_one(1, a_name).unwrap(),
            Some(Value::String("current".into()))
        );
        assert_eq!(
            db.world_view().now_get_many(1, a_tag).unwrap(),
            vec![Value::String("keep".into())]
        );

        db.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_now_vt_rehydrates_when_index_file_missing_or_corrupt() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");

        {
            let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
            db.transact_at(
                vec![
                    Fact {
                        e: 2,
                        ident: ":user/name".into(),
                        v: Value::String("v1".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                    Fact {
                        e: 2,
                        ident: ":user/tag".into(),
                        v: Value::String("t1".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                ],
                1_000,
            )
            .await
            .unwrap();
            db.flush().await.unwrap();

            db.transact_at(
                vec![
                    Fact {
                        e: 2,
                        ident: ":user/name".into(),
                        v: Value::String("v2".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                    Fact {
                        e: 2,
                        ident: ":user/tag".into(),
                        v: Value::String("t1".into()),
                        op: false,
                        cas_old_v: None,
                        valid_time: None,
                    },
                ],
                1_200,
            )
            .await
            .unwrap();
            db.compact().await.unwrap();

            db.transact_at(
                vec![Fact {
                    e: 2,
                    ident: ":user/age".into(),
                    v: Value::Int64(99),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                }],
                1_400,
            )
            .await
            .unwrap();
            db.flush().await.unwrap();
            db.shutdown().await.unwrap();
        }

        // Case 1: missing now_vt.idx -> hydrate from compacted + volatile Parquet files
        std::fs::remove_file(dir.path().join("now_vt.idx")).unwrap();
        {
            let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
            let view = db.world_view();
            let a_name = view.schema.get_id(":user/name").unwrap();
            let a_tag = view.schema.get_id(":user/tag").unwrap();
            let a_age = view.schema.get_id(":user/age").unwrap();

            assert_eq!(view.persisted_now_vt.one.get(&(2, a_name)), Some(&1_200));
            assert_eq!(view.persisted_now_vt.one.get(&(2, a_age)), Some(&1_400));
            assert_eq!(
                view.persisted_now_vt.many.get(&(
                    2,
                    a_tag,
                    hash_value(&Value::String("t1".into()))
                )),
                Some(&1_200)
            );
            db.shutdown().await.unwrap();
        }

        // Case 2: corrupted now_vt.idx -> falls back to Parquet hydration cleanly
        std::fs::write(dir.path().join("now_vt.idx"), b"CORRUPT_HEADER").unwrap();
        {
            let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
            let a_name = db.world_view().schema.get_id(":user/name").unwrap();
            let a_tag = db.world_view().schema.get_id(":user/tag").unwrap();

            db.transact_at(
                vec![
                    Fact {
                        e: 2,
                        ident: ":user/name".into(),
                        v: Value::String("old".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: Some(100),
                    },
                    Fact {
                        e: 2,
                        ident: ":user/tag".into(),
                        v: Value::String("t1".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: Some(100),
                    },
                ],
                2_000,
            )
            .await
            .unwrap();

            assert_eq!(
                db.world_view().now_get_one(2, a_name).unwrap(),
                Some(Value::String("v2".into()))
            );
            assert!(db.world_view().now_get_many(2, a_tag).unwrap().is_empty());

            db.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_transactor_cas_and_unique_respect_persisted_now_vt_after_reopen() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");

        {
            let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();
            db.transact_at(
                vec![
                    Fact {
                        e: 1,
                        ident: ":user/age".into(),
                        v: Value::Int64(10),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                    Fact {
                        e: 1,
                        ident: ":user/email".into(),
                        v: Value::String("alice@example.com".into()),
                        op: true,
                        cas_old_v: None,
                        valid_time: None,
                    },
                ],
                1_100,
            )
            .await
            .unwrap();
            db.flush().await.unwrap();
            db.shutdown().await.unwrap();
        }

        let db = MesoDb::open(&wal_path, test_schema(), Config::default()).unwrap();

        // Retroactive writes at valid_from = 100 touch in-memory indices with mem_vt < disk_vt
        db.transact_at(
            vec![
                Fact {
                    e: 1,
                    ident: ":user/age".into(),
                    v: Value::Int64(5),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(100),
                },
                Fact {
                    e: 1,
                    ident: ":user/email".into(),
                    v: Value::String("old@example.com".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: Some(100),
                },
            ],
            1_900,
        )
        .await
        .unwrap();

        // CAS expecting the stale retroactive value (5) at Now (2000) MUST fail
        let bad_cas = db
            .transact_at(
                vec![Fact {
                    e: 1,
                    ident: ":user/age".into(),
                    v: Value::Int64(20),
                    op: true,
                    cas_old_v: Some(Value::Int64(5)),
                    valid_time: None,
                }],
                2_000,
            )
            .await;
        assert!(bad_cas.is_err());

        // CAS expecting the persisted Now value (10) at Now (2100) MUST succeed
        db.transact_at(
            vec![Fact {
                e: 1,
                ident: ":user/age".into(),
                v: Value::Int64(20),
                op: true,
                cas_old_v: Some(Value::Int64(10)),
                valid_time: None,
            }],
            2_100,
        )
        .await
        .unwrap();

        let a_age = db.world_view().schema.get_id(":user/age").unwrap();
        assert_eq!(
            db.world_view().now_get_one(1, a_age).unwrap(),
            Some(Value::Int64(20))
        );

        // Entity 2 claiming Entity 1's persisted unique email at Now (2200) MUST fail
        let dup_email = db
            .transact_at(
                vec![Fact {
                    e: 2,
                    ident: ":user/email".into(),
                    v: Value::String("alice@example.com".into()),
                    op: true,
                    cas_old_v: None,
                    valid_time: None,
                }],
                2_200,
            )
            .await;
        assert!(matches!(
            dup_email,
            Err(MesoError::UniqueConstraintViolation { owner: 1, .. })
        ));

        db.shutdown().await.unwrap();
    }

    #[test]
    fn test_decode_now_vt_bytes_roundtrip_and_corruption() {
        let dir = tempdir().unwrap();
        let mut tracker = NowVtTracker::default();
        tracker.one.insert((1, 10), 1_100);
        tracker.one.insert((6, 2), -50);
        tracker
            .many
            .insert((1, 4, 0xdead_beef_cafe_babe_u128), 2_500);

        MesoDb::persist_now_vt(dir.path(), &tracker).unwrap();
        let bytes = std::fs::read(dir.path().join("now_vt.idx")).unwrap();

        let decoded = MesoDb::decode_now_vt_bytes(&bytes).expect("valid payload must decode");
        assert_eq!(decoded.one, tracker.one);
        assert_eq!(decoded.many, tracker.many);

        // Reject bad magic
        let mut bad_magic = bytes.clone();
        bad_magic[0] = b'X';
        assert!(MesoDb::decode_now_vt_bytes(&bad_magic).is_none());

        // Reject truncated payload
        assert!(MesoDb::decode_now_vt_bytes(&bytes[..bytes.len() - 1]).is_none());

        // Reject trailing garbage
        let mut trailing = bytes;
        trailing.push(0);
        assert!(MesoDb::decode_now_vt_bytes(&trailing).is_none());
    }
}
