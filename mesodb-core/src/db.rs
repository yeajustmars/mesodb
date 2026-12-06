// mesodb-core/src/db.rs

use ahash::{AHashMap, AHashSet};
use arrow::{array::Array, record_batch::RecordBatch};
use datafusion::prelude::*;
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
    overlay::RamOverlay,
    page::encode_value_sort_key,
    parser,
    planner::QueryPlanner,
    schema::{Attribute, Cardinality, SchemaMap, SchemaTimeline, ValueType},
    storage::BackgroundCompactor,
    transactor::{Fact, Transactor, TxReport},
    types::{
        AttributeId, EntityId, Result, Value, decode_decimal_bytes, encode_decimal_bytes,
        format_decimal,
    },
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
                }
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

    fn rebuild_ram_overlay(
        ram_batches: &[(u64, RecordBatch)],
        schema: &SchemaMap,
    ) -> Result<RamOverlay> {
        let mut overlay = RamOverlay::new();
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

        let (transactor, recovered_batch) = Transactor::new_with_persisted_tx(
            path,
            schema,
            config.clone(),
            max_persisted_tx_id,
            Some(eavt_snap.clone()),
            Some(avet_snap.clone()),
        )?;

        let recovered_schema = transactor.schema.clone();
        let recovered_timeline = transactor.timeline.clone();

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

        let initial_overlay = Self::rebuild_ram_overlay(&initial_ram, &recovered_schema)?;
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
            let compactor = BackgroundCompactor::new(data_dir);
            let mut last_flushed_tx_id = 0u64;
            let mut retired_files: Vec<(Arc<Vec<PathBuf>>, Vec<PathBuf>)> = Vec::new();

            let reap_retired = |retired: &mut Vec<(Arc<Vec<PathBuf>>, Vec<PathBuf>)>| {
                retired.retain(|(old_manifest, files)| {
                    if Arc::strong_count(old_manifest) == 1 {
                        for path in files {
                            let _ = std::fs::remove_file(path);
                        }
                        false
                    } else {
                        true
                    }
                });
            };

            let run_compaction = |compactor: BackgroundCompactor,
                                  world_view: Arc<RwLock<Arc<WorldView>>>,
                                  output_id: u64| async move {
                let (files_to_compact, many_attr_ids) = {
                    let view = world_view.read();
                    (
                        view.volatile_files.as_ref().clone(),
                        view.schema.many_attribute_ids(),
                    )
                };

                if files_to_compact.len() < 2 {
                    return Ok::<Option<(Arc<Vec<PathBuf>>, Vec<PathBuf>)>, MesoError>(None);
                }

                let compacted_path = compactor
                    .compact_retaining_sources(&files_to_compact, output_id, &many_attr_ids)
                    .await?;

                let old_manifest = {
                    let mut writer = world_view.write();
                    let world_view_mut = Arc::make_mut(&mut *writer);
                    let prev_volatile = world_view_mut.volatile_files.clone();

                    let mut next_volatile = prev_volatile.as_ref().clone();
                    next_volatile.retain(|p| !files_to_compact.contains(p));
                    world_view_mut.volatile_files = Arc::new(next_volatile);

                    let compacted_mut = Arc::make_mut(&mut world_view_mut.compacted_files);
                    compacted_mut.push(compacted_path);

                    prev_volatile
                };

                Ok(Some((old_manifest, files_to_compact)))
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
                        let step_res: Result<()> = (|| {
                            Self::update_indexes_from_batch(
                                &mut eavt_index,
                                &mut aevt_index,
                                &mut avet_index,
                                &mut vaet_index,
                                &mut bitmap_store,
                                &schema_snap,
                                &batch,
                            )?;

                            // 1. Persist all Tier-1 quartet indexes + BitmapStore before Parquet
                            eavt_index.flush()?;
                            aevt_index.flush()?;
                            avet_index.flush()?;
                            vaet_index.flush()?;
                            bitmap_store.flush()?;

                            // 2. Atomically write Parquet part file
                            let file_path = compactor.flush_to_parquet(batch, max_tx_id)?;

                            let new_eavt_snap = Arc::new(eavt_index.snapshot());
                            let new_aevt_snap = Arc::new(aevt_index.snapshot());
                            let new_avet_snap = Arc::new(avet_index.snapshot());
                            let new_vaet_snap = Arc::new(vaet_index.snapshot());
                            let new_bitmap_snap = Arc::new(bitmap_store.snapshot());

                            // 3. Atomically swap RAM batches, RamOverlay, Parquet manifest, and snapshots
                            {
                                let mut writer = world_view.write();
                                let world_view_mut = Arc::make_mut(&mut *writer);
                                let ram_vec_mut = Arc::make_mut(&mut world_view_mut.ram_batches);

                                ram_vec_mut.retain(|(id, _)| !evict_tx_ids.contains(id));

                                let next_overlay =
                                    Self::rebuild_ram_overlay(ram_vec_mut, &world_view_mut.schema)?;
                                let remaining_dirty = Self::rebuild_dirty_entities(ram_vec_mut);

                                let vol_mut = Arc::make_mut(&mut world_view_mut.volatile_files);
                                vol_mut.push(file_path);

                                world_view_mut.ram_overlay = Arc::new(next_overlay);
                                world_view_mut.dirty_entities = Arc::new(remaining_dirty);

                                world_view_mut.eavt_index = new_eavt_snap;
                                world_view_mut.aevt_index = new_aevt_snap;
                                world_view_mut.avet_index = new_avet_snap;
                                world_view_mut.vaet_index = new_vaet_snap;
                                world_view_mut.bitmap_index = new_bitmap_snap;
                            }

                            Ok(())
                        })();

                        if step_res.is_ok() {
                            last_flushed_tx_id = last_flushed_tx_id.max(max_tx_id);

                            // 4. Prune WAL entries already persisted to Parquet + indexes
                            let mut tx_guard = transactor.lock().await;
                            if let Err(e) = tx_guard.wal.checkpoint(max_tx_id) {
                                eprintln!(
                                    "Warning: WAL checkpoint failed at Tx {}: {:?}",
                                    max_tx_id, e
                                );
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
                            )
                            .await
                            {
                                Ok(Some(retired)) => {
                                    retired_files.push(retired);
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
                        )
                        .await
                        {
                            Ok(Some(retired)) => {
                                retired_files.push(retired);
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

                    let next_overlay =
                        Self::rebuild_ram_overlay(ram_vec_mut, &world_view_mut.schema)?;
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

    /// Evaluates if an AST qualifies for the Tier 1 zero-copy Fast-Path.
    /// Uses `WorldView::now_*` MVCC merger so hot paths stay active even
    /// while unflushed writes sit in RAM.
    fn try_fast_path(
        &self,
        ast: &crate::ast::Query,
        options: &QueryOptions,
        view: &WorldView,
    ) -> Result<Option<Vec<RecordBatch>>> {
        // Must be a "Now" query
        if options.history
            || options.as_of.is_some()
            || options.rules.is_some()
            || ast.in_vars.is_some()
            || !options.inputs.is_empty()
        {
            return Ok(None);
        }

        let is_card_many = |a_id: AttributeId| {
            view.schema
                .get_by_id(a_id)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many)
        };

        // --- PATTERN 1 & 2: Single or Multi-Attribute EAV Point Lookup ---
        // Match [:find ?v1 ... :where [101 :attr1 ?v1] [101 :attr2 ?v2]]
        let is_eav_candidate = !ast.find.is_empty()
            && ast
                .find
                .iter()
                .all(|f| matches!(f, crate::ast::FindSpec::Variable(_)))
            && !ast.where_clauses.is_empty()
            && ast.where_clauses.iter().all(|w| {
                matches!(
                    w,
                    crate::ast::WhereClause::DataPattern {
                        tx: None,
                        op: None,
                        ..
                    }
                )
            });

        if is_eav_candidate {
            let mut target_entity = None;
            let mut clause_bindings = Vec::new();

            for clause in &ast.where_clauses {
                if let crate::ast::WhereClause::DataPattern { e, a, v, .. } = clause {
                    let e_id = match e {
                        crate::ast::Term::Integer(id) => *id as u64,
                        _ => return Ok(None),
                    };

                    if let Some(existing_e) = target_entity {
                        if existing_e != e_id {
                            return Ok(None);
                        }
                    } else {
                        target_entity = Some(e_id);
                    }

                    let a_ident = match a {
                        crate::ast::Term::Keyword(kw) => kw,
                        _ => return Ok(None),
                    };

                    let v_var = match v {
                        crate::ast::Term::Variable(var) => var,
                        _ => return Ok(None),
                    };

                    clause_bindings.push((a_ident, v_var));
                }
            }

            let e_id = match target_entity {
                Some(id) => id,
                None => return Ok(None),
            };

            let mut fields = Vec::new();
            let mut arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::new();

            for find_spec in &ast.find {
                if let crate::ast::FindSpec::Variable(find_var) = find_spec {
                    let binding = clause_bindings.iter().find(|(_, v_var)| *v_var == find_var);
                    let a_ident = match binding {
                        Some((a_kw, _)) => a_kw,
                        None => return Ok(None),
                    };

                    let a_id = match view.schema.get_id(a_ident) {
                        Some(id) => id,
                        None => return Ok(Some(vec![])),
                    };

                    if is_card_many(a_id) {
                        return Ok(None);
                    }

                    let clean_var = find_var.replace("?", "");
                    if let Some(val) = view.now_get_one(e_id, a_id)? {
                        let (field, array) = Self::val_to_arrow_column(&clean_var, &val);
                        fields.push(field);
                        arrays.push(array);
                    } else {
                        return Ok(Some(vec![]));
                    }
                }
            }

            let schema = Arc::new(arrow::datatypes::Schema::new(fields));
            let batch = RecordBatch::try_new(schema, arrays).map_err(MesoError::Arrow)?;
            return Ok(Some(vec![batch]));
        }

        // --- PATTERN 3: Inverted AVET Exact Lookup ---
        // Match [:find ?e :where [?e :attr "literal_value"]]
        if ast.find.len() == 1
            && ast.where_clauses.len() == 1
            && let crate::ast::FindSpec::Variable(find_var) = &ast.find[0]
            && let crate::ast::WhereClause::DataPattern {
                e,
                a,
                v,
                tx: None,
                op: None,
            } = &ast.where_clauses[0]
            && let (crate::ast::Term::Variable(e_var), crate::ast::Term::Keyword(a_ident)) = (e, a)
            && e_var == find_var
        {
            let literal_val = match v {
                crate::ast::Term::String(s) => Some(Value::String(s.clone())),
                crate::ast::Term::Integer(i) => Some(Value::Int64(*i)),
                crate::ast::Term::Boolean(b) => Some(Value::Boolean(*b)),
                crate::ast::Term::Float(f) => Some(Value::Float64(*f)),
                crate::ast::Term::Keyword(k) => Some(Value::Keyword(k.clone())),
                _ => None,
            };

            if let Some(val) = literal_val
                && let Some(a_id) = view.schema.get_id(a_ident)
            {
                let entities = view.now_get_avet_exact(a_id, &val)?;
                if entities.is_empty() {
                    return Ok(Some(vec![]));
                }
                let clean_var = find_var.replace("?", "");
                let field = arrow::datatypes::Field::new(
                    &clean_var,
                    arrow::datatypes::DataType::UInt64,
                    true,
                );
                let array = Arc::new(arrow::array::UInt64Array::from(entities));
                let schema = Arc::new(arrow::datatypes::Schema::new(vec![field]));
                let batch = RecordBatch::try_new(schema, vec![array]).map_err(MesoError::Arrow)?;

                return Ok(Some(vec![batch]));
            }
        }

        // --- PATTERN 4: Constant Entity Pull ---
        // Match [:find (pull 101 [:user/name :user/age]) :where ...]
        if ast.find.len() == 1
            && ast.where_clauses.len() == 1
            && options.format != OutputFormat::Tabular
            && let crate::ast::FindSpec::Pull(var, pattern) = &ast.find[0]
            && pattern
                .0
                .iter()
                .all(|attr| matches!(attr, crate::ast::PullAttribute::Simple(_)))
            && let crate::ast::WhereClause::DataPattern {
                e,
                tx: None,
                op: None,
                ..
            } = &ast.where_clauses[0]
            && let crate::ast::Term::Integer(e_id) = e
        {
            let entity_id = *e_id as u64;
            for pull_attr in &pattern.0 {
                if let crate::ast::PullAttribute::Simple(a_ident) = pull_attr
                    && let Some(a_id) = view.schema.get_id(a_ident)
                    && is_card_many(a_id)
                {
                    return Ok(None);
                }
            }

            let clean_var = var.replace("?", "");
            let mut map_pairs = Vec::new();

            for pull_attr in &pattern.0 {
                if let crate::ast::PullAttribute::Simple(a_ident) = pull_attr
                    && let Some(a_id) = view.schema.get_id(a_ident)
                    && let Some(val) = view.now_get_one(entity_id, a_id)?
                {
                    let formatted_val = match options.format {
                        OutputFormat::Json => match val {
                            Value::String(s) => {
                                serde_json::to_string(&s).unwrap_or_else(|_| "\"\"".to_string())
                            }
                            Value::Keyword(k) => {
                                serde_json::to_string(&k).unwrap_or_else(|_| "\"\"".to_string())
                            }
                            Value::Int64(i) => i.to_string(),
                            Value::Float64(f) => {
                                if f.is_finite() {
                                    f.to_string()
                                } else {
                                    "null".to_string()
                                }
                            }
                            Value::Boolean(b) => b.to_string(),
                            Value::Ref(r) => r.to_string(),
                            Value::Timestamp(t) => t.to_string(),
                            Value::Decimal { mantissa, scale } => {
                                format!("\"{}\"", format_decimal(mantissa, scale))
                            }
                            Value::Bytes(b) => {
                                let hex: String = b.iter().map(|x| format!("{:02x}", x)).collect();
                                format!("\"{}\"", hex)
                            }
                            Value::Uuid(u) => format!(
                                "\"{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}\"",
                                u[0],
                                u[1],
                                u[2],
                                u[3],
                                u[4],
                                u[5],
                                u[6],
                                u[7],
                                u[8],
                                u[9],
                                u[10],
                                u[11],
                                u[12],
                                u[13],
                                u[14],
                                u[15]
                            ),
                        },
                        _ => match val {
                            Value::String(s) => {
                                serde_json::to_string(&s).unwrap_or_else(|_| "\"\"".to_string())
                            }
                            _ => val.to_string(),
                        },
                    };
                    let key_name = if options.format == OutputFormat::Edn {
                        a_ident.clone()
                    } else {
                        a_ident.trim_start_matches(':').to_string()
                    };
                    map_pairs.push((key_name, formatted_val));
                }
            }

            let pull_json = if options.format == OutputFormat::Edn {
                let entry_strs: Vec<String> = map_pairs
                    .iter()
                    .map(|(k, v)| format!("{} {}", k, v))
                    .collect();
                format!("{{{}}}", entry_strs.join(" "))
            } else {
                let entry_strs: Vec<String> = map_pairs
                    .iter()
                    .map(|(k, v)| format!("\"{}\":{}", k, v))
                    .collect();
                format!("{{{}}}", entry_strs.join(","))
            };

            let field =
                arrow::datatypes::Field::new(&clean_var, arrow::datatypes::DataType::Utf8, true);
            let array = Arc::new(arrow::array::StringArray::from(vec![pull_json]));
            let schema = Arc::new(arrow::datatypes::Schema::new(vec![field]));
            let batch = RecordBatch::try_new(schema, vec![array]).map_err(MesoError::Arrow)?;
            return Ok(Some(vec![batch]));
        }

        // --- PATTERN 5: AVET + EAVT Simple Relational Join ---
        // Match [:find ?v2 :where [?e :attr1 "literal"] [?e :attr2 ?v2]]
        if ast.find.len() == 1
            && ast.where_clauses.len() == 2
            && let crate::ast::FindSpec::Variable(find_var) = &ast.find[0]
        {
            let mut literal_clause = None;
            let mut proj_clause = None;

            for clause in &ast.where_clauses {
                if let crate::ast::WhereClause::DataPattern {
                    e,
                    a,
                    v,
                    tx: None,
                    op: None,
                } = clause
                    && let (crate::ast::Term::Variable(e_var), crate::ast::Term::Keyword(a_kw)) =
                        (e, a)
                {
                    match v {
                        crate::ast::Term::Variable(v_var) => {
                            proj_clause = Some((e_var, a_kw, v_var))
                        }
                        _ => literal_clause = Some((e_var, a_kw, v)),
                    }
                }
            }

            if let (Some((e_var1, a_kw1, v_lit)), Some((e_var2, a_kw2, v_var))) =
                (literal_clause, proj_clause)
                && e_var1 == e_var2
                && v_var == find_var
            {
                let literal_val = match v_lit {
                    crate::ast::Term::String(s) => Some(Value::String(s.clone())),
                    crate::ast::Term::Integer(i) => Some(Value::Int64(*i)),
                    crate::ast::Term::Boolean(b) => Some(Value::Boolean(*b)),
                    crate::ast::Term::Float(f) => Some(Value::Float64(*f)),
                    crate::ast::Term::Keyword(k) => Some(Value::Keyword(k.clone())),
                    _ => None,
                };

                if let Some(val) = literal_val
                    && let Some(a_id1) = view.schema.get_id(a_kw1)
                    && let Some(a_id2) = view.schema.get_id(a_kw2)
                    && !is_card_many(a_id2)
                {
                    let entities = view.now_get_avet_exact(a_id1, &val)?;
                    let mut results = Vec::new();
                    for e_id in entities {
                        if let Some(proj_val) = view.now_get_one(e_id, a_id2)? {
                            results.push(proj_val);
                        }
                    }

                    if results.is_empty() {
                        return Ok(Some(vec![]));
                    }

                    let clean_var = find_var.replace("?", "");
                    let (field, array) = Self::vals_to_arrow_column(&clean_var, &results);
                    let schema = Arc::new(arrow::datatypes::Schema::new(vec![field]));
                    let batch =
                        RecordBatch::try_new(schema, vec![array]).map_err(MesoError::Arrow)?;

                    return Ok(Some(vec![batch]));
                } else {
                    return Ok(None);
                }
            }
        }

        // --- PATTERN 6: Entity ID Range Scan ---
        // Match [:find ?v :where [?e :attr ?v] [(>= ?e 100)] [(<= ?e 200)]]
        if ast.find.len() == 1
            && !ast.where_clauses.is_empty()
            && let crate::ast::FindSpec::Variable(find_var) = &ast.find[0]
        {
            let mut dp_clause = None;
            let mut funcs = Vec::new();
            let mut is_valid = true;

            for clause in &ast.where_clauses {
                match clause {
                    crate::ast::WhereClause::DataPattern {
                        e,
                        a,
                        v,
                        tx: None,
                        op: None,
                    } => {
                        if dp_clause.is_none() {
                            dp_clause = Some((e, a, v));
                        } else {
                            is_valid = false;
                        }
                    }
                    crate::ast::WhereClause::Function {
                        fn_name,
                        args,
                        binding: None,
                    } => {
                        funcs.push((fn_name, args));
                    }
                    _ => is_valid = false,
                }
            }

            if is_valid
                && !funcs.is_empty()
                && let Some((
                    crate::ast::Term::Variable(e_var),
                    crate::ast::Term::Keyword(a_ident),
                    crate::ast::Term::Variable(v_var),
                )) = dp_clause
                && (find_var == v_var || find_var == e_var)
            {
                let mut e_min = 0u64;
                let mut e_max = u64::MAX;
                let mut bounds_applied = false;

                for (fn_name, args) in funcs {
                    if args.len() == 2
                        && let crate::ast::Term::Variable(arg_var) = &args[0]
                        && arg_var == e_var
                        && let crate::ast::Term::Integer(limit) = &args[1]
                    {
                        let lim = *limit as u64;
                        match fn_name.as_str() {
                            ">" => e_min = e_min.max(lim.saturating_add(1)),
                            ">=" => e_min = e_min.max(lim),
                            "<" => e_max = e_max.min(lim.saturating_sub(1)),
                            "<=" => e_max = e_max.min(lim),
                            _ => is_valid = false,
                        }
                        bounds_applied = true;
                    } else {
                        is_valid = false;
                    }
                }

                if is_valid
                    && bounds_applied
                    && let Some(a_id) = view.schema.get_id(a_ident)
                    && (find_var == e_var || !is_card_many(a_id))
                {
                    let kvs = view.now_range_scan_entities(e_min, e_max, a_id)?;
                    if kvs.is_empty() {
                        return Ok(Some(vec![]));
                    }

                    let clean_var = find_var.replace("?", "");

                    let (field, array) = if find_var == e_var {
                        let e_vec: Vec<u64> = kvs.into_iter().map(|(e, _)| e).collect();
                        (
                            arrow::datatypes::Field::new(
                                &clean_var,
                                arrow::datatypes::DataType::UInt64,
                                true,
                            ),
                            Arc::new(arrow::array::UInt64Array::from(e_vec))
                                as Arc<dyn arrow::array::Array>,
                        )
                    } else {
                        let v_vec: Vec<Value> = kvs.into_iter().map(|(_, v)| v).collect();
                        Self::vals_to_arrow_column(&clean_var, &v_vec)
                    };

                    let schema = Arc::new(arrow::datatypes::Schema::new(vec![field]));
                    let batch =
                        RecordBatch::try_new(schema, vec![array]).map_err(MesoError::Arrow)?;
                    return Ok(Some(vec![batch]));
                }
            }
        }

        // --- PATTERN 7: Covering Value Range Scan (AvetIndex + RamOverlay) ---
        // Match [:find ?e :where [?e :attr ?v] [(>= ?v 100)] [(<= ?v 200)]]
        if ast.find.len() == 1
            && !ast.where_clauses.is_empty()
            && let crate::ast::FindSpec::Variable(find_var) = &ast.find[0]
        {
            let mut dp_clause = None;
            let mut funcs = Vec::new();
            let mut is_valid = true;

            for clause in &ast.where_clauses {
                match clause {
                    crate::ast::WhereClause::DataPattern {
                        e,
                        a,
                        v,
                        tx: None,
                        op: None,
                    } => {
                        if dp_clause.is_none() {
                            dp_clause = Some((e, a, v));
                        } else {
                            is_valid = false;
                        }
                    }
                    crate::ast::WhereClause::Function {
                        fn_name,
                        args,
                        binding: None,
                    } => {
                        funcs.push((fn_name, args));
                    }
                    _ => is_valid = false,
                }
            }

            if is_valid
                && !funcs.is_empty()
                && let Some((
                    crate::ast::Term::Variable(e_var),
                    crate::ast::Term::Keyword(a_ident),
                    crate::ast::Term::Variable(v_var),
                )) = dp_clause
                && (find_var == v_var || find_var == e_var)
            {
                let mut v_min = 0u64;
                let mut v_max = u64::MAX;
                let mut bounds_applied = false;
                let mut has_numeric_bound = false;
                let mut str_bounds: Vec<(&str, &str)> = Vec::new();

                for (fn_name, args) in funcs {
                    if args.len() == 2
                        && let crate::ast::Term::Variable(arg_var) = &args[0]
                        && arg_var == v_var
                    {
                        match &args[1] {
                            crate::ast::Term::Integer(i) => {
                                let lim = crate::page::encode_i64(*i);
                                match fn_name.as_str() {
                                    ">" => v_min = v_min.max(lim.saturating_add(1)),
                                    ">=" => v_min = v_min.max(lim),
                                    "<" => v_max = v_max.min(lim.saturating_sub(1)),
                                    "<=" => v_max = v_max.min(lim),
                                    _ => is_valid = false,
                                }
                                has_numeric_bound = true;
                                bounds_applied = true;
                            }
                            crate::ast::Term::Float(f) => {
                                let lim = crate::page::encode_f64(*f);
                                match fn_name.as_str() {
                                    ">" => v_min = v_min.max(lim.saturating_add(1)),
                                    ">=" => v_min = v_min.max(lim),
                                    "<" => v_max = v_max.min(lim.saturating_sub(1)),
                                    "<=" => v_max = v_max.min(lim),
                                    _ => is_valid = false,
                                }
                                has_numeric_bound = true;
                                bounds_applied = true;
                            }
                            crate::ast::Term::String(s) => {
                                let lim = crate::page::encode_bytes_prefix(s.as_bytes());
                                match fn_name.as_str() {
                                    ">" | ">=" => v_min = v_min.max(lim),
                                    "<" | "<=" => v_max = v_max.min(lim),
                                    _ => is_valid = false,
                                }
                                str_bounds.push((fn_name.as_str(), s.as_str()));
                                bounds_applied = true;
                            }
                            _ => is_valid = false,
                        }
                    } else {
                        is_valid = false;
                    }
                }

                if has_numeric_bound && !str_bounds.is_empty() {
                    is_valid = false;
                }

                if is_valid
                    && bounds_applied
                    && let Some(a_id) = view.schema.get_id(a_ident)
                    && (find_var == e_var || !is_card_many(a_id))
                {
                    let candidates = view.now_range_scan_avet(a_id, v_min, v_max)?;
                    if candidates.is_empty() {
                        return Ok(Some(vec![]));
                    }

                    let clean_var = find_var.replace("?", "");

                    let (field, array) = if !str_bounds.is_empty() {
                        let mut matched_e = Vec::new();
                        let mut matched_v = Vec::new();

                        for (e_id, val) in candidates {
                            if let Value::String(val_str) = val {
                                let passes = str_bounds.iter().all(|(op, bound)| match *op {
                                    ">" => val_str.as_str() > *bound,
                                    ">=" => val_str.as_str() >= *bound,
                                    "<" => val_str.as_str() < *bound,
                                    "<=" => val_str.as_str() <= *bound,
                                    _ => false,
                                });
                                if passes {
                                    matched_e.push(e_id);
                                    if find_var != e_var {
                                        matched_v.push(Value::String(val_str));
                                    }
                                }
                            }
                        }

                        if matched_e.is_empty() {
                            return Ok(Some(vec![]));
                        }

                        if find_var == e_var {
                            (
                                arrow::datatypes::Field::new(
                                    &clean_var,
                                    arrow::datatypes::DataType::UInt64,
                                    true,
                                ),
                                Arc::new(arrow::array::UInt64Array::from(matched_e))
                                    as Arc<dyn arrow::array::Array>,
                            )
                        } else {
                            Self::vals_to_arrow_column(&clean_var, &matched_v)
                        }
                    } else if find_var == e_var {
                        let e_vec: Vec<u64> = candidates.into_iter().map(|(e, _)| e).collect();
                        (
                            arrow::datatypes::Field::new(
                                &clean_var,
                                arrow::datatypes::DataType::UInt64,
                                true,
                            ),
                            Arc::new(arrow::array::UInt64Array::from(e_vec))
                                as Arc<dyn arrow::array::Array>,
                        )
                    } else {
                        let v_vec: Vec<Value> = candidates.into_iter().map(|(_, v)| v).collect();
                        Self::vals_to_arrow_column(&clean_var, &v_vec)
                    };

                    let schema = Arc::new(arrow::datatypes::Schema::new(vec![field]));
                    let batch =
                        RecordBatch::try_new(schema, vec![array]).map_err(MesoError::Arrow)?;
                    return Ok(Some(vec![batch]));
                }
            }
        }

        Ok(None)
    }

    fn val_to_arrow_column(
        name: &str,
        val: &Value,
    ) -> (arrow::datatypes::Field, Arc<dyn arrow::array::Array>) {
        match val {
            Value::String(s) => (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true),
                Arc::new(arrow::array::StringArray::from(vec![s.clone()])),
            ),
            Value::Int64(i) => (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Int64, true),
                Arc::new(arrow::array::Int64Array::from(vec![*i])),
            ),
            Value::Float64(f) => (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Float64, true),
                Arc::new(arrow::array::Float64Array::from(vec![*f])),
            ),
            Value::Boolean(b) => (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Boolean, true),
                Arc::new(arrow::array::BooleanArray::from(vec![*b])),
            ),
            Value::Ref(r) => (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::UInt64, true),
                Arc::new(arrow::array::UInt64Array::from(vec![*r])),
            ),
            Value::Timestamp(t) => (
                arrow::datatypes::Field::new(
                    name,
                    arrow::datatypes::DataType::Timestamp(
                        arrow::datatypes::TimeUnit::Microsecond,
                        None,
                    ),
                    true,
                ),
                Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![*t])),
            ),
            Value::Uuid(u) => {
                let uuid_str = format!(
                    "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                    u[0],
                    u[1],
                    u[2],
                    u[3],
                    u[4],
                    u[5],
                    u[6],
                    u[7],
                    u[8],
                    u[9],
                    u[10],
                    u[11],
                    u[12],
                    u[13],
                    u[14],
                    u[15]
                );
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true),
                    Arc::new(arrow::array::StringArray::from(vec![uuid_str])),
                )
            }
            Value::Keyword(k) => (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true),
                Arc::new(arrow::array::StringArray::from(vec![k.clone()])),
            ),
            Value::Decimal { mantissa, scale } => {
                let encoded = encode_decimal_bytes(*mantissa, *scale);
                let mut builder = arrow::array::FixedSizeBinaryBuilder::with_capacity(1, 17);
                let _ = builder.append_value(encoded);
                (
                    arrow::datatypes::Field::new(
                        name,
                        arrow::datatypes::DataType::FixedSizeBinary(17),
                        true,
                    ),
                    Arc::new(builder.finish()),
                )
            }
            Value::Bytes(b) => (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Binary, true),
                Arc::new(arrow::array::BinaryArray::from_vec(vec![b.as_slice()])),
            ),
        }
    }

    fn vals_to_arrow_column(
        name: &str,
        vals: &[Value],
    ) -> (arrow::datatypes::Field, Arc<dyn arrow::array::Array>) {
        if vals.is_empty() {
            return (
                arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true),
                Arc::new(arrow::array::StringArray::from(Vec::<String>::new())),
            );
        }
        match &vals[0] {
            Value::String(_) => {
                let vec: Vec<String> = vals
                    .iter()
                    .map(|v| {
                        if let Value::String(s) = v {
                            s.clone()
                        } else {
                            "".to_string()
                        }
                    })
                    .collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true),
                    Arc::new(arrow::array::StringArray::from(vec)),
                )
            }
            Value::Int64(_) => {
                let vec: Vec<i64> = vals
                    .iter()
                    .map(|v| if let Value::Int64(i) = v { *i } else { 0 })
                    .collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Int64, true),
                    Arc::new(arrow::array::Int64Array::from(vec)),
                )
            }
            Value::Float64(_) => {
                let vec: Vec<f64> = vals
                    .iter()
                    .map(|v| if let Value::Float64(f) = v { *f } else { 0.0 })
                    .collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Float64, true),
                    Arc::new(arrow::array::Float64Array::from(vec)),
                )
            }
            Value::Boolean(_) => {
                let vec: Vec<bool> = vals
                    .iter()
                    .map(|v| if let Value::Boolean(b) = v { *b } else { false })
                    .collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Boolean, true),
                    Arc::new(arrow::array::BooleanArray::from(vec)),
                )
            }
            Value::Ref(_) => {
                let vec: Vec<u64> = vals
                    .iter()
                    .map(|v| if let Value::Ref(r) = v { *r } else { 0 })
                    .collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::UInt64, true),
                    Arc::new(arrow::array::UInt64Array::from(vec)),
                )
            }
            Value::Timestamp(_) => {
                let vec: Vec<i64> = vals
                    .iter()
                    .map(|v| if let Value::Timestamp(t) = v { *t } else { 0 })
                    .collect();
                (
                    arrow::datatypes::Field::new(
                        name,
                        arrow::datatypes::DataType::Timestamp(
                            arrow::datatypes::TimeUnit::Microsecond,
                            None,
                        ),
                        true,
                    ),
                    Arc::new(arrow::array::TimestampMicrosecondArray::from(vec)),
                )
            }
            Value::Uuid(_) => {
                let vec: Vec<String> = vals.iter().map(|v| if let Value::Uuid(u) = v { format!("{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}", u[0], u[1], u[2], u[3], u[4], u[5], u[6], u[7], u[8], u[9], u[10], u[11], u[12], u[13], u[14], u[15]) } else { "".to_string() }).collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true),
                    Arc::new(arrow::array::StringArray::from(vec)),
                )
            }
            Value::Keyword(_) => {
                let vec: Vec<String> = vals
                    .iter()
                    .map(|v| {
                        if let Value::Keyword(k) = v {
                            k.clone()
                        } else {
                            String::new()
                        }
                    })
                    .collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Utf8, true),
                    Arc::new(arrow::array::StringArray::from(vec)),
                )
            }
            Value::Decimal { .. } => {
                let mut builder =
                    arrow::array::FixedSizeBinaryBuilder::with_capacity(vals.len(), 17);
                for v in vals {
                    if let Value::Decimal { mantissa, scale } = v {
                        let _ = builder.append_value(encode_decimal_bytes(*mantissa, *scale));
                    } else {
                        builder.append_null();
                    }
                }
                (
                    arrow::datatypes::Field::new(
                        name,
                        arrow::datatypes::DataType::FixedSizeBinary(17),
                        true,
                    ),
                    Arc::new(builder.finish()),
                )
            }
            Value::Bytes(_) => {
                let vec: Vec<&[u8]> = vals
                    .iter()
                    .map(|v| {
                        if let Value::Bytes(b) = v {
                            b.as_slice()
                        } else {
                            &[]
                        }
                    })
                    .collect();
                (
                    arrow::datatypes::Field::new(name, arrow::datatypes::DataType::Binary, true),
                    Arc::new(arrow::array::BinaryArray::from_vec(vec)),
                )
            }
        }
    }

    pub async fn query(&self, query_str: &str) -> Result<Vec<RecordBatch>> {
        self.query_with_options(query_str, QueryOptions::default())
            .await
    }

    pub async fn query_with_options(
        &self,
        query_str: &str,
        options: QueryOptions,
    ) -> Result<Vec<RecordBatch>> {
        let ast = parser::parse_query(query_str)?;
        let view = { self.world_view.read().clone() };

        // --- FAST PATH ROUTER ---
        if let Some(fast_result) = self.try_fast_path(&ast, &options, &view)? {
            return Ok(fast_result);
        }

        let ctx = SessionContext::new();
        let ruleset = if let Some(r) = &options.rules {
            Some(parser::parse_ruleset(r)?)
        } else {
            None
        };

        let arrow_schema = view.ram_batches.first().unwrap().1.schema();
        let pq_options =
            datafusion::prelude::ParquetReadOptions::default().schema(arrow_schema.as_ref());

        // 1. Read Physical Isolated Streams from the atomic WorldView manifest
        let compacted_paths: Vec<String> = view
            .compacted_files
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect();
        let volatile_paths: Vec<String> = view
            .volatile_files
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect();

        if !compacted_paths.is_empty() {
            let df = ctx
                .read_parquet(compacted_paths, pq_options.clone())
                .await?;
            ctx.register_table("compacted_datoms", df.into_view())?;
        } else {
            let provider = datafusion::datasource::memory::MemTable::try_new(
                arrow_schema.clone(),
                vec![vec![arrow::record_batch::RecordBatch::new_empty(
                    arrow_schema.clone(),
                )]],
            )
            .unwrap();
            ctx.register_table("compacted_datoms", Arc::new(provider))?;
        }

        if !volatile_paths.is_empty() {
            let df = ctx.read_parquet(volatile_paths, pq_options.clone()).await?;
            ctx.register_table("volatile_parquet", df.into_view())?;
        } else {
            let provider = datafusion::datasource::memory::MemTable::try_new(
                arrow_schema.clone(),
                vec![vec![arrow::record_batch::RecordBatch::new_empty(
                    arrow_schema.clone(),
                )]],
            )
            .unwrap();
            ctx.register_table("volatile_parquet", Arc::new(provider))?;
        }

        let mut ram_vec: Vec<RecordBatch> = view
            .ram_batches
            .iter()
            .map(|(_, b)| b.clone())
            .filter(|b| b.num_rows() > 0)
            .collect();

        if ram_vec.is_empty() {
            ram_vec.push(arrow::record_batch::RecordBatch::new_empty(
                arrow_schema.clone(),
            ));
        }

        let ram_provider =
            datafusion::datasource::memory::MemTable::try_new(arrow_schema.clone(), vec![ram_vec])
                .unwrap();

        ctx.register_table("ram_datoms", Arc::new(ram_provider))?;

        let df_vol = ctx
            .sql("SELECT * FROM volatile_parquet UNION ALL SELECT * FROM ram_datoms")
            .await?;

        ctx.register_table("volatile_datoms", df_vol.into_view())?;

        // 2. The Vectorized Option A SQL Router
        let resolved_sql = if options.history {
            r#"
            WITH raw_combined AS (
                SELECT * FROM compacted_datoms UNION ALL SELECT * FROM volatile_datoms
            ),
            reconstructed_retractions AS (
                SELECT e, a, v_bool, v_int, v_float, v_str, v_ref, v_time, v_uuid, v_kw, v_dec, v_bytes, t, tx_time, false as op, valid_to as valid_from, (CASE WHEN false THEN valid_to ELSE NULL END) as next_from, valid_to
                FROM compacted_datoms WHERE op = true AND CAST(valid_to AS BIGINT) < 9223372036854775807
            )
            SELECT e, a, v_bool, v_int, v_float, v_str, v_ref, v_time, v_uuid, v_kw, v_dec, v_bytes, t, tx_time, op, valid_from, (CASE WHEN false THEN valid_from ELSE NULL END) as next_from, valid_to FROM raw_combined
            UNION ALL
            SELECT * FROM reconstructed_retractions
            "#.to_string()
        } else {
            let t = options.as_of.unwrap_or(i64::MAX);
            let (vol_filter, active_vol_filter, comp_filter) = match options.as_of {
                Some(_) => (
                    format!("WHERE CAST(valid_from AS BIGINT) <= {t}"),
                    format!(
                        "AND CAST(valid_from AS BIGINT) <= {t} AND CAST(COALESCE(next_from, valid_to) AS BIGINT) >= {t}"
                    ),
                    format!(
                        "AND CAST(c.valid_from AS BIGINT) <= {t} AND CAST(c.valid_to AS BIGINT) >= {t}"
                    ),
                ),
                None => (
                    "".to_string(),
                    "AND next_from IS NULL".to_string(),
                    "AND CAST(c.valid_to AS BIGINT) = 9223372036854775807".to_string(),
                ),
            };

            let many_attr_ids = view.schema.many_attribute_ids();
            if many_attr_ids.is_empty() {
                format!(
                    r#"
                    WITH
                    volatile_filtered AS (
                        SELECT * FROM volatile_datoms {vol_filter}
                    ),
                    volatile_bounds AS (
                        SELECT *, LEAD(valid_from) OVER (PARTITION BY e, a ORDER BY valid_from ASC, t ASC, op ASC) as next_from
                        FROM volatile_filtered
                    ),
                    active_volatile AS (
                        SELECT e, a, v_bool, v_int, v_float, v_str, v_ref, v_time, v_uuid, v_kw, v_dec, v_bytes, t, tx_time, op, valid_from, next_from, COALESCE(next_from, valid_to) as valid_to
                        FROM volatile_bounds
                        WHERE op = true {active_vol_filter}
                    ),
                    volatile_mask AS (
                        SELECT DISTINCT e, a FROM volatile_filtered
                    ),
                    surviving_compacted AS (
                        SELECT c.e, c.a, c.v_bool, c.v_int, c.v_float, c.v_str, c.v_ref, c.v_time, c.v_uuid, c.v_kw, c.v_dec, c.v_bytes, c.t, c.tx_time, c.op, c.valid_from, (CASE WHEN false THEN c.valid_from ELSE NULL END) as next_from, c.valid_to
                        FROM compacted_datoms c
                        WHERE c.op = true {comp_filter}
                          AND NOT EXISTS (SELECT 1 FROM volatile_mask m WHERE m.e = c.e AND m.a = c.a)
                    )
                    SELECT * FROM surviving_compacted
                    UNION ALL
                    SELECT * FROM active_volatile
                    "#
                )
            } else {
                let in_list = many_attr_ids
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    r#"
                    WITH
                    volatile_filtered AS (
                        SELECT * FROM volatile_datoms {vol_filter}
                    ),
                    volatile_bounds AS (
                        SELECT *,
                            CASE WHEN a IN ({in_list}) THEN
                                LEAD(valid_from) OVER (
                                    PARTITION BY e, a, v_bool, v_int, v_float, v_str, v_ref, v_time, v_uuid, v_kw, v_dec, v_bytes
                                    ORDER BY valid_from ASC, t ASC, op ASC
                                )
                            ELSE
                                LEAD(valid_from) OVER (
                                    PARTITION BY e, a
                                    ORDER BY valid_from ASC, t ASC, op ASC
                                )
                            END as next_from
                        FROM volatile_filtered
                    ),
                    active_volatile AS (
                        SELECT e, a, v_bool, v_int, v_float, v_str, v_ref, v_time, v_uuid, v_kw, v_dec, v_bytes, t, tx_time, op, valid_from, next_from, COALESCE(next_from, valid_to) as valid_to
                        FROM volatile_bounds
                        WHERE op = true {active_vol_filter}
                    ),
                    volatile_mask_one AS (
                        SELECT DISTINCT e, a FROM volatile_filtered WHERE a NOT IN ({in_list})
                    ),
                    volatile_mask_many AS (
                        SELECT DISTINCT e, a, v_bool, v_int, v_float, v_str, v_ref, v_time, v_uuid, v_kw, v_dec, v_bytes
                        FROM volatile_filtered WHERE a IN ({in_list})
                    ),
                    surviving_compacted AS (
                        SELECT c.e, c.a, c.v_bool, c.v_int, c.v_float, c.v_str, c.v_ref, c.v_time, c.v_uuid, c.v_kw, c.v_dec, c.v_bytes, c.t, c.tx_time, c.op, c.valid_from, (CASE WHEN false THEN c.valid_from ELSE NULL END) as next_from, c.valid_to
                        FROM compacted_datoms c
                        WHERE c.op = true {comp_filter}
                          AND (
                              (c.a NOT IN ({in_list}) AND NOT EXISTS (SELECT 1 FROM volatile_mask_one m WHERE m.e = c.e AND m.a = c.a))
                              OR
                              (c.a IN ({in_list}) AND NOT EXISTS (
                                  SELECT 1 FROM volatile_mask_many m
                                  WHERE m.e = c.e AND m.a = c.a
                                    AND (m.v_bool = c.v_bool OR (m.v_bool IS NULL AND c.v_bool IS NULL))
                                    AND (m.v_int = c.v_int OR (m.v_int IS NULL AND c.v_int IS NULL))
                                    AND (m.v_float = c.v_float OR (m.v_float IS NULL AND c.v_float IS NULL))
                                    AND (m.v_str = c.v_str OR (m.v_str IS NULL AND c.v_str IS NULL))
                                    AND (m.v_ref = c.v_ref OR (m.v_ref IS NULL AND c.v_ref IS NULL))
                                    AND (m.v_time = c.v_time OR (m.v_time IS NULL AND c.v_time IS NULL))
                                    AND (m.v_uuid = c.v_uuid OR (m.v_uuid IS NULL AND c.v_uuid IS NULL))
                                    AND (m.v_kw = c.v_kw OR (m.v_kw IS NULL AND c.v_kw IS NULL))
                                    AND (m.v_dec = c.v_dec OR (m.v_dec IS NULL AND c.v_dec IS NULL))
                                    AND (m.v_bytes = c.v_bytes OR (m.v_bytes IS NULL AND c.v_bytes IS NULL))
                              ))
                          )
                    )
                    SELECT * FROM surviving_compacted
                    UNION ALL
                    SELECT * FROM active_volatile
                    "#
                )
            }
        };

        let resolved_df = ctx
            .sql(&resolved_sql)
            .await
            .map_err(MesoError::DataFusion)?;
        ctx.register_table("resolved_datoms", resolved_df.into_view())?;

        let planner = QueryPlanner::new(
            &ctx,
            &view,
            "resolved_datoms",
            options.format.clone(),
            options.as_of,
            ruleset,
            &options.inputs,
        );

        let final_df = planner.plan(&ast).await?;

        // Explicit error propagation to prevent silent failures
        let batches = final_df.collect().await.map_err(MesoError::DataFusion)?;
        Ok(batches)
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

    /// Flushes any pending RAM batches and runs Option A bitemporal compaction on volatile Parquet files.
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
    pub as_of: Option<i64>,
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
}
