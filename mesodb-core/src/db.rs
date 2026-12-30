// mesodb-core/src/db.rs

//! Primary [`MesoDb`] database handle, lock-free [`WorldView`] snapshots, and zero-IO [`SpeculativeDb`] forks.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::create_dir_all,
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use ahash::{AHashMap, AHashSet};
use arrow::{array::Array, record_batch::RecordBatch};
use parking_lot::RwLock;
use roaring::RoaringTreemap;
use tokio::sync::{Mutex, mpsc};

use crate::{
    bitmap::{BitmapSnapshot, BitmapStore, hash_value},
    btree::{
        AevtIndex, AevtSnapshot, AvetIndex, AvetSnapshot, EavtIndex, EavtSnapshot, VaetIndex,
        VaetSnapshot,
    },
    config::Config,
    edn::parse_transaction_ops,
    error::MesoError,
    formatter,
    index::IndexManager,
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
    schema::{Attribute, Cardinality, SchemaMap, SchemaTimeline, UniqueMode, ValueType},
    storage::{
        BackgroundCompactor, ParquetEvictOutcome, evict_entity_from_parquet,
        parse_parquet_stem_tx_and_gen,
    },
    temporal::CachedParquetFile,
    transactor::{
        Fact, LazyTransactorInit, NowVtLoader, ResolvedMany, ResolvedOne, Transactor, TxOp,
        TxPlanContext, TxReport, TxStateReader, plan_ops,
    },
    types::{AttributeId, EntityId, Result, Value, decode_decimal_bytes},
    wcoj::{CsrGraph, build_csr_from_view},
};

#[cfg(test)]
#[path = "tests/db_tests.rs"]
mod tests;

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
    Evict {
        entity_id: EntityId,
        ack: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Shutdown {
        ack: tokio::sync::oneshot::Sender<()>,
    },
}

type RetiredManifestBatch = Vec<(Arc<Vec<PathBuf>>, Arc<Vec<CachedParquetFile>>, Vec<PathBuf>)>;

fn current_unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

#[inline]
#[allow(
    clippy::cast_possible_truncation,
    reason = "intentional low-64-bit tie-breaker from 128-bit hash"
)]
fn hash_tie_u64(v: &Value) -> u64 {
    hash_value(v) as u64
}

pub(crate) fn normalize_parsed_query(ast: &mut crate::ast::Query) {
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
}

async fn execute_query_on_view(
    view: &WorldView,
    query_str: &str,
    options: QueryOptions,
) -> Result<Vec<RecordBatch>> {
    let mut ast = parser::parse_query(query_str)?;
    normalize_parsed_query(&mut ast);

    let ruleset = match &options.rules {
        Some(r) => Some(parser::parse_ruleset(r)?),
        None => None,
    };

    let planner = QueryPlanner::new(
        view,
        options.format,
        options.as_of,
        options.as_of_tx,
        options.history,
        ruleset,
        &options.inputs,
    )
    .with_as_of_tx_time(options.as_of_tx_time);

    planner.execute(&ast).await
}

fn explain_query_on_view(
    view: &WorldView,
    query_str: &str,
    options: QueryOptions,
) -> Result<String> {
    let mut ast = parser::parse_query(query_str)?;
    normalize_parsed_query(&mut ast);

    let ruleset = match &options.rules {
        Some(r) => Some(parser::parse_ruleset(r)?),
        None => None,
    };

    let planner = QueryPlanner::new(
        view,
        options.format,
        options.as_of,
        options.as_of_tx,
        options.history,
        ruleset,
        &options.inputs,
    )
    .with_as_of_tx_time(options.as_of_tx_time);

    planner.explain(&ast)
}

/// Transient, `IndexManager`-backed read view hydrated from `WorldView.ram_batches`
/// + persisted Tier-1 snapshots for exact `Transactor`-parity validation inside `db.with()`.
struct WorldViewTxReader<'a> {
    view: &'a WorldView,
    persisted_now_vt: Arc<NowVtTracker>,
    indices: IndexManager,
    touched_one: AHashMap<(EntityId, AttributeId), i64>,
    touched_many: AHashMap<(EntityId, AttributeId, Value), i64>,
    touched_unique: AHashMap<(AttributeId, Value), i64>,
}

impl<'a> WorldViewTxReader<'a> {
    fn from_view(view: &'a WorldView, persisted_now_vt: Arc<NowVtTracker>) -> Result<Self> {
        let mut indices = IndexManager::new();
        let mut touched_one: AHashMap<(EntityId, AttributeId), i64> = AHashMap::new();
        let mut touched_many: AHashMap<(EntityId, AttributeId, Value), i64> = AHashMap::new();
        let mut touched_unique: AHashMap<(AttributeId, Value), i64> = AHashMap::new();

        for (_, batch) in view.ram_batches.iter() {
            if batch.num_rows() == 0 {
                continue;
            }
            for row in crate::storage::decode_batch_rows(batch)? {
                let Some(attr) = view.schema.get_by_id(row.a) else {
                    continue;
                };
                let is_unique = attr.is_unique();
                if attr.cardinality == Cardinality::Many {
                    touched_many
                        .entry((row.e, row.a, row.v.clone()))
                        .and_modify(|min_vt| *min_vt = (*min_vt).min(row.valid_from))
                        .or_insert(row.valid_from);
                    if is_unique {
                        touched_unique
                            .entry((row.a, row.v.clone()))
                            .and_modify(|min_vt| *min_vt = (*min_vt).min(row.valid_from))
                            .or_insert(row.valid_from);
                    }
                    if row.op {
                        indices.insert_many_with_unique(
                            row.e,
                            row.a,
                            row.v,
                            is_unique,
                            row.valid_from,
                        );
                    } else {
                        indices.remove_many_with_unique(
                            row.e,
                            row.a,
                            row.v,
                            is_unique,
                            row.valid_from,
                        );
                    }
                } else {
                    touched_one
                        .entry((row.e, row.a))
                        .and_modify(|min_vt| *min_vt = (*min_vt).min(row.valid_from))
                        .or_insert(row.valid_from);
                    if is_unique {
                        touched_unique
                            .entry((row.a, row.v.clone()))
                            .and_modify(|min_vt| *min_vt = (*min_vt).min(row.valid_from))
                            .or_insert(row.valid_from);
                    }
                    if row.op {
                        indices.insert(row.e, row.a, row.v, is_unique, row.valid_from);
                    } else {
                        indices.remove(row.e, row.a, &row.v, is_unique, row.valid_from);
                    }
                }
            }
        }

        Ok(Self {
            view,
            persisted_now_vt,
            indices,
            touched_one,
            touched_many,
            touched_unique,
        })
    }
}

impl TxStateReader for WorldViewTxReader<'_> {
    fn resolve_current_value_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        valid_time: i64,
    ) -> Result<ResolvedOne> {
        let disk_vt = self.persisted_now_vt.one.get(&(e, a)).copied();

        if let Some(&min_vt) = self.touched_one.get(&(e, a))
            && min_vt <= valid_time
            && let Some((mem_vt, mem_opt_v)) = self
                .indices
                .eavt
                .get(&(e, a))
                .and_then(|tl| tl.iter().rev().find(|(t, _)| *t <= valid_time))
        {
            let disk_supersedes = disk_vt.is_some_and(|d_vt| d_vt > *mem_vt && d_vt <= valid_time);
            if !disk_supersedes {
                return Ok(ResolvedOne {
                    value: mem_opt_v.clone(),
                    valid_time: Some(*mem_vt),
                });
            }
        }

        if disk_vt.is_some_and(|d_vt| d_vt > valid_time) {
            return Ok(ResolvedOne {
                value: None,
                valid_time: None,
            });
        }
        Ok(ResolvedOne {
            value: self.view.eavt_index.get_one(e, a)?,
            valid_time: disk_vt,
        })
    }

    fn resolve_has_many_with_vt(
        &self,
        e: EntityId,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<ResolvedMany> {
        let disk_vt = self
            .persisted_now_vt
            .many
            .get(&(e, a, hash_value(v)))
            .copied();

        if let Some(&min_vt) = self.touched_many.get(&(e, a, v.clone()))
            && min_vt <= valid_time
            && let Some((mem_vt, mem_opt_present)) = self
                .indices
                .eavt_many
                .get(&(e, a, v.clone()))
                .and_then(|tl| tl.iter().rev().find(|(t, _)| *t <= valid_time))
        {
            let disk_supersedes = disk_vt.is_some_and(|d_vt| d_vt > *mem_vt && d_vt <= valid_time);
            if !disk_supersedes {
                return Ok(ResolvedMany {
                    present: mem_opt_present.is_some(),
                    valid_time: Some(*mem_vt),
                });
            }
        }

        if disk_vt.is_some_and(|d_vt| d_vt > valid_time) {
            return Ok(ResolvedMany {
                present: false,
                valid_time: None,
            });
        }
        let disk_vals = self.view.eavt_index.get_many(e, a)?;
        Ok(ResolvedMany {
            present: disk_vals.iter().any(|dv| dv == v),
            valid_time: disk_vt,
        })
    }

    fn resolve_unique_owner(
        &self,
        a: AttributeId,
        v: &Value,
        valid_time: i64,
    ) -> Result<Option<EntityId>> {
        let is_many = self.view.is_card_many(a);

        if let Some(&min_vt) = self.touched_unique.get(&(a, v.clone()))
            && min_vt <= valid_time
            && let Some(owner) = self.indices.get_owner_of_unique_at(a, v, valid_time)
        {
            let still_held = if is_many {
                self.resolve_has_many_with_vt(owner, a, v, valid_time)?
                    .present
            } else {
                self.resolve_current_value_with_vt(owner, a, valid_time)?
                    .value
                    .as_ref()
                    == Some(v)
            };
            if still_held {
                return Ok(Some(owner));
            }
        }

        for owner in self.view.avet_index.get_exact(a, v)? {
            let still_held = if is_many {
                self.resolve_has_many_with_vt(owner, a, v, valid_time)?
                    .present
            } else {
                self.resolve_current_value_with_vt(owner, a, valid_time)?
                    .value
                    .as_ref()
                    == Some(v)
            };
            if still_held {
                return Ok(Some(owner));
            }
        }
        Ok(None)
    }

    fn get_future_unique_conflict(
        &self,
        a: AttributeId,
        v: &Value,
        requester: EntityId,
        valid_time: i64,
    ) -> Option<EntityId> {
        self.indices
            .get_future_unique_conflict(a, v, requester, valid_time)
    }

    fn current_forward_attrs(
        &self,
        e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(AttributeId, Value)>> {
        let mut one_attrs: AHashSet<AttributeId> = AHashSet::new();
        let mut many_candidates: AHashSet<(AttributeId, Value)> = AHashSet::new();

        for (a, v) in self.view.eavt_index.scan_entity(e)? {
            let is_many = schema
                .get_by_id(a)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);
            if is_many {
                many_candidates.insert((a, v));
            } else {
                one_attrs.insert(a);
            }
        }

        for (a, opt_v) in self.indices.entity_attr_candidates(e) {
            match opt_v {
                None => {
                    one_attrs.insert(a);
                }
                Some(v) => {
                    many_candidates.insert((a, v));
                }
            }
        }

        let mut live = Vec::new();
        for a in one_attrs {
            if let Some(v) = self.resolve_current_value_with_vt(e, a, valid_time)?.value {
                live.push((a, v));
            }
        }
        for (a, v) in many_candidates {
            if self.resolve_has_many_with_vt(e, a, &v, valid_time)?.present {
                live.push((a, v));
            }
        }
        Ok(live)
    }

    fn current_incoming_refs(
        &self,
        target_e: EntityId,
        valid_time: i64,
        schema: &SchemaMap,
    ) -> Result<Vec<(EntityId, AttributeId)>> {
        let mut candidates: AHashSet<(EntityId, AttributeId)> = AHashSet::new();

        for (a, src_e) in self.view.vaet_index.get_all_reverse_refs(target_e)? {
            candidates.insert((src_e, a));
        }
        for pair in self.indices.incoming_ref_candidates(target_e) {
            candidates.insert(pair);
        }

        let target_val = Value::Ref(target_e);
        let mut live = Vec::new();
        for (src_e, a) in candidates {
            let is_many = schema
                .get_by_id(a)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);
            let is_live = if is_many {
                self.resolve_has_many_with_vt(src_e, a, &target_val, valid_time)?
                    .present
            } else {
                self.resolve_current_value_with_vt(src_e, a, valid_time)?
                    .value
                    .as_ref()
                    == Some(&target_val)
            };
            if is_live {
                live.push((src_e, a));
            }
        }
        Ok(live)
    }

    fn assertions_in_open_range(
        &self,
        e: EntityId,
        a: AttributeId,
        start_vt: i64,
        end_vt: i64,
    ) -> Result<Vec<(i64, Value)>> {
        let mut events = self
            .indices
            .assertions_in_open_range(e, a, start_vt, end_vt);

        if !self.view.is_card_many(a)
            && let Some(&disk_vt) = self.persisted_now_vt.one.get(&(e, a))
            && disk_vt > start_vt
            && disk_vt < end_vt
            && let Some(v) = self.view.eavt_index.get_one(e, a)?
        {
            events.push((disk_vt, v));
        }

        events.sort_unstable_by(|lhs, rhs| (lhs.0, &lhs.1).cmp(&(rhs.0, &rhs.1)));
        events.dedup();
        Ok(events)
    }
}

struct NowVtFallback {
    compacted_files: Arc<Vec<PathBuf>>,
    volatile_files: Arc<Vec<PathBuf>>,
    schema: SchemaMap,
    eavt_snap: Arc<EavtSnapshot>,
}

enum LazyNowVtState {
    Deferred(NowVtFallback),
    Loaded(Arc<NowVtTracker>),
}

/// Thread-safe on-demand loader for `now_vt.idx` avoiding multi-megabyte deserialization on read-only opens.
pub(crate) struct LazyNowVt {
    data_dir: PathBuf,
    placeholder: Arc<NowVtTracker>,
    state: parking_lot::Mutex<LazyNowVtState>,
}

impl LazyNowVt {
    fn new_placeholder(data_dir: PathBuf) -> Self {
        let placeholder = Arc::new(NowVtTracker::default());
        Self {
            data_dir,
            placeholder: Arc::clone(&placeholder),
            state: parking_lot::Mutex::new(LazyNowVtState::Loaded(placeholder)),
        }
    }

    fn init_preloaded(&self, tracker: Arc<NowVtTracker>) {
        *self.state.lock() = LazyNowVtState::Loaded(tracker);
    }

    fn init_deferred(
        &self,
        compacted_files: Arc<Vec<PathBuf>>,
        volatile_files: Arc<Vec<PathBuf>>,
        schema: SchemaMap,
        eavt_snap: Arc<EavtSnapshot>,
    ) {
        *self.state.lock() = LazyNowVtState::Deferred(NowVtFallback {
            compacted_files,
            volatile_files,
            schema,
            eavt_snap,
        });
    }

    fn initial_view_arc(&self) -> Arc<NowVtTracker> {
        match &*self.state.lock() {
            LazyNowVtState::Deferred(_) => Arc::clone(&self.placeholder),
            LazyNowVtState::Loaded(arc) => Arc::clone(arc),
        }
    }

    #[inline]
    fn is_placeholder(&self, candidate: &Arc<NowVtTracker>) -> bool {
        Arc::ptr_eq(candidate, &self.placeholder)
    }

    pub(crate) fn is_loaded(&self) -> bool {
        matches!(&*self.state.lock(), LazyNowVtState::Loaded(_))
    }

    pub(crate) fn get_or_load(&self) -> Result<Arc<NowVtTracker>> {
        let mut guard = self.state.lock();
        match &*guard {
            LazyNowVtState::Loaded(arc) => Ok(Arc::clone(arc)),
            LazyNowVtState::Deferred(fb) => {
                let tracker = Arc::new(MesoDb::load_or_hydrate_now_vt(
                    &self.data_dir,
                    &fb.compacted_files,
                    &fb.volatile_files,
                    &fb.schema,
                    &fb.eavt_snap,
                )?);
                *guard = LazyNowVtState::Loaded(Arc::clone(&tracker));
                Ok(tracker)
            }
        }
    }

    fn store(&self, tracker: Arc<NowVtTracker>) {
        *self.state.lock() = LazyNowVtState::Loaded(tracker);
    }

    fn update_fallback_manifests(
        &self,
        compacted_files: Arc<Vec<PathBuf>>,
        volatile_files: Arc<Vec<PathBuf>>,
    ) {
        if let LazyNowVtState::Deferred(ref mut fb) = *self.state.lock() {
            fb.compacted_files = compacted_files;
            fb.volatile_files = volatile_files;
        }
    }
}

/// Embedded bitemporal Datalog database handle supporting concurrent lock-free reads and serialized ACID writes.
///
/// Writes are serialized through an internal [`Transactor`] and published via an atomic
/// [`WorldView`] pointer swap. Background flushing and bitemporal Parquet compaction run on a
/// dedicated Tokio worker task.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let rt = tokio::runtime::Runtime::new()?;
/// # rt.block_on(async {
/// use mesodb_core::{Config, MesoDb, SchemaMap};
///
/// let dir = tempfile::tempdir()?;
/// let db = MesoDb::open(dir.path().join("demo.db"), SchemaMap::new(), Config::embedded())?;
/// db.transact_edn(r#"[[:db/add 1 :user/name "Alice"]]"#).await?;
///
/// let edn = db.query_edn("[:find ?n :where [1 :user/name ?n]]").await?;
/// assert!(edn.contains("Alice"));
/// db.shutdown().await?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })
/// # }
/// ```
pub struct MesoDb {
    /// Exclusive advisory lock on the database directory; released on drop.
    _dir_lock: DirLock,
    /// The transactor is the single writer, guarded by a Tokio Mutex.
    transactor: Arc<Mutex<Transactor>>,
    /// The `WorldView` is an atomic pointer. Swapping it takes nanoseconds.
    world_view: Arc<RwLock<Arc<WorldView>>>,
    /// Shared on-demand loader for persisted valid-time watermarks (`now_vt.idx`).
    lazy_now_vt: Arc<LazyNowVt>,
    /// Accumulates un-flushed batches until row or byte thresholds are reached.
    pending_flush: Arc<parking_lot::Mutex<PendingFlush>>,
    /// The channel to send commands and sealed `MemTable` batches to the background worker.
    flush_tx: mpsc::Sender<WorkerCommand>,
}

impl MesoDb {
    fn scan_parquet_manifest(pq_dir: &Path) -> (Vec<PathBuf>, Vec<PathBuf>, u64) {
        let mut compacted_by_tx: BTreeMap<u64, (u64, PathBuf)> = BTreeMap::new();
        let mut volatile_by_tx: BTreeMap<u64, (u64, PathBuf)> = BTreeMap::new();
        let mut compacted_other = Vec::new();
        let mut volatile_other = Vec::new();
        let mut max_tx_id = 0u64;

        let mut orphan_retracts = Vec::new();
        if let Ok(entries) = std::fs::read_dir(pq_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().to_string();
                if path
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("tmp"))
                {
                    let _ = std::fs::remove_file(&path);
                    continue;
                }
                if let Some(stem) = name
                    .strip_prefix("compacted-")
                    .and_then(|s| s.strip_suffix(".parquet"))
                {
                    if let Some((tx_id, generation)) = parse_parquet_stem_tx_and_gen(stem) {
                        max_tx_id = max_tx_id.max(tx_id);
                        match compacted_by_tx.get(&tx_id) {
                            Some((prev_gen, prev_path)) if generation > *prev_gen => {
                                let old = prev_path.clone();
                                let _ = std::fs::remove_file(&old);
                                if let Some(sc) = crate::storage::retraction_sidecar_path(&old) {
                                    let _ = std::fs::remove_file(sc);
                                }
                                compacted_by_tx.insert(tx_id, (generation, path));
                            }
                            Some(_) => {
                                let _ = std::fs::remove_file(&path);
                                if let Some(sc) = crate::storage::retraction_sidecar_path(&path) {
                                    let _ = std::fs::remove_file(sc);
                                }
                            }
                            None => {
                                compacted_by_tx.insert(tx_id, (generation, path));
                            }
                        }
                    } else {
                        compacted_other.push(path);
                    }
                } else if let Some(stem) = name
                    .strip_prefix("part-")
                    .and_then(|s| s.strip_suffix(".parquet"))
                {
                    if let Some((tx_id, generation)) = parse_parquet_stem_tx_and_gen(stem) {
                        max_tx_id = max_tx_id.max(tx_id);
                        match volatile_by_tx.get(&tx_id) {
                            Some((prev_gen, prev_path)) if generation > *prev_gen => {
                                let _ = std::fs::remove_file(prev_path);
                                volatile_by_tx.insert(tx_id, (generation, path));
                            }
                            Some(_) => {
                                let _ = std::fs::remove_file(&path);
                            }
                            None => {
                                volatile_by_tx.insert(tx_id, (generation, path));
                            }
                        }
                    } else {
                        volatile_other.push(path);
                    }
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

        let mut compacted: Vec<PathBuf> = compacted_by_tx
            .into_values()
            .map(|(_, p)| p)
            .chain(compacted_other)
            .collect();
        let mut volatile: Vec<PathBuf> = volatile_by_tx
            .into_values()
            .map(|(_, p)| p)
            .chain(volatile_other)
            .collect();
        compacted.sort();
        volatile.sort();
        (compacted, volatile, max_tx_id)
    }

    fn batch_tx_watermark(batch: &RecordBatch) -> i64 {
        if batch.num_rows() == 0 {
            return current_unix_micros();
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
        current_unix_micros()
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
        let one_len = usize::try_from(u64::from_le_bytes(bytes[8..16].try_into().ok()?)).ok()?;
        let one_bytes = one_len.checked_mul(20)?;
        let many_len_offset = 16usize.checked_add(one_bytes)?;
        let many_start = many_len_offset.checked_add(8)?;
        if bytes.len() < many_start {
            return None;
        }
        let many_len = usize::try_from(u64::from_le_bytes(
            bytes[many_len_offset..many_start].try_into().ok()?,
        ))
        .ok()?;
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

    /// Validates `now_vt.idx` magic and exact record-table byte length via two 8–16 byte reads
    /// without reading or hashing the multi-megabyte body.
    fn has_valid_now_vt_header(path: &Path) -> bool {
        use std::io::{Read, Seek, SeekFrom};

        let Ok(mut file) = std::fs::File::open(path) else {
            return false;
        };
        let Ok(meta) = file.metadata() else {
            return false;
        };
        let file_len = meta.len();
        if file_len < 24 {
            return false;
        }

        let mut head = [0u8; 16];
        if file.read_exact(&mut head).is_err() || &head[0..8] != b"MNVT0001" {
            return false;
        }
        let one_len = u64::from_le_bytes([
            head[8], head[9], head[10], head[11], head[12], head[13], head[14], head[15],
        ]);
        let Some(one_bytes) = one_len.checked_mul(20) else {
            return false;
        };
        let Some(many_len_offset) = 16u64.checked_add(one_bytes) else {
            return false;
        };
        let Some(many_start) = many_len_offset.checked_add(8) else {
            return false;
        };
        if file_len < many_start {
            return false;
        }
        if file.seek(SeekFrom::Start(many_len_offset)).is_err() {
            return false;
        }

        let mut many_hdr = [0u8; 8];
        if file.read_exact(&mut many_hdr).is_err() {
            return false;
        }
        let many_len = u64::from_le_bytes(many_hdr);
        let Some(many_bytes) = many_len.checked_mul(36) else {
            return false;
        };
        let Some(total_expected) = many_start.checked_add(many_bytes) else {
            return false;
        };

        usize::try_from(total_expected).is_ok() && file_len == total_expected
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
        Self::hydrate_now_vt_from_parquet(compacted_files, volatile_files, schema, eavt_snap)
    }

    fn hydrate_now_vt_from_parquet(
        compacted_files: &[PathBuf],
        volatile_files: &[PathBuf],
        schema: &SchemaMap,
        eavt_snap: &EavtSnapshot,
    ) -> Result<NowVtTracker> {
        let mut tracker = NowVtTracker::default();

        let record_row_vt =
            |tracker: &mut NowVtTracker, e: EntityId, a: AttributeId, v: &Value, vt: i64| {
                let is_many = schema
                    .get_by_id(a)
                    .is_some_and(|attr| attr.cardinality == Cardinality::Many);
                if is_many {
                    let key = (e, a, hash_value(v));
                    tracker
                        .many
                        .entry(key)
                        .and_modify(|cur| *cur = (*cur).max(vt))
                        .or_insert(vt);
                } else {
                    let key = (e, a);
                    tracker
                        .one
                        .entry(key)
                        .and_modify(|cur| *cur = (*cur).max(vt))
                        .or_insert(vt);
                }
            };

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
                        record_row_vt(&mut tracker, row.e, row.a, &row.v, row.valid_from);
                    }
                    if row.valid_to < i64::MAX {
                        if is_many {
                            let still_live = eavt_snap
                                .get_many(row.e, row.a)?
                                .iter()
                                .any(|dv| dv == &row.v);
                            if !still_live {
                                record_row_vt(&mut tracker, row.e, row.a, &row.v, row.valid_to);
                            }
                        } else if eavt_snap.get_one(row.e, row.a)?.as_ref() != Some(&row.v) {
                            record_row_vt(&mut tracker, row.e, row.a, &row.v, row.valid_to);
                        }
                    }
                }
            }

            if let Some(sidecar) = crate::storage::retraction_sidecar_path(path)
                && sidecar.exists()
            {
                let sc_file = std::fs::File::open(sidecar)?;
                let sc_reader =
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                        sc_file,
                    )?
                    .build()?;
                for batch_res in sc_reader {
                    let batch = batch_res?;
                    for row in crate::storage::decode_batch_rows(&batch)? {
                        if row.valid_from <= row.tx_time {
                            record_row_vt(&mut tracker, row.e, row.a, &row.v, row.valid_from);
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
                    if row.valid_from <= row.tx_time {
                        record_row_vt(&mut tracker, row.e, row.a, &row.v, row.valid_from);
                    }
                }
            }
        }

        Ok(tracker)
    }

    fn rebuild_ram_overlay(
        ram_batches: &[(u64, RecordBatch)],
        schema: &SchemaMap,
        base_vt: &Arc<NowVtTracker>,
    ) -> Result<RamOverlay> {
        let mut overlay = RamOverlay::with_shared_base_vt(Arc::clone(base_vt));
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

    /// Opens or creates a [`MesoDb`] instance at `path`, acquiring an exclusive directory lock and spawning the background worker.
    ///
    /// Must be called from within an active Tokio runtime context.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::DatabaseLocked`] if another process holds the directory lock,
    /// [`MesoError::Serialization`] if `path` has no parent directory, or [`MesoError::Io`] /
    /// [`MesoError::Parquet`] / [`MesoError::CorruptedData`] if index or WAL recovery fails.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let rt = tokio::runtime::Runtime::new()?;
    /// # rt.block_on(async {
    /// use mesodb_core::{Config, MesoDb, SchemaMap};
    ///
    /// let dir = tempfile::tempdir()?;
    /// let db = MesoDb::open(dir.path().join("open.db"), SchemaMap::new(), Config::embedded())?;
    /// db.shutdown().await?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })
    /// # }
    /// ```
    pub fn open<P: AsRef<Path>>(path: P, schema: SchemaMap, config: Config) -> Result<Self> {
        let data_dir = path
            .as_ref()
            .parent()
            .ok_or_else(|| {
                MesoError::Serialization("Database path has no parent directory".into())
            })?
            .to_path_buf();
        let pq_dir = data_dir.join("parquet");
        create_dir_all(&data_dir)?;
        let dir_lock = DirLock::acquire(&data_dir)?;
        create_dir_all(&pq_dir)?;

        // Remove stale .tmp files left behind by any interrupted compaction or eviction.
        for stale in [
            data_dir.join("eavt.idx.tmp"),
            data_dir.join("aevt.idx.tmp"),
            data_dir.join("avet.idx.tmp"),
            data_dir.join("vaet.idx.tmp"),
            data_dir.join("bitmaps.idx.tmp"),
            data_dir.join("now_vt.idx.tmp"),
            path.as_ref().with_extension("tmp"),
        ] {
            let _ = std::fs::remove_file(stale);
        }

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

        let allow_jit_schema = config.storage.allow_jit_schema;
        let backpressure_threshold = config.compactor.backpressure_threshold;

        // Pre-open Parquet footer metadata (Thrift footers only, zero data-page I/O) so
        // `next_entity_id` and `last_tx_time` are exact without replaying Parquet data pages.
        let initial_compacted_meta = initial_compacted
            .iter()
            .map(|p| CachedParquetFile::open(p.clone()))
            .collect::<Result<Vec<_>>>()?;
        let initial_volatile_meta = initial_volatile
            .iter()
            .map(|p| CachedParquetFile::open(p.clone()))
            .collect::<Result<Vec<_>>>()?;
        let footer_summary = crate::temporal::summarize_parquet_footers(
            &initial_compacted_meta,
            &initial_volatile_meta,
        );

        let compacted_arc = Arc::new(initial_compacted);
        let volatile_arc = Arc::new(initial_volatile);

        let lazy_now_vt = Arc::new(LazyNowVt::new_placeholder(data_dir.clone()));
        let now_vt_loader: NowVtLoader = {
            let loader_ref = Arc::clone(&lazy_now_vt);
            Arc::new(move || loader_ref.get_or_load())
        };

        let (mut transactor, recovered_batch) = Transactor::new_lazy_with_persisted_parquet(
            path,
            schema,
            config,
            LazyTransactorInit {
                max_persisted_tx_id,
                persisted_eavt: Some(Arc::clone(&eavt_snap)),
                persisted_avet: Some(Arc::clone(&avet_snap)),
                persisted_vaet: Some(Arc::clone(&vaet_snap)),
                compacted_files: Arc::clone(&compacted_arc),
                volatile_files: Arc::clone(&volatile_arc),
                parquet_max_entity_id: footer_summary.max_entity_id,
                allow_lazy: footer_summary.entity_stats_complete,
                now_vt_loader: Some(now_vt_loader),
            },
        )?;

        let recovered_schema = transactor.schema.clone();
        let recovered_timeline = transactor.timeline.clone();
        let initial_next_tx_id = transactor.current_tx_id;
        let initial_next_entity_id = transactor.next_entity_id;

        if compacted_arc.is_empty() && volatile_arc.is_empty() {
            let empty_vt = Arc::new(NowVtTracker::default());
            lazy_now_vt.init_preloaded(Arc::clone(&empty_vt));
            transactor.persisted_now_vt = Some(empty_vt);
        } else if recovered_batch.num_rows() == 0
            && Self::has_valid_now_vt_header(&data_dir.join("now_vt.idx"))
        {
            lazy_now_vt.init_deferred(
                Arc::clone(&compacted_arc),
                Arc::clone(&volatile_arc),
                recovered_schema.clone(),
                Arc::clone(&eavt_snap),
            );
        } else {
            let hydrated_vt = Arc::new(Self::load_or_hydrate_now_vt(
                &data_dir,
                &compacted_arc,
                &volatile_arc,
                &recovered_schema,
                &eavt_snap,
            )?);
            lazy_now_vt.init_preloaded(Arc::clone(&hydrated_vt));
            transactor.persisted_now_vt = Some(hydrated_vt);
        }

        let initial_view_now_vt = lazy_now_vt.initial_view_arc();
        let mut initial_last_tx_time = footer_summary.max_tx_time.unwrap_or(0);
        if lazy_now_vt.is_loaded() {
            let max_vt = initial_view_now_vt
                .one
                .values()
                .chain(initial_view_now_vt.many.values())
                .copied()
                .max()
                .unwrap_or(0);
            initial_last_tx_time = initial_last_tx_time.max(max_vt);
        }

        let mut initial_ram = Vec::new();
        let empty_batch = MemTable::new(0).finish()?;
        initial_ram.push((0, empty_batch));

        let mut initial_flush_payload = None;
        if recovered_batch.num_rows() > 0 {
            initial_last_tx_time =
                initial_last_tx_time.max(Self::batch_tx_watermark(&recovered_batch));
            let recovery_tx_id = transactor.current_tx_id.saturating_sub(1);
            initial_ram.push((recovery_tx_id, recovered_batch.clone()));

            initial_flush_payload = Some(FlushPayload {
                max_tx_id: recovery_tx_id,
                evict_tx_ids: vec![recovery_tx_id],
                batch: recovered_batch,
            });
        }

        let initial_overlay =
            Self::rebuild_ram_overlay(&initial_ram, &recovered_schema, &initial_view_now_vt)?;
        let initial_dirty = Self::rebuild_dirty_entities(&initial_ram);
        let transactor = Arc::new(Mutex::new(transactor));

        let world_view = Arc::new(RwLock::new(Arc::new(WorldView {
            ram_batches: Arc::new(initial_ram),
            compacted_files: compacted_arc,
            volatile_files: volatile_arc,
            compacted_meta: Arc::new(initial_compacted_meta),
            volatile_meta: Arc::new(initial_volatile_meta),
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
            persisted_now_vt: initial_view_now_vt,
            next_tx_id: initial_next_tx_id,
            next_entity_id: initial_next_entity_id,
            last_tx_time: initial_last_tx_time,
            allow_jit_schema,
            csr_cache: RwLock::new(AHashMap::new()),
        })));

        let channel_cap = backpressure_threshold.max(1);
        let (flush_tx, flush_rx) = mpsc::channel(channel_cap);

        if let Some(payload) = initial_flush_payload {
            let _ = flush_tx.try_send(WorkerCommand::Flush {
                payload: Some(payload),
                ack: None,
            });
        }

        let pending_flush = Arc::new(parking_lot::Mutex::new(PendingFlush {
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
        }));

        Self::spawn_background_worker(
            data_dir,
            max_persisted_tx_id,
            Arc::clone(&lazy_now_vt),
            flush_rx,
            Arc::clone(&transactor),
            Arc::clone(&world_view),
            Arc::clone(&pending_flush),
            backpressure_threshold,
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
            lazy_now_vt,
            pending_flush,
            flush_tx,
        })
    }

    /// Returns a lock-free immutable snapshot of the current [`WorldView`].
    pub fn world_view(&self) -> Arc<WorldView> {
        Arc::clone(&self.world_view.read())
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "background worker owns all storage handles and index instances"
    )]
    fn spawn_background_worker(
        data_dir: PathBuf,
        initial_flushed_tx_id: u64,
        lazy_now_vt: Arc<LazyNowVt>,
        mut flush_rx: mpsc::Receiver<WorkerCommand>,
        transactor: Arc<Mutex<Transactor>>,
        world_view: Arc<RwLock<Arc<WorldView>>>,
        pending_flush: Arc<parking_lot::Mutex<PendingFlush>>,
        backpressure_threshold: usize,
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
            let mut evicted_cutoffs: AHashMap<EntityId, u64> = AHashMap::new();

            let reap_retired = |retired: &mut RetiredManifestBatch| {
                retired.retain(|(old_manifest, old_meta, files)| {
                    if Arc::strong_count(old_manifest) == 1 && Arc::strong_count(old_meta) == 1 {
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
                let compacted_cached = CachedParquetFile::open(compacted_path.clone())?;

                let (
                    old_compacted_arc,
                    old_compacted_meta_arc,
                    old_volatile_arc,
                    old_volatile_meta_arc,
                ) = {
                    let mut writer = world_view.write();
                    let world_view_mut = Arc::make_mut(&mut *writer);

                    let old_compacted = Arc::clone(&world_view_mut.compacted_files);
                    let old_compacted_meta = Arc::clone(&world_view_mut.compacted_meta);
                    let old_volatile = Arc::clone(&world_view_mut.volatile_files);
                    let old_volatile_meta = Arc::clone(&world_view_mut.volatile_meta);

                    let mut next_volatile = old_volatile.as_ref().clone();
                    next_volatile.retain(|p| !prev_volatile.contains(p));
                    world_view_mut.volatile_files = Arc::new(next_volatile);

                    let mut next_volatile_meta = old_volatile_meta.as_ref().clone();
                    next_volatile_meta.retain(|c| !prev_volatile.contains(&c.path));
                    world_view_mut.volatile_meta = Arc::new(next_volatile_meta);

                    let mut next_compacted = old_compacted.as_ref().clone();
                    next_compacted.retain(|p| !prev_compacted.contains(p));
                    next_compacted.push(compacted_path.clone());
                    world_view_mut.compacted_files = Arc::new(next_compacted);

                    let mut next_compacted_meta = old_compacted_meta.as_ref().clone();
                    next_compacted_meta.retain(|c| !prev_compacted.contains(&c.path));
                    next_compacted_meta.push(compacted_cached);
                    world_view_mut.compacted_meta = Arc::new(next_compacted_meta);

                    (
                        old_compacted,
                        old_compacted_meta,
                        old_volatile,
                        old_volatile_meta,
                    )
                };

                let mut retired_batch = Vec::with_capacity(2);
                let retire_compacted: Vec<PathBuf> = prev_compacted
                    .into_iter()
                    .filter(|p| p != &compacted_path)
                    .collect();
                if !retire_compacted.is_empty() {
                    retired_batch.push((
                        old_compacted_arc,
                        old_compacted_meta_arc,
                        retire_compacted,
                    ));
                }
                if !prev_volatile.is_empty() {
                    retired_batch.push((old_volatile_arc, old_volatile_meta_arc, prev_volatile));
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

                        let schema_snap = Arc::clone(&world_view.read().schema);
                        let mut flushed_snaps = None;
                        let step_res: Result<()> = (|| {
                            let filtered_batch =
                                Self::filter_batch_by_evictions(&batch, &evicted_cutoffs)?;

                            if filtered_batch.num_rows() == 0 {
                                let loaded_vt = lazy_now_vt.get_or_load()?;
                                let mut writer = world_view.write();
                                let world_view_mut = Arc::make_mut(&mut *writer);
                                let ram_vec_mut = Arc::make_mut(&mut world_view_mut.ram_batches);
                                ram_vec_mut.retain(|(id, _)| !evict_tx_ids.contains(id));

                                if lazy_now_vt.is_placeholder(&world_view_mut.persisted_now_vt) {
                                    world_view_mut.persisted_now_vt = loaded_vt;
                                }
                                let next_overlay = Self::rebuild_ram_overlay(
                                    ram_vec_mut,
                                    &world_view_mut.schema,
                                    &world_view_mut.persisted_now_vt,
                                )?;
                                let remaining_dirty = Self::rebuild_dirty_entities(ram_vec_mut);
                                world_view_mut.ram_overlay = Arc::new(next_overlay);
                                world_view_mut.dirty_entities = Arc::new(remaining_dirty);
                                world_view_mut.csr_cache = RwLock::new(AHashMap::new());

                                return Ok(());
                            }

                            let base_now_vt = lazy_now_vt.get_or_load()?;
                            let mut next_now_vt = (*base_now_vt).clone();

                            Self::update_indexes_from_batch(
                                &mut eavt_index,
                                &mut aevt_index,
                                &mut avet_index,
                                &mut vaet_index,
                                &mut bitmap_store,
                                &mut next_now_vt.one,
                                &mut next_now_vt.many,
                                &schema_snap,
                                &filtered_batch,
                            )?;

                            // 1. Persist all Tier-1 quartet indexes + BitmapStore + NowVtTracker before Parquet
                            eavt_index.flush()?;
                            aevt_index.flush()?;
                            avet_index.flush()?;
                            vaet_index.flush()?;
                            bitmap_store.flush()?;
                            Self::persist_now_vt(&data_dir, &next_now_vt)?;

                            // 2. Atomically write Parquet part file & load cached metadata once
                            let file_path =
                                compactor.flush_to_parquet(filtered_batch, max_tx_id)?;
                            let volatile_cached = CachedParquetFile::open(file_path.clone())?;

                            let new_eavt_snap = Arc::new(eavt_index.snapshot());
                            let new_aevt_snap = Arc::new(aevt_index.snapshot());
                            let new_avet_snap = Arc::new(avet_index.snapshot());
                            let new_vaet_snap = Arc::new(vaet_index.snapshot());
                            let new_bitmap_snap = Arc::new(bitmap_store.snapshot());
                            let new_now_vt = Arc::new(next_now_vt);
                            lazy_now_vt.store(Arc::clone(&new_now_vt));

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

                                let vol_meta_mut = Arc::make_mut(&mut world_view_mut.volatile_meta);
                                vol_meta_mut.push(volatile_cached);

                                world_view_mut.ram_overlay = Arc::new(next_overlay);
                                world_view_mut.dirty_entities = Arc::new(remaining_dirty);
                                world_view_mut.persisted_now_vt = Arc::clone(&new_now_vt);

                                world_view_mut.eavt_index = Arc::clone(&new_eavt_snap);
                                world_view_mut.aevt_index = new_aevt_snap;
                                world_view_mut.avet_index = Arc::clone(&new_avet_snap);
                                world_view_mut.vaet_index = Arc::clone(&new_vaet_snap);
                                world_view_mut.bitmap_index = new_bitmap_snap;
                                world_view_mut.csr_cache = RwLock::new(AHashMap::new());
                            }

                            flushed_snaps =
                                Some((new_eavt_snap, new_avet_snap, new_vaet_snap, new_now_vt));
                            Ok(())
                        })();

                        if step_res.is_ok() {
                            last_flushed_tx_id = last_flushed_tx_id.max(max_tx_id);

                            let (cur_compacted, cur_volatile) = {
                                let view = world_view.read();
                                (
                                    Arc::clone(&view.compacted_files),
                                    Arc::clone(&view.volatile_files),
                                )
                            };
                            lazy_now_vt.update_fallback_manifests(
                                Arc::clone(&cur_compacted),
                                Arc::clone(&cur_volatile),
                            );

                            // 4. Refresh Transactor persisted snapshots/watermarks & checkpoint WAL
                            let mut tx_guard = transactor.lock().await;
                            tx_guard.update_unhydrated_manifests(cur_compacted, cur_volatile);
                            if let Some((eavt_s, avet_s, vaet_s, now_vt_s)) = flushed_snaps {
                                tx_guard.persisted_eavt = Some(eavt_s);
                                tx_guard.persisted_avet = Some(avet_s);
                                tx_guard.persisted_vaet = Some(vaet_s);
                                tx_guard.persisted_now_vt = Some(now_vt_s);
                            }
                            if let Err(e) = tx_guard.wal.checkpoint(max_tx_id) {
                                eprintln!(
                                    "Warning: WAL checkpoint failed at Tx {max_tx_id}: {e:?}"
                                );
                            }
                        } else if let Err(ref e) = step_res {
                            eprintln!(
                                "Error flushing Tx {max_tx_id}; retaining RAM batches: {e:?}"
                            );
                        }

                        if let Some(tx) = ack {
                            let _ = tx.send(step_res);
                        }

                        let volatile_count = world_view.read().volatile_files.len();
                        if volatile_count >= backpressure_threshold {
                            match run_compaction(
                                compactor.clone(),
                                Arc::clone(&world_view),
                                last_flushed_tx_id,
                                false,
                            )
                            .await
                            {
                                Ok(Some(retired_batch)) => {
                                    let (cur_compacted, cur_volatile) = {
                                        let view = world_view.read();
                                        (
                                            Arc::clone(&view.compacted_files),
                                            Arc::clone(&view.volatile_files),
                                        )
                                    };
                                    lazy_now_vt.update_fallback_manifests(
                                        Arc::clone(&cur_compacted),
                                        Arc::clone(&cur_volatile),
                                    );
                                    {
                                        let mut tx_guard = transactor.lock().await;
                                        tx_guard.update_unhydrated_manifests(
                                            cur_compacted,
                                            cur_volatile,
                                        );
                                    }
                                    retired_files.extend(retired_batch);
                                    reap_retired(&mut retired_files);
                                }
                                Ok(None) => {}
                                Err(e) => {
                                    eprintln!(
                                        "Background compaction failed for Tx {last_flushed_tx_id}: {e:?}"
                                    );
                                }
                            }
                        }
                    }
                    WorkerCommand::Compact { ack } => {
                        let res = match run_compaction(
                            compactor.clone(),
                            Arc::clone(&world_view),
                            last_flushed_tx_id,
                            true,
                        )
                        .await
                        {
                            Ok(Some(retired_batch)) => {
                                let (cur_compacted, cur_volatile) = {
                                    let view = world_view.read();
                                    (
                                        Arc::clone(&view.compacted_files),
                                        Arc::clone(&view.volatile_files),
                                    )
                                };
                                lazy_now_vt.update_fallback_manifests(
                                    Arc::clone(&cur_compacted),
                                    Arc::clone(&cur_volatile),
                                );
                                {
                                    let mut tx_guard = transactor.lock().await;
                                    tx_guard
                                        .update_unhydrated_manifests(cur_compacted, cur_volatile);
                                }
                                retired_files.extend(retired_batch);
                                reap_retired(&mut retired_files);
                                Ok(())
                            }
                            Ok(None) => Ok(()),
                            Err(e) => Err(e),
                        };
                        let _ = ack.send(res);
                    }
                    WorkerCommand::Evict { entity_id, ack } => {
                        let evict_res: Result<()> = async {
                            // Acquire Transactor lock first to serialize against all writers.
                            let mut tx_guard = transactor.lock().await;
                            if let Some(rx) = tx_guard.take_sync_rx() {
                                let _ = rx.await;
                            }

                            // Record eviction cutoff so any late in-flight FlushPayload from a
                            // pre-eviction transaction cannot resurrect `entity_id`.
                            let cutoff_tx_id = tx_guard.current_tx_id;
                            evicted_cutoffs
                                .entry(entity_id)
                                .and_modify(|c| *c = (*c).max(cutoff_tx_id))
                                .or_insert(cutoff_tx_id);

                            // 0. Flush any pending RAM batches that landed right before the lock,
                            //    filtering out evicted entities before touching disk.
                            if let Some(FlushPayload {
                                max_tx_id,
                                evict_tx_ids,
                                batch,
                            }) = Self::seal_pending_flush_from(&pending_flush)?
                            {
                                let filtered_batch =
                                    Self::filter_batch_by_evictions(&batch, &evicted_cutoffs)?;
                                let mut flushed_path = None;
                                let mut flushed_meta = None;
                                let mut next_now_vt_opt = None;

                                if filtered_batch.num_rows() > 0 {
                                    let schema_snap = tx_guard.schema.clone();
                                    let base_now_vt = lazy_now_vt.get_or_load()?;
                                    let mut next_now_vt = (*base_now_vt).clone();
                                    Self::update_indexes_from_batch(
                                        &mut eavt_index,
                                        &mut aevt_index,
                                        &mut avet_index,
                                        &mut vaet_index,
                                        &mut bitmap_store,
                                        &mut next_now_vt.one,
                                        &mut next_now_vt.many,
                                        &schema_snap,
                                        &filtered_batch,
                                    )?;
                                    eavt_index.flush()?;
                                    aevt_index.flush()?;
                                    avet_index.flush()?;
                                    vaet_index.flush()?;
                                    bitmap_store.flush()?;
                                    Self::persist_now_vt(&data_dir, &next_now_vt)?;

                                    let fp =
                                        compactor.flush_to_parquet(filtered_batch, max_tx_id)?;
                                    flushed_meta = Some(CachedParquetFile::open(fp.clone())?);
                                    flushed_path = Some(fp);
                                    let new_vt_arc = Arc::new(next_now_vt);
                                    lazy_now_vt.store(Arc::clone(&new_vt_arc));
                                    next_now_vt_opt = Some(new_vt_arc);
                                }

                                {
                                    let mut writer = world_view.write();
                                    let world_view_mut = Arc::make_mut(&mut *writer);
                                    let ram_vec_mut =
                                        Arc::make_mut(&mut world_view_mut.ram_batches);
                                    ram_vec_mut.retain(|(id, _)| !evict_tx_ids.contains(id));
                                    if let Some(fp) = flushed_path {
                                        let vol_mut =
                                            Arc::make_mut(&mut world_view_mut.volatile_files);
                                        vol_mut.push(fp);
                                    }
                                    if let Some(fm) = flushed_meta {
                                        let vol_meta_mut =
                                            Arc::make_mut(&mut world_view_mut.volatile_meta);
                                        vol_meta_mut.push(fm);
                                    }
                                    if let Some(ref new_vt) = next_now_vt_opt {
                                        world_view_mut.persisted_now_vt = Arc::clone(new_vt);
                                    }
                                    world_view_mut.csr_cache = RwLock::new(AHashMap::new());
                                }
                                last_flushed_tx_id = last_flushed_tx_id.max(max_tx_id);
                            }

                            // 1. WAL Scrub (atomic .tmp + sync_all + rename + background FD update)
                            tx_guard.wal.evict_entity(entity_id)?;

                            // 2. Transactor In-Memory Index Scrub (skip when unhydrated)
                            if tx_guard.is_hydrated() {
                                tx_guard.evict_entity(entity_id);
                            }

                            // 3. Single-Pass Physical Quartet B+Tree & BitmapStore Scrub
                            let incoming_one_pairs: Vec<(EntityId, AttributeId)> = {
                                let schema_snap = &tx_guard.schema;
                                vaet_index
                                    .snapshot()
                                    .get_all_reverse_refs(entity_id)?
                                    .into_iter()
                                    .filter(|&(a, src_e)| {
                                        src_e != entity_id
                                            && schema_snap.get_by_id(a).is_some_and(|attr| {
                                                attr.cardinality == Cardinality::One
                                            })
                                    })
                                    .map(|(a, src_e)| (src_e, a))
                                    .collect()
                            };

                            bitmap_store.evict_entity(entity_id)?;
                            eavt_index.evict_entity(data_dir.join("eavt.idx"), entity_id)?;
                            aevt_index.evict_entity(data_dir.join("aevt.idx"), entity_id)?;
                            avet_index.evict_entity(data_dir.join("avet.idx"), entity_id)?;
                            vaet_index.evict_entity(data_dir.join("vaet.idx"), entity_id)?;

                            // 4. Snapshot-Isolated Parquet & Retraction Sidecar Scrub
                            let (
                                cur_compacted,
                                cur_volatile,
                                cur_compacted_meta,
                                cur_volatile_meta,
                            ) = {
                                let view = world_view.read();
                                (
                                    view.compacted_files.as_ref().clone(),
                                    view.volatile_files.as_ref().clone(),
                                    view.compacted_meta.as_ref().clone(),
                                    view.volatile_meta.as_ref().clone(),
                                )
                            };

                            let mut next_compacted = Vec::with_capacity(cur_compacted.len());
                            let mut next_compacted_meta =
                                Vec::with_capacity(cur_compacted_meta.len());
                            let mut retired_compacted = Vec::new();
                            let mut compacted_changed = false;
                            for (idx, path) in cur_compacted.iter().enumerate() {
                                match evict_entity_from_parquet(path, entity_id)? {
                                    ParquetEvictOutcome::Unchanged => {
                                        next_compacted.push(path.clone());
                                        if let Some(cached) = cur_compacted_meta.get(idx)
                                            && cached.path == *path
                                        {
                                            next_compacted_meta.push(cached.clone());
                                        } else {
                                            next_compacted_meta
                                                .push(CachedParquetFile::open(path.clone())?);
                                        }
                                    }
                                    ParquetEvictOutcome::Replaced { new_path, .. } => {
                                        next_compacted_meta
                                            .push(CachedParquetFile::open(new_path.clone())?);
                                        next_compacted.push(new_path);
                                        retired_compacted.push(path.clone());
                                        compacted_changed = true;
                                    }
                                    ParquetEvictOutcome::Emptied => {
                                        retired_compacted.push(path.clone());
                                        compacted_changed = true;
                                    }
                                }
                            }

                            let mut next_volatile = Vec::with_capacity(cur_volatile.len());
                            let mut next_volatile_meta =
                                Vec::with_capacity(cur_volatile_meta.len());
                            let mut retired_volatile = Vec::new();
                            let mut volatile_changed = false;
                            for (idx, path) in cur_volatile.iter().enumerate() {
                                match evict_entity_from_parquet(path, entity_id)? {
                                    ParquetEvictOutcome::Unchanged => {
                                        next_volatile.push(path.clone());
                                        if let Some(cached) = cur_volatile_meta.get(idx)
                                            && cached.path == *path
                                        {
                                            next_volatile_meta.push(cached.clone());
                                        } else {
                                            next_volatile_meta
                                                .push(CachedParquetFile::open(path.clone())?);
                                        }
                                    }
                                    ParquetEvictOutcome::Replaced { new_path, .. } => {
                                        next_volatile_meta
                                            .push(CachedParquetFile::open(new_path.clone())?);
                                        next_volatile.push(new_path);
                                        retired_volatile.push(path.clone());
                                        volatile_changed = true;
                                    }
                                    ParquetEvictOutcome::Emptied => {
                                        retired_volatile.push(path.clone());
                                        volatile_changed = true;
                                    }
                                }
                            }

                            // 4B. Restore any surviving retroactive Now values for affected incoming
                            //     Cardinality::One references and re-hydrate `now_vt.idx`.
                            if !incoming_one_pairs.is_empty() {
                                let empty_many = AHashSet::new();
                                let mut restored_any = false;
                                for &(src_e, a) in &incoming_one_pairs {
                                    let value_type = tx_guard
                                        .schema
                                        .get_by_id(a)
                                        .map(|attr| attr.value_type.clone());
                                    let filter = crate::temporal::ScanFilter {
                                        entity_id: Some(src_e),
                                        attr_id: Some(a),
                                        ..Default::default()
                                    };
                                    let rows = crate::temporal::scan_temporal_cached(
                                        &next_compacted_meta,
                                        &next_volatile_meta,
                                        &[],
                                        &empty_many,
                                        &filter,
                                        value_type.as_ref(),
                                    )?;
                                    if let Some(row) = rows
                                        .into_iter()
                                        .rfind(|r| r.op && r.valid_from <= r.tx_time)
                                    {
                                        eavt_index.put_one(src_e, a, &row.v)?;
                                        aevt_index.put_one(a, src_e, &row.v)?;
                                        avet_index.put(a, &row.v, src_e, true)?;
                                        bitmap_store.put(a, &row.v, src_e, true)?;
                                        if let Value::Ref(target_r) = row.v {
                                            vaet_index.put(target_r, a, src_e, true)?;
                                        }
                                        restored_any = true;
                                    }
                                }
                                if restored_any {
                                    eavt_index.flush()?;
                                    aevt_index.flush()?;
                                    avet_index.flush()?;
                                    vaet_index.flush()?;
                                    bitmap_store.flush()?;
                                }
                            }

                            // 5. Atomically swap WorldView & Transactor snapshots and retire replaced files
                            let new_eavt_snap = Arc::new(eavt_index.snapshot());
                            let new_aevt_snap = Arc::new(aevt_index.snapshot());
                            let new_avet_snap = Arc::new(avet_index.snapshot());
                            let new_vaet_snap = Arc::new(vaet_index.snapshot());
                            let new_bitmap_snap = Arc::new(bitmap_store.snapshot());

                            let next_now_vt = if !incoming_one_pairs.is_empty()
                                || compacted_changed
                                || volatile_changed
                            {
                                Self::hydrate_now_vt_from_parquet(
                                    &next_compacted,
                                    &next_volatile,
                                    &tx_guard.schema,
                                    &new_eavt_snap,
                                )?
                            } else {
                                let base_now_vt = lazy_now_vt.get_or_load()?;
                                let ref_val_hash = hash_value(&Value::Ref(entity_id));
                                let mut vt_tracker = (*base_now_vt).clone();
                                vt_tracker.one.retain(|&(ent, _), _| ent != entity_id);
                                vt_tracker.many.retain(|&(ent, _, h), _| {
                                    ent != entity_id && h != ref_val_hash
                                });
                                vt_tracker
                            };
                            Self::persist_now_vt(&data_dir, &next_now_vt)?;
                            let new_now_vt = Arc::new(next_now_vt);
                            lazy_now_vt.store(Arc::clone(&new_now_vt));

                            let mut newly_retired = Vec::new();
                            let (final_compacted, final_volatile) = {
                                let mut writer = world_view.write();
                                let world_view_mut = Arc::make_mut(&mut *writer);

                                if compacted_changed {
                                    let old_compacted = Arc::clone(&world_view_mut.compacted_files);
                                    let old_compacted_meta =
                                        Arc::clone(&world_view_mut.compacted_meta);
                                    world_view_mut.compacted_files = Arc::new(next_compacted);
                                    world_view_mut.compacted_meta = Arc::new(next_compacted_meta);
                                    if !retired_compacted.is_empty() {
                                        newly_retired.push((
                                            old_compacted,
                                            old_compacted_meta,
                                            retired_compacted,
                                        ));
                                    }
                                }

                                if volatile_changed {
                                    let old_volatile = Arc::clone(&world_view_mut.volatile_files);
                                    let old_volatile_meta =
                                        Arc::clone(&world_view_mut.volatile_meta);
                                    world_view_mut.volatile_files = Arc::new(next_volatile);
                                    world_view_mut.volatile_meta = Arc::new(next_volatile_meta);
                                    if !retired_volatile.is_empty() {
                                        newly_retired.push((
                                            old_volatile,
                                            old_volatile_meta,
                                            retired_volatile,
                                        ));
                                    }
                                }

                                let ram_vec_mut = Arc::make_mut(&mut world_view_mut.ram_batches);
                                let mut scrubbed_ram = Vec::with_capacity(ram_vec_mut.len());
                                for (tx_id, batch) in ram_vec_mut.iter() {
                                    if *tx_id == 0 {
                                        scrubbed_ram.push((0, batch.clone()));
                                    } else {
                                        let filtered = Self::filter_batch_by_evictions(
                                            batch,
                                            &evicted_cutoffs,
                                        )?;
                                        if filtered.num_rows() > 0 {
                                            scrubbed_ram.push((*tx_id, filtered));
                                        }
                                    }
                                }
                                *ram_vec_mut = scrubbed_ram;

                                let next_overlay = Self::rebuild_ram_overlay(
                                    ram_vec_mut,
                                    &world_view_mut.schema,
                                    &new_now_vt,
                                )?;
                                let remaining_dirty = Self::rebuild_dirty_entities(ram_vec_mut);

                                world_view_mut.ram_overlay = Arc::new(next_overlay);
                                world_view_mut.dirty_entities = Arc::new(remaining_dirty);
                                world_view_mut.persisted_now_vt = Arc::clone(&new_now_vt);
                                world_view_mut.eavt_index = Arc::clone(&new_eavt_snap);
                                world_view_mut.aevt_index = new_aevt_snap;
                                world_view_mut.avet_index = Arc::clone(&new_avet_snap);
                                world_view_mut.vaet_index = Arc::clone(&new_vaet_snap);
                                world_view_mut.bitmap_index = new_bitmap_snap;
                                world_view_mut.csr_cache = RwLock::new(AHashMap::new());

                                (
                                    Arc::clone(&world_view_mut.compacted_files),
                                    Arc::clone(&world_view_mut.volatile_files),
                                )
                            };

                            lazy_now_vt.update_fallback_manifests(
                                Arc::clone(&final_compacted),
                                Arc::clone(&final_volatile),
                            );
                            tx_guard.update_unhydrated_manifests(final_compacted, final_volatile);

                            tx_guard.persisted_eavt = Some(new_eavt_snap);
                            tx_guard.persisted_avet = Some(new_avet_snap);
                            tx_guard.persisted_vaet = Some(new_vaet_snap);
                            tx_guard.persisted_now_vt = Some(new_now_vt);

                            retired_files.extend(newly_retired);
                            reap_retired(&mut retired_files);

                            Ok(())
                        }
                        .await;

                        let _ = ack.send(evict_res);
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

    #[allow(
        clippy::too_many_arguments,
        reason = "index update mutates all 4 quartet B+Trees, bitmap store, and watermarks"
    )]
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
    /// Executes an atomic transaction of concrete [`Fact`]s using the current system wall-clock time.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::TypeMismatch`], [`MesoError::UniqueConstraintViolation`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] if validation or
    /// persistence fails.
    pub async fn transact(&self, facts: Vec<Fact>) -> Result<TxReport> {
        self.execute(facts, None).await
    }

    /// Executes an atomic transaction of concrete [`Fact`]s at an explicit transaction timestamp `custom_now` (Unix microseconds).
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::TypeMismatch`], [`MesoError::UniqueConstraintViolation`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] if validation or
    /// persistence fails.
    pub async fn transact_at(&self, facts: Vec<Fact>, custom_now: i64) -> Result<TxReport> {
        self.execute(facts, Some(custom_now)).await
    }

    /// Executes an atomic transaction of expressive [`TxOp`]s supporting `TempId`s, lookup refs,
    /// `:db.unique/identity` upserts, CAS (including `None`), cascading `RetractEntity`, and `RetractRange`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::InvalidQuery`], [`MesoError::TypeMismatch`],
    /// [`MesoError::UniqueConstraintViolation`], [`MesoError::UndefinedAttribute`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] on failure.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let rt = tokio::runtime::Runtime::new()?;
    /// # rt.block_on(async {
    /// use mesodb_core::{Config, EntityRef, MesoDb, SchemaMap, TxOp, TxValue, Value};
    ///
    /// let dir = tempfile::tempdir()?;
    /// let db = MesoDb::open(dir.path().join("ops.db"), SchemaMap::new(), Config::embedded())?;
    /// let report = db.transact_ops(vec![TxOp::Add {
    ///     e: EntityRef::TempId("alice".into()),
    ///     ident: ":user/name".into(),
    ///     v: TxValue::Literal(Value::String("Alice".into())),
    ///     valid_time: None,
    /// }]).await?;
    /// assert!(report.tempids.contains_key("alice"));
    /// db.shutdown().await?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })
    /// # }
    /// ```
    pub async fn transact_ops(&self, ops: Vec<TxOp>) -> Result<TxReport> {
        self.execute_ops(ops, None).await
    }

    /// Executes an atomic transaction of expressive [`TxOp`]s at an explicit transaction timestamp `custom_now` (Unix microseconds).
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::InvalidQuery`], [`MesoError::TypeMismatch`],
    /// [`MesoError::UniqueConstraintViolation`], [`MesoError::UndefinedAttribute`],
    /// [`MesoError::Serialization`], [`MesoError::Io`], or [`MesoError::Arrow`] on failure.
    pub async fn transact_ops_at(&self, ops: Vec<TxOp>, custom_now: i64) -> Result<TxReport> {
        self.execute_ops(ops, Some(custom_now)).await
    }

    /// Parses and executes an atomic EDN transaction string.
    ///
    /// Supports tempids, lookup refs, nested entity maps, `[:db/cas]`, `[:db/retractEntity]`,
    /// and `[:db/retractRange]`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if `edn` is malformed, or any validation/persistence
    /// error returned by [`MesoDb::transact_ops`].
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let rt = tokio::runtime::Runtime::new()?;
    /// # rt.block_on(async {
    /// use mesodb_core::{Config, MesoDb, SchemaMap};
    ///
    /// let dir = tempfile::tempdir()?;
    /// let db = MesoDb::open(dir.path().join("edn.db"), SchemaMap::new(), Config::embedded())?;
    /// let report = db.transact_edn(r#"[{:db/id "bob" :user/name "Bob"}]"#).await?;
    /// assert_eq!(report.datoms_written, 1);
    /// db.shutdown().await?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })
    /// # }
    /// ```
    pub async fn transact_edn(&self, edn: &str) -> Result<TxReport> {
        let ops = parse_transaction_ops(edn)?;
        self.transact_ops(ops).await
    }

    /// Parses and executes an atomic EDN transaction string at an explicit transaction timestamp `custom_now` (Unix microseconds).
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if `edn` is malformed, or any validation/persistence
    /// error returned by [`MesoDb::transact_ops_at`].
    pub async fn transact_edn_at(&self, edn: &str, custom_now: i64) -> Result<TxReport> {
        let ops = parse_transaction_ops(edn)?;
        self.transact_ops_at(ops, custom_now).await
    }

    fn ensure_world_view_now_vt(&self) -> Result<()> {
        if !self
            .lazy_now_vt
            .is_placeholder(&self.world_view.read().persisted_now_vt)
        {
            return Ok(());
        }
        let vt = self.lazy_now_vt.get_or_load()?;
        let mut writer = self.world_view.write();
        if self.lazy_now_vt.is_placeholder(&writer.persisted_now_vt) {
            let world_view_mut = Arc::make_mut(&mut *writer);
            world_view_mut.persisted_now_vt = Arc::clone(&vt);
            Arc::make_mut(&mut world_view_mut.ram_overlay).set_shared_base_vt_if_absent(vt);
        }
        Ok(())
    }

    /// Creates a zero-IO speculative "what-if" fork against the current immutable [`WorldView`] snapshot.
    ///
    /// Does not write to the WAL, does not lock the transactor, and leaves live database state untouched.
    ///
    /// # Errors
    ///
    /// Returns any planning, type, uniqueness, or CAS validation error that would occur in a live transaction.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let rt = tokio::runtime::Runtime::new()?;
    /// # rt.block_on(async {
    /// use mesodb_core::{Config, EntityRef, MesoDb, SchemaMap, TxOp, TxValue, Value};
    ///
    /// let dir = tempfile::tempdir()?;
    /// let db = MesoDb::open(dir.path().join("spec.db"), SchemaMap::new(), Config::embedded())?;
    /// db.transact_edn(r#"[[:db/add 1 :user/name "Alice"]]"#).await?;
    ///
    /// let spec = db.with(vec![TxOp::Add {
    ///     e: EntityRef::Id(1),
    ///     ident: ":user/name".into(),
    ///     v: TxValue::Literal(Value::String("Alicia".into())),
    ///     valid_time: None,
    /// }])?;
    /// assert!(spec.query_edn("[:find ?n :where [1 :user/name ?n]]").await?.contains("Alicia"));
    /// assert!(db.query_edn("[:find ?n :where [1 :user/name ?n]]").await?.contains("Alice"));
    /// db.shutdown().await?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })
    /// # }
    /// ```
    pub fn with(&self, ops: Vec<TxOp>) -> Result<SpeculativeDb> {
        self.ensure_world_view_now_vt()?;
        let base_view = Arc::clone(&self.world_view.read());
        let now = base_view.next_speculative_timestamp();
        base_view.with_ops(ops, now)
    }

    /// Creates a zero-IO speculative fork against the current [`WorldView`] at an explicit transaction timestamp `custom_now`.
    ///
    /// # Errors
    ///
    /// Returns any planning, type, uniqueness, or CAS validation error that would occur in a live transaction.
    pub fn with_at(&self, ops: Vec<TxOp>, custom_now: i64) -> Result<SpeculativeDb> {
        self.ensure_world_view_now_vt()?;
        let base_view = Arc::clone(&self.world_view.read());
        base_view.with_ops(ops, custom_now)
    }

    /// Parses an EDN transaction string and evaluates it as a zero-IO speculative fork.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if `edn` is malformed, or any validation error from [`MesoDb::with`].
    pub fn with_edn(&self, edn: &str) -> Result<SpeculativeDb> {
        let ops = parse_transaction_ops(edn)?;
        self.with(ops)
    }

    /// Persists one or more schema attributes using the simplified [`AttributeDefinition`] format.
    ///
    /// Existing attributes with identical definitions are treated as idempotent no-ops and omitted
    /// from the returned net-new [`Attribute`] vector.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] if any attribute conflicts with an existing definition
    /// or another entry in `attributes`, or [`MesoError::Io`] / [`MesoError::Serialization`] if WAL
    /// persistence fails.
    pub async fn transact_schema(
        &self,
        attributes: Vec<AttributeDefinition>,
    ) -> Result<Vec<Arc<Attribute>>> {
        let specs = attributes.into_iter().map(AttributeSpec::from).collect();
        self.transact_schema_full(specs).await
    }

    /// Persists one or more fully configured [`AttributeSpec`] definitions (including `UniqueMode::Identity`, `is_component`, and `no_history`).
    ///
    /// Existing attributes with identical definitions (as well as duplicate identical entries in
    /// `attributes`) are treated as idempotent no-ops and omitted from the returned net-new
    /// [`Attribute`] vector. Validation is all-or-nothing across the entire batch.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::SchemaConflict`] if any attribute conflicts with an existing definition
    /// or another entry in `attributes`, or [`MesoError::Io`] / [`MesoError::Serialization`] if WAL
    /// persistence fails.
    pub async fn transact_schema_full(
        &self,
        attributes: Vec<AttributeSpec>,
    ) -> Result<Vec<Arc<Attribute>>> {
        let (added_attrs, sync_rx) = {
            let mut tx = self.transactor.lock().await;
            let added_attrs = tx.transact_schema_batch(attributes)?;

            let sync_rx = if added_attrs.is_empty() {
                None
            } else {
                let mut writer = self.world_view.write();
                let world_view_mut = Arc::make_mut(&mut *writer);
                world_view_mut.schema = Arc::new(tx.schema.clone());
                world_view_mut.timeline = Arc::new(tx.timeline.clone());
                world_view_mut.next_tx_id = tx.current_tx_id;
                tx.take_sync_rx()
            };

            (added_attrs, sync_rx)
        };

        if let Some(rx) = sync_rx {
            let _ = rx.await;
        }

        Ok(added_attrs)
    }

    async fn finish_write_tx(
        &self,
        report: TxReport,
        sync_rx: Option<tokio::sync::oneshot::Receiver<()>>,
        sealed_batches: Option<Vec<(u64, RecordBatch)>>,
    ) -> Result<TxReport> {
        // 1. Await the physical disk sync outside the Transactor lock
        if let Some(rx) = sync_rx {
            let _ = rx.await;
        }

        // 2. Coalesce and dispatch sealed batches outside the lock
        if let Some(batches) = sealed_batches {
            let payload = Self::seal_batches(batches)?;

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

    fn publish_committed_tx(
        &self,
        tx: &Transactor,
        prev_tx_id: u64,
        prev_next_entity_id: u64,
        report: &TxReport,
    ) -> Result<Option<Vec<(u64, RecordBatch)>>> {
        let mut sealed_batches = None;
        let state_changed = report.datoms_written > 0
            || tx.current_tx_id > prev_tx_id
            || tx.next_entity_id != prev_next_entity_id;

        if state_changed {
            let new_schema = Arc::new(tx.schema.clone());
            let new_timeline = Arc::new(tx.timeline.clone());

            {
                let mut writer = self.world_view.write();
                let world_view_mut = Arc::make_mut(&mut *writer);
                world_view_mut.schema = new_schema;
                world_view_mut.timeline = new_timeline;
                world_view_mut.next_tx_id = tx.current_tx_id;
                world_view_mut.next_entity_id = tx.next_entity_id;
                world_view_mut.last_tx_time = world_view_mut.last_tx_time.max(report.timestamp);

                if self
                    .lazy_now_vt
                    .is_placeholder(&world_view_mut.persisted_now_vt)
                {
                    let loaded_vt = match tx.persisted_now_vt {
                        Some(ref vt) => Arc::clone(vt),
                        None => self.lazy_now_vt.get_or_load()?,
                    };
                    world_view_mut.persisted_now_vt = loaded_vt;
                }

                if report.datoms_written > 0 {
                    let ram_vec_mut = Arc::make_mut(&mut world_view_mut.ram_batches);
                    ram_vec_mut.push((report.tx_id, report.batch.clone()));

                    let next_overlay = Self::rebuild_ram_overlay(
                        ram_vec_mut,
                        &world_view_mut.schema,
                        &world_view_mut.persisted_now_vt,
                    )?;
                    world_view_mut.ram_overlay = Arc::new(next_overlay);
                    world_view_mut.dirty_entities =
                        Arc::new(Self::rebuild_dirty_entities(ram_vec_mut));
                    world_view_mut.csr_cache = RwLock::new(AHashMap::new());
                }
            }

            if report.datoms_written > 0 {
                let batch_clone = report.batch.clone();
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
        }

        Ok(sealed_batches)
    }

    /// DRY helper that handles the lock, the transaction, and the lock-free `WorldView` pointer swap.
    async fn execute(&self, facts: Vec<Fact>, custom_now: Option<i64>) -> Result<TxReport> {
        let (report, sync_rx, sealed_batches) = {
            let mut tx = self.transactor.lock().await;
            let prev_tx_id = tx.current_tx_id;
            let prev_next_entity_id = tx.next_entity_id;
            let report = match custom_now {
                Some(t) => tx.transact_at(facts, t)?,
                None => tx.transact(facts)?,
            };
            let sealed_batches =
                self.publish_committed_tx(&tx, prev_tx_id, prev_next_entity_id, &report)?;
            (report, tx.take_sync_rx(), sealed_batches)
        };

        self.finish_write_tx(report, sync_rx, sealed_batches).await
    }

    async fn execute_ops(&self, ops: Vec<TxOp>, custom_now: Option<i64>) -> Result<TxReport> {
        let (report, sync_rx, sealed_batches) = {
            let mut tx = self.transactor.lock().await;
            let prev_tx_id = tx.current_tx_id;
            let prev_next_entity_id = tx.next_entity_id;
            let report = match custom_now {
                Some(t) => tx.transact_ops_at(ops, t)?,
                None => tx.transact_ops(ops)?,
            };
            let sealed_batches =
                self.publish_committed_tx(&tx, prev_tx_id, prev_next_entity_id, &report)?;
            (report, tx.take_sync_rx(), sealed_batches)
        };

        self.finish_write_tx(report, sync_rx, sealed_batches).await
    }

    // =====================================================================
    // STANDARD QUERY API PIPELINE
    // =====================================================================

    /// Executes a Datalog query against the latest [`WorldView`] and returns raw Arrow `RecordBatch`es.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::ParseError`], [`MesoError::InvalidQuery`], [`MesoError::PlanError`],
    /// [`MesoError::Arrow`], [`MesoError::Parquet`], or [`MesoError::Io`] on failure.
    pub async fn query(&self, query_str: &str) -> Result<Vec<RecordBatch>> {
        self.query_with_options(query_str, QueryOptions::default())
            .await
    }

    /// Executes a Datalog query with explicit [`QueryOptions`] (bitemporal coordinates, rules, inputs, and history mode).
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::ParseError`], [`MesoError::InvalidQuery`], [`MesoError::PlanError`],
    /// [`MesoError::Arrow`], [`MesoError::Parquet`], or [`MesoError::Io`] on failure.
    pub async fn query_with_options(
        &self,
        query_str: &str,
        options: QueryOptions,
    ) -> Result<Vec<RecordBatch>> {
        let view = Arc::clone(&self.world_view.read());
        execute_query_on_view(&view, query_str, options).await
    }

    /// Builds and formats the chosen logical and physical execution plan without executing scans.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::ParseError`], [`MesoError::InvalidQuery`], or [`MesoError::PlanError`]
    /// if the query or ruleset cannot be parsed or planned.
    pub fn explain(&self, query_str: &str, options: QueryOptions) -> Result<String> {
        let view = Arc::clone(&self.world_view.read());
        explain_query_on_view(&view, query_str, options)
    }

    /// Executes a Datalog query and materializes results as native Rust `HashMap<String, Value>` rows.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query`].
    pub async fn query_native(
        &self,
        query_str: &str,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.query(query_str).await?;
        formatter::to_native(&batches)
    }

    /// Executes a Datalog query with [`QueryOptions`] and materializes results as native Rust `HashMap<String, Value>` rows.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
    pub async fn query_native_with_options(
        &self,
        query_str: &str,
        options: QueryOptions,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.query_with_options(query_str, options).await?;
        formatter::to_native(&batches)
    }

    /// Executes a Datalog query and serializes results directly to a JSON string.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
    pub async fn query_json(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Json,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_json_string_for_query(&batches, &ast))
    }

    /// Executes a Datalog query with [`QueryOptions`] and serializes results directly to a JSON string.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
    pub async fn query_json_with_options(
        &self,
        query_str: &str,
        mut options: QueryOptions,
    ) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        options.format = OutputFormat::Json; // Enforce JSON for this pipeline
        let batches = self.query_with_options(query_str, options).await?;
        Ok(formatter::to_json_string_for_query(&batches, &ast))
    }

    /// Executes a Datalog query and serializes results directly to an EDN string.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let rt = tokio::runtime::Runtime::new()?;
    /// # rt.block_on(async {
    /// use mesodb_core::{Config, MesoDb, SchemaMap};
    ///
    /// let dir = tempfile::tempdir()?;
    /// let db = MesoDb::open(dir.path().join("q.db"), SchemaMap::new(), Config::embedded())?;
    /// db.transact_edn(r#"[[:db/add 1 :user/name "Alice"]]"#).await?;
    ///
    /// let edn = db.query_edn("[:find ?n . :where [1 :user/name ?n]]").await?;
    /// assert_eq!(edn, r#""Alice""#);
    /// db.shutdown().await?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })
    /// # }
    /// ```
    pub async fn query_edn(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Edn,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_edn_string_for_query(&batches, &ast))
    }

    /// Executes a Datalog query with [`QueryOptions`] and serializes results directly to an EDN string.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
    pub async fn query_edn_with_options(
        &self,
        query_str: &str,
        mut options: QueryOptions,
    ) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        options.format = OutputFormat::Edn; // Enforce EDN for this pipeline
        let batches = self.query_with_options(query_str, options).await?;
        Ok(formatter::to_edn_string_for_query(&batches, &ast))
    }

    // =====================================================================
    // HISTORY API PIPELINE
    // =====================================================================

    /// Executes a full-history Datalog query (returning both assertions and retractions) as Arrow `RecordBatch`es.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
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

    /// Executes a full-history Datalog query and materializes results as native Rust `HashMap<String, Value>` rows.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::history`].
    pub async fn history_native(
        &self,
        query_str: &str,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.history(query_str).await?;
        formatter::to_native(&batches)
    }

    /// Executes a full-history Datalog query and serializes results directly to a JSON string.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
    pub async fn history_json(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Json,
            history: true,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_json_string_for_query(&batches, &ast))
    }

    /// Executes a full-history Datalog query and serializes results directly to an EDN string.
    ///
    /// # Errors
    ///
    /// Returns any query parsing, planning, or execution error from [`MesoDb::query_with_options`].
    pub async fn history_edn(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Edn,
            history: true,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_edn_string_for_query(&batches, &ast))
    }

    /// Flushes all pending RAM batches to Parquet and updates all Tier-1 quartet `B+Tree` indexes and [`BitmapStore`].
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if the background worker has disconnected, or any
    /// [`MesoError::Io`] / [`MesoError::Parquet`] / [`MesoError::Arrow`] error encountered during flush.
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

    /// Flushes pending RAM batches and runs bitemporal compaction across volatile and compacted Parquet files.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if the background worker has disconnected, or any
    /// [`MesoError::Io`] / [`MesoError::Parquet`] / [`MesoError::Arrow`] error encountered during compaction.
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

    /// Flushes all pending data and cleanly terminates the background worker and WAL flusher.
    ///
    /// # Errors
    ///
    /// Returns any error encountered while flushing pending RAM batches prior to shutdown.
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
        let mut tx = self.transactor.lock().await;
        tx.wal.shutdown().await;
        Ok(())
    }

    fn seal_pending_flush(&self) -> Result<Option<FlushPayload>> {
        Self::seal_pending_flush_from(&self.pending_flush)
    }

    fn seal_pending_flush_from(
        pending_flush: &parking_lot::Mutex<PendingFlush>,
    ) -> Result<Option<FlushPayload>> {
        let batches = {
            let mut pending = pending_flush.lock();
            if pending.batches.is_empty() {
                return Ok(None);
            }
            pending.rows = 0;
            pending.bytes = 0;
            std::mem::take(&mut pending.batches)
        };

        Self::seal_batches(batches).map(Some)
    }

    fn filter_batch_by_evictions(
        batch: &RecordBatch,
        evicted_cutoffs: &AHashMap<EntityId, u64>,
    ) -> Result<RecordBatch> {
        if batch.num_rows() == 0 || evicted_cutoffs.is_empty() {
            return Ok(batch.clone());
        }
        let rows = crate::storage::decode_batch_rows(batch)?;
        let mut memtable = MemTable::new(rows.len());
        for row in rows {
            let e_evicted = evicted_cutoffs
                .get(&row.e)
                .is_some_and(|&cutoff| row.t < cutoff);
            let ref_evicted = match row.v {
                Value::Ref(r) => evicted_cutoffs
                    .get(&r)
                    .is_some_and(|&cutoff| row.t < cutoff),
                _ => false,
            };
            if !e_evicted && !ref_evicted {
                memtable.append(row.into_datom());
            }
        }
        memtable.finish()
    }

    /// Physically erases all traces of `entity_id` (and incoming references pointing to it) across every storage tier.
    ///
    /// Scrubs the WAL, in-memory [`Transactor`] validation indexes, Tier-1 quartet `B+Tree`s,
    /// [`BitmapStore`], `now_vt.idx`, and all Parquet files (including retraction sidecars).
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if the background worker has disconnected, or any
    /// [`MesoError::Io`] / [`MesoError::Parquet`] / [`MesoError::Arrow`] error encountered during scrubbing.
    ///
    /// # Examples
    ///
    /// ```
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let rt = tokio::runtime::Runtime::new()?;
    /// # rt.block_on(async {
    /// use mesodb_core::{Config, MesoDb, SchemaMap};
    ///
    /// let dir = tempfile::tempdir()?;
    /// let db = MesoDb::open(dir.path().join("evict.db"), SchemaMap::new(), Config::embedded())?;
    /// db.transact_edn(r#"[[:db/add 1 :user/name "Alice"]]"#).await?;
    /// db.evict(1).await?;
    ///
    /// let edn = db.query_edn("[:find ?n :where [1 :user/name ?n]]").await?;
    /// assert_eq!(edn, "[]");
    /// db.shutdown().await?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # })
    /// # }
    /// ```
    pub async fn evict(&self, entity_id: EntityId) -> Result<()> {
        self.flush().await?;
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        self.flush_tx
            .send(WorkerCommand::Evict {
                entity_id,
                ack: ack_tx,
            })
            .await
            .map_err(|_| MesoError::Serialization("Background worker disconnected".into()))?;

        ack_rx
            .await
            .map_err(|_| MesoError::Serialization("Background eviction aborted".into()))?
    }

    fn seal_batches(batches: Vec<(u64, RecordBatch)>) -> Result<FlushPayload> {
        let max_tx_id = batches.last().map_or(0, |(id, _)| *id);
        let evict_tx_ids: Vec<u64> = batches.iter().map(|(id, _)| *id).collect();
        let coalesced = if batches.len() == 1 {
            batches
                .into_iter()
                .next()
                .map(|(_, b)| b)
                .ok_or_else(|| MesoError::Serialization("Empty sealed batch list".into()))?
        } else {
            let schema = batches[0].1.schema();
            let raw_batches: Vec<RecordBatch> = batches.into_iter().map(|(_, b)| b).collect();
            arrow::compute::concat_batches(&schema, &raw_batches).map_err(MesoError::Arrow)?
        };

        Ok(FlushPayload {
            max_tx_id,
            evict_tx_ids,
            batch: coalesced,
        })
    }
}

/// Zero-IO speculative database fork produced by [`MesoDb::with`] or [`SpeculativeDb::with`].
///
/// Queries executed against a [`SpeculativeDb`] observe the speculative transaction layered over
/// the parent [`WorldView`] without affecting the live database or writing to disk.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let rt = tokio::runtime::Runtime::new()?;
/// # rt.block_on(async {
/// use mesodb_core::{Config, MesoDb, SchemaMap};
///
/// let dir = tempfile::tempdir()?;
/// let db = MesoDb::open(dir.path().join("fork.db"), SchemaMap::new(), Config::embedded())?;
/// let spec = db.with_edn(r#"[[:db/add 1 :user/name "Speculative"]]"#)?;
///
/// let edn = spec.query_edn("[:find ?n . :where [1 :user/name ?n]]").await?;
/// assert_eq!(edn, r#""Speculative""#);
/// db.shutdown().await?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # })
/// # }
/// ```
#[derive(Clone)]
pub struct SpeculativeDb {
    /// Immutable speculative [`WorldView`] containing the forked `RamOverlay` and `ram_batches`.
    pub view: Arc<WorldView>,
    /// Transaction report generated for the speculative transaction.
    pub tx_report: TxReport,
}

impl SpeculativeDb {
    /// Chains another zero-IO speculative transaction on top of this speculative snapshot.
    ///
    /// # Errors
    ///
    /// Returns any planning, type, uniqueness, or CAS validation error that would occur in a live transaction.
    pub fn with(&self, ops: Vec<TxOp>) -> Result<SpeculativeDb> {
        let now = self.view.next_speculative_timestamp();
        self.view.with_ops(ops, now)
    }

    /// Chains a zero-IO speculative transaction at an explicit transaction timestamp `custom_now` (Unix microseconds).
    ///
    /// # Errors
    ///
    /// Returns any planning, type, uniqueness, or CAS validation error that would occur in a live transaction.
    pub fn with_at(&self, ops: Vec<TxOp>, custom_now: i64) -> Result<SpeculativeDb> {
        self.view.with_ops(ops, custom_now)
    }

    /// Chains a zero-IO speculative EDN transaction on top of this speculative snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Serialization`] if `edn` is malformed, or any validation error from [`SpeculativeDb::with`].
    pub fn with_edn(&self, edn: &str) -> Result<SpeculativeDb> {
        let ops = parse_transaction_ops(edn)?;
        self.with(ops)
    }

    /// Executes a Datalog query against this speculative snapshot and returns Arrow `RecordBatch`es.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::ParseError`], [`MesoError::InvalidQuery`], [`MesoError::PlanError`],
    /// [`MesoError::Arrow`], [`MesoError::Parquet`], or [`MesoError::Io`] on failure.
    pub async fn query(&self, query_str: &str) -> Result<Vec<RecordBatch>> {
        self.query_with_options(query_str, QueryOptions::default())
            .await
    }

    /// Executes a Datalog query against this speculative snapshot with explicit [`QueryOptions`].
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::ParseError`], [`MesoError::InvalidQuery`], [`MesoError::PlanError`],
    /// [`MesoError::Arrow`], [`MesoError::Parquet`], or [`MesoError::Io`] on failure.
    pub async fn query_with_options(
        &self,
        query_str: &str,
        options: QueryOptions,
    ) -> Result<Vec<RecordBatch>> {
        execute_query_on_view(&self.view, query_str, options).await
    }

    /// Builds and formats the logical and physical execution plan against this speculative snapshot without executing scans.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::ParseError`], [`MesoError::InvalidQuery`], or [`MesoError::PlanError`]
    /// if the query or ruleset cannot be parsed or planned.
    pub fn explain(&self, query_str: &str, options: QueryOptions) -> Result<String> {
        explain_query_on_view(&self.view, query_str, options)
    }

    /// Executes a Datalog query against this speculative snapshot and returns native Rust `HashMap<String, Value>` rows.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query`].
    pub async fn query_native(
        &self,
        query_str: &str,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.query(query_str).await?;
        formatter::to_native(&batches)
    }

    /// Executes a Datalog query with [`QueryOptions`] against this speculative snapshot and returns native Rust rows.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
    pub async fn query_native_with_options(
        &self,
        query_str: &str,
        options: QueryOptions,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.query_with_options(query_str, options).await?;
        formatter::to_native(&batches)
    }

    /// Executes a Datalog query against this speculative snapshot and serializes results to JSON.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
    pub async fn query_json(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Json,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_json_string_for_query(&batches, &ast))
    }

    /// Executes a Datalog query with [`QueryOptions`] against this speculative snapshot and serializes results to JSON.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
    pub async fn query_json_with_options(
        &self,
        query_str: &str,
        mut options: QueryOptions,
    ) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        options.format = OutputFormat::Json;
        let batches = self.query_with_options(query_str, options).await?;
        Ok(formatter::to_json_string_for_query(&batches, &ast))
    }

    /// Executes a Datalog query against this speculative snapshot and serializes results to EDN.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
    pub async fn query_edn(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Edn,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_edn_string_for_query(&batches, &ast))
    }

    /// Executes a Datalog query with [`QueryOptions`] against this speculative snapshot and serializes results to EDN.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
    pub async fn query_edn_with_options(
        &self,
        query_str: &str,
        mut options: QueryOptions,
    ) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        options.format = OutputFormat::Edn;
        let batches = self.query_with_options(query_str, options).await?;
        Ok(formatter::to_edn_string_for_query(&batches, &ast))
    }

    /// Executes a full-history Datalog query against this speculative snapshot and returns Arrow `RecordBatch`es.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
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

    /// Executes a full-history Datalog query against this speculative snapshot and returns native Rust rows.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::history`].
    pub async fn history_native(
        &self,
        query_str: &str,
    ) -> Result<Vec<std::collections::HashMap<String, Value>>> {
        let batches = self.history(query_str).await?;
        formatter::to_native(&batches)
    }

    /// Executes a full-history Datalog query against this speculative snapshot and serializes results to JSON.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
    pub async fn history_json(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Json,
            history: true,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_json_string_for_query(&batches, &ast))
    }

    /// Executes a full-history Datalog query against this speculative snapshot and serializes results to EDN.
    ///
    /// # Errors
    ///
    /// Returns any error from [`SpeculativeDb::query_with_options`].
    pub async fn history_edn(&self, query_str: &str) -> Result<String> {
        let ast = parser::parse_query(query_str)?;
        let opts = QueryOptions {
            format: OutputFormat::Edn,
            history: true,
            ..Default::default()
        };
        let batches = self.query_with_options(query_str, opts).await?;
        Ok(formatter::to_edn_string_for_query(&batches, &ast))
    }
}

/// Immutable, point-in-time MVCC snapshot of all live RAM batches, persisted Parquet manifests,
/// Tier-1 covering `B+Tree` snapshots, bitmaps, and schema metadata.
pub struct WorldView {
    /// Unflushed in-memory transaction batches paired with their transaction IDs.
    pub ram_batches: Arc<Vec<(u64, RecordBatch)>>,
    /// Paths to compacted bitemporal Parquet files visible in this snapshot.
    pub compacted_files: Arc<Vec<PathBuf>>,
    /// Paths to uncompacted volatile Parquet part files visible in this snapshot.
    pub volatile_files: Arc<Vec<PathBuf>>,
    /// Pre-opened Parquet footer metadata cache for `compacted_files`.
    pub compacted_meta: Arc<Vec<CachedParquetFile>>,
    /// Pre-opened Parquet footer metadata cache for `volatile_files`.
    pub volatile_meta: Arc<Vec<CachedParquetFile>>,
    /// Root filesystem directory containing the database files.
    pub data_dir: PathBuf,
    /// Schema active at this snapshot.
    pub schema: Arc<SchemaMap>,
    /// Versioned schema timeline active at this snapshot.
    pub timeline: Arc<SchemaTimeline>,
    /// Immutable Tier-1 `EAVT` `B+Tree` snapshot.
    pub eavt_index: Arc<EavtSnapshot>,
    /// Immutable Tier-1 `AEVT` `B+Tree` snapshot.
    pub aevt_index: Arc<AevtSnapshot>,
    /// Immutable Tier-1 `AVET` `B+Tree` snapshot.
    pub avet_index: Arc<AvetSnapshot>,
    /// Immutable Tier-1 `VAET` `B+Tree` snapshot.
    pub vaet_index: Arc<VaetSnapshot>,
    /// Immutable Tier-1 [`BitmapSnapshot`] for value-to-entity bitmap lookups.
    pub bitmap_index: Arc<BitmapSnapshot>,
    /// In-memory `Now` index overlay merging uncommitted `ram_batches` over persisted snapshots.
    pub ram_overlay: Arc<RamOverlay>,
    /// Map of attribute IDs to entity IDs modified in `ram_batches`.
    pub dirty_entities: Arc<AHashMap<AttributeId, AHashSet<EntityId>>>,
    /// Persisted valid-time watermarks for `Now` index entries on disk.
    pub persisted_now_vt: Arc<NowVtTracker>,
    /// Next transaction ID that would be assigned after this snapshot.
    pub next_tx_id: u64,
    /// Next auto-allocated entity ID after this snapshot.
    pub next_entity_id: u64,
    /// Highest transaction timestamp observed in this snapshot (Unix microseconds).
    pub last_tx_time: i64,
    /// Whether JIT schema creation is enabled for speculative transactions forked from this view.
    pub allow_jit_schema: bool,
    /// Lazily populated cache of compressed sparse row ([`CsrGraph`]) adjacency indexes per attribute.
    pub csr_cache: RwLock<AHashMap<AttributeId, Arc<CsrGraph>>>,
}

impl Clone for WorldView {
    fn clone(&self) -> Self {
        Self {
            ram_batches: Arc::clone(&self.ram_batches),
            compacted_files: Arc::clone(&self.compacted_files),
            volatile_files: Arc::clone(&self.volatile_files),
            compacted_meta: Arc::clone(&self.compacted_meta),
            volatile_meta: Arc::clone(&self.volatile_meta),
            data_dir: self.data_dir.clone(),
            schema: Arc::clone(&self.schema),
            timeline: Arc::clone(&self.timeline),
            eavt_index: Arc::clone(&self.eavt_index),
            aevt_index: Arc::clone(&self.aevt_index),
            avet_index: Arc::clone(&self.avet_index),
            vaet_index: Arc::clone(&self.vaet_index),
            bitmap_index: Arc::clone(&self.bitmap_index),
            ram_overlay: Arc::clone(&self.ram_overlay),
            dirty_entities: Arc::clone(&self.dirty_entities),
            persisted_now_vt: Arc::clone(&self.persisted_now_vt),
            next_tx_id: self.next_tx_id,
            next_entity_id: self.next_entity_id,
            last_tx_time: self.last_tx_time,
            allow_jit_schema: self.allow_jit_schema,
            csr_cache: RwLock::new(AHashMap::new()),
        }
    }
}

impl WorldView {
    /// Returns a cached [`CsrGraph`] for attribute `a` if already built on this snapshot.
    #[inline]
    pub fn get_cached_csr(&self, a: AttributeId) -> Option<Arc<CsrGraph>> {
        self.csr_cache.read().get(&a).cloned()
    }

    /// Returns the cached [`CsrGraph`] for attribute `a`, building and caching it on first access.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if scanning the underlying indexes fails.
    pub fn get_or_build_csr(&self, a: AttributeId, is_many: bool) -> Result<Arc<CsrGraph>> {
        if let Some(cached) = self.csr_cache.read().get(&a) {
            return Ok(Arc::clone(cached));
        }
        let built = Arc::new(build_csr_from_view(self, a, is_many)?);
        let mut guard = self.csr_cache.write();
        Ok(Arc::clone(guard.entry(a).or_insert(built)))
    }

    #[inline]
    fn is_card_many(&self, a: AttributeId) -> bool {
        self.schema
            .get_by_id(a)
            .is_some_and(|attr| attr.cardinality == Cardinality::Many)
    }

    #[inline]
    fn next_speculative_timestamp(&self) -> i64 {
        current_unix_micros().max(self.last_tx_time.saturating_add(1))
    }

    fn effective_persisted_now_vt(&self) -> Result<Arc<NowVtTracker>> {
        if self.persisted_now_vt.one.is_empty()
            && self.persisted_now_vt.many.is_empty()
            && (!self.compacted_files.is_empty() || !self.volatile_files.is_empty())
        {
            return MesoDb::load_or_hydrate_now_vt(
                &self.data_dir,
                &self.compacted_files,
                &self.volatile_files,
                &self.schema,
                &self.eavt_index,
            )
            .map(Arc::new);
        }
        Ok(Arc::clone(&self.persisted_now_vt))
    }

    /// Applies `ops` purely in memory against `self` with zero WAL or disk I/O and returns a [`SpeculativeDb`].
    ///
    /// # Errors
    ///
    /// Returns any planning, type, uniqueness, CAS, or Arrow batch construction error.
    pub fn with_ops(&self, ops: Vec<TxOp>, now: i64) -> Result<SpeculativeDb> {
        let effective_now_vt = self.effective_persisted_now_vt()?;
        let reader = WorldViewTxReader::from_view(self, Arc::clone(&effective_now_vt))?;
        let ctx = TxPlanContext {
            allow_jit_schema: self.allow_jit_schema,
            tx_id: self.next_tx_id,
            now,
            start_next_entity_id: self.next_entity_id,
        };
        let planned = plan_ops(&reader, &self.schema, ctx, ops)?;

        let mut tx_memtable = MemTable::new(planned.datoms.len());
        for d in &planned.datoms {
            tx_memtable.append(d.clone());
        }
        let batch = tx_memtable.finish()?;

        let mut forked = self.clone();
        forked.persisted_now_vt = Arc::clone(&effective_now_vt);
        if !planned.new_jit_attrs.is_empty() {
            let mut next_schema = (*self.schema).clone();
            for attr in &planned.new_jit_attrs {
                next_schema.ingest_attribute((**attr).clone());
            }
            let mut next_timeline = (*self.timeline).clone();
            next_timeline.append_version(ctx.tx_id, now, next_schema.clone());
            forked.schema = Arc::new(next_schema);
            forked.timeline = Arc::new(next_timeline);
        }

        forked.next_entity_id = forked.next_entity_id.max(planned.next_entity_id);
        forked.last_tx_time = forked.last_tx_time.max(now);
        if !planned.datoms.is_empty() || !planned.new_jit_attrs.is_empty() {
            forked.next_tx_id = ctx.tx_id.saturating_add(1);
        }

        if !planned.datoms.is_empty() {
            let ram_vec_mut = Arc::make_mut(&mut forked.ram_batches);
            ram_vec_mut.push((ctx.tx_id, batch.clone()));

            let overlay_mut = Arc::make_mut(&mut forked.ram_overlay);
            overlay_mut.set_shared_base_vt_if_absent(effective_now_vt);
            overlay_mut.apply_batch(&batch, &forked.schema, now)?;

            let dirty_mut = Arc::make_mut(&mut forked.dirty_entities);
            for d in &planned.datoms {
                dirty_mut.entry(d.a).or_default().insert(d.e);
            }
        }

        let tx_report = TxReport {
            tx_id: ctx.tx_id,
            timestamp: now,
            datoms_written: planned.datoms.len(),
            batch,
            tempids: planned.tempids,
        };

        Ok(SpeculativeDb {
            view: Arc::new(forked),
            tx_report,
        })
    }

    /// Returns the live `Now` [`RoaringTreemap`] of entities holding `(a, v)`, merging persisted bitmaps with `ram_overlay`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `bitmap_index` fails.
    pub fn now_bitmap_for(
        &self,
        a: AttributeId,
        is_many: bool,
        v: &Value,
    ) -> Result<RoaringTreemap> {
        let mut treemap = self.bitmap_index.get(a, v)?.unwrap_or_default();
        if self.ram_overlay.aevt.is_empty() {
            return Ok(treemap);
        }

        if is_many {
            let h = hash_value(v);
            for (&(_, e, key_h), opt_val) in self
                .ram_overlay
                .aevt
                .range((a, 0, 0)..=(a, u64::MAX, u128::MAX))
            {
                if key_h == h {
                    match opt_val {
                        Some(val) if val == v => {
                            treemap.insert(e);
                        }
                        None => {
                            treemap.remove(e);
                        }
                        Some(_) => {}
                    }
                }
            }
        } else {
            if !treemap.is_empty() {
                if treemap.len() <= (self.ram_overlay.eavt.len() as u64) {
                    let to_remove: Vec<EntityId> = treemap
                        .iter()
                        .filter(|&e| {
                            self.ram_overlay
                                .eavt
                                .get(&(e, a, 0))
                                .is_some_and(|opt| opt.as_ref() != Some(v))
                        })
                        .collect();
                    for e in to_remove {
                        treemap.remove(e);
                    }
                } else {
                    for (&(_, e, _), opt_val) in self
                        .ram_overlay
                        .aevt
                        .range((a, 0, 0)..=(a, u64::MAX, u128::MAX))
                    {
                        if opt_val.as_ref() == Some(v) {
                            treemap.insert(e);
                        } else {
                            treemap.remove(e);
                        }
                    }
                    return Ok(treemap);
                }
            }

            let v_sort = encode_value_sort_key(v);
            let v_tie = hash_tie_u64(v);
            for (&(_, _, _, e), opt_val) in self
                .ram_overlay
                .avet
                .range((a, v_sort, v_tie, 0)..=(a, v_sort, v_tie, u64::MAX))
            {
                if opt_val.as_ref() == Some(v) {
                    treemap.insert(e);
                } else {
                    treemap.remove(e);
                }
            }
        }

        Ok(treemap)
    }

    /// Looks up the current `Now` value for a [`Cardinality::One`] `(e, a)` pair across `ram_overlay` and `eavt_index`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `eavt_index` fails.
    pub fn now_get_one(&self, e: EntityId, a: AttributeId) -> Result<Option<Value>> {
        if self.ram_overlay.eavt.is_empty() {
            return self.eavt_index.get_one(e, a);
        }
        match self.ram_overlay.eavt.get(&(e, a, 0)) {
            Some(Some(v)) => Ok(Some(v.clone())),
            Some(None) => Ok(None),
            None => self.eavt_index.get_one(e, a),
        }
    }

    /// Looks up all current `Now` values for a [`Cardinality::Many`] `(e, a)` pair across `ram_overlay` and `eavt_index`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `eavt_index` fails.
    pub fn now_get_many(&self, e: EntityId, a: AttributeId) -> Result<Vec<Value>> {
        if self.ram_overlay.eavt.is_empty() {
            return self.eavt_index.get_many(e, a);
        }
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

    /// Scans all current `Now` `(attribute, value)` pairs for entity `e` across `ram_overlay` and `eavt_index`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `eavt_index` fails.
    pub fn now_scan_entity(&self, e: EntityId) -> Result<Vec<(AttributeId, Value)>> {
        if self.ram_overlay.eavt.is_empty() {
            return self.eavt_index.scan_entity(e);
        }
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

    /// Scans all current `Now` `(entity, value)` pairs for attribute `a` over the inclusive entity range `start_e..=end_e`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `eavt_index` fails.
    pub fn now_range_scan_entities(
        &self,
        start_e: EntityId,
        end_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<(EntityId, Value)>> {
        if start_e > end_e {
            return Ok(Vec::new());
        }
        if self.ram_overlay.aevt.is_empty() {
            return self.eavt_index.range_scan_entities(start_e, end_e, a);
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

    /// Returns all sorted entity IDs currently holding exact `(a, v)` across `avet_index` and `ram_overlay`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `avet_index` fails.
    pub fn now_get_avet_exact(&self, a: AttributeId, v: &Value) -> Result<Vec<EntityId>> {
        let mut disk_vec = self.avet_index.get_exact(a, v)?;
        if self.ram_overlay.avet.is_empty() && self.ram_overlay.eavt.is_empty() {
            return Ok(disk_vec);
        }

        // Guard only disk-sourced Cardinality::One values shadowed in RAM.
        if !disk_vec.is_empty() && !self.is_card_many(a) && !self.ram_overlay.eavt.is_empty() {
            disk_vec.retain(|&e| match self.ram_overlay.eavt.get(&(e, a, 0)) {
                Some(Some(ram_v)) => ram_v == v,
                Some(None) => false,
                None => true,
            });
        }

        let v_sort = encode_value_sort_key(v);
        let v_tie = hash_tie_u64(v);
        let mut ram_iter = self
            .ram_overlay
            .avet
            .range((a, v_sort, v_tie, 0)..=(a, v_sort, v_tie, u64::MAX))
            .peekable();

        if ram_iter.peek().is_none() {
            return Ok(disk_vec);
        }

        let mut out = Vec::with_capacity(disk_vec.len());
        let mut di = 0usize;
        while di < disk_vec.len() {
            let de = disk_vec[di];
            if let Some(&(&(_, _, _, re), opt_v)) = ram_iter.peek() {
                let is_match = opt_v.as_ref() == Some(v);
                match de.cmp(&re) {
                    std::cmp::Ordering::Less => {
                        out.push(de);
                        di += 1;
                    }
                    std::cmp::Ordering::Equal => {
                        if is_match {
                            out.push(re);
                        }
                        di += 1;
                        ram_iter.next();
                    }
                    std::cmp::Ordering::Greater => {
                        if is_match {
                            out.push(re);
                        }
                        ram_iter.next();
                    }
                }
            } else {
                out.extend_from_slice(&disk_vec[di..]);
                return Ok(out);
            }
        }
        for (&(_, _, _, re), opt_v) in ram_iter {
            if opt_v.as_ref() == Some(v) {
                out.push(re);
            }
        }
        Ok(out)
    }

    /// Scans all current `Now` `(entity, value)` pairs for attribute `a` whose encoded sort keys fall in `v_min..=v_max`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `avet_index` fails.
    pub fn now_range_scan_avet(
        &self,
        a: AttributeId,
        v_min: u64,
        v_max: u64,
    ) -> Result<Vec<(EntityId, Value)>> {
        if v_min > v_max {
            return Ok(Vec::new());
        }
        if self.ram_overlay.avet.is_empty() && self.ram_overlay.eavt.is_empty() {
            return self.avet_index.range_scan_values(a, v_min, v_max);
        }

        let mut merged: BTreeMap<(u64, u64, EntityId), Value> = BTreeMap::new();
        for (e, v) in self.avet_index.range_scan_values(a, v_min, v_max)? {
            let v_sort = encode_value_sort_key(&v);
            let v_tie = hash_tie_u64(&v);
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

    /// Populates `out` with sorted source entity IDs referencing `target_e` via attribute `a`, merging `vaet_index` and `ram_overlay`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `vaet_index` fails.
    pub fn now_fill_reverse_refs(
        &self,
        target_e: EntityId,
        a: AttributeId,
        out: &mut Vec<EntityId>,
    ) -> Result<()> {
        out.clear();
        let mut disk_vec = self.vaet_index.get_reverse_refs(target_e, a)?;
        if self.ram_overlay.vaet.is_empty() && self.ram_overlay.eavt.is_empty() {
            if out.capacity() < disk_vec.len() {
                *out = disk_vec;
            } else {
                out.extend_from_slice(&disk_vec);
            }
            return Ok(());
        }

        // Guard only disk-sourced Cardinality::One values shadowed in RAM.
        if !disk_vec.is_empty() && !self.is_card_many(a) && !self.ram_overlay.eavt.is_empty() {
            disk_vec.retain(
                |&source_e| match self.ram_overlay.eavt.get(&(source_e, a, 0)) {
                    Some(Some(Value::Ref(curr_target))) => *curr_target == target_e,
                    Some(_) => false,
                    None => true,
                },
            );
        }

        let mut ram_iter = self
            .ram_overlay
            .vaet
            .range((target_e, a, 0)..=(target_e, a, u64::MAX))
            .peekable();

        if ram_iter.peek().is_none() {
            if out.capacity() < disk_vec.len() {
                *out = disk_vec;
            } else {
                out.extend_from_slice(&disk_vec);
            }
            return Ok(());
        }

        let mut di = 0usize;
        while di < disk_vec.len() {
            let de = disk_vec[di];
            if let Some(&(&(_, _, re), &is_live)) = ram_iter.peek() {
                match de.cmp(&re) {
                    std::cmp::Ordering::Less => {
                        out.push(de);
                        di += 1;
                    }
                    std::cmp::Ordering::Equal => {
                        if is_live {
                            out.push(re);
                        }
                        di += 1;
                        ram_iter.next();
                    }
                    std::cmp::Ordering::Greater => {
                        if is_live {
                            out.push(re);
                        }
                        ram_iter.next();
                    }
                }
            } else {
                out.extend_from_slice(&disk_vec[di..]);
                return Ok(());
            }
        }
        for (&(_, _, re), &is_live) in ram_iter {
            if is_live {
                out.push(re);
            }
        }
        Ok(())
    }

    /// Returns sorted source entity IDs referencing `target_e` via attribute `a`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `vaet_index` fails.
    pub fn now_get_reverse_refs(
        &self,
        target_e: EntityId,
        a: AttributeId,
    ) -> Result<Vec<EntityId>> {
        let mut out = Vec::new();
        self.now_fill_reverse_refs(target_e, a, &mut out)?;
        Ok(out)
    }

    /// Returns all `(source_e, attr_id)` incoming references pointing to `target_e`,
    /// merged across persisted `vaet_index` and live `ram_overlay`.
    ///
    /// # Errors
    ///
    /// Returns [`MesoError::Io`] or [`MesoError::CorruptedData`] if reading `vaet_index` fails.
    pub fn now_get_all_reverse_refs(
        &self,
        target_e: EntityId,
    ) -> Result<Vec<(EntityId, AttributeId)>> {
        let mut sources: BTreeSet<(EntityId, AttributeId)> = self
            .vaet_index
            .get_all_reverse_refs(target_e)?
            .into_iter()
            .map(|(a, src_e)| (src_e, a))
            .collect();

        for (&(_, a, source_e), &is_live) in self
            .ram_overlay
            .vaet
            .range((target_e, 0, 0)..=(target_e, u32::MAX, u64::MAX))
        {
            if is_live {
                sources.insert((source_e, a));
            } else {
                sources.remove(&(source_e, a));
            }
        }

        if !self.ram_overlay.eavt.is_empty() {
            sources.retain(|&(source_e, a)| {
                if self.is_card_many(a) {
                    true
                } else {
                    match self.ram_overlay.eavt.get(&(source_e, a, 0)) {
                        Some(Some(Value::Ref(curr_target))) => *curr_target == target_e,
                        Some(_) => false,
                        None => true,
                    }
                }
            });
        }

        Ok(sources.into_iter().collect())
    }
}

/// Output serialization format requested for query execution and Pull rendering.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum OutputFormat {
    /// Raw Apache Arrow `RecordBatch`es.
    #[default]
    Arrow,
    /// Extensible Data Notation (EDN) string output.
    Edn,
    /// Tabular text output.
    Tabular,
    /// JSON string output.
    Json,
}

/// External `:in` parameter binding supplied to a Datalog query via [`QueryOptions::inputs`].
#[derive(Clone)]
pub enum QueryInput {
    /// Single scalar value bound to `?var`.
    Scalar(Value),
    /// Collection of values bound to `[?var ...]`.
    Collection(Vec<Value>),
    /// Fixed-arity tuple bound to `[?a ?b]`.
    Tuple(Vec<Value>),
    /// Relation (table of rows) bound to `[[?a ?b] ...]`.
    Relation(Vec<Vec<Value>>),
    /// Datalog ruleset source string bound to `%`.
    Rules(String),
    /// Additional [`WorldView`] database source bound to `$db` for multi-database queries.
    Database(Arc<WorldView>),
}

impl std::fmt::Debug for QueryInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryInput::Scalar(v) => f.debug_tuple("Scalar").field(v).finish(),
            QueryInput::Collection(vs) => f.debug_tuple("Collection").field(vs).finish(),
            QueryInput::Tuple(vs) => f.debug_tuple("Tuple").field(vs).finish(),
            QueryInput::Relation(rows) => f.debug_tuple("Relation").field(rows).finish(),
            QueryInput::Rules(s) => f.debug_tuple("Rules").field(s).finish(),
            QueryInput::Database(view) => f
                .debug_tuple("Database")
                .field(&format!("WorldView(next_tx_id={})", view.next_tx_id))
                .finish(),
        }
    }
}

impl PartialEq for QueryInput {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (QueryInput::Scalar(a), QueryInput::Scalar(b)) => a == b,
            (QueryInput::Collection(a), QueryInput::Collection(b))
            | (QueryInput::Tuple(a), QueryInput::Tuple(b)) => a == b,
            (QueryInput::Relation(a), QueryInput::Relation(b)) => a == b,
            (QueryInput::Rules(a), QueryInput::Rules(b)) => a == b,
            (QueryInput::Database(a), QueryInput::Database(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

/// Execution options controlling bitemporal time-travel coordinates, rules, external inputs, and output formatting.
#[derive(Debug, Default, Clone)]
pub struct QueryOptions {
    /// Valid-time coordinate in Unix microseconds (`None` queries the current `Now` state).
    pub as_of: Option<i64>,
    /// Transaction-ID coordinate for 2D bitemporal time travel.
    pub as_of_tx: Option<u64>,
    /// Transaction-timestamp coordinate (Unix microseconds) for 2D bitemporal time travel.
    pub as_of_tx_time: Option<i64>,
    /// Target output representation for Pull and formatted query pipelines.
    pub format: OutputFormat,
    /// Optional Datalog ruleset string made available to rule invocations.
    pub rules: Option<String>,
    /// When `true`, scans complete bitemporal history (both assertions and retractions).
    pub history: bool,
    /// Positional `:in` parameter bindings matching the query's `:in` clause.
    pub inputs: Vec<QueryInput>,
}

/// Simplified attribute schema definition accepted by [`MesoDb::transact_schema`].
#[derive(Debug, Clone)]
pub struct AttributeDefinition {
    /// Namespaced keyword identifier (e.g., `":user/name"`).
    pub ident: String,
    /// Declared [`ValueType`].
    pub value_type: ValueType,
    /// When `true`, maps to [`UniqueMode::Value`].
    pub is_unique: bool,
    /// Single-valued (`One`) or multi-valued (`Many`) cardinality.
    pub cardinality: Cardinality,
}

/// Full builder-friendly attribute schema specification accepted by [`MesoDb::transact_schema_full`].
#[derive(Debug, Clone)]
pub struct AttributeSpec {
    /// Namespaced keyword identifier (e.g., `":user/email"`).
    pub ident: String,
    /// Declared [`ValueType`].
    pub value_type: ValueType,
    /// Uniqueness mode (`None`, `Value`, or `Identity`).
    pub unique: UniqueMode,
    /// Single-valued (`One`) or multi-valued (`Many`) cardinality.
    pub cardinality: Cardinality,
    /// Whether this `Ref` attribute owns child component entities.
    pub is_component: bool,
    /// Whether historical versions of this attribute may be omitted during compaction.
    pub no_history: bool,
}

impl AttributeSpec {
    /// Creates a new [`AttributeSpec`] with [`Cardinality::One`], [`UniqueMode::None`], `is_component = false`, and `no_history = false`.
    pub fn new(ident: impl Into<String>, value_type: ValueType) -> Self {
        Self {
            ident: ident.into(),
            value_type,
            unique: UniqueMode::None,
            cardinality: Cardinality::One,
            is_component: false,
            no_history: false,
        }
    }

    /// Sets the [`UniqueMode`] constraint for this attribute specification.
    #[must_use]
    pub fn unique(mut self, unique: UniqueMode) -> Self {
        self.unique = unique;
        self
    }

    /// Sets the [`Cardinality`] for this attribute specification.
    #[must_use]
    pub fn cardinality(mut self, cardinality: Cardinality) -> Self {
        self.cardinality = cardinality;
        self
    }

    /// Marks whether this [`ValueType::Ref`] attribute owns child component entities.
    #[must_use]
    pub fn is_component(mut self, is_component: bool) -> Self {
        self.is_component = is_component;
        self
    }

    /// Marks whether historical versions of this attribute may be omitted during compaction.
    #[must_use]
    pub fn no_history(mut self, no_history: bool) -> Self {
        self.no_history = no_history;
        self
    }
}

impl From<AttributeDefinition> for AttributeSpec {
    fn from(def: AttributeDefinition) -> Self {
        Self {
            ident: def.ident,
            value_type: def.value_type,
            unique: if def.is_unique {
                UniqueMode::Value
            } else {
                UniqueMode::None
            },
            cardinality: def.cardinality,
            is_component: false,
            no_history: false,
        }
    }
}
