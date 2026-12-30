// mesodb-core/src/planner.rs

//! Cost-based Datalog query planner, multi-tier fast-path dispatcher, and semi-naive rule engine.
//!
//! `QueryPlanner::execute_sync` evaluates a cascade of zero-`Relation` fast paths before
//! falling back to general cardinality-driven clause scheduling:
//! 1. Now-mode unboxed aggregate scan (`AEVT` + `RamOverlay` streaming merge).
//! 2. Now-mode sorted `AEVT` merge-join group-by (2-attribute same-entity and 3-attribute FK star joins).
//! 3. Now-mode MVCC-exact `RoaringTreemap` bitmap conjunction and direct Arrow projection.
//! 4. Now-mode 1-hop `Ref` star-join via cached `CsrGraph`.
//! 5. Now-mode pure WCOJ Leapfrog Triejoin (`wcoj`).
//! 6. Direct `RankCsr` 1+-hop transitive-closure BFS for binary `Ref` recursive rules.
//! 7. Vectorized 1D point-in-time `as_of` Parquet aggregation (`temporal::aggregate_as_of_1d`).
//! 8. Direct columnar `history` audit streaming (`temporal::stream_history_columns`).
//! 9. General greedy clause optimizer with residual WCOJ and Tarjan-stratified semi-naive rules.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Write as _,
    sync::Arc,
    time::{Duration, Instant},
};

use ahash::{AHashMap, AHashSet};
use arrow::{
    array::{
        ArrayRef, BinaryBuilder, BooleanBuilder, FixedSizeBinaryBuilder, Float64Builder,
        Int64Array, Int64Builder, StringBuilder, TimestampMicrosecondBuilder, UInt64Array,
        UInt64Builder,
    },
    datatypes::{DataType, Field, Schema, TimeUnit},
    record_batch::RecordBatch,
};
use roaring::RoaringTreemap;

use crate::{
    ast::{
        Binding, FindReturnShape, FindSpec, InSpec, Query, ReturnKeys, RuleDef, RuleSet, Term,
        WhereClause,
    },
    bitmap::hash_value,
    btree::BTreeRangeCursor,
    db::{OutputFormat, QueryInput, WorldView},
    error::MesoError,
    executor::{
        AggKind, JoinScalar, ProjectedColumns, ProjectedOutput, Relation, VarId, VarInterner,
        anti_join_with_deadline, check_deadline, columns_to_record_batches, compare_values_pred,
        eval_function_clause, hash_join_with_deadline, project_query_columns,
        union_relations_dedup, value_as_entity_id, values_join_equal, values_pred_equal,
        values_to_arrow_column,
    },
    page::{
        AevtKey, CellValue, EavtKey, INLINE_LEN_OVERFLOW, INLINE_SSO_CAP, TAG_BOOL, TAG_BYTES,
        TAG_DECIMAL, TAG_FLOAT64, TAG_INT64, TAG_KEYWORD, TAG_REF, TAG_STRING, TAG_TIMESTAMP,
        TAG_UUID, encode_value_sort_key,
    },
    schema::{Attribute, Cardinality, SchemaMap, ValueType},
    temporal::{
        self, AggTarget, FastAggKind, HistoryColSpec, HistoryStreamRequest, SCAN_BATCH_SIZE,
        ScanFilter, UnboxedAggSlot, UnboxedUngroupedAgg, fast_agg_supported_for_type,
        fast_dedup_supported_for_type,
    },
    types::{
        AttributeId, EntityId, Value, canonicalize_f64, decode_decimal_bytes, encode_decimal_bytes,
    },
};

#[cfg(test)]
#[path = "tests/planner_tests.rs"]
mod tests;

/// Maximum semi-naive fixed-point iterations permitted per recursive rule stratum before aborting.
pub const MAX_RULE_ITERATIONS: usize = 10_000;
const INDEX_PROBE_ROW_THRESHOLD: usize = 4_096;
const CSR_BUILD_SEED_THRESHOLD: u64 = 4_096;
const MAX_SEEDED_TC_FRONTIER: usize = 64;

#[derive(Clone)]
struct LinearTransitivePlan {
    rule_name: String,
    base_def: RuleDef,
    all_defs: Vec<RuleDef>,
    tc_spec: Option<TransitiveClosureSpec>,
    arg0_is_ref: bool,
    arg1_is_ref: bool,
}

type RuleRows = Vec<Vec<Value>>;
type SharedRuleRows = Arc<RuleRows>;
type CachedRuleRows = Arc<parking_lot::Mutex<Option<SharedRuleRows>>>;

#[derive(Clone)]
enum RuleEvalPlan {
    Materialized(SharedRuleRows),
    DemandNonRecursive {
        defs: Vec<RuleDef>,
        ref_args: Vec<bool>,
    },
    DemandLinearTransitive(Box<LinearTransitivePlan>),
}

/// Materialized or demand-evaluated fixed-arity tuple table for a Datalog rule.
#[derive(Clone)]
struct CompiledRuleTable {
    arity: usize,
    plan: RuleEvalPlan,
    cached_full: CachedRuleRows,
}

impl CompiledRuleTable {
    fn materialized(arity: usize, rows: RuleRows) -> Self {
        let arc = Arc::new(rows);
        Self {
            arity,
            plan: RuleEvalPlan::Materialized(Arc::clone(&arc)),
            cached_full: Arc::new(parking_lot::Mutex::new(Some(arc))),
        }
    }

    fn demand(arity: usize, plan: RuleEvalPlan) -> Self {
        Self {
            arity,
            plan,
            cached_full: Arc::new(parking_lot::Mutex::new(None)),
        }
    }

    fn materialized_rows(&self) -> Option<SharedRuleRows> {
        if let RuleEvalPlan::Materialized(ref arc) = self.plan {
            return Some(Arc::clone(arc));
        }
        self.cached_full.lock().as_ref().cloned()
    }
}

fn rows_to_relation(
    rows: &[Vec<Value>],
    vars: &[VarId],
    col_map: &[usize],
    row_filter: &[(usize, Value)],
    dup_checks: &[(usize, usize)],
) -> Relation {
    let mut out = Relation::with_capacity(vars.to_vec(), rows.len());
    let mut buf = Vec::with_capacity(vars.len());

    'row_loop: for tuple in rows {
        for &(col_i, ref expected) in row_filter {
            if !values_join_equal(&tuple[col_i], expected) {
                continue 'row_loop;
            }
        }
        for &(c1, c2) in dup_checks {
            if !values_join_equal(&tuple[c1], &tuple[c2]) {
                continue 'row_loop;
            }
        }
        buf.clear();
        for &ci in col_map {
            buf.push(tuple[ci].clone());
        }
        out.push_row_slice(&buf);
    }
    out
}

type RuleStore = AHashMap<String, CompiledRuleTable>;

#[derive(Clone, Debug)]
struct RangeBound {
    op: &'static str, // ">", ">=", "<", "<="
    val: Value,
}

#[derive(Clone)]
enum ViewHandle<'a> {
    Borrowed(&'a WorldView),
    Owned(Arc<WorldView>),
}

impl ViewHandle<'_> {
    #[inline]
    fn as_ref(&self) -> &WorldView {
        match self {
            ViewHandle::Borrowed(v) => v,
            ViewHandle::Owned(arc) => arc.as_ref(),
        }
    }

    fn to_arc(&self) -> Arc<WorldView> {
        match self {
            ViewHandle::Borrowed(v) => Arc::new((*v).clone()),
            ViewHandle::Owned(arc) => Arc::clone(arc),
        }
    }
}

/// Per-datasource execution state pairing a `WorldView`, resolved temporal schema, and `Cardinality::Many` set.
struct DbSourceCtx<'a> {
    view: ViewHandle<'a>,
    active_schema: Arc<SchemaMap>,
    many_attrs: AHashSet<AttributeId>,
}

impl<'a> DbSourceCtx<'a> {
    fn from_view(
        view: ViewHandle<'a>,
        as_of: Option<i64>,
        as_of_tx: Option<u64>,
        as_of_tx_time: Option<i64>,
        use_now_indexes: bool,
    ) -> Self {
        let active_schema =
            resolve_active_schema_for_view(view.as_ref(), as_of, as_of_tx, as_of_tx_time);
        let many_attrs = if use_now_indexes {
            AHashSet::new()
        } else {
            view.as_ref()
                .schema
                .many_attribute_ids()
                .into_iter()
                .collect()
        };
        Self {
            view,
            active_schema,
            many_attrs,
        }
    }

    #[inline]
    fn view(&self) -> &WorldView {
        self.view.as_ref()
    }
}

/// Named database-source registry (`$`, `$1`, etc.) bound from `:in` for a query execution.
struct DbEnv<'a> {
    default_name: String,
    sources: AHashMap<String, DbSourceCtx<'a>>,
}

impl<'a> DbEnv<'a> {
    fn get(&self, src: Option<&str>) -> Result<&DbSourceCtx<'a>, MesoError> {
        let name = src.unwrap_or(self.default_name.as_str());
        self.sources
            .get(name)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown database source: {name}")))
    }

    fn default_ctx(&self) -> Result<&DbSourceCtx<'a>, MesoError> {
        self.get(None)
    }
}

struct ExecCtx<'a> {
    db_env: DbEnv<'a>,
    use_now_indexes: bool,
    ruleset: Option<RuleSet>,
    deadline: Option<Instant>,
}

fn resolve_active_schema_for_view(
    view: &WorldView,
    as_of: Option<i64>,
    as_of_tx: Option<u64>,
    as_of_tx_time: Option<i64>,
) -> Arc<SchemaMap> {
    if let Some(t) = as_of {
        let tx = view.timeline.tx_for_timestamp(t);
        if view.timeline.latest_tx() > 0 {
            return view.timeline.get_schema_at(tx);
        }
    } else if let Some(tx) = as_of_tx
        && view.timeline.latest_tx() > 0
    {
        return view.timeline.get_schema_at(tx);
    } else if let Some(tt) = as_of_tx_time {
        let tx = view.timeline.tx_for_timestamp(tt);
        if view.timeline.latest_tx() > 0 {
            return view.timeline.get_schema_at(tx);
        }
    }
    Arc::clone(&view.schema)
}

/// Executes parsed Datalog `Query` plans against a `WorldView` snapshot and optional `:in` inputs.
pub struct QueryPlanner<'a> {
    pub view: &'a WorldView,
    pub format: OutputFormat,
    pub as_of: Option<i64>,
    pub as_of_tx: Option<u64>,
    pub as_of_tx_time: Option<i64>,
    pub history: bool,
    pub ruleset: Option<RuleSet>,
    pub inputs: &'a [QueryInput],
}

type PreparedSinglePatternAgg = (Arc<Attribute>, Vec<String>, UnboxedUngroupedAgg);

impl<'a> QueryPlanner<'a> {
    /// Creates a `QueryPlanner` for a `WorldView` with optional temporal cutoffs, history mode, ruleset, and inputs.
    pub fn new(
        view: &'a WorldView,
        format: OutputFormat,
        as_of: Option<i64>,
        as_of_tx: Option<u64>,
        history: bool,
        ruleset: Option<RuleSet>,
        inputs: &'a [QueryInput],
    ) -> Self {
        Self {
            view,
            format,
            as_of,
            as_of_tx,
            as_of_tx_time: None,
            history,
            ruleset,
            inputs,
        }
    }

    /// Sets an optional 2D transaction wall-clock cutoff (`as_of_tx_time`, epoch microseconds).
    #[must_use]
    pub fn with_as_of_tx_time(mut self, as_of_tx_time: Option<i64>) -> Self {
        self.as_of_tx_time = as_of_tx_time;
        self
    }

    /// Executes `query` asynchronously (delegating to `execute_sync`) and returns Arrow `RecordBatch` results.
    #[allow(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "async signature preserved for public QueryPlanner::execute API"
    )]
    pub async fn execute(&self, query: &Query) -> Result<Vec<RecordBatch>, MesoError> {
        self.execute_sync(query)
    }

    /// Executes `query` synchronously, dispatching to the highest-priority eligible fast path before general planning.
    pub fn execute_sync(&self, query: &Query) -> Result<Vec<RecordBatch>, MesoError> {
        let deadline = compute_deadline(None, query.timeout_ms)?;

        // Check Now-mode fast paths first
        // (only valid when no `:in` / inputs / ruleset exist, so `$` is always `self.view`)
        let use_now_fast = !self.history
            && self.as_of.is_none()
            && self.as_of_tx.is_none()
            && self.as_of_tx_time.is_none()
            && query.in_vars.is_none()
            && self.inputs.is_empty()
            && self.ruleset.is_none()
            && !query_uses_tx_or_op(query, None);
        if use_now_fast {
            let active_schema = self.resolve_active_schema();
            if let Some(batches) =
                self.try_aggregate_scan_fast_path(query, &active_schema, deadline)?
            {
                return Ok(batches);
            }
            if let Some(batches) =
                self.try_aevt_merge_join_groupby_fast_path(query, &active_schema, deadline)?
            {
                return Ok(batches);
            }

            if let Some(batches) = self.try_bitmap_fast_path(query, &active_schema, deadline)? {
                return Ok(batches);
            }

            if let Some(batches) =
                self.try_bitmap_ref_join_fast_path(query, &active_schema, deadline)?
            {
                return Ok(batches);
            }

            if let Some((columns, default_fields)) =
                crate::wcoj::try_execute_pure_wcoj(self.view, query, &active_schema, deadline)?
            {
                return Self::finalize_output_batch(query, columns, default_fields);
            }
        }

        // Direct RankCsr Transitive-Closure Fast-Path (Phase 6C Tier A)
        if !self.history
            && self.as_of.is_none()
            && self.as_of_tx.is_none()
            && self.as_of_tx_time.is_none()
            && let Some(batches) = self.try_transitive_closure_fast_path(query, deadline)?
        {
            return Ok(batches);
        }

        // Vectorized 1D Point-in-Time Parquet Aggregation (Phase 6B §4.2)
        // Strictly requires `as_of.is_some() && as_of_tx.is_none() && as_of_tx_time.is_none() && !history`
        if !self.history
            && self.as_of.is_some()
            && self.as_of_tx.is_none()
            && self.as_of_tx_time.is_none()
            && query.in_vars.is_none()
            && self.inputs.is_empty()
            && self.ruleset.is_none()
            && !query_uses_tx_or_op(query, None)
        {
            let active_schema = self.resolve_active_schema();
            if let Some(batches) =
                self.try_as_of_aggregate_fast_path(query, &active_schema, deadline)?
            {
                return Ok(batches);
            }
        }

        // Direct Columnar History Audit Streamer (Phase 6B §3)
        if self.history
            && query.in_vars.is_none()
            && self.inputs.is_empty()
            && self.ruleset.is_none()
        {
            let active_schema = self.resolve_active_schema();
            if let Some(batches) =
                self.try_history_stream_fast_path(query, &active_schema, deadline)?
            {
                return Ok(batches);
            }
        }

        let projected = self.execute_to_projected_columns(query, deadline)?;
        columns_to_record_batches(&projected)
    }

    /// Builds and formats the chosen logical/physical execution plan without executing scans.
    pub fn explain(&self, query: &Query) -> Result<String, MesoError> {
        let mut interner = VarInterner::new();
        let (init_bound, ctx) = self.prepare_explain_env(query, &mut interner)?;

        let mut static_rules: RuleStore = AHashMap::new();
        if let Some(ref rs) = ctx.ruleset {
            for def in &rs.rules {
                static_rules
                    .entry(def.head.name.clone())
                    .or_insert_with(|| {
                        CompiledRuleTable::materialized(def.head.args.len(), Vec::new())
                    });
            }
        }

        let mut out = String::with_capacity(512);
        let _ = writeln!(out, "Query Plan:");
        let _ = writeln!(
            out,
            "  Find: {:?} (shape={:?})",
            query.find, query.find_shape
        );

        let mut source_names: Vec<&str> = ctx.db_env.sources.keys().map(String::as_str).collect();
        source_names.sort_unstable();
        let _ = writeln!(
            out,
            "  Sources: [{}] (default={})",
            source_names.join(", "),
            ctx.db_env.default_name
        );

        if ctx.use_now_indexes {
            let _ = writeln!(out, "  Mode: NowIndexes");
        } else {
            let _ = writeln!(
                out,
                "  Mode: TemporalScan (history={}, as_of={:?}, as_of_tx={:?}, as_of_tx_time={:?})",
                self.history, self.as_of, self.as_of_tx, self.as_of_tx_time
            );
        }

        // Report aggregate register fast-path if eligible
        if ctx.use_now_indexes
            && query.in_vars.is_none()
            && self.inputs.is_empty()
            && ctx.ruleset.is_none()
            && query.find_shape == FindReturnShape::Relation
            && query.return_keys.is_none()
            && query.with_vars.is_empty()
            && query.order_by.is_empty()
            && query.limit.is_none()
            && query.offset.is_none()
            && query.timeout_ms.is_none()
            && query.where_clauses.len() == 1
            && !query.find.is_empty()
            && query
                .find
                .iter()
                .all(|f| matches!(f, FindSpec::Aggregate { param: None, .. }))
            && let WhereClause::DataPattern {
                src: None,
                e: Term::Variable(e_var),
                a: Term::Keyword(a_kw),
                v: Term::Variable(v_var),
                tx: None,
                op: None,
            } = &query.where_clauses[0]
            && e_var != v_var
            && let Ok(default_ctx) = ctx.db_env.default_ctx()
            && let Some(a_id) = default_ctx.active_schema.get_id(a_kw)
        {
            let is_card_one = default_ctx
                .active_schema
                .get_by_id(a_id)
                .is_some_and(|attr| attr.cardinality == Cardinality::One);
            let fast_ok = query.find.iter().all(|f| match f {
                FindSpec::Aggregate {
                    func,
                    arg,
                    param: None,
                } => match AggKind::parse(func, None) {
                    Ok(kind) => {
                        let dup_insens = matches!(
                            kind,
                            AggKind::Min
                                | AggKind::Max
                                | AggKind::CountDistinct
                                | AggKind::Distinct
                        );
                        dup_insens || (arg == e_var && is_card_one)
                    }
                    Err(_) => false,
                },
                _ => false,
            });

            if fast_ok {
                let _ = writeln!(
                    out,
                    "  FastPath: AggregateScanFastPath (AEVT register scan on {a_kw})"
                );
            }
        }

        if ctx.use_now_indexes
            && query.in_vars.is_none()
            && self.inputs.is_empty()
            && ctx.ruleset.is_none()
            && let Ok(default_ctx) = ctx.db_env.default_ctx()
            && crate::wcoj::is_pure_wcoj_query(query, &default_ctx.active_schema)
        {
            let _ = writeln!(out, "  FastPath: LeapfrogTriejoin (WCOJ)");
        }

        let _ = writeln!(out, "  Steps:");

        let mut bound_set = init_bound;
        let mut step_num = 1usize;
        Self::explain_clauses(
            &query.where_clauses,
            &mut bound_set,
            &mut interner,
            &ctx,
            &static_rules,
            4,
            &mut step_num,
            &mut out,
        )?;

        let mut mods = Vec::new();
        if let Some(ref rk) = query.return_keys {
            mods.push(format!("return_keys={rk:?}"));
        }
        if !query.with_vars.is_empty() {
            mods.push(format!("with={:?}", query.with_vars));
        }
        if !query.order_by.is_empty() {
            mods.push(format!("order_by={:?}", query.order_by));
        }
        if let Some(off) = query.offset {
            mods.push(format!("offset={off}"));
        }
        if let Some(lim) = query.limit {
            mods.push(format!("limit={lim}"));
        }
        if let Some(ms) = query.timeout_ms {
            mods.push(format!("timeout_ms={ms}"));
        }
        let _ = writeln!(
            out,
            "  Modifiers: {}",
            if mods.is_empty() {
                "none".to_string()
            } else {
                mods.join(", ")
            }
        );

        Ok(out)
    }

    fn prepare_explain_env(
        &self,
        query: &Query,
        interner: &mut VarInterner,
    ) -> Result<(AHashSet<VarId>, ExecCtx<'a>), MesoError> {
        let mut init_bound = AHashSet::new();
        let mut db_views: Vec<(String, ViewHandle<'a>)> = Vec::new();
        let mut effective_ruleset = self.ruleset.clone();

        if let Some(in_specs) = &query.in_vars {
            let db_spec_count = in_specs
                .iter()
                .filter(|s| matches!(s, InSpec::DataSource(ds) if ds != "%"))
                .count();
            let first_db_name = in_specs.iter().find_map(|s| match s {
                InSpec::DataSource(ds) if ds != "%" => Some(ds.as_str()),
                _ => None,
            });
            let db_input_count = self
                .inputs
                .iter()
                .filter(|i| matches!(i, QueryInput::Database(_)))
                .count();
            let first_db_is_implicit = db_spec_count > 0
                && db_input_count + 1 == db_spec_count
                && matches!(first_db_name, Some("$" | "$1"));

            let mut input_idx = 0usize;
            let mut seen_db_specs = 0usize;

            for spec in in_specs {
                match spec {
                    InSpec::DataSource(ds) if ds == "%" => {
                        if let Some(QueryInput::Rules(rs)) = self.inputs.get(input_idx) {
                            input_idx += 1;
                            effective_ruleset = Some(crate::parser::parse_ruleset(rs)?);
                        }
                    }
                    InSpec::DataSource(ds) => {
                        let is_first = seen_db_specs == 0;
                        seen_db_specs += 1;
                        if is_first && first_db_is_implicit {
                            db_views.push((ds.clone(), ViewHandle::Borrowed(self.view)));
                        } else if let Some(QueryInput::Database(arc)) = self.inputs.get(input_idx) {
                            input_idx += 1;
                            db_views.push((ds.clone(), ViewHandle::Owned(Arc::clone(arc))));
                        } else {
                            // Allow zero-input `db.explain()` inspection by falling back to `self.view`
                            db_views.push((ds.clone(), ViewHandle::Borrowed(self.view)));
                        }
                    }
                    InSpec::Variable(v) | InSpec::Collection(v) => {
                        if input_idx < self.inputs.len() {
                            input_idx += 1;
                        }
                        init_bound.insert(interner.get_or_intern(v)?);
                    }
                    InSpec::Tuple(vs) | InSpec::Relation(vs) => {
                        if input_idx < self.inputs.len() {
                            input_idx += 1;
                        }
                        for v in vs {
                            init_bound.insert(interner.get_or_intern(v)?);
                        }
                    }
                }
            }
        }

        let default_db_name = if db_views.iter().any(|(n, _)| n == "$") {
            "$".to_string()
        } else if let Some((first_name, _)) = db_views.first() {
            first_name.clone()
        } else {
            db_views.push(("$".to_string(), ViewHandle::Borrowed(self.view)));
            "$".to_string()
        };

        let use_now_indexes = !self.history
            && self.as_of.is_none()
            && self.as_of_tx.is_none()
            && self.as_of_tx_time.is_none()
            && !query_uses_tx_or_op(query, effective_ruleset.as_ref());

        let mut sources = AHashMap::with_capacity(db_views.len());
        for (name, handle) in db_views {
            sources.insert(
                name,
                DbSourceCtx::from_view(
                    handle,
                    self.as_of,
                    self.as_of_tx,
                    self.as_of_tx_time,
                    use_now_indexes,
                ),
            );
        }

        Ok((
            init_bound,
            ExecCtx {
                db_env: DbEnv {
                    default_name: default_db_name,
                    sources,
                },
                use_now_indexes,
                ruleset: effective_ruleset,
                deadline: None,
            },
        ))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "recursive plan explanation threads bound variables, interner, context, rules, and output buffer"
    )]
    fn explain_clauses(
        clauses: &[WhereClause],
        bound_set: &mut AHashSet<VarId>,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
        indent: usize,
        step_num: &mut usize,
        out: &mut String,
    ) -> Result<(), MesoError> {
        if clauses.is_empty() {
            return Ok(());
        }

        let mut positive_vars_per_clause: Vec<AHashSet<VarId>> = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let mut pvars = AHashSet::new();
            collect_positive_vars_in_clause(clause, interner, &mut pvars)?;
            positive_vars_per_clause.push(pvars);
        }

        let static_ranges = extract_static_range_bounds(clauses, interner);
        let mut scheduled = vec![false; clauses.len()];
        let mut remaining_count = clauses.len();
        let pad = " ".repeat(indent);

        while remaining_count > 0 {
            let mut future_positive_vars = AHashSet::new();
            for (idx, clause) in clauses.iter().enumerate() {
                if !scheduled[idx] && !matches!(clause, WhereClause::Not { .. }) {
                    future_positive_vars.extend(positive_vars_per_clause[idx].iter().copied());
                }
            }

            let mut best_idx: Option<usize> = None;
            let mut best_cost = u64::MAX;

            for (idx, clause) in clauses.iter().enumerate() {
                if scheduled[idx] {
                    continue;
                }
                if let Some(cost) = Self::score_clause(
                    clause,
                    bound_set,
                    &future_positive_vars,
                    &static_ranges,
                    interner,
                    ctx,
                    rules,
                )? && cost < best_cost
                {
                    best_cost = cost;
                    best_idx = Some(idx);
                    if cost == 0 {
                        break;
                    }
                }
            }

            let chosen_idx = if let Some(i) = best_idx {
                i
            } else {
                let Some(fallback) = scheduled.iter().position(|&s| !s) else {
                    break;
                };
                fallback
            };

            scheduled[chosen_idx] = true;
            remaining_count -= 1;

            let clause = &clauses[chosen_idx];
            let cur_step = *step_num;
            *step_num += 1;

            match clause {
                WhereClause::DataPattern { src, e, a, v, .. } => {
                    let db_name = src.as_deref().unwrap_or(ctx.db_env.default_name.as_str());
                    let db_ctx = ctx.db_env.get(src.as_deref())?;
                    let active_schema = db_ctx.active_schema.as_ref();

                    let is_bound = |name: &str| {
                        interner
                            .lookup(name)
                            .is_some_and(|vid| bound_set.contains(&vid))
                    };
                    let has_prior = !bound_set.is_empty();

                    let e_bound = match e {
                        Term::Integer(_) | Term::LookupRef(_, _) => true,
                        Term::Variable(var) => is_bound(var),
                        _ => false,
                    };
                    let resolved_attr = match a {
                        Term::Keyword(kw) => active_schema
                            .get_id(kw)
                            .and_then(|id| active_schema.get_by_id(id)),
                        _ => None,
                    };
                    let a_bound = resolved_attr.is_some()
                        || matches!(a, Term::Variable(var) if is_bound(var))
                        || matches!(a, Term::Integer(_));
                    let v_is_lit = is_literal_term(v);
                    let v_bound_var = matches!(v, Term::Variable(var) if is_bound(var));
                    let has_v_range = matches!(v, Term::Variable(vv) if interner
                        .lookup(vv)
                        .is_some_and(|id| static_ranges.contains_key(&id)));

                    let (index_desc, join_desc, est_card): (&str, &str, u64) = if !ctx
                        .use_now_indexes
                    {
                        (
                            "TemporalScan",
                            if has_prior { "HashJoin" } else { "Scan" },
                            best_cost,
                        )
                    } else if matches!(e, Term::LookupRef(_, _)) {
                        (
                            "AVET/VAET (LookupRef) -> EAVT",
                            if has_prior { "IndexProbe" } else { "Scan" },
                            best_cost,
                        )
                    } else if e_bound && a_bound {
                        (
                            "EAVT",
                            if has_prior { "IndexProbe" } else { "Scan" },
                            best_cost,
                        )
                    } else if !e_bound
                        && let Some(ref attr) = resolved_attr
                        && v_is_lit
                    {
                        let card = coerce_literal_for_attr(v, &attr.value_type).map_or(0, |lit| {
                            db_ctx.view().bitmap_index.cardinality(attr.id, &lit)
                        });
                        let idx_name = if attr.value_type == ValueType::Ref {
                            "Bitmap + VAET"
                        } else {
                            "Bitmap + AVET"
                        };
                        (
                            idx_name,
                            if has_prior { "IndexProbe" } else { "Scan" },
                            card,
                        )
                    } else if e_bound && !a_bound {
                        (
                            "EAVT (EntityScan)",
                            if has_prior { "IndexProbe" } else { "Scan" },
                            best_cost,
                        )
                    } else if !e_bound
                        && let Some(ref attr) = resolved_attr
                        && v_bound_var
                    {
                        let idx_name = if attr.value_type == ValueType::Ref {
                            "VAET"
                        } else {
                            "AVET"
                        };
                        (idx_name, "IndexProbe", best_cost)
                    } else if !e_bound && resolved_attr.is_some() && has_v_range {
                        (
                            "AVET RangeScan",
                            if has_prior { "HashJoin" } else { "Scan" },
                            best_cost,
                        )
                    } else if !e_bound && a_bound {
                        (
                            "AEVT",
                            if has_prior { "HashJoin" } else { "Scan" },
                            best_cost,
                        )
                    } else {
                        (
                            "EAVT (FullScan)",
                            if has_prior { "HashJoin" } else { "Scan" },
                            best_cost,
                        )
                    };

                    let _ = writeln!(
                        out,
                        "{pad}{cur_step}. DataPattern [{db_name} {e:?} {a:?} {v:?}] -> index={index_desc}, join={join_desc}, est_card={est_card}"
                    );
                }
                WhereClause::Function {
                    fn_name, binding, ..
                } => {
                    let kind = if is_db_builtin_function(fn_name) {
                        "DbBuiltin (IndexProbe)"
                    } else if binding.is_none() {
                        "Filter"
                    } else {
                        "FunctionProject"
                    };
                    let _ = writeln!(
                        out,
                        "{pad}{cur_step}. {kind} ({fn_name}) binding={binding:?} est_cost={best_cost}"
                    );
                }
                WhereClause::RuleExpr { rule_name, args } => {
                    let _ = writeln!(
                        out,
                        "{pad}{cur_step}. RuleLookup ({rule_name} {args:?}) -> join=HashJoin, est_cost={best_cost}"
                    );
                }
                WhereClause::And(sub) => {
                    let _ = writeln!(out, "{pad}{cur_step}. And (est_cost={best_cost}):");
                    let mut sub_bound = bound_set.clone();
                    Self::explain_clauses(
                        sub,
                        &mut sub_bound,
                        interner,
                        ctx,
                        rules,
                        indent + 2,
                        step_num,
                        out,
                    )?;
                }
                WhereClause::Or {
                    join_vars,
                    clauses: branches,
                } => {
                    let _ = writeln!(
                        out,
                        "{pad}{cur_step}. Or (join_vars={join_vars:?}) -> join=Union + HashJoin, est_cost={best_cost}:"
                    );
                    for (b_idx, branch) in branches.iter().enumerate() {
                        let _ = writeln!(out, "{pad}  Branch {b_idx}:");
                        let mut b_bound = bound_set.clone();
                        Self::explain_clauses(
                            std::slice::from_ref(branch),
                            &mut b_bound,
                            interner,
                            ctx,
                            rules,
                            indent + 4,
                            step_num,
                            out,
                        )?;
                    }
                }
                WhereClause::Not {
                    join_vars,
                    clauses: sub,
                } => {
                    let _ = writeln!(
                        out,
                        "{pad}{cur_step}. Not (join_vars={join_vars:?}) -> join=AntiJoin, est_cost={best_cost}:"
                    );
                    let mut n_bound = bound_set.clone();
                    Self::explain_clauses(
                        sub,
                        &mut n_bound,
                        interner,
                        ctx,
                        rules,
                        indent + 2,
                        step_num,
                        out,
                    )?;
                }
                WhereClause::Subquery {
                    inputs, binding, ..
                } => {
                    let _ = writeln!(
                        out,
                        "{pad}{cur_step}. CorrelatedMemoizedSubquery inputs={inputs:?} binding={binding:?} est_cost={best_cost}"
                    );
                }
            }

            if !matches!(clause, WhereClause::Not { .. }) {
                bound_set.extend(positive_vars_per_clause[chosen_idx].iter().copied());
            }
        }

        Ok(())
    }

    fn execute_to_projected_columns(
        &self,
        query: &Query,
        outer_deadline: Option<Instant>,
    ) -> Result<ProjectedColumns, MesoError> {
        let deadline = compute_deadline(outer_deadline, query.timeout_ms)?;

        let mut interner = VarInterner::new();
        let (init_rel, raw_dbs, default_db_name, effective_ruleset) =
            self.bind_in_clause(query, &mut interner, deadline)?;

        let use_now_indexes = !self.history
            && self.as_of.is_none()
            && self.as_of_tx.is_none()
            && self.as_of_tx_time.is_none()
            && !query_uses_tx_or_op(query, effective_ruleset.as_ref());

        let mut sources = AHashMap::with_capacity(raw_dbs.len());
        for (name, handle) in raw_dbs {
            sources.insert(
                name,
                DbSourceCtx::from_view(
                    handle,
                    self.as_of,
                    self.as_of_tx,
                    self.as_of_tx_time,
                    use_now_indexes,
                ),
            );
        }

        let ctx = ExecCtx {
            db_env: DbEnv {
                default_name: default_db_name,
                sources,
            },
            use_now_indexes,
            ruleset: effective_ruleset,
            deadline,
        };

        let rules = if let Some(ref rs) = ctx.ruleset {
            self.evaluate_ruleset(rs, &ctx, Some(&query.where_clauses))?
        } else {
            AHashMap::new()
        };

        let final_rel = self.eval_clauses(
            &query.where_clauses,
            init_rel,
            &mut interner,
            &ctx,
            &rules,
            &query.find,
        )?;

        let default_ctx = ctx.db_env.default_ctx()?;
        let skip_dedup = ctx.use_now_indexes
            && query.in_vars.is_none()
            && can_skip_projection_dedup(query, &final_rel, &interner, &default_ctx.active_schema);

        project_query_columns(
            query,
            &final_rel,
            &interner,
            default_ctx.view(),
            &default_ctx.active_schema,
            &self.format,
            self.as_of,
            self.as_of_tx,
            skip_dedup,
            ctx.deadline,
        )
    }

    fn execute_to_projected(
        &self,
        query: &Query,
        outer_deadline: Option<Instant>,
    ) -> Result<ProjectedOutput, MesoError> {
        let projected = self.execute_to_projected_columns(query, outer_deadline)?;
        let num_rows = projected.cols.first().map_or(0, Vec::len);
        if num_rows == 0 {
            return Ok(ProjectedOutput {
                col_names: projected.col_names,
                rows: Vec::new(),
            });
        }
        let num_cols = projected.cols.len();
        let mut col_iters: Vec<_> = projected.cols.into_iter().map(Vec::into_iter).collect();
        let mut rows = Vec::with_capacity(num_rows);
        for _ in 0..num_rows {
            let mut row = Vec::with_capacity(num_cols);
            for it in &mut col_iters {
                row.push(it.next().unwrap());
            }
            rows.push(row);
        }
        Ok(ProjectedOutput {
            col_names: projected.col_names,
            rows,
        })
    }

    fn resolve_active_schema(&self) -> Arc<SchemaMap> {
        resolve_active_schema_for_view(self.view, self.as_of, self.as_of_tx, self.as_of_tx_time)
    }

    // =========================================================================
    // Shared Fast-Path Arrow RecordBatch Output Finalizer
    // =========================================================================

    /// Validates `:find` shape and `:keys`/`:strs`/`:syms` arity, truncates `Scalar`/`Tuple` to 1 row, and attaches shape metadata.
    fn finalize_output_batch(
        query: &Query,
        mut columns: Vec<ArrayRef>,
        default_fields: Vec<Field>,
    ) -> Result<Vec<RecordBatch>, MesoError> {
        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Collection
        ) && query.find.len() != 1
        {
            return Err(MesoError::InvalidQuery(format!(
                "{:?} :find shape requires exactly 1 projection element, got {}",
                query.find_shape,
                query.find.len()
            )));
        }

        if let Some(ref rk) = query.return_keys {
            if query.find_shape != FindReturnShape::Relation {
                return Err(MesoError::InvalidQuery(
                    ":keys/:strs/:syms can only be used with relation :find shape".into(),
                ));
            }
            if rk.names().len() != default_fields.len() {
                return Err(MesoError::InvalidQuery(format!(
                    "Return keys count ({}) does not match :find count ({})",
                    rk.names().len(),
                    default_fields.len()
                )));
            }
        }

        if columns.len() != default_fields.len() {
            return Err(MesoError::PlanError(format!(
                "Output column count ({}) does not match field count ({})",
                columns.len(),
                default_fields.len()
            )));
        }

        if columns.is_empty() || columns[0].is_empty() {
            return Ok(Vec::new());
        }

        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Tuple
        ) && columns[0].len() > 1
        {
            for col in &mut columns {
                *col = col.slice(0, 1);
            }
        }

        let fields: Vec<Field> = default_fields
            .into_iter()
            .enumerate()
            .map(|(idx, field)| {
                if let Some(name) = query
                    .return_keys
                    .as_ref()
                    .and_then(|rk| rk.names().get(idx))
                {
                    Field::new(
                        name.as_str(),
                        field.data_type().clone(),
                        field.is_nullable(),
                    )
                } else {
                    field
                }
            })
            .collect();

        let mut metadata = HashMap::with_capacity(2);
        let shape_str = match query.find_shape {
            FindReturnShape::Relation => "relation",
            FindReturnShape::Scalar => "scalar",
            FindReturnShape::Collection => "collection",
            FindReturnShape::Tuple => "tuple",
        };
        metadata.insert("mesodb.find_shape".to_string(), shape_str.to_string());
        if let Some(ref rk) = query.return_keys {
            let rk_kind = match rk {
                ReturnKeys::Keys(_) => "keys",
                ReturnKeys::Strs(_) => "strs",
                ReturnKeys::Syms(_) => "syms",
            };
            metadata.insert("mesodb.return_keys".to_string(), rk_kind.to_string());
        }

        let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
        let batch = RecordBatch::try_new(schema, columns).map_err(MesoError::Arrow)?;
        Ok(vec![batch])
    }

    // =========================================================================
    // Register-Level Aggregate Scan Fast-Path (Zero Relation Materialization)
    // =========================================================================

    fn prepare_single_pattern_unboxed_agg(
        query: &Query,
        active_schema: &SchemaMap,
    ) -> Result<Option<PreparedSinglePatternAgg>, MesoError> {
        if query.find.is_empty()
            || query.where_clauses.len() != 1
            || !query.order_by.is_empty()
            || !query
                .find
                .iter()
                .all(|f| matches!(f, FindSpec::Aggregate { param: None, .. }))
        {
            return Ok(None);
        }

        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Collection
        ) && query.find.len() != 1
        {
            return Err(MesoError::InvalidQuery(format!(
                "{:?} :find shape requires exactly 1 projection element, got {}",
                query.find_shape,
                query.find.len()
            )));
        }
        if let Some(ref rk) = query.return_keys {
            if query.find_shape != FindReturnShape::Relation {
                return Err(MesoError::InvalidQuery(
                    ":keys/:strs/:syms can only be used with relation :find shape".into(),
                ));
            }
            if rk.names().len() != query.find.len() {
                return Err(MesoError::InvalidQuery(format!(
                    "Return keys count ({}) does not match :find count ({})",
                    rk.names().len(),
                    query.find.len()
                )));
            }
        }

        let WhereClause::DataPattern {
            src: None,
            e: Term::Variable(e_var),
            a: Term::Keyword(a_kw),
            v: v_term,
            tx: None,
            op: None,
        } = &query.where_clauses[0]
        else {
            return Ok(None);
        };

        let v_var: Option<&str> = match v_term {
            Term::Variable(v) => {
                if v == e_var {
                    return Ok(None);
                }
                Some(v.as_str())
            }
            Term::Blank => None,
            _ => return Ok(None),
        };

        let a_id = active_schema
            .get_id(a_kw)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {a_kw}")))?;
        let attr = active_schema
            .get_by_id(a_id)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute id: {a_id}")))?;

        // Validate `:with` variables upfront.
        let mut with_has_e = false;
        let mut with_has_v = false;
        for wv in &query.with_vars {
            if wv.as_str() == e_var.as_str() {
                with_has_e = true;
            } else if v_var == Some(wv.as_str()) {
                with_has_v = true;
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in :with: {wv}"
                )));
            }
        }

        let mut specs = Vec::with_capacity(query.find.len());
        let mut col_names = Vec::with_capacity(query.find.len());
        for fs in &query.find {
            let FindSpec::Aggregate {
                func,
                arg,
                param: None,
            } = fs
            else {
                unreachable!();
            };
            let agg_kind = AggKind::parse(func, None)?;
            let target = if arg.as_str() == e_var.as_str() {
                AggTarget::Entity
            } else if v_var == Some(arg.as_str()) {
                AggTarget::Value
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound aggregate variable: {arg}"
                )));
            };
            let Some(fast_kind) = FastAggKind::from_agg_kind(agg_kind) else {
                return Ok(None);
            };
            if !fast_agg_supported_for_type(fast_kind, target, &attr.value_type) {
                return Ok(None);
            }
            specs.push((target, fast_kind));
            col_names.push(format!("{}_{}", func, arg.replace('?', "")));
        }

        let is_card_one = attr.cardinality == Cardinality::One;
        let entity_in_key = with_has_e || specs.iter().any(|&(t, _)| t == AggTarget::Entity);
        let all_dup_insensitive = specs.iter().all(|&(_, k)| k.is_dup_insensitive());
        let needs_val_dedup = !all_dup_insensitive && !entity_in_key && !attr.is_unique();
        if needs_val_dedup && !fast_dedup_supported_for_type(&attr.value_type) {
            return Ok(None);
        }

        let agg = UnboxedUngroupedAgg::new(
            specs,
            &attr.value_type,
            is_card_one,
            attr.is_unique(),
            with_has_e,
            with_has_v,
        )?;
        Ok(Some((attr, col_names, agg)))
    }

    fn finalize_unboxed_agg_output(
        query: &Query,
        col_names: &[String],
        agg: &UnboxedUngroupedAgg,
    ) -> Result<Vec<RecordBatch>, MesoError> {
        if query.offset.unwrap_or(0) > 0 || query.limit == Some(0) {
            return Ok(Vec::new());
        }
        let Some(final_vals) = agg.finalize_values() else {
            return Ok(Vec::new());
        };
        let mut fields = Vec::with_capacity(col_names.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(col_names.len());
        for (col_name, val) in col_names.iter().zip(final_vals) {
            let (field, arr) = values_to_arrow_column(col_name, &[val])?;
            fields.push(field);
            arrays.push(arr);
        }
        Self::finalize_output_batch(query, arrays, fields)
    }

    /// Executes eligible single-pattern Now-mode ungrouped aggregates directly over `AEVT` + `RamOverlay` with zero `Relation` allocation.
    fn try_aggregate_scan_fast_path(
        &self,
        query: &Query,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<RecordBatch>>, MesoError> {
        let Some((attr, col_names, mut agg)) =
            Self::prepare_single_pattern_unboxed_agg(query, active_schema)?
        else {
            return Ok(None);
        };

        if query.offset.unwrap_or(0) > 0 || query.limit == Some(0) {
            return Ok(Some(Vec::new()));
        }

        let a_id = attr.id;
        let is_card_one = attr.cardinality == Cardinality::One;
        let has_ram_for_attr = self
            .view
            .ram_overlay
            .aevt
            .range((a_id, 0, 0)..=(a_id, u64::MAX, u128::MAX))
            .next()
            .is_some();

        let mut iter_count = 0usize;

        if is_card_one && has_ram_for_attr {
            // Single-pass two-cursor streaming merge across `aevt_index` (disk) and
            // `ram_overlay.aevt` (RAM): zero intermediate `BTreeMap` or `Vec` allocations.
            let mut ram_iter = self
                .view
                .ram_overlay
                .aevt
                .range((a_id, 0, 0)..=(a_id, u64::MAX, u128::MAX))
                .peekable();

            self.view.aevt_index.for_each_attr(a_id, |disk_e, cell| {
                if (iter_count & 0x3FF) == 0 {
                    check_deadline(deadline)?;
                }
                iter_count = iter_count.wrapping_add(1);

                while let Some(&(&(_, ram_e, _), opt_v)) = ram_iter.peek() {
                    if ram_e < disk_e {
                        ram_iter.next();
                        if let Some(val) = opt_v {
                            agg.push_value(ram_e, val)?;
                        }
                    } else {
                        break;
                    }
                }

                if let Some(&(&(_, ram_e, _), opt_v)) = ram_iter.peek()
                    && ram_e == disk_e
                {
                    ram_iter.next();
                    if let Some(val) = opt_v {
                        agg.push_value(ram_e, val)?;
                    }
                    return Ok(true);
                }

                push_disk_cell_unboxed(&mut agg, disk_e, cell, &attr.value_type)?;
                Ok(true)
            })?;

            for (&(_, ram_e, _), opt_v) in ram_iter {
                if (iter_count & 0x3FF) == 0 {
                    check_deadline(deadline)?;
                }
                iter_count = iter_count.wrapping_add(1);
                if let Some(val) = opt_v {
                    agg.push_value(ram_e, val)?;
                }
            }
        } else if !has_ram_for_attr {
            // Zero-allocation streaming visitor scan directly over `aevt_index` leaves.
            self.view.aevt_index.for_each_attr(a_id, |disk_e, cell| {
                if (iter_count & 0x3FF) == 0 {
                    check_deadline(deadline)?;
                }
                iter_count = iter_count.wrapping_add(1);
                push_disk_cell_unboxed(&mut agg, disk_e, cell, &attr.value_type)?;
                Ok(true)
            })?;
        } else {
            // Cardinality::Many with active RAM overlay mutations
            let pairs = now_scan_aevt_range(self.view, active_schema, a_id, 0, u64::MAX)?;
            for (e_id, val) in pairs {
                if (iter_count & 0x3FF) == 0 {
                    check_deadline(deadline)?;
                }
                iter_count = iter_count.wrapping_add(1);
                agg.push_value(e_id, &val)?;
            }
        }

        let batches = Self::finalize_unboxed_agg_output(query, &col_names, &agg)?;
        Ok(Some(batches))
    }

    /// Delegates eligible 1D `as_of` single-pattern aggregates (no `as_of_tx`/`as_of_tx_time`, `<= 1` compacted file) to `temporal::aggregate_as_of_1d`.
    fn try_as_of_aggregate_fast_path(
        &self,
        query: &Query,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<RecordBatch>>, MesoError> {
        // CRITICAL (Phase 6B §4.2): Never use stateless `[valid_from, valid_to)` when
        // 2D transaction cutoffs (`as_of_tx` / `as_of_tx_time`) are active or in history mode.
        if self.history || self.as_of_tx.is_some() || self.as_of_tx_time.is_some() {
            return Ok(None);
        }
        let Some(vt) = self.as_of else {
            return Ok(None);
        };
        if vt == i64::MAX || self.view.compacted_meta.len() > 1 {
            return Ok(None);
        }

        let Some((attr, col_names, mut agg)) =
            Self::prepare_single_pattern_unboxed_agg(query, active_schema)?
        else {
            return Ok(None);
        };

        if query.offset.unwrap_or(0) > 0 || query.limit == Some(0) {
            return Ok(Some(Vec::new()));
        }

        temporal::aggregate_as_of_1d(
            &self.view.compacted_meta,
            &self.view.volatile_meta,
            &self.view.ram_batches,
            attr.id,
            &attr.value_type,
            attr.cardinality == Cardinality::Many,
            vt,
            &mut agg,
            deadline,
        )?;

        let batches = Self::finalize_unboxed_agg_output(query, &col_names, &agg)?;
        Ok(Some(batches))
    }

    // =========================================================================
    // Sorted `AEVT` Merge-Join Group-By Fast-Path (Phase 6B §4.3)
    // =========================================================================

    /// Executes 2-attribute same-entity or 3-attribute FK star group-by queries via linear two-cursor `AEVT` merge-joins.
    fn try_aevt_merge_join_groupby_fast_path(
        &self,
        query: &Query,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<RecordBatch>>, MesoError> {
        #[derive(Clone, Copy)]
        enum FindSlot {
            Group,
            Agg(usize),
        }

        enum GroupJoinPlan<'p> {
            SameEntity {
                e_var: &'p str,
                attr_g: Arc<Attribute>,
                attr_v: Arc<Attribute>,
                v_var: &'p str,
            },
            FkJoin {
                u_var: &'p str,
                o_var: &'p str,
                attr_g: Arc<Attribute>,
                attr_fk: Arc<Attribute>,
                attr_v: Arc<Attribute>,
                v_var: &'p str,
            },
        }

        let clause_len = query.where_clauses.len();
        if query.find.len() < 2
            || (clause_len != 2 && clause_len != 3)
            || !query.order_by.is_empty()
        {
            return Ok(None);
        }

        // Validate `:find` shape and `:return-keys` arity upfront.
        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Collection
        ) && query.find.len() != 1
        {
            return Err(MesoError::InvalidQuery(format!(
                "{:?} :find shape requires exactly 1 projection element, got {}",
                query.find_shape,
                query.find.len()
            )));
        }
        if let Some(ref rk) = query.return_keys {
            if query.find_shape != FindReturnShape::Relation {
                return Err(MesoError::InvalidQuery(
                    ":keys/:strs/:syms can only be used with relation :find shape".into(),
                ));
            }
            if rk.names().len() != query.find.len() {
                return Err(MesoError::InvalidQuery(format!(
                    "Return keys count ({}) does not match :find count ({})",
                    rk.names().len(),
                    query.find.len()
                )));
            }
        }

        // Extract simple `(e_var, attr, v_var)` Cardinality::One patterns.
        let mut patterns: Vec<(&str, Arc<Attribute>, &str)> = Vec::with_capacity(clause_len);
        for clause in &query.where_clauses {
            let WhereClause::DataPattern {
                src: None,
                e: Term::Variable(e_var),
                a: Term::Keyword(a_kw),
                v: Term::Variable(v_var),
                tx: None,
                op: None,
            } = clause
            else {
                return Ok(None);
            };
            if e_var == v_var {
                return Ok(None);
            }
            let a_id = active_schema
                .get_id(a_kw)
                .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {a_kw}")))?;
            let attr = active_schema
                .get_by_id(a_id)
                .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute id: {a_id}")))?;
            if attr.cardinality != Cardinality::One {
                return Ok(None);
            }
            patterns.push((e_var.as_str(), attr, v_var.as_str()));
        }

        // Identify the single grouping variable and all aggregate specs in `:find`.
        let mut group_var: Option<&str> = None;
        let mut find_slots: Vec<FindSlot> = Vec::with_capacity(query.find.len());
        let mut raw_aggs: Vec<(&str, &str, FastAggKind)> = Vec::new();
        let mut col_names: Vec<String> = Vec::with_capacity(query.find.len());

        for fs in &query.find {
            match fs {
                FindSpec::Variable(v) => {
                    match group_var {
                        None => group_var = Some(v.as_str()),
                        Some(prev) if prev == v.as_str() => {}
                        Some(_) => return Ok(None), // Multi-column group-by falls back
                    }
                    find_slots.push(FindSlot::Group);
                    col_names.push(v.replace('?', ""));
                }
                FindSpec::Aggregate {
                    func,
                    arg,
                    param: None,
                } => {
                    let kind = AggKind::parse(func, None)?;
                    let Some(fast_kind) = FastAggKind::from_agg_kind(kind) else {
                        return Ok(None);
                    };
                    let agg_idx = raw_aggs.len();
                    raw_aggs.push((func.as_str(), arg.as_str(), fast_kind));
                    find_slots.push(FindSlot::Agg(agg_idx));
                    col_names.push(format!("{}_{}", func, arg.replace('?', "")));
                }
                _ => return Ok(None),
            }
        }

        let Some(g_var) = group_var else {
            return Ok(None);
        };
        if raw_aggs.is_empty() {
            return Ok(None);
        }

        // Match either:
        //  (A) 2-Attribute Same-Entity Merge-Join: `[?e :attr_g ?g] [?e :attr_v ?v]`
        //  (B) 3-Attribute FK Join Merge-Join: `[?u :attr_g ?g] [?o :attr_fk ?u] [?o :attr_v ?v]`
        let plan = if patterns.len() == 2 {
            let (p0, p1) = (&patterns[0], &patterns[1]);
            if p0.0 != p1.0 {
                return Ok(None);
            }
            let e_var = p0.0;
            let (attr_g, attr_v, v_var) = if p0.2 == g_var && p1.2 != g_var {
                (Arc::clone(&p0.1), Arc::clone(&p1.1), p1.2)
            } else if p1.2 == g_var && p0.2 != g_var {
                (Arc::clone(&p1.1), Arc::clone(&p0.1), p0.2)
            } else {
                return Ok(None);
            };
            GroupJoinPlan::SameEntity {
                e_var,
                attr_g,
                attr_v,
                v_var,
            }
        } else {
            // Find the unique pattern binding `g_var` in value position: `[?u :attr_g ?g]`
            let Some(g_idx) = patterns.iter().position(|p| p.2 == g_var) else {
                return Ok(None);
            };
            let u_var = patterns[g_idx].0;
            let attr_g = Arc::clone(&patterns[g_idx].1);
            let rem: Vec<&(&str, Arc<Attribute>, &str)> = patterns
                .iter()
                .enumerate()
                .filter_map(|(i, p)| (i != g_idx).then_some(p))
                .collect();
            let (r0, r1) = (rem[0], rem[1]);
            if r0.0 != r1.0 || r0.0 == u_var || r0.0 == g_var {
                return Ok(None);
            }
            let o_var = r0.0;
            let (attr_fk, attr_v, v_var) = if r0.2 == u_var && r1.2 != u_var && r1.2 != g_var {
                (Arc::clone(&r0.1), Arc::clone(&r1.1), r1.2)
            } else if r1.2 == u_var && r0.2 != u_var && r0.2 != g_var {
                (Arc::clone(&r1.1), Arc::clone(&r0.1), r0.2)
            } else {
                return Ok(None);
            };
            if attr_fk.value_type != ValueType::Ref {
                return Ok(None);
            }
            GroupJoinPlan::FkJoin {
                u_var,
                o_var,
                attr_g,
                attr_fk,
                attr_v,
                v_var,
            }
        };

        let (val_entity_var, attr_v, v_var, fk_parent_var) = match &plan {
            GroupJoinPlan::SameEntity {
                e_var,
                attr_v,
                v_var,
                ..
            } => (*e_var, Arc::clone(attr_v), *v_var, None),
            GroupJoinPlan::FkJoin {
                u_var,
                o_var,
                attr_v,
                v_var,
                ..
            } => (*o_var, Arc::clone(attr_v), *v_var, Some(*u_var)),
        };

        // Validate `:with` variables.
        let mut with_has_entity = false;
        let mut with_has_v = false;
        for wv in &query.with_vars {
            let s = wv.as_str();
            if s == val_entity_var {
                with_has_entity = true;
            } else if s == v_var {
                with_has_v = true;
            } else if s == g_var {
                // Already in group key.
            } else if fk_parent_var == Some(s) {
                // `:with ?u` without `?o` requires `(g, u, v)` dedup -> fall back to general path.
                if !query.with_vars.iter().any(|x| x.as_str() == val_entity_var) {
                    return Ok(None);
                }
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in :with: {wv}"
                )));
            }
        }

        // Resolve aggregate target slots & check unboxed support.
        let mut agg_specs: Vec<(AggTarget, FastAggKind)> = Vec::with_capacity(raw_aggs.len());
        for &(_, arg, fast_kind) in &raw_aggs {
            let target = if arg == v_var {
                AggTarget::Value
            } else if arg == val_entity_var {
                AggTarget::Entity
            } else if arg == g_var || fk_parent_var == Some(arg) {
                return Ok(None);
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound aggregate variable: {arg}"
                )));
            };
            if !fast_agg_supported_for_type(fast_kind, target, &attr_v.value_type) {
                return Ok(None);
            }
            agg_specs.push((target, fast_kind));
        }

        // Phase 6B §4.1: Datomic Set-Before-Aggregation Invariant for grouped queries.
        let entity_in_key =
            with_has_entity || agg_specs.iter().any(|&(t, _)| t == AggTarget::Entity);
        let value_in_key = with_has_v || agg_specs.iter().any(|&(t, _)| t == AggTarget::Value);
        let all_dup_insensitive = agg_specs.iter().all(|&(_, k)| k.is_dup_insensitive());

        let needs_val_dedup =
            !all_dup_insensitive && !entity_in_key && value_in_key && !attr_v.is_unique();
        if needs_val_dedup && !fast_dedup_supported_for_type(&attr_v.value_type) {
            return Ok(None);
        }

        let mut state = GroupedUnboxedAgg::new(
            agg_specs,
            &attr_v.value_type,
            entity_in_key,
            value_in_key,
            attr_v.is_unique(),
        )?;

        // Execute the linear two-cursor merge-join.
        match &plan {
            GroupJoinPlan::SameEntity { attr_g, attr_v, .. } => {
                let mut cur_g = MergedAevtOneCursor::new(self.view, attr_g.id)?;
                let mut cur_v = MergedAevtOneCursor::new(self.view, attr_v.id)?;
                let mut g_next = cur_g.next_live()?;
                let mut v_next = cur_v.next_live()?;
                let mut iters = 0usize;

                while let (Some((eg, cg)), Some((ev, cv))) = (g_next, v_next) {
                    if (iters & 0x3FF) == 0 {
                        check_deadline(deadline)?;
                    }
                    iters = iters.wrapping_add(1);

                    match eg.cmp(&ev) {
                        Ordering::Less => {
                            g_next = cur_g.next_live()?;
                        }
                        Ordering::Greater => {
                            v_next = cur_v.next_live()?;
                        }
                        Ordering::Equal => {
                            let gid = state.intern_group(cg, self.view)?;
                            state.push_row(gid, eg, cv, &attr_v.value_type)?;
                            g_next = cur_g.next_live()?;
                            v_next = cur_v.next_live()?;
                        }
                    }
                }
            }
            GroupJoinPlan::FkJoin {
                attr_g,
                attr_fk,
                attr_v,
                ..
            } => {
                // Pass 1: Build O(1) `u -> (gid + 1)` lookup table from `AEVT(attr_g) ⊕ RamOverlay`.
                const DENSE_U_LIMIT: u64 = 2_097_152;
                let mut u_to_gid_dense: Vec<u32> = Vec::new();
                let mut u_to_gid_sparse: AHashMap<EntityId, u32> = AHashMap::new();

                let mut cur_g = MergedAevtOneCursor::new(self.view, attr_g.id)?;
                let mut iters = 0usize;
                while let Some((u_id, cg)) = cur_g.next_live()? {
                    if (iters & 0x3FF) == 0 {
                        check_deadline(deadline)?;
                    }
                    iters = iters.wrapping_add(1);

                    let gid = state.intern_group(cg, self.view)?;
                    let encoded = gid
                        .checked_add(1)
                        .ok_or_else(|| MesoError::PlanError("Group ID overflow".into()))?;
                    if u_id < DENSE_U_LIMIT {
                        #[allow(
                            clippy::cast_possible_truncation,
                            reason = "u_id is bounded by DENSE_U_LIMIT (2_097_152)"
                        )]
                        let idx = u_id as usize;
                        if idx >= u_to_gid_dense.len() {
                            u_to_gid_dense.resize(idx + 1, 0);
                        }
                        u_to_gid_dense[idx] = encoded;
                    } else {
                        u_to_gid_sparse.insert(u_id, gid);
                    }
                }

                if state.num_groups() > 0 {
                    // Pass 2: Linear two-cursor merge-join on `o ASC` over `AEVT(attr_fk)` and `AEVT(attr_v)`.
                    let mut cur_fk = MergedAevtOneCursor::new(self.view, attr_fk.id)?;
                    let mut cur_v = MergedAevtOneCursor::new(self.view, attr_v.id)?;
                    let mut fk_next = cur_fk.next_live()?;
                    let mut v_next = cur_v.next_live()?;

                    while let (Some((eo_fk, c_fk)), Some((eo_v, cv))) = (fk_next, v_next) {
                        if (iters & 0x3FF) == 0 {
                            check_deadline(deadline)?;
                        }
                        iters = iters.wrapping_add(1);

                        match eo_fk.cmp(&eo_v) {
                            Ordering::Less => {
                                fk_next = cur_fk.next_live()?;
                            }
                            Ordering::Greater => {
                                v_next = cur_v.next_live()?;
                            }
                            Ordering::Equal => {
                                if let Some(u_ref) = decode_ref_from_now_cell(c_fk) {
                                    let gid_opt = if u_ref < DENSE_U_LIMIT {
                                        #[allow(
                                            clippy::cast_possible_truncation,
                                            reason = "u_ref is bounded by DENSE_U_LIMIT (2_097_152)"
                                        )]
                                        let u_idx = u_ref as usize;
                                        u_to_gid_dense
                                            .get(u_idx)
                                            .copied()
                                            .filter(|&x| x != 0)
                                            .map(|x| x - 1)
                                    } else {
                                        u_to_gid_sparse.get(&u_ref).copied()
                                    };
                                    if let Some(gid) = gid_opt {
                                        state.push_row(gid, eo_fk, cv, &attr_v.value_type)?;
                                    }
                                }
                                fk_next = cur_fk.next_live()?;
                                v_next = cur_v.next_live()?;
                            }
                        }
                    }
                }
            }
        }

        // Finalize active groups (filtering out any pre-interned groups with 0 matched rows).
        let mut valid_groups = state.finalize_groups();
        let offset = query.offset.unwrap_or(0);
        if offset >= valid_groups.len() || query.limit == Some(0) {
            return Ok(Some(Vec::new()));
        }
        if offset > 0 {
            valid_groups.drain(0..offset);
        }
        if let Some(lim) = query.limit {
            valid_groups.truncate(lim);
        }
        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Tuple
        ) {
            valid_groups.truncate(1);
        }
        if valid_groups.is_empty() {
            return Ok(Some(Vec::new()));
        }

        let num_out = valid_groups.len();
        let mut fields = Vec::with_capacity(find_slots.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(find_slots.len());

        for (col_idx, slot) in find_slots.iter().enumerate() {
            let mut vals = Vec::with_capacity(num_out);
            match *slot {
                FindSlot::Group => {
                    for (gval, _) in &valid_groups {
                        vals.push(gval.clone());
                    }
                }
                FindSlot::Agg(agg_idx) => {
                    for (_, aggs) in &valid_groups {
                        vals.push(aggs[agg_idx].clone());
                    }
                    // Coerce mixed Int64/Float64 across groups in `sum` to Float64
                    if raw_aggs[agg_idx].2 == FastAggKind::Sum
                        && vals.iter().any(|v| matches!(v, Value::Float64(_)))
                        && vals
                            .iter()
                            .all(|v| matches!(v, Value::Float64(_) | Value::Int64(_)))
                    {
                        for v in &mut vals {
                            if let Value::Int64(i) = *v {
                                #[allow(
                                    clippy::cast_precision_loss,
                                    reason = "Datalog Int64-to-Float64 numeric coercion"
                                )]
                                {
                                    *v = Value::Float64(canonicalize_f64(i as f64));
                                }
                            }
                        }
                    }
                }
            }
            let (field, arr) = values_to_arrow_column(&col_names[col_idx], &vals)?;
            fields.push(field);
            arrays.push(arr);
        }

        let batches = Self::finalize_output_batch(query, arrays, fields)?;
        Ok(Some(batches))
    }

    // =========================================================================
    // Direct Columnar History Audit Streamer Fast-Path (Phase 6B §3)
    // =========================================================================

    /// Streams single-pattern `history: true` projections or distinct entity/tx counts directly from Parquet + RAM when sources are tx-disjoint.
    fn try_history_stream_fast_path(
        &self,
        query: &Query,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<RecordBatch>>, MesoError> {
        if query.find.is_empty() || query.where_clauses.len() != 1 || !query.order_by.is_empty() {
            return Ok(None);
        }

        // Validate `:find` shape and `:return-keys` arity upfront before opening any readers.
        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Collection
        ) && query.find.len() != 1
        {
            return Err(MesoError::InvalidQuery(format!(
                "{:?} :find shape requires exactly 1 projection element, got {}",
                query.find_shape,
                query.find.len()
            )));
        }
        if let Some(ref rk) = query.return_keys {
            if query.find_shape != FindReturnShape::Relation {
                return Err(MesoError::InvalidQuery(
                    ":keys/:strs/:syms can only be used with relation :find shape".into(),
                ));
            }
            if rk.names().len() != query.find.len() {
                return Err(MesoError::InvalidQuery(format!(
                    "Return keys count ({}) does not match :find count ({})",
                    rk.names().len(),
                    query.find.len()
                )));
            }
        }

        let WhereClause::DataPattern {
            src: None,
            e: e_term,
            a: Term::Keyword(a_kw),
            v: v_term,
            tx: tx_term,
            op: op_term,
        } = &query.where_clauses[0]
        else {
            return Ok(None);
        };

        let a_id = active_schema
            .get_id(a_kw)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {a_kw}")))?;
        let attr = active_schema
            .get_by_id(a_id)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute id: {a_id}")))?;

        let mut impossible_predicate = false;

        let (e_const, e_var): (Option<EntityId>, Option<&str>) = match e_term {
            Term::Integer(id) => {
                if *id < 0 {
                    impossible_predicate = true;
                    (None, None)
                } else {
                    (Some((*id).cast_unsigned()), None)
                }
            }
            Term::Variable(v) => (None, Some(v.as_str())),
            Term::Blank => (None, None),
            _ => return Ok(None),
        };

        let (v_lit, v_var): (Option<Value>, Option<&str>) = match v_term {
            Term::Variable(v) => (None, Some(v.as_str())),
            Term::Blank => (None, None),
            lit if is_literal_term(lit) => {
                if let Some(coerced) = coerce_literal_for_attr(lit, &attr.value_type) {
                    (Some(coerced), None)
                } else {
                    impossible_predicate = true;
                    (None, None)
                }
            }
            _ => return Ok(None),
        };

        let (tx_const, tx_var): (Option<u64>, Option<&str>) = match tx_term {
            None | Some(Term::Blank) => (None, None),
            Some(Term::Variable(v)) => (None, Some(v.as_str())),
            Some(Term::Integer(id)) => {
                if *id < 0 {
                    impossible_predicate = true;
                    (None, None)
                } else {
                    (Some((*id).cast_unsigned()), None)
                }
            }
            _ => return Ok(None),
        };

        let (op_const, op_var): (Option<bool>, Option<&str>) = match op_term {
            None | Some(Term::Blank) => (None, None),
            Some(Term::Variable(v)) => (None, Some(v.as_str())),
            Some(Term::Boolean(b)) => (Some(*b), None),
            _ => return Ok(None),
        };

        // Bail out to general path if any variable is repeated across pattern slots.
        let slot_vars = [e_var, v_var, tx_var, op_var];
        for i in 0..slot_vars.len() {
            if let Some(vi) = slot_vars[i] {
                for vj in slot_vars.iter().skip(i + 1).flatten() {
                    if vi == *vj {
                        return Ok(None);
                    }
                }
            }
        }

        let is_pattern_var = |name: &str| {
            e_var == Some(name)
                || v_var == Some(name)
                || tx_var == Some(name)
                || op_var == Some(name)
        };

        // Validate `:with` variables upfront.
        for wv in &query.with_vars {
            if !is_pattern_var(wv.as_str()) {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in :with: {wv}"
                )));
            }
        }

        let offset = query.offset.unwrap_or(0);
        let eff_limit = match (query.limit, query.find_shape) {
            (Some(l), FindReturnShape::Scalar | FindReturnShape::Tuple) => l.min(1),
            (Some(l), _) => l,
            (None, FindReturnShape::Scalar | FindReturnShape::Tuple) => 1,
            (None, _) => usize::MAX,
        };

        let req = HistoryStreamRequest {
            entity_id: e_const,
            attr_id: attr.id,
            value_type: &attr.value_type,
            is_many: attr.cardinality == Cardinality::Many,
            v_lit: v_lit.as_ref(),
            tx_const,
            op_const,
            as_of_tx: self.as_of_tx,
            as_of_tx_time: self.as_of_tx_time,
            offset,
            limit: eff_limit,
            deadline,
            batch_size: SCAN_BATCH_SIZE,
        };

        // --- Sub-Case A: Single Ungrouped `count`/`count-distinct` on `?e` or `?tx` ---
        if query.find.len() == 1
            && query.with_vars.is_empty()
            && let FindSpec::Aggregate {
                func,
                arg,
                param: None,
            } = &query.find[0]
        {
            let kind = AggKind::parse(func, None)?;
            if !is_pattern_var(arg.as_str()) {
                return Err(MesoError::PlanError(format!(
                    "Unbound aggregate variable: {arg}"
                )));
            }
            if !matches!(kind, AggKind::Count | AggKind::CountDistinct) {
                return Ok(None);
            }
            let count_tx = if e_var == Some(arg.as_str()) {
                false
            } else if tx_var == Some(arg.as_str()) {
                true
            } else {
                return Ok(None);
            };

            let default_fields = vec![Field::new(
                format!("{}_{}", func, arg.replace('?', "")),
                DataType::Int64,
                true,
            )];

            if offset > 0 || query.limit == Some(0) {
                let empty_col: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
                return Ok(Some(Self::finalize_output_batch(
                    query,
                    vec![empty_col],
                    default_fields,
                )?));
            }

            let count = if impossible_predicate {
                0
            } else {
                temporal::count_history_distinct_u64(
                    &self.view.compacted_meta,
                    &self.view.volatile_meta,
                    &self.view.ram_batches,
                    &req,
                    count_tx,
                )?
            };

            let col: ArrayRef = Arc::new(Int64Array::from(vec![count.cast_signed()]));
            return Ok(Some(Self::finalize_output_batch(
                query,
                vec![col],
                default_fields,
            )?));
        }

        // --- Sub-Case B: Direct Columnar History Projection Streamer ---
        if !query
            .find
            .iter()
            .all(|fs| matches!(fs, FindSpec::Variable(_)))
        {
            return Ok(None);
        }

        let mut proj_cols = Vec::with_capacity(query.find.len());
        let mut default_fields = Vec::with_capacity(query.find.len());
        let mut find_has_e = false;
        let mut find_has_v = false;
        let mut find_has_tx = false;
        let mut find_has_op = false;

        for fs in &query.find {
            let FindSpec::Variable(vname) = fs else {
                unreachable!();
            };
            let s = vname.as_str();
            if e_var == Some(s) {
                find_has_e = true;
                proj_cols.push(HistoryColSpec::Entity);
                default_fields.push(Field::new(vname.replace('?', ""), DataType::UInt64, true));
            } else if v_var == Some(s) {
                find_has_v = true;
                proj_cols.push(HistoryColSpec::Value);
                default_fields.push(Field::new(
                    vname.replace('?', ""),
                    value_type_to_arrow_datatype(&attr.value_type),
                    true,
                ));
            } else if tx_var == Some(s) {
                find_has_tx = true;
                proj_cols.push(HistoryColSpec::Tx);
                default_fields.push(Field::new(vname.replace('?', ""), DataType::UInt64, true));
            } else if op_var == Some(s) {
                find_has_op = true;
                proj_cols.push(HistoryColSpec::Op);
                default_fields.push(Field::new(vname.replace('?', ""), DataType::Boolean, true));
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in find: {vname}"
                )));
            }
        }

        let with_has = |var_opt: Option<&str>| {
            var_opt.is_some_and(|v| query.with_vars.iter().any(|w| w.as_str() == v))
        };
        let e_covered = e_const.is_some() || find_has_e || with_has(e_var);
        let tx_covered = tx_const.is_some() || find_has_tx || with_has(tx_var);
        let op_covered = op_const.is_some() || find_has_op || with_has(op_var);

        if !(e_covered && tx_covered && op_covered) {
            return Ok(None);
        }

        let need_v_for_dedup = v_lit.is_none() && (find_has_v || with_has(v_var));

        let columns = if impossible_predicate || eff_limit == 0 {
            let empty_req = HistoryStreamRequest { limit: 0, ..req };
            temporal::stream_history_columns(
                &self.view.compacted_meta,
                &self.view.volatile_meta,
                &self.view.ram_batches,
                &empty_req,
                &proj_cols,
                need_v_for_dedup,
            )?
        } else {
            if !temporal::history_sources_tx_disjoint(
                &self.view.compacted_meta,
                &self.view.volatile_meta,
                &self.view.ram_batches,
            ) {
                return Ok(None);
            }
            temporal::stream_history_columns(
                &self.view.compacted_meta,
                &self.view.volatile_meta,
                &self.view.ram_batches,
                &req,
                &proj_cols,
                need_v_for_dedup,
            )?
        };

        Ok(Some(Self::finalize_output_batch(
            query,
            columns,
            default_fields,
        )?))
    }

    // =========================================================================
    // MVCC-Exact RoaringTreemap Conjunction & Direct Arrow Fast Paths (Phase 6A)

    /// Executes single-entity Now-mode equality conjunctions by intersecting `RoaringTreemap` bitmaps in ascending cardinality order.
    fn try_bitmap_fast_path(
        &self,
        query: &Query,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<RecordBatch>>, MesoError> {
        #[derive(Clone, Copy)]
        enum FindSource {
            Entity,
            Fetch(usize),
        }

        if query.find.is_empty() || query.where_clauses.is_empty() || !query.order_by.is_empty() {
            return Ok(None);
        }

        let mut entity_var: Option<&str> = None;
        let mut eq_preds: Vec<(Arc<Attribute>, Value)> = Vec::new();
        let mut fetches: Vec<(&str, Arc<Attribute>)> = Vec::new();
        let mut fetch_vars_seen: AHashSet<&str> = AHashSet::new();
        let mut impossible_predicate = false;

        for clause in &query.where_clauses {
            let WhereClause::DataPattern {
                src: None,
                e: Term::Variable(e_var),
                a: Term::Keyword(a_kw),
                v,
                tx: None,
                op: None,
            } = clause
            else {
                return Ok(None);
            };

            match entity_var {
                None => entity_var = Some(e_var.as_str()),
                Some(prev) if prev == e_var.as_str() => {}
                Some(_) => return Ok(None),
            }

            let a_id = active_schema
                .get_id(a_kw)
                .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {a_kw}")))?;
            let attr = active_schema
                .get_by_id(a_id)
                .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute id: {a_id}")))?;

            if is_literal_term(v) {
                if let Some(coerced) = coerce_literal_for_attr(v, &attr.value_type) {
                    eq_preds.push((attr, coerced));
                } else {
                    impossible_predicate = true;
                }
            } else if let Term::Variable(v_var) = v {
                if attr.cardinality != Cardinality::One
                    || v_var.as_str() == e_var.as_str()
                    || !fetch_vars_seen.insert(v_var.as_str())
                {
                    return Ok(None);
                }
                fetches.push((v_var.as_str(), attr));
            } else {
                return Ok(None);
            }
        }

        let Some(e_var) = entity_var else {
            return Ok(None);
        };
        if eq_preds.is_empty() && !impossible_predicate {
            return Ok(None);
        }

        // Validate `:with` variables upfront before any short-circuit
        for wv in &query.with_vars {
            if wv.as_str() != e_var && !fetch_vars_seen.contains(wv.as_str()) {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in :with: {wv}"
                )));
            }
        }

        // Helper to intersect sorted equality predicates into a single RoaringTreemap
        let intersect_predicates =
            |preds: &mut [(Arc<Attribute>, Value)]| -> Result<RoaringTreemap, MesoError> {
                preds.sort_unstable_by_key(|(attr, val)| {
                    self.view.bitmap_index.cardinality(attr.id, val)
                });
                let (first_attr, first_val) = &preds[0];
                let mut acc = self.view.now_bitmap_for(
                    first_attr.id,
                    first_attr.cardinality == Cardinality::Many,
                    first_val,
                )?;
                for (attr, val) in &preds[1..] {
                    check_deadline(deadline)?;
                    if acc.is_empty() {
                        break;
                    }
                    let next = self.view.now_bitmap_for(
                        attr.id,
                        attr.cardinality == Cardinality::Many,
                        val,
                    )?;
                    acc &= next;
                }
                Ok(acc)
            };

        // --- Case A: Pure Count (`[:find (count ?e) :where ...]` with m == 0) ---
        if fetches.is_empty()
            && query.find.len() == 1
            && let FindSpec::Aggregate {
                func,
                arg,
                param: None,
            } = &query.find[0]
        {
            if arg.as_str() != e_var {
                return Err(MesoError::PlanError(format!(
                    "Unbound aggregate variable: {arg}"
                )));
            }
            let kind = AggKind::parse(func, None)?;
            if !matches!(kind, AggKind::Count | AggKind::CountDistinct) {
                return Ok(None);
            }

            let default_fields = vec![Field::new(
                format!("{}_{}", func, e_var.replace('?', "")),
                DataType::Int64,
                true,
            )];

            let offset = query.offset.unwrap_or(0);
            if offset > 0 || query.limit == Some(0) {
                let empty_col: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
                return Ok(Some(Self::finalize_output_batch(
                    query,
                    vec![empty_col],
                    default_fields,
                )?));
            }

            let count: u64 = if impossible_predicate {
                0
            } else if eq_preds.len() == 2 && self.view.ram_overlay.aevt.is_empty() {
                let b1 = self
                    .view
                    .bitmap_index
                    .get(eq_preds[0].0.id, &eq_preds[0].1)?;
                let b2 = self
                    .view
                    .bitmap_index
                    .get(eq_preds[1].0.id, &eq_preds[1].1)?;
                match (b1, b2) {
                    (Some(t1), Some(t2)) => t1.intersection_len(&t2),
                    _ => 0,
                }
            } else {
                intersect_predicates(&mut eq_preds)?.len()
            };

            let col: ArrayRef = Arc::new(Int64Array::from(vec![count.cast_signed()]));
            return Ok(Some(Self::finalize_output_batch(
                query,
                vec![col],
                default_fields,
            )?));
        }

        // Cases B & C only project plain variables
        if !query
            .find
            .iter()
            .all(|fs| matches!(fs, FindSpec::Variable(_)))
        {
            return Ok(None);
        }

        // Validate every `:find` variable upfront
        for fs in &query.find {
            if let FindSpec::Variable(v) = fs
                && v.as_str() != e_var
                && !fetch_vars_seen.contains(v.as_str())
            {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in find: {v}"
                )));
            }
        }

        let offset = query.offset.unwrap_or(0);
        let eff_limit = match (query.limit, query.find_shape) {
            (Some(l), FindReturnShape::Scalar | FindReturnShape::Tuple) => l.min(1),
            (Some(l), _) => l,
            (None, FindReturnShape::Scalar | FindReturnShape::Tuple) => 1,
            (None, _) => usize::MAX,
        };

        // --- Case B: Pure Entity ID Projection (`[:find ?e ...]` with m == 0) ---
        if fetches.is_empty() {
            let default_fields: Vec<Field> = query
                .find
                .iter()
                .map(|_| Field::new(e_var.replace('?', ""), DataType::UInt64, true))
                .collect();

            if impossible_predicate || eff_limit == 0 {
                let empty_cols: Vec<ArrayRef> = (0..query.find.len())
                    .map(|_| Arc::new(UInt64Array::from(Vec::<u64>::new())) as ArrayRef)
                    .collect();
                return Ok(Some(Self::finalize_output_batch(
                    query,
                    empty_cols,
                    default_fields,
                )?));
            }

            let treemap = intersect_predicates(&mut eq_preds)?;
            if treemap.is_empty() || (offset as u64) >= treemap.len() {
                let empty_cols: Vec<ArrayRef> = (0..query.find.len())
                    .map(|_| Arc::new(UInt64Array::from(Vec::<u64>::new())) as ArrayRef)
                    .collect();
                return Ok(Some(Self::finalize_output_batch(
                    query,
                    empty_cols,
                    default_fields,
                )?));
            }

            let primary: ArrayRef = Arc::new(UInt64Array::from_iter_values(
                treemap.iter().skip(offset).take(eff_limit),
            ));
            let columns: Vec<ArrayRef> = (0..query.find.len())
                .map(|_| Arc::clone(&primary))
                .collect();
            return Ok(Some(Self::finalize_output_batch(
                query,
                columns,
                default_fields,
            )?));
        }

        // --- Case C: Bitmap-Seeded Attribute Join (m >= 1) ---
        let mut find_sources = Vec::with_capacity(query.find.len());
        let mut default_fields = Vec::with_capacity(query.find.len());
        for fs in &query.find {
            let FindSpec::Variable(v) = fs else {
                unreachable!();
            };
            if v.as_str() == e_var {
                find_sources.push(FindSource::Entity);
                default_fields.push(Field::new(v.replace('?', ""), DataType::UInt64, true));
            } else {
                let f_idx = fetches
                    .iter()
                    .position(|(fv, _)| *fv == v.as_str())
                    .expect("validated fetch var");
                find_sources.push(FindSource::Fetch(f_idx));
                default_fields.push(Field::new(
                    v.replace('?', ""),
                    value_type_to_arrow_datatype(&fetches[f_idx].1.value_type),
                    true,
                ));
            }
        }

        if impossible_predicate || eff_limit == 0 {
            let empty_cols: Vec<ArrayRef> = find_sources
                .iter()
                .map(|src| match *src {
                    FindSource::Entity => TypedColBuilder::new_entity(0).finish(),
                    FindSource::Fetch(i) => {
                        TypedColBuilder::new_for_value_type(&fetches[i].1.value_type, 0).finish()
                    }
                })
                .collect();
            return Ok(Some(Self::finalize_output_batch(
                query,
                empty_cols,
                default_fields,
            )?));
        }

        let treemap = intersect_predicates(&mut eq_preds)?;
        if treemap.is_empty() {
            let empty_cols: Vec<ArrayRef> = find_sources
                .iter()
                .map(|src| match *src {
                    FindSource::Entity => TypedColBuilder::new_entity(0).finish(),
                    FindSource::Fetch(i) => {
                        TypedColBuilder::new_for_value_type(&fetches[i].1.value_type, 0).finish()
                    }
                })
                .collect();
            return Ok(Some(Self::finalize_output_batch(
                query,
                empty_cols,
                default_fields,
            )?));
        }

        let e_in_find_or_with = find_sources.iter().any(|s| matches!(s, FindSource::Entity))
            || query.with_vars.iter().any(|wv| wv.as_str() == e_var);
        let unique_in_find_or_with = fetches.iter().enumerate().any(|(i, (vname, attr))| {
            attr.is_unique()
                && (find_sources
                    .iter()
                    .any(|s| matches!(s, FindSource::Fetch(fi) if *fi == i))
                    || query.with_vars.iter().any(|wv| wv.as_str() == *vname))
        });
        let needs_dedup = !e_in_find_or_with && !unique_in_find_or_with;

        let cap = usize::try_from(treemap.len())
            .unwrap_or(65_536)
            .min(eff_limit)
            .min(65_536);
        let ram_eavt_empty = self.view.ram_overlay.eavt.is_empty();

        // Ultra-fast specialized path for single-String dedup projection (e.g. Bench #5):
        // avoids allocating intermediate `Value` or `Vec<Value>` per row.
        if needs_dedup
            && query.with_vars.is_empty()
            && find_sources.len() == 1
            && let FindSource::Fetch(proj_idx) = find_sources[0]
            && matches!(
                fetches[proj_idx].1.value_type,
                ValueType::String | ValueType::Keyword
            )
        {
            let mut str_builder = StringBuilder::with_capacity(cap, cap * 16);
            let mut seen_strs: AHashSet<String> = AHashSet::with_capacity(cap);
            let mut matched_seen = 0usize;
            let mut emitted = 0usize;
            let proj_attr_id = fetches[proj_idx].1.id;

            'entity_str: for (iter_idx, e) in treemap.iter().enumerate() {
                if (iter_idx & 0xFF) == 0 {
                    check_deadline(deadline)?;
                }

                // Verify existence of any non-projected fetch attributes first
                for (fi, (_, attr)) in fetches.iter().enumerate() {
                    if fi == proj_idx {
                        continue;
                    }
                    if !self.now_has_one_fast(e, attr.id, ram_eavt_empty)? {
                        continue 'entity_str;
                    }
                }

                // Probe projected string/keyword attribute with zero-alloc SSO path
                let owned_opt: Option<String>;
                let cell_storage: CellValue;
                let str_ref: &str;
                if !ram_eavt_empty
                    && let Some(ram_entry) = self.view.ram_overlay.eavt.get(&(e, proj_attr_id, 0))
                {
                    match ram_entry {
                        Some(Value::String(s) | Value::Keyword(s)) => {
                            str_ref = s.as_str();
                        }
                        _ => continue 'entity_str,
                    }
                } else {
                    let Some(cell) = self.view.eavt_index.get_one_cell(e, proj_attr_id)? else {
                        continue 'entity_str;
                    };
                    if cell.inline_len != INLINE_LEN_OVERFLOW
                        && (cell.type_tag == TAG_STRING || cell.type_tag == TAG_KEYWORD)
                    {
                        let len = cell.inline_len as usize;
                        if len > INLINE_SSO_CAP {
                            return Err(MesoError::CorruptedData(format!(
                                "CellValue inline_len {len} exceeds INLINE_SSO_CAP ({INLINE_SSO_CAP})"
                            )));
                        }
                        cell_storage = cell;
                        str_ref =
                            std::str::from_utf8(&cell_storage.payload[..len]).map_err(|_| {
                                MesoError::CorruptedData("Invalid UTF-8 in inline CellValue".into())
                            })?;
                    } else {
                        match self.view.eavt_index.core.decode_value(&cell)? {
                            Value::String(s) | Value::Keyword(s) => {
                                owned_opt = Some(s);
                                str_ref = owned_opt.as_deref().unwrap();
                            }
                            _ => continue 'entity_str,
                        }
                    }
                }

                if seen_strs.contains(str_ref) {
                    continue 'entity_str;
                }
                seen_strs.insert(str_ref.to_string());

                if matched_seen < offset {
                    matched_seen += 1;
                    continue 'entity_str;
                }
                str_builder.append_value(str_ref);
                matched_seen += 1;
                emitted += 1;
                if emitted >= eff_limit {
                    break;
                }
            }

            let col: ArrayRef = Arc::new(str_builder.finish());
            return Ok(Some(Self::finalize_output_batch(
                query,
                vec![col],
                default_fields,
            )?));
        }

        // General Case C path: typed Arrow builders for all ValueTypes with optional dedup
        let mut builders: Vec<TypedColBuilder> = find_sources
            .iter()
            .map(|src| match *src {
                FindSource::Entity => TypedColBuilder::new_entity(cap),
                FindSource::Fetch(i) => {
                    TypedColBuilder::new_for_value_type(&fetches[i].1.value_type, cap)
                }
            })
            .collect();

        // Dedup key fetch indices (projected fetch cols + `:with` fetch cols) when `needs_dedup`
        let mut dedup_fetch_indices: Vec<usize> = Vec::new();
        if needs_dedup {
            for src in &find_sources {
                if let FindSource::Fetch(fi) = *src
                    && !dedup_fetch_indices.contains(&fi)
                {
                    dedup_fetch_indices.push(fi);
                }
            }
            for wv in &query.with_vars {
                if let Some(fi) = fetches.iter().position(|(fv, _)| *fv == wv.as_str())
                    && !dedup_fetch_indices.contains(&fi)
                {
                    dedup_fetch_indices.push(fi);
                }
            }
        }

        let mut seen_tuples: AHashSet<Vec<Value>> = if needs_dedup {
            AHashSet::with_capacity(cap)
        } else {
            AHashSet::new()
        };
        let mut probed: Vec<ProbedCell<'_>> = Vec::with_capacity(fetches.len());
        let mut dedup_key: Vec<Value> = Vec::with_capacity(dedup_fetch_indices.len());
        let mut matched_seen = 0usize;
        let mut emitted = 0usize;

        'entity_loop: for (iter_idx, e) in treemap.iter().enumerate() {
            if (iter_idx & 0xFF) == 0 {
                check_deadline(deadline)?;
            }

            probed.clear();
            for (_, attr) in &fetches {
                if !ram_eavt_empty
                    && let Some(ram_entry) = self.view.ram_overlay.eavt.get(&(e, attr.id, 0))
                {
                    match ram_entry {
                        Some(v) => probed.push(ProbedCell::Ram(v)),
                        None => continue 'entity_loop,
                    }
                } else {
                    let Some(cell) = self.view.eavt_index.get_one_cell(e, attr.id)? else {
                        continue 'entity_loop;
                    };
                    probed.push(ProbedCell::Disk(cell));
                }
            }

            if needs_dedup {
                dedup_key.clear();
                for &fi in &dedup_fetch_indices {
                    let val = match &probed[fi] {
                        ProbedCell::Ram(v) => (*v).clone(),
                        ProbedCell::Disk(cell) => self.view.eavt_index.core.decode_value(cell)?,
                    };
                    dedup_key.push(val);
                }
                if !seen_tuples.insert(dedup_key.clone()) {
                    continue 'entity_loop;
                }
            }

            if matched_seen < offset {
                matched_seen += 1;
                continue 'entity_loop;
            }

            for (builder, src) in builders.iter_mut().zip(find_sources.iter()) {
                match *src {
                    FindSource::Entity => builder.append_entity(e),
                    FindSource::Fetch(fi) => match &probed[fi] {
                        ProbedCell::Ram(v) => builder.append_value(v)?,
                        ProbedCell::Disk(cell) => {
                            builder.append_disk_cell(cell, self.view)?;
                        }
                    },
                }
            }

            matched_seen += 1;
            emitted += 1;
            if emitted >= eff_limit {
                break;
            }
        }

        let columns: Vec<ArrayRef> = builders.into_iter().map(TypedColBuilder::finish).collect();
        Ok(Some(Self::finalize_output_batch(
            query,
            columns,
            default_fields,
        )?))
    }

    #[inline]
    fn now_has_one_fast(
        &self,
        e: EntityId,
        a: AttributeId,
        ram_eavt_empty: bool,
    ) -> Result<bool, MesoError> {
        if !ram_eavt_empty && let Some(ram_entry) = self.view.ram_overlay.eavt.get(&(e, a, 0)) {
            return Ok(ram_entry.is_some());
        }
        Ok(self.view.eavt_index.get_one_cell(e, a)?.is_some())
    }

    // =========================================================================
    // 1-Hop `Ref` Star-Join Streaming Fast-Path (Phase 6C)
    // =========================================================================

    /// Streams 1-hop `Ref` star joins by seeding from the smaller bitmap side and probing a cached `CsrGraph`.
    fn try_bitmap_ref_join_fast_path(
        &self,
        query: &Query,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<RecordBatch>>, MesoError> {
        enum RefJoinDedup {
            None,
            StrAndPrim64 {
                str_src: RefJoinFindSrc,
                prim_src: RefJoinFindSrc,
                seen: AHashMap<u64, Vec<Box<str>>>,
            },
            General {
                keys: Vec<RefJoinFindSrc>,
                seen: AHashSet<Vec<Value>>,
                scratch: Vec<Value>,
            },
        }

        if !query.order_by.is_empty()
            || query.find.is_empty()
            || query.where_clauses.len() < 2
            || !query
                .find
                .iter()
                .all(|fs| matches!(fs, FindSpec::Variable(_)))
        {
            return Ok(None);
        }

        // First pass: verify all clauses are simple DataPatterns with exactly 2 distinct entity vars.
        let mut ent_a: Option<&str> = None;
        let mut ent_b: Option<&str> = None;
        for clause in &query.where_clauses {
            let WhereClause::DataPattern {
                src: None,
                e: Term::Variable(e_var),
                a: Term::Keyword(_),
                tx: None,
                op: None,
                ..
            } = clause
            else {
                return Ok(None);
            };
            let es = e_var.as_str();
            if ent_a.is_none() {
                ent_a = Some(es);
            } else if ent_a != Some(es) && ent_b.is_none() {
                ent_b = Some(es);
            } else if ent_a != Some(es) && ent_b != Some(es) {
                return Ok(None);
            }
        }
        let (Some(e_a), Some(e_b)) = (ent_a, ent_b) else {
            return Ok(None);
        };

        let mut preds_a: Vec<(Arc<Attribute>, Value)> = Vec::new();
        let mut preds_b: Vec<(Arc<Attribute>, Value)> = Vec::new();
        let mut fetches_a: Vec<(&str, Arc<Attribute>)> = Vec::new();
        let mut fetches_b: Vec<(&str, Arc<Attribute>)> = Vec::new();
        let mut fetch_vars_seen: AHashSet<&str> = AHashSet::new();
        let mut join_edge: Option<(Arc<Attribute>, bool)> = None; // (ref_attr, src_is_a)
        let mut impossible_a = false;
        let mut impossible_b = false;

        for clause in &query.where_clauses {
            let WhereClause::DataPattern {
                e: Term::Variable(e_var),
                a: Term::Keyword(a_kw),
                v,
                ..
            } = clause
            else {
                unreachable!();
            };

            let a_id = active_schema
                .get_id(a_kw)
                .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {a_kw}")))?;
            let attr = active_schema
                .get_by_id(a_id)
                .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute id: {a_id}")))?;

            let on_a = e_var.as_str() == e_a;
            if is_literal_term(v) {
                if let Some(coerced) = coerce_literal_for_attr(v, &attr.value_type) {
                    if on_a {
                        preds_a.push((attr, coerced));
                    } else {
                        preds_b.push((attr, coerced));
                    }
                } else if on_a {
                    impossible_a = true;
                } else {
                    impossible_b = true;
                }
            } else if let Term::Variable(v_var) = v {
                let vs = v_var.as_str();
                if (on_a && vs == e_b) || (!on_a && vs == e_a) {
                    if attr.value_type != ValueType::Ref || join_edge.is_some() {
                        return Ok(None);
                    }
                    join_edge = Some((attr, on_a));
                } else if vs == e_a || vs == e_b {
                    return Ok(None);
                } else {
                    if attr.cardinality != Cardinality::One || !fetch_vars_seen.insert(vs) {
                        return Ok(None);
                    }
                    if on_a {
                        fetches_a.push((vs, attr));
                    } else {
                        fetches_b.push((vs, attr));
                    }
                }
            } else {
                return Ok(None);
            }
        }

        let Some((ref_attr, ref_src_is_a)) = join_edge else {
            return Ok(None);
        };
        let a_has_lit = !preds_a.is_empty() || impossible_a;
        let b_has_lit = !preds_b.is_empty() || impossible_b;
        if !a_has_lit && !b_has_lit {
            return Ok(None);
        }

        // Choose seed entity side (prefer side with literal predicates, or smaller bitmap estimate).
        let seed_is_a = if a_has_lit && !b_has_lit {
            true
        } else if !a_has_lit && b_has_lit {
            false
        } else {
            let est_a = if impossible_a {
                0
            } else {
                preds_a
                    .iter()
                    .map(|(a, v)| self.view.bitmap_index.cardinality(a.id, v))
                    .min()
                    .unwrap_or(u64::MAX)
            };
            let est_b = if impossible_b {
                0
            } else {
                preds_b
                    .iter()
                    .map(|(a, v)| self.view.bitmap_index.cardinality(a.id, v))
                    .min()
                    .unwrap_or(u64::MAX)
            };
            est_a <= est_b
        };

        let (
            e_seed,
            mut seed_preds,
            seed_fetches,
            e_other,
            mut other_preds,
            other_fetches,
            seed_is_ref_src,
        ) = if seed_is_a {
            (
                e_a,
                preds_a,
                fetches_a,
                e_b,
                preds_b,
                fetches_b,
                ref_src_is_a,
            )
        } else {
            (
                e_b,
                preds_b,
                fetches_b,
                e_a,
                preds_a,
                fetches_a,
                !ref_src_is_a,
            )
        };

        // Upfront validation of FindReturnShape, return_keys, :with, and :find boundness.
        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Collection
        ) && query.find.len() != 1
        {
            return Err(MesoError::InvalidQuery(format!(
                "{:?} :find shape requires exactly 1 projection element, got {}",
                query.find_shape,
                query.find.len()
            )));
        }
        if let Some(ref rk) = query.return_keys {
            if query.find_shape != FindReturnShape::Relation {
                return Err(MesoError::InvalidQuery(
                    ":keys/:strs/:syms can only be used with relation :find shape".into(),
                ));
            }
            if rk.names().len() != query.find.len() {
                return Err(MesoError::InvalidQuery(format!(
                    "Return keys count ({}) does not match :find count ({})",
                    rk.names().len(),
                    query.find.len()
                )));
            }
        }

        let resolve_var_src = |vname: &str| -> Option<RefJoinFindSrc> {
            if vname == e_seed {
                Some(RefJoinFindSrc::SeedEntity)
            } else if vname == e_other {
                Some(RefJoinFindSrc::OtherEntity)
            } else if let Some(i) = seed_fetches.iter().position(|(fv, _)| *fv == vname) {
                Some(RefJoinFindSrc::SeedFetch(i))
            } else {
                other_fetches
                    .iter()
                    .position(|(fv, _)| *fv == vname)
                    .map(RefJoinFindSrc::OtherFetch)
            }
        };

        let mut with_srcs = Vec::with_capacity(query.with_vars.len());
        for wv in &query.with_vars {
            let Some(src) = resolve_var_src(wv.as_str()) else {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in :with: {wv}"
                )));
            };
            with_srcs.push(src);
        }

        let mut find_sources = Vec::with_capacity(query.find.len());
        let mut default_fields = Vec::with_capacity(query.find.len());
        for fs in &query.find {
            let FindSpec::Variable(v) = fs else {
                unreachable!();
            };
            let Some(src) = resolve_var_src(v.as_str()) else {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in find: {v}"
                )));
            };
            let dt = match src {
                RefJoinFindSrc::SeedEntity | RefJoinFindSrc::OtherEntity => DataType::UInt64,
                RefJoinFindSrc::SeedFetch(i) => {
                    value_type_to_arrow_datatype(&seed_fetches[i].1.value_type)
                }
                RefJoinFindSrc::OtherFetch(i) => {
                    value_type_to_arrow_datatype(&other_fetches[i].1.value_type)
                }
            };
            find_sources.push(src);
            default_fields.push(Field::new(v.replace('?', ""), dt, true));
        }

        let make_empty_cols = || -> Vec<ArrayRef> {
            find_sources
                .iter()
                .map(|src| match *src {
                    RefJoinFindSrc::SeedEntity | RefJoinFindSrc::OtherEntity => {
                        TypedColBuilder::new_entity(0).finish()
                    }
                    RefJoinFindSrc::SeedFetch(i) => {
                        TypedColBuilder::new_for_value_type(&seed_fetches[i].1.value_type, 0)
                            .finish()
                    }
                    RefJoinFindSrc::OtherFetch(i) => {
                        TypedColBuilder::new_for_value_type(&other_fetches[i].1.value_type, 0)
                            .finish()
                    }
                })
                .collect()
        };

        let offset = query.offset.unwrap_or(0);
        let eff_limit = match (query.limit, query.find_shape) {
            (Some(l), FindReturnShape::Scalar | FindReturnShape::Tuple) => l.min(1),
            (Some(l), _) => l,
            (None, FindReturnShape::Scalar | FindReturnShape::Tuple) => 1,
            (None, _) => usize::MAX,
        };

        if impossible_a || impossible_b || eff_limit == 0 {
            return Ok(Some(Self::finalize_output_batch(
                query,
                make_empty_cols(),
                default_fields,
            )?));
        }

        let intersect_preds =
            |preds: &mut [(Arc<Attribute>, Value)]| -> Result<RoaringTreemap, MesoError> {
                preds.sort_unstable_by_key(|(attr, val)| {
                    self.view.bitmap_index.cardinality(attr.id, val)
                });
                let (first_attr, first_val) = &preds[0];
                let mut acc = self.view.now_bitmap_for(
                    first_attr.id,
                    first_attr.cardinality == Cardinality::Many,
                    first_val,
                )?;
                for (attr, val) in &preds[1..] {
                    check_deadline(deadline)?;
                    if acc.is_empty() {
                        break;
                    }
                    let next = self.view.now_bitmap_for(
                        attr.id,
                        attr.cardinality == Cardinality::Many,
                        val,
                    )?;
                    acc &= next;
                }
                Ok(acc)
            };

        let seed_bm = intersect_preds(&mut seed_preds)?;
        if seed_bm.is_empty() {
            return Ok(Some(Self::finalize_output_batch(
                query,
                make_empty_cols(),
                default_fields,
            )?));
        }

        let other_bm = if other_preds.is_empty() {
            None
        } else {
            let bm = intersect_preds(&mut other_preds)?;
            if bm.is_empty() {
                return Ok(Some(Self::finalize_output_batch(
                    query,
                    make_empty_cols(),
                    default_fields,
                )?));
            }
            Some(bm)
        };

        let ref_is_many = ref_attr.cardinality == Cardinality::Many;
        let csr_opt = if let Some(cached) = self.view.get_cached_csr(ref_attr.id) {
            Some(cached)
        } else if seed_bm.len() >= CSR_BUILD_SEED_THRESHOLD {
            Some(self.view.get_or_build_csr(ref_attr.id, ref_is_many)?)
        } else {
            None
        };
        if csr_opt.as_ref().is_some_and(|csr| csr.num_edges() == 0) {
            return Ok(Some(Self::finalize_output_batch(
                query,
                make_empty_cols(),
                default_fields,
            )?));
        }

        // FD superkey coverage to decide whether deduplication can be skipped.
        let mut det: AHashSet<&str> = AHashSet::new();
        for fs in &query.find {
            if let FindSpec::Variable(v) = fs {
                det.insert(v.as_str());
            }
        }
        for wv in &query.with_vars {
            det.insert(wv.as_str());
        }
        let (ref_src_var, ref_dst_var) = if seed_is_ref_src {
            (e_seed, e_other)
        } else {
            (e_other, e_seed)
        };
        loop {
            let mut changed = false;
            if ref_attr.cardinality == Cardinality::One && det.contains(ref_src_var) {
                changed |= det.insert(ref_dst_var);
            }
            if ref_attr.is_unique() && det.contains(ref_dst_var) {
                changed |= det.insert(ref_src_var);
            }
            for &(fv, ref attr) in &seed_fetches {
                if attr.is_unique() && det.contains(fv) {
                    changed |= det.insert(e_seed);
                }
                if det.contains(e_seed) {
                    changed |= det.insert(fv);
                }
            }
            for &(fv, ref attr) in &other_fetches {
                if attr.is_unique() && det.contains(fv) {
                    changed |= det.insert(e_other);
                }
                if det.contains(e_other) {
                    changed |= det.insert(fv);
                }
            }
            if !changed {
                break;
            }
        }
        let needs_dedup = !(det.contains(e_seed) && det.contains(e_other));

        let cap = usize::try_from(seed_bm.len())
            .unwrap_or(65_536)
            .min(eff_limit)
            .min(65_536);
        let mut builders: Vec<TypedColBuilder> = find_sources
            .iter()
            .map(|src| match *src {
                RefJoinFindSrc::SeedEntity | RefJoinFindSrc::OtherEntity => {
                    TypedColBuilder::new_entity(cap)
                }
                RefJoinFindSrc::SeedFetch(i) => {
                    TypedColBuilder::new_for_value_type(&seed_fetches[i].1.value_type, cap)
                }
                RefJoinFindSrc::OtherFetch(i) => {
                    TypedColBuilder::new_for_value_type(&other_fetches[i].1.value_type, cap)
                }
            })
            .collect();

        let src_vtype = |src: RefJoinFindSrc| -> &ValueType {
            match src {
                RefJoinFindSrc::SeedEntity | RefJoinFindSrc::OtherEntity => &ValueType::Ref,
                RefJoinFindSrc::SeedFetch(i) => &seed_fetches[i].1.value_type,
                RefJoinFindSrc::OtherFetch(i) => &other_fetches[i].1.value_type,
            }
        };

        let mut dedup = if needs_dedup {
            let mut dedup_keys: Vec<RefJoinFindSrc> =
                Vec::with_capacity(find_sources.len() + with_srcs.len());
            for &s in find_sources.iter().chain(with_srcs.iter()) {
                if !dedup_keys.contains(&s) {
                    dedup_keys.push(s);
                }
            }
            let is_str = |vt: &ValueType| matches!(vt, ValueType::String | ValueType::Keyword);
            let is_prim64 = |vt: &ValueType| {
                matches!(vt, ValueType::Float64 | ValueType::Int64 | ValueType::Ref)
            };

            if dedup_keys.len() == 2 {
                let (k0, k1) = (dedup_keys[0], dedup_keys[1]);
                let (vt0, vt1) = (src_vtype(k0), src_vtype(k1));
                if is_str(vt0) && is_prim64(vt1) {
                    RefJoinDedup::StrAndPrim64 {
                        str_src: k0,
                        prim_src: k1,
                        seen: AHashMap::with_capacity(cap),
                    }
                } else if is_prim64(vt0) && is_str(vt1) {
                    RefJoinDedup::StrAndPrim64 {
                        str_src: k1,
                        prim_src: k0,
                        seen: AHashMap::with_capacity(cap),
                    }
                } else {
                    let n = dedup_keys.len();
                    RefJoinDedup::General {
                        keys: dedup_keys,
                        seen: AHashSet::with_capacity(cap),
                        scratch: Vec::with_capacity(n),
                    }
                }
            } else {
                let n = dedup_keys.len();
                RefJoinDedup::General {
                    keys: dedup_keys,
                    seen: AHashSet::with_capacity(cap),
                    scratch: Vec::with_capacity(n),
                }
            }
        } else {
            RefJoinDedup::None
        };

        let ram_eavt_empty = self.view.ram_overlay.eavt.is_empty();
        let mut seed_probed: Vec<ProbedCell<'_>> = Vec::with_capacity(seed_fetches.len());
        let mut other_probed: Vec<ProbedCell<'_>> = Vec::with_capacity(other_fetches.len());
        let mut nbr_scratch: Vec<EntityId> = Vec::new();
        let mut matched_seen = 0usize;
        let mut emitted = 0usize;

        'seed_loop: for (seed_idx, u) in seed_bm.iter().enumerate() {
            if (seed_idx & 0xFF) == 0 {
                check_deadline(deadline)?;
            }

            let neighbors: &[u64] = if let Some(ref csr) = csr_opt {
                if seed_is_ref_src {
                    csr.neighbors(u)
                } else {
                    csr.rev_neighbors(u)
                }
            } else {
                nbr_scratch.clear();
                if seed_is_ref_src {
                    if ref_is_many {
                        for val in self.view.now_get_many(u, ref_attr.id)? {
                            if let Value::Ref(target) = val {
                                nbr_scratch.push(target);
                            }
                        }
                        if nbr_scratch.len() > 1 {
                            nbr_scratch.sort_unstable();
                            nbr_scratch.dedup();
                        }
                    } else if let Some(Value::Ref(target)) =
                        self.view.now_get_one(u, ref_attr.id)?
                    {
                        nbr_scratch.push(target);
                    }
                } else {
                    self.view
                        .now_fill_reverse_refs(u, ref_attr.id, &mut nbr_scratch)?;
                }
                nbr_scratch.as_slice()
            };
            if neighbors.is_empty() {
                continue 'seed_loop;
            }

            seed_probed.clear();
            for (_, attr) in &seed_fetches {
                if !ram_eavt_empty
                    && let Some(ram_entry) = self.view.ram_overlay.eavt.get(&(u, attr.id, 0))
                {
                    match ram_entry {
                        Some(v) => seed_probed.push(ProbedCell::Ram(v)),
                        None => continue 'seed_loop,
                    }
                } else {
                    let Some(cell) = self.view.eavt_index.get_one_cell(u, attr.id)? else {
                        continue 'seed_loop;
                    };
                    seed_probed.push(ProbedCell::Disk(cell));
                }
            }

            'neighbor_loop: for (nbr_idx, &o) in neighbors.iter().enumerate() {
                if (nbr_idx & 0xFF) == 0 {
                    check_deadline(deadline)?;
                }
                if let Some(ref obm) = other_bm
                    && !obm.contains(o)
                {
                    continue 'neighbor_loop;
                }

                other_probed.clear();
                for (_, attr) in &other_fetches {
                    if !ram_eavt_empty
                        && let Some(ram_entry) = self.view.ram_overlay.eavt.get(&(o, attr.id, 0))
                    {
                        match ram_entry {
                            Some(v) => other_probed.push(ProbedCell::Ram(v)),
                            None => continue 'neighbor_loop,
                        }
                    } else {
                        let Some(cell) = self.view.eavt_index.get_one_cell(o, attr.id)? else {
                            continue 'neighbor_loop;
                        };
                        other_probed.push(ProbedCell::Disk(cell));
                    }
                }

                match &mut dedup {
                    RefJoinDedup::None => {}
                    RefJoinDedup::StrAndPrim64 {
                        str_src,
                        prim_src,
                        seen,
                    } => {
                        let prim_bits =
                            extract_ref_join_prim64(*prim_src, u, o, &seed_probed, &other_probed)?;
                        let mut owned_str: Option<String> = None;
                        let s_ref = extract_ref_join_str(
                            *str_src,
                            &seed_probed,
                            &other_probed,
                            self.view,
                            &mut owned_str,
                        )?;
                        let bucket = seen.entry(prim_bits).or_default();
                        if bucket.iter().any(|existing| existing.as_ref() == s_ref) {
                            continue 'neighbor_loop;
                        }
                        bucket.push(s_ref.into());
                    }
                    RefJoinDedup::General {
                        keys,
                        seen,
                        scratch,
                    } => {
                        scratch.clear();
                        for &ksrc in keys.iter() {
                            scratch.push(decode_ref_join_src(
                                ksrc,
                                u,
                                o,
                                &seed_probed,
                                &other_probed,
                                self.view,
                            )?);
                        }
                        if !seen.insert(scratch.clone()) {
                            continue 'neighbor_loop;
                        }
                    }
                }

                if matched_seen < offset {
                    matched_seen += 1;
                    continue 'neighbor_loop;
                }

                for (builder, src) in builders.iter_mut().zip(find_sources.iter()) {
                    match *src {
                        RefJoinFindSrc::SeedEntity => builder.append_entity(u),
                        RefJoinFindSrc::OtherEntity => builder.append_entity(o),
                        RefJoinFindSrc::SeedFetch(fi) => match &seed_probed[fi] {
                            ProbedCell::Ram(v) => builder.append_value(v)?,
                            ProbedCell::Disk(cell) => builder.append_disk_cell(cell, self.view)?,
                        },
                        RefJoinFindSrc::OtherFetch(fi) => match &other_probed[fi] {
                            ProbedCell::Ram(v) => builder.append_value(v)?,
                            ProbedCell::Disk(cell) => builder.append_disk_cell(cell, self.view)?,
                        },
                    }
                }

                matched_seen += 1;
                emitted += 1;
                if emitted >= eff_limit {
                    break 'seed_loop;
                }
            }
        }

        let columns: Vec<ArrayRef> = builders.into_iter().map(TypedColBuilder::finish).collect();
        Ok(Some(Self::finalize_output_batch(
            query,
            columns,
            default_fields,
        )?))
    }

    // =========================================================================
    // Direct RankCsr Transitive-Closure Fast-Path (Phase 6C Tier A)
    // =========================================================================

    /// Executes binary `Ref` transitive-closure rules directly on `RankCsr` via 1+-hop BFS without full closure materialization.
    fn try_transitive_closure_fast_path(
        &self,
        query: &Query,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<RecordBatch>>, MesoError> {
        #[derive(Clone, Copy)]
        enum TcArg<'t> {
            Var(&'t str),
            Blank,
            Const(u64),
        }

        #[derive(Clone, Copy)]
        enum TcFindSlot {
            Arg0,
            Arg1,
        }

        fn parse_arg<'t>(term: &'t Term, impossible: &mut bool) -> Option<TcArg<'t>> {
            match term {
                Term::Variable(v) => Some(TcArg::Var(v.as_str())),
                Term::Blank => Some(TcArg::Blank),
                Term::Integer(i) => {
                    if *i >= 0 {
                        Some(TcArg::Const((*i).cast_unsigned()))
                    } else {
                        *impossible = true;
                        Some(TcArg::Blank)
                    }
                }
                Term::String(_)
                | Term::Float(_)
                | Term::Boolean(_)
                | Term::Keyword(_)
                | Term::Timestamp(_)
                | Term::Uuid(_) => {
                    *impossible = true;
                    Some(TcArg::Blank)
                }
                Term::Vector(_) | Term::LookupRef(_, _) | Term::DataSource(_) => None,
            }
        }

        if query.where_clauses.len() != 1 || !query.order_by.is_empty() || query.find.is_empty() {
            return Ok(None);
        }

        let WhereClause::RuleExpr { rule_name, args } = &query.where_clauses[0] else {
            return Ok(None);
        };
        if args.len() != 2 {
            return Ok(None);
        }

        // Resolve RuleSet either from `self.ruleset` (no `:in` / inputs) or `:in [$] %` + Rules.
        let parsed_rs: Option<RuleSet>;
        let ruleset: &RuleSet = match &query.in_vars {
            None => {
                if !self.inputs.is_empty() {
                    return Ok(None);
                }
                let Some(rs) = self.ruleset.as_ref() else {
                    return Ok(None);
                };
                rs
            }
            Some(in_specs) => {
                let mut has_pct = false;
                let mut dollar_count = 0usize;
                for spec in in_specs {
                    match spec {
                        InSpec::DataSource(ds) if ds == "%" => {
                            if has_pct {
                                return Ok(None);
                            }
                            has_pct = true;
                        }
                        InSpec::DataSource(ds) if ds == "$" => {
                            dollar_count += 1;
                            if dollar_count > 1 {
                                return Ok(None);
                            }
                        }
                        _ => return Ok(None),
                    }
                }
                if !has_pct {
                    return Ok(None);
                }
                match self.inputs {
                    [QueryInput::Rules(rs_str)] => {
                        parsed_rs = Some(crate::parser::parse_ruleset(rs_str)?);
                        parsed_rs.as_ref().unwrap()
                    }
                    [] => {
                        let Some(rs) = self.ruleset.as_ref() else {
                            return Ok(None);
                        };
                        rs
                    }
                    _ => return Ok(None),
                }
            }
        };

        if ruleset.rules.len() != 2 {
            return Ok(None);
        }
        let defs: Vec<&RuleDef> = ruleset.rules.iter().collect();
        let active_schema = self.resolve_active_schema();
        let Some(spec) = detect_transitive_closure_rule(rule_name, &defs, |src_opt| {
            src_opt
                .is_none_or(|s| s == "$")
                .then_some(active_schema.as_ref())
        }) else {
            return Ok(None);
        };

        let mut impossible_arg = false;
        let Some(arg0) = parse_arg(&args[0], &mut impossible_arg) else {
            return Ok(None);
        };
        let Some(arg1) = parse_arg(&args[1], &mut impossible_arg) else {
            return Ok(None);
        };

        // Check `:find` shape compatibility before executing any graph traversal.
        let single_count_agg = if query.find.len() == 1
            && let FindSpec::Aggregate {
                func,
                arg,
                param: None,
            } = &query.find[0]
        {
            let kind = AggKind::parse(func, None)?;
            if matches!(kind, AggKind::Count | AggKind::CountDistinct) {
                Some((func.as_str(), arg.as_str(), kind))
            } else {
                return Ok(None);
            }
        } else {
            None
        };

        if single_count_agg.is_none()
            && !query
                .find
                .iter()
                .all(|fs| matches!(fs, FindSpec::Variable(_)))
        {
            return Ok(None);
        }

        // Upfront `:find` shape and `:return-keys` validation.
        if matches!(
            query.find_shape,
            FindReturnShape::Scalar | FindReturnShape::Collection
        ) && query.find.len() != 1
        {
            return Err(MesoError::InvalidQuery(format!(
                "{:?} :find shape requires exactly 1 projection element, got {}",
                query.find_shape,
                query.find.len()
            )));
        }
        if let Some(ref rk) = query.return_keys {
            if query.find_shape != FindReturnShape::Relation {
                return Err(MesoError::InvalidQuery(
                    ":keys/:strs/:syms can only be used with relation :find shape".into(),
                ));
            }
            if rk.names().len() != query.find.len() {
                return Err(MesoError::InvalidQuery(format!(
                    "Return keys count ({}) does not match :find count ({})",
                    rk.names().len(),
                    query.find.len()
                )));
            }
        }

        let var0 = match arg0 {
            TcArg::Var(v) => Some(v),
            _ => None,
        };
        let var1 = match arg1 {
            TcArg::Var(v) => Some(v),
            _ => None,
        };
        let is_bound_var = |name: &str| var0 == Some(name) || var1 == Some(name);

        for wv in &query.with_vars {
            if !is_bound_var(wv.as_str()) {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in :with: {wv}"
                )));
            }
        }

        let offset = query.offset.unwrap_or(0);
        let eff_limit = match (query.limit, query.find_shape) {
            (Some(l), FindReturnShape::Scalar | FindReturnShape::Tuple) => l.min(1),
            (Some(l), _) => l,
            (None, FindReturnShape::Scalar | FindReturnShape::Tuple) => 1,
            (None, _) => usize::MAX,
        };

        // --- Sub-Case A: Single ungrouped `count` / `count-distinct` ---
        if let Some((func, agg_arg, agg_kind)) = single_count_agg {
            if !is_bound_var(agg_arg) {
                return Err(MesoError::PlanError(format!(
                    "Unbound aggregate variable: {agg_arg}"
                )));
            }
            let default_fields = vec![Field::new(
                format!("{}_{}", func, agg_arg.replace('?', "")),
                DataType::Int64,
                true,
            )];

            if offset > 0 || query.limit == Some(0) {
                let empty_col: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
                return Ok(Some(Self::finalize_output_batch(
                    query,
                    vec![empty_col],
                    default_fields,
                )?));
            }

            let count: u64 = if impossible_arg {
                0
            } else {
                match (arg0, arg1) {
                    (TcArg::Const(c0), TcArg::Var(_)) => {
                        if let Some(csr) = self.view.get_cached_csr(spec.attr_id) {
                            TcGraphView::new(csr.rank_csr(), &spec)
                                .forward_bfs_from_id(c0, deadline)?
                                .map_or(0, |vis| count_set_bits(vis.as_slice()))
                        } else {
                            cold_btree_tc_forward_bfs(self.view, &spec, c0, deadline)?.len() as u64
                        }
                    }
                    (TcArg::Var(_), TcArg::Const(c1)) => {
                        if let Some(csr) = self.view.get_cached_csr(spec.attr_id) {
                            TcGraphView::new(csr.rank_csr(), &spec)
                                .backward_bfs_from_id(c1, deadline)?
                                .map_or(0, |vis| count_set_bits(vis.as_slice()))
                        } else {
                            cold_btree_tc_backward_bfs(self.view, &spec, c1, deadline)?.len() as u64
                        }
                    }
                    _ => {
                        let csr = self.view.get_or_build_csr(spec.attr_id, spec.is_many)?;
                        let tc = TcGraphView::new(csr.rank_csr(), &spec);
                        match (arg0, arg1) {
                            (TcArg::Var(v0), TcArg::Var(v1)) if v0 == v1 => {
                                let mut c = 0u64;
                                tc.for_each_reflexive(deadline, |_| {
                                    c += 1;
                                    std::ops::ControlFlow::Continue(())
                                })?;
                                c
                            }
                            (TcArg::Var(_), TcArg::Blank) => {
                                tc.count_sources_with_step(deadline)?
                            }
                            (TcArg::Blank, TcArg::Var(_)) => {
                                tc.count_targets_with_step(deadline)?
                            }
                            (TcArg::Var(v0), TcArg::Var(v1)) => {
                                let arg_is_0 = agg_arg == v0;
                                let other_var = if arg_is_0 { v1 } else { v0 };
                                let with_has_other =
                                    query.with_vars.iter().any(|w| w.as_str() == other_var);
                                if agg_kind == AggKind::Count && with_has_other {
                                    let mut c = 0u64;
                                    tc.for_each_all_pairs(deadline, |_, _| {
                                        c += 1;
                                        std::ops::ControlFlow::Continue(())
                                    })?;
                                    c
                                } else if arg_is_0 {
                                    tc.count_sources_with_step(deadline)?
                                } else {
                                    tc.count_targets_with_step(deadline)?
                                }
                            }
                            _ => 0,
                        }
                    }
                }
            };

            let col: ArrayRef = Arc::new(Int64Array::from(vec![count.cast_signed()]));
            return Ok(Some(Self::finalize_output_batch(
                query,
                vec![col],
                default_fields,
            )?));
        }

        // --- Sub-Case B: Direct `FindSpec::Variable(_)` Streaming ---
        let mut find_slots = Vec::with_capacity(query.find.len());
        let mut default_fields = Vec::with_capacity(query.find.len());
        let mut find_uses_0 = false;
        let mut find_uses_1 = false;

        for fs in &query.find {
            let FindSpec::Variable(vname) = fs else {
                unreachable!();
            };
            let s = vname.as_str();
            if var0 == Some(s) {
                find_uses_0 = true;
                find_slots.push(TcFindSlot::Arg0);
            } else if var1 == Some(s) {
                find_uses_1 = true;
                find_slots.push(TcFindSlot::Arg1);
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in find: {vname}"
                )));
            }
            default_fields.push(Field::new(vname.replace('?', ""), DataType::UInt64, true));
        }

        if impossible_arg || eff_limit == 0 {
            let empty_cols: Vec<ArrayRef> = (0..find_slots.len())
                .map(|_| Arc::new(UInt64Array::from(Vec::<u64>::new())) as ArrayRef)
                .collect();
            return Ok(Some(Self::finalize_output_batch(
                query,
                empty_cols,
                default_fields,
            )?));
        }

        let init_cap = eff_limit.min(4_096);
        let mut builders: Vec<UInt64Builder> = (0..find_slots.len())
            .map(|_| UInt64Builder::with_capacity(init_cap))
            .collect();
        let mut matched_seen = 0usize;
        let mut emitted = 0usize;

        let mut emit_pair = |u: u64, v: u64| -> std::ops::ControlFlow<()> {
            if matched_seen < offset {
                matched_seen += 1;
                return std::ops::ControlFlow::Continue(());
            }
            for (builder, slot) in builders.iter_mut().zip(find_slots.iter()) {
                match *slot {
                    TcFindSlot::Arg0 => builder.append_value(u),
                    TcFindSlot::Arg1 => builder.append_value(v),
                }
            }
            matched_seen += 1;
            emitted += 1;
            if emitted >= eff_limit {
                std::ops::ControlFlow::Break(())
            } else {
                std::ops::ControlFlow::Continue(())
            }
        };

        match (arg0, arg1) {
            (TcArg::Const(c0), TcArg::Var(_)) => {
                if let Some(csr) = self.view.get_cached_csr(spec.attr_id) {
                    let tc = TcGraphView::new(csr.rank_csr(), &spec);
                    if let Some(vis) = tc.forward_bfs_from_id(c0, deadline)? {
                        for_each_set_bit(vis.as_slice(), |r| {
                            emit_pair(c0, tc.rcsr.all_nodes[r as usize])
                        });
                    }
                } else {
                    for dst in cold_btree_tc_forward_bfs(self.view, &spec, c0, deadline)? {
                        if emit_pair(c0, dst).is_break() {
                            break;
                        }
                    }
                }
            }
            (TcArg::Var(_), TcArg::Const(c1)) => {
                if let Some(csr) = self.view.get_cached_csr(spec.attr_id) {
                    let tc = TcGraphView::new(csr.rank_csr(), &spec);
                    if let Some(vis) = tc.backward_bfs_from_id(c1, deadline)? {
                        for_each_set_bit(vis.as_slice(), |r| {
                            emit_pair(tc.rcsr.all_nodes[r as usize], c1)
                        });
                    }
                } else {
                    for src in cold_btree_tc_backward_bfs(self.view, &spec, c1, deadline)? {
                        if emit_pair(src, c1).is_break() {
                            break;
                        }
                    }
                }
            }
            _ => {
                let csr = self.view.get_or_build_csr(spec.attr_id, spec.is_many)?;
                let tc = TcGraphView::new(csr.rank_csr(), &spec);
                match (arg0, arg1) {
                    (TcArg::Var(v0), TcArg::Var(v1)) if v0 == v1 => {
                        tc.for_each_reflexive(deadline, |id| emit_pair(id, id))?;
                    }
                    (TcArg::Var(_), TcArg::Blank) => {
                        tc.for_each_source_with_step(deadline, |u| emit_pair(u, 0))?;
                    }
                    (TcArg::Blank, TcArg::Var(_)) => {
                        tc.for_each_target_with_step(deadline, |v| emit_pair(0, v))?;
                    }
                    (TcArg::Var(v0), TcArg::Var(v1)) => {
                        let need0 = find_uses_0 || query.with_vars.iter().any(|w| w.as_str() == v0);
                        let need1 = find_uses_1 || query.with_vars.iter().any(|w| w.as_str() == v1);
                        if need0 && !need1 {
                            tc.for_each_source_with_step(deadline, |u| emit_pair(u, 0))?;
                        } else if !need0 && need1 {
                            tc.for_each_target_with_step(deadline, |v| emit_pair(0, v))?;
                        } else {
                            tc.for_each_all_pairs(deadline, emit_pair)?;
                        }
                    }
                    _ => {}
                }
            }
        }

        let columns: Vec<ArrayRef> = builders
            .into_iter()
            .map(|mut b| Arc::new(b.finish()) as ArrayRef)
            .collect();
        Ok(Some(Self::finalize_output_batch(
            query,
            columns,
            default_fields,
        )?))
    }

    #[allow(
        clippy::type_complexity,
        reason = "returns initial relation, resolved DB views, default DB name, and optional ruleset"
    )]
    fn bind_in_clause(
        &self,
        query: &Query,
        interner: &mut VarInterner,
        deadline: Option<Instant>,
    ) -> Result<
        (
            Relation,
            Vec<(String, ViewHandle<'a>)>,
            String,
            Option<RuleSet>,
        ),
        MesoError,
    > {
        let mut db_views: Vec<(String, ViewHandle<'a>)> = Vec::new();
        let mut effective_ruleset = self.ruleset.clone();

        let Some(in_specs) = &query.in_vars else {
            if !self.inputs.is_empty() {
                return Err(MesoError::InvalidQuery(
                    "Inputs were provided for a query without an :in clause".into(),
                ));
            }
            db_views.push(("$".to_string(), ViewHandle::Borrowed(self.view)));
            return Ok((
                Relation::unit(),
                db_views,
                "$".to_string(),
                effective_ruleset,
            ));
        };

        let mut db_spec_count = 0usize;
        let mut first_db_name: Option<&str> = None;
        for spec in in_specs {
            if let InSpec::DataSource(ds) = spec
                && ds != "%"
            {
                if first_db_name.is_none() {
                    first_db_name = Some(ds.as_str());
                }
                db_spec_count += 1;
            }
        }
        let db_input_count = self
            .inputs
            .iter()
            .filter(|i| matches!(i, QueryInput::Database(_)))
            .count();

        // Backwards-compatible implicit default DB binding:
        // - `:in $ ?x` with `[Scalar(v)]` -> `$` binds to `self.view`
        // - `:in $ $spec` with `[Database(spec)]` -> `$` binds to `self.view`, `$spec` binds to `spec`
        // - `:in $1 $2` with `[Database(d1), Database(d2)]` -> both bind positionally
        let first_db_is_implicit = db_spec_count > 0
            && db_input_count + 1 == db_spec_count
            && matches!(first_db_name, Some("$" | "$1"));

        let mut rel = Relation::unit();
        let mut input_idx = 0usize;
        let mut seen_db_specs = 0usize;

        for spec in in_specs {
            match spec {
                InSpec::DataSource(ds) if ds == "%" => {
                    if let Some(QueryInput::Rules(rules_str)) = self.inputs.get(input_idx) {
                        input_idx += 1;
                        effective_ruleset = Some(crate::parser::parse_ruleset(rules_str)?);
                    }
                }
                InSpec::DataSource(ds) => {
                    let is_first = seen_db_specs == 0;
                    seen_db_specs += 1;
                    if is_first && first_db_is_implicit {
                        db_views.push((ds.clone(), ViewHandle::Borrowed(self.view)));
                    } else {
                        let input = self.inputs.get(input_idx).ok_or_else(|| {
                            MesoError::InvalidQuery(format!(
                                "Missing QueryInput::Database argument for {ds}"
                            ))
                        })?;
                        input_idx += 1;
                        let QueryInput::Database(view_arc) = input else {
                            return Err(MesoError::InvalidQuery(format!(
                                "Expected QueryInput::Database for {ds}"
                            )));
                        };
                        db_views.push((ds.clone(), ViewHandle::Owned(Arc::clone(view_arc))));
                    }
                }
                InSpec::Variable(var) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery(format!("Missing scalar :in argument for {var}"))
                    })?;
                    input_idx += 1;

                    let QueryInput::Scalar(val) = input else {
                        return Err(MesoError::InvalidQuery(format!(
                            "Expected QueryInput::Scalar for {var}"
                        )));
                    };

                    let vid = interner.get_or_intern(var)?;
                    let mut single = Relation::with_capacity(vec![vid], 1);
                    single.push_row_slice(std::slice::from_ref(val));
                    rel = hash_join_with_deadline(&rel, &single, deadline)?;
                }
                InSpec::Collection(var) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery(format!(
                            "Missing collection :in argument for [{var} ...]"
                        ))
                    })?;
                    input_idx += 1;

                    let QueryInput::Collection(vals) = input else {
                        return Err(MesoError::InvalidQuery(format!(
                            "Expected QueryInput::Collection for [{var} ...]"
                        )));
                    };

                    validate_homogeneous_column(vals)?;
                    let vid = interner.get_or_intern(var)?;
                    let mut coll_rel = Relation::with_capacity(vec![vid], vals.len());
                    for v in vals {
                        coll_rel.push_row_slice(std::slice::from_ref(v));
                    }
                    rel = hash_join_with_deadline(&rel, &coll_rel, deadline)?;
                }
                InSpec::Tuple(vars) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery("Missing tuple :in argument".into())
                    })?;
                    input_idx += 1;

                    let QueryInput::Tuple(vals) = input else {
                        return Err(MesoError::InvalidQuery("Expected QueryInput::Tuple".into()));
                    };
                    if vals.len() != vars.len() {
                        return Err(MesoError::InvalidQuery(format!(
                            "Tuple :in arity mismatch: expected {}, got {}",
                            vars.len(),
                            vals.len()
                        )));
                    }

                    let tup_rel =
                        build_dedup_var_relation(vars, std::slice::from_ref(vals), interner)?;
                    rel = hash_join_with_deadline(&rel, &tup_rel, deadline)?;
                }
                InSpec::Relation(vars) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery("Missing relation :in argument".into())
                    })?;
                    input_idx += 1;

                    let QueryInput::Relation(rows) = input else {
                        return Err(MesoError::InvalidQuery(
                            "Expected QueryInput::Relation".into(),
                        ));
                    };

                    for row in rows {
                        if row.len() != vars.len() {
                            return Err(MesoError::InvalidQuery(format!(
                                "Relation :in row arity mismatch: expected {}, got {}",
                                vars.len(),
                                row.len()
                            )));
                        }
                    }

                    if rows.len() > 1 {
                        for col_i in 0..vars.len() {
                            let first_disc = std::mem::discriminant(&rows[0][col_i]);
                            for row in &rows[1..] {
                                if std::mem::discriminant(&row[col_i]) != first_disc {
                                    return Err(MesoError::InvalidQuery(
                                        "Mixed types in :in collection/relation column".into(),
                                    ));
                                }
                            }
                        }
                    }

                    let in_rel = build_dedup_var_relation(vars, rows, interner)?;
                    rel = hash_join_with_deadline(&rel, &in_rel, deadline)?;
                }
            }
        }

        if input_idx != self.inputs.len() {
            return Err(MesoError::InvalidQuery(format!(
                "Too many :in arguments supplied: expected {}, got {}",
                input_idx,
                self.inputs.len()
            )));
        }

        let default_db_name = if db_views.iter().any(|(n, _)| n == "$") {
            "$".to_string()
        } else if let Some((first_name, _)) = db_views.first() {
            first_name.clone()
        } else {
            db_views.push(("$".to_string(), ViewHandle::Borrowed(self.view)));
            "$".to_string()
        };

        Ok((rel, db_views, default_db_name, effective_ruleset))
    }

    // =========================================================================
    // Cardinality-Driven Clause Optimizer & Block Executor
    // =========================================================================

    /// Greedily schedules `:where` clauses by estimated cost, invoking residual WCOJ (`wcoj`) when `best_cost > 32`.
    fn eval_clauses(
        &self,
        clauses: &[WhereClause],
        mut current_rel: Relation,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
        query_find: &[FindSpec],
    ) -> Result<Relation, MesoError> {
        if clauses.is_empty() {
            return Ok(current_rel);
        }

        // Pre-intern all variables mentioned anywhere in this block and validate constant terms
        let mut positive_vars_per_clause: Vec<AHashSet<VarId>> = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let mut pvars = AHashSet::new();
            collect_positive_vars_in_clause(clause, interner, &mut pvars)?;
            positive_vars_per_clause.push(pvars);
        }

        // Collect static range bounds (`>`,`>=`,`<`,`<=` comparing `?var` against a literal)
        let static_ranges = extract_static_range_bounds(clauses, interner);

        let mut scheduled = vec![false; clauses.len()];
        let mut remaining_count = clauses.len();

        while remaining_count > 0 {
            check_deadline(ctx.deadline)?;

            let bound_set: AHashSet<VarId> = current_rel.vars.iter().copied().collect();

            // Union of positive variables produced by remaining unscheduled positive clauses
            let mut future_positive_vars = AHashSet::new();
            for (idx, clause) in clauses.iter().enumerate() {
                if !scheduled[idx] && !matches!(clause, WhereClause::Not { .. }) {
                    future_positive_vars.extend(positive_vars_per_clause[idx].iter().copied());
                }
            }

            let mut best_idx: Option<usize> = None;
            let mut best_cost = u64::MAX;

            for (idx, clause) in clauses.iter().enumerate() {
                if scheduled[idx] {
                    continue;
                }

                if let Some(cost) = Self::score_clause(
                    clause,
                    &bound_set,
                    &future_positive_vars,
                    &static_ranges,
                    interner,
                    ctx,
                    rules,
                )? && cost < best_cost
                {
                    best_cost = cost;
                    best_idx = Some(idx);
                    if cost == 0 {
                        break;
                    }
                }
            }

            if ctx.use_now_indexes
                && best_cost > 32
                && let Some(next_rel) = crate::wcoj::try_extract_and_run_wcoj_step(
                    query_find,
                    clauses,
                    &mut scheduled,
                    &mut remaining_count,
                    &current_rel,
                    interner,
                    |src| {
                        let db_ctx = ctx.db_env.get(src)?;
                        Ok((db_ctx.view(), db_ctx.active_schema.as_ref()))
                    },
                    ctx.deadline,
                )?
            {
                current_rel = next_rel;
                continue;
            }

            let Some(chosen_idx) = best_idx else {
                let mut made_progress = false;
                for (idx, clause) in clauses.iter().enumerate() {
                    if scheduled[idx] {
                        continue;
                    }
                    match clause {
                        WhereClause::Not {
                            join_vars: Some(jvars),
                            ..
                        } => {
                            for v in jvars {
                                let is_bound = interner
                                    .lookup(v)
                                    .is_some_and(|vid| bound_set.contains(&vid));
                                if !is_bound {
                                    return Err(MesoError::PlanError(format!(
                                        "not-join variable {v} is unbound in outer query"
                                    )));
                                }
                            }
                        }
                        WhereClause::Function { .. } | WhereClause::And(_) => {
                            current_rel = self.execute_single_clause(
                                clause,
                                current_rel,
                                &static_ranges,
                                interner,
                                ctx,
                                rules,
                            )?;
                            scheduled[idx] = true;
                            remaining_count -= 1;
                            made_progress = true;
                            break;
                        }
                        WhereClause::Subquery { inputs, .. } => {
                            for term in inputs {
                                validate_term_vars_bound(term, "q", &current_rel, interner)?;
                            }
                            current_rel = self.execute_single_clause(
                                clause,
                                current_rel,
                                &static_ranges,
                                interner,
                                ctx,
                                rules,
                            )?;
                            scheduled[idx] = true;
                            remaining_count -= 1;
                            made_progress = true;
                            break;
                        }
                        WhereClause::DataPattern {
                            e: Term::LookupRef(_, inner),
                            ..
                        } => {
                            if let Term::Variable(v) = inner.as_ref() {
                                return Err(MesoError::PlanError(format!(
                                    "Unbound variable {v} in lookup ref"
                                )));
                            }
                        }
                        _ => {}
                    }
                }
                if !made_progress {
                    return Err(MesoError::PlanError(
                        "Unable to schedule remaining query clauses (unbound variable dependency)"
                            .into(),
                    ));
                }
                continue;
            };

            scheduled[chosen_idx] = true;
            remaining_count -= 1;

            current_rel = self.execute_single_clause(
                &clauses[chosen_idx],
                current_rel,
                &static_ranges,
                interner,
                ctx,
                rules,
            )?;
        }

        Ok(current_rel)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "clause cost scoring requires bound sets, range bounds, interner, execution context, and rules"
    )]
    fn score_clause(
        clause: &WhereClause,
        bound_vars: &AHashSet<VarId>,
        future_positive_vars: &AHashSet<VarId>,
        static_ranges: &AHashMap<VarId, Vec<RangeBound>>,
        interner: &VarInterner,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
    ) -> Result<Option<u64>, MesoError> {
        let is_var_bound = |name: &str| -> bool {
            interner
                .lookup(name)
                .is_some_and(|vid| bound_vars.contains(&vid))
        };

        match clause {
            WhereClause::Function {
                fn_name,
                args,
                binding,
            } => {
                fn term_ready(
                    term: &Term,
                    fn_name: &str,
                    bound_vars: &AHashSet<VarId>,
                    future_positive_vars: &AHashSet<VarId>,
                    interner: &VarInterner,
                ) -> bool {
                    match term {
                        Term::Variable(v) => {
                            if interner
                                .lookup(v)
                                .is_some_and(|vid| bound_vars.contains(&vid))
                            {
                                true
                            } else if fn_name == "coalesce" {
                                !interner
                                    .lookup(v)
                                    .is_some_and(|vid| future_positive_vars.contains(&vid))
                            } else {
                                false
                            }
                        }
                        Term::Vector(elems) => elems.iter().all(|e| {
                            term_ready(e, fn_name, bound_vars, future_positive_vars, interner)
                        }),
                        Term::LookupRef(_, inner) => {
                            term_ready(inner, fn_name, bound_vars, future_positive_vars, interner)
                        }
                        _ => true,
                    }
                }

                let all_args_ready = args.iter().all(|arg| {
                    term_ready(arg, fn_name, bound_vars, future_positive_vars, interner)
                });

                if !all_args_ready {
                    return Ok(None);
                }
                if is_db_builtin_function(fn_name) {
                    return Ok(Some(3));
                }
                Ok(Some(u64::from(!binding.is_none())))
            }
            WhereClause::Not { join_vars, clauses } => {
                if let Some(jvars) = join_vars {
                    for v in jvars {
                        if !is_var_bound(v) {
                            return Ok(None);
                        }
                    }
                    Ok(Some(5))
                } else {
                    let mut inner_names = Vec::new();
                    collect_all_var_names_in_clauses(clauses, &mut inner_names);
                    for v in inner_names {
                        if !is_var_bound(&v)
                            && interner
                                .lookup(&v)
                                .is_some_and(|vid| future_positive_vars.contains(&vid))
                        {
                            return Ok(None);
                        }
                    }
                    Ok(Some(5))
                }
            }
            WhereClause::DataPattern { src, e, a, v, .. } => {
                let db_ctx = ctx.db_env.get(src.as_deref())?;
                let active_schema = db_ctx.active_schema.as_ref();
                let use_now_indexes = ctx.use_now_indexes;

                let e_bound = match e {
                    Term::Integer(_) => true,
                    Term::Variable(var) => is_var_bound(var),
                    Term::LookupRef(_, val_term) => match val_term.as_ref() {
                        Term::Variable(var) => {
                            if !is_var_bound(var) {
                                return Ok(None);
                            }
                            true
                        }
                        _ => true,
                    },
                    _ => false,
                };

                let mut resolved_attr: Option<Arc<Attribute>> = None;
                let a_bound = match a {
                    Term::Keyword(kw) => {
                        let a_id = active_schema.get_id(kw).ok_or_else(|| {
                            MesoError::PlanError(format!("Unknown attribute: {kw}"))
                        })?;
                        resolved_attr = active_schema.get_by_id(a_id);
                        true
                    }
                    Term::Variable(var) => is_var_bound(var),
                    _ => false,
                };

                let v_is_lit = is_literal_term(v);
                let v_bound_var = matches!(v, Term::Variable(var) if is_var_bound(var));
                let v_bound = v_is_lit || v_bound_var;

                if e_bound && a_bound && v_bound {
                    return Ok(Some(1));
                }
                if e_bound && a_bound && !v_bound {
                    return Ok(Some(2));
                }
                if !e_bound
                    && let Some(ref attr) = resolved_attr
                    && v_is_lit
                {
                    if use_now_indexes {
                        if let Some(lit_val) = coerce_literal_for_attr(v, &attr.value_type) {
                            let card = db_ctx.view().bitmap_index.cardinality(attr.id, &lit_val);
                            return Ok(Some(card.max(1)));
                        }
                        // Incompatible literal type matches 0 rows -> schedule early to short-circuit
                        return Ok(Some(1));
                    }
                    return Ok(Some(20));
                }
                if e_bound && !a_bound {
                    return Ok(Some(8));
                }
                if !e_bound
                    && let Some(ref attr) = resolved_attr
                    && v_bound_var
                {
                    return Ok(Some(if attr.is_unique() {
                        2 // Direct 1-to-1 unique AVET / VAET lookup
                    } else if attr.value_type == ValueType::Ref {
                        10 // Direct VAET reverse reference index lookup
                    } else {
                        15 // Direct AVET exact lookup
                    }));
                }

                // Check for adjacent range predicates on `?v` or `?e`
                let has_e_range = matches!(e, Term::Variable(ev) if interner.lookup(ev).is_some_and(|id| static_ranges.contains_key(&id)));
                let has_v_range = matches!(v, Term::Variable(vv) if interner.lookup(vv).is_some_and(|id| static_ranges.contains_key(&id)));
                if !e_bound && resolved_attr.is_some() && (has_e_range || has_v_range) {
                    return Ok(Some(50));
                }

                if !e_bound && a_bound {
                    return Ok(Some(10_000));
                }
                Ok(Some(1_000_000))
            }
            WhereClause::RuleExpr { rule_name, args } => {
                let table = rules
                    .get(rule_name)
                    .ok_or_else(|| MesoError::PlanError(format!("Unknown rule: {rule_name}")))?;
                if args.len() != table.arity {
                    return Err(MesoError::PlanError(format!(
                        "Rule {} arity mismatch: expected {}, got {}",
                        rule_name,
                        table.arity,
                        args.len()
                    )));
                }
                let bound_args = args
                    .iter()
                    .filter(|t| match t {
                        Term::Variable(v) => is_var_bound(v),
                        Term::Blank => false,
                        _ => true,
                    })
                    .count();
                let cost = if let Some(rows) = table.materialized_rows() {
                    let n = rows.len() as u64;
                    if bound_args == args.len() {
                        (n / 16).max(2)
                    } else if bound_args > 0 {
                        (n / 4).max(10)
                    } else {
                        n.max(20)
                    }
                } else if bound_args == args.len() {
                    8
                } else if bound_args > 0 {
                    25
                } else {
                    50_000
                };
                Ok(Some(cost))
            }
            WhereClause::Or { join_vars, .. } => {
                let any_bound = join_vars
                    .as_ref()
                    .is_some_and(|jvs| jvs.iter().any(|v| is_var_bound(v)));
                Ok(Some(if any_bound { 100 } else { 5_000 }))
            }
            WhereClause::And(sub_clauses) => {
                // Ensure any variable needed by functions/subqueries/not-join inside `And`
                // that is NOT produced inside `And` is already bound if an outer clause will bind it.
                let mut local_positive_names = Vec::new();
                collect_positive_var_names_in_clauses(sub_clauses, &mut local_positive_names);
                let local_pos_set: AHashSet<&str> =
                    local_positive_names.iter().map(String::as_str).collect();

                let mut all_names = Vec::new();
                collect_all_var_names_in_clauses(sub_clauses, &mut all_names);
                for name in &all_names {
                    if !local_pos_set.contains(name.as_str())
                        && !is_var_bound(name)
                        && interner
                            .lookup(name)
                            .is_some_and(|vid| future_positive_vars.contains(&vid))
                    {
                        return Ok(None);
                    }
                }
                let shares_bound = all_names.iter().any(|n| is_var_bound(n));
                Ok(Some(if shares_bound { 25 } else { 500 }))
            }
            WhereClause::Subquery { inputs, .. } => {
                fn sq_term_ready(
                    term: &Term,
                    bound_vars: &AHashSet<VarId>,
                    interner: &VarInterner,
                ) -> bool {
                    match term {
                        Term::Variable(v) => interner
                            .lookup(v)
                            .is_some_and(|vid| bound_vars.contains(&vid)),
                        Term::Vector(elems) => {
                            elems.iter().all(|e| sq_term_ready(e, bound_vars, interner))
                        }
                        _ => true,
                    }
                }
                if !inputs
                    .iter()
                    .all(|t| sq_term_ready(t, bound_vars, interner))
                {
                    return Ok(None);
                }
                Ok(Some(200))
            }
        }
    }

    fn execute_single_clause(
        &self,
        clause: &WhereClause,
        current_rel: Relation,
        static_ranges: &AHashMap<VarId, Vec<RangeBound>>,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
    ) -> Result<Relation, MesoError> {
        check_deadline(ctx.deadline)?;

        match clause {
            WhereClause::Function {
                fn_name,
                args,
                binding,
            } => {
                if is_db_builtin_function(fn_name) {
                    self.execute_db_builtin(
                        fn_name,
                        args,
                        binding.as_ref(),
                        &current_rel,
                        interner,
                        ctx,
                    )
                } else {
                    eval_function_clause(&current_rel, fn_name, args, binding.as_ref(), interner)
                }
            }
            WhereClause::DataPattern {
                src,
                e,
                a,
                v,
                tx,
                op,
            } => self.execute_data_pattern(
                src.as_deref(),
                e,
                a,
                v,
                tx.as_ref(),
                op.as_ref(),
                current_rel,
                static_ranges,
                interner,
                ctx,
            ),
            WhereClause::RuleExpr { rule_name, args } => {
                self.execute_rule_expr(rule_name, args, current_rel, interner, ctx, rules)
            }

            WhereClause::Or {
                join_vars,
                clauses: or_clauses,
            } => {
                if or_clauses.is_empty() {
                    return Ok(current_rel);
                }

                // Determine projected variables & validate `or-join` boundness in every branch
                let projected_vars: Vec<VarId> = if let Some(jvars) = join_vars {
                    let mut vids = Vec::with_capacity(jvars.len());
                    for vname in jvars {
                        let vid = interner.get_or_intern(vname)?;
                        if !vids.contains(&vid) {
                            vids.push(vid);
                        }
                    }
                    for (b_idx, branch_clause) in or_clauses.iter().enumerate() {
                        let mut branch_var_names = Vec::new();
                        collect_all_var_names_in_clauses(
                            std::slice::from_ref(branch_clause),
                            &mut branch_var_names,
                        );
                        let branch_set: AHashSet<&str> =
                            branch_var_names.iter().map(String::as_str).collect();
                        for vname in jvars {
                            if !branch_set.contains(vname.as_str()) {
                                return Err(MesoError::PlanError(format!(
                                    "or-join variable {vname} is unbound in branch {b_idx}"
                                )));
                            }
                        }
                    }
                    vids
                } else {
                    let mut b0_names = Vec::new();
                    collect_all_var_names_in_clauses(
                        std::slice::from_ref(&or_clauses[0]),
                        &mut b0_names,
                    );
                    let mut vids = Vec::new();
                    for name in b0_names {
                        let vid = interner.get_or_intern(&name)?;
                        if !vids.contains(&vid) {
                            vids.push(vid);
                        }
                    }
                    vids
                };

                if current_rel.is_empty() {
                    // Still validate every branch on empty seed so schema/unbound errors surface
                    for branch_clause in or_clauses {
                        let _ = self.eval_clauses(
                            std::slice::from_ref(branch_clause),
                            Relation::empty(current_rel.vars.clone()),
                            interner,
                            ctx,
                            rules,
                            &[],
                        )?;
                    }
                    let mut out_vars = current_rel.vars;
                    for vid in projected_vars {
                        if !out_vars.contains(&vid) {
                            out_vars.push(vid);
                        }
                    }
                    return Ok(Relation::empty(out_vars));
                }

                let mut branch_rels = Vec::with_capacity(or_clauses.len());
                for (b_idx, branch_clause) in or_clauses.iter().enumerate() {
                    let needs_outer_seed =
                        branch_requires_outer_seed(branch_clause, &current_rel, interner)
                            || (!current_rel.vars.is_empty()
                                && current_rel.rows <= INDEX_PROBE_ROW_THRESHOLD
                                && branch_shares_vars_with(branch_clause, &current_rel, interner));

                    let seed = if needs_outer_seed {
                        current_rel.deduplicate()
                    } else {
                        Relation::unit()
                    };

                    let evaluated = self.eval_clauses(
                        std::slice::from_ref(branch_clause),
                        seed,
                        interner,
                        ctx,
                        rules,
                        &[],
                    )?;

                    if join_vars.is_some() {
                        for &vid in &projected_vars {
                            if evaluated.col_index(vid).is_none() {
                                let vname = interner.name(vid).unwrap_or("?");
                                return Err(MesoError::PlanError(format!(
                                    "or-join variable {vname} is unbound in branch {b_idx}"
                                )));
                            }
                        }
                    }

                    branch_rels.push(evaluated);
                }

                let unioned = union_relations_dedup(&branch_rels, &projected_vars);

                hash_join_with_deadline(&current_rel, &unioned, ctx.deadline)
            }

            WhereClause::Not {
                join_vars,
                clauses: not_clauses,
            } => {
                let mut inner_var_names = Vec::new();
                collect_all_var_names_in_clauses(not_clauses, &mut inner_var_names);
                let inner_name_set: AHashSet<&str> =
                    inner_var_names.iter().map(String::as_str).collect();

                let corr_vars: Vec<VarId> = if let Some(jvars) = join_vars {
                    let mut vids = Vec::with_capacity(jvars.len());
                    for vname in jvars {
                        let vid = interner.lookup(vname).ok_or_else(|| {
                            MesoError::PlanError(format!(
                                "not-join variable {vname} is unbound in outer query"
                            ))
                        })?;
                        if current_rel.col_index(vid).is_none() {
                            return Err(MesoError::PlanError(format!(
                                "not-join variable {vname} is unbound in outer query"
                            )));
                        }
                        if !inner_name_set.contains(vname.as_str()) {
                            return Err(MesoError::PlanError(format!(
                                "not-join variable {vname} is unbound in not-join body"
                            )));
                        }
                        if !vids.contains(&vid) {
                            vids.push(vid);
                        }
                    }
                    vids
                } else {
                    let mut vids = Vec::new();
                    for &vid in &current_rel.vars {
                        if let Some(name) = interner.name(vid)
                            && inner_name_set.contains(name)
                        {
                            vids.push(vid);
                        }
                    }
                    vids
                };

                let seed = current_rel.project_and_dedup(&corr_vars)?;
                let inner_rel = self.eval_clauses(not_clauses, seed, interner, ctx, rules, &[])?;

                if let Some(jvars) = join_vars {
                    for vname in jvars {
                        if let Some(vid) = interner.lookup(vname)
                            && inner_rel.col_index(vid).is_none()
                        {
                            return Err(MesoError::PlanError(format!(
                                "not-join variable {vname} is unbound in not-join body"
                            )));
                        }
                    }
                }

                anti_join_with_deadline(&current_rel, &inner_rel, &corr_vars, ctx.deadline)
            }
            WhereClause::And(sub_clauses) => {
                self.eval_clauses(sub_clauses, current_rel, interner, ctx, rules, &[])
            }
            WhereClause::Subquery {
                query: sub_query,
                inputs,
                binding,
            } => self.execute_subquery(sub_query, inputs, binding, &current_rel, interner, ctx),
        }
    }

    // =========================================================================
    // DataPattern Execution (Index Nested-Loop Probe, Range Scan & Hash Join)
    // =========================================================================

    #[allow(
        clippy::too_many_arguments,
        reason = "data pattern execution receives all 5 datom terms plus relation, ranges, interner, and context"
    )]
    fn execute_data_pattern(
        &self,
        src: Option<&str>,
        e_term: &Term,
        a_term: &Term,
        v_term: &Term,
        tx_term: Option<&Term>,
        op_term: Option<&Term>,
        current_rel: Relation,
        static_ranges: &AHashMap<VarId, Vec<RangeBound>>,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
    ) -> Result<Relation, MesoError> {
        check_deadline(ctx.deadline)?;

        if let Term::LookupRef(lref_attr_kw, lref_val_term) = e_term {
            return self.execute_lookup_ref_data_pattern(
                src,
                lref_attr_kw,
                lref_val_term,
                a_term,
                v_term,
                tx_term,
                op_term,
                current_rel,
                static_ranges,
                interner,
                ctx,
            );
        }

        let db_ctx = ctx.db_env.get(src)?;
        let target_view = db_ctx.view();
        let active_schema = db_ctx.active_schema.as_ref();
        let use_now_indexes = ctx.use_now_indexes;
        let many_attrs = &db_ctx.many_attrs;
        let deadline = ctx.deadline;

        // 1. Validate constant terms & resolve schema attribute upfront
        let e_const: Option<Option<EntityId>> = match e_term {
            Term::Integer(id) => {
                if *id < 0 {
                    Some(None) // Negative entity ID matches 0 rows cleanly
                } else {
                    Some(Some((*id).cast_unsigned()))
                }
            }
            Term::Variable(_) | Term::Blank => None,
            other => {
                return Err(MesoError::InvalidQuery(format!(
                    "Invalid entity term in DataPattern: {other:?}"
                )));
            }
        };

        let a_const: Option<Arc<Attribute>> =
            match a_term {
                Term::Keyword(kw) => {
                    let a_id = active_schema
                        .get_id(kw)
                        .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {kw}")))?;
                    Some(active_schema.get_by_id(a_id).ok_or_else(|| {
                        MesoError::PlanError(format!("Unknown attribute id: {a_id}"))
                    })?)
                }
                Term::Integer(id) => {
                    if *id < 0 {
                        return extend_empty_relation(
                            &current_rel,
                            &[e_term, a_term, v_term],
                            tx_term,
                            op_term,
                            interner,
                        );
                    }
                    u32::try_from(*id)
                        .ok()
                        .and_then(|id| active_schema.get_by_id(id))
                }
                Term::Variable(_) | Term::Blank => None,
                other => {
                    return Err(MesoError::InvalidQuery(format!(
                        "Invalid attribute term in DataPattern: {other:?}"
                    )));
                }
            };
        if matches!(a_term, Term::Integer(_)) && a_const.is_none() {
            return extend_empty_relation(
                &current_rel,
                &[e_term, a_term, v_term],
                tx_term,
                op_term,
                interner,
            );
        }

        let tx_const: Option<Option<u64>> = match tx_term {
            Some(Term::Integer(id)) => {
                if *id < 0 {
                    Some(None)
                } else {
                    Some(Some((*id).cast_unsigned()))
                }
            }
            Some(Term::Variable(_) | Term::Blank) | None => None,
            Some(other) => {
                return Err(MesoError::InvalidQuery(format!(
                    "Invalid tx term in DataPattern: {other:?}"
                )));
            }
        };

        let op_const: Option<bool> = match op_term {
            Some(Term::Boolean(b)) => Some(*b),
            Some(Term::Variable(_) | Term::Blank) | None => None,
            Some(other) => {
                return Err(MesoError::InvalidQuery(format!(
                    "Invalid op term in DataPattern: {other:?}"
                )));
            }
        };

        // Short-circuit if negative e/tx literal or current_rel is already empty
        if matches!(e_const, Some(None)) || matches!(tx_const, Some(None)) || current_rel.is_empty()
        {
            return extend_empty_relation(
                &current_rel,
                &[e_term, a_term, v_term],
                tx_term,
                op_term,
                interner,
            );
        }

        let e_var = match e_term {
            Term::Variable(s) => Some(interner.get_or_intern(s)?),
            _ => None,
        };
        let a_var = match a_term {
            Term::Variable(s) => Some(interner.get_or_intern(s)?),
            _ => None,
        };
        let v_var = match v_term {
            Term::Variable(s) => Some(interner.get_or_intern(s)?),
            _ => None,
        };
        let tx_var = match tx_term {
            Some(Term::Variable(s)) => Some(interner.get_or_intern(s)?),
            _ => None,
        };
        let op_var = match op_term {
            Some(Term::Variable(s)) => Some(interner.get_or_intern(s)?),
            _ => None,
        };

        // If `a` is a known attribute and `v` is a literal, coerce `v` to the attribute's ValueType
        let typed_v_lit: Option<Value> = if is_literal_term(v_term) {
            if let Some(ref attr) = a_const {
                let Some(coerced) = coerce_literal_for_attr(v_term, &attr.value_type) else {
                    return extend_empty_relation(
                        &current_rel,
                        &[e_term, a_term, v_term],
                        tx_term,
                        op_term,
                        interner,
                    );
                };
                Some(coerced)
            } else {
                literal_term_to_value(v_term)
            }
        } else {
            None
        };

        // --- NOW MODE EXECUTION ---
        if use_now_indexes {
            let e_col_in_curr = e_var.and_then(|vid| current_rel.col_index(vid));
            let a_col_in_curr = a_var.and_then(|vid| current_rel.col_index(vid));
            let v_col_in_curr = v_var.and_then(|vid| current_rel.col_index(vid));

            // Strategy A: Index Nested-Loop Probe directly against `current_rel`
            if !current_rel.vars.is_empty()
                && current_rel.rows <= INDEX_PROBE_ROW_THRESHOLD
                && (e_col_in_curr.is_some()
                    || matches!(e_const, Some(Some(_)))
                    || (a_const.is_some() && (v_col_in_curr.is_some() || typed_v_lit.is_some())))
            {
                return Self::probe_now_index(
                    target_view,
                    &current_rel,
                    e_const.flatten(),
                    e_var,
                    e_col_in_curr,
                    a_const.as_deref(),
                    a_var,
                    a_col_in_curr,
                    v_term,
                    typed_v_lit.as_ref(),
                    v_var,
                    v_col_in_curr,
                    active_schema,
                    deadline,
                );
            }

            // Strategy B: Materialize standalone pattern `Relation` via optimal Now index & Hash Join
            let pat_rel = self.scan_now_pattern(
                target_view,
                e_const.flatten(),
                e_var,
                a_const.as_deref(),
                a_var,
                v_term,
                typed_v_lit.as_ref(),
                v_var,
                static_ranges,
                active_schema,
                deadline,
            )?;
            return hash_join_with_deadline(&current_rel, &pat_rel, deadline);
        }

        // --- TEMPORAL / HISTORY MODE EXECUTION ---
        let pat_rel = self.scan_temporal_pattern(
            target_view,
            &current_rel,
            e_const.flatten(),
            e_var,
            a_const.as_deref(),
            a_var,
            v_term,
            typed_v_lit.as_ref(),
            v_var,
            tx_const.flatten(),
            tx_var,
            op_const,
            op_var,
            static_ranges,
            active_schema,
            many_attrs,
            deadline,
        )?;

        hash_join_with_deadline(&current_rel, &pat_rel, deadline)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "entity-attribute lookup requires view, schema, entity/attr IDs, mode flag, and cardinality set"
    )]
    fn lookup_entity_attr_values(
        &self,
        view: &WorldView,
        active_schema: &SchemaMap,
        eid: EntityId,
        a_id: AttributeId,
        use_now_indexes: bool,
        many_attrs: &AHashSet<AttributeId>,
    ) -> Result<Vec<Value>, MesoError> {
        if use_now_indexes {
            let is_many = active_schema
                .get_by_id(a_id)
                .is_some_and(|attr| attr.cardinality == Cardinality::Many);
            if is_many {
                view.now_get_many(eid, a_id)
            } else {
                Ok(view.now_get_one(eid, a_id)?.into_iter().collect())
            }
        } else {
            let value_type = active_schema
                .get_by_id(a_id)
                .map(|attr| attr.value_type.clone());
            let filter = ScanFilter {
                entity_id: Some(eid),
                attr_id: Some(a_id),
                valid_at: self.as_of,
                as_of_tx: self.as_of_tx,
                as_of_tx_time: self.as_of_tx_time,
                history: self.history,
                ..Default::default()
            };
            let rows = temporal::scan_temporal_cached(
                &view.compacted_meta,
                &view.volatile_meta,
                &view.ram_batches,
                many_attrs,
                &filter,
                value_type.as_ref(),
            )?;
            Ok(rows
                .into_iter()
                .filter(|r| self.history || r.op)
                .map(|r| r.v)
                .collect())
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "lookup ref resolution requires view, schema, attribute/value, mode flag, and cardinality set"
    )]
    fn resolve_lookup_ref_entities(
        &self,
        view: &WorldView,
        lref_attr_kw: &str,
        raw_val: &Value,
        active_schema: &SchemaMap,
        use_now_indexes: bool,
        many_attrs: &AHashSet<AttributeId>,
    ) -> Result<Vec<EntityId>, MesoError> {
        let a_id = active_schema
            .get_id(lref_attr_kw)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {lref_attr_kw}")))?;
        let attr = active_schema
            .get_by_id(a_id)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown attribute: {lref_attr_kw}")))?;

        let Some(coerced) = coerce_value_for_attr(raw_val, &attr.value_type) else {
            return Ok(Vec::new());
        };

        if use_now_indexes {
            if attr.value_type == ValueType::Ref
                && let Value::Ref(target_e) = coerced
            {
                now_reverse_refs(view, target_e, attr.id)
            } else {
                view.now_get_avet_exact(attr.id, &coerced)
            }
        } else {
            let filter = ScanFilter {
                attr_id: Some(attr.id),
                valid_at: self.as_of,
                as_of_tx: self.as_of_tx,
                as_of_tx_time: self.as_of_tx_time,
                history: self.history,
                ..Default::default()
            };
            let rows = temporal::scan_temporal_cached(
                &view.compacted_meta,
                &view.volatile_meta,
                &view.ram_batches,
                many_attrs,
                &filter,
                Some(&attr.value_type),
            )?;
            let mut eids = BTreeSet::new();
            for row in rows {
                if (self.history || row.op) && row.v == coerced {
                    eids.insert(row.e);
                }
            }
            Ok(eids.into_iter().collect())
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "lookup ref pattern execution receives datom terms plus relation, ranges, interner, and context"
    )]
    fn execute_lookup_ref_data_pattern(
        &self,
        src: Option<&str>,
        lref_attr_kw: &str,
        lref_val_term: &Term,
        a_term: &Term,
        v_term: &Term,
        tx_term: Option<&Term>,
        op_term: Option<&Term>,
        current_rel: Relation,
        static_ranges: &AHashMap<VarId, Vec<RangeBound>>,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
    ) -> Result<Relation, MesoError> {
        let db_ctx = ctx.db_env.get(src)?;
        let target_view = db_ctx.view();
        let active_schema = db_ctx.active_schema.as_ref();
        let use_now_indexes = ctx.use_now_indexes;
        let many_attrs = &db_ctx.many_attrs;
        let deadline = ctx.deadline;

        // Validate lookup ref attribute and pattern attribute upfront
        if active_schema.get_id(lref_attr_kw).is_none() {
            return Err(MesoError::PlanError(format!(
                "Unknown attribute: {lref_attr_kw}"
            )));
        }
        if let Term::Keyword(kw) = a_term
            && active_schema.get_id(kw).is_none()
        {
            return Err(MesoError::PlanError(format!("Unknown attribute: {kw}")));
        }

        // Case 1: Lookup ref value is a bound variable (e.g. `[[:user/email ?email] :user/name ?n]`)
        if let Term::Variable(var_name) = lref_val_term {
            let vid = interner.lookup(var_name).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable {var_name} in lookup ref"))
            })?;
            let col_idx = current_rel.col_index(vid).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable {var_name} in lookup ref"))
            })?;

            if current_rel.is_empty() {
                return extend_empty_relation(
                    &current_rel,
                    &[a_term, v_term],
                    tx_term,
                    op_term,
                    interner,
                );
            }

            let mut out_opt: Option<Relation> = None;
            for r in 0..current_rel.rows {
                if (r & 0xFF) == 0 {
                    check_deadline(deadline)?;
                }
                let row_slice = current_rel.row(r);
                let matched_eids = self.resolve_lookup_ref_entities(
                    target_view,
                    lref_attr_kw,
                    &row_slice[col_idx],
                    active_schema,
                    use_now_indexes,
                    many_attrs,
                )?;
                if matched_eids.is_empty() {
                    continue;
                }
                let mut single = Relation::with_capacity(current_rel.vars.clone(), 1);
                single.push_row_slice(row_slice);
                for eid in matched_eids {
                    let Ok(eid_i64) = i64::try_from(eid) else {
                        continue;
                    };
                    let part = self.execute_data_pattern(
                        src,
                        &Term::Integer(eid_i64),
                        a_term,
                        v_term,
                        tx_term,
                        op_term,
                        single.clone(),
                        static_ranges,
                        interner,
                        ctx,
                    )?;
                    match &mut out_opt {
                        None => out_opt = Some(part),
                        Some(acc) => {
                            for pr in 0..part.rows {
                                acc.push_row_slice(part.row(pr));
                            }
                        }
                    }
                }
            }

            return match out_opt {
                Some(rel) => Ok(rel),
                None => extend_empty_relation(
                    &current_rel,
                    &[a_term, v_term],
                    tx_term,
                    op_term,
                    interner,
                ),
            };
        }

        // Case 2: Lookup ref value is a constant literal (e.g. `[[:user/email "a@b.com"] :user/name ?n]`)
        let Some(lit_val) = literal_term_to_value(lref_val_term) else {
            return Err(MesoError::InvalidQuery(format!(
                "Invalid value term in lookup ref: {lref_val_term:?}"
            )));
        };

        if current_rel.is_empty() {
            return extend_empty_relation(
                &current_rel,
                &[a_term, v_term],
                tx_term,
                op_term,
                interner,
            );
        }

        let matched_eids = self.resolve_lookup_ref_entities(
            target_view,
            lref_attr_kw,
            &lit_val,
            active_schema,
            use_now_indexes,
            many_attrs,
        )?;
        if matched_eids.is_empty() {
            return extend_empty_relation(
                &current_rel,
                &[a_term, v_term],
                tx_term,
                op_term,
                interner,
            );
        }

        if matched_eids.len() == 1
            && let Ok(eid_i64) = i64::try_from(matched_eids[0])
        {
            return self.execute_data_pattern(
                src,
                &Term::Integer(eid_i64),
                a_term,
                v_term,
                tx_term,
                op_term,
                current_rel,
                static_ranges,
                interner,
                ctx,
            );
        }

        let mut out_opt: Option<Relation> = None;
        for eid in matched_eids {
            check_deadline(deadline)?;
            let Ok(eid_i64) = i64::try_from(eid) else {
                continue;
            };
            let part = self.execute_data_pattern(
                src,
                &Term::Integer(eid_i64),
                a_term,
                v_term,
                tx_term,
                op_term,
                current_rel.clone(),
                static_ranges,
                interner,
                ctx,
            )?;
            match &mut out_opt {
                None => out_opt = Some(part),
                Some(acc) => {
                    for pr in 0..part.rows {
                        acc.push_row_slice(part.row(pr));
                    }
                }
            }
        }

        match out_opt {
            Some(rel) => Ok(rel),
            None => {
                extend_empty_relation(&current_rel, &[a_term, v_term], tx_term, op_term, interner)
            }
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "entity resolution for DB builtins requires view, row, relation, interner, schema, and mode flags"
    )]
    fn resolve_db_builtin_entity(
        &self,
        view: &WorldView,
        e_term: &Term,
        row: &[Value],
        rel: &Relation,
        interner: &VarInterner,
        active_schema: &SchemaMap,
        use_now_indexes: bool,
        many_attrs: &AHashSet<AttributeId>,
    ) -> Result<Option<EntityId>, MesoError> {
        match e_term {
            Term::Integer(id) => Ok((*id >= 0).then_some((*id).cast_unsigned())),
            Term::Variable(v) => {
                let vid = interner.lookup(v).ok_or_else(|| {
                    MesoError::PlanError(format!("Unbound variable {v} in DB function"))
                })?;
                let ci = rel.col_index(vid).ok_or_else(|| {
                    MesoError::PlanError(format!("Unbound variable {v} in DB function"))
                })?;
                Ok(value_as_entity_id(&row[ci]))
            }
            Term::LookupRef(attr_kw, val_term) => {
                let Some(val) = eval_term_for_row(val_term, row, rel, interner)? else {
                    return Ok(None);
                };
                if active_schema.get_id(attr_kw).is_none() {
                    return Ok(None);
                }
                let eids = self.resolve_lookup_ref_entities(
                    view,
                    attr_kw,
                    &val,
                    active_schema,
                    use_now_indexes,
                    many_attrs,
                )?;
                Ok(eids.into_iter().next())
            }
            _ => Ok(None),
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "DB builtin evaluation requires function metadata, relation, interner, and execution context"
    )]
    fn execute_db_builtin(
        &self,
        fn_name: &str,
        args: &[Term],
        binding: Option<&Binding>,
        rel: &Relation,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
    ) -> Result<Relation, MesoError> {
        let deadline = ctx.deadline;
        check_deadline(deadline)?;

        let (src_opt, rest_args): (Option<&str>, &[Term]) = match args.first() {
            Some(Term::DataSource(ds)) => (Some(ds.as_str()), &args[1..]),
            _ => (None, args),
        };
        let db_ctx = ctx.db_env.get(src_opt)?;
        let target_view = db_ctx.view();
        let active_schema = db_ctx.active_schema.as_ref();
        let use_now_indexes = ctx.use_now_indexes;
        let many_attrs = &db_ctx.many_attrs;

        // Validate all variable arguments are bound upfront (even when `rel` is empty)
        for term in rest_args {
            validate_term_vars_bound(term, fn_name, rel, interner)?;
        }

        match fn_name {
            "missing?" => {
                if rest_args.len() != 2 {
                    return Err(MesoError::InvalidQuery(
                        "missing? expects ($ ?e :attr) or (?e :attr)".into(),
                    ));
                }
                let e_term = &rest_args[0];
                let a_term = &rest_args[1];

                match binding {
                    None => {
                        if rel.is_empty() {
                            return Ok(rel.clone());
                        }
                        let mut out = Relation::with_capacity(rel.vars.clone(), rel.rows);
                        for r in 0..rel.rows {
                            if (r & 0xFF) == 0 {
                                check_deadline(deadline)?;
                            }
                            let row = rel.row(r);
                            let eid_opt = self.resolve_db_builtin_entity(
                                target_view,
                                e_term,
                                row,
                                rel,
                                interner,
                                active_schema,
                                use_now_indexes,
                                many_attrs,
                            )?;
                            let (_, aid_opt) = resolve_attr_term_for_row(
                                a_term,
                                row,
                                rel,
                                interner,
                                active_schema,
                            )?;
                            let is_missing = match (eid_opt, aid_opt) {
                                (Some(eid), Some(aid)) => self
                                    .lookup_entity_attr_values(
                                        target_view,
                                        active_schema,
                                        eid,
                                        aid,
                                        use_now_indexes,
                                        many_attrs,
                                    )?
                                    .is_empty(),
                                _ => true,
                            };
                            if is_missing {
                                out.push_row_slice(row);
                            }
                        }
                        Ok(out)
                    }
                    Some(Binding::Scalar(var_name)) => {
                        let target_vid = interner.get_or_intern(var_name)?;
                        let existing_col = rel.col_index(target_vid);
                        let mut out_vars = rel.vars.clone();
                        if existing_col.is_none() {
                            out_vars.push(target_vid);
                        }
                        if rel.is_empty() {
                            return Ok(Relation::empty(out_vars));
                        }
                        let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
                        let mut row_buf = Vec::with_capacity(out_vars.len());
                        for r in 0..rel.rows {
                            if (r & 0xFF) == 0 {
                                check_deadline(deadline)?;
                            }
                            let row = rel.row(r);
                            let eid_opt = self.resolve_db_builtin_entity(
                                target_view,
                                e_term,
                                row,
                                rel,
                                interner,
                                active_schema,
                                use_now_indexes,
                                many_attrs,
                            )?;
                            let (_, aid_opt) = resolve_attr_term_for_row(
                                a_term,
                                row,
                                rel,
                                interner,
                                active_schema,
                            )?;
                            let is_missing = match (eid_opt, aid_opt) {
                                (Some(eid), Some(aid)) => self
                                    .lookup_entity_attr_values(
                                        target_view,
                                        active_schema,
                                        eid,
                                        aid,
                                        use_now_indexes,
                                        many_attrs,
                                    )?
                                    .is_empty(),
                                _ => true,
                            };
                            let val = Value::Boolean(is_missing);
                            if let Some(existing_idx) = existing_col {
                                if values_pred_equal(&row[existing_idx], &val) {
                                    out.push_row_slice(row);
                                }
                            } else {
                                row_buf.clear();
                                row_buf.extend_from_slice(row);
                                row_buf.push(val);
                                out.push_row_slice(&row_buf);
                            }
                        }
                        Ok(out)
                    }
                    _ => Err(MesoError::PlanError(
                        "missing? supports only predicate or scalar binding".into(),
                    )),
                }
            }

            "get-else" => {
                if rest_args.len() != 3 {
                    return Err(MesoError::InvalidQuery(
                        "get-else expects ($ ?e :attr default) or (?e :attr default)".into(),
                    ));
                }
                let e_term = &rest_args[0];
                let a_term = &rest_args[1];
                let default_term = &rest_args[2];

                let target_var = match binding {
                    Some(Binding::Scalar(v)) => Some(v),
                    None => None,
                    _ => {
                        return Err(MesoError::PlanError(
                            "get-else requires a scalar binding".into(),
                        ));
                    }
                };

                let (existing_col, out_vars) = if let Some(vname) = target_var {
                    let vid = interner.get_or_intern(vname)?;
                    let existing = rel.col_index(vid);
                    let mut vars = rel.vars.clone();
                    if existing.is_none() {
                        vars.push(vid);
                    }
                    (existing, vars)
                } else {
                    (None, rel.vars.clone())
                };

                if rel.is_empty() {
                    return Ok(Relation::empty(out_vars));
                }

                let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
                let mut row_buf = Vec::with_capacity(out_vars.len());

                for r in 0..rel.rows {
                    if (r & 0xFF) == 0 {
                        check_deadline(deadline)?;
                    }
                    let row = rel.row(r);
                    let eid_opt = self.resolve_db_builtin_entity(
                        target_view,
                        e_term,
                        row,
                        rel,
                        interner,
                        active_schema,
                        use_now_indexes,
                        many_attrs,
                    )?;
                    let (_, aid_opt) =
                        resolve_attr_term_for_row(a_term, row, rel, interner, active_schema)?;

                    let mut found_val: Option<Value> = None;
                    if let (Some(eid), Some(aid)) = (eid_opt, aid_opt) {
                        let mut vals = self.lookup_entity_attr_values(
                            target_view,
                            active_schema,
                            eid,
                            aid,
                            use_now_indexes,
                            many_attrs,
                        )?;
                        if !vals.is_empty() {
                            vals.sort();
                            found_val = vals.into_iter().next();
                        }
                    }

                    let resolved_val = match found_val {
                        Some(v) => Some(v),
                        None => eval_term_for_row(default_term, row, rel, interner)?,
                    };

                    if let Some(val) = resolved_val {
                        if target_var.is_none() {
                            if val == Value::Boolean(true) {
                                out.push_row_slice(row);
                            }
                        } else if let Some(existing_idx) = existing_col {
                            if values_pred_equal(&row[existing_idx], &val) {
                                out.push_row_slice(row);
                            }
                        } else {
                            row_buf.clear();
                            row_buf.extend_from_slice(row);
                            row_buf.push(val);
                            out.push_row_slice(&row_buf);
                        }
                    }
                }
                Ok(out)
            }

            "get-some" => {
                if rest_args.len() < 2 {
                    return Err(MesoError::InvalidQuery(
                        "get-some expects ($ ?e :a1 ...) or (?e :a1 ...)".into(),
                    ));
                }
                let e_term = &rest_args[0];
                let attr_terms = &rest_args[1..];

                match binding {
                    Some(Binding::Tuple(var_names)) if var_names.len() == 2 => {
                        let mut target_cols: Vec<(VarId, Option<usize>)> = Vec::with_capacity(2);
                        let mut out_vars = rel.vars.clone();
                        for vname in var_names {
                            let vid = interner.get_or_intern(vname)?;
                            let existing = out_vars.iter().position(|&v| v == vid);
                            if existing.is_none() {
                                out_vars.push(vid);
                            }
                            target_cols.push((vid, existing));
                        }

                        if rel.is_empty() {
                            return Ok(Relation::empty(out_vars));
                        }

                        let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
                        let mut row_buf = Vec::with_capacity(out_vars.len());

                        for r in 0..rel.rows {
                            if (r & 0xFF) == 0 {
                                check_deadline(deadline)?;
                            }
                            let row = rel.row(r);
                            let Some(eid) = self.resolve_db_builtin_entity(
                                target_view,
                                e_term,
                                row,
                                rel,
                                interner,
                                active_schema,
                                use_now_indexes,
                                many_attrs,
                            )?
                            else {
                                continue;
                            };

                            let mut matched_pair: Option<(Value, Value)> = None;
                            for a_term in attr_terms {
                                let (attr_val, aid_opt) = resolve_attr_term_for_row(
                                    a_term,
                                    row,
                                    rel,
                                    interner,
                                    active_schema,
                                )?;
                                if let Some(aid) = aid_opt {
                                    let mut vals = self.lookup_entity_attr_values(
                                        target_view,
                                        active_schema,
                                        eid,
                                        aid,
                                        use_now_indexes,
                                        many_attrs,
                                    )?;
                                    if !vals.is_empty() {
                                        vals.sort();
                                        if let Some(first_val) = vals.into_iter().next() {
                                            matched_pair = Some((attr_val, first_val));
                                            break;
                                        }
                                    }
                                }
                            }

                            if let Some((attr_val, val)) = matched_pair {
                                row_buf.clear();
                                row_buf.extend_from_slice(row);
                                let mut matches_existing = true;
                                for ((_, existing), elem) in target_cols.iter().zip([attr_val, val])
                                {
                                    if let Some(idx) = existing {
                                        if !values_pred_equal(&row_buf[*idx], &elem) {
                                            matches_existing = false;
                                            break;
                                        }
                                    } else {
                                        row_buf.push(elem);
                                    }
                                }
                                if matches_existing {
                                    out.push_row_slice(&row_buf);
                                }
                            }
                        }
                        Ok(out)
                    }
                    Some(Binding::Scalar(var_name)) => {
                        let target_vid = interner.get_or_intern(var_name)?;
                        let existing_col = rel.col_index(target_vid);
                        let mut out_vars = rel.vars.clone();
                        if existing_col.is_none() {
                            out_vars.push(target_vid);
                        }

                        if rel.is_empty() {
                            return Ok(Relation::empty(out_vars));
                        }

                        let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
                        let mut row_buf = Vec::with_capacity(out_vars.len());

                        for r in 0..rel.rows {
                            if (r & 0xFF) == 0 {
                                check_deadline(deadline)?;
                            }
                            let row = rel.row(r);
                            let Some(eid) = self.resolve_db_builtin_entity(
                                target_view,
                                e_term,
                                row,
                                rel,
                                interner,
                                active_schema,
                                use_now_indexes,
                                many_attrs,
                            )?
                            else {
                                continue;
                            };

                            for a_term in attr_terms {
                                let (attr_val, aid_opt) = resolve_attr_term_for_row(
                                    a_term,
                                    row,
                                    rel,
                                    interner,
                                    active_schema,
                                )?;
                                if let Some(aid) = aid_opt {
                                    let mut vals = self.lookup_entity_attr_values(
                                        target_view,
                                        active_schema,
                                        eid,
                                        aid,
                                        use_now_indexes,
                                        many_attrs,
                                    )?;
                                    if !vals.is_empty() {
                                        vals.sort();
                                        if let Some(first_val) = vals.into_iter().next() {
                                            let pair = Value::List(vec![attr_val, first_val]);
                                            if let Some(existing_idx) = existing_col {
                                                if values_pred_equal(&row[existing_idx], &pair) {
                                                    out.push_row_slice(row);
                                                }
                                            } else {
                                                row_buf.clear();
                                                row_buf.extend_from_slice(row);
                                                row_buf.push(pair);
                                                out.push_row_slice(&row_buf);
                                            }
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        Ok(out)
                    }
                    _ => Err(MesoError::PlanError(
                        "get-some requires a 2-tuple [?attr ?v] or scalar binding".into(),
                    )),
                }
            }

            _ => Err(MesoError::PlanError(format!(
                "Unknown DB built-in function: {fn_name}"
            ))),
        }
    }

    fn execute_subquery(
        &self,
        sub_query: &Query,
        inputs: &[Term],
        binding: &Binding,
        rel: &Relation,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
    ) -> Result<Relation, MesoError> {
        check_deadline(ctx.deadline)?;

        // Validate all variable inputs are bound in `rel` upfront
        for term in inputs {
            validate_term_vars_bound(term, "q", rel, interner)?;
        }

        // Compute output columns according to binding shape
        let (target_cols, out_vars): (Vec<(VarId, Option<usize>)>, Vec<VarId>) = match binding {
            Binding::Scalar(v) | Binding::Collection(v) => {
                let vid = interner.get_or_intern(v)?;
                let existing = rel.col_index(vid);
                let mut vars = rel.vars.clone();
                if existing.is_none() {
                    vars.push(vid);
                }
                (vec![(vid, existing)], vars)
            }
            Binding::Tuple(vs) | Binding::Relation(vs) => {
                let mut cols = Vec::with_capacity(vs.len());
                let mut vars = rel.vars.clone();
                for v in vs {
                    let vid = interner.get_or_intern(v)?;
                    let existing = vars.iter().position(|&x| x == vid);
                    if existing.is_none() {
                        vars.push(vid);
                    }
                    cols.push((vid, existing));
                }
                (cols, vars)
            }
        };

        if rel.is_empty() {
            return Ok(Relation::empty(out_vars));
        }

        let mut inner_query = sub_query.clone();
        crate::db::normalize_parsed_query(&mut inner_query);

        // Pre-resolve datasource arguments once outside the outer row loop
        let default_view = ctx.db_env.default_ctx()?.view();
        let mut pre_resolved_dbs: AHashMap<usize, Arc<WorldView>> = AHashMap::new();
        let mut inner_default_view: &WorldView = default_view;
        let mut pass_rules = false;

        match &inner_query.in_vars {
            None => {
                if inputs.len() == 1
                    && let Term::DataSource(ds) = &inputs[0]
                    && ds != "%"
                {
                    inner_default_view = ctx.db_env.get(Some(ds.as_str()))?.view();
                } else if !inputs.is_empty() {
                    return Err(MesoError::InvalidQuery(
                        "Subquery inputs were provided for an inner query without an :in clause"
                            .into(),
                    ));
                }
            }
            Some(in_specs) => {
                if inputs.len() != in_specs.len() {
                    return Err(MesoError::InvalidQuery(format!(
                        "Subquery input count ({}) does not match inner :in count ({})",
                        inputs.len(),
                        in_specs.len()
                    )));
                }
                for (i, (spec, term)) in in_specs.iter().zip(inputs.iter()).enumerate() {
                    if let InSpec::DataSource(ds_spec) = spec {
                        if ds_spec == "%" {
                            if matches!(term, Term::DataSource(s) if s == "%") {
                                pass_rules = true;
                            } else if !matches!(term, Term::String(_) | Term::Variable(_)) {
                                return Err(MesoError::InvalidQuery(
                                    "Subquery % ruleset argument must be % or a ruleset string"
                                        .into(),
                                ));
                            }
                        } else if let Term::DataSource(src_name) = term
                            && src_name != "%"
                        {
                            let src_ctx = ctx.db_env.get(Some(src_name.as_str()))?;
                            pre_resolved_dbs.insert(i, src_ctx.view.to_arc());
                        } else {
                            return Err(MesoError::InvalidQuery(format!(
                                "Expected database source for inner :in {ds_spec}"
                            )));
                        }
                    }
                }
            }
        }

        let mut cache: AHashMap<Vec<Value>, ProjectedOutput> = AHashMap::new();
        let mut out = Relation::with_capacity(out_vars.clone(), rel.rows);
        let mut row_buf = Vec::with_capacity(out_vars.len());

        for r in 0..rel.rows {
            if (r & 0xFF) == 0 {
                check_deadline(ctx.deadline)?;
            }
            let row = rel.row(r);

            // Build memoization key (evaluated non-DB values) & inner QueryInput vector
            let mut cache_key: Vec<Value> = Vec::new();
            let mut inner_inputs: Vec<QueryInput> = Vec::new();

            if let Some(ref in_specs) = inner_query.in_vars {
                for (i, (spec, term)) in in_specs.iter().zip(inputs.iter()).enumerate() {
                    match spec {
                        InSpec::DataSource(ds_spec) if ds_spec == "%" => {
                            if !matches!(term, Term::DataSource(s) if s == "%") {
                                let Some(Value::String(rs)) =
                                    eval_term_for_row(term, row, rel, interner)?
                                else {
                                    return Err(MesoError::InvalidQuery(
                                        "Subquery % ruleset argument must evaluate to a string"
                                            .into(),
                                    ));
                                };
                                cache_key.push(Value::String(rs.clone()));
                                inner_inputs.push(QueryInput::Rules(rs));
                            }
                        }
                        InSpec::DataSource(_) => {
                            if let Some(arc) = pre_resolved_dbs.get(&i) {
                                inner_inputs.push(QueryInput::Database(Arc::clone(arc)));
                            }
                        }
                        InSpec::Variable(_) => {
                            let Some(val) = eval_term_for_row(term, row, rel, interner)? else {
                                return Err(MesoError::InvalidQuery(
                                    "Subquery scalar input could not be evaluated".into(),
                                ));
                            };
                            cache_key.push(val.clone());
                            inner_inputs.push(QueryInput::Scalar(val));
                        }
                        InSpec::Collection(_) => {
                            let Some(val) = eval_term_for_row(term, row, rel, interner)? else {
                                return Err(MesoError::InvalidQuery(
                                    "Subquery collection input could not be evaluated".into(),
                                ));
                            };
                            cache_key.push(val.clone());
                            let items = match val {
                                Value::List(vs) => vs,
                                single => vec![single],
                            };
                            inner_inputs.push(QueryInput::Collection(items));
                        }
                        InSpec::Tuple(_) => {
                            let Some(val) = eval_term_for_row(term, row, rel, interner)? else {
                                return Err(MesoError::InvalidQuery(
                                    "Subquery tuple input could not be evaluated".into(),
                                ));
                            };
                            cache_key.push(val.clone());
                            let Value::List(items) = val else {
                                return Err(MesoError::InvalidQuery(
                                    "Subquery tuple input must evaluate to a list/tuple".into(),
                                ));
                            };
                            inner_inputs.push(QueryInput::Tuple(items));
                        }
                        InSpec::Relation(_) => {
                            let Some(val) = eval_term_for_row(term, row, rel, interner)? else {
                                return Err(MesoError::InvalidQuery(
                                    "Subquery relation input could not be evaluated".into(),
                                ));
                            };
                            cache_key.push(val.clone());
                            let Value::List(outer_rows) = val else {
                                return Err(MesoError::InvalidQuery(
                                    "Subquery relation input must evaluate to a list of tuples"
                                        .into(),
                                ));
                            };
                            let mut rel_rows = Vec::with_capacity(outer_rows.len());
                            for item in outer_rows {
                                match item {
                                    Value::List(cols) => rel_rows.push(cols),
                                    single => rel_rows.push(vec![single]),
                                }
                            }
                            inner_inputs.push(QueryInput::Relation(rel_rows));
                        }
                    }
                }
            }

            if !cache.contains_key(&cache_key) {
                let inner_ruleset = if pass_rules {
                    ctx.ruleset.clone()
                } else {
                    None
                };
                let inner_planner = QueryPlanner::new(
                    inner_default_view,
                    self.format.clone(),
                    self.as_of,
                    self.as_of_tx,
                    self.history,
                    inner_ruleset,
                    &inner_inputs,
                )
                .with_as_of_tx_time(self.as_of_tx_time);
                let result = inner_planner.execute_to_projected(&inner_query, ctx.deadline)?;
                cache.insert(cache_key.clone(), result);
            }

            let Some(inner_out) = cache.get(&cache_key) else {
                continue;
            };
            if inner_out.rows.is_empty() {
                continue;
            }

            match binding {
                Binding::Scalar(_) => {
                    let val = match inner_query.find_shape {
                        FindReturnShape::Collection => {
                            let items: Vec<Value> = inner_out
                                .rows
                                .iter()
                                .filter_map(|ir| ir.first().cloned())
                                .collect();
                            Value::List(items)
                        }
                        FindReturnShape::Tuple => Value::List(inner_out.rows[0].clone()),
                        FindReturnShape::Scalar | FindReturnShape::Relation => {
                            if inner_out.col_names.len() != 1 {
                                return Err(MesoError::PlanError(format!(
                                    "Scalar subquery binding requires 1 projected column, got {}",
                                    inner_out.col_names.len()
                                )));
                            }
                            inner_out.rows[0][0].clone()
                        }
                    };
                    if let Some(existing_idx) = target_cols[0].1 {
                        if values_pred_equal(&row[existing_idx], &val) {
                            out.push_row_slice(row);
                        }
                    } else {
                        row_buf.clear();
                        row_buf.extend_from_slice(row);
                        row_buf.push(val);
                        out.push_row_slice(&row_buf);
                    }
                }
                Binding::Tuple(vars) => {
                    if inner_out.col_names.len() != vars.len() {
                        return Err(MesoError::PlanError(format!(
                            "Tuple subquery binding arity mismatch: expected {}, got {}",
                            vars.len(),
                            inner_out.col_names.len()
                        )));
                    }
                    let first_row = &inner_out.rows[0];
                    row_buf.clear();
                    row_buf.extend_from_slice(row);
                    let mut matches_existing = true;
                    for ((_, existing), val) in target_cols.iter().zip(first_row.iter()) {
                        if let Some(idx) = existing {
                            if !values_pred_equal(&row_buf[*idx], val) {
                                matches_existing = false;
                                break;
                            }
                        } else {
                            row_buf.push(val.clone());
                        }
                    }
                    if matches_existing {
                        out.push_row_slice(&row_buf);
                    }
                }
                Binding::Collection(_) => {
                    if inner_out.col_names.len() != 1 {
                        return Err(MesoError::PlanError(format!(
                            "Collection subquery binding requires 1 projected column, got {}",
                            inner_out.col_names.len()
                        )));
                    }
                    for ir in &inner_out.rows {
                        let val = &ir[0];
                        if let Some(existing_idx) = target_cols[0].1 {
                            if values_pred_equal(&row[existing_idx], val) {
                                out.push_row_slice(row);
                            }
                        } else {
                            row_buf.clear();
                            row_buf.extend_from_slice(row);
                            row_buf.push(val.clone());
                            out.push_row_slice(&row_buf);
                        }
                    }
                }
                Binding::Relation(vars) => {
                    if inner_out.col_names.len() != vars.len() {
                        return Err(MesoError::PlanError(format!(
                            "Relation subquery binding arity mismatch: expected {}, got {}",
                            vars.len(),
                            inner_out.col_names.len()
                        )));
                    }
                    for ir in &inner_out.rows {
                        row_buf.clear();
                        row_buf.extend_from_slice(row);
                        let mut matches_existing = true;
                        for ((_, existing), val) in target_cols.iter().zip(ir.iter()) {
                            if let Some(idx) = existing {
                                if !values_pred_equal(&row_buf[*idx], val) {
                                    matches_existing = false;
                                    break;
                                }
                            } else {
                                row_buf.push(val.clone());
                            }
                        }
                        if matches_existing {
                            out.push_row_slice(&row_buf);
                        }
                    }
                }
            }
        }

        Ok(out)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "index nested-loop probe receives bound/unbound term specs, schema, and deadline"
    )]
    fn probe_now_index(
        target_view: &WorldView,
        current_rel: &Relation,
        e_const: Option<EntityId>,
        e_var: Option<VarId>,
        e_col: Option<usize>,
        a_const: Option<&Attribute>,
        a_var: Option<VarId>,
        a_col: Option<usize>,
        v_term: &Term,
        typed_v_lit: Option<&Value>,
        v_var: Option<VarId>,
        v_col: Option<usize>,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Relation, MesoError> {
        let mut out_vars = current_rel.vars.clone();
        let has_new_e = append_new_var(&mut out_vars, e_var).is_some();
        let has_new_a = append_new_var(&mut out_vars, a_var).is_some();
        let has_new_v = append_new_var(&mut out_vars, v_var).is_some();

        let mut out = Relation::with_capacity(out_vars, current_rel.rows);
        let mut rev_scratch: Vec<EntityId> = Vec::new();
        let rev_csr: Option<Arc<crate::wcoj::CsrGraph>> = if e_const.is_none()
            && e_col.is_none()
            && let Some(attr) = a_const
            && attr.value_type == ValueType::Ref
        {
            target_view.get_cached_csr(attr.id)
        } else {
            None
        };

        for r in 0..current_rel.rows {
            if (r & 0xFF) == 0 {
                check_deadline(deadline)?;
            }

            let base_row = current_rel.row(r);

            let resolved_e: Option<EntityId> = if let Some(eid) = e_const {
                Some(eid)
            } else if let Some(ci) = e_col {
                let Some(eid) = value_as_entity_id(&base_row[ci]) else {
                    continue; // Negative Int64 or non-ID value matches nothing
                };
                Some(eid)
            } else {
                None
            };

            let resolved_a: Option<AttributeId> = if let Some(attr) = a_const {
                Some(attr.id)
            } else if let Some(ci) = a_col {
                match &base_row[ci] {
                    Value::Keyword(kw) => active_schema.get_id(kw),
                    other => {
                        let Some(aid_u64) = value_as_entity_id(other) else {
                            continue;
                        };
                        let Ok(aid) = AttributeId::try_from(aid_u64) else {
                            continue;
                        };
                        if active_schema.get_by_id(aid).is_none() {
                            continue;
                        }
                        Some(aid)
                    }
                }
            } else {
                None
            };

            let mut emit = |cand_e: EntityId, cand_a: AttributeId, cand_v: Value| {
                // Verify repeated / bound variables & literal filters
                if let Some(ci) = e_col
                    && !values_join_equal(&base_row[ci], &Value::Ref(cand_e))
                {
                    return;
                }
                if let Some(ci) = a_col {
                    let a_matches = match &base_row[ci] {
                        Value::Keyword(kw) => active_schema.get_id(kw) == Some(cand_a),
                        other => values_join_equal(other, &Value::Int64(i64::from(cand_a))),
                    };
                    if !a_matches {
                        return;
                    }
                }
                if let Some(ci) = v_col
                    && !values_join_equal(&base_row[ci], &cand_v)
                {
                    return;
                }
                if let Some(lit) = typed_v_lit {
                    if a_const.is_some() {
                        if &cand_v != lit {
                            return;
                        }
                    } else if !untyped_literal_matches(v_term, &cand_v) {
                        return;
                    }
                }

                // Check same-clause variable repeats (e.g. `[?x :friend ?x]` or `[?x ?x ?v]`)
                if e_var.is_some()
                    && e_var == v_var
                    && !values_join_equal(&Value::Ref(cand_e), &cand_v)
                {
                    return;
                }
                if e_var.is_some() && e_var == a_var && cand_e != u64::from(cand_a) {
                    return;
                }
                if a_var.is_some()
                    && a_var == v_var
                    && !values_join_equal(&Value::Int64(i64::from(cand_a)), &cand_v)
                {
                    return;
                }

                out.data.extend_from_slice(base_row);
                if has_new_e {
                    out.data.push(Value::Ref(cand_e));
                }
                if has_new_a {
                    out.data.push(Value::Int64(i64::from(cand_a)));
                }
                if has_new_v {
                    out.data.push(cand_v);
                }
                out.rows += 1;
            };

            if let Some(eid) = resolved_e {
                if let Some(aid) = resolved_a {
                    let is_many = active_schema
                        .get_by_id(aid)
                        .is_some_and(|m| m.cardinality == Cardinality::Many);
                    if is_many {
                        for val in target_view.now_get_many(eid, aid)? {
                            emit(eid, aid, val);
                        }
                    } else if let Some(val) = target_view.now_get_one(eid, aid)? {
                        emit(eid, aid, val);
                    }
                } else {
                    for (aid, val) in target_view.now_scan_entity(eid)? {
                        if active_schema.get_by_id(aid).is_some() {
                            emit(eid, aid, val);
                        }
                    }
                }
            } else if let Some(attr) = a_const {
                // `e` is unbound, `a` is known, and `v` is bound via `typed_v_lit` or `v_col`
                let probe_v: Value = if let Some(lit) = typed_v_lit {
                    lit.clone()
                } else if let Some(ci) = v_col {
                    let raw = &base_row[ci];
                    if attr.value_type == ValueType::Ref {
                        let Some(target_id) = value_as_entity_id(raw) else {
                            continue;
                        };
                        Value::Ref(target_id)
                    } else if attr.value_type == ValueType::Int64
                        && let Value::Ref(u) = raw
                    {
                        let Ok(i) = i64::try_from(*u) else {
                            continue;
                        };
                        Value::Int64(i)
                    } else {
                        raw.clone()
                    }
                } else {
                    continue;
                };

                if !value_matches_schema_type(&probe_v, &attr.value_type) {
                    continue;
                }

                if attr.value_type == ValueType::Ref
                    && let Value::Ref(target_e) = probe_v
                {
                    // CSR / VAET Reverse Reference Index Lookup
                    if let Some(ref csr) = rev_csr {
                        for &source_e in csr.rev_neighbors(target_e) {
                            emit(source_e, attr.id, Value::Ref(target_e));
                        }
                    } else {
                        rev_scratch.clear();
                        target_view.now_fill_reverse_refs(target_e, attr.id, &mut rev_scratch)?;
                        for &source_e in &rev_scratch {
                            emit(source_e, attr.id, Value::Ref(target_e));
                        }
                    }
                } else {
                    // AVET Exact Value Lookup
                    for match_e in target_view.now_get_avet_exact(attr.id, &probe_v)? {
                        emit(match_e, attr.id, probe_v.clone());
                    }
                }
            }
        }

        Ok(out)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "Now-mode pattern scan receives datom term specs, range bounds, schema, and deadline"
    )]
    fn scan_now_pattern(
        &self,
        target_view: &WorldView,
        e_const: Option<EntityId>,
        e_var: Option<VarId>,
        a_const: Option<&Attribute>,
        a_var: Option<VarId>,
        v_term: &Term,
        typed_v_lit: Option<&Value>,
        v_var: Option<VarId>,
        static_ranges: &AHashMap<VarId, Vec<RangeBound>>,
        active_schema: &SchemaMap,
        deadline: Option<Instant>,
    ) -> Result<Relation, MesoError> {
        check_deadline(deadline)?;

        let mut out_vars = Vec::with_capacity(3);
        let e_pos = append_new_var(&mut out_vars, e_var);
        let a_pos = append_new_var(&mut out_vars, a_var);
        let v_pos = append_new_var(&mut out_vars, v_var);

        let e_bounds = e_var
            .and_then(|vid| static_ranges.get(&vid))
            .and_then(|b| compute_entity_id_bounds(b));
        if let Some((lo, hi)) = e_bounds
            && lo > hi
        {
            return Ok(Relation::empty(out_vars));
        }
        let (e_min, e_max) = e_bounds.unwrap_or((0, u64::MAX));

        let mut out = Relation::with_capacity(out_vars.clone(), 16);
        let mut row_buf = vec![Value::Boolean(false); out_vars.len()];

        let mut emit = |cand_e: EntityId, cand_a: AttributeId, cand_v: Value| {
            if cand_e < e_min || cand_e > e_max {
                return;
            }
            if let Some(lit) = typed_v_lit {
                if a_const.is_some() {
                    if &cand_v != lit {
                        return;
                    }
                } else if !untyped_literal_matches(v_term, &cand_v) {
                    return;
                }
            }
            if e_var.is_some() && e_var == v_var && !values_join_equal(&Value::Ref(cand_e), &cand_v)
            {
                return;
            }
            if e_var.is_some() && e_var == a_var && cand_e != u64::from(cand_a) {
                return;
            }
            if a_var.is_some()
                && a_var == v_var
                && !values_join_equal(&Value::Int64(i64::from(cand_a)), &cand_v)
            {
                return;
            }

            if let Some(p) = e_pos {
                row_buf[p] = Value::Ref(cand_e);
            }
            if let Some(p) = a_pos {
                row_buf[p] = Value::Int64(i64::from(cand_a));
            }
            if let Some(p) = v_pos {
                row_buf[p] = cand_v;
            }
            out.push_row_slice(&row_buf);
        };

        if let Some(eid) = e_const {
            if let Some(attr) = a_const {
                if attr.cardinality == Cardinality::Many {
                    for val in target_view.now_get_many(eid, attr.id)? {
                        emit(eid, attr.id, val);
                    }
                } else if let Some(val) = target_view.now_get_one(eid, attr.id)? {
                    emit(eid, attr.id, val);
                }
            } else {
                for (aid, val) in target_view.now_scan_entity(eid)? {
                    if active_schema.get_by_id(aid).is_some() {
                        emit(eid, aid, val);
                    }
                }
            }
            return Ok(out);
        }

        if let Some(attr) = a_const {
            if let Some(lit) = typed_v_lit {
                if attr.value_type == ValueType::Ref
                    && let Value::Ref(target_e) = *lit
                {
                    for source_e in now_reverse_refs(target_view, target_e, attr.id)? {
                        emit(source_e, attr.id, Value::Ref(target_e));
                    }
                } else {
                    for match_e in target_view.now_get_avet_exact(attr.id, lit)? {
                        emit(match_e, attr.id, lit.clone());
                    }
                }
                return Ok(out);
            }

            // Check for AVET value range pushdown on `?v`
            if let Some(v_vid) = v_var
                && let Some(v_bounds) = static_ranges.get(&v_vid)
                && let Some((v_min_sort, v_max_sort)) =
                    compute_avet_sort_bounds(v_bounds, &attr.value_type)
            {
                if v_min_sort > v_max_sort {
                    return Ok(Relation::empty(out_vars));
                }
                for (idx, (eid, val)) in self
                    .view
                    .now_range_scan_avet(attr.id, v_min_sort, v_max_sort)?
                    .into_iter()
                    .enumerate()
                {
                    if (idx & 0xFF) == 0 {
                        check_deadline(deadline)?;
                    }
                    if value_satisfies_bounds(&val, v_bounds) {
                        emit(eid, attr.id, val);
                    }
                }
                return Ok(out);
            }

            // Scan attribute via AEVT (+ entity range pushdown if any)
            for (idx, (eid, val)) in
                now_scan_aevt_range(target_view, active_schema, attr.id, e_min, e_max)?
                    .into_iter()
                    .enumerate()
            {
                if (idx & 0xFF) == 0 {
                    check_deadline(deadline)?;
                }
                emit(eid, attr.id, val);
            }
            return Ok(out);
        }

        // Unbound `e` and unbound `a`: full EAVT + RamOverlay Now scan
        for (idx, (eid, aid, val)) in now_scan_all_datoms(target_view, active_schema, e_min, e_max)?
            .into_iter()
            .enumerate()
        {
            if (idx & 0xFF) == 0 {
                check_deadline(deadline)?;
            }
            emit(eid, aid, val);
        }

        Ok(out)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "temporal pattern scan receives all 5 datom term specs, ranges, schema, cardinality set, and deadline"
    )]
    fn scan_temporal_pattern(
        &self,
        target_view: &WorldView,
        current_rel: &Relation,
        e_const: Option<EntityId>,
        e_var: Option<VarId>,
        a_const: Option<&Attribute>,
        a_var: Option<VarId>,
        v_term: &Term,
        typed_v_lit: Option<&Value>,
        v_var: Option<VarId>,
        tx_const: Option<u64>,
        tx_var: Option<VarId>,
        op_const: Option<bool>,
        op_var: Option<VarId>,
        static_ranges: &AHashMap<VarId, Vec<RangeBound>>,
        active_schema: &SchemaMap,
        many_attrs: &AHashSet<AttributeId>,
        deadline: Option<Instant>,
    ) -> Result<Relation, MesoError> {
        check_deadline(deadline)?;

        let mut out_vars = Vec::with_capacity(5);
        let e_pos = append_new_var(&mut out_vars, e_var);
        let a_pos = append_new_var(&mut out_vars, a_var);
        let v_pos = append_new_var(&mut out_vars, v_var);
        let tx_pos = append_new_var(&mut out_vars, tx_var);
        let op_pos = append_new_var(&mut out_vars, op_var);

        let e_bounds = e_var
            .and_then(|vid| static_ranges.get(&vid))
            .and_then(|b| compute_entity_id_bounds(b));
        if let Some((lo, hi)) = e_bounds
            && lo > hi
        {
            return Ok(Relation::empty(out_vars));
        }

        // If `current_rel` already binds `e_var` to a small set of entity IDs, push them down
        // to `TemporalScanner` so Parquet ZoneMaps and BloomFilters prune irrelevant row groups.
        let mut bound_e_set: Option<BTreeSet<EntityId>> = None;
        if e_const.is_none()
            && let Some(ev) = e_var
            && let Some(ci) = current_rel.col_index(ev)
            && current_rel.rows <= INDEX_PROBE_ROW_THRESHOLD
        {
            let mut set = BTreeSet::new();
            for r in 0..current_rel.rows {
                if let Some(eid) = value_as_entity_id(&current_rel.row(r)[ci]) {
                    if let Some((lo, hi)) = e_bounds
                        && (eid < lo || eid > hi)
                    {
                        continue;
                    }
                    set.insert(eid);
                }
            }
            if set.is_empty() {
                return Ok(Relation::empty(out_vars));
            }
            bound_e_set = Some(set);
        }

        let attr_value_type = a_const.map(|a| &a.value_type);

        let mut rows = Vec::new();
        if let Some(ref eset) = bound_e_set
            && eset.len() <= 16
        {
            for &eid in eset {
                check_deadline(deadline)?;

                let filter = ScanFilter {
                    entity_id: Some(eid),
                    attr_id: a_const.map(|a| a.id),
                    valid_at: self.as_of,
                    as_of_tx: self.as_of_tx,
                    as_of_tx_time: self.as_of_tx_time,
                    history: self.history,
                    ..Default::default()
                };

                rows.extend(temporal::scan_temporal_cached(
                    &target_view.compacted_meta,
                    &target_view.volatile_meta,
                    &target_view.ram_batches,
                    many_attrs,
                    &filter,
                    attr_value_type,
                )?);
            }
        } else {
            let entity_range = if let Some(ref eset) = bound_e_set {
                let lo = *eset.first().unwrap();
                let hi = *eset.last().unwrap();
                Some((lo, hi))
            } else {
                e_bounds
            };

            let filter = ScanFilter {
                entity_id: e_const,
                entity_range,
                attr_id: a_const.map(|a| a.id),
                valid_at: self.as_of,
                as_of_tx: self.as_of_tx,
                as_of_tx_time: self.as_of_tx_time,
                history: self.history,
            };
            rows = temporal::scan_temporal_cached(
                &target_view.compacted_meta,
                &target_view.volatile_meta,
                &target_view.ram_batches,
                many_attrs,
                &filter,
                attr_value_type,
            )?;
        }

        let mut out = Relation::with_capacity(out_vars.clone(), rows.len());
        let mut row_buf = vec![Value::Boolean(false); out_vars.len()];

        for (idx, row) in rows.into_iter().enumerate() {
            if (idx & 0xFF) == 0 {
                check_deadline(deadline)?;
            }

            if let Some(ref eset) = bound_e_set
                && !eset.contains(&row.e)
            {
                continue;
            }
            if active_schema.get_by_id(row.a).is_none() {
                continue;
            }
            if let Some(expected_tx) = tx_const
                && row.t != expected_tx
            {
                continue;
            }
            if let Some(expected_op) = op_const
                && row.op != expected_op
            {
                continue;
            }
            if let Some(lit) = typed_v_lit {
                if a_const.is_some() {
                    if &row.v != lit {
                        continue;
                    }
                } else if !untyped_literal_matches(v_term, &row.v) {
                    continue;
                }
            }

            // Same-pattern repeated-variable consistency checks
            let e_val = Value::Ref(row.e);
            let a_val = Value::Int64(i64::from(row.a));
            let tx_val = Value::Ref(row.t);
            let op_val = Value::Boolean(row.op);

            if e_var.is_some() && e_var == v_var && !values_join_equal(&e_val, &row.v) {
                continue;
            }
            if e_var.is_some() && e_var == a_var && row.e != u64::from(row.a) {
                continue;
            }
            if e_var.is_some() && e_var == tx_var && row.e != row.t {
                continue;
            }
            if a_var.is_some() && a_var == v_var && !values_join_equal(&a_val, &row.v) {
                continue;
            }
            if v_var.is_some() && v_var == tx_var && !values_join_equal(&row.v, &tx_val) {
                continue;
            }
            if v_var.is_some() && v_var == op_var && !values_join_equal(&row.v, &op_val) {
                continue;
            }

            if let Some(p) = e_pos {
                row_buf[p] = e_val;
            }
            if let Some(p) = a_pos {
                row_buf[p] = a_val;
            }
            if let Some(p) = v_pos {
                row_buf[p] = row.v;
            }
            if let Some(p) = tx_pos {
                row_buf[p] = tx_val;
            }
            if let Some(p) = op_pos {
                row_buf[p] = op_val;
            }
            out.push_row_slice(&row_buf);
        }

        Ok(out)
    }

    // =========================================================================
    // Cycle-Safe Semi-Naive Recursive Rule Engine (`RuleSet`)
    // =========================================================================

    fn eval_tc_stratum(
        rname: &str,
        spec: &TransitiveClosureSpec,
        rules_by_name: &AHashMap<String, Vec<&RuleDef>>,
        outer_where: Option<&[WhereClause]>,
        ctx: &ExecCtx<'_>,
    ) -> Result<Vec<Vec<Value>>, MesoError> {
        let db_ctx = ctx.db_env.get(spec.src.as_deref())?;
        let view = db_ctx.view();

        let referenced_by_other_rule = rules_by_name.iter().any(|(other_name, other_defs)| {
            other_name != rname
                && other_defs.iter().any(|def| {
                    if clauses_contain_subquery(&def.body) {
                        return true;
                    }
                    let mut refs = Vec::new();
                    collect_referenced_rules(&def.body, &mut refs);
                    refs.iter().any(|r| r == rname)
                })
        });

        if !referenced_by_other_rule && let Some(clauses) = outer_where {
            let mut sites: Vec<&[Term]> = Vec::new();
            if collect_rule_call_sites(clauses, rname, &mut sites) {
                if sites.is_empty() {
                    return Ok(Vec::new());
                }

                let all_both_const = sites.iter().all(|args| {
                    args.len() == 2
                        && matches!(
                            (&args[0], &args[1]),
                            (Term::Integer(a), Term::Integer(b)) if *a >= 0 && *b >= 0
                        )
                });
                if all_both_const {
                    let mut pairs: BTreeSet<(u64, u64)> = BTreeSet::new();
                    for args in &sites {
                        if let (Term::Integer(a), Term::Integer(b)) = (&args[0], &args[1]) {
                            pairs.insert(((*a).cast_unsigned(), (*b).cast_unsigned()));
                        }
                    }
                    let mut rows = Vec::with_capacity(pairs.len());
                    if let Some(csr) = view.get_cached_csr(spec.attr_id) {
                        let tc = TcGraphView::new(csr.rank_csr(), spec);
                        for (c0, c1) in pairs {
                            if tc.is_reachable_id(c0, c1, ctx.deadline)? {
                                rows.push(vec![Value::Ref(c0), Value::Ref(c1)]);
                            }
                        }
                    } else {
                        for (c0, c1) in pairs {
                            if cold_btree_tc_is_reachable(view, spec, c0, c1, ctx.deadline)? {
                                rows.push(vec![Value::Ref(c0), Value::Ref(c1)]);
                            }
                        }
                    }
                    return Ok(rows);
                }

                let all_arg0_const = sites
                    .iter()
                    .all(|args| args.len() == 2 && matches!(&args[0], Term::Integer(a) if *a >= 0));
                if all_arg0_const {
                    let mut consts: BTreeSet<u64> = BTreeSet::new();
                    for args in &sites {
                        if let Term::Integer(a) = &args[0] {
                            consts.insert((*a).cast_unsigned());
                        }
                    }
                    if consts.len() <= 16 {
                        let mut rows = Vec::new();
                        if let Some(csr) = view.get_cached_csr(spec.attr_id) {
                            let tc = TcGraphView::new(csr.rank_csr(), spec);
                            for c0 in consts {
                                if let Some(vis) = tc.forward_bfs_from_id(c0, ctx.deadline)? {
                                    for_each_set_bit(vis.as_slice(), |r| {
                                        rows.push(vec![
                                            Value::Ref(c0),
                                            Value::Ref(tc.rcsr.all_nodes[r as usize]),
                                        ]);
                                        std::ops::ControlFlow::Continue(())
                                    });
                                }
                            }
                        } else {
                            for c0 in consts {
                                for dst in cold_btree_tc_forward_bfs(view, spec, c0, ctx.deadline)?
                                {
                                    rows.push(vec![Value::Ref(c0), Value::Ref(dst)]);
                                }
                            }
                        }
                        return Ok(rows);
                    }
                }

                let all_arg1_const = sites
                    .iter()
                    .all(|args| args.len() == 2 && matches!(&args[1], Term::Integer(b) if *b >= 0));
                if all_arg1_const {
                    let mut consts: BTreeSet<u64> = BTreeSet::new();
                    for args in &sites {
                        if let Term::Integer(b) = &args[1] {
                            consts.insert((*b).cast_unsigned());
                        }
                    }
                    if consts.len() <= 16 {
                        let mut rows = Vec::new();
                        if let Some(csr) = view.get_cached_csr(spec.attr_id) {
                            let tc = TcGraphView::new(csr.rank_csr(), spec);
                            for c1 in consts {
                                if let Some(vis) = tc.backward_bfs_from_id(c1, ctx.deadline)? {
                                    for_each_set_bit(vis.as_slice(), |r| {
                                        rows.push(vec![
                                            Value::Ref(tc.rcsr.all_nodes[r as usize]),
                                            Value::Ref(c1),
                                        ]);
                                        std::ops::ControlFlow::Continue(())
                                    });
                                }
                            }
                        } else {
                            for c1 in consts {
                                for src in cold_btree_tc_backward_bfs(view, spec, c1, ctx.deadline)?
                                {
                                    rows.push(vec![Value::Ref(src), Value::Ref(c1)]);
                                }
                            }
                        }
                        return Ok(rows);
                    }
                }
            }
        }

        let csr = view.get_or_build_csr(spec.attr_id, spec.is_many)?;
        let tc = TcGraphView::new(csr.rank_csr(), spec);
        let mut rows = Vec::new();
        tc.for_each_all_pairs(ctx.deadline, |u, v| {
            rows.push(vec![Value::Ref(u), Value::Ref(v)]);
            std::ops::ControlFlow::Continue(())
        })?;
        Ok(rows)
    }

    fn execute_rule_expr(
        &self,
        rule_name: &str,
        args: &[Term],
        current_rel: Relation,
        interner: &mut VarInterner,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
    ) -> Result<Relation, MesoError> {
        let table = rules
            .get(rule_name)
            .ok_or_else(|| MesoError::PlanError(format!("Unknown rule: {rule_name}")))?;
        if args.len() != table.arity {
            return Err(MesoError::PlanError(format!(
                "Rule {} arity mismatch: expected {}, got {}",
                rule_name,
                table.arity,
                args.len()
            )));
        }

        let mut rel_vars: Vec<VarId> = Vec::new();
        let mut col_map: Vec<usize> = Vec::new();
        let mut dup_checks: Vec<(usize, usize)> = Vec::new();
        let mut const_filters: Vec<(usize, Value)> = Vec::new();

        for (i, arg) in args.iter().enumerate() {
            match arg {
                Term::Variable(vname) => {
                    let vid = interner.get_or_intern(vname)?;
                    if let Some(first_pos) = rel_vars.iter().position(|&v| v == vid) {
                        dup_checks.push((col_map[first_pos], i));
                    } else {
                        rel_vars.push(vid);
                        col_map.push(i);
                    }
                }
                Term::Blank => {}
                other => {
                    if let Some(val) = literal_term_to_value(other) {
                        const_filters.push((i, val));
                    } else {
                        return Err(MesoError::InvalidQuery(format!(
                            "Unsupported rule argument in {rule_name}: {other:?}"
                        )));
                    }
                }
            }
        }

        if current_rel.is_empty() {
            let mut out_vars = current_rel.vars;
            for vid in rel_vars {
                if !out_vars.contains(&vid) {
                    out_vars.push(vid);
                }
            }
            return Ok(Relation::empty(out_vars));
        }

        let join_rows = |rows: &[Vec<Value>]| -> Result<Relation, MesoError> {
            let rule_rel = rows_to_relation(rows, &rel_vars, &col_map, &const_filters, &dup_checks)
                .deduplicate();
            hash_join_with_deadline(&current_rel, &rule_rel, ctx.deadline)
        };

        if let Some(rows_arc) = table.materialized_rows() {
            return join_rows(&rows_arc);
        }

        match &table.plan {
            RuleEvalPlan::Materialized(rows) => join_rows(rows),
            RuleEvalPlan::DemandNonRecursive { defs, ref_args } => {
                let mut bound_specs: Vec<(usize, BoundRuleArg<'_>)> = Vec::new();
                for (i, arg) in args.iter().enumerate() {
                    if let Some((_, val)) = const_filters.iter().find(|&&(ci, _)| ci == i) {
                        bound_specs.push((i, BoundRuleArg::Const(val)));
                    } else if let Term::Variable(vname) = arg
                        && let Some(ci) = interner
                            .lookup(vname)
                            .and_then(|vid| current_rel.col_index(vid))
                    {
                        bound_specs.push((i, BoundRuleArg::RelCol(ci)));
                    }
                }

                if !bound_specs.is_empty() && current_rel.rows <= INDEX_PROBE_ROW_THRESHOLD {
                    let rows = self.eval_seeded_non_recursive(
                        defs,
                        ref_args,
                        &bound_specs,
                        &current_rel,
                        ctx,
                        rules,
                    )?;
                    join_rows(&rows)
                } else {
                    let rows_arc = self.get_or_materialize_full_rule(table, ctx, rules)?;
                    join_rows(&rows_arc)
                }
            }
            RuleEvalPlan::DemandLinearTransitive(plan) => {
                let seed0 = extract_binary_arg_seeds(
                    &args[0],
                    plan.arg0_is_ref,
                    &current_rel,
                    interner,
                    MAX_SEEDED_TC_FRONTIER,
                );
                let seed1 = extract_binary_arg_seeds(
                    &args[1],
                    plan.arg1_is_ref,
                    &current_rel,
                    interner,
                    MAX_SEEDED_TC_FRONTIER,
                );

                if matches!(seed0, SeededArgState::Empty) || matches!(seed1, SeededArgState::Empty)
                {
                    return join_rows(&[]);
                }

                match (seed0, seed1) {
                    (SeededArgState::Seeds(s0), SeededArgState::Seeds(s1)) => {
                        if ctx.use_now_indexes
                            && let Some(ref spec) = plan.tc_spec
                            && s0.len().saturating_mul(s1.len()) <= 16
                        {
                            let db_ctx = ctx.db_env.get(spec.src.as_deref())?;
                            let view = db_ctx.view();
                            let mut rows = Vec::new();
                            if let Some(csr) = view.get_cached_csr(spec.attr_id) {
                                let tc = TcGraphView::new(csr.rank_csr(), spec);
                                for v0 in &s0 {
                                    let Some(c0) = value_as_entity_id(v0) else {
                                        continue;
                                    };
                                    for v1 in &s1 {
                                        let Some(c1) = value_as_entity_id(v1) else {
                                            continue;
                                        };
                                        if tc.is_reachable_id(c0, c1, ctx.deadline)? {
                                            rows.push(vec![Value::Ref(c0), Value::Ref(c1)]);
                                        }
                                    }
                                }
                            } else {
                                for v0 in &s0 {
                                    let Some(c0) = value_as_entity_id(v0) else {
                                        continue;
                                    };
                                    for v1 in &s1 {
                                        let Some(c1) = value_as_entity_id(v1) else {
                                            continue;
                                        };
                                        if cold_btree_tc_is_reachable(
                                            view,
                                            spec,
                                            c0,
                                            c1,
                                            ctx.deadline,
                                        )? {
                                            rows.push(vec![Value::Ref(c0), Value::Ref(c1)]);
                                        }
                                    }
                                }
                            }
                            return join_rows(&rows);
                        }

                        let rows = if s0.len() <= s1.len() {
                            self.eval_seeded_linear_transitive(plan, &s0, true, ctx, rules)?
                        } else {
                            self.eval_seeded_linear_transitive(plan, &s1, false, ctx, rules)?
                        };
                        join_rows(&rows)
                    }
                    (SeededArgState::Seeds(s0), _) => {
                        let rows =
                            self.eval_seeded_linear_transitive(plan, &s0, true, ctx, rules)?;
                        join_rows(&rows)
                    }
                    (_, SeededArgState::Seeds(s1)) => {
                        let rows =
                            self.eval_seeded_linear_transitive(plan, &s1, false, ctx, rules)?;
                        join_rows(&rows)
                    }
                    _ => {
                        let rows_arc = self.get_or_materialize_full_rule(table, ctx, rules)?;
                        join_rows(&rows_arc)
                    }
                }
            }
        }
    }

    fn eval_seeded_non_recursive(
        &self,
        defs: &[RuleDef],
        ref_args: &[bool],
        bound_args: &[(usize, BoundRuleArg<'_>)],
        current_rel: &Relation,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
    ) -> Result<Vec<Vec<Value>>, MesoError> {
        let k = bound_args.len();
        let mut seen_seeds: AHashSet<Vec<JoinScalar>> = AHashSet::with_capacity(current_rel.rows);
        let mut seed_rows: Vec<Vec<Value>> = Vec::with_capacity(current_rel.rows);

        'outer_row: for r in 0..current_rel.rows {
            let row = current_rel.row(r);
            let mut vals = Vec::with_capacity(k);
            let mut key = Vec::with_capacity(k);
            for &(arg_pos, src) in bound_args {
                let raw = match src {
                    BoundRuleArg::Const(v) => v,
                    BoundRuleArg::RelCol(ci) => &row[ci],
                };
                let norm = if ref_args.get(arg_pos).copied().unwrap_or(false) {
                    let Some(eid) = value_as_entity_id(raw) else {
                        continue 'outer_row;
                    };
                    Value::Ref(eid)
                } else {
                    raw.clone()
                };
                key.push(JoinScalar::from_value(&norm));
                vals.push(norm);
            }
            if seen_seeds.insert(key) {
                seed_rows.push(vals);
            }
        }

        if seed_rows.is_empty() {
            return Ok(Vec::new());
        }

        let mut total_seen: AHashSet<Vec<Value>> = AHashSet::new();
        let mut out_tuples: Vec<Vec<Value>> = Vec::new();

        for def in defs {
            check_deadline(ctx.deadline)?;

            let mut sub_interner = VarInterner::new();
            let mut seed_vars = Vec::with_capacity(k);
            for &(arg_pos, _) in bound_args {
                seed_vars.push(sub_interner.get_or_intern(&def.head.args[arg_pos])?);
            }
            let mut seed_rel = Relation::with_capacity(seed_vars, seed_rows.len());
            for srow in &seed_rows {
                seed_rel.push_row_slice(srow);
            }

            let body_rel =
                self.eval_clauses(&def.body, seed_rel, &mut sub_interner, ctx, rules, &[])?;

            let mut head_col_indices = Vec::with_capacity(def.head.args.len());
            for arg in &def.head.args {
                let vid = sub_interner.lookup(arg).ok_or_else(|| {
                    MesoError::PlanError(format!(
                        "Unbound variable {} in rule {}",
                        arg, def.head.name
                    ))
                })?;
                let ci = body_rel.col_index(vid).ok_or_else(|| {
                    MesoError::PlanError(format!(
                        "Unbound variable {} in rule {}",
                        arg, def.head.name
                    ))
                })?;
                head_col_indices.push(ci);
            }

            for br in 0..body_rel.rows {
                let brow = body_rel.row(br);
                let mut tuple = Vec::with_capacity(head_col_indices.len());
                for &ci in &head_col_indices {
                    tuple.push(brow[ci].clone());
                }
                if total_seen.insert(tuple.clone()) {
                    out_tuples.push(tuple);
                }
            }
        }

        Ok(out_tuples)
    }

    fn eval_seeded_linear_transitive(
        &self,
        plan: &LinearTransitivePlan,
        seeds: &[Value],
        forward: bool,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
    ) -> Result<Vec<Vec<Value>>, MesoError> {
        if seeds.is_empty() {
            return Ok(Vec::new());
        }

        // Fast Sub-Path: single-Ref transitive closure over warm RankCsr or cold B+Tree walk.
        if ctx.use_now_indexes
            && let Some(ref spec) = plan.tc_spec
        {
            let db_ctx = ctx.db_env.get(spec.src.as_deref())?;
            let view = db_ctx.view();
            let mut out = Vec::new();

            if let Some(csr) = view.get_cached_csr(spec.attr_id) {
                let tc = TcGraphView::new(csr.rank_csr(), spec);
                for seed_val in seeds {
                    let Some(id) = value_as_entity_id(seed_val) else {
                        continue;
                    };
                    if forward {
                        if let Some(vis) = tc.forward_bfs_from_id(id, ctx.deadline)? {
                            for_each_set_bit(vis.as_slice(), |r| {
                                out.push(vec![
                                    Value::Ref(id),
                                    Value::Ref(tc.rcsr.all_nodes[r as usize]),
                                ]);
                                std::ops::ControlFlow::Continue(())
                            });
                        }
                    } else if let Some(vis) = tc.backward_bfs_from_id(id, ctx.deadline)? {
                        for_each_set_bit(vis.as_slice(), |r| {
                            out.push(vec![
                                Value::Ref(tc.rcsr.all_nodes[r as usize]),
                                Value::Ref(id),
                            ]);
                            std::ops::ControlFlow::Continue(())
                        });
                    }
                }
            } else {
                for seed_val in seeds {
                    let Some(id) = value_as_entity_id(seed_val) else {
                        continue;
                    };
                    if forward {
                        for dst in cold_btree_tc_forward_bfs(view, spec, id, ctx.deadline)? {
                            out.push(vec![Value::Ref(id), Value::Ref(dst)]);
                        }
                    } else {
                        for src in cold_btree_tc_backward_bfs(view, spec, id, ctx.deadline)? {
                            out.push(vec![Value::Ref(src), Value::Ref(id)]);
                        }
                    }
                }
            }

            return Ok(out);
        }

        // General 64-bit bitmask multi-source 1+-hop BFS over arbitrary multi-clause base step B.
        debug_assert!(seeds.len() <= MAX_SEEDED_TC_FRONTIER);
        let mut reached: AHashMap<JoinScalar, (Value, u64)> = AHashMap::new();
        let mut expanded: AHashMap<JoinScalar, u64> = AHashMap::with_capacity(seeds.len() * 4);
        let mut frontier: Vec<(Value, u64)> = Vec::with_capacity(seeds.len());

        for (idx, s_val) in seeds.iter().enumerate() {
            let bit = 1u64 << idx;
            expanded.insert(JoinScalar::from_value(s_val), bit);
            frontier.push((s_val.clone(), bit));
        }

        let (in_arg_idx, out_arg_idx, out_is_ref) = if forward {
            (0, 1, plan.arg1_is_ref)
        } else {
            (1, 0, plan.arg0_is_ref)
        };

        let mut iter = 0usize;
        while !frontier.is_empty() {
            check_deadline(ctx.deadline)?;
            if iter >= MAX_RULE_ITERATIONS {
                return Err(MesoError::PlanError(format!(
                    "Recursive rule exceeded MAX_RULE_ITERATIONS ({MAX_RULE_ITERATIONS})"
                )));
            }
            iter += 1;

            let mut frontier_masks: AHashMap<JoinScalar, u64> =
                AHashMap::with_capacity(frontier.len());
            let mut sub_interner = VarInterner::new();
            let v_in = sub_interner.get_or_intern(&plan.base_def.head.args[in_arg_idx])?;
            let v_out = sub_interner.get_or_intern(&plan.base_def.head.args[out_arg_idx])?;
            let mut seed_rel = Relation::with_capacity(vec![v_in], frontier.len());

            for (val, mask) in frontier {
                frontier_masks.insert(JoinScalar::from_value(&val), mask);
                seed_rel.push_row_slice(std::slice::from_ref(&val));
            }

            let step_rel = self.eval_clauses(
                &plan.base_def.body,
                seed_rel,
                &mut sub_interner,
                ctx,
                rules,
                &[],
            )?;

            let ci_in = step_rel.col_index(v_in).ok_or_else(|| {
                MesoError::PlanError(format!(
                    "Unbound variable {} in rule {}",
                    plan.base_def.head.args[in_arg_idx], plan.rule_name
                ))
            })?;
            let ci_out = step_rel.col_index(v_out).ok_or_else(|| {
                MesoError::PlanError(format!(
                    "Unbound variable {} in rule {}",
                    plan.base_def.head.args[out_arg_idx], plan.rule_name
                ))
            })?;

            if step_rel.is_empty() {
                break;
            }

            let mut next_wave: AHashMap<JoinScalar, (Value, u64)> = AHashMap::new();
            for r in 0..step_rel.rows {
                let row = step_rel.row(r);
                let in_key = JoinScalar::from_value(&row[ci_in]);
                let Some(&in_mask) = frontier_masks.get(&in_key) else {
                    continue;
                };
                if in_mask == 0 {
                    continue;
                }

                let out_val = if out_is_ref {
                    let Some(eid) = value_as_entity_id(&row[ci_out]) else {
                        continue;
                    };
                    Value::Ref(eid)
                } else {
                    row[ci_out].clone()
                };
                let out_key = JoinScalar::from_value(&out_val);

                reached
                    .entry(out_key.clone())
                    .and_modify(|(_, m)| *m |= in_mask)
                    .or_insert_with(|| (out_val.clone(), in_mask));

                let exp_entry = expanded.entry(out_key.clone()).or_insert(0);
                let new_bits = in_mask & !*exp_entry;
                if new_bits != 0 {
                    *exp_entry |= new_bits;
                    next_wave
                        .entry(out_key)
                        .and_modify(|(_, m)| *m |= new_bits)
                        .or_insert((out_val, new_bits));
                }
            }

            frontier = next_wave.into_values().collect();
        }

        let mut out = Vec::with_capacity(reached.len());
        for (other_val, mut mask) in reached.into_values() {
            while mask != 0 {
                let bit_idx = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                if forward {
                    out.push(vec![seeds[bit_idx].clone(), other_val.clone()]);
                } else {
                    out.push(vec![other_val.clone(), seeds[bit_idx].clone()]);
                }
            }
        }

        Ok(out)
    }

    fn get_or_materialize_full_rule(
        &self,
        table: &CompiledRuleTable,
        ctx: &ExecCtx<'_>,
        rules: &RuleStore,
    ) -> Result<Arc<Vec<Vec<Value>>>, MesoError> {
        if let Some(existing) = table.materialized_rows() {
            return Ok(existing);
        }

        let computed = match &table.plan {
            RuleEvalPlan::Materialized(arc) => Arc::clone(arc),
            RuleEvalPlan::DemandNonRecursive { defs, .. } => {
                let mut seen: AHashSet<Vec<Value>> = AHashSet::new();
                let mut out = Vec::new();
                for def in defs {
                    check_deadline(ctx.deadline)?;
                    for tuple in self.eval_rule_def_once(def, rules, ctx)? {
                        if seen.insert(tuple.clone()) {
                            out.push(tuple);
                        }
                    }
                }
                Arc::new(out)
            }
            RuleEvalPlan::DemandLinearTransitive(plan) => {
                if ctx.use_now_indexes
                    && let Some(ref spec) = plan.tc_spec
                {
                    let db_ctx = ctx.db_env.get(spec.src.as_deref())?;
                    let csr = db_ctx.view().get_or_build_csr(spec.attr_id, spec.is_many)?;
                    let tc = TcGraphView::new(csr.rank_csr(), spec);
                    let mut rows = Vec::new();
                    tc.for_each_all_pairs(ctx.deadline, |u, v| {
                        rows.push(vec![Value::Ref(u), Value::Ref(v)]);
                        std::ops::ControlFlow::Continue(())
                    })?;
                    Arc::new(rows)
                } else {
                    let def_refs: Vec<&RuleDef> = plan.all_defs.iter().collect();
                    let mut local_map: AHashMap<String, Vec<&RuleDef>> = AHashMap::with_capacity(1);
                    local_map.insert(plan.rule_name.clone(), def_refs);
                    let mut rows_map = self.run_semi_naive_stratum(
                        std::slice::from_ref(&plan.rule_name),
                        &local_map,
                        rules,
                        ctx,
                    )?;
                    Arc::new(rows_map.remove(&plan.rule_name).unwrap_or_default())
                }
            }
        };

        let mut guard = table.cached_full.lock();
        if let Some(ref already) = *guard {
            return Ok(Arc::clone(already));
        }
        *guard = Some(Arc::clone(&computed));
        Ok(computed)
    }

    fn run_semi_naive_stratum(
        &self,
        stratum: &[String],
        rules_by_name: &AHashMap<String, Vec<&RuleDef>>,
        completed_store: &RuleStore,
        ctx: &ExecCtx<'_>,
    ) -> Result<AHashMap<String, Vec<Vec<Value>>>, MesoError> {
        let stratum_set: AHashSet<&str> = stratum.iter().map(String::as_str).collect();

        let mut total_sets: AHashMap<String, AHashSet<Vec<Value>>> = AHashMap::new();
        let mut total_rows: AHashMap<String, Vec<Vec<Value>>> = AHashMap::new();
        let mut delta_rows: AHashMap<String, Vec<Vec<Value>>> = AHashMap::new();

        for rname in stratum {
            check_deadline(ctx.deadline)?;

            total_sets.insert(rname.clone(), AHashSet::new());
            total_rows.insert(rname.clone(), Vec::new());
            delta_rows.insert(rname.clone(), Vec::new());
        }

        // 1. Evaluate base rule definitions (those that do NOT reference any rule in `stratum_set`)
        for rname in stratum {
            check_deadline(ctx.deadline)?;

            let defs = &rules_by_name[rname];
            for def in defs {
                if count_stratum_rule_calls(&def.body, &stratum_set) > 0 {
                    continue;
                }

                let derived = self.eval_rule_def_once(def, completed_store, ctx)?;

                let t_set = total_sets.get_mut(rname).unwrap();
                let t_vec = total_rows.get_mut(rname).unwrap();
                let d_vec = delta_rows.get_mut(rname).unwrap();

                for tuple in derived {
                    if t_set.insert(tuple.clone()) {
                        t_vec.push(tuple.clone());
                        d_vec.push(tuple);
                    }
                }
            }
        }

        // 2. Semi-Naive Iterative Fixed-Point Loop for recursive definitions in this stratum
        let has_recursive_defs = stratum.iter().any(|rname| {
            rules_by_name[rname]
                .iter()
                .any(|def| count_stratum_rule_calls(&def.body, &stratum_set) > 0)
        });

        if has_recursive_defs {
            let mut iter = 0usize;
            loop {
                check_deadline(ctx.deadline)?;

                if delta_rows.values().all(Vec::is_empty) {
                    break;
                }
                if iter >= MAX_RULE_ITERATIONS {
                    return Err(MesoError::PlanError(format!(
                        "Recursive rule exceeded MAX_RULE_ITERATIONS ({MAX_RULE_ITERATIONS})"
                    )));
                }
                iter += 1;

                let mut next_deltas: AHashMap<String, Vec<Vec<Value>>> =
                    stratum.iter().map(|n| (n.clone(), Vec::new())).collect();

                for rname in stratum {
                    let defs = &rules_by_name[rname];
                    for def in defs {
                        let call_positions =
                            top_level_stratum_call_indices(&def.body, &stratum_set);

                        if call_positions.is_empty() {
                            let mut env = completed_store.clone();
                            for sname in stratum {
                                env.insert(
                                    sname.clone(),
                                    CompiledRuleTable::materialized(
                                        rules_by_name[sname][0].head.args.len(),
                                        total_rows[sname].clone(),
                                    ),
                                );
                            }
                            let derived = self.eval_rule_def_once(def, &env, ctx)?;
                            let t_set = total_sets.get(rname).unwrap();
                            let nd = next_deltas.get_mut(rname).unwrap();
                            for tuple in derived {
                                if !t_set.contains(&tuple) {
                                    nd.push(tuple);
                                }
                            }
                        } else {
                            for &focus_clause_idx in &call_positions {
                                let WhereClause::RuleExpr {
                                    rule_name: ref focus_rule,
                                    ..
                                } = def.body[focus_clause_idx]
                                else {
                                    continue;
                                };
                                if delta_rows[focus_rule].is_empty() {
                                    continue;
                                }

                                let mut env = completed_store.clone();
                                for sname in stratum {
                                    env.insert(
                                        sname.clone(),
                                        CompiledRuleTable::materialized(
                                            rules_by_name[sname][0].head.args.len(),
                                            total_rows[sname].clone(),
                                        ),
                                    );
                                }

                                let delta_key = format!("__delta_{focus_rule}_{focus_clause_idx}");
                                env.insert(
                                    delta_key.clone(),
                                    CompiledRuleTable::materialized(
                                        rules_by_name[focus_rule][0].head.args.len(),
                                        delta_rows[focus_rule].clone(),
                                    ),
                                );

                                let mut rewritten_body = def.body.clone();
                                if let WhereClause::RuleExpr { rule_name, .. } =
                                    &mut rewritten_body[focus_clause_idx]
                                {
                                    *rule_name = delta_key;
                                }
                                let rewritten_def = RuleDef {
                                    head: def.head.clone(),
                                    body: rewritten_body,
                                };

                                let derived = self.eval_rule_def_once(&rewritten_def, &env, ctx)?;

                                let t_set = total_sets.get(rname).unwrap();
                                let nd = next_deltas.get_mut(rname).unwrap();
                                for tuple in derived {
                                    if !t_set.contains(&tuple) {
                                        nd.push(tuple);
                                    }
                                }
                            }
                        }
                    }
                }

                for sname in stratum {
                    let incoming = next_deltas.remove(sname).unwrap_or_default();
                    let t_set = total_sets.get_mut(sname).unwrap();
                    let t_vec = total_rows.get_mut(sname).unwrap();
                    let mut dedup_delta = Vec::new();

                    for tuple in incoming {
                        if t_set.insert(tuple.clone()) {
                            t_vec.push(tuple.clone());
                            dedup_delta.push(tuple);
                        }
                    }
                    delta_rows.insert(sname.clone(), dedup_delta);
                }
            }
        }

        Ok(total_rows)
    }

    /// Stratifies rules via Tarjan's SCC, prunes unreferenced strata, prepares demand-driven
    /// non-recursive and linear transitive plans, and evaluates remaining recursive strata via semi-naive iteration.
    fn evaluate_ruleset(
        &self,
        ruleset: &RuleSet,
        ctx: &ExecCtx<'_>,
        outer_where: Option<&[WhereClause]>,
    ) -> Result<RuleStore, MesoError> {
        let mut rules_by_name: AHashMap<String, Vec<&RuleDef>> = AHashMap::new();
        let mut rule_order: Vec<String> = Vec::new();

        for def in &ruleset.rules {
            let name = &def.head.name;
            if let Some(existing) = rules_by_name.get_mut(name) {
                if existing[0].head.args.len() != def.head.args.len() {
                    return Err(MesoError::PlanError(format!(
                        "Inconsistent arity for rule {}: expected {}, got {}",
                        name,
                        existing[0].head.args.len(),
                        def.head.args.len()
                    )));
                }
                existing.push(def);
            } else {
                rule_order.push(name.clone());
                rules_by_name.insert(name.clone(), vec![def]);
            }

            // Validate every head variable appears in the rule body
            let mut body_vars = Vec::new();
            collect_all_var_names_in_clauses(&def.body, &mut body_vars);
            let body_set: AHashSet<&str> = body_vars.iter().map(String::as_str).collect();
            for head_arg in &def.head.args {
                if !body_set.contains(head_arg.as_str()) {
                    return Err(MesoError::PlanError(format!(
                        "Unbound variable {head_arg} in rule {name}"
                    )));
                }
            }
        }

        let needed_rules: Option<AHashSet<String>> = outer_where.map(|clauses| {
            let mut needed = AHashSet::new();
            let mut stack = Vec::new();
            for rname in &rule_order {
                let mut sites = Vec::new();
                if !collect_rule_call_sites(clauses, rname, &mut sites) || !sites.is_empty() {
                    needed.insert(rname.clone());
                    stack.push(rname.clone());
                }
            }

            let mut mark_all = false;
            while let Some(cur) = stack.pop() {
                if let Some(defs) = rules_by_name.get(&cur) {
                    for def in defs {
                        if clauses_contain_subquery(&def.body) {
                            mark_all = true;
                            break;
                        }
                        let mut refs = Vec::new();
                        collect_referenced_rules(&def.body, &mut refs);
                        for dep in refs {
                            if rules_by_name.contains_key(&dep) && needed.insert(dep.clone()) {
                                stack.push(dep);
                            }
                        }
                    }
                }
                if mark_all {
                    break;
                }
            }

            if mark_all {
                rule_order.iter().cloned().collect()
            } else {
                needed
            }
        });

        // Compute topological SCC strata so non-recursive / lower-stratum rules complete
        // before higher strata (including stratified `not` over rules).
        let strata = compute_rule_strata(&rule_order, &rules_by_name);
        let mut completed_store: RuleStore = AHashMap::with_capacity(rules_by_name.len());

        for stratum in strata {
            if let Some(ref needed) = needed_rules
                && !stratum.iter().any(|r| needed.contains(r))
            {
                for sname in stratum {
                    let arity = rules_by_name[&sname][0].head.args.len();
                    completed_store
                        .insert(sname, CompiledRuleTable::materialized(arity, Vec::new()));
                }
                continue;
            }

            if stratum.len() == 1
                && let Some(rname) = stratum.first()
                && let Some(defs) = rules_by_name.get(rname)
            {
                let arity = defs[0].head.args.len();
                let single_set: AHashSet<&str> = AHashSet::from([rname.as_str()]);
                let is_non_recursive = defs
                    .iter()
                    .all(|d| count_stratum_rule_calls(&d.body, &single_set) == 0);

                if is_non_recursive
                    && arity > 0
                    && defs.iter().all(|d| rule_def_eligible_for_demand(d))
                {
                    let ref_args = infer_rule_ref_args(defs, &completed_store, ctx);
                    let owned_defs = defs.iter().map(|d| (*d).clone()).collect();
                    completed_store.insert(
                        rname.clone(),
                        CompiledRuleTable::demand(
                            arity,
                            RuleEvalPlan::DemandNonRecursive {
                                defs: owned_defs,
                                ref_args,
                            },
                        ),
                    );
                    continue;
                }

                if let Some(plan) =
                    detect_linear_transitive_rule(rname, defs, &completed_store, ctx)
                {
                    completed_store.insert(
                        rname.clone(),
                        CompiledRuleTable::demand(
                            2,
                            RuleEvalPlan::DemandLinearTransitive(Box::new(plan)),
                        ),
                    );
                    continue;
                }

                if ctx.use_now_indexes
                    && let Some(spec) = detect_transitive_closure_rule(rname, defs, |src_opt| {
                        ctx.db_env
                            .get(src_opt)
                            .ok()
                            .map(|db| db.active_schema.as_ref())
                    })
                {
                    let rows =
                        Self::eval_tc_stratum(rname, &spec, &rules_by_name, outer_where, ctx)?;
                    completed_store.insert(rname.clone(), CompiledRuleTable::materialized(2, rows));
                    continue;
                }
            }

            let mut total_rows =
                self.run_semi_naive_stratum(&stratum, &rules_by_name, &completed_store, ctx)?;
            for sname in stratum {
                let arity = rules_by_name[&sname][0].head.args.len();
                let rows = total_rows.remove(&sname).unwrap_or_default();
                completed_store.insert(sname, CompiledRuleTable::materialized(arity, rows));
            }
        }

        Ok(completed_store)
    }

    fn eval_rule_def_once(
        &self,
        def: &RuleDef,
        env: &RuleStore,
        ctx: &ExecCtx<'_>,
    ) -> Result<Vec<Vec<Value>>, MesoError> {
        let mut interner = VarInterner::new();
        let body_rel =
            self.eval_clauses(&def.body, Relation::unit(), &mut interner, ctx, env, &[])?;

        let mut head_col_indices = Vec::with_capacity(def.head.args.len());
        for arg in &def.head.args {
            let vid = interner.lookup(arg).ok_or_else(|| {
                MesoError::PlanError(format!(
                    "Unbound variable {} in rule {}",
                    arg, def.head.name
                ))
            })?;
            let ci = body_rel.col_index(vid).ok_or_else(|| {
                MesoError::PlanError(format!(
                    "Unbound variable {} in rule {}",
                    arg, def.head.name
                ))
            })?;
            head_col_indices.push(ci);
        }

        if body_rel.is_empty() {
            return Ok(Vec::new());
        }

        let mut seen: AHashSet<Vec<Value>> = AHashSet::with_capacity(body_rel.rows);
        let mut out = Vec::with_capacity(body_rel.rows);

        for r in 0..body_rel.rows {
            let row = body_rel.row(r);
            let mut tuple = Vec::with_capacity(head_col_indices.len());
            for &ci in &head_col_indices {
                tuple.push(row[ci].clone());
            }
            if seen.insert(tuple.clone()) {
                out.push(tuple);
            }
        }

        Ok(out)
    }
}

// =============================================================================
// Direct Now-Mode Index Helpers (`AEVT`, `VAET`, `EAVT` + `RamOverlay` Merge)
// =============================================================================

fn now_scan_aevt_range(
    view: &WorldView,
    schema: &SchemaMap,
    a: AttributeId,
    start_e: EntityId,
    end_e: EntityId,
) -> Result<Vec<(EntityId, Value)>, MesoError> {
    if start_e > end_e {
        return Ok(Vec::new());
    }

    let has_ram = view
        .ram_overlay
        .aevt
        .range((a, start_e, 0)..=(a, end_e, u128::MAX))
        .next()
        .is_some();

    if !has_ram {
        return view.aevt_index.range_scan(a, start_e, end_e);
    }

    let is_many = schema
        .get_by_id(a)
        .is_some_and(|attr| attr.cardinality == Cardinality::Many);
    let mut merged: BTreeMap<(EntityId, u128), Value> = BTreeMap::new();

    for (e, v) in view.aevt_index.range_scan(a, start_e, end_e)? {
        let h = if is_many { hash_value(&v) } else { 0 };
        merged.insert((e, h), v);
    }

    for (&(_, e, h), opt_v) in view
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

fn now_reverse_refs(
    view: &WorldView,
    target_e: EntityId,
    a: AttributeId,
) -> Result<Vec<EntityId>, MesoError> {
    view.now_get_reverse_refs(target_e, a)
}

fn now_scan_all_datoms(
    view: &WorldView,
    active_schema: &SchemaMap,
    start_e: EntityId,
    end_e: EntityId,
) -> Result<Vec<(EntityId, AttributeId, Value)>, MesoError> {
    if start_e > end_e {
        return Ok(Vec::new());
    }

    let start_key = EavtKey {
        e: start_e,
        a: 0,
        _pad: 0,
        v_hi: 0,
        v_lo: 0,
    };
    let end_key = EavtKey {
        e: end_e,
        a: u32::MAX,
        _pad: 0,
        v_hi: u64::MAX,
        v_lo: u64::MAX,
    };

    let kvs = view.eavt_index.core.range_scan(start_key, end_key)?;
    let has_ram = view
        .ram_overlay
        .eavt
        .range((start_e, 0, 0)..=(end_e, u32::MAX, u128::MAX))
        .next()
        .is_some();

    if !has_ram {
        let mut out = Vec::with_capacity(kvs.len());
        for (k, cell) in kvs {
            if active_schema.get_by_id(k.a).is_some() {
                out.push((k.e, k.a, view.eavt_index.core.decode_value(&cell)?));
            }
        }
        return Ok(out);
    }

    let mut merged: BTreeMap<(EntityId, AttributeId, u128), Value> = BTreeMap::new();
    for (k, cell) in kvs {
        if let Some(attr) = active_schema.get_by_id(k.a) {
            let val = view.eavt_index.core.decode_value(&cell)?;
            let h = if attr.cardinality == Cardinality::Many {
                hash_value(&val)
            } else {
                0
            };
            merged.insert((k.e, k.a, h), val);
        }
    }

    for (&(e, a, h), opt_v) in view
        .ram_overlay
        .eavt
        .range((start_e, 0, 0)..=(end_e, u32::MAX, u128::MAX))
    {
        if active_schema.get_by_id(a).is_none() {
            continue;
        }
        match opt_v {
            Some(v) => {
                merged.insert((e, a, h), v.clone());
            }
            None => {
                merged.remove(&(e, a, h));
            }
        }
    }

    Ok(merged.into_iter().map(|((e, a, _), v)| (e, a, v)).collect())
}

// =============================================================================
// AST Analysis, Type Coercion, Range Bounds & SCC Stratification Helpers
// =============================================================================

fn query_uses_tx_or_op(query: &Query, ruleset: Option<&RuleSet>) -> bool {
    if clauses_use_tx_or_op(&query.where_clauses) {
        return true;
    }
    if let Some(rs) = ruleset {
        for rule in &rs.rules {
            if clauses_use_tx_or_op(&rule.body) {
                return true;
            }
        }
    }
    false
}

fn clauses_use_tx_or_op(clauses: &[WhereClause]) -> bool {
    for clause in clauses {
        match clause {
            WhereClause::DataPattern { tx, op, .. } => {
                if tx.is_some() || op.is_some() {
                    return true;
                }
            }
            WhereClause::Or { clauses: sub, .. }
            | WhereClause::Not { clauses: sub, .. }
            | WhereClause::And(sub) => {
                if clauses_use_tx_or_op(sub) {
                    return true;
                }
            }
            WhereClause::RuleExpr { .. }
            | WhereClause::Function { .. }
            | WhereClause::Subquery { .. } => {}
        }
    }
    false
}

#[inline]
fn is_db_builtin_function(fn_name: &str) -> bool {
    matches!(fn_name, "get-else" | "get-some" | "missing?")
}

fn validate_term_vars_bound(
    term: &Term,
    fn_name: &str,
    rel: &Relation,
    interner: &VarInterner,
) -> Result<(), MesoError> {
    match term {
        Term::Variable(v) => {
            let bound = interner
                .lookup(v)
                .is_some_and(|vid| rel.col_index(vid).is_some());
            if !bound {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable {v} in function {fn_name}"
                )));
            }
            Ok(())
        }
        Term::Vector(elems) => {
            for e in elems {
                validate_term_vars_bound(e, fn_name, rel, interner)?;
            }
            Ok(())
        }
        Term::LookupRef(_, inner) => validate_term_vars_bound(inner, fn_name, rel, interner),
        _ => Ok(()),
    }
}

fn eval_term_for_row(
    term: &Term,
    row: &[Value],
    rel: &Relation,
    interner: &VarInterner,
) -> Result<Option<Value>, MesoError> {
    match term {
        Term::Variable(v) => {
            let vid = interner.lookup(v).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable {v} in expression"))
            })?;
            let ci = rel.col_index(vid).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable {v} in expression"))
            })?;
            Ok(Some(row[ci].clone()))
        }
        Term::Vector(elems) => {
            let mut items = Vec::with_capacity(elems.len());
            for e in elems {
                let Some(v) = eval_term_for_row(e, row, rel, interner)? else {
                    return Ok(None);
                };
                items.push(v);
            }
            Ok(Some(Value::List(items)))
        }
        other => Ok(literal_term_to_value(other)),
    }
}

fn resolve_attr_term_for_row(
    a_term: &Term,
    row: &[Value],
    rel: &Relation,
    interner: &VarInterner,
    active_schema: &SchemaMap,
) -> Result<(Value, Option<AttributeId>), MesoError> {
    match a_term {
        Term::Keyword(kw) => Ok((Value::Keyword(kw.clone()), active_schema.get_id(kw))),
        Term::Integer(id) => {
            let aid = if *id >= 0 {
                AttributeId::try_from((*id).cast_unsigned()).ok()
            } else {
                None
            };
            Ok((Value::Int64(*id), aid))
        }
        Term::Variable(v) => {
            let vid = interner.lookup(v).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable {v} in attribute position"))
            })?;
            let ci = rel.col_index(vid).ok_or_else(|| {
                MesoError::PlanError(format!("Unbound variable {v} in attribute position"))
            })?;
            let val = row[ci].clone();
            let aid = match &val {
                Value::Keyword(kw) => active_schema.get_id(kw),
                other => value_as_entity_id(other).and_then(|u| AttributeId::try_from(u).ok()),
            };
            Ok((val, aid))
        }
        other => Err(MesoError::InvalidQuery(format!(
            "Invalid attribute argument in DB function: {other:?}"
        ))),
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog Int64-to-Float64 numeric coercion"
)]
fn coerce_value_for_attr(val: &Value, vt: &ValueType) -> Option<Value> {
    match (vt, val) {
        (ValueType::Boolean, Value::Boolean(b)) => Some(Value::Boolean(*b)),
        (ValueType::Int64, Value::Int64(i)) => Some(Value::Int64(*i)),
        (ValueType::Int64, Value::Ref(u)) => i64::try_from(*u).ok().map(Value::Int64),
        (ValueType::Float64, Value::Float64(f)) => Some(Value::Float64(canonicalize_f64(*f))),
        (ValueType::Float64, Value::Int64(i)) => Some(Value::Float64(canonicalize_f64(*i as f64))),
        (ValueType::String, Value::String(s)) => Some(Value::String(s.clone())),
        (ValueType::Ref, Value::Ref(u)) => Some(Value::Ref(*u)),
        (ValueType::Ref, Value::Int64(i)) if *i >= 0 => Some(Value::Ref((*i).cast_unsigned())),
        (ValueType::Timestamp, Value::Timestamp(t)) => Some(Value::Timestamp(*t)),
        (ValueType::Timestamp, Value::Int64(i)) => Some(Value::Timestamp(*i)),
        (ValueType::Uuid, Value::Uuid(u)) => Some(Value::Uuid(*u)),
        (ValueType::Keyword, Value::Keyword(k)) => Some(Value::Keyword(k.clone())),
        (ValueType::Decimal, Value::Decimal { mantissa, scale }) => {
            Some(Value::decimal(*mantissa, *scale))
        }
        (ValueType::Decimal, Value::Int64(i)) => Some(Value::decimal(i128::from(*i), 0)),
        (ValueType::Bytes, Value::Bytes(b)) => Some(Value::Bytes(b.clone())),
        _ => None,
    }
}

#[inline]
fn is_literal_term(term: &Term) -> bool {
    matches!(
        term,
        Term::String(_)
            | Term::Integer(_)
            | Term::Float(_)
            | Term::Boolean(_)
            | Term::Keyword(_)
            | Term::Timestamp(_)
            | Term::Uuid(_)
    )
}

#[inline]
fn literal_term_to_value(term: &Term) -> Option<Value> {
    match term {
        Term::String(s) => Some(Value::String(s.clone())),
        Term::Integer(i) => Some(Value::Int64(*i)),
        Term::Float(f) => Some(Value::Float64(canonicalize_f64(*f))),
        Term::Boolean(b) => Some(Value::Boolean(*b)),
        Term::Keyword(k) => Some(Value::Keyword(k.clone())),
        Term::Timestamp(t) => Some(Value::Timestamp(*t)),
        Term::Uuid(u) => Some(Value::Uuid(*u)),
        _ => None,
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog Int64-to-Float64 numeric coercion"
)]
fn coerce_literal_for_attr(term: &Term, vt: &ValueType) -> Option<Value> {
    match (vt, term) {
        (ValueType::Boolean, Term::Boolean(b)) => Some(Value::Boolean(*b)),
        (ValueType::Int64, Term::Integer(i)) => Some(Value::Int64(*i)),
        (ValueType::Float64, Term::Float(f)) => Some(Value::Float64(canonicalize_f64(*f))),
        (ValueType::Float64, Term::Integer(i)) => Some(Value::Float64(canonicalize_f64(*i as f64))),
        (ValueType::String, Term::String(s)) => Some(Value::String(s.clone())),
        (ValueType::Ref, Term::Integer(i)) if *i >= 0 => Some(Value::Ref((*i).cast_unsigned())),
        (ValueType::Timestamp, Term::Timestamp(t)) => Some(Value::Timestamp(*t)),
        (ValueType::Timestamp, Term::Integer(i)) => Some(Value::Timestamp(*i)),
        (ValueType::Uuid, Term::Uuid(u)) => Some(Value::Uuid(*u)),
        (ValueType::Keyword, Term::Keyword(k)) => Some(Value::Keyword(k.clone())),
        _ => None,
    }
}

fn untyped_literal_matches(term: &Term, val: &Value) -> bool {
    match term {
        Term::String(s) => matches!(val, Value::String(vs) if vs == s),
        Term::Keyword(k) => matches!(val, Value::Keyword(vk) if vk == k),
        Term::Boolean(b) => matches!(val, Value::Boolean(vb) if vb == b),
        Term::Timestamp(t) => matches!(val, Value::Timestamp(vt) if vt == t),
        Term::Uuid(u) => matches!(val, Value::Uuid(vu) if vu == u),
        Term::Float(f) => match val {
            Value::Float64(vf) => canonicalize_f64(*vf).to_bits() == canonicalize_f64(*f).to_bits(),
            _ => false,
        },
        Term::Integer(i) => match val {
            Value::Int64(vi) => vi == i,
            Value::Ref(vr) => *i >= 0 && *vr == (*i).cast_unsigned(),
            Value::Timestamp(vt) => vt == i,
            _ => false,
        },
        _ => false,
    }
}

fn value_matches_schema_type(val: &Value, vt: &ValueType) -> bool {
    matches!(
        (vt, val),
        (ValueType::Boolean, Value::Boolean(_))
            | (ValueType::Int64, Value::Int64(_))
            | (ValueType::Float64, Value::Float64(_))
            | (ValueType::String, Value::String(_))
            | (ValueType::Ref, Value::Ref(_))
            | (ValueType::Timestamp, Value::Timestamp(_))
            | (ValueType::Uuid, Value::Uuid(_))
            | (ValueType::Keyword, Value::Keyword(_))
            | (ValueType::Decimal, Value::Decimal { .. })
            | (ValueType::Bytes, Value::Bytes(_))
    )
}

fn validate_homogeneous_column(vals: &[Value]) -> Result<(), MesoError> {
    if vals.len() <= 1 {
        return Ok(());
    }
    let first_disc = std::mem::discriminant(&vals[0]);
    for v in &vals[1..] {
        if std::mem::discriminant(v) != first_disc {
            return Err(MesoError::InvalidQuery(
                "Mixed types in :in collection/relation column".into(),
            ));
        }
    }
    Ok(())
}

fn build_dedup_var_relation(
    var_names: &[String],
    rows: &[Vec<Value>],
    interner: &mut VarInterner,
) -> Result<Relation, MesoError> {
    let mut unique_vars = Vec::with_capacity(var_names.len());
    let mut col_map = Vec::with_capacity(var_names.len());
    let mut dup_checks = Vec::new();

    for (i, vname) in var_names.iter().enumerate() {
        let vid = interner.get_or_intern(vname)?;
        if let Some(pos) = unique_vars.iter().position(|&v| v == vid) {
            dup_checks.push((col_map[pos], i));
        } else {
            unique_vars.push(vid);
            col_map.push(i);
        }
    }

    let mut out = Relation::with_capacity(unique_vars.clone(), rows.len());
    let mut buf = Vec::with_capacity(unique_vars.len());
    'row_loop: for row in rows {
        for &(c1, c2) in &dup_checks {
            if !values_join_equal(&row[c1], &row[c2]) {
                continue 'row_loop;
            }
        }
        buf.clear();
        for &ci in &col_map {
            buf.push(row[ci].clone());
        }
        out.push_row_slice(&buf);
    }
    Ok(out)
}

#[inline]
fn append_new_var(out_vars: &mut Vec<VarId>, var_opt: Option<VarId>) -> Option<usize> {
    if let Some(vid) = var_opt
        && !out_vars.contains(&vid)
    {
        let pos = out_vars.len();
        out_vars.push(vid);
        return Some(pos);
    }
    None
}

fn extend_empty_relation(
    current_rel: &Relation,
    terms: &[&Term],
    tx_term: Option<&Term>,
    op_term: Option<&Term>,
    interner: &mut VarInterner,
) -> Result<Relation, MesoError> {
    let mut out_vars = current_rel.vars.clone();
    for term in terms {
        if let Term::Variable(v) = term {
            let vid = interner.get_or_intern(v)?;
            if !out_vars.contains(&vid) {
                out_vars.push(vid);
            }
        }
    }
    if let Some(Term::Variable(v)) = tx_term {
        let vid = interner.get_or_intern(v)?;
        if !out_vars.contains(&vid) {
            out_vars.push(vid);
        }
    }
    if let Some(Term::Variable(v)) = op_term {
        let vid = interner.get_or_intern(v)?;
        if !out_vars.contains(&vid) {
            out_vars.push(vid);
        }
    }
    Ok(Relation::empty(out_vars))
}

fn collect_positive_vars_in_clause(
    clause: &WhereClause,
    interner: &mut VarInterner,
    out: &mut AHashSet<VarId>,
) -> Result<(), MesoError> {
    match clause {
        WhereClause::DataPattern {
            e, a, v, tx, op, ..
        } => {
            if let Term::LookupRef(_, inner) = e
                && let Term::Variable(name) = inner.as_ref()
            {
                let _ = interner.get_or_intern(name)?;
            }
            for t in [Some(e), Some(a), Some(v), tx.as_ref(), op.as_ref()]
                .into_iter()
                .flatten()
            {
                if let Term::Variable(name) = t {
                    out.insert(interner.get_or_intern(name)?);
                }
            }
        }
        WhereClause::RuleExpr { args, .. } => {
            for arg in args {
                if let Term::Variable(name) = arg {
                    out.insert(interner.get_or_intern(name)?);
                }
            }
        }
        WhereClause::Function { binding, args, .. } => {
            fn intern_term_vars(term: &Term, interner: &mut VarInterner) -> Result<(), MesoError> {
                match term {
                    Term::Variable(name) => {
                        let _ = interner.get_or_intern(name)?;
                    }
                    Term::Vector(elems) => {
                        for e in elems {
                            intern_term_vars(e, interner)?;
                        }
                    }
                    Term::LookupRef(_, inner) => intern_term_vars(inner, interner)?,
                    _ => {}
                }
                Ok(())
            }
            for arg in args {
                intern_term_vars(arg, interner)?;
            }
            if let Some(b) = binding {
                match b {
                    crate::ast::Binding::Scalar(v) | crate::ast::Binding::Collection(v) => {
                        out.insert(interner.get_or_intern(v)?);
                    }
                    crate::ast::Binding::Tuple(vs) | crate::ast::Binding::Relation(vs) => {
                        for v in vs {
                            out.insert(interner.get_or_intern(v)?);
                        }
                    }
                }
            }
        }
        WhereClause::Or {
            join_vars,
            clauses: sub,
        } => {
            if let Some(jvars) = join_vars {
                for v in jvars {
                    out.insert(interner.get_or_intern(v)?);
                }
            } else if let Some(first) = sub.first() {
                collect_positive_vars_in_clause(first, interner, out)?;
            }
            for c in sub {
                let mut dummy = AHashSet::new();
                collect_positive_vars_in_clause(c, interner, &mut dummy)?;
            }
        }
        WhereClause::Not {
            join_vars,
            clauses: sub,
        } => {
            if let Some(jvars) = join_vars {
                for v in jvars {
                    let _ = interner.get_or_intern(v)?;
                }
            }
            for c in sub {
                let mut dummy = AHashSet::new();
                collect_positive_vars_in_clause(c, interner, &mut dummy)?;
            }
        }
        WhereClause::And(sub) => {
            for c in sub {
                collect_positive_vars_in_clause(c, interner, out)?;
            }
        }
        WhereClause::Subquery {
            inputs, binding, ..
        } => {
            for arg in inputs {
                if let Term::Variable(name) = arg {
                    let _ = interner.get_or_intern(name)?;
                }
            }
            match binding {
                crate::ast::Binding::Scalar(v) | crate::ast::Binding::Collection(v) => {
                    out.insert(interner.get_or_intern(v)?);
                }
                crate::ast::Binding::Tuple(vs) | crate::ast::Binding::Relation(vs) => {
                    for v in vs {
                        out.insert(interner.get_or_intern(v)?);
                    }
                }
            }
        }
    }
    Ok(())
}

fn collect_all_var_names_in_clauses(clauses: &[WhereClause], out: &mut Vec<String>) {
    #[inline]
    fn push_unique(out: &mut Vec<String>, s: &str) {
        if !out.iter().any(|existing| existing == s) {
            out.push(s.to_string());
        }
    }

    for clause in clauses {
        match clause {
            WhereClause::DataPattern {
                e, a, v, tx, op, ..
            } => {
                if let Term::LookupRef(_, inner) = e
                    && let Term::Variable(s) = inner.as_ref()
                {
                    push_unique(out, s);
                }
                for t in [Some(e), Some(a), Some(v), tx.as_ref(), op.as_ref()]
                    .into_iter()
                    .flatten()
                {
                    if let Term::Variable(s) = t {
                        push_unique(out, s);
                    }
                }
            }
            WhereClause::RuleExpr { args, .. } => {
                for arg in args {
                    if let Term::Variable(s) = arg {
                        push_unique(out, s);
                    }
                }
            }
            WhereClause::Function { args, binding, .. } => {
                fn collect_term_vars(term: &Term, out: &mut Vec<String>) {
                    match term {
                        Term::Variable(s) => {
                            if !out.iter().any(|existing| existing == s) {
                                out.push(s.clone());
                            }
                        }
                        Term::Vector(elems) => {
                            for e in elems {
                                collect_term_vars(e, out);
                            }
                        }
                        Term::LookupRef(_, inner) => collect_term_vars(inner, out),
                        _ => {}
                    }
                }
                for arg in args {
                    collect_term_vars(arg, out);
                }
                if let Some(b) = binding {
                    match b {
                        crate::ast::Binding::Scalar(s) | crate::ast::Binding::Collection(s) => {
                            push_unique(out, s);
                        }
                        crate::ast::Binding::Tuple(vs) | crate::ast::Binding::Relation(vs) => {
                            for s in vs {
                                push_unique(out, s);
                            }
                        }
                    }
                }
            }
            WhereClause::Or {
                join_vars,
                clauses: sub,
            }
            | WhereClause::Not {
                join_vars,
                clauses: sub,
            } => {
                if let Some(jvars) = join_vars {
                    for s in jvars {
                        push_unique(out, s);
                    }
                }
                collect_all_var_names_in_clauses(sub, out);
            }
            WhereClause::And(sub) => {
                collect_all_var_names_in_clauses(sub, out);
            }
            WhereClause::Subquery {
                inputs, binding, ..
            } => {
                for arg in inputs {
                    if let Term::Variable(s) = arg {
                        push_unique(out, s);
                    }
                }
                match binding {
                    crate::ast::Binding::Scalar(s) | crate::ast::Binding::Collection(s) => {
                        push_unique(out, s);
                    }
                    crate::ast::Binding::Tuple(vs) | crate::ast::Binding::Relation(vs) => {
                        for s in vs {
                            push_unique(out, s);
                        }
                    }
                }
            }
        }
    }
}

fn compute_deadline(
    outer_deadline: Option<Instant>,
    timeout_ms: Option<u64>,
) -> Result<Option<Instant>, MesoError> {
    let local = match timeout_ms {
        Some(0) => return Err(MesoError::InvalidQuery("Query timed out".into())),
        Some(ms) => Some(Instant::now() + Duration::from_millis(ms)),
        None => None,
    };
    let merged = match (outer_deadline, local) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    check_deadline(merged)?;
    Ok(merged)
}

fn collect_positive_var_names_in_clauses(clauses: &[WhereClause], out: &mut Vec<String>) {
    #[inline]
    fn push_unique(out: &mut Vec<String>, s: &str) {
        if !out.iter().any(|existing| existing == s) {
            out.push(s.to_string());
        }
    }

    for clause in clauses {
        match clause {
            WhereClause::DataPattern {
                e, a, v, tx, op, ..
            } => {
                for t in [Some(e), Some(a), Some(v), tx.as_ref(), op.as_ref()]
                    .into_iter()
                    .flatten()
                {
                    if let Term::Variable(s) = t {
                        push_unique(out, s);
                    }
                }
            }
            WhereClause::RuleExpr { args, .. } => {
                for arg in args {
                    if let Term::Variable(s) = arg {
                        push_unique(out, s);
                    }
                }
            }
            WhereClause::Function { binding, .. } => {
                if let Some(b) = binding {
                    match b {
                        Binding::Scalar(s) | Binding::Collection(s) => push_unique(out, s),
                        Binding::Tuple(vs) | Binding::Relation(vs) => {
                            for s in vs {
                                push_unique(out, s);
                            }
                        }
                    }
                }
            }
            WhereClause::Subquery { binding, .. } => match binding {
                Binding::Scalar(s) | Binding::Collection(s) => push_unique(out, s),
                Binding::Tuple(vs) | Binding::Relation(vs) => {
                    for s in vs {
                        push_unique(out, s);
                    }
                }
            },
            WhereClause::And(sub) => collect_positive_var_names_in_clauses(sub, out),
            WhereClause::Or {
                join_vars,
                clauses: sub,
            } => {
                if let Some(jvars) = join_vars {
                    for s in jvars {
                        push_unique(out, s);
                    }
                } else if let Some(first) = sub.first() {
                    collect_positive_var_names_in_clauses(std::slice::from_ref(first), out);
                }
            }
            WhereClause::Not { .. } => {}
        }
    }
}

fn branch_requires_outer_seed(
    branch_clause: &WhereClause,
    current_rel: &Relation,
    interner: &VarInterner,
) -> bool {
    fn term_uses_outer(term: &Term, current_rel: &Relation, interner: &VarInterner) -> bool {
        match term {
            Term::Variable(v) => interner
                .lookup(v)
                .is_some_and(|vid| current_rel.col_index(vid).is_some()),
            Term::Vector(elems) => elems
                .iter()
                .any(|e| term_uses_outer(e, current_rel, interner)),
            Term::LookupRef(_, inner) => term_uses_outer(inner, current_rel, interner),
            _ => false,
        }
    }

    match branch_clause {
        WhereClause::Function { args, .. } => args
            .iter()
            .any(|a| term_uses_outer(a, current_rel, interner)),
        WhereClause::Subquery { inputs, .. } => inputs
            .iter()
            .any(|a| term_uses_outer(a, current_rel, interner)),
        WhereClause::DataPattern {
            e: Term::LookupRef(_, inner),
            ..
        } => term_uses_outer(inner, current_rel, interner),
        WhereClause::Not { .. } => true,
        WhereClause::And(sub) => {
            let mut local_pos = Vec::new();
            collect_positive_var_names_in_clauses(sub, &mut local_pos);
            let local_pos_set: AHashSet<&str> = local_pos.iter().map(String::as_str).collect();
            sub.iter().any(|c| match c {
                WhereClause::Function { args, .. } => {
                    let mut used = Vec::new();
                    collect_all_var_names_in_clauses(
                        &[WhereClause::Function {
                            fn_name: String::new(),
                            args: args.clone(),
                            binding: None,
                        }],
                        &mut used,
                    );
                    used.iter().any(|v| {
                        !local_pos_set.contains(v.as_str())
                            && interner
                                .lookup(v)
                                .is_some_and(|vid| current_rel.col_index(vid).is_some())
                    })
                }
                WhereClause::Subquery { inputs, .. } => inputs.iter().any(|t| {
                    let mut used = Vec::new();
                    if let Term::Variable(v) = t {
                        used.push(v.clone());
                    } else if let Term::Vector(elems) = t {
                        for e in elems {
                            if let Term::Variable(v) = e {
                                used.push(v.clone());
                            }
                        }
                    }
                    used.iter().any(|v| {
                        !local_pos_set.contains(v.as_str())
                            && interner
                                .lookup(v)
                                .is_some_and(|vid| current_rel.col_index(vid).is_some())
                    })
                }),
                other => branch_requires_outer_seed(other, current_rel, interner),
            })
        }
        WhereClause::Or { clauses, .. } => clauses
            .iter()
            .any(|c| branch_requires_outer_seed(c, current_rel, interner)),
        _ => false,
    }
}

fn branch_shares_vars_with(
    branch_clause: &WhereClause,
    current_rel: &Relation,
    interner: &VarInterner,
) -> bool {
    let mut names = Vec::new();
    collect_all_var_names_in_clauses(std::slice::from_ref(branch_clause), &mut names);
    names.iter().any(|n| {
        interner
            .lookup(n)
            .is_some_and(|vid| current_rel.col_index(vid).is_some())
    })
}

fn extract_static_range_bounds(
    clauses: &[WhereClause],
    interner: &VarInterner,
) -> AHashMap<VarId, Vec<RangeBound>> {
    let mut map: AHashMap<VarId, Vec<RangeBound>> = AHashMap::new();
    for clause in clauses {
        let WhereClause::Function {
            fn_name,
            args,
            binding: None,
        } = clause
        else {
            continue;
        };
        if args.len() != 2 {
            continue;
        }

        let canonical_op: Option<(&str, &'static str, Value)> = match (&args[0], &args[1]) {
            (Term::Variable(v), lit) if is_literal_term(lit) => {
                let op = match fn_name.as_str() {
                    ">" => Some(">"),
                    ">=" => Some(">="),
                    "<" => Some("<"),
                    "<=" => Some("<="),
                    _ => None,
                };
                op.and_then(|o| literal_term_to_value(lit).map(|val| (v.as_str(), o, val)))
            }
            (lit, Term::Variable(v)) if is_literal_term(lit) => {
                let flipped = match fn_name.as_str() {
                    ">" => Some("<"),
                    ">=" => Some("<="),
                    "<" => Some(">"),
                    "<=" => Some(">="),
                    _ => None,
                };
                flipped.and_then(|o| literal_term_to_value(lit).map(|val| (v.as_str(), o, val)))
            }
            _ => None,
        };

        if let Some((vname, op, val)) = canonical_op
            && let Some(vid) = interner.lookup(vname)
        {
            map.entry(vid).or_default().push(RangeBound { op, val });
        }
    }
    map
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "lim_i128 is range-checked within 0..=u64::MAX before casting to u64"
)]
fn compute_entity_id_bounds(bounds: &[RangeBound]) -> Option<(EntityId, EntityId)> {
    let mut lo = 0u64;
    let mut hi = u64::MAX;
    let mut applied = false;

    for b in bounds {
        let lim_i128 = match b.val {
            Value::Int64(i) => i128::from(i),
            Value::Ref(u) => i128::from(u),
            _ => continue,
        };
        applied = true;
        match b.op {
            ">" => {
                if lim_i128 >= i128::from(u64::MAX) {
                    return Some((1, 0)); // Empty range
                }
                if lim_i128 >= 0 {
                    lo = lo.max((lim_i128 as u64) + 1);
                }
            }
            ">=" => {
                if lim_i128 > i128::from(u64::MAX) {
                    return Some((1, 0));
                }
                if lim_i128 > 0 {
                    lo = lo.max(lim_i128 as u64);
                }
            }
            "<" => {
                if lim_i128 <= 0 {
                    return Some((1, 0));
                }
                if lim_i128 <= i128::from(u64::MAX) {
                    hi = hi.min((lim_i128 as u64) - 1);
                }
            }
            "<=" => {
                if lim_i128 < 0 {
                    return Some((1, 0));
                }
                if lim_i128 <= i128::from(u64::MAX) {
                    hi = hi.min(lim_i128 as u64);
                }
            }
            _ => {}
        }
    }

    if applied { Some((lo, hi)) } else { None }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Datalog Int64-to-Float64 numeric coercion"
)]
fn compute_avet_sort_bounds(bounds: &[RangeBound], vt: &ValueType) -> Option<(u64, u64)> {
    let mut v_min = 0u64;
    let mut v_max = u64::MAX;
    let mut applied = false;

    for b in bounds {
        let coerced = match (vt, &b.val) {
            (ValueType::Int64, Value::Int64(i)) => Some(Value::Int64(*i)),
            (ValueType::Float64, Value::Float64(f)) => Some(Value::Float64(*f)),
            (ValueType::Float64, Value::Int64(i)) => Some(Value::Float64(*i as f64)),
            (ValueType::String, Value::String(s)) => Some(Value::String(s.clone())),
            (ValueType::Keyword, Value::Keyword(k)) => Some(Value::Keyword(k.clone())),
            (ValueType::Timestamp, Value::Int64(i)) => Some(Value::Timestamp(*i)),
            (ValueType::Timestamp, Value::Timestamp(t)) => Some(Value::Timestamp(*t)),
            (ValueType::Uuid, Value::Uuid(u)) => Some(Value::Uuid(*u)),
            (ValueType::Ref, Value::Int64(i)) if *i >= 0 => Some(Value::Ref((*i).cast_unsigned())),
            (ValueType::Ref, Value::Ref(u)) => Some(Value::Ref(*u)),
            (ValueType::Decimal, Value::Int64(i)) => Some(Value::decimal(i128::from(*i), 0)),
            (ValueType::Decimal, Value::Decimal { mantissa, scale }) => {
                Some(Value::decimal(*mantissa, *scale))
            }
            _ => None,
        };

        let Some(cval) = coerced else {
            continue;
        };
        if let Value::Float64(f) = cval
            && f.is_nan()
        {
            return Some((1, 0));
        }

        let sort_key = encode_value_sort_key(&cval);
        // Use inclusive sort-key bounds so prefix ties (`String`, `Keyword`, `Decimal`) are never
        // skipped; exact comparison filtering runs immediately via `value_satisfies_bounds`.
        match b.op {
            ">" | ">=" => {
                v_min = v_min.max(sort_key);
                applied = true;
            }
            "<" | "<=" => {
                v_max = v_max.min(sort_key);
                applied = true;
            }
            _ => {}
        }
    }

    if applied { Some((v_min, v_max)) } else { None }
}

fn value_satisfies_bounds(val: &Value, bounds: &[RangeBound]) -> bool {
    for b in bounds {
        let ord = compare_values_pred(val, &b.val);
        let ok = match b.op {
            ">" => ord == Some(Ordering::Greater),
            ">=" => matches!(ord, Some(Ordering::Greater | Ordering::Equal)),
            "<" => ord == Some(Ordering::Less),
            "<=" => matches!(ord, Some(Ordering::Less | Ordering::Equal)),
            _ => true,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn count_stratum_rule_calls(clauses: &[WhereClause], stratum_set: &AHashSet<&str>) -> usize {
    let mut count = 0;
    for c in clauses {
        match c {
            WhereClause::RuleExpr { rule_name, .. } => {
                if stratum_set.contains(rule_name.as_str()) {
                    count += 1;
                }
            }
            WhereClause::Or { clauses: sub, .. }
            | WhereClause::Not { clauses: sub, .. }
            | WhereClause::And(sub) => {
                count += count_stratum_rule_calls(sub, stratum_set);
            }
            _ => {}
        }
    }
    count
}

fn top_level_stratum_call_indices(
    clauses: &[WhereClause],
    stratum_set: &AHashSet<&str>,
) -> Vec<usize> {
    let mut indices = Vec::new();
    for (idx, c) in clauses.iter().enumerate() {
        if let WhereClause::RuleExpr { rule_name, .. } = c
            && stratum_set.contains(rule_name.as_str())
        {
            indices.push(idx);
        }
    }
    indices
}

fn collect_referenced_rules(clauses: &[WhereClause], out: &mut Vec<String>) {
    for c in clauses {
        match c {
            WhereClause::RuleExpr { rule_name, .. } => {
                if !out.contains(rule_name) {
                    out.push(rule_name.clone());
                }
            }
            WhereClause::Or { clauses: sub, .. }
            | WhereClause::Not { clauses: sub, .. }
            | WhereClause::And(sub) => {
                collect_referenced_rules(sub, out);
            }
            _ => {}
        }
    }
}

/// Tarjan's Strongly Connected Components algorithm: produces topological strata
/// (dependencies first, mutually recursive rules grouped into the same stratum).
fn compute_rule_strata(
    rule_order: &[String],
    rules_by_name: &AHashMap<String, Vec<&RuleDef>>,
) -> Vec<Vec<String>> {
    struct TarjanState<'a> {
        index: usize,
        indices: AHashMap<&'a str, usize>,
        lowlink: AHashMap<&'a str, usize>,
        stack: Vec<&'a str>,
        on_stack: AHashSet<&'a str>,
        strata: Vec<Vec<String>>,
    }

    fn strongconnect<'a>(
        v: &'a str,
        adj: &AHashMap<&'a str, Vec<&'a str>>,
        st: &mut TarjanState<'a>,
    ) {
        st.indices.insert(v, st.index);
        st.lowlink.insert(v, st.index);
        st.index += 1;
        st.stack.push(v);
        st.on_stack.insert(v);

        if let Some(neighbors) = adj.get(v) {
            for &w in neighbors {
                if !st.indices.contains_key(w) {
                    strongconnect(w, adj, st);
                    let low_v = st.lowlink[v];
                    let low_w = st.lowlink[w];
                    st.lowlink.insert(v, low_v.min(low_w));
                } else if st.on_stack.contains(w) {
                    let low_v = st.lowlink[v];
                    let idx_w = st.indices[w];
                    st.lowlink.insert(v, low_v.min(idx_w));
                }
            }
        }

        if st.lowlink[v] == st.indices[v] {
            let mut scc = Vec::new();
            while let Some(w) = st.stack.pop() {
                st.on_stack.remove(w);
                scc.push(w.to_string());
                if w == v {
                    break;
                }
            }
            st.strata.push(scc);
        }
    }

    let mut adj: AHashMap<&str, Vec<&str>> = AHashMap::with_capacity(rule_order.len());
    for name in rule_order {
        let mut refs = Vec::new();
        if let Some(defs) = rules_by_name.get(name) {
            for def in defs {
                collect_referenced_rules(&def.body, &mut refs);
            }
        }
        let mut valid_refs = Vec::new();
        for r in &refs {
            if let Some((k, _)) = rules_by_name.get_key_value(r.as_str()) {
                valid_refs.push(k.as_str());
            }
        }
        adj.insert(name.as_str(), valid_refs);
    }

    let mut state = TarjanState {
        index: 0,
        indices: AHashMap::new(),
        lowlink: AHashMap::new(),
        stack: Vec::new(),
        on_stack: AHashSet::new(),
        strata: Vec::new(),
    };

    for name in rule_order {
        if !state.indices.contains_key(name.as_str()) {
            strongconnect(name.as_str(), &adj, &mut state);
        }
    }

    state.strata
}

// =============================================================================
// Typed Arrow Column Builders for Zero-Boxing Bitmap Fast Paths
// =============================================================================

/// Returns `true` iff every clause in `query.where_clauses` is duplicate-free over `final_rel.vars`
/// AND `find ∪ with` forms a functional-dependency superkey covering all `final_rel.vars`.
fn can_skip_projection_dedup(
    query: &Query,
    final_rel: &Relation,
    interner: &VarInterner,
    active_schema: &SchemaMap,
) -> bool {
    fn term_vars_determined(
        term: &Term,
        interner: &VarInterner,
        determined: &AHashSet<VarId>,
    ) -> bool {
        match term {
            Term::Variable(v) => interner
                .lookup(v)
                .is_some_and(|vid| determined.contains(&vid)),
            Term::Vector(elems) => elems
                .iter()
                .all(|e| term_vars_determined(e, interner, determined)),
            Term::LookupRef(_, inner) => term_vars_determined(inner, interner, determined),
            _ => true,
        }
    }

    // 1. Ensure no clause can introduce duplicate bindings over `final_rel.vars`.
    for clause in &query.where_clauses {
        match clause {
            WhereClause::DataPattern {
                src: None,
                e: Term::Variable(_) | Term::Integer(_),
                a: Term::Keyword(akw),
                v,
                tx: None,
                op: None,
            } => {
                let Some(attr) = active_schema
                    .get_id(akw)
                    .and_then(|id| active_schema.get_by_id(id))
                else {
                    return false;
                };
                if attr.cardinality == Cardinality::Many && matches!(v, Term::Blank) {
                    return false;
                }
            }
            WhereClause::Function {
                binding: None | Some(Binding::Scalar(_) | Binding::Tuple(_)),
                ..
            }
            | WhereClause::Not { .. } => {}
            WhereClause::RuleExpr { args, .. } => {
                if args.iter().any(|t| matches!(t, Term::Blank)) {
                    return false;
                }
            }
            _ => return false,
        }
    }

    // 2. Seed `determined` with all variables in `:find` (Variable / Pull) and `:with`.
    let mut determined: AHashSet<VarId> = AHashSet::new();
    for fs in &query.find {
        match fs {
            FindSpec::Variable(v) => {
                if let Some(vid) = interner.lookup(v) {
                    determined.insert(vid);
                }
            }
            FindSpec::Pull(target, _) if target.starts_with('?') => {
                if let Some(vid) = interner.lookup(target) {
                    determined.insert(vid);
                }
            }
            _ => {}
        }
    }
    for wv in &query.with_vars {
        if let Some(vid) = interner.lookup(wv) {
            determined.insert(vid);
        }
    }
    if determined.is_empty() {
        return false;
    }

    // 3. Close `determined` to a fixed point under schema and function FDs.
    loop {
        let mut changed = false;
        for clause in &query.where_clauses {
            match clause {
                WhereClause::DataPattern {
                    e,
                    a: Term::Keyword(akw),
                    v,
                    ..
                } => {
                    let Some(attr) = active_schema
                        .get_id(akw)
                        .and_then(|id| active_schema.get_by_id(id))
                    else {
                        continue;
                    };
                    if attr.cardinality == Cardinality::One {
                        let e_det = match e {
                            Term::Integer(_) => true,
                            Term::Variable(ev) => interner
                                .lookup(ev)
                                .is_some_and(|vid| determined.contains(&vid)),
                            _ => false,
                        };
                        if e_det
                            && let Term::Variable(vv) = v
                            && let Some(v_vid) = interner.lookup(vv)
                        {
                            changed |= determined.insert(v_vid);
                        }
                    }
                    if attr.is_unique() {
                        let v_det = match v {
                            Term::Variable(vv) => interner
                                .lookup(vv)
                                .is_some_and(|vid| determined.contains(&vid)),
                            lit if is_literal_term(lit) => true,
                            _ => false,
                        };
                        if v_det
                            && let Term::Variable(ev) = e
                            && let Some(e_vid) = interner.lookup(ev)
                        {
                            changed |= determined.insert(e_vid);
                        }
                    }
                }
                WhereClause::Function {
                    args,
                    binding: Some(b),
                    ..
                } if args
                    .iter()
                    .all(|a| term_vars_determined(a, interner, &determined)) =>
                {
                    match b {
                        Binding::Scalar(out_v) => {
                            if let Some(vid) = interner.lookup(out_v) {
                                changed |= determined.insert(vid);
                            }
                        }
                        Binding::Tuple(out_vs) => {
                            for out_v in out_vs {
                                if let Some(vid) = interner.lookup(out_v) {
                                    changed |= determined.insert(vid);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        if !changed {
            break;
        }
    }

    final_rel.vars.iter().all(|vid| determined.contains(vid))
}

// =============================================================================
// Typed Arrow Column Builders for Zero-Boxing Bitmap Fast Paths
// =============================================================================

enum ProbedCell<'a> {
    Ram(&'a Value),
    Disk(CellValue),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RefJoinFindSrc {
    SeedEntity,
    OtherEntity,
    SeedFetch(usize),
    OtherFetch(usize),
}

#[inline]
fn extract_ref_join_prim64(
    src: RefJoinFindSrc,
    u: EntityId,
    o: EntityId,
    seed_probed: &[ProbedCell<'_>],
    other_probed: &[ProbedCell<'_>],
) -> Result<u64, MesoError> {
    let cell_ref = match src {
        RefJoinFindSrc::SeedEntity => return Ok(u),
        RefJoinFindSrc::OtherEntity => return Ok(o),
        RefJoinFindSrc::SeedFetch(i) => &seed_probed[i],
        RefJoinFindSrc::OtherFetch(i) => &other_probed[i],
    };
    match cell_ref {
        ProbedCell::Ram(Value::Float64(f)) => Ok(canonicalize_f64(*f).to_bits()),
        ProbedCell::Ram(Value::Int64(i)) => Ok((*i).cast_unsigned()),
        ProbedCell::Ram(Value::Ref(r)) => Ok(*r),
        ProbedCell::Disk(cell) if cell.inline_len == 8 => {
            let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
            match cell.type_tag {
                TAG_FLOAT64 => Ok(canonicalize_f64(f64::from_le_bytes(bytes)).to_bits()),
                TAG_INT64 | TAG_REF => Ok(u64::from_le_bytes(bytes)),
                tag => Err(MesoError::CorruptedData(format!(
                    "Unexpected primitive CellValue tag {tag} in RefJoin dedup"
                ))),
            }
        }
        _ => Err(MesoError::CorruptedData(
            "Unexpected value type for 64-bit RefJoin dedup key".into(),
        )),
    }
}

#[inline]
fn extract_ref_join_str<'a, 'b: 'a>(
    src: RefJoinFindSrc,
    seed_probed: &'a [ProbedCell<'b>],
    other_probed: &'a [ProbedCell<'b>],
    view: &WorldView,
    owned_buf: &'a mut Option<String>,
) -> Result<&'a str, MesoError> {
    let cell_ref = match src {
        RefJoinFindSrc::SeedFetch(i) => &seed_probed[i],
        RefJoinFindSrc::OtherFetch(i) => &other_probed[i],
        RefJoinFindSrc::SeedEntity | RefJoinFindSrc::OtherEntity => {
            return Err(MesoError::CorruptedData(
                "Entity source cannot be extracted as string".into(),
            ));
        }
    };
    match cell_ref {
        ProbedCell::Ram(Value::String(s) | Value::Keyword(s)) => Ok(s.as_str()),
        ProbedCell::Disk(cell)
            if cell.inline_len != INLINE_LEN_OVERFLOW
                && (cell.type_tag == TAG_STRING || cell.type_tag == TAG_KEYWORD) =>
        {
            let len = cell.inline_len as usize;
            if len > INLINE_SSO_CAP {
                return Err(MesoError::CorruptedData(format!(
                    "CellValue inline_len {len} exceeds INLINE_SSO_CAP ({INLINE_SSO_CAP})"
                )));
            }
            std::str::from_utf8(&cell.payload[..len])
                .map_err(|_| MesoError::CorruptedData("Invalid UTF-8 in inline CellValue".into()))
        }
        ProbedCell::Disk(cell) => match view.eavt_index.core.decode_value(cell)? {
            Value::String(s) | Value::Keyword(s) => {
                *owned_buf = Some(s);
                Ok(owned_buf.as_deref().unwrap())
            }
            other => Err(MesoError::CorruptedData(format!(
                "Expected String/Keyword in RefJoin dedup, got {other:?}"
            ))),
        },
        ProbedCell::Ram(other) => Err(MesoError::CorruptedData(format!(
            "Expected String/Keyword in RefJoin dedup, got {other:?}"
        ))),
    }
}

#[inline]
fn decode_ref_join_src(
    src: RefJoinFindSrc,
    u: EntityId,
    o: EntityId,
    seed_probed: &[ProbedCell<'_>],
    other_probed: &[ProbedCell<'_>],
    view: &WorldView,
) -> Result<Value, MesoError> {
    match src {
        RefJoinFindSrc::SeedEntity => Ok(Value::Ref(u)),
        RefJoinFindSrc::OtherEntity => Ok(Value::Ref(o)),
        RefJoinFindSrc::SeedFetch(i) => match &seed_probed[i] {
            ProbedCell::Ram(v) => Ok((*v).clone()),
            ProbedCell::Disk(cell) => view.eavt_index.core.decode_value(cell),
        },
        RefJoinFindSrc::OtherFetch(i) => match &other_probed[i] {
            ProbedCell::Ram(v) => Ok((*v).clone()),
            ProbedCell::Disk(cell) => view.eavt_index.core.decode_value(cell),
        },
    }
}

fn value_type_to_arrow_datatype(vt: &ValueType) -> DataType {
    match vt {
        ValueType::Boolean => DataType::Boolean,
        ValueType::Int64 => DataType::Int64,
        ValueType::Float64 => DataType::Float64,
        ValueType::String | ValueType::Keyword => DataType::Utf8,
        ValueType::Ref => DataType::UInt64,
        ValueType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        ValueType::Uuid => DataType::FixedSizeBinary(16),
        ValueType::Decimal => DataType::FixedSizeBinary(17),
        ValueType::Bytes => DataType::Binary,
    }
}

enum TypedColBuilder {
    Bool(BooleanBuilder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Utf8(StringBuilder),
    UInt64(UInt64Builder),
    Timestamp(TimestampMicrosecondBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Decimal(FixedSizeBinaryBuilder),
    Bytes(BinaryBuilder),
}

impl TypedColBuilder {
    fn new_entity(cap: usize) -> Self {
        TypedColBuilder::UInt64(UInt64Builder::with_capacity(cap))
    }

    fn new_for_value_type(vt: &ValueType, cap: usize) -> Self {
        match vt {
            ValueType::Boolean => TypedColBuilder::Bool(BooleanBuilder::with_capacity(cap)),
            ValueType::Int64 => TypedColBuilder::Int64(Int64Builder::with_capacity(cap)),
            ValueType::Float64 => TypedColBuilder::Float64(Float64Builder::with_capacity(cap)),
            ValueType::String | ValueType::Keyword => {
                TypedColBuilder::Utf8(StringBuilder::with_capacity(cap, cap * 16))
            }
            ValueType::Ref => TypedColBuilder::UInt64(UInt64Builder::with_capacity(cap)),
            ValueType::Timestamp => {
                TypedColBuilder::Timestamp(TimestampMicrosecondBuilder::with_capacity(cap))
            }
            ValueType::Uuid => {
                TypedColBuilder::Uuid(FixedSizeBinaryBuilder::with_capacity(cap, 16))
            }
            ValueType::Decimal => {
                TypedColBuilder::Decimal(FixedSizeBinaryBuilder::with_capacity(cap, 17))
            }
            ValueType::Bytes => TypedColBuilder::Bytes(BinaryBuilder::with_capacity(cap, cap * 16)),
        }
    }

    #[inline]
    fn append_entity(&mut self, e: EntityId) {
        if let TypedColBuilder::UInt64(b) = self {
            b.append_value(e);
        }
    }

    fn append_value(&mut self, v: &Value) -> Result<(), MesoError> {
        match (self, v) {
            (TypedColBuilder::Bool(b), Value::Boolean(val)) => b.append_value(*val),
            (TypedColBuilder::Int64(b), Value::Int64(val)) => b.append_value(*val),
            (TypedColBuilder::Float64(b), Value::Float64(val)) => {
                b.append_value(canonicalize_f64(*val));
            }
            (TypedColBuilder::Utf8(b), Value::String(s) | Value::Keyword(s)) => {
                b.append_value(s.as_str());
            }
            (TypedColBuilder::UInt64(b), Value::Ref(r)) => b.append_value(*r),
            (TypedColBuilder::Timestamp(b), Value::Timestamp(ts)) => b.append_value(*ts),
            (TypedColBuilder::Uuid(b), Value::Uuid(u)) => {
                b.append_value(u).map_err(MesoError::Arrow)?;
            }
            (TypedColBuilder::Decimal(b), Value::Decimal { mantissa, scale }) => {
                let encoded = encode_decimal_bytes(*mantissa, *scale);
                b.append_value(encoded).map_err(MesoError::Arrow)?;
            }
            (TypedColBuilder::Bytes(b), Value::Bytes(bytes)) => b.append_value(bytes.as_slice()),
            _ => {
                return Err(MesoError::CorruptedData(format!(
                    "Unexpected Value variant for typed Arrow builder: {v:?}"
                )));
            }
        }
        Ok(())
    }

    #[inline]
    fn append_disk_cell(&mut self, cell: &CellValue, view: &WorldView) -> Result<(), MesoError> {
        match (self, cell.type_tag) {
            (TypedColBuilder::Bool(b), TAG_BOOL) => {
                if cell.inline_len != 1 {
                    return Err(MesoError::CorruptedData(format!(
                        "Invalid inline_len {} for Boolean",
                        cell.inline_len
                    )));
                }
                b.append_value(cell.payload[0] != 0);
                Ok(())
            }
            (TypedColBuilder::Int64(b), TAG_INT64) => {
                if cell.inline_len != 8 {
                    return Err(MesoError::CorruptedData(format!(
                        "Invalid inline_len {} for Int64",
                        cell.inline_len
                    )));
                }
                let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                b.append_value(i64::from_le_bytes(bytes));
                Ok(())
            }
            (TypedColBuilder::Float64(b), TAG_FLOAT64) => {
                if cell.inline_len != 8 {
                    return Err(MesoError::CorruptedData(format!(
                        "Invalid inline_len {} for Float64",
                        cell.inline_len
                    )));
                }
                let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                b.append_value(canonicalize_f64(f64::from_le_bytes(bytes)));
                Ok(())
            }
            (TypedColBuilder::UInt64(b), TAG_REF) => {
                if cell.inline_len != 8 {
                    return Err(MesoError::CorruptedData(format!(
                        "Invalid inline_len {} for Ref",
                        cell.inline_len
                    )));
                }
                let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                b.append_value(u64::from_le_bytes(bytes));
                Ok(())
            }
            (TypedColBuilder::Timestamp(b), TAG_TIMESTAMP) => {
                if cell.inline_len != 8 {
                    return Err(MesoError::CorruptedData(format!(
                        "Invalid inline_len {} for Timestamp",
                        cell.inline_len
                    )));
                }
                let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                b.append_value(i64::from_le_bytes(bytes));
                Ok(())
            }
            (TypedColBuilder::Uuid(b), TAG_UUID) => {
                if cell.inline_len != 16 {
                    return Err(MesoError::CorruptedData(format!(
                        "Invalid inline_len {} for Uuid",
                        cell.inline_len
                    )));
                }
                b.append_value(&cell.payload[0..16])
                    .map_err(MesoError::Arrow)?;
                Ok(())
            }
            (TypedColBuilder::Decimal(b), TAG_DECIMAL) => {
                if cell.inline_len != 17 {
                    return Err(MesoError::CorruptedData(format!(
                        "Invalid inline_len {} for Decimal",
                        cell.inline_len
                    )));
                }
                let _ = decode_decimal_bytes(&cell.payload[0..17])?;
                b.append_value(&cell.payload[0..17])
                    .map_err(MesoError::Arrow)?;
                Ok(())
            }
            (TypedColBuilder::Utf8(b), TAG_STRING | TAG_KEYWORD)
                if cell.inline_len != INLINE_LEN_OVERFLOW =>
            {
                let len = cell.inline_len as usize;
                if len > INLINE_SSO_CAP {
                    return Err(MesoError::CorruptedData(format!(
                        "CellValue inline_len {len} exceeds INLINE_SSO_CAP ({INLINE_SSO_CAP})"
                    )));
                }
                let s = std::str::from_utf8(&cell.payload[..len]).map_err(|_| {
                    MesoError::CorruptedData(
                        "Invalid UTF-8 in inline String/Keyword CellValue".into(),
                    )
                })?;
                b.append_value(s);
                Ok(())
            }
            (TypedColBuilder::Bytes(b), TAG_BYTES) if cell.inline_len != INLINE_LEN_OVERFLOW => {
                let len = cell.inline_len as usize;
                if len > INLINE_SSO_CAP {
                    return Err(MesoError::CorruptedData(format!(
                        "CellValue inline_len {len} exceeds INLINE_SSO_CAP ({INLINE_SSO_CAP})"
                    )));
                }
                b.append_value(&cell.payload[..len]);
                Ok(())
            }
            (builder, _) => {
                let decoded = view.eavt_index.core.decode_value(cell)?;
                builder.append_value(&decoded)
            }
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            TypedColBuilder::Bool(mut b) => Arc::new(b.finish()),
            TypedColBuilder::Int64(mut b) => Arc::new(b.finish()),
            TypedColBuilder::Float64(mut b) => Arc::new(b.finish()),
            TypedColBuilder::Utf8(mut b) => Arc::new(b.finish()),
            TypedColBuilder::UInt64(mut b) => Arc::new(b.finish()),
            TypedColBuilder::Timestamp(mut b) => Arc::new(b.finish()),
            TypedColBuilder::Uuid(mut b) | TypedColBuilder::Decimal(mut b) => Arc::new(b.finish()),
            TypedColBuilder::Bytes(mut b) => Arc::new(b.finish()),
        }
    }
}

#[inline]
fn push_disk_cell_unboxed(
    agg: &mut UnboxedUngroupedAgg,
    e: EntityId,
    cell: &CellValue,
    vt: &ValueType,
) -> Result<(), MesoError> {
    if !agg.needs_value() {
        agg.push_entity_only(e);
        return Ok(());
    }
    match (vt, cell.type_tag) {
        (ValueType::Boolean, TAG_BOOL) if cell.inline_len == 1 => {
            agg.push_bool(e, cell.payload[0] != 0);
            Ok(())
        }
        (ValueType::Int64, TAG_INT64) | (ValueType::Timestamp, TAG_TIMESTAMP)
            if cell.inline_len == 8 =>
        {
            let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
            agg.push_i64(e, i64::from_le_bytes(bytes));
            Ok(())
        }
        (ValueType::Float64, TAG_FLOAT64) if cell.inline_len == 8 => {
            let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
            agg.push_f64(e, canonicalize_f64(f64::from_le_bytes(bytes)));
            Ok(())
        }
        (ValueType::Ref, TAG_REF) if cell.inline_len == 8 => {
            let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
            agg.push_u64(e, u64::from_le_bytes(bytes));
            Ok(())
        }
        _ => Err(MesoError::CorruptedData(format!(
            "Unexpected CellValue (tag={}, len={}) for {:?}",
            cell.type_tag, cell.inline_len, vt
        ))),
    }
}

// =============================================================================
// Sorted `AEVT` + `RamOverlay` Merge Cursor & Inline SSO Group Interner (Phase 6B §4.3)
// =============================================================================

#[derive(Clone, Copy)]
enum NowCellRef<'a> {
    Disk(CellValue),
    Ram(&'a Value),
}

/// Lockstep merge cursor over on-disk `AEVT` and `RamOverlay` for a `Cardinality::One` attribute, suppressing tombstones in `O(N_disk + N_ram)`.
struct MergedAevtOneCursor<'a> {
    disk: BTreeRangeCursor<'a, AevtKey>,
    disk_peek: Option<(EntityId, CellValue)>,
    ram: std::iter::Peekable<
        std::collections::btree_map::Range<'a, (AttributeId, EntityId, u128), Option<Value>>,
    >,
}

impl<'a> MergedAevtOneCursor<'a> {
    fn new(view: &'a WorldView, a: AttributeId) -> Result<Self, MesoError> {
        let mut disk = view.aevt_index.attr_cursor(a)?;
        let disk_peek = disk.next_entry()?.map(|(k, c)| (k.e, c));
        let ram = view
            .ram_overlay
            .aevt
            .range((a, 0, 0)..=(a, u64::MAX, u128::MAX))
            .peekable();
        Ok(Self {
            disk,
            disk_peek,
            ram,
        })
    }

    #[inline]
    fn next_live(&mut self) -> Result<Option<(EntityId, NowCellRef<'a>)>, MesoError> {
        loop {
            match (self.disk_peek, self.ram.peek().copied()) {
                (Some((de, dcell)), Some((&(_, re, _), opt_v))) => match de.cmp(&re) {
                    Ordering::Less => {
                        self.disk_peek = self.disk.next_entry()?.map(|(k, c)| (k.e, c));
                        return Ok(Some((de, NowCellRef::Disk(dcell))));
                    }
                    Ordering::Equal => {
                        self.disk_peek = self.disk.next_entry()?.map(|(k, c)| (k.e, c));
                        self.ram.next();
                        if let Some(v) = opt_v {
                            return Ok(Some((re, NowCellRef::Ram(v))));
                        }
                    }
                    Ordering::Greater => {
                        self.ram.next();
                        if let Some(v) = opt_v {
                            return Ok(Some((re, NowCellRef::Ram(v))));
                        }
                    }
                },
                (Some((de, dcell)), None) => {
                    self.disk_peek = self.disk.next_entry()?.map(|(k, c)| (k.e, c));
                    return Ok(Some((de, NowCellRef::Disk(dcell))));
                }
                (None, Some((&(_, re, _), opt_v))) => {
                    self.ram.next();
                    if let Some(v) = opt_v {
                        return Ok(Some((re, NowCellRef::Ram(v))));
                    }
                }
                (None, None) => return Ok(None),
            }
        }
    }
}

#[inline]
fn decode_ref_from_now_cell(cell_ref: NowCellRef<'_>) -> Option<EntityId> {
    match cell_ref {
        NowCellRef::Disk(cell) => {
            if cell.type_tag == TAG_REF && cell.inline_len == 8 {
                let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                Some(u64::from_le_bytes(bytes))
            } else {
                None
            }
        }
        NowCellRef::Ram(Value::Ref(u)) => Some(*u),
        NowCellRef::Ram(_) => None,
    }
}

#[inline]
fn encode_inline_disk_key(cell: &CellValue) -> Result<Option<[u8; 24]>, MesoError> {
    if cell.inline_len == INLINE_LEN_OVERFLOW {
        return Ok(None);
    }
    let len = usize::from(cell.inline_len);
    if len > INLINE_SSO_CAP {
        return Err(MesoError::CorruptedData(format!(
            "CellValue inline_len {len} exceeds INLINE_SSO_CAP ({INLINE_SSO_CAP})"
        )));
    }
    let mut key = [0u8; 24];
    key[0] = cell.type_tag;
    key[1] = cell.inline_len;
    key[2..2 + len].copy_from_slice(&cell.payload[..len]);
    Ok(Some(key))
}

#[inline]
#[allow(
    clippy::cast_possible_truncation,
    reason = "inline SSO payload length is guarded by <= INLINE_SSO_CAP (22)"
)]
fn encode_inline_ram_key(val: &Value) -> Option<[u8; 24]> {
    let mut key = [0u8; 24];
    match val {
        Value::Boolean(b) => {
            key[0] = TAG_BOOL;
            key[1] = 1;
            key[2] = u8::from(*b);
            Some(key)
        }
        Value::Int64(i) => {
            key[0] = TAG_INT64;
            key[1] = 8;
            key[2..10].copy_from_slice(&i.to_le_bytes());
            Some(key)
        }
        Value::Float64(f) => {
            key[0] = TAG_FLOAT64;
            key[1] = 8;
            key[2..10].copy_from_slice(&canonicalize_f64(*f).to_le_bytes());
            Some(key)
        }
        Value::Ref(u) => {
            key[0] = TAG_REF;
            key[1] = 8;
            key[2..10].copy_from_slice(&u.to_le_bytes());
            Some(key)
        }
        Value::Timestamp(t) => {
            key[0] = TAG_TIMESTAMP;
            key[1] = 8;
            key[2..10].copy_from_slice(&t.to_le_bytes());
            Some(key)
        }
        Value::Uuid(u) => {
            key[0] = TAG_UUID;
            key[1] = 16;
            key[2..18].copy_from_slice(u);
            Some(key)
        }
        Value::Decimal { mantissa, scale } => {
            key[0] = TAG_DECIMAL;
            key[1] = 17;
            key[2..19].copy_from_slice(&encode_decimal_bytes(*mantissa, *scale));
            Some(key)
        }
        Value::String(s) if s.len() <= INLINE_SSO_CAP => {
            key[0] = TAG_STRING;
            key[1] = s.len() as u8;
            key[2..2 + s.len()].copy_from_slice(s.as_bytes());
            Some(key)
        }
        Value::Keyword(k) if k.len() <= INLINE_SSO_CAP => {
            key[0] = TAG_KEYWORD;
            key[1] = k.len() as u8;
            key[2..2 + k.len()].copy_from_slice(k.as_bytes());
            Some(key)
        }
        Value::Bytes(b) if b.len() <= INLINE_SSO_CAP => {
            key[0] = TAG_BYTES;
            key[1] = b.len() as u8;
            key[2..2 + b.len()].copy_from_slice(b);
            Some(key)
        }
        _ => None,
    }
}

enum GroupedPreAggDedup {
    None,
    GroupOnly(AHashSet<u32>),
    GroupI64(AHashSet<(u32, i64)>),
    GroupU64(AHashSet<(u32, u64)>),
    GroupF64(AHashSet<(u32, u64)>),
    GroupBool(AHashSet<(u32, bool)>),
}

/// Grouped unboxed aggregator with 24-byte inline SSO group-key interning and Datomic pre-aggregation set deduplication.
struct GroupedUnboxedAgg {
    specs: Vec<(AggTarget, FastAggKind)>,
    template_slots: Vec<UnboxedAggSlot>,
    inline_groups: AHashMap<[u8; 24], u32>,
    overflow_groups: AHashMap<Value, u32>,
    group_values: Vec<Value>,
    group_slots: Vec<Vec<UnboxedAggSlot>>,
    group_row_counts: Vec<u64>,
    dedup: GroupedPreAggDedup,
    needs_val: bool,
}

impl GroupedUnboxedAgg {
    fn new(
        specs: Vec<(AggTarget, FastAggKind)>,
        vt: &ValueType,
        entity_in_key: bool,
        value_in_key: bool,
        is_unique: bool,
    ) -> Result<Self, MesoError> {
        let mut template_slots = Vec::with_capacity(specs.len());
        for &(target, kind) in &specs {
            template_slots.push(UnboxedAggSlot::new(kind, target, vt)?);
        }

        let all_dup_insensitive = specs.iter().all(|&(_, k)| k.is_dup_insensitive());
        let dedup = if all_dup_insensitive || entity_in_key || (value_in_key && is_unique) {
            GroupedPreAggDedup::None
        } else if !value_in_key {
            GroupedPreAggDedup::GroupOnly(AHashSet::new())
        } else {
            match vt {
                ValueType::Int64 | ValueType::Timestamp => {
                    GroupedPreAggDedup::GroupI64(AHashSet::new())
                }
                ValueType::Ref => GroupedPreAggDedup::GroupU64(AHashSet::new()),
                ValueType::Float64 => GroupedPreAggDedup::GroupF64(AHashSet::new()),
                ValueType::Boolean => GroupedPreAggDedup::GroupBool(AHashSet::new()),
                _ => {
                    return Err(MesoError::PlanError(format!(
                        "Unsupported grouped unboxed dedup type {vt:?}"
                    )));
                }
            }
        };

        let dedup_needs_val = !matches!(
            dedup,
            GroupedPreAggDedup::None | GroupedPreAggDedup::GroupOnly(_)
        );
        let needs_val = dedup_needs_val
            || specs
                .iter()
                .any(|&(target, kind)| target == AggTarget::Value && kind != FastAggKind::Count);

        Ok(Self {
            specs,
            template_slots,
            inline_groups: AHashMap::new(),
            overflow_groups: AHashMap::new(),
            group_values: Vec::new(),
            group_slots: Vec::new(),
            group_row_counts: Vec::new(),
            dedup,
            needs_val,
        })
    }

    #[inline]
    fn num_groups(&self) -> usize {
        self.group_values.len()
    }

    fn alloc_group(&mut self, val: Value) -> Result<u32, MesoError> {
        let gid = u32::try_from(self.group_values.len())
            .map_err(|_| MesoError::PlanError("Grouped aggregation exceeded u32 groups".into()))?;
        self.group_values.push(val);
        self.group_slots.push(self.template_slots.clone());
        self.group_row_counts.push(0);
        Ok(gid)
    }

    #[inline]
    fn intern_group(
        &mut self,
        cell_ref: NowCellRef<'_>,
        view: &WorldView,
    ) -> Result<u32, MesoError> {
        match cell_ref {
            NowCellRef::Disk(cell) => {
                if let Some(key) = encode_inline_disk_key(&cell)? {
                    if let Some(&gid) = self.inline_groups.get(&key) {
                        return Ok(gid);
                    }
                    // Decode `Value` strictly once per unique group ID.
                    let decoded = view.aevt_index.core.decode_value(&cell)?;
                    let gid = self.alloc_group(decoded)?;
                    self.inline_groups.insert(key, gid);
                    Ok(gid)
                } else {
                    let decoded = view.aevt_index.core.decode_value(&cell)?;
                    if let Some(&gid) = self.overflow_groups.get(&decoded) {
                        return Ok(gid);
                    }
                    let gid = self.alloc_group(decoded.clone())?;
                    self.overflow_groups.insert(decoded, gid);
                    Ok(gid)
                }
            }
            NowCellRef::Ram(val) => {
                if let Some(key) = encode_inline_ram_key(val) {
                    if let Some(&gid) = self.inline_groups.get(&key) {
                        return Ok(gid);
                    }
                    let gid = self.alloc_group(val.clone())?;
                    self.inline_groups.insert(key, gid);
                    Ok(gid)
                } else {
                    if let Some(&gid) = self.overflow_groups.get(val) {
                        return Ok(gid);
                    }
                    let gid = self.alloc_group(val.clone())?;
                    self.overflow_groups.insert(val.clone(), gid);
                    Ok(gid)
                }
            }
        }
    }

    #[inline]
    fn push_row(
        &mut self,
        gid: u32,
        e: EntityId,
        val_ref: NowCellRef<'_>,
        vt: &ValueType,
    ) -> Result<(), MesoError> {
        if !self.needs_val {
            if let GroupedPreAggDedup::GroupOnly(ref mut set) = self.dedup
                && !set.insert(gid)
            {
                return Ok(());
            }
            let gi = gid as usize;
            self.group_row_counts[gi] += 1;
            let slots = &mut self.group_slots[gi];
            for (slot, &(target, _)) in slots.iter_mut().zip(self.specs.iter()) {
                match target {
                    AggTarget::Entity => slot.push_u64(e),
                    AggTarget::Value => slot.push_count_only(),
                }
            }
            return Ok(());
        }

        match val_ref {
            NowCellRef::Disk(cell) => match (vt, cell.type_tag) {
                (ValueType::Int64, TAG_INT64) | (ValueType::Timestamp, TAG_TIMESTAMP)
                    if cell.inline_len == 8 =>
                {
                    let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                    self.push_i64(gid, e, i64::from_le_bytes(bytes));
                    Ok(())
                }
                (ValueType::Float64, TAG_FLOAT64) if cell.inline_len == 8 => {
                    let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                    self.push_f64(gid, e, canonicalize_f64(f64::from_le_bytes(bytes)));
                    Ok(())
                }
                (ValueType::Ref, TAG_REF) if cell.inline_len == 8 => {
                    let bytes: [u8; 8] = cell.payload[0..8].try_into().unwrap();
                    self.push_u64(gid, e, u64::from_le_bytes(bytes));
                    Ok(())
                }
                (ValueType::Boolean, TAG_BOOL) if cell.inline_len == 1 => {
                    self.push_bool(gid, e, cell.payload[0] != 0);
                    Ok(())
                }
                _ => Err(MesoError::CorruptedData(format!(
                    "Unexpected CellValue (tag={}, len={}) for grouped {:?}",
                    cell.type_tag, cell.inline_len, vt
                ))),
            },
            NowCellRef::Ram(val) => match val {
                Value::Int64(i) | Value::Timestamp(i) => {
                    self.push_i64(gid, e, *i);
                    Ok(())
                }
                Value::Float64(f) => {
                    self.push_f64(gid, e, canonicalize_f64(*f));
                    Ok(())
                }
                Value::Ref(u) => {
                    self.push_u64(gid, e, *u);
                    Ok(())
                }
                Value::Boolean(b) => {
                    self.push_bool(gid, e, *b);
                    Ok(())
                }
                other => Err(MesoError::CorruptedData(format!(
                    "Unexpected RAM Value {other:?} for grouped unboxed aggregator"
                ))),
            },
        }
    }

    #[inline]
    fn push_i64(&mut self, gid: u32, e: EntityId, v: i64) {
        if let GroupedPreAggDedup::GroupI64(ref mut set) = self.dedup
            && !set.insert((gid, v))
        {
            return;
        }
        let gi = gid as usize;
        self.group_row_counts[gi] += 1;
        let slots = &mut self.group_slots[gi];
        for (slot, &(target, _)) in slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_i64(v),
            }
        }
    }

    #[inline]
    fn push_u64(&mut self, gid: u32, e: EntityId, v: u64) {
        if let GroupedPreAggDedup::GroupU64(ref mut set) = self.dedup
            && !set.insert((gid, v))
        {
            return;
        }
        let gi = gid as usize;
        self.group_row_counts[gi] += 1;
        let slots = &mut self.group_slots[gi];
        for (slot, &(target, _)) in slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_u64(v),
            }
        }
    }

    #[inline]
    fn push_f64(&mut self, gid: u32, e: EntityId, v: f64) {
        if let GroupedPreAggDedup::GroupF64(ref mut set) = self.dedup
            && !set.insert((gid, canonicalize_f64(v).to_bits()))
        {
            return;
        }
        let gi = gid as usize;
        self.group_row_counts[gi] += 1;
        let slots = &mut self.group_slots[gi];
        for (slot, &(target, _)) in slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_f64(v),
            }
        }
    }

    #[inline]
    fn push_bool(&mut self, gid: u32, e: EntityId, v: bool) {
        if let GroupedPreAggDedup::GroupBool(ref mut set) = self.dedup
            && !set.insert((gid, v))
        {
            return;
        }
        let gi = gid as usize;
        self.group_row_counts[gi] += 1;
        let slots = &mut self.group_slots[gi];
        for (slot, &(target, _)) in slots.iter_mut().zip(self.specs.iter()) {
            match target {
                AggTarget::Entity => slot.push_u64(e),
                AggTarget::Value => slot.push_bool(v),
            }
        }
    }

    fn finalize_groups(self) -> Vec<(Value, Vec<Value>)> {
        let mut out = Vec::with_capacity(self.group_values.len());
        for ((gval, slots), count) in self
            .group_values
            .into_iter()
            .zip(self.group_slots)
            .zip(self.group_row_counts)
        {
            if count == 0 {
                continue;
            }
            let mut finalized = Vec::with_capacity(slots.len());
            let mut all_present = true;
            for slot in &slots {
                if let Some(v) = slot.finalize() {
                    finalized.push(v);
                } else {
                    all_present = false;
                    break;
                }
            }

            if all_present {
                out.push((gval, finalized));
            }
        }
        out
    }
}

// =============================================================================
// Binary `Ref` Transitive-Closure Detector & 1+-Hop `RankCsr` BFS Kernels (Phase 6C)
// =============================================================================

#[derive(Debug, Clone)]
struct TransitiveClosureSpec {
    src: Option<String>,
    attr_id: AttributeId,
    is_many: bool,
    reverse_edge: bool,
    from_bounds: (EntityId, EntityId),
    to_bounds: (EntityId, EntityId),
}

fn extract_tc_step_bounds(
    clauses: &[WhereClause],
    step_from: &str,
    step_to: &str,
) -> Option<((EntityId, EntityId), (EntityId, EntityId))> {
    let mut from_list: Vec<RangeBound> = Vec::new();
    let mut to_list: Vec<RangeBound> = Vec::new();

    for clause in clauses {
        match clause {
            WhereClause::DataPattern { .. } | WhereClause::RuleExpr { .. } => {}
            WhereClause::Function {
                fn_name,
                args,
                binding: None,
            } => {
                if args.len() != 2 {
                    return None;
                }
                let (vname, op, lit): (&str, &'static str, i64) = match (&args[0], &args[1]) {
                    (Term::Variable(v), Term::Integer(i)) => {
                        let op = match fn_name.as_str() {
                            "<" => "<",
                            "<=" => "<=",
                            ">" => ">",
                            ">=" => ">=",
                            _ => return None,
                        };
                        (v.as_str(), op, *i)
                    }
                    (Term::Integer(i), Term::Variable(v)) => {
                        let op = match fn_name.as_str() {
                            "<" => ">",
                            "<=" => ">=",
                            ">" => "<",
                            ">=" => "<=",
                            _ => return None,
                        };
                        (v.as_str(), op, *i)
                    }
                    _ => return None,
                };
                let rb = RangeBound {
                    op,
                    val: Value::Int64(lit),
                };
                if vname == step_from {
                    from_list.push(rb);
                } else if vname == step_to {
                    to_list.push(rb);
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }

    let normalize = |b: Option<(EntityId, EntityId)>| -> (EntityId, EntityId) {
        match b {
            Some((lo, hi)) if lo > hi => (1, 0),
            Some(pair) => pair,
            None => (0, u64::MAX),
        }
    };

    Some((
        normalize(compute_entity_id_bounds(&from_list)),
        normalize(compute_entity_id_bounds(&to_list)),
    ))
}

fn detect_transitive_closure_rule<'a, F>(
    rule_name: &str,
    defs: &[&RuleDef],
    resolve_schema: F,
) -> Option<TransitiveClosureSpec>
where
    F: Fn(Option<&str>) -> Option<&'a SchemaMap>,
{
    if defs.len() != 2 {
        return None;
    }
    for def in defs {
        if def.head.name != rule_name
            || def.head.args.len() != 2
            || def.head.args[0] == def.head.args[1]
        {
            return None;
        }
    }

    let count_kind = |body: &[WhereClause]| -> Option<(usize, usize)> {
        let mut pats = 0usize;
        let mut calls = 0usize;
        for c in body {
            match c {
                WhereClause::DataPattern { .. } => pats += 1,
                WhereClause::RuleExpr { .. } => calls += 1,
                WhereClause::Function { binding: None, .. } => {}
                _ => return None,
            }
        }
        Some((pats, calls))
    };

    let (p0, c0) = count_kind(&defs[0].body)?;
    let (p1, c1) = count_kind(&defs[1].body)?;
    if p0 != 1 || p1 != 1 {
        return None;
    }

    let (base_def, rec_def) = match (c0, c1) {
        (0, 1) => (defs[0], defs[1]),
        (1, 0) => (defs[1], defs[0]),
        _ => return None,
    };

    // Inspect base rule DataPattern.
    let base_pat = base_def
        .body
        .iter()
        .find(|c| matches!(c, WhereClause::DataPattern { .. }))?;
    let WhereClause::DataPattern {
        src: base_src,
        e: Term::Variable(be),
        a: Term::Keyword(base_akw),
        v: Term::Variable(bv),
        tx: None,
        op: None,
    } = base_pat
    else {
        return None;
    };

    let schema = resolve_schema(base_src.as_deref())?;
    let attr_id = schema.get_id(base_akw)?;
    let attr = schema.get_by_id(attr_id)?;
    if attr.value_type != ValueType::Ref {
        return None;
    }

    let bh0 = base_def.head.args[0].as_str();
    let bh1 = base_def.head.args[1].as_str();
    let (reverse_edge, base_step_from, base_step_to) = if be == bh0 && bv == bh1 {
        (false, be.as_str(), bv.as_str())
    } else if bv == bh0 && be == bh1 {
        (true, bv.as_str(), be.as_str())
    } else {
        return None;
    };

    // Inspect recursive rule DataPattern and RuleExpr.
    let rec_pat = rec_def
        .body
        .iter()
        .find(|c| matches!(c, WhereClause::DataPattern { .. }))?;
    let WhereClause::DataPattern {
        src: rec_src,
        e: Term::Variable(re),
        a: Term::Keyword(rec_akw),
        v: Term::Variable(rv),
        tx: None,
        op: None,
    } = rec_pat
    else {
        return None;
    };
    if rec_src != base_src || schema.get_id(rec_akw) != Some(attr_id) {
        return None;
    }

    let rec_call = rec_def
        .body
        .iter()
        .find(|c| matches!(c, WhereClause::RuleExpr { .. }))?;
    let WhereClause::RuleExpr {
        rule_name: call_name,
        args: call_args,
    } = rec_call
    else {
        return None;
    };
    if call_name != rule_name || call_args.len() != 2 {
        return None;
    }
    let (Term::Variable(ra0), Term::Variable(ra1)) = (&call_args[0], &call_args[1]) else {
        return None;
    };
    if ra0 == ra1 {
        return None;
    }

    let rh0 = rec_def.head.args[0].as_str();
    let rh1 = rec_def.head.args[1].as_str();
    let (rec_step_from, rec_step_to) = if reverse_edge {
        (rv.as_str(), re.as_str())
    } else {
        (re.as_str(), rv.as_str())
    };

    let right_rec = rec_step_from == rh0
        && ra0.as_str() == rec_step_to
        && ra1.as_str() == rh1
        && rec_step_to != rh0
        && rec_step_to != rh1;
    let left_rec = ra0.as_str() == rh0
        && rec_step_from == ra1.as_str()
        && rec_step_to == rh1
        && rec_step_from != rh0
        && rec_step_from != rh1;
    if !right_rec && !left_rec {
        return None;
    }

    let (base_from_bounds, base_to_bounds) =
        extract_tc_step_bounds(&base_def.body, base_step_from, base_step_to)?;
    let (rec_from_bounds, rec_to_bounds) =
        extract_tc_step_bounds(&rec_def.body, rec_step_from, rec_step_to)?;
    if base_from_bounds != rec_from_bounds || base_to_bounds != rec_to_bounds {
        return None;
    }

    Some(TransitiveClosureSpec {
        src: base_src.clone(),
        attr_id,
        is_many: attr.cardinality == Cardinality::Many,
        reverse_edge,
        from_bounds: base_from_bounds,
        to_bounds: base_to_bounds,
    })
}

fn clauses_contain_subquery(clauses: &[WhereClause]) -> bool {
    for c in clauses {
        match c {
            WhereClause::Subquery { .. } => return true,
            WhereClause::And(sub)
            | WhereClause::Or { clauses: sub, .. }
            | WhereClause::Not { clauses: sub, .. }
                if clauses_contain_subquery(sub) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

fn collect_rule_call_sites<'a>(
    clauses: &'a [WhereClause],
    target_rule: &str,
    out: &mut Vec<&'a [Term]>,
) -> bool {
    for clause in clauses {
        match clause {
            WhereClause::RuleExpr { rule_name, args } => {
                if rule_name == target_rule {
                    out.push(args.as_slice());
                }
            }
            WhereClause::And(sub)
            | WhereClause::Or { clauses: sub, .. }
            | WhereClause::Not { clauses: sub, .. } => {
                if !collect_rule_call_sites(sub, target_rule, out) {
                    return false;
                }
            }
            WhereClause::Subquery { .. } => return false,
            WhereClause::DataPattern { .. } | WhereClause::Function { .. } => {}
        }
    }
    true
}

#[inline]
#[allow(
    clippy::cast_possible_truncation,
    reason = "RankCsr vertex ranks fit in u32"
)]
fn entity_bounds_to_rank_range(all_nodes: &[u64], bounds: (EntityId, EntityId)) -> (u32, u32) {
    let (lo, hi) = bounds;
    if lo > hi || all_nodes.is_empty() {
        return (0, 0);
    }
    let min_r = if lo == 0 {
        0
    } else {
        all_nodes.partition_point(|&id| id < lo)
    };
    let max_r = if hi == u64::MAX {
        all_nodes.len()
    } else {
        all_nodes.partition_point(|&id| id <= hi)
    };
    if min_r >= max_r {
        (0, 0)
    } else {
        (min_r as u32, max_r as u32)
    }
}

#[inline]
fn slice_from_min_rank(nbrs: &[u32], min_r: u32) -> &[u32] {
    if min_r == 0 || nbrs.is_empty() || nbrs[0] >= min_r {
        nbrs
    } else {
        let start = nbrs.partition_point(|&n| n < min_r);
        &nbrs[start..]
    }
}

#[inline]
fn test_and_set_bit(words: &mut [u64], r: u32) -> bool {
    let idx = (r as usize) >> 6;
    let mask = 1u64 << (r & 63);
    let prev = words[idx];
    if (prev & mask) != 0 {
        true
    } else {
        words[idx] = prev | mask;
        false
    }
}

#[inline]
#[allow(
    clippy::cast_possible_truncation,
    reason = "RankCsr bitset word index shifted by 6 fits in u32"
)]
fn for_each_set_bit(words: &[u64], mut f: impl FnMut(u32) -> std::ops::ControlFlow<()>) {
    for (w_idx, &word) in words.iter().enumerate() {
        let mut w = word;
        let base = (w_idx as u32) << 6;
        while w != 0 {
            let tz = w.trailing_zeros();
            if f(base + tz).is_break() {
                return;
            }
            w &= w - 1;
        }
    }
}

#[inline]
fn count_set_bits(words: &[u64]) -> u64 {
    let mut total = 0u64;
    for &w in words {
        total += u64::from(w.count_ones());
    }
    total
}

#[allow(
    clippy::large_enum_variant,
    reason = "inline 4096-bit stack fast path avoids heap allocation for small graphs"
)]
enum VisitBitset {
    Stack([u64; 64], usize),
    Heap(Vec<u64>),
}

impl VisitBitset {
    #[inline]
    fn new(num_vertices: usize) -> Self {
        let words = num_vertices.div_ceil(64);
        if num_vertices <= 4096 {
            Self::Stack([0u64; 64], words)
        } else {
            Self::Heap(vec![0u64; words])
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u64] {
        match self {
            Self::Stack(arr, len) => &arr[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u64] {
        match self {
            Self::Stack(arr, len) => &mut arr[..*len],
            Self::Heap(vec) => vec.as_mut_slice(),
        }
    }
}

/// Bound-aware 1+-hop reachability view over `RankCsr` using stack bitsets (`<= 4096` vertices) and generational visit stamps.
struct TcGraphView<'a> {
    rcsr: &'a crate::wcoj::RankCsr,
    reverse_edge: bool,
    f_min_r: u32,
    f_max_r: u32,
    t_min_r: u32,
    t_max_r: u32,
}

impl<'a> TcGraphView<'a> {
    fn new(rcsr: &'a crate::wcoj::RankCsr, spec: &TransitiveClosureSpec) -> Self {
        let (f_min_r, f_max_r) = entity_bounds_to_rank_range(&rcsr.all_nodes, spec.from_bounds);
        let (t_min_r, t_max_r) = entity_bounds_to_rank_range(&rcsr.all_nodes, spec.to_bounds);
        Self {
            rcsr,
            reverse_edge: spec.reverse_edge,
            f_min_r,
            f_max_r,
            t_min_r,
            t_max_r,
        }
    }

    #[inline]
    fn in_f(&self, r: u32) -> bool {
        (self.f_min_r..self.f_max_r).contains(&r)
    }

    #[inline]
    fn in_t(&self, r: u32) -> bool {
        (self.t_min_r..self.t_max_r).contains(&r)
    }

    #[inline]
    fn adj_fwd(&self, r: u32) -> &'a [u32] {
        if self.reverse_edge {
            self.rcsr.rev_neighbors(r)
        } else {
            self.rcsr.fwd_neighbors(r)
        }
    }

    #[inline]
    fn adj_rev(&self, r: u32) -> &'a [u32] {
        if self.reverse_edge {
            self.rcsr.fwd_neighbors(r)
        } else {
            self.rcsr.rev_neighbors(r)
        }
    }

    #[inline]
    fn has_fwd_in_t(&self, u_r: u32) -> bool {
        let nbrs = slice_from_min_rank(self.adj_fwd(u_r), self.t_min_r);
        !nbrs.is_empty() && nbrs[0] < self.t_max_r
    }

    #[inline]
    fn has_rev_in_f(&self, v_r: u32) -> bool {
        let nbrs = slice_from_min_rank(self.adj_rev(v_r), self.f_min_r);
        !nbrs.is_empty() && nbrs[0] < self.f_max_r
    }

    fn count_sources_with_step(&self, deadline: Option<Instant>) -> Result<u64, MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(0);
        }
        let mut count = 0u64;
        for u_r in self.f_min_r..self.f_max_r {
            if ((u_r - self.f_min_r) & 0x3FF) == 0 {
                check_deadline(deadline)?;
            }
            if self.has_fwd_in_t(u_r) {
                count += 1;
            }
        }
        Ok(count)
    }

    fn count_targets_with_step(&self, deadline: Option<Instant>) -> Result<u64, MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(0);
        }
        let mut count = 0u64;
        for v_r in self.t_min_r..self.t_max_r {
            if ((v_r - self.t_min_r) & 0x3FF) == 0 {
                check_deadline(deadline)?;
            }
            if self.has_rev_in_f(v_r) {
                count += 1;
            }
        }
        Ok(count)
    }

    fn for_each_source_with_step(
        &self,
        deadline: Option<Instant>,
        mut on_node: impl FnMut(u64) -> std::ops::ControlFlow<()>,
    ) -> Result<(), MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(());
        }
        for u_r in self.f_min_r..self.f_max_r {
            if ((u_r - self.f_min_r) & 0x3FF) == 0 {
                check_deadline(deadline)?;
            }
            if self.has_fwd_in_t(u_r) && on_node(self.rcsr.all_nodes[u_r as usize]).is_break() {
                break;
            }
        }
        Ok(())
    }

    fn for_each_target_with_step(
        &self,
        deadline: Option<Instant>,
        mut on_node: impl FnMut(u64) -> std::ops::ControlFlow<()>,
    ) -> Result<(), MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(());
        }
        for v_r in self.t_min_r..self.t_max_r {
            if ((v_r - self.t_min_r) & 0x3FF) == 0 {
                check_deadline(deadline)?;
            }
            if self.has_rev_in_f(v_r) && on_node(self.rcsr.all_nodes[v_r as usize]).is_break() {
                break;
            }
        }
        Ok(())
    }

    /// 1+-hop Forward BFS from `src_id`: NEVER inserts `src_r` initially.
    fn forward_bfs_from_id(
        &self,
        src_id: u64,
        deadline: Option<Instant>,
    ) -> Result<Option<VisitBitset>, MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(None);
        }
        let Some(src_r) = self.rcsr.rank_of(src_id) else {
            return Ok(None);
        };
        if !self.in_f(src_r) {
            return Ok(None);
        }
        let first_nbrs = slice_from_min_rank(self.adj_fwd(src_r), self.t_min_r);
        if first_nbrs.is_empty() || first_nbrs[0] >= self.t_max_r {
            return Ok(None);
        }

        let mut visited = VisitBitset::new(self.rcsr.num_vertices());
        let bits = visited.as_mut_slice();
        let mut frontier: Vec<u32> = Vec::new();
        let mut head = 0usize;

        for &n in first_nbrs {
            if n >= self.t_max_r {
                break;
            }
            if !test_and_set_bit(bits, n) && self.in_f(n) {
                frontier.push(n);
            }
        }

        while head < frontier.len() {
            if (head & 0xFFF) == 0 {
                check_deadline(deadline)?;
            }
            let u = frontier[head];
            head += 1;
            for &w in slice_from_min_rank(self.adj_fwd(u), self.t_min_r) {
                if w >= self.t_max_r {
                    break;
                }
                if !test_and_set_bit(bits, w) && self.in_f(w) {
                    frontier.push(w);
                }
            }
        }

        Ok(Some(visited))
    }

    /// 1+-hop Backward BFS from `dst_id`: NEVER inserts `dst_r` initially.
    fn backward_bfs_from_id(
        &self,
        dst_id: u64,
        deadline: Option<Instant>,
    ) -> Result<Option<VisitBitset>, MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(None);
        }
        let Some(dst_r) = self.rcsr.rank_of(dst_id) else {
            return Ok(None);
        };
        if !self.in_t(dst_r) {
            return Ok(None);
        }
        let first_preds = slice_from_min_rank(self.adj_rev(dst_r), self.f_min_r);
        if first_preds.is_empty() || first_preds[0] >= self.f_max_r {
            return Ok(None);
        }

        let mut visited = VisitBitset::new(self.rcsr.num_vertices());
        let bits = visited.as_mut_slice();
        let mut frontier: Vec<u32> = Vec::new();
        let mut head = 0usize;

        for &p in first_preds {
            if p >= self.f_max_r {
                break;
            }
            if !test_and_set_bit(bits, p) && self.in_t(p) {
                frontier.push(p);
            }
        }

        while head < frontier.len() {
            if (head & 0xFFF) == 0 {
                check_deadline(deadline)?;
            }
            let u = frontier[head];
            head += 1;
            for &p in slice_from_min_rank(self.adj_rev(u), self.f_min_r) {
                if p >= self.f_max_r {
                    break;
                }
                if !test_and_set_bit(bits, p) && self.in_t(p) {
                    frontier.push(p);
                }
            }
        }

        Ok(Some(visited))
    }

    /// Early-exit 1+-hop reachability check `(src_id -> dst_id)`.
    fn is_reachable_id(
        &self,
        src_id: u64,
        dst_id: u64,
        deadline: Option<Instant>,
    ) -> Result<bool, MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(false);
        }
        let (Some(src_r), Some(dst_r)) = (self.rcsr.rank_of(src_id), self.rcsr.rank_of(dst_id))
        else {
            return Ok(false);
        };
        if !self.in_f(src_r) || !self.in_t(dst_r) {
            return Ok(false);
        }
        let first_nbrs = slice_from_min_rank(self.adj_fwd(src_r), self.t_min_r);
        if first_nbrs.is_empty() || first_nbrs[0] >= self.t_max_r {
            return Ok(false);
        }

        let mut visited = VisitBitset::new(self.rcsr.num_vertices());
        let bits = visited.as_mut_slice();
        let mut frontier: Vec<u32> = Vec::new();
        let mut head = 0usize;

        for &n in first_nbrs {
            if n >= self.t_max_r {
                break;
            }
            if n == dst_r {
                return Ok(true);
            }
            if !test_and_set_bit(bits, n) && self.in_f(n) {
                frontier.push(n);
            }
        }

        while head < frontier.len() {
            if (head & 0xFFF) == 0 {
                check_deadline(deadline)?;
            }
            let u = frontier[head];
            head += 1;
            for &w in slice_from_min_rank(self.adj_fwd(u), self.t_min_r) {
                if w >= self.t_max_r {
                    break;
                }
                if w == dst_r {
                    return Ok(true);
                }
                if !test_and_set_bit(bits, w) && self.in_f(w) {
                    frontier.push(w);
                }
            }
        }

        Ok(false)
    }

    /// Reflexive single-var `(R ?x ?x)`: emits every `u` reachable from itself in >= 1 hops.
    fn for_each_reflexive(
        &self,
        deadline: Option<Instant>,
        mut on_node: impl FnMut(u64) -> std::ops::ControlFlow<()>,
    ) -> Result<(), MesoError> {
        let lo = self.f_min_r.max(self.t_min_r);
        let hi = self.f_max_r.min(self.t_max_r);
        if lo >= hi {
            return Ok(());
        }

        let v = self.rcsr.num_vertices();
        let mut visited_stamp = vec![0u32; v];
        let mut frontier: Vec<u32> = Vec::with_capacity(v.min(1024));
        let mut stamp_gen: u32 = 0;

        for u_r in lo..hi {
            if ((u_r - lo) & 0x3F) == 0 {
                check_deadline(deadline)?;
            }
            let first_nbrs = slice_from_min_rank(self.adj_fwd(u_r), self.t_min_r);
            if first_nbrs.is_empty() || first_nbrs[0] >= self.t_max_r {
                continue;
            }

            stamp_gen = stamp_gen.wrapping_add(1);
            if stamp_gen == 0 {
                visited_stamp.fill(0);
                stamp_gen = 1;
            }
            frontier.clear();
            let mut head = 0usize;
            let mut found = false;

            // NEVER stamp `u_r` initially.
            for &n in first_nbrs {
                if n >= self.t_max_r {
                    break;
                }
                if n == u_r {
                    found = true;
                    break;
                }
                if visited_stamp[n as usize] != stamp_gen {
                    visited_stamp[n as usize] = stamp_gen;
                    if self.in_f(n) {
                        frontier.push(n);
                    }
                }
            }

            while !found && head < frontier.len() {
                if (head & 0xFFF) == 0 {
                    check_deadline(deadline)?;
                }
                let cur = frontier[head];
                head += 1;
                for &w in slice_from_min_rank(self.adj_fwd(cur), self.t_min_r) {
                    if w >= self.t_max_r {
                        break;
                    }
                    if w == u_r {
                        found = true;
                        break;
                    }
                    if visited_stamp[w as usize] != stamp_gen {
                        visited_stamp[w as usize] = stamp_gen;
                        if self.in_f(w) {
                            frontier.push(w);
                        }
                    }
                }
            }

            if found && on_node(self.rcsr.all_nodes[u_r as usize]).is_break() {
                break;
            }
        }

        Ok(())
    }

    /// All-pairs 1+-hop BFS `(R ?src ?dst)` using a reusable generational `visited_stamp`.
    fn for_each_all_pairs(
        &self,
        deadline: Option<Instant>,
        mut on_pair: impl FnMut(u64, u64) -> std::ops::ControlFlow<()>,
    ) -> Result<(), MesoError> {
        if self.f_min_r >= self.f_max_r || self.t_min_r >= self.t_max_r {
            return Ok(());
        }

        let v = self.rcsr.num_vertices();
        let mut visited_stamp = vec![0u32; v];
        let mut frontier: Vec<u32> = Vec::with_capacity(v.min(1024));
        let mut stamp_gen: u32 = 0;

        for u_r in self.f_min_r..self.f_max_r {
            if ((u_r - self.f_min_r) & 0x3F) == 0 {
                check_deadline(deadline)?;
            }
            let first_nbrs = slice_from_min_rank(self.adj_fwd(u_r), self.t_min_r);
            if first_nbrs.is_empty() || first_nbrs[0] >= self.t_max_r {
                continue;
            }

            stamp_gen = stamp_gen.wrapping_add(1);
            if stamp_gen == 0 {
                visited_stamp.fill(0);
                stamp_gen = 1;
            }
            frontier.clear();
            let mut head = 0usize;
            let u_id = self.rcsr.all_nodes[u_r as usize];

            // NEVER stamp `u_r` initially.
            for &n in first_nbrs {
                if n >= self.t_max_r {
                    break;
                }
                if visited_stamp[n as usize] != stamp_gen {
                    visited_stamp[n as usize] = stamp_gen;
                    if on_pair(u_id, self.rcsr.all_nodes[n as usize]).is_break() {
                        return Ok(());
                    }
                    if self.in_f(n) {
                        frontier.push(n);
                    }
                }
            }

            while head < frontier.len() {
                if (head & 0xFFF) == 0 {
                    check_deadline(deadline)?;
                }
                let cur = frontier[head];
                head += 1;
                for &w in slice_from_min_rank(self.adj_fwd(cur), self.t_min_r) {
                    if w >= self.t_max_r {
                        break;
                    }
                    if visited_stamp[w as usize] != stamp_gen {
                        visited_stamp[w as usize] = stamp_gen;
                        if on_pair(u_id, self.rcsr.all_nodes[w as usize]).is_break() {
                            return Ok(());
                        }
                        if self.in_f(w) {
                            frontier.push(w);
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

fn cold_btree_tc_step_fwd(
    view: &WorldView,
    spec: &TransitiveClosureSpec,
    u: EntityId,
    scratch_rev: &mut Vec<EntityId>,
    out: &mut Vec<EntityId>,
) -> Result<(), MesoError> {
    out.clear();
    let (t_lo, t_hi) = spec.to_bounds;
    if spec.reverse_edge {
        view.now_fill_reverse_refs(u, spec.attr_id, scratch_rev)?;
        let start = if t_lo == 0 {
            0
        } else {
            scratch_rev.partition_point(|&id| id < t_lo)
        };
        for &w in &scratch_rev[start..] {
            if w > t_hi {
                break;
            }
            out.push(w);
        }
    } else if spec.is_many {
        for val in view.now_get_many(u, spec.attr_id)? {
            if let Value::Ref(w) = val
                && w >= t_lo
                && w <= t_hi
            {
                out.push(w);
            }
        }
    } else if let Some(Value::Ref(w)) = view.now_get_one(u, spec.attr_id)?
        && w >= t_lo
        && w <= t_hi
    {
        out.push(w);
    }
    Ok(())
}

fn cold_btree_tc_step_rev(
    view: &WorldView,
    spec: &TransitiveClosureSpec,
    v: EntityId,
    scratch_rev: &mut Vec<EntityId>,
    out: &mut Vec<EntityId>,
) -> Result<(), MesoError> {
    out.clear();
    let (f_lo, f_hi) = spec.from_bounds;
    if spec.reverse_edge {
        if spec.is_many {
            for val in view.now_get_many(v, spec.attr_id)? {
                if let Value::Ref(u) = val
                    && u >= f_lo
                    && u <= f_hi
                {
                    out.push(u);
                }
            }
        } else if let Some(Value::Ref(u)) = view.now_get_one(v, spec.attr_id)?
            && u >= f_lo
            && u <= f_hi
        {
            out.push(u);
        }
    } else {
        view.now_fill_reverse_refs(v, spec.attr_id, scratch_rev)?;
        let start = if f_lo == 0 {
            0
        } else {
            scratch_rev.partition_point(|&id| id < f_lo)
        };
        for &u in &scratch_rev[start..] {
            if u > f_hi {
                break;
            }
            out.push(u);
        }
    }
    Ok(())
}

fn cold_btree_tc_forward_bfs(
    view: &WorldView,
    spec: &TransitiveClosureSpec,
    src_id: EntityId,
    deadline: Option<Instant>,
) -> Result<Vec<EntityId>, MesoError> {
    check_deadline(deadline)?;
    let (f_lo, f_hi) = spec.from_bounds;
    let (t_lo, t_hi) = spec.to_bounds;
    if f_lo > f_hi || t_lo > t_hi || src_id < f_lo || src_id > f_hi {
        return Ok(Vec::new());
    }

    let mut scratch_rev = Vec::new();
    let mut step_nbrs = Vec::new();
    cold_btree_tc_step_fwd(view, spec, src_id, &mut scratch_rev, &mut step_nbrs)?;
    if step_nbrs.is_empty() {
        return Ok(Vec::new());
    }

    let mut visited: AHashSet<EntityId> = AHashSet::with_capacity(step_nbrs.len() * 2);
    let mut frontier: Vec<EntityId> = Vec::with_capacity(step_nbrs.len());
    for &n in &step_nbrs {
        if visited.insert(n) && n >= f_lo && n <= f_hi {
            frontier.push(n);
        }
    }

    let mut head = 0usize;
    while head < frontier.len() {
        if (head & 0x3F) == 0 {
            check_deadline(deadline)?;
        }
        let u = frontier[head];
        head += 1;
        cold_btree_tc_step_fwd(view, spec, u, &mut scratch_rev, &mut step_nbrs)?;
        for &w in &step_nbrs {
            if visited.insert(w) && w >= f_lo && w <= f_hi {
                frontier.push(w);
            }
        }
    }

    let mut out: Vec<EntityId> = visited.into_iter().collect();
    out.sort_unstable();
    Ok(out)
}

fn cold_btree_tc_backward_bfs(
    view: &WorldView,
    spec: &TransitiveClosureSpec,
    dst_id: EntityId,
    deadline: Option<Instant>,
) -> Result<Vec<EntityId>, MesoError> {
    check_deadline(deadline)?;
    let (f_lo, f_hi) = spec.from_bounds;
    let (t_lo, t_hi) = spec.to_bounds;
    if f_lo > f_hi || t_lo > t_hi || dst_id < t_lo || dst_id > t_hi {
        return Ok(Vec::new());
    }

    let mut scratch_rev = Vec::new();
    let mut step_preds = Vec::new();
    cold_btree_tc_step_rev(view, spec, dst_id, &mut scratch_rev, &mut step_preds)?;
    if step_preds.is_empty() {
        return Ok(Vec::new());
    }

    let mut visited: AHashSet<EntityId> = AHashSet::with_capacity(step_preds.len() * 2);
    let mut frontier: Vec<EntityId> = Vec::with_capacity(step_preds.len());
    for &p in &step_preds {
        if visited.insert(p) && p >= t_lo && p <= t_hi {
            frontier.push(p);
        }
    }

    let mut head = 0usize;
    while head < frontier.len() {
        if (head & 0x3F) == 0 {
            check_deadline(deadline)?;
        }
        let u = frontier[head];
        head += 1;
        cold_btree_tc_step_rev(view, spec, u, &mut scratch_rev, &mut step_preds)?;
        for &p in &step_preds {
            if visited.insert(p) && p >= t_lo && p <= t_hi {
                frontier.push(p);
            }
        }
    }

    let mut out: Vec<EntityId> = visited.into_iter().collect();
    out.sort_unstable();
    Ok(out)
}

fn cold_btree_tc_is_reachable(
    view: &WorldView,
    spec: &TransitiveClosureSpec,
    src_id: EntityId,
    dst_id: EntityId,
    deadline: Option<Instant>,
) -> Result<bool, MesoError> {
    check_deadline(deadline)?;
    let (f_lo, f_hi) = spec.from_bounds;
    let (t_lo, t_hi) = spec.to_bounds;
    if f_lo > f_hi
        || t_lo > t_hi
        || src_id < f_lo
        || src_id > f_hi
        || dst_id < t_lo
        || dst_id > t_hi
    {
        return Ok(false);
    }

    let mut scratch_rev = Vec::new();
    let mut step_nbrs = Vec::new();
    cold_btree_tc_step_fwd(view, spec, src_id, &mut scratch_rev, &mut step_nbrs)?;
    if step_nbrs.is_empty() {
        return Ok(false);
    }

    let mut visited: AHashSet<EntityId> = AHashSet::with_capacity(step_nbrs.len() * 2);
    let mut frontier: Vec<EntityId> = Vec::with_capacity(step_nbrs.len());
    for &n in &step_nbrs {
        if n == dst_id {
            return Ok(true);
        }
        if visited.insert(n) && n >= f_lo && n <= f_hi {
            frontier.push(n);
        }
    }

    let mut head = 0usize;
    while head < frontier.len() {
        if (head & 0x3F) == 0 {
            check_deadline(deadline)?;
        }
        let u = frontier[head];
        head += 1;
        cold_btree_tc_step_fwd(view, spec, u, &mut scratch_rev, &mut step_nbrs)?;
        for &w in &step_nbrs {
            if w == dst_id {
                return Ok(true);
            }
            if visited.insert(w) && w >= f_lo && w <= f_hi {
                frontier.push(w);
            }
        }
    }

    Ok(false)
}

#[derive(Clone, Copy)]
enum BoundRuleArg<'a> {
    Const(&'a Value),
    RelCol(usize),
}

enum SeededArgState {
    Unbound,
    Empty,
    Seeds(Vec<Value>),
    TooMany,
}

fn extract_binary_arg_seeds(
    arg: &Term,
    is_ref: bool,
    current_rel: &Relation,
    interner: &VarInterner,
    max_seeds: usize,
) -> SeededArgState {
    match arg {
        Term::Blank => SeededArgState::Unbound,
        Term::Variable(vname) => {
            let Some(ci) = interner
                .lookup(vname)
                .and_then(|vid| current_rel.col_index(vid))
            else {
                return SeededArgState::Unbound;
            };
            let mut seen: AHashSet<JoinScalar> =
                AHashSet::with_capacity(current_rel.rows.min(max_seeds));
            let mut seeds: Vec<Value> = Vec::with_capacity(current_rel.rows.min(max_seeds));
            for r in 0..current_rel.rows {
                let raw = &current_rel.row(r)[ci];
                let norm = if is_ref {
                    let Some(eid) = value_as_entity_id(raw) else {
                        continue;
                    };
                    Value::Ref(eid)
                } else {
                    raw.clone()
                };
                if seen.insert(JoinScalar::from_value(&norm)) {
                    if seeds.len() >= max_seeds {
                        return SeededArgState::TooMany;
                    }
                    seeds.push(norm);
                }
            }
            if seeds.is_empty() {
                SeededArgState::Empty
            } else {
                SeededArgState::Seeds(seeds)
            }
        }
        other => {
            let Some(val) = literal_term_to_value(other) else {
                return SeededArgState::Empty;
            };
            if is_ref {
                match value_as_entity_id(&val) {
                    Some(eid) => SeededArgState::Seeds(vec![Value::Ref(eid)]),
                    None => SeededArgState::Empty,
                }
            } else {
                SeededArgState::Seeds(vec![val])
            }
        }
    }
}

fn rule_def_eligible_for_demand(def: &RuleDef) -> bool {
    if clauses_contain_subquery(&def.body) {
        return false;
    }
    for i in 0..def.head.args.len() {
        if def.head.args[i + 1..].contains(&def.head.args[i]) {
            return false;
        }
    }
    let mut pos_vars = Vec::new();
    collect_positive_var_names_in_clauses(&def.body, &mut pos_vars);
    def.head.args.iter().all(|h| pos_vars.contains(h))
}

fn var_is_guaranteed_ref_in_clauses(
    var_name: &str,
    clauses: &[WhereClause],
    completed_store: &RuleStore,
    ctx: &ExecCtx<'_>,
) -> bool {
    for clause in clauses {
        match clause {
            WhereClause::DataPattern { src, e, a, v, .. } => {
                if matches!(e, Term::Variable(ev) if ev == var_name) {
                    return true;
                }
                if let (Term::Keyword(kw), Term::Variable(vv)) = (a, v)
                    && vv == var_name
                    && ctx
                        .db_env
                        .get(src.as_deref())
                        .ok()
                        .and_then(|db| {
                            db.active_schema
                                .get_id(kw)
                                .and_then(|id| db.active_schema.get_by_id(id))
                        })
                        .is_some_and(|attr| attr.value_type == ValueType::Ref)
                {
                    return true;
                }
            }
            WhereClause::RuleExpr { rule_name, args } => {
                if let Some(tbl) = completed_store.get(rule_name) {
                    match &tbl.plan {
                        RuleEvalPlan::DemandNonRecursive { ref_args, .. } => {
                            for (pos, arg) in args.iter().enumerate() {
                                if matches!(arg, Term::Variable(av) if av == var_name)
                                    && ref_args.get(pos).copied().unwrap_or(false)
                                {
                                    return true;
                                }
                            }
                        }
                        RuleEvalPlan::DemandLinearTransitive(plan) => {
                            if matches!(args.first(), Some(Term::Variable(av)) if av == var_name)
                                && plan.arg0_is_ref
                            {
                                return true;
                            }
                            if matches!(args.get(1), Some(Term::Variable(av)) if av == var_name)
                                && plan.arg1_is_ref
                            {
                                return true;
                            }
                        }
                        RuleEvalPlan::Materialized(_) => {}
                    }
                }
            }
            WhereClause::And(sub)
                if var_is_guaranteed_ref_in_clauses(var_name, sub, completed_store, ctx) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

fn infer_rule_ref_args(
    defs: &[&RuleDef],
    completed_store: &RuleStore,
    ctx: &ExecCtx<'_>,
) -> Vec<bool> {
    let Some(first) = defs.first() else {
        return Vec::new();
    };
    let arity = first.head.args.len();
    (0..arity)
        .map(|pos| {
            defs.iter().all(|def| {
                var_is_guaranteed_ref_in_clauses(
                    &def.head.args[pos],
                    &def.body,
                    completed_store,
                    ctx,
                )
            })
        })
        .collect()
}

struct AlphaVarMap<'a> {
    ids: AHashMap<&'a str, u32>,
    next_id: u32,
}

impl<'a> AlphaVarMap<'a> {
    fn with_ports(p0: &'a str, p1: &'a str) -> Self {
        let mut ids = AHashMap::with_capacity(8);
        ids.insert(p0, 0);
        ids.insert(p1, 1);
        Self { ids, next_id: 2 }
    }

    fn map_var(&mut self, name: &'a str) -> u32 {
        if let Some(&id) = self.ids.get(name) {
            id
        } else {
            let id = self.next_id;
            self.next_id += 1;
            self.ids.insert(name, id);
            id
        }
    }
}

fn terms_alpha_eq<'a>(
    lhs: &'a Term,
    rhs: &'a Term,
    map_a: &mut AlphaVarMap<'a>,
    map_b: &mut AlphaVarMap<'a>,
) -> bool {
    match (lhs, rhs) {
        (Term::Variable(va), Term::Variable(vb)) => map_a.map_var(va) == map_b.map_var(vb),
        (Term::Integer(a), Term::Integer(b)) | (Term::Timestamp(a), Term::Timestamp(b)) => a == b,
        (Term::Float(a), Term::Float(b)) => {
            canonicalize_f64(*a).to_bits() == canonicalize_f64(*b).to_bits()
        }
        (Term::String(a), Term::String(b))
        | (Term::Keyword(a), Term::Keyword(b))
        | (Term::DataSource(a), Term::DataSource(b)) => a == b,
        (Term::Boolean(a), Term::Boolean(b)) => a == b,
        (Term::Uuid(a), Term::Uuid(b)) => a == b,
        (Term::Blank, Term::Blank) => true,
        (Term::LookupRef(ka, ta), Term::LookupRef(kb, tb)) => {
            ka == kb && terms_alpha_eq(ta, tb, map_a, map_b)
        }
        (Term::Vector(va), Term::Vector(vb)) => {
            va.len() == vb.len()
                && va
                    .iter()
                    .zip(vb.iter())
                    .all(|(x, y)| terms_alpha_eq(x, y, map_a, map_b))
        }
        _ => false,
    }
}

fn opt_terms_alpha_eq<'a>(
    lhs: Option<&'a Term>,
    rhs: Option<&'a Term>,
    map_a: &mut AlphaVarMap<'a>,
    map_b: &mut AlphaVarMap<'a>,
) -> bool {
    match (lhs, rhs) {
        (None, None) => true,
        (Some(a), Some(b)) => terms_alpha_eq(a, b, map_a, map_b),
        _ => false,
    }
}

fn opt_bindings_alpha_eq<'a>(
    lhs: Option<&'a Binding>,
    rhs: Option<&'a Binding>,
    map_a: &mut AlphaVarMap<'a>,
    map_b: &mut AlphaVarMap<'a>,
) -> bool {
    match (lhs, rhs) {
        (None, None) => true,
        (Some(Binding::Scalar(a)), Some(Binding::Scalar(b)))
        | (Some(Binding::Collection(a)), Some(Binding::Collection(b))) => {
            map_a.map_var(a) == map_b.map_var(b)
        }
        (Some(Binding::Tuple(va)), Some(Binding::Tuple(vb)))
        | (Some(Binding::Relation(va)), Some(Binding::Relation(vb))) => {
            va.len() == vb.len()
                && va
                    .iter()
                    .zip(vb.iter())
                    .all(|(x, y)| map_a.map_var(x) == map_b.map_var(y))
        }
        _ => false,
    }
}

fn clauses_alpha_eq<'a>(
    lhs: &'a [WhereClause],
    rhs: &'a [WhereClause],
    map_a: &mut AlphaVarMap<'a>,
    map_b: &mut AlphaVarMap<'a>,
) -> bool {
    if lhs.len() != rhs.len() {
        return false;
    }
    for (ca, cb) in lhs.iter().zip(rhs.iter()) {
        let ok = match (ca, cb) {
            (
                WhereClause::DataPattern {
                    src: sa,
                    e: ea,
                    a: aa,
                    v: va,
                    tx: txa,
                    op: opa,
                },
                WhereClause::DataPattern {
                    src: sb,
                    e: eb,
                    a: ab,
                    v: vb,
                    tx: txb,
                    op: opb,
                },
            ) => {
                sa == sb
                    && terms_alpha_eq(ea, eb, map_a, map_b)
                    && terms_alpha_eq(aa, ab, map_a, map_b)
                    && terms_alpha_eq(va, vb, map_a, map_b)
                    && opt_terms_alpha_eq(txa.as_ref(), txb.as_ref(), map_a, map_b)
                    && opt_terms_alpha_eq(opa.as_ref(), opb.as_ref(), map_a, map_b)
            }
            (
                WhereClause::RuleExpr {
                    rule_name: ra,
                    args: aa,
                },
                WhereClause::RuleExpr {
                    rule_name: rb,
                    args: ab,
                },
            ) => {
                ra == rb
                    && aa.len() == ab.len()
                    && aa
                        .iter()
                        .zip(ab.iter())
                        .all(|(x, y)| terms_alpha_eq(x, y, map_a, map_b))
            }
            (
                WhereClause::Function {
                    fn_name: fa,
                    args: aa,
                    binding: ba,
                },
                WhereClause::Function {
                    fn_name: fb,
                    args: ab,
                    binding: bb,
                },
            ) => {
                fa == fb
                    && aa.len() == ab.len()
                    && aa
                        .iter()
                        .zip(ab.iter())
                        .all(|(x, y)| terms_alpha_eq(x, y, map_a, map_b))
                    && opt_bindings_alpha_eq(ba.as_ref(), bb.as_ref(), map_a, map_b)
            }
            (WhereClause::And(sa), WhereClause::And(sb)) => clauses_alpha_eq(sa, sb, map_a, map_b),
            (
                WhereClause::Or {
                    join_vars: jva,
                    clauses: sa,
                }
                | WhereClause::Not {
                    join_vars: jva,
                    clauses: sa,
                },
                WhereClause::Or {
                    join_vars: jvb,
                    clauses: sb,
                }
                | WhereClause::Not {
                    join_vars: jvb,
                    clauses: sb,
                },
            ) if std::mem::discriminant(ca) == std::mem::discriminant(cb) => {
                let jv_ok = match (jva, jvb) {
                    (None, None) => true,
                    (Some(va), Some(vb)) => {
                        va.len() == vb.len()
                            && va
                                .iter()
                                .zip(vb.iter())
                                .all(|(x, y)| map_a.map_var(x) == map_b.map_var(y))
                    }
                    _ => false,
                };
                jv_ok && clauses_alpha_eq(sa, sb, map_a, map_b)
            }
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn clauses_alpha_eq_with_ports(
    base_clauses: &[WhereClause],
    base_ports: (&str, &str),
    step_clauses: &[WhereClause],
    step_ports: (&str, &str),
) -> bool {
    let mut map_a = AlphaVarMap::with_ports(base_ports.0, base_ports.1);
    let mut map_b = AlphaVarMap::with_ports(step_ports.0, step_ports.1);
    clauses_alpha_eq(base_clauses, step_clauses, &mut map_a, &mut map_b)
}

fn detect_linear_transitive_rule(
    rule_name: &str,
    defs: &[&RuleDef],
    completed_store: &RuleStore,
    ctx: &ExecCtx<'_>,
) -> Option<LinearTransitivePlan> {
    if defs.len() != 2 {
        return None;
    }
    for def in defs {
        if def.head.name != rule_name
            || def.head.args.len() != 2
            || !rule_def_eligible_for_demand(def)
        {
            return None;
        }
    }

    let stratum_set: AHashSet<&str> = AHashSet::from([rule_name]);
    let c0 = count_stratum_rule_calls(&defs[0].body, &stratum_set);
    let c1 = count_stratum_rule_calls(&defs[1].body, &stratum_set);
    let (base_def, rec_def) = match (c0, c1) {
        (0, 1) => (defs[0], defs[1]),
        (1, 0) => (defs[1], defs[0]),
        _ => return None,
    };

    let top_calls = top_level_stratum_call_indices(&rec_def.body, &stratum_set);
    if top_calls.len() != 1 {
        return None;
    }
    let call_idx = top_calls[0];

    let WhereClause::RuleExpr {
        rule_name: ref call_name,
        args: ref call_args,
    } = rec_def.body[call_idx]
    else {
        return None;
    };
    if call_name != rule_name || call_args.len() != 2 {
        return None;
    }
    let (Term::Variable(ra0), Term::Variable(ra1)) = (&call_args[0], &call_args[1]) else {
        return None;
    };
    if ra0 == ra1 {
        return None;
    }

    let step_clauses: Vec<WhereClause> = rec_def
        .body
        .iter()
        .enumerate()
        .filter(|&(i, _)| i != call_idx)
        .map(|(_, c)| c.clone())
        .collect();

    let mut step_vars = Vec::new();
    collect_all_var_names_in_clauses(&step_clauses, &mut step_vars);

    let bh0 = base_def.head.args[0].as_str();
    let bh1 = base_def.head.args[1].as_str();
    let rh0 = rec_def.head.args[0].as_str();
    let rh1 = rec_def.head.args[1].as_str();

    let right_ok = ra1 == rh1
        && ra0 != rh0
        && ra0 != rh1
        && !step_vars.iter().any(|v| v == rh1)
        && clauses_alpha_eq_with_ports(&base_def.body, (bh0, bh1), &step_clauses, (rh0, ra0));

    let left_ok = !right_ok
        && ra0 == rh0
        && ra1 != rh0
        && ra1 != rh1
        && !step_vars.iter().any(|v| v == rh0)
        && clauses_alpha_eq_with_ports(&base_def.body, (bh0, bh1), &step_clauses, (ra1, rh1));

    if !right_ok && !left_ok {
        return None;
    }

    let tc_spec = if ctx.use_now_indexes {
        detect_transitive_closure_rule(rule_name, defs, |src_opt| {
            ctx.db_env
                .get(src_opt)
                .ok()
                .map(|db| db.active_schema.as_ref())
        })
    } else {
        None
    };

    let (arg0_is_ref, arg1_is_ref) = if tc_spec.is_some() {
        (true, true)
    } else {
        let base_refs = infer_rule_ref_args(std::slice::from_ref(&base_def), completed_store, ctx);
        (
            base_refs.first().copied().unwrap_or(false),
            base_refs.get(1).copied().unwrap_or(false),
        )
    };

    Some(LinearTransitivePlan {
        rule_name: rule_name.to_string(),
        base_def: (*base_def).clone(),
        all_defs: defs.iter().map(|d| (*d).clone()).collect(),
        tc_spec,
        arg0_is_ref,
        arg1_is_ref,
    })
}
