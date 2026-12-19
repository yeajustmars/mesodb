// mesodb-core/src/pull.rs

//! Recursive Datomic-style Pull engine and EDN/JSON document serializer.
//!
//! `PullEngine` materializes nested entity documents from a `WorldView` snapshot (in
//! either Now mode or point-in-time `as_of` / `as_of_tx` mode), supporting `*` wildcards,
//! `:db/isComponent` auto-expansion, reverse references (`:ns/_attr`), `:as` aliases,
//! `:default` fallbacks, `:limit` caps, bounded/unbounded recursion with cycle guards,
//! and direct serialization into an Arrow `StringArray`.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, LazyLock},
};

use ahash::{AHashMap, AHashSet};
use arrow::array::StringArray as ArrowStringArray;

use crate::{
    ast::{PullAttrSpec, PullAttribute, PullPattern, PullRecursion, Term},
    db::{OutputFormat, WorldView},
    error::MesoError,
    schema::{Attribute, Cardinality, SchemaMap, ValueType},
    temporal::{self, ScanFilter},
    types::{AttributeId, EntityId, Value, canonicalize_f64, format_decimal},
};

#[cfg(test)]
#[path = "tests/pull_tests.rs"]
mod tests;

/// Hard recursion depth ceiling (`64`) preventing unbounded traversal on deep or cyclic graphs.
pub const MAX_PULL_DEPTH: usize = 64;

#[derive(Clone, Debug, PartialEq)]
enum PullDocValue {
    Scalar(Value),
    Object(BTreeMap<String, PullDocValue>),
    Many(Vec<PullDocValue>),
}

static WILDCARD_PATTERN: LazyLock<PullPattern> =
    LazyLock::new(|| PullPattern(vec![PullAttribute::Wildcard]));

/// Per-execution entity/reverse-ref caches and cycle-detection sets (`active_path` and `(EntityId, subpattern_ptr)` ancestors).
struct PullContext {
    many_attrs: AHashSet<AttributeId>,
    entity_cache: AHashMap<EntityId, Vec<(AttributeId, Value)>>,
    reverse_cache: AHashMap<AttributeId, AHashMap<EntityId, Vec<EntityId>>>,
    active_path: AHashSet<EntityId>,
    subpattern_ancestors: HashSet<(EntityId, usize)>,
}

/// Executes Pull patterns against a `WorldView` snapshot and serializes results as EDN or JSON.
pub struct PullEngine<'a> {
    pub view: &'a WorldView,
    pub schema: &'a SchemaMap,
    pub format: &'a OutputFormat,
    pub as_of: Option<i64>,
    pub as_of_tx: Option<u64>,
}

impl<'a> PullEngine<'a> {
    /// Creates a `PullEngine` bound to a `WorldView`, active `SchemaMap`, `OutputFormat`, and optional temporal cutoffs.
    pub fn new(
        view: &'a WorldView,
        schema: &'a SchemaMap,
        format: &'a OutputFormat,
        as_of: Option<i64>,
        as_of_tx: Option<u64>,
    ) -> Self {
        Self {
            view,
            schema,
            format,
            as_of,
            as_of_tx,
        }
    }

    /// Executes `pattern` for each entity in `entity_ids` asynchronously (delegating to `execute_pull_sync`).
    #[allow(
        clippy::unused_async,
        clippy::unused_async_trait_impl,
        reason = "async signature preserved for public PullEngine::execute_pull API"
    )]
    pub async fn execute_pull(
        &self,
        entity_ids: &[u64],
        pattern: &PullPattern,
    ) -> Result<ArrowStringArray, MesoError> {
        self.execute_pull_sync(entity_ids, pattern)
    }

    /// Batch-prefetches `entity_ids`, builds deduplicated pull documents, and serializes them into an Arrow `StringArray`; rejects `OutputFormat::Tabular`.
    pub fn execute_pull_sync(
        &self,
        entity_ids: &[u64],
        pattern: &PullPattern,
    ) -> Result<ArrowStringArray, MesoError> {
        if *self.format == OutputFormat::Tabular {
            return Err(MesoError::InvalidQuery(
                "Cannot return nested 'pull' data in Tabular format.".into(),
            ));
        }

        if entity_ids.is_empty() {
            return Ok(ArrowStringArray::from(Vec::<String>::new()));
        }

        let many_attrs: AHashSet<AttributeId> = if self.is_time_travel() {
            self.view.schema.many_attribute_ids().into_iter().collect()
        } else {
            AHashSet::new()
        };

        let mut ctx = PullContext {
            many_attrs,
            entity_cache: AHashMap::new(),
            reverse_cache: AHashMap::new(),
            active_path: AHashSet::new(),
            subpattern_ancestors: HashSet::new(),
        };
        self.prefetch_entities(entity_ids, &mut ctx)?;

        let empty_budgets: AHashMap<usize, usize> = AHashMap::new();
        let mut results = Vec::with_capacity(entity_ids.len());
        let mut built_docs: AHashMap<EntityId, BTreeMap<String, PullDocValue>> =
            AHashMap::with_capacity(ctx.entity_cache.len());

        for &e in entity_ids {
            if !built_docs.contains_key(&e) {
                let doc = self.build_entity_doc(e, pattern, 0, &empty_budgets, &mut ctx)?;
                built_docs.insert(e, doc);
            }

            let doc = built_docs.get(&e).cloned().unwrap_or_default();
            let doc_val = PullDocValue::Object(doc);

            let serialized = match self.format {
                OutputFormat::Edn => {
                    let mut out = String::new();
                    Self::write_edn(&doc_val, &mut out);
                    out
                }
                OutputFormat::Json | OutputFormat::Arrow => {
                    let mut out = String::new();
                    Self::write_json(&doc_val, &mut out);
                    out
                }
                OutputFormat::Tabular => {
                    return Err(MesoError::InvalidQuery(
                        "Cannot return nested 'pull' data in Tabular format.".into(),
                    ));
                }
            };
            results.push(serialized);
        }

        Ok(ArrowStringArray::from(results))
    }

    #[inline]
    fn is_time_travel(&self) -> bool {
        self.as_of.is_some() || self.as_of_tx.is_some()
    }

    /// Populates `ctx.entity_cache` for uncached entities via Now-mode `EAVT` scans or temporal scans (batched range scan when `> 16` missing).
    fn prefetch_entities(
        &self,
        e_ids: &[EntityId],
        ctx: &mut PullContext,
    ) -> Result<(), MesoError> {
        let mut missing = Vec::new();
        let mut missing_set = AHashSet::new();
        for &e in e_ids {
            if !ctx.entity_cache.contains_key(&e) && missing_set.insert(e) {
                missing.push(e);
            }
        }

        if missing.is_empty() {
            return Ok(());
        }

        if !self.is_time_travel() {
            for e in missing {
                let pairs = self.view.now_scan_entity(e)?;
                ctx.entity_cache.insert(e, pairs);
            }
            return Ok(());
        }

        if missing.len() <= 16 {
            for e in missing {
                let filter = ScanFilter {
                    entity_id: Some(e),
                    valid_at: self.as_of,
                    as_of_tx: self.as_of_tx,
                    history: false,
                    ..Default::default()
                };
                let rows = temporal::scan_temporal(
                    &self.view.compacted_files,
                    &self.view.volatile_files,
                    &self.view.ram_batches,
                    &ctx.many_attrs,
                    &filter,
                )?;
                let pairs = rows.into_iter().map(|r| (r.a, r.v)).collect();
                ctx.entity_cache.insert(e, pairs);
            }
        } else {
            let mut min_e = u64::MAX;
            let mut max_e = 0u64;
            for &e in &missing {
                min_e = min_e.min(e);
                max_e = max_e.max(e);
                ctx.entity_cache.insert(e, Vec::new());
            }

            let filter = ScanFilter {
                entity_range: Some((min_e, max_e)),
                valid_at: self.as_of,
                as_of_tx: self.as_of_tx,
                history: false,
                ..Default::default()
            };
            let rows = temporal::scan_temporal(
                &self.view.compacted_files,
                &self.view.volatile_files,
                &self.view.ram_batches,
                &ctx.many_attrs,
                &filter,
            )?;

            for row in rows {
                if missing_set.contains(&row.e)
                    && let Some(vec) = ctx.entity_cache.get_mut(&row.e)
                {
                    vec.push((row.a, row.v));
                }
            }
        }

        Ok(())
    }

    fn resolve_reverse_attr(
        &self,
        spec: &PullAttrSpec,
    ) -> Result<Option<Arc<Attribute>>, MesoError> {
        let forward_ident = spec.forward_ident();
        let Some(attr) = self.schema.get_by_ident(forward_ident.as_ref()) else {
            return Ok(None);
        };
        if attr.value_type != ValueType::Ref {
            return Err(MesoError::InvalidQuery(format!(
                "Reverse pull attribute '{}' requires a Ref attribute, but '{}' has type {:?}",
                spec.ident, attr.ident, attr.value_type
            )));
        }
        Ok(Some(attr))
    }

    fn fetch_reverse_refs(
        &self,
        target_e: EntityId,
        forward_attr_id: AttributeId,
        ctx: &mut PullContext,
    ) -> Result<Vec<EntityId>, MesoError> {
        if !self.is_time_travel() {
            let mut sources = self.view.now_get_reverse_refs(target_e, forward_attr_id)?;
            sources.sort_unstable();
            sources.dedup();
            return Ok(sources);
        }

        if !ctx.reverse_cache.contains_key(&forward_attr_id) {
            let filter = ScanFilter {
                attr_id: Some(forward_attr_id),
                valid_at: self.as_of,
                as_of_tx: self.as_of_tx,
                history: false,
                ..Default::default()
            };
            let rows = temporal::scan_temporal(
                &self.view.compacted_files,
                &self.view.volatile_files,
                &self.view.ram_batches,
                &ctx.many_attrs,
                &filter,
            )?;

            let mut by_target: AHashMap<EntityId, Vec<EntityId>> = AHashMap::new();
            for row in rows {
                if let Value::Ref(ref_target) = row.v {
                    by_target.entry(ref_target).or_default().push(row.e);
                }
            }
            for sources in by_target.values_mut() {
                sources.sort_unstable();
                sources.dedup();
            }
            ctx.reverse_cache.insert(forward_attr_id, by_target);
        }

        Ok(ctx
            .reverse_cache
            .get(&forward_attr_id)
            .and_then(|m| m.get(&target_e))
            .cloned()
            .unwrap_or_default())
    }

    fn term_to_pull_doc(term: &Term) -> Result<PullDocValue, MesoError> {
        match term {
            Term::Boolean(b) => Ok(PullDocValue::Scalar(Value::Boolean(*b))),
            Term::Integer(i) => Ok(PullDocValue::Scalar(Value::Int64(*i))),
            Term::Float(f) => Ok(PullDocValue::Scalar(Value::Float64(*f))),
            Term::String(s) => Ok(PullDocValue::Scalar(Value::String(s.clone()))),
            Term::Keyword(k) => Ok(PullDocValue::Scalar(Value::Keyword(k.clone()))),
            Term::Timestamp(t) => Ok(PullDocValue::Scalar(Value::Timestamp(*t))),
            Term::Uuid(u) => Ok(PullDocValue::Scalar(Value::Uuid(*u))),
            Term::Vector(elems) => {
                let mut items = Vec::with_capacity(elems.len());
                for elem in elems {
                    items.push(Self::term_to_pull_doc(elem)?);
                }
                Ok(PullDocValue::Many(items))
            }
            other => Err(MesoError::InvalidQuery(format!(
                "Unsupported :default literal in pull pattern: {other:?}"
            ))),
        }
    }

    fn apply_default(
        doc: &mut BTreeMap<String, PullDocValue>,
        spec: &PullAttrSpec,
    ) -> Result<(), MesoError> {
        if let Some(ref default_term) = spec.default {
            doc.insert(
                spec.output_key().to_string(),
                Self::term_to_pull_doc(default_term)?,
            );
        }
        Ok(())
    }

    #[inline]
    fn id_stub(target_e: EntityId) -> BTreeMap<String, PullDocValue> {
        let mut stub = BTreeMap::new();
        stub.insert(
            ":db/id".to_string(),
            PullDocValue::Scalar(Value::Ref(target_e)),
        );
        stub
    }

    /// Recursively builds one entity's pull map with wildcard-first precedence, `:db/isComponent` expansion, cycle guards, and per-item recursion budgets.
    fn build_entity_doc(
        &self,
        e: EntityId,
        pattern: &PullPattern,
        depth: usize,
        budgets: &AHashMap<usize, usize>,
        ctx: &mut PullContext,
    ) -> Result<BTreeMap<String, PullDocValue>, MesoError> {
        if depth >= MAX_PULL_DEPTH {
            return Ok(BTreeMap::new());
        }

        let inserted_path = ctx.active_path.insert(e);

        let res = (|| {
            if !ctx.entity_cache.contains_key(&e) {
                self.prefetch_entities(&[e], ctx)?;
            }

            let mut requested_wildcard = false;
            let mut unaliased_explicit_forwards: AHashSet<&str> = AHashSet::new();

            for attr in &pattern.0 {
                match attr {
                    PullAttribute::Wildcard => requested_wildcard = true,
                    PullAttribute::Simple(spec) | PullAttribute::Map(spec, _) => {
                        if !spec.is_reverse && spec.alias.is_none() {
                            unaliased_explicit_forwards.insert(spec.ident.as_str());
                        }
                    }
                }
            }

            // Group entity's forward datoms by AttributeId for O(1) pattern-driven lookup
            let pairs = ctx.entity_cache.get(&e).cloned().unwrap_or_default();
            let mut grouped: AHashMap<AttributeId, Vec<Value>> = AHashMap::new();
            for (a_id, val) in pairs {
                grouped.entry(a_id).or_default().push(val);
            }

            let mut doc: BTreeMap<String, PullDocValue> = BTreeMap::new();

            // 1. Evaluate `[*]` wildcard first (explicit unaliased specs override below)
            if requested_wildcard {
                doc.insert(":db/id".to_string(), PullDocValue::Scalar(Value::Ref(e)));

                // Batch-prefetch `:db/isComponent` Ref targets before recursing
                let mut component_prefetch = Vec::new();
                if depth + 1 < MAX_PULL_DEPTH {
                    for (&a_id, raw_vals) in &grouped {
                        let Some(attr_meta) = self.schema.get_by_id(a_id) else {
                            continue;
                        };
                        if !attr_meta.is_component
                            || attr_meta.value_type != ValueType::Ref
                            || unaliased_explicit_forwards.contains(attr_meta.ident.as_str())
                        {
                            continue;
                        }
                        if attr_meta.cardinality == Cardinality::Many {
                            for val in raw_vals {
                                if let Value::Ref(target_e) = val
                                    && !ctx.active_path.contains(target_e)
                                {
                                    component_prefetch.push(*target_e);
                                }
                            }
                        } else if let Some(Value::Ref(target_e)) = raw_vals.last()
                            && !ctx.active_path.contains(target_e)
                        {
                            component_prefetch.push(*target_e);
                        }
                    }
                    if !component_prefetch.is_empty() {
                        self.prefetch_entities(&component_prefetch, ctx)?;
                    }
                }

                let empty_budgets: AHashMap<usize, usize> = AHashMap::new();

                for (&a_id, raw_vals) in &grouped {
                    let Some(attr_meta) = self.schema.get_by_id(a_id) else {
                        continue;
                    };
                    if unaliased_explicit_forwards.contains(attr_meta.ident.as_str()) {
                        continue;
                    }

                    if attr_meta.is_component && attr_meta.value_type == ValueType::Ref {
                        if attr_meta.cardinality == Cardinality::Many {
                            let mut refs = Vec::new();
                            for val in raw_vals {
                                if let Value::Ref(target_e) = val {
                                    refs.push(*target_e);
                                }
                            }
                            refs.sort_unstable();
                            refs.dedup();
                            if !refs.is_empty() {
                                let mut items = Vec::with_capacity(refs.len());
                                for target_e in refs {
                                    let sub_doc = if depth + 1 >= MAX_PULL_DEPTH
                                        || ctx.active_path.contains(&target_e)
                                    {
                                        Self::id_stub(target_e)
                                    } else {
                                        self.build_entity_doc(
                                            target_e,
                                            &WILDCARD_PATTERN,
                                            depth + 1,
                                            &empty_budgets,
                                            ctx,
                                        )?
                                    };
                                    items.push(PullDocValue::Object(sub_doc));
                                }
                                doc.insert(attr_meta.ident.clone(), PullDocValue::Many(items));
                            }
                        } else if let Some(Value::Ref(target_e)) = raw_vals.last() {
                            let sub_doc = if depth + 1 >= MAX_PULL_DEPTH
                                || ctx.active_path.contains(target_e)
                            {
                                Self::id_stub(*target_e)
                            } else {
                                self.build_entity_doc(
                                    *target_e,
                                    &WILDCARD_PATTERN,
                                    depth + 1,
                                    &empty_budgets,
                                    ctx,
                                )?
                            };
                            doc.insert(attr_meta.ident.clone(), PullDocValue::Object(sub_doc));
                        }
                        continue;
                    }

                    if attr_meta.cardinality == Cardinality::Many {
                        let mut vals = raw_vals.clone();
                        vals.sort();
                        vals.dedup();
                        let items = vals.into_iter().map(PullDocValue::Scalar).collect();
                        doc.insert(attr_meta.ident.clone(), PullDocValue::Many(items));
                    } else if let Some(val) = raw_vals.last() {
                        doc.insert(attr_meta.ident.clone(), PullDocValue::Scalar(val.clone()));
                    }
                }
            }

            // 2. Evaluate explicit pattern items in order
            for (item_idx, attr) in pattern.0.iter().enumerate() {
                match attr {
                    PullAttribute::Wildcard => {}
                    PullAttribute::Simple(spec) => {
                        if !spec.is_reverse && spec.ident == ":db/id" {
                            doc.insert(
                                spec.output_key().to_string(),
                                PullDocValue::Scalar(Value::Ref(e)),
                            );
                            continue;
                        }

                        if spec.is_reverse {
                            let Some(forward_attr) = self.resolve_reverse_attr(spec)? else {
                                Self::apply_default(&mut doc, spec)?;
                                continue;
                            };
                            let mut sources = self.fetch_reverse_refs(e, forward_attr.id, ctx)?;
                            if sources.is_empty() {
                                Self::apply_default(&mut doc, spec)?;
                                continue;
                            }
                            if let Some(lim) = spec.limit {
                                sources.truncate(lim);
                            }
                            let items = sources
                                .into_iter()
                                .map(|id| PullDocValue::Scalar(Value::Ref(id)))
                                .collect();
                            doc.insert(spec.output_key().to_string(), PullDocValue::Many(items));
                            continue;
                        }

                        let Some(attr_meta) = self.schema.get_by_ident(&spec.ident) else {
                            Self::apply_default(&mut doc, spec)?;
                            continue;
                        };
                        let Some(raw_vals) = grouped.get(&attr_meta.id) else {
                            Self::apply_default(&mut doc, spec)?;
                            continue;
                        };
                        if raw_vals.is_empty() {
                            Self::apply_default(&mut doc, spec)?;
                            continue;
                        }

                        if attr_meta.cardinality == Cardinality::Many {
                            let mut vals = raw_vals.clone();
                            vals.sort();
                            vals.dedup();
                            if let Some(lim) = spec.limit {
                                vals.truncate(lim);
                            }
                            let items = vals.into_iter().map(PullDocValue::Scalar).collect();
                            doc.insert(spec.output_key().to_string(), PullDocValue::Many(items));
                        } else if let Some(val) = raw_vals.last() {
                            doc.insert(
                                spec.output_key().to_string(),
                                PullDocValue::Scalar(val.clone()),
                            );
                        }
                    }
                    PullAttribute::Map(spec, recursion) => {
                        let (is_multi, mut target_ids) = if spec.is_reverse {
                            let Some(forward_attr) = self.resolve_reverse_attr(spec)? else {
                                Self::apply_default(&mut doc, spec)?;
                                continue;
                            };
                            (true, self.fetch_reverse_refs(e, forward_attr.id, ctx)?)
                        } else {
                            let Some(attr_meta) = self.schema.get_by_ident(&spec.ident) else {
                                Self::apply_default(&mut doc, spec)?;
                                continue;
                            };
                            let is_many = attr_meta.cardinality == Cardinality::Many;
                            let mut refs = Vec::new();
                            if let Some(raw_vals) = grouped.get(&attr_meta.id) {
                                for val in raw_vals {
                                    if let Value::Ref(target_e) = val {
                                        refs.push(*target_e);
                                    }
                                }
                            }
                            refs.sort_unstable();
                            refs.dedup();
                            (is_many, refs)
                        };

                        if target_ids.is_empty() {
                            Self::apply_default(&mut doc, spec)?;
                            continue;
                        }

                        if is_multi && let Some(lim) = spec.limit {
                            target_ids.truncate(lim);
                        }

                        let mut resolved_docs: Vec<BTreeMap<String, PullDocValue>> =
                            Vec::with_capacity(if is_multi { target_ids.len() } else { 1 });

                        match recursion {
                            PullRecursion::SubPattern(sub_pattern) => {
                                let sub_ptr = std::ptr::from_ref(sub_pattern) as usize;
                                let empty_budgets: AHashMap<usize, usize> = AHashMap::new();
                                let iter_targets: &[EntityId] = if is_multi {
                                    &target_ids
                                } else {
                                    &target_ids[..1]
                                };

                                if depth + 1 < MAX_PULL_DEPTH {
                                    let to_fetch: Vec<EntityId> = iter_targets
                                        .iter()
                                        .copied()
                                        .filter(|&tid| {
                                            !ctx.subpattern_ancestors.contains(&(tid, sub_ptr))
                                        })
                                        .collect();
                                    if !to_fetch.is_empty() {
                                        self.prefetch_entities(&to_fetch, ctx)?;
                                    }
                                }

                                for &target_e in iter_targets {
                                    let anc_key = (target_e, sub_ptr);
                                    let sub_doc = if depth + 1 >= MAX_PULL_DEPTH
                                        || !ctx.subpattern_ancestors.insert(anc_key)
                                    {
                                        BTreeMap::new()
                                    } else {
                                        let built = self.build_entity_doc(
                                            target_e,
                                            sub_pattern,
                                            depth + 1,
                                            &empty_budgets,
                                            ctx,
                                        );
                                        ctx.subpattern_ancestors.remove(&anc_key);
                                        built?
                                    };
                                    resolved_docs.push(sub_doc);
                                }
                            }
                            PullRecursion::Bounded(limit_depth) => {
                                let remaining =
                                    budgets.get(&item_idx).copied().unwrap_or(*limit_depth);
                                let iter_targets: &[EntityId] = if is_multi {
                                    &target_ids
                                } else {
                                    &target_ids[..1]
                                };

                                if remaining == 0 || depth + 1 >= MAX_PULL_DEPTH {
                                    for &target_e in iter_targets {
                                        resolved_docs.push(Self::id_stub(target_e));
                                    }
                                } else {
                                    self.prefetch_entities(iter_targets, ctx)?;
                                    let mut next_budgets = budgets.clone();
                                    next_budgets.insert(item_idx, remaining - 1);

                                    for &target_e in iter_targets {
                                        let sub_doc = self.build_entity_doc(
                                            target_e,
                                            pattern,
                                            depth + 1,
                                            &next_budgets,
                                            ctx,
                                        )?;
                                        resolved_docs.push(sub_doc);
                                    }
                                }
                            }
                            PullRecursion::Unbounded => {
                                let iter_targets: &[EntityId] = if is_multi {
                                    &target_ids
                                } else {
                                    &target_ids[..1]
                                };

                                if depth + 1 < MAX_PULL_DEPTH {
                                    let to_fetch: Vec<EntityId> = iter_targets
                                        .iter()
                                        .copied()
                                        .filter(|tid| !ctx.active_path.contains(tid))
                                        .collect();
                                    if !to_fetch.is_empty() {
                                        self.prefetch_entities(&to_fetch, ctx)?;
                                    }
                                }

                                for &target_e in iter_targets {
                                    let sub_doc = if depth + 1 >= MAX_PULL_DEPTH
                                        || ctx.active_path.contains(&target_e)
                                    {
                                        Self::id_stub(target_e)
                                    } else {
                                        self.build_entity_doc(
                                            target_e,
                                            pattern,
                                            depth + 1,
                                            budgets,
                                            ctx,
                                        )?
                                    };
                                    resolved_docs.push(sub_doc);
                                }
                            }
                        }

                        if is_multi {
                            let items = resolved_docs
                                .into_iter()
                                .map(PullDocValue::Object)
                                .collect();
                            doc.insert(spec.output_key().to_string(), PullDocValue::Many(items));
                        } else if let Some(sub_doc) = resolved_docs.into_iter().next() {
                            doc.insert(
                                spec.output_key().to_string(),
                                PullDocValue::Object(sub_doc),
                            );
                        }
                    }
                }
            }

            Ok(doc)
        })();

        if inserted_path {
            ctx.active_path.remove(&e);
        }
        res
    }

    fn write_json(val: &PullDocValue, out: &mut String) {
        match val {
            PullDocValue::Scalar(v) => Self::write_json_scalar(v, out),
            PullDocValue::Many(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    Self::write_json(item, out);
                }
                out.push(']');
            }
            PullDocValue::Object(map) => {
                out.push('{');
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    let clean_key = k.strip_prefix(':').unwrap_or(k);
                    Self::write_escaped_str(clean_key, true, out);
                    out.push(':');
                    Self::write_json(v, out);
                }
                out.push('}');
            }
        }
    }

    fn write_json_scalar(val: &Value, out: &mut String) {
        match val {
            Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Int64(i) => out.push_str(&i.to_string()),
            Value::Ref(r) => out.push_str(&r.to_string()),
            Value::Float64(f) => {
                let cf = canonicalize_f64(*f);
                if cf.is_finite()
                    && let Some(num) = serde_json::Number::from_f64(cf)
                {
                    out.push_str(&num.to_string());
                } else {
                    out.push_str("null");
                }
            }
            Value::String(s) => Self::write_escaped_str(s, true, out),
            Value::Timestamp(us) => out.push_str(&us.to_string()),
            Value::Uuid(u) => {
                out.push('"');
                Self::write_uuid_hex(u, out);
                out.push('"');
            }
            Value::Keyword(k) => Self::write_escaped_str(k, true, out),
            Value::Decimal { mantissa, scale } => {
                out.push('"');
                out.push_str(&format_decimal(*mantissa, *scale));
                out.push('"');
            }
            Value::Bytes(b) => {
                out.push('"');
                Self::write_hex_bytes(b, out);
                out.push('"');
            }
            Value::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    Self::write_json_scalar(item, out);
                }
                out.push(']');
            }
        }
    }

    fn write_edn(val: &PullDocValue, out: &mut String) {
        match val {
            PullDocValue::Scalar(v) => Self::write_edn_scalar(v, out),
            PullDocValue::Many(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(' ');
                    }
                    Self::write_edn(item, out);
                }
                out.push(']');
            }
            PullDocValue::Object(map) => {
                out.push('{');
                for (i, (k, v)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    if k.starts_with(':') {
                        out.push_str(k);
                    } else {
                        Self::write_escaped_str(k, false, out);
                    }
                    out.push(' ');
                    Self::write_edn(v, out);
                }
                out.push('}');
            }
        }
    }

    fn write_edn_scalar(val: &Value, out: &mut String) {
        match val {
            Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Int64(i) => out.push_str(&i.to_string()),
            Value::Ref(r) => out.push_str(&r.to_string()),
            Value::Float64(f) => {
                let cf = canonicalize_f64(*f);
                if cf.is_finite() {
                    let s = cf.to_string();
                    out.push_str(&s);
                    if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                        out.push_str(".0");
                    }
                } else {
                    out.push_str("nil");
                }
            }
            Value::String(s) => Self::write_escaped_str(s, false, out),
            Value::Timestamp(us) => {
                out.push_str("#inst \"");
                Self::write_rfc3339_micros(*us, out);
                out.push('"');
            }
            Value::Uuid(u) => {
                out.push_str("#uuid \"");
                Self::write_uuid_hex(u, out);
                out.push('"');
            }
            Value::Keyword(k) => {
                if k.starts_with(':') {
                    out.push_str(k);
                } else {
                    out.push(':');
                    out.push_str(k);
                }
            }
            Value::Decimal { mantissa, scale } => {
                out.push_str(&format_decimal(*mantissa, *scale));
                out.push('M');
            }
            Value::Bytes(b) => {
                out.push_str("#bytes \"");
                Self::write_hex_bytes(b, out);
                out.push('"');
            }
            Value::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(' ');
                    }
                    Self::write_edn_scalar(item, out);
                }
                out.push(']');
            }
        }
    }

    fn write_escaped_str(s: &str, json_mode: bool, out: &mut String) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        out.push('"');
        for ch in s.chars() {
            match ch {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '\u{0008}' if json_mode => out.push_str("\\b"),
                '\u{000C}' if json_mode => out.push_str("\\f"),
                c if (c as u32) < 0x20 => {
                    let v = c as u32;
                    out.push_str("\\u00");
                    out.push(HEX[((v >> 4) & 0xF) as usize] as char);
                    out.push(HEX[(v & 0xF) as usize] as char);
                }
                c => out.push(c),
            }
        }
        out.push('"');
    }

    fn write_uuid_hex(u: &[u8; 16], out: &mut String) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for (idx, &b) in u.iter().enumerate() {
            if idx == 4 || idx == 6 || idx == 8 || idx == 10 {
                out.push('-');
            }
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }

    fn write_hex_bytes(bytes: &[u8], out: &mut String) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for &b in bytes {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }

    /// Formats microsecond Unix timestamps into exact UTC RFC3339 (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
    fn write_rfc3339_micros(us: i64, out: &mut String) {
        use std::fmt::Write;

        let secs = us.div_euclid(1_000_000);
        let micros = us.rem_euclid(1_000_000);

        let days = secs.div_euclid(86_400);
        let sec_of_day = secs.rem_euclid(86_400);

        let hour = sec_of_day / 3_600;
        let min = (sec_of_day % 3_600) / 60;
        let sec = sec_of_day % 60;

        // Howard Hinnant's civil-from-days algorithm
        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = (z - era * 146_097).cast_unsigned();
        let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe.cast_signed() + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = if month <= 2 { y + 1 } else { y };

        if (0..=9999).contains(&year) {
            let _ = write!(
                out,
                "{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{micros:06}Z"
            );
        } else {
            let _ = write!(
                out,
                "{year:+05}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{micros:06}Z"
            );
        }
    }
}
