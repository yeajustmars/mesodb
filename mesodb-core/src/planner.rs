// mesodb-core/src/planner.rs

use arrow::{
    array::{Array as ArrowArray, UInt64Array as ArrowUInt64Array},
    datatypes::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema},
    record_batch::RecordBatch,
};
use datafusion::{datasource::memory::MemTable as DataFusionMemTable, prelude::*};
use std::{collections::HashMap, sync::Arc, time::SystemTime};

use crate::{
    ast::{Binding, FindSpec, Query, RuleDef, RuleSet, Term, WhereClause},
    bitmap,
    db::{OutputFormat, WorldView},
    error::MesoError,
    pull::PullEngine,
    schema::ValueType,
    types::Value,
    udf,
};

type PlanPartFroms = Vec<String>;
type PlanPartWheres = Vec<String>;
type PlanPartVars = HashMap<String, String>;
type PlanParts = (PlanPartFroms, PlanPartWheres, PlanPartVars);

pub struct QueryPlanner<'a> {
    ctx: &'a SessionContext,
    view: &'a WorldView,
    table_name: &'a str,
    format: OutputFormat,
    as_of: Option<i64>,
    ruleset: Option<RuleSet>,
    inputs: &'a [crate::db::QueryInput],
}

impl<'a> QueryPlanner<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ctx: &'a SessionContext,
        view: &'a WorldView,
        table_name: &'a str,
        format: OutputFormat,
        as_of: Option<i64>,
        ruleset: Option<RuleSet>,
        inputs: &'a [crate::db::QueryInput],
    ) -> Self {
        Self {
            ctx,
            view,
            table_name,
            format,
            as_of,
            ruleset,
            inputs,
        }
    }

    fn build_logical_plan(
        &self,
        clauses: &[WhereClause],
        initial_vars: PlanPartVars,
    ) -> Result<PlanParts, MesoError> {
        let target_tx = if let Some(t) = self.as_of {
            self.view.timeline.tx_for_timestamp(t)
        } else {
            self.view.timeline.latest_tx()
        };
        let active_schema = self.view.timeline.get_schema_at(target_tx);

        let mut from_tables = Vec::new();
        let mut where_conditions = Vec::new();
        let mut var_to_column = initial_vars;
        let mut alias_counter = 0;

        let prefix = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();

        for clause in clauses {
            match clause {
                WhereClause::DataPattern { e, a, v, tx, op } => {
                    let alias = format!("t{}_{}", prefix, alias_counter);
                    from_tables.push(format!("{} AS {}", self.table_name, alias));
                    alias_counter += 1;

                    if self.format != OutputFormat::Edn {
                        where_conditions.push(format!("{}.next_from IS NULL", alias));
                    }

                    match e {
                        Term::Variable(var_name) => {
                            let col_ref = format!("{}.e", alias);
                            if let Some(existing_col) = var_to_column.get(var_name) {
                                where_conditions.push(format!("{} = {}", existing_col, col_ref));
                            } else {
                                var_to_column.insert(var_name.clone(), col_ref);
                            }
                        }
                        Term::Integer(id) => {
                            // Treat literals as pseudo-variables to enforce DataFusion HashJoins
                            let col_ref = format!("{}.e", alias);
                            let lit_key = format!("__lit_e_{}", id);
                            if let Some(existing_col) = var_to_column.get(&lit_key) {
                                where_conditions.push(format!("{} = {}", existing_col, col_ref));
                            } else {
                                var_to_column.insert(lit_key, col_ref.clone());
                            }
                            where_conditions.push(format!("{} = {}", col_ref, id));
                        }
                        _ => {}
                    }

                    let mut current_attr = None;
                    match a {
                        Term::Keyword(kw) => {
                            let attr_id = active_schema.get_id(kw).ok_or_else(|| {
                                MesoError::PlanError(format!("Unknown attribute: {}", kw))
                            })?;
                            current_attr = active_schema.get_by_id(attr_id);
                            where_conditions.push(format!("{}.a = {}", alias, attr_id));
                        }
                        Term::Variable(var_name) => {
                            let col_ref = format!("{}.a", alias);
                            if let Some(existing_col) = var_to_column.get(var_name) {
                                where_conditions.push(format!("{} = {}", existing_col, col_ref));
                            } else {
                                var_to_column.insert(var_name.clone(), col_ref);
                            }
                        }
                        _ => {}
                    }

                    match v {
                        Term::Variable(var_name) => {
                            let col_ref = if let Some(attr) = current_attr {
                                let col_type = match attr.value_type {
                                    ValueType::Boolean => "v_bool",
                                    ValueType::Int64 => "v_int",
                                    ValueType::Float64 => "v_float",
                                    ValueType::String => "v_str",
                                    ValueType::Ref => "v_ref",
                                    ValueType::Timestamp => "v_time",
                                    ValueType::Uuid => "v_uuid",
                                    ValueType::Keyword => "v_kw",
                                    ValueType::Decimal => "v_dec",
                                    ValueType::Bytes => "v_bytes",
                                };
                                format!("{}.{}", alias, col_type)
                            } else {
                                format!(
                                    "COALESCE({a}.v_str, CAST({a}.v_int AS VARCHAR), CAST({a}.v_float AS VARCHAR), CAST({a}.v_bool AS VARCHAR), CAST({a}.v_ref AS VARCHAR), CAST({a}.v_time AS VARCHAR), format_uuid({a}.v_uuid))",
                                    a = alias
                                )
                            };

                            if let Some(existing_col) = var_to_column.get(var_name) {
                                where_conditions.push(format!("{} = {}", existing_col, col_ref));
                            } else {
                                var_to_column.insert(var_name.clone(), col_ref);
                            }
                        }
                        Term::String(s) => {
                            let escaped = s.replace('\'', "''");
                            where_conditions.push(format!("{}.v_str = '{}'", alias, escaped));
                        }
                        Term::Integer(i) => {
                            where_conditions.push(format!("{}.v_int = {}", alias, i));
                        }
                        Term::Boolean(b) => {
                            where_conditions.push(format!("{}.v_bool = {}", alias, b));
                        }
                        Term::Float(f) => {
                            where_conditions.push(format!("{}.v_float = {}", alias, f));
                        }
                        _ => {}
                    }

                    // --- PHASE 3: VECTORIZED BITMAP PUSHDOWN ---
                    // Dynamically map literal value terms into their underlying struct representation
                    let val_literal = match v {
                        Term::String(s) => Some(Value::String(s.clone())),
                        Term::Integer(i) => Some(Value::Int64(*i)),
                        Term::Boolean(b) => Some(Value::Boolean(*b)),
                        Term::Float(f) => Some(Value::Float64(*f)),
                        _ => None,
                    };

                    if let (Term::Keyword(kw), Some(lit)) = (a, val_literal)
                        && let Some(a_id) = self.view.schema.get_id(kw)
                        && let Ok(Some(treemap)) = self.view.bitmap_index.get(a_id, &lit)
                    {
                        let udf_name =
                            format!("in_bitmap_{}_{:032x}", a_id, bitmap::hash_value(&lit));
                        let dirty_for_attr = Arc::new(
                            self.view
                                .dirty_entities
                                .get(&a_id)
                                .cloned()
                                .unwrap_or_default(),
                        );

                        let udf = datafusion::logical_expr::ScalarUDF::from(udf::InBitmapUDF::new(
                            treemap,
                            udf_name.clone(),
                            dirty_for_attr,
                        ));
                        self.ctx.register_udf(udf);

                        where_conditions.push(format!("{}({}.e)", udf_name, alias));
                    }

                    if let Some(tx_term) = tx {
                        match tx_term {
                            Term::Variable(var_name) => {
                                let col_ref = format!("{}.t", alias);
                                if let Some(existing_col) = var_to_column.get(var_name.as_str()) {
                                    where_conditions
                                        .push(format!("{} = {}", existing_col, col_ref));
                                } else {
                                    var_to_column.insert(var_name.clone(), col_ref);
                                }
                            }
                            Term::Integer(id) => {
                                where_conditions.push(format!("{}.t = {}", alias, id))
                            }
                            _ => {}
                        }
                    }
                    if let Some(op_term) = op {
                        match op_term {
                            Term::Variable(var_name) => {
                                let col_ref = format!("{}.op", alias);
                                if let Some(existing_col) = var_to_column.get(var_name.as_str()) {
                                    where_conditions
                                        .push(format!("{} = {}", existing_col, col_ref));
                                } else {
                                    var_to_column.insert(var_name.clone(), col_ref);
                                }
                            }
                            Term::Boolean(b) => {
                                where_conditions.push(format!("{}.op = {}", alias, b));
                            }
                            _ => {}
                        }
                    }
                }
                WhereClause::RuleExpr { rule_name, args } => {
                    let alias = format!("t{}_{}", prefix, alias_counter);
                    from_tables.insert(0, format!("{} AS {}", rule_name, alias));
                    alias_counter += 1;

                    for (i, arg) in args.iter().enumerate() {
                        match arg {
                            Term::Variable(var_name) => {
                                let col_ref = format!("{}.col{}", alias, i);
                                if let Some(existing_col) = var_to_column.get(var_name) {
                                    where_conditions
                                        .push(format!("{} = {}", existing_col, col_ref));
                                } else {
                                    var_to_column.insert(var_name.clone(), col_ref);
                                }
                            }
                            Term::Integer(val) => {
                                where_conditions.push(format!("{}.col{} = {}", alias, i, val))
                            }
                            Term::String(val) => {
                                let escaped = val.replace('\'', "''");
                                where_conditions
                                    .push(format!("{}.col{} = '{}'", alias, i, escaped));
                            }
                            _ => {}
                        }
                    }
                }
                WhereClause::Function {
                    fn_name,
                    args,
                    binding,
                } => {
                    let sql_args: Vec<String> = args
                        .iter()
                        .map(|arg| match arg {
                            Term::Variable(v) => var_to_column
                                .get(v)
                                .cloned()
                                .unwrap_or_else(|| "NULL".into()),
                            Term::Integer(i) => i.to_string(),
                            Term::Float(f) => f.to_string(),
                            Term::String(s) => format!("'{}'", s.replace('\'', "''")),
                            Term::Boolean(b) => b.to_string(),
                            _ => "NULL".into(),
                        })
                        .collect();

                    let sql_expr = match fn_name.as_str() {
                        "+" | "-" | "*" | "/" => {
                            if sql_args.len() == 2 {
                                format!("({} {} {})", sql_args[0], fn_name, sql_args[1])
                            } else {
                                "NULL".into()
                            }
                        }
                        "str" => format!("CONCAT({})", sql_args.join(", ")),
                        "<" | ">" | "<=" | ">=" | "=" | "!=" => {
                            if sql_args.len() == 2 {
                                format!("{} {} {}", sql_args[0], fn_name, sql_args[1])
                            } else {
                                "FALSE".into()
                            }
                        }
                        _ => format!("{}({})", fn_name.to_uppercase(), sql_args.join(", ")),
                    };

                    if let Some(b) = binding {
                        if let Binding::Scalar(var_name) = b {
                            var_to_column.insert(var_name.clone(), sql_expr);
                        }
                    } else {
                        where_conditions.push(sql_expr);
                    }
                }
                WhereClause::Or {
                    join_vars,
                    clauses: or_clauses,
                } => {
                    if or_clauses.is_empty() {
                        continue;
                    }

                    let alias = format!("or_{}_{}", prefix, alias_counter);
                    alias_counter += 1;

                    let mut union_branches = Vec::new();
                    let mut projected_vars: Vec<String> = join_vars.clone().unwrap_or_default();

                    for (idx, clause) in or_clauses.iter().enumerate() {
                        let (sub_froms, sub_wheres, sub_vars) =
                            self.build_logical_plan(std::slice::from_ref(clause), HashMap::new())?;

                        if join_vars.is_none() && idx == 0 {
                            for k in sub_vars.keys() {
                                if !k.starts_with("__lit") {
                                    projected_vars.push(k.clone());
                                }
                            }
                        }

                        let mut selects = Vec::new();
                        for var in &projected_vars {
                            if let Some(col) = sub_vars.get(var) {
                                selects.push(format!("{} AS \"{}\"", col, var));
                            } else if join_vars.is_some() {
                                return Err(MesoError::PlanError(format!(
                                    "or-join variable {} is unbound in branch {}",
                                    var, idx
                                )));
                            } else {
                                selects.push(format!("NULL AS \"{}\"", var));
                            }
                        }

                        let mut sub_sql = format!(
                            "SELECT {} FROM {}",
                            selects.join(", "),
                            sub_froms.join(", ")
                        );
                        if !sub_wheres.is_empty() {
                            sub_sql.push_str(" WHERE ");
                            sub_sql.push_str(&sub_wheres.join(" AND "));
                        }
                        union_branches.push(sub_sql);
                    }

                    // Use standard UNION (Distinct) to prevent exponential graph explosions
                    // from multi-matching entities across branches.
                    from_tables.push(format!("({}) AS {}", union_branches.join(" UNION "), alias));

                    for var in projected_vars {
                        let outer_col_ref = format!("{}.\"{}\"", alias, var);
                        if let Some(existing_col) = var_to_column.get(&var) {
                            where_conditions.push(format!("{} = {}", existing_col, outer_col_ref));
                        } else {
                            var_to_column.insert(var.clone(), outer_col_ref);
                        }
                    }
                }
                WhereClause::Not {
                    join_vars,
                    clauses: not_clauses,
                } => {
                    let (sub_froms, sub_wheres, sub_vars) =
                        self.build_logical_plan(not_clauses, HashMap::new())?;

                    let mut correlation_links = Vec::new();
                    if let Some(jvars) = join_vars {
                        for var in jvars {
                            let outer_col = var_to_column.get(var).ok_or_else(|| {
                                MesoError::PlanError(format!(
                                    "not-join variable {} is unbound in outer query",
                                    var
                                ))
                            })?;
                            let inner_col = sub_vars.get(var).ok_or_else(|| {
                                MesoError::PlanError(format!(
                                    "not-join variable {} is unbound in not-join body",
                                    var
                                ))
                            })?;
                            correlation_links.push(format!("{} = {}", outer_col, inner_col));
                        }
                    } else {
                        for (var, outer_col) in &var_to_column {
                            if let Some(inner_col) = sub_vars.get(var) {
                                correlation_links.push(format!("{} = {}", outer_col, inner_col));
                            }
                        }
                    }

                    let mut sub_sql = format!("SELECT 1 FROM {}", sub_froms.join(", "));
                    let mut all_sub_wheres = sub_wheres;
                    all_sub_wheres.extend(correlation_links);

                    if !all_sub_wheres.is_empty() {
                        sub_sql.push_str(" WHERE ");
                        sub_sql.push_str(&all_sub_wheres.join(" AND "));
                    }
                    where_conditions.push(format!("NOT EXISTS ({})", sub_sql));
                }
            }
        }
        Ok((from_tables, where_conditions, var_to_column))
    }

    pub async fn plan(&self, query: &Query) -> Result<DataFrame, MesoError> {
        self.ctx
            .register_udf(datafusion::logical_expr::ScalarUDF::from(
                udf::FormatUuidUDF::new(),
            ));

        let mut has_pull = false;
        let mut select_vars = Vec::new();
        let mut aggregate_vars = Vec::new();

        for find_spec in &query.find {
            match find_spec {
                FindSpec::Variable(v) => select_vars.push(v.clone()),
                FindSpec::Pull(v, _) => {
                    has_pull = true;
                    select_vars.push(v.clone());
                }
                FindSpec::Aggregate(func, v) => aggregate_vars.push((func.clone(), v.clone())),
            }
        }

        if has_pull && self.format == OutputFormat::Tabular {
            return Err(MesoError::InvalidQuery(
                "Cannot return nested 'pull' data in Tabular format.".into(),
            ));
        }

        let mut cte_blocks = Vec::new();
        if let Some(rs) = &self.ruleset {
            let mut rules_by_name: HashMap<String, Vec<&RuleDef>> = HashMap::new();
            for rule in &rs.rules {
                rules_by_name
                    .entry(rule.head.name.clone())
                    .or_default()
                    .push(rule);
            }

            for (name, mut defs) in rules_by_name {
                defs.sort_by_key(|def| {
                    def.body
                        .iter()
                        .any(|clause| matches!(clause, WhereClause::RuleExpr { .. }))
                        as u8
                });

                let mut union_selects = Vec::new();
                let mut col_count = 0;
                for def in defs {
                    col_count = def.head.args.len();
                    let (froms, wheres, var_map) =
                        self.build_logical_plan(&def.body, HashMap::new())?;
                    let mut selects = Vec::new();

                    for (i, arg) in def.head.args.iter().enumerate() {
                        if let Some(col_ref) = var_map.get(arg) {
                            selects.push(format!("{} AS col{}", col_ref, i));
                        } else {
                            return Err(MesoError::PlanError(format!(
                                "Unbound variable {} in rule {}",
                                arg, name
                            )));
                        }
                    }

                    let mut sql =
                        format!("SELECT {} FROM {}", selects.join(", "), froms.join(", "));
                    if !wheres.is_empty() {
                        sql.push_str(" WHERE ");
                        sql.push_str(&wheres.join(" AND "));
                    }
                    union_selects.push(sql);
                }
                let cols: Vec<String> = (0..col_count).map(|i| format!("col{}", i)).collect();
                cte_blocks.push(format!(
                    "{}({}) AS (\n{}\n)",
                    name,
                    cols.join(", "),
                    union_selects.join("\nUNION ALL\n")
                ));
            }
        }

        let (mut from_tables, mut where_conditions, in_var_map) = self.bind_in_clause(query)?;
        let (clause_froms, clause_wheres, var_to_column) =
            self.build_logical_plan(&query.where_clauses, in_var_map)?;
        from_tables.extend(clause_froms);
        where_conditions.extend(clause_wheres);

        let mut select_clauses = Vec::new();
        let mut group_by_clauses = Vec::new();

        for var in &select_vars {
            if let Some(col_ref) = var_to_column.get(var) {
                let clean_var = var.replace("?", "");
                select_clauses.push(format!("{} AS \"{}\"", col_ref, clean_var));
                group_by_clauses.push(col_ref.clone());
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound variable in find: {}",
                    var
                )));
            }
        }

        for (func, var) in &aggregate_vars {
            if let Some(col_ref) = var_to_column.get(var) {
                let clean_var = format!("{}_{}", func, var.replace("?", ""));
                let sql_func = func.to_uppercase();
                select_clauses.push(format!("{}({}) AS \"{}\"", sql_func, col_ref, clean_var));
            } else {
                return Err(MesoError::PlanError(format!(
                    "Unbound aggregate variable: {}",
                    var
                )));
            }
        }

        let mut final_sql = String::new();
        if !cte_blocks.is_empty() {
            final_sql.push_str("WITH RECURSIVE ");
            final_sql.push_str(&cte_blocks.join(",\n"));
            final_sql.push('\n');
        }

        final_sql.push_str(&format!(
            "SELECT {} FROM {}",
            select_clauses.join(", "),
            from_tables.join(", ")
        ));

        if !where_conditions.is_empty() {
            final_sql.push_str(" WHERE ");
            final_sql.push_str(&where_conditions.join(" AND "));
        }

        if !aggregate_vars.is_empty() && !group_by_clauses.is_empty() {
            final_sql.push_str(" GROUP BY ");
            final_sql.push_str(&group_by_clauses.join(", "));
        }

        let df = self
            .ctx
            .sql(&final_sql)
            .await
            .map_err(MesoError::DataFusion)?;

        if has_pull {
            let batches = df.clone().collect().await.map_err(MesoError::DataFusion)?;
            if batches.is_empty() {
                return Ok(df);
            }

            let mut final_batches = Vec::new();
            for batch in batches {
                let mut new_columns: Vec<Arc<dyn ArrowArray>> = Vec::new();
                let mut new_fields = Vec::new();

                for (i, find_spec) in query.find.iter().enumerate() {
                    match find_spec {
                        FindSpec::Variable(v) => {
                            let clean_var = v.replace("?", "");
                            new_columns.push(batch.column(i).clone());
                            new_fields.push(ArrowField::new(
                                clean_var,
                                batch.column(i).data_type().clone(),
                                true,
                            ));
                        }
                        FindSpec::Pull(v, pattern) => {
                            let clean_var = v.replace("?", "");
                            let e_col = batch
                                .column(i)
                                .as_any()
                                .downcast_ref::<ArrowUInt64Array>()
                                .unwrap();
                            let e_ids: Vec<u64> =
                                (0..e_col.len()).map(|idx| e_col.value(idx)).collect();

                            let target_tx = if let Some(t) = self.as_of {
                                self.view.timeline.tx_for_timestamp(t)
                            } else {
                                self.view.timeline.latest_tx()
                            };
                            let active_schema = self.view.timeline.get_schema_at(target_tx);

                            let pull_engine =
                                PullEngine::new(self.ctx, &active_schema, &self.format, self.as_of);
                            let string_arr = pull_engine.execute_pull(&e_ids, pattern).await?;

                            new_columns.push(Arc::new(string_arr));
                            new_fields.push(ArrowField::new(clean_var, ArrowDataType::Utf8, true));
                        }
                        FindSpec::Aggregate(func, v) => {
                            let clean_var = format!("{}_{}", func, v.replace("?", ""));
                            new_columns.push(batch.column(i).clone());
                            new_fields.push(ArrowField::new(
                                clean_var,
                                batch.column(i).data_type().clone(),
                                true,
                            ));
                        }
                    }
                }
                let new_schema = Arc::new(ArrowSchema::new(new_fields));
                let new_batch =
                    RecordBatch::try_new(new_schema, new_columns).map_err(MesoError::Arrow)?;
                final_batches.push(new_batch);
            }

            let mem_table =
                DataFusionMemTable::try_new(final_batches[0].schema(), vec![final_batches])
                    .unwrap();
            let temp_ctx = SessionContext::new();
            temp_ctx.register_table("pull_results", Arc::new(mem_table))?;
            temp_ctx
                .sql("SELECT * FROM pull_results")
                .await
                .map_err(MesoError::DataFusion)
        } else {
            Ok(df)
        }
    }

    fn build_input_memtable(cols: &[Vec<Value>]) -> Result<Arc<DataFusionMemTable>, MesoError> {
        let mut fields = Vec::with_capacity(cols.len());
        let mut arrays: Vec<Arc<dyn ArrowArray>> = Vec::with_capacity(cols.len());

        for (idx, col_vals) in cols.iter().enumerate() {
            let col_name = format!("col{}", idx);
            if col_vals.is_empty() {
                fields.push(ArrowField::new(&col_name, ArrowDataType::UInt64, true));
                arrays.push(Arc::new(ArrowUInt64Array::from(Vec::<u64>::new())));
                continue;
            }

            match &col_vals[0] {
                Value::Boolean(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Boolean(b) => vals.push(*b),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(&col_name, ArrowDataType::Boolean, true));
                    arrays.push(Arc::new(arrow::array::BooleanArray::from(vals)));
                }
                Value::Int64(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Int64(i) => vals.push(*i),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(&col_name, ArrowDataType::Int64, true));
                    arrays.push(Arc::new(arrow::array::Int64Array::from(vals)));
                }
                Value::Float64(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Float64(f) => vals.push(*f),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(&col_name, ArrowDataType::Float64, true));
                    arrays.push(Arc::new(arrow::array::Float64Array::from(vals)));
                }
                Value::String(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::String(s) => vals.push(s.clone()),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(&col_name, ArrowDataType::Utf8, true));
                    arrays.push(Arc::new(arrow::array::StringArray::from(vals)));
                }
                Value::Ref(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Ref(r) => vals.push(*r),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(&col_name, ArrowDataType::UInt64, true));
                    arrays.push(Arc::new(ArrowUInt64Array::from(vals)));
                }
                Value::Timestamp(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Timestamp(t) => vals.push(*t),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(
                        &col_name,
                        ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                        true,
                    ));
                    arrays.push(Arc::new(arrow::array::TimestampMicrosecondArray::from(
                        vals,
                    )));
                }
                Value::Uuid(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Uuid(u) => vals.push(*u),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(
                        &col_name,
                        ArrowDataType::FixedSizeBinary(16),
                        true,
                    ));
                    let arr = arrow::array::FixedSizeBinaryArray::try_from_iter(vals.iter())
                        .map_err(MesoError::Arrow)?;
                    arrays.push(Arc::new(arr));
                }
                Value::Keyword(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Keyword(k) => vals.push(k.clone()),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(&col_name, ArrowDataType::Utf8, true));
                    arrays.push(Arc::new(arrow::array::StringArray::from(vals)));
                }
                Value::Decimal { .. } => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Decimal { mantissa, scale } => {
                                vals.push(crate::types::encode_decimal_bytes(*mantissa, *scale));
                            }
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(
                        &col_name,
                        ArrowDataType::FixedSizeBinary(17),
                        true,
                    ));
                    let arr = arrow::array::FixedSizeBinaryArray::try_from_iter(vals.iter())
                        .map_err(MesoError::Arrow)?;
                    arrays.push(Arc::new(arr));
                }
                Value::Bytes(_) => {
                    let mut vals = Vec::with_capacity(col_vals.len());
                    for v in col_vals {
                        match v {
                            Value::Bytes(b) => vals.push(b.as_slice()),
                            _ => {
                                return Err(MesoError::InvalidQuery(
                                    "Mixed types in :in collection/relation column".into(),
                                ));
                            }
                        }
                    }
                    fields.push(ArrowField::new(&col_name, ArrowDataType::Binary, true));
                    arrays.push(Arc::new(arrow::array::BinaryArray::from_vec(vals)));
                }
            }
        }

        let schema = Arc::new(ArrowSchema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(MesoError::Arrow)?;
        let provider = DataFusionMemTable::try_new(schema, vec![vec![batch]])
            .map_err(MesoError::DataFusion)?;
        Ok(Arc::new(provider))
    }

    fn bind_in_clause(&self, query: &Query) -> Result<PlanParts, MesoError> {
        let mut from_tables = Vec::new();
        let mut where_conditions = Vec::new();
        let mut var_to_column: PlanPartVars = HashMap::new();

        let Some(in_specs) = &query.in_vars else {
            if !self.inputs.is_empty() {
                return Err(MesoError::InvalidQuery(
                    "Inputs were provided for a query without an :in clause".into(),
                ));
            }
            return Ok((from_tables, where_conditions, var_to_column));
        };

        let mut input_idx = 0usize;
        for (spec_idx, spec) in in_specs.iter().enumerate() {
            match spec {
                crate::ast::InSpec::DataSource(_) => {}
                crate::ast::InSpec::Variable(var) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery(format!("Missing scalar :in argument for {}", var))
                    })?;
                    input_idx += 1;

                    let crate::db::QueryInput::Scalar(val) = input else {
                        return Err(MesoError::InvalidQuery(format!(
                            "Expected QueryInput::Scalar for {}",
                            var
                        )));
                    };

                    let tbl_name = format!("__in_{}", spec_idx);
                    let alias = format!("in_{}", spec_idx);
                    let provider = Self::build_input_memtable(&[vec![val.clone()]])?;
                    self.ctx.register_table(&tbl_name, provider)?;
                    from_tables.push(format!("{} AS {}", tbl_name, alias));

                    let col_ref = format!("{}.col0", alias);
                    if let Some(existing) = var_to_column.get(var) {
                        where_conditions.push(format!("{} = {}", existing, col_ref));
                    } else {
                        var_to_column.insert(var.clone(), col_ref);
                    }
                }
                crate::ast::InSpec::Collection(var) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery(format!(
                            "Missing collection :in argument for [{} ...]",
                            var
                        ))
                    })?;
                    input_idx += 1;

                    let crate::db::QueryInput::Collection(vals) = input else {
                        return Err(MesoError::InvalidQuery(format!(
                            "Expected QueryInput::Collection for [{} ...]",
                            var
                        )));
                    };

                    let tbl_name = format!("__in_{}", spec_idx);
                    let alias = format!("in_{}", spec_idx);
                    let provider = Self::build_input_memtable(std::slice::from_ref(vals))?;
                    self.ctx.register_table(&tbl_name, provider)?;
                    from_tables.push(format!("{} AS {}", tbl_name, alias));

                    let col_ref = format!("{}.col0", alias);
                    if let Some(existing) = var_to_column.get(var) {
                        where_conditions.push(format!("{} = {}", existing, col_ref));
                    } else {
                        var_to_column.insert(var.clone(), col_ref);
                    }
                }
                crate::ast::InSpec::Tuple(vars) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery("Missing tuple :in argument".into())
                    })?;
                    input_idx += 1;

                    let crate::db::QueryInput::Tuple(vals) = input else {
                        return Err(MesoError::InvalidQuery("Expected QueryInput::Tuple".into()));
                    };
                    if vals.len() != vars.len() {
                        return Err(MesoError::InvalidQuery(format!(
                            "Tuple :in arity mismatch: expected {}, got {}",
                            vars.len(),
                            vals.len()
                        )));
                    }

                    let cols: Vec<Vec<Value>> = vals.iter().map(|v| vec![v.clone()]).collect();
                    let tbl_name = format!("__in_{}", spec_idx);
                    let alias = format!("in_{}", spec_idx);
                    let provider = Self::build_input_memtable(&cols)?;
                    self.ctx.register_table(&tbl_name, provider)?;
                    from_tables.push(format!("{} AS {}", tbl_name, alias));

                    for (col_i, var) in vars.iter().enumerate() {
                        let col_ref = format!("{}.col{}", alias, col_i);
                        if let Some(existing) = var_to_column.get(var) {
                            where_conditions.push(format!("{} = {}", existing, col_ref));
                        } else {
                            var_to_column.insert(var.clone(), col_ref);
                        }
                    }
                }
                crate::ast::InSpec::Relation(vars) => {
                    let input = self.inputs.get(input_idx).ok_or_else(|| {
                        MesoError::InvalidQuery("Missing relation :in argument".into())
                    })?;
                    input_idx += 1;

                    let crate::db::QueryInput::Relation(rows) = input else {
                        return Err(MesoError::InvalidQuery(
                            "Expected QueryInput::Relation".into(),
                        ));
                    };

                    let mut cols = vec![Vec::with_capacity(rows.len()); vars.len()];
                    for row in rows {
                        if row.len() != vars.len() {
                            return Err(MesoError::InvalidQuery(format!(
                                "Relation :in row arity mismatch: expected {}, got {}",
                                vars.len(),
                                row.len()
                            )));
                        }
                        for (col_i, val) in row.iter().enumerate() {
                            cols[col_i].push(val.clone());
                        }
                    }

                    let tbl_name = format!("__in_{}", spec_idx);
                    let alias = format!("in_{}", spec_idx);
                    let provider = Self::build_input_memtable(&cols)?;
                    self.ctx.register_table(&tbl_name, provider)?;
                    from_tables.push(format!("{} AS {}", tbl_name, alias));

                    for (col_i, var) in vars.iter().enumerate() {
                        let col_ref = format!("{}.col{}", alias, col_i);
                        if let Some(existing) = var_to_column.get(var) {
                            where_conditions.push(format!("{} = {}", existing, col_ref));
                        } else {
                            var_to_column.insert(var.clone(), col_ref);
                        }
                    }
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

        Ok((from_tables, where_conditions, var_to_column))
    }
}
