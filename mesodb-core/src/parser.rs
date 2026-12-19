// mesodb-core/src/parser.rs

//! Pest-based parser for MesoDB's EDN Datalog query and rule-set grammar (`datalog.pest`).
//!
//! Converts raw Datalog strings into `ast::Query` and `ast::RuleSet` trees while
//! enforcing structural invariants (single-occurrence top-level clauses, non-negative
//! `:limit`/`:offset`/`:timeout`, positive parametric aggregate counts, and valid
//! `#inst`/`#uuid` literals) with line/column diagnostics via `MesoError::ParseError`.

use chrono::NaiveDate;
use pest::Parser;
use pest_derive::Parser;

use crate::{ast::*, error::MesoError};

#[cfg(test)]
#[path = "tests/parser_tests.rs"]
mod tests;

/// Generated Pest parser backed by `datalog.pest`.
#[derive(Parser)]
#[grammar = "datalog.pest"]
pub struct DatalogParser;

fn format_pest_error(err: &pest::error::Error<Rule>) -> MesoError {
    let (line, col) = match err.line_col {
        pest::error::LineColLocation::Pos((l, c))
        | pest::error::LineColLocation::Span((l, c), _) => (l, c),
    };
    let msg = err.variant.message();
    let snippet = err.line().trim_end_matches(['\r', '\n']);
    MesoError::ParseError(format!(
        "Syntax error at line {line}, col {col}: {msg} | near `{snippet}`"
    ))
}

fn span_parse_error(span: pest::Span<'_>, message: impl std::fmt::Display) -> MesoError {
    let (line, col) = span.start_pos().line_col();
    let snippet = span.as_str().lines().next().unwrap_or("").trim();
    MesoError::ParseError(format!(
        "Parse error at line {line}, col {col}: {message} | near `{snippet}`"
    ))
}

fn next_pair<'i>(
    iter: &mut pest::iterators::Pairs<'i, Rule>,
    span: pest::Span<'i>,
    ctx: &str,
) -> Result<pest::iterators::Pair<'i, Rule>, MesoError> {
    iter.next()
        .ok_or_else(|| span_parse_error(span, format!("Unexpected end of {ctx}")))
}

/// Parses an EDN Datalog query string into a `Query` AST.
///
/// Rejects missing `:where` clauses, duplicate modifier clauses, and out-of-range numeric modifiers.
pub fn parse_query(query_str: &str) -> Result<Query, MesoError> {
    let mut parsed =
        DatalogParser::parse(Rule::query, query_str).map_err(|e| format_pest_error(&e))?;
    let query_pair = parsed
        .next()
        .ok_or_else(|| MesoError::ParseError("Empty query input".into()))?;
    let q_span = query_pair.as_span();
    let mut inner = query_pair.into_inner();
    let body_pair = next_pair(&mut inner, q_span, "query")?;
    parse_query_body(body_pair)
}

/// Walks a `query_body` Pest node, enforcing at-most-once semantics for optional clauses and requiring `:where`.
fn parse_query_body(body_pair: pest::iterators::Pair<'_, Rule>) -> Result<Query, MesoError> {
    let body_span = body_pair.as_span();
    let mut query = Query::default();

    let mut seen_where = false;
    let mut seen_in = false;
    let mut seen_with = false;
    let mut seen_keys = false;
    let mut seen_order_by = false;
    let mut seen_limit = false;
    let mut seen_offset = false;
    let mut seen_timeout = false;

    for pair in body_pair.into_inner() {
        let span = pair.as_span();
        match pair.as_rule() {
            Rule::find_clause => {
                let mut fc_inner = pair.into_inner();
                let find_spec_pair = next_pair(&mut fc_inner, span, ":find clause")?;
                let fs_span = find_spec_pair.as_span();
                let mut fs_inner = find_spec_pair.into_inner();
                let shape_pair = next_pair(&mut fs_inner, fs_span, ":find spec")?;
                match shape_pair.as_rule() {
                    Rule::find_rel => {
                        query.find_shape = FindReturnShape::Relation;
                        for elem in shape_pair.into_inner() {
                            query.find.push(parse_find_elem(elem)?);
                        }
                    }
                    Rule::find_scalar => {
                        query.find_shape = FindReturnShape::Scalar;
                        let s_span = shape_pair.as_span();
                        let mut s_inner = shape_pair.into_inner();
                        let elem = next_pair(&mut s_inner, s_span, "scalar :find")?;
                        query.find.push(parse_find_elem(elem)?);
                    }
                    Rule::find_coll => {
                        query.find_shape = FindReturnShape::Collection;
                        let c_span = shape_pair.as_span();
                        let mut c_inner = shape_pair.into_inner();
                        let elem = next_pair(&mut c_inner, c_span, "collection :find")?;
                        query.find.push(parse_find_elem(elem)?);
                    }
                    Rule::find_tuple => {
                        query.find_shape = FindReturnShape::Tuple;
                        for elem in shape_pair.into_inner() {
                            query.find.push(parse_find_elem(elem)?);
                        }
                    }
                    other => {
                        return Err(span_parse_error(
                            span,
                            format!("Unexpected :find shape rule: {other:?}"),
                        ));
                    }
                }
            }
            Rule::keys_clause | Rule::strs_clause | Rule::syms_clause => {
                if seen_keys {
                    return Err(span_parse_error(
                        span,
                        "Duplicate return keys clause (:keys/:strs/:syms)",
                    ));
                }
                seen_keys = true;
                let rule = pair.as_rule();
                let names: Vec<String> =
                    pair.into_inner().map(|p| p.as_str().to_string()).collect();
                query.return_keys = Some(match rule {
                    Rule::keys_clause => ReturnKeys::Keys(names),
                    Rule::strs_clause => ReturnKeys::Strs(names),
                    Rule::syms_clause => ReturnKeys::Syms(names),
                    _ => unreachable!(),
                });
            }
            Rule::with_clause => {
                if seen_with {
                    return Err(span_parse_error(span, "Duplicate :with clause"));
                }
                seen_with = true;
                query.with_vars = pair.into_inner().map(|p| p.as_str().to_string()).collect();
            }
            Rule::in_clause => {
                if seen_in {
                    return Err(span_parse_error(span, "Duplicate :in clause"));
                }
                seen_in = true;
                let mut in_vars = Vec::new();
                for in_elem in pair.into_inner() {
                    let elem_span = in_elem.as_span();
                    let mut elem_inner = in_elem.into_inner();
                    let inner = next_pair(&mut elem_inner, elem_span, ":in element")?;
                    let inner_span = inner.as_span();
                    match inner.as_rule() {
                        Rule::variable => {
                            in_vars.push(InSpec::Variable(inner.as_str().to_string()));
                        }
                        Rule::data_src => {
                            in_vars.push(InSpec::DataSource(inner.as_str().to_string()));
                        }
                        Rule::in_collection => {
                            let mut c_inner = inner.into_inner();
                            let var = next_pair(&mut c_inner, inner_span, ":in collection")?
                                .as_str()
                                .to_string();
                            in_vars.push(InSpec::Collection(var));
                        }
                        Rule::in_tuple => {
                            let vars = inner.into_inner().map(|p| p.as_str().to_string()).collect();
                            in_vars.push(InSpec::Tuple(vars));
                        }
                        Rule::in_rel => {
                            let vars = inner.into_inner().map(|p| p.as_str().to_string()).collect();
                            in_vars.push(InSpec::Relation(vars));
                        }
                        other => {
                            return Err(span_parse_error(
                                inner_span,
                                format!("Unexpected :in element: {other:?}"),
                            ));
                        }
                    }
                }
                query.in_vars = Some(in_vars);
            }
            Rule::where_clause => {
                if seen_where {
                    return Err(span_parse_error(span, "Duplicate :where clause"));
                }
                seen_where = true;
                for where_elem in pair.into_inner() {
                    query.where_clauses.push(parse_where_elem(where_elem)?);
                }
            }
            Rule::order_by_clause => {
                if seen_order_by {
                    return Err(span_parse_error(span, "Duplicate :order-by clause"));
                }
                seen_order_by = true;
                let mut order_by = Vec::new();
                for item in pair.into_inner() {
                    let item_span = item.as_span();
                    let mut item_inner = item.into_inner();
                    let var = next_pair(&mut item_inner, item_span, ":order-by item")?
                        .as_str()
                        .to_string();
                    let dir = match item_inner.next() {
                        Some(d) if d.as_str() == ":desc" => SortDir::Desc,
                        _ => SortDir::Asc,
                    };
                    order_by.push((var, dir));
                }
                query.order_by = order_by;
            }
            Rule::limit_clause => {
                if seen_limit {
                    return Err(span_parse_error(span, "Duplicate :limit clause"));
                }
                seen_limit = true;
                let mut inner = pair.into_inner();
                let int_pair = next_pair(&mut inner, span, ":limit clause")?;
                let val = parse_nonneg_usize(&int_pair, ":limit")?;
                query.limit = Some(val);
            }
            Rule::offset_clause => {
                if seen_offset {
                    return Err(span_parse_error(span, "Duplicate :offset clause"));
                }
                seen_offset = true;
                let mut inner = pair.into_inner();
                let int_pair = next_pair(&mut inner, span, ":offset clause")?;
                let val = parse_nonneg_usize(&int_pair, ":offset")?;
                query.offset = Some(val);
            }
            Rule::timeout_clause => {
                if seen_timeout {
                    return Err(span_parse_error(span, "Duplicate :timeout clause"));
                }
                seen_timeout = true;
                let mut inner = pair.into_inner();
                let int_pair = next_pair(&mut inner, span, ":timeout clause")?;
                let raw = int_pair.as_str().parse::<i64>().map_err(|e| {
                    span_parse_error(int_pair.as_span(), format!("Invalid :timeout integer: {e}"))
                })?;
                if raw < 0 {
                    return Err(span_parse_error(
                        int_pair.as_span(),
                        ":timeout must be a non-negative integer",
                    ));
                }
                query.timeout_ms = Some(raw.cast_unsigned());
            }
            _ => {}
        }
    }

    if !seen_where {
        return Err(span_parse_error(
            body_span,
            "Missing required :where clause in query",
        ));
    }

    Ok(query)
}

fn parse_nonneg_usize(
    pair: &pest::iterators::Pair<'_, Rule>,
    clause_name: &str,
) -> Result<usize, MesoError> {
    let span = pair.as_span();
    let raw = pair
        .as_str()
        .parse::<i64>()
        .map_err(|e| span_parse_error(span, format!("Invalid {clause_name} integer: {e}")))?;
    if raw < 0 {
        return Err(span_parse_error(
            span,
            format!("{clause_name} must be a non-negative integer"),
        ));
    }
    usize::try_from(raw).map_err(|_| span_parse_error(span, format!("{clause_name} out of range")))
}

fn parse_find_elem(pair: pest::iterators::Pair<'_, Rule>) -> Result<FindSpec, MesoError> {
    let span = pair.as_span();
    let mut inner_iter = pair.into_inner();
    let inner = next_pair(&mut inner_iter, span, ":find element")?;
    let inner_span = inner.as_span();
    match inner.as_rule() {
        Rule::variable => Ok(FindSpec::Variable(inner.as_str().to_string())),
        Rule::pull_expr => {
            let mut pull_inner = inner.into_inner();
            let target = next_pair(&mut pull_inner, inner_span, "pull target")?
                .as_str()
                .to_string();
            let pat_pair = next_pair(&mut pull_inner, inner_span, "pull pattern")?;
            let pattern = parse_pull_pattern(pat_pair)?;
            Ok(FindSpec::Pull(target, pattern))
        }
        Rule::aggr_expr => {
            let mut aggr_inner = inner.into_inner();
            let func = next_pair(&mut aggr_inner, inner_span, "aggregate function")?
                .as_str()
                .to_string();
            let second = next_pair(&mut aggr_inner, inner_span, "aggregate argument")?;
            let (param, arg) = if second.as_rule() == Rule::integer {
                let p_span = second.as_span();
                let raw = second.as_str().parse::<i64>().map_err(|e| {
                    span_parse_error(p_span, format!("Invalid aggregate parameter: {e}"))
                })?;
                if raw <= 0 {
                    return Err(span_parse_error(
                        p_span,
                        "Parametric aggregate count must be a positive integer",
                    ));
                }
                let p = usize::try_from(raw)
                    .map_err(|_| span_parse_error(p_span, "Aggregate parameter out of range"))?;
                let var_pair = next_pair(&mut aggr_inner, inner_span, "aggregate variable")?;
                (Some(p), var_pair.as_str().to_string())
            } else {
                (None, second.as_str().to_string())
            };
            Ok(FindSpec::Aggregate { func, arg, param })
        }
        other => Err(span_parse_error(
            inner_span,
            format!("Unexpected :find element: {other:?}"),
        )),
    }
}

fn parse_pull_keyword(pair: &pest::iterators::Pair<'_, Rule>) -> Result<PullAttrSpec, MesoError> {
    let span = pair.as_span();
    let ident = pair.as_str().to_string();
    if let Some((_, local)) = ident.split_once('/')
        && local == "_"
    {
        return Err(span_parse_error(
            span,
            "Invalid reverse pull attribute: missing attribute name after '_'",
        ));
    }
    Ok(PullAttrSpec::simple(ident))
}

fn parse_pull_attr_vec(pair: pest::iterators::Pair<'_, Rule>) -> Result<PullAttrSpec, MesoError> {
    let span = pair.as_span();
    let mut inner = pair.into_inner();
    let kw_pair = next_pair(&mut inner, span, "pull attribute vector")?;
    let mut spec = parse_pull_keyword(&kw_pair)?;

    for opt_pair in inner {
        let opt_span = opt_pair.as_span();
        let mut opt_inner = opt_pair.into_inner();
        let kind_pair = next_pair(&mut opt_inner, opt_span, "pull option")?;
        let kind_span = kind_pair.as_span();
        match kind_pair.as_rule() {
            Rule::pull_opt_as => {
                if spec.alias.is_some() {
                    return Err(span_parse_error(kind_span, "Duplicate :as pull option"));
                }
                let mut as_inner = kind_pair.into_inner();
                let _kw = next_pair(&mut as_inner, kind_span, ":as option")?;
                let val_pair = next_pair(&mut as_inner, kind_span, ":as alias value")?;
                let alias = match val_pair.as_rule() {
                    Rule::keyword => val_pair.as_str().to_string(),
                    Rule::string => parse_string_pair(val_pair)?,
                    other => {
                        return Err(span_parse_error(
                            val_pair.as_span(),
                            format!("Unexpected :as alias rule: {other:?}"),
                        ));
                    }
                };
                spec.alias = Some(alias);
            }
            Rule::pull_opt_default => {
                if spec.default.is_some() {
                    return Err(span_parse_error(
                        kind_span,
                        "Duplicate :default pull option",
                    ));
                }
                let mut def_inner = kind_pair.into_inner();
                let _kw = next_pair(&mut def_inner, kind_span, ":default option")?;
                let term_pair = next_pair(&mut def_inner, kind_span, ":default value")?;
                spec.default = Some(parse_term(term_pair)?);
            }
            Rule::pull_opt_limit => {
                if spec.limit.is_some() {
                    return Err(span_parse_error(kind_span, "Duplicate :limit pull option"));
                }
                let mut lim_inner = kind_pair.into_inner();
                let _kw = next_pair(&mut lim_inner, kind_span, ":limit option")?;
                let int_pair = next_pair(&mut lim_inner, kind_span, ":limit value")?;
                spec.limit = Some(parse_nonneg_usize(&int_pair, ":limit")?);
            }
            other => {
                return Err(span_parse_error(
                    kind_span,
                    format!("Unexpected pull option rule: {other:?}"),
                ));
            }
        }
    }

    Ok(spec)
}

fn parse_pull_attr_spec(pair: pest::iterators::Pair<'_, Rule>) -> Result<PullAttrSpec, MesoError> {
    let span = pair.as_span();
    let mut iter = pair.into_inner();
    let inner = next_pair(&mut iter, span, "pull attribute spec")?;
    let inner_span = inner.as_span();
    match inner.as_rule() {
        Rule::pull_keyword => parse_pull_keyword(&inner),
        Rule::pull_attr_vec => parse_pull_attr_vec(inner),
        other => Err(span_parse_error(
            inner_span,
            format!("Unexpected pull attribute spec rule: {other:?}"),
        )),
    }
}

fn parse_pull_recursion(pair: pest::iterators::Pair<'_, Rule>) -> Result<PullRecursion, MesoError> {
    let span = pair.as_span();
    let mut iter = pair.into_inner();
    let inner = next_pair(&mut iter, span, "pull recursion")?;
    let inner_span = inner.as_span();
    match inner.as_rule() {
        Rule::pull_pattern => Ok(PullRecursion::SubPattern(parse_pull_pattern(inner)?)),
        Rule::pull_ellipsis => Ok(PullRecursion::Unbounded),
        Rule::integer => {
            let depth = parse_nonneg_usize(&inner, "pull recursion depth")?;
            Ok(PullRecursion::Bounded(depth))
        }
        other => Err(span_parse_error(
            inner_span,
            format!("Unexpected pull recursion rule: {other:?}"),
        )),
    }
}

/// Parses a pull pattern vector (`*`, attribute keywords, option vectors, and recursive maps).
fn parse_pull_pattern(pair: pest::iterators::Pair<'_, Rule>) -> Result<PullPattern, MesoError> {
    let mut attrs = Vec::new();
    for item in pair.into_inner() {
        let span = item.as_span();
        match item.as_rule() {
            Rule::pull_attr_vec => {
                attrs.push(PullAttribute::Simple(parse_pull_attr_vec(item)?));
            }
            Rule::pull_attr => {
                let mut iter = item.into_inner();
                let inner = next_pair(&mut iter, span, "pull attribute")?;
                let inner_span = inner.as_span();
                match inner.as_rule() {
                    Rule::wildcard => attrs.push(PullAttribute::Wildcard),
                    Rule::pull_keyword => {
                        attrs.push(PullAttribute::Simple(parse_pull_keyword(&inner)?));
                    }
                    Rule::pull_attr_vec => {
                        attrs.push(PullAttribute::Simple(parse_pull_attr_vec(inner)?));
                    }
                    Rule::pull_map => {
                        for entry in inner.into_inner() {
                            let entry_span = entry.as_span();
                            let mut entry_inner = entry.into_inner();
                            let spec_pair =
                                next_pair(&mut entry_inner, entry_span, "pull map key")?;
                            let spec = parse_pull_attr_spec(spec_pair)?;
                            let rec_pair =
                                next_pair(&mut entry_inner, entry_span, "pull map target")?;
                            let recursion = parse_pull_recursion(rec_pair)?;
                            attrs.push(PullAttribute::Map(spec, recursion));
                        }
                    }
                    other => {
                        return Err(span_parse_error(
                            inner_span,
                            format!("Unexpected pull attribute: {other:?}"),
                        ));
                    }
                }
            }
            other => {
                return Err(span_parse_error(
                    span,
                    format!("Unexpected pull pattern element: {other:?}"),
                ));
            }
        }
    }
    Ok(PullPattern(attrs))
}

fn unescape_datalog_str(raw: &str, span: pest::Span<'_>) -> Result<String, MesoError> {
    if !raw.contains('\\') {
        return Ok(raw.to_string());
    }
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => {
                    return Err(span_parse_error(
                        span,
                        "Unterminated escape sequence in string literal",
                    ));
                }
            }
        } else {
            out.push(c);
        }
    }
    Ok(out)
}

fn parse_string_pair(pair: pest::iterators::Pair<'_, Rule>) -> Result<String, MesoError> {
    let span = pair.as_span();
    let raw = pair.into_inner().next().map_or("", |p| p.as_str());
    unescape_datalog_str(raw, span)
}

/// Parses an `#inst` timestamp literal as RFC3339 or `YYYY-MM-DD` (UTC midnight) into epoch microseconds.
fn parse_inst_literal(raw: &str, span: pest::Span<'_>) -> Result<i64, MesoError> {
    if let Ok(micros) = crate::edn::parse_inst_rfc3339_str(raw) {
        return Ok(micros);
    }
    if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        && let Some(dt) = date.and_hms_opt(0, 0, 0)
    {
        return Ok(dt.and_utc().timestamp_micros());
    }
    Err(span_parse_error(
        span,
        format!("Invalid #inst timestamp literal '{raw}'"),
    ))
}

fn parse_term(pair: pest::iterators::Pair<'_, Rule>) -> Result<Term, MesoError> {
    let span = pair.as_span();
    let mut iter = pair.into_inner();
    let inner = next_pair(&mut iter, span, "term")?;
    let inner_span = inner.as_span();
    match inner.as_rule() {
        Rule::variable => Ok(Term::Variable(inner.as_str().to_string())),
        Rule::keyword => Ok(Term::Keyword(inner.as_str().to_string())),
        Rule::string => Ok(Term::String(parse_string_pair(inner)?)),
        Rule::integer => {
            let val = inner.as_str().parse::<i64>().map_err(|e| {
                span_parse_error(
                    inner_span,
                    format!("Invalid integer literal '{}': {e}", inner.as_str()),
                )
            })?;
            Ok(Term::Integer(val))
        }
        Rule::float => {
            let val = inner.as_str().parse::<f64>().map_err(|e| {
                span_parse_error(
                    inner_span,
                    format!("Invalid float literal '{}': {e}", inner.as_str()),
                )
            })?;
            Ok(Term::Float(val))
        }
        Rule::boolean => Ok(Term::Boolean(inner.as_str().trim() == "true")),
        Rule::inst_lit => {
            let mut inst_inner = inner.into_inner();
            let str_pair = next_pair(&mut inst_inner, inner_span, "#inst literal")?;
            let decoded = parse_string_pair(str_pair)?;
            Ok(Term::Timestamp(parse_inst_literal(&decoded, inner_span)?))
        }
        Rule::uuid_lit => {
            let mut uuid_inner = inner.into_inner();
            let str_pair = next_pair(&mut uuid_inner, inner_span, "#uuid literal")?;
            let decoded = parse_string_pair(str_pair)?;
            let bytes = crate::edn::parse_uuid_str(&decoded)
                .map_err(|msg| span_parse_error(inner_span, msg))?;
            Ok(Term::Uuid(bytes))
        }
        Rule::blank => Ok(Term::Blank),
        Rule::data_src => Ok(Term::DataSource(inner.as_str().to_string())),
        Rule::vector_lit => {
            let elems = inner
                .into_inner()
                .map(parse_term)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Term::Vector(elems))
        }
        other => Err(span_parse_error(
            inner_span,
            format!("Unexpected term rule: {other:?}"),
        )),
    }
}

fn parse_e_term(pair: pest::iterators::Pair<'_, Rule>) -> Result<Term, MesoError> {
    let span = pair.as_span();
    let mut iter = pair.into_inner();
    let inner = next_pair(&mut iter, span, "entity term")?;
    let inner_span = inner.as_span();
    match inner.as_rule() {
        Rule::lookup_ref => {
            let mut lr_inner = inner.into_inner();
            let attr = next_pair(&mut lr_inner, inner_span, "lookup ref attribute")?
                .as_str()
                .to_string();
            let val_pair = next_pair(&mut lr_inner, inner_span, "lookup ref value")?;
            let val = parse_term(val_pair)?;
            Ok(Term::LookupRef(attr, Box::new(val)))
        }
        Rule::term => parse_term(inner),
        other => Err(span_parse_error(
            inner_span,
            format!("Unexpected entity term rule: {other:?}"),
        )),
    }
}

fn parse_binding(pair: pest::iterators::Pair<'_, Rule>) -> Result<Binding, MesoError> {
    let span = pair.as_span();
    let mut iter = pair.into_inner();
    let inner = next_pair(&mut iter, span, "binding")?;
    let inner_span = inner.as_span();
    match inner.as_rule() {
        Rule::binding_scalar => {
            let mut s_inner = inner.into_inner();
            let var = next_pair(&mut s_inner, inner_span, "scalar binding")?
                .as_str()
                .to_string();
            Ok(Binding::Scalar(var))
        }
        Rule::binding_coll => {
            let mut c_inner = inner.into_inner();
            let var = next_pair(&mut c_inner, inner_span, "collection binding")?
                .as_str()
                .to_string();
            Ok(Binding::Collection(var))
        }
        Rule::binding_tuple => {
            let vars = inner.into_inner().map(|p| p.as_str().to_string()).collect();
            Ok(Binding::Tuple(vars))
        }
        Rule::binding_rel => {
            let vars = inner.into_inner().map(|p| p.as_str().to_string()).collect();
            Ok(Binding::Relation(vars))
        }
        other => Err(span_parse_error(
            inner_span,
            format!("Unexpected binding rule: {other:?}"),
        )),
    }
}

/// Parses a Datalog ruleset vector (`[[(rule ?x) ...] ...]`) into a `RuleSet`.
pub fn parse_ruleset(rules_str: &str) -> Result<RuleSet, MesoError> {
    let mut parsed =
        DatalogParser::parse(Rule::ruleset, rules_str).map_err(|e| format_pest_error(&e))?;

    let ruleset_pair = parsed
        .next()
        .ok_or_else(|| MesoError::ParseError("Empty ruleset input".into()))?;
    let mut rules = Vec::new();

    for rule_def_pair in ruleset_pair.into_inner() {
        if rule_def_pair.as_rule() == Rule::rule_def {
            let def_span = rule_def_pair.as_span();
            let mut inner = rule_def_pair.into_inner();

            let head_pair = next_pair(&mut inner, def_span, "rule head")?;
            let head_span = head_pair.as_span();
            let mut head_inner = head_pair.into_inner();
            let rule_name = next_pair(&mut head_inner, head_span, "rule name")?
                .as_str()
                .to_string();
            let args = head_inner.map(|v| v.as_str().to_string()).collect();

            let head = RuleHead {
                name: rule_name,
                args,
            };
            let mut body = Vec::new();

            for where_elem in inner {
                body.push(parse_where_elem(where_elem)?);
            }
            rules.push(RuleDef { head, body });
        }
    }

    Ok(RuleSet { rules })
}

/// Parses a single `:where` clause (data pattern, rule call, function/predicate, subquery, or `and`/`or`/`not`).
fn parse_where_elem(where_elem: pest::iterators::Pair<'_, Rule>) -> Result<WhereClause, MesoError> {
    let span = where_elem.as_span();
    let mut outer_iter = where_elem.into_inner();
    let inner = next_pair(&mut outer_iter, span, "where clause")?;
    let inner_span = inner.as_span();
    match inner.as_rule() {
        Rule::data_pattern => {
            let mut src = None;
            let mut parts = inner.into_inner().peekable();
            if let Some(first) = parts.peek()
                && first.as_rule() == Rule::db_src
                && let Some(db_pair) = parts.next()
            {
                src = Some(db_pair.as_str().to_string());
            }

            let e_pair = parts
                .next()
                .ok_or_else(|| span_parse_error(inner_span, "DataPattern missing entity term"))?;
            let e = parse_e_term(e_pair)?;

            let mut rest = Vec::with_capacity(4);
            for part in parts {
                rest.push(parse_term(part)?);
            }

            let a = rest.first().cloned().unwrap_or(Term::Blank);
            let v = rest.get(1).cloned().unwrap_or(Term::Blank);
            let tx = rest.get(2).cloned();
            let op = rest.get(3).cloned();

            Ok(WhereClause::DataPattern {
                src,
                e,
                a,
                v,
                tx,
                op,
            })
        }
        Rule::rule_expr => {
            let mut rule_inner = inner.into_inner();
            let rule_name = next_pair(&mut rule_inner, inner_span, "rule expression")?
                .as_str()
                .to_string();
            let args = rule_inner.map(parse_term).collect::<Result<Vec<_>, _>>()?;
            Ok(WhereClause::RuleExpr { rule_name, args })
        }
        Rule::fn_clause => {
            let mut fn_inner = inner.into_inner();
            let fn_expr_pair = next_pair(&mut fn_inner, inner_span, "function expression")?;
            let expr_span = fn_expr_pair.as_span();
            let mut fn_expr_inner = fn_expr_pair.into_inner();

            let fn_name = next_pair(&mut fn_expr_inner, expr_span, "function name")?
                .as_str()
                .to_string();
            let args: Vec<Term> = fn_expr_inner
                .map(parse_term)
                .collect::<Result<Vec<_>, _>>()?;
            let binding = match fn_inner.next() {
                Some(b) => Some(parse_binding(b)?),
                None => None,
            };

            Ok(WhereClause::Function {
                fn_name,
                args,
                binding,
            })
        }
        Rule::subquery_clause => {
            let mut sq_inner = inner.into_inner();
            let sq_expr = next_pair(&mut sq_inner, inner_span, "subquery expression")?;
            let expr_span = sq_expr.as_span();
            let mut expr_inner = sq_expr.into_inner();
            let q_body = next_pair(&mut expr_inner, expr_span, "subquery body")?;
            let sub_query = parse_query_body(q_body)?;
            let inputs: Vec<Term> = expr_inner.map(parse_term).collect::<Result<Vec<_>, _>>()?;
            let binding_pair = next_pair(&mut sq_inner, inner_span, "subquery binding")?;
            let binding = parse_binding(binding_pair)?;

            Ok(WhereClause::Subquery {
                query: Box::new(sub_query),
                inputs,
                binding,
            })
        }
        Rule::and_clause => {
            let mut clauses = Vec::new();
            for part in inner.into_inner() {
                clauses.push(parse_where_elem(part)?);
            }
            Ok(WhereClause::And(clauses))
        }
        Rule::or_clause | Rule::not_clause => {
            let is_or = inner.as_rule() == Rule::or_clause;
            let mut join_vars = None;
            let mut clauses = Vec::new();

            for part in inner.into_inner() {
                match part.as_rule() {
                    Rule::join_vars => {
                        let vars = part.into_inner().map(|v| v.as_str().to_string()).collect();
                        join_vars = Some(vars);
                    }
                    Rule::where_elem => {
                        clauses.push(parse_where_elem(part)?);
                    }
                    other => {
                        return Err(span_parse_error(
                            part.as_span(),
                            format!("Unexpected clause inside or/not: {other:?}"),
                        ));
                    }
                }
            }

            if is_or {
                Ok(WhereClause::Or { join_vars, clauses })
            } else {
                Ok(WhereClause::Not { join_vars, clauses })
            }
        }
        other => Err(span_parse_error(
            inner_span,
            format!("Unexpected where clause rule: {other:?}"),
        )),
    }
}
