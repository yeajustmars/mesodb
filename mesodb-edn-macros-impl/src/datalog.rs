use crate::parser::{EdnAst, SpannedEdn};
use proc_macro2::Span;
use std::collections::HashSet;

pub struct QueryInfo {
    pub in_param_count: usize,
}

#[derive(PartialEq)]
enum Section {
    Find,
    In,
    Where,
}

pub fn validate_query(root: &SpannedEdn) -> syn::Result<QueryInfo> {
    let items = match &root.kind {
        EdnAst::Vector(v) => v,
        _ => {
            return Err(syn::Error::new(
                root.span,
                "Datalog query must be a top-level EDN vector `[...]`",
            ))
        }
    };

    let mut current: Option<Section> = None;
    let mut find_forms: Vec<&SpannedEdn> = Vec::new();
    let mut in_forms: Vec<&SpannedEdn> = Vec::new();
    let mut where_forms: Vec<&SpannedEdn> = Vec::new();

    for item in items {
        if let EdnAst::Keyword(kw) = &item.kind {
            match kw.as_str() {
                "find" => {
                    current = Some(Section::Find);
                    continue;
                }
                "in" => {
                    current = Some(Section::In);
                    continue;
                }
                "where" => {
                    current = Some(Section::Where);
                    continue;
                }
                _ => {}
            }
        }

        match current {
            Some(Section::Find) => find_forms.push(item),
            Some(Section::In) => in_forms.push(item),
            Some(Section::Where) => where_forms.push(item),
            None => {
                return Err(syn::Error::new(
                    item.span,
                    "Datalog query must begin with `:find`",
                ));
            }
        }
    }

    if find_forms.is_empty() {
        return Err(syn::Error::new(
            root.span,
            "Datalog query `:find` clause cannot be empty",
        ));
    }
    if where_forms.is_empty() {
        return Err(syn::Error::new(
            root.span,
            "Datalog query must contain a non-empty `:where` clause",
        ));
    }

    // Collect bound logic variables from `:in` and `:where`.
    let mut bound_vars = HashSet::new();
    let mut in_param_count = 0usize;

    for form in &in_forms {
        match &form.kind {
            EdnAst::Symbol(s) if s == "$" => {} // Implicit DB source, not a user arg
            EdnAst::Symbol(s) if s.starts_with('?') => {
                bound_vars.insert(s.as_str());
                in_param_count += 1;
            }
            _ => {
                // Supports collection/tuple bindings like `[?x ...]` in the future
                collect_logic_vars(form, &mut bound_vars);
                in_param_count += 1;
            }
        }
    }

    for form in &where_forms {
        collect_logic_vars(form, &mut bound_vars);
    }

    // Ensure every logic variable referenced in `:find` is bound.
    let mut find_vars = Vec::new();
    for form in &find_forms {
        collect_logic_vars_with_spans(form, &mut find_vars);
    }
    for (var, span) in find_vars {
        if !bound_vars.contains(var) {
            return Err(syn::Error::new(
                span,
                format!("unbound logic variable `{var}` in `:find` clause"),
            ));
        }
    }

    Ok(QueryInfo { in_param_count })
}

fn collect_logic_vars<'a>(node: &'a SpannedEdn, out: &mut HashSet<&'a str>) {
    match &node.kind {
        EdnAst::Symbol(s) if s.starts_with('?') => {
            out.insert(s.as_str());
        }
        EdnAst::Vector(xs) | EdnAst::List(xs) | EdnAst::Set(xs) => {
            for x in xs {
                collect_logic_vars(x, out);
            }
        }
        EdnAst::Map(pairs) => {
            for (k, v) in pairs {
                collect_logic_vars(k, out);
                collect_logic_vars(v, out);
            }
        }
        _ => {}
    }
}

fn collect_logic_vars_with_spans<'a>(node: &'a SpannedEdn, out: &mut Vec<(&'a str, Span)>) {
    match &node.kind {
        EdnAst::Symbol(s) if s.starts_with('?') => {
            out.push((s.as_str(), node.span));
        }
        EdnAst::Vector(xs) | EdnAst::List(xs) | EdnAst::Set(xs) => {
            for x in xs {
                collect_logic_vars_with_spans(x, out);
            }
        }
        _ => {}
    }
}
