// mesodb-core/src/ast.rs

//! Datalog query, pull-pattern, and rule-set AST definitions.
//!
//! Produced by `parser` from EDN query/ruleset strings and consumed by `planner`,
//! `executor`, `pull`, and `wcoj`. All AST nodes are pure data structures with no
//! storage or schema references; attribute resolution and type coercion happen
//! during planning.

use std::borrow::Cow;

/// Atomic Datalog term appearing in `:where` patterns, function arguments, and `:default` literals.
#[derive(Debug, Clone, PartialEq)]
pub enum Term {
    Variable(String),
    Keyword(String),
    String(String),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    Timestamp(i64),
    Uuid([u8; 16]),
    Blank,
    DataSource(String),
    LookupRef(String, Box<Term>),
    Vector(Vec<Term>),
}

/// Output binding shape for function clauses and correlated subqueries.
#[derive(Debug, Clone, PartialEq)]
pub enum Binding {
    Scalar(String),
    Tuple(Vec<String>),
    Collection(String),
    Relation(Vec<String>),
}

/// Pull attribute specification with reverse-reference flag and optional `:as`, `:default`, and `:limit` modifiers.
#[derive(Debug, Clone, PartialEq)]
pub struct PullAttrSpec {
    pub ident: String,         // e.g. ":user/name" or reverse ":employee/_manager"
    pub is_reverse: bool,      // true when local name starts with '_'
    pub alias: Option<String>, // :as :alias-name / "alias"
    pub default: Option<Term>, // :default "N/A"
    pub limit: Option<usize>,  // :limit 10 (for Cardinality::Many or reverse refs)
}

impl PullAttrSpec {
    /// Returns `true` when `ident` uses reverse-reference syntax (local name after `/` starts with `_` and has `>= 2` chars).
    pub fn is_reverse_ident(ident: &str) -> bool {
        ident
            .split_once('/')
            .is_some_and(|(_, local)| local.starts_with('_') && local.len() > 1)
    }

    /// Constructs a plain `PullAttrSpec` with no modifiers, inferring `is_reverse` from `ident`.
    pub fn simple(ident: impl Into<String>) -> Self {
        let ident = ident.into();
        let is_reverse = Self::is_reverse_ident(&ident);
        Self {
            ident,
            is_reverse,
            alias: None,
            default: None,
            limit: None,
        }
    }

    /// Returns the forward attribute ident (`:ns/_attr` -> `:ns/attr`; forward idents unchanged).
    pub fn forward_ident(&self) -> Cow<'_, str> {
        if self.is_reverse
            && let Some((ns, local)) = self.ident.split_once('/')
            && let Some(stripped) = local.strip_prefix('_')
        {
            return Cow::Owned(format!("{ns}/{stripped}"));
        }
        Cow::Borrowed(&self.ident)
    }

    /// Returns the output key name (`:as` alias if provided, otherwise raw `ident`).
    pub fn output_key(&self) -> &str {
        self.alias.as_deref().unwrap_or(self.ident.as_str())
    }
}

/// Target specification for a map entry in a pull pattern (`{:attr [...]}` / `{:attr N}` / `{:attr ...}`).
#[derive(Debug, Clone, PartialEq)]
pub enum PullRecursion {
    SubPattern(PullPattern),
    Bounded(usize), // {:person/parent 3}
    Unbounded,      // {:person/parent ...}
}

/// Single entry inside a `PullPattern` vector.
#[derive(Debug, Clone, PartialEq)]
pub enum PullAttribute {
    Wildcard,
    Simple(PullAttrSpec),
    Map(PullAttrSpec, PullRecursion),
}

/// Ordered sequence of `PullAttribute` items describing the shape of a pulled entity document.
#[derive(Debug, Clone, PartialEq)]
pub struct PullPattern(pub Vec<PullAttribute>);

/// Result cardinality and container shape declared by the `:find` clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FindReturnShape {
    #[default]
    Relation,
    Scalar,
    Collection,
    Tuple,
}

/// Optional `:keys`, `:strs`, or `:syms` output column-name overrides for `FindReturnShape::Relation` queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnKeys {
    Keys(Vec<String>),
    Strs(Vec<String>),
    Syms(Vec<String>),
}

impl ReturnKeys {
    /// Returns the ordered slice of override key names regardless of variant.
    pub fn names(&self) -> &[String] {
        match self {
            ReturnKeys::Keys(v) | ReturnKeys::Strs(v) | ReturnKeys::Syms(v) => v,
        }
    }
}

/// Sort direction for an `:order-by` clause entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDir {
    Asc,
    Desc,
}

/// Single projection expression in a `:find` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum FindSpec {
    Variable(String),
    Pull(String, PullPattern),
    Aggregate {
        func: String,
        arg: String,
        param: Option<usize>,
    },
}

/// Single parameter binding declared in an `:in` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum InSpec {
    DataSource(String),
    Variable(String),
    Collection(String),
    Tuple(Vec<String>),
    Relation(Vec<String>),
}

/// Logical clause inside a `:where` block or Datalog rule body.
#[derive(Debug, Clone, PartialEq)]
pub enum WhereClause {
    DataPattern {
        src: Option<String>,
        e: Term,
        a: Term,
        v: Term,
        tx: Option<Term>,
        op: Option<Term>,
    },
    RuleExpr {
        rule_name: String,
        args: Vec<Term>,
    },
    Function {
        fn_name: String,
        args: Vec<Term>,
        binding: Option<Binding>,
    },
    And(Vec<WhereClause>),
    Or {
        join_vars: Option<Vec<String>>,
        clauses: Vec<WhereClause>,
    },
    Not {
        join_vars: Option<Vec<String>>,
        clauses: Vec<WhereClause>,
    },
    Subquery {
        query: Box<Query>,
        inputs: Vec<Term>,
        binding: Binding,
    },
}

/// Rule name and ordered head parameter variables (`(rule-name ?a ?b)`).
#[derive(Debug, Clone, PartialEq)]
pub struct RuleHead {
    pub name: String,
    pub args: Vec<String>,
}

/// Single Datalog rule definition pairing a `RuleHead` with its conjunctive body clauses.
#[derive(Debug, Clone, PartialEq)]
pub struct RuleDef {
    pub head: RuleHead,
    pub body: Vec<WhereClause>,
}

/// Collection of `RuleDef` entries defining one or more named Datalog rules.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RuleSet {
    pub rules: Vec<RuleDef>,
}

/// Complete parsed Datalog query AST including projections, inputs, clauses, ordering, pagination, and timeout.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Query {
    pub find: Vec<FindSpec>,
    pub find_shape: FindReturnShape,
    pub return_keys: Option<ReturnKeys>,
    pub with_vars: Vec<String>,
    pub in_vars: Option<Vec<InSpec>>,
    pub where_clauses: Vec<WhereClause>,
    pub order_by: Vec<(String, SortDir)>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub timeout_ms: Option<u64>,
}
