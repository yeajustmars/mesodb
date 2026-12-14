// mesodb-core/src/ast.rs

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

#[derive(Debug, Clone, PartialEq)]
pub enum Binding {
    Scalar(String),
    Tuple(Vec<String>),
    Collection(String),
    Relation(Vec<String>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum PullAttribute {
    Wildcard,
    Simple(String),
    Map(String, PullPattern),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PullPattern(pub Vec<PullAttribute>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FindReturnShape {
    #[default]
    Relation,
    Scalar,
    Collection,
    Tuple,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnKeys {
    Keys(Vec<String>),
    Strs(Vec<String>),
    Syms(Vec<String>),
}

impl ReturnKeys {
    pub fn names(&self) -> &[String] {
        match self {
            ReturnKeys::Keys(v) | ReturnKeys::Strs(v) | ReturnKeys::Syms(v) => v,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDir {
    Asc,
    Desc,
}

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

#[derive(Debug, Clone, PartialEq)]
pub enum InSpec {
    DataSource(String),
    Variable(String),
    Collection(String),
    Tuple(Vec<String>),
    Relation(Vec<String>),
}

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

#[derive(Debug, Clone, PartialEq)]
pub struct RuleHead {
    pub name: String,
    pub args: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuleDef {
    pub head: RuleHead,
    pub body: Vec<WhereClause>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct RuleSet {
    pub rules: Vec<RuleDef>,
}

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
