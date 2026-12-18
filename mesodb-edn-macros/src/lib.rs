use std::collections::BTreeMap;
use std::marker::PhantomData;

pub use mesodb_edn_macros_impl::{edn, query};

/// Core EDN data representation.
#[derive(Debug, Clone, PartialEq)]
pub enum Edn {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    /// Symbols include logic variables (`?e`), `$`, operators (`>=`), etc.
    Symbol(String),
    /// Keywords stored without the leading `:` (e.g. `"user/name"`).
    Keyword(String),
    Vector(Vec<Edn>),
    List(Vec<Edn>),
    /// Stored as `Vec<(Edn, Edn)>` so arbitrary Edn values can be keys.
    Map(Vec<(Edn, Edn)>),
    Set(Vec<Edn>),
    Tagged(String, Box<Edn>),
}

/// Conversion trait used by `~{expr}` interpolation inside `edn!` and `query!`.
pub trait IntoEdn {
    fn into_edn(self) -> Edn;
}

impl IntoEdn for Edn {
    fn into_edn(self) -> Edn {
        self
    }
}

impl IntoEdn for bool {
    fn into_edn(self) -> Edn {
        Edn::Bool(self)
    }
}

impl IntoEdn for i64 {
    fn into_edn(self) -> Edn {
        Edn::Int(self)
    }
}

impl IntoEdn for i32 {
    fn into_edn(self) -> Edn {
        Edn::Int(i64::from(self))
    }
}

impl IntoEdn for f64 {
    fn into_edn(self) -> Edn {
        Edn::Float(self)
    }
}

impl IntoEdn for String {
    fn into_edn(self) -> Edn {
        Edn::Str(self)
    }
}

impl IntoEdn for &str {
    fn into_edn(self) -> Edn {
        Edn::Str(self.to_owned())
    }
}

impl<T: IntoEdn> IntoEdn for Vec<T> {
    fn into_edn(self) -> Edn {
        Edn::Vector(self.into_iter().map(IntoEdn::into_edn).collect())
    }
}

impl<T: IntoEdn> IntoEdn for Option<T> {
    fn into_edn(self) -> Edn {
        match self {
            Some(v) => v.into_edn(),
            None => Edn::Nil,
        }
    }
}

impl<K: IntoEdn, V: IntoEdn> IntoEdn for BTreeMap<K, V> {
    fn into_edn(self) -> Edn {
        Edn::Map(
            self.into_iter()
                .map(|(k, v)| (k.into_edn(), v.into_edn()))
                .collect(),
        )
    }
}

/// A compile-time validated Datalog query.
///
/// `Args` encodes the expected `:in` parameter tuple (excluding `$`),
/// allowing `db.query(&q, (...))` to enforce argument arity at compile time.
#[derive(Debug, Clone, PartialEq)]
pub struct Query<Args = ()> {
    edn: Edn,
    _args: PhantomData<fn(Args)>,
}

impl<Args> Query<Args> {
    #[doc(hidden)]
    pub fn __new_unchecked(edn: Edn) -> Self {
        Self {
            edn,
            _args: PhantomData,
        }
    }

    pub fn as_edn(&self) -> &Edn {
        &self.edn
    }

    pub fn into_edn(self) -> Edn {
        self.edn
    }
}
