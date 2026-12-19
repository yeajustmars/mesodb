// mesodb-edn-macros/src/lib.rs

//! Runtime EDN AST types and compile-time `edn!` / `query!` macros for `MesoDB`.
//!
//! Provides the [`Edn`] data model, the [`IntoEdn`] interpolation trait, and the
//! compile-time validated [`Query`] wrapper used alongside the `edn!` and `query!`
//! procedural macros.

use std::{collections::BTreeMap, marker::PhantomData};

pub use mesodb_edn_macros_impl::{edn, query};

/// Core Extensible Data Notation (EDN) runtime value representation.
#[derive(Debug, Clone, PartialEq)]
pub enum Edn {
    /// EDN `nil`.
    Nil,
    /// Boolean literal (`true` or `false`).
    Bool(bool),
    /// Signed 64-bit integer.
    Int(i64),
    /// IEEE 754 64-bit floating-point number.
    Float(f64),
    /// UTF-8 string literal.
    Str(String),
    /// EDN symbol, including logic variables (`?e`), database sources (`$`), and operators (`>=`).
    Symbol(String),
    /// EDN keyword stored without the leading `:` (e.g., `"user/name"`).
    Keyword(String),
    /// Ordered EDN vector (`[...]`).
    Vector(Vec<Edn>),
    /// Ordered EDN list (`(...)`).
    List(Vec<Edn>),
    /// EDN map stored as `Vec<(Edn, Edn)>` so arbitrary [`Edn`] values may serve as keys.
    Map(Vec<(Edn, Edn)>),
    /// EDN set (`#{...}`).
    Set(Vec<Edn>),
    /// Tagged literal (`#tag value`), storing the tag name and inner [`Edn`] payload.
    Tagged(String, Box<Edn>),
}

/// Conversion trait used by `~{expr}` interpolation inside `edn!` and `query!`.
///
/// # Examples
///
/// ```
/// use mesodb_edn_macros::{Edn, IntoEdn};
///
/// assert_eq!(42i32.into_edn(), Edn::Int(42));
/// assert_eq!(Some("Alice").into_edn(), Edn::Str("Alice".to_string()));
/// assert_eq!(None::<i64>.into_edn(), Edn::Nil);
/// ```
pub trait IntoEdn {
    /// Converts `self` into an [`Edn`] value.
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

/// A compile-time validated Datalog query produced by `query!`.
///
/// `Args` encodes the expected `:in` parameter tuple (excluding `$`),
/// allowing query APIs to enforce argument arity at compile time.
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

    /// Borrows the underlying [`Edn`] representation of this query.
    pub fn as_edn(&self) -> &Edn {
        &self.edn
    }

    /// Consumes this query and returns its underlying [`Edn`] representation.
    pub fn into_edn(self) -> Edn {
        self.edn
    }
}
