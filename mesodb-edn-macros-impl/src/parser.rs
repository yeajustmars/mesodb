use proc_macro2::{Delimiter, Punct, Spacing, Span, TokenStream, TokenTree};
use quote::quote;
use std::iter::Peekable;

#[derive(Debug)]
pub struct SpannedEdn {
    pub span: Span,
    pub kind: EdnAst,
}

#[derive(Debug)]
pub enum EdnAst {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Symbol(String),
    Keyword(String),
    Vector(Vec<SpannedEdn>),
    List(Vec<SpannedEdn>),
    Map(Vec<(SpannedEdn, SpannedEdn)>),
    Set(Vec<SpannedEdn>),
    Tagged(String, Box<SpannedEdn>),
    /// Arbitrary Rust expression spliced via `~{expr}`.
    RustExpr(syn::Expr),
}

type StreamIter = Peekable<proc_macro2::token_stream::IntoIter>;

pub fn parse_edn(input: TokenStream) -> syn::Result<SpannedEdn> {
    let mut iter = input.into_iter().peekable();
    let node = parse_value(&mut iter)?;
    if let Some(extra) = iter.next() {
        return Err(syn::Error::new(
            extra.span(),
            "unexpected trailing token in EDN literal",
        ));
    }
    Ok(node)
}

fn parse_all(input: TokenStream) -> syn::Result<Vec<SpannedEdn>> {
    let mut iter = input.into_iter().peekable();
    let mut items = Vec::new();
    while iter.peek().is_some() {
        items.push(parse_value(&mut iter)?);
    }
    Ok(items)
}

fn parse_value(iter: &mut StreamIter) -> syn::Result<SpannedEdn> {
    // Skip optional EDN commas (treated as whitespace in EDN).
    while matches!(iter.peek(), Some(TokenTree::Punct(p)) if p.as_char() == ',') {
        iter.next();
    }

    let tt = iter
        .next()
        .ok_or_else(|| syn::Error::new(Span::call_site(), "unexpected end of EDN input"))?;
    let span = tt.span();

    match tt {
        TokenTree::Group(g) => match g.delimiter() {
            Delimiter::Bracket => Ok(SpannedEdn {
                span,
                kind: EdnAst::Vector(parse_all(g.stream())?),
            }),
            Delimiter::Parenthesis => Ok(SpannedEdn {
                span,
                kind: EdnAst::List(parse_all(g.stream())?),
            }),
            Delimiter::Brace => {
                let items = parse_all(g.stream())?;
                if items.len() % 2 != 0 {
                    return Err(syn::Error::new(
                        span,
                        "EDN map literal must contain an even number of forms",
                    ));
                }
                let mut pairs = Vec::with_capacity(items.len() / 2);
                let mut it = items.into_iter();
                while let (Some(k), Some(v)) = (it.next(), it.next()) {
                    pairs.push((k, v));
                }
                Ok(SpannedEdn {
                    span,
                    kind: EdnAst::Map(pairs),
                })
            }
            Delimiter::None => parse_edn(g.stream()),
        },

        TokenTree::Literal(lit) => parse_literal(lit, span),

        TokenTree::Ident(ident) => {
            let name = read_compound_ident(ident.to_string(), iter);
            let kind = match name.as_str() {
                "nil" => EdnAst::Nil,
                "true" => EdnAst::Bool(true),
                "false" => EdnAst::Bool(false),
                _ => EdnAst::Symbol(name),
            };
            Ok(SpannedEdn { span, kind })
        }

        TokenTree::Punct(p) => parse_punct(p, iter),
    }
}

fn parse_punct(p: Punct, iter: &mut StreamIter) -> syn::Result<SpannedEdn> {
    let span = p.span();
    match p.as_char() {
        // Interpolation: ~{rust_expr}
        '~' => match iter.next() {
            Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => {
                let expr: syn::Expr = syn::parse2(g.stream())?;
                Ok(SpannedEdn {
                    span,
                    kind: EdnAst::RustExpr(expr),
                })
            }
            other => Err(syn::Error::new(
                other.map_or(span, |t| t.span()),
                "expected `{ ... }` after `~` for Rust expression interpolation",
            )),
        },

        // Keyword: :foo, :user/first-name
        ':' => {
            let name = read_symbol_or_keyword_body(iter, span)?;
            Ok(SpannedEdn {
                span,
                kind: EdnAst::Keyword(name),
            })
        }

        // Set `#{...}` or Tagged literal `#inst "..."`
        '#' => match iter.next() {
            Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => Ok(SpannedEdn {
                span,
                kind: EdnAst::Set(parse_all(g.stream())?),
            }),
            Some(TokenTree::Ident(tag)) => {
                let tag_name = read_compound_ident(tag.to_string(), iter);
                let val = parse_value(iter)?;
                Ok(SpannedEdn {
                    span,
                    kind: EdnAst::Tagged(tag_name, Box::new(val)),
                })
            }
            other => Err(syn::Error::new(
                other.map_or(span, |t| t.span()),
                "expected `{ ... }` (set) or tag identifier after `#`",
            )),
        },

        // Logic variable `?e`, `?user-id`
        '?' => {
            let body = read_symbol_or_keyword_body(iter, span)?;
            Ok(SpannedEdn {
                span,
                kind: EdnAst::Symbol(format!("?{body}")),
            })
        }

        // Negative number `-42` / `-3.14` or `-` operator
        '-' => {
            if let Some(TokenTree::Literal(_)) = iter.peek() {
                if let Some(TokenTree::Literal(lit)) = iter.next() {
                    let mut parsed = parse_literal(lit, span)?;
                    match &mut parsed.kind {
                        EdnAst::Int(n) => *n = -*n,
                        EdnAst::Float(f) => *f = -*f,
                        _ => {
                            return Err(syn::Error::new(
                                span,
                                "expected numeric literal after `-`",
                            ));
                        }
                    }
                    return Ok(parsed);
                }
            }
            Ok(SpannedEdn {
                span,
                kind: EdnAst::Symbol("-".to_string()),
            })
        }

        // Operators and special symbols: `$`, `*`, `>=`, `<=`, `!=`, `=`, `+`, `/`, `<`, `>`
        ch => {
            let mut sym = String::new();
            sym.push(ch);
            let mut prev_joint = p.spacing() == Spacing::Joint;
            while prev_joint {
                match iter.peek() {
                    Some(TokenTree::Punct(next_p))
                        if !matches!(next_p.as_char(), ',' | '~' | '#' | ':') =>
                    {
                        let next_p = match iter.next() {
                            Some(TokenTree::Punct(p)) => p,
                            _ => unreachable!(),
                        };
                        sym.push(next_p.as_char());
                        prev_joint = next_p.spacing() == Spacing::Joint;
                    }
                    _ => break,
                }
            }
            Ok(SpannedEdn {
                span,
                kind: EdnAst::Symbol(sym),
            })
        }
    }
}

/// Reads an identifier and stitches kebab-case (`-`), namespaces (`/`), and trailing `?` or `!`.
/// Reads an identifier and stitches kebab-case (`-`), namespaces (`/` or `.`),
/// and trailing `?` or `!` without accidentally eating the next token.
fn read_compound_ident(mut acc: String, iter: &mut StreamIter) -> String {
    loop {
        let mut lookahead = iter.clone();
        match lookahead.next() {
            // Stitch `-`, `/`, or `.` ONLY when it's a single punctuation token
            // immediately followed by another identifier (e.g. `:user/first-name`,
            // `:dispute.status/open`, `:order/_customer`).
            // This leaves standalone `.` and `...` untouched.
            Some(TokenTree::Punct(p))
                if matches!(p.as_char(), '-' | '/' | '.') && p.spacing() == Spacing::Alone =>
            {
                if let Some(TokenTree::Ident(next_id)) = lookahead.next() {
                    iter.next(); // consume punct
                    iter.next(); // consume ident
                    acc.push(p.as_char());
                    acc.push_str(&next_id.to_string());
                } else {
                    break;
                }
            }
            // Stitch trailing `?` or `!` (e.g. `empty?`, `swap!`) ONLY when NOT
            // followed by an identifier (so `:find ?e` and `[?name ?email]` stay separate).
            Some(TokenTree::Punct(p)) if matches!(p.as_char(), '?' | '!') => {
                if !matches!(lookahead.next(), Some(TokenTree::Ident(_))) {
                    iter.next();
                    acc.push(p.as_char());
                }
                break;
            }
            _ => break,
        }
    }
    acc
}

fn read_symbol_or_keyword_body(iter: &mut StreamIter, span: Span) -> syn::Result<String> {
    match iter.next() {
        Some(TokenTree::Ident(id)) => Ok(read_compound_ident(id.to_string(), iter)),
        other => Err(syn::Error::new(
            other.map_or(span, |t| t.span()),
            "expected identifier",
        )),
    }
}

fn parse_literal(lit: proc_macro2::Literal, span: Span) -> syn::Result<SpannedEdn> {
    let syn_lit: syn::Lit = syn::parse2(TokenTree::Literal(lit).into())?;
    let kind = match syn_lit {
        syn::Lit::Str(s) => EdnAst::Str(s.value()),
        syn::Lit::Int(i) => EdnAst::Int(i.base10_parse()?),
        syn::Lit::Float(f) => EdnAst::Float(f.base10_parse()?),
        _ => return Err(syn::Error::new(span, "unsupported literal in EDN")),
    };
    Ok(SpannedEdn { span, kind })
}

/// Emits Rust code constructing `::mesodb_edn_macros::Edn`.
pub fn emit_edn(node: &SpannedEdn) -> TokenStream {
    match &node.kind {
        EdnAst::Nil => quote!(::mesodb_edn_macros::Edn::Nil),
        EdnAst::Bool(b) => quote!(::mesodb_edn_macros::Edn::Bool(#b)),
        EdnAst::Int(n) => quote!(::mesodb_edn_macros::Edn::Int(#n)),
        EdnAst::Float(f) => quote!(::mesodb_edn_macros::Edn::Float(#f)),
        EdnAst::Str(s) => quote!(::mesodb_edn_macros::Edn::Str(::std::string::String::from(#s))),
        EdnAst::Symbol(s) => {
            quote!(::mesodb_edn_macros::Edn::Symbol(::std::string::String::from(#s)))
        }
        EdnAst::Keyword(k) => {
            quote!(::mesodb_edn_macros::Edn::Keyword(::std::string::String::from(#k)))
        }
        EdnAst::Vector(items) => {
            let elems = items.iter().map(emit_edn);
            quote!(::mesodb_edn_macros::Edn::Vector(::std::vec![#(#elems),*]))
        }
        EdnAst::List(items) => {
            let elems = items.iter().map(emit_edn);
            quote!(::mesodb_edn_macros::Edn::List(::std::vec![#(#elems),*]))
        }
        EdnAst::Set(items) => {
            let elems = items.iter().map(emit_edn);
            quote!(::mesodb_edn_macros::Edn::Set(::std::vec![#(#elems),*]))
        }
        EdnAst::Map(pairs) => {
            let entries = pairs.iter().map(|(k, v)| {
                let k = emit_edn(k);
                let v = emit_edn(v);
                quote!((#k, #v))
            });
            quote!(::mesodb_edn_macros::Edn::Map(::std::vec![#(#entries),*]))
        }
        EdnAst::Tagged(tag, val) => {
            let val = emit_edn(val);
            quote!(::mesodb_edn_macros::Edn::Tagged(
                ::std::string::String::from(#tag),
                ::std::boxed::Box::new(#val)
            ))
        }
        EdnAst::RustExpr(expr) => quote!(::mesodb_edn_macros::IntoEdn::into_edn(#expr)),
    }
}
