// mesodb-core/src/edn.rs

//! EDN transaction lexer and parser producing [`TxOp`] and [`Fact`] lists.

use chrono::DateTime;
use std::borrow::Cow;
use std::iter::Peekable;
use std::str::Chars;

use crate::error::MesoError;
use crate::transactor::{EntityRef, Fact, TxOp, TxValue};
use crate::types::{Result, Value};

#[cfg(test)]
#[path = "tests/edn_tests.rs"]
mod tests;

#[derive(Debug, PartialEq)]
enum RawToken<'a> {
    Keyword(&'a str),
    String(Cow<'a, str>),
    Int(i64),
    Float(f64),
    Boolean(bool),
    Nil,
    Inst(i64),
    Uuid([u8; 16]),
    Symbol(&'a str),
    LeftBracket,
    RightBracket,
    LeftBrace,
    RightBrace,
    HashBrace,
}

fn is_delimiter(c: char) -> bool {
    c.is_whitespace() || matches!(c, ',' | ';' | '[' | ']' | '{' | '}' | '(' | ')' | '"')
}

fn unescape_edn_str(raw: &str) -> Result<Cow<'_, str>> {
    if !raw.contains('\\') {
        return Ok(Cow::Borrowed(raw));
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
                    return Err(MesoError::Serialization(format!(
                        "Unsupported escape sequence '\\{other}' in EDN string"
                    )));
                }
                None => {
                    return Err(MesoError::Serialization(
                        "Unterminated escape sequence in EDN string".into(),
                    ));
                }
            }
        } else {
            out.push(c);
        }
    }
    Ok(Cow::Owned(out))
}

pub(crate) fn parse_uuid_str(s: &str) -> std::result::Result<[u8; 16], String> {
    let bytes = s.as_bytes();
    if !s.is_ascii()
        || bytes.len() != 36
        || bytes[8] != b'-'
        || bytes[13] != b'-'
        || bytes[18] != b'-'
        || bytes[23] != b'-'
    {
        return Err(format!("Invalid #uuid format: {s}"));
    }
    let mut out = [0u8; 16];
    let mut out_idx = 0;
    let mut i = 0;
    while i < 36 {
        if bytes[i] == b'-' {
            i += 1;
            continue;
        }
        let hex_pair = &s[i..i + 2];
        out[out_idx] =
            u8::from_str_radix(hex_pair, 16).map_err(|_| format!("Invalid #uuid hex: {s}"))?;
        out_idx += 1;
        i += 2;
    }
    Ok(out)
}

pub(crate) fn parse_inst_rfc3339_str(s: &str) -> std::result::Result<i64, String> {
    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.timestamp_micros())
        .map_err(|e| format!("Invalid #inst format: {e}"))
}

fn parse_uuid_bytes(s: &str) -> Result<[u8; 16]> {
    parse_uuid_str(s).map_err(MesoError::Serialization)
}

struct EdnLexer<'a> {
    input: &'a str,
    chars: Peekable<Chars<'a>>,
    byte_idx: usize,
}

impl<'a> EdnLexer<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            chars: input.chars().peekable(),
            byte_idx: 0,
        }
    }

    fn next_char(&mut self) -> Option<char> {
        if let Some(c) = self.chars.next() {
            self.byte_idx += c.len_utf8();
            Some(c)
        } else {
            None
        }
    }

    fn peek_char(&mut self) -> Option<&char> {
        self.chars.peek()
    }

    fn skip_whitespace_and_commas(&mut self) {
        while let Some(&c) = self.peek_char() {
            if c.is_whitespace() || c == ',' {
                self.next_char();
            } else if c == ';' {
                while let Some(ch) = self.next_char() {
                    if ch == '\n' {
                        break;
                    }
                }
            } else {
                break;
            }
        }
    }

    fn read_quoted_raw(&mut self, unterminated_msg: &str) -> Result<&'a str> {
        self.next_char(); // Consume opening quote
        let start = self.byte_idx;
        let mut escaping = false;
        while let Some(c) = self.next_char() {
            if escaping {
                escaping = false;
            } else if c == '\\' {
                escaping = true;
            } else if c == '"' {
                let end = self.byte_idx - 1;
                return Ok(&self.input[start..end]);
            }
        }
        Err(MesoError::Serialization(unterminated_msg.into()))
    }

    fn next_token(&mut self) -> Result<Option<RawToken<'a>>> {
        self.skip_whitespace_and_commas();

        let Some(&start_char) = self.peek_char() else {
            return Ok(None);
        };

        match start_char {
            '[' => {
                self.next_char();
                Ok(Some(RawToken::LeftBracket))
            }
            ']' => {
                self.next_char();
                Ok(Some(RawToken::RightBracket))
            }
            '{' => {
                self.next_char();
                Ok(Some(RawToken::LeftBrace))
            }
            '}' => {
                self.next_char();
                Ok(Some(RawToken::RightBrace))
            }
            '"' => {
                let raw = self.read_quoted_raw("Unterminated string literal")?;
                let unescaped = unescape_edn_str(raw)?;
                Ok(Some(RawToken::String(unescaped)))
            }
            '#' => {
                self.next_char(); // Consume '#'
                if self.peek_char() == Some(&'{') {
                    self.next_char();
                    return Ok(Some(RawToken::HashBrace));
                }

                let mut tag = String::new();
                while let Some(&c) = self.peek_char() {
                    if is_delimiter(c) {
                        break;
                    }
                    if let Some(ch) = self.next_char() {
                        tag.push(ch);
                    }
                }

                match tag.as_str() {
                    "inst" => {
                        self.skip_whitespace_and_commas();
                        if self.peek_char() != Some(&'"') {
                            return Err(MesoError::Serialization(
                                "Expected string literal after #inst".into(),
                            ));
                        }
                        let dt_str = self.read_quoted_raw("Unterminated #inst literal")?;
                        let micros =
                            parse_inst_rfc3339_str(dt_str).map_err(MesoError::Serialization)?;
                        Ok(Some(RawToken::Inst(micros)))
                    }
                    "uuid" => {
                        self.skip_whitespace_and_commas();
                        if self.peek_char() != Some(&'"') {
                            return Err(MesoError::Serialization(
                                "Expected string literal after #uuid".into(),
                            ));
                        }
                        let uuid_str = self.read_quoted_raw("Unterminated #uuid literal")?;
                        let bytes = parse_uuid_bytes(uuid_str)?;
                        Ok(Some(RawToken::Uuid(bytes)))
                    }
                    _ => Err(MesoError::Serialization(format!("Unknown tag: #{tag}"))),
                }
            }
            _ => {
                let start = self.byte_idx;
                while let Some(&c) = self.peek_char() {
                    if is_delimiter(c) {
                        break;
                    }
                    self.next_char();
                }
                let end = self.byte_idx;
                let slice = &self.input[start..end];

                if slice.is_empty() {
                    let unexpected = self.next_char().ok_or_else(|| {
                        MesoError::Serialization("Unexpected EOF in EDN input".into())
                    })?;
                    return Err(MesoError::Serialization(format!(
                        "Unexpected delimiter '{unexpected}' in EDN input"
                    )));
                }

                if slice.starts_with(':') {
                    Ok(Some(RawToken::Keyword(slice)))
                } else if slice == "true" {
                    Ok(Some(RawToken::Boolean(true)))
                } else if slice == "false" {
                    Ok(Some(RawToken::Boolean(false)))
                } else if slice == "nil" {
                    Ok(Some(RawToken::Nil))
                } else if let Ok(i) = slice.parse::<i64>() {
                    Ok(Some(RawToken::Int(i)))
                } else if let Ok(f) = slice.parse::<f64>() {
                    Ok(Some(RawToken::Float(f)))
                } else {
                    Ok(Some(RawToken::Symbol(slice)))
                }
            }
        }
    }
}

fn token_to_value(tok: RawToken<'_>) -> Result<Value> {
    match tok {
        RawToken::String(s) => Ok(Value::String(s.into_owned())),
        RawToken::Keyword(k) => Ok(Value::Keyword(k.to_string())),
        RawToken::Int(i) => Ok(Value::Int64(i)),
        RawToken::Float(f) => Ok(Value::Float64(f)),
        RawToken::Boolean(b) => Ok(Value::Boolean(b)),
        RawToken::Inst(t) => Ok(Value::Timestamp(t)),
        RawToken::Uuid(u) => Ok(Value::Uuid(u)),
        _ => Err(MesoError::Serialization(
            "Unsupported structural primitive inside value cell".into(),
        )),
    }
}

fn next_arg_token<'a>(lexer: &mut EdnLexer<'a>, err_msg: &str) -> Result<RawToken<'a>> {
    match lexer.next_token()? {
        Some(RawToken::RightBracket) | None => Err(MesoError::Serialization(err_msg.into())),
        Some(tok) => Ok(tok),
    }
}

fn expect_keyword(tok: &RawToken<'_>, err_msg: &str) -> Result<String> {
    match tok {
        RawToken::Keyword(k) => Ok((*k).to_string()),
        _ => Err(MesoError::Serialization(err_msg.into())),
    }
}

fn expect_closing_bracket(lexer: &mut EdnLexer<'_>, err_msg: &str) -> Result<()> {
    match lexer.next_token()? {
        Some(RawToken::RightBracket) => Ok(()),
        _ => Err(MesoError::Serialization(err_msg.into())),
    }
}

/// Parses a 2-element lookup ref `[:attr val]` after the opening `[` has been consumed.
fn parse_lookup_ref(lexer: &mut EdnLexer<'_>) -> Result<EntityRef> {
    let attr_tok = next_arg_token(lexer, "Lookup ref requires attribute keyword")?;
    let attr = expect_keyword(&attr_tok, "Lookup ref first element must be a keyword")?;
    let val_tok = next_arg_token(lexer, "Lookup ref requires a value element")?;
    let val = token_to_value(val_tok)?;
    expect_closing_bracket(lexer, "Lookup ref must be a 2-element vector [:attr value]")?;
    Ok(EntityRef::LookupRef(attr, Box::new(val)))
}

fn parse_entity_ref(tok: RawToken<'_>, lexer: &mut EdnLexer<'_>) -> Result<EntityRef> {
    match tok {
        RawToken::Int(i) if i >= 0 => Ok(EntityRef::Id(i.cast_unsigned())),
        RawToken::Int(i) => Ok(EntityRef::TempId(i.to_string())),
        RawToken::String(s) => Ok(EntityRef::TempId(s.into_owned())),
        RawToken::LeftBracket => parse_lookup_ref(lexer),
        _ => Err(MesoError::Serialization(
            "Entity ID must resolve to an unsigned integer, tempid string, negative tempid, or lookup ref [:attr value]"
                .into(),
        )),
    }
}

fn parse_tx_value(
    tok: RawToken<'_>,
    lexer: &mut EdnLexer<'_>,
    anon_counter: &mut usize,
    out_ops: &mut Vec<TxOp>,
) -> Result<TxValue> {
    match tok {
        RawToken::LeftBracket => Ok(TxValue::Ref(parse_lookup_ref(lexer)?)),
        RawToken::LeftBrace => {
            let child_ref = parse_entity_map(lexer, anon_counter, out_ops)?;
            Ok(TxValue::Ref(child_ref))
        }
        other => Ok(TxValue::Literal(token_to_value(other)?)),
    }
}

fn parse_optional_valid_time_and_close(lexer: &mut EdnLexer<'_>) -> Result<Option<i64>> {
    match lexer.next_token()? {
        Some(RawToken::RightBracket) => Ok(None),
        Some(RawToken::Inst(t)) => {
            expect_closing_bracket(lexer, "Unexpected trailing tokens after #inst valid_time")?;
            Ok(Some(t))
        }
        None => Err(MesoError::Serialization(
            "Unterminated inner transaction clause".into(),
        )),
        _ => Err(MesoError::Serialization(
            "Valid-time parameter (5th cell index) must be an #inst literal timestamp".into(),
        )),
    }
}

fn parse_timestamp_token(tok: &RawToken<'_>, err_msg: &str) -> Result<i64> {
    match tok {
        RawToken::Inst(t) | RawToken::Int(t) => Ok(*t),
        _ => Err(MesoError::Serialization(err_msg.into())),
    }
}

/// Parses an expressive Datomic/XTDB-style EDN transaction vector into `Vec<TxOp>`.
///
/// Supports:
/// - `[:db/add e a v]` and `[:db/add e a v #inst "..."]`
/// - `[:db/retract e a v]` and `[:db/retract e a v #inst "..."]`
/// - `[:db/cas e a old-v new-v]` (with `old-v` as `nil` or a value, optional `#inst`)
/// - `[:db/retractEntity e]` (optional `#inst`)
/// - `[:db/retractRange e a valid-from valid-to]`
/// - Entity maps `{...}` with optional `:db/id`, nested maps, and sets `#{...}` of values or maps
///
/// # Errors
///
/// Returns [`MesoError::Serialization`] if `input` is malformed EDN, contains an unsupported tag
/// or operation keyword, or has trailing tokens after the closing `]`.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use mesodb_core::parse_transaction_ops;
///
/// let ops = parse_transaction_ops(r#"[
///     {:db/id "alice" :user/name "Alice"}
///     [:db/cas "alice" :user/role nil "admin"]
/// ]"#)?;
/// assert_eq!(ops.len(), 2);
/// # Ok(())
/// # }
/// ```
pub fn parse_transaction_ops(input: &str) -> Result<Vec<TxOp>> {
    parse_transaction_ops_with_mode(input, true)
}

fn parse_transaction_ops_with_mode(input: &str, allow_extended_ops: bool) -> Result<Vec<TxOp>> {
    let mut lexer = EdnLexer::new(input);

    match lexer.next_token()? {
        Some(RawToken::LeftBracket) => {}
        _ => {
            return Err(MesoError::Serialization(
                "Transaction input must be enclosed in an outer transaction bracket '['".into(),
            ));
        }
    }

    let mut ops = Vec::new();
    let mut anon_counter = 0usize;

    loop {
        lexer.skip_whitespace_and_commas();
        match lexer.peek_char() {
            Some(']') => {
                lexer.next_char();
                break;
            }
            None => {
                return Err(MesoError::Serialization(
                    "Missing closing bracket ']' for transaction collection".into(),
                ));
            }
            _ => match lexer.next_token()? {
                Some(RawToken::LeftBracket) => {
                    parse_op_vector(&mut lexer, &mut anon_counter, &mut ops, allow_extended_ops)?;
                }
                Some(RawToken::LeftBrace) => {
                    let _ = parse_entity_map(&mut lexer, &mut anon_counter, &mut ops)?;
                }
                _ => {
                    return Err(MesoError::Serialization(
                        "Expected inner fact vector '[' or entity map '{'".into(),
                    ));
                }
            },
        }
    }

    if lexer.next_token()?.is_some() {
        return Err(MesoError::Serialization(
            "Unexpected trailing tokens after closing ']' of transaction".into(),
        ));
    }

    Ok(ops)
}

/// Parses a basic EDN transaction vector of `[:db/add ...]` and `[:db/retract ...]` clauses into concrete [`Fact`]s.
///
/// Use [`parse_transaction_ops`] for tempids, lookup refs, entity maps, CAS, `[:db/retractEntity]`,
/// or `[:db/retractRange]`.
///
/// # Errors
///
/// Returns [`MesoError::Serialization`] if `input` is malformed EDN, uses extended operations,
/// or specifies non-numeric entity references.
pub fn parse_transaction(input: &str) -> Result<Vec<Fact>> {
    let ops = parse_transaction_ops_with_mode(input, false)?;
    let mut facts = Vec::with_capacity(ops.len());

    for op in ops {
        match op {
            TxOp::Add {
                e: EntityRef::Id(e),
                ident,
                v: TxValue::Literal(v),
                valid_time,
            } => facts.push(Fact {
                e,
                ident,
                v,
                op: true,
                cas_old_v: None,
                valid_time,
            }),
            TxOp::Retract {
                e: EntityRef::Id(e),
                ident,
                v: TxValue::Literal(v),
                valid_time,
            } => facts.push(Fact {
                e,
                ident,
                v,
                op: false,
                cas_old_v: None,
                valid_time,
            }),
            TxOp::Add { .. } | TxOp::Retract { .. } => {
                return Err(MesoError::Serialization(
                    "Entity ID must resolve to an unsigned integer (use parse_transaction_ops for tempids, lookup refs, or nested maps)".into(),
                ));
            }
            _ => {
                return Err(MesoError::Serialization(
                    "First argument in a fact clause must be either :db/add or :db/retract".into(),
                ));
            }
        }
    }

    Ok(facts)
}

fn parse_op_vector(
    lexer: &mut EdnLexer<'_>,
    anon_counter: &mut usize,
    out_ops: &mut Vec<TxOp>,
    allow_extended_ops: bool,
) -> Result<()> {
    let op_tok = next_arg_token(lexer, "Empty transaction clause vector")?;
    let RawToken::Keyword(op_kw) = op_tok else {
        return Err(MesoError::Serialization(if allow_extended_ops {
            "First argument in a transaction clause must be an operation keyword".into()
        } else {
            "First argument in a fact clause must be either :db/add or :db/retract".into()
        }));
    };

    match op_kw {
        ":db/add" | ":db/retract" => {
            let is_add = op_kw == ":db/add";
            let e_tok = next_arg_token(
                lexer,
                "Fact clauses require at least 4 arguments: [op e a v]",
            )?;
            let e = parse_entity_ref(e_tok, lexer)?;
            let a_tok = next_arg_token(
                lexer,
                "Fact clauses require at least 4 arguments: [op e a v]",
            )?;
            let ident = expect_keyword(
                &a_tok,
                "Fact attribute field must be a valid keyword string",
            )?;
            let v_tok = next_arg_token(
                lexer,
                "Fact clauses require at least 4 arguments: [op e a v]",
            )?;
            let mut nested_ops = Vec::new();
            let v = parse_tx_value(v_tok, lexer, anon_counter, &mut nested_ops)?;
            let valid_time = parse_optional_valid_time_and_close(lexer)?;

            // Emit child entity ops before the parent Ref assertion.
            out_ops.extend(nested_ops);
            if is_add {
                out_ops.push(TxOp::Add {
                    e,
                    ident,
                    v,
                    valid_time,
                });
            } else {
                out_ops.push(TxOp::Retract {
                    e,
                    ident,
                    v,
                    valid_time,
                });
            }
            Ok(())
        }
        ":db/cas" => {
            let e_tok = next_arg_token(lexer, ":db/cas requires [:db/cas e a old-v new-v]")?;
            let e = parse_entity_ref(e_tok, lexer)?;
            let a_tok = next_arg_token(lexer, ":db/cas requires [:db/cas e a old-v new-v]")?;
            let ident = expect_keyword(&a_tok, ":db/cas attribute must be a keyword")?;
            let old_tok = next_arg_token(lexer, ":db/cas requires [:db/cas e a old-v new-v]")?;
            let old_v = match old_tok {
                RawToken::Nil => None,
                other => Some(token_to_value(other)?),
            };
            let new_tok = next_arg_token(lexer, ":db/cas requires [:db/cas e a old-v new-v]")?;
            let new_v = token_to_value(new_tok)?;
            let valid_time = parse_optional_valid_time_and_close(lexer)?;

            out_ops.push(TxOp::Cas {
                e,
                ident,
                old_v,
                new_v,
                valid_time,
            });
            Ok(())
        }
        ":db/retractEntity" => {
            let e_tok = next_arg_token(lexer, ":db/retractEntity requires [:db/retractEntity e]")?;
            let e = parse_entity_ref(e_tok, lexer)?;
            let valid_time = parse_optional_valid_time_and_close(lexer)?;

            out_ops.push(TxOp::RetractEntity { e, valid_time });
            Ok(())
        }
        ":db/retractRange" => {
            let e_tok = next_arg_token(
                lexer,
                ":db/retractRange requires [:db/retractRange e a valid-from valid-to]",
            )?;
            let e = parse_entity_ref(e_tok, lexer)?;
            let a_tok = next_arg_token(
                lexer,
                ":db/retractRange requires [:db/retractRange e a valid-from valid-to]",
            )?;
            let ident = expect_keyword(&a_tok, ":db/retractRange attribute must be a keyword")?;
            let from_tok = next_arg_token(
                lexer,
                ":db/retractRange requires [:db/retractRange e a valid-from valid-to]",
            )?;
            let valid_from = parse_timestamp_token(
                &from_tok,
                ":db/retractRange valid-from must be an #inst or integer timestamp",
            )?;
            let to_tok = next_arg_token(
                lexer,
                ":db/retractRange requires [:db/retractRange e a valid-from valid-to]",
            )?;
            let valid_to = parse_timestamp_token(
                &to_tok,
                ":db/retractRange valid-to must be an #inst or integer timestamp",
            )?;
            expect_closing_bracket(
                lexer,
                "Unexpected trailing tokens in :db/retractRange clause",
            )?;

            out_ops.push(TxOp::RetractRange {
                e,
                ident,
                valid_from,
                valid_to,
            });
            Ok(())
        }
        _ => Err(MesoError::Serialization(if allow_extended_ops {
            format!(
                "First argument in a fact clause must be a supported operation (:db/add, :db/retract, :db/cas, :db/retractEntity, :db/retractRange), got '{op_kw}'"
            )
        } else {
            "First argument in a fact clause must be either :db/add or :db/retract".into()
        })),
    }
}

fn parse_entity_map(
    lexer: &mut EdnLexer<'_>,
    anon_counter: &mut usize,
    out_ops: &mut Vec<TxOp>,
) -> Result<EntityRef> {
    let mut entity_ref: Option<EntityRef> = None;
    let mut attrs: Vec<(String, Vec<TxValue>)> = Vec::new();
    let mut child_ops: Vec<TxOp> = Vec::new();

    loop {
        lexer.skip_whitespace_and_commas();
        match lexer.peek_char() {
            Some('}') => {
                lexer.next_char();
                break;
            }
            None => {
                return Err(MesoError::Serialization(
                    "Unterminated entity map in transaction".into(),
                ));
            }
            _ => {
                let key_tok = lexer.next_token()?.ok_or_else(|| {
                    MesoError::Serialization("Unexpected EOF in entity map".into())
                })?;
                let RawToken::Keyword(key) = key_tok else {
                    return Err(MesoError::Serialization(
                        "Entity map keys must be keywords".into(),
                    ));
                };

                let val_tok = lexer.next_token()?.ok_or_else(|| {
                    MesoError::Serialization("Missing value for key in entity map".into())
                })?;

                if key == ":db/id" {
                    entity_ref = Some(parse_entity_ref(val_tok, lexer)?);
                } else if matches!(val_tok, RawToken::HashBrace) {
                    let mut set_vals = Vec::new();
                    loop {
                        lexer.skip_whitespace_and_commas();
                        match lexer.peek_char() {
                            Some('}') => {
                                lexer.next_char();
                                break;
                            }
                            None => {
                                return Err(MesoError::Serialization(
                                    "Unterminated set '#{' in entity map".into(),
                                ));
                            }
                            _ => {
                                let elem = lexer.next_token()?.ok_or_else(|| {
                                    MesoError::Serialization(
                                        "Unexpected EOF inside set '#{'".into(),
                                    )
                                })?;
                                let v = parse_tx_value(elem, lexer, anon_counter, &mut child_ops)?;
                                set_vals.push(v);
                            }
                        }
                    }
                    attrs.push((key.to_string(), set_vals));
                } else {
                    let v = parse_tx_value(val_tok, lexer, anon_counter, &mut child_ops)?;
                    attrs.push((key.to_string(), vec![v]));
                }
            }
        }
    }

    let e = if let Some(er) = entity_ref {
        er
    } else {
        let id = *anon_counter;
        *anon_counter += 1;
        EntityRef::TempId(format!("__anon_{id}"))
    };

    // Emit nested child entity ops before parent assertions for clean ordering & transitive upserts.
    out_ops.extend(child_ops);
    for (ident, vals) in attrs {
        for v in vals {
            out_ops.push(TxOp::Add {
                e: e.clone(),
                ident: ident.clone(),
                v,
                valid_time: None,
            });
        }
    }

    Ok(e)
}
