// mesodb-core/src/edn_tests.rs

use super::*;

#[test]
fn test_lexer_token_boundaries_zero_allocation() {
    let raw_input = r#"[ :db/add 42 :user/name "Delta Force" #inst "2026-07-17T23:00:00Z" ]"#;
    let mut lexer = EdnLexer::new(raw_input);

    assert_eq!(lexer.next_token().unwrap(), Some(RawToken::LeftBracket));
    assert_eq!(
        lexer.next_token().unwrap(),
        Some(RawToken::Keyword(":db/add"))
    );
    assert_eq!(lexer.next_token().unwrap(), Some(RawToken::Int(42)));
    assert_eq!(
        lexer.next_token().unwrap(),
        Some(RawToken::Keyword(":user/name"))
    );
    assert_eq!(
        lexer.next_token().unwrap(),
        Some(RawToken::String(Cow::Borrowed("Delta Force")))
    );

    let inst_tok = lexer.next_token().unwrap().unwrap();
    if let RawToken::Inst(ts) = inst_tok {
        assert!(ts > 0);
    } else {
        panic!("Expected structural tag token mapping to RawToken::Inst");
    }
    assert_eq!(lexer.next_token().unwrap(), Some(RawToken::RightBracket));
}

#[test]
fn test_parse_transaction_matrix_compilation() {
    let input = r#"[
            [:db/add 100 :employee/salary 145000]
            [:db/retract 100 :employee/status "Probation" #inst "2026-01-01T00:00:00Z"]
        ]"#;

    let facts = parse_transaction(input).unwrap();
    assert_eq!(facts.len(), 2);

    // Core compilation validation - Fact 0
    assert!(facts[0].op);
    assert_eq!(facts[0].e, 100);
    assert_eq!(facts[0].ident, ":employee/salary");
    assert_eq!(facts[0].v, Value::Int64(145000));
    assert_eq!(facts[0].valid_time, None);

    // Core compilation validation - Fact 1
    assert!(!facts[1].op);
    assert_eq!(facts[1].e, 100);
    assert_eq!(facts[1].ident, ":employee/status");
    assert_eq!(facts[1].v, Value::String("Probation".to_string()));
    assert!(facts[1].valid_time.is_some());
}

#[test]
fn test_malformed_syntax_traps() {
    assert!(
        parse_transaction("[:db/add 1 :a 2]").is_err(),
        "Must catch missing root bounding envelopes"
    );
    assert!(
        parse_transaction("[[:db/add 1]]").is_err(),
        "Must fail when transaction arguments do not meet element sizing rules"
    );
    assert!(
        parse_transaction(r#"[[:db/add 1 :a "missing_quote]]"#).is_err(),
        "Must correctly drop out on string unterminated errors"
    );
}

#[test]
fn test_lexer_brutal_escape_sequences() {
    // String 1: Rust macro with embedded quotes -> "fn main() { println!(\"Hello\"); }"
    // String 2: Windows file path with trailing escaped backslash -> "C:\\Temp\\"
    // String 3: Consecutive escapes and quotes -> "\\\"\\\\\""
    let raw_input = r#"[
            [:db/add 100 :code/signature "fn main() { println!(\"Hello\"); }"]
            [:db/add 101 :doc/text "C:\\Temp\\"]
            [:db/add 102 :doc/text "\\\"\\\\\""]
        ]"#;

    let facts = parse_transaction(raw_input).expect("Failed to parse brutal escape sequences");
    assert_eq!(facts.len(), 3);

    if let Value::String(s) = &facts[0].v {
        assert_eq!(s, r#"fn main() { println!("Hello"); }"#);
    } else {
        panic!("Expected String value for Fact 0");
    }

    if let Value::String(s) = &facts[1].v {
        assert_eq!(s, r"C:\Temp\");
    } else {
        panic!("Expected String value for Fact 1");
    }

    if let Value::String(s) = &facts[2].v {
        assert_eq!(s, "\\\"\\\\\"");
    } else {
        panic!("Expected String value for Fact 2");
    }
}

#[test]
fn test_edn_comments_uuid_and_map_transactions() {
    let input = r#"[
            ; Line comment before vector fact
            [:db/add 1 :user/id #uuid "550e8400-e29b-41d4-a716-446655440000"]
            ; Map assertion with multi-valued set
            {:db/id 2, :user/name "Alice\nSmith", :user/tag #{"rust" "datalog"}}
        ]"#;

    let facts = parse_transaction(input).unwrap();
    assert_eq!(facts.len(), 4);
    assert!(matches!(facts[0].v, Value::Uuid(_)));
    assert_eq!(facts[1].e, 2);
    assert_eq!(facts[1].v, Value::String("Alice\nSmith".into()));
    assert_eq!(facts[2].v, Value::String("rust".into()));
    assert_eq!(facts[3].v, Value::String("datalog".into()));
}

#[test]
fn test_lexer_unterminated_escapes() {
    // The string ends abruptly with a backslash right before the quote.
    // The lexer must treat the quote as escaped and realize the string never actually terminates.
    let raw_input = r#"[ [:db/add 100 :doc/text "This quote is escaped \"] ]"#;

    let result = parse_transaction(raw_input);
    assert!(
        result.is_err(),
        "Must fail when the trailing quote is escaped and no valid closing quote exists"
    );

    if let Err(e) = result {
        assert!(
            e.to_string().contains("Unterminated string literal"),
            "Expected unterminated string error, got: {}",
            e
        );
    }
}

#[test]
fn test_parse_transaction_with_booleans() {
    let input = r#"[
            [:db/add 200 :user/active true]
            [:db/add 201 :user/active false]
        ]"#;

    let facts = parse_transaction(input).expect("Failed to parse boolean transaction");
    assert_eq!(facts.len(), 2);

    // Validate true
    assert!(facts[0].op);
    assert_eq!(facts[0].e, 200);
    assert_eq!(facts[0].ident, ":user/active");
    assert_eq!(facts[0].v, Value::Boolean(true));

    // Validate false
    assert!(facts[1].op);
    assert_eq!(facts[1].e, 201);
    assert_eq!(facts[1].ident, ":user/active");
    assert_eq!(facts[1].v, Value::Boolean(false));
}

#[test]
fn test_parse_empty_transaction() {
    // An empty EDN vector should safely parse into an empty batch, not throw a structural error.
    let input = "[]";
    let facts = parse_transaction(input).expect("Failed to parse empty transaction");
    assert!(facts.is_empty(), "Empty transaction should yield 0 facts");

    let input_with_spaces = "[   \n \t ]";
    let facts_spaces = parse_transaction(input_with_spaces).expect("Failed on whitespace-only");
    assert!(facts_spaces.is_empty());
}

#[test]
fn test_edn_commas_as_whitespace() {
    // In EDN, commas are treated entirely as whitespace.
    // We must ensure the lexer strips them safely without breaking token alignment.
    let input = r#"[ , [ , :db/add , 100 , :system/config , true , ] , ]"#;

    let facts = parse_transaction(input).expect("Failed to parse transaction with commas");
    assert_eq!(facts.len(), 1);

    assert!(facts[0].op);
    assert_eq!(facts[0].e, 100);
    assert_eq!(facts[0].ident, ":system/config");
    assert_eq!(facts[0].v, Value::Boolean(true));
}

#[test]
fn test_invalid_entity_id_type() {
    // Entity IDs must strictly be unsigned integers.
    // Passing floats, negatives, or strings should aggressively trap.
    let input_float = r#"[ [:db/add 1.5 :user/name "Alice"] ]"#;
    let err_float = parse_transaction(input_float).unwrap_err();
    assert!(
        err_float
            .to_string()
            .contains("Entity ID must resolve to an unsigned integer")
    );

    let input_string = r#"[ [:db/add "100" :user/name "Alice"] ]"#;
    let err_string = parse_transaction(input_string).unwrap_err();
    assert!(
        err_string
            .to_string()
            .contains("Entity ID must resolve to an unsigned integer")
    );
}

#[test]
fn test_invalid_operation_keyword() {
    // The engine exclusively supports :db/add and :db/retract.
    // Any other transaction keyword (e.g., :db/upsert) must fail immediately.
    let input = r#"[ [:db/upsert 100 :user/name "Alice"] ]"#;

    let err = parse_transaction(input).unwrap_err();
    assert!(
        err.to_string()
            .contains("First argument in a fact clause must be either :db/add or :db/retract")
    );
}

#[test]
fn test_fact_argument_count_boundaries() {
    // Facts require exactly 4 or 5 arguments: [op e a v] or [op e a v valid_time]
    // Testing too few arguments (3).
    let input_short = r#"[ [:db/add 100 :user/name] ]"#;
    let err_short = parse_transaction(input_short).unwrap_err();
    assert!(
        err_short
            .to_string()
            .contains("Fact clauses require at least 4 arguments")
    );

    // Testing invalid 5th argument type (passing an int instead of an #inst literal)
    let input_bad_time = r#"[ [:db/add 100 :user/name "Alice" 123456] ]"#;
    let err_bad_time = parse_transaction(input_bad_time).unwrap_err();
    assert!(
        err_bad_time
            .to_string()
            .contains("Valid-time parameter (5th cell index) must be an #inst literal timestamp")
    );
}

#[test]
fn test_parse_uuid_multibyte_utf8_no_panic_and_invalid_hex() {
    // Exactly 36 UTF-8 bytes with '-' at 8, 13, 18, 23 where byte index 2 cuts mid-character
    let tricky_utf8 = "aéééa-aéa-aéa-aéa-aéééééa";
    assert_eq!(tricky_utf8.len(), 36);
    let input = format!(r#"[[:db/add 1 :u/id #uuid "{tricky_utf8}"]]"#);
    assert!(parse_transaction_ops(&input).is_err());

    let bad_hex = r#"[[:db/add 1 :u/id #uuid "550e8400-e29b-41d4-a716-44665544ZZZZ"]]"#;
    assert!(parse_transaction_ops(bad_hex).is_err());
}

#[test]
fn test_parse_transaction_ops_trailing_tokens_rejected_comments_allowed() {
    assert!(parse_transaction_ops(r#"[[:db/add 1 :a 2]] :trailing"#).is_err());
    assert!(parse_transaction_ops(r#"[] []"#).is_err());

    let with_trailing_comment = "[[:db/add 1 :a 2]] ; trailing comment\n  ";
    let ops = parse_transaction_ops(with_trailing_comment).unwrap();
    assert_eq!(ops.len(), 1);
}

#[test]
fn test_parse_ops_entity_refs_tempids_and_lookup_refs() {
    let input = r#"[
        [:db/add 0 :tx/source "import"]
        [:db/add -1 :user/name "NegTemp"]
        [:db/add "alice" :user/name "StrTemp"]
        [:db/add [:user/email "a@b.com"] :user/friend [:user/email "c@d.com"]]
    ]"#;
    let ops = parse_transaction_ops(input).unwrap();
    assert_eq!(ops.len(), 4);

    assert_eq!(
        ops[0],
        TxOp::Add {
            e: EntityRef::Id(0),
            ident: ":tx/source".into(),
            v: TxValue::Literal(Value::String("import".into())),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[1],
        TxOp::Add {
            e: EntityRef::TempId("-1".into()),
            ident: ":user/name".into(),
            v: TxValue::Literal(Value::String("NegTemp".into())),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[2],
        TxOp::Add {
            e: EntityRef::TempId("alice".into()),
            ident: ":user/name".into(),
            v: TxValue::Literal(Value::String("StrTemp".into())),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[3],
        TxOp::Add {
            e: EntityRef::LookupRef(
                ":user/email".into(),
                Box::new(Value::String("a@b.com".into()))
            ),
            ident: ":user/friend".into(),
            v: TxValue::Ref(EntityRef::LookupRef(
                ":user/email".into(),
                Box::new(Value::String("c@d.com".into()))
            )),
            valid_time: None,
        }
    );
}

#[test]
fn test_parse_ops_malformed_lookup_refs_and_entity_refs() {
    assert!(parse_transaction_ops(r#"[[:db/add [:only-attr] :a 1]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/add [:a 1 2] :b 3]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/add ["not-kw" 1] :b 3]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/add true :b 3]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/add 3.14 :b 3]]"#).is_err());
}

#[test]
fn test_parse_ops_add_nested_map_value_emits_child_before_parent_with_inst() {
    let input = r#"[
        [:db/add "alice" :user/address {:address/city "Phoenix"} #inst "2026-06-01T00:00:00Z"]
    ]"#;
    let ops = parse_transaction_ops(input).unwrap();
    assert_eq!(ops.len(), 2);

    // Child entity op must be emitted BEFORE parent Ref assertion
    assert_eq!(
        ops[0],
        TxOp::Add {
            e: EntityRef::TempId("__anon_0".into()),
            ident: ":address/city".into(),
            v: TxValue::Literal(Value::String("Phoenix".into())),
            valid_time: None,
        }
    );
    match &ops[1] {
        TxOp::Add {
            e,
            ident,
            v,
            valid_time,
        } => {
            assert_eq!(e, &EntityRef::TempId("alice".into()));
            assert_eq!(ident, ":user/address");
            assert_eq!(v, &TxValue::Ref(EntityRef::TempId("__anon_0".into())));
            assert!(valid_time.is_some());
        }
        other => panic!("Expected Add, got {:?}", other),
    }

    // Extra 6th argument after #inst must fail
    let extra = r#"[[:db/add 1 :a "v" #inst "2026-06-01T00:00:00Z" :extra]]"#;
    assert!(parse_transaction_ops(extra).is_err());
}

#[test]
fn test_parse_ops_retract_with_lookup_ref_and_negative_tempid() {
    let input = r#"[
        [:db/retract [:user/email "a@b.com"] :user/friend [:user/email "c@d.com"]]
        [:db/retract -5 :user/name "Old"]
    ]"#;
    let ops = parse_transaction_ops(input).unwrap();
    assert_eq!(ops.len(), 2);
    assert!(matches!(
        &ops[0],
        TxOp::Retract {
            e: EntityRef::LookupRef(attr, _),
            v: TxValue::Ref(EntityRef::LookupRef(_, _)),
            ..
        } if attr == ":user/email"
    ));
    assert!(matches!(
        &ops[1],
        TxOp::Retract {
            e: EntityRef::TempId(tid),
            ..
        } if tid == "-5"
    ));
}

#[test]
fn test_parse_ops_cas_nil_concrete_and_valid_time() {
    let input = r#"[
        [:db/cas 1 :user/status nil "init"]
        [:db/cas [:user/email "a@b.com"] :user/status "init" "next" #inst "2026-02-01T00:00:00Z"]
    ]"#;
    let ops = parse_transaction_ops(input).unwrap();
    assert_eq!(ops.len(), 2);

    assert_eq!(
        ops[0],
        TxOp::Cas {
            e: EntityRef::Id(1),
            ident: ":user/status".into(),
            old_v: None,
            new_v: Value::String("init".into()),
            valid_time: None,
        }
    );
    match &ops[1] {
        TxOp::Cas {
            e,
            ident,
            old_v,
            new_v,
            valid_time,
        } => {
            assert_eq!(
                e,
                &EntityRef::LookupRef(
                    ":user/email".into(),
                    Box::new(Value::String("a@b.com".into()))
                )
            );
            assert_eq!(ident, ":user/status");
            assert_eq!(old_v, &Some(Value::String("init".into())));
            assert_eq!(new_v, &Value::String("next".into()));
            assert!(valid_time.is_some());
        }
        other => panic!("Expected Cas, got {:?}", other),
    }
}

#[test]
fn test_parse_ops_cas_malformed_inputs_rejected() {
    assert!(parse_transaction_ops(r#"[[:db/cas 1 :a nil]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/cas 1 "not-kw" nil "x"]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/cas 1 :a "old" nil]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/cas 1 :a nil "x" 999]]"#).is_err());
}

#[test]
fn test_parse_ops_retract_entity_and_retract_range_valid() {
    let input = r#"[
        [:db/retractEntity [:user/email "a@b.com"]]
        [:db/retractEntity 5 #inst "2026-03-01T00:00:00Z"]
        [:db/retractRange 1 :price 100 500]
        [:db/retractRange "e1" :price #inst "2026-01-01T00:00:00Z" #inst "2026-02-01T00:00:00Z"]
    ]"#;
    let ops = parse_transaction_ops(input).unwrap();
    assert_eq!(ops.len(), 4);

    assert!(matches!(
        &ops[0],
        TxOp::RetractEntity {
            e: EntityRef::LookupRef(_, _),
            valid_time: None
        }
    ));
    assert!(matches!(
        &ops[1],
        TxOp::RetractEntity {
            e: EntityRef::Id(5),
            valid_time: Some(_)
        }
    ));
    assert_eq!(
        ops[2],
        TxOp::RetractRange {
            e: EntityRef::Id(1),
            ident: ":price".into(),
            valid_from: 100,
            valid_to: 500,
        }
    );
    assert!(matches!(
        &ops[3],
        TxOp::RetractRange {
            e: EntityRef::TempId(t),
            valid_from,
            valid_to,
            ..
        } if t == "e1" && valid_from < valid_to
    ));
}

#[test]
fn test_parse_ops_retract_entity_and_range_malformed_errors() {
    assert!(parse_transaction_ops(r#"[[:db/retractEntity]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/retractEntity 1 :extra]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/retractRange 1 :price 100]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/retractRange 1 :price "bad" 200]]"#).is_err());
    assert!(parse_transaction_ops(r#"[[:db/retractRange 1 :price 100 200 300]]"#).is_err());
}

#[test]
fn test_parse_ops_entity_map_anonymous_id_and_nested_maps() {
    let input = r#"[
        {:user/name "Alice"
         :user/address {:address/city "NYC"}}
    ]"#;
    let ops = parse_transaction_ops(input).unwrap();
    assert_eq!(ops.len(), 3);

    // Child map synthesized first (__anon_0) and emitted before parent (__anon_1)
    assert_eq!(
        ops[0],
        TxOp::Add {
            e: EntityRef::TempId("__anon_0".into()),
            ident: ":address/city".into(),
            v: TxValue::Literal(Value::String("NYC".into())),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[1],
        TxOp::Add {
            e: EntityRef::TempId("__anon_1".into()),
            ident: ":user/name".into(),
            v: TxValue::Literal(Value::String("Alice".into())),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[2],
        TxOp::Add {
            e: EntityRef::TempId("__anon_1".into()),
            ident: ":user/address".into(),
            v: TxValue::Ref(EntityRef::TempId("__anon_0".into())),
            valid_time: None,
        }
    );
}

#[test]
fn test_parse_ops_entity_map_set_of_nested_maps_and_unterminated_set() {
    let input = r#"[
        {:db/id [:user/email "a@b.com"]
         :user/items #{{:item/sku "X"} {:item/sku "Y"}}}
    ]"#;
    let ops = parse_transaction_ops(input).unwrap();
    assert_eq!(ops.len(), 4);

    // Both child maps emitted before the parent's two :user/items assertions
    assert_eq!(
        ops[0],
        TxOp::Add {
            e: EntityRef::TempId("__anon_0".into()),
            ident: ":item/sku".into(),
            v: TxValue::Literal(Value::String("X".into())),
            valid_time: None,
        }
    );
    assert_eq!(
        ops[1],
        TxOp::Add {
            e: EntityRef::TempId("__anon_1".into()),
            ident: ":item/sku".into(),
            v: TxValue::Literal(Value::String("Y".into())),
            valid_time: None,
        }
    );
    assert!(matches!(
        &ops[2],
        TxOp::Add {
            e: EntityRef::LookupRef(_, _),
            ident,
            v: TxValue::Ref(EntityRef::TempId(t)),
            ..
        } if ident == ":user/items" && t == "__anon_0"
    ));
    assert!(matches!(
        &ops[3],
        TxOp::Add {
            e: EntityRef::LookupRef(_, _),
            ident,
            v: TxValue::Ref(EntityRef::TempId(t)),
            ..
        } if ident == ":user/items" && t == "__anon_1"
    ));

    // Unterminated set/map errors cleanly
    assert!(parse_transaction_ops(r#"[{:user/tags #{"a" "b"}}]"#).is_ok());
    assert!(parse_transaction_ops(r#"[{:user/tags #{"a""#).is_err());
}

#[test]
fn test_legacy_parse_transaction_rejects_extended_ops() {
    assert!(parse_transaction(r#"[[:db/cas 1 :a nil "x"]]"#).is_err());
    assert!(parse_transaction(r#"[[:db/retractEntity 1]]"#).is_err());
    assert!(parse_transaction(r#"[[:db/retractRange 1 :a 10 20]]"#).is_err());
}

#[test]
fn test_legacy_parse_transaction_rejects_tempids_lookup_refs_and_nested_maps() {
    assert!(parse_transaction(r#"[[:db/add -1 :a "x"]]"#).is_err());
    assert!(parse_transaction(r#"[[:db/add [:u/email "a@b.com"] :a "x"]]"#).is_err());
    assert!(parse_transaction(r#"[{:user/name "NoId"}]"#).is_err());
    assert!(parse_transaction(r#"[{:db/id 1 :user/addr {:city "PHX"}}]"#).is_err());
}
