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
