// mesodb-core/src/parser_tests.rs

use super::*;

#[test]
fn test_parse_basic_id_0() {
    let q = r#"[:find ?name :where [?e :user/name ?name]]"#;
    let ast = parse_query(q).unwrap();
    assert_eq!(ast.find, vec![FindSpec::Variable("?name".into())]);
    assert_eq!(ast.where_clauses.len(), 1);
}

#[test]
fn test_parse_basic_id_1() {
    let q = r#"[:find ?e :where [?e :meso/id 1001]]"#;
    let ast = parse_query(q).unwrap();
    assert_eq!(ast.find.len(), 1);
    if let WhereClause::DataPattern { a, v, .. } = &ast.where_clauses[0] {
        assert_eq!(a, &Term::Keyword(":meso/id".into()));
        assert_eq!(v, &Term::Integer(1001));
    } else {
        panic!("Expected DataPattern");
    }
}

#[test]
fn test_parse_basic_id_2_with_in() {
    let q = r#"[:find ?e :in $ ?id :where [?e :meso/id ?id]]"#;
    let ast = parse_query(q).unwrap();
    let in_vars = ast.in_vars.as_ref().unwrap();
    assert_eq!(in_vars[0], InSpec::DataSource("$".into()));
    assert_eq!(in_vars[1], InSpec::Variable("?id".into()));
}

#[test]
fn test_parse_predicate_string() {
    let q = r#"[:find ?e :where [?e :user/email "alice@test.com"]]"#;
    let ast = parse_query(q).unwrap();
    if let WhereClause::DataPattern { v, .. } = &ast.where_clauses[0] {
        assert_eq!(v, &Term::String("alice@test.com".into()));
    }
}

#[test]
fn test_parse_pull_simple() {
    let q = r#"[:find (pull ?e [:user/name :user/email]) :where [?e :meso/id 1]]"#;
    let ast = parse_query(q).unwrap();
    if let FindSpec::Pull(var, pat) = &ast.find[0] {
        assert_eq!(var, "?e");
        assert_eq!(pat.0.len(), 2);
    }
}

#[test]
fn test_parse_datomic_pull_syntax() {
    let q = r#"
            [:find (pull ?order [:order/id
                                 {:order/customer [:customer/name]}
                                 {:order/items [:item/qty {:item/product [*]}]}])
             :where [?order :order/id "123"]]
        "#;
    let ast = parse_query(q).unwrap();
    let find_term = &ast.find[0];
    if let FindSpec::Pull(var, pattern) = find_term {
        assert_eq!(var, "?order");
        assert_eq!(pattern.0.len(), 3);
        assert_eq!(pattern.0[0], PullAttribute::Simple(":order/id".into()));
        assert_eq!(
            pattern.0[1],
            PullAttribute::Map(
                ":order/customer".into(),
                PullPattern(vec![PullAttribute::Simple(":customer/name".into())])
            )
        );
        assert_eq!(
            pattern.0[2],
            PullAttribute::Map(
                ":order/items".into(),
                PullPattern(vec![
                    PullAttribute::Simple(":item/qty".into()),
                    PullAttribute::Map(
                        ":item/product".into(),
                        PullPattern(vec![PullAttribute::Wildcard])
                    )
                ])
            )
        );
    } else {
        panic!("Expected Pull term");
    }
}

#[test]
fn test_parse_ruleset() {
    let rules = r#"
        [
            [(ancestor ?child ?parent)
             [?child :person/parent ?parent]]

            [(ancestor ?child ?ancestor)
             [?child :person/parent ?parent]
             (ancestor ?parent ?ancestor)]
        ]
        "#;
    let ruleset = parse_ruleset(rules).unwrap();
    assert_eq!(ruleset.rules.len(), 2);
    assert_eq!(ruleset.rules[0].head.name, "ancestor");
    assert_eq!(ruleset.rules[0].body.len(), 1);
    assert_eq!(ruleset.rules[1].body.len(), 2);
}
