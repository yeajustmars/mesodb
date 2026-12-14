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
        assert_eq!(
            pattern.0[0],
            PullAttribute::Simple(PullAttrSpec::simple(":order/id"))
        );
        assert_eq!(
            pattern.0[1],
            PullAttribute::Map(
                PullAttrSpec::simple(":order/customer"),
                PullRecursion::SubPattern(PullPattern(vec![PullAttribute::Simple(
                    PullAttrSpec::simple(":customer/name")
                )]))
            )
        );
        assert_eq!(
            pattern.0[2],
            PullAttribute::Map(
                PullAttrSpec::simple(":order/items"),
                PullRecursion::SubPattern(PullPattern(vec![
                    PullAttribute::Simple(PullAttrSpec::simple(":item/qty")),
                    PullAttribute::Map(
                        PullAttrSpec::simple(":item/product"),
                        PullRecursion::SubPattern(PullPattern(vec![PullAttribute::Wildcard]))
                    )
                ]))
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

#[test]
fn test_parse_find_shapes_and_parametric_aggregates() {
    let scalar = parse_query("[:find (max ?s) . :where [?e :emp/salary ?s]]").unwrap();
    assert_eq!(scalar.find_shape, FindReturnShape::Scalar);
    assert_eq!(
        scalar.find,
        vec![FindSpec::Aggregate {
            func: "max".into(),
            arg: "?s".into(),
            param: None,
        }]
    );

    let coll = parse_query("[:find [?name ...] :where [?e :user/name ?name]]").unwrap();
    assert_eq!(coll.find_shape, FindReturnShape::Collection);
    assert_eq!(coll.find, vec![FindSpec::Variable("?name".into())]);

    let tup = parse_query("[:find [?name ?age] :where [?e :user/name ?name] [?e :user/age ?age]]")
        .unwrap();
    assert_eq!(tup.find_shape, FindReturnShape::Tuple);
    assert_eq!(
        tup.find,
        vec![
            FindSpec::Variable("?name".into()),
            FindSpec::Variable("?age".into()),
        ]
    );

    let param_agg =
        parse_query("[:find (min 3 ?x) (max 5 ?x) (sample 10 ?x) :where [?e :v ?x]]").unwrap();
    assert_eq!(
        param_agg.find,
        vec![
            FindSpec::Aggregate {
                func: "min".into(),
                arg: "?x".into(),
                param: Some(3),
            },
            FindSpec::Aggregate {
                func: "max".into(),
                arg: "?x".into(),
                param: Some(5),
            },
            FindSpec::Aggregate {
                func: "sample".into(),
                arg: "?x".into(),
                param: Some(10),
            },
        ]
    );

    assert!(parse_query("[:find (min 0 ?x) :where [?e :v ?x]]").is_err());
}

#[test]
fn test_parse_clauses_keys_with_modifiers() {
    let q = r#"
        [:find ?name ?age
         :keys name age
         :with ?e
         :in $ $past %
         :where
         [$past ?e :user/name ?name]
         [?e :user/age ?age]
         :order-by [[?age :desc] [?name :asc]]
         :limit 10
         :offset 5
         :timeout 2500]
    "#;
    let ast = parse_query(q).unwrap();
    assert_eq!(
        ast.return_keys,
        Some(ReturnKeys::Keys(vec!["name".into(), "age".into()]))
    );
    assert_eq!(ast.with_vars, vec!["?e".to_string()]);
    assert_eq!(
        ast.in_vars,
        Some(vec![
            InSpec::DataSource("$".into()),
            InSpec::DataSource("$past".into()),
            InSpec::DataSource("%".into()),
        ])
    );
    assert_eq!(
        ast.order_by,
        vec![
            ("?age".into(), SortDir::Desc),
            ("?name".into(), SortDir::Asc),
        ]
    );
    assert_eq!(ast.limit, Some(10));
    assert_eq!(ast.offset, Some(5));
    assert_eq!(ast.timeout_ms, Some(2500));

    if let WhereClause::DataPattern { src, e, a, v, .. } = &ast.where_clauses[0] {
        assert_eq!(src.as_deref(), Some("$past"));
        assert_eq!(e, &Term::Variable("?e".into()));
        assert_eq!(a, &Term::Keyword(":user/name".into()));
        assert_eq!(v, &Term::Variable("?name".into()));
    } else {
        panic!("Expected DataPattern");
    }

    let strs_q = parse_query("[:find ?a :strs alpha :where [?e :x ?a]]").unwrap();
    assert_eq!(
        strs_q.return_keys,
        Some(ReturnKeys::Strs(vec!["alpha".into()]))
    );

    let syms_q = parse_query("[:find ?a :syms alpha :where [?e :x ?a]]").unwrap();
    assert_eq!(
        syms_q.return_keys,
        Some(ReturnKeys::Syms(vec!["alpha".into()]))
    );
}

#[test]
fn test_parse_literals_lookup_refs_and_logic() {
    let q = r#"
        [:find ?n
         :where
         [[:user/email "a@b.com"] :user/name ?n]
         [?e :event/at #inst "2026-01-15T12:00:00Z"]
         [?e :event/id #uuid "550e8400-e29b-41d4-a716-446655440000"]
         (or (and [?e :a 1] [?e :b 2]) [?e :c 3])
         [(missing? $ ?e :deleted)]
         [(not= ?n "Admin")]
         [(ground [1 2 3]) [?x ...]]]
    "#;
    let ast = parse_query(q).unwrap();
    assert_eq!(ast.where_clauses.len(), 7);

    if let WhereClause::DataPattern { e, .. } = &ast.where_clauses[0] {
        assert_eq!(
            e,
            &Term::LookupRef(
                ":user/email".into(),
                Box::new(Term::String("a@b.com".into()))
            )
        );
    } else {
        panic!("Expected LookupRef DataPattern");
    }

    assert!(matches!(
        &ast.where_clauses[1],
        WhereClause::DataPattern {
            v: Term::Timestamp(_),
            ..
        }
    ));
    assert!(matches!(
        &ast.where_clauses[2],
        WhereClause::DataPattern {
            v: Term::Uuid([0x55, 0x0e, 0x84, 0x00, ..]),
            ..
        }
    ));
    assert!(matches!(
        &ast.where_clauses[3],
        WhereClause::Or { clauses, .. } if matches!(clauses.first(), Some(WhereClause::And(_)))
    ));
    assert!(matches!(
        &ast.where_clauses[4],
        WhereClause::Function { fn_name, binding: None, .. } if fn_name == "missing?"
    ));
    assert!(matches!(
        &ast.where_clauses[5],
        WhereClause::Function { fn_name, .. } if fn_name == "not="
    ));
    assert!(matches!(
        &ast.where_clauses[6],
        WhereClause::Function {
            fn_name,
            binding: Some(Binding::Collection(v)),
            ..
        } if fn_name == "ground" && v == "?x"
    ));
}

#[test]
fn test_parse_nested_subquery_and_multi_db_numbered() {
    let q = r#"
        [:find ?dept ?max_s
         :in $1 $2
         :where
         [$1 ?e :emp/dept ?dept]
         [(q [:find (max ?s) :in $ ?d :where [?p :emp/dept ?d] [?p :emp/salary ?s]] $2 ?dept) [[?max_s]]]]
    "#;
    let ast = parse_query(q).unwrap();
    assert_eq!(
        ast.in_vars,
        Some(vec![
            InSpec::DataSource("$1".into()),
            InSpec::DataSource("$2".into()),
        ])
    );
    match &ast.where_clauses[1] {
        WhereClause::Subquery {
            query,
            inputs,
            binding,
        } => {
            assert_eq!(query.find.len(), 1);
            assert_eq!(
                inputs,
                &vec![
                    Term::DataSource("$2".into()),
                    Term::Variable("?dept".into()),
                ]
            );
            assert_eq!(binding, &Binding::Relation(vec!["?max_s".into()]));
        }
        other => panic!("Expected Subquery, got {other:?}"),
    }
}

#[test]
fn test_parse_span_diagnostics() {
    let bad = "[:find ?e\n :where [?e :user/name";
    let err = parse_query(bad).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("line 2"),
        "Expected line 2 in span error, got: {msg}"
    );
    assert!(
        msg.contains("col "),
        "Expected column in span error, got: {msg}"
    );

    let bad_uuid = r#"[:find ?e :where [?e :id #uuid "not-a-uuid"]]"#;
    let err2 = parse_query(bad_uuid).unwrap_err().to_string();
    assert!(err2.contains("line 1") && err2.contains("col "));
}

#[test]
fn test_parse_pull_reverse_options_and_recursion() {
    let q = r#"
        [:find (pull ?e [:db/id
                         :limit/max
                         [:user/name :as :name :default "Anon"]
                         [:user/tags :as "tag list" :limit 5 :default []]
                         :employee/_manager
                         {[:employee/_manager :as :reports :limit 10] [:employee/name]}
                         {:node/parent ... :node/child 3 :node/leaf 0}])
         :where [?e :user/name ?n]]
    "#;
    let ast = parse_query(q).unwrap();
    let FindSpec::Pull(var, pattern) = &ast.find[0] else {
        panic!("Expected Pull");
    };
    assert_eq!(var, "?e");
    assert_eq!(pattern.0.len(), 9);

    assert_eq!(
        pattern.0[0],
        PullAttribute::Simple(PullAttrSpec::simple(":db/id"))
    );
    assert_eq!(
        pattern.0[1],
        PullAttribute::Simple(PullAttrSpec::simple(":limit/max"))
    );
    assert_eq!(
        pattern.0[2],
        PullAttribute::Simple(PullAttrSpec {
            ident: ":user/name".into(),
            is_reverse: false,
            alias: Some(":name".into()),
            default: Some(Term::String("Anon".into())),
            limit: None,
        })
    );
    assert_eq!(
        pattern.0[3],
        PullAttribute::Simple(PullAttrSpec {
            ident: ":user/tags".into(),
            is_reverse: false,
            alias: Some("tag list".into()),
            default: Some(Term::Vector(vec![])),
            limit: Some(5),
        })
    );
    assert_eq!(
        pattern.0[4],
        PullAttribute::Simple(PullAttrSpec {
            ident: ":employee/_manager".into(),
            is_reverse: true,
            alias: None,
            default: None,
            limit: None,
        })
    );
    if let PullAttribute::Simple(ref rev_spec) = pattern.0[4] {
        assert_eq!(rev_spec.forward_ident(), ":employee/manager");
    }

    assert_eq!(
        pattern.0[5],
        PullAttribute::Map(
            PullAttrSpec {
                ident: ":employee/_manager".into(),
                is_reverse: true,
                alias: Some(":reports".into()),
                default: None,
                limit: Some(10),
            },
            PullRecursion::SubPattern(PullPattern(vec![PullAttribute::Simple(
                PullAttrSpec::simple(":employee/name")
            )])),
        )
    );
    assert_eq!(
        pattern.0[6],
        PullAttribute::Map(
            PullAttrSpec::simple(":node/parent"),
            PullRecursion::Unbounded
        )
    );
    assert_eq!(
        pattern.0[7],
        PullAttribute::Map(
            PullAttrSpec::simple(":node/child"),
            PullRecursion::Bounded(3)
        )
    );
    assert_eq!(
        pattern.0[8],
        PullAttribute::Map(
            PullAttrSpec::simple(":node/leaf"),
            PullRecursion::Bounded(0)
        )
    );

    // Top-level single option vector form
    let single_opt =
        parse_query(r#"[:find (pull ?e [:user/name :as :name :default "Anon"]) :where [?e :a 1]]"#)
            .unwrap();
    let FindSpec::Pull(_, single_pat) = &single_opt.find[0] else {
        panic!("Expected Pull");
    };
    assert_eq!(single_pat.0.len(), 1);
    assert_eq!(
        single_pat.0[0],
        PullAttribute::Simple(PullAttrSpec {
            ident: ":user/name".into(),
            is_reverse: false,
            alias: Some(":name".into()),
            default: Some(Term::String("Anon".into())),
            limit: None,
        })
    );

    // Error cases
    assert!(parse_query(r#"[:find (pull ?e [:u/_]) :where [?e :a 1]]"#).is_err());
    assert!(parse_query(r#"[:find (pull ?e [[:u/tag :limit -1]]) :where [?e :a 1]]"#).is_err());
    assert!(parse_query(r#"[:find (pull ?e [{:u/parent -2}]) :where [?e :a 1]]"#).is_err());
    assert!(
        parse_query(r#"[:find (pull ?e [[:u/name :as :a :as :b]]) :where [?e :a 1]]"#).is_err()
    );
    assert!(
        parse_query(r#"[:find (pull ?e [:u/name :as :n :u/email]) :where [?e :a 1]]"#).is_err()
    );
}
