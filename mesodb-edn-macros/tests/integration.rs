use mesodb_edn_macros::{Edn, Query, edn, query};

#[test]
fn edn_data_and_interpolation() {
    let username = "Ada";
    let age = 36i64;

    let tx = edn! {
        [{:user/name ~{username}
          :user/age ~{age + 1}
          :user/roles #{:role/admin :role/dev}
          :user/active true}]
    };

    match tx {
        Edn::Vector(items) => assert_eq!(items.len(), 1),
        _ => panic!("expected vector"),
    }
}

#[test]
fn validated_datalog_query_with_arity() {
    let min_age = 21i64;

    // `:in $ ?id ?name` -> Query<(Edn, Edn)>
    let q: Query<(Edn, Edn)> = query! {
        [:find (pull ?e [*])
         :in $ ?id ?name
         :where (or [?e :user/id ?id]
                    [?e :user/name ?name])
                [?e :user/age ?age]
                [(>= ?age ~{min_age})]]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_basic_eav_join_and_wildcard() {
    // `_` acts as an anonymous wildcard; no `:in` clause -> Query<()>
    let q: Query<()> = query! {
        [:find ?e ?name
         :where [?e :user/name ?name]
                [?e :user/verified _]]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_find_specs_scalar_collection_tuple() {
    // Scalar find spec: `:find ?name .`
    let scalar: Query<(Edn,)> = query! {
        [:find ?name .
         :in $ ?id
         :where [?e :user/id ?id]
                [?e :user/name ?name]]
    };

    // Collection find spec: `:find [?e ...]`
    let collection: Query<()> = query! {
        [:find [?e ...]
         :where [?e :user/active true]]
    };

    // Tuple find spec: `:find [?name ?email]`
    let tuple: Query<(Edn,)> = query! {
        [:find [?name ?email]
         :in $ ?id
         :where [?e :user/id ?id]
                [?e :user/name ?name]
                [?e :user/email ?email]]
    };

    assert!(matches!(scalar.as_edn(), Edn::Vector(_)));
    assert!(matches!(collection.as_edn(), Edn::Vector(_)));
    assert!(matches!(tuple.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_aggregates() {
    let q: Query<()> = query! {
        [:find ?category (count ?item) (sum ?price) (avg ?price) (min ?price) (max ?price)
         :where [?item :item/category ?category]
                [?item :item/price ?price]]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_pull_nested_and_reverse_lookup() {
    // Forward join `{:user/org [...]}` and reverse lookup `{:order/_customer [...]}`
    let q: Query<(Edn,)> = query! {
        [:find (pull ?e [:user/name
                         {:user/org [:org/name :org/tier]}
                         {:order/_customer [:order/id :order/total]}])
         :in $ ?email
         :where [?e :user/email ?email]]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_predicates_and_expression_bindings() {
    let min_total = 100.0f64;

    let q: Query<()> = query! {
        [:find ?e ?nick ?total
         :where [?e :order/subtotal ?sub]
                [?e :order/tax ?tax]
                [(+ ?sub ?tax) ?total]
                [(>= ?total ~{min_total})]
                [(get-else $ ?e :order/nickname "standard") ?nick]]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_negation_not_and_not_join() {
    let q: Query<()> = query! {
        [:find ?e ?name
         :where [?e :user/name ?name]
                (not [?e :user/banned true])
                (not-join [?e]
                  [?d :dispute/user ?e]
                  [?d :dispute/status :dispute.status/open])]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_disjunction_or_and_or_join() {
    let q: Query<()> = query! {
        [:find ?e
         :where [?e :user/active true]
                (or [?e :user/role :role/admin]
                    (and [?e :user/role :role/editor]
                         [?e :user/verified true]))
                (or-join [?e]
                  [?e :user/plan :plan/pro]
                  (and [?g :group/member ?e]
                       [?g :group/plan :plan/enterprise]))]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_collection_tuple_and_relation_in_bindings() {
    // 3 input bindings after `$`: collection, tuple, and relation -> Query<(Edn, Edn, Edn)>
    let q: Query<(Edn, Edn, Edn)> = query! {
        [:find ?e ?status
         :in $ [?status ...] [?min-total ?max-total] [[?region ?currency]]
         :where [?e :order/status ?status]
                [?e :order/total ?total]
                [?e :order/region ?region]
                [?e :order/currency ?currency]
                [(>= ?total ?min-total)]
                [(<= ?total ?max-total)]]
    };

    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn datalog_recursive_rules_with_percent_input() {
    // Rules passed via `%` alongside `?root` -> Query<(Edn, Edn)>
    let rules = edn! {
        [[(ancestor ?a ?b)
          [?a :person/parent ?b]]
         [(ancestor ?a ?b)
          [?a :person/parent ?mid]
          (ancestor ?mid ?b)]]
    };

    let q: Query<(Edn, Edn)> = query! {
        [:find ?descendant
         :in $ % ?root
         :where (ancestor ?root ?descendant)]
    };

    assert!(matches!(rules, Edn::Vector(_)));
    assert!(matches!(q.as_edn(), Edn::Vector(_)));
}

#[test]
fn xtdb_style_tagged_literals_and_map_query() {
    let limit = 25i64;
    let cutoff = "2026-01-01T00:00:00Z";

    // XTDB 1.x map-form query with `:order-by`, `:limit`, `:offset`, and `#inst`
    let xtdb_q = edn! {
        {:find [?e ?created]
         :where [[?e :event/type :event.type/signup]
                 [?e :event/created-at ?created]
                 [(>= ?created #inst ~{cutoff})]]
         :order-by [[?created :desc]]
         :limit ~{limit}
         :offset 0}
    };

    assert!(matches!(xtdb_q, Edn::Map(_)));
}
