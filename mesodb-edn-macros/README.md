# mesodb-edn-macros

Runtime EDN value types and compile-time `edn!` and `query!` macros for MesoDB.

- `edn!` parses EDN literals with `~{expr}` Rust value interpolation into `Edn`.
- `query!` parses and validates Datalog queries at compile time—verifying `:find` / `:in` / `:where` structure and ensuring `:find` variables are bound—and produces a typed `Query<Args>`.

## Documentation

- Online API docs: [docs.rs/mesodb-edn-macros](https://docs.rs/mesodb-edn-macros)
- Local docs: `cargo doc -p mesodb-edn-macros --no-deps --open`

## Installation

```toml
[dependencies]
mesodb-edn-macros = "0.2.2"
```

## Basic Usage

```rust
use mesodb_edn_macros::{Edn, edn, query};

let user_name = "Alice";
let tx: Edn = edn!([
    {:db/id "alice" :user/name ~{user_name} :user/age 30}
]);

let q = query!([
    :find ?e ?name
    :in $ ?min-age
    :where
    [?e :user/name ?name]
    [?e :user/age ?age]
    [(>= ?age ?min-age)]
]);

let edn_ast: &Edn = q.as_edn();
```

## License

Licensed under `AGPL-3.0-only`.
