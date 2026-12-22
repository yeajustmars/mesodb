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

Licensed under either of:

* Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
* MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.

This license does not grant permission to use the `MesoDB` name or logo to brand third-party forks or hosted services.

## Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
