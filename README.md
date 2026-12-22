# MesoDB

MesoDB is an EDN-flavored, bitemporal Datalog database written in Rust.

It stores facts as bitemporal datoms—tracking both transaction time and valid time—and supports point-in-time (`as_of`) snapshots, full audit history queries, pull patterns, recursive rules, and zero-IO speculative transactions (`with`).

Under the hood, MesoDB uses a write-ahead log (WAL), an in-memory Arrow `MemTable` and overlay, copy-on-write 4 KiB B+Tree covering indexes (`EAVT`, `AEVT`, `AVET`, `VAET`), Roaring bitmaps, and Apache Parquet files for compacted historical storage.

## Workspace Crates

Published to crates.io:

- `mesodb-core` — Embedded database engine, storage layer, and Datalog query planner.
- `mesodb-server` — Standalone HTTP (EDN/JSON) and Apache Arrow Flight gRPC server.
- `mesodb-edn-macros` — `edn!` and `query!` macros with compile-time validation and `Edn` runtime types.
- `mesodb-edn-macros-impl` — Internal procedural macro implementation for `mesodb-edn-macros`.
- `mesodb-bench` — Benchmark suite for the workspace.

Internal workspace crates:

- `mesodb-cli` — Interactive CLI client (work in progress).
- `mesodb-doc` — Terminal documentation viewer used by the CLI.

## Documentation

API documentation for each published crate is available on docs.rs:

- [mesodb-core](https://docs.rs/mesodb-core)
- [mesodb-server](https://docs.rs/mesodb-server)
- [mesodb-edn-macros](https://docs.rs/mesodb-edn-macros)

To build and open the documentation locally from this repository:

```bash
cargo doc --workspace --no-deps --open
```

## Quick Start

### Embedded Library (`mesodb-core`)

```rust
use mesodb_core::{Config, MesoDb, SchemaMap};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = MesoDb::open("./data/demo.db", SchemaMap::new(), Config::balanced())?;

    db.transact_edn(r#"[[:db/add 1 :user/name "Alice"] [:db/add 1 :user/age 30]]"#)
        .await?;

    let result = db
        .query_edn("[:find ?name ?age :where [?e :user/name ?name] [?e :user/age ?age]]")
        .await?;
    println!("{result}");

    db.shutdown().await?;
    Ok(())
}
```

### Standalone Server (`mesodb-server`)

Start the server (defaults to `127.0.0.1:8080` for HTTP and `127.0.0.1:50051` for Arrow Flight):

```bash
cargo run --release --bin mesodb-server
```

Transact and query using EDN over HTTP:

```bash
curl -X POST http://127.0.0.1:8080/api/v1/transact \
  -H "Content-Type: application/edn" \
  -d '[[:db/add 1 :user/name "Alice"] [:db/add 1 :user/age 30]]'

curl -X POST http://127.0.0.1:8080/api/v1/query \
  -H "Content-Type: application/edn" \
  -d '[:find ?name ?age :where [?e :user/name ?name] [?e :user/age ?age]]'
```

## License

Licensed under either of:

* Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
* MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.

This license does not grant permission to use the `MesoDB` name or logo to brand third-party forks or hosted services.

## Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
