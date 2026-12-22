# mesodb-core

Embedded bitemporal Datalog database engine for Rust.

`mesodb-core` provides the `MesoDb` handle, schema registry, single-writer transactor, lock-free MVCC `WorldView` snapshots, Datalog parser and query planner, Pull engine, and storage layer (WAL, B+Tree covering indexes, Roaring bitmaps, and Parquet compaction).

## Documentation

- Online API docs: [docs.rs/mesodb-core](https://docs.rs/mesodb-core)
- Local docs: `cargo doc -p mesodb-core --no-deps --open`

## Installation

```toml
[dependencies]
mesodb-core = "0.2.2"
tokio = { version = "1", features = ["full"] }
```

## Basic Usage

```rust
use mesodb_core::{Config, MesoDb, SchemaMap};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Profiles: Config::embedded(), Config::balanced(), Config::server()
    let db = MesoDb::open("./data/app.db", SchemaMap::new(), Config::balanced())?;

    // Transact facts using EDN (supports tempids, lookup refs, CAS, retractions)
    db.transact_edn(r#"[{:db/id "alice" :user/name "Alice" :user/age 30}]"#)
        .await?;

    // Query and serialize directly to EDN, JSON, Arrow RecordBatches, or native Rust Values
    let edn = db
        .query_edn("[:find ?name ?age :where [?e :user/name ?name] [?e :user/age ?age]]")
        .await?;
    println!("{edn}");

    // Evaluate a zero-IO speculative transaction without mutating the database
    let spec = db.with_edn(r#"[[:db/add 1000000 :user/age 31]]"#)?;
    let spec_res = spec
        .query_edn("[:find ?age . :where [?e :user/name \"Alice\"] [?e :user/age ?age]]")
        .await?;
    println!("Speculative age: {spec_res}");

    // Query full audit history
    let history = db
        .history_edn("[:find ?e ?v ?tx ?op :where [?e :user/name ?v ?tx ?op]]")
        .await?;
    println!("{history}");

    db.shutdown().await?;
    Ok(())
}
```

## License

Licensed under either of:

* Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
* MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.

This license does not grant permission to use the `MesoDB` name or logo to brand third-party forks or hosted services.

## Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
