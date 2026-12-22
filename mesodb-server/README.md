# mesodb-server

Standalone HTTP and Apache Arrow Flight gRPC server for `mesodb-core`.

`mesodb-server` exposes a `MesoDb` instance over:

- **HTTP (Axum):** EDN-first content negotiation (`application/edn` by default, with `application/json` and `text/plain` tabular support on query endpoints), optional Bearer token authentication, and layered CLI / environment / TOML configuration.
- **Arrow Flight gRPC (Tonic):** Columnar ingestion (`do_put`), streamed Arrow `RecordBatch` queries (`do_get`, `get_flight_info`), and administrative actions (`flush`, `compact`, `evict`).

## Documentation

- Online API docs: [docs.rs/mesodb-server](https://docs.rs/mesodb-server)
- Local docs: `cargo doc -p mesodb-server --no-deps --open`

## Running the Server

```bash
cargo install mesodb-server
mesodb-server --data-dir ./data/mesodb
```

By default, the server binds HTTP to `127.0.0.1:8080` and Arrow Flight to `127.0.0.1:50051`. Run `mesodb-server --help` to see all CLI flags and configuration options.

## Basic Usage

### HTTP Endpoints

- `GET /health`, `GET /ready` — Liveness and readiness probes
- `POST /api/v1/schema` — Define schema attributes
- `POST /api/v1/transact` — Commit EDN or JSON transactions
- `POST /api/v1/query` — Execute Datalog queries (supports `as_of`, `as_of_tx`, `history`, `rules`, and `inputs`)
- `POST /api/v1/explain` — Inspect the query execution plan
- `POST /api/v1/with` — Run a query against a zero-IO speculative transaction
- `POST /api/v1/flush`, `POST /api/v1/compact` — Storage maintenance
- `DELETE /api/v1/entities/{id}` — Physically evict an entity across all storage tiers

### Example (EDN over HTTP)

```bash
curl -X POST http://127.0.0.1:8080/api/v1/transact \
  -H "Content-Type: application/edn" \
  -d '[[:db/add 1 :user/name "Alice"]]'

curl -X POST http://127.0.0.1:8080/api/v1/query \
  -H "Content-Type: application/edn" \
  -d '[:find ?name . :where [1 :user/name ?name]]'
```

### Example (JSON over HTTP)

```bash
curl -X POST http://127.0.0.1:8080/api/v1/query \
  -H "Content-Type: application/json" \
  -H "Accept: application/json" \
  -d '{"query": "[:find ?name :where [?e :user/name ?name]]"}'
```

## License

Licensed under either of:

* Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
* MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.

This license does not grant permission to use the `MesoDB` name or logo to brand third-party forks or hosted services.

## Contribution

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
