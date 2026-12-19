# mesodb-bench

Benchmark suite for the MesoDB workspace.

This crate contains benchmarks for `mesodb-core` and `mesodb-server` and is not intended for use as a library dependency.

## Documentation

For engine and server documentation, see:

- [docs.rs/mesodb-core](https://docs.rs/mesodb-core)
- [docs.rs/mesodb-server](https://docs.rs/mesodb-server)

## Running Benchmarks

From the MesoDB workspace root:

```bash
cargo bench -p mesodb-bench
```

## License

Licensed under `AGPL-3.0-only`.
