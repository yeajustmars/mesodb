// mesodb-core/src/config_tests.rs

use super::*;

#[test]
fn test_embedded_profile_limits() {
    let config = Config::embedded();
    assert_eq!(config.storage.memtable_max_bytes, 16 * 1024 * 1024);
    assert_eq!(config.compactor.worker_threads, 1);
    assert_eq!(config.compactor.backpressure_threshold, 2);
}

#[test]
fn test_server_profile_limits() {
    let config = Config::server();
    assert_eq!(config.storage.memtable_max_bytes, 512 * 1024 * 1024);
    assert_eq!(config.storage.wal_sync_mode, WalSyncMode::Background);
    assert_eq!(config.compactor.worker_threads, 8);
}

#[test]
fn test_parse_toml_config() {
    let toml_str = r#"
        [storage]
        memtable_max_rows = 100000
        memtable_max_bytes = 134217728
        wal_sync_mode = "background"
        allow_jit_schema = false

        [compactor]
        worker_threads = 4
        backpressure_threshold = 20
        "#;

    let config = Config::from_toml(toml_str).unwrap();

    assert_eq!(config.storage.memtable_max_rows, 100_000);
    assert_eq!(config.storage.memtable_max_bytes, 134_217_728); // 128 MB
    assert_eq!(config.storage.wal_sync_mode, WalSyncMode::Background);
    assert!(!config.storage.allow_jit_schema);

    assert_eq!(config.compactor.worker_threads, 4);
    assert_eq!(config.compactor.backpressure_threshold, 20);
}

#[test]
fn test_partial_toml_config_uses_defaults() {
    let toml_str = r#"
        [compactor]
        worker_threads = 8
        "#;

    let config = Config::from_toml(toml_str).unwrap();

    // Should use defaults (Balanced) for everything missing
    assert_eq!(config.storage.memtable_max_rows, 50_000);
    assert_eq!(config.storage.wal_sync_mode, WalSyncMode::Strict);

    // Should use the explicitly provided values
    assert_eq!(config.compactor.worker_threads, 8);
    assert_eq!(config.compactor.backpressure_threshold, 10);
}
