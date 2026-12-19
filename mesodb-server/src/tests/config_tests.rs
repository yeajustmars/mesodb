// mesodb-server/src/config_tests.rs

use super::*;
use std::collections::HashMap;

fn map_lookup(entries: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
    let map: HashMap<String, String> = entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    move |k: &str| map.get(k).cloned()
}

#[test]
fn test_defaults() {
    let cfg = ServerConfig::load_from(CliArgs::default(), map_lookup(&[])).unwrap();

    assert_eq!(cfg.data_dir, PathBuf::from("./data/mesodb"));
    assert_eq!(
        cfg.http_addr,
        "127.0.0.1:8080".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(
        cfg.flight_addr,
        "127.0.0.1:50051".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(cfg.storage_profile, Profile::Balanced);
    assert_eq!(cfg.wal_sync_mode, WalSyncMode::Strict);
    assert_eq!(cfg.api_key, None);
    assert_eq!(cfg.max_body_bytes, 33_554_432);
    assert_eq!(cfg.default_query_timeout_ms, 30_000);
    assert!(cfg.allow_jit_schema);
    assert_eq!(cfg.db_file_path(), PathBuf::from("./data/mesodb/mesodb.db"));
}

#[test]
fn test_layered_precedence_cli_over_env_over_toml_over_default() {
    let dir = tempfile::tempdir().unwrap();
    let toml_path = dir.path().join("mesodb.toml");
    std::fs::write(
        &toml_path,
        r#"
data_dir = "/toml/data"
http_addr = "127.0.0.1:9000"
flight_addr = "127.0.0.1:59000"
max_body_bytes = 1048576
allow_jit_schema = false
"#,
    )
    .unwrap();

    let env = map_lookup(&[
        ("MESODB_HTTP_ADDR", "127.0.0.1:9100"),
        ("MESODB_DATA_DIR", "/env/data"),
    ]);

    let cli = CliArgs {
        config: Some(toml_path),
        http_addr: Some("127.0.0.1:9200".to_string()),
        ..CliArgs::default()
    };

    let cfg = ServerConfig::load_from(cli, env).unwrap();

    // CLI wins over Env & TOML
    assert_eq!(
        cfg.http_addr,
        "127.0.0.1:9200".parse::<SocketAddr>().unwrap()
    );
    // Env wins over TOML
    assert_eq!(cfg.data_dir, PathBuf::from("/env/data"));
    // TOML wins over Default
    assert_eq!(
        cfg.flight_addr,
        "127.0.0.1:59000".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(cfg.max_body_bytes, 1_048_576);
    assert!(!cfg.allow_jit_schema);
    // Default when unset in all layers
    assert_eq!(cfg.default_query_timeout_ms, 30_000);
    assert_eq!(cfg.storage_profile, Profile::Balanced);
    assert_eq!(cfg.wal_sync_mode, WalSyncMode::Strict);
    assert_eq!(cfg.api_key, None);
}

#[test]
fn test_server_profile_inherits_background_wal_unless_overridden() {
    let cfg_inherited = ServerConfig::load_from(
        CliArgs {
            storage_profile: Some("server".to_string()),
            ..CliArgs::default()
        },
        map_lookup(&[]),
    )
    .unwrap();
    assert_eq!(cfg_inherited.storage_profile, Profile::Server);
    assert_eq!(cfg_inherited.wal_sync_mode, WalSyncMode::Background);
    assert_eq!(
        cfg_inherited.to_core_config().storage.wal_sync_mode,
        WalSyncMode::Background
    );

    let cfg_overridden = ServerConfig::load_from(
        CliArgs {
            storage_profile: Some("SERVER".to_string()),
            ..CliArgs::default()
        },
        map_lookup(&[("MESODB_WAL_SYNC_MODE", "strict")]),
    )
    .unwrap();
    assert_eq!(cfg_overridden.storage_profile, Profile::Server);
    assert_eq!(cfg_overridden.wal_sync_mode, WalSyncMode::Strict);
    assert_eq!(
        cfg_overridden.to_core_config().storage.wal_sync_mode,
        WalSyncMode::Strict
    );
}

#[test]
fn test_invalid_config_rejections() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Unknown TOML key rejected by deny_unknown_fields
    let bad_toml = dir.path().join("bad.toml");
    std::fs::write(&bad_toml, "unknown_key = 123\n").unwrap();
    assert!(
        ServerConfig::load_from(
            CliArgs {
                config: Some(bad_toml),
                ..CliArgs::default()
            },
            map_lookup(&[]),
        )
        .is_err()
    );

    // 2. Missing --config file
    assert!(
        ServerConfig::load_from(
            CliArgs {
                config: Some(dir.path().join("does-not-exist.toml")),
                ..CliArgs::default()
            },
            map_lookup(&[]),
        )
        .is_err()
    );

    // 3. max_body_bytes = 0
    assert!(
        ServerConfig::load_from(
            CliArgs {
                max_body_bytes: Some(0),
                ..CliArgs::default()
            },
            map_lookup(&[]),
        )
        .is_err()
    );

    // 4. default_query_timeout_ms = 0
    assert!(
        ServerConfig::load_from(
            CliArgs {
                default_query_timeout_ms: Some(0),
                ..CliArgs::default()
            },
            map_lookup(&[]),
        )
        .is_err()
    );

    // 5. Whitespace-only api_key
    assert!(
        ServerConfig::load_from(
            CliArgs {
                api_key: Some("   ".to_string()),
                ..CliArgs::default()
            },
            map_lookup(&[]),
        )
        .is_err()
    );

    // 6. Invalid socket address
    assert!(
        ServerConfig::load_from(
            CliArgs {
                http_addr: Some("not-a-socket".to_string()),
                ..CliArgs::default()
            },
            map_lookup(&[]),
        )
        .is_err()
    );
}

#[test]
fn test_effective_timeout_clamping() {
    let cfg = ServerConfig::default();
    assert_eq!(cfg.effective_timeout(None), Duration::from_secs(30));
    assert_eq!(
        cfg.effective_timeout(Some(5_000)),
        Duration::from_millis(5_000)
    );
    assert_eq!(
        cfg.effective_timeout(Some(999_999)),
        Duration::from_secs(30)
    );
    assert_eq!(cfg.effective_timeout(Some(0)), Duration::from_secs(30));
}
