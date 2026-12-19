// mesodb-server/src/config.rs

//! Layered CLI, environment variable, and TOML configuration loader for `mesodb-server`.

use std::{
    fmt,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    path::PathBuf,
    time::Duration,
};

use clap::Parser;
use mesodb_core::config::{Config as CoreConfig, Profile, WalSyncMode};
use serde::Deserialize;

/// Error returned when server configuration fails to load, parse, or validate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

/// Command-line flags for `mesodb-server`.
///
/// Every field is `Option<T>` so unset flags never shadow environment variables
/// or TOML configuration values.
#[derive(Debug, Clone, Default, Parser)]
#[command(
    name = "mesodb-server",
    version,
    about = "MesoDB Bitemporal Datalog Server"
)]
pub struct CliArgs {
    /// Optional path to a TOML configuration file.
    #[arg(short = 'c', long)]
    pub config: Option<PathBuf>,

    /// Directory where `MesoDB` stores WAL, indexes, and Parquet files.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,

    /// HTTP API bind address (e.g., `127.0.0.1:8080`).
    #[arg(long)]
    pub http_addr: Option<String>,

    /// Arrow Flight gRPC bind address (e.g., `127.0.0.1:50051`).
    #[arg(long)]
    pub flight_addr: Option<String>,

    /// Core storage profile: `embedded`, `balanced`, or `server`.
    #[arg(long)]
    pub storage_profile: Option<String>,

    /// WAL durability mode: `strict` or `background`.
    #[arg(long)]
    pub wal_sync_mode: Option<String>,

    /// Optional static Bearer API key for HTTP and Arrow Flight authentication.
    #[arg(long)]
    pub api_key: Option<String>,

    /// Maximum HTTP request body size in bytes.
    #[arg(long)]
    pub max_body_bytes: Option<usize>,

    /// Default and maximum query execution timeout in milliseconds.
    #[arg(long)]
    pub default_query_timeout_ms: Option<u64>,
}

/// Optional TOML file representation of server settings.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileConfig {
    /// Optional data directory or `.db` WAL file path.
    pub data_dir: Option<PathBuf>,
    /// Optional HTTP bind address string.
    pub http_addr: Option<String>,
    /// Optional Arrow Flight gRPC bind address string.
    pub flight_addr: Option<String>,
    /// Optional core storage profile name (`"embedded"`, `"balanced"`, or `"server"`).
    pub storage_profile: Option<String>,
    /// Optional WAL sync mode name (`"strict"` or `"background"`).
    pub wal_sync_mode: Option<String>,
    /// Optional static Bearer API key.
    pub api_key: Option<String>,
    /// Optional maximum HTTP and Flight request payload size in bytes.
    pub max_body_bytes: Option<usize>,
    /// Optional default and maximum query timeout in milliseconds.
    pub default_query_timeout_ms: Option<u64>,
    /// Optional override for JIT schema attribute creation during transactions.
    pub allow_jit_schema: Option<bool>,
}

/// Fully resolved and validated server configuration.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use mesodb_server::config::{CliArgs, ServerConfig};
///
/// let cfg = ServerConfig::load_from(
///     CliArgs {
///         storage_profile: Some("embedded".to_string()),
///         ..CliArgs::default()
///     },
///     |_| None,
/// )?;
/// assert_eq!(cfg.default_query_timeout_ms, 30_000);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct ServerConfig {
    /// Directory (or `.db` file path) where `MesoDB` stores WAL, indexes, and Parquet files.
    pub data_dir: PathBuf,
    /// Resolved socket address for the Axum HTTP API server.
    pub http_addr: SocketAddr,
    /// Resolved socket address for the Tonic Arrow Flight gRPC server.
    pub flight_addr: SocketAddr,
    /// Selected core resource [`Profile`].
    pub storage_profile: Profile,
    /// Active WAL durability mode ([`WalSyncMode`]).
    pub wal_sync_mode: WalSyncMode,
    /// Optional static Bearer API key; when `None`, authentication is disabled.
    pub api_key: Option<String>,
    /// Maximum allowed HTTP request body size and Arrow Flight `do_put` stream byte budget.
    pub max_body_bytes: usize,
    /// Default and hard upper-bound query execution timeout in milliseconds.
    pub default_query_timeout_ms: u64,
    /// Whether transactions may automatically create undefined attributes via JIT schema.
    pub allow_jit_schema: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./data/mesodb"),
            http_addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080)),
            flight_addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 50051)),
            storage_profile: Profile::Balanced,
            wal_sync_mode: WalSyncMode::Strict,
            api_key: None,
            max_body_bytes: 32 * 1024 * 1024,
            default_query_timeout_ms: 30_000,
            allow_jit_schema: true,
        }
    }
}

impl ServerConfig {
    /// Parses CLI arguments and resolves configuration using process environment variables.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if the optional TOML config file cannot be read or parsed, or if
    /// any configuration value fails validation.
    pub fn load() -> Result<Self, ConfigError> {
        let cli = CliArgs::parse();
        Self::load_from(cli, |k| std::env::var(k).ok())
    }

    /// Deterministically resolves configuration with strict precedence: `CLI > Env > TOML > Default`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if the TOML file cannot be read or contains unknown/invalid fields,
    /// or if socket addresses, profile names, WAL sync modes, `api_key`, `max_body_bytes`, or
    /// `default_query_timeout_ms` are invalid.
    pub fn load_from<F>(cli: CliArgs, env_lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let defaults = Self::default();

        let config_path = cli.config.or_else(|| {
            env_lookup("MESODB_CONFIG")
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        });

        let file_cfg = match config_path {
            Some(path) => {
                let raw = std::fs::read_to_string(&path).map_err(|e| {
                    ConfigError(format!(
                        "Failed to read config file '{}': {e}",
                        path.display()
                    ))
                })?;
                toml::from_str::<FileConfig>(&raw).map_err(|e| {
                    ConfigError(format!(
                        "Failed to parse TOML config file '{}': {e}",
                        path.display()
                    ))
                })?
            }
            None => FileConfig::default(),
        };

        let data_dir = cli
            .data_dir
            .or_else(|| env_lookup("MESODB_DATA_DIR").map(PathBuf::from))
            .or(file_cfg.data_dir)
            .unwrap_or(defaults.data_dir);

        let http_addr = match cli
            .http_addr
            .or_else(|| env_lookup("MESODB_HTTP_ADDR"))
            .or(file_cfg.http_addr)
        {
            Some(raw) => parse_socket_addr("http_addr", &raw)?,
            None => defaults.http_addr,
        };

        let flight_addr = match cli
            .flight_addr
            .or_else(|| env_lookup("MESODB_FLIGHT_ADDR"))
            .or(file_cfg.flight_addr)
        {
            Some(raw) => parse_socket_addr("flight_addr", &raw)?,
            None => defaults.flight_addr,
        };

        let storage_profile = match cli
            .storage_profile
            .or_else(|| env_lookup("MESODB_STORAGE_PROFILE"))
            .or(file_cfg.storage_profile)
        {
            Some(raw) => parse_profile(&raw)?,
            None => defaults.storage_profile,
        };

        let core_defaults = CoreConfig::for_profile(storage_profile);

        let wal_sync_mode = match cli
            .wal_sync_mode
            .or_else(|| env_lookup("MESODB_WAL_SYNC_MODE"))
            .or(file_cfg.wal_sync_mode)
        {
            Some(raw) => parse_wal_sync_mode(&raw)?,
            None => core_defaults.storage.wal_sync_mode,
        };

        let api_key = cli
            .api_key
            .or_else(|| env_lookup("MESODB_API_KEY"))
            .or(file_cfg.api_key);
        if let Some(ref key) = api_key
            && key.trim().is_empty()
        {
            return Err(ConfigError(
                "api_key cannot be empty or whitespace".to_string(),
            ));
        }

        let max_body_bytes = if let Some(val) = cli.max_body_bytes {
            val
        } else if let Some(raw) = env_lookup("MESODB_MAX_BODY_BYTES") {
            raw.trim().parse::<usize>().map_err(|e| {
                ConfigError(format!("Invalid MESODB_MAX_BODY_BYTES value '{raw}': {e}"))
            })?
        } else if let Some(val) = file_cfg.max_body_bytes {
            val
        } else {
            defaults.max_body_bytes
        };

        if max_body_bytes == 0 {
            return Err(ConfigError(
                "max_body_bytes must be greater than 0".to_string(),
            ));
        }

        let default_query_timeout_ms = if let Some(val) = cli.default_query_timeout_ms {
            val
        } else if let Some(raw) = env_lookup("MESODB_DEFAULT_QUERY_TIMEOUT_MS") {
            raw.trim().parse::<u64>().map_err(|e| {
                ConfigError(format!(
                    "Invalid MESODB_DEFAULT_QUERY_TIMEOUT_MS value '{raw}': {e}"
                ))
            })?
        } else if let Some(val) = file_cfg.default_query_timeout_ms {
            val
        } else {
            defaults.default_query_timeout_ms
        };

        if default_query_timeout_ms == 0 {
            return Err(ConfigError(
                "default_query_timeout_ms must be greater than 0".to_string(),
            ));
        }

        let allow_jit_schema = file_cfg
            .allow_jit_schema
            .unwrap_or(core_defaults.storage.allow_jit_schema);

        Ok(Self {
            data_dir,
            http_addr,
            flight_addr,
            storage_profile,
            wal_sync_mode,
            api_key,
            max_body_bytes,
            default_query_timeout_ms,
            allow_jit_schema,
        })
    }

    /// Returns the WAL/database file path expected by [`mesodb_core::MesoDb::open`].
    ///
    /// [`mesodb_core::MesoDb::open`] derives its data directory from `path.parent()` and opens
    /// `path` itself as the WAL file. If `self.data_dir` already ends with a `.db` extension it
    /// is returned as-is; otherwise `mesodb.db` is appended inside `self.data_dir`.
    pub fn db_file_path(&self) -> PathBuf {
        if self
            .data_dir
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("db"))
        {
            self.data_dir.clone()
        } else {
            self.data_dir.join("mesodb.db")
        }
    }

    /// Builds the corresponding [`mesodb_core::config::Config`] for this server configuration.
    pub fn to_core_config(&self) -> CoreConfig {
        let mut cfg = CoreConfig::for_profile(self.storage_profile);
        cfg.storage.wal_sync_mode = self.wal_sync_mode.clone();
        cfg.storage.allow_jit_schema = self.allow_jit_schema;
        cfg
    }

    /// Clamps an optional per-request timeout against `default_query_timeout_ms`.
    ///
    /// `None` and `Some(0)` fall back to `default_query_timeout_ms`. Positive values are capped
    /// at `default_query_timeout_ms`.
    pub fn effective_timeout(&self, requested_ms: Option<u64>) -> Duration {
        let ms = match requested_ms {
            Some(ms) if ms > 0 => ms.min(self.default_query_timeout_ms),
            _ => self.default_query_timeout_ms,
        };
        Duration::from_millis(ms)
    }
}

fn parse_socket_addr(field: &str, raw: &str) -> Result<SocketAddr, ConfigError> {
    raw.trim()
        .parse::<SocketAddr>()
        .map_err(|e| ConfigError(format!("Invalid {field} '{raw}': {e}")))
}

fn parse_profile(raw: &str) -> Result<Profile, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "embedded" => Ok(Profile::Embedded),
        "balanced" => Ok(Profile::Balanced),
        "server" => Ok(Profile::Server),
        other => Err(ConfigError(format!(
            "Invalid storage_profile '{other}'. Expected 'embedded', 'balanced', or 'server'"
        ))),
    }
}

fn parse_wal_sync_mode(raw: &str) -> Result<WalSyncMode, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "strict" => Ok(WalSyncMode::Strict),
        "background" => Ok(WalSyncMode::Background),
        other => Err(ConfigError(format!(
            "Invalid wal_sync_mode '{other}'. Expected 'strict' or 'background'"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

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
}
