use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_CONFIG_PATH: &str = "kr-relay.toml";
pub const MIN_SAFE_PACKET_BYTES: usize = 512;

const DEFAULT_CONFIG_TEMPLATE: &str = r#"# kr-relay configuration file.
# Automatically created on first launch. Edit and restart kr-relay to apply changes.

[server]
# Optional custom label displayed after the region slot (e.g. "Ukraine-1 | by kotop21").
label = ""
bind_host = "0.0.0.0"
udp_port = 23191
tcp_port = 23192
# Optional public endpoints for port-forwarding or tunnels (e.g. "example.ply.gg:12345").
# Leave empty to let kr-hub use the caller IP with udp_port / tcp_port.
public_udp = ""
public_tcp = ""
max_rooms = 64
max_players_per_room = 8

[limits]
# Setting max_packet_bytes below 512 will break gameplay packets and is clamped at startup.
max_packet_bytes = 4096
max_packets_per_sec = 600
max_bytes_per_sec = 524288
max_connections_per_ip = 8
idle_timeout_secs = 30

[runtime]
# v1 runs in "async" (single-threaded Tokio runtime).
# "multi_thread" is reserved for future multi-threaded scaling.
mode = "async"
worker_threads = 2

[hub]
enabled = false
# Use "base" for the default hub (overridable via KR_HUB_BASE_URL),
# or provide an explicit URL such as "http://127.0.0.1:3010".
endpoint = "base"
heartbeat_interval_secs = 60

[logging]
enabled = true
level = "info"
color = true
timestamp = true
timestamp_format = "[hour]:[minute]:[second]"
target = true
threads = false
thread_ids = false
directory = "logs"
file = "latest.log"
compress_archived = true
"#;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config '{path}': {source}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("failed to write default config '{path}': {source}")]
    Write {
        path: String,
        source: std::io::Error,
    },
    #[error("failed to parse TOML config '{path}': {source}")]
    Parse {
        path: String,
        source: toml::de::Error,
    },
    #[error("invalid configuration: {0}")]
    Validation(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayConfig {
    pub server: ServerConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    pub runtime: RuntimeConfig,
    pub hub: HubConfig,
    pub logging: LoggingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LimitsConfig {
    pub max_packet_bytes: usize,
    pub max_packets_per_sec: u32,
    pub max_bytes_per_sec: u64,
    pub max_connections_per_ip: usize,
    pub idle_timeout_secs: u64,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_packet_bytes: 4096,
            max_packets_per_sec: 600,
            max_bytes_per_sec: 524_288,
            max_connections_per_ip: 8,
            idle_timeout_secs: 30,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub label: String,
    pub bind_host: String,
    pub udp_port: u16,
    pub tcp_port: u16,
    #[serde(default)]
    pub public_udp: String,
    #[serde(default)]
    pub public_tcp: String,
    pub max_rooms: usize,
    pub max_players_per_room: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMode {
    Async,
    MultiThread,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub mode: RuntimeMode,
    pub worker_threads: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubConfig {
    pub enabled: bool,
    pub endpoint: String,
    pub heartbeat_interval_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoggingConfig {
    pub enabled: bool,
    pub level: String,
    pub timestamp_format: String,
    #[serde(flatten)]
    pub display: LogDisplayOptions,
    #[serde(flatten)]
    pub fields: LogFieldOptions,
    pub directory: String,
    pub file: String,
    pub compress_archived: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogDisplayOptions {
    pub color: bool,
    pub timestamp: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogFieldOptions {
    pub target: bool,
    pub threads: bool,
    pub thread_ids: bool,
}

impl RelayConfig {
    pub fn sanitize_limits(&mut self) -> Option<String> {
        if self.limits.max_packet_bytes < MIN_SAFE_PACKET_BYTES {
            let old = self.limits.max_packet_bytes;
            self.limits.max_packet_bytes = MIN_SAFE_PACKET_BYTES;
            return Some(format!(
                "limits.max_packet_bytes={old} is below safe minimum {MIN_SAFE_PACKET_BYTES}; clamped to {MIN_SAFE_PACKET_BYTES}"
            ));
        }
        None
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.server.udp_port == 0 {
            return Err(ConfigError::Validation(
                "server.udp_port must be in 1..=65535".to_owned(),
            ));
        }
        if self.server.tcp_port == 0 {
            return Err(ConfigError::Validation(
                "server.tcp_port must be in 1..=65535".to_owned(),
            ));
        }
        if self.server.udp_port == self.server.tcp_port {
            return Err(ConfigError::Validation(
                "server.udp_port and server.tcp_port must differ".to_owned(),
            ));
        }
        if self.server.max_rooms == 0 {
            return Err(ConfigError::Validation(
                "server.max_rooms must be greater than 0".to_owned(),
            ));
        }
        if self.server.max_players_per_room == 0 {
            return Err(ConfigError::Validation(
                "server.max_players_per_room must be greater than 0".to_owned(),
            ));
        }
        if self.limits.max_packets_per_sec == 0 {
            return Err(ConfigError::Validation(
                "limits.max_packets_per_sec must be greater than 0".to_owned(),
            ));
        }
        if self.limits.max_bytes_per_sec == 0 {
            return Err(ConfigError::Validation(
                "limits.max_bytes_per_sec must be greater than 0".to_owned(),
            ));
        }
        if self.limits.max_connections_per_ip == 0 {
            return Err(ConfigError::Validation(
                "limits.max_connections_per_ip must be greater than 0".to_owned(),
            ));
        }
        if self.limits.idle_timeout_secs == 0 {
            return Err(ConfigError::Validation(
                "limits.idle_timeout_secs must be greater than 0".to_owned(),
            ));
        }
        if self.runtime.mode == RuntimeMode::MultiThread && self.runtime.worker_threads == 0 {
            return Err(ConfigError::Validation(
                "runtime.worker_threads must be greater than 0 in multi_thread mode".to_owned(),
            ));
        }
        if self.hub.enabled && self.hub.heartbeat_interval_secs == 0 {
            return Err(ConfigError::Validation(
                "hub.heartbeat_interval_secs must be greater than 0".to_owned(),
            ));
        }
        let level_lower = self.logging.level.trim().to_ascii_lowercase();
        if !matches!(
            level_lower.as_str(),
            "off" | "error" | "warn" | "info" | "debug" | "trace"
        ) {
            return Err(ConfigError::Validation(format!(
                "invalid logging.level '{}'; expected off, error, warn, info, debug, or trace",
                self.logging.level
            )));
        }
        Ok(())
    }
}

pub fn load_or_create(path: &Path) -> Result<(RelayConfig, bool), ConfigError> {
    let created = if path.exists() {
        false
    } else {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|source| ConfigError::Write {
                path: path.display().to_string(),
                source,
            })?;
        }
        fs::write(path, DEFAULT_CONFIG_TEMPLATE).map_err(|source| ConfigError::Write {
            path: path.display().to_string(),
            source,
        })?;
        true
    };

    let raw = fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.display().to_string(),
        source,
    })?;
    let cfg: RelayConfig = toml::from_str(&raw).map_err(|source| ConfigError::Parse {
        path: path.display().to_string(),
        source,
    })?;
    cfg.validate()?;
    Ok((cfg, created))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_default_config_and_validates() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("kr-relay.toml");

        let (cfg, created) = load_or_create(&path)?;
        assert!(created);
        assert!(path.exists());
        assert_eq!(cfg.hub.endpoint, "base");
        assert_eq!(cfg.runtime.mode, RuntimeMode::Async);

        let (_cfg2, created2) = load_or_create(&path)?;
        assert!(!created2);
        Ok(())
    }

    #[test]
    fn rejects_invalid_ports_and_log_level() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("kr-relay.toml");
        let (mut cfg, _) = load_or_create(&path)?;

        cfg.server.udp_port = 0;
        assert!(cfg.validate().is_err());

        cfg.server.udp_port = 23191;
        cfg.server.tcp_port = 23191;
        assert!(cfg.validate().is_err());

        cfg.server.tcp_port = 23192;
        cfg.logging.level = "verbose".to_owned();
        assert!(cfg.validate().is_err());
        Ok(())
    }

    #[test]
    fn clamps_unsafe_max_packet_bytes() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("kr-relay.toml");
        let (mut cfg, _) = load_or_create(&path)?;

        cfg.limits.max_packet_bytes = 64;
        let warning = cfg.sanitize_limits();
        assert!(warning.is_some());
        assert_eq!(cfg.limits.max_packet_bytes, MIN_SAFE_PACKET_BYTES);
        Ok(())
    }
}
