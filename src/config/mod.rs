use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const DEFAULT_CONFIG_PATH: &str = "kr-relay.toml";
pub const MIN_SAFE_PACKET_BYTES: usize = 512;

const CANONICAL_KEYS: &[&str] = &[
    "server.label",
    "server.bind_host",
    "server.udp_port",
    "server.tcp_port",
    "server.public_udp",
    "server.public_tcp",
    "server.max_rooms",
    "server.max_players_per_room",
    "hub.enabled",
    "hub.endpoint",
    "limits.max_packet_bytes",
    "limits.max_packets_per_sec",
    "limits.max_bytes_per_sec",
    "limits.max_connections_per_ip",
    "logging.level",
];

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigLoadStatus {
    Created,
    Unchanged,
    Migrated {
        added: Vec<String>,
        removed: Vec<String>,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RelayConfig {
    pub server: ServerConfig,
    pub hub: HubConfig,
    pub limits: LimitsConfig,
    pub logging: LoggingConfig,
    #[serde(skip)]
    pub runtime: RuntimeConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LimitsConfig {
    pub max_packet_bytes: usize,
    pub max_packets_per_sec: u32,
    pub max_bytes_per_sec: u64,
    pub max_connections_per_ip: usize,
    #[serde(skip)]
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
#[serde(default)]
pub struct ServerConfig {
    pub label: String,
    pub bind_host: String,
    pub udp_port: u16,
    pub tcp_port: u16,
    pub public_udp: String,
    pub public_tcp: String,
    pub max_rooms: usize,
    pub max_players_per_room: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            label: String::new(),
            bind_host: "0.0.0.0".to_owned(),
            udp_port: 23191,
            tcp_port: 23192,
            public_udp: String::new(),
            public_tcp: String::new(),
            max_rooms: 64,
            max_players_per_room: 8,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMode {
    #[default]
    Async,
    MultiThread,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimeConfig {
    pub mode: RuntimeMode,
    pub worker_threads: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            mode: RuntimeMode::Async,
            worker_threads: 2,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HubConfig {
    pub enabled: bool,
    pub endpoint: String,
    #[serde(skip)]
    pub heartbeat_interval_secs: u64,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: "base".to_owned(),
            heartbeat_interval_secs: 60,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    #[serde(skip)]
    pub enabled: bool,
    #[serde(skip)]
    pub timestamp_format: String,
    #[serde(skip)]
    pub display: LogDisplayOptions,
    #[serde(skip)]
    pub fields: LogFieldOptions,
    #[serde(skip)]
    pub directory: String,
    #[serde(skip)]
    pub file: String,
    #[serde(skip)]
    pub compress_archived: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_owned(),
            enabled: true,
            timestamp_format: "[hour]:[minute]:[second]".to_owned(),
            display: LogDisplayOptions::default(),
            fields: LogFieldOptions::default(),
            directory: "logs".to_owned(),
            file: "latest.log".to_owned(),
            compress_archived: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LogDisplayOptions {
    pub color: bool,
    pub timestamp: bool,
}

impl Default for LogDisplayOptions {
    fn default() -> Self {
        Self {
            color: true,
            timestamp: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LogFieldOptions {
    pub target: bool,
    pub threads: bool,
    pub thread_ids: bool,
}

impl Default for LogFieldOptions {
    fn default() -> Self {
        Self {
            target: true,
            threads: false,
            thread_ids: false,
        }
    }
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

fn escape_toml_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

#[must_use]
pub fn render_config_toml(cfg: &RelayConfig) -> String {
    format!(
        r#"# kr-relay configuration file.
# Automatically created and migrated on startup. Restart kr-relay to apply changes.

[server]
# Short server name shown in the server browser after the region.
label = "{label}"
# Local network interface to listen on (0.0.0.0 = all interfaces).
bind_host = "{bind_host}"
# UDP port for game, lobby, and chat traffic.
udp_port = {udp_port}
# TCP port for lobby control and fast save-file transfers.
tcp_port = {tcp_port}
# Public UDP address for port-forwarding or tunnels (e.g. playit.gg). Empty = auto.
public_udp = "{public_udp}"
# Public TCP address for port-forwarding or tunnels (e.g. playit.gg). Empty = auto.
public_tcp = "{public_tcp}"
# Maximum number of simultaneous lobbies on this relay.
max_rooms = {max_rooms}
# Maximum number of players allowed in one lobby.
max_players_per_room = {max_players_per_room}

[hub]
# Register this relay in kr-hub so players can see it in the Internet menu.
enabled = {hub_enabled}
# Hub URL ("base" uses the default hub; or set a custom URL like http://127.0.0.1:3010).
endpoint = "{hub_endpoint}"

[limits]
# Maximum allowed packet size in bytes (minimum safe value is 512).
max_packet_bytes = {max_packet_bytes}
# Maximum packets per second accepted from one client IP.
max_packets_per_sec = {max_packets_per_sec}
# Maximum bytes per second accepted from one client IP.
max_bytes_per_sec = {max_bytes_per_sec}
# Maximum simultaneous TCP connections from one client IP.
max_connections_per_ip = {max_connections_per_ip}

[logging]
# Log verbosity: off, error, warn, info, debug, trace.
level = "{log_level}"
"#,
        label = escape_toml_string(&cfg.server.label),
        bind_host = escape_toml_string(&cfg.server.bind_host),
        udp_port = cfg.server.udp_port,
        tcp_port = cfg.server.tcp_port,
        public_udp = escape_toml_string(&cfg.server.public_udp),
        public_tcp = escape_toml_string(&cfg.server.public_tcp),
        max_rooms = cfg.server.max_rooms,
        max_players_per_room = cfg.server.max_players_per_room,
        hub_enabled = cfg.hub.enabled,
        hub_endpoint = escape_toml_string(&cfg.hub.endpoint),
        max_packet_bytes = cfg.limits.max_packet_bytes,
        max_packets_per_sec = cfg.limits.max_packets_per_sec,
        max_bytes_per_sec = cfg.limits.max_bytes_per_sec,
        max_connections_per_ip = cfg.limits.max_connections_per_ip,
        log_level = escape_toml_string(&cfg.logging.level),
    )
}

fn collect_table_keys(raw: &str) -> Result<BTreeSet<String>, toml::de::Error> {
    let table: toml::Table = toml::from_str(raw)?;
    let mut keys = BTreeSet::new();
    for (section, value) in &table {
        if let Some(sub) = value.as_table() {
            for key in sub.keys() {
                keys.insert(format!("{section}.{key}"));
            }
        } else {
            keys.insert(section.clone());
        }
    }
    Ok(keys)
}

pub fn load_or_create(path: &Path) -> Result<(RelayConfig, ConfigLoadStatus), ConfigError> {
    if !path.exists() {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|source| ConfigError::Write {
                path: path.display().to_string(),
                source,
            })?;
        }
        let cfg = RelayConfig::default();
        fs::write(path, render_config_toml(&cfg)).map_err(|source| ConfigError::Write {
            path: path.display().to_string(),
            source,
        })?;
        return Ok((cfg, ConfigLoadStatus::Created));
    }

    let raw = fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.display().to_string(),
        source,
    })?;
    let existing_keys = collect_table_keys(&raw).map_err(|source| ConfigError::Parse {
        path: path.display().to_string(),
        source,
    })?;
    let cfg: RelayConfig = toml::from_str(&raw).map_err(|source| ConfigError::Parse {
        path: path.display().to_string(),
        source,
    })?;
    cfg.validate()?;

    let canonical: BTreeSet<&str> = CANONICAL_KEYS.iter().copied().collect();
    let added: Vec<String> = CANONICAL_KEYS
        .iter()
        .filter(|k| !existing_keys.contains(**k))
        .map(|k| (*k).to_owned())
        .collect();
    let removed: Vec<String> = existing_keys
        .iter()
        .filter(|k| !canonical.contains(k.as_str()))
        .cloned()
        .collect();

    if !added.is_empty() || !removed.is_empty() {
        fs::write(path, render_config_toml(&cfg)).map_err(|source| ConfigError::Write {
            path: path.display().to_string(),
            source,
        })?;
        return Ok((cfg, ConfigLoadStatus::Migrated { added, removed }));
    }

    Ok((cfg, ConfigLoadStatus::Unchanged))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_default_config_and_validates() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("kr-relay.toml");

        let (cfg, status) = load_or_create(&path)?;
        assert_eq!(status, ConfigLoadStatus::Created);
        assert!(path.exists());
        assert_eq!(cfg.hub.endpoint, "base");
        assert_eq!(cfg.runtime.mode, RuntimeMode::Async);

        let (_cfg2, status2) = load_or_create(&path)?;
        assert_eq!(status2, ConfigLoadStatus::Unchanged);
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

    #[test]
    fn migrates_config_preserving_values_and_pruning_obsolete_keys()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("kr-relay.toml");
        fs::write(
            &path,
            r#"
[server]
label = "my-relay"
udp_port = 24001

[runtime]
mode = "async"
worker_threads = 4

[logging]
level = "debug"
color = true

[obsolete]
foo = "bar"
"#,
        )?;

        let (cfg, status) = load_or_create(&path)?;
        assert_eq!(cfg.server.label, "my-relay");
        assert_eq!(cfg.server.udp_port, 24001);
        assert_eq!(cfg.logging.level, "debug");
        assert_eq!(cfg.server.tcp_port, 23192);
        match status {
            ConfigLoadStatus::Migrated { added, removed } => {
                assert!(added.contains(&"server.tcp_port".to_owned()));
                assert!(removed.contains(&"runtime.mode".to_owned()));
                assert!(removed.contains(&"logging.color".to_owned()));
                assert!(removed.contains(&"obsolete.foo".to_owned()));
            }
            _ => return Err("expected ConfigLoadStatus::Migrated".into()),
        }

        let reloaded = fs::read_to_string(&path)?;
        assert!(!reloaded.contains("[runtime]"));
        assert!(!reloaded.contains("[obsolete]"));
        assert!(reloaded.contains("label = \"my-relay\""));
        Ok(())
    }
}
