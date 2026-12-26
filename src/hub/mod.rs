use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Notify, watch};

use crate::config::{HubConfig, ServerConfig};
use crate::session::{LobbyStatus, RoomManager};

const DEFAULT_BASE_HUB_URL: &str = match option_env!("KR_HUB_BASE_URL") {
    Some(url) if !url.is_empty() => url,
    _ => "http://127.0.0.1:3010",
};
const HUB_REQUEST_TIMEOUT_SECS: u64 = 10;

#[derive(Debug, Error)]
pub enum HubError {
    #[error("hub HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("hub rejected request ({status}): {message}")]
    Rejected { status: u16, message: String },
    #[error("invalid hub configuration: {0}")]
    Config(String),
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct RegisterRequest<'a> {
    label: &'a str,
    udp_port: u16,
    tcp_port: u16,
    public_udp: &'a str,
    public_tcp: &'a str,
    max_rooms: usize,
    max_players_per_room: usize,
    version: &'a str,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterResponse {
    pub relay_id: String,
    pub region: String,
    pub display_name: String,
    pub token: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct HeartbeatLobby {
    room_id: u64,
    host_name: String,
    status: LobbyStatus,
    player_count: usize,
    max_players: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct HeartbeatRequest {
    relay_id: String,
    token: String,
    online_players: usize,
    lobbies: Vec<HeartbeatLobby>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct UnregisterRequest {
    relay_id: String,
    token: String,
}

#[must_use]
pub fn resolve_hub_endpoint(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("base") {
        if let Ok(env_url) = std::env::var("KR_HUB_BASE_URL") {
            let env_trimmed = env_url.trim().trim_end_matches('/');
            if !env_trimmed.is_empty() {
                return env_trimmed.to_owned();
            }
        }
        return DEFAULT_BASE_HUB_URL.to_owned();
    }
    trimmed.to_owned()
}

pub trait HubConnector: Send + Sync {
    fn run(
        &self,
        hub_cfg: &HubConfig,
        server_cfg: &ServerConfig,
        rooms: &RoomManager,
        notify: Arc<Notify>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> impl Future<Output = Result<(), HubError>> + Send;
}

#[derive(Debug, Clone, Default)]
pub struct HttpHubConnector;

impl HttpHubConnector {
    async fn register(
        client: &reqwest::Client,
        endpoint: &str,
        server_cfg: &ServerConfig,
    ) -> Result<RegisterResponse, HubError> {
        let url = format!("{endpoint}/relays/register");
        let body = RegisterRequest {
            label: &server_cfg.label,
            udp_port: server_cfg.udp_port,
            tcp_port: server_cfg.tcp_port,
            public_udp: &server_cfg.public_udp,
            public_tcp: &server_cfg.public_tcp,
            max_rooms: server_cfg.max_rooms,
            max_players_per_room: server_cfg.max_players_per_room,
            version: env!("CARGO_PKG_VERSION"),
        };
        let resp = client.post(&url).json(&body).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let message = resp.text().await.unwrap_or_default();
            return Err(HubError::Rejected {
                status: status.as_u16(),
                message,
            });
        }
        Ok(resp.json::<RegisterResponse>().await?)
    }

    async fn heartbeat(
        client: &reqwest::Client,
        endpoint: &str,
        reg: &RegisterResponse,
        rooms: &RoomManager,
    ) -> Result<bool, HubError> {
        let url = format!("{endpoint}/relays/heartbeat");
        let snapshot = rooms.snapshot().await;
        let online_players: usize = snapshot.iter().map(|r| r.player_count).sum();
        let lobbies = snapshot
            .into_iter()
            .map(|r| HeartbeatLobby {
                room_id: r.id.0,
                host_name: r.host_name,
                status: r.status,
                player_count: r.player_count,
                max_players: r.max_players,
            })
            .collect();
        let body = HeartbeatRequest {
            relay_id: reg.relay_id.clone(),
            token: reg.token.clone(),
            online_players,
            lobbies,
        };
        let resp = client.post(&url).json(&body).send().await?;
        let status = resp.status();
        if status.as_u16() == 404 {
            return Ok(false);
        }
        if !status.is_success() {
            let message = resp.text().await.unwrap_or_default();
            return Err(HubError::Rejected {
                status: status.as_u16(),
                message,
            });
        }
        Ok(true)
    }

    async fn unregister(client: &reqwest::Client, endpoint: &str, reg: &RegisterResponse) {
        let url = format!("{endpoint}/relays/unregister");
        let body = UnregisterRequest {
            relay_id: reg.relay_id.clone(),
            token: reg.token.clone(),
        };
        let _ = client.post(&url).json(&body).send().await;
    }
}

impl HubConnector for HttpHubConnector {
    async fn run(
        &self,
        hub_cfg: &HubConfig,
        server_cfg: &ServerConfig,
        rooms: &RoomManager,
        notify: Arc<Notify>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), HubError> {
        if !hub_cfg.enabled {
            tracing::info!("Hub registration disabled (standalone relay mode)");
            return Ok(());
        }

        let endpoint = resolve_hub_endpoint(&hub_cfg.endpoint);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(HUB_REQUEST_TIMEOUT_SECS))
            .build()?;

        tracing::info!(endpoint = %endpoint, "Registering with kr-hub...");
        let mut active_reg = match Self::register(&client, &endpoint, server_cfg).await {
            Ok(reg) => {
                tracing::info!(
                    relay_id = %reg.relay_id,
                    region = %reg.region,
                    display_name = %reg.display_name,
                    "Registered with kr-hub"
                );
                Some(reg)
            }
            Err(err) => {
                tracing::error!(error = %err, "Initial kr-hub registration failed");
                None
            }
        };

        let mut hub_online = active_reg.is_some();
        let mut interval =
            tokio::time::interval(Duration::from_secs(hub_cfg.heartbeat_interval_secs));
        interval.tick().await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        if let Some(reg) = active_reg.as_ref() {
                            Self::unregister(&client, &endpoint, reg).await;
                            tracing::info!(relay_id = %reg.relay_id, "Unregistered from kr-hub");
                        }
                        return Ok(());
                    }
                }
                () = notify.notified() => {
                    if let Some(reg) = active_reg.as_ref() {
                        match Self::heartbeat(&client, &endpoint, reg, rooms).await {
                            Ok(true) => {
                                if !hub_online {
                                    tracing::info!("Reconnected to kr-hub ({})", reg.display_name);
                                    hub_online = true;
                                }
                            }
                            Ok(false) => {
                                tracing::warn!("Session expired on kr-hub; re-registering...");
                                active_reg = None;
                                hub_online = false;
                            }
                            Err(err) => {
                                if hub_online {
                                    tracing::warn!("Lost connection to kr-hub ({endpoint}): {err}");
                                    hub_online = false;
                                }
                            }
                        }
                    }
                }
                _ = interval.tick() => {
                    if let Some(reg) = active_reg.as_ref() {
                        match Self::heartbeat(&client, &endpoint, reg, rooms).await {
                            Ok(true) => {
                                if !hub_online {
                                    tracing::info!("Reconnected to kr-hub ({})", reg.display_name);
                                    hub_online = true;
                                }
                            }
                            Ok(false) => {
                                tracing::warn!("Session expired on kr-hub; re-registering...");
                                active_reg = None;
                                hub_online = false;
                            }
                            Err(err) => {
                                if hub_online {
                                    tracing::warn!("Lost connection to kr-hub ({endpoint}): {err}");
                                    hub_online = false;
                                }
                            }
                        }
                    } else if let Ok(reg) = Self::register(&client, &endpoint, server_cfg).await {
                        tracing::info!(
                            "Reconnected to kr-hub (id={}, name='{}')",
                            reg.relay_id,
                            reg.display_name
                        );
                        active_reg = Some(reg);
                        hub_online = true;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_custom_endpoint_and_trims_slash() {
        assert_eq!(
            resolve_hub_endpoint("http://localhost:8080/"),
            "http://localhost:8080"
        );
    }
}
