use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Notify, watch};

use crate::config::{RelayConfig, RuntimeConfig, RuntimeMode};
use crate::hub::{HttpHubConnector, HubConnector, HubError};
use crate::net::{NetError, TcpTransport, UdpTransport};
use crate::protocol::DefaultProtocolHandler;
use crate::session::RoomManager;

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("failed to build async runtime: {0}")]
    Build(std::io::Error),
    #[error(transparent)]
    Net(#[from] NetError),
    #[error(transparent)]
    Hub(#[from] HubError),
}

pub fn build_tokio_runtime(config: &RuntimeConfig) -> Result<Runtime, RuntimeError> {
    match config.mode {
        RuntimeMode::Async => Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(RuntimeError::Build),
        RuntimeMode::MultiThread => Builder::new_multi_thread()
            .worker_threads(config.worker_threads)
            .enable_all()
            .build()
            .map_err(RuntimeError::Build),
    }
}

pub struct RelayApp {
    config: RelayConfig,
    rooms: RoomManager,
    debug_packets: bool,
}

impl RelayApp {
    #[must_use]
    pub fn new(config: RelayConfig, debug_packets: bool) -> Self {
        let rooms = RoomManager::new(config.server.max_rooms, config.server.max_players_per_room);
        Self {
            config,
            rooms,
            debug_packets,
        }
    }

    pub async fn run(&self, shutdown_rx: watch::Receiver<bool>) -> Result<(), RuntimeError> {
        let udp = UdpTransport::bind(
            &self.config.server.bind_host,
            self.config.server.udp_port,
            self.config.limits.clone(),
            self.debug_packets,
        )
        .await?;
        let tcp = TcpTransport::bind(
            &self.config.server.bind_host,
            self.config.server.tcp_port,
            self.config.limits.clone(),
            self.debug_packets,
        )
        .await?;

        let label = if self.config.server.label.trim().is_empty() {
            "(none)"
        } else {
            self.config.server.label.trim()
        };

        tracing::info!(
            label = %label,
            udp = %udp.local_addr(),
            tcp = %tcp.local_addr(),
            public_udp = %self.config.server.public_udp,
            public_tcp = %self.config.server.public_tcp,
            max_rooms = self.config.server.max_rooms,
            max_packet_bytes = self.config.limits.max_packet_bytes,
            runtime = ?self.config.runtime.mode,
            debug_packets = self.debug_packets,
            "kr-relay listening"
        );

        let handler = DefaultProtocolHandler;
        let hub = HttpHubConnector;
        let hub_notify = Arc::new(Notify::new());
        let tcp_notify = Arc::clone(&hub_notify);
        let udp_rx = shutdown_rx.clone();
        let tcp_rx = shutdown_rx.clone();
        let prune_rx = shutdown_rx.clone();
        let prune_rooms = self.rooms.clone();
        let prune_notify = Arc::clone(&hub_notify);
        let idle_timeout = Duration::from_secs(self.config.limits.idle_timeout_secs);

        tokio::try_join!(
            async {
                udp.run(&handler, self.rooms.clone(), udp_rx)
                    .await
                    .map_err(RuntimeError::from)
            },
            async {
                tcp.run(self.rooms.clone(), tcp_notify, tcp_rx)
                    .await
                    .map_err(RuntimeError::from)
            },
            async {
                hub.run(
                    &self.config.hub,
                    &self.config.server,
                    &self.rooms,
                    hub_notify,
                    shutdown_rx,
                )
                .await
                .map_err(RuntimeError::from)
            },
            async move {
                let mut rx = prune_rx;
                let mut interval = tokio::time::interval(Duration::from_secs(5));
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() {
                                return Ok::<(), RuntimeError>(());
                            }
                        }
                        _ = interval.tick() => {
                            let removed = prune_rooms.prune_idle(idle_timeout).await;
                            if removed > 0 {
                                tracing::info!("[LOBBY] Pruned {removed} idle room(s)");
                                prune_notify.notify_one();
                            }
                        }
                    }
                }
            },
        )?;

        tracing::info!("kr-relay stopped cleanly");
        Ok(())
    }
}
