use thiserror::Error;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::watch;

use crate::config::{RelayConfig, RuntimeConfig, RuntimeMode};
use crate::hub::{DisabledHubConnector, HubConnector, HubError};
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
}

impl RelayApp {
    #[must_use]
    pub fn new(config: RelayConfig) -> Self {
        let rooms = RoomManager::new(config.server.max_rooms, config.server.max_players_per_room);
        Self { config, rooms }
    }

    pub async fn run(&self, shutdown_rx: watch::Receiver<bool>) -> Result<(), RuntimeError> {
        let udp =
            UdpTransport::bind(&self.config.server.bind_host, self.config.server.udp_port).await?;
        let tcp =
            TcpTransport::bind(&self.config.server.bind_host, self.config.server.tcp_port).await?;

        let public_addr = if self.config.server.public_address.trim().is_empty() {
            "not configured (local/direct bind)".to_owned()
        } else {
            self.config.server.public_address.clone()
        };

        tracing::info!(
            name = %self.config.server.name,
            region = %self.config.server.region,
            udp = %udp.local_addr(),
            tcp = %tcp.local_addr(),
            public = %public_addr,
            max_rooms = self.config.server.max_rooms,
            runtime = ?self.config.runtime.mode,
            "kr-relay listening"
        );

        let hub = DisabledHubConnector;
        hub.start(&self.config.hub).await?;

        let _active_rooms = self.rooms.active_count().await;
        let handler = DefaultProtocolHandler;

        tokio::try_join!(
            udp.run(&handler, shutdown_rx.clone()),
            tcp.run(handler.clone(), shutdown_rx),
        )?;

        tracing::info!("kr-relay stopped cleanly");
        Ok(())
    }
}
