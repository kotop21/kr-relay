use std::future::Future;

use thiserror::Error;

use crate::config::HubConfig;

#[derive(Debug, Error)]
pub enum HubError {
    #[error("hub connector error: {0}")]
    Connection(String),
}

pub trait HubConnector: Send + Sync {
    fn start(&self, config: &HubConfig) -> impl Future<Output = Result<(), HubError>> + Send;
}

#[derive(Debug, Clone, Default)]
pub struct DisabledHubConnector;

impl HubConnector for DisabledHubConnector {
    fn start(&self, config: &HubConfig) -> impl Future<Output = Result<(), HubError>> + Send {
        if config.enabled {
            tracing::warn!(
                endpoint = %config.endpoint,
                "hub.enabled is true, but kr-hub client is not yet implemented in this build"
            );
        } else {
            tracing::info!("Hub registration disabled (standalone relay mode)");
        }
        std::future::ready(Ok(()))
    }
}
