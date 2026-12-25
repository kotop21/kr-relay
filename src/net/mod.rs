use std::net::SocketAddr;

use bytes::Bytes;
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::watch;

use crate::protocol::ProtocolHandler;

const UDP_BUFFER_SIZE: usize = 65_535;
const TCP_BUFFER_SIZE: usize = 4_096;

#[derive(Debug, Error)]
pub enum NetError {
    #[error("failed to bind UDP socket on '{addr}': {source}")]
    BindUdp {
        addr: String,
        source: std::io::Error,
    },
    #[error("failed to bind TCP listener on '{addr}': {source}")]
    BindTcp {
        addr: String,
        source: std::io::Error,
    },
    #[error("network I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub struct UdpTransport {
    socket: UdpSocket,
    local_addr: SocketAddr,
}

impl UdpTransport {
    pub async fn bind(host: &str, port: u16) -> Result<Self, NetError> {
        let addr_str = format!("{host}:{port}");
        let socket = UdpSocket::bind(&addr_str)
            .await
            .map_err(|source| NetError::BindUdp {
                addr: addr_str,
                source,
            })?;
        let local_addr = socket.local_addr()?;
        Ok(Self { socket, local_addr })
    }

    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn run<H: ProtocolHandler>(
        &self,
        handler: &H,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), NetError> {
        let mut buf = vec![0_u8; UDP_BUFFER_SIZE];
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        tracing::info!("UDP transport shutting down");
                        return Ok(());
                    }
                }
                recv = self.socket.recv_from(&mut buf) => {
                    let (len, peer) = recv?;
                    let payload = Bytes::copy_from_slice(&buf[..len]);
                    if let Err(err) = handler.on_udp_packet(peer, payload).await {
                        tracing::warn!(%peer, error = %err, "Failed to handle UDP packet");
                    }
                }
            }
        }
    }
}

pub struct TcpTransport {
    listener: TcpListener,
    local_addr: SocketAddr,
}

impl TcpTransport {
    pub async fn bind(host: &str, port: u16) -> Result<Self, NetError> {
        let addr_str = format!("{host}:{port}");
        let listener = TcpListener::bind(&addr_str)
            .await
            .map_err(|source| NetError::BindTcp {
                addr: addr_str,
                source,
            })?;
        let local_addr = listener.local_addr()?;
        Ok(Self {
            listener,
            local_addr,
        })
    }

    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn run<H: ProtocolHandler + Clone + 'static>(
        &self,
        handler: H,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), NetError> {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        tracing::info!("TCP transport shutting down");
                        return Ok(());
                    }
                }
                accepted = self.listener.accept() => {
                    let (mut stream, peer) = accepted?;
                    let conn_handler = handler.clone();
                    tokio::spawn(async move {
                        let mut buf = [0_u8; TCP_BUFFER_SIZE];
                        loop {
                            match stream.read(&mut buf).await {
                                Ok(0) => {
                                    tracing::debug!(%peer, "TCP peer disconnected");
                                    break;
                                }
                                Ok(n) => {
                                    let payload = Bytes::copy_from_slice(&buf[..n]);
                                    if let Err(err) = conn_handler.on_tcp_chunk(peer, payload).await {
                                        tracing::warn!(%peer, error = %err, "Failed to handle TCP chunk");
                                        break;
                                    }
                                }
                                Err(err) => {
                                    tracing::warn!(%peer, error = %err, "TCP read error");
                                    break;
                                }
                            }
                        }
                    });
                }
            }
        }
    }
}
