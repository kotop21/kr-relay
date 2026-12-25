use std::net::SocketAddr;

use bytes::Bytes;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::watch;

use crate::protocol::{ProtocolHandler, build_probe_response, format_hex_preview};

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
    debug_packets: bool,
}

impl UdpTransport {
    pub async fn bind(host: &str, port: u16, debug_packets: bool) -> Result<Self, NetError> {
        let addr_str = format!("{host}:{port}");
        let socket = UdpSocket::bind(&addr_str)
            .await
            .map_err(|source| NetError::BindUdp {
                addr: addr_str,
                source,
            })?;
        let local_addr = socket.local_addr()?;
        Ok(Self {
            socket,
            local_addr,
            debug_packets,
        })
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
                    let slice = &buf[..len];
                    if self.debug_packets {
                        tracing::info!(
                            transport = "UDP",
                            dir = "IN",
                            %peer,
                            len,
                            hex = %format_hex_preview(slice),
                            "packet"
                        );
                    }
                    if let Some(reply) = build_probe_response(slice) {
                        if let Err(err) = self.socket.send_to(&reply, peer).await {
                            tracing::warn!(%peer, error = %err, "Failed to send UDP probe reply");
                        } else if self.debug_packets {
                            tracing::info!(
                                transport = "UDP",
                                dir = "OUT",
                                %peer,
                                len = reply.len(),
                                hex = %format_hex_preview(&reply),
                                "probe reply"
                            );
                        }
                        continue;
                    }
                    let payload = Bytes::copy_from_slice(slice);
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
    debug_packets: bool,
}

impl TcpTransport {
    pub async fn bind(host: &str, port: u16, debug_packets: bool) -> Result<Self, NetError> {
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
            debug_packets,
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
        let debug_packets = self.debug_packets;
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
                                    let slice = &buf[..n];
                                    if debug_packets {
                                        tracing::info!(
                                            transport = "TCP",
                                            dir = "IN",
                                            %peer,
                                            len = n,
                                            hex = %format_hex_preview(slice),
                                            "packet"
                                        );
                                    }
                                    if let Some(reply) = build_probe_response(slice) {
                                        if let Err(err) = stream.write_all(&reply).await {
                                            tracing::warn!(%peer, error = %err, "Failed to send TCP probe reply");
                                            break;
                                        }
                                        if debug_packets {
                                            tracing::info!(
                                                transport = "TCP",
                                                dir = "OUT",
                                                %peer,
                                                len = reply.len(),
                                                hex = %format_hex_preview(&reply),
                                                "probe reply"
                                            );
                                        }
                                        continue;
                                    }
                                    let payload = Bytes::copy_from_slice(slice);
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
