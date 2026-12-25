use std::future::Future;
use std::net::SocketAddr;

use bytes::Bytes;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("received empty packet")]
    EmptyPacket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketKind {
    Unknown,
}

#[derive(Debug, Clone)]
pub struct DecodedPacket {
    pub kind: PacketKind,
    pub payload: Bytes,
}

pub fn decode_packet(raw: Bytes) -> Result<DecodedPacket, ProtocolError> {
    if raw.is_empty() {
        return Err(ProtocolError::EmptyPacket);
    }
    Ok(DecodedPacket {
        kind: PacketKind::Unknown,
        payload: raw,
    })
}

pub trait ProtocolHandler: Send + Sync {
    fn on_udp_packet(
        &self,
        peer: SocketAddr,
        payload: Bytes,
    ) -> impl Future<Output = Result<(), ProtocolError>> + Send;

    fn on_tcp_chunk(
        &self,
        peer: SocketAddr,
        payload: Bytes,
    ) -> impl Future<Output = Result<(), ProtocolError>> + Send;
}

#[derive(Debug, Clone, Default)]
pub struct DefaultProtocolHandler;

impl ProtocolHandler for DefaultProtocolHandler {
    fn on_udp_packet(
        &self,
        peer: SocketAddr,
        payload: Bytes,
    ) -> impl Future<Output = Result<(), ProtocolError>> + Send {
        let res = decode_packet(payload).map(|packet| {
            tracing::trace!(%peer, kind = ?packet.kind, len = packet.payload.len(), "UDP packet received");
        });
        std::future::ready(res)
    }

    fn on_tcp_chunk(
        &self,
        peer: SocketAddr,
        payload: Bytes,
    ) -> impl Future<Output = Result<(), ProtocolError>> + Send {
        let res = decode_packet(payload).map(|packet| {
            tracing::trace!(%peer, kind = ?packet.kind, len = packet.payload.len(), "TCP chunk received");
        });
        std::future::ready(res)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_empty_packet() {
        assert!(decode_packet(Bytes::new()).is_err());
    }

    #[test]
    fn decodes_non_empty_packet() -> Result<(), ProtocolError> {
        let pkt = decode_packet(Bytes::from_static(b"ping"))?;
        assert_eq!(pkt.kind, PacketKind::Unknown);
        assert_eq!(pkt.payload.len(), 4);
        Ok(())
    }
}
