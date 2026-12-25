use std::fmt::Write as _;
use std::future::Future;
use std::net::SocketAddr;

use bytes::Bytes;
use thiserror::Error;

pub const PROBE_REQUEST_MAGIC: &[u8; 4] = b"KRPR";
pub const PROBE_RESPONSE_MAGIC: &[u8; 4] = b"KRPO";
pub const PROBE_PACKET_LEN: usize = 16;
const HEX_PREVIEW_BYTES: usize = 32;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("received empty packet")]
    EmptyPacket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketKind {
    ProbeRequest,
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
    let kind = if raw.len() == PROBE_PACKET_LEN && raw.starts_with(PROBE_REQUEST_MAGIC) {
        PacketKind::ProbeRequest
    } else {
        PacketKind::Unknown
    };
    Ok(DecodedPacket { kind, payload: raw })
}

#[must_use]
pub fn build_probe_response(request: &[u8]) -> Option<[u8; PROBE_PACKET_LEN]> {
    if request.len() != PROBE_PACKET_LEN || !request.starts_with(PROBE_REQUEST_MAGIC) {
        return None;
    }
    let mut out = [0_u8; PROBE_PACKET_LEN];
    out[..4].copy_from_slice(PROBE_RESPONSE_MAGIC);
    out[4..].copy_from_slice(&request[4..]);
    Some(out)
}

#[must_use]
pub fn format_hex_preview(data: &[u8]) -> String {
    let take = data.len().min(HEX_PREVIEW_BYTES);
    let mut out = String::with_capacity(take * 3 + 4);
    for (i, byte) in data.iter().take(take).enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let _ = write!(out, "{byte:02x}");
    }
    if data.len() > take {
        out.push_str(" ...");
    }
    out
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
    fn echoes_valid_probe_packet() {
        let mut req = [0_u8; PROBE_PACKET_LEN];
        req[..4].copy_from_slice(PROBE_REQUEST_MAGIC);
        req[4..].copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);

        let resp = build_probe_response(&req);
        assert!(resp.is_some());
        if let Some(bytes) = resp {
            assert_eq!(&bytes[..4], PROBE_RESPONSE_MAGIC);
            assert_eq!(&bytes[4..], &req[4..]);
        }
    }

    #[test]
    fn formats_hex_preview_safely() {
        assert_eq!(format_hex_preview(&[0x0a, 0xff]), "0a ff");
    }
}
