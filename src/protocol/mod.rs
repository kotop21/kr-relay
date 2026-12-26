use std::fmt::Write as _;
use std::future::Future;
use std::net::SocketAddr;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::session::LobbyStatus;

pub const PROBE_REQUEST_MAGIC: &[u8; 4] = b"KRPR";
pub const PROBE_RESPONSE_MAGIC: &[u8; 4] = b"KRPO";
pub const PROBE_PACKET_LEN: usize = 16;

pub const UDP_RELAY_MAGIC: &[u8; 4] = b"KRRU";
pub const UDP_RELAY_HEADER_LEN: usize = 22;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UdpRelayPacket<'a> {
    pub room_id: u64,
    pub session_token: u64,
    pub peer_id: u16,
    pub payload: &'a [u8],
}

#[must_use]
pub fn decode_udp_relay(buf: &[u8]) -> Option<UdpRelayPacket<'_>> {
    if buf.len() < UDP_RELAY_HEADER_LEN || &buf[..4] != UDP_RELAY_MAGIC {
        return None;
    }
    let room_id = u64::from_be_bytes([
        buf[4], buf[5], buf[6], buf[7], buf[8], buf[9], buf[10], buf[11],
    ]);
    let session_token = u64::from_be_bytes([
        buf[12], buf[13], buf[14], buf[15], buf[16], buf[17], buf[18], buf[19],
    ]);
    let peer_id = u16::from_be_bytes([buf[20], buf[21]]);
    Some(UdpRelayPacket {
        room_id,
        session_token,
        peer_id,
        payload: &buf[UDP_RELAY_HEADER_LEN..],
    })
}

#[must_use]
pub fn encode_udp_relay(room_id: u64, src_peer_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(UDP_RELAY_HEADER_LEN + payload.len());
    out.extend_from_slice(UDP_RELAY_MAGIC);
    out.extend_from_slice(&room_id.to_be_bytes());
    out.extend_from_slice(&0_u64.to_be_bytes());
    out.extend_from_slice(&src_peer_id.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

pub const FRAME_MAGIC: &[u8; 4] = b"KRR1";
pub const FRAME_HEADER_LEN: usize = 8;

pub const MSG_CREATE_LOBBY: u8 = 0x01;
pub const MSG_LOBBY_CREATED: u8 = 0x02;
pub const MSG_JOIN_LOBBY: u8 = 0x03;
pub const MSG_LOBBY_JOINED: u8 = 0x04;
pub const MSG_ERROR: u8 = 0x05;
pub const MSG_LEAVE_LOBBY: u8 = 0x06;
pub const MSG_TUNNEL_DATA: u8 = 0x07;
pub const MSG_KEEPALIVE: u8 = 0x08;
pub const MSG_UPDATE_STATUS: u8 = 0x09;
pub const MSG_BAN_PEER: u8 = 0x0A;
pub const MSG_PEER_JOINED: u8 = 0x0B;
pub const MSG_PEER_LEFT: u8 = 0x0C;
pub const MSG_FASTXFER_DATA: u8 = 0x0D;
pub const FASTXFER_MAX_PAYLOAD_BYTES: usize = 32_768;

const HEX_PREVIEW_BYTES: usize = 32;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("received empty packet")]
    EmptyPacket,
    #[error("invalid frame magic")]
    InvalidMagic,
    #[error("frame payload size {size} exceeds limit {limit}")]
    FrameTooLarge { size: usize, limit: usize },
    #[error("frame payload exceeds u16 maximum ({0})")]
    FrameOverflow(usize),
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

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateLobbyReq {
    pub host_name: String,
    pub content_hash: String,
    #[serde(default)]
    pub max_players: Option<usize>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LobbyCreatedResp {
    pub room_id: u64,
    pub peer_id: u16,
    pub session_token: u64,
    pub max_players: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JoinLobbyReq {
    pub room_id: u64,
    pub player_name: String,
    pub content_hash: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LobbyJoinedResp {
    pub room_id: u64,
    pub peer_id: u16,
    pub session_token: u64,
    pub host_name: String,
    pub host_ip: String,
    pub player_count: usize,
    pub max_players: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorResp {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaveLobbyReq {
    pub room_id: u64,
    pub session_token: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeepaliveReq {
    pub room_id: u64,
    pub session_token: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateStatusReq {
    pub room_id: u64,
    pub session_token: u64,
    pub status: LobbyStatus,
    pub player_count: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BanPeerReq {
    pub room_id: u64,
    pub session_token: u64,
    pub target_peer_id: u16,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerJoinedEvent {
    pub room_id: u64,
    pub peer_id: u16,
    pub player_name: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerLeftEvent {
    pub room_id: u64,
    pub peer_id: u16,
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

pub fn encode_frame(msg_type: u8, payload: &[u8]) -> Result<Vec<u8>, ProtocolError> {
    let len_u16 =
        u16::try_from(payload.len()).map_err(|_| ProtocolError::FrameOverflow(payload.len()))?;
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(FRAME_MAGIC);
    out.push(msg_type);
    out.push(0);
    out.extend_from_slice(&len_u16.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

pub fn decode_frame_header(
    hdr: &[u8; FRAME_HEADER_LEN],
    max_packet_bytes: usize,
) -> Result<(u8, u8, usize), ProtocolError> {
    if &hdr[..4] != FRAME_MAGIC {
        return Err(ProtocolError::InvalidMagic);
    }
    let msg_type = hdr[4];
    let flags = hdr[5];
    let len = usize::from(u16::from_be_bytes([hdr[6], hdr[7]]));
    if len > max_packet_bytes {
        return Err(ProtocolError::FrameTooLarge {
            size: len,
            limit: max_packet_bytes,
        });
    }
    Ok((msg_type, flags, len))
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
    fn roundtrips_krr1_frame_header() -> Result<(), ProtocolError> {
        let frame = encode_frame(MSG_CREATE_LOBBY, b"{}")?;
        let mut hdr = [0_u8; FRAME_HEADER_LEN];
        hdr.copy_from_slice(&frame[..FRAME_HEADER_LEN]);
        let (msg_type, flags, len) = decode_frame_header(&hdr, 512)?;
        assert_eq!(msg_type, MSG_CREATE_LOBBY);
        assert_eq!(flags, 0);
        assert_eq!(len, 2);
        assert!(decode_frame_header(&hdr, 1).is_err());
        Ok(())
    }

    #[test]
    fn formats_hex_preview_safely() {
        assert_eq!(format_hex_preview(&[0x0a, 0xff]), "0a ff");
    }

    #[test]
    fn roundtrips_krru_udp_header() {
        let out = encode_udp_relay(42, 3, b"hello");
        assert_eq!(out.len(), UDP_RELAY_HEADER_LEN + 5);
        let decoded = decode_udp_relay(&out);
        assert!(decoded.is_some());
        if let Some(pkt) = decoded {
            assert_eq!(pkt.room_id, 42);
            assert_eq!(pkt.session_token, 0);
            assert_eq!(pkt.peer_id, 3);
            assert_eq!(pkt.payload, b"hello");
        }
        assert!(decode_udp_relay(b"NOPE").is_none());
    }
}
