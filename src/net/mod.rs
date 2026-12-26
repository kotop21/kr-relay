use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::{Mutex, Notify, mpsc, watch};

use crate::config::LimitsConfig;
use crate::protocol::{
    CreateLobbyReq, ErrorResp, FRAME_HEADER_LEN, FRAME_MAGIC, JoinLobbyReq, KeepaliveReq,
    LeaveLobbyReq, LobbyCreatedResp, LobbyJoinedResp, MSG_CREATE_LOBBY, MSG_ERROR, MSG_JOIN_LOBBY,
    MSG_KEEPALIVE, MSG_LEAVE_LOBBY, MSG_LOBBY_CREATED, MSG_LOBBY_JOINED, MSG_TUNNEL_DATA,
    MSG_UPDATE_STATUS, PROBE_PACKET_LEN, PROBE_REQUEST_MAGIC, ProtocolHandler, UpdateStatusReq,
    build_probe_response, decode_frame_header, encode_frame, format_hex_preview,
};
use crate::session::{CreateRoomParams, PeerId, RoomId, RoomManager, SessionError};

const UDP_BUFFER_SIZE: usize = 65_535;
const PEER_QUEUE_CAP: usize = 64;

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

struct RateWindow {
    started: Instant,
    packets: u32,
    bytes: u64,
}

impl RateWindow {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            packets: 0,
            bytes: 0,
        }
    }

    fn allow(&mut self, pkt_bytes: usize, max_packets: u32, max_bytes: u64) -> bool {
        if self.started.elapsed() >= Duration::from_secs(1) {
            self.started = Instant::now();
            self.packets = 0;
            self.bytes = 0;
        }
        let next_packets = self.packets.saturating_add(1);
        let next_bytes = self.bytes.saturating_add(pkt_bytes as u64);
        if next_packets > max_packets || next_bytes > max_bytes {
            return false;
        }
        self.packets = next_packets;
        self.bytes = next_bytes;
        true
    }
}

pub struct UdpTransport {
    socket: UdpSocket,
    local_addr: SocketAddr,
    limits: LimitsConfig,
    debug_packets: bool,
}

impl UdpTransport {
    pub async fn bind(
        host: &str,
        port: u16,
        limits: LimitsConfig,
        debug_packets: bool,
    ) -> Result<Self, NetError> {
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
            limits,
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
        let mut rates: HashMap<IpAddr, RateWindow> = HashMap::new();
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
                    if len > self.limits.max_packet_bytes {
                        tracing::warn!(%peer, len, limit = self.limits.max_packet_bytes, "Dropping oversized UDP packet");
                        continue;
                    }
                    let window = rates.entry(peer.ip()).or_insert_with(RateWindow::new);
                    if !window.allow(len, self.limits.max_packets_per_sec, self.limits.max_bytes_per_sec) {
                        continue;
                    }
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
    limits: LimitsConfig,
    debug_packets: bool,
}

impl TcpTransport {
    pub async fn bind(
        host: &str,
        port: u16,
        limits: LimitsConfig,
        debug_packets: bool,
    ) -> Result<Self, NetError> {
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
            limits,
            debug_packets,
        })
    }

    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn run(
        &self,
        rooms: RoomManager,
        hub_notify: Arc<Notify>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<(), NetError> {
        let ip_counts: Arc<Mutex<HashMap<IpAddr, usize>>> = Arc::new(Mutex::new(HashMap::new()));
        let limits = self.limits.clone();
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
                    let (stream, peer) = accepted?;
                    let ip = peer.ip();
                    {
                        let mut counts = ip_counts.lock().await;
                        let current = counts.get(&ip).copied().unwrap_or(0);
                        if current >= limits.max_connections_per_ip {
                            tracing::warn!(%peer, limit = limits.max_connections_per_ip, "Rejected TCP connection (per-IP limit)");
                            continue;
                        }
                        counts.insert(ip, current + 1);
                    }

                    let conn_rooms = rooms.clone();
                    let conn_notify = Arc::clone(&hub_notify);
                    let conn_counts = Arc::clone(&ip_counts);
                    let conn_limits = limits.clone();
                    tokio::spawn(async move {
                        handle_tcp_client(
                            stream,
                            peer,
                            conn_rooms,
                            conn_notify,
                            conn_limits,
                            debug_packets,
                        )
                        .await;
                        let mut counts = conn_counts.lock().await;
                        if let Some(c) = counts.get_mut(&ip) {
                            if *c <= 1 {
                                counts.remove(&ip);
                            } else {
                                *c -= 1;
                            }
                        }
                        drop(counts);
                    });
                }
            }
        }
    }
}

fn send_json_frame(tx: &mpsc::Sender<Vec<u8>>, msg_type: u8, value: &impl serde::Serialize) {
    if let Ok(payload) = serde_json::to_vec(value)
        && let Ok(frame) = encode_frame(msg_type, &payload)
    {
        let _ = tx.try_send(frame);
    }
}

fn send_error(tx: &mpsc::Sender<Vec<u8>>, code: &str, message: impl Into<String>) {
    send_json_frame(
        tx,
        MSG_ERROR,
        &ErrorResp {
            code: code.to_owned(),
            message: message.into(),
        },
    );
}

const fn session_err_code(err: &SessionError) -> &'static str {
    match err {
        SessionError::CapacityReached(_) => "CAPACITY_REACHED",
        SessionError::RoomNotFound(_) => "ROOM_NOT_FOUND",
        SessionError::RoomNotOpen(_) => "ROOM_NOT_OPEN",
        SessionError::RoomFull(_) => "ROOM_FULL",
        SessionError::ContentHashMismatch => "CONTENT_HASH_MISMATCH",
        SessionError::InvalidToken => "INVALID_TOKEN",
    }
}

async fn handle_tcp_client(
    stream: TcpStream,
    peer: SocketAddr,
    rooms: RoomManager,
    hub_notify: Arc<Notify>,
    limits: LimitsConfig,
    debug_packets: bool,
) {
    let (mut reader, mut writer) = stream.into_split();
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(PEER_QUEUE_CAP);

    let writer_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            if writer.write_all(&frame).await.is_err() {
                break;
            }
        }
    });

    let mut active_session: Option<(RoomId, u64)> = None;
    let mut rate = RateWindow::new();
    let mut prefix = [0_u8; 4];

    loop {
        if reader.read_exact(&mut prefix).await.is_err() {
            break;
        }
        if &prefix == PROBE_REQUEST_MAGIC {
            let mut rest = [0_u8; PROBE_PACKET_LEN - 4];
            if reader.read_exact(&mut rest).await.is_err() {
                break;
            }
            let mut req = [0_u8; PROBE_PACKET_LEN];
            req[..4].copy_from_slice(&prefix);
            req[4..].copy_from_slice(&rest);
            if let Some(reply) = build_probe_response(&req) {
                let _ = tx.try_send(reply.to_vec());
            }
            continue;
        }
        if &prefix != FRAME_MAGIC {
            tracing::debug!(%peer, "Unknown TCP frame prefix; closing");
            break;
        }

        let mut hdr_tail = [0_u8; FRAME_HEADER_LEN - 4];
        if reader.read_exact(&mut hdr_tail).await.is_err() {
            break;
        }
        let mut hdr = [0_u8; FRAME_HEADER_LEN];
        hdr[..4].copy_from_slice(&prefix);
        hdr[4..].copy_from_slice(&hdr_tail);

        let Ok((msg_type, _flags, payload_len)) =
            decode_frame_header(&hdr, limits.max_packet_bytes)
        else {
            send_error(&tx, "FRAME_TOO_LARGE", "Packet exceeds max_packet_bytes");
            break;
        };

        if !rate.allow(
            payload_len + FRAME_HEADER_LEN,
            limits.max_packets_per_sec,
            limits.max_bytes_per_sec,
        ) {
            tracing::warn!(%peer, "TCP client exceeded rate limit; closing");
            break;
        }

        let mut payload = vec![0_u8; payload_len];
        if payload_len > 0 && reader.read_exact(&mut payload).await.is_err() {
            break;
        }

        if debug_packets {
            tracing::info!(
                transport = "TCP",
                dir = "IN",
                %peer,
                msg_type,
                len = payload_len,
                hex = %format_hex_preview(&payload),
                "frame"
            );
        }

        dispatch_frame(
            msg_type,
            &payload,
            peer,
            &rooms,
            &hub_notify,
            &tx,
            &mut active_session,
        )
        .await;
    }

    if let Some((room_id, token)) = active_session
        && rooms.leave_or_disconnect(room_id, token).await
    {
        hub_notify.notify_one();
    }
    drop(tx);
    let _ = writer_task.await;
}

async fn handle_create_lobby(
    payload: &[u8],
    peer: SocketAddr,
    rooms: &RoomManager,
    hub_notify: &Arc<Notify>,
    tx: &mpsc::Sender<Vec<u8>>,
    active_session: &mut Option<(RoomId, u64)>,
) {
    let Ok(req) = serde_json::from_slice::<CreateLobbyReq>(payload) else {
        send_error(tx, "BAD_REQUEST", "Invalid create lobby payload");
        return;
    };
    let host_name = req.host_name.trim().to_owned();
    if host_name.is_empty() {
        send_error(tx, "BAD_REQUEST", "hostName is required");
        return;
    }
    match rooms
        .create_room_with_hash(CreateRoomParams {
            host_name,
            host_ip: peer.ip().to_string(),
            content_hash: req.content_hash,
            max_players: req.max_players,
            host: PeerId(1),
            is_private: false,
            tx: Some(tx.clone()),
        })
        .await
    {
        Ok((info, token)) => {
            *active_session = Some((info.id, token));
            send_json_frame(
                tx,
                MSG_LOBBY_CREATED,
                &LobbyCreatedResp {
                    room_id: info.id.0,
                    peer_id: 1,
                    session_token: token,
                    max_players: info.max_players,
                },
            );
            hub_notify.notify_one();
        }
        Err(err) => send_error(tx, session_err_code(&err), err.to_string()),
    }
}

async fn handle_join_lobby(
    payload: &[u8],
    rooms: &RoomManager,
    hub_notify: &Arc<Notify>,
    tx: &mpsc::Sender<Vec<u8>>,
    active_session: &mut Option<(RoomId, u64)>,
) {
    let Ok(req) = serde_json::from_slice::<JoinLobbyReq>(payload) else {
        send_error(tx, "BAD_REQUEST", "Invalid join lobby payload");
        return;
    };
    match rooms
        .join_room(RoomId(req.room_id), &req.content_hash, Some(tx.clone()))
        .await
    {
        Ok((info, peer_id, token)) => {
            *active_session = Some((info.id, token));
            send_json_frame(
                tx,
                MSG_LOBBY_JOINED,
                &LobbyJoinedResp {
                    room_id: info.id.0,
                    peer_id,
                    session_token: token,
                    host_name: info.host_name,
                    host_ip: info.host_ip,
                    player_count: info.player_count,
                    max_players: info.max_players,
                },
            );
            hub_notify.notify_one();
        }
        Err(err) => send_error(tx, session_err_code(&err), err.to_string()),
    }
}

async fn dispatch_frame(
    msg_type: u8,
    payload: &[u8],
    peer: SocketAddr,
    rooms: &RoomManager,
    hub_notify: &Arc<Notify>,
    tx: &mpsc::Sender<Vec<u8>>,
    active_session: &mut Option<(RoomId, u64)>,
) {
    match msg_type {
        MSG_CREATE_LOBBY => {
            handle_create_lobby(payload, peer, rooms, hub_notify, tx, active_session).await;
        }
        MSG_JOIN_LOBBY => {
            handle_join_lobby(payload, rooms, hub_notify, tx, active_session).await;
        }
        MSG_LEAVE_LOBBY => {
            if let Ok(req) = serde_json::from_slice::<LeaveLobbyReq>(payload)
                && rooms
                    .leave_or_disconnect(RoomId(req.room_id), req.session_token)
                    .await
            {
                *active_session = None;
                hub_notify.notify_one();
            }
        }
        MSG_KEEPALIVE => {
            if let Ok(req) = serde_json::from_slice::<KeepaliveReq>(payload) {
                rooms.touch(RoomId(req.room_id), req.session_token).await;
            }
        }
        MSG_UPDATE_STATUS => {
            let Ok(req) = serde_json::from_slice::<UpdateStatusReq>(payload) else {
                send_error(tx, "BAD_REQUEST", "Invalid update status payload");
                return;
            };
            match rooms
                .update_status(
                    RoomId(req.room_id),
                    req.session_token,
                    req.status,
                    req.player_count,
                )
                .await
            {
                Ok(()) => hub_notify.notify_one(),
                Err(err) => send_error(tx, session_err_code(&err), err.to_string()),
            }
        }
        MSG_TUNNEL_DATA => {
            if let Some((room_id, token)) = *active_session
                && payload.len() >= 2
            {
                let dest_peer_id = u16::from_be_bytes([payload[0], payload[1]]);
                if let Ok(frame) = encode_frame(MSG_TUNNEL_DATA, payload) {
                    let _ = rooms
                        .relay_tunnel_data(room_id, token, dest_peer_id, frame)
                        .await;
                }
            }
        }
        _ => send_error(
            tx,
            "UNKNOWN_MSG",
            format!("Unknown message type {msg_type}"),
        ),
    }
}
