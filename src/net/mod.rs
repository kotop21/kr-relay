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
    BanPeerReq, CreateLobbyReq, ErrorResp, FASTXFER_MAX_PAYLOAD_BYTES, FRAME_HEADER_LEN,
    FRAME_MAGIC, JoinLobbyReq, KeepaliveReq, LeaveLobbyReq, LobbyCreatedResp, LobbyJoinedResp,
    MSG_BAN_PEER, MSG_CREATE_LOBBY, MSG_ERROR, MSG_FASTXFER_DATA, MSG_JOIN_LOBBY, MSG_KEEPALIVE,
    MSG_LEAVE_LOBBY, MSG_LOBBY_CREATED, MSG_LOBBY_JOINED, MSG_PEER_JOINED, MSG_PEER_LEFT,
    MSG_TUNNEL_DATA, MSG_UPDATE_STATUS, PROBE_PACKET_LEN, PROBE_REQUEST_MAGIC, PeerJoinedEvent,
    PeerLeftEvent, ProtocolHandler, UpdateStatusReq, build_probe_response, decode_frame_header,
    decode_udp_relay, encode_udp_relay, format_hex_preview,
};
use crate::session::{
    CreateRoomParams, JoinRoomParams, LobbyStatus, PeerId, RoomId, RoomManager, SessionError,
};

const UDP_BUFFER_SIZE: usize = 65_535;
const PEER_QUEUE_CAP: usize = 128;
const FASTXFER_MAX_BYTES_PER_SEC: u64 = 16 * 1024 * 1024;
const FASTXFER_MAX_PACKETS_PER_SEC: u32 = 2048;
const CREATE_LOBBY_COOLDOWN: Duration = Duration::from_secs(2);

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
        rooms: RoomManager,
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
                        tracing::info!("UDP in peer={peer} len={len} hex={}", format_hex_preview(slice));
                    }
                    if let Some(reply) = build_probe_response(slice) {
                        if let Err(err) = self.socket.send_to(&reply, peer).await {
                            tracing::warn!(%peer, error = %err, "Failed to send UDP probe reply");
                        } else if self.debug_packets {
                            tracing::info!("UDP out peer={peer} len={} hex={}", reply.len(), format_hex_preview(&reply));
                        }
                        continue;
                    }
                    if let Some(pkt) = decode_udp_relay(slice) {
                        if let Ok((src_peer_id, targets)) = rooms
                            .route_udp_packet(
                                RoomId(pkt.room_id),
                                pkt.session_token,
                                pkt.peer_id,
                                peer,
                                !pkt.payload.is_empty(),
                            )
                            .await
                            && !targets.is_empty()
                        {
                            let out = encode_udp_relay(pkt.room_id, src_peer_id, pkt.payload);
                            for dst in &targets {
                                let _ = self.socket.send_to(&out, *dst).await;
                            }
                            if self.debug_packets {
                                tracing::info!(
                                    "UDP relay room={} src={src_peer_id} dest={} targets={} len={}",
                                    pkt.room_id,
                                    pkt.peer_id,
                                    targets.len(),
                                    pkt.payload.len()
                                );
                            }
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
        let create_cooldowns: Arc<Mutex<HashMap<IpAddr, Instant>>> =
            Arc::new(Mutex::new(HashMap::new()));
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
                        drop(counts);
                    }

                    let conn_rooms = rooms.clone();
                    let conn_notify = Arc::clone(&hub_notify);
                    let conn_counts = Arc::clone(&ip_counts);
                    let conn_cooldowns = Arc::clone(&create_cooldowns);
                    let conn_limits = limits.clone();
                    tokio::spawn(async move {
                        handle_tcp_client(
                            stream,
                            peer,
                            conn_rooms,
                            conn_notify,
                            conn_cooldowns,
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
        && let Ok(frame) = crate::protocol::encode_frame(msg_type, &payload)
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
        SessionError::BannedFromRoom => "BANNED_FROM_ROOM",
        SessionError::InvalidToken => "INVALID_TOKEN",
        SessionError::CannotBanHost => "CANNOT_BAN_HOST",
        SessionError::PeerNotFound(_) => "PEER_NOT_FOUND",
    }
}

struct ClientCtx<'a> {
    peer: SocketAddr,
    rooms: &'a RoomManager,
    hub_notify: &'a Arc<Notify>,
    create_cooldowns: &'a Arc<Mutex<HashMap<IpAddr, Instant>>>,
    tx: &'a mpsc::Sender<Vec<u8>>,
    disconnect_tx: &'a watch::Sender<bool>,
    debug_packets: bool,
}

fn allow_frame(
    msg_type: u8,
    frame_bytes: usize,
    rate: &mut RateWindow,
    fastxfer_rate: &mut RateWindow,
    limits: &LimitsConfig,
) -> bool {
    if msg_type == MSG_FASTXFER_DATA {
        fastxfer_rate.allow(
            frame_bytes,
            FASTXFER_MAX_PACKETS_PER_SEC,
            FASTXFER_MAX_BYTES_PER_SEC,
        )
    } else {
        rate.allow(
            frame_bytes,
            limits.max_packets_per_sec,
            limits.max_bytes_per_sec,
        )
    }
}

async fn cleanup_session(
    rooms: &RoomManager,
    hub_notify: &Arc<Notify>,
    active_session: Option<(RoomId, u64)>,
) {
    if let Some((room_id, token)) = active_session
        && let Some((room_removed, peer_id, host_tx)) =
            rooms.leave_or_disconnect(room_id, token).await
    {
        if room_removed {
            tracing::info!("Room #{} closed", room_id.0);
        } else {
            tracing::info!("Peer #{} left room #{}", peer_id, room_id.0);
        }
        if let Some(htx) = host_tx {
            send_json_frame(
                &htx,
                MSG_PEER_LEFT,
                &PeerLeftEvent {
                    room_id: room_id.0,
                    peer_id,
                },
            );
        }
        hub_notify.notify_one();
    }
}

async fn handle_tcp_client(
    stream: TcpStream,
    peer: SocketAddr,
    rooms: RoomManager,
    hub_notify: Arc<Notify>,
    create_cooldowns: Arc<Mutex<HashMap<IpAddr, Instant>>>,
    limits: LimitsConfig,
    debug_packets: bool,
) {
    if let Err(err) = stream.set_nodelay(true) {
        tracing::debug!("Failed to enable TCP_NODELAY for {peer}: {err}");
    }
    let (mut reader, mut writer) = stream.into_split();
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(PEER_QUEUE_CAP);
    let (disconnect_tx, mut disconnect_rx) = watch::channel(false);

    let writer_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            if writer.write_all(&frame).await.is_err() {
                break;
            }
        }
    });

    let mut active_session: Option<(RoomId, u64)> = None;
    let mut rate = RateWindow::new();
    let mut fastxfer_rate = RateWindow::new();
    let mut prefix = [0_u8; 4];
    let ctx = ClientCtx {
        peer,
        rooms: &rooms,
        hub_notify: &hub_notify,
        create_cooldowns: &create_cooldowns,
        tx: &tx,
        disconnect_tx: &disconnect_tx,
        debug_packets,
    };

    loop {
        tokio::select! {
            _ = disconnect_rx.changed() => {
                if *disconnect_rx.borrow() {
                    tracing::info!("Disconnecting peer={peer} (banned/kicked)");
                    break;
                }
            }
            res = reader.read_exact(&mut prefix) => {
                if res.is_err() {
                    break;
                }
            }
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
            tracing::debug!("Unknown TCP frame prefix from peer={peer}; closing");
            break;
        }

        let mut hdr_tail = [0_u8; FRAME_HEADER_LEN - 4];
        if reader.read_exact(&mut hdr_tail).await.is_err() {
            break;
        }
        let mut hdr = [0_u8; FRAME_HEADER_LEN];
        hdr[..4].copy_from_slice(&prefix);
        hdr[4..].copy_from_slice(&hdr_tail);

        let max_len = if hdr[4] == MSG_FASTXFER_DATA {
            limits.max_packet_bytes.max(FASTXFER_MAX_PAYLOAD_BYTES)
        } else {
            limits.max_packet_bytes
        };
        let Ok((msg_type, _flags, payload_len)) = decode_frame_header(&hdr, max_len) else {
            send_error(&tx, "FRAME_TOO_LARGE", "Packet exceeds max_packet_bytes");
            break;
        };

        if !allow_frame(
            msg_type,
            payload_len + FRAME_HEADER_LEN,
            &mut rate,
            &mut fastxfer_rate,
            &limits,
        ) {
            tracing::warn!("Peer {peer} exceeded rate limit; closing");
            break;
        }

        let mut payload = vec![0_u8; payload_len];
        if payload_len > 0 && reader.read_exact(&mut payload).await.is_err() {
            break;
        }

        if debug_packets {
            tracing::info!(
                "TCP in peer={peer} type=0x{msg_type:02x} len={payload_len} hex={}",
                format_hex_preview(&payload)
            );
        }

        dispatch_frame(&ctx, msg_type, &payload, &mut active_session).await;
    }

    cleanup_session(&rooms, &hub_notify, active_session).await;
    drop(tx);
    let _ = writer_task.await;
}

async fn handle_create_lobby(
    ctx: &ClientCtx<'_>,
    payload: &[u8],
    active_session: &mut Option<(RoomId, u64)>,
) {
    let Ok(req) = serde_json::from_slice::<CreateLobbyReq>(payload) else {
        send_error(ctx.tx, "BAD_REQUEST", "Invalid create lobby payload");
        return;
    };
    let host_name = req.host_name.trim().to_owned();
    if host_name.is_empty() {
        send_error(ctx.tx, "BAD_REQUEST", "hostName is required");
        return;
    }
    {
        let mut cooldowns = ctx.create_cooldowns.lock().await;
        let now = Instant::now();
        if let Some(last) = cooldowns.get(&ctx.peer.ip())
            && now.duration_since(*last) < CREATE_LOBBY_COOLDOWN
        {
            drop(cooldowns);
            tracing::warn!("Rate-limited create lobby from {}", ctx.peer.ip());
            send_error(
                ctx.tx,
                "RATE_LIMITED",
                "Please wait before creating another lobby",
            );
            return;
        }
        cooldowns.insert(ctx.peer.ip(), now);
        drop(cooldowns);
    }
    match ctx
        .rooms
        .create_room_with_hash(CreateRoomParams {
            host_name,
            host_ip: ctx.peer.ip().to_string(),
            content_hash: req.content_hash,
            max_players: req.max_players,
            host: PeerId(1),
            is_private: false,
            tx: Some(ctx.tx.clone()),
            disconnect_tx: Some(ctx.disconnect_tx.clone()),
        })
        .await
    {
        Ok((info, token)) => {
            *active_session = Some((info.id, token));
            tracing::info!("Created room #{} by '{}'", info.id.0, info.host_name);
            send_json_frame(
                ctx.tx,
                MSG_LOBBY_CREATED,
                &LobbyCreatedResp {
                    room_id: info.id.0,
                    peer_id: 1,
                    session_token: token,
                    max_players: info.max_players,
                },
            );
            ctx.hub_notify.notify_one();
        }
        Err(err) => send_error(ctx.tx, session_err_code(&err), err.to_string()),
    }
}

async fn handle_join_lobby(
    ctx: &ClientCtx<'_>,
    payload: &[u8],
    active_session: &mut Option<(RoomId, u64)>,
) {
    let Ok(req) = serde_json::from_slice::<JoinLobbyReq>(payload) else {
        send_error(ctx.tx, "BAD_REQUEST", "Invalid join lobby payload");
        return;
    };
    match ctx
        .rooms
        .join_room(JoinRoomParams {
            room_id: RoomId(req.room_id),
            content_hash: req.content_hash,
            peer_ip: Some(ctx.peer.ip()),
            tx: Some(ctx.tx.clone()),
            disconnect_tx: Some(ctx.disconnect_tx.clone()),
        })
        .await
    {
        Ok(res) => {
            *active_session = Some((res.info.id, res.session_token));
            tracing::info!(
                "'{}' (peer #{}) joined room #{} ('{}', players={})",
                req.player_name,
                res.peer_id,
                res.info.id.0,
                res.info.host_name,
                res.info.player_count
            );
            send_json_frame(
                ctx.tx,
                MSG_LOBBY_JOINED,
                &LobbyJoinedResp {
                    room_id: res.info.id.0,
                    peer_id: res.peer_id,
                    session_token: res.session_token,
                    host_name: res.info.host_name,
                    host_ip: res.info.host_ip,
                    player_count: res.info.player_count,
                    max_players: res.info.max_players,
                },
            );
            if let Some(htx) = res.host_tx {
                send_json_frame(
                    &htx,
                    MSG_PEER_JOINED,
                    &PeerJoinedEvent {
                        room_id: res.info.id.0,
                        peer_id: res.peer_id,
                        player_name: req.player_name,
                    },
                );
            }
            ctx.hub_notify.notify_one();
        }
        Err(err) => {
            tracing::warn!(
                "Join rejected for '{}' on room #{}: {}",
                req.player_name,
                req.room_id,
                session_err_code(&err)
            );
            send_error(ctx.tx, session_err_code(&err), err.to_string());
        }
    }
}

async fn handle_ban_peer(ctx: &ClientCtx<'_>, payload: &[u8]) {
    let Ok(req) = serde_json::from_slice::<BanPeerReq>(payload) else {
        send_error(ctx.tx, "BAD_REQUEST", "Invalid ban peer payload");
        return;
    };
    match ctx
        .rooms
        .ban_peer(RoomId(req.room_id), req.session_token, req.target_peer_id)
        .await
    {
        Ok(ip) => {
            tracing::info!(
                "Banned peer #{} from room #{} (ip={ip:?})",
                req.target_peer_id,
                req.room_id
            );
            send_json_frame(
                ctx.tx,
                MSG_PEER_LEFT,
                &PeerLeftEvent {
                    room_id: req.room_id,
                    peer_id: req.target_peer_id,
                },
            );
            ctx.hub_notify.notify_one();
        }
        Err(err) => send_error(ctx.tx, session_err_code(&err), err.to_string()),
    }
}

async fn handle_leave_lobby(
    ctx: &ClientCtx<'_>,
    payload: &[u8],
    active_session: &mut Option<(RoomId, u64)>,
) {
    if let Ok(req) = serde_json::from_slice::<LeaveLobbyReq>(payload)
        && let Some((room_removed, peer_id, host_tx)) = ctx
            .rooms
            .leave_or_disconnect(RoomId(req.room_id), req.session_token)
            .await
    {
        *active_session = None;
        if room_removed {
            tracing::info!("Room #{} closed", req.room_id);
        } else {
            tracing::info!("Peer #{} left room #{}", peer_id, req.room_id);
        }
        if let Some(htx) = host_tx {
            send_json_frame(
                &htx,
                MSG_PEER_LEFT,
                &PeerLeftEvent {
                    room_id: req.room_id,
                    peer_id,
                },
            );
        }
        ctx.hub_notify.notify_one();
    }
}

async fn dispatch_frame(
    ctx: &ClientCtx<'_>,
    msg_type: u8,
    payload: &[u8],
    active_session: &mut Option<(RoomId, u64)>,
) {
    match msg_type {
        MSG_CREATE_LOBBY => handle_create_lobby(ctx, payload, active_session).await,
        MSG_JOIN_LOBBY => handle_join_lobby(ctx, payload, active_session).await,
        MSG_LEAVE_LOBBY => handle_leave_lobby(ctx, payload, active_session).await,
        MSG_KEEPALIVE => {
            if let Ok(req) = serde_json::from_slice::<KeepaliveReq>(payload) {
                ctx.rooms
                    .touch(RoomId(req.room_id), req.session_token)
                    .await;
            }
        }
        MSG_UPDATE_STATUS => {
            let Ok(req) = serde_json::from_slice::<UpdateStatusReq>(payload) else {
                send_error(ctx.tx, "BAD_REQUEST", "Invalid update status payload");
                return;
            };
            match ctx
                .rooms
                .update_status(
                    RoomId(req.room_id),
                    req.session_token,
                    req.status,
                    req.player_count,
                )
                .await
            {
                Ok((host_name, prev_status, new_status)) => {
                    if prev_status != new_status {
                        match (prev_status, new_status) {
                            (_, LobbyStatus::InGame) => tracing::info!(
                                "Match started in room #{} ('{host_name}')",
                                req.room_id
                            ),
                            (LobbyStatus::InGame, LobbyStatus::Open) => tracing::info!(
                                "Match ended in room #{} ('{host_name}')",
                                req.room_id
                            ),
                            _ => tracing::info!(
                                "Room #{} ('{host_name}') status changed to {new_status:?}",
                                req.room_id
                            ),
                        }
                    }
                    ctx.hub_notify.notify_one();
                }
                Err(err) => send_error(ctx.tx, session_err_code(&err), err.to_string()),
            }
        }
        MSG_BAN_PEER => handle_ban_peer(ctx, payload).await,
        MSG_TUNNEL_DATA => {
            if let Some((room_id, token)) = *active_session
                && payload.len() >= 2
            {
                let dest_peer_id = u16::from_be_bytes([payload[0], payload[1]]);
                let body = &payload[2..];
                if let Ok(sent) = ctx
                    .rooms
                    .relay_tunnel_data(room_id, token, dest_peer_id, body)
                    .await
                    && ctx.debug_packets
                {
                    tracing::info!(
                        "TCP out room={} dest={dest_peer_id} sent={sent} len={}",
                        room_id.0,
                        body.len()
                    );
                }
            }
        }
        MSG_FASTXFER_DATA => {
            if let Some((room_id, token)) = *active_session
                && payload.len() >= 2
            {
                let dest_peer_id = u16::from_be_bytes([payload[0], payload[1]]);
                let body = &payload[2..];
                if let Ok(sent) = ctx
                    .rooms
                    .relay_fastxfer_data(room_id, token, dest_peer_id, body)
                    .await
                    && ctx.debug_packets
                {
                    tracing::info!(
                        "TCP fastxfer room={} dest={dest_peer_id} sent={sent} len={}",
                        room_id.0,
                        body.len()
                    );
                }
            }
        }
        _ => send_error(
            ctx.tx,
            "UNKNOWN_MSG",
            format!("Unknown message type {msg_type}"),
        ),
    }
}
