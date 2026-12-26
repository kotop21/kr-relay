use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{RwLock, mpsc, watch};
use tokio::time::timeout;

use crate::protocol::{MSG_FASTXFER_DATA, MSG_TUNNEL_DATA, encode_frame};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RoomId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PeerId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LobbyStatus {
    Open,
    InGame,
    Private,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomInfo {
    pub id: RoomId,
    pub host_name: String,
    pub host_ip: String,
    pub host: PeerId,
    pub content_hash: String,
    pub status: LobbyStatus,
    pub is_private: bool,
    pub player_count: usize,
    pub max_players: usize,
}

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("relay room capacity reached ({0})")]
    CapacityReached(usize),
    #[error("room {0} not found")]
    RoomNotFound(u64),
    #[error("room {0} is not open for joining")]
    RoomNotOpen(u64),
    #[error("room {0} is full")]
    RoomFull(u64),
    #[error("game content hash does not match host")]
    ContentHashMismatch,
    #[error("you are banned from this lobby")]
    BannedFromRoom,
    #[error("invalid session token")]
    InvalidToken,
    #[error("cannot ban host")]
    CannotBanHost,
    #[error("peer {0} not found in room")]
    PeerNotFound(u16),
}

#[derive(Debug, Clone)]
struct PeerEntry {
    peer_id: u16,
    session_token: u64,
    is_host: bool,
    peer_ip: Option<IpAddr>,
    udp_addr: Option<SocketAddr>,
    tx: Option<mpsc::Sender<Vec<u8>>>,
    disconnect_tx: Option<watch::Sender<bool>>,
}

#[derive(Debug)]
struct RoomRecord {
    info: RoomInfo,
    last_seen: Instant,
    next_peer_id: u16,
    banned_ips: HashSet<IpAddr>,
    peers: Vec<PeerEntry>,
}

#[derive(Debug, Clone)]
pub struct RoomManager {
    max_rooms: usize,
    max_players_per_room: usize,
    inner: Arc<RwLock<RoomStore>>,
}

#[derive(Debug, Default)]
struct RoomStore {
    next_room_id: u64,
    next_token: u64,
    rooms: HashMap<RoomId, RoomRecord>,
}

impl RoomStore {
    fn alloc_token(&mut self) -> u64 {
        self.next_token = self.next_token.wrapping_add(1).max(1);
        self.next_token
    }
}

pub struct CreateRoomParams {
    pub host_name: String,
    pub host_ip: String,
    pub content_hash: String,
    pub max_players: Option<usize>,
    pub host: PeerId,
    pub is_private: bool,
    pub tx: Option<mpsc::Sender<Vec<u8>>>,
    pub disconnect_tx: Option<watch::Sender<bool>>,
}

pub struct JoinRoomParams {
    pub room_id: RoomId,
    pub content_hash: String,
    pub peer_ip: Option<IpAddr>,
    pub tx: Option<mpsc::Sender<Vec<u8>>>,
    pub disconnect_tx: Option<watch::Sender<bool>>,
}

pub struct JoinRoomResult {
    pub info: RoomInfo,
    pub peer_id: u16,
    pub session_token: u64,
    pub host_tx: Option<mpsc::Sender<Vec<u8>>>,
}

impl RoomManager {
    #[must_use]
    pub fn new(max_rooms: usize, max_players_per_room: usize) -> Self {
        Self {
            max_rooms,
            max_players_per_room,
            inner: Arc::new(RwLock::new(RoomStore::default())),
        }
    }

    pub async fn create_room(
        &self,
        host_name: String,
        host: PeerId,
        is_private: bool,
    ) -> Result<RoomInfo, SessionError> {
        let (info, _token) = self
            .create_room_with_hash(CreateRoomParams {
                host_name,
                host_ip: String::new(),
                content_hash: String::new(),
                max_players: None,
                host,
                is_private,
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        Ok(info)
    }

    pub async fn create_room_with_hash(
        &self,
        params: CreateRoomParams,
    ) -> Result<(RoomInfo, u64), SessionError> {
        let mut store = self.inner.write().await;
        if store.rooms.len() >= self.max_rooms {
            return Err(SessionError::CapacityReached(self.max_rooms));
        }
        store.next_room_id += 1;
        let id = RoomId(store.next_room_id);
        let token = store.alloc_token();
        let clamped_max = params
            .max_players
            .unwrap_or(self.max_players_per_room)
            .clamp(2, self.max_players_per_room.max(2));
        let status = if params.is_private {
            LobbyStatus::Private
        } else {
            LobbyStatus::Open
        };
        let host_ip_parsed = params.host_ip.parse::<IpAddr>().ok();
        let info = RoomInfo {
            id,
            host_name: params.host_name,
            host_ip: params.host_ip,
            host: params.host,
            content_hash: params.content_hash,
            status,
            is_private: params.is_private,
            player_count: 1,
            max_players: clamped_max,
        };
        store.rooms.insert(
            id,
            RoomRecord {
                info: info.clone(),
                last_seen: Instant::now(),
                next_peer_id: 2,
                banned_ips: HashSet::new(),
                peers: vec![PeerEntry {
                    peer_id: 1,
                    session_token: token,
                    is_host: true,
                    peer_ip: host_ip_parsed,
                    udp_addr: None,
                    tx: params.tx,
                    disconnect_tx: params.disconnect_tx,
                }],
            },
        );
        drop(store);
        Ok((info, token))
    }

    pub async fn join_room(&self, params: JoinRoomParams) -> Result<JoinRoomResult, SessionError> {
        let mut store = self.inner.write().await;
        let next_token = store.alloc_token();
        let Some(rec) = store.rooms.get_mut(&params.room_id) else {
            drop(store);
            return Err(SessionError::RoomNotFound(params.room_id.0));
        };
        if let Some(ip) = params.peer_ip
            && rec.banned_ips.contains(&ip)
        {
            drop(store);
            return Err(SessionError::BannedFromRoom);
        }
        if rec.info.status != LobbyStatus::Open {
            drop(store);
            return Err(SessionError::RoomNotOpen(params.room_id.0));
        }
        if rec.info.player_count >= rec.info.max_players {
            drop(store);
            return Err(SessionError::RoomFull(params.room_id.0));
        }
        if rec.info.content_hash != params.content_hash {
            drop(store);
            return Err(SessionError::ContentHashMismatch);
        }
        let peer_id = rec.next_peer_id;
        rec.next_peer_id = rec.next_peer_id.wrapping_add(1).max(2);
        let host_tx = rec
            .peers
            .iter()
            .find(|p| p.is_host)
            .and_then(|p| p.tx.clone());
        rec.peers.push(PeerEntry {
            peer_id,
            session_token: next_token,
            is_host: false,
            peer_ip: params.peer_ip,
            udp_addr: None,
            tx: params.tx,
            disconnect_tx: params.disconnect_tx,
        });
        rec.info.player_count = rec.peers.len();
        rec.last_seen = Instant::now();
        let info = rec.info.clone();
        drop(store);
        Ok(JoinRoomResult {
            info,
            peer_id,
            session_token: next_token,
            host_tx,
        })
    }

    pub async fn ban_peer(
        &self,
        room_id: RoomId,
        host_token: u64,
        target_peer_id: u16,
    ) -> Result<Option<IpAddr>, SessionError> {
        if target_peer_id == 1 {
            return Err(SessionError::CannotBanHost);
        }
        let mut store = self.inner.write().await;
        let Some(rec) = store.rooms.get_mut(&room_id) else {
            drop(store);
            return Err(SessionError::RoomNotFound(room_id.0));
        };
        let is_host = rec
            .peers
            .iter()
            .any(|p| p.session_token == host_token && p.is_host);
        if !is_host {
            drop(store);
            return Err(SessionError::InvalidToken);
        }
        let Some(pos) = rec.peers.iter().position(|p| p.peer_id == target_peer_id) else {
            drop(store);
            return Err(SessionError::PeerNotFound(target_peer_id));
        };
        let entry = rec.peers.remove(pos);
        if let Some(ip) = entry.peer_ip {
            rec.banned_ips.insert(ip);
        }
        if let Some(disc) = entry.disconnect_tx {
            let _ = disc.send(true);
        }
        rec.info.player_count = rec.peers.len();
        rec.last_seen = Instant::now();
        drop(store);
        Ok(entry.peer_ip)
    }

    pub async fn leave_or_disconnect(
        &self,
        room_id: RoomId,
        session_token: u64,
    ) -> Option<(bool, u16, Option<mpsc::Sender<Vec<u8>>>)> {
        let mut store = self.inner.write().await;
        let rec = store.rooms.get_mut(&room_id)?;
        let pos = rec
            .peers
            .iter()
            .position(|p| p.session_token == session_token)?;
        let removed = rec.peers.remove(pos);
        if removed.is_host || rec.peers.is_empty() {
            let _ = store.rooms.remove(&room_id);
            drop(store);
            return Some((true, removed.peer_id, None));
        }
        rec.info.player_count = rec.peers.len();
        rec.last_seen = Instant::now();
        let host_tx = rec
            .peers
            .iter()
            .find(|p| p.is_host)
            .and_then(|p| p.tx.clone());
        drop(store);
        Some((false, removed.peer_id, host_tx))
    }

    pub async fn touch(&self, room_id: RoomId, session_token: u64) -> bool {
        let mut store = self.inner.write().await;
        let touched = if let Some(rec) = store.rooms.get_mut(&room_id)
            && rec.peers.iter().any(|p| p.session_token == session_token)
        {
            rec.last_seen = Instant::now();
            true
        } else {
            false
        };
        drop(store);
        touched
    }

    pub async fn update_status(
        &self,
        room_id: RoomId,
        session_token: u64,
        status: LobbyStatus,
        player_count: Option<usize>,
    ) -> Result<(String, LobbyStatus, LobbyStatus), SessionError> {
        let mut store = self.inner.write().await;
        let Some(rec) = store.rooms.get_mut(&room_id) else {
            drop(store);
            return Err(SessionError::RoomNotFound(room_id.0));
        };
        let is_host = rec
            .peers
            .iter()
            .any(|p| p.session_token == session_token && p.is_host);
        if !is_host {
            drop(store);
            return Err(SessionError::InvalidToken);
        }
        let prev_status = rec.info.status;
        rec.info.status = status;
        if let Some(cnt) = player_count {
            rec.info.player_count = cnt.clamp(1, rec.info.max_players);
        }
        rec.last_seen = Instant::now();
        let host_name = rec.info.host_name.clone();
        drop(store);
        Ok((host_name, prev_status, status))
    }

    pub async fn relay_tunnel_data(
        &self,
        room_id: RoomId,
        session_token: u64,
        dest_peer_id: u16,
        body: &[u8],
    ) -> Result<usize, SessionError> {
        let (src_peer_id, targets): (u16, Vec<mpsc::Sender<Vec<u8>>>) = {
            let store = self.inner.read().await;
            let Some(rec) = store.rooms.get(&room_id) else {
                drop(store);
                return Err(SessionError::RoomNotFound(room_id.0));
            };
            let Some(sender) = rec.peers.iter().find(|p| p.session_token == session_token) else {
                drop(store);
                return Err(SessionError::InvalidToken);
            };
            let src = sender.peer_id;
            let list = rec
                .peers
                .iter()
                .filter(|p| p.peer_id != src && (dest_peer_id == 0 || p.peer_id == dest_peer_id))
                .filter_map(|p| p.tx.clone())
                .collect();
            drop(store);
            (src, list)
        };
        let mut rewritten = Vec::with_capacity(2 + body.len());
        rewritten.extend_from_slice(&src_peer_id.to_be_bytes());
        rewritten.extend_from_slice(body);
        let Ok(frame) = encode_frame(MSG_TUNNEL_DATA, &rewritten) else {
            return Ok(0);
        };
        let mut sent = 0usize;
        for tx in targets {
            if tx.try_send(frame.clone()).is_ok() {
                sent += 1;
            }
        }
        Ok(sent)
    }

    pub async fn relay_fastxfer_data(
        &self,
        room_id: RoomId,
        session_token: u64,
        dest_peer_id: u16,
        body: &[u8],
    ) -> Result<usize, SessionError> {
        let (src_peer_id, targets): (u16, Vec<mpsc::Sender<Vec<u8>>>) = {
            let store = self.inner.read().await;
            let Some(rec) = store.rooms.get(&room_id) else {
                drop(store);
                return Err(SessionError::RoomNotFound(room_id.0));
            };
            let Some(sender) = rec
                .peers
                .iter()
                .find(|p| p.session_token == session_token && p.is_host)
            else {
                drop(store);
                return Err(SessionError::InvalidToken);
            };
            let src = sender.peer_id;
            let list = rec
                .peers
                .iter()
                .filter(|p| p.peer_id != src && (dest_peer_id == 0 || p.peer_id == dest_peer_id))
                .filter_map(|p| p.tx.clone())
                .collect();
            drop(store);
            (src, list)
        };
        let mut rewritten = Vec::with_capacity(2 + body.len());
        rewritten.extend_from_slice(&src_peer_id.to_be_bytes());
        rewritten.extend_from_slice(body);
        let Ok(frame) = encode_frame(MSG_FASTXFER_DATA, &rewritten) else {
            return Ok(0);
        };
        let mut sent = 0usize;
        for tx in targets {
            if matches!(
                timeout(Duration::from_secs(5), tx.send(frame.clone())).await,
                Ok(Ok(()))
            ) {
                sent += 1;
            }
        }
        Ok(sent)
    }

    pub async fn route_udp_packet(
        &self,
        room_id: RoomId,
        session_token: u64,
        dest_peer_id: u16,
        sender_addr: SocketAddr,
        has_payload: bool,
    ) -> Result<(u16, Vec<SocketAddr>), SessionError> {
        let mut store = self.inner.write().await;
        let Some(rec) = store.rooms.get_mut(&room_id) else {
            drop(store);
            return Err(SessionError::RoomNotFound(room_id.0));
        };
        let Some(sender_idx) = rec
            .peers
            .iter()
            .position(|p| p.session_token == session_token)
        else {
            drop(store);
            return Err(SessionError::InvalidToken);
        };
        let src_peer_id = rec.peers[sender_idx].peer_id;
        rec.peers[sender_idx].udp_addr = Some(sender_addr);
        rec.last_seen = Instant::now();
        if !has_payload {
            drop(store);
            return Ok((src_peer_id, Vec::new()));
        }
        let targets = rec
            .peers
            .iter()
            .filter(|p| {
                p.peer_id != src_peer_id && (dest_peer_id == 0 || p.peer_id == dest_peer_id)
            })
            .filter_map(|p| p.udp_addr)
            .collect();
        drop(store);
        Ok((src_peer_id, targets))
    }

    pub async fn prune_idle(&self, timeout: Duration) -> usize {
        let mut store = self.inner.write().await;
        let now = Instant::now();
        let before = store.rooms.len();
        store
            .rooms
            .retain(|_, rec| now.duration_since(rec.last_seen) <= timeout);
        before.saturating_sub(store.rooms.len())
    }

    pub async fn remove_room(&self, id: RoomId) -> Option<RoomInfo> {
        self.inner.write().await.rooms.remove(&id).map(|r| r.info)
    }

    pub async fn active_count(&self) -> usize {
        self.inner.read().await.rooms.len()
    }

    pub async fn snapshot(&self) -> Vec<RoomInfo> {
        self.inner
            .read()
            .await
            .rooms
            .values()
            .map(|r| r.info.clone())
            .collect()
    }

    pub async fn total_players(&self) -> usize {
        self.inner
            .read()
            .await
            .rooms
            .values()
            .map(|r| r.info.player_count)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[tokio::test]
    async fn enforces_room_capacity_and_tracks_players() -> Result<(), SessionError> {
        let mgr = RoomManager::new(1, 8);
        let r1 = mgr
            .create_room("kotop21".to_owned(), PeerId(1), false)
            .await?;
        assert_eq!(mgr.active_count().await, 1);
        assert_eq!(mgr.total_players().await, 1);
        assert_eq!(r1.status, LobbyStatus::Open);
        assert!(
            mgr.create_room("other".to_owned(), PeerId(2), true)
                .await
                .is_err()
        );
        mgr.remove_room(r1.id).await;
        assert_eq!(mgr.active_count().await, 0);
        Ok(())
    }

    #[tokio::test]
    async fn validates_content_hash_and_per_room_ip_ban() -> Result<(), SessionError> {
        let mgr = RoomManager::new(4, 4);
        let (room, host_tok) = mgr
            .create_room_with_hash(CreateRoomParams {
                host_name: "host".to_owned(),
                host_ip: "127.0.0.1".to_owned(),
                content_hash: "abc123".to_owned(),
                max_players: None,
                host: PeerId(1),
                is_private: false,
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        assert!(
            mgr.join_room(JoinRoomParams {
                room_id: room.id,
                content_hash: "wrong".to_owned(),
                peer_ip: None,
                tx: None,
                disconnect_tx: None,
            })
            .await
            .is_err()
        );

        let peer_ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));
        let joined = mgr
            .join_room(JoinRoomParams {
                room_id: room.id,
                content_hash: "abc123".to_owned(),
                peer_ip: Some(peer_ip),
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        assert_eq!(joined.peer_id, 2);
        assert_eq!(joined.info.player_count, 2);

        assert!(
            mgr.ban_peer(room.id, joined.session_token, 1)
                .await
                .is_err()
        );
        assert!(mgr.ban_peer(room.id, host_tok, 1).await.is_err());
        let banned = mgr.ban_peer(room.id, host_tok, joined.peer_id).await?;
        assert_eq!(banned, Some(peer_ip));

        assert!(matches!(
            mgr.join_room(JoinRoomParams {
                room_id: room.id,
                content_hash: "abc123".to_owned(),
                peer_ip: Some(peer_ip),
                tx: None,
                disconnect_tx: None,
            })
            .await,
            Err(SessionError::BannedFromRoom)
        ));

        let (room2, _host2_tok) = mgr
            .create_room_with_hash(CreateRoomParams {
                host_name: "host".to_owned(),
                host_ip: "127.0.0.1".to_owned(),
                content_hash: "abc123".to_owned(),
                max_players: None,
                host: PeerId(1),
                is_private: false,
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        let rejoined = mgr
            .join_room(JoinRoomParams {
                room_id: room2.id,
                content_hash: "abc123".to_owned(),
                peer_ip: Some(peer_ip),
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        assert_eq!(rejoined.peer_id, 2);
        Ok(())
    }

    #[tokio::test]
    async fn fastxfer_relay_is_host_only() -> Result<(), SessionError> {
        let mgr = RoomManager::new(4, 4);
        let (peer_tx, mut peer_rx) = mpsc::channel::<Vec<u8>>(4);
        let (room, host_tok) = mgr
            .create_room_with_hash(CreateRoomParams {
                host_name: "host".to_owned(),
                host_ip: "127.0.0.1".to_owned(),
                content_hash: "h".to_owned(),
                max_players: None,
                host: PeerId(1),
                is_private: false,
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        let joined = mgr
            .join_room(JoinRoomParams {
                room_id: room.id,
                content_hash: "h".to_owned(),
                peer_ip: None,
                tx: Some(peer_tx),
                disconnect_tx: None,
            })
            .await?;

        assert!(matches!(
            mgr.relay_fastxfer_data(room.id, joined.session_token, 1, b"nope")
                .await,
            Err(SessionError::InvalidToken)
        ));
        let sent = mgr
            .relay_fastxfer_data(room.id, host_tok, 0, b"RAF2data")
            .await?;
        assert_eq!(sent, 1);
        let frame = peer_rx.try_recv().ok();
        assert!(frame.is_some());
        Ok(())
    }

    #[tokio::test]
    async fn routes_udp_packets_between_peers() -> Result<(), SessionError> {
        let mgr = RoomManager::new(4, 4);
        let (room, host_tok) = mgr
            .create_room_with_hash(CreateRoomParams {
                host_name: "host".to_owned(),
                host_ip: "127.0.0.1".to_owned(),
                content_hash: "h".to_owned(),
                max_players: None,
                host: PeerId(1),
                is_private: false,
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        let joined = mgr
            .join_room(JoinRoomParams {
                room_id: room.id,
                content_hash: "h".to_owned(),
                peer_ip: None,
                tx: None,
                disconnect_tx: None,
            })
            .await?;
        let host_addr = SocketAddr::from(([127, 0, 0, 1], 40001));
        let peer_addr = SocketAddr::from(([127, 0, 0, 1], 40002));
        let (_, empty) = mgr
            .route_udp_packet(room.id, host_tok, 0, host_addr, false)
            .await?;
        assert_eq!(empty, [] as [SocketAddr; 0]);
        let (src, targets) = mgr
            .route_udp_packet(room.id, joined.session_token, 1, peer_addr, true)
            .await?;
        assert_eq!(src, 2);
        assert_eq!(targets, vec![host_addr]);
        Ok(())
    }
}
