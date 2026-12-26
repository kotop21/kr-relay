use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{RwLock, mpsc};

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
    #[error("invalid session token")]
    InvalidToken,
}

#[derive(Debug, Clone)]
struct PeerEntry {
    peer_id: u16,
    session_token: u64,
    is_host: bool,
    tx: Option<mpsc::Sender<Vec<u8>>>,
}

#[derive(Debug)]
struct RoomRecord {
    info: RoomInfo,
    last_seen: Instant,
    next_peer_id: u16,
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
                peers: vec![PeerEntry {
                    peer_id: 1,
                    session_token: token,
                    is_host: true,
                    tx: params.tx,
                }],
            },
        );
        drop(store);
        Ok((info, token))
    }

    pub async fn join_room(
        &self,
        room_id: RoomId,
        content_hash: &str,
        tx: Option<mpsc::Sender<Vec<u8>>>,
    ) -> Result<(RoomInfo, u16, u64), SessionError> {
        let mut store = self.inner.write().await;
        let next_token = store.alloc_token();
        let Some(rec) = store.rooms.get_mut(&room_id) else {
            return Err(SessionError::RoomNotFound(room_id.0));
        };
        if rec.info.status != LobbyStatus::Open {
            return Err(SessionError::RoomNotOpen(room_id.0));
        }
        if rec.info.player_count >= rec.info.max_players {
            return Err(SessionError::RoomFull(room_id.0));
        }
        if rec.info.content_hash != content_hash {
            return Err(SessionError::ContentHashMismatch);
        }
        let peer_id = rec.next_peer_id;
        rec.next_peer_id = rec.next_peer_id.wrapping_add(1).max(2);
        rec.peers.push(PeerEntry {
            peer_id,
            session_token: next_token,
            is_host: false,
            tx,
        });
        rec.info.player_count = rec.peers.len();
        rec.last_seen = Instant::now();
        let info = rec.info.clone();
        drop(store);
        Ok((info, peer_id, next_token))
    }

    pub async fn leave_or_disconnect(&self, room_id: RoomId, session_token: u64) -> bool {
        let mut store = self.inner.write().await;
        let Some(rec) = store.rooms.get_mut(&room_id) else {
            return false;
        };
        let Some(pos) = rec
            .peers
            .iter()
            .position(|p| p.session_token == session_token)
        else {
            return false;
        };
        let was_host = rec.peers[pos].is_host;
        rec.peers.remove(pos);
        if was_host || rec.peers.is_empty() {
            store.rooms.remove(&room_id);
        } else {
            rec.info.player_count = rec.peers.len();
            rec.last_seen = Instant::now();
        }
        drop(store);
        true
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
    ) -> Result<(), SessionError> {
        let mut store = self.inner.write().await;
        let Some(rec) = store.rooms.get_mut(&room_id) else {
            return Err(SessionError::RoomNotFound(room_id.0));
        };
        let is_host = rec
            .peers
            .iter()
            .any(|p| p.session_token == session_token && p.is_host);
        if !is_host {
            return Err(SessionError::InvalidToken);
        }
        rec.info.status = status;
        if let Some(cnt) = player_count {
            rec.info.player_count = cnt.clamp(1, rec.info.max_players);
        }
        rec.last_seen = Instant::now();
        drop(store);
        Ok(())
    }

    pub async fn relay_tunnel_data(
        &self,
        room_id: RoomId,
        session_token: u64,
        dest_peer_id: u16,
        frame: Vec<u8>,
    ) -> Result<(), SessionError> {
        let targets: Vec<mpsc::Sender<Vec<u8>>> = {
            let store = self.inner.read().await;
            let Some(rec) = store.rooms.get(&room_id) else {
                drop(store);
                return Err(SessionError::RoomNotFound(room_id.0));
            };
            let Some(sender) = rec.peers.iter().find(|p| p.session_token == session_token) else {
                drop(store);
                return Err(SessionError::InvalidToken);
            };
            let list = rec
                .peers
                .iter()
                .filter(|p| {
                    p.peer_id != sender.peer_id && (dest_peer_id == 0 || p.peer_id == dest_peer_id)
                })
                .filter_map(|p| p.tx.clone())
                .collect();
            drop(store);
            list
        };
        for tx in targets {
            let _ = tx.try_send(frame.clone());
        }
        Ok(())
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
    async fn validates_content_hash_and_cleans_up_host() -> Result<(), SessionError> {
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
            })
            .await?;
        assert!(mgr.join_room(room.id, "wrong", None).await.is_err());

        let (joined, peer_id, client_tok) = mgr.join_room(room.id, "abc123", None).await?;
        assert_eq!(peer_id, 2);
        assert_eq!(joined.player_count, 2);

        assert!(mgr.leave_or_disconnect(room.id, client_tok).await);
        assert_eq!(mgr.total_players().await, 1);

        assert!(mgr.leave_or_disconnect(room.id, host_tok).await);
        assert_eq!(mgr.active_count().await, 0);
        Ok(())
    }
}
