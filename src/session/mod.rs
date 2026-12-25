use std::collections::HashMap;
use std::sync::Arc;

use thiserror::Error;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RoomId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PeerId(pub u64);

#[derive(Debug, Clone)]
pub struct RoomInfo {
    pub id: RoomId,
    pub name: String,
    pub host: PeerId,
    pub player_count: usize,
    pub max_players: usize,
}

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("relay room capacity reached ({0})")]
    CapacityReached(usize),
}

#[derive(Debug, Clone)]
pub struct RoomManager {
    max_rooms: usize,
    max_players_per_room: usize,
    inner: Arc<RwLock<RoomStore>>,
}

#[derive(Debug, Default)]
struct RoomStore {
    next_id: u64,
    rooms: HashMap<RoomId, RoomInfo>,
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

    pub async fn create_room(&self, name: String, host: PeerId) -> Result<RoomInfo, SessionError> {
        let mut store = self.inner.write().await;
        if store.rooms.len() >= self.max_rooms {
            return Err(SessionError::CapacityReached(self.max_rooms));
        }
        store.next_id += 1;
        let id = RoomId(store.next_id);
        let info = RoomInfo {
            id,
            name,
            host,
            player_count: 1,
            max_players: self.max_players_per_room,
        };
        store.rooms.insert(id, info.clone());
        drop(store);
        Ok(info)
    }

    pub async fn remove_room(&self, id: RoomId) -> Option<RoomInfo> {
        self.inner.write().await.rooms.remove(&id)
    }

    pub async fn active_count(&self) -> usize {
        self.inner.read().await.rooms.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn enforces_room_capacity() -> Result<(), SessionError> {
        let mgr = RoomManager::new(1, 8);
        let r1 = mgr.create_room("Match 1".to_owned(), PeerId(1)).await?;
        assert_eq!(mgr.active_count().await, 1);
        assert!(
            mgr.create_room("Match 2".to_owned(), PeerId(2))
                .await
                .is_err()
        );
        mgr.remove_room(r1.id).await;
        assert_eq!(mgr.active_count().await, 0);
        Ok(())
    }
}
