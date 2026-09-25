use crate::numeric::Timestamp;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FeedStatus {
    Connecting,
    Live,
    Reconnecting,
    Resyncing,
    Stopped,
    Stale,
    Error,
    Invalid,
}

impl FeedStatus {
    pub fn is_usable(&self) -> bool {
        matches!(self, FeedStatus::Live)
    }
}

impl std::fmt::Display for FeedStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FeedStatus::Connecting => write!(f, "CONNECTING"),
            FeedStatus::Live => write!(f, "LIVE"),
            FeedStatus::Reconnecting => write!(f, "RECONNECTING"),
            FeedStatus::Resyncing => write!(f, "RESYNCING"),
            FeedStatus::Stopped => write!(f, "STOPPED"),
            FeedStatus::Stale => write!(f, "STALE"),
            FeedStatus::Error => write!(f, "ERROR"),
            FeedStatus::Invalid => write!(f, "INVALID"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedHealth {
    pub status: FeedStatus,
    pub last_message_at: Option<Timestamp>,
    pub reconnect_count: u32,
    pub resync_count: u32,
    pub messages_received: u64,
    pub errors: u32,
}

impl FeedHealth {
    pub fn new() -> Self {
        Self {
            status: FeedStatus::Connecting,
            last_message_at: None,
            reconnect_count: 0,
            resync_count: 0,
            messages_received: 0,
            errors: 0,
        }
    }
    pub fn record_message(&mut self) {
        self.last_message_at = Some(Timestamp::now_ms());
        self.messages_received += 1;
    }
    pub fn record_error(&mut self) {
        self.errors += 1;
    }
    pub fn record_reconnect(&mut self) {
        self.reconnect_count += 1;
        self.status = FeedStatus::Reconnecting;
    }
    pub fn record_resync(&mut self) {
        self.resync_count += 1;
        self.status = FeedStatus::Resyncing;
    }
    pub fn elapsed_since_last_ms(&self) -> Option<u64> {
        self.last_message_at.map(|t| t.elapsed_ms())
    }
    pub fn is_stale(&self, threshold_ms: u64) -> bool {
        self.elapsed_since_last_ms()
            .map(|e| e > threshold_ms)
            .unwrap_or(false)
    }
}

impl Default for FeedHealth {
    fn default() -> Self {
        Self::new()
    }
}
