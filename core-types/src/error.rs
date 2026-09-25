use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BotError {
    #[error("book gap detected: expected seq {expected}, got {got}")]
    BookGap { expected: u64, got: u64 },
    #[error("book is invalid and must be resynchronised before use")]
    BookInvalid,
    #[error("book is stale: last update {last_update_ms} ms ago")]
    BookStale { last_update_ms: u64 },
    #[error("snapshot sequence mismatch: first_update_id={first} last_update_id={last} snapshot_last={snap}")]
    SnapshotMismatch { first: u64, last: u64, snap: u64 },
    #[error("feed disconnected")]
    FeedDisconnected,
    #[error("feed stale: no message for {elapsed_ms} ms")]
    FeedStale { elapsed_ms: u64 },
    #[error("malformed message: {reason}")]
    MalformedMessage { reason: String },
    #[error("websocket error: {0}")]
    WebSocket(String),
    #[error("http error: {0}")]
    Http(String),
    #[error("json parse error: {0}")]
    Json(String),
    #[error("missing credential: {0}")]
    MissingCredential(String),
    #[error("authentication failed: {0}")]
    AuthFailed(String),
    #[error("shutdown requested")]
    Shutdown,
    #[error("internal error: {0}")]
    Internal(String),
}

impl From<serde_json::Error> for BotError {
    fn from(e: serde_json::Error) -> Self {
        BotError::Json(e.to_string())
    }
}
