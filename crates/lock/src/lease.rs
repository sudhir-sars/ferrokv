use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone)]
pub struct Lease {
    pub token: String,
    pub owner_id: String,
    pub expires_at: u64,
}

impl Lease {
    pub fn new(owner_id: String, ttl_ms: u64) -> Self {
        Self {
            token: uuid::Uuid::new_v4().to_string(),
            owner_id,
            expires_at: now_ms() + ttl_ms,
        }
    }

    pub fn is_expired(&self) -> bool {
        now_ms() >= self.expires_at
    }

    pub fn renew(&mut self, ttl_ms: u64) {
        self.expires_at = now_ms() + ttl_ms;
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
