use anyhow::Result;

/// Encode a value to bytes using bincode.
pub fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    bincode::serialize(value).map_err(Into::into)
}

/// Decode bytes to a value using bincode.
pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    bincode::deserialize(bytes).map_err(Into::into)
}

/// A raw key/value record stored on disk.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Record {
    pub key:       Vec<u8>,
    pub value:     Option<Vec<u8>>, // None == tombstone
    pub seq:       u64,
    pub expires_at:Option<u64>,     // Unix millis; None == no TTL
}

impl Record {
    pub fn new(key: Vec<u8>, value: Vec<u8>, seq: u64) -> Self {
        Self { key, value: Some(value), seq, expires_at: None }
    }

    pub fn tombstone(key: Vec<u8>, seq: u64) -> Self {
        Self { key, value: None, seq, expires_at: None }
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_at.map(|e| now_ms >= e).unwrap_or(false)
    }
}
