use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::sync::{watch, Mutex};
use tracing::{debug, info};

use crate::lease::Lease;

const MAX_TTL_MS: u64 = 30_000;

struct Entry {
    lease: Lease,
    notify: watch::Sender<()>,
}

struct State {
    entries: HashMap<String, Entry>,
    token_index: HashMap<String, String>,
}

pub struct LockManager {
    state: Mutex<State>,
}

impl LockManager {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                entries: HashMap::new(),
                token_index: HashMap::new(),
            }),
        }
    }

    pub async fn try_acquire(
        &self,
        lock_key: &str,
        owner_id: &str,
        ttl_ms: u64,
    ) -> Result<Option<Lease>> {
        let ttl_ms = ttl_ms.clamp(1, MAX_TTL_MS);
        let mut st = self.state.lock().await;

        if let Some(entry) = st.entries.get(lock_key) {
            if !entry.lease.is_expired() {
                debug!("lock {lock_key} held by {}", entry.lease.owner_id);
                return Ok(None);
            }

            let old_token = entry.lease.token.clone();
            st.token_index.remove(&old_token);
            st.entries.remove(lock_key);
        }

        let lease = Lease::new(owner_id.to_string(), ttl_ms);
        let (tx, _) = watch::channel(());
        st.token_index
            .insert(lease.token.clone(), lock_key.to_string());
        st.entries.insert(
            lock_key.to_string(),
            Entry {
                lease: lease.clone(),
                notify: tx,
            },
        );
        info!(
            "lock acquired: key={lock_key} owner={owner_id} token={}",
            lease.token
        );
        Ok(Some(lease))
    }

    pub async fn acquire(
        &self,
        lock_key: &str,
        owner_id: &str,
        ttl_ms: u64,
        timeout_ms: u64,
    ) -> Result<Option<Lease>> {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);

        loop {
            // 1. Subscribe BEFORE trying, so we don't miss the release signal.
            let mut rx = {
                let st = self.state.lock().await;
                st.entries.get(lock_key).map(|e| e.notify.subscribe())
            };

            // 2. Attempt to take the lock.
            match self.try_acquire(lock_key, owner_id, ttl_ms).await? {
                Some(lease) => return Ok(Some(lease)),
                None => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Ok(None);
                    }
                    // 3. Wait for a release signal or timeout.
                    //    If rx is None the entry disappeared between steps 1
                    //    and 2, meaning a new holder raced us; loop immediately
                    //    so we pick up the new entry's channel next iteration.
                    if let Some(ref mut r) = rx {
                        let _ = tokio::time::timeout(remaining, r.changed()).await;
                    }
                    // else: loop immediately — we'll subscribe to the new entry
                }
            }
        }
    }

    pub async fn release(&self, lock_key: &str, token: &str) -> Result<bool> {
        let mut st = self.state.lock().await;
        match st.entries.get(lock_key) {
            Some(e) if e.lease.token == token => {
                let entry = st.entries.remove(lock_key).unwrap();
                st.token_index.remove(token);
                // Wake every goroutine blocked in `acquire`.
                let _ = entry.notify.send(());
                info!("lock released: key={lock_key}");
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub async fn keep_alive(&self, token: &str, ttl_ms: u64) -> Result<Option<u64>> {
        let mut st = self.state.lock().await;

        let lock_key = match st.token_index.get(token) {
            Some(k) => k.clone(),
            None => return Ok(None),
        };
        let entry = match st.entries.get_mut(&lock_key) {
            Some(e) => e,
            None => return Ok(None),
        };
        if entry.lease.token != token || entry.lease.is_expired() {
            return Ok(None);
        }
        entry.lease.renew(ttl_ms.clamp(1, MAX_TTL_MS));
        Ok(Some(entry.lease.expires_at))
    }
}

impl Default for LockManager {
    fn default() -> Self {
        Self::new()
    }
}
