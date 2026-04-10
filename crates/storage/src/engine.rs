use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::RwLock;
use tracing::info;

use crate::{
    codec::Record,
    compaction::Compactor,
    manifest::{FileMetaData, Manifest},
    memtable::MemTable,
    sstable::SSTable,
    wal::Wal,
};

pub const MEMTABLE_FLUSH_THRESHOLD: usize = 64 * 1024 * 1024; // 64 MB

#[async_trait]
pub trait StorageEngine: Send + Sync + 'static {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    async fn put(&self, key: Vec<u8>, value: Vec<u8>, ttl_ms: Option<u64>) -> Result<u64>;
    async fn delete(&self, key: Vec<u8>) -> Result<u64>;
}

struct Inner {
    mem: MemTable,
    manifest: Arc<tokio::sync::Mutex<Manifest>>,
    sstables: Vec<SSTable>,
    dir: PathBuf,
}

pub struct LsmEngine {
    /// Group-commit WAL shared across all concurrent writers.
    wal: Arc<Wal>,
    inner: RwLock<Inner>,
}

impl LsmEngine {
    pub async fn open(dir: PathBuf) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&dir)?;

        let manifest = Manifest::load(&dir)?;
        let manifest = Arc::new(tokio::sync::Mutex::new(manifest));

        // Wal::open replays the log and spawns the commit loop task.
        let (wal, wal_records) = Wal::open(&dir)?;
        let wal = Arc::new(wal);

        let mut mem = MemTable::new();
        for rec in wal_records {
            mem.insert(rec);
        }

        let sstables = {
            let m = manifest.lock().await;
            let mut v = Vec::new();
            for meta in &m.files {
                let level_dir = dir.join(format!("L{}", meta.level));
                match SSTable::open(&level_dir, meta.id) {
                    Ok(sst) => v.push(sst),
                    Err(e) => tracing::warn!("failed to open SST {}: {e}", meta.id),
                }
            }
            v
        };

        let engine = Arc::new(Self {
            wal,
            inner: RwLock::new(Inner {
                mem,
                manifest: manifest.clone(),
                sstables,
                dir: dir.clone(),
            }),
        });

        let compactor = Compactor::new(dir, manifest);
        tokio::spawn(compactor.run());

        Ok(engine)
    }

    async fn maybe_flush(inner: &mut Inner, wal: &Arc<Wal>) -> Result<()> {
        if inner.mem.size_bytes() < MEMTABLE_FLUSH_THRESHOLD {
            return Ok(());
        }

        info!("flushing memtable ({} bytes)", inner.mem.size_bytes());

        // Drain and capture the current memtable; a new empty one takes its place.
        let records = std::mem::replace(&mut inner.mem, MemTable::new()).drain();
        let max_flushed = records.iter().map(|r| r.seq).max().unwrap_or(0);

        let level0_dir = inner.dir.join("L0");
        std::fs::create_dir_all(&level0_dir)?;

        let id = {
            let mut m = inner.manifest.lock().await;
            m.next_file_id()
        };

        let smallest = records.first().map(|r| r.key.clone()).unwrap_or_default();
        let largest = records.last().map(|r| r.key.clone()).unwrap_or_default();
        let sst = SSTable::write(&level0_dir, id, records)?;
        let size = std::fs::metadata(&sst.path)?.len();

        {
            let mut m = inner.manifest.lock().await;
            m.add_file(FileMetaData {
                id,
                level: 0,
                size_bytes: size,
                smallest,
                largest,
            });
            m.save(&inner.dir)?;
        }

        inner.sstables.push(sst);

        let committed = wal.committed_seq.load(Ordering::Acquire);
        if committed <= max_flushed {
            wal.truncate().await?;
        } else {
            tracing::info!(
                "WAL truncation deferred: committed_seq={committed} > max_flushed_seq={max_flushed}; \
                 {} in-flight entries will be covered by the next flush",
                committed - max_flushed
            );
        }

        Ok(())
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
}

#[async_trait]
impl StorageEngine for LsmEngine {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let inner = self.inner.read().await;
        let now_ms = Self::now_ms();

        // Check the hot path: in-memory MemTable.
        if let Some(rec) = inner.mem.get(key) {
            if rec.is_expired(now_ms) {
                return Ok(None);
            }
            return Ok(rec.value.clone());
        }

        // Fall through to SSTables (newest → oldest).
        let mut sorted_ids: Vec<u64> = inner.sstables.iter().map(|s| s.id).collect();
        sorted_ids.sort_unstable_by(|a, b| b.cmp(a));

        for id in sorted_ids {
            if let Some(sst) = inner.sstables.iter().find(|s| s.id == id) {
                if let Some(rec) = sst.get(key)? {
                    if rec.is_expired(now_ms) {
                        return Ok(None);
                    }
                    return Ok(rec.value);
                }
            }
        }
        Ok(None)
    }

    async fn put(&self, key: Vec<u8>, value: Vec<u8>, ttl_ms: Option<u64>) -> Result<u64> {
        let seq = self.wal.next_seq();
        let now_ms = Self::now_ms();
        let mut rec = Record::new(key, value, seq);
        rec.expires_at = ttl_ms.map(|t| now_ms + t);

        self.wal.append(&rec).await?;

        let mut inner = self.inner.write().await;
        inner.mem.insert(rec);
        Self::maybe_flush(&mut inner, &self.wal).await?;
        Ok(seq)
    }

    async fn delete(&self, key: Vec<u8>) -> Result<u64> {
        let seq = self.wal.next_seq();
        let rec = Record::tombstone(key, seq);

        self.wal.append(&rec).await?;

        let mut inner = self.inner.write().await;
        inner.mem.insert(rec);
        Self::maybe_flush(&mut inner, &self.wal).await?;
        Ok(seq)
    }
}
