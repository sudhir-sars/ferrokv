use anyhow::Result;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};
use tracing::{info, warn};

use crate::{
    codec::Record,
    manifest::{FileMetaData, Manifest, NUM_LEVELS},
    sstable::SSTable,
};

pub struct Compactor {
    dir: PathBuf,
    manifest: Arc<Mutex<Manifest>>,
}

impl Compactor {
    pub fn new(dir: PathBuf, manifest: Arc<Mutex<Manifest>>) -> Self {
        Self { dir, manifest }
    }

    /// Run compaction in the background every 5 seconds.
    pub async fn run(self) {
        let mut ticker = interval(Duration::from_secs(5));
        loop {
            ticker.tick().await;
            if let Err(e) = self.compact_once().await {
                warn!("compaction error: {e}");
            }
        }
    }

    async fn compact_once(&self) -> Result<()> {
        let work = {
            let manifest = self.manifest.lock().await;
            let mut found: Option<(u32, Vec<FileMetaData>)> = None;
            for level in 0u32..NUM_LEVELS as u32 {
                if manifest.needs_compaction(level) {
                    let inputs = manifest
                        .files_at_level(level)
                        .into_iter()
                        .cloned()
                        .collect();
                    found = Some((level, inputs));
                    break;
                }
            }
            found
        }; // manifest lock released here

        if let Some((level, inputs)) = work {
            self.compact_level(level, inputs).await?;
        }
        Ok(())
    }

    async fn compact_level(&self, level: u32, inputs: Vec<FileMetaData>) -> Result<()> {
        if inputs.is_empty() {
            return Ok(());
        }
        info!("compacting {} files at L{level}", inputs.len());

        // Load all records from input SSTables.
        let mut all: Vec<Record> = Vec::new();
        for meta in &inputs {
            let level_dir = self.dir.join(format!("L{level}"));
            let sst = SSTable::open(&level_dir, meta.id)?;
            let recs = sst.scan(&[], &[0xFF; 256])?;
            all.extend(recs);
        }

        // Deduplicate: keep highest seq per key.
        // At the maximum level, drop tombstones so deleted keys are reclaimed.
        all.sort_by(|a, b| a.key.cmp(&b.key).then(b.seq.cmp(&a.seq)));
        let is_max_level = level >= NUM_LEVELS as u32 - 1;
        let mut merged: Vec<Record> = Vec::new();
        let mut last_key: Option<Vec<u8>> = None;
        for rec in all {
            if last_key.as_deref() == Some(&rec.key) {
                continue;
            }
            last_key = Some(rec.key.clone());
            if is_max_level && rec.value.is_none() {
                continue;
            } // drop tombstone
            merged.push(rec);
        }

        let output_level = if level + 1 < NUM_LEVELS as u32 {
            level + 1
        } else {
            level
        };
        let output_dir = self.dir.join(format!("L{output_level}"));
        std::fs::create_dir_all(&output_dir)?;

        let mut manifest = self.manifest.lock().await;
        let new_id = manifest.next_file_id();

        let smallest = merged.first().map(|r| r.key.clone()).unwrap_or_default();
        let largest = merged.last().map(|r| r.key.clone()).unwrap_or_default();
        let sst = SSTable::write(&output_dir, new_id, merged)?;
        let size = std::fs::metadata(&sst.path)?.len();

        manifest.add_file(FileMetaData {
            id: new_id,
            level: output_level,
            size_bytes: size,
            smallest,
            largest,
        });

        for meta in &inputs {
            manifest.remove_file(meta.id);
            let level_dir = self.dir.join(format!("L{level}"));
            if let Ok(old) = SSTable::open(&level_dir, meta.id) {
                let _ = old.delete();
            }
        }

        manifest.save(&self.dir)?;
        info!("compaction done: L{level} -> L{output_level} id={new_id}");
        Ok(())
    }
}
