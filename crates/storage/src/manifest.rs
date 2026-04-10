use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::path::Path;

pub const NUM_LEVELS: usize = 7;

const LEVEL_MAX_BYTES: [u64; NUM_LEVELS] = [
    10 * 1024 * 1024,            // L0 – 10 MB  (flush target; count-based trigger)
    100 * 1024 * 1024,           // L1 – 100 MB
    1024 * 1024 * 1024,          // L2 – 1 GB
    10 * 1024 * 1024 * 1024,     // L3
    100 * 1024 * 1024 * 1024,    // L4
    1000 * 1024 * 1024 * 1024,   // L5
    10_000 * 1024 * 1024 * 1024, // L6
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileMetaData {
    pub id: u64,
    pub level: u32,
    pub size_bytes: u64,
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Manifest {
    pub files: Vec<FileMetaData>,
    pub next_id: u64,
    pub sequence: u64,
}

impl Manifest {
    pub fn load(dir: &Path) -> Result<Self> {
        let path = dir.join("MANIFEST");
        if !path.exists() {
            return Ok(Self::default());
        }
        let bytes = std::fs::read(&path)?;
        Ok(bincode::deserialize(&bytes)?)
    }

    pub fn save(&self, dir: &Path) -> Result<()> {
        let bytes = bincode::serialize(self)?;
        let tmp = dir.join("MANIFEST.tmp");
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, dir.join("MANIFEST"))?;
        Ok(())
    }

    pub fn next_file_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    pub fn add_file(&mut self, meta: FileMetaData) {
        self.files.push(meta);
    }

    pub fn remove_file(&mut self, id: u64) {
        self.files.retain(|f| f.id != id);
    }

    pub fn files_at_level(&self, level: u32) -> Vec<&FileMetaData> {
        self.files.iter().filter(|f| f.level == level).collect()
    }

    pub fn level_size_bytes(&self, level: u32) -> u64 {
        self.files_at_level(level)
            .iter()
            .map(|f| f.size_bytes)
            .sum()
    }

    pub fn needs_compaction(&self, level: u32) -> bool {
        let idx = level as usize;
        if idx >= NUM_LEVELS {
            return false;
        }
        if level == 0 {
            return self.files_at_level(0).len() >= 4;
        }
        self.level_size_bytes(level) > LEVEL_MAX_BYTES[idx]
    }
}
