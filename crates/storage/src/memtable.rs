use crate::codec::Record;
use std::collections::BTreeMap;

pub struct MemTable {
    data: BTreeMap<Vec<u8>, Record>,
    size_bytes: usize,
}

impl MemTable {
    pub fn new() -> Self {
        Self {
            data: BTreeMap::new(),
            size_bytes: 0,
        }
    }

    pub fn insert(&mut self, rec: Record) {
        let overhead = rec.key.len() + rec.value.as_ref().map(|v| v.len()).unwrap_or(0) + 32;
        if let Some(old) = self.data.get(&rec.key) {
            if old.seq >= rec.seq {
                return;
            }
            let old_size = old.key.len() + old.value.as_ref().map(|v| v.len()).unwrap_or(0) + 32;
            self.size_bytes = self.size_bytes.saturating_sub(old_size);
        }
        self.size_bytes += overhead;
        self.data.insert(rec.key.clone(), rec);
    }

    pub fn get(&self, key: &[u8]) -> Option<&Record> {
        self.data.get(key)
    }

    pub fn scan(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = &Record> {
        self.data
            .range(start.to_vec()..end.to_vec())
            .map(|(_, v)| v)
    }

    pub fn size_bytes(&self) -> usize {
        self.size_bytes
    }

    /// Drain all records for flushing to an SSTable.
    pub fn drain(self) -> Vec<Record> {
        self.data.into_values().collect()
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}
