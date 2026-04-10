use crate::codec::{decode, encode, Record};
use anyhow::Result;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct IndexEntry {
    key: Vec<u8>,
    offset: u64,
}

pub struct SSTable {
    pub id: u64,
    pub path: PathBuf,
    index: Vec<IndexEntry>,
}

impl SSTable {
    pub fn write(dir: &Path, id: u64, mut records: Vec<Record>) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        records.sort_by(|a, b| a.key.cmp(&b.key).then(b.seq.cmp(&a.seq)));

        let data_path = dir.join(format!("{id:08}.sst"));
        let index_path = dir.join(format!("{id:08}.idx"));

        let mut writer = BufWriter::new(File::create(&data_path)?);
        let mut index = Vec::with_capacity(records.len());
        let mut offset: u64 = 0;

        for rec in &records {
            let data = encode(rec)?;
            let len = data.len() as u32;
            writer.write_all(&len.to_le_bytes())?;
            writer.write_all(&data)?;
            index.push(IndexEntry {
                key: rec.key.clone(),
                offset,
            });
            offset += 4 + data.len() as u64;
        }
        writer.flush()?;

        let idx_bytes = encode(&index)?;
        std::fs::write(&index_path, idx_bytes)?;

        Ok(Self {
            id,
            path: data_path,
            index,
        })
    }

    pub fn open(dir: &Path, id: u64) -> Result<Self> {
        let data_path = dir.join(format!("{id:08}.sst"));
        let index_path = dir.join(format!("{id:08}.idx"));
        let idx_bytes = std::fs::read(&index_path)?;
        let index: Vec<IndexEntry> = decode(&idx_bytes)?;
        Ok(Self {
            id,
            path: data_path,
            index,
        })
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Record>> {
        let pos = self.index.partition_point(|e| e.key.as_slice() < key);
        if pos >= self.index.len() || self.index[pos].key != key {
            return Ok(None);
        }
        let rec = self.read_at(self.index[pos].offset)?;
        Ok(Some(rec))
    }

    pub fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<Record>> {
        let lo = self.index.partition_point(|e| e.key.as_slice() < start);
        let hi = self.index.partition_point(|e| e.key.as_slice() < end);
        let mut out = Vec::new();
        for i in lo..hi {
            out.push(self.read_at(self.index[i].offset)?);
        }
        Ok(out)
    }

    fn read_at(&self, offset: u64) -> Result<Record> {
        use std::io::Seek;
        let mut file = BufReader::new(File::open(&self.path)?);
        file.seek(std::io::SeekFrom::Start(offset))?;
        let mut len_buf = [0u8; 4];
        file.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut data = vec![0u8; len];
        file.read_exact(&mut data)?;
        decode(&data)
    }

    pub fn delete(&self) -> Result<()> {
        let idx = self.path.with_extension("idx");
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(&idx);
        Ok(())
    }

    pub fn level_from_path(path: &Path) -> u32 {
        path.parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .and_then(|s| s.strip_prefix('L'))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0)
    }
}
