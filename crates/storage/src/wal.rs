use crate::codec::{decode, encode, Record};
use anyhow::{anyhow, Result};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

enum WalCmd {
    Append {
        /// Pre-framed bytes: [u32 len LE][bincode payload][u32 crc32 LE]
        framed: Vec<u8>,
        seq: u64,
        reply: oneshot::Sender<Result<()>>,
    },
    Truncate {
        reply: oneshot::Sender<Result<()>>,
    },
}

pub struct Wal {
    tx: mpsc::UnboundedSender<WalCmd>,
    seq: AtomicU64,
    pub committed_seq: Arc<AtomicU64>,
}

impl Wal {
    pub fn open(dir: &Path) -> Result<(Self, Vec<Record>)> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join("wal.log");

        let records = if path.exists() {
            Self::replay(&path)?
        } else {
            Vec::new()
        };

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| anyhow!("opening WAL at {}: {e}", path.display()))?;

        let max_seq = records.iter().map(|r| r.seq).max().unwrap_or(0);
        let committed = Arc::new(AtomicU64::new(max_seq));
        let (tx, rx) = mpsc::unbounded_channel();

        tokio::spawn(commit_loop(file, path, rx, Arc::clone(&committed)));

        Ok((
            Self {
                tx,
                seq: AtomicU64::new(max_seq),
                committed_seq: committed,
            },
            records,
        ))
    }

    fn replay(path: &Path) -> Result<Vec<Record>> {
        let mut file = File::open(path)?;
        let mut records = Vec::new();
        loop {
            let mut len_buf = [0u8; 4];
            match file.read_exact(&mut len_buf) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }
            let len = u32::from_le_bytes(len_buf) as usize;
            let mut data = vec![0u8; len];
            file.read_exact(&mut data)?;

            let mut crc_buf = [0u8; 4];
            file.read_exact(&mut crc_buf)?;
            let stored = u32::from_le_bytes(crc_buf);
            let computed = crc32::hash(&data);
            if stored != computed {
                tracing::warn!("WAL CRC mismatch – truncating tail");
                break;
            }
            match decode::<Record>(&data) {
                Ok(rec) => records.push(rec),
                Err(e) => {
                    tracing::warn!("WAL decode error: {e}");
                    break;
                }
            }
        }
        Ok(records)
    }

    pub async fn append(&self, rec: &Record) -> Result<()> {
        let data = encode(rec)?;
        let len = data.len() as u32;
        let crc = crc32::hash(&data);
        let mut framed = Vec::with_capacity(8 + data.len());
        framed.extend_from_slice(&len.to_le_bytes());
        framed.extend_from_slice(&data);
        framed.extend_from_slice(&crc.to_le_bytes());

        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WalCmd::Append {
                framed,
                seq: rec.seq,
                reply: reply_tx,
            })
            .map_err(|_| anyhow!("WAL commit loop has exited"))?;

        reply_rx
            .await
            .map_err(|_| anyhow!("WAL reply channel dropped"))?
    }

    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub async fn truncate(&self) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(WalCmd::Truncate { reply: reply_tx })
            .map_err(|_| anyhow!("WAL commit loop has exited"))?;
        reply_rx
            .await
            .map_err(|_| anyhow!("WAL reply channel dropped"))?
    }
}

const MAX_BATCH: usize = 256;

async fn commit_loop(
    file: File,
    path: PathBuf,
    mut rx: mpsc::UnboundedReceiver<WalCmd>,
    committed_seq: Arc<AtomicU64>,
) {
    let mut writer = BufWriter::with_capacity(256 * 1024, file);

    loop {
        // Block until at least one command is ready.
        let first = match rx.recv().await {
            Some(cmd) => cmd,
            None => break, // all Wal handles dropped
        };

        match first {
            // Truncate: serialised behind any prior batch.
            WalCmd::Truncate { reply } => {
                let _ = reply.send(do_truncate(&mut writer, &path));
            }

            // Append: batch with any already-queued appends.
            WalCmd::Append { framed, seq, reply } => {
                let mut frames: Vec<Vec<u8>> = vec![framed];
                let mut seqs: Vec<u64> = vec![seq];
                let mut replies: Vec<oneshot::Sender<Result<()>>> = vec![reply];
                let mut deferred_trunc: Option<oneshot::Sender<Result<()>>> = None;

                while frames.len() < MAX_BATCH {
                    match rx.try_recv() {
                        Ok(WalCmd::Append { framed, seq, reply }) => {
                            frames.push(framed);
                            seqs.push(seq);
                            replies.push(reply);
                        }
                        Ok(WalCmd::Truncate { reply }) => {
                            deferred_trunc = Some(reply);
                            break;
                        }
                        Err(_) => break,
                    }
                }

                // Write every frame, one flush, ONE fsync for the whole batch.
                let sync_result = do_write_and_sync(&mut writer, &frames);

                // Advance committed_seq on success.
                if sync_result.is_ok() {
                    if let Some(&max_s) = seqs.iter().max() {
                        committed_seq.fetch_max(max_s, Ordering::Release);
                    }
                }

                // Broadcast the result to every writer in the batch.
                let shared_err = sync_result.err().map(|e| e.to_string());
                for r in replies {
                    let res = match &shared_err {
                        None => Ok(()),
                        Some(msg) => Err(anyhow!("{msg}")),
                    };
                    let _ = r.send(res);
                }

                // Process any deferred truncation.
                if let Some(tr) = deferred_trunc {
                    let _ = tr.send(do_truncate(&mut writer, &path));
                }
            }
        }
    }
}

fn do_write_and_sync(writer: &mut BufWriter<File>, frames: &[Vec<u8>]) -> Result<()> {
    for frame in frames {
        writer.write_all(frame)?;
    }
    writer.flush()?; // BufWriter  → OS page cache
    writer.get_ref().sync_data()?; // OS page cache → durable storage
    Ok(())
}

fn do_truncate(writer: &mut BufWriter<File>, path: &Path) -> Result<()> {
    writer.flush()?;
    let new_file = OpenOptions::new().write(true).truncate(true).open(path)?;

    *writer = BufWriter::with_capacity(256 * 1024, new_file);
    Ok(())
}

mod crc32 {
    pub fn hash(data: &[u8]) -> u32 {
        let mut crc: u32 = 0xFFFF_FFFF;
        for &b in data {
            crc ^= b as u32;
            for _ in 0..8 {
                if crc & 1 != 0 {
                    crc = (crc >> 1) ^ 0xEDB8_8320;
                } else {
                    crc >>= 1;
                }
            }
        }
        !crc
    }
}
