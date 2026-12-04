// SPDX-License-Identifier: GPL-3.0-or-later
//! Durable custody of original blocks, addressed by their native header hash.
use crate::Block;
use anyhow::{ensure, Context, Result};
use monad_types::BlockId;
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

#[derive(Clone)]
pub struct Store(PathBuf);

impl Store {
    pub fn open(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        File::open(dir.parent().unwrap_or(dir))?.sync_all()?;
        Ok(Self(dir.into()))
    }

    fn path(&self, id: BlockId) -> PathBuf {
        self.0.join(hex::encode(id.0 .0))
    }

    pub fn read(&self, id: BlockId) -> Result<Block> {
        let block: Block = alloy_rlp::decode_exact(fs::read(self.path(id)).with_context(|| format!("source {}", id.0))?)?;
        ensure!(
            block.get_id() == id && block.body().get_id() == block.get_body_id(),
            "corrupt source block"
        );
        Ok(block)
    }

    pub fn retain(&self, block: &Block) -> Result<()> {
        ensure!(
            block.body().get_id() == block.get_body_id(),
            "source body mismatch"
        );
        let path = self.path(block.get_id());
        // Sync the directory even on duplicate delivery: another writer may be between rename and sync.
        if !path.try_exists()? {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let tmp = self.0.join(format!(
                ".{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
            let result = (|| -> Result<()> {
                f.write_all(&alloy_rlp::encode(block))?;
                f.sync_all()?;
                fs::rename(&tmp, &path)?;
                Ok(())
            })();
            if result.is_err() {
                let _ = fs::remove_file(tmp);
            }
            result?;
        }
        File::open(&self.0)?.sync_all()?;
        Ok(())
    }
}

/// A protection check only reads local custody. Missing data is requested on a
/// separate thread, including when a certificate arrives before its stream.
pub struct Repair {
    pub store: Store,
    requests: std::sync::mpsc::SyncSender<BlockId>,
}
impl Repair {
    pub fn new(store: Store, peers: Vec<std::net::SocketAddr>) -> Result<Self> {
        ensure!(!peers.is_empty(), "empty repair roster");
        let (requests, queue) = std::sync::mpsc::sync_channel(64);
        let sink = store.clone();
        let hold = std::env::var_os("MONAD_TEST_WITHHOLD_SECOND").map(PathBuf::from);
        std::thread::Builder::new()
            .name("block-repair".into())
            .spawn(move || {
                for id in queue {
                    if sink.path(id).exists() {
                        continue;
                    }
                    for &peer in &peers {
                        if let Ok(block) = crate::network::fetch_block(peer, id) {
                            if block.get_seq_num().0 == 2 && hold.as_ref().is_some_and(|p| p.exists()) {
                                break;
                            }
                            match sink.retain(&block) {
                                Ok(()) => {
                                    tracing::debug!(target: "collision_stream", event="repaired", height=block.get_seq_num().0, id=%id.0, %peer);
                                    break;
                                }
                                Err(error) => {
                                    tracing::error!(%error, "cannot store repaired block")
                                }
                            }
                        }
                    }
                }
            })?;
        Ok(Self { store, requests })
    }

    pub fn read(&self, id: BlockId) -> Result<Block> {
        self.store.read(id).inspect_err(|_| {
            let _ = self.requests.try_send(id);
        })
    }

    pub fn sync(&self) -> Result<()> {
        Ok(File::open(&self.store.0)?.sync_all()?)
    }
}
