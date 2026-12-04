// SPDX-License-Identifier: GPL-3.0-or-later
//! Durable custody of original blocks, addressed by their native header hash.
use crate::Block;
use anyhow::{ensure, Result};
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
        let block: Block = alloy_rlp::decode_exact(fs::read(self.path(id))?)?;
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
