// SPDX-License-Identifier: GPL-3.0-or-later
//! Whole primary proposals and native adjacent-QC proofs for a fixed committee.

mod proof;
use alloy_rlp::{RlpDecodable, RlpEncodable};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use monad_consensus_types::{
    block_validator::CheckpointPolicy, timeout::TimeoutCertificate, tip::ConsensusTip,
};
use monad_eth_types::EthExecutionProtocol;
use monad_secp::SecpSignature;
use monad_types::{BlockId, GENESIS_BLOCK_ID, Round};
pub use proof::{Batch, Block, Body, Head, Header, Roster, Sigs};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
};
pub type Tip = ConsensusTip<SecpSignature, Sigs, EthExecutionProtocol>;
type TC = TimeoutCertificate<SecpSignature, Sigs, EthExecutionProtocol>;

#[derive(RlpDecodable, RlpEncodable)]
#[rlp(trailing)]
pub struct Record {
    pub parent: BlockId,
    pub batch: Option<Batch>,
}

/// Performs the role's application replay. Full nodes supply their native execution client.
pub trait Replay: Send + Sync {
    fn replay(&self, parent: Head, blocks: &[Block]) -> Result<()>;
}
pub struct ReferenceReplay;
impl Replay for ReferenceReplay {
    fn replay(&self, _: Head, blocks: &[Block]) -> Result<()> {
        for b in blocks {
            ensure!(
                b.body().checkpoint().is_none(),
                "nested WAN record inside a primary block"
            );
            for tx in &b.body().execution_body.transactions {
                let _ = tx.tx_hash();
            }
        }
        Ok(())
    }
}

pub struct Replica {
    primary: Arc<Roster>,
    dir: PathBuf,
    replay: Box<dyn Replay>,
    heads: Mutex<BTreeMap<BlockId, Head>>,
    offers: Mutex<BTreeMap<Head, Arc<Batch>>>,
}
impl Replica {
    pub fn new(primary: Arc<Roster>, dir: PathBuf, replay: Box<dyn Replay>) -> Result<Self> {
        fs::create_dir(&dir)?;
        Ok(Self {
            primary,
            dir,
            replay,
            heads: Mutex::new([(GENESIS_BLOCK_ID, (0, GENESIS_BLOCK_ID))].into()),
            offers: Mutex::default(),
        })
    }
    pub fn offer(&self, parent: Head, batch: Arc<Batch>) {
        self.offers.lock().unwrap().insert(parent, batch);
    }
    fn write(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let path = self.dir.join(name);
        let tmp = path.with_extension("partial");
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        fs::rename(tmp, path)?;
        File::open(&self.dir)?.sync_all()
    }
    fn admit(&self, tip: &Tip, body: &Body, round: Round, tc: Option<&TC>) -> Result<()> {
        let id = tip.block_header.get_id();
        let parent = tip.block_header.get_parent_id();
        ensure!(
            tip.block_header.block_body_id == body.get_id(),
            "body mismatch"
        );
        let mut heads = self.heads.lock().unwrap();
        if !heads.contains_key(&id) {
            let head = *heads
                .get(&parent)
                .context("missing verified WAN predecessor")?;
            let record: Record =
                alloy_rlp::decode_exact(body.checkpoint().context("missing checkpoint record")?)?;
            ensure!(record.parent == parent, "wrong WAN predecessor");
            let next = match record.batch {
                Some(batch) => {
                    let next = batch.verify(head, &self.primary)?;
                    self.replay
                        .replay(head, &batch.blocks[..batch.count as usize])?;
                    next
                }
                None => head,
            };
            let key = hex::encode(id.0.0);
            self.write(&format!("{key}.body"), &alloy_rlp::encode(body))?;
            self.write(&format!("{key}.tip"), &alloy_rlp::encode(tip))?;
            heads.insert(id, next);
        }
        self.record_vote(id, round, tc)?;
        Ok(())
    }
    fn record_vote(&self, id: BlockId, round: Round, tc: Option<&TC>) -> Result<()> {
        let key = hex::encode(id.0.0);
        // The native safety state serializes the decision. Preserve its view and justification.
        if let Some(tc) = tc {
            self.write(&format!("{key}-{}.tc", round.0), &alloy_rlp::encode(tc))?;
        }
        self.write(&format!("{key}-{}.vote", round.0), &id.0.0)?;
        Ok(())
    }
}

impl CheckpointPolicy<SecpSignature, Sigs, EthExecutionProtocol> for Replica {
    fn propose(&self, parent: BlockId) -> Bytes {
        let head = self.heads.lock().unwrap().get(&parent).copied();
        let batch = head.and_then(|h| self.offers.lock().unwrap().get(&h).cloned());
        alloy_rlp::encode(Record {
            parent,
            batch: batch.as_deref().cloned(),
        })
        .into()
    }
    fn protect(&self, tip: &Tip, body: &Body, round: Round, tc: Option<&TC>) -> bool {
        match self.admit(tip, body, round, tc) {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!("checkpoint rejected: {e:#}");
                false
            }
        }
    }
    fn retained(&self, tip: &Tip, round: Round) -> bool {
        let id = tip.block_header.get_id();
        self.heads.lock().unwrap().contains_key(&id) && self.record_vote(id, round, None).is_ok()
    }
}
