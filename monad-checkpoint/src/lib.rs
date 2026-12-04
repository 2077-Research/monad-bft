// SPDX-License-Identifier: GPL-3.0-or-later
//! Whole primary proposals and native adjacent-QC proofs for a fixed committee.

mod proof;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use alloy_rlp::{RlpDecodable, RlpEncodable};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use monad_consensus_types::{
    block_validator::CheckpointPolicy, timeout::TimeoutCertificate, tip::ConsensusTip,
};
use monad_eth_types::EthExecutionProtocol;
use monad_secp::SecpSignature;
use monad_types::{BlockId, Round, GENESIS_BLOCK_ID};
pub use proof::{Batch, Block, Body, Head, Header, Roster, Sigs};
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
    journal: Mutex<Option<File>>,
    replay: Box<dyn Replay>,
    heads: Mutex<BTreeMap<BlockId, Head>>,
    offers: Mutex<BTreeMap<Head, Arc<Batch>>>,
}
impl Replica {
    pub fn new(primary: Arc<Roster>, dir: PathBuf, replay: Box<dyn Replay>) -> Result<Self> {
        fs::create_dir(&dir)?;
        let journal = File::create_new(dir.join("votes.rlp"))?;
        journal.sync_all()?;
        File::open(&dir)?.sync_all()?;
        File::open(dir.parent().context("journal parent")?)?.sync_all()?;
        Ok(Self {
            primary,
            journal: Mutex::new(Some(journal)),
            replay,
            heads: Mutex::new([(GENESIS_BLOCK_ID, (0, GENESIS_BLOCK_ID))].into()),
            offers: Mutex::default(),
        })
    }
    pub fn offer(&self, parent: Head, batch: Arc<Batch>) {
        self.offers.lock().unwrap().insert(parent, batch);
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
            self.record_vote(id, round, tc, Some((tip, body)))?;
            heads.insert(id, next);
            return Ok(());
        }
        self.record_vote(id, round, tc, None)
    }
    fn record_vote(
        &self,
        id: BlockId,
        round: Round,
        tc: Option<&TC>,
        proposal: Option<(&Tip, &Body)>,
    ) -> Result<()> {
        #[derive(RlpEncodable)]
        struct Entry {
            id: BlockId,
            round: Round,
            tip: Bytes,
            body: Bytes,
            timeout: Bytes,
        }
        let (tip, body) = proposal
            .map(|(t, b)| (alloy_rlp::encode(t).into(), alloy_rlp::encode(b).into()))
            .unwrap_or_default();
        let entry = Entry {
            id,
            round,
            tip,
            body,
            timeout: tc.map(|t| alloy_rlp::encode(t).into()).unwrap_or_default(),
        };
        let mut writer = self.journal.lock().unwrap();
        let file = writer.as_mut().context("custody journal failed")?;
        if let Err(e) = file
            .write_all(&alloy_rlp::encode(entry))
            .and_then(|()| file.sync_data())
        {
            // A partial append cannot be followed by another vote.
            *writer = None;
            return Err(e.into());
        }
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
        self.heads.lock().unwrap().contains_key(&id)
            && self.record_vote(id, round, None, None).is_ok()
    }
}
