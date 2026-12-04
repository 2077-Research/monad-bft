// SPDX-License-Identifier: GPL-3.0-or-later
//! Whole primary proposals and native adjacent-QC proofs for a fixed committee.

use alloy_rlp::{RlpDecodable, RlpEncodable};
use anyhow::{ensure, Context, Result};
use monad_bls::{BlsKeyPair, BlsSignatureCollection};
use monad_consensus::validation::{certificate_cache::CertificateCache, signing::verify_qc};
use monad_consensus_types::{
    block::{ConsensusBlockHeader, ConsensusFullBlock},
    payload::ConsensusBlockBody,
    quorum_certificate::QuorumCertificate,
    validation::Error,
    validator_data::ValidatorSetData,
};
use monad_eth_types::EthExecutionProtocol;
use monad_secp::{PubKey, SecpSignature};
use monad_types::{BlockId, Epoch, NodeId};
use monad_validator::{
    validator_mapping::ValidatorMapping,
    validator_set::{ValidatorSet, ValidatorSetFactory, ValidatorSetTypeFactory},
};

pub type Sigs = BlsSignatureCollection<PubKey>;
pub type Header = ConsensusBlockHeader<SecpSignature, Sigs, EthExecutionProtocol>;
pub type Body = ConsensusBlockBody<EthExecutionProtocol>;
pub type Block = ConsensusFullBlock<SecpSignature, Sigs, EthExecutionProtocol>;
pub struct Roster {
    epoch: Epoch,
    set: ValidatorSet<PubKey>,
    keys: ValidatorMapping<PubKey, BlsKeyPair>,
    first: NodeId<PubKey>,
}
impl Roster {
    pub fn new(epoch: Epoch, data: &ValidatorSetData<Sigs>) -> Result<Self> {
        Ok(Self {
            epoch,
            set: ValidatorSetFactory::default()
                .create(data.get_stakes())
                .map_err(|e| anyhow::anyhow!("invalid roster: {e:?}"))?,
            keys: ValidatorMapping::new(data.get_cert_pubkeys()),
            first: *data.get_pubkeys().first().context("empty roster")?,
        })
    }
}

#[derive(Debug, Clone, RlpEncodable, RlpDecodable)]
pub struct Batch {
    pub blocks: Vec<Block>,
    /// Number of blocks being checkpointed. Later ancestors may be needed to prove commit.
    pub count: u64,
    pub child: Header,
    pub child_qc: QuorumCertificate<Sigs>,
}
pub type Head = (u64, BlockId);
impl Batch {
    pub fn verify(&self, mut head: Head, roster: &Roster) -> Result<Head> {
        let k = usize::try_from(self.count)?;
        ensure!(
            k > 0 && k <= self.blocks.len(),
            "invalid checkpoint boundary"
        );
        let mut output = head;
        for (i, b) in self.blocks.iter().enumerate() {
            ensure!(
                b.get_parent_id() == head.1
                    && head.0.checked_add(1) == Some(b.get_seq_num().0)
                    && b.header().epoch == roster.epoch
                    && b.get_body_id() == b.body().get_id(),
                "invalid block body or predecessor"
            );
            head = (b.get_seq_num().0, b.get_id());
            if i + 1 == k {
                output = head;
            }
        }
        ensure!(
            self.child.epoch == roster.epoch
                && head.0.checked_add(1) == Some(self.child.seq_num.0)
                && self.child.get_parent_id() == head.1
                && self.child_qc.info.id == self.child.get_id()
                && self.child_qc.info.round >= self.child.block_round
                && self.child.qc.info.round
                    >= self
                        .blocks
                        .last()
                        .expect("nonempty batch")
                        .get_block_round()
                && self.child.qc.info.round.0.checked_add(1) == Some(self.child_qc.info.round.0),
            "unlinked commit evidence"
        );
        verify_commit(&self.child, &self.child_qc, head.1, roster)?;
        Ok(output)
    }
}

/// The child's certified parent binds the entire source ancestry. `last` selects
/// the exact end of this checkpoint if committing it required a later descendant.
#[derive(Debug, Clone, RlpEncodable, RlpDecodable)]
pub struct Seal {
    pub parent: BlockId,
    pub last: BlockId,
    pub count: u64,
    pub child: Header,
    pub child_qc: QuorumCertificate<Sigs>,
}

impl Seal {
    pub fn resolve(
        &self,
        head: Head,
        roster: &Roster,
        mut read: impl FnMut(BlockId) -> Result<Block>,
    ) -> Result<Batch> {
        ensure!(
            self.parent == head.1 && self.count > 0,
            "wrong source predecessor or count"
        );
        let end = head
            .0
            .checked_add(self.count)
            .context("checkpoint height overflow")?;
        ensure!(self.child.seq_num.0 > end, "short checkpoint proof");
        let mut cursor = self.child.get_parent_id();
        verify_commit(&self.child, &self.child_qc, cursor, roster)?;
        let mut height = self.child.seq_num.0 - 1;
        let mut blocks = Vec::new();
        while height > head.0 {
            let block = read(cursor)?;
            ensure!(
                block.get_seq_num().0 == height
                    && block.get_id() == cursor
                    && block.header().epoch == roster.epoch
                    && block.get_body_id() == block.body().get_id(),
                "invalid source block"
            );
            if height + 1 == self.child.seq_num.0 {
                ensure!(
                    block.get_block_round() <= self.child.qc.info.round,
                    "invalid certified round"
                );
            }
            if height == end {
                ensure!(cursor == self.last, "wrong checkpoint range end");
            }
            cursor = block.get_parent_id();
            blocks.push(block);
            height -= 1;
        }
        ensure!(cursor == head.1, "wrong source ancestry");
        blocks.reverse();
        Ok(Batch {
            blocks,
            count: self.count,
            child: self.child.clone(),
            child_qc: self.child_qc.clone(),
        })
    }
}

fn verify_commit(
    child: &Header,
    child_qc: &QuorumCertificate<Sigs>,
    tip: BlockId,
    roster: &Roster,
) -> Result<()> {
    ensure!(
        child.epoch == roster.epoch
            && child_qc.info.id == child.get_id()
            && child_qc.info.round >= child.block_round
            && child.qc.info.round.0.checked_add(1) == Some(child_qc.info.round.0),
        "invalid certification"
    );
    let mut cache = CertificateCache::<SecpSignature, Sigs, EthExecutionProtocol>::default();
    for qc in [&child.qc, child_qc] {
        verify_qc(
            &mut cache,
            &|epoch, _| {
                if epoch == roster.epoch {
                    Ok((&roster.set, &roster.keys, roster.first))
                } else {
                    Err(Error::InvalidEpoch)
                }
            },
            qc,
        )
        .map_err(|e| anyhow::anyhow!("QC verification: {e:?}"))?;
    }
    ensure!(
        child_qc.get_committable_id(child) == Some(tip),
        "tip is not committed"
    );
    Ok(())
}
