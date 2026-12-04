// SPDX-License-Identifier: GPL-3.0-or-later
//! Reconstruct the newly committed suffix and its native adjacent-QC proof.
use anyhow::{ensure, Result};
use monad_block_persist::{BlockPersist, FileBlockPersist};
use monad_eth_types::EthExecutionProtocol;
use monad_secp::SecpSignature;

use crate::{Batch, Block, Head, Header, Sigs};

pub type Ledger = FileBlockPersist<SecpSignature, Sigs, EthExecutionProtocol>;

pub fn committed(store: &Ledger, head: Head, tip: &Header) -> Result<Option<Batch>> {
    if tip.seq_num.0 <= head.0 + 2 {
        return Ok(None);
    }
    let child = store.read_bft_header(&tip.qc.get_block_id())?;
    ensure!(
        child.get_id() == tip.qc.get_block_id(),
        "broken child commitment"
    );
    let Some(tail) = tip.qc.get_committable_id(&child) else {
        return Ok(None);
    };
    let mut cursor = tail;
    let mut blocks = Vec::new();
    while cursor != head.1 {
        let header = store.read_bft_header(&cursor)?;
        ensure!(
            header.seq_num.0 > head.0 && header.get_id() == cursor,
            "wrong header or ancestry"
        );
        let body = store.read_bft_body(&header.block_body_id)?;
        cursor = header.get_parent_id();
        blocks.push(Block::new(header, body).map_err(|e| anyhow::anyhow!("body ID: {e:?}"))?);
    }
    if blocks.is_empty() {
        return Ok(None);
    }
    blocks.reverse();
    Ok(Some(Batch {
        count: blocks.len() as u64,
        blocks,
        child,
        child_qc: tip.qc.clone(),
    }))
}

/// Read headers only. Choose the earliest native commit proof covering this range.
pub fn seal(store: &Ledger, head: Head, tip: &Header, count: u64) -> Result<Option<crate::Seal>> {
    let end = head
        .0
        .checked_add(count)
        .ok_or_else(|| anyhow::anyhow!("height overflow"))?;
    let mut descendant = tip.clone();
    let mut proof = None;
    while descendant.seq_num.0 > end {
        let child = store.read_bft_header(&descendant.get_parent_id())?;
        ensure!(
            child.get_id() == descendant.get_parent_id()
                && child.seq_num.0.checked_add(1) == Some(descendant.seq_num.0),
            "broken primary header link"
        );
        if child.seq_num.0 > end
            && descendant.qc.get_committable_id(&child) == Some(child.get_parent_id())
        {
            proof = Some((child.clone(), descendant.qc.clone()));
        }
        descendant = child;
    }
    let Some((child, child_qc)) = proof else {
        return Ok(None);
    };
    let last = descendant.get_id();
    while descendant.seq_num.0 > head.0 + 1 {
        let parent = store.read_bft_header(&descendant.get_parent_id())?;
        ensure!(
            parent.get_id() == descendant.get_parent_id()
                && parent.seq_num.0.checked_add(1) == Some(descendant.seq_num.0),
            "wrong source range"
        );
        descendant = parent;
    }
    ensure!(
        descendant.get_parent_id() == head.1,
        "wrong source predecessor"
    );
    Ok(Some(crate::Seal {
        parent: head.1,
        last,
        count,
        child,
        child_qc,
    }))
}

pub fn block(store: &Ledger, id: monad_types::BlockId) -> Result<Block> {
    let header = store.read_bft_header(&id)?;
    ensure!(header.get_id() == id, "wrong repair header");
    let body = store.read_bft_body(&header.block_body_id)?;
    Block::new(header, body).map_err(|e| anyhow::anyhow!("wrong repair body: {e:?}"))
}
