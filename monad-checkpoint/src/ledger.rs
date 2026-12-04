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
