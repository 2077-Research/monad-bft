// SPDX-License-Identifier: GPL-3.0-or-later
//! Identify archived application blocks when restoring a private execution ledger.
use std::{collections::BTreeMap, fs, io::ErrorKind, path::Path};

use alloy_rlp::{Header as RlpHeader, PayloadView};
use anyhow::{ensure, Context, Result};
use monad_checkpoint::{Head, Header};
use monad_crypto::hasher::{Hasher, HasherType};
use monad_types::{BlockId, Hash, GENESIS_BLOCK_ID};

pub(super) fn read(dir: &Path, id: BlockId) -> Result<(Header, BlockId)> {
    let bytes = fs::read(dir.join(hex::encode(id.0 .0)))?;
    let mut hash = HasherType::new();
    hash.update(&bytes);
    ensure!(
        BlockId(hash.hash()) == id,
        "private ledger header hash mismatch"
    );
    if let Ok(header) = alloy_rlp::decode_exact::<Header>(&bytes) {
        let parent = header.get_parent_id();
        return Ok((header, parent));
    }
    // A recovery header appends its application parent to the ordinary Monad fields.
    let mut raw = bytes.as_slice();
    let PayloadView::List(mut fields) = RlpHeader::decode_raw(&mut raw)? else {
        anyhow::bail!("invalid private recovery header");
    };
    ensure!(raw.is_empty(), "trailing private header data");
    let parent = alloy_rlp::decode_exact(fields.pop().context("missing application parent")?)?;
    let mut header = Vec::new();
    RlpHeader {
        list: true,
        payload_length: fields.iter().map(|field| field.len()).sum(),
    }
    .encode(&mut header);
    for field in fields {
        header.extend_from_slice(field);
    }
    Ok((alloy_rlp::decode_exact(header)?, parent))
}

pub(super) fn finalized(dir: &Path, anchor: Head) -> Result<BTreeMap<u64, BlockId>> {
    let path = match fs::read_link(dir.join("finalized_head")) {
        Ok(path) => path,
        Err(err) if err.kind() == ErrorKind::NotFound && anchor == (0, GENESIS_BLOCK_ID) => {
            return Ok(BTreeMap::new())
        }
        Err(err) => return Err(err.into()),
    };
    let name = path
        .file_name()
        .and_then(|v| v.to_str())
        .context("invalid private finalized pointer")?;
    let mut id = BlockId(Hash(
        hex::decode(name)?
            .try_into()
            .map_err(|_| anyhow::anyhow!("invalid private finalized ID"))?,
    ));
    let mut ids = BTreeMap::new();
    while id != anchor.1 {
        let (h, parent) = read(dir, id)?;
        ensure!(
            h.seq_num.0 > anchor.0
                && ids
                    .first_key_value()
                    .is_none_or(|(height, _)| Some(*height) == h.seq_num.0.checked_add(1)),
            "private ledger does not descend from the custody cursor"
        );
        ids.insert(h.seq_num.0, id);
        id = parent;
    }
    ensure!(
        ids.first_key_value()
            .is_none_or(|(height, _)| Some(*height) == anchor.0.checked_add(1)),
        "private ledger gap"
    );
    Ok(ids)
}
