// SPDX-License-Identifier: GPL-3.0-or-later
//! The protected vote floor and the last application head installed by WAN finality.
use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, ErrorKind, Read, Write},
    path::Path,
};

use alloy_rlp::{RlpDecodable, RlpEncodable};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use monad_eth_types::EthHeader;
use monad_types::{BlockId, Round};

#[derive(RlpEncodable, RlpDecodable)]
pub(super) struct Entry {
    pub id: BlockId,
    pub round: Round,
    pub tip: Bytes,
    pub body: Bytes,
    pub timeout: Bytes,
}

#[derive(Clone, RlpEncodable, RlpDecodable)]
#[rlp(trailing)]
pub(super) struct Cursor {
    pub position: u64,
    pub wan: BlockId,
    pub height: u64,
    pub application: BlockId,
    pub recovery: bool,
    pub result: Option<EthHeader>,
}

impl Cursor {
    pub fn read(dir: &Path) -> Result<Option<Self>> {
        match fs::read(dir.join("finalized.rlp")) {
            Ok(raw) => Ok(Some(alloy_rlp::decode_exact(raw)?)),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err.into()),
        }
    }
    pub fn save(&self, dir: &Path) -> Result<()> {
        let tmp = dir.join("finalized.tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(&alloy_rlp::encode(self))?;
        file.sync_all()?;
        fs::rename(tmp, dir.join("finalized.rlp"))?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }
}

// Older journals have variable-length RLP records and no separate round index.
// Read one record at a time and fail closed on a damaged journal.
pub(super) fn open(dir: &Path) -> Result<(File, Option<Round>)> {
    let file = OpenOptions::new()
        .read(true)
        .append(true)
        .create(true)
        .open(dir.join("votes.rlp"))?;
    file.try_lock()
        .context("another validator owns the custody journal")?;
    let size_on_disk = file.metadata()?.len();
    let mut reader = BufReader::new(&file);
    let mut round = None::<Round>;
    let mut tag = [0; 1];
    while reader.read(&mut tag)? != 0 {
        ensure!(tag[0] >= 0xc0, "invalid vote journal list");
        let mut raw = vec![tag[0]];
        let size = if tag[0] <= 0xf7 {
            usize::from(tag[0] - 0xc0)
        } else {
            let n = usize::from(tag[0] - 0xf7);
            let mut bytes = [0; 8];
            reader.read_exact(&mut bytes[8 - n..])?;
            raw.extend_from_slice(&bytes[8 - n..]);
            usize::try_from(u64::from_be_bytes(bytes))?
        };
        let start = raw.len();
        let end = start.checked_add(size).context("oversized journal entry")?;
        ensure!(end as u64 <= size_on_disk, "truncated vote journal");
        raw.resize(end, 0);
        reader.read_exact(&mut raw[start..])?;
        let entry: Entry = alloy_rlp::decode_exact(raw)?;
        round = Some(round.map_or(entry.round, |previous| previous.max(entry.round)));
    }
    Ok((file, round))
}

#[cfg(test)]
mod tests {
    use super::*;
    use monad_types::GENESIS_BLOCK_ID;

    #[test]
    fn reopen_excludes_previous_rounds_and_rejects_a_torn_journal() {
        let mut dir = std::env::temp_dir();
        dir.push(format!("monad-custody-reopen-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let (mut journal, floor) = open(&dir).unwrap();
        assert_eq!(floor, None);
        assert!(open(&dir).is_err());
        let vote = Entry {
            id: GENESIS_BLOCK_ID,
            round: Round(7),
            tip: Bytes::new(),
            body: Bytes::new(),
            timeout: Bytes::new(),
        };
        journal.write_all(&alloy_rlp::encode(vote)).unwrap();
        drop(journal);
        let (mut journal, floor) = open(&dir).unwrap();
        assert_eq!(floor, Some(Round(7)));
        journal.write_all(&[0xf8]).unwrap();
        drop(journal);
        assert!(open(&dir).is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
