// SPDX-License-Identifier: GPL-3.0-or-later
//! Per-voter execution of certified primary blocks in a private native C++ block database.

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Mutex},
    thread,
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use monad_block_persist::{BlockPersist, FileBlockPersist};
use monad_checkpoint::{Batch, Block, Head, Replay, Replica, Roster, Sigs};
use monad_consensus_types::validator_data::ValidatorsConfig;
use monad_eth_types::{EthExecutionProtocol, EthHeader};
use monad_secp::SecpSignature;
use monad_triedb_utils::TriedbReader;
use monad_types::{SeqNum, GENESIS_BLOCK_ID};

type Ledger = FileBlockPersist<SecpSignature, Sigs, EthExecutionProtocol>;

struct Execution {
    ledger: Ledger,
    ids: BTreeMap<u64, monad_types::BlockId>,
    verify: mpsc::SyncSender<Verify>,
}
struct NativeReplay(Mutex<Execution>);
impl Replay for NativeReplay {
    fn replay(&self, parent: Head, blocks: &[Block]) -> Result<()> {
        let mut e = self.0.lock().unwrap();
        ensure!(
            e.ids.get(&parent.0) == Some(&parent.1),
            "unregistered execution predecessor"
        );
        let last = blocks.last().context("empty checkpoint")?;
        let new_tip = last.get_seq_num();
        let prior = *e.ids.last_key_value().unwrap().0;
        for b in blocks {
            ensure!(b.body().checkpoint().is_none(), "nested checkpoint");
            if b.get_seq_num().0 <= prior {
                ensure!(
                    e.ids.get(&b.get_seq_num().0) == Some(&b.get_id()),
                    "conflicting committed source block"
                );
            } else {
                e.ledger.write_bft_body(b.body())?;
                e.ledger.write_bft_header(b.header())?;
            }
        }
        if new_tip.0 > prior {
            e.ledger.update_proposed_head(&last.get_id())?;
            e.ledger.update_finalized_head(&last.get_id())?;
            for b in blocks {
                e.ids.insert(b.get_seq_num().0, b.get_id());
            }
        }
        let expected = blocks
            .iter()
            .flat_map(|b| b.header().delayed_execution_results.iter().cloned())
            .collect();
        let (reply, outcome) = mpsc::sync_channel(1);
        e.verify
            .send(Verify {
                tip: new_tip,
                expected,
                reply,
            })
            .map_err(|_| anyhow::anyhow!("execution verifier stopped"))?;
        outcome.recv().context("missing execution response")?
    }
}

struct Verify {
    tip: SeqNum,
    expected: Vec<EthHeader>,
    reply: mpsc::SyncSender<Result<()>>,
}

// The native TrieDB library permits exactly one AsyncIO instance on a thread.
// The consensus thread already owns the WAN execution reader.
fn execution_reader(path: PathBuf, genesis: String) -> Result<mpsc::SyncSender<Verify>> {
    let (send, requests) = mpsc::sync_channel::<Verify>(0);
    let (ready, initialized) = mpsc::sync_channel(1);
    thread::Builder::new()
        .name("primary-execution-reader".into())
        .spawn(move || {
            let open = || -> Result<TriedbReader> {
                let db = TriedbReader::try_new(&path)
                    .context("missing private C++ execution database")?;
                let actual = db
                    .get_finalized_eth_header(&SeqNum(0))
                    .context("missing genesis")?;
                ensure!(
                    actual.0.state_root.to_string() == genesis.trim(),
                    "unregistered EVM genesis"
                );
                Ok(db)
            };
            let db = match open() {
                Ok(db) => db,
                Err(e) => {
                    let _ = ready.send(Err(e));
                    return;
                }
            };
            if ready.send(Ok(())).is_err() {
                return;
            }
            for Verify {
                tip,
                expected,
                reply,
            } in requests
            {
                let verify = || -> Result<()> {
                    let executed = db
                        .get_finalized_eth_header(&tip)
                        .context("awaiting native execution")?;
                    ensure!(executed.0.number == tip.0, "wrong native execution height");
                    for header in expected {
                        let actual = db
                            .get_finalized_eth_header(&SeqNum(header.0.number))
                            .context("missing deferred execution result")?;
                        ensure!(
                            actual == header,
                            "certified primary execution result differs from independent replay"
                        );
                    }
                    Ok(())
                };
                let _ = reply.send(verify());
            }
        })?;
    initialized
        .recv()
        .context("execution reader failed to start")??;
    Ok(send)
}

/// Directory mode is used by the fixed-roster local deployment. The C++ daemon is a
/// separate process that follows this voter's own execution ledger.
pub fn open(dir: &Path) -> Result<Arc<Replica>> {
    let config = ValidatorsConfig::<Sigs>::read_from_path(dir.join("validators.toml"))
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let (epoch, data) = config
        .validators
        .first_key_value()
        .context("empty roster")?;
    let roster = Arc::new(Roster::new(*epoch, data)?);
    let db = dir.join("test.db");
    let genesis = fs::read_to_string(dir.join("genesis-root"))?;
    let verify = execution_reader(db, genesis)?;
    let replay = Arc::new(NativeReplay(Mutex::new(Execution {
        ledger: Ledger::new(dir.join("ledger").canonicalize()?),
        ids: [(0, GENESIS_BLOCK_ID)].into(),
        verify,
    })));
    struct Shared(Arc<NativeReplay>);
    impl Replay for Shared {
        fn replay(&self, parent: Head, blocks: &[Block]) -> Result<()> {
            self.0.replay(parent, blocks)
        }
    }
    let replica = Arc::new(Replica::new(
        roster.clone(),
        dir.join("custody"),
        Box::new(Shared(replay.clone())),
    )?);
    let offers = dir.join("offers");
    let target = Arc::downgrade(&replica);
    thread::Builder::new()
        .name("primary-block-relay".into())
        .spawn(move || {
            let mut head = (0, GENESIS_BLOCK_ID);
            while let Some(target) = target.upgrade() {
                let file = offers.join(hex::encode(head.1 .0 .0));
                if file.exists() {
                    let load = || -> Result<(Head, Arc<Batch>)> {
                        let batch: Batch = alloy_rlp::decode_exact(&fs::read(&file)?)?;
                        let next = batch.verify(head, &roster)?;
                        replay.replay(head, &batch.blocks[..batch.count as usize])?;
                        Ok((next, Arc::new(batch)))
                    };
                    match load() {
                        Ok((next, batch)) => {
                            target.offer(head, batch);
                            head = next;
                            continue;
                        }
                        Err(e) => tracing::debug!("primary batch pending: {e:#}"),
                    }
                }
                drop(target);
                thread::sleep(Duration::from_millis(5));
            }
        })?;
    Ok(replica)
}
