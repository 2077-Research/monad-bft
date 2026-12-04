//! Submitting-client reader for native adjacent-QC proofs, using the file-ledger transport.
use std::{
    collections::VecDeque,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use monad_block_persist::{BlockPersist, FileBlockPersist};
use monad_checkpoint::{Batch, Block, Head, Header, Record, Roster, Sigs};
use monad_consensus_types::validator_data::ValidatorsConfig;
use monad_eth_types::EthExecutionProtocol;
use monad_secp::SecpSignature;
use monad_types::GENESIS_BLOCK_ID;

type Ledger = FileBlockPersist<SecpSignature, Sigs, EthExecutionProtocol>;
fn roster(file: &Path) -> Result<Roster> {
    let v = ValidatorsConfig::<Sigs>::read_from_path(file).map_err(|e| anyhow::anyhow!("{e}"))?;
    let (epoch, data) = v.validators.first_key_value().context("empty roster")?;
    Roster::new(*epoch, data)
}
fn committed(store: &Ledger, head: Head, tip: &Header) -> Result<Option<Batch>> {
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
fn report(blocks: &[Block], stage: &str, w: &mut impl Write) -> Result<()> {
    for b in blocks {
        writeln!(
            w,
            "BLOCK {stage} {} {} {}",
            b.get_seq_num().0,
            hex::encode(b.get_id().0 .0),
            b.body().execution_body.transactions.len()
        )?;
        for tx in &b.body().execution_body.transactions {
            writeln!(w, "TX {stage} {} {}", b.get_seq_num().0, tx.tx_hash())?;
        }
        for h in &b.header().delayed_execution_results {
            writeln!(
                w,
                "STATE {stage} {} {} {} {} {}",
                b.get_seq_num().0,
                h.0.number,
                h.0.state_root,
                h.0.transactions_root,
                h.0.receipts_root
            )?;
        }
    }
    Ok(())
}
fn main() -> Result<()> {
    let mut a: Vec<_> = std::env::args().skip(1).collect();
    let once = a.last().is_some_and(|v| v == "--once");
    if once {
        a.pop();
    }
    ensure!(
        a.len() == 6,
        "mode ledger roster primary-roster batch-size offers-dir"
    );
    let mode = &a[0];
    let fault_trace = std::env::var_os("MONAD_CHECKPOINT_FAULT_TRACE").is_some();
    let store = Ledger::new(PathBuf::from(&a[1]).canonicalize()?);
    let local = roster(Path::new(&a[2]))?;
    let primary = roster(Path::new(&a[3]))?;
    let k: usize = a[4].parse()?;
    let offers = Path::new(&a[5]);
    ensure!(matches!(mode.as_str(), "native" | "primary" | "hard") && (mode == "native" || k > 0));
    let mut head = (0, GENESIS_BLOCK_ID);
    let mut applied = head;
    let committee = std::env::var_os("COLLISION_CONTROL")
        .map(|p| monad_checkpoint::control::Committee::open(Path::new(&p)))
        .transpose()?;
    let mut recovery = false;
    let mut pending = VecDeque::<Block>::new();
    let mut previous = GENESIS_BLOCK_ID;
    let mut out = io::BufWriter::new(io::stdout().lock());
    loop {
        let tip = match store.read_proposed_head_bft_header() {
            Ok(h) => h,
            Err(e) if once => return Err(e.into()),
            Err(_) => {
                thread::sleep(Duration::from_millis(2));
                continue;
            }
        };
        if tip.get_id() == previous {
            thread::sleep(Duration::from_millis(2));
            continue;
        }
        let got = match committed(&store, head, &tip) {
            Err(e) if !once && e.downcast_ref::<io::Error>().is_some() => {
                thread::sleep(Duration::from_millis(2));
                continue;
            }
            other => other?,
        };
        previous = tip.get_id();
        let Some(batch) = got else {
            if once {
                return Ok(());
            }
            continue;
        };
        head = batch.verify(head, &local)?;
        if mode == "hard" {
            for outer in batch.blocks {
                if fault_trace {
                    writeln!(out, "WAN {}", outer.get_seq_num().0)?;
                    for tx in &outer.body().execution_body.transactions {
                        writeln!(out, "WAN_TX {} {}", outer.get_seq_num().0, tx.tx_hash())?;
                    }
                }
                let raw = outer
                    .body()
                    .checkpoint()
                    .context("missing native checkpoint")?;
                let (normal, effect) = monad_checkpoint::control::split(raw)?;
                let r: Record = alloy_rlp::decode_exact(normal)?;
                if let Some(e) = effect {
                    ensure!(
                        r.batch.is_none() && e.head == monad_checkpoint::boundary(applied),
                        "wrong applied boundary"
                    );
                    match e.kind {
                        monad_checkpoint::control::ENTER => {
                            ensure!(!recovery);
                            committee
                                .as_ref()
                                .context("missing registration")?
                                .verify(&e.head, e.data)?;
                            recovery = true;
                            writeln!(
                                out,
                                "TAKEOVER {} {} {}",
                                outer.get_seq_num().0,
                                applied.0,
                                hex::encode(applied.1 .0 .0)
                            )?;
                        }
                        monad_checkpoint::control::SUCCESSOR => {
                            ensure!(recovery);
                            let nested = if e.data.is_empty() {
                                None
                            } else {
                                Some(alloy_rlp::decode_exact::<monad_checkpoint::RecoveryInput>(
                                    e.data,
                                )?)
                            };
                            if let Some(h) = nested.as_ref().and_then(|x| x.previous.as_ref()) {
                                ensure!(h.0.number == applied.0);
                                writeln!(
                                    out,
                                    "STATE hard {} {} {} {} {}",
                                    outer.get_seq_num().0,
                                    h.0.number,
                                    h.0.state_root,
                                    h.0.transactions_root,
                                    h.0.receipts_root
                                )?;
                            }
                            let input = nested.as_ref().map(|x| &x.body);
                            let body = input.unwrap_or_else(|| outer.body());
                            ensure!(!body.execution_body.transactions.is_empty());
                            applied =
                                monad_checkpoint::recovery_header(applied, outer.header(), input)?
                                    .0;
                            writeln!(
                                out,
                                "BLOCK hard {} {} {}",
                                applied.0,
                                hex::encode(applied.1 .0 .0),
                                body.execution_body.transactions.len()
                            )?;
                            for tx in &body.execution_body.transactions {
                                writeln!(out, "TX hard {} {}", applied.0, tx.tx_hash())?;
                                writeln!(
                                    out,
                                    "SUCCESSOR {} {} {}",
                                    outer.get_seq_num().0,
                                    applied.0,
                                    tx.tx_hash()
                                )?;
                            }
                        }
                        monad_checkpoint::control::RESULT => {
                            ensure!(recovery);
                            let h: monad_eth_types::EthHeader = alloy_rlp::decode_exact(e.data)?;
                            ensure!(h.0.number == applied.0);
                            writeln!(
                                out,
                                "STATE hard {} {} {} {} {}",
                                outer.get_seq_num().0,
                                h.0.number,
                                h.0.state_root,
                                h.0.transactions_root,
                                h.0.receipts_root
                            )?;
                        }
                        _ => unreachable!(),
                    }
                }
                ensure!(r.parent == outer.get_parent_id());
                if let Some(b) = r.batch {
                    ensure!(!recovery);
                    applied = b.verify(applied, &primary)?;
                    report(&b.blocks[..b.count as usize], mode, &mut out)?;
                    writeln!(
                        out,
                        "CHECKPOINT {} {} {}",
                        outer.get_seq_num().0,
                        b.count,
                        raw.len()
                    )?;
                }
            }
        } else {
            report(&batch.blocks, mode, &mut out)?;
            if mode == "primary" {
                pending.extend(batch.blocks);
                while pending.len() >= k {
                    let parent = pending[0].get_parent_id();
                    let bytes = alloy_rlp::encode(Batch {
                        count: k as u64,
                        blocks: pending.iter().cloned().collect(),
                        child: batch.child.clone(),
                        child_qc: batch.child_qc.clone(),
                    });
                    let path = offers.join(hex::encode(parent.0 .0));
                    let tmp = path.with_extension("writing");
                    fs::write(&tmp, bytes)?;
                    fs::rename(tmp, path)?;
                    pending.drain(..k);
                }
            }
        }
        out.flush()?;
        if once {
            return Ok(());
        }
    }
}
