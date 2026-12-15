//! Verify native adjacent-QC proofs using either a local ledger or a remote validator.
use std::{
    collections::VecDeque,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use monad_block_persist::BlockPersist;
use monad_checkpoint::ledger::{committed, Ledger};
use monad_checkpoint::{
    recovery_header, Batch, Block, Record, ReferenceReplay, Replay, Roster, Sigs,
};
use monad_consensus_types::validator_data::ValidatorsConfig;
use monad_types::GENESIS_BLOCK_ID;

fn roster(file: &Path) -> Result<Roster> {
    let v = ValidatorsConfig::<Sigs>::read_from_path(file).map_err(|e| anyhow::anyhow!("{e}"))?;
    let (epoch, data) = v.validators.first_key_value().context("empty roster")?;
    Roster::new(*epoch, data)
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
    if a.first().is_some_and(|v| v == "serve") {
        ensure!(a.len() == 3, "serve ledger listen-address");
        let ledger = Ledger::new(Path::new(&a[1]).canonicalize()?);
        monad_checkpoint::network::serve_proofs(ledger, a[2].parse()?)?;
        loop {
            thread::park();
        }
    }
    if a.first().map(String::as_str) == Some("inspect") {
        ensure!(a.len() == 2, "inspect checkpoint.rlp");
        let bytes = fs::read(&a[1])?;
        let record: Record = alloy_rlp::decode_exact(&bytes)?;
        let bodies = record.batch.map(|b| b.blocks.len()).unwrap_or(0);
        let seal = record.seal.context("expected compact record")?;
        ensure!(bodies == 0, "inline source payload");
        println!("bytes={} bodies={} count={} source_parent={} source_last={} wan_parent={} proof_block={} proof_round={}",
            bytes.len(), bodies, seal.count, seal.parent.0, seal.last.0, record.parent.0, seal.child.get_id().0, seal.child_qc.info.round.0);
        return Ok(());
    }
    let once = a.last().is_some_and(|v| v == "--once");
    if once {
        a.pop();
    }
    observe(
        &a,
        once,
        std::env::var_os("COLLISION_CONTROL")
            .as_deref()
            .map(Path::new),
        io::stdout().lock(),
    )
}

fn observe(a: &[String], once: bool, control: Option<&Path>, output: impl Write) -> Result<()> {
    ensure!(
        a.len() == 6,
        "mode ledger roster primary-roster batch-size offers-dir"
    );
    let mode = &a[0];
    let fault_trace = std::env::var_os("MONAD_CHECKPOINT_FAULT_TRACE").is_some();
    let peers = a[1]
        .strip_prefix("tcp://")
        .map(|list| {
            list.split(',')
                .map(str::parse)
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();
    let mut next_peer = peers.iter().copied().cycle();
    let store = if peers.is_empty() {
        Some(Ledger::new(PathBuf::from(&a[1]).canonicalize()?))
    } else {
        None
    };
    let local = roster(Path::new(&a[2]))?;
    let primary = roster(Path::new(&a[3]))?;
    let k: usize = a[4].parse()?;
    let offers = Path::new(&a[5]);
    ensure!(matches!(mode.as_str(), "native" | "primary" | "hard") && (mode == "native" || k > 0));
    let mut head = (0, GENESIS_BLOCK_ID);
    let mut applied = head;
    let committee = control
        .map(monad_checkpoint::control::Committee::open)
        .transpose()?;
    let mut recovery = false;
    let mut pending = VecDeque::<Block>::new();
    let mut previous = GENESIS_BLOCK_ID;
    let mut out = io::BufWriter::new(output);
    loop {
        let got = if let Some(peer) = next_peer.next() {
            monad_checkpoint::network::fetch_proof(peer, head)
        } else {
            let store = store.as_ref().expect("local ledger");
            store
                .read_proposed_head_bft_header()
                .map_err(anyhow::Error::from)
                .and_then(|tip| {
                    if tip.get_id() == previous {
                        return Ok(None);
                    }
                    let result = committed(store, head, &tip)?;
                    previous = tip.get_id();
                    Ok(result)
                })
        };
        let got = match got {
            Err(e) if !once && e.downcast_ref::<io::Error>().is_some() => {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            other => other?,
        };
        let Some(batch) = got else {
            if once {
                return Ok(());
            }
            thread::sleep(Duration::from_millis(5));
            continue;
        };
        ensure!(
            batch.count == batch.blocks.len() as u64,
            "partial native proof"
        );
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
                        r.batch.is_none()
                            && r.seal.is_none()
                            && e.head == monad_checkpoint::boundary(applied),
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
                            applied = match input {
                                Some(body) => {
                                    recovery_header(applied, outer.header(), Some(body))?.0
                                }
                                None => ReferenceReplay.successor(applied, outer.header(), body)?,
                            };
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
                let source = if let Some(seal) = r.seal {
                    ensure!(!recovery && r.batch.is_none());
                    let peers = std::env::var("MONAD_STREAM_BLOCK_PEER")?
                        .split(',')
                        .map(str::parse)
                        .collect::<Result<Vec<_>, _>>()?;
                    let verified = seal.resolve(applied, &primary, |id| {
                        peers
                            .iter()
                            .find_map(|&peer| monad_checkpoint::network::fetch_block(peer, id).ok())
                            .with_context(|| format!("WAN custody unavailable for {}", id.0))
                    })?;
                    if applied.0 == 0 {
                        if let Some(path) = std::env::var_os("MONAD_STREAM_DUMP") {
                            fs::write(path, normal)?;
                        }
                    }
                    writeln!(
                        out,
                        "COMPACT {} {} {} {} {} {} {}",
                        outer.get_seq_num().0,
                        applied.0 + 1,
                        applied.0 + seal.count,
                        hex::encode(seal.parent.0 .0),
                        hex::encode(seal.last.0 .0),
                        normal.len(),
                        verified.blocks.len()
                    )?;
                    Some(verified)
                } else {
                    r.batch
                };
                if let Some(b) = source {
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
            if mode == "primary" && offers != Path::new("-") {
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

#[cfg(test)]
#[path = "observer/tests.rs"]
mod tests;
