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

mod history;
mod pool;

use alloy_consensus::{transaction::SignerRecoverable, Transaction};
use anyhow::{ensure, Context, Result};
use monad_block_persist::{BlockPersist, FileBlockPersist};
use monad_chain_config::{revision::ChainRevision, ChainConfig, MonadChainConfig};
use monad_checkpoint::{Batch, Block, Head, Replay, Replica, Roster, Sigs};
use monad_consensus_types::validator_data::ValidatorsConfig;
use monad_eth_types::{EthExecutionProtocol, EthHeader};
use monad_secp::SecpSignature;
use monad_triedb_utils::TriedbReader;
use monad_types::{SeqNum, GENESIS_BLOCK_ID};

type Ledger = FileBlockPersist<SecpSignature, Sigs, EthExecutionProtocol>;

/// Keep tentative source proposals outside the WAN consensus ledger.
pub fn receive_blocks(dir: &Path) -> Result<Option<monad_checkpoint::store::Repair>> {
    let Some(primary) = std::env::var_os("MONAD_STREAM_PRIMARY") else {
        return Ok(None);
    };
    let bind = std::env::var("MONAD_STREAM_BIND")?.parse()?;
    let wan = PathBuf::from(std::env::var_os("MONAD_STREAM_WAN").context("stream WAN roster")?);
    let store = monad_checkpoint::store::Store::open(&dir.join("blocks"))?;
    let sink = store.clone();
    let (stage, blocks) = mpsc::sync_channel::<Block>(32);
    thread::Builder::new().name("stream-custody".into()).spawn(move || {
        for block in blocks {
            match sink.retain(&block) {
                Ok(()) => tracing::debug!(target: "collision_stream", event="streamed", height=block.get_seq_num().0, round=block.get_block_round().0, id=%block.get_id().0),
                Err(error) => tracing::error!(%error, "cannot retain streamed block"),
            }
        }
    })?;
    let withhold = std::env::var_os("MONAD_TEST_WITHHOLD_SECOND").is_some();
    monad_raptorcast::stream::receive::<SecpSignature>(
        bind,
        Path::new(&primary),
        &wan,
        10_000,
        1_000,
        move |author, bytes| {
            use monad_raptorcast::message::InboundRouterMessage;
            use monad_state::MonadMessage;
            type Message = MonadMessage<SecpSignature, Sigs, EthExecutionProtocol>;
            let Ok(InboundRouterMessage::AppMessage(Message::Consensus(proposal))) =
                InboundRouterMessage::<Message, SecpSignature>::try_deserialize(&bytes)
            else {
                return;
            };
            if let Some(block) = proposal.streamed_block(&author.pubkey()) {
                if withhold && block.get_seq_num().0 == 2 {
                    tracing::debug!(target: "collision_stream", event="withheld", height=2, id=%block.get_id().0);
                    return;
                }
                tracing::debug!(target: "collision_stream", event="received", height=block.get_seq_num().0, round=block.get_block_round().0, id=%block.get_id().0);
                if stage.try_send(block).is_err() {
                    tracing::warn!("block custody queue full or stopped");
                }
            }
        },
    )?;
    let source = store.clone();
    monad_checkpoint::network::serve_blocks(bind, move |id| source.read(id))?;
    let peers = std::env::var("MONAD_STREAM_REPAIR")?
        .split(',')
        .map(str::parse)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(monad_checkpoint::store::Repair::new(store, peers)?))
}

struct Execution {
    ledger: Ledger,
    config: MonadChainConfig,
    rejected: PathBuf,
    ids: BTreeMap<u64, monad_types::BlockId>,
    historical: BTreeMap<u64, monad_types::BlockId>,
    verify: mpsc::SyncSender<Query>,
    headers: PathBuf,
    proposed: Option<Head>,
    inputs: PathBuf,
    pending: pool::Pool,
    round: monad_types::Round,
    timestamp: u64,
    attempt: Option<(Head, Head, monad_checkpoint::Body)>,
    included: BTreeMap<Head, (Head, Vec<(monad_eth_types::EthAddress, u64)>)>,
    recovery_enabled: bool,
    finalized: Head,
    results: BTreeMap<Head, EthHeader>,
}
struct NativeReplay(Mutex<Execution>);
impl Replay for NativeReplay {
    fn restore(&self, head: Head, result: Option<&EthHeader>) -> Result<()> {
        let mut e = self.0.lock().unwrap();
        e.historical = history::finalized(&e.headers, head)?;
        if head.0 > 0 {
            let (header, _) = history::read(&e.headers, head.1)?;
            ensure!(
                header.seq_num.0 == head.0,
                "wrong application cursor height"
            );
            e.round = header.block_round;
            e.timestamp = header.execution_inputs.timestamp;
            e.ids.insert(head.0, head.1);
            if let Some(result) = result {
                let (reply, response) = mpsc::sync_channel(1);
                e.verify
                    .send(Query::Header(Verify {
                        tip: SeqNum(head.0),
                        proposal: None,
                        recovery: false,
                        expected: vec![],
                        reply,
                    }))
                    .context("native reader stopped")?;
                // Finalization may not yet have been consumed by the C++ process when it stopped.
                let actual = match response.recv()? {
                    Ok(header) => header,
                    Err(_) => {
                        let (reply, response) = mpsc::sync_channel(1);
                        e.verify
                            .send(Query::Header(Verify {
                                tip: SeqNum(head.0),
                                proposal: Some(head.1),
                                recovery: false,
                                expected: vec![],
                                reply,
                            }))
                            .context("native reader stopped")?;
                        response.recv()??
                    }
                };
                ensure!(
                    &actual == result,
                    "restored EVM result differs from custody"
                );
                e.results.insert(head, actual);
            }
            e.finalized = head;
        }
        Ok(())
    }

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
            } else if let Some(stored) = e.historical.get(&b.get_seq_num().0) {
                ensure!(
                    *stored == b.get_id(),
                    "certified source differs from the installed private ledger"
                );
            } else {
                e.ledger.write_bft_body(b.body())?;
                e.ledger.write_bft_header(b.header())?;
            }
        }
        if new_tip.0 > prior {
            e.round = last.header().block_round;
            e.timestamp = last.header().execution_inputs.timestamp;
            if !e.historical.contains_key(&new_tip.0) {
                e.ledger.update_proposed_head(&last.get_id())?;
                e.proposed = Some((new_tip.0, last.get_id()));
            }
            for b in blocks {
                e.ids.insert(b.get_seq_num().0, b.get_id());
            }
        }
        let expected = blocks
            .iter()
            .flat_map(|b| b.header().delayed_execution_results.iter().cloned())
            .map(|h| (e.ids.get(&h.0.number).copied(), h))
            .collect();
        let (reply, outcome) = mpsc::sync_channel(1);
        e.verify
            .send(Query::Header(Verify {
                tip: new_tip,
                proposal: (new_tip.0 > e.finalized.0 && !e.historical.contains_key(&new_tip.0))
                    .then_some(last.get_id()),
                recovery: false,
                expected,
                reply,
            }))
            .map_err(|_| anyhow::anyhow!("execution verifier stopped"))?;
        outcome.recv().context("missing execution response")??;
        Ok(())
    }
    fn separate_inputs(&self) -> bool {
        true
    }
    fn inputs(
        &self,
        head: Head,
        header: &monad_checkpoint::Header,
    ) -> Option<monad_checkpoint::Body> {
        let mut e = self.0.lock().unwrap();
        if let Some((parent, attempt, body)) = &e.attempt {
            if *parent == head
                && e.rejected
                    .join(attempt.0.to_string())
                    .join(hex::encode(attempt.1 .0 .0))
                    .exists()
            {
                let body = body.clone();
                e.pending.rejected(head, &body);
                e.attempt = None;
            }
        }
        let addresses = e.pending.senders();
        if !addresses.is_empty() {
            let (reply, outcome) = mpsc::sync_channel(1);
            e.verify
                .send(Query::Nonces {
                    head,
                    finalized: head == e.finalized,
                    addresses,
                    reply,
                })
                .ok()?;
            let nonces = outcome.recv().ok()??;
            if head == e.finalized {
                e.pending.discard_spent(&nonces);
            }
            let limits = e
                .config
                .get_chain_revision(header.block_round)
                .chain_params();
            if let Some(body) = e.pending.proposal(head, header, &e.config, limits, nonces) {
                return Some(body);
            }
        }
        let path = e.inputs.join(hex::encode(head.1 .0 .0));
        let bytes = fs::read(path).ok()?;
        alloy_rlp::decode_exact(&bytes).ok()
    }
    fn successor(
        &self,
        parent: Head,
        header: &monad_checkpoint::Header,
        body: &monad_checkpoint::Body,
    ) -> Result<Head> {
        let mut e = self.0.lock().unwrap();
        let (head, raw) = monad_checkpoint::recovery_header(parent, header, Some(body))?;
        if e.results.contains_key(&head) {
            return Ok(head);
        }
        ensure!(
            e.recovery_enabled
                && (e.ids.get(&parent.0) == Some(&parent.1) || e.results.contains_key(&parent)),
            "missing recovered application predecessor"
        );
        monad_eth_block_validator::EthBlockValidator::<SecpSignature, Sigs>::validate_block_body(
            header, body, &e.config,
        )
        .map_err(|err| anyhow::anyhow!("invalid native recovery body: {err:?}"))?;
        let rejected = e
            .rejected
            .join(head.0.to_string())
            .join(hex::encode(head.1 .0 .0));
        if rejected.exists() {
            e.pending.rejected(parent, body);
            anyhow::bail!("native execution rejected recovery block");
        }
        let archived = e.historical.get(&head.0).copied();
        ensure!(
            archived.is_none_or(|id| id == head.1),
            "recovery block conflicts with the installed private ledger"
        );
        if archived.is_none() && e.proposed != Some(head) {
            let path = e.headers.join(hex::encode(head.1 .0 .0));
            let tmp = path.with_extension("writing");
            fs::write(&tmp, &raw)?;
            fs::rename(tmp, path)?;
            e.ledger.write_bft_body(body)?;
            e.ledger.update_proposed_head(&head.1)?;
            e.proposed = Some(head);
            e.attempt = Some((parent, head, body.clone()));
        }
        let (reply, outcome) = mpsc::sync_channel(1);
        e.verify
            .send(Query::Header(Verify {
                tip: SeqNum(head.0),
                proposal: archived.is_none().then_some(head.1),
                recovery: true,
                expected: vec![],
                reply,
            }))
            .map_err(|_| anyhow::anyhow!("execution verifier stopped"))?;
        let result = outcome.recv()??;
        ensure!(
            result.0.number == head.0
                && result.0.ommers_hash.0 == header.execution_inputs.ommers_hash
                && result.0.withdrawals_root.map(|root| root.0)
                    == Some(header.execution_inputs.withdrawals_root)
                && result.0.gas_used <= header.execution_inputs.gas_limit
                && result.0.transactions_root
                    == alloy_consensus::proofs::calculate_transaction_root(
                        &body.execution_body.transactions
                    ),
            "recovery result does not match the proposed transactions"
        );
        let included = body
            .execution_body
            .transactions
            .iter()
            .map(|tx| Ok((tx.recover_signer()?.0 .0, tx.nonce())))
            .collect::<Result<Vec<_>>>()?;
        e.included.insert(head, (parent, included));
        e.round = header.block_round;
        e.timestamp = header.execution_inputs.timestamp;
        e.results.insert(head, result);
        Ok(head)
    }
    fn finalized(&self, head: Head) -> Result<()> {
        let mut e = self.0.lock().unwrap();
        if head.0 > e.finalized.0 {
            ensure!(
                e.ids.get(&head.0) == Some(&head.1) || e.results.contains_key(&head),
                "unknown finalized application"
            );
            if let Some(id) = e.historical.remove(&head.0) {
                ensure!(id == head.1, "conflicting private finality");
                e.historical.retain(|height, _| *height > head.0);
            } else {
                e.ledger.update_finalized_head(&head.1)?;
                fs::File::open(&e.headers)?.sync_all()?;
            }
            let mut cursor = head;
            while let Some((parent, included)) = e.included.remove(&cursor) {
                e.pending.finalized(&included);
                cursor = parent;
            }
            e.included.retain(|h, _| h.0 > head.0);
            e.results.retain(|h, _| h == &head || h.0 > head.0);
            e.finalized = head;
        }
        Ok(())
    }
    fn result(&self, head: Head) -> Option<EthHeader> {
        self.0.lock().unwrap().results.get(&head).cloned()
    }
}

enum Query {
    Header(Verify),
    Nonces {
        head: Head,
        finalized: bool,
        addresses: Vec<monad_eth_types::EthAddress>,
        reply: mpsc::SyncSender<Option<BTreeMap<monad_eth_types::EthAddress, u64>>>,
    },
}
struct Verify {
    tip: SeqNum,
    proposal: Option<monad_types::BlockId>,
    recovery: bool,
    expected: Vec<(Option<monad_types::BlockId>, EthHeader)>,
    reply: mpsc::SyncSender<Result<EthHeader>>,
}

// The native TrieDB library permits exactly one AsyncIO instance on a thread.
// The consensus thread already owns the WAN execution reader.
fn execution_reader(
    path: PathBuf,
    genesis: String,
    rejected: PathBuf,
    wake: Arc<tokio::sync::Notify>,
) -> Result<mpsc::SyncSender<Query>> {
    let (send, requests) = mpsc::sync_channel::<Query>(0);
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
            let read = |tip: SeqNum, proposal: Option<monad_types::BlockId>| match proposal {
                Some(id) => db.get_proposed_eth_header(&id, &tip),
                None => db.get_finalized_eth_header(&tip),
            };
            // The primary replay and the recovery proposal each have a single
            // private-ledger tip. Wake consensus when its outstanding read can finish.
            let mut watches = [None, None];
            loop {
                for (kind, watch) in watches.iter_mut().enumerate() {
                    if let Some((tip, proposal)) = *watch {
                        if read(tip, proposal).is_some()
                            || (kind == 1
                                && proposal.is_some_and(|id| {
                                    rejected
                                        .join(tip.0.to_string())
                                        .join(hex::encode(id.0 .0))
                                        .exists()
                                }))
                        {
                            *watch = None;
                            wake.notify_one();
                        }
                    }
                }
                let request = if watches.iter().any(Option::is_some) {
                    match requests.recv_timeout(Duration::from_millis(2)) {
                        Ok(request) => request,
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                } else {
                    let Ok(request) = requests.recv() else { break };
                    request
                };
                let request = match request {
                    Query::Header(header) => header,
                    Query::Nonces {
                        head,
                        finalized,
                        addresses,
                        reply,
                    } => {
                        use monad_triedb_utils::key::Version;
                        let height = SeqNum(head.0);
                        let version = if finalized && db.get_finalized_eth_header(&height).is_some()
                        {
                            Some(Version::Finalized)
                        } else {
                            db.get_proposed_eth_header(&head.1, &height)
                                .map(|_| Version::Proposal(head.1))
                        };
                        let _ = reply.send(version.map(|v| {
                            addresses
                                .into_iter()
                                .map(|addr| {
                                    (
                                        addr,
                                        db.get_account(&height, v, &addr).unwrap_or_default().nonce,
                                    )
                                })
                                .collect()
                        }));
                        continue;
                    }
                };
                let Verify {
                    tip,
                    proposal,
                    recovery,
                    expected,
                    reply,
                } = request;
                let verify = || -> Result<EthHeader> {
                    let Some(executed) = read(tip, proposal) else {
                        watches[usize::from(recovery)] = Some((tip, proposal));
                        anyhow::bail!("awaiting native execution");
                    };
                    ensure!(executed.0.number == tip.0, "wrong native execution height");
                    for (id, header) in expected {
                        let number = SeqNum(header.0.number);
                        let actual = id
                            .and_then(|id| db.get_proposed_eth_header(&id, &number))
                            .or_else(|| db.get_finalized_eth_header(&number))
                            .context("missing deferred execution result")?;
                        ensure!(
                            actual == header,
                            "certified primary execution result differs from independent replay"
                        );
                    }
                    Ok(executed)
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
pub fn open(
    dir: &Path,
    wan_ledger: &Path,
    wan_validators: &Path,
    chain: MonadChainConfig,
    wake: Arc<tokio::sync::Notify>,
) -> Result<Arc<Replica>> {
    let config = ValidatorsConfig::<Sigs>::read_from_path(dir.join("validators.toml"))
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let (epoch, data) = config
        .validators
        .first_key_value()
        .context("empty roster")?;
    let roster = Arc::new(Roster::new(*epoch, data)?);
    let db = dir.join("test.db");
    let genesis = fs::read_to_string(dir.join("genesis-root"))?;
    let verify = execution_reader(db, genesis, dir.join("ledger/rejected"), wake)?;
    let timeout = std::env::var("COLLISION_STALL_MS")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()?
        .map(Duration::from_millis);
    let replay = Arc::new(NativeReplay(Mutex::new(Execution {
        config: chain,
        rejected: dir.join("ledger/rejected"),
        ledger: Ledger::new(dir.join("ledger").canonicalize()?),
        ids: [(0, GENESIS_BLOCK_ID)].into(),
        historical: BTreeMap::new(),
        inputs: dir.join("recovery-inputs"),
        pending: pool::Pool::default(),
        timestamp: 0,
        round: monad_types::Round(0),
        attempt: None,
        included: BTreeMap::new(),
        proposed: None,
        headers: dir.join("ledger/headers"),
        finalized: (0, GENESIS_BLOCK_ID),
        results: BTreeMap::new(),
        recovery_enabled: timeout.is_some(),
        verify,
    })));
    struct Shared(Arc<NativeReplay>);
    impl Replay for Shared {
        fn restore(&self, head: Head, result: Option<&EthHeader>) -> Result<()> {
            self.0.restore(head, result)
        }
        fn separate_inputs(&self) -> bool {
            true
        }
        fn inputs(
            &self,
            head: Head,
            header: &monad_checkpoint::Header,
        ) -> Option<monad_checkpoint::Body> {
            self.0.inputs(head, header)
        }
        fn successor(
            &self,
            parent: Head,
            header: &monad_checkpoint::Header,
            body: &monad_checkpoint::Body,
        ) -> Result<Head> {
            self.0.successor(parent, header, body)
        }
        fn result(&self, head: Head) -> Option<EthHeader> {
            self.0.result(head)
        }
        fn finalized(&self, head: Head) -> Result<()> {
            self.0.finalized(head)
        }
        fn replay(&self, parent: Head, blocks: &[Block]) -> Result<()> {
            self.0.replay(parent, blocks)
        }
    }
    let mut replica = Replica::reopen(
        roster.clone(),
        dir.join("custody"),
        Box::new(Shared(replay.clone())),
    )?;
    replica.wan_ledger = Some(Ledger::new(wan_ledger.canonicalize()?));
    replica.repair = receive_blocks(dir)?;
    if let Some(timeout) = timeout {
        let index: usize = std::env::var("COLLISION_VOTER")?.parse()?;
        let path = PathBuf::from(std::env::var("COLLISION_CONTROL")?);
        replica.control = Some(monad_checkpoint::control::Voter::open(
            &path, index, timeout,
        )?);
    }
    replica.resume_control()?;
    let replica = Arc::new(replica);
    if let Ok(bind) = std::env::var("COLLISION_RECOVERY_LISTEN") {
        ensure!(
            replica.control.is_some(),
            "network recovery requires a registered WAN voter"
        );
        let target = replica.clone();
        let state = replay.clone();
        let max_size = monad_eth_txpool::max_eip2718_encoded_length(
            monad_chain_config::execution_revision::MonadExecutionRevision::LATEST
                .execution_chain_params(),
        );
        monad_checkpoint::network::recovery_ingress(
            bind.parse()?,
            max_size,
            move |parent, raw| {
                use alloy_eips::eip2718::Decodable2718;
                let applied = target
                    .control
                    .as_ref()
                    .and_then(|v| v.recovered_head())
                    .context("WAN has not taken over")?;
                ensure!(applied[8..] == parent, "wrong recovery predecessor");
                let tx = alloy_consensus::TxEnvelope::decode_2718_exact(raw)?;
                let sender = tx.recover_signer()?.0 .0;
                let mut e = state.0.lock().unwrap();
                let head = e.finalized;
                ensure!(
                    monad_checkpoint::boundary(head) == applied,
                    "recovery state is not installed"
                );
                let limits = chain.get_chain_revision(e.round).chain_params();
                let revision = chain.get_execution_chain_revision(e.timestamp);
                ensure!(
                    raw.len()
                        <= monad_eth_txpool::max_eip2718_encoded_length(
                            revision.execution_chain_params()
                        ),
                    "oversized recovery transaction"
                );
                monad_eth_block_policy::validation::static_validate_transaction(
                    &tx,
                    chain.chain_id(),
                    limits,
                    revision.execution_chain_params(),
                )
                .map_err(|err| anyhow::anyhow!("invalid recovery transaction: {err:?}"))?;
                e.pending.insert(head, sender, tx)?;
                Ok(())
            },
        )?;
    }
    if let Ok(bind) = std::env::var("MONAD_CHECKPOINT_LISTEN") {
        let source = replay.0.lock().unwrap().finalized;
        let target = replica.clone();
        if replica.repair.is_some() {
            monad_checkpoint::network::receive_from(bind.parse()?, source, move |head, seal| {
                target.offer_seal(head, seal)
            })?;
        } else {
            monad_checkpoint::network::receive_from(
                bind.parse()?,
                source,
                move |head, batch: Batch| {
                    let next = batch.verify(head, &roster)?;
                    replay.replay(head, &batch.blocks[..batch.count as usize])?;
                    target.offer(head, Arc::new(batch));
                    Ok(next)
                },
            )?;
        }
        follow_finalized(&replica, wan_ledger, wan_validators)?;
        return Ok(replica);
    }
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

/// Recover a certified predecessor even when this voter missed its protective vote.
pub fn follow_finalized(
    replica: &Arc<Replica>,
    wan_ledger: &Path,
    wan_validators: &Path,
) -> Result<()> {
    let config = ValidatorsConfig::<Sigs>::read_from_path(wan_validators)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let (epoch, data) = config
        .validators
        .first_key_value()
        .context("empty WAN roster")?;
    let wan = Roster::new(*epoch, data)?;
    let ledger = Ledger::new(wan_ledger.canonicalize()?);
    let peers = std::env::var("MONAD_CHECKPOINT_PROOF_PEERS")
        .ok()
        .map(|peers| {
            peers
                .split(',')
                .map(str::parse)
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();
    let mut remote = peers.into_iter().cycle();
    let mut head = replica.finalized_cursor();
    let target = Arc::downgrade(replica);
    thread::Builder::new()
        .name("checkpoint-catchup".into())
        .spawn(move || {
            while let Some(target) = target.upgrade() {
                let mut apply = || -> Result<Option<Head>> {
                    let local = ledger.read_proposed_head_bft_header().ok().and_then(|tip| {
                        monad_checkpoint::ledger::committed(&ledger, head, &tip)
                            .ok()
                            .flatten()
                    });
                    if let Some(batch) = local {
                        return Ok(Some(target.learn_finalized(head, &batch, &wan)?));
                    }
                    if target.needs_wan_history() {
                        if let Some(peer) = remote.next() {
                            if let Ok(Some(batch)) =
                                monad_checkpoint::network::fetch_proof(peer, head)
                            {
                                return Ok(Some(target.learn_finalized(head, &batch, &wan)?));
                            }
                        }
                    }
                    Ok(None)
                };
                match apply() {
                    Ok(Some(next)) => head = next,
                    Ok(None) => (),
                    Err(e) => tracing::debug!("awaiting certified WAN history: {e:#}"),
                }
                thread::sleep(Duration::from_millis(20));
            }
        })?;
    Ok(())
}
