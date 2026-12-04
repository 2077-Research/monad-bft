// SPDX-License-Identifier: GPL-3.0-or-later
//! Whole primary proposals and native adjacent-QC proofs for a fixed committee.

pub mod control;
mod custody;
pub mod ledger;
pub mod network;
mod proof;
pub mod store;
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
pub use proof::{Batch, Block, Body, Head, Header, Roster, Seal, Sigs};
pub type Tip = ConsensusTip<SecpSignature, Sigs, EthExecutionProtocol>;
type TC = TimeoutCertificate<SecpSignature, Sigs, EthExecutionProtocol>;

#[derive(RlpDecodable, RlpEncodable)]
#[rlp(trailing)]
pub struct Record {
    pub parent: BlockId,
    pub batch: Option<Batch>,
    pub seal: Option<Seal>,
}

/// Performs the role's application replay. Full nodes supply their native execution client.
#[derive(RlpEncodable, RlpDecodable)]
#[rlp(trailing)]
pub struct RecoveryInput {
    pub body: Body,
    pub previous: Option<monad_eth_types::EthHeader>,
}
pub trait Replay: Send + Sync {
    fn inputs(&self, _parent: Head, _header: &Header) -> Option<Body> {
        None
    }
    fn separate_inputs(&self) -> bool {
        false
    }
    /// Return the opaque application ID for the executed successor. Full nodes also retain its native execution result.
    fn successor(&self, parent: Head, header: &Header, body: &Body) -> Result<Head>;
    fn restore(&self, _head: Head, _result: Option<&monad_eth_types::EthHeader>) -> Result<()> {
        Ok(())
    }
    fn finalized(&self, _head: Head) -> Result<()> {
        Ok(())
    }
    fn result(&self, _head: Head) -> Option<monad_eth_types::EthHeader> {
        None
    }
    fn replay(&self, parent: Head, blocks: &[Block]) -> Result<()>;
}
pub struct ReferenceReplay;
impl Replay for ReferenceReplay {
    fn successor(&self, parent: Head, header: &Header, _body: &Body) -> Result<Head> {
        Ok((
            parent.0.checked_add(1).context("height overflow")?,
            header.get_id(),
        ))
    }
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
    custody: PathBuf,
    journal: Mutex<Option<File>>,
    restored_round: Option<Round>,
    durable: bool,
    cursor: Mutex<Option<custody::Cursor>>,
    replay: Box<dyn Replay>,
    pub control: Option<control::Voter>,
    heads: Mutex<BTreeMap<BlockId, (Head, bool)>>,
    offers: Mutex<BTreeMap<Head, Arc<Batch>>>,
    seals: Mutex<BTreeMap<Head, Seal>>,
    pub repair: Option<store::Repair>,
    pub wan_ledger: Option<ledger::Ledger>,
    missing_wan_parent: std::sync::atomic::AtomicBool,
}
impl Replica {
    pub fn new(primary: Arc<Roster>, dir: PathBuf, replay: Box<dyn Replay>) -> Result<Self> {
        fs::create_dir(&dir)?;
        Self::init(primary, dir, replay, false)
    }
    pub fn reopen(primary: Arc<Roster>, dir: PathBuf, replay: Box<dyn Replay>) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        Self::init(primary, dir, replay, true)
    }
    fn init(primary: Arc<Roster>, dir: PathBuf, replay: Box<dyn Replay>, durable: bool) -> Result<Self> {
        let (journal, restored_round) = custody::open(&dir)?;
        let cursor = custody::Cursor::read(&dir)?;
        let mut heads: BTreeMap<_, _> = [(GENESIS_BLOCK_ID, ((0, GENESIS_BLOCK_ID), false))].into();
        if let Some(anchor) = &cursor {
            let head = (anchor.height, anchor.application);
            replay.restore(head, anchor.result.as_ref())?;
            heads.insert(anchor.wan, (head, anchor.recovery));
        } else if durable {
            replay.restore((0, GENESIS_BLOCK_ID), None)?;
        }
        journal.sync_all()?;
        File::open(&dir)?.sync_all()?;
        File::open(dir.parent().context("journal parent")?)?.sync_all()?;
        Ok(Self {
            primary,
            custody: dir,
            journal: Mutex::new(Some(journal)),
            restored_round,
            durable,
            cursor: Mutex::new(cursor),
            replay,
            control: None,
            heads: Mutex::new(heads),
            offers: Mutex::default(),
            seals: Mutex::default(),
            repair: None,
            wan_ledger: None,
            missing_wan_parent: Default::default(),
        })
    }
    pub fn finalized_cursor(&self) -> Head {
        self.cursor.lock().unwrap().as_ref().map_or((0, GENESIS_BLOCK_ID), |c| (c.position, c.wan))
    }
    pub fn resume_control(&self) -> Result<()> {
        if let (Some(voter), Some(c)) = (&self.control, self.cursor.lock().unwrap().as_ref()) {
            voter.committed(c.position, boundary((c.height, c.application)), c.recovery)?;
        }
        Ok(())
    }
    fn apply_finalized(&self, id: BlockId, position: u64, head: Head, recovery: bool) -> Result<()> {
        let mut cursor = self.cursor.lock().unwrap();
        if let Some(old) = cursor.as_ref() {
            if position < old.position { return Ok(()); }
            if position == old.position {
                ensure!(id == old.wan && head == (old.height, old.application) && recovery == old.recovery,
                    "conflicting finalized checkpoint");
                return Ok(());
            }
        }
        self.replay.finalized(head)?;
        if self.durable {
            let next = custody::Cursor { position, wan: id, height: head.0, application: head.1,
                recovery, result: self.replay.result(head) };
            if cursor.as_ref().is_none_or(|old| (old.height, old.application, old.recovery) != (head.0, head.1, recovery)) {
                next.save(&self.custody)?;
            }
            *cursor = Some(next);
        }
        if let Some(voter) = &self.control {
            voter.committed(position, boundary(head), recovery)?;
        }
        Ok(())
    }
    pub fn offer(&self, parent: Head, batch: Arc<Batch>) {
        self.offers.lock().unwrap().insert(parent, batch);
    }
    /// Independently authenticate the range before offering it or advancing the sender.
    pub fn offer_seal(&self, head: Head, seal: Seal) -> Result<Head> {
        let batch = self.resolve(head, &seal)?;
        self.replay
            .replay(head, &batch.blocks[..batch.count as usize])?;
        let next = (head.0 + seal.count, seal.last);
        self.seals.lock().unwrap().insert(head, seal);
        Ok(next)
    }

    fn resolve(&self, head: Head, seal: &Seal) -> Result<Batch> {
        let repair = self
            .repair
            .as_ref()
            .context("streaming custody is unavailable")?;
        let batch = seal.resolve(head, &self.primary, |id| repair.read(id))?;
        repair.sync()?;
        Ok(batch)
    }

    pub fn needs_wan_history(&self) -> bool {
        self.missing_wan_parent
            .swap(false, std::sync::atomic::Ordering::Relaxed)
    }
    fn load_wan_parent(&self, heads: &mut BTreeMap<BlockId, (Head, bool)>, mut id: BlockId, mut child_height: u64) -> Result<()> {
        if heads.contains_key(&id) { return Ok(()); }
        self.missing_wan_parent.store(true, std::sync::atomic::Ordering::Relaxed);
        let ledger = self.wan_ledger.as_ref().context("missing finalized WAN root")?;
        let (floor, _) = self.finalized_cursor();
        let mut missing = Vec::new();
        while !heads.contains_key(&id) {
            ensure!(child_height > floor, "WAN ancestry conflicts with the finalized root");
            let ancestor = ledger::block(ledger, id)?;
            ensure!(ancestor.get_seq_num().0.checked_add(1) == Some(child_height), "invalid WAN ancestor height");
            child_height = ancestor.get_seq_num().0;
            id = ancestor.get_parent_id();
            missing.push(ancestor);
        }
        let mut state = heads[&id];
        // The coherent native proposal binds each ancestor by hash. This installs
        // provisional state for a protective vote. WAN finality advances separately.
        for block in missing.iter().rev() {
            state = self.retain_block(block, state)?;
            heads.insert(block.get_id(), state);
        }
        Ok(())
    }
    fn retain_block(&self, block: &Block, parent: (Head, bool)) -> Result<(Head, bool)> {
        let state = self.transition(block.header(), block.body(), parent)?;
        let path = self.custody.join(format!("ancestor-{}", hex::encode(block.get_id().0 .0)));
        let mut file = File::create(path)?;
        file.write_all(&alloy_rlp::encode(block))?;
        file.sync_all()?;
        File::open(&self.custody)?.sync_all()?;
        Ok(state)
    }
    fn admit(&self, tip: &Tip, body: &Body, round: Round, tc: Option<&TC>) -> Result<()> {
        let id = tip.block_header.get_id();
        let parent = tip.block_header.get_parent_id();
        // Native safety clears an old high tip after a QC at or beyond its round.
        // Apply the same barrier before the adapter can endorse again on restart.
        ensure!(self.restored_round.is_none_or(|r| tip.block_header.qc.get_round() >= r),
            "waiting for a native QC covering pre-restart endorsements");
        ensure!(
            tip.block_header.block_body_id == body.get_id(),
            "body mismatch"
        );
        let mut heads = self.heads.lock().unwrap();
        if !heads.contains_key(&id) {
            self.load_wan_parent(&mut heads, parent, tip.block_header.seq_num.0)?;
            let state = self.transition(&tip.block_header, body, heads[&parent])?;
            self.record_vote(id, round, tc, Some((tip, body)))?;
            heads.insert(id, state);
            return Ok(());
        }
        self.record_vote(id, round, tc, None)
    }
    fn transition(
        &self,
        header: &Header,
        body: &Body,
        (head, mut recovery): (Head, bool),
    ) -> Result<(Head, bool)> {
        let (normal, effect) =
            control::split(body.checkpoint().context("missing checkpoint record")?)?;
        let record: Record = alloy_rlp::decode_exact(normal)?;
        ensure!(
            record.parent == header.get_parent_id(),
            "wrong WAN predecessor"
        );
        let next = if let Some(e) = effect {
            ensure!(
                e.head == boundary(head) && record.batch.is_none() && record.seal.is_none(),
                "incorrect recovery boundary"
            );
            let v = self.control.as_ref().context("unregistered recovery")?;
            match e.kind {
                control::ENTER => {
                    ensure!(!recovery, "already in recovery");
                    v.committee.verify(&e.head, e.data)?;
                    recovery = true;
                    head
                }
                control::SUCCESSOR => {
                    ensure!(recovery, "invalid recovery application block");
                    if self.replay.separate_inputs() {
                        let inputs: RecoveryInput = alloy_rlp::decode_exact(e.data)?;
                        ensure!(
                            inputs.previous == self.replay.result(head)
                                && inputs.body.checkpoint().is_none()
                                && !inputs.body.execution_body.transactions.is_empty(),
                            "invalid recovery input"
                        );
                        self.replay.successor(head, header, &inputs.body)?
                    } else {
                        ensure!(
                            e.data.is_empty() && !body.execution_body.transactions.is_empty(),
                            "empty recovery proposal"
                        );
                        self.replay.successor(head, header, body)?
                    }
                }
                control::RESULT => {
                    let result: monad_eth_types::EthHeader = alloy_rlp::decode_exact(e.data)?;
                    ensure!(
                        recovery && self.replay.result(head).as_ref() == Some(&result),
                        "execution result mismatch"
                    );
                    head
                }
                _ => unreachable!(),
            }
        } else {
            ensure!(
                record.batch.is_none() || self.repair.is_none(),
                "inline source batch in streaming mode"
            );
            let batch = match record.seal {
                Some(seal) => {
                    ensure!(
                        !recovery && record.batch.is_none(),
                        "invalid compact checkpoint"
                    );
                    Some(self.resolve(head, &seal)?)
                }
                None => record.batch,
            };
            match batch {
                Some(batch) => {
                    ensure!(!recovery, "primary fenced by takeover");
                    let next = batch.verify(head, &self.primary)?;
                    self.replay
                        .replay(head, &batch.blocks[..batch.count as usize])?;
                    next
                }
                None => head,
            }
        };
        Ok((next, recovery))
    }

    /// A voter may learn a finalized block from native synchronization without having voted on it.
    /// Retain the certified package before enabling descendants of that block.
    pub fn learn_finalized(&self, parent: Head, batch: &Batch, wan: &Roster) -> Result<Head> {
        ensure!(
            batch.count == batch.blocks.len() as u64,
            "partial WAN proof"
        );
        let next = batch.verify(parent, wan)?;
        let mut retained = false;
        for block in &batch.blocks {
            let id = block.get_id();
            let mut heads = self.heads.lock().unwrap();
            if !heads.contains_key(&id) {
                let predecessor = *heads
                    .get(&block.get_parent_id())
                    .context("unknown finalized WAN predecessor")?;
                let state = self.transition(block.header(), block.body(), predecessor)?;
                if !retained {
                    let path = self
                        .custody
                        .join(format!("committed-{}", hex::encode(next.1 .0 .0)));
                    let mut file = File::create(path)?;
                    file.write_all(&alloy_rlp::encode(batch))?;
                    file.sync_all()?;
                    File::open(&self.custody)?.sync_all()?;
                    retained = true;
                }
                heads.insert(id, state);
            }
            let (head, recovery) = heads[&id];
            drop(heads);
            if self.durable || self.control.is_some() {
                self.apply_finalized(id, block.get_seq_num().0, head, recovery)?;
            }
        }
        Ok(next)
    }
    fn record_vote(
        &self,
        id: BlockId,
        round: Round,
        tc: Option<&TC>,
        proposal: Option<(&Tip, &Body)>,
    ) -> Result<()> {
        ensure!(self.restored_round.is_none_or(|floor| round > floor), "round already closed before restart");
        let (tip, body) = proposal
            .map(|(t, b)| (alloy_rlp::encode(t).into(), alloy_rlp::encode(b).into()))
            .unwrap_or_default();
        let entry = custody::Entry {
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
    fn permits_transactions(&self, parent: BlockId, body: &Body) -> bool {
        if self.replay.separate_inputs() {
            return false;
        }
        let Some((head, true)) = self.heads.lock().unwrap().get(&parent).copied() else {
            return false;
        };
        let Some(raw) = body.checkpoint() else {
            return false;
        };
        matches!(control::split(raw),Ok((_,Some(e))) if e.kind==control::SUCCESSOR && e.head==boundary(head))
    }
    fn finalized(&self, id: BlockId, position: u64) {
        if self.durable || self.control.is_some() {
            let state = self.heads.lock().unwrap().get(&id).copied();
            if let Some((head, recovery)) = state {
                if let Err(err) = self.apply_finalized(id, position, head, recovery) {
                    tracing::error!("cannot apply finalized WAN block: {err:#}");
                }
            }
        }
    }
    fn propose(&self, header: &Header, body: &Body) -> Bytes {
        let parent = header.get_parent_id();
        let state = self.heads.lock().unwrap().get(&parent).copied();
        if let (Some(v), Some((head, recovery))) = (&self.control, state) {
            let neutral = alloy_rlp::encode(Record {
                parent,
                batch: None,
                seal: None,
            });
            let boundary = boundary(head);
            if recovery {
                if self.replay.separate_inputs() {
                    if let Some(body) = self.replay.inputs(head, header) {
                        let payload = RecoveryInput {
                            body,
                            previous: self.replay.result(head),
                        };
                        return control::wrap(
                            &neutral,
                            control::SUCCESSOR,
                            &boundary,
                            &alloy_rlp::encode(payload),
                        )
                        .into();
                    }
                } else if !body.execution_body.transactions.is_empty() {
                    return control::wrap(&neutral, control::SUCCESSOR, &boundary, &[]).into();
                }
                if let Some(result) = self.replay.result(head) {
                    return control::wrap(
                        &neutral,
                        control::RESULT,
                        &boundary,
                        &alloy_rlp::encode(result),
                    )
                    .into();
                }
                return neutral.into();
            }
            if let Some(cert) = v.certificate(&boundary) {
                return control::wrap(&neutral, control::ENTER, &boundary, &cert).into();
            }
        }
        let batch = state.and_then(|(h, _)| self.offers.lock().unwrap().get(&h).cloned());
        alloy_rlp::encode(Record {
            parent,
            batch: batch.as_deref().cloned(),
            seal: state.and_then(|(head, _)| self.seals.lock().unwrap().get(&head).cloned()),
        })
        .into()
    }
    fn has_predecessor(&self, id: BlockId) -> bool {
        self.heads.lock().unwrap().contains_key(&id)
    }
    fn retain_predecessor(&self, block: &Block) -> bool {
        let learn = || -> Result<()> {
            let mut heads = self.heads.lock().unwrap();
            if heads.contains_key(&block.get_id()) { return Ok(()); }
            let parent = block.get_parent_id();
            self.load_wan_parent(&mut heads, parent, block.get_seq_num().0)?;
            let state = self.retain_block(block, heads[&parent])?;
            heads.insert(block.get_id(), state);
            Ok(())
        };
        if let Err(e) = learn() {
            tracing::debug!("cannot retain WAN predecessor: {e:#}");
            return false;
        }
        true
    }
    fn protect(&self, tip: &Tip, body: &Body, round: Round, tc: Option<&TC>) -> bool {
        let decision = self.admit(tip, body, round, tc);
        if tracing::enabled!(target: "collision_stream", tracing::Level::DEBUG) {
            let seal = body
                .checkpoint()
                .and_then(|raw| control::split(raw).ok())
                .and_then(|(normal, _)| alloy_rlp::decode_exact::<Record>(normal).ok())
                .and_then(|r| r.seal);
            if let Some(seal) = seal {
                tracing::debug!(target: "collision_stream", event="protect", round=round.0, id=%tip.block_header.get_id().0,
                    last=%seal.last.0, count=seal.count, accepted=decision.is_ok(), reason=?decision.as_ref().err());
            }
        }
        match decision {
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

pub fn boundary(head: Head) -> [u8; 40] {
    control::boundary(head.0, &head.1 .0 .0)
}

/// Private native execution-ledger header. The WAN QC stays intact. The final field
/// identifies the application parent to the EVM when the two block histories diverge.
pub fn recovery_header(parent: Head, wan: &Header, app: Option<&Body>) -> Result<(Head, Vec<u8>)> {
    use alloy_rlp::Encodable;
    use monad_crypto::hasher::{Hasher, HasherType};
    let number = parent.0.checked_add(1).context("height overflow")?;
    let mut h = wan.clone();
    h.seq_num = monad_types::SeqNum(number);
    h.execution_inputs.number = number;
    h.delayed_execution_results.clear();
    if let Some(body) = app {
        h.block_body_id = body.get_id();
        h.execution_inputs.transactions_root =
            *alloy_consensus::proofs::calculate_transaction_root(&body.execution_body.transactions);
    }
    let raw = alloy_rlp::encode(h);
    let mut fields = raw.as_slice();
    let list = alloy_rlp::Header::decode(&mut fields)?;
    ensure!(list.list && fields.len() == list.payload_length);
    let mut out = Vec::new();
    alloy_rlp::Header {
        list: true,
        payload_length: fields.len() + parent.1.length(),
    }
    .encode(&mut out);
    out.extend_from_slice(fields);
    parent.1.encode(&mut out);
    let mut hash = HasherType::new();
    hash.update(&out);
    Ok(((number, BlockId(hash.hash())), out))
}
