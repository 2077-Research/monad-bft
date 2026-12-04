// SPDX-License-Identifier: GPL-3.0-or-later
//! Standalone form of the bundled EthSwarm consensus workload using RaptorCast and real monotonic timers.
use super::*;
use alloy_consensus::transaction::SignerRecoverable;
use alloy_eips::eip2718::{Decodable2718, Encodable2718};
use alloy_primitives::B256;
use anyhow::{ensure, Context};
use monad_chain_config::{revision::ChainParams, MockChainConfig};
use monad_consensus_types::block::OptimisticCommit;
use monad_execution_state_read::{AccountState, InMemoryBlockState, InMemoryStateInner};
use monad_executor_glue::{Command, LedgerCommand};
use monad_updaters::{
    config_file::MockConfigFile,
    config_loader::MockConfigLoader,
    statesync::MockStateSyncExecutor,
    txpool::{MockTxPoolExecutor, MockableTxPool},
    val_set::MockValSetUpdaterNop,
};
use monad_validator::simple_round_robin::SimpleRoundRobin;
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

static PARAMS: ChainParams = ChainParams {
    tx_limit: 10_000,
    proposal_gas_limit: 300_000_000,
    proposal_byte_limit: 4_000_000,
    max_reserve_balance: 10_000_000_000_000_000_000,
    vote_pace: Duration::ZERO,
};

pub fn sends() {
    for byte in [15, 19] {
        let tx = monad_eth_testutil::make_legacy_tx(
            B256::repeat_byte(byte),
            monad_tfm::base_fee::MIN_BASE_FEE as u128,
            30_000,
            0,
            10,
        );
        println!("{} {}", tx.tx_hash(), hex::encode(tx.encoded_2718()));
    }
}

pub async fn run(node: NodeState) -> anyhow::Result<()> {
    let listen: SocketAddr = std::env::var("MONADBFT_REFERENCE_LISTEN")?.parse()?;
    let incoming = tokio::net::TcpListener::bind(listen).await?;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = incoming.accept().await else {
                return;
            };
            let tx = tx.clone();
            tokio::spawn(async move {
                let request = async {
                    let mut raw = vec![0; usize::from(stream.read_u16().await?)];
                    stream.read_exact(&mut raw).await?;
                    let envelope = alloy_consensus::TxEnvelope::decode_2718_exact(&raw)?;
                    ensure!(envelope.is_legacy(), "expected bundled legacy input");
                    envelope.recover_signer()?;
                    tx.send(raw).await?;
                    stream.write_u8(1).await?;
                    Ok::<_, anyhow::Error>(())
                };
                let _ = tokio::time::timeout(Duration::from_secs(5), request).await;
            });
        }
    });
    let validators = node
        .validators_config
        .get_locked_validator_sets(&node.forkpoint_config)
        .map_err(|e| anyhow::anyhow!("missing validators at {e:?}"))?;
    let qc = node.forkpoint_config.high_certificate.qc();
    let (_, scores) =
        ema::create::<_, StdClock>(node.node_config.txpool_peer_score.clone(), StdClock);
    let election = SimpleRoundRobin::default();
    let router = build_raptorcast_router::<
        SignatureType,
        SignatureCollectionType,
        MonadMessage<SignatureType, SignatureCollectionType, ExecutionProtocolType>,
        VerifiedMonadMessage<SignatureType, SignatureCollectionType, ExecutionProtocolType>,
        _,
    >(
        node.node_config.clone(),
        node.node_config.peer_discovery,
        node.router_identity,
        node.node_config.bootstrap.clone(),
        &node.node_config.fullnode_dedicated.identities,
        validators.clone(),
        qc.get_epoch(),
        qc.get_round() + Round(1),
        Box::new(ElectedProposerSchedule::new(election.clone())),
        node.persisted_peers_path,
        node.name_record,
        scores,
    );
    let delay = SeqNum(4);
    let accounts = [15, 19]
        .into_iter()
        .map(|b| {
            (
                monad_eth_testutil::secret_to_eth_address(B256::repeat_byte(b)),
                AccountState::max_balance(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let memory = InMemoryStateInner::new(delay, InMemoryBlockState::genesis(accounts));
    let policy = || EthBlockPolicy::new(GENESIS_SEQ_NUM, delay.0);
    let mut ledger = MonadBlockFileLedger::<SignatureType, SignatureCollectionType>::new(
        node.ledger_path.clone(),
    );
    if let Ok(peers) = std::env::var("MONAD_CHECKPOINT_PEERS") {
        let peers = peers
            .split(',')
            .map(str::parse)
            .collect::<Result<Vec<_>, _>>()?;
        monad_checkpoint::network::push(
            &node.ledger_path.canonicalize()?,
            &peers,
            std::env::var("MONAD_CHECKPOINT_BLOCKS")?.parse()?,
        )?;
    }
    let block_validator = if let Some(folder) = std::env::var_os("MONAD_CHECKPOINT_DIR") {
        use monad_checkpoint::{ReferenceReplay, Replica, Roster, Sigs};
        use monad_consensus_types::validator_data::ValidatorsConfig;
        let dir = PathBuf::from(folder);
        let config = ValidatorsConfig::<Sigs>::read_from_path(dir.join("validators.toml"))
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let (epoch, data) = config
            .validators
            .first_key_value()
            .context("empty primary roster")?;
        let roster = Arc::new(Roster::new(*epoch, data)?);
        let mut replica = Replica::new(
            roster.clone(),
            dir.join("custody"),
            Box::new(ReferenceReplay),
        )?;
        replica.repair = crate::checkpoint::receive_blocks(&dir)?;
        if let Ok(stall) = std::env::var("COLLISION_STALL_MS") {
            replica.control = Some(monad_checkpoint::control::Voter::open(
                &PathBuf::from(std::env::var("COLLISION_CONTROL")?),
                std::env::var("COLLISION_VOTER")?.parse()?,
                Duration::from_millis(stall.parse()?),
            )?);
        }
        let replica = Arc::new(replica);
        let target = replica.clone();
        if replica.repair.is_some() {
            monad_checkpoint::network::receive(
                std::env::var("MONAD_CHECKPOINT_LISTEN")?.parse()?,
                move |head, seal| target.offer_seal(head, seal),
            )?;
        } else {
            monad_checkpoint::network::receive(
                std::env::var("MONAD_CHECKPOINT_LISTEN")?.parse()?,
                move |parent, batch: monad_checkpoint::Batch| {
                    let next = batch.verify(parent, &roster)?;
                    target.offer(parent, Arc::new(batch));
                    Ok(next)
                },
            )?;
        }
        crate::checkpoint::follow_finalized(&replica, &node.ledger_path, &node.validators_path)?;
        EthBlockValidator::with_checkpoints(replica)
    } else {
        EthBlockValidator::default()
    };
    let mut executor = ParentExecutor {
        metrics: Default::default(),
        router,
        timer: TokioTimer::default(),
        ledger: monad_eth_ledger::MockEthLedger::new(memory.clone()),
        config_file: MockConfigFile::default(),
        val_set: MockValSetUpdaterNop::new(validators[0].validators.clone(), SeqNum(2000)),
        timestamp: TokioTimestamp::new(Duration::from_millis(5), 100, 10001),
        txpool: MockTxPoolExecutor::new(policy(), memory.clone()).with_chain_params(&PARAMS),
        control_panel: ControlPanelIpcReceiver::new(
            node.control_panel_ipc_path,
            node.reload_handle,
            1000,
        )
        .map_err(|e| anyhow::anyhow!("{e:?}"))?,
        loopback: LoopbackExecutor::default(),
        state_sync: MockStateSyncExecutor::new(memory.clone()),
        config_loader: MockConfigLoader::default(),
    };
    let (mut state, init) = MonadStateBuilder {
        validator_set_factory: ValidatorSetFactory::default(),
        leader_election: election,
        block_validator,
        block_policy: policy(),
        state_read: memory,
        key: node.secp256k1_identity,
        certkey: node.bls12_381_identity,
        beneficiary: node.node_config.beneficiary.into(),
        forkpoint: node.forkpoint_config.into(),
        locked_epoch_validators: validators,
        block_sync_override_peers: Default::default(),
        maybe_blocksync_rng_seed: None,
        consensus_config: ConsensusConfig {
            execution_delay: delay,
            delta: Duration::from_millis(100),
            statesync_to_live_threshold: SeqNum(100),
            live_to_statesync_threshold: SeqNum(150),
            start_execution_threshold: SeqNum(50),
            chain_config: MockChainConfig::new(&PARAMS),
            timestamp_latency_estimate_ns: 10_000_000,
            _phantom: PhantomData,
        },
        whitelisted_statesync_nodes: Default::default(),
        statesync_expand_to_group: true,
        serve_statesync: true,
        _phantom: PhantomData,
    }
    .build();
    executor.exec(init);
    loop {
        tokio::select! {
            Some(raw)=rx.recv()=>executor.txpool.send_transaction(raw.into()),
            event=executor.next()=>{
                let cmds=state.update(event.context("reference executor closed")?);
                for cmd in &cmds {
                    if let Command::LedgerCommand(LedgerCommand::LedgerCommit(commit))=cmd {
                        let copy=match commit {
                            OptimisticCommit::Proposed{block,is_canonical}=>OptimisticCommit::Proposed{block:block.clone(),is_canonical:*is_canonical},
                            OptimisticCommit::Voted(block)=>OptimisticCommit::Voted(block.clone()),
                            OptimisticCommit::Finalized(block)=>OptimisticCommit::Finalized(block.clone()),
                        };
                        ledger.exec(vec![LedgerCommand::LedgerCommit(copy)]);
                    }
                }
                executor.exec(cmds);
            }
        }
    }
}
