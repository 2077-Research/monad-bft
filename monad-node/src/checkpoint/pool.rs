// SPDX-License-Identifier: GPL-3.0-or-later
//! Recovery senders share the block gas, byte, and transaction budgets of the native chain.
use std::collections::{BTreeMap, BTreeSet};

use alloy_consensus::{transaction::SignerRecoverable, Transaction, TxEnvelope};
use alloy_rlp::Encodable;
use anyhow::{ensure, Result};
use monad_chain_config::{revision::ChainParams, ChainConfig, MonadChainConfig};
use monad_checkpoint::{Body, Head, Header};
use monad_consensus_types::payload::ConsensusBlockBodyInner;
use monad_eth_block_policy::validation::static_validate_transaction;
use monad_eth_types::{EthAddress, EthBlockBody};

type Key = (EthAddress, u64);

#[derive(Default)]
pub(super) struct Pool {
    by_nonce: BTreeMap<Key, TxEnvelope>,
    bytes: usize,
    // Recheck exclusions against the next application state.
    rejected: Option<(Head, usize, BTreeSet<[u8; 32]>)>,
}

impl Pool {
    pub(super) fn insert(&mut self, sender: EthAddress, tx: TxEnvelope) -> Result<()> {
        let key = (sender, tx.nonce());
        if let Some(previous) = self.by_nonce.get(&key) {
            ensure!(
                previous.tx_hash() == tx.tx_hash(),
                "conflicting recovery sender and nonce"
            );
            return Ok(());
        }
        let (count, bytes) =
            monad_eth_txpool::TrackedTxLimitsConfig::default_transaction_capacity();
        ensure!(
            self.by_nonce.len() < count && self.bytes.saturating_add(tx.length()) as u64 <= bytes,
            "recovery queue full"
        );
        self.bytes += tx.length();
        self.by_nonce.insert(key, tx);
        Ok(())
    }

    pub(super) fn senders(&self) -> Vec<EthAddress> {
        let mut senders = self
            .by_nonce
            .keys()
            .map(|(sender, _)| *sender)
            .collect::<Vec<_>>();
        senders.dedup();
        senders
    }

    pub(super) fn rejected(&mut self, parent: Head, body: &Body) {
        let txs = &body.execution_body.transactions;
        if self
            .rejected
            .as_ref()
            .is_none_or(|(head, _, _)| *head != parent)
        {
            self.rejected = Some((parent, usize::MAX, BTreeSet::new()));
        }
        let (_, limit, excluded) = self.rejected.as_mut().unwrap();
        if txs.len() == 1 {
            if let Ok(signer) = txs[0].recover_signer() {
                if self
                    .by_nonce
                    .get(&(signer.0 .0, txs[0].nonce()))
                    .is_some_and(|tx| tx.tx_hash() == txs[0].tx_hash())
                {
                    excluded.insert(txs[0].tx_hash().0);
                }
            }
        } else {
            *limit = (*limit).min(txs.len() / 2);
        }
    }

    pub(super) fn proposal(
        &self,
        parent: Head,
        header: &Header,
        config: &MonadChainConfig,
        limits: &ChainParams,
        mut nonces: BTreeMap<EthAddress, u64>,
    ) -> Option<Body> {
        let execution = config
            .get_execution_chain_revision(header.execution_inputs.timestamp)
            .execution_chain_params();
        let exclusions = self
            .rejected
            .as_ref()
            .filter(|(head, _, _)| *head == parent);
        let cap = exclusions.map_or(limits.tx_limit, |(_, n, _)| (*n).min(limits.tx_limit));
        let mut gas = 0u64;
        let mut size = 0usize;
        let mut txs = Vec::new();
        for ((sender, nonce), tx) in &self.by_nonce {
            if txs.len() >= cap {
                break;
            }
            let expected = nonces.get_mut(sender)?;
            if *nonce != *expected
                || tx.max_fee_per_gas() < u128::from(header.base_fee)
                || gas.saturating_add(tx.gas_limit()) > header.execution_inputs.gas_limit
                || (size + tx.length()) as u64 > limits.proposal_byte_limit
                || exclusions.is_some_and(|(_, _, excluded)| excluded.contains(&tx.tx_hash().0))
                || static_validate_transaction(tx, config.chain_id(), limits, execution).is_err()
            {
                continue;
            }
            txs.push(tx.clone());
            *expected = expected.saturating_add(1);
            gas += tx.gas_limit();
            size += tx.length();
        }
        if txs.is_empty() {
            return None;
        }
        Some(Body::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.try_into().ok()?,
                ..Default::default()
            },
        }))
    }

    pub(super) fn finalized(&mut self, txs: &[Key]) {
        for key in txs {
            if let Some(tx) = self.by_nonce.remove(key) {
                self.bytes -= tx.length();
            }
        }
    }
}
