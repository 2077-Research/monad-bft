// SPDX-License-Identifier: GPL-3.0-or-later
//! Secondary RaptorCast from the primary proposers to a fixed group of checkpoint voters.
use std::{
    collections::{BTreeMap, HashMap},
    fs, io,
    net::{SocketAddr, UdpSocket},
    path::Path,
    sync::{mpsc, Arc},
    thread,
};

use bytes::Bytes;
use monad_crypto::certificate_signature::{
    CertificateKeyPair, CertificateSignaturePubKey, CertificateSignatureRecoverable, PubKey,
};
use monad_types::{Epoch, NodeId, Round, RoundSpan};
use monad_validator::{
    proposer_schedule::ElectedProposerSchedule, simple_round_robin::SimpleRoundRobin,
};

use crate::{
    auth::AuthRecvMsg,
    packet::MessageBuilder,
    udp::UdpState,
    util::{
        BuildTarget, FullNodeGroupMap, Redundancy, SecondaryBroadcastGroup, SecondaryGroup,
        SecondaryGroupAssignment,
    },
};

type Peers<P> = HashMap<NodeId<P>, SocketAddr>;

fn peers<P: PubKey>(file: &Path) -> io::Result<Peers<P>> {
    let mut peers = HashMap::new();
    for line in fs::read_to_string(file)?.lines() {
        let (key, addr) = line
            .split_once(' ')
            .ok_or_else(|| io::Error::other("expected key and address"))?;
        let bytes = hex::decode(key.trim_start_matches("0x")).map_err(io::Error::other)?;
        let id = P::from_bytes(&bytes).map_err(|e| io::Error::other(e.to_string()))?;
        let addr = addr.parse().map_err(io::Error::other)?;
        if peers.values().any(|a| *a == addr) || peers.insert(NodeId::new(id), addr).is_some() {
            return Err(io::Error::other("duplicate stream peer"));
        }
    }
    if peers.is_empty() {
        return Err(io::Error::other("empty stream group"));
    }
    Ok(peers)
}

pub(crate) type Publisher = mpsc::SyncSender<(Epoch, Round, Bytes)>;

pub(crate) fn publisher<ST: CertificateSignatureRecoverable>(
    key: Arc<ST::KeyPairType>,
    segment_size: u16,
    redundancy: Redundancy,
) -> io::Result<Option<Publisher>> {
    let Some(path) = std::env::var_os("MONAD_STREAM_PUBLISH") else {
        return Ok(None);
    };
    let wan = peers::<CertificateSignaturePubKey<ST>>(Path::new(&path))?;
    let group = SecondaryGroup::new(wan.keys().copied().collect()).unwrap();
    let publisher = NodeId::new(key.pubkey());
    let socket = UdpSocket::bind(std::env::var("MONAD_STREAM_BIND").map_err(io::Error::other)?)?;
    let (send, recv) = mpsc::sync_channel::<(Epoch, Round, Bytes)>(16);
    thread::Builder::new()
        .name("block-publisher".into())
        .spawn(move || {
            let builder = MessageBuilder::<ST>::new(key)
                .segment_size(segment_size)
                .redundancy(redundancy);
            for (epoch, round, message) in recv {
                let target = BuildTarget::fullnode_raptorcast(
                    SecondaryBroadcastGroup::as_publisher(&publisher, round, &group),
                    epoch,
                );
                match builder.build_vec(&message, &target) {
                    Ok(packets) => {
                        for packet in packets {
                            if let Some(addr) = packet.recipient.lookup(&wan) {
                                for segment in packet.payload.chunks(packet.stride) {
                                    if let Err(error) = socket.send_to(segment, addr) {
                                        tracing::warn!(%error, ?round, "block stream send");
                                    }
                                }
                            }
                        }
                    }
                    Err(error) => tracing::warn!(?error, ?round, "block stream encoding"),
                }
            }
        })?;
    Ok(Some(send))
}

/// Reconstruct signed secondary messages using the validator's packet verifier and decoder.
pub fn receive<ST: CertificateSignatureRecoverable>(
    bind: SocketAddr,
    primary: &Path,
    wan: &Path,
    max_age_ms: u64,
    signature_rate: u32,
    mut deliver: impl FnMut(NodeId<CertificateSignaturePubKey<ST>>, Bytes) + Send + 'static,
) -> io::Result<()> {
    let primary = peers::<CertificateSignaturePubKey<ST>>(primary)?;
    let wan = peers::<CertificateSignaturePubKey<ST>>(wan)?;
    let self_id = *wan
        .iter()
        .find(|(_, addr)| **addr == bind)
        .ok_or_else(|| io::Error::other("stream bind missing from WAN group"))?
        .0;
    let group = SecondaryGroup::new(wan.keys().copied().collect()).unwrap();
    let mut groups = FullNodeGroupMap::default();
    for publisher in primary.keys() {
        groups
            .try_insert(SecondaryGroupAssignment::new(
                *publisher,
                RoundSpan::new(Round(0), Round(u64::MAX)).unwrap(),
                group.clone(),
            ))
            .unwrap();
    }
    let mut addresses = HashMap::new();
    for (id, addr) in primary.iter().chain(&wan) {
        if addresses.insert(*addr, *id).is_some()
            || (primary.contains_key(id) && wan.contains_key(id))
        {
            return Err(io::Error::other(
                "overlapping primary and WAN stream rosters",
            ));
        }
    }
    let socket = UdpSocket::bind(bind)?;
    thread::Builder::new()
        .name("block-receiver".into())
        .spawn(move || {
            let mut state = UdpState::<ST>::new(self_id, max_age_ms, signature_rate);
            let schedule = ElectedProposerSchedule::new(SimpleRoundRobin::default());
            let validators = BTreeMap::new();
            let mut buf = [0; 65535];
            loop {
                let (size, from) = match socket.recv_from(&mut buf) {
                    Ok(pair) => pair,
                    Err(error) => {
                        tracing::error!(%error, "block receiver stopped");
                        return;
                    }
                };
                let Some(sender) = addresses.get(&from) else {
                    continue;
                };
                if size == 0 {
                    continue;
                }
                let msg = AuthRecvMsg {
                    src_addr: from,
                    sender: Some(*sender),
                    stride: size as u16,
                    payload: Bytes::copy_from_slice(&buf[..size]),
                };
                let forward = |to: Vec<_>, bytes: Bytes, stride: u16| {
                    for node in to {
                        if let Some(addr) = wan.get(&node) {
                            for segment in bytes.chunks(usize::from(stride)) {
                                if let Err(error) = socket.send_to(segment, addr) {
                                    tracing::debug!(%error, "block stream relay");
                                }
                            }
                        }
                    }
                };
                for (author, bytes) in
                    state.handle_message(&validators, &groups, &schedule, forward, msg)
                {
                    if primary.contains_key(&author) {
                        deliver(author, bytes);
                    }
                }
            }
        })?;
    Ok(())
}
