use super::*;
use alloy_consensus::{SignableTransaction, TxLegacy};
use monad_bls::{BlsKeyPair, BlsSignature};
use monad_checkpoint::{control, Body, Header, RecoveryInput};
use monad_consensus_types::{
    payload::{ConsensusBlockBodyInner, RoundSignature},
    quorum_certificate::QuorumCertificate,
    voting::Vote,
};
use monad_crypto::signing_domain;
use monad_eth_types::EthBlockBody;
use monad_types::{Epoch, NodeId, Round, SeqNum};
use monad_validator::{
    signature_collection::SignatureCollection, validator_mapping::ValidatorMapping,
};

fn stall_certificate(dir: &Path) -> Result<Vec<u8>> {
    control::setup(dir, &[1])?;
    let voter = control::Voter::open(dir, 0, Duration::from_millis(1))?;
    let boundary = monad_checkpoint::boundary((0, GENESIS_BLOCK_ID));
    voter.committed(1, boundary, false)?;
    let start = std::time::Instant::now();
    loop {
        if let Some(cert) = voter.certificate(&boundary) {
            return Ok(cert);
        }
        ensure!(
            start.elapsed() < Duration::from_secs(2),
            "stall vote timed out"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

fn recovery_receipts(separate_inputs: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut ledger = Ledger::new(dir.path().into());
    let registration = dir.path().join("control");
    let stall = stall_certificate(&registration)?;
    let key = monad_secp::KeyPair::from_bytes(&mut [1; 32]).unwrap();
    let bls = BlsKeyPair::from_bytes(&mut [2; 32]).unwrap();
    let author = NodeId::new(key.pubkey());
    let keys = ValidatorMapping::new([(author, bls.pubkey())]);
    let roster = dir.path().join("validators.toml");
    fs::write(&roster, format!(
        "[[validator_sets]]\nepoch = 1\n[[validator_sets.validators]]\nnode_id = \"0x{}\"\nstake = 1\ncert_pubkey = \"0x{}\"\n",
        hex::encode(key.pubkey().bytes_compressed()), hex::encode(bls.pubkey().compress())
    ))?;

    let mut qc = QuorumCertificate::genesis_qc();
    let mut applied = (0, GENESIS_BLOCK_ID);
    let mut expected = Vec::new();
    let mut last_commit = (0, GENESIS_BLOCK_ID);
    // The adjacent votes certify through height 4. The last two QC pairs skip rounds.
    for (index, round) in [1, 2, 3, 4, 5, 7, 9, 11].into_iter().enumerate() {
        let height = index as u64 + 1;
        let round = Round(round);
        let record = alloy_rlp::encode(Record {
            parent: qc.get_block_id(),
            batch: None,
            seal: None,
        });
        let mut body = Body::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody::default(),
        });
        let mut input = None;
        let record = match height {
            2 => control::wrap(
                &record,
                control::ENTER,
                &monad_checkpoint::boundary(applied),
                &stall,
            ),
            3 | 4 => {
                let tx = TxLegacy {
                    nonce: applied.0,
                    ..Default::default()
                }
                .into_signed(alloy_primitives::Signature::test_signature());
                let app = Body::new(ConsensusBlockBodyInner {
                    execution_body: EthBlockBody {
                        transactions: [tx.into()].into_iter().collect(),
                        ..Default::default()
                    },
                });
                let mut data = Vec::new();
                if separate_inputs {
                    let previous = (applied.0 > 0).then(|| {
                        monad_eth_types::EthHeader(alloy_consensus::Header {
                            number: applied.0,
                            ..Default::default()
                        })
                    });
                    data = alloy_rlp::encode(RecoveryInput {
                        body: app.clone(),
                        previous,
                    });
                    input = Some(app);
                } else {
                    body = app;
                }
                control::wrap(
                    &record,
                    control::SUCCESSOR,
                    &monad_checkpoint::boundary(applied),
                    &data,
                )
            }
            _ => record,
        };
        let body = body.with_checkpoint(record.into());
        let header = Header::new(
            author,
            Epoch(1),
            round,
            vec![],
            Default::default(),
            body.get_id(),
            qc,
            SeqNum(height),
            0,
            RoundSignature::new(round, &bls),
            0,
            0,
            0,
        );
        let id = header.get_id();
        if matches!(height, 3 | 4) {
            applied = match &input {
                Some(app) => monad_checkpoint::recovery_header(applied, &header, Some(app))?.0,
                None => (applied.0 + 1, id),
            };
            expected.push(format!(
                "BLOCK hard {} {} 1",
                applied.0,
                hex::encode(applied.1 .0 .0)
            ));
            last_commit = (height, id);
        }
        ledger.write_bft_body(&body)?;
        ledger.write_bft_header(&header)?;
        ledger.update_proposed_head(&id)?;
        let vote = Vote {
            id,
            round,
            epoch: Epoch(1),
        };
        let bytes = alloy_rlp::encode(vote);
        let sig = BlsSignature::sign::<signing_domain::Vote>(&bytes, &bls);
        let sigs = Sigs::new::<signing_domain::Vote>([(author, sig)], &keys, &bytes).unwrap();
        qc = QuorumCertificate::new(vote, sigs);
    }
    let tip = ledger.read_proposed_head_bft_header()?;
    assert!(committed(&ledger, last_commit, &tip)?.is_none());
    let roster = roster.to_str().unwrap();
    let args = [
        "hard",
        dir.path().to_str().unwrap(),
        roster,
        roster,
        "1",
        "-",
    ]
    .map(str::to_owned);
    let mut output = Vec::new();
    observe(&args, true, Some(&registration), &mut output)?;
    let output = String::from_utf8(output)?;
    assert_eq!(
        output
            .lines()
            .filter(|l| l.starts_with("BLOCK hard "))
            .collect::<Vec<_>>(),
        expected
    );
    Ok(())
}

#[test]
fn reference_successors_after_round_gaps() -> Result<()> {
    recovery_receipts(false)
}

#[test]
fn full_monad_successors_after_round_gaps() -> Result<()> {
    recovery_receipts(true)
}
