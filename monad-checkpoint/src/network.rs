// SPDX-License-Identifier: GPL-3.0-or-later
//! Direct checkpoint delivery on a private demo network. Each endpoint follows its own native ledger.
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    thread,
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use monad_block_persist::BlockPersist;
use monad_types::{BlockId, Hash, GENESIS_BLOCK_ID};

use crate::{
    ledger::{committed, Ledger},
    Batch, Head,
};

const IO_TIMEOUT: Duration = Duration::from_secs(5);
// Bounds allocations from remote peers. Independent of consensus block packing.
const MAX_FRAME: usize = 128 * 1024 * 1024;

fn configure(stream: &TcpStream) -> Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    stream.set_nodelay(true)?;
    Ok(())
}
pub(crate) fn connect(peer: SocketAddr) -> Result<TcpStream> {
    let stream = TcpStream::connect_timeout(&peer, IO_TIMEOUT)?;
    configure(&stream)?;
    Ok(stream)
}
fn put_head(stream: &mut TcpStream, head: Head) -> Result<()> {
    stream.write_all(&crate::boundary(head))?;
    Ok(())
}
fn get_head(stream: &mut TcpStream) -> Result<Head> {
    let mut bytes = [0; 40];
    stream.read_exact(&mut bytes)?;
    Ok((
        u64::from_be_bytes(bytes[..8].try_into()?),
        BlockId(Hash(bytes[8..].try_into()?)),
    ))
}
fn put_frame(stream: &mut TcpStream, bytes: &[u8]) -> Result<()> {
    ensure!(
        bytes.len() <= MAX_FRAME,
        "proof exceeds the demo transport frame limit"
    );
    stream.write_all(&(bytes.len() as u32).to_be_bytes())?;
    stream.write_all(bytes)?;
    Ok(())
}
fn get_frame<T: alloy_rlp::Decodable>(stream: &mut TcpStream) -> Result<Option<T>> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    if size == 0 {
        return Ok(None);
    }
    ensure!(size <= MAX_FRAME, "oversized proof");
    let mut bytes = Vec::new();
    stream.take(size as u64).read_to_end(&mut bytes)?;
    ensure!(bytes.len() == size, "incomplete proof");
    Ok(Some(alloy_rlp::decode_exact(&bytes)?))
}

pub(crate) fn serve(
    addr: SocketAddr,
    name: &str,
    mut request: impl FnMut(&mut TcpStream) -> Result<()> + Send + 'static,
) -> Result<()> {
    let listener = TcpListener::bind(addr)?;
    thread::Builder::new().name(name.into()).spawn(move || {
        for accepted in listener.incoming() {
            let result = accepted
                .map_err(anyhow::Error::from)
                .and_then(|mut stream| {
                    configure(&stream)?;
                    request(&mut stream)
                });
            if let Err(error) = result {
                tracing::debug!(%addr, %error, "checkpoint connection");
            }
        }
    })?;
    Ok(())
}

/// A WAN validator acknowledges its next predecessor only after the native checks and replay succeed.
pub fn receive<T: alloy_rlp::Decodable>(
    addr: SocketAddr,
    admit: impl FnMut(Head, T) -> Result<Head> + Send + 'static,
) -> Result<()> {
    receive_from(addr, (0, GENESIS_BLOCK_ID), admit)
}
pub fn receive_from<T: alloy_rlp::Decodable>(
    addr: SocketAddr,
    mut head: Head,
    mut admit: impl FnMut(Head, T) -> Result<Head> + Send + 'static,
) -> Result<()> {
    serve(addr, "checkpoint-in", move |stream| {
        let parent = get_head(stream)?;
        put_head(stream, head)?;
        if parent == head {
            let batch = get_frame(stream)?.context("empty checkpoint")?;
            head = admit(head, batch)?;
            put_head(stream, head)?;
        }
        Ok(())
    })
}

/// Each destination progresses independently. A late or restarted voter supplies its own predecessor.
pub fn push(ledger: &Path, peers: &[SocketAddr], count: usize) -> Result<()> {
    ensure!(
        count > 0 && !peers.is_empty(),
        "checkpoint push needs peers and a positive block count"
    );
    let compact = std::env::var_os("MONAD_STREAM_PUBLISH").is_some();
    if compact {
        let source = Ledger::new(ledger.to_path_buf());
        serve_blocks(std::env::var("MONAD_STREAM_BIND")?.parse()?, move |id| {
            crate::ledger::block(&source, id)
        })?;
    }
    for &peer in peers {
        let ledger = Ledger::new(ledger.to_path_buf());
        thread::Builder::new()
            .name("checkpoint-out".into())
            .spawn(move || {
                let mut head = (0, GENESIS_BLOCK_ID);
                loop {
                    let attempt = || -> Result<Option<Head>> {
                        let tip = ledger.read_proposed_head_bft_header()?;
                        if tip.seq_num.0.saturating_sub(head.0) < (count as u64).saturating_add(2) {
                            return Ok(None);
                        }
                        let bytes = if compact {
                            let Some(seal) =
                                crate::ledger::seal(&ledger, head, &tip, count as u64)?
                            else {
                                return Ok(None);
                            };
                            alloy_rlp::encode(seal)
                        } else {
                            let Some(mut batch) = committed(&ledger, head, &tip)? else {
                                return Ok(None);
                            };
                            if batch.blocks.len() < count {
                                return Ok(None);
                            }
                            batch.count = count as u64;
                            alloy_rlp::encode(batch)
                        };
                        let mut stream = connect(peer)?;
                        put_head(&mut stream, head)?;
                        let remote = get_head(&mut stream)?;
                        if remote != head {
                            return Ok(Some(remote));
                        }
                        put_frame(&mut stream, &bytes)?;
                        Ok(Some(get_head(&mut stream)?))
                    };
                    match attempt() {
                        Ok(Some(next)) => head = next,
                        Ok(None) => thread::sleep(Duration::from_millis(10)),
                        Err(error) => {
                            tracing::debug!(%peer, %error, "retrying checkpoint push");
                            thread::sleep(Duration::from_millis(100));
                        }
                    }
                }
            })?;
    }
    Ok(())
}

/// Expose native order evidence to a remote client, including in stock baseline mode.
pub fn serve_proofs(ledger: Ledger, addr: SocketAddr) -> Result<()> {
    serve(addr, "native-proofs", move |stream| {
        let head = get_head(stream)?;
        let batch = match ledger.read_proposed_head_bft_header() {
            Ok(tip) => committed(&ledger, head, &tip)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        let bytes = batch.map(alloy_rlp::encode).unwrap_or_default();
        put_frame(stream, &bytes)
    })
}

pub fn fetch_proof(peer: SocketAddr, head: Head) -> Result<Option<Batch>> {
    let mut stream = connect(peer)?;
    put_head(&mut stream, head)?;
    get_frame(&mut stream)
}

fn recovery_size(input: &mut impl Read, limit: usize) -> Result<usize> {
    let mut short = [0; 2];
    input.read_exact(&mut short)?;
    let mut size = usize::from(u16::from_be_bytes(short));
    // Zero never encoded a valid transaction. Keep existing small clients compatible.
    if size == 0 {
        let mut extended = [0; 4];
        input.read_exact(&mut extended)?;
        size = u32::from_be_bytes(extended) as usize;
    }
    ensure!(size > 0 && size <= limit, "invalid recovery envelope length");
    Ok(size)
}

/// Accept a signed EIP-2718 transaction for the named recovered predecessor.
pub fn recovery_ingress(
    addr: SocketAddr,
    max_size: usize,
    mut accept: impl FnMut([u8; 32], &[u8]) -> Result<()> + Send + 'static,
) -> Result<()> {
    serve(addr, "recovery-ingress", move |stream| {
        let mut parent = [0; 32];
        stream.read_exact(&mut parent)?;
        let size = recovery_size(stream, max_size)?;
        let mut raw = vec![0; size];
        stream.read_exact(&mut raw)?;
        accept(parent, &raw)?;
        stream.write_all(&[1])?;
        Ok(())
    })
}

pub fn serve_blocks(
    addr: SocketAddr,
    read: impl Fn(BlockId) -> Result<crate::Block> + Send + 'static,
) -> Result<()> {
    serve(addr, "source-blocks", move |stream| {
        let mut id = [0; 32];
        stream.read_exact(&mut id)?;
        let bytes = read(BlockId(Hash(id)))
            .map(alloy_rlp::encode)
            .unwrap_or_default();
        put_frame(stream, &bytes)
    })
}

pub fn fetch_block(addr: SocketAddr, id: BlockId) -> Result<crate::Block> {
    let mut stream = connect(addr)?;
    stream.write_all(&id.0 .0)?;
    let block: crate::Block = get_frame(&mut stream)?.context("source block unavailable")?;
    ensure!(
        block.get_id() == id && block.get_body_id() == block.body().get_id(),
        "invalid repaired block"
    );
    Ok(block)
}

#[cfg(test)]
mod recovery_frame_tests {
    use super::recovery_size;

    #[test]
    fn accepts_native_calldata_sizes_and_rejects_oversized_frames() {
        assert_eq!(recovery_size(&mut &[0xff, 0xff][..], 70_000).unwrap(), 65_535);
        let extended = [0, 0, 0, 1, 0, 0];
        assert_eq!(recovery_size(&mut &extended[..], 70_000).unwrap(), 65_536);
        assert!(recovery_size(&mut &extended[..], 65_535).is_err());
        assert!(recovery_size(&mut &[0, 0, 0][..], 70_000).is_err());
    }
}
