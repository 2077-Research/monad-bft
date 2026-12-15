// SPDX-License-Identifier: GPL-3.0-or-later
//! Direct checkpoint delivery on a private demo network. Each endpoint follows its own native ledger.
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::Path,
    sync::{Arc, Mutex},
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
const CONCURRENT_REQUESTS: usize = 8;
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
    request: impl Fn(&mut TcpStream) -> Result<()> + Send + Sync + 'static,
) -> Result<()> {
    let listener = TcpListener::bind(addr)?;
    serve_on(listener, name, 1, request)
}

fn serve_on(
    listener: TcpListener,
    name: &str,
    workers: usize,
    request: impl Fn(&mut TcpStream) -> Result<()> + Send + Sync + 'static,
) -> Result<()> {
    let addr = listener.local_addr()?;
    let request = Arc::new(request);
    for _ in 0..workers {
        let listener = listener.try_clone()?;
        let request = Arc::clone(&request);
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
    }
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
    head: Head,
    admit: impl FnMut(Head, T) -> Result<Head> + Send + 'static,
) -> Result<()> {
    receive_on(TcpListener::bind(addr)?, head, admit)
}

fn receive_on<T: alloy_rlp::Decodable>(
    listener: TcpListener,
    head: Head,
    admit: impl FnMut(Head, T) -> Result<Head> + Send + 'static,
) -> Result<()> {
    let head = Mutex::new(head);
    let admit = Mutex::new(admit);
    serve_on(
        listener,
        "checkpoint-in",
        CONCURRENT_REQUESTS,
        move |stream| {
            let parent = get_head(stream)?;
            let current = *head.lock().unwrap();
            put_head(stream, current)?;
            if parent != current {
                return Ok(());
            }

            let batch = get_frame(stream)?.context("empty checkpoint")?;
            // Keep socket I/O outside admission. Each verified advance consumes one exact parent.
            let next = {
                let mut admit = admit
                    .try_lock()
                    .map_err(|_| anyhow::anyhow!("checkpoint admission busy"))?;
                ensure!(
                    *head.lock().unwrap() == parent,
                    "checkpoint predecessor advanced"
                );
                let next = admit(parent, batch)?;
                *head.lock().unwrap() = next;
                next
            };
            put_head(stream, next)
        },
    )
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
    serve_on(
        TcpListener::bind(addr)?,
        "native-proofs",
        CONCURRENT_REQUESTS,
        move |stream| {
            let head = get_head(stream)?;
            let batch = match ledger.read_proposed_head_bft_header() {
                Ok(tip) => committed(&ledger, head, &tip)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => return Err(e.into()),
            };
            let bytes = batch.map(alloy_rlp::encode).unwrap_or_default();
            put_frame(stream, &bytes)
        },
    )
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
    ensure!(
        size > 0 && size <= limit,
        "invalid recovery envelope length"
    );
    Ok(size)
}

/// Accept a signed EIP-2718 transaction for the named recovered predecessor.
pub fn recovery_ingress(
    addr: SocketAddr,
    max_size: usize,
    accept: impl FnMut([u8; 32], &[u8]) -> Result<()> + Send + 'static,
) -> Result<()> {
    let accept = Mutex::new(accept);
    serve(addr, "recovery-ingress", move |stream| {
        let mut parent = [0; 32];
        stream.read_exact(&mut parent)?;
        let size = recovery_size(stream, max_size)?;
        let mut raw = vec![0; size];
        stream.read_exact(&mut raw)?;
        accept.lock().unwrap()(parent, &raw)?;
        stream.write_all(&[1])?;
        Ok(())
    })
}

pub fn serve_blocks(
    addr: SocketAddr,
    read: impl Fn(BlockId) -> Result<crate::Block> + Send + Sync + 'static,
) -> Result<()> {
    serve_on(
        TcpListener::bind(addr)?,
        "source-blocks",
        CONCURRENT_REQUESTS,
        move |stream| {
            let mut id = [0; 32];
            stream.read_exact(&mut id)?;
            let bytes = read(BlockId(Hash(id)))
                .map(alloy_rlp::encode)
                .unwrap_or_default();
            put_frame(stream, &bytes)
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn stalled_checkpoint_upload_does_not_block_another_publisher() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let parent = (5, BlockId(Hash([5; 32])));
        let next = (6, BlockId(Hash([6; 32])));
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        receive_on(listener, parent, move |offered, value: u64| {
            assert_eq!((offered, value), (parent, 1));
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(next)
        })?;

        let mut stalled = connect(addr)?;
        put_head(&mut stalled, parent)?;
        assert_eq!(get_head(&mut stalled)?, parent);
        let mut active = connect(addr)?;
        active.set_read_timeout(Some(Duration::from_secs(1)))?;
        put_head(&mut active, parent)?;
        assert_eq!(get_head(&mut active)?, parent);
        put_frame(&mut active, &alloy_rlp::encode(1u64))?;
        assert_eq!(get_head(&mut active)?, next);

        put_frame(&mut stalled, &alloy_rlp::encode(1u64))?;
        assert!(get_head(&mut stalled).is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let mut reconnect = connect(addr)?;
        put_head(&mut reconnect, parent)?;
        assert_eq!(get_head(&mut reconnect)?, next);
        Ok(())
    }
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
        assert_eq!(
            recovery_size(&mut &[0xff, 0xff][..], 70_000).unwrap(),
            65_535
        );
        let extended = [0, 0, 0, 1, 0, 0];
        assert_eq!(recovery_size(&mut &extended[..], 70_000).unwrap(), 65_536);
        assert!(recovery_size(&mut &extended[..], 65_535).is_err());
        assert!(recovery_size(&mut &[0, 0, 0][..], 70_000).is_err());
    }
}
