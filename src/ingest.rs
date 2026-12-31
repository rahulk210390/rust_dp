//! Stage 1: async TCP ingest (Tokio).
//!
//! Each connection reads raw bytes into a large buffer and ships everything
//! up to the last complete newline (NDJSON) or the last whole 24-byte record
//! (binary port) as one `Bytes` chunk. This gives
//! *adaptive batching* for free: at low load chunks are small (low latency),
//! at high load a single read returns hundreds of KB (high throughput, one
//! channel hop per chunk instead of per event). `Bytes` is reference-counted,
//! so no event data is copied between stages.
//!
//! Backpressure: `send_async` waits when the bounded channel is full, so we
//! stop reading the socket and TCP flow control slows the producers down.
//! Memory stays bounded no matter how fast data arrives.

use crate::binary::{self, HEADER_LEN, RECORD_LEN};
use crate::metrics::{METRICS, Metrics};
use crate::model::Format;
use crate::progress::{Chunk, Progress};
use anyhow::{Context, Result, bail};
use bytes::BytesMut;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, info, warn};

/// Reject any single line longer than this (protects memory from bad clients).
const MAX_LINE: usize = 1 << 20;

pub async fn run_tcp(
    addr: SocketAddr,
    format: Format,
    tx: flume::Sender<Chunk>,
    progress: Arc<Progress>,
    read_buf: usize,
    shutdown: CancellationToken,
    tracker: TaskTracker,
) -> Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind {format:?} ingest on {addr}"))?;
    info!(%addr, ?format, "ingest listening");
    loop {
        let (sock, peer) = tokio::select! {
            _ = shutdown.cancelled() => break,
            res = listener.accept() => match res {
                Ok(v) => v,
                Err(e) => { warn!(error = %e, "accept failed"); continue; }
            },
        };
        let _ = sock.set_nodelay(true);
        let (tx, progress, sd) = (tx.clone(), progress.clone(), shutdown.clone());
        tracker.spawn(async move {
            METRICS.connections.fetch_add(1, Relaxed);
            debug!(%peer, "connected");
            if let Err(e) = handle_conn(sock, format, tx, progress, read_buf, sd).await {
                warn!(%peer, error = %e, "connection closed with error");
            }
            METRICS.connections.fetch_sub(1, Relaxed);
        });
    }
    Ok(())
}

async fn handle_conn(
    mut sock: TcpStream,
    format: Format,
    tx: flume::Sender<Chunk>,
    progress: Arc<Progress>,
    read_buf: usize,
    shutdown: CancellationToken,
) -> Result<()> {
    if format == Format::Binary {
        let mut h = [0; HEADER_LEN];
        let got = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            r = read_header(&mut sock, &mut h) => r?,
        };
        if got == 0 {
            return Ok(()); // connected and left without a byte: a probe, not a sender
        }
        let checked = if got < HEADER_LEN {
            Err(anyhow::anyhow!(
                "connection closed after {got} header bytes"
            ))
        } else {
            binary::check_header(&h)
        };
        if let Err(e) = checked {
            Metrics::add(&METRICS.bin_rejected, 1);
            bail!("binary header rejected: {e:#}");
        }
        Metrics::add(&METRICS.bytes_in, HEADER_LEN as u64);
    }
    let mut buf = BytesMut::with_capacity(read_buf);
    loop {
        if buf.capacity() - buf.len() < read_buf / 4 {
            buf.reserve(read_buf);
        }
        let n = tokio::select! {
            _ = shutdown.cancelled() => break,
            r = sock.read_buf(&mut buf) => r?,
        };
        if n == 0 {
            break; // EOF
        }
        Metrics::add(&METRICS.bytes_in, n as u64);

        // Bytes that form whole lines / whole records; the rest waits.
        let whole = match format {
            Format::Ndjson => match memchr::memrchr(b'\n', &buf) {
                Some(pos) => pos + 1,
                None if buf.len() > MAX_LINE => bail!("line exceeds {MAX_LINE} bytes"),
                None => 0,
            },
            Format::Binary => buf.len() - buf.len() % RECORD_LEN,
        };
        if whole > 0 {
            let chunk = progress.number(format, buf.split_to(whole).freeze());
            if tx.send_async(chunk).await.is_err() {
                return Ok(()); // pipeline is shutting down
            }
        }
    }
    // Final partial line (no trailing newline) or partial record on EOF /
    // shutdown. A partial record is counted as one bad event by the parser.
    if !buf.is_empty() {
        let _ = tx.send_async(progress.number(format, buf.freeze())).await;
    }
    Ok(())
}

/// Read up to a full header; returns how many bytes arrived before EOF.
async fn read_header(sock: &mut (impl AsyncRead + Unpin), h: &mut [u8]) -> std::io::Result<usize> {
    let mut got = 0;
    while got < h.len() {
        match sock.read(&mut h[got..]).await? {
            0 => break,
            n => got += n,
        }
    }
    Ok(got)
}
