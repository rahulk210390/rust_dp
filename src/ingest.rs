//! Stage 1: async TCP ingest (Tokio).
//!
//! Each connection reads raw bytes into a large buffer and ships everything
//! up to the last complete newline as one `Bytes` chunk. This gives
//! *adaptive batching* for free: at low load chunks are small (low latency),
//! at high load a single read returns hundreds of KB (high throughput, one
//! channel hop per chunk instead of per event). `Bytes` is reference-counted,
//! so no event data is copied between stages.
//!
//! Backpressure: `send_async` waits when the bounded channel is full, so we
//! stop reading the socket and TCP flow control slows the producers down.
//! Memory stays bounded no matter how fast data arrives.

use crate::metrics::{METRICS, Metrics};
use crate::progress::{Chunk, Progress};
use anyhow::{Result, bail};
use bytes::BytesMut;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, info, warn};

/// Reject any single line longer than this (protects memory from bad clients).
const MAX_LINE: usize = 1 << 20;

pub async fn run_tcp(
    addr: SocketAddr,
    tx: flume::Sender<Chunk>,
    progress: Arc<Progress>,
    read_buf: usize,
    shutdown: CancellationToken,
    tracker: TaskTracker,
) -> Result<()> {
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "ingest listening (NDJSON over TCP)");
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
            if let Err(e) = handle_conn(sock, tx, progress, read_buf, sd).await {
                warn!(%peer, error = %e, "connection closed with error");
            }
            METRICS.connections.fetch_sub(1, Relaxed);
        });
    }
    Ok(())
}

async fn handle_conn(
    mut sock: TcpStream,
    tx: flume::Sender<Chunk>,
    progress: Arc<Progress>,
    read_buf: usize,
    shutdown: CancellationToken,
) -> Result<()> {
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

        match memchr::memrchr(b'\n', &buf) {
            Some(pos) => {
                let chunk = progress.number(buf.split_to(pos + 1).freeze());
                if tx.send_async(chunk).await.is_err() {
                    return Ok(()); // pipeline is shutting down
                }
            }
            None if buf.len() > MAX_LINE => bail!("line exceeds {MAX_LINE} bytes"),
            None => {}
        }
    }
    // Final partial line (no trailing newline) on EOF / shutdown.
    if !buf.is_empty() {
        let _ = tx.send_async(progress.number(buf.freeze())).await;
    }
    Ok(())
}
