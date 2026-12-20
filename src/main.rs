//! rust_dp: a real-time streaming data pipeline.
//!
//! ```text
//!  TCP clients ──► [ingest: tokio, async I/O]          (I/O-bound, few threads)
//!                        │  Bytes chunks (zero-copy), bounded MPMC channel
//!                        ▼
//!                  [parse ×P: OS threads]              (CPU-bound, load-balanced)
//!                        │  Vec<Event> batches, partitioned by hash(key)
//!                        ▼
//!                  [shard ×S: OS threads]              (shared-nothing state)
//!                        │  Vec<WindowResult> on window close
//!                        ▼
//!                  [sink: thread] ──► results.jsonl    (batched I/O)
//!
//!  HTTP :9090  /health  /metrics (Prometheus)
//! ```
//! Every arrow is a *bounded* channel, so a slow stage applies backpressure
//! all the way back to the TCP socket and memory stays bounded.

mod aggregate;
mod generator;
mod ingest;
mod metrics;
mod model;
mod parse;
mod progress;
mod sink;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::info;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(version, about = "Real-time streaming data pipeline")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the pipeline server.
    Run(RunArgs),
    /// Generate synthetic load against a running pipeline.
    Gen(GenArgs),
}

#[derive(Args)]
struct RunArgs {
    /// NDJSON TCP ingest address.
    #[arg(long, default_value = "0.0.0.0:9000")]
    listen: SocketAddr,
    /// HTTP address for /health and /metrics.
    #[arg(long, default_value = "0.0.0.0:9090")]
    http: SocketAddr,
    /// Tokio threads for network I/O.
    #[arg(long, default_value_t = 2)]
    io_threads: usize,
    /// Parser threads (default: half the logical CPUs).
    #[arg(long)]
    parsers: Option<usize>,
    /// Aggregation shard threads (default: a quarter of the logical CPUs).
    #[arg(long)]
    shards: Option<usize>,
    /// Tumbling window size in ms.
    #[arg(long, default_value_t = 1000)]
    window_ms: u64,
    /// How long to wait for out-of-order events before closing a window.
    #[arg(long, default_value_t = 2000)]
    lateness_ms: u64,
    /// Emit open windows after this long with no data.
    #[arg(long, default_value_t = 5000)]
    idle_flush_ms: u64,
    /// Capacity of each inter-stage channel (in batches).
    #[arg(long, default_value_t = 256)]
    channel_cap: usize,
    /// Socket read buffer per connection, bytes.
    #[arg(long, default_value_t = 256 * 1024)]
    read_buf: usize,
    /// Output file for window results (`-` = stdout).
    #[arg(long, default_value = "results.jsonl")]
    output: String,
}

#[derive(Args)]
struct GenArgs {
    #[arg(long, default_value = "127.0.0.1:9000")]
    addr: SocketAddr,
    #[arg(long, default_value_t = 4)]
    conns: usize,
    /// Total events/sec (0 = unlimited).
    #[arg(long, default_value_t = 0)]
    rate: u64,
    #[arg(long, default_value_t = 10)]
    duration_secs: u64,
    /// Number of distinct keys.
    #[arg(long, default_value_t = 10_000)]
    keys: u64,
    /// Key skew: 1 = uniform, 4 = about 10% of events hit one of 10k keys.
    #[arg(long, default_value_t = 1.0)]
    skew: f64,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_thread_names(true)
        .init();

    match Cli::parse().cmd {
        Cmd::Run(a) => run(a),
        Cmd::Gen(a) => {
            tokio::runtime::Runtime::new()?.block_on(generator::run(generator::GenConfig {
                addr: a.addr,
                conns: a.conns.max(1),
                rate: a.rate,
                duration: Duration::from_secs(a.duration_secs),
                keys: a.keys.max(1),
                skew: a.skew.max(1.0),
            }))
        }
    }
}

fn run(a: RunArgs) -> Result<()> {
    let cpus = std::thread::available_parallelism().map_or(4, |n| n.get());
    let parsers = a.parsers.unwrap_or((cpus / 2).max(1));
    let shards = a.shards.unwrap_or((cpus / 4).max(1));
    let window = aggregate::WindowConfig {
        window_ms: a.window_ms,
        allowed_lateness_ms: a.lateness_ms,
        idle_flush: Duration::from_millis(a.idle_flush_ms),
        tick: Duration::from_millis(50),
    };
    info!(cpus, io_threads = a.io_threads, parsers, shards, window_ms = a.window_ms, output = %a.output, "starting");

    // Build stages back-to-front. Each stage owns the only senders to the
    // next, so shutdown cascades naturally as channels disconnect.
    let progress = Arc::new(progress::Progress::default());
    let (out_tx, out_rx) = flume::bounded(a.channel_cap);
    let sink_h = sink::spawn(sink::JsonlSink::open(&a.output)?, out_rx);
    let (shard_txs, shard_hs) =
        aggregate::spawn_shards(shards, window, a.channel_cap, progress.clone(), out_tx);
    let (chunk_tx, chunk_rx) = flume::bounded(a.channel_cap);
    let parser_hs = parse::spawn_parsers(parsers, chunk_rx, shard_txs, progress.clone());

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(a.io_threads.max(1))
        .thread_name("io")
        .enable_all()
        .build()?;

    let shutdown = CancellationToken::new();
    let tracker = TaskTracker::new();
    rt.block_on(async {
        let sd = shutdown.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            info!("Ctrl+C received: draining pipeline");
            sd.cancel();
        });
        tokio::spawn(metrics::report(Duration::from_secs(1), shutdown.clone()));
        tokio::spawn(serve_http(a.http, progress.clone(), shutdown.clone()));

        let res = ingest::run_tcp(
            a.listen,
            chunk_tx,
            progress.clone(),
            a.read_buf,
            shutdown.clone(),
            tracker.clone(),
        )
        .await;
        shutdown.cancel(); // also covers bind errors
        tracker.close();
        tracker.wait().await; // every connection has flushed its last chunk
        res
    })?;
    drop(rt);

    // Ingest senders are gone → parsers drain & exit → shards flush & exit → sink exits.
    for h in parser_hs.into_iter().chain(shard_hs).chain([sink_h]) {
        let _ = h.join();
    }
    info!(
        "{}",
        metrics::METRICS
            .render_prometheus(progress.in_flight())
            .replace('\n', " | ")
    );
    info!("shutdown complete");
    Ok(())
}

async fn serve_http(
    addr: SocketAddr,
    progress: Arc<progress::Progress>,
    shutdown: CancellationToken,
) {
    use axum::{Router, routing::get};
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(move || async move { metrics::METRICS.render_prometheus(progress.in_flight()) }),
        );
    match tokio::net::TcpListener::bind(addr).await {
        Ok(l) => {
            info!(%addr, "http listening");
            let _ = axum::serve(l, app)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await;
        }
        Err(e) => tracing::warn!(%addr, error = %e, "http disabled: bind failed"),
    }
}
