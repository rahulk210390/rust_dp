//! Load generator: blasts NDJSON or binary events at an ingest port so you
//! can measure throughput and latency on your own hardware.

use crate::binary;
use crate::model::Format;
use anyhow::Result;
use std::net::SocketAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tracing::info;

pub struct GenConfig {
    pub addr: SocketAddr,
    pub format: Format,
    pub conns: usize,
    /// Total events/sec across all connections; 0 = as fast as possible.
    pub rate: u64,
    pub duration: Duration,
    pub keys: u64,
    /// 1.0 = uniform keys; higher values make low-numbered keys hotter.
    pub skew: f64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub async fn run(cfg: GenConfig) -> Result<()> {
    let start = Instant::now();
    let mut tasks = Vec::with_capacity(cfg.conns);
    for id in 0..cfg.conns {
        let per_conn_rate = cfg.rate / cfg.conns as u64;
        let (addr, format, duration) = (cfg.addr, cfg.format, cfg.duration);
        let (keys, skew) = (cfg.keys, cfg.skew);
        tasks.push(tokio::spawn(async move {
            one_conn(id as u64, addr, format, per_conn_rate, duration, keys, skew).await
        }));
    }
    let mut total = 0u64;
    for t in tasks {
        total += t.await??;
    }
    let secs = start.elapsed().as_secs_f64();
    info!(
        total,
        format = ?cfg.format,
        secs = format!("{secs:.2}"),
        events_per_sec = (total as f64 / secs) as u64,
        "generator done"
    );
    Ok(())
}

async fn one_conn(
    id: u64,
    addr: SocketAddr,
    format: Format,
    rate: u64,
    duration: Duration,
    keys: u64,
    skew: f64,
) -> Result<u64> {
    let mut sock = TcpStream::connect(addr).await?;
    sock.set_nodelay(true)?;
    if format == Format::Binary {
        sock.write_all(&binary::header()).await?;
    }
    let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (id + 1).wrapping_mul(0xA24B_AED4_963E_E407);
    let mut next = move || {
        // xorshift64*: fast, good enough for synthetic data
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };

    // Send in 10 ms slices (rate-limited) or 2000-event batches (unlimited).
    let per_tick = if rate == 0 { 2000 } else { (rate / 100).max(1) };
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let deadline = Instant::now() + duration;
    let mut buf = Vec::with_capacity(per_tick as usize * 64);
    let mut sent = 0u64;
    while Instant::now() < deadline {
        if rate != 0 {
            tick.tick().await;
        }
        buf.clear();
        let ts = now_ms();
        for _ in 0..per_tick {
            let r = next();
            let key = if skew == 1.0 {
                r % keys
            } else {
                // Power law: u^skew pushes uniform u in [0,1) towards key 0.
                let u = (r & 0xFFFF_FFFF) as f64 / 4_294_967_296.0;
                (u.powf(skew) * keys as f64) as u64
            };
            let value = (r >> 32) as f64 / 4_294_967.296; // 0..1000
            match format {
                Format::Ndjson => {
                    use std::io::Write;
                    writeln!(
                        buf,
                        r#"{{"key":"sensor-{key}","value":{value:.3},"ts":{ts}}}"#
                    )?;
                }
                Format::Binary => binary::encode(&mut buf, key, value, ts),
            }
        }
        sock.write_all(&buf).await?;
        sent += per_tick;
    }
    sock.shutdown().await?;
    Ok(sent)
}
