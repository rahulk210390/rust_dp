//! Lock-free process-wide counters. `Relaxed` atomics are enough: we only
//! need eventually-consistent totals, not ordering between counters.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::info;

pub struct Metrics {
    pub bytes_in: AtomicU64,
    pub chunks_in: AtomicU64,
    /// Events parsed and validated (not yet aggregated or written).
    pub events_ok: AtomicU64,
    /// Valid events from the binary port (also counted in `events_ok`).
    pub events_bin: AtomicU64,
    /// Binary connections closed because of a wrong header.
    pub bin_rejected: AtomicU64,
    pub events_bad: AtomicU64,
    pub events_late: AtomicU64,
    /// Events included in a window. Once drained: ok = aggregated + late.
    pub events_aggregated: AtomicU64,
    pub windows_emitted: AtomicU64,
    pub connections: AtomicU64,
}

pub static METRICS: Metrics = Metrics {
    bytes_in: AtomicU64::new(0),
    chunks_in: AtomicU64::new(0),
    events_ok: AtomicU64::new(0),
    events_bin: AtomicU64::new(0),
    bin_rejected: AtomicU64::new(0),
    events_bad: AtomicU64::new(0),
    events_late: AtomicU64::new(0),
    events_aggregated: AtomicU64::new(0),
    windows_emitted: AtomicU64::new(0),
    connections: AtomicU64::new(0),
};

impl Metrics {
    #[inline]
    pub fn add(counter: &AtomicU64, n: u64) {
        if n != 0 {
            counter.fetch_add(n, Relaxed);
        }
    }

    /// Prometheus text exposition format, served on `GET /metrics`.
    /// `chunks_in_flight` staying high means a parser is stuck and is holding
    /// windows open.
    pub fn render_prometheus(&self, chunks_in_flight: u64) -> String {
        let mut s = String::with_capacity(1024);
        let rows: [(&str, &str, &AtomicU64); 10] = [
            ("rust_dp_bytes_in_total", "counter", &self.bytes_in),
            ("rust_dp_chunks_in_total", "counter", &self.chunks_in),
            ("rust_dp_events_ok_total", "counter", &self.events_ok),
            ("rust_dp_events_bin_total", "counter", &self.events_bin),
            ("rust_dp_bin_rejected_total", "counter", &self.bin_rejected),
            ("rust_dp_events_bad_total", "counter", &self.events_bad),
            ("rust_dp_events_late_total", "counter", &self.events_late),
            (
                "rust_dp_events_aggregated_total",
                "counter",
                &self.events_aggregated,
            ),
            (
                "rust_dp_windows_emitted_total",
                "counter",
                &self.windows_emitted,
            ),
            ("rust_dp_connections", "gauge", &self.connections),
        ];
        for (name, kind, v) in rows {
            let _ = writeln!(s, "# TYPE {name} {kind}\n{name} {}", v.load(Relaxed));
        }
        let _ = writeln!(
            s,
            "# TYPE rust_dp_chunks_in_flight gauge\nrust_dp_chunks_in_flight {chunks_in_flight}"
        );
        s
    }
}

/// Logs throughput once per `every` until shutdown.
pub async fn report(every: Duration, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(every);
    tick.tick().await;
    let (mut last_ev, mut last_bytes) = (0u64, 0u64);
    let secs = every.as_secs_f64();
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {}
        }
        let ev = METRICS.events_ok.load(Relaxed);
        let bytes = METRICS.bytes_in.load(Relaxed);
        let (dev, dbytes) = (ev - last_ev, bytes - last_bytes);
        (last_ev, last_bytes) = (ev, bytes);
        if dev == 0 && dbytes == 0 {
            continue;
        }
        info!(
            events_per_sec = (dev as f64 / secs) as u64,
            mb_per_sec = format!("{:.1}", dbytes as f64 / secs / 1_048_576.0),
            total = ev,
            bad = METRICS.events_bad.load(Relaxed),
            late = METRICS.events_late.load(Relaxed),
            windows = METRICS.windows_emitted.load(Relaxed),
            conns = METRICS.connections.load(Relaxed),
            "throughput"
        );
    }
}
