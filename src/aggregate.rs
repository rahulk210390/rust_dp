//! Stage 3: sharded, event-time tumbling-window aggregation.
//!
//! Shared-nothing design: every key hashes to exactly one shard thread that
//! *owns* its state, so there are no locks or atomics on the hot path and the
//! state scales linearly with shard count.
//!
//! Time semantics:
//! * Windows are `[start, start + window_ms)` in event time.
//! * Watermark = (max event time seen by any parser) - allowed lateness.
//!   A window is emitted once its end <= watermark.
//! * Events for a window that was already emitted are counted as late and
//!   dropped (no duplicate or corrected results downstream).
//! * If a shard sees no data for `idle_flush`, it emits everything it holds,
//!   so results never get stuck when the stream goes quiet.

use crate::metrics::{METRICS, Metrics};
use crate::model::{Event, Stats, WindowResult};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

type KeyMap = HashMap<Box<str>, Stats, ahash::RandomState>;

static MAX_EVENT_TS: AtomicU64 = AtomicU64::new(0);

/// Called by parsers once per chunk (not per event) to advance event time.
#[inline]
pub fn observe_event_time(ts: u64) {
    if ts != 0 {
        MAX_EVENT_TS.fetch_max(ts, Relaxed);
    }
}

#[derive(Debug, Clone, Copy)]
pub struct WindowConfig {
    pub window_ms: u64,
    pub allowed_lateness_ms: u64,
    pub idle_flush: Duration,
    /// How often shards check the watermark (bounds result latency).
    pub tick: Duration,
}

pub struct Aggregator {
    window_ms: u64,
    /// Ordered by window start so the oldest windows close first.
    windows: BTreeMap<u64, KeyMap>,
    /// End of the newest window already emitted; anything before is late.
    closed_upto: u64,
}

impl Aggregator {
    pub fn new(window_ms: u64) -> Self {
        assert!(window_ms > 0, "window_ms must be > 0");
        Self {
            window_ms,
            windows: BTreeMap::new(),
            closed_upto: 0,
        }
    }

    /// Returns `false` if the event was late and dropped.
    #[inline]
    pub fn ingest(&mut self, ev: Event) -> bool {
        let start = ev.ts - ev.ts % self.window_ms;
        if start + self.window_ms <= self.closed_upto {
            return false;
        }
        self.windows
            .entry(start)
            .or_default()
            .entry(ev.key)
            .and_modify(|s| s.update(ev.value))
            .or_insert_with(|| Stats::new(ev.value));
        true
    }

    /// Emit every window whose end is <= `watermark`.
    pub fn drain_closed(&mut self, watermark: u64, out: &mut Vec<WindowResult>) {
        while let Some(entry) = self.windows.first_entry() {
            if *entry.key() + self.window_ms > watermark {
                break;
            }
            let (start, keys) = entry.remove_entry();
            self.emit(start, keys, out);
        }
    }

    /// Emit everything (idle flush / shutdown).
    pub fn drain_all(&mut self, out: &mut Vec<WindowResult>) {
        for (start, keys) in std::mem::take(&mut self.windows) {
            self.emit(start, keys, out);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.windows.is_empty()
    }

    fn emit(&mut self, start: u64, keys: KeyMap, out: &mut Vec<WindowResult>) {
        self.closed_upto = self.closed_upto.max(start + self.window_ms);
        out.extend(
            keys.into_iter()
                .map(|(k, s)| WindowResult::new(k, start, self.window_ms, s)),
        );
    }
}

/// Spawn `n` shard threads. Returns one input sender per shard.
pub fn spawn_shards(
    n: usize,
    cfg: WindowConfig,
    channel_cap: usize,
    out_tx: flume::Sender<Vec<WindowResult>>,
) -> (Vec<flume::Sender<Vec<Event>>>, Vec<JoinHandle<()>>) {
    (0..n)
        .map(|i| {
            let (tx, rx) = flume::bounded(channel_cap);
            let out = out_tx.clone();
            let h = std::thread::Builder::new()
                .name(format!("shard-{i}"))
                .spawn(move || shard_worker(rx, out, cfg))
                .expect("spawn shard thread");
            (tx, h)
        })
        .unzip()
}

fn shard_worker(
    rx: flume::Receiver<Vec<Event>>,
    out_tx: flume::Sender<Vec<WindowResult>>,
    cfg: WindowConfig,
) {
    let mut agg = Aggregator::new(cfg.window_ms);
    let mut out = Vec::new();
    let mut last_data = Instant::now();
    let mut last_check = Instant::now();

    let flush = |out: &mut Vec<WindowResult>| -> bool {
        if out.is_empty() {
            return true;
        }
        Metrics::add(&METRICS.windows_emitted, out.len() as u64);
        out_tx.send(std::mem::take(out)).is_ok()
    };

    loop {
        match rx.recv_timeout(cfg.tick) {
            Ok(batch) => {
                let total = batch.len() as u64;
                let mut late = 0;
                for ev in batch {
                    late += u64::from(!agg.ingest(ev));
                }
                Metrics::add(&METRICS.events_late, late);
                Metrics::add(&METRICS.events_aggregated, total - late);
                last_data = Instant::now();
            }
            Err(flume::RecvTimeoutError::Timeout) => {}
            Err(flume::RecvTimeoutError::Disconnected) => break,
        }
        if last_check.elapsed() >= cfg.tick {
            last_check = Instant::now();
            let watermark = MAX_EVENT_TS
                .load(Relaxed)
                .saturating_sub(cfg.allowed_lateness_ms);
            agg.drain_closed(watermark, &mut out);
            if !agg.is_empty() && last_data.elapsed() >= cfg.idle_flush {
                agg.drain_all(&mut out);
            }
            if !flush(&mut out) {
                return;
            }
        }
    }
    // Upstream closed: emit whatever is still open.
    agg.drain_all(&mut out);
    flush(&mut out);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(key: &str, value: f64, ts: u64) -> Event {
        Event {
            key: key.into(),
            value,
            ts,
        }
    }

    #[test]
    fn aggregates_into_tumbling_windows() {
        let mut a = Aggregator::new(1000);
        for e in [
            ev("a", 1.0, 100),
            ev("a", 3.0, 900),
            ev("b", 5.0, 500),
            ev("a", 7.0, 1500),
        ] {
            assert!(a.ingest(e));
        }
        let mut out = Vec::new();
        a.drain_closed(999, &mut out);
        assert!(
            out.is_empty(),
            "window [0,1000) not closed until watermark >= 1000"
        );

        a.drain_closed(1000, &mut out);
        out.sort_by(|x, y| x.key.cmp(&y.key));
        assert_eq!(out.len(), 2);
        assert_eq!(
            (
                out[0].count,
                out[0].sum,
                out[0].min,
                out[0].max,
                out[0].mean
            ),
            (2, 4.0, 1.0, 3.0, 2.0)
        );
        assert_eq!((&*out[1].key, out[1].count), ("b", 1));
        assert!(!a.is_empty(), "window [1000,2000) still open");
    }

    #[test]
    fn drops_events_for_already_emitted_windows() {
        let mut a = Aggregator::new(1000);
        assert!(a.ingest(ev("a", 1.0, 100)));
        a.drain_closed(1000, &mut Vec::new());
        assert!(!a.ingest(ev("a", 1.0, 999)), "late event must be dropped");
        assert!(a.ingest(ev("a", 1.0, 1000)), "next window still open");
    }
}
