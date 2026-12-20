//! Stage 2: parse + validate + partition (dedicated OS threads).
//!
//! JSON decoding is CPU-bound, so it runs on plain threads rather than the
//! async runtime (it would otherwise starve network I/O). Workers compete
//! for chunks on an MPMC channel (automatic load balancing), split lines with
//! SIMD `memchr`, decode with zero-copy borrows, and route each event to an
//! aggregation shard by key hash. Events are sent to shards in *batches*:
//! one channel operation per chunk per shard, not per event.

use crate::metrics::{METRICS, Metrics};
use crate::model::{Event, RawEvent};
use crate::progress::{Chunk, Progress};
use std::sync::Arc;
use std::thread::JoinHandle;

/// Fixed seeds: every worker must route a given key to the *same* shard.
pub fn router() -> ahash::RandomState {
    ahash::RandomState::with_seeds(0x5eed_0001, 0x5eed_0002, 0x5eed_0003, 0x5eed_0004)
}

pub fn spawn_parsers(
    n: usize,
    rx: flume::Receiver<Chunk>,
    shard_txs: Vec<flume::Sender<Vec<Event>>>,
    progress: Arc<Progress>,
) -> Vec<JoinHandle<()>> {
    (0..n)
        .map(|i| {
            let (rx, txs, progress) = (rx.clone(), shard_txs.clone(), progress.clone());
            std::thread::Builder::new()
                .name(format!("parse-{i}"))
                .spawn(move || parse_worker(rx, txs, progress))
                .expect("spawn parser thread")
        })
        .collect()
}

fn parse_worker(
    rx: flume::Receiver<Chunk>,
    shard_txs: Vec<flume::Sender<Vec<Event>>>,
    progress: Arc<Progress>,
) {
    let hasher = router();
    let mut batches: Vec<Vec<Event>> = (0..shard_txs.len())
        .map(|_| Vec::with_capacity(1024))
        .collect();

    // Ends when every ingest sender is dropped and the channel is drained.
    while let Ok(Chunk { seq, data }) = rx.recv() {
        Metrics::add(&METRICS.chunks_in, 1);
        #[cfg(debug_assertions)]
        test_stall(&data);
        let r = parse_chunk(&data, &hasher, &mut batches, ts_ceiling());
        Metrics::add(&METRICS.events_ok, r.ok);
        Metrics::add(&METRICS.events_bad, r.bad);

        for (tx, batch) in shard_txs.iter().zip(batches.iter_mut()) {
            if !batch.is_empty() {
                let cap = batch.capacity();
                if tx
                    .send(std::mem::replace(batch, Vec::with_capacity(cap)))
                    .is_err()
                {
                    return;
                }
            }
        }
        // Only now may the watermark move past this chunk: its events are
        // already in the shard queues.
        progress.finish(seq, r.max_ts);
    }
}

/// Fault injection for `tests/pipeline.rs`; compiled out of release builds.
/// Sleeps before parsing any chunk that contains the key `stall-parser`.
#[cfg(debug_assertions)]
fn test_stall(chunk: &[u8]) {
    if let Ok(ms) = std::env::var("RUST_DP_TEST_STALL_MS")
        && memchr::memmem::find(chunk, b"\"stall-parser\"").is_some()
    {
        std::thread::sleep(std::time::Duration::from_millis(ms.parse().unwrap_or(0)));
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct ParseResult {
    pub ok: u64,
    pub bad: u64,
    pub max_ts: u64,
}

/// Events stamped more than this far in the future are rejected: one bad
/// client clock must not advance the watermark and close every window early.
const MAX_FUTURE_SKEW_MS: u64 = 60_000;

fn ts_ceiling() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    now + MAX_FUTURE_SKEW_MS
}

/// Parse every newline-delimited record in `chunk`, appending valid events
/// to `batches[shard]`.
pub fn parse_chunk(
    chunk: &[u8],
    hasher: &ahash::RandomState,
    batches: &mut [Vec<Event>],
    ts_ceiling: u64,
) -> ParseResult {
    let shards = batches.len() as u64;
    let mut r = ParseResult::default();
    let mut start = 0;
    let ends = memchr::memchr_iter(b'\n', chunk).chain(std::iter::once(chunk.len()));
    for end in ends {
        let mut line = &chunk[start..end];
        start = end + 1;
        if let [rest @ .., b'\r'] = line {
            line = rest; // tolerate CRLF (Windows clients)
        }
        if line.is_empty() {
            continue;
        }
        match serde_json::from_slice::<RawEvent>(line) {
            Ok(ev) if ev.value.is_finite() && !ev.key.is_empty() && ev.ts <= ts_ceiling => {
                let shard = (hasher.hash_one(&*ev.key) % shards) as usize;
                r.max_ts = r.max_ts.max(ev.ts);
                batches[shard].push(Event {
                    key: ev.key.into(),
                    value: ev.value,
                    ts: ev.ts,
                });
                r.ok += 1;
            }
            _ => r.bad += 1,
        }
    }
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(input: &str, shards: usize) -> (ParseResult, Vec<Vec<Event>>) {
        let mut b = vec![Vec::new(); shards];
        let r = parse_chunk(input.as_bytes(), &router(), &mut b, 1_000);
        (r, b)
    }

    #[test]
    fn parses_valid_lines_and_counts_bad_ones() {
        let input = "{\"key\":\"a\",\"value\":1.5,\"ts\":10}\r\n\
                     not json\n\
                     {\"key\":\"b\",\"value\":2,\"ts\":30}\n\
                     \n\
                     {\"key\":\"c\",\"value\":3}\n\
                     {\"key\":\"future\",\"value\":1,\"ts\":5000}\n\
                     {\"key\":\"d\\\"q\",\"value\":4,\"ts\":20}";
        let (r, b) = run(input, 1);
        assert_eq!(
            r,
            ParseResult {
                ok: 3,
                bad: 3,
                max_ts: 30
            }
        );
        let keys: Vec<_> = b[0].iter().map(|e| &*e.key).collect();
        assert_eq!(keys, ["a", "b", "d\"q"]);
    }

    #[test]
    fn same_key_always_routes_to_same_shard() {
        let line = "{\"key\":\"sensor-7\",\"value\":1,\"ts\":1}\n";
        let (_, b1) = run(&line.repeat(5), 8);
        let used: Vec<_> = b1
            .iter()
            .enumerate()
            .filter(|(_, v)| !v.is_empty())
            .collect();
        assert_eq!(used.len(), 1);
        assert_eq!(used[0].1.len(), 5);
    }
}
