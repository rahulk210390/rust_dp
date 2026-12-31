//! Tracks which chunks are fully processed, so event time only advances
//! past data that has really reached the shards.
//!
//! Ingest numbers every chunk. Parsers work in parallel and finish out of
//! order, so the watermark follows the longest run of *consecutive* finished
//! chunks: if chunk 7 is stuck in a slow parser, finishing 8, 9 and 10 does
//! not move it. Idle parsers hold no chunk, so they never hold it back.
//!
//! The lock is taken once per chunk (thousands of events), never per event.

use crate::model::Format;
use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

/// A numbered piece of the input stream, holding whole lines (NDJSON) or
/// whole records (binary).
pub struct Chunk {
    pub seq: u64,
    pub format: Format,
    pub data: Bytes,
}

#[derive(Default)]
pub struct Progress {
    /// Number of chunks numbered so far (also the next number to hand out).
    issued: AtomicU64,
    /// All chunks with `seq < finished` have been delivered to the shards.
    finished: AtomicU64,
    /// Max event time over those chunks.
    event_time: AtomicU64,
    /// Finished chunks waiting for an earlier one: seq -> max event time.
    waiting: Mutex<BTreeMap<u64, u64>>,
}

impl Progress {
    /// Number a chunk. Every numbered chunk must be passed to `finish`,
    /// otherwise the watermark stops (only acceptable during shutdown).
    pub fn number(&self, format: Format, data: Bytes) -> Chunk {
        Chunk {
            seq: self.issued.fetch_add(1, SeqCst),
            format,
            data,
        }
    }

    /// Record that all events of chunk `seq` are in the shard queues.
    pub fn finish(&self, seq: u64, max_ts: u64) {
        let mut waiting = self.waiting.lock().unwrap();
        waiting.insert(seq, max_ts);
        let mut next = self.finished.load(SeqCst);
        let mut event_time = self.event_time.load(SeqCst);
        while let Some(ts) = waiting.remove(&next) {
            event_time = event_time.max(ts);
            next += 1;
        }
        self.event_time.store(event_time, SeqCst);
        self.finished.store(next, SeqCst);
    }

    /// Max event time of the fully delivered part of the stream.
    pub fn event_time(&self) -> u64 {
        self.event_time.load(SeqCst)
    }

    /// Chunks received but not yet covered by the watermark. Stays high if
    /// a parser is stuck.
    pub fn in_flight(&self) -> u64 {
        // `finished` first: it can never overtake a later read of `issued`.
        let finished = self.finished.load(SeqCst);
        self.issued.load(SeqCst) - finished
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_time_waits_for_earlier_chunks() {
        let p = Progress::default();
        for want in 0..4 {
            assert_eq!(p.number(Format::Ndjson, Bytes::new()).seq, want);
        }
        p.finish(0, 100);
        assert_eq!(p.event_time(), 100);
        p.finish(2, 900);
        p.finish(3, 800);
        assert_eq!((p.event_time(), p.in_flight()), (100, 3), "1 is missing");
        p.finish(1, 200);
        assert_eq!((p.event_time(), p.in_flight()), (900, 0));
    }
}
