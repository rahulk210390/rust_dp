//! Data model shared by every pipeline stage.

use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Wire format: one JSON object per line (NDJSON), e.g.
/// `{"key":"sensor-42","value":12.5,"ts":1734160000000}`
///
/// `Cow<'a, str>` borrows the key straight out of the network buffer
/// (zero-copy) and only allocates if the JSON string contains escapes.
#[derive(Debug, Deserialize)]
pub struct RawEvent<'a> {
    #[serde(borrow)]
    pub key: Cow<'a, str>,
    pub value: f64,
    /// Event time, Unix epoch milliseconds.
    pub ts: u64,
}

/// Owned, validated event routed to an aggregation shard.
#[derive(Debug, Clone)]
pub struct Event {
    pub key: Box<str>,
    pub value: f64,
    pub ts: u64,
}

/// Running statistics for one key inside one window. `Copy` + 32 bytes:
/// updates touch a single cache line.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Stats {
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

impl Stats {
    #[inline]
    pub fn new(v: f64) -> Self {
        Self {
            count: 1,
            sum: v,
            min: v,
            max: v,
        }
    }

    #[inline]
    pub fn update(&mut self, v: f64) {
        self.count += 1;
        self.sum += v;
        self.min = self.min.min(v);
        self.max = self.max.max(v);
    }
}

/// One closed tumbling window for one key: the pipeline's output record.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct WindowResult {
    pub key: Box<str>,
    pub window_start: u64,
    pub window_end: u64,
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub mean: f64,
}

impl WindowResult {
    pub fn new(key: Box<str>, window_start: u64, window_ms: u64, s: Stats) -> Self {
        Self {
            key,
            window_start,
            window_end: window_start + window_ms,
            count: s.count,
            sum: s.sum,
            min: s.min,
            max: s.max,
            mean: s.sum / s.count as f64,
        }
    }
}
