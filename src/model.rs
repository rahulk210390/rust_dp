//! Data model shared by every pipeline stage.

use serde::Deserialize;
use serde::ser::{Serialize, SerializeStruct, Serializer};
use std::borrow::Cow;

/// Which wire format a chunk of input bytes is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// One JSON object per line (port `--listen`).
    Ndjson,
    /// Fixed 24-byte records, see `binary.rs` (port `--listen-bin`).
    Binary,
}

/// An event key. Numeric ids (binary port) hash and compare as integers,
/// with no allocation. Ids and names never match each other: id `7` and the
/// name `"7"` are different keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Key {
    Id(u64),
    Name(Box<str>),
}

impl From<&str> for Key {
    fn from(s: &str) -> Self {
        Key::Name(s.into())
    }
}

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
    pub key: Key,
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
/// Serialized with `"key"` for name keys and `"key_id"` for id keys.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowResult {
    pub key: Key,
    pub window_start: u64,
    pub window_end: u64,
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub mean: f64,
}

impl WindowResult {
    pub fn new(key: Key, window_start: u64, window_ms: u64, s: Stats) -> Self {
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

impl Serialize for WindowResult {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("WindowResult", 8)?;
        match &self.key {
            Key::Name(name) => st.serialize_field("key", name)?,
            Key::Id(id) => st.serialize_field("key_id", id)?,
        }
        st.serialize_field("window_start", &self.window_start)?;
        st.serialize_field("window_end", &self.window_end)?;
        st.serialize_field("count", &self.count)?;
        st.serialize_field("sum", &self.sum)?;
        st.serialize_field("min", &self.min)?;
        st.serialize_field("max", &self.max)?;
        st.serialize_field("mean", &self.mean)?;
        st.end()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_uses_key_or_key_id() {
        let s = Stats::new(2.0);
        let json = |k| serde_json::to_string(&WindowResult::new(k, 1000, 1000, s)).unwrap();
        assert_eq!(
            json(Key::from("a")),
            r#"{"key":"a","window_start":1000,"window_end":2000,"count":1,"sum":2.0,"min":2.0,"max":2.0,"mean":2.0}"#
        );
        assert!(json(Key::Id(7)).starts_with(r#"{"key_id":7,"window_start":1000,"#));
    }
}
