//! Binary wire format, version 1 (spec §12.1). For trusted senders that can
//! send numeric key ids: fixed-size records need no text decoding at all.
//!
//! ```text
//! connection header (once): "RDPB" | version u16 = 1 | flags u16 = 0
//! then records, 24 bytes each, little-endian, no separators:
//!   key_id u64 | value f64 | ts u64 (epoch ms)
//! ```

use anyhow::{Result, bail};

pub const MAGIC: [u8; 4] = *b"RDPB";
pub const VERSION: u16 = 1;
pub const HEADER_LEN: usize = 8;
pub const RECORD_LEN: usize = 24;

/// The header a sender writes once, right after connecting.
pub fn header() -> [u8; HEADER_LEN] {
    let mut h = [0; HEADER_LEN];
    h[..4].copy_from_slice(&MAGIC);
    h[4..6].copy_from_slice(&VERSION.to_le_bytes());
    h
}

pub fn check_header(h: &[u8; HEADER_LEN]) -> Result<()> {
    let version = u16::from_le_bytes([h[4], h[5]]);
    let flags = u16::from_le_bytes([h[6], h[7]]);
    if h[..4] != MAGIC {
        bail!("bad magic {:?}", &h[..4]);
    }
    if version != VERSION {
        bail!("unsupported version {version}");
    }
    if flags != 0 {
        bail!("unsupported flags {flags:#x}");
    }
    Ok(())
}

pub fn encode(buf: &mut Vec<u8>, key_id: u64, value: f64, ts: u64) {
    buf.extend_from_slice(&key_id.to_le_bytes());
    buf.extend_from_slice(&value.to_le_bytes());
    buf.extend_from_slice(&ts.to_le_bytes());
}

/// Split one record into `(key_id, value, ts)`.
#[inline]
pub fn decode(rec: &[u8; RECORD_LEN]) -> (u64, f64, u64) {
    let word = |i: usize| u64::from_le_bytes(rec[i..i + 8].try_into().unwrap());
    (word(0), f64::from_bits(word(8)), word(16))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_and_record_round_trip() {
        assert!(check_header(&header()).is_ok());
        let mut bad = header();
        bad[4] = 2;
        assert!(check_header(&bad).is_err(), "version 2");
        let mut bad = header();
        bad[7] = 1;
        assert!(check_header(&bad).is_err(), "flags");
        assert!(
            check_header(b"{\"key\":\"").is_err(),
            "JSON on the binary port"
        );

        let mut buf = Vec::new();
        encode(&mut buf, 7, 1.5, 1_735_000_000_000);
        assert_eq!(buf.len(), RECORD_LEN);
        assert_eq!(
            decode(buf.as_slice().try_into().unwrap()),
            (7, 1.5, 1_735_000_000_000)
        );
    }
}
