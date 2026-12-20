//! DBN `.dbn.zst` walker (build step §9.2).
//!
//! This is the only module that knows the file format. The pacer receives
//! already-decoded records and never parses DBN. Records are yielded in file
//! order, which is `ts_recv` order for the archive. `ts_event` is the exchange
//! timestamp and is *not* guaranteed monotonic in a `ts_recv`-sorted file (two
//! instruments' events can interleave with tiny inversions), so only `ts_recv`
//! is checked here; pacing handles non-monotonic `ts_event` by clamping.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;

use dbn::decode::{DbnMetadata, DecodeRecord, DynDecoder};
use dbn::{MboMsg, Schema, VersionUpgradePolicy};

/// One decoded record, ready for pacing/publishing.
///
/// `payload` is the bare DBN record bytes, unchanged (no envelope). For schema
/// `mbo` this is the 56-byte `MboMsg` layout produced by the `dbn` crate's
/// current record version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalkRecord {
    pub seq: u64,
    pub ts_event_ns: u64,
    pub ts_recv_ns: u64,
    pub payload: Vec<u8>,
}

/// Streaming walker over one `.dbn.zst` (or uncompressed `.dbn`) file.
pub struct Walker {
    decoder: DynDecoder<'static, BufReader<File>>,
    path: String,
    next_seq: u64,
    last_ts_recv: Option<u64>,
}

impl Walker {
    /// Open a DBN file, inferring encoding/compression. Only schema `mbo` is
    /// accepted for v1; anything else is a caller/configuration error.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let decoder = DynDecoder::from_file(path, VersionUpgradePolicy::AsIs)
            .map_err(|e| format!("opening {}: {e}", path.display()))?;
        let Some(schema) = decoder.metadata().schema else {
            return Err(format!("{}: DBN header has no schema", path.display()));
        };
        if schema != Schema::Mbo {
            return Err(format!(
                "{}: schema {schema} is not mbo (v1 only walks mbo)",
                path.display()
            ));
        }
        Ok(Self {
            decoder,
            path: path.display().to_string(),
            next_seq: 0,
            last_ts_recv: None,
        })
    }

    /// Decode the next record, or `Ok(None)` at EOF.
    pub fn next_record(&mut self) -> Result<Option<WalkRecord>, String> {
        let Some(rec) = self
            .decoder
            .decode_record::<MboMsg>()
            .map_err(|e| format!("{}: decode error: {e}", self.path))?
        else {
            return Ok(None);
        };

        let ts_event_ns = rec.hd.ts_event;
        let ts_recv_ns = rec.ts_recv;
        if let Some(prev) = self.last_ts_recv {
            if ts_recv_ns < prev {
                return Err(format!(
                    "{}: records are not in ts_recv order at seq {}: {} < {}",
                    self.path, self.next_seq, ts_recv_ns, prev
                ));
            }
        }
        self.last_ts_recv = Some(ts_recv_ns);
        let payload = rec.as_ref().to_vec();
        let seq = self.next_seq;
        self.next_seq += 1;
        Ok(Some(WalkRecord {
            seq,
            ts_event_ns,
            ts_recv_ns,
            payload,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn walker_reads_real_file_in_ts_recv_order() {
        let path = "/tmp/real-archive/raw/XNAS-20260807-RACSR4FYD8/xnas-itch-20230914.mbo.dbn.zst";
        if !Path::new(path).exists() {
            return;
        }
        let mut w = Walker::open(path).expect("open");
        let mut n = 0u64;
        let mut prev_recv = 0u64;
        let mut first_recv = None;
        let mut last_recv = 0u64;
        while let Some(rec) = w.next_record().expect("decode") {
            assert_eq!(rec.seq, n);
            if n > 0 {
                assert!(rec.ts_recv_ns >= prev_recv);
            } else {
                first_recv = Some(rec.ts_recv_ns);
            }
            assert_eq!(rec.payload.len(), std::mem::size_of::<MboMsg>());
            prev_recv = rec.ts_recv_ns;
            last_recv = rec.ts_recv_ns;
            n += 1;
        }
        assert_eq!(n, 19_764, "test file has 19,764 MBO records");
        assert!(first_recv.unwrap() <= last_recv);
    }

    #[test]
    fn walker_rejects_missing_file() {
        let err = match Walker::open("/tmp/definitely-no-such.dbn.zst") {
            Err(e) => e,
            Ok(_) => panic!("missing file must not open"),
        };
        assert!(err.contains("opening"), "{err}");
    }
}
