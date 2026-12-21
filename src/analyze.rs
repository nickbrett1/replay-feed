//! Offline join of `producer.jsonl` and `consumer.jsonl` by sequence.
//!
//! Metric 4 is computed here, never in the consumer: the consumer does not
//! receive `target_ns` (that would leak the speed factor) and only writes
//! `seq, position, read_ns`. This command joins both artifacts offline.
//!
//! Both files are in `seq` order, so the join is a streaming two-pointer merge
//! with O(1) memory; distributions are accumulated in a bounded reservoir
//! (`DistBuilder`). Per-record trace files are capped by the producer/consumer
//! `--trace-records` default, and a size guard refuses oversized inputs unless
//! `--force` is passed.

use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::artifacts::{
    append_metrics_line, read_run_json, DistBuilder, CONSUMER_JSONL, DEFAULT_TRACE_RECORDS,
    PRODUCER_JSONL,
};

/// Default refusal threshold for the combined size of producer.jsonl +
/// consumer.jsonl. A default-capped trace pair is ~20 MB; anything over 2 GiB
/// is almost certainly an old unbounded run.
pub const DEFAULT_MAX_INPUT_BYTES: u64 = 2 * 1024 * 1024 * 1024;

const USAGE: &str = "\
replay-feed analyze --run-dir <dir> [options]

Joins <dir>/producer.jsonl and <dir>/consumer.jsonl by `seq` and appends a
`{\"record\":\"analysis\",...}` line to <dir>/metrics.jsonl. Reports metric 4
(read_ns - target_ns) and transport cost (read_ns - offer_return_ns).

  --run-dir <dir>            run artifact directory
  --max-input-bytes <bytes>  refuse larger combined inputs (default 2 GiB)
  --force                    bypass the input size guard
  --help
";

struct Args {
    run_dir: PathBuf,
    max_input_bytes: u64,
    force: bool,
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    if argv.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        std::process::exit(0);
    }
    let mut run_dir = None;
    let mut max_input_bytes = DEFAULT_MAX_INPUT_BYTES;
    let mut force = false;
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "--run-dir" => {
                i += 1;
                run_dir = argv.get(i).cloned();
            }
            "--max-input-bytes" => {
                i += 1;
                max_input_bytes = argv
                    .get(i)
                    .ok_or("--max-input-bytes needs a value")?
                    .parse()
                    .map_err(|_| "--max-input-bytes must be an integer")?;
            }
            "--force" => force = true,
            other => return Err(format!("unknown argument {other}")),
        }
        i += 1;
    }
    let run_dir = run_dir.ok_or("--run-dir is required")?;
    Ok(Args {
        run_dir: PathBuf::from(run_dir),
        max_input_bytes,
        force,
    })
}

#[derive(Copy, Clone, Debug)]
struct ProducerRec {
    target_ns: i64,
    offer_return_ns: i64,
}

#[derive(Copy, Clone, Debug)]
struct ConsumerRec {
    position: i64,
    read_ns: i64,
}

/// Streaming JSONL reader with line-numbered errors.
struct LineStream {
    path: PathBuf,
    reader: BufReader<File>,
    lineno: usize,
    buf: String,
}

impl LineStream {
    fn open(path: &Path) -> Result<Self, String> {
        let f = File::open(path).map_err(|e| format!("opening {}: {e}", path.display()))?;
        Ok(Self {
            path: path.to_path_buf(),
            reader: BufReader::new(f),
            lineno: 0,
            buf: String::new(),
        })
    }

    fn next_value(&mut self) -> Result<Option<Value>, String> {
        loop {
            self.buf.clear();
            let n = self
                .reader
                .read_line(&mut self.buf)
                .map_err(|e| format!("{}: {e}", self.path.display()))?;
            if n == 0 {
                return Ok(None);
            }
            self.lineno += 1;
            if self.buf.trim().is_empty() {
                continue;
            }
            let v: Value = serde_json::from_str(&self.buf)
                .map_err(|e| format!("{}:{}: bad JSON: {e}", self.path.display(), self.lineno))?;
            return Ok(Some(v));
        }
    }

    fn lineno(&self) -> usize {
        self.lineno
    }
}

struct ProducerStream {
    lines: LineStream,
    prev_seq: Option<u64>,
    total: u64,
}

impl ProducerStream {
    fn open(path: &Path) -> Result<Self, String> {
        Ok(Self {
            lines: LineStream::open(path)?,
            prev_seq: None,
            total: 0,
        })
    }

    fn next(&mut self) -> Result<Option<(u64, ProducerRec)>, String> {
        let Some(v) = self.lines.next_value()? else {
            return Ok(None);
        };
        let seq = v["seq"].as_u64().ok_or("producer line missing seq")?;
        if let Some(prev) = self.prev_seq {
            if seq == prev {
                return Err(format!(
                    "{}:{}: duplicate producer seq {seq}",
                    self.lines.path.display(),
                    self.lines.lineno()
                ));
            }
            if seq < prev {
                return Err(format!(
                    "{}:{}: producer seq went backwards: {seq} < {prev}",
                    self.lines.path.display(),
                    self.lines.lineno()
                ));
            }
        }
        self.prev_seq = Some(seq);
        let rec = ProducerRec {
            target_ns: v["target_ns"].as_i64().ok_or("missing target_ns")?,
            offer_return_ns: v["offer_return_ns"]
                .as_i64()
                .ok_or("missing offer_return_ns")?,
        };
        self.total += 1;
        Ok(Some((seq, rec)))
    }
}

struct ConsumerStream {
    lines: LineStream,
    prev_seq: Option<u64>,
    total: u64,
    duplicates: u64,
}

impl ConsumerStream {
    fn open(path: &Path) -> Result<Self, String> {
        Ok(Self {
            lines: LineStream::open(path)?,
            prev_seq: None,
            total: 0,
            duplicates: 0,
        })
    }

    /// Returns `(seq, rec)` for unique records in seq order; duplicate lines
    /// are counted and skipped so the two-pointer merge stays aligned.
    fn next(&mut self) -> Result<Option<(u64, ConsumerRec)>, String> {
        loop {
            let Some(v) = self.lines.next_value()? else {
                return Ok(None);
            };
            let seq = v["seq"].as_u64().ok_or("consumer line missing seq")?;
            self.total += 1;
            if let Some(prev) = self.prev_seq {
                if seq == prev {
                    self.duplicates += 1;
                    continue;
                }
                if seq < prev {
                    return Err(format!(
                        "{}:{}: consumer seq went backwards: {seq} < {prev}",
                        self.lines.path.display(),
                        self.lines.lineno()
                    ));
                }
            }
            self.prev_seq = Some(seq);
            let rec = ConsumerRec {
                position: v["position"].as_i64().ok_or("missing position")?,
                read_ns: v["read_ns"].as_i64().ok_or("missing read_ns")?,
            };
            return Ok(Some((seq, rec)));
        }
    }
}

fn total_input_bytes(run_dir: &Path) -> Result<u64, String> {
    let mut total = 0u64;
    for name in [PRODUCER_JSONL, CONSUMER_JSONL] {
        let p = run_dir.join(name);
        let meta = fs::metadata(&p).map_err(|e| format!("stat {}: {e}", p.display()))?;
        total = total.saturating_add(meta.len());
    }
    Ok(total)
}

/// Refuse to start an analysis whose combined trace inputs exceed `max_bytes`.
pub fn validate_inputs(run_dir: &Path, max_bytes: u64) -> Result<u64, String> {
    let total = total_input_bytes(run_dir)?;
    if total > max_bytes {
        return Err(format!(
            "analyze inputs total {} bytes (> {} byte limit); this looks like an \
             unbounded legacy trace. Re-run with capped traces or use `analyze --force`.",
            total, max_bytes
        ));
    }
    Ok(total)
}

pub fn run(argv: &[String]) -> i32 {
    match run_inner(argv) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {e}");
            2
        }
    }
}

fn run_inner(argv: &[String]) -> Result<i32, String> {
    let args = parse_args(argv)?;
    if !args.force {
        validate_inputs(&args.run_dir, args.max_input_bytes)?;
    }
    let r = compute_result(&args.run_dir)?;
    append_metrics_line(&args.run_dir, &r.summary)
        .map_err(|e| format!("appending metrics.jsonl: {e}"))?;

    r.e2e.print_line("metric4 e2e (read_ns - target_ns)");
    r.transport
        .print_line("transport (read_ns - offer_return_ns)");
    println!(
        "matched {}  produced {}  consumed {}  missing_in_producer {}  produced_not_consumed {}  dup_consumer {}",
        r.matched, r.produced, r.consumed, r.missing, r.produced_not_consumed, r.dup_consumer
    );
    println!(
        "{}",
        serde_json::to_string(&r.summary).unwrap_or_else(|_| "{}".to_string())
    );

    if r.produced_not_consumed == 0 && r.missing == 0 && r.dup_consumer == 0 {
        Ok(0)
    } else {
        Ok(1)
    }
}

pub(crate) struct AnalysisResult {
    pub(crate) summary: Value,
    e2e: crate::artifacts::Dist,
    transport: crate::artifacts::Dist,
    matched: u64,
    produced: u64,
    consumed: u64,
    missing: u64,
    produced_not_consumed: u64,
    dup_consumer: u64,
}

pub(crate) fn compute_result(run_dir: &Path) -> Result<AnalysisResult, String> {
    let mut producers = ProducerStream::open(&run_dir.join(PRODUCER_JSONL))?;
    let mut consumers = ConsumerStream::open(&run_dir.join(CONSUMER_JSONL))?;

    let mut e2e = DistBuilder::default();
    let mut transport = DistBuilder::default();
    let mut matched = 0u64;
    let mut missing = 0u64;
    let mut produced_not_consumed = 0u64;
    let mut position_regressions = 0u64;
    let mut prev_pos: Option<i64> = None;

    let mut p = producers.next()?;
    let mut c = consumers.next()?;

    let check_position = |prev_pos: &mut Option<i64>, regressions: &mut u64, pos: i64| {
        if let Some(prev) = *prev_pos {
            if pos < prev {
                *regressions += 1;
            }
        }
        *prev_pos = Some(pos);
    };

    loop {
        match (p.as_ref(), c.as_ref()) {
            (Some((ps, prec)), Some((cs, crec))) => {
                if ps == cs {
                    matched += 1;
                    e2e.push(crec.read_ns - prec.target_ns);
                    transport.push(crec.read_ns - prec.offer_return_ns);
                    check_position(&mut prev_pos, &mut position_regressions, crec.position);
                    p = producers.next()?;
                    c = consumers.next()?;
                } else if ps < cs {
                    produced_not_consumed += 1;
                    p = producers.next()?;
                } else {
                    missing += 1;
                    check_position(&mut prev_pos, &mut position_regressions, crec.position);
                    c = consumers.next()?;
                }
            }
            (Some(_), None) => {
                produced_not_consumed += 1;
                p = producers.next()?;
            }
            (None, Some((_, crec))) => {
                missing += 1;
                check_position(&mut prev_pos, &mut position_regressions, crec.position);
                c = consumers.next()?;
            }
            (None, None) => break,
        }
    }

    let produced = producers.total;
    let consumed = consumers.total;
    let dup_consumer = consumers.duplicates;

    let run_doc = read_run_json(run_dir);
    let trace = run_doc
        .as_ref()
        .and_then(|doc| doc.pointer("/params/trace_records").and_then(Value::as_u64))
        .unwrap_or(DEFAULT_TRACE_RECORDS);
    let total_records = run_doc
        .as_ref()
        .and_then(|doc| doc.get("records").and_then(Value::as_u64));
    let trace_sampled =
        trace != 0 && total_records.map_or(produced >= trace, |total| total > produced);

    let e2e_dist = e2e.finish();
    let transport_dist = transport.finish();

    let summary = serde_json::json!({
        "record": "analysis",
        "seqs_produced": produced,
        "seqs_consumed": consumed,
        "matched": matched,
        "missing_in_producer": missing,
        "produced_not_consumed": produced_not_consumed,
        "duplicate_consumer_seqs": dup_consumer,
        "consumer_position_regressions": position_regressions,
        "e2e_latency_ns": e2e_dist.to_json(),
        "transport_cost_ns": transport_dist.to_json(),
        "trace_records_limit": trace,
        "trace_sampled": trace_sampled,
    });
    Ok(AnalysisResult {
        summary,
        e2e: e2e_dist,
        transport: transport_dist,
        matched,
        produced,
        consumed,
        missing,
        produced_not_consumed,
        dup_consumer,
    })
}

/// Read the last `record: analysis` line from metrics.jsonl if present.
pub fn read_existing_analysis(run_dir: &std::path::Path) -> Option<Value> {
    let f = File::open(run_dir.join(crate::artifacts::METRICS_JSONL)).ok()?;
    let mut last = None;
    for line in BufReader::new(f).lines() {
        let line = line.ok()?;
        if line.trim().is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if v.get("record").and_then(Value::as_str) == Some("analysis") {
            last = Some(v);
        }
    }
    last
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write_fixture(dir: &Path, producer: &str, consumer: &str) {
        fs::create_dir_all(dir).unwrap();
        let mut f = File::create(dir.join(PRODUCER_JSONL)).unwrap();
        f.write_all(producer.as_bytes()).unwrap();
        let mut f = File::create(dir.join(CONSUMER_JSONL)).unwrap();
        f.write_all(consumer.as_bytes()).unwrap();
    }

    #[test]
    fn streaming_join_matches_records_and_detects_gaps_and_duplicates() {
        let dir = std::env::temp_dir().join(format!(
            "replay-feed-analyze-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let producer = concat!(
            "{\"seq\":0,\"target_ns\":100,\"offer_return_ns\":110}\n",
            "{\"seq\":1,\"target_ns\":200,\"offer_return_ns\":210}\n",
            "{\"seq\":2,\"target_ns\":300,\"offer_return_ns\":310}\n",
        );
        // dupe seq 0, missing producer seq for consumer seq 9, producer seq 2 unconsumed
        let consumer = concat!(
            "{\"seq\":0,\"position\":10,\"read_ns\":120}\n",
            "{\"seq\":0,\"position\":11,\"read_ns\":121}\n",
            "{\"seq\":1,\"position\":9,\"read_ns\":230}\n",
            "{\"seq\":9,\"position\":12,\"read_ns\":900}\n",
        );
        write_fixture(&dir, producer, consumer);
        let r = compute_result(&dir).expect("analyze");
        assert_eq!(r.produced, 3);
        assert_eq!(r.consumed, 4);
        assert_eq!(r.matched, 2);
        assert_eq!(r.missing, 1);
        assert_eq!(r.produced_not_consumed, 1);
        assert_eq!(r.dup_consumer, 1);
        assert_eq!(r.summary["consumer_position_regressions"].as_u64(), Some(1));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn validate_inputs_refuses_oversized_trace() {
        let dir = std::env::temp_dir().join(format!(
            "replay-feed-analyze-size-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        write_fixture(
            &dir,
            "{\"seq\":0,\"target_ns\":1,\"offer_return_ns\":2}\n",
            "{\"seq\":0,\"position\":1,\"read_ns\":3}\n",
        );
        let err = validate_inputs(&dir, 1).unwrap_err();
        assert!(err.contains("limit"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }
}
