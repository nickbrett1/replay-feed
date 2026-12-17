//! Offline join of `producer.jsonl` and `consumer.jsonl` by sequence.
//!
//! Metric 4 is computed here, never in the consumer: the consumer does not
//! receive `target_ns` (that would leak the speed factor) and only writes
//! `seq, position, read_ns`. This command joins both artifacts offline.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::artifacts::{append_metrics_line, Dist, CONSUMER_JSONL, PRODUCER_JSONL};

const USAGE: &str = "\
replay-feed analyze --run-dir <dir>

Joins <dir>/producer.jsonl and <dir>/consumer.jsonl by `seq` and appends a
`{\"record\":\"analysis\",...}` line to <dir>/metrics.jsonl. Reports metric 4
(read_ns - target_ns) and transport cost (read_ns - offer_return_ns).
";

struct Args {
    run_dir: PathBuf,
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    if argv.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        std::process::exit(0);
    }
    let mut run_dir = None;
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "--run-dir" => {
                i += 1;
                run_dir = argv.get(i).cloned();
            }
            other => return Err(format!("unknown argument {other}")),
        }
        i += 1;
    }
    let run_dir = run_dir.ok_or("--run-dir is required")?;
    Ok(Args {
        run_dir: PathBuf::from(run_dir),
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

fn read_producer(path: &PathBuf) -> Result<BTreeMap<u64, ProducerRec>, String> {
    let f = File::open(path).map_err(|e| format!("opening {}: {e}", path.display()))?;
    let mut map = BTreeMap::new();
    let mut duplicates = 0u64;
    for (lineno, line) in BufReader::new(f).lines().enumerate() {
        let line = line.map_err(|e| format!("{}: {e}", path.display()))?;
        if line.trim().is_empty() {
            continue;
        }
        let v: Value = serde_json::from_str(&line)
            .map_err(|e| format!("{}:{}: bad JSON: {e}", path.display(), lineno + 1))?;
        let seq = v["seq"].as_u64().ok_or("producer line missing seq")?;
        let rec = ProducerRec {
            target_ns: v["target_ns"].as_i64().ok_or("missing target_ns")?,
            offer_return_ns: v["offer_return_ns"]
                .as_i64()
                .ok_or("missing offer_return_ns")?,
        };
        if map.insert(seq, rec).is_some() {
            duplicates += 1;
        }
    }
    if duplicates > 0 {
        return Err(format!("producer.jsonl has {duplicates} duplicate seq(s)"));
    }
    Ok(map)
}

fn read_consumer(path: &PathBuf) -> Result<(Vec<(u64, ConsumerRec)>, u64), String> {
    let f = File::open(path).map_err(|e| format!("opening {}: {e}", path.display()))?;
    let mut out = Vec::new();
    let mut duplicates = 0u64;
    let mut seen = std::collections::BTreeSet::new();
    for (lineno, line) in BufReader::new(f).lines().enumerate() {
        let line = line.map_err(|e| format!("{}: {e}", path.display()))?;
        if line.trim().is_empty() {
            continue;
        }
        let v: Value = serde_json::from_str(&line)
            .map_err(|e| format!("{}:{}: bad JSON: {e}", path.display(), lineno + 1))?;
        let seq = v["seq"].as_u64().ok_or("consumer line missing seq")?;
        if !seen.insert(seq) {
            duplicates += 1;
        }
        let rec = ConsumerRec {
            position: v["position"].as_i64().ok_or("missing position")?,
            read_ns: v["read_ns"].as_i64().ok_or("missing read_ns")?,
        };
        out.push((seq, rec));
    }
    Ok((out, duplicates))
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

struct AnalysisResult {
    summary: Value,
    e2e: Dist,
    transport: Dist,
    matched: u64,
    produced: usize,
    consumed: usize,
    missing: usize,
    produced_not_consumed: usize,
    dup_consumer: u64,
}

fn compute_result(run_dir: &Path) -> Result<AnalysisResult, String> {
    let producers = read_producer(&run_dir.join(PRODUCER_JSONL))?;
    let (consumers, dup_consumer) = read_consumer(&run_dir.join(CONSUMER_JSONL))?;

    let mut e2e = Vec::with_capacity(consumers.len());
    let mut transport = Vec::with_capacity(consumers.len());
    let mut matched = 0u64;
    let mut missing = Vec::new();
    let mut consumer_seen = std::collections::BTreeSet::new();
    let mut position_regressions = 0u64;
    let mut prev_pos: Option<i64> = None;

    for (seq, rec) in &consumers {
        consumer_seen.insert(*seq);
        if let Some(pos) = prev_pos {
            if rec.position < pos {
                position_regressions += 1;
            }
        }
        prev_pos = Some(rec.position);
        match producers.get(seq) {
            Some(p) => {
                matched += 1;
                e2e.push(rec.read_ns - p.target_ns);
                transport.push(rec.read_ns - p.offer_return_ns);
            }
            None => missing.push(*seq),
        }
    }
    let produced_not_consumed: Vec<u64> = producers
        .keys()
        .copied()
        .filter(|s| !consumer_seen.contains(s))
        .collect();

    let e2e_dist = Dist::from_samples(&e2e);
    let transport_dist = Dist::from_samples(&transport);

    let summary = serde_json::json!({
        "record": "analysis",
        "seqs_produced": producers.len(),
        "seqs_consumed": consumers.len(),
        "matched": matched,
        "missing_in_producer": missing.len(),
        "produced_not_consumed": produced_not_consumed.len(),
        "duplicate_consumer_seqs": dup_consumer,
        "consumer_position_regressions": position_regressions,
        "e2e_latency_ns": e2e_dist.to_json(),
        "transport_cost_ns": transport_dist.to_json(),
    });
    Ok(AnalysisResult {
        summary,
        e2e: e2e_dist,
        transport: transport_dist,
        matched,
        produced: producers.len(),
        consumed: consumers.len(),
        missing: missing.len(),
        produced_not_consumed: produced_not_consumed.len(),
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

/// Console entry point: return the analysis record for a finished run,
/// computing and appending it once if `metrics.jsonl` does not have it yet.
pub fn ensure_analysis(run_dir: &std::path::Path) -> Result<Value, String> {
    if let Some(v) = read_existing_analysis(run_dir) {
        return Ok(v);
    }
    let dir = run_dir.to_path_buf();
    let r = compute_result(&dir)?;
    append_metrics_line(&dir, &r.summary).map_err(|e| format!("appending metrics.jsonl: {e}"))?;
    Ok(r.summary)
}
