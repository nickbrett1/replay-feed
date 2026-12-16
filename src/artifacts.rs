//! Run artifact helpers: atomic `run.json`, append-only `metrics.jsonl`, and
//! exact percentile summaries for the producer/consumer JSONL streams.

use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;

use serde_json::Value;

pub const RUN_JSON: &str = "run.json";
pub const METRICS_JSONL: &str = "metrics.jsonl";
pub const PRODUCER_JSONL: &str = "producer.jsonl";
pub const CONSUMER_JSONL: &str = "consumer.jsonl";

/// Write a JSON document atomically (temp file then rename), so a watchtower
/// kill can never leave a half-written `run.json`.
pub fn write_json_atomic(dir: &Path, name: &str, value: &Value) -> io::Result<()> {
    let tmp = dir.join(format!(".{name}.tmp"));
    let final_path = dir.join(name);
    let text = serde_json::to_string_pretty(value)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    fs::write(&tmp, format!("{text}\n"))?;
    fs::rename(&tmp, &final_path)
}

pub fn read_run_json(dir: &Path) -> Option<Value> {
    let text = fs::read_to_string(dir.join(RUN_JSON)).ok()?;
    serde_json::from_str(&text).ok()
}

pub fn read_run_status(dir: &Path) -> Option<String> {
    read_run_json(dir)?
        .get("status")?
        .as_str()
        .map(ToOwned::to_owned)
}

/// Append one JSON line to `metrics.jsonl` and flush immediately so a killed
/// run still leaves the last progress line on disk.
pub fn append_metrics_line(dir: &Path, value: &Value) -> io::Result<()> {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(METRICS_JSONL))?;
    let line =
        serde_json::to_string(value).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    writeln!(f, "{line}")?;
    f.flush()
}

pub fn count_lines(path: &Path) -> io::Result<u64> {
    let f = fs::File::open(path)?;
    let mut n = 0u64;
    for line in BufReader::new(f).lines() {
        if !line?.trim().is_empty() {
            n += 1;
        }
    }
    Ok(n)
}

/// Exact percentile (nearest-rank) over an unsorted sample. Used for the
/// small v1 files where keeping every lag is fine.
pub fn percentile(sorted: &[i64], p: f64) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

#[derive(Clone, Debug, Default)]
pub struct Dist {
    pub count: u64,
    pub min_ns: i64,
    pub p50_ns: i64,
    pub p99_ns: i64,
    pub p999_ns: i64,
    pub max_ns: i64,
}

impl Dist {
    pub fn from_samples(samples: &[i64]) -> Self {
        if samples.is_empty() {
            return Self::default();
        }
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();
        Self {
            count: samples.len() as u64,
            min_ns: sorted[0],
            p50_ns: percentile(&sorted, 50.0),
            p99_ns: percentile(&sorted, 99.0),
            p999_ns: percentile(&sorted, 99.9),
            max_ns: *sorted.last().unwrap_or(&0),
        }
    }

    pub fn to_json(&self) -> Value {
        serde_json::json!({
            "count": self.count,
            "min_ns": self.min_ns,
            "p50_ns": self.p50_ns,
            "p99_ns": self.p99_ns,
            "p999_ns": self.p999_ns,
            "max_ns": self.max_ns,
            "min_us": self.min_ns as f64 / 1000.0,
            "p50_us": self.p50_ns as f64 / 1000.0,
            "p99_us": self.p99_ns as f64 / 1000.0,
            "p999_us": self.p999_ns as f64 / 1000.0,
            "max_us": self.max_ns as f64 / 1000.0,
        })
    }

    pub fn print_line(&self, label: &str) {
        println!(
            "{label}: n={} p50={:.3}us p99={:.3}us p999={:.3}us max={:.3}us",
            self.count,
            self.p50_ns as f64 / 1000.0,
            self.p99_ns as f64 / 1000.0,
            self.p999_ns as f64 / 1000.0,
            self.max_ns as f64 / 1000.0,
        );
    }
}

/// Read `/proc/self/status`'s `Cpus_allowed_list` and the current CPU, for the
/// run artifact's affinity record.
pub fn process_context() -> Value {
    let status = fs::read_to_string("/proc/self/status").unwrap_or_default();
    let cpuset = status
        .lines()
        .find(|l| l.starts_with("Cpus_allowed_list:"))
        .map(|l| {
            l.trim_start_matches("Cpus_allowed_list:")
                .trim()
                .to_string()
        })
        .unwrap_or_default();
    let cpu = fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| s.rsplit(')').next().map(ToOwned::to_owned))
        .and_then(|rest| {
            rest.split_whitespace()
                .nth(36)
                .and_then(|v| v.parse::<i64>().ok())
        });
    let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    let hostname = fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    serde_json::json!({
        "pid": std::process::id(),
        "cpuset": cpuset,
        "last_cpu": cpu,
        "kernel": kernel,
        "hostname": hostname,
        "aarch64": cfg!(target_arch = "aarch64"),
    })
}
