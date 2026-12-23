//! Producer: walker → pacer → Aeron publisher (build steps §9.2–§9.5, §9.7).
//!
//! Shape A (§8.0): the pacer calls `AeronPublication::offer` directly; there is
//! no `Publish` trait or fake-publisher seam in v1. The producer launches the
//! embedded Aeron media driver in a stable directory; the consumer process
//! attaches to the same directory.

use std::ffi::CString;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusteron_client::*;
use rusteron_media_driver::{AeronDriver, AeronDriverContext};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::artifacts::{
    append_metrics_line, process_context, write_json_atomic, DistBuilder, CONSUMER_PROGRESS_JSON,
    DEFAULT_TRACE_RECORDS, PRODUCER_JSONL, RUN_JSON,
};
use crate::pacer::{get_timer_slack_ns, set_timer_slack_ns, Clock, Pacer, Speed, SystemClock};
use crate::walker::Walker;

const SIGTERM: i32 = 15;

extern "C" {
    fn signal(sig: i32, handler: extern "C" fn(i32)) -> usize;
}

static TERM: AtomicBool = AtomicBool::new(false);

extern "C" fn on_term(_sig: i32) {
    TERM.store(true, Ordering::SeqCst);
}

const USAGE: &str = "\
replay-feed producer --file <path> --run-dir <dir> [options]

  --file <path>                 .dbn.zst file (schema mbo)
  --run-dir <dir>               artifact directory (run.json, metrics.jsonl, producer.jsonl)
  --speed <factor|inf>          default 1 (realtime); inf = unpaced
  --timestamp ts_recv|ts_event  pacing timestamp, default ts_recv
  --channel <uri>               default aeron:ipc
  --stream-id <id>              default 1001
  --aeron-dir <dir>             default /dev/shm/aeron-replay-feed
  --timer-slack-ns <ns>         default 1000
  --max-drift-ms <ms>           drift growth that fails the run, default 100
  --start-time <UTC time>       include records with ts_recv >= this time
                                (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS[.frac]Z)
  --end-time <UTC time>         stop after the last record with ts_recv <= this time
  --start-seq <n>               skip first n file records (default 0)
  --max-records <n>             emit at most n records (default all)
  --trace-records <n>           cap producer.jsonl lines; 0 = unlimited
                                (default 100000)
  --exit-grace-ms <ms>          wait after complete so consumer can idle-exit, default 1500
  --image-digest <digest>       container image digest recorded in run.json (console)
  --consumer-cpuset <cpuset>    consumer cpuset recorded in run.json (console)
  --help

Two-process run: start this process, then `replay-feed consumer --run-dir <dir>`
(in the same container, pinned to the other core). The producer waits for the
Aeron subscriber before pacing the first record.
";

/// Minimum wall time between `progress` lines appended to metrics.jsonl.
const PROGRESS_INTERVAL_NS: i64 = 1_000_000_000;

fn progress_due(now_ns: i64, last_ns: i64, interval_ns: i64) -> bool {
    now_ns.saturating_sub(last_ns) >= interval_ns
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum TimestampField {
    TsEvent,
    TsRecv,
}

impl TimestampField {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "ts_event" => Ok(Self::TsEvent),
            "ts_recv" => Ok(Self::TsRecv),
            other => Err(format!(
                "invalid --timestamp '{other}' (expected ts_event or ts_recv)"
            )),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::TsEvent => "ts_event",
            Self::TsRecv => "ts_recv",
        }
    }

    fn of(self, ts_event_ns: u64, ts_recv_ns: u64) -> u64 {
        match self {
            Self::TsEvent => ts_event_ns,
            Self::TsRecv => ts_recv_ns,
        }
    }
}

struct Args {
    file: PathBuf,
    run_dir: PathBuf,
    speed: Speed,
    timestamp: TimestampField,
    channel: String,
    stream_id: i32,
    aeron_dir: String,
    timer_slack_ns: u64,
    max_drift_ms: f64,
    start_seq: u64,
    start_time: Option<String>,
    start_time_ns: Option<u64>,
    end_time: Option<String>,
    end_time_ns: Option<u64>,
    max_records: Option<u64>,
    trace_records: u64,
    exit_grace_ms: u64,
    connected_timeout_ms: u64,
    flush_every: u64,
    image_digest: Option<String>,
    consumer_cpuset: Option<String>,
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    if argv.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        std::process::exit(0);
    }
    let mut file = None;
    let mut run_dir = None;
    let mut speed = Speed::Realtime(1.0);
    let mut timestamp = TimestampField::TsRecv;
    let mut channel = "aeron:ipc".to_string();
    let mut stream_id = 1001i32;
    let mut aeron_dir = "/dev/shm/aeron-replay-feed".to_string();
    let mut timer_slack_ns = 1000u64;
    let mut max_drift_ms = 100.0f64;
    let mut start_seq = 0u64;
    let mut start_time = None;
    let mut end_time = None;
    let mut max_records = None;
    let mut trace_records = DEFAULT_TRACE_RECORDS;
    let mut exit_grace_ms = 1500u64;
    let mut connected_timeout_ms = 20_000u64;
    let mut flush_every = 1000u64;
    let mut image_digest = None;
    let mut consumer_cpuset = None;

    let mut i = 0;
    while i < argv.len() {
        let key = argv[i].clone();
        let val = |i: &mut usize| -> Result<String, String> {
            *i += 1;
            argv.get(*i)
                .cloned()
                .ok_or_else(|| format!("{key} needs a value"))
        };
        match key.as_str() {
            "--file" => file = Some(PathBuf::from(val(&mut i)?)),
            "--run-dir" => run_dir = Some(PathBuf::from(val(&mut i)?)),
            "--speed" => speed = Speed::parse(&val(&mut i)?)?,
            "--timestamp" => timestamp = TimestampField::parse(&val(&mut i)?)?,
            "--channel" => channel = val(&mut i)?,
            "--stream-id" => {
                stream_id = val(&mut i)?
                    .parse()
                    .map_err(|_| "--stream-id must be an integer")?
            }
            "--aeron-dir" => aeron_dir = val(&mut i)?,
            "--timer-slack-ns" => {
                timer_slack_ns = val(&mut i)?
                    .parse()
                    .map_err(|_| "--timer-slack-ns must be a positive integer")?;
                if timer_slack_ns == 0 {
                    return Err("--timer-slack-ns must be > 0".to_string());
                }
            }
            "--max-drift-ms" => {
                max_drift_ms = val(&mut i)?
                    .parse()
                    .map_err(|_| "--max-drift-ms must be a number")?
            }
            "--start-time" => start_time = Some(val(&mut i)?),
            "--end-time" => end_time = Some(val(&mut i)?),
            "--start-seq" => {
                start_seq = val(&mut i)?
                    .parse()
                    .map_err(|_| "--start-seq must be an integer")?
            }
            "--max-records" => {
                max_records = Some(
                    val(&mut i)?
                        .parse()
                        .map_err(|_| "--max-records must be an integer")?,
                )
            }
            "--trace-records" => {
                trace_records = val(&mut i)?
                    .parse()
                    .map_err(|_| "--trace-records must be an integer")?
            }
            "--exit-grace-ms" => {
                exit_grace_ms = val(&mut i)?
                    .parse()
                    .map_err(|_| "--exit-grace-ms must be an integer")?
            }
            "--connected-timeout-ms" => {
                connected_timeout_ms = val(&mut i)?
                    .parse()
                    .map_err(|_| "--connected-timeout-ms must be an integer")?
            }
            "--flush-every" => {
                flush_every = val(&mut i)?
                    .parse()
                    .map_err(|_| "--flush-every must be an integer")?
            }
            "--image-digest" => image_digest = Some(val(&mut i)?),
            "--consumer-cpuset" => consumer_cpuset = Some(val(&mut i)?),
            other => return Err(format!("unknown argument {other}")),
        }
        i += 1;
    }

    let start_time_ns = start_time
        .as_deref()
        .map(crate::timeparse::parse_utc_ns)
        .transpose()
        .map_err(|e| format!("--start-time: {e}"))?;
    let end_time_ns = end_time
        .as_deref()
        .map(crate::timeparse::parse_utc_ns)
        .transpose()
        .map_err(|e| format!("--end-time: {e}"))?;
    if let (Some(s), Some(e)) = (start_time_ns, end_time_ns) {
        if s > e {
            return Err("--start-time must be <= --end-time".to_string());
        }
    }

    Ok(Args {
        file: file.ok_or("--file is required")?,
        run_dir: run_dir.ok_or("--run-dir is required")?,
        speed,
        timestamp,
        channel,
        stream_id,
        aeron_dir,
        timer_slack_ns,
        max_drift_ms,
        start_seq,
        start_time,
        start_time_ns,
        end_time,
        end_time_ns,
        max_records,
        trace_records,
        exit_grace_ms,
        connected_timeout_ms,
        flush_every: flush_every.max(1),
        image_digest,
        consumer_cpuset,
    })
}

/// Streaming SHA-256 of the source file, recorded in run.json so a history
/// row can be tied to the exact bytes that were replayed.
fn sha256_file_hex(path: &Path) -> Result<String, String> {
    use std::io::Read;
    let mut f = File::open(path).map_err(|e| format!("hashing {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f
            .read(&mut buf)
            .map_err(|e| format!("hashing {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    Ok(out)
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn connect(dir: &str) -> Result<Aeron, String> {
    let cdir = CString::new(dir).map_err(|_| "aeron dir contains NUL".to_string())?;
    let ctx = AeronContext::new().map_err(|e| format!("AeronContext::new: {e}"))?;
    ctx.set_dir(&cdir)
        .map_err(|e| format!("AeronContext::set_dir: {e}"))?;
    ctx.set_error_handler(Some(|code: i32, msg: &str| {
        eprintln!("aeron error {code}: {msg}");
    }))
    .map_err(|e| format!("set_error_handler: {e}"))?;
    let aeron = Aeron::new(&ctx).map_err(|e| format!("Aeron::new: {e}"))?;
    aeron.start().map_err(|e| format!("Aeron::start: {e}"))?;
    Ok(aeron)
}

fn launch_driver(dir: &str) -> Result<rusteron_media_driver::EmbeddedMediaDriver, String> {
    let cdir = CString::new(dir).map_err(|_| "aeron dir contains NUL".to_string())?;
    let ctx = AeronDriverContext::new().map_err(|e| format!("AeronDriverContext::new: {e}"))?;
    ctx.set_dir(&cdir)
        .map_err(|e| format!("driver set_dir: {e}"))?;
    ctx.set_dir_delete_on_start(true)
        .map_err(|e| format!("driver delete_on_start: {e}"))?;
    ctx.set_dir_delete_on_shutdown(true)
        .map_err(|e| format!("driver delete_on_shutdown: {e}"))?;
    Ok(AeronDriver::launch_embedded_guard(ctx, false))
}

/// Wait until the consumer reports it has received `expected` records via its
/// tiny progress file (not by counting trace lines, which are capped).
fn wait_for_consumer_drain(dir: &Path, expected: u64, timeout_ms: u64) -> bool {
    let path = dir.join(CONSUMER_PROGRESS_JSON);
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms);
    while std::time::Instant::now() < deadline {
        if let Ok(text) = fs::read_to_string(&path) {
            if let Ok(v) = serde_json::from_str::<Value>(&text) {
                if v.get("received").and_then(Value::as_u64).unwrap_or(0) >= expected {
                    return true;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    false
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
    let a = parse_args(argv)?;
    fs::create_dir_all(&a.run_dir).map_err(|e| format!("creating {}: {e}", a.run_dir.display()))?;

    let inherited_slack = match get_timer_slack_ns() {
        Ok(v) => v,
        Err(e) => return Err(format!("prctl(PR_GET_TIMERSLACK): {e}")),
    };
    if let Err(e) = set_timer_slack_ns(a.timer_slack_ns) {
        return Err(format!(
            "prctl(PR_SET_TIMERSLACK, {}): {e}",
            a.timer_slack_ns
        ));
    }
    let effective_slack = match get_timer_slack_ns() {
        Ok(v) => v,
        Err(e) => return Err(format!("prctl(PR_GET_TIMERSLACK): {e}")),
    };

    unsafe { signal(SIGTERM, on_term) };

    let file_sha256 = sha256_file_hex(&a.file)?;
    let mut params = json!({
        "run_id": a.run_dir.file_name().and_then(|s| s.to_str()).unwrap_or(""),
        "file": a.file.display().to_string(),
        "file_sha256": file_sha256,
        "image_digest": a.image_digest,
        "consumer_cpuset": a.consumer_cpuset,
        "schema": "mbo",
        "ts_field": a.timestamp.label(),
        "speed": a.speed.label(),
        "pacing_mode": if a.speed.is_unpaced() { "unpaced" } else { "realtime" },
        "channel": a.channel,
        "stream_id": a.stream_id,
        "overflow_policy": "back_pressure",
        "term_length": "default (16MB term / 64MB IPC)",
        "aeron_dir": a.aeron_dir,
        "timer_slack_ns_requested": a.timer_slack_ns,
        "timer_slack_ns_inherited": inherited_slack,
        "timer_slack_ns_effective": effective_slack,
        "max_drift_ms": a.max_drift_ms,
        "start_seq": a.start_seq,
        "start_time": a.start_time,
        "end_time": a.end_time,
        "max_records": a.max_records,
        "trace_records": a.trace_records,
        "trace_policy": if a.trace_records == 0 { "unlimited" } else { "first_n" },
        "started_unix_ms": unix_ms(),
    });
    if let Some(obj) = params.as_object_mut() {
        obj.insert("context".to_string(), process_context());
    }
    let running = json!({
        "status": "running",
        "params": params,
    });
    write_json_atomic(&a.run_dir, RUN_JSON, &running)
        .map_err(|e| format!("writing run.json: {e}"))?;

    let result = execute(&a, &running);
    match result {
        Ok(outcome) => {
            let mut doc = running.clone();
            doc["status"] = json!(outcome.status);
            doc["ended_unix_ms"] = json!(unix_ms());
            doc["records"] = json!(outcome.records);
            doc["drift_fail"] = json!(outcome.drift_fail);
            if let Some(reason) = &outcome.reason {
                doc["reason"] = json!(reason);
            }
            doc["t0_monotonic_ns"] = json!(outcome.t0_ns);
            doc["consumer_drained"] = json!(outcome.consumer_drained);
            write_json_atomic(&a.run_dir, RUN_JSON, &doc)
                .map_err(|e| format!("finalising run.json: {e}"))?;
            Ok(outcome.exit_code)
        }
        Err(e) => {
            let mut doc = running.clone();
            doc["status"] = json!("failed");
            doc["ended_unix_ms"] = json!(unix_ms());
            doc["error"] = json!(e);
            let _ = write_json_atomic(&a.run_dir, RUN_JSON, &doc);
            Err(e)
        }
    }
}

struct Outcome {
    status: &'static str,
    exit_code: i32,
    records: u64,
    drift_fail: bool,
    reason: Option<String>,
    t0_ns: i64,
    consumer_drained: bool,
}

fn execute(a: &Args, running: &Value) -> Result<Outcome, String> {
    // Open and validate the file before bringing up transport or burning a run.
    let mut walker = Walker::open(&a.file)?;
    let mut pending: Option<crate::walker::WalkRecord> = None;
    let mut skipped = 0u64;
    while let Some(rec) = walker.next_record()? {
        let past_start_seq = skipped >= a.start_seq;
        let after_start_time = a.start_time_ns.is_none_or(|t| rec.ts_recv_ns >= t);
        if past_start_seq && after_start_time {
            pending = Some(rec);
            break;
        }
        skipped += 1;
    }
    let first = pending.clone().ok_or_else(|| {
        if a.start_time_ns.is_some() {
            "no records to emit (empty file or --start-time is past the end of the file)"
                .to_string()
        } else {
            "no records to emit (empty file or --start-seq past EOF)".to_string()
        }
    })?;
    if let Some(end) = a.end_time_ns {
        if first.ts_recv_ns > end {
            return Err(
                "no records in the requested time window (--end-time is before the first selected record)"
                    .to_string(),
            );
        }
    }

    let channel =
        CString::new(a.channel.clone()).map_err(|_| "channel contains NUL".to_string())?;

    // Driver first, client second; both kept alive until after the last offer.
    let driver = launch_driver(&a.aeron_dir)?;
    let aeron = connect(&a.aeron_dir)?;
    let publication = aeron
        .async_add_publication(&channel, a.stream_id)
        .map_err(|e| format!("add publication: {e}"))?
        .poll_blocking(Duration::from_secs(5))
        .map_err(|e| format!("waiting for publication: {e}"))?;

    // Aeron returns NOT_CONNECTED until a subscriber is linked. Wait for the
    // probe consumer before anchoring t0 so the pacing span is not charged for
    // subscriber startup.
    let conn_deadline = std::time::Instant::now() + Duration::from_millis(a.connected_timeout_ms);
    while !publication.is_connected() {
        if TERM.load(Ordering::SeqCst) {
            return Ok(Outcome {
                status: "aborted",
                exit_code: 1,
                records: 0,
                drift_fail: false,
                reason: Some("SIGTERM before subscriber connected".to_string()),
                t0_ns: 0,
                consumer_drained: false,
            });
        }
        if std::time::Instant::now() >= conn_deadline {
            return Err(format!(
                "no Aeron subscriber connected on {} stream {} within {} ms",
                a.channel, a.stream_id, a.connected_timeout_ms
            ));
        }
        std::thread::sleep(Duration::from_millis(1));
    }

    let clock = SystemClock;
    let ts_first = a.timestamp.of(first.ts_event_ns, first.ts_recv_ns);
    let t0_ns = clock.now_ns();
    let pacer = Pacer::new(clock, t0_ns, ts_first, a.speed);

    let producer_path = a.run_dir.join(PRODUCER_JSONL);
    let file = File::create(&producer_path).map_err(|e| format!("creating producer.jsonl: {e}"))?;
    let mut out = BufWriter::with_capacity(64 * 1024, file);
    let mut idle = BackoffIdleStrategy::new();

    let mut emitted = 0u64;
    let mut seq = 0u64;
    let mut next_record = pending.take();
    let mut lags = DistBuilder::default();
    let mut overshoot_samples = DistBuilder::default();
    let mut first_lag_ns: Option<i64> = None;
    let mut last_lag_ns: Option<i64> = None;
    let mut trace_written = 0u64;
    let mut throttle_gaps = 0u64;
    let mut backpressure_episodes = 0u64;
    let mut backpressure_stall_ns = 0i64;
    let mut episode_start_ns: Option<i64> = None;
    let mut other_retry_count = 0u64;
    let mut max_lag_ns = i64::MIN;
    let mut last_offer_ns = t0_ns;
    let mut first_offer_ns: Option<i64> = None;
    let mut last_target_ns = t0_ns;
    let mut first_target_ns: Option<i64> = None;
    let mut last_pacing_ts: Option<u64> = None;
    let mut data_first_ts: Option<u64> = None;
    let mut data_last_ts: Option<u64> = None;
    let mut last_progress_ns = t0_ns;
    let mut aborted = false;

    loop {
        if a.max_records.is_some_and(|m| emitted >= m) {
            break;
        }
        let rec = match next_record.take() {
            Some(r) => r,
            None => match walker.next_record()? {
                Some(r) => r,
                None => break,
            },
        };
        if a.end_time_ns.is_some_and(|t| rec.ts_recv_ns > t) {
            break;
        }
        if TERM.load(Ordering::SeqCst) {
            aborted = true;
            break;
        }

        // DBN archives are ts_recv-ordered, so ts_event (and thus a ts_event
        // pacing field) can step backwards by a few microseconds. Never let a
        // pacing target move backwards: clamp to the previous pacing timestamp.
        let raw_ts = a.timestamp.of(rec.ts_event_ns, rec.ts_recv_ns);
        let ts_ns = last_pacing_ts.map_or(raw_ts, |prev| raw_ts.max(prev));
        last_pacing_ts = Some(ts_ns);
        if data_first_ts.is_none() {
            data_first_ts = Some(ts_ns);
        }
        data_last_ts = Some(ts_ns);
        let wait = pacer.wait_for(ts_ns);
        if !a.speed.is_unpaced() && wait.wake_lag_ns > 0 {
            throttle_gaps += 1;
            overshoot_samples.push(wait.wake_lag_ns);
        }

        let position = loop {
            match publication.offer(&rec.payload) {
                Ok(pos) => {
                    let now = pacer.clock().now_ns();
                    if let Some(start) = episode_start_ns.take() {
                        backpressure_stall_ns += now - start;
                    }
                    idle.reset();
                    break pos;
                }
                Err(AeronOfferError::BackPressured) => {
                    if episode_start_ns.is_none() {
                        episode_start_ns = Some(pacer.clock().now_ns());
                        backpressure_episodes += 1;
                    }
                    idle.idle(0);
                }
                Err(e) if e.is_retryable() => {
                    other_retry_count += 1;
                    idle.idle(0);
                }
                Err(e) => {
                    return Err(format!("fatal Aeron offer error at seq {seq}: {e}"));
                }
            }
            if TERM.load(Ordering::SeqCst) {
                aborted = true;
                break 0;
            }
        };
        if aborted {
            break;
        }
        let offer_return_ns = pacer.clock().now_ns();
        let target_ns = wait.target_ns;
        let lag_ns = offer_return_ns - target_ns;
        lags.push(lag_ns);
        if first_lag_ns.is_none() {
            first_lag_ns = Some(lag_ns);
        }
        last_lag_ns = Some(lag_ns);
        if lag_ns > max_lag_ns {
            max_lag_ns = lag_ns;
        }
        if first_offer_ns.is_none() {
            first_offer_ns = Some(offer_return_ns);
            first_target_ns = Some(target_ns);
        }
        last_offer_ns = offer_return_ns;
        last_target_ns = target_ns;

        if a.trace_records == 0 || trace_written < a.trace_records {
            writeln!(
                out,
                "{{\"seq\":{seq},\"ts_event\":{},\"target_ns\":{target_ns},\"offer_return_ns\":{offer_return_ns},\"position\":{position}}}",
                rec.ts_event_ns
            )
            .map_err(|e| format!("writing producer.jsonl: {e}"))?;
            trace_written += 1;
        }

        seq += 1;
        emitted += 1;

        if emitted.is_multiple_of(a.flush_every) {
            out.flush()
                .map_err(|e| format!("flushing producer.jsonl: {e}"))?;
        }
        // Throttle progress metrics by wall time rather than record count: an
        // unpaced multi-hundred-million-record run would otherwise append
        // hundreds of thousands of lines (tens of MB) to metrics.jsonl.
        if progress_due(offer_return_ns, last_progress_ns, PROGRESS_INTERVAL_NS) {
            let progress = json!({
                "record": "progress",
                "seq": seq - 1,
                "records": emitted,
                "elapsed_ns": offer_return_ns - t0_ns,
                "max_lag_ns": max_lag_ns,
                "backpressure_episodes": backpressure_episodes,
                "backpressure_stall_ns": backpressure_stall_ns,
            });
            append_metrics_line(&a.run_dir, &progress)
                .map_err(|e| format!("appending metrics.jsonl: {e}"))?;
            last_progress_ns = offer_return_ns;
        }
    }

    out.flush()
        .map_err(|e| format!("flushing producer.jsonl: {e}"))?;
    if let Some(start) = episode_start_ns.take() {
        // An episode still open at abort: count its elapsed stall once.
        backpressure_stall_ns += pacer.clock().now_ns() - start;
    }

    let consumer_drained = if emitted > 0 {
        wait_for_consumer_drain(&a.run_dir, emitted, 5000)
    } else {
        true
    };

    let lag_count = lags.len();
    let lag_dist = lags.finish();
    let overshoot_dist = overshoot_samples.finish();
    let first_lag = first_lag_ns.unwrap_or(0);
    let last_lag = last_lag_ns.unwrap_or(0);
    let drift_ns = if a.speed.is_unpaced() || lag_count < 2 {
        0
    } else {
        last_lag - first_lag
    };
    let max_drift_ns = (a.max_drift_ms * 1_000_000.0) as i64;
    let drift_fail = !a.speed.is_unpaced() && drift_ns > max_drift_ns;
    let elapsed_ns = last_offer_ns - t0_ns;
    let scheduled_span_ns = last_target_ns - first_target_ns.unwrap_or(t0_ns);
    let throughput = if elapsed_ns > 0 {
        emitted as f64 / (elapsed_ns as f64 / 1_000_000_000.0)
    } else {
        0.0
    };
    let data_span_ns = match (data_first_ts, data_last_ts) {
        (Some(first), Some(last)) => last.saturating_sub(first),
        _ => 0,
    };
    let realtime_multiple = if elapsed_ns > 0 && data_span_ns > 0 {
        data_span_ns as f64 / elapsed_ns as f64
    } else {
        0.0
    };

    let summary = json!({
        "record": "producer_summary",
        "records": emitted,
        "pacing_mode": if a.speed.is_unpaced() { "unpaced" } else { "realtime" },
        "speed": a.speed.label(),
        "ts_field": a.timestamp.label(),
        "metric1_lag_ns": lag_dist.to_json(),
        "metric2_drift": {
            "drift_ns": drift_ns,
            "max_drift_ns": max_drift_ns,
            "drift_fail": drift_fail,
            "evaluated": !a.speed.is_unpaced(),
            "elapsed_span_ns": elapsed_ns,
            "scheduled_span_ns": scheduled_span_ns,
        },
        "metric3_backpressure": {
            "episodes": backpressure_episodes,
            "stall_ns": backpressure_stall_ns,
            "other_retryable_offers": other_retry_count,
        },
        "metric5_throttle_gaps": {
            "wake_after_target_count": throttle_gaps,
            "wake_overshoot_ns": overshoot_dist.to_json(),
        },
        "throughput_msgs_per_s": throughput,
        "elapsed_ns": elapsed_ns,
        "data_span_ns": data_span_ns,
        "realtime_multiple": realtime_multiple,
        "consumer_drained": consumer_drained,
        "aborted": aborted,
        "record_trace": {
            "limit": a.trace_records,
            "written": trace_written,
            "total": emitted,
            "sampled": a.trace_records != 0 && trace_written < emitted,
        },
    });
    append_metrics_line(&a.run_dir, &summary)
        .map_err(|e| format!("appending metrics.jsonl: {e}"))?;

    // Write the terminal status before the grace wait so the consumer can see
    // the producer's exit and idle-drain (D7).
    let status = if aborted {
        "aborted"
    } else if drift_fail {
        "failed"
    } else {
        "complete"
    };
    let reason = if aborted {
        Some("SIGTERM".to_string())
    } else if drift_fail {
        Some(format!(
            "drift_ns {drift_ns} exceeds max_drift_ns {max_drift_ns}"
        ))
    } else {
        None
    };
    // Keep the initial params/context block intact; add terminal fields.
    let mut early_doc = running.clone();
    early_doc["status"] = json!(status);
    early_doc["records"] = json!(emitted);
    early_doc["drift_fail"] = json!(drift_fail);
    early_doc["reason"] = json!(reason);
    early_doc["ended_unix_ms"] = json!(unix_ms());
    early_doc["consumer_drained"] = json!(consumer_drained);
    early_doc["t0_monotonic_ns"] = json!(t0_ns);
    write_json_atomic(&a.run_dir, RUN_JSON, &early_doc)
        .map_err(|e| format!("finalising run.json: {e}"))?;

    // Give the consumer time to observe status != running and idle-exit before
    // the embedded media driver is torn down. The outer run_inner writes the
    // same terminal status again below; this early write is what matters.
    let grace = Duration::from_millis(a.exit_grace_ms);
    let grace_deadline = std::time::Instant::now() + grace;
    while std::time::Instant::now() < grace_deadline {
        std::thread::sleep(Duration::from_millis(25));
    }

    drop(publication);
    drop(aeron);
    drop(driver);

    let exit_code = if aborted || drift_fail { 1 } else { 0 };
    Ok(Outcome {
        status,
        exit_code,
        records: emitted,
        drift_fail,
        reason,
        t0_ns,
        consumer_drained,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_pacing_timestamp_is_ts_recv() {
        let a = parse_args(&[
            "--file".to_string(),
            "/tmp/x.dbn.zst".to_string(),
            "--run-dir".to_string(),
            "/tmp/run".to_string(),
        ])
        .expect("parse");
        assert_eq!(a.timestamp, TimestampField::TsRecv);
    }

    #[test]
    fn parses_time_window_and_rejects_inverted_range() {
        let a = parse_args(&[
            "--file".to_string(),
            "/tmp/x.dbn.zst".to_string(),
            "--run-dir".to_string(),
            "/tmp/run".to_string(),
            "--start-time".to_string(),
            "2024-08-05T13:30:00Z".to_string(),
            "--end-time".to_string(),
            "2024-08-05T14:00:00Z".to_string(),
        ])
        .expect("parse");
        assert_eq!(a.start_time.as_deref(), Some("2024-08-05T13:30:00Z"));
        assert_eq!(a.end_time.as_deref(), Some("2024-08-05T14:00:00Z"));
        assert!(a.start_time_ns.unwrap() < a.end_time_ns.unwrap());
        assert!(parse_args(&[
            "--file".to_string(),
            "/tmp/x.dbn.zst".to_string(),
            "--run-dir".to_string(),
            "/tmp/run".to_string(),
            "--start-time".to_string(),
            "2024-08-05T14:00:00Z".to_string(),
            "--end-time".to_string(),
            "2024-08-05T13:30:00Z".to_string(),
        ])
        .is_err());
        assert!(parse_args(&[
            "--file".to_string(),
            "/tmp/x.dbn.zst".to_string(),
            "--run-dir".to_string(),
            "/tmp/run".to_string(),
            "--start-time".to_string(),
            "not-a-time".to_string(),
        ])
        .is_err());
    }

    #[test]
    fn progress_is_throttled_by_wall_time() {
        assert!(progress_due(1_000_000_000, 0, PROGRESS_INTERVAL_NS));
        assert!(!progress_due(999_999_999, 0, PROGRESS_INTERVAL_NS));
        assert!(progress_due(
            1_500_000_000,
            500_000_000,
            PROGRESS_INTERVAL_NS
        ));
    }
}
