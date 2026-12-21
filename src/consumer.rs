//! Probe consumer (shape A, §8.0): poll Aeron directly, stamp `read_ns` on each
//! arrival, and write `seq, position, read_ns` JSONL. No traits, no verbs.
//!
//! Exits after idle-with-no-fragments past the producer's clean exit (D7),
//! using the producer's `run.json` status as the exit marker — no sentinel
//! record is injected into the payload stream.

use std::ffi::CString;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusteron_client::*;

use crate::artifacts::{
    append_metrics_line, read_run_status, write_json_atomic, CONSUMER_JSONL,
    CONSUMER_PROGRESS_JSON, DEFAULT_TRACE_RECORDS,
};
use crate::pacer::monotonic_now_ns;

const USAGE: &str = "\
replay-feed consumer --run-dir <dir> [options]

  --run-dir <dir>             artifact directory (consumer.jsonl written here)
  --channel <uri>             default aeron:ipc
  --stream-id <id>            default 1001
  --aeron-dir <dir>           default /dev/shm/aeron-replay-feed
  --idle-timeout-ms <ms>      idle after producer exit before exiting (default 1000)
  --startup-timeout-ms <ms>   fail if no fragment arrives in this time (default 20000)
  --fragment-limit <n>        poll fragment limit (default 64)
  --trace-records <n>         cap consumer.jsonl lines; 0 = unlimited
                              (default 100000)
  --help
";

struct Args {
    run_dir: PathBuf,
    channel: String,
    stream_id: i32,
    aeron_dir: String,
    idle_timeout_ms: u64,
    startup_timeout_ms: u64,
    fragment_limit: usize,
    trace_records: u64,
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    if argv.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        std::process::exit(0);
    }
    let mut a = Args {
        run_dir: PathBuf::new(),
        channel: "aeron:ipc".to_string(),
        stream_id: 1001,
        aeron_dir: "/dev/shm/aeron-replay-feed".to_string(),
        idle_timeout_ms: 1000,
        startup_timeout_ms: 20_000,
        fragment_limit: 64,
        trace_records: DEFAULT_TRACE_RECORDS,
    };
    let mut have_run_dir = false;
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
            "--run-dir" => {
                a.run_dir = PathBuf::from(val(&mut i)?);
                have_run_dir = true;
            }
            "--channel" => a.channel = val(&mut i)?,
            "--stream-id" => {
                a.stream_id = val(&mut i)?
                    .parse()
                    .map_err(|_| "--stream-id must be an integer")?
            }
            "--aeron-dir" => a.aeron_dir = val(&mut i)?,
            "--idle-timeout-ms" => {
                a.idle_timeout_ms = val(&mut i)?
                    .parse()
                    .map_err(|_| "--idle-timeout-ms must be an integer")?
            }
            "--startup-timeout-ms" => {
                a.startup_timeout_ms = val(&mut i)?
                    .parse()
                    .map_err(|_| "--startup-timeout-ms must be an integer")?
            }
            "--fragment-limit" => {
                a.fragment_limit = val(&mut i)?
                    .parse()
                    .map_err(|_| "--fragment-limit must be an integer")?
            }
            "--trace-records" => {
                a.trace_records = val(&mut i)?
                    .parse()
                    .map_err(|_| "--trace-records must be an integer")?
            }
            other => return Err(format!("unknown argument {other}")),
        }
        i += 1;
    }
    if !have_run_dir {
        return Err("--run-dir is required".to_string());
    }
    Ok(a)
}

fn connect(dir: &str) -> Result<Aeron, AeronCError> {
    let cdir = CString::new(dir).map_err(|_| AeronCError::from_code(-1))?;
    let ctx = AeronContext::new()?;
    ctx.set_dir(&cdir)?;
    ctx.set_error_handler(Some(|code: i32, msg: &str| {
        eprintln!("aeron error {code}: {msg}");
    }))?;
    let aeron = Aeron::new(&ctx)?;
    aeron.start()?;
    Ok(aeron)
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

    let started_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    let channel = CString::new(a.channel.clone()).map_err(|_| "channel contains NUL")?;

    // The producer launches the media driver; retry briefly in case the
    // consumer was started first.
    let deadline = monotonic_now_ns() + a.startup_timeout_ms as i64 * 1_000_000;
    let aeron = loop {
        match connect(&a.aeron_dir) {
            Ok(c) => break c,
            Err(e) => {
                if monotonic_now_ns() >= deadline {
                    return Err(format!("connecting to Aeron dir {}: {e}", a.aeron_dir));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    };
    let subscription = aeron
        .async_add_subscription(&channel, a.stream_id, Handlers::NONE, Handlers::NONE)
        .map_err(|e| format!("add subscription: {e}"))?
        .poll_blocking(Duration::from_secs(5))
        .map_err(|e| format!("waiting for subscription: {e}"))?;

    let out_path = a.run_dir.join(CONSUMER_JSONL);
    let file = File::create(&out_path).map_err(|e| format!("creating consumer.jsonl: {e}"))?;
    let mut out = BufWriter::with_capacity(64 * 1024, file);

    let start_ns = monotonic_now_ns();
    let idle_timeout_ns = a.idle_timeout_ms as i64 * 1_000_000;
    let startup_timeout_ns = a.startup_timeout_ms as i64 * 1_000_000;
    let mut seq = 0u64;
    let mut received = 0u64;
    let mut trace_written = 0u64;
    let mut last_rx_ns = start_ns;
    let mut last_status_check_ns = start_ns;
    let mut producer_done = false;
    let mut write_error: Option<String> = None;

    loop {
        let fragments = subscription
            .poll_fn(
                |_data, header| {
                    let read_ns = monotonic_now_ns();
                    let position = header.position();
                    if write_error.is_none() {
                        if a.trace_records == 0 || trace_written < a.trace_records {
                            if let Err(e) = writeln!(
                                out,
                                "{{\"seq\":{seq},\"position\":{position},\"read_ns\":{read_ns}}}"
                            ) {
                                write_error = Some(format!("writing consumer.jsonl: {e}"));
                            } else {
                                trace_written += 1;
                            }
                        }
                        seq += 1;
                        received += 1;
                        last_rx_ns = read_ns;
                    }
                },
                a.fragment_limit,
            )
            .map_err(|e| format!("poll: {e}"))?;
        if let Some(e) = write_error.take() {
            return Err(e);
        }
        if fragments > 0 {
            out.flush()
                .map_err(|e| format!("flushing consumer.jsonl: {e}"))?;
        }

        let now = monotonic_now_ns();
        if now - last_status_check_ns >= 100_000_000 {
            last_status_check_ns = now;
            // Tiny progress marker: the producer waits for this instead of
            // counting trace lines (which are capped).
            let progress = serde_json::json!({
                "received": received,
                "seq": seq,
                "trace_written": trace_written,
            });
            let _ = write_json_atomic(&a.run_dir, CONSUMER_PROGRESS_JSON, &progress);
            if let Some(status) = read_run_status(&a.run_dir) {
                if status != "running" {
                    producer_done = true;
                }
            }
        }

        let idle_ns = now - last_rx_ns;
        if producer_done && idle_ns >= idle_timeout_ns {
            break;
        }
        if !producer_done && received == 0 && now - start_ns >= startup_timeout_ns {
            return Err(format!(
                "no fragments received within {} ms",
                a.startup_timeout_ms
            ));
        }
        if fragments == 0 {
            if received == 0 && !producer_done {
                std::thread::sleep(Duration::from_micros(50));
            } else {
                std::hint::spin_loop();
            }
        }
    }

    out.flush()
        .map_err(|e| format!("flushing consumer.jsonl: {e}"))?;
    let ended_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    let final_progress = serde_json::json!({
        "received": received,
        "seq": seq,
        "trace_written": trace_written,
    });
    let _ = write_json_atomic(&a.run_dir, CONSUMER_PROGRESS_JSON, &final_progress);

    let summary = serde_json::json!({
        "record": "consumer_summary",
        "role": "consumer",
        "received": received,
        "seq_count": seq,
        "started_unix_ms": started_unix_ms,
        "ended_unix_ms": ended_unix_ms,
        "idle_timeout_ms": a.idle_timeout_ms,
        "producer_done": producer_done,
        "record_trace": {
            "limit": a.trace_records,
            "written": trace_written,
            "total": received,
            "sampled": a.trace_records != 0 && trace_written < received,
        },
    });
    append_metrics_line(&a.run_dir, &summary)
        .map_err(|e| format!("appending metrics.jsonl: {e}"))?;
    println!("{summary}");
    Ok(0)
}
