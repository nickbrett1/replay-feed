//! replay-feed timing probe (spike, disposable).
//!
//! Measures absolute-clock wake-up accuracy for the replay-feed pacing loop.
//! See projects/replay-feed/replay-feed-host-execution-spike-order.md §2.
//!
//! No third-party crates by design: the repo builds with `cargo build --locked`
//! in both the Dockerfile and Buildkite, so adding `libc` would mean writing a
//! registry checksum into Cargo.lock by hand. A handful of `extern "C"`
//! declarations is cheaper, and it keeps the lockfile honest.

mod analyze;
mod artifacts;
mod console;
mod consumer;
mod contract;
mod pacer;
mod producer;
mod timeparse;
mod walker;

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::exit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const CLOCK_MONOTONIC: i32 = 1;
const TIMER_ABSTIME: i32 = 1;
const SIGTERM: i32 = 15;
const NS_PER_US: i64 = 1_000;
const MAX_SAMPLES: u64 = 20_000_000;
/// The kernel's own default `PR_SET_TIMERSLACK` value, and the ceiling we are
/// willing to accept: a slack of a full second is a typo, not a measurement.
const MAX_TIMER_SLACK_NS: u64 = 1_000_000_000;
/// Upper bound on `--stall-threshold-us` (about 106 days in ns) so the
/// microsecond-to-nanosecond multiply stays inside `i64`.
const MAX_STALL_THRESHOLD_US: u64 = (i64::MAX as u64) / NS_PER_US as u64;
const PR_SET_TIMERSLACK: i32 = 29;
const PR_GET_TIMERSLACK: i32 = 30;

/// Set from a SIGTERM handler. watchtower or `docker stop` can end a run
/// mid-flight, and the artifact has to classify itself rather than lie.
static TERM: AtomicBool = AtomicBool::new(false);

#[repr(C)]
#[derive(Copy, Clone, Default)]
struct Timespec {
    tv_sec: i64,
    tv_nsec: i64,
}

#[repr(C)]
#[derive(Copy, Clone, Default)]
struct SchedParam {
    sched_priority: i32,
}

extern "C" {
    fn clock_gettime(clk: i32, tp: *mut Timespec) -> i32;
    fn clock_nanosleep(clk: i32, flags: i32, req: *const Timespec, rem: *mut Timespec) -> i32;
    fn sched_getscheduler(pid: i32) -> i32;
    fn sched_getparam(pid: i32, param: *mut SchedParam) -> i32;
    fn signal(sig: i32, handler: extern "C" fn(i32)) -> usize;
    /// The syscall takes `unsigned long` arguments, so `u64` is right on both
    /// x86_64 and aarch64; the unused ones are passed as 0.
    fn prctl(option: i32, arg2: u64, arg3: u64, arg4: u64, arg5: u64) -> i32;
    fn __errno_location() -> *mut i32;
}

fn errno() -> i32 {
    // Only called immediately after a failed libc/syscall call.
    unsafe { *__errno_location() }
}

/// `PR_GET_TIMERSLACK` returns the slack in nanoseconds (never negative on
/// success), or -1 with errno set on failure.
fn get_timer_slack_ns() -> Result<u64, i32> {
    let r = unsafe { prctl(PR_GET_TIMERSLACK, 0, 0, 0, 0) };
    if r < 0 {
        Err(errno())
    } else {
        Ok(r as u64)
    }
}

/// Pinning the slack is what lets a probe opt out of the ~50 us late-firing
/// `clock_nanosleep` that the default value allows; it must not fail silently.
fn set_timer_slack_ns(ns: u64) -> Result<(), i32> {
    let r = unsafe { prctl(PR_SET_TIMERSLACK, ns, 0, 0, 0) };
    if r < 0 {
        Err(errno())
    } else {
        Ok(())
    }
}

/// The slack a run actually had, captured by reading it before and after.
struct TimerSlack {
    inherited_ns: u64,
    effective_ns: u64,
}

/// Timer slack is a per-thread attribute. Read the inherited value
/// unconditionally — it describes the environment and belongs in `run.json` —
/// but only call `PR_SET_TIMERSLACK` when the operator asked for a value: an
/// unset flag must leave the probe behaving exactly as it did before.
fn apply_timer_slack(requested: Option<u64>) -> TimerSlack {
    let inherited_ns = match get_timer_slack_ns() {
        Ok(v) => v,
        Err(e) => {
            eprintln!("error: prctl(PR_GET_TIMERSLACK) failed: {e}");
            exit(1);
        }
    };
    let effective_ns = match requested {
        // Not asked to pin it: record what we inherited and change nothing.
        None => inherited_ns,
        Some(ns) => {
            if let Err(e) = set_timer_slack_ns(ns) {
                eprintln!("error: prctl(PR_SET_TIMERSLACK, {ns}) failed: {e}");
                exit(1);
            }
            match get_timer_slack_ns() {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("error: prctl(PR_GET_TIMERSLACK) failed: {e}");
                    exit(1);
                }
            }
        }
    };
    TimerSlack {
        inherited_ns,
        effective_ns,
    }
}

/// Per-thread context-switch counters as reported by `/proc/self/status`.
///
/// `None` means the read or the parse failed for that key — it does not mean
/// the thread made no switches. The probe never spawns threads, so the
/// "self" thread IS the thread under measurement, which is exactly the
/// granularity we want here: a preemption of the sleeping thread is invisible
/// in the process-wide aggregate if any other thread were running.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
struct CtxtSwitches {
    voluntary: Option<u64>,
    nonvoluntary: Option<u64>,
}

/// Parse the two counters out of a `/proc/self/status` fragment. Pure, so the
/// odd shapes (empty file, a container hiding a key, a truncated read) can be
/// tested without touching `/proc`.
fn parse_ctxt_switches(status: &str) -> CtxtSwitches {
    let mut out = CtxtSwitches::default();
    for line in status.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let slot = match key.trim() {
            "voluntary_ctxt_switches" => &mut out.voluntary,
            "nonvoluntary_ctxt_switches" => &mut out.nonvoluntary,
            _ => continue,
        };
        // A malformed value leaves that key as None rather than defaulting to
        // zero: "could not read it" and "it was zero" must not look alike.
        *slot = value.trim().parse::<u64>().ok();
    }
    out
}

fn read_ctxt_switches() -> CtxtSwitches {
    match fs::read_to_string("/proc/self/status") {
        Ok(s) => parse_ctxt_switches(&s),
        // Diagnostic only: a failed read must not turn a good measurement into
        // a failed run, so it becomes nulls in the artifact.
        Err(_) => CtxtSwitches::default(),
    }
}

/// Post-loop minus pre-loop. A key becomes null if either endpoint is unknown
/// or if the counter appears to have gone backwards (which would mean we are
/// looking at something other than the same thread's monotonic counter).
fn ctxt_switch_delta(start: CtxtSwitches, end: CtxtSwitches) -> CtxtSwitches {
    let delta = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (Some(a), Some(b)) => b.checked_sub(a),
        _ => None,
    };
    CtxtSwitches {
        voluntary: delta(start.voluntary, end.voluntary),
        nonvoluntary: delta(start.nonvoluntary, end.nonvoluntary),
    }
}

fn json_opt_u64(v: Option<u64>) -> String {
    v.map_or_else(|| "null".to_string(), |x| x.to_string())
}

/// `{ "voluntary": .., "nonvoluntary": .. }`, with per-key nulls. The outer
/// `null` is only used by `run.json` before the loop has started.
fn json_ctxt_switches(v: Option<CtxtSwitches>) -> String {
    match v {
        Some(c) => format!(
            "{{ \"voluntary\": {}, \"nonvoluntary\": {} }}",
            json_opt_u64(c.voluntary),
            json_opt_u64(c.nonvoluntary)
        ),
        None => "null".to_string(),
    }
}

/// Strictly greater: a lag exactly at the threshold is in budget, not an
/// outlier. Documented here because "exceeds" has two plausible readings and
/// the trace's sample count has to match the operator's.
fn exceeds_threshold(lag_ns: i64, threshold_ns: i64) -> bool {
    lag_ns > threshold_ns
}

/// CSV column contract. The first three columns are frozen: existing consumers
/// do `awk -F, '{print $2, $3}'`, so they must not move. `wake_lag_ns` and
/// `catchup` are appended as trailing columns.
const STALL_TRACE_HEADER: &str = "index,lag_ns,monotonic_ns,wake_lag_ns,catchup";

fn stall_row(
    index: usize,
    lag_ns: i64,
    monotonic_ns: i64,
    wake_lag_ns: i64,
    catchup: bool,
) -> String {
    format!(
        "{index},{lag_ns},{monotonic_ns},{wake_lag_ns},{}\n",
        u8::from(catchup)
    )
}

/// Append-only CSV of the samples whose lag exceeded `--stall-threshold-us`.
/// Deliberately boring: one header line, then
/// `index,lag_ns,monotonic_ns,wake_lag_ns,catchup`.
struct StallTrace {
    out: BufWriter<File>,
    threshold_ns: i64,
    /// Whether the previous *sample index* was above threshold. Used only to
    /// mark a catch-up continuation; the run's event counts are computed in
    /// `WakeStats`, not here.
    prev_above: bool,
    prev_index: Option<usize>,
    /// Set after a write failure. The trace degrades to partial with a warning
    /// on stderr; it never fails the run, because it is diagnostic.
    broken: bool,
}

impl StallTrace {
    fn create(path: &Path, threshold_ns: i64) -> std::io::Result<StallTrace> {
        let mut out = BufWriter::new(File::create(path)?);
        out.write_all(STALL_TRACE_HEADER.as_bytes())?;
        out.write_all(b"\n")?;
        Ok(StallTrace {
            out,
            threshold_ns,
            prev_above: false,
            prev_index: None,
            broken: false,
        })
    }

    /// `lag_ns`, `monotonic_ns` and `wake_lag_ns` are values the loop already
    /// has, so an untraced run pays nothing extra for the trace.
    fn record(&mut self, index: usize, lag_ns: i64, monotonic_ns: i64, wake_lag_ns: i64) {
        let above = exceeds_threshold(lag_ns, self.threshold_ns);
        // A catch-up continuation is a stall whose immediate predecessor
        // sample index was also above threshold. At a fixed rate the index is
        // ground truth, so no gap tolerance is invented here.
        let catchup = above && self.prev_above && self.prev_index == index.checked_sub(1);
        self.prev_above = above;
        self.prev_index = Some(index);
        if self.broken || !above {
            return;
        }
        if let Err(e) = self
            .out
            .write_all(stall_row(index, lag_ns, monotonic_ns, wake_lag_ns, catchup).as_bytes())
        {
            eprintln!("warning: stall trace write failed, tracing disabled: {e}");
            self.broken = true;
        }
    }

    fn finish(&mut self) {
        if let Err(e) = self.out.flush() {
            eprintln!("warning: cannot flush stall trace: {e}");
        }
    }
}

extern "C" fn on_term(_sig: i32) {
    TERM.store(true, Ordering::SeqCst);
}

fn now_ns() -> i64 {
    let mut ts = Timespec::default();
    // clock_gettime(CLOCK_MONOTONIC) cannot fail for a valid clock id.
    unsafe { clock_gettime(CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec * 1_000_000_000 + ts.tv_nsec
}

/// Absolute sleep. `clock_nanosleep` with TIMER_ABSTIME returns the error
/// number directly (not -1/errno), so 0 means slept to target and EINTR means
/// interrupted — which is how a SIGTERM surfaces here.
fn sleep_until(target_ns: i64) -> i32 {
    let ts = Timespec {
        tv_sec: target_ns.div_euclid(1_000_000_000),
        tv_nsec: target_ns.rem_euclid(1_000_000_000),
    };
    unsafe { clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, std::ptr::null_mut()) }
}

struct Args {
    rate_hz: u32,
    duration_s: u64,
    spin_us: i64,
    /// `None` means the flag was absent: do not call `prctl` at all.
    timer_slack_ns: Option<u64>,
    /// `None` means stall tracing is off and the run behaves exactly as it did
    /// before the flag existed.
    stall_threshold_us: Option<u64>,
    stall_trace: Option<PathBuf>,
    out: PathBuf,
    config_id: String,
    dry_run: bool,
}

const USAGE: &str = "\
replay-feed timing probe (spike)

USAGE:
  replay-feed --rate-hz <hz> --duration-s <s> --out <dir> --config-id <id>
              [--spin-us <us>] [--timer-slack-ns <ns>]
              [--stall-threshold-us <us> --stall-trace <path>]
  replay-feed --dry-run --config-id <id>
                               print parameters, measure nothing, exit 0
  replay-feed --help

--config-id is required on every invocation, including --dry-run. It is the
artifact attribution anchor: a run without it cannot be told apart from any
other run whose directory was reused.

--timer-slack-ns pins the per-thread timer slack in nanoseconds (1..=1000000000).
When omitted, the inherited kernel default is recorded and left untouched.

--stall-threshold-us records every sample whose lag exceeds <us> (strictly
greater) as one CSV line in --stall-trace. Columns are
\"index,lag_ns,monotonic_ns,wake_lag_ns,catchup\": the first three are unchanged,
wake_lag_ns is how late the sleep returned relative to its own requested wake
instant, and catchup is 1 when this sample's immediate predecessor sample index
was also above threshold (a catch-up continuation), else 0. Both flags are
required together; when neither is given no trace file is written and the run
is unchanged.

The --dry-run form is what the generated Buildkite batch smoke gate runs; it
must exit 0 without touching the filesystem.";

fn usage_err(msg: &str) -> ! {
    eprintln!("error: {msg}\n\n{USAGE}");
    exit(2);
}

fn parse_args() -> Args {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        exit(0);
    }

    let mut a = Args {
        rate_hz: 1000,
        duration_s: 120,
        spin_us: 0,
        timer_slack_ns: None,
        stall_threshold_us: None,
        stall_trace: None,
        out: PathBuf::new(),
        // Empty means "not supplied"; checked below and rejected loudly.
        config_id: String::new(),
        dry_run: false,
    };
    let mut have_out = false;
    let mut i = 0;
    while i < argv.len() {
        let key = argv[i].clone();
        let take = |i: &mut usize| -> String {
            *i += 1;
            if *i >= argv.len() {
                usage_err(&format!("{key} needs a value"));
            }
            argv[*i].clone()
        };
        match key.as_str() {
            "--dry-run" => a.dry_run = true,
            "--rate-hz" => match take(&mut i).parse::<u32>() {
                Ok(v) if v > 0 => a.rate_hz = v,
                _ => usage_err("--rate-hz must be a positive integer"),
            },
            "--duration-s" => match take(&mut i).parse::<u64>() {
                Ok(v) if v > 0 => a.duration_s = v,
                _ => usage_err("--duration-s must be a positive integer"),
            },
            "--spin-us" => match take(&mut i).parse::<i64>() {
                Ok(v) if v >= 0 => a.spin_us = v,
                _ => usage_err("--spin-us must be zero or positive"),
            },
            "--timer-slack-ns" => match take(&mut i).parse::<u64>() {
                // 0 is not a valid explicit value here: it is the kernel's
                // "restore the default" path, not a pin, so reject it with a
                // usage error instead of letting the syscall fail at run time.
                Ok(v) if (1..=MAX_TIMER_SLACK_NS).contains(&v) => a.timer_slack_ns = Some(v),
                _ => usage_err("--timer-slack-ns must be between 1 and 1000000000"),
            },
            "--stall-threshold-us" => match take(&mut i).parse::<u64>() {
                // Cap so the ns conversion below cannot overflow an i64.
                Ok(v) if v <= MAX_STALL_THRESHOLD_US => a.stall_threshold_us = Some(v),
                _ => usage_err("--stall-threshold-us must be a non-negative integer (us)"),
            },
            "--stall-trace" => a.stall_trace = Some(PathBuf::from(take(&mut i))),
            "--config-id" => a.config_id = take(&mut i),
            "--out" => {
                a.out = PathBuf::from(take(&mut i));
                have_out = true;
            }
            other => usage_err(&format!("unknown argument {other}")),
        }
        i += 1;
    }

    if !have_out && !a.dry_run {
        usage_err("--out is required (except with --dry-run)");
    }

    // Required, not defaulted: six consecutive runs once produced
    // "config_id": "unknown" and were attributable only by directory name.
    // Fail in the same loud style as apply_timer_slack rather than inventing
    // an identity for the run.
    if a.config_id.is_empty() {
        eprintln!("error: --config-id is required and must not be empty");
        exit(1);
    }

    // Detecting stalls and then discarding them is a mistake, and so is naming
    // a trace file that nothing will ever write. Reject both halves early.
    match (a.stall_threshold_us, &a.stall_trace) {
        (Some(_), None) => usage_err("--stall-threshold-us requires --stall-trace <path>"),
        (None, Some(_)) => usage_err("--stall-trace requires --stall-threshold-us <us>"),
        _ => {}
    }

    let period_ns = 1_000_000_000i64 / a.rate_hz as i64;
    if a.spin_us * NS_PER_US >= period_ns {
        // sched_rt_runtime_us is 950000/1000000 on ryzen: a FIFO loop that
        // spins for a whole period gets throttled, and the throttle shows up
        // as jitter rather than a cap. Producing that number would be worse
        // than refusing it.
        usage_err("--spin-us must be shorter than the period (see sched_rt_runtime_us)");
    }
    let n = a.rate_hz as u64 * a.duration_s;
    if n == 0 || n > MAX_SAMPLES {
        usage_err(&format!("sample count {n} outside 1..={MAX_SAMPLES}"));
    }
    a
}

struct Ctx {
    started_unix: u64,
    kernel: String,
    hostname: String,
    governor: String,
    cpuset: String,
    ipc_ns: String,
    sched_policy: String,
    sched_priority: i32,
    image_digest: String,
    loadavg_start: String,
}

fn read_trim(path: &str) -> String {
    fs::read_to_string(path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

fn sched_policy_name(id: i32) -> String {
    match id {
        0 => "other".into(),
        1 => "fifo".into(),
        2 => "rr".into(),
        3 => "batch".into(),
        5 => "idle".into(),
        6 => "deadline".into(),
        other => format!("unknown({other})"),
    }
}

fn context() -> Ctx {
    // pid 0 means "the calling process". Both calls are checked: a failed
    // sched_getparam used to leave sched_priority at 0 and still report a
    // plausible but fabricated policy/priority pair in run.json.
    let policy = unsafe { sched_getscheduler(0) };
    if policy < 0 {
        let e = errno();
        eprintln!("error: sched_getscheduler(0) failed: {e}");
        exit(1);
    }
    let mut sp = SchedParam::default();
    if unsafe { sched_getparam(0, &mut sp) } < 0 {
        let e = errno();
        eprintln!("error: sched_getparam(0) failed: {e}");
        exit(1);
    }
    Ctx {
        started_unix: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
        kernel: read_trim("/proc/sys/kernel/osrelease"),
        hostname: read_trim("/proc/sys/kernel/hostname"),
        governor: read_trim("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        cpuset: read_trim("/proc/self/status")
            .lines()
            .find(|l| l.starts_with("Cpus_allowed_list:"))
            .map(|l| {
                l.trim_start_matches("Cpus_allowed_list:")
                    .trim()
                    .to_string()
            })
            .unwrap_or_default(),
        ipc_ns: fs::read_link("/proc/self/ns/ipc")
            .map(|p| p.display().to_string())
            .unwrap_or_default(),
        sched_policy: sched_policy_name(policy),
        sched_priority: sp.sched_priority,
        image_digest: std::env::var("IMAGE_DIGEST").unwrap_or_default(),
        loadavg_start: read_trim("/proc/loadavg"),
    }
}

fn esc(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o
}

/// `run.json` is written before the first wake-up and rewritten at the end.
/// That mirrors the artifact discipline the real replayer needs: a run that
/// was killed mid-flight must be distinguishable from one that finished.
fn write_run_json(
    dir: &Path,
    status: &str,
    a: &Args,
    ctx: &Ctx,
    slack: &TimerSlack,
    loadavg_end: &str,
    ctxt_start: Option<CtxtSwitches>,
) -> std::io::Result<()> {
    let period_ns = 1_000_000_000i64 / a.rate_hz as i64;
    let requested = match a.timer_slack_ns {
        Some(v) => v.to_string(),
        None => "null".to_string(),
    };
    let body = format!(
        "{{\n  \"status\": \"{status}\",\n  \"config_id\": \"{}\",\n  \
         \"started_unix\": {},\n  \"params\": {{ \"rate_hz\": {}, \
         \"duration_s\": {}, \"spin_us\": {}, \"period_ns\": {period_ns}, \
         \"n_samples\": {} }},\n  \"image_digest\": \"{}\",\n  \
         \"kernel\": \"{}\",\n  \"hostname\": \"{}\",\n  \"governor\": \"{}\",\n  \
         \"cpuset\": \"{}\",\n  \"ipc_ns\": \"{}\",\n  \"sched_policy\": \"{}\",\n  \
         \"sched_priority\": {},\n  \"timer_slack_ns_requested\": {},\n  \
         \"timer_slack_ns_inherited\": {},\n  \"timer_slack_ns_effective\": {},\n  \
         \"loadavg_start\": \"{}\",\n  \
         \"loadavg_end\": \"{}\",\n  \
         \"ctxt_switches_start\": {}\n}}\n",
        esc(&a.config_id),
        ctx.started_unix,
        a.rate_hz,
        a.duration_s,
        a.spin_us,
        a.rate_hz as u64 * a.duration_s,
        esc(&ctx.image_digest),
        esc(&ctx.kernel),
        esc(&ctx.hostname),
        esc(&ctx.governor),
        esc(&ctx.cpuset),
        esc(&ctx.ipc_ns),
        esc(&ctx.sched_policy),
        ctx.sched_priority,
        requested,
        slack.inherited_ns,
        slack.effective_ns,
        esc(&ctx.loadavg_start),
        esc(loadavg_end),
        json_ctxt_switches(ctxt_start),
    );
    fs::write(dir.join("run.json"), body)
}

fn percentile(sorted: &[i64], p: f64) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

/// Wake-path attribution, accumulated in one pass so the loop never has to
/// keep a second timestamp vector just to measure event durations.
///
/// A "late wake" is a sample whose sleep returned at or after `target`
/// (`wake_lag_ns >= spin_ns`): the spin body never executed, so all of that
/// sample's lag is wake-path lateness. A "displacement event" is a maximal run
/// of consecutive sample indices that are all late wakes — the definition is
/// deliberately index-based, because at a fixed rate the index is ground truth
/// and the observed 12-18 us catch-up spacing is exactly what a run looks like.
#[derive(Default, Debug)]
struct WakeStats {
    late_wake_count: u64,
    displacement_events: u64,
    max_event_consecutive_samples: u64,
    max_event_duration_ns: i64,
    max_event_peak_lag_ns: i64,
    /// Samples whose wake was on time (`wake_lag_ns < spin_ns`). Any lag there
    /// is the spin loop's own overshoot, not the timer returning late.
    spin_overshoot_count: u64,
    spin_overshoot_max_ns: i64,
    // Current run state (not emitted).
    run_samples: u64,
    run_start_mono_ns: i64,
    run_peak_lag_ns: i64,
}

impl WakeStats {
    fn record(&mut self, lag_ns: i64, wake_lag_ns: i64, monotonic_ns: i64, spin_ns: i64) {
        if wake_lag_ns >= spin_ns {
            self.late_wake_count += 1;
            if self.run_samples == 0 {
                self.displacement_events += 1;
                self.run_start_mono_ns = monotonic_ns;
                self.run_peak_lag_ns = lag_ns;
            } else {
                self.run_peak_lag_ns = self.run_peak_lag_ns.max(lag_ns);
            }
            self.run_samples += 1;
            // Strictly longer keeps the first longest run on a tie, which is
            // an arbitrary but stable choice; peak lag is that run's peak.
            if self.run_samples > self.max_event_consecutive_samples {
                self.max_event_consecutive_samples = self.run_samples;
                self.max_event_duration_ns = monotonic_ns - self.run_start_mono_ns;
                self.max_event_peak_lag_ns = self.run_peak_lag_ns;
            }
        } else {
            self.spin_overshoot_count += 1;
            self.spin_overshoot_max_ns = self.spin_overshoot_max_ns.max(lag_ns);
            self.run_samples = 0;
        }
    }
}

struct WakeLagSummary {
    min_us: f64,
    p50_us: f64,
    p99_us: f64,
    p999_us: f64,
    max_us: f64,
}

fn summarise_wake_lags(wake_lags: &[i64]) -> WakeLagSummary {
    let mut sorted = wake_lags.to_vec();
    sorted.sort_unstable();
    let us = |ns: i64| ns as f64 / NS_PER_US as f64;
    WakeLagSummary {
        min_us: us(*sorted.first().unwrap_or(&0)),
        p50_us: us(percentile(&sorted, 50.0)),
        p99_us: us(percentile(&sorted, 99.0)),
        p999_us: us(percentile(&sorted, 99.9)),
        max_us: us(*sorted.last().unwrap_or(&0)),
    }
}

struct Summary {
    p50_us: f64,
    p99_us: f64,
    p999_us: f64,
    max_us: f64,
    min_us: f64,
    negatives: u64,
    drift_us: f64,
    misses: u64,
    max_consecutive_misses: u64,
    worst_consecutive_overshoot_us: f64,
}

fn summarise(lags: &[i64], period_ns: i64) -> Summary {
    let mut sorted = lags.to_vec();
    sorted.sort_unstable();

    let negatives = lags.iter().filter(|&&l| l < 0).count() as u64;

    let mut misses = 0u64;
    let mut run_misses = 0u64;
    let mut max_run_misses = 0u64;
    let mut run_overshoot = 0i64;
    let mut worst_overshoot = 0i64;

    for &lag in lags {
        if lag > period_ns {
            misses += 1;
            run_misses += 1;
            max_run_misses = max_run_misses.max(run_misses);
        } else {
            run_misses = 0;
        }
        if lag > period_ns {
            run_overshoot += lag;
            worst_overshoot = worst_overshoot.max(run_overshoot);
        } else {
            run_overshoot = 0;
        }
    }

    let us = |ns: i64| ns as f64 / NS_PER_US as f64;
    Summary {
        p50_us: us(percentile(&sorted, 50.0)),
        p99_us: us(percentile(&sorted, 99.0)),
        p999_us: us(percentile(&sorted, 99.9)),
        max_us: us(*sorted.last().unwrap_or(&0)),
        min_us: us(*sorted.first().unwrap_or(&0)),
        negatives,
        drift_us: us(*lags.last().unwrap_or(&0)),
        misses,
        max_consecutive_misses: max_run_misses,
        worst_consecutive_overshoot_us: us(worst_overshoot),
    }
}

fn write_metrics(
    dir: &Path,
    s: &Summary,
    w: &WakeStats,
    wl: &WakeLagSummary,
    a: &Args,
    ctxt: CtxtSwitches,
) -> std::io::Result<()> {
    // Existing keys keep their names, order and meanings. Every wake-path
    // field is appended after `ctxt_switches` so this stays purely additive.
    let body = format!(
        "{{\n  \"config_id\": \"{}\",\n  \"params\": {{ \"rate_hz\": {}, \
         \"duration_s\": {}, \"spin_us\": {}, \"n_samples\": {} }},\n  \
         \"lag_us\": {{ \"min\": {:.3}, \"p50\": {:.3}, \"p99\": {:.3}, \
         \"p999\": {:.3}, \"max\": {:.3} }},\n  \"negative_lag_count\": {},\n  \
         \"drift_us\": {:.3},\n  \"misses\": {},\n  \"max_consecutive_misses\": {},\n  \
         \"worst_consecutive_overshoot_us\": {:.3},\n  \
         \"ctxt_switches\": {},\n  \
         \"late_wake_count\": {},\n  \"displacement_events\": {},\n  \
         \"max_event_consecutive_samples\": {},\n  \
         \"max_event_duration_us\": {:.3},\n  \
         \"max_event_peak_lag_us\": {:.3},\n  \
         \"wake_lag_us\": {{ \"min\": {:.3}, \"p50\": {:.3}, \"p99\": {:.3}, \
         \"p999\": {:.3}, \"max\": {:.3} }},\n  \
         \"spin_overshoot_count\": {},\n  \"spin_overshoot_max_us\": {:.3}\n}}\n",
        esc(&a.config_id),
        a.rate_hz,
        a.duration_s,
        a.spin_us,
        a.rate_hz as u64 * a.duration_s,
        s.min_us,
        s.p50_us,
        s.p99_us,
        s.p999_us,
        s.max_us,
        s.negatives,
        s.drift_us,
        s.misses,
        s.max_consecutive_misses,
        s.worst_consecutive_overshoot_us,
        json_ctxt_switches(Some(ctxt)),
        w.late_wake_count,
        w.displacement_events,
        w.max_event_consecutive_samples,
        w.max_event_duration_ns as f64 / NS_PER_US as f64,
        w.max_event_peak_lag_ns as f64 / NS_PER_US as f64,
        wl.min_us,
        wl.p50_us,
        wl.p99_us,
        wl.p999_us,
        wl.max_us,
        w.spin_overshoot_count,
        w.spin_overshoot_max_ns as f64 / NS_PER_US as f64,
    );
    fs::write(dir.join("metrics.json"), body)
}

fn main() {
    // The archive contract checker (§4.5, build step §9.1) is a subcommand, so
    // the probe's existing flag surface is untouched.
    let argv: Vec<String> = std::env::args().skip(1).collect();
    match argv.first().map(String::as_str) {
        Some("contract") => exit(contract::run(&argv[1..])),
        Some("producer") => exit(producer::run(&argv[1..])),
        Some("consumer") => exit(consumer::run(&argv[1..])),
        Some("analyze") => exit(analyze::run(&argv[1..])),
        Some("console") => exit(console::run(&argv[1..])),
        _ => {}
    }

    let a = parse_args();
    let period_ns = 1_000_000_000i64 / a.rate_hz as i64;
    let n = (a.rate_hz as u64 * a.duration_s) as usize;

    if a.dry_run {
        // The Buildkite batch smoke gate runs exactly this and requires exit 0.
        // Measurement and filesystem writes both stay out of this path.
        println!("replay-feed probe dry run");
        println!("  rate_hz      {}", a.rate_hz);
        println!("  duration_s   {}", a.duration_s);
        println!("  period_ns    {period_ns}");
        println!("  spin_us      {}", a.spin_us);
        println!(
            "  timer_slack_ns {}",
            a.timer_slack_ns
                .map(|v| v.to_string())
                .unwrap_or_else(|| "unset".to_string())
        );
        println!(
            "  stall_threshold_us {}",
            a.stall_threshold_us
                .map(|v| v.to_string())
                .unwrap_or_else(|| "unset".to_string())
        );
        println!(
            "  stall_trace  {}",
            a.stall_trace
                .as_deref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "unset".to_string())
        );
        println!("  n_samples    {n}");
        println!("  config_id    {}", a.config_id);
        println!("  out          {}", a.out.display());
        println!("no measurement performed, no files written; exiting 0");
        return;
    }

    if let Err(e) = fs::create_dir_all(&a.out) {
        eprintln!("error: cannot create {}: {e}", a.out.display());
        exit(1);
    }

    // Open the trace before anything else so a bad path fails early, while
    // there is still no artifact claiming a run happened.
    let mut stall_trace = match (a.stall_threshold_us, a.stall_trace.as_deref()) {
        (Some(us), Some(path)) => {
            let threshold_ns = (us * NS_PER_US as u64) as i64;
            match StallTrace::create(path, threshold_ns) {
                Ok(t) => Some(t),
                Err(e) => {
                    eprintln!("error: cannot open stall trace {}: {e}", path.display());
                    exit(1);
                }
            }
        }
        // parse_args already rejected mixed pairs; keep the match total.
        _ => None,
    };

    unsafe { signal(SIGTERM, on_term) };
    // Read-then-set happens before the first wake-up and before the first
    // run.json write, so even the "running" artifact carries the effective
    // slack. An absent flag leaves the inherited value in place.
    let slack = apply_timer_slack(a.timer_slack_ns);
    let ctx = context();
    if let Err(e) = write_run_json(&a.out, "running", &a, &ctx, &slack, "", None) {
        eprintln!("error: cannot write run.json: {e}");
        exit(1);
    }

    // Read as late as possible: everything between this read and the loop
    // would otherwise be charged to the measured window. The "running"
    // artifact reports null here on purpose — nothing has been measured yet.
    let ctxt_start = read_ctxt_switches();
    let origin = now_ns();
    let mut lags: Vec<i64> = Vec::with_capacity(n);
    let mut wake_lags: Vec<i64> = Vec::with_capacity(n);
    let mut wake_stats = WakeStats::default();
    let spin_ns = a.spin_us * NS_PER_US;
    let mut aborted = false;

    for i in 0..n {
        if TERM.load(Ordering::SeqCst) {
            aborted = true;
            break;
        }
        let target = origin + (i as i64) * period_ns;
        // The instant the sleep was asked to return at. With spin_us == 0 this
        // is exactly `target`, and the sleep call is unchanged.
        let scheduled_wake = target - spin_ns;
        sleep_until(scheduled_wake);
        // Taken immediately after the sleep returns and before the spin
        // begins. This is the only reading that can separate "the timer or
        // scheduler returned late" from "we woke on time and the spin loop
        // overshot". One extra clock_gettime per sample, outside the spin
        // loop: the spin body and the power-of-two pacing arithmetic are
        // untouched.
        let wake = now_ns();
        let wake_lag = wake - scheduled_wake;
        if a.spin_us > 0 {
            while now_ns() < target {
                std::hint::spin_loop();
            }
        }
        // One clock_gettime, bound to a name: the lag and the trace line must
        // describe the same instant, and the untraced path must not pay for a
        // second call.
        let now = now_ns();
        let lag = now - target;
        lags.push(lag);
        wake_lags.push(wake_lag);
        wake_stats.record(lag, wake_lag, now, spin_ns);
        if let Some(t) = stall_trace.as_mut() {
            t.record(i, lag, now, wake_lag);
        }
    }

    // First thing after the loop, before any filesystem work, so the delta is
    // the loop and not the artifact writing.
    let ctxt_end = read_ctxt_switches();
    if let Some(t) = stall_trace.as_mut() {
        t.finish();
    }
    let loadavg_end = read_trim("/proc/loadavg");
    let status = if aborted { "aborted" } else { "complete" };

    if lags.is_empty() {
        eprintln!("error: no samples collected ({status})");
        let _ = write_run_json(
            &a.out,
            status,
            &a,
            &ctx,
            &slack,
            &loadavg_end,
            Some(ctxt_start),
        );
        exit(1);
    }

    let summary = summarise(&lags, period_ns);
    let wake_lag_summary = summarise_wake_lags(&wake_lags);
    if let Err(e) = write_metrics(
        &a.out,
        &summary,
        &wake_stats,
        &wake_lag_summary,
        &a,
        ctxt_switch_delta(ctxt_start, ctxt_end),
    ) {
        eprintln!("error: cannot write metrics.json: {e}");
        exit(1);
    }
    if let Err(e) = write_run_json(
        &a.out,
        status,
        &a,
        &ctx,
        &slack,
        &loadavg_end,
        Some(ctxt_start),
    ) {
        eprintln!("error: cannot finalise run.json: {e}");
        exit(1);
    }

    println!(
        "{} {} samples  p50 {:.1}us  p99 {:.1}us  p999 {:.1}us  max {:.1}us  \
         misses {}  drift {:.1}us",
        status,
        lags.len(),
        summary.p50_us,
        summary.p99_us,
        summary.p999_us,
        summary.max_us,
        summary.misses,
        summary.drift_us
    );
    if aborted {
        exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PERIOD_NS: i64 = 1_000_000;

    #[test]
    fn healthy_run_reports_no_overshoot_not_the_running_sum() {
        // Regression: the accumulator used to reset only on a negative lag.
        // Linux clock_nanosleep(TIMER_ABSTIME) effectively never wakes early,
        // so the reset branch never ran and the field became the sum of every
        // sample's lag (1000 * 100 ns = 100 us) rather than a streak maximum.
        let lags = vec![100i64; 1000];
        let s = summarise(&lags, PERIOD_NS);
        // Under the miss-boundary reset every sample is in-period, so no
        // streak can span more than zero late wake-ups.
        assert_eq!(s.worst_consecutive_overshoot_us, 0.0);
        assert_ne!(
            s.worst_consecutive_overshoot_us, 100.0,
            "must not be the pre-fix running sum"
        );
        assert_eq!(s.misses, 0);
    }

    #[test]
    fn overshoot_is_the_sum_of_one_unbroken_miss_streak() {
        // Three consecutive misses (2 ms, 3 ms, 4 ms) bracketed by in-period
        // samples: the value must be the sum of just those three, and the
        // in-period samples must break the streak.
        let lags = [0i64, 0, 2_000_000, 3_000_000, 4_000_000, 0, 0];
        let s = summarise(&lags, PERIOD_NS);
        assert_eq!(s.misses, 3);
        assert_eq!(s.max_consecutive_misses, 3);
        // (2_000_000 + 3_000_000 + 4_000_000) ns / 1000 = 9000 us
        assert_eq!(s.worst_consecutive_overshoot_us, 9000.0);
    }

    #[test]
    fn timer_slack_round_trips_through_prctl() {
        // Timer slack is a *per-thread* attribute and libtest runs each test on
        // its own thread, so this does not leak into any other test. The test
        // thread has its own inherited slack, which is not ours to assume, so
        // read it before but assert only on the value read back after the set.
        let before = get_timer_slack_ns().expect("PR_GET_TIMERSLACK should succeed");
        set_timer_slack_ns(1_000).expect("PR_SET_TIMERSLACK should succeed");
        assert_eq!(
            get_timer_slack_ns().expect("PR_GET_TIMERSLACK should succeed"),
            1_000
        );
        let _ = before;
    }

    #[test]
    fn unset_flag_preserves_the_inherited_slack() {
        // No magic 50000: the kernel default is expected but not controlled,
        // so assert the relationship (nothing was imposed), not the number.
        let inherited = get_timer_slack_ns().expect("PR_GET_TIMERSLACK should succeed");
        let slack = apply_timer_slack(None);
        assert_eq!(slack.inherited_ns, slack.effective_ns);
        assert_eq!(
            get_timer_slack_ns().expect("PR_GET_TIMERSLACK should succeed"),
            inherited
        );
    }

    #[test]
    fn requested_slack_is_reported_as_effective() {
        let slack = apply_timer_slack(Some(2_000));
        assert_eq!(slack.effective_ns, 2_000);
    }

    /// The selection the loop actually makes, expressed over a whole vector so
    /// the boundary can be asserted as a set rather than one bool at a time.
    fn selected_indices(lags: &[i64], threshold_ns: i64) -> Vec<usize> {
        lags.iter()
            .enumerate()
            .filter(|&(_, &lag)| exceeds_threshold(lag, threshold_ns))
            .map(|(i, _)| i)
            .collect()
    }

    #[test]
    fn stall_filter_selects_exactly_the_lags_above_the_threshold() {
        let lags = [0i64, 99_999, 100_000, 250_000, 100_001, 1_458_000, 12];
        assert_eq!(
            selected_indices(&lags, 100_000),
            vec![3, 4, 5],
            "only 250us, 100.001us and 1458us exceed 100us"
        );
    }

    #[test]
    fn threshold_comparison_is_strictly_greater() {
        // Documented contract: a lag exactly at the threshold is in budget.
        // Changing this to `>=` would silently change every trace's row count.
        assert!(!exceeds_threshold(100_000, 100_000));
        assert!(exceeds_threshold(100_001, 100_000));
        // A zero threshold still ignores perfectly on-time samples.
        assert!(!exceeds_threshold(0, 0));
        assert!(exceeds_threshold(1, 0));
        // Negative lags (early wake-ups) are never stalls.
        assert!(!exceeds_threshold(-5_000, 0));
        // Nothing exceeds an unreachable threshold.
        assert!(selected_indices(&[0, 1_000_000, 5_000_000], i64::MAX).is_empty());
    }

    #[test]
    fn parses_a_realistic_proc_status_fragment() {
        // Shape copied from a real /proc/self/status: the keys sit among many
        // other lines, and the values are whitespace-padded.
        let fragment = "\
Name:\treplay-feed
State:\tS (sleeping)
Tgid:\t1
VmRSS:\t   3124 kB
voluntary_ctxt_switches:\t1234
nonvoluntary_ctxt_switches:\t0
";
        let c = parse_ctxt_switches(fragment);
        assert_eq!(c.voluntary, Some(1234));
        assert_eq!(c.nonvoluntary, Some(0));
    }

    #[test]
    fn empty_status_yields_nulls_not_zeros() {
        let c = parse_ctxt_switches("");
        assert_eq!(c.voluntary, None);
        assert_eq!(c.nonvoluntary, None);
        // Default is all-None, which is what read_ctxt_switches falls back to.
        assert_eq!(c, CtxtSwitches::default());
    }

    #[test]
    fn missing_or_malformed_key_yields_null_without_panicking() {
        // No ctxt lines at all (as in some sandboxed /proc).
        let c = parse_ctxt_switches("Name:\tprobe\nState:\tR\n");
        assert_eq!(c.voluntary, None);
        assert_eq!(c.nonvoluntary, None);

        // One key present, the other absent.
        let c = parse_ctxt_switches("voluntary_ctxt_switches: 7\n");
        assert_eq!(c.voluntary, Some(7));
        assert_eq!(c.nonvoluntary, None);

        // Key present but the value is not a number: still null, not zero.
        let c = parse_ctxt_switches("nonvoluntary_ctxt_switches: lots\n");
        assert_eq!(c.nonvoluntary, None);
    }

    #[test]
    fn delta_is_per_key_and_null_on_unknown_or_reversed() {
        let start = CtxtSwitches {
            voluntary: Some(100),
            nonvoluntary: Some(3),
        };
        let end = CtxtSwitches {
            voluntary: Some(140),
            nonvoluntary: Some(3),
        };
        let d = ctxt_switch_delta(start, end);
        assert_eq!(d.voluntary, Some(40));
        assert_eq!(d.nonvoluntary, Some(0));

        // A failed read at either end nulls that key only.
        let missing = CtxtSwitches::default();
        let d = ctxt_switch_delta(start, missing);
        assert_eq!(d.voluntary, None);
        assert_eq!(d.nonvoluntary, None);
        let d = ctxt_switch_delta(
            CtxtSwitches {
                voluntary: Some(10),
                nonvoluntary: None,
            },
            end,
        );
        assert_eq!(d.voluntary, Some(130));
        assert_eq!(d.nonvoluntary, None);

        // Counters going backwards means we are not comparing one thread.
        let d = ctxt_switch_delta(end, start);
        assert_eq!(d.voluntary, None);
    }

    #[test]
    fn empty_input_does_not_panic() {
        let s = summarise(&[], PERIOD_NS);
        assert_eq!(s.worst_consecutive_overshoot_us, 0.0);
        assert_eq!(s.misses, 0);
        assert_eq!(s.max_consecutive_misses, 0);
        assert_eq!(s.negatives, 0);
        assert_eq!(s.p50_us, 0.0);
        assert_eq!(s.drift_us, 0.0);
    }

    // ---- wake-path attribution -------------------------------------------

    const SPIN_NS: i64 = 5_000;

    /// Feed a synthetic series through the exact accumulator the loop uses.
    /// Monotonic timestamps advance one period per sample, as at 1 kHz.
    fn wake_stats_for(wake_lags: &[i64], lags: &[i64], spin_ns: i64) -> WakeStats {
        assert_eq!(wake_lags.len(), lags.len());
        let mut s = WakeStats::default();
        for i in 0..wake_lags.len() {
            s.record(lags[i], wake_lags[i], i as i64 * PERIOD_NS, spin_ns);
        }
        s
    }

    #[test]
    fn all_on_time_wakes_are_zero_events() {
        let s = wake_stats_for(&[100, 200, 50], &[200, 300, 150], SPIN_NS);
        assert_eq!(s.late_wake_count, 0);
        assert_eq!(s.displacement_events, 0);
        assert_eq!(s.max_event_consecutive_samples, 0);
        assert_eq!(s.max_event_duration_ns, 0);
        assert_eq!(s.max_event_peak_lag_ns, 0);
        // Every sample is on time, so all three are spin-loop samples.
        assert_eq!(s.spin_overshoot_count, 3);
    }

    #[test]
    fn one_isolated_late_wake_is_one_event_of_one_sample() {
        let s = wake_stats_for(&[100, 6_000, 100], &[150, 7_000, 160], SPIN_NS);
        assert_eq!(s.late_wake_count, 1);
        assert_eq!(s.displacement_events, 1);
        assert_eq!(s.max_event_consecutive_samples, 1);
        // A one-sample event spans zero wall time.
        assert_eq!(s.max_event_duration_ns, 0);
        assert_eq!(s.max_event_peak_lag_ns, 7_000);
    }

    #[test]
    fn five_consecutive_late_wakes_are_one_event_of_five_samples() {
        let wake_lags = [100, 6_000, 6_000, 6_000, 6_000, 6_000, 100];
        let lags = [150, 7_000, 7_100, 7_200, 7_300, 7_400, 160];
        let s = wake_stats_for(&wake_lags, &lags, SPIN_NS);
        assert_eq!(s.late_wake_count, 5);
        assert_eq!(s.displacement_events, 1);
        assert_eq!(s.max_event_consecutive_samples, 5);
        // First late sample is index 1, last is index 5: 4 periods = 4000 us.
        assert_eq!(s.max_event_duration_ns, 4 * PERIOD_NS);
        assert_eq!(s.max_event_peak_lag_ns, 7_400);
    }

    #[test]
    fn two_separated_runs_are_two_events() {
        let s = wake_stats_for(
            &[6_000, 100, 6_000, 100],
            &[7_000, 150, 7_100, 160],
            SPIN_NS,
        );
        assert_eq!(s.late_wake_count, 2);
        assert_eq!(s.displacement_events, 2);
        assert_eq!(s.max_event_consecutive_samples, 1);
    }

    #[test]
    fn late_wake_at_the_very_last_sample_is_not_dropped() {
        let s = wake_stats_for(&[100, 100, 6_000], &[150, 160, 7_000], SPIN_NS);
        assert_eq!(s.late_wake_count, 1);
        assert_eq!(s.displacement_events, 1);
        assert_eq!(s.max_event_consecutive_samples, 1);
        assert_eq!(s.max_event_peak_lag_ns, 7_000);
    }

    #[test]
    fn high_lag_with_an_on_time_wake_is_spin_overshoot_not_a_late_wake() {
        // The sleep returned before target (wake_lag < spin_ns), yet the
        // sample finished 1-2 ms late: that is the loop, not the wake path.
        let s = wake_stats_for(&[100, 200], &[1_000_000, 2_000_000], SPIN_NS);
        assert_eq!(s.late_wake_count, 0);
        assert_eq!(s.displacement_events, 0);
        assert_eq!(s.max_event_consecutive_samples, 0);
        assert_eq!(s.spin_overshoot_count, 2);
        assert_eq!(s.spin_overshoot_max_ns, 2_000_000);
    }

    // ---- stall trace CSV -------------------------------------------------

    #[test]
    fn csv_header_and_first_three_columns_cannot_move() {
        // Frozen contract: existing consumers do `awk -F, '{print $2, $3}'`.
        let header: Vec<&str> = STALL_TRACE_HEADER.split(',').collect();
        assert_eq!(&header[..3], &["index", "lag_ns", "monotonic_ns"]);
        assert_eq!(
            header,
            vec!["index", "lag_ns", "monotonic_ns", "wake_lag_ns", "catchup"]
        );

        let row = stall_row(7, 1_234, 9_999, 4_321, true);
        let cols: Vec<&str> = row.trim_end().split(',').collect();
        assert_eq!(&cols[..3], &["7", "1234", "9999"]);
        assert_eq!(cols[3], "4321", "wake_lag_ns is the trailing 4th column");
        assert_eq!(cols[4], "1", "catchup is the trailing 5th column");
    }

    #[test]
    fn catchup_marks_only_a_consecutive_continuation() {
        let path =
            std::env::temp_dir().join(format!("replay-feed-stall-test-{}.csv", std::process::id()));
        let mut t = StallTrace::create(&path, 100_000).expect("create trace");
        // under, first-of-run, continuation, break, new run
        t.record(0, 50_000, 0, 0);
        t.record(1, 200_000, 1, 0);
        t.record(2, 300_000, 2, 0);
        t.record(3, 50_000, 3, 0);
        t.record(4, 200_000, 4, 0);
        t.finish();

        let text = std::fs::read_to_string(&path).expect("read trace");
        let _ = std::fs::remove_file(&path);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], STALL_TRACE_HEADER);
        assert_eq!(lines[1], "1,200000,1,0,0");
        assert_eq!(lines[2], "2,300000,2,0,1");
        assert_eq!(lines[3], "4,200000,4,0,0");
    }
}
