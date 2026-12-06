//! replay-feed timing probe (spike, disposable).
//!
//! Measures absolute-clock wake-up accuracy for the replay-feed pacing loop.
//! See projects/replay-feed/replay-feed-host-execution-spike-order.md §2.
//!
//! No third-party crates by design: the repo builds with `cargo build --locked`
//! in both the Dockerfile and Buildkite, so adding `libc` would mean writing a
//! registry checksum into Cargo.lock by hand. A handful of `extern "C"`
//! declarations is cheaper, and it keeps the lockfile honest.

use std::fs;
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
    out: PathBuf,
    config_id: String,
    dry_run: bool,
}

const USAGE: &str = "\
replay-feed timing probe (spike)

USAGE:
  replay-feed --rate-hz <hz> --duration-s <s> --out <dir> [--spin-us <us>]
              [--timer-slack-ns <ns>] [--config-id <id>]
  replay-feed --dry-run        print parameters, measure nothing, exit 0
  replay-feed --help

--timer-slack-ns pins the per-thread timer slack in nanoseconds (1..=1000000000).
When omitted, the inherited kernel default is recorded and left untouched.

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
        out: PathBuf::new(),
        config_id: "unknown".to_string(),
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
    let mut sp = SchedParam::default();
    // pid 0 means "the calling process".
    let policy = unsafe { sched_getscheduler(0) };
    unsafe { sched_getparam(0, &mut sp) };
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
         \"loadavg_end\": \"{}\"\n}}\n",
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

fn write_metrics(dir: &Path, s: &Summary, a: &Args) -> std::io::Result<()> {
    let body = format!(
        "{{\n  \"config_id\": \"{}\",\n  \"params\": {{ \"rate_hz\": {}, \
         \"duration_s\": {}, \"spin_us\": {}, \"n_samples\": {} }},\n  \
         \"lag_us\": {{ \"min\": {:.3}, \"p50\": {:.3}, \"p99\": {:.3}, \
         \"p999\": {:.3}, \"max\": {:.3} }},\n  \"negative_lag_count\": {},\n  \
         \"drift_us\": {:.3},\n  \"misses\": {},\n  \"max_consecutive_misses\": {},\n  \
         \"worst_consecutive_overshoot_us\": {:.3}\n}}\n",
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
    );
    fs::write(dir.join("metrics.json"), body)
}

fn main() {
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

    unsafe { signal(SIGTERM, on_term) };
    // Read-then-set happens before the first wake-up and before the first
    // run.json write, so even the "running" artifact carries the effective
    // slack. An absent flag leaves the inherited value in place.
    let slack = apply_timer_slack(a.timer_slack_ns);
    let ctx = context();
    if let Err(e) = write_run_json(&a.out, "running", &a, &ctx, &slack, "") {
        eprintln!("error: cannot write run.json: {e}");
        exit(1);
    }

    let origin = now_ns();
    let mut lags: Vec<i64> = Vec::with_capacity(n);
    let mut aborted = false;

    for i in 0..n {
        if TERM.load(Ordering::SeqCst) {
            aborted = true;
            break;
        }
        let target = origin + (i as i64) * period_ns;
        if a.spin_us > 0 {
            sleep_until(target - a.spin_us * NS_PER_US);
            while now_ns() < target {
                std::hint::spin_loop();
            }
        } else {
            sleep_until(target);
        }
        lags.push(now_ns() - target);
    }

    let loadavg_end = read_trim("/proc/loadavg");
    let status = if aborted { "aborted" } else { "complete" };

    if lags.is_empty() {
        eprintln!("error: no samples collected ({status})");
        let _ = write_run_json(&a.out, status, &a, &ctx, &slack, &loadavg_end);
        exit(1);
    }

    let summary = summarise(&lags, period_ns);
    if let Err(e) = write_metrics(&a.out, &summary, &a) {
        eprintln!("error: cannot write metrics.json: {e}");
        exit(1);
    }
    if let Err(e) = write_run_json(&a.out, status, &a, &ctx, &slack, &loadavg_end) {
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
}
