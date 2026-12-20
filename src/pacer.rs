//! Pacing arithmetic and clock injection (build steps §9.2–§9.3).
//!
//! The pacing loop uses absolute `clock_nanosleep(CLOCK_MONOTONIC,
//! TIMER_ABSTIME)` and a target derived from the pacing timestamp (default
//! `ts_recv`, the archive's sort order). The arithmetic and the
//! sleep decision are testable with a fake clock; the end-to-end numbers come
//! from a real Aeron run (shape A has no fake-publisher seam).

#[cfg(test)]
use std::cell::{Cell, RefCell};

const CLOCK_MONOTONIC: i32 = 1;
const TIMER_ABSTIME: i32 = 1;
const PR_SET_TIMERSLACK: i32 = 29;
const PR_GET_TIMERSLACK: i32 = 30;

#[repr(C)]
#[derive(Copy, Clone, Default)]
struct Timespec {
    tv_sec: i64,
    tv_nsec: i64,
}

extern "C" {
    fn clock_gettime(clk: i32, tp: *mut Timespec) -> i32;
    fn clock_nanosleep(clk: i32, flags: i32, req: *const Timespec, rem: *mut Timespec) -> i32;
    fn prctl(option: i32, arg2: u64, arg3: u64, arg4: u64, arg5: u64) -> i32;
    fn __errno_location() -> *mut i32;
}

fn errno() -> i32 {
    unsafe { *__errno_location() }
}

/// Nanoseconds from `CLOCK_MONOTONIC`, the clock shared by the producer and
/// consumer processes in the same container.
pub fn monotonic_now_ns() -> i64 {
    let mut ts = Timespec::default();
    // clock_gettime(CLOCK_MONOTONIC) cannot fail for a valid clock id.
    unsafe { clock_gettime(CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec * 1_000_000_000 + ts.tv_nsec
}

pub fn get_timer_slack_ns() -> Result<u64, i32> {
    let r = unsafe { prctl(PR_GET_TIMERSLACK, 0, 0, 0, 0) };
    if r < 0 {
        Err(errno())
    } else {
        Ok(r as u64)
    }
}

pub fn set_timer_slack_ns(ns: u64) -> Result<(), i32> {
    let r = unsafe { prctl(PR_SET_TIMERSLACK, ns, 0, 0, 0) };
    if r < 0 {
        Err(errno())
    } else {
        Ok(())
    }
}

/// Absolute sleep. Returns the raw `clock_nanosleep` result: 0 slept to target,
/// EINTR interrupted.
pub fn clock_sleep_until_ns(target_ns: i64) -> i32 {
    let ts = Timespec {
        tv_sec: target_ns.div_euclid(1_000_000_000),
        tv_nsec: target_ns.rem_euclid(1_000_000_000),
    };
    unsafe { clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, std::ptr::null_mut()) }
}

/// Injected clock. Real runs use [`SystemClock`]; tests use [`FakeClock`].
pub trait Clock {
    fn now_ns(&self) -> i64;
    /// Sleep until absolute monotonic `target_ns`. Returns 0 on success.
    fn sleep_until(&self, target_ns: i64) -> i32;
}

#[derive(Copy, Clone, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ns(&self) -> i64 {
        monotonic_now_ns()
    }

    fn sleep_until(&self, target_ns: i64) -> i32 {
        clock_sleep_until_ns(target_ns)
    }
}

/// Deterministic clock for tests. `sleep_until` advances time to the target and
/// records every sleep request; optional `late_ns` models oversleep.
#[cfg(test)]
pub struct FakeClock {
    now: Cell<i64>,
    pub sleeps: RefCell<Vec<i64>>,
    late_ns: Cell<i64>,
}

#[cfg(test)]
impl FakeClock {
    pub fn new(start_ns: i64) -> Self {
        Self {
            now: Cell::new(start_ns),
            sleeps: RefCell::new(Vec::new()),
            late_ns: Cell::new(0),
        }
    }

    pub fn with_late_ns(start_ns: i64, late_ns: i64) -> Self {
        Self {
            now: Cell::new(start_ns),
            sleeps: RefCell::new(Vec::new()),
            late_ns: Cell::new(late_ns),
        }
    }
}

#[cfg(test)]
impl Clock for FakeClock {
    fn now_ns(&self) -> i64 {
        self.now.get()
    }

    fn sleep_until(&self, target_ns: i64) -> i32 {
        self.sleeps.borrow_mut().push(target_ns);
        let wake = target_ns.max(self.now.get()) + self.late_ns.get();
        self.now.set(wake);
        self.late_ns.set(0);
        0
    }
}

/// Pacing mode. `Unpaced` is `speed = ∞` (fire as fast as the consumer drains).
#[derive(Copy, Clone, Debug)]
pub enum Speed {
    Realtime(f64),
    Unpaced,
}

impl Speed {
    pub fn parse(s: &str) -> Result<Self, String> {
        if s.eq_ignore_ascii_case("inf") || s.eq_ignore_ascii_case("unpaced") {
            return Ok(Speed::Unpaced);
        }
        let v: f64 = s
            .parse()
            .map_err(|_| format!("invalid speed '{s}' (use a positive number or inf)"))?;
        if !v.is_finite() || v <= 0.0 {
            return Err(format!("speed must be > 0 and finite, or inf (got {s})"));
        }
        Ok(Speed::Realtime(v))
    }

    pub fn label(self) -> String {
        match self {
            Speed::Realtime(v) => format!("{v}"),
            Speed::Unpaced => "inf".to_string(),
        }
    }

    pub fn is_unpaced(self) -> bool {
        matches!(self, Speed::Unpaced)
    }
}

/// `target = t0 + (ts - ts_first) / speed` (design §1 / §7.2).
/// For `speed = ∞` the target is `t0` for every record (no sleep).
pub fn target_ns(t0_ns: i64, ts_first_ns: u64, ts_ns: u64, speed: Speed) -> i64 {
    match speed {
        Speed::Unpaced => t0_ns,
        Speed::Realtime(v) => {
            let delta = ts_ns as i128 - ts_first_ns as i128;
            let scaled = (delta as f64) / v;
            t0_ns + scaled.round() as i64
        }
    }
}

/// Result of waiting for one record's target instant.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct WaitResult {
    pub target_ns: i64,
    pub wake_ns: i64,
    /// Positive means the sleep returned after the target (oversleep / late wake).
    pub wake_lag_ns: i64,
    pub sleep_ret: i32,
}

/// Clock-injected pacer. Holds no transport state; the run loop calls it for
/// one record at a time and then offers the payload through Aeron directly.
pub struct Pacer<C: Clock> {
    clock: C,
    t0_ns: i64,
    ts_first_ns: u64,
    speed: Speed,
}

impl<C: Clock> Pacer<C> {
    pub fn new(clock: C, t0_ns: i64, ts_first_ns: u64, speed: Speed) -> Self {
        Self {
            clock,
            t0_ns,
            ts_first_ns,
            speed,
        }
    }

    pub fn clock(&self) -> &C {
        &self.clock
    }

    pub fn target_for(&self, ts_ns: u64) -> i64 {
        target_ns(self.t0_ns, self.ts_first_ns, ts_ns, self.speed)
    }

    /// Wait until this record's target. Unpaced mode does not sleep at all.
    pub fn wait_for(&self, ts_ns: u64) -> WaitResult {
        let target = self.target_for(ts_ns);
        let sleep_ret = if self.speed.is_unpaced() {
            0
        } else {
            self.clock.sleep_until(target)
        };
        let wake_ns = self.clock.now_ns();
        WaitResult {
            target_ns: target,
            wake_ns,
            wake_lag_ns: wake_ns - target,
            sleep_ret,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn realtime_targets_scale_from_first_timestamp() {
        let t0 = 10_000_000_000i64;
        let ts_first = 1_700_000_000_000_000_000u64;
        // One second of event time at speed 1 is one second of wall time.
        assert_eq!(
            target_ns(t0, ts_first, ts_first + 1_000_000_000, Speed::Realtime(1.0)),
            t0 + 1_000_000_000
        );
        // At speed 10 the same second is 100 ms.
        assert_eq!(
            target_ns(
                t0,
                ts_first,
                ts_first + 1_000_000_000,
                Speed::Realtime(10.0)
            ),
            t0 + 100_000_000
        );
        // First record is exactly t0.
        assert_eq!(target_ns(t0, ts_first, ts_first, Speed::Realtime(7.0)), t0);
    }

    #[test]
    fn unpaced_target_is_constant_t0_and_does_not_sleep() {
        let clock = FakeClock::new(5_000);
        let pacer = Pacer::new(clock, 5_000, 100, Speed::Unpaced);
        let a = pacer.wait_for(100);
        let b = pacer.wait_for(200);
        assert_eq!(a.target_ns, 5_000);
        assert_eq!(b.target_ns, 5_000);
        assert!(pacer.clock().sleeps.borrow().is_empty());
    }

    #[test]
    fn realtime_pacer_uses_absolute_sleep_targets() {
        let clock = FakeClock::new(1_000_000);
        let pacer = Pacer::new(clock, 1_000_000, 10_000, Speed::Realtime(2.0));
        // ts delta 2ms / speed 2 = 1ms offset -> target t0 + 1ms = 2_000_000.
        let w = pacer.wait_for(10_000 + 2_000_000);
        assert_eq!(w.target_ns, 2_000_000);
        assert_eq!(*pacer.clock().sleeps.borrow(), vec![2_000_000]);
        assert_eq!(w.wake_ns, 2_000_000);
        assert_eq!(w.wake_lag_ns, 0);
    }

    #[test]
    fn late_wake_is_reported_as_positive_overshoot() {
        let clock = FakeClock::with_late_ns(0, 250);
        let pacer = Pacer::new(clock, 0, 0, Speed::Realtime(1.0));
        let w = pacer.wait_for(1_000);
        assert_eq!(w.target_ns, 1_000);
        assert_eq!(w.wake_ns, 1_250);
        assert_eq!(w.wake_lag_ns, 250);
    }

    #[test]
    fn speed_parsing_accepts_inf_and_rejects_zero_or_negative() {
        assert!(matches!(Speed::parse("inf").unwrap(), Speed::Unpaced));
        assert!(matches!(Speed::parse("unpaced").unwrap(), Speed::Unpaced));
        assert!(matches!(
            Speed::parse("2.5").unwrap(),
            Speed::Realtime(v) if (v - 2.5).abs() < f64::EPSILON
        ));
        assert!(Speed::parse("0").is_err());
        assert!(Speed::parse("-1").is_err());
        assert!(Speed::parse("NaN").is_err());
    }
}
