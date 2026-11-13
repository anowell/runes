//! Opt-in timing counters for the exchange (rn-esd review finding 12): with
//! `RUNES_PROFILE` set, [`time`] adds each phase's wall time to a
//! per-thread counter and [`dump`] prints them to stderr, one line per
//! phase: `runes-profile <phase> <ms> <calls>`. Off, a phase costs one
//! check of a cached flag.

use std::cell::RefCell;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

fn enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("RUNES_PROFILE").is_some_and(|v| !v.is_empty()))
}

thread_local! {
    static PHASES: RefCell<Vec<(&'static str, Duration, u64)>> = const { RefCell::new(Vec::new()) };
}

/// Run `f`, adding its wall time to `phase` when profiling is on.
pub fn time<R>(phase: &'static str, f: impl FnOnce() -> R) -> R {
    if !enabled() {
        return f();
    }
    let started = Instant::now();
    let out = f();
    add(phase, started.elapsed());
    out
}

fn add(phase: &'static str, took: Duration) {
    PHASES.with(|p| {
        let mut p = p.borrow_mut();
        match p.iter_mut().find(|(n, _, _)| *n == phase) {
            Some(entry) => {
                entry.1 += took;
                entry.2 += 1;
            }
            None => p.push((phase, took, 1)),
        }
    });
}

/// Sequential phases: each [`Clock::lap`] adds the time since the last lap
/// (or since [`clock`]) to its phase.
pub struct Clock(Option<Instant>);

pub fn clock() -> Clock {
    Clock(enabled().then(Instant::now))
}

impl Clock {
    pub fn lap(&mut self, phase: &'static str) {
        if let Some(last) = self.0 {
            let now = Instant::now();
            add(phase, now - last);
            self.0 = Some(now);
        }
    }
}

/// Print this thread's counters to stderr and clear them.
pub fn dump() {
    if !enabled() {
        return;
    }
    PHASES.with(|p| {
        for (name, took, calls) in p.borrow_mut().drain(..) {
            eprintln!(
                "runes-profile {name} {:.1} {calls}",
                took.as_secs_f64() * 1000.0
            );
        }
    });
}

#[cfg(test)]
mod tests {
    #[test]
    fn time_returns_the_closures_value() {
        assert_eq!(super::time("test", || 7), 7);
        super::dump();
    }
}
