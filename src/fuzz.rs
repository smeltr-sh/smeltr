//! What every seeded fuzzer shares: a PRNG, the loop over a seed range, and the check that every option the fuzzer
//! knows was reached.
//!
//! A fuzzer runs a seed range in `cargo test`. A failure names its seed: `SMELTR_FUZZ_SEED=n` runs seed `n` alone,
//! `SMELTR_FUZZ_SEEDS=n` runs `n` seeds rather than the fuzzer's default, and `SMELTR_FUZZ_ROUND=n` runs the range moved
//! on by `n` times its length. Round 0 is the range itself, and no two rounds share a seed.
//!
//! Test-only and std-only: the crate's unit tests reach it as `crate::fuzz`, and `tests/harness` and the `smeltr`
//! binary's tests compile this same file as their own `fuzz`, so it can name nothing from any of them.

use std::collections::BTreeSet;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};

/// xorshift64*. A state of 0 gives 0 forever, so `seeded` is the way to start one from any seed.
pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    /// A generator for `seed`, 0 included.
    pub(crate) fn seeded(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1)
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545F4914F6CDD1D)
    }

    /// In `0..n`. `n` must not be 0.
    pub(crate) fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    /// An index into a list of `len`, or `None` when it is empty. It draws once either way, so a list whose length
    /// timing decides leaves the draws after it as they were.
    pub(crate) fn index(&mut self, len: usize) -> Option<usize> {
        let x = self.next_u64();
        (len > 0).then(|| (x % len as u64) as usize)
    }

    pub(crate) fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }

    pub(crate) fn chance(&mut self, one_in: usize) -> bool {
        self.below(one_in) == 0
    }
}

/// Whether the seeds run are expected to reach every option. One replayed seed is not, and neither is a round past 0:
/// each fuzzer's range was chosen to reach them all, and the seeds after it may miss one.
pub(crate) fn expects_coverage() -> bool {
    env_u64("SMELTR_FUZZ_SEED").is_none() && env_u64("SMELTR_FUZZ_ROUND").unwrap_or(0) == 0
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|s| s.parse().ok())
}

/// The seeds to run: `default`, or what `SMELTR_FUZZ_SEED`, `SMELTR_FUZZ_SEEDS` and `SMELTR_FUZZ_ROUND` ask for in its
/// place.
pub(crate) fn seeds(default: Range<u64>) -> Range<u64> {
    if let Some(n) = env_u64("SMELTR_FUZZ_SEED") {
        return n..n + 1;
    }
    let count = env_u64("SMELTR_FUZZ_SEEDS").unwrap_or(default.end - default.start);
    round(default.start, count, env_u64("SMELTR_FUZZ_ROUND").unwrap_or(0))
}

/// Round `n` of the range of `count` seeds from `start`.
fn round(start: u64, count: u64, n: u64) -> Range<u64> {
    let start = start + n * count;
    start..start + count
}

/// Runs `check` on each of `seeds(default)` and fails naming every seed that returned an error or panicked, not only
/// the first.
pub(crate) fn run(default: Range<u64>, mut check: impl FnMut(u64) -> Result<(), String>) {
    let seeds = seeds(default);
    let total = seeds.end - seeds.start;
    let failures: Vec<String> = seeds.filter_map(|seed| outcome(seed, &mut check).err()).collect();
    assert_passed(total, &failures);
}

/// Runs `check` on each of `seeds(default)` as [`run`] does, but on every hardware thread at once, so the seeds must
/// share nothing. Returns what each seed answered, in seed order, once every seed has passed.
pub(crate) fn run_parallel<T: Send>(default: Range<u64>, check: impl Fn(u64) -> Result<T, String> + Sync) -> Vec<T> {
    run_parallel_on(hardware_threads(), default, check)
}

/// [`run_parallel`] on `threads` threads, which may be more than the hardware has: for seeds that spend most of their
/// time waiting.
pub(crate) fn run_parallel_on<T: Send>(
    threads: usize,
    default: Range<u64>,
    check: impl Fn(u64) -> Result<T, String> + Sync,
) -> Vec<T> {
    parallel(threads, seeds(default), check)
}

/// How many threads this machine runs at once.
pub(crate) fn hardware_threads() -> usize {
    std::thread::available_parallelism().map_or(1, usize::from)
}

/// Runs `check` on exactly `seeds`, on `threads` threads, as [`run_parallel_on`] does, whatever `SMELTR_FUZZ_SEED`,
/// `SMELTR_FUZZ_SEEDS` and `SMELTR_FUZZ_ROUND` ask for.
fn parallel<T: Send>(threads: usize, seeds: Range<u64>, check: impl Fn(u64) -> Result<T, String> + Sync) -> Vec<T> {
    let total = seeds.end - seeds.start;
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    let mut outcomes: Vec<(u64, Result<T, String>)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    let mut ran = Vec::new();
                    loop {
                        let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if seed >= seeds.end {
                            return ran;
                        }
                        ran.push((seed, outcome(seed, &check)));
                    }
                })
            })
            .collect();
        // A seed's panic is caught in `outcome`, so a worker ends only by running out of seeds.
        workers
            .into_iter()
            .flat_map(|w| w.join().expect("a worker panicked"))
            .collect()
    });
    outcomes.sort_by_key(|(seed, _)| *seed);
    let mut passed = Vec::new();
    let mut failures = Vec::new();
    for (_, outcome) in outcomes {
        match outcome {
            Ok(value) => passed.push(value),
            Err(why) => failures.push(why),
        }
    }
    assert_passed(total, &failures);
    passed
}

/// What `check` answered for `seed`, or why it failed, which names the seed.
fn outcome<T>(seed: u64, check: impl FnOnce(u64) -> Result<T, String>) -> Result<T, String> {
    match catch_unwind(AssertUnwindSafe(|| check(seed))) {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(why)) => Err(format!("seed {seed}: {why}")),
        Err(panic) => {
            let why = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("");
            Err(format!("seed {seed} panicked: {why}"))
        }
    }
}

/// Fails when `failures`, from `total` seeds, is not empty, naming each.
fn assert_passed(total: u64, failures: &[String]) {
    assert!(
        failures.is_empty(),
        "{} of {total} seeds failed:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

/// The options a fuzzer knows, and which of them its seeds reached.
pub(crate) struct Coverage {
    expected: BTreeSet<String>,
    reached: BTreeSet<String>,
}

impl Coverage {
    pub(crate) fn new<S: Into<String>>(expected: impl IntoIterator<Item = S>) -> Coverage {
        Coverage {
            expected: expected.into_iter().map(Into::into).collect(),
            reached: BTreeSet::new(),
        }
    }

    pub(crate) fn reach(&mut self, name: impl Into<String>) {
        self.reached.insert(name.into());
    }

    /// The options no seed reached, in order.
    pub(crate) fn missed(&self) -> Vec<&str> {
        self.expected.difference(&self.reached).map(String::as_str).collect()
    }

    /// Fails, naming each option no seed reached, when the seeds are expected to reach them all.
    pub(crate) fn assert_complete(&self) {
        if !expects_coverage() {
            return;
        }
        let missed = self.missed();
        assert!(missed.is_empty(), "no seed reached {}", missed.join(", "));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_follow_each_other_and_share_no_seed() {
        assert_eq!(round(1, 1200, 0), 1..1201);
        assert_eq!(round(1, 1200, 1), 1201..2401);
        assert_eq!(round(1, 1200, 2), 2401..3601);
    }

    #[test]
    fn a_parallel_run_runs_the_seeds_the_environment_asks_for() {
        assert_eq!(run_parallel(0..5, Ok), seeds(0..5).collect::<Vec<_>>());
    }

    #[test]
    fn a_parallel_run_answers_what_each_seed_answered_in_seed_order() {
        assert_eq!(
            parallel(hardware_threads(), 0..20, |seed| Ok(seed * 2)),
            (0..20).map(|s| s * 2).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_parallel_run_runs_its_seeds_at_once() {
        // Uses more threads than any machine this runs on has, as for seeds that wait. The barrier opens only when
        // every seed waits on it at once, so this passes only if the seeds run at once; otherwise it hangs.
        let threads = hardware_threads() + 8;
        let together = std::sync::Barrier::new(threads);
        parallel(threads, 0..threads as u64, |_| Ok(together.wait()));
    }

    #[test]
    fn a_parallel_run_fails_naming_every_seed_that_failed_or_panicked() {
        let run = catch_unwind(|| {
            parallel(hardware_threads(), 0..6, |seed| match seed {
                1 | 3 => Err("wrong".to_string()),
                4 => panic!("broke"),
                _ => Ok(()),
            })
        });
        let failed = run.unwrap_err();
        let why = failed.downcast_ref::<String>().unwrap();
        assert!(why.starts_with("3 of 6 seeds failed"), "{why}");
        for seed in ["seed 1: wrong", "seed 3: wrong", "seed 4 panicked: broke"] {
            assert!(why.contains(seed), "{seed} in {why}");
        }
    }
}
