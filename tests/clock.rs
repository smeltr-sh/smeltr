//! The clock every speed row runs on, smeltr's connectors and the engines alike: a run warms until its speed holds and,
//! for the worker, until the store its sources fill has settled, then is timed for `TIMED` in slices, and a slice far
//! from the others makes the run invalid. A finite input is sized from the speed of the run before it, so it lasts
//! until the clock stops.

use std::time::{Duration, Instant};

/// How long a run is timed, from the end of its warm-up.
pub(crate) const TIMED: Duration = Duration::from_secs(30);

/// Each run warms for at least this long, and for a tenth of its records if that takes longer: the JVM engines compile
/// their hot paths as they run.
const WARM: Duration = Duration::from_secs(20);

/// After `WARM`, a run warms on until a `STEADY` window delivers within `STEADY_WITHIN` of the window before, or for
/// `MOST_WARM` in all: a JVM engine on few cores compiles while it competes for them. A plateau the run leaves while it
/// is timed makes it invalid (`SLICE_WITHIN`).
const STEADY: Duration = Duration::from_secs(5);
const STEADY_WITHIN: f64 = 0.05;
pub(crate) const MOST_WARM: Duration = Duration::from_secs(120);

/// Whether `now`, the speed of one `STEADY` window, is within `STEADY_WITHIN` of `before`, the window before it.
pub(crate) fn steady(before: f64, now: f64) -> bool {
    before > 0.0 && (now - before).abs() <= STEADY_WITHIN * before
}

/// Returns true when the bytes the worker's store holds changed by no more than `STEADY_WITHIN` of its `size` between
/// `before` and `now`, which are one `STEADY` window apart. A full store and an empty one have settled; one still
/// filling has not.
fn settled(before: u64, now: u64, size: u64) -> bool {
    now.abs_diff(before) as f64 <= STEADY_WITHIN * size as f64
}

/// A run is timed in slices this long, and is invalid when one is more than `SLICE_WITHIN` above or below the median
/// slice: a stall or a swing would otherwise only lower the run's average.
const SLICE: Duration = Duration::from_secs(10);
const SLICE_WITHIN: f64 = 0.2;

/// A timed slice past `SLICE_WITHIN` of the median slice.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Swung {
    /// Which slice of the timed run, from 1.
    pub slice: usize,
    /// Its speed and the median slice's, in input records a second.
    pub speed: f64,
    pub median: f64,
}

impl Swung {
    /// Why `run` is invalid.
    pub fn why(&self, run: &str) -> String {
        format!(
            "{run} is invalid: its timed slice {} ran at {:.0} records/s, {:.0}% of the median slice's {:.0} records/s",
            self.slice,
            self.speed,
            self.speed / self.median * 100.0,
            self.median
        )
    }
}

/// The middle one of `speeds`, or the faster of the middle two; `None` when `speeds` is empty.
fn median(speeds: &[f64]) -> Option<f64> {
    let mut sorted = speeds.to_vec();
    sorted.sort_by(f64::total_cmp);
    sorted.get(sorted.len() / 2).copied()
}

/// The slice of `slices`, each a timed slice's speed, furthest from their median, if it is past `SLICE_WITHIN` of it.
pub(crate) fn swung(slices: &[f64]) -> Option<Swung> {
    let median = median(slices)?;
    // A slice that moved while the median slice moved nothing is as far off as a slice can be.
    let off = |s: f64| {
        if median > 0.0 {
            (s - median).abs() / median
        } else if s > 0.0 {
            f64::INFINITY
        } else {
            0.0
        }
    };
    let (i, &speed) = slices
        .iter()
        .enumerate()
        .max_by(|a, b| off(*a.1).total_cmp(&off(*b.1)))?;
    (off(speed) > SLICE_WITHIN).then_some(Swung {
        slice: i + 1,
        speed,
        median,
    })
}

/// Records a finite input holds for the first run of a case, with no run before it to foretell its speed. A run fast
/// enough to deliver them all before its clock stops runs again on its own speed ([`again`]).
pub(crate) const FIRST_ROWS: u64 = 100_000;

/// What a run gives a later run of its case to size its input by: it read `rate` input records a second after a warm-up
/// of `warm`. A run whose input ran out records the speed it sustained, and `WARM` as `warm`, so the later run is sized
/// for the short warm-up.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Speed {
    pub rate: f64,
    pub warm: Duration,
}

/// The records a finite input holds for a run, from `last`, an earlier run of the same case: what [`seeded`] gives at
/// its speed, and `FIRST_ROWS` with no run before it. The speed is taken as it was, however many cores each run has: an
/// input too small costs a rerun, and one sized for a scaling the case lacks takes longer to load than to read.
pub(crate) fn foretold(last: Option<Speed>) -> u64 {
    last.map_or(FIRST_ROWS, |Speed { rate, warm }| seeded(rate, warm))
}

/// The records a run reads at `speed` input records a second over a warm-up of `warm` plus one `STEADY` window and
/// `TIMED`, with `SEEDED_MARGIN` more, so that its finite input lasts until its clock stops.
pub(crate) fn seeded(speed: f64, warm: Duration) -> u64 {
    (speed * SEEDED_MARGIN * (warm + STEADY + TIMED).as_secs_f64()) as u64
}

/// The extra share of records a finite input holds beyond what its speed gives over its run, since a run can outlast
/// or outpace that: each slice ends on the first poll after `SLICE`, and no two runs go at one speed.
const SEEDED_MARGIN: f64 = 1.25;

/// The size of the input `run` reruns on after its finite input of `rows` ran out before its clock stopped on try
/// `tries`. It is `sized` of [`seeded`] at the speed the run `sustained`. The first rerun sizes for `WARM`, or
/// for `MOST_WARM` if `WARM` gives no more than `rows`. The second sizes for `MOST_WARM`. It fails on a third try, or
/// when the rerun would hold no more than `rows`.
pub(crate) fn again(
    run: &str,
    tries: usize,
    sustained: f64,
    rows: u64,
    sized: impl Fn(u64) -> u64,
) -> Result<u64, String> {
    let warms = [WARM, MOST_WARM];
    if tries > warms.len() {
        return Err(format!(
            "{run}'s input of {rows} records ran out again before its clock stopped"
        ));
    }
    (warms[tries - 1..].iter())
        .map(|warm| sized(seeded(sustained, *warm)))
        .find(|more| *more > rows)
        .ok_or_else(|| {
            format!(
                "{run}'s input of {rows} records ran out before its clock stopped, and the speed it sustained, \
                 {sustained:.0} records/s, would not hold more records"
            )
        })
}

/// The speed a run whose input ran out reports: its median window's (`sustained`), or if more, the records it delivered
/// per second over the whole run (`records` over `took`). An input can run out before its first window starts, as when
/// one stored object holds it all.
pub(crate) fn ran_out_at(sustained: f64, records: f64, took: Duration) -> f64 {
    sustained.max(records / took.as_secs_f64())
}

/// How a run ended: timed for `TIMED`, giving `T`, or out of input before its clock stopped, which leaves no speed to
/// report.
pub(crate) enum Ran<T> {
    Timed(T),
    /// What [`ran_out_at`] gives: the speed of the median window, or of the whole run if that is faster, in input
    /// records a second.
    RanOut {
        sustained: f64,
    },
}

/// What the clock reads of a run.
pub(crate) struct Gauge<'a> {
    /// The records delivered so far.
    pub count: &'a dyn Fn() -> u64,
    /// Records delivered for each input record.
    pub kept: f64,
    /// The records delivered once a finite input has run out; `u64::MAX` for one that never runs out.
    pub most: u64,
    /// The count moves a whole file at a time, one file each interval given here, so a window or a slice of it is no
    /// speed to compare: the run warms without the steady check, and is timed from one commit to the first commit
    /// `TIMED` or more later, so its clock spans whole intervals.
    pub stepped: Option<Duration>,
    /// For a run whose speed changes once its worker's store is full: the bytes the store holds, and its size. The
    /// run warms on until the store has [`settled`].
    pub held: Option<&'a dyn Fn() -> (u64, u64)>,
}

/// What the clock measured of a run, with what `snapshot` gave as its timing began (`from`) and ended (`to`).
pub(crate) struct Clocked<S> {
    /// When the run began warming.
    pub began: Instant,
    /// From `began` to the start of its timing.
    pub warm: Duration,
    /// Records delivered while it was timed.
    pub records: u64,
    pub swung: Option<Swung>,
    /// Its input ran out before its clock stopped.
    pub ran_out: bool,
    /// The speed of its median window or slice, or of its timing if that is faster, in input records a second.
    pub sustained: f64,
    pub from: S,
    pub to: S,
}

/// Times `run` by `gauge`: it warms through `warm` records, and on until a `STEADY` window holds, then is timed for
/// `TIMED`, or until its input runs out. `each` runs between reads of the count, to check on the run and pace the reads.
pub(crate) fn clock<S>(
    run: &str,
    warm: u64,
    gauge: &Gauge,
    each: &mut dyn FnMut(),
    mut snapshot: impl FnMut() -> S,
) -> Clocked<S> {
    let count = gauge.count;
    let began = Instant::now();
    crate::wait_for(
        &format!("{run} warming"),
        (warm as f64 * gauge.kept) as u64,
        count,
        &mut *each,
    );
    let left = || count() < gauge.most;
    // The speed `count` grew at over `during`, in input records a second, ending early once the input ran out.
    let speed = |during: Duration, each: &mut dyn FnMut()| {
        let (from, at) = (count(), Instant::now());
        while at.elapsed() < during && left() {
            std::thread::sleep(Duration::from_millis(100));
            each();
        }
        // A disk filling up would slow the run, not the engine.
        crate::enough_disk(run);
        (count() - from) as f64 / gauge.kept / at.elapsed().as_secs_f64()
    };
    let (mut speeds, mut before) = (Vec::new(), None);
    let mut held = gauge.held.map(|read| read());
    let mut ran_out = loop {
        let now = speed(STEADY, &mut *each);
        speeds.push(now);
        if !left() {
            break true;
        }
        let was = held;
        held = gauge.held.map(|read| read());
        let settled = was
            .zip(held)
            .is_none_or(|((was, _), (now, size))| settled(was, now, size));
        let warmed =
            began.elapsed() >= WARM && settled && (gauge.stepped.is_some() || before.is_some_and(|b| steady(b, now)));
        if warmed || began.elapsed() >= MOST_WARM {
            break false;
        }
        before = Some(now);
    };
    // A stepped run is timed from a commit, so its clock spans whole intervals.
    if let Some(interval) = gauge.stepped {
        ran_out = ran_out || commit(run, count, interval, &left, &mut *each);
    }
    let (at, counted, from) = (Instant::now(), count(), snapshot());
    // A stepped run takes no slices, so none swings.
    let mut slices: Vec<f64> = Vec::new();
    while !ran_out && at.elapsed() < TIMED {
        match gauge.stepped {
            Some(interval) => ran_out = commit(run, count, interval, &left, &mut *each),
            None => {
                let now = speed(SLICE, &mut *each);
                ran_out = !left();
                slices.push(now);
            }
        }
    }
    let (wall, records, to) = (at.elapsed(), count() - counted, snapshot());
    speeds.extend(&slices);
    Clocked {
        began,
        warm: at - began,
        records,
        swung: swung(&slices),
        ran_out,
        sustained: (median(&speeds).unwrap_or(0.0)).max(records as f64 / gauge.kept / wall.as_secs_f64()),
        from,
        to,
    }
}

/// Waits for the next commit of a count that moves a file at a time, one each `interval`, and returns whether the input
/// ran out first. A commit moves the count after it has been still for a fifth of an interval, or a whole interval
/// after the last commit: a destination that commits so often that the count never rests still commits each interval.
fn commit(
    run: &str,
    count: &dyn Fn() -> u64,
    interval: Duration,
    left: &dyn Fn() -> bool,
    each: &mut dyn FnMut(),
) -> bool {
    // A disk filling up would slow the run, not the engine.
    crate::enough_disk(run);
    let (mut n, mut moved, since) = (count(), Instant::now(), Instant::now());
    loop {
        if !left() {
            return true;
        }
        each();
        std::thread::sleep(Duration::from_millis(5));
        let now = count();
        if now != n {
            if moved.elapsed() > interval / 5 || since.elapsed() >= interval {
                return false;
            }
            (n, moved) = (now, Instant::now());
        }
        assert!(
            moved.elapsed() < crate::PATIENCE,
            "{run}: no commit for {:?}",
            crate::PATIENCE
        );
    }
}

/// What a timed run gives the next run of its subject, to size that run's input by; `None` when it gives nothing.
pub(crate) trait Paced {
    fn speed(&self) -> Option<Speed>;
}

/// How a benchmark runs its rows: each subject at each count of hardware threads, once a round.
pub(crate) struct Sweep {
    pub threads: Vec<usize>,
    pub rounds: usize,
}

impl Sweep {
    /// Returns the sweep `BENCH_THREADS` and `BENCH_ROUNDS` set, or `threads` and `rounds` when one is unset. Each
    /// thread count is whole cores of `per_core` hardware threads.
    pub fn from_env(per_core: usize, threads: Vec<usize>, rounds: usize) -> Sweep {
        let threads = std::env::var("BENCH_THREADS").map_or(threads, |t| {
            (t.split(','))
                .map(|n| n.trim().parse().expect("BENCH_THREADS is a list of numbers"))
                .collect()
        });
        for n in &threads {
            assert!(
                *n > 0 && n.is_multiple_of(per_core),
                "BENCH_THREADS: {n} is not whole cores of {per_core} threads"
            );
        }
        let rounds = std::env::var("BENCH_ROUNDS").map_or(rounds, |r| r.parse().expect("BENCH_ROUNDS is a number"));
        Sweep { threads, rounds }
    }

    /// Runs every subject of `cases` at each thread count, each round, and gives `done` each run's result as it ends. A
    /// case's subjects run one after another at each thread count. An odd round runs the thread counts the other way,
    /// and round `r` starts each case at its subject `r`, counting around, so a host that slows as it warms costs each
    /// subject and thread count alike. `name` names a subject's run at a thread count in a round, `time` runs one on so
    /// many records, and `sized` makes a finite input's size one the subject can hold.
    pub fn run<S: Copy, T: Paced>(
        &self,
        cases: &[Vec<S>],
        name: impl Fn(S, usize, usize) -> String,
        sized: impl Fn(S, u64) -> u64,
        mut time: impl FnMut(S, &str, u64, usize) -> Result<Ran<T>, String>,
        mut done: impl FnMut(S, usize, Result<T, String>),
    ) {
        // Each subject, by its case and its place in it, at a thread count, and the speed it gave.
        let mut speeds: Vec<((usize, usize), usize, Speed)> = Vec::new();
        for round in 0..self.rounds {
            let mut threads = self.threads.clone();
            if round % 2 == 1 {
                threads.reverse();
            }
            for (c, case) in cases.iter().enumerate() {
                for &n in &threads {
                    for i in (0..case.len()).map(|i| (i + round) % case.len()) {
                        let s = case[i];
                        // `max_by_key` returns the last of equal keys, so this is the subject's last run at these
                        // threads, or else its last run at any.
                        let runs = speeds.iter().filter(|p| p.0 == (c, i));
                        let last = runs.max_by_key(|p| p.1 == n).map(|p| p.2);
                        let mut records = sized(s, foretold(last));
                        let named = name(s, n, round);
                        let mut tries = 0;
                        let result = loop {
                            // A rerun is a run of its own, with its own topic, table or bucket and its own group:
                            // the last run's engine was stopped without leaving its group, and Kafka refuses a commit
                            // to a group that still has members.
                            let run = match tries {
                                0 => named.clone(),
                                _ => format!("{named}-{tries}"),
                            };
                            tries += 1;
                            let sustained = match time(s, &run, records, n) {
                                Ok(Ran::Timed(t)) => {
                                    speeds.extend(t.speed().map(|speed| ((c, i), n, speed)));
                                    break Ok(t);
                                }
                                Ok(Ran::RanOut { sustained }) => sustained,
                                Err(why) => break Err(why),
                            };
                            let speed = Speed {
                                rate: sustained,
                                warm: WARM,
                            };
                            speeds.push(((c, i), n, speed));
                            match again(&run, tries, sustained, records, |more| sized(s, more)) {
                                Ok(more) => {
                                    println!("{run}: ran out of {records} records, again on {more}");
                                    records = more;
                                }
                                Err(why) => break Err(why),
                            }
                        };
                        done(s, n, result);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Paced for f64 {
        fn speed(&self) -> Option<Speed> {
            Some(Speed {
                rate: *self,
                warm: Duration::ZERO,
            })
        }
    }

    /// A sweep runs a case's subjects one after another at each thread count, and its next round runs the thread counts
    /// the other way from the case's next subject. Each run's input is sized by what the subject's last run at this
    /// run's thread count gave, or else by its last run at any; a run whose input ran out runs again under a name of
    /// its own; and a run that fails ends as it failed.
    #[test]
    fn a_sweep_runs_each_subject_in_turn_sized_by_its_last_run() {
        let sweep = Sweep {
            threads: vec![2, 4],
            rounds: 2,
        };
        let (mut ran, mut done) = (Vec::new(), Vec::new());
        sweep.run(
            &[vec!['a', 'b']],
            |s, n, round| format!("{s}{n}r{round}"),
            |_, records| records,
            |s, run, records, n| {
                ran.push((run.to_string(), records));
                match (s, n, run) {
                    (_, _, "a2r0") => Ok(Ran::RanOut { sustained: 1_000.0 }),
                    (_, _, "b4r0") => Ok(Ran::RanOut { sustained: 10_000.0 }),
                    ('b', 4, _) => Err(format!("{run} failed")),
                    // The case's speed differs at each thread count, so the sizes tell which run set them.
                    _ => Ok(Ran::Timed(if n == 4 { 300.0 } else { 200.0 })),
                }
            },
            |s, n, result| done.push((s, n, result)),
        );
        let reran = seeded(1_000.0, MOST_WARM);
        let sized = |rate: f64| seeded(rate, Duration::ZERO);
        let ran: Vec<(&str, u64)> = ran.iter().map(|(run, records)| (run.as_str(), *records)).collect();
        assert_eq!(
            ran,
            [
                ("a2r0", FIRST_ROWS),
                ("a2r0-1", reran),
                ("b2r0", FIRST_ROWS),
                ("a4r0", sized(200.0)),
                ("b4r0", sized(200.0)),
                ("b4r0-1", seeded(10_000.0, WARM)),
                // Its rerun gave nothing, so its last run at these threads is the one that ran out.
                ("b4r1", seeded(10_000.0, WARM)),
                ("a4r1", sized(300.0)),
                ("b2r1", sized(200.0)),
                ("a2r1", sized(200.0)),
            ],
            "the sweep ran its subjects in another order or on other records"
        );
        let ended: Vec<_> = (done.iter()).map(|(s, n, r)| (*s, *n, r.clone())).collect();
        assert_eq!(
            ended,
            [
                ('a', 2, Ok(200.0)),
                ('b', 2, Ok(200.0)),
                ('a', 4, Ok(300.0)),
                ('b', 4, Err("b4r0-1 failed".to_string())),
                ('b', 4, Err("b4r1 failed".to_string())),
                ('a', 4, Ok(300.0)),
                ('b', 2, Ok(200.0)),
                ('a', 2, Ok(200.0)),
            ],
            "a run that failed did not end as it failed"
        );
    }

    /// A timed run swung when one slice is past `SLICE_WITHIN` of the median slice, whether it stalled, climbed or
    /// jumped; such a run is invalid.
    #[test]
    fn a_run_with_a_slice_past_slice_within_of_the_median_is_invalid() {
        assert_eq!(swung(&[1_000.0, 1_100.0, 900.0, 1_050.0]), None);
        assert_eq!(
            swung(&[1_000.0, 30.0, 1_020.0]),
            Some(Swung {
                slice: 2,
                speed: 30.0,
                median: 1_000.0
            })
        );
        assert_eq!(swung(&[900.0, 1_000.0, 1_280.0]).map(|s| s.slice), Some(3));
        assert_eq!(swung(&[]), None);
        assert_eq!(swung(&[0.0, 0.0, 0.0]), None);
        assert_eq!(swung(&[1_000.0, 0.0, 0.0]).map(|s| s.slice), Some(1));
    }

    /// A run whose input ran out sustained its median window's speed, not its fastest window's.
    #[test]
    fn a_run_that_spikes_sustained_its_median_window() {
        let began = Instant::now();
        // 1,000 records a second, but for a jump of 50,000 in the second window.
        let count = || {
            let ms = began.elapsed().as_millis() as u64;
            ms + if ms > 7_000 { 50_000 } else { 0 }
        };
        let gauge = Gauge {
            count: &count,
            kept: 1.0,
            most: 61_500,
            stepped: None,
            held: None,
        };
        let c = clock("spikes", 0, &gauge, &mut || {}, || ());
        assert!(c.ran_out);
        assert!((900.0..1_100.0).contains(&c.sustained), "sustained {}", c.sustained);
    }

    /// A window's speed is steady when it is within `STEADY_WITHIN` of the window's before it, and never after a window
    /// that delivered nothing.
    #[test]
    fn a_run_is_warm_once_a_window_delivers_within_steady_within_of_the_window_before() {
        assert!(steady(10_000.0, 10_400.0));
        assert!(steady(10_000.0, 9_600.0));
        assert!(!steady(10_000.0, 10_600.0));
        assert!(!steady(0.0, 0.0));
    }

    /// A worker's store has settled once it changes by no more than `STEADY_WITHIN` of its size over a window, full
    /// or empty, and not while it fills.
    #[test]
    fn a_store_settles_once_it_changes_by_no_more_than_steady_within_of_its_size() {
        let size = 2 << 30;
        assert!(settled(0, 0, size));
        assert!(settled(size, size - (size / 25), size));
        assert!(!settled(size / 2, size / 2 + size / 10, size));
    }

    /// A finite input holds what an earlier run of the case gives: its speed over its warm-up, a `STEADY` window and
    /// `TIMED`, and `SEEDED_MARGIN` more. The case's first run holds `FIRST_ROWS`.
    #[test]
    fn a_finite_input_holds_what_its_last_run_gives() {
        assert_eq!(foretold(None), FIRST_ROWS);
        let timed = Speed {
            rate: 1_000.0,
            warm: Duration::from_secs(60),
        };
        assert_eq!(foretold(Some(timed)), 118_750);
    }

    /// A count that moves a file at a time commits once it moves after resting, and a run whose input ran out waits
    /// for no commit.
    #[test]
    fn a_commit_is_a_move_after_the_count_rests() {
        let began = Instant::now();
        // A file of 100 records every 200 ms.
        let count = || (began.elapsed().as_millis() / 200) as u64 * 100;
        let interval = Duration::from_millis(200);
        assert!(!commit("r", &count, interval, &|| true, &mut || {}));
        let at = count();
        assert!(!commit("r", &count, interval, &|| true, &mut || {}));
        assert_eq!(count() - at, 100);
        assert!(commit("r", &count, interval, &|| false, &mut || {}));
    }

    /// A run whose finite input ran out before its clock stopped runs again on what `seeded` gives at the speed the
    /// run sustained, over `WARM` and then over `MOST_WARM`; it fails when the rerun would hold no more than the input
    /// that ran out, or when it ran out on both reruns.
    #[test]
    fn a_run_whose_input_ran_out_runs_again_twice_on_its_own_speed() {
        let all = |n| n;
        assert_eq!(again("r", 1, 10_000.0, FIRST_ROWS, all), Ok(687_500));
        assert_eq!(again("r", 2, 10_000.0, 687_500, all), Ok(1_937_500));
        // A run too slow for `WARM` to give more than the input that ran out reruns for `MOST_WARM` at once.
        assert_eq!(again("r", 1, 1_000.0, FIRST_ROWS, all), Ok(193_750));
        let why = again("r", 1, 10_000.0, 1_937_500, all).unwrap_err();
        assert!(
            why.starts_with("r's input of 1937500 records ran out before its clock stopped"),
            "{why}"
        );
        assert!(again("r", 1, 1e9, 1_000, |_| 1_000).is_err());
        let why = again("r", 3, 10_000.0, 1_937_500, all).unwrap_err();
        assert_eq!(
            why,
            "r's input of 1937500 records ran out again before its clock stopped"
        );
        // An input that ran out before its first window still reruns, on its speed over the whole run.
        let ten = Duration::from_secs(10);
        assert_eq!(ran_out_at(0.0, 100_000.0, ten), 10_000.0);
        assert_eq!(ran_out_at(50_000.0, 100_000.0, ten), 50_000.0);
        assert_eq!(
            again("r", 1, ran_out_at(0.0, 100_000.0, ten), FIRST_ROWS, all),
            Ok(687_500)
        );
    }
}
