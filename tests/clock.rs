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

/// Returns true when the bytes the worker's store holds changed by no more than `STEADY_WITHIN` of the `memory` it may
/// fill between `before` and `now`, which are one `STEADY` window apart. A full store and an empty one have settled;
/// one still filling has not.
fn settled(before: u64, now: u64, memory: u64) -> bool {
    now.abs_diff(before) as f64 <= STEADY_WITHIN * memory as f64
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

/// The slice of `slices`, each a timed slice's speed, furthest from their median, if it is past `SLICE_WITHIN` of it.
pub(crate) fn swung(slices: &[f64]) -> Option<Swung> {
    let mut sorted = slices.to_vec();
    sorted.sort_by(f64::total_cmp);
    let median = *sorted.get(sorted.len() / 2)?;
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

/// What a run gives the next run of its case to size its input by.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Speed {
    /// It was timed at `rate` input records a second, after a warm-up of `warm`.
    Timed { rate: f64, warm: Duration },
    /// Its input ran out before its clock stopped, at the fastest speed it `reached`, whose warm-up is not known.
    RanOut { reached: f64 },
}

/// The records a finite input holds for a run on `cores`, from `last`, the same case's last run and the cores it had:
/// what [`seeded`] gives at its speed scaled to these cores, and `FIRST_ROWS` with no run before it.
pub(crate) fn foretold(last: Option<(Speed, usize)>, cores: usize) -> u64 {
    last.map_or(FIRST_ROWS, |(speed, then)| {
        let scaled = |speed: f64| speed * cores as f64 / then as f64;
        match speed {
            Speed::Timed { rate, warm } => seeded(scaled(rate), warm),
            Speed::RanOut { reached } => seeded(scaled(reached), MOST_WARM),
        }
    })
}

/// The records a run reads at `speed` input records a second over a warm-up of `warm` plus one `STEADY` window and
/// `TIMED`, with `SEEDED_MARGIN` more, so that its finite input lasts until its clock stops.
pub(crate) fn seeded(speed: f64, warm: Duration) -> u64 {
    (speed * SEEDED_MARGIN * (warm + STEADY + TIMED).as_secs_f64()) as u64
}

/// The extra share of records a finite input holds beyond what its speed gives over its run, since a run can outlast
/// or outpace that: each slice ends on the first poll after `SLICE`, and a run on fewer cores than the run it was
/// scaled from does more on each core than scaling by cores gives.
const SEEDED_MARGIN: f64 = 1.25;

/// The records `run` runs again on, once, after its finite input of `rows` ran out before its clock stopped on try
/// `tries`: what `sized` makes of what [`seeded`] gives at the fastest speed it `reached` over the longest warm-up,
/// `MOST_WARM`. It fails on a second try, or when that many records are no more than `rows`.
pub(crate) fn again(
    run: &str,
    tries: usize,
    reached: f64,
    rows: u64,
    sized: impl Fn(u64) -> u64,
) -> Result<u64, String> {
    let more = sized(seeded(reached, MOST_WARM));
    match tries {
        1 if more > rows => Ok(more),
        1 => Err(format!(
            "{run}'s input of {rows} records ran out before its clock stopped, and the speed it reached, \
             {reached:.0} records/s, would not hold more records"
        )),
        _ => Err(format!(
            "{run}'s input of {rows} records ran out again before its clock stopped"
        )),
    }
}

/// The speed a run whose input ran out reports: its fastest window (`reached`), or if more, the records it delivered
/// per second over the whole run (`records` over `took`). An input can run out before its first window starts, as when
/// one stored object holds it all.
pub(crate) fn ran_out_at(reached: f64, records: f64, took: Duration) -> f64 {
    reached.max(records / took.as_secs_f64())
}

/// How a run ended: timed for `TIMED`, giving `T`, or out of input before its clock stopped, which leaves no speed to
/// report.
pub(crate) enum Ran<T> {
    Timed(T),
    /// What [`ran_out_at`] gives: the speed of the fastest window, or of the whole run if that is faster, in input
    /// records a second.
    RanOut {
        reached: f64,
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
    /// For a run whose speed changes once its worker's store is full: the bytes the store holds, and the memory it may
    /// fill. The run warms on until the store has [`settled`].
    pub held: Option<(&'a dyn Fn() -> u64, u64)>,
}

/// What the clock measured of a run, with what `snapshot` gave as its timing began (`from`) and ended (`to`).
pub(crate) struct Clocked<S> {
    /// When the run began warming.
    pub began: Instant,
    /// From `began` to the start of its timing.
    pub warm: Duration,
    /// Records delivered while it was timed.
    pub records: u64,
    pub wall: Duration,
    pub swung: Option<Swung>,
    /// Its input ran out before its clock stopped.
    pub ran_out: bool,
    /// Its fastest window or slice, in input records a second.
    pub reached: f64,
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
    let (mut reached, mut before) = (0.0_f64, None);
    let mut held = gauge.held.map(|(read, _)| read());
    let mut ran_out = loop {
        let now = speed(STEADY, &mut *each);
        reached = reached.max(now);
        if !left() {
            break true;
        }
        let was = held;
        held = gauge.held.map(|(read, _)| read());
        let full = gauge
            .held
            .zip(was.zip(held))
            .is_none_or(|((_, memory), (was, now))| settled(was, now, memory));
        let warmed =
            began.elapsed() >= WARM && full && (gauge.stepped.is_some() || before.is_some_and(|b| steady(b, now)));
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
                reached = reached.max(now);
                ran_out = !left();
                slices.push(now);
            }
        }
    }
    let (wall, records, to) = (at.elapsed(), count() - counted, snapshot());
    Clocked {
        began,
        warm: at - began,
        records,
        wall,
        swung: swung(&slices),
        ran_out,
        reached: reached.max(records as f64 / gauge.kept / wall.as_secs_f64()),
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

#[cfg(test)]
mod tests {
    use super::*;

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

    /// A window's speed is steady when it is within `STEADY_WITHIN` of the window's before it, and never after a window
    /// that delivered nothing.
    #[test]
    fn a_run_is_warm_once_a_window_delivers_within_steady_within_of_the_window_before() {
        assert!(steady(10_000.0, 10_400.0));
        assert!(steady(10_000.0, 9_600.0));
        assert!(!steady(10_000.0, 10_600.0));
        assert!(!steady(0.0, 0.0));
    }

    /// A worker's store has settled once it changes by no more than `STEADY_WITHIN` of its memory over a window, full
    /// or empty, and not while it fills.
    #[test]
    fn a_store_settles_once_it_changes_by_no_more_than_steady_within_of_its_memory() {
        let memory = 4 << 30;
        assert!(settled(0, 0, memory));
        assert!(settled(memory, memory - (memory / 25), memory));
        assert!(!settled(memory / 2, memory / 2 + memory / 10, memory));
    }

    /// A finite input holds what the case's last run gives, scaled to its cores: a timed run's speed times its warm-up
    /// plus `TIMED`, or the speed one that ran out reached times `MOST_WARM`. Its first run holds `FIRST_ROWS`.
    #[test]
    fn a_finite_input_holds_what_its_last_run_gives() {
        assert_eq!(foretold(None, 2), FIRST_ROWS);
        let timed = Speed::Timed {
            rate: 1_000.0,
            warm: Duration::from_secs(60),
        };
        assert_eq!(foretold(Some((timed, 2)), 4), 237_500);
        assert_eq!(
            foretold(Some((Speed::RanOut { reached: 10_000.0 }, 4)), 2),
            seeded(5_000.0, MOST_WARM)
        );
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

    /// A run whose finite input ran out before its clock stopped runs again, once, on what `seeded` gives at the
    /// fastest speed it reached; it fails when that many records are no more than it had, or when it ran out on its
    /// rerun.
    #[test]
    fn a_run_whose_input_ran_out_runs_again_once_on_its_own_speed() {
        let all = |n| n;
        assert_eq!(again("r", 1, 10_000.0, FIRST_ROWS, all), Ok(1_937_500));
        let why = again("r", 1, 10_000.0, 1_937_500, all).unwrap_err();
        assert!(
            why.starts_with("r's input of 1937500 records ran out before its clock stopped"),
            "{why}"
        );
        assert!(again("r", 1, 1e9, 1_000, |_| 1_000).is_err());
        let why = again("r", 2, 10_000.0, FIRST_ROWS, all).unwrap_err();
        assert_eq!(
            why,
            "r's input of 100000 records ran out again before its clock stopped"
        );
        // An input that ran out before its first window still reruns, on its speed over the whole run.
        let ten = Duration::from_secs(10);
        assert_eq!(ran_out_at(0.0, 100_000.0, ten), 10_000.0);
        assert_eq!(ran_out_at(50_000.0, 100_000.0, ten), 50_000.0);
        assert_eq!(
            again("r", 1, ran_out_at(0.0, 100_000.0, ten), FIRST_ROWS, all),
            Ok(1_937_500)
        );
    }
}
