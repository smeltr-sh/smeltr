//! Time as the language holds it, a type of its own so a time is never mistaken for another number.

use std::time::Duration;

/// An instant: microseconds since the Unix epoch, as the language's `datetime` holds it.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct DateTime(i64);

impl DateTime {
    /// The wall clock now.
    pub(crate) fn now() -> DateTime {
        let since_epoch = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        // A clock set before the epoch reads as the epoch.
        DateTime(since_epoch.map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX)))
    }

    pub(crate) const fn from_micros(micros: i64) -> DateTime {
        DateTime(micros)
    }

    pub(crate) const fn as_micros(self) -> i64 {
        self.0
    }

    /// Whole milliseconds since the epoch, for what is stored or sent in milliseconds.
    pub const fn as_millis(self) -> i64 {
        self.0.div_euclid(1000)
    }

    /// Returns the instant `millis` milliseconds after the epoch, for reading back what is stored or sent in
    /// milliseconds.
    pub const fn from_millis(millis: i64) -> DateTime {
        DateTime(millis.saturating_mul(1000))
    }

    /// Returns how long after `earlier` this instant is, or zero when it is not after `earlier`.
    pub fn since(self, earlier: DateTime) -> Duration {
        Duration::from_micros(u64::try_from(self.0.saturating_sub(earlier.0)).unwrap_or(0))
    }
}

impl std::ops::Add<Duration> for DateTime {
    type Output = DateTime;

    /// Returns the sum, saturating at the latest instant a `DateTime` holds.
    fn add(self, span: Duration) -> DateTime {
        DateTime(self.0.saturating_add(micros(span)))
    }
}

impl std::ops::Sub<Duration> for DateTime {
    type Output = DateTime;

    /// Returns the difference, saturating at the earliest instant a `DateTime` holds.
    fn sub(self, span: Duration) -> DateTime {
        DateTime(self.0.saturating_sub(micros(span)))
    }
}

/// Returns `span` in whole microseconds, or `i64::MAX` when `span` is past what an `i64` holds.
fn micros(span: Duration) -> i64 {
    i64::try_from(span.as_micros()).unwrap_or(i64::MAX)
}

/// Returns the wall clock now, cut to the whole millisecond, so an instant the leader stores or sends in milliseconds
/// reads back equal to the one written.
pub fn now_millis() -> DateTime {
    DateTime::from_millis(DateTime::now().as_millis())
}

/// `span` in whole milliseconds, for what is stored or sent in milliseconds. A span longer than `i64::MAX` milliseconds
/// gives `i64::MAX`.
pub fn millis(span: Duration) -> i64 {
    i64::try_from(span.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_millis_reads_the_wall_clock() {
        let read = || {
            millis(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap(),
            )
        };
        let before = read();
        let now = now_millis().as_millis();
        assert!(before <= now && now <= read(), "{before} {now}");
    }

    #[test]
    fn an_instant_read_back_from_its_millis_is_the_same_instant() {
        let now = now_millis();
        assert_eq!(DateTime::from_millis(now.as_millis()), now);
        assert_eq!(DateTime::from_millis(-1).as_millis(), -1);
    }

    #[test]
    fn a_span_moves_an_instant_and_since_measures_it() {
        let at = DateTime::from_millis(10_000);
        let later = at + Duration::from_millis(2_500);
        assert_eq!(later.as_millis(), 12_500);
        assert_eq!((later - Duration::from_millis(2_500)), at);
        assert_eq!(later.since(at), Duration::from_millis(2_500));
        assert_eq!(at.since(later), Duration::ZERO);
    }

    #[test]
    fn spans_past_what_an_instant_holds_saturate() {
        let at = DateTime::from_millis(0);
        assert_eq!(at + Duration::MAX, DateTime::from_micros(i64::MAX));
        assert_eq!(at - Duration::MAX, DateTime::from_micros(-i64::MAX));
        assert_eq!(DateTime::from_millis(i64::MAX), DateTime::from_micros(i64::MAX));
    }
}
