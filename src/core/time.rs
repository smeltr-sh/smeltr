//! Time as the language holds it, a type of its own so a time is never mistaken for another number.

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
    pub(crate) const fn as_millis(self) -> i64 {
        self.0.div_euclid(1000)
    }
}

/// The wall clock now, in whole milliseconds since the epoch.
pub fn now_millis() -> i64 {
    DateTime::now().as_millis()
}

/// The time `millis` milliseconds after the epoch. A time before the epoch gives the epoch.
pub(crate) fn at_millis(millis: i64) -> std::time::SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_millis(u64::try_from(millis).unwrap_or(0))
}

/// `span` in whole milliseconds, for what is stored or sent in milliseconds. A span longer than `i64::MAX` milliseconds
/// gives `i64::MAX`.
pub fn millis(span: std::time::Duration) -> i64 {
    i64::try_from(span.as_millis()).unwrap_or(i64::MAX)
}

/// Stores and sends a `Duration` as whole seconds, for `#[serde(with = ...)]`.
pub mod seconds {
    use std::time::Duration;

    pub fn serialize<S: serde::Serializer>(span: &Duration, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_u64(span.as_secs())
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Duration, D::Error> {
        serde::Deserialize::deserialize(from).map(Duration::from_secs)
    }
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
        let now = now_millis();
        assert!(before <= now && now <= read(), "{before} {now}");
    }
}
