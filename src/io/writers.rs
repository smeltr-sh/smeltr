//! Which worker does what for a table that several workers write, as the names of the table's data files say. A worker
//! puts its writer id in the name of each data file it writes. In an Iceberg table it does so only when the destination
//! maintains the table. It merges the files with its own id. The worker with the lowest id on the table's recent files is
//! the table's caretaker: it also does what needs doing once for the whole table, and merges the files that no other
//! worker will. Workers read the ids from the table alone, so for a short time two may each take themselves for the
//! caretaker. That costs a wasted commit or a second listing, and never a row.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

use crate::format::bytes_text::BytesForm;
use crate::io::table::TableKey;

/// A file is recent when it was written less than this long before the table's newest file. A writer with no recent
/// file has stopped writing, so when the caretaker is gone, another worker takes its place after this long.
const RECENT: Duration = Duration::from_secs(2 * 60 * 60);

/// How long after a file is written the caretaker merges it, whoever wrote it.
const SETTLED: Duration = Duration::from_secs(24 * 60 * 60);

/// Names a worker as the writer of one table: `CHARS` lowercase hex characters. Each table gives a worker a different
/// id, so
/// one worker is not the caretaker of every table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct WriterId(String);

impl WriterId {
    const CHARS: usize = 16;

    /// How much longer [`WriterId::name`] makes a file's name.
    pub(crate) const PREFIX_CHARS: usize = WriterId::CHARS + 1;

    /// This worker's id in the table `key`. It is made from the worker's own id, so it outlives a restart.
    /// A runtime is given its worker's id before it opens a destination, so only a test has none.
    pub(crate) fn of(key: &TableKey) -> WriterId {
        WriterId::of_worker(crate::logs::worker().unwrap_or_default(), key)
    }

    /// The id of the worker `worker` in the table `key`.
    pub(crate) fn of_worker(worker: &str, key: &TableKey) -> WriterId {
        let named = format!("{worker}\0{}\0{}", key.destination, key.place);
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, named.as_bytes());
        WriterId(BytesForm::Hex.text(&digest.as_ref()[..WriterId::CHARS / 2]))
    }

    /// `name`, a data file's without its extension, with this writer's id in front.
    pub(crate) fn name(&self, name: &str) -> String {
        format!("{}-{name}", self.0)
    }

    /// The writer that the file name `name` gives, and the rest of the name. None when a writer put no id there.
    pub(crate) fn split(name: &str) -> Option<(WriterId, &str)> {
        let (id, rest) = name.split_once('-')?;
        let is_id = id.len() == WriterId::CHARS && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        is_id.then(|| (WriterId(id.to_string()), rest))
    }
}

/// The writer whose id the name of the file at `path` has.
fn writer_of(path: &str) -> Option<WriterId> {
    WriterId::split(path.rsplit('/').next()?).map(|(writer, _)| writer)
}

/// The writers whose ids a table's data files have, each with when its newest file was written.
#[derive(Clone, Debug, Default)]
pub(crate) struct Writers(BTreeMap<WriterId, SystemTime>);

impl Writers {
    /// Counts the data file at `path`, written at `at`.
    pub(crate) fn saw(&mut self, path: &str, at: SystemTime) {
        if let Some(writer) = writer_of(path) {
            let last = self.0.entry(writer).or_insert(at);
            *last = at.max(*last);
        }
    }

    /// Whether `writer` is the table's caretaker: the lowest id on the table's recent files is its own. While no file has
    /// an id, every worker is.
    pub(crate) fn caretaker_is(&self, writer: &WriterId) -> bool {
        self.writing().next().is_none_or(|lowest| lowest == writer)
    }

    /// The writers that have recent files, the lowest id first.
    fn writing(&self) -> impl Iterator<Item = &WriterId> {
        let newest = self.0.values().max();
        (self.0.iter())
            .filter(move |(_, at)| newest.is_none_or(|newest| **at + RECENT > *newest))
            .map(|(writer, _)| writer)
    }

    /// Whether `writer` rewrites the file at `path` for its deleted rows alone: its own file, or one whose writer has
    /// stopped writing. Of the latter, a run reads only those that it [`merges`].
    pub(crate) fn drops_deleted(&self, writer: &WriterId, path: &str) -> bool {
        writer_of(path).is_none_or(|by| by == *writer || !self.writing().any(|writing| *writing == by))
    }
}

/// Whether `writer` merges the file at `path` at the time `now`: its own file, or, when it is the `caretaker`, any that
/// was written a day ago or longer. `at` is when the file was written, or `None` when that was too long ago for the
/// table to record.
pub(crate) fn merges(writer: &WriterId, caretaker: bool, path: &str, at: Option<SystemTime>, now: SystemTime) -> bool {
    writer_of(path).as_ref() == Some(writer) || (caretaker && at.is_none_or(|at| at + SETTLED <= now))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::UNIX_EPOCH;

    use super::*;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    fn id(first: char) -> WriterId {
        WriterId(first.to_string().repeat(WriterId::CHARS))
    }

    /// The lowest id there is, so its worker is the caretaker of each table it has written lately.
    pub(crate) fn lowest_writer() -> WriterId {
        id('0')
    }

    fn path(writer: &WriterId) -> String {
        format!("host=a-1/{}.parquet", writer.name("0123"))
    }

    #[test]
    fn a_worker_has_one_id_in_a_table_and_another_in_each_other_table() {
        let key = |destination: &str, place: &str| TableKey {
            destination: destination.into(),
            place: place.into(),
        };
        let first = WriterId::of_worker("w-1", &key("lake", "s3://b/t"));
        assert_eq!(first, WriterId::of_worker("w-1", &key("lake", "s3://b/t")));
        for other in [
            WriterId::of_worker("w-2", &key("lake", "s3://b/t")),
            WriterId::of_worker("w-1", &key("lake", "s3://b/u")),
            WriterId::of_worker("w-1", &key("pond", "s3://b/t")),
        ] {
            assert_ne!(first, other);
        }
    }

    #[test]
    fn a_name_gives_back_the_id_put_in_front_of_it_and_any_other_name_gives_none() {
        let writer = WriterId::of_worker("w-1", &TableKey::default());
        let name = writer.name("a-1");
        assert_eq!(name.len(), WriterId::PREFIX_CHARS + 3);
        assert_eq!(WriterId::split(&name), Some((writer.clone(), "a-1")));
        assert_eq!(writer_of(&format!("s3://b/t/host=a-1/{name}.parquet")), Some(writer));
        let object = crate::io::objects::object_id();
        for other in [
            format!("{object}.parquet"),
            format!("{object}-0.parquet"),
            "part-00000-2f0e6f43-5b5c-4c1c-9d0e-0a5a1d6f9f10-c000.snappy.parquet".into(),
            format!("{}-1.parquet", "A".repeat(WriterId::CHARS)),
            "0".repeat(WriterId::CHARS),
        ] {
            assert_eq!(WriterId::split(&other), None, "{other}");
        }
    }

    #[test]
    fn the_caretaker_has_the_lowest_id_on_the_files_of_the_last_two_hours_before_the_newest() {
        let (low, high) = (id('1'), id('2'));
        let now = UNIX_EPOCH + 100 * HOUR;
        let mut writers = Writers::default();
        assert!(
            writers.caretaker_is(&low) && writers.caretaker_is(&high),
            "no file has an id"
        );
        writers.saw("t/written-by-another-tool.parquet", now);
        assert!(writers.caretaker_is(&high));

        writers.saw(&path(&low), now - RECENT);
        writers.saw(&path(&high), now - RECENT);
        assert!(writers.caretaker_is(&low) && !writers.caretaker_is(&high));
        writers.saw(&path(&high), now);
        assert!(writers.caretaker_is(&high) && !writers.caretaker_is(&low));

        writers.saw(&path(&low), now - HOUR);
        assert!(writers.caretaker_is(&low) && !writers.caretaker_is(&high));
        writers.saw(&path(&low), now - 9 * HOUR);
        assert!(
            writers.caretaker_is(&low),
            "an older file does not make a writer's newest older"
        );
    }

    #[test]
    fn a_worker_merges_its_own_files_and_the_caretaker_every_file_a_day_old() {
        let (low, high) = (id('1'), id('2'));
        let now = UNIX_EPOCH + 100 * HOUR;
        let merges = |writer: &WriterId, file: &str, at| merges(writer, *writer == low, file, at, now);
        for at in [Some(now), Some(now - SETTLED), None] {
            assert!(merges(&low, &path(&low), at) && merges(&high, &path(&high), at));
            assert!(!merges(&high, &path(&low), at), "not the caretaker");
        }
        for file in [path(&high), "t/written-by-another-tool.parquet".to_string()] {
            assert!(!merges(&low, &file, Some(now - SETTLED + HOUR)), "{file}");
            assert!(
                merges(&low, &file, Some(now - SETTLED)) && merges(&low, &file, None),
                "{file}"
            );
        }
    }

    #[test]
    fn a_file_loses_its_deleted_rows_to_its_writer_until_that_writer_stops_writing() {
        let (low, high) = (id('1'), id('2'));
        let now = UNIX_EPOCH + 100 * HOUR;
        let mut writers = Writers::default();
        writers.saw(&path(&low), now);
        writers.saw(&path(&high), now - RECENT + HOUR);
        assert!(writers.drops_deleted(&high, &path(&high)));
        assert!(!writers.drops_deleted(&low, &path(&high)));
        writers.saw(&path(&low), now + HOUR);
        assert!(writers.drops_deleted(&low, &path(&high)), "its writer has stopped");
        assert!(writers.drops_deleted(&low, "t/written-by-another-tool.parquet"));
    }
}
