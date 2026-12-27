//! Which worker does what for a table that several workers write, as the names of the table's data files say. When the
//! destination maintains the table, a worker puts its writer id in the name of each data file it writes. It merges the
//! files with its own id. The worker with the lowest id on the table's recent files is the table's caretaker: it also
//! does what needs doing once for the whole table, and merges the files that no other worker will. Workers read the ids
//! from the table alone, so for a short time two may each take themselves for the caretaker. That costs a wasted commit
//! or a second listing, and never a row.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::format::bytes_text::BytesForm;
use crate::io::objects::is_hex;
use crate::io::table::{TableKey, uuid_bytes, uuid_text};

/// A file is recent when it was written less than this long before the table's newest file. A writer with no recent
/// file has stopped writing, so when the caretaker is gone, another worker takes its place after this long.
const RECENT: Duration = Duration::from_secs(2 * 60 * 60);

/// How long after a file is written the caretaker merges it, whoever wrote it.
const SETTLED: Duration = Duration::from_secs(24 * 60 * 60);

/// Names a worker as the writer of one table: `CHARS` lowercase hex characters. Each table gives a worker a
/// different id, so one worker is not the caretaker of every table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct WriterId(String);

impl WriterId {
    const CHARS: usize = 8;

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

    /// `name`, a new data file's without its extension, with this writer's id in front.
    pub(crate) fn name(&self, name: &str) -> String {
        format!("{}-{name}", self.0)
    }

    /// The name of a new data file, `name` without its extension. It has this writer's id only when the writer
    /// `maintains` the table, because the lowest id on its files must be of a worker that acts as the caretaker.
    pub(crate) fn data_name(&self, maintains: bool, name: &str) -> String {
        match maintains {
            true => self.name(name),
            false => name.to_string(),
        }
    }

    /// The writer that the file name `name` gives, and the rest of the name. None when a writer put no id there. An
    /// Iceberg table can ask for a hash of eight binary digits in front of its files' names. The hash is skipped, and the
    /// id is read after it.
    pub(crate) fn split(name: &str) -> Option<(WriterId, &str)> {
        let (id, rest) = name.split_once('-')?;
        if id.len() == WriterId::CHARS && id.bytes().all(|digit| matches!(digit, b'0' | b'1')) {
            return WriterId::split(rest);
        }
        (is_hex(id, WriterId::CHARS) && started(rest).is_some()).then(|| (WriterId(id.to_string()), rest))
    }
}

/// The characters of a [`file_id`].
pub(crate) const FILE_ID_CHARS: usize = 36;

/// A new data file's id: a UUIDv7, which has the time now in it.
pub(crate) fn file_id() -> String {
    file_id_at(SystemTime::now())
}

/// [`file_id`], with `at` in place of now.
pub(crate) fn file_id_at(at: SystemTime) -> String {
    let since_epoch = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let mut id = crate::crypto::random_bytes(16);
    // The low 48 bits of the milliseconds, which last until the year 10889.
    id[..6].copy_from_slice(&since_epoch.as_millis().to_be_bytes()[10..]);
    id[6] = (id[6] & 0x0f) | 0x70;
    id[8] = (id[8] & 0x3f) | 0x80;
    uuid_text(&id)
}

/// When the file whose name starts with a [`file_id`] was started. None for any other name.
pub(crate) fn started(name: &str) -> Option<SystemTime> {
    let id = uuid_bytes(name.get(..FILE_ID_CHARS)?).filter(|id| id[6] >> 4 == 7)?;
    let millis = id[..6].iter().fold(0, |millis, byte| millis << 8 | u64::from(*byte));
    Some(UNIX_EPOCH + Duration::from_millis(millis))
}

/// The writer whose id the name of the file at `path` has, and when it started the file.
fn writer_of(path: &str) -> Option<(WriterId, SystemTime)> {
    let (writer, rest) = WriterId::split(path.rsplit('/').next()?)?;
    Some((writer, started(rest)?))
}

/// The writers whose ids a table's data files have, as the writer `own` has seen them.
#[derive(Clone, Debug)]
pub(crate) struct Writers {
    pub(crate) own: WriterId,
    /// Each writer, with when it started its newest file.
    seen: BTreeMap<WriterId, SystemTime>,
}

impl Writers {
    pub(crate) fn seen_by(own: WriterId) -> Writers {
        let seen = BTreeMap::new();
        Writers { own, seen }
    }

    /// Counts the data file at `path`. One from a later time than now was named by a clock that is wrong, and would
    /// keep its writer's place after it stops.
    pub(crate) fn saw(&mut self, path: &str) {
        if let Some((writer, at)) = writer_of(path).filter(|(_, at)| *at <= SystemTime::now()) {
            let last = self.seen.entry(writer).or_insert(at);
            *last = at.max(*last);
        }
    }

    /// Whether `own` is the table's caretaker: the lowest id on the table's recent files is its own. While no file has
    /// an id, every worker is.
    pub(crate) fn caretaker(&self) -> bool {
        self.writing().next().is_none_or(|lowest| *lowest == self.own)
    }

    /// The writers that have recent files, the lowest id first.
    fn writing(&self) -> impl Iterator<Item = &WriterId> {
        let newest = self.seen.values().max();
        (self.seen.iter())
            .filter(move |(_, at)| newest.is_none_or(|newest| **at + RECENT > *newest))
            .map(|(writer, _)| writer)
    }

    /// Whether `own` merges the file at `path` at the time `now`: its own file, or, when it is the caretaker, any that
    /// was written a day ago or longer. `at` is when a file whose name has no writer's id was written, or `None` when
    /// that was too long ago for the table to record.
    pub(crate) fn merges(&self, path: &str, at: Option<SystemTime>, now: SystemTime) -> bool {
        let (by, at) = writer_of(path).map_or((None, at), |(by, at)| (Some(by), Some(at)));
        by.as_ref() == Some(&self.own) || (at.is_none_or(|at| at + SETTLED <= now) && self.caretaker())
    }

    /// Whether `own` rewrites the file at `path` for its deleted rows alone: its own file, or one whose writer has
    /// stopped writing. Of the latter, a run reads only those that `own` [`Writers::merges`].
    pub(crate) fn drops_deleted(&self, path: &str) -> bool {
        writer_of(path).is_none_or(|(by, _)| by == self.own || !self.writing().any(|writing| *writing == by))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(60 * 60);

    fn id(first: char) -> WriterId {
        WriterId(first.to_string().repeat(WriterId::CHARS))
    }

    /// The lowest id there is, so its worker is the caretaker of each table it has written lately.
    pub(crate) fn lowest_writer() -> WriterId {
        WriterId("00000002".into())
    }

    /// The path of a file that `writer` started at `at`.
    pub(crate) fn path(writer: &WriterId, at: SystemTime) -> String {
        format!("host=a-1/{}.parquet", writer.name(&file_id_at(at)))
    }

    /// Whether `writer` named the file at `path`.
    pub(crate) fn named_by(writer: &WriterId, path: &str) -> bool {
        writer_of(path).is_some_and(|(by, _)| by == *writer)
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
        let at = UNIX_EPOCH + 100 * HOUR;
        let id = file_id_at(at);
        let name = writer.name(&id);
        assert_eq!(name.len(), WriterId::PREFIX_CHARS + FILE_ID_CHARS);
        assert_eq!(WriterId::split(&name), Some((writer.clone(), id.as_str())));
        assert_eq!(
            writer_of(&format!("s3://b/t/host=a-1/{name}.parquet")),
            Some((writer, at))
        );
        assert_eq!(WriterId::split(&format!("01101001-{name}")), WriterId::split(&name));
        for other in [
            format!("{id}.parquet"),
            format!("01101001-{id}.parquet"),
            format!("{id}-0.parquet"),
            format!("ABCDEF01-{id}.parquet"),
            "part-00000-2f0e6f43-5b5c-4c1c-9d0e-0a5a1d6f9f10-c000.snappy.parquet".into(),
            // A UUIDv4, which has no time in it.
            "00000002-2f0e6f43-5b5c-4c1c-9d0e-0a5a1d6f9f10.parquet".into(),
            "00000002-1.parquet".into(),
            "00000002".into(),
        ] {
            assert_eq!(WriterId::split(&other), None, "{other}");
        }
    }

    #[test]
    fn a_file_id_is_a_uuid_of_version_7_that_has_its_time_to_the_millisecond() {
        let at = UNIX_EPOCH + Duration::from_millis(1_798_331_464_123);
        let (id, other) = (file_id_at(at), file_id_at(at));
        assert!(id.starts_with("01a2b4e8-79bb-7") && id != other, "{id} {other}");
        assert!(matches!(id.as_bytes()[19], b'8' | b'9' | b'a' | b'b'), "{id}");
        assert_eq!((id.len(), started(&id)), (FILE_ID_CHARS, Some(at)));
    }

    #[test]
    fn the_caretaker_has_the_lowest_id_on_the_files_of_the_last_two_hours_before_the_newest() {
        let (low, high) = (id('3'), id('4'));
        let now = UNIX_EPOCH + 100 * HOUR;
        // The low and the high writer, who each read the files at `paths`.
        let caretakers = |paths: &[String]| {
            [&low, &high].map(|own| {
                let mut writers = Writers::seen_by(own.clone());
                paths.iter().for_each(|path| writers.saw(path));
                writers.caretaker()
            })
        };
        assert_eq!(caretakers(&[]), [true, true], "no file has an id");
        let others = "t/written-by-another-tool.parquet".to_string();
        assert_eq!(caretakers(&[others]), [true, true]);

        let (lows, highs) = (path(&low, now - RECENT), path(&high, now - RECENT));
        let highs_newest = path(&high, now);
        assert_eq!(caretakers(&[lows.clone(), highs.clone()]), [true, false]);
        assert_eq!(caretakers(&[lows.clone(), highs, highs_newest.clone()]), [false, true]);
        let wrong_clock = path(&low, SystemTime::now() + HOUR);
        assert_eq!(caretakers(&[lows, highs_newest.clone(), wrong_clock]), [false, true]);
        let (newer, older) = (path(&low, now - HOUR), path(&low, now - 9 * HOUR));
        assert_eq!(
            caretakers(&[highs_newest, newer, older]),
            [true, false],
            "an older file does not make a writer's newest older"
        );
    }

    #[test]
    fn a_worker_merges_its_own_files_and_the_caretaker_every_file_a_day_old() {
        let (low, high) = (id('3'), id('4'));
        let now = UNIX_EPOCH + 100 * HOUR;
        let merges = |writer: &WriterId, file: &str, at| {
            let mut writers = Writers::seen_by(writer.clone());
            [&low, &high].iter().for_each(|writer| writers.saw(&path(writer, now)));
            writers.merges(file, at, now)
        };
        let file = |writer, at| path(writer, at);
        for at in [now, now - SETTLED] {
            assert!(merges(&low, &file(&low, at), None) && merges(&high, &file(&high, at), None));
            assert!(!merges(&high, &file(&low, at), None), "not the caretaker");
        }
        assert!(!merges(&low, &file(&high, now - SETTLED + HOUR), None));
        assert!(
            merges(&low, &file(&high, now - SETTLED), Some(now)),
            "its name says when"
        );
        let others = "t/written-by-another-tool.parquet";
        assert!(!merges(&low, others, Some(now - SETTLED + HOUR)));
        assert!(merges(&low, others, Some(now - SETTLED)) && merges(&low, others, None));
    }

    #[test]
    fn a_file_loses_its_deleted_rows_to_its_writer_until_that_writer_stops_writing() {
        let (low, high) = (id('3'), id('4'));
        let now = UNIX_EPOCH + 100 * HOUR;
        let highs = path(&high, now - RECENT + HOUR);
        let drops = |writer: &WriterId, lows_newest, file: &str| {
            let mut writers = Writers::seen_by(writer.clone());
            writers.saw(&path(&low, lows_newest));
            writers.saw(&highs);
            writers.drops_deleted(file)
        };
        assert!(drops(&high, now, &highs) && !drops(&low, now, &highs));
        assert!(drops(&low, now + HOUR, &highs), "its writer has stopped");
        assert!(drops(&low, now, "t/written-by-another-tool.parquet"));
    }
}
