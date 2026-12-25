//! Snapshot expiry: which snapshots and refs a table's retention policy lets go, as the spec's Snapshot Retention
//! Policy says (https://iceberg.apache.org/spec/#snapshot-retention-policy).

use std::collections::{BTreeMap, HashMap, HashSet};

use super::metadata::{MAIN, Snapshot, TableMetadata};

/// Iceberg's default for `history.expire.max-snapshot-age-ms`, used when a table sets none
/// (https://iceberg.apache.org/docs/latest/configuration/#table-behavior-properties): five days.
const MAX_SNAPSHOT_AGE_MS: i64 = 5 * 24 * 60 * 60 * 1000;

/// The most snapshots a branch keeps by default. The default age is that of the oldest of a branch's 10,000 newest
/// snapshots, up to [`MAX_SNAPSHOT_AGE_MS`]. Every commit reads the table's metadata, which lists every snapshot, and
/// a catalog may limit its size, as AWS Glue does at 50 MB
/// (https://docs.aws.amazon.com/glue/latest/dg/limitation-glue-iceberg-rest-api.html).
const DEFAULT_SNAPSHOTS: usize = 10_000;

/// Whether the table lets its files be deleted: `gc.enabled`, true unless set to `false`.
pub(crate) fn gc_enabled(metadata: &TableMetadata) -> bool {
    !metadata
        .properties
        .get("gc.enabled")
        .is_some_and(|v| v.eq_ignore_ascii_case("false"))
}

/// What a table's retention policy lets go now.
#[derive(Debug, PartialEq)]
pub(crate) struct Expiry {
    /// Branches and tags whose snapshot is older than their `max-ref-age-ms`; never `main`.
    pub(crate) refs: Vec<String>,
    /// Snapshots no remaining ref keeps.
    pub(crate) snapshots: Vec<i64>,
}

impl Expiry {
    /// Returns what `metadata`'s retention policy lets go at `now_ms`. `None` when nothing goes, when the table has no `main`,
    /// or when it sets `gc.enabled` to `false`, which forbids expiry.
    pub(crate) fn of(metadata: &TableMetadata, now_ms: i64) -> Option<Expiry> {
        let positive = |own: Option<i64>| own.filter(|&n| n > 0);
        let property = |key: &str| positive(metadata.properties.get(key).and_then(|v| v.parse().ok()));
        if !gc_enabled(metadata) {
            return None;
        }
        metadata.refs.get(MAIN)?;
        let by_id: HashMap<i64, &Snapshot> = metadata.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
        let age_of = |s: &Snapshot| now_ms.saturating_sub(s.timestamp_ms);
        let older = |id: i64, age_ms: i64| by_id.get(&id).is_some_and(|s| age_of(s) > age_ms);
        let max_ref_age = property("history.expire.max-ref-age-ms").unwrap_or(i64::MAX);
        let (refs, kept_refs): (BTreeMap<_, _>, BTreeMap<_, _>) = metadata.refs.iter().partition(|(name, r)| {
            *name != MAIN && older(r.snapshot_id, positive(r.max_ref_age_ms).unwrap_or(max_ref_age))
        });
        let max_age = property("history.expire.max-snapshot-age-ms");
        let min_kept = property("history.expire.min-snapshots-to-keep").unwrap_or(1);
        let mut kept = HashSet::new();
        for r in kept_refs.into_values() {
            kept.insert(r.snapshot_id);
            if r.kind != "branch" {
                continue;
            }
            let age = positive(r.max_snapshot_age_ms).or(max_age).unwrap_or_else(|| {
                let newest = ancestors(&by_id, r.snapshot_id).take(DEFAULT_SNAPSHOTS);
                newest.map(age_of).fold(0, i64::max).min(MAX_SNAPSHOT_AGE_MS)
            });
            let least = positive(r.min_snapshots_to_keep.map(i64::from)).unwrap_or(min_kept);
            // `least` is positive, so it fits.
            let least = usize::try_from(least).unwrap_or(usize::MAX);
            for (count, s) in ancestors(&by_id, r.snapshot_id).enumerate() {
                if count >= least && older(s.snapshot_id, age) {
                    break;
                }
                kept.insert(s.snapshot_id);
            }
        }
        let snapshots: Vec<i64> = (metadata.snapshots.iter().map(|s| s.snapshot_id))
            .filter(|id| !kept.contains(id))
            .collect();
        if snapshots.is_empty() && refs.is_empty() {
            return None;
        }
        Some(Expiry {
            refs: refs.into_keys().cloned().collect(),
            snapshots,
        })
    }
}

/// Returns the snapshot `from` and its ancestors, newest first, as far as the table holds them. A parent seen before
/// ends the line, so metadata that loops cannot make the writer loop.
pub(super) fn ancestors<'a>(
    by_id: &'a HashMap<i64, &'a Snapshot>,
    from: i64,
) -> impl Iterator<Item = &'a Snapshot> + 'a {
    let mut seen = HashSet::new();
    std::iter::successors(by_id.get(&from).copied(), |s| {
        s.parent_snapshot_id.and_then(|p| by_id.get(&p).copied())
    })
    .take_while(move |s| seen.insert(s.snapshot_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const DAY: i64 = 24 * 60 * 60 * 1000;
    const NOW: i64 = 100 * DAY;

    /// A table whose snapshots are `(id, parent, age in days)`, with `refs` and `properties` as given.
    fn table(
        snapshots: &[(i64, Option<i64>, i64)],
        refs: serde_json::Value,
        properties: &[(&str, &str)],
    ) -> TableMetadata {
        serde_json::from_value(json!({
            "format-version": 2,
            "table-uuid": "u",
            "location": "s3://b/t",
            "last-column-id": 0,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "properties": properties.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<BTreeMap<_, _>>(),
            "snapshots": snapshots.iter().map(|(id, parent, days)| json!({
                "snapshot-id": id, "parent-snapshot-id": parent, "timestamp-ms": NOW - days * DAY,
                "manifest-list": format!("s3://b/t/metadata/snap-{id}.avro"), "summary": {"operation": "append"}
            })).collect::<Vec<_>>(),
            "refs": refs,
        }))
        .unwrap()
    }

    /// Four snapshots on one line, 9, 7, 3 and 1 days old.
    const LINE: [(i64, Option<i64>, i64); 4] = [(1, None, 9), (2, Some(1), 7), (3, Some(2), 3), (4, Some(3), 1)];

    #[test]
    fn snapshots_past_the_age_go_and_the_newest_ones_stay() {
        let main = json!({"main": {"snapshot-id": 4, "type": "branch"}});
        assert_eq!(
            Expiry::of(&table(&LINE, main.clone(), &[]), NOW),
            Some(Expiry {
                refs: vec![],
                snapshots: vec![1, 2],
            })
        );
        let three = [("history.expire.min-snapshots-to-keep", "3")];
        assert_eq!(
            Expiry::of(&table(&LINE, main.clone(), &three), NOW).unwrap().snapshots,
            [1]
        );
        let day = [("history.expire.max-snapshot-age-ms", "86400000")];
        assert_eq!(Expiry::of(&table(&LINE, main, &day), NOW).unwrap().snapshots, [1, 2, 3]);
    }

    #[test]
    fn a_branch_keeps_by_its_own_retention_first() {
        let main = json!({"main": {"snapshot-id": 4, "type": "branch", "max-snapshot-age-ms": 8 * DAY}});
        assert_eq!(Expiry::of(&table(&LINE, main, &[]), NOW).unwrap().snapshots, [1]);
        let main = json!({"main": {"snapshot-id": 4, "type": "branch", "min-snapshots-to-keep": 4}});
        assert_eq!(Expiry::of(&table(&LINE, main, &[]), NOW), None);
    }

    /// A table with a commit each `apart_ms`, up to now. Snapshot ids count up from 1, the oldest.
    fn line(commits: usize, apart_ms: i64, main: serde_json::Value, properties: &[(&str, &str)]) -> TableMetadata {
        let mut table = table(&[], json!({"main": main}), properties);
        table.snapshots = (1..=commits as i64)
            .map(|id| Snapshot {
                snapshot_id: id,
                parent_snapshot_id: (id > 1).then_some(id - 1),
                sequence_number: id,
                timestamp_ms: NOW - (commits as i64 - id) * apart_ms,
                manifest_list: String::new(),
                summary: BTreeMap::new(),
                schema_id: None,
                first_row_id: None,
                added_rows: None,
            })
            .collect();
        table
    }

    /// Returns how many snapshots expire from `table`, after checking that they are the oldest and that nothing else
    /// expires.
    fn oldest_expired(table: &TableMetadata) -> usize {
        let gone = Expiry::of(table, NOW).map_or(Vec::new(), |expiry| expiry.snapshots);
        assert!(gone.iter().copied().eq(1..=gone.len() as i64), "only the oldest go");
        gone.len()
    }

    /// Ten thousand commits this far apart take three and a half days.
    const BUSY_MS: i64 = 30_000;

    #[test]
    fn by_default_a_branch_keeps_five_days_or_its_newest_ten_thousand_whichever_is_fewer() {
        let main = |commits: usize| json!({"snapshot-id": commits, "type": "branch"});
        let more = DEFAULT_SNAPSHOTS + 50;
        let mut busy = line(more, BUSY_MS, main(more), &[]);
        assert_eq!(oldest_expired(&busy), 50);
        // A worker whose clock was a day ahead when it made the 10,000th newest snapshot does not cause other snapshots
        // to expire.
        busy.snapshots[50].timestamp_ms += DAY;
        assert_eq!(oldest_expired(&busy), 50);
        let most = line(DEFAULT_SNAPSHOTS, BUSY_MS, main(DEFAULT_SNAPSHOTS), &[]);
        assert_eq!(oldest_expired(&most), 0);
        // The oldest of the last five days' commits, a minute apart, is the 7,201st newest.
        assert_eq!(oldest_expired(&line(9_000, 60_000, main(9_000), &[])), 9_000 - 7_201);
        // Each branch counts its own: one at an old snapshot keeps what `main` alone would expire.
        (busy.refs).insert("audit".into(), serde_json::from_value(main(50)).unwrap());
        assert_eq!(oldest_expired(&busy), 0);
    }

    #[test]
    fn a_busy_table_keeps_every_snapshot_its_own_retention_does() {
        let commits = DEFAULT_SNAPSHOTS + 50;
        let main = json!({"snapshot-id": commits, "type": "branch"});
        let kept = |main: &serde_json::Value, properties: &[(&str, &str)]| {
            commits - oldest_expired(&line(commits, BUSY_MS, main.clone(), properties))
        };
        let month = ("history.expire.max-snapshot-age-ms", "2592000000");
        assert_eq!(kept(&main, &[month]), commits);
        let least = ("history.expire.min-snapshots-to-keep", "10020");
        assert_eq!(kept(&main, &[least]), 10_020);
        let own_age = json!({"snapshot-id": commits, "type": "branch", "max-snapshot-age-ms": 30 * DAY});
        assert_eq!(kept(&own_age, &[]), commits);
        let own_least = json!({"snapshot-id": commits, "type": "branch", "min-snapshots-to-keep": 10_030});
        assert_eq!(kept(&own_least, &[least]), 10_030);
    }

    #[test]
    fn a_tag_keeps_its_snapshot_until_it_is_past_its_age() {
        let refs = json!({"main": {"snapshot-id": 4, "type": "branch"}, "old": {"snapshot-id": 1, "type": "tag"}});
        let kept = Expiry::of(&table(&LINE, refs.clone(), &[]), NOW).unwrap();
        assert_eq!((kept.refs.len(), kept.snapshots), (0, vec![2]));
        let week = [("history.expire.max-ref-age-ms", "604800000")];
        let gone = Expiry::of(&table(&LINE, refs, &week), NOW).unwrap();
        assert_eq!((gone.refs, gone.snapshots), (vec!["old".to_string()], vec![1, 2]));
    }

    #[test]
    fn main_never_expires_and_a_snapshot_off_its_line_goes() {
        let main = json!({"main": {"snapshot-id": 1, "type": "branch", "max-ref-age-ms": 1}});
        assert_eq!(Expiry::of(&table(&LINE[..1], main, &[]), NOW), None);
        // 5 was left behind when `main` was set back to 4.
        let rolled_back = [LINE[0], LINE[1], LINE[2], LINE[3], (5, Some(4), 8)];
        let main = json!({"main": {"snapshot-id": 4, "type": "branch"}});
        let expiry = Expiry::of(&table(&rolled_back, main, &[]), NOW).unwrap();
        assert_eq!(expiry.snapshots, [1, 2, 5]);
    }

    #[test]
    fn a_table_that_turns_gc_off_or_has_no_main_expires_nothing() {
        let main = json!({"main": {"snapshot-id": 4, "type": "branch"}});
        assert_eq!(Expiry::of(&table(&LINE, main, &[("gc.enabled", "false")]), NOW), None);
        assert_eq!(Expiry::of(&table(&LINE, json!({}), &[]), NOW), None);
    }
}
