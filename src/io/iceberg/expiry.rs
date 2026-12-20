//! Snapshot expiry: which snapshots and refs a table's retention policy lets go, as the spec's Snapshot Retention
//! Policy says (https://iceberg.apache.org/spec/#snapshot-retention-policy).

use std::collections::{BTreeMap, HashMap, HashSet};

use super::metadata::{MAIN, Snapshot, TableMetadata};

/// Iceberg's default for `history.expire.max-snapshot-age-ms`, used when a table sets none
/// (https://iceberg.apache.org/docs/latest/configuration/#table-behavior-properties): five days.
const MAX_SNAPSHOT_AGE_MS: i64 = 5 * 24 * 60 * 60 * 1000;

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
    /// Snapshots no remaining ref keeps; oldest first when `one_line` is `Some`.
    pub(crate) snapshots: Vec<i64>,
    /// The oldest snapshot `main` keeps, when `main` is the table's only ref and every snapshot is on its line: the case
    /// in which the spec lets a file go when the snapshot that removed it expires. `None` otherwise.
    pub(crate) one_line: Option<i64>,
}

impl Expiry {
    /// Returns what `metadata`'s retention policy lets go at `now_ms`. `None` when nothing goes, when the table has no `main`,
    /// or when it sets `gc.enabled` to `false`, which forbids expiry.
    pub(crate) fn of(metadata: &TableMetadata, now_ms: i64) -> Option<Expiry> {
        let positive = |own: Option<i64>, default: i64| own.filter(|&n| n > 0).unwrap_or(default);
        let property =
            |key: &str, default| positive(metadata.properties.get(key).and_then(|v| v.parse().ok()), default);
        if !gc_enabled(metadata) {
            return None;
        }
        let main = metadata.refs.get(MAIN)?.snapshot_id;
        let by_id: HashMap<i64, &Snapshot> = metadata.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
        let older = |id: i64, age_ms: i64| {
            by_id
                .get(&id)
                .is_some_and(|s| now_ms.saturating_sub(s.timestamp_ms) > age_ms)
        };
        let max_ref_age = property("history.expire.max-ref-age-ms", i64::MAX);
        let (refs, kept_refs): (BTreeMap<_, _>, BTreeMap<_, _>) = metadata
            .refs
            .iter()
            .partition(|(name, r)| *name != MAIN && older(r.snapshot_id, positive(r.max_ref_age_ms, max_ref_age)));
        let max_age = property("history.expire.max-snapshot-age-ms", MAX_SNAPSHOT_AGE_MS);
        let min_kept = property("history.expire.min-snapshots-to-keep", 1);
        let mut kept = HashSet::new();
        let mut oldest = main;
        for (name, r) in kept_refs {
            kept.insert(r.snapshot_id);
            if r.kind != "branch" {
                continue;
            }
            let age = positive(r.max_snapshot_age_ms, max_age);
            let least = positive(r.min_snapshots_to_keep.map(i64::from), min_kept);
            // `least` is positive, so it fits.
            let least = usize::try_from(least).unwrap_or(usize::MAX);
            for (count, s) in ancestors(&by_id, r.snapshot_id).enumerate() {
                if count >= least && older(s.snapshot_id, age) {
                    break;
                }
                kept.insert(s.snapshot_id);
                if name == MAIN {
                    oldest = s.snapshot_id;
                }
            }
        }
        let line: Vec<i64> = ancestors(&by_id, main).map(|s| s.snapshot_id).collect();
        let one_line = metadata.refs.len() == 1 && line.len() == by_id.len();
        // On one line, snapshots are put oldest first by following their parents: neither the table's list nor the
        // sequence numbers (0 for the snapshots written under v1) give that order.
        let order: Vec<i64> = match one_line {
            true => line.into_iter().rev().collect(),
            false => metadata.snapshots.iter().map(|s| s.snapshot_id).collect(),
        };
        let snapshots: Vec<i64> = order.into_iter().filter(|id| !kept.contains(id)).collect();
        if snapshots.is_empty() && refs.is_empty() {
            return None;
        }
        Some(Expiry {
            refs: refs.into_keys().cloned().collect(),
            snapshots,
            one_line: one_line.then_some(oldest),
        })
    }
}

/// Returns the snapshot `from` and its ancestors, newest first, as far as the table holds them. A parent seen before
/// ends the line, so metadata that loops cannot make the writer loop.
fn ancestors<'a>(by_id: &'a HashMap<i64, &'a Snapshot>, from: i64) -> impl Iterator<Item = &'a Snapshot> + 'a {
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
                one_line: Some(3)
            })
        );
        let three = [("history.expire.min-snapshots-to-keep", "3")];
        assert_eq!(
            Expiry::of(&table(&LINE, main.clone(), &three), NOW).unwrap().snapshots,
            [1]
        );
        let day = [("history.expire.max-snapshot-age-ms", "86400000")];
        assert_eq!(
            Expiry::of(&table(&LINE, main.clone(), &day), NOW).unwrap().snapshots,
            [1, 2, 3]
        );
        // Listed newest first, with every sequence number 0 as in a table upgraded from v1, they still come out oldest
        // first.
        let newest_first: Vec<_> = LINE.into_iter().rev().collect();
        assert_eq!(
            Expiry::of(&table(&newest_first, main, &day), NOW).unwrap().snapshots,
            [1, 2, 3]
        );
    }

    #[test]
    fn a_branch_keeps_by_its_own_retention_first() {
        let main = json!({"main": {"snapshot-id": 4, "type": "branch", "max-snapshot-age-ms": 8 * DAY}});
        assert_eq!(Expiry::of(&table(&LINE, main, &[]), NOW).unwrap().snapshots, [1]);
        let main = json!({"main": {"snapshot-id": 4, "type": "branch", "min-snapshots-to-keep": 4}});
        assert_eq!(Expiry::of(&table(&LINE, main, &[]), NOW), None);
    }

    #[test]
    fn a_tag_keeps_its_snapshot_until_it_is_past_its_age() {
        let refs = json!({"main": {"snapshot-id": 4, "type": "branch"}, "old": {"snapshot-id": 1, "type": "tag"}});
        let kept = Expiry::of(&table(&LINE, refs.clone(), &[]), NOW).unwrap();
        assert_eq!((kept.refs.len(), kept.snapshots, kept.one_line), (0, vec![2], None));
        let week = [("history.expire.max-ref-age-ms", "604800000")];
        let gone = Expiry::of(&table(&LINE, refs, &week), NOW).unwrap();
        assert_eq!(
            (gone.refs, gone.snapshots, gone.one_line),
            (vec!["old".to_string()], vec![1, 2], None)
        );
    }

    #[test]
    fn main_never_expires_and_a_snapshot_off_its_line_is_not_one_line() {
        let main = json!({"main": {"snapshot-id": 1, "type": "branch", "max-ref-age-ms": 1}});
        assert_eq!(Expiry::of(&table(&LINE[..1], main, &[]), NOW), None);
        // 5 was left behind when `main` was set back to 4.
        let rolled_back = [LINE[0], LINE[1], LINE[2], LINE[3], (5, Some(4), 8)];
        let main = json!({"main": {"snapshot-id": 4, "type": "branch"}});
        let expiry = Expiry::of(&table(&rolled_back, main, &[]), NOW).unwrap();
        assert_eq!((expiry.snapshots, expiry.one_line), (vec![1, 2, 5], None));
    }

    #[test]
    fn a_table_that_turns_gc_off_or_has_no_main_expires_nothing() {
        let main = json!({"main": {"snapshot-id": 4, "type": "branch"}});
        assert_eq!(Expiry::of(&table(&LINE, main, &[("gc.enabled", "false")]), NOW), None);
        assert_eq!(Expiry::of(&table(&LINE, json!({}), &[]), NOW), None);
    }
}
