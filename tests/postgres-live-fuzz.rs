//! Generated cases against the PostgreSQL table destination on a real PostgreSQL, as `just live-up` runs it.
//!
//! Each seed makes a table of columns drawn from a pool of types and constraints, which the destination, signed in as
//! a user that may only insert, writes in batches: one after another, or several in flight at once. Its values
//! include ones each column refuses. Sometimes the owner changes a column's type between batches. Once every batch is
//! committed, the table must hold:
//!
//! - every row no column refuses, once, with the values it was written with;
//! - no row a column refuses, each refused with why;
//! - of the rows that share a unique value, exactly one, the others refused as duplicates;
//! - after a column changes type, no row, each refused once the table is read again.
//!
//! Point it at `POSTGRES_TEST_HOST`. Under `SMELTR_LIVE_TESTS=required` a missing one fails rather than skips.

use crate::harness::fuzz::{self, Coverage, Rng};
use crate::harness::{self};
use crate::live;
use crate::postgres_live_tests::{COMMITTED, Owner, READER, rows, table_destination, unique};

use std::collections::{BTreeMap, BTreeSet};

use smeltr::io::{Destination, OwnedRecord};

/// Each seed makes a table and writes a few batches to it.
const SEEDS: std::ops::Range<u64> = 0..24;

/// One column of the pool: its name, its type and constraints as the table declares them, the record's type for it,
/// and its values, each as the record's JSON, what the table holds of it as a literal, and whether the column refuses
/// it.
struct Pooled {
    name: &'static str,
    declared: &'static str,
    record: &'static str,
    values: &'static [(&'static str, &'static str, Refused)],
}

/// Why a column refuses a value, if it does.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Refused {
    No,
    /// Before it is sent: a value its type cannot hold.
    AtOnce,
    /// By the database, as the row is written.
    Database,
    /// By the database, when another row holds the same value.
    Duplicate,
}

const POOL: [Pooled; 12] = [
    Pooled {
        name: "n",
        declared: "int4",
        record: "i64",
        values: &[
            ("1", "1", Refused::No),
            ("-5", "-5", Refused::No),
            ("2147483648", "", Refused::AtOnce),
        ],
    },
    Pooled {
        name: "big",
        declared: "bigint UNIQUE",
        record: "i64",
        values: &[
            ("1", "1", Refused::Duplicate),
            ("2", "2", Refused::Duplicate),
            ("3", "3", Refused::Duplicate),
        ],
    },
    Pooled {
        name: "s",
        declared: "text",
        record: "str",
        values: &[
            (r#""a""#, "a", Refused::No),
            (r#""ü ✓""#, "ü ✓", Refused::No),
            (r#""""#, "", Refused::No),
            (r#""x\u0000y""#, "", Refused::Database),
        ],
    },
    Pooled {
        name: "short",
        declared: "varchar(3)",
        record: "str",
        values: &[(r#""ab""#, "ab", Refused::No), (r#""abcd""#, "", Refused::Database)],
    },
    Pooled {
        name: "pos",
        declared: "bigint CHECK (pos >= 0)",
        record: "i64",
        values: &[
            ("0", "0", Refused::No),
            ("7", "7", Refused::No),
            ("-1", "", Refused::Database),
        ],
    },
    Pooled {
        name: "dom",
        declared: "positive",
        record: "i64",
        values: &[("1", "1", Refused::No), ("0", "", Refused::Database)],
    },
    Pooled {
        name: "j",
        declared: "jsonb",
        record: "{a: i64, ...}",
        values: &[
            (r#"{"a": 1, "b": "x"}"#, r#"{"a": 1, "b": "x"}"#, Refused::No),
            (r#"{"a": 2}"#, r#"{"a": 2}"#, Refused::No),
        ],
    },
    Pooled {
        name: "at",
        declared: "timestamptz",
        record: "datetime",
        values: &[(
            "\"2026-01-02T03:04:05.123456Z\"",
            "2026-01-02T03:04:05.123456Z",
            Refused::No,
        )],
    },
    Pooled {
        name: "ok",
        declared: "bool NOT NULL",
        record: "bool",
        values: &[("true", "true", Refused::No), ("false", "false", Refused::No)],
    },
    Pooled {
        name: "f",
        declared: "float8",
        record: "f64",
        values: &[
            ("1.5", "1.5", Refused::No),
            ("1e300", "1e300", Refused::No),
            ("-2.25", "-2.25", Refused::No),
        ],
    },
    Pooled {
        name: "u",
        declared: "uuid",
        record: "str",
        values: &[
            (
                r#""f79c3e09-677c-4bbd-a479-3f349cb785e7""#,
                "f79c3e09-677c-4bbd-a479-3f349cb785e7",
                Refused::No,
            ),
            (r#""nope""#, "", Refused::AtOnce),
        ],
    },
    Pooled {
        name: "tags",
        declared: "text[]",
        record: "array<str>",
        values: &[(r#"["x", "y"]"#, "{x,y}", Refused::No), ("[]", "{}", Refused::No)],
    },
];

/// What a run must reach over its seeds.
const COVERED: &[&str] = &[
    "row written",
    "refused at once",
    "refused by the database",
    "refused null",
    "refused once the table is read again",
    "duplicate refused",
    "batches in flight at once",
    "column changed",
    "column n",
    "column big",
    "column s",
    "column short",
    "column pos",
    "column dom",
    "column j",
    "column at",
    "column ok",
    "column f",
    "column u",
    "column tags",
];

/// One row: its id and, by column, its value's place in the column's pool, or `None` for null.
struct Row {
    id: i64,
    values: Vec<Option<usize>>,
}

fn run(host: &str, port: u16, seed: u64, reached: &mut BTreeSet<String>) -> Result<(), String> {
    let mut rng = Rng::seeded(seed);
    let owner = Owner::connect(host, port);
    let table = unique(&format!("fuzz{seed}"));
    let domain = format!("{table}_positive");
    let mut columns: Vec<&Pooled> = POOL.iter().filter(|_| rng.chance(3)).collect();
    if columns.is_empty() {
        columns.push(rng.pick(&POOL));
    }
    for c in &columns {
        reached.insert(format!("column {}", c.name));
    }
    let declared: Vec<String> = (columns.iter())
        .map(|c| format!("{} {}", c.name, c.declared.replace("positive", &domain)))
        .collect();
    owner.run(&format!(
        "CREATE DOMAIN {domain} AS int4 CHECK (VALUE > 0); \
         CREATE TABLE {table} (id bigint PRIMARY KEY, {}, _raw text, smeltr jsonb, rest jsonb); \
         GRANT INSERT ON {table} TO {READER};",
        declared.join(", ")
    ));
    let code: Vec<String> = (columns.iter()).map(|c| format!("{}: {};", c.name, c.record)).collect();
    let plan = harness::compile_ok(vec![harness::code(
        0,
        &format!("id: i64; {} Object.assign($, json(_raw));", code.join(" ")),
    )]);
    let d = table_destination(host, port, READER, &table, &plan);

    let mut next = 0;
    let batches: Vec<Vec<Row>> = (0..1 + rng.below(4))
        .map(|_| {
            (0..1 + rng.below(30))
                .map(|_| {
                    next += 1;
                    let values = (columns.iter())
                        .map(|c| (!rng.chance(8)).then(|| rng.below(c.values.len())))
                        .collect();
                    Row { id: next, values }
                })
                .collect()
        })
        .collect();
    let text = |row: &Row| {
        let mut members = vec![format!(r#""id": {}"#, row.id)];
        for (c, v) in columns.iter().zip(&row.values) {
            if let Some(v) = v {
                members.push(format!(r#""{}": {}"#, c.name, c.values[*v].0));
            }
        }
        format!("{{{}}}", members.join(", "))
    };

    let at_once = batches.len() > 1 && rng.chance(2);
    // A column whose type the owner changes after the first batch: every row written to it after is refused.
    let changed = (batches.len() > 1 && !at_once && rng.chance(3))
        .then(|| {
            columns
                .iter()
                .position(|c| c.record == "str" && !c.declared.contains("NOT NULL"))
        })
        .flatten();
    let mut refused: BTreeMap<i64, String> = BTreeMap::new();
    let mut written_after_change = BTreeSet::new();
    let mut batch_of = Vec::new();
    for (b, batch) in batches.iter().enumerate() {
        let texts: Vec<String> = batch.iter().map(text).collect();
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        batch_of.push(rows(&plan, &texts));
        if b == 1
            && let Some(c) = changed
        {
            reached.insert("column changed".into());
            owner.run(&format!(
                "ALTER TABLE {table} ALTER COLUMN {} TYPE bigint USING NULL",
                columns[c].name
            ));
            written_after_change.extend(batches[1..].iter().flatten().map(|r| r.id));
        }
        if !at_once {
            for r in deliver(d.as_ref(), &[(b as u64 + 1, &batch_of[b])])? {
                refused.insert(batch[r.doc].id, r.why);
            }
        }
    }
    if at_once {
        reached.insert("batches in flight at once".into());
        let sends: Vec<(u64, &[OwnedRecord])> = (batch_of.iter().enumerate())
            .map(|(b, rows)| (b as u64 + 1, rows.as_slice()))
            .collect();
        for r in deliver(d.as_ref(), &sends)? {
            refused.insert(batches[r.batch as usize - 1][r.doc].id, r.why);
        }
    }

    // Every row the table should hold or refuse.
    let mut unique: BTreeMap<usize, Vec<i64>> = BTreeMap::new();
    let mut to_refuse = BTreeSet::new();
    let all: Vec<&Row> = batches.iter().flatten().collect();
    for row in &all {
        let mut why = None;
        for (c, (column, v)) in columns.iter().zip(&row.values).enumerate() {
            let refusal = match v {
                None if column.declared.contains("NOT NULL") => Some(("refused null", Refused::AtOnce)),
                None => None,
                Some(v) => match column.values[*v].2 {
                    Refused::AtOnce => Some(("refused at once", Refused::AtOnce)),
                    Refused::Database => Some(("refused by the database", Refused::Database)),
                    _ => None,
                },
            };
            let refusal = match (changed == Some(c) && written_after_change.contains(&row.id), v) {
                (true, _) => Some(("refused once the table is read again", Refused::Database)),
                _ => refusal,
            };
            why = why.or(refusal);
        }
        match (why, refused.get(&row.id)) {
            (Some((what, _)), Some(_)) => {
                reached.insert(what.into());
                to_refuse.insert(row.id);
            }
            (Some((what, _)), None) => return Err(format!("row {} was written, and should be {what}", row.id)),
            (None, _) => {
                for (column, v) in columns.iter().zip(&row.values) {
                    if let (Refused::Duplicate, Some(v)) = (column.values[0].2, v) {
                        unique.entry(*v).or_default().push(row.id);
                    }
                }
            }
        }
    }
    let held: BTreeSet<i64> = owner
        .one(&format!(
            "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '') FROM {table}"
        ))
        .split(',')
        .filter(|s| !s.is_empty())
        .map(|s| s.parse().expect("an id"))
        .collect();
    // Of the rows that share a unique value, exactly one is held.
    for ids in unique.values() {
        let kept: Vec<&i64> = ids.iter().filter(|id| held.contains(id)).collect();
        if kept.len() != 1 {
            let why: Vec<_> = ids.iter().map(|id| refused.get(id)).collect();
            return Err(format!(
                "of rows {ids:?}, which share a unique value, the table holds {kept:?}: {why:?}"
            ));
        }
        for id in ids.iter().filter(|id| !held.contains(id)) {
            match refused.get(id) {
                Some(why) if why.contains("duplicate key") => reached.insert("duplicate refused".into()),
                other => return Err(format!("row {id} is not held, and was refused as {other:?}")),
            };
        }
    }
    for row in &all {
        match (held.contains(&row.id), refused.get(&row.id)) {
            (true, Some(why)) => return Err(format!("row {} is held, and was refused: {why}", row.id)),
            (false, None) => return Err(format!("row {} is neither held nor refused", row.id)),
            (false, Some(_)) if to_refuse.contains(&row.id) || unique.values().flatten().any(|id| *id == row.id) => {
                continue;
            }
            (false, Some(why)) => return Err(format!("row {} was refused: {why}", row.id)),
            (true, None) => {}
        }
        reached.insert("row written".into());
        // Each value as the table holds it.
        let mut checks = vec![format!("id = {}", row.id)];
        for (c, (column, v)) in columns.iter().zip(&row.values).enumerate() {
            let literal = |v: &str| format!("'{}'", v.replace('\'', "''"));
            checks.push(match v {
                None => format!("{} IS NULL", column.name),
                // The change set the column null in every row it held.
                Some(_) if changed == Some(c) => format!("{} IS NULL", column.name),
                Some(v) => {
                    let ty = column
                        .declared
                        .split(' ')
                        .next()
                        .expect("a type")
                        .replace("positive", "int4");
                    format!("{} = {}::{ty}", column.name, literal(column.values[*v].1))
                }
            });
        }
        let found = owner.one(&format!("SELECT count(*) FROM {table} WHERE {}", checks.join(" AND ")));
        if found != "1" {
            return Err(format!(
                "row {} does not hold its values: {}",
                row.id,
                checks.join(" AND ")
            ));
        }
    }
    owner.run(&format!("DROP TABLE {table}; DROP DOMAIN {domain};"));
    Ok(())
}

/// A row the destination refused: its batch, its place in the batch, and why.
struct Refusal {
    batch: u64,
    doc: usize,
    why: String,
}

/// Sends each of `batches`, as its batch id, before waiting for any, and returns every row refused, by its batch and
/// place, with why. A batch that comes back undelivered, as one written to a table that changed, is sent again.
fn deliver(d: &dyn Destination, batches: &[(u64, &[OwnedRecord])]) -> Result<Vec<Refusal>, String> {
    let mut refused = Vec::new();
    let mut waiting: BTreeMap<u64, &[OwnedRecord]> = BTreeMap::new();
    let mut tries = 0;
    let send = |batch: u64, rows: &[OwnedRecord], refused: &mut Vec<Refusal>| {
        d.prepare(rows).map_err(|e| e.to_string())?;
        match d.send(batch, rows) {
            Ok(at_once) => refused.extend(at_once.into_iter().map(|r| Refusal {
                batch,
                doc: r.doc,
                why: r.reason,
            })),
            Err(e) => return Err(format!("batch {batch} was not handed over: {e:?}")),
        }
        Ok::<(), String>(())
    };
    for (batch, rows) in batches {
        send(*batch, rows, &mut refused)?;
        waiting.insert(*batch, rows);
    }
    while !waiting.is_empty() {
        let done = harness::wait_for("a batch to commit", COMMITTED, || {
            let done = d.poll_completions().expect("polled");
            (!done.is_empty()).then_some(done)
        })?;
        for completion in done {
            let batch = completion.batch;
            let rows = waiting.remove(&batch).ok_or(format!("batch {batch} answered twice"))?;
            refused.extend(completion.rejections.into_iter().map(|r| Refusal {
                batch,
                doc: r.doc,
                why: r.reason,
            }));
            if completion.undelivered.is_some() {
                tries += 1;
                if tries > 4 {
                    return Err(format!("batch {batch} stays undelivered: {:?}", completion.undelivered));
                }
                send(batch, rows, &mut refused)?;
                waiting.insert(batch, rows);
            }
        }
    }
    Ok(refused)
}

#[test]
fn seeded_tables_hold_each_row_once_and_refuse_alone_those_they_cannot_hold() {
    let Some((host, port)) = live::postgres("seeded_tables_hold_each_row_once_and_refuse_alone_those_they_cannot_hold")
    else {
        return;
    };
    let mut reached = BTreeSet::new();
    fuzz::run(SEEDS, |seed| run(&host, port, seed, &mut reached));
    let mut coverage = Coverage::new(COVERED.iter().copied());
    reached.iter().for_each(|name| coverage.reach(name.as_str()));
    coverage.assert_complete();
}
