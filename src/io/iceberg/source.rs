//! The Iceberg source: a [`TableQueue`](crate::io::table_source::TableQueue) over the snapshots of a table's main
//! branch. It never writes to the table.
//!
//! A commit's version is its snapshot's sequence number, which counts up over every branch of the table. A version that
//! no snapshot of main has was committed to another branch, or was rolled back, and holds no rows to send.
//!
//! Which rows of a commit it sends:
//!
//! | the commit | the rows sent |
//! |---|---|
//! | only rearranges rows (its operation is `replace`), as compaction does | none |
//! | adds data files and removes none | every row of the added files, except rows the same commit deletes |
//! | adds delete files alone | none |
//! | replaces data files in a table of format version 3 or later, which tracks rows | the rows of the new files last updated by this commit |
//! | replaces data files in any other table | every row of the new files, or none, as [`RewrittenFiles`] says |

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::Schema as ArrowSchema;

use super::catalog::Catalog;
use super::manifest::{FileContent, Status};
use super::metadata::{Schema, Snapshot, TableMetadata};
use super::read::{Deletes, Files, Listed, last_updated};
use super::schema::{initial_defaults, with_field_ids};
use super::table::{catalog, load, opened, supported};
use crate::core::column::DataType;
use crate::io::IoError;
use crate::io::arrow_values;
use crate::io::compact::By;
use crate::io::object_source::TableFile;
use crate::io::objects::{Location, Objects};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{IcebergTable, RewrittenFiles, StartPosition, TableSourceConfig, Tls};
use crate::io::sql_source::Described;
use crate::io::table_source::{self, RESERVE, Read, STALL_AFTER, SourceTable, TableLog};
use crate::memory_bank::{MemoryBank, MemoryGrant};
use crate::plan::fields::SourceMeta;
use crate::sync::Mutex;

/// An Iceberg table's snapshots, read for the source `config` describes.
pub(crate) struct IcebergLog {
    catalog: Mutex<Catalog>,
    /// The table's uuid when it was opened. A different table of the same name has a different one.
    uuid: String,
    objects: Objects,
    location: Location,
    config: TableSourceConfig<IcebergTable>,
    /// The table as its commits were last read. Taken only by a read of them.
    table: Mutex<Option<Table>>,
}

/// The table as its catalog gave it.
struct Table {
    metadata: TableMetadata,
    /// The snapshots of main that the table keeps, the newest first.
    main: Vec<Snapshot>,
    columns: Arc<Columns>,
}

/// How the source's fields are read from the table's files.
struct Columns {
    table: Schema,
    /// The field id of the table's column for each of the source's fields.
    fields: Vec<i32>,
}

/// A data file, and which of its rows to send.
#[derive(Clone)]
pub(crate) struct File {
    data: Arc<Listed>,
    deletes: Arc<Held>,
    columns: Arc<Columns>,
    /// Send only the rows this commit changed or added, or None for every row.
    changed_in: Option<i64>,
}

/// The delete files that may apply to the files of one read, and the memory they take.
struct Held {
    deletes: Deletes,
    _held: MemoryGrant,
}

impl IcebergLog {
    /// The snapshots of the table `uuid` names, whose location is `location`, in `objects`.
    pub(super) fn new(
        config: TableSourceConfig<IcebergTable>,
        catalog: Catalog,
        uuid: String,
        objects: Objects,
        location: Location,
    ) -> IcebergLog {
        IcebergLog {
            catalog: Mutex::new(catalog),
            uuid,
            objects,
            location,
            config,
            table: Mutex::new(None),
        }
    }

    fn files(&self) -> Files<'_> {
        Files {
            objects: &self.objects,
            location: &self.location,
        }
    }

    /// The table as it is now. Err when it is gone, or another table of its name, or one the source does not read.
    fn read(&self) -> Result<Table, String> {
        let metadata = load(&mut self.catalog.lock(), &self.config.table)?.metadata;
        if metadata.table_uuid != self.uuid {
            return Err("another table replaced it".to_string());
        }
        supported(&metadata, &self.config.table, "read")?;
        let columns = Arc::new(Columns::of(schema_of(&metadata)?, &self.config.fields)?);
        let main = main_of(&metadata);
        Ok(Table {
            metadata,
            main,
            columns,
        })
    }

    /// Every live file of the table at `snapshot`.
    fn whole(&self, table: &Table, snapshot: &Snapshot, each: &mut dyn FnMut(&str, File)) -> Result<(), String> {
        let mut held = self.objects.memory.grant();
        let (deletes, data): (Vec<_>, Vec<_>) = (self.files().manifests(snapshot, &mut held)?)
            .into_iter()
            .partition(|m| m.lists_deletes());
        let live = |listed: Vec<Listed>| listed.into_iter().filter(|l| l.entry.status != Status::Deleted);
        let mut applying = Vec::new();
        for manifest in &deletes {
            applying.extend(live(self.files().listed(manifest, &mut held)?));
        }
        let deletes = Arc::new(Held {
            deletes: Deletes::new(applying, &table.metadata),
            _held: held,
        });
        for manifest in &data {
            let mut held = self.objects.memory.grant();
            for data in live(self.files().listed(manifest, &mut held)?) {
                table.give(data, &deletes, None, each);
            }
        }
        Ok(())
    }

    /// The files the commit of `snapshot` adds that hold rows to send.
    fn commit(&self, table: &Table, snapshot: &Snapshot, each: &mut dyn FnMut(&str, File)) -> Result<(), String> {
        if snapshot.summary.get("operation").is_some_and(|o| o == "replace") {
            return Ok(());
        }
        let mut held = self.objects.memory.grant();
        let (mut added, mut deletes, mut rewrites) = (Vec::new(), Vec::new(), false);
        // The commit's own files are in the manifests it adds. A delete file an earlier commit added applies to none of
        // its data files.
        for manifest in self.files().manifests(snapshot, &mut held)? {
            if manifest.added_snapshot_id != snapshot.snapshot_id {
                continue;
            }
            for listed in self.files().listed(&manifest, &mut held)? {
                if listed.entry.snapshot_id != Some(snapshot.snapshot_id) {
                    continue;
                }
                match (listed.entry.content, listed.entry.status) {
                    (FileContent::Data, Status::Added) => added.push(listed),
                    (FileContent::Data, Status::Deleted) => rewrites = true,
                    (_, Status::Added) => deletes.push(listed),
                    _ => {}
                }
            }
        }
        // A snapshot made before the table was upgraded to format version 3 tracks no rows.
        let tracked = snapshot.first_row_id.is_some();
        if rewrites && !tracked && self.config.rewritten_files == RewrittenFiles::Skip {
            return Ok(());
        }
        let deletes = Arc::new(Held {
            deletes: Deletes::new(deletes, &table.metadata),
            _held: held,
        });
        for data in added {
            table.give(data, &deletes, tracked.then_some(snapshot.sequence_number), each);
        }
        Ok(())
    }
}

impl Table {
    /// The version of main's newest snapshot, 0 for a table with none.
    fn version(&self) -> i64 {
        self.main.first().map_or(0, |newest| newest.sequence_number)
    }

    /// Whether main had a snapshot older than the oldest it keeps.
    fn expired(&self) -> bool {
        self.main
            .last()
            .is_some_and(|oldest| oldest.parent_snapshot_id.is_some())
    }

    /// Main's snapshot of `version`, or None when main has none. Err when the table no longer keeps main's snapshots of
    /// that far back.
    fn at(&self, version: i64) -> Result<Option<&Snapshot>, String> {
        let found = self.main.iter().find(|s| s.sequence_number == version);
        let oldest = self.main.last().map_or(0, |oldest| oldest.sequence_number);
        match found {
            None if self.expired() && version < oldest => Err(expired(version)),
            found => Ok(found),
        }
    }

    /// The read that starts at main's first commit made at `millis` or later: the whole table when main no longer goes
    /// back that far, and None when no commit is that late yet.
    fn start_at(&self, millis: i64) -> Option<Read> {
        let first = self.main.iter().rfind(|s| s.timestamp_ms >= millis)?;
        let oldest = self.main.last().is_some_and(|s| s.snapshot_id == first.snapshot_id);
        // Every snapshot made before the table was upgraded from format version 1 has the version 0.
        let whole = first.sequence_number == 0 || oldest && self.expired() && first.timestamp_ms > millis;
        Some(match whole {
            true => Read::Table(self.version()),
            false => Read::Commit(first.sequence_number),
        })
    }

    fn give(&self, data: Listed, deletes: &Arc<Held>, changed_in: Option<i64>, each: &mut dyn FnMut(&str, File)) {
        let data = Arc::new(data);
        let file = File {
            data: data.clone(),
            deletes: deletes.clone(),
            columns: self.columns.clone(),
            changed_in,
        };
        each(&data.entry.file_path, file);
    }
}

/// The snapshots of main that the table `metadata` describes keeps, the newest first.
fn main_of(metadata: &TableMetadata) -> Vec<Snapshot> {
    let kept: HashMap<i64, &Snapshot> = metadata.snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    std::iter::successors(metadata.current_snapshot(), |s| {
        kept.get(&s.parent_snapshot_id?).copied()
    })
    .cloned()
    .collect()
}

fn schema_of(metadata: &TableMetadata) -> Result<&Schema, String> {
    metadata
        .schema()
        .ok_or_else(|| "the table has no current schema".into())
}

/// Why a source cannot go on when the table no longer keeps the snapshot of `version`.
fn expired(version: i64) -> String {
    format!(
        "the table no longer keeps the snapshot of sequence number {version}, which this source reads next, so rows \
         may be missed; add a new source to read the table again"
    )
}

impl SourceTable for IcebergLog {
    type At = IcebergTable;
    const META: SourceMeta = SourceMeta::ICEBERG;

    fn connect(
        config: &TableSourceConfig<IcebergTable>,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        sources: &Arc<MemoryBank>,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<IcebergLog, IoError> {
        let table = &config.table;
        let mut catalog = catalog(table, "the iceberg source", tls, STALL_AFTER, secrets, &runtime)?;
        let loaded = (catalog.load_table(&table.namespace, &table.name)?)
            .ok_or_else(|| IoError::transient(format!("there is no Iceberg table {}", table.full_name())))?;
        let (location, store) = opened(table, &loaded, &catalog, tls, STALL_AFTER, secrets, &runtime)?;
        let objects = Objects {
            store,
            runtime,
            stall_after: STALL_AFTER,
            memory: sources.open(RESERVE),
            room: None,
        };
        Ok(IcebergLog::new(
            config.clone(),
            catalog,
            loaded.metadata.table_uuid,
            objects,
            location,
        ))
    }

    fn name(&self) -> String {
        self.config.table.full_name()
    }

    fn objects(&self) -> &Objects {
        &self.objects
    }

    fn describe(&self) -> Result<Vec<Described>, String> {
        let metadata = load(&mut self.catalog.lock(), &self.config.table)?.metadata;
        supported(&metadata, &self.config.table, "read")?;
        let schema = schema_of(&metadata)?;
        let (columns, _) = with_field_ids(&ArrowSchema::empty(), schema)?;
        Ok((columns.fields().iter())
            .filter_map(|column| {
                let field = schema.fields.iter().find(|f| f.name == *column.name())?;
                Some(Described {
                    name: field.name.clone(),
                    database_type: field.field_type.to_string(),
                    suggested: Some(arrow_values::suggested(column)),
                    table: None,
                    unique: false,
                })
            })
            .collect())
    }

    fn reading(mut self, fields: Arc<[(String, DataType)]>) -> IcebergLog {
        self.config.fields = fields;
        self
    }
}

impl TableLog for IcebergLog {
    type File = File;

    fn id(&self) -> Result<String, String> {
        Ok(load(&mut self.catalog.lock(), &self.config.table)?.metadata.table_uuid)
    }

    fn had_id(&self, _: &str, _: i64) -> Result<bool, String> {
        Ok(false)
    }

    fn start(&self) -> Result<Option<Read>, String> {
        let now = self.read()?;
        Ok(match self.config.start {
            StartPosition::Timestamp(millis) => now.start_at(millis),
            StartPosition::Earliest => Some(Read::Table(now.version())),
            StartPosition::Latest => Some(Read::Commit(now.version() + 1)),
        })
    }

    fn files(&self, read: Read, each: &mut dyn FnMut(&str, File)) -> Result<Option<String>, String> {
        let (Read::Table(version) | Read::Commit(version)) = read;
        let mut held = self.table.lock();
        // A failed read keeps no table, so the next read asks the catalog what became of its snapshot.
        let table = match held.take() {
            Some(table) if version <= table.version() => table,
            _ => self.read()?,
        };
        let there = match read {
            Read::Table(version) => {
                // Every snapshot made before the table was upgraded from format version 1 has the version 0, so several
                // can share a version. Main's newest of them is the one to find.
                let mut snapshots = table.main.iter().chain(&table.metadata.snapshots);
                match snapshots.find(|s| s.sequence_number == version) {
                    Some(snapshot) => self.whole(&table, snapshot, each)?,
                    // The table had no snapshot yet.
                    None if version == 0 && table.at(0)?.is_none() => {}
                    None => return Err(expired(version)),
                }
                true
            }
            Read::Commit(version) => match table.at(version)? {
                Some(snapshot) => {
                    self.commit(&table, snapshot, each)?;
                    true
                }
                None => version < table.version(),
            },
        };
        *held = Some(table);
        Ok(there.then(|| self.uuid.clone()))
    }

    fn open(&self, file: &File) -> Result<TableFile, String> {
        let deletes = file.deletes.deletes.of(&file.data)?;
        let mut ids = file.columns.fields.clone();
        for id in deletes.iter().flat_map(|d| &d.entry.equality_ids) {
            if !ids.contains(id) {
                ids.push(*id);
            }
        }
        let (columns, by) = file.columns.read(&ids)?;
        let mut held = self.objects.memory.grant();
        let mut read: Vec<_> = columns.fields().iter().cloned().collect();
        let changed_in = file.changed_in;
        if changed_in.is_some() {
            read.push(Arc::new(last_updated()));
        }
        let schema = Arc::new(ArrowSchema::new(read));
        let (input, equality) = (self.files()).input(&file.data.entry, &deletes, &schema, &by, &mut held)?;
        Ok(TableFile {
            fields: self.config.fields.clone(),
            columns: (columns.fields().iter().take(file.columns.fields.len()).cloned()).collect(),
            schema,
            by,
            input,
            kept: Box::new(move |batch: &RecordBatch| {
                let kept = equality.kept(batch)?;
                let Some(version) = changed_in else { return Ok(kept) };
                let versions = batch.column(batch.num_columns() - 1).as_primitive::<Int64Type>();
                Ok(Some(
                    (versions.iter().enumerate())
                        .map(|(row, v)| Some(v == Some(version) && kept.as_ref().is_none_or(|k| k.value(row))))
                        .collect(),
                ))
            }),
            _held: held,
        })
    }

    fn gone(&self, file: &File) -> Result<Option<String>, String> {
        // A file in another bucket, or whose deletes cannot be matched, is one the source cannot read, not one that is
        // gone.
        let deletes = file.deletes.deletes.of(&file.data).unwrap_or_default();
        let paths: Vec<_> = std::iter::once(file.data.as_ref())
            .chain(deletes)
            .filter_map(|f| self.location.key_of(&f.entry.file_path).ok())
            .collect();
        table_source::missing(&self.objects, &paths)
    }

    fn commits_from(&self, from: i64) -> Result<usize, String> {
        let now = self.read()?;
        Ok(now.main.iter().take_while(|s| s.sequence_number >= from).count())
    }
}

impl Columns {
    /// The columns of `table` that `fields` are read from. Err names a field the table has no column for, or a column
    /// no file can be read into.
    fn of(table: &Schema, fields: &[(String, DataType)]) -> Result<Columns, String> {
        let ids = (fields.iter())
            .map(|(name, _)| {
                (table.fields.iter().find(|column| &column.name == name))
                    .map(|column| column.id)
                    .ok_or_else(|| format!("the table has no column {name:?}, which the source declares"))
            })
            .collect::<Result<Vec<i32>, String>>()?;
        let columns = Columns {
            table: table.clone(),
            fields: ids,
        };
        let (read, _) = columns.read(&columns.fields)?;
        match (fields.iter()).find(|(name, _)| read.field_with_name(name).is_err()) {
            Some((name, _)) => Err(format!(
                "the table's column {name:?} has a type its data files do not hold"
            )),
            None => Ok(columns),
        }
    }

    /// The columns `ids` names of the table's own, in that order, as its files are read, and how a file's are matched
    /// to them.
    fn read(&self, ids: &[i32]) -> Result<(Arc<ArrowSchema>, By), String> {
        let column = |id: &i32| self.table.fields.iter().find(|f| f.id == *id).cloned();
        let table = Schema {
            fields: ids.iter().filter_map(column).collect(),
            ..self.table.clone()
        };
        let (read, _) = with_field_ids(&ArrowSchema::empty(), &table)?;
        let initial = initial_defaults(read.fields(), &table.fields, "")?;
        Ok((read, By::FieldId { initial }))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use serde_json::json;

    use super::super::manifest::DataFileEntry;
    use super::super::metadata::{FORMAT_VERSION, ROW_LINEAGE_VERSION};
    use super::super::table::lake::{Delete, Lake, TABLE_UUID};
    use super::*;
    use crate::fuzz::{Coverage, Rng};
    use crate::io::object_source::ObjectSource;
    use crate::io::table_source::tests::{POLL, keep, lapsing, read, replaced, stopped};
    use crate::io::{Progress, Source};

    /// Reads `id` and `body` of `lake`'s table from the start position `start`.
    fn config(lake: &Lake, start: StartPosition) -> TableSourceConfig<IcebergTable> {
        let fields = vec![("id".to_string(), DataType::I64), ("body".to_string(), DataType::Str)];
        TableSourceConfig {
            table: lake.at(),
            meta: SourceMeta::ICEBERG.declaring(fields.clone()).unwrap(),
            fields: fields.into(),
            start,
            rewritten_files: RewrittenFiles::Read,
            poll_interval: POLL,
        }
    }

    fn source(lake: &Lake, config: TableSourceConfig<IcebergTable>) -> ObjectSource {
        let ledgers = crate::io::ledger::tests::folder("iceberg-source");
        table_source::source(lake.log(config), POLL, &MemoryBank::new(1 << 28), &ledgers).unwrap()
    }

    /// The progress of a source that has read every commit of a lake's table before `version`.
    fn at_commit(version: i64) -> Progress {
        Progress {
            cursor: Some(json!({"commit": version, "id": TABLE_UUID}).to_string()),
            ..Progress::default()
        }
    }

    fn earliest(lake: &Lake) -> ObjectSource {
        source(lake, config(lake, StartPosition::Earliest))
    }

    #[test]
    fn a_source_reads_the_table_and_then_each_commit_and_the_next_worker_goes_on() {
        let mut lake = Lake::new(FORMAT_VERSION);
        lake.append(&[1, 2]);
        let mut source = earliest(&lake);
        assert_eq!(read(&mut source, 2), [1, 2]);
        let files = vec![lake.rows(&[3]), lake.rows(&[4, 5])];
        lake.commit("append", files, &[], &[]);
        assert_eq!(read(&mut source, 3), [3, 4, 5]);

        let mut progress = Progress::default();
        keep(&mut progress, source.take_progress());
        assert_eq!(progress.cursor, at_commit(3).cursor);
        assert!(progress.added.is_empty(), "{:?}", progress.added);
        drop(source);
        lake.append(&[6]);
        let mut next = earliest(&lake);
        next.resume(progress).unwrap();
        assert_eq!(read(&mut next, 1), [6]);
    }

    #[test]
    fn a_source_of_a_table_with_no_snapshot_reads_its_first_commit() {
        for start in [
            StartPosition::Earliest,
            StartPosition::Latest,
            StartPosition::Timestamp(1),
        ] {
            let mut lake = Lake::new(FORMAT_VERSION);
            let mut source = source(&lake, config(&lake, start));
            assert_eq!(read(&mut source, 0), [0; 0]);
            lake.append(&[1]);
            assert_eq!(read(&mut source, 1), [1], "{start:?}");
        }
    }

    #[test]
    fn compaction_sends_nothing() {
        for version in [FORMAT_VERSION, ROW_LINEAGE_VERSION] {
            let mut lake = Lake::new(version);
            let mut source = source(&lake, config(&lake, StartPosition::Latest));
            assert_eq!(read(&mut source, 0), [0; 0]);
            lake.append(&[1]);
            lake.append(&[2]);
            assert_eq!(read(&mut source, 2), [1, 2]);
            assert_eq!(lake.compact(), 1);
            assert_eq!(read(&mut source, 0), [0; 0]);
            lake.append(&[3]);
            assert_eq!(read(&mut source, 1), [3]);
            assert_eq!(read(&mut earliest(&lake), 3), [1, 2, 3], "version {version}");
        }
    }

    #[test]
    fn the_table_is_read_without_its_deleted_rows() {
        let mut lake = Lake::new(ROW_LINEAGE_VERSION);
        let a = lake.rows(&[1, 2, 3, 4, 5, 6]);
        let path = a.file_path.clone();
        lake.commit("append", vec![a], &[], &[]);
        lake.commit("delete", vec![], &[], &[Delete::Positions(&path, &[1])]);
        assert_eq!(read(&mut earliest(&lake), 5), [1, 3, 4, 5, 6]);
        lake.commit("delete", vec![], &[], &[Delete::Ids(&[4])]);
        assert_eq!(read(&mut earliest(&lake), 4), [1, 3, 5, 6]);
        // A deletion vector names every deleted position of its file, and takes the place of the position deletes.
        lake.commit("delete", vec![], &[], &[Delete::Vector(&path, &[0, 1])]);
        assert_eq!(read(&mut earliest(&lake), 3), [3, 5, 6]);
    }

    #[test]
    fn a_commit_that_deletes_and_adds_rows_sends_the_rows_it_adds() {
        let mut lake = Lake::new(FORMAT_VERSION);
        lake.append(&[1, 2]);
        let mut skip = config(&lake, StartPosition::Earliest);
        skip.rewritten_files = RewrittenFiles::Skip;
        let mut source = source(&lake, skip);
        assert_eq!(read(&mut source, 2), [1, 2]);
        lake.commit("delete", vec![], &[], &[Delete::Ids(&[1])]);
        // An upsert's equality delete applies to older files alone, and its position delete to its own file too.
        let new = lake.rows(&[2, 3, 3]);
        let path = new.file_path.clone();
        let deletes = [Delete::Ids(&[2, 3]), Delete::Positions(&path, &[1])];
        lake.commit("overwrite", vec![new], &[], &deletes);
        assert_eq!(read(&mut source, 2), [2, 3]);
    }

    #[test]
    fn a_replaced_file_is_read_or_skipped_as_the_source_says() {
        for (rewritten_files, sent) in [(RewrittenFiles::Read, vec![1, 2, 9]), (RewrittenFiles::Skip, vec![])] {
            let mut lake = Lake::new(FORMAT_VERSION);
            let a = lake.rows(&[1, 2, 3]);
            let path = a.file_path.clone();
            lake.commit("append", vec![a], &[], &[]);
            let mut source = source(
                &lake,
                TableSourceConfig {
                    rewritten_files,
                    ..config(&lake, StartPosition::Latest)
                },
            );
            assert_eq!(read(&mut source, 0), [0; 0]);
            let b = lake.rows(&[1, 2, 9]);
            lake.commit("overwrite", vec![b], &[&path], &[]);
            assert_eq!(read(&mut source, sent.len()), sent, "{rewritten_files:?}");
        }
    }

    /// Writes a data file of a row for each `id`, which names the commit that last changed it, None for its own.
    fn numbered(lake: &Lake, rows: &[(i64, Option<i64>)]) -> DataFileEntry {
        let mut columns = lake.columns().fields().to_vec();
        columns.push(Arc::new(last_updated()));
        let ids = rows.iter().map(|(id, _)| *id);
        let values: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(ids.clone())),
            Arc::new(StringArray::from_iter_values(ids.map(|id| format!("row {id}")))),
            Arc::new(rows.iter().map(|(_, version)| *version).collect::<Int64Array>()),
        ];
        lake.file(&RecordBatch::try_new(Arc::new(ArrowSchema::new(columns)), values).unwrap())
    }

    #[test]
    fn a_table_that_tracks_rows_sends_only_the_rows_a_commit_changed_or_added() {
        let mut lake = Lake::new(ROW_LINEAGE_VERSION);
        let a = lake.rows(&[1, 2, 3, 4]);
        let path = a.file_path.clone();
        lake.commit("append", vec![a], &[], &[]);
        let mut source = source(
            &lake,
            TableSourceConfig {
                rewritten_files: RewrittenFiles::Skip,
                ..config(&lake, StartPosition::Earliest)
            },
        );
        assert_eq!(read(&mut source, 4), [1, 2, 3, 4]);
        // Row 1 is carried over with its number, row 2 is updated in commit 2, and row 9 is new and holds none.
        let b = numbered(&lake, &[(1, Some(1)), (2, Some(2)), (9, None), (10, None)]);
        let new = b.file_path.clone();
        lake.commit("overwrite", vec![b], &[&path], &[Delete::Vector(&new, &[3])]);
        assert_eq!(read(&mut source, 2), [2, 9]);
    }

    #[test]
    fn a_table_upgraded_to_track_rows_reads_its_older_commits_as_the_source_says() {
        let mut lake = Lake::new(FORMAT_VERSION);
        let a = lake.rows(&[1]);
        let path = a.file_path.clone();
        lake.commit("append", vec![a], &[], &[]);
        let b = lake.rows(&[1, 2]);
        lake.commit("overwrite", vec![b], &[&path], &[]);
        lake.change(|table| (table.format_version, table.next_row_id) = (ROW_LINEAGE_VERSION, Some(0)));
        let mut skip = config(&lake, StartPosition::Earliest);
        skip.rewritten_files = RewrittenFiles::Skip;
        let mut source = source(&lake, skip);
        source.resume(at_commit(2)).unwrap();
        assert_eq!(read(&mut source, 0), [0; 0]);
    }

    /// Dates the snapshot of each sequence number of `lake` as `at` says.
    fn dated(lake: &Lake, at: &[(i64, i64)]) {
        lake.change(|table| {
            for snapshot in &mut table.snapshots {
                if let Some((_, millis)) = at.iter().find(|(v, _)| *v == snapshot.sequence_number) {
                    snapshot.timestamp_ms = *millis;
                }
            }
        });
    }

    #[test]
    fn a_start_at_a_time_reads_from_the_first_commit_made_then_or_later() {
        let mut lake = Lake::new(FORMAT_VERSION);
        for id in 1..=3 {
            lake.append(&[id]);
        }
        dated(&lake, &[(1, 1000), (2, 2000), (3, 3000)]);
        for (millis, sent) in [
            (500, vec![1, 2, 3]),
            (1500, vec![2, 3]),
            (2000, vec![2, 3]),
            (3000, vec![3]),
        ] {
            let mut source = source(&lake, config(&lake, StartPosition::Timestamp(millis)));
            assert_eq!(read(&mut source, sent.len()), sent, "{millis}");
        }
        // No commit is that late yet: the first that is, is where it starts.
        assert_eq!(
            lake.log(config(&lake, StartPosition::Timestamp(4500))).start(),
            Ok(None)
        );
        // The table keeps no commit from before 2000, so a time before it reads the whole table.
        lake.expire(2);
        let start = |millis| lake.log(config(&lake, StartPosition::Timestamp(millis))).start();
        assert_eq!(start(1500), Ok(Some(Read::Table(3))));
        assert_eq!(start(2000), Ok(Some(Read::Commit(2))));
    }

    #[test]
    fn commits_to_another_branch_and_commits_rolled_back_are_passed_over() {
        let mut lake = Lake::new(FORMAT_VERSION);
        lake.append(&[1]);
        let mut source = earliest(&lake);
        assert_eq!(read(&mut source, 1), [1]);
        // Commit 2 leaves main again before the source looks, so it is as a commit to another branch.
        lake.append(&[2]);
        lake.roll_back(1);
        let start = lake.log(config(&lake, StartPosition::Latest)).start();
        assert_eq!(start, Ok(Some(Read::Commit(2))));
        lake.append(&[3]);
        let mut late = earliest(&lake);
        late.resume(at_commit(2)).unwrap();
        assert_eq!(read(&mut late, 1), [3]);
    }

    #[test]
    fn a_source_stops_when_what_it_has_not_read_is_gone() {
        let mut lake = Lake::new(FORMAT_VERSION);
        let log = |lake: &Lake| lake.log(config(lake, StartPosition::Earliest));
        lake.append(&[1]);
        let two = lake.rows(&[2]);
        let path = two.file_path.clone();
        lake.commit("append", vec![two], &[], &[]);
        lake.append(&[3]);
        lake.remove(&path);
        let gone = stopped(log(&lake), at_commit(2));
        assert!(gone.contains("of version 2 was deleted"), "{gone}");
        lake.expire(3);
        for cursor in [
            json!({"commit": 2, "id": TABLE_UUID}),
            json!({"table": 2, "id": TABLE_UUID}),
            json!({"table": 0, "id": TABLE_UUID}),
        ] {
            let at = Progress {
                cursor: Some(cursor.to_string()),
                ..Progress::default()
            };
            let expired = stopped(log(&lake), at);
            assert!(expired.contains("no longer keeps the snapshot"), "{cursor}: {expired}");
        }
    }

    #[test]
    fn a_table_recreated_while_its_source_is_off_is_read_as_a_new_one() {
        let mut lake = Lake::new(FORMAT_VERSION);
        lake.append(&[7]);
        lake.append(&[8]);
        lake.replace("another");
        let mut source = earliest(&lake);
        source.resume(at_commit(2)).unwrap();
        assert_eq!(read(&mut source, 2), [7, 8]);
    }

    #[test]
    fn a_source_is_opened_again_when_its_table_is_recreated_while_it_reads() {
        let mut lake = Lake::new(FORMAT_VERSION);
        lake.append(&[1]);
        let mut source = earliest(&lake);
        assert_eq!(read(&mut source, 1), [1]);
        lake.replace("another");
        replaced(&mut source);
    }

    #[test]
    fn a_source_that_waits_for_its_start_time_is_opened_again_when_its_table_is_recreated() {
        let mut lake = Lake::new(FORMAT_VERSION);
        lake.append(&[1]);
        let mut source = source(&lake, config(&lake, StartPosition::Timestamp(i64::MAX)));
        assert_eq!(read(&mut source, 0), [0; 0]);
        lake.replace("another");
        replaced(&mut source);
    }

    #[test]
    fn a_table_upgraded_from_version_1_is_read_on_its_main_branch() {
        let mut lake = Lake::new(FORMAT_VERSION);
        lake.append(&[1]);
        lake.append(&[2]);
        lake.roll_back(1);
        lake.change(|table| table.snapshots.iter_mut().for_each(|s| s.sequence_number = 0));
        assert_eq!(read(&mut earliest(&lake), 1), [1]);
    }

    #[test]
    fn a_file_in_another_bucket_is_skipped_and_the_source_goes_on() {
        let mut lake = Lake::new(FORMAT_VERSION);
        let mut elsewhere = lake.rows(&[1]);
        elsewhere.file_path = "s3://elsewhere/a.parquet".to_string();
        lake.commit("append", vec![elsewhere], &[], &[]);
        let given_up = lapsing(lake.log(config(&lake, StartPosition::Earliest)));
        assert_eq!(given_up.cursor, at_commit(2).cursor);
    }

    #[test]
    fn a_source_stops_when_a_delete_file_is_gone() {
        let mut lake = Lake::new(FORMAT_VERSION);
        let a = lake.rows(&[1, 2]);
        let path = a.file_path.clone();
        lake.commit("append", vec![a], &[], &[Delete::Positions(&path, &[0])]);
        let log = lake.log(config(&lake, StartPosition::Earliest));
        let mut deletes = Vec::new();
        (TableLog::files(&log, Read::Table(1), &mut |_, file: File| {
            let applying = file.deletes.deletes.of(&file.data).unwrap();
            deletes.extend(applying.iter().map(|d| d.entry.file_path.clone()));
        }))
        .unwrap();
        lake.remove(&deletes[0]);
        let gone = stopped(log, Progress::default());
        assert!(gone.contains("of version 1 was deleted"), "{gone}");
    }

    #[test]
    fn the_lag_counts_the_commits_main_holds() {
        let mut lake = Lake::new(FORMAT_VERSION);
        for id in 1..=3 {
            lake.append(&[id]);
        }
        let log = lake.log(config(&lake, StartPosition::Earliest));
        assert_eq!([0, 3, 4].map(|from| log.commits_from(from).unwrap()), [3, 1, 0]);
    }

    #[test]
    fn a_file_from_before_its_column_was_renamed_or_added_is_read_by_the_tables_names() {
        let mut lake = Lake::new(ROW_LINEAGE_VERSION);
        lake.append(&[1]);
        lake.change(|table| {
            let schema = &mut table.schemas[0];
            schema.fields[0].name = "key".to_string();
            schema.fields.extend(
                serde_json::from_value::<Schema>(json!({"type": "struct", "schema-id": 0, "fields": [
                    {"id": 9, "name": "level", "required": false, "type": "string", "initial-default": "info"}]}))
                .unwrap()
                .fields,
            );
        });
        let mut renamed = config(&lake, StartPosition::Earliest);
        renamed.fields = vec![("key".to_string(), DataType::I64), ("level".to_string(), DataType::Str)].into();
        renamed.meta = SourceMeta::ICEBERG.declaring(renamed.fields.to_vec()).unwrap();
        let described = lake.log(renamed.clone()).describe().unwrap();
        let described: Vec<_> = (described.iter())
            .map(|d| (d.name.as_str(), d.database_type.as_str(), d.suggested.clone().unwrap()))
            .collect();
        assert_eq!(
            described,
            [
                ("key", "long", DataType::I64),
                ("body", "string", DataType::Str),
                ("level", "string", DataType::Str)
            ]
        );
        let mut source = source(&lake, renamed);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let batch = loop {
            assert!(std::time::Instant::now() < deadline, "the row never came");
            let batch = crate::fake::poll(&mut source, 10, 1 << 20, POLL).unwrap();
            if !batch.records.is_empty() {
                break batch;
            }
        };
        let row = &batch.records[0];
        assert_eq!(row.chunk.column(0).i64().unwrap().values[row.row as usize], 1);
        assert_eq!(row.chunk.column(1).var().unwrap().get(row.row as usize), b"info");
    }

    #[test]
    fn a_table_the_source_cannot_read_is_refused_by_name() {
        let refused = |lake: &Lake| lake.log(config(lake, StartPosition::Earliest)).start().unwrap_err();
        let lake = Lake::new(FORMAT_VERSION);
        for (version, why) in [
            (1, "it is of format version 1, and versions 2 and 3 are read"),
            (4, "it is of format version 4, and versions 2 and 3 are read"),
        ] {
            lake.change(|table| table.format_version = version);
            assert!(refused(&lake).contains(why), "{}", refused(&lake));
        }
        lake.change(|table| {
            table.format_version = 2;
            table.schemas[0].fields.pop();
        });
        let why = refused(&lake);
        assert!(why.contains("the table has no column \"body\""), "{why}");
        lake.change(|table| table.properties.insert("encryption.key-id".into(), "k".into()));
        let why = refused(&lake);
        assert!(why.contains("an encrypted table is not read"), "{why}");
    }

    /// The engine's offline fuzzer: another engine appends to a table, deletes from it in each way, and rewrites,
    /// compacts, rolls back and expires its files and commits, in either format version, and puts another table in its
    /// place, while workers take turns to read it. A source sends the rows the table holds, and then those each commit
    /// changed or added.
    #[test]
    fn an_iceberg_table_fuzz_sends_what_each_commit_adds() {
        let mut coverage = Coverage::new([
            "append",
            "upsert",
            "delete by id",
            "delete by position",
            "delete by vector",
            "rewrite, tracked",
            "rewrite, read",
            "rewrite, skipped",
            "compaction",
            "rollback",
            "expiry",
            "another worker",
            "another table",
        ]);
        for reached in crate::fuzz::run_parallel_on(16, 0..96, fuzzed) {
            reached.into_iter().for_each(|name| coverage.reach(name));
        }
        coverage.assert_complete();
    }

    /// Runs one seed of the fuzzer, and gives what it reached.
    fn fuzzed(seed: u64) -> Result<Vec<&'static str>, String> {
        let mut rng = Rng::seeded(seed);
        let tracks = rng.chance(2);
        let mut lake = Lake::new(if tracks { ROW_LINEAGE_VERSION } else { FORMAT_VERSION });
        let mut config = config(&lake, StartPosition::Earliest);
        if rng.chance(2) {
            config.rewritten_files = RewrittenFiles::Skip;
        }
        let (mut worker, mut progress) = (None, Progress::default());
        // The rows of each of the table's files that no commit deleted, and the rows the source has still to send.
        let (mut live, mut expected) = (BTreeMap::<String, BTreeSet<i64>>::new(), Vec::new());
        let (mut next, mut reached, mut new_table) = (1, Vec::new(), true);
        for _ in 0..24 {
            let files = lake.files();
            live.retain(|path, _| files.contains_key(path));
            for (path, ids) in &files {
                live.entry(path.clone())
                    .or_insert_with(|| ids.iter().copied().collect());
            }
            let new: Vec<i64> = (next..).take(1 + rng.below(4)).collect();
            next += 4;
            let one = (!files.is_empty()).then(|| files.iter().nth(rng.below(files.len())).unwrap());
            match (rng.below(10), one) {
                (0 | 1, _) => {
                    let added = new.iter().map(|id| lake.rows(&[*id, id + 1_000_000])).collect();
                    lake.commit("append", added, &[], &[]);
                    let rows = new.iter().flat_map(|id| [*id, id + 1_000_000]);
                    expected.extend(rows);
                    reached.push("append");
                }
                (2, Some(_)) => {
                    let doomed: Vec<i64> = live.values().flatten().filter(|_| rng.chance(4)).copied().collect();
                    live.values_mut().for_each(|ids| ids.retain(|id| !doomed.contains(id)));
                    // An upsert deletes the rows it replaces by their ids, and adds new ones of the same ids.
                    let added = if rng.chance(2) {
                        vec![]
                    } else {
                        vec![lake.rows(&doomed)]
                    };
                    reached.push(if added.is_empty() { "delete by id" } else { "upsert" });
                    if !added.is_empty() {
                        expected.extend(&doomed);
                    }
                    lake.commit("overwrite", added, &[], &[Delete::Ids(&doomed)]);
                }
                (3, Some((path, ids))) => {
                    let doomed: BTreeSet<i64> = ids.iter().filter(|_| rng.chance(2)).copied().collect();
                    let live = live.get_mut(path).unwrap();
                    live.retain(|id| !doomed.contains(id));
                    let gone = (0..).zip(ids).filter(|(_, id)| !live.contains(id)).map(|(at, _)| at);
                    let gone: Vec<i64> = gone.collect();
                    let vector: Vec<u64> = gone.iter().map(|at| at.unsigned_abs()).collect();
                    let (delete, name) = match tracks {
                        true => (Delete::Vector(path, &vector), "delete by vector"),
                        false => (Delete::Positions(path, &gone), "delete by position"),
                    };
                    lake.commit("delete", vec![], &[], &[delete]);
                    reached.push(name);
                }
                (4, Some((path, ids))) => {
                    let kept = ids.iter().filter(|id| live[path].contains(id));
                    let mut rows: Vec<_> = kept.map(|id| (*id, tracks.then_some(1))).collect();
                    rows.extend(new.iter().map(|id| (*id, None)));
                    let file = match tracks {
                        true => numbered(&lake, &rows),
                        false => lake.rows(&rows.iter().map(|(id, _)| *id).collect::<Vec<_>>()),
                    };
                    lake.commit("overwrite", vec![file], &[path], &[]);
                    reached.push(match (tracks, config.rewritten_files) {
                        (true, _) => {
                            expected.extend(&new);
                            "rewrite, tracked"
                        }
                        (false, RewrittenFiles::Read) => {
                            expected.extend(rows.iter().map(|(id, _)| *id));
                            "rewrite, read"
                        }
                        (false, RewrittenFiles::Skip) => "rewrite, skipped",
                    });
                }
                (5, Some(_)) => {
                    if lake.compact() > 0 {
                        reached.push("compaction");
                    }
                }
                // The commit leaves main before a source looks.
                (6, Some(_)) if worker.is_none() => {
                    let version = lake.version();
                    lake.append(&new);
                    lake.roll_back(version);
                    reached.push("rollback");
                }
                (7, _) if worker.is_none() || expected.is_empty() => {
                    lake.replace(&format!("another {next}"));
                    if let Some(mut source) = worker.take() {
                        replaced(&mut source);
                        progress = Progress::default();
                    }
                    new_table = true;
                    reached.push("another table");
                }
                _ => {
                    // The first worker of a table reads the whole of it.
                    if std::mem::take(&mut new_table) {
                        expected = live.values().flatten().copied().collect();
                    }
                    let source = worker.get_or_insert_with(|| {
                        let mut source = source(&lake, config.clone());
                        source.resume(progress.clone()).unwrap();
                        source
                    });
                    let sent = read(source, expected.len());
                    expected.sort_unstable();
                    if sent != expected {
                        return Err(format!(
                            "sent {sent:?} where the commits hold {expected:?}, after {reached:?}"
                        ));
                    }
                    expected.clear();
                    keep(&mut progress, source.take_progress());
                    if rng.chance(3) {
                        lake.expire(lake.version());
                        reached.push("expiry");
                    }
                    if rng.chance(2) {
                        worker = None;
                        reached.push("another worker");
                    }
                }
            }
        }
        Ok(reached)
    }
}
