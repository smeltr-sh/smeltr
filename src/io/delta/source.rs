//! The Delta source: a [`TableQueue`] over a Delta table's log. It never writes to the table.
//!
//! Which rows of a commit it sends:
//!
//! | the commit | the rows sent |
//! |---|---|
//! | has change data files | the rows those files say it inserted, and the new values of those it updated |
//! | only rearranges rows (`dataChange` is false), as compaction does | none |
//! | adds files and removes none | every row of the files |
//! | gives a file a deletion vector | none of that file: its rows were in the table before |
//! | replaces files in a table that tracks rows | the rows of the new files whose commit version is this commit's |
//! | replaces files in any other table | every row of the new files, or none, as [`RewrittenFiles`] says |

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::{DataType as Arrow, Field, Fields, Schema as ArrowSchema};

use super::log::{
    Action, FileAction, Live, Log, Metadata, Protocol, Snapshot, commit_name, commits, each_since, in_commit_timestamp,
    passed,
};
use super::schema::{StructField, StructType, file_field, reads_changes};
use super::unity::Operation;
use super::{checkpoint, table};
use crate::core::column::DataType;
use crate::io::IoError;
use crate::io::arrow_values;
use crate::io::compact::Inherited;
use crate::io::object_source::{Kept, TableFile};
use crate::io::objects::{Location, Objects};
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{DeltaTable, RewrittenFiles, StartPosition, TableSourceConfig, Tls};
use crate::io::sql_source::Described;
use crate::io::table_source::{self, RESERVE, Read, STALL_AFTER, SourceTable, TableLog};
use crate::memory_bank::MemoryBank;
use crate::plan::fields::SourceMeta;
use crate::sync::Mutex;

/// The reader features Smeltr supports.
const READER_FEATURES: [&str; 8] = [
    "columnMapping",
    "deletionVectors",
    "timestampNtz",
    "typeWidening",
    "v2Checkpoint",
    "vacuumProtocolCheck",
    "variantType",
    "variantShredding",
];

/// A Delta table's log, read for the source `config` describes.
pub(crate) struct DeltaLog {
    log: Log,
    root: Location,
    config: TableSourceConfig<DeltaTable>,
    /// The table as the log was last read. Taken only by a read of the log.
    table: Mutex<Option<Table>>,
}

/// The table as of `version`.
struct Table {
    version: i64,
    columns: Arc<Columns>,
    /// While the table is read whole, what its files are listed from.
    whole: Option<Snapshot>,
    /// The last commit the source read. Its time tells another table's log from this one.
    made: Made,
}

/// A commit's `version`, and when it was written (`at`, in milliseconds since the epoch). `at` is None when the log does
/// not have the commit.
#[derive(PartialEq)]
struct Made {
    version: i64,
    at: Option<i64>,
}

/// How the source's fields are read from the table's files.
struct Columns {
    /// The table's column for each of the source's fields.
    fields: Vec<StructField>,
    /// The table protocol and metadata that `fields` were taken from.
    protocol: Protocol,
    metadata: Metadata,
    /// The column that holds the version of the commit that last changed each row, in a table that tracks rows.
    row_version: Option<String>,
}

/// A data file, and which of its rows to send.
#[derive(Clone)]
pub(crate) struct File {
    live: Live,
    columns: Arc<Columns>,
    rows: Rows,
}

/// The rows of a file to send.
#[derive(Clone)]
enum Rows {
    All,
    /// Those whose row version is this commit's.
    ChangedIn {
        version: i64,
        /// The file's column of row versions, and the version of a row that has none there.
        name: String,
        base: i64,
    },
    /// Those that a change data file says its commit inserted, and the new values of those it updated.
    Changes,
}

impl DeltaLog {
    /// The log of the table at `root`, in `objects`.
    fn new(config: TableSourceConfig<DeltaTable>, objects: Objects, root: Location) -> DeltaLog {
        DeltaLog {
            log: Log::new(objects, &root.key),
            root,
            config,
            table: Mutex::new(None),
        }
    }

    /// The table no later than version `through`.
    fn snapshot(&self, through: i64) -> Result<Snapshot, String> {
        Snapshot::load_at(&self.log, "", through)?
            .ok_or_else(|| format!("there is no Delta table at {}", self.config.table.name()))
    }

    fn table(&self, made: Made, snapshot: Snapshot) -> Result<Table, String> {
        Ok(Table {
            version: snapshot.version,
            columns: Arc::new(Columns::of(
                &snapshot.protocol,
                &snapshot.metadata,
                &self.config.fields,
            )?),
            whole: Some(snapshot),
            made,
        })
    }

    fn made(&self, version: i64) -> Result<Made, String> {
        let found = self.log.objects().head(&self.log.path(&commit_name(version))?)?;
        let at = found.map(|found| found.last_modified.timestamp_millis());
        Ok(Made { version, at })
    }

    /// The read that starts at the first commit made at `millis` or later: the whole table when the log no longer goes
    /// back that far, and None when no commit is that late yet.
    fn start_at(&self, millis: i64) -> Result<Option<Read>, String> {
        let now = self.snapshot(i64::MAX)?;
        let kept = commits(&self.log, 0)?;
        let time = |at: usize| -> Result<i64, String> {
            let (version, entry) = &kept[at];
            let own = match now.in_commit_timestamps() {
                true => in_commit_timestamp(&self.log, *version)?,
                false => None,
            };
            Ok(own.unwrap_or(entry.modified))
        };
        match kept.first() {
            None => return Ok(Some(Read::Table(now.version))),
            Some(&(first, _)) if first > 0 && time(0)? > millis => return Ok(Some(Read::Table(now.version))),
            Some(_) => {}
        }
        // Reading a commit's own time is a call to the store, so as few as can be are read.
        let (mut from, mut to) = (0, kept.len());
        while from < to {
            let middle = from.midpoint(to);
            if time(middle)? < millis {
                from = middle + 1;
            } else {
                to = middle;
            }
        }
        Ok(kept.get(from).map(|&(version, _)| Read::Commit(version)))
    }

    /// Every live file of the table at version `version`.
    fn whole(&self, version: i64, each: &mut dyn FnMut(&str, File)) -> Result<(), String> {
        let mut held = self.table.lock();
        let table = match held.take() {
            Some(table) if table.version == version && table.whole.is_some() => table,
            _ => self.table(
                self.made(version)?,
                Snapshot::load_at(&self.log, "", version)?.ok_or_else(|| expired(version))?,
            )?,
        };
        let snapshot = table.whole.as_ref().expect("loaded above");
        if snapshot.version != version {
            return Err(expired(version));
        }
        let mut give = |live: Live| {
            let path = live.path.clone();
            let columns = table.columns.clone();
            each(
                &path,
                File {
                    live,
                    columns,
                    rows: Rows::All,
                },
            );
        };
        // The last action on each file since the checkpoint, by its place among them.
        let (mut last, mut last_held, mut at) = (HashMap::new(), self.log.grant(), 0);
        each_since(&self.log, snapshot, |action| {
            if last.insert(action.key.clone(), at).is_none() {
                last_held.take_more(action.key.len() + size_of::<(String, usize)>())?;
            }
            at += 1;
            Ok(())
        })?;
        checkpoint::for_each_live(&self.log, snapshot, |live, _| {
            let key = super::log::file_key(&live.path, live.deletion_vector.as_ref());
            if !last.contains_key(&key) {
                give(live);
            }
            Ok(())
        })?;
        at = 0;
        each_since(&self.log, snapshot, |action| {
            if action.add && last.get(&action.key) == Some(&at) {
                give(action.live()?);
            }
            at += 1;
            Ok(())
        })?;
        self.still_there(&table)?;
        *held = Some(table);
        Ok(())
    }

    /// Call this after each read. Returns `Err` if another table has replaced `table`. Checking after the read shows that
    /// what was read is `table`'s: another table's log at the same place may already have the same versions.
    fn still_there(&self, table: &Table) -> Result<(), String> {
        let same = table.made.at.is_some() && self.made(table.made.version)? == table.made;
        if !same && self.snapshot(i64::MAX)?.metadata.id != table.columns.metadata.id {
            return Err("another table replaced it".to_string());
        }
        Ok(())
    }

    /// The files commit `version` adds that hold rows to send. False when the log has no such commit yet.
    fn commit(&self, version: i64, each: &mut dyn FnMut(&str, File)) -> Result<bool, String> {
        let mut held = self.table.lock();
        let table = match held.take() {
            Some(table) => table,
            None => self.table(self.made(version - 1)?, self.snapshot(i64::MAX)?)?,
        };
        let (mut protocol, mut metadata) = (None, None);
        let (mut adds, mut removed, mut files_held) = (Vec::<FileAction>::new(), HashSet::new(), self.log.grant());
        let mut changes = Vec::new();
        let there = self.log.lines(&commit_name(version), |line| {
            match Action::parse(line)? {
                Action::Protocol(p) => protocol = Some(p),
                Action::Metadata(m) => metadata = Some(*m),
                Action::File(f) if f.data_change => {
                    files_held.take_more(line.len() + f.key.len() + size_of::<FileAction>())?;
                    match f.add {
                        true => adds.push(f),
                        false => drop(removed.insert(f.path().to_string())),
                    }
                }
                Action::Changes(file) => {
                    files_held.take_more(line.len() + size_of::<Live>())?;
                    changes.push(file);
                }
                _ => {}
            }
            Ok(())
        })?;
        let made = there.then(|| self.made(version)).transpose()?;
        self.still_there(&table)?;
        let table = held.insert(table);
        table.whole = None;
        let Some(made) = made else {
            // Commits may have landed since the read, so `version` has expired only if it is still missing.
            return match passed(&self.log, version)? && self.made(version)?.at.is_none() {
                true => Err(expired(version)),
                false => Ok(false),
            };
        };
        // An earlier commit's schema is older than the one the table was opened with, and reads its files no better.
        if version > table.version {
            if protocol.is_some() || metadata.is_some() {
                let protocol = protocol.unwrap_or_else(|| table.columns.protocol.clone());
                let metadata = metadata.unwrap_or_else(|| table.columns.metadata.clone());
                table.columns = Arc::new(Columns::of(&protocol, &metadata, &self.config.fields)?);
            }
            table.version = version;
        }
        table.made = made;
        // Change data files have every change of their commit, so its adds and removes are not read too.
        if !changes.is_empty() {
            for live in changes {
                let path = live.path.clone();
                let columns = table.columns.clone();
                let rows = Rows::Changes;
                each(&path, File { live, columns, rows });
            }
            return Ok(true);
        }
        // A file removed and added again under its own path only gains a deletion vector.
        adds.retain(|add| !removed.remove(add.path()));
        let rewrites = !removed.is_empty();
        for add in adds {
            let live = add.live()?;
            let row_version = table.columns.row_version.clone();
            let rows = match row_version.zip(live.default_row_commit_version) {
                Some((name, base)) => Rows::ChangedIn { version, name, base },
                None if rewrites && self.config.rewritten_files == RewrittenFiles::Skip => continue,
                None => Rows::All,
            };
            let file = File {
                live,
                columns: table.columns.clone(),
                rows,
            };
            each(add.path(), file);
        }
        Ok(true)
    }
}

/// Why a source cannot go on when the log no longer holds `version`.
fn expired(version: i64) -> String {
    format!(
        "the table no longer keeps version {version} of its log, which this source reads next, so rows may be missed; \
         add a new source to read the table again"
    )
}

impl SourceTable for DeltaLog {
    type At = DeltaTable;
    const META: SourceMeta = SourceMeta::DELTA;

    fn connect(
        config: &TableSourceConfig<DeltaTable>,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
        sources: &Arc<MemoryBank>,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<DeltaLog, IoError> {
        let table = &config.table;
        let signed_in = table::signed_in(table, "the delta source", Operation::Read, STALL_AFTER, secrets)?;
        let (root, store) = table::opened(table, signed_in.as_ref(), tls, STALL_AFTER, secrets, &runtime)?;
        let objects = Objects {
            store,
            runtime,
            stall_after: STALL_AFTER,
            memory: sources.open(RESERVE),
        };
        Ok(DeltaLog::new(config.clone(), objects, root))
    }

    fn name(&self) -> String {
        self.config.table.name().to_string()
    }

    fn objects(&self) -> &Objects {
        self.log.objects()
    }

    fn describe(&self) -> Result<Vec<Described>, String> {
        let now = self.snapshot(i64::MAX)?;
        (reads(&now.protocol, &now.metadata)?.fields.iter())
            .map(|column| {
                Ok(Described {
                    name: column.name.clone(),
                    database_type: column.data_type.name().to_string(),
                    suggested: Some(arrow_values::suggested(&file_field(column)?)),
                    table: None,
                    unique: false,
                })
            })
            .collect()
    }

    fn reading(mut self, fields: Arc<[(String, DataType)]>) -> DeltaLog {
        self.config.fields = fields;
        self
    }
}

impl TableLog for DeltaLog {
    type File = File;

    fn id(&self) -> Result<String, String> {
        Ok(self.snapshot(i64::MAX)?.metadata.id)
    }

    /// A table replaced in place keeps its log and takes a new id.
    fn had_id(&self, id: &str, version: i64) -> Result<bool, String> {
        let then = Snapshot::load_at(&self.log, "", version)?;
        Ok(then.is_some_and(|then| then.version == version && then.metadata.id == id))
    }

    fn start(&self) -> Result<Option<Read>, String> {
        match self.config.start {
            StartPosition::Timestamp(millis) => self.start_at(millis),
            StartPosition::Earliest => Ok(Some(Read::Table(self.snapshot(i64::MAX)?.version))),
            StartPosition::Latest => Ok(Some(Read::Commit(self.snapshot(i64::MAX)?.version + 1))),
        }
    }

    fn files(&self, read: Read, each: &mut dyn FnMut(&str, File)) -> Result<(String, bool), String> {
        let there = match read {
            Read::Table(version) => self.whole(version, each).map(|()| true),
            Read::Commit(version) => self.commit(version, each),
        }?;
        let held = self.table.lock();
        let table = held.as_ref().expect("a read that did not fail keeps its table");
        Ok((table.columns.metadata.id.clone(), there))
    }

    fn open(&self, file: &File) -> Result<TableFile, String> {
        let File { live, columns, rows } = file;
        let mut held = self.log.grant();
        let mut input = checkpoint::input(&self.log, &self.root, live, &mut held)?;
        let (mut in_file, by) = table::in_file(&columns.protocol, &columns.metadata, &columns.fields, live)?;
        let chosen_by = in_file.len();
        let kept: Kept = match rows {
            Rows::All => Box::new(|_| Ok(None)),
            Rows::ChangedIn { version, name, base } => {
                input.inherited.push(Inherited {
                    column: chosen_by,
                    base: *base,
                    by_position: false,
                });
                in_file.push(Field::new(name, Arrow::Int64, true));
                let version = *version;
                Box::new(move |batch| {
                    let versions = batch.column(chosen_by).as_primitive::<Int64Type>();
                    Ok(Some(versions.iter().map(|v| Some(v == Some(version))).collect()))
                })
            }
            Rows::Changes => {
                in_file.push(Field::new("_change_type", Arrow::Utf8, true));
                Box::new(move |batch| {
                    let types = batch.column(chosen_by).as_string::<i32>();
                    let sent = |ty| matches!(ty, Some("insert" | "update_postimage"));
                    Ok(Some(types.iter().map(|ty| Some(sent(ty))).collect()))
                })
            }
        };
        Ok(TableFile {
            fields: self.config.fields.clone(),
            columns: (columns.fields.iter().cloned())
                .map(|mut column| {
                    column.unmap();
                    file_field(&column)
                })
                .collect::<Result<Fields, String>>()?,
            schema: Arc::new(ArrowSchema::new(in_file)),
            by,
            input,
            kept,
            _held: held,
        })
    }

    fn gone(&self, file: &File) -> Result<Option<String>, String> {
        // A file in another bucket is one the source cannot read, not one that is gone.
        let data = checkpoint::object(&self.root, &file.live.path).ok();
        let vector =
            (file.live.deletion_vector.as_ref()).and_then(|dv| checkpoint::dv_file(&self.root, dv).ok().flatten());
        let paths: Vec<_> = data.into_iter().chain(vector).collect();
        table_source::missing(self.log.objects(), &paths)
    }

    fn commits_from(&self, from: i64) -> Result<usize, String> {
        commits(&self.log, from).map(|commits| commits.len())
    }
}

impl Columns {
    /// The columns of the table `metadata` describes that `fields` are read from. Err names what the source does not
    /// support of the table, or a field the table has no column for.
    fn of(protocol: &Protocol, metadata: &Metadata, fields: &[(String, DataType)]) -> Result<Columns, String> {
        let mut schema = reads(protocol, metadata)?;
        let mut columns = Vec::with_capacity(fields.len());
        for (name, _) in fields {
            let at = (schema.fields.iter().position(|column| &column.name == name))
                .ok_or_else(|| format!("the table has no column {name:?}, which the source declares"))?;
            columns.push(schema.fields.swap_remove(at));
        }
        Ok(Columns {
            fields: columns,
            protocol: protocol.clone(),
            metadata: metadata.clone(),
            row_version: (metadata.flag("delta.enableRowTracking") == Some(true))
                .then(|| metadata.property("delta.rowTracking.materializedRowCommitVersionColumnName"))
                .flatten()
                .map(str::to_string),
        })
    }
}

/// The table's schema. Err names what keeps this source from reading the table.
fn reads(protocol: &Protocol, metadata: &Metadata) -> Result<StructType, String> {
    supported(protocol, metadata)?;
    let schema = StructType::of(protocol, metadata)?;
    reads_changes(protocol, &schema)?;
    Ok(schema)
}

/// Err names what about the table Smeltr does not support, to read it or to write it.
pub(super) fn supported(protocol: &Protocol, metadata: &Metadata) -> Result<(), String> {
    if protocol.min_reader_version > 3 {
        return Err(needs(&format!("reader version {}", protocol.min_reader_version)));
    }
    let features = protocol.reader_features.as_deref().unwrap_or_default();
    if let Some(feature) = features.iter().find(|f| !READER_FEATURES.contains(&f.as_str())) {
        return Err(needs(&format!("the reader feature {feature}")));
    }
    match metadata.format.provider.as_str() {
        "parquet" => Ok(()),
        other => Err(format!("the table's files are {other}, not Parquet")),
    }
}

/// Why a table that needs `what` is refused.
pub(super) fn needs(what: &str) -> String {
    format!("the table needs {what}, which this version of Smeltr does not support")
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStore, ObjectStoreExt};
    use roaring::RoaringTreemap;
    use serde_json::{Value, json};

    use super::*;
    use crate::fuzz::{Coverage, Rng};
    use crate::io::delta::fake_store::FakeStore;
    use crate::io::object_source::ObjectSource;
    use crate::io::objects;
    use crate::io::table_source::tests::{DEADLINE, POLL, at_commit, found, keep, lapsing, read, replaced, stopped};
    use crate::io::{Progress, Source};

    /// A Delta table in memory, whose log and files a test writes.
    pub(crate) struct Lake {
        store: Arc<InMemory>,
        runtime: Arc<tokio::runtime::Runtime>,
        next: i64,
    }

    impl Lake {
        /// A table of the columns `id` and `body`, its version 0 with `configuration` and the reader features
        /// `features`.
        pub(crate) fn new(configuration: Value, features: &[&str]) -> Lake {
            let mut lake = Lake {
                store: Arc::new(InMemory::new()),
                runtime: objects::runtime().unwrap(),
                next: 0,
            };
            lake.commit(&[
                json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
                                    "readerFeatures": features, "writerFeatures": features}}),
                metadata(
                    &json!([column("id", "long"), column("body", "string")]),
                    configuration,
                    &[],
                ),
            ]);
            lake
        }

        fn put(&self, key: &str, bytes: Vec<u8>) {
            self.runtime
                .block_on(self.store.put(&Path::from(format!("t/{key}")), bytes.into()))
                .unwrap();
        }

        pub(crate) fn delete(&self, key: &str) {
            self.runtime
                .block_on(self.store.delete(&Path::from(format!("t/{key}"))))
                .unwrap();
        }

        /// Commits `actions` as the next version, and gives it.
        pub(crate) fn commit(&mut self, actions: &[Value]) -> i64 {
            let lines: Vec<String> = actions.iter().map(Value::to_string).collect();
            let version = self.next;
            self.put(
                &format!("_delta_log/{}", commit_name(version)),
                lines.join("\n").into_bytes(),
            );
            self.next += 1;
            version
        }

        /// Writes a file of `columns` and gives its add action.
        fn file(&self, path: &str, columns: &[(&str, ArrayRef)]) -> Value {
            let rows = RecordBatch::try_from_iter_with_nullable(columns.iter().map(|(n, c)| (*n, c.clone(), true)));
            self.batch(path, &rows.unwrap())
        }

        /// Writes a file of `rows` and gives its add action.
        fn batch(&self, path: &str, rows: &RecordBatch) -> Value {
            let mut bytes = Vec::new();
            let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, rows.schema(), None).unwrap();
            writer.write(rows).unwrap();
            writer.close().unwrap();
            let size = bytes.len();
            self.put(path, bytes);
            json!({"add": {"path": path, "partitionValues": {}, "size": size, "modificationTime": 1,
                           "dataChange": true}})
        }

        /// Writes a file of `columns`, each under its field id when it has one, and gives its add action.
        fn file_of_ids(&self, path: &str, columns: &[(Option<i32>, &str, ArrayRef)]) -> Value {
            let fields: Vec<Field> = (columns.iter())
                .map(|(id, name, column)| {
                    let id = id.map(|id| (parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string()));
                    Field::new(*name, column.data_type().clone(), true)
                        .with_metadata(id.into_iter().collect::<HashMap<_, _>>())
                })
                .collect();
            let columns = columns.iter().map(|(_, _, column)| column.clone()).collect();
            self.batch(
                path,
                &RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap(),
            )
        }

        /// Writes a file of a row for each of `ids`, whose body names it, and gives its add action.
        pub(crate) fn rows(&self, path: &str, ids: &[i64]) -> Value {
            let body: StringArray = ids.iter().map(|id| Some(format!("row {id}"))).collect();
            self.file(
                path,
                &[
                    ("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef),
                    ("body", Arc::new(body)),
                ],
            )
        }

        /// `add` with a deletion vector, in the file `name`, of the rows at `positions`.
        fn deleting(&self, add: &Value, name: &str, positions: &[u64]) -> Value {
            let mut vector = 1681511377u32.to_le_bytes().to_vec();
            RoaringTreemap::from_iter(positions)
                .serialize_into(&mut vector)
                .unwrap();
            let mut stored = vec![1];
            stored.extend(u32::try_from(vector.len()).unwrap().to_be_bytes());
            stored.extend(&vector);
            // A reader takes the vector's checksum on trust.
            stored.extend([0; 4]);
            self.put(name, stored);
            let mut add = add.clone();
            add["add"]["deletionVector"] = json!({"storageType": "p", "pathOrInlineDv": format!("s3://b/t/{name}"),
                                                  "offset": 1, "sizeInBytes": vector.len(),
                                                  "cardinality": positions.len()});
            add
        }

        pub(crate) fn log(&self, config: TableSourceConfig<DeltaTable>) -> DeltaLog {
            self.log_in(self.store.clone(), config)
        }

        /// The log of the table at this one's place in `store`.
        fn log_in(&self, store: Arc<dyn ObjectStore>, config: TableSourceConfig<DeltaTable>) -> DeltaLog {
            let objects = Objects {
                store,
                runtime: self.runtime.clone(),
                stall_after: Duration::from_secs(5),
                memory: MemoryBank::new(1 << 28).open(RESERVE),
            };
            DeltaLog::new(config, objects, Location::parse("s3://b/t").unwrap())
        }

        fn source(&self, config: TableSourceConfig<DeltaTable>) -> ObjectSource {
            let ledgers = crate::io::ledger::tests::folder("delta-source");
            table_source::source(self.log(config), POLL, &MemoryBank::new(1 << 28), &ledgers).unwrap()
        }
    }

    fn column(name: &str, ty: &str) -> Value {
        json!({"name": name, "type": ty, "nullable": true, "metadata": {}})
    }

    fn metadata(columns: &Value, configuration: Value, partition_columns: &[&str]) -> Value {
        json!({"metaData": {"id": "t", "format": {"provider": "parquet", "options": {}},
                            "schemaString": json!({"type": "struct", "fields": columns}).to_string(),
                            "partitionColumns": partition_columns, "configuration": configuration}})
    }

    fn remove(add: &Value) -> Value {
        json!({"remove": {"path": add["add"]["path"], "deletionTimestamp": 1, "dataChange": add["add"]["dataChange"],
                          "deletionVector": add["add"]["deletionVector"]}})
    }

    /// `add` as a commit that only rearranges rows has it.
    fn rearranged(mut add: Value) -> Value {
        add["add"]["dataChange"] = json!(false);
        add
    }

    /// Reads `id` and `body` from the start position `start`.
    fn config(start: StartPosition) -> TableSourceConfig<DeltaTable> {
        let fields = vec![("id".to_string(), DataType::I64), ("body".to_string(), DataType::Str)];
        TableSourceConfig {
            table: DeltaTable {
                location: "s3://b/t".to_string(),
                unity_catalog: None,
                storage: crate::io::settings::S3Access::default(),
            },
            meta: SourceMeta::DELTA.declaring(fields.clone()).unwrap(),
            fields: fields.into(),
            start,
            rewritten_files: RewrittenFiles::Read,
            poll_interval: POLL,
        }
    }

    #[test]
    fn a_source_reads_the_table_and_then_each_commit_and_the_next_worker_goes_on() {
        let mut lake = Lake::new(json!({}), &[]);
        let first = lake.rows("a.parquet", &[1, 2]);
        lake.commit(&[first]);
        let mut source = lake.source(config(StartPosition::Earliest));
        assert_eq!(read(&mut source, 2), [1, 2]);
        let (b, c) = (lake.rows("b.parquet", &[3]), lake.rows("c.parquet", &[4, 5]));
        lake.commit(&[b, c]);
        assert_eq!(read(&mut source, 3), [3, 4, 5]);

        let mut progress = Progress::default();
        keep(&mut progress, source.take_progress());
        assert_eq!(progress.cursor.as_deref(), Some(r#"{"commit":3,"id":"t"}"#));
        assert!(progress.added.is_empty(), "{:?}", progress.added);
        drop(source);
        let more = lake.rows("d.parquet", &[6]);
        lake.commit(&[more]);
        let mut next = lake.source(config(StartPosition::Earliest));
        next.resume(progress).unwrap();
        assert_eq!(read(&mut next, 1), [6]);
    }

    #[test]
    fn a_table_s_columns_are_described_as_the_types_that_hold_their_values() {
        let columns = [
            ("small", json!("short"), "i64"),
            ("ratio", json!("float"), "f64"),
            ("on", json!("boolean"), "bool"),
            ("price", json!("decimal(10,2)"), "str"),
            ("day", json!("date"), "datetime"),
            ("at", json!("timestamp_ntz"), "datetime"),
            ("raw", json!("binary"), "bytes"),
            ("any", json!("variant"), "variant"),
            (
                "tags",
                json!({"type": "array", "elementType": "string", "containsNull": true}),
                "variant",
            ),
        ];
        let mut lake = Lake::new(json!({}), &["timestampNtz", "variantType"]);
        let schema: Vec<Value> = (columns.iter())
            .map(|(name, ty, _)| json!({"name": name, "type": ty, "nullable": true, "metadata": {}}))
            .collect();
        lake.commit(&[metadata(&json!(schema), json!({}), &[])]);
        let described = lake.log(config(StartPosition::Earliest)).describe().unwrap();
        let found: Vec<_> = (described.iter())
            .map(|d| (d.name.as_str(), d.suggested.as_ref().unwrap().spell()))
            .collect();
        let expected: Vec<_> = (columns.iter()).map(|(name, _, ty)| (*name, ty.to_string())).collect();
        assert_eq!(found, expected);
        assert_eq!(described[3].database_type, "decimal(10,2)");
    }

    #[test]
    fn a_shredded_variant_is_read_as_the_value_it_was_before() {
        use crate::io::parquet_variant::{shredded, tests::docs, whole};
        let mut lake = Lake::new(json!({}), &["variantType", "variantShredding"]);
        lake.commit(&[metadata(
            &json!([column("id", "long"), column("body", "variant")]),
            json!({"delta.enableVariantShredding": "true"}),
            &[],
        )]);
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let body = shredded(&whole(&docs(&[r#""row 1""#, r#""row 2""#])).unwrap(), &Arrow::Utf8);
        let add = lake.file("a.parquet", &[("id", ids), ("body", body)]);
        lake.commit(&[add]);
        assert_eq!(read(&mut lake.source(config(StartPosition::Earliest)), 2), [1, 2]);
    }

    #[test]
    fn a_source_that_starts_at_latest_reads_only_later_commits() {
        let mut lake = Lake::new(json!({}), &[]);
        let first = lake.rows("a.parquet", &[1]);
        lake.commit(&[first]);
        let mut source = lake.source(config(StartPosition::Latest));
        assert_eq!(read(&mut source, 0), [0; 0]);
        let more = lake.rows("b.parquet", &[2]);
        lake.commit(&[more]);
        assert_eq!(read(&mut source, 1), [2]);
    }

    #[test]
    fn compaction_and_deletes_send_nothing() {
        let mut lake = Lake::new(json!({}), &["deletionVectors"]);
        let (a, b) = (lake.rows("a.parquet", &[1, 2]), lake.rows("b.parquet", &[3]));
        lake.commit(&[a.clone(), b.clone()]);
        let mut source = lake.source(config(StartPosition::Earliest));
        assert_eq!(read(&mut source, 3), [1, 2, 3]);
        let deleted = lake.deleting(&a, "dv.bin", &[0]);
        lake.commit(&[remove(&a), deleted.clone()]);
        let whole = rearranged(lake.rows("ab.parquet", &[2, 3]));
        lake.commit(&[remove(&rearranged(deleted)), remove(&rearranged(b)), whole.clone()]);
        lake.commit(&[remove(&whole)]);
        assert_eq!(read(&mut source, 0), [0; 0]);
    }

    /// An update that marks the old rows deleted and writes the new ones adds a file of only the new.
    #[test]
    fn the_table_is_read_without_its_deleted_rows_and_an_update_sends_only_the_rows_it_wrote() {
        let mut lake = Lake::new(json!({}), &["deletionVectors"]);
        let a = lake.rows("a.parquet", &[1, 2, 3]);
        lake.commit(std::slice::from_ref(&a));
        let once = lake.deleting(&a, "dv1.bin", &[1]);
        lake.commit(&[remove(&a), once.clone()]);
        let mut skip = config(StartPosition::Earliest);
        skip.rewritten_files = RewrittenFiles::Skip;
        let mut source = lake.source(skip);
        assert_eq!(read(&mut source, 2), [1, 3]);
        let (twice, new) = (lake.deleting(&a, "dv2.bin", &[1, 2]), lake.rows("b.parquet", &[4]));
        lake.commit(&[remove(&once), twice, new]);
        assert_eq!(read(&mut source, 1), [4]);
    }

    #[test]
    fn a_replaced_file_is_read_or_skipped_as_the_source_says() {
        for (rewritten_files, sent) in [(RewrittenFiles::Read, vec![1, 2, 9]), (RewrittenFiles::Skip, vec![])] {
            let mut lake = Lake::new(json!({}), &[]);
            let a = lake.rows("a.parquet", &[1, 2, 3]);
            lake.commit(std::slice::from_ref(&a));
            let mut source = lake.source(TableSourceConfig {
                rewritten_files,
                ..config(StartPosition::Latest)
            });
            assert_eq!(read(&mut source, 0), [0; 0]);
            let b = lake.rows("b.parquet", &[1, 2, 9]);
            lake.commit(&[remove(&a), b]);
            assert_eq!(read(&mut source, sent.len()), sent, "{rewritten_files:?}");
        }
    }

    #[test]
    fn a_table_that_tracks_rows_sends_only_the_rows_a_commit_changed_or_added() {
        let tracking = json!({"delta.enableRowTracking": "true",
                              "delta.rowTracking.materializedRowIdColumnName": "_row_id",
                              "delta.rowTracking.materializedRowCommitVersionColumnName": "_row_version"});
        let mut lake = Lake::new(tracking, &[]);
        let mut a = lake.rows("a.parquet", &[1, 2, 3]);
        a["add"]["defaultRowCommitVersion"] = json!(1);
        lake.commit(std::slice::from_ref(&a));
        let mut source = lake.source(TableSourceConfig {
            rewritten_files: RewrittenFiles::Skip,
            ..config(StartPosition::Earliest)
        });
        assert_eq!(read(&mut source, 3), [1, 2, 3]);
        // Row 1 is carried over with its version, row 2 is updated in version 2, and row 9 is new and holds none.
        let mut b = lake.file(
            "b.parquet",
            &[
                ("id", Arc::new(Int64Array::from(vec![1, 2, 9])) as ArrayRef),
                ("body", Arc::new(StringArray::from(vec!["row 1", "row 2", "row 9"]))),
                ("_row_version", Arc::new(Int64Array::from(vec![Some(1), Some(2), None]))),
            ],
        );
        b["add"]["defaultRowCommitVersion"] = json!(2);
        lake.commit(&[remove(&a), b]);
        assert_eq!(read(&mut source, 2), [2, 9]);
    }

    #[test]
    fn a_commit_with_change_data_files_sends_the_rows_they_insert_and_update_and_no_others() {
        let tracking = json!({"delta.enableChangeDataFeed": "true", "delta.enableRowTracking": "true",
                              "delta.rowTracking.materializedRowCommitVersionColumnName": "_row_version"});
        for configuration in [json!({"delta.enableChangeDataFeed": "true"}), tracking] {
            for rewritten_files in [RewrittenFiles::Read, RewrittenFiles::Skip] {
                let mut lake = Lake::new(configuration.clone(), &[]);
                let mut a = lake.rows("a.parquet", &[1, 2, 3]);
                a["add"]["defaultRowCommitVersion"] = json!(1);
                lake.commit(std::slice::from_ref(&a));
                let mut source = lake.source(TableSourceConfig {
                    rewritten_files,
                    ..config(StartPosition::Latest)
                });
                assert_eq!(read(&mut source, 0), [0; 0]);
                // The commit deletes row 1, updates row 2, carries row 3 over and inserts row 9.
                let mut b = lake.rows("b.parquet", &[2, 3, 9]);
                b["add"]["defaultRowCommitVersion"] = json!(2);
                let types = ["delete", "update_preimage", "update_postimage", "insert"];
                let ids: [i64; 4] = [1, 20, 2, 9];
                let changes = lake.file(
                    "_change_data/c.parquet",
                    &[
                        ("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef),
                        (
                            "body",
                            Arc::new(StringArray::from_iter_values(ids.map(|id| format!("row {id}")))),
                        ),
                        ("_change_type", Arc::new(StringArray::from(types.to_vec()))),
                    ],
                );
                let cdc = json!({"cdc": rearranged(changes)["add"]});
                lake.commit(&[remove(&a), b, cdc]);
                assert_eq!(read(&mut source, 2), [2, 9], "{rewritten_files:?} {configuration}");
                // A later commit without them is read from its own files.
                let c = lake.rows("c.parquet", &[10]);
                lake.commit(&[c]);
                assert_eq!(read(&mut source, 1), [10]);
            }
        }
    }

    #[test]
    fn a_start_at_a_time_reads_from_the_first_commit_made_then_or_later() {
        let mut lake = Lake::new(json!({"delta.enableInCommitTimestamps": "true"}), &[]);
        for (id, at) in [(1, 1000), (2, 2000), (3, 3000)] {
            let add = lake.rows(&format!("{id}.parquet"), &[id]);
            lake.commit(&[json!({"commitInfo": {"inCommitTimestamp": at}}), add]);
        }
        for (millis, sent) in [
            (1500, vec![2, 3]),
            (2000, vec![2, 3]),
            (1000, vec![1, 2, 3]),
            (3000, vec![3]),
        ] {
            let mut source = lake.source(config(StartPosition::Timestamp(millis)));
            assert_eq!(read(&mut source, sent.len()), sent, "{millis}");
        }
        // No commit is that late yet: the first that is, is where it starts.
        let mut source = lake.source(config(StartPosition::Timestamp(4500)));
        assert_eq!(read(&mut source, 0), [0; 0]);
        for (id, at) in [(4, 4000), (5, 5000)] {
            let add = lake.rows(&format!("{id}.parquet"), &[id]);
            lake.commit(&[json!({"commitInfo": {"inCommitTimestamp": at}}), add]);
        }
        assert_eq!(read(&mut source, 1), [5]);
    }

    /// Commits before the table's `delta.inCommitTimestampEnablementVersion` have no time of their own.
    #[test]
    fn a_start_at_a_time_takes_commits_made_before_in_commit_timestamps_by_when_their_files_were_written() {
        let mut lake = Lake::new(json!({}), &[]);
        let before = crate::core::time::now_millis() - 1000;
        let enabled = before + 1_000_000;
        lake.commit(&[lake.rows("1.parquet", &[1])]);
        lake.commit(&[
            json!({"commitInfo": {"inCommitTimestamp": enabled}}),
            metadata(
                &json!([column("id", "long"), column("body", "string")]),
                json!({"delta.enableInCommitTimestamps": "true",
                       "delta.inCommitTimestampEnablementVersion": "2",
                       "delta.inCommitTimestampEnablementTimestamp": enabled.to_string()}),
                &[],
            ),
            lake.rows("2.parquet", &[2]),
        ]);
        lake.commit(&[
            json!({"commitInfo": {"inCommitTimestamp": enabled + 1000}}),
            lake.rows("3.parquet", &[3]),
        ]);
        for (millis, sent) in [(before, vec![1, 2, 3]), (enabled, vec![2, 3]), (enabled + 1, vec![3])] {
            let mut source = lake.source(config(StartPosition::Timestamp(millis)));
            assert_eq!(read(&mut source, sent.len()), sent, "{millis}");
        }
    }

    /// Writes a checkpoint of `lake`'s newest version, and deletes the commits before `first`.
    fn checkpoint_and_clean(lake: &Lake, first: i64) {
        let log = lake.log(config(StartPosition::Earliest)).log;
        let snapshot = Snapshot::load(&log, "").unwrap().unwrap();
        checkpoint::write(&log, &snapshot, crate::io::settings::Compression::Snappy).unwrap();
        for version in 0..first {
            lake.delete(&format!("_delta_log/{}", commit_name(version)));
        }
    }

    #[test]
    fn a_start_before_the_tables_history_reads_the_whole_table() {
        let mut lake = Lake::new(json!({"delta.enableInCommitTimestamps": "true"}), &[]);
        for (id, at) in [(1, 1000), (2, 2000), (3, 3000)] {
            let add = lake.rows(&format!("{id}.parquet"), &[id]);
            lake.commit(&[json!({"commitInfo": {"inCommitTimestamp": at}}), add]);
        }
        checkpoint_and_clean(&lake, 3);
        let mut source = lake.source(config(StartPosition::Timestamp(1500)));
        assert_eq!(read(&mut source, 3), [1, 2, 3]);
    }

    #[test]
    fn a_source_stops_when_what_it_has_not_read_is_gone() {
        let mut lake = Lake::new(json!({}), &[]);
        for id in 1..=3 {
            let add = lake.rows(&format!("{id}.parquet"), &[id]);
            lake.commit(&[add]);
        }
        let log = |lake: &Lake| lake.log(config(StartPosition::Earliest));
        lake.delete("2.parquet");
        let gone = stopped(log(&lake), at_commit(2));
        assert!(gone.contains("the file t/2.parquet of version 2 was deleted"), "{gone}");
        checkpoint_and_clean(&lake, 3);
        let expired = stopped(log(&lake), at_commit(2));
        assert!(expired.contains("no longer keeps version 2"), "{expired}");
        let at_table = Progress {
            cursor: Some(json!({"table": 2, "id": "t"}).to_string()),
            ..Progress::default()
        };
        let expired = stopped(log(&lake), at_table);
        assert!(expired.contains("no longer keeps version 2"), "{expired}");
    }

    /// The action that gives the table the id `id`, as replacing a table in place does.
    fn renewed(id: &str) -> Value {
        let mut renewed = metadata(&json!([column("id", "long"), column("body", "string")]), json!({}), &[]);
        renewed["metaData"]["id"] = json!(id);
        renewed
    }

    /// Deletes `lake`'s table and creates another in its place, with a commit for each of `ids`.
    fn recreate(lake: &mut Lake, ids: &[i64]) {
        for version in 0..lake.next {
            lake.delete(&format!("_delta_log/{}", commit_name(version)));
        }
        lake.next = 0;
        let protocol = json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}});
        lake.commit(&[protocol, renewed("another")]);
        for id in ids {
            let add = lake.rows(&format!("new-{id}.parquet"), &[*id]);
            lake.commit(&[add]);
        }
    }

    #[test]
    fn a_table_recreated_while_its_source_is_off_is_read_as_a_new_one() {
        let mut lake = Lake::new(json!({}), &[]);
        recreate(&mut lake, &[7, 8, 9]);
        let mut source = lake.source(config(StartPosition::Earliest));
        source.resume(at_commit(2)).unwrap();
        assert_eq!(read(&mut source, 3), [7, 8, 9]);
    }

    /// The new table has fewer commits than the source has read, as many, or more. The source has read commits, or none
    /// since it was opened.
    #[test]
    fn a_source_is_opened_again_when_its_table_is_recreated_while_it_reads() {
        for new in [vec![7], vec![7, 8], vec![7, 8, 9, 10]] {
            for (start, progress, rows) in [
                (StartPosition::Earliest, Progress::default(), vec![1, 2]),
                (StartPosition::Earliest, at_commit(3), vec![]),
                (StartPosition::Latest, Progress::default(), vec![]),
            ] {
                let mut lake = Lake::new(json!({}), &[]);
                for id in 1..=2 {
                    let add = lake.rows(&format!("{id}.parquet"), &[id]);
                    lake.commit(&[add]);
                }
                let mut source = lake.source(config(start));
                source.resume(progress).unwrap();
                assert_eq!(read(&mut source, rows.len()), rows);
                recreate(&mut lake, &new);
                replaced(&mut source);
            }
        }
    }

    /// The source reads while its table is gone. The new table has fewer commits than the source has read, as many, or
    /// more.
    #[test]
    fn a_source_that_found_no_table_is_opened_again_on_the_one_made_since() {
        for new in [vec![7], vec![7, 8], vec![7, 8, 9, 10]] {
            let mut lake = Lake::new(json!({}), &[]);
            for id in 1..=2 {
                let add = lake.rows(&format!("{id}.parquet"), &[id]);
                lake.commit(&[add]);
            }
            let mut source = lake.source(config(StartPosition::Latest));
            assert_eq!(read(&mut source, 0), Vec::<i64>::new());
            for version in 0..lake.next {
                lake.delete(&format!("_delta_log/{}", commit_name(version)));
            }
            let deadline = Instant::now() + DEADLINE;
            while crate::fake::poll(&mut source, 10, 1 << 20, POLL).is_ok() {
                assert!(
                    Instant::now() < deadline,
                    "the source never noticed that its table is gone"
                );
            }
            recreate(&mut lake, &new);
            replaced(&mut source);
        }
    }

    /// A bucket whose table is `old` for its first `requests` requests, and `new` from then on.
    fn recreated(old: &Arc<InMemory>, new: &Arc<InMemory>, requests: usize) -> Arc<FakeStore> {
        Arc::new(FakeStore {
            inner: old.clone(),
            then: Some((AtomicUsize::new(requests), new.clone())),
            ..FakeStore::default()
        })
    }

    /// Recreated before each request in turn, by a table with fewer commits, as many, or more.
    #[test]
    fn a_table_recreated_between_any_two_requests_is_never_read_as_the_old_one() {
        let mut old = Lake::new(json!({}), &[]);
        for id in 1..=3 {
            let add = old.rows(&format!("{id}.parquet"), &[id]);
            old.commit(&[add]);
        }
        let made = |lake: &Lake, version| lake.log(config(StartPosition::Earliest)).made(version).unwrap().at;
        for commits in [1, 2, 3, 5] {
            let mut new = Lake::new(json!({}), &[]);
            // The two are told apart by when their commits were written.
            while made(&new, 0) <= made(&old, 3) || made(&new, 1).is_none() {
                recreate(&mut new, &(7..7 + commits).collect::<Vec<_>>());
            }
            let whole = [Read::Table(2), Read::Commit(3), Read::Commit(4), Read::Commit(5)];
            let mut answered_by_old = false;
            for (reads, requests) in [&whole[..], &[0, 1, 2, 3, 4, 5].map(Read::Commit)[..]]
                .into_iter()
                .flat_map(|reads| (0..60).map(move |requests| (reads, requests)))
            {
                let store = recreated(&old.store, &new.store, requests);
                let log = old.log_in(store.clone(), config(StartPosition::Earliest));
                for &read in reads {
                    let mut paths = Vec::new();
                    let Ok((id, true)) = log.files(read, &mut |path, _| paths.push(path.to_string())) else {
                        break;
                    };
                    for path in paths {
                        let of_new = path.starts_with("new-");
                        assert_eq!(
                            of_new,
                            id == "another",
                            "{path} of {read:?}, as {id}, {commits} commits, after {requests} requests"
                        );
                    }
                }
                answered_by_old |= store
                    .then
                    .as_ref()
                    .is_some_and(|(left, _)| left.load(Ordering::Relaxed) > 0);
            }
            assert!(answered_by_old, "a table is recreated after every request");
            for requests in 0..60 {
                let store = recreated(&old.store, &new.store, requests);
                let found = found(old.log_in(store, config(StartPosition::Earliest)), at_commit(3));
                let of_new = |name: &str| found.iter().any(|found| found.ends_with(name));
                assert!(
                    of_new("new-7.parquet") || !found.iter().any(|name| name.contains("new-")),
                    "{found:?} of a source that resumed, {commits} commits, after {requests} requests"
                );
            }
        }
    }

    /// Changed before each request in turn, by two commits, or by one that replaces the table in place.
    #[test]
    fn a_table_that_changes_between_any_two_requests_is_read_on() {
        let mut lake = Lake::new(json!({}), &[]);
        for id in 1..=2 {
            let add = lake.rows(&format!("{id}.parquet"), &[id]);
            lake.commit(&[add]);
        }
        let (old, next) = (Arc::new(lake.store.fork()), lake.next);
        for in_place in [false, true] {
            lake.store = Arc::new(old.fork());
            lake.next = next;
            for id in 3..=4 {
                let mut actions = vec![lake.rows(&format!("{id}.parquet"), &[id])];
                if in_place && id == 3 {
                    actions.push(renewed("another"));
                }
                lake.commit(&actions);
            }
            for requests in 0..60 {
                let store = recreated(&old, &lake.store, requests);
                let log = lake.log_in(store, config(StartPosition::Earliest));
                // A commit of more files than are taken at once is read again.
                for version in [0, 1, 2, 2, 3, 4] {
                    let mut failures = 0;
                    let id = loop {
                        match log.files(Read::Commit(version), &mut |_, _| {}) {
                            Ok((id, true)) => break id,
                            Ok((_, false)) => {}
                            Err(why) => {
                                failures += 1;
                                let place = format!("commit {version}, after {requests} requests");
                                assert!(!why.contains("add a new source"), "{why}, {place}");
                                assert!(in_place && failures == 1, "{why}, {place}");
                            }
                        }
                    };
                    assert!(id == "t" || in_place, "{id}");
                }
            }
        }
    }

    #[test]
    fn a_source_reads_on_when_its_table_was_replaced_in_place() {
        let mut lake = Lake::new(json!({}), &[]);
        let a = lake.rows("a.parquet", &[1]);
        lake.commit(std::slice::from_ref(&a));
        let b = lake.rows("b.parquet", &[2]);
        lake.commit(&[renewed("another"), remove(&a), b]);
        let mut source = lake.source(config(StartPosition::Earliest));
        source.resume(at_commit(2)).unwrap();
        assert_eq!(read(&mut source, 1), [2]);
        let cursor = source.take_progress().unwrap().cursor;
        assert_eq!(cursor.as_deref(), Some(r#"{"commit":3,"id":"another"}"#));
    }

    #[test]
    fn a_file_in_another_bucket_is_skipped_and_the_source_goes_on() {
        let mut lake = Lake::new(json!({}), &[]);
        let mut elsewhere = lake.rows("a.parquet", &[1]);
        elsewhere["add"]["path"] = json!("s3://elsewhere/a.parquet");
        lake.commit(&[elsewhere]);
        let given_up = lapsing(lake.log(config(StartPosition::Earliest)));
        assert_eq!(given_up.cursor, at_commit(2).cursor);
    }

    #[test]
    fn a_source_stops_when_a_deletion_vectors_file_is_gone() {
        let mut lake = Lake::new(json!({}), &["deletionVectors"]);
        let add = lake.rows("a.parquet", &[1, 2]);
        lake.commit(&[lake.deleting(&add, "a.bin", &[0])]);
        lake.delete("a.bin");
        let gone = stopped(lake.log(config(StartPosition::Earliest)), at_commit(1));
        assert!(gone.contains("the file t/a.bin of version 1 was deleted"), "{gone}");
    }

    #[test]
    fn a_file_the_log_names_by_its_whole_address_is_read() {
        let mut lake = Lake::new(json!({}), &[]);
        let mut add = lake.rows("a.parquet", &[1, 2]);
        add["add"]["path"] = json!("s3://b/t/a.parquet");
        lake.commit(&[add]);
        assert_eq!(read(&mut lake.source(config(StartPosition::Earliest)), 2), [1, 2]);
    }

    #[test]
    fn the_lag_counts_the_commits_the_log_holds() {
        let mut lake = Lake::new(json!({}), &[]);
        for id in 1..=3 {
            let add = lake.rows(&format!("{id}.parquet"), &[id]);
            lake.commit(&[add]);
        }
        let log = lake.log(config(StartPosition::Earliest));
        assert_eq!([0, 3, 4].map(|from| log.commits_from(from).unwrap()), [4, 1, 0]);
    }

    #[test]
    fn mapped_and_partition_columns_are_read_by_the_tables_names() {
        let mut lake = Lake::new(json!({}), &["columnMapping"]);
        let mapped = |name: &str, ty: &str, physical: &str, id: i64| {
            json!({"name": name, "type": ty, "nullable": true,
                   "metadata": {"delta.columnMapping.physicalName": physical, "delta.columnMapping.id": id}})
        };
        lake.commit(&[metadata(
            &json!([mapped("id", "long", "col-1", 1), mapped("body", "string", "col-2", 2)]),
            json!({"delta.columnMapping.mode": "name"}),
            &["body"],
        )]);
        let mut add = lake.file(
            "a.parquet",
            &[("col-1", Arc::new(Int64Array::from(vec![7])) as ArrayRef)],
        );
        add["add"]["partitionValues"] = json!({"col-2": "row 7"});
        lake.commit(&[add]);
        let mut source = lake.source(config(StartPosition::Earliest));
        assert_eq!(read(&mut source, 1), [7]);
    }

    /// A table whose columns `id` and `body` have the column ids 1 and 2, mapped by id, partitioned by `partition_by`.
    fn mapped_by_id(configuration: Value, partition_by: &[&str]) -> Lake {
        let mut lake = Lake::new(json!({}), &["columnMapping"]);
        let mapped = |name: &str, ty: &str, id: i64| {
            json!({"name": name, "type": ty, "nullable": true,
                   "metadata": {"delta.columnMapping.physicalName": name, "delta.columnMapping.id": id}})
        };
        let mut configuration = configuration;
        configuration["delta.columnMapping.mode"] = json!("id");
        let columns = json!([mapped("id", "long", 1), mapped("body", "string", 2)]);
        lake.commit(&[metadata(&columns, configuration, partition_by)]);
        lake
    }

    #[test]
    fn a_table_that_maps_columns_by_id_is_read_by_its_files_field_ids() {
        let tracking = json!({"delta.enableRowTracking": "true",
                              "delta.rowTracking.materializedRowCommitVersionColumnName": "_row_version"});
        let mut lake = mapped_by_id(tracking, &["body"]);
        // The file names the table's column `id` otherwise, and gives its name to a column the table does not have.
        let ids = |ids: Vec<i64>| Arc::new(Int64Array::from(ids)) as ArrayRef;
        let columns = [
            (Some(9), "id", ids(vec![70, 80])),
            (Some(1), "other", ids(vec![7, 7])),
            (
                None,
                "_row_version",
                Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
            ),
        ];
        let mut add = lake.file_of_ids("a.parquet", &columns);
        add["add"]["partitionValues"] = json!({"body": "row 7"});
        add["add"]["defaultRowCommitVersion"] = json!(2);
        lake.commit(&[add]);
        let mut source = lake.source(config(StartPosition::Earliest));
        assert_eq!(read(&mut source, 2), [7, 7]);

        let mut changed = lake.file_of_ids("b.parquet", &columns);
        changed["add"]["partitionValues"] = json!({"body": "row 7"});
        changed["add"]["defaultRowCommitVersion"] = json!(3);
        lake.commit(&[changed]);
        assert_eq!(read(&mut source, 1), [7], "the first row is as commit 1 left it");

        // `_change_type` has no field id, in a data file, where it means nothing, or in a change data file.
        let typed = |id: Vec<i64>, types: Vec<Option<&str>>| {
            let types = Arc::new(StringArray::from(types)) as ArrayRef;
            [(Some(1), "id", ids(id)), (None, "_change_type", types)]
        };
        let mut data = lake.file_of_ids("c.parquet", &typed(vec![8, 8], vec![None, Some("delete")]));
        data["add"]["partitionValues"] = json!({"body": "row 8"});
        lake.commit(&[data]);
        assert_eq!(read(&mut source, 2), [8, 8]);
        let types = vec![Some("insert"), Some("delete")];
        let mut changes = lake.file_of_ids("_change_data/d.parquet", &typed(vec![9, 9], types));
        changes["add"]["partitionValues"] = json!({"body": "row 9"});
        lake.commit(&[json!({"cdc": rearranged(changes)["add"]})]);
        assert_eq!(read(&mut source, 1), [9]);
    }

    #[test]
    fn a_table_whose_protocol_maps_no_columns_is_read_by_its_columns_own_names() {
        for (mode, features) in [("name", &[][..]), ("id", &[]), ("none", &["columnMapping"])] {
            let mut lake = Lake::new(json!({}), features);
            let mapped = |name: &str, ty: &str, id: i64| {
                json!({"name": name, "type": ty, "nullable": true,
                       "metadata": {"delta.columnMapping.physicalName": format!("col-{id}"),
                                    "delta.columnMapping.id": id}})
            };
            let columns = json!([mapped("id", "long", 1), mapped("body", "string", 2)]);
            let add = lake.rows("a.parquet", &[7]);
            lake.commit(&[metadata(&columns, json!({"delta.columnMapping.mode": mode}), &[]), add]);
            let mut source = lake.source(config(StartPosition::Earliest));
            assert_eq!(read(&mut source, 1), [7], "{mode}");
        }
    }

    #[test]
    fn a_table_with_a_type_change_the_protocol_does_not_have_is_refused() {
        let start = |features: &[&str], from: &str, to: &str| {
            let mut lake = Lake::new(json!({}), features);
            let mut nested = column("n", "long");
            nested["metadata"] = json!({"delta.typeChanges": [{"fromType": "integer", "toType": "long"},
                                                              {"fromType": from, "toType": to}]});
            let other = json!({"name": "other", "nullable": true, "metadata": {},
                               "type": {"type": "struct", "fields": [nested]}});
            let columns = json!([column("id", "long"), column("body", "string"), other]);
            lake.commit(&[metadata(&columns, json!({}), &[])]);
            lake.log(config(StartPosition::Earliest)).start_files().map(drop)
        };
        for (from, to) in [
            ("byte", "long"),
            ("integer", "double"),
            ("date", "timestamp_ntz"),
            ("long", "decimal(20,0)"),
        ] {
            assert_eq!(start(&["typeWidening"], from, to), Ok(()), "{from} to {to}");
        }
        for (from, to) in [
            ("string", "long"),
            ("long", "integer"),
            ("long", "decimal(19,0)"),
            ("date", "timestamp"),
        ] {
            let why = start(&["typeWidening"], from, to).unwrap_err();
            assert!(
                why.starts_with("the table's column n changed type in a way Delta does not allow: "),
                "{why}"
            );
            assert!(why.contains(from) && why.contains(to), "{why}");
        }
        assert_eq!(
            start(&[], "string", "long"),
            Ok(()),
            "the property means nothing without the feature"
        );
    }

    #[test]
    fn a_file_without_field_ids_is_refused_in_a_table_that_maps_columns_by_id() {
        let mut lake = mapped_by_id(json!({}), &[]);
        let add = lake.rows("a.parquet", &[1]);
        lake.commit(&[add]);
        let mut source = lake.source(config(StartPosition::Earliest));
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let why = loop {
            assert!(std::time::Instant::now() < deadline, "the file was not refused");
            let batch = crate::fake::poll(&mut source, 1000, 1 << 20, POLL).unwrap();
            assert!(batch.records.is_empty());
            if let Some(read) = source.read_once() {
                break read.unwrap_err();
            }
        };
        assert!(why.contains("a file's field id carries no field id"), "{why}");
    }

    #[test]
    fn a_table_the_source_cannot_read_is_refused_by_name() {
        let refused = |lake: &Lake, config| lake.log(config).start_files().unwrap_err();
        let managed = Lake::new(json!({}), &["catalogManaged"]);
        let why = refused(&managed, config(StartPosition::Earliest));
        assert!(why.contains("the reader feature catalogManaged"), "{why}");
        let lake = Lake::new(json!({}), &[]);
        let mut other = config(StartPosition::Earliest);
        other.fields = vec![("host".to_string(), DataType::Str)].into();
        let why = refused(&lake, other);
        assert!(why.contains("the table has no column \"host\""), "{why}");
    }

    impl DeltaLog {
        /// The paths of the files the first read finds.
        fn start_files(&self) -> Result<Vec<String>, String> {
            let read = self.start()?.expect("a start that is no time is known at once");
            let mut paths = Vec::new();
            self.files(read, &mut |path, _| paths.push(path.to_string()))?;
            Ok(paths)
        }
    }

    /// A row of a fuzzed table, and the commit that last changed it.
    #[derive(Clone, Copy)]
    struct Row {
        id: i64,
        version: i64,
    }

    /// A data file of a fuzzed table.
    struct Data {
        add: Value,
        rows: Vec<Row>,
        /// The positions its deletion vector names.
        deleted: BTreeSet<u64>,
    }

    impl Data {
        /// The rows no commit deleted, each with its position.
        fn live(&self) -> Vec<(u64, Row)> {
            let rows = (0..).zip(self.rows.iter().copied());
            rows.filter(|(at, _)| !self.deleted.contains(at)).collect()
        }
    }

    /// The table another engine changes in the fuzzer.
    struct Fuzzed {
        lake: Lake,
        /// `delta.columnMapping.mode`.
        mode: &'static str,
        tracks: bool,
        /// The change data feed is on.
        feeds: bool,
        /// By `body`, so a file has the rows of one id.
        partitioned: bool,
        rewritten_files: RewrittenFiles,
        files: Vec<Data>,
        /// How many files were written.
        written: usize,
        /// The files that commits since the last [`Fuzzed::clean`] no longer need, change data files among them.
        unused: Vec<String>,
        /// The rows the source has still to send.
        expected: Vec<i64>,
        reached: Vec<String>,
    }

    impl Fuzzed {
        fn new(rng: &mut Rng) -> Fuzzed {
            let mode = *rng.pick(&["none", "name", "id"]);
            let (tracks, feeds, partitioned) = (rng.chance(2), rng.chance(2), rng.chance(3));
            let mut lake = Lake::new(json!({}), &["columnMapping", "deletionVectors"]);
            let columns = [("id", "long", 1), ("body", "string", 2)].map(|(name, ty, id)| {
                let mut column = column(name, ty);
                if mode != "none" {
                    column["metadata"] = json!({"delta.columnMapping.physicalName": format!("col-{id}"),
                                                "delta.columnMapping.id": id});
                }
                column
            });
            let configuration = json!({
                "delta.columnMapping.mode": mode,
                "delta.enableDeletionVectors": "true",
                "delta.enableChangeDataFeed": feeds.to_string(),
                "delta.enableRowTracking": tracks.to_string(),
                "delta.rowTracking.materializedRowIdColumnName": "_row_id",
                "delta.rowTracking.materializedRowCommitVersionColumnName": "_row_version",
            });
            let partition_by: &[&str] = if partitioned { &["body"] } else { &[] };
            lake.commit(&[metadata(&json!(columns), configuration, partition_by)]);
            Fuzzed {
                lake,
                mode,
                tracks,
                feeds,
                partitioned,
                rewritten_files: *rng.pick(&[RewrittenFiles::Read, RewrittenFiles::Skip]),
                files: Vec::new(),
                written: 0,
                unused: Vec::new(),
                expected: Vec::new(),
                reached: Vec::new(),
            }
        }

        /// `count` rows no table had before, which the next commit adds.
        fn new_rows(&self, count: usize) -> Vec<Row> {
            let first = self.lake.next * 100;
            let version = self.lake.next;
            (first..).take(count).map(|id| Row { id, version }).collect()
        }

        fn name(&mut self, folder: &str, extension: &str) -> String {
            self.written += 1;
            format!("{folder}{}.{extension}", self.written)
        }

        /// Writes `rows` for the next commit, each with its `_change_type` if the file has that column.
        fn write(&mut self, rng: &mut Rng, folder: &str, rows: &[(Row, Option<&str>)]) -> Vec<Data> {
            let mut parts = BTreeMap::<Option<i64>, Vec<_>>::new();
            for row in rows {
                let part = self.partitioned.then_some(row.0.id);
                parts.entry(part).or_default().push(*row);
            }
            let next = self.lake.next;
            let mut written = Vec::new();
            for (part, rows) in parts {
                let path = self.name(folder, "parquet");
                // A file's own names mean nothing in a table that maps columns by id, so the fuzzer swaps them.
                let [id, body] = match self.mode {
                    "none" => ["id", "body"],
                    "name" => ["col-1", "col-2"],
                    _ => ["body", "id"],
                };
                let by_id = self.mode == "id";
                let ids: Int64Array = rows.iter().map(|(row, _)| Some(row.id)).collect();
                let mut columns = vec![(by_id.then_some(1), id, Arc::new(ids) as ArrayRef)];
                if part.is_none() || rng.chance(2) {
                    let bodies = StringArray::from_iter_values(rows.iter().map(|(row, _)| format!("row {}", row.id)));
                    columns.push((by_id.then_some(2), body, Arc::new(bodies)));
                }
                // A row this commit changed may leave its version to the file's default.
                let versions: Int64Array = (rows.iter())
                    .map(|(row, _)| (row.version != next || rng.chance(2)).then_some(row.version))
                    .collect();
                if self.tracks && folder.is_empty() && (versions.null_count() < rows.len() || rng.chance(2)) {
                    columns.push((None, "_row_version", Arc::new(versions)));
                }
                if !folder.is_empty() || self.feeds && rng.chance(2) {
                    let types: StringArray = rows.iter().map(|(_, ty)| *ty).collect();
                    columns.push((None, "_change_type", Arc::new(types)));
                }
                let first = rng.below(columns.len());
                columns.rotate_left(first);
                let mut add = self.lake.file_of_ids(&path, &columns);
                if let Some(id) = part {
                    let physical = if self.mode == "none" { "body" } else { "col-2" };
                    add["add"]["partitionValues"] = json!({physical: format!("row {id}")});
                }
                if self.tracks {
                    add["add"]["defaultRowCommitVersion"] = json!(next);
                }
                written.push(Data {
                    add,
                    rows: rows.iter().map(|(row, _)| *row).collect(),
                    deleted: BTreeSet::new(),
                });
            }
            written
        }

        /// Writes a data file of `rows`, or one for each partition, for the next commit.
        fn data(&mut self, rng: &mut Rng, rows: &[Row]) -> Vec<Data> {
            // The change data feed's column in a data file means nothing.
            let rows: Vec<_> = (rows.iter())
                .map(|row| (*row, *rng.pick(&[None, Some("insert"), Some("delete")])))
                .collect();
            self.write(rng, "", &rows)
        }

        /// Commits `actions`, with the change data files of `changes` if the table has a change data feed.
        fn commit(&mut self, rng: &mut Rng, mut actions: Vec<Value>, changes: &[(Row, &str)]) {
            if self.feeds {
                let changes: Vec<_> = changes.iter().map(|(row, ty)| (*row, Some(*ty))).collect();
                for file in self.write(rng, "_change_data/", &changes) {
                    self.unused.push(path_of(&file.add));
                    actions.push(json!({"cdc": rearranged(file.add)["add"]}));
                }
            }
            let first = rng.below(actions.len());
            actions.rotate_left(first);
            self.lake.commit(&actions);
        }

        /// Takes a file out of the table, and returns it.
        fn take(&mut self, at: usize) -> Data {
            let file = self.files.swap_remove(at);
            self.unused.push(path_of(&file.add));
            file
        }

        fn append(&mut self, rng: &mut Rng) {
            let count = 1 + rng.below(4);
            let rows = self.new_rows(count);
            let files = self.data(rng, &rows);
            let actions = files.iter().map(|file| file.add.clone()).collect();
            self.files.extend(files);
            // A commit that only adds rows need not have change data files.
            let changes: Vec<_> = rows.iter().map(|row| (*row, "insert")).collect();
            let changes = if rng.chance(2) { &changes[..] } else { &[] };
            self.commit(rng, actions, changes);
            self.expected.extend(rows.iter().map(|row| row.id));
            self.reached.push("append".to_string());
        }

        /// Marks rows of a file deleted. When `updates`, it also writes them again in a file of their own.
        fn mark(&mut self, rng: &mut Rng, at: usize, updates: bool) {
            let version = self.lake.next;
            let doomed: Vec<_> = (self.files[at].live().into_iter()).filter(|_| rng.chance(2)).collect();
            if doomed.is_empty() {
                return;
            }
            let name = self.name("", "bin");
            let file = &mut self.files[at];
            file.deleted.extend(doomed.iter().map(|(at, _)| at));
            let positions: Vec<u64> = file.deleted.iter().copied().collect();
            let removed = remove(&file.add);
            file.add = self.lake.deleting(&file.add, &name, &positions);
            let mut actions = vec![removed, file.add.clone()];
            let mut changes = Vec::new();
            if updates {
                let new: Vec<_> = doomed.iter().map(|(_, row)| Row { version, ..*row }).collect();
                changes.extend(doomed.iter().map(|(_, row)| (*row, "update_preimage")));
                changes.extend(new.iter().map(|row| (*row, "update_postimage")));
                let files = self.data(rng, &new);
                actions.extend(files.iter().map(|file| file.add.clone()));
                self.files.extend(files);
                self.expected.extend(new.iter().map(|row| row.id));
            } else {
                changes.extend(doomed.iter().map(|(_, row)| (*row, "delete")));
            }
            self.commit(rng, actions, &changes);
            let name = if updates {
                "update by vector"
            } else {
                "delete by vector"
            };
            self.reached.push(name.to_string());
        }

        /// Writes a file again, with some of its rows as they were, some updated and some left out, and new ones.
        fn rewrite(&mut self, rng: &mut Rng, at: usize) {
            let version = self.lake.next;
            let old = self.take(at);
            let (mut rows, mut changes) = (Vec::new(), Vec::new());
            for (_, row) in old.live() {
                match rng.below(3) {
                    0 => rows.push(row),
                    1 => {
                        let new = Row { version, ..row };
                        rows.push(new);
                        changes.extend([(row, "update_preimage"), (new, "update_postimage")]);
                    }
                    _ => changes.push((row, "delete")),
                }
            }
            let count = 1 + rng.below(3);
            let new = self.new_rows(count);
            rows.extend(&new);
            changes.extend(new.iter().map(|row| (*row, "insert")));
            let changed = rows.iter().filter(|row| row.version == version);
            let (sent, way): (Vec<Row>, _) = match (self.feeds, self.tracks, self.rewritten_files) {
                (true, ..) => (changed.copied().collect(), "change data"),
                (_, true, _) => (changed.copied().collect(), "row tracking"),
                (.., RewrittenFiles::Read) => (rows.clone(), "read"),
                (.., RewrittenFiles::Skip) => (Vec::new(), "skip"),
            };
            self.expected.extend(sent.iter().map(|row| row.id));
            let files = self.data(rng, &rows);
            let actions = std::iter::once(remove(&old.add)).chain(files.iter().map(|file| file.add.clone()));
            let actions = actions.collect();
            self.files.extend(files);
            self.commit(rng, actions, &changes);
            self.reached.push(format!("rewrite, {way}, mapping {}", self.mode));
        }

        /// Puts new rows in the place of every row, in a commit that only adds and removes, with no change data files.
        fn overwrite(&mut self, rng: &mut Rng) {
            let count = 1 + rng.below(4);
            let new = self.new_rows(count);
            let replaces = !self.files.is_empty();
            let skips = replaces && !self.tracks && matches!(self.rewritten_files, RewrittenFiles::Skip);
            let mut actions: Vec<_> = self.files.iter().map(|file| remove(&file.add)).collect();
            while !self.files.is_empty() {
                self.take(0);
            }
            self.files = self.data(rng, &new);
            actions.extend(self.files.iter().map(|file| file.add.clone()));
            self.commit(rng, actions, &[]);
            if !skips {
                self.expected.extend(new.iter().map(|row| row.id));
            }
            let name = if skips { "overwrite, skipped" } else { "overwrite, sent" };
            self.reached.push(name.to_string());
        }

        /// Moves the rows of some of the files into new ones.
        fn compact(&mut self, rng: &mut Rng) {
            let count = 1 + rng.below(self.files.len());
            let old: Vec<_> = (0..count).map(|_| self.take(0)).collect();
            let rows: Vec<_> = old.iter().flat_map(Data::live).map(|(_, row)| row).collect();
            let files = self.data(rng, &rows);
            let removed = old.iter().map(|file| remove(&rearranged(file.add.clone())));
            let added = files.iter().map(|file| rearranged(file.add.clone()));
            let actions = removed.chain(added).collect();
            self.files.extend(files);
            self.commit(rng, actions, &[]);
            self.reached.push("compaction".to_string());
        }

        /// Removes a file whole.
        fn drop_file(&mut self, rng: &mut Rng, at: usize) {
            let old = self.take(at);
            let deleted: Vec<_> = old.live().iter().map(|(_, row)| (*row, "delete")).collect();
            let changes = if rng.chance(2) { &deleted[..] } else { &[] };
            self.commit(rng, vec![remove(&old.add)], changes);
            self.reached.push("delete of a file".to_string());
        }

        /// Writes a checkpoint, and deletes every commit but the newest and every file the table does not use.
        fn clean(&mut self) {
            checkpoint_and_clean(&self.lake, self.lake.next - 1);
            for path in std::mem::take(&mut self.unused) {
                self.lake.delete(&path);
            }
            self.reached.push("checkpoint".to_string());
        }
    }

    fn path_of(add: &Value) -> String {
        add["add"]["path"].as_str().unwrap().to_string()
    }

    /// The engine's offline fuzzer: another engine adds, changes, deletes, overwrites and compacts the rows of a table
    /// in each way, with or without column mapping, row tracking, a change data feed and partitions, and deletes the
    /// files it no longer needs, while workers take turns to read it. A source must send the rows the table has, and
    /// then those each commit changed or added.
    #[test]
    fn a_delta_table_fuzz_sends_what_each_commit_changes() {
        let mut expected: Vec<String> = [
            "append",
            "update by vector",
            "delete by vector",
            "overwrite, sent",
            "overwrite, skipped",
            "compaction",
            "delete of a file",
            "checkpoint",
            "another worker",
            "partitions",
        ]
        .map(String::from)
        .to_vec();
        for way in ["change data", "row tracking", "read", "skip"] {
            expected.extend(["none", "name", "id"].map(|mode| format!("rewrite, {way}, mapping {mode}")));
        }
        let mut coverage = Coverage::new(expected);
        for reached in crate::fuzz::run_parallel_on(16, 0..96, fuzzed) {
            reached.into_iter().for_each(|name| coverage.reach(name));
        }
        coverage.assert_complete();
    }

    /// Runs one seed of the fuzzer, and returns what it reached.
    fn fuzzed(seed: u64) -> Result<Vec<String>, String> {
        let mut rng = Rng::seeded(seed);
        let mut table = Fuzzed::new(&mut rng);
        if table.partitioned {
            table.reached.push("partitions".to_string());
        }
        let config = TableSourceConfig {
            rewritten_files: table.rewritten_files,
            ..config(StartPosition::Earliest)
        };
        let (mut worker, mut progress, mut first) = (None, Progress::default(), true);
        for _ in 0..24 {
            let at = rng.index(table.files.len());
            match (rng.below(12), at) {
                (0 | 1, _) => table.append(&mut rng),
                (2, Some(at)) => table.mark(&mut rng, at, false),
                (3, Some(at)) => table.mark(&mut rng, at, true),
                (4 | 5, Some(at)) => table.rewrite(&mut rng, at),
                (6, _) => table.overwrite(&mut rng),
                (7, Some(_)) => table.compact(&mut rng),
                (8, Some(at)) => table.drop_file(&mut rng, at),
                _ => {
                    // The first worker reads the whole table.
                    if std::mem::take(&mut first) {
                        table.expected = (table.files.iter().flat_map(Data::live))
                            .map(|(_, row)| row.id)
                            .collect();
                    }
                    let source = worker.get_or_insert_with(|| {
                        let mut source = table.lake.source(config.clone());
                        source.resume(progress.clone()).unwrap();
                        source
                    });
                    let mut expected = std::mem::take(&mut table.expected);
                    let sent = read(source, expected.len());
                    expected.sort_unstable();
                    if sent != expected {
                        return Err(format!(
                            "sent {sent:?} where the commits hold {expected:?}, after {:?}",
                            table.reached
                        ));
                    }
                    keep(&mut progress, source.take_progress());
                    if rng.chance(3) {
                        table.clean();
                    }
                    if rng.chance(2) {
                        worker = None;
                        table.reached.push("another worker".to_string());
                    }
                }
            }
        }
        Ok(table.reached)
    }
}
