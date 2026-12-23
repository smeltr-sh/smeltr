//! An Iceberg table in memory that a test commits to as an engine other than smeltr does, for a source to read.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::Schema as ArrowSchema;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::compact::tests::{deletion_vector, equality_delete, parquet as written, position_delete, put};
use super::tests::{Fake, committer, compaction, config, serve, st};
use super::{IcebergCommitter, snapshot_id};
use crate::core::column::DataType;
use crate::io::iceberg::manifest::{DataFileEntry, FileContent, Status};
use crate::io::iceberg::metadata::{MAIN, SnapshotRef, TableMetadata};
use crate::io::iceberg::schema::with_field_ids;
use crate::io::iceberg::source::IcebergLog;
use crate::io::objects::{self, Objects};
use crate::io::settings::{IcebergTable, TableSourceConfig};
use crate::io::table::Maintenance;
use crate::io::table_source::RESERVE;
use crate::memory_bank::MemoryBank;
use crate::sync::Mutex;

/// The deletes a commit makes of the rows of files already in the table, or of its own.
pub(crate) enum Delete<'a> {
    /// The rows whose `id` is one of these.
    Ids(&'a [i64]),
    /// The rows at these positions of a file, in a position delete file.
    Positions(&'a str, &'a [i64]),
    /// The rows at these positions of a file, in a deletion vector.
    Vector(&'a str, &'a [u64]),
}

/// The uuid of the table a [`Fake`] creates.
pub(crate) const TABLE_UUID: &str = "6f1c3c2e-8d4a-4b7e-9f1d-2a5b8c7e4d10";

pub(crate) struct Lake {
    fake: Arc<Mutex<Fake>>,
    url: String,
    store: Arc<InMemory>,
    committer: IcebergCommitter,
}

impl Lake {
    /// A table of the columns `id` and `body`, of format version `format_version`.
    pub(crate) fn new(format_version: u8) -> Lake {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("id", DataType::I64), ("body", DataType::Str)]);
        let committer = committer(&url, &config(&url, &[]), &record, &store);
        let lake = Lake {
            fake,
            url,
            store,
            committer,
        };
        lake.change(|table| {
            table.format_version = format_version;
            table.next_row_id = (format_version > 2).then_some(0);
        });
        lake
    }

    /// Changes the table's metadata in its catalog.
    pub(crate) fn change<T>(&self, change: impl FnOnce(&mut TableMetadata) -> T) -> T {
        change(self.fake.lock().table.as_mut().expect("the table was created"))
    }

    /// Puts another table, whose uuid is `uuid`, in the place of this one, with the same rows.
    pub(crate) fn replace(&mut self, uuid: &str) {
        self.change(|table| table.table_uuid = uuid.to_string());
        self.committer.fit.metadata.table_uuid = uuid.to_string();
    }

    /// Where the table is, for a source of it.
    pub(crate) fn at(&self) -> IcebergTable {
        self.committer.config.table.clone()
    }

    /// The columns of a data file of the table.
    pub(crate) fn columns(&self) -> Arc<ArrowSchema> {
        let schema = self.change(|table| table.schema().unwrap().clone());
        with_field_ids(&ArrowSchema::empty(), &schema).unwrap().0
    }

    /// Writes a data file of a row for each of `ids`, whose body names it.
    pub(crate) fn rows(&self, ids: &[i64]) -> DataFileEntry {
        let body = StringArray::from_iter_values(ids.iter().map(|id| format!("row {id}")));
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(ids.to_vec())), Arc::new(body)];
        let columns = RecordBatch::try_new(Arc::new(self.columns().project(&[0, 1]).unwrap()), columns);
        self.file(&columns.unwrap())
    }

    /// Writes a data file of `rows`.
    pub(crate) fn file(&self, rows: &RecordBatch) -> DataFileEntry {
        let fit = &self.committer.fit;
        let (key, bytes) = (
            fit.data.key(&format!("{}.parquet", objects::object_id())),
            written(rows),
        );
        let records = i64::try_from(rows.num_rows()).unwrap();
        let size = i64::try_from(bytes.len()).unwrap();
        put(&self.store, &key, bytes);
        DataFileEntry::added(0, fit.location.at(&key), Vec::new(), records, size, Default::default())
    }

    /// Main's data files, and the `id`s each holds in order, deleted rows' too.
    pub(crate) fn files(&mut self) -> BTreeMap<String, Vec<i64>> {
        self.committer.reload().unwrap();
        let fit = &self.committer.fit;
        let Some(main) = fit.metadata.current_snapshot() else {
            return BTreeMap::new();
        };
        let (live, mut held) = fit.live(main).unwrap();
        (live.into_iter().filter(|l| l.entry.content == FileContent::Data))
            .map(|l| {
                let bytes = fit.files().get(&l.entry.file_path, &mut held).unwrap();
                let rows = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
                    .unwrap()
                    .build()
                    .unwrap();
                let ids = rows.flat_map(|rows| {
                    let rows = rows.unwrap();
                    rows["id"].as_primitive::<Int64Type>().values().to_vec()
                });
                (l.entry.file_path, ids.collect())
            })
            .collect()
    }

    /// The sequence number of main's newest snapshot, 0 for a table with none.
    pub(crate) fn version(&self) -> i64 {
        self.change(|table| table.current_snapshot().map_or(0, |s| s.sequence_number))
    }

    /// Deletes the object at `uri` from the table's store.
    pub(crate) fn remove(&self, uri: &str) {
        let key = self.committer.fit.location.key_of(uri).unwrap();
        objects::runtime().unwrap().block_on(self.store.delete(&key)).unwrap();
    }

    /// Commits a snapshot of `operation` that adds `added` and `deletes`, and removes the files `removed`, and gives
    /// its sequence number. A file's new deletion vector takes the place of the one it had.
    pub(crate) fn commit(
        &mut self,
        operation: &str,
        added: Vec<DataFileEntry>,
        removed: &[&str],
        deletes: &[Delete<'_>],
    ) -> i64 {
        self.committer.reload().unwrap();
        let id = snapshot_id();
        let mut files = added;
        let revectored: Vec<_> = (deletes.iter())
            .filter_map(|delete| match delete {
                Delete::Vector(file, _) => Some(Some(file.to_string())),
                _ => None,
            })
            .collect();
        for delete in deletes {
            let (mut entry, bytes) = match delete {
                Delete::Ids(ids) => equality_delete(&self.committer, Vec::new(), ids),
                Delete::Positions(file, at) => {
                    let at: Vec<_> = at.iter().map(|at| (*file, *at)).collect();
                    position_delete(&self.committer, Vec::new(), &at)
                }
                Delete::Vector(file, at) => deletion_vector(&self.committer, Vec::new(), file, at),
            };
            let key = self.committer.fit.location.key_of(&entry.file_path).unwrap();
            entry.file_size_in_bytes = i64::try_from(bytes.len()).unwrap();
            put(&self.store, key.as_ref(), bytes);
            files.push(entry);
        }
        files.iter_mut().for_each(|f| f.snapshot_id = Some(id));
        let fit = &self.committer.fit;
        if let Some(parent) = fit.metadata.current_snapshot() {
            for mut entry in fit.live(parent).unwrap().0.into_iter().map(|l| l.entry) {
                let named = |path: &Option<String>| path.as_deref().is_some_and(|p| removed.contains(&p));
                let gone = removed.contains(&entry.file_path.as_str()) || named(&entry.referenced_data_file);
                let gone = gone || entry.content_offset.is_some() && revectored.contains(&entry.referenced_data_file);
                (entry.status, entry.snapshot_id) = match gone {
                    true => (Status::Deleted, Some(id)),
                    false => (Status::Existing, entry.snapshot_id),
                };
                files.push(entry);
            }
        }
        let (data, deletes): (Vec<_>, Vec<_>) = files.into_iter().partition(|f| f.content == FileContent::Data);
        let manifests = ([data, deletes].iter().filter(|entries| !entries.is_empty()))
            .map(|entries| fit.put_manifest(&fit.spec, id, entries).unwrap())
            .collect();
        let summary = BTreeMap::from([("operation".to_string(), operation.to_string())]);
        let snapshot = fit.snapshot_of(id, manifests, summary).unwrap();
        let version = snapshot.sequence_number;
        let IcebergCommitter {
            fit, catalog, config, ..
        } = &mut self.committer;
        fit.commit_snapshot(catalog, config, snapshot).unwrap();
        version
    }

    /// Commits `ids` as rows of a file of their own.
    pub(crate) fn append(&mut self, ids: &[i64]) -> i64 {
        let file = self.rows(ids);
        self.commit("append", vec![file], &[], &[])
    }

    /// Rewrites the table's small files as smeltr's own compaction does, and gives how many files it wrote.
    pub(crate) fn compact(&mut self) -> usize {
        self.committer.reload().unwrap();
        let until = std::time::Instant::now() + Duration::from_secs(3600);
        compaction(&mut self.committer, Maintenance::Daily, until).unwrap()
    }

    /// Points main at its snapshot of sequence number `version`, as a rollback does.
    pub(crate) fn roll_back(&self, version: i64) {
        self.change(|table| {
            let to = table.snapshots.iter().find(|s| s.sequence_number == version).unwrap();
            table.current_snapshot_id = Some(to.snapshot_id);
            let main = SnapshotRef {
                snapshot_id: to.snapshot_id,
                ..table.refs[MAIN].clone()
            };
            table.refs.insert(MAIN.to_string(), main);
        });
    }

    /// Removes the snapshots before `version` from the table.
    pub(crate) fn expire(&self, version: i64) {
        self.change(|table| table.snapshots.retain(|s| s.sequence_number >= version));
    }

    pub(crate) fn log(&self, config: TableSourceConfig<IcebergTable>) -> IcebergLog {
        let objects = Objects {
            store: self.store.clone(),
            runtime: objects::runtime().unwrap(),
            stall_after: Duration::from_secs(5),
            memory: MemoryBank::new(1 << 28).open(RESERVE),
            room: None,
        };
        let uuid = self.change(|table| table.table_uuid.clone());
        let location = self.committer.fit.location.clone();
        IcebergLog::new(config, super::tests::client(&self.url), uuid, objects, location)
    }
}
