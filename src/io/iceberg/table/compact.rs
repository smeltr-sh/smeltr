//! Compaction of an Iceberg table. Each worker reads the live data files of the table's current snapshot that it
//! merges (`io::writers`) and that the table's default spec partitions, and the delete files that apply to them, as the
//! spec's scan planning says. It rewrites groups of a partition's files (`compact::rewrites`) without their deleted
//! rows. Without a sort order, each group becomes one file, or several when one file would pass twice the target file
//! size. With one, files in it are merged into files that are each in that order, and in order from one to the next,
//! and the others are sorted into one or more files, which a later run merges.
//!
//! Groups are committed together, in a `replace` snapshot that deletes the replaced files, and the deletion vectors and
//! position delete files that name only them. A new file takes the data sequence number of the snapshot it read, so a
//! delete committed after it still applies to its rows. When the table tracks row lineage, each row keeps its row id
//! and last updated sequence number in the file's own columns for them. A group another writer changed meanwhile is
//! left as it is; the files written for it are orphan files, which orphan-file removal deletes.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema as ArrowSchema};

use super::{Fit, IcebergMaintainer, WriteSettings, snapshot_id};
use crate::core::time::{DateTime, at_millis};
use crate::io::compact::{self, By, FileOrder, Group, Rewrite, Rewritten, Run};
use crate::io::files::{CommitError, Retry};
use crate::io::iceberg::catalog::{CommitFailure, Update};
use crate::io::iceberg::manifest::{self, DataFileEntry, FileContent, Status};
use crate::io::iceberg::metadata::Snapshot;
use crate::io::iceberg::read::{Deletes, Listed, last_updated, row_id};
use crate::io::iceberg::schema::{initial_defaults, parquet_annotations, with_field_ids};
use crate::io::parquet::FileWriter;
use crate::io::sort::curve::{self, Day};
use crate::io::table::Maintenance;
use crate::memory_bank::MemoryGrant;

/// Files rewritten and not yet committed.
type Replacement = compact::Replacement<Listed, DataFileEntry>;

/// How a commit of replacements ended.
enum Committed {
    Yes,
    /// Another writer changed one of the replaced files first.
    Changed,
}

impl IcebergMaintainer {
    /// Rewrites the table's files that are due for `maintenance` (`compact::run`). Gives how many groups were rewritten.
    pub(super) fn compact(&mut self, fit: &mut Fit, maintenance: Maintenance) -> Result<usize, String> {
        let Some(read) = fit.metadata.current_snapshot().cloned() else {
            return Ok(0);
        };
        let (listed, held) = fit.live(&read)?;
        let (data, deletes): (Vec<Listed>, Vec<Listed>) =
            listed.into_iter().partition(|l| l.entry.content == FileContent::Data);
        let deletes = Deletes::new(deletes, &fit.metadata);
        let target = WriteSettings::of(&fit.metadata.properties, &self.config).file_bytes as u64;
        let cluster_bytes = compact::cluster_bytes(self.config.changes.sorted_file_cluster_bytes, target);
        let snapshots: HashMap<i64, SystemTime> = (fit.metadata.snapshots.iter())
            .map(|snapshot| (snapshot.snapshot_id, at_millis(snapshot.timestamp_ms)))
            .collect();
        // None once the snapshot that added the file has expired.
        let written = |file: &Listed| (file.entry.snapshot_id).and_then(|id| snapshots.get(&id).copied());
        data.iter().for_each(|file| self.writers.saw(&file.entry.file_path));
        let (writers, now) = (self.writers.clone(), SystemTime::now());
        let merged = |l: &Listed| l.spec_id == fit.spec.spec_id && writers.merges(&l.entry.file_path, written(l), now);
        let files = data.into_iter().filter(merged).map(|l| {
            let (bytes, written) = (l.entry.file_size_in_bytes as u64, l.entry.file_sequence_number);
            (l.partition(), bytes, written, l)
        });
        let deleted = deletes.counts();
        let worn = |file: &Listed| {
            let deleted = deleted.get(file.entry.file_path.as_str());
            deleted.is_some_and(|&deleted| compact::worn(maintenance, deleted, file.entry.record_count))
                && writers.drops_deleted(&file.entry.file_path)
        };
        let run = Run::new(&writers.own, target, cluster_bytes, std::mem::take(&mut self.day));
        let file_order = |file: &Listed| fit.file_order(file);
        let groups = run.rewrites(files, maintenance, &fit.order, file_order, worn, |file| {
            &file.entry.file_path
        });
        let rewritten = compact::run(
            &mut (&mut *self, &mut *fit),
            groups,
            target,
            worn,
            |(maintainer, fit), group| maintainer.rewrite(fit, &read, group, &deletes, &run),
            |(maintainer, fit), batch| maintainer.commit(fit, &read, &batch),
        );
        // The listed files are given back only once every group is rewritten or skipped.
        drop(held);
        self.day = run.day.into_inner();
        let set = self.set_ranges(fit, maintenance);
        rewritten.and_then(|rewritten| set.map(|()| rewritten))
    }

    /// Adds the files that maintenance has read to the table's ranges (`Day::property`). The table is read again right
    /// before, because another worker may have added its new files to the spreads. What one adds between that read and
    /// the commit is lost, because a commit cannot require a property to be unchanged.
    fn set_ranges(&mut self, fit: &mut Fit, maintenance: Maintenance) -> Result<(), String> {
        let ranges = |day: &Day, fit: &Fit| {
            let stored = fit.metadata.properties.get(curve::PROPERTY).map(String::as_str);
            day.property(stored, &fit.order, maintenance == Maintenance::Daily, DateTime::now())
        };
        if ranges(&self.day, fit).is_none() {
            return Ok(());
        }
        *fit = self.read()?;
        let Some(ranges) = ranges(&self.day, fit) else {
            return Ok(());
        };
        if fit.metadata.properties.get(curve::PROPERTY) != Some(&ranges) {
            let updates = [Update::SetProperties([(curve::PROPERTY.to_string(), ranges)].into())];
            let set = fit.set(&mut self.catalog, &self.config, &updates);
            set.map_err(|why| format!("the table's sort ranges could not be set: {why}"))?;
        }
        self.day = Day::default();
        Ok(())
    }

    /// Rewrites the first clusters of `group`, read in `read`, as many as one rewrite takes ([`Rewritten::inputs`]),
    /// without the rows that `deletes` delete.
    fn rewrite(
        &self,
        fit: &Fit,
        read: &Snapshot,
        group: &Group<Listed>,
        deletes: &Deletes,
        run: &Run,
    ) -> Result<Rewritten<DataFileEntry>, String> {
        let lineage = fit.metadata.next_row_id().is_some();
        let (written, _) = with_field_ids(&ArrowSchema::empty(), &fit.schema)?;
        let mut fields: Vec<Field> = written.fields().iter().map(|f| f.as_ref().clone()).collect();
        if lineage {
            fields.extend([row_id(), last_updated()]);
        }
        let by = By::FieldId {
            initial: initial_defaults(written.fields(), &fit.schema.fields, "")?,
        };
        let schema = Arc::new(ArrowSchema::new(fields));
        // Holds the deletes read for the group until the group is rewritten.
        let mut held = fit.objects.memory.grant();
        let mut input = |file: &Listed| {
            let (input, equality) = (fit.files()).input(&file.entry, &deletes.of(file)?, &schema, &by, &mut held)?;
            Ok((input, move |batch: &RecordBatch| equality.kept(batch)))
        };
        let inputs = group
            .clusters
            .iter()
            .map(|cluster| cluster.iter().map(&mut input).collect());
        let settings = WriteSettings::of(&fit.metadata.properties, &self.config);
        let writer = || {
            FileWriter::of_table(
                schema.clone(),
                &settings.options,
                &parquet_annotations(&fit.schema),
                fit.shredding(&settings),
                settings.row_groups,
            )
        };
        let key = |file: &Listed| fit.location.key_of(&file.entry.file_path);
        let first = &group.clusters[0][0];
        // Another writer may have changed the table's sort order since the files were grouped.
        let (order, in_order) = group.order(
            &fit.order,
            &fit.objects,
            |file| fit.file_order(file),
            |file| Ok((key(file)?, file.entry.file_size_in_bytes as u64)),
        )?;
        let rewrite = Rewrite {
            objects: &fit.objects,
            beside: &key(first)?,
            schema: &schema,
            by: &by,
            order: &order,
            in_order,
            run,
            parts_in_flight: self.config.in_flight,
            subject: &self.subject,
        };
        rewrite.write(inputs, writer, |file| {
            // `commit_together` puts the new snapshot's id in place of this one.
            let mut entry = fit.entry_in(read.snapshot_id, &file, first.entry.partition.clone());
            entry.sequence_number = Some(read.sequence_number);
            Ok(entry)
        })
    }

    /// Commits `batch`, rewritten from `read`, in one snapshot. When another writer changed one of its files first,
    /// commits each half of the batch the same way, down to a single group, so only the changed group is left as it is.
    /// Returns how many of `batch` were committed.
    fn commit(&mut self, fit: &mut Fit, read: &Snapshot, batch: &[Replacement]) -> Result<usize, String> {
        match self.commit_together(fit, read, batch)? {
            Committed::Yes => Ok(batch.len()),
            Committed::Changed if batch.len() > 1 => {
                let halves = batch.chunks(batch.len().div_ceil(2));
                let each: Vec<_> = halves.map(|half| self.commit(fit, read, half)).collect();
                each.into_iter().sum()
            }
            Committed::Changed => Ok(0),
        }
    }

    fn commit_together(&mut self, fit: &mut Fit, read: &Snapshot, batch: &[Replacement]) -> Result<Committed, String> {
        let Some(first) = batch.first() else {
            return Ok(Committed::Yes);
        };
        let spec_id = first.replaced[0].spec_id;
        let replaced: HashSet<&str> = (batch.iter().flat_map(|r| &r.replaced))
            .map(|file| file.entry.file_path.as_str())
            .collect();
        let mut files: Vec<DataFileEntry> = batch.iter().flat_map(|r| r.files.iter().cloned()).collect();
        let mut retry = Retry::new(Instant::now(), fit.objects.stall_after);
        loop {
            // Read before the first try too: other writers may have committed while the groups were rewritten.
            *fit = self.read()?;
            let snapshot_id = snapshot_id();
            files.iter_mut().for_each(|file| file.snapshot_id = Some(snapshot_id));
            let Some(snapshot) = fit.replace(snapshot_id, read, spec_id, &replaced, &files)? else {
                return Ok(Committed::Changed);
            };
            let statistics = fit.statistics(&self.subject, &self.config, snapshot_id, &[]);
            match fit.commit_snapshot(&mut self.catalog, &self.subject, &self.config, snapshot, statistics) {
                Ok(()) => return Ok(Committed::Yes),
                Err(CommitFailure::Conflict) => {}
                Err(CommitFailure::Unknown(why) | CommitFailure::Failed(why)) => return Err(why),
            }
            let Some(wait) = retry.next(&CommitError::Conflict, Instant::now()) else {
                return Err(retry.conflicted());
            };
            std::thread::sleep(wait);
        }
    }
}

impl Fit {
    /// The order that the rows of `file` are in.
    fn file_order(&self, file: &Listed) -> FileOrder {
        compact::file_order(&self.order, &file.entry.file_path, || {
            file.entry.sort_order_id == Some(self.order.id)
        })
    }

    /// The live files of `snapshot`, data and deletes, and the grant that holds them.
    pub(super) fn live(&self, snapshot: &Snapshot) -> Result<(Vec<Listed>, MemoryGrant), String> {
        let mut held = self.objects.memory.grant();
        let mut live = Vec::new();
        for m in self.files().manifests(snapshot, &mut held)? {
            let listed = self.files().listed(&m, &mut held)?;
            live.extend(listed.into_iter().filter(|l| l.entry.status != Status::Deleted));
        }
        Ok((live, held))
    }

    /// A new snapshot, `snapshot_id`, on top of the table's current one. It has `files` in place of the files
    /// `replaced` names, all of the partition spec `spec_id`, and removes the deletion vectors and position delete
    /// files that name only one of them. The result is None when one of `replaced` is no longer live, or another writer
    /// added a position delete that may name one since `read`: rewriting it would lose that delete.
    fn replace(
        &self,
        snapshot_id: i64,
        read: &Snapshot,
        spec_id: i32,
        replaced: &HashSet<&str>,
        files: &[DataFileEntry],
    ) -> Result<Option<Snapshot>, String> {
        let Some(parent) = self.metadata.current_snapshot() else {
            return Ok(None);
        };
        let mut held = self.objects.memory.grant();
        let list = manifest::read_manifest_list(&self.get(&parent.manifest_list, &mut held)?)?;
        // The files' own spec: another writer may have changed the table's default since `read`.
        let added = match files {
            [] => None,
            _ => Some(self.manifest(self.spec_by_id(spec_id)?, snapshot_id, files)?),
        };
        let (mut manifests, mut written): (Vec<_>, Vec<_>) = added.into_iter().unzip();
        let (mut found, mut removed) = (0, Vec::new());
        let contents = (self.files()).get_each(list.iter().map(|m| m.manifest_path.as_str()), &mut held)?;
        for (m, bytes) in list.into_iter().zip(contents) {
            let entries = manifest::read_manifest(&bytes, &m)?;
            let names = |e: &DataFileEntry| match e.content {
                FileContent::Data => replaced.contains(e.file_path.as_str()),
                // Deletes that name only a rewritten file are deleted with it.
                _ => (e.referenced_data_file.as_deref()).is_some_and(|f| replaced.contains(f)),
            };
            for e in entries.iter().filter(|e| e.status != Status::Deleted) {
                let newer = e.sequence_number.is_some_and(|s| s > read.sequence_number);
                if e.content == FileContent::PositionDeletes
                    && newer
                    && (e.referenced_data_file.as_deref()).is_none_or(|f| replaced.contains(f))
                {
                    return Ok(None);
                }
                found += usize::from(e.content == FileContent::Data && replaced.contains(e.file_path.as_str()));
            }
            if !entries.iter().any(|e| e.status != Status::Deleted && names(e)) {
                manifests.push(m);
                continue;
            }
            let spec = self.spec_by_id(m.partition_spec_id)?;
            let rewritten: Vec<DataFileEntry> = manifest::merge(entries, snapshot_id)
                .into_iter()
                .map(|mut e| {
                    if names(&e) {
                        (e.status, e.snapshot_id) = (Status::Deleted, Some(snapshot_id));
                        removed.push(e.clone().without_stats());
                    }
                    e
                })
                .collect();
            let (listed, file) = self.manifest(spec, snapshot_id, &rewritten)?;
            held.take_more(file.1.content_length())?;
            manifests.push(listed);
            written.push(file);
        }
        if found != replaced.len() {
            return Ok(None);
        }
        self.put_each(&written)?;
        let summary = self.summary("replace", self.spec_by_id(spec_id)?, files, &removed)?;
        self.snapshot_of(snapshot_id, manifests, summary).map(Some)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Array, ArrayRef, Int64Array, StringArray};
    use arrow_schema::DataType as Arrow;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use roaring::RoaringTreemap;

    use super::super::tests::{
        Fake, Fault, ROUND_TRIP, committer, compaction, config, counted, live_files, serve, sketched, slowed, st,
    };
    use super::*;
    use crate::core::column::DataType;
    use crate::io::files::Committer;
    use crate::io::files::{DataFile, Partition};
    use crate::io::iceberg::metadata::Literal;
    use crate::io::iceberg::read::{DELETED_FILE_PATH, DELETED_POS};
    use crate::io::iceberg::table::IcebergCommitter;
    use crate::io::objects;
    use crate::io::table::Maintain;
    use crate::io::writers::WriterId;
    use crate::sync::Mutex;

    pub(in crate::io::iceberg::table) fn put(store: &InMemory, key: &str, bytes: Vec<u8>) {
        let runtime = objects::runtime().unwrap();
        (runtime.block_on(store.put(&key.into(), PutPayload::from(bytes)))).unwrap();
    }

    pub(in crate::io::iceberg::table) fn parquet(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        bytes
    }

    /// A data file of host `host` holding rows of `ids`, put in `store` and committed in a snapshot of its own.
    fn commit_rows(committer: &mut IcebergCommitter, store: &InMemory, host: &str, ids: &[i64]) -> String {
        let file = file_of(committer, store, host, ids);
        committer.commit(std::slice::from_ref(&file)).unwrap();
        committer.fit.location.at(&file.path)
    }

    /// A data file of `ids` in partition `host`, written to `store`.
    fn file_of(committer: &IcebergCommitter, store: &InMemory, host: &str, ids: &[i64]) -> DataFile {
        let (schema, _) = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema).unwrap();
        let columns: Vec<ArrayRef> = (schema.fields().iter())
            .map(|f| match f.name().as_str() {
                "id" => Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
                "host" => Arc::new(StringArray::from(vec![host; ids.len()])),
                "other" => Arc::new(Int64Array::from(ids.to_vec())),
                _ => Arc::new(StringArray::from(vec!["e"; ids.len()])),
            })
            .collect();
        let bytes = parquet(&RecordBatch::try_new(schema, columns).unwrap());
        let partition = Partition {
            table: None,
            part: 0,
            path: vec![format!("host={host}")],
            values: vec![("host".into(), host.into())],
        };
        let path = committer.file_path(&partition, &crate::io::writers::file_id());
        let file = DataFile {
            path: path.clone(),
            partition,
            size_bytes: bytes.len() as u64,
            record_count: ids.len() as u64,
            metadata: None,
            sketches: Vec::new(),
            sort_order: Some(committer.fit.order.clone()).filter(|order| order.applied().is_some()),
        };
        put(store, &path, bytes);
        file
    }

    #[test]
    fn a_compaction_lands_on_its_first_try_after_another_writer_committed_during_the_rewrite() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "a", &[2]);
        let mut maintainer = committer.maintainer();
        let mut fit = maintainer.read().unwrap();
        commit_rows(&mut committer, &store, "b", &[3]);

        assert_eq!(maintainer.compact(&mut fit, Maintenance::Daily), Ok(1));
        // Each try writes a manifest list, and only the list of a try that lands belongs to a snapshot.
        let listed = futures_util::TryStreamExt::try_collect::<Vec<_>>(store.list(None));
        let written = objects::runtime().unwrap().block_on(listed).unwrap();
        let lists = written
            .iter()
            .filter(|o| o.location.filename().is_some_and(|n| n.starts_with("snap-")));
        assert_eq!(lists.count(), fit.metadata.snapshots.len());
    }

    #[test]
    fn a_compaction_reads_and_writes_the_tables_manifests_side_by_side_to_commit() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        // More manifests than are read or written at once, each with a file to replace.
        let files: Vec<_> = (0..40)
            .map(|id| commit_rows(&mut committer, &store, "a", &[id]))
            .collect();
        let read = committer.fit.metadata.current_snapshot().unwrap().clone();
        slowed(&mut committer, &store);
        let started = Instant::now();
        let replaced = files.iter().map(String::as_str).collect();
        let snapshot = (committer.fit).replace(snapshot_id(), &read, committer.fit.spec.spec_id, &replaced, &[]);
        assert!(started.elapsed() < ROUND_TRIP * 40, "{:?}", started.elapsed());

        let mut held = committer.fit.objects.memory.grant();
        let list = (committer.fit.files())
            .manifests(&snapshot.unwrap().unwrap(), &mut held)
            .unwrap();
        assert_eq!(
            list.len(),
            40,
            "manifests are not merged below the table's minimum count"
        );
        assert!(list.iter().all(|m| m.deleted_files_count == Some(1)));
    }

    #[test]
    fn a_compaction_other_writers_keep_beating_logs_how_often_they_did() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "a", &[2]);
        committer.fit.objects.stall_after = std::time::Duration::from_secs(1);
        fake.lock().faults = vec![Fault::Refused; 10_000];

        let memory = crate::memory_bank::ample();
        let said = crate::logs::said(|| committer.maintainer().maintain(Maintenance::Daily, &memory));

        let refused = 10_000 - fake.lock().faults.len();
        assert!(refused > 1, "{refused}");
        let error =
            format!("commit did not land within 1s: other writer commits interrupted the write {refused} times");
        let told = |fields: &[(String, String)]| fields.contains(&("error".to_string(), error.clone()));
        assert!(
            (said.iter()).any(|(_, _, name, fields)| name == "files_not_compacted" && told(fields)),
            "{said:?}"
        );
    }

    #[test]
    fn a_compaction_writes_nothing_when_a_file_it_replaces_is_gone() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let file = commit_rows(&mut committer, &store, "a", &[1]);
        let read = committer.fit.metadata.current_snapshot().unwrap().clone();
        let added = live_files(&committer);
        let objects = || {
            let listed = futures_util::TryStreamExt::try_collect::<Vec<_>>(store.list(None));
            objects::runtime().unwrap().block_on(listed).unwrap().len()
        };
        let before = objects();
        let replaced = HashSet::from([file.as_str(), "gone"]);
        let snapshot = (committer.fit).replace(snapshot_id(), &read, committer.fit.spec.spec_id, &replaced, &added);
        assert_eq!(snapshot, Ok(None));
        assert_eq!(objects(), before);
    }

    /// Commits `deletes`, each with its bytes put at its key, in a snapshot of their own.
    pub(in crate::io::iceberg::table) fn commit_deletes(
        committer: &mut IcebergCommitter,
        store: &InMemory,
        deletes: Vec<(DataFileEntry, Vec<u8>)>,
    ) {
        let id = snapshot_id();
        let mut entries = Vec::new();
        for (mut entry, bytes) in deletes {
            let key = committer.fit.location.key_of(&entry.file_path).unwrap();
            put(store, key.as_ref(), bytes);
            entry.snapshot_id = Some(id);
            entries.push(entry);
        }
        let parent = committer.fit.metadata.current_snapshot().unwrap().clone();
        let mut manifests = vec![committer.fit.put_manifest(&committer.fit.spec, id, &entries).unwrap()];
        manifests.extend(committer.fit.carried(&parent, id).unwrap());
        let snapshot = committer.fit.snapshot_of(id, manifests, BTreeMap::new()).unwrap();
        (committer.fit)
            .commit_snapshot(&mut committer.catalog, "d", &committer.config, snapshot, None)
            .unwrap();
    }

    fn host(host: &str) -> Vec<Option<Literal>> {
        vec![Some(Literal::String(host.into()))]
    }

    /// A delete file of `content` in `partition`, of `bytes` bytes, named `name` under the table's data.
    fn delete(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        content: FileContent,
        name: &str,
        records: i64,
        bytes: usize,
    ) -> DataFileEntry {
        let uri = committer.fit.location.at(&committer.fit.data.key(name));
        let mut entry = DataFileEntry::added(0, uri, partition, records, bytes as i64, Default::default());
        entry.content = content;
        entry
    }

    /// An equality delete of the rows of `partition` whose id is one of `ids`.
    pub(in crate::io::iceberg::table) fn equality_delete(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        ids: &[i64],
    ) -> (DataFileEntry, Vec<u8>) {
        let id_field = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema)
            .unwrap()
            .0
            .field_with_name("id")
            .unwrap()
            .clone();
        let field_id: i32 = id_field.metadata()[PARQUET_FIELD_ID_META_KEY].parse().unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![id_field]));
        let bytes = parquet(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap());
        let name = format!("{}-eq.parquet", objects::object_id());
        let records = ids.len() as i64;
        let mut entry = delete(
            committer,
            partition,
            FileContent::EqualityDeletes,
            &name,
            records,
            bytes.len(),
        );
        entry.equality_ids = vec![field_id];
        (entry, bytes)
    }

    /// A deletion vector of `positions` of the data file `file` of `partition`, its blob after 8 bytes of a Puffin
    /// file's own.
    pub(in crate::io::iceberg::table) fn deletion_vector(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        file: &str,
        positions: &[u64],
    ) -> (DataFileEntry, Vec<u8>) {
        let mut vector = 1681511377u32.to_le_bytes().to_vec();
        RoaringTreemap::from_iter(positions.iter().copied())
            .serialize_into(&mut vector)
            .unwrap();
        let mut puffin = b"PFA1....".to_vec();
        puffin.extend((vector.len() as u32).to_be_bytes());
        puffin.extend(&vector);
        puffin.extend([0; 4]);
        let name = format!("{}-dv.puffin", objects::object_id());
        let mut entry = delete(
            committer,
            partition,
            FileContent::PositionDeletes,
            &name,
            positions.len() as i64,
            puffin.len(),
        );
        (entry.referenced_data_file, entry.content_offset) = (Some(file.to_string()), Some(8));
        entry.content_size_in_bytes = Some(vector.len() as i64 + 8);
        (entry, puffin)
    }

    /// A position delete file of `partition` that deletes each position of each data file `deleted` names. Its entry
    /// has the lowest and highest of their paths, and names no data file, as Trino writes it.
    pub(in crate::io::iceberg::table) fn position_delete(
        committer: &IcebergCommitter,
        partition: Vec<Option<Literal>>,
        deleted: &[(&str, i64)],
    ) -> (DataFileEntry, Vec<u8>) {
        let id = |name: &str, id: i32| {
            let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
            let ty = if name == "pos" { Arrow::Int64 } else { Arrow::Utf8 };
            Field::new(name, ty, false).with_metadata(id)
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            id("file_path", DELETED_FILE_PATH),
            id("pos", DELETED_POS),
        ]));
        let paths: ArrayRef = Arc::new(StringArray::from_iter_values(deleted.iter().map(|(path, _)| *path)));
        let positions: ArrayRef = Arc::new(Int64Array::from_iter_values(deleted.iter().map(|(_, pos)| *pos)));
        let bytes = parquet(&RecordBatch::try_new(schema, vec![paths, positions]).unwrap());
        let name = format!("{}-deletes.parquet", objects::object_id());
        let records = deleted.len() as i64;
        let entry = delete(
            committer,
            partition,
            FileContent::PositionDeletes,
            &name,
            records,
            bytes.len(),
        );
        let paths = || deleted.iter().map(|(path, _)| *path);
        let entry = match paths().min().zip(paths().max()) {
            Some((lowest, highest)) => entry.bounded(DELETED_FILE_PATH, lowest.into(), highest.into()),
            None => entry,
        };
        (entry, bytes)
    }

    /// The rows of the data file at `uri`: each column's values, by name.
    fn rows(committer: &IcebergCommitter, store: &InMemory, uri: &str) -> BTreeMap<String, Vec<Option<i64>>> {
        let key = committer.fit.location.key_of(uri).unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap();
        let mut rows: BTreeMap<String, Vec<Option<i64>>> = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                if let Some(longs) = column.as_primitive_opt::<Int64Type>() {
                    rows.entry(field.name().clone()).or_default().extend(longs.iter());
                }
            }
        }
        rows
    }

    fn data_of<'a>(live: &'a [DataFileEntry], host: &str) -> Vec<&'a DataFileEntry> {
        let partition = self::host(host);
        live.iter()
            .filter(|e| e.content == FileContent::Data && e.partition == partition)
            .collect()
    }

    #[test]
    fn a_compaction_snapshot_carries_the_tables_counts_past_the_expiry_of_the_commits_that_counted() {
        for counting in [true, false] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
            let store = Arc::new(InMemory::new());
            let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
            let id = committer.fit.schema.fields.iter().find(|f| f.name == "id").unwrap().id;
            for (row, values) in [(1, 0..10), (2, 10..20)] {
                let file = sketched(file_of(&committer, &store, "a", &[row]), id, values);
                committer.commit(&[file]).unwrap();
            }
            assert_eq!(counted(&fake, id).as_deref(), Some("20"));
            // Both commits are past the five days a table keeps by default.
            for s in &mut fake.lock().table.as_mut().unwrap().snapshots {
                s.timestamp_ms -= 6 * 24 * 60 * 60 * 1000;
            }
            committer.config.count_distinct_values = counting;

            assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
            (committer.maintainer()).maintain(Maintenance::Hourly, &crate::memory_bank::ample());

            assert_eq!(fake.lock().table.as_ref().unwrap().snapshots.len(), 1);
            assert_eq!(live_files(&committer).len(), 1, "the two files were rewritten as one");
            assert_eq!(counted(&fake, id).as_deref(), counting.then_some("20"));
        }
    }

    /// Maintenance has memory of its own, so a destination whose own is all taken still has its table compacted.
    #[test]
    fn maintenance_compacts_while_the_destination_has_no_memory_free() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "a", &[2]);
        let mut maintainer = committer.maintainer();
        maintainer.objects.memory = crate::memory_bank::MemoryBank::new(0).open(0);
        let fit = maintainer.read().unwrap();
        assert!(
            fit.sweep(std::time::SystemTime::UNIX_EPOCH).is_err(),
            "the destination has no memory for a read"
        );

        let memory = crate::memory_bank::ample();
        maintainer.maintain(Maintenance::Daily, &memory);

        committer.reload().unwrap();
        assert_eq!(live_files(&committer).len(), 1, "the two files were rewritten as one");
        assert_eq!(memory.held(), 0, "a run gives back all it held");
    }

    #[test]
    fn a_column_added_after_a_file_was_written_takes_its_initial_default_in_the_rewritten_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "a", &[2]);
        // Another writer adds `env` and the struct `ctx` after both files were written.
        let added = serde_json::json!([
            {"id": 100, "name": "env", "required": false, "type": "string", "initial-default": "prod"},
            {"id": 101, "name": "ctx", "required": false, "initial-default": {}, "type": {"type": "struct", "fields": [
                {"id": 102, "name": "zone", "required": false, "type": "string", "initial-default": "z1"},
                {"id": 103, "name": "rack", "required": false, "type": "string"}
            ]}}
        ]);
        let added: Vec<crate::io::iceberg::metadata::NestedField> = serde_json::from_value(added).unwrap();
        let mut held = fake.lock();
        let metadata = held.table.as_mut().unwrap();
        let current = metadata.current_schema_id;
        let schema = metadata.schemas.iter_mut().find(|s| s.schema_id == current).unwrap();
        schema.fields.extend(added);
        drop(held);

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        let live = live_files(&committer);
        let key = committer
            .fit
            .location
            .key_of(&data_of(&live, "a")[0].file_path)
            .unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let batch = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let strings = |column: &ArrayRef| -> Vec<Option<String>> {
            column
                .as_string::<i32>()
                .iter()
                .map(|s| s.map(str::to_string))
                .collect()
        };
        let prod = Some("prod".to_string());
        assert_eq!(strings(batch.column_by_name("env").unwrap()), [prod.clone(), prod]);
        let ctx = batch.column_by_name("ctx").unwrap().as_struct();
        assert_eq!(ctx.null_count(), 0, "`ctx` reads as `{{}}`, not null");
        let z1 = Some("z1".to_string());
        assert_eq!(strings(ctx.column_by_name("zone").unwrap()), [z1.clone(), z1]);
        assert_eq!(strings(ctx.column_by_name("rack").unwrap()), [None, None]);
    }

    #[test]
    fn a_field_added_to_a_struct_in_a_list_takes_its_initial_default_in_the_rewritten_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let item = DataType::Struct([("zone".into(), DataType::Str)].into(), false);
        let record = st(&[
            ("id", DataType::I64),
            ("host", DataType::Str),
            ("items", DataType::Array(Box::new(item))),
        ]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let (schema, _) = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema).unwrap();
        for id in [1, 2] {
            let columns: Vec<ArrayRef> = (schema.fields().iter())
                .map(|f| match f.data_type() {
                    Arrow::List(element) => {
                        let Arrow::Struct(fields) = element.data_type() else {
                            unreachable!("items holds structs")
                        };
                        let zones: ArrayRef = Arc::new(StringArray::from(vec!["z1"]));
                        let values = arrow_array::StructArray::new(fields.clone(), vec![zones], None);
                        let offsets = arrow_buffer::OffsetBuffer::from_lengths([1]);
                        Arc::new(arrow_array::ListArray::new(
                            element.clone(),
                            offsets,
                            Arc::new(values),
                            None,
                        )) as ArrayRef
                    }
                    Arrow::Int64 => Arc::new(Int64Array::from(vec![id])),
                    _ => Arc::new(StringArray::from(vec!["a"])),
                })
                .collect();
            let bytes = parquet(&RecordBatch::try_new(schema.clone(), columns).unwrap());
            let partition = Partition {
                table: None,
                part: 0,
                path: vec!["host=a".into()],
                values: vec![("host".into(), "a".into())],
            };
            let path = committer.file_path(&partition, &crate::io::writers::file_id());
            let file = DataFile {
                path: path.clone(),
                partition,
                size_bytes: bytes.len() as u64,
                record_count: 1,
                metadata: None,
                sketches: Vec::new(),
                sort_order: None,
            };
            put(&store, &path, bytes);
            committer.commit(&[file]).unwrap();
        }
        // Another writer adds `rack`, with an initial default, to the structs `items` holds.
        let rack: crate::io::iceberg::metadata::NestedField = serde_json::from_value(serde_json::json!(
            {"id": 200, "name": "rack", "required": false, "type": "string", "initial-default": "r1"}
        ))
        .unwrap();
        let mut held = fake.lock();
        let metadata = held.table.as_mut().unwrap();
        let current = metadata.current_schema_id;
        let schema = metadata.schemas.iter_mut().find(|s| s.schema_id == current).unwrap();
        let items = schema.fields.iter_mut().find(|f| f.name == "items").unwrap();
        let crate::io::iceberg::metadata::Type::List(list) = &mut items.field_type else {
            unreachable!("items is a list")
        };
        let crate::io::iceberg::metadata::Type::Struct(element) = list.element.as_mut() else {
            unreachable!("items holds structs")
        };
        element.fields.push(rack);
        drop(held);

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        let live = live_files(&committer);
        let key = committer
            .fit
            .location
            .key_of(&data_of(&live, "a")[0].file_path)
            .unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let batch = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let items = batch.column_by_name("items").unwrap().as_list::<i32>();
        let racks: Vec<Option<&str>> = items
            .values()
            .as_struct()
            .column_by_name("rack")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .collect();
        assert_eq!(racks, [Some("r1"), Some("r1")]);
    }

    #[test]
    fn a_group_whose_rows_are_all_deleted_is_replaced_by_no_file() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        commit_rows(&mut committer, &store, "a", &[1, 2]);
        commit_rows(&mut committer, &store, "a", &[3]);
        let delete = equality_delete(&committer, host("a"), &[1, 2, 3]);
        commit_deletes(&mut committer, &store, vec![delete]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        assert!(data_of(&live_files(&committer), "a").is_empty());
        let summary = &committer.fit.metadata.current_snapshot().unwrap().summary;
        assert_eq!(summary.get("added-data-files"), None);
        assert_eq!(summary.get("deleted-data-files").map(String::as_str), Some("2"));
        let runtime = objects::runtime().unwrap();
        let listed = runtime.block_on(futures_util::StreamExt::collect::<Vec<_>>(
            object_store::ObjectStore::list(store.as_ref(), None),
        ));
        let keys: Vec<String> = listed.into_iter().map(|m| m.unwrap().location.to_string()).collect();
        let live = live_files(&committer);
        let parquet = keys
            .iter()
            .filter(|k| k.ends_with(".parquet") && !k.ends_with("-eq.parquet"));
        assert_eq!(
            parquet.count(),
            2,
            "storage holds {keys:?}; expected only the two files compaction replaced, which stay for expiry to remove"
        );
        assert!(live.iter().all(|e| e.content != FileContent::Data));
    }

    #[test]
    fn a_rewritten_file_s_row_groups_end_where_the_table_says() {
        let host = "a".repeat(200);
        let ids: Vec<i64> = (0..1000).collect();
        // Each file's rows are over 200,000 bytes uncompressed, and under 50,000 with the host in a dictionary.
        for (tracked, groups) in [("false", 1), ("true", 2)] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
            let store = Arc::new(InMemory::new());
            let config = config(&url, &["host"]);
            drop(committer(&url, &config, &record, &store));
            fake.lock().table.as_mut().unwrap().properties.extend([
                ("write.parquet.row-group-size-bytes".to_string(), "50000".to_string()),
                (
                    "write.parquet.row-group-size-track-uncompressed".to_string(),
                    tracked.to_string(),
                ),
            ]);
            let mut committer = committer(&url, &config, &record, &store);
            commit_rows(&mut committer, &store, &host, &ids);
            commit_rows(&mut committer, &store, &host, &ids);

            assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

            let live = live_files(&committer);
            let key = (committer.fit.location)
                .key_of(&data_of(&live, &host)[0].file_path)
                .unwrap();
            let runtime = objects::runtime().unwrap();
            let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
            let footer = parquet::file::metadata::ParquetMetaDataReader::new()
                .parse_and_finish(&bytes)
                .unwrap();
            assert_eq!(footer.num_row_groups(), groups, "counted uncompressed: {tracked}");
        }
    }

    #[test]
    fn an_equality_delete_written_before_its_column_was_widened_still_deletes_its_rows() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        commit_rows(&mut committer, &store, "a", &[1, 2]);
        commit_rows(&mut committer, &store, "a", &[3]);
        // The delete file holds `id` as the 32-bit integer it was before the table widened it.
        let (mut entry, bytes) = equality_delete(&committer, host("a"), &[2]);
        let read = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let field = read.schema().field(0).clone().with_data_type(Arrow::Int32);
        let ints = arrow_array::Int32Array::from(vec![2]);
        let bytes =
            parquet(&RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![Arc::new(ints)]).unwrap());
        entry.file_size_in_bytes = bytes.len() as i64;
        commit_deletes(&mut committer, &store, vec![(entry, bytes)]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        let live = live_files(&committer);
        let a = data_of(&live, "a");
        let rows = rows(&committer, &store, &a[0].file_path);
        let mut ids: Vec<_> = rows["id"].iter().map(|id| id.unwrap()).collect();
        ids.sort();
        assert_eq!(ids, [1, 3]);
    }

    #[test]
    fn a_partition_s_small_files_are_rewritten_without_their_deleted_rows_keeping_their_lineage() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        drop(committer(&url, &config, &record, &store));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.format_version = 3;
            table.next_row_id = Some(100);
            (table.properties).insert("write.summary.partition-limit".to_string(), "1".to_string());
        }
        let mut committer = committer(&url, &config, &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1, 2, 3]);
        commit_rows(&mut committer, &store, "b", &[6]);
        // Older than the file holding 4, so its row stays.
        let older = equality_delete(&committer, host("a"), &[4]);
        commit_deletes(&mut committer, &store, vec![older]);
        let second = commit_rows(&mut committer, &store, "a", &[4, 5]);
        let dv = deletion_vector(&committer, host("a"), &first, &[1]);
        let vector_size = dv.0.content_size_in_bytes.unwrap();
        let newer = equality_delete(&committer, host("a"), &[5]);
        commit_deletes(&mut committer, &store, vec![dv, newer]);
        let read = committer.fit.metadata.current_snapshot().unwrap().sequence_number;
        for (key, count) in [("total-position-deletes", "1"), ("total-equality-deletes", "2")] {
            let mut fake = fake.lock();
            let snapshot = fake.table.as_mut().unwrap().snapshots.last_mut().unwrap();
            snapshot.summary.insert(key.to_string(), count.to_string());
        }
        let live = live_files(&committer);
        let lineage = |uri: &str| {
            let file = live.iter().find(|e| e.file_path == uri).unwrap();
            (file.first_row_id.unwrap(), file.sequence_number.unwrap())
        };
        let ((first_row, first_seq), (second_row, second_seq)) = (lineage(&first), lineage(&second));
        let rewritten = data_of(&live, "a");
        let removed_size = rewritten.iter().map(|e| e.file_size_in_bytes).sum::<i64>() + vector_size;

        assert_eq!(
            compaction(&mut committer, Maintenance::Hourly),
            Ok(0),
            "two small files do not add up to the target"
        );
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        let live = live_files(&committer);
        let a = data_of(&live, "a");
        assert_eq!(a.len(), 1, "host a's files are one");
        assert_eq!(data_of(&live, "b").len(), 1, "host b's one file is left as it is");
        assert_eq!(
            a[0].sequence_number,
            Some(read),
            "the file takes the sequence number of the snapshot it read"
        );
        let deletes: Vec<_> = live.iter().filter(|e| e.content != FileContent::Data).collect();
        assert_eq!(
            deletes.len(),
            2,
            "the deletion vector goes with its file, the equality deletes stay"
        );
        assert!(deletes.iter().all(|e| e.content == FileContent::EqualityDeletes));
        let rows = rows(&committer, &store, &a[0].file_path);
        let mut kept: Vec<_> = (rows["id"]
            .iter()
            .zip(&rows["_row_id"])
            .zip(&rows["_last_updated_sequence_number"]))
        .map(|((id, row), seq)| (id.unwrap(), row.unwrap(), seq.unwrap()))
        .collect();
        kept.sort();
        let expected = [
            (1, first_row, first_seq),
            (3, first_row + 2, first_seq),
            (4, second_row, second_seq),
        ];
        assert_eq!(
            kept, expected,
            "each row kept has its id, row id and last updated sequence number"
        );
        let summary = &committer.fit.metadata.current_snapshot().unwrap().summary;
        assert_eq!(summary["operation"], "replace");
        assert_eq!(summary["deleted-data-files"], "2");
        assert_eq!(summary["removed-delete-files"], "1");
        assert_eq!(summary["changed-partition-count"], "1");
        assert_eq!(
            summary["total-position-deletes"], "0",
            "the vector's one position is gone"
        );
        assert_eq!(summary["total-equality-deletes"], "2");
        assert_eq!(
            summary["partitions.host=a"],
            format!(
                "added-data-files=1,deleted-data-files=2,removed-delete-files=1,added-records=3,deleted-records=5,\
                 removed-position-deletes=1,added-files-size={},removed-files-size={removed_size}",
                a[0].file_size_in_bytes
            )
        );
    }

    #[test]
    fn files_in_the_tables_sort_order_are_merged_in_it_and_the_others_are_sorted_first() {
        use super::super::super::sort::tests::{declare, field};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        // Written before the table had a sort order.
        commit_rows(&mut committer, &store, "a", &[9, 2]);
        commit_rows(&mut committer, &store, "a", &[8, 1]);
        let order = |id| {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let column = table.schemas[0].fields.iter().find(|f| f.name == "id").unwrap().id;
            declare(table, id, vec![field(column, "identity")]);
        };
        order(1);
        committer.reopen().unwrap();
        commit_rows(&mut committer, &store, "a", &[3, 6, 10]);
        let second = commit_rows(&mut committer, &store, "a", &[4, 5, 11]);
        let dv = equality_delete(&committer, host("a"), &[5]);
        commit_deletes(&mut committer, &store, vec![dv]);
        // Another partition's one sorted file waits for a second.
        commit_rows(&mut committer, &store, "b", &[7]);

        let files = |committer: &IcebergCommitter, of: &str| {
            let live = live_files(committer);
            let mut files: Vec<_> = (data_of(&live, of).iter())
                .map(|e| {
                    let ids = rows(committer, &store, &e.file_path)["id"].clone();
                    (e.sort_order_id, ids)
                })
                .collect();
            files.sort();
            files
        };
        let some = |ids: &[i64]| ids.iter().copied().map(Some).collect::<Vec<_>>();
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(2));
        assert_eq!(
            files(&committer, "a"),
            [(Some(1), some(&[1, 2, 8, 9])), (Some(1), some(&[3, 4, 6, 10, 11]))]
        );
        assert_eq!(files(&committer, "b"), [(Some(1), some(&[7]))]);
        assert!(live_files(&committer).iter().all(|e| e.file_path != second));

        // Files of an order the table no longer uses are sorted again, and merged with the others on the next run.
        order(2);
        committer.reopen().unwrap();
        commit_rows(&mut committer, &store, "a", &[12]);
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(2));
        let all = [1, 2, 3, 4, 6, 8, 9, 10, 11, 12];
        assert_eq!(
            files(&committer, "a"),
            [(Some(2), some(&all[..9])), (Some(2), some(&[12]))]
        );
        // Host b's one file was sorted with them: it was in the old order.
        assert_eq!(files(&committer, "b"), [(Some(2), some(&[7]))]);
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        assert_eq!(files(&committer, "a"), [(Some(2), some(&all))]);
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(0));
    }

    /// A partition's one small file is sorted into several files, each row keeping its row id, and those are merged. A
    /// full-size file is left as it is, and so is a small one of a table with no sort order.
    #[test]
    fn one_small_file_in_no_order_is_sorted_and_a_full_size_one_is_left_as_it_is() {
        use super::super::super::sort::tests::{declare, field};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        drop(committer(&url, &config, &record, &store));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.format_version = 3;
            table.next_row_id = Some(100);
            for (name, bytes) in [
                ("write.target-file-size-bytes", 2 << 20),
                ("write.parquet.row-group-size-bytes", 1 << 20),
            ] {
                table.properties.insert(name.to_string(), bytes.to_string());
            }
        }
        let mut committer = committer(&url, &config, &record, &store);
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut ids = |rows: usize| (0..rows).map(|_| rng.next_u64() as i64).collect::<Vec<i64>>();
        commit_rows(&mut committer, &store, "a", &ids(100_000));
        let full = commit_rows(&mut committer, &store, "b", &ids(300_000));
        // The ids and row ids of a host's files, by id.
        let lineage = |committer: &IcebergCommitter, of: &str| {
            let live = live_files(committer);
            let mut found = Vec::new();
            for file in data_of(&live, of) {
                let rows = rows(committer, &store, &file.file_path);
                if file.sort_order_id.is_some() {
                    assert!(rows["id"].is_sorted(), "{} is in no order", file.file_path);
                }
                let first = file.first_row_id.unwrap();
                let row_ids: Vec<_> = match rows.get("_row_id") {
                    Some(row_ids) => row_ids.iter().map(|id| id.unwrap()).collect(),
                    None => (first..).take(rows["id"].len()).collect(),
                };
                found.extend(rows["id"].iter().copied().zip(row_ids));
            }
            found.sort();
            found
        };
        let marks = |committer: &IcebergCommitter, of: &str| -> Vec<Option<i32>> {
            let live = live_files(committer);
            data_of(&live, of).iter().map(|e| e.sort_order_id).collect()
        };
        let before = lineage(&committer, "a");
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(0), "in no order");

        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let column = table.schemas[0].fields.iter().find(|f| f.name == "id").unwrap().id;
            declare(table, 1, vec![field(column, "identity")]);
        }
        committer.reopen().unwrap();
        assert_eq!(compaction(&mut committer, Maintenance::Hourly), Ok(0), "not due yet");
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        let sorted = marks(&committer, "a");
        assert!(
            sorted.len() > 1 && sorted.iter().all(|mark| *mark == Some(1)),
            "{sorted:?}"
        );
        assert_eq!(lineage(&committer, "a"), before);

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        assert_eq!(marks(&committer, "a"), [Some(1)]);
        assert_eq!(lineage(&committer, "a"), before);
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(0), "sorted once");
        assert_eq!(marks(&committer, "b"), [None]);
        assert!(live_files(&committer).iter().any(|e| e.file_path == full));

        // Once it is rewritten for its deleted rows, it is in the sort order too.
        let deleted: Vec<u64> = (0..20_000).collect();
        let vector = deletion_vector(&committer, host("b"), &full, &deleted);
        commit_deletes(&mut committer, &store, vec![vector]);
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        assert!(marks(&committer, "b").iter().all(|mark| *mark == Some(1)));
        assert_eq!(lineage(&committer, "b").len(), 280_000);
    }

    #[test]
    fn each_worker_merges_its_own_files_and_names_the_merged_file_for_itself() {
        // With both properties, each new file's name starts with a hash.
        let hashed = [("enabled", "true"), ("partitioned-paths", "false")];
        for properties in [&[][..], &hashed] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
            let store = Arc::new(InMemory::new());
            let open = || committer(&url, &config(&url, &["host"]), &record, &store);
            drop(open());
            let properties = properties.iter();
            (fake.lock().table.as_mut().unwrap().properties)
                .extend(properties.map(|(name, value)| (format!("write.object-storage.{name}"), value.to_string())));
            let (mut one, mut other) = (open(), open());
            other.writer = crate::io::writers::tests::lowest_writer();
            for id in 0..2 {
                for committer in [&mut one, &mut other] {
                    committer.reload().unwrap();
                    commit_rows(committer, &store, "a", &[id]);
                }
            }
            for (committer, files) in [(&mut one, 3), (&mut other, 2)] {
                assert_eq!(compaction(committer, Maintenance::Daily), Ok(1));
                let live = live_files(committer);
                let live = data_of(&live, "a");
                assert_eq!(live.len(), files);
                assert_eq!(
                    live.iter()
                        .filter(|file| crate::io::writers::tests::named_by(&committer.writer, &file.file_path))
                        .count(),
                    1
                );
            }
        }
    }

    #[test]
    fn of_workers_that_read_the_sort_ranges_at_once_only_those_with_other_values_add_to_the_first_ones_day() {
        use super::super::super::sort::tests::{declare, field};
        use crate::io::sort::curve::tests::{day_of_numbers, rows_described};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("a", DataType::I64), ("b", DataType::I64)]);
        let mut committer = committer(&url, &config(&url, &[]), &record, &Arc::new(InMemory::new()));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let columns: Vec<_> = table.schemas[0]
                .fields
                .iter()
                .map(|f| field(f.id, "identity"))
                .collect();
            declare(table, 1, columns);
        }
        committer.reopen().unwrap();
        // Two workers with like files, and one with other values.
        let workers = [0, 0, 1_000_000].map(|from| {
            let mut maintainer = committer.maintainer();
            maintainer.day = day_of_numbers(&committer.fit.order, from);
            let fit = maintainer.read().unwrap();
            (maintainer, fit)
        });
        for (mut maintainer, mut fit) in workers {
            maintainer.set_ranges(&mut fit, Maintenance::Daily).unwrap();
            assert!(
                maintainer.day.is_empty(),
                "a day that is not added is not kept for the next"
            );
        }
        let fake = fake.lock();
        assert_eq!(
            rows_described(&fake.table.as_ref().unwrap().properties[curve::PROPERTY]),
            10_000
        );
    }

    #[test]
    fn a_sorted_file_cluster_is_merged_again_once_as_much_new_data_arrives() {
        use super::super::super::sort::tests::{declare, field};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let ids = |from: i64| (0..4000).map(|i| from + 8 * i).collect::<Vec<_>>();
        let first = commit_rows(&mut committer, &store, "a", &ids(0));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let column = table.schemas[0].fields.iter().find(|f| f.name == "id").unwrap().id;
            declare(table, 1, vec![field(column, "identity")]);
            // Every file is full-size.
            let live = live_files(&committer);
            let size = data_of(&live, "a")[0].file_size_in_bytes;
            (table.properties).insert("write.target-file-size-bytes".to_string(), size.to_string());
        }
        committer.reopen().unwrap();
        // Each hour a file arrives. A cluster of two waits until two more have.
        let mut clusters = Vec::new();
        for hour in 1..6 {
            commit_rows(&mut committer, &store, "a", &ids(hour));
            compaction(&mut committer, Maintenance::Hourly).unwrap();
            let live = live_files(&committer);
            let sorted = data_of(&live, "a").into_iter().filter(|e| e.file_path != first);
            // After the worker's id, one merge's files have names that start with the same id.
            let named = sorted.map(|e| {
                let name = e.file_path.rsplit('/').next().unwrap();
                let (_, name) = WriterId::split(name).unwrap();
                &name[..crate::io::writers::FILE_ID_CHARS]
            });
            clusters.push(named.collect::<BTreeSet<_>>().len());
            for file in data_of(&live, "a").iter().filter(|e| e.sort_order_id.is_some()) {
                assert!(rows(&committer, &store, &file.file_path)["id"].is_sorted());
            }
        }
        assert_eq!(clusters, [1, 1, 2, 1, 2]);
        let live = live_files(&committer);
        let mut found: Vec<_> = (data_of(&live, "a").iter())
            .flat_map(|file| rows(&committer, &store, &file.file_path)["id"].clone())
            .collect();
        found.sort();
        let mut expected: Vec<_> = (0..6).flat_map(ids).map(Some).collect();
        expected.sort();
        assert_eq!(found, expected);
    }

    #[test]
    fn a_table_with_two_sort_columns_goes_on_a_curve_once_compaction_has_read_its_rows() {
        use super::super::super::sort::tests::{declare, field};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("other", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        drop(committer(&url, &config, &record, &store));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let column = |name: &str| table.schemas[0].fields.iter().find(|f| f.name == name).unwrap().id;
            let fields = vec![field(column("id"), "identity"), field(column("other"), "identity")];
            declare(table, 1, fields);
        }
        let mut committer = committer(&url, &config, &record, &store);
        let rng = &mut crate::fuzz::Rng::seeded(1);
        let mut two_files = |committer: &mut IcebergCommitter| {
            for _ in 0..2 {
                let rows: Vec<[i64; 2]> = (0..800).map(|_| [(); 2].map(|()| rng.below(1 << 40) as i64)).collect();
                let (schema, _) = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema).unwrap();
                let column = |at: usize| Arc::new(rows.iter().map(|row| row[at]).collect::<Int64Array>()) as ArrayRef;
                let hosts = Arc::new(StringArray::from(vec!["a"; rows.len()]));
                let batch = RecordBatch::try_new(schema.clone(), vec![hosts, column(0), column(1)]).unwrap();
                let mut sorted = Vec::new();
                let order = committer.fit.order.clone();
                let sorter = crate::io::sort::Sorter::new(&order, &schema).unwrap();
                sorter.sort(&[batch], |batch| sorted.push(batch)).unwrap();
                let file = file_of(committer, &store, "a", &[]);
                let bytes = parquet(&sorted[0]);
                let file = DataFile {
                    path: committer.file_path(&file.partition, &compact::name_alone(Some(&order))),
                    size_bytes: bytes.len() as u64,
                    record_count: 800,
                    ..file
                };
                put(&store, &file.path, bytes);
                committer.commit(&[file]).unwrap();
            }
        };
        // How many of the table's files are on its curve, in its declared order, and in neither.
        let orders = |committer: &IcebergCommitter| {
            let live = live_files(committer);
            let files = data_of(&live, "a");
            let on_curve = |file: &&&DataFileEntry| {
                committer.fit.order.ranges.is_some()
                    && compact::file_order(&committer.fit.order, &file.file_path, || false) == FileOrder::Table
            };
            let (curve, others): (Vec<&&DataFileEntry>, Vec<_>) = files.iter().partition(on_curve);
            assert!(curve.iter().all(|file| file.sort_order_id.is_none()));
            let declared = others.iter().filter(|file| file.sort_order_id == Some(1)).count();
            (curve.len(), declared, others.len() - declared)
        };

        // Until the table has ranges, its files are in its declared order.
        two_files(&mut committer);
        assert_eq!(orders(&committer), (0, 2, 0));
        {
            // The commit of the merged file takes no fault, so the first one of the ranges is refused.
            let mut fake = fake.lock();
            fake.meanwhile = Some(serde_json::json!({"action": "set-properties", "updates": {"owner": "another"}}));
            fake.faults = vec![Fault::Refused];
        }
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        assert!(
            fake.lock().faults.is_empty(),
            "the ranges were set after another writer's commit came first"
        );
        committer.reopen().unwrap();
        let first = committer
            .fit
            .order
            .ranges_id()
            .expect("the run set the ranges")
            .to_string();
        two_files(&mut committer);
        assert_eq!(orders(&committer), (2, 1, 0));
        // The two on the curve are merged, and the one that is not is sorted.
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(2));
        committer.reopen().unwrap();
        assert_eq!(orders(&committer), (2, 0, 0));
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        committer.reopen().unwrap();
        assert_eq!(orders(&committer), (1, 0, 0));
        assert_eq!(
            committer.fit.order.ranges_id(),
            Some(&*first),
            "rows alike keep the ranges"
        );
        assert_eq!(data_of(&live_files(&committer), "a")[0].record_count, 3200);
    }

    #[test]
    fn sorted_files_a_worker_cannot_hold_together_stay_as_they_are_and_the_others_are_rewritten() {
        use super::super::super::sort::tests::{declare, field};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        commit_rows(&mut committer, &store, "a", &[9, 2]);
        commit_rows(&mut committer, &store, "a", &[8, 1]);
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let column = table.schemas[0].fields.iter().find(|f| f.name == "id").unwrap().id;
            declare(table, 1, vec![field(column, "identity")]);
            let target = ("write.target-file-size-bytes".to_string(), "67108864".to_string());
            table.properties.extend([target]);
        }
        committer.reopen().unwrap();
        // Ids no codec shrinks much, over a MiB of them in each file.
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut ids: Vec<i64> = (0..200_000).map(|_| rng.next_u64() as i64).collect();
        ids.sort();
        commit_rows(&mut committer, &store, "b", &ids);
        commit_rows(&mut committer, &store, "b", &ids);
        let marks = |committer: &IcebergCommitter, of: &str| -> Vec<Option<i32>> {
            let live = live_files(committer);
            data_of(&live, of).iter().map(|e| e.sort_order_id).collect()
        };

        // Host b's two sorted files are more than this, and host a's two unsorted ones are not.
        let memory = crate::memory_bank::MemoryBank::new(3 << 20).open(0);
        let said = crate::logs::said(|| committer.maintainer().maintain(Maintenance::Daily, &memory));
        let too_large = |fields: &[(String, String)]| fields.iter().any(|(_, v)| v.contains("no memory free"));
        assert!(
            (said.iter()).any(|(_, _, name, fields)| name == "files_not_compacted" && too_large(fields)),
            "{said:?}"
        );
        committer.reload().unwrap();
        assert_eq!(marks(&committer, "b"), [Some(1), Some(1)]);
        assert_eq!(marks(&committer, "a"), [Some(1)]);

        // This holds two of the four sorted files at once, so the four become two, and then one.
        commit_rows(&mut committer, &store, "b", &ids);
        commit_rows(&mut committer, &store, "b", &ids);
        committer.fit.objects.memory = crate::memory_bank::MemoryBank::new(32 << 20).open(0);
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(2));
        assert_eq!(marks(&committer, "b"), [Some(1), Some(1)]);
        committer.fit.objects.memory = crate::memory_bank::ample();
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        assert_eq!(marks(&committer, "b"), [Some(1)]);
        let live = live_files(&committer);
        assert_eq!(data_of(&live, "b")[0].record_count, 4 * 200_000);
    }

    #[test]
    fn a_partition_s_sorted_files_become_files_in_order_across_them_in_one_commit() {
        use super::super::super::sort::tests::{declare, field};
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        drop(committer(&url, &config, &record, &store));
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            let column = table.schemas[0].fields.iter().find(|f| f.name == "id").unwrap().id;
            declare(table, 1, vec![field(column, "identity")]);
            // Four files of about 200 kB fill it, and three do not.
            let target = ("write.target-file-size-bytes".to_string(), "800000".to_string());
            table.properties.extend([target]);
        }
        let mut committer = committer(&url, &config, &record, &store);
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut small_files = |committer: &mut IcebergCommitter, count: usize| {
            for _ in 0..count {
                let mut ids: Vec<i64> = (0..20_000).map(|_| rng.next_u64() as i64).collect();
                ids.sort();
                commit_rows(committer, &store, "a", &ids);
            }
        };
        let snapshots = || fake.lock().table.as_ref().unwrap().snapshots.len();
        small_files(&mut committer, 3);
        assert_eq!(compaction(&mut committer, Maintenance::Hourly), Ok(0));

        small_files(&mut committer, 5);
        let before = snapshots();
        assert_eq!(compaction(&mut committer, Maintenance::Hourly), Ok(1));
        assert_eq!(snapshots(), before + 1, "both new files, in place of the eight");
        let live = live_files(&committer);
        let mut files: Vec<Vec<Option<i64>>> = (data_of(&live, "a").iter())
            .map(|file| {
                assert_eq!(file.sort_order_id, Some(1));
                rows(&committer, &store, &file.file_path)["id"].clone()
            })
            .collect();
        files.sort();
        assert_eq!(files.len(), 2);
        let ids = files.concat();
        assert_eq!(ids.len(), 8 * 20_000);
        assert!(ids.is_sorted(), "one file's ids all come before the other's");

        // Neither is small, so neither is merged again.
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(0));
    }

    /// A daily run rewrites even a full-size file that is alone in its partition, for its deleted rows. This covers
    /// position delete files and deletion vectors, sorted or not. The deletes are removed with the file. A file that
    /// lost fewer rows, or lost them to a delete file covering several files, is left as it is.
    #[test]
    fn a_full_size_file_alone_in_its_partition_is_rewritten_once_over_5_percent_of_its_rows_are_deleted() {
        use super::super::super::sort::tests::{declare, field};
        for (format_version, sorted) in [(2, false), (3, false), (2, true), (3, true)] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
            let store = Arc::new(InMemory::new());
            let mut config = config(&url, &["host"]);
            // Every sorted file is a full cluster.
            config.changes.sorted_file_cluster_bytes = Some(1);
            drop(committer(&url, &config, &record, &store));
            {
                let mut fake = fake.lock();
                let table = fake.table.as_mut().unwrap();
                table.format_version = format_version;
                table.next_row_id = (format_version == 3).then_some(100);
                // Every file is full-size.
                (table.properties).insert("write.target-file-size-bytes".to_string(), "4".to_string());
                if sorted {
                    let column = table.schemas[0].fields.iter().find(|f| f.name == "id").unwrap().id;
                    declare(table, 1, vec![field(column, "identity")]);
                }
            }
            let mut committer = committer(&url, &config, &record, &store);
            let ids: Vec<i64> = (0..40).collect();
            let [worn, kept, shared, other] =
                ["a", "b", "c", "c"].map(|of| commit_rows(&mut committer, &store, of, &ids));
            let deletes = |committer: &IcebergCommitter, of: &str, file: &str, at: &[u64]| match format_version {
                3 => deletion_vector(committer, host(of), file, at),
                _ => position_delete(
                    committer,
                    host(of),
                    &at.iter().map(|&at| (file, at as i64)).collect::<Vec<_>>(),
                ),
            };
            let mut files = vec![
                deletes(&committer, "a", &worn, &[0, 7, 39]),
                deletes(&committer, "b", &kept, &[0, 7]),
            ];
            if format_version == 2 {
                let both: Vec<_> = (0..20)
                    .flat_map(|at| [(shared.as_str(), at), (other.as_str(), at)])
                    .collect();
                files.push(position_delete(&committer, host("c"), &both));
            }
            let left = files.len() - 1;
            commit_deletes(&mut committer, &store, files);

            assert_eq!(compaction(&mut committer, Maintenance::Hourly), Ok(0), "not due yet");
            assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

            let live = live_files(&committer);
            let [file] = data_of(&live, "a")[..] else {
                panic!("one file in place of one")
            };
            let expected: Vec<_> = (1..39).filter(|id| *id != 7).map(Some).collect();
            assert_eq!(rows(&committer, &store, &file.file_path)["id"], expected);
            assert_eq!(live.iter().filter(|e| e.content != FileContent::Data).count(), left);
            for path in [&kept, &shared, &other] {
                assert!(live.iter().any(|e| e.file_path == *path));
            }
            assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(0), "rewritten once");
        }
    }

    #[test]
    fn a_position_delete_file_s_rows_are_left_out_of_the_files_it_names() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1, 2]);
        let second = commit_rows(&mut committer, &store, "a", &[3, 4]);
        let deletes = position_delete(&committer, host("a"), &[(&first, 0), (&second, 1)]);
        commit_deletes(&mut committer, &store, vec![deletes]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        let live = live_files(&committer);
        let a = data_of(&live, "a");
        assert_eq!(a.len(), 1);
        let mut ids = rows(&committer, &store, &a[0].file_path)["id"].clone();
        ids.sort();
        assert_eq!(ids, [Some(2), Some(3)]);
    }

    #[test]
    fn a_position_delete_file_whose_writer_embedded_large_strings_still_deletes_its_rows() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1, 2]);
        commit_rows(&mut committer, &store, "a", &[3]);
        // A writer that embeds an Arrow schema of `LargeUtf8` paths in its position delete file.
        let (entry, _) = position_delete(&committer, host("a"), &[(&first, 0)]);
        let id = |name: &str, ty: Arrow, id: i32| {
            let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
            Field::new(name, ty, false).with_metadata(id)
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            id("file_path", Arrow::LargeUtf8, DELETED_FILE_PATH),
            id("pos", Arrow::Int64, DELETED_POS),
        ]));
        let paths: ArrayRef = Arc::new(arrow_array::LargeStringArray::from(vec![first.as_str()]));
        let bytes = parquet(&RecordBatch::try_new(schema, vec![paths, Arc::new(Int64Array::from(vec![0]))]).unwrap());
        let mut entry = entry;
        entry.file_size_in_bytes = bytes.len() as i64;
        commit_deletes(&mut committer, &store, vec![(entry, bytes)]);

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        let live = live_files(&committer);
        let mut ids = rows(&committer, &store, &data_of(&live, "a")[0].file_path)["id"].clone();
        ids.sort();
        assert_eq!(ids, [Some(2), Some(3)]);
    }

    #[test]
    fn a_group_with_a_nested_field_that_carries_no_field_id_is_left_as_it_is() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let ctx = DataType::Struct([("zone".into(), DataType::Str)].into(), false);
        let record = st(&[("id", DataType::I64), ("host", DataType::Str), ("ctx", ctx)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let (schema, _) = with_field_ids(&ArrowSchema::empty(), &committer.fit.schema).unwrap();
        // Another writer's files carry ids on their columns but not on `ctx`'s field `zone`.
        let fields: Vec<Field> = (schema.fields().iter())
            .map(|f| match f.data_type() {
                Arrow::Struct(nested) => {
                    let bare: Vec<Field> = nested
                        .iter()
                        .map(|n| n.as_ref().clone().with_metadata(HashMap::new()))
                        .collect();
                    f.as_ref().clone().with_data_type(Arrow::Struct(bare.into()))
                }
                _ => f.as_ref().clone(),
            })
            .collect();
        let schema = Arc::new(ArrowSchema::new(fields));
        for id in [1, 2] {
            let columns: Vec<ArrayRef> = (schema.fields().iter())
                .map(|f| match f.data_type() {
                    Arrow::Struct(nested) => Arc::new(arrow_array::StructArray::new(
                        nested.clone(),
                        vec![Arc::new(StringArray::from(vec!["z1"])) as ArrayRef],
                        None,
                    )) as ArrayRef,
                    Arrow::Int64 => Arc::new(Int64Array::from(vec![id])),
                    _ => Arc::new(StringArray::from(vec!["a"])),
                })
                .collect();
            let bytes = parquet(&RecordBatch::try_new(schema.clone(), columns).unwrap());
            let partition = Partition {
                table: None,
                part: 0,
                path: vec!["host=a".into()],
                values: vec![("host".into(), "a".into())],
            };
            let path = committer.file_path(&partition, &crate::io::writers::file_id());
            let file = DataFile {
                path: path.clone(),
                partition,
                size_bytes: bytes.len() as u64,
                record_count: 1,
                metadata: None,
                sketches: Vec::new(),
                sort_order: None,
            };
            put(&store, &path, bytes);
            committer.commit(&[file]).unwrap();
        }

        assert!(compaction(&mut committer, Maintenance::Daily).is_err());

        assert_eq!(data_of(&live_files(&committer), "a").len(), 2, "both files stay");
    }

    /// The delete is a position delete file in format version 2 and a deletion vector in 3. A delete from another
    /// partition's file does not hold the group back.
    #[test]
    fn a_group_another_writer_deletes_from_meanwhile_is_left_as_it_is() {
        for (format_version, of, rewritten) in [(2, "a", 0), (3, "a", 0), (2, "b", 1), (3, "b", 1)] {
            let fake = Arc::new(Mutex::new(Fake::default()));
            let url = serve(fake.clone());
            let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
            let store = Arc::new(InMemory::new());
            let config = config(&url, &["host"]);
            let mut committer = committer(&url, &config, &record, &store);
            commit_rows(&mut committer, &store, "a", &[3]);
            let files = ["a", "b"].map(|of| (of, commit_rows(&mut committer, &store, of, &[1, 2])));
            {
                let mut fake = fake.lock();
                let table = fake.table.as_mut().unwrap();
                table.format_version = format_version;
                table.next_row_id = (format_version == 3).then_some(100);
            }
            let mut maintainer = committer.maintainer();
            let mut fit = maintainer.read().unwrap();
            let mut other = self::committer(&url, &config, &record, &store);
            let file = &HashMap::from(files)[of];
            let delete = match format_version {
                3 => deletion_vector(&other, host(of), file, &[0]),
                _ => position_delete(&other, host(of), &[(file, 0)]),
            };
            commit_deletes(&mut other, &store, vec![delete]);

            // The maintainer read the table before the other's delete.
            assert_eq!(maintainer.compact(&mut fit, Maintenance::Daily), Ok(rewritten));

            committer.reload().unwrap();
            let live = live_files(&committer);
            assert_eq!(data_of(&live, "a").len(), 2 - rewritten);
            assert_eq!(data_of(&live, "b").len(), 1);
            let deletes = live.iter().filter(|e| e.content != FileContent::Data).count();
            assert_eq!(deletes, 1, "the other writer's delete stays");
        }
    }

    #[test]
    fn a_partition_s_files_are_merged_in_the_order_they_were_written() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        // Ids no codec shrinks much.
        let mut rng = crate::fuzz::Rng::seeded(1);
        for rows in [10_000, 1, 10_000, 2] {
            let ids: Vec<i64> = (0..rows).map(|_| rng.next_u64() as i64).collect();
            commit_rows(&mut committer, &store, "a", &ids);
        }
        // Room for one large file and one small, but not for two large ones.
        let live = live_files(&committer);
        let large = live.iter().map(|e| e.file_size_in_bytes).max().unwrap();
        let target = ("write.target-file-size-bytes".to_string(), (large * 8 / 5).to_string());
        fake.lock().table.as_mut().unwrap().properties.extend([target]);
        committer.reopen().unwrap();

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(2));

        let mut rows: Vec<i64> = live_files(&committer).iter().map(|e| e.record_count).collect();
        rows.sort_unstable();
        assert_eq!(rows, [10_001, 10_002]);
    }

    #[test]
    fn groups_are_committed_together_until_their_files_add_up_to_the_target() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let hosts = ["a", "b", "c", "d"];
        let snapshots = || fake.lock().table.as_ref().unwrap().snapshots.len();
        // Ids no codec shrinks much: about 80 kB in each file.
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut small_files = |committer: &mut IcebergCommitter| {
            for host in hosts {
                for _ in 0..2 {
                    let ids: Vec<i64> = (0..10_000).map(|_| rng.next_u64() as i64).collect();
                    commit_rows(committer, &store, host, &ids);
                }
            }
        };
        small_files(&mut committer);
        let before = snapshots();
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(4));
        assert_eq!(snapshots(), before + 1, "four partitions in one snapshot");
        let live = live_files(&committer);
        assert_eq!(live.len(), 4);
        for host in hosts {
            assert_eq!(data_of(&live, host)[0].record_count, 20_000);
        }

        // Two partitions' new files, of about 160 kB each, add up to this. A partition's file from before is not small.
        let target = ("write.target-file-size-bytes".to_string(), "200000".to_string());
        fake.lock().table.as_mut().unwrap().properties.extend([target]);
        committer.reopen().unwrap();
        small_files(&mut committer);
        let before = snapshots();
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(4));
        assert_eq!(snapshots(), before + 2, "two partitions in each snapshot");
        assert_eq!(live_files(&committer).len(), 8);
    }

    #[test]
    fn a_group_another_writer_changes_meanwhile_does_not_hold_back_those_committed_with_it() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let config = config(&url, &["host"]);
        let mut committer = committer(&url, &config, &record, &store);
        let changed = commit_rows(&mut committer, &store, "b", &[3, 4]);
        commit_rows(&mut committer, &store, "b", &[5]);
        let others = ["a", "c", "d", "e", "f", "g", "h"];
        for host in others {
            commit_rows(&mut committer, &store, host, &[6]);
            commit_rows(&mut committer, &store, host, &[7]);
        }
        {
            let mut fake = fake.lock();
            let table = fake.table.as_mut().unwrap();
            table.format_version = 3;
            table.next_row_id = Some(100);
        }
        let mut maintainer = committer.maintainer();
        let mut fit = maintainer.read().unwrap();
        // The maintainer read the table before the other writer's delete.
        let mut other = self::committer(&url, &config, &record, &store);
        let deletes = deletion_vector(&other, host("b"), &changed, &[0]);
        commit_deletes(&mut other, &store, vec![deletes]);
        let before = other.fit.metadata.snapshots.len();

        assert_eq!(maintainer.compact(&mut fit, Maintenance::Daily), Ok(7));

        committer.reload().unwrap();
        let live = live_files(&committer);
        assert_eq!(data_of(&live, "b").len(), 2, "host b's files stay");
        assert_eq!(others.map(|host| data_of(&live, host).len()), [1; 7]);
        let commits = committer.fit.metadata.snapshots.len() - before;
        assert_eq!(commits, 3, "the groups are committed by halves, of four, two and one");
        // The next run reads that delete.
        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));
        let live = live_files(&committer);
        let mut ids = rows(&committer, &store, &data_of(&live, "b")[0].file_path)["id"].clone();
        ids.sort();
        assert_eq!(ids, [Some(4), Some(5)]);
    }

    #[test]
    fn a_group_that_cannot_be_rewritten_leaves_the_other_partitions_to_be() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        let first = commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "a", &[2]);
        commit_rows(&mut committer, &store, "b", &[3]);
        commit_rows(&mut committer, &store, "b", &[4]);
        // Gone from the store, as when another tool deleted it.
        let gone = committer.fit.location.key_of(&first).unwrap();
        objects::runtime().unwrap().block_on(store.delete(&gone)).unwrap();

        let failed = compaction(&mut committer, Maintenance::Daily).unwrap_err();

        assert!(failed.contains(gone.as_ref()), "{failed}");
        let live = live_files(&committer);
        assert_eq!(data_of(&live, "a").len(), 2, "host a's files stay");
        assert_eq!(data_of(&live, "b").len(), 1, "host b's are rewritten all the same");
    }

    #[test]
    fn the_listed_files_stay_charged_while_they_are_held() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let record = st(&[("id", DataType::I64), ("host", DataType::Str)]);
        let store = Arc::new(InMemory::new());
        let mut committer = committer(&url, &config(&url, &["host"]), &record, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        commit_rows(&mut committer, &store, "b", &[2]);
        let read = committer.fit.metadata.current_snapshot().unwrap().clone();

        let (listed, held) = committer.fit.live(&read).unwrap();
        assert_eq!(listed.len(), 2);
        assert!(held.bytes() >= size_of_val(listed.as_slice()), "{}", held.bytes());
    }

    #[test]
    fn a_rewrite_keeps_a_column_added_since_the_maintenance_copy_was_made() {
        let fake = Arc::new(Mutex::new(Fake::default()));
        let url = serve(fake.clone());
        let store = Arc::new(InMemory::new());
        let config = crate::io::settings::IcebergDestinationConfig {
            other_keys: crate::plan::config::OtherKeys::Each,
            ..config(&url, &["host"])
        };
        let route = DataType::Struct(
            [("id".into(), DataType::I64), ("host".into(), DataType::Str)].into(),
            true,
        );
        let mut committer = committer(&url, &config, &route, &store);
        commit_rows(&mut committer, &store, "a", &[1]);
        // The destination's own committer adds a column for a key that arrived.
        let mut writing = self::committer(&url, &config, &route, &store);
        let mut widened = route.clone();
        if let DataType::Struct(fields, _) = &mut widened {
            fields.insert("extra".into(), DataType::Variant);
        }
        writing.widen(&config, &route, &widened).unwrap();
        commit_rows(&mut writing, &store, "a", &[2]);
        committer.reload().unwrap();

        assert_eq!(compaction(&mut committer, Maintenance::Daily), Ok(1));

        let live = live_files(&committer);
        let key = committer
            .fit
            .location
            .key_of(&data_of(&live, "a")[0].file_path)
            .unwrap();
        let runtime = objects::runtime().unwrap();
        let bytes = runtime.block_on(async { store.get(&key).await.unwrap().bytes().await.unwrap() });
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let mut kept: Vec<(i64, Option<String>)> = Vec::new();
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            let (ids, extra) = (
                batch.column_by_name("id").unwrap(),
                batch.column_by_name("extra").unwrap(),
            );
            let (ids, extra) = (ids.as_primitive::<Int64Type>(), extra.as_string::<i32>());
            kept.extend((ids.iter().zip(extra.iter())).map(|(id, e)| (id.unwrap(), e.map(String::from))));
        }
        kept.sort();
        assert_eq!(kept, [(1, None), (2, Some("e".to_string()))]);
    }
}
