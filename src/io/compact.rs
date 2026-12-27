//! Compaction, as every table format does it: which of a table's data files to rewrite together, and the rewrite
//! itself. A rewrite reads the files, leaves out their deleted rows, fills in the row lineage their rows inherit,
//! conforms their columns to the table's, and writes the rows through the destination's own Parquet writer. It reads
//! sorted files side by side, a row group of each at a time, and merges them into a sorted file cluster: files that are
//! sorted, and in order from one to the next (`io::sort`). A cluster is itself read as one file, and merged again until
//! it is full. It reads any others one after another. When the table's order has several columns, a run also adds up how
//! the rows of new files are spread, from which the table gets the ranges that put its rows on a curve
//! (`io::sort::curve`). Files on ranges that the table had before are merged among themselves, and once those on several
//! add up to the cluster size, each is sorted again by ranges made for them all. Each format finds the files, reads
//! their deletes and commits the files that replace them. A table source reads its data files the same way
//! ([`Reading`]) and rewrites none.

use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::thread::JoinHandle;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, ListArray, MapArray, RecordBatch, RecordBatchOptions, StructArray,
    UInt32Array, new_null_array,
};
use arrow_schema::{DataType as Arrow, Field, Schema as ArrowSchema};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use roaring::RoaringTreemap;
use tokio_util::bytes::Bytes;

use crate::io::files::{self, DataFile, OpenFile, PART_BYTES, ParquetEncoder, Partition, Upload};
use crate::io::objects::{self, Objects};
use crate::io::parquet::{FileWriter, variant_group};
use crate::io::parquet_variant;
use crate::io::sort::curve::{Day, Footer, Ranges, Spread};
use crate::io::sort::{SortOrder, Sorter};
use crate::io::table::{self, Batches, Maintenance};
use crate::memory_bank::{MemoryAccount, MemoryGrant};
use crate::resources::SpareThreads;
use crate::sync;
use crate::worker::memory::mib;

/// The order that a file's rows are in.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum FileOrder {
    /// The table's sort order, on the curve through its present ranges when it has them.
    Table,
    /// The table's sort order on the curve through other ranges, whose id this is.
    Ranges(String),
    /// None that compaction knows of.
    Unknown,
}

/// Three quarters of `bytes`. A file under this share of the target file size is small, as in Iceberg's own compaction
/// (https://iceberg.apache.org/docs/latest/maintenance/#compact-data-files). A cluster of this share of the sorted file
/// cluster size is full.
fn three_quarters(bytes: u64) -> u64 {
    bytes / 4 * 3
}

/// The size of a sorted file cluster of a table whose target file size is `target`: what the destination `set`, or
/// `DEFAULT_CLUSTER_BYTES`.
pub(crate) fn cluster_bytes(set: Option<usize>, target: u64) -> u64 {
    set.map_or(DEFAULT_CLUSTER_BYTES, |bytes| bytes as u64).max(target)
}

/// The name of the file at place `at` of the sorted file cluster `id`, without its extension. A file on a curve also
/// names the `ranges` that put its rows there.
fn name_in_cluster(id: &str, at: usize, ranges: Option<&str>) -> String {
    match ranges {
        Some(ranges) => format!("{id}-{at}-{ranges}"),
        None => format!("{id}-{at}"),
    }
}

/// The most characters that the name of a file has, without its extension, in a table whose sort order is `order`. On a
/// curve it is that of a file in a cluster of up to 10,000.
pub(crate) fn longest_name(order: &SortOrder) -> usize {
    match order.takes_curve() {
        true => 32 + "-9999-".len() + 32,
        false => 32,
    }
}

/// A new name, without its extension, for a file whose rows alone are in `order`.
pub(crate) fn name_alone(order: Option<&SortOrder>) -> String {
    let id = objects::object_id();
    match order.and_then(SortOrder::ranges_id) {
        Some(ranges) => name_in_cluster(&id, 0, Some(ranges)),
        None => id,
    }
}

/// What the name of a file in a sorted file cluster says.
struct Place<'a> {
    /// The cluster's id.
    cluster: &'a str,
    /// The file's place in it.
    at: usize,
    /// The id of the ranges that put its rows on a curve.
    ranges: Option<&'a str>,
}

/// The place that the file at `path` is named for. None for any name `name_in_cluster` does not give.
fn place_in_cluster(path: &str) -> Option<Place<'_>> {
    let name = path.rsplit('/').next()?.strip_suffix(".parquet")?;
    let (cluster, place) = name.split_once('-')?;
    let (at, ranges) = place
        .split_once('-')
        .map_or((place, None), |(at, ranges)| (at, Some(ranges)));
    let at = at.parse().ok()?;
    let ids = [Some(cluster), ranges];
    (ids.into_iter().flatten().all(objects::is_object_id) && name == name_in_cluster(cluster, at, ranges))
        .then_some(Place { cluster, at, ranges })
}

/// The order that the rows of the file at `path` are in, in a table whose sort order is `order`. Its name says so when they
/// are on a curve. When the columns sort them in turn, the table `marks` the file with the order.
pub(crate) fn file_order(order: &SortOrder, path: &str, marks: impl FnOnce() -> bool) -> FileOrder {
    match place_in_cluster(path).and_then(|place| place.ranges) {
        Some(ranges) if order.ranges_id() == Some(ranges) => FileOrder::Table,
        Some(ranges) if order.takes_curve() => FileOrder::Ranges(ranges.to_string()),
        _ if order.declared_id().is_some() && marks() => FileOrder::Table,
        _ => FileOrder::Unknown,
    }
}

/// What the rewrites of one run share.
pub(crate) struct Run {
    /// The table's target file size.
    pub(crate) target: u64,
    /// The size of a sorted file cluster ([`cluster_bytes`]).
    pub(crate) cluster_bytes: u64,
    /// The new files that the table's maintenance has read since the table's ranges were last checked.
    pub(crate) day: RefCell<Day>,
}

/// Files that a merge reads as one: those of a sorted file cluster, in its order, or a file alone.
pub(crate) type Cluster<F> = Vec<F>;

/// A cluster with its size and when its first file was written.
type Measured<W, F> = (u64, W, Cluster<F>);

/// Files or clusters of one partition, by the order that their rows are in.
type ByOrder<T> = BTreeMap<FileOrder, Vec<T>>;

/// Which ranges a group's rewrites put its rows on, when the table's sort order takes a curve.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Onto {
    /// The table's.
    Table,
    /// Those that all its files are on, which the table had before.
    Theirs,
    /// New ones, made for its files together. Each file is sorted again.
    Together,
}

/// Files to rewrite together.
pub(crate) struct Group<F> {
    pub(crate) clusters: Vec<Cluster<F>>,
    onto: Onto,
    /// The ranges other than the table's that `onto` names, once a rewrite needs them.
    ranges: OnceCell<Option<Arc<Ranges>>>,
}

impl<F> Group<F> {
    fn new(clusters: Vec<Cluster<F>>, onto: Onto) -> Group<F> {
        Group {
            clusters,
            onto,
            ranges: OnceCell::new(),
        }
    }

    /// The order that a rewrite gives the rows of its files, in a table whose sort order is `table`, and whether each file
    /// is in it already. `file_order` gives the order a file is in, and `object` its key and size.
    pub(crate) fn order(
        &self,
        table: &SortOrder,
        objects: &Objects,
        file_order: impl Fn(&F) -> FileOrder,
        object: impl Fn(&F) -> Result<(Path, u64), String>,
    ) -> Result<(SortOrder, bool), String> {
        let files = || self.clusters.iter().flatten();
        let theirs = self.onto == Onto::Theirs;
        if self.onto == Onto::Table {
            return Ok((table.clone(), files().all(|file| file_order(file) == FileOrder::Table)));
        }
        if self.ranges.get().is_none() {
            // Files that are in order already share the ranges that the first one's footer has.
            let read = if theirs { 1 } else { files().count() };
            let mut held = objects.memory.grant();
            let (mut shared, mut spread) = (None, Spread::new(table));
            for file in files().take(read) {
                let (path, size) = object(file)?;
                let footer = table::footer(objects, &path, size, |bytes| held.resize(bytes))?;
                if let (Some(footer), Some(spread)) = (Footer::read(&footer, table), &mut spread) {
                    spread.merge(&footer.spread);
                    shared = footer.ranges;
                }
            }
            self.ranges.get_or_init(|| match theirs {
                true => shared,
                false => spread.and_then(|spread| spread.ranges()).map(Arc::new),
            });
        }
        let kept = self.ranges.get().cloned().flatten();
        // Another tool may have changed the table's sort order since the group's last rewrite.
        let ranges = kept.filter(|ranges| ranges.sorts(table));
        let in_order = theirs && ranges.is_some();
        let order = SortOrder {
            ranges: ranges.or(table.ranges.clone()),
            ..table.clone()
        };
        Ok((order, in_order))
    }
}

impl Run {
    pub(crate) fn new(target: u64, cluster_bytes: u64, day: Day) -> Run {
        Run {
            target,
            cluster_bytes,
            day: RefCell::new(day),
        }
    }

    /// The data files of `files` to rewrite together, in a table whose sort order is `order`. `files` gives each one's
    /// partition, size in bytes and when it was written, `path` its name, and `file_order` the order its rows are in. A
    /// file is small when it is under `three_quarters` of the target. One that is `worn` is rewritten whatever its size,
    /// and even alone.
    ///
    /// A partition's files that are in one order are merged ([`Run::to_merge`]), those on ranges that the table had before
    /// among themselves. Its files in no order are grouped by size ([`Run::by_size`]). So are those on such ranges when
    /// they are too few to make one file, unless they would be sorted alone.
    pub(crate) fn rewrites<P: Ord, W: Ord + Copy, F>(
        &self,
        files: impl IntoIterator<Item = (P, u64, W, F)>,
        maintenance: Maintenance,
        order: &SortOrder,
        file_order: impl Fn(&F) -> FileOrder,
        worn: impl Fn(&F) -> bool,
        path: impl Fn(&F) -> &str,
    ) -> Vec<Group<F>> {
        let mut partitions: BTreeMap<P, ByOrder<(u64, W, F)>> = BTreeMap::new();
        for (partition, bytes, written, file) in files {
            let orders = partitions.entry(partition).or_default();
            orders
                .entry(file_order(&file))
                .or_default()
                .push((bytes, written, file));
        }
        let mut groups = Vec::new();
        for mut orders in partitions.into_values() {
            let mut unordered = orders.remove(&FileOrder::Unknown).unwrap_or_default();
            let few = |order: &FileOrder, files: &mut Vec<(u64, W, F)>| {
                let bytes: u64 = files.iter().map(|(bytes, ..)| bytes).sum();
                *order != FileOrder::Table && bytes < three_quarters(self.target)
            };
            let joins = !unordered.is_empty() || orders.contains_key(&FileOrder::Table);
            let few: Vec<_> = orders.extract_if(.., few).collect();
            match few.len() > 1 || joins {
                true => unordered.extend(few.into_iter().flat_map(|(_, files)| files)),
                false => orders.extend(few),
            }
            let mut orders: ByOrder<Measured<W, F>> = (orders.into_iter())
                .map(|(order, files)| (order, clusters(files, &path)))
                .collect();
            if maintenance == Maintenance::Daily {
                groups.extend(self.gathered(&mut orders));
            }
            for (order, mut clusters) in orders {
                let onto = match order {
                    FileOrder::Table => Onto::Table,
                    _ => Onto::Theirs,
                };
                let merged = self.to_merge(&mut clusters, onto == Onto::Theirs, maintenance);
                groups.extend((!merged.is_empty()).then(|| Group::new(merged, onto)));
                let left = clusters.into_iter().flat_map(|(.., files)| files);
                groups.extend(left.filter(&worn).map(|file| Group::new(vec![vec![file]], onto)));
            }
            groups.extend(self.by_size(unordered, maintenance, order.applied().is_some(), &worn));
        }
        groups
    }

    /// The files of a partition's clusters that are not full and are on ranges that the table had before, when such
    /// clusters add up to the cluster size. Those of one set of ranges that add up to a full cluster by themselves are left
    /// to be merged. `orders` has the partition's clusters by the order they are in, and loses those taken.
    fn gathered<W, F>(&self, orders: &mut ByOrder<Measured<W, F>>) -> Option<Group<F>> {
        let mut scattered: Vec<&mut Vec<Measured<W, F>>> = (orders.iter_mut())
            .filter(|(order, clusters)| **order != FileOrder::Table && self.growing_bytes(clusters) < self.full())
            .map(|(_, clusters)| clusters)
            .collect();
        let bytes: u64 = scattered.iter().map(|clusters| self.growing_bytes(clusters)).sum();
        // Rewriting them can make them smaller, and a result that is not full would be gathered, and sorted, again.
        if bytes < self.cluster_bytes {
            return None;
        }
        let taken =
            (scattered.iter_mut()).flat_map(|clusters| clusters.extract_if(.., |(bytes, ..)| *bytes < self.full()));
        // Each file is a cluster of its own, so that the rewrites that sort them can be committed one at a time.
        let alone = taken.flat_map(|(.., files)| files).map(|file| vec![file]).collect();
        Some(Group::new(alone, Onto::Together))
    }

    /// The size from which a cluster is full.
    fn full(&self) -> u64 {
        three_quarters(self.cluster_bytes)
    }

    /// The size of those of `clusters` that are not full.
    fn growing_bytes<W, F>(&self, clusters: &[Measured<W, F>]) -> u64 {
        let sizes = clusters.iter().map(|(bytes, ..)| *bytes);
        sizes.filter(|bytes| *bytes < self.full()).sum()
    }

    /// Groups of the small and `worn` ones of a partition's `files`, rewritten once they add up to the target or, on the
    /// daily run, once there are two of them, or one when a rewrite `sorts` it. They are grouped in the order they were
    /// written, so that a new file's rows are close in time, and a query for a time range can skip the other files. A group
    /// is at most the target, unless its fewest files add up to more.
    fn by_size<W: Ord + Copy, F>(
        &self,
        mut files: Vec<(u64, W, F)>,
        maintenance: Maintenance,
        sorts: bool,
        worn: impl Fn(&F) -> bool,
    ) -> Vec<Group<F>> {
        let small = three_quarters(self.target);
        let fewest = if sorts { 1 } else { 2 };
        files.retain(|(bytes, _, file)| *bytes < small || worn(file));
        if maintenance == Maintenance::Hourly && files.iter().map(|(bytes, ..)| bytes).sum::<u64>() < self.target {
            return Vec::new();
        }
        // The files that are not small come last, so that they do not split the small ones into smaller groups.
        files.sort_by_key(|(bytes, written, _)| (*bytes >= small, *written));
        let mut groups = Vec::new();
        let mut group: Vec<Cluster<F>> = Vec::new();
        let mut filled = 0;
        for (bytes, _, file) in files {
            // A file that is not small is here because it is worn, so it makes a group alone.
            let alone = group.len() == 1 && filled >= small;
            if filled + bytes > self.target && (group.len() >= fewest || alone) {
                groups.push(Group::new(std::mem::take(&mut group), Onto::Table));
                filled = 0;
            }
            filled += bytes;
            group.push(vec![file]);
        }
        if group.len() >= fewest || group.iter().flatten().any(&worn) {
            groups.push(Group::new(group, Onto::Table));
        }
        groups
    }

    /// Takes from `clusters`, a partition's in one order, those to merge, and none when no merge is due. A merge is due once
    /// it has two clusters and, on the hourly run, as many bytes as the target.
    ///
    /// The merge takes every cluster smaller than three quarters of the target, in the order they were written. Then it
    /// takes those that are not full, the smallest first, up to the last that is no larger than all before it together. So
    /// the merge at least doubles each of those, and a row is rewritten few times before its cluster is full. It stops once
    /// those that are not small add up to `cluster_bytes`, which bounds what one run rewrites when a partition has many of
    /// them. When the clusters are on ranges that the table had `before`, no new ones will join them. It then takes all that
    /// are not full once they add up to a full one.
    fn to_merge<W: Ord + Copy, F>(
        &self,
        clusters: &mut Vec<Measured<W, F>>,
        before: bool,
        maintenance: Maintenance,
    ) -> Vec<Cluster<F>> {
        let small = three_quarters(self.target);
        let last = before && self.growing_bytes(clusters) >= self.full();
        clusters.sort_by_key(|&(bytes, written, _)| (if bytes < small { 0 } else { bytes }, written));
        let (mut before, mut grown, mut taken, mut taken_bytes) = (0, 0, 0, 0);
        for (at, &(bytes, ..)) in clusters.iter().enumerate() {
            let is_small = bytes < small;
            if !is_small && (bytes >= self.full() || grown >= self.cluster_bytes) {
                break;
            }
            if is_small || bytes <= before || last {
                (taken, taken_bytes) = (at + 1, before + bytes);
            }
            before += bytes;
            grown += if is_small { 0 } else { bytes };
        }
        let due = taken >= 2 && (maintenance == Maintenance::Daily || taken_bytes >= self.target);
        let merged = clusters.drain(..if due { taken } else { 0 });
        merged.map(|(.., files)| files).collect()
    }
}

/// The clusters that `files` make, each with its size and when its first file was written. A file whose `path` names no
/// cluster is one alone.
fn clusters<W: Ord + Copy, F>(files: Vec<(u64, W, F)>, path: impl Fn(&F) -> &str) -> Vec<Measured<W, F>> {
    let mut clusters: BTreeMap<String, Vec<(usize, u64, W, F)>> = BTreeMap::new();
    for (bytes, written, file) in files {
        let (id, at) = place_in_cluster(path(&file)).map_or((path(&file), 0), |place| (place.cluster, place.at));
        clusters
            .entry(id.to_string())
            .or_default()
            .push((at, bytes, written, file));
    }
    (clusters.into_values())
        .filter_map(|mut files| {
            files.sort_by_key(|(at, ..)| *at);
            let written = files.iter().map(|(_, _, written, _)| *written).min()?;
            let bytes = files.iter().map(|(_, bytes, ..)| bytes).sum();
            Some((bytes, written, files.into_iter().map(|(.., file)| file).collect()))
        })
        .collect()
}

/// Files rewritten and not yet committed.
pub(crate) struct Replacement<F, A> {
    pub(crate) replaced: Vec<F>,
    /// What the table's format adds in their place: none when every row of them was deleted.
    pub(crate) files: Vec<A>,
}

/// Rewrites `groups` ([`Run::rewrites`]), and commits the groups rewritten each time their new files add up to `target`
/// bytes, so a table of many partitions takes few commits. `rewrite` takes as many of a group's first clusters as it
/// can, and rewrites them. `commit` commits replacements and gives how many of them it committed. Both are given
/// `table`. Gives how many replacements were committed. Warns once of the largest memory shortfall of any merge, and
/// once if a lack of memory ended a row group early. When a group fails, tries every other group, then gives the first
/// failure as Err.
pub(crate) fn run<T, F, A>(
    table: &mut T,
    groups: Vec<Group<F>>,
    target: u64,
    worn: impl Fn(&F) -> bool,
    rewrite: impl Fn(&mut T, &Group<F>) -> Result<Rewritten<A>, String>,
    mut commit: impl FnMut(&mut T, Vec<Replacement<F, A>>) -> Result<usize, String>,
) -> Result<usize, String> {
    let mut batch = Vec::new();
    let mut bytes = 0;
    let mut done = Vec::new();
    let (mut short, mut ended_early) = (None, false);
    for mut group in groups {
        while !group.clusters.is_empty() {
            match rewrite(table, &group) {
                Ok(written) => {
                    let left = group.clusters.split_off(written.inputs);
                    let replaced = std::mem::replace(&mut group.clusters, left);
                    bytes += written.bytes;
                    short = short.max(written.short);
                    ended_early |= written.ended_early;
                    batch.push(Replacement {
                        replaced: replaced.into_iter().flatten().collect(),
                        files: written.files,
                    });
                }
                // A group that fails does not stop the others.
                Err(why) => {
                    done.push(Err(why));
                    break;
                }
            }
            if bytes >= target {
                done.push(commit(table, std::mem::take(&mut batch)));
                bytes = 0;
            }
            // A cluster left over from a merge waits for the next run, except its worn files.
            if group.clusters.len() == 1 && group.onto != Onto::Together {
                group.clusters[0].retain(&worn);
                if group.clusters[0].is_empty() {
                    break;
                }
            }
        }
    }
    done.push(commit(table, batch));
    if let Some(ShortMemory { needs, has }) = short {
        let (needs, has) = (mib(needs as u64), mib(has as u64));
        tracing::warn!(
            name: "maintenance_memory_short", target: "destinations",
            "Give this worker more memory for table maintenance. Merging {ROOMY_MERGE} of this table's sorted file clusters at once can take {needs}, and table maintenance on this worker has {has}. Until then, compaction rewrites the table's rows more often."
        );
    }
    if ended_early {
        tracing::warn!(
            name: "maintenance_row_groups_cut", target: "destinations",
            "Give this worker more memory for table maintenance. Compaction of this table ran short of memory while it wrote a file, so it ended a row group early. Queries can take longer to read a file with many small row groups."
        );
    }
    done.into_iter().sum()
}

/// Whether the `maintenance` run rewrites a file that has lost `deleted` of its `rows`. Only the daily run does, once
/// more than 5% are deleted, as in Delta's own compaction
/// (https://github.com/delta-io/delta/blob/master/spark/src/main/scala/org/apache/spark/sql/delta/sources/DeltaSQLConf.scala).
pub(crate) fn worn(maintenance: Maintenance, deleted: i64, rows: i64) -> bool {
    maintenance == Maintenance::Daily && deleted > rows / 20
}

/// How a file's column is found among the table's, and what a column the file lacks reads as: the value `initial`
/// has in one row under its key, or null when it has none.
#[derive(Debug)]
pub(crate) enum By {
    /// By physical name, as Delta does. `initial` has the partition values.
    Name { initial: HashMap<String, ArrayRef> },
    /// By field id, as Iceberg does. `initial` has the initial defaults.
    FieldId { initial: HashMap<String, ArrayRef> },
    /// By field id, as Delta does in a table that maps columns by id. `initial` has the partition values. A column
    /// named in `unmapped` has no field id and is found by that name.
    ColumnId {
        initial: HashMap<String, ArrayRef>,
        unmapped: Vec<String>,
    },
}

impl By {
    fn key<'a>(&self, field: &'a Field) -> Option<&'a str> {
        match self {
            By::Name { .. } => Some(field.name()),
            By::ColumnId { unmapped, .. } if unmapped.contains(field.name()) => Some(field.name()),
            By::FieldId { .. } | By::ColumnId { .. } => {
                field.metadata().get(PARQUET_FIELD_ID_META_KEY).map(String::as_str)
            }
        }
    }

    /// Returns the column `field`, filled for `rows` rows, for a file that lacks it, as `By` says.
    fn lacking(&self, field: &Field, rows: usize) -> Result<ArrayRef, String> {
        let (By::Name { initial } | By::FieldId { initial } | By::ColumnId { initial, .. }) = self;
        let Some(one) = self.key(field).and_then(|key| initial.get(key)) else {
            return Ok(new_null_array(field.data_type(), rows));
        };
        let repeated =
            arrow_select::take::take(one, &UInt32Array::from(vec![0; rows]), None).map_err(|e| e.to_string())?;
        // A struct's initial default is `{}`, whose fields each take their own initial default
        // (`iceberg::schema::initial_defaults`).
        self.conform(&repeated, field.data_type())
    }

    /// Returns `array` as a column of type `to`, as the table's format reads a file's column (`conform`, widening as
    /// `widen` says).
    pub(crate) fn conform(&self, array: &ArrayRef, to: &Arrow) -> Result<ArrayRef, String> {
        conform(array, to, self, &|a, to| self.widen(a, to))
    }

    /// Returns `array`, a column of a file written before the table widened its type, as the table's type `to`. Err when
    /// the table's format does not allow that widening (`widens`), or a value does not fit `to`.
    fn widen(&self, array: &ArrayRef, to: &Arrow) -> Result<ArrayRef, String> {
        let from = array.data_type();
        if !widens(from, to, !matches!(self, By::FieldId { .. })) {
            return Err(format!(
                "a column is {from} in a file and {to} in the table, which does not widen it so"
            ));
        }
        cast(array, to)
    }
}

/// Whether a column of type `from` may become the wider type `to`: in Delta, when `delta`, by its type widening
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#type-widening), and otherwise in Iceberg, by its type
/// promotion (https://iceberg.apache.org/spec/#schema-evolution). A narrower integer becomes a wider one in both.
pub(crate) fn widens(from: &Arrow, to: &Arrow, delta: bool) -> bool {
    use Arrow::{Date32, Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, Null, Timestamp};
    use arrow_schema::TimeUnit::{Microsecond, Nanosecond};
    match (from, to) {
        (Int8, Int16 | Int32 | Int64) | (Int16, Int32 | Int64) | (Int32, Int64) | (Float32, Float64) => true,
        // Delta's `Decimal(p + k1, s + k2)` where `k1 >= k2 >= 0`, and Iceberg's wider precision with the same scale.
        (Decimal128(p, s), Decimal128(q, t)) if delta => {
            t >= s && i16::from(*q) - i16::from(*p) >= i16::from(*t) - i16::from(*s)
        }
        (Decimal128(p, s), Decimal128(q, t)) => q > p && s == t,
        (Int8 | Int16 | Int32, Float64) | (Date32, Timestamp(Microsecond, None)) => delta,
        // Delta's `Decimal(10 + k1, k2)` and `Decimal(20 + k1, k2)` where `k1 >= k2 >= 0`.
        (Int8 | Int16 | Int32, Decimal128(p, s)) => delta && i16::from(*p) - i16::from(*s) >= 10,
        (Int64, Decimal128(p, s)) => delta && i16::from(*p) - i16::from(*s) >= 20,
        (Date32, Timestamp(Nanosecond, None)) | (Null, _) => !delta,
        _ => false,
    }
}

/// Returns `array`, a file's column, as the table's type `to`. Err when a value does not fit it.
pub(crate) fn cast(array: &ArrayRef, to: &Arrow) -> Result<ArrayRef, String> {
    let fails = arrow_cast::CastOptions {
        safe: false,
        ..Default::default()
    };
    arrow_cast::cast_with_options(array, to, &fails)
        .map_err(|e| format!("cannot read file column of type {} as {to}: {e}", array.data_type()))
}

/// Returns `array` as a column of type `to`. Fields are matched `by`. A struct field `array` lacks takes what `by`
/// gives it, and one `to` lacks is dropped. Any other difference of type is `differ`'s to settle, and Err is `differ`'s.
/// Err too when a struct field of `array` has no key to be matched by.
pub(crate) fn conform(
    array: &ArrayRef,
    to: &Arrow,
    by: &By,
    differ: &impl Fn(&ArrayRef, &Arrow) -> Result<ArrayRef, String>,
) -> Result<ArrayRef, String> {
    if array.data_type() == to {
        return Ok(array.clone());
    }
    match (array.data_type(), to) {
        (Arrow::Struct(_), Arrow::Struct(_)) if *to == variant_group() => {
            parquet_variant::whole(array).map_err(|e| format!("a variant column: {e}"))
        }
        (Arrow::Struct(from), Arrow::Struct(fields)) => {
            let s = array.as_struct();
            // Its values would be lost: no field of `to` matches it.
            if let Some(unkeyed) = from.iter().find(|c| by.key(c).is_none()) {
                return Err(format!("a file's field {} carries no field id", unkeyed.name()));
            }
            let children = (fields.iter())
                .map(
                    |f| match from.iter().position(|c| by.key(c).is_some() && by.key(c) == by.key(f)) {
                        Some(at) => conform(s.column(at), f.data_type(), by, differ),
                        None => by.lacking(f, s.len()),
                    },
                )
                .collect::<Result<Vec<_>, String>>()?;
            let conformed = StructArray::try_new_with_length(fields.clone(), children, s.nulls().cloned(), s.len())
                .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            Ok(Arc::new(conformed))
        }
        // A list's or a map's struct fields are matched as a struct column's are. A cast would match them by place,
        // which could put an old field's values in a new one.
        (Arrow::List(_), Arrow::List(element)) => {
            let list = array.as_list::<i32>();
            let values = conform(list.values(), element.data_type(), by, differ)?;
            let conformed = ListArray::try_new(element.clone(), list.offsets().clone(), values, list.nulls().cloned())
                .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            Ok(Arc::new(conformed))
        }
        (Arrow::Map(..), Arrow::Map(entries, sorted)) => {
            let Arrow::Struct(parts) = entries.data_type() else {
                unreachable!("a map's entries are a struct");
            };
            let map = array.as_map();
            // By place, because a file may give a map's key and value any name, and Delta need not give them field ids.
            let columns = (map.entries().columns().iter().zip(parts))
                .map(|(column, part)| conform(column, part.data_type(), by, differ))
                .collect::<Result<Vec<_>, String>>()?;
            let conformed = StructArray::try_new(parts.clone(), columns, map.entries().nulls().cloned())
                .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            let conformed = MapArray::try_new(
                entries.clone(),
                map.offsets().clone(),
                conformed,
                map.nulls().cloned(),
                *sorted,
            )
            .map_err(|e| format!("a column of type {}: {e}", array.data_type()))?;
            Ok(Arc::new(conformed))
        }
        _ => differ(array, to),
    }
}

/// A column a table fills in for each row that holds null: Iceberg's row lineage, or Delta's row tracking.
#[derive(Clone, Debug)]
pub(crate) struct Inherited {
    /// The column's place in the table's schema.
    pub(crate) column: usize,
    /// What a null takes: `base` plus the row's position in its file, or `base` alone.
    pub(crate) base: i64,
    pub(crate) by_position: bool,
}

/// The number a serialized deletion vector starts with, little-endian. Iceberg's deletion vectors take Delta's format
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#deletion-vector-format).
const DV_MAGIC: u32 = 1681511377;

/// Returns the positions a serialized deletion vector names. The vector is the magic, then a 64-bit Roaring bitmap in
/// its portable format. None when `serialized` is no deletion vector.
pub(crate) fn deleted_positions(serialized: &[u8]) -> Option<RoaringTreemap> {
    let bitmap = serialized.strip_prefix(&DV_MAGIC.to_le_bytes()[..])?;
    RoaringTreemap::deserialize_from(bitmap).ok()
}

/// Returns the `size` bytes of the deletion vector stored at `start` of the object at `path`, which follow a 4-byte
/// big-endian size. None when that size is not `size`.
pub(crate) fn stored_vector(
    objects: &Objects,
    path: &Path,
    start: u64,
    size: u32,
    held: &mut MemoryGrant,
) -> Result<Option<Bytes>, String> {
    let range = start..start + 4 + u64::from(size);
    let bytes = objects
        .ranges(path, std::slice::from_ref(&range), held)?
        .pop()
        .unwrap_or_default();
    Ok((bytes.get(..4) == Some(&size.to_be_bytes()[..])).then(|| bytes.slice(4..)))
}

/// One data file to read.
pub(crate) struct Input {
    pub(crate) path: Path,
    pub(crate) size: u64,
    /// The positions of the file's deleted rows.
    pub(crate) deleted: RoaringTreemap,
    /// The columns whose nulls the file's rows inherit a value for.
    pub(crate) inherited: Vec<Inherited>,
}

/// How a table reads one of its data files.
pub(crate) struct Reading<'a, K> {
    pub(crate) input: &'a Input,
    /// The columns to read, as the table types them.
    pub(crate) schema: &'a Arc<ArrowSchema>,
    /// How the file's columns are matched to `schema`'s.
    pub(crate) by: &'a By,
    /// The most rows a batch holds.
    pub(crate) rows_per_batch: usize,
    /// Whether a timestamp of any unit is read into a timestamp column of the table, one with no zone being in UTC.
    /// Writers store a table's timestamps in units and with zones the table's own type does not name. A rewrite leaves
    /// this off and refuses a file whose timestamps are of another type than the table's. An INT96 timestamp is read as
    /// microseconds with no zone, so a rewrite accepts an INT96 file in a column of that type.
    pub(crate) any_timestamp: bool,
    /// Which rows of a batch of `schema` to keep of those `input` does not delete, or None for all of them.
    pub(crate) kept: K,
    /// The day that counts the file's rows ([`Day::count`]), and their table's sort order; None when nothing counts them.
    pub(crate) counted: Option<(&'a RefCell<Day>, &'a SortOrder)>,
}

impl<K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>> Reading<'_, K> {
    /// Calls `each` with the file's live rows, a batch at a time, as rows of `schema`: neither deleted nor dropped by
    /// `kept`. A batch may be empty. `hold` is told what the read holds, as [`Batches::open`] says. Err when the file
    /// cannot be read or conformed.
    pub(crate) fn rows<E: From<String>>(
        &self,
        objects: &Objects,
        mut hold: impl FnMut(usize) -> Result<(), E>,
        mut each: impl FnMut(RecordBatch) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut live = self.open(objects, &mut hold)?;
        while let Some(batch) = live.next(self, &mut hold)? {
            each(batch)?;
        }
        Ok(())
    }

    /// Opens the file for its live rows to be read as [`Reading::rows`] reads them.
    fn open<'a, E: From<String>>(
        &self,
        objects: &'a Objects,
        hold: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Live<'a>, E> {
        // A column with no key is read, so `conform` refuses the file rather than lose its values.
        let wanted = |column: &Field| {
            let key = self.by.key(column);
            key.is_none() || self.schema.fields().iter().any(|f| self.by.key(f) == key)
        };
        let (path, size) = (&self.input.path, self.input.size);
        let batches = Batches::open(objects, path, size, wanted, self.rows_per_batch, hold)?;
        let uncounted = self.counted.is_some_and(|(day, order)| {
            let footer = Footer::read(batches.footer(), order);
            day.borrow_mut().count(order, footer, size)
        });
        Ok(Live {
            batches,
            table: Arrow::Struct(self.schema.fields().clone()),
            position: 0,
            uncounted,
        })
    }

    /// The live rows of `batch`, whose first row is at position `from` of its file, as rows of `table`.
    fn live(&self, batch: RecordBatch, from: u64, table: &Arrow) -> Result<RecordBatch, String> {
        let batch: ArrayRef = Arc::new(StructArray::from(batch));
        let batch = conform(&batch, table, self.by, &|array, to| match (array.data_type(), to) {
            (Arrow::Timestamp(_, zone), Arrow::Timestamp(unit, _)) if self.any_timestamp => {
                let units = cast(array, &Arrow::Timestamp(*unit, zone.clone()))?;
                // A file's timestamp is in UTC, or has no zone and is read as if it were, so its count stands.
                let zoned = units.into_data().into_builder().data_type(to.clone()).build();
                zoned.map(arrow_array::make_array).map_err(|e| e.to_string())
            }
            _ => self.by.widen(array, to),
        })?;
        let mut columns = batch.as_struct().columns().to_vec();
        for inherited in &self.input.inherited {
            columns[inherited.column] = filled(&columns[inherited.column], inherited, from);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(batch.len()));
        let batch =
            RecordBatch::try_new_with_options(self.schema.clone(), columns, &options).map_err(|e| e.to_string())?;
        let kept = (self.kept)(&batch)?;
        let live: BooleanArray = (0..batch.num_rows())
            .map(|row| {
                let deleted = self.input.deleted.contains(from + row as u64);
                Some(!deleted && kept.as_ref().is_none_or(|k| k.value(row)))
            })
            .collect();
        arrow_select::filter::filter_record_batch(&batch, &live).map_err(|e| e.to_string())
    }
}

/// A file's live rows, read a batch at a time.
struct Live<'a> {
    batches: Batches<'a>,
    /// The table's columns, as a struct.
    table: Arrow,
    /// The place in the file of the next batch's first row.
    position: u64,
    /// Whether [`Reading::counted`] still has to count each batch of its rows.
    uncounted: bool,
}

impl Live<'_> {
    /// The next batch of the file `reading` opened, or None after its last.
    fn next<E: From<String>, K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>>(
        &mut self,
        reading: &Reading<K>,
        hold: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Option<RecordBatch>, E> {
        let Some(batch) = self.batches.next(hold)? else {
            return Ok(None);
        };
        let from = self.position;
        self.position += batch.num_rows() as u64;
        let batch = reading.live(batch, from, &self.table)?;
        if let Some((day, _)) = reading.counted.filter(|_| self.uncounted) {
            day.borrow_mut().add(&batch)?;
        }
        Ok(Some(batch))
    }
}

/// What a rewrite wrote.
pub(crate) struct Rewritten<A> {
    /// The files, none when no input has a live row.
    pub(crate) files: Vec<A>,
    /// The files' size together.
    pub(crate) bytes: u64,
    /// How many of its clusters, from the first, it took: all of them, or, in a merge, as many as [`Rewrite::open`]
    /// takes.
    pub(crate) inputs: usize,
    /// The memory it ran short of, if it is a merge that did ([`Merge::short`]).
    pub(crate) short: Option<ShortMemory>,
    /// Whether memory ran out and ended a row group early.
    pub(crate) ended_early: bool,
}

/// Too little memory for a merge to read `ROOMY_MERGE` clusters like its own at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ShortMemory {
    /// An estimate of the bytes such a merge would hold.
    needs: usize,
    /// The most bytes this one could hold.
    has: usize,
}

/// The rows a merge reads of each input at a time. The fewer the rows, the less memory an input takes, and the more
/// often the merge looks at every input for the next rows.
const MERGED_ROWS: usize = 1024;

/// How many clusters a merge has memory for when a table's rows are rewritten few times. With room for fewer, a row is
/// rewritten more often before its cluster is full.
const ROOMY_MERGE: usize = 10;

/// The sorted file cluster size when the destination sets none.
const DEFAULT_CLUSTER_BYTES: u64 = 100 << 30;

/// The most memory a rewrite's row group uses before it ends, even if the table sets a larger row group size. A rewrite
/// that asked for more memory than the worker has would fail every time. The upload and the inputs use the rest.
fn most_of_row_group(memory: &MemoryAccount) -> usize {
    memory.most() / 4
}

/// A rewrite of data files: their live rows, as rows of `schema` matched by `by`.
pub(crate) struct Rewrite<'a> {
    pub(crate) objects: &'a Objects,
    /// The file the new ones are written beside.
    pub(crate) beside: &'a Path,
    pub(crate) schema: &'a Arc<ArrowSchema>,
    pub(crate) by: &'a By,
    /// The sort order that the new files are in ([`Group::order`]).
    pub(crate) order: &'a SortOrder,
    /// Whether every input is in `order` already, so that they are merged and not sorted.
    pub(crate) in_order: bool,
    pub(crate) run: &'a Run,
    /// The most parts of one file to upload at once, as the destination sets it for the files it writes.
    pub(crate) parts_in_flight: usize,
    /// The destination, as its lines name it.
    pub(crate) subject: &'a str,
}

/// A cluster that a merge reads, one file after another.
struct MergedCluster<'a, K> {
    /// The files not yet read to their end.
    files: VecDeque<(Input, K)>,
    /// The first of `files`, once its reading starts.
    live: Option<Live<'a>>,
    /// The file to read next, when its first row group's fetch has started.
    upcoming: Option<Live<'a>>,
    /// The size of the files without their deleted rows, were every row of a file of one size.
    live_bytes: u64,
    /// The most memory that reading the cluster could need: that of one file, its footer included.
    most_bytes: usize,
    /// How the cluster's rows are spread, deleted ones too; None when one of its files does not say.
    spread: Option<Spread>,
    held: MemoryGrant,
    /// Whether the merge could plan its memory, and so gave this cluster its part. A merge that could not needs the free
    /// memory for its files.
    planned: bool,
    /// The memory of a row group whose fetch started before the merge came to it.
    ahead_held: Option<MemoryGrant>,
}

impl<'a, K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>> MergedCluster<'a, K> {
    /// The next live rows, or None after the cluster's last.
    fn next(&mut self, rewrite: &Rewrite<'a>, files: &RefCell<Files>) -> Result<Option<RecordBatch>, String> {
        while let Some((input, kept)) = self.files.front() {
            let reading = rewrite.reading(input, kept, MERGED_ROWS);
            let mut hold = |bytes: usize| {
                files
                    .borrow_mut()
                    .hold(|_| self.held.resize(bytes.max(self.held.bytes())))
            };
            let file = match self.live.take().or_else(|| self.upcoming.take()) {
                Some(file) => self.live.insert(file),
                None => self.live.insert(reading.open(rewrite.objects, &mut hold)?),
            };
            let decoded = file.batches.decoded_bytes();
            if let Some(batch) = file.next(&reading, &mut |bytes| hold(bytes + decoded))? {
                if self.planned && !self.is_ahead() {
                    self.fetch_ahead(rewrite)?;
                }
                return Ok(Some(batch));
            }
            self.live = None;
            self.files.pop_front();
        }
        Ok(None)
    }

    /// Whether the merge has started to fetch the row group after the one it reads.
    fn is_ahead(&self) -> bool {
        self.upcoming.is_some() || self.live.as_ref().is_some_and(|file| file.batches.is_ahead())
    }

    /// Starts to fetch the row group after the one the merge reads, if memory is free for it.
    fn fetch_ahead(&mut self, rewrite: &Rewrite<'a>) -> Result<(), String> {
        self.ahead_held = None;
        // As much again stays free, for what the merge uses beyond its plan.
        if let Ok(Some(mut free)) = rewrite.objects.memory.try_take(2 * self.most_bytes) {
            if !self.live.as_mut().is_some_and(|file| file.batches.fetch_ahead()) {
                self.open_ahead(1, rewrite)?;
            }
            self.ahead_held = self.is_ahead().then(|| free.split(self.most_bytes));
        }
        Ok(())
    }

    /// Opens the file at index `at` among those not yet read to the end, and starts to fetch its first row group. If
    /// the file cannot be opened, the merge fails here, before it comes to the file.
    fn open_ahead(&mut self, at: usize, rewrite: &Rewrite<'a>) -> Result<(), String> {
        if let Some((input, kept)) = self.files.get(at) {
            let reading = rewrite.reading(input, kept, MERGED_ROWS);
            let mut file = reading.open(rewrite.objects, &mut |_| Ok::<_, String>(()))?;
            file.batches.fetch_ahead();
            self.upcoming = Some(file);
        }
        Ok(())
    }
}

/// The inputs that a merge takes.
struct Merge<'a, K> {
    clusters: Vec<MergedCluster<'a, K>>,
    /// The memory held for the file it writes.
    file_held: MemoryGrant,
    /// Whether that covers the rows that wait to be encoded on other threads ([`FileWriter::write_beside`]).
    beside: bool,
    /// The memory it ran short of, when that left out inputs and it had room for fewer than `ROOMY_MERGE`.
    short: Option<ShortMemory>,
}

impl Rewrite<'_> {
    /// Writes the rows of `inputs` to new files, each through a writer from `writer`. `inputs` gives each cluster as
    /// the rewrite comes to it, each of its files with which of its rows to keep ([`Reading::kept`]), and `added` gives
    /// what the table's format adds for a file written. A file ends once it reaches twice the target size. Merged
    /// inputs make the files of one cluster, all of one size, as near to the target as an even split gives. Inputs read
    /// one after another make one file, or several when it would pass that limit. When the writer sorts its rows, they
    /// make a file for each row group, so that each is sorted as a whole. Those that are full are finished on other
    /// threads while cores and memory are free for them. A file whose rows did not come out on the curve is copied to a
    /// name that does not say so. Err when an input cannot be read or conformed, or a file cannot be written.
    pub(crate) fn write<A, K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>>(
        &self,
        mut inputs: impl ExactSizeIterator<Item = Result<Cluster<(Input, K)>, String>>,
        writer: impl Fn() -> FileWriter,
        added: impl Fn(DataFile) -> Result<A, String>,
    ) -> Result<Rewritten<A>, String> {
        let sorter = self.order.applied().map(|_| Sorter::new(self.order, self.schema));
        let sorter = sorter.transpose()?.map(Arc::new);
        // Inputs that are in order are merged, and the rows of any others are sorted as they are written.
        let (merger, sorter) = match self.in_order {
            true => (sorter, None),
            false => (None, sorter),
        };
        let writer = |merge| match &sorter {
            Some(sorter) => writer().spread_over(self.order, merge).sorted_by(sorter.clone()),
            None => writer().spread_over(self.order, merge),
        };
        let Merge {
            mut clusters,
            file_held,
            beside,
            short,
        } = match merger {
            Some(_) => self.open(inputs.by_ref(), &writer(None))?,
            None => Merge {
                clusters: Vec::new(),
                file_held: self.objects.memory.grant(),
                beside: false,
                short: None,
            },
        };
        // An even split of the merged inputs' bytes, so that no file is small.
        let merged = clusters.iter().map(|cluster| cluster.live_bytes).sum::<u64>();
        let most_files = ((merged + self.run.target / 2) / self.run.target).max(1);
        let file_bytes = merged / most_files;
        let spread = Spread::sum(self.order, clusters.iter_mut().map(|cluster| cluster.spread.take()))
            .filter(|_| merger.is_some());
        let files = RefCell::new(Files::new(file_held));
        let most_in_progress = most_of_row_group(&self.objects.memory);
        let mut threads = SpareThreads::default();
        let cluster = merger.as_ref().map(|_| objects::object_id());
        let mut write = |batch: RecordBatch| -> Result<(), String> {
            if batch.num_rows() == 0 {
                return Ok(());
            }
            let files = &mut *files.borrow_mut();
            let mut file = match files.open.take() {
                Some(file) => file,
                None => {
                    let in_cluster =
                        (cluster.as_ref()).map(|id| name_in_cluster(id, files.done.len(), self.order.ranges_id()));
                    self.new_file(
                        writer(spread.clone()),
                        &in_cluster.unwrap_or_else(|| name_alone(Some(self.order))),
                        most_in_progress,
                    )?
                }
            };
            let threads = match file.encoder.writer.is_sorted() {
                true => threads.count(files.finishing.len() + 1),
                false if beside => threads.count(batch.num_columns()),
                false => 0,
            };
            let row_group_full = file.write(batch, threads, most_in_progress)?;
            let mut file = files.hold_open(file)?;
            // The rows may take more bytes than in the inputs, so the last file of the split has a limit too.
            let most = match (files.done.len() as u64) + 1 < most_files {
                true => file_bytes,
                false => 2 * self.run.target,
            };
            let full = match file.encoder.writer.is_sorted() {
                true => row_group_full,
                false => file
                    .encoder
                    .writer
                    .is_full(|writer| writer.bytes_written() as u64 >= most),
            };
            if !full {
                files.open = Some(file);
                return Ok(());
            }
            files.take_finished(false)?;
            let next = (file.encoder.writer.is_sorted() && files.finishing.len() < threads)
                .then(|| self.objects.memory.try_take(files.held.bytes()));
            match next {
                Some(Ok(Some(next))) => {
                    let held = std::mem::replace(&mut files.held, next);
                    let finish = move || {
                        let _held = held;
                        file.finish()
                    };
                    files.finishing.push(sync::spawn_joined("smeltr-file-finisher", finish));
                }
                _ => {
                    files.done.push(file.finish()?);
                    files.held.resize(files.planned)?;
                }
            }
            Ok(())
        };
        let (inputs, sorted) = match &merger {
            Some(sorter) => {
                let inputs = clusters.len();
                (
                    inputs,
                    sorter.merge(inputs, |at| clusters[at].next(self, &files), &mut write)?,
                )
            }
            None => {
                let mut taken = Vec::new();
                let mut taken_bytes = 0;
                // Every input's deletes are read before any file being finished holds memory that reading them could need.
                for cluster in inputs {
                    let cluster = cluster?;
                    taken_bytes += cluster.iter().map(|(input, _)| input.size).sum::<u64>();
                    taken.push(cluster);
                    if taken_bytes >= self.run.target {
                        break;
                    }
                }
                let read = taken.len();
                for (input, kept) in taken.into_iter().flatten() {
                    let mut held = self.objects.memory.grant();
                    let hold = |bytes| files.borrow_mut().hold(|_| held.resize(bytes));
                    self.reading(&input, &kept, table::ROWS_PER_BATCH)
                        .rows(self.objects, hold, &mut write)?;
                }
                (read, writer(None).is_sorted())
            }
        };
        let mut files = files.into_inner();
        if let Some(file) = files.open.take() {
            files.done.push(file.finish()?);
        }
        files.take_finished(true)?;
        if !sorted && self.order.ranges.is_some() {
            for file in &mut files.done {
                let key = self.key(&name_alone(None));
                let (from, to) = (Path::from(file.path.as_str()), Path::from(key.as_str()));
                let copied = self.objects.store.copy(&from, &to);
                files::wait(&self.objects.runtime, self.objects.stall_after, copied)?;
                file.path = key;
            }
        }
        let order = Some(self.order).filter(|order| sorted && order.applied().is_some());
        let bytes = files.done.iter().map(|file| file.size_bytes).sum();
        let written = files.done.into_iter().map(|file| {
            added(DataFile {
                sort_order: order.cloned(),
                ..file
            })
        });
        Ok(Rewritten {
            files: written.collect::<Result<_, _>>()?,
            bytes,
            inputs,
            short,
            ended_early: files.ended_early,
        })
    }

    /// Takes as many of the first `inputs` as one merge reads, with a part of one file of each in memory at once.
    /// Returns them with the memory held for the file that `writer` writes. A merge takes at least two inputs. It takes
    /// more until they add up to the size of a sorted file cluster, while they and the file still fit in the most
    /// memory the account could ever hold. When they do not all fit, it leaves out the last ones that are larger than
    /// all before them together, as [`to_merge`] does. It asks for that memory in one request. Err when that memory is
    /// not free now.
    fn open<K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>>(
        &self,
        mut inputs: impl ExactSizeIterator<Item = Result<Cluster<(Input, K)>, String>>,
        writer: &FileWriter,
    ) -> Result<Merge<'_, K>, String> {
        let memory = &self.objects.memory;
        let (given, held) = (inputs.len(), memory.held());
        // The row group in progress and what its columns use. In the upload, also the row group before it and a part that
        // is not full yet.
        let row_group = writer.row_group_room().min(most_of_row_group(memory));
        let file_holds = 2 * row_group + writer.planned_bytes() + PART_BYTES;
        let room = || memory.largest().saturating_sub(memory.held());
        let mut needed = file_holds;
        let mut clusters: Vec<MergedCluster<K>> = Vec::new();
        let mut live_bytes = 0;
        while clusters.len() < 2 || (live_bytes < self.run.cluster_bytes && needed <= room()) {
            let Some(files) = inputs.next() else {
                break;
            };
            let mut cluster = MergedCluster {
                files: files?.into(),
                live: None,
                upcoming: None,
                live_bytes: 0,
                most_bytes: 0,
                spread: Spread::new(self.order),
                held: memory.grant(),
                planned: false,
                ahead_held: None,
            };
            for (input, kept) in &cluster.files {
                let mut footer_held = memory.grant();
                let hold = &mut |bytes| footer_held.resize(bytes);
                let reading = Reading {
                    counted: None,
                    ..self.reading(input, kept, MERGED_ROWS)
                };
                let file = reading.open(self.objects, hold)?.batches;
                let rows = file.rows().max(1);
                let live = rows.saturating_sub(input.deleted.len());
                // At most the file's size, because no more rows are live than it has.
                cluster.live_bytes += (u128::from(input.size) * u128::from(live) / u128::from(rows)) as u64;
                cluster.most_bytes = cluster.most_bytes.max(file.most_bytes());
                let footer = Footer::read(file.footer(), self.order);
                cluster.spread = Spread::sum(self.order, [cluster.spread, footer.map(|footer| footer.spread)]);
            }
            needed += cluster.most_bytes;
            live_bytes += cluster.live_bytes;
            clusters.push(cluster);
        }
        let too_many = needed > room();
        let most_of_one = clusters.iter().map(|cluster| cluster.most_bytes).max();
        while clusters.len() > 2 && needed > room() {
            needed -= clusters.pop().map_or(0, |cluster| cluster.most_bytes);
        }
        let short = (too_many && clusters.len() < given.min(ROOMY_MERGE)).then(|| ShortMemory {
            needs: held + file_holds + ROOMY_MERGE * most_of_one.unwrap_or(0),
            has: memory.largest(),
        });
        // Without the inputs left out, the merge may no longer double its largest one.
        while let [before @ .., last] = &clusters[..]
            && too_many
            && before.len() >= 2
            && last.live_bytes > before.iter().map(|cluster| cluster.live_bytes).sum()
        {
            needed -= last.most_bytes;
            clusters.pop();
        }
        let (mut planned, mut beside) = (memory.grant(), false);
        // Two files are merged even where the most they could use can never fit. Then each takes what it uses.
        if needed <= room() {
            planned.take_more(needed)?;
            for cluster in &mut clusters {
                cluster.held = planned.split(cluster.most_bytes);
                cluster.planned = true;
                // The merge begins with a row group of every cluster, so they are fetched at the same time.
                cluster.open_ahead(0, self)?;
            }
            // Taken before any memory to fetch ahead with. A merge without it encodes on its own thread.
            beside = matches!(planned.try_take_more(writer.blocks_bytes()), Ok(true));
        }
        Ok(Merge {
            clusters,
            file_held: planned,
            beside,
            short,
        })
    }

    /// The key of a new file named `name`.
    fn key(&self, name: &str) -> String {
        match self.beside.as_ref().rsplit_once('/') {
            Some((folder, _)) => format!("{folder}/{name}.parquet"),
            None => format!("{name}.parquet"),
        }
    }

    /// Starts a new file named `name`, written through `writer`. Its row groups end at `most_in_progress` bytes or
    /// sooner.
    fn new_file(
        &self,
        writer: FileWriter,
        name: &str,
        most_in_progress: usize,
    ) -> Result<OpenFile<ParquetEncoder>, String> {
        let path = self.key(name);
        // No more parts than one row group makes, which is what the upload has room for (`Rewrite::open`).
        let row_group = writer.row_group_room().min(most_in_progress);
        let parts = self.parts_in_flight.min(row_group / PART_BYTES).max(1);
        let upload = self.objects.upload(&path, parts, self.subject)?;
        Ok(OpenFile::new(writer, upload, path))
    }

    /// How `input` is read, of which `kept` says the rows to keep. The run's day counts its rows.
    fn reading<'a, K>(&'a self, input: &'a Input, kept: &'a K, rows_per_batch: usize) -> Reading<'a, &'a K> {
        Reading {
            input,
            schema: self.schema,
            by: self.by,
            rows_per_batch,
            any_timestamp: false,
            kept,
            counted: Some((&self.run.day, self.order)),
        }
    }
}

/// The files a rewrite writes.
struct Files {
    /// The file being written, except while a batch is added to it.
    open: Option<OpenFile<ParquetEncoder>>,
    /// The memory held for the file being written, and how much of it was planned.
    held: MemoryGrant,
    planned: usize,
    done: Vec<DataFile>,
    /// Those that other threads finish. Each thread holds its file's memory until it ends.
    finishing: Vec<JoinHandle<Result<DataFile, String>>>,
    /// Whether memory ran out and ended a row group early.
    ended_early: bool,
}

impl Files {
    /// No files yet. The first file written takes `held`.
    fn new(held: MemoryGrant) -> Files {
        Files {
            open: None,
            planned: held.bytes(),
            held,
            done: Vec::new(),
            finishing: Vec::new(),
            ended_early: false,
        }
    }

    /// Moves the files that other threads have finished to `done`. With `all`, it waits for every one of them.
    fn take_finished(&mut self, all: bool) -> Result<(), String> {
        for file in self.finishing.extract_if(.., |file| all || file.is_finished()) {
            self.done.push(sync::joined(file)?);
        }
        Ok(())
    }

    /// Takes memory with `take`. When it is not free, waits for the files being finished, which hold some, and then
    /// ends the row group of the file being written. A file that sorts its rows has only one row group.
    fn hold(&mut self, mut take: impl FnMut(&mut Files) -> Result<(), String>) -> Result<(), String> {
        if take(self).is_ok() {
            return Ok(());
        }
        self.take_finished(true)?;
        let refused = take(self);
        match &mut self.open {
            Some(file) if refused.is_err() && !file.encoder.writer.is_sorted() => {
                files::upload_taken(file)?;
                self.held.resize(file.holds().max(self.planned))?;
                self.ended_early = true;
                take(self)
            }
            _ => refused,
        }
    }

    /// Holds the memory of `file`, the one being written, and returns `file`.
    fn hold_open(&mut self, file: OpenFile<ParquetEncoder>) -> Result<OpenFile<ParquetEncoder>, String> {
        self.open = Some(file);
        self.hold(|files| {
            let holds = files.open.as_ref().map_or(0, OpenFile::holds);
            files.held.resize(holds.max(files.held.bytes()))
        })?;
        Ok(self.open.take().expect("the file it was given"))
    }
}

impl OpenFile<ParquetEncoder> {
    /// Starts the file `path`, written through `writer` and sent to `upload`. Its partition is left empty. Delta and
    /// Iceberg each fill in a data file's partition.
    pub(crate) fn new(writer: FileWriter, upload: Upload, path: String) -> OpenFile<ParquetEncoder> {
        let encoder = Box::new(ParquetEncoder {
            writer,
            // Only a destination reads it, to size its buffer.
            most_codec_bytes: Arc::default(),
        });
        OpenFile {
            encoder,
            upload,
            path,
            partition: Partition::default(),
            uploaded: 0,
        }
    }

    /// Writes `batch`. Returns whether it filled the row group in progress, which is full at `most_in_progress` bytes,
    /// or at the writer's own limit if that is lower. A full row group ends here, except when the writer sorts its rows:
    /// then the caller must end the whole file.
    pub(crate) fn write(
        &mut self,
        batch: RecordBatch,
        threads: usize,
        most_in_progress: usize,
    ) -> Result<bool, String> {
        let writer = &mut self.encoder.writer;
        writer.check_shreds(&batch)?;
        writer.write_beside(batch, threads);
        let full = writer.is_full(|writer| {
            let in_progress = writer.in_progress_bytes();
            // A sorted file gets twice `most_in_progress`, for its rows and their copy. Whatever else sorting them takes
            // comes out of that.
            let sorting = (in_progress + writer.sorting_bytes()) / 2;
            writer.row_group_room() == 0 || in_progress.max(sorting) >= most_in_progress
        });
        if full && !writer.is_sorted() {
            files::upload_taken(self)?;
        }
        Ok(full)
    }

    /// The memory it holds.
    pub(crate) fn holds(&self) -> usize {
        self.encoder.writer.memory_bytes() + self.upload.pending()
    }

    /// Ends the file and its upload. The file is in the store once this returns.
    pub(crate) fn finish(self) -> Result<DataFile, String> {
        let (file, upload) = files::seal(self)?;
        upload.finish()?;
        Ok(file)
    }
}

/// Returns `column`, a 64-bit integer column, with its nulls filled as `inherited` says, for rows from position `from`
/// of their file on.
fn filled(column: &ArrayRef, inherited: &Inherited, from: u64) -> ArrayRef {
    let longs = column.as_primitive::<Int64Type>();
    let values: Int64Array = (0..longs.len())
        .map(|row| match longs.is_valid(row) {
            true => Some(longs.value(row)),
            false if inherited.by_position => Some(inherited.base + (from + row as u64) as i64),
            false => Some(inherited.base),
        })
        .collect();
    Arc::new(values)
}

#[cfg(test)]
mod tests {
    use arrow_array::StringArray;
    use object_store::ObjectStoreExt;

    use super::*;
    use crate::io::parquet::RowGroups;
    use crate::io::table::ROW_GROUPS;

    #[test]
    fn variants_another_engine_shredded_are_made_whole() {
        use ::parquet_variant::{Variant, VariantBuilderExt};
        use parquet_variant_compute::{VariantArray, VariantArrayBuilder, shred_variant};
        let mut variants = VariantArrayBuilder::new(4);
        // `a` fits its typed column, and `b` stays in the value beside it.
        (variants.new_object().with_field("a", 1i64).with_field("b", "x")).finish();
        // `a` does not fit it.
        variants.new_object().with_field("a", "one").finish();
        variants.append_variant(Variant::from("no object"));
        variants.append_null();
        let variants = variants.build();
        let a = Arrow::Struct(vec![Field::new("a", Arrow::Int64, true)].into());
        let shredded: ArrayRef = Arc::new(shred_variant(&variants, &a).unwrap().into_inner());
        assert!(shredded.as_struct().column_by_name("typed_value").is_some());

        for by in [
            By::Name {
                initial: HashMap::new(),
            },
            By::FieldId {
                initial: HashMap::new(),
            },
        ] {
            let whole = by.conform(&shredded, &variant_group()).unwrap();
            assert_eq!(whole.data_type(), &variant_group());
            let whole = VariantArray::try_new(&whole).unwrap();
            assert!(whole.iter().eq(variants.iter()), "{by:?}");
        }
    }

    #[test]
    fn a_worn_file_of_any_size_is_rewritten_even_alone() {
        let worn = |file: &&str| file.starts_with("worn");
        let files = [
            ("a", 200, 1, "worn large"),
            ("a", 200, 2, "large"),
            ("b", 10, 3, "worn small"),
            // A worn file joins the small files of its partition, up to the target, and comes after them.
            ("c", 80, 4, "worn 1"),
            ("c", 10, 5, "small 1"),
            ("c", 90, 6, "worn 2"),
            ("c", 5, 7, "small 2"),
            // A small file that is worn waits for the next one, as any small file does.
            ("d", 40, 8, "worn 3"),
            ("d", 70, 9, "small 3"),
        ];
        assert_eq!(
            grouped(files, 100, Maintenance::Daily, &as_written(), worn),
            [
                vec!["worn large"],
                vec!["worn small"],
                vec!["small 1", "small 2", "worn 1"],
                vec!["worn 2"],
                vec!["worn 3", "small 3"]
            ]
        );
        // Where no file is small, each worn file is rewritten alone.
        assert_eq!(
            grouped(files, 4, Maintenance::Daily, &as_written(), worn),
            [["worn large"], ["worn small"], ["worn 1"], ["worn 2"], ["worn 3"]]
        );
    }

    #[test]
    fn a_file_is_worn_daily_once_more_than_5_percent_of_its_rows_are_deleted() {
        for (deleted, rows, expected) in [
            (5, 100, false),
            (6, 100, true),
            (1, 20, false),
            (1, 19, true),
            (0, 1, false),
        ] {
            let worn = |maintenance| worn(maintenance, deleted, rows);
            assert_eq!(worn(Maintenance::Daily), expected, "{deleted} of {rows}");
            assert!(!worn(Maintenance::Hourly), "{deleted} of {rows}");
        }
    }

    #[test]
    fn small_files_are_rewritten_by_partition_hourly_once_they_fill_the_target_and_daily_once_there_are_two() {
        let files = [
            // Small, filling the target of 100 between them.
            ("a", 40, 1, "a1"),
            ("a", 30, 2, "a2"),
            ("a", 20, 3, "a3"),
            ("a", 10, 4, "a4"),
            // Not small.
            ("a", 75, 5, "a5"),
            // Two small files short of the target.
            ("b", 10, 1, "b1"),
            ("b", 20, 2, "b2"),
            // A small file alone.
            ("c", 10, 1, "c1"),
        ];
        assert_eq!(
            grouped(files, 100, Maintenance::Hourly, &as_written(), |_| false),
            [vec!["a1", "a2", "a3", "a4"]]
        );
        assert_eq!(
            grouped(files, 100, Maintenance::Daily, &as_written(), |_| false),
            [vec!["a1", "a2", "a3", "a4"], vec!["b1", "b2"]]
        );
        // A group closes before the file that would take it past the target, and a file left alone stays.
        let files = [("a", 60, 1, "a1"), ("a", 60, 2, "a2"), ("a", 60, 3, "a3")];
        assert_eq!(
            grouped(files, 100, Maintenance::Hourly, &as_written(), |_| false),
            [vec!["a1", "a2"]]
        );
        // Where one file is worth rewriting, it is due daily, and is taken from the end of a larger group too.
        let files = files.into_iter().chain([("b", 10, 1, "b1"), ("c", 80, 1, "c1")]);
        assert_eq!(
            grouped(
                files.clone(),
                100,
                Maintenance::Daily,
                &(by_v(), FileOrder::Unknown),
                |_| false
            ),
            [vec!["a1"], vec!["a2"], vec!["a3"], vec!["b1"]]
        );
        assert_eq!(
            grouped(files, 100, Maintenance::Hourly, &(by_v(), FileOrder::Unknown), |_| {
                false
            }),
            [vec!["a1"], vec!["a2"], vec!["a3"]]
        );
    }

    #[test]
    fn a_partition_s_small_files_to_merge_are_one_group_of_any_size() {
        let files = [
            ("a", 60, 3, "a3"),
            ("a", 60, 1, "a1"),
            ("a", 60, 2, "a2"),
            // Not small, and worn: rewritten, but apart from the small ones.
            ("a", 90, 0, "a0 worn"),
            // Not small.
            ("a", 75, 4, "a4"),
            ("b", 40, 1, "b1"),
            ("b", 40, 2, "b2"),
            ("c", 10, 1, "c1"),
        ];
        let groups = |maintenance| {
            let worn = |name: &&str| maintenance == Maintenance::Daily && name.ends_with("worn");
            grouped(files, 100, maintenance, &(by_v(), FileOrder::Table), worn)
        };
        assert_eq!(
            groups(Maintenance::Hourly),
            [["a1", "a2", "a3"]],
            "b's do not add up to the target"
        );
        assert_eq!(
            groups(Maintenance::Daily),
            [vec!["a1", "a2", "a3"], vec!["a0 worn"], vec!["b1", "b2"]]
        );
    }

    /// A table with no sort order, and the order its files are in.
    fn as_written() -> (SortOrder, FileOrder) {
        (SortOrder::default(), FileOrder::Unknown)
    }

    fn by_v() -> SortOrder {
        crate::io::sort::tests::ascending(1, &["v"])
    }

    /// The names in each group of [`Run::rewrites`], with clusters of the target size, for a table of a sort order whose
    /// files are all in one order.
    fn grouped(
        files: impl IntoIterator<Item = (&'static str, u64, i32, &'static str)>,
        target: u64,
        maintenance: Maintenance,
        (order, file_order): &(SortOrder, FileOrder),
        worn: impl Fn(&&'static str) -> bool,
    ) -> Vec<Vec<&'static str>> {
        let run = Run::new(target, target, Day::default());
        let groups = run.rewrites(files, maintenance, order, |_| file_order.clone(), worn, |file| file);
        groups.into_iter().map(|group| group.clusters.concat()).collect()
    }

    /// The name of the file at place `at` of the cluster numbered `cluster`.
    fn member(cluster: u32, at: usize) -> String {
        format!("a/{}.parquet", name_in_cluster(&format!("{cluster:032x}"), at, None))
    }

    #[test]
    fn only_the_name_a_merge_gives_a_file_places_it_in_a_cluster() {
        let (id, ranges) = (objects::object_id(), objects::object_id());
        let order = SortOrder::default();
        for at in [0, 7, 12] {
            for ranges in [None, Some(ranges.as_str())] {
                let path = format!("s3://b/t/host=a-1/{}.parquet", name_in_cluster(&id, at, ranges));
                let place = place_in_cluster(&path).unwrap();
                assert_eq!((place.cluster, place.at, place.ranges), (id.as_str(), at, ranges));
                assert_eq!(
                    file_order(&order, &path, || true),
                    FileOrder::Unknown,
                    "a table with no sort order"
                );
            }
        }
        let others = [
            // A file that a destination writes, and one name with more to it.
            format!("{id}.parquet"),
            format!("{id}-0-{id}-0.parquet"),
            format!("{id}-0-x.parquet"),
            format!("{id}-0.avro"),
            // iceberg-rust's count.
            format!("{id}-00001.parquet"),
            format!("{id}-+1.parquet"),
            format!(
                "{}-1.parquet",
                id.to_uppercase().replace(|c: char| c.is_ascii_digit(), "A")
            ),
            // Spark's names, in Iceberg and Delta.
            "00000-1-6a2f1c3e-8d4a-4b7e-9f1d-2a5b8c7e4d10-00001.parquet".into(),
            "part-00000-2dd664f9-d2c4-4ffe-878f-c6c70c1fb0cb-c000.snappy.parquet".into(),
        ];
        for name in others {
            assert!(place_in_cluster(&name).is_none(), "{name}");
        }
    }

    /// The groups of a partition's sorted `files`, each with its size, its cluster's number and its place there.
    fn merges(files: &[(u64, u32, usize)], cluster_bytes: u64, maintenance: Maintenance) -> Vec<Vec<Vec<String>>> {
        let files = (files.iter()).map(|&(bytes, cluster, at)| ((), bytes, cluster, member(cluster, at)));
        let worn = |file: &String| maintenance == Maintenance::Daily && *file == member(9, 1);
        let run = Run::new(100, cluster_bytes, Day::default());
        let groups = run.rewrites(files, maintenance, &by_v(), |_| FileOrder::Table, worn, |file| file);
        groups.into_iter().map(|group| group.clusters).collect()
    }

    #[test]
    fn a_cluster_is_merged_again_once_the_smaller_ones_hold_as_much() {
        let cluster = |number, files| (0..files).map(|at| member(number, at)).collect::<Vec<_>>();
        // Small files of 60 and 60, a cluster of 200 whose second file comes first, and a full one of 800.
        let mut files = vec![(100, 3, 1), (100, 3, 0), (60, 1, 0), (60, 2, 0)];
        files.extend((0..8).map(|at| (100, 9, at)));
        let small = vec![cluster(1, 1), cluster(2, 1)];
        assert_eq!(
            merges(&files, 1000, Maintenance::Hourly),
            std::slice::from_ref(&small),
            "120 is less than 200"
        );
        // A second cluster of 200: all before it add up to 320.
        files.extend([(100, 4, 0), (100, 4, 1)]);
        let grown = [small.clone(), vec![cluster(3, 2), cluster(4, 2)]].concat();
        assert_eq!(merges(&files, 1000, Maintenance::Hourly), std::slice::from_ref(&grown));
        // The daily run rewrites a worn file of a full cluster alone.
        assert_eq!(
            merges(&files, 1000, Maintenance::Daily),
            [grown, vec![vec![member(9, 1)]]]
        );
        // Clusters of one full-size file never grow.
        assert_eq!(merges(&files, 100, Maintenance::Hourly), [small]);
    }

    #[test]
    fn a_run_merges_every_small_file_and_no_more_of_the_others_than_fill_a_cluster() {
        let full_size: Vec<_> = (0..50).map(|cluster| (100, cluster, 0)).collect();
        let [group] = <[_; 1]>::try_from(merges(&full_size, 1000, Maintenance::Hourly)).unwrap();
        assert_eq!(
            group.len(),
            10,
            "the files of an earlier release grow a cluster at a time"
        );
        let small: Vec<_> = (0..50).map(|cluster| (50, cluster, 0)).collect();
        let [group] = <[_; 1]>::try_from(merges(&small, 1000, Maintenance::Hourly)).unwrap();
        assert_eq!(group.len(), 50);
        // Small files that add up to twice the size of a cluster do not keep the others from growing.
        let clusters = (50..53).flat_map(|cluster| (0..5).map(move |at| (100, cluster, at)));
        let files: Vec<_> = (0..40).map(|cluster| (50, cluster, 0)).chain(clusters).collect();
        let [group] = <[_; 1]>::try_from(merges(&files, 1000, Maintenance::Hourly)).unwrap();
        assert_eq!(group.len(), 40 + 2, "two clusters of 500 fill one of 1000");
    }

    #[test]
    fn clusters_grow_until_they_are_full_and_a_row_is_rewritten_few_times() {
        const FULL: u64 = 3200;
        for (hourly, falls) in [(100, false), (130, false), (300, false), (300, true)] {
            let mut files: Vec<(u64, u32, usize)> = Vec::new();
            let (mut arrived, mut written, mut next) = (0, 0, 0);
            for hour in 0..1000 {
                let bytes = if falls { hourly - hour / 5 } else { hourly };
                files.push((bytes, next, 0));
                next += 1;
                arrived += bytes;
                for group in merges(&files, FULL, Maintenance::Hourly) {
                    let merged = group.concat();
                    let size = |file: &(u64, u32, usize)| merged.contains(&member(file.1, file.2)).then_some(file.0);
                    let bytes: u64 = files.iter().filter_map(size).sum();
                    files.retain(|file| size(file).is_none());
                    written += bytes;
                    let count = bytes / 100;
                    files.extend((0..count).map(|at| (bytes / count, next, at as usize)));
                    next += 1;
                }
            }
            let mut sizes: BTreeMap<u32, u64> = BTreeMap::new();
            files
                .iter()
                .for_each(|(bytes, cluster, _)| *sizes.entry(*cluster).or_default() += bytes);
            let partial = sizes.values().filter(|bytes| **bytes < three_quarters(FULL)).count();
            assert!(partial <= 6, "{hourly}: {partial} clusters are not full");
            assert!(written <= 5 * arrived, "{hourly}: {written} written for {arrived}");
        }
    }

    /// Runs `groups` against a target of 100. A rewrite takes up to `most` files into one of 40 bytes, and fails on a
    /// file named `bad`. Gives what it returned and each commit's replacements.
    fn run_of(groups: &[&[&'static str]], most: usize) -> (Result<usize, String>, Vec<Vec<Vec<&'static str>>>) {
        let mut commits = Vec::new();
        let ran = run(
            &mut commits,
            (groups.iter())
                .map(|group| Group::new(group.iter().map(|&file| vec![file]).collect(), Onto::Table))
                .collect(),
            100,
            |file| file.starts_with("worn"),
            |_, group| match group.clusters.concat().contains(&"bad") {
                true => Err("bad".to_string()),
                false => Ok(Rewritten {
                    files: vec![()],
                    bytes: 40,
                    inputs: group.clusters.len().min(most),
                    short: None,
                    ended_early: false,
                }),
            },
            |commits, batch| {
                let replaced: Vec<_> = batch.into_iter().map(|made| made.replaced).collect();
                let count = replaced.len();
                commits.push(replaced);
                Ok(count)
            },
        );
        (ran, commits)
    }

    #[test]
    fn a_group_is_rewritten_until_no_file_or_one_that_is_not_worn_is_left() {
        let group: &[&str] = &["a1", "a2", "a3", "a4", "a5"];
        assert_eq!(run_of(&[group], 5), (Ok(1), vec![vec![group.to_vec()]]));
        assert_eq!(
            run_of(&[group], 2),
            (Ok(2), vec![vec![vec!["a1", "a2"], vec!["a3", "a4"]]]),
            "a5 waits for the next run"
        );
        let left = Group::new(vec![vec!["a1"], vec!["a2"], vec!["b1", "worn", "b2"]], Onto::Table);
        let mut taken: Vec<Vec<&str>> = Vec::new();
        let rewrite = |_: &mut _, group: &Group<&str>| {
            Ok(Rewritten {
                files: vec![()],
                bytes: 40,
                inputs: group.clusters.len().min(2),
                short: None,
                ended_early: false,
            })
        };
        let commit = |taken: &mut Vec<Vec<&str>>, batch: Vec<Replacement<&'static str, ()>>| {
            taken.extend(batch.into_iter().map(|made| made.replaced));
            Ok(0)
        };
        run(&mut taken, vec![left], 100, |file| *file == "worn", rewrite, commit).unwrap();
        assert_eq!(taken, [vec!["a1", "a2"], vec!["worn"]], "the rest of its cluster waits");
        assert_eq!(
            run_of(&[&["a1", "a2", "worn"]], 2),
            (Ok(2), vec![vec![vec!["a1", "a2"], vec!["worn"]]])
        );
        assert_eq!(run_of(&[&["a1"]], 2), (Ok(1), vec![vec![vec!["a1"]]]), "a file to sort");
    }

    #[test]
    fn replacements_are_committed_whole_each_time_they_add_up_to_the_target_whatever_group_fails() {
        let (ran, commits) = run_of(&[&["a1", "a2"], &["bad", "b2"], &["c1"], &["d1", "d2"], &["e1"]], 2);
        assert_eq!(ran, Err("bad".to_string()));
        assert_eq!(
            commits,
            [vec![vec!["a1", "a2"], vec!["c1"], vec!["d1", "d2"]], vec![vec!["e1"]]]
        );
    }

    #[test]
    fn a_partition_s_files_are_grouped_in_the_order_they_were_written() {
        let files = [
            ("a", 60, 5, "a5"),
            ("a", 10, 4, "a4"),
            ("a", 60, 1, "a1"),
            ("a", 10, 6, "a6"),
            ("b", 60, 3, "b3"),
            ("a", 60, 3, "a3"),
            ("b", 10, 1, "b1"),
            ("a", 10, 2, "a2"),
        ];
        assert_eq!(
            grouped(files, 100, Maintenance::Daily, &as_written(), |_| false),
            [vec!["a1", "a2"], vec!["a3", "a4"], vec!["a5", "a6"], vec!["b1", "b3"]]
        );
    }

    /// Larger than any file the tests write.
    const TARGET: u64 = 1 << 40;

    type Kept = fn(&RecordBatch) -> Result<Option<BooleanArray>, String>;

    /// `inputs`, as a rewrite that keeps every live row takes them.
    fn all(inputs: &[Input]) -> impl ExactSizeIterator<Item = Result<Cluster<(Input, Kept)>, String>> {
        (inputs.iter()).map(|input| Ok(vec![(copy(input), (|_| Ok(None)) as Kept)]))
    }

    /// The one file `rewritten` wrote.
    fn one(rewritten: Rewritten<DataFile>) -> DataFile {
        let [file] = <[DataFile; 1]>::try_from(rewritten.files).expect("one file");
        assert_eq!(rewritten.bytes, file.size_bytes);
        file
    }

    fn copy(input: &Input) -> Input {
        Input {
            path: input.path.clone(),
            size: input.size,
            deleted: input.deleted.clone(),
            inherited: input.inherited.clone(),
        }
    }

    fn objects() -> Objects {
        Objects {
            store: Arc::new(object_store::memory::InMemory::new()),
            runtime: crate::io::objects::runtime().unwrap(),
            stall_after: std::time::Duration::from_secs(10),
            memory: crate::memory_bank::ample(),
        }
    }

    fn put(objects: &Objects, name: &str, batch: &RecordBatch) -> Input {
        let mut bytes = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        put_bytes(objects, name, bytes)
    }

    fn put_bytes(objects: &Objects, name: &str, bytes: Vec<u8>) -> Input {
        let size = bytes.len() as u64;
        let path = Path::from(name);
        objects
            .runtime
            .block_on(objects.store.put(&path, bytes.into()))
            .unwrap();
        Input {
            path,
            size,
            deleted: RoaringTreemap::new(),
            inherited: Vec::new(),
        }
    }

    /// The Iceberg and Delta pages quote this text under Compaction errors.
    #[test]
    fn a_damaged_file_gives_an_error_that_the_docs_quote() {
        let schema = Arc::new(ArrowSchema::new(vec![longs("n")]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(0..1000))]).unwrap();
        let snappy = parquet::file::properties::WriterProperties::builder()
            .set_compression(parquet::basic::Compression::SNAPPY)
            .set_dictionary_enabled(false)
            .build();
        let mut whole = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut whole, batch.schema(), Some(snappy)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let end = whole.len();
        let objects = objects();
        for damaged in [
            // The page's header, then its compressed values.
            4..24,
            end / 4..end / 2,
            // The metadata, then the magic number after it.
            end - 100..end - 8,
            end - 4..end,
        ] {
            let mut bytes = whole.clone();
            bytes[damaged.clone()].fill(0xff);
            let input = put_bytes(&objects, "t/damaged.parquet", bytes);
            let read = table::for_each_batch(&objects, &input.path, input.size, |_| true, |_| Ok(()));
            let why = read.unwrap_err();
            let quoted = "could not read t/damaged.parquet as Parquet: ";
            assert!(why.starts_with(quoted), "{damaged:?} of {end}: {why}");
        }
    }

    fn longs(name: &str) -> Field {
        Field::new(name, Arrow::Int64, true)
    }

    #[test]
    fn a_maps_key_and_value_are_matched_by_place_whatever_a_file_names_them() {
        let entries = |key: &str, value: &str| {
            let parts = vec![
                Field::new(key, Arrow::Utf8, false),
                Field::new(value, Arrow::Int64, true),
            ];
            Arc::new(Field::new("entries", Arrow::Struct(parts.into()), false))
        };
        let (file, table) = (entries("keys", "values"), entries("key", "value"));
        let Arrow::Struct(parts) = file.data_type() else {
            unreachable!("entries are a struct");
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(arrow_array::StringArray::from(vec!["k"])),
            Arc::new(Int64Array::from(vec![7])),
        ];
        let entries_array = StructArray::new(parts.clone(), columns, None);
        let offsets = arrow_buffer::OffsetBuffer::from_lengths([1]);
        let map = MapArray::try_new(file, offsets, entries_array, None, false).unwrap();
        for by in [
            By::Name {
                initial: HashMap::new(),
            },
            By::FieldId {
                initial: HashMap::new(),
            },
        ] {
            let to = Arrow::Map(table.clone(), false);
            let conformed = by.conform(&(Arc::new(map.clone()) as ArrayRef), &to).unwrap();
            let entries = conformed.as_map().entries();
            assert_eq!(entries.column(0).as_string::<i32>().value(0), "k", "{by:?}");
            assert_eq!(
                entries.column(1).as_primitive::<Int64Type>().values().to_vec(),
                [7],
                "{by:?}"
            );
        }
    }

    #[test]
    fn a_struct_in_a_list_or_a_map_has_its_fields_matched_by_name_or_field_id() {
        let with_id = |name: &str, id: &str| {
            let field = Field::new(name, Arrow::Utf8, true);
            field.with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]))
        };
        let strings = |values: &[&str]| Arc::new(arrow_array::StringArray::from(values.to_vec())) as ArrayRef;
        // A file's struct `{a, b}`. The table dropped `b` and added `c`. Matched by field id, the table also renamed
        // `a` to `x`.
        let file = [with_id("a", "1"), with_id("b", "2")];
        let row = |fields: &[Field]| arrow_schema::Fields::from(fields.to_vec());
        let structs = StructArray::new(row(&file), vec![strings(&["a0", "a1"]), strings(&["b0", "b1"])], None);
        let list_of = |fields: &[Field]| Field::new_list_field(Arrow::Struct(row(fields)), true);
        let list = ListArray::try_new(
            Arc::new(list_of(&file)),
            arrow_buffer::OffsetBuffer::from_lengths([2]),
            Arc::new(structs.clone()),
            None,
        )
        .unwrap();
        let entries_of = |fields: &[Field]| {
            let id = |field: Field, id: &str| {
                field.with_metadata(HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]))
            };
            let value = id(Field::new("value", Arrow::Struct(row(fields)), true), "11");
            Arc::new(Field::new(
                "entries",
                Arrow::Struct(vec![id(Field::new("key", Arrow::Utf8, false), "10"), value].into()),
                false,
            ))
        };
        let entries = StructArray::new(
            match entries_of(&file).data_type() {
                Arrow::Struct(fields) => fields.clone(),
                _ => unreachable!("entries are a struct"),
            },
            vec![strings(&["k0", "k1"]), Arc::new(structs)],
            None,
        );
        let map = MapArray::try_new(
            entries_of(&file),
            arrow_buffer::OffsetBuffer::from_lengths([2]),
            entries,
            None,
            false,
        )
        .unwrap();
        for (by, table) in [
            (
                By::Name {
                    initial: HashMap::new(),
                },
                [with_id("a", "1"), with_id("c", "3")],
            ),
            (
                By::FieldId {
                    initial: HashMap::new(),
                },
                [with_id("x", "1"), with_id("c", "3")],
            ),
        ] {
            let lists = by
                .conform(
                    &(Arc::new(list.clone()) as ArrayRef),
                    &Arrow::List(Arc::new(list_of(&table))),
                )
                .unwrap();
            let maps = by
                .conform(
                    &(Arc::new(map.clone()) as ArrayRef),
                    &Arrow::Map(entries_of(&table), false),
                )
                .unwrap();
            for values in [
                lists.as_list::<i32>().values().clone(),
                maps.as_map().entries().column(1).clone(),
            ] {
                let values = values.as_struct();
                let kept: Vec<_> = values.column(0).as_string::<i32>().iter().collect();
                assert_eq!(kept, [Some("a0"), Some("a1")], "{by:?}");
                assert_eq!(values.column(1).null_count(), 2, "`c` is not `b`: {by:?}");
            }
        }
    }

    #[test]
    fn a_rewrite_keeps_live_rows_in_the_tables_columns_with_their_inherited_values() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id"), longs("added")]));
        let older = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![longs("v")])),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let newer = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![4, 5, 6])),
                Arc::new(Int64Array::from(vec![Some(40), None, None])),
                Arc::new(Int64Array::from(vec![Some(7), Some(7), None])),
            ],
        )
        .unwrap();
        // The older file lacks the lineage columns, so every row inherits; its second row is deleted.
        let mut older = put(&objects, "t/a.parquet", &older);
        older.deleted.insert(1);
        older.inherited = vec![
            Inherited {
                column: 1,
                base: 100,
                by_position: true,
            },
            Inherited {
                column: 2,
                base: 3,
                by_position: false,
            },
        ];
        let mut newer = put(&objects, "t/b.parquet", &newer);
        newer.inherited = vec![
            Inherited {
                column: 1,
                base: 200,
                by_position: true,
            },
            Inherited {
                column: 2,
                base: 8,
                by_position: false,
            },
        ];
        let writer = || {
            FileWriter::of_table(
                schema.clone(),
                &crate::io::settings::Compression::Snappy.into(),
                &[],
                None,
                ROW_GROUPS,
            )
        };
        // An equality delete drops v = 5.
        let kept = |batch: &RecordBatch| {
            let v = batch.column(0).as_primitive::<Int64Type>();
            Ok(Some(v.iter().map(|v| Some(v != Some(5))).collect()))
        };
        let inputs = [older, newer];
        let written = one(Rewrite {
            objects: &objects,
            beside: &inputs[0].path,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            order: &SortOrder::default(),
            in_order: false,
            run: &Run::new(TARGET, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        }
        .write(inputs.iter().map(|input| Ok(vec![(copy(input), kept)])), writer, Ok)
        .unwrap());
        assert_eq!(written.record_count, 4);
        let bytes = objects
            .runtime
            .block_on(async {
                objects
                    .store
                    .get(&Path::from(written.path.as_str()))
                    .await?
                    .bytes()
                    .await
            })
            .unwrap();
        assert_eq!(written.size_bytes, bytes.len() as u64);
        let read: Vec<RecordBatch> = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let column = |i: usize| -> Vec<i64> {
            read.iter()
                .flat_map(|b| b.column(i).as_primitive::<Int64Type>().values().to_vec())
                .collect()
        };
        assert_eq!(column(0), [1, 3, 4, 6]);
        assert_eq!(column(1), [100, 102, 40, 202]);
        assert_eq!(column(2), [3, 3, 7, 8]);
    }

    /// The rows `reading` gives, and the most bytes it held at once.
    fn read<K>(objects: &Objects, reading: Reading<K>) -> (Vec<RecordBatch>, usize)
    where
        K: Fn(&RecordBatch) -> Result<Option<BooleanArray>, String>,
    {
        let (mut batches, mut most) = (Vec::new(), 0);
        let hold = |bytes| {
            most = most.max(bytes);
            Ok::<_, String>(())
        };
        let each = |batch| {
            batches.push(batch);
            Ok(())
        };
        reading.rows(objects, hold, each).unwrap();
        (batches, most)
    }

    /// Spark stores a timestamp as INT96 unless told otherwise, and Trino in milliseconds with no zone. A date past
    /// 2262 has no count of nanoseconds in 64 bits.
    #[test]
    fn a_timestamp_of_any_unit_is_read_as_the_tables_and_a_rewrite_refuses_another_type() {
        use parquet::data_type::{Int64Type as Longs, Int96, Int96Type};
        const MESSAGE: &str = "message m { optional int96 spark; optional int64 trino (TIMESTAMP(MILLIS,false));
                               optional group within { optional int64 n; optional int96 at; } }";
        const END_OF_9999: i64 = 253_402_300_799_000_000;
        let objects = objects();
        let mut bytes = Vec::new();
        let schema = Arc::new(parquet::schema::parser::parse_message_type(MESSAGE).unwrap());
        let mut writer =
            parquet::file::writer::SerializedFileWriter::new(&mut bytes, schema, Default::default()).unwrap();
        let mut group = writer.next_row_group().unwrap();
        // The last second of the year 9999: its nanoseconds in the day, then its Julian day.
        let (nanos, day) = (86_399_000_000_000u64, 2_440_588 + 2_932_896);
        let mut last = Int96::new();
        last.set_data(nanos as u32, (nanos >> 32) as u32, day);
        for depth in [1, 1, 2, 2] {
            let mut column = group.next_column().unwrap().unwrap();
            match column.untyped() {
                parquet::column::writer::ColumnWriter::Int96ColumnWriter(_) => {
                    column.typed::<Int96Type>().write_batch(&[last], Some(&[depth]), None)
                }
                _ => column.typed::<Longs>().write_batch(&[7], Some(&[depth]), None),
            }
            .unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        writer.close().unwrap();
        let input = put_bytes(&objects, "t/a.parquet", bytes);

        let utc = |name: &str| {
            Field::new(
                name,
                Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
                true,
            )
        };
        let within = Field::new("within", Arrow::Struct(vec![longs("n"), utc("at")].into()), true);
        let schema = Arc::new(ArrowSchema::new(vec![utc("spark"), utc("trino"), within]));
        let by = By::Name {
            initial: HashMap::new(),
        };
        let reading = |any_timestamp| Reading {
            input: &input,
            schema: &schema,
            by: &by,
            rows_per_batch: table::ROWS_PER_BATCH,
            any_timestamp,
            counted: None,
            kept: |_: &RecordBatch| Ok(None),
        };
        let (batches, _) = read(&objects, reading(true));
        let micros = |column: &ArrayRef| {
            column
                .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                .value(0)
        };
        assert_eq!(micros(batches[0].column(0)), END_OF_9999);
        assert_eq!(micros(batches[0].column(1)), 7_000);
        assert_eq!(micros(batches[0].column(2).as_struct().column(1)), END_OF_9999);

        let refused = reading(false).rows(&objects, |_| Ok::<_, String>(()), |_| Ok(()));
        assert!(refused.unwrap_err().contains("does not widen it so"));
        // An INT96 timestamp reads as the type of a column with no zone.
        let unzoned = Field::new(
            "spark",
            Arrow::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            true,
        );
        let schema = Arc::new(ArrowSchema::new(vec![unzoned]));
        let rewrite = Reading {
            schema: &schema,
            ..reading(false)
        };
        assert_eq!(micros(read(&objects, rewrite).0[0].column(0)), END_OF_9999);
    }

    #[test]
    fn only_the_columns_asked_for_are_fetched() {
        const UNREAD: usize = 1 << 20;
        let objects = objects();
        // Random bytes, so the file holds them at their size.
        let mut unread = vec![0; UNREAD];
        aws_lc_rs::rand::fill(&mut unread).unwrap();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(arrow_array::BinaryArray::from(vec![unread.as_slice()])),
            Arc::new(Int64Array::from(vec![7])),
        ];
        let fields = vec![Field::new("unread", Arrow::Binary, true), longs("v")];
        let file = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let input = put(&objects, "t/a.parquet", &file);
        let (batches, most) = read(
            &objects,
            Reading {
                input: &input,
                schema: &Arc::new(ArrowSchema::new(vec![longs("v")])),
                by: &By::Name {
                    initial: HashMap::new(),
                },
                rows_per_batch: table::ROWS_PER_BATCH,
                any_timestamp: false,
                counted: None,
                kept: |_: &RecordBatch| Ok(None),
            },
        );
        assert_eq!(batches[0].num_columns(), 1);
        assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().values().to_vec(), [7]);
        assert!(most < UNREAD, "it held {most} bytes, so it fetched the other column");
    }

    #[test]
    fn a_file_with_none_of_the_columns_still_gives_its_live_rows() {
        let objects = objects();
        let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![1, 2, 3]))];
        let file = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![longs("old")])), columns).unwrap();
        let mut input = put(&objects, "t/a.parquet", &file);
        input.deleted.insert(1);
        let nine = Arc::new(Int64Array::from(vec![9])) as ArrayRef;
        let (batches, _) = read(
            &objects,
            Reading {
                input: &input,
                schema: &Arc::new(ArrowSchema::new(vec![longs("new")])),
                by: &By::Name {
                    initial: HashMap::from([("new".to_string(), nine)]),
                },
                rows_per_batch: table::ROWS_PER_BATCH,
                any_timestamp: false,
                counted: None,
                kept: |_: &RecordBatch| Ok(None),
            },
        );
        assert_eq!(
            batches[0].column(0).as_primitive::<Int64Type>().values().to_vec(),
            [9, 9]
        );
    }

    #[test]
    fn a_column_written_before_the_table_widened_it_is_cast_to_the_tables_type() {
        let objects = objects();
        let file = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Int32, true)])),
            vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
        )
        .unwrap();
        let inputs = [put(&objects, "t/a.parquet", &file)];
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let writer = || {
            FileWriter::of_table(
                schema.clone(),
                &crate::io::settings::Compression::Snappy.into(),
                &[],
                None,
                ROW_GROUPS,
            )
        };
        let written = one(Rewrite {
            objects: &objects,
            beside: &inputs[0].path,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            order: &SortOrder::default(),
            in_order: false,
            run: &Run::new(TARGET, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        }
        .write(all(&inputs), writer, Ok)
        .unwrap());
        let bytes = (objects.runtime)
            .block_on(async {
                objects
                    .store
                    .get(&Path::from(written.path.as_str()))
                    .await?
                    .bytes()
                    .await
            })
            .unwrap();
        let read = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(read.column(0).as_primitive::<Int64Type>().values().to_vec(), [1]);
    }

    #[test]
    fn a_maps_key_and_value_are_matched_by_place_when_they_have_no_field_ids() {
        use arrow_array::Int32Array;
        let id = |id: &str| HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
        let map = |value: Vec<Field>| {
            let entries = vec![
                Field::new("key", Arrow::Int32, false),
                Field::new("value", Arrow::Struct(value.into()), true),
            ];
            Field::new("key_value", Arrow::Struct(entries.into()), false)
        };
        let n = |ty: Arrow| Field::new("n", ty, true).with_metadata(id("2"));
        let (from, to) = (
            map(vec![n(Arrow::Int32)]),
            map(vec![
                n(Arrow::Int64),
                Field::new("added", Arrow::Int64, true).with_metadata(id("3")),
            ]),
        );
        let ints = |values: Vec<i32>| Arc::new(Int32Array::from(values)) as ArrayRef;
        let Arrow::Struct(parts) = from.data_type().clone() else {
            unreachable!()
        };
        let Arrow::Struct(value) = parts[1].data_type().clone() else {
            unreachable!()
        };
        let values = Arc::new(StructArray::new(value, vec![ints(vec![7, 8])], None));
        let entries = StructArray::new(parts, vec![ints(vec![1, 2]), values], None);
        let offsets = arrow_buffer::OffsetBuffer::from_lengths([2]);
        let array = Arc::new(MapArray::new(Arc::new(from), offsets, entries, None, false)) as ArrayRef;
        let by = By::ColumnId {
            initial: HashMap::new(),
            unmapped: Vec::new(),
        };
        let read = by.conform(&array, &Arrow::Map(Arc::new(to), false)).unwrap();
        let read = read.as_map();
        assert_eq!(
            read.keys()
                .as_primitive::<arrow_array::types::Int32Type>()
                .values()
                .to_vec(),
            [1, 2]
        );
        let value = read.values().as_struct();
        assert_eq!(value.column(0).as_primitive::<Int64Type>().values().to_vec(), [7, 8]);
        assert_eq!(value.column(1).null_count(), 2);
    }

    #[test]
    fn a_column_widens_only_as_its_tables_format_reads_it() {
        use arrow_schema::TimeUnit::{Microsecond, Nanosecond};
        let iceberg = By::FieldId {
            initial: HashMap::new(),
        };
        let (named, mapped) = (
            By::Name {
                initial: HashMap::new(),
            },
            By::ColumnId {
                initial: HashMap::new(),
                unmapped: Vec::new(),
            },
        );
        let widens = |by: &By, from: ArrayRef, to: Arrow| by.widen(&from, &to).is_ok();
        let ints = || Arc::new(arrow_array::Int32Array::from(vec![7])) as ArrayRef;
        let dates = || Arc::new(arrow_array::Date32Array::from(vec![7])) as ArrayRef;
        let decimals = || {
            Arc::new(
                arrow_array::Decimal128Array::from(vec![7])
                    .with_precision_and_scale(5, 1)
                    .unwrap(),
            ) as ArrayRef
        };
        for delta in [named, mapped] {
            for (to, in_delta, in_iceberg) in [
                (Arrow::Int64, true, true),
                (Arrow::Float64, true, false),
                (Arrow::Decimal128(10, 0), true, false),
                (Arrow::Decimal128(9, 0), false, false),
                (Arrow::Utf8, false, false),
            ] {
                assert_eq!(widens(&delta, ints(), to.clone()), in_delta, "Delta, int to {to}");
                assert_eq!(widens(&iceberg, ints(), to.clone()), in_iceberg, "Iceberg, int to {to}");
            }
            for (to, in_delta, in_iceberg) in [
                (Arrow::Decimal128(7, 1), true, true),
                (Arrow::Decimal128(7, 2), true, false),
                (Arrow::Decimal128(6, 2), true, false),
                (Arrow::Decimal128(6, 3), false, false),
            ] {
                assert_eq!(
                    widens(&delta, decimals(), to.clone()),
                    in_delta,
                    "Delta, decimal(5, 1) to {to}"
                );
                assert_eq!(
                    widens(&iceberg, decimals(), to.clone()),
                    in_iceberg,
                    "Iceberg, decimal(5, 1) to {to}"
                );
            }
            assert!(widens(&delta, dates(), Arrow::Timestamp(Microsecond, None)));
            assert!(!widens(&delta, dates(), Arrow::Timestamp(Nanosecond, None)));
            assert!(widens(&iceberg, dates(), Arrow::Timestamp(Nanosecond, None)));
            // Neither format narrows nanoseconds to microseconds.
            let nanos = Arc::new(arrow_array::TimestampNanosecondArray::from(vec![7])) as ArrayRef;
            assert!(!widens(&delta, nanos.clone(), Arrow::Timestamp(Microsecond, None)));
            assert!(!widens(&iceberg, nanos, Arrow::Timestamp(Microsecond, None)));
        }
    }

    fn bytes_of(objects: &Objects, key: &str) -> bytes::Bytes {
        (objects.runtime)
            .block_on(async { objects.store.get(&Path::from(key)).await?.bytes().await })
            .unwrap()
    }

    /// The rows of the file at `key`, a value of each of its columns.
    fn rows_of(objects: &Objects, key: &str) -> Vec<Vec<i64>> {
        let bytes = bytes_of(objects, key);
        let read = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let mut rows = Vec::new();
        for batch in read.build().unwrap() {
            let batch = batch.unwrap();
            let value = |column: &ArrayRef, at: usize| column.as_primitive::<Int64Type>().value(at);
            rows.extend(
                (0..batch.num_rows()).map(|at| batch.columns().iter().map(|c| value(c, at)).collect::<Vec<_>>()),
            );
        }
        rows
    }

    /// Three sorted files of `rows` rows, each of three row groups.
    fn sorted_files(objects: &Objects, schema: &Arc<ArrowSchema>, rows: i64) -> Vec<Input> {
        (0..3i64)
            .map(|file| {
                let properties = parquet::file::properties::WriterProperties::builder()
                    .set_max_row_group_row_count(Some(rows as usize * 2 / 5))
                    .build();
                let mut bytes = Vec::new();
                let mut writer =
                    parquet::arrow::ArrowWriter::try_new(&mut bytes, schema.clone(), Some(properties)).unwrap();
                // Every key is in each file, twice in a row.
                let v: Int64Array = (0..rows).map(|i| i / 2).collect();
                let none = arrow_array::new_null_array(&Arrow::Int64, rows as usize);
                writer
                    .write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(v), none]).unwrap())
                    .unwrap();
                writer.close().unwrap();
                let mut input = put_bytes(objects, &format!("t/{file}.parquet"), bytes);
                input.deleted.extend((0..rows as u64).filter(|i| i % 7 == 0));
                input.inherited = vec![Inherited {
                    column: 1,
                    base: file * rows,
                    by_position: true,
                }];
                input
            })
            .collect()
    }

    #[test]
    fn unsorted_files_are_sorted_into_several_without_their_deleted_rows_keeping_their_row_ids() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id")]));
        let order = crate::io::sort::tests::ascending(1, &["v"]);
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut expected = Vec::new();
        let rows = 50_000;
        let inputs: Vec<Input> = (0..3i64)
            .map(|file| {
                let v: Vec<i64> = (0..rows).map(|_| rng.next_u64() as i64).collect();
                expected.extend(
                    (0..rows)
                        .filter(|i| i % 7 != 0)
                        .map(|i| vec![v[i as usize], file * rows + i]),
                );
                let columns = vec![
                    Arc::new(Int64Array::from(v)) as ArrayRef,
                    new_null_array(&Arrow::Int64, rows as usize),
                ];
                let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
                let mut input = put(&objects, &format!("t/{file}.parquet"), &batch);
                input.deleted.extend((0..rows as u64).filter(|i| i % 7 == 0));
                input.inherited = vec![Inherited {
                    column: 1,
                    base: file * rows,
                    by_position: true,
                }];
                input
            })
            .collect();
        let row_groups = RowGroups {
            bytes: 1 << 20,
            uncompressed: true,
        };
        let writer = || {
            let codec = &crate::io::settings::Compression::Snappy.into();
            FileWriter::of_table(schema.clone(), codec, &[], None, row_groups)
        };
        let by = By::Name {
            initial: HashMap::new(),
        };
        let sorted = |kept: bool| {
            let rewrite = Rewrite {
                objects: &objects,
                beside: &inputs[0].path,
                schema: &schema,
                by: &by,
                order: &order,
                in_order: false,
                run: &Run::new(TARGET, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let kept = move |batch: &RecordBatch| Ok(Some(BooleanArray::from(vec![kept; batch.num_rows()])));
            rewrite
                .write(inputs.iter().map(|input| Ok(vec![(copy(input), kept)])), writer, Ok)
                .unwrap()
        };

        let written = sorted(true);
        // 16 bytes a row, in files of 1 MiB.
        assert_eq!((written.files.len(), written.inputs), (2, 3));
        let mut found = Vec::new();
        for file in &written.files {
            let rows = rows_of(&objects, &file.path);
            assert!(file.sort_order.is_some() && rows.is_sorted_by_key(|row| row[0]));
            assert_eq!(file.record_count, rows.len() as u64);
            assert_eq!(file.metadata.as_ref().unwrap().num_row_groups(), 1);
            found.extend(rows);
        }
        found.sort();
        expected.sort();
        assert_eq!(found, expected);

        assert!(sorted(false).files.is_empty(), "no rows, no file");
        assert_eq!(objects.memory.held(), 0);
    }

    #[test]
    fn a_rewrite_uploads_as_many_parts_at_once_as_the_destination_sets_and_a_row_group_makes() {
        use crate::io::delta::fake_store::FakeStore;
        // Random bytes do not compress, so the files are as large as the bytes.
        let mut random = vec![0; 80 << 20];
        aws_lc_rs::rand::fill(&mut random).unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Binary, false)]));
        let values = arrow_array::BinaryArray::from_iter_values(random.chunks(64 << 10));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
        let most_at_once = |parts_in_flight, row_group: usize| {
            // One call of `Upload::write` starts as many parts as may upload at once, in far less than this.
            let mut store = FakeStore::default();
            store.part_takes = std::time::Duration::from_millis(50);
            let store = Arc::new(store);
            let objects = Objects {
                store: store.clone(),
                ..objects()
            };
            let input = put(&objects, "t/a.parquet", &batch);
            let rewrite = Rewrite {
                objects: &objects,
                beside: &input.path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &SortOrder::default(),
                in_order: false,
                run: &Run::new(TARGET, u64::MAX, Day::default()),
                parts_in_flight,
                subject: "lake",
            };
            let codec = &crate::io::settings::Compression::None.into();
            let row_groups = RowGroups {
                bytes: row_group,
                uncompressed: false,
            };
            let writer = || FileWriter::of_table(schema.clone(), codec, &[], None, row_groups);
            let written = one(rewrite.write(all(std::slice::from_ref(&input)), writer, Ok).unwrap());
            assert_eq!(written.record_count, batch.num_rows() as u64);
            store.uploading.lock().1
        };
        assert_eq!(most_at_once(1, 5 * PART_BYTES), 1);
        assert_eq!(most_at_once(4, 5 * PART_BYTES), 4);
        // The upload has room for one row group.
        assert_eq!(most_at_once(64, 3 * PART_BYTES), 3);
        assert_eq!(most_at_once(64, PART_BYTES / 2), 1);
    }

    #[test]
    fn sorted_files_are_finished_on_a_free_core_when_memory_is_free_too() {
        use crate::io::delta::fake_store::FakeStore;
        const FILE: usize = 8 << 20;
        // Longer than a file takes to be read, sorted and encoded.
        const PART_TAKES: std::time::Duration = std::time::Duration::from_millis(500);
        let mut random = vec![0; 4 * FILE];
        aws_lc_rs::rand::fill(&mut random).unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Binary, false)]));
        let order = crate::io::sort::tests::ascending(1, &["v"]);
        // The bytes of each file written, and the most files that were uploading at once.
        let sorted = |inputs: &[&[u8]], deletes: usize, bank: usize, stall_after| {
            let mut store = FakeStore::default();
            store.part_takes = PART_TAKES;
            let store = Arc::new(store);
            let objects = Objects {
                store: store.clone(),
                memory: crate::memory_bank::MemoryBank::new(bank).open(0),
                stall_after,
                ..objects()
            };
            let inputs: Vec<Input> = (inputs.iter().enumerate())
                .map(|(at, bytes)| {
                    let values = arrow_array::BinaryArray::from_iter_values(bytes.chunks(64 << 10));
                    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
                    put(&objects, &format!("t/{at}.parquet"), &batch)
                })
                .collect();
            let rewrite = Rewrite {
                objects: &objects,
                beside: &inputs[0].path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &order,
                in_order: false,
                run: &Run::new(TARGET, u64::MAX, Day::default()),
                parts_in_flight: 1,
                subject: "lake",
            };
            let row_groups = RowGroups {
                bytes: FILE,
                uncompressed: false,
            };
            let codec = &crate::io::settings::Compression::None.into();
            let writer = || FileWriter::of_table(schema.clone(), codec, &[], None, row_groups);
            // Reading an input's deletes takes `deletes` bytes while it runs.
            let read = all(&inputs).map(|input| {
                objects.memory.grant().resize(deletes)?;
                input
            });
            let written = rewrite.write(read, writer, Ok)?;
            assert_eq!(objects.memory.held(), 0);
            let mut files: Vec<bytes::Bytes> = (written.files.iter())
                .map(|file| bytes_of(&objects, &file.path))
                .collect();
            files.sort();
            let most_at_once = store.uploading.lock().1;
            Ok::<_, String>((files, most_at_once))
        };
        let patient = 20 * PART_TAKES;
        let even: Vec<&[u8]> = random[..2 * FILE + (1 << 20)].chunks(FILE).collect();
        let (alone, at_once) = sorted(&even, 0, 1 << 30, patient).unwrap();
        assert_eq!((alone.len(), at_once), (3, 1));

        crate::resources::tests::free_a_core();
        let (beside, at_once) = sorted(&even, 0, 1 << 30, patient).unwrap();
        assert!(beside == alone);
        assert_eq!(at_once, 2);

        crate::resources::tests::free_a_core();
        let (short, at_once) = sorted(&even, 0, 5 * FILE, patient).unwrap();
        assert!(short == alone);
        assert_eq!(at_once, 1, "no memory was free for a second file");

        // An input's deletes fit beside one file, and not beside two.
        crate::resources::tests::free_a_core();
        let (deleting, _) = sorted(&even, 6 * FILE, 9 * FILE, patient).unwrap();
        assert!(deleting == alone);

        // Its second input needs the memory that the first file holds until it is finished.
        let (first, larger) = random.split_at(FILE);
        crate::resources::tests::free_a_core();
        let (waited, _) = sorted(&[first, larger], 0, 16 * FILE, patient).unwrap();
        assert_eq!(waited.len(), 2);

        // Its one file is finished on the other thread.
        crate::resources::tests::free_a_core();
        let failed = sorted(&[first], 0, 1 << 30, PART_TAKES / 2).unwrap_err();
        assert!(failed.contains("uploading t/"), "{failed}");
    }

    #[test]
    fn a_worker_with_little_memory_sorts_into_smaller_files() {
        let rows = 1 << 20;
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let mut rng = crate::fuzz::Rng::seeded(1);
        let v: Int64Array = (0..rows).map(|_| rng.next_u64() as i64).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(v)]).unwrap();
        let order = crate::io::sort::tests::ascending(1, &["v"]);
        let files = |mib: usize| {
            let objects = Objects {
                memory: crate::memory_bank::MemoryBank::new(mib << 20).open(0),
                ..objects()
            };
            let input = put(&objects, "t/a.parquet", &batch);
            let rewrite = Rewrite {
                objects: &objects,
                beside: &input.path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &order,
                in_order: false,
                run: &Run::new(TARGET, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let codec = &crate::io::settings::Compression::Snappy.into();
            let writer = || FileWriter::of_table(schema.clone(), codec, &[], None, ROW_GROUPS);
            let written = rewrite
                .write(all(std::slice::from_ref(&input)), writer, Ok)
                .unwrap()
                .files;
            assert_eq!(written.iter().map(|file| file.record_count).sum::<u64>(), rows as u64);
            written.len()
        };
        // 8 MiB of rows, and as much again as the file holds them in Parquet.
        assert_eq!(files(1024), 1);
        assert!(files(24) > 1);
    }

    #[test]
    fn sorted_files_are_merged_into_one_without_their_deleted_rows_keeping_their_row_ids() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id")]));
        let order = crate::io::sort::tests::ascending(1, &["v"]);
        let rewritten = |inputs: &[Input], order: &SortOrder| {
            let rewrite = Rewrite {
                objects: &objects,
                beside: &inputs[0].path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order,
                in_order: true,
                run: &Run::new(TARGET, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let writer = || {
                FileWriter::of_table(
                    schema.clone(),
                    &crate::io::settings::Compression::Snappy.into(),
                    &[],
                    None,
                    ROW_GROUPS,
                )
            };
            let written = one(rewrite.write(all(inputs), writer, Ok).unwrap());
            (rows_of(&objects, &written.path), written.sort_order.is_some())
        };
        let mut inputs = sorted_files(&objects, &schema, 5_000);
        let (mut appended, sorted) = rewritten(&inputs, &SortOrder::default());
        assert!(!sorted && !appended.is_sorted_by_key(|row| row[0]));
        let (mut merged, sorted) = rewritten(&inputs, &order);
        assert!(sorted && merged.is_sorted_by_key(|row| row[0]));
        appended.sort();
        merged.sort();
        assert_eq!(merged, appended);
        assert_eq!(merged.len(), 3 * (0..5_000).filter(|i| i % 7 != 0).count());

        // A file its table says is sorted, and is not.
        let rows = vec![Arc::new(Int64Array::from(vec![50, 1])) as ArrayRef];
        let unsorted = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![longs("v")])), rows).unwrap();
        inputs.truncate(1);
        inputs.push(put(&objects, "t/unsorted.parquet", &unsorted));
        let (merged, sorted) = rewritten(&inputs, &order);
        assert!(!sorted, "a file is said to be sorted only when it is");
        assert_eq!(merged.len(), (0..5_000).filter(|i| i % 7 != 0).count() + 2);
    }

    /// A merge of a cluster of two files, each of three row groups, and of a file alone.
    #[test]
    fn a_merge_fetches_row_groups_early_when_memory_is_free_and_gives_the_same_rows_when_it_is_not() {
        let ample = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v"), longs("row_id")]));
        let order = crate::io::sort::tests::ascending(1, &["v"]);
        let files = sorted_files(&ample, &schema, 5_000);
        let codec = &crate::io::settings::Compression::Snappy.into();
        let row_groups = RowGroups {
            bytes: 1 << 20,
            uncompressed: false,
        };
        let writer = || FileWriter::of_table(schema.clone(), codec, &[], None, row_groups);
        let clusters = || {
            let kept = |file: &Input| (copy(file), (|_| Ok(None)) as Kept);
            [&files[..2], &files[2..]].map(|cluster| Ok(cluster.iter().map(kept).collect()))
        };
        // The rows of each cluster in turn with `bytes` of memory, and how many of its batches were read after the fetch
        // of a later row group had started. Then the memory the merge planned, and the most that a cluster needs.
        let read = |bytes: usize, beside_from: usize| {
            let objects = Objects {
                memory: crate::memory_bank::MemoryBank::new(bytes).open(0),
                ..ample.clone()
            };
            let rewrite = Rewrite {
                objects: &objects,
                beside: &files[0].path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &order,
                in_order: true,
                run: &Run::new(TARGET, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let mut merge = rewrite.open(clusters().into_iter(), &writer()).unwrap();
            let planned = objects.memory.held();
            assert_eq!(merge.beside, bytes >= beside_from, "{bytes}");
            let written = RefCell::new(Files::new(objects.memory.grant()));
            let (mut rows, mut early) = (Vec::new(), Vec::new());
            for cluster in &mut merge.clusters {
                assert_eq!(
                    cluster.upcoming.is_some(),
                    planned > 0,
                    "its first row group is on its way"
                );
                early.push(0);
                while let Some(batch) = cluster.next(&rewrite, &written).unwrap() {
                    if cluster.is_ahead() {
                        *early.last_mut().unwrap() += 1;
                        assert!(objects.memory.held() >= planned + cluster.most_bytes);
                    }
                    rows.push(batch);
                }
            }
            let most = merge.clusters[0].most_bytes;
            drop(merge);
            assert_eq!(objects.memory.held(), 0);
            (
                arrow_select::concat::concat_batches(&schema, &rows).unwrap(),
                early,
                planned,
                most,
            )
        };
        let (rows, early, planned, most) = read(1 << 30, 0);
        assert_eq!(rows.num_rows(), 3 * (0..5_000).filter(|i| i % 7 != 0).count());
        // Row groups of 2,000, 2,000 and 1,000 rows are read in 2, 2 and 1 batches. Each row group but a
        // cluster's last is read after the fetch of the next one has started.
        assert_eq!(early, [9, 4]);
        for (bytes, why) in [
            (planned + most, "too little memory is free"),
            (planned - 1, "no memory is left for rows that wait to be encoded"),
            (planned - writer().blocks_bytes() - 1, "the merge has no plan"),
        ] {
            let (same, early, ..) = read(bytes, planned);
            assert_eq!(early, [0, 0], "{why}");
            assert_eq!(same, rows);
        }
    }

    /// `count` files of `rows` sorted random numbers, of about 8 bytes a row.
    fn sorted_numbers(objects: &Objects, count: usize, rows: usize) -> Vec<Input> {
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let mut rng = crate::fuzz::Rng::seeded(1);
        (0..count)
            .map(|at| {
                let mut v: Vec<i64> = (0..rows).map(|_| rng.next_u64() as i64).collect();
                v.sort();
                let file = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(v))]).unwrap();
                put(objects, &format!("t/{at}.parquet"), &file)
            })
            .collect()
    }

    /// The merge of `inputs` into files of about `target` bytes, and how many of the inputs were opened.
    fn try_merge_of(objects: &Objects, inputs: &[Input], target: u64) -> Result<(Rewritten<DataFile>, usize), String> {
        try_cluster_of(objects, inputs, target, None)
    }

    /// [`try_merge_of`] for a destination that sets `sorted_file_cluster_bytes`.
    fn try_cluster_of(
        objects: &Objects,
        inputs: &[Input],
        target: u64,
        sorted_file_cluster_bytes: Option<usize>,
    ) -> Result<(Rewritten<DataFile>, usize), String> {
        try_rewrite_of(objects, inputs, target, sorted_file_cluster_bytes, true)
    }

    /// [`try_cluster_of`], which merges the inputs or, with `merges` false, reads them one after another.
    fn try_rewrite_of(
        objects: &Objects,
        inputs: &[Input],
        target: u64,
        sorted_file_cluster_bytes: Option<usize>,
        merges: bool,
    ) -> Result<(Rewritten<DataFile>, usize), String> {
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let order = if merges { by_v() } else { SortOrder::default() };
        let rewrite = Rewrite {
            objects,
            beside: &inputs[0].path,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            order: &order,
            in_order: true,
            run: &Run::new(target, cluster_bytes(sorted_file_cluster_bytes, target), Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        };
        let codec = crate::io::settings::Compression::Snappy.into();
        let row_groups = RowGroups {
            bytes: 1 << 20,
            uncompressed: false,
        };
        let writer = || FileWriter::of_table(schema.clone(), &codec, &[], None, row_groups);
        let mut opened = 0;
        let written = rewrite.write(all(inputs).inspect(|_| opened += 1), writer, Ok)?;
        Ok((written, opened))
    }

    fn merge_of(objects: &Objects, inputs: &[Input], target: u64) -> (Rewritten<DataFile>, usize) {
        try_merge_of(objects, inputs, target).unwrap()
    }

    #[test]
    fn a_file_uploaded_in_parts_is_given_as_the_store_has_it() {
        let objects = objects();
        let inputs = sorted_numbers(&objects, 2, 700_000);
        for merges in [true, false] {
            let (written, _) = try_rewrite_of(&objects, &inputs, TARGET, None, merges).unwrap();
            let [file] = &written.files[..] else {
                panic!("{} files", written.files.len());
            };
            let bytes = bytes_of(&objects, &file.path);
            assert!(bytes.len() > PART_BYTES);
            assert_eq!(file.size_bytes, bytes.len() as u64);
            assert_eq!(file.record_count, rows_of(&objects, &file.path).len() as u64);
            let metadata = file.metadata.as_ref().unwrap();
            assert_eq!(metadata.file_metadata().num_rows() as u64, file.record_count);
            assert_eq!(file.sort_order.is_some(), merges);
        }
        assert_eq!(objects.memory.held(), 0);
    }

    #[test]
    fn a_merge_writes_files_of_even_size_near_the_target_in_order_across_them() {
        let objects = objects();
        // About 80 kB each.
        let mut inputs = sorted_numbers(&objects, 20, 10_000);
        let bytes: u64 = inputs.iter().map(|input| input.size).sum();
        // The target as a share of the inputs' size, in percent, and the files it makes.
        for (percent, files) in [(200, 1), (72, 1), (60, 2), (30, 3)] {
            let target = bytes * percent / 100;
            let (written, _) = merge_of(&objects, &inputs, target);
            assert_eq!((written.files.len(), written.inputs), (files, 20), "{percent}%");
            let even = bytes / files as u64;
            for file in &written.files {
                assert!(file.sort_order.is_some());
                assert!(
                    file.size_bytes.abs_diff(even) < even / 4,
                    "{} of {even}",
                    file.size_bytes
                );
            }
            let rows: Vec<_> = (written.files.iter())
                .flat_map(|file| rows_of(&objects, &file.path))
                .collect();
            assert_eq!(rows.len(), 200_000);
            assert!(rows.is_sorted(), "each file's rows come after those of the file before");
        }

        // Half the rows are deleted, so the files are planned from half the bytes.
        for input in &mut inputs {
            input.deleted.extend((0..10_000).step_by(2));
        }
        let (written, _) = merge_of(&objects, &inputs, bytes / 4);
        let sizes: Vec<u64> = written.files.iter().map(|file| file.size_bytes).collect();
        assert_eq!(sizes.len(), 2);
        assert!(sizes[0].abs_diff(sizes[1]) < sizes[0] / 4, "{sizes:?}");
        assert_eq!(objects.memory.held(), 0);
    }

    #[test]
    fn a_merge_writes_the_same_files_when_a_core_is_free_to_encode_them() {
        let objects = objects();
        let inputs = sorted_numbers(&objects, 20, 10_000);
        let bytes: u64 = inputs.iter().map(|input| input.size).sum();
        let merged = || -> Vec<_> {
            let (written, _) = merge_of(&objects, &inputs, bytes * 30 / 100);
            (written.files.iter())
                .map(|file| bytes_of(&objects, &file.path))
                .collect()
        };
        let alone = merged();
        assert_eq!(alone.len(), 3);
        crate::resources::tests::free_a_core();
        assert!(merged() == alone);
        assert!(crate::resources::tests::core_was_taken());
    }

    #[test]
    fn no_file_of_a_merge_is_said_to_be_sorted_when_an_input_was_not() {
        let objects = objects();
        let mut inputs = sorted_numbers(&objects, 3, 10_000);
        let unsorted: Int64Array = (0..10_000).rev().collect();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let unsorted = RecordBatch::try_new(schema, vec![Arc::new(unsorted)]).unwrap();
        inputs.push(put(&objects, "t/unsorted.parquet", &unsorted));
        let (written, _) = merge_of(&objects, &inputs, 60_000);
        assert!(written.files.len() > 1);
        assert!(written.files.iter().all(|file| file.sort_order.is_none()));
        assert_eq!(written.files.iter().map(|file| file.record_count).sum::<u64>(), 40_000);
    }

    /// Sorts files onto a curve, merges them, then merges one whose name is wrong.
    #[test]
    fn files_on_a_curve_name_its_ranges_until_a_merge_finds_rows_out_of_order() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("a"), longs("b")]));
        let rng = &mut crate::fuzz::Rng::seeded(3);
        let mut random = |rows: usize| {
            let mut column =
                || -> ArrayRef { Arc::new((0..rows).map(|_| rng.below(1 << 30) as i64).collect::<Int64Array>()) };
            RecordBatch::try_new(schema.clone(), vec![column(), column()]).unwrap()
        };
        let plain = crate::io::sort::tests::in_turn(&["a", "b"]);
        let order = crate::io::sort::curve::tests::curved(&plain, "o", &random(5000));
        let by = By::Name {
            initial: HashMap::new(),
        };
        let run = Run::new(60_000, 1 << 30, Day::default());
        let rewritten = |inputs: &[Input], in_order: bool| {
            let rewrite = Rewrite {
                objects: &objects,
                beside: &inputs[0].path,
                schema: &schema,
                by: &by,
                order: &order,
                in_order,
                run: &run,
                parts_in_flight: 4,
                subject: "lake",
            };
            let codec = crate::io::settings::Compression::Snappy.into();
            let writer = || FileWriter::of_table(schema.clone(), &codec, &[], None, table::ROW_GROUPS);
            rewrite.write(all(inputs), writer, Ok).unwrap().files
        };
        let input = |file: &DataFile| Input {
            path: Path::from(file.path.as_str()),
            size: file.size_bytes,
            deleted: RoaringTreemap::new(),
            inherited: Vec::new(),
        };
        let on_curve = |file: &DataFile| file_order(&order, &file.path, || false) == FileOrder::Table;

        let mut inputs = Vec::new();
        for at in 0..3 {
            let unsorted = put(&objects, &format!("t/{at}.parquet"), &random(10_000));
            let sorted = rewritten(&[unsorted], false);
            assert!(sorted.len() == 1 && on_curve(&sorted[0]));
            inputs.push(input(&sorted[0]));
        }
        let merged = rewritten(&inputs, true);
        assert!(merged.len() > 1 && merged.iter().all(on_curve));
        let places: Vec<_> = merged
            .iter()
            .map(|file| place_in_cluster(&file.path).unwrap())
            .collect();
        assert!(
            places
                .iter()
                .enumerate()
                .all(|(at, place)| place.at == at && place.cluster == places[0].cluster)
        );
        let mut rows: Vec<Vec<i64>> = merged.iter().flat_map(|file| rows_of(&objects, &file.path)).collect();
        assert_eq!(rows.len(), 30_000);

        let wrong = random(10_000);
        inputs.push(put(&objects, "t/wrong.parquet", &wrong));
        let out_of_order = rewritten(&inputs, true);
        assert!(
            out_of_order
                .iter()
                .all(|file| !on_curve(file) && file.sort_order.is_none())
        );
        let mut kept: Vec<Vec<i64>> = (out_of_order.iter())
            .flat_map(|file| rows_of(&objects, &file.path))
            .collect();
        let column = |at: usize| wrong.column(at).as_primitive::<Int64Type>().values();
        rows.extend(column(0).iter().zip(column(1)).map(|(a, b)| vec![*a, *b]));
        rows.sort();
        kept.sort();
        assert!(rows == kept, "every row is kept");
    }

    /// The rows of files of `bytes` that a table of clusters of 1000 bytes has in one partition, each in its order, and the
    /// daily run's groups of them, each with the ranges it puts its rows on.
    fn regrouped(files: &[(u64, &'static str, FileOrder)]) -> Vec<(Onto, Vec<&'static str>)> {
        let run = Run::new(100, 1000, Day::default());
        let order_of = |file: &&str| files.iter().find(|(_, name, _)| name == file).unwrap().2.clone();
        let listed = files
            .iter()
            .enumerate()
            .map(|(at, (bytes, name, _))| ((), *bytes, at, *name));
        let order = crate::io::sort::tests::in_turn(&["a", "b"]);
        let groups = run.rewrites(listed, Maintenance::Daily, &order, order_of, |_| false, |file| file);
        (groups.into_iter())
            .map(|group| (group.onto, group.clusters.concat()))
            .collect()
    }

    #[test]
    fn only_a_table_on_a_curve_needs_room_for_the_longer_names() {
        let plain = crate::io::sort::tests::in_turn(&["a"]);
        assert_eq!(longest_name(&plain), name_alone(Some(&plain)).len());
        let ranges = objects::object_id();
        let in_cluster = name_in_cluster(&objects::object_id(), 9999, Some(&ranges));
        let several = crate::io::sort::tests::in_turn(&["a", "b"]);
        assert_eq!(longest_name(&several), in_cluster.len());
    }

    #[test]
    fn files_on_earlier_ranges_are_merged_among_themselves_and_gathered_at_the_cluster_size() {
        let on = |ranges: &str| FileOrder::Ranges(ranges.to_string());
        let mut files = vec![
            (100, "p1", FileOrder::Table),
            (100, "a1", on("a")),
            (100, "a2", on("a")),
            (300, "b1", on("b")),
            (900, "c1 full", on("c")),
        ];
        assert_eq!(
            regrouped(&files),
            [(Onto::Theirs, vec!["a1", "a2"])],
            "500 bytes are half the cluster size"
        );
        files.push((490, "c2", on("c")));
        assert_eq!(
            regrouped(&files),
            [(Onto::Theirs, vec!["a1", "a2"])],
            "990 bytes would make a full cluster, but could shrink to less than one"
        );
        files.push((10, "c3", on("c")));
        assert_eq!(
            regrouped(&files),
            [(Onto::Together, vec!["a1", "a2", "b1", "c2", "c3"])],
            "1000 bytes on three sets of ranges"
        );
        let files = [
            (400, "a1", on("a")),
            (300, "a2", on("a")),
            (100, "a3", on("a")),
            (200, "b1", on("b")),
        ];
        assert_eq!(
            regrouped(&files),
            [(Onto::Theirs, vec!["a3", "a2", "a1"])],
            "800 bytes on one set of ranges fill a cluster without a new one"
        );
    }

    #[test]
    fn a_few_files_on_earlier_ranges_join_the_partition_s_others_but_are_not_sorted_alone() {
        let on = |ranges: &str| FileOrder::Ranges(ranges.to_string());
        assert_eq!(regrouped(&[(70, "a1", on("a"))]), []);
        let finished = [(400, "a1", on("a"))];
        assert_eq!(
            regrouped(&finished),
            [],
            "a finished day's cluster stays when the table's ranges change"
        );
        assert_eq!(regrouped(&[(70, "a1", on("a")), (900, "b1", on("b"))]), []);
        assert_eq!(
            regrouped(&[(30, "a1", on("a")), (30, "a2", on("a"))]),
            [(Onto::Theirs, vec!["a1", "a2"])],
            "a merge of their own"
        );
        for other in [FileOrder::Table, FileOrder::Unknown, on("b")] {
            let groups = regrouped(&[(40, "a1", on("a")), (30, "other", other.clone())]);
            let joins = groups
                .iter()
                .any(|(onto, files)| *onto == Onto::Table && files.contains(&"a1"));
            assert!(joins, "{other:?}: {groups:?}");
        }
    }

    #[test]
    fn files_on_several_ranges_are_sorted_once_by_ranges_of_their_own_and_then_merged_with_every_row_kept() {
        const ROWS: i64 = 20_000;
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![longs("a"), longs("b")]));
        let rng = &mut crate::fuzz::Rng::seeded(6);
        let mut rows_from = |from: i64| {
            let a: ArrayRef = Arc::new((0..ROWS).map(|_| rng.below(1 << 30) as i64).collect::<Int64Array>());
            let b: ArrayRef = Arc::new((from..from + ROWS).collect::<Int64Array>());
            RecordBatch::try_new(schema.clone(), vec![a, b]).unwrap()
        };
        let days = [rows_from(0), rows_from(ROWS), rows_from(2 * ROWS)];
        let on_ranges_of = |rows: &RecordBatch| {
            let plain = crate::io::sort::tests::in_turn(&["a", "b"]);
            crate::io::sort::curve::tests::curved(&plain, "o", rows)
        };
        let table = on_ranges_of(&rows_from(10 * ROWS));
        let by = By::Name {
            initial: HashMap::new(),
        };
        let run = Run::new(300_000, 900_000, Day::default());
        let rewrite = |group: &Group<Input>, (order, in_order): (SortOrder, bool)| {
            let rewrite = Rewrite {
                objects: &objects,
                beside: &Path::from("t/a.parquet"),
                schema: &schema,
                by: &by,
                order: &order,
                in_order,
                run: &run,
                parts_in_flight: 4,
                subject: "lake",
            };
            let codec = crate::io::settings::Compression::Snappy.into();
            let writer = || FileWriter::of_table(schema.clone(), &codec, &[], None, table::ROW_GROUPS);
            let inputs = (group.clusters.iter()).map(|cluster| {
                Ok(cluster
                    .iter()
                    .map(|input| (copy(input), (|_| Ok(None)) as Kept))
                    .collect())
            });
            rewrite.write(inputs, writer, |file| {
                Ok(Input {
                    path: Path::from(file.path.as_str()),
                    size: file.size_bytes,
                    deleted: RoaringTreemap::new(),
                    inherited: Vec::new(),
                })
            })
        };
        // One file for each day, on ranges made for that day.
        let mut files: Vec<Input> = Vec::new();
        for (at, day) in days.iter().enumerate() {
            let group = Group::new(vec![vec![put(&objects, &format!("t/{at}.parquet"), day)]], Onto::Table);
            files.extend(rewrite(&group, (on_ranges_of(day), false)).unwrap().files);
        }
        let order_of = |file: &Input| file_order(&table, file.path.as_ref(), || false);
        let ids = |files: &[Input]| files.iter().map(&order_of).collect::<std::collections::BTreeSet<_>>();
        let mut rows: Vec<Vec<i64>> = files
            .iter()
            .flat_map(|file| rows_of(&objects, file.path.as_ref()))
            .collect();
        assert_eq!((files.len(), ids(&files).len(), rows.len()), (3, 3, 3 * ROWS as usize));

        // The table's columns change places. A merge cannot use the ranges of the old order, so it sorts by the new one.
        let changed =
            crate::io::sort::curve::tests::curved(&crate::io::sort::tests::in_turn(&["b", "a"]), "b, a", &days[0]);
        let old = Group::new(vec![vec![copy(&files[0])], vec![copy(&files[1])]], Onto::Theirs);
        let object = |file: &Input| Ok((file.path.clone(), file.size));
        let (order, in_order) = old.order(&changed, &objects, order_of, object).unwrap();
        assert!(!in_order, "the rows are sorted again");
        for file in rewrite(&old, (order, in_order)).unwrap().files {
            let now = file_order(&changed, file.path.as_ref(), || false);
            assert_eq!(now, FileOrder::Table, "on the new order's ranges");
        }
        // So does the rest of a group when the columns change places between two of its rewrites.
        for onto in [Onto::Theirs, Onto::Together] {
            let group = Group::new(vec![vec![copy(&files[0])]], onto);
            let (before, _) = group.order(&table, &objects, order_of, object).unwrap();
            assert_ne!(before.ranges_id(), table.ranges_id(), "ranges of the group's own");
            let (order, in_order) = group.order(&changed, &objects, order_of, object).unwrap();
            assert_eq!((order.ranges_id(), in_order), (changed.ranges_id(), false), "{onto:?}");
        }

        // The daily run, which commits what each rewrite made, and is stopped after `stop` of them.
        let daily = |files: &mut Vec<Input>, stop: usize| {
            let listed: Vec<_> = (files.iter().enumerate())
                .map(|(at, file)| ((), file.size, at, copy(file)))
                .collect();
            let groups = run.rewrites(
                listed,
                Maintenance::Daily,
                &table,
                order_of,
                |_| false,
                |file| file.path.as_ref(),
            );
            let gathers = groups.iter().any(|group| group.onto == Onto::Together);
            let rewrites = std::cell::Cell::new(0);
            let _ = super::run(
                files,
                groups,
                1,
                |_| false,
                |_, group| {
                    rewrites.set(rewrites.get() + 1);
                    if rewrites.get() > stop {
                        return Err("stopped".to_string());
                    }
                    rewrite(group, group.order(&table, &objects, order_of, object)?)
                },
                |files, batch| {
                    for made in &batch {
                        files.retain(|file| !made.replaced.iter().any(|replaced| replaced.path == file.path));
                        files.extend(made.files.iter().map(copy));
                    }
                    Ok(batch.len())
                },
            );
            gathers
        };
        assert!(
            daily(&mut files, 2),
            "the run gathers them, and stops after two of the three"
        );
        assert_eq!(ids(&files).len(), 2, "two of them share new ranges");
        assert!(
            daily(&mut files, usize::MAX),
            "the next run gathers what is left with them"
        );
        assert_eq!((files.len(), ids(&files).len()), (3, 1));
        assert!(!ids(&files).contains(&FileOrder::Table), "ranges of their own");
        assert!(!daily(&mut files, usize::MAX), "they are only merged now");
        let place = |file: &Input| place_in_cluster(file.path.as_ref()).unwrap().cluster.to_string();
        assert!(files.iter().all(|file| place(file) == place(&files[0])), "one cluster");
        // Each file has a third of the rows, yet all of them have the spread of the whole cluster.
        for file in &files {
            let footer = table::footer(&objects, &file.path, file.size, |_| Ok::<_, String>(())).unwrap();
            let spread = Footer::read(&footer, &table).unwrap().spread;
            let below = crate::io::sort::curve::tests::share_below(&spread, 1, 3 * ROWS / 2);
            assert!((below - 0.5).abs() < 0.05, "{below}");
        }
        let mut kept: Vec<Vec<i64>> = files
            .iter()
            .flat_map(|file| rows_of(&objects, file.path.as_ref()))
            .collect();
        rows.sort();
        kept.sort();
        assert!(rows == kept, "every row is kept, once");
        assert!(
            !daily(&mut files, usize::MAX) && files.len() > 1,
            "a full cluster is left alone"
        );
    }

    #[test]
    fn a_merge_takes_files_up_to_the_sorted_file_cluster_size_but_never_less_than_the_target_file_size() {
        let objects = Objects {
            memory: crate::memory_bank::MemoryBank::new(64 << 20).open(0),
            ..objects()
        };
        // Row groups of about 160 kB, so that reading a file of about 3 MB takes little memory.
        let row_groups = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(20_000))
            .build();
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut values: Vec<i64> = (0..400_000).map(|_| rng.next_u64() as i64).collect();
        values.sort();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap();
        let mut bytes = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, schema, Some(row_groups)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let inputs: Vec<Input> = (0..28)
            .map(|at| put_bytes(&objects, &format!("t/{at}.parquet"), bytes.clone()))
            .collect();
        let sizes = [
            (Some(10 << 20), 4 << 20, 10_u64 << 20),
            (Some(1), 4 << 20, 4 << 20),
            (Some(10 << 20), 20 << 20, 20 << 20),
        ];
        for (set, target, bytes) in sizes {
            let cluster = bytes.div_ceil(inputs[0].size).max(2) as usize;
            assert!(cluster < inputs.len());
            let (written, opened) = try_cluster_of(&objects, &inputs, target, set).unwrap();
            assert_eq!(written.inputs, cluster, "{set:?} with files of {target}");
            assert_eq!(opened, cluster, "no more is read than is merged");
        }
        let (written, _) = try_cluster_of(&objects, &inputs, 4 << 20, None).unwrap();
        assert_eq!(written.inputs, inputs.len(), "the default is larger than all of them");
    }

    #[test]
    fn a_merge_reads_a_cluster_in_the_memory_of_one_file_and_names_its_files_as_one() {
        let ample = objects();
        let mut inputs = sorted_numbers(&ample, 2, 200_000);
        let (cluster, _) = merge_of(&ample, &inputs, inputs[0].size / 4);
        assert!(cluster.files.len() >= 8);
        let files = |names: &[DataFile]| -> Vec<(Input, Kept)> {
            (names.iter())
                .map(|file| Input {
                    path: Path::from(file.path.as_str()),
                    size: file.size_bytes,
                    deleted: RoaringTreemap::new(),
                    inherited: Vec::new(),
                })
                .map(|input| (input, (|_| Ok(None)) as Kept))
                .collect()
        };
        let places = |files: &[DataFile]| -> Vec<usize> {
            let id = place_in_cluster(&files[0].path).unwrap().cluster;
            let place = |file: &DataFile| {
                place_in_cluster(&file.path)
                    .filter(|place| place.cluster == id)
                    .unwrap()
                    .at
            };
            files.iter().map(place).collect()
        };
        assert_eq!(places(&cluster.files), (0..cluster.files.len()).collect::<Vec<_>>());

        /// Merges `clusters`, and gives what it wrote and the memory it held as it began to write.
        fn merged(objects: &Objects, clusters: Vec<Cluster<(Input, Kept)>>) -> (Rewritten<DataFile>, usize) {
            let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
            let order = crate::io::sort::tests::ascending(1, &["v"]);
            let rewrite = Rewrite {
                objects,
                beside: &Path::from("t/a.parquet"),
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &order,
                in_order: true,
                run: &Run::new(1 << 20, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let codec = crate::io::settings::Compression::Snappy.into();
            let row_groups = RowGroups {
                bytes: 1 << 20,
                uncompressed: false,
            };
            let held = std::cell::Cell::new(0);
            let writer = || {
                held.set(objects.memory.held());
                FileWriter::of_table(schema.clone(), &codec, &[], None, row_groups)
            };
            let written = rewrite.write(clusters.into_iter().map(Ok), writer, Ok).unwrap();
            assert_eq!(objects.memory.held(), 0);
            (written, held.get())
        }
        let bounded = Objects {
            memory: crate::memory_bank::MemoryBank::new(64 << 20).open(0),
            ..ample.clone()
        };
        inputs.extend(sorted_numbers(&ample, 3, 1_000).split_off(2));
        let alone = || vec![(copy(&inputs[2]), (|_| Ok(None)) as Kept)];
        let (written, as_one) = merged(&bounded, vec![files(&cluster.files), alone()]);
        assert_eq!(written.inputs, 2);
        assert!(written.files.len() > 1 && written.files.iter().all(|file| file.sort_order.is_some()));
        assert_eq!(places(&written.files), (0..written.files.len()).collect::<Vec<_>>());
        assert_eq!(written.files.iter().map(|file| file.record_count).sum::<u64>(), 401_000);
        let apart = files(&cluster.files)
            .into_iter()
            .map(|file| vec![file])
            .chain([alone()]);
        let (_, each) = merged(&bounded, apart.collect());
        let file = cluster.files[0].size_bytes as usize;
        assert!(as_one + (cluster.files.len() - 2) * file < each, "{as_one} and {each}");

        // Files that are no cluster, given as one: every row is kept, and no new file is said to be sorted.
        let mut wrong = files(&cluster.files);
        wrong.reverse();
        let (written, _) = merged(&bounded, vec![wrong, alone()]);
        assert_eq!(written.files.iter().map(|file| file.record_count).sum::<u64>(), 401_000);
        assert!(written.files.iter().all(|file| file.sort_order.is_none()));
    }

    #[test]
    fn a_run_warns_once_when_memory_ended_row_groups_early() {
        let warnings = |ended_early: &[bool]| {
            let group = |&early| Group::new(vec![vec![early], vec![early]], Onto::Table);
            let rewrite = |_: &mut _, group: &Group<bool>| {
                Ok(Rewritten {
                    files: vec![()],
                    bytes: 40,
                    inputs: group.clusters.len(),
                    short: None,
                    ended_early: group.clusters[0][0],
                })
            };
            let groups = ended_early.iter().map(group).collect();
            let ran = || {
                run(&mut (), groups, 100, |_| false, rewrite, |_, batch| Ok(batch.len())).unwrap();
            };
            (crate::logs::said(ran).iter())
                .filter(|(.., name, _)| name == "maintenance_row_groups_cut")
                .count()
        };
        assert_eq!(warnings(&[false, false]), 0);
        assert_eq!(warnings(&[true, false, true]), 1);
    }

    #[test]
    fn a_run_warns_once_of_the_most_memory_a_merge_ran_short_of() {
        let warned = |needs: &[Option<usize>]| -> Vec<String> {
            let ran = || {
                let mut needs = needs.iter().copied();
                let groups = needs
                    .clone()
                    .map(|_| Group::new(vec![vec!["a"], vec!["b"]], Onto::Table))
                    .collect();
                let rewrite = |needs: &mut dyn Iterator<Item = Option<usize>>, group: &Group<&str>| {
                    let needs = needs.next().unwrap().map(|mib| mib << 20);
                    Ok(Rewritten {
                        files: vec![()],
                        bytes: 40,
                        inputs: group.clusters.len(),
                        short: needs.map(|needs| ShortMemory { needs, has: 5 << 20 }),
                        ended_early: false,
                    })
                };
                let table = &mut (&mut needs as &mut dyn Iterator<Item = Option<usize>>);
                run(
                    table,
                    groups,
                    100,
                    |_| false,
                    |needs, group| rewrite(needs, group),
                    |_, batch| Ok(batch.len()),
                )
                .unwrap();
            };
            (crate::logs::said(ran).into_iter())
                .filter(|(.., name, _)| name == "maintenance_memory_short")
                .map(|(.., fields)| format!("{fields:?}"))
                .collect()
        };
        assert!(warned(&[None, None]).is_empty());
        let warnings = warned(&[Some(8), Some(20), None, Some(9)]);
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0].contains("20 MiB") && warnings[0].contains("5 MiB"),
            "{warnings:?}"
        );
    }

    #[test]
    fn a_merge_short_of_memory_takes_only_clusters_it_doubles_and_says_what_it_needs() {
        let ample = objects();
        let kept = |input: &Input| (copy(input), (|_| Ok(None)) as Kept);
        // Three clusters of one file, one of five and one of seven. Five is more than the three before it, and
        // seven is less than the eight before it.
        let files = sorted_numbers(&ample, 15, 10_000);
        let clusters: Vec<&[Input]> = vec![&files[..1], &files[1..2], &files[2..3], &files[3..8], &files[8..]];
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let order = crate::io::sort::tests::ascending(1, &["v"]);
        let codec = crate::io::settings::Compression::Snappy.into();
        let row_groups = RowGroups {
            bytes: 1 << 20,
            uncompressed: false,
        };
        let writer = || FileWriter::of_table(schema.clone(), &codec, &[], None, row_groups);
        // How many inputs a merge took with `bytes` of memory, and what it ran short of.
        let taken = |bytes: usize| {
            let objects = Objects {
                memory: crate::memory_bank::MemoryBank::new(bytes).open(0),
                ..ample.clone()
            };
            let rewrite = Rewrite {
                objects: &objects,
                beside: &files[0].path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &order,
                in_order: true,
                run: &Run::new(1 << 20, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let inputs = (clusters.iter()).map(|cluster| Ok(cluster.iter().map(kept).collect()));
            let merge = rewrite.open(inputs, &writer()).unwrap();
            (merge.clusters.len(), merge.short)
        };
        let mut seen = Vec::new();
        for bytes in (4 << 20..32 << 20).step_by(16 << 10) {
            let (count, short) = taken(bytes);
            assert_eq!(short.is_some(), count < clusters.len(), "{count} with {bytes}");
            if let Some(short) = short {
                assert!(short.needs > short.has && short.has == bytes, "{short:?}");
                assert_eq!(taken(short.needs), (clusters.len(), None));
            }
            if seen.last() != Some(&count) {
                seen.push(count);
            }
        }
        assert_eq!(
            seen,
            [2, 3, 5],
            "four would rewrite the cluster of five for three files"
        );
    }

    #[test]
    fn a_merge_holds_one_footer_of_each_cluster_and_fails_when_a_file_is_gone_as_it_comes_to_it() {
        // The footers of the files take more memory than the worker has.
        const FILES: usize = 600;
        let objects = Objects {
            memory: crate::memory_bank::MemoryBank::new(16 << 20).open(0),
            ..objects()
        };
        let names: Vec<String> = (0..100).map(|c| format!("c{c}")).collect();
        let schema = Arc::new(ArrowSchema::new(names.iter().map(|c| longs(c)).collect::<Vec<_>>()));
        let column = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
        let row = RecordBatch::try_new(schema.clone(), vec![column; 100]).unwrap();
        let [first, file] = ["t/first.parquet", "t/file.parquet"].map(|name| put(&objects, name, &row));
        let held = std::cell::Cell::new(0);
        table::footer(&objects, &file.path, file.size, |bytes| {
            held.set(bytes);
            Ok::<_, String>(())
        })
        .unwrap();
        assert!(FILES * held.get() > objects.memory.largest());
        let rewrite = Rewrite {
            objects: &objects,
            beside: &file.path,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            order: &crate::io::sort::tests::ascending(1, &["c0"]),
            in_order: true,
            run: &Run::new(TARGET, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        };
        let codec = crate::io::settings::Compression::Snappy.into();
        let row_groups = RowGroups {
            bytes: 1 << 20,
            uncompressed: false,
        };
        let writer = || FileWriter::of_table(schema.clone(), &codec, &[], None, row_groups);
        // Merges two clusters, each of `first` followed by many copies of `file`. `read` is called with each batch.
        let merged = |read: &dyn Fn()| {
            let clusters = [(); 2].map(|()| {
                let files = std::iter::once(&first).chain(std::iter::repeat_n(&file, FILES / 2 - 1));
                let kept = |_: &RecordBatch| {
                    read();
                    Ok(None)
                };
                Ok(files.map(|file| (copy(file), kept)).collect())
            });
            let written = rewrite.write(clusters.into_iter(), writer, Ok);
            assert_eq!(objects.memory.held(), 0);
            written
        };
        let written = merged(&|| {}).unwrap();
        assert_eq!((written.inputs, written.short), (2, None));
        assert_eq!(
            written.files.iter().map(|file| file.record_count).sum::<u64>(),
            FILES as u64
        );
        let gone = merged(&|| {
            let _ = objects.runtime.block_on(objects.store.delete(&file.path));
        });
        let why = gone.err().expect("a file of each cluster is gone");
        assert!(why.contains("t/file.parquet"), "{why}");
    }

    #[test]
    fn no_file_of_a_rewrite_grows_far_past_the_target_when_its_rows_take_more_bytes_than_in_the_inputs() {
        let objects = objects();
        // Consecutive numbers take almost no bytes as differences, and the merge writes them whole.
        let options = parquet::file::properties::WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(parquet::basic::Encoding::DELTA_BINARY_PACKED)
            .build();
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let inputs: Vec<Input> = (0..4)
            .map(|at| {
                let numbers = Int64Array::from_iter_values(at * 1_000_000..(at + 1) * 1_000_000);
                let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(numbers)]).unwrap();
                let mut bytes = Vec::new();
                let mut writer =
                    parquet::arrow::ArrowWriter::try_new(&mut bytes, schema.clone(), Some(options.clone())).unwrap();
                writer.write(&batch).unwrap();
                writer.close().unwrap();
                put_bytes(&objects, &format!("t/{at}.parquet"), bytes)
            })
            .collect();
        let target = 2 << 20;
        assert!(inputs.iter().map(|input| input.size).sum::<u64>() < target);
        for merges in [true, false] {
            let (written, _) = try_rewrite_of(&objects, &inputs, target, None, merges).unwrap();
            assert_eq!(
                written.files.iter().map(|file| file.record_count).sum::<u64>(),
                4_000_000
            );
            assert!(written.bytes > 6 * target, "merges: {merges}: {} bytes", written.bytes);
            // A file ends with the row group that fills it, of about 1 MiB.
            let largest = written.files.iter().map(|file| file.size_bytes).max().unwrap();
            assert!(largest < 2 * target + (2 << 20), "merges: {merges}: {largest} bytes");
        }
    }

    #[test]
    fn a_merge_leaves_out_files_whose_deletes_left_no_memory_for_them() {
        const BANK: usize = 64 << 20;
        /// Merges the first `count` of `inputs`. Reading the last one's deletes takes `deletes` bytes, which stay held.
        /// Returns how many files the merge took, and what it held as it began to write, but for the deletes.
        fn merged(inputs: &[Input], objects: &Objects, count: usize, deletes: usize) -> (usize, usize) {
            let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
            let order = crate::io::sort::tests::ascending(1, &["v"]);
            let rewrite = Rewrite {
                objects,
                beside: &inputs[0].path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &order,
                in_order: true,
                run: &Run::new(BANK as u64, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let codec = crate::io::settings::Compression::Snappy.into();
            let row_groups = RowGroups {
                bytes: 1 << 20,
                uncompressed: false,
            };
            let held = std::cell::Cell::new(0);
            let writer = || {
                held.set(objects.memory.held());
                FileWriter::of_table(schema.clone(), &codec, &[], None, row_groups)
            };
            let mut deletes_held = objects.memory.grant();
            let reading = all(&inputs[..count]).enumerate().map(|(at, input)| {
                if at == count - 1 {
                    deletes_held.resize(deletes)?;
                }
                input
            });
            let written = rewrite.write(reading, writer, Ok).unwrap();
            (written.inputs, held.get() - deletes)
        }
        let objects = Objects {
            memory: crate::memory_bank::MemoryBank::new(BANK).open(0),
            ..objects()
        };
        let inputs = sorted_numbers(&objects, 5, 200_000);
        let (_, two) = merged(&inputs, &objects, 2, 0);
        let (all, four) = merged(&inputs, &objects, 4, 0);
        assert_eq!(all, 4);
        // The fifth file's deletes leave room for more than two files, and for fewer than four.
        let (taken, held) = merged(&inputs, &objects, 5, BANK - (two + 2 * four) / 3);
        assert_eq!(taken, 3);
        assert!(two < held && held < four, "the merge took its whole need first");
    }

    /// Rewrites files of `rows` rows in `mib` MiB of memory, merged in order when `in_order`, with a target file size of
    /// `target` bytes. Every value is new to its column's dictionary, so the dictionaries fill the memory. Gives how many
    /// row groups each new file has, and whether memory ended one early.
    fn rewritten_with(mib: usize, rows: &[usize], in_order: bool, target: u64) -> (Vec<usize>, bool) {
        let objects = Objects {
            memory: crate::memory_bank::MemoryBank::new(mib << 20).open(0),
            ..objects()
        };
        let fields: Vec<Field> = (0..25).map(|c| longs(&format!("c{c}"))).collect();
        let schema = Arc::new(ArrowSchema::new(fields));
        let mut rng = crate::fuzz::Rng::seeded(1);
        let mut column = |c: usize, rows: usize| {
            let mut values: Vec<i64> = (0..rows).map(|_| rng.next_u64() as i64).collect();
            if c == 0 {
                values.sort();
            }
            Arc::new(Int64Array::from(values)) as ArrayRef
        };
        let inputs: Vec<Input> = (rows.iter().enumerate())
            .map(|(at, &rows)| {
                let columns = (0..25).map(|c| column(c, rows)).collect();
                let file = RecordBatch::try_new(schema.clone(), columns).unwrap();
                put(&objects, &format!("t/{at}.parquet"), &file)
            })
            .collect();
        let order = match in_order {
            true => crate::io::sort::tests::ascending(1, &["c0"]),
            false => SortOrder::default(),
        };
        let rewrite = Rewrite {
            objects: &objects,
            beside: &inputs[0].path,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            order: &order,
            in_order,
            run: &Run::new(target, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        };
        let options = crate::io::settings::Compression::Snappy.into();
        let writer = || FileWriter::of_table(schema.clone(), &options, &[], None, table::ROW_GROUPS);
        // A merge takes each file as a cluster. A plain rewrite takes all the files as one cluster, whatever the
        // target.
        let clusters = inputs.chunks(if in_order { 1 } else { inputs.len() }).map(|files| {
            let kept = |input| (copy(input), (|_| Ok(None)) as Kept);
            Ok(files.iter().map(kept).collect())
        });
        let rewritten = rewrite.write(clusters, writer, Ok).unwrap();
        assert_eq!(objects.memory.held(), 0);
        let written: u64 = rewritten.files.iter().map(|file| file.record_count).sum();
        assert_eq!(written, rows.iter().sum::<usize>() as u64);
        let row_groups = |file: &DataFile| {
            let bytes = bytes_of(&objects, &file.path);
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
            reader.metadata().num_row_groups()
        };
        (rewritten.files.iter().map(row_groups).collect(), rewritten.ended_early)
    }

    #[test]
    fn a_merge_whose_dictionaries_fill_its_memory_ends_the_row_group_and_goes_on() {
        let (row_groups, ended_early) = rewritten_with(88, &[60_000, 60_000], true, TARGET);
        assert!(row_groups[0] > 1 && ended_early);
    }

    #[test]
    fn an_input_that_needs_the_new_files_memory_ends_its_row_group() {
        let (row_groups, ended_early) = rewritten_with(64, &[30_000, 30_000, 30_000, 60_000], false, TARGET);
        assert!(row_groups[0] > 1 && ended_early);
        // Enough for the last input and the file.
        assert!(!rewritten_with(256, &[10_000, 20_000], false, TARGET).1);
    }

    #[test]
    fn a_narrow_table_is_sorted_into_files_that_its_memory_can_sort() {
        const ROWS: usize = 1_000_000;
        let objects = Objects {
            memory: crate::memory_bank::MemoryBank::new(32 << 20).open(0),
            ..objects()
        };
        let schema = Arc::new(ArrowSchema::new(vec![longs("c0")]));
        let mut rng = crate::fuzz::Rng::seeded(1);
        let values: Int64Array = (0..ROWS).map(|_| Some(rng.next_u64() as i64)).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
        let input = put(&objects, "t/0.parquet", &batch);
        let rewrite = Rewrite {
            objects: &objects,
            beside: &input.path,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            order: &crate::io::sort::tests::ascending(1, &["c0"]),
            in_order: false,
            run: &Run::new(TARGET, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        };
        let options = crate::io::settings::Compression::Snappy.into();
        let writer = || FileWriter::of_table(schema.clone(), &options, &[], None, table::ROW_GROUPS);
        let written = rewrite.write(all(std::slice::from_ref(&input)), writer, Ok).unwrap();
        assert!(written.files.len() > 1);
        assert_eq!(
            written.files.iter().map(|file| file.record_count).sum::<u64>(),
            ROWS as u64
        );
    }

    #[test]
    fn a_finished_file_gives_its_memory_back_to_the_next_input() {
        let (row_groups, _) = rewritten_with(48, &[60_000, 100_000], false, 3 << 20);
        assert!(row_groups.len() > 1, "{row_groups:?}");
    }

    #[test]
    fn a_worker_merges_as_many_sorted_files_as_its_memory_holds_two_at_the_least() {
        use crate::io::settings::Compression;
        /// How many of six files of `columns` columns, each over a MiB, a worker with `mib` MiB merges into row groups
        /// of `row_group` MiB written with `codec`, while it holds `others` MiB for something else.
        fn merged(mib: usize, row_group: usize, codec: Compression, columns: usize, others: usize) -> usize {
            let memory = crate::memory_bank::MemoryBank::new(mib << 20).open(0);
            let _others = memory.try_take(others << 20).unwrap().unwrap();
            let objects = Objects { memory, ..objects() };
            let fields: Vec<Field> = (0..columns).map(|c| longs(&format!("c{c}"))).collect();
            let schema = Arc::new(ArrowSchema::new(fields));
            let mut rng = crate::fuzz::Rng::seeded(1);
            let mut column = |c: usize| {
                let mut values: Vec<i64> = (0..160 << 10).map(|_| rng.next_u64() as i64).collect();
                if c == 0 {
                    values.sort();
                }
                Arc::new(Int64Array::from(values)) as ArrayRef
            };
            let file = RecordBatch::try_new(schema.clone(), (0..columns).map(&mut column).collect()).unwrap();
            let inputs = [0, 1, 2, 3, 4, 5].map(|file_at| put(&objects, &format!("t/{file_at}.parquet"), &file));
            let order = crate::io::sort::tests::ascending(1, &["c0"]);
            let rewrite = Rewrite {
                objects: &objects,
                beside: &inputs[0].path,
                schema: &schema,
                by: &By::Name {
                    initial: HashMap::new(),
                },
                order: &order,
                in_order: true,
                run: &Run::new(TARGET, u64::MAX, Day::default()),
                parts_in_flight: 4,
                subject: "lake",
            };
            let row_groups = RowGroups {
                bytes: row_group << 20,
                uncompressed: false,
            };
            let options = codec.into();
            let writer = || FileWriter::of_table(schema.clone(), &options, &[], None, row_groups);
            let written = rewrite.write(all(&inputs), writer, Ok).unwrap();
            let merged = written.inputs;
            let file = one(written);
            assert!(file.sort_order.is_some());
            assert_eq!(file.record_count, merged as u64 * (160 << 10));
            merged
        }
        let (zstd, snappy) = (Compression::Zstd(3), Compression::Snappy);
        assert_eq!(merged(64, 128, zstd, 4, 0), 2);
        assert_eq!(merged(64, 1, zstd, 4, 0), 4, "smaller row groups leave more room");
        assert_eq!(merged(64, 1, snappy, 4, 0), 5, "so does a codec that holds nothing");
        assert_eq!(
            merged(64, 1, zstd, 4, 20),
            2,
            "what the worker already holds is no room"
        );
        assert_eq!(merged(64, 128, zstd, 1, 0), 6, "narrower files take less");
        // Reading one of these takes more than writing the new file, so there is no room to try a third.
        assert_eq!(merged(58, 1, snappy, 8, 0), 2);
    }

    #[test]
    fn a_read_counts_the_columns_a_variant_is_shredded_into() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("doc", variant_group(), true)]));
        let docs = parquet_variant::tests::docs(&[r#"{"a":"one","b":"two"}"#, r#"{"a":"three","b":"four"}"#]);
        let batch = RecordBatch::try_new(schema.clone(), vec![parquet_variant::whole(&docs).unwrap()]).unwrap();
        let shredding = crate::io::parquet::Shredding { rows: 1, columns: 10 };
        let codec = &crate::io::settings::Compression::Snappy.into();
        let mut writer = FileWriter::of_table(schema.clone(), codec, &[], Some(shredding), ROW_GROUPS);
        writer.write_batch(batch);
        let (bytes, written) = writer.finish();
        let columns = written.metadata.row_group(0).columns();
        assert_eq!(columns.len(), 6, "metadata, value, and two for each key");
        let input = put_bytes(&objects, "t/shredded.parquet", bytes);
        let by = By::Name {
            initial: HashMap::new(),
        };
        let reading = Reading {
            input: &input,
            schema: &schema,
            by: &by,
            rows_per_batch: 1,
            any_timestamp: false,
            counted: None,
            kept: |_: &RecordBatch| Ok(None),
        };
        let live = reading.open::<String>(&objects, &mut |_| Ok(())).unwrap();
        let uncompressed: i64 = columns.iter().map(|c| c.uncompressed_size()).sum();
        assert_eq!(live.batches.decoded_bytes(), uncompressed as usize);
    }

    #[test]
    fn a_reads_estimate_counts_nulls_and_repeated_values_in_full() {
        let objects = objects();
        let rows = 32 << 10;
        let mut rng = crate::fuzz::Rng::seeded(1);
        let sparse = |row: i64| (row % 1000 == 0).then_some(row);
        let columns: [(&str, ArrayRef); 4] = [
            ("empty numbers", Arc::new((0..rows).map(sparse).collect::<Int64Array>())),
            (
                "empty text",
                Arc::new(
                    (0..rows)
                        .map(|row| sparse(row).map(|n| n.to_string()))
                        .collect::<StringArray>(),
                ),
            ),
            (
                "repeated text",
                Arc::new(
                    (0..rows)
                        .map(|row| Some(format!("{:060}", row % 50)))
                        .collect::<StringArray>(),
                ),
            ),
            (
                "distinct numbers",
                Arc::new((0..rows).map(|_| Some(rng.next_u64() as i64)).collect::<Int64Array>()),
            ),
        ];
        for (name, column) in columns {
            let field = Field::new("c", column.data_type().clone(), true);
            let schema = Arc::new(ArrowSchema::new(vec![field]));
            let file = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
            let input = put(&objects, "t/file.parquet", &file);
            let by = By::Name {
                initial: HashMap::new(),
            };
            let reading = Reading {
                input: &input,
                schema: &schema,
                by: &by,
                rows_per_batch: table::ROWS_PER_BATCH,
                any_timestamp: false,
                counted: None,
                kept: |_: &RecordBatch| Ok(None),
            };
            let mut most_held = 0;
            let mut hold = |bytes: usize| {
                most_held = most_held.max(bytes);
                Ok::<(), String>(())
            };
            let mut live = reading.open(&objects, &mut hold).unwrap();
            while live.next(&reading, &mut hold).unwrap().is_some() {}
            let used = most_held + live.batches.decoded_bytes();
            let estimated = live.batches.most_bytes();
            assert!(estimated * 10 >= used * 9, "{name}: estimated {estimated}, used {used}");
            assert!(estimated <= used * 2, "{name}: estimated {estimated}, used {used}");
        }
    }

    #[test]
    fn a_row_group_larger_than_the_memory_ends_early() {
        let objects = Objects {
            memory: crate::memory_bank::MemoryBank::new(32 << 20).open(0),
            ..objects()
        };
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Binary, true)]));
        // Bytes no codec shrinks: 48 MiB of them, half again what the worker may hold.
        let mut rng = crate::fuzz::Rng::seeded(1);
        let inputs = [(); 4].map(|()| {
            let values: Vec<Vec<u8>> = (0..48 << 10)
                .map(|_| (0..32).flat_map(|_| rng.next_u64().to_le_bytes()).collect())
                .collect();
            let values = arrow_array::BinaryArray::from_iter_values(values);
            let file = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
            put(&objects, &format!("t/{}.parquet", objects::object_id()), &file)
        });
        let row_groups = RowGroups {
            bytes: 1 << 30,
            uncompressed: false,
        };
        let codec = &crate::io::settings::Compression::None.into();
        let writer = || FileWriter::of_table(schema.clone(), codec, &[], None, row_groups);
        let by = By::Name {
            initial: HashMap::new(),
        };
        let rewrite = Rewrite {
            objects: &objects,
            beside: &inputs[0].path,
            schema: &schema,
            by: &by,
            order: &SortOrder::default(),
            in_order: false,
            run: &Run::new(TARGET, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        };
        let written = one(rewrite.write(all(&inputs), writer, Ok).unwrap());
        assert_eq!(written.record_count, 4 * (48 << 10));
        assert!(written.metadata.unwrap().num_row_groups() > 1);
    }

    /// Another writer may store a time as a timestamp that the library that shreds cannot read.
    #[test]
    fn a_variant_the_library_cannot_read_fails_only_a_rewrite_that_shreds() {
        let objects = objects();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new("doc", variant_group(), true)]));
        let object = parquet_variant::tests::docs(&[r#"{"a":1}"#]);
        let object = parquet_variant::whole(&object).unwrap();
        let empty_metadata = vec![1, 0, 0];
        let late = parquet_variant::tests::group_of(&[empty_metadata], &[parquet_variant::tests::timestamp(i64::MAX)]);
        let inputs = [object, late].map(|doc| {
            let file = RecordBatch::try_new(schema.clone(), vec![doc]).unwrap();
            put(&objects, &format!("t/{}.parquet", objects::object_id()), &file)
        });
        let by = By::Name {
            initial: HashMap::new(),
        };
        let rewrite = Rewrite {
            objects: &objects,
            beside: &inputs[0].path,
            schema: &schema,
            by: &by,
            order: &SortOrder::default(),
            in_order: false,
            run: &Run::new(TARGET, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        };
        let codec = &crate::io::settings::Compression::None.into();
        let written = |shredding| {
            let writer = || FileWriter::of_table(schema.clone(), codec, &[], shredding, ROW_GROUPS);
            rewrite.write(all(&inputs), writer, Ok)
        };
        assert_eq!(one(written(None).unwrap()).record_count, 2);
        let shredding = crate::io::parquet::Shredding { rows: 1, columns: 10 };
        let error = written(Some(shredding))
            .err()
            .expect("the late time cannot be shredded");
        assert!(error.contains("a variant cannot be shredded: "), "{error}");
    }

    #[test]
    fn a_column_of_a_type_that_does_not_widen_to_the_tables_fails_the_rewrite() {
        let objects = objects();
        let file = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new("v", Arrow::Utf8, true)])),
            vec![Arc::new(arrow_array::StringArray::from(vec!["x"]))],
        )
        .unwrap();
        let inputs = [put(&objects, "t/a.parquet", &file)];
        let schema = Arc::new(ArrowSchema::new(vec![longs("v")]));
        let writer = || {
            FileWriter::of_table(
                schema.clone(),
                &crate::io::settings::Compression::Snappy.into(),
                &[],
                None,
                ROW_GROUPS,
            )
        };
        let Err(refused) = Rewrite {
            objects: &objects,
            beside: &inputs[0].path,
            schema: &schema,
            by: &By::Name {
                initial: HashMap::new(),
            },
            order: &SortOrder::default(),
            in_order: false,
            run: &Run::new(TARGET, u64::MAX, Day::default()),
            parts_in_flight: 4,
            subject: "lake",
        }
        .write(all(&inputs), writer, Ok) else {
            panic!("a string was written as a 64-bit integer");
        };
        assert!(
            refused.contains("a column is Utf8 in a file and Int64 in the table"),
            "{refused}"
        );
    }
}
