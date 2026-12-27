# Destinations

A system of the [design document](../smeltr-design.md).

A destination sends the delivery units it is handed
([runtime stages](runtime-stages.md#destination)). A destination also looks
after each Delta table it writes, and each Iceberg table it maintains. One
worker of its group is assigned to the table. It writes a Delta table's
checkpoints, and where the destination maintains the table, it also keeps the
files few and the rows in the table's sort order. An Elasticsearch destination
can create the data streams it writes to.

```mermaid
flowchart LR
  W[every worker writing the table] -->|lists it on its heartbeat| L[leader]
  L -->|assigns the table to one of them| A[assigned worker]
  A --> M["every minute: checkpoint, compacted commits, version checksums"]
  A --> H["every hour: snapshots or log, small files, sorted file clusters"]
  A --> D["once a day: orphan files, sidecars, deleted rows, the table's ranges"]
```

## Table maintenance

Every Delta table, and every table a destination maintains, is assigned to one
worker of its group ([control plane](control-plane.md#assignments)), and only
the assigned worker maintains it. Maintenance has its own thread and its own
[memory account](runtime-stages.md#queues-are-the-memory-budget):

- Every minute, it writes a Delta table's checkpoint if one is due.
  `delta.checkpointInterval` sets the number of commits between checkpoints. It
  does this even when the destination does not maintain the table.
- In the same run, it writes one compacted commit for each group of commits in
  a row after the checkpoint, so the table is read from fewer files. It does
  this even when the destination does not maintain the table.
- In the same run, it writes a version checksum file for the checkpoint's version
  and for each commit after it, up to a commit whose file changes it cannot count,
  so a reader can check the table's totals against the log. It does this even when
  the destination does not maintain the table.
- Every hour, it expires an Iceberg table's snapshots or cleans a Delta table's
  log, and rewrites a partition's small files once they add up to the table's
  target file size. With them it merges the partition's sorted file clusters that
  are not full.
- Once a day, it also removes the table's orphan files, and rewrites any
  partition's small files once there are two.
- Once a day, it also removes a Delta table's sidecars that no checkpoint
  references, unless the table sets `delta.enableExpiredLogCleanup` to `false`.
- Once a day, it also rewrites any file, whatever its size, with more than 5% of
  its rows deleted. Until then, each query reads the deleted rows and leaves
  them out. In Iceberg, only deletes that name one data file count, because the
  count comes from the table's metadata.

### How long an Iceberg table keeps its snapshots

An Iceberg table or branch can set how old its snapshots may get. When neither
does, a default age applies, and a default snapshot count shortens it on a
branch with many commits. Every commit reads the table's metadata, which lists
every snapshot. With frequent commits, five days of snapshots can make it too
large for the catalog or for smeltr, and commits then fail. An age or a minimum
count that the table or branch sets is always followed, so its metadata can
still grow that large.

### Which small files are merged together

A partition's small files are merged in the order they were written. When rows
arrive in time order, each new file has rows from a short stretch of time, and a
query for a time range can skip the other files. The order decides only which
files are merged together. A wrong write time can make a query slower, but never
changes a row.

### A table's sort order

An Iceberg or Delta table can have a sort order. A destination's `sortOrder` is
the default for every table it writes. A pipeline can name another, or set an
empty list for none. Smeltr sets the order on a table it creates. With `evolve
schema` on, it also sets it on an Iceberg table that never had one, or a Delta
table that has none.

Delta defines no sort order. A Delta table that Smeltr creates with a sort order
and no partition columns is a clustered table, and the order's columns are its
clustering columns. Any other Delta table keeps the order in the table property
`smeltr.sortOrder`. Smeltr never turns an existing table into a clustered one. A
clustered table, whoever created it, is sorted by its clustering columns, and
not by the property or by what a pipeline or the destination names. Each file
Smeltr sorts names the order in a tag. The table and the tag name each column by
its physical path, which stays the same when the column is renamed.

In a clustered table, each file that compaction merges from sorted files names
Smeltr as its clustering provider. Any other file that Smeltr writes names no
provider, so another engine can still cluster it. Compaction leaves alone every
file that names another provider, whatever its size and however many of its rows
are deleted.

### Two or more sort columns

A table with one sort column is sorted by it. A table with two or more keeps its
rows on a Hilbert curve instead, so that a query that filters on any one of the
columns can skip files:

```mermaid
flowchart LR
  W["workers write files, each<br/>with its rows' spread"] -->|"compaction adds up<br/>the new files"| D["the day's spread"]
  D -->|"once a day"| P["the table's spread<br/>and ranges"]
  P -->|"every writer<br/>uses the ranges"| W
  W -->|"merges of files<br/>on the same ranges"| C["sorted file clusters"]
  P -.->|"new ranges strand clusters<br/>that are not full"| O["clusters on<br/>earlier ranges"]
  O -->|"once they fill a cluster together,<br/>each file is sorted again"| C
```

- Each column's values are divided into 32 ranges that have about as many rows
  each. A value that many rows share has a range of its own, and the other
  values share the rest. A row's place on the curve comes from its range in each
  column. The curve always steps to a neighbouring range, so rows close together
  on it have close values in every column. Rows in one place are sorted by each
  column in turn.
- A column's spread is a KLL sketch of its values. A column with many values in
  a file is sampled. Its values are divided into groups of equal size. The
  sketch takes one value from each group, picked at random, and counts it for
  the whole group. Each file's footer has the sketch of each sort column, up to
  about 20 KB each for numbers and short text, and the ranges that sorted the
  file. A merge adds up the sketches of the files it reads instead of looking at
  every row again, so its sketches still count rows that have been deleted. Each
  file it writes has a share of the sum.
- The table property `smeltr.sortRanges` has the table's ranges and the spread
  of its newest data, as much as fills one sorted file cluster. Each save
  replaces the whole property, so it does not grow. Every version checksum file
  of a Delta table, and every metadata file of an Iceberg table, repeats it.
  Every writer reads the ranges from it, so files from different writers can be
  merged. Ranges made for another sort order are ignored.
- A file on the curve is not in the table's declared order, so it is not marked
  as sorted. Its name gives the id of its ranges instead.
- Until a table has ranges, its files are sorted by each column in turn. The
  first compaction that reads at least 1,000 rows sets them.

Two rules keep the ranges fitting the data:

1. **Once a day, compaction checks the table's ranges.** It adds the spread of
   the day's new files to the table's spread, weighted by bytes, so older data
   counts for less each day. The table gets new ranges when one range of any
   sort column has more than a ninth of the rows, not counting the range's
   commonest value. That value does not count because no new ranges could divide
   it. New ranges have about a thirty-second of the rows each. When one value has
   eight ninths of the rows or more, a change among the others is not noticed.
2. **Clusters on earlier ranges are brought together once they add up to the
   sorted file cluster size.** Files on the same ranges are always merged with
   each other, whether or not the table still uses those ranges. When a
   partition's clusters that are not full, on two or more earlier sets of
   ranges, add up to that size, the daily run makes one set of ranges from their
   files' own spreads. It sorts each file again by that set, and later runs
   merge them. The result is a full cluster unless sorting and merging make the
   files more than a quarter smaller, so its rows are seldom sorted again. In a
   partition that stops growing before they add up to that size, those clusters
   stay apart.

The day's spread is in the memory of the worker that maintains the table. If the
worker stops, that day's new files are not counted. Saving the property changes
the table's metadata, so another engine's write to a Delta table at that moment
can fail and need a retry.

Small files on earlier ranges that are too few to make one file are sorted again
with the partition's other small files.

When the table's sort order changes to another of two or more columns, clusters
that are not full on the curve of the old one are merged with each other too.
That merge sorts their rows by the new order. Full clusters stay on the old one.

New rows of a column that only grows, such as a time, are past the end of the
table's ranges, so they are all in one range until the ranges change. The other
columns alone place them on the curve. A time that comes first in the sort order
is still in order within each place, so a query for a time range can skip files
too.

Each added column makes a filter on any of the others read more files, so the
destination's form warns from the third column on.

### Sorted file clusters

Smeltr sorts each file as it writes it. When Smeltr cannot sort by the order, it
writes the files unsorted. Compacting files on the same order and ranges merges
them without sorting them again. A merge can write several files, each near the
target file size. Rows are in order, or on the curve, within each file and from
one file to the next, so a query that filters on a sort column can skip whole
files.

The files that one merge writes are a sorted file cluster. A query that filters
on the only sort column can read as little as one file of each cluster, so the
fewer the clusters, the fewer files it reads. Clusters are merged until they are
full, at three quarters of the sorted file cluster size. That size is never less
than the target file size, and is 100 GiB unless the destination sets it.

A merge takes all of a partition's small sorted files, then the clusters that
are not full, smallest first. It ends at the largest cluster that is no larger
than everything smaller together:

```text
  small files   clusters    merged               waiting
  1 GB          1, 2, 8     1 + 1 + 2 = 4        8
  1 GB          1, 2, 4     1 + 1 + 2 + 4 = 8    none
  1 GB          2, 8        the small files      2, 8
```

So each cluster merged at least doubles, as long as they all fit in one merge,
and a row is rewritten few times, not every hour. A partition keeps some
clusters that are not full, and once data stops arriving they stay. One run
takes clusters only until they add up to the sorted file cluster size, so a
partition with many small clusters is rewritten over several runs.

### What a merge takes in memory and cores

A cluster's files are in order from one to the next, so a merge reads them as
one file, a part at a time. It needs memory for a part of each cluster, and for
one footer of each: that of the file it is reading. It reads each footer twice,
first to plan that memory and again when it comes to the file. It takes fewer
clusters when a part of each would not fit in the worker's memory for table
maintenance, but at least two. Of those that fit, it also leaves out the last
while it is larger than all before it together. The others go to the next merge
of the same run. That merge may rewrite a large cluster for little new data. A
cluster left over alone waits.

When memory is still free after a merge has taken its clusters, the merge
fetches the next part of each cluster while it reads the one before. When memory
is not free, it waits for each part as it comes to it.

A merge encodes its files on other threads while it goes on merging, on cores
that the worker leaves free. It adds these threads one at a time, and gives them
up one at a time when no core is free. A file destination that is behind can
take a free core first, because a merge waits to see that the core stays free.
Without a free core, or without memory for the rows that wait, it encodes on its
own thread.

The fewer clusters a merge has memory for, the more often a row is rewritten
before its cluster is full. When a merge leaves clusters out for lack of memory
and has room for fewer than 10, the run logs a warning that says how much memory
10 would take.

### What a file's name says

A file's name says which cluster it is in: `<cluster id>-<place>.parquet`, on
both formats. The name counts only in a file marked as in the table's order. Any
other file is a cluster of its own, so files written by another tool or an
earlier release are merged into clusters too. A file on the curve is named
`<cluster id>-<place>-<ranges id>.parquet`, and can be merged with files whose
names give the same ranges. If a name is wrong, every row is kept, but the rows
can come out of order. Then the new files are not marked as sorted, or are
copied to names without a ranges id.

### Files that are not in the sort order

Small files not in the table's sort order (such as files written before the
order was set, or left unsorted by another writer) are sorted during compaction.
The daily run does this even if a partition has only one small file. A later run
merges the sorted files. A full-size file stays unsorted until it is rewritten
for its deleted rows.

Compaction reads these files until it has the rows of one full new file. When a
core and enough memory are free, it sorts and uploads that file on another
thread while it reads on. Otherwise it finishes the file before it reads on. It
takes free cores as a merge does, but gives one up only when the file on it is
done.

### Commits

One commit can replace small files in many partitions. The run commits each time
its new files add up to the target file size. This keeps commit counts low for
tables with many partitions, and if a worker stops, it loses only the work done
since its last commit.

Each run reads the table again, and changes nothing in a table this writer does
not support. The other writers' commits go ahead as before.

## Elasticsearch data streams

An Elasticsearch destination with auto-create on creates the data streams it
writes to, so new data is onboarded in smeltr alone. After that, an admin
changes a data stream in Elasticsearch, and smeltr leaves the change in place.

```mermaid
flowchart TD
  R[first record for a name] --> E{name exists?}
  E -- "yes, not made by smeltr" --> S[send, change nothing]
  E -- "yes, made by smeltr" --> A[add missing fields]
  E -- no --> W{another template has<br/>a higher priority?}
  W -- yes --> X[refuse the name's records]
  W -- no --> C[write component template,<br/>then index template]
  C --> D[create data stream]
  D --> A
  A --> S
```

Each data stream has an index template of its own, which matches that one name.
It lists smeltr's component template first and the destination's component
templates after it. The later one wins, so the admin's templates win over the
types smeltr gives.

- The worker writes the index template once. It adds later fields to smeltr's
  component template, which the next backing index takes, and to the write
  index. What else an admin set in the component template stays.
- A field keeps its first type, because Elasticsearch cannot change the type of
  an indexed field. The worker logs a warning and keeps sending. It does the
  same when Elasticsearch refuses a new field.
- When several pipelines write one data stream, it has the fields of all of
  them.
- Elasticsearch applies only the matching index template with the highest
  priority, and accepts one of a lower priority without an error. So the worker
  compares the priorities before it writes anything. Elasticsearch itself
  refuses a template of an equal priority, and the worker then refuses the
  name's records.

A data stream needs a time in `@timestamp`, so a save refuses a pipeline that
writes there without one. It refuses a source without one too, when the
group's answers send its unmatched or unprocessable records there.

The costs: the credential needs the right to manage index templates, each name
costs requests before its first record, and a template stays in the
cluster after the destination that made it is gone.

## Seams

The [control plane](control-plane.md) assigns each table to the worker that
maintains it. The [runtime stages](runtime-stages.md) give table maintenance a
memory account of its own.
