# Destinations

A system of the [design document](../smeltr-design.md).

A destination sends the delivery units it is handed ([runtime
stages](runtime-stages.md#destination)). A destination also does table
maintenance on each Delta table it writes and each Iceberg table it maintains.
Every worker that writes the table takes part. One of them writes each
checkpoint of a Delta table. Where the destination maintains the table, each
maintainer compacts the files it wrote, in the table's sort order. One
maintainer, the caretaker, also compacts the files at least a day old and
removes orphan files. An Elasticsearch destination can create the data streams
it writes to.

```mermaid
flowchart LR
  W[every worker writing the table] -->|its tenth commit| M["within a minute: checkpoint, compacted commits, version checksums; log cleanup where it maintains the table"]
  W --> H["every hour: Iceberg snapshots, its small files, its sorted file clusters"]
  W --> D["once a day: its files with deleted rows, the table's ranges"]
  W -->|the lowest writer id| C[caretaker]
  C --> O["every hour: files at least a day old"]
  C --> P["once a day: orphan files"]
```

## Table maintenance

The workers that write a Delta or Iceberg table maintain it. They never talk to
each other about it, and the leader has no part in it. What a worker does
follows from the table:

- **Its own files.** When the destination maintains the table, a worker puts its
  writer id in the name of each data file it writes. It compacts the files that
  have its own id.
- **A tenth commit.** A commit that takes a multiple of ten makes its worker
  shorten the Delta table's log. Only one commit can take each version, so only
  one worker does this for it.
- **The lowest writer id.** The worker with the lowest id among the table's
  recent files is the table's caretaker, which does what one worker must do for
  the whole table.

```mermaid
flowchart LR
  A["worker 1a…"] -->|"1a…-*.parquet"| T[("table")]
  B["worker 7c…"] -->|"7c…-*.parquet"| T
  T -->|"files with 1a…"| A
  T -->|"files with 7c…"| B
  T -->|"lowest id: files a day old,<br/>orphan files"| A
```

A data file's name starts `<writer id>-<file id>`. The file id is a UUIDv7,
which records when the worker started the file. When the destination does not
maintain the table, the name starts with the file id.

A writer id is made from the worker's id, the destination and the table's
location. So a worker keeps its id through a restart, and has a different one in
each table, which spreads the caretakers over the workers. A worker that starts
with an empty state directory gets new ids.

A file is recent when it was started less than two hours before the table's
newest file. The names of the files say when each was started. A file dated
later than now is not counted, because the clock that named it was wrong. When
the caretaker stops writing, the next lowest id takes its place. It does so once
a file is started two hours after the caretaker's last one. Until a worker has
read the files, it may take itself for the caretaker when it is not. Two workers
may then merge the same files, and the later commit is dropped. No row is lost.
A Delta table's files are read from its checkpoint, so a new lowest id is not
seen until the table's next checkpoint. Until the table has a checkpoint, every
worker is a caretaker.

Maintenance has its own thread and its own [memory
account](runtime-stages.md#queues-are-the-memory-budget). It runs while the
worker has the table open:

- Within a minute of a commit that takes a multiple of ten, the worker shortens
  the Delta table's log. It does this even when the destination does not
  maintain the table:
  - It writes a checkpoint when its commit took a multiple of
    `delta.checkpointInterval`, the number of commits between checkpoints. Such
    a commit counts as a tenth commit does.
  - It writes one compacted commit for each ten commits in a row after the
    checkpoint, so the table is read from fewer files.
  - It writes a version checksum file for the checkpoint's version and for each
    commit after it, up to a commit whose file changes it cannot count, so a
    reader can check the table's totals against the log.
- After it writes a checkpoint, a worker whose destination maintains the table
  cleans the log. It also removes the sidecars that no checkpoint references.
- Every hour, it expires an Iceberg table's snapshots.
- Every hour, it rewrites its own small files of a partition once they add up to
  the table's target file size. With them it merges its sorted file clusters
  there that are not full. The caretaker also takes every other file that is at
  least a day old. A file's age comes from its name. The age of a file without a
  writer id comes from the table. In Iceberg, such a file counts as old once the
  snapshot that added it has expired. So the clusters that several workers left
  in a partition are merged with each other after a day, and so are files that
  another tool wrote.
- Once a day, it also rewrites a partition's small files once there are two.
- Once a day, the caretaker also removes the table's orphan files.
- Once a day, it also rewrites any file, whatever its size, with more than 5% of
  its rows deleted. Until then, each query reads the deleted rows and leaves
  them out. The file's own writer does this, or the caretaker once that writer
  has no recent file. In Iceberg, only deletes that name one data file count,
  because the count comes from the table's metadata.

If a worker stops before it shortens the log, or another tool makes the tenth
commit, the worker that makes the next tenth commit shortens it. A checkpoint
that was not written waits for the next multiple of `delta.checkpointInterval`.
Several workers can each expire snapshots in the same hour, and each commits
only when it finds some to expire.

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

### A table's comments

With `evolve schema` on, smeltr gives an Iceberg or Delta table and its columns
their comments, in one commit when a destination opens the table. A table
without a comment takes the first `__destination.tableDescription` that is not
blank among the records it is opened for. Each column without a
comment—including nested columns—takes the description of its field. A pipeline
describes its own fields in `__destination.columnDescriptions`, and that
description wins over the schemas'. If two of its schemas describe a field, the
one the pipeline lists first is used. The whole description is written, on one
line. A record that a destination refuses gives no description to the table that
takes refused records. Smeltr never changes a comment that is already there. A
comment that someone clears is given again the next time a destination opens the
table. If a table refuses one comment, it gets none of them, and records are
still written.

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
sorted by Smeltr records the order in a tag, while files on the curve do not.
The table and the tag name each column by its physical path, which stays the
same when the column is renamed.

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
  W["workers write files, each<br/>with its rows' spread"] -->|"compaction adds up<br/>the new files"| D["each maintainer's<br/>spread of the day"]
  D -->|"once a day, from the first worker<br/>and from those that differ"| P["the table's spreads<br/>and ranges"]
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
  the whole group. Each file's footer has the sketch of each sort column, and
  the ranges that sorted the file. A sketch is up to about 8 KB for numbers and
  28 KB for short text. A merge adds up the sketches of the files it reads
  instead of looking at every row again, so its sketches still count rows that
  have been deleted. Each file it writes has a share of the sum.
- The table property `smeltr.sortRanges` has the table's ranges and one spread
  for each of the last five days on which files were added to it. The first
  worker of a day adds the files it has read to that day's spread. A later
  worker adds its files only when they are spread differently from it: when, in
  any sort column, more than a ninth of their rows lie at other values.
- Workers that write similar values change the property once a day. Workers that
  write different values each change it, so the ranges fit all their values.
  Values that are always new, such as times, differ between workers whose daily
  runs are hours apart, because each run adds the files written since the last
  run. A day counts for as many rows as were added to it, which can be fewer
  than the table got that day. A table that gets little data a day has ranges
  made from little data. When its values keep changing, it gets new ranges
  often.
- Each change to the property changes the table's metadata. On a Delta table,
  that can make another engine's
  [concurrent write fail](https://docs.delta.io/concurrency-control/#metadatachangedexception).
- The property is less than 40 KB for each number column and 150 KB for each
  column of short text. Every version checksum file of a Delta table, and every
  metadata file of an Iceberg table, repeats it.
- Every writer reads the ranges from the property, so files from different
  writers can be merged. Ranges made for another sort order are ignored.
- A file on the curve is not in the table's declared order, so it is not marked
  as sorted. Its name gives the id of its ranges instead.
- Until a table has ranges, its files are sorted by each column in turn.

Two rules keep the ranges fitting the data:

1. **Once a day, each maintainer compares its new files with that day's spread.
   When it adds them, it checks the ranges.** It checks them against the five
   days' spreads together, in which every row counts the same. The table gets
   new ranges when one range of any sort column has more than a ninth of the
   rows, not counting the range's commonest value. That value does not count
   because no new ranges could divide it. New ranges have about a thirty-second
   of the rows each. When one value has eight ninths of the rows or more, a
   change among the others is not noticed.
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

A worker keeps its spread of the day in memory. When several workers add to a
Delta table's spreads at the same moment, each addition is kept. In an Iceberg
table, a commit can replace what another worker added a moment before, so that
worker's day is lost.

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

A file's name says which cluster it is in, on both formats:
`<writer id>-<file id>-<place>.parquet`. The files of a cluster share one file
id, and their places count up from 0. The name counts only in a file marked as
in the table's order. Any other file is a cluster of its own, so files written
by another tool or an earlier release are merged into clusters too. A file on
the curve is named `<writer id>-<file id>-<place>-<ranges id>.parquet`, and can
be merged with files whose names give the same ranges. If a name is wrong, every
row is kept, but the rows can come out of order. Then the new files are not
marked as sorted, or are copied to names without a ranges id.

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

The [runtime stages](runtime-stages.md) give table maintenance a memory account
of its own.
