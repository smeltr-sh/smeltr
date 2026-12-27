# Control plane

A system of the [design document](../smeltr-design.md).

A worker runs exactly one deployment: one bundle at one commit. Which one is
not its own decision; it is told, and this is the plane that tells it.

## The leader

The leader is one process holding a git repository, a small store for
what is not configuration (worker credentials, grants, sealed secrets), an
in-memory registry assembled from heartbeats, and the GUI. One leader owns a
data directory: a second started on it is refused, and the refusal names the
directory and says to stop the other leader or give this one a directory of
its own. What somebody did to an account, a role, a setting, a secret or an
enrollment code is a security event: a line in the leader's logs, logged once
its write commits ([observability.md](observability.md)). The leader keeps it
as long as it keeps those logs, and whoever must keep it longer collects the
leader's console output. It validates people, distributes commits, previews changes over
captured data and shows the fleet. It keeps each person's conversations with their AI agent, and
deletes one nobody has added to for the days an administrator sets. What the model is sent of a conversation stays
bounded: past a size, a summary stands in for its older turns, written by the provider where it can and by the
model at the leader's ask where it cannot, while the conversation is kept whole. Standalone means smeltr plus a source plus a destination. A smeltr
process is a leader or a worker; both roles compile into one binary, and
setting a leader address is what makes a process a worker. Running both in
one process spawns a worker that talks to its own leader over the same API an
external one uses ([api.md](api.md)).

```text
worker                                                   leader

  |--- an enrollment code ------------------------------>|
  |<-- a durable credential, stored locally -------------|  enroll

  |--- what I am doing, and what has happened since ---->|
  |<-- what only the leader knows -----------------------|  heartbeat

  |--- fetch what is deployed --------------------------->|
  |<-- objects ------------------------------------------|  config

                      no arrow starts on the right
```

Every exchange is worker-initiated. Workers behind NAT work identically to
public ones, and the leader's picture of the fleet is what workers last said,
never what it observed. A worker that stops talking stays in the view as it
last spoke, until the leader forgets it.

## Groups

Configuration belongs to a group, not to a worker. A group is a named fleet
with its own subtree of the one repository, drawn in its own color; `shared/`
beside the groups holds what several use, and the deployed pointer is the ref
every group deploys by. A group exists on a commit exactly when its subtree there holds
anything, so deleting a group removes the whole subtree. A worker serves one
group, named in its own startup file along with the settings it must hold
before it has heard from a leader. The group is the addressing unit for
health, sampling and access.

## Heartbeat

A short-interval poll, not a standing connection. Up: the worker's identity,
the commit it runs, its threads and what each holds, the metrics
accumulated since the last acknowledged heartbeat, and the progress of every
single-worker source assigned to it. Down: only what the leader
alone knows, such as every capture it still wants from this worker, the
single-worker sources assigned to it, a
certificate authority it has just minted, or an operator's directive to restart
its deployment or shut down. Every answer carries the heartbeat interval. A
worker uses a built-in default until its first heartbeat is answered. A directive names no commit: what to
run is the deployed pointer, and the worker fetches it for itself over plain git and runs
its own group's subtree merged with `shared/`. Each answer also names the commit the
pointer is at, as a cue: a worker that has fetched that commit already does not fetch
again, and one whose beat went unanswered fetches on its own schedule. A commit that moves nothing the
worker runs is not a redeploy. The leader answers that fetch with git's
protocol v2 from its own process, and a lookup file by its SHA-256 from its lookup store, and nothing
else: no path a worker sends returns a file git keeps to itself or one beside
the repository, such as the secret store or the key of the leader's own authority.

A lookup file's bytes do not travel in git. A commit holds a pointer naming
them by SHA-256; the worker fetches the files its own deployment names, checks
each against its pointer and keeps only those. The leader keeps the newest few
versions of each uploaded file name and whatever a branch or a running
deployment names, so a rollback reaches as far back as that.

Git itself stays compact on both sides. The leader packs its repository once
git's own limits are passed, and drops what no ref reaches once git's grace
has passed. A deploy-log or change marker holds the commit it names as a
parent, so what a marker names is kept with it. A worker has no git binary
and gains a pack per fetch, so past the same limit it writes what its fetched
and running commits reach as one pack and removes the rest.

Every exchange with the leader gives up once it has stalled for a time budget,
the first included: the fetch of the root an enrollment code names by
fingerprint, made before the worker can verify the leader at all. A leader
that accepts a connection and never answers costs the worker one failed
attempt, and the worker reports it.

## Assignments

A single-worker source is read by one worker of its group at a time. Every
worker running it says so on its heartbeat, and the leader assigns the source
to one of them. The leader keeps each assignment where it is, and spreads new
ones across the group's workers. The assigned worker reads; the others read
nothing. The source's progress is what every destination has acknowledged: a **cursor**, one position, where the source's
own protocol orders what it holds, or a **ledger**, the items it has read,
where nothing does. A table source has both: its cursor is the oldest commit it has not finished, and its
ledger the data files it has read of that commit and later ones. The assigned worker reports progress on its next
heartbeat, and the leader keeps it, taking it only from the assigned worker:
the cursor in `leader.db`, and the ledger in `ledgers.db`, a store of its own,
so a heartbeat's ledger never makes anything in `leader.db` wait. A ledger is
written before its cursor.

```mermaid
flowchart LR
  run[a worker runs the source] --> beat[its heartbeat says so]
  beat --> assigned{assigned to another worker the leader still hears?}
  assigned -->|yes| idle[it reads nothing]
  assigned -->|no| take[the leader assigns it to this worker]
  take --> resume[it fetches the ledger, resumes, reads]
  resume --> report[progress on each heartbeat]
```

The leader takes an assignment from a worker once the grace period, three
heartbeat intervals, passes without the leader hearing from the worker, or
without the worker listing the source. So a redeploy that briefly runs
nothing keeps its assignments. A worker that says
it is stopping gives them up once its last progress is kept. The next worker
resumes from the last progress the leader kept: what was delivered since is
delivered again. A leader that restarts counts every stored assigned worker as
heard at its own start. An assigned worker that cannot reach the leader keeps
reading, as every worker keeps running its deployment, so a partition between
the two can leave two readers until it heals. That costs duplicates, never
lost records. An assignment that moves opens or closes one reader inside the
running deployment and restarts nothing else.

Progress belongs to a source in its group at the place it reads. The leader
keeps it while any bundle it may run reads the source there: the deployed
commit's, `main`'s head's, or one a worker still runs, and while a worker it
hears lists the source. Once neither is true, the leader forgets the
assignment and its progress, so its store holds what is deployed rather than
all that ever was. While one of those bundles has a source whose settings are
refused, the leader forgets no source's progress, because it does not know where
that source reads. A source that comes back afterwards, by a new deploy or a
rollback, starts afresh, and one that keeps what it reads reads it all again. A
Delta or Iceberg table deleted and created again at the same place is a new
table, and its source starts afresh.

### Table maintenance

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

Maintenance has its own thread and its own
[memory bank](runtime-stages.md#queues-are-the-memory-budget). It runs while the
worker has the table open:

- Within a minute of a commit that takes a multiple of ten, the worker shortens
  the Delta table's log. It does this even when the destination does not
  maintain the table:
  - It writes a checkpoint if one is due. `delta.checkpointInterval` sets the
    number of commits between checkpoints, and a commit that takes a multiple of
    it counts as a tenth commit does.
  - It writes one compacted commit for each ten commits in a row after the
    checkpoint, so the table is read from fewer files.
  - It writes a version checksum file for the checkpoint's version and for each
    commit after it, up to a commit whose file changes it cannot count, so a
    reader can check the table's totals against the log.
- After it writes a checkpoint, a worker whose destination maintains the table
  cleans the log. It also removes the sidecars that no checkpoint references,
  unless the table sets `delta.enableExpiredLogCleanup` to `false`.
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
commit, the worker that makes the next tenth commit shortens it. Several workers
can each expire snapshots in the same hour, and each commits only when it finds
some to expire.

An Iceberg table or branch can set how old its snapshots may get. When neither
does, a default age applies, and a default snapshot count shortens it on a
branch with many commits. Every commit reads the table's metadata, which lists
every snapshot. With frequent commits, five days of snapshots can make it too
large for the catalog or for smeltr, and commits then fail. An age or a minimum
count that the table or branch sets is always followed, so its metadata can
still grow that large.

A partition's small files are merged in the order they were written. When rows
arrive in time order, each new file has rows from a short stretch of time, and a
query for a time range can skip the other files. The order decides only which
files are merged together. A wrong write time can make a query slower, but never
changes a row.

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

A table with one sort column is sorted by it. A table with two or more keeps its
rows on a Hilbert curve instead, so that a query that filters on any one of the
columns can skip files:

```mermaid
flowchart LR
  W["workers write files, each<br/>with its rows' spread"] -->|"compaction adds up<br/>the new files"| D["each maintainer's<br/>spread of the day"]
  D -->|"once a day, by<br/>each maintainer"| P["the table's spreads<br/>and ranges"]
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
- The table property `smeltr.sortRanges` has the table's ranges and up to five
  spreads of its newest data. New files are added to the newest spread until its
  data reaches a quarter of the sorted file cluster size. Then another spread
  starts. When a sixth starts, the oldest is dropped. So the spreads describe
  about as much data as fills one cluster. When every worker writes at least
  that quarter in a day, each spread is one worker's new files of one day. The
  spreads then describe only the last five of those, however much data that is.
- The property is up to about 40 KB for each number column and 140 KB for each
  column of short text. Every version checksum file of a Delta table, and every
  metadata file of an Iceberg table, repeats it.
- Every writer reads the ranges from the property, so files from different
  writers can be merged. Ranges made for another sort order are ignored.
- A file on the curve is not in the table's declared order, so it is not marked
  as sorted. Its name gives the id of its ranges instead.
- Until a table has ranges, its files are sorted by each column in turn. The
  first compaction that reads at least 1,000 rows sets them.

Two rules keep the ranges fitting the data:

1. **Once a day, each maintainer adds its new files to the table's spreads, and
   checks the ranges.** It checks them against all the spreads together, in
   which every row counts the same. The table gets new ranges when one range of
   any sort column has more than a ninth of the rows, not counting the range's
   commonest value. That value does not count because no new ranges could divide
   it. New ranges have about a thirty-second of the rows each. When one value
   has eight ninths of the rows or more, a change among the others is not
   noticed.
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

A worker keeps its spread of the day in memory. If it stops, its new files of
that day are not counted. When several workers add to a Delta table's spreads at
the same moment, each addition is kept. In an Iceberg table, a commit can
replace what another worker added a moment before, so that worker's day is lost.
Saving the property changes the table's metadata, so another engine's write to a
Delta table at that moment can fail and need a retry.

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

A file's name says which cluster it is in, on both formats:
`<writer id>-<file id>-<place>.parquet`. The files of a cluster share one file
id, and their places count up from 0. The name counts only in a file marked as
in the table's order. Any other file is a cluster of its own, so files written
by another tool or an earlier release are merged into clusters too. A file on
the curve is named `<writer id>-<file id>-<place>-<ranges id>.parquet`, and can
be merged with files whose names give the same ranges. If a name is wrong, every
row is kept, but the rows can come out of order. Then the new files are not
marked as sorted, or are copied to names without a ranges id.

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

One commit can replace small files in many partitions. The run commits each time
its new files add up to the target file size. This keeps commit counts low for
tables with many partitions, and if a worker stops, it loses only the work done
since its last commit.

Each run reads the table again, and changes nothing in a table this writer does
not support. The other writers' commits go ahead as before.

## Deploying moves a pointer

What workers fetch is a pointer to one commit of `main`'s history, not `main`
itself. Approving a change moves `main` and the pointer together. Rolling back
moves only the pointer, to an earlier commit, and writes nothing: the fleet is
then *held*, and stays held while `main` moves on, until somebody releases it by
deploying `main`'s head or approves another change. A hold is a warning for as
long as it lasts, naming who held the fleet, when, and how many commits on
`main` it does not run, since a fleet that does not take what was deployed after
it looks to everyone else like a deploy that failed. Every move of the pointer
is a marker in a deploy log the leader keeps beside it, which is where who held
it comes from.

```text
  approve ──► main and the pointer move together          not held
  roll back ──► the pointer moves back, main stays        held
  main moves on ──► the pointer stays                     still held
  release, or approve ──► the pointer moves to main       not held
```

## Lifecycle

A worker runs nothing until it has checked in once; its clone
buys speed, not independence. After that first directive it runs indefinitely
without a leader, subject only to its own stop-after-unreachable setting.
Redeployment is wholesale: fetch, fetch the lookup files it names, read, stop
the old, start the new. A commit that cannot be read is refused before anything
stops. That covers a file that does not parse, an id used twice, a route whose
source does not exist, a grok pattern named like a built-in, an error in the
worker group's own exception answers, and a panic while reading. Nothing is
checked out -- a commit is already an immutable snapshot, and a bundle is read
out of one.

A worker starts a commit only after the leader's answer to its heartbeat names
that commit. The same answer brings the credentials the commit names, so a
deployment starts with every one the leader holds.

```mermaid
flowchart LR
  read[read the commit] -->|refused or panicked| keep[old keeps running; retried on backoff]
  read --> stop[stop the old] --> start[start the new]
  start -->|ready| run[runs the new]
  start -->|crashed, or not ready in time| none[runs nothing; retried on backoff]
```

Opening is the only place a source or destination of a commit that was read can
fail. A problem with one keeps only that one from opening:

- One of its settings is not valid, or it names something the commit does not
  have. A save reports the same error.
- Something it needs is not there, such as a receiver's port that is in use or a
  Kerberos server that does not respond.
- The worker does not have a credential or certificate it names, or cannot use
  it.
- A pipeline or route does not compile. Each source that feeds it stays closed, and
  none of that source's other pipelines run: they would commit records the
  broken pipeline never took.
- A destination cannot write the records it is sent, for example because
  `partitionBy` names a column they do not have.

The rest of the deployment runs. The worker tries again until the source or
destination opens, and the leader raises an issue that says why it is not open.
A credential that arrives after the deployment started restarts it. Until a
destination opens, each source with records for it stops committing once it has
a batch for that destination, and stops reading once its queue is full.

## A worker asked to stop ends its deployment, then says so, then exits

```text
  asked to stop ──► deployment ends ──► last heartbeat ──► exit
                    drained, and        says it is stopping
                    confirmed dead,
                    as for a redeploy
```

Ending a deployment is one drain, bounded like every other step. Every
destination finishes what it holds at once rather than at its own interval, a
receiver answers new requests busy and hands over what it already took, and
each reader commits what lands. What has not landed when the drain ends is
read again by the next deployment, or sent again by its sender.

The notice comes last so that no beat lands after it to say the worker is
back, and so that it carries what the deployment counted and said to its end.
Each step is bounded: a deployment that will not end, or a leader that does
not answer, delays the exit and never prevents it. A notice that does not land
leaves a worker that stopped without one. A second request to stop exits at
once.

## A worker is a supervisor and a deployment, and the deployment is a process

Talking to the leader must never wait on what the worker is running, because
what it is running is the thing that can refuse to stop: a stalled connector
cannot be interrupted, a thread cannot be killed, and a second deployment
beside an abandoned reader is two consumers on one source. So heartbeat,
discovery and deployment run on schedules of their own, and the deployment
runs in a child process the supervisor can end.

```text
  supervisor process                         runtime process
    heartbeat  ── every interval ──► leader
    discovery  ── every interval ──► deployed    one deployment
    deployment ── start, stop, kill ───────────► readers, transform, egress
```

A receiver's port outlives the runtime serving it. The supervisor binds the
address of every receiver its deployment names and hands the socket to each
runtime it starts, so a sender that connects while one runtime stops and the
next starts waits in the socket's queue and is answered by the next, rather
than being refused. A receiver's UDP socket is held the same way, and a
datagram sent meanwhile waits in its buffer until that buffer fills. That is
unix only, since it hands the socket over as an
inherited descriptor; on Windows each runtime binds its own, and a sender that
connects while one runtime is replaced is refused and sends again.

While a TCP receiver cannot open, the runtime stops the held socket from
listening, so a sender is refused rather than left waiting for an answer. The
runtime listens on it again once the receiver opens. Only Linux is known to
stop a listening socket this way. An OTLP port that another signal's receiver
serves stays open, and answers 503 for the signal whose receiver is not open,
so that signal's exporters retry.

## The invariant: no deployment state can stop a worker from being given a new one

A target that will not load, will not start or will not stop is a
bounded attempt followed by a retry, and the newest observation always wins --
ordering is by when this worker looked, never by commit ancestry, so a
rollback is eligible the moment it is seen. Nothing takes a runtime's place
until that runtime is confirmed dead.

It holds while the supervisor, the operating system and the network do. Three
things are outside it, and each is reported rather than recovered from: a host
that is gone, a supervisor that is gone, and a process the operating system
will not confirm dead -- which leaves the worker blocked from deploying, still
heartbeating, and saying so. In all-in-one the supervisor is a thread of the
leader, so a runtime hang is recoverable there and a supervisor hang is not.

A supervisor that is gone confirmed nothing, so the one thing that must not
happen anyway is enforced without it: a runtime holds an advisory lock on its
worker's directory for as long as it lives, and a runtime that cannot take that
lock refuses to start. The operating system releases it when the holder exits,
crash included. So an orphan draining alone keeps it, a replacement supervisor's
first runtime is refused while that lasts, and two readers of one source is the
state the system has no way to reach rather than one it tries to avoid.

## Sampling

Only a worker ever opens a connection to a broker or cluster.
On the leader's invitation a worker taps a source's batches as transform takes them, or reads a source
without advancing it where the source supports that, or taps the records its
pipelines finish for a destination, into a bounded buffer. Every capture takes
a filter, read where it taps: the record as it arrived at a source, the record as
its pipeline finished it at a destination. A capture of a source a block holds
is shown the records that blocked, once, each with why. So is a capture at a
destination the records it refused and keeps, whatever its filter. A capture of a stream source
starts where it asks, at the latest unless it names another start; one that
names another start reads the source itself on every worker, a worker whose
deployment already reads the source included. For a source, the leader runs the
transform over them in process, with preview destinations in place of real
ones. A capture of an SFTP source that names no host key yet reads the key its
server offers, on one worker, and hangs up before signing in, so it is lent no
credential. A capture of a receiver may take what arrives **as sent** in place of its
records: each read of a sender's connection, after TLS, and each datagram,
before the receiver frames any of it, with who sent it, how, and why it closed
a connection unread. It takes no filter, since there is no record yet to read.
A worker running the receiver taps it; one that is not listens on its address
itself, answers nothing, and is refused a port a receiver there holds. One such
request, from invitation to end, is a **capture**. A worker
fills its buffer only while the leader still wants the capture from it. A
credential lent for a capture stays only while the capture is wanted from that
worker or the worker's answer to it is still owed. What the leader holds for
one capture has a fixed ceiling, however many workers answer. Records a block
holds fill it before any other, the rest fill it in the order they arrive,
and once the byte ceiling has cut a record the capture takes no more, except
records a block holds.
A capture does not end on its total
before every worker that held such records when it opened has reported. A worker
holding them takes no other record for the capture, and reports nothing, until it
has shown them. Once a capture
is over at the leader, what the leader holds of it is final. What it holds,
saved, is a **sample**: a bundle file on the branch it was saved to, which
reaches `main` when that branch deploys (`config-plane.md`). The leader reads
worker reports within a bank of their own, and answers busy to a report that
finds no room; the worker sends it again. While a capture fills, a worker
reports the records it caught since its last report. Its reports are numbered,
and the leader takes each number once, in whatever order it arrives: a report
sent again adds nothing, and a report that never arrives, arrives after the
worker's last, or comes from a worker that restarted and numbered again, leaves
only its own records out of the sample.

A capture belongs to whoever opened it, and a person holds one at a time:
opening another drops the last, running or not. Its owner may preview over it
unsaved. A finished capture is held while it is read, and dropped once nobody
has read it for a while; no capture is held past a fixed time from its
opening. What every capture holds together has a ceiling, which counts a
running capture at the most it may grow to. A new capture drops the oldest until it
fits.

## Warnings

The leader raises every warning, because the sharpest one, a worker gone
silent, is one no worker can report about itself. A worker that said it was
stopping is not silent, whatever its kind: going without notice is the one
thing about a gone worker that warns. An ephemeral worker that is gone -- by
its notice, or by a silence longer than the operator allows -- is forgotten,
and leaves the view, the roster and every wait that counts the fleet. Silence
is what the leader was up to hear: a fleet that ran on through the leader's
own outage is not forgotten for it. A permanent one stays in the view, stopped
or silent. Most read the facts workers report; the rest read what the fleet is
running, since a certificate in the deployed bundle runs out on a date no
heartbeat mentions. A warning is derived on every heartbeat, never stored, and
clears when its fact stops. The catalog is fixed: each entry names a subject,
the fact it reads and the sentence that says what to do. The leader serves the
warnings a reader may see to a scraper too, each a series while it holds, so an
alert manager pages on what the Issues page shows and resolves it when the
series goes.

The leader also tells alert channels itself, on a timer of its own, so a fleet
whose workers have all gone quiet is still told. Each channel, a webhook or a
mailbox, takes the kinds of warning ticked for it, in the groups chosen for it.
It is told when one is raised and again when it clears. What each channel was
told is kept in the leader's store and written only once the channel took it,
so a failed send is made again and a restarted leader neither repeats one nor
drops one. A channel muted until a time is told nothing meanwhile; what still
holds when the mute ends is told then. A channel that does not take a send is
itself a warning about the leader.

An entry is a failure, a warning or info. Info is a fact worth knowing that
asks nothing of anyone, such as a worker on another release of the leader's
major. The Issues page, a scraper and the alert channels that take it are given
info, marked as such. The views that judge health leave info out, so none of
them counts it as trouble.

A blocked source warns by what holds it, because each releases differently:
records only a new config lets through, records a destination refused, or a
destination not taking records. The last releases on its own once the
destination is back, so it is a warning where the other two are failures.

A source reading fewer records than it normally does warns, and one reading more
raises info. Its records are judged at four widths, the last 5 minutes, 30 minutes,
6 hours and 24 hours, and at a fifth, the gap. At each of the four, the usual
window is the same window near the same time of day on recent days of the
source's kind; a source whose weekdays do not differ has one kind. A time of day
with too few such days has no usual window and is not judged there. The range is
the usual window scaled by how far that width's learned windows strayed from
theirs, and widened by the source's preset. A width judges a source only where
its usual window holds enough records, so a busy source is judged at every width
and a sparse one at the long ones. The gap judges every source that has been
watched long enough and has had a quiet spell, whatever its widths do: how long
the source has gone without a record, against the longest quiet spell it made in
the past year, lengthened while it has been watched less than a year, with a
margin above it so a longer spell can still be learned. A
source too sparse for any width is judged by the gap alone. A source warns once
some width reads below its range for as many readings in a row as its preset
requires, or once its silence passes that limit, and the warning holds until
some width judges the source and none reads it below its range, or, where only
the gap judges it, until the first record after it began that ends a quiet spell
the gap read below. Records above normal are judged at 30 minutes alone.

A source whose records differ by weekday, such as an office's working days against
its weekend, is judged against days of its own kind. Its days start at its
quietest hour, so that one day holds one day's traffic in whatever time zone it
keeps. Its kinds are none, the weekdays split in two, or each weekday its own,
and a split is kept only where it predicted each of the last four weeks, held
out in turn, better than no split did. A window that reaches into the day
before, as a Monday's 24 hours reach into Sunday, is learned only from windows
on days whose day before was of the same kind as that day before. For an office,
a Monday learns from Mondays. A source is judged once it has a week of records, so
its first weekend is learned before it can warn, and its days are told apart
once it has four weeks. Its kinds are learned again each day. A watched sender's
days are told apart the same way, from its own records.

A source's preset sets how soon a drop warns against how often a brief dip does:
how much wider than its learned spread the range is, and how many readings in a
row below it warn. Fast warns at the first reading and on the most dips;
Sensitive and Balanced wait longer; Quiet waits longest and warns on the fewest.
Each is a point the detector was measured at
(`docs/research/normal-detector/paper.md`), so an editor picks one of four
measured trade-offs, never a value in between. A stop reads below every range,
so the wait alone sets how soon one is seen. Off is a fifth pick, and it never
warns: the source is judged as at Balanced, so its range is still drawn and what
it reads is still learned. A source is at Balanced until an
editor in its worker group picks another on its History tab on the Map, and the
leader keeps the pick with who made it. A pick applies from the next reading, to
everything already learned. The gap is the same at every preset, and at Off it
too never warns.

What a below-normal warning read, and the time a stop held, are not learned, so
an outage does not widen the normal. Nor is a window learned until its width,
and then the readings in a row its preset waits for, have passed since it ended:
a warning that rises in that time leaves the window unlearned. So a drop that
takes its width to show is judged against the normal before it, and is not
taught to that normal while it unfolds. Days not learned are passed over, not
counted, so a lasting drop is still judged against the days before it. It keeps
warning until the source reads inside its range again or an editor says
otherwise. A window with more records is learned, so more records become the new
normal. A source with too little history has no normal yet. A source that is
held, unreachable or on a silent worker is not judged, because a warning that
names the cause is already up. After that warning ends, the source is not judged
at a width while that width's window still contains the stop and the catch-up
after it. The leader keeps for a year when each warning about a source was up
and why it began: the width whose records fell below its range, with the records and
range then, or how long the source had gone without a record. So the warning's end
is known across a restart, and the gap learns a year of quiet spells less those
that warned. The Status page ranks sources by how far each is from the same
normal.

An editor in the source's worker group may do any of three things about it.
Normal and Outage mark what a below-normal warning was. Outage marks a real
outage: the warning turns into info until it ends, stays on the Issues page for
everyone, and is not learned. Normal marks it normal: the warning turns into
info and is learned whole. A warning nobody marked stays a warning, and is not
learned. Reset history forgets what the source read before now, so it has no
normal until it has a week of records again. The source's History tab on the Map
charts its records against its range. It lists the source's warnings of the past
year, including the one that is up, and the source's longest quiet spells, each
shown Normal when it is learned and Outage when it is not. It says when a new
source is not yet judged, when every day of its week is judged alike, and how
long the source may go without a record before it warns. Each warning says why it
began and opens on the records around it: at the width whose records fell below its
range, or, for a warning a quiet spell raised, as the History chart draws them.
Pointing at a warning a width raised, on the chart, draws that width's records and
range over the chart. The warning that is up can be marked from its row on the
Issues page too. A mark names a warning by when it began, so every page marks
the same warning. A window that contains records of a warning marked Normal is
learned without waiting a width. So marking the warning that is up Normal
teaches the level the source reads now, and the warning ends once that normal is
learned, within the hour. The leader keeps each mark, with who made it.

A source's senders are judged as the source is. A sender is one value of one
field of the source's records, such as a firewall's name, or of its stream key
(Observability, Streams). The leader sums what workers count in each five-minute
bucket and writes the bucket once it ends, into a day row for each field and
each value: the buckets the field was counted in, the buckets the value held a
record in, and for a watched sender the records it held in each.

```mermaid
flowchart LR
  W[workers: records by value of each field] --> B[leader: each five-minute bucket, written once it ends]
  B --> D[a day row per field and per value: its buckets, and a watched sender's records in each]
  D -- once a day --> P{sent steadily on seven days in a row}
  P -- yes: watched --> J[judged at the four widths against its own normal]
  D -- a watched sender's records --> J
  J -- below its range at a width, as many readings in a row as its preset requires --> X[Senders below normal]
```

Each day the leader picks which values to watch: a value is watched once it went
no more than an hour without a record, counting only the time its field was
counted, on each of seven days in a row, and it stays watched for a week after.
A field that held one value names no sender, and neither does one that passed
its cap of values on a worker. The pick reads the last two weeks of day rows. A
watched sender keeps its records from the day it is picked, in day rows kept for
the four weeks its normal is learned from. A value the pick stops watching loses
its records, and its day rows once no pick reads them. A newly watched sender is
judged once it has a week of records.

A watched sender is judged at the four widths, below normal only and never by
the gap, at the preset picked for its source's senders. That preset is Quiet
until an editor picks another on the Senders tab: each sender warns on its own,
so a source with many senders has that many chances for a dip to warn. It is
judged only where its field was counted, so a field that a pipeline change takes
out leaves its senders unjudged rather than all below, and so does a bucket the
leader lost to a restart. It is not judged while its source warns that its records
are below normal or that it is blocked, refused, waiting or unreachable, nor on
the reading its source crosses: the source's own warning says more. Senders of
one source that cross on one reading raise one warning that names them, and a
sender that crosses later raises another. The warning says which of its senders
are back within their range, and ends once all of them are.

An editor in the source's worker group marks a sender's warning Normal or
Outage as they do a source's, and a Senders below normal warning is info once
each sender that is still below normal is marked. The senders of a source learn
from the time a source warning marked Normal was up, as the source does. An
editor also stops watching a field, or adds one the pick cannot offer, such as
a number or a nested path. New fields are watched until an editor turns off
Watch new fields; while it is off, a field that comes later is counted but
watched only once an editor checks it. The source's Senders tab on the Map lists
its fields, what the pick read of each, and each watched sender's last day
against its range and how many warnings it raised in the last 30 days; a sender
that is below can be lowered or marked from its row. Each sender opens on its
own chart and its warnings of the past year, as the History tab shows a source.
A field first counted since the day's pick is listed the same day, as learning.

## Upgrades

A released smeltr starts on whatever an earlier supported release left, and
carries it forward with no manual step. A worker takes a deployment from any
leader of its own major release, so besides the leader's own stores the
configuration and the messages between leader and workers cross builds too.

```mermaid
flowchart TD
    start[leader starts] --> stores[leader.db, ledgers.db, registry.db, config.git: run the steps each has not had]
    stores --> serve[serve]
    serve --> fetch{a worker fetches}
    fetch -->|one major release, or one commit| load{it loads the commit}
    fetch -->|anything else| keep[refused: it keeps running what it has, and the leader raises On another build]
    load -->|yes| deploy[it takes the deployment]
    load -->|no: something newer than it knows| hold[it keeps running what it has, and the leader raises Not deploying its target]
    newer[a store a newer build broke] --> refuse[the leader refuses to start, and says why]
```

- **A store has steps.** Each store's version is how many of its ordered
  steps it has had. A step is appended, never edited once released, and a
  test holds every released step to the hash it shipped with. A rebuild that
  adds no step leaves every store as it was.
- **Only a breaking step stops a rollback.** A step is additive when a build
  without it can still use the store: a new table, a plain index, a column a
  row may leave empty. Anything else is breaking, including a change to what
  stored values mean, which is a step of its own. A store keeps the fewest
  steps a build must know to use it, and only a breaking step raises that; an
  older build is refused only below it.
- **A build is its commit.** The date in the version changes on every rebuild
  and does not count. A build with uncommitted edits to its sources is its
  commit and those edits. A build that cannot read its commit fails to build.
- **A release is a tag on `main`, or a patch on the release branch of its
  minor version.** `v1.2.0`, semver. A patch to a minor version that `main`
  has moved past, such as 1.2.1, is cut from `release/1.2`, made from `v1.2.0`
  when the patch is needed, and is merged back to `main` so its notes and
  fixtures are kept there too. A build from the tagged commit with no edits
  carries the release name.
- **Releases of one major work together.** A worker takes deployments from a
  leader of its own major, in either direction. Any other pair, a pre-release
  or a build that is not a release included, must be one commit. Within a
  major, a newer release reads what an older one wrote with the same meaning,
  and an older one refuses what it does not know and never reads it otherwise.
- **A major release is one that breaks that.** It also raises the upgrade
  floor or ships a breaking store step; a minor adds only additive steps, a
  patch adds none, and `just cut-release` refuses a release named otherwise.
- **Messages between builds only grow.** Heartbeat and enrollment messages
  gain optional fields and ignore ones they do not know, so a leader and a
  worker one release apart still hear each other.
- **Config files are upgraded as they are read.** The leader never rewrites a
  file nobody saved.
- **Each release is kept.** `just cut-release` stores the data directory
  and the messages a release writes, and every later build must start on them,
  load the deployment they hold, and read every message.
- **Each release says what it changed.** Its notes are written in
  `website/src/lib/releases.json`, which the release pages on smeltr.sh show.
  From 1.4.0 on, each note links to the pull requests that made its change.
  `just cut-release` and the release workflow refuse a release without dated
  notes there. A GitHub release carries the same notes, and a pre-release has
  none.
- **Nothing from before the first release is upgraded.** A store with no
  record of its steps is refused, with a message to move it aside.
- **A leader says when a newer release is out.** A release leader reads the
  releases published on GitHub, through smeltr.sh, when it starts and once a
  day after, unless an administrator turns that off. The highest release that is
  no pre-release, when it is newer than the leader's, is announced as info
  that links that release's page on smeltr.sh. The request
  names the leader's release, operating system and CPU architecture and nothing
  else about the install. smeltr.sh counts leaders by those, and by the country
  and network the request comes from, never keeping its address. A look that fails raises nothing, so a
  leader that cannot reach smeltr.sh is never noisy.

## Damaged stores

Every store is checked when its process starts. A store that can be had
again is had again; one that cannot stops the process with what is damaged
and how to restore it. Nothing runs on the part of a store that still reads.
A leader checks its stores one at a time, and each takes its steps before the
next is checked:

```mermaid
flowchart TD
    start[a leader starts] --> L{leader.db reads back whole}
    L -->|no| refuseL[refuse to start, naming the file and the copy to restore]
    L -->|yes| LS[keep a copy of leader.db, then its steps]
    LS --> D{ledgers.db reads back whole}
    D -->|no| asideD[set it aside and start an empty one]
    D -->|yes| DS[ledgers.db's steps]
    asideD --> DS
    DS --> R{registry.db reads back whole}
    R -->|no| aside[set it aside and start an empty one]
    R -->|yes| RS[registry.db's steps]
    aside --> RS
    RS --> G{config.git reads back whole}
    G -->|no| refuseG[refuse to start, saying how to restore it]
    G -->|yes| F[remove each damaged lookup file]
    F --> GS[config.git's steps, then serve]
```

A worker removes a damaged clone or lookup file and fetches it again.

- **Reading back whole** is SQLite's own check for a database, and for a
  repository every ref, every commit in their history, and every object under
  each ref's tree, each hashed against its id. A lookup file is hashed against
  its name.
- **`leader.db` has no other copy**, so each start that finds it sound keeps
  one beside it. The refusal names that copy and its age. Restoring it loses
  what changed since, and sources resume from the positions it held.
- **`leader.db` takes its steps before `config.git` is checked.** A start
  refused for a damaged `config.git` has already moved `leader.db` to this
  build, so an earlier build may refuse it. Going back to an earlier build
  means restoring the copy kept before the steps, before any build starts
  again, because each start that finds `leader.db` sound replaces that copy.
- **`ledgers.db` is set aside, not rebuilt.** A source whose ledger the file
  held reads again what the source had read: duplicates, never lost records. The damaged file
  stays beside it, named with the time it was set aside. The first `ledgers.db`
  takes the ledgers `leader.db` kept before `ledgers.db` existed, and
  `leader.db` keeps none after the copy.
- **`registry.db` is set aside, not rebuilt.** The next heartbeats fill the
  empty one with what workers report now. These are not sent again, so they
  start over: the leader's own log lines, the security events among them; the
  series each source's normal is learned from; and each source's past warnings
  and quiet spells, which teach how long it may go without a
  record. The damaged file stays beside it, named with the time it was set
  aside.
- **`config.git` is not rebuilt.** A git host holds its `main` and pushed
  branches but not unpushed saves, changes or the deploy log, so what to
  restore it from is the operator's call. The refusal names the host.
- **A lookup file comes back from where it came:** a worker fetches it from
  the leader, and a leader with a git host from the host's LFS server, for
  `main` and for what runs.

## Seams

The [config plane](config-plane.md) defines what a commit holds; the control
plane decides which commit runs where. The
[secrets boundary](security.md#secrets-boundary) rides the authenticated worker
channel. The heartbeat is [observability](observability.md)'s first consumer.
