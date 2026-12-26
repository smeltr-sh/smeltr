# Control plane

A system of the [design document](../smeltr-design.md).

A worker runs exactly one deployment: one bundle at one commit. Which one is
not its own decision; it is told, and this is the plane that tells it. The
leader holds the repository and a pointer to the commit that is deployed. Each
worker polls the leader with a heartbeat, fetches the commit the pointer names,
and runs its own group's part of it. The leader also assigns the work that only
one worker of a group may do, and raises every warning.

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

## The leader

The leader is one process. It validates people, distributes commits, previews
changes over captured data and shows the fleet. It holds:

- a git repository;
- a small store for what is not configuration (worker credentials, grants,
  sealed secrets);
- a registry assembled from heartbeats, held in memory and mirrored to
  `registry.db`, so a restart keeps what workers last said;
- the GUI.

**One leader owns a data directory.** A second leader started on it is refused.
The refusal names the directory, and says to stop the other leader or give this
one a directory of its own.

**A security event is a line in the leader's logs.** A security event is what
somebody did to an account, a role, a setting, a secret or an enrollment code.
It is logged once its write commits ([observability.md](observability.md)). The
leader keeps it as long as it keeps those logs. Whoever must keep it longer
collects the leader's console output.

**The leader keeps each person's conversations with their AI agent.** It deletes
a conversation nobody has added to for the days an administrator sets. What the
model is sent of a conversation stays bounded: past a size, a summary stands in
for its older turns, while the conversation is kept whole. The provider writes
the summary where it can, and the model writes it at the leader's ask where the
provider cannot.

**A smeltr process is a leader or a worker.** Both roles compile into one
binary, and setting a leader address is what makes a process a worker. Running
both in one process spawns a worker that talks to its own leader over the same
API an external one uses ([api.md](api.md)). Standalone means smeltr plus a
source plus a destination.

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

A heartbeat is a short-interval poll, not a standing connection.

Up, the worker says:

- its identity;
- the commit it runs;
- its threads and what each holds;
- the metrics accumulated since the last acknowledged heartbeat;
- the progress of every single-worker source assigned to it.

Down, the leader says only what the leader alone knows, such as:

- every capture it still wants from this worker ([captures](captures.md));
- the single-worker sources assigned to this worker;
- a certificate authority it has just minted;
- an operator's directive to restart the worker's deployment or shut down.

Every answer carries the heartbeat interval. A worker uses a built-in default
until its first heartbeat is answered.

## Fetching what is deployed

A directive names no commit. What to run is the deployed pointer: the worker
fetches it for itself over plain git, and runs its own group's subtree merged
with `shared/`.

- Each heartbeat answer names the commit the pointer is at, as a cue. A worker
  that has fetched that commit already does not fetch again. A worker whose beat
  went unanswered fetches on its own schedule.
- A commit that moves nothing the worker runs is not a redeploy.
- The leader answers the fetch with git's protocol v2 from its own process, and
  a lookup file by its SHA-256 from its lookup store, and nothing else. No path
  a worker sends returns a file git keeps to itself or one beside the
  repository, such as the secret store or the key of the leader's own authority.

**A lookup file's bytes do not travel in git.** A commit holds a pointer naming
them by SHA-256. The worker fetches the files its own deployment names, checks
each against its pointer and keeps only those. The leader keeps the newest few
versions of each uploaded file name and whatever a branch or a running
deployment names, so a rollback reaches as far back as that.

**Git itself stays compact on both sides.** The leader packs its repository once
git's own limits are passed, and drops what no ref reaches once git's grace has
passed. A deploy-log or change marker holds the commit it names as a parent, so
what a marker names is kept with it. A worker has no git binary and gains a pack
per fetch, so past the same limit it writes what its fetched and running commits
reach as one pack and removes the rest.

**Every exchange with the leader gives up once it has stalled for a time
budget.** That includes the first: the fetch of the root an enrollment code
names by fingerprint, made before the worker can verify the leader at all. A
leader that accepts a connection and never answers costs the worker one failed
attempt, and the worker reports it.

## Assignments

A single-worker source is read by one worker of its group at a time. Every
worker running it says so on its heartbeat, and the leader assigns the source
to one of them. The assigned worker reads; the others read nothing. The leader
keeps each assignment where it is, and spreads new ones across the group's
workers.

```mermaid
flowchart LR
  run[a worker runs the source] --> beat[its heartbeat says so]
  beat --> assigned{assigned to another worker the leader still hears?}
  assigned -->|yes| idle[it reads nothing]
  assigned -->|no| take[the leader assigns it to this worker]
  take --> resume[it fetches the ledger, resumes, reads]
  resume --> report[progress on each heartbeat]
```

### Progress

A source's progress is what every destination has acknowledged. It has one of
two forms, or both:

- A **cursor** is one position. A source has one where its own protocol orders
  what it holds.
- A **ledger** is the items the source has read. A source has one where nothing
  orders what it holds.
- A table source has both. Its cursor is the oldest commit it has not finished,
  and its ledger the data files it has read of that commit and later ones.

The assigned worker reports progress on its next heartbeat. The leader keeps it,
and takes it only from the assigned worker. The cursor is kept in `leader.db`.
The ledger is kept in `ledgers.db`, a store of its own, so a heartbeat's ledger
never makes anything in `leader.db` wait. A ledger is written before its cursor.

Progress belongs to a source in its group at the place it reads. The leader
keeps it while either of these holds:

- A bundle the leader may run reads the source there: the deployed commit's,
  `main`'s head's, or one a worker still runs.
- A worker the leader hears lists the source.

Once neither holds, the leader forgets the assignment and its progress, so its
store holds what is deployed rather than all that ever was. A source that comes
back afterwards, by a new deploy or a rollback, starts afresh, and one that
keeps what it reads reads it all again.

While the leader cannot tell where every source reads, it forgets no source's
progress. It cannot tell when either of these holds:

- One of those bundles has a source whose settings are refused.
- A bundle that a worker runs cannot be read.

A Delta or Iceberg table deleted and created again at the same place is a new
table, and its source starts afresh.

### When an assignment moves

An assignment leaves a worker in two cases:

- The grace period, three heartbeat intervals, passes without the leader hearing
  from the worker, or without the worker listing the source. So a redeploy that
  briefly runs nothing keeps its assignments.
- The worker says it is stopping. It gives its assignments up once its last
  progress is kept.

The next worker resumes from the last progress the leader kept: what was
delivered since is delivered again. An assignment that moves opens or closes one
reader inside the running deployment and restarts nothing else. A leader that
restarts counts every stored assigned worker as heard at its own start.

An assigned worker that cannot reach the leader keeps reading, as every worker
keeps running its deployment. So a partition between the two can leave two
readers until it heals. That costs duplicates, never lost records.

### Tables

Every Delta table, and every table a destination maintains, is assigned the same
way, by the destination and the table's location. Every worker writing it lists
it while it has the table open, and only the assigned worker maintains it
([destinations](destinations.md#table-maintenance)). A table's assignment
carries no progress, and the leader forgets it once no worker it hears lists the
table.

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

## Warnings

The leader raises every warning, because the sharpest one, a worker gone
silent, is one no worker can report about itself.

### The catalog

The catalog is fixed: each entry names a subject, the fact it reads and the
sentence that says what to do. A warning is derived each time the warnings are
read, and once every heartbeat interval on the leader's own timer. It is never
stored, and it clears when its fact stops. Most entries read the facts workers
report. The rest read what the fleet is running, since a certificate in the
deployed bundle runs out on a date no heartbeat mentions.

An entry is a failure, a warning or info. Info is a fact worth knowing that
asks nothing of anyone, such as a worker on another release of the leader's
major. The Issues page, a scraper and the alert channels that take it are given
info, marked as such. The views that judge health leave info out, so none of
them counts it as trouble.

A blocked source warns by what holds it, because each releases differently:

| what holds the source | entry |
|---|---|
| records only a new config lets through | failure |
| records a destination refused | failure |
| a destination not taking records | warning, because it releases on its own once the destination is back |

A source reading fewer records than it normally does warns, and one reading
more raises info. A watched sender reading fewer records than its normal warns
too. How a normal is learned and judged is in
[normal detection](normal-detection.md).

### A worker that is gone

Going without notice is the one thing about a gone worker that warns. A worker
that said it was stopping is not silent, whatever its kind.

- An ephemeral worker that is gone, by its notice or by a silence longer than
  the operator allows, is forgotten. It leaves the view, the roster and every
  wait that counts the fleet.
- A permanent worker stays in the view, stopped or silent.

Silence is what the leader was up to hear: a fleet that ran on through the
leader's own outage is not forgotten for it.

### Who is told

The leader serves the warnings a reader may see to a scraper too, each a series
while it holds. So an alert manager pages on what the Issues page shows, and
resolves it when the series goes.

The leader also tells alert channels itself, on a timer of its own, so a fleet
whose workers have all gone quiet is still told. Each channel is a webhook or a
mailbox.

- A channel takes the kinds of warning ticked for it, in the groups chosen for
  it.
- It is told when a warning is raised and again when it clears.
- What each channel was told is kept in the leader's store, and written only
  once the channel took it. So a failed send is made again, and a restarted
  leader neither repeats one nor drops one.
- A channel muted until a time is told nothing meanwhile. What still holds when
  the mute ends is told then.
- A channel that does not take a send is itself a warning about the leader.

## Seams

The [config plane](config-plane.md) defines what a commit holds; the control
plane decides which commit runs where. The
[secrets boundary](security.md#secrets-boundary) rides the authenticated worker
channel. The heartbeat is [observability](observability.md)'s first consumer,
and its answer carries the invitation to a [capture](captures.md). An assignment
names the worker that maintains a [destination](destinations.md)'s table.
[Normal detection](normal-detection.md) judges what a source reads, and what it
finds is a warning here. [Upgrades](upgrades.md) says which leader's deployments
a worker takes.
