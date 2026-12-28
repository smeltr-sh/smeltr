# Upgrades

A system of the [design document](../smeltr-design.md).

A released smeltr starts on whatever an earlier supported release left, and
carries it forward with no manual step. A worker takes a deployment from any
leader of its own major release, so besides the leader's own stores the
configuration and the messages between leader and workers cross builds too.
Every store is checked when its process starts. A damaged one is recovered
where it can be, and otherwise stops the process.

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

## What crosses builds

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
- **`just cut-release` writes the release's name into `Cargo.toml` as smeltr's
  version.** The SBOM takes smeltr's version from it. A release candidate
  commits nothing, so its SBOM lists smeltr with the version of the release
  before it.
- **Releases of one major work together.** A worker takes deployments from a
  leader of its own major, in either direction. Any other pair, a pre-release
  or a build that is not a release included, must be one commit. Within a
  major, a newer release reads what an older one wrote with the same meaning,
  and an older one refuses what it does not know and never reads it otherwise.
- **A major release is one that breaks compatibility**, or ships a breaking
  store step; a minor adds only additive steps, and a patch adds none.
- **Messages between builds only grow.** Heartbeat and enrollment messages
  gain optional fields and ignore ones they do not know, so a leader and a
  worker one release apart still hear each other.
- **What a receiver saves crosses builds.** An upgrade stops the worker, and
  the new build reads the file the old one [saved](runtime-stages.md#what-a-receiver-saves).
  A build ignores a field whose name it does not know. Records it cannot read
  are lost, and the loss is logged as an error.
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
- **`registry.db` is set aside, not rebuilt.** The next heartbeats fill a new,
  empty file with what workers report now. Workers do not re-send historical
  data, so the registry history resets. The damaged file stays beside the new
  one, named with the time it was set aside.
- **`config.git` is not rebuilt.** A git host holds its `main` and pushed
  branches but not unpushed saves, changes or the deploy log, so what to
  restore it from is the operator's call. The refusal names the host.
- **A lookup file comes back from where it came:** a worker fetches it from
  the leader, and a leader with a git host from the host's LFS server, for
  `main` and for what runs.

## Seams

The [control plane](control-plane.md) is where a worker takes a deployment from
a leader. The [API](api.md)'s worker family carries the messages between builds.
The [config plane](config-plane.md) holds the files that are upgraded as they
are read.
