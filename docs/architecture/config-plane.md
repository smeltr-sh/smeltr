# Config plane

A system of the [design document](../smeltr-design.md).

Configuration is a directory of files, the **bundle**: sources, destinations,
routes, lookup tables, grok patterns, one file per pipeline and per schema, and the samples and
tests an author works from. It is meant to be read by humans and reviewed like code,
so it lives in git and a deploy points the fleet at a commit on `main`. Every
object is keyed by a string id, unique in its scope.

```text
  main
  ├── groups/<group>/   one bundle per group
  └── shared/           what several groups share

  edit ──► save: a commit on a branch ──► change ──► deploy: one commit on main,
                                                              and the fleet on it
```

## Validation

One rule governs the plane: **a problem is said as soon as it is known, and
the person decides**. A save that adds an error lands and answers with the
errors it added. Approving a change, or deploying a commit from History, asks
the person to confirm first where a group has an error. A group that does not
load keeps what it runs. A group that loads runs the commit without the sources
and destinations its errors affect
([control-plane.md](control-plane.md#lifecycle)). An error that is not tied
to one source or destination keeps the group from loading: a repeated id, a
route whose source does not exist, a grok pattern named like a built-in, an
error in the group's own exception answers, or a file that cannot be read.
Configuration moves in one direction, from the wire format through validation
into a resolved topology and then into live objects, and no runtime concern
reaches back into the file format. A save edits the files it read and writes
them back; nothing reconstructs a file from the compiler's structures. A
bundle's problems follow from its files alone, and a group's from its own and
`shared/`'s, so the leader judges each bundle once for what it holds: a save
judges only the bundles it changes, against what the commit before it already
held.

## Calls, lookup tables and grok patterns

A pipeline may call another; the call is inlined before the compiler sees it,
so the compiler never learns calls exist. Every step has an id, an `if` and a
call included, and no two steps of a pipeline share one, counting the steps
its calls inline. A lookup table is shared by id, and its file sits in the
`lookups/` folder of the bundle that declares it, named relative to that
bundle, so the same commit works at whatever path each host checked it out
to. In a commit that file is a pointer to the lookup store, which holds the
bytes under their SHA-256; a plan maps the stored file, so one copy serves
every plan on a host.

A grok pattern is shared by name the same way: declared once in a bundle,
named as `%{NAME}` from any grok in the group. One name means one pattern in a
group, so a step's own pattern may not take a shared one's name, and a shared
one may not take a built-in's. A shared pattern resolves against shared ones
and the built-ins alone, so it reads the same in every step, and it is checked
at save whether or not a step names it yet.

## Schemas

A schema is what a pipeline's records should hold: a table of fields, each a
path from the record's root, the type it must hold, its requirement, and what
it means. A field is required, recommended or optional: a record must hold a
required field, should hold a recommended one, and may hold an optional one. A path spells its keys with dots, and a type is spelled as
a declaration spells one, so a schema, a parser's field table and a
declaration read the same. A bundle declares its schemas as such tables. A
schema is also read from a file a standard or a spreadsheet gives, each format
by its own reader: JSON Schema, ECS's `fields.csv` or
`ecs_flat.yml`, one class of `ocsf-schema-compiler`'s output,
cut to as many keys deep, to the requirements and to the profiles asked for,
and a CSV of fields, one row per field, its columns chosen by their place or
found by the header's names. The leader carries one release of
ECS and the releases of OCSF its destinations read, compiled and cut to what
smeltr reads, so each is read without its file;
another release is uploaded.
A schema is also made from one OpenTelemetry signal's records, the fields an
OTLP receiver gives and an OTLP destination reads, with the `resource` and
`scope` a record came under. A field is required where the
destination refuses a record without it.
An imported ECS schema's required fields are required and its core fields
recommended, unless Elastic Security's requirements are asked for: then the
fields its field reference requires are required, those it uses recommended
and the rest optional. An
imported OCSF attribute keeps the requirement OCSF gives it. A profile adds
attributes to the classes and objects that take it, and applies only to a record
that names it in `metadata.profiles`, so a profile's attributes are read only
where it is asked for, and a schema read with any profile requires `metadata`
and `metadata.profiles`, whatever depth and requirements it is read at. The
description of a schema read from an OCSF class names the release, class, depth,
requirements and profiles it was read with. A recommended field is exported to JSON Schema as a field a record may lack. A type is read as smeltr spells
it, or by the name a database, a spreadsheet or a standard gives it, from one
map every reader shares; a CSV's type the map does not know
is read as the type it is told. Each reader gives the same table, checked as a
bundle's schema is, and a field may carry an example of a value it holds, which ECS,
OCSF and the CSV fill. A schema is exported as
JSON Schema, or as the mapping an Elasticsearch index holding its records should
have. A field may say how it maps in Elasticsearch, a piece of mapping laid
over the one its type has; its `type` is checked at save to be one a value of
the field's type can be indexed as, and its other parameters are
Elasticsearch's to check. A pipeline
names the schemas it produces, and each is checked at save to name a schema the
group can see. The
pipeline editor exports a pipeline's Elasticsearch mapping with each field's
mapping taken from the schemas the pipeline produces, when every one that gives
the field a mapping agrees and the type the pipeline writes can be indexed as it.
Otherwise the field keeps its type's own. A schema is also imported: a pipeline
of the bundle run over an uploaded
file's records writes one row per field, `field`, `type`, `requirement`,
`description` and `elasticsearch`, and the rows are the schema. A file no
reader takes comes in that way.

```mermaid
flowchart LR
  S[the bundle's schemas] --> P[pipeline produces]
  P --> F{records fit?}
  F -- no --> W[finding: editor, review, deployed commit]
```

A finding never refuses a save or a deploy: it says where the records do not fit.
A recommended field the records lack is no finding. The editor and review tell it
after the findings, and it is not counted with them.
Review shows the findings a change adds, not those main already had where the
branch left it, field by field: a finding that names several fields names only
those the change adds.
The record's type is held to the table path by path: a field whose type only
the record knows keeps any, an object keeps any object type, and a key the table
names only by the fields under it is an object all the same. A required field
is lacking wherever no object above it that the table names is absent, so ECS's
`event.kind` is asked of a record with no `event`, while an OCSF attribute is asked
for only where the object the table names for it is there. A recommended field
is lacking only where the object it sits in is there and does not declare it,
so a standard's recommended fields inside an object are asked for only where a
record has that object.

A pipeline must be able to write what each schema it produces requires. It may
also write fields that none of them lists. Each schema is checked on its own,
over every field the pipeline can write in any branch, and every finding
counts. So a field that several schemas name is held to the strictest
requirement among them, and to the type each gives it. A pipeline whose records
match one of several schemas (such as two OCSF classes) is evaluated against
all of them: a required field written by one branch and omitted by another does
not trigger a finding.

## An Elasticsearch data stream takes its fields from its pipelines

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

## Groups and `shared/`

A repository holds one bundle per group under its subtree and one `shared/`
bundle several draw on; a group is checked merged with `shared/` before it is
committed. Samples and tests sit beside the bundle and no worker reads them.

A sample saved on a branch reaches `main` when the branch deploys, whether or
not a test names it: saving it is the choice to keep it. A capture not saved is
held by the leader alone and never reaches a branch. A sample removed before
the deploy is removed.

## Bringing a change current

A change behind `main` is brought current by merging `main` into its branch,
so it is reviewed and deployed against what is running. Git merges the tree.
Git merges lines, not objects, so a section file both sides changed keeps
git's merge only when each object in it holds what each side did to it.
Otherwise, or when git could not merge it, the file is merged again by object
id, so two changes to different objects of one section both stand. A pipeline
or schema file both sides changed is the author's choice: git can put one
side's edit into the other side's copy of a step or field it changed. An object kept from either side keeps the
bytes it was saved with.

```mermaid
flowchart LR
  M[git tree merge] --> F{file git could not merge,<br/>section file it merged<br/>without keeping each side,<br/>or pipeline or schema<br/>both sides changed?}
  F -- no --> K[git's result]
  F -- yes --> S{section file both<br/>sides still have?}
  S -- no --> A[author keeps a side]
  S -- yes --> O{merges by<br/>object id?}
  O -- no --> A
  O -- yes --> C{object both<br/>changed differently?}
  C -- no --> R[merged section]
  C -- yes --> A
```

What is left is a conflict the author answers, one side per file or object.
Nothing is written until every conflict has its side, and the sides only
count against the two commits they were chosen at. Keeping a side of a lookup
table brings the file that side's table names. A section's order is one
side's order of the objects all three versions share. A section merges by
object only when every version is an array of objects with unique ids, both
sides kept the shared objects in one order, and there is one merge base;
otherwise the file is the author's choice.

A save writes only the file its section owns, so an edit to one section never
touches another.

## Moving a pipeline between leaders

A pipeline moves to another leader as an export: a bundle in a zip holding the
pipeline and what it reads, so it loads and runs on its own. That is the
pipelines it calls, however deep, the lookup tables they read, the grok
patterns they name, however deep, the schemas they produce, and the tests that
lock any of them, with the samples those tests run over. With routes included, the export adds each
route that runs the pipeline, its source, the destinations it delivers to and
those their refusals go to. The exporter can leave out any of these, the
pipeline itself included; a sample goes with the tests that read it. The
group's own settings stay behind: its exception answers, what only they
deliver to, and its name. The importing group runs under its own. A lookup file
travels as its bytes, not as the pointer a commit holds. The export holds
secret and certificate names only, never a value.

```mermaid
flowchart LR
  P[pipeline] --> W[its links, however deep]
  W --> Z[a bundle in a zip,<br/>lookup files as bytes]
  Z --> R[read by the bundle loader]
  R --> C{an id taken<br/>by something else?}
  C -- yes --> K[keep the imported one,<br/>keep the one already held, or rename]
  C -- no --> M
  K --> M[match each secret and<br/>certificate to one here]
  M --> S[one save on a branch]
```

Import unpacks the zip into a directory of its own, refusing an entry named
outside it, a link, or more bytes in all than the lookup store takes. It reads
that directory with the loader that reads every bundle, so a format version or
a field this build does not read is refused as it would be in any bundle. The
first request lists each object as new, the same as one already held, or taken,
and writes nothing; the second carries the file again with the answers, against
the commit the list was read at. Nothing is held between the two. The importer chooses where it goes, shared or a
group, since the groups of the leader that exported it need not be this one's.
An import into a group is compared with what the group runs, `shared/` merged
with its own, and cannot replace an object `shared/` holds: it keeps the one already there
or renames the imported one beside it. A lookup table is compared by its file's
content, not its file's name. It writes the imported objects as one save onto the importer's branch, in
shared or the chosen group, and answers the errors it adds to the configuration, as any save does; the change
is reviewed and deployed like any other. An object identical to one already
there is not written again. An id the importing leader holds for a different
object is a conflict, answered per object, as bringing a change current
answers one: keep the imported object, keep the one already held, or rename the
imported one, which rewrites every reference to it inside the import. Each
secret and certificate an imported source or destination names is matched to
one the importing leader lists. The importer can leave out any object; one that
an imported object uses must then already exist where it is imported, or the
save names what is missing.

## Kafka client settings

Kafka client settings smeltr owns are set and cannot be overridden by a
bundle; the rest pass through, validated against the linked library at save
time so the plane cannot promise what the binary cannot do.

## What differs between workers is the worker's

Every worker of a group runs one bundle, so what must differ between them is
the worker's to set, never the bundle's: its id, and the availability zone and
listen address its startup settings name. A connector that can prefer what sits
in its own zone is told the zone when it is built; a Kafka consumer names it as
its rack. An Elasticsearch, Splunk HEC, HTTP POST, OTLP or Prometheus
destination may name an address per zone, and a worker sends to its own zone's, or to the destination's
URL when its zone has none. An Elasticsearch destination that sniffs learns the
cluster's nodes from that address and sends to those in its zone first, by the
node attribute it names; while the nodes cannot be learned it sends to the
address and logs a warning. Sniffing costs a periodic lookup of the cluster, a
credential with the `monitor` cluster privilege, and a route from every worker
to every node. Every receiver a worker runs listens on its listen address, every
address of the host unless the worker names one, so a bundle names a receiver's
port and never an address. A Kafka consumer also joins its group as a static
member under the worker's id, so a redeploy that rejoins within the session
timeout keeps its partitions and moves none of the group's. The cost is a worker
that leaves for good, or comes back under a new id: what it read waits out the
session timeout before the group hands it on.

## A connector names a certificate

A connector's TLS is its own settings: the certificate it presents, which is
an entry of the leader's list named by name (`security.md`, A connector's
certificate), and what it verifies the far end against, in the bundle: trusted
authorities, as PEM, and trusted fingerprints, each naming the far
end's own certificate. A worker presents the entry's newest version. A form's
save refuses a name the list does not hold. A client trusts these on top of
the public roots, Mozilla's and its host's, unless told to trust these alone; a
receiver serves the certificate and admits by these alone. Either way a
certificate must be within its dates and issued to the server's host, or to a
sender name where the receiver lists any. A Kafka or MySQL connector takes no
fingerprints, because its client library verifies a server by authorities
alone. One shape for every
connector, because a connector must not have to know that one kind of client
reaches TLS through properties and another through a client the code builds.
TLS a connector also answers by hand, or under a protocol that negotiates no
TLS, is an error at save time: there is one place each answer comes from, and
configuration nothing reads is a lie about what is running.

## The GUI is sugar over the file, never a second copy

Every page that changes configuration writes the file that is actually used,
and every save is a commit on a branch. A save lands and answers only the
errors it adds, so a stale reference elsewhere is never laid on an unrelated
fix, and a fix that takes two saves is never stopped at the first. The GUI's own design is in [`gui-design.md`](../gui-design.md).

## Review moves `main`, unless a git remote owns it

A save is a commit on a branch; `main` is never edited directly. A change is
opened for review as a whole branch, its tests travel with it, and deploying
merges it as one commit by whoever holds `deploy` on everything it touches,
once the branch is current with `main`. But `main` is an input: a shell, a
restored backup or an external git host can all move it. The leader reconciles
with whatever `main` says and warns when a deployed commit has a group that does
not load or a test that fails.

With a git remote set, the remote's `main` is the one authority. The leader
fetches it and follows it, and following is then the one thing that moves the
leader's `main`, but for an Approve the host has already taken:

```mermaid
flowchart LR
  H[host main] -- fetch: timer or Sync now --> L{every lookup file<br/>in the store?}
  L -- no --> X[stays on the last commit followed;<br/>Remote not followed]
  L -- yes --> M[leader main]
  M --> P[the pointer too,<br/>unless a rollback holds it]
```

The fleet moves to the `main` followed even where a group has an error there, as
it does once a person confirms a deploy. The fix is approved on top of it. A rollback is a person's choice and holds the fleet
through approvals and follows alike, until `main`'s head is released from
History.

A lookup file the store lacks is downloaded from the host's Git LFS server, or
the one the commit's `.lfsconfig` names, and checked against its pointer before
the commit is loaded. Workers never talk to the host, and the remote's
credential never leaves the leader or goes to any origin but the remote's.

Every other branch goes the other way. A save is a local commit at once; the
leader then pushes it to the host's branch of the same name, its lookup files
to the host's LFS server first, by a lease on what it last pushed. A branch
someone else pushed to on the host is refused until an admin overwrites it, and
a host that is down gets the save once it is back. An empty host is given the
leader's `main` and owns it from then on. Review and merge happen on the host,
and the leader follows the `main` that comes of them, unless the remote's
settings let Approve push to it. Then Approve squashes the change as it does
without a remote and pushes the squash to the host's `main` by a lease on the
leader's own `main`, so the host takes it only on top of what the fleet was
approved onto and drops nothing. Only once the host takes it do the leader's
`main` and the fleet move; were that move to fail, the change is merged on the
host all the same and the next sync follows it. A host that refuses, by its
branch protection or because its `main` is not the leader's, leaves everything
where it was and says why.

```mermaid
flowchart LR
  S[GUI save] --> B[leader branch]
  B -- lookup files, then push with a lease --> HB[host branch]
  HB -- review and merge on the host --> H[host main]
  B -- or Approve: squash, push with a lease --> H
  H -- follow --> M[leader main]
```

## Seams

The [compiler](compiler.md) takes the resolved topology. The
[control plane](control-plane.md) distributes the commit. The
[secrets boundary](security.md#secrets-boundary) decides what the files may
hold.
