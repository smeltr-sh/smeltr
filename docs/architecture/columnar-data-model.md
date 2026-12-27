# Columnar data model

A system of the [design document](../smeltr-design.md).

A batch is a set of typed columns, one per field, each a flat buffer with a
validity bitmap; a row is an index into all of them. A pipeline step is one
call over every row, so per-row dispatch cost disappears into the batch. A
single record is a batch of length one, and that is also the preview path.
There is no row-wise fallback. What the values mean is the
[language](language.md); this file says how they are held.

```text
  a batch of n rows, one column per field

    status      │ 200 │ 404 │  ·  │ 200 │   a flat buffer and a validity bitmap
    env         │ "prod"                │   Constant: one value, no buffers
    user.id     │                       │   Empty: all null, no buffers
    o           │ {…} │  5  │  ·  │ "x" │   Variant: one value per row, its shape its own
    user.*      │ {…} │  ·  │  ·  │ {…} │   user's unclaimed fields, a variant object per row
    *           │ {…} │ {…} │  ·  │ {…} │   the record's unclaimed fields
```

## Columns

Most columns are a flat buffer and a validity bitmap. Four kinds differ:

- A **variant** column holds a value whose shape only the row knows. Each row is
  one encoded value, kept as it arrived: a null, a bool, a number, a string, a
  time, a span, bytes, an array or an object. It is stored as a string is, so
  moving, selecting and copying rows cost what they cost for text.
- An **empty** column is all null and has no buffers.
- A **constant** column is one value and a row count, and has no buffers.
- An **object** column is one column for each of its fields, plus its unclaimed
  fields where it is open. It has no buffer or validity bitmap of its own.

A reader that can use a constant column's one value reads it, as the encoder
and a comparison do, so `status == 200` reads one column, not two. Every other
reader is given rows, built from the batch's own pool, so it pays the cost of a
literal broadcast to every row.

Two values are held once for the whole batch:

- A literal assigned to a field, where the encoder is its only reader.
- A `__source` field every record of a batch shares.

## The unclaimed fields

A parser writes each declared field into a column of its own, typed. Every
other key a parser finds goes into the **unclaimed fields** of an object: a
variant object per row, with those keys, however many there are. A key is
nested at its dots where the parse
[splits dots](language.md#a-record-is-one-tree-of-paths).

Each object in the [name tree](compiler.md#the-name-tree) has its own unclaimed
fields, including the record since it is the root object. Each is a slot the
tree names, `user.*` for `user`'s and `*` for the record's. A step reaches one
only through its object:

- A spread, a copy or a rename takes it with the object.
- A read or a write by key reaches a key in it where the object is
  [open](language.md#an-object-is-closed-or-open), each value a variant as the
  column holds it.

An open object's column always has its unclaimed fields, empty where no row in
the batch has any. A closed object's column never has them. So a column tells
an open object from a closed one.

### Which parsers discover keys

Only JSON, key-value, CEF and XML discover: a field's name comes from the
record itself. Grok reads its names off the pattern and CSV off its headers, so
both produce exactly those names.

### Where a key goes

A key goes to the deepest object the tree holds at its name, and the rest of
its name is its key there: after `http.x = 1`, a parse that finds
`http.method` lays `method` into `http`'s unclaimed fields.

- A parse can find a value that is not an object where the tree has an object.
  Text becomes the object's `#text`, where the object is open or names `#text`.
  Any other value is dropped, and the record carries an exception. For example,
  after `http.x = 1`, `"http": 5` is dropped.
- A parse lays its keys over the object's unclaimed fields from before it.
  Where both hold a key, the later value replaces it. Where both hold an object
  there, the two are one object.
- A parse that declares an object replaces it, unclaimed fields included.

### What the encoder writes

The encoder walks the name tree. At each object it writes the fields, then the
unclaimed fields' keys that no field claims, as they arrived. So a name a step
writes claims the record's key of that name on every row, and the key stays
claimed after a rename takes the name away. A key a step reads is a declared
field.

## What a step may be

Three rules bound what a step may be:

- A batch's row count is fixed once it exists. Anything that changes
  cardinality produces a new batch by selecting indices out of the old one,
  and that one primitive serves both compaction and fan-out.
- A column's buffer is reusable only once nothing live can read it, the
  encoder at exit included. Violating this encodes the wrong bytes
  rather than crashing.
- A construct whose steps are ordered and dependent within a row is a **row
  barrier**, declared by the function and listed in the compiled plan, never
  discovered at runtime.

## Selection blends

Selection blends, it does not mask: a guarded step computes for the full batch
and selects per row between the new and prior value. Every step blends, a
parser and a rename included.

Unroll is the one exception. It changes how many rows there are, and a row the
guard does not take would have no element for the field it unrolls. So an
unroll is a compile error under a guard, in a loop or in a `try`.

When no row of the batch takes a side of a guard, neither of these is computed:

- The side itself.
- What a guarded step computes ahead of its blend, a parse among it unless it
  merges into an object's unclaimed fields.

Two things skip a masked row:

- A loop runs only the rows its guard takes.
- A parser that walks rows itself may leave a masked row untouched: the blend
  that follows never reads the parsed value on a masked row.

A record answers only for the value it took. An exception is not the record's
when it comes from either of these:

- The branch the record did not take.
- The operand of `&&`, `||` or `??` that JavaScript would not have read on that
  record.

## Regions

A block a row can leave early is a region: the pipeline, an `if` branch, a
loop and each of its trips, an inlined function's body, a `try`. A region's
guard is a mask of the rows still in it.

Leaving clears a row's bit in every region from the innermost out to the one
it leaves:

| What leaves | The region it leaves |
|---|---|
| `drop()` | the pipeline |
| `continue` | the trip |
| `break` | the loop |
| `return` | the body |
| an exception | the nearest `try` with a `catch`, or with none the outermost `try` |

A row that left blends its prior value for every later write, as a row the
guard never took does. A `finally` runs on every row that entered its `try`.

A `while` tests its condition before the loop and at the end of each trip,
outside the trip. So a row the test fails takes no further trip, and a
`continue` still reaches the test.

## The record a source hands

A source declares its record's fields by name and type, and the `__source`
fields of its kind.

Every source hands each poll's records as one batch of columns, and each
record is a row of it. Retry, parking and the bounded hand-off stay per
record, while the data stays in columns.

```mermaid
flowchart LR
  poll["one poll"] --> batch["batch"]
  batch -->|"byte source: one bytes column"| bytes["__source.bytes: bytes"]
  bytes -->|"decode with the source's encoding"| raw["_raw: str"]
  bytes -->|"encoding none"| alone["no _raw: the payload alone"]
  batch -->|"typed source: a column per field"| gather["gather"] --> fields["declared fields"]
  batch -->|"records parked past their batch"| own["a batch of their own rows"]
```

### A byte source

A byte source is one whose client hands over payloads. Its record is one field,
`_raw: str`, and it lists `__source.bytes: bytes` among its `__source` fields.
Its batch is one column, the payloads as read.

- `__source.bytes` is that column, undecoded. A pipeline reads it like any
  `__source` field, paying nothing when it does not.
- `_raw` is that column decoded before routing, with the encoding the source
  declares. So `str` is text from there on and no string function revalidates.
- A source whose `encoding` is `none` decodes nothing: its record has no field,
  and its payload is `__source.bytes` alone.

A destination writing bytes writes one `bytes` field of each record,
`__source.bytes` unless it names another.

A `str` column holds valid UTF-8 and a `bytes` column holds any bytes, in the
same layout. Only `str` is text: a text kernel takes `str`. A `bytes` value is
written as text in base64 unless a call names hex or binary.

### A typed source

A source whose data arrives already in typed columns, as a query's rows do,
declares a field per column, and its batch has those columns. It has no
`__source.bytes`. Transform copies each field's rows out of the batch, with
nothing parsed. A value that is not its field's type is null, and its record
carries the exception naming the field.

### A record kept past its batch

A record kept past its batch, for a retry or a full destination, holds only its
own rows.

## Arrow

A column is laid out as an Arrow array is: a typed buffer, a validity bitmap,
and offsets into a flat buffer for text, bytes and arrays. It is not an
Arrow array, and the engine runs no Arrow kernels, because four things here
have no Arrow form:

- A buffer comes from the batch's pool, which holds it to the worker's memory
  budget when it is taken and reuses it once nothing live reads it. An Arrow
  buffer is shared and immutable, and is freed when its last reader drops it.
- A constant column is one value, and an empty one has no buffers. An Arrow
  kernel takes rows.
- A variant column holds one encoded value per row, whatever its shape.
- An object carries its unclaimed fields.

The kernels follow the [language](language.md), which DataFusion's do not.
Destinations that write Arrow (Parquet, Delta, Iceberg) cut their columns from
the batch at egress, once per batch, and that copy is all Arrow would save.

### A table column narrower than the record

A table that holds a column narrower than the record types it, an `int` where
the record has an `i64`, takes each value converted as its file is written, and
refuses a record whose value the column cannot hold. A partition over such a
column takes its value in the column's type, under the same refusal.

### How a destination writes unclaimed fields

A destination that writes each row against the route's record, in Parquet,
Avro or CSV or into an Iceberg or Delta table, writes each open object's
unclaimed fields as its `otherKeys` setting says:

- as one JSON object in a column of that object, named `rest` unless
  `otherKeysColumn` names another;
- each in a variant column of its own, named by its key;
- or not at all.

A key's own column is added the first time the key arrives, and stays: a file
closes and the next opens with it, a table adds it to its schema, and a Kafka
destination registers the wider schema. Each new key costs a file closed early
or a schema change, and a column kept from then on.

A table can hold a string column named for a key before the key arrives, and
partition on it: a row's partition is then the key's value as a string, or the
column's write default where the row lacks the key or holds null for it.

Loading refuses a config over unclaimed fields in two cases:

- A declared field of an open object has the name of the column that holds its
  unclaimed fields.
- The record is an open object with no fields that drops its unclaimed fields,
  so it would write nothing.

A nested object like that is not refused. It is left out of what is written.

## Seams

The [compiler](compiler.md) resolves every name to a column slot. The
[runtime stages](runtime-stages.md) hand batches between them whole. The
encoder walks the compiler's name tree, and is the only place a leaf is
nested into its object.
