# Compiler

A system of the [design document](../smeltr-design.md).

Configuration is declarative, and the runtime executes instructions. The
compiler is the one-way bridge between them. It lowers every step to code,
binds every name to a slot, and emits one plan for each pair of source
metadata and pipeline: an instruction list over those slots, and the name tree
that says which slots the record holds when the pipeline ends. It interns each
regular expression to an index. A worker compiles when it starts a deployment.
The leader compiles to load a configuration, to check a deploy and to preview.
Compilation is pure: the same configuration yields the same plan. So every
thread that runs a plan shares it, and the compiler is tested without a
runtime.

```mermaid
flowchart LR
  topology[Resolved topology<br/>calls inlined] --> lower[Each step<br/>lowered to code]
  lower --> bind[Each name<br/>bound to a slot]
  bind --> plan[One plan per<br/>source metadata and pipeline]
  plan --> worker[Worker: runs it]
  plan --> leader[Leader: previews and checks it]
```

## Every step is code

The compiler has one front end, the code language. It lowers each step to the
code it stands for as it reaches it, and compiles those statements under the
step's guard. Two things follow:

- Nothing a step does is done a second way.
- Every compile error names the step the author wrote.

```text
  parser   Object.assign($, json(_raw) as {a: {b: i64, ...}, ...})        its declared fields are the shape
           rebuild: Object.assign($, csv(_raw, …) as {…});  _raw = csvRebuild(_raw, …)
  lookup   Object.assign($, lookup("geo", key, {…}) as {…})
  rename   move(a.b, a.d)
  remove   delete(a, b.c)              under a filter, null on the records it takes, as a Rename's move clears
  drop     if (cond) drop()            a blank condition lowers to nothing
  unroll   unroll(field, keep)
  eval     target = expr
  code     its own text
  if       if (…) { … }
```

## Every instruction has a place

A pipeline has one text: the settings of its steps that have a name, an
expression or code, end to end, as the user typed them. A span is a place in
that text, and every instruction has one.

```text
  Parser     input: _raw     declared: status: i64
  Code       body: y = a / b

  the text   _raw | status | y = a / b
             ^^^^            ^           the parse, and the write of y
                                 ^^^^^   a / b, which the write computes
```

- A statement's instructions have the span of the name it writes, or of its
  condition. An expression in an instruction has its own.
- A parse or a lookup has the span of its input. Each field that it reads at a
  declared type has the span of that field's key, where the type is written. A
  field with no type has the span of the input.
- A step that is not code lowers to statements, and each has the span of the
  setting it carries out. The statement of a Rename has the span of the old
  name. A statement that carries out more than one setting has the span of all
  the step's settings.
- An instruction that the compiler adds has the span of what it is added for.

A table says which setting each part of the text comes from. So a compile
error names the setting, and the place in it. A development build stops at a
plan that has an instruction, or a field that a parse or a lookup reads, with no
span or with a span in another step's text.

## Slots

The compiler binds names to slots in one pass. It emits instructions in static
single assignment form: an assignment allocates a fresh slot and rebinds the
name to it.

- Reassigning a field never changes a value an earlier step read from it.
  After `y = x; x = x + 1`, `y` holds the old `x`.
- Each path through the code keeps its own slots. A write in an `if` binds the
  name to a fresh slot on that path alone, with the type the path gave it. What
  the path computes, it computes for the rows that take it.
- Where paths meet, a name they bound to different slots gets one more. It takes
  each row's value from the path the row took, and its type is the one the
  [language](language.md#a-field-is-declared) gives versions that meet. A name
  that every path left alone keeps its slot.
- A loop is compiled again until each name starts a trip with the version that
  the trip before it can end with.
- Slots with the same values may share one column. A blend that changes no row
  copies nothing.
- Every field that holds a value when the pipeline ends is output, under the
  name it ends with.

## The name tree

The compiler holds the record as a name tree, at compile time only. A name is
one of two things:

- a leaf, which is one slot;
- an object, which is its fields and the slot of its unclaimed fields.

The record is the root, an object like any other.

```text
  {"status": 200, "source": {"ip": "10.0.0.1", "port": 443}, "tags": "a"}
  with status and source.ip declared

  (record)              object
  ├─ status             leaf        200
  ├─ source             object
  │  ├─ ip              leaf        "10.0.0.1"
  │  └─ *               unclaimed   {"port": 443}
  └─ *                  unclaimed   {"tags": "a"}

  each leaf and each * is one slot
```

An object is open where it has unclaimed fields. That is one fact in the tree,
with no flag beside it.

Resolution walks the tree: `a.b.c` is the leaf `c` under the object `a.b`.

- A read of an unbound name is a compile error wherever it appears.
- A write under a scalar or a variant is a compile error.
- A path or a literal key past an open object's fields reads a variant out of
  its unclaimed fields. A closed object refuses it.
- A write under a key of an object's unclaimed fields makes that key an object
  of its own, whose unclaimed fields are the key's other keys.

A parser's slots are its declared fields, and a declared object's slots are its
leaves. A parser that discovers keys lays every other key into the unclaimed
fields of the deepest object at its name. An object's unclaimed fields have a
slot on each path, and meet where paths meet, as a leaf's do.

The plan carries the tree to the encoder, which writes each object's fields
over its unclaimed fields. So a step that writes a name claims the record's
key of that name.

### A key only the record knows

A key only the record knows is a path too.

- A read by one builds the object whole, as a copy lays it down, and finds the
  path in it on each row. It costs the object's size per row.
- A write by one is a guarded write of each leaf, at any depth, where the key
  names it. At each open object it is also a set, in the object's unclaimed
  fields, of the rest of a key that runs under it and that none of its fields
  takes.
- A loop that writes by key has its target bound before the loop. An unbound
  name is bound to an open object with the keys the record has under that name.
  A name bound to null is bound to an open object with no keys. An open object
  has its unclaimed fields bound too. So each trip adds to the last's.

## One plan per source metadata and pipeline

A plan is compiled once per distinct pair of source metadata and pipeline. A
pipeline that two Kafka sources route to compiles once. One that two source
kinds route to compiles once for each, because the names in scope differ.
Those names are:

- the record's fields the source declares: `_raw` for a byte source that
  decodes, and none for one whose `encoding` is `none`;
- its kind's `__source` fields, `__source.bytes` among a byte source's.

A name the source does not declare is a compile error.

A route's condition compiles against the same names as the pipeline it routes
to.

## The field a bytes destination writes

A destination writing bytes writes one field. Every source that reaches such a
destination must declare that field as `bytes`. A source reaches a destination
by any of these:

- its routes, and their answers to exceptions;
- its group's answers to unmatched and unprocessable records;
- a DLQ chain from any of those.

The error names the source, the destination and the field. The leader refuses
to load such a config. A worker refuses the destination alone.

## Compile warnings

A compile warning is code that compiles but is likely a mistake. It never
refuses a pipeline. Each names its step, as an error does, and the preview
returns them with its records:

- a value nothing reads: a local's, and a field's written again or deleted
  before anything reads it. A copy shares its value, so the name given is the
  last one to let it go;
- a statement whose result is not used, such as `found.push(x);`;
- a name that an `if` or a `try` is the first to write, read before its own
  branch writes it. The read is null;
- statements after `drop()`, `return`, `throw`, `break` or `continue` in one
  block;
- a condition that holds on every record or on none: `true`, `false`, or a
  side compared with itself;
- a local named as a field, which hides the field from the code after it;
- a field a Grok step declares that none of its patterns captures.

## Formatting

The formatter lays code out in one style.

- It changes only the space between tokens and the `;` that ends a statement.
- It keeps every comment.
- It returns no layout whose tree differs from the text's, so formatting never
  changes what code does.
- It leaves text that does not parse as written.

The editor formats a code field when it is left.

## Seams

The [config plane](config-plane.md) hands the compiler a resolved topology with
pipeline calls already inlined. The [language](language.md) says what each
statement means. The compiler passes one plan per source metadata and pipeline
to the [runtime stages](runtime-stages.md), complete with named row barriers
and its name tree. The leader runs the same compiler over a branch to preview
and to test.
