# Language

A system of the [design document](../smeltr-design.md).

A pipeline's steps are written for one record. They read and write it by name,
and every name is a path in one tree. Every value has a type the compiler knows
before anything runs. A record key a step declares has a type; every other key
passes through untouched. This file says what a pipeline means. How a record is
held in memory is the [columnar data model](columnar-data-model.md); how a
pipeline becomes instructions is the [compiler](compiler.md).

```mermaid
flowchart LR
  key["a record's key"] --> read{"declared?"}
  read -- yes --> field["a declared field, with a type"]
  read -- no --> pass["an unclaimed field, passed through"]
  field --> enc["the encoder nests the paths, once"]
  pass --> enc
```

## A record is one tree of paths

A name is a path, and a column holds a leaf. A dot in code is a path step; a
dot in data is a character. A key a parser reads is one key, whatever it
holds: `{"a": {"b": 0}}` names `a.b`, and `{"a.b": 0}` names the one key
`a.b`, spelled `["a.b"]`. A parser takes `splitDots: true` to split its keys
at dots into paths; `kv`, `grok` and `csv` do by default, `json` does not.
A record whose keys contradict after splitting keeps the last in record
order and carries an exception. `a.b`, `a["b"]`, `at(a, "b")` and
`a.at("b")` are one read of one path, and a bare name is `$["name"]`: `$` is
the record, the root object. Nesting happens once, at encoding.

```text
  record                          columns
  {"source": {"ip": "10.0.0.1",   source.ip      │ 10.0.0.1
              "port": 443},       source.port    │ 443
   "event.kind": "alert"}         ["event.kind"] │ alert
```

A name has one spelling wherever it is written out, in a message, the
preview or a step's field: keys joined by dots, except that a key holding any
of `.` `[` `]` `"` `\` is written as a JSON string in brackets,
`labels["app.kubernetes.io/name"]`. That is the path code reads it by, and a
step's field is read as one. An Eval step's target may end in a type, as in
`customer: str`, so keys containing a colon followed by a space must be
written in brackets.

A bare name is letters, digits, `_` and `$`, dotted. A field whose name
holds anything else, ECS's `@timestamp` or a header's `user-agent`, is
read and written as `$["@timestamp"]`, which is the same name to
everything after the parser. A bare spelling of such a name is a compile
error that shows the quoted form. A name that lexes as an expression,
`user-agent` as `user - agent`, gets no such error: the compiler sees a
subtraction of two names.

## The types are the engine's, under the engine's names

Nothing else exists, and a type annotation names one of these but `null`.

```text
bool
i64 | f64                  overflow fails the record; no u64
datetime | duration        an instant and a span, to the microsecond
str                        valid UTF-8, always
bytes                      never text; written as base64
array<T>                   an ordered list of T
struct                     named fields; a shape the compiler knows, and its unclaimed fields
variant                    a value whose shape only the record knows
null                       no value
```

Arithmetic on two `i64` yields `i64`, and with an `f64` on either side yields
`f64`: the `i64` widens, wherever an `i64` and an `f64` meet, in a comparison,
a ternary, `??`, `min` and `max`, an array's elements, a struct's field, a push
and a write to an `f64` name. `array<i64>` beside `array<f64>` is `array<f64>`.
`/` and `**` yield `f64`; `idiv(a, b)` divides and truncates toward zero as `%`
does, an `i64` from two `i64`s and an `f64` beside an `f64`, and a divisor of
zero fails the record. An `i64` result that overflows fails the record: null,
with an `Overflow` exception. An `f64` result fails it too, since smeltr holds
no infinite or NaN `f64`: an infinity is an `Overflow`, a NaN, as `(-8) ** 0.5`
gives, a `NaN`, and a literal too large for a float is a compile error. A
`datetime` or `duration` operand yields the type its operator says.

Smeltr may leave out a value that the code does not use, and that value's
exception with it. The code uses a value that is in a field when its step ends,
and a value that a used value or a `drop()` depends on. It uses every exception
that is raised in a `try`.

`+` takes two texts, two numbers, two arrays, a `datetime` and a `duration`, or
two `duration`s; `str + i64` is a compile error. Text from a number is a
template literal or `toString()`; a number from text is `parseInt()` or
`parseFloat()`. No operator renders a value to fit beside another.

`bytes` is not text. A function of text, `trim`, `split`, a regex or
`parseTime` among them, takes `str`, and `bytes` there is a compile error.
Functions that handle bytes operate directly on them: `length` counts bytes,
`md5`, `sha1`, `sha256` and `sha512` hash either, `==` and `!=` compare two,
`indexOf`, `lastIndexOf` and `includes` search them, and `concat` joins bytes
to bytes, never to text. Bytes have one spelling as text, base64, wherever they
become text without a form named: the encoder, `toString`, `as str`, a template
literal, `join`, and a field's text, such as an Elasticsearch index read from a
`bytes` field. `toString(b, form)` names the form, `"base64"`, `"hex"` or
`"binary"`, and `parseBytes(text, form)` reads it back; `as bytes` and a
declared `bytes` field read base64. `decode(b, encoding)` reads bytes as text
in an encoding, as a source's `encoding` reads its records, and marks the row
`InvalidUtf8` where it replaces a byte or `GuessedEncoding` where `"auto"`
guesses, as a source does; `encode(text, encoding)` is the text's bytes in a
charset. A form or an encoding the call cannot use, text that is not the form,
or a character the charset cannot spell is null with a `CoercionRefused` error.

A binary message is read out of `bytes` by byte position: a number with
`readInt` or `readFloat`, in the byte order the call names or big, and bytes
with `readBytes`. One is written with `writeInt` and `writeFloat`, which give
a number's bytes, and `concat`, which joins bytes.

A read past the end of the bytes is null with an `IndexOutOfRange` error, so a
read never reaches outside the message. An integer above the largest `i64` is
null with an `Overflow` error, and a float that is NaN or infinite is null
with a `NaN` error. A number its type cannot hold is null with an `Overflow`
error when it is written.

`unpack` reads a whole message into an object, from a layout that names each
field and its type in the order the bytes come. Each field starts where the
one before it ends. `pack` writes an object back as a message from the same
layout, so `value.pack(layout).unpack(layout)` gives the value back. A type
is a string that also carries a number's order, or the length of bytes or
text: a count, an integer field before it, or a prefix. The
compiler reads the layout as a literal and expands the call to those reads or
writes, so a layout it cannot read is a compile error. A field the message is
too short for is null with its error, and every field after it is null. `pack`
writes a length from the data it measures, and a value the layout cannot hold
makes the message null with its error.

```ts
msg = __source.bytes.unpack({version: "u8", len: "u16", host: "str(len)", port: "u16 little", body: "bytes"})
```

## Null

`null` and missing are one nothing-value. Reading an absent field
yields null; null propagates through arithmetic and never coerces to zero.
A comparison is true or false on every record: `==` is true where both sides
are null and false where one is, `!=` is its negation, and an ordering with
a null side is false. A field compares by value. A condition is `bool`: an
`if`, a ternary, a filter, a route and a delivery's `when`, and the operands
of `!`, `&&` and `||`. Any other type there is a compile error; there is no
truthiness. Null reads false: an `if` runs its `else`, a ternary takes its
second branch, and a guarded write leaves the value from before it. Whether
nulls appear in output is the encoder's decision. `x == null`,
`x != null`, `isNull(x)` and `x ?? y` compile on a `variant`, since they
read presence, not content; `x ?? y` is a variant.

`null` belongs to every type. Its own type, `null`, is the type of a value
with nothing in it. It meets any type `T` as `T`, at any depth: a blend of
`null` and `T` is `T`, `[null, "a"]` is `array<str>`, and `{a: null}` beside
`{a: "x"}` is `{a: str}`. `[]` is an empty array, a value like any other, of
type `array<null>`: it meets `array<T>` as `array<T>`, and nothing but an
array. So a blend of `[]` and `array<T>` is `array<T>`, and so is `[] + xs`, a
push onto `[]`, and `[]` given where `array<T>` is declared. An array's
positions are its structure, as an object's keys are: a position may hold
nothing, which reads as null, and it stays where it is so the positions after
it keep their index. A position is made by what builds the array: a literal
spells its positions, data brings its own, and `resize` makes as many as it is
given, each holding nothing until a write fills it. A write of null puts
nothing, so it clears an existing position: `[1, null]` has two positions, and
so has `push([1], null)`.

An object has a value if one of its fields has one, at any depth. `isNull(x)`,
`x == null`, `x != null` and `x ?? y` read an object with no value, such as
`{}` or `{a: null}`, as null, whether the compiler knows its shape or only the
record does.

## A field is declared

A declared field has a type. A record key is declared by a row of its parser's
field table. `name: type;` states a name's type once, before anything binds
it, and `expr as type` converts. Each record coerces to the type by one
table, whoever converts the value. Where the table refuses, the field is null
and the record carries an exception.

```text
  to \ from text                             i64     f64     bool    datetime  duration  bytes  array | object
  bool      true | false, trimmed            ·       ·       keep    ·         ·         ·      ·
  i64       a whole number, trimmed          keep    whole   ·       ·         ·         ·      ·
  f64       a finite decimal, trimmed        widen   keep    ·       ·         ·         ·      ·
  str       keep, untrimmed                  render  render  render  render    render    base64 JSON text
  datetime  a time, recognized or by format  epoch   epoch   ·       keep      ·         ·      ·
  duration  micros                           micros  micros  ·       ·         keep      ·      ·
  bytes     base64, untrimmed                ·       ·       ·       ·         ·         keep   ·
  array<T>  one                              one     one     one     one       one       one    an array: each element to T; an object: one
  struct    its `#text`                      ·       ·       ·       ·         ·         ·      each declared leaf; the rest kept

  ·      refused: null and an exception
  whole  the number where it is whole, else refused
  one    an array of that one element, converted to T
```

If a field sometimes contains one value and sometimes a list, declare it as an
array. For example, with `array<i64>`, the string `"7"` becomes `[7]`. An
element that does not convert is null, and the record carries an exception.

If a field can contain either text or an object, declare it as an object with a
`#text` field. Declare `#text` as `str` to keep the text or as `i64` to convert
`"42"` to `{"#text": 42}`.

An `f64` into `i64` must be whole: `2.0` is `2`, and `2.5` refuses, as does a
value out of `i64`'s range. To round one, write `round(x)`. Text into `i64`
reads the number, `"007"`, `"+5"` and `"2.0"` alike, by the same rule. An epoch's unit is read from its magnitude; a
duration's count is micros. Bytes and text convert through base64, and text that is not base64 refuses. An
element of an array that fails to convert is null, and the array keeps its other
elements. A leaf the object lacks is null. A key the type does not name is kept
as it arrived, among the object's unclaimed fields. A `...` in an object type
changes nothing.

A blank value under a declared number, bool, datetime or duration is nothing:
the field is null and the record is clean. A declared `str` keeps the empty
text. A time with no format, declared or given to `parseTime`, is recognized
from its text, and a batch whose rows share one format pays for that search
once, not once a row.

A field declared as an object is its leaves, each declared: `source: {ip: str,
port: i64};` declares two.

Each write of a name makes a new version of it, and a read takes the version
that reaches it. A type belongs to a version. What the record arrived with is
the first version, and it has no type until the code gives it one: a read of it
is a variant, and nothing converts it.

```text
  if (f) { n = 1; }

  n as it arrived ──┬── f is true ───► n = 1, an i64 ──┐
                    │                                  ├──► n, a variant
                    └── f is not true ─────────────────┘
```

A plain write, `x = e`, keeps the type of the version before it. An `i64` widens
to `f64`, a `variant` takes any value, `null` has every type, and any other value
is a compile error. Changing a type is written out:

| Write | The type of `x` | What it converts |
|---|---|---|
| `x = e`, the first write | the value's | nothing |
| `x = e`, a later write | kept | nothing |
| `x := e` | the value's | nothing |
| `x: T = e` | `T` | a variant |
| `x = e as T` | kept, so `T` must fit that type | the value, whatever it is |

One rule covers a field, a local, an object and the record, `$`. An object
written over an object may gain fields and lose them, and each field that both
have keeps its type: after `o = {a: 1}`, `o = {b: "x"}` compiles, `o = {a: "x"}`
does not, and `o := {a: "x"}` does.

A value may have keys only the record knows: a parse, a `fromEntries`, a copy of
what the record arrived with. One of them may be a field the object has, so such a
value written over an object with a typed field is written with `:=`, as in `o :=
json(s)`. The record has `_raw`, a `str`, so `$ := json(_raw)` is written so too.

`null` and `[]` are values with no type to keep, so a name that has one takes the
type of the next write that has a type: `let out = []; for (let x of xs) { out =
push(out, x * 2); }` makes `out` an `array<i64>`.

A copy takes the type of what it reads. After `x = v`, where `v` is what the
record arrived with, `x` is a variant and a plain write keeps it one, as after
`x: variant = v`.

A declaration of the type a name holds restates it and does nothing, so a
pipeline another calls may declare the fields its caller writes. One of another
type is a compile error, as is one of a path under it or of a key an open object
may hold: after `x = $.v`, `x: i64;`, `x.a: str;` and, after a JSON parse,
`k: str;` each name the conversion instead.

Paths meet after an `if`, a `switch`, a `try` and a step with a filter, and at the
start of each trip of a loop. A `return`, a `break`, a `continue` and an exception
that a `try` catches each make a path of their own. Where paths meet, so do the
versions they bring:

- Versions of one type keep it, and `i64` with `f64` is `f64`.
- Versions that are arrays meet at their elements, and versions that are objects at
  each key. The name keeps the type they meet at. For example, `[1]` and `["a"]`
  make an `array<variant>`.
- Versions of any other two types make a variant, and so does a typed version with
  what the record arrived with. No type is kept then, so the next write may give
  any type.
- A path that wrote nothing, where the record can hold no key of the name, brings
  null, which has every type.

So a type given on some paths applies only on those paths. After `if (c) { n: i64 =
1; }`, `n` is a variant that keeps what each skipped record arrived with, and
`n: i64 = n;` gives it a type on every record. Where every path writes an `i64`,
`n` is an `i64`. `let` binds the body's own names.

A read of a name is a compile error wherever it is, if no write reaches it and
the record can hold no key of the name. In a loop, a write later in the body reaches it
from the trip before, and it is null on the first trip.

An object written on some paths, `if (c) o = {a: 1};`, is open, so a record no
write runs on keeps the object's other keys.

`expr as type` converts the value, whatever it is, by the same table. An object
converted to an object type takes each field from the value's field of that name,
else from a key of its unclaimed fields, and keeps the value's other keys.

A parse function that cannot read its text is an exception, as a declared field
that refuses is.

A record key no field declares passes through untouched in the unclaimed
fields, and leaves as it arrived: an integer stays an integer, a float a float,
and records that disagree each keep their own. The object that holds it is open
([below](#an-object-is-closed-or-open)), so a read reaches it as a variant, and
a conversion, `n: i64 = $.k`, is the only path to a typed value from it. A read
of a key a closed object lacks is a compile error, wherever it appears.

```text
  record key ──► declared?  ── yes ──► coerce ──► typed column
                    │                    └─ refused ─► null + exception
                    no
                    ▼
                                  unclaimed fields  ── read only where open ──► encoder
```

## What a parser and a lookup write

`json`, `kv`, `cef`, `xml`, `csv`, `grok` and `lookup` are functions of text,
called wherever a code block calls any other function. Each takes its text, then
what its kernel needs, then an options literal for what has a default;
everything but the text is a literal the compiler reads.

```ts
Object.assign($, json(_raw))                       // into the record
$ := json(_raw)                                    // replaces the record
app: {msg: str, ...} = json(log);                  // into a name, typed
port = json(log).port;                             // inside an expression
json(text) as {n: i64, ...}                        // its shape
json(text, {splitDots: true})                      // a dotted key is a path
kv(text, {pairSep: " ", kvSep: "=", quote: "\"", escapes: true})
kv(text, {skip: ["devid", "tz"]})                  // keys that make no field
cef(text)                                          // CEF header fields and extension
xml(text)                                          // each element under its name
csv(text, ["a", null, "c"], {delimiter: ","})      // null: a column that makes no field
csv(text, ["a", "b"], {quote: "'", escape: "\\", squeeze: true, trim: true})
grok(text, ["%{INT:status}"], {patterns: {NAME: "regex"}, formats: {ts: "%d/%m/%Y %H:%M"}})
lookup("geo", ip, {match: "cidr", column: "net", first: true, fields: {city: "city_name", cc: ["country", "?"]}})
```

A parse gives an object, and the name it is written to changes nothing in it. A
write of one, a merge and a declared type follow the rules of any other value, so
`$ := json(_raw)` takes `:=`.

`as` gives a parse its shape. `json(text) as {n: i64, ...}` writes `n` to an
`i64` column as it reads the text. A value that does not convert is null, and
its record carries an exception. `x: {n: i64, ...} = json(text)` gives the
parse the same shape.

What a parse gives a key that no shape names depends on who names the key:

| Parse | Its keys | The type of a key |
|---|---|---|
| `csv` | the call's | `str` |
| `grok` | the patterns' | its pattern's, else `str` |
| `lookup` | the call's | its column's in the table, else `variant` |
| `json`, `kv`, `cef`, `xml` | the record's | none: it is an unclaimed field, read as a variant |

`INT` and `POSINT` give `i64`, `NUMBER` and `BASE10NUM` give `f64`, and
`HTTPDATE`, `SYSLOGTIMESTAMP` and `TIMESTAMP_ISO8601` give a `datetime`, read as
the pattern writes it. A capture that two of a call's patterns type differently
is `str`.

So `n: i64; Object.assign($, grok(…))` is a compile error where the pattern makes
`n` a `str`, and `grok(…) as {n: i64, ...}` is the fix.

A Parser step is `Object.assign(into, f(…) as {…})`, with the step's fields as
the shape. It also types each key that the step does not type, from the schemas
the pipeline produces. This happens where the schemas that name the key agree
on `str`, `i64`, `f64`, `bool` or `datetime`. A CSV column or a grok capture
has that type. A key only the record names is converted to that type as it is
laid into the unclaimed fields, and stays a variant to the steps after the
parse, so a step that reads one by name declares it. A pattern's `datetime`
keeps its format where the schemas also say `datetime`.

`grok`'s built-in patterns include whole lines, a syslog line or a web access
log line, and each of those names its own fields as the Elastic Common Schema
does, so `%{SYSLOGLINE}` alone writes `host.hostname`, `process.name` and the
rest.

`json` also reads what log systems write beyond JSON: a trailing comma, raw
control characters in a string, `\xHH` byte escapes, any other escaped
character as itself, a surrogate escape without its partner, and `NaN` and
`Infinity`. A read that loses a value warns on its record: text that names no
character becomes U+FFFD, and a number an f64 cannot hold becomes no value.

`csv` and `kv` read their variants the same way, and text no variant reads is
an `Unparsable`. In `csv`, spaces may follow a closing quote, and a quote the
record never closes runs to its end; that record is an `Unparsable`, since its
last field may be cut. Variants that contradict each other are options: `csv`'s
`quote`, an `escape` in place of a doubled quote, `squeeze` for runs of the
delimiter, and `trim`, and `kv`'s `escapes`, under which a backslash escapes
any character in any value.

`cef` reads ArcSight's Common Event Format. It skips text before `CEF:`, such
as a syslog header, and names the seven header fields as the specification
does: `version`, `deviceVendor`, `deviceProduct`, `deviceVersion`,
`deviceEventClassId`, `name` and `severity`. Each extension key is a field as
written, and its value runs to the space before the next key. A record with
fewer than seven header fields, or text before its first extension key, is a
`Unparsable`.

`xml` reads an XML document. Each element is a key under its local name: a
namespace prefix is the sender's alias, and an `xmlns` declaration is no key.
An attribute is `@` and its name, and an element's own text is `#text`; no XML
name begins with either, so neither meets an element's. Text is trimmed, and an
element's text and CDATA runs join. The five predefined entities and character
references are read, and no other entity is expanded: one a DTD declares stays
as written. A text with several top-level elements is read as one record.

Every record is read in one shape, whatever is declared. An element that holds
only text is its text. Any other element is an object of its attributes, its
`#text` and its children. Same-named siblings are an array. A declared type
converts what is read as it converts any value (A field is declared), so an
array type gives a single element as an array of one, and an object type with a
`#text` field gives an element's text as its `#text`.

A `json`, `kv`, `cef`, `xml` or `csv` record that does not parse whole keeps the
fields read before it broke off.

`csvRebuild` and `kvRebuild` write a record's text back without what a parse
skips: a CSV column left empty, so every column after it keeps its place, and
a key-value pair left out. They read the text as `csv` and `kv` do and keep
every other byte as it was written, its quotes and spacing too, so whatever
reads the line downstream reads it as it read the original. Text that does
not read whole comes back as it was. A CSV or key-value Parser step with
`rebuild` lowers to its parse and then one of these, written to the field it
read.

Each function takes `formats`, which maps a `datetime` field it writes to the
format its text is read in; without one the field is read in any format the
parser knows. A field that holds an object or an array takes a value with its
own shape: an object of formats by key, and for an array, a one-element array of
what each element takes, as in `formats: {Records: [{eventTime: "%d/%m/%Y
%H:%M"}]}`. Text the format does not read fails that field on its record, as a
number that does not parse does. `formats` is a compile error when it names a
field that is not a `datetime` the call writes, or gives a field a value not
shaped as the field is.

A Lookup step is `Object.assign(into, lookup(…) as {…})`, as a Parser step is.
Two filtered parsers may name one field. Giving a field another type than it
has is a compile error on the step. A `datetime` field with a format is read in
it through `formats`, so two filtered parsers may read one field in two
formats. A key the record may have that no step has typed yet is converted to
the field's declared type, its datetimes read in their formats, at any depth.

A lookup's `fields` maps each output to its column, or to its column and its
default, and an object there holds outputs under its key: `fields: {geo:
{city: "city"}}` writes `geo.city`. `first: true` takes table order, `all:
true` an array of every match, and the longest match otherwise. A lookup
output is a declared field of one value, or of an array of them under `all:
true`: a scalar, a `datetime` or a `variant`. Its type is the one its
shape gives it, else the one its table gives the column, else `variant`. A
miss writes the call's default or null and is never an exception. A key that
is a number or a bool matches the cell that holds its text, so `404` finds
`"404"` with no cast. A row table is read whole before a worker runs, so a
cell or a default that does not fit the type is a compile error. An MMDB
value is met at run time: one that does not fit fails only its own field, as
a parser's declared field does.

## Every expression has a type

Every expression has a type at compile time. A call, an index or an operator
compiles only when the types it is given fit, and any other type, `variant`
included, is a compile error. A bracket read is a path read, whatever its key:
under a `variant` it is a `variant`, and under `array<T>` a number key is `T`.
So a kernel never meets a type it does not take. A reference to a name nothing
binds is a compile error before the deployment starts, wherever it appears.

Where two values of types that do not meet blend, as a variant and a number
do in `flag ? o : 0`, the result is a variant: each record keeps the value of the
branch it took, as that branch had it. Two arrays meet at their elements, and two
objects at each key, so mismatched types become a variant at that position alone:
`[{a: 1, b: 2}, {a: "x", b: 3}]` is `array<{a: variant, b: i64}>`, and `b` is
still a number.

## The expression language

The expression language is a TypeScript subset: arithmetic, comparison, member
access, string methods, `if`, `let`, `for...of`, `while`, `break`, `continue`,
`return`, template literals, object spread, user-defined functions, `map` and
arrows (`xs.map(x => x * 2)`), and type annotations on a field, a local, a
parameter and a return. Every list, of arguments,
parameters, array items, object entries or object type fields, may end in a
comma, and a plain name alone in an object literal is a key and its value:
`{level}` is `{level: level}`.

The language is shared by evaluation steps, filters and code blocks, and
everything compiles to the same instructions. Sugar desugars in the parser and
adds no execution mode.

A function is a value: an arrow, `(a, b) => a + b` or `x => { let y = x * 2; y
}`, is bound with `let`, passed to a function and called, and so is a declared
function's name. It reads the names where it was written. A name that holds a
function holds nothing else. An object body takes parentheses, `x => ({x})`, as
in TypeScript. `map` and `filter` are functions of the prelude, written in the
language as a `for...of` loop that pushes.

A loop over an array vectorizes where its trips do not depend on one another.
For each name that its body writes outside its own locals, a trip keeps what the
earlier trips left, writes over it, or adds to it in one of these ways:

- to a number, with `n = n + x`, `n = n * x` or `n = x * n`
- to text, with `s = s + x`
- to an array, with `push(a, x)`

It may do so on any path through `if`, `else`, `try`, `break`, `continue` and
`return`. Any other loop body is a row barrier. These bodies are row barriers
too:

- a body that reads the name for anything else
- a body that adds to one name in two of these ways, or both adds to it and
  writes over it
- a second sum or product of one number in a trip, as in `n = n + x + 1`
- a sum or product of a number in a `try`, where it may raise
- a name gathered with `&&` or `||`

Every call is inlined; recursion is accepted only as a tail call of a declared
function, which becomes a loop. A call standing alone is a statement, and its
value is dropped. A call in an operand of `?:`, `&&`, `||` or `??` runs only on
the records that reach it.

A loop that cannot be bounded at compile time stops when its time budget runs
out. Every such loop in a `Code` block shares one budget, and so do all the
records that run together: a batch, or one slice of a large one.

Precedence is TypeScript's, three times excepted: bitwise binds tighter than
comparison, so `flags & 3 == 3` is `(flags & 3) == 3`; exponentiation binds
tighter than unary minus, so `-a ** b` is `-(a ** b)`; and `??` binds below
`&&` and `||`, so `a ?? b || c` is `a ?? (b || c)` where TypeScript refuses the
mix.

An array literal nests: `[[1]]` is `array<array<i64>>`. Its items meet as a
ternary's branches do, so `[1, "a"]` is an `array<variant>`, and so are `[1] +
["a"]` and `push([1], "a")`. `a[i]` reads element `i` and `a[i] = x` writes it;
a negative `i` counts from the end, as it does for `at`, `insert` and `remove`.
Past the array's end the read is null, the write does nothing, and the record
carries an `IndexOutOfRange` exception.

```ts
status: i64;                       // declares a field
source: {ip: str, port: i64};      // declares two leaves
tags: array<str> = split(raw, ","); // declares and assigns
let n: i64 = 0;                    // a local
function host(u: str): str { ... }
```

A declaration names any type of the table, `variant` among them: `v:
variant = null;` holds a value whose shape only the record knows. A `let`
needs none: `let x = 1` takes its value's type.

A parameter or a return with a type written must have it at every call: an
argument its parameter's type, and every `return` the return type, or the
pipeline does not compile. One with no type written takes its value's, as a
`let` does. A body's last expression with no `;` after it is its value, as in
Rust, and so is each branch's of a final `if`/`else`:
`function f(x: i64): i64 { if (x < 0) { 0 } else { x * 2 } }`.
A function takes a name of its own, never a built-in's, such as `drop`, `json` or `length`. `null` has every type,
inside an array or an object too. An `i64` widens to `f64`, and any value to a
`variant`. Nothing else converts: a plain write of an `f64` to an `i64` name is a compile error, and
`x = 2.5 as i64` is the write that converts. An object has an
object type that names each of its fields and takes each one's type, and a
field it lacks is null. A call has its function's return type, a built-in's as a written function's, an object
included: `parseUrl(u).domain` reads a field of what `parseUrl` returns. A declaration inside a function names a field,
never a parameter or a local.

## The statements

```ts
if (level == "debug") drop();       // one statement needs no braces
delete(a, b.c);                     // the names leave the tree
move(src, dst);                     // a Rename
unroll(items, false);               // one record per element
$ = {...$, seen: true};             // replaces the record
try { n = parseInt(s); } catch (e) { why = e.message; } finally { done = true; }
try { v = json(s); } catch (e: NaN | Overflow) { v = {}; } catch (f) { why = f.kind; }
switch (c) { case "a": x = 1; break; default: x = 0; }
```

- `delete(a, b.c)` is the reverse of a declaration. At the top level the name
  leaves the tree, and a later write binds it afresh. Inside an `if`, a loop or a
  `try` it takes the name out of the records it runs on.
- `o.b = null` over the object `o.b` nulls each of its fields and keeps
  them at their types, so `o.b.c` reads null and a whole read of `o` still
  has a type. The encoder leaves the empty object out.
- `move(from, to)` is `let t = from; delete(from); to := t;`, as a Rename is. So
  `to` takes the type of `from`. Outside a loop it moves no data: `to` takes the
  version `from` had.
- `drop()` ends the record on the records its `if` selects. It is refused in a loop.
- `unroll(field, keep)` gives one record per element of `field`, which becomes
  the element. With `keep` false every other field leaves the record, one a
  local hides among them; the locals stay. It is refused inside an `if`, a
  loop and a `try`.
- `$ = e` replaces the record's fields and unclaimed fields; the engine's
  `__` fields stay unless `e` names them, the locals stay, and `_raw` goes
  unless `e` carries it.
  Inside an `if`, a loop or a `try` it does so on the records it runs on. In a
  `try`, a record whose parse fails keeps what it had.
- A `try` stops where an exception happens: the record leaves the body, and every
  block and loop inside it, for the nearest `try` with a `catch`. A write
  whose value fails does not happen: the name keeps what it held. The `catch`
  runs on the records that left, after their exceptions are cleared; `catch (e)`
  binds an object: `e.kind` is the first exception's kind, by its name, and
  `e.message` the exceptions' text, each naming its field. A `finally` runs on
  every record that entered the `try`, and an exception stops it as one stops a
  body. A `try` needs a `catch`, a `finally` or both; with no `catch` its
  exceptions stay on the record. A `try` is a construct, as an `if` is.
- `throw e` takes only a name a `catch` around it binds. It puts back the
  exceptions that `catch` cleared, once, and the record leaves for the next `try`
  out with a `catch`, as on an exception; with none, they stay on the record for
  its `exceptions` answer. It is refused in a loop inside its
  `catch`.
- `catch (e: K | L) { B }` runs on the records holding K or L among their
  exceptions. `e.kind` is the first of them on the record and `e.message` their
  text; the `catch` clears only those, and the record's other exceptions go on as
  if no `catch` had taken them. An encoding or delivery kind is refused,
  since a `try` does not catch one.
- A `try` may have several `catch`es. Each in turn runs on the records holding a
  kind it names and clears those; the kinds it leaves go on to the next
  `catch`, and past the last as if no `catch` had taken them. A record holding
  kinds two `catch`es name runs both, in order. A `catch` that names no kind
  takes every kind left and is the last. No kind is named twice. `throw e` in
  one hands every exception on its record to the next `try` out, past the `catch`es
  after it.
- A caught exception is read and never written: `e = …`, `e.kind = …` and
  `delete(e)` are refused.
- `switch` is TypeScript's: each case with statements ends in `break`,
  `return`, `throw`, `continue` or `drop()`, unless it is the last, so no case
  runs on into the next. It is an `if` chain, with `default`, the last case,
  as its `else`.

## A name is a leaf or an object

A name is a leaf, which holds a value, or an object, which holds its fields
and its unclaimed fields, and it is the same one on every record. An assignment
replaces everything at or under its target, the record's keys included: after
`o = {key: 1}` nothing that was under `o` is left, and a parser after it may
declare a path there again. Under a guard, or in a loop body, it replaces what
is there only on the records it runs: a record it skips keeps it, the record's key
included. A name nothing bound starts there as the record's key, so it is a
variant until it is converted. A write there that would make a leaf an object,
or an object a leaf, is a compile error.

An object literal is an object, its entries applied in order, bound to a name
or held as a value alike, and `o.key = 5` rebinds one of its leaves. A key the
literal names twice is a compile error. A write under an object keeps the rest
of it: `a.b.c = v` keeps the rest of `a.b`. Where `a.b` is still a key of `a`'s
unclaimed fields, the write makes `a.b` an object whose unclaimed fields are
that key's other keys; on a record where the key holds no object, the write
replaces it. Under a guard it does so only on the records the guard takes: a
record the guard leaves keeps the key's value, object or not. A write under a
variant or a scalar is a compile error: convert the variant to an object first,
`q: {...} = q`. A name that holds `null` gives way to the object.

`Object.assign(p, a)` writes each key of `a` that is not null into `p`, as
`p.key = value` would. Where both hold an object under a key, it does the same
with that object's keys. `{...p, ...a}` makes a new object by the same rule,
except that an `i64` and an `f64` under one key give an `f64`, inside arrays too.

- A key of `p` that has no type takes the type of the value written where no
  record can write null there. Otherwise it is a variant, and a record with a null
  value keeps what it arrived with.
- A value that does not fit its field's type is a compile error. So is a scalar
  or an array written over an object, or an object written over a scalar or an
  array. `n := …` gives `n` a new type.
- A variant, such as what `json` returns, writes the keys its value has on each
  record, each converted to its field's type. A key that does not convert raises
  an exception, and the field keeps its value. A value that is no object, where
  `p` has an object, does the same.
- A spread of anything but an object or a variant is a compile error.

A key written in a literal, `{...p, k: v}`, replaces whatever `p` has under `k`,
even when `v` is null.

`a` may also be a parse, and several sources merge in turn.
`Object.assign($, {__destination: {…}})` merges into `__destination`. Inside an
`if`, a loop or a `try`, `Object.assign` merges on the records it runs on, and the others keep what they had.

`y = o` gives `y` the fields and
unclaimed fields of `o`. A whole read of an object is the value its fields and
unclaimed fields make, and the encoder nests them the same way.

A `struct` is a value whose shape the compiler knows: a whole read of an
object, an object literal, an element of an array whose element type is
declared. A path read under it has the leaf's type. A `variant` is a value whose
shape only the record knows: a blend or a member of a variant. It holds a value
of any type, a `datetime`, a `duration` and `bytes` among them, and a value of
any other type widens to a variant wherever a variant goes: in a name, a
parameter, a key or an `array<variant>`. A variant is assigned, renamed,
copied, spread, put in an array, given to a function that does not read it,
returned from a function, encoded, tested for null and given to `typeOf`, and a
path read under it is a variant too. Every other use is a compile error that
names the type to give it, `name: type = name`, which converts it by the table
above. Neither a struct nor a variant exists where the data has no object: a
path read under a scalar is a compile error, since the type has no such path.

`typeOf(x)` takes a value of any type and gives the name of its type as a
`str`: `bool`, `i64`, `f64`, `str`, `bytes`, `datetime`, `duration`, `array`,
`object` or `null`. For a variant, it is the type of the value each record
holds. It is never null itself: a null value, a missing field and an object with
no value in it each give the text `null`.

## An object is closed or open

A closed object has no unclaimed fields. An open one may have them, and a read
reaches them by path, by a literal key or by a key only the record knows. Each
value there is a variant: it is given a type before use, `n: i64 = o.k;`, as
any variant is. Member access spells a path, `o.a.b`; a string in brackets and
a key only the record knows each apply one key, so `o["a.b"]` and `o[k]` with
`k` holding `"a.b"` read the key named `a.b`, and `o[a][b]` is a path from
values. `o[k]` reaches every field of `o` at once, and its unclaimed fields
where it is open, and is a variant, null where the key names nothing. `$[k]`
reads the record so.

```mermaid
flowchart LR
  read["o[k]"] --> field{"a field named k?"}
  field -- yes --> value["the field, as a variant"]
  field -- no --> open{"o open?"}
  open -- yes --> lookup["k in its unclaimed fields, a variant"]
  open -- no --> none["null"]
```

`o[k] = v` writes the same place `o.a = v` would, on each record whose `k` is
`a`: the field of that key, a leaf or an object, else the key in `o`'s
unclaimed fields. `v` is coerced to the field's type by the table above. On a
record where it does not fit, the field is null, and the record carries an
exception. In a `try`, the record leaves the body before the write, so the field
keeps its value. A null `v` takes the key out; `omit(o, k)` is that write. An
unbound name first becomes an open object with the keys the record has under
that name, so a loop may build one:
`for (let p of pairs) { o[p.key] = p.value; }`. Each trip writes the record's
unclaimed fields whole, so a loop writing n keys costs time in n²;
`fromEntries(pairs)` builds the same object in time linear in n.

Parsers that output undeclared keys (`json`, `kv`, `cef`, or `xml`) produce
open objects, including the record itself, so `$.typo` is a variant that
evaluates to null on every record. An object type keeps the keys it does
not name. This applies to an object that the parser declares, an object in a
declared array, and a variant converted to the type, as in `q: {name: str} = q`.
`csv` and `grok` give closed objects. An object literal is closed unless it
spreads an open object, and a copy is open as its source is.

An object type names each field by its path. The fields under one key make
one object type there: `{a.b: i64, a.c: str}` is `{a: {b: i64, c: str}}`. A
quoted name is one key: `{"a.b": i64}` names the key `a.b`. Object types
under one key merge field by field: `{a: {c: i64}, a.b: str}` is
`{a: {c: i64, b: str}}`.

An object a write builds without a declaration, `x = {a: 1}` or `x.a = 1`, is
open, and the compiler knows it holds no other key: a read of one it lacks is a
compile error, as on a closed object, and a write of one, `x[k] = v`, is
allowed. Once a parse or a key only the record knows lays keys there, a read of
one is a variant. A write of a new field by name adds that field to a declared
object type. Two objects meet open where either is, so an object a guard or a
loop opens on some records is open. Where one object names a key and an open
object does not, the key is a variant, because the open object may have it with
any value. `o: {...} = o` converts nothing: each value stays as it arrived, and
a wrong one is found where a read of it is given a type.

`keys(o)` is the object's keys on each record, in the order the encoder writes
them: each field that has a value, then, if `o` is open, any unclaimed key with
a value not named by a field. `entries(o)` pairs each key with its value, as
`{key, value}`, so the values meet as one type, a variant where `o` is open.
`entries(o, true)` instead lists each value at any depth that is neither an
object nor an array. Each value is a variant. Its key is its path from `o`,
with an array's item named by its position: `peers[0].addr`. Nulls and empty
objects and arrays are left out. The flag is a literal, because it decides the
type of the values. `fromEntries(pairs)` is an open object with no fields,
holding each pair, a later key winning. `omit(o, k, ...)` is `o` without those
paths: a literal key drops its field, and a key only the record knows nulls the
field it names there, at any depth. `declared(o)` is `o`'s fields as a closed
object, and `undeclared(o)` its unclaimed fields as an open one, so together
they are `o`; `undeclared` of a closed object is a compile error. Each is also
a method: `o.keys()`.

## Rename

A Rename, `move(o, p)` in code, moves a bound name with every path under it,
and a Rename of a name nothing binds is a compile error: after `o` becomes `p`,
`p.k` is what `o.k` was, and nothing is left under `o`. It is `p = o` without
the copy, so it replaces what was under `p`. A copy `q = o` is a Rename that
keeps `o`. Unguarded, a Rename rebinds at compile time and emits nothing. Under
a guard it is `let t = o; o = null; p = t` on the records the guard takes, one
move. A copy names the same slots, and under a guard or in a loop costs one
slot per leaf.

## Locals

A local -- `let`, a loop variable, a parameter -- is scoped with every path
under it: `o.key` written under `let o` leaves with the block, and an
outer `o.key` is out of reach inside it. So is an outer `o` from the `let`
on, whatever the local's value binds. A local's name has no dot.

## Seams

The [compiler](compiler.md) checks a pipeline's types against these rules and
turns what it means into instructions. The
[columnar data model](columnar-data-model.md) holds the values, and the
encoder writes them out.
