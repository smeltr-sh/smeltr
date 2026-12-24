# Copy review test

- Utilization of the aforementioned functionality necessitates that the pipeline be in a state of having been deployed prior to the commencement thereof.
- In order to effect the removal of a source, the utilization of the Delete button is required.
- Prior to the initiation of a backup, it is incumbent upon the administrator to effectuate the cessation of all workers.
- The leader sends a batch again when the worker that holds it,
  stops, or does not answer within 60 seconds. The new worker

# Language

A system of the [design document](../smeltr-design.md).

A pipeline's steps are written for one record. They read and write it by name,
and every name is a path in one tree. Every value has a type the compiler knows
before anything runs. A record key a step reads is declared, with a type; every
other key passes through untouched. This file says what a pipeline means. How a
record is held in memory is the [columnar data model](columnar-data-model.md);
how a pipeline becomes instructions is the [compiler](compiler.md).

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
step's field is read as one.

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
struct                     named fields; a shape the compiler knows, and its unclaimed fields, closed or open
variant                    a value whose shape only the record knows
null                       no value
```

Arithmetic on two `i64` yields `i64`, and with an `f64` on either side
yields `f64`: the `i64` widens, wherever an `i64` and an `f64` meet, in a
comparison, a ternary, `??`, `min` and `max`, an array's elements, a
struct's field, a push and a write to an `f64` name. `array<i64>` beside
`array<f64>` is `array<f64>`. `/` yields `f64`; `idiv(a, b)` divides and
truncates toward zero as `%` does, an `i64` from two `i64`s and an `f64`
beside an `f64`, and a divisor of zero fails the record. An `i64` result that overflows fails the record: null, with an
`Overflow` exception. An `f64` result fails it too, since smeltr holds no infinite or NaN `f64`: an infinity is an
`Overflow`, a NaN, as `(-8) ** 0.5` gives, a `NaN`, and a literal too large for a float is a compile error. A
`datetime` or `duration` operand yields the type its operator says.

`+` takes two texts or two numbers; `str + i64` is a compile error. Text
from a number is a template literal or `toString()`; a number from text is
`parseInt()` or `parseFloat()`. No operator renders a value to fit beside
another.

`bytes` is not text. A function of text, `trim`, `split`, a regex or
`parseTime` among them, takes `str`, and `bytes` there is a compile error.
What reads bytes as bytes takes them: `length` counts bytes, `md5`, `sha1`,
`sha256` and `sha512` hash either, `==` and `!=` compare two, and a fold's
`+` joins bytes to bytes, never to text. Bytes have one spelling as text,
base64, wherever they become text without a form named: the encoder,
`toString`, `as str`, a template literal, `join`, and a field's text, such as an
Elasticsearch index read from a `bytes` field. `toString(b, form)` names the
form, `"base64"`, `"hex"` or `"binary"`, and `parseBytes(text, form)` reads
it back; `as bytes` and a declared `bytes` field read base64. `decode(b, encoding)` reads bytes as text in an encoding, as a
source's `encoding` reads its records, and marks the row `InvalidUtf8` where it
replaces a byte or `GuessedEncoding` where `"auto"` guesses, as a source does;
`encode(text, encoding)` is the
text's bytes in a charset. A form or an encoding the call cannot use, text
that is not the form, or a character the charset cannot spell is null with a
`CoercionRefused` error.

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

`null`, `undefined` and missing are one nothing-value. Reading an absent field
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

## A field is declared

A declared field has a type. A record key is declared by a row of its parser's
field table. `name: type;` states a name's type once, before anything binds
it, and `expr as type` converts. Each record coerces to the type by one
table, whoever converts the value. Where the table refuses, the field is null
and the record carries an exception.

```text
  to \ from text                             i64     f64     bool    datetime  duration  bytes  array | object
  bool      true | false, trimmed            ·       ·       keep    ·         ·         ·      ·
  i64       a number, trimmed, rounded       keep    round   ·       ·         ·         ·      ·
  f64       a finite decimal, trimmed        widen   keep    ·       ·         ·         ·      ·
  str       keep, untrimmed                  render  render  render  render    render    base64 JSON text
  datetime  a time, recognized or by format  epoch   epoch   ·       keep      ·         ·      ·
  duration  a duration, recognized           micros  micros  ·       ·         keep      ·      ·
  bytes     base64, untrimmed                ·       ·       ·       ·         ·         keep   ·
  array<T>  one                              one     one     one     one       one       one    an array: each element to T; an object: one
  struct    its `#text`                      ·       ·       ·       ·         ·         ·      each declared leaf; the rest kept if open, else dropped

  ·  refused: null and an exception
  one  an array of that one element, converted to T
```

If a field sometimes contains one value and sometimes a list, declare it as an
array. For example, with `array<i64>`, the string `"7"` becomes `[7]`. Each
item must convert to the declared type.

If a field can contain either text or an object, declare it as an object with a
`#text` field. Declare `#text` as `str` to keep the text or as `i64` to convert
`"42"` to `{"#text": 42}`. If you omit `#text`, an open object still keeps the
text under that name. A closed object rejects the text, so the field becomes
null and Smeltr records an exception.

An `f64` into `i64` rounds, half away from zero: `2.5` is `3` and `-2.5` is
`-3`; nothing truncates, and a value out of `i64`'s range refuses. Text into
`i64` reads the number, `"007"`, `"+5"` and `"2.5"` alike, then rounds the
same way. An epoch's unit
is read from its magnitude; a duration's count is micros. Bytes and text
convert through base64, and text that is not base64 refuses. One element that refuses refuses the record's
whole array; a leaf the object lacks is null, and a key an open object type
does not name is kept as it arrived, among the object's unclaimed fields. A
closed object type keeps its fields and drops each such key, silently: the
type says so. A blank value under a
declared number, bool, datetime or duration is nothing: the field is null
and the record is clean. A declared `str` keeps the empty text. A time with no format,
declared or given to `parseTime`, is recognized from its text, and a batch
whose rows share one format pays for that search once, not once a row. A
field declared as an object is its leaves, each declared:
`source: {ip: str, port: i64};` declares two. A first write binds its
target to the value's type, so `y = 1` declares `y` as `i64`. `null` and
`[]` have none: a name first written either takes the type the writes after
it in the block blend to, so `let out = []; for (let x of xs) { out =
push(out, x * 2); }` makes `out` an `array<i64>`. A write whose type cannot blend
with the writes before it is a compile error: `[]` is an array, so `let l =
[]; l = "s";` is refused. A name so typed before an `if`, a loop or a `try`
keeps that type inside it, as `let l = [1]` would. With no write after it to give one, the first write names the
type: `x: i64 = null`, `xs: array<str> = []`. A
declaration after it of the type it holds restates it and does nothing, so a
pipeline another calls may declare the fields its caller writes. One of
another type is a compile error, as is one of a path under it or of a
key an open object may hold: after `x = $.v`, `x: i64;`, `x.a: str;` and,
after a JSON parse, `k: str;` each name the conversion instead. A later
assignment keeps the type and converts nothing: an `i64` widens to `f64`,
a value holds in a `variant`, and any other value is a compile error naming
`expr as type`. An object written over an object replaces it, type and all,
as `$ = e` replaces the record. Inside an `if` or a loop, where the write
reaches only some records, the object keeps its type the same way: its fields
take the value's, a field the value lacks is null, a key of the value that an
open object has no field for joins the object's unclaimed fields, and an open
value does not fit a closed object. `expr as type` converts the value, whatever it is, by the same
table. Only `name: type = expr` changes a leaf's type, and it converts only a
variant: `x: i64 = $.v`, `y: array<str> = []`, `x: str = x as str`. An object converted to an object type
takes each field from the value's field of that name, else from a key of its
unclaimed fields; an open type keeps the value's other keys, and a closed one
drops each. A name is bound at the top level. A first write inside an `if`
or a loop binds the name there, typed by every write to it in that
construct, and null on a record no arm ran: `if (c) x = 1; else x = "1";` makes
`x` a variant, and a lone `if (c) x = 1;` an `i64`. The name is declared
ahead of the construct, so a read inside it that no write there comes before
reads null, which compiles with a warning. A declaration inside the
construct states that type instead, once, and the construct's other writes
keep it; a declaration there of a name bound outside is a compile error, and
`let` binds the body's own names. Where the record may hold a key of the
name, a record no write runs on keeps the key, converted: the name is declared
before the construct as `name: type = name`. A
parse function that cannot read its text is an exception, as a
declared field that refuses is.

A record key no field declares passes through untouched in the unclaimed
fields, and leaves as it arrived: an integer stays an integer, a float a
float, and records that disagree each keep their own. The object that holds it
is open ([below](#an-object-is-closed-or-open)), so a read reaches it as a
variant, and a conversion, `n: i64 = $.k`, is the only path to a typed value
from it. A
read of a key a closed object lacks is a compile error, wherever it
appears.

```text
  record key ──► declared?  ── yes ──► coerce ──► typed column
                    │                    └─ refused ─► null + exception
                    no
                    ▼
                                  unclaimed fields  ── read only where open ──► encoder
```

## What a parser and a lookup write

A parse is a function of text: `json`, `kv`, `cef`, `xml`, `csv`, `grok` and `lookup` are
written where a statement writes them. Each takes its text, then what its
kernel needs, then an options literal for what has a default; everything but
the text is a literal the compiler reads.

```ts
Object.assign($, json(_raw))                       // into the record
$ = json(_raw)                                     // replaces the record
app: {msg: str, ...} = json(log);                  // into a name, typed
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

`Object.assign($, f(…))` writes into the record: on each record, every key it
finds replaces what was under that name, whoever wrote it, and a key it does
not find leaves the prior value. Last write wins. `$ = f(…)` replaces the
record with what the parse gives. Each bound field is a declared field
of the parse, converted to its type, and a key no field claims goes to the
unclaimed fields. `x = f(…)` makes `x` the object the parse gives, and binds a
name nothing binds; `x: T = f(…)` binds it afresh at `T`.

A field a parse writes and nothing types takes the type the schemas the
pipeline produces give it, where they name it, agree, and give a type a parse
can read from text (`str`, `i64`, `f64`, `bool` or `datetime`). Otherwise a CSV
header is `str`, and a grok capture takes its pattern's type: `INT` and
`POSINT` give `i64`, `NUMBER` gives `f64`, and `HTTPDATE`, `SYSLOGTIMESTAMP`
and `TIMESTAMP_ISO8601` give a `datetime`, read as the pattern writes it. A
pattern's `datetime` keeps its format where the schemas also say `datetime`. A
custom pattern that is only `%{NAME}` gives `NAME`'s type. Any other capture is
`str`, and so is one that two of a step's patterns type differently. A `json`,
`kv`, `cef` or `xml` parse finds its keys only on the record, so it converts each key the
schemas type as it lays it into the unclaimed fields: a value that does not
convert becomes null and raises an exception on its record. A key no schema types
keeps what it arrived as. Every such key stays a variant to the steps after the
parse, so a step that reads one by name declares it. A `json`, `kv`, `cef` or
`xml` parse lays keys no guard reaches, so it runs outside every `if` and loop.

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
record never closes runs to its end; that record is an `Unparsable`, since
its last field may be cut. In `kv`, a key with no
`kvSep` is a bare key whose value is `"true"`. Variants that contradict each
other are options: `csv`'s `quote`, an `escape` in place of a doubled quote,
`squeeze` for runs of the delimiter, and `trim`, and `kv`'s `escapes`, under
which a backslash escapes any character in any value.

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
array type gives a single element as an array of one, and an object type gives
an element's text as its `#text`.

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

A parser or lookup step is this code. It declares each of its fields where
the name does not hold that type yet, so two filtered parsers may name one
field, and a field the name holds at another type is a compile error on the
step. A `datetime` field with a format is read in it through `formats`, so two
filtered parsers may read one field in two formats. A key the record may hold
that no step has typed yet is converted to the field's declared type, its
datetimes read in their formats, at any depth.

A lookup's `fields` maps each output to its column, or to its column and its
default, and an object there holds outputs under its key: `fields: {geo:
{city: "city"}}` writes `geo.city`. `first: true` takes table order, `all:
true` an array of every match, and the longest match otherwise. A lookup
output is a declared field of one value, or of an array of them under `all:
true`: a scalar, a `datetime` or a `variant`. Its type is the one declared
under its name, else the one its table gives the column, else `variant`. A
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
branch it took, as that branch had it.

## The expression language

The expression language is a TypeScript subset: arithmetic, comparison, member
access, string methods, `if`, `let`, `for...of`, `while`, `break`, `continue`,
`return`, template literals, object spread, user-defined functions, `map` and
arrows (`xs.map(x => x * 2)`), and type annotations on a field, a local, a
parameter and a return. Every list, of arguments,
parameters, array items, object entries or object type fields, may end in a
comma, and a plain name alone in an object literal is a key and its value:
`{level}` is `{level: level}`. It is shared by evaluation steps,
filters and code blocks, and everything compiles to the same instructions.
Sugar desugars in the parser and adds no execution mode. A function is a
value: an arrow, `(a, b) => a + b` or `x => { let y = x * 2; y }`, is bound
with `let`, passed to a function and called, and so is a declared function's
name. It reads the names where it was written. A name that holds a function
holds nothing else. An object body takes parentheses, `x => ({x})`, as in
TypeScript. `map` and `filter` are functions of the prelude, written in the
language as a `for...of` loop that pushes. A loop over an array vectorizes
where its trips do not depend on one another: each name its body writes
outside its own locals is written once, as an associative accumulator, a
`push` or an overwrite, at the top level or under `if`s, and read nowhere else
in the body, and nothing in the body leaves the loop. Any other loop body is a
row barrier. Every call is
inlined; recursion is accepted only as a tail call of a declared function,
which becomes a loop. A call standing alone is a statement, and its value is
dropped. A call in an operand of `?:`, `&&`, `||` or `??` runs only on the records
that reach it. A loop that cannot be bounded at compile time
carries a budget per record. Precedence is TypeScript's, three times excepted:
bitwise binds tighter than comparison, so `flags & 3 == 3` is `(flags & 3) ==
3`; exponentiation binds tighter than unary minus, so `-a ** b` is `-(a **
b)`; and `??` binds below `&&` and `||`, so `a ?? b || c` is `a ?? (b || c)`
where TypeScript refuses the mix. An array literal nests: `[[1]]` is
`array<array<i64>>`. `a[i]` reads element `i` and `a[i] = x` writes it; a
negative `i` counts from the end, as it does for `at`, `insert` and `remove`.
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

A parameter or a return with a type written, which is never `variant`, must
have it at every call: an argument its parameter's type, and every `return`
the return type, or the pipeline does not compile. One with no type written
takes its value's, as a `let` does. A body's last expression
with no `;` after it is its value, as in Rust, and so is each branch's of a
final `if`/`else`: `function f(x: i64): i64 { if (x < 0) { 0 } else { x * 2 } }`.
A function takes a name of its own, never a built-in's, such as `drop`, `json` or `length`. `null` has every type,
inside an array or an object too, and an `i64` widens to `f64`. Nothing else
converts: a plain write of an `f64` to an `i64` name is a compile error, and
`x = 2.5 as i64` is the write that converts. An object has an
object type that names each of its fields and takes each one's type, and a
field it lacks is null. A closed object has an open type too, and an open
one, such as a literal that spreads a variant, has no closed type. A call has
its function's return type, a built-in's as a written function's, an object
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
  leaves the tree, and a later write binds it afresh. Inside an `if` or a loop
  a bound name is a compile error, `a = null` clears it; a key an open object
  may hold is taken out on the records selected.
- `o.b = null` over the object `o.b` nulls each of its fields and keeps
  them at their types, so `o.b.c` reads null and a whole read of `o` still
  has a type. The encoder leaves the empty object out.
- `move(from, to)` is `let t = from; delete(from); to = t;`. At the top level
  it rebinds and emits nothing, as a Rename does. Inside an `if` it clears a
  bound `from` on the records selected.
- `drop()` ends the record on the records its `if` selects. It is refused in a loop.
- `unroll(field, keep)` gives one record per element of `field`, which becomes
  the element. With `keep` false every other field leaves the record, one a
  local hides among them; the locals stay. It is refused inside an `if`, a
  loop and a `try`.
- `$ = e` replaces the record's fields and unclaimed fields; the engine's
  `__` fields and the locals stay, and `_raw` goes unless `e` carries it.
  Inside an `if`, a loop or a `try` it does so on the records it runs on, and, as
  with `Object.assign($, a)`, an `e` that may hold keys nothing names is a
  compile error there.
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
literal names twice, itself or through a spread of a literal, is a compile
error. A write under an object keeps the rest of it: `a.b.c = v` keeps what
else `a.b` holds. Where `a.b` is still a key of `a`'s unclaimed fields, the
write makes `a.b` an object whose unclaimed fields are that key's other keys;
on a record where the key holds no object, the write replaces it. Under a guard
it does so only on the records the guard takes: a record the guard leaves keeps the
key's value, object or not. A write under a variant or a scalar is a compile
error: convert the variant to an object first, `q: {...} = q`. A name that holds `null` gives way to the
object.

A spread `...p` lays `p` over what is before it: each leaf over the leaf of
its name where it holds a value, each object over the object of its name, and
its unclaimed fields over the unclaimed fields there, a key at a time. A
variant lays down the keys its value has on each record. A spread takes an object
or a variant, by name or as a literal; a spread of a scalar is a compile
error. A variant that is no object on a record lays down nothing there.
`Object.assign(p, a)` is `p = {...p, ...a} as T`, `T` the type `p` holds, so a
closed `p` keeps only its fields; each source merges in turn, and a parse,
`Object.assign(v, grok(s, […]))`, is parsed first and merged as an object.
Inside an `if` or a loop, `Object.assign($, a)` writes each key `a` is known to
hold, as `key = a.key` would, so the records it skips keep theirs; an `a` that may
hold other keys is a compile error there.
`y = o` gives `y` the fields and
unclaimed fields of `o`. A whole read of an object is the value its fields and
unclaimed fields make, and the encoder nests them the same way.

A `struct` is a value whose shape the compiler knows: a whole read of an
object, an object literal, an element of an array whose element type is
declared. A field a spread lays over another meets it as a ternary's branches
do. A path read under it has the leaf's type. A `variant` is a value whose
shape only the record knows: a blend or a member of a variant. It holds a
value of any type, a `datetime`, a `duration` and `bytes` among them. A
variant is assigned, renamed, copied, spread, encoded and tested for null,
and a path read under it is a variant too.
Every other use is a compile error that names the type to give it,
`name: type = name`, which converts it by the table above. Neither exists where the data has
no object: a path read under a scalar is a compile error, since the type has
no such path.

## An object is closed or open

A closed object has no unclaimed fields. An open one, `{a: i64, ...}`, may
have them, and a read reaches them by path, by a literal key or by a key
only the record knows. Each value there is a variant: it is given a type before
use, `n: i64 = o.k;`, as any variant is. Member access spells a path,
`o.a.b`; a string in brackets and a key only the record knows each apply one
key, so `o["a.b"]` and `o[k]` with `k` holding `"a.b"` read the key named
`a.b`, and `o[a][b]` is a path from values. `o[k]` reaches every field of
`o` at once, and its unclaimed fields where it is open, and is a variant,
null where the key names nothing. `$[k]` reads the record so.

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
unclaimed fields. `v` is coerced to the field's type by the table above, and
a record it does not fit is null there with an exception. A null `v` takes the
key out; `omit(o, k)` is that write. On a closed object it is a compile
error; a name nothing binds becomes an open object with nothing in it first,
so a loop may build one: `for (let p of pairs) { o[p.key] = p.value; }`.
Each trip writes the record's unclaimed fields whole, so a loop writing n keys
costs time in n²; `fromEntries(pairs)` builds the same object in time linear
in n.

A parser that lays down the keys it does not declare, `json`, `kv` or `xml`,
gives open objects, the record among them, so after one `$.typo` is a
variant, null on every record. A closed object type keeps its fields and drops
each other key, wherever it meets an object: one
the parser declares, one in a declared array, and a variant converted to it,
`q: {name: str} = q`. A variant converted to an open object type keeps the
keys the type does not name. `csv` and `grok` give
closed objects. An object literal is closed unless it spreads an open
object, and a copy is open as its source is.

An object type names each field by its path. The fields under one key make
one object type there, open where the type is: `{a.b: i64, a.c: str, ...}` is
`{a: {b: i64, c: str, ...}, ...}`, and `{a.b: i64}` is `{a: {b: i64}}`. A
quoted name is one key: `{"a.b": i64}` names the key `a.b`. Object types
under one key merge field by field, open where either is open:
`{a: {c: i64}, a.b: str, ...}` is `{a: {c: i64, b: str, ...}, ...}`.

An object a write builds without a declaration, `x = {a: 1}` or `x.a = 1`,
is open, and the compiler knows it holds no other key: a read of one it
lacks is a compile error, as on a closed object, and a write of one,
`x[k] = v`, is allowed. Once a parse or a key only the record knows lays keys
there, a read of one is a variant. A declared object type stays as it is
declared, closed or open. Two objects meet open where
either is, so an object a guard or a loop opens on some records is open.
`o: {...} = o` opens an object and converts nothing: each value stays as it
arrived, and a wrong one is found where a read of it is given a type. A
function's parameter of a closed object type given an open value is a compile
error; a conversion to a closed type closes it.

`keys(o)` is the object's keys on each record, in the order the encoder
writes them: each field that holds a value, then, where `o` is open, its
unclaimed keys no field has. `entries(o)` pairs each key with its value, as
`{key, value}`, so the values meet as one type, a variant where `o` is
open. `fromEntries(pairs)` is an open object with no fields, holding each
pair, a later key winning. `omit(o, k, ...)` is `o` without those paths: a
literal key drops its field, and a key only the record knows nulls the field
it names there, at any depth. `declared(o)` is `o`'s fields as a closed
object, and `undeclared(o)` its unclaimed fields as an open one, so together
they are `o`; `undeclared` of a closed object is a compile error. Each is also
a method: `o.keys()`.

## Rename

A Rename, `move(o, p)` in code, moves a bound name with every path under it, and a Rename of a name
nothing binds is a compile error: after `o` becomes `p`, `p.k` is what `o.k`
was, and nothing is left under `o`. It is `p = o` without the copy, so it
replaces what was under `p`. A copy `q = o` is a Rename that keeps `o`.
Unguarded, a Rename rebinds at compile time and emits nothing. Under a guard it
is `let t = o; o = null; p = t` on the records the guard takes, one move, so `o`
may become `o.k`. A copy names the same slots, and under a guard or in a loop
costs one slot per leaf.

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
all that ever was. A source that comes back afterwards, by a new deploy or a
rollback, starts afresh, and one that keeps what it reads reads it all again. A
Delta or Iceberg table deleted and created again at the same place is a new
table, and its source starts afresh.

A table a destination maintains is assigned the same way, by the destination
and the table's location. Every worker writing it lists it while it has the
table open, and only the assigned worker maintains it, on a thread of its own:

- Every hour, it expires an Iceberg table's snapshots or cleans a Delta table's
  log, and rewrites a partition's small files once they add up to the table's
  target file size.
- Once a day, it also removes the table's orphan files, and rewrites any
  partition's small files once there are two.

An Iceberg table can have a sort order. Every file the destination writes to it
is sorted, so its rows are sorted once, when they are written. When Smeltr
cannot sort by the order, it writes the files unsorted. The rewrite of sorted
files merges them, which keeps the order without sorting again. Files not in the
table's sort order (such as files written before the order was set, or left
unsorted by another writer) are compacted separately and stay unsorted.

Each run reads the table again, and changes nothing in a table this writer does
not support. The other writers' commits go ahead as before. A table's
assignment carries no progress, and the leader forgets it once no worker it
hears lists the table.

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
Redeployment is wholesale: fetch, fetch the lookup files it names, load,
check named secrets, stop the old, start the new, so every refusal comes
before anything stops. A panic while reading a commit is one of those
refusals. Nothing is
checked out -- a commit is already an immutable snapshot, and a bundle is read
out of one.

```mermaid
flowchart LR
  read[read and check the commit] -->|refused or panicked| keep[old keeps running; retried on backoff]
  read --> stop[stop the old] --> start[start the new]
  start -->|ready| run[runs the new]
  start -->|failed| again[start the last good commit once]
  again -->|ready| held[runs the last good; waits for a new commit or a restart]
  again -->|failed| none[runs nothing; retried on backoff]
```

A commit that fails only once started cannot be refused before the old
deployment stops, so the worker starts the last commit that ran here again.
It reports why the target did not start, and does not try the target again
on a timer: each try would stop the deployment that works.

A source that cannot be opened, such as a receiver whose port another process
uses, does not fail the start. The rest of the deployment runs, the worker
tries the source again until it opens, and the leader raises an issue that says
why the source is not read. A destination that cannot be built does fail the
start: without it, the records routed to it would be committed undelivered.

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
