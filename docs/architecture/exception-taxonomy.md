# Exception taxonomy

A system of the [design document](../smeltr-design.md).

Seven things go wrong, kept separate because the right response differs. Each
names who decides, what stops, and what bounds memory while it is stopped.
Three of them the runtime handles on its own: it waits out an unreachable
destination, and splits what is too large until one record alone does not fit.
The other four are exceptions: each has a kind, every kind is answered from
one list of five answers, and a record takes the strongest answer of its
kinds.

```mermaid
flowchart LR
  record[A record's<br/>uncaught exceptions] --> answers[Each kind's answer:<br/>destination or route<br/>over the group]
  answers --> strongest{The strongest}
  strongest -- ignore --> on[Goes on as it is]
  strongest -- tag --> tagged[Goes on, tagged]
  strongest -- drop --> counted[Counted, not sent]
  strongest -- deliver --> named[Goes to each<br/>destination named]
  strongest -- block --> held[Batch kept,<br/>source blocks]
```

## What goes wrong

| what | who decides | what happens |
|---|---|---|
| the destination cannot be reached | nobody: waiting is correct | egress retries, reports the stall, commits nothing past it; queues fill in order, then the reader holds; what the queue borrowed goes back once another destination [waits for it](runtime-stages.md#queues-are-the-memory-budget) |
| the destination looked and refused | the `Refused` answer: the destination's over the group's | under block, the refused records are kept and sent again, at most a minute apart, until the destination takes them or another needs the memory they hold, and a capture at the destination is shown them, and a capture of the source is shown the source records they were made from, once, each with why; under deliver, the records wait until every target's queue has room, and the commit waits for every target; under drop, nothing buffers |
| no route placed the record | the `Unmatched` answer: the group's for a record no route took, the route's over the group's for one no delivery rule of its route took | as the answer says; a record no route took runs no pipeline and goes with its source's record type, and one its rules declined goes as its pipeline left it |
| the pipeline marked a record | the answer to each of its kinds: the route's over the group's | under block, the batch in hand is kept until the config changes; otherwise nothing buffers, and the record leaves on this tick |
| the code panicked on a batch | the group's `Unprocessable` answer takes the batch: the same records meet the same code again, so a second attempt has nothing to find out | as the answer says |
| a batch's own materialization exceeds the memory budget | the runtime: split the route's range and re-run, down to one record | only a record too large on its own meets the `Unprocessable` answer |
| a delivery unit exceeds what its destination could ever hold | the runtime: hand it over in parts that fit, down to one record | only a record too large on its own meets the `Unprocessable` answer; a refused record too large alone for its DLQ is lost, logged and counted |

## Kinds and categories

An exception is anything that loses or repairs a value, or a record no pipeline
answers for. Each has a kind, and each kind belongs to one category:

- **parse**, **math** and **limits**: the exception lost or repaired a value,
  as its kind says.
- **encoding**: the exception repaired its value and kept it. Invalid UTF-8
  was replaced, or an encoding was guessed.
- **delivery**: the kinds no pipeline answers on its own record:
  - `Unmatched`, a record no route took or no delivery rule of its route took;
  - `Unprocessable`, a record no pipeline could finish, or one too large on its
    own for the memory budget or its destination;
  - `Refused`, a record a destination refused.

A `try` catches every category but encoding and delivery
([Language](language.md#the-statements)). An exception a `catch` took leaves
no mark and is not counted. Every other is counted, whatever its answer.

## The answers

Every kind is answered from one list:

| answer | what happens | what releases it |
|---|---|---|
| ignore | the record goes on as it is | nothing is held |
| tag | the record goes on with its tag field set, and the delivery rules place it like any other record | nothing is held |
| drop | the record is counted under its own name | nothing is held |
| deliver | the record goes to each destination named, instead of where it was going, in the format that destination writes | the commit waits for every destination named |
| block | the batch in hand is kept, nothing past it commits, and the source blocks and says why | a new config, or for `Refused`, the destination taking the records |

A record takes the strongest answer of its uncaught kinds: block, then deliver,
then drop, then tag, then ignore. A record with several deliver answers goes to
each destination they name, once. A batch runs every record to the end.

An answer that needs what its kind does not have is an error at save, naming
what is missing:

| kind | ignore | tag | drop | block | deliver |
|---|---|---|---|---|---|
| every other category | ✓ | ✓ | ✓ | ✓ | ✓ |
| `Unmatched` | no route | no route | ✓ | ✓ | ✓ |
| `Unprocessable` | no record | no record | ✓ | ✓ | ✓ |
| `Refused` | no destination | no destination | ✓ | ✓ | ✓ |

## Who answers

A group's `exceptions` setting answers each category, and each kind it names.
A kind beats its category. A group that names neither:

- ignores encoding;
- blocks delivery;
- tags every other category.

Losing data is something an operator chooses.

A route's setting lays over the group's, so its answer for a category replaces
the group's for every kind in it. Of the delivery kinds a route answers only
`Unmatched`, for the records its delivery rules decline: `Unprocessable` never
reaches one, and `Refused` is the destination's.

A destination's answer for `Refused` lays over the group's.

A pipeline has no setting of its own, so a call inlines another pipeline's
steps and nothing else.

## The tag

A record marked by its pipeline with an exception not ignored gets the tag
field, whatever its answer. The delivery kinds set no tag. Under drop and
block the record is not sent, so the tag reaches a destination only on a
tagged or delivered record.

The tag says where the record failed and why:

- the route, by its id and its name;
- the pipeline;
- each of its exceptions not ignored, in the order they happened, with the
  step that raised it, its kind and its message. One raised reading the record
  names no step.

The field is `smeltr.exception` unless the group names another, and a route
may name its own. Its shape is fixed, so a destination's schema types each of
its fields. It is written over whatever that record holds there, a field the
pipeline binds or a scalar on its path included.

A tagged record is placed like any other: nothing but delivery rules decides
where it goes. A rule reads the record as it will be sent: the tag field is
the tag on a tagged record, and on any other whatever the record holds there.

## The format a delivered record goes in

Only a destination names a format. Among the formats are the record, one
field's text, and one field's bytes, by default `__source.bytes`, the payload
as the source read it.

- **The record** is the pipeline's output. Where no pipeline finished the
  record, it is the record object as its source handed it: `{"_raw": ...}`
  holding its payload's decoded text, `{}` where its source's `encoding` is
  `none`, or a typed record's fields.
- **A field's text.** A record without the field a text destination writes is
  refused there.
- **A field's bytes** go once per payload, however many records it became.
  When refused records go to a DLQ in parts, the field's bytes go once in each
  part. A source that does not declare the field a bytes destination writes
  cannot reach it: loading refuses the config.

A record keeps the form each destination down its chain of refusals writes,
so a refused record reaches a DLQ in that DLQ's own format.

## Refused or unreachable

The line between the first two things that go wrong is whether the failure
clears without anyone acting.

- **Unreachable** is transient and waited for.
- **Refused** is refused identically until someone changes the record, the
  destination or its setup, so retrying it in a loop wedges the partition.

Only the operator knows whether the record or the destination is wrong, so
refusal is answered rather than decided by a predicate. An answer that says
neither is transient: a wrong "refused" can lose a record, a wrong "transient"
costs a visible stall.

A connector draws that line with one question: would the same request, sent
again unchanged, succeed once time has passed?

- Yes is unreachable: a destination that is down or failing for now, and
  throttling.
- No is refused: a failed credential or sign-in, an address or setting the
  destination says is wrong, a malformed record, a mapping conflict and a
  record over the destination's own limit.

A refusal of a whole request refuses every record in it. A destination that
acknowledges a batch at once reports each refused record beside that
acknowledgment, never as the batch's failure: a failed batch commits nothing,
so one bad record would hold the stream.

A refused record delivered elsewhere goes once to each destination its answer
names, and the commit waits for every one of them. A destination that also
refuses it answers with its own `Refused` answer, so refusals chain. A chain
that leads back to where it started is an error at save, since a record
refused along it would go round forever.

## Releasing a block

A block corresponds to a destination, never a source: a source's own commit
refused across a rebalance is dropped.

Releasing a block is a separate obligation, since a blocked source cannot
deliver its way back to health. What releases it depends on what blocked:

| what blocked | what releases it |
|---|---|
| unmatched records | a new config: the same records meet the same routes and delivery rules. When no route takes a record, that is decided before any pipeline runs |
| failed or unprocessable records | a new config: the same records fail the same way |
| refused records | the destination taking them. The fix for a refusal is usually the destination's own, and nothing tells the worker it is done, so the refused records are sent again until they are delivered |
| records it cannot deliver anywhere, with none refused or held | the destination taking records again |

A blocked source reports which of these holds it, so its warning says what
will release it. A block that kept nothing releases on an empty poll, once
nothing is outstanding.

## What is counted

Each of these is counted under its own name, because each is a number that
must not round into "sent":

- a record that matched no route;
- a record its pipeline failed and dropped;
- a record no pipeline could process, where it was dropped or was too large
  for the memory budget;
- a record whose pipeline ran and whose every delivery rule then declined it;
- a record dropped after a destination refused it.

## Seams

The [runtime stages](runtime-stages.md) carry the exceptions and the
answers. The [config plane](config-plane.md) names at save an answer its
kind cannot take, a format a destination does not offer, a deliver answer
naming no destination, and a chain of refusals that leads back to where it
started. Every disposition is a counter in the
[observability](observability.md) registry.
