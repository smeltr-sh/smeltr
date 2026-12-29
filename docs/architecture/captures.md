# Captures

A system of the [design document](../smeltr-design.md).

A capture is a bounded copy of the records that pass one source or destination,
or of what arrives at one receiver. A worker takes it on the leader's
invitation and reports it to the leader. Its owner previews a change over it,
and a capture saved is a sample.

```mermaid
sequenceDiagram
  participant P as person
  participant L as leader
  participant W as worker
  P->>L: opens a capture
  W->>L: heartbeat
  L-->>W: the captures it still wants from this worker
  W->>L: numbered reports of the records it caught
  P->>L: previews over it, or saves it as a sample
```

## What a capture takes

Only a worker ever opens a connection to a broker or cluster. On the leader's
invitation a worker taps a source's batches as transform takes them, or reads a
source without advancing it where the source supports that, or taps the records
its pipelines finish for a destination, into a bounded buffer.

Every capture takes a filter, read where it taps: the record as it arrived at a
source, the record as its pipeline finished it at a destination. A capture of
original records, or as sent, takes none.

A capture of a blocked source is shown what waits there, once, each record with
its reason: the records that blocked, those of the batches behind them, and up
to one batch of those the source keeps in memory. The capture is shown copies:
the source still delivers each record once the block clears. A capture of a
blocked Kafka or Event Hubs source leaves out what the source keeps. To read
those records, give the capture a start: it reads them from the broker.

A capture at a destination is shown the records it refused and still has, once,
each with its reason, whatever its filter. Instead of standard records, a
capture of original records shows the source records that produced the refused
ones.

A capture of a stream source starts where it asks, at the latest unless it
names another start; one that names another start reads the source itself on
every worker, a worker whose deployment already reads the source included.

A capture of an SFTP source that names no host key yet reads the key its server
offers, on one worker, and hangs up before signing in, so it is lent no
credential.

A capture of a receiver may take what arrives **as sent** in place of its
records: each read of a sender's connection, after TLS, and each datagram,
before the receiver frames any of it, with who sent it, how, and why it closed
a connection unread. It takes no filter, since there is no record yet to read.
A worker running the receiver taps it; one that is not listens on its address
itself, answers nothing, and is refused a port a receiver there holds.

A worker fills its buffer only while the leader still wants the capture from
it. A credential lent for a capture stays only while the capture is wanted from
that worker or the worker's answer to it is still owed.

What the leader holds for one capture has a fixed ceiling, however many workers
answer. Records a block holds fill it before any other, the rest fill it in the
order they arrive, and once the byte ceiling has cut a record the capture takes
no more, except records a block holds. A capture does not end on its total
before every worker that held such records when it opened has reported. A
worker holding them takes no other record for the capture, and reports nothing,
until it has shown them.

Once a capture is over at the leader, what the leader holds of it is final.
When saved, what it holds becomes a **sample**: a bundle file on the branch it
was saved to, which reaches `main` when that branch deploys
([config-plane.md](config-plane.md)).

If the leader lacks room for a report, it responds with a busy signal and the
worker resends it. While a capture fills, a worker reports the records it
caught since its last report. Its reports are numbered, and the leader takes
each number once, in whatever order it arrives: a report sent again adds
nothing, and a report that never arrives, arrives after the worker's last, or
comes from a worker that restarted and numbered again, leaves only its own
records out of the sample.

## Whose a capture is

A capture belongs to whoever opened it, and a person holds one at a time:
opening another drops the last, running or not. Its owner may preview over it
unsaved. To preview a source capture, the leader runs the transform on the
captured records in its own process and stops before sending to a destination.
A finished capture is held while it is read, and dropped once nobody has read
it for a while; no capture is held past a fixed time from its opening. What
every capture holds together has a ceiling, which counts a running capture at
the most it may grow to. A new capture drops the oldest until it fits.

## Seams

The [control plane](control-plane.md)'s heartbeat carries the invitation. The
[runtime stages](runtime-stages.md) tap a batch at both ends of transform. A
sample is a file of the [config plane](config-plane.md)'s bundle.
