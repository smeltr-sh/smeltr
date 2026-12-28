# Normal detection

A system of the [design document](../smeltr-design.md).

The leader learns how many records each source normally reads, and each watched
sender of a source, from what workers report. It raises a
[warning](control-plane.md#warnings) when a source or sender reads fewer records
than its normal, and when a source has gone without a record for longer than it
normally does.

```mermaid
flowchart LR
  P[what it read on recent days of its kind] --> U[its usual window and range, at each of four widths]
  N[what it reads now] --> J{"below its range, as many readings<br/>in a row as its preset requires?"}
  U --> J
  Q[its longest quiet spell of the past year] --> G{"gone without a record<br/>for longer?"}
  N --> G
  J -- yes --> W[warning]
  G -- yes --> W
```

## A source's normal

A source reading fewer records than it normally does warns, and one reading
more raises info. Its records are judged at four widths, the last 5 minutes, 30
minutes, 6 hours and 24 hours, and at a fifth, the gap. At each of the four,
the usual window is the same window near the same time of day on recent days of
the source's kind; a source whose weekdays do not differ has one kind. A time
of day with too few such days has no usual window and is not judged there. The
range is the usual window scaled by how far that width's learned windows
strayed from theirs, and widened by the source's preset.

A width judges a source only where its usual window holds enough records, so a
busy source is judged at every width and a sparse one at the long ones.

The gap judges every source that has been watched long enough and has had a
quiet spell, whatever its widths do: how long the source has gone without a
record, against the longest quiet spell it made in the past year, lengthened
while it has been watched less than a year, with a margin above it so a longer
spell can still be learned. A source too sparse for any width is judged by the
gap alone. A source warns once some width reads below its range for as many
readings in a row as its preset requires, or once its silence passes that
limit, and the warning holds until some width judges the source and none reads
it below its range, or, where only the gap judges it, until the first record
after it began that ends a quiet spell the gap read below. Records above normal
are judged at 30 minutes alone.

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
and then the readings in a row its preset waits for, have passed since it
ended: a warning that rises in that time leaves the window unlearned. So a drop
that takes its width to show is judged against the normal before it, and is not
taught to that normal while it unfolds. Days not learned are passed over, not
counted, so a lasting drop is still judged against the days before it. It keeps
warning until the source reads inside its range again or an editor says
otherwise.

A window with more records is learned, so more records become the new normal. A
source with too little history has no normal yet.

A source that is held, unreachable or on a silent worker is not judged, because
a warning that names the cause is already up. After that warning ends, the
source is not judged at a width while that width's window still contains the
stop and the catch-up after it.

The leader keeps for a year when each warning about a source was up and why it
began: the width whose records fell below its range, with the records and range
then, or how long the source had gone without a record. So the warning's end is
known across a restart, and the gap learns a year of quiet spells less those
that warned. The Status page ranks sources by how far each is from the same
normal.

An editor in a source's worker group may do any of three things about that
source. Normal and Outage mark what a below-normal warning was. Outage marks a
real outage: the warning turns into info until it ends, stays on the Issues
page for everyone, and is not learned. Normal marks it normal: the warning
turns into info and is learned whole. A warning nobody marked stays a warning,
and is not learned. Reset history forgets what the source read before now, so
it has no normal until it has a week of records again.

The source's History tab on the Map charts its records against its range. It
lists the source's warnings of the past year, including the active warning, and
its longest quiet spells. It says when a new source is not yet judged, when
every day of its week is judged alike, and how long the source may go without a
record before it warns. Each warning says why it began and opens on the records
around it: at the width whose records fell below its range, or, for a warning a
quiet spell raised, as the History chart draws them. Pointing at a warning a
width raised, on the chart, draws that width's records and range over the chart.

The warning that is up can be marked from its row on the Issues page too. A
mark names a warning by when it began, so every page marks the same warning. A
window that contains records of a warning marked Normal is learned without
waiting a width. So marking the warning that is up Normal teaches the level the
source reads now, and the warning ends once that normal is learned, within the
hour. The leader keeps each mark, with who made it.

## A sender's normal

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
judged only where its field was counted, so a field that a pipeline change
takes out leaves its senders unjudged rather than all below, and so does a
bucket the leader lost to a restart. It raises no warning while its source warns
that its records are below normal or that it is blocked, refused, waiting or
unreachable, nor on the reading its source crosses: one drop raises one warning,
the source's. The Senders tab still shows the sender's rate against its range
then, and marks it if it is below, so it shows which senders the drop came from.
Workers count no field while a source delivers nothing, so while the source is
below normal or stopped, any bucket with no rows counts as 0 for each of its
senders, if the source's own range for that bucket starts above 0. A source that
reads a file an hour has no such range between two files, so its senders are not
judged there.

Senders of one source that cross on one reading raise one warning that names
them, and a sender that crosses later raises another. The warning says which of
its senders are back within their range, and ends once all of them are.

An editor in the source's worker group marks a sender's warning Normal or
Outage as they do a source's, and a Senders below normal warning is info once
each sender that is still below normal is marked. The senders of a source learn
from the time a source warning marked Normal was up, as the source does.

An editor also stops watching a field, or adds one the pick cannot offer, such
as a number or a nested path. New fields are watched until an editor turns off
Watch new fields; while it is off, a field that comes later is counted but
watched only once an editor checks it.

The source's Senders tab on the Map lists its fields, what was read for each,
and each watched sender's recent status against its range and warning count over
the last 30 days. Each sender opens on its own chart and its warnings of the
past year, as the History tab shows a source. A field first counted since the
day's pick is listed the same day, as learning.

## Seams

[Observability](observability.md)'s streams carry what workers count of each
sender. The [control plane](control-plane.md#warnings) raises the warning when a source
or sender reads below normal.
