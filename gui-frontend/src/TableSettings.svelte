<!--
  The table settings that open a table destination's Advanced section: how a
  created table is partitioned, how a table is sorted, what the destination writes of an object's
  other keys, whether it creates a missing table, whether it adds the
  record's new fields to the table as columns, whether it maintains the
  table after each commit, and while it does, the size of a sorted file cluster.
  Each switch is on by default, except maintain table, whose default
  depends on the destination. The config names a switch only when it differs
  from its default.
  Mutates `value` in place.
-->
<script lang="ts" module>
  import type { OtherKeys, TableChanges } from './api';
  import type { ByteCount } from './bytes';

  type TableShape = TableChanges &
    OtherKeys & { partitionBy?: string[]; sortOrder?: string[]; maxObjectBytes?: ByteCount };

  /** Returns whether a table setting differs from its default, for the Advanced header's marker. */
  export function tableModified(d: TableShape): boolean {
    return (
      (d.partitionBy?.length ?? 0) > 0 ||
      (d.sortOrder?.length ?? 0) > 0 ||
      d.otherKeys !== undefined ||
      d.otherKeysColumn !== undefined ||
      d.autoCreate === false ||
      d.evolveSchema === false ||
      d.maintainTable !== undefined ||
      d.sortedFileClusterBytes !== undefined
    );
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import Nested from './Nested.svelte';
  import OtherKeysField from './OtherKeysField.svelte';
  import Toggle from './Toggle.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import { LIMITS } from './api';
  import { byteCount } from './bytes';

  let {
    value: d,
    inS3Tables,
    children,
  }: {
    value: TableShape;
    /** Whether an Iceberg table looks like one in S3 Tables, so maintain table is off by default.
     * Unset for Delta. */
    inS3Tables?: boolean;
    /** The destination's own partition by field. */
    children: Snippet;
  } = $props();

  let maintained = $derived(d.maintainTable ?? !inS3Tables);
  /** The first column to sort by that also partitions, by its own value, each table the destination
   * creates. An Iceberg term with a transform, such as `day(ts)`, matches no column name. */
  let partitionColumn = $derived(
    d.autoCreate !== false && d.sortOrder?.find((column) => d.partitionBy?.includes(column)),
  );
  let sortWarning = $derived.by(() => {
    if (partitionColumn)
      return `Sort by \`${partitionColumn}\` only if this destination also writes to a table that is not partitioned by it. The tables that Smeltr creates for this destination are partitioned by \`${partitionColumn}\`. Every row in a partition has the same value for it, so sorting by it does not help a query engine skip files.`;
    if ((d.sortOrder?.length ?? 0) > 2)
      return 'Keep only the columns that most of your queries filter on. Each column you add makes queries that filter on the other columns read more files.';
    return null;
  });
</script>

{@render children()}
<Field optional field="sortOrder" label="sort order" group warning={sortWarning}>
  {#snippet help()}
    List the columns that most of your queries filter on, two at most if you can. If one is a time,
    put it first. With one column, Smeltr sorts the table by it. With two or more, it groups rows so
    that a query that filters on any one of them can skip files. A pipeline that sets <code
      >__destination.sortOrder</code
    >
    uses its own columns instead. Smeltr sets this order when it creates a table. If evolve schema is
    on, it also sets it on a Delta table that has none, or on an Iceberg table that never had one.
    {#if inS3Tables === undefined}
      <ul>
        <li>
          Name only text, number and time columns. Sorting by a true/false or bytes column does not
          help a query engine skip files.
        </li>
        <li>
          If <strong>partition by</strong> is empty, check every other tool that writes to the table
          before you name a column here. Each must support Delta's <code>clustering</code> and
          <code>domainMetadata</code> writer features, because Smeltr creates a clustered table.
        </li>
      </ul>
    {/if}
  {/snippet}
  <TokenListInput
    bind:values={
      () => d.sortOrder ?? [], (columns) => (d.sortOrder = columns.length > 0 ? columns : undefined)
    }
    placeholder="host"
  />
</Field>
<OtherKeysField value={d} />
<Field optional field="autoCreate" label="auto-create">
  {#snippet help()}
    Creates the table from the route's record when the table does not exist. When off, the
    destination refuses to start until the table exists.
  {/snippet}
  <Toggle
    bind:checked={() => d.autoCreate !== false, (on) => (d.autoCreate = on ? undefined : false)}
    ariaLabel="auto-create"
  />
</Field>
<Field optional field="evolveSchema" label="evolve schema">
  {#snippet help()}
    Adds a column to the table for each field of the record that the table lacks. It also sets the
    sort order on a Delta table that has none, or on an Iceberg table that never had one. For
    Iceberg, it also adds the bloom filters that your pipelines name. A column without a comment
    gets its field's description from the schemas your pipelines produce. When off, no table gets
    column comments, an existing table gets no new columns, bloom filters or sort order, and the
    destination refuses to start while the record has a field the table lacks.
  {/snippet}
  <Toggle
    bind:checked={() => d.evolveSchema !== false, (on) => (d.evolveSchema = on ? undefined : false)}
    ariaLabel="evolve schema"
  />
</Field>
<Field optional field="maintainTable" label="maintain table">
  {#snippet help()}
    Turn this off if another tool maintains the table. Smeltr assigns one worker in the group to
    maintain each table.
    {#if inS3Tables !== undefined}
      This setting is off by default for
      <a
        class="link"
        href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-maintenance-overview.html"
        target="_blank"
        rel="noreferrer">Amazon S3 Tables, which manages its own maintenance</a
      >.
    {/if}
    <ul>
      <li>
        Iceberg: expires old snapshots every hour, according to the table's retention settings.
      </li>
      <li>Delta: deletes old log entries every hour.</li>
      <li>
        Both: compacts small files every hour, and removes files the table no longer uses once a
        day.
      </li>
    </ul>
  {/snippet}
  <Toggle
    bind:checked={
      () => maintained,
      (on) => {
        d.maintainTable = on === !inS3Tables ? undefined : on;
        if (!on) delete d.sortedFileClusterBytes;
      }
    }
    ariaLabel="maintain table"
  />
</Field>
{#if maintained}
  <Nested>
    <Field optional field="sortedFileClusterBytes" label="sorted file cluster size">
      {#snippet help()}
        Raise this so that queries that filter on a table's sort columns can skip more files. Lower
        it so that each run of table maintenance rewrites less data. The default is 100 GiB. A
        sorted file cluster is the files that Smeltr writes when it merges sorted files, with their
        rows in order from one file to the next. Smeltr merges a cluster again as data arrives,
        until it reaches 75% of this size. A value below the table's target file size counts as the
        target file size. This has no effect on a table without a sort order.
      {/snippet}
      <LimitedInput
        bytes
        value={d.sortedFileClusterBytes}
        limit={{ min: byteCount(d.maxObjectBytes, LIMITS.maxObjectBytes.default) }}
        onchange={(n) => (d.sortedFileClusterBytes = n)}
      />
    </Field>
  </Nested>
{/if}
