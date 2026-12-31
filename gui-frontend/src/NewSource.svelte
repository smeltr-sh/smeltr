<!--
  Adding a source (`NewObject`), its kind asked first, with a source's fields.
-->
<script lang="ts">
  import NewObject from './NewObject.svelte';
  import SourceFields from './SourceFields.svelte';
  import { SOURCE_KINDS } from './sourceKinds';
  import { SOURCE_TYPES, blankSource, isSql, isTable, typeLabel, typeOf } from './sources';
  import type { SourceDto } from './api/types';
  import type { KafkaFacts } from './api/leader';

  let {
    open,
    unavailable,
    kafka,
    readAt,
    onsaved,
    from,
    onadd,
    oncancel,
  }: {
    /** Kept mounted and closed rather than removed, so the dialog closes and focus goes back to what opened it. */
    open: boolean;
    /** Every id the new one may not take. */
    unavailable: string[];
    kafka: KafkaFacts;
    /** The commit the caller read, for what `SourceFields` saves on its own. */
    readAt: string | null;
    onsaved?: (commit: string) => void;
    /** A source to copy (`NewObject`). */
    from?: SourceDto;
    /** Takes the source. The dialog stays open until its owner closes it. */
    onadd: (source: SourceDto) => void | Promise<void>;
    oncancel: () => void;
  } = $props();

  /** A database source with no columns has no record: Run finds them. */
  const ready = (draft: SourceDto) =>
    !((isSql(draft) || isTable(draft)) && draft.fields.length === 0);
</script>

<NewObject
  {open}
  noun="source"
  {unavailable}
  types={SOURCE_TYPES}
  kinds={SOURCE_KINDS}
  blank={blankSource}
  {typeLabel}
  {typeOf}
  {ready}
  {from}
  {onadd}
  {oncancel}
>
  {#snippet fields(draft)}
    <SourceFields source={draft} {kafka} {readAt} {onsaved} />
  {/snippet}
</NewObject>
