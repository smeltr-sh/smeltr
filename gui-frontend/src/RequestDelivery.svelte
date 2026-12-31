<!--
  The delivery fields a request destination's Advanced section holds: how many
  requests start in flight, how large one grows and how long a batch may take. Each form gives its own words for the size.
  Mutates `value` in place.
-->
<script lang="ts" module>
  import { byteCount } from './bytes';
  import { LIMITS } from './api/types';
  import type { ByteCount } from './bytes';

  /** The settings the fields hold, as every request destination names them; a size is `maxRequestBytes` or
   * Elasticsearch's `maxBulkBytes`. */
  export type RequestDelivery = {
    inFlight?: number;
    maxRequestBytes?: ByteCount;
    maxBulkBytes?: ByteCount;
    stallAfterSecs?: number;
  };

  export type SizeKey = 'maxRequestBytes' | 'maxBulkBytes';

  /** Whether any field differs from its default, for the Advanced header's marker; `sizeDefault` is the
   * destination's own default for `size`. */
  export function requestDeliveryModified(
    d: RequestDelivery,
    size: SizeKey,
    sizeDefault: number,
  ): boolean {
    return (
      (d.inFlight ?? LIMITS.inFlight.default) !== LIMITS.inFlight.default ||
      (sizeDefault > 0 && byteCount(d[size], sizeDefault) !== sizeDefault) ||
      (d.stallAfterSecs ?? LIMITS.stallAfterSecs.default) !== LIMITS.stallAfterSecs.default
    );
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import LimitedInput from './LimitedInput.svelte';
  import Field from './Field.svelte';
  import { exactBytes } from './bytes';

  let {
    value: d,
    size = 'maxRequestBytes',
    sizeLabel = 'request size',
    sizeLimit,
    sizeHelp,
    requests = 'Requests',
    including = 'retries included',
  }: {
    value: RequestDelivery;
    size?: SizeKey;
    sizeLabel?: string;
    /** The size's least, most and default: a `LIMITS` entry. A destination that sends no requests has none. */
    sizeLimit?: { min: number; max: number; default: number };
    sizeHelp?: Snippet;
    /** What is in flight, as "Requests" or "Bulk requests". */
    requests?: string;
    /** What one batch's delivery time counts besides the request, as "retries included". */
    including?: string;
  } = $props();
</script>

<Field optional field="inFlight" label="starting concurrency">
  {#snippet help()}
    {requests} in flight at once when the destination starts, per worker; it adapts from there.
  {/snippet}
  <LimitedInput value={d.inFlight} limit={LIMITS.inFlight} onchange={(n) => (d.inFlight = n)} />
</Field>
{#if sizeLimit}
  <Field optional field={size} label={sizeLabel} help={sizeHelp}>
    <LimitedInput bytes value={d[size]} limit={sizeLimit} onchange={(n) => (d[size] = n)} />
  </Field>
{/if}
<Field optional field="stallAfterSecs" label="stall after (seconds)">
  {#snippet help()}
    How long one batch may take to deliver, {including}, before this destination counts as stalled.
  {/snippet}
  <LimitedInput
    value={d.stallAfterSecs}
    limit={LIMITS.stallAfterSecs}
    onchange={(n) => (d.stallAfterSecs = n)}
  />
</Field>
