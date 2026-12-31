<!--
  How a destination that POSTs requests compresses each body: none or gzip,
  and gzip's level. Mutates `value` in place; at its type's default it leaves
  `compression` unset, and a change of codec drops the level.
-->
<script lang="ts" module>
  import type { DestinationDto, HttpCompression } from './api/types';

  /** The settings the fields hold. */
  export type RequestCompression = Extract<
    DestinationDto,
    { type: 'http' | 'otlp' | 'elasticsearch' | 'splunkHec' }
  >;

  /** What an absent `compression` is. A generic HTTP service may not take gzip. */
  const absent = (d: RequestCompression): HttpCompression => (d.type === 'http' ? 'none' : 'gzip');

  /** Whether either field differs from its default, for the Advanced header's marker. */
  export function compressionModified(d: RequestCompression): boolean {
    return (d.compression ?? absent(d)) !== absent(d) || d.compressionLevel !== undefined;
  }
</script>

<script lang="ts">
  import CompressionLevel from './CompressionLevel.svelte';
  import Field from './Field.svelte';

  let { value }: { value: RequestCompression } = $props();
  const compression = $derived(value.compression ?? absent(value));
</script>

<Field field="compression" label="compression">
  {#snippet help()}
    How each request body is compressed. gzip is recommended if the service accepts
    <code>Content-Encoding: gzip</code>.
  {/snippet}
  <select
    value={compression}
    onchange={(e) => {
      const v = e.currentTarget.value as HttpCompression;
      if (v === absent(value)) delete value.compression;
      else value.compression = v;
      delete value.compressionLevel;
    }}
  >
    <option value="none">none</option>
    <option value="gzip">gzip</option>
  </select>
</Field>
<CompressionLevel {value} codec={compression} />
