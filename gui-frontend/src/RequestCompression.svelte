<!--
  How a destination that POSTs requests compresses each body: none or gzip,
  and gzip's level. Mutates `value` in place.
-->
<script lang="ts" module>
  import type { HttpCompression } from './api';

  /** The settings the fields hold. */
  export type RequestCompression = { compression?: HttpCompression; compressionLevel?: number };
</script>

<script lang="ts">
  import CompressionLevel from './CompressionLevel.svelte';
  import Field from './Field.svelte';
  import { setCompression } from './destinations';

  let { value }: { value: RequestCompression } = $props();
</script>

<Field field="compression" label="compression">
  {#snippet help()}
    How each request body is compressed. gzip is recommended if the service accepts
    <code>Content-Encoding: gzip</code>.
  {/snippet}
  <select
    value={value.compression ?? 'none'}
    onchange={(e) => setCompression(value, e.currentTarget.value as HttpCompression)}
  >
    <option value="none">none</option>
    <option value="gzip">gzip</option>
  </select>
</Field>
<CompressionLevel {value} codec={value.compression ?? 'none'} />
