<!--
  The type of key the leader makes for a certificate or an authority. One field for every place the leader makes a
  key, so each offers the same names in the same order. `offered` narrows the list where a party outside smeltr
  takes only some of them.
-->
<script module lang="ts">
  import type { KeyType } from './api/secrets';
  export const KEY_TYPES: { value: KeyType; label: string }[] = [
    { value: 'p384', label: 'ECDSA P-384' },
    { value: 'p256', label: 'ECDSA P-256' },
    { value: 'rsa3072', label: 'RSA 3072' },
    { value: 'mldsa87', label: 'ML-DSA-87' },
  ];
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';

  let {
    value = $bindable(),
    offered = KEY_TYPES.map((k) => k.value),
    help,
  }: { value: KeyType; offered?: KeyType[]; help?: Snippet | string } = $props();
</script>

<Field label="Key type" {help}>
  <select bind:value>
    {#each KEY_TYPES.filter((k) => offered.includes(k.value)) as k (k.value)}
      <option value={k.value}>{k.label}</option>
    {/each}
  </select>
</Field>
