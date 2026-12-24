<!--
  Fields named in a sentence, "a, b and c": the first few, and a button for the rest.
-->
<script lang="ts">
  import ShowAll from './ShowAll.svelte';
  import { NAMED_FIRST } from './schemas';

  let { fields }: { fields: string[] } = $props();

  let all = $state(false);
  let named = $derived(all ? fields : fields.slice(0, NAMED_FIRST));
</script>

{#each named as f, i (f)}{#if i > 0}{i === fields.length - 1 ? ' and ' : ', '}{/if}<code>{f}</code
  >{/each}{#if named.length < fields.length}{' '}and
  <ShowAll more={fields.length - named.length} onshowall={() => (all = true)} />{/if}

<style>
  code {
    font-family: var(--mono);
    font-size: 0.92em;
  }
</style>
