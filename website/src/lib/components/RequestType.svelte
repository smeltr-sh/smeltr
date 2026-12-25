<script lang="ts">
  // A request's body, or a type it names, with a link from each type to where the API types page describes it.
  let { text, types, release }: { text: string; types: object; release?: string } = $props();
  const parts = $derived(
    text.split(/("[^"]*"|\w+)/).map((part) => ({ part, named: Object.hasOwn(types, part) })),
  );
  const page = $derived(`/docs/api/${release ? release + '/' : ''}types#`);
</script>

<pre class="type"><code
    >{#each parts as { part, named }, i (i)}{#if named}<a href={page + part}>{part}</a
        >{:else}{part}{/if}{/each}</code
  ></pre>
