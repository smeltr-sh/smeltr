<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import RequestType from '#lib/components/RequestType.svelte';
  import { opening, typesWithKinds } from '#lib/api-reference.ts';
  import { afterNavigate, goto } from '$app/navigation';

  let { data } = $props();
  const sections = $derived(Object.keys(data.types).map((name) => ({ id: name, title: name })));
  afterNavigate(() => {
    if (data.release) return;
    const release = opening(location.hash.slice(1), data.choices[0], data.newest);
    return goto(`/docs/api/${release}/types${location.hash}`, { replace: true });
  });
</script>

<GuideLayout
  title="API types"
  description="The JSON objects that Smeltr operator API requests hold, with the type of each field."
  {sections}
  indexed={!data.release}
>
  <h1>API types</h1>
  <p>
    Request bodies in the <a href={`/docs/api/${data.release ? data.release + '/' : ''}routes`}
      >API reference</a
    >
    use these types. <code>?</code> marks an optional field. <code>[name]</code> stands for a field name,
    such as a secret name. If a type lists several objects, send one of them.
  </p>
  {#each typesWithKinds(data.types) as { name, text, kinds } (name)}
    <h2 id={name}>{name}</h2>
    {#if kinds.length}
      <p>
        Send one of these kinds:
        {#each kinds as { kind, id }, i (id)}{i ? ', ' : ''}<a href={'#' + id}
            ><code>{kind}</code></a
          >{/each}.
      </p>
      {#each kinds as { kind, id, text } (id)}
        <h3 {id}>{name}: {kind}</h3>
        <RequestType {text} types={data.types} release={data.release} />
      {/each}
    {:else}
      <RequestType {text} types={data.types} release={data.release} />
    {/if}
  {/each}
</GuideLayout>
