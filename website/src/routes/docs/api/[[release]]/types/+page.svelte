<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import RequestType from '#lib/components/RequestType.svelte';
  import { unreleased } from '#lib/api-reference.ts';
  import { afterNavigate, goto } from '$app/navigation';

  let { data } = $props();
  const sections = $derived(Object.keys(data.types).map((name) => ({ id: name, title: name })));
  afterNavigate(() => {
    if (data.release) return;
    const known = location.hash.slice(1) in data.newest.types;
    return goto(`/docs/api/${known ? data.choices[0] : unreleased}/types${location.hash}`, {
      replace: true,
    });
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
    such as a secret's. If a type lists several objects, send one of them.
  </p>
  {#each Object.entries(data.types) as [name, text] (name)}
    <h2 id={name}>{name}</h2>
    <RequestType {text} types={data.types} release={data.release} />
  {/each}
</GuideLayout>
