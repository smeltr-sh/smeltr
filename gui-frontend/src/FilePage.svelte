<!--
  One file's raw text, by its full path in the repository. The way into a file that does not
  load: no section editor can open it, since none of them can read it. A save is a write like
  any other, on the branch and against the commit it was read at.
-->
<script lang="ts">
  import { Load } from './load.svelte';
  import { getConfigFile, putConfigFile } from './api';
  import JsonEditPage from './JsonEditPage.svelte';
  import SectionShell from './SectionShell.svelte';
  import { canEdit } from './access';
  import { scopeOf } from './objectChanges';

  let { path, back }: { path: string; back: string } = $props();

  let text = $state('');
  const pageLoad = new Load();
  // The commit the text was read at, where the leader says; otherwise the save goes against the
  // base the rest of the editor holds.
  let readAt: string | undefined;

  async function load(of: string) {
    await pageLoad.run(async () => {
      const res = await getConfigFile(of);
      if (!res.ok) return false;
      text = res.text;
      readAt = res.commit;
    });
  }

  $effect(() => {
    void load(path);
  });

  async function save(draft: string) {
    const res = await putConfigFile(path, draft, readAt);
    // The leader's refusal is the error bar's to say.
    if (!res.ok) return { ok: false, errors: '' };
    readAt = res.commit;
    return { ok: true, errors: '' };
  }
</script>

{#if pageLoad.loading}
  <SectionShell><p class="dim">Loading…</p></SectionShell>
{:else if pageLoad.loadFailed}
  <SectionShell />
{:else}
  <!-- A file belongs to the area its path is under, whichever scope the chip is on. -->
  <JsonEditPage
    title={path}
    initialText={text}
    backHash={back}
    onSave={save}
    readOnly={!canEdit(scopeOf(path))}
  />
{/if}
