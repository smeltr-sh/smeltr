<!--
  The page of one or more files of the bundle (`SectionEditor`). It draws the title and tabs, and what stops the page
  from being edited or saved: a file that does not read, an edit of a file that has since changed, or a save refused
  because the branch moved. Its rows are its children. Under them it draws the dialog that moves a row to another area,
  and the bar that saves every file.
-->
<script lang="ts" generics="T">
  import type { ComponentProps, Snippet } from 'svelte';
  import HeldEdit from './HeldEdit.svelte';
  import JsonEditPage from './JsonEditPage.svelte';
  import MoveDialog, { type MoveTarget } from './MoveDialog.svelte';
  import PageHeader from './PageHeader.svelte';
  import SaveBar from './SaveBar.svelte';
  import SaveConflictPanel from './SaveConflict.svelte';
  import SecondaryTabs from './SecondaryTabs.svelte';
  import SectionShell from './SectionShell.svelte';
  import UnreadableFiles from './UnreadableFiles.svelte';
  import type { Area } from './areas';
  import type { SectionItem } from './nav';
  import type { SectionEditor, SectionEditors } from './sectionEditor.svelte';

  let {
    title,
    help,
    tabs,
    hash,
    editor,
    json,
    moving = $bindable(),
    areas = $bindable(),
    dirty = editor.isDirty,
    refusals,
    load = () => editor.load(),
    save = () => editor.save(),
    children,
  }: {
    title: string;
    help?: Snippet;
    tabs?: { label: string; links: SectionItem[] };
    /** The hash of this page, which its tab links to. Its JSON page goes back to it unless `json` names another. */
    hash: string;
    editor: SectionEditor<T> | SectionEditors;
    /** The file as its JSON page shows it, while that page is the one shown. */
    json?:
      | false
      | {
          title?: string;
          back?: string;
          value: unknown;
          save: ComponentProps<typeof JsonEditPage>['onSave'];
        };
    moving: MoveTarget | null;
    areas: Area[];
    /** Whether there is anything to save, where the page has edits the editor does not know of. */
    dirty?: boolean;
    refusals?: string[];
    load?: () => Promise<void>;
    save?: () => Promise<boolean>;
    children: Snippet;
  } = $props();
</script>

{#if json && !editor.loading && !editor.loadFailed}
  <JsonEditPage
    title="Edit JSON — {json.title ?? title}"
    initialText={JSON.stringify(json.value, null, 2)}
    backHash={json.back ?? hash}
    onSave={json.save}
  />
{:else}
  <SectionShell>
    {#if editor.loading}
      <p class="dim">Loading…</p>
    {:else if !editor.loadFailed}
      <PageHeader {title} {help} />
      {#if tabs}<SecondaryTabs tabs={tabs.links} active={hash} ariaLabel={tabs.label} />{/if}
      <UnreadableFiles problems={editor.all[0].bundleProblems} onchanged={load} />
      {#each editor.all as file (file.what)}
        {#if file.moved}
          <HeldEdit
            what={file.what}
            rows={file.moved.rows}
            onrestore={() => file.restoreHeld()}
            ondiscard={() => file.dropHeld()}
          />
        {/if}
      {/each}
      {#if editor.conflict}
        <SaveConflictPanel
          conflict={editor.conflict}
          onRetry={() => {
            // The commit this page read is on the branch being left.
            editor.readAtCommit = null;
            return save();
          }}
        />
      {/if}
      {@render children()}
      <MoveDialog
        bind:moving
        bind:areas
        {dirty}
        readAt={editor.readAtCommit}
        onmoved={() => void load()}
      />
      <SaveBar
        {dirty}
        saving={editor.saving}
        {refusals}
        onsave={() => void save()}
        ondiscard={() => editor.discard()}
      />
    {/if}
  </SectionShell>
{/if}
