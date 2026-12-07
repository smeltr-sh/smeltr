<script lang="ts">
  // A page of one editor, for `sectionEditor.svelte.test.ts`: the editor's `$effect` and `onDestroy` run only inside a component.
  import { SectionEditor } from './sectionEditor.svelte';

  let {
    onLoaded,
    made,
  }: { onLoaded: () => Promise<void>; made: (editor: SectionEditor<string[]>) => void } = $props();

  let routes = $state<string[]>([]);
  // svelte-ignore state_referenced_locally
  made(
    new SectionEditor<string[]>('routes', {
      get: () => routes,
      set: (value) => (routes = value),
      pick: () => ['a'],
      put: async () => ({ ok: true, errors: [] }),
      onLoaded,
    }),
  );
</script>
