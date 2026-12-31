<script lang="ts">
  // A page whose editors `make` makes: an editor's `$effect` and `onDestroy` run only inside a component.
  let { make }: { make: () => void } = $props();
  // svelte-ignore state_referenced_locally
  make();
</script>
