<!-- Opens the docs panel at `path`, the docs of what it stands beside. A link rather than a button, so it works in a
     locked form, whose controls are disabled. -->
<script lang="ts">
  import { follow, SITE } from './docs.svelte';

  let { path }: { path: string } = $props();
</script>

<a
  class="link"
  href="{SITE}{path}"
  onclick={(e) => {
    e.stopPropagation();
    follow(e);
  }}>Docs</a
>

<style>
  a {
    font-family: var(--font-body);
    font-size: var(--text-note);
    font-weight: 400;
    letter-spacing: normal;
    text-transform: none;
  }
</style>
