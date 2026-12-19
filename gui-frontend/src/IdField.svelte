<!--
  An object's id, renamed once the edit is done (`change`) rather than on each key, for a list that keys an object's
  row by its id. A blank or taken id is never used: the field says why.
-->
<script lang="ts">
  import Field from './Field.svelte';
  import { idProblem } from './ids';

  let { id, taken, onrename }: { id: string; taken: string[]; onrename: (to: string) => void } =
    $props();

  let text = $derived(id);
  let problem = $derived(text === id ? null : idProblem(text, taken));
</script>

<Field required field="id" label="id" error={problem}>
  <input
    type="text"
    class="mono"
    bind:value={text}
    onchange={() => {
      if (text !== id && !problem) onrename(text);
    }}
  />
</Field>
