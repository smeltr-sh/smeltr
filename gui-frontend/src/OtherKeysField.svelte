<!--
  What a destination that writes the route's record type writes of an object's other keys: the keys an object holds
  that no field declares.
-->
<script lang="ts">
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import type { OtherKeys } from './api';

  let { value }: { value: OtherKeys } = $props();
</script>

<Field field="otherKeys" label="other keys">
  {#snippet help()}
    Keys an object holds that no field declares.<br />
    <code>one column</code>: all of them in one object, written as JSON text, in the column named
    below.<br />
    <code>a column each</code>: a column for each key. The destination adds it when the key first
    arrives, unless it writes a table with <code>evolve schema</code> off: then it refuses the row.<br
    />
    <code>drop</code>: not written.
  {/snippet}
  <select
    value={value.otherKeys ?? 'column'}
    onchange={(e) => {
      const v = e.currentTarget.value;
      if (v === 'drop' || v === 'each') {
        value.otherKeys = v;
        delete value.otherKeysColumn;
      } else delete value.otherKeys;
    }}
  >
    <option value="column">one column</option>
    <option value="each">a column each</option>
    <option value="drop">drop</option>
  </select>
</Field>
{#if value.otherKeys === undefined || value.otherKeys === 'column'}
  <Nested>
    <Field optional field="otherKeysColumn" label="column name">
      <input
        type="text"
        value={value.otherKeysColumn ?? ''}
        oninput={(e) => {
          const v = e.currentTarget.value;
          if (v.trim() === '') delete value.otherKeysColumn;
          else value.otherKeysColumn = v;
        }}
        placeholder="rest"
      />
    </Field>
  </Nested>
{/if}

<style>
  code {
    font-family: var(--mono);
    font-size: 0.9em;
  }

  input,
  select {
    font-family: var(--mono);
  }
</style>
