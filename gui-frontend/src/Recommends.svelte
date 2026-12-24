<!--
  "Login recommends a, b and c; the rows lack them.": the fields a schema recommends and a pipeline's rows lack.
  The editor's note and review's Schemas tab both say it.
-->
<script lang="ts">
  import FieldNames from './FieldNames.svelte';

  let { schema, fields }: { schema: string; fields: string[] } = $props();
</script>

{schema} recommends <FieldNames {fields} />; the rows lack {fields.length === 1 ? 'it' : 'them'}.
