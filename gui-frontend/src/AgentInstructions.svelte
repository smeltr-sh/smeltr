<!--
  What the person signed in tells their own agent to do in every conversation, and, to read, what the administrator
  tells everyone's.
-->
<script lang="ts">
  import { Busy } from './busy.svelte';
  import { Baseline } from './baseline.svelte';
  import Button, { BUSY, INCOMPLETE, UNCHANGED } from './Button.svelte';
  import Field from './Field.svelte';
  import InstructionsField, { tooLong } from './InstructionsField.svelte';
  import Panel from './Panel.svelte';
  import {
    getAgentInstructions,
    putAgentInstructions,
    refused,
    type AgentInstructionsDto,
  } from './api';

  let instructions = $state('');
  const form = new Baseline<AgentInstructionsDto>(
    (next) => (instructions = next.instructions),
    () => instructions.trim(),
  );
  const busy = new Busy();

  $effect(() => {
    void form.load(getAgentInstructions);
  });

  async function save(event: SubmitEvent) {
    event.preventDefault();
    const kept = form.value;
    if (busy.on || !form.isDirty || tooLong(instructions) || kept === null) return;
    await busy.run(async () => {
      const sent = instructions.trim();
      if (refused(await putAgentInstructions(sent))) return;
      form.settled({ ...kept, instructions: sent }, sent);
    });
  }
</script>

{#if form.value !== null}
  <Panel title="Instructions" onsubmit={save}>
    {#if form.value.administratorInstructions}
      <Field label="From your administrator" group>
        {#snippet help()}
          Every person’s agent follows these. If yours disagree with them, your agent is told to
          follow your administrator’s.
        {/snippet}
        <div class="administrators">{form.value.administratorInstructions}</div>
      </Field>
    {/if}
    <InstructionsField label="Yours" bind:value={instructions}>
      {#snippet help()}
        Leave out passwords and keys: these instructions are sent to the model provider. Write what
        you would otherwise repeat to your agent. Your agent follows them from your next message, in
        every conversation.
      {/snippet}
    </InstructionsField>
    <div class="actions">
      <Button
        class="primary"
        type="submit"
        disabled={busy.on
          ? BUSY
          : !form.isDirty
            ? UNCHANGED
            : tooLong(instructions)
              ? INCOMPLETE
              : ''}>Save</Button
      >
    </div>
  </Panel>
{/if}

<style>
  .administrators {
    max-height: 16rem;
    overflow-y: auto;
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    color: var(--dim);
  }

  .actions {
    justify-self: end;
  }
</style>
