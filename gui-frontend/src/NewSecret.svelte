<!--
  Adding a secret: its name, where its value lives, the value where the leader holds it, and a note. Admin -> Secrets
  opens it, and so does a credential's picker (`SecretRefInput`), over the form that needs the secret.
-->
<script lang="ts">
  import { untrack } from 'svelte';
  import { Busy } from './busy.svelte';
  import Button, { BUSY, INCOMPLETE } from './Button.svelte';
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import PasswordField from './PasswordField.svelte';
  import Dialog from './Dialog.svelte';
  import { createSecret, type SecretDto } from './api/secrets';

  let {
    open,
    taken,
    onadded,
    oncancel,
  }: {
    /** Kept mounted and closed rather than removed, so the dialog closes and focus goes back to what opened it. */
    open: boolean;
    /** The names already declared. */
    taken: string[];
    /** Told once the leader holds the new secret. The dialog stays open until its owner closes it. */
    onadded: (name: string, custody: SecretDto['custody']) => void | Promise<void>;
    oncancel: () => void;
  } = $props();

  let name = $state('');
  let custody: SecretDto['custody'] = $state('leader-stored');
  let description = $state('');
  let value = $state('');
  const saving = new Busy();

  // Blank each time it opens: a secret added or abandoned earlier is not this one.
  $effect(() => {
    if (!open) return;
    untrack(() => {
      name = '';
      custody = 'leader-stored';
      description = '';
      value = '';
    });
  });

  /** Why the name cannot be added, if it cannot. An empty one only disables Add: it is where every new secret
   * starts. */
  const nameProblem = (n: string): string | null =>
    taken.includes(n.trim()) ? `${n.trim()} is taken` : null;

  const canAdd = $derived(
    !saving.on &&
      name.trim() !== '' &&
      nameProblem(name) === null &&
      (custody !== 'leader-stored' || value.length > 0),
  );

  /** Refused while the create is in flight: closing then would hide whether it landed. */
  function cancel() {
    if (!saving.on) oncancel();
  }

  async function add() {
    if (!canAdd) return;
    await saving.run(async () => {
      const res = await createSecret(
        name.trim(),
        custody,
        description.trim(),
        custody === 'leader-stored' ? value : undefined,
      );
      if (res.ok) {
        value = '';
        await onadded(name.trim(), custody);
      }
    });
  }
</script>

<Dialog {open} title="new secret" oncancel={cancel} onsubmit={add}>
  <div class="form-body">
    <Field required label="Name" error={nameProblem(name)}>
      {#snippet help()}The name a source or destination picks it by. Letters, digits, - _ and .{/snippet}
      <input bind:value={name} placeholder="kafka-west-sasl" class="mono" />
    </Field>
    <Field label="Value lives on">
      {#snippet help()}
        <strong>The leader</strong>: stored here, encrypted, and sent to the workers whose group
        needs it. <strong>The worker host</strong>: an environment variable on each worker host; the
        leader learns only its name. Fixed once the secret exists.
      {/snippet}
      <select bind:value={custody}>
        <option value="leader-stored">The leader</option>
        <option value="worker-local">The worker host</option>
      </select>
    </Field>
    {#if custody === 'leader-stored'}
      <Nested>
        <Field required label="Value">
          {#snippet help()}Stored encrypted and never shown again.{/snippet}
          <PasswordField bind:value ariaLabel="value" />
        </Field>
      </Nested>
    {/if}
    <Field
      optional
      label="Description"
      help="A note shown under the secret's name in the list, to say what it is for."
    >
      <input bind:value={description} placeholder="the west broker's SCRAM password" />
    </Field>
  </div>
  {#snippet actions()}
    <Button type="button" onclick={cancel} disabled={saving.on ? BUSY : ''}>Cancel</Button>
    <Button type="submit" class="primary" disabled={saving.on ? BUSY : !canAdd ? INCOMPLETE : ''}>
      {saving.on ? 'Adding…' : 'Add'}
    </Button>
  {/snippet}
</Dialog>

<style>
  .form-body {
    display: grid;
    gap: 0.7rem;
  }

  .form-body input,
  .form-body select {
    width: 100%;
  }
</style>
