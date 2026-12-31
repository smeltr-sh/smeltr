<!--
  Where one credential's value lives: a variable on a worker's own host, or
  a secret the leader holds. Never the value itself -- this control writes
  a reference into the bundle, and the bundle is committed.

  Which is which was decided once, when the secret was declared, on Admin's
  Secrets page or from this picker's last choice, which an administrator is
  offered: this picks a name from that catalog, not a custody. It offers the
  secrets whose value has the shape the field takes. A
  leader-stored pick quotes the version it is at now -- that number is what
  says which value the deployment was built for; bumping it later is what
  redeploys the connections using it. A worker-local pick names nothing
  more than a variable the leader knows of.
-->
<script lang="ts">
  import { isAdministrator } from './access';
  import { isLeaderStored, type SecretRef } from './api/types';
  import { currentVersion, type SecretDto, type SecretFormat } from './api/secrets';
  import InlineError from './InlineError.svelte';
  import NewSecret from './NewSecret.svelte';
  import PickOrNew from './PickOrNew.svelte';
  import { secrets } from './catalog.svelte';

  let {
    value,
    onchange,
    label = 'credential',
    accepts,
  }: {
    value: SecretRef | undefined;
    onchange: (v: SecretRef | undefined) => void;
    label?: string;
    /** The shapes of value the field can use. A secret whose shape is not known is offered to every field. */
    accepts: SecretFormat[];
  } = $props();

  $effect(secrets.showing);

  /** The name this reference names, regardless of its shape. A blank name,
   * which a new connection starts with, names nothing. */
  const nameOf = (r: SecretRef | undefined): string | undefined =>
    r === undefined || r === '' ? undefined : isLeaderStored(r) ? r.secret : r;

  const fits = (s: SecretDto): boolean => {
    const format = currentVersion(s)?.format;
    return format === undefined || accepts.includes(format);
  };

  let catalog = $derived(secrets.listed() ?? []);
  /** What the field offers. A reference naming a secret it would not offer still shows its name, so editing
   * another field cannot silently drop it. */
  let choices = $derived.by(() => {
    const offered = catalog.filter(fits).map((s) => s.name);
    const named = nameOf(value);
    return named === undefined || offered.includes(named) ? offered : [...offered, named];
  });
  const choiceLabel = (name: string): string =>
    catalog.some((s) => s.name === name) ? name : `${name} (not listed)`;

  function choose(name: string) {
    misfit = '';
    if (name === '') {
      onchange(undefined);
      return;
    }
    const picked = catalog.find((s) => s.name === name);
    if (!picked) return; // re-selecting the "not listed" fallback: nothing changes
    if (picked.custody === 'worker-local') {
      onchange(name);
      return;
    }
    // The version it is at now: a reference written today runs today's
    // value, and moving it later is what deploys a rotation.
    onchange({ secret: name, version: currentVersion(picked)?.version ?? 1 });
  }

  let adding = $state(false);

  const SHAPES: Record<SecretFormat, string> = {
    text: 'text',
    'private-key': 'a private key',
    'service-account-key': 'a service account key',
  };
  /** Why the secret just added is not picked: its value is not a shape the field takes. */
  let misfit = $state('');

  /** A new secret is picked as it is added, if the field takes its value: a leader-stored one starts at its first
   * version. */
  async function added(name: string, custody: SecretDto['custody']) {
    await secrets.read();
    adding = false;
    const made = catalog.find((s) => s.name === name);
    const format = made && currentVersion(made)?.format;
    const takes = accepts.map((f) => SHAPES[f]).join(' or ');
    // `format` is set wherever `fits` refuses; TypeScript cannot see that.
    misfit =
      made && !fits(made) && format
        ? `\`${name}\` is saved, but this field takes ${takes} and it holds ${SHAPES[format]}. Choose or make a secret that holds ${takes}.`
        : '';
    if (!misfit) onchange(custody === 'worker-local' ? name : { secret: name, version: 1 });
  }
</script>

<div class="ref">
  <PickOrNew
    value={nameOf(value) ?? ''}
    {choices}
    {choiceLabel}
    none="none"
    newLabel="+ New secret…"
    onnew={isAdministrator() ? () => (adding = true) : undefined}
    onpick={choose}
    repicks
    label="{label} source"
    empty="No secrets yet. Ask an administrator to add one."
  />
  {#if isLeaderStored(value)}
    <span class="at mono">v{value.version}</span>
  {/if}
</div>
<InlineError message={misfit} />
<NewSecret
  open={adding}
  taken={catalog.map((s) => s.name)}
  onadded={added}
  oncancel={() => (adding = false)}
/>

<style>
  .ref {
    display: flex;
    gap: 0.35rem;
    align-items: center;
  }

  .at {
    color: var(--dim);
    font-size: var(--text-note);
  }
</style>
