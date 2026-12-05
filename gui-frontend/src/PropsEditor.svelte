<!--
  Editor for a connector's named values in two maps: committed values, and
  credentials, which name where a value lives rather than carrying it. Two
  labeled tables rather than a "secret?" checkbox, because a checkbox can be
  forgotten and the failure is a password in git.

  The caller says what the names are (Kafka's librdkafka properties, an HTTP
  destination's headers), which the tables leave alone (`hidden`), and what a
  save would refuse, which each row says in itself rather than at the save.
-->
<script module lang="ts">
  /** What the two tables call themselves and their rows. */
  export type PropsLabels = {
    /** The committed table's label; `literalKey` names its field. */
    literal: string;
    credentials: string;
    /** One row, as its add button and its inputs' names say it. */
    noun: string;
    /** Placeholders: a committed name and value, and a credential's name. */
    literalName: string;
    literalValue: string;
    credentialName: string;
  };
</script>

<script lang="ts" generics="K extends string">
  import KeyedRows, { shadowed } from './KeyedRows.svelte';
  import { untrack, type Snippet } from 'svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import type { SecretDto, SecretRef } from './api';

  // `value` is a plain prop: this mutates the `$state` element it is handed
  // and never reassigns it. `secrets` is the catalog, for pointing a
  // credential at one the leader holds.
  let {
    value,
    literalKey,
    labels,
    literalHelp,
    credentialsHelp,
    secrets = [],
    hidden = () => false,
    refusal,
  }: {
    value: { [P in K]?: Record<string, string> } & { credentials?: Record<string, SecretRef> };
    /** The committed map's name in the file. */
    literalKey: K;
    labels: PropsLabels;
    literalHelp: Snippet;
    credentialsHelp: Snippet;
    secrets?: SecretDto[];
    /** Entries another part of the form owns: neither shown nor dropped here. */
    hidden?: (key: string) => boolean;
    /** Why a row cannot be saved, or nothing. `val` is a committed row's value; a credential row has none. */
    refusal: (key: string, credential: boolean, val: string | undefined) => string | undefined;
  } = $props();

  type Row = { key: string; val: string };
  /** A credential row's value is a reference, not text: `undefined` while
   * it is still being named. */
  type CredentialRow = { key: string; ref: SecretRef | undefined };

  const shown = <T,>(m: Record<string, T> | undefined) =>
    Object.entries(m ?? {}).filter(([key]) => !hidden(key));
  let literal: Row[] = $state(
    untrack(() => shown(value[literalKey]).map(([key, val]) => ({ key, val }))),
  );
  let credentials: CredentialRow[] = $state(
    untrack(() => shown(value.credentials).map(([key, ref]) => ({ key, ref }))),
  );

  /** The entries these tables neither show nor own. Read from `value` each
   * time, so the owner's latest answer survives an edit here. */
  const kept = <T,>(m: Record<string, T> | undefined): Record<string, T> =>
    Object.fromEntries(Object.entries(m ?? {}).filter(([key]) => hidden(key)));

  /** `m` with each row of `rows` that names a key and a value, the first of a name given twice. */
  function write<T>(
    m: Record<string, T>,
    rows: { key: string }[],
    val: (i: number) => T | undefined,
  ) {
    rows.forEach((r, i) => {
      const v = val(i);
      if (r.key.trim() !== '' && v !== undefined && !hidden(r.key) && !shadowed(rows, i))
        m[r.key.trim()] = v;
    });
    return m;
  }

  function sync() {
    const p = write(kept(value[literalKey]), literal, (i) => literal[i].val);
    const c = write(kept(value.credentials), credentials, (i) => credentials[i].ref);
    // An empty map is omitted, as the DTO serializes it.
    if (Object.keys(p).length > 0) value[literalKey] = p as (typeof value)[K];
    else delete value[literalKey];
    if (Object.keys(c).length > 0) value.credentials = c;
    else delete value.credentials;
  }

  /** Why `rows[i]` cannot be saved: a name an earlier row gives, or what the caller refuses. */
  const refused = (rows: { key: string }[], i: number, credential: boolean, val?: string) =>
    shadowed(rows, i)
      ? `Another ${labels.noun} above has this name, so this one is not saved.`
      : refusal(rows[i].key, credential, val);
</script>

<div class="props">
  <KeyedRows
    rows={literal}
    field={literalKey}
    label={labels.literal}
    keyLabel="{labels.noun} name"
    keyPlaceholder={labels.literalName}
    add="+ {labels.noun}"
    blank={() => ({ key: '', val: '' })}
    help={literalHelp}
    refusal={(i) => refused(literal, i, false, literal[i].val)}
    onchange={sync}
  >
    {#snippet cells(row)}
      <input
        type="text"
        placeholder={labels.literalValue}
        bind:value={row.val}
        oninput={sync}
        aria-label="{labels.noun} value"
      />
    {/snippet}
  </KeyedRows>

  <KeyedRows
    rows={credentials}
    field="credentials"
    label={labels.credentials}
    keyLabel="{labels.noun} name"
    keyPlaceholder={labels.credentialName}
    add="+ credential"
    blank={() => ({ key: '', ref: undefined })}
    help={credentialsHelp}
    refusal={(i) => refused(credentials, i, true)}
    onchange={sync}
  >
    {#snippet cells(row)}
      <SecretRefInput
        value={row.ref}
        {secrets}
        onchange={(v) => {
          row.ref = v;
          sync();
        }}
      />
    {/snippet}
  </KeyedRows>
</div>

<style>
  .props {
    display: flex;
    flex-direction: column;
    gap: 0.9rem;
  }
</style>
