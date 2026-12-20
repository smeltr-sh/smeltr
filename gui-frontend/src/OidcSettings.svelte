<!--
  Admin -> Accounts -> Single sign-on: the OpenID Connect provider people sign
  in through. The client secret goes in and never comes back out: the leader
  says only whether one is stored, and forgets it when the issuer or client
  id changes, since a secret belongs to the client it was issued to.
-->
<script module lang="ts">
  /** What turning sign-on on still lacks, by field label. The leader refuses
   * the same; the form says it first rather than offering a Save it knows is void. */
  export function missingForSignIn(form: {
    issuer: string;
    clientId: string;
    secretHeld: boolean;
  }): string[] {
    return [
      form.issuer.trim() === '' ? 'issuer URL' : '',
      form.clientId.trim() === '' ? 'client ID' : '',
      form.secretHeld ? '' : 'client secret',
    ].filter((name) => name !== '');
  }

  /** Whether the stored client secret survives a save: the leader forgets it
   * when the issuer or client id it was issued for changes. */
  export function keepsStoredSecret(
    stored: { clientSecretSet: boolean; issuer: string; clientId: string },
    issuer: string,
    clientId: string,
  ): boolean {
    return (
      stored.clientSecretSet &&
      issuer.trim() === stored.issuer &&
      clientId.trim() === stored.clientId
    );
  }
</script>

<script lang="ts">
  import { Busy } from './busy.svelte';
  import Button, { BUSY, INCOMPLETE, UNCHANGED } from './Button.svelte';
  import { Baseline } from './baseline.svelte';
  import InlineError from './InlineError.svelte';
  import { getOidcSettings, putOidcSettings, refused, type OidcSettingsDto } from './api';
  import Help from './Help.svelte';
  import Panel from './Panel.svelte';
  import Field from './Field.svelte';
  import { issuerUrlProblem } from './http';
  import LeaderSecretField from './LeaderSecretField.svelte';
  import Toggle from './Toggle.svelte';
  import Advanced from './Advanced.svelte';
  import CopyButton from './CopyButton.svelte';

  const DEFAULT_GROUPS_CLAIM = 'groups';

  const form = new Baseline<OidcSettingsDto>(show, () => JSON.stringify(sent()));
  const settings = $derived(form.value);
  const busy = new Busy();
  let enabled = $state(false);
  let issuer = $state('');
  /** Focus has left the issuer field once: its problem shows from then on. */
  let issuerLeft = $state(false);
  let clientId = $state('');
  let clientSecret = $state('');
  let replacingSecret = $state(false);
  let groupsClaim = $state(DEFAULT_GROUPS_CLAIM);

  function show(next: OidcSettingsDto) {
    enabled = next.enabled;
    issuer = next.issuer;
    clientId = next.clientId;
    clientSecret = '';
    replacingSecret = false;
    groupsClaim = next.groupsClaim;
  }

  $effect(() => {
    void form.load(async () => (await getOidcSettings()).settings);
  });

  const issuerError = $derived(issuerUrlProblem(issuer));
  const secretKept = $derived(settings !== null && keepsStoredSecret(settings, issuer, clientId));
  const missing = $derived(
    enabled
      ? missingForSignIn({
          issuer,
          clientId,
          secretHeld: clientSecret !== '' || secretKept,
        })
      : [],
  );
  const claimProblem = $derived(groupsClaim.trim() === '' ? 'Name the claim.' : '');
  const savable = $derived(
    form.isDirty && !busy.on && issuerError === '' && claimProblem === '' && missing.length === 0,
  );

  /** The form as a save sends it: an empty secret keeps the stored one. */
  const sent = () => ({
    enabled,
    issuer: issuer.trim(),
    clientId: clientId.trim(),
    clientSecret: clientSecret === '' ? undefined : clientSecret,
    groupsClaim: groupsClaim.trim(),
  });

  async function save(event: SubmitEvent) {
    event.preventDefault();
    if (!savable) return;
    await busy.run(async () => {
      const result = await putOidcSettings(sent());
      if (!refused(result) && result.ok && result.settings) form.adopt(result.settings);
    });
  }
</script>

{#if form.loadFailed}
  <!-- The error bar says why. -->
{:else if settings === null}
  <p>Reading what this leader is set to…</p>
{:else}
  <Panel onsubmit={save}>
    {#snippet title()}
      Single sign-on
      <Help label="single sign-on">
        People sign in through your organization's identity provider over OpenID Connect. Local
        accounts keep working whatever is set here.
      </Help>
    {/snippet}

    <div class="setting">
      <div>
        <h3>Sign-in</h3>
      </div>
      <div class="fields">
        <Field label="Enabled" group>
          <span class="inline">
            <Toggle bind:checked={enabled} ariaLabel="single sign-on enabled" />
          </span>
        </Field>
      </div>
    </div>

    <div class="setting">
      <div>
        <h3>Provider</h3>
      </div>
      <div class="fields">
        <p class="critical">Register this redirect URI with your provider.</p>
        <Field label="Redirect URI" group>
          <div class="copy-row">
            <code class="code-value">{settings.redirectUri}</code>
            <CopyButton text={settings.redirectUri} />
          </div>
        </Field>
        <Field required label="Issuer URL" error={(issuerLeft && issuerError) || null}>
          {#snippet help()}
            The provider's issuer URL. The leader reads <code
              >/.well-known/openid-configuration</code
            >
            under it.
          {/snippet}
          <input
            bind:value={issuer}
            onblur={() => (issuerLeft = true)}
            placeholder="https://example.okta.com"
            class="mono"
          />
        </Field>
        <Field required label="Client ID">
          <input bind:value={clientId} class="mono" />
        </Field>
        <Field optional label="Client secret" group>
          {#snippet help()}
            Stored encrypted and never shown again.
          {/snippet}
          <LeaderSecretField
            bind:value={clientSecret}
            bind:replacing={replacingSecret}
            stored={secretKept}
            ariaLabel="client secret"
          />
        </Field>
        <Advanced modified={groupsClaim.trim() !== DEFAULT_GROUPS_CLAIM}>
          <Field required label="Groups claim" error={claimProblem || null}>
            <input bind:value={groupsClaim} class="mono" />
          </Field>
        </Advanced>
      </div>
    </div>

    {#if missing.length > 0}
      <InlineError>Turning single sign-on on needs: {missing.join(', ')}.</InlineError>
    {/if}

    <div class="buttons">
      <Button
        type="button"
        onclick={() => form.discard()}
        disabled={busy.on ? BUSY : !form.isDirty ? UNCHANGED : ''}>Discard</Button
      >
      <Button
        class="primary"
        type="submit"
        disabled={busy.on ? BUSY : !form.isDirty ? UNCHANGED : !savable ? INCOMPLETE : ''}
        >Save</Button
      >
    </div>
  </Panel>
{/if}

<style>
  .setting {
    display: grid;
    grid-template-columns: minmax(10rem, 1fr) minmax(13rem, 1.3fr);
    gap: 1.6rem;
    padding-bottom: 0.9rem;
    border-bottom: 1px solid var(--border);
  }

  h3 {
    font-size: var(--text-body);
    font-weight: 600;
    margin: 0 0 0.25rem;
  }

  .fields {
    display: grid;
    gap: 0.9rem;
  }

  .inline {
    display: flex;
    align-items: center;
  }

  /* AdminPage's `.code-value`, sized to share its row with Copy. */
  .copy-row {
    display: flex;
    gap: 0.5rem;
    align-items: center;
  }

  .code-value {
    flex: 1;
    min-width: 0;
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 0.35rem 0.6rem;
    font-family: var(--mono);
    font-size: var(--text-body);
    user-select: all;
    overflow-wrap: anywhere;
  }

  input {
    width: 100%;
    box-sizing: border-box;
  }

  .mono,
  code {
    font-family: var(--mono);
  }

  p {
    margin: 0;
  }

  .buttons {
    display: flex;
    justify-content: flex-end;
    gap: 0.5rem;
  }

  @media (max-width: 720px) {
    .setting {
      grid-template-columns: 1fr;
      gap: 0.8rem;
    }
  }
</style>
