<!--
  Admin -> System -> Git remote: the repository whose `main` this leader
  follows, its credential, how often it is fetched, and what the last sync
  found. The token goes in and never comes back out: the leader says only
  whether one is stored.
-->
<script lang="ts">
  import { Busy } from './busy.svelte';
  import Button, { BUSY, INCOMPLETE, SAVE_FIRST } from './Button.svelte';
  import { ask } from './Confirm.svelte';
  import { Baseline } from './baseline.svelte';
  import InlineError from './InlineError.svelte';
  import {
    getRemoteSettings,
    putRemoteSettings,
    syncRemote,
    type RemoteSettingsDto,
    type RemoteSettingsResult,
  } from './api/leader';
  import Help from './Help.svelte';
  import Panel from './Panel.svelte';
  import InlineSaveBar from './InlineSaveBar.svelte';
  import Field from './Field.svelte';
  import UnitInput from './UnitInput.svelte';
  import LeaderSecretField from './LeaderSecretField.svelte';
  import UrlField from './UrlField.svelte';
  import { ago, shortCommit } from './time';

  const form = new Baseline<RemoteSettingsDto>(show, () => JSON.stringify(sent()));
  const settings = $derived(form.value);
  const busy = new Busy();

  let url = $state('');
  let urlProblem = $state('');
  let user = $state('');
  let token = $state('');
  let replacingToken = $state(false);
  let timer = $state(true);
  let minutes = $state(1);
  let approvePushes = $state(false);

  function show(next: RemoteSettingsDto) {
    url = next.url;
    user = next.user;
    token = '';
    replacingToken = false;
    timer = next.pollSeconds > 0;
    minutes = next.pollSeconds > 0 ? next.pollSeconds / 60 : 1;
    approvePushes = next.approvePushes;
  }

  function answer(result: RemoteSettingsResult) {
    if (result.ok && result.settings) form.adopt(result.settings);
  }

  $effect(() => {
    void form.load(async () => (await getRemoteSettings()).settings);
  });

  const pollSeconds = $derived(timer ? Math.round(minutes * 60) : 0);
  const minMinutes = $derived(Math.ceil((settings?.minPollSeconds ?? 60) / 60));
  // A token is for the URL it was saved with: the leader forgets it when the URL changes.
  const tokenKept = $derived(settings !== null && settings.tokenSet && url.trim() === settings.url);
  const pollProblem = $derived(
    settings &&
      timer &&
      (pollSeconds < settings.minPollSeconds || pollSeconds > settings.maxPollSeconds)
      ? `Fetch every ${minMinutes} to ${settings.maxPollSeconds / 60} minutes.`
      : '',
  );
  /** Why the form cannot be saved as it stands, or `''`. */
  const held = $derived(urlProblem ? INCOMPLETE : pollProblem);
  /** The form as a save sends it: an empty token keeps the stored one. */
  const sent = () => ({
    url: url.trim(),
    user: user.trim(),
    token: token === '' ? undefined : token,
    pollSeconds,
    approvePushes,
  });

  async function save(event: SubmitEvent) {
    event.preventDefault();
    if (busy.on || held) return;
    await busy.run(async () => {
      answer(await putRemoteSettings(sent()));
    });
  }

  async function disconnect() {
    const ok = await ask({
      title: 'disconnect the git remote',
      body: 'The leader stops following the remote and pushing saves to it, and forgets its token, so connecting again needs the token entered again. The fleet keeps running what it runs now, and the remote keeps everything already pushed to it.',
      action: 'Disconnect',
      danger: true,
    });
    if (!ok || busy.on) return;
    await busy.run(async () => {
      answer(await putRemoteSettings({ url: '', user: '', pollSeconds: 0, approvePushes: false }));
    });
  }

  async function syncNow() {
    await busy.run(async () => {
      answer(await syncRemote());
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
      Git remote
      <Help label="git remote">
        With a remote set, its <code>main</code> is what the fleet runs. The leader fetches it, checks
        that every group loads, and follows it. A commit that does not load leaves the fleet on the last
        one that did, and is reported under Status. Every save is pushed to the remote's branch of the
        same name, and an empty remote is given this leader's main.
      </Help>
    {/snippet}

    <UrlField
      required
      label="URL"
      bind:value={url}
      bind:problem={urlProblem}
      sends={token !== '' || tokenKept}
      instead="Put the user and password in the user and token fields instead of the URL."
      mono
      placeholder="https://github.com/team/smeltr-config.git"
    >
      {#snippet help()}The repository's HTTP or HTTPS clone URL. Lookup files come from its Git LFS
        server.{/snippet}
    </UrlField>

    <Field optional label="User">
      {#snippet help()}
        The name the token is sent with. Use the name your host takes with a token.
      {/snippet}
      <input bind:value={user} placeholder="smeltr" />
    </Field>

    <Field optional label="Token" group>
      {#snippet help()}
        An access token that can read the repository and push branches to it, Git LFS included.
        Stored encrypted and never shown again.
      {/snippet}
      <LeaderSecretField
        bind:value={token}
        bind:replacing={replacingToken}
        stored={tokenKept}
        ariaLabel="token"
      />
    </Field>

    <Field label="Fetch" group error={pollProblem || null}>
      {#snippet help()}
        How often the leader fetches the remote. Off, it fetches only on Sync now.
      {/snippet}
      <UnitInput
        bind:value={minutes}
        unit="minutes"
        min={minMinutes}
        max={settings.maxPollSeconds / 60}
        disabled={!timer}
      >
        {#snippet before()}
          <label class="inline"><input type="checkbox" bind:checked={timer} /> every</label>
        {/snippet}
      </UnitInput>
    </Field>

    <Field label="Approve">
      {#snippet help()}
        Approve squashes a change and pushes it to the remote's main, then deploys it. A host that
        protects main refuses the push, and says why. Off, changes are merged on the host.
      {/snippet}
      <span class="inline"
        ><input type="checkbox" bind:checked={approvePushes} /> pushes to main</span
      >
    </Field>

    {#if settings.url}
      <div class="status" role="status">
        {#if settings.sync.failure}
          <InlineError message={settings.sync.failure.message} />
        {/if}
        {#if settings.sync.syncedAt !== null}
          <p>
            Last heard from the remote {ago(
              settings.sync.syncedAt / 1000,
            )}{#if settings.sync.remoteHead}, its main at <span class="mono"
                >{shortCommit(settings.sync.remoteHead)}</span
              >{:else}, which has no main yet{/if}.
          </p>
        {:else if !settings.sync.failure}
          <p class="dim">Not synced since this leader started.</p>
        {/if}
      </div>
    {/if}

    {#if settings.url}
      <div class="buttons">
        <Button type="button" onclick={disconnect} disabled={busy.on ? BUSY : ''}>Disconnect</Button
        >
        <Button
          type="button"
          onclick={syncNow}
          disabled={busy.on ? BUSY : form.isDirty ? SAVE_FIRST : ''}>Sync now</Button
        >
      </div>
    {/if}
    <InlineSaveBar
      dirty={form.isDirty}
      label="Save"
      disabled={busy.on ? BUSY : held}
      ondiscard={() => form.discard()}
    />
  </Panel>
{/if}

<style>
  .inline {
    display: flex;
    align-items: center;
    gap: 0.3rem;
  }

  p {
    margin: 0;
  }

  .buttons {
    display: flex;
    justify-content: flex-end;
    gap: 0.5rem;
  }
</style>
