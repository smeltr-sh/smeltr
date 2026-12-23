<!--
  An SFTP server's host key, typed or read from the server by a worker in the group (`WorkerRead`). The read signs in to
  nothing, so it needs only the server's address. Mutates `value` in place, as the rest of its form does.
-->
<script lang="ts">
  import Button, { BUSY } from './Button.svelte';
  import Field from './Field.svelte';
  import InlineError from './InlineError.svelte';
  import type { HostKey, SftpAccess } from './api';
  import { ANSWER_SECS, WorkerRead } from './workerRead.svelte';

  let { value }: { value: SftpAccess } = $props();

  let offered = $state<HostKey | null>(null);
  /** The server the read asked. A key is taken only while the form still names it. */
  let asked = $state('');
  let server = $derived(JSON.stringify([value.host, value.port]));

  const read = new WorkerRead('Get key', ({ hostKey }) => {
    if (hostKey && asked === server) {
      offered = hostKey;
      value.hostKey = hostKey.key;
    }
    return hostKey !== undefined;
  });

  function start() {
    asked = server;
    const { host, port } = $state.snapshot(value);
    const source = { id: 'host-key', type: 'sftp' as const, host, port, username: '', hostKey: '' };
    void read.start(source, 1, ANSWER_SECS);
  }
</script>

<Field required field="hostKey" label="host key">
  {#snippet help()}
    Get key reads this from the server. Before you save, check that its fingerprint is one the
    server's administrator gave you. You can also paste a key from one of the server's
    <code>/etc/ssh/ssh_host_*_key.pub</code> files. Smeltr connects only to a server that has this key.
  {/snippet}
  <input type="text" bind:value={value.hostKey} placeholder="ssh-ed25519 AAAA…" />
</Field>
<div class="read">
  <Button
    type="button"
    onclick={start}
    disabled={read.running ? BUSY : value.host.trim() ? '' : 'Enter the host first.'}
    >Get key</Button
  >
  <span class="dim">
    {#if read.running}
      Asking a worker in {read.group}…
    {:else if offered && asked === server && offered.key === value.hostKey}
      fingerprint <code>{offered.fingerprint}</code>
    {/if}
  </span>
</div>
{#if read.error}
  <InlineError callout>
    <strong>Get key failed.</strong>
    {read.error}{#if read.failed?.worker}{' '}(worker {read.failed.worker}){/if}
  </InlineError>
{/if}

<style>
  input {
    font-family: var(--mono);
  }

  .read {
    display: flex;
    gap: 0.6rem;
    align-items: center;
  }

  .dim {
    color: var(--dim);
    font-size: var(--text-note);
  }
</style>
