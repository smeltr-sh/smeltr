<!--
  The person's conversations with their agent, the one added to last first, each a link to it on the Agent page.
-->
<script lang="ts">
  import { ago } from './time';
  import { firstLineText } from './markdown';
  import { Polled } from './poll.svelte';
  import { listConversations, refused, type ConversationSummaryDto } from './api/leader';

  let { open }: { open?: string } = $props();

  let conversations = $state<ConversationSummaryDto[]>([]);

  const listed = new Polled(listConversations, {
    every: 0,
    repeat: () => false,
    apply: (got) => {
      if (!refused(got)) conversations = got.conversations;
    },
  });

  export const refresh = () => listed.now();
</script>

<nav class="list" aria-label="Conversations">
  <a class="new" class:here={!open} href="#/me/agent">New conversation</a>
  {#each conversations as c (c.id)}
    <a class="item" class:here={c.id === open} href="#/me/agent/{c.id}">
      <span class="title ellipsis">{firstLineText(c.title)}</span>
      <span class="dim">{c.running ? 'working…' : ago(c.updatedAt / 1000)}</span>
    </a>
  {:else}
    <p class="empty">No conversations yet.</p>
  {/each}
</nav>

<style>
  .list {
    display: grid;
    gap: 0.15rem;
  }
  .list a {
    display: grid;
    gap: 0.1rem;
    padding: 0.4rem 0.6rem;
    border-radius: var(--radius-card);
    color: var(--ink);
    text-decoration: none;
  }
  .list a:hover {
    background: var(--panel);
  }
  .list a.here {
    background: var(--panel);
    font-weight: 600;
  }
  .list .new {
    margin-bottom: 0.4rem;
  }
  .dim {
    color: var(--dim);
    font-size: var(--text-note);
    font-weight: 400;
  }
  .empty {
    color: var(--dim);
  }
</style>
