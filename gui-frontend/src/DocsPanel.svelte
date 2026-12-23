<!--
  The docs, beside whatever page or dialog the reader is on: one page of them, their contents, or what a search of
  them matched. Its text is what the leader ships with (`/api/docs`), so it matches the leader's build and needs no
  internet access. Links between docs pages open here; every other link opens a tab. `docs.svelte.ts` holds what it
  shows. On a narrow window it covers the page.
-->
<script lang="ts">
  import { docsPage, searchDocs, type DocsHitDto } from './api';
  import CrossButton from './CrossButton.svelte';
  import Divider from './Divider.svelte';
  import { docs, follow, groupOf, partsOf, settingId, SITE, snippetText } from './docs.svelte';
  import { reported } from './errors.svelte';
  import Markdown from './Markdown.svelte';
  import { firstLineText } from './markdown';
  import MenuIcon from './MenuIcon.svelte';
  import SearchBox from './SearchBox.svelte';
  import { docsGroups, pagesOf, type Link } from '../../website/src/lib/docs-nav/nav';

  /** How long after the last keystroke the leader is asked. */
  const SETTLE_MS = 150;

  let panel = $state<HTMLElement>();
  let body = $state<HTMLElement>();
  let hits = $state.raw<DocsHitDto[] | null>(null);

  const at = $derived(docs.at);
  const words = $derived(docs.query.toLowerCase().split(/\s+/).filter(Boolean));
  const page = $derived(docs.page?.path === at?.path ? docs.page : null);
  const group = $derived(at ? groupOf(at.path) : undefined);
  const reading = $derived(!words.length && !docs.contents);

  $effect(() => {
    const path = at?.path;
    if (!path || page) return;
    docsPage(path).then((read) => {
      if (docs.at?.path === path) docs.page = read;
    }, reported);
  });

  $effect(() => {
    const query = words.join(' ');
    if (!query) {
      hits = null;
      return;
    }
    let left = false;
    const timer = setTimeout(() => {
      searchDocs(query).then((found) => {
        if (!left) hits = found;
      }, reported);
    }, SETTLE_MS);
    return () => {
      left = true;
      clearTimeout(timer);
    };
  });

  $effect(() => {
    if (!body) return;
    if (!reading || !page || !at) body.scrollTop = 0;
    else if (at.scroll !== undefined) body.scrollTop = at.scroll;
    else {
      const section = at.section && `[id="${idOf(at.section)}"]`;
      const entry = at.setting && `[id="${idOf(settingId(at.setting))}"]`;
      // A page can list one setting under two sections, so the entry that follows the section to open at comes first.
      const places = [section && entry && `${section} ~ ${entry}`, entry, section];
      const place = places.map((p) => p && document.querySelector(p)).find(Boolean);
      if (place) place.scrollIntoView();
      else body.scrollTop = 0;
    }
  });

  // The panel takes the focus so that Escape goes to it. Otherwise Escape would close a dialog beneath and lose its
  // draft.
  $effect(() => {
    if (docs.focus) panel?.focus();
    docs.focus = false;
  });

  $effect(() => {
    const root = document.documentElement.style;
    root.setProperty('--docs-width', docs.width);
    return () => root.removeProperty('--docs-width');
  });

  /** A section's id here, apart from the GUI's own. */
  function idOf(section: string): string {
    return `docs-${section}`;
  }

  /** `text` in pieces, each a word searched for or what lies between two of them. */
  function pieces(text: string): string[] {
    const any = words.map((w) => w.replace(/[^\w\s]/g, '\\$&')).join('|');
    return text.split(new RegExp(`(${any})`, 'i'));
  }

  /** Escape clears the search, then closes the panel, and never reaches the page or dialog beneath. */
  function onkeydown(e: KeyboardEvent) {
    if (e.key !== 'Escape') return;
    e.preventDefault();
    e.stopPropagation();
    if (docs.query) docs.query = '';
    else docs.close();
  }
</script>

{#snippet entry(link: Link, deep = false)}
  <a
    class="entry"
    class:deep
    href="{SITE}{link.href}"
    aria-current={link.href === at?.path ? 'page' : undefined}>{link.title}</a
  >
{/snippet}

<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<aside
  class="docs-panel"
  aria-label="Docs"
  tabindex="-1"
  bind:this={panel}
  onkeydowncapture={onkeydown}
>
  <Divider
    label="Resize the docs panel"
    onmove={(e) => docs.resize(panel!.getBoundingClientRect().right - e.clientX)}
  />
  <div class="bar">
    <button
      type="button"
      class="icon"
      class:active={docs.contents}
      aria-label="Contents"
      title="Contents"
      aria-pressed={docs.contents}
      onclick={() => {
        docs.contents = !docs.contents || !!docs.query;
        docs.query = '';
      }}><MenuIcon /></button
    >
    {#if docs.trail.length}
      <button
        type="button"
        class="icon back"
        aria-label="Back"
        title="Back"
        onclick={() => docs.back()}>&lsaquo;</button
      >
    {/if}
    <SearchBox bind:query={docs.query} label="Search the docs" placeholder="Search the docs" />
    <CrossButton label="Close the docs" onclick={() => docs.close()} />
  </div>
  <div
    class="body"
    bind:this={body}
    onscroll={() => {
      if (reading && page && at) at.scroll = body?.scrollTop;
    }}
  >
    {#if reading && page}
      <div class="where">
        <button type="button" class="link" onclick={() => (docs.contents = docs.focus = true)}
          >{group?.title ?? 'Docs'}</button
        >
        <a href="{SITE}{page.path}" target="_blank" rel="noopener">Open on smeltr.sh &nearr;</a>
      </div>
    {/if}
    <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
    <div onclick={follow}>
      {#if words.length}
        {#each hits ?? [] as hit}
          {@const kind = /^\/docs\/(sources|destinations)\//.test(hit.path)}
          <a class="hit" href="{SITE}{hit.path}{hit.section && `#${hit.section}`}">
            <b>
              {#if kind}<span class="dim">{groupOf(hit.path)?.title}{' › '}</span>{/if}{hit.title}
              {#if firstLineText(hit.heading) !== hit.title}<span class="dim">&rsaquo;</span>
                {firstLineText(hit.heading)}{/if}
            </b>
            <span class="snippet"
              >{#each pieces(snippetText(hit.snippet)) as piece, i}{#if i % 2}<mark>{piece}</mark
                  >{:else}{piece}{/if}{/each}</span
            >
          </a>
        {:else}
          {#if hits}<p class="dim">
              {words.length > 1
                ? 'No single section contains all your search terms. Try fewer words or browse Contents.'
                : 'No results. Try a different word or browse Contents.'}
            </p>{/if}
        {/each}
      {:else if docs.contents}
        {@render entry({ href: '/docs', title: 'Overview' })}
        {#each docsGroups as g (g.title)}
          <details open={g === group}>
            <summary>{g.title}</summary>
            {#each g.links as e (e.title)}
              {#if 'links' in e}<div class="heading uppercase-label">{e.title}</div>{/if}
              {#each pagesOf(e) as link (link.href)}{@render entry(link, 'links' in e)}{/each}
            {/each}
          </details>
        {/each}
      {:else if page}
        {@const headings = page.sections.filter((s) => s.level === 2 && s.id)}
        <h2>{page.title}</h2>
        {#if headings.length}
          <details class="toc" bind:open={() => at!.toc, (open) => (at!.toc = open)}>
            <summary>On this page</summary>
            {#each headings as s (s.id)}
              {@render entry({ href: `${page.path}#${s.id}`, title: firstLineText(s.heading) })}
            {/each}
          </details>
        {/if}
        {#each partsOf(page) as part, i (i)}
          <section id={part.id && idOf(part.id)}><Markdown text={part.text} /></section>
        {/each}
      {/if}
    </div>
  </div>
</aside>

<style>
  :global(:root:has(.docs-panel)) {
    /* Wide enough to read, and narrow enough to leave the page room. */
    --docs-panel: clamp(20rem, var(--docs-width, 30rem), 60vw);
  }

  .docs-panel {
    position: fixed;
    top: 0;
    right: 0;
    bottom: var(--agent-panel, 0);
    width: var(--docs-panel);
    /* With the page's other bars, under the menus that open over them. */
    z-index: 15;
    display: grid;
    grid-template-rows: auto minmax(0, 1fr);
    background: var(--panel);
    font-size: var(--text-body);
    outline: none;
  }

  /* On the panel's edge, half over the page. */
  .docs-panel > :global(.divider) {
    position: absolute;
    left: -5px;
  }

  @media (max-width: 64rem) {
    :global(:root:has(.docs-panel)) {
      --docs-panel: 0px;
    }

    .docs-panel {
      width: 100%;
    }

    .docs-panel > :global(.divider) {
      display: none;
    }
  }

  .bar {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    padding: 0.6rem 1rem;
    border-bottom: 1px solid var(--border);
  }

  .bar > :global(:last-child) {
    margin-left: auto;
  }

  .back {
    font-size: 1.1rem;
  }

  .body {
    overflow: auto;
    padding: 0.9rem 1.25rem;
  }

  .where {
    display: flex;
    justify-content: space-between;
    margin-bottom: 0.5rem;
    font-size: var(--text-note);
  }

  h2 {
    margin: 0 0 0.5rem;
    font-family: var(--font-display);
    font-size: var(--text-title);
  }

  section {
    margin-bottom: 0.9rem;
  }

  summary {
    padding: 0.35rem 0;
    font-weight: 600;
    cursor: pointer;
  }

  .toc {
    margin-bottom: 0.9rem;
    padding: 0.1rem 0.7rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    font-size: var(--text-label);
  }

  .heading {
    padding: 0.5rem 0 0.2rem 1rem;
  }

  .entry {
    display: block;
    padding: 0.3rem 0.6rem 0.3rem 1rem;
    border-left: 2px solid transparent;
    color: var(--ink);
    text-decoration: none;
  }

  .entry.deep {
    padding-left: 1.6rem;
  }

  .entry[aria-current] {
    border-left-color: var(--accent);
    background: color-mix(in oklab, var(--ink) 8%, transparent);
    font-weight: 600;
  }

  .hit {
    display: block;
    padding: 0.6rem 0.4rem;
    border-bottom: 1px solid var(--border);
    color: var(--ink);
    text-decoration: none;
  }

  :is(.entry:not([aria-current]), .hit):hover {
    background: color-mix(in oklab, var(--ink) 6%, transparent);
  }

  .snippet {
    display: block;
    margin-top: 0.2rem;
    color: var(--dim);
    font-size: var(--text-note);
  }

  mark {
    background: color-mix(in oklab, var(--accent) 25%, transparent);
    color: var(--ink);
  }
</style>
