<!--
  The docs, beside whatever page or dialog the reader is on: one page of them, their contents, or what a search of
  them matched. Its text is what the leader ships with (`/api/docs`), so it matches the leader's build and needs no
  internet access. Links between docs pages open here; every other link opens a tab. `docs.svelte.ts` holds what it
  shows. On a narrow window it covers the page.
-->
<script lang="ts">
  import { docsPage } from './api';
  import CrossButton from './CrossButton.svelte';
  import Divider from './Divider.svelte';
  import { docs, follow, groupOf, partsOf, settingId, SITE } from './docs.svelte';
  import Markdown from './Markdown.svelte';
  import { firstLineText } from './markdown';
  import MenuIcon from './MenuIcon.svelte';
  import SearchBox from './SearchBox.svelte';
  import { count } from './time';
  import { docsGroups, pagesOf, type Link } from '../../website/src/lib/docs-nav/nav';
  import { search, type Result } from '../../website/src/lib/docs-nav/pagefind';

  /** How long after the last keystroke the search runs. */
  const SETTLE_MS = 150;
  /** The most sections a result shows before the rest are folded. */
  const SHOWN = 3;
  /** How many pages a search shows at first, and how many each Show more adds. */
  const PAGES = 10;

  let panel = $state<HTMLElement>();
  let body = $state<HTMLElement>();
  let results = $state.raw<Result[] | null>(null);
  let limit = $state(PAGES);

  const at = $derived(docs.at);
  const query = $derived(docs.query.trim());
  const page = $derived(docs.page?.path === at?.path ? docs.page : null);
  const group = $derived(at ? groupOf(at.path) : undefined);
  const reading = $derived(!query && !docs.contents);

  $effect(() => {
    const path = at?.path;
    if (!path || page) return;
    docsPage(path).then((read) => {
      if (docs.at?.path === path) docs.page = read;
    });
  });

  $effect(() => {
    const asked = query;
    limit = PAGES;
    if (!asked) {
      results = null;
      return;
    }
    let left = false;
    const timer = setTimeout(() => {
      search(asked, 'docs').then((found) => {
        if (!left) results = found;
      });
    }, SETTLE_MS);
    return () => {
      left = true;
      clearTimeout(timer);
    };
  });

  $effect(() => {
    if (!body) return;
    // It reads the query itself, and not only `reading`, so that each new search starts at its best match.
    if (query || docs.contents || !page || !at) body.scrollTop = 0;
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

  /** The place in the docs that a search result's address names: the index holds the site's files, `/docs/x.html`. */
  function placeOf(url: string): string {
    return url.replace(/\.html(?=#|$)/, '');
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
      {#if query}
        {#each results?.slice(0, limit) ?? [] as result (result.url)}
          {@const path = placeOf(result.url)}
          {@const sections = result.sub_results.filter((s) => s.url.includes('#'))}
          <div class="hit">
            <a href="{SITE}{path}">
              {#if /^\/docs\/(sources|destinations)\//.test(path)}<span class="dim"
                  >{groupOf(path)?.title}{' › '}</span
                >{/if}{result.meta.title}
            </a>
            <!-- Pagefind escapes the page's text before it adds its marks. -->
            <p class="snippet">{@html result.excerpt}</p>
            {#each sections.slice(0, SHOWN) as s (s.url)}
              {@render entry({ href: placeOf(s.url), title: s.title })}
            {/each}
            {#if sections.length > SHOWN}
              <details>
                <summary>{count(sections.length - SHOWN, 'more matching section')}</summary>
                {#each sections.slice(SHOWN) as s (s.url)}
                  {@render entry({ href: placeOf(s.url), title: s.title })}
                {/each}
              </details>
            {/if}
          </div>
        {:else}
          {#if results}<p class="dim">No results. Try different words or browse Contents.</p>{/if}
        {/each}
        {#if results && results.length > limit}
          <div class="row">
            <button
              type="button"
              class="compact"
              onclick={() => {
                limit += PAGES;
                docs.focus = limit >= results!.length;
              }}>Show more</button
            >
          </div>
        {/if}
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

    /* What the docs panel covers takes no focus. The agent panel sits below the docs panel, uncovered, so it keeps
       focus. A popover is not hidden either, since it shows over both panels. */
    :global(:has(> .docs-panel) > :not(.docs-panel, [popover], [aria-label='Agent'])) {
      visibility: hidden;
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
    padding: 0.6rem 0;
    border-bottom: 1px solid var(--border);
  }

  .row {
    display: flex;
    justify-content: center;
    padding-top: 0.6rem;
  }

  .hit > a:first-child {
    color: var(--ink);
    font-weight: 600;
  }

  .entry:not([aria-current]):hover {
    background: color-mix(in oklab, var(--ink) 6%, transparent);
  }

  .snippet {
    margin: 0.2rem 0;
    color: var(--dim);
    overflow-wrap: anywhere;
    font-size: var(--text-note);
  }

  .snippet :global(mark) {
    background: color-mix(in oklab, var(--accent) 25%, transparent);
    color: var(--ink);
  }
</style>
