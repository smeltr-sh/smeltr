<script lang="ts">
  import '#lib/foundry/palette.css';
  import '#lib/foundry/controls.css';
  import '../app.css';
  import '#lib/marketing.css';
  import { page } from '$app/state';
  import { afterNavigate } from '$app/navigation';
  import Logo from '#lib/components/Logo.svelte';
  import ThemeToggle from '#lib/components/ThemeToggle.svelte';
  import { source } from '#lib/release.ts';

  let { children } = $props();

  const productPages = [
    ['/tables', 'Iceberg & Delta tables'],
    ['/siem-costs', 'Cut SIEM costs'],
    ['/one-schema', 'One schema'],
    ['/feed-health', 'Feed health'],
    ['/how-it-works', 'How it works'],
  ];
  let productMenu: HTMLDetailsElement | undefined = $state();
  afterNavigate(() => productMenu?.removeAttribute('open'));
  function closeProductMenu(event: MouseEvent | KeyboardEvent) {
    if (!productMenu?.open) return;
    if (event instanceof KeyboardEvent && event.key !== 'Escape') return;
    if (event instanceof MouseEvent && productMenu.contains(event.target as Node)) return;
    productMenu.open = false;
    if (event instanceof KeyboardEvent) productMenu.querySelector('summary')?.focus();
  }
  const onProductPage = $derived(productPages.some(([href]) => page.url.pathname === href));

  function measureHeader(node: HTMLElement) {
    const update = () =>
      document.documentElement.style.setProperty(
        '--site-header-height',
        node.getBoundingClientRect().height + 'px',
      );
    const observer = new ResizeObserver(update);
    observer.observe(node);
    update();
    return { destroy: () => observer.disconnect() };
  }
  const inApi = $derived(
    page.url.pathname === '/docs/api' || page.url.pathname.startsWith('/docs/api/'),
  );
</script>

<svelte:head>
  <!-- One address per page for search engines, whichever host, scheme or slash a link used. -->
  <link rel="canonical" href={`https://smeltr.sh${page.url.pathname}`} />
</svelte:head>

<svelte:window onclick={closeProductMenu} onkeydown={closeProductMenu} />

<a class="skip-link" href="#main">Skip to content</a>

<header use:measureHeader>
  <nav aria-label="Main navigation">
    <a class="brand" href="/">
      <Logo size={22} />
      <span>smeltr</span>
    </a>

    <div class="links">
      <details class="menu" bind:this={productMenu}>
        <summary class:current={onProductPage}>Product</summary>
        <div class="menu-panel">
          {#each productPages as [href, label] (href)}
            <a {href} aria-current={page.url.pathname === href ? 'page' : undefined}>{label}</a>
          {/each}
        </div>
      </details>
      <a
        href="/learn"
        aria-current={page.url.pathname === '/learn' || page.url.pathname.startsWith('/learn/')
          ? 'page'
          : undefined}>Learn</a
      >
      <a
        href="/docs"
        aria-current={!inApi &&
        (page.url.pathname === '/docs' || page.url.pathname.startsWith('/docs/'))
          ? 'page'
          : undefined}>Docs</a
      >
      <a href="/docs/api" aria-current={inApi ? 'page' : undefined}>API</a><a
        href="/get"
        aria-current={page.url.pathname === '/get' ? 'page' : undefined}>Get smeltr</a
      >
    </div>
    <div class="theme-control"><ThemeToggle /></div>
  </nav>
</header>

<main id="main">
  {@render children()}
</main>

<footer>
  <div>
    <a class="brand" href="/">
      <Logo size={20} />
      <span>smeltr</span>
    </a>
  </div>
  <p>
    <a href="/releases">Releases</a> · <a href="/learn">Learn</a> · <a href={source}>Source code</a>
    ·
    <a href="mailto:support@smeltr.sh">support@smeltr.sh</a>
  </p>
</footer>

<style>
  header {
    position: sticky;
    top: 0;
    z-index: 10;
    background: var(--band-bg);
    border-bottom: 1px solid var(--band-line);
  }
  /* The band is dark in both themes, so its own pieces read the band's
     tokens. Set on the pieces, not the header, so a menu one opens keeps
     the page's. The logo's cutout takes --bg and so matches the band. */
  header .brand,
  .links,
  .theme-control {
    --bg: var(--band-bg);
    --ink: var(--band-ink);
    --dim: var(--band-dim);
    --border: var(--band-line);
  }
  nav,
  footer {
    max-width: 72rem;
    margin: 0 auto;
    padding: 0.85rem 1.5rem;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 1rem;
  }
  nav {
    display: grid;
    grid-template-columns: auto minmax(0, 1fr) auto;
  }
  .theme-control {
    display: flex;
  }
  .brand {
    display: inline-flex;
    align-items: center;
    gap: 0.5rem;
    color: var(--ink);
    text-decoration: none;
    font-family: var(--font-display);
    font-weight: 700;
    font-size: 1.15rem;
  }
  .links {
    justify-content: flex-end;
    display: flex;
    align-items: center;
    gap: 1.15rem;
    font-size: 0.9rem;
  }
  .links a {
    color: var(--dim);
    text-decoration: none;
  }
  /* The one accent on a page with no primary action. */
  .links a[aria-current='page'] {
    color: var(--ink);
    font-weight: 600;
    text-decoration: underline 3px var(--accent);
    text-underline-offset: 0.4rem;
  }
  .links a:hover,
  .menu summary:hover {
    color: var(--ink);
  }
  .menu {
    position: relative;
  }
  .menu summary {
    list-style: none;
    cursor: pointer;
    color: var(--dim);
  }
  .menu summary::-webkit-details-marker {
    display: none;
  }
  .menu summary::after {
    content: ' ▾';
    font-size: 0.75em;
  }
  .menu summary.current {
    color: var(--ink);
    font-weight: 600;
    text-decoration: underline 3px var(--accent);
    text-underline-offset: 0.4rem;
  }
  .menu-panel {
    position: absolute;
    top: calc(100% + 0.9rem);
    left: -0.9rem;
    z-index: 11;
    display: grid;
    min-width: 12rem;
    padding: 0.4rem 0;
    background: var(--band-bg);
    border: 1px solid var(--band-line);
    border-radius: var(--radius-card);
  }
  .menu-panel a {
    padding: 0.5rem 0.9rem;
    white-space: nowrap;
  }
  .menu-panel a[aria-current='page'] {
    text-decoration: none;
    border-left: 3px solid var(--accent);
    padding-left: calc(0.9rem - 3px);
  }
  main {
    min-height: 70vh;
  }
  footer {
    border-top: 1px solid var(--border);
    margin-top: 4rem;
    padding-top: 2rem;
    padding-bottom: 2rem;
    color: var(--dim);
    font-size: 0.9rem;
  }
  footer .brand {
    font-size: 1rem;
  }
  footer p {
    margin: 0.35rem 0 0;
  }
  @media (max-width: 55rem) {
    nav {
      align-items: center;
    }
    .links {
      flex-wrap: wrap;
      justify-content: flex-end;
      gap: 0.6rem 0.9rem;
    }
  }
  @media (max-width: 32rem) {
    nav,
    footer {
      padding-inline: 1rem;
    }
    nav {
      grid-template-columns: 1fr auto;
      gap: 0.5rem 1rem;
    }
    .theme-control {
      grid-column: 2;
      grid-row: 1;
    }
    .links {
      grid-column: 1 / -1;
      grid-row: 2;
      width: 100%;
      justify-content: space-between;
    }
    footer {
      display: block;
    }
  }
</style>
