<!--
  Routes page: every source, each row opening to the source's settings and the routes that read it, plus the
  raw-JSON pages of `sources.json` and `routes.json`. Routes are unordered: each sees every row of its source
  (`topology::route_masks`), so a row two routes match runs both.

  It writes three files, read through `GET /api/areas/{area}` and saved in one commit (`SectionEditors`), since a
  route names its source: `sources.json`, the group's `exceptions` in its manifest (`system.json`), and
  `routes.json`. Each route's own Exceptions take precedence over the group's and save with the routes. A
  destination made from a route card is saved to `destinations.json` on Add.
-->
<script lang="ts">
  import DocsLink from './DocsLink.svelte';
  import { docsOfType } from './docs.svelte';
  import ObjectList from './ObjectList.svelte';
  import {
    isStream,
    reads,
    readsFrom,
    typeLabel,
    typeOf,
    type SourceType,
    type StreamSource,
  } from './sources';
  import Collapsible from './Collapsible.svelte';
  import Connections from './Connections.svelte';
  import Field from './Field.svelte';
  import IdField from './IdField.svelte';
  import SourceFields from './SourceFields.svelte';
  import { SOURCE_KIND } from './sourceKinds';
  import { assignments, sourceReadings } from './mapTerms';
  import { Polled } from './poll.svelte';
  import MoveDialog, { type MoveTarget } from './MoveDialog.svelte';
  import type { Area } from './areas';
  // A link can open a new route (`make`, from the map), and a pipeline made for one comes back to it (`chose`):
  //
  // ```mermaid
  // flowchart LR
  //   M[Map: + route] -- make --> R[Routes: the new route alone]
  //   R -- + New pipeline… --> P[Pipeline editor] -- Save, chose --> R
  //   R -- Save --> B[back]
  // ```
  //
  // The new route is held unsaved (`edits.ts`) while the pipeline is made, as any edit here is.
  import EditInShared from './EditInShared.svelte';
  import UnreadableFiles from './UnreadableFiles.svelte';
  import { SvelteMap, SvelteSet } from 'svelte/reactivity';
  import SectionShell from './SectionShell.svelte';
  import PageHeader from './PageHeader.svelte';
  import SaveBar from './SaveBar.svelte';
  import SaveConflictPanel from './SaveConflict.svelte';
  import HeldEdit from './HeldEdit.svelte';
  import Advanced from './Advanced.svelte';
  import RouteFlow from './RouteFlow.svelte';
  import { bundleRoutes, cards, CHOOSE, unchosen } from './routeFlow';
  import JsonEditPage from './JsonEditPage.svelte';
  import RoutePreview from './RoutePreview.svelte';
  import ExceptionMatrix from './ExceptionMatrix.svelte';
  import Locked from './Locked.svelte';
  import { editable } from './access';
  import NewDestination from './NewDestination.svelte';
  import NewSource from './NewSource.svelte';
  import ExceptionsFold from './ExceptionsFold.svelte';
  import TagField from './TagField.svelte';
  import {
    answerText,
    overrideCount,
    BUILT_IN,
    CATEGORIES,
    kindsOf,
    lay,
    problems,
    withCategories,
    type ExceptionsDto,
  } from './exceptions';
  import {
    sharedConfig,
    currentScope,
    SHARED_SCOPE,
    setScope,
    getMapMeasurements,
    putSourcesAndRoutes,
    putDestinations,
    kafkaFacts,
    NO_KAFKA_FACTS,
    type KafkaFacts,
    type RouteDto,
    type DestinationDto,
    type SourceDto,
    type MutationResult,
    type FileConfigDto,
    type AskAt,
    completions,
    TAG_FIELD,
  } from './api';
  import { mintRouteId } from './ids';
  import { newPipelineHash, routeBackHash, ROUTES_TABS, type Making, type OpenTest } from './nav';
  import SecondaryTabs from './SecondaryTabs.svelte';
  import { SectionEditor, SectionEditors } from './sectionEditor.svelte';
  import { saveArrayFromJson } from './page';
  import { provideValidation } from './validation.svelte';

  let {
    showJson = false,
    sampling = false,
    focus,
    only,
    make,
    chose,
    group,
    back,
    test,
  }: {
    /** The file the raw-JSON page edits, when that page is the one shown. */
    showJson?: false | 'sources' | 'routes';
    /** The Route a sample tab (`ROUTES_TABS`). */
    sampling?: boolean;
    /** A source's own way in from the map (design doc "The map"): the row to open and mark. */
    focus?: string;
    /** The sources, or the routes by the sources they read, the list is narrowed to. */
    only?: string[];
    /** A new route to open, taking this. */
    make?: Making;
    /** A pipeline just made for route `route`, to put on it. */
    chose?: { route: string; pipeline: string };
    /** Where the map showed the source of the route being made (`Making`). */
    group?: string;
    /** Where Save returns to. */
    back?: string;
    /** A test to open on in the Route a sample tab. */
    test?: OpenTest;
  } = $props();
  let routes: RouteDto[] = $state([]);
  let sources: SourceDto[] = $state([]);
  // The bundle as read, kept whole so a route preview can be run against the
  // routes on screen rather than against what was last saved.
  let loadedConfig = $state<FileConfigDto | null>(null);
  /** What each exception does to its row, under each route's own: the group's manifest, not `routes.json`. Every
   * category answered (`withCategories`). */
  let exceptions = $state<ExceptionsDto | undefined>(undefined);
  let pipelineIds: string[] = $state([]);
  let pipelineNames: Record<string, string> = $state({});
  let sharedPipelineIds: Set<string> = $state(new Set());
  let destinationIds: string[] = $state([]);
  /** Every destination this group runs, its own and `shared/`'s. */
  let destinations: DestinationDto[] = $state([]);
  /** Each kind's answer under the group's. */
  let groupAnswers = $derived(lay(BUILT_IN, exceptions));
  /** True when an answer, or the tag field, is not the built-in. */
  let answersModified = $derived(
    (exceptions?.tagField ?? TAG_FIELD) !== TAG_FIELD ||
      JSON.stringify(groupAnswers) !== JSON.stringify(BUILT_IN),
  );
  /** Closed even when modified: the answers are a whole matrix, and its header says when they are not the built-in. Open
   * while Save holds back one of them. */
  let answersOpen = $state(false);
  /** What the load would refuse because of the group's answers: its own deliveries, and refusal loops through it. */
  let groupRefusals = $derived.by(() => {
    const without = problems(undefined, [], destinations);
    return problems(exceptions, [], destinations).filter((p) => !without.includes(p));
  });
  // Save holds back what the answers would have refused, so the answers stay in view until it is fixed.
  $effect(() => {
    if (groupRefusals.length > 0) answersOpen = true;
  });
  /** Puts a destination being made from a route card where the card asked for it (`RouteFlow`). */
  let placing = $state<((dest: string) => void) | null>(null);
  /** What a destination made here may name: the catalogs. */
  let kafka: KafkaFacts = $state(NO_KAFKA_FACTS);
  const GROUP_ROWS = CATEGORIES.flatMap((c) => [c, ...kindsOf(c)]);
  // Of the delivery kinds a route answers only `Unmatched`, for the rows its delivery rules decline.
  const ROUTE_ROWS = GROUP_ROWS.filter(
    (r) => r === 'Unmatched' || (!kindsOf('delivery').includes(r) && r !== 'delivery'),
  );
  /** Ids `shared/` declares. A group runs `shared/` merged with its own subtree, so a route of its own may name
   * one of these; marking them is what keeps an author from reading a fleet-wide object as their group's. */
  let fromShared: Set<string> = $state(new Set());
  /** `shared/`'s bundle, whose routes this group runs too. Never saved from here: the page writes its own scope. */
  let shared = $state<FileConfigDto | null>(null);
  let sharedRoutes = $derived(shared?.routes ?? []);
  let sharedSources = $derived(shared?.sources ?? []);
  /** The group's own first: a route should start on something the group owns rather than on a fleet-wide object it
   * merely draws on. */
  let sourceIds = $derived([...sources, ...sharedSources].map((s) => s.id));
  const sourceOf = (id: string) => [...sources, ...sharedSources].find((s) => s.id === id);
  /** The rows of this group: its own sources, then the `shared/` sources, then any source that a route of this group
   * or of `shared/` reads and nothing declares, so every route the group runs shows under its source. */
  let rows = $derived([
    ...new Set([...sourceIds, ...[...routes, ...sharedRoutes].map((r) => r.source)]),
  ]);
  let bundled = $derived(
    bundleRoutes({ routes, pipelines: loadedConfig?.pipelines ?? [] }, shared),
  );
  /** Each route's `routeName`, by id. */
  let routeNames = $derived(new Map(bundled.map((r) => [r.id, r.name])));
  let refusals = $derived([...unchosen(routes), ...problems(exceptions, bundled, destinations)]);
  /** A save's errors on a source's settings, and on a route's condition and its rules' `when`, drawn on them by
   * `RouteFlow`. */
  const validation = provideValidation('sources', 'routes');
  /** The page's one save, used by the sources, routes and exceptions editors: all three in one commit. */
  const putPage = (_: unknown, readAtCommit: string | null) =>
    putSourcesAndRoutes(
      {
        sources,
        routes,
        exceptions: exceptionsEditor.isDirty ? (exceptions ?? null) : undefined,
      },
      readAtCommit,
    );
  /** The group's exceptions: a file of its own, saved with the sources and the routes (`SectionEditors`). */
  const exceptionsEditor: SectionEditor<ExceptionsDto | undefined> = new SectionEditor(
    'exceptions',
    {
      get: () => exceptions,
      set: (value) => (exceptions = value),
      pick: (config) => withCategories(config.exceptions),
      put: putPage,
      validation,
      text: (value) => JSON.stringify(value ?? null),
      parse: (text) => JSON.parse(text) ?? undefined,
    },
  );
  const sourcesEditor = new SectionEditor<SourceDto[]>('sources', {
    get: () => sources,
    set: (value) => (sources = value),
    pick: (config) => config.sources,
    put: putPage,
    validation,
  });
  /** Each saved stream source's start, by id. A start that differs from it moves the source when deployed. */
  let savedStarts = $derived(
    new Map(
      (sourcesEditor.saved ? (JSON.parse(sourcesEditor.saved) as SourceDto[]) : [])
        .filter(isStream)
        .map((s) => [s.id, JSON.stringify(s.start ?? null)]),
    ),
  );
  const startMoves = (s: StreamSource): boolean =>
    savedStarts.has(s.id) && savedStarts.get(s.id) !== JSON.stringify(s.start ?? null);
  /** Asks the engine what may follow a dot in a route's expression, over the routes as they are being written. */
  const askAt: AskAt = (at) => (text, dot) =>
    completions({ config: JSON.stringify({ ...loadedConfig, sources, routes }), at, text, dot });
  const routesEditor = new SectionEditor<RouteDto[]>('routes', {
    get: () => routes,
    set: (value) => (routes = value.map(withRules)),
    pick: (config) => config.routes,
    put: putPage,
    validation,
    onLoaded: async (config) => {
      loadedConfig = config;
      pipelineIds = config.pipelines.map((p) => p.id);
      pipelineNames = Object.fromEntries(config.pipelines.map((p) => [p.id, p.name]));
      sharedPipelineIds = new Set();
      destinationIds = config.destinations.map((d) => d.id);
      destinations = config.destinations;
      await addShared();
    },
    onDiscard: () => {
      opened.clear();
      unwired.clear();
    },
  });
  const editors = new SectionEditors(exceptionsEditor, sourcesEditor, routesEditor);

  /** One card for each source, holding every route that reads that source (`routeFlow.ts`), by its source. */
  let sourceCards = $derived(new Map(cards(routes).map((c) => [c.source, c])));
  /** The sources whose rows are open. It holds sources, not cards, because the cards are made anew on every edit. */
  const opened = new SvelteSet<string>();
  /** The routes whose own Exceptions show under their card: those that answer anything, and those asked
   * for from their pipeline's menu. Once shown they stay shown, so a reset does not close the fold while a person is
   * using it. */
  const answering = new SvelteSet<string>();
  $effect(() => {
    for (const r of routes) if (overrideCount(r.exceptions) > 0) answering.add(r.id);
  });
  /** The row to show and mark: the one the map landed on, then the one just added. */
  // Follows the route, which can move to another row without remounting the page.
  let highlight = $derived(focus);
  // A link to one source, or to one route, opens its row.
  $effect(() => {
    if (only?.length !== 1) return;
    const source = routes.find((r) => r.id === only[0])?.source ?? only[0];
    if (rows.includes(source)) opened.add(source);
  });
  const readOnly = !editable();
  /** The route being moved into another area (`MoveDialog`), by id. */
  let moving = $state<MoveTarget | null>(null);
  let areas: Area[] = $state([]);
  /** Destinations brought onto a card and not yet wired, per source (`RouteFlow`). Kept here because collapsing a
   * card unmounts its body. */
  const unwired = new SvelteMap<string, string[]>();
  /** What a route preview runs: the bundle as read, with the routes on
   * screen. Unsaved edits are the point -- a preview of what is already
   * saved answers a question nobody is asking. */
  let previewConfig = $derived<FileConfigDto | null>(
    loadedConfig
      ? {
          ...loadedConfig,
          sources,
          routes,
          exceptions,
        }
      : null,
  );

  const load = () => editors.load();
  void load().then(arrive);
  void kafkaFacts().then((k) => (kafka = k));

  const measured = new Polled(getMapMeasurements, {
    // As the map does: once per bucket the leader reports (`bucketMillis`). A refused answer's is 0.
    every: (): number => (measured.value?.ok ? measured.value.bucketMillis : 10_000),
  });
  /** Each source's current readings, by id, for the worker holding a listing source: this scope's group's, or under
   * `shared/`, which runs in every group, each group's. Best-effort: a page without readings still edits. */
  let readings = $derived(
    Map.groupBy(sourceReadings(measured.value?.nodes ?? [], currentScope()), (n) => n.id),
  );

  /** A source being added (`NewSource`): from the toolbar, a copy of `from` when there is one; from a route card,
   * `place` makes it that card's. */
  let adding = $state<{ from?: SourceDto; place?: (source: string) => void } | null>(null);
  /** Adds `made`, unsaved like every other edit here, to the card that asked for it, or as a row of its own. */
  function addSource(made: SourceDto) {
    sources.push(made);
    if (adding?.place) adding.place(made.id);
    else highlight = made.id;
    adding = null;
  }
  /** A route on `source`. Its pipeline and destinations are left to be chosen: the first of each would read as a
   * choice nobody made. Its id is minted, never counted, because the route's durable history is keyed by it
   * (`mintRouteId`). */
  function newRoute(source: string, condition: string | null = null): RouteDto {
    return { id: mintRouteId(), source, condition, pipeline: '', deliver: [{ to: [] }] };
  }
  /** Acts on what the link asked, then takes it off the link, so a reload or Back does not do it twice. */
  function arrive() {
    if (editors.loadFailed || readOnly) return;
    let id: string | undefined;
    if (make) {
      const route = newRoute(make.source, make.condition ?? null);
      id = route.id;
      opened.add(make.source);
      routes.push(route);
    } else if (chose) {
      const r = routes.find((r) => r.id === chose.route);
      if (r) {
        r.pipeline = chose.pipeline;
        id = r.id;
      }
    }
    if (id) location.replace(routeBackHash(id, back, make ? make.group : group));
  }

  /** The pipeline editor, making a pipeline for `route`, and back to it. */
  function newPipeline(route: RouteDto) {
    const making = { source: route.source, condition: route.condition ?? undefined, group };
    location.hash = newPipelineHash(making, routeBackHash(route.id, back, group));
  }

  /** Save, and back to where the link came from. */
  async function saveAndReturn(): Promise<boolean> {
    const saved = await save();
    if (saved && back) location.hash = back;
    return saved;
  }

  /** Trades `route`'s place with the next route of its source `by` places along: the card's pipelines, and their
   * destinations, follow this order. */
  function shiftRoute(route: RouteDto, by: number) {
    const mine = routes.filter((r) => r.source === route.source);
    const other = mine[mine.indexOf(route) + by];
    if (!other) return;
    const a = routes.indexOf(route);
    const b = routes.indexOf(other);
    [routes[a], routes[b]] = [routes[b], routes[a]];
  }
  function removeRoute(route: RouteDto) {
    const i = routes.indexOf(route);
    if (i >= 0) routes.splice(i, 1);
  }
  const own = (source: string) => sources.find((s) => s.id === source);
  /** Opens `MoveDialog` to move `source`, when it is this group's own, and every route that reads it to another
   * area, with the least they take. */
  function moveToArea(source: string) {
    const s = own(source);
    const reading = sourceCards.get(source)?.routes ?? [];
    const parts = [
      ...(s ? [{ part: 'source' as const, id: s.id }] : []),
      ...reading.map((r) => ({ part: 'route' as const, id: r.id })),
    ];
    const [first, ...also] = parts;
    moving = {
      ...first,
      name: s ? undefined : reading.map((r) => routeNames.get(r.id) ?? r.id).join(', '),
      pullOne: s && SOURCE_KIND[s.type] === 'pullOne',
      also,
    };
  }
  /** Removes `source`, when it is this group's own, and every route that reads it, with the destinations added to its
   * card and not yet wired, if any. */
  function removeSource(source: string) {
    sources = sources.filter((s) => s.id !== source);
    routes = routes.filter((r) => r.source !== source);
    unwired.delete(source);
    opened.delete(source);
  }
  /** Renames source `from` to `to`, on its routes too, so its row stays one row. */
  function renameSource(from: string, to: string) {
    const s = own(from);
    if (s) s.id = to;
    for (const r of routes) if (r.source === from) r.source = to;
    moveCard(from, to);
    opened.delete(from);
    validation.renamed(from, to);
  }
  /** A card whose routes moved from source `from` to `to` is `to`'s now, or part of it: it stays open there, with
   * what was brought onto it. */
  function moveCard(from: string, to: string) {
    opened.add(to);
    const brought = unwired.get(from) ?? [];
    unwired.set(to, [...new Set([...(unwired.get(to) ?? []), ...brought])]);
    unwired.delete(from);
  }
  /** A new route on `source`'s card. */
  function addBranch(source: string) {
    routes.push(newRoute(source));
  }
  /** `deliver` is optional on the wire; the editor works against an array. */
  /** What `shared/` adds to the choices. A route lives in one subtree and may name an object from either, since
   * what runs is the two merged -- so a group's page has to offer both. `shared/` itself draws on nothing, so
   * there is nothing to add there. A failed read leaves the group's own choices rather than the page. */
  async function addShared() {
    shared = await sharedConfig();
    if (!shared) return;
    fromShared = new Set([
      ...shared.sources.map((x) => x.id),
      ...shared.pipelines.map((x) => x.id),
      ...shared.destinations.map((x) => x.id),
    ]);
    // The group's own first, as `sourceIds`.
    pipelineIds = [...pipelineIds, ...shared.pipelines.map((x) => x.id)];
    pipelineNames = {
      ...Object.fromEntries(shared.pipelines.map((p) => [p.id, p.name])),
      ...pipelineNames,
    };
    sharedPipelineIds = new Set(shared.pipelines.map((p) => p.id));
    destinationIds = [...destinationIds, ...shared.destinations.map((x) => x.id)];
    destinations = [...destinations, ...shared.destinations];
  }

  /** Saves `made` with the rest of `list` on its own, as its own page would, against the commit this page read: the
   * routes that will name it are saved after it. The list saved, or null when it was refused: the dialog's error
   * bar says why, and the dialog stays open. */
  async function saveAlone<O>(
    list: O[],
    made: O,
    put: (all: O[], base: string | null) => Promise<MutationResult>,
  ): Promise<O[] | null> {
    const own = [...($state.snapshot(list) as O[]), made];
    const res = await put(own, routesEditor.readAtCommit);
    if (!res.ok) return null;
    editors.readAtCommit = res.commit ?? null;
    return own;
  }

  /** A destination made from a route card, saved on its own and placed where the card asked. */
  async function addDestination(made: DestinationDto): Promise<void> {
    if (!loadedConfig) return;
    // The card that asked, as it was when Add was pressed: the dialog can close and open on another card meanwhile.
    const place = placing;
    const own = await saveAlone(loadedConfig.destinations, made, putDestinations);
    if (own === null) return;
    loadedConfig.destinations = own;
    destinations = [...destinations, made];
    destinationIds = [...destinationIds, made.id];
    place?.(made.id);
    if (placing === place) placing = null;
  }

  /** Returns one line for a route, from its pipeline on and in the direction it runs: the pipeline, an arrow, the
   * destinations its rows go to, e.g. `panos-trim → splunk (conditional)`. It says `conditional` when any rule is gated,
   * so the line never implies that a row always goes somewhere it might not. When no rule sends rows anywhere, the line
   * names Unmatched and the route's answer to it, e.g. `panos-trim → Unmatched (block)`. */
  function onward(r: RouteDto): string {
    const rules = r.deliver ?? [];
    const dests = [...new Set(rules.flatMap((rule) => rule.to))];
    const gated = rules.some((rule) => (rule.when ?? '').trim() !== '');
    const unmatched = `Unmatched (${answerText(lay(groupAnswers, r.exceptions).Unmatched)})`;
    const to = dests.length === 0 ? unmatched : dests.join(', ') + (gated ? ' (conditional)' : '');
    return `${pipelineLabel(r.pipeline)} \u2192 ${to}`;
  }

  /** `shared/` has no manifest, so its page offers no group answers. */
  const inShared = currentScope() === SHARED_SCOPE;

  /** An option's text. A native `<option>` holds text, so where a chip would go elsewhere this says it in a word. */
  function label(id: string): string {
    return fromShared.has(id) ? `${id} \u2014 shared` : id;
  }

  /** A column's text for source `id`, or nothing when nothing declares it. */
  const cell = (text: (s: SourceDto) => string) => (id: string) => {
    const s = sourceOf(id);
    return s ? text(s) : '';
  };
  /** The routes that read `source`: this group's, then `shared/`'s. */
  const routesOf = (source: string) => [
    ...(sourceCards.get(source)?.routes ?? []),
    ...sharedRoutes.filter((r) => r.source === source),
  ];

  function pipelineLabel(id: string): string {
    if (!id) return CHOOSE.pipeline;
    const name = pipelineNames[id] || id;
    return sharedPipelineIds.has(id) ? `${name} \u2014 shared` : name;
  }

  function withRules(r: RouteDto): RouteDto {
    return { ...r, deliver: r.deliver ?? [] };
  }

  const save = () => editors.save();

  /** Sets the page's sources or routes, as `file` says, to the items in `text`, then saves the whole page in one commit. */
  async function saveFromJson(file: 'sources' | 'routes', text: string) {
    const res = await saveArrayFromJson<unknown>(text, file, async (items) => {
      const before = [sources, routes] as const;
      if (file === 'sources') sources = items as SourceDto[];
      else routes = (items as RouteDto[]).map(withRules);
      const saved = await editors.save();
      // The leader refused the save, so the page goes back to what it was: the refused items may break it when drawn.
      if (!saved) [sources, routes] = before;
      return saved;
    });
    if (res.ok) {
      // The JSON is now the whole truth: a destination left unwired on a card is not in it.
      unwired.clear();
      if (back) location.hash = back;
    }
    return res;
  }

  /** This page's hash under `path`, keeping what the link carried, so raw JSON and back still return to `back`. */
  function here(path: string): string {
    const at = location.hash.indexOf('?');
    return path + (at < 0 ? '' : location.hash.slice(at));
  }
</script>

{#if showJson && !editors.loading && !editors.loadFailed}
  <JsonEditPage
    title={showJson === 'sources' ? 'Edit JSON — Sources' : 'Edit JSON — Routes'}
    initialText={JSON.stringify(showJson === 'sources' ? sources : routes, null, 2)}
    backHash={here('#/build/routes')}
    onSave={(text) => saveFromJson(showJson, text)}
  />
{:else}
  <SectionShell>
    {#if editors.loading}
      <p class="dim">Loading…</p>
    {:else if !editors.loadFailed}
      <PageHeader title="Routes">
        {#snippet help()}
          Routes have no order: a record two routes match runs through both. Drag from a socket to
          create a path in the route. Click on the path to remove it.
        {/snippet}
      </PageHeader>
      <UnreadableFiles problems={sourcesEditor.bundleProblems} onchanged={load} />
      <SecondaryTabs
        tabs={ROUTES_TABS}
        active={sampling ? ROUTES_TABS[1].hash : ROUTES_TABS[0].hash}
        ariaLabel="Routes"
      />

      {#if sourcesEditor.moved}
        <HeldEdit
          what="sources"
          rows={sourcesEditor.moved.rows}
          onrestore={() => sourcesEditor.restoreHeld()}
          ondiscard={() => sourcesEditor.dropHeld()}
        />
      {/if}

      {#if routesEditor.moved}
        <HeldEdit
          what="routes"
          rows={routesEditor.moved.rows}
          onrestore={() => routesEditor.restoreHeld()}
          ondiscard={() => routesEditor.dropHeld()}
        />
      {/if}

      {#if exceptionsEditor.moved}
        <HeldEdit
          what="the exception answers"
          rows={[]}
          onrestore={() => exceptionsEditor.restoreHeld()}
          ondiscard={() => exceptionsEditor.dropHeld()}
        />
      {/if}

      {#if editors.conflict}
        <SaveConflictPanel
          conflict={editors.conflict}
          onDiscard={() => location.reload()}
          onRetry={() => saveAndReturn()}
        />
      {/if}

      {#if sampling}
        <RoutePreview config={previewConfig} dirty={editors.isDirty} sources={sourceIds} {test} />
      {:else}
        <ObjectList
          items={rows}
          fromShared={(source) => !own(source) && sharedSources.some((s) => s.id === source)}
          noun="source"
          idLabel="source"
          idOf={(source) => source || CHOOSE.source}
          folderOf={(source) => sourceOf(source)?.folder}
          onfolder={(source, folder) => {
            const mine = own(source);
            if (mine) mine.folder = folder || undefined;
          }}
          typeOf={cell(typeOf)}
          typeLabel={(t) => typeLabel(t as SourceType)}
          columns={[
            {
              key: 'routes',
              label: 'pipeline \u2192 destination',
              value: (source) => routesOf(source).map(onward).join('; ') || 'not routed yet',
            },
            { key: 'reads', label: 'reads', value: cell(reads) },
            {
              key: 'worker',
              label: 'worker',
              // Readings carry no source type, so a source that took a single-worker source's id is shown none of its
              // assigned worker.
              value: cell((s) =>
                SOURCE_KIND[s.type] === 'pullOne'
                  ? assignments(readings.get(s.id) ?? [], inShared)
                  : '',
              ),
            },
          ]}
          anchor={(source) => `route-card-${encodeURIComponent(source)}`}
          {highlight}
          only={only?.map(
            (id) => [...routes, ...sharedRoutes].find((r) => r.id === id)?.source ?? id,
          )}
          {opened}
          {validation}
          errorIds={(source) => [
            source,
            ...(sourceCards.get(source)?.routes.map((r) => r.id) ?? []),
          ]}
          onduplicate={(source) => (adding = { from: sourceOf(source) })}
          empty="No sources yet."
        >
          {#snippet toolbar()}
            <button
              type="button"
              class="primary"
              data-guide="add-source"
              onclick={() => (adding = {})}
            >
              + Add source
            </button>
          {/snippet}
          {#snippet extra()}
            <button type="button" onclick={() => (location.hash = here('#/build/sources/json'))}
              >Edit sources JSON&hellip;</button
            >
            <button type="button" onclick={() => (location.hash = here('#/build/routes/json'))}
              >Edit routes JSON&hellip;</button
            >
          {/snippet}
          {#snippet rowActions(source)}
            {#if !own(source) && !sourceCards.has(source)}
              {@render sharedActions(source)}
            {:else}
              {#if areas.length > 1}
                <button type="button" class="pick" onclick={() => moveToArea(source)}
                  >Move to&hellip;</button
                >
              {/if}
              <button type="button" class="pick remove" onclick={() => removeSource(source)}
                >Remove</button
              >
            {/if}
          {/snippet}
          {#snippet sharedActions()}
            <!-- Reloads: the rows and the saved baseline were read under the old scope, and every
                 write from here carries the new one. -->
            <button type="button" class="pick" onclick={() => setScope(SHARED_SCOPE)}
              >Edit in shared/</button
            >
          {/snippet}
          {#snippet body(source)}
            {@const card = sourceCards.get(source)}
            {@const declared = sourceOf(source)}
            {#if declared}
              {@const mine = own(source)}
              <div class="settings">
                <Collapsible variant="card">
                  {#snippet summary()}<span class="uppercase-label">settings</span>
                    <span class="dim">
                      {[readsFrom(declared), reads(declared)].filter((t) => t !== '').join(' · ')}
                    </span>{/snippet}
                  {#if mine}
                    <Connections kind="source" id={mine.id} />
                    <div class="pair">
                      <IdField
                        id={mine.id}
                        taken={sourceIds.filter((id) => id !== mine.id)}
                        onrename={(to) => renameSource(mine.id, to)}
                      />
                      <Field label="type"
                        ><span class="fixed"
                          >{typeLabel(typeOf(mine))}
                          <DocsLink path={docsOfType('source', typeOf(mine))} /></span
                        ></Field
                      >
                    </div>
                    <SourceFields
                      source={mine}
                      {kafka}
                      {startMoves}
                      readAt={editors.readAtCommit}
                      onsaved={(commit) => (editors.readAtCommit = commit)}
                    />
                  {:else}
                    <EditInShared hash="#/build/routes" />
                  {/if}
                </Collapsible>
              </div>
            {/if}
            {#if card}
              <RouteFlow
                routes={card.routes}
                {askAt}
                {sourceIds}
                {pipelineIds}
                {destinationIds}
                {label}
                {pipelineLabel}
                unmatched={(route) => lay(groupAnswers, route.exceptions).Unmatched}
                bind:extras={() => unwired.get(source) ?? [], (v) => unwired.set(source, v)}
                onaddroute={readOnly ? undefined : () => addBranch(source)}
                onremoveroute={removeRoute}
                onorderroute={readOnly ? undefined : shiftRoute}
                onmoveroute={(to) => opened.add(to)}
                onsource={(to) => moveCard(source, to)}
                onnewdest={readOnly ? undefined : (place) => (placing = place)}
                onnewpipeline={readOnly ? undefined : newPipeline}
                onnewsource={readOnly ? undefined : (place) => (adding = { place })}
                onexceptions={(route) => answering.add(route.id)}
              />
              {#each card.routes.filter((r) => answering.has(r.id)) as route (route.id)}
                {#if card.routes.length > 1}
                  <span class="branch-name" class:unchosen={!route.pipeline}
                    >{route.pipeline
                      ? routeNames.get(route.id)
                      : pipelineLabel(route.pipeline)}</span
                  >
                {/if}
                <ExceptionsFold
                  bind:value={route.exceptions}
                  name={routeNames.get(route.id) ?? route.id}
                  rows={ROUTE_ROWS}
                  beneath={groupAnswers}
                  targets={destinationIds}
                  tagField={exceptions?.tagField ?? TAG_FIELD}
                  open
                />
              {/each}
            {:else if !readOnly}
              <button
                type="button"
                class="first-route"
                data-guide="add-route"
                onclick={() => addBranch(source)}>+ Add route</button
              >
            {/if}
            {@const theirs = sharedRoutes.filter((r) => r.source === source)}
            {#if theirs.length > 0}
              <div class="shared-card">
                <span class="shared-dot" title="from shared/"></span><EditInShared
                  hash="#/build/routes"
                />
                <RouteFlow
                  routes={theirs}
                  fixed
                  {askAt}
                  {sourceIds}
                  {pipelineIds}
                  {destinationIds}
                  {label}
                  {pipelineLabel}
                  unmatched={(route) => lay(groupAnswers, route.exceptions).Unmatched}
                />
              </div>
            {/if}
          {/snippet}
        </ObjectList>

        {#if !inShared}
          <Advanced
            label="Exceptions"
            modified={answersModified}
            bind:open={() => answersOpen, (v) => (answersOpen = !!v || groupRefusals.length > 0)}
          >
            {#snippet help()}The answer every route in this worker group gives each exception,
              unless the route overrides it.{/snippet}
            <ExceptionMatrix
              bind:value={exceptions}
              rows={GROUP_ROWS}
              beneath={BUILT_IN}
              fixed
              targets={destinationIds}
              name="group"
            />
            <TagField bind:value={exceptions} placeholder={TAG_FIELD} />
          </Advanced>
        {/if}
      {/if}
      <NewDestination
        open={placing !== null}
        unavailable={destinationIds}
        {kafka}
        onadd={addDestination}
        oncancel={() => (placing = null)}
      />
      <NewSource
        open={adding !== null}
        from={adding?.from}
        unavailable={sourceIds}
        {kafka}
        readAt={editors.readAtCommit}
        onsaved={(commit) => (editors.readAtCommit = commit)}
        onadd={addSource}
        oncancel={() => (adding = null)}
      />

      <MoveDialog
        bind:moving
        bind:areas
        dirty={editors.isDirty}
        readAt={editors.readAtCommit}
        onmoved={() => void load()}
      />
      <SaveBar
        dirty={editors.isDirty}
        saving={editors.saving}
        {refusals}
        onsave={() => void saveAndReturn()}
        ondiscard={() => editors.discard()}
      />
    {/if}
  </SectionShell>
{/if}

<style>
  /* As wide as a form reads well, not as wide as the route card below it. */
  .settings {
    max-width: var(--width-prose);
    margin: 0 0 0.8rem;
  }

  /* Marks a route that `shared/` declares, as a `shared/` row is marked in a list (`ObjectList`). */
  .shared-card {
    border: 1px dashed var(--border);
    border-radius: var(--radius);
    padding: 0.5rem 0.7rem;
    margin-top: 0.8rem;
  }
  /* The body lays its parts out in a column, which would stretch this across the row. */
  .first-route {
    align-self: flex-start;
  }

  .fixed {
    display: block;
    padding: 0.3rem 0;
    font-family: var(--mono);
    font-size: var(--text-label);
  }

  /* A choice and the value it asks for, side by side: the value has no
     meaning without the choice above it. */
  .pair {
    display: flex;
    gap: 0.8rem;
    align-items: flex-start;
  }

  .pair > :global(*) {
    flex: 1;
  }

  .branch-name {
    font-family: var(--mono);
    font-size: var(--text-label);
  }
</style>
