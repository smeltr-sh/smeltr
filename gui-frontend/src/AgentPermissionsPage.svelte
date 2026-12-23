<!--
  A person's own agent: the instructions it follows (`AgentInstructions.svelte`), and what they let it use: up to a
  level in every area and another in the areas they name, and, for an administrator, the administrator role. The
  leader holds the agent to the lower of this and what the person holds, so each area shows what they hold beside it.
-->
<script lang="ts">
  import { Busy } from './busy.svelte';
  import Button, { BUSY } from './Button.svelte';
  import { reported } from './errors.svelte';
  import AgentInstructions from './AgentInstructions.svelte';
  import Panel from './Panel.svelte';
  import Help from './Help.svelte';
  import SectionShell from './SectionShell.svelte';
  import PageHeader from './PageHeader.svelte';
  import Field from './Field.svelte';
  import { LEVELS, isAdministrator, levelOf } from './access';
  import { scopeHue } from './scope';
  import {
    SHARED_SCOPE,
    getAgentPermissions,
    listWorkerGroups,
    putAgentPermissions,
    refused,
    type AgentPermissionsDto,
  } from './api';
  import { session, type AccessLevel } from './session';

  let loading = $state(true);
  /** Kept as saved for someone who no longer holds the administrator role, who is not offered it. */
  let administrator = $state(false);
  let everyArea = $state<AccessLevel>('viewer');
  /** `''` is an area left at the level every area gets. */
  let byArea = $state<Record<string, AccessLevel | ''>>({});
  let groups = $state<{ id: string; hue: number | null }[]>([]);
  let sharedHue = $state<number | null>(null);

  const busy = new Busy();
  let message = $state('');

  function held(area: string): AccessLevel | null {
    const s = session();
    return levelOf(s.access ?? { administrator: s.administrator, areas: {} }, area);
  }

  /** The areas the person holds, `shared` first, and any the saved permissions name that they no longer hold, so a
   * save does not drop it unseen. */
  const areas = $derived.by(() => {
    const known = [{ id: SHARED_SCOPE, hue: sharedHue }, ...groups];
    const mine = known.filter((a) => isAdministrator() || held(a.id) !== null);
    const gone = Object.keys(byArea).filter((a) => !mine.some((x) => x.id === a));
    return [...mine, ...gone.sort().map((id) => ({ id, hue: null }))];
  });

  function show(permissions: AgentPermissionsDto) {
    administrator = permissions.administrator;
    everyArea = permissions.default;
    byArea = { ...permissions.areas };
  }

  async function load() {
    try {
      const [permissions, listed] = await Promise.all([
        getAgentPermissions(),
        listWorkerGroups().catch(() => null),
      ]);
      show(permissions);
      if (listed?.ok) {
        sharedHue = listed.sharedHue ?? null;
        groups = listed.groups.map((g) => ({
          id: g.id,
          hue: scopeHue(g.id, listed.groups, sharedHue),
        }));
      }
    } catch (e) {
      reported(e);
    } finally {
      loading = false;
    }
  }

  $effect(() => {
    void load();
  });

  /** What the form would save: the areas given a level of their own. */
  const draft = $derived<AgentPermissionsDto>({
    administrator,
    default: everyArea,
    areas: Object.fromEntries(
      Object.entries(byArea).filter((e): e is [string, AccessLevel] => e[1] !== ''),
    ),
  });

  /** Whether the agent holds the administrator role, which leaves the levels nothing to limit. */
  const administers = $derived(administrator && isAdministrator());

  async function save(event: SubmitEvent) {
    event.preventDefault();
    if (busy.on) return;
    message = '';
    await busy.run(async () => {
      const result = await putAgentPermissions(draft);
      if (refused(result)) return;
      show(result);
      message = 'agent permissions saved';
    });
  }
</script>

<SectionShell>
  <PageHeader title="My agent" />

  {#if loading}
    <p>Reading your agent permissions…</p>
  {:else}
    <div class="cards">
      <AgentInstructions />
      <Panel onsubmit={save}>
        {#snippet title()}
          Permissions
          <Help label="Permissions">
            What your agent may do when it acts for you at your prompt. It never holds more than you
            do: in each area it holds the lower of your level and the one you give it here.
          </Help>
        {/snippet}
        {#if isAdministrator()}
          <Field label="Administrator" group>
            {#snippet help()}
              With this, your agent holds the administrator role with you, and so everything.
              Without it, it holds what the levels below give.
            {/snippet}
            <label class="check"
              ><input type="checkbox" bind:checked={administrator} /> Your agent is an administrator</label
            >
          </Field>
        {/if}
        {#if !administers}
          <Field label="Every area">
            <select bind:value={everyArea}>
              {#each LEVELS as level (level)}<option value={level}>{level}</option>{/each}
            </select>
          </Field>
          <Field label="By area" group>
            {#snippet help()}
              An area set here takes its own level instead of the one every area gets.
            {/snippet}
            <div class="levels">
              {#each areas as area (area.id)}
                <span class="area-name"
                  ><span
                    class="dot"
                    class:hued={area.hue !== null}
                    style:--h={area.hue}
                    aria-hidden="true"
                  ></span>{area.id}</span
                >
                <span class="dim">you hold {held(area.id) ?? 'nothing'}</span>
                <!-- The saved permissions leave out an area with no level of its own. Its value is then
                   undefined, which no option matches, so the select would show nothing; read it as '', the
                   option "as every area". -->
                <select
                  aria-label="{area.id} level"
                  bind:value={() => byArea[area.id] ?? '', (v) => (byArea[area.id] = v)}
                >
                  <option value="">as every area</option>
                  {#each LEVELS as level (level)}<option value={level}>{level}</option>{/each}
                </select>
              {/each}
            </div>
          </Field>
        {/if}
        {#if message}<p class="message" role="status">{message}</p>{/if}
        <div class="actions">
          <Button class="primary" type="submit" disabled={busy.on ? BUSY : ''}>Save</Button>
        </div>
      </Panel>
    </div>
  {/if}
</SectionShell>

<style>
  .cards {
    display: grid;
    gap: 1rem;
    max-width: 46rem;
  }

  p {
    margin: 0;
  }

  .levels {
    display: grid;
    grid-template-columns: max-content max-content 9rem;
    gap: 0.4rem 1rem;
    align-items: center;
  }

  .check {
    display: flex;
    align-items: center;
    gap: 0.4rem;
    font-size: var(--text-body);
  }

  .area-name {
    font-family: var(--mono);
    font-size: var(--text-body);
  }

  .dim {
    color: var(--dim);
    font-size: var(--text-body);
  }

  /* An area in the hue it is drawn in everywhere else (STYLE_GUIDE.md, "Group hues"). */
  .dot {
    display: inline-block;
    width: 8px;
    height: 8px;
    border-radius: 999px;
    margin-right: 0.35rem;
    vertical-align: 1px;
    background: var(--dim);
  }

  .dot.hued {
    background: oklch(var(--scope-l) var(--scope-c) var(--h));
  }

  .actions {
    justify-self: end;
  }

  .message {
    color: var(--ink);
    font-size: var(--text-body);
  }

  @media (max-width: 720px) {
    .levels {
      grid-template-columns: 1fr;
    }
  }
</style>
