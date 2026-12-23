<!--
  What this leader serves TLS with, and what a worker must be given to verify
  it.

  Two certificates, and they are not the same thing to an operator. The
  authority is the one copied to every worker, so replacing it is a visit to
  all of them; the certificate under it is the leader's alone and can be
  replaced without anybody hearing. The page says which is which rather than
  listing two rows of hex and leaving it to be worked out.
-->
<script lang="ts">
  import Ticked from './Ticked.svelte';
  import Button, { BUSY, INCOMPLETE } from './Button.svelte';
  import StateMark from './StateMark.svelte';
  import { follow, SITE } from './docs.svelte';
  import { reported, unreported } from './errors.svelte';
  import InlineError from './InlineError.svelte';
  import InlineSaveBar from './InlineSaveBar.svelte';
  import {
    abandonRotation,
    AUTHORITY_URL,
    beginRotation,
    cutOverRotation,
    getCertificates,
    putCertificate,
    OWN_CERTIFICATE,
    setRotationDeadline,
    refused,
    ROTATION_WAIT_HOURS,
    AUTHORITY_VALIDITY_DAYS,
    ACME_DIRECTORIES,
    getAcme,
    putAcme,
    orderAcme,
    type AcmeChallenge,
    type AcmeStep,
    type AcmeDnsProvider,
    type AcmeDto,
    type AcmeSettings,
    type AccountRefusal,
    type CertificateSource,
    type CertificatesDto,
    type DescribedCertificate,
    type KeyType,
    DEFAULT_KEY_TYPE,
    type RotationDto,
    shownFingerprint,
  } from './api';
  import { ask } from './Confirm.svelte';
  import Help from './Help.svelte';
  import Panel from './Panel.svelte';
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import Collapsible from './Collapsible.svelte';
  import Segmented from './Segmented.svelte';
  import Advanced from './Advanced.svelte';
  import KeyTypeField from './KeyTypeField.svelte';
  import PasswordField from './PasswordField.svelte';
  import LeaderSecretField from './LeaderSecretField.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import CertificatePicker from './CertificatePicker.svelte';
  import CopyButton from './CopyButton.svelte';
  import {
    countdown,
    expiringSoon,
    expiry,
    fromLocalInput,
    localDateTime,
    toLocalInput,
  } from './time';
  import { NOT_IN_DEMO } from './access';
  import { Polled } from './poll.svelte';

  let certificates = $state<CertificatesDto | null>(null);
  let loadFailed = $state(false);
  let message = $state('');
  let formError = $state('');
  let busy = $state(false);

  const SOURCES: { value: CertificateSource; label: string }[] = [
    { value: 'own', label: 'Leader issued' },
    { value: 'upload', label: 'Uploaded' },
    { value: 'acme', label: 'ACME' },
  ];
  /** Where what is served comes from. */
  const inForce = $derived<CertificateSource>(certificates?.source ?? 'own');
  /** The source on screen. Looking at another changes nothing until its own button is pressed, and the page
   * follows the source in force whenever that moves. */
  let source = $state<CertificateSource>('own');
  $effect(() => {
    source = inForce;
  });
  /** The certificate from the list to serve. */
  let chosen = $state<string | undefined>(undefined);
  /** The deadline as the switch's picker holds it, local time, while somebody is changing it. */
  let cutOverBy = $state('');
  // Follows the deadline in force when it moves, and only then: the page re-reads it every few seconds, which
  // must not undo a change somebody is making.
  const deadlineInForce = $derived(certificates?.rotation?.deadlineMillis ?? null);
  $effect(() => {
    if (deadlineInForce !== null) cutOverBy = toLocalInput(deadlineInForce);
  });
  function deadlineDirty(rotation: RotationDto): boolean {
    return cutOverBy !== toLocalInput(rotation.deadlineMillis);
  }
  /** Why the picked deadline cannot be saved, or ''. */
  function deadlineProblem(rotation: RotationDto): string {
    const picked = fromLocalInput(cutOverBy);
    if (!deadlineDirty(rotation) || picked === undefined) return '';
    if (picked <= now) return 'That time has passed. To cut over now, use Cut over now.';
    if (picked > rotation.latestDeadlineMillis)
      return `The latest it can wait is ${localDateTime(rotation.latestDeadlineMillis)}, 10 minutes before a certificate expires.`;
    return '';
  }
  /** Ticks while a rotation is open, for the countdown. */
  let now = $state(Date.now());

  /** The ACME settings as the leader holds them, and the form over them. */
  let acme = $state<AcmeDto | null>(null);
  const OTHER = 'other';
  /** A directory offered by name, or `OTHER` for one typed as a URL. */
  let preset = $state<string>(ACME_DIRECTORIES[0].value);
  let directoryUrl = $state('');
  let nameList = $state<string[]>([]);
  let contact = $state('');
  let agreed = $state(false);
  let challenge = $state<AcmeChallenge>('tls-alpn-01');
  let acmeAuthority = $state('');
  let eabKeyId = $state('');
  let eabHmac = $state('');
  let dnsProvider = $state<AcmeDnsProvider>('cloudflare');
  let cloudflareToken = $state('');
  let replacingToken = $state(false);
  const directory = $derived(preset === OTHER ? directoryUrl.trim() : preset);
  const terms = $derived(ACME_DIRECTORIES.find((d) => d.value === preset)?.terms ?? null);
  // The leader forgets a stored key when what it belongs to changes: the HMAC key is the directory's, under its
  // key id, and the token is the DNS provider's.
  const hmacKept = $derived(
    acme !== null &&
      acme.eabHmacSet &&
      directory === acme.directory &&
      eabKeyId.trim() === acme.eabKeyId,
  );
  const tokenKept = $derived(
    acme !== null && acme.cloudflareTokenSet && dnsProvider === acme.dnsProvider,
  );
  /** What an order needs, as the leader will ask for it. */
  const orderable = $derived(directory !== '' && nameList.length > 0);
  let authorityKeyType = $state<KeyType>(DEFAULT_KEY_TYPE);
  let acmeKeyType = $state<KeyType>(DEFAULT_KEY_TYPE);
  const advancedChanged = $derived(
    challenge !== 'tls-alpn-01' ||
      acmeKeyType !== DEFAULT_KEY_TYPE ||
      acmeAuthority.trim() !== '' ||
      eabKeyId.trim() !== '' ||
      eabHmac !== '' ||
      (acme?.eabHmacSet ?? false),
  );
  /** The names the leader is reached by that a certificate authority can issue for: every name its own
   * certificate carries but loopback, which no authority reaches. */
  const LOOPBACK = ['localhost', '127.0.0.1', '::1'];

  /** Fills the form from `stored`, defaulting the names to the leader's own public ones. */
  function showAcme(stored: AcmeDto) {
    acme = stored;
    preset =
      stored.directory === '' || ACME_DIRECTORIES.some((d) => d.value === stored.directory)
        ? stored.directory || ACME_DIRECTORIES[0].value
        : OTHER;
    directoryUrl = preset === OTHER ? stored.directory : '';
    nameList =
      stored.names.length > 0
        ? stored.names
        : (certificates?.served?.names ?? []).filter((n) => !LOOPBACK.includes(n.toLowerCase()));
    contact = stored.contact;
    agreed = stored.enabled;
    challenge = stored.challenge;
    acmeAuthority = stored.authority;
    eabKeyId = stored.eabKeyId;
    eabHmac = '';
    dnsProvider = stored.dnsProvider;
    acmeKeyType = stored.keyType;
    cloudflareToken = '';
    replacingToken = false;
  }

  function acmeSettings(): AcmeSettings {
    const keyId = eabKeyId.trim();
    return {
      enabled: true,
      directory,
      contact: contact.trim(),
      names: nameList.map((n) => n.toLowerCase()),
      challenge,
      authority: acmeAuthority.trim(),
      eabKeyId: keyId,
      // Typed, it replaces the stored key; left empty, the stored key is kept, unless its id went, which is
      // what removes both.
      eabHmac: eabHmac !== '' ? eabHmac : keyId === '' && acme?.eabHmacSet ? '' : null,
      dnsProvider,
      keyType: acmeKeyType,
      cloudflareToken: cloudflareToken !== '' ? cloudflareToken : null,
    };
  }

  let waitHours = $state(24);
  // Rotation is the one intentional authority mint. Default to the platform
  // policy, while making any shorter-lived authority a deliberate choice.
  let authorityValidityDays = $state(10 * 365);
  let rotationBusy = $state(false);
  let rotationError = $state('');
  let rotationMessage = $state('');

  $effect(() => {
    Promise.all([getCertificates(), getAcme()])
      .then(([c, a]) => {
        certificates = c;
        chosen = c.entry ?? undefined;
        showAcme(a);
      })
      .catch((e) => {
        loadFailed = true;
        reported(e);
      });
  });

  // A rotation ends on its own once every worker holds the incoming authority or the
  // deadline passes, with nothing on screen to say so. Poll for that while one is open,
  // and stop the moment it isn't.
  const ROTATION_POLL_MS = 5000;
  let rotationOpen = $derived(certificates?.rotation != null);
  /** The rotation open to change source, if that is what is open. Rotating the leader's own authority to
   * another of its own is shown under Leader issued; a switch concerns both sources and stands in for the Leader
   * issued form, which cannot act while it is open. The upload form stays, since a certificate under the root in
   * force is a renewal and is served at once, whatever is open. */
  const switching = $derived(
    certificates?.rotation && certificates.rotation.installs !== 'nextKey'
      ? certificates.rotation
      : null,
  );
  const switchingTo = $derived(
    SOURCES.find((s) => s.value === switching?.source)?.label ?? 'Leader issued',
  );
  /** A renewal under a root the fleet does not hold yet: the same source, moved to a new root. */
  const newRoot = $derived(inForce === 'acme' && switching?.source === 'acme');
  // Read inside the card's title snippet, where the page's null check does not reach.
  const supplied = $derived(certificates?.supplied ?? false);
  /** Another entry is chosen, served or not: a start that cannot serve it presents the leader's own meanwhile. */
  const choseAnother = $derived(!!certificates?.entry && certificates.entry !== OWN_CERTIFICATE);

  // A failed read keeps what the page last knew, and the next read follows as usual.
  new Polled(getCertificates, {
    every: ROTATION_POLL_MS,
    repeat: () => rotationOpen,
    wait: true,
    apply: (c) => (certificates = c),
  });
  $effect(() => {
    if (!rotationOpen) return;
    const id = setInterval(() => (now = Date.now()), 1000);
    return () => clearInterval(id);
  });

  function on(millis: number): string {
    return new Date(millis).toLocaleDateString(undefined, {
      year: 'numeric',
      month: 'short',
      day: 'numeric',
    });
  }

  /** Long enough to compare by eye without being a wall of hex. Anybody
   * matching it against a worker's copy is checking the ends; the whole of it is copied. */
  function short(fingerprint: string): string {
    const shown = shownFingerprint(fingerprint);
    return `${shown.slice(0, 19)}…${shown.slice(-8)}`;
  }

  /** What to say once a source change landed: served at once under the root in force, or published to the
   * fleet first under another. A renewal during a switch leaves the switch as it was, so only a switch this
   * change opened is the publishing one. */
  function switched(served: string): (c: CertificatesDto) => string {
    const open = certificates?.rotation?.startedMillis;
    return (c) =>
      c.rotation && c.rotation.installs !== 'nextKey' && c.rotation.startedMillis !== open
        ? 'the incoming authority is being published to the fleet'
        : served;
  }

  /** Runs `call` under the form's busy flag and says how it went: `formError` on a refusal or a throw, else
   * `ok` takes what the call answered and `message` is what it returns. Whether it went. */
  async function attempt<T extends object>(
    call: () => Promise<T | AccountRefusal>,
    ok: (result: T) => string,
  ): Promise<boolean> {
    if (busy) return false;
    busy = true;
    formError = '';
    message = '';
    try {
      const result = await call();
      if (refused(result)) {
        formError = result.error;
        return false;
      }
      message = ok(result);
      return true;
    } catch (e) {
      formError = unreported(e);
      return false;
    } finally {
      busy = false;
    }
  }

  /** What a supplied certificate has to cover, as the leader checks it (`tls::check_supplied`): the names the worker
   * inside this leader and this browser reach it by, or failing both, one of its names. */
  function mustCover(
    c: CertificatesDto,
    hostname: string,
  ): { names: string; loopback: string | null } {
    const host = hostname.replace(/^\[|\]$/g, '').toLowerCase();
    const browser = c.names.find((n) => n.toLowerCase() === host);
    const worker = c.workerName;
    if (!worker && !browser)
      return { names: `It must cover one of ${listed(c.names, 'or')}.`, loopback: null };
    const roles =
      worker && browser && worker.toLowerCase() === browser.toLowerCase()
        ? [`${worker} (used by the worker inside this leader and by your browser)`]
        : [
            ...(worker ? [`${worker} (used by the worker inside this leader)`] : []),
            ...(browser ? [`${browser} (used by your browser)`] : []),
          ];
    const loopback = worker && ['localhost', '127.0.0.1', '::1'].includes(worker.toLowerCase());
    return { names: `It must cover ${roles.join(' and ')}.`, loopback: loopback ? worker : null };
  }

  /** `a`, `a or b`, `a, b or c`. */
  function listed(names: string[], word: string): string {
    return names.length < 2
      ? names.join('')
      : `${names.slice(0, -1).join(', ')} ${word} ${names[names.length - 1]}`;
  }

  /** A change to what is served: takes the certificates it answers with, and the choice is spent. */
  function act(
    call: () => Promise<CertificatesDto | AccountRefusal>,
    done: string | ((c: CertificatesDto) => string),
  ) {
    return attempt(call, (c) => {
      certificates = c;
      chosen = c.entry ?? undefined;
      return typeof done === 'string' ? done : done(c);
    });
  }

  /** Saves the ACME form. Whether it was saved. */
  function saveAcme() {
    return attempt(
      () => putAcme(acmeSettings()),
      (a) => {
        showAcme(a);
        return 'settings saved';
      },
    );
  }

  const ISSUED = 'this leader is serving the certificate the authority issued';
  /** What each step of a running order says. */
  const STEPS: Record<AcmeStep, string> = {
    queued: 'Waiting for another change to the settings to finish.',
    account: 'Reaching the certificate authority.',
    proving: 'Proving each name to the certificate authority.',
    publishing: 'Adding the DNS record in Cloudflare.',
    propagating: "Waiting for the zone's nameservers to serve the new DNS record.",
    validating: 'Waiting for the certificate authority to check the names.',
    installing: 'Installing the certificate.',
  };
  /** The form is being saved before an order begins. */
  let starting = $state(false);
  /** An order runs on the leader, until the authority has issued or `orderWithinSecs` has passed: begun here or
   * elsewhere, before this page was opened included. */
  const ordering = $derived(starting || acme?.ordering != null);
  const orderWait = $derived(
    `The order can take up to ${Math.ceil((acme?.orderWithinSecs?.[challenge] ?? 0) / 60)} minutes.`,
  );
  const orderStatus = $derived(
    acme?.ordering ? `${STEPS[acme.ordering.step]} ${orderWait}` : orderWait,
  );

  /** Begins an order with what the form says. The page follows it from there. */
  async function order() {
    starting = true;
    try {
      if (!(await saveAcme())) return;
      message = '';
      await attempt(
        () => orderAcme(),
        (a) => {
          acme = a;
          return '';
        },
      );
    } finally {
      starting = false;
    }
  }

  // Follows a running order to its end, then shows what it left: the failure it recorded, or what is served.
  const ORDER_POLL_MS = 2000;
  const orderRunning = $derived(acme?.ordering != null);
  // A failed read keeps what the page last knew, and the next read follows as usual.
  new Polled(
    async () => {
      const a = await getAcme();
      return { a, c: a.ordering ? null : await getCertificates() };
    },
    {
      every: ORDER_POLL_MS,
      repeat: () => orderRunning,
      wait: true,
      apply: ({ a, c }) => {
        if (!c) {
          acme = a;
          return;
        }
        message = a.lastError ? '' : switched(ISSUED)(c);
        certificates = c;
        chosen = c.entry ?? undefined;
        showAcme(a);
      },
    },
  );

  /** Saves the ACME form while ACME is in force. Other names or another directory no longer fit what is served,
   * so they are ordered at once, where the page shows how it went. */
  async function save() {
    const names = acmeSettings().names.join(',');
    if (acme === null || directory !== acme.directory || names !== acme.names.join(',')) {
      await order();
      return;
    }
    if (!(await saveAcme())) return;
    getCertificates()
      .then((c) => (certificates = c))
      .catch(() => {});
  }

  async function rotationAct(call: () => Promise<CertificatesDto | AccountRefusal>, done: string) {
    if (rotationBusy) return;
    rotationBusy = true;
    rotationError = '';
    rotationMessage = '';
    try {
      const result = await call();
      if (refused(result)) {
        rotationError = result.error;
        return;
      }
      certificates = result;
      rotationMessage = done;
    } catch (e) {
      rotationError = unreported(e);
    } finally {
      rotationBusy = false;
    }
  }
</script>

<!-- A certificate as the page names one: who, by what, until when. -->
{#snippet who(cert: DescribedCertificate, tail: string)}
  <div class="who">
    <h3>{cert.subject || cert.names[0] || 'no name'}</h3>
    <p class="mono">
      {short(cert.fingerprint)}
      <CopyButton
        text={shownFingerprint(cert.fingerprint)}
        title={shownFingerprint(cert.fingerprint)}
        label="copy"
        link
      />
    </p>
    <p class="dim">
      <span class:soon={expiringSoon(cert)}>{expiry(cert.notAfterMillis)}</span>
      · {tail}
    </p>
  </div>
{/snippet}

{#snippet progress(rotation: RotationDto)}
  {@const holding = rotation.workers.filter((w) => w.holdsIncoming).length}
  {@const problem = deadlineProblem(rotation)}
  <form
    class="setting"
    onsubmit={(e) => {
      e.preventDefault();
      const picked = fromLocalInput(cutOverBy);
      const incoming = rotation.incoming.fingerprint;
      if (picked !== undefined) rotationAct(() => setRotationDeadline(incoming, picked), '');
    }}
  >
    <p class="deadline">
      Cuts over as soon as every worker holds the incoming authority, or at
      <input
        class="when"
        type="datetime-local"
        aria-label="Cut over by"
        bind:value={cutOverBy}
        min={toLocalInput(now)}
        max={toLocalInput(rotation.latestDeadlineMillis)}
      />, whichever comes first.
    </p>
    <p class="countdown">
      Cutover in <strong>{countdown(rotation.deadlineMillis, now)}</strong>
      <span class="dim">· started {localDateTime(rotation.startedMillis)}</span>
    </p>
    {#if problem}
      <InlineError>{problem}</InlineError>
    {/if}
    <InlineSaveBar
      dirty={deadlineDirty(rotation)}
      label="Save"
      disabled={rotationBusy ? BUSY : (problem ?? '')}
      ondiscard={() => (cutOverBy = toLocalInput(rotation.deadlineMillis))}
    />
  </form>

  <div class="setting">
    <h3>Workers <span class="dim">· {holding} of {rotation.workers.length} hold it</span></h3>
    <ul class="workers">
      {#each rotation.workers as worker (worker.id)}
        <li>
          <span class="mono">{worker.id}</span>
          {#if worker.holdsIncoming}
            <span class="holds"><StateMark state="ok" /> holds it</span>
          {:else}
            <span class="dim">waiting</span>
          {/if}
        </li>
      {/each}
    </ul>
    {#if rotation.notFollowing.length > 0}
      <p class="dim">
        Not waited for: {rotation.notFollowing.join(', ')}. These workers verify this leader by an
        authority their operator gave them and take none from here, so the operator gives them the
        incoming one.
      </p>
    {/if}
  </div>
{/snippet}

{#snippet status(error: string, done: string)}
  {#if error}
    <!-- The error bar says why. -->
  {:else if done}
    <p class="message" role="status">{done}</p>
  {/if}
{/snippet}

<div class="stack">
  {#if loadFailed}
    <!-- The error bar says why. -->
  {:else if certificates === null}
    <p>Reading what this leader serves…</p>
  {:else if !certificates.servingTls}
    <div class="panel">
      <div class="head">
        <h2>Terminated in front of this leader</h2>
        <p>
          This leader serves plain HTTP and holds no certificate of its own. Whatever terminates TLS
          in front of it &mdash; a proxy, a load balancer &mdash; is where its certificate lives,
          and where it is replaced.
        </p>
      </div>
      <div class="setting">
        <p>
          Workers enrolling with this leader verify it with the platform's own roots, so they need
          nothing from here.
        </p>
      </div>
    </div>
  {:else if certificates.authority && certificates.served}
    {#if certificates.restartRequired}
      <InlineError>
        A certificate reached this leader's disk and its socket refused it, so what is shown below
        is not what clients are being served. Restart the leader to serve it.
      </InlineError>
    {/if}
    {#if certificates.unserved}
      <InlineError>
        {certificates.unserved}
      </InlineError>
    {/if}
    <Panel>
      {#snippet title()}
        Current authority
        <Help label="Current authority"
          >What every worker trusts to verify this leader, as the file ca.pem.</Help
        >
      {/snippet}

      <div class="setting">
        {@render who(certificates.authority, on(certificates.authority.notAfterMillis))}
        <!-- A link is not a control a disabled fieldset reaches, and the demo has no file to give. -->
        {#if NOT_IN_DEMO}<Button type="button" disabled="The demo has no certificate to download."
            >Download ca.pem</Button
          >{:else}<a class="btn" href={AUTHORITY_URL} download>Download ca.pem</a>{/if}
      </div>
    </Panel>

    <Panel>
      {#snippet title()}
        Leader certificate
        <Help label="Leader certificate">
          {#if inForce === 'acme'}
            Ordered from the certificate authority the ACME settings name, and ordered again by this
            leader two thirds of the way through its life.
          {:else if supplied && certificates?.entry}
            Serves the certificate "{certificates.entry}" from
            <a href="#/admin/certificates">Admin → Certificates</a>. Replace it there to renew it.
          {:else}
            Serves the certificate "{OWN_CERTIFICATE}" from
            <a href="#/admin/certificates">Admin → Certificates</a>. This leader issued it under the
            current authority and renews it on its own.
          {/if}
        </Help>
      {/snippet}

      <div class="setting">
        {@render who(
          certificates.served,
          `reached at ${certificates.served.names.join(', ') || 'no name'}` +
            (inForce === 'acme' && acme?.renewAfterMillis
              ? ` · renews ${on(acme.renewAfterMillis)}`
              : ''),
        )}
      </div>

      <div class="setting">
        <Field label="Source" group>
          <div class="source">
            <Segmented label="Source" options={SOURCES} bind:value={source} marked={inForce} />
          </div>
        </Field>
      </div>

      {#if switching}
        <div class="setting">
          <h3>
            {newRoot ? 'Moving workers to a new root' : `Switch to ${switchingTo} in progress`}
            <Help label="Source switch"
              >Workers are being given the incoming authority; this leader still serves the current
              certificate.</Help
            >
          </h3>
        </div>

        <div class="setting">
          {@render who(switching.incoming, `expires ${on(switching.incoming.notAfterMillis)}`)}
        </div>

        {@render progress(switching)}

        <div class="setting actions">
          <p class="critical">
            Cut over only once every worker holds the incoming authority: a worker without it can no
            longer connect, and enrollment codes minted under the current one are withdrawn.
          </p>
          <div class="buttons">
            <Button
              class="danger"
              type="button"
              disabled={rotationBusy ? BUSY : ''}
              onclick={async () => {
                // Read when pressed: the rotation the administrator was looking at.
                const incoming = switching.incoming.fingerprint;
                const ok = await ask({
                  title: 'cut over',
                  body: 'A worker that does not hold the incoming authority can no longer connect.',
                  action: 'Cut over now',
                  danger: true,
                });
                if (ok)
                  rotationAct(
                    () => cutOverRotation(incoming),
                    newRoot ? 'serving under the new root' : `switched to ${switchingTo}`,
                  );
              }}
            >
              Cut over now
            </Button>
            <Button
              type="button"
              disabled={rotationBusy ? BUSY : ''}
              onclick={async () => {
                const incoming = switching.incoming.fingerprint;
                const ok = await ask({
                  title: 'abandon the switch',
                  body: 'This leader keeps serving the current certificate and drops the switch. To switch later, start it again.',
                  action: 'Abandon switch',
                  danger: true,
                });
                if (ok) rotationAct(() => abandonRotation(incoming), 'switch abandoned');
              }}
            >
              Abandon switch
            </Button>
          </div>
        </div>

        {@render status(rotationError, rotationMessage)}
        {#if source === 'own' || (source === 'acme' && !newRoot)}
          <!-- The form that opened this switch is out of view, so what it said shows here. -->
          {@render status(formError, message)}
        {/if}
      {/if}

      {#if source === 'own' && !switching}
        {#if choseAnother || formError || message}
          <div class="setting actions">
            {@render status(formError, message)}
            {#if choseAnother}
              <div class="buttons">
                <Button
                  class="primary"
                  type="button"
                  disabled={busy ? BUSY : ''}
                  onclick={() =>
                    act(
                      () => putCertificate(OWN_CERTIFICATE),
                      switched('back to this leader’s own authority'),
                    )}
                >
                  Switch to Leader issued
                </Button>
              </div>
            {/if}
          </div>
        {/if}
        {#if certificates.rotation}
          {@const rotation = certificates.rotation}
          <div class="setting">
            <h3>
              Authority rotation in progress
              <Help label="Authority rotation"
                >Workers are being given the incoming authority; this leader still signs under the
                current one.</Help
              >
            </h3>
          </div>

          <div class="setting">
            {@render who(rotation.incoming, `expires ${on(rotation.incoming.notAfterMillis)}`)}
          </div>

          {@render progress(rotation)}

          <div class="setting actions">
            <p class="critical">
              Cut over only once every worker holds the incoming authority: a worker without it can
              no longer connect, and enrollment codes minted under the current one are withdrawn.
            </p>
            <div class="buttons">
              <Button
                class="danger"
                type="button"
                disabled={rotationBusy ? BUSY : ''}
                onclick={async () => {
                  const incoming = rotation.incoming.fingerprint;
                  const ok = await ask({
                    title: 'cut over',
                    body: 'A worker that does not hold the incoming authority can no longer connect.',
                    action: 'Cut over now',
                    danger: true,
                  });
                  if (ok)
                    rotationAct(
                      () => cutOverRotation(incoming),
                      'signing under the incoming authority',
                    );
                }}
              >
                Cut over now
              </Button>
              <Button
                type="button"
                disabled={rotationBusy ? BUSY : ''}
                onclick={async () => {
                  const incoming = rotation.incoming.fingerprint;
                  const ok = await ask({
                    title: 'abandon the rotation',
                    body: 'This leader keeps signing under the current authority and deletes the incoming one. Rotating again makes a new authority, which every worker must be given again.',
                    action: 'Abandon rotation',
                    danger: true,
                  });
                  if (ok) rotationAct(() => abandonRotation(incoming), 'rotation abandoned');
                }}
              >
                Abandon rotation
              </Button>
            </div>
          </div>

          {@render status(rotationError, rotationMessage)}
        {:else if !choseAnother}
          <div class="setting">
            <Collapsible open={!!rotationError || !!rotationMessage}>
              {#snippet summary()}Rotate authority{/snippet}
              <div class="rotation-settings">
                <Field label="Authority lifetime">
                  <select bind:value={authorityValidityDays}>
                    {#each AUTHORITY_VALIDITY_DAYS as days}
                      <option value={days}>{days / 365} {days === 365 ? 'year' : 'years'}</option>
                    {/each}
                  </select>
                </Field>
                <Field label="Wait for the fleet">
                  <div class="wait">
                    <input
                      type="number"
                      min={ROTATION_WAIT_HOURS.min}
                      max={ROTATION_WAIT_HOURS.max}
                      bind:value={waitHours}
                    />
                    <span class="dim"
                      >hours before automatic cutover, up to {ROTATION_WAIT_HOURS.max / 24} days</span
                    >
                  </div>
                </Field>
                <KeyTypeField
                  bind:value={authorityKeyType}
                  help="Check that everything that trusts this authority accepts this key type."
                />
              </div>
              <div class="buttons">
                <Button
                  class="primary"
                  type="button"
                  disabled={rotationBusy
                    ? BUSY
                    : waitHours < ROTATION_WAIT_HOURS.min || waitHours > ROTATION_WAIT_HOURS.max
                      ? `Set the wait to between ${ROTATION_WAIT_HOURS.min} and ${ROTATION_WAIT_HOURS.max} hours.`
                      : ''}
                  onclick={() =>
                    rotationAct(
                      () => beginRotation(waitHours, authorityValidityDays, authorityKeyType),
                      'a new authority is being published to the fleet',
                    )}
                >
                  Start rotation
                </Button>
              </div>
              {@render status(rotationError, rotationMessage)}
            </Collapsible>
          </div>
        {/if}
      {:else if source === 'upload'}
        <div class="setting">
          <CertificatePicker bind:value={chosen} note={coverNote} usableAs="server" />
          {#snippet coverNote()}
            {@const cover = mustCover(certificates!, location.hostname)}
            {cover.names}
            {#if cover.loopback}
              Public authorities don't issue certificates for {cover.loopback}. To use a public
              certificate, see
              <a href="{SITE}/docs/certificates#names" onclick={follow}
                >Names a certificate must cover</a
              >.
            {/if}
          {/snippet}
          {#if switching}
            <p class="dim">
              A switch to {switchingTo} is open. When it cuts over, it replaces this certificate.
            </p>
          {/if}
          {@render status(formError, message)}
          <div class="buttons">
            <Button
              class="primary"
              type="button"
              disabled={busy ? BUSY : !chosen ? 'Choose a certificate first.' : ''}
              onclick={() =>
                act(
                  () => putCertificate(chosen!),
                  switched(`this leader is serving the certificate "${chosen}"`),
                )}
            >
              Serve this certificate
            </Button>
          </div>
        </div>
      {:else if source === 'acme' && acme && (!switching || newRoot)}
        <div class="setting">
          {#if acme.lastError && !formError && !ordering}
            <InlineError>
              The order of {on(acme.lastAttemptMillis ?? Date.now())} failed:
              <Ticked text={acme.lastError} />
              {#if inForce === 'acme'}Tried again every hour.{/if}
            </InlineError>
          {/if}
          <Field label="Directory">
            <select bind:value={preset}>
              {#each ACME_DIRECTORIES as known (known.value)}
                <option value={known.value}>{known.label}</option>
              {/each}
              <option value={OTHER}>Other</option>
            </select>
          </Field>
          {#if preset === OTHER}
            <Field
              required
              label="Directory URL"
              help="Where your certificate authority publishes its ACME directory. It starts with https://."
            >
              <input type="url" bind:value={directoryUrl} spellcheck="false" />
            </Field>
          {/if}
          <Field
            required
            label="Names"
            group
            help="Press Enter or type a comma after each name. A wildcard such as *.example.com needs DNS-01, and DNS-01 cannot prove an IP address."
          >
            <TokenListInput bind:values={nameList} placeholder="leader.example.com" required />
          </Field>
          <Field optional label="Contact email">
            {#snippet help()}Where the certificate authority sends notices about this account.{/snippet}
            <input type="email" bind:value={contact} />
          </Field>
          <label class="agree">
            <input type="checkbox" bind:checked={agreed} />
            <span
              >I agree to the
              {#if terms}
                <a href={terms} target="_blank" rel="noreferrer">terms of service</a>
              {:else}
                authority's terms of service
              {/if}
            </span>
          </label>
          <Advanced modified={advancedChanged}>
            <div class="acme-advanced">
              <KeyTypeField bind:value={acmeKeyType} offered={['p384', 'p256', 'rsa3072']} />
              <div class="challenge-group">
                <Field
                  label="Challenge"
                  note={challenge === 'http-01' && acme.httpPort !== 80
                    ? `Forward port 80 to port ${acme.httpPort} on this leader; the authority checks there.`
                    : undefined}
                >
                  {#snippet help()}How the certificate authority checks this leader holds the names.{/snippet}
                  <select bind:value={challenge}>
                    <option value="tls-alpn-01">TLS-ALPN-01</option>
                    <option value="http-01">HTTP-01</option>
                    <option value="dns-01">DNS-01</option>
                  </select>
                </Field>
                {#if challenge === 'dns-01'}
                  <Nested>
                    <Field label="DNS provider">
                      <select bind:value={dnsProvider}>
                        <option value="cloudflare">Cloudflare</option>
                      </select>
                    </Field>
                    <Field required label="API token">
                      {#snippet help()}
                        It must be able to read the zones that hold the names and edit their DNS
                        records: <a
                          href="https://developers.cloudflare.com/fundamentals/api/get-started/create-token/"
                          target="_blank"
                          rel="noreferrer">Cloudflare's Create API token</a
                        >.
                      {/snippet}
                      <LeaderSecretField
                        bind:value={cloudflareToken}
                        bind:replacing={replacingToken}
                        stored={tokenKept}
                        ariaLabel="API token"
                      />
                    </Field>
                  </Nested>
                {/if}
              </div>
              <Field
                optional
                label="Authority"
                help="The root certificate of a private authority, as PEM, if this leader doesn't already trust it. Leave it empty for a public authority."
              >
                <textarea bind:value={acmeAuthority} rows="4" spellcheck="false"></textarea>
              </Field>
              <Field
                optional
                label="EAB key ID"
                help="Your certificate authority gives it for external account binding. Leave it empty if it gave you none."
              >
                <input bind:value={eabKeyId} spellcheck="false" />
              </Field>
              <Field
                optional
                label="EAB HMAC key"
                help="Your certificate authority gives it with the EAB key ID. It is stored encrypted and never shown again."
              >
                <PasswordField
                  bind:value={eabHmac}
                  ariaLabel="EAB HMAC key"
                  placeholder={hmacKept ? 'stored' : ''}
                />
              </Field>
            </div>
          </Advanced>
          {#if inForce !== 'acme' && challenge !== 'dns-01'}
            <p class="critical">
              Port {challenge === 'tls-alpn-01' ? 443 : 80} on {nameList.join(', ') ||
                'the names above'} must reach this leader.
            </p>
          {/if}
          {@render status(formError, ordering ? orderStatus : message)}
          <div class="buttons">
            {#if inForce === 'acme'}
              <Button
                class="primary"
                type="button"
                disabled={busy || ordering ? BUSY : !orderable ? INCOMPLETE : ''}
                onclick={() => save()}
              >
                Save
              </Button>
              <Button
                type="button"
                disabled={busy || ordering ? BUSY : !orderable ? INCOMPLETE : ''}
                onclick={() => order()}
              >
                {ordering ? 'Renewing…' : 'Renew now'}
              </Button>
            {:else}
              <Button
                class="primary"
                type="button"
                disabled={busy || ordering
                  ? BUSY
                  : !orderable
                    ? INCOMPLETE
                    : !agreed
                      ? 'Agree to the terms of service first.'
                      : ''}
                onclick={() => order()}
              >
                {ordering ? 'Getting certificate…' : 'Get certificate'}
              </Button>
            {/if}
          </div>
        </div>
      {/if}
    </Panel>
  {/if}
</div>

<style>
  .stack {
    display: grid;
    gap: 1.25rem;
  }

  /* The one card whose head carries a sentence under its title. */
  .panel {
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    background: var(--panel);
  }

  .head {
    padding: 0.85rem 1rem;
    border-bottom: 1px solid var(--border);
  }

  .head h2 {
    margin: 0;
    font-family: var(--font-display);
    font-size: var(--text-label);
    font-weight: 600;
  }

  .head p {
    margin: 0.25rem 0 0;
    font-size: var(--text-note);
  }

  .panel > .setting {
    padding: 0.85rem 1rem;
  }

  .setting {
    padding-bottom: 0.9rem;
    border-bottom: 1px solid var(--border);
    display: grid;
    gap: 0.6rem;
  }

  .setting:last-child {
    border-bottom: none;
    padding-bottom: 0;
  }

  .setting:has(.who) {
    grid-template-columns: 1fr auto;
    align-items: center;
  }

  h3 {
    margin: 0;
    font-size: var(--text-body);
    font-weight: 600;
  }

  p {
    margin: 0;
  }

  .who p {
    margin: 0.2rem 0 0;
    font-size: var(--text-note);
  }

  .mono {
    font-family: var(--mono);
    color: var(--dim);
  }

  .when {
    width: auto;
    margin: 0 0.25rem;
  }

  .countdown strong {
    font-variant-numeric: tabular-nums;
  }

  .workers {
    list-style: none;
    margin: 0;
    padding: 0;
    display: grid;
    gap: 0.3rem;
  }

  .workers li {
    display: flex;
    justify-content: space-between;
    max-width: 32rem;
  }

  .holds {
    color: var(--added);
  }

  .soon {
    color: var(--error);
    font-weight: 600;
  }

  textarea,
  select {
    width: 100%;
  }

  /* PEM is a value someone pastes and copies; the lifetime choice is chrome. */
  textarea {
    font-family: var(--mono);
    resize: vertical;
  }

  textarea:focus-visible,
  select:focus-visible {
    outline: 2px solid var(--accent);
    outline-offset: 1px;
  }

  /* The chooser keeps its own width rather than the field's. */
  .source {
    justify-self: start;
    display: flex;
  }

  .agree {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    font-size: var(--text-label);
  }

  .acme-advanced {
    display: grid;
    gap: 0.85rem;
  }

  .challenge-group {
    display: grid;
    gap: 0.85rem;
  }

  .rotation-settings {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(12rem, 1fr));
    gap: 0.85rem;
    align-items: start;
  }

  .buttons {
    display: flex;
    gap: 0.5rem;
    flex-wrap: wrap;
  }

  .wait {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    flex-wrap: wrap;
  }

  .wait input {
    width: 5rem;
  }
</style>
