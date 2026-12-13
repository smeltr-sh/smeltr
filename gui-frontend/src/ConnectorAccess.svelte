<!--
  How a connector reaches a service and signs in to it, per kind: the
  credential, and the fields that say where and as whom. The object store
  destinations and the object sources (SQS/S3 and S3 as `s3`,
  Queue/Azure Blob and Azure Blob as `azureBlob`, Pub/Sub/GCS and
  GCS as `gcs`, SFTP as `sftp`), the Iceberg destination's storage
  (`iceberg`), the Event Hubs source and destination (`eventHubs`), the
  Log Analytics destination (`logAnalytics`) and the Elasticsearch destination
  (`elasticsearch`) draw the same block, so a config's access reads alike wherever it is written.

  Mutates `value` in place, as `KafkaSecurity` does; the page's Save commits.
  `show` picks the half: the credential, which every form shows, or the rest,
  which sits under the form's Advanced. An SFTP server's address, user and
  host key have no default, so they sit in the credential's half.
-->
<script module lang="ts">
  import { SFTP_PORT, type ObjectStore, type SecretFormat } from './api';

  /** Whose access the block draws: an object store's, an Iceberg table's S3 storage, which names no credential
   * of its own when the catalog vends one, an Event Hubs namespace's, a data collection rule's, or an
   * Elasticsearch cluster's. */
  export type AccessKind = ObjectStore | 'iceberg' | 'eventHubs' | 'logAnalytics' | 'elasticsearch';

  const fields = (d: object) => d as Record<string, unknown>;

  /** A field that means something only beside another, per kind: shown only once that one is set, and unset with
   * it, so the form never writes one the load refuses alone. */
  const NEEDS: Record<AccessKind, Record<string, string>> = {
    s3: { externalId: 'roleArn', authEndpoint: 'roleArn' },
    gcs: {},
    azureBlob: { authEndpoint: 'clientSecret' },
    sftp: {},
    elasticsearch: {},
    iceberg: { externalId: 'roleArn', authEndpoint: 'roleArn' },
    eventHubs: { authEndpoint: 'clientSecret' },
    logAnalytics: { authEndpoint: 'clientSecret' },
  };

  export function shown(store: AccessKind, d: object, key: string): boolean {
    const need = NEEDS[store][key];
    return need === undefined || fields(d)[need] !== undefined;
  }

  /** Sets one of `d`'s access fields; `undefined` unsets it and every field that needs it. */
  export function setField(store: AccessKind, d: object, key: string, value: unknown) {
    if (value !== undefined) {
      fields(d)[key] = value;
      return;
    }
    delete fields(d)[key];
    for (const [dependent, need] of Object.entries(NEEDS[store])) {
      if (need === key) setField(store, d, dependent, undefined);
    }
  }

  /** One field a credential is made of: a secret reference, a certificate from Admin -> Certificates whose key may
   * sign, or plain text, with what the form needs to draw it. An optional one does not tell which credential is
   * chosen, since another credential can hold the same field. */
  export type CredentialField = {
    key: string;
    name: string;
    placeholder?: string;
    help?: string;
    /** A link to the cloud's own page on the field, AWS's or Azure's: `text` is the link's words, shown after the
     * field's help. */
    docs?: { href: string; text: string };
    optional?: boolean;
  } & (
    | {
        /** What the field holds: a secret reference or a certificate's name. Left out, it holds text. */
        kind?: 'certificate';
      }
    | {
        kind: 'secret';
        /** The shapes of value it takes (`SecretRefInput`). */
        accepts: SecretFormat[];
      }
  );

  type Credential = { label: string; fields: CredentialField[] };

  /** The Azure credentials beyond a store's own keys, alike wherever Entra signs a client in. */
  const AZURE_HOST: Credential = { label: "each worker's managed identity", fields: [] };
  const AZURE_MANAGED_IDENTITY: Credential = {
    label: 'a user-assigned managed identity',
    fields: [
      {
        key: 'managedIdentityClientId',
        name: 'client id',
        help: "The client id of the managed identity to sign in as. Pick this when the worker's host has more than one managed identity.",
      },
    ],
  };
  const AZURE_SERVICE_PRINCIPAL: Credential = {
    label: 'a service principal',
    fields: [
      { key: 'tenantId', name: 'tenant id' },
      { key: 'clientId', name: 'client id' },
      { key: 'clientSecret', name: 'client secret', kind: 'secret', accepts: ['text'] },
    ],
  };
  /** An AWS role to assume, and the external ID its trust policy may require. */
  const awsRole = (help: string, optional = false): CredentialField[] => [
    { key: 'roleArn', name: 'role ARN', optional, help },
    {
      key: 'externalId',
      name: 'external ID',
      optional: true,
      help: "The external ID the role's trust policy requires, if it has one.",
    },
  ];
  const AWS_ACCESS_KEY: Credential = {
    label: 'an access key',
    fields: [
      { key: 'accessKeyId', name: 'access key ID', kind: 'secret', accepts: ['text'] },
      { key: 'secretAccessKey', name: 'secret access key', kind: 'secret', accepts: ['text'] },
      ...awsRole('A role to assume with the key, for resources in another account.', true),
    ],
  };
  const AWS_ROLES_ANYWHERE: Credential = {
    label: 'IAM Roles Anywhere',
    fields: [
      {
        key: 'rolesAnywhereCertificate',
        name: 'certificate',
        kind: 'certificate',
        help: 'The certificate each worker signs in with. It must chain to the trust anchor.',
      },
      {
        key: 'trustAnchorArn',
        name: 'trust anchor ARN',
        placeholder: 'arn:aws:rolesanywhere:region:account:trust-anchor/id',
        help: 'The trust anchor for the certificate authority that issued the certificate.',
        docs: {
          href: 'https://docs.aws.amazon.com/rolesanywhere/latest/userguide/trust-model.html',
          text: "AWS's IAM Roles Anywhere trust model",
        },
      },
      {
        key: 'profileArn',
        name: 'profile ARN',
        placeholder: 'arn:aws:rolesanywhere:region:account:profile/id',
        help: "The profile that lists the role. The profile's session policies can limit what a session may do.",
        docs: {
          href: 'https://docs.aws.amazon.com/rolesanywhere/latest/userguide/introduction.html',
          text: "AWS's introduction to IAM Roles Anywhere",
        },
      },
      {
        key: 'roleArn',
        name: 'role ARN',
        help: "The role each worker signs in as: the worker gets its permissions. The role's trust policy must trust IAM Roles Anywhere.",
        docs: {
          href: 'https://docs.aws.amazon.com/rolesanywhere/latest/userguide/trust-model.html',
          text: "AWS's IAM Roles Anywhere trust model",
        },
      },
    ],
  };
  /** An AWS store's credential choices: `unnamed`, the choice for a config that names no credential, then an IAM
   * role (its help is `roleHelp`), IAM Roles Anywhere and an access key. */
  const awsCredentials = (
    unnamed: Record<string, Credential>,
    roleHelp: string,
  ): Record<string, Credential> => ({
    ...unnamed,
    role: { label: 'an IAM role', fields: awsRole(roleHelp) },
    rolesAnywhere: AWS_ROLES_ANYWHERE,
    accessKey: AWS_ACCESS_KEY,
  });
  const AWS_AUTH_ENDPOINT = {
    key: 'authEndpoint',
    name: 'auth endpoint',
    placeholder: "AWS's own",
    help: "Where the role is assumed: an STS or IAM Roles Anywhere address. Left empty, a role is assumed at the region's STS, and with IAM Roles Anywhere at that service in the trust anchor's region.",
  };
  const AZURE_AUTH_ENDPOINT = {
    key: 'authEndpoint',
    name: 'auth endpoint',
    placeholder: "its cloud's own",
    help: "Where the service principal's client secret is exchanged for a token. Left empty, its cloud's own.",
  };

  /** Where a client's credential comes from, per kind: the host's own, or what the config names. One choice
   * per config, so two can never be named at once, and choosing one names its required fields. The first entry
   * is what a config naming none has: a cloud's is the host's, which names nothing. An SFTP server has no host's
   * credential, so its config always names one. */
  export const CREDENTIALS: Record<AccessKind, Record<string, Credential>> = {
    s3: awsCredentials(
      { host: { label: "each worker's credentials", fields: [] } },
      "The role to assume, with each worker's credentials.",
    ),
    gcs: {
      host: { label: "each worker's Application Default Credentials", fields: [] },
      serviceAccountKey: {
        label: 'a service account key',
        fields: [
          {
            key: 'serviceAccountKey',
            name: 'service account key',
            kind: 'secret',
            accepts: ['service-account-key'],
          },
        ],
      },
    },
    azureBlob: {
      host: AZURE_HOST,
      managedIdentity: AZURE_MANAGED_IDENTITY,
      accessKey: {
        label: 'an account access key',
        fields: [{ key: 'accessKey', name: 'account key', kind: 'secret', accepts: ['text'] }],
      },
      sasToken: {
        label: 'a SAS token',
        fields: [{ key: 'sasToken', name: 'SAS token', kind: 'secret', accepts: ['text'] }],
      },
      servicePrincipal: AZURE_SERVICE_PRINCIPAL,
    },
    sftp: {
      password: {
        label: 'a password',
        fields: [{ key: 'password', name: 'password', kind: 'secret', accepts: ['text'] }],
      },
      privateKey: {
        label: 'a private key',
        fields: [
          { key: 'privateKey', name: 'private key', kind: 'secret', accepts: ['private-key'] },
        ],
      },
    },
    elasticsearch: {
      none: { label: 'none', fields: [] },
      apiKey: {
        label: 'an API key',
        fields: [{ key: 'auth', name: 'API key', kind: 'secret', accepts: ['text'] }],
      },
      basic: {
        label: 'a username and password',
        fields: [
          { key: 'username', name: 'username' },
          { key: 'password', name: 'password', kind: 'secret', accepts: ['text'] },
        ],
      },
    },
    eventHubs: {
      host: AZURE_HOST,
      managedIdentity: AZURE_MANAGED_IDENTITY,
      connectionString: {
        label: 'a connection string',
        fields: [
          { key: 'connectionString', name: 'connection string', kind: 'secret', accepts: ['text'] },
        ],
      },
      servicePrincipal: AZURE_SERVICE_PRINCIPAL,
    },
    logAnalytics: {
      host: AZURE_HOST,
      managedIdentity: AZURE_MANAGED_IDENTITY,
      servicePrincipal: AZURE_SERVICE_PRINCIPAL,
    },
    iceberg: awsCredentials(
      { catalog: { label: "what the catalog vends, else each worker's credentials", fields: [] } },
      "The role to assume, with each worker's credentials, in place of what the catalog vends.",
    ),
  };

  /** The credential `d` names: the one whose required fields it carries the most of, the first on a tie, so a
   * config naming none has the first entry. */
  export function credentialOf(store: AccessKind, d: object): string {
    const carried = (c: Credential) =>
      c.fields.filter((f) => !f.optional && fields(d)[f.key] !== undefined).length;
    const choices = Object.entries(CREDENTIALS[store]);
    return choices.reduce((best, c) => (carried(c[1]) > carried(best[1]) ? c : best))[0];
  }

  /** Unsets every field `choice` has not, and names its required ones, empty until they are filled in. */
  export function setCredential(store: AccessKind, d: object, choice: string) {
    const kept = CREDENTIALS[store][choice]?.fields ?? [];
    for (const c of Object.values(CREDENTIALS[store])) {
      for (const f of c.fields)
        if (!kept.some((k) => k.key === f.key)) setField(store, d, f.key, undefined);
    }
    for (const f of kept) {
      // A blank field this choice holds as optional is unset, since the load refuses an empty one. A choice that
      // required it left it blank.
      if (!f.optional && fields(d)[f.key] === undefined) setField(store, d, f.key, '');
      else if (f.optional && fields(d)[f.key] === '') setField(store, d, f.key, undefined);
    }
  }

  /** One optional text field beside the credential: where the client reaches and how it signs in beyond the
   * credential. Absent is each one's default, so they sit under Advanced. */
  export type AccessField = { key: string; name: string; placeholder: string; help: string };

  export const ACCESS_FIELDS: Record<AccessKind, AccessField[]> = {
    s3: [
      {
        key: 'region',
        name: 'region',
        placeholder: "each worker's region",
        help: "The AWS region. Left empty, each worker's own configuration names it.",
      },
      {
        key: 'endpoint',
        name: 'endpoint',
        placeholder: 'https://s3.amazonaws.com',
        help: "An S3-compatible service's address. Left empty, AWS.",
      },
      AWS_AUTH_ENDPOINT,
    ],
    gcs: [
      {
        key: 'endpoint',
        name: 'endpoint',
        placeholder: 'https://storage.googleapis.com',
        help: "Another address, such as an emulator's. Left empty, Google's.",
      },
    ],
    azureBlob: [
      {
        key: 'endpoint',
        name: 'endpoint',
        placeholder: 'https://{account}.blob.core.windows.net',
        help: "Another address, such as Azurite's or a sovereign cloud's. Left empty, the account's own in Azure's public cloud.",
      },
      AZURE_AUTH_ENDPOINT,
    ],
    sftp: [],
    elasticsearch: [],
    eventHubs: [AZURE_AUTH_ENDPOINT],
    logAnalytics: [AZURE_AUTH_ENDPOINT],
    iceberg: [
      {
        key: 'region',
        name: 'storage region',
        placeholder: "the catalog's, else each worker's region",
        help: "The bucket's region, and with AWS signatures the catalog's when its address names none. Left empty, the region the catalog gives the table, else the one its AWS address names, else each worker's region.",
      },
      {
        key: 'endpoint',
        name: 'storage endpoint',
        placeholder: "the catalog's, else AWS",
        help: "An S3-compatible service's address. Left empty, the one the catalog gives the table, else AWS.",
      },
      AWS_AUTH_ENDPOINT,
    ],
  };

  /** For the Advanced header's marker: whether any field the Advanced half shows is set. */
  export function accessModified(store: AccessKind, d: object): boolean {
    return ACCESS_FIELDS[store].some((f) => fields(d)[f.key] !== undefined);
  }
</script>

<script lang="ts">
  import CertificatePicker from './CertificatePicker.svelte';
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import UrlField from './UrlField.svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import type { SecretRef } from './api';

  let {
    store,
    value,
    show,
    errors = {},
    help = {},
  }: {
    store: AccessKind;
    /** The config the access fields sit in, flattened. */
    value: object;
    show: 'credential' | 'advanced';
    /** Why a field cannot be saved, by its key, for a refusal the form can tell before the save. */
    errors?: Record<string, string | undefined>;
    /** What to know about a credential's field when its name does not say, by its key: what differs between the
     * forms that draw this block. */
    help?: Record<string, string | undefined>;
  } = $props();

  const optional = (v: string) => (v.trim() === '' ? undefined : v);
</script>

<!-- One required text field of an SFTP server's. -->
{#snippet serverField(key: string, label: string, about: string, placeholder = '')}
  <Field required field={key} {label}>
    {#snippet help()}{about}{/snippet}
    <input
      type="text"
      value={(fields(value)[key] as string | undefined) ?? ''}
      oninput={(e) => setField(store, value, key, e.currentTarget.value)}
      {placeholder}
    />
  </Field>
{/snippet}

{#if show === 'credential'}
  {@const choice = credentialOf(store, value)}
  {@const credentialFields = CREDENTIALS[store][choice]?.fields ?? []}
  {#if store === 'sftp'}
    <div class="pair">
      {@render serverField('host', 'host', "The server's host name or address.")}
      <Field optional field="port" label="port">
        {#snippet help()}The server's SSH port.{/snippet}
        <!-- Absent is the default port, so choosing it writes nothing. -->
        <LimitedInput
          value={fields(value).port as number | undefined}
          limit={{ min: 1, max: 65535, default: SFTP_PORT }}
          onchange={(n) => setField(store, value, 'port', n)}
        />
      </Field>
    </div>
    {@render serverField('username', 'username', 'The user it signs in as.')}
  {/if}
  <Field
    label={store === 'iceberg' ? 'storage credential' : 'credential'}
    required={store === 'sftp'}
    optional={store !== 'sftp'}
  >
    {#snippet help()}
      {#if store === 'sftp'}
        What the user signs in with: a password, or an unencrypted private key in OpenSSH's format.
      {:else if store === 'elasticsearch'}
        What the client signs in with. A cluster with security off needs none.
      {:else if store === 'iceberg'}
        What signs in to the table's storage and, with AWS signatures, to the catalog. Keep "what
        the catalog vends, else each worker's credentials" when the catalog vends credentials. Any
        other choice replaces what the catalog vends.
      {:else if store === 's3'}
        How each worker signs in to AWS. Where each worker has AWS credentials (an EC2, ECS or EKS
        role, or environment variables), keep each worker's credentials and name nothing. Pick an
        IAM role to assume a role with them. Where a worker has none, pick IAM Roles Anywhere to
        sign in with a certificate, or an access key.
      {:else}
        What each worker signs in with. Its own credentials need nothing named here.
        {#if store === 'logAnalytics'}See Microsoft's <a
            class="link"
            href="https://learn.microsoft.com/azure/azure-monitor/logs/logs-ingestion-api-overview"
            target="_blank"
            rel="noreferrer">Logs Ingestion API docs</a
          > for the role it needs.{/if}
      {/if}
    {/snippet}
    <select value={choice} onchange={(e) => setCredential(store, value, e.currentTarget.value)}>
      {#each Object.entries(CREDENTIALS[store]) as [name, c] (name)}
        <option value={name}>{c.label}</option>
      {/each}
    </select>
  </Field>
  {#if credentialFields.length > 0}
    <Nested>
      {#each credentialFields.filter((f) => shown(store, value, f.key)) as f (f.key)}
        {@const v = fields(value)[f.key]}
        {@const about = help[f.key] ?? f.help}
        {#snippet fieldHelp()}{about}{#if f.docs}{' '}See
            <a class="link" href={f.docs.href} target="_blank" rel="noreferrer">{f.docs.text}</a
            >.{/if}{/snippet}
        {#if f.kind === 'certificate'}
          <!-- The field holds '' until a certificate is chosen, so the form still shows this credential. -->
          <CertificatePicker
            bind:value={
              () => (v as string | undefined) || undefined,
              (n) => setField(store, value, f.key, n ?? '')
            }
            label={f.name}
            usableAs="signing"
            required={!f.optional}
            field={f.key}
            help={about ? fieldHelp : undefined}
          />
        {:else}
          <Field
            required={!f.optional}
            optional={f.optional}
            field={f.key}
            label={f.name}
            help={about ? fieldHelp : undefined}
          >
            {#if f.kind === 'secret'}
              <SecretRefInput
                value={v as SecretRef | undefined}
                label={f.name}
                accepts={f.accepts}
                onchange={(r) => setField(store, value, f.key, r ?? '')}
              />
            {:else}
              <input
                type="text"
                value={(v as string | undefined) ?? ''}
                oninput={(e) =>
                  setField(
                    store,
                    value,
                    f.key,
                    f.optional ? optional(e.currentTarget.value) : e.currentTarget.value,
                  )}
                placeholder={f.placeholder}
              />
            {/if}
          </Field>
        {/if}
      {/each}
    </Nested>
  {/if}
  {#if store === 'sftp'}
    {@render serverField(
      'hostKey',
      'host key',
      "The server's public key as OpenSSH writes it, without a host name: it connects to that server and no other. Copy it from the server's /etc/ssh/ssh_host_ed25519_key.pub, or from ssh-keyscan, dropping the host name it starts with.",
      'ssh-ed25519 AAAA…',
    )}
  {/if}
{:else}
  {#each ACCESS_FIELDS[store] as f (f.key)}
    {#if shown(store, value, f.key) && /endpoint$/i.test(f.key)}
      <UrlField
        field={f.key}
        label={f.name}
        bind:value={
          () => fields(value)[f.key] as string | undefined, (v) => setField(store, value, f.key, v)
        }
        sends
        optional
        mono
        error={errors[f.key] ?? null}
        placeholder={f.placeholder}
      >
        {#snippet help()}{f.help}{/snippet}
      </UrlField>
    {:else if shown(store, value, f.key)}
      <Field optional field={f.key} label={f.name} error={errors[f.key] ?? null}>
        {#snippet help()}{f.help}{/snippet}
        <input
          type="text"
          value={(fields(value)[f.key] as string | undefined) ?? ''}
          oninput={(e) => setField(store, value, f.key, optional(e.currentTarget.value))}
          placeholder={f.placeholder}
        />
      </Field>
    {/if}
  {/each}
{/if}

<style>
  input,
  select {
    font-family: var(--mono);
  }

  /* The host and its port, side by side: the port has no meaning without the host. */
  .pair {
    display: flex;
    gap: 0.8rem;
    align-items: flex-start;
  }

  .pair > :global(*) {
    flex: 1;
  }
</style>
