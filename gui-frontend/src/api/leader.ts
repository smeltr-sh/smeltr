// The leader itself: its agents, settings, Git remote, releases, certificates and documentation.

import type { AccessLevel } from '../session';
import { apiJson, json, readJson, type ApiError } from './client';
import { accountCall, type AccountRefusal } from './people';
import type { DescribedCertificate, KeyType } from './secrets';

/** Whether this leader looks for a newer release. */
export interface UpdateSettingsDto {
  check: boolean;
}

export type UpdateSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: UpdateSettingsDto | null;
};

export function getUpdateSettings(): Promise<UpdateSettingsResult> {
  return apiJson('/api/settings/updates');
}

export function putUpdateSettings(check: boolean): Promise<UpdateSettingsResult> {
  return apiJson('/api/settings/updates', json('PUT', { check }));
}

/** Looks for a newer release now, answering once the look is recorded. */
export function checkForRelease(): Promise<UpdateSettingsResult> {
  return apiJson('/api/settings/updates/check', { method: 'POST' });
}

/** Why the last sync did not leave `main` at the remote's head. */
export interface RemoteFailureDto {
  commit: string | null;
  message: string;
  /** Unix millis. */
  since: number;
}

/** The git remote this leader follows (`src/leader/remote.rs`). The token is
 * never sent back, only whether one is stored. */
export interface RemoteSettingsDto {
  /** Empty when no remote is set. */
  url: string;
  user: string;
  tokenSet: boolean;
  /** 0 is off: Sync now only. */
  pollSeconds: number;
  /** Approve pushes to the remote's main. Off, changes are merged on the host. */
  approvePushes: boolean;
  minPollSeconds: number;
  maxPollSeconds: number;
  sync: {
    /** Unix millis. */
    syncedAt: number | null;
    remoteHead: string | null;
    failure: RemoteFailureDto | null;
  };
}

export type RemoteSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: RemoteSettingsDto | null;
};

export function getRemoteSettings(): Promise<RemoteSettingsResult> {
  return apiJson('/api/settings/git-remote');
}

/** `token` undefined keeps the stored one; empty removes it. An empty `url`
 * disconnects the remote and forgets its token. */
export function putRemoteSettings(req: {
  url: string;
  user: string;
  token?: string;
  pollSeconds: number;
  approvePushes: boolean;
}): Promise<RemoteSettingsResult> {
  return apiJson('/api/settings/git-remote', json('PUT', req));
}

export function syncRemote(): Promise<RemoteSettingsResult> {
  return apiJson('/api/settings/git-remote/sync', { method: 'POST' });
}

// -- agents -------------------------------------------------------------------
//
// The leader's agent, acting for a person within their agent permissions (`api/agents.rs`).

/** What a person lets their own agent use: up to `default` in each area and the level `areas` names in the ones it
 * names, and with `administrator` the administrator role, when the person holds it. The agent holds the lower of
 * this and what the person holds. */
export type AgentPermissionsDto = {
  administrator: boolean;
  default: AccessLevel;
  areas: Record<string, AccessLevel>;
};

export function getAgentPermissions(): Promise<AgentPermissionsDto> {
  return readJson('/api/me/agent-permissions');
}

export function putAgentPermissions(
  permissions: AgentPermissionsDto,
): Promise<AgentPermissionsDto | AccountRefusal> {
  return accountCall('/api/me/agent-permissions', json('PUT', permissions));
}

/** What a person tells their own agent to do in every conversation, and what the administrator tells everyone's. */
export type AgentInstructionsDto = {
  instructions: string;
  administratorInstructions: string;
};

export function getAgentInstructions(): Promise<AgentInstructionsDto> {
  return readJson('/api/me/agent-instructions');
}

export function putAgentInstructions(instructions: string): Promise<{ ok: true } | AccountRefusal> {
  return accountCall('/api/me/agent-instructions', json('PUT', { instructions }));
}

// -- what belongs to the leader rather than to a person ----------------------

/** The General tab of Admin -> System: this leader's own build. */
export interface SystemInfoDto {
  smeltrVersion: string;
  /** The release this build is, `1.2.0`; absent on any other build. */
  release?: string;
  /** The newest published release, when it is newer than this one. */
  newerRelease?: { release: string; url: string };
  /** The last look for a newer release: when, and why it failed if it did. Absent until the first, and on a build
   * that is no release. */
  releaseCheck?: { checkedAt: number; failure?: string };
  /** The SASL mechanisms this leader's build can select. A form offering
   * one that is not here would be offering a save the leader refuses. */
  saslMechanisms?: string[];
  /** The librdkafka properties a save refuses, each with why smeltr owns it. */
  kafkaReserved?: Record<string, string>;
  /** The librdkafka properties a save refuses beside a connector's own TLS settings. */
  kafkaTlsProps?: string[];
}

export function getSystemInfo(): Promise<SystemInfoDto> {
  return readJson('/api/system');
}

/** What this leader's build can do with a Kafka client: the SASL mechanisms it can select, the properties a save
 * refuses, each with why smeltr owns it, and those it refuses beside the TLS settings. */
export interface KafkaFacts {
  mechanisms: string[];
  reserved: Map<string, string>;
  tlsProps: Set<string>;
}

/** What this leader's build can do with a Kafka client, for a source's or destination's form. A failure offers none
 * rather than failing the form: no mechanism is offered that the save would refuse, and a property the form lets
 * through is still refused by the save. */
export function kafkaFacts(): Promise<KafkaFacts> {
  return getSystemInfo()
    .then((info) => ({
      mechanisms: info.saslMechanisms ?? [],
      reserved: new Map(Object.entries(info.kafkaReserved ?? {})),
      tlsProps: new Set(info.kafkaTlsProps ?? []),
    }))
    .catch(() => NO_KAFKA_FACTS);
}

/** What a form knows of Kafka before the leader has answered, or when it cannot. */
export const NO_KAFKA_FACTS: KafkaFacts = {
  mechanisms: [],
  reserved: new Map(),
  tlsProps: new Set(),
};

/** The Sessions tab of Admin -> System. Seconds on the wire; the form
 * converts to the minutes and hours a person thinks in. The bounds come from
 * the leader so the form does not restate them and drift. */
export interface SessionSettingsDto {
  idleSeconds: number;
  absoluteSeconds: number;
  minSeconds: number;
  maxSeconds: number;
}

export function getSessionSettings(): Promise<SessionSettingsDto> {
  return readJson('/api/settings/sessions');
}

export function putSessionSettings(
  idleSeconds: number,
  absoluteSeconds: number,
): Promise<SessionSettingsDto | AccountRefusal> {
  return accountCall('/api/settings/sessions', json('PUT', { idleSeconds, absoluteSeconds }));
}

/** The Single sign-on tab of Admin -> Accounts (`api/oidc.rs`). The client
 * secret is never sent back, only whether one is stored. */
export interface OidcSettingsDto {
  enabled: boolean;
  issuer: string;
  clientId: string;
  clientSecretSet: boolean;
  groupsClaim: string;
  /** What the administrator registers at the provider as the sign-in redirect. */
  redirectUri: string;
}

export type OidcSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: OidcSettingsDto | null;
};

export function getOidcSettings(): Promise<OidcSettingsResult> {
  return apiJson('/api/settings/oidc');
}

/** `clientSecret` undefined keeps the stored one, which the leader forgets on
 * its own when the issuer or client id changes. */
export function putOidcSettings(req: {
  enabled: boolean;
  issuer: string;
  clientId: string;
  clientSecret?: string;
  groupsClaim: string;
}): Promise<OidcSettingsResult | AccountRefusal> {
  return accountCall('/api/settings/oidc', json('PUT', req));
}

/** Which API the model endpoint speaks: Anthropic's Messages API, OpenAI's, or another service that speaks
 * OpenAI's. */
export type ModelProvider = 'anthropic' | 'openai' | 'openai-compatible';

/** The AI agents tab of Admin -> System (`api/agents.rs`). The API key is never sent back, only whether
 * one is stored. */
export interface AgentSettingsDto {
  enabled: boolean;
  provider: ModelProvider;
  endpoint: string;
  model: string;
  apiKeySet: boolean;
  /** How many days a conversation nobody adds to is kept. */
  keepDays: number;
  /** The tokens the model's context holds. */
  contextTokens: number;
  /** What the administrator tells every person's agent to do. */
  instructions: string;
  /** The sites whose pages agents may read, by host name. */
  sites: string[];
}

export type AgentSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: AgentSettingsDto | null;
};

export function getAgentSettings(): Promise<AgentSettingsResult> {
  return apiJson('/api/settings/agent');
}

/** `apiKey` undefined keeps the stored one, which the leader forgets on its own when the provider or endpoint
 * changes. */
export function putAgentSettings(req: {
  enabled: boolean;
  provider: ModelProvider;
  endpoint: string;
  model: string;
  apiKey?: string;
  keepDays?: number;
  contextTokens?: number;
  instructions?: string;
  sites?: string[];
}): Promise<AgentSettingsResult | AccountRefusal> {
  return accountCall('/api/settings/agent', json('PUT', req));
}

/** An authority being moved to. Workers are given it beside the one this leader
 * signs under today; nothing is signed under it until the leader cuts over. */
/** Where a served certificate comes from: this leader's own authority, an upload, or an order from a
 * certificate authority over ACME. */
export type CertificateSource = 'own' | 'upload' | 'acme';

export interface RotationDto {
  incoming: DescribedCertificate;
  startedMillis: number;
  /** When this leader signs under `incoming` on its own, whether or not the
   * fleet has taken it by then. */
  deadlineMillis: number;
  /** The latest `deadlineMillis` can move to. */
  latestDeadlineMillis: number;
  /** What the cutover puts in force: another authority of the leader's own,
   * an uploaded certificate, or the leader's own again. */
  installs: 'nextKey' | 'supplied';
  /** Where that comes from. */
  source: CertificateSource;
  /** Workers that verify this leader by an authority their operator gave
   * them, and so take none from it. The cutover does not wait for them. */
  notFollowing: string[];
  /** Each worker the cutover waits for, and whether it holds `incoming` yet. */
  workers: { id: string; holdsIncoming: boolean }[];
}

export interface CertificatesDto {
  /** Whether this leader terminates TLS itself. False behind a proxy, where the
   * certificate a browser checked belongs to the proxy, not to this process. */
  servingTls: boolean;
  /** What a worker must be given to verify this leader. `null` with no TLS here. */
  authority: DescribedCertificate | null;
  /** What a browser and a worker are shown. `null` with no TLS here. */
  served: DescribedCertificate | null;
  /** Whether an operator supplied what is being served. */
  supplied: boolean;
  source: CertificateSource;
  /** The list entry served, where one is. */
  entry: string | null;
  /** The names this leader answers to. A supplied certificate covers at least one. */
  names: string[];
  /** The name the worker inside this leader reaches it by, where one runs. A supplied certificate covers it. */
  workerName: string | null;
  /** Set while the entry above is not what clients are shown: a start could not serve it, so this leader serves
   * its own until a certificate is served again. Says why, and what to do. */
  unserved: string | null;
  /** Set while this leader is rotating to a new authority. */
  rotation: RotationDto | null;
}

export function getCertificates(): Promise<CertificatesDto> {
  return readJson('/api/settings/tls');
}

/** The authority's own download URL. A plain link rather than a fetch: the
 * browser names the file and puts it where downloads go. Ungated, because a
 * worker holding an enrollment code fetches the same bytes with no session. */
export const AUTHORITY_URL = '/api/worker/authority';

/** The certificate this leader issues itself and serves unless another is chosen (`tls::OWN_ENTRY`). */
export const OWN_CERTIFICATE = 'leader';

/** Serves the certificate `name` from the list. */
export function putCertificate(name: string): Promise<CertificatesDto | AccountRefusal> {
  return accountCall('/api/settings/tls', json('PUT', { certificate: name }));
}

/** How long a rotation may wait for the fleet, mirroring
 * `api::certificates::MOST_WAIT_HOURS`. The leader is the authority; this
 * keeps the input from offering an hour count it would refuse anyway. */
export const ROTATION_WAIT_HOURS = { min: 1, max: 14 * 24 };

/** Supported lifetimes for a newly minted authority. */
export const AUTHORITY_VALIDITY_DAYS = [365, 3 * 365, 5 * 365, 10 * 365, 20 * 365] as const;

/** Mints a new authority with the selected lifetime and publishes it beside the
 * one this leader signs under today. Nothing served changes yet. */
export function beginRotation(
  waitHours: number,
  authorityValidityDays: number,
  keyType: KeyType,
): Promise<CertificatesDto | AccountRefusal> {
  return accountCall(
    '/api/settings/tls/rotation',
    json('POST', { waitHours, authorityValidityDays, keyType }),
  );
}

/** Signs under the incoming authority now. A worker that has not yet taken it
 * stops being able to verify this leader. `incoming` is the fingerprint of the
 * incoming root the page showed: the leader refuses unless that rotation is the open one. */
export function cutOverRotation(incoming: string): Promise<CertificatesDto | AccountRefusal> {
  return accountCall('/api/settings/tls/rotation/cutover', json('POST', { incoming }));
}

/** Moves when the open rotation cuts over without the fleet. `incoming` as for
 * `cutOverRotation`. */
export function setRotationDeadline(
  incoming: string,
  deadlineMillis: number,
): Promise<CertificatesDto | AccountRefusal> {
  return accountCall(
    '/api/settings/tls/rotation/deadline',
    json('PUT', { incoming, deadlineMillis }),
  );
}

/** Drops the incoming authority. This leader keeps serving what it serves today.
 * `incoming` as for `cutOverRotation`. */
export function abandonRotation(incoming: string): Promise<CertificatesDto | AccountRefusal> {
  return accountCall('/api/settings/tls/rotation', json('DELETE', { incoming }));
}

/** The ACME settings, and what the last order left. */
export interface AcmeDto {
  enabled: boolean;
  directory: string;
  contact: string;
  names: string[];
  challenge: AcmeChallenge;
  authority: string;
  eabKeyId: string;
  /** Whether an external account HMAC key is stored. The key itself is never sent back. */
  eabHmacSet: boolean;
  dnsProvider: AcmeDnsProvider;
  /** The type of the key of each order's certificate. */
  keyType: KeyType;
  /** Whether a Cloudflare API token is stored. The token itself is never sent back. */
  cloudflareTokenSet: boolean;
  /** Where this leader answers an authority's HTTP-01 challenge. */
  httpPort: number;
  /** The dates of the certificate the last order stored. `null` before any. */
  notAfterMillis: number | null;
  renewAfterMillis: number | null;
  lastAttemptMillis: number | null;
  lastError: string | null;
  /** How long an order may take before the leader gives up on it, by challenge. */
  orderWithinSecs: Record<AcmeChallenge, number>;
  /** The order running now, and the step it is on. */
  ordering: { step: AcmeStep; sinceMillis: number } | null;
}

/** Where a running order is (`leader::acme::Step`). */
export type AcmeStep =
  'queued' | 'account' | 'proving' | 'publishing' | 'propagating' | 'validating' | 'installing';

export type AcmeChallenge = 'tls-alpn-01' | 'http-01' | 'dns-01';

/** Who publishes a DNS-01 record. */
export type AcmeDnsProvider = 'cloudflare';

export interface AcmeSettings {
  enabled: boolean;
  directory: string;
  contact: string;
  names: string[];
  challenge: AcmeChallenge;
  authority: string;
  eabKeyId: string;
  /** `null` keeps the stored key; empty removes it. */
  eabHmac: string | null;
  dnsProvider: AcmeDnsProvider;
  keyType: KeyType;
  /** `null` keeps the stored token; empty removes it. */
  cloudflareToken: string | null;
}

/** The directories the page offers by name. Any other is typed as a URL. */
export const ACME_DIRECTORIES = [
  {
    value: 'https://acme-v02.api.letsencrypt.org/directory',
    label: "Let's Encrypt",
    terms: 'https://letsencrypt.org/repository/',
  },
] as const;

export function getAcme(): Promise<AcmeDto> {
  return readJson('/api/settings/tls/acme');
}

export function putAcme(settings: AcmeSettings): Promise<AcmeDto | AccountRefusal> {
  return accountCall('/api/settings/tls/acme', json('PUT', settings));
}

/** Begins ordering a certificate from the authority the settings name, served once issued: at once under the
 * root in force, else as the switch an upload under another root begins. Answers the settings with the step the
 * order is on; one already running goes on instead. */
export function orderAcme(): Promise<AcmeDto | AccountRefusal> {
  return accountCall('/api/settings/tls/acme/order', {
    method: 'POST',
  });
}

/** Narrows a call's answer to the refusal side. */
export function refused<T extends object>(result: T | AccountRefusal): result is AccountRefusal {
  return 'status' in result && 'error' in result;
}

/** One of the caller's conversations with their agent (`api/chat.rs`). */
export interface ConversationSummaryDto {
  id: string;
  title: string;
  createdAt: number;
  updatedAt: number;
  running: boolean;
}

/** What was said, asked and answered in a conversation, in order. */
export type ConversationItem =
  | { kind: 'message'; text: string }
  /** Where the person was when they said the message after it. */
  | { kind: 'page'; trail: string[] }
  | { kind: 'answer'; text: string }
  | {
      kind: 'call';
      id: string;
      input: { method?: string; path?: string; query?: Record<string, string>; body?: unknown };
    }
  | { kind: 'result'; callId: string; output: string; isError: boolean }
  | { kind: 'unreadable'; error: string }
  /** Where the agent's reading begins again: from this summary, or from nothing where it was cleared. */
  | { kind: 'fresh'; summary: string | null }
  /** Where the provider summarized what is before, in a summary it does not show. */
  | { kind: 'compacted' };

export interface ConversationDto extends ConversationSummaryDto {
  /** How the last turn ended: `answered`, `stopped` or `rounds`. */
  ended: 'answered' | 'stopped' | 'rounds' | null;
  error: string | null;
  items: ConversationItem[];
  /** What its last answer was made with, so the next message starts from them. */
  model?: string;
  effort?: Effort;
  /** How much of its model's context the last request filled, in tokens. */
  context?: { used: number; window: number };
  /** While a turn runs, the answer its model is writing, so far. */
  writing?: string;
  /** How many turns the conversation holds. */
  turns: number;
}

/** How hard the model works at an answer. Unset, the provider's default. */
export type Effort = 'low' | 'medium' | 'high' | 'xhigh' | 'max';

/** A model the stored key reaches. Only Anthropic says how much it holds and which efforts it takes. */
export interface AgentModelDto {
  id: string;
  name: string;
  contextTokens?: number;
  efforts?: Effort[];
}

/** The models the agent may answer with, and the one the administrator set, which a new conversation starts
 * from. */
export function listAgentModels(): Promise<
  { models: AgentModelDto[]; default: string } | AccountRefusal
> {
  return accountCall('/api/agent/models', { method: 'GET' });
}

/** What a message is answered with: the model and effort picked for it, or the conversation's last. */
export interface Asked {
  model?: string;
  effort?: Effort;
  page?: AgentPage;
}

/** The page a person was on when they said something, which tells what "this" means. */
export interface AgentPage {
  /** The page's breadcrumb labels, outermost first. */
  trail: string[];
  hash: string;
  /** The area the GUI was set to. */
  area: string;
  /** The branch the GUI was set to. */
  branch: string;
}

/** Where one conversation, or what is under it, is read and changed. */
function conversationPath(id: string, under = ''): string {
  return `/api/agent/conversations/${encodeURIComponent(id)}${under}`;
}

export function listConversations(): Promise<
  { conversations: ConversationSummaryDto[] } | AccountRefusal
> {
  return accountCall('/api/agent/conversations', { method: 'GET' });
}

/** The conversation with the items of its turns after the first `since`, and how many turns it holds. */
export function getConversation(
  id: string,
  since: number,
): Promise<{ conversation: ConversationDto } | AccountRefusal> {
  return accountCall(conversationPath(id, `?since=${since}`), { method: 'GET' });
}

export function startConversation(
  message: string,
  asked: Asked = {},
): Promise<{ id: string } | AccountRefusal> {
  return accountCall('/api/agent/conversations', json('POST', { message, ...asked }));
}

export function sendToConversation(
  id: string,
  message: string,
  asked: Asked = {},
): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id, '/messages'), json('POST', { message, ...asked }));
}

export function stopConversation(id: string): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id, '/stop'), { method: 'POST' });
}

/** Begin the agent's reading of the conversation again: from a summary of it the model writes, or from nothing.
 * A summary is written in the background, like a turn. */
export function restartConversation(
  id: string,
  summarize: boolean,
): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id, '/context'), json('POST', { summarize }));
}

export function deleteConversation(id: string): Promise<object | AccountRefusal> {
  return accountCall(conversationPath(id), { method: 'DELETE' });
}

// -- the docs ---------------------------------------------------------------

/** One heading's Markdown, or the page's opening (`level` 1, no `id`). */
export interface DocsSectionDto {
  id: string;
  level: number;
  heading: string;
  text: string;
}

export interface DocsPageDto {
  path: string;
  title: string;
  sections: DocsSectionDto[];
}

export function docsPage(path: string): Promise<DocsPageDto> {
  return readJson(`/api/docs/page?whole=true&path=${encodeURIComponent(path)}`);
}
