// The workers, the worker groups, what the leader warns of, and the settings of all of them.

import type { Weight } from '../errors.svelte';
import { configRead, configWrite, type Base } from './branch';
import { apiJson, json, readJson, type ApiError, type SaveConflict } from './client';

/** Which catalog entry raised a warning (`src/leader/warnings.rs`). The catalog is
 * fixed, so a reader switches on this and a new entry is a type error rather than a
 * blank label. */
export type WarningCondition =
  | 'workerSilent'
  | 'workerNeverHeartbeated'
  | 'sourceBlocked'
  | 'sourceRefused'
  | 'sourceWaiting'
  | 'sourceUnreachable'
  | 'destinationRefusing'
  | 'destinationUnreachable'
  | 'lagClimbing'
  | 'destinationMemoryBound'
  | 'sourceRowsBelow'
  | 'sourceRowsAbove'
  | 'sendersBelow'
  | 'groupNotDeployed'
  | 'workerNotDeployingItsTarget'
  | 'workerOnAnotherBuild'
  | 'workerMemoryHigh'
  | 'workerCpuHigh'
  | 'authorityExpiring'
  | 'authorityAging'
  | 'enrollmentCodeNamesOutgoingAuthority'
  | 'certificateExpiring'
  | 'workerLoggedWarnings'
  | 'deployHeld'
  | 'remoteNotFollowed'
  | 'deployDoesNotLoad'
  | 'deployFailsTests'
  | 'deployBreaksSchemas'
  | 'declaredFieldFailing'
  | 'declaredFieldGone'
  | 'streamUnrouted'
  | 'newerRelease'
  | 'workerOnAnotherRelease'
  | 'secretsKeyUnusable'
  | 'secretNeedsValue'
  | 'acmeRenewalFailing'
  | 'leaderCertificateRunningOut'
  | 'issuedCertificateNotRenewed'
  | 'apiKeyExpiring'
  | 'alertChannelFailing';

/** *Failed*: the thing is not doing its job. *Warning*: it works and something is off. *Info*: a fact worth
 * knowing that asks nothing; the views that judge health leave it out, and the Issues page asks for it
 * (`listWarnings({ info: true })`). */
export type WarningSeverity = 'failed' | 'warning' | 'info';

/** A named condition about one object, derived fresh by the leader on every poll. Nothing
 * stores it and nothing acknowledges it: it is gone when its fact is. */
export interface WarningDto {
  condition: WarningCondition;
  subjectKind:
    | 'source'
    | 'destination'
    | 'worker'
    | 'group'
    | 'leader'
    | 'enrollmentCode'
    | 'pipeline'
    | 'secret'
    | 'certificate'
    | 'apiKey';
  /** Unique only within `group`, not fleet-wide -- a worker's own id is the exception. */
  subjectId: string;
  /** What a reader calls the subject, where that is not `subjectId`: a pipeline's name, or the
   * account that holds a key. */
  subjectName?: string;
  /** Which group this is about, or null where there is none to report -- an enrolled worker
   * that never heartbeated has never said which group it belongs to. */
  group: string | null;
  severity: WarningSeverity;
  /** When the condition began, or null where the leader cannot know -- an enrolled worker
   * that never heartbeated may have just enrolled, or been quiet since before a restart. */
  sinceMillis: number | null;
  message: string;
  /** The class and type of the log line a `workerLoggedWarnings` is about: one worker raises
   * it once per class and type. Absent on every other condition, and `class` on a library's
   * line said outside any span. */
  class?: string;
  type?: string;
  /** The area whose bundle declares a pipeline subject: `shared` or its group. Absent on every
   * other subject, and where the deployed commit does not say. */
  area?: string;
  /** When the senders a `sendersBelow` names went below normal: one source raises it once for each
   * reading senders crossed on. Absent on every other condition. */
  crossedMillis?: number;
  /** An editor said this `sourceRowsBelow` was normal, so the level it reads is
   * being learned and it ends once it is. Absent on every other condition. */
  saidNormal?: boolean;
}

/** What a reader scans before the sentence. */
export function conditionLabel(condition: WarningCondition): string {
  switch (condition) {
    case 'workerSilent':
      return 'Worker silent';
    case 'workerNeverHeartbeated':
      return 'Never heartbeated';
    case 'sourceBlocked':
      return 'Source blocked';
    case 'sourceRefused':
      return 'Blocked by destination refusals';
    case 'sourceWaiting':
      return 'Waiting on destination';
    case 'sourceUnreachable':
      return 'Source error';
    case 'destinationRefusing':
      return 'Refusing writes';
    case 'destinationUnreachable':
      return 'Destination unreachable';
    case 'lagClimbing':
      return 'Lag climbing';
    case 'destinationMemoryBound':
      return 'Held back by memory';
    case 'sourceRowsBelow':
      return 'Rows below normal';
    case 'sourceRowsAbove':
      return 'Rows above normal';
    case 'sendersBelow':
      return 'Senders below normal';
    case 'groupNotDeployed':
      return 'Worker group not deployed';
    case 'workerNotDeployingItsTarget':
      return 'Not deploying its target';
    case 'workerOnAnotherBuild':
      return 'On another build';
    case 'workerMemoryHigh':
      return 'Memory near its limit';
    case 'workerCpuHigh':
      return 'CPU near its limit';
    case 'authorityExpiring':
      return 'Authority expiring';
    case 'authorityAging':
      return 'Authority running out';
    case 'enrollmentCodeNamesOutgoingAuthority':
      return 'Enrollment code names the outgoing authority';
    case 'certificateExpiring':
      return 'Certificate expiring';
    case 'workerLoggedWarnings':
      return 'Logged a warning';
    case 'deployHeld':
      return 'Deploy held';
    case 'remoteNotFollowed':
      return 'Remote not followed';
    case 'deployDoesNotLoad':
      return 'Deployed config does not load';
    case 'deployFailsTests':
      return 'Test failing';
    case 'deployBreaksSchemas':
      return 'Rows do not fit a schema';
    case 'declaredFieldFailing':
      return 'Field not its declared type';
    case 'declaredFieldGone':
      return 'Field no longer arriving';
    case 'streamUnrouted':
      return 'Stream unrouted';
    case 'newerRelease':
      return 'Newer release';
    case 'workerOnAnotherRelease':
      return 'On another release';
    case 'secretsKeyUnusable':
      return 'Secrets encryption key unusable';
    case 'secretNeedsValue':
      return 'Secret or certificate needs a new value';
    case 'acmeRenewalFailing':
      return 'ACME renewal failing';
    case 'leaderCertificateRunningOut':
      return 'Leader certificate running out';
    case 'issuedCertificateNotRenewed':
      return 'Certificate not renewed';
    case 'apiKeyExpiring':
      return 'API key expiring';
    case 'alertChannelFailing':
      return 'Alert channel failing';
  }
}

/** The catalog the caller sees. Info entries come only with `info`: every view that judges health reads without
 * it, so info can never make anything look unhealthy. */
export async function listWarnings(opts: { info?: boolean } = {}): Promise<WarningDto[]> {
  const url = opts.info ? '/api/warnings?info=true' : '/api/warnings';
  return (await readJson<{ warnings: WarningDto[] }>(url)).warnings;
}

// -- the fleet's workers (`src/leader/mod.rs`, served by the leader) --------

export type PartitionRef = { topic: string; partition: number };

export type MetricValueDto =
  | { kind: 'counter'; value: number }
  | { kind: 'float_counter'; value: number }
  | { kind: 'gauge'; value: number };

export type MetricSampleDto = { metric: string; labels: [string, string][]; value: MetricValueDto };

/** What a reporting thread does. Each stage is sized by something the
 * others cannot influence, so a worker's thread count is three numbers.
 * `worker` is the process itself, not a thread: a worker with nothing
 * deployed reports it alone, so it learns a directive, and a deployed one
 * reports its deployment-wide gauges under it. `null` is no thread either:
 * the report has samples that name none of the worker's running threads. */
export type ThreadKind = 'reader' | 'transform' | 'egress' | 'worker';

/** What a worker process is spending against what it is allowed to run in, as reported on its
 * most recent heartbeat. Worker-level, like `commit`: repeated onto every thread the same way.
 * `cpuPercent` is `null` on a worker's first heartbeat -- a rate needs a previous reading. A
 * `Limited` flag true means the matching `Bytes`/`Percent` figure is measured against a real
 * container limit; false means it is measured against the whole host instead. */
/** What a worker's supervisor says it is doing. Only what the GUI reads is typed here. */
export type Supervising = {
  /** Every receiver the running deployment reads, and where it listens. Absent while nothing runs. */
  listens?: Listening[];
  /** The name the worker's host goes by. Absent where the host would not say. */
  hostName?: string;
};

/** One receiver's address, as its worker listens on it. */
export type Listening = {
  source: string;
  transport: 'tcp' | 'udp';
  /** `ip:port`, `[ip]:port` for IPv6. An unspecified IP is every address of the host. */
  address: string;
};

export type ResourceReport = {
  cpuPercent: number | null;
  /** How many cores `cpuPercent` is a percentage of. Fractional under a container quota, which is
   * what a k8s `cpu: 500m` limit is. Absent from a worker older than this field. */
  cpuLimitCores?: number;
  cpuLimited: boolean;
  memoryUsedBytes: number;
  memoryLimitBytes: number | null;
  memoryLimited: boolean;
  /** Free and total bytes of the filesystem under this worker's state directory -- the one volume
   * a worker owns. Absent from a worker older than these fields, and from one whose filesystem
   * would not answer. */
  diskFreeBytes?: number;
  diskTotalBytes?: number;
  /** How many files the worker may hold open. Absent from a worker older than this field, and where the
   * platform sets no such limit. */
  openFileLimit?: number;
  /** How many connections the worker's receivers may hold together. Absent from a worker older than this field. */
  connectionBudget?: number;
};

/** One worker thread as last heartbeated. `lastSeenMillisAgo` is the only
 * liveness signal: the leader keeps no online flag. `stopAfterUnreachableSecs`
 * is a worker startup setting (`smeltr.toml`), reported on every heartbeat and
 * repeated onto each thread the same way `groupId` already is -- one worker's
 * threads always agree with each other, but two workers in the same group can
 * disagree. `null` covers both "reported no limit" and "never heartbeated". */
export type ThreadHealth = {
  workerId: string;
  threadId: string;
  groupId: string;
  kind: ThreadKind | null;
  partitionsOwned: PartitionRef[];
  lastSeenMillisAgo: number;
  stopAfterUnreachableSecs: number | null;
  /** The commit whose bundle this worker reported running. `null` from a
   * worker running nothing: one that has not deployed yet, or whose
   * deployment stopped. Not read off `main` -- a worker that refused a
   * commit keeps running the one before it, and only it knows which. */
  commit: string | null;
  /** This worker's own build, as reported on its most recent heartbeat. Absent from a worker older than
   * this field. */
  smeltrVersion?: string;
  /** The release that build is, `1.2.0`. Absent on any other build, and from a worker older than this field. */
  release?: string;
  /** Absent from a worker older than this field. */
  resources?: ResourceReport;
  /** What this worker's supervisor says it is doing. Absent from a worker older than this field. */
  supervising?: Supervising;
  /** When this worker said it was stopping, where that is the last thing it
   * said. Absent from a worker that has said anything else since. */
  stoppedAtMillis?: number;
  metrics: MetricSampleDto[];
};

/** The groups the fleet runs that the person views. */
export async function liveGroups(): Promise<WorkerGroupDto[]> {
  const { groups } = await readJson<{ groups: WorkerGroupDto[] }>(
    '/api/worker-groups?deployed=true',
  );
  return groups;
}

/** A worker group as the repository holds it (`api::worker_groups::WorkerGroupOut`):
 * exists whether or not any thread reports into it. What it runs is not
 * stored: every group runs `main`'s head. */
export type WorkerGroupDto = {
  id: string;
  name: string;
  /** `true` once `main` holds this group's subtree, which is what makes it
   * real and live (design doc, Control plane). `false` is a group created on a branch
   * and not yet deployed. */
  deployed: boolean;
  /** The hue the group is drawn in, in degrees. Assigned when the group is
   * created and changed by an admin, so it is the group's own and never moves
   * under it. Absent on a group made before hues existed -- `scope.ts` gives
   * that one a slot. */
  hue?: number;
};

/** A worker credential. Every worker that has ever enrolled has one,
 * revoked or not, whether or not it is heartbeating. */
/** What a worker being gone means to the leader, from the enrollment code that brought it in.
 * `permanent`: missed until it comes back or is revoked. `ephemeral`: forgotten. */
export type WorkerKind = 'permanent' | 'ephemeral';

/** What an operator can ask of a worker, which it takes on its next heartbeat. */
export type DirectiveAction = 'restart' | 'shutdown';

/** Where a worker stands, by the leader's own rule, the one `workerSilent` is raised on. */
export type WorkerStatus = 'revoked' | 'online' | 'silent' | 'neverHeartbeated' | 'stopped';

export type WorkerDto = {
  workerId: string;
  revoked: boolean;
  /** Absent only where the roster has no entry for a worker that is heartbeating. */
  kind?: WorkerKind;
  status: WorkerStatus;
  /** Its threads in the groups the person views, by thread id. */
  threads: ThreadHealth[];
  /** What it can be asked now; absent unless the worker is online and takes directives. */
  accepts?: DirectiveAction[];
  /** What it has been asked and has not yet taken. */
  asked?: DirectiveAction;
};

// -- fleet management (`src/leader/mod.rs`, worker groups via
//    `src/leader/api/worker_groups.rs`) --------------------------------
//
// Enrollment codes and revocation act on the fleet itself -- unbranched, and
// gated by the same operator cookie as everything else under `/api`. A worker
// group is different: it is a manifest in the config repository (design
// doc, Control plane), so listing and creating one names the branch,
// through `branched()` -- never an area, since a group's own id is its area
// (`api::worker_groups::create_group_in`) and listing reads the whole tree.

/** What a worker-revoking call answers. */
export type AdminActionResult = { ok: boolean; errors: ApiError[] };

export interface ListWorkerGroupsResult {
  ok: boolean;
  errors: ApiError[];
  groups: WorkerGroupDto[];
  /** `shared`'s hue, in degrees. Absent where nothing has been chosen for it. */
  sharedHue?: number;
  /** The commit this list read the branch at. */
  commit?: string;
}

/** Every group the branch being edited holds, each marked `deployed` when `main` holds it too. */
export function listWorkerGroups(): Promise<ListWorkerGroupsResult> {
  return configRead('/api/worker-groups');
}

export interface CreateWorkerGroupResult {
  ok: boolean;
  errors: ApiError[];
  /** The commit this produced. Absent when the create was refused. */
  commit?: string;
  /** Present when the branch moving underneath it is why. */
  conflict?: SaveConflict;
}

/** Writes the group's manifest on the branch being edited. Does not open a
 * change -- the group is not live until one carrying it deploys (design
 * doc, Control plane). */
/** `hue` is the group's color in degrees; omitted takes the first default no
 * group holds. */
export function createWorkerGroup(
  id: string,
  name: string,
  base: Base,
  hue?: number,
): Promise<CreateWorkerGroupResult> {
  return configWrite(
    '/api/worker-groups',
    json('POST', { id, name, ...(hue === undefined ? {} : { hue }) }),
    base,
  );
}

/** Renames an existing group. A config write on a branch like any other, so
 * it is live once a change carrying it deploys. Creating and renaming are
 * separate calls because an id that is taken and an id that is free need
 * different answers. */
export function updateWorkerGroup(
  id: string,
  name: string,
  base: Base,
): Promise<CreateWorkerGroupResult> {
  return configWrite(
    `/api/worker-groups/${encodeURIComponent(id)}`,
    json('PUT', { name }),
    base,
    // Refused beside the name being edited.
    'quiet',
  );
}

/** Removes an existing group. A config write on a branch like any other. It
 * goes live once a change carrying it deploys, and the commit can be
 * reverted like any other. It does not touch workers: once it deploys, one
 * still running under this id has nothing to run and stops its pipelines
 * until it is moved to another group or shut down. */
export function deleteWorkerGroup(id: string, base: Base): Promise<CreateWorkerGroupResult> {
  return configWrite(`/api/worker-groups/${encodeURIComponent(id)}`, { method: 'DELETE' }, base);
}

export type SetGroupHueResult = { ok: boolean; errors: ApiError[] };

/** Sets `id`'s color, in degrees. Immediate: unlike every other worker-group
 * write, this is not a config write and needs no branch or deploy -- valid
 * for any id, including `SHARED_SCOPE`. */
export function updateGroupHue(id: string, hue: number): Promise<SetGroupHueResult> {
  return apiJson(`/api/worker-groups/${encodeURIComponent(id)}/hue`, json('PUT', { hue }), 'quiet');
}

/** An enrollment code, as it is shown the once. The leader keeps only the hash
 * of what is inside `value`, so there is no reading it back. */
export interface MintedEnrollmentCode {
  id: string;
  /** The whole pasteable value: the secret and the authority to verify the
   * leader with, together. */
  value: string;
  groupId: string;
  kind: WorkerKind;
  /** `null`: no expiry of its own. */
  expiresAtMillis: number | null;
  /** `null`: no cap on how many workers it brings in. */
  maxUses: number | null;
}

export type MintEnrollmentCodeResult = {
  ok: boolean;
  errors: ApiError[];
  code: MintedEnrollmentCode | null;
};

/** What to mint. A permanent enrollment code names how many workers it brings in
 * and for how long; an ephemeral one has no cap and no expiry, and names neither. */
export type MintEnrollmentCodeRequest =
  | { groupId: string; kind: 'permanent'; maxUses: number; lifetimeHours: number }
  | { groupId: string; kind: 'ephemeral' };

export function mintEnrollmentCode(
  request: MintEnrollmentCodeRequest,
): Promise<MintEnrollmentCodeResult> {
  return apiJson('/api/enrollment-codes', json('POST', request));
}

/** An enrollment code that can still be used, or that brought in a worker the leader still has. */
export interface EnrollmentCodeDto {
  id: string;
  groupId: string;
  mintedBy: string;
  mintedAtMillis: number;
  kind: WorkerKind;
  /** `null`: no expiry of its own. */
  expiresAtMillis: number | null;
  /** `null`: no cap on how many workers it brings in. */
  maxUses: number | null;
  uses: number;
  /** The workers it brought in. When an enrollment code leaks, this is what to revoke. */
  usedBy: string[];
  /** When an operator withdrew it. Set means it brings nobody else in, whatever
   * its other dates say. */
  withdrawnAtMillis: number | null;
  /** Which authority it names, and so how long it goes on bringing a worker in.
   * `served`: the one the leader serves under and will still serve under once any
   * open rotation finishes. `untilCutover`: the one being rotated away from -- it
   * works until the cutover. `replaced`: one the leader has
   * already stopped serving under, so it brings nobody in. */
  namesAuthority: 'served' | 'untilCutover' | 'replaced';
}

export interface ListEnrollmentCodesResult {
  ok: boolean;
  errors: ApiError[];
  codes: EnrollmentCodeDto[];
}

export function listEnrollmentCodes(): Promise<ListEnrollmentCodesResult> {
  return readJson('/api/enrollment-codes');
}

export function withdrawEnrollmentCode(id: string, weight?: Weight): Promise<AdminActionResult> {
  return apiJson(`/api/enrollment-codes/${encodeURIComponent(id)}`, { method: 'DELETE' }, weight);
}

export type Workers = {
  workers: WorkerDto[];
  /** How long a worker may go without a heartbeat before it is silent. */
  silentAfterMs: number;
};

export function listWorkers(): Promise<Workers> {
  return readJson('/api/workers');
}

/** How long an ephemeral worker may be silent before the leader forgets it.
 * Seconds on the wire; the bounds come from the leader, so the form does not
 * restate them and drift. */
export interface WorkerSettingsDto {
  ephemeralForgetAfterSeconds: number;
  defaultSeconds: number;
  minSeconds: number;
  maxSeconds: number;
}

export type WorkerSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: WorkerSettingsDto | null;
};

export function getWorkerSettings(): Promise<WorkerSettingsResult> {
  return apiJson('/api/settings/workers');
}

export function putWorkerSettings(
  ephemeralForgetAfterSeconds: number,
): Promise<WorkerSettingsResult> {
  return apiJson('/api/settings/workers', json('PUT', { ephemeralForgetAfterSeconds }));
}

/** The level the lines one override names are kept at. It names a class and a type, a class,
 * or a service (`heartbeat::LevelOverride`). */
export interface LevelOverrideDto {
  class?: string;
  type?: string;
  service?: string;
  level: string;
}

/** The levels the fleet keeps its log lines at: `default` for every line no override names. An absent default
 * is each process's startup log level. */
export interface LogLevelsDto {
  default?: string;
  overrides?: LevelOverrideDto[];
}

export type LogLevelsResult = {
  ok: boolean;
  errors: ApiError[];
  levels: LogLevelsDto | null;
  /** Every class a line can be in, and every service one can name. */
  classes: string[];
  services: string[];
  /** The levels, most severe first. */
  labels: string[];
};

export function getLogLevels(): Promise<LogLevelsResult> {
  return apiJson('/api/settings/log-levels');
}

export function putLogLevels(levels: LogLevelsDto): Promise<LogLevelsResult> {
  return apiJson('/api/settings/log-levels', json('PUT', levels));
}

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

/** How a webhook's body is shaped. */
export type AlertFormat = 'genericJson' | 'slack' | 'teams' | 'pagerDuty';

export type AlertChannelKind =
  | { type: 'webhook'; url: string; format: AlertFormat; secretHeader?: string }
  | { type: 'email'; to: string[] };

/** One place warnings are sent. `groups` absent takes every group's, and the leader's own. */
export type AlertChannel = {
  id: string;
  name: string;
  kind: AlertChannelKind;
  groups?: string[];
  includeMessage: boolean;
  conditions: WarningCondition[];
  /** Epoch milliseconds. */
  mutedUntil?: number;
};

/** A send the channel did not take, held until one is. */
export type AlertFailing = { channel: string; since: number; last: number; message: string };

export type AlertChannelDto = AlertChannel & { secretSet: boolean; failing?: AlertFailing };

export type AlertMail = {
  enabled: boolean;
  host: string;
  port: number;
  encryption: 'startTls' | 'tls';
  from: string;
  username?: string;
};

/** A heading the issues a channel can take are listed under. */
export type AlertSection =
  | 'workers'
  | 'sourcesAndDestinations'
  | 'deploys'
  | 'pipelines'
  | 'certificatesAndSecrets'
  | 'leader';

export function sectionLabel(section: AlertSection): string {
  switch (section) {
    case 'workers':
      return 'Workers';
    case 'sourcesAndDestinations':
      return 'Sources and destinations';
    case 'deploys':
      return 'Deploys';
    case 'pipelines':
      return 'Pipelines';
    case 'certificatesAndSecrets':
      return 'Certificates and secrets';
    case 'leader':
      return 'Leader';
  }
}

export type AlertSettingsDto = {
  mail: (AlertMail & { passwordSet: boolean }) | null;
  channels: AlertChannelDto[];
  /** What a channel can take, by section, each in the catalog's order. */
  sections: { section: AlertSection; conditions: WarningCondition[] }[];
};

export type AlertSettingsResult = {
  ok: boolean;
  errors: ApiError[];
  settings: AlertSettingsDto | null;
};

export function getAlertSettings(): Promise<AlertSettingsResult> {
  return apiJson('/api/settings/alerts');
}

/** `password` undefined keeps the stored one; empty removes it. */
export function putAlertMail(req: AlertMail & { password?: string }): Promise<AlertSettingsResult> {
  return apiJson('/api/settings/alerts/mail', json('PUT', req));
}

/** Every channel; one left out is removed. `secret` undefined keeps the stored one; empty removes it. */
export function putAlertChannels(
  channels: (AlertChannel & { secret?: string })[],
): Promise<AlertSettingsResult> {
  return apiJson('/api/settings/alerts/channels', json('PUT', { channels }));
}

export type AlertTestResult = { ok: boolean; errors: ApiError[]; host?: string; status?: number };

/** Send one test to `channel` as given, saved or not. Quiet: the dialog shows what it found. */
export function testAlertChannel(
  channel: AlertChannel & { secret?: string },
): Promise<AlertTestResult> {
  return apiJson('/api/settings/alerts/test', json('POST', channel), 'quiet');
}

/** Asks a heartbeating worker to restart its deployment, on its next heartbeat. */
export function restartWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(
    `/api/workers/${encodeURIComponent(workerId)}/restart`,
    { method: 'POST' },
    'quiet',
  );
}

/** Asks a heartbeating worker to drain and exit, on its next heartbeat. */
export function shutdownWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(
    `/api/workers/${encodeURIComponent(workerId)}/shutdown`,
    { method: 'POST' },
    'quiet',
  );
}

/** Removes a worker that is not heartbeating, for good: revoked, and gone from
 * every list. Its id is never enrolled again. */
export function removeWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(`/api/workers/${encodeURIComponent(workerId)}`, { method: 'DELETE' }, 'quiet');
}

/** Soft revocation: refuses the credential from its next request. Does not
 * touch a process already running on it. */
export function revokeWorker(workerId: string): Promise<AdminActionResult> {
  return apiJson(
    `/api/workers/${encodeURIComponent(workerId)}/revoke`,
    { method: 'POST' },
    'quiet',
  );
}
