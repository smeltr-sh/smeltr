import type { ConnectionsResponse } from './api';
import type { AccessDto, SessionDto } from './session';

/** The connections of a pipeline that no other object uses. */
export const NO_CONNECTIONS: ConnectionsResponse = {
  ok: true,
  errors: [],
  upstream: [],
  downstream: [],
  groups: [],
  drawnIn: [],
  iceberg: false,
  delta: false,
  unsortedTable: false,
  partitionedBy: {},
  dataStreams: false,
  writesColumns: false,
};

/** What a stand-in leader answers a request for `path`, where the pipeline editor's tests need no answer of their own:
 * the session of a person who holds `access`, and no worker groups, connections or samples. Undefined for any other
 * path. */
export function editorAnswer(path: string, access: AccessDto): unknown {
  if (path === '/api/auth/session') {
    return {
      authenticated: true,
      administrator: access.administrator,
      mustChangePassword: false,
      access,
    } satisfies SessionDto;
  }
  if (path === '/api/worker-groups') return { ok: true, groups: [], errors: [] };
  if (path.endsWith('/connections')) return NO_CONNECTIONS;
  if (/^\/api\/areas\/[^/]+\/samples$/.test(path)) return { ok: true, samples: [], errors: [] };
  return undefined;
}
