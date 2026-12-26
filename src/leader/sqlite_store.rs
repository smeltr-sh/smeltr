//! `Store` on one SQLite file, one connection behind a `Mutex`. Every write is an operator action, never a
//! per-heartbeat one, but a single-worker source's assignment and progress: those are what its assigned worker's
//! heartbeat says.
//!
//! The secrets encryption key is not in this file and not in the leader's data directory (`secrets`). It is read per
//! operation rather than held: operator actions are rare, and a key that is not resident is not in a core dump.

use crate::sync::{Mutex, MutexGuard};
use std::path::{Path, PathBuf};

use rusqlite::{Connection, ErrorCode};

use super::ledgers::Ledgers;
use super::secrets::{Sealed, Secret};
use super::store::{Actor, AlertTold, SecurityEvent, StoreError};

mod accounts;
mod agents;
mod assignments;
mod enrollment;
mod secrets;

/// Blocking. HTTP handlers reach it through `blocking`.
pub struct Store {
    conn: Mutex<Connection>,
    /// `ledgers.db`, beside the file `conn` has open.
    ledgers: Ledgers,
    secret_key: PathBuf,
}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> StoreError {
        StoreError::failed(e.to_string())
    }
}

/// Keep the database readable by its owner and nobody else.
///
/// It holds password verifiers, so a copy of it can be attacked offline. On a host with the usual `022` umask SQLite would create it mode `0644`, and an upgraded install keeps
/// whatever mode it already had -- so this runs on every open rather than only at creation, and tightens what it
/// finds instead of trusting it.
///
/// The sidecars matter as much as the file: `-wal` holds pages not yet checkpointed into it, which is to say
/// recently written rows. The directory goes with them, since a mode on a file nobody can reach is not what keeps
/// it private, and one anybody can list gives away every secret's name.
///
/// Unix only. The Windows half below is a no-op, and says why.
#[cfg(unix)]
pub(super) fn make_private(path: &Path) -> Result<(), StoreError> {
    // A database with no file behind it, which the tests use. There is nothing to protect and no parent to fix.
    if path.as_os_str() == ":memory:" {
        return Ok(());
    }
    let failed = |what: &Path, e: std::io::Error| StoreError::failed(format!("{}: {e}", what.display()));

    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        set_mode_if_looser(parent, 0o700).map_err(|e| failed(parent, e))?;
    }
    for suffix in ["", "-wal", "-shm"] {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        let sidecar = std::path::PathBuf::from(name);
        if sidecar.exists() {
            set_mode_if_looser(&sidecar, 0o600).map_err(|e| failed(&sidecar, e))?;
        }
    }
    Ok(())
}

/// Narrow `path` to `wanted` when anyone but its owner can reach it. A mode already at least as tight is left
/// alone, so an operator who chose something stricter keeps it.
#[cfg(unix)]
fn set_mode_if_looser(path: &Path, wanted: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let mut perms = std::fs::metadata(path)?.permissions();
    if perms.mode() & 0o077 != 0 {
        perms.set_mode(wanted);
        std::fs::set_permissions(path, perms)?;
    }
    Ok(())
}

/// **On Windows the database is not protected by anything here.**
///
/// Its access is whatever the data directory's ACL grants, inherited from wherever that directory was created.
/// Under a user profile that is usually the owner alone; under a path like `C:\smeltr` it is commonly
/// `Users:(RX)`, which is every local account able to read the password verifiers.
///
/// `std::fs::set_permissions` cannot close this: on Windows it toggles the read-only flag and says nothing about
/// who may read. Doing it properly means writing a DACL that grants the owner and the SYSTEM account only, which needs the
/// Win32 API rather than `std::fs`. Until that exists this is a no-op that returns `Ok`, and saying so is the
/// point -- the secrets encryption key has the same hole (`secrets.rs`), and neither should read as though it were
/// handled.
#[cfg(not(unix))]
pub(super) fn make_private(_path: &Path) -> Result<(), StoreError> {
    Ok(())
}

// -- schema -----------------------------------------------------------------

/// Every step this file has taken, oldest first (`steps`). Append; never edit one that has shipped.
pub(crate) const STEPS: &[&str] = &[
    // 1 -- the schema of the first release.
    "CREATE TABLE enrollment_codes (
         id           TEXT PRIMARY KEY,
         code_hash    TEXT NOT NULL UNIQUE,
         -- SHA-256 of the one certificate a worker taking this enrollment code will trust. Empty where the leader
         -- is verified by the platform's own roots, which is what a proxy holding a public certificate needs.
         fingerprint  TEXT NOT NULL DEFAULT '',
         group_id     TEXT NOT NULL DEFAULT '',
         minted_by    TEXT NOT NULL,
         minted_at    INTEGER NOT NULL,
         -- NULL is no expiry and no cap: an ephemeral enrollment code has neither, since an autoscaler spends it
         -- for as long as it runs.
         expires_at   INTEGER,
         max_uses     INTEGER,
         uses         INTEGER NOT NULL DEFAULT 0,
         -- A withdrawn enrollment code is marked rather than removed: which workers a leaked one brought in is the
         -- one thing an operator needs after withdrawing it.
         withdrawn_at INTEGER,
         kind         TEXT NOT NULL DEFAULT 'permanent' CHECK (kind IN ('permanent', 'ephemeral'))
     );
     -- Which workers each enrollment code brought in. One row per use, because an enrollment code minted for a
     -- fleet brings in many, and the list is what an operator revokes against when an enrollment code leaks.
     CREATE TABLE enrollment_code_uses (
         code_id   TEXT NOT NULL,
         worker_id TEXT NOT NULL,
         used_at   INTEGER NOT NULL,
         PRIMARY KEY (code_id, worker_id)
     );
     CREATE TABLE worker_credentials (
         worker_id  TEXT PRIMARY KEY,
         token_hash TEXT NOT NULL UNIQUE,
         revoked    INTEGER NOT NULL DEFAULT 0,
         -- Whether the credential has ever authenticated a request. One nothing has used may be replaced by a
         -- retry of the enrollment that issued it: the answer carrying it can be lost after the leader wrote it
         -- down. A credential written without saying counts as used, so none is replaced on a guess.
         used       INTEGER NOT NULL DEFAULT 1,
         -- The kind of the enrollment code that brought the worker in, for its life.
         kind       TEXT NOT NULL DEFAULT 'permanent' CHECK (kind IN ('permanent', 'ephemeral'))
     );
     -- `next_version` counts up and never down, so a number is never reused after its version is forgotten: a
     -- bundle still quoting it reads as a credential this leader cannot produce, never as a different value
     -- wearing the same number.
     CREATE TABLE secrets (
         name         TEXT PRIMARY KEY,
         custody      TEXT NOT NULL,
         description  TEXT NOT NULL DEFAULT '',
         next_version INTEGER NOT NULL DEFAULT 1
     );
     -- One row per stored value. A worker-local secret has none here at all, which is what `custody` says in one
     -- word; a leader-stored one has at least the version it was created with.
     CREATE TABLE secret_versions (
         name        TEXT NOT NULL,
         version     INTEGER NOT NULL,
         set_at      INTEGER NOT NULL,
         key_id      TEXT NOT NULL,
         nonce       BLOB NOT NULL,
         ciphertext  BLOB NOT NULL,
         PRIMARY KEY (name, version)
     );
     CREATE TABLE group_colors (
         group_id TEXT PRIMARY KEY,
         hue      INTEGER NOT NULL
     );
     CREATE TABLE users (
         id            TEXT PRIMARY KEY,
         auth_source   TEXT NOT NULL,
         display_name  TEXT NOT NULL,
         enabled       INTEGER NOT NULL DEFAULT 1,
         administrator INTEGER NOT NULL DEFAULT 1,
         generation    INTEGER NOT NULL DEFAULT 1,
         created_at    INTEGER NOT NULL,
         updated_at    INTEGER NOT NULL,
         -- What the composite key below references: an account's source cannot change while a credential
         -- hangs off it.
         UNIQUE (id, auth_source)
     );
     -- A password belongs to a local account and to no other kind. The foreign key carries `auth_source` so that
     -- is a property of the schema rather than of the code above it: no future OIDC account can acquire a
     -- password, and no password fallback can be added without a step that says so out loud.
     CREATE TABLE local_credentials (
         user_id       TEXT PRIMARY KEY,
         auth_source   TEXT NOT NULL CHECK (auth_source = 'local'),
         username      TEXT NOT NULL UNIQUE,
         password_hash TEXT NOT NULL,
         must_change   INTEGER NOT NULL DEFAULT 0,
         FOREIGN KEY (user_id, auth_source) REFERENCES users (id, auth_source)
     );
     -- Append-only. A disabled account keeps its rows, which is why an account is disabled rather than deleted
     -- and why a username is never released.
     CREATE TABLE security_events (
         id      TEXT PRIMARY KEY,
         at      INTEGER NOT NULL,
         actor   TEXT NOT NULL,
         action  TEXT NOT NULL,
         target  TEXT NOT NULL DEFAULT '',
         outcome TEXT NOT NULL
     );
     CREATE INDEX security_events_at ON security_events (at DESC);
     -- What an operator has configured about this leader itself. One table rather than a column per setting: the
     -- next setting is a row, and a setting nobody has touched is an absent row rather than a null to tell apart
     -- from a deliberate zero.
     CREATE TABLE settings (
         key   TEXT PRIMARY KEY,
         value TEXT NOT NULL
     );",
    // 2 -- a worker removed for good keeps its row, so its id is never enrolled again.
    "ALTER TABLE worker_credentials ADD COLUMN removed_at INTEGER;",
    // 3 -- who holds each single-worker source, and what it has delivered (`holds`).
    "CREATE TABLE source_holds (
         grp    TEXT NOT NULL,
         source TEXT NOT NULL,
         place  TEXT NOT NULL,
         holder TEXT NOT NULL,
         -- NULL until the source names a position. One that keeps a ledger never does.
         cursor TEXT,
         PRIMARY KEY (grp, source, place)
     );
     -- One row per item a source still holds and has read. An item leaves when its holder says the source no
     -- longer has it, so the ledger is as large as the source and no larger.
     CREATE TABLE source_ledger (
         grp    TEXT NOT NULL,
         source TEXT NOT NULL,
         place  TEXT NOT NULL,
         item   TEXT NOT NULL,
         entry  TEXT NOT NULL,
         PRIMARY KEY (grp, source, place, item)
     );",
    // 4 -- how many items each hold's ledger keeps, so the map reads a size without counting a ledger. Triggers keep
    // it, so every write to the ledger counts, whatever build makes it.
    "ALTER TABLE source_holds ADD COLUMN ledger_entries INTEGER NOT NULL DEFAULT 0;
     UPDATE source_holds SET ledger_entries = (
         SELECT COUNT(*) FROM source_ledger l
          WHERE l.grp = source_holds.grp AND l.source = source_holds.source AND l.place = source_holds.place);
     CREATE TRIGGER source_ledger_added AFTER INSERT ON source_ledger BEGIN
         UPDATE source_holds SET ledger_entries = ledger_entries + 1
          WHERE grp = NEW.grp AND source = NEW.source AND place = NEW.place;
     END;
     CREATE TRIGGER source_ledger_removed AFTER DELETE ON source_ledger BEGIN
         UPDATE source_holds SET ledger_entries = ledger_entries - 1
          WHERE grp = OLD.grp AND source = OLD.source AND place = OLD.place;
     END;",
    // 5 -- accounts that sign in through an OpenID provider. Breaking: a build without this step reads an 'oidc'
    // users row as local (`read_user`), so it must never open a file that may hold one.
    "-- One OIDC identity is one account. The foreign key carries `auth_source`, as `local_credentials` does, so an
     -- identity hangs only off an OIDC account and that account never gains a password.
     CREATE TABLE oidc_identities (
         user_id      TEXT PRIMARY KEY,
         auth_source  TEXT NOT NULL CHECK (auth_source = 'oidc'),
         issuer       TEXT NOT NULL,
         subject      TEXT NOT NULL,
         -- The groups claim as a JSON array of strings, as of the last sign-in.
         groups       TEXT NOT NULL DEFAULT '[]',
         last_sign_in INTEGER NOT NULL,
         UNIQUE (issuer, subject),
         FOREIGN KEY (user_id, auth_source) REFERENCES users (id, auth_source)
     );",
    // 6 -- what the provider calls an OIDC account, for the roster. Additive: nothing older reads it.
    "-- The provider's verified email, else its preferred username, as of the last sign-in.
     ALTER TABLE oidc_identities ADD COLUMN login TEXT;",
    // 7 -- roles: what each provider group holds, per area (`access`). Breaking: from here an OIDC account's access
    // comes from its roles and never from `users.administrator`, which it clears, so a build that still reads the
    // flag must not open the file.
    "CREATE TABLE roles (
         name          TEXT PRIMARY KEY,
         administrator INTEGER NOT NULL DEFAULT 0 CHECK (administrator IN (0, 1))
     );
     -- An area a role does not name is one it gives nothing in.
     CREATE TABLE role_areas (
         role  TEXT NOT NULL REFERENCES roles (name) ON DELETE CASCADE,
         area  TEXT NOT NULL,
         level TEXT NOT NULL CHECK (level IN ('viewer', 'editor', 'deployer')),
         PRIMARY KEY (role, area)
     );
     UPDATE users SET administrator = 0 WHERE auth_source = 'oidc';",
    // 8 -- autonomous agents, and what each person lets their own agent use (`access::AgentPermissions`). Breaking: a build
    // without this step reads an 'agent' account as local, and a local account is an administrator.
    "CREATE TABLE agent_accounts (
         user_id     TEXT PRIMARY KEY,
         auth_source TEXT NOT NULL CHECK (auth_source = 'agent'),
         -- The roles an administrator gave it, by name, as a JSON array: what an OIDC account's groups are to it.
         roles       TEXT NOT NULL DEFAULT '[]',
         FOREIGN KEY (user_id, auth_source) REFERENCES users (id, auth_source)
     );
     -- What each person lets their own agent use (`access::AgentPermissions`, as JSON). A person with no row gives the default.
     CREATE TABLE agent_permissions (
         user_id TEXT PRIMARY KEY REFERENCES users (id),
         permissions TEXT NOT NULL
     );",
    // 9 -- what each person and their agent said to each other (`leader::agent`). Removed once untouched for the
    // setting's number of days. No foreign keys, which would make the step breaking: deleting a conversation deletes
    // its turns in the same transaction.
    "CREATE TABLE agent_conversations (
         id         TEXT PRIMARY KEY,
         user_id    TEXT NOT NULL,
         title      TEXT NOT NULL,
         created_at INTEGER NOT NULL,
         updated_at INTEGER NOT NULL
     );
     CREATE INDEX agent_conversations_by_user ON agent_conversations (user_id, updated_at);
     -- Each turn as `leader::model::Turn` writes it in JSON, in the order said.
     CREATE TABLE agent_turns (
         conversation_id TEXT NOT NULL,
         seq             INTEGER NOT NULL,
         turn            TEXT NOT NULL,
         PRIMARY KEY (conversation_id, seq)
     );",
    // 10 -- autonomous agents are gone: only a person's own agent remains. Breaking: a build with them reads
    // `agent_accounts`, which this drops.
    "DROP TABLE agent_accounts;
     DELETE FROM agent_permissions WHERE user_id IN (SELECT id FROM users WHERE auth_source = 'agent');
     DELETE FROM users WHERE auth_source = 'agent';",
    // 11 -- the public chain of a certificate, beside each version of the secret that holds its private key. A
    // secret with chains is a certificate. Additive: an older build lists it as the secret it also is, and a chain
    // whose version an older build deleted is read as nothing, since every read joins it to its version.
    "CREATE TABLE certificate_chains (
         name    TEXT NOT NULL,
         version INTEGER NOT NULL,
         chain   TEXT NOT NULL,
         PRIMARY KEY (name, version)
     );",
    // 12 -- the names a certificate this leader issues is issued for, as a JSON array, and how many days each version
    // is valid for, which are what each renewal issues it with again. A certificate with a row here is the leader's
    // to renew. Additive: an older build lists it as the certificate it also is, and never renews it.
    "CREATE TABLE issued_certificates (
         name          TEXT PRIMARY KEY,
         names         TEXT NOT NULL,
         validity_days INTEGER NOT NULL
     );",
    // 13 -- a certificate this leader orders over ACME, which it orders again under the `acme.*` settings. Additive:
    // an older build lists it as the certificate it also is.
    "CREATE TABLE acme_certificates (name TEXT PRIMARY KEY);",
    // 14 -- key accounts, which a script calls the operator API as, and the keys each holds; the roles an
    // administrator gives a local or key account; the groups that give each role; and the built-in administrator
    // role (`access::ADMINISTRATOR`), the one way to hold everything, which agent permissions now name. Breaking: a
    // build without this step reads a 'key' account as local, reads both administrator flags it drops, and cannot
    // read agent permissions.
    "-- An OIDC account's roles are the ones its provider's groups give (`role_groups`), so it has no row here.
     CREATE TABLE account_roles (
         user_id     TEXT PRIMARY KEY,
         auth_source TEXT NOT NULL CHECK (auth_source IN ('local', 'key')),
         -- By name, as a JSON array.
         roles       TEXT NOT NULL DEFAULT '[]',
         FOREIGN KEY (user_id, auth_source) REFERENCES users (id, auth_source)
     );
     -- A provider group that gives a role, exactly as the groups claim names it. A role was named for its group, and
     -- keeps it here.
     CREATE TABLE role_groups (
         role       TEXT NOT NULL REFERENCES roles (name) ON DELETE CASCADE,
         group_name TEXT NOT NULL,
         PRIMARY KEY (role, group_name)
     );
     -- A role already called administrator gave only its areas, unless marked: it keeps them under another name, so
     -- nobody holding it gains everything by the built-in role taking its name.
     INSERT INTO roles (name, administrator)
         SELECT 'administrator (group)', administrator FROM roles WHERE name = 'administrator';
     UPDATE role_areas SET role = 'administrator (group)' WHERE role = 'administrator';
     INSERT INTO role_groups (role, group_name)
         SELECT name, CASE name WHEN 'administrator (group)' THEN 'administrator' ELSE name END
           FROM roles WHERE name <> 'administrator';
     DELETE FROM roles WHERE name = 'administrator';
     INSERT INTO roles (name) VALUES ('administrator');
     -- A role marked administrator gave everything: its groups now give the built-in role, and it goes.
     INSERT OR IGNORE INTO role_groups (role, group_name)
         SELECT 'administrator', g.group_name FROM role_groups g JOIN roles r ON r.name = g.role
          WHERE r.administrator = 1;
     DELETE FROM roles WHERE administrator = 1;
     ALTER TABLE roles DROP COLUMN administrator;
     -- Every local account before this step was an administrator by its flag, and keeps being one by the role.
     INSERT INTO account_roles (user_id, auth_source, roles)
         SELECT id, auth_source, '[\"administrator\"]' FROM users WHERE auth_source = 'local' AND administrator = 1;
     ALTER TABLE users DROP COLUMN administrator;
     -- Agent permissions were everything or up to a level, by their kind. Everything becomes the administrator role
     -- and deployer everywhere, which is what it gave; up to a level loses its kind, and is the same caps.
     UPDATE agent_permissions SET permissions = CASE json_extract(permissions, '$.kind')
         WHEN 'everything' THEN '{\"administrator\":true,\"default\":\"deployer\",\"areas\":{}}'
         ELSE json_remove(permissions, '$.kind') END;
     -- A key belongs to a key account and to no other kind, as a password does to a local one. A revoked key is
     -- marked rather than removed, so it stays refused, and what it did stays answerable.
     CREATE TABLE api_keys (
         id           TEXT PRIMARY KEY,
         user_id      TEXT NOT NULL,
         auth_source  TEXT NOT NULL CHECK (auth_source = 'key'),
         label        TEXT NOT NULL DEFAULT '',
         token_hash   TEXT NOT NULL UNIQUE,
         created_at   INTEGER NOT NULL,
         expires_at   INTEGER,
         last_used_at INTEGER,
         revoked_at   INTEGER,
         FOREIGN KEY (user_id, auth_source) REFERENCES users (id, auth_source)
     );",
    // 15 -- an account deleted for good (`Store::delete_user`). Additive: an older build finds the account gone, as
    // it is.
    "-- What is left of a deleted account: its id and the name it had, so the security events that name the id stay
     -- answerable. Its username and its provider identity are released with it.
     CREATE TABLE deleted_accounts (
         id           TEXT PRIMARY KEY,
         auth_source  TEXT NOT NULL,
         display_name TEXT NOT NULL,
         deleted_at   INTEGER NOT NULL
     );",
    // 16 -- a deleted role is taken off every account that was given it (`Store::delete_role`), so a role made later
    // under its name starts with nobody. Breaking: an older build leaves the name on its accounts, where a new role of
    // that name would give them its access.
    "-- The names left by roles deleted before this step.
     UPDATE account_roles SET roles = (
         SELECT COALESCE(json_group_array(value), '[]') FROM json_each(account_roles.roles)
          WHERE value IN (SELECT name FROM roles)
     );",
    // 17 -- what each alert channel has been told (`leader::alerts`). Additive: an older build sends no alerts, and
    // leaves the table as it finds it.
    "-- One row for each warning a channel was told of and not yet told has cleared. Written only once the channel
     -- took it, so a send that failed is sent again on the next look.
     CREATE TABLE alerts_told (
         channel  TEXT NOT NULL,
         warning  TEXT NOT NULL,
         told_at  INTEGER NOT NULL,
         body     TEXT NOT NULL,
         PRIMARY KEY (channel, warning)
     );",
    // 18 -- the syslog and socket receivers share one module, so its lines name no service, and "syslogReceiver" is
    // no longer one a log level override can name (`logs::levels`). Breaking, so no older build opens the store
    // after it: an older build would keep syslogReceiver as a service, and this build refuses to save log levels whose
    // overrides still name it. The subquery is wrapped in json() because json_set keeps a value as JSON only when a
    // JSON function gives it directly; SQLite 3.54 inserts a bare subquery's result as a quoted string.
    "-- An override that names the service syslogReceiver names nothing now: dropped.
     UPDATE settings SET value = json_set(value, '$.overrides', json((
         SELECT COALESCE(json_group_array(json(o.value)), json('[]'))
           FROM json_each(settings.value, '$.overrides') AS o
          WHERE json_extract(o.value, '$.service') IS NOT 'syslogReceiver'
     )))
      WHERE key = 'log_levels' AND json_valid(value) AND json_type(value, '$.overrides') = 'array';",
    // 19 -- a summary the leader had a model write is kept as a fresh start (`model::Turn::Fresh`), not on the answer
    // it was written for. Breaking: an older build reads the summary on the answer, so this step removes it from
    // there, and an older build no longer reads it.
    "-- Each summary kept on an answer, with the person's message before that answer: the summary stands in for the
     -- turns before that message.
     CREATE TEMP TABLE summaries AS
     SELECT conversation_id, at, summary FROM (
         SELECT *, row_number() OVER (PARTITION BY conversation_id, at ORDER BY answered DESC) AS newest FROM (
         SELECT a.conversation_id, a.seq AS answered, json_extract(a.turn, '$.Answered.summary') AS summary,
                (SELECT MAX(m.seq) FROM agent_turns AS m, json_each(m.turn, '$.Asked') AS said
                  WHERE m.conversation_id = a.conversation_id AND m.seq < a.seq
                    AND json_type(said.value, '$.Text') = 'text') AS at
           FROM agent_turns AS a
          WHERE json_type(a.turn, '$.Answered.summary') = 'text'
     ) WHERE at IS NOT NULL) WHERE newest = 1;
     -- Each turn moves one place later for each fresh start inserted before it, through negatives so no two meet.
     UPDATE agent_turns SET seq = -(seq + (SELECT count(*) FROM summaries AS s
         WHERE s.conversation_id = agent_turns.conversation_id AND s.at <= agent_turns.seq));
     UPDATE agent_turns SET seq = -seq;
     INSERT INTO agent_turns (conversation_id, seq, turn)
     SELECT s.conversation_id,
            s.at + (SELECT count(*) FROM summaries AS b WHERE b.conversation_id = s.conversation_id AND b.at <= s.at) - 1,
            json_object('Fresh', json_object('summary', s.summary, 'tokens', 0))
       FROM summaries AS s;
     UPDATE agent_turns SET turn = json_remove(turn, '$.Answered.summary')
      WHERE json_type(turn, '$.Answered.summary') IS NOT NULL;
     DROP TABLE summaries;",
    // 20 -- a security event is a log line, logged once its write commits (`Store::record_security_event`), so the
    // table that kept them goes, and nothing a caller who is not signed in does makes the store grow. Breaking: an
    // older build writes every security event into the table.
    "DROP TABLE security_events;",
    // 21 -- each section of the settings is one JSON value under its own key (`store::StoredSettings`), instead of a
    // key for each of its fields. Breaking: an older build still reads the keys this step removes, and finds none. A
    // credential keeps its own key, since it is sealed bound to it. Empty text, and a number that is not one, are left
    // out, so the default applies.
    "-- Each key that moves: the section it moves into, its name there, and how its text reads.
     CREATE TEMP TABLE moved (key TEXT PRIMARY KEY, section TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL);
     INSERT INTO moved VALUES
         ('agents.enabled', 'agents', 'enabled', 'bool'), ('agents.provider', 'agents', 'provider', 'text'),
         ('agents.endpoint', 'agents', 'endpoint', 'text'), ('agents.model', 'agents', 'model', 'text'),
         ('agents.keep_days', 'agents', 'keepDays', 'number'),
         ('agents.context_tokens', 'agents', 'contextTokens', 'number'),
         ('acme.enabled', 'acme', 'enabled', 'bool'), ('acme.directory', 'acme', 'directory', 'text'),
         ('acme.contact', 'acme', 'contact', 'text'), ('acme.names', 'acme', 'names', 'names'),
         ('acme.challenge', 'acme', 'challenge', 'text'), ('acme.authority', 'acme', 'authority', 'text'),
         ('acme.eab_key_id', 'acme', 'eabKeyId', 'text'), ('acme.dns.provider', 'acme', 'dnsProvider', 'text'),
         ('oidc.enabled', 'oidc', 'enabled', 'bool'), ('oidc.issuer', 'oidc', 'issuer', 'text'),
         ('oidc.client_id', 'oidc', 'clientId', 'text'), ('oidc.groups_claim', 'oidc', 'groupsClaim', 'text'),
         ('git.remote.url', 'git.remote', 'url', 'text'), ('git.remote.user', 'git.remote', 'user', 'text'),
         ('git.remote.poll_seconds', 'git.remote', 'pollSeconds', 'number'),
         ('git.remote.approve_pushes', 'git.remote', 'approvePushes', 'bool'),
         ('session.idle_seconds', 'session', 'idleSeconds', 'number'),
         ('session.absolute_seconds', 'session', 'absoluteSeconds', 'number'),
         ('updates.check', 'updates', 'check', 'bool'),
         ('workers.ephemeral_forget_after_seconds', 'workers', 'ephemeralForgetAfterSeconds', 'number');
     -- Each value as JSON text, put into its section by json(): only a JSON function's own result is kept as JSON.
     -- The names were comma-separated: each becomes an element of an array, trimmed, and empty ones are dropped. The
     -- split is made in the value quoted as JSON, in which a comma is never part of an escape, so a name may hold any
     -- character.
     INSERT INTO settings (key, value)
     SELECT m.section, json_group_object(m.name, json(CASE m.kind
                WHEN 'bool' THEN CASE s.value WHEN 'true' THEN 'true' ELSE 'false' END
                WHEN 'number' THEN CAST(s.value AS INTEGER)
                WHEN 'names' THEN (SELECT json_group_array(trim(n.value))
                    FROM json_each('[' || replace(json_quote(s.value), ',', '\",\"') || ']') AS n WHERE trim(n.value) <> '')
                ELSE json_quote(s.value) END))
       FROM settings AS s JOIN moved AS m ON m.key = s.key
      WHERE s.value <> '' AND (m.kind <> 'number' OR s.value NOT GLOB '*[^0-9]*')
      GROUP BY m.section;
     DELETE FROM settings WHERE key IN (SELECT key FROM moved);
     DROP TABLE moved;",
    // 22 -- what each stored value is shaped as (`store::SecretFormat`), read from it as it is stored, so a picker
    // offers a secret only where it can work. Additive: an older build stores a value without it, which reads as
    // unknown.
    "ALTER TABLE secret_versions ADD COLUMN format TEXT;",
    // 23 -- assignments of every kind: a single-worker source to read, or a table to maintain (`assignments`). A
    // source and a destination may share an id, so the key names the kind. The ledgers and their sizes stay in
    // `ledgers.db`; the triggers that counted `source_ledger` go with that table. Breaking: an older build cannot read
    // the assignments this step writes.
    "CREATE TABLE assignments (
         grp    TEXT NOT NULL,
         kind   TEXT NOT NULL CHECK (kind IN ('source', 'table')),
         -- The source's id, or the destination's.
         name   TEXT NOT NULL,
         place  TEXT NOT NULL,
         worker TEXT NOT NULL,
         -- NULL until a source names a position. A table never does.
         cursor TEXT,
         PRIMARY KEY (grp, kind, name, place)
     );
     INSERT INTO assignments (grp, kind, name, place, worker, cursor)
     SELECT grp, 'source', source, place, holder, cursor FROM source_holds;
     DROP TRIGGER source_ledger_added;
     DROP TRIGGER source_ledger_removed;
     DROP TABLE source_holds;",
    // 24 -- the type of key each issued certificate's versions take (`tls::KeyType`). A certificate issued before
    // this step takes P-384 from its next version on.
    "ALTER TABLE issued_certificates ADD COLUMN key_type TEXT NOT NULL DEFAULT 'p384';",
    // 25 -- what each person tells their own agent to do in every conversation (`leader::agent::Instructions`). A
    // person with no row has written none. Additive: an older build's agents do not read it. No foreign key, which
    // would make the step breaking: deleting an account deletes its row in the same transaction.
    "CREATE TABLE agent_instructions (
         user_id      TEXT PRIMARY KEY,
         instructions TEXT NOT NULL
     );",
];

/// A damaged file that [`open_or_set_aside`] set aside.
pub(super) struct SetAside {
    /// Where the damaged file is kept.
    pub(super) kept: PathBuf,
    /// What [`damage`] found wrong with it.
    pub(super) damage: String,
}

/// Opens the store at `path`, one that can be made again: a damaged file is set aside and an empty one opened in its
/// place. Returns what it set aside, for the caller to say.
pub(super) fn open_or_set_aside(path: &Path) -> Result<(Connection, Option<SetAside>), StoreError> {
    let conn = Connection::open(path)?;
    let Some(found) = damage(&conn, Check::Quick)? else {
        return Ok((conn, None));
    };
    // Closed first: the sidecars are renamed with the file, and a fresh connection must not find them.
    drop(conn);
    let kept = set_aside(path)?;
    Ok((Connection::open(path)?, Some(SetAside { kept, damage: found })))
}

/// Renames a damaged store that can be made again, and its sidecars, to `<path>.damaged-<unix seconds>`, `-wal` and
/// `-shm` after that, so SQLite still pairs them when someone opens the kept file to look. Returns the kept file's
/// path.
fn set_aside(path: &Path) -> Result<std::path::PathBuf, StoreError> {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let with = |suffix: &str| {
        let mut p = path.as_os_str().to_owned();
        p.push(suffix);
        std::path::PathBuf::from(p)
    };
    let kept = with(&format!(".damaged-{secs}"));
    for sidecar in ["", "-wal", "-shm"] {
        let (from, to) = (with(sidecar), with(&format!(".damaged-{secs}{sidecar}")));
        match std::fs::rename(&from, &to) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !sidecar.is_empty() => {}
            Err(e) => return Err(StoreError::failed(format!("setting aside {}: {e}", from.display()))),
        }
    }
    Ok(kept)
}

/// How thoroughly [`damage`] reads a file.
enum Check {
    /// Every page and row, but not whether each index holds what its table does: for a file that can be made again.
    Quick,
    /// Indexes against their tables as well, at the cost of a sort per index: for a file with no other copy.
    Integrity,
}

/// What `check` finds wrong with the file `conn` has open, its first few findings joined; `None` when it finds
/// nothing. A file SQLite cannot read as a database at all is damage too, not an error.
fn damage(conn: &Connection, check: Check) -> Result<Option<String>, rusqlite::Error> {
    let pragma = match check {
        Check::Quick => "PRAGMA quick_check(5)",
        Check::Integrity => "PRAGMA integrity_check(5)",
    };
    let found = conn.prepare(pragma).and_then(|mut stmt| {
        stmt.query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()
    });
    match found {
        Ok(lines) if lines == ["ok"] => Ok(None),
        Ok(lines) => Ok(Some(lines.join("; "))),
        Err(e)
            if matches!(
                e.sqlite_error_code(),
                Some(ErrorCode::NotADatabase | ErrorCode::DatabaseCorrupt)
            ) =>
        {
            Ok(Some(e.to_string()))
        }
        Err(e) => Err(e),
    }
}

/// The check a start gives `leader.db`. A start that will run steps gets the full one: the steps rewrite the file,
/// so damage found later could not be told from a step's doing, and the copy that start keeps is the last in the
/// old format. Any other start gets the quick one, which reads every page.
fn check_for(conn: &Connection) -> Check {
    let applied: Result<i64, _> = conn.pragma_query_value(None, "user_version", |row| row.get(0));
    match applied {
        Ok(applied) if applied >= STEPS.len() as i64 => Check::Quick,
        _ => Check::Integrity,
    }
}

/// Where `ledgers.db` is for the `leader.db` at `path`: beside it, or in memory with it.
fn ledgers_path(path: &Path) -> PathBuf {
    match path.as_os_str() == ":memory:" {
        true => path.to_path_buf(),
        false => path.with_file_name("ledgers.db"),
    }
}

/// Where each start keeps the copy of a sound `leader.db`, for a later start that finds it damaged.
fn previous_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".previous");
    PathBuf::from(name)
}

/// A consistent copy of the file `conn` has open, at [`previous_path`]. Owner-only from the moment it exists, since
/// it holds what `leader.db` holds, and renamed into place so a start stopped part way leaves the last copy whole.
fn keep_previous(conn: &Connection, path: &Path) -> Result<(), String> {
    if path.as_os_str() == ":memory:" {
        return Ok(());
    }
    let previous = previous_path(path);
    let mut partial = previous.clone().into_os_string();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    let _ = std::fs::remove_file(&partial);
    // `VACUUM INTO` writes into an empty file, so the mode is set before any byte lands.
    drop(crate::disk::create(&partial).map_err(|e| format!("{}: {e}", partial.display()))?);
    let into = partial
        .to_str()
        .ok_or_else(|| format!("{} is not UTF-8", partial.display()))?;
    conn.execute("VACUUM INTO ?1", [into]).map_err(|e| {
        let _ = std::fs::remove_file(&partial);
        e.to_string()
    })?;
    std::fs::rename(&partial, &previous).map_err(|e| format!("{}: {e}", previous.display()))
}

/// What a start that finds `path` damaged says: the copy the last sound start kept, when there is one, and how old.
fn refusal(path: &Path, found: &str) -> String {
    let previous = previous_path(path);
    let age = std::fs::metadata(&previous)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|at| at.elapsed().ok());
    let copy = match age {
        Some(age) => format!(
            "{}, the copy the last start that found it sound kept {} ago, or a backup of your own",
            previous.display(),
            spoken_age(age)
        ),
        None => "a backup of your own".to_string(),
    };
    format!(
        "{} is damaged ({found}). Put {copy} in its place, remove its -wal and -shm files, and start the leader \
         again. What changed since that copy was made is lost, and sources resume from the positions it held.",
        path.display()
    )
}

fn spoken_age(age: std::time::Duration) -> String {
    let hours = age.as_secs() / 3600;
    match hours {
        0 => format!("{} minutes", age.as_secs() / 60),
        1..48 => format!("{hours} hours"),
        _ => format!("{} days", hours / 24),
    }
}

impl Store {
    /// `secret_key` is where the key that seals stored values lives, written the first time one is stored.
    /// A damaged file is refused: nothing else holds what it holds.
    pub fn open(path: &Path, secret_key: &Path) -> Result<Store, StoreError> {
        let mut conn = Connection::open(path)?;
        super::steps::say_statements(&mut conn, super::steps::Store::Leader)?;
        // First, so the leader never acts on what a damaged file says.
        if let Some(found) = damage(&conn, check_for(&conn))? {
            return Err(StoreError::failed(refusal(path, &found)));
        }
        // Before the steps, so it is the file as this start found it, in the format the last build left.
        if let Err(e) = keep_previous(&conn, path) {
            tracing::warn!(
                name: "not_copied", target: "store",
                path = %path.display(),
                error = %e,
                "the copy of leader.db kept for a damaged start was not made"
            );
        }
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;")?;
        // After WAL is on, so the sidecar files it creates are covered too.
        make_private(path)?;
        super::steps::upgrade_sqlite(&mut conn, "leader.db", STEPS).map_err(StoreError::failed)?;
        let (ledgers, empty) = Ledgers::open(&ledgers_path(path))?;
        if empty {
            let copied = ledgers.copy_from(&conn)?;
            if copied > 0 {
                tracing::info!(
                    name: "ledgers_copied", target: "store",
                    rows = copied,
                    "copied the ledgers leader.db kept into ledgers.db"
                );
            }
        }
        // On every start, so a start stopped after the copy still empties the table. A `ledgers.db` set aside later
        // must not take these ledgers back: they are older than what the file held.
        conn.execute("DELETE FROM source_ledger", [])?;
        Ok(Store {
            conn: Mutex::new(conn),
            ledgers,
            secret_key: secret_key.to_path_buf(),
        })
    }

    /// The connection. A panic that held it leaves the file whole: the open transaction rolls back as it unwinds.
    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock()
    }

    /// Every hue chosen so far, keyed by whatever id it was set for -- a real group's, or `"shared"`'s. What a new
    /// group's color is picked distinct from.
    pub fn group_hues(&self) -> Result<std::collections::HashMap<String, u16>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT group_id, hue FROM group_colors")?;
        let rows = stmt
            .query_map((), |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u16)))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows.into_iter().collect())
    }

    /// Saves `hue`, in degrees, as `group_id`'s color, replacing whatever was there. It checks neither one: the API does
    /// that.
    pub fn set_group_hue(&self, group_id: &str, hue: u16, event: Option<&SecurityEvent>) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        tx.execute(
            "INSERT INTO group_colors (group_id, hue) VALUES (?1, ?2)
             ON CONFLICT(group_id) DO UPDATE SET hue = excluded.hue",
            (group_id, hue),
        )?;
        if let Some(event) = event {
            tx.note(event);
        }
        tx.commit()?;
        Ok(())
    }

    /// Says `event` now, for something with no write of its own to ride along with.
    pub fn record_security_event(&self, event: &SecurityEvent) {
        let said = Said::of(&self.conn(), event);
        said.say();
    }

    /// What a log line calls `id`, and `id` beside it.
    pub(crate) fn shown(&self, id: &str) -> (String, Option<String>) {
        shown(&self.conn(), id)
    }

    /// What an operator has configured, or `None` where they have not. Absent means the default applies, which is
    /// a different thing from a value they chose that happens to equal it.
    pub fn setting(&self, key: &str) -> Result<Option<String>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT value FROM settings WHERE key = ?1")?;
        let mut rows = stmt.query_map([key], |row| row.get::<_, String>(0))?;
        rows.next().transpose().map_err(StoreError::from)
    }

    /// Write several settings as one transaction. A tab saves together or not at all: half of a pair that
    /// constrains itself is worse than neither half.
    pub fn put_settings(&self, entries: &[(&str, String)], event: Option<&SecurityEvent>) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        for (key, value) in entries {
            tx.execute(
                "INSERT INTO settings (key, value) VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                rusqlite::params![key, value],
            )?;
        }
        // Logged once this transaction commits, so a change to how long a session lives cannot land without a line
        // saying who made it.
        if let Some(event) = event {
            tx.note(event);
        }
        tx.commit()?;
        Ok(())
    }

    /// `value` sealed under the leader's key and bound to the setting `key`, as the text [`Store::put_settings`]
    /// stores for it. For a setting that is a credential.
    pub(crate) fn sealed_setting(&self, key: &str, value: &str) -> Result<String, StoreError> {
        Ok(self.key_for_sealing()?.seal(key, value.as_bytes()).to_text())
    }

    /// The setting `key`, written by [`Store::sealed_setting`], opened. `None` when unset, empty, or sealed by a key
    /// this leader does not hold.
    pub fn opened_setting(&self, key: &str) -> Result<Option<Secret>, StoreError> {
        let (Some(text), Some(sealing)) = (self.setting(key)?, self.key_if_any()?) else {
            return Ok(None);
        };
        let opened = Sealed::from_text(&text).and_then(|sealed| sealing.open(key, &sealed));
        Ok(opened
            .and_then(|value| String::from_utf8(value).ok())
            .filter(|value| !value.is_empty())
            .map(Secret::from))
    }

    /// Every warning an alert channel has been told of and not yet told has cleared.
    pub(crate) fn alerts_told(&self) -> Result<Vec<AlertTold>, StoreError> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT channel, warning, told_at, body FROM alerts_told ORDER BY channel, warning")?;
        let rows = stmt.query_map([], |row| {
            Ok(AlertTold {
                channel: row.get(0)?,
                warning: row.get(1)?,
                told_at: row.get(2)?,
                body: row.get(3)?,
            })
        })?;
        rows.collect::<Result<_, _>>().map_err(StoreError::from)
    }

    /// Record, as one transaction, that channels took `told` and were told that each `(channel, warning)` in
    /// `cleared` has cleared.
    pub(crate) fn record_alerts_told(
        &self,
        told: &[AlertTold],
        cleared: &[(String, String)],
    ) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        for t in told {
            tx.execute(
                "INSERT INTO alerts_told (channel, warning, told_at, body) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(channel, warning) DO UPDATE SET told_at = excluded.told_at, body = excluded.body",
                rusqlite::params![t.channel, t.warning, t.told_at, t.body],
            )?;
        }
        for (channel, warning) in cleared {
            tx.execute(
                "DELETE FROM alerts_told WHERE channel = ?1 AND warning = ?2",
                (channel, warning),
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Drop what was told to every channel not in `keep`: a channel that is gone has nobody left to tell.
    pub(crate) fn forget_alert_channels(&self, keep: &[String]) -> Result<(), StoreError> {
        let conn = self.conn();
        let keep = serde_json::to_string(keep).map_err(|e| StoreError::failed(e.to_string()))?;
        conn.execute(
            "DELETE FROM alerts_told WHERE channel NOT IN (SELECT value FROM json_each(?1))",
            [keep],
        )?;
        Ok(())
    }
}

/// A transaction whose security events are said once it commits, so a line is never said for a write that rolled
/// back.
struct Audited<'c>(rusqlite::Transaction<'c>, Vec<Said>);

impl Audited<'_> {
    /// Says `event` once this transaction commits. Its names are read now, inside the transaction, so a line
    /// names an account the same transaction created or deleted.
    fn note(&mut self, event: &SecurityEvent) {
        let said = Said::of(&self.0, event);
        self.1.push(said);
    }

    fn commit(self) -> rusqlite::Result<()> {
        self.0.commit()?;
        for said in self.1 {
            said.say();
        }
        Ok(())
    }
}

impl<'c> std::ops::Deref for Audited<'c> {
    type Target = rusqlite::Transaction<'c>;

    fn deref(&self) -> &rusqlite::Transaction<'c> {
        &self.0
    }
}

/// A security event as its log line says it: its actor and its subject by name, each with its id ([`shown`]).
struct Said {
    event: SecurityEvent,
    actor: (String, Option<String>),
    subject: (String, Option<String>),
}

impl Said {
    fn of(conn: &Connection, event: &SecurityEvent) -> Said {
        let (mut actor, actor_id) = shown(conn, &event.actor);
        if event.by_agent {
            actor.push_str(Actor::AGENT_SUFFIX);
        }
        Said {
            event: event.clone(),
            actor: (actor, actor_id),
            subject: match &event.target_id {
                Some(id) => (event.target.clone(), Some(id.clone())),
                None => shown(conn, &event.target),
            },
        }
    }

    /// The `recorded` line, which marks the request it answers for as recorded. An outcome other than "refused" is
    /// a success, and logged at info.
    fn say(self) {
        let Said {
            event,
            actor: (actor, actor_id),
            subject: (subject, subject_id),
        } = self;
        if event.outcome == "refused" {
            tracing::warn!(name: "recorded", target: "api", actor, actor_id, action = %event.action, subject, subject_id, outcome = %event.outcome, "an audited action was recorded");
        } else {
            tracing::info!(name: "recorded", target: "api", actor, actor_id, action = %event.action, subject, subject_id, outcome = %event.outcome, "an audited action was recorded");
        }
        event.recorded.mark();
    }
}

/// What a line calls `id`, and `id` beside it, since two accounts, API keys or enrollment codes may be called the same.
/// An account is called by its name, deleted or not. An API key or an enrollment code has no name, so it is called by
/// what it is for. Anything else, such as a reserved actor, is called `id`, with nothing beside it.
fn shown(conn: &Connection, id: &str) -> (String, Option<String>) {
    conn.query_row(
        "SELECT display_name FROM users WHERE id = ?1
         UNION ALL SELECT display_name FROM deleted_accounts WHERE id = ?1
         UNION ALL SELECT 'key ' || CASE label WHEN '' THEN '' ELSE '\"' || label || '\" ' END || 'of ' || display_name
                     FROM api_keys k JOIN users u ON u.id = k.user_id WHERE k.id = ?1
         UNION ALL SELECT 'code' || CASE group_id WHEN '' THEN '' ELSE ' for worker group ' || group_id END
                     FROM enrollment_codes WHERE id = ?1
         LIMIT 1",
        (id,),
        |row| row.get(0),
    )
    .map_or_else(|_| (id.to_string(), None), |name| (name, Some(id.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use crate::heartbeat::SourceKey;
    use crate::io::Progress;
    use crate::leader::access::{AgentPermissions, Level};
    use crate::leader::sessions::Lifetimes;
    use crate::leader::store::{
        AccountChange, AccountError, NewApiKey, NewEnrollmentCode, NewKeyAccount, NewLocalUser, StoredSettings,
        WorkerKind,
    };

    /// Its own key file per store: the key is a file, and two tests sharing one would not be independent.
    pub(super) fn temp_key() -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("smeltr-store-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir.join("sealing.key")
    }

    pub(super) fn store_with_key(key: &Path) -> Store {
        Store::open(Path::new(":memory:"), key).unwrap()
    }

    pub(super) fn store() -> Store {
        store_with_key(&temp_key())
    }

    /// Makes `change` to the account `id`, saying it as [`patch_account`](crate::leader::api::accounts) does.
    pub(super) fn change(s: &Store, id: &str, change: AccountChange) -> Result<(), AccountError> {
        changes(s, id, [change])
    }

    pub(super) fn changes(
        s: &Store,
        id: &str,
        changes: impl IntoIterator<Item = AccountChange>,
    ) -> Result<(), AccountError> {
        let system = crate::leader::store::Actor::system();
        let changes: Vec<_> = (changes.into_iter())
            .map(|change| {
                let event = crate::leader::accounts::event_for(&system, change.action(), id, "ok");
                (change, event)
            })
            .collect();
        s.change_account(id, &changes).unwrap()
    }

    /// What `f` gives, and each security event it said, in order, as its action, subject and outcome.
    pub(super) fn recording<T>(f: impl FnOnce() -> T) -> (T, Vec<(String, String, String)>) {
        let mut gave = None;
        let said = crate::logs::said(|| gave = Some(f()));
        let events = said
            .into_iter()
            .filter(|(_, class, kind, _)| (class.as_str(), kind.as_str()) == ("api", "recorded"))
            .map(|(_, _, _, fields)| {
                let field = |key: &str| {
                    fields
                        .iter()
                        .find(|(k, _)| k == key)
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default()
                };
                (field("action"), field("subject"), field("outcome"))
            })
            .collect();
        (gave.expect("f ran"), events)
    }

    /// The actions in `events`, in order.
    pub(super) fn actions(events: &[(String, String, String)]) -> Vec<&str> {
        events.iter().map(|(action, _, _)| action.as_str()).collect()
    }

    pub(super) const NOW: i64 = 1_700_000_000_000;

    #[test]
    fn a_panic_mid_write_leaves_the_store_working_and_the_write_undone() {
        let s = store();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut conn = s.conn();
            let tx = conn.transaction().unwrap();
            tx.execute("INSERT INTO settings (key, value) VALUES ('half', 'written')", ())
                .unwrap();
            panic!("mid-write");
        }));
        assert!(panicked.is_err());
        assert_eq!(s.setting("half").unwrap(), None);
        s.put_settings(&[("after", "x".to_string())], None).unwrap();
        assert_eq!(s.setting("after").unwrap().as_deref(), Some("x"));
    }
    pub(super) const AN_HOUR: i64 = 60 * 60 * 1000;

    pub(super) fn a_code(id: &str, hash: &str, max_uses: i64, expires_at: i64) -> NewEnrollmentCode {
        NewEnrollmentCode {
            id: id.to_string(),
            code_hash: hash.to_string(),
            fingerprint: "fp".to_string(),
            group_id: "default".to_string(),
            minted_by: "u_1".to_string(),
            minted_at: NOW,
            expires_at: Some(expires_at),
            max_uses: Some(max_uses),
            kind: WorkerKind::Permanent,
        }
    }

    #[test]
    fn setting_a_hue_twice_replaces_rather_than_duplicates() {
        let s = store();
        s.set_group_hue("west", 120, None).unwrap();
        s.set_group_hue("west", 200, None).unwrap();
        let hues = s.group_hues().unwrap();
        assert_eq!(hues.len(), 1);
        assert_eq!(hues.get("west"), Some(&200));
    }

    #[test]
    fn two_groups_each_keep_their_own_hue() {
        let s = store();
        s.set_group_hue("west", 120, None).unwrap();
        s.set_group_hue("east", 300, None).unwrap();
        let hues = s.group_hues().unwrap();
        assert_eq!(hues.get("west"), Some(&120));
        assert_eq!(hues.get("east"), Some(&300));
    }

    pub(super) fn new_user<'a>(id: &'a str, username: &'a str) -> NewLocalUser<'a> {
        NewLocalUser {
            id,
            username,
            display_name: "A Person",
            password_hash: "$argon2id$v=19$m=64,t=1,p=1$c2FsdHNhbHQ$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYQ",
            must_change: false,
        }
    }

    /// A setting nobody has touched is an absent row, so the default applies and the leader does not have to tell
    /// a stored zero from an unset one.
    #[test]
    fn an_unset_setting_reads_as_the_default() {
        let store = store();
        assert_eq!(store.setting(<Lifetimes as StoredSettings>::KEY).unwrap(), None);
        assert_eq!(Lifetimes::read(&store).unwrap(), Lifetimes::default());
    }

    #[test]
    fn session_timeouts_survive_a_write_and_a_read() {
        let store = store();
        let chosen = Lifetimes::new(Duration::from_secs(15 * 60), Duration::from_secs(8 * 60 * 60)).unwrap();
        store.put_settings(&[chosen.entry()], None).unwrap();
        assert_eq!(Lifetimes::read(&store).unwrap(), chosen);

        // Writing again replaces rather than duplicating: the key is the primary key.
        let again = Lifetimes::new(Duration::from_secs(5 * 60), Duration::from_secs(60 * 60)).unwrap();
        store.put_settings(&[again.entry()], None).unwrap();
        assert_eq!(Lifetimes::read(&store).unwrap(), again);
    }

    /// A change to how long a session lives says who made it.
    #[test]
    fn a_settings_write_says_who_made_it() {
        let store = store();
        let event = crate::leader::accounts::event_for(
            &crate::leader::store::Actor::system(),
            "session-timeouts",
            "leader",
            "idle=900s absolute=28800s",
        );
        let chosen = Lifetimes::new(Duration::from_secs(900), Duration::from_secs(28800)).unwrap();
        let ((), recorded) = recording(|| store.put_settings(&[chosen.entry()], Some(&event)).unwrap());

        assert_eq!(Lifetimes::read(&store).unwrap(), chosen);
        assert!(
            recorded
                .iter()
                .any(|(action, _, outcome)| action == "session-timeouts" && outcome.contains("900")),
            "the settings changed, and no security event names who made them: {recorded:?}"
        );
    }

    #[test]
    fn a_sealed_setting_is_stored_sealed_and_opens_only_under_its_own_name() {
        let store = store();
        let sealed = store.sealed_setting("git.remote.token", "s3cret").unwrap();
        assert!(!sealed.contains("s3cret"));
        store
            .put_settings(&[("git.remote.token", sealed.clone()), ("elsewhere", sealed)], None)
            .unwrap();
        assert_eq!(
            store
                .opened_setting("git.remote.token")
                .unwrap()
                .as_ref()
                .map(Secret::expose),
            Some("s3cret")
        );
        assert!(
            store.opened_setting("elsewhere").unwrap().is_none(),
            "bound to its name"
        );
        assert!(store.opened_setting("unset").unwrap().is_none());
        let empty = store.sealed_setting("git.remote.token", "").unwrap();
        store.put_settings(&[("git.remote.token", empty)], None).unwrap();
        assert!(
            store.opened_setting("git.remote.token").unwrap().is_none(),
            "empty reads as unset"
        );
    }

    #[test]
    fn a_stored_pair_that_no_longer_validates_is_reported() {
        let store = store();
        let stored = |text: &str| store.put_settings(&[("session", text.to_string())], None).unwrap();
        stored(r#"{"idleSeconds": 86400, "absoluteSeconds": 3600}"#);
        let e = Lifetimes::read(&store).unwrap_err();
        assert!(e.contains("could never be reached"), "{e}");

        stored(r#"{"idleSeconds": "half an hour"}"#);
        let e = Lifetimes::read(&store).unwrap_err();
        assert!(e.starts_with("session: invalid type"), "{e}");
    }

    /// A write the store refuses says no line.
    #[test]
    fn a_refused_write_says_nothing() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let (refused, events) = recording(|| change(&s, "u_1", AccountChange::Enabled(false)));
        assert_eq!(refused, Err(AccountError::LastAdministrator));
        assert_eq!(events, [], "a refused disable was said");
    }

    #[test]
    fn an_audited_action_names_whom_its_ids_belong_to() {
        let s = store();
        s.bootstrap_administrator(NewLocalUser {
            id: "u_admin",
            username: "admin",
            display_name: "Dana",
            password_hash: "x",
            must_change: false,
        })
        .unwrap();
        let said = crate::logs::said(|| {
            for (actor, target) in [("u_admin", "u_admin"), ("system", "")] {
                s.record_security_event(&SecurityEvent {
                    recorded: Default::default(),
                    id: format!("e-{actor}"),
                    at: 1,
                    actor: actor.into(),
                    by_agent: false,
                    action: "login".into(),
                    target: target.into(),
                    target_id: None,
                    outcome: "ok".into(),
                });
            }
        });
        let fields: Vec<_> = said
            .iter()
            .filter(|(_, class, kind, _)| (class.as_str(), kind.as_str()) == ("api", "recorded"))
            .map(|(_, _, _, f)| f)
            .collect();
        let named = |f: &Vec<(String, String)>, key: &str| f.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone());
        assert_eq!(named(fields[0], "actor").as_deref(), Some("Dana"));
        assert_eq!(named(fields[0], "subject").as_deref(), Some("Dana"));
        assert_eq!(named(fields[0], "actor_id").as_deref(), Some("u_admin"));
        assert_eq!(named(fields[0], "subject_id").as_deref(), Some("u_admin"));
        assert_eq!(named(fields[1], "actor").as_deref(), Some("system"), "a reserved actor");
        assert_eq!(named(fields[1], "actor_id"), None, "which has no other name");
    }

    /// What an agent does is recorded as done by its person's agent, under the name the account has at that time.
    #[test]
    fn an_agents_audited_action_says_it_was_the_agents() {
        let s = store();
        s.bootstrap_administrator(new_user("u_admin", "admin")).unwrap();
        change(&s, "u_admin", AccountChange::DisplayName("Dana".into())).unwrap();
        let actor = |event_by: Actor| {
            let event = crate::leader::accounts::event_for(&event_by, "role-put", "", "ok");
            let said = crate::logs::said(|| s.record_security_event(&event));
            let (.., fields) = said
                .into_iter()
                .find(|(_, _, kind, _)| kind == "recorded")
                .expect("logged");
            let named = |key: &str| fields.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone());
            (named("actor").unwrap(), named("actor_id"))
        };
        let id = Some("u_admin".to_string());
        assert_eq!(actor(Actor::account("u_admin", "D")), ("Dana".to_string(), id.clone()));
        assert_eq!(actor(Actor::agent_of("u_admin", "D")), ("Dana (agent)".to_string(), id));
    }

    /// An API key and an enrollment code have no name, so a line about one says what it is for, with its id in a field of
    /// its own, and a rename says the new name.
    #[test]
    fn an_audited_action_describes_a_key_and_a_code_and_a_rename_says_the_new_name() {
        let s = store();
        let event = |target: &str| {
            crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "a", target, "ok")
        };
        let exporter = NewKeyAccount {
            id: "u_key",
            display_name: "exporter",
        };
        s.create_key_account(exporter, &[], &event("u_key")).unwrap();
        let said = crate::logs::said(|| {
            for (id, label) in [("key_1", "ci"), ("key_2", "")] {
                let key = NewApiKey {
                    id,
                    label,
                    token_hash: id,
                    created_at: NOW,
                    expires_at: None,
                };
                s.create_api_key("u_key", key, &event(id)).unwrap().unwrap();
            }
            assert!(s.revoke_api_key("u_key", "key_1", NOW, &event("key_1")).unwrap());
            for (id, group) in [("j1", "edge"), ("j2", "")] {
                let code = NewEnrollmentCode {
                    group_id: group.into(),
                    ..a_code(id, id, 1, NOW + AN_HOUR)
                };
                s.create_enrollment_code_recorded(&code, &event(id)).unwrap();
            }
            change(&s, "u_key", AccountChange::DisplayName("shipper".into())).unwrap();
        });
        let field = |fields: &[(String, String)], key: &str| {
            let found = fields.iter().find(|(k, _)| k == key);
            found.map(|(_, v)| v.clone()).unwrap_or_default()
        };
        let subjects: Vec<_> = (said.iter())
            .filter(|(_, _, kind, _)| kind == "recorded")
            .map(|(.., fields)| (field(fields, "subject"), field(fields, "subject_id")))
            .collect();
        assert_eq!(
            subjects,
            [
                ("key \"ci\" of exporter", "key_1"),
                ("key of exporter", "key_2"),
                ("key \"ci\" of exporter", "key_1"),
                ("code for worker group edge", "j1"),
                ("code", "j2"),
                ("shipper", "u_key"),
            ]
            .map(|(subject, id)| (subject.to_string(), id.to_string()))
        );
    }

    /// A refusal is said at warn. Every other outcome is a success, said at info, its detail with it.
    #[test]
    fn an_audited_refusal_is_a_warning_and_anything_else_is_news() {
        let s = store();
        let said = crate::logs::said(|| {
            for outcome in ["ok", "refused", "rotation-begun"] {
                s.record_security_event(&SecurityEvent {
                    recorded: Default::default(),
                    id: format!("e-{outcome}"),
                    at: 1,
                    actor: "system".into(),
                    by_agent: false,
                    action: "authority-rotation".into(),
                    target: "leader".into(),
                    target_id: None,
                    outcome: outcome.into(),
                });
            }
        });
        let levels: Vec<_> = said
            .iter()
            .filter(|(_, class, kind, _)| (class.as_str(), kind.as_str()) == ("api", "recorded"))
            .map(|(level, _, _, _)| *level)
            .collect();
        assert_eq!(
            levels,
            vec![tracing::Level::INFO, tracing::Level::WARN, tracing::Level::INFO]
        );
    }

    // -- schema ------------------------------------------------------------

    /// A file that has had every step applied is at the version this build serves, and opening it again applies
    /// nothing.
    #[test]
    fn opening_twice_leaves_the_schema_where_it_was() {
        let dir = std::env::temp_dir().join(format!("smeltr-migrate-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("twice.db");
        let _ = std::fs::remove_file(&db);
        let key = temp_key();

        let first = Store::open(&db, &key).unwrap();
        first.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        drop(first);

        let again = Store::open(&db, &key).unwrap();
        assert!(again.any_user_exists().unwrap(), "the account survived reopening");
        let version: i64 = again
            .conn
            .lock()
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version as usize, STEPS.len());
    }

    /// A damaged file is refused at open, naming the file and where to get it back from.
    #[test]
    fn a_damaged_database_is_refused() {
        let dir = std::env::temp_dir().join(format!("smeltr-damaged-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("leader.db");
        let _ = std::fs::remove_file(&db);
        let key = temp_key();
        let store = Store::open(&db, &key).unwrap();
        store.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        drop(store);
        // A second sound start, whose copy holds the account.
        drop(Store::open(&db, &key).unwrap());

        // Garbage over page 2, a table's root: the header still reads, so it is the integrity check that finds it.
        let mut bytes = std::fs::read(&db).unwrap();
        let page = usize::from(u16::from_be_bytes([bytes[16], bytes[17]]));
        bytes[page..2 * page].fill(0xA5);
        std::fs::write(&db, &bytes).unwrap();

        let refused = Store::open(&db, &key).err().expect("a damaged file opened").message;
        assert!(refused.contains(&db.display().to_string()), "{refused}");
        assert!(
            refused.contains("damaged") && refused.contains("a backup of your own"),
            "{refused}"
        );

        // The copy the sound start kept is named, and it is the store as that start found it.
        let previous = previous_path(&db);
        assert!(refused.contains(&previous.display().to_string()), "{refused}");
        std::fs::rename(&previous, &db).unwrap();
        for sidecar in ["-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{sidecar}", db.display()));
        }
        let restored = Store::open(&db, &key).unwrap();
        assert!(restored.get_user("u_1").unwrap().is_some());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// An index whose key no longer matches its table: every page still reads, so only the full check finds it.
    fn flip_an_index_key(db: &Path) {
        let conn = Connection::open(db).unwrap();
        let root: i64 = conn
            .query_row(
                "SELECT rootpage FROM sqlite_master WHERE name = 'sqlite_autoindex_users_1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        drop(conn);
        let mut bytes = std::fs::read(db).unwrap();
        let page = match u16::from_be_bytes([bytes[16], bytes[17]]) {
            1 => 65536,
            size => usize::from(size),
        };
        let (from, to) = ((root as usize - 1) * page, root as usize * page);
        let at = bytes[from..to]
            .windows(3)
            .position(|w| w == b"u_1")
            .expect("the index page holds the key");
        bytes[from + at + 2] = b'9';
        std::fs::write(db, &bytes).unwrap();
    }

    /// An ordinary start reads every page and no more; a start that will run steps checks each index against its
    /// table as well, since the steps are about to rewrite the file.
    #[test]
    fn a_start_that_will_upgrade_checks_the_indexes_and_an_ordinary_one_does_not() {
        let dir = std::env::temp_dir().join(format!("smeltr-index-damage-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("leader.db");
        let _ = std::fs::remove_file(&db);
        let key = temp_key();
        let store = Store::open(&db, &key).unwrap();
        store.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        drop(store);

        flip_an_index_key(&db);
        drop(Store::open(&db, &key).expect("an ordinary start takes the quick check"));

        // One step behind: this start would run it.
        let conn = Connection::open(&db).unwrap();
        conn.pragma_update(None, "user_version", (STEPS.len() - 1) as i64)
            .unwrap();
        drop(conn);
        let refused = Store::open(&db, &key)
            .err()
            .expect("a start about to upgrade opened")
            .message;
        assert!(
            refused.contains("damaged") && refused.contains("sqlite_autoindex_users_1"),
            "{refused}"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A file a newer build broke for this one is refused (`steps`).
    #[test]
    fn a_database_from_a_newer_build_is_refused() {
        let dir = std::env::temp_dir().join(format!("smeltr-migrate-newer-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("newer.db");
        let _ = std::fs::remove_file(&db);
        let key = temp_key();
        drop(Store::open(&db, &key).unwrap());

        let conn = Connection::open(&db).unwrap();
        conn.pragma_update(None, "user_version", (STEPS.len() + 1) as i64)
            .unwrap();
        conn.execute("UPDATE min_reader SET steps = ?1", [(STEPS.len() + 1) as i64])
            .unwrap();
        drop(conn);

        match Store::open(&db, &key) {
            Err(e) => assert!(e.message.contains("newer build"), "{}", e.message),
            Ok(_) => panic!("a database from a newer build was opened"),
        }
    }

    pub(super) fn role_event(action: &str, target: &str) -> SecurityEvent {
        crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), action, target, "ok")
    }

    /// The names left by roles deleted before step 16 go with it.
    #[test]
    fn the_role_cleanup_step_takes_the_names_of_deleted_roles_off_accounts() {
        assert!(!super::super::steps::is_additive(STEPS[15]));
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..15]).unwrap();
        conn.execute_batch(
            "INSERT INTO roles (name) VALUES ('kept');
             INSERT INTO users (id, auth_source, display_name, enabled, generation, created_at, updated_at)
                 VALUES ('u_2', 'local', 'Bob', 1, 1, 0, 0);
             INSERT INTO account_roles (user_id, auth_source, roles) VALUES ('u_2', 'local', '[\"gone\",\"kept\",\"administrator\"]');",
        )
        .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", STEPS).unwrap();
        let roles: String = conn
            .query_row("SELECT roles FROM account_roles WHERE user_id = 'u_2'", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(roles, r#"["kept","administrator"]"#);
    }

    /// Step 21 moves each section's keys into one value its type reads, leaves out what was empty or not a number so
    /// the default applies, and leaves a credential under its own key.
    #[test]
    fn the_sections_step_moves_each_setting_into_its_section() {
        assert!(!super::super::steps::is_additive(STEPS[20]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..20]).unwrap();
        for (key, value) in [
            ("agents.enabled", "true"),
            ("agents.provider", "openai"),
            ("agents.model", "gpt"),
            ("agents.keep_days", "30"),
            ("agents.context_tokens", "lots"),
            ("agents.api_key", "sealed"),
            ("acme.enabled", "false"),
            ("acme.names", " a.test, ,b\"c\u{1}.test,"),
            ("acme.challenge", "dns-01"),
            ("acme.eab_key_id", "kid"),
            ("acme.dns.provider", "cloudflare"),
            ("oidc.enabled", "true"),
            ("oidc.client_id", "smeltr"),
            ("oidc.groups_claim", ""),
            ("git.remote.url", "https://git.test/x.git"),
            ("git.remote.poll_seconds", "0"),
            ("git.remote.approve_pushes", "true"),
            ("session.idle_seconds", "900"),
            ("session.absolute_seconds", "7200"),
            ("updates.check", "false"),
            ("workers.ephemeral_forget_after_seconds", "120"),
            ("log_levels", "{}"),
        ] {
            conn.execute("INSERT INTO settings (key, value) VALUES (?1, ?2)", [key, value])
                .unwrap();
        }
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", STEPS).unwrap();
        let mut stmt = conn.prepare("SELECT key, value FROM settings ORDER BY key").unwrap();
        let stored: Vec<(String, String)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let section = |key: &str| -> serde_json::Value {
            let (_, value) = stored.iter().find(|(k, _)| k == key).unwrap();
            serde_json::from_str(value).unwrap()
        };
        let keys: Vec<&str> = stored.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            keys,
            [
                "acme",
                "agents",
                "agents.api_key",
                "git.remote",
                "log_levels",
                "oidc",
                "session",
                "updates",
                "workers"
            ]
        );
        assert_eq!(
            section("agents"),
            serde_json::json!({"enabled": true, "provider": "openai", "model": "gpt", "keepDays": 30})
        );
        assert_eq!(
            section("acme"),
            serde_json::json!({"enabled": false, "names": ["a.test", "b\"c\u{1}.test"], "challenge": "dns-01",
                "eabKeyId": "kid", "dnsProvider": "cloudflare"})
        );
        assert_eq!(
            section("oidc"),
            serde_json::json!({"enabled": true, "clientId": "smeltr"})
        );
        assert_eq!(
            section("git.remote"),
            serde_json::json!({"url": "https://git.test/x.git", "pollSeconds": 0, "approvePushes": true})
        );
        assert_eq!(
            section("session"),
            serde_json::json!({"idleSeconds": 900, "absoluteSeconds": 7200})
        );
        assert_eq!(section("updates"), serde_json::json!({"check": false}));
        assert_eq!(
            section("workers"),
            serde_json::json!({"ephemeralForgetAfterSeconds": 120})
        );

        // Each reads as its own type, the default standing in for what was left out.
        let agents: crate::leader::model::Settings = serde_json::from_value(section("agents")).unwrap();
        assert_eq!(agents.context, crate::leader::model::Settings::default().context);
        let acme: crate::leader::acme::Settings = serde_json::from_value(section("acme")).unwrap();
        assert_eq!(acme.challenge, crate::leader::acme::Challenge::Dns01);
        let remote: crate::leader::remote::Remote = serde_json::from_value(section("git.remote")).unwrap();
        assert_eq!(remote.fetch_every(), None);
        let lifetimes: Lifetimes = serde_json::from_value(section("session")).unwrap();
        assert_eq!(lifetimes.absolute, Duration::from_secs(7200));
        serde_json::from_value::<crate::leader::updates::Checking>(section("updates")).unwrap();
        serde_json::from_value::<crate::leader::forget::Forgetting>(section("workers")).unwrap();
    }

    /// Step 20 drops the table of security events that an earlier store kept, and an older build can no longer use the
    /// store.
    #[test]
    fn the_security_events_step_drops_the_table_and_is_breaking() {
        assert!(!super::super::steps::is_additive(STEPS[19]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..19]).unwrap();
        conn.execute_batch(
            "INSERT INTO security_events (at, actor, action, target, outcome) VALUES (0, 'u_1', 'login', 'ada', 'ok');",
        )
        .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..20]).unwrap();
        let tables: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name IN ('security_events', 'security_events_at')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tables, 0);
        let min_reader: i64 = conn
            .query_row("SELECT steps FROM min_reader", [], |row| row.get(0))
            .unwrap();
        assert_eq!(min_reader, 20);
    }

    /// Step 18 drops an override that names the service syslogReceiver, and keeps every other.
    #[test]
    fn the_log_levels_step_drops_an_override_naming_syslog_receiver() {
        assert!(!super::super::steps::is_additive(STEPS[17]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..17]).unwrap();
        let levels = r#"{"default":"info","overrides":[{"service":"syslogReceiver","level":"debug"},{"service":"kafka","level":"warn"},{"class":"sources","level":"debug"}]}"#;
        conn.execute("INSERT INTO settings (key, value) VALUES ('log_levels', ?1)", [levels])
            .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", STEPS).unwrap();
        let value: String = conn
            .query_row("SELECT value FROM settings WHERE key = 'log_levels'", [], |row| {
                row.get(0)
            })
            .unwrap();
        let levels: crate::heartbeat::LogLevels = serde_json::from_str(&value).unwrap();
        let named: Vec<_> = levels.overrides.iter().map(|o| o.names()).collect();
        assert_eq!(
            named,
            [
                Some(crate::heartbeat::Named::Service("kafka")),
                Some(crate::heartbeat::Named::Class("sources"))
            ]
        );
        assert_eq!(levels.default.as_deref(), Some("info"));
    }

    /// A summary an older build kept on an answer stands, after the step, as a fresh start before the person's
    /// message it was written ahead of, and the turns after it keep their order.
    #[test]
    fn the_summary_step_makes_a_summary_on_an_answer_a_fresh_start() {
        assert!(!super::super::steps::is_additive(STEPS[18]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..18]).unwrap();
        let answer = |text: &str, summary: Option<&str>| {
            let mut answer = serde_json::json!({"Answered": {"text": text, "calls": [], "stop": "Done",
                "usage": {"input": 1, "output": 1}, "native": {"role": "assistant", "content": text}}});
            if let Some(summary) = summary {
                answer["Answered"]["summary"] = summary.into();
            }
            answer.to_string()
        };
        let said = |text: &str| serde_json::json!({"Asked": [{"Text": text}]}).to_string();
        for (seq, turn) in [
            said("first"),
            answer("one", None),
            said("second"),
            answer("two", Some("older")),
            answer("two again", Some("S")),
            said("third"),
            answer("three", Some("T")),
        ]
        .iter()
        .enumerate()
        {
            conn.execute(
                "INSERT INTO agent_turns (conversation_id, seq, turn) VALUES ('c', ?1, ?2)",
                rusqlite::params![seq as i64 + 1, turn],
            )
            .unwrap();
        }
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", STEPS).unwrap();
        let turns: Vec<crate::leader::model::Turn> = conn
            .prepare("SELECT turn FROM agent_turns WHERE conversation_id = 'c' ORDER BY seq")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|t| serde_json::from_str(&t.unwrap()).unwrap())
            .collect();
        let fresh = |summary: &str| {
            crate::leader::model::Turn::Fresh(crate::leader::model::Fresh {
                summary: Some(summary.to_string()),
                tokens: 0,
            })
        };
        assert_eq!(turns.len(), 9);
        let places: Vec<i64> = conn
            .prepare("SELECT seq FROM agent_turns WHERE conversation_id = 'c' ORDER BY seq")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            places,
            (1..=9).collect::<Vec<i64>>(),
            "each turn's seq stays its place, counted from 1"
        );
        let summaries: i64 = conn
            .query_row(
                "SELECT count(*) FROM agent_turns WHERE json_type(turn, '$.Answered.summary') IS NOT NULL",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(summaries, 0);
        // The newest summary written ahead of a message is the one kept.
        assert_eq!(turns[2], fresh("S"));
        assert_eq!(turns[3], serde_json::from_str(&said("second")).unwrap());
        assert_eq!(turns[5], serde_json::from_str(&answer("two again", None)).unwrap());
        assert_eq!(turns[6], fresh("T"));
        assert_eq!(turns[7], serde_json::from_str(&said("third")).unwrap());
    }

    /// An OIDC account made before roles held everything by its flag. From the roles step on only its roles say what
    /// it holds, so the step clears the flag, leaves local accounts as they were, and shuts out builds that read it.
    #[test]
    fn the_roles_step_takes_the_flag_from_oidc_accounts_and_is_breaking() {
        assert!(!super::super::steps::is_additive(STEPS[6]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..6]).unwrap();
        conn.execute_batch(
            "INSERT INTO users (id, auth_source, display_name, administrator, created_at, updated_at)
             VALUES ('u_local', 'local', 'admin', 1, 0, 0), ('u_oidc', 'oidc', 'someone', 1, 0, 0);",
        )
        .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..7]).unwrap();
        let flags: Vec<(String, i64)> = conn
            .prepare("SELECT id, administrator FROM users ORDER BY id")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(flags, [("u_local".to_string(), 1), ("u_oidc".to_string(), 0)]);
        let min_reader: i64 = conn
            .query_row("SELECT steps FROM min_reader", [], |row| row.get(0))
            .unwrap();
        assert_eq!(min_reader, 7);
    }

    /// A build without the step would read a key account as local, and both administrator flags it drops.
    #[test]
    fn the_key_account_step_is_breaking() {
        assert!(!super::super::steps::is_additive(STEPS[13]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..14]).unwrap();
        let min_reader: i64 = conn
            .query_row("SELECT steps FROM min_reader", [], |row| row.get(0))
            .unwrap();
        assert_eq!(min_reader, 14);
    }

    /// Model, point 3: the step carries every role and flag over so nobody gains or loses anything. A role keeps
    /// the group it was named for; one marked administrator gives its groups to the built-in role and goes; one
    /// already called administrator keeps its areas under another name; a local account with the flag holds the
    /// role; agent permissions of everything name the role, with deployer everywhere.
    #[test]
    fn the_administrator_role_step_carries_every_role_and_flag_over() {
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..13]).unwrap();
        conn.execute_batch(
            "INSERT INTO users (id, auth_source, display_name, administrator, created_at, updated_at)
             VALUES ('u_local', 'local', 'admin', 1, 0, 0), ('u_oidc', 'oidc', 'someone', 0, 0, 0);
             INSERT INTO roles (name, administrator)
             VALUES ('payments', 0), ('smeltr-admins', 1), ('ops', 1), ('administrator', 0);
             INSERT INTO role_areas (role, area, level)
             VALUES ('payments', 'payments', 'viewer'), ('administrator', 'search', 'editor'), ('ops', 'x', 'viewer');
             INSERT INTO agent_permissions (user_id, permissions)
             VALUES ('u_local', '{\"kind\":\"everything\"}'),
                    ('u_oidc', '{\"kind\":\"upto\",\"default\":\"viewer\",\"areas\":{\"x\":\"editor\"}}');",
        )
        .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..14]).unwrap();
        let rows = |sql: &str| -> Vec<(String, String)> {
            conn.prepare(sql)
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        let pairs = |p: &[(&str, &str)]| -> Vec<(String, String)> {
            p.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
        };
        assert_eq!(
            rows("SELECT role, group_name FROM role_groups ORDER BY role, group_name"),
            pairs(&[
                ("administrator", "ops"),
                ("administrator", "smeltr-admins"),
                ("administrator (group)", "administrator"),
                ("payments", "payments"),
            ])
        );
        assert_eq!(
            rows("SELECT role, area FROM role_areas ORDER BY role"),
            pairs(&[("administrator (group)", "search"), ("payments", "payments")])
        );
        assert_eq!(
            rows("SELECT user_id, roles FROM account_roles"),
            pairs(&[("u_local", "[\"administrator\"]")])
        );
        let flags: i64 = conn
            .query_row(
                "SELECT (SELECT count(*) FROM pragma_table_info('users') WHERE name = 'administrator')
                      + (SELECT count(*) FROM pragma_table_info('roles') WHERE name = 'administrator')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(flags, 0);
        let agent: Vec<(String, AgentPermissions)> =
            rows("SELECT user_id, permissions FROM agent_permissions ORDER BY user_id")
                .into_iter()
                .map(|(id, json)| (id, serde_json::from_str(&json).unwrap()))
                .collect();
        assert_eq!(
            agent,
            [
                (
                    "u_local".to_string(),
                    AgentPermissions {
                        administrator: true,
                        default: Level::Deployer,
                        areas: std::collections::BTreeMap::new(),
                    }
                ),
                (
                    "u_oidc".to_string(),
                    AgentPermissions {
                        administrator: false,
                        default: Level::Viewer,
                        areas: std::collections::BTreeMap::from([("x".to_string(), Level::Editor)]),
                    }
                ),
            ]
        );
    }

    #[test]
    fn the_deleted_accounts_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[14]));
    }

    /// A build without the agent step would read an autonomous agent as local, and so as an administrator.
    #[test]
    fn the_agent_step_is_breaking() {
        assert!(!super::super::steps::is_additive(STEPS[7]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..8]).unwrap();
        let min_reader: i64 = conn
            .query_row("SELECT steps FROM min_reader", [], |row| row.get(0))
            .unwrap();
        assert_eq!(min_reader, 8);
    }

    /// A build without conversations never reads them, so rolling back past the step loses only them.
    #[test]
    fn the_conversation_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[8]));
    }

    /// Autonomous agents leave no account behind, and a build that still reads them cannot open the file.
    #[test]
    fn the_step_that_removes_autonomous_agents_deletes_their_accounts_and_is_breaking() {
        assert!(!super::super::steps::is_additive(STEPS[9]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..9]).unwrap();
        conn.execute_batch(
            "INSERT INTO users (id, auth_source, display_name, administrator, created_at, updated_at)
             VALUES ('u_local', 'local', 'admin', 1, 0, 0), ('u_agent', 'agent', 'Night shift', 0, 0, 0);
             INSERT INTO agent_accounts (user_id, auth_source, roles) VALUES ('u_agent', 'agent', '[]');
             INSERT INTO agent_permissions (user_id, permissions)
             VALUES ('u_local', '{}'), ('u_agent', '{}');",
        )
        .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..10]).unwrap();
        let ids = |sql: &str| -> Vec<String> {
            conn.prepare(sql)
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        assert_eq!(ids("SELECT id FROM users"), ["u_local"]);
        assert_eq!(ids("SELECT user_id FROM agent_permissions"), ["u_local"]);
        assert!(conn.prepare("SELECT 1 FROM agent_accounts").is_err());
        let min_reader: i64 = conn
            .query_row("SELECT steps FROM min_reader", [], |row| row.get(0))
            .unwrap();
        assert_eq!(min_reader, 10);
    }

    /// Older builds can open a file that holds instructions their agents do not read.
    #[test]
    fn the_agent_instructions_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[24]));
    }

    /// Older builds can still open a file this step has run on, so rolling back past it costs nothing.
    #[test]
    fn the_single_worker_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[2]));
    }

    /// An older build sends no alerts, so the table it does not know of changes nothing it does.
    #[test]
    fn the_alerts_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[16]));
    }

    #[test]
    fn what_a_channel_was_told_is_kept_until_it_clears_or_the_channel_goes() {
        let s = store();
        let told = |channel: &str, warning: &str| AlertTold {
            channel: channel.into(),
            warning: warning.into(),
            told_at: 5,
            body: "{}".into(),
        };
        s.record_alerts_told(&[told("a", "w1"), told("a", "w2"), told("b", "w1")], &[])
            .unwrap();
        s.record_alerts_told(&[], &[("a".into(), "w1".into())]).unwrap();
        assert_eq!(s.alerts_told().unwrap(), vec![told("a", "w2"), told("b", "w1")]);
        s.forget_alert_channels(&["b".into()]).unwrap();
        assert_eq!(s.alerts_told().unwrap(), vec![told("b", "w1")]);
    }

    /// The provider's name for an account is only shown, so a build without it loses nothing it relies on.
    #[test]
    fn the_oidc_login_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[5]));
    }

    /// A build without the OIDC step would read an OIDC account as local, so the step shuts such builds out.
    #[test]
    fn the_oidc_step_is_breaking() {
        assert!(!super::super::steps::is_additive(STEPS[4]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..4]).unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..5]).unwrap();
        let min_reader: i64 = conn
            .query_row("SELECT steps FROM min_reader", [], |row| row.get(0))
            .unwrap();
        assert_eq!(min_reader, 5);
    }

    /// A file whose ledgers were written before their sizes were kept takes each size from what it holds, and keeps
    /// it from there.
    #[test]
    fn the_ledger_size_step_counts_the_ledgers_already_written() {
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..3]).unwrap();
        conn.execute_batch(
            "INSERT INTO source_holds (grp, source, place, holder) VALUES ('g', 'logs', 'p', 'w1'), ('g', 'empty', 'p', 'w1');
             INSERT INTO source_ledger (grp, source, place, item, entry) VALUES ('g', 'logs', 'p', 'a', 'v'), ('g', 'logs', 'p', 'b', 'v');",
        )
        .unwrap();
        // Up to the step that moved the assignments out of `source_holds`.
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..22]).unwrap();
        conn.execute("DELETE FROM source_ledger WHERE item = 'a'", []).unwrap();
        conn.execute(
            "INSERT INTO source_ledger (grp, source, place, item, entry) VALUES ('g', 'empty', 'p', 'c', 'v')",
            [],
        )
        .unwrap();
        let sizes: Vec<(String, i64)> = conn
            .prepare("SELECT source, ledger_entries FROM source_holds ORDER BY source")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(sizes, [("empty".to_string(), 1), ("logs".to_string(), 1)]);
    }

    /// The step to assignments of every kind is breaking, and keeps every source's assignment, its worker and its
    /// cursor.
    #[test]
    fn the_assignments_step_keeps_every_source_s_assignment() {
        assert!(!super::super::steps::is_additive(STEPS[22]));
        let mut conn = Connection::open_in_memory().unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..22]).unwrap();
        conn.execute_batch(
            "INSERT INTO source_holds (grp, source, place, holder, cursor) VALUES ('g', 'logs', 'p', 'w1', 'c'), ('h', 'files', 'q', 'w2', NULL);",
        )
        .unwrap();
        super::super::steps::upgrade_sqlite(&mut conn, "leader.db", &STEPS[..23]).unwrap();
        let assignments: Vec<(String, String, String, String, String, Option<String>)> = conn
            .prepare("SELECT grp, kind, name, place, worker, cursor FROM assignments ORDER BY grp")
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let assignment = |grp: &str, name: &str, place: &str, worker: &str, cursor: Option<&str>| {
            let text = |t: &str| t.to_string();
            (
                text(grp),
                text("source"),
                text(name),
                text(place),
                text(worker),
                cursor.map(text),
            )
        };
        assert_eq!(
            assignments,
            [
                assignment("g", "logs", "p", "w1", Some("c")),
                assignment("h", "files", "q", "w2", None)
            ]
        );
        let min_reader: i64 = conn
            .query_row("SELECT steps FROM min_reader", [], |row| row.get(0))
            .unwrap();
        assert_eq!(min_reader, 23);
    }

    /// The first start with `ledgers.db` copies the ledgers `leader.db` kept for the holds `leader.db` still keeps,
    /// and `leader.db` keeps none after the copy, so a `ledgers.db` started later starts empty.
    #[test]
    fn the_first_start_with_ledgers_db_copies_what_leader_db_kept() {
        let dir = std::env::temp_dir().join(format!("smeltr-ledgers-copied-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (db, key) = (dir.join("leader.db"), dir.join("sealing.key"));
        // What a leader from before `ledgers.db` wrote.
        Store::open(&db, &key)
            .unwrap()
            .conn()
            .execute_batch(
                "INSERT INTO assignments (grp, kind, name, place, worker) VALUES ('g', 'source', 'logs', 'p', 'w1');
                 INSERT INTO source_ledger (grp, source, place, item, entry)
                 VALUES ('g', 'logs', 'p', 'a', 'v'), ('g', 'logs', 'p', 'b', 'v'), ('g', 'forgotten', 'p', 'c', 'v');",
            )
            .unwrap();
        for file in ["ledgers.db", "ledgers.db-wal", "ledgers.db-shm"] {
            let _ = std::fs::remove_file(dir.join(file));
        }
        // A start that stopped after `ledgers.db`'s steps and before the copy.
        drop(Ledgers::open(&dir.join("ledgers.db")).unwrap());
        let assigned = SourceKey {
            source: "logs".to_string(),
            place: "p".to_string(),
        };
        let items = |store: &Store, key: &SourceKey| -> Vec<String> {
            let page = store.ledger_page("g", key, None, 10).unwrap();
            page.into_iter().map(|e| e.item).collect()
        };

        let store = Store::open(&db, &key).unwrap();
        assert_eq!(items(&store, &assigned), ["a", "b"]);
        let forgotten = SourceKey {
            source: "forgotten".to_string(),
            ..assigned.clone()
        };
        assert!(items(&store, &forgotten).is_empty(), "a ledger nobody holds was copied");
        assert_eq!(store.assigned_sources().unwrap()[0].ledger_entries, 2);

        let gone = Progress {
            cursor: None,
            added: Vec::new(),
            removed: vec!["b".to_string()],
        };
        store.apply_source_progress("g", &assigned, &gone).unwrap();
        drop(store);
        let store = Store::open(&db, &key).unwrap();
        assert_eq!(
            items(&store, &assigned),
            ["a"],
            "a later start copied the old ledger again"
        );
        let left: i64 = store
            .conn()
            .query_row("SELECT count(*) FROM source_ledger", [], |row| row.get(0))
            .unwrap();
        assert_eq!(left, 0, "leader.db kept the ledgers it copied");
        drop(store);

        for file in ["ledgers.db", "ledgers.db-wal", "ledgers.db-shm"] {
            let _ = std::fs::remove_file(dir.join(file));
        }
        let store = Store::open(&db, &key).unwrap();
        assert!(
            items(&store, &assigned).is_empty(),
            "a new ledgers.db took a stale ledger"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // -- keeping the file to its owner -------------------------------------

    /// The database holds password verifiers, so a copy of it is offline-attackable. On a host with the usual
    /// umask SQLite would create it mode `0644`.
    #[cfg(unix)]
    #[test]
    fn the_database_and_its_sidecars_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("smeltr-private-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("leader.db");
        let _ = std::fs::remove_file(&db);
        let store = Store::open(&db, &temp_key()).unwrap();
        // A write, so the WAL exists to be checked.
        store
            .create_enrollment_code(&a_code("j1", "deadbeef", 1, i64::MAX))
            .unwrap();
        make_private(&db).unwrap();

        for suffix in ["", "-wal"] {
            let mut name = db.as_os_str().to_os_string();
            name.push(suffix);
            let path = std::path::PathBuf::from(name);
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o077, 0, "{} is mode {:03o}", path.display(), mode & 0o777);
        }
        let dir_mode = std::fs::metadata(&dir).unwrap().permissions().mode();
        assert_eq!(dir_mode & 0o077, 0, "the directory is mode {:03o}", dir_mode & 0o777);
    }

    /// An upgraded install keeps whatever mode it already had, so opening one has to narrow it rather than trust
    /// it.
    #[cfg(unix)]
    #[test]
    fn opening_an_existing_permissive_database_tightens_it() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("smeltr-private-upgrade-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("leader.db");
        let _ = std::fs::remove_file(&db);
        drop(Store::open(&db, &temp_key()).unwrap());

        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();
        drop(Store::open(&db, &temp_key()).unwrap());

        let mode = std::fs::metadata(&db).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "still mode {:03o} after reopening", mode & 0o777);
    }

    /// A mode stricter than this asks for is the operator's choice and is left alone.
    #[cfg(unix)]
    #[test]
    fn a_stricter_mode_is_left_as_it_was() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("smeltr-private-strict-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("leader.db");
        let _ = std::fs::remove_file(&db);
        drop(Store::open(&db, &temp_key()).unwrap());

        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o400)).unwrap();
        make_private(&db).unwrap();
        let mode = std::fs::metadata(&db).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o400, "a read-only database was widened");
    }
}
