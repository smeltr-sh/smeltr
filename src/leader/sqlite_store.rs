//! `Store` on one SQLite file, one connection behind a `Mutex`. Every write is an operator action, never a
//! per-heartbeat one, but a single-worker source's assignment and progress: those are what its assigned worker's
//! heartbeat says.
//!
//! The secrets encryption key is not in this file and not in the leader's data directory (`secrets`). It is read per
//! operation rather than held: operator actions are rare, and a key that is not resident is not in a core dump.

use crate::core::time::now_millis;
use crate::sync::{Mutex, MutexGuard};
use std::path::{Path, PathBuf};

use rusqlite::{Connection, ErrorCode, OptionalExtension};

use super::access::{ADMINISTRATOR, AgentPermissions, Level, Role};
use super::ledgers::Ledgers;
use super::secrets::{self, EncryptionKey, Sealed, Secret};
use super::store::{
    AccountChange, AccountError, Actor, AlertTold, ApiKeyRecord, AssignedSource, AuthSource, ConversationRecord,
    Custody, EnrollmentCodeRecord, Issued, Kept, KeyStanding, KeyState, LocalCredentialRecord, NewApiKey,
    NewEnrollmentCode, NewKeyAccount, NewLocalUser, OidcIdentityRecord, OidcSignIn, PresentedKey, SecretFormat,
    SecretRecord, SecurityEvent, SourceAssignment, Spend, StoreError, StoredValue, Unopenable, UsableEnrollmentCode,
    UserRecord, WorkerCredentialRecord, WorkerKind,
};
use super::tls::KeyType;
use crate::heartbeat::{AssignmentKey, AssignmentKind, LedgerEntry, SourceKey};
use crate::io::Progress;

/// The setting that lists the keys a regeneration replaced, comma-separated.
const RETIRED_KEY_IDS: &str = "secrets.retired_key_ids";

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

impl From<secrets::KeyError> for StoreError {
    fn from(e: secrets::KeyError) -> StoreError {
        StoreError::failed(e.0)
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

fn conversation_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ConversationRecord> {
    Ok(ConversationRecord {
        id: row.get(0)?,
        user_id: row.get(1)?,
        title: row.get(2)?,
        created_at: row.get(3)?,
        updated_at: row.get(4)?,
    })
}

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

    /// The key, writing one if there is none and nothing is sealed yet. Refused while the key is broken: a value
    /// sealed then is one the restored key could not open.
    fn key_for_sealing(&self) -> Result<EncryptionKey, StoreError> {
        if let Some(problem) = self.key_standing()?.problem() {
            return Err(StoreError::conflict(problem));
        }
        Ok(secrets::load_or_create(&self.secret_key)?)
    }

    /// The key ids every sealed value carries, and which value each newest copy is, keyed the way
    /// [`Unopenable`] names it.
    fn sealed_by(&self) -> Result<Vec<(Unopenable, String)>, StoreError> {
        let conn = self.conn();
        let mut newest = conn.prepare(
            "SELECT v.name, v.key_id,
                    EXISTS (SELECT 1 FROM certificate_chains c WHERE c.name = v.name AND c.version = v.version)
               FROM secret_versions v
              WHERE v.version = (SELECT MAX(version) FROM secret_versions WHERE name = v.name)
              ORDER BY v.name",
        )?;
        let mut out = newest
            .query_map((), |row| {
                let name = row.get(0)?;
                let value = if row.get(2)? {
                    Unopenable::Certificate(name)
                } else {
                    Unopenable::Secret(name)
                };
                Ok((value, row.get(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        // A sealed setting is told apart by its shape: nothing else a setting holds is a key id, a nonce of the
        // one length a sealed value carries, and hex, separated by colons.
        let mut settings = conn.prepare("SELECT key, value FROM settings ORDER BY key")?;
        for row in settings.query_map((), |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))? {
            let (key, value) = row?;
            if let Some(sealed) = Sealed::from_text(&value) {
                out.push((Unopenable::Setting(key), sealed.key_id().to_string()));
            }
        }
        Ok(out)
    }

    /// Every key id any stored version carries, older versions included.
    fn every_key_id(&self) -> Result<std::collections::BTreeSet<String>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT DISTINCT key_id FROM secret_versions")?;
        Ok(stmt
            .query_map((), |row| row.get::<_, String>(0))?
            .collect::<Result<_, _>>()?)
    }

    /// The keys a regeneration replaced, whose values read as values to enter again.
    fn retired_key_ids(&self) -> Result<std::collections::BTreeSet<String>, StoreError> {
        Ok(self
            .setting(RETIRED_KEY_IDS)?
            .map(|ids| ids.split(',').filter(|id| !id.is_empty()).map(str::to_string).collect())
            .unwrap_or_default())
    }

    /// The key if there is one. Absent means every stored value is unusable, which is a fact to report rather than
    /// an error, and never a reason to write a key.
    fn key_if_any(&self) -> Result<Option<EncryptionKey>, StoreError> {
        Ok(secrets::load(&self.secret_key)?)
    }

    /// The sealed value stored as `(name, version)`, or `None` when that version is not held.
    fn sealed(conn: &Connection, name: &str, version: i64) -> Result<Option<Sealed>, StoreError> {
        let mut stmt =
            conn.prepare("SELECT key_id, nonce, ciphertext FROM secret_versions WHERE name = ?1 AND version = ?2")?;
        let row = stmt
            .query_row((name, version), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })
            .optional()?;
        let Some((key_id, nonce, ciphertext)) = row else {
            return Ok(None);
        };
        Sealed::from_parts(key_id, &nonce, ciphertext).map(Some).ok_or_else(|| {
            StoreError::failed(format!(
                "secret {name:?} v{version}: its stored nonce is the wrong length"
            ))
        })
    }

    fn insert_version(
        conn: &Connection,
        name: &str,
        version: i64,
        sealed: &Sealed,
        format: SecretFormat,
        chain: Option<&str>,
    ) -> Result<(), StoreError> {
        conn.execute(
            "INSERT INTO secret_versions (name, version, set_at, key_id, nonce, ciphertext, format)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                name,
                version,
                now_millis(),
                sealed.key_id(),
                sealed.nonce(),
                sealed.ciphertext(),
                format.as_str(),
            ],
        )?;
        if let Some(chain) = chain {
            conn.execute(
                "INSERT INTO certificate_chains (name, version, chain) VALUES (?1, ?2, ?3)",
                (name, version, chain),
            )?;
        }
        Ok(())
    }

    /// Declares `name` with its first value where it is leader-stored, and what makes it a certificate where that
    /// value is a certificate's private key.
    fn create(
        &self,
        name: &str,
        custody: Custody,
        description: &str,
        value: Option<&str>,
        certificate: Option<CertificateParts>,
        event: Option<&SecurityEvent>,
    ) -> Result<(), StoreError> {
        let (chain, kept) = certificate.map_or((None, None), |c| (Some(c.chain), c.kept));
        if !crate::config_file::is_safe_secret_name(name) {
            return Err(StoreError::invalid(crate::config_file::unsafe_secret_name(name)));
        }
        // Sealed before the row is written, so a key that cannot be created leaves no half-made secret behind.
        let sealed = match (custody, value) {
            (Custody::LeaderStored, Some(value)) => Some((
                self.key_for_sealing()?.seal(name, value.as_bytes()),
                SecretFormat::of(value),
            )),
            (Custody::LeaderStored, None) => {
                return Err(StoreError::invalid(format!(
                    "secret {name:?} is leader-stored, so it needs a value"
                )));
            }
            (Custody::WorkerLocal, None) => None,
            (Custody::WorkerLocal, Some(_)) => {
                return Err(StoreError::invalid(format!(
                    "secret {name:?} is worker-local, so its value is never the leader's to hold"
                )));
            }
        };

        let mut conn = self.conn();
        // One transaction: a secret that exists with no version would be a leader-stored credential the fleet can
        // never obtain, and nothing would say why.
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO secrets (name, custody, description, next_version) VALUES (?1, ?2, ?3, 1)",
            (name, custody.as_str(), description),
        )?;
        if inserted == 0 {
            return Err(StoreError::conflict(format!("secret {name:?} already exists")));
        }
        if let Some((sealed, format)) = &sealed {
            let version = Self::take_version(&tx, name)?.expect("the row this transaction just inserted");
            Self::insert_version(&tx, name, version, sealed, *format, chain)?;
        }
        match kept {
            Some(Kept::Issued(issued)) => {
                let names = serde_json::to_string(&issued.names).map_err(|e| StoreError::failed(e.to_string()))?;
                tx.execute(
                    "INSERT INTO issued_certificates (name, names, validity_days, key_type) VALUES (?1, ?2, ?3, ?4)",
                    (name, names, issued.validity_days, issued.key_type.as_str()),
                )?;
            }
            Some(Kept::Acme) => {
                tx.execute("INSERT INTO acme_certificates (name) VALUES (?1)", (name,))?;
            }
            None => {}
        }
        if let Some(event) = event {
            tx.note(event);
        }
        tx.commit()?;
        Ok(())
    }

    /// Seals `value` as a new version of `name`, with its certificate chain where it is a certificate's private key.
    fn add_version(
        &self,
        name: &str,
        value: &str,
        chain: Option<&str>,
        event: Option<&SecurityEvent>,
    ) -> Result<i64, StoreError> {
        let sealed = self.key_for_sealing()?.seal(name, value.as_bytes());
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let version = Self::take_version(&tx, name)?
            .ok_or_else(|| StoreError::not_found(format!("no leader-stored secret named {name:?}")))?;
        Self::insert_version(&tx, name, version, &sealed, SecretFormat::of(value), chain)?;
        if let Some(event) = event {
            // The version is the store's to take, so the line names it here.
            let target = format!("{} version {version}", event.target);
            tx.note(&SecurityEvent {
                target,
                ..event.clone()
            });
        }
        tx.commit()?;
        Ok(version)
    }

    /// Takes the next version number for `name` and advances the counter, in one statement so two rotations at
    /// once cannot both take it. `None` when there is no such leader-stored secret.
    fn take_version(conn: &Connection, name: &str) -> Result<Option<i64>, StoreError> {
        let mut stmt = conn.prepare(
            "UPDATE secrets SET next_version = next_version + 1
              WHERE name = ?1 AND custody = 'leader-stored'
          RETURNING next_version - 1",
        )?;
        Ok(stmt.query_row((name,), |row| row.get(0)).optional()?)
    }
}

/// What a secret being declared as a certificate carries beside its key: the chain, and how this leader keeps it up
/// to date where it does.
struct CertificateParts<'a> {
    chain: &'a str,
    kept: Option<&'a Kept>,
}

/// Marks an enrollment code withdrawn, once. `withdrawn_at IS NULL` in the predicate is what makes a second withdrawal
/// answer "already gone" rather than moving the date.
const WITHDRAW_CODE: &str = "UPDATE enrollment_codes SET withdrawn_at = ?2 WHERE id = ?1 AND withdrawn_at IS NULL";

/// What makes an enrollment code one that can still bring a worker in. Spliced into the two queries that ask it, so the
/// listing a warning is derived from and the withdrawal a cutover performs cannot come to mean different things.
/// Named rather than positional, because their other bindings differ.
const USABLE_CODE: &str = "withdrawn_at IS NULL AND (expires_at IS NULL OR expires_at > :now) \
                           AND (max_uses IS NULL OR uses < max_uses)";

/// The order both of those answer in: an operator reads the one they just minted first.
const NEWEST_FIRST: &str = "ORDER BY minted_at DESC, id";

fn insert_enrollment_code(conn: &Connection, code: &NewEnrollmentCode) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO enrollment_codes
                (id, code_hash, fingerprint, group_id, minted_by, minted_at, expires_at, max_uses, kind)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        (
            &code.id,
            &code.code_hash,
            &code.fingerprint,
            &code.group_id,
            &code.minted_by,
            code.minted_at,
            code.expires_at,
            code.max_uses,
            code.kind.as_str(),
        ),
    )?;
    Ok(())
}

/// What spending an enrollment code reads of the one its secret names.
struct Presented {
    id: String,
    expires_at: Option<i64>,
    withdrawn_at: Option<i64>,
    fingerprint: String,
    kind: WorkerKind,
}

/// The worker kind in column `at`. The schema's own check admits nothing else.
fn kind_at(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<WorkerKind> {
    let kind: String = row.get(at)?;
    WorkerKind::parse(&kind).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            at,
            rusqlite::types::Type::Text,
            format!("{kind:?} is not a worker kind").into(),
        )
    })
}

/// The columns [`credential_row`] reads, in its order, for a query over `worker_credentials`. When a worker was
/// brought in is its enrollment code's to say.
const CREDENTIAL_COLUMNS: &str = "worker_id, token_hash, revoked, used, kind,
    (SELECT MIN(used_at) FROM enrollment_code_uses
      WHERE enrollment_code_uses.worker_id = worker_credentials.worker_id)";

/// A `worker_credentials` row selected as [`CREDENTIAL_COLUMNS`].
fn credential_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WorkerCredentialRecord> {
    Ok(WorkerCredentialRecord {
        worker_id: row.get(0)?,
        token_hash: row.get(1)?,
        revoked: row.get::<_, i64>(2)? != 0,
        used: row.get::<_, i64>(3)? != 0,
        kind: kind_at(row, 4)?,
        enrolled_at: row.get(5)?,
    })
}

/// The workers an enrollment code brought in, oldest first.
fn used_by(conn: &Connection, code_id: &str) -> Result<Vec<String>, StoreError> {
    let mut statement =
        conn.prepare("SELECT worker_id FROM enrollment_code_uses WHERE code_id = ?1 ORDER BY used_at, worker_id")?;
    Ok(statement
        .query_map((code_id,), |row| row.get(0))?
        .collect::<Result<Vec<String>, _>>()?)
}

impl Store {
    /// `code_hash` is already hashed; the store never sees a raw secret.
    pub fn create_enrollment_code(&self, code: &NewEnrollmentCode) -> Result<(), StoreError> {
        let conn = self.conn();
        insert_enrollment_code(&conn, code)
    }

    /// An enrollment code, and the security event saying who minted it, logged once it commits. An enrollment code
    /// that exists with nobody recorded as having asked for it is the failure this rules out.
    pub(crate) fn create_enrollment_code_recorded(
        &self,
        code: &NewEnrollmentCode,
        event: &SecurityEvent,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        insert_enrollment_code(&tx, code)?;
        tx.note(event);
        tx.commit()?;
        Ok(())
    }

    /// Every enrollment code still usable, and every enrollment code that brought a worker in, newest first. The second
    /// is provenance: which workers arrived on an enrollment code outlives the enrollment code itself.
    pub(crate) fn list_enrollment_codes(&self, now_ms: i64) -> Result<Vec<EnrollmentCodeRecord>, StoreError> {
        let conn = self.conn();
        // Still usable, or it brought somebody in. The second half is the provenance: which workers arrived on an
        // enrollment code is the question that outlives the enrollment code, and one that expired unused answers
        // nothing.
        let mut statement = conn.prepare(&format!(
            "SELECT id, fingerprint, group_id, minted_by, minted_at, expires_at, max_uses, uses, withdrawn_at, kind
               FROM enrollment_codes
              WHERE ({USABLE_CODE}) OR uses > 0
              {NEWEST_FIRST}"
        ))?;
        let rows: Vec<EnrollmentCodeRecord> = statement
            .query_map(rusqlite::named_params! { ":now": now_ms }, |row| {
                Ok(EnrollmentCodeRecord {
                    id: row.get(0)?,
                    fingerprint: row.get(1)?,
                    group_id: row.get(2)?,
                    minted_by: row.get(3)?,
                    minted_at: row.get(4)?,
                    expires_at: row.get(5)?,
                    max_uses: row.get(6)?,
                    uses: row.get(7)?,
                    withdrawn_at: row.get(8)?,
                    kind: kind_at(row, 9)?,
                    used_by: Vec::new(),
                })
            })?
            .collect::<Result<_, _>>()?;

        let mut used =
            conn.prepare("SELECT worker_id FROM enrollment_code_uses WHERE code_id = ?1 ORDER BY used_at, worker_id")?;
        rows.into_iter()
            .map(|code| {
                let used_by = used
                    .query_map((&code.id,), |row| row.get(0))?
                    .collect::<Result<Vec<String>, _>>()?;
                Ok(EnrollmentCodeRecord { used_by, ..code })
            })
            .collect()
    }

    /// The withdrawal [`Store::withdraw_enrollment_code_recorded`] makes, without the security event saying who made
    /// it.
    #[cfg(test)]
    pub(crate) fn withdraw_enrollment_code(&self, id: &str, now_ms: i64) -> Result<bool, StoreError> {
        let conn = self.conn();
        Ok(conn.execute(WITHDRAW_CODE, (id, now_ms))? > 0)
    }

    /// Withdraw the enrollment code `id` and log the security event saying who withdrew it once that commits; `false`
    /// if no enrollment code has that id. A spent enrollment code is withdrawn like any other: what it already brought
    /// in stays enrolled, and what it would have brought in no longer can. The row stays, marked withdrawn: which
    /// workers it brought in is what an operator acts on next, and deleting it leaves `enrollment_code_uses` rows
    /// belonging to nothing.
    pub(crate) fn withdraw_enrollment_code_recorded(
        &self,
        id: &str,
        event: &SecurityEvent,
    ) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let withdrawn = tx.execute(WITHDRAW_CODE, (id, event.at))? > 0;
        if withdrawn {
            tx.note(event);
        }
        tx.commit()?;
        Ok(withdrawn)
    }

    /// Every enrollment code that can still bring a worker in, newest first.
    pub(crate) fn list_usable_enrollment_codes(&self, now_ms: i64) -> Result<Vec<UsableEnrollmentCode>, StoreError> {
        let conn = self.conn();
        let mut usable = conn.prepare(&format!(
            "SELECT id, group_id, fingerprint FROM enrollment_codes WHERE {USABLE_CODE} {NEWEST_FIRST}"
        ))?;
        usable
            .query_map(rusqlite::named_params! { ":now": now_ms }, |row| {
                Ok(UsableEnrollmentCode {
                    id: row.get(0)?,
                    group_id: row.get(1)?,
                    fingerprint: row.get(2)?,
                })
            })?
            .collect::<Result<_, _>>()
            .map_err(Into::into)
    }

    /// Removes the credential this `token_hash` was issued for, where it is still the one `worker_id` holds.
    ///
    /// Removed rather than revoked: the token never reached the worker, so there is no identity to keep a record of,
    /// and a revoked row would occupy the worker id for good -- [`Store::spend_enrollment_code`] refuses one that has
    /// ever enrolled. The hash is in the predicate so this can only take back the row it was called about.
    pub(crate) fn remove_worker_credential(&self, worker_id: &str, token_hash: &str) -> Result<bool, StoreError> {
        let conn = self.conn();
        Ok(conn.execute(
            "DELETE FROM worker_credentials WHERE worker_id = ?1 AND token_hash = ?2",
            (worker_id, token_hash),
        )? > 0)
    }

    /// Gives a spend of `code_id` back, as one transaction: the credential `token_hash` bought, the row in
    /// `enrollment_code_uses` recording who took it, and the use itself.
    ///
    /// For a spend this leader cannot vouch for right now rather than one it will never vouch for -- the worker is told
    /// to retry the very same enrollment code, and a use left spent while nothing was issued for it would make that
    /// retry fail on an enrollment code with none left, or collide with the row this spend already wrote on one that
    /// has.
    pub(crate) fn unspend_enrollment_code(
        &self,
        code_id: &str,
        worker_id: &str,
        token_hash: &str,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM worker_credentials WHERE worker_id = ?1 AND token_hash = ?2",
            (worker_id, token_hash),
        )?;
        tx.execute(
            "DELETE FROM enrollment_code_uses WHERE code_id = ?1 AND worker_id = ?2",
            (code_id, worker_id),
        )?;
        tx.execute(
            "UPDATE enrollment_codes SET uses = uses - 1 WHERE id = ?1 AND uses > 0",
            (code_id,),
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Withdraws every enrollment code that can still bring a worker in and names a root outside `may_have_named`, each
    /// with the row saying so, in one transaction. Answers with the ids withdrawn.
    ///
    /// An enrollment code that already brought its workers in is left alone: it enrolls nobody else whatever it names,
    /// and withdrawing it would rewrite the provenance an operator reads it for.
    ///
    /// `event` is asked for a row per id, because which enrollment codes these are is not known until the transaction
    /// has read them -- and an enrollment code withdrawn with nobody recorded as having withdrawn it is the hole
    /// [`Store::withdraw_enrollment_code_recorded`] exists to avoid.
    pub(crate) fn withdraw_enrollment_codes_not_naming(
        &self,
        may_have_named: &[&str],
        now_ms: i64,
        event: &dyn Fn(&str) -> SecurityEvent,
    ) -> Result<Vec<String>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        // Read inside the transaction the withdrawal happens in, so an enrollment code spent between the two is not
        // withdrawn out from under the worker it just let in.
        let ids: Vec<String> = {
            let mut usable = tx.prepare(&format!(
                "SELECT id, fingerprint FROM enrollment_codes WHERE {USABLE_CODE} {NEWEST_FIRST}"
            ))?;
            // Filtered here rather than in the predicate: the roots an enrollment code may have been minted against are
            // a list this leader builds, and one of them is the empty fingerprint the worker inside this process is
            // minted an enrollment code against -- which a `<>` comparison selects and a cutover would then withdraw
            // out from under it, stopping this leader with it.
            usable
                .query_map(rusqlite::named_params! { ":now": now_ms }, |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .filter_map(|row| match row {
                    Ok((id, fingerprint)) => (!may_have_named.contains(&fingerprint.as_str())).then_some(Ok(id)),
                    Err(e) => Some(Err(e)),
                })
                .collect::<Result<_, _>>()?
        };
        for id in &ids {
            tx.execute(WITHDRAW_CODE, (id, now_ms))?;
            tx.note(&event(id));
        }
        tx.commit()?;
        Ok(ids)
    }

    /// Two questions about the authority, and both are asked here so neither can be answered against a state that has
    /// moved. `presented` is the root the pasted enrollment code names, which must be the one it was minted against:
    /// that value rides in the clear beside the secret and only the secret is hashed, so a holder can edit one and not
    /// the other, and an enrollment code edited to name no root leaves its worker trusting every platform root in place
    /// of the one it was given. `may_have_named` are the roots an enrollment code minted against them can still be
    /// spent for, which is about this leader having moved rather than the enrollment code having been edited.
    ///
    /// Spends one use against `worker_id` and stores its credential, or says why it could not.
    ///
    /// One transaction, because "this enrollment code brought in this worker" and "this worker holds this credential"
    /// are one fact. Spending first and storing after would burn a use on a worker that never got a credential.
    ///
    /// A worker this same enrollment code already brought in, holding a credential nothing has used, is retrying an
    /// enrollment whose answer it never received. It gets `token_hash` in place of that credential, and no second
    /// use is spent: it is the same worker.
    pub(crate) fn spend_enrollment_code(
        &self,
        code_hash: &str,
        worker_id: &str,
        token_hash: &str,
        now_ms: i64,
        presented: &str,
        may_have_named: &[&str],
    ) -> Result<Spend, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;

        let found = tx
            .query_row(
                "SELECT id, expires_at, withdrawn_at, fingerprint, kind FROM enrollment_codes WHERE code_hash = ?1",
                (code_hash,),
                |row| {
                    Ok(Presented {
                        id: row.get(0)?,
                        expires_at: row.get(1)?,
                        withdrawn_at: row.get(2)?,
                        fingerprint: row.get(3)?,
                        kind: kind_at(row, 4)?,
                    })
                },
            )
            .optional()?;
        let Some(Presented {
            id,
            expires_at,
            withdrawn_at,
            fingerprint,
            kind,
        }) = found
        else {
            return Ok(Spend::Unknown);
        };
        // Before the expiry: a withdrawn enrollment code is withdrawn whatever its dates say, and the two are different
        // things to be told.
        if withdrawn_at.is_some() {
            return Ok(Spend::Withdrawn);
        }
        if let Some(expires_at) = expires_at
            && now_ms >= expires_at
        {
            return Ok(Spend::Expired { expired_at: expires_at });
        }
        // The row's fingerprint, not the one pasted with the secret. Inside this transaction, so no cutover lands
        // between reading it and spending the use.
        //
        // What was pasted against what this leader wrote down. Asked before the rest, because an edited enrollment code
        // is about the request rather than about anything here having changed.
        if presented != fingerprint {
            return Ok(Spend::Altered);
        }
        if !may_have_named.contains(&fingerprint.as_str()) {
            return Ok(Spend::WrongAuthority);
        }

        // A retry: this enrollment code already brought this worker in, and the credential that bought has
        // authenticated nothing. The answer carrying it was lost or never kept, so the worker holds nothing. It is the
        // same worker, so no second use is spent. After the checks above, because a retry is still a spend of this
        // enrollment code, and a withdrawn one brings nobody in.
        let retried = tx.execute(
            "UPDATE worker_credentials SET token_hash = ?2
              WHERE worker_id = ?1 AND revoked = 0 AND used = 0
                AND EXISTS (SELECT 1 FROM enrollment_code_uses WHERE code_id = ?3 AND worker_id = ?1)",
            (worker_id, token_hash, &id),
        )?;
        if retried > 0 {
            tx.commit()?;
            return Ok(Spend::Spent {
                code_id: id,
                fingerprint,
            });
        }

        // `uses < max_uses` in the predicate is what makes two workers presenting the last use atomic: the second
        // matches zero rows and reads the count back as spent out.
        let taken = tx.execute(
            "UPDATE enrollment_codes SET uses = uses + 1 WHERE id = ?1 AND (max_uses IS NULL OR uses < max_uses)",
            (&id,),
        )?;
        if taken == 0 {
            let used_by = used_by(&tx, &id)?;
            return Ok(Spend::Exhausted { used_by });
        }

        // The credential in the same transaction. A worker id that has ever enrolled is refused here, and the
        // rollback gives the use back rather than spending it on a worker that got nothing.
        let stored = tx.execute(
            "INSERT OR IGNORE INTO worker_credentials (worker_id, token_hash, revoked, used, kind)
             VALUES (?1, ?2, 0, 0, ?3)",
            (worker_id, token_hash, kind.as_str()),
        )?;
        if stored == 0 {
            return Ok(Spend::AlreadyEnrolled);
        }
        tx.execute(
            "INSERT INTO enrollment_code_uses (code_id, worker_id, used_at) VALUES (?1, ?2, ?3)",
            (&id, worker_id, now_ms),
        )?;
        tx.commit()?;
        Ok(Spend::Spent {
            code_id: id,
            fingerprint,
        })
    }

    /// Errors if `worker_id` has ever enrolled, revoked or not. An enrollment code must not take over an existing
    /// worker's identity or resurrect a revoked one.
    #[cfg(test)]
    pub(crate) fn store_worker_credential(&self, worker_id: &str, token_hash: &str) -> Result<(), StoreError> {
        let conn = self.conn();
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO worker_credentials (worker_id, token_hash, revoked) VALUES (?1, ?2, 0)",
            (worker_id, token_hash),
        )?;
        if inserted == 0 {
            return Err(StoreError::conflict(format!(
                "worker {worker_id:?} is already enrolled; a worker that lost its credential \
                 needs a new worker id"
            )));
        }
        Ok(())
    }

    pub(crate) fn get_worker_credential_by_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<WorkerCredentialRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(&format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM worker_credentials WHERE token_hash = ?1"
        ))?;
        stmt.query_row((token_hash,), credential_row)
            .optional()
            .map_err(StoreError::from)
    }

    /// Records that this credential has authenticated a request, which ends the window in which a retried
    /// enrollment may replace it.
    pub(crate) fn mark_credential_used(&self, token_hash: &str) -> Result<(), StoreError> {
        let conn = self.conn();
        conn.execute(
            "UPDATE worker_credentials SET used = 1 WHERE token_hash = ?1 AND used = 0",
            (token_hash,),
        )?;
        Ok(())
    }

    /// Forgets an ephemeral worker that is gone: its credential, and what its enrollment code says it brought in, in
    /// one transaction. `false` where there was nothing to forget -- no such worker, a permanent one, or one revoked,
    /// which is kept so it stays out.
    pub(crate) fn forget_worker(&self, worker_id: &str) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let forgotten = tx.execute(
            "DELETE FROM worker_credentials WHERE worker_id = ?1 AND kind = 'ephemeral' AND revoked = 0",
            (worker_id,),
        )? > 0;
        // The enrollment code's count stays: it says how many it brought in. Its list says who is still there.
        if forgotten {
            tx.execute("DELETE FROM enrollment_code_uses WHERE worker_id = ?1", (worker_id,))?;
        }
        tx.commit()?;
        Ok(forgotten)
    }

    /// Removes a worker for good: revoked, and left out of [`Store::list_worker_credentials`] from now on. Its row
    /// stays, so its id is never enrolled again. `false` where no such worker has enrolled, or it is already removed.
    pub(crate) fn remove_worker(
        &self,
        worker_id: &str,
        now_ms: i64,
        event: Option<&SecurityEvent>,
    ) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let updated = tx.execute(
            "UPDATE worker_credentials SET revoked = 1, removed_at = ?2 WHERE worker_id = ?1 AND removed_at IS NULL",
            (worker_id, now_ms),
        )? > 0;
        if let (true, Some(event)) = (updated, event) {
            tx.note(event);
        }
        tx.commit()?;
        Ok(updated)
    }

    /// `false` if `worker_id` has never enrolled.
    pub(crate) fn revoke_worker_credential(
        &self,
        worker_id: &str,
        event: Option<&SecurityEvent>,
    ) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let updated = tx.execute(
            "UPDATE worker_credentials SET revoked = 1 WHERE worker_id = ?1",
            (worker_id,),
        )? > 0;
        if let (true, Some(event)) = (updated, event) {
            tx.note(event);
        }
        tx.commit()?;
        Ok(updated)
    }

    /// Every secret the leader knows, ordered by name.
    pub fn list_secrets(&self) -> Result<Vec<SecretRecord>, StoreError> {
        let key = self.key_if_any()?;
        let conn = self.conn();

        let mut names = conn.prepare(
            "SELECT name, description,
                    EXISTS (SELECT 1 FROM certificate_chains JOIN secret_versions USING (name, version)
                             WHERE name = s.name)
               FROM secrets s ORDER BY name",
        )?;
        let secrets = names
            .query_map((), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut held =
            conn.prepare("SELECT name, version, set_at, key_id, format FROM secret_versions ORDER BY name, version")?;
        let mut by_name: std::collections::HashMap<String, Vec<StoredValue>> = std::collections::HashMap::new();
        for row in held.query_map((), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })? {
            let (name, version, set_at, key_id, format) = row?;
            by_name.entry(name).or_default().push(StoredValue {
                version,
                set_at,
                // Compared rather than opened: which key sealed a row is enough to say whether this leader can
                // produce it, and listing the catalog has no business decrypting anything.
                usable: key.as_ref().is_some_and(|k| k.key_id() == key_id),
                format: format.as_deref().and_then(SecretFormat::parse),
            });
        }

        Ok(secrets
            .into_iter()
            .map(|(name, description, certificate)| SecretRecord {
                versions: by_name.remove(&name).unwrap_or_default(),
                name,
                description,
                certificate,
            })
            .collect())
    }

    /// Declares `name`. `value` is required for [`Custody::LeaderStored`] and refused for [`Custody::WorkerLocal`],
    /// whose value is never the leader's to hold. Errors if the name is taken or unusable as a name.
    pub(crate) fn create_secret(
        &self,
        name: &str,
        custody: Custody,
        description: &str,
        value: Option<&str>,
        event: Option<&SecurityEvent>,
    ) -> Result<(), StoreError> {
        self.create(name, custody, description, value, None, event)
    }

    /// Declares `name` as a certificate: a leader-stored secret holding `key`, with `chain` beside its first
    /// version. PEM both.
    pub fn create_certificate(
        &self,
        name: &str,
        description: &str,
        chain: &str,
        key: &str,
        event: Option<&SecurityEvent>,
    ) -> Result<(), StoreError> {
        self.create(
            name,
            Custody::LeaderStored,
            description,
            Some(key),
            Some(CertificateParts { chain, kept: None }),
            event,
        )
    }

    /// [`Store::create_certificate`] for one this leader keeps up to date as `kept` says.
    pub(crate) fn create_kept_certificate(
        &self,
        name: &str,
        description: &str,
        kept: &Kept,
        chain: &str,
        key: &str,
        event: Option<&SecurityEvent>,
    ) -> Result<(), StoreError> {
        self.create(
            name,
            Custody::LeaderStored,
            description,
            Some(key),
            Some(CertificateParts {
                chain,
                kept: Some(kept),
            }),
            event,
        )
    }

    /// The certificates this leader keeps up to date, each with how.
    pub(crate) fn kept_certificates(&self) -> Result<std::collections::BTreeMap<String, Kept>, StoreError> {
        let conn = self.conn();
        let mut out = std::collections::BTreeMap::new();
        let mut statement = conn.prepare("SELECT name FROM acme_certificates")?;
        for name in statement.query_map([], |row| row.get::<_, String>(0))? {
            out.insert(name?, Kept::Acme);
        }
        let mut statement = conn.prepare("SELECT name, names, validity_days, key_type FROM issued_certificates")?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?;
        for row in rows {
            let (name, names, validity_days, key_type) = row?;
            let names =
                serde_json::from_str(&names).map_err(|e| StoreError::failed(format!("{name:?}'s names: {e}")))?;
            let key_type = KeyType::parse(&key_type).ok_or_else(|| {
                StoreError::failed(format!("{name:?}'s key type {key_type:?} is not one this build makes"))
            })?;
            out.insert(
                name,
                Kept::Issued(Issued {
                    names,
                    validity_days,
                    key_type,
                }),
            );
        }
        Ok(out)
    }

    /// Changes how this leader issues `name` from now on. Errors where it does not issue it.
    pub(crate) fn set_issued(&self, name: &str, issued: &Issued) -> Result<(), StoreError> {
        let names = serde_json::to_string(&issued.names).map_err(|e| StoreError::failed(e.to_string()))?;
        let conn = self.conn();
        let updated = conn.execute(
            "UPDATE issued_certificates SET names = ?2, validity_days = ?3, key_type = ?4 WHERE name = ?1",
            (name, names, issued.validity_days, issued.key_type.as_str()),
        )?;
        if updated == 0 {
            return Err(StoreError::not_found(format!("this leader does not issue {name:?}")));
        }
        Ok(())
    }

    /// Seals `value` as a new version of `name` and returns its number -- what a bundle quotes to run it. Errors
    /// for an unknown name and for worker-local custody.
    ///
    /// Adds; it replaces nothing. Which older versions stop being kept is a policy decision the caller makes and
    /// applies with [`Store::delete_secret_version`], because it depends on what the fleet is running and the
    /// store cannot see that.
    pub(crate) fn add_secret_version(
        &self,
        name: &str,
        value: &str,
        event: Option<&SecurityEvent>,
    ) -> Result<i64, StoreError> {
        self.add_version(name, value, None, event)
    }

    /// [`Store::add_secret_version`] for a certificate: `key` sealed as the new version, `chain` beside it.
    pub fn add_certificate_version(
        &self,
        name: &str,
        chain: &str,
        key: &str,
        event: Option<&SecurityEvent>,
    ) -> Result<i64, StoreError> {
        self.add_version(name, key, Some(chain), event)
    }

    /// The chain beside `name`'s `version`, PEM. `None` for a secret that is not a certificate, or a version not held.
    pub(crate) fn certificate_chain(&self, name: &str, version: i64) -> Result<Option<String>, StoreError> {
        let conn = self.conn();
        Ok(conn
            .query_row(
                "SELECT chain FROM certificate_chains JOIN secret_versions USING (name, version)
                  WHERE name = ?1 AND version = ?2",
                (name, version),
                |row| row.get(0),
            )
            .optional()?)
    }

    /// `false` if `name` was not there. Takes every version with it.
    pub(crate) fn delete_secret(&self, name: &str, event: Option<&SecurityEvent>) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        tx.execute("DELETE FROM certificate_chains WHERE name = ?1", (name,))?;
        tx.execute("DELETE FROM issued_certificates WHERE name = ?1", (name,))?;
        tx.execute("DELETE FROM acme_certificates WHERE name = ?1", (name,))?;
        tx.execute("DELETE FROM secret_versions WHERE name = ?1", (name,))?;
        let gone = tx.execute("DELETE FROM secrets WHERE name = ?1", (name,))? > 0;
        if let (true, Some(event)) = (gone, event) {
            tx.note(event);
        }
        tx.commit()?;
        Ok(gone)
    }

    /// Forgets one version. `false` if that version was not held.
    pub(crate) fn delete_secret_version(
        &self,
        name: &str,
        version: i64,
        event: Option<&SecurityEvent>,
    ) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        tx.execute(
            "DELETE FROM certificate_chains WHERE name = ?1 AND version = ?2",
            (name, version),
        )?;
        let gone = tx.execute(
            "DELETE FROM secret_versions WHERE name = ?1 AND version = ?2",
            (name, version),
        )? > 0;
        if let (true, Some(event)) = (gone, event) {
            tx.note(event);
        }
        tx.commit()?;
        Ok(gone)
    }

    /// The values among `entitled` that a worker does not already hold, each with the chain beside it where it is a
    /// certificate entry's key, for delivery on the heartbeat. `entitled` is the exact `(name, version)` pairs the worker's group's bundle quotes.
    ///
    /// The one method here that returns a value, and it cannot be asked for one: it answers "what does this group
    /// lack", never "what is the value of X". A pair that is worker-local, unknown, no longer held, or sealed under
    /// a key the leader no longer has is passed over, so it reaches the worker as a credential it does not have --
    /// the same fact as an unset variable, and what names it does not open.
    pub fn secrets_for_delivery(
        &self,
        entitled: &[(String, i64)],
        held: &[(String, i64)],
    ) -> Result<Vec<crate::heartbeat::SecretDelivery>, StoreError> {
        let Some(key) = self.key_if_any()? else {
            return Ok(Vec::new());
        };
        let conn = self.conn();
        let mut out = Vec::new();
        for (name, version) in entitled {
            if held.iter().any(|(n, v)| n == name && v == version) {
                continue;
            }
            let Some(sealed) = Self::sealed(&conn, name, *version)? else {
                continue;
            };
            // An unopenable row is passed over rather than reported: the worker's own refusal names it, and this
            // answer carries values, not logs.
            let Some(Ok(value)) = key.open(name, &sealed).map(String::from_utf8) else {
                continue;
            };
            let chain = conn
                .query_row(
                    "SELECT chain FROM certificate_chains WHERE name = ?1 AND version = ?2",
                    (name, version),
                    |row| row.get(0),
                )
                .optional()?;
            out.push(crate::heartbeat::SecretDelivery {
                name: name.clone(),
                version: *version,
                value,
                chain,
            });
        }
        Ok(out)
    }

    /// Whether `candidate` is the value stored as `version` -- the only question the leader answers about one, and
    /// what tells an admin a credential still needs rotating without showing it to them. `false` for an unknown
    /// name, an unheld version, and a row the leader's key cannot open.
    pub(crate) fn verify_secret(&self, name: &str, version: i64, candidate: &str) -> Result<bool, StoreError> {
        let Some(key) = self.key_if_any()? else {
            return Ok(false);
        };
        let conn = self.conn();
        let Some(sealed) = Self::sealed(&conn, name, version)? else {
            return Ok(false);
        };
        Ok(key.verify(name, &sealed, candidate))
    }

    /// Every worker that has ever enrolled, revoked or not, ordered by `worker_id`, less those forgotten or removed. The only
    /// record of a worker that enrolled and never heartbeated.
    pub(crate) fn list_worker_credentials(&self) -> Result<Vec<WorkerCredentialRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(&format!(
            "SELECT {CREDENTIAL_COLUMNS} FROM worker_credentials WHERE removed_at IS NULL ORDER BY worker_id"
        ))?;
        let rows = stmt.query_map((), credential_row)?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Where the secrets encryption key stands against what is sealed under it.
    pub fn key_standing(&self) -> Result<KeyStanding, StoreError> {
        let key = self.key_if_any()?;
        // Only the newest copy of each value counts. An older version under a key since replaced is history: a leader
        // that lost its key before regeneration existed, and entered every secret again, is not broken.
        let sealed = self.sealed_by()?;
        let ids: std::collections::BTreeSet<&String> = sealed.iter().map(|(_, id)| id).collect();
        let retired = self.retired_key_ids()?;
        let held = key.as_ref().map(|k| k.key_id().to_string());
        let foreign = ids.iter().any(|&id| Some(id) != held.as_ref() && !retired.contains(id));
        let state = match held {
            None if ids.is_empty() => KeyState::Absent,
            None => KeyState::Missing,
            Some(key_id) if foreign => KeyState::Mismatched { key_id },
            Some(key_id) => KeyState::Held { key_id },
        };
        let opens = |id: &String| matches!(&state, KeyState::Held { key_id } if key_id == id);
        Ok(KeyStanding {
            path: self.secret_key.clone(),
            unopenable: sealed
                .into_iter()
                .filter(|(_, id)| !opens(id))
                .map(|(what, _)| what)
                .collect(),
            key: state,
        })
    }

    /// Writes a new secrets encryption key in place of one that is missing or does not match, and records the keys
    /// it replaces so the values they sealed read as values to enter again rather than as a wrong key. A
    /// mismatched key file is moved aside, not overwritten: it may yet be the right one for something. Refused
    /// while the key is not broken.
    pub(crate) fn regenerate_key(&self, event: &SecurityEvent) -> Result<KeyStanding, StoreError> {
        let standing = self.key_standing()?;
        if !standing.broken() {
            return Err(StoreError::conflict(
                "the secrets encryption key opens what is stored under it: there is nothing to regenerate".to_string(),
            ));
        }
        if let KeyState::Mismatched { .. } = standing.key {
            let now = now_millis() / 1000;
            let aside = PathBuf::from(format!("{}.replaced-{now}", self.secret_key.display()));
            std::fs::rename(&self.secret_key, &aside)
                .map_err(|e| StoreError::failed(format!("{}: {e}", self.secret_key.display())))?;
            tracing::warn!(
                name: "key_replaced", target: "secrets",
                path = %aside.display(),
                "moved aside a secrets encryption key that did not match the stored secrets"
            );
        }
        let key = secrets::load_or_create(&self.secret_key)?;
        let mut retired = self.retired_key_ids()?;
        retired.extend(self.every_key_id()?);
        retired.extend(self.sealed_by()?.into_iter().map(|(_, id)| id));
        retired.remove(key.key_id());
        let retired = retired.into_iter().collect::<Vec<_>>().join(",");
        self.put_settings(&[(RETIRED_KEY_IDS, retired)], Some(event))?;
        self.key_standing()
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

    /// Chooses `group_id`'s color, in degrees, replacing whatever was there. Never refused: color rides on no
    /// group's existence, so setting one for an id that is `"shared"`, or one that never becomes a real group, is
    /// equally fine.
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

    // -- assignments ----------------------------------------------------------

    /// Which worker `key` is assigned to in `group`, and the cursor a source resumes from. `None` when no worker ever
    /// has.
    pub(crate) fn assignment(&self, group: &str, key: &AssignmentKey) -> Result<Option<SourceAssignment>, StoreError> {
        let conn = self.conn();
        let assignment = conn
            .query_row(
                "SELECT worker, cursor FROM assignments WHERE grp = ?1 AND kind = ?2 AND name = ?3 AND place = ?4",
                (group, key.kind.as_str(), &key.name, &key.place),
                |row| {
                    Ok(SourceAssignment {
                        worker: row.get(0)?,
                        cursor: row.get(1)?,
                    })
                },
            )
            .optional()?;
        Ok(assignment)
    }

    /// Gives `key` in `group` to `worker`, and returns the cursor the source resumes from. The source's progress is
    /// kept.
    pub(crate) fn assign(&self, group: &str, key: &AssignmentKey, worker: &str) -> Result<Option<String>, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let cursor = tx.query_row(
            "INSERT INTO assignments (grp, kind, name, place, worker) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(grp, kind, name, place) DO UPDATE SET worker = excluded.worker
             RETURNING cursor",
            (group, key.kind.as_str(), &key.name, &key.place, worker),
            |row| row.get(0),
        )?;
        tx.commit()?;
        Ok(cursor)
    }

    /// Records what the assigned worker has delivered of `key`: an added entry replaces its item's, a removed item leaves
    /// the ledger, and a cursor replaces the one kept. The caller has checked that the progress is the assigned
    /// worker's, and keeps the assignment where it is until this returns. A key with no assigned worker keeps no
    /// cursor.
    ///
    /// The ledger is written first ([`Ledgers::write`]) and the cursor after it, so an error leaves the cursor where it
    /// was: the assigned worker sends the same progress again, and writing it again has the result of writing it once.
    pub(crate) fn apply_source_progress(
        &self,
        group: &str,
        key: &SourceKey,
        progress: &Progress,
    ) -> Result<(), StoreError> {
        self.ledgers.write(group, key, &progress.removed, &progress.added)?;
        if let Some(cursor) = &progress.cursor {
            self.conn().execute(
                "UPDATE assignments SET cursor = ?4 WHERE grp = ?1 AND kind = 'source' AND name = ?2 AND place = ?3",
                (group, &key.source, &key.place, cursor),
            )?;
        }
        Ok(())
    }

    /// Up to `limit` of `key`'s ledger entries in item order, starting after the item `after` ([`Ledgers::page`]).
    pub(crate) fn ledger_page(
        &self,
        group: &str,
        key: &SourceKey,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<LedgerEntry>, StoreError> {
        self.ledgers.page(group, key, after, limit)
    }

    /// Every assignment of a source, in every group and at every place, with its ledger's size. One read of each store
    /// for the whole fleet, so a page polling it costs two queries however many sources there are. The size is kept as
    /// the ledger changes, so reading it counts nothing.
    pub fn assigned_sources(&self) -> Result<Vec<AssignedSource>, StoreError> {
        let sizes = self.ledgers.sizes()?;
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT grp, name, place, worker FROM assignments WHERE kind = 'source' ORDER BY grp, name, place",
        )?;
        let rows = stmt
            .query_map([], |row| {
                let name: (String, String, String) = (row.get(0)?, row.get(1)?, row.get(2)?);
                let ledger_entries = sizes.get(&name).copied().unwrap_or(0);
                let (group, source, place) = name;
                Ok(AssignedSource {
                    group,
                    key: SourceKey { source, place },
                    worker: row.get(3)?,
                    ledger_entries,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Every hold of either kind, by group.
    pub(crate) fn assigned(&self) -> Result<Vec<(String, AssignmentKey)>, StoreError> {
        let conn = self.conn();
        let mut stmt =
            conn.prepare("SELECT grp, kind, name, place FROM assignments ORDER BY grp, kind, name, place")?;
        let rows = stmt
            .query_map([], |row| {
                let kind = match row.get::<_, String>(1)?.as_str() {
                    "source" => AssignmentKind::Source,
                    "table" => AssignmentKind::Table,
                    other => {
                        let unknown = format!("an assignment of the unknown kind {other:?}").into();
                        return Err(rusqlite::Error::FromSqlConversionFailure(
                            1,
                            rusqlite::types::Type::Text,
                            unknown,
                        ));
                    }
                };
                Ok((
                    row.get(0)?,
                    AssignmentKey {
                        kind,
                        name: row.get(2)?,
                        place: row.get(3)?,
                    },
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Forgets `key` in `group`: its assignment, and a source's cursor and whole ledger. For a source no bundle reads
    /// any more, or a table no worker writes; a source or table that comes back starts afresh. The ledger goes first,
    /// so an error between the two leaves an assignment that reads everything again rather than a ledger nobody keeps.
    pub(crate) fn forget(&self, group: &str, key: &AssignmentKey) -> Result<(), StoreError> {
        let source = key.kind == AssignmentKind::Source;
        if source {
            let ledger = SourceKey {
                source: key.name.clone(),
                place: key.place.clone(),
            };
            self.ledgers.forget(group, &ledger)?;
        }
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM assignments WHERE grp = ?1 AND kind = ?2 AND name = ?3 AND place = ?4",
            (group, key.kind.as_str(), &key.name, &key.place),
        )?;
        if source {
            tx.execute(
                "DELETE FROM source_ledger WHERE grp = ?1 AND source = ?2 AND place = ?3",
                (group, &key.name, &key.place),
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    // -- accounts ----------------------------------------------------------

    /// Whether any account exists at all. What bootstrap asks before creating the first administrator; the answer
    /// is only ever a hint, since [`Store::bootstrap_administrator`] re-checks it inside its own transaction.
    pub(crate) fn any_user_exists(&self) -> Result<bool, StoreError> {
        let conn = self.conn();
        let n: i64 = conn.query_row("SELECT EXISTS (SELECT 1 FROM users)", [], |row| row.get(0))?;
        Ok(n != 0)
    }

    /// Create the first administrator. `Ok(false)` when an account already existed, in which case nothing was
    /// written: the check and the insert are one transaction, so exactly one of two concurrent bootstraps wins.
    pub(crate) fn bootstrap_administrator(&self, user: NewLocalUser<'_>) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let occupied: i64 = tx.query_row("SELECT EXISTS (SELECT 1 FROM users)", [], |row| row.get(0))?;
        if occupied != 0 {
            return Ok(false);
        }
        insert_local_user(&tx, &user)?;
        insert_given_roles(&tx, user.id, AuthSource::Local, &[ADMINISTRATOR.to_string()])?;
        tx.commit()?;
        Ok(true)
    }

    /// Create an enabled local account alongside the accounts already there, holding the roles `roles` names.
    ///
    /// `event` is logged once the account commits, and not if it does not: an account that exists with no record of
    /// who created it is the one case a security event is for.
    pub fn create_local_user(
        &self,
        user: NewLocalUser<'_>,
        roles: &[String],
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        if username_taken(&tx, user.username)? {
            return Ok(Err(AccountError::UsernameTaken));
        }
        insert_local_user(&tx, &user)?;
        insert_given_roles(&tx, user.id, AuthSource::Local, roles)?;
        tx.note(event);
        tx.commit()?;
        Ok(Ok(()))
    }

    /// The roles an administrator gave the account `user_id`, by name. Empty for an OIDC account, whose roles its
    /// provider's groups give.
    pub fn given_roles(&self, user_id: &str) -> Result<Vec<String>, StoreError> {
        let conn = self.conn();
        given_roles_in(&conn, user_id)
    }

    /// Make every change in `changes` to an account, each with its security event, or none of them when one is refused.
    ///
    /// Roles are refused for an OIDC account. Taking the administrator role or disabling is refused when it would
    /// leave no enabled administrator holding a password. Display names may repeat: the id tells accounts apart.
    /// Disabling ends every session and revokes every key the account holds, so enabling it again brings back none
    /// of them.
    pub fn change_account(
        &self,
        user_id: &str,
        changes: &[(AccountChange, SecurityEvent)],
    ) -> Result<Result<(), AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let source: Option<String> = tx
            .query_row("SELECT auth_source FROM users WHERE id = ?1", (user_id,), |row| {
                row.get(0)
            })
            .optional()?;
        let Some(source) = source else {
            return Ok(Err(AccountError::NoSuchUser));
        };
        for (change, event) in changes {
            // Counted inside the transaction and excluding this account, so two changes running at once serialize
            // and the second sees the first's effect rather than the roster they both started from.
            if change.ends_administering() && others_who_can_sign_in(&tx, user_id)? == 0 {
                return Ok(Err(AccountError::LastAdministrator));
            }
            match change {
                AccountChange::DisplayName(name) => {
                    tx.execute("UPDATE users SET display_name = ?2 WHERE id = ?1", (user_id, name))?;
                }
                AccountChange::Roles(roles) => {
                    let source = match AuthSource::parse(&source) {
                        Some(AuthSource::Oidc) | None => return Ok(Err(AccountError::HeldByProvider)),
                        Some(source) => source,
                    };
                    give_roles(&tx, user_id, source, roles)?;
                }
                AccountChange::Enabled(enabled) => {
                    tx.execute("UPDATE users SET enabled = ?2 WHERE id = ?1", (user_id, enabled))?;
                    // Disabling moves the generation in the same transaction. Ending the in-memory sessions is a
                    // separate step, so a login that passed verification just before the disable could issue one
                    // afterward: refused while the account is disabled, and valid again the moment it is re-enabled.
                    // Moving the generation is what makes re-enabling revive nothing.
                    if !enabled {
                        bump_generation(&tx, user_id)?;
                        tx.execute(
                            "UPDATE api_keys SET revoked_at = ?2 WHERE user_id = ?1 AND revoked_at IS NULL",
                            (user_id, event.at),
                        )?;
                    }
                }
            }
            tx.execute("UPDATE users SET updated_at = ?2 WHERE id = ?1", (user_id, event.at))?;
            tx.note(event);
        }
        tx.commit()?;
        Ok(Ok(()))
    }

    /// Every account, however it signs in, oldest first.
    pub fn list_users(&self) -> Result<Vec<UserRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT id, auth_source, display_name, enabled, generation, created_at, updated_at
               FROM users ORDER BY created_at, id",
        )?;
        let rows = stmt.query_map([], read_user)?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn get_user(&self, id: &str) -> Result<Option<UserRecord>, StoreError> {
        let conn = self.conn();
        Ok(conn
            .query_row(
                "SELECT id, auth_source, display_name, enabled, generation, created_at, updated_at
                   FROM users WHERE id = ?1",
                (id,),
                read_user,
            )
            .optional()?)
    }

    /// The account to verify a login against, by canonical username. The one method that returns a verifier.
    pub(crate) fn local_credential_by_username(
        &self,
        username: &str,
    ) -> Result<Option<LocalCredentialRecord>, StoreError> {
        let conn = self.conn();
        Ok(conn
            .query_row(
                // One statement, so the hash and the generation are the same moment of this account. Read apart,
                // a reset landing between them verifies the old password against the new generation.
                "SELECT c.user_id, u.display_name, c.password_hash, c.must_change, u.generation
                   FROM local_credentials c JOIN users u ON u.id = c.user_id
                  WHERE c.username = ?1",
                (username,),
                |row| {
                    Ok(LocalCredentialRecord {
                        user_id: row.get(0)?,
                        display_name: row.get(1)?,
                        password_hash: row.get(2)?,
                        must_change: row.get::<_, i64>(3)? != 0,
                        generation: row.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    /// What a local account signs in as. Its own method rather than a field of [`UserRecord`], so reading a
    /// person's login name never reaches the table holding their password.
    pub fn username_of(&self, user_id: &str) -> Result<Option<String>, StoreError> {
        let conn = self.conn();
        Ok(conn
            .query_row(
                "SELECT username FROM local_credentials WHERE user_id = ?1",
                (user_id,),
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Replace a local account's password, set its must-change flag, and bump its generation -- one
    /// transaction, so no session survives a password it no longer matches. Answers the generation the account
    /// now stands at, which is what a session issued for this password must quote.
    ///
    /// `expect` is the generation the caller's authority was decided against. The write lands only while the
    /// account is still enabled and still there, and `Superseded` says it is not. `None` writes whatever it
    /// finds, which is what an administrator acting now does.
    ///
    /// `event` is written in the same transaction where there is one to write. A rehash at a higher work factor
    /// is not an event -- nothing about the account changed -- so that caller passes `None`.
    pub fn set_local_password(
        &self,
        user_id: &str,
        password_hash: &str,
        must_change: bool,
        expect: Option<i64>,
        event: Option<&SecurityEvent>,
    ) -> Result<Result<i64, AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        match local_user_exists(&tx, user_id)? {
            Presence::Absent => return Ok(Err(AccountError::NoSuchUser)),
            Presence::NotLocal => return Ok(Err(AccountError::WrongAuthSource)),
            Presence::Local => {}
        }
        // Judged here rather than by the caller: a check outside this transaction is a check with a gap after
        // it, and the gap is where the reset the caller is about to overwrite lands.
        if let Some(expect) = expect {
            let stands: bool = tx.query_row(
                "SELECT enabled != 0 AND generation = ?2 FROM users WHERE id = ?1",
                rusqlite::params![user_id, expect],
                |row| row.get(0),
            )?;
            if !stands {
                return Ok(Err(AccountError::Superseded));
            }
        }
        tx.execute(
            "UPDATE local_credentials SET password_hash = ?2, must_change = ?3 WHERE user_id = ?1",
            rusqlite::params![user_id, password_hash, must_change as i64],
        )?;
        bump_generation(&tx, user_id)?;
        if let Some(event) = event {
            tx.note(event);
        }
        let now: i64 = tx.query_row("SELECT generation FROM users WHERE id = ?1", (user_id,), |row| {
            row.get(0)
        })?;
        tx.commit()?;
        Ok(Ok(now))
    }

    /// Bump an account's generation, which refuses every session already issued for it.
    pub fn revoke_sessions(
        &self,
        user_id: &str,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        if !user_exists(&tx, user_id)? {
            return Ok(Err(AccountError::NoSuchUser));
        }
        bump_generation(&tx, user_id)?;
        tx.note(event);
        tx.commit()?;
        Ok(Ok(()))
    }

    /// Delete a disabled account for good. Its password, provider identity, roles, keys and conversations go with
    /// it, so its username and provider identity are free for a new account, which gets a new id and reaches
    /// nothing this one held. What stays is its id and name in `deleted_accounts`, beside the security events that
    /// name it. Refused for an enabled account and for [`super::accounts::BOOTSTRAP_USERNAME`], the account
    /// recovery restores.
    pub fn delete_user(&self, user_id: &str, event: &SecurityEvent) -> Result<Result<(), AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let found: Option<(String, String, bool)> = tx
            .query_row(
                "SELECT auth_source, display_name, enabled != 0 FROM users WHERE id = ?1",
                (user_id,),
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((auth_source, display_name, enabled)) = found else {
            return Ok(Err(AccountError::NoSuchUser));
        };
        if enabled {
            return Ok(Err(AccountError::Enabled));
        }
        let username: Option<String> = tx
            .query_row(
                "SELECT username FROM local_credentials WHERE user_id = ?1",
                (user_id,),
                |row| row.get(0),
            )
            .optional()?;
        if username.as_deref() == Some(super::accounts::BOOTSTRAP_USERNAME) {
            return Ok(Err(AccountError::Recovery));
        }
        tx.execute(
            "INSERT INTO deleted_accounts (id, auth_source, display_name, deleted_at) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![user_id, auth_source, display_name, event.at],
        )?;
        // Everything that grants anything goes with the row, so nothing is left for a later account to reach.
        tx.execute(
            "DELETE FROM agent_turns WHERE conversation_id IN (SELECT id FROM agent_conversations WHERE user_id = ?1)",
            (user_id,),
        )?;
        for table in [
            "agent_conversations",
            "agent_permissions",
            "agent_instructions",
            "account_roles",
            "api_keys",
            "oidc_identities",
            "local_credentials",
        ] {
            tx.execute(&format!("DELETE FROM {table} WHERE user_id = ?1"), (user_id,))?;
        }
        tx.execute("DELETE FROM users WHERE id = ?1", (user_id,))?;
        tx.note(event);
        tx.commit()?;
        Ok(Ok(()))
    }

    /// The account the identity `(issuer, subject)` signs in as, creating it on its first sign-in, with `created`
    /// written in the same transaction. Every sign-in records its groups and time.
    ///
    /// The account comes back as stored, disabled or not: whether it may have a session is the caller's to judge,
    /// as it is for a local login.
    pub fn oidc_sign_in(&self, who: OidcSignIn<'_>, created: &SecurityEvent) -> Result<UserRecord, StoreError> {
        let groups =
            serde_json::to_string(who.groups).map_err(|e| StoreError::failed(format!("encoding groups: {e}")))?;
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        // The lookup and the insert are one transaction, so two first sign-ins racing for one identity make one
        // account between them.
        let known: Option<String> = tx
            .query_row(
                "SELECT user_id FROM oidc_identities WHERE issuer = ?1 AND subject = ?2",
                (who.issuer, who.subject),
                |row| row.get(0),
            )
            .optional()?;
        let user_id = match known {
            Some(user_id) => {
                tx.execute(
                    "UPDATE oidc_identities SET groups = ?2, login = ?3, last_sign_in = ?4 WHERE user_id = ?1",
                    rusqlite::params![&user_id, groups, who.login, who.at],
                )?;
                user_id
            }
            None => {
                tx.execute(
                    "INSERT INTO users (id, auth_source, display_name, enabled, generation, created_at, updated_at)
                     VALUES (?1, 'oidc', ?2, 1, 1, ?3, ?3)",
                    rusqlite::params![who.new_id, who.display_name, who.at],
                )?;
                tx.execute(
                    "INSERT INTO oidc_identities (user_id, auth_source, issuer, subject, groups, login, last_sign_in)
                     VALUES (?1, 'oidc', ?2, ?3, ?4, ?5, ?6)",
                    rusqlite::params![who.new_id, who.issuer, who.subject, groups, who.login, who.at],
                )?;
                tx.note(created);
                who.new_id.to_string()
            }
        };
        let user = tx.query_row(
            "SELECT id, auth_source, display_name, enabled, generation, created_at, updated_at
               FROM users WHERE id = ?1",
            (&user_id,),
            read_user,
        )?;
        tx.commit()?;
        Ok(user)
    }

    /// The identity an OIDC account signs in as. `None` for a local account or no account.
    pub fn oidc_identity_of(&self, user_id: &str) -> Result<Option<OidcIdentityRecord>, StoreError> {
        let conn = self.conn();
        let row: Option<(String, String, String, Option<String>, i64)> = conn
            .query_row(
                "SELECT issuer, subject, groups, login, last_sign_in FROM oidc_identities WHERE user_id = ?1",
                (user_id,),
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .optional()?;
        let Some((issuer, subject, groups, login, last_sign_in)) = row else {
            return Ok(None);
        };
        let groups = serde_json::from_str(&groups)
            .map_err(|e| StoreError::failed(format!("reading groups of {user_id}: {e}")))?;
        Ok(Some(OidcIdentityRecord {
            issuer,
            subject,
            groups,
            login,
            last_sign_in,
        }))
    }

    /// Record what a token refresh found the provider saying about the OIDC account `user_id`: its groups and login.
    /// A refresh is not a sign-in, so the time of the last sign-in stays. An account with no OIDC identity is left
    /// as it is.
    pub fn oidc_refreshed(&self, user_id: &str, groups: &[String], login: Option<&str>) -> Result<(), StoreError> {
        let groups = serde_json::to_string(groups).map_err(|e| StoreError::failed(format!("encoding groups: {e}")))?;
        self.conn().execute(
            "UPDATE oidc_identities SET groups = ?2, login = ?3 WHERE user_id = ?1",
            rusqlite::params![user_id, groups, login],
        )?;
        Ok(())
    }

    /// Re-enable a local account, give it the administrator role and a fresh must-change password, and bump its
    /// generation: what recovery from the host does, as one transaction.
    pub(crate) fn recover_local_user(
        &self,
        username: &str,
        password_hash: &str,
    ) -> Result<Result<String, AccountError>, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let user_id: Option<String> = tx
            .query_row(
                "SELECT user_id FROM local_credentials WHERE username = ?1",
                (username,),
                |row| row.get(0),
            )
            .optional()?;
        let Some(user_id) = user_id else {
            return Ok(Err(AccountError::NoSuchUser));
        };
        tx.execute(
            "UPDATE local_credentials SET password_hash = ?2, must_change = 1 WHERE user_id = ?1",
            (&user_id, password_hash),
        )?;
        // Enabled and an administrator both: recovery exists for the case where neither is true any more, and an
        // account it cannot sign in with is not recovered.
        tx.execute(
            "UPDATE users SET enabled = 1, updated_at = ?2 WHERE id = ?1",
            rusqlite::params![&user_id, now_millis()],
        )?;
        let mut roles = given_roles_in(&tx, &user_id)?;
        if !roles.iter().any(|role| role == ADMINISTRATOR) {
            roles.push(ADMINISTRATOR.to_string());
            give_roles(&tx, &user_id, AuthSource::Local, &roles)?;
        }
        bump_generation(&tx, &user_id)?;
        tx.commit()?;
        Ok(Ok(user_id))
    }

    /// Says `event` now, for something with no write of its own to ride along with.
    pub fn record_security_event(&self, event: &SecurityEvent) {
        let said = Said::of(&self.conn(), event);
        said.say();
    }

    // -- key accounts --------------------------------------------------------

    /// Create an enabled key account with no key, holding the roles `roles` names, `event` in the same transaction.
    pub fn create_key_account(
        &self,
        account: NewKeyAccount<'_>,
        roles: &[String],
        event: &SecurityEvent,
    ) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        tx.execute(
            "INSERT INTO users (id, auth_source, display_name, enabled, generation, created_at, updated_at)
             VALUES (?1, 'key', ?2, 1, 1, ?3, ?3)",
            rusqlite::params![account.id, account.display_name, event.at],
        )?;
        insert_given_roles(&tx, account.id, AuthSource::Key, roles)?;
        tx.note(event);
        tx.commit()?;
        Ok(())
    }

    /// The keys the account `user_id` holds that are not revoked, expired or not, oldest first. Never a key or its
    /// hash.
    pub fn api_keys_of(&self, user_id: &str) -> Result<Vec<ApiKeyRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT id, label, created_at, expires_at, last_used_at FROM api_keys
              WHERE user_id = ?1 AND revoked_at IS NULL
              ORDER BY created_at, id",
        )?;
        let keys = stmt.query_map((user_id,), |row| {
            Ok(ApiKeyRecord {
                id: row.get(0)?,
                label: row.get(1)?,
                created_at: row.get(2)?,
                expires_at: row.get(3)?,
                last_used_at: row.get(4)?,
            })
        })?;
        Ok(keys.collect::<Result<Vec<_>, _>>()?)
    }

    /// Give the enabled key account `id` a new key, `event` in the same transaction.
    pub fn create_api_key(
        &self,
        id: &str,
        key: NewApiKey<'_>,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        // Read in the transaction, so a disable landing beside it revokes this key too or refuses it.
        let enabled: Option<bool> = tx
            .query_row(
                "SELECT enabled != 0 FROM users WHERE id = ?1 AND auth_source = 'key'",
                (id,),
                |row| row.get(0),
            )
            .optional()?;
        match enabled {
            None => return Ok(Err(AccountError::NoSuchUser)),
            Some(false) => return Ok(Err(AccountError::Disabled)),
            Some(true) => {}
        }
        tx.execute(
            "INSERT INTO api_keys (id, user_id, auth_source, label, token_hash, created_at, expires_at)
             VALUES (?1, ?2, 'key', ?3, ?4, ?5, ?6)",
            rusqlite::params![key.id, id, key.label, key.token_hash, key.created_at, key.expires_at],
        )?;
        tx.note(event);
        tx.commit()?;
        Ok(Ok(()))
    }

    /// Revoke the key `key_id` of the key account `id` at `at`, `event` in the same transaction. Its row stays, so
    /// the key stays out. False when the account holds no such key unrevoked.
    pub fn revoke_api_key(&self, id: &str, key_id: &str, at: i64, event: &SecurityEvent) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        let n = tx.execute(
            "UPDATE api_keys SET revoked_at = ?3 WHERE id = ?2 AND user_id = ?1 AND revoked_at IS NULL",
            rusqlite::params![id, key_id, at],
        )?;
        if n == 0 {
            return Ok(false);
        }
        tx.note(event);
        tx.commit()?;
        Ok(true)
    }

    /// The key whose hash is `token_hash`, revoked, expired or neither. `None` for a key never made.
    pub fn api_key_by_hash(&self, token_hash: &str) -> Result<Option<PresentedKey>, StoreError> {
        let conn = self.conn();
        Ok(conn
            .query_row(
                "SELECT id, user_id, revoked_at IS NOT NULL, expires_at, last_used_at FROM api_keys
                  WHERE token_hash = ?1",
                (token_hash,),
                |row| {
                    Ok(PresentedKey {
                        id: row.get(0)?,
                        user_id: row.get(1)?,
                        revoked: row.get(2)?,
                        expires_at: row.get(3)?,
                        last_used_at: row.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    /// What a log line calls `id`, and `id` beside it.
    pub(crate) fn shown(&self, id: &str) -> (String, Option<String>) {
        shown(&self.conn(), id)
    }

    /// Record that the key `key_id` let a request in at `at`.
    pub fn mark_api_key_used(&self, key_id: &str, at: i64) -> Result<(), StoreError> {
        self.conn().execute(
            "UPDATE api_keys SET last_used_at = ?2 WHERE id = ?1",
            rusqlite::params![key_id, at],
        )?;
        Ok(())
    }

    /// What `user_id` lets their own agent use: the default until they have said.
    pub fn agent_permissions_of(&self, user_id: &str) -> Result<AgentPermissions, StoreError> {
        let conn = self.conn();
        let permissions: Option<String> = conn
            .query_row(
                "SELECT permissions FROM agent_permissions WHERE user_id = ?1",
                (user_id,),
                |row| row.get(0),
            )
            .optional()?;
        match permissions {
            None => Ok(AgentPermissions::default()),
            Some(permissions) => serde_json::from_str(&permissions)
                .map_err(|e| StoreError::failed(format!("reading the agent permissions of {user_id}: {e}"))),
        }
    }

    /// Replace what `user_id` lets their own agent use, with `event` written in the same transaction.
    pub fn put_agent_permissions(
        &self,
        user_id: &str,
        permissions: &AgentPermissions,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        let encoded = serde_json::to_string(permissions)
            .map_err(|e| StoreError::failed(format!("encoding agent permissions: {e}")))?;
        self.put_for_agent(
            "INSERT INTO agent_permissions (user_id, permissions) VALUES (?1, ?2)
             ON CONFLICT(user_id) DO UPDATE SET permissions = excluded.permissions",
            user_id,
            &encoded,
            event,
        )
    }

    /// What `user_id` tells their own agent to do in every conversation: empty until they have said.
    pub fn agent_instructions_of(&self, user_id: &str) -> Result<String, StoreError> {
        let conn = self.conn();
        let instructions = conn
            .query_row(
                "SELECT instructions FROM agent_instructions WHERE user_id = ?1",
                (user_id,),
                |row| row.get(0),
            )
            .optional()?;
        Ok(instructions.unwrap_or_default())
    }

    /// Replace what `user_id` tells their own agent to do, with `event` written in the same transaction.
    pub fn put_agent_instructions(
        &self,
        user_id: &str,
        instructions: &str,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        self.put_for_agent(
            "INSERT INTO agent_instructions (user_id, instructions) VALUES (?1, ?2)
             ON CONFLICT(user_id) DO UPDATE SET instructions = excluded.instructions",
            user_id,
            instructions,
            event,
        )
    }

    /// Run `upsert`, which keeps `value` for `user_id`, with `event` written in the same transaction.
    fn put_for_agent(
        &self,
        upsert: &str,
        user_id: &str,
        value: &str,
        event: &SecurityEvent,
    ) -> Result<Result<(), AccountError>, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        if !user_exists(&tx, user_id)? {
            return Ok(Err(AccountError::NoSuchUser));
        }
        tx.execute(upsert, (user_id, value))?;
        tx.note(event);
        tx.commit()?;
        Ok(Ok(()))
    }

    /// Keep a new conversation, with no turns yet.
    pub fn create_conversation(&self, conversation: &ConversationRecord) -> Result<(), StoreError> {
        let conn = self.conn();
        conn.execute(
            "INSERT INTO agent_conversations (id, user_id, title, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                conversation.id,
                conversation.user_id,
                conversation.title,
                conversation.created_at,
                conversation.updated_at
            ],
        )?;
        Ok(())
    }

    /// `user_id`'s conversations, the one added to last first.
    pub fn conversations_of(&self, user_id: &str) -> Result<Vec<ConversationRecord>, StoreError> {
        let conn = self.conn();
        let mut stmt = conn.prepare(
            "SELECT id, user_id, title, created_at, updated_at FROM agent_conversations
             WHERE user_id = ?1 ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map((user_id,), conversation_row)?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The conversation `id`, whoever's it is.
    pub fn conversation(&self, id: &str) -> Result<Option<ConversationRecord>, StoreError> {
        let conn = self.conn();
        Ok(conn
            .query_row(
                "SELECT id, user_id, title, created_at, updated_at FROM agent_conversations WHERE id = ?1",
                (id,),
                conversation_row,
            )
            .optional()?)
    }

    /// The turns of `conversation_id` from turn `from`, counted from 0, up to before turn `to`, or to the last turn
    /// without `to`, in the order [`Store::append_turn`] was given them, and how many it holds in all. Only those
    /// turns are read, so a caller that holds the earlier ones pays for the new ones alone.
    pub fn turns_of(&self, id: &str, from: usize, to: Option<usize>) -> Result<(Vec<String>, usize), StoreError> {
        let conn = self.conn();
        let held: i64 = conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM agent_turns WHERE conversation_id = ?1",
            (id,),
            |r| r.get(0),
        )?;
        // A turn's `seq` is its place counted from 1: `append_turn` gives each the next, and nothing removes a turn
        // alone, so `seq > from` skips exactly `from` turns.
        let mut stmt = conn.prepare(
            "SELECT turn FROM agent_turns WHERE conversation_id = ?1 AND seq > ?2 AND (?3 IS NULL OR seq <= ?3)
             ORDER BY seq",
        )?;
        let place = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        let read = stmt
            .query_map(rusqlite::params![id, place(from), to.map(place)], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        Ok((read, usize::try_from(held).unwrap_or(0)))
    }

    /// Add `turn` after the last of `conversation_id`'s, and mark it touched `at`. False when there is no such
    /// conversation, deleted while its turn ran.
    pub fn append_turn(&self, conversation_id: &str, turn: &str, at: i64) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let n = tx.execute(
            "UPDATE agent_conversations SET updated_at = ?2 WHERE id = ?1",
            rusqlite::params![conversation_id, at],
        )?;
        if n == 0 {
            return Ok(false);
        }
        tx.execute(
            "INSERT INTO agent_turns (conversation_id, seq, turn)
             VALUES (?1, (SELECT COALESCE(MAX(seq), 0) + 1 FROM agent_turns WHERE conversation_id = ?1), ?2)",
            (conversation_id, turn),
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Remove a conversation and its turns. False when there was none.
    pub fn delete_conversation(&self, id: &str) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM agent_turns WHERE conversation_id = ?1", (id,))?;
        let n = tx.execute("DELETE FROM agent_conversations WHERE id = ?1", (id,))?;
        tx.commit()?;
        Ok(n > 0)
    }

    /// Remove every conversation not added to since `before`, in milliseconds since the epoch. How many went.
    pub fn delete_conversations_untouched_since(&self, before: i64) -> Result<usize, StoreError> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM agent_turns WHERE conversation_id IN
             (SELECT id FROM agent_conversations WHERE updated_at < ?1)",
            (before,),
        )?;
        let n = tx.execute("DELETE FROM agent_conversations WHERE updated_at < ?1", (before,))?;
        tx.commit()?;
        Ok(n)
    }

    /// Every role, by name.
    pub fn list_roles(&self) -> Result<Vec<Role>, StoreError> {
        let conn = self.conn();
        let mut roles: Vec<Role> = conn
            .prepare("SELECT name FROM roles ORDER BY name")?
            .query_map([], |row| {
                Ok(Role {
                    name: row.get(0)?,
                    groups: Vec::new(),
                    areas: std::collections::BTreeMap::new(),
                })
            })?
            .collect::<Result<_, _>>()?;
        let mut stmt = conn.prepare("SELECT role, group_name FROM role_groups ORDER BY role, group_name")?;
        let rows = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?;
        for row in rows {
            let (name, group) = row?;
            // Both lists are by name and the foreign key holds every group's role in the first.
            let at = roles
                .binary_search_by(|role| role.name.as_str().cmp(&name))
                .map_err(|_| StoreError::failed(format!("a group of {name}, which is no role")))?;
            roles[at].groups.push(group);
        }
        let mut stmt = conn.prepare("SELECT role, area, level FROM role_areas ORDER BY role, area")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get(1)?, row.get::<_, String>(2)?))
        })?;
        for row in rows {
            let (name, area, level): (String, String, String) = row?;
            let level = Level::parse(&level)
                .ok_or_else(|| StoreError::failed(format!("role {name} holds an unknown level {level:?} in {area}")))?;
            // Both lists are by name and the foreign key holds every area's role in the first.
            let at = roles
                .binary_search_by(|role| role.name.as_str().cmp(&name))
                .map_err(|_| StoreError::failed(format!("an area of {name}, which is no role")))?;
            roles[at].areas.insert(area, level);
        }
        Ok(roles)
    }

    /// Create `role`, or replace the one of that name whole, with `event` written in the same transaction.
    pub fn put_role(&self, role: &Role, event: &SecurityEvent) -> Result<(), StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        tx.execute(
            "INSERT INTO roles (name) VALUES (?1) ON CONFLICT(name) DO NOTHING",
            (&role.name,),
        )?;
        tx.execute("DELETE FROM role_groups WHERE role = ?1", (&role.name,))?;
        for group in &role.groups {
            tx.execute(
                "INSERT OR IGNORE INTO role_groups (role, group_name) VALUES (?1, ?2)",
                (&role.name, group),
            )?;
        }
        // Replaced whole, so an area left out of the new role is one it no longer gives anything in.
        tx.execute("DELETE FROM role_areas WHERE role = ?1", (&role.name,))?;
        for (area, level) in &role.areas {
            tx.execute(
                "INSERT INTO role_areas (role, area, level) VALUES (?1, ?2, ?3)",
                (&role.name, area, level.as_str()),
            )?;
        }
        tx.note(event);
        tx.commit()?;
        Ok(())
    }

    /// Remove the role called `name`, and take it off every account it was given to, with `event` written in the same
    /// transaction. False when there was none.
    pub fn delete_role(&self, name: &str, event: &SecurityEvent) -> Result<bool, StoreError> {
        let mut conn = self.conn();
        let mut tx = Audited(conn.transaction()?, Vec::new());
        if tx.execute("DELETE FROM roles WHERE name = ?1", (name,))? == 0 {
            return Ok(false);
        }
        // Off every account in the same transaction: a name left behind would give a later role of that name to
        // whoever still listed it.
        tx.execute(
            "UPDATE account_roles SET roles = (
                 SELECT COALESCE(json_group_array(value), '[]') FROM json_each(account_roles.roles) WHERE value <> ?1
             )
             WHERE EXISTS (SELECT 1 FROM json_each(account_roles.roles) WHERE value = ?1)",
            (name,),
        )?;
        tx.note(event);
        tx.commit()?;
        Ok(true)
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

// -- account helpers --------------------------------------------------------

/// Whether an account exists and whether it is local, which are different refusals: an OIDC account is present and
/// simply has no password to operate on.
enum Presence {
    Absent,
    NotLocal,
    Local,
}

fn read_user(row: &rusqlite::Row<'_>) -> rusqlite::Result<UserRecord> {
    let source: String = row.get(1)?;
    Ok(UserRecord {
        id: row.get(0)?,
        // A row whose source this build does not know is read as local rather than refused: a build that adds a
        // source adds a breaking step with it (`steps`), so this build never opens a file holding one.
        auth_source: AuthSource::parse(&source).unwrap_or(AuthSource::Local),
        display_name: row.get(2)?,
        enabled: row.get::<_, i64>(3)? != 0,
        generation: row.get(4)?,
        created_at: row.get(5)?,
        updated_at: row.get(6)?,
    })
}

fn insert_local_user(tx: &rusqlite::Transaction<'_>, user: &NewLocalUser<'_>) -> Result<(), StoreError> {
    let now = now_millis();
    tx.execute(
        "INSERT INTO users (id, auth_source, display_name, enabled, generation, created_at, updated_at)
         VALUES (?1, 'local', ?2, 1, 1, ?3, ?3)",
        rusqlite::params![user.id, user.display_name, now],
    )?;
    tx.execute(
        "INSERT INTO local_credentials (user_id, auth_source, username, password_hash, must_change)
         VALUES (?1, 'local', ?2, ?3, ?4)",
        rusqlite::params![user.id, user.username, user.password_hash, user.must_change as i64],
    )?;
    Ok(())
}

/// Including a disabled account's: a name is never released, so a new person cannot inherit what an old one's
/// security events name.
fn username_taken(tx: &rusqlite::Transaction<'_>, username: &str) -> Result<bool, StoreError> {
    let n: i64 = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM local_credentials WHERE username = ?1)",
        (username,),
        |row| row.get(0),
    )?;
    Ok(n != 0)
}

fn user_exists(tx: &rusqlite::Transaction<'_>, user_id: &str) -> Result<bool, StoreError> {
    let n: i64 = tx.query_row("SELECT EXISTS (SELECT 1 FROM users WHERE id = ?1)", (user_id,), |row| {
        row.get(0)
    })?;
    Ok(n != 0)
}

fn local_user_exists(tx: &rusqlite::Transaction<'_>, user_id: &str) -> Result<Presence, StoreError> {
    let source: Option<String> = tx
        .query_row("SELECT auth_source FROM users WHERE id = ?1", (user_id,), |row| {
            row.get(0)
        })
        .optional()?;
    Ok(match source.as_deref() {
        None => Presence::Absent,
        Some("local") => Presence::Local,
        Some(_) => Presence::NotLocal,
    })
}

/// How many accounts other than `user_id` could still sign in and administer: enabled, holding the administrator
/// role, and holding a password. Anything short of all three is an account that cannot let an operator back in. An OIDC
/// administrator does not count: it signs in only while its provider answers, and a local one is the way in when
/// that provider is down or misconfigured.
fn others_who_can_sign_in(tx: &rusqlite::Transaction<'_>, user_id: &str) -> Result<i64, StoreError> {
    Ok(tx.query_row(
        "SELECT COUNT(*) FROM users u
           JOIN local_credentials c ON c.user_id = u.id
           JOIN account_roles r ON r.user_id = u.id
          WHERE u.id <> ?1 AND u.enabled = 1
            AND EXISTS (SELECT 1 FROM json_each(r.roles) WHERE value = ?2)",
        (user_id, ADMINISTRATOR),
        |row| row.get(0),
    )?)
}

fn given_roles_in(conn: &Connection, user_id: &str) -> Result<Vec<String>, StoreError> {
    let roles: Option<String> = conn
        .query_row(
            "SELECT roles FROM account_roles WHERE user_id = ?1",
            (user_id,),
            |row| row.get(0),
        )
        .optional()?;
    match roles {
        None => Ok(Vec::new()),
        Some(roles) => {
            serde_json::from_str(&roles).map_err(|e| StoreError::failed(format!("reading the roles of {user_id}: {e}")))
        }
    }
}

/// Replace the roles a local or key account holds.
fn give_roles(
    tx: &rusqlite::Transaction<'_>,
    user_id: &str,
    source: AuthSource,
    roles: &[String],
) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO account_roles (user_id, auth_source, roles) VALUES (?1, ?2, ?3)
         ON CONFLICT(user_id) DO UPDATE SET roles = excluded.roles",
        (user_id, source.as_str(), encode_roles(roles)?),
    )?;
    Ok(())
}

/// The roles an administrator gives a new account. None is no row, which reads as none.
fn insert_given_roles(
    tx: &rusqlite::Transaction<'_>,
    user_id: &str,
    source: AuthSource,
    roles: &[String],
) -> Result<(), StoreError> {
    if !roles.is_empty() {
        tx.execute(
            "INSERT INTO account_roles (user_id, auth_source, roles) VALUES (?1, ?2, ?3)",
            (user_id, source.as_str(), encode_roles(roles)?),
        )?;
    }
    Ok(())
}

fn encode_roles(roles: &[String]) -> Result<String, StoreError> {
    serde_json::to_string(roles).map_err(|e| StoreError::failed(format!("encoding roles: {e}")))
}

/// Refuses every session already issued for the account. Returns rows affected, so a caller can tell a missing
/// account from a revoked one.
fn bump_generation(conn: &Connection, user_id: &str) -> Result<usize, StoreError> {
    Ok(conn.execute(
        "UPDATE users SET generation = generation + 1, updated_at = ?2 WHERE id = ?1",
        rusqlite::params![user_id, now_millis()],
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use crate::leader::sessions::Lifetimes;
    use crate::leader::store::StoredSettings;

    /// Its own key file per store: the key is a file, and two tests sharing one would not be independent.
    fn temp_key() -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("smeltr-store-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir.join("sealing.key")
    }

    fn store_with_key(key: &Path) -> Store {
        Store::open(Path::new(":memory:"), key).unwrap()
    }

    fn store() -> Store {
        store_with_key(&temp_key())
    }

    /// Makes `change` to the account `id`, saying it as [`patch_account`](crate::leader::api::accounts) does.
    fn change(s: &Store, id: &str, change: AccountChange) -> Result<(), AccountError> {
        changes(s, id, [change])
    }

    fn changes(s: &Store, id: &str, changes: impl IntoIterator<Item = AccountChange>) -> Result<(), AccountError> {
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
    fn recording<T>(f: impl FnOnce() -> T) -> (T, Vec<(String, String, String)>) {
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
    fn actions(events: &[(String, String, String)]) -> Vec<&str> {
        events.iter().map(|(action, _, _)| action.as_str()).collect()
    }

    const NOW: i64 = 1_700_000_000_000;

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
    const AN_HOUR: i64 = 60 * 60 * 1000;

    fn a_code(id: &str, hash: &str, max_uses: i64, expires_at: i64) -> NewEnrollmentCode {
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
    fn an_enrollment_code_for_one_worker_is_spent_by_the_first_and_refused_to_the_second() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();

        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));
        match s.spend_enrollment_code("h1", "w2", "t2", NOW, "fp", &["fp"]).unwrap() {
            Spend::Exhausted { used_by } => assert_eq!(used_by, ["w1"]),
            other => panic!("{other:?}"),
        }
        assert!(s.get_worker_credential_by_hash("t2").unwrap().is_none());
    }

    #[test]
    fn an_enrollment_code_minted_for_a_fleet_brings_in_that_many_and_stops() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 3, NOW + AN_HOUR)).unwrap();
        for worker in ["w1", "w2", "w3"] {
            assert!(matches!(
                s.spend_enrollment_code("h1", worker, &format!("t-{worker}"), NOW, "fp", &["fp"])
                    .unwrap(),
                Spend::Spent { .. }
            ));
        }
        match s.spend_enrollment_code("h1", "w4", "t4", NOW, "fp", &["fp"]).unwrap() {
            Spend::Exhausted { used_by } => assert_eq!(used_by, ["w1", "w2", "w3"]),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn an_enrollment_code_past_its_expiry_is_refused_and_says_so() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW)).unwrap();
        match s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap() {
            Spend::Expired { expired_at } => assert_eq!(expired_at, NOW),
            other => panic!("{other:?}"),
        }
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());
    }

    /// An enrollment code carries its authority in the clear beside the secret, and only the secret is hashed: whoever
    /// holds one can edit the first and not the second. So the root an enrollment code names is read off the row this
    /// leader wrote, which is the copy nobody else has had their hands on.
    #[test]
    fn an_enrollment_code_is_held_to_the_authority_it_was_minted_against_not_the_one_presented() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();

        // "fp" is what `a_code` wrote down; this is a leader that has since moved to another root.
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["the root signed under now"])
                .unwrap(),
            Spend::WrongAuthority
        );
        assert_eq!(
            s.list_enrollment_codes(NOW).unwrap()[0].uses,
            0,
            "the use was spent on a worker that got nothing"
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());

        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));
    }

    /// A credential taken back before its token ever reached the worker leaves no identity to keep a record of, and a
    /// revoked row would hold that worker id for good -- an enrollment code cannot be spent by one that has enrolled
    /// before. The hash is in the predicate, so this can only take back the row it was called about.
    #[test]
    fn a_credential_taken_back_frees_the_worker_id_it_was_issued_for() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.create_enrollment_code(&a_code("j2", "h2", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        assert!(
            !s.remove_worker_credential("w1", "another token entirely").unwrap(),
            "a credential this call did not issue was taken back"
        );
        assert!(s.remove_worker_credential("w1", "t1").unwrap());
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());

        assert!(
            matches!(
                s.spend_enrollment_code("h2", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
                Spend::Spent { .. }
            ),
            "the worker id is still occupied, so the remedy this leader names cannot be taken"
        );
    }

    /// An enrollment code a leader tells the worker to send again has to still have a use in it, and the same worker id
    /// has to be free to take it -- both are things spending it just changed, and `unspend_enrollment_code` is what
    /// puts them back. A single-use enrollment code with the credential merely deleted would tell a worker to retry an
    /// enrollment code with none left; a multi-use one would collide with the row this spend already wrote for the same
    /// worker.
    #[test]
    fn unspending_an_enrollment_code_lets_the_same_worker_spend_it_again() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        let Spend::Spent { code_id, .. } = s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap()
        else {
            panic!("expected the enrollment code to spend")
        };

        s.unspend_enrollment_code(&code_id, "w1", "t1").unwrap();

        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_none());
        assert_eq!(
            s.list_enrollment_codes(NOW).unwrap()[0].uses,
            0,
            "the use came back with the credential"
        );
        assert!(
            matches!(
                s.spend_enrollment_code("h1", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
                Spend::Spent { .. }
            ),
            "the same enrollment code, the same worker id, spent as if the first attempt had never happened"
        );
    }

    /// The authority rides the pasted enrollment code in the clear beside the secret, and only the secret is hashed.
    /// Edited to name no root, it would spend cleanly wherever naming none is also acceptable -- and leave its worker
    /// trusting every platform root in place of the one it was given.
    #[test]
    fn an_enrollment_code_edited_to_name_a_different_authority_is_refused() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();

        // What a leader serving an operator's publicly trusted certificate accepts: that root, or none.
        let may = ["fp", ""];
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "", &may).unwrap(),
            Spend::Altered,
            "an enrollment code minted against a root was spent naming none, and its worker would trust every \
             platform root"
        );
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "another root entirely", &may)
                .unwrap(),
            Spend::Altered
        );
        assert!(
            matches!(
                s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &may).unwrap(),
                Spend::Spent { .. }
            ),
            "the enrollment code as it was minted"
        );
    }

    /// Naming no root is an authority like any other, and held to like one: it is what an enrollment code minted on a
    /// leader presenting none of its own was written down as, and it reaches nothing else.
    #[test]
    fn an_enrollment_code_that_pins_no_root_is_held_to_naming_none() {
        let s = store();
        s.create_enrollment_code(&NewEnrollmentCode {
            fingerprint: String::new(),
            ..a_code("j1", "h1", 1, NOW + AN_HOUR)
        })
        .unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "", &["a root this leader signs under"])
                .unwrap(),
            Spend::WrongAuthority,
            "the platform's roots do not reach a certificate this leader signed itself"
        );
        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "", &[""]).unwrap(),
            Spend::Spent { .. }
        ));
    }

    #[test]
    fn a_secret_this_leader_never_minted_is_unknown() {
        let s = store();
        assert_eq!(
            s.spend_enrollment_code("nope", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::Unknown
        );
    }

    /// The use is given back rather than spent on a worker that got no credential.
    #[test]
    fn a_worker_id_that_has_enrolled_before_costs_the_enrollment_code_nothing() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.store_worker_credential("w1", "already").unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );
        assert_eq!(
            s.list_enrollment_codes(NOW).unwrap()[0].uses,
            0,
            "the use was not spent"
        );
        assert!(matches!(
            s.spend_enrollment_code("h1", "w2", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));
    }

    /// A worker whose enrollment answer was lost asks again, with the same enrollment code and the same id. The
    /// credential it was issued has authenticated nothing, so it never arrived: the retry replaces it, and spends no
    /// second use.
    #[test]
    fn a_retried_enrollment_replaces_a_credential_nothing_has_used() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        assert!(matches!(
            s.spend_enrollment_code("h1", "w1", "lost", NOW, "fp", &["fp"]).unwrap(),
            Spend::Spent { .. }
        ));

        assert!(
            matches!(
                s.spend_enrollment_code("h1", "w1", "kept", NOW, "fp", &["fp"]).unwrap(),
                Spend::Spent { .. }
            ),
            "the enrollment code's one use went to this worker, so its retry needs none"
        );
        assert!(
            s.get_worker_credential_by_hash("lost").unwrap().is_none(),
            "the credential in the lost answer still authenticates"
        );
        let kept = s
            .get_worker_credential_by_hash("kept")
            .unwrap()
            .expect("the retry's credential");
        assert_eq!(kept.worker_id, "w1");
        assert!(!kept.used);
        let code = &s.list_enrollment_codes(NOW).unwrap()[0];
        assert_eq!((code.uses, code.used_by.as_slice()), (1, ["w1".to_string()].as_slice()));
    }

    /// Once a credential has authenticated anything, the worker holds it. A retry carries only an enrollment code and a
    /// worker id, and a stranger can hold both.
    #[test]
    fn a_credential_in_use_is_not_replaced_by_a_retry() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 2, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();
        s.mark_credential_used("t1").unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_some_and(|c| c.used));
        assert!(s.get_worker_credential_by_hash("t2").unwrap().is_none());
    }

    /// A retry is of the enrollment that issued the credential. Another enrollment code presented for the same id is a
    /// second enrollment of a worker that has one, and a revoked worker is brought back by neither.
    #[test]
    fn only_the_enrollment_code_that_enrolled_a_worker_retries_it_and_never_once_revoked() {
        let s = store();
        // A use to spare, so what refuses the revoked worker is its being enrolled and not the count.
        s.create_enrollment_code(&a_code("j1", "h1", 2, NOW + AN_HOUR)).unwrap();
        s.create_enrollment_code(&a_code("j2", "h2", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        assert_eq!(
            s.spend_enrollment_code("h2", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );

        s.revoke_worker_credential("w1", None).unwrap();
        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t3", NOW, "fp", &["fp"]).unwrap(),
            Spend::AlreadyEnrolled
        );
        assert!(
            s.get_worker_credential_by_hash("t1")
                .unwrap()
                .is_some_and(|c| c.revoked)
        );
    }

    /// An ephemeral enrollment code has no cap and no expiry: an autoscaler spends it for as long as it runs, and it
    /// stops only when an operator withdraws it.
    #[test]
    fn an_ephemeral_enrollment_code_brings_workers_in_until_it_is_withdrawn() {
        let s = store();
        s.create_enrollment_code(&NewEnrollmentCode {
            expires_at: None,
            max_uses: None,
            kind: WorkerKind::Ephemeral,
            ..a_code("j1", "h1", 1, NOW)
        })
        .unwrap();

        // Past any cap a permanent enrollment code has ever had, and long past any date.
        let later = NOW + 365 * 24 * AN_HOUR;
        for n in 0..60 {
            let worker = format!("pod-{n}");
            assert!(
                matches!(
                    s.spend_enrollment_code("h1", &worker, &format!("t-{n}"), later, "fp", &["fp"])
                        .unwrap(),
                    Spend::Spent { .. }
                ),
                "{worker}"
            );
        }
        let code = &s.list_enrollment_codes(later).unwrap()[0];
        assert_eq!((code.uses, code.max_uses, code.expires_at), (60, None, None));
        assert_eq!(code.kind, WorkerKind::Ephemeral);
        assert_eq!(s.list_usable_enrollment_codes(later).unwrap().len(), 1);

        s.withdraw_enrollment_code("j1", later).unwrap();
        assert_eq!(
            s.spend_enrollment_code("h1", "pod-60", "t-60", later, "fp", &["fp"])
                .unwrap(),
            Spend::Withdrawn
        );
    }

    /// Forgetting takes an ephemeral worker's credential and the enrollment code's record of bringing it in, and
    /// nothing else: the enrollment code's count stays, and a permanent or a revoked worker is not forgotten at all.
    #[test]
    fn forgetting_takes_an_ephemeral_worker_and_nothing_else() {
        let s = store();
        s.create_enrollment_code(&NewEnrollmentCode {
            kind: WorkerKind::Ephemeral,
            ..a_code("fleet", "hf", 3, NOW + AN_HOUR)
        })
        .unwrap();
        s.create_enrollment_code(&a_code("vm", "hv", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("hf", "pod-1", "t1", NOW, "fp", &["fp"])
            .unwrap();
        s.spend_enrollment_code("hf", "pod-2", "t2", NOW + 5, "fp", &["fp"])
            .unwrap();
        s.spend_enrollment_code("hv", "vm-1", "tv", NOW, "fp", &["fp"]).unwrap();
        s.revoke_worker_credential("pod-2", None).unwrap();
        assert_eq!(
            s.get_worker_credential_by_hash("t2").unwrap().unwrap().enrolled_at,
            Some(NOW + 5),
            "a worker's enrollment is when its enrollment code brought it in"
        );

        assert!(s.forget_worker("pod-1").unwrap());
        assert!(!s.forget_worker("pod-1").unwrap(), "already forgotten");
        assert!(!s.forget_worker("pod-2").unwrap(), "revoked, so kept to stay out");
        assert!(
            !s.forget_worker("vm-1").unwrap(),
            "permanent, so missed rather than forgotten"
        );

        let left: Vec<String> = s
            .list_worker_credentials()
            .unwrap()
            .into_iter()
            .map(|c| c.worker_id)
            .collect();
        assert_eq!(left, ["pod-2", "vm-1"]);
        let fleet = s
            .list_enrollment_codes(NOW)
            .unwrap()
            .into_iter()
            .find(|j| j.id == "fleet")
            .unwrap();
        assert_eq!((fleet.uses, fleet.used_by), (2, vec!["pod-2".to_string()]));
    }

    /// A worker is what the enrollment code that brought it in says it is, for its life.
    #[test]
    fn a_worker_keeps_the_kind_of_the_enrollment_code_that_brought_it_in() {
        let s = store();
        s.create_enrollment_code(&a_code("permanent", "hp", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&NewEnrollmentCode {
            kind: WorkerKind::Ephemeral,
            ..a_code("ephemeral", "he", 1, NOW + AN_HOUR)
        })
        .unwrap();
        s.spend_enrollment_code("hp", "vm", "tp", NOW, "fp", &["fp"]).unwrap();
        s.spend_enrollment_code("he", "pod", "te", NOW, "fp", &["fp"]).unwrap();

        let kinds: Vec<(String, WorkerKind)> = s
            .list_worker_credentials()
            .unwrap()
            .into_iter()
            .map(|c| (c.worker_id, c.kind))
            .collect();
        assert_eq!(
            kinds,
            [
                ("pod".to_string(), WorkerKind::Ephemeral),
                ("vm".to_string(), WorkerKind::Permanent)
            ]
        );
        assert_eq!(
            s.get_worker_credential_by_hash("te").unwrap().unwrap().kind,
            WorkerKind::Ephemeral
        );
    }

    /// A retry is still a spend of its enrollment code, and a withdrawn enrollment code brings nobody in -- not even
    /// the worker it brought in before.
    #[test]
    fn a_withdrawn_enrollment_code_retries_nothing() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();
        s.withdraw_enrollment_code("j1", NOW).unwrap();

        assert_eq!(
            s.spend_enrollment_code("h1", "w1", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::Withdrawn
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_some());
        assert!(s.get_worker_credential_by_hash("t2").unwrap().is_none());
    }

    /// A cutover withdraws exactly the enrollment codes that could still have brought a worker in under the root it
    /// retired.
    ///
    /// `list_usable_enrollment_codes` is what a warning about these same enrollment codes is derived from, and the two
    /// share one predicate. This reads the withdrawal back through that listing, so a change to either is a change to
    /// both.
    #[test]
    fn a_cutover_withdraws_every_usable_enrollment_code_off_the_authority_and_no_other() {
        let s = store();
        let promoted = "incoming";
        let named = |id: &str, fingerprint: &str, max_uses: i64, expires_at: i64| NewEnrollmentCode {
            fingerprint: fingerprint.to_string(),
            ..a_code(id, id, max_uses, expires_at)
        };
        s.create_enrollment_code(&named("outgoing-live", "outgoing", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&named("outgoing-spent", "outgoing", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&named("outgoing-expired", "outgoing", 1, NOW))
            .unwrap();
        s.create_enrollment_code(&named("outgoing-withdrawn", "outgoing", 1, NOW + AN_HOUR))
            .unwrap();
        s.create_enrollment_code(&named("incoming-live", promoted, 1, NOW + AN_HOUR))
            .unwrap();
        assert!(
            matches!(
                s.spend_enrollment_code("outgoing-spent", "w1", "t1", NOW, "outgoing", &["outgoing"])
                    .unwrap(),
                Spend::Spent { .. }
            ),
            "the enrollment code this test needs spent was refused, so it is still usable and proves nothing"
        );
        s.withdraw_enrollment_code("outgoing-withdrawn", NOW).unwrap();

        // What this leader mints the worker inside its own process. A cutover taking it would refuse that
        // worker's enrollment, and that refusal stops this leader rather than just the thread.
        s.create_enrollment_code(&NewEnrollmentCode {
            fingerprint: String::new(),
            ..a_code("rootless", "rootless", 1, NOW + AN_HOUR)
        })
        .unwrap();

        let (withdrawn, events) = recording(|| {
            s.withdraw_enrollment_codes_not_naming(&[promoted, ""], NOW, &|id| SecurityEvent {
                recorded: Default::default(),
                id: format!("e-{id}"),
                at: NOW,
                actor: "system".to_string(),
                by_agent: false,
                action: "enrollment-code-withdrawn".to_string(),
                target: id.to_string(),
                target_id: None,
                outcome: "ok".to_string(),
            })
            .unwrap()
        });
        assert_eq!(
            withdrawn,
            ["outgoing-live"],
            "an enrollment code this leader would still accept was withdrawn"
        );

        // The same answer read the other way: nothing still able to bring a worker in names anything but the root
        // now signed under.
        let mut left: Vec<String> = s
            .list_usable_enrollment_codes(NOW)
            .unwrap()
            .into_iter()
            .map(|code| code.id)
            .collect();
        left.sort();
        assert_eq!(left, ["incoming-live", "rootless"]);
        assert_eq!(
            events
                .iter()
                .filter(|(_, subject, _)| subject == "code for worker group default")
                .count(),
            1,
            "an enrollment code was withdrawn with nobody recorded as having withdrawn it"
        );
    }

    #[test]
    fn an_outstanding_enrollment_code_reads_back_as_it_was_minted() {
        let s = store();
        s.create_enrollment_code(&a_code("live", "h1", 1, NOW + AN_HOUR))
            .unwrap();

        let listed = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(listed.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), ["live"]);
        assert_eq!(listed[0].minted_by, "u_1");
        assert_eq!(listed[0].max_uses, Some(1));
        assert_eq!(listed[0].withdrawn_at, None);
    }

    #[test]
    fn an_enrollment_code_says_which_workers_it_brought_in() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 5, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();
        s.spend_enrollment_code("h1", "w2", "t2", NOW + 1, "fp", &["fp"])
            .unwrap();

        let outstanding = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(outstanding[0].used_by, ["w1", "w2"]);
        assert_eq!(outstanding[0].uses, 2);
    }

    /// An enrollment code that is gone with nobody recorded as having withdrawn it is the same hole in the audit as one
    /// that exists with nobody recorded as having minted it.
    #[test]
    fn withdrawing_an_enrollment_code_and_recording_it_are_one_transaction() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        let event = SecurityEvent {
            recorded: Default::default(),
            id: "e1".to_string(),
            at: NOW,
            actor: "u_1".to_string(),
            by_agent: false,
            action: "enrollment-code-withdrawn".to_string(),
            target: "j1".to_string(),
            target_id: None,
            outcome: "ok".to_string(),
        };

        let (withdrawn, events) = recording(|| s.withdraw_enrollment_code_recorded("j1", &event).unwrap());
        assert!(withdrawn);
        assert_eq!(events.len(), 1);

        // Nothing to withdraw says nothing: an event for an enrollment code that was already gone would be a record
        // of an act that did not happen.
        let (withdrawn, events) = recording(|| s.withdraw_enrollment_code_recorded("j1", &event).unwrap());
        assert!(!withdrawn);
        assert_eq!(events.len(), 0);
    }

    /// What it already brought in stays enrolled: withdrawing an enrollment code is not un-enrolling a worker. And
    /// which workers it brought in is exactly what an operator acts on next, so the record stays with them.
    #[test]
    fn withdrawing_an_enrollment_code_stops_it_bringing_in_anybody_else() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 5, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        assert!(s.withdraw_enrollment_code("j1", NOW).unwrap());
        assert!(!s.withdraw_enrollment_code("j1", NOW).unwrap(), "already withdrawn");
        assert_eq!(
            s.spend_enrollment_code("h1", "w2", "t2", NOW, "fp", &["fp"]).unwrap(),
            Spend::Withdrawn
        );
        assert!(s.get_worker_credential_by_hash("t1").unwrap().is_some());

        let listed = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(
            listed.len(),
            1,
            "a withdrawn enrollment code took its own provenance with it"
        );
        assert_eq!(listed[0].used_by, vec!["w1".to_string()]);
        assert_eq!(listed[0].withdrawn_at, Some(NOW));
    }

    /// An enrollment code spent to its limit is when `used_by` matters most: it is the whole of who arrived on that
    /// secret.
    #[test]
    fn an_enrollment_code_spent_out_still_says_who_it_brought_in() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        s.spend_enrollment_code("h1", "w1", "t1", NOW, "fp", &["fp"]).unwrap();

        let listed = s.list_enrollment_codes(NOW).unwrap();
        assert_eq!(
            listed.len(),
            1,
            "a spent-out enrollment code took its own provenance with it"
        );
        assert_eq!(listed[0].used_by, vec!["w1".to_string()]);
        assert_eq!(Some(listed[0].uses), listed[0].max_uses);
    }

    /// One that brought nobody in says nothing, and goes when it stops being usable.
    #[test]
    fn an_enrollment_code_that_expired_unused_is_not_kept() {
        let s = store();
        s.create_enrollment_code(&a_code("j1", "h1", 1, NOW + AN_HOUR)).unwrap();
        assert_eq!(s.list_enrollment_codes(NOW).unwrap().len(), 1, "outstanding");
        assert!(s.list_enrollment_codes(NOW + 2 * AN_HOUR).unwrap().is_empty());
    }

    #[test]
    fn store_and_look_up_worker_credential_by_hash() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        let cred = s.get_worker_credential_by_hash("tokenhash1").unwrap().unwrap();
        assert_eq!(cred.worker_id, "worker-1");
        assert!(!cred.revoked);
    }

    #[test]
    fn enrolling_an_existing_worker_id_is_refused_and_keeps_the_old_credential() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        assert!(s.store_worker_credential("worker-1", "tokenhash2").is_err());
        assert!(s.get_worker_credential_by_hash("tokenhash1").unwrap().is_some());
        assert!(s.get_worker_credential_by_hash("tokenhash2").unwrap().is_none());
    }

    #[test]
    fn a_revoked_worker_id_stays_revoked_after_an_enrollment_attempt() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        s.revoke_worker_credential("worker-1", None).unwrap();
        assert!(s.store_worker_credential("worker-1", "tokenhash2").is_err());
        let cred = s.get_worker_credential_by_hash("tokenhash1").unwrap().unwrap();
        assert!(cred.revoked);
        assert!(s.get_worker_credential_by_hash("tokenhash2").unwrap().is_none());
    }

    #[test]
    fn revoke_worker_credential_marks_it_revoked() {
        let s = store();
        s.store_worker_credential("worker-1", "tokenhash1").unwrap();
        assert!(s.revoke_worker_credential("worker-1", None).unwrap());
        let cred = s.get_worker_credential_by_hash("tokenhash1").unwrap().unwrap();
        assert!(cred.revoked);
    }

    #[test]
    fn revoke_worker_credential_on_an_unknown_worker_returns_false_not_an_error() {
        let s = store();
        assert!(!s.revoke_worker_credential("nope", None).unwrap());
    }

    #[test]
    fn list_worker_credentials_includes_a_revoked_worker() {
        let s = store();
        s.store_worker_credential("worker-1", "hash1").unwrap();
        s.revoke_worker_credential("worker-1", None).unwrap();
        let creds = s.list_worker_credentials().unwrap();
        assert_eq!(creds.len(), 1);
        assert_eq!(creds[0].worker_id, "worker-1");
        assert!(creds[0].revoked);
    }

    #[test]
    fn list_worker_credentials_is_ordered_by_worker_id() {
        let s = store();
        for id in ["worker-b", "worker-a", "worker-c"] {
            s.store_worker_credential(id, &format!("hash-{id}")).unwrap();
        }
        let ids: Vec<String> = s
            .list_worker_credentials()
            .unwrap()
            .into_iter()
            .map(|c| c.worker_id)
            .collect();
        assert_eq!(ids, vec!["worker-a", "worker-b", "worker-c"]);
    }

    // -- the secret catalog ------------------------------------------------

    fn leader_stored(s: &Store, name: &str, value: &str) {
        s.create_secret(name, Custody::LeaderStored, "", Some(value), None)
            .unwrap();
    }

    fn record(s: &Store, name: &str) -> SecretRecord {
        s.list_secrets()
            .unwrap()
            .into_iter()
            .find(|r| r.name == name)
            .unwrap_or_else(|| panic!("no secret named {name:?}"))
    }

    fn versions(s: &Store, name: &str) -> Vec<i64> {
        record(s, name).versions.iter().map(|v| v.version).collect()
    }

    /// The point of worker-local custody: declaring the name costs the leader nothing to lose, so it does not even
    /// write a key.
    #[test]
    fn a_worker_local_secret_is_a_name_and_nothing_else() {
        let key = temp_key();
        let s = store_with_key(&key);
        s.create_secret("KAFKA_WEST_SASL", Custody::WorkerLocal, "the west broker", None, None)
            .unwrap();

        let r = record(&s, "KAFKA_WEST_SASL");
        assert_eq!(r.custody(), Custody::WorkerLocal);
        assert_eq!(r.description, "the west broker");
        assert!(r.versions.is_empty());
        assert!(r.current().is_none());
        assert!(!key.exists(), "no value was stored, so no key was written");
    }

    #[test]
    fn a_stored_secret_starts_at_one_version() {
        let s = store();
        let before = now_millis();
        leader_stored(&s, "kafka-west-sasl", "hunter2");

        let r = record(&s, "kafka-west-sasl");
        assert_eq!(r.custody(), Custody::LeaderStored);
        let current = r.current().expect("a stored value");
        assert_eq!(current.version, 1);
        assert!(current.usable);
        assert!(current.set_at >= before);
    }

    /// Each version is listed with the shape its value had when stored, read then so that listing opens nothing; one
    /// stored before the shape was read lists none.
    #[test]
    fn each_version_lists_the_shape_of_its_value() {
        let s = store();
        let format = |s: &Store, name: &str| record(s, name).current().expect("a stored value").format;
        leader_stored(&s, "token", "hunter2");
        assert_eq!(format(&s, "token"), Some(SecretFormat::Text));

        let pem = "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEI\n-----END PRIVATE KEY-----\n";
        s.add_secret_version("token", pem, None).unwrap();
        assert_eq!(format(&s, "token"), Some(SecretFormat::PrivateKey));

        s.create_certificate("leader", "", "chain", pem, None).unwrap();
        assert_eq!(format(&s, "leader"), Some(SecretFormat::PrivateKey));

        s.conn()
            .execute("UPDATE secret_versions SET format = NULL", [])
            .unwrap();
        assert_eq!(format(&s, "token"), None);
    }

    /// A certificate the leader keeps up to date says how until it is deleted; an uploaded one says nothing.
    #[test]
    fn a_kept_certificate_says_how_until_deleted() {
        let s = store();
        let issued = Kept::Issued(Issued {
            names: vec!["a.example.com".to_string(), "10.0.0.7".to_string()],
            validity_days: 90,
            key_type: KeyType::MlDsa87,
        });
        s.create_kept_certificate("issued", "", &issued, "chain", "key", None)
            .unwrap();
        s.create_kept_certificate("acme", "", &Kept::Acme, "chain", "key", None)
            .unwrap();
        s.create_certificate("uploaded", "", "chain", "key", None).unwrap();
        assert_eq!(
            s.kept_certificates().unwrap(),
            [("acme".to_string(), Kept::Acme), ("issued".to_string(), issued)]
                .into_iter()
                .collect()
        );
        assert!(record(&s, "issued").certificate);

        s.delete_secret("issued", None).unwrap();
        s.delete_secret("acme", None).unwrap();
        assert!(s.kept_certificates().unwrap().is_empty());
    }

    /// How an issued certificate is issued changes in place; one the leader does not issue has nothing to change.
    #[test]
    fn only_an_issued_certificate_changes_how_it_is_issued() {
        let s = store();
        let issued = |names: &[&str]| Issued {
            names: names.iter().map(|n| n.to_string()).collect(),
            validity_days: 90,
            key_type: KeyType::default(),
        };
        s.create_kept_certificate(
            "issued",
            "",
            &Kept::Issued(issued(&["a.example.com"])),
            "chain",
            "key",
            None,
        )
        .unwrap();
        s.create_kept_certificate("acme", "", &Kept::Acme, "chain", "key", None)
            .unwrap();
        s.create_certificate("uploaded", "", "chain", "key", None).unwrap();

        s.set_issued("issued", &issued(&["b.example.com"])).unwrap();
        assert_eq!(
            s.kept_certificates().unwrap().get("issued"),
            Some(&Kept::Issued(issued(&["b.example.com"])))
        );
        for name in ["acme", "uploaded", "absent"] {
            assert!(s.set_issued(name, &issued(&["b.example.com"])).is_err(), "{name}");
        }
        assert_eq!(s.kept_certificates().unwrap().get("acme"), Some(&Kept::Acme));
    }

    /// A certificate is a stored secret the Secrets page leaves out, and its value is read only as a certificate.
    #[test]
    fn a_certificate_is_a_secret_with_a_chain_beside_each_version() {
        let s = store();
        s.create_certificate("leader", "served", "chain 1", "key 1", None)
            .unwrap();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        assert_eq!(
            s.add_certificate_version("leader", "chain 2", "key 2", None).unwrap(),
            2
        );

        let r = record(&s, "leader");
        assert!(r.certificate);
        assert_eq!(r.custody(), Custody::LeaderStored);
        assert!(!record(&s, "kafka-west-sasl").certificate);
        assert_eq!(s.certificate_chain("leader", 2).unwrap().as_deref(), Some("chain 2"));
        assert_eq!(s.certificate_chain("kafka-west-sasl", 1).unwrap(), None);
        let delivered = s.secrets_for_delivery(&[("leader".to_string(), 2)], &[]).unwrap();
        assert_eq!(
            values(delivered.clone()),
            [("leader".to_string(), 2, "key 2".to_string())]
        );
        assert_eq!(
            delivered[0].chain.as_deref(),
            Some("chain 2"),
            "the chain travels with its key"
        );
        let plain = s
            .secrets_for_delivery(&[("kafka-west-sasl".to_string(), 1)], &[])
            .unwrap();
        assert_eq!(plain[0].chain, None);

        s.delete_secret_version("leader", 1, None).unwrap();
        assert_eq!(
            s.certificate_chain("leader", 1).unwrap(),
            None,
            "a chain goes with its version"
        );
        s.delete_secret("leader", None).unwrap();
        assert_eq!(s.certificate_chain("leader", 2).unwrap(), None);
    }

    #[test]
    fn custody_and_the_value_must_agree_at_creation() {
        let s = store();
        assert!(
            s.create_secret("no-value", Custody::LeaderStored, "", None, None)
                .is_err()
        );
        assert!(
            s.create_secret("not-mine", Custody::WorkerLocal, "", Some("hunter2"), None)
                .is_err()
        );
        assert!(s.list_secrets().unwrap().is_empty(), "neither was written");
    }

    #[test]
    fn a_second_secret_of_the_same_name_is_refused() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        assert!(
            s.create_secret("kafka-west-sasl", Custody::WorkerLocal, "", None, None)
                .is_err()
        );
        assert!(s.verify_secret("kafka-west-sasl", 1, "hunter2").unwrap(), "unchanged");
    }

    #[test]
    fn a_name_that_could_not_be_written_into_a_bundle_is_refused() {
        let s = store();
        for bad in ["", "has space", "quote\"", "../escape", "wide\u{00e9}"] {
            assert!(
                s.create_secret(bad, Custody::WorkerLocal, "", None, None).is_err(),
                "{bad:?} should be refused"
            );
        }
    }

    #[test]
    fn verify_answers_for_one_version_and_for_nothing_else() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        assert!(s.verify_secret("kafka-west-sasl", 1, "hunter2").unwrap());
        assert!(!s.verify_secret("kafka-west-sasl", 1, "hunter3").unwrap());
        assert!(
            !s.verify_secret("kafka-west-sasl", 2, "hunter2").unwrap(),
            "no such version"
        );
        assert!(!s.verify_secret("never-declared", 1, "hunter2").unwrap());

        s.create_secret("KAFKA_EAST_SASL", Custody::WorkerLocal, "", None, None)
            .unwrap();
        assert!(
            !s.verify_secret("KAFKA_EAST_SASL", 1, "hunter2").unwrap(),
            "the leader holds no value to compare against"
        );
    }

    /// Adding, not replacing: the version a bundle quotes has to keep answering after a rotation, or rolling one
    /// back would restore a reference to nothing.
    #[test]
    fn a_new_value_is_a_new_version_and_the_old_one_still_answers() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");

        assert_eq!(s.add_secret_version("kafka-west-sasl", "hunter3", None).unwrap(), 2);
        assert_eq!(s.add_secret_version("kafka-west-sasl", "hunter4", None).unwrap(), 3);
        assert_eq!(versions(&s, "kafka-west-sasl"), vec![1, 2, 3]);
        assert_eq!(record(&s, "kafka-west-sasl").current().unwrap().version, 3);

        assert!(s.verify_secret("kafka-west-sasl", 1, "hunter2").unwrap());
        assert!(s.verify_secret("kafka-west-sasl", 2, "hunter3").unwrap());
        assert!(s.verify_secret("kafka-west-sasl", 3, "hunter4").unwrap());
    }

    /// A number is never reused, so a bundle quoting a forgotten version reads as a credential this leader cannot
    /// produce -- never as a different value wearing the same number.
    #[test]
    fn a_forgotten_version_number_is_not_handed_out_again() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        assert_eq!(s.add_secret_version("kafka-west-sasl", "hunter3", None).unwrap(), 2);

        assert!(s.delete_secret_version("kafka-west-sasl", 2, None).unwrap());
        assert!(
            !s.delete_secret_version("kafka-west-sasl", 2, None).unwrap(),
            "gone already"
        );
        assert_eq!(versions(&s, "kafka-west-sasl"), vec![1]);

        assert_eq!(
            s.add_secret_version("kafka-west-sasl", "hunter4", None).unwrap(),
            3,
            "counts past what was forgotten"
        );
        assert!(!s.verify_secret("kafka-west-sasl", 2, "hunter3").unwrap());
        assert!(!s.verify_secret("kafka-west-sasl", 2, "hunter4").unwrap());
    }

    #[test]
    fn only_a_leader_stored_secret_has_a_value_to_add() {
        let s = store();
        s.create_secret("KAFKA_EAST_SASL", Custody::WorkerLocal, "", None, None)
            .unwrap();
        assert!(s.add_secret_version("KAFKA_EAST_SASL", "hunter2", None).is_err());
        assert!(s.add_secret_version("never-declared", "hunter2", None).is_err());

        let r = record(&s, "KAFKA_EAST_SASL");
        assert_eq!(r.custody(), Custody::WorkerLocal);
        assert!(r.versions.is_empty());
        assert!(!s.verify_secret("KAFKA_EAST_SASL", 1, "hunter2").unwrap());
    }

    #[test]
    fn deleting_says_whether_there_was_one_and_takes_every_version() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        s.add_secret_version("kafka-west-sasl", "hunter3", None).unwrap();

        assert!(s.delete_secret("kafka-west-sasl", None).unwrap());
        assert!(!s.delete_secret("kafka-west-sasl", None).unwrap());
        assert!(s.list_secrets().unwrap().is_empty());
        assert!(!s.verify_secret("kafka-west-sasl", 1, "hunter2").unwrap());
        assert!(!s.verify_secret("kafka-west-sasl", 2, "hunter3").unwrap());
    }

    /// The restore-without-the-key case. It reads as a credential the fleet cannot obtain, which is the same fact
    /// as an unset environment variable and takes the same path -- not as a corrupt database.
    #[test]
    fn a_value_whose_key_is_gone_is_unusable_rather_than_an_error() {
        let key = temp_key();
        let s = store_with_key(&key);
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        std::fs::remove_file(&key).unwrap();

        let r = record(&s, "kafka-west-sasl");
        let current = r.current().expect("the row is still there");
        assert!(!current.usable);
        assert_eq!(current.version, 1, "and still says which value it was");
        assert!(!s.verify_secret("kafka-west-sasl", 1, "hunter2").unwrap());
    }

    fn regenerated() -> SecurityEvent {
        crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "key-regenerate", "", "ok")
    }

    fn secret(name: &str) -> Unopenable {
        Unopenable::Secret(name.to_string())
    }

    #[test]
    fn a_leader_that_has_sealed_nothing_has_no_key_and_nothing_wrong() {
        let s = store();
        let standing = s.key_standing().unwrap();
        assert_eq!(standing.key, KeyState::Absent);
        assert!(!standing.broken());
        assert!(standing.unopenable.is_empty());
    }

    /// The case issue 21 is about: values sealed, key gone. Every value is named, and nothing more is sealed until
    /// the key is back or regenerated -- a value sealed now would be one the restored key could not open.
    #[test]
    fn a_missing_key_with_values_sealed_is_broken_and_refuses_to_seal() {
        let key = temp_key();
        let s = store_with_key(&key);
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        let token = s.sealed_setting("git.remote.token", "s3cret").unwrap();
        s.put_settings(&[("git.remote.token", token)], None).unwrap();
        std::fs::remove_file(&key).unwrap();

        let standing = s.key_standing().unwrap();
        assert_eq!(standing.key, KeyState::Missing);
        assert_eq!(
            standing.unopenable,
            vec![
                secret("kafka-west-sasl"),
                Unopenable::Setting("git.remote.token".to_string())
            ]
        );
        let problem = standing.problem().expect("a broken key is a problem");
        assert!(
            problem.contains("is missing, so the 2 stored secrets cannot be opened"),
            "{problem}"
        );

        let refused = s.add_secret_version("kafka-west-sasl", "hunter3", None).unwrap_err();
        assert_eq!(refused.message, problem);
        assert!(
            s.create_secret("es-auth", Custody::LeaderStored, "", Some("x"), None)
                .is_err()
        );
        assert!(s.sealed_setting("agents.api_key", "sk-1").is_err());
        assert!(!key.exists(), "a refused write does not write a key either");
        s.create_secret("pg-replica", Custody::WorkerLocal, "", None, None)
            .expect("a worker-local secret seals nothing");
    }

    #[test]
    fn a_key_that_did_not_seal_the_values_is_mismatched() {
        let key = temp_key();
        let s = store_with_key(&key);
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        std::fs::remove_file(&key).unwrap();
        let other = secrets::load_or_create(&key).unwrap();

        let standing = s.key_standing().unwrap();
        assert_eq!(
            standing.key,
            KeyState::Mismatched {
                key_id: other.key_id().to_string()
            }
        );
        assert!(
            standing
                .problem()
                .unwrap()
                .contains("does not match the stored secrets")
        );
        assert!(s.add_secret_version("kafka-west-sasl", "hunter3", None).is_err());
    }

    /// Regenerating keeps the old values and names each one to enter again; entering one clears it.
    #[test]
    fn a_regenerated_key_lists_what_to_enter_again_until_it_is() {
        let key = temp_key();
        let s = store_with_key(&key);
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        leader_stored(&s, "es-auth", "changeme");
        s.create_certificate("ingest-tls", "", "chain", "key", None).unwrap();
        std::fs::remove_file(&key).unwrap();

        let (standing, events) = recording(|| s.regenerate_key(&regenerated()).unwrap());
        assert_eq!(actions(&events), ["key-regenerate"], "the regeneration is audited");
        assert!(matches!(standing.key, KeyState::Held { .. }), "{:?}", standing.key);
        assert_eq!(
            standing.unopenable,
            vec![
                secret("es-auth"),
                Unopenable::Certificate("ingest-tls".to_string()),
                secret("kafka-west-sasl")
            ]
        );
        assert!(key.exists());
        assert!(
            !record(&s, "es-auth").current().unwrap().usable,
            "the old value stays, unusable"
        );

        s.add_secret_version("es-auth", "changeme2", None)
            .expect("sealing works again");
        s.add_certificate_version("ingest-tls", "chain2", "key2", None).unwrap();
        assert_eq!(s.key_standing().unwrap().unopenable, vec![secret("kafka-west-sasl")]);
    }

    #[test]
    fn an_older_version_under_a_lost_key_does_not_break_the_key() {
        let key = temp_key();
        let s = store_with_key(&key);
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        s.add_secret_version("kafka-west-sasl", "hunter3", None).unwrap();
        s.conn
            .lock()
            .execute(
                "UPDATE secret_versions SET key_id = '0000000000000000' WHERE version = 1",
                (),
            )
            .unwrap();

        let standing = s.key_standing().unwrap();
        assert!(matches!(standing.key, KeyState::Held { .. }), "{:?}", standing.key);
        assert!(standing.unopenable.is_empty());
    }

    /// A key file that is there but wrong may yet be the right key for something, so it is kept beside the new one.
    #[test]
    fn regenerating_over_a_mismatched_key_moves_it_aside() {
        let key = temp_key();
        let s = store_with_key(&key);
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        std::fs::remove_file(&key).unwrap();
        let wrong = std::fs::read_to_string({
            secrets::load_or_create(&key).unwrap();
            &key
        })
        .unwrap();

        s.regenerate_key(&regenerated()).unwrap();
        let aside: Vec<_> = std::fs::read_dir(key.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().contains(".replaced-"))
            .collect();
        assert_eq!(aside.len(), 1);
        assert_eq!(std::fs::read_to_string(&aside[0]).unwrap(), wrong);
        assert_ne!(std::fs::read_to_string(&key).unwrap(), wrong);
    }

    #[test]
    fn a_working_key_is_not_regenerated() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        assert!(s.regenerate_key(&regenerated()).is_err());
        assert!(s.regenerate_key(&regenerated()).is_err(), "nor is an absent one");
    }

    /// The name is sealed in with the value, so lifting one row's ciphertext into another buys nothing -- which is
    /// what stops a database write from redirecting a connection to a credential its admin can read.
    #[test]
    fn a_ciphertext_moved_to_another_row_does_not_open_there() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        leader_stored(&s, "kafka-east-sasl", "swordfish");

        {
            let conn = s.conn();
            conn.execute(
                "UPDATE secret_versions SET key_id = w.key_id, nonce = w.nonce, ciphertext = w.ciphertext
                   FROM (SELECT key_id, nonce, ciphertext FROM secret_versions WHERE name = 'kafka-west-sasl') AS w
                  WHERE name = 'kafka-east-sasl'",
                (),
            )
            .unwrap();
        }

        assert!(!s.verify_secret("kafka-east-sasl", 1, "hunter2").unwrap());
        assert!(!s.verify_secret("kafka-east-sasl", 1, "swordfish").unwrap());
    }

    /// Each delivery's name, version and value.
    fn values(delivered: Vec<crate::heartbeat::SecretDelivery>) -> Vec<(String, i64, String)> {
        delivered.into_iter().map(|d| (d.name, d.version, d.value)).collect()
    }

    /// Only the pairs the group's bundle quotes, and only what the worker lacks. The version is matched exactly:
    /// a worker asking about one it holds is told nothing, whatever else has been stored since.
    #[test]
    fn delivery_carries_the_versions_a_group_quotes_and_a_worker_lacks() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        leader_stored(&s, "es-auth", "ApiKey abc");
        leader_stored(&s, "not-ours", "swordfish");
        s.add_secret_version("es-auth", "ApiKey def", None).unwrap();

        let entitled = [("kafka-west-sasl".to_string(), 1), ("es-auth".to_string(), 1)];
        let mut out = values(s.secrets_for_delivery(&entitled, &[]).unwrap());
        out.sort();
        assert_eq!(
            out,
            vec![
                ("es-auth".to_string(), 1, "ApiKey abc".to_string()),
                ("kafka-west-sasl".to_string(), 1, "hunter2".to_string()),
            ],
            "the quoted version, not the newest, and nothing the group does not name"
        );

        let held = [("kafka-west-sasl".to_string(), 1), ("es-auth".to_string(), 1)];
        assert!(
            s.secrets_for_delivery(&entitled, &held).unwrap().is_empty(),
            "a worker already holding what its bundle quotes is sent nothing"
        );

        let bumped = [("es-auth".to_string(), 2)];
        assert_eq!(
            values(s.secrets_for_delivery(&bumped, &held).unwrap()),
            vec![("es-auth".to_string(), 2, "ApiKey def".to_string())],
            "and the bundle moving is what asks for the new one"
        );
    }

    /// A worker holding a version its bundle no longer quotes is not a reason to withhold the one it does.
    #[test]
    fn holding_another_version_does_not_satisfy_the_one_asked_for() {
        let s = store();
        leader_stored(&s, "es-auth", "ApiKey abc");
        s.add_secret_version("es-auth", "ApiKey def", None).unwrap();

        assert_eq!(
            values(
                s.secrets_for_delivery(&[("es-auth".to_string(), 2)], &[("es-auth".to_string(), 1)])
                    .unwrap()
            ),
            vec![("es-auth".to_string(), 2, "ApiKey def".to_string())]
        );
        assert_eq!(
            values(
                s.secrets_for_delivery(&[("es-auth".to_string(), 1)], &[("es-auth".to_string(), 2)])
                    .unwrap()
            ),
            vec![("es-auth".to_string(), 1, "ApiKey abc".to_string())],
            "a rollback asks for the older one and gets it"
        );
    }

    #[test]
    fn a_version_that_is_not_held_is_not_delivered() {
        let s = store();
        s.create_secret("KAFKA_EAST_SASL", Custody::WorkerLocal, "", None, None)
            .unwrap();
        leader_stored(&s, "es-auth", "ApiKey abc");
        assert!(
            s.secrets_for_delivery(
                &[
                    ("KAFKA_EAST_SASL".to_string(), 1),
                    ("never-declared".to_string(), 1),
                    ("es-auth".to_string(), 9),
                ],
                &[]
            )
            .unwrap()
            .is_empty()
        );
    }

    /// The restore-without-the-key case reaches the worker as a credential it does not have, refusing the deploy --
    /// not as a delivery of something that will not open.
    #[test]
    fn a_value_whose_key_is_gone_is_not_delivered() {
        let key = temp_key();
        let s = store_with_key(&key);
        leader_stored(&s, "es-auth", "ApiKey abc");
        std::fs::remove_file(&key).unwrap();
        assert!(
            s.secrets_for_delivery(&[("es-auth".to_string(), 1)], &[])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn secrets_list_by_name() {
        let s = store();
        for name in ["zulu", "alpha", "mike"] {
            s.create_secret(name, Custody::WorkerLocal, "", None, None).unwrap();
        }
        let names: Vec<_> = s.list_secrets().unwrap().into_iter().map(|r| r.name).collect();
        assert_eq!(names, ["alpha", "mike", "zulu"]);
    }

    // -- group hues -----------------------------------------------------------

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

    // -- people ------------------------------------------------------------

    fn new_user<'a>(id: &'a str, username: &'a str) -> NewLocalUser<'a> {
        NewLocalUser {
            id,
            username,
            display_name: "A Person",
            password_hash: "$argon2id$v=19$m=64,t=1,p=1$c2FsdHNhbHQ$aGFzaGhhc2hoYXNoaGFzaGhhc2hoYQ",
            must_change: false,
        }
    }

    /// The condition bootstrap tests for, and what it stops testing as soon as it has run once.
    #[test]
    fn a_fresh_store_holds_nobody() {
        let s = store();
        assert!(!s.any_user_exists().unwrap());
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        assert!(s.any_user_exists().unwrap());
    }

    /// Two processes bootstrapping one file: the check and the insert are one transaction, so the second finds an
    /// account and writes nothing rather than adding a second administrator nobody was told about.
    #[test]
    fn only_the_first_bootstrap_creates_anybody() {
        let s = store();
        assert!(s.bootstrap_administrator(new_user("u_1", "admin")).unwrap());
        assert!(!s.bootstrap_administrator(new_user("u_2", "admin2")).unwrap());
        assert_eq!(s.list_users().unwrap().len(), 1);
    }

    #[test]
    fn a_username_is_taken_once() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        assert_eq!(
            s.create_local_user(
                new_user("u_2", "admin"),
                &[ADMINISTRATOR.to_string()],
                &crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "account-create", "", "ok")
            )
            .unwrap(),
            Err(AccountError::UsernameTaken)
        );
    }

    /// A disabled account keeps its name. Releasing it would let a new person inherit what the old one's audit
    /// rows point at.
    #[test]
    fn a_disabled_accounts_username_is_not_released() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.create_local_user(
            new_user("u_2", "bob"),
            &[ADMINISTRATOR.to_string()],
            &crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "account-create", "", "ok"),
        )
        .unwrap()
        .unwrap();
        change(&s, "u_2", AccountChange::Enabled(false)).unwrap();
        assert_eq!(
            s.create_local_user(
                new_user("u_3", "bob"),
                &[ADMINISTRATOR.to_string()],
                &crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "account-create", "", "ok")
            )
            .unwrap(),
            Err(AccountError::UsernameTaken)
        );
    }

    /// The store is told the canonical form, so it compares exactly; `accounts::canonical_username` is what folds
    /// case, once, on the way in.
    #[test]
    fn the_store_compares_usernames_as_given() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        assert!(s.local_credential_by_username("admin").unwrap().is_some());
        assert!(s.local_credential_by_username("ADMIN").unwrap().is_none());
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

    /// Two accounts, both disabled in turn: the second refusal is what proves the count is taken inside the
    /// transaction rather than from the roster the caller read.
    #[test]
    fn disabling_stops_at_the_last_one_who_can_sign_in() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.create_local_user(
            new_user("u_2", "bob"),
            &[ADMINISTRATOR.to_string()],
            &crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "account-create", "", "ok"),
        )
        .unwrap()
        .unwrap();
        change(&s, "u_1", AccountChange::Enabled(false)).unwrap();
        assert_eq!(
            change(&s, "u_2", AccountChange::Enabled(false)),
            Err(AccountError::LastAdministrator)
        );
    }

    /// A password is chosen against the account state it was authorized against. One that moved meanwhile keeps
    /// the credential it moved to: an administrator's reset is not overwritten by what was already hashing.
    #[test]
    fn a_chosen_password_written_against_a_stale_generation_lands_nowhere() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let stale = s.get_user("u_1").unwrap().unwrap().generation;
        let held = s.local_credential_by_username("admin").unwrap().unwrap().password_hash;
        let event =
            crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "password-reset", "u_1", "ok");
        s.set_local_password(
            "u_1",
            "$argon2id$v=19$m=64,t=1,p=1$cmVzZXQ$cmVzZXRoYXNo",
            true,
            None,
            Some(&event),
        )
        .unwrap()
        .unwrap();
        let after_reset = s.local_credential_by_username("admin").unwrap().unwrap();

        assert_eq!(
            s.set_local_password(
                "u_1",
                "$argon2id$v=19$m=64,t=1,p=1$Y2hvc2Vu$Y2hvc2VuaGFzaA",
                false,
                Some(stale),
                Some(&event)
            )
            .unwrap(),
            Err(AccountError::Superseded)
        );
        let now = s.local_credential_by_username("admin").unwrap().unwrap();
        assert_eq!(
            now.password_hash, after_reset.password_hash,
            "the reset was overwritten"
        );
        assert_ne!(
            now.password_hash, held,
            "the reset never landed, so this proves nothing"
        );
        assert!(now.must_change, "the reset's must-change flag was cleared");
    }

    /// Every path that invalidates a session moves the same number, so one comparison at request time covers a
    /// password change, a reset and an explicit revocation alike.
    #[test]
    fn a_password_change_and_a_revocation_both_move_the_generation() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let first = s.get_user("u_1").unwrap().unwrap().generation;
        let reported = s
            .set_local_password("u_1", "$argon2id$v=19$m=64,t=1,p=1$c2FsdA$aGFzaA", false, None, None)
            .unwrap()
            .unwrap();
        let second = s.get_user("u_1").unwrap().unwrap().generation;
        assert!(second > first);
        assert_eq!(
            reported, second,
            "the write reported a generation the account is not at"
        );
        s.revoke_sessions(
            "u_1",
            &crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "revoke-sessions", "", "ok"),
        )
        .unwrap()
        .unwrap();
        assert!(s.get_user("u_1").unwrap().unwrap().generation > second);
    }

    #[test]
    fn an_operation_on_a_missing_account_says_so() {
        let s = store();
        assert_eq!(
            s.revoke_sessions(
                "nobody",
                &crate::leader::accounts::event_for(
                    &crate::leader::store::Actor::system(),
                    "revoke-sessions",
                    "",
                    "ok"
                )
            )
            .unwrap(),
            Err(AccountError::NoSuchUser)
        );
        assert_eq!(
            change(&s, "nobody", AccountChange::DisplayName("x".into())),
            Err(AccountError::NoSuchUser)
        );
        assert_eq!(
            change(&s, "nobody", AccountChange::Enabled(true)),
            Err(AccountError::NoSuchUser)
        );
        assert_eq!(
            s.set_local_password("nobody", "x", false, None, None).unwrap(),
            Err(AccountError::NoSuchUser)
        );
        assert_eq!(
            s.recover_local_user("nobody", "x").unwrap(),
            Err(AccountError::NoSuchUser)
        );
    }

    /// What recovery is for: an account disabled, its administrator role taken, with a password nobody has, is
    /// signed back in to as an administrator.
    #[test]
    fn recovery_reenables_the_account_and_moves_its_generation() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.create_local_user(
            new_user("u_2", "bob"),
            &[ADMINISTRATOR.to_string()],
            &crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "account-create", "", "ok"),
        )
        .unwrap()
        .unwrap();
        change(&s, "u_1", AccountChange::Roles(Vec::new())).unwrap();
        change(&s, "u_1", AccountChange::Enabled(false)).unwrap();
        let before = s.get_user("u_1").unwrap().unwrap().generation;

        let id = s
            .recover_local_user("admin", "$argon2id$v=19$m=64,t=1,p=1$c2FsdA$bmV3")
            .unwrap()
            .unwrap();
        assert_eq!(id, "u_1");
        let after = s.get_user("u_1").unwrap().unwrap();
        assert!(after.enabled);
        assert_eq!(s.given_roles("u_1").unwrap(), vec![ADMINISTRATOR.to_string()]);
        assert!(after.generation > before);
        let credential = s.local_credential_by_username("admin").unwrap().unwrap();
        assert!(credential.must_change, "a password nobody chose has to be changed");
    }

    /// The roster is what the GUI and the audit read. A verifier reaching it would be a password hash in every
    /// response that lists people.
    #[test]
    fn the_roster_carries_no_password_hash() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let listed = s.list_users().unwrap();
        let rendered = format!("{listed:?}");
        assert!(!rendered.contains("argon2"), "{rendered}");
    }

    /// A password belongs to a local account by the schema, not by the code above it: the composite foreign key is
    /// what an OIDC account runs into.
    #[test]
    fn a_credential_cannot_hang_off_a_non_local_account() {
        let s = store();
        let conn = s.conn();
        conn.execute(
            "INSERT INTO users (id, auth_source, display_name, enabled, generation, created_at, updated_at)
             VALUES ('u_oidc', 'oidc', 'Someone', 1, 1, 0, 0)",
            [],
        )
        .unwrap();
        let refused = conn.execute(
            "INSERT INTO local_credentials (user_id, auth_source, username, password_hash, must_change)
             VALUES ('u_oidc', 'local', 'someone', 'x', 0)",
            [],
        );
        assert!(refused.is_err(), "a local credential was written for an oidc account");
    }

    fn sign_in<'a>(
        issuer: &'a str,
        subject: &'a str,
        groups: &'a [String],
        new_id: &'a str,
        at: i64,
    ) -> OidcSignIn<'a> {
        OidcSignIn {
            issuer,
            subject,
            display_name: "Someone",
            groups,
            login: None,
            new_id,
            at,
        }
    }

    fn created(target: &str) -> SecurityEvent {
        crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), "account-create", target, "ok")
    }

    /// The first sign-in makes an enabled account, given no role here, and says who made it; the next
    /// finds the same account and records what the provider says now.
    #[test]
    fn an_oidc_identity_is_one_account_across_sign_ins() {
        let s = store();
        let (first, events) = recording(|| {
            s.oidc_sign_in(
                OidcSignIn {
                    login: Some("ada@example.com"),
                    ..sign_in("https://idp", "sub-1", &["ops".into()], "u_a", NOW)
                },
                &created("u_a"),
            )
            .unwrap()
        });
        assert_eq!(
            s.oidc_identity_of("u_a").unwrap().unwrap().login.as_deref(),
            Some("ada@example.com")
        );
        assert_eq!(first.id, "u_a");
        assert_eq!(first.auth_source, AuthSource::Oidc);
        assert!(first.enabled);
        assert!(
            s.given_roles("u_a").unwrap().is_empty(),
            "an OIDC account's roles come from its groups"
        );
        assert_eq!(events.len(), 1);

        let groups = vec!["ops".to_string(), "dev".to_string()];
        let (again, events) = recording(|| {
            s.oidc_sign_in(
                OidcSignIn {
                    login: Some("ada"),
                    ..sign_in("https://idp", "sub-1", &groups, "u_b", NOW + 1)
                },
                &created("u_b"),
            )
            .unwrap()
        });
        assert_eq!(again.id, "u_a", "a second sign-in made a second account");
        assert!(s.get_user("u_b").unwrap().is_none());
        assert_eq!(events.len(), 0, "a returning sign-in said a creation");
        let identity = s.oidc_identity_of("u_a").unwrap().unwrap();
        assert_eq!(identity.groups, groups);
        assert_eq!(identity.login.as_deref(), Some("ada"));
        assert_eq!(identity.last_sign_in, NOW + 1);
        assert_eq!(
            (identity.issuer.as_str(), identity.subject.as_str()),
            ("https://idp", "sub-1")
        );
    }

    /// A refresh records what the provider says now without counting as a sign-in.
    #[test]
    fn a_refresh_records_groups_and_login_but_not_a_sign_in() {
        let s = store();
        s.oidc_sign_in(
            sign_in("https://idp", "sub", &["ops".into()], "u_a", NOW),
            &created("u_a"),
        )
        .unwrap();
        let groups = vec!["dev".to_string()];
        s.oidc_refreshed("u_a", &groups, Some("ada@example.com")).unwrap();
        let identity = s.oidc_identity_of("u_a").unwrap().unwrap();
        assert_eq!(identity.groups, groups);
        assert_eq!(identity.login.as_deref(), Some("ada@example.com"));
        assert_eq!(identity.last_sign_in, NOW, "a refresh moved the last sign-in");

        s.oidc_refreshed("u_none", &groups, None).unwrap();
        assert!(s.oidc_identity_of("u_none").unwrap().is_none());
    }

    /// A subject is unique only within its issuer, so the same one from another provider is another person.
    #[test]
    fn the_same_subject_under_another_issuer_is_another_account() {
        let s = store();
        let a = s
            .oidc_sign_in(sign_in("https://one", "sub", &[], "u_a", NOW), &created("u_a"))
            .unwrap();
        let b = s
            .oidc_sign_in(sign_in("https://two", "sub", &[], "u_b", NOW), &created("u_b"))
            .unwrap();
        assert_ne!(a.id, b.id);
    }

    /// The store answers who the identity is; refusing a disabled account is the caller's, as for a local login.
    #[test]
    fn a_disabled_oidc_account_signs_in_as_itself_disabled() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.oidc_sign_in(sign_in("https://idp", "sub", &[], "u_a", NOW), &created("u_a"))
            .unwrap();
        change(&s, "u_a", AccountChange::Enabled(false)).unwrap();
        let back = s
            .oidc_sign_in(sign_in("https://idp", "sub", &[], "u_b", NOW + 1), &created("u_b"))
            .unwrap();
        assert_eq!(back.id, "u_a");
        assert!(!back.enabled);
    }

    /// Local administrators are the way in when the provider is not: an OIDC administrator does not stand in for
    /// the last of them.
    #[test]
    fn an_oidc_administrator_does_not_count_as_one_who_can_sign_in() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let admins = Role {
            name: ADMINISTRATOR.into(),
            groups: vec!["smeltr-admins".into()],
            areas: Default::default(),
        };
        s.put_role(&admins, &created("administrator")).unwrap();
        s.oidc_sign_in(
            sign_in("https://idp", "sub", &["smeltr-admins".into()], "u_a", NOW),
            &created("u_a"),
        )
        .unwrap();
        assert_eq!(
            change(&s, "u_1", AccountChange::Enabled(false)),
            Err(AccountError::LastAdministrator)
        );
    }

    #[test]
    fn an_oidc_account_has_no_password_to_set() {
        let s = store();
        s.oidc_sign_in(sign_in("https://idp", "sub", &[], "u_a", NOW), &created("u_a"))
            .unwrap();
        assert_eq!(
            s.set_local_password("u_a", "x", false, None, None).unwrap(),
            Err(AccountError::WrongAuthSource)
        );
        assert!(s.username_of("u_a").unwrap().is_none());
    }

    #[test]
    fn a_local_account_has_no_oidc_identity() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        assert!(s.oidc_identity_of("u_1").unwrap().is_none());
    }

    /// The mirror of the password rule: an identity cannot hang off a local account either.
    #[test]
    fn an_identity_cannot_hang_off_a_local_account() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let conn = s.conn();
        let refused = conn.execute(
            "INSERT INTO oidc_identities (user_id, auth_source, issuer, subject, last_sign_in)
             VALUES ('u_1', 'oidc', 'https://idp', 'sub', 0)",
            [],
        );
        assert!(refused.is_err(), "an oidc identity was written for a local account");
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

    /// A secret's life is in the audit: made, given a version (named by the number the store took), a version
    /// forgotten, and deleted. Writing each row marks the request it answers as recorded.
    #[test]
    fn a_secret_s_life_is_audited() {
        let s = store();
        let actor = crate::leader::store::Actor {
            recorded: crate::leader::store::Recorded::armed(),
            ..crate::leader::store::Actor::account("u_dana", "Dana")
        };
        let event = |action: &str, target: &str| crate::leader::accounts::event_for(&actor, action, target, "ok");
        let ((), events) = recording(|| {
            s.create_secret(
                "api",
                Custody::LeaderStored,
                "",
                Some("v1"),
                Some(&event("secret-create", "api")),
            )
            .unwrap();
            assert!(actor.recorded.is_marked());
            s.add_secret_version("api", "v2", Some(&event("secret-store", "api")))
                .unwrap();
            s.delete_secret_version("api", 1, Some(&event("secret-version-forget", "api version 1")))
                .unwrap();
            s.delete_secret("api", Some(&event("secret-delete", "api"))).unwrap();
        });
        let rows: Vec<(String, String)> = events
            .into_iter()
            .map(|(action, subject, _)| (action, subject))
            .collect();
        let expected = [
            ("secret-create", "api"),
            ("secret-store", "api version 2"),
            ("secret-version-forget", "api version 1"),
            ("secret-delete", "api"),
        ];
        assert_eq!(rows, expected.map(|(a, t)| (a.to_string(), t.to_string())));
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

    // -- roles ---------------------------------------------------------------

    fn role(name: &str, groups: &[&str], areas: &[(&str, Level)]) -> Role {
        Role {
            name: name.into(),
            groups: groups.iter().map(|g| g.to_string()).collect(),
            areas: areas.iter().map(|(a, l)| (a.to_string(), *l)).collect(),
        }
    }

    fn role_event(action: &str, target: &str) -> SecurityEvent {
        crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), action, target, "ok")
    }

    /// Model, point 3: a store holds the administrator role from its first start, given by no group.
    #[test]
    fn a_fresh_store_holds_the_administrator_role() {
        assert_eq!(store().list_roles().unwrap(), vec![role(ADMINISTRATOR, &[], &[])]);
    }

    #[test]
    fn roles_read_back_by_name_with_their_groups_and_areas() {
        let s = store();
        let payments = role(
            "payments",
            &["smeltr-payments", "smeltr-oncall"],
            &[("payments", Level::Deployer), ("shared", Level::Viewer)],
        );
        let admins = role(ADMINISTRATOR, &["smeltr-admins"], &[]);
        s.put_role(&payments, &role_event("role-put", &payments.name)).unwrap();
        s.put_role(&admins, &role_event("role-put", &admins.name)).unwrap();
        let mut payments = payments;
        payments.groups.sort();
        assert_eq!(s.list_roles().unwrap(), vec![admins, payments]);
    }

    #[test]
    fn putting_a_role_again_replaces_its_groups_and_areas_whole() {
        let s = store();
        s.put_role(
            &role(
                "r",
                &["a", "b"],
                &[("payments", Level::Deployer), ("search", Level::Editor)],
            ),
            &role_event("role-put", "r"),
        )
        .unwrap();
        let replaced = role("r", &["c"], &[("search", Level::Viewer)]);
        s.put_role(&replaced, &role_event("role-put", "r")).unwrap();
        assert_eq!(s.list_roles().unwrap()[1..], [replaced]);
    }

    #[test]
    fn deleting_a_role_takes_its_areas_and_says_whether_there_was_one() {
        let s = store();
        s.put_role(
            &role("r", &["g"], &[("payments", Level::Editor)]),
            &role_event("role-put", "r"),
        )
        .unwrap();
        assert!(s.delete_role("r", &role_event("role-delete", "r")).unwrap());
        assert_eq!(s.list_roles().unwrap(), vec![role(ADMINISTRATOR, &[], &[])]);
        let left: i64 = s
            .conn
            .lock()
            .query_row(
                "SELECT (SELECT count(*) FROM role_areas) + (SELECT count(*) FROM role_groups)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(left, 0, "the role's areas or groups outlived it");

        let (deleted, events) = recording(|| s.delete_role("r", &role_event("role-delete", "r")).unwrap());
        assert!(!deleted);
        assert_eq!(events, [], "deleting nothing said an event");
    }

    /// A role made again under a deleted one's name gives nothing to the accounts the old one was given to.
    #[test]
    fn a_deleted_role_is_taken_off_every_account() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.put_role(
            &role("r", &[], &[("payments", Level::Editor)]),
            &role_event("role-put", "r"),
        )
        .unwrap();
        s.put_role(&role("q", &[], &[]), &role_event("role-put", "q")).unwrap();
        s.create_local_user(
            new_user("u_2", "bob"),
            &["r".to_string(), "q".to_string()],
            &role_event("account-create", "u_2"),
        )
        .unwrap()
        .unwrap();
        s.delete_role("r", &role_event("role-delete", "r")).unwrap();
        assert_eq!(s.given_roles("u_2").unwrap(), vec!["q".to_string()]);
        assert_eq!(s.given_roles("u_1").unwrap(), vec![ADMINISTRATOR.to_string()]);
        s.put_role(
            &role("r", &[], &[("payments", Level::Editor)]),
            &role_event("role-put", "r"),
        )
        .unwrap();
        assert_eq!(s.given_roles("u_2").unwrap(), vec!["q".to_string()]);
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

    #[test]
    fn a_role_change_says_who_made_it() {
        let s = store();
        let ((), events) = recording(|| {
            s.put_role(&role("r", &[], &[]), &role_event("role-put", "r")).unwrap();
            s.delete_role("r", &role_event("role-delete", "r")).unwrap();
        });
        assert_eq!(
            events
                .iter()
                .map(|(action, subject, _)| (action.as_str(), subject.as_str()))
                .collect::<Vec<_>>(),
            vec![("role-put", "r"), ("role-delete", "r")]
        );
    }

    #[test]
    fn a_stored_level_this_build_does_not_know_is_an_error() {
        let s = store();
        s.put_role(&role("r", &[], &[]), &role_event("role-put", "r")).unwrap();
        s.conn
            .lock()
            .execute_batch(
                "PRAGMA ignore_check_constraints = ON;
                 INSERT INTO role_areas (role, area, level) VALUES ('r', 'payments', 'owner');
                 PRAGMA ignore_check_constraints = OFF;",
            )
            .unwrap();
        assert!(s.list_roles().is_err());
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

    // -- key accounts --------------------------------------------------------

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

    fn key_account_event(action: &str) -> SecurityEvent {
        crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), action, "", "ok")
    }

    fn new_key_account(s: &Store, id: &str, roles: &[String]) {
        s.create_key_account(
            NewKeyAccount { id, display_name: id },
            roles,
            &key_account_event("account-create"),
        )
        .unwrap();
    }

    fn administrator() -> Vec<String> {
        vec![ADMINISTRATOR.to_string()]
    }

    fn new_key<'a>(id: &'a str, token_hash: &'a str, expires_at: Option<i64>) -> NewApiKey<'a> {
        NewApiKey {
            id,
            label: "ci",
            token_hash,
            created_at: 5,
            expires_at,
        }
    }

    /// Model, points 3 and 4: an account an administrator makes holds what it is given, however it signs in.
    #[test]
    fn a_local_or_key_account_holds_what_it_is_given() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let readers = vec!["readers".to_string()];
        s.create_local_user(new_user("u_2", "bob"), &readers, &key_account_event("account-create"))
            .unwrap()
            .unwrap();
        new_key_account(&s, "k_1", &readers);
        new_key_account(&s, "k_2", &administrator());
        for (id, roles) in [
            ("u_1", &administrator()[..]),
            ("u_2", &readers[..]),
            ("k_1", &readers[..]),
            ("k_2", &administrator()[..]),
        ] {
            assert_eq!(s.given_roles(id).unwrap(), roles, "{id}");
        }
        assert_eq!(s.get_user("k_1").unwrap().unwrap().auth_source, AuthSource::Key);
    }

    /// Model, point 3: only what an administrator gives can be changed here; an OIDC account's is its provider's.
    #[test]
    fn access_is_changed_for_a_local_or_key_account_and_never_an_oidc_one() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        new_key_account(&s, "k_1", &[]);
        let writers = vec!["writers".to_string()];
        let mut both = writers.clone();
        both.push(ADMINISTRATOR.to_string());
        let ((), events) = recording(|| {
            for (id, roles) in [("u_1", &both), ("k_1", &writers), ("k_1", &both)] {
                change(&s, id, AccountChange::Roles(roles.clone())).unwrap();
                assert_eq!(&s.given_roles(id).unwrap(), roles, "{id}");
            }
            let oidc = s
                .oidc_sign_in(
                    sign_in("https://idp", "s_1", &[], "o_1", 1),
                    &key_account_event("account-create"),
                )
                .unwrap();
            for roles in [writers.clone(), administrator()] {
                assert_eq!(
                    change(&s, &oidc.id, AccountChange::Roles(roles.clone())),
                    Err(AccountError::HeldByProvider)
                );
            }
            assert_eq!(
                change(&s, "nobody", AccountChange::Roles(administrator())),
                Err(AccountError::NoSuchUser)
            );
        });
        assert_eq!(actions(&events).iter().filter(|a| **a == "account-access").count(), 3);
    }

    /// Model, point 3: one enabled local administrator always remains, so taking the administrator role is
    /// guarded as a disable is.
    #[test]
    fn the_last_local_administrator_keeps_the_role() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        new_key_account(&s, "k_1", &administrator());
        assert_eq!(
            change(&s, "u_1", AccountChange::Roles(Vec::new())),
            Err(AccountError::LastAdministrator),
            "a key administrator stood in for a local one"
        );
        s.create_local_user(
            new_user("u_2", "bob"),
            &administrator(),
            &key_account_event("account-create"),
        )
        .unwrap()
        .unwrap();
        change(&s, "u_1", AccountChange::Roles(Vec::new())).unwrap();
        assert!(s.given_roles("u_1").unwrap().is_empty());
    }

    /// Model, point 7: every account is listed, renamed, disabled and given agent permissions alike, and display
    /// names may repeat.
    #[test]
    fn every_account_is_changed_by_the_same_writes() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        new_key_account(&s, "k_1", &[]);
        new_key_account(&s, "k_2", &[]);
        let listed: Vec<_> = s.list_users().unwrap().into_iter().map(|u| u.id).collect();
        assert_eq!(listed, ["u_1", "k_1", "k_2"]);
        for id in ["u_1", "k_1", "k_2"] {
            change(&s, id, AccountChange::DisplayName("same".into())).unwrap();
            s.put_agent_permissions(
                id,
                &AgentPermissions {
                    administrator: true,
                    ..AgentPermissions::default()
                },
                &key_account_event("agent-permissions"),
            )
            .unwrap()
            .unwrap();
            s.revoke_sessions(id, &key_account_event("revoke-sessions"))
                .unwrap()
                .unwrap();
        }
        change(&s, "k_1", AccountChange::Enabled(false)).unwrap();
        assert!(!s.get_user("k_1").unwrap().unwrap().enabled);
        assert!(s.list_users().unwrap().iter().all(|u| u.display_name == "same"));
    }

    /// Model, point 5: a key is found by its hash, and revoked once, by its own account only.
    #[test]
    fn a_key_is_found_by_its_hash_and_revoked_once() {
        let s = store();
        new_key_account(&s, "i_1", &[]);
        s.create_api_key(
            "i_1",
            new_key("k_1", "hash-1", Some(99)),
            &key_account_event("key-create"),
        )
        .unwrap()
        .unwrap();
        let presented = s.api_key_by_hash("hash-1").unwrap().unwrap();
        assert_eq!((presented.id.as_str(), presented.user_id.as_str()), ("k_1", "i_1"));
        assert!(!presented.revoked && presented.last_used_at.is_none());
        assert_eq!(presented.expires_at, Some(99));
        assert_eq!(s.api_key_by_hash("hash-2").unwrap(), None);

        s.mark_api_key_used("k_1", 60_000).unwrap();
        assert_eq!(s.api_key_by_hash("hash-1").unwrap().unwrap().last_used_at, Some(60_000));
        let listed = &s.api_keys_of("i_1").unwrap()[0];
        assert_eq!((listed.last_used_at, listed.expires_at), (Some(60_000), Some(99)));

        assert!(
            !s.revoke_api_key("i_2", "k_1", 7, &key_account_event("key-revoke"))
                .unwrap(),
            "revoked through another account"
        );
        assert!(
            s.revoke_api_key("i_1", "k_1", 7, &key_account_event("key-revoke"))
                .unwrap()
        );
        assert!(
            !s.revoke_api_key("i_1", "k_1", 8, &key_account_event("key-revoke"))
                .unwrap()
        );
        assert!(s.api_key_by_hash("hash-1").unwrap().unwrap().revoked);
        assert!(s.api_keys_of("i_1").unwrap().is_empty());
    }

    /// Model, point 5: only a key account holds keys, which the schema itself refuses to any other.
    #[test]
    fn only_a_key_account_holds_a_key() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        assert_eq!(
            s.create_api_key("u_1", new_key("k_1", "hash-1", None), &key_account_event("key-create"))
                .unwrap(),
            Err(AccountError::NoSuchUser)
        );
        let refused = s.conn().execute(
            "INSERT INTO api_keys (id, user_id, auth_source, token_hash, created_at) VALUES ('k', 'u_1', 'key', 'h', 0)",
            [],
        );
        assert!(refused.is_err(), "a local account held a key");
    }

    /// Model, point 7: disabling any account revokes every key it holds, and enabling it again brings none back.
    #[test]
    fn disabling_an_account_revokes_every_key() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        new_key_account(&s, "i_1", &[]);
        s.create_api_key("i_1", new_key("k_1", "hash-1", None), &key_account_event("key-create"))
            .unwrap()
            .unwrap();
        s.create_api_key("i_1", new_key("k_2", "hash-2", None), &key_account_event("key-create"))
            .unwrap()
            .unwrap();
        change(&s, "i_1", AccountChange::Enabled(false)).unwrap();
        assert!(s.api_key_by_hash("hash-1").unwrap().unwrap().revoked);
        assert!(s.api_key_by_hash("hash-2").unwrap().unwrap().revoked);
        assert_eq!(
            s.create_api_key("i_1", new_key("k_3", "hash-3", None), &key_account_event("key-create"))
                .unwrap(),
            Err(AccountError::Disabled)
        );
        change(&s, "i_1", AccountChange::Enabled(true)).unwrap();
        assert!(s.get_user("i_1").unwrap().unwrap().enabled);
        assert!(s.api_keys_of("i_1").unwrap().is_empty());
        assert!(s.api_key_by_hash("hash-1").unwrap().unwrap().revoked);
    }

    // -- deleting -----------------------------------------------------------------

    fn ev(action: &str) -> SecurityEvent {
        crate::leader::accounts::event_for(&crate::leader::store::Actor::system(), action, "", "ok")
    }

    /// A rename says who made it once it lands; a rename of nobody says nothing.
    #[test]
    fn a_rename_is_said_and_a_refused_one_is_not() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        let (renamed, events) = recording(|| change(&s, "u_1", AccountChange::DisplayName("Ada".into())));
        assert_eq!(renamed, Ok(()));
        assert_eq!(s.get_user("u_1").unwrap().unwrap().display_name, "Ada");
        assert_eq!(actions(&events), ["account-rename"]);

        let (renamed, events) = recording(|| change(&s, "nobody", AccountChange::DisplayName("x".into())));
        assert_eq!(renamed, Err(AccountError::NoSuchUser));
        assert_eq!(events, [], "a rename of nobody was said");
    }

    /// Changes made together all land, each said, or none of them does and nothing is said.
    #[test]
    fn changes_to_an_account_land_together_or_not_at_all() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.create_local_user(new_user("u_2", "bob"), &administrator(), &ev("account-create"))
            .unwrap()
            .unwrap();
        let all = |name: &str| {
            [
                AccountChange::DisplayName(name.into()),
                AccountChange::Roles(vec!["readers".into()]),
                AccountChange::Enabled(false),
            ]
        };
        let (changed, events) = recording(|| changes(&s, "u_2", all("Bo")));
        assert_eq!(changed, Ok(()));
        let bo = s.get_user("u_2").unwrap().unwrap();
        assert_eq!((bo.display_name.as_str(), bo.enabled), ("Bo", false));
        assert_eq!(s.given_roles("u_2").unwrap(), ["readers"]);
        assert_eq!(
            actions(&events),
            ["account-rename", "account-access", "account-disable"]
        );

        let standing = || {
            let user = s.get_user("u_1").unwrap().unwrap();
            (user.display_name, user.enabled, user.generation, user.updated_at)
        };
        let before = standing();
        let promoted = [
            AccountChange::DisplayName("Ada".into()),
            AccountChange::Roles(vec![ADMINISTRATOR.into(), "readers".into()]),
            AccountChange::Enabled(false),
        ];
        let (refused, events) = recording(|| changes(&s, "u_1", promoted));
        assert_eq!(refused, Err(AccountError::LastAdministrator));
        assert_eq!(standing(), before);
        assert_eq!(s.given_roles("u_1").unwrap(), administrator());
        assert_eq!(events, [], "a change that was undone was said");
    }

    /// A deleted account frees its username and its provider identity, and whoever takes either is a new account
    /// holding nothing of the old one's.
    #[test]
    fn a_deleted_account_releases_its_username_and_identity_to_a_new_account() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.create_local_user(
            new_user("u_2", "bob"),
            &[ADMINISTRATOR.to_string()],
            &ev("account-create"),
        )
        .unwrap()
        .unwrap();
        s.oidc_sign_in(sign_in("https://idp", "sub", &[], "u_a", NOW), &created("u_a"))
            .unwrap();
        for id in ["u_2", "u_a"] {
            change(&s, id, AccountChange::Enabled(false)).unwrap();
            s.delete_user(id, &ev("account-delete")).unwrap().unwrap();
            assert!(s.get_user(id).unwrap().is_none());
        }
        assert_eq!(s.list_users().unwrap().len(), 1);

        s.create_local_user(new_user("u_3", "bob"), &[], &ev("account-create"))
            .unwrap()
            .unwrap();
        assert_eq!(s.local_credential_by_username("bob").unwrap().unwrap().user_id, "u_3");
        assert!(
            s.given_roles("u_3").unwrap().is_empty(),
            "the new bob inherited the old one's roles"
        );
        let back = s
            .oidc_sign_in(sign_in("https://idp", "sub", &[], "u_b", NOW + 1), &created("u_b"))
            .unwrap();
        assert_eq!(back.id, "u_b");
        assert!(back.enabled);

        let kept: Vec<String> = {
            let conn = s.conn();
            let mut stmt = conn
                .prepare("SELECT display_name FROM deleted_accounts ORDER BY id")
                .unwrap();
            stmt.query_map([], |row| row.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        assert_eq!(kept.len(), 2);
    }

    /// A key it held is gone with it, so the token is refused as one nobody issued.
    #[test]
    fn a_deleted_key_accounts_keys_go_with_it() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        new_key_account(&s, "i_1", &[]);
        s.create_api_key("i_1", new_key("k_1", "hash-1", None), &key_account_event("key-create"))
            .unwrap()
            .unwrap();
        change(&s, "i_1", AccountChange::Enabled(false)).unwrap();
        s.delete_user("i_1", &ev("account-delete")).unwrap().unwrap();
        assert!(s.api_key_by_hash("hash-1").unwrap().is_none());
    }

    #[test]
    fn only_a_disabled_account_other_than_admin_is_deleted() {
        let s = store();
        s.bootstrap_administrator(new_user("u_1", "admin")).unwrap();
        s.create_local_user(
            new_user("u_2", "bob"),
            &[ADMINISTRATOR.to_string()],
            &ev("account-create"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            s.delete_user("u_2", &ev("account-delete")).unwrap(),
            Err(AccountError::Enabled)
        );
        change(&s, "u_1", AccountChange::Enabled(false)).unwrap();
        assert_eq!(
            s.delete_user("u_1", &ev("account-delete")).unwrap(),
            Err(AccountError::Recovery)
        );
        assert_eq!(
            s.delete_user("u_none", &ev("account-delete")).unwrap(),
            Err(AccountError::NoSuchUser)
        );
    }

    #[test]
    fn the_deleted_accounts_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[14]));
    }

    // -- agents -----------------------------------------------------------------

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

    #[test]
    fn a_conversation_keeps_its_turns_in_order_until_it_ages_out() {
        let s = store();
        let at = |id: &str, updated_at: i64| ConversationRecord {
            id: id.to_string(),
            user_id: "u_admin".to_string(),
            title: id.to_string(),
            created_at: 1,
            updated_at,
        };
        s.create_conversation(&at("c_old", 10)).unwrap();
        s.create_conversation(&at("c_new", 20)).unwrap();
        assert!(s.append_turn("c_old", "first", 30).unwrap());
        assert!(s.append_turn("c_old", "second", 40).unwrap());
        assert!(!s.append_turn("c_gone", "x", 40).unwrap());
        assert_eq!(s.turns_of("c_old", 0, None).unwrap().0, ["first", "second"]);
        assert!(s.append_turn("c_old", "third", 50).unwrap());
        let read = |from, to| s.turns_of("c_old", from, to).unwrap();
        assert_eq!(read(1, None), (vec!["second".to_string(), "third".to_string()], 3));
        assert_eq!(read(1, Some(2)).0, ["second"]);
        assert_eq!(read(5, Some(9)), (vec![], 3), "a range past the last reads nothing");
        let listed: Vec<String> = s
            .conversations_of("u_admin")
            .unwrap()
            .into_iter()
            .map(|c| c.id)
            .collect();
        assert_eq!(listed, ["c_old", "c_new"], "the one added to last comes first");

        assert_eq!(s.delete_conversations_untouched_since(25).unwrap(), 1);
        assert!(s.conversation("c_new").unwrap().is_none());
        assert!(s.delete_conversation("c_old").unwrap());
        assert!(s.turns_of("c_old", 0, None).unwrap().0.is_empty());
    }

    #[test]
    fn a_persons_agent_permissions_are_the_default_until_they_set_them() {
        let s = store();
        s.bootstrap_administrator(NewLocalUser {
            id: "u_admin",
            username: "admin",
            display_name: "admin",
            password_hash: "x",
            must_change: false,
        })
        .unwrap();
        assert_eq!(s.agent_permissions_of("u_admin").unwrap(), AgentPermissions::default());
        let administrator = AgentPermissions {
            administrator: true,
            ..AgentPermissions::default()
        };
        s.put_agent_permissions(
            "u_admin",
            &administrator,
            &role_event("agent-permissions-put", "u_admin"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(s.agent_permissions_of("u_admin").unwrap(), administrator);
        assert_eq!(
            s.put_agent_permissions("u_none", &administrator, &role_event("agent-permissions-put", "u_none"))
                .unwrap(),
            Err(AccountError::NoSuchUser)
        );
    }

    #[test]
    fn a_persons_agent_instructions_are_kept_until_their_account_is_deleted() {
        let s = store();
        s.bootstrap_administrator(new_user("u_admin", "admin")).unwrap();
        s.create_local_user(new_user("u_ann", "ann"), &[], &role_event("create", "u_ann"))
            .unwrap()
            .unwrap();
        let put = |id: &str, text: &str| {
            s.put_agent_instructions(id, text, &role_event("agent-instructions-put", id))
                .unwrap()
        };
        assert_eq!(s.agent_instructions_of("u_ann").unwrap(), "");
        put("u_ann", "Map to ECS.").unwrap();
        put("u_ann", "Map to OCSF.").unwrap();
        assert_eq!(s.agent_instructions_of("u_ann").unwrap(), "Map to OCSF.");
        assert_eq!(put("u_none", "Map to ECS."), Err(AccountError::NoSuchUser));
        change(&s, "u_ann", AccountChange::Enabled(false)).unwrap();
        s.delete_user("u_ann", &role_event("delete", "u_ann")).unwrap().unwrap();
        assert_eq!(s.agent_instructions_of("u_ann").unwrap(), "");
    }

    /// Older builds can open a file that holds instructions their agents do not read.
    #[test]
    fn the_agent_instructions_step_is_additive() {
        assert!(super::super::steps::is_additive(STEPS[24]));
    }

    // -- single-worker sources -------------------------------------------------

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

    /// A fresh file takes the step, and an assignment with its cursor and ledger reads back the same after reopening.
    #[test]
    fn an_assignment_and_its_progress_survive_reopening() {
        let dir = std::env::temp_dir().join(format!("smeltr-holds-store-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("holds.db");
        let _ = std::fs::remove_file(&db);
        let key = temp_key();
        let source = SourceKey {
            source: "logs".to_string(),
            place: "bucket/prefix".to_string(),
        };
        let entry = |item: &str, entry: &str| LedgerEntry {
            item: item.to_string(),
            entry: entry.to_string(),
        };

        let first = Store::open(&db, &key).unwrap();
        assert_eq!(first.assignment("g", &AssignmentKey::from(&source)).unwrap(), None);
        first.assign("g", &AssignmentKey::from(&source), "w1").unwrap();
        first
            .apply_source_progress(
                "g",
                &source,
                &Progress {
                    cursor: Some("c1".to_string()),
                    added: vec![entry("a", "v1"), entry("b", "v1"), entry("c", "v1")],
                    removed: Vec::new(),
                },
            )
            .unwrap();
        first
            .apply_source_progress(
                "g",
                &source,
                &Progress {
                    cursor: None,
                    added: vec![entry("a", "v2")],
                    removed: vec!["b".to_string(), "never-there".to_string()],
                },
            )
            .unwrap();
        // A new assigned worker keeps what the old one delivered.
        let resumes_from = first.assign("g", &AssignmentKey::from(&source), "w2").unwrap();
        assert_eq!(resumes_from.as_deref(), Some("c1"));
        drop(first);

        let again = Store::open(&db, &key).unwrap();
        assert_eq!(
            again.assignment("g", &AssignmentKey::from(&source)).unwrap(),
            Some(SourceAssignment {
                worker: "w2".to_string(),
                cursor: Some("c1".to_string()),
            })
        );
        assert_eq!(again.ledger_page("g", &source, None, 10).unwrap().len(), 2);
        assert_eq!(again.ledger_page("g", &source, None, 1).unwrap(), [entry("a", "v2")]);
        assert_eq!(
            again.ledger_page("g", &source, Some("a"), 10).unwrap(),
            [entry("c", "v1")]
        );
        // Another group, another place: nothing of this one's.
        assert_eq!(again.assignment("h", &AssignmentKey::from(&source)).unwrap(), None);
        let moved = SourceKey {
            place: "bucket/other".to_string(),
            ..source.clone()
        };
        assert!(again.ledger_page("g", &moved, None, 1).unwrap().is_empty());
    }

    /// An assignment whose commit fails is an error, and the worker it had keeps it.
    #[test]
    fn an_assignment_that_is_not_committed_is_an_error() {
        let store = store();
        let key = AssignmentKey::from(&SourceKey {
            source: "logs".to_string(),
            place: "bucket/prefix".to_string(),
        });
        store.assign("g", &key, "w1").unwrap();
        // SQLite checks a deferred foreign key at the commit, not at the statement, so this row fails the commit.
        let refuse = "PRAGMA foreign_keys = ON;
             CREATE TEMP TABLE parent (id INTEGER PRIMARY KEY);
             CREATE TEMP TABLE child (id INTEGER REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TEMP TRIGGER refuse AFTER UPDATE ON assignments BEGIN INSERT INTO child VALUES (1); END;";
        store.conn().execute_batch(refuse).unwrap();

        store.assign("g", &key, "w2").unwrap_err();
        assert_eq!(store.assignment("g", &key).unwrap().unwrap().worker, "w1");
    }

    /// Forgetting a source drops its assignment and its ledger, and nothing of the same source in another group or at
    /// another place. Taken again, it starts afresh.
    #[test]
    fn a_forgotten_source_starts_afresh() {
        let store = store();
        let here = SourceKey {
            source: "s".to_string(),
            place: "bucket/a".to_string(),
        };
        let there = SourceKey {
            place: "bucket/b".to_string(),
            ..here.clone()
        };
        let progress = Progress {
            cursor: Some("listed".to_string()),
            added: vec![LedgerEntry {
                item: "x".to_string(),
                entry: "v".to_string(),
            }],
            removed: Vec::new(),
        };
        for (group, key) in [("g", &here), ("g", &there), ("h", &here)] {
            store.assign(group, &AssignmentKey::from(key), "w1").unwrap();
            store.apply_source_progress(group, key, &progress).unwrap();
        }

        store.forget("g", &AssignmentKey::from(&here)).unwrap();

        assert_eq!(store.assignment("g", &AssignmentKey::from(&here)).unwrap(), None);
        assert!(store.ledger_page("g", &here, None, 10).unwrap().is_empty());
        let left: Vec<_> = store
            .assigned_sources()
            .unwrap()
            .into_iter()
            .map(|h| (h.group, h.key.place, h.ledger_entries))
            .collect();
        assert_eq!(
            left,
            [
                ("g".to_string(), "bucket/b".to_string(), 1),
                ("h".to_string(), "bucket/a".to_string(), 1)
            ]
        );

        store.assign("g", &AssignmentKey::from(&here), "w2").unwrap();
        assert_eq!(
            store.assignment("g", &AssignmentKey::from(&here)).unwrap(),
            Some(SourceAssignment {
                worker: "w2".to_string(),
                cursor: None,
            })
        );
        assert_eq!(store.assigned_sources().unwrap()[0].ledger_entries, 0);
    }

    /// Every assignment reads back with its own ledger's size: one with no ledger counts none, and a ledger left at
    /// another place or in another group is not counted toward this one.
    #[test]
    fn assigned_sources_counts_each_assignments_own_ledger() {
        let store = store();
        let key = |source: &str, place: &str| SourceKey {
            source: source.to_string(),
            place: place.to_string(),
        };
        let items = |names: &[&str]| Progress {
            cursor: None,
            added: names
                .iter()
                .map(|item| LedgerEntry {
                    item: item.to_string(),
                    entry: "v1".to_string(),
                })
                .collect(),
            removed: Vec::new(),
        };
        let (logs, moved, cursor) = (key("logs", "s3://b/new"), key("logs", "s3://b/old"), key("tables", "t"));
        store.assign("g", &AssignmentKey::from(&logs), "w1").unwrap();
        store.apply_source_progress("g", &logs, &items(&["a", "b"])).unwrap();
        store.assign("g", &AssignmentKey::from(&moved), "w0").unwrap();
        store
            .apply_source_progress("g", &moved, &items(&["a", "b", "c"]))
            .unwrap();
        store.assign("g", &AssignmentKey::from(&cursor), "w2").unwrap();
        store.assign("h", &AssignmentKey::from(&logs), "w3").unwrap();
        store.apply_source_progress("h", &logs, &items(&["z"])).unwrap();

        let assigned = |group: &str, key: &SourceKey, worker: &str, ledger_entries: u64| AssignedSource {
            group: group.to_string(),
            key: key.clone(),
            worker: worker.to_string(),
            ledger_entries,
        };
        assert_eq!(
            store.assigned_sources().unwrap(),
            vec![
                assigned("g", &logs, "w1", 2),
                assigned("g", &moved, "w0", 3),
                assigned("g", &cursor, "w2", 0),
                assigned("h", &logs, "w3", 1),
            ]
        );

        // An item read again keeps one entry; an item gone leaves the count.
        store.apply_source_progress("g", &logs, &items(&["a"])).unwrap();
        let gone = Progress {
            cursor: None,
            added: Vec::new(),
            removed: vec!["b".to_string(), "never-held".to_string()],
        };
        store.apply_source_progress("g", &logs, &gone).unwrap();
        assert_eq!(store.assigned_sources().unwrap()[0], assigned("g", &logs, "w1", 1));
    }

    /// Progress of more rows than one transaction holds is written whole, removals before additions, and its cursor
    /// only after every row. A write that fails partway leaves the cursor where it was, and the same progress sent
    /// again has the result of one write.
    #[test]
    fn progress_past_one_transaction_lands_whole_and_again_as_once() {
        let store = store();
        let key = SourceKey {
            source: "logs".to_string(),
            place: "s3://b/".to_string(),
        };
        let entry = |item: String| LedgerEntry {
            item,
            entry: "v".to_string(),
        };
        let rows = super::super::ledgers::ROWS_AT_ONCE + 5;
        store.assign("g", &AssignmentKey::from(&key), "w1").unwrap();
        let first = Progress {
            cursor: Some("c0".to_string()),
            added: (0..rows).map(|i| entry(format!("old-{i}"))).collect(),
            removed: Vec::new(),
        };
        store.apply_source_progress("g", &key, &first).unwrap();

        // Every old item goes, and old-0 comes back last, a transaction after the one that removed it.
        let progress = Progress {
            cursor: Some("c1".to_string()),
            added: (0..rows)
                .map(|i| entry(format!("new-{i}")))
                .chain([entry("old-0".to_string())])
                .collect(),
            removed: (0..rows).map(|i| format!("old-{i}")).collect(),
        };
        store.ledgers.run(
            "CREATE TEMP TRIGGER refuse BEFORE INSERT ON ledger WHEN NEW.item = 'old-0'
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        );
        store.apply_source_progress("g", &key, &progress).unwrap_err();
        let cursor = || {
            store
                .assignment("g", &AssignmentKey::from(&key))
                .unwrap()
                .unwrap()
                .cursor
        };
        assert_eq!(
            cursor().as_deref(),
            Some("c0"),
            "the cursor moved past rows not written"
        );

        store.ledgers.run("DROP TRIGGER refuse");
        store.apply_source_progress("g", &key, &progress).unwrap();
        assert_eq!(cursor().as_deref(), Some("c1"));
        let mut items: Vec<String> = store
            .ledger_page("g", &key, None, 2 * rows)
            .unwrap()
            .into_iter()
            .map(|e| e.item)
            .collect();
        let mut expected: Vec<String> = (0..rows).map(|i| format!("new-{i}")).collect();
        expected.push("old-0".to_string());
        items.sort_unstable();
        expected.sort_unstable();
        assert_eq!(items, expected);
        let counted = store.assigned_sources().unwrap()[0].ledger_entries;
        assert_eq!(
            counted,
            u64::try_from(rows + 1).unwrap(),
            "the ledger's count drifted from its rows"
        );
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
