//! Accounts with their API keys and roles, and the roles themselves.

use rusqlite::{Connection, OptionalExtension};

use super::{Audited, Store};
use crate::core::time::now_millis;
use crate::leader::access::{ADMINISTRATOR, Level, Role};
use crate::leader::accounts::BOOTSTRAP_USERNAME;
use crate::leader::store::{
    AccountChange, AccountError, ApiKeyRecord, AuthSource, LocalCredentialRecord, NewApiKey, NewKeyAccount,
    NewLocalUser, OidcIdentityRecord, OidcSignIn, PresentedKey, SecurityEvent, StoreError, UserRecord,
};

impl Store {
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
    /// name it. Refused for an enabled account and for [`BOOTSTRAP_USERNAME`], the account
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
        if username.as_deref() == Some(BOOTSTRAP_USERNAME) {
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

    /// Record that the key `key_id` let a request in at `at`.
    pub fn mark_api_key_used(&self, key_id: &str, at: i64) -> Result<(), StoreError> {
        self.conn().execute(
            "UPDATE api_keys SET last_used_at = ?2 WHERE id = ?1",
            rusqlite::params![key_id, at],
        )?;
        Ok(())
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
}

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

pub(super) fn user_exists(tx: &rusqlite::Transaction<'_>, user_id: &str) -> Result<bool, StoreError> {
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
    use super::super::tests::{NOW, actions, change, changes, new_user, recording, role_event, store};
    use super::*;
    use crate::leader::access::AgentPermissions;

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

    fn role(name: &str, groups: &[&str], areas: &[(&str, Level)]) -> Role {
        Role {
            name: name.into(),
            groups: groups.iter().map(|g| g.to_string()).collect(),
            areas: areas.iter().map(|(a, l)| (a.to_string(), *l)).collect(),
        }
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
}
