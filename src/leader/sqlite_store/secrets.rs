//! Secrets and certificates, and the secrets encryption key that seals them.

use std::path::PathBuf;

use rusqlite::{Connection, OptionalExtension};

use super::{Audited, Store};
use crate::core::time::now_millis;
use crate::leader::secrets::{self, EncryptionKey, Sealed};
use crate::leader::store::{
    Custody, Issued, Kept, KeyStanding, KeyState, SecretFormat, SecretRecord, SecurityEvent, StoreError, StoredValue,
    Unopenable,
};
use crate::leader::tls::KeyType;

/// The setting that lists the keys a regeneration replaced, comma-separated.
const RETIRED_KEY_IDS: &str = "secrets.retired_key_ids";

impl From<secrets::KeyError> for StoreError {
    fn from(e: secrets::KeyError) -> StoreError {
        StoreError::failed(e.0)
    }
}

/// What a secret being declared as a certificate carries beside its key: the chain, and how this leader keeps it up
/// to date where it does.
struct CertificateParts<'a> {
    chain: &'a str,
    kept: Option<&'a Kept>,
}

impl Store {
    /// The key, writing one if there is none and nothing is sealed yet. Refused while the key is broken: a value
    /// sealed then is one the restored key could not open.
    pub(super) fn key_for_sealing(&self) -> Result<EncryptionKey, StoreError> {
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
    pub(super) fn key_if_any(&self) -> Result<Option<EncryptionKey>, StoreError> {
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
    /// what tells an admin a credential still needs rotating without showing it to them. Not found for a
    /// name or a version the leader does not hold, and `false` for a stored value that the leader's key cannot open.
    pub(crate) fn verify_secret(&self, name: &str, version: i64, candidate: &str) -> Result<bool, StoreError> {
        let key = self.key_if_any()?;
        let sealed = Self::sealed(&self.conn(), name, version)?.ok_or_else(|| {
            StoreError::not_found(format!(
                "no leader-stored secret named {name:?} has a version {version}"
            ))
        })?;
        Ok(key.is_some_and(|key| key.verify(name, &sealed, candidate)))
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
}

#[cfg(test)]
mod tests {
    use super::super::tests::{actions, recording, store, store_with_key, temp_key};
    use super::*;
    use crate::leader::envelope::ErrorKind;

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
        assert_eq!(
            s.verify_secret("kafka-west-sasl", 2, "hunter2").unwrap_err().kind,
            ErrorKind::NotFound,
            "no such version"
        );
        assert_eq!(
            s.verify_secret("never-declared", 1, "hunter2").unwrap_err().kind,
            ErrorKind::NotFound
        );

        s.create_secret("KAFKA_EAST_SASL", Custody::WorkerLocal, "", None, None)
            .unwrap();
        assert_eq!(
            s.verify_secret("KAFKA_EAST_SASL", 1, "hunter2").unwrap_err().kind,
            ErrorKind::NotFound,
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
        assert_eq!(
            s.verify_secret("kafka-west-sasl", 2, "hunter3").unwrap_err().kind,
            ErrorKind::NotFound
        );
        assert_eq!(
            s.verify_secret("kafka-west-sasl", 2, "hunter4").unwrap_err().kind,
            ErrorKind::NotFound
        );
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
        assert_eq!(
            s.verify_secret("KAFKA_EAST_SASL", 1, "hunter2").unwrap_err().kind,
            ErrorKind::NotFound
        );
    }

    #[test]
    fn deleting_says_whether_there_was_one_and_takes_every_version() {
        let s = store();
        leader_stored(&s, "kafka-west-sasl", "hunter2");
        s.add_secret_version("kafka-west-sasl", "hunter3", None).unwrap();

        assert!(s.delete_secret("kafka-west-sasl", None).unwrap());
        assert!(!s.delete_secret("kafka-west-sasl", None).unwrap());
        assert!(s.list_secrets().unwrap().is_empty());
        assert_eq!(
            s.verify_secret("kafka-west-sasl", 1, "hunter2").unwrap_err().kind,
            ErrorKind::NotFound
        );
        assert_eq!(
            s.verify_secret("kafka-west-sasl", 2, "hunter3").unwrap_err().kind,
            ErrorKind::NotFound
        );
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
}
