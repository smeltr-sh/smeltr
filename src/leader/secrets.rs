//! The secrets a leader stores: the routes that list, store, verify, repoint and delete them and forget a version of
//! one, the encryption key that seals each value, and the route that regenerates the key.
//!
//! One key, generated when a leader starts with nothing sealed and kept in its own file outside the leader's data
//! directory: a backup of that directory must not carry the key that opens it. A value is sealed under the key with
//! the secret's name as associated data, so a ciphertext cannot be moved to another name.
//!
//! This protects a stolen file, a backup, a discarded disk. It does not protect a running leader, which holds the
//! key in order to serve workers.

use std::fs;

use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use aws_lc_rs::hmac;
use aws_lc_rs::rand::SecureRandom;

use axum::http::StatusCode;

use super::certificates::served_entries;
use super::envelope::{Empty, Envelope, Refusal};
use super::store::StoreError;
use super::{
    AppState, SecretAt, accounts, auth, blocking, certificate_versions, git, kept_versions, run_store,
    running_deployments, store, tls, tree,
};
use crate::disk::{self, Readers, write_whole};
use crate::format::bytes_text::BytesForm;

/// A secret's value in memory, in the clear. Its `Debug` prints none of the value, so a log line or a panic
/// message that carries a `Secret` does not carry the secret. [`Secret::expose`] reads the value.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Secret {
        Secret(value)
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

#[derive(Debug)]
pub struct KeyError(pub String);

impl std::fmt::Display for KeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for KeyError {}

/// A sealed value, as stored. `key_id` names the key that sealed it: a row carrying any other is unusable, which is
/// the same fact as a missing one and travels the same path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Sealed {
    key_id: String,
    nonce: [u8; NONCE_LEN],
    ciphertext: Vec<u8>,
}

impl Sealed {
    /// One read back from storage, or `None` when the nonce is not the length a sealed value carries -- the only
    /// way the three columns can disagree with each other.
    pub(crate) fn from_parts(key_id: String, nonce: &[u8], ciphertext: Vec<u8>) -> Option<Sealed> {
        Some(Sealed {
            key_id,
            nonce: nonce.try_into().ok()?,
            ciphertext,
        })
    }

    /// Which key sealed it. Comparing this to the leader's own is how a row is called unusable without opening it.
    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }

    pub(crate) fn nonce(&self) -> &[u8] {
        &self.nonce
    }

    pub(crate) fn ciphertext(&self) -> &[u8] {
        &self.ciphertext
    }

    /// One text line, for a value kept where only text goes: a leader setting.
    pub(crate) fn to_text(&self) -> String {
        format!(
            "{}:{}:{}",
            self.key_id,
            BytesForm::Hex.text(&self.nonce),
            BytesForm::Hex.text(&self.ciphertext)
        )
    }

    /// [`Sealed::to_text`] read back, or `None` when `text` is not one.
    pub(crate) fn from_text(text: &str) -> Option<Sealed> {
        let mut parts = text.split(':');
        let (key_id, nonce, ciphertext) = (parts.next()?, parts.next()?, parts.next()?);
        let hex = |text: &str| BytesForm::Hex.bytes(text.as_bytes());
        Sealed::from_parts(key_id.to_string(), &hex(nonce)?, hex(ciphertext)?)
    }
}

pub struct EncryptionKey {
    key_id: String,
    key: LessSafeKey,
}

impl EncryptionKey {
    /// Names the key without exposing it: a digest of the material, truncated. Stored beside every sealed value.
    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }

    /// `value` sealed under this key, bound to `name`.
    pub(crate) fn seal(&self, name: &str, value: &[u8]) -> Sealed {
        let mut nonce = [0u8; NONCE_LEN];
        aws_lc_rs::rand::SystemRandom::new()
            .fill(&mut nonce)
            .expect("the OS random number generator");
        let mut buf = value.to_vec();
        self.key
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(name.as_bytes()),
                &mut buf,
            )
            .expect("sealing a value already held in memory");
        Sealed {
            key_id: self.key_id.clone(),
            nonce,
            ciphertext: buf,
        }
    }

    /// The value back, or `None` when `sealed` was not sealed by this key under this name.
    pub(crate) fn open(&self, name: &str, sealed: &Sealed) -> Option<Vec<u8>> {
        if sealed.key_id != self.key_id {
            return None;
        }
        let mut buf = sealed.ciphertext.clone();
        let plain = self
            .key
            .open_in_place(
                Nonce::assume_unique_for_key(sealed.nonce),
                Aad::from(name.as_bytes()),
                &mut buf,
            )
            .ok()?;
        Some(plain.to_vec())
    }

    /// Whether `candidate` is the sealed value. The answer an admin gets about a secret; the value itself never
    /// leaves this process.
    pub(crate) fn verify(&self, name: &str, sealed: &Sealed, candidate: &str) -> bool {
        let Some(value) = self.open(name, sealed) else {
            return false;
        };
        // Through HMAC tags rather than byte by byte. This is an oracle an admin may ask repeatedly, so the
        // comparison must not take longer the closer a guess gets, nor refuse faster for a candidate of the wrong
        // length. Tags are one length whatever the value's, which hides it; a per-call key means they mean
        // nothing outside this line.
        let mut material = [0u8; 32];
        aws_lc_rs::rand::SystemRandom::new()
            .fill(&mut material)
            .expect("the OS random number generator");
        let key = hmac::Key::new(hmac::HMAC_SHA256, &material);
        hmac::verify(&key, candidate.as_bytes(), hmac::sign(&key, &value).as_ref()).is_ok()
    }
}

/// The key at `path`, or `None` when there is none yet. A leader reads this at startup to refuse a key file anyone
/// but its owner can read, before it has any reason to seal anything.
pub fn load(path: &std::path::Path) -> Result<Option<EncryptionKey>, KeyError> {
    let material = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(KeyError(format!("{}: {e}", path.display()))),
    };
    disk::check_private(path, "the secrets encryption key").map_err(KeyError)?;
    key_from(material.trim(), path).map(Some)
}

/// The key at `path`, generating one there if it does not exist. A leader writes it at startup while it has sealed
/// nothing, so the key exists before the first value needs it.
pub fn load_or_create(path: &std::path::Path) -> Result<EncryptionKey, KeyError> {
    // Two stores at once on a leader with no key would each write one; there is only ever one key.
    static CREATING: crate::sync::Mutex<()> = crate::sync::Mutex::new(());
    let _one = CREATING.lock();
    if let Some(key) = load(path)? {
        return Ok(key);
    }
    create(path)
}

/// Writes a new key readable by its owner alone, in a directory of the same. Says so once, which is the only moment
/// an operator is looking.
fn create(path: &std::path::Path) -> Result<EncryptionKey, KeyError> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        disk::create_private_dir(parent).map_err(|e| KeyError(format!("{}: {e}", parent.display())))?;
    }
    let material = auth::generate_secret();
    // Renamed into place whole: every store reads the key from disk, and one reading it half written would fail.
    write_whole(path, material.as_bytes(), Readers::Owner).map_err(|e| KeyError(format!("{}: {e}", path.display())))?;
    tracing::info!(
        name: "key_created", target: "secrets",
        path = %path.display(),
        "wrote a new secrets encryption key. Back it up: without it, a restored leader cannot open the stored secrets."
    );
    key_from(&material, path)
}

fn key_from(material: &str, path: &std::path::Path) -> Result<EncryptionKey, KeyError> {
    let bytes = BytesForm::Hex.bytes(material.as_bytes()).ok_or_else(|| {
        KeyError(format!(
            "{}: not a secrets encryption key -- expected {} hex characters",
            path.display(),
            AES_256_GCM.key_len() * 2
        ))
    })?;
    let key = UnboundKey::new(&AES_256_GCM, &bytes).map_err(|_| {
        KeyError(format!(
            "{}: not a secrets encryption key -- it holds {} bytes, not {}",
            path.display(),
            bytes.len(),
            AES_256_GCM.key_len()
        ))
    })?;
    Ok(EncryptionKey {
        key_id: auth::hash_secret(material)[..KEY_ID_LEN].to_string(),
        key: LessSafeKey::new(key),
    })
}

/// Enough of the digest to tell two keys apart in a row and a log line.
const KEY_ID_LEN: usize = 16;

// -- the secret catalog -------------------------------------------------

/// A catalog row. Never carries a value, and there is no route that does.
#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SecretOut {
    pub(crate) name: String,
    pub(crate) custody: String,
    pub(crate) description: String,
    /// Every version still held, oldest first. Empty for worker-local custody, whose value the leader never had.
    pub(crate) versions: Vec<SecretVersionOut>,
    /// The version each deployed group's bundle quotes, as `(group, version)`. Empty means nothing running names
    /// it -- which is what tells an admin a value they just stored has not reached the fleet.
    pub(crate) deployed: Vec<(String, i64)>,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SecretVersionOut {
    version: i64,
    set_at: i64,
    /// Whether the leader can hand this value out. `false` is a credential the fleet cannot obtain.
    usable: bool,
    /// What the value is shaped as. Absent for one stored before the leader read it.
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<store::SecretFormat>,
}

impl From<store::SecretRecord> for SecretOut {
    fn from(r: store::SecretRecord) -> SecretOut {
        SecretOut {
            custody: r.custody().as_str().to_string(),
            name: r.name,
            description: r.description,
            versions: r
                .versions
                .into_iter()
                .map(|v| SecretVersionOut {
                    version: v.version,
                    set_at: v.set_at,
                    usable: v.usable,
                    format: v.format,
                })
                .collect(),
            deployed: Vec::new(),
        }
    }
}

/// Which versions to stop keeping: everything but the newest `keep` and anything `pinned`, which for a secret is what
/// a deployed bundle names and for a lookup file what a branch names (`lookups::prune`).
///
/// The second clause is what keeps retention from cutting the fleet off. A group still running version 3 must keep
/// version 3 whatever the count says, or the next redeploy of a bundle nobody touched would find a credential the
/// leader cannot produce.
pub(crate) fn versions_to_forget<T: Ord + Clone>(held: &[T], keep: usize, pinned: &[T]) -> Vec<T> {
    let mut newest = held.to_vec();
    newest.sort_unstable();
    let drop_below = newest.len().saturating_sub(keep);
    newest
        .into_iter()
        .take(drop_below)
        .filter(|v| !pinned.contains(v))
        .collect()
}

/// Refuses a secret route that means nothing for a certificate's key: its value is set with its chain, and nothing
/// verifies it as a secret.
pub(crate) async fn not_a_certificate<const CODES: u16>(state: &AppState, name: &str) -> Result<(), Refusal<CODES>> {
    match is_certificate(state, name).await? {
        false => Ok(()),
        true => Err(Refusal::conflict(format!(
            "{name:?} is a certificate; change it on the Certificates page"
        ))),
    }
}

/// Whether `name` is a certificate rather than a secret of any other kind.
pub(crate) async fn is_certificate(state: &AppState, name: &str) -> Result<bool, StoreError> {
    let name = name.to_string();
    run_store(state.store.clone(), move |s| {
        Ok(s.list_secrets()?.iter().any(|r| r.name == name && r.certificate))
    })
    .await
}

/// [`store_secret_value`] for a value already checked, with its certificate chain where it is a certificate's key.
/// `actor` is who stored it, for its security event; the retention that follows is the leader's own.
pub(crate) async fn store_value<const CODES: u16>(
    state: AppState,
    actor: &store::Actor,
    name: String,
    value: String,
    chain: Option<String>,
) -> Result<Envelope, Refusal<CODES>> {
    let store = state.store.clone();
    {
        let name = name.clone();
        let what = if chain.is_some() {
            "certificate-replace"
        } else {
            "secret-store"
        };
        let event = accounts::event_for(actor, what, &name, "ok");
        run_store(store, move |s| match chain {
            Some(chain) => s.add_certificate_version(&name, &chain, &value, Some(&event)),
            None => s.add_secret_version(&name, &value, Some(&event)),
        })
        .await?;
    }

    // The versions the leader serves are kept, as the versions the fleet runs are.
    let tls_dir = tls::dir_of(&state.data_dir);
    let served = blocking(move || served_entries(&tls_dir)).await;
    let pinned = users_of(&state, &name).await.and_then(|users| {
        Ok((users.into_iter().map(|(_, version)| version))
            .chain(
                served?
                    .into_iter()
                    .filter(|entry| entry.name == name)
                    .map(|entry| entry.version),
            )
            .collect::<Vec<i64>>())
    });
    // Unknown pins forget nothing: the value is stored, and the next store prunes once the bundle reads again.
    let Ok(pinned) = pinned else {
        return Ok(Envelope::done());
    };

    let keep = crate::startup_config::leader_secret_versions();
    let forgotten = run_store(state.store, move |s| {
        let held: Vec<i64> = s
            .list_secrets()?
            .into_iter()
            .find(|r| r.name == name)
            .map(|r| r.versions.iter().map(|v| v.version).collect())
            .unwrap_or_default();
        for version in versions_to_forget(&held, keep, &pinned) {
            s.delete_secret_version(&name, version, None)?;
        }
        Ok(())
    })
    .await;
    match forgotten {
        // The value is stored either way; failing to forget an old one is not a failed rotation.
        Ok(()) => Ok(Envelope::done()),
        Err(e) => Ok(Envelope::with(Empty, StatusCode::OK, vec![e.message.into()])),
    }
}

/// What one call to [`point_secret_references`] rewrote.
pub(crate) struct Repointed {
    /// `None` when nothing named the secret at another version, so nothing was written.
    pub(crate) commit: Option<String>,
    /// Paths rewritten, in the order they were walked.
    pub(crate) files: Vec<String>,
    /// Groups touched -- `shared` among them when the shared bundle names it.
    pub(crate) groups: Vec<String>,
    pub(crate) references: usize,
}

/// Points every reference to `name` at `version`, across every group's bundle and `shared/`, as one commit on
/// `branch`. When nothing names it at another version, nothing is written, on any branch.
///
/// The leader never writes `main`: what this produces is work in Changes, reviewed and deployed like anything
/// else. Asked on `main`, it answers whether a branch would be needed: refused when there is something to move. Editing is a DTO round-trip, so everything the loader does not know about a file fails the parse rather
/// than being dropped on the way back out.
///
/// Blocking; the caller is inside `spawn_blocking`.
pub(crate) fn point_secret_references<const CODES: u16>(
    data_dir: &std::path::Path,
    branch: &str,
    name: &str,
    version: i64,
    actor: &store::Actor,
) -> Result<Repointed, Refusal<CODES>> {
    let repo = git::repo_path(data_dir);
    // The branch tip when there is one, so a bump lands on top of edits already there rather than reverting them.
    let expected = git::branch_tip(&repo, branch);
    let parent = expected
        .clone()
        .or_else(|| git::main_head(&repo))
        .ok_or_else(|| Refusal::internal(format!("{} has no commit to build on", git::MAIN_BRANCH)))?;

    let mut bundles: Vec<String> = tree::groups_at(&repo, &parent)
        .map_err(|e| Refusal::internal(e.to_string()))?
        .into_iter()
        .map(|g| format!("{}/{g}", crate::config_file::GROUPS_DIR))
        .collect();
    bundles.sort();
    bundles.insert(0, crate::config_file::SHARED_DIR.to_string());

    let mut edits = Vec::new();
    let mut files = Vec::new();
    let mut groups = Vec::new();
    let mut references = 0;
    for prefix in bundles {
        let raw = crate::config_file::read_raw_from(&mut tree::TreeFiles::new(&repo, &parent, &prefix));
        // The files edited must load, and so must the manifest, which names the version they are brought up from.
        if let Some((path, error)) = raw
            .unreadable
            .iter()
            .find(|(path, _)| ["system.json", "sources.json", "destinations.json"].contains(&path.as_str()))
        {
            return Err(Refusal::internal(format!(
                "{prefix}/{path} does not load, so it cannot be edited: {error}"
            )));
        }
        let mut file = raw.file;
        let mut moved_here = 0;
        for (edit, moved) in [
            repointed(&prefix, "sources.json", &mut file.sources, name, version),
            repointed(&prefix, "destinations.json", &mut file.destinations, name, version),
        ]
        .into_iter()
        .flatten()
        {
            moved_here += moved;
            files.push(edit.path.clone());
            edits.push(edit);
        }
        if moved_here > 0 {
            references += moved_here;
            groups.push(prefix.rsplit('/').next().unwrap_or(&prefix).to_string());
        }
    }

    if edits.is_empty() {
        return Ok(Repointed {
            commit: None,
            files,
            groups,
            references,
        });
    }
    if branch == git::MAIN_BRANCH {
        return Err(Refusal::invalid(format!(
            "{} is what deploys move and is not edited directly -- name a branch and deploy it",
            git::MAIN_BRANCH
        )));
    }

    let message = format!("Point {name} at version {version}");
    match git::commit_edits(&repo, branch, &parent, expected.as_deref(), &edits, &message, actor)? {
        git::Committed::At(commit) => Ok(Repointed {
            commit: Some(commit),
            files,
            groups,
            references,
        }),
        // The read said something to change, so an unchanged tree means the edits raced a save that made them.
        git::Committed::Unchanged => Err(Refusal::conflict(format!(
            "{name:?} already names version {version} on {branch:?}"
        ))),
        git::Committed::Moved(at) => Err(Refusal::conflict(moved_since_read(&parent, at.as_deref()))),
    }
}

/// Points each of `items`' references to the secret `name` at `version`, in place. Returns the edit that writes them
/// to `{prefix}/{file}` and how many moved; `None` where none moved, so the file keeps its bytes.
fn repointed<T: serde::Serialize + PointsAtSecret>(
    prefix: &str,
    file: &str,
    items: &mut [T],
    name: &str,
    version: i64,
) -> Option<(git::FileEdit, usize)> {
    let moved: usize = items.iter_mut().map(|i| i.point_secret_at(name, version)).sum();
    (moved > 0).then(|| {
        let content = serde_json::to_vec_pretty(items).expect("a config_file DTO always serializes");
        (
            git::FileEdit {
                path: format!("{prefix}/{file}"),
                content: Some(content),
            },
            moved,
        )
    })
}

/// What every bundle array has in common: somewhere inside, a credential names a secret at a version.
trait PointsAtSecret {
    fn secrets_mut(&mut self) -> Vec<&mut crate::config_file::SecretRefDto>;

    /// How many of this item's credentials moved onto `version`.
    fn point_secret_at(&mut self, name: &str, version: i64) -> usize {
        self.secrets_mut()
            .into_iter()
            .map(|r| usize::from(r.point_at(name, version)))
            .sum()
    }
}

impl PointsAtSecret for crate::config_file::SourceDto {
    fn secrets_mut(&mut self) -> Vec<&mut crate::config_file::SecretRefDto> {
        crate::config_file::SourceDto::secrets_mut(self)
    }
}

impl PointsAtSecret for crate::config_file::DestinationDto {
    fn secrets_mut(&mut self) -> Vec<&mut crate::config_file::SecretRefDto> {
        crate::config_file::DestinationDto::secrets_mut(self)
    }
}

fn moved_since_read(read: &str, at: Option<&str>) -> String {
    match at {
        Some(now) => format!("the branch moved since this was read ({read} -> {now}); nothing was written"),
        None => format!("the branch went away since this was read ({read}); nothing was written"),
    }
}

/// Returns the groups that name secret `name` at the deployed commit or at `main`'s head, each with the version it
/// names: the versions [`kept_versions`] keeps for `name`. Err says why the groups' names could not be read.
pub(crate) async fn users_of(state: &AppState, name: &str) -> Result<Vec<SecretAt>, String> {
    let data_dir = state.data_dir.clone();
    let entitlements = state.entitlements.clone();
    let running = running_deployments(state).await;
    let store = state.store.clone();
    let name = name.to_string();
    blocking(move || {
        let mut kept = kept_versions(&data_dir, &entitlements, &running, &certificate_versions(&store)?)?;
        Ok(kept.remove(&name).unwrap_or_default())
    })
    .await
}

#[cfg(test)]
mod tests {

    use super::*;

    fn key() -> EncryptionKey {
        key_from(&auth::generate_secret(), std::path::Path::new("<test>")).expect("a freshly generated key")
    }

    fn temp_path(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-secrets-{}-{tag}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir.join("sealing.key")
    }

    #[test]
    fn a_secret_prints_no_part_of_its_value() {
        let secret = Secret::from("s3cret-value".to_string());
        assert_eq!(secret.expose(), "s3cret-value");
        for printed in [format!("{secret:?}"), format!("{:?}", Some(&secret))] {
            assert!(!printed.contains("s3cret"), "{printed}");
        }
    }

    #[test]
    fn a_sealed_value_opens_under_its_own_name() {
        let key = key();
        let sealed = key.seal("kafka-west-sasl", b"hunter2");
        assert_eq!(key.open("kafka-west-sasl", &sealed).as_deref(), Some(&b"hunter2"[..]));
    }

    /// The name is associated data, so a row's ciphertext cannot be copied into another row and read there.
    #[test]
    fn a_ciphertext_does_not_open_under_another_name() {
        let key = key();
        let sealed = key.seal("kafka-west-sasl", b"hunter2");
        assert_eq!(key.open("kafka-east-sasl", &sealed), None);
    }

    #[test]
    fn another_key_does_not_open_it() {
        let sealed = key().seal("kafka-west-sasl", b"hunter2");
        assert_eq!(key().open("kafka-west-sasl", &sealed), None);
    }

    /// Not the same test: a foreign key's tag would fail anyway. This pins the `key_id` gate, which is what lets a
    /// row be called unusable without attempting to open it.
    #[test]
    fn a_row_sealed_under_another_key_id_is_refused_before_it_is_opened() {
        let key = key();
        let mut sealed = key.seal("kafka-west-sasl", b"hunter2");
        sealed.key_id = "0123456789abcdef".to_string();
        assert_ne!(sealed.key_id, key.key_id());
        assert_eq!(key.open("kafka-west-sasl", &sealed), None);
    }

    #[test]
    fn a_tampered_ciphertext_does_not_open() {
        let key = key();
        let mut sealed = key.seal("kafka-west-sasl", b"hunter2");
        sealed.ciphertext[0] ^= 1;
        assert_eq!(key.open("kafka-west-sasl", &sealed), None);
    }

    /// A fresh nonce per sealing: the same value stored twice must not be recognizable as the same value.
    #[test]
    fn sealing_one_value_twice_gives_two_ciphertexts() {
        let key = key();
        assert_ne!(
            key.seal("kafka-west-sasl", b"hunter2").ciphertext,
            key.seal("kafka-west-sasl", b"hunter2").ciphertext
        );
    }

    #[test]
    fn verify_answers_for_the_value_and_for_nothing_else() {
        let key = key();
        let sealed = key.seal("kafka-west-sasl", b"hunter2");
        assert!(key.verify("kafka-west-sasl", &sealed, "hunter2"));
        assert!(!key.verify("kafka-west-sasl", &sealed, "hunter3"));
        assert!(!key.verify("kafka-west-sasl", &sealed, "hunter2 "));
        assert!(!key.verify("kafka-west-sasl", &sealed, ""));
        assert!(!key.verify("kafka-east-sasl", &sealed, "hunter2"));
    }

    #[test]
    fn nothing_is_written_until_a_value_needs_sealing() {
        let path = temp_path("absent");
        assert!(load(&path).expect("an absent key is not an error").is_none());
        assert!(!path.exists());
    }

    /// Stores racing on a leader with no key yet all get the one key, rather than each writing its own.
    #[test]
    fn stores_racing_on_a_leader_with_no_key_share_one() {
        let path = temp_path("raced");
        let ids: std::collections::BTreeSet<String> = std::thread::scope(|s| {
            let racers: Vec<_> = (0..8)
                .map(|_| s.spawn(|| load_or_create(&path).expect("a key").key_id().to_string()))
                .collect();
            racers.into_iter().map(|r| r.join().unwrap()).collect()
        });
        assert_eq!(ids.len(), 1, "{ids:?}");
        assert_eq!(load(&path).unwrap().unwrap().key_id(), ids.first().unwrap().as_str());
    }

    #[test]
    fn the_key_written_on_first_use_is_the_one_read_back() {
        let path = temp_path("first-use");
        let first = load_or_create(&path).expect("write a key");
        let again = load_or_create(&path).expect("read it back");
        assert_eq!(first.key_id(), again.key_id());

        let sealed = first.seal("kafka-west-sasl", b"hunter2");
        assert_eq!(again.open("kafka-west-sasl", &sealed).as_deref(), Some(&b"hunter2"[..]));
    }

    #[test]
    fn a_file_that_is_not_a_key_refuses() {
        let path = temp_path("not-a-key");
        disk::create_private_dir(path.parent().expect("a parent")).expect("create the directory");
        fs::write(&path, "not hex").expect("write the file");
        assert!(load(&path).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_key_file_anyone_can_read_refuses() {
        use std::os::unix::fs::PermissionsExt;

        let path = temp_path("world-readable");
        load_or_create(&path).expect("write a key");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("loosen it");
        assert!(load(&path).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_new_key_and_its_directory_belong_to_their_owner_alone() {
        use std::os::unix::fs::PermissionsExt;

        let path = temp_path("modes");
        load_or_create(&path).expect("write a key");
        let mode = |p: &std::path::Path| fs::metadata(p).expect("stat").permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(path.parent().expect("a parent")), 0o700);
    }

    #[test]
    fn a_sealed_line_reads_back_and_a_signed_digit_does_not() {
        let line = key().seal("kafka-west-sasl", b"hunter2").to_text();
        assert!(Sealed::from_text(&line).is_some());
        let (key_id, rest) = line.split_once(':').expect("a key id");
        assert_eq!(Sealed::from_text(&format!("{key_id}:+a{}", &rest[2..])), None);
    }
}

#[cfg(test)]
mod catalog_tests {
    use super::*;
    use crate::config_file::ElasticsearchDestinationDto;
    use crate::leader::api::secrets::{
        PointSecretRequest, PointedSecret, delete_secret, forget_secret_version, point_secret,
    };
    use crate::leader::envelope::{Envelope, ErrorKind, Refusal};
    use crate::leader::secrets_delivery_tests::{deploy_bundle, destinations, state};
    use crate::leader::store::Custody;
    use crate::leader::{AppState, git, store};
    use axum::Json;
    use axum::extract::{Path, State};
    // -- pointing a bundle's references at a version ---------------------

    async fn point(
        state: &AppState,
        name: &str,
        version: i64,
        branch: &str,
    ) -> Result<Envelope<PointedSecret>, Refusal> {
        point_secret(
            State(state.clone()),
            axum::Extension(store::Actor::system()),
            Path(name.to_string()),
            Json(PointSecretRequest {
                version,
                branch: branch.to_string(),
            }),
        )
        .await
    }

    /// What the branch says `es`'s auth is, read back out of the commit rather than out of the response.
    fn auth_on(state: &AppState, branch: &str) -> crate::config_file::SecretRefDto {
        let repo = git::repo_path(&state.data_dir);
        let head = git::branch_tip(&repo, branch).expect("the branch exists");
        let bytes = git::read_blobs(&repo, &head, &["groups/g/destinations.json".to_string()])
            .unwrap()
            .pop()
            .flatten()
            .expect("the file is there");
        let dtos: Vec<crate::config_file::DestinationDto> = serde_json::from_slice(&bytes).unwrap();
        match &dtos[0].kind {
            crate::config_file::DestinationKindDto::Elasticsearch(ElasticsearchDestinationDto { auth, .. }) => {
                auth.clone().expect("an auth")
            }
            other => panic!("expected elasticsearch, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn pointing_moves_every_reference_and_opens_a_change() {
        let state = state("point");
        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();

        let out = point(&state, "es-auth", 2, "rotate-es").await.unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);
        assert_eq!(out.references, 1);
        assert_eq!(out.files, vec!["groups/g/destinations.json".to_string()]);
        assert_eq!(out.groups, vec!["g".to_string()]);
        assert!(out.opened_change);

        assert_eq!(
            auth_on(&state, "rotate-es"),
            crate::config_file::SecretRefDto::LeaderStored(crate::config_file::LeaderSecretDto {
                secret: "es-auth".to_string(),
                version: 2,
            })
        );

        let change = git::read_change(&git::repo_path(&state.data_dir), "rotate-es")
            .unwrap()
            .expect("a change is open");
        assert_eq!(change.state, git::ChangeState::Open);
        assert!(change.title.contains("es-auth"), "{}", change.title);
    }

    /// `main` moves by deploy, and the leader never edits it: a rotation is work somebody reviews.
    #[tokio::test]
    async fn pointing_refuses_to_write_main() {
        let state = state("point-main");
        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();

        let out = point(&state, "es-auth", 2, git::MAIN_BRANCH).await.unwrap_err();
        assert!(out.errors[0].message.contains(git::MAIN_BRANCH));
        assert_eq!(
            auth_on(&state, git::MAIN_BRANCH),
            crate::config_file::SecretRefDto::LeaderStored(crate::config_file::LeaderSecretDto {
                secret: "es-auth".to_string(),
                version: 1,
            }),
            "main did not move"
        );
    }

    /// Writing a reference to a value the leader does not hold would be drafting a bundle the fleet refuses.
    #[tokio::test]
    async fn pointing_at_a_version_that_is_not_held_is_refused() {
        let state = state("point-absent");
        let out = point(&state, "es-auth", 9, "rotate-es").await.unwrap_err();
        assert!(out.errors[0].message.contains("version 9"));
        assert!(git::branch_tip(&git::repo_path(&state.data_dir), "rotate-es").is_none());
    }

    /// Nothing to move writes nothing: no branch, and no empty change for somebody to review.
    #[tokio::test]
    async fn pointing_at_what_is_already_named_writes_nothing() {
        let state = state("point-noop");
        let out = point(&state, "es-auth", 1, "rotate-es").await.unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);
        assert_eq!(
            (out.references, out.commit.as_deref(), out.opened_change),
            (0, None, false)
        );
        assert!(git::branch_tip(&git::repo_path(&state.data_dir), "rotate-es").is_none());
    }

    /// Asked on `main` with nothing to move, it answers that no branch is needed: a new value nothing names.
    #[tokio::test]
    async fn pointing_nothing_on_main_needs_no_branch() {
        let state = state("point-main-nothing");
        state
            .store
            .create_secret("unused", Custody::LeaderStored, "", Some("v1"), None)
            .unwrap();

        let main = git::main_head(&git::repo_path(&state.data_dir));
        let out = point(&state, "unused", 1, git::MAIN_BRANCH).await.unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);
        assert_eq!((out.references, out.commit.as_deref()), (0, None));
        assert_eq!(
            git::main_head(&git::repo_path(&state.data_dir)),
            main,
            "main did not move"
        );
    }

    /// A worker-local reference names a variable on a host, where a version means nothing -- so a stored secret
    /// sharing its spelling must not drag it into a rotation.
    #[tokio::test]
    async fn pointing_leaves_a_worker_local_reference_alone() {
        let state = state("point-local");
        state
            .store
            .add_secret_version("ES2_AUTH", "not this one either", None)
            .unwrap();

        let out = point(&state, "ES2_AUTH", 2, "rotate-es2").await.unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);
        assert_eq!(out.references, 0, "nothing names it at a version");
        assert!(git::branch_tip(&git::repo_path(&state.data_dir), "rotate-es2").is_none());
    }

    /// A branch already under review keeps its own title: this is a bump added to somebody's work, not a rename.
    #[tokio::test]
    async fn pointing_joins_a_change_already_open() {
        let state = state("point-join");
        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();
        assert!(point(&state, "es-auth", 2, "wip").await.unwrap().succeeded());

        state.store.add_secret_version("es-auth", "ApiKey ghi", None).unwrap();
        let out = point(&state, "es-auth", 3, "wip").await.unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);
        assert!(!out.opened_change, "the change was already open");

        let change = git::read_change(&git::repo_path(&state.data_dir), "wip")
            .unwrap()
            .unwrap();
        assert!(change.title.contains("version 2"), "kept its title: {}", change.title);
    }

    /// `main` gains `edits` on top of what [`state`] deployed.
    fn commit_to_main(state: &AppState, edits: &[(&str, &str)]) {
        let repo = git::repo_path(&state.data_dir);
        let parent = git::main_head(&repo).unwrap();
        let edits: Vec<git::FileEdit> = edits
            .iter()
            .map(|(path, content)| git::FileEdit {
                path: path.to_string(),
                content: Some(content.as_bytes().to_vec()),
            })
            .collect();
        git::commit_edits(
            &repo,
            git::MAIN_BRANCH,
            &parent,
            Some(&parent),
            &edits,
            "older files",
            &store::Actor::system(),
        )
        .unwrap();
    }

    /// Files written at an older version are read through that version's upgrade steps, so a key a step removed
    /// fails no parse. A file that names the secret is rewritten as this build writes it; one that does not keeps its
    /// bytes, and the group still loads under the manifest's old version.
    #[tokio::test]
    async fn pointing_reads_files_written_at_an_older_version() {
        let state = state("point-older");
        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();
        let syslog = r#"[{"id":"fw","type":"syslogReceiver","port":6514,"allowFrom":["10.0.0.0/8"]}]"#;
        commit_to_main(
            &state,
            &[
                (
                    "shared/sources.json",
                    r#"[{"id":"api","type":"httpApi","url":"https://api.example.com/events","records":"array","recordsAt":"/data"}]"#,
                ),
                ("groups/old/system.json", r#"{"version":1}"#),
                ("groups/old/sources.json", syslog),
                ("groups/old/destinations.json", &destinations(1)),
            ],
        );

        let out = point(&state, "es-auth", 2, "rotate-es").await.unwrap();
        assert!(out.succeeded(), "{:?}", out.errors);
        assert_eq!(
            out.files,
            vec![
                "groups/g/destinations.json".to_string(),
                "groups/old/destinations.json".to_string()
            ]
        );

        let repo = git::repo_path(&state.data_dir);
        let tip = git::branch_tip(&repo, "rotate-es").unwrap();
        let untouched = git::read_blobs(
            &repo,
            &tip,
            &["shared/sources.json".to_string(), "groups/old/sources.json".to_string()],
        )
        .unwrap();
        assert!(
            String::from_utf8(untouched[0].clone().unwrap())
                .unwrap()
                .contains(r#""recordsAt":"/data""#)
        );
        assert_eq!(untouched[1].as_deref(), Some(syslog.as_bytes()));
        let loaded = tree::load_group_at(&repo, &tip, "old");
        assert!(loaded.is_ok(), "{:?}", loaded.err());
    }

    /// A file that does not load cannot be rewritten without losing what is in it, so pointing refuses, names it
    /// and writes nothing.
    #[tokio::test]
    async fn pointing_refuses_a_file_that_does_not_load() {
        let state = state("point-unreadable");
        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();
        commit_to_main(&state, &[("groups/old/sources.json", "[{")]);

        let out = point(&state, "es-auth", 2, "rotate-es").await.unwrap_err();
        assert!(
            out.errors[0].message.contains("groups/old/sources.json does not load"),
            "{:?}",
            out.errors
        );
        assert!(git::branch_tip(&git::repo_path(&state.data_dir), "rotate-es").is_none());
    }

    /// Retention keeps the newest few. The second clause is the one that matters: a version the fleet is running
    /// is kept whatever the count says, or the next redeploy of a bundle nobody touched would find a credential
    /// the leader cannot produce.
    #[test]
    fn retention_keeps_the_newest_and_whatever_is_running() {
        assert_eq!(versions_to_forget(&[1, 2, 3, 4, 5], 3, &[]), vec![1, 2]);
        assert_eq!(versions_to_forget(&[1, 2, 3], 5, &[]), Vec::<i64>::new());
        assert_eq!(versions_to_forget::<i64>(&[], 3, &[]), Vec::<i64>::new());

        assert_eq!(
            versions_to_forget(&[1, 2, 3, 4, 5], 3, &[1]),
            vec![2],
            "the running one survives being oldest"
        );
        assert_eq!(versions_to_forget(&[1, 2, 3, 4, 5], 3, &[1, 2]), Vec::<i64>::new());

        // Unsorted input, since nothing promises the store hands them over in order.
        assert_eq!(versions_to_forget(&[5, 1, 3, 2, 4], 2, &[]), vec![1, 2, 3]);
        // `-1` in the setting, which keeps every version.
        assert_eq!(versions_to_forget(&[1, 2], usize::MAX, &[]), Vec::<i64>::new());
    }

    /// A deployed bundle naming the secret is the one delete that cannot be undone, so it is the one refused.
    #[tokio::test]
    async fn a_credential_a_deployed_bundle_names_is_not_deleted() {
        let state = state("delete-in-use");

        let refused = delete_secret(State(state.clone()), None, Path("es-auth".to_string()))
            .await
            .unwrap_err();
        assert!(refused.errors[0].message.contains("es-auth"));
        assert!(
            state.store.verify_secret("es-auth", 1, "ApiKey abc").unwrap(),
            "still there"
        );

        let gone = delete_secret(State(state.clone()), None, Path("unrelated".to_string()))
            .await
            .unwrap();
        assert!(gone.succeeded(), "nothing names it: {:?}", gone.errors);
        let missing = state.store.verify_secret("unrelated", 1, "swordfish").unwrap_err();
        assert_eq!(missing.kind, ErrorKind::NotFound);
    }

    /// Every delete, forget and store asks one question of the same answer: the deployed commit's versions, and
    /// those `main`'s head names.
    #[tokio::test]
    async fn the_users_of_a_secret_are_the_deployed_commit_s_and_main_s_head_s() {
        let state = state("users-of");
        assert_eq!(users_of(&state, "es-auth").await.unwrap(), vec![("g".to_string(), 1)]);
        assert!(users_of(&state, "unrelated").await.unwrap().is_empty());

        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();
        deploy_bundle(&state.data_dir, 2);
        let repo = git::repo_path(&state.data_dir);
        let first = git::log(&repo, git::MAIN_BRANCH, 10).unwrap()[1].commit.clone();
        git::deploy_commit(&state.data_dir, &first, &store::Actor::system()).unwrap();
        assert_eq!(
            users_of(&state, "es-auth").await.unwrap(),
            vec![("g".to_string(), 1), ("g".to_string(), 2)]
        );
    }

    /// A rollback holds the fleet on an older bundle, and releasing it deploys `main`'s head again, so the version
    /// that head names is kept while nothing runs it.
    #[tokio::test]
    async fn a_version_main_s_head_names_is_kept_while_a_rollback_holds_the_fleet() {
        let state = state("held-version");
        state.store.add_secret_version("es-auth", "ApiKey def", None).unwrap();
        deploy_bundle(&state.data_dir, 2);
        let repo = git::repo_path(&state.data_dir);
        let first = git::log(&repo, git::MAIN_BRANCH, 10).unwrap()[1].commit.clone();
        git::deploy_commit(&state.data_dir, &first, &store::Actor::system()).unwrap();

        assert!(
            forget_secret_version(State(state.clone()), None, Path(("es-auth".to_string(), 2)))
                .await
                .is_err(),
            "main's head names v2"
        );
        assert!(
            state.store.verify_secret("es-auth", 2, "ApiKey def").unwrap(),
            "still there"
        );
    }
}
