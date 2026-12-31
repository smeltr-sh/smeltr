//! Changes: branches opened for review. A change's title, description and close reason are the only things about it
//! with no home in git already, so they are commit messages too: `refs/smeltr/changes/<branch>` holds a chain of marker
//! commits against the empty tree, newest last. The title is the message the squash-merge carries onto `main`, so it
//! is written once rather than kept in a second store and reconciled.
//!
//! The markers sit off `refs/heads/` so they are never a branch and never checked out, and off the branch itself so
//! opening a change does not move the head an editor is saving against.

use super::*;

/// The trailer naming a marker's kind, on its own last line.
const CHANGE_TRAILER: &str = "Smeltr-Change:";

/// What a comment is about: a line of a file or one object of a bundle (`Anchor`). Like every trailer below, it sits
/// in the marker's last paragraph, above the kind.
const ANCHOR_TRAILER: &str = "Smeltr-Anchor:";
/// The branch's head when a comment was written, which is what its anchor was read against.
const AT_TRAILER: &str = "Smeltr-At:";
/// The comment that started the thread a reply, a resolve or an unresolve belongs to.
const REPLY_TO_TRAILER: &str = "Smeltr-Reply-To:";

/// The sections an object anchor may name, as the editor names them, and the file each lives in. A pipeline and a
/// schema have a file of their own, named by the slugged id under their directory (`None`).
const ANCHOR_SECTIONS: [(&str, Option<&str>); 7] = [
    ("sources", Some("sources.json")),
    ("destinations", Some("destinations.json")),
    ("routes", Some("routes.json")),
    ("lookupTables", Some(crate::config_file::LOOKUP_TABLES_FILE)),
    ("grokPatterns", Some(crate::config_file::GROK_PATTERNS_FILE)),
    ("schemas", None),
    ("pipelines", None),
];

/// Where a comment is anchored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Anchor {
    /// One object of a scope's bundle -- `shared` or a group id -- and, for a pipeline, optionally one of its steps.
    Object {
        scope: String,
        section: String,
        id: String,
        step: Option<String>,
    },
    /// One line of a file, the path relative to the repository and the line counted from 1 in the branch's copy.
    Line { path: String, line: u32 },
}

impl Anchor {
    fn check(&self) -> Result<(), GitError> {
        match self {
            Anchor::Object {
                scope,
                section,
                id,
                step,
            } => {
                scope_prefix(scope)?;
                if !ANCHOR_SECTIONS.iter().any(|(name, _)| name == section) {
                    return Err(GitError::invalid(format!(
                        "{section:?} is not a section an object is anchored in"
                    )));
                }
                if id.is_empty() || step.as_deref() == Some("") {
                    return Err(GitError::invalid(
                        "an object anchor names its object, and its step when it has one",
                    ));
                }
            }
            Anchor::Line { path, line } => {
                if path.is_empty() || path.starts_with('/') || *line == 0 {
                    return Err(GitError::invalid(
                        "a line anchor names a file in the repository and a line counted from 1",
                    ));
                }
            }
        }
        Ok(())
    }

    /// The file in the repository that holds what this names.
    fn file(&self) -> Result<String, GitError> {
        match self {
            Anchor::Object { scope, section, id, .. } => {
                let prefix = scope_prefix(scope)?;
                match ANCHOR_SECTIONS.iter().find(|(name, _)| name == section) {
                    Some((_, Some(file))) => Ok(format!("{prefix}/{file}")),
                    Some((_, None)) => Ok(format!("{prefix}/{section}/{}.json", crate::config_file::slugify(id))),
                    None => Err(GitError::invalid(format!(
                        "{section:?} is not a section an object is anchored in"
                    ))),
                }
            }
            Anchor::Line { path, .. } => Ok(path.clone()),
        }
    }

    /// The trailer's value: space-separated words, each percent-encoded so a name with a space in it stays one.
    fn trailer(&self) -> String {
        match self {
            Anchor::Object {
                scope,
                section,
                id,
                step,
            } => {
                let mut words = vec!["object".to_string(), encoded(scope), encoded(section), encoded(id)];
                words.extend(step.as_deref().map(encoded));
                words.join(" ")
            }
            Anchor::Line { path, line } => format!("line {} {line}", encoded(path)),
        }
    }

    /// The anchor a trailer's value names. `None` for one this build cannot read, which then anchors nothing.
    fn parse(value: &str) -> Option<Anchor> {
        let words: Vec<&str> = value.split(' ').collect();
        let anchor = match words[..] {
            ["object", scope, section, id] | ["object", scope, section, id, _] => Anchor::Object {
                scope: decoded(scope)?,
                section: decoded(section)?,
                id: decoded(id)?,
                step: match words.get(4) {
                    Some(step) => Some(decoded(step)?),
                    None => None,
                },
            },
            ["line", path, line] => Anchor::Line {
                path: decoded(path)?,
                line: line.parse().ok()?,
            },
            _ => return None,
        };
        anchor.check().ok().map(|_| anchor)
    }
}

/// Where a scope's bundle sits: `shared`, or a group's subtree.
fn scope_prefix(scope: &str) -> Result<String, GitError> {
    if scope == crate::config_file::SHARED_DIR {
        return Ok(scope.to_string());
    }
    group_subtree(scope)
}

/// `%`, whitespace and control characters as `%XX` of their UTF-8 bytes, so a word holds no space and no newline.
fn encoded(word: &str) -> String {
    let mut out = String::with_capacity(word.len());
    for c in word.chars() {
        if c == '%' || c.is_whitespace() || c.is_control() {
            let mut bytes = [0; 4];
            for b in c.encode_utf8(&mut bytes).bytes() {
                out.push_str(&format!("%{b:02X}"));
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn decoded(word: &str) -> Option<String> {
    let bytes = crate::ops::webops::percent_decode(word.as_bytes(), false, false)?;
    String::from_utf8(bytes).ok().filter(|w| !w.is_empty())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeState {
    Open,
    Closed,
}

impl ChangeState {
    fn as_str(self) -> &'static str {
        match self {
            ChangeState::Open => "open",
            ChangeState::Closed => "closed",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            "open" => Some(ChangeState::Open),
            "closed" => Some(ChangeState::Closed),
            _ => None,
        }
    }
}

/// A reviewer's answer to a change. It is recorded and shown; a deploy does not wait on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Approved,
    ChangesRequested,
}

impl Verdict {
    fn as_str(self) -> &'static str {
        match self {
            Verdict::Approved => "approved",
            Verdict::ChangesRequested => "changes-requested",
        }
    }
}

/// What one marker records: the change moving to a state, or something said about it.
///
/// A build that does not know a kind reads past it (`read_markers`), so a new kind needs no step to land.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MarkerKind {
    State(ChangeState),
    Comment,
    Verdict(Verdict),
    /// A thread marked settled, or opened again.
    Resolved,
    Unresolved,
}

impl MarkerKind {
    fn as_str(self) -> &'static str {
        match self {
            MarkerKind::State(state) => state.as_str(),
            MarkerKind::Comment => "comment",
            MarkerKind::Verdict(verdict) => verdict.as_str(),
            MarkerKind::Resolved => "resolved",
            MarkerKind::Unresolved => "unresolved",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value.trim() {
            "comment" => Some(MarkerKind::Comment),
            "approved" => Some(MarkerKind::Verdict(Verdict::Approved)),
            "changes-requested" => Some(MarkerKind::Verdict(Verdict::ChangesRequested)),
            "resolved" => Some(MarkerKind::Resolved),
            "unresolved" => Some(MarkerKind::Unresolved),
            value => ChangeState::parse(value).map(MarkerKind::State),
        }
    }
}

/// A branch opened for review, folded from its marker chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Change {
    pub state: ChangeState,
    /// From the newest `open` marker: what a closed-and-reopened change is still called.
    pub title: String,
    pub description: String,
    /// When that marker was written, unix seconds.
    pub opened: i64,
    /// When the state last moved.
    pub updated: i64,
    /// Why it was closed. Empty while it is open, and empty when it was closed without one -- W6 encourages a
    /// reason and never requires it.
    pub reason: String,
    /// Who opened it, from the same marker the title comes from. A deploy squashes the branch away, so this is
    /// what carries the content's author onto `main`.
    pub author: Actor,
}

/// What a change without a reason is closed with: git has no empty commit message, and the absence is worth saying.
const NO_REASON: &str = "Closed without a reason";

/// Names the deployer on a deploy commit, since git's own two slots are spoken for: the author wrote the content
/// and the committer is the leader that wrote the object.
pub(super) const DEPLOYED_BY: &str = "Deployed-by: ";

/// One identity as a commit trailer holds it: `Name <id@smeltr.invalid>`, the same form git writes.
pub(super) fn signature_line(actor: &Actor) -> String {
    let (name, email) = signature_for(actor);
    format!("{name} <{email}>")
}

fn change_ref(branch: &str) -> String {
    format!("refs/smeltr/changes/{branch}")
}

/// One marker commit.
struct Marker {
    /// Its commit, which is how a reply names the comment it answers.
    id: String,
    time: i64,
    kind: MarkerKind,
    /// The message above the trailers.
    text: String,
    anchor: Option<Anchor>,
    at: Option<String>,
    reply_to: Option<String>,
    /// Who wrote it. A marker is written by the leader under `refs/smeltr/`, which nothing can push to, so this
    /// is the leader's own record of who wrote it rather than a claim the branch could make.
    author: Actor,
}

impl Marker {
    /// What a state marker is titled: the change's title on an open, the reason on a close.
    fn subject(&self) -> &str {
        self.text.lines().next().unwrap_or_default()
    }

    fn description(&self) -> String {
        self.text
            .lines()
            .skip(1)
            .collect::<Vec<&str>>()
            .join("\n")
            .trim()
            .to_string()
    }

    fn state(&self) -> Option<ChangeState> {
        match self.kind {
            MarkerKind::State(state) => Some(state),
            MarkerKind::Comment | MarkerKind::Verdict(_) | MarkerKind::Resolved | MarkerKind::Unresolved => None,
        }
    }
}

/// Split a marker's message into its kind, the text above it, and the other trailers. The kind is the last line,
/// which is how it is written; a message without one is not a marker.
///
/// The other trailers are the lines above the kind back to the previous blank line, and only when every one of
/// them is a `Smeltr-<Key>: value`. `write_marker` always writes that paragraph itself after the text, so a text
/// whose own last paragraph looks like trailers stays text.
fn parse_marker(message: &str) -> Option<(MarkerKind, String, Trailers)> {
    let mut lines: Vec<&str> = message.lines().collect();
    let trailer = lines.pop()?;
    let kind = MarkerKind::parse(trailer.strip_prefix(CHANGE_TRAILER)?)?;
    let start = lines.iter().rposition(|l| l.trim().is_empty()).map_or(0, |i| i + 1);
    let trailers: Option<Trailers> = lines[start..].iter().map(|l| parse_trailer(l)).collect();
    match trailers {
        Some(trailers) if !trailers.is_empty() => Some((kind, lines[..start].join("\n"), trailers)),
        _ => Some((kind, lines.join("\n"), vec![])),
    }
}

/// A marker's trailers other than its kind, each as its key, colon included, and its value.
type Trailers = Vec<(String, String)>;

/// `Smeltr-<Key>: value` as its key, colon included, and its value.
fn parse_trailer(line: &str) -> Option<(String, String)> {
    let (key, value) = line.split_once(": ")?;
    let name = key.strip_prefix("Smeltr-")?;
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        return None;
    }
    Some((format!("{key}:"), value.to_string()))
}

/// The commit `branch`'s marker chain is at, or `None` where nothing has been written to it.
fn change_tip(repo_path: &Path, branch: &str) -> Result<Option<String>, GitError> {
    let repo = open(repo_path)?;
    let Ok(reference) = repo.find_reference(&change_ref(branch)) else {
        return Ok(None);
    };
    let id = reference
        .into_fully_peeled_id()
        .map_err(|e| GitError::failed(format!("reading {branch:?}'s change: {e}")))?;
    Ok(Some(id.detach().to_string()))
}

fn read_markers(repo_path: &Path, branch: &str) -> Result<Vec<Marker>, GitError> {
    let repo = open(repo_path)?;
    let Ok(reference) = repo.find_reference(&change_ref(branch)) else {
        return Ok(vec![]);
    };
    let failed = |e: String| GitError::failed(format!("reading {branch:?}'s change: {e}"));
    let tip = reference.into_fully_peeled_id().map_err(|e| failed(e.to_string()))?;

    let mut markers = Vec::new();
    // First parents alone: a marker's last is the commit it names.
    let walk = repo.rev_walk([tip.detach()]).first_parent_only();
    for info in walk.all().map_err(|e| failed(e.to_string()))? {
        let info = info.map_err(|e| failed(e.to_string()))?;
        let commit = repo.find_commit(info.id).map_err(|e| failed(e.to_string()))?;
        let message = commit.message_raw().map_err(|e| failed(e.to_string()))?.to_string();
        let Some((kind, text, trailers)) = parse_marker(&message) else {
            // A kind this build does not know is read past. A commit that is no marker is what a first marker names,
            // and the chain ends before it.
            if message.lines().last().is_some_and(|l| l.starts_with(CHANGE_TRAILER)) {
                continue;
            }
            break;
        };
        // A key this build does not know is read past, as a kind it does not know is.
        let trailer = |key: &str| trailers.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v.clone());
        let author = commit.author().map_err(|e| failed(e.to_string()))?;
        markers.push(Marker {
            id: info.id.to_string(),
            time: commit.time().map_err(|e| failed(e.to_string()))?.seconds,
            kind,
            text,
            anchor: trailer(ANCHOR_TRAILER).and_then(|v| Anchor::parse(&v)),
            at: trailer(AT_TRAILER),
            reply_to: trailer(REPLY_TO_TRAILER),
            author: actor_of(author.name.to_string(), author.email.to_string()),
        });
    }
    Ok(markers)
}

/// The change on `branch`, or `None` where none was ever opened. Markers come back newest first.
pub fn read_change(repo_path: &Path, branch: &str) -> Result<Option<Change>, GitError> {
    check_branch_name(branch)?;
    // A comment or a verdict is said about a change and moves none of what this folds.
    let markers: Vec<(Marker, ChangeState)> = read_markers(repo_path, branch)?
        .into_iter()
        .filter_map(|m| m.state().map(|state| (m, state)))
        .collect();
    let Some((newest, newest_state)) = markers.first() else {
        return Ok(None);
    };
    // The title survives a close: a reopened change is the same change, and its reason is not its name.
    let opened_marker = markers.iter().find(|(_, s)| *s == ChangeState::Open).map(|(m, _)| m);
    // When it was opened, not when it was last renamed. A rename adds another open marker, so the
    // unbroken run of them back to the previous close is all one opening; only a close and a reopen
    // start a new one.
    let opened_at = markers
        .iter()
        .take_while(|(_, s)| *s == ChangeState::Open)
        .last()
        .map(|(m, _)| m)
        .or(opened_marker);
    Ok(Some(Change {
        state: *newest_state,
        title: opened_marker.map(|m| m.subject().to_string()).unwrap_or_default(),
        description: opened_marker.map(|m| m.description()).unwrap_or_default(),
        opened: opened_at.map(|m| m.time).unwrap_or(newest.time),
        updated: newest.time,
        reason: match newest_state {
            ChangeState::Closed => newest.subject().to_string(),
            ChangeState::Open => String::new(),
        },
        // Who opened it, not who last renamed it: a rename writes another open marker, and renaming somebody
        // else's change does not make it yours.
        author: opened_at.or(opened_marker).unwrap_or(newest).author.clone(),
    }))
}

/// A state marker's text: its subject, then its description where it has one.
fn titled(subject: &str, description: &str) -> String {
    match description.trim() {
        "" => subject.to_string(),
        description => format!("{subject}\n\n{description}"),
    }
}

/// Add a marker to `branch`'s chain, on top of `expected` -- the tip the caller decided against.
///
/// `expected` is the new marker's parent and the old value the ref must still hold, so deciding what to write and
/// writing it are one operation: a chain that moved in between is refused rather than written over. `None` is the
/// first marker, and requires the ref not to exist.
///
/// `trailers` go in the last paragraph, above the kind, each as `<key> <value>`. The commit a `Smeltr-At:` names is the
/// marker's last parent, so a ref reaches it and packing keeps it.
fn write_marker(
    repo_path: &Path,
    branch: &str,
    text: &str,
    kind: MarkerKind,
    trailers: &[(&str, String)],
    expected: Option<&str>,
    author: &Actor,
) -> Result<(), GitError> {
    let reference = change_ref(branch);
    let mut closing = String::new();
    for (key, value) in trailers {
        if value.contains(['\n', '\r']) {
            return Err(GitError::invalid(format!("{key} cannot hold a line break")));
        }
        closing.push_str(&format!("{key} {value}\n"));
    }
    closing.push_str(&format!("{CHANGE_TRAILER} {}\n", kind.as_str()));
    // An approval may say nothing, and then the trailers are the whole message.
    let message = match text {
        "" => closing,
        text => format!("{text}\n\n{closing}"),
    };

    let repo = open(repo_path)?;
    let tree = repo
        .write_object(gix::objs::Tree::empty())
        .map_err(|e| GitError::failed(format!("writing the empty tree: {e}")))?
        .detach()
        .to_string();
    let at = trailers
        .iter()
        .find(|(key, _)| *key == AT_TRAILER)
        .map(|(_, at)| at.as_str());
    let parents: Vec<&str> = expected.into_iter().chain(at).collect();
    let commit = commit_tree(repo_path, &tree, &parents, &[&message], author, Ordered::Clock)?;
    swap_ref(repo_path, &reference, &commit, expected).map_err(|_| {
        GitError::conflict(format!(
            "{branch:?}'s change moved while this was being written -- read it again"
        ))
    })
}

/// Open `branch` for review. A change already open is refused: one branch is one change (design doc, Config plane).
pub fn open_change(
    repo_path: &Path,
    branch: &str,
    title: &str,
    description: &str,
    author: &Actor,
) -> Result<(), GitError> {
    check_branch_name(branch)?;
    if title.trim().is_empty() {
        return Err(GitError::invalid(
            "a change needs a title: it is what the deploy commit is called",
        ));
    }
    let tip = change_tip(repo_path, branch)?;
    if let Some(change) = read_change(repo_path, branch)?
        && change.state == ChangeState::Open
    {
        return Err(GitError::conflict(format!("{branch:?} is already open for review")));
    }
    write_marker(
        repo_path,
        branch,
        &titled(title.trim(), description),
        MarkerKind::State(ChangeState::Open),
        &[],
        tip.as_deref(),
        author,
    )
}

/// Close `branch`'s change, keeping the branch: no work is lost, and it can be reopened (W6).
pub fn close_change(repo_path: &Path, branch: &str, reason: &str, author: &Actor) -> Result<(), GitError> {
    check_branch_name(branch)?;
    let tip = change_tip(repo_path, branch)?;
    match read_change(repo_path, branch)? {
        Some(change) if change.state == ChangeState::Open => {}
        Some(_) => return Err(GitError::conflict(format!("{branch:?} is not open for review"))),
        None => return Err(GitError::conflict(format!("{branch:?} was never opened for review"))),
    }
    let reason = match reason.trim() {
        "" => NO_REASON,
        reason => reason,
    };
    write_marker(
        repo_path,
        branch,
        reason,
        MarkerKind::State(ChangeState::Closed),
        &[],
        tip.as_deref(),
        author,
    )
}

/// Rename `branch`'s change: a new title, a new description or both. `None` keeps the one it has. Only an open
/// change can be renamed -- the mirror image of `open_change`'s guard -- and the rename is just another `Open`
/// marker on top of the chain, which `read_change` already prefers.
pub fn retitle_change(
    repo_path: &Path,
    branch: &str,
    title: Option<String>,
    description: Option<String>,
    author: &Actor,
) -> Result<(), GitError> {
    check_branch_name(branch)?;
    let tip = change_tip(repo_path, branch)?;
    let change = match read_change(repo_path, branch)? {
        Some(change) if change.state == ChangeState::Open => change,
        Some(_) => return Err(GitError::conflict(format!("{branch:?} is not open for review"))),
        None => return Err(GitError::conflict(format!("{branch:?} was never opened for review"))),
    };
    let title = title.unwrap_or(change.title);
    if title.trim().is_empty() {
        return Err(GitError::invalid(
            "a change needs a title: it is what the deploy commit is called",
        ));
    }
    write_marker(
        repo_path,
        branch,
        &titled(title.trim(), &description.unwrap_or(change.description)),
        MarkerKind::State(ChangeState::Open),
        &[],
        tip.as_deref(),
        author,
    )
}

/// Say something about `branch`'s change. A closed change takes comments too: a reason is often answered.
///
/// A comment may be anchored to what it is about, and records the branch's head it was written against. A reply
/// names the comment that started its thread, and is about whatever that one is about, so it carries no anchor of
/// its own.
pub fn comment_on_change(
    repo_path: &Path,
    branch: &str,
    body: &str,
    anchor: Option<Anchor>,
    reply_to: Option<&str>,
    author: &Actor,
) -> Result<(), GitError> {
    check_branch_name(branch)?;
    let body = body.trim();
    if body.is_empty() {
        return Err(GitError::invalid("a comment needs something said in it"));
    }
    let tip = change_tip(repo_path, branch)?;
    if read_change(repo_path, branch)?.is_none() {
        return Err(GitError::conflict(format!("{branch:?} was never opened for review")));
    }
    let mut trailers = Vec::new();
    if let Some(anchor) = &anchor {
        if reply_to.is_some() {
            return Err(GitError::invalid(
                "a reply is about what its thread is about, so it takes no anchor",
            ));
        }
        anchor.check()?;
        trailers.push((ANCHOR_TRAILER, anchor.trailer()));
    }
    let root = match reply_to {
        Some(root) => Some(thread_root(&read_markers(repo_path, branch)?, branch, root)?.id.clone()),
        None => None,
    };
    // A plain comment is written as it always was.
    if (anchor.is_some() || root.is_some())
        && let Some(head) = branch_tip(repo_path, branch)
    {
        trailers.push((AT_TRAILER, head));
    }
    trailers.extend(root.map(|root| (REPLY_TO_TRAILER, root)));
    write_marker(
        repo_path,
        branch,
        body,
        MarkerKind::Comment,
        &trailers,
        tip.as_deref(),
        author,
    )
}

/// The comment `id` names on `branch`'s chain, when it started a thread.
fn thread_root<'a>(markers: &'a [Marker], branch: &str, id: &str) -> Result<&'a Marker, GitError> {
    check_commit_id(id)?;
    match markers.iter().find(|m| m.id == id.to_ascii_lowercase()) {
        Some(m) if m.kind == MarkerKind::Comment && m.reply_to.is_none() => Ok(m),
        Some(m) if m.kind == MarkerKind::Comment => Err(GitError::invalid(format!(
            "{id} is a reply: a thread is answered at the comment that started it"
        ))),
        Some(_) => Err(GitError::invalid(format!("{id} is not a comment"))),
        None => Err(GitError::not_found(format!(
            "there is no comment {id} on {branch:?}'s change"
        ))),
    }
}

/// Mark the thread `root` started settled, or open it again. Either is refused when the thread already is.
pub fn resolve_thread(
    repo_path: &Path,
    branch: &str,
    root: &str,
    resolved: bool,
    author: &Actor,
) -> Result<(), GitError> {
    check_branch_name(branch)?;
    let tip = change_tip(repo_path, branch)?;
    let markers = read_markers(repo_path, branch)?;
    let root = thread_root(&markers, branch, root)?.id.clone();
    if thread_resolved(&markers, &root) == resolved {
        return Err(GitError::conflict(match resolved {
            true => "this thread is already resolved",
            false => "this thread is not resolved",
        }));
    }
    let kind = if resolved {
        MarkerKind::Resolved
    } else {
        MarkerKind::Unresolved
    };
    write_marker(
        repo_path,
        branch,
        "",
        kind,
        &[(REPLY_TO_TRAILER, root)],
        tip.as_deref(),
        author,
    )
}

/// Whether the thread `root` started is resolved, by the newest of `markers` (newest first) that says.
fn thread_resolved(markers: &[Marker], root: &str) -> bool {
    markers
        .iter()
        .find(|m| {
            matches!(m.kind, MarkerKind::Resolved | MarkerKind::Unresolved) && m.reply_to.as_deref() == Some(root)
        })
        .is_some_and(|m| m.kind == MarkerKind::Resolved)
}

/// Approve `branch`'s change or ask for changes to it, as `author`. Only an open change is reviewed, by anyone,
/// whoever opened it among them: one administrator works alone. Asking for changes says what to change; an approval
/// may say nothing.
pub fn review_change(
    repo_path: &Path,
    branch: &str,
    verdict: Verdict,
    body: &str,
    author: &Actor,
) -> Result<(), GitError> {
    check_branch_name(branch)?;
    let body = body.trim();
    if verdict == Verdict::ChangesRequested && body.is_empty() {
        return Err(GitError::invalid("asking for changes needs to say what to change"));
    }
    let tip = change_tip(repo_path, branch)?;
    match read_change(repo_path, branch)? {
        Some(change) if change.state == ChangeState::Open => {}
        Some(_) => return Err(GitError::conflict(format!("{branch:?} is not open for review"))),
        None => return Err(GitError::conflict(format!("{branch:?} was never opened for review"))),
    }
    write_marker(
        repo_path,
        branch,
        body,
        MarkerKind::Verdict(verdict),
        &[],
        tip.as_deref(),
        author,
    )
}

/// One thing that happened to a change, as its timeline shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineEvent {
    /// The marker's commit. `None` for a save, whose commit is in `EventKind::Saved`.
    pub id: Option<String>,
    /// Unix seconds.
    pub time: i64,
    pub author: Actor,
    pub kind: EventKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventKind {
    Opened {
        title: String,
        description: String,
    },
    /// An open marker on top of an open change.
    Renamed {
        title: String,
        description: String,
    },
    /// An open marker on top of a closed change.
    Reopened {
        title: String,
        description: String,
    },
    Closed {
        reason: String,
    },
    Comment {
        body: String,
        /// What it is about. A reply's is its thread's.
        anchor: Option<Anchor>,
        /// The branch's head when it was written.
        at: Option<String>,
        /// The comment that started its thread, on a reply.
        reply_to: Option<String>,
        /// Whether the file holding the thread's anchor changed between the thread's start and the branch's head.
        outdated: bool,
    },
    Resolved {
        reply_to: String,
    },
    Unresolved {
        reply_to: String,
    },
    Approved {
        body: String,
    },
    ChangesRequested {
        body: String,
    },
    /// A commit on the branch that `main` does not have.
    Saved {
        commit: String,
        /// The commit it was made on: what the save changed is the difference from it.
        parent: Option<String>,
        subject: String,
    },
}

/// Everything that happened to `branch`'s change, oldest first: its markers, and the saves on the branch, in the
/// order they happened. A branch never opened for review is refused.
///
/// Commit times are whole seconds, so a save and a marker can share one. The save goes first: a change is opened
/// on what was already saved, and a comment answers what it can see.
pub fn change_timeline(repo_path: &Path, branch: &str) -> Result<Vec<TimelineEvent>, GitError> {
    check_branch_name(branch)?;
    let mut markers = read_markers(repo_path, branch)?;
    if markers.iter().all(|m| m.state().is_none()) {
        return Err(GitError::conflict(format!("{branch:?} was never opened for review")));
    }
    markers.reverse();

    // A thread's anchor, and whether it is outdated, are its root's.
    let head = branch_tip(repo_path, branch);
    let mut threads: std::collections::HashMap<String, (Option<Anchor>, bool)> = std::collections::HashMap::new();
    for root in markers
        .iter()
        .filter(|m| m.kind == MarkerKind::Comment && m.reply_to.is_none())
    {
        let outdated = match (&root.anchor, &root.at, &head) {
            (Some(anchor), Some(at), Some(head)) => changed_since(repo_path, anchor, at, head),
            _ => false,
        };
        threads.insert(root.id.clone(), (root.anchor.clone(), outdated));
    }

    let mut last_state = None;
    let marked = markers.into_iter().filter_map(|marker| {
        let kind = match marker.kind {
            MarkerKind::State(ChangeState::Open) => {
                let (title, description) = (marker.subject().to_string(), marker.description());
                match last_state {
                    None => EventKind::Opened { title, description },
                    Some(ChangeState::Open) => EventKind::Renamed { title, description },
                    Some(ChangeState::Closed) => EventKind::Reopened { title, description },
                }
            }
            MarkerKind::State(ChangeState::Closed) => EventKind::Closed {
                reason: marker.subject().to_string(),
            },
            MarkerKind::Comment => {
                let thread = marker.reply_to.as_ref().unwrap_or(&marker.id);
                let (anchor, outdated) = threads.get(thread).cloned().unwrap_or((None, false));
                EventKind::Comment {
                    body: marker.text.trim().to_string(),
                    anchor,
                    at: marker.at.clone(),
                    reply_to: marker.reply_to.clone(),
                    outdated,
                }
            }
            // One that names no thread says nothing anybody can be shown.
            MarkerKind::Resolved => EventKind::Resolved {
                reply_to: marker.reply_to.clone()?,
            },
            MarkerKind::Unresolved => EventKind::Unresolved {
                reply_to: marker.reply_to.clone()?,
            },
            MarkerKind::Verdict(Verdict::Approved) => EventKind::Approved {
                body: marker.text.trim().to_string(),
            },
            MarkerKind::Verdict(Verdict::ChangesRequested) => EventKind::ChangesRequested {
                body: marker.text.trim().to_string(),
            },
        };
        last_state = marker.state().or(last_state);
        Some(TimelineEvent {
            id: Some(marker.id),
            time: marker.time,
            author: marker.author,
            kind,
        })
    });

    let mut saved = saves(repo_path, branch)?.into_iter().peekable();
    let mut events = Vec::new();
    for event in marked {
        while let Some(save) = saved.next_if(|s| s.time <= event.time) {
            events.push(save);
        }
        events.push(event);
    }
    events.extend(saved);
    Ok(events)
}

/// Whether the file holding `anchor` differs between `at` and `head`. A commit that cannot be read counts as a
/// change: the comment can no longer be shown against what it was written about.
fn changed_since(repo_path: &Path, anchor: &Anchor, at: &str, head: &str) -> bool {
    let Ok(file) = anchor.file() else {
        return true;
    };
    let paths = [file];
    match (read_blobs(repo_path, at, &paths), read_blobs(repo_path, head, &paths)) {
        (Ok(then), Ok(now)) => then != now,
        _ => true,
    }
}

/// The commits on `branch` that `main` does not have, oldest first.
fn saves(repo_path: &Path, branch: &str) -> Result<Vec<TimelineEvent>, GitError> {
    let repo = open(repo_path)?;
    let tip = resolve(&repo, branch)?;
    let head = resolve(&repo, MAIN_BRANCH)?;
    let failed = |e: String| GitError::failed(format!("reading {branch:?}'s saves: {e}"));
    let mut saves = Vec::new();
    for info in repo
        .rev_walk([tip])
        .with_hidden([head])
        .all()
        .map_err(|e| failed(e.to_string()))?
    {
        let info = info.map_err(|e| failed(e.to_string()))?;
        let commit = repo.find_commit(info.id).map_err(|e| failed(e.to_string()))?;
        let message = commit.message_raw().map_err(|e| failed(e.to_string()))?.to_string();
        let author = commit.author().map_err(|e| failed(e.to_string()))?;
        saves.push(TimelineEvent {
            id: None,
            time: commit.time().map_err(|e| failed(e.to_string()))?.seconds,
            author: actor_of(author.name.to_string(), author.email.to_string()),
            kind: EventKind::Saved {
                commit: info.id.to_string(),
                parent: commit.parent_ids().next().map(|p| p.to_string()),
                subject: message.lines().next().unwrap_or_default().to_string(),
            },
        });
    }
    saves.reverse();
    Ok(saves)
}

/// Forget a change entirely, which is what deleting its branch means.
pub(super) fn delete_change(repo_path: &Path, branch: &str) -> Result<(), GitError> {
    check_branch_name(branch)?;
    delete_ref(&*open(repo_path)?, &change_ref(branch), None)
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::{data_with_branch, save, temp_dir};
    use super::*;

    /// Writes a comment marker for `branch` that names the commit `at`.
    pub(in super::super) fn mark_comment(repo: &Path, branch: &str, at: &str) {
        let trailers = [(AT_TRAILER, at.to_string())];
        let author = Actor::system();
        write_marker(repo, branch, "a comment", MarkerKind::Comment, &trailers, None, &author).unwrap();
    }

    #[test]
    fn a_branch_with_no_marker_has_no_change() {
        let data = data_with_branch("no-change", "work");
        assert_eq!(read_change(&repo_path(&data), "work").unwrap(), None);
    }

    #[test]
    fn opening_a_change_records_its_title_and_description() {
        let data = data_with_branch("open-change", "work");
        let repo = repo_path(&data);
        open_change(
            &repo,
            "work",
            "Keep the vendor discount field",
            "it was dropped by a filter",
            &Actor::system(),
        )
        .unwrap();

        let change = read_change(&repo, "work").unwrap().expect("a change");
        assert_eq!(change.state, ChangeState::Open);
        assert_eq!(change.title, "Keep the vendor discount field");
        assert_eq!(change.description, "it was dropped by a filter");
        assert_eq!(change.reason, "");
        assert!(change.opened > 0);
    }

    #[test]
    fn a_change_needs_a_title_and_is_opened_once() {
        let data = data_with_branch("open-twice", "work");
        let repo = repo_path(&data);
        assert!(
            open_change(&repo, "work", "   ", "", &Actor::system()).is_err(),
            "the title names the deploy"
        );
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        assert!(
            open_change(&repo, "work", "Second", "", &Actor::system()).is_err(),
            "one branch is one change"
        );
    }

    /// Closing keeps the branch and the change: no work is lost, and the reason is what the author acts on (W6).
    #[test]
    fn closing_keeps_the_title_and_records_the_reason() {
        let data = data_with_branch("close-change", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "why", &Actor::system()).unwrap();
        close_change(&repo, "work", "the filter is wanted after all", &Actor::system()).unwrap();

        let change = read_change(&repo, "work").unwrap().unwrap();
        assert_eq!(change.state, ChangeState::Closed);
        assert_eq!(change.reason, "the filter is wanted after all");
        assert_eq!(change.title, "Keep the vendor discount field", "a reason is not a name");
        assert!(branch_exists(&repo, "work").unwrap(), "the branch stays");
    }

    /// A reason is encouraged and never required, and git has no empty commit message.
    #[test]
    fn a_change_closed_without_a_reason_says_so() {
        let data = data_with_branch("close-no-reason", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "", &Actor::system()).unwrap();
        close_change(&repo, "work", "  ", &Actor::system()).unwrap();
        assert_eq!(read_change(&repo, "work").unwrap().unwrap().reason, NO_REASON);
    }

    #[test]
    fn a_closed_change_reopens_under_the_same_title() {
        let data = data_with_branch("reopen", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "why", &Actor::system()).unwrap();
        close_change(&repo, "work", "not yet", &Actor::system()).unwrap();
        open_change(&repo, "work", "Keep the vendor discount field", "why", &Actor::system()).unwrap();

        let change = read_change(&repo, "work").unwrap().unwrap();
        assert_eq!(change.state, ChangeState::Open);
        assert_eq!(change.reason, "", "reopening clears the reason");
    }

    #[test]
    fn closing_needs_something_open() {
        let data = data_with_branch("close-unopened", "work");
        assert!(close_change(&repo_path(&data), "work", "why", &Actor::system()).is_err());
    }

    /// A marker moves its own ref and nothing else: an editor saving on the branch is not interrupted by somebody
    /// opening the change.
    #[test]
    fn a_marker_does_not_move_the_branch() {
        let data = data_with_branch("marker-off-branch", "work");
        let repo = repo_path(&data);
        let before = main_head(&repo);
        let tip = branch_tip(&repo, "work");

        open_change(&repo, "work", "Keep the vendor discount field", "", &Actor::system()).unwrap();

        assert_eq!(branch_tip(&repo, "work"), tip);
        assert_eq!(main_head(&repo), before);
        let listed = list_branches(&repo).unwrap();
        assert!(
            listed.iter().all(|b| b.name != "refs/smeltr/changes/work"),
            "a marker is not a branch"
        );
    }

    #[test]
    fn deleting_a_branch_forgets_its_change() {
        let data = data_with_branch("delete-with-change", "parked");
        let repo = repo_path(&data);
        open_change(&repo, "parked", "Something", "", &Actor::system()).unwrap();
        delete_branch(&data, "parked", None).unwrap();

        create_branch(&data, "parked", None).unwrap();
        assert_eq!(
            read_change(&repo, "parked").unwrap(),
            None,
            "a new branch of the same name does not inherit the old change"
        );
    }

    #[test]
    fn retitling_changes_the_title_and_description() {
        let data = data_with_branch("retitle", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "why", &Actor::system()).unwrap();

        retitle_change(
            &repo,
            "work",
            Some("Retain the vendor discount field".into()),
            Some("renamed for clarity".into()),
            &Actor::system(),
        )
        .unwrap();

        let change = read_change(&repo, "work").unwrap().unwrap();
        assert_eq!(change.state, ChangeState::Open);
        assert_eq!(change.title, "Retain the vendor discount field");
        assert_eq!(change.description, "renamed for clarity");
    }

    #[test]
    fn retitling_sets_and_clears_the_description() {
        let data = data_with_branch("retitle-description", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "", &Actor::system()).unwrap();

        retitle_change(
            &repo,
            "work",
            Some("Keep the vendor discount field".into()),
            Some("now it has one".into()),
            &Actor::system(),
        )
        .unwrap();
        assert_eq!(
            read_change(&repo, "work").unwrap().unwrap().description,
            "now it has one"
        );

        retitle_change(
            &repo,
            "work",
            Some("Keep the vendor discount field".into()),
            Some("".into()),
            &Actor::system(),
        )
        .unwrap();
        assert_eq!(read_change(&repo, "work").unwrap().unwrap().description, "");
    }

    #[test]
    fn retitling_keeps_what_is_left_out() {
        let data = data_with_branch("retitle-left-out", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First title", "why", &Actor::system()).unwrap();

        retitle_change(&repo, "work", Some("Second title".into()), None, &Actor::system()).unwrap();
        let change = read_change(&repo, "work").unwrap().unwrap();
        assert_eq!(
            (change.title.as_str(), change.description.as_str()),
            ("Second title", "why")
        );

        retitle_change(&repo, "work", None, Some("because".into()), &Actor::system()).unwrap();
        let change = read_change(&repo, "work").unwrap().unwrap();
        assert_eq!(
            (change.title.as_str(), change.description.as_str()),
            ("Second title", "because")
        );

        let err = retitle_change(&repo, "work", Some(" ".into()), None, &Actor::system()).unwrap_err();
        assert!(err.to_string().contains("a change needs a title"), "{err}");
    }

    #[test]
    fn retitling_needs_an_open_change() {
        let data = data_with_branch("retitle-guard", "work");
        let repo = repo_path(&data);
        let err = retitle_change(
            &repo,
            "work",
            Some("New title".into()),
            Some("".into()),
            &Actor::system(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("was never opened for review"), "{err}");

        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        close_change(&repo, "work", "not yet", &Actor::system()).unwrap();
        let err = retitle_change(
            &repo,
            "work",
            Some("New title".into()),
            Some("".into()),
            &Actor::system(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("is not open for review"), "{err}");
    }

    /// `opened` comes from the newest *open* marker (`read_change`), and a rename writes one: it is not pinned
    /// to when the change was first opened, it moves to when it was last (re)titled.
    #[test]
    fn renaming_does_not_reopen_the_change() {
        let data = data_with_branch("retitle-opened", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First title", "", &Actor::system()).unwrap();
        let opened_first = read_change(&repo, "work").unwrap().unwrap().opened;

        // Commit times are unix seconds: without the gap a rename lands in the same second, and a moved
        // `opened` would be indistinguishable from one that stayed put.
        std::thread::sleep(std::time::Duration::from_millis(1100));
        retitle_change(
            &repo,
            "work",
            Some("Second title".into()),
            Some("".into()),
            &Actor::system(),
        )
        .unwrap();

        let change = read_change(&repo, "work").unwrap().unwrap();
        assert_eq!(change.state, ChangeState::Open);
        assert_eq!(change.title, "Second title");
        assert_eq!(change.opened, opened_first, "a rename is not a new opening");
        assert!(change.updated > change.opened, "but it is an update");
    }

    /// A comment with no anchor and no thread, as the timeline shows one.
    fn plain(body: impl Into<String>) -> EventKind {
        EventKind::Comment {
            body: body.into(),
            anchor: None,
            at: None,
            reply_to: None,
            outdated: false,
        }
    }

    /// The marker commit's whole message, newest first.
    fn marker_messages(repo: &Path, branch: &str) -> Vec<String> {
        let repo = open(repo).unwrap();
        let tip = repo
            .find_reference(&change_ref(branch))
            .unwrap()
            .into_fully_peeled_id()
            .unwrap();
        repo.rev_walk([tip.detach()])
            .first_parent_only()
            .all()
            .unwrap()
            .map(|info| {
                let commit = repo.find_commit(info.unwrap().id).unwrap();
                commit.message_raw().unwrap().to_string()
            })
            .collect()
    }

    fn comments(repo: &Path, branch: &str) -> Vec<TimelineEvent> {
        change_timeline(repo, branch)
            .unwrap()
            .into_iter()
            .filter(|e| matches!(e.kind, EventKind::Comment { .. }))
            .collect()
    }

    fn pipeline_anchor(step: Option<&str>) -> Anchor {
        Anchor::Object {
            scope: "shared".into(),
            section: "pipelines".into(),
            id: "Orders West".into(),
            step: step.map(str::to_string),
        }
    }

    /// The message a plain comment is written with, byte for byte: older builds read it, and so must this one.
    #[test]
    fn a_plain_comment_is_written_as_it_always_was() {
        let data = data_with_branch("comment-bytes", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        comment_on_change(&repo, "work", "looks right", None, None, &Actor::system()).unwrap();
        assert_eq!(
            marker_messages(&repo, "work")[0],
            "looks right\n\nSmeltr-Change: comment\n"
        );
    }

    /// An anchor goes in the last paragraph, above the kind, and comes back as it went in -- a name with a space in
    /// it included.
    #[test]
    fn an_anchored_comment_round_trips() {
        let data = data_with_branch("comment-anchor", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        let head = branch_tip(&repo, "work").unwrap();
        let anchors = [
            pipeline_anchor(None),
            pipeline_anchor(Some("e 1")),
            Anchor::Line {
                path: "shared/sources.json".into(),
                line: 3,
            },
        ];
        for anchor in &anchors {
            comment_on_change(
                &repo,
                "work",
                "about this",
                Some(anchor.clone()),
                None,
                &Actor::system(),
            )
            .unwrap();
        }
        assert_eq!(
            marker_messages(&repo, "work")[1],
            format!(
                "about this\n\nSmeltr-Anchor: object shared pipelines Orders%20West e%201\nSmeltr-At: {head}\n\
                 Smeltr-Change: comment\n"
            )
        );
        let read: Vec<EventKind> = comments(&repo, "work").into_iter().map(|e| e.kind).collect();
        let expected: Vec<EventKind> = anchors
            .into_iter()
            .map(|anchor| EventKind::Comment {
                body: "about this".into(),
                anchor: Some(anchor),
                at: Some(head.clone()),
                reply_to: None,
                outdated: false,
            })
            .collect();
        assert_eq!(read, expected);
    }

    #[test]
    fn a_trailer_word_decodes_only_whole_escapes() {
        assert_eq!(decoded("Orders%20West").as_deref(), Some("Orders West"));
        assert_eq!(decoded("%+5"), None);
    }

    #[test]
    fn an_anchor_that_names_nothing_is_refused() {
        let data = data_with_branch("comment-anchor-bad", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        let refused = [
            Anchor::Object {
                scope: "../x".into(),
                section: "pipelines".into(),
                id: "p".into(),
                step: None,
            },
            Anchor::Object {
                scope: "shared".into(),
                section: "system".into(),
                id: "p".into(),
                step: None,
            },
            Anchor::Line {
                path: "shared/routes.json".into(),
                line: 0,
            },
        ];
        for anchor in refused {
            comment_on_change(&repo, "work", "x", Some(anchor.clone()), None, &Actor::system())
                .expect_err(&format!("{anchor:?}"));
        }
        assert!(comments(&repo, "work").is_empty());
    }

    /// The trailers are the paragraph the server writes after the body, so a body ending in one that looks like
    /// trailers is still body.
    #[test]
    fn a_trailer_in_the_body_stays_body() {
        let data = data_with_branch("comment-forged", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        let forged = "hello\n\nSmeltr-Anchor: line shared/routes.json 1\nSmeltr-Reply-To: 0123456789012345678901234567890123456789";
        comment_on_change(&repo, "work", forged, None, None, &Actor::system()).unwrap();
        comment_on_change(
            &repo,
            "work",
            forged,
            Some(pipeline_anchor(None)),
            None,
            &Actor::system(),
        )
        .unwrap();

        let read = comments(&repo, "work");
        assert_eq!(read[0].kind, plain(forged));
        let EventKind::Comment {
            body, anchor, reply_to, ..
        } = &read[1].kind
        else {
            panic!()
        };
        assert_eq!(
            (body.as_str(), anchor, reply_to),
            (forged, &Some(pipeline_anchor(None)), &None)
        );
    }

    /// A reply is about what its thread is about, and is outdated when its thread is.
    #[test]
    fn a_reply_inherits_its_thread() {
        let data = data_with_branch("comment-reply", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        let anchor = Anchor::Line {
            path: "sources.json".into(),
            line: 1,
        };
        comment_on_change(&repo, "work", "why?", Some(anchor.clone()), None, &Actor::system()).unwrap();
        let root = comments(&repo, "work")[0].id.clone().unwrap();
        comment_on_change(&repo, "work", "because", None, Some(&root), &Actor::system()).unwrap();
        save(&data, "work", &[("sources.json", "[]")], "drop the source");

        let read = comments(&repo, "work");
        let EventKind::Comment {
            anchor: got,
            reply_to,
            outdated,
            ..
        } = &read[1].kind
        else {
            panic!()
        };
        assert_eq!(
            (got, reply_to.as_deref(), *outdated),
            (&Some(anchor), Some(root.as_str()), true)
        );
        assert!(matches!(read[0].kind, EventKind::Comment { outdated: true, .. }));
    }

    #[test]
    fn a_reply_answers_a_comment_that_started_a_thread() {
        let data = data_with_branch("comment-reply-bad", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        comment_on_change(&repo, "work", "why?", None, None, &Actor::system()).unwrap();
        let root = comments(&repo, "work")[0].id.clone().unwrap();
        comment_on_change(&repo, "work", "because", None, Some(&root), &Actor::system()).unwrap();
        let reply = comments(&repo, "work")[1].id.clone().unwrap();
        let opened = change_timeline(&repo, "work")
            .unwrap()
            .into_iter()
            .find_map(|e| match e.kind {
                EventKind::Opened { .. } => e.id,
                _ => None,
            });

        let to_reply = comment_on_change(&repo, "work", "x", None, Some(&reply), &Actor::system()).unwrap_err();
        assert!(to_reply.to_string().contains("is a reply"), "{to_reply}");
        let to_open = comment_on_change(&repo, "work", "x", None, opened.as_deref(), &Actor::system()).unwrap_err();
        assert!(to_open.to_string().contains("is not a comment"), "{to_open}");
        let unknown = "0123456789012345678901234567890123456789";
        let to_nothing = comment_on_change(&repo, "work", "x", None, Some(unknown), &Actor::system()).unwrap_err();
        assert!(to_nothing.to_string().contains("there is no comment"), "{to_nothing}");
        let anchored = comment_on_change(
            &repo,
            "work",
            "x",
            Some(pipeline_anchor(None)),
            Some(&root),
            &Actor::system(),
        );
        assert!(anchored.unwrap_err().to_string().contains("takes no anchor"));
        assert_eq!(comments(&repo, "work").len(), 2, "nothing was written");
    }

    /// Outdated is the anchor's own file changing, not any save at all.
    #[test]
    fn a_comment_is_outdated_by_a_save_to_its_file_only() {
        let data = temp_dir("comment-outdated");
        save(
            &data,
            "work",
            &[
                ("shared/sources.json", "[]"),
                ("shared/pipelines/orders-west.json", "{}"),
            ],
            "seed",
        );
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        comment_on_change(
            &repo,
            "work",
            "this one",
            Some(pipeline_anchor(Some("e"))),
            None,
            &Actor::system(),
        )
        .unwrap();
        let outdated = || match &comments(&repo, "work")[0].kind {
            EventKind::Comment { outdated, .. } => *outdated,
            _ => unreachable!(),
        };
        assert!(!outdated());
        save(&data, "work", &[("shared/sources.json", "[ ]")], "another file");
        assert!(!outdated(), "a save to another file");
        save(
            &data,
            "work",
            &[("shared/pipelines/orders-west.json", "{ }")],
            "its file",
        );
        assert!(outdated(), "a save to the pipeline's own file");
    }

    #[test]
    fn a_thread_is_resolved_and_reopened() {
        let data = data_with_branch("thread-resolve", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        comment_on_change(&repo, "work", "why?", None, None, &Actor::system()).unwrap();
        let root = comments(&repo, "work")[0].id.clone().unwrap();
        comment_on_change(&repo, "work", "because", None, Some(&root), &Actor::system()).unwrap();
        let reply = comments(&repo, "work")[1].id.clone().unwrap();

        let not_yet = resolve_thread(&repo, "work", &root, false, &Actor::system()).unwrap_err();
        assert!(not_yet.to_string().contains("not resolved"), "{not_yet}");
        resolve_thread(&repo, "work", &root, true, &Actor::system()).unwrap();
        let again = resolve_thread(&repo, "work", &root, true, &Actor::system()).unwrap_err();
        assert!(again.to_string().contains("already resolved"), "{again}");
        resolve_thread(&repo, "work", &root, false, &Actor::system()).unwrap();
        assert!(
            resolve_thread(&repo, "work", &reply, true, &Actor::system()).is_err(),
            "a reply is no thread"
        );
        let unknown = "0123456789012345678901234567890123456789";
        assert!(resolve_thread(&repo, "work", unknown, true, &Actor::system()).is_err());

        assert_eq!(
            marker_messages(&repo, "work")[1],
            format!("Smeltr-Reply-To: {root}\nSmeltr-Change: resolved\n")
        );
        let kinds: Vec<EventKind> = change_timeline(&repo, "work")
            .unwrap()
            .into_iter()
            .map(|e| e.kind)
            .filter(|k| matches!(k, EventKind::Resolved { .. } | EventKind::Unresolved { .. }))
            .collect();
        assert_eq!(
            kinds,
            [
                EventKind::Resolved { reply_to: root.clone() },
                EventKind::Unresolved { reply_to: root.clone() }
            ]
        );
        assert_eq!(
            read_change(&repo, "work").unwrap().unwrap().state,
            ChangeState::Open,
            "a thread moves no state"
        );
    }

    #[test]
    fn a_comment_lands_on_an_open_or_a_closed_change() {
        let data = data_with_branch("comment", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "", &Actor::system()).unwrap();
        comment_on_change(&repo, "work", "looks right", None, None, &Actor::system()).unwrap();
        close_change(&repo, "work", "not yet", &Actor::system()).unwrap();
        comment_on_change(&repo, "work", "why not?", None, None, &Actor::system()).unwrap();

        let comments: Vec<EventKind> = change_timeline(&repo, "work")
            .unwrap()
            .into_iter()
            .map(|e| e.kind)
            .filter(|k| matches!(k, EventKind::Comment { .. }))
            .collect();
        assert_eq!(comments, vec![plain("looks right"), plain("why not?"),]);
    }

    #[test]
    fn a_comment_needs_a_body_and_an_opened_change() {
        let data = data_with_branch("comment-guard", "work");
        let repo = repo_path(&data);
        let err = comment_on_change(&repo, "work", "hello", None, None, &Actor::system()).unwrap_err();
        assert!(err.to_string().contains("was never opened for review"), "{err}");
        assert_eq!(read_change(&repo, "work").unwrap(), None, "and nothing was written");

        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        assert!(comment_on_change(&repo, "work", " \n ", None, None, &Actor::system()).is_err());
    }

    /// A comment is said about a change and moves nothing `read_change` folds.
    #[test]
    fn a_comment_leaves_the_change_as_it_was() {
        let data = data_with_branch("comment-fold", "work");
        let repo = repo_path(&data);
        let author = Actor::account("u-ann", "Ann");
        open_change(&repo, "work", "Keep the vendor discount field", "why", &author).unwrap();
        let before = read_change(&repo, "work").unwrap().unwrap();

        // A comment in the same second would leave `updated` alone even if it counted.
        std::thread::sleep(std::time::Duration::from_millis(1100));
        comment_on_change(&repo, "work", "first line\nsecond line", None, None, &Actor::system()).unwrap();
        assert_eq!(read_change(&repo, "work").unwrap().unwrap(), before);

        close_change(&repo, "work", "not yet", &author).unwrap();
        let closed = read_change(&repo, "work").unwrap().unwrap();
        comment_on_change(&repo, "work", "noted", None, None, &Actor::system()).unwrap();
        assert_eq!(read_change(&repo, "work").unwrap().unwrap(), closed);
    }

    /// A commit signed for a request records it, as a security event does: the gate then owes it nothing.
    #[test]
    fn a_signed_commit_marks_its_request_recorded() {
        let data = data_with_branch("signed-recorded", "work");
        let repo = repo_path(&data);
        let author = Actor {
            recorded: crate::leader::store::Recorded::armed(),
            ..Actor::account("u-ann", "Ann")
        };
        assert!(!author.recorded.is_marked());
        open_change(&repo, "work", "Keep the vendor discount field", "why", &author).unwrap();
        assert!(author.recorded.is_marked());
    }

    #[test]
    fn a_comment_keeps_every_line_it_was_written_with() {
        let data = data_with_branch("comment-lines", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();
        let body = "Two things:\n\n- the filter\n- the field\nSmeltr-Change: open";
        comment_on_change(&repo, "work", body, None, None, &Actor::system()).unwrap();

        let timeline = change_timeline(&repo, "work").unwrap();
        assert_eq!(
            timeline.last().unwrap().kind,
            plain(body),
            "a trailer-shaped line inside the body is not the trailer"
        );
        assert_eq!(read_change(&repo, "work").unwrap().unwrap().title, "First");
    }

    fn ann() -> Actor {
        Actor::account("u-ann", "Ann")
    }

    fn bob() -> Actor {
        Actor::account("u-bob", "Bob")
    }

    fn verdicts(repo: &Path, branch: &str) -> Vec<EventKind> {
        change_timeline(repo, branch)
            .unwrap()
            .into_iter()
            .map(|e| e.kind)
            .filter(|k| matches!(k, EventKind::Approved { .. } | EventKind::ChangesRequested { .. }))
            .collect()
    }

    #[test]
    fn verdicts_land_on_an_open_change_in_order() {
        let data = data_with_branch("review", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "", &ann()).unwrap();
        review_change(&repo, "work", Verdict::ChangesRequested, " rename the field \n", &bob()).unwrap();
        review_change(&repo, "work", Verdict::Approved, "good now", &bob()).unwrap();

        assert_eq!(
            verdicts(&repo, "work"),
            vec![
                EventKind::ChangesRequested {
                    body: "rename the field".into()
                },
                EventKind::Approved {
                    body: "good now".into()
                },
            ]
        );
        let last = change_timeline(&repo, "work").unwrap().pop().unwrap();
        assert_eq!(last.author, bob());
    }

    #[test]
    fn an_approval_with_nothing_said_round_trips() {
        let data = data_with_branch("review-empty", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &ann()).unwrap();
        review_change(&repo, "work", Verdict::Approved, "  ", &bob()).unwrap();
        assert_eq!(
            verdicts(&repo, "work"),
            vec![EventKind::Approved { body: String::new() }]
        );
    }

    #[test]
    fn a_verdict_needs_an_open_change() {
        let data = data_with_branch("review-guard", "work");
        let repo = repo_path(&data);
        let err = review_change(&repo, "work", Verdict::Approved, "", &bob()).unwrap_err();
        assert!(err.to_string().contains("was never opened for review"), "{err}");
        assert_eq!(read_change(&repo, "work").unwrap(), None, "and nothing was written");

        open_change(&repo, "work", "First", "", &ann()).unwrap();
        close_change(&repo, "work", "not yet", &ann()).unwrap();
        let err = review_change(&repo, "work", Verdict::Approved, "", &bob()).unwrap_err();
        assert!(err.to_string().contains("is not open for review"), "{err}");
        assert_eq!(verdicts(&repo, "work"), vec![]);
    }

    #[test]
    fn whoever_opened_a_change_may_review_it() {
        let data = data_with_branch("review-self", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &ann()).unwrap();
        review_change(&repo, "work", Verdict::Approved, "", &ann()).unwrap();
        review_change(&repo, "work", Verdict::Approved, "", &bob()).unwrap();
        assert_eq!(verdicts(&repo, "work").len(), 2, "each is recorded");
    }

    #[test]
    fn asking_for_changes_says_what_to_change() {
        let data = data_with_branch("review-body", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &ann()).unwrap();
        let err = review_change(&repo, "work", Verdict::ChangesRequested, " \n ", &bob()).unwrap_err();
        assert!(err.to_string().contains("what to change"), "{err}");
        assert_eq!(verdicts(&repo, "work"), vec![]);
    }

    /// A verdict is said about a change and moves nothing `read_change` folds, nor what the timeline calls the
    /// open marker after it.
    #[test]
    fn a_verdict_leaves_the_change_as_it_was() {
        let data = data_with_branch("review-fold", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Keep the vendor discount field", "why", &ann()).unwrap();
        let before = read_change(&repo, "work").unwrap().unwrap();

        // A verdict in the same second would leave `updated` alone even if it counted.
        std::thread::sleep(std::time::Duration::from_millis(1100));
        review_change(&repo, "work", Verdict::ChangesRequested, "rename it", &bob()).unwrap();
        review_change(&repo, "work", Verdict::Approved, "", &bob()).unwrap();
        assert_eq!(read_change(&repo, "work").unwrap().unwrap(), before);

        retitle_change(&repo, "work", Some("Renamed".into()), Some("".into()), &ann()).unwrap();
        assert!(matches!(
            change_timeline(&repo, "work").unwrap().last().unwrap().kind,
            EventKind::Renamed { .. }
        ));
    }

    /// Opened, saved, commented on, renamed, closed and reopened: each where it happened, by who did it.
    #[test]
    fn a_timeline_is_every_marker_and_save_in_order() {
        let data = data_with_branch("timeline", "work");
        let repo = repo_path(&data);
        let ann = Actor::account("u-ann", "Ann");
        let bob = Actor::account("u-bob", "Bob");
        // A save and a marker in the same second go save first; the gaps keep each where it was written.
        let tick = || std::thread::sleep(std::time::Duration::from_millis(1100));
        tick();
        open_change(&repo, "work", "First title", "why", &ann).unwrap();
        tick();
        let second = save(&data, "work", &[("sources.json", "[]")], "drop the source\n\nbody");
        tick();
        comment_on_change(&repo, "work", "is that right?", None, None, &bob).unwrap();
        retitle_change(&repo, "work", Some("Second title".into()), Some("".into()), &ann).unwrap();
        close_change(&repo, "work", "", &bob).unwrap();
        open_change(&repo, "work", "Second title", "again", &ann).unwrap();

        let timeline = change_timeline(&repo, "work").unwrap();
        let first = log(&repo, "work", 2).unwrap().pop().unwrap().commit;
        let left_at = main_head(&repo);
        let kinds: Vec<EventKind> = timeline.iter().map(|e| e.kind.clone()).collect();
        assert_eq!(
            kinds,
            vec![
                EventKind::Saved {
                    commit: first.clone(),
                    parent: left_at,
                    subject: "edit sources".into()
                },
                EventKind::Opened {
                    title: "First title".into(),
                    description: "why".into()
                },
                EventKind::Saved {
                    commit: second,
                    parent: Some(first),
                    subject: "drop the source".into()
                },
                plain("is that right?"),
                EventKind::Renamed {
                    title: "Second title".into(),
                    description: String::new()
                },
                EventKind::Closed {
                    reason: NO_REASON.into()
                },
                EventKind::Reopened {
                    title: "Second title".into(),
                    description: "again".into()
                },
            ]
        );
        let authors: Vec<&str> = timeline.iter().map(|e| e.author.display_name.as_str()).collect();
        assert_eq!(authors[1..], ["Ann", "smeltr-leader", "Bob", "Ann", "Bob", "Ann"]);
        assert_eq!(timeline[3].author.id, "u-bob");
        assert!(timeline.windows(2).all(|w| w[0].time <= w[1].time), "oldest first");
    }

    #[test]
    fn a_change_never_opened_has_no_timeline() {
        let data = data_with_branch("timeline-unopened", "work");
        let err = change_timeline(&repo_path(&data), "work").unwrap_err();
        assert!(err.to_string().contains("was never opened for review"), "{err}");
    }

    /// A title is somebody's prose and the trailer is the last line, so a title that looks like one must not be able
    /// to say what state the change is in.
    #[test]
    fn a_title_cannot_forge_the_state_trailer() {
        let data = data_with_branch("forged-trailer", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "Innocent\n\nSmeltr-Change: closed", "", &Actor::system()).unwrap();

        let change = read_change(&repo, "work").unwrap().unwrap();
        assert_eq!(change.state, ChangeState::Open, "the trailer we wrote is the last line");
        assert_eq!(change.title, "Innocent", "and the subject is still the first");
    }

    /// Deciding what to write and writing it are one operation: a marker built against a chain that has since moved
    /// is refused rather than landing on top of whatever arrived in between.
    #[test]
    fn a_marker_written_against_a_stale_chain_is_refused() {
        let data = data_with_branch("marker-stale", "work");
        let repo = repo_path(&data);
        open_change(&repo, "work", "First", "", &Actor::system()).unwrap();

        // What a caller that read the chain before that open would have written.
        let stale = write_marker(
            &repo,
            "work",
            "Second",
            MarkerKind::State(ChangeState::Open),
            &[],
            None,
            &Actor::system(),
        );
        let err = stale.expect_err("the chain moved");
        assert!(err.to_string().contains("read it again"), "{err}");
        assert_eq!(
            read_change(&repo, "work").unwrap().unwrap().title,
            "First",
            "and the chain still holds what did land"
        );
    }
}
