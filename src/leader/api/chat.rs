//! A person's conversations with their own AI agent (`leader::agent`), and the turns that run in them.
//!
//! A message starts a turn in the background and answers `202`; the GUI reads the conversation until the turn
//! ends. Each call the agent makes is a request into the leader's own router, carrying the person's session and
//! [`ByAgent`], so the gate judges it as the person's, narrowed to what they let their agent use. The session's
//! token is held in memory for the turn and never stored.
//!
//! A conversation is its person's alone: anyone else's reads as not there. An agent reaches only the conversation
//! it works in, and only to read it.

use crate::sync::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::{Json, Router};
use futures_util::FutureExt;
use serde_json::{Value, json};

use crate::core::time::now_millis;
use crate::leader::access::ByAgent;
use crate::leader::agent::{self, Answer, ApiCall, Ended, Host, Instructions};
use crate::leader::blocking;
use crate::leader::docs::snippet;
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::model::{self, Effort, Fresh, Page, Said, Settings, Turn};
use crate::leader::store::{Actor, ConversationRecord, StoreError};

use crate::leader::api::accounts::{store_call, unavailable};
use crate::leader::api::agent_catalog::CATALOG;
use crate::leader::api::agents::{AGENTS_ARE_OFF, TURN_AGENTS_ON, agents_are_on};
use crate::leader::api::gate::{Auth, CSRF_HEADER, presented_key, presented_token};
use crate::leader::api::route_list::{Methods, Routes, refusing};

const NOT_YOUR_CONVERSATION: &str =
    "Your account has no conversation with this ID. Look it up in `GET /api/agent/conversations`.";
const STILL_ANSWERING: &str = "The agent is still answering. Wait until `running` is false in `GET \
                               /api/agent/conversations/{id}`. To make it end sooner, stop the agent with `POST \
                               /api/agent/conversations/{id}/stop`.";

pub(crate) fn routes() -> Routes<Auth> {
    Routes::new()
        .route(
            "/api/agent/conversations",
            Methods::new()
                .get(
                    "List your conversations with your AI agent",
                    "The conversation with the newest message comes first. The answer has only your \
                     own conversations. Each account has its own AI agent. If a script sends a key, \
                     these are the conversations of the key account, not yours.\n\n\
                     By default, the leader deletes a conversation 90 days after its last message. \
                     An administrator can change the number of days as `keepDays` in `PUT \
                     /api/settings/agent`.",
                    refusing!(list, 409 => TURN_AGENTS_ON),
                )
                .post(
                    "Start a conversation with your AI agent",
                    "The status of the answer is 202, and `id` is the new conversation's ID. The \
                     agent has not answered yet. Send `GET /api/agent/conversations/{id}` until \
                     `running` is false, and then read the agent's answer there.\n\n\
                     What the agent may do is in `GET /api/me/agent-permissions`. If a script sends \
                     a key, set the permissions with the same key, because they belong to the key \
                     account.\n\n\
                     To choose a model, send an `id` from `GET /api/agent/models` as `model`, and \
                     one of its `efforts` as `effort`. `page` tells the agent which page of the GUI \
                     you are on, so a script leaves it out.",
                    refusing!(start, 409 => TURN_AGENTS_ON),
                )
                .succeeds(202),
        )
        .route(
            "/api/agent/conversations/{id}",
            Methods::new()
                .get(
                    "Read a conversation with an AI agent",
                    "If `running` is true, the agent is still answering. After that, `ended` is \
                     `answered`, `stopped` or `rounds`. `rounds` means that the agent stopped \
                     because it had made too many requests for one message. To let it go on, send \
                     another message.\n\n\
                     If `ended` is null, `error` says why the answer failed. If both are null, the \
                     leader has restarted since then, so check `items` for the answer.\n\n\
                     Without query fields, `items` has the whole conversation. Each item says in \
                     `turn` which turn it is from, counted from 0. To get only what is new, send \
                     the last `turns` you got as `since`.\n\n\
                     To read a range, send `from` and `to`. `to` is the turn to stop before. With \
                     only `from`, you get that one turn. With only `to`, you get every turn before \
                     it.\n\n\
                     To search, send `q`. The answer has a `snippet` of each item that contains \
                     every word of `q`, for the newest 20 matches, and `found` is how many items \
                     match. To search only some of the turns, send `from` or `to` as well. To read \
                     older matches, use `skip` to specify how many of the newest matches to skip.\n\n\
                     An agent can read only the conversation it works in. It sends `this` as the \
                     ID, and at least one of `from`, `to` and `q`.",
                    refusing!(read, 404 => NOT_YOUR_CONVERSATION, 409 => TURN_AGENTS_ON),
                )
                .delete(
                    "Delete a conversation with your AI agent",
                    "You cannot undo this. If the agent is still answering, it stops.",
                    refusing!(delete, 404 => NOT_YOUR_CONVERSATION, 409 => TURN_AGENTS_ON),
                ),
        )
        .route(
            "/api/agent/conversations/{id}/messages",
            Methods::new()
                .post(
                    "Send your AI agent another message",
                    "The status of the answer is 202, and the agent has not answered yet. Send `GET \
                     /api/agent/conversations/{id}` until `running` is false.\n\n\
                     If you leave out `model` and `effort`, the agent uses those of its last \
                     answer.",
                    refusing! { add_message,
                        404 => NOT_YOUR_CONVERSATION,
                        409 => STILL_ANSWERING,
                        409 => TURN_AGENTS_ON,
                    },
                )
                .succeeds(202),
        )
        .route(
            "/api/agent/conversations/{id}/stop",
            Methods::new().post(
                "Stop your AI agent's answer",
                "The agent stops before its next step, so it can still finish the request it is \
                     making. Send `GET /api/agent/conversations/{id}` until `running` is false. If \
                     the agent is not answering, nothing changes.",
                refusing!(stop, 404 => NOT_YOUR_CONVERSATION, 409 => TURN_AGENTS_ON),
            ),
        )
        .route(
            "/api/agent/conversations/{id}/context",
            Methods::new()
                .post(
                    "Make your AI agent forget a conversation",
                    "From now on, the agent does not read what was said before in this \
                     conversation. If `summarize` is true, it reads a summary of it instead. You \
                     can still read the whole conversation.\n\n\
                     The status of the answer is 202. Send `GET /api/agent/conversations/{id}` \
                     until `running` is false.",
                    refusing! { context,
                        404 => NOT_YOUR_CONVERSATION,
                        409 => STILL_ANSWERING,
                        409 => "Nothing was said since the agent last forgot or summarized the conversation, so there \
                            is nothing to forget.",
                        409 => TURN_AGENTS_ON,
                    },
                )
                .succeeds(202),
        )
        .route(
            "/api/agent/models",
            Methods::new().get(
                "List the models that your AI agent can use",
                "The leader asks the provider for the list. `default` is the model that an \
                     administrator set. A new conversation uses it unless you choose another. \
                     `efforts` and `contextTokens` are there only if the provider reports them.",
                refusing! { models,
                    409 => TURN_AGENTS_ON,
                    502 => "The provider did not send the list. Read `errors`. An administrator can check the \
                        provider in `GET /api/settings/agent`.",
                },
            ),
        )
}

/// The most of a request's answer read back from the router. Far beyond any JSON answer the API gives; the model
/// reads only [`agent::MAX_RESULT`] of it.
const MAX_ANSWER: usize = 4 * 1024 * 1024;

/// The most of the first message a conversation's title takes.
const TITLE_CHARS: usize = 80;

/// How often conversations nobody has added to are looked for.
const SWEEP_EVERY: std::time::Duration = std::time::Duration::from_secs(60 * 60);

const NO_CONVERSATION: &str = "there is no such conversation";

/// What the agent calls the conversation it works in, in place of its id.
const THIS: &str = "this";

/// The most bytes of an item a search hit quotes on each side of the first word it matched.
const SNIPPET: usize = 150;
/// The most hits one search answers with.
pub(crate) const SEARCH_HITS: usize = 20;

/// The turns running now, and the router their calls go through.
#[derive(Default)]
pub struct Chats {
    router: OnceLock<Router>,
    /// Each conversation's [`Slot`], by its id. Held only to find or add one.
    slots: Mutex<HashMap<String, Slot>>,
    /// Held from reading the stored agent settings to writing new ones, so an API key is only ever kept with the
    /// endpoint it was saved for. A save holds it while it asks the endpoint, so these settings have a lock of their
    /// own, and a slow endpoint delays no change to other settings.
    pub(crate) settings_writes: tokio::sync::Mutex<()>,
}

/// A conversation's run, under a lock of its own. The lock is held around every reach into the conversation's turns
/// as well, so the two are only ever seen and changed together; the store's own lock is taken inside it, never
/// around it. The hourly sweep deletes without it: what it takes has had nothing added for days.
type Slot = Arc<Mutex<Option<Run>>>;

/// `slot`'s run, held.
fn hold(slot: &Slot) -> crate::sync::MutexGuard<'_, Option<Run>> {
    slot.lock()
}

impl Chats {
    /// The composed router, gate and all, that a turn's calls go through. Set once it is built: the chat routes are
    /// part of it.
    pub fn serve(&self, router: Router) {
        let _ = self.router.set(router);
    }

    fn slots(&self) -> crate::sync::MutexGuard<'_, HashMap<String, Slot>> {
        self.slots.lock()
    }

    /// Conversation `id`'s slot, made the first time it is asked for.
    fn slot(&self, id: &str) -> Slot {
        self.slots().entry(id.to_string()).or_default().clone()
    }

    /// Whether a turn runs in conversation `id`.
    fn running(&self, id: &str) -> bool {
        let slot = self.slots().get(id).cloned();
        slot.is_some_and(|slot| hold(&slot).as_ref().is_some_and(|r| r.running))
    }
}

/// A conversation's turn: the one running, or how the last one this leader ran ended.
#[derive(Clone)]
struct Run {
    stop: Arc<AtomicBool>,
    running: bool,
    ended: Option<Ended>,
    error: Option<String>,
    /// The answer the model is writing, so far; empty between answers.
    writing: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Message {
    pub message: String,
    /// The model and effort to answer with; without them, what made the conversation's last answer, or the
    /// administrator's model and the provider's effort.
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<Effort>,
    /// Where the person was when they said it.
    #[serde(default)]
    pub page: Option<Page>,
}

/// `POST /api/agent/conversations/{id}/context`: whether the model's reading begins again from a summary of the
/// conversation, or from nothing.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Restart {
    pub summarize: bool,
}

/// What a run does.
enum Job {
    /// Answer what the person said.
    Message(Vec<Said>),
    /// Begin the model's reading of the conversation again, from a summary of it or from nothing.
    Fresh { summarize: bool },
}

/// What a turn is answered with, as the person picked it.
#[derive(Clone, Default)]
struct Picked {
    model: Option<String>,
    effort: Option<Effort>,
}

impl Message {
    /// Returns `message` as the person's turn says it: the page they were on, then what they said.
    fn asked(&self, message: String) -> Vec<Said> {
        self.page
            .iter()
            .cloned()
            .map(Said::Page)
            .chain([Said::Text(message)])
            .collect()
    }

    fn picked(&self) -> Picked {
        Picked {
            model: self
                .model
                .as_deref()
                .map(str::trim)
                .filter(|m| !m.is_empty())
                .map(str::to_string),
            effort: self.effort,
        }
    }
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConversationSummary {
    id: String,
    title: String,
    created_at: i64,
    updated_at: i64,
    running: bool,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConversationDto {
    #[serde(flatten)]
    summary: ConversationSummary,
    /// How the last turn this leader ran ended: `answered`, `stopped` or `rounds`.
    ended: Option<Ended>,
    /// Why the last turn failed, when it did.
    error: Option<String>,
    items: Vec<ConversationItem>,
    /// How many turns the conversation has.
    turns: usize,
    /// With `q`, how many items hold every word; the answer holds the newest [`SEARCH_HITS`] of them past `skip`.
    #[serde(skip_serializing_if = "Option::is_none")]
    found: Option<usize>,
    /// What made the last answer, which the next message starts from.
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<Effort>,
    /// How much of its model's context the last request filled.
    #[serde(skip_serializing_if = "Option::is_none")]
    context: Option<Filled>,
    /// While a turn runs, the answer its model is writing, so far.
    #[serde(skip_serializing_if = "Option::is_none")]
    writing: Option<String>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Conversations {
    conversations: Vec<ConversationSummary>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Conversation {
    conversation: ConversationDto,
}

/// A conversation that began.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Started {
    id: String,
}

/// How many tokens of its model's context a conversation fills, and how many the model reads at once.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Filled {
    used: u64,
    window: u64,
}

/// An item as a read answers it: whole, or for a search the part of it that matches.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(untagged)]
enum ConversationItem {
    Whole {
        turn: usize,
        #[serde(flatten)]
        item: Item,
    },
    Hit {
        turn: usize,
        #[schemars(with = "String")]
        kind: Value,
        snippet: String,
    },
}

/// One thing said, asked for or returned in a conversation.
#[derive(Debug, PartialEq, serde::Serialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
enum Item {
    /// What the person said.
    Message { text: String },
    /// The page the person was on when they said it.
    Page { trail: Vec<String> },
    /// What the leader answered to a call.
    Result {
        call_id: String,
        output: String,
        is_error: bool,
    },
    /// Where the model's reading of the conversation began again.
    Fresh { summary: Option<String> },
    /// Where OpenAI summarized the conversation. Its summary is sealed, so only its place can be shown.
    Compacted,
    /// What the agent said.
    Answer { text: String },
    /// A request that the agent made.
    Call { id: String, input: Value },
    /// A stored turn that this build cannot read.
    Unreadable { error: String },
}

/// What every chat route but reading one refuses first: an agent, since a conversation is its person's, and anyone
/// while AI agents are off.
async fn may_chat(auth: &Auth, by_agent: &Option<Extension<ByAgent>>) -> Result<(), Refusal> {
    if by_agent.is_some() {
        return Err(Refusal::forbidden("an agent cannot use its person's conversations"));
    }
    agents_are_on(auth).await
}

/// What `request` says, or the refusal of a message that says nothing.
fn said(request: &Message) -> Result<String, Refusal> {
    let message = request.message.trim().to_string();
    match message.is_empty() {
        true => Err(Refusal::invalid("a message cannot be empty")),
        false => Ok(message),
    }
}

/// The caller's conversation `id`, or the refusal to answer with.
async fn owned(auth: &Auth, actor: &Actor, id: &str) -> Result<ConversationRecord, Refusal> {
    let store = auth.store.clone();
    let id = id.to_string();
    match store_call(move || store.conversation(&id)).await? {
        Some(c) if c.user_id == actor.id => Ok(c),
        _ => Err(Refusal::not_found(NO_CONVERSATION)),
    }
}

fn summary(c: ConversationRecord, running: bool) -> ConversationSummary {
    ConversationSummary {
        id: c.id,
        title: c.title,
        created_at: c.created_at,
        updated_at: c.updated_at,
        running,
    }
}

/// `POST /api/agent/conversations`: start a conversation with its first message.
async fn start(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    headers: HeaderMap,
    Json(request): Json<Message>,
) -> Result<(StatusCode, Envelope<Started>), Refusal> {
    may_chat(&auth, &by_agent).await?;
    let message = said(&request)?;
    let at = now_millis();
    let conversation = ConversationRecord {
        id: format!("c_{}", crate::leader::auth::generate_secret().split_at(24).0),
        user_id: actor.id.clone(),
        title: message.chars().take(TITLE_CHARS).collect(),
        created_at: at,
        updated_at: at,
    };
    let store = auth.store.clone();
    let kept = conversation.clone();
    store_call(move || store.create_conversation(&kept)).await?;
    let job = Job::Message(request.asked(message));
    begin(&auth, &actor, &headers, &conversation.id, job, request.picked(), any).await?;
    Ok((StatusCode::ACCEPTED, Envelope::ok(Started { id: conversation.id })))
}

/// `POST /api/agent/conversations/{id}/messages`: say something more, once the turn before has ended.
async fn add_message(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<Message>,
) -> Result<(StatusCode, Envelope), Refusal> {
    may_chat(&auth, &by_agent).await?;
    let message = said(&request)?;
    owned(&auth, &actor, &id).await?;
    let job = Job::Message(request.asked(message));
    begin(&auth, &actor, &headers, &id, job, request.picked(), any).await?;
    Ok((StatusCode::ACCEPTED, Envelope::done()))
}

/// `POST /api/agent/conversations/{id}/context`: begin the model's reading of the conversation again, from a summary
/// of it or from nothing. The conversation is still shown whole; a summary is written in the background, like a turn.
async fn context(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<Restart>,
) -> Result<(StatusCode, Envelope), Refusal> {
    may_chat(&auth, &by_agent).await?;
    owned(&auth, &actor, &id).await?;
    let job = Job::Fresh {
        summarize: request.summarize,
    };
    let said_nothing = |turns: &[Turn]| {
        matches!(turns.last(), None | Some(Turn::Fresh(_)))
            .then_some("nothing has been said since the conversation began again")
    };
    begin(&auth, &actor, &headers, &id, job, Picked::default(), said_nothing).await?;
    Ok((StatusCode::ACCEPTED, Envelope::done()))
}

/// No refusal: any conversation can take a message.
fn any(_: &[Turn]) -> Option<&'static str> {
    None
}

/// Start a turn of `id` in the background from its turns as they stand, unless one runs or `refusal` says why
/// those turns cannot start one.
async fn begin(
    auth: &Auth,
    actor: &Actor,
    headers: &HeaderMap,
    id: &str,
    job: Job,
    picked: Picked,
    refusal: fn(&[Turn]) -> Option<&'static str>,
) -> Result<(), Refusal> {
    let stop = Arc::new(AtomicBool::new(false));
    let slot = auth.chats.slot(id);
    let (held, store, read, flag) = (slot.clone(), auth.store.clone(), id.to_string(), stop.clone());
    let turns = store_call(move || {
        let mut run = hold(&held);
        if run.as_ref().is_some_and(|r| r.running) {
            return Ok(Err(Refusal::conflict("the agent is still answering")));
        }
        // Deleted since the caller found it: there is nothing to answer in.
        if store.conversation(&read)?.is_none() {
            return Ok(Err(Refusal::not_found(NO_CONVERSATION)));
        }
        let (turns, _) = store.turns_of(&read, 0, None)?;
        let turns: Result<Vec<Turn>, _> = turns.iter().map(|t| serde_json::from_str(t)).collect();
        let turns = match turns {
            Ok(turns) => turns,
            Err(e) => {
                let why = format!("a turn of this conversation cannot be read: {e}");
                return Ok(Err(Refusal::internal(why)));
            }
        };
        if let Some(why) = refusal(&turns) {
            return Ok(Err(Refusal::conflict(why)));
        }
        *run = Some(Run {
            stop: flag,
            running: true,
            ended: None,
            error: None,
            writing: String::new(),
        });
        Ok(Ok(turns))
    })
    .await??;
    let host = Turned {
        auth: auth.clone(),
        conversation: id.to_string(),
        slot,
        // The gate let this request through on one of them, so it is there.
        credential: match presented_key(headers) {
            Some(key) => Credential::Key(key),
            None => Credential::Session(presented_token(headers, auth.origin.cookie_name()).unwrap_or_default()),
        },
        stop,
        account: actor.id.clone(),
        picked,
    };
    tokio::spawn(async move {
        let turn = async {
            match job {
                Job::Message(message) => turn(&host, turns, message).await,
                Job::Fresh { summarize } => fresh(&host, turns, summarize).await,
            }
        };
        end(&host.slot, turn).await;
    });
    Ok(())
}

/// Runs `turn`, then ends its turn in `slot`: with what `turn` returned, or as failed if `turn` panicked.
async fn end(slot: &Slot, turn: impl Future<Output = Result<Ended, String>>) {
    let outcome = std::panic::AssertUnwindSafe(turn).catch_unwind().await;
    if let Some(run) = hold(slot).as_mut() {
        run.running = false;
        run.writing.clear();
        match outcome {
            Ok(Ok(ended)) => run.ended = Some(ended),
            Ok(Err(e)) => run.error = Some(e),
            Err(_) => {
                run.error = Some("Your agent stopped on an error in the leader. Send your message again.".to_string())
            }
        }
    }
}

async fn turn(host: &Turned, turns: Vec<Turn>, said: Vec<Said>) -> Result<Ended, String> {
    let (model, system, asking) = client(host, &turns).await?;
    agent::run(model.as_ref(), host, &CATALOG, &system, turns, said, &asking).await
}

/// A fresh start kept after `turns`: a summary of them the model writes, or nothing.
async fn fresh(host: &Turned, turns: Vec<Turn>, summarize: bool) -> Result<Ended, String> {
    let fresh = match summarize {
        true => {
            let (model, system, asking) = client(host, &turns).await?;
            agent::summarize(model.as_ref(), &system, turns, &asking).await?
        }
        false => Fresh {
            summary: None,
            tokens: 0,
        },
    };
    host.keep(&Turn::Fresh(fresh)).await?;
    Ok(Ended::Answered)
}

/// The model a run of the conversation `turns` asks, the system prompt it is asked under, and how it is asked.
async fn client(host: &Turned, turns: &[Turn]) -> Result<(Box<dyn model::Model>, String, agent::Asking), String> {
    let (store, account) = (host.auth.store.clone(), host.account.clone());
    let read = blocking(move || Ok::<_, StoreError>((Settings::read(&store)?, store.agent_instructions_of(&account)?)));
    let (settings, person) = read.await.map_err(|e| e.to_string())?;
    let mut endpoint = settings.endpoint().ok_or(AGENTS_ARE_OFF)?;
    let instructions = Instructions {
        administrator: settings.instructions,
        person,
    };
    // What was picked, else what made the last answer, else the administrator's model and the provider's effort.
    let last = last_answer(turns);
    let effort = host.picked.effort.or(last.and_then(|r| r.effort));
    if let Some(picked) = host.picked.model.clone().or(last.and_then(|r| r.model.clone()))
        && picked != endpoint.model
    {
        endpoint.model = picked;
        // Anthropic says how much each model holds; for another provider the setting stands for them all.
        if let Some(context) = model::context_of(&endpoint).await {
            endpoint.context = context;
        }
    }
    let asking = agent::Asking {
        effort,
        cache_key: Some(host.conversation.clone()),
        person: Some(crate::leader::auth::hash_secret(&host.account)),
    };
    let system = agent::system_prompt(&CATALOG, &settings.sites, &instructions);
    Ok((model::model(endpoint)?, system, asking))
}

/// How much of its model's context the conversation fills: what the last request read and wrote, or since a fresh
/// start, what it holds of the conversation before.
fn filled(turns: &[Turn]) -> Option<Filled> {
    let window = last_answer(turns)?.context?;
    let from = turns.iter().rposition(|t| matches!(t, Turn::Fresh(_))).unwrap_or(0);
    let used = match (last_answer(&turns[from..]), &turns[from]) {
        (Some(r), _) => r.usage.input + r.usage.output,
        (None, Turn::Fresh(fresh)) => fresh.tokens,
        (None, _) => 0,
    };
    Some(Filled { used, window })
}

/// The conversation's last answer.
fn last_answer(turns: &[Turn]) -> Option<&model::Reply> {
    turns.iter().rev().find_map(|t| match t {
        Turn::Answered(reply) => Some(reply),
        Turn::Asked(_) | Turn::Fresh(_) => None,
    })
}

/// What a turn's calls carry: what its caller called with, so ending that ends the turn's calls too.
enum Credential {
    Session(String),
    Key(String),
}

/// A running turn's way into the leader: its conversation, and the caller's credential its calls carry.
struct Turned {
    auth: Auth,
    conversation: String,
    slot: Slot,
    credential: Credential,
    stop: Arc<AtomicBool>,
    /// The person's account id.
    account: String,
    picked: Picked,
}

#[async_trait::async_trait]
impl Host for Turned {
    async fn live(&self) -> bool {
        if self.stop.load(Ordering::SeqCst) {
            return false;
        }
        let store = self.auth.store.clone();
        blocking(move || model::on(store.as_ref())).await.unwrap_or(false)
    }

    async fn keep(&self, turn: &Turn) -> Result<(), String> {
        let text = serde_json::to_string(turn).map_err(|e| e.to_string())?;
        let (slot, store, id) = (self.slot.clone(), self.auth.store.clone(), self.conversation.clone());
        let kept = blocking(move || {
            let mut run = hold(&slot);
            let kept = store.append_turn(&id, &text, now_millis())?;
            // What was being written is now among the turns.
            if let Some(run) = run.as_mut() {
                run.writing.clear();
            }
            Ok::<_, StoreError>(kept)
        })
        .await
        .map_err(|e| e.to_string())?;
        if !kept {
            self.stop.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    fn heard(&self, text: &str) {
        if let Some(run) = hold(&self.slot).as_mut() {
            run.writing.push_str(text);
        }
    }

    async fn request(&self, call: &ApiCall) -> Answer {
        let failed = |why: String| Answer { status: 500, body: why };
        let Some(router) = self.auth.chats.router.get() else {
            return failed("the leader is not serving yet".to_string());
        };
        let mut uri = call.path.clone();
        if !call.query.is_empty() {
            let query: Vec<String> = call
                .query
                .iter()
                .map(|(k, v)| {
                    format!(
                        "{}={}",
                        crate::io::http::percent_encode(k),
                        crate::io::http::percent_encode(v)
                    )
                })
                .collect();
            uri = format!("{uri}?{}", query.join("&"));
        }
        let request = axum::http::Request::builder().method(call.method.as_str()).uri(uri);
        // A call with no body names no content type. A route with an optional body would read an empty body whose type
        // is named, and refuse it.
        let (request, body) = match &call.body {
            Some(body) => (
                request.header(header::CONTENT_TYPE, "application/json"),
                Body::from(body.to_string()),
            ),
            None => (request, Body::empty()),
        };
        let request = match &self.credential {
            Credential::Session(token) => {
                // An expired session sends no CSRF value, and the gate refuses it as it would the GUI's.
                let csrf = self
                    .auth
                    .sessions
                    .resolve(token, Instant::now())
                    .map(|s| s.csrf)
                    .unwrap_or_default();
                request
                    .header(header::COOKIE, format!("{}={token}", self.auth.origin.cookie_name()))
                    .header(header::ORIGIN, &self.auth.origin.value)
                    .header(CSRF_HEADER, csrf)
            }
            Credential::Key(key) => request.header(header::AUTHORIZATION, format!("Bearer {key}")),
        };
        let request = request
            .extension(ByAgent {
                conversation: self.conversation.clone(),
            })
            .body(body);
        let request = match request {
            Ok(request) => request,
            Err(e) => return failed(format!("the request could not be made: {e}")),
        };
        let mut router = router.clone();
        let response = match std::future::poll_fn(|cx| {
            tower_service::Service::<axum::http::Request<Body>>::poll_ready(&mut router, cx)
        })
        .await
        {
            Ok(()) => tower_service::Service::call(&mut router, request).await,
            Err(e) => match e {},
        };
        let response = match response {
            Ok(response) => response,
            Err(e) => match e {},
        };
        let status = response.status().as_u16();
        match axum::body::to_bytes(response.into_body(), MAX_ANSWER).await {
            Ok(bytes) => Answer {
                status,
                body: String::from_utf8_lossy(&bytes).into_owned(),
            },
            Err(_) => Answer {
                status,
                body: format!("[the answer was over {} bytes and was not read]", MAX_ANSWER),
            },
        }
    }
}

/// `GET /api/agent/conversations`: the caller's conversations, the one added to last first.
async fn list(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
) -> Result<Envelope<Conversations>, Refusal> {
    may_chat(&auth, &by_agent).await?;
    let store = auth.store.clone();
    let user_id = actor.id.clone();
    let conversations = store_call(move || store.conversations_of(&user_id))
        .await?
        .into_iter()
        .map(|c| {
            let running = auth.chats.running(&c.id);
            summary(c, running)
        })
        .collect();
    Ok(Envelope::ok(Conversations { conversations }))
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Models {
    models: Vec<model::ListedModel>,
    default: String,
}

/// `GET /api/agent/models`: the models the stored key reaches, and the administrator's, which a new conversation
/// starts from. Asked of the provider each time, so a model it adds shows without a restart.
async fn models(State(auth): State<Auth>) -> Result<Envelope<Models>, Refusal> {
    agents_are_on(&auth).await?;
    let store = auth.store.clone();
    let endpoint = store_call(move || Settings::read(store.as_ref()).map(|s| s.endpoint()))
        .await?
        .ok_or_else(|| Refusal::conflict(AGENTS_ARE_OFF))?;
    let models = model::models(&endpoint)
        .await
        .map_err(|why| Refusal::new(StatusCode::BAD_GATEWAY, why))?;
    Ok(Envelope::ok(Models {
        models,
        default: endpoint.model,
    }))
}

/// `GET /api/agent/conversations/{id}?from=&to=&q=`: some of a conversation's turns, as its agent reads them back
/// once it outgrows the model's context. `?since=` is the GUI's: the turns after those it holds.
#[derive(Default, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reading {
    /// The first turn read, counted from 0. Without it, the first.
    #[serde(default)]
    from: Option<usize>,
    /// The turn the read stops before. Without it, the read is of `from` alone, or with no `from` goes to the last
    /// turn.
    #[serde(default)]
    to: Option<usize>,
    /// Instead of whole turns, a snippet of each item whose text holds every word of it, ignoring case.
    #[serde(default)]
    q: Option<String>,
    /// With `q`, how many of the newest hits to pass over, to read the ones before them.
    #[serde(default)]
    skip: Option<usize>,
    /// Instead of naming turns, how many the caller already holds: the read is of the turns after them.
    #[serde(default)]
    since: Option<usize>,
}

impl Reading {
    fn named(&self) -> bool {
        self.from.is_some() || self.to.is_some() || self.q.is_some()
    }
}

/// `GET /api/agent/conversations/{id}`: one conversation, as what was said, asked and answered in order. Its agent
/// reads the one conversation it works in, by a range of turns or a search; the GUI reads the turns after those it
/// holds. Only the turns read are loaded, and the model, effort and context answered are those of the last answer
/// among them.
async fn read(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Path(id): Path<String>,
    Query(reading): Query<Reading>,
) -> Result<Envelope<Conversation>, Refusal> {
    // The agent names the conversation it works in as `this`, so its prompt is the same in every conversation.
    let id = match &by_agent {
        Some(Extension(mark)) if id == THIS => mark.conversation.clone(),
        Some(_) => return Err(Refusal::not_found(NO_CONVERSATION)),
        None => id,
    };
    agents_are_on(&auth).await?;
    let named = reading.named();
    // A long conversation read whole would fill the model's context again.
    if by_agent.is_some() && !named {
        return Err(Refusal::bad_request("name the turns with from or to, or search with q"));
    }
    if reading.q.as_deref().is_some_and(|q| q.trim().is_empty()) {
        return Err(Refusal::bad_request("q needs a word to search for"));
    }
    let conversation = owned(&auth, &actor, &id).await?;
    let (from, to) = match named {
        true => (
            reading.from.unwrap_or(0),
            reading.to.or(reading.from.map(|f| f.saturating_add(1))),
        ),
        false => (reading.since.unwrap_or(0), None),
    };
    let (slot, store) = (auth.chats.slot(&id), auth.store.clone());
    let read = store_call(move || {
        let run = hold(&slot);
        Ok((store.turns_of(&id, from, to)?, run.clone()))
    });
    let ((turns, held), run) = read.await?;
    let running = run.as_ref().is_some_and(|r| r.running);
    let parsed: Vec<Turn> = turns.iter().filter_map(|t| serde_json::from_str(t).ok()).collect();
    let last = last_answer(&parsed);
    let (items, found) = read_items(&turns, from, &reading);
    let conversation = ConversationDto {
        summary: summary(conversation, running),
        ended: run.as_ref().and_then(|r| r.ended),
        writing: run
            .as_ref()
            .filter(|r| r.running && !r.writing.is_empty())
            .map(|r| r.writing.clone()),
        error: run.and_then(|r| r.error),
        items,
        turns: held,
        found,
        model: last.and_then(|r| r.model.clone()),
        effort: last.and_then(|r| r.effort),
        context: filled(&parsed),
    };
    Ok(Envelope::ok(Conversation { conversation }))
}

/// The items of `turns`, read for `reading` from turn `from`, each saying which turn it is of: whole, or with `q` a
/// snippet of each that matches, the newest [`SEARCH_HITS`] past `skip`, and how many match.
fn read_items(turns: &[String], from: usize, reading: &Reading) -> (Vec<ConversationItem>, Option<usize>) {
    let turns = turns.iter().enumerate();
    let numbered = turns.flat_map(|(n, t)| items(t).into_iter().map(move |item| (from + n, item)));
    let Some(q) = &reading.q else {
        let whole = |(turn, item)| ConversationItem::Whole { turn, item };
        return (numbered.map(whole).collect(), None);
    };
    let words: Vec<String> = q.split_whitespace().map(str::to_lowercase).collect();
    let mut hits: Vec<ConversationItem> = numbered
        .filter_map(|(turn, item)| {
            let item = json!(item);
            let text = said_in(&item);
            let lower = text.to_lowercase();
            if !words.iter().all(|w| lower.contains(w.as_str())) {
                return None;
            }
            let first = words.first().map_or("", String::as_str);
            Some(ConversationItem::Hit {
                turn,
                kind: item["kind"].clone(),
                snippet: snippet(&text, &lower, first, SNIPPET),
            })
        })
        .collect();
    let found = hits.len();
    hits.truncate(found.saturating_sub(reading.skip.unwrap_or(0)));
    let page = hits.split_off(hits.len().saturating_sub(SEARCH_HITS));
    (page, Some(found))
}

/// The words of an item a search looks in: what was said, answered, asked for and returned.
fn said_in(item: &Value) -> String {
    let mut said: Vec<String> = ["text", "output", "summary", "error"]
        .iter()
        .filter_map(|field| item[field].as_str().map(str::to_string))
        .collect();
    if let Some(input) = item.get("input") {
        said.push(input.to_string());
    }
    said.join("\n")
}

/// One stored turn as what the GUI shows: the person's messages, the agent's answers, its calls and their results.
fn items(stored: &str) -> Vec<Item> {
    match serde_json::from_str::<Turn>(stored) {
        Ok(Turn::Asked(said)) => said
            .into_iter()
            .map(|s| match s {
                Said::Text(text) => Item::Message { text },
                Said::Page(page) => Item::Page { trail: page.trail },
                Said::Result {
                    call_id,
                    output,
                    is_error,
                } => Item::Result {
                    call_id,
                    output,
                    is_error,
                },
            })
            .collect(),
        Ok(Turn::Fresh(fresh)) => vec![Item::Fresh { summary: fresh.summary }],
        Ok(Turn::Answered(reply)) => {
            let compacted = reply.compacted().then_some(Item::Compacted);
            let answer = (!reply.text.is_empty()).then_some(Item::Answer { text: reply.text });
            let calls = reply.calls.into_iter().map(|c| Item::Call {
                id: c.id,
                input: c.input,
            });
            compacted.into_iter().chain(answer).chain(calls).collect()
        }
        Err(e) => vec![Item::Unreadable { error: e.to_string() }],
    }
}

/// `POST /api/agent/conversations/{id}/stop`: stop the running turn before its next step.
async fn stop(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Path(id): Path<String>,
) -> Result<Envelope, Refusal> {
    may_chat(&auth, &by_agent).await?;
    owned(&auth, &actor, &id).await?;
    let slot = auth.chats.slots().get(&id).cloned();
    if let Some(run) = slot.as_ref().and_then(|slot| hold(slot).clone()) {
        run.stop.store(true, Ordering::SeqCst);
    }
    Ok(Envelope::done())
}

/// `DELETE /api/agent/conversations/{id}`: delete a conversation and its turns, stopping one that runs.
async fn delete(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Path(id): Path<String>,
) -> Result<Envelope, Refusal> {
    may_chat(&auth, &by_agent).await?;
    owned(&auth, &actor, &id).await?;
    let (chats, store, gone) = (auth.chats.clone(), auth.store.clone(), id.clone());
    // That it was deleted is recorded; what it said is not kept.
    let mut event = crate::leader::accounts::event_for(&actor, "conversation-delete", "conversation", "ok");
    event.target_id = Some(gone.clone());
    let deleted = blocking(move || {
        let slot = chats.slot(&id);
        let mut run = hold(&slot);
        if let Some(run) = run.take() {
            run.stop.store(true, Ordering::SeqCst);
        }
        let deleted = store.delete_conversation(&id)?;
        // A turn still holding this slot finds the conversation gone; a later one starts from a new slot.
        chats.slots().remove(&id);
        Ok::<_, StoreError>(deleted)
    });
    crate::leader::accounts::audited(auth.store.clone(), deleted, move |_| Some(event))
        .await
        .map_err(unavailable)?;
    Ok(Envelope::done())
}

/// Delete conversations nobody has added to for the days the settings keep them, on a schedule.
pub async fn sweep(auth: Auth) {
    let mut every = tokio::time::interval(SWEEP_EVERY);
    loop {
        every.tick().await;
        let _pass = tracing::trace_span!(target: "api", "a background pass", task = "delete old agent conversations");
        // A slot only read, with no run and nobody holding it, is made again when next asked for. Never waited on:
        // the map is held here.
        let idle = |slot: &Slot| Arc::strong_count(slot) == 1 && slot.try_lock().is_some_and(|run| run.is_none());
        auth.chats.slots().retain(|_, slot| !idle(slot));
        let store = auth.store.clone();
        let swept = blocking(move || {
            let days = Settings::read(store.as_ref())?.keep_days;
            store.delete_conversations_untouched_since(now_millis() - i64::from(days) * 24 * 60 * 60 * 1000)
        })
        .await;
        match swept {
            Ok(0) => {}
            Ok(n) => tracing::info!(
                name: "conversations_swept", target: "store",
                conversations = n,
                "conversations nobody added to were deleted"
            ),
            Err(e) => tracing::warn!(
                name: "conversations_unswept", target: "store",
                error = %e,
                "could not delete the conversations nobody added to"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A running conversation's slot.
    fn running_slot() -> Slot {
        Arc::new(Mutex::new(Some(Run {
            stop: Arc::new(AtomicBool::new(false)),
            running: true,
            ended: None,
            error: None,
            writing: "half an answer".to_string(),
        })))
    }

    /// A turn whose task panics ends as failed, so its conversation takes the next message.
    #[tokio::test]
    async fn a_turn_whose_task_panics_still_ends() {
        let slot = running_slot();
        end(&slot, async { panic!("a bug in the turn") }).await;
        let run = hold(&slot);
        let run = run.as_ref().unwrap();
        assert!(!run.running);
        assert!(run.writing.is_empty());
        assert_eq!(
            run.error.as_deref(),
            Some("Your agent stopped on an error in the leader. Send your message again.")
        );
    }

    /// A turn that returns ends with what it returned.
    #[tokio::test]
    async fn a_turn_that_returns_ends_with_its_outcome() {
        let slot = running_slot();
        end(&slot, async { Err("the endpoint failed".to_string()) }).await;
        let run = hold(&slot);
        assert_eq!(run.as_ref().unwrap().error.as_deref(), Some("the endpoint failed"));
        assert!(!run.as_ref().unwrap().running);
    }

    #[test]
    fn a_message_says_the_page_it_was_sent_from_first_and_the_page_is_shown_by_its_trail() {
        let message: Message = serde_json::from_value(json!({
            "message": "Why is this failing?",
            "page": {"trail": ["Build", "Destinations"], "hash": "#/build/destinations", "area": "g1", "branch": "fix"},
        }))
        .unwrap();
        let said = message.asked("Why is this failing?".to_string());
        assert!(
            matches!(&said[..], [Said::Page(page), Said::Text(text)] if page.area == "g1" && text == "Why is this failing?")
        );
        let stored = serde_json::to_string(&Turn::Asked(said)).unwrap();
        assert_eq!(
            json!(items(&stored)),
            json!([
                {"kind": "page", "trail": ["Build", "Destinations"]},
                {"kind": "message", "text": "Why is this failing?"},
            ])
        );
        let unplaced: Message = serde_json::from_value(json!({"message": "Hi"})).unwrap();
        assert_eq!(unplaced.asked("Hi".to_string()), [Said::Text("Hi".to_string())]);
    }

    /// A search answers with its newest hits and how many there are, and `skip` reads the ones before them.
    #[test]
    fn a_search_is_read_a_page_of_hits_at_a_time() {
        let turns: Vec<String> = (0..SEARCH_HITS + 5)
            .map(|n| serde_json::to_string(&Turn::Asked(vec![Said::Text(format!("hit {n}"))])).unwrap())
            .collect();
        let search = |skip| Reading {
            q: Some("hit".to_string()),
            skip,
            ..Reading::default()
        };
        let (newest, found) = read_items(&turns, 0, &search(None));
        assert_eq!(found, Some(SEARCH_HITS + 5));
        assert_eq!(newest.len(), SEARCH_HITS);
        assert_eq!(
            json!(newest)[0],
            json!({"turn": 5, "kind": "message", "snippet": "hit 5"})
        );
        let (older, _) = read_items(&turns, 0, &search(Some(SEARCH_HITS)));
        let older: Vec<Value> = older.iter().map(|hit| json!(hit)["turn"].clone()).collect();
        assert_eq!(older, [0, 1, 2, 3, 4]);
    }
}
