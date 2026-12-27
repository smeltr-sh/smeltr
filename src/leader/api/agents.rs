//! The agent permissions each person gives their own agent out of what they hold, the instructions agents follow, and
//! the settings AI agents run by.
//!
//! A person's agent permissions and instructions are theirs alone to set. No agent changes its own permissions, nor
//! any instructions, nor the sites agents may read, whatever its permissions: what it reads could otherwise
//! tell it to instruct every agent, or to open a site that takes what it knows.
//!
//! None of this acts until an administrator turns AI agents on and names the model endpoint they think with
//! (`model::Settings`). What was set while they were on is kept while they are off.

use axum::Json;
use axum::extract::{Extension, Query, State};
use axum::http::StatusCode;

use crate::config_file::{SHARED_DIR, group_subtree};
use crate::leader::access::{AgentPermissions, ByAgent};
use crate::leader::envelope::{self, Envelope, Refusal};
use crate::leader::model::{self, Provider, Settings};
use crate::leader::secrets::Secret;
use crate::leader::store::{Actor, SecretSave, StoredSettings};
use crate::leader::{accounts, blocking, web};

use crate::leader::api::accounts::store_call;
use crate::leader::api::gate::Auth;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::api::secrets::KEY_IS_BROKEN;

pub(crate) fn routes() -> Routes<Auth> {
    Routes::new()
        .route(
            "/api/me/agent-permissions",
            Methods::new()
                .get(
                    "Read what your AI agent may do",
                    "`default` is the most that your agent may do in an area, and `areas` has the \
                     areas with another limit. Your agent never has more access than your own \
                     account.",
                    get_permissions,
                )
                .put(
                    "Set what your AI agent may do",
                    "Your agent never has more access than your own account. `default` is the most \
                     that it may do in an area: `viewer`, `editor` or `deployer`. To set another \
                     limit for an area, add it to `areas`. Each key in `areas` is `shared` or a \
                     worker group's ID.\n\n\
                     The request replaces all the permissions, so if you leave out `areas`, every \
                     area gets the `default`. If you leave out `administrator`, it is false. Set \
                     `administrator` to true only if your agent may do everything that you may do \
                     as an administrator. If your account is not an administrator, `administrator` \
                     changes nothing.\n\n\
                     An agent cannot send this request.",
                    refusing!(put_permissions, 409 => TURN_AGENTS_ON),
                ),
        )
        .route(
            "/api/me/agent-instructions",
            Methods::new()
                .get(
                    "Read the instructions that your AI agent follows",
                    "`instructions` are your own, and only your agent follows them. \
                     `administratorInstructions` are the ones that an administrator set for every \
                     agent.",
                    get_instructions,
                )
                .put(
                    "Set the instructions that your AI agent follows",
                    "Your agent follows them from your next message on. They can be up to 16 KiB. \
                     To remove them, send an empty string.\n\n\
                     An agent cannot send this request.",
                    refusing!(put_instructions, 409 => TURN_AGENTS_ON),
                ),
        )
        .route(
            "/api/agent/web-page",
            Methods::new().get(
                "Read a web page that AI agents may read",
                "This reads the page at `url` and does not search the web. The page must be on \
                     a site that an administrator lists, or on a subdomain of one. An administrator can read the list \
                     as `sites` in `GET /api/settings/agent`. The leader does not follow a redirect.\n\n\
                     An HTML page comes without scripts, styles, or any attribute but `href`.\n\n\
                     A long page comes in parts. If the answer has `next`, send that number as \
                     `from` to read on.",
                refusing! { web_page,
                    403 => "The page is not on a site that agents may read. An administrator sets the sites with `PUT \
                        /api/settings/agent`.",
                    403 => "`url` is not a valid `http://` or `https://` address, or it has a user name or a password.",
                    409 => TURN_AGENTS_ON,
                    502 => "The site redirects to another address. `errors` names it. Send that address as `url`.",
                    502 => "The leader could not read the page. `errors` says why.",
                },
            ),
        )
        .route(
            "/api/settings/agent",
            Methods::new()
                .get(
                    "Read the AI agent settings",
                    "The answer has no API key. `apiKeySet` says whether one is stored.",
                    get_settings,
                )
                .put(
                    "Set the model and the rules for AI agents",
                    "What an agent reads is sent to `endpoint`, so make sure that you may send your \
                     data there. While `enabled` is true, the leader asks the endpoint for a short \
                     answer before it saves, and refuses settings that do not work.\n\n\
                     If you leave out `apiKey`, the stored one is kept, unless you change \
                     `provider` or `endpoint`. To remove it, send an empty `apiKey`. If you leave \
                     out `keepDays`, `contextTokens`, `instructions` or `sites`, the stored value \
                     is kept. If you send `sites`, it replaces the whole list.\n\n\
                     A conversation is deleted `keepDays` after its last message. `contextTokens` \
                     is how much the model can read at once. While `enabled` is true, if Anthropic \
                     reports that number, the leader stores it instead of yours.\n\n\
                     Every person's agent follows `instructions`. They can be up to 16 KiB. Agents \
                     can read web pages only on the `sites` you list, such as `docs.example.com`, \
                     and on their subdomains. List only sites you trust, because an agent could \
                     send them data it has read. An agent cannot set `instructions` or `sites`.",
                    refusing!(put_settings, 409 => KEY_IS_BROKEN),
                ),
        )
}

/// Why an agent is refused a change to what it may do: only a person sets that.
const OWN_PERMISSIONS: &str = "an agent cannot change its own permissions";

/// Why an agent is refused a change to anyone's instructions.
const NO_AGENT_INSTRUCTS: &str = "an agent cannot change the instructions agents follow";

/// Why an agent is refused a change to the sites agents may read.
const NO_AGENT_LISTS: &str = "an agent cannot change the sites agents may read";

/// The most KiB of instructions an administrator or a person may write: every request to the model carries both.
const MOST_INSTRUCTIONS: usize = 16;

/// Why `instructions` cannot be kept, or `None` when they can.
fn too_long(instructions: &str) -> Option<String> {
    (instructions.len() > MOST_INSTRUCTIONS * 1024).then(|| format!("instructions are at most {MOST_INSTRUCTIONS} KiB"))
}

/// Why a request that needs AI agents is refused while they are off.
pub(crate) const AGENTS_ARE_OFF: &str = "AI agents are not turned on";

/// What to do about [`AGENTS_ARE_OFF`].
pub(crate) const TURN_AGENTS_ON: &str = "AI agents are off. Turn them on with `PUT /api/settings/agent`.";

/// Refuses while AI agents are off.
pub(crate) async fn agents_are_on(auth: &Auth) -> Result<(), Refusal> {
    let store = auth.store.clone();
    match store_call(move || model::on(store.as_ref())).await? {
        true => Ok(()),
        false => Err(Refusal::conflict(AGENTS_ARE_OFF)),
    }
}

/// `GET /api/me/agent-permissions`: what the caller lets their own agent use.
async fn get_permissions(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
) -> Result<Envelope<AgentPermissions>, Refusal> {
    let store = auth.store.clone();
    let permissions = store_call(move || store.agent_permissions_of(&actor.id)).await?;
    Ok(Envelope::ok(permissions))
}

/// `PUT /api/me/agent-permissions`: replace what the caller lets their own agent use. Refused to their agent.
async fn put_permissions(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Json(permissions): Json<AgentPermissions>,
) -> Result<Envelope<AgentPermissions>, Refusal> {
    if by_agent.is_some() {
        return Err(Refusal::forbidden(OWN_PERMISSIONS));
    }
    agents_are_on(&auth).await?;
    if let Some(area) = permissions
        .areas
        .keys()
        .find(|a| *a != SHARED_DIR && group_subtree(a).is_err())
    {
        return Err(Refusal::invalid(format!(
            "{area:?} is neither {SHARED_DIR} nor a worker group id"
        )));
    }
    let event = accounts::event_for(&actor, "agent-permissions-put", &actor.id, "ok");
    let store = auth.store.clone();
    let (user_id, written) = (actor.id.clone(), permissions.clone());
    store_call(move || store.put_agent_permissions(&user_id, &written, &event)).await??;
    Ok(Envelope::ok(permissions))
}

/// What a person's agent is told to do in every conversation.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InstructionsDto {
    instructions: String,
    /// What the administrator tells every person's agent, for the person to read.
    administrator_instructions: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct PutInstructions {
    instructions: String,
}

/// `GET /api/me/agent-instructions`: what the caller tells their own agent, and what the administrator tells everyone's.
async fn get_instructions(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
) -> Result<Envelope<InstructionsDto>, Refusal> {
    let store = auth.store.clone();
    let instructions = store_call(move || {
        Ok(InstructionsDto {
            instructions: store.agent_instructions_of(&actor.id)?,
            administrator_instructions: Settings::read(&store)?.instructions,
        })
    })
    .await?;
    Ok(Envelope::ok(instructions))
}

/// `PUT /api/me/agent-instructions`: replace what the caller tells their own agent. Refused to their agent.
async fn put_instructions(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Json(PutInstructions { instructions }): Json<PutInstructions>,
) -> Result<Envelope, Refusal> {
    if by_agent.is_some() {
        return Err(Refusal::forbidden(NO_AGENT_INSTRUCTS));
    }
    agents_are_on(&auth).await?;
    if let Some(why) = too_long(&instructions) {
        return Err(Refusal::invalid(why));
    }
    let event = accounts::event_for(&actor, "agent-instructions-put", &actor.id, "ok");
    let store = auth.store.clone();
    store_call(move || store.put_agent_instructions(&actor.id, instructions.trim(), &event)).await??;
    Ok(Envelope::done())
}

// -- web pages ----------------------------------------------------------------

/// The most bytes of a page's text in one answer. It leaves room for the JSON around the text, and for JSON writing a
/// quote, a backslash or a line break as two characters, so that an agent reads the answer whole
/// (`agent::MAX_RESULT`).
const MOST_PAGE: usize = 30 * 1024;

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct WebPageQuery {
    url: String,
    /// The byte of the page's text to read from: `next` of the answer before.
    #[serde(default)]
    from: usize,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct WebPage {
    url: String,
    /// Where the rest of the text begins, when there is more.
    #[serde(skip_serializing_if = "Option::is_none")]
    next: Option<usize>,
    text: String,
}

impl WebPage {
    /// The part of `text`, the page at `url`, that begins at byte `from`.
    fn part(url: String, text: &str, from: usize) -> WebPage {
        let from = text.floor_char_boundary(from);
        let end = text.floor_char_boundary(from + MOST_PAGE);
        WebPage {
            url,
            next: (end < text.len()).then_some(end),
            text: text[from..end].to_string(),
        }
    }
}

/// `GET /api/agent/web-page`: a page on a listed site. The request is recorded, with who made it, before the
/// site is asked.
async fn web_page(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    Query(WebPageQuery { url, from }): Query<WebPageQuery>,
) -> Result<Envelope<WebPage>, Refusal> {
    agents_are_on(&auth).await?;
    let store = auth.store.clone();
    let permitted = store_call(move || {
        Ok(web::permitted(&Settings::read(&store)?.sites, &url).inspect(|url| {
            store.record_security_event(&accounts::event_for(&actor, "agent-web-page", url.as_str(), "ok"));
        }))
    });
    let url = permitted.await?.map_err(Refusal::forbidden)?;
    let text = web::read(url.clone())
        .await
        .map_err(|why| Refusal::new(StatusCode::BAD_GATEWAY, why))?;
    Ok(Envelope::ok(WebPage::part(url.into(), &text, from)))
}

// -- settings -----------------------------------------------------------------

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct SettingsDto {
    #[serde(flatten)]
    settings: Settings,
    /// Whether an API key is stored. The key itself is never sent back.
    api_key_set: bool,
}

type AgentSettings = envelope::Settings<SettingsDto>;

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PutSettings {
    enabled: bool,
    provider: Provider,
    endpoint: String,
    model: String,
    /// `None` keeps the stored key while the provider and endpoint stay the same; empty removes it.
    api_key: Option<String>,
    /// `None` keeps the days set.
    keep_days: Option<u32>,
    /// `None` keeps the tokens set. For Anthropic, what its Models API says the model holds is set instead.
    context_tokens: Option<u64>,
    /// `None` keeps the instructions set. Refused to an agent.
    instructions: Option<String>,
    /// `None` keeps the sites set. Refused to an agent.
    sites: Option<Vec<String>>,
}

/// The most a model's name may be. Far beyond any provider's, and short enough to show.
const MOST_MODEL: usize = 256;

/// The most an API key may be.
const MOST_KEY: usize = 4096;

/// The most days a conversation may be kept: ten years.
const MOST_KEEP_DAYS: u32 = 3650;

/// Whether `site` is a host name alone: no scheme, path or `*`.
fn names_site(site: &str) -> bool {
    !site.starts_with('*') && crate::io::senders::is_host(site)
}

/// The settings as stored, with `refused` beside them when a write was: the form shows what to correct.
async fn answer(auth: &Auth, refused: Option<Refusal>) -> Result<Envelope<AgentSettings>, Refusal> {
    let store = auth.store.clone();
    let settings = blocking(move || Settings::read(store.as_ref())).await?;
    let shown = SettingsDto {
        api_key_set: settings.api_key.is_some(),
        settings,
    };
    Ok(Envelope::settings(shown, refused))
}

/// `GET /api/settings/agent`.
async fn get_settings(State(auth): State<Auth>) -> Result<Envelope<AgentSettings>, Refusal> {
    answer(&auth, None).await
}

/// `PUT /api/settings/agent`. Recorded with who set it and what changed, once the transaction that sets it commits; the
/// API key is sealed before it is stored.
///
/// Turning AI agents on asks the endpoint for a short answer first, so a key, model or URL that cannot work is
/// refused here rather than when an agent first thinks.
async fn put_settings(
    State(auth): State<Auth>,
    actor: Extension<Actor>,
    by_agent: Option<Extension<ByAgent>>,
    Json(request): Json<PutSettings>,
) -> Result<Envelope<AgentSettings>, Refusal> {
    if by_agent.is_some() && request.instructions.is_some() {
        return Err(Refusal::forbidden(NO_AGENT_INSTRUCTS));
    }
    if by_agent.is_some() && request.sites.is_some() {
        return Err(Refusal::forbidden(NO_AGENT_LISTS));
    }
    let refused = write(&auth, &actor, request).await.err();
    answer(&auth, refused).await
}

async fn write(auth: &Auth, actor: &Actor, request: PutSettings) -> Result<(), Refusal> {
    let invalid = |why: &str| Err(Refusal::invalid(why));
    let endpoint = request.endpoint.trim().to_string();
    let model_name = request.model.trim().to_string();
    if !endpoint.is_empty() {
        model::check_endpoint(&endpoint).map_err(Refusal::invalid)?;
    }
    if model_name.len() > MOST_MODEL {
        return invalid(&format!("a model is at most {MOST_MODEL} bytes"));
    }
    if request.api_key.as_ref().is_some_and(|k| k.len() > MOST_KEY) {
        return invalid(&format!("an API key is at most {MOST_KEY} bytes"));
    }
    if request.keep_days.is_some_and(|d| d == 0 || d > MOST_KEEP_DAYS) {
        return invalid(&format!("conversations are kept from 1 to {MOST_KEEP_DAYS} days"));
    }
    if request
        .context_tokens
        .is_some_and(|t| !model::CONTEXT_RANGE.contains(&t))
    {
        return invalid(&format!(
            "a context window is from {} to {} tokens",
            model::CONTEXT_RANGE.start(),
            model::CONTEXT_RANGE.end()
        ));
    }
    if let Some(why) = request.instructions.as_deref().and_then(too_long) {
        return invalid(&why);
    }
    if let Some(site) = request.sites.iter().flatten().find(|s| !names_site(s)) {
        return invalid(&format!(
            "{site} is not a valid host name. Write it like docs.example.com, without https://, a port, or a path."
        ));
    }

    let _one_at_a_time = auth.chats.settings_writes.lock().await;
    let store = auth.store.clone();
    let was = blocking(move || Settings::read(store.as_ref())).await?;
    let key = SecretSave::sent(
        request.api_key,
        request.provider != was.provider || endpoint != was.endpoint,
    );
    let keep_days = request.keep_days.unwrap_or(was.keep_days);
    let instructions = request
        .instructions
        .map_or_else(|| was.instructions.clone(), |text| text.trim().to_string());
    let sites = request.sites.map_or_else(
        || was.sites.clone(),
        |sites| {
            let mut seen = std::collections::HashSet::new();
            let named = sites.iter().map(|s| s.to_ascii_lowercase());
            named.filter(|s| seen.insert(s.clone())).collect()
        },
    );
    let mut context = request.context_tokens.unwrap_or(was.context);
    let will_hold = key.held(was.api_key.as_ref());
    if request.enabled {
        let missing: Vec<&str> = [
            (endpoint.is_empty(), "endpoint URL"),
            (model_name.is_empty(), "model"),
            (will_hold.is_none(), "API key"),
        ]
        .into_iter()
        .filter_map(|(lacks, name)| lacks.then_some(name))
        .collect();
        if !missing.is_empty() {
            return invalid(&format!("Turning AI agents on needs: {}.", missing.join(", ")));
        }
        let asked = model::Endpoint {
            provider: request.provider,
            url: endpoint.clone(),
            model: model_name.clone(),
            api_key: Secret::from(will_hold.unwrap_or_default().to_string()),
            context,
        };
        if let Some(said) = model::context_of(&asked).await {
            context = said;
        }
        model::check(asked).await.map_err(Refusal::invalid)?;
    }

    let what = accounts::changed(&[
        (request.enabled && !was.enabled, "turned on"),
        (!request.enabled && was.enabled, "turned off"),
        (request.provider != was.provider, "provider"),
        (endpoint != was.endpoint, "endpoint"),
        (model_name != was.model, "model"),
        (key.changes(was.api_key.as_ref()), "API key"),
        (keep_days != was.keep_days, "days conversations are kept"),
        (context != was.context, "context window"),
        (instructions != was.instructions, "instructions"),
        (sites != was.sites, "sites agents may read"),
    ]);
    let event = accounts::event_for(actor, "agents-change", &what, "ok");
    let store = auth.store.clone();
    blocking(move || {
        let settings = Settings {
            enabled: request.enabled,
            provider: request.provider,
            endpoint,
            model: model_name,
            api_key: None,
            keep_days,
            context,
            instructions,
            sites,
        };
        let mut entries = vec![settings.entry()];
        entries.extend(key.entry(store.as_ref(), model::API_KEY_KEY)?);
        store.put_settings(&entries, Some(&event))
    })
    .await
    .map_err(Refusal::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each part says where the next begins, no part splits a character, and together they are the page.
    #[test]
    fn a_long_web_page_is_read_in_parts() {
        let page = "é".repeat(MOST_PAGE) + "end";
        let (mut read, mut from) = (String::new(), Some(0));
        while let Some(at) = from {
            let part = WebPage::part("https://example.com/".to_string(), &page, at);
            assert!(part.text.len() <= MOST_PAGE && !part.text.is_empty());
            read.push_str(&part.text);
            from = part.next;
        }
        assert_eq!(read, page);
        assert_eq!(WebPage::part(String::new(), &page, usize::MAX).text, "");
    }
}
