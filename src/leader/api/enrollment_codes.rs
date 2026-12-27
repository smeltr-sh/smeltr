//! Enrollment codes: minting, listing and withdrawing one, and a worker enrolling with one.

use crate::core::time::now_millis;
use crate::enrollment_code::{Authority, EnrollmentCode};
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::enrollment_codes::{
    DEFAULT_LIFETIME_HOURS, DEFAULT_USES, ENROLLMENT_RETRIED, NamesAuthority, Presenting, Standing, authority_of,
};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::relog;
use crate::leader::secrets::Secret;
use crate::leader::store::{Actor, EnrollmentCodeRecord, NewEnrollmentCode, Spend, WorkerKind};
use crate::leader::{AppState, auth, run_store, tls};
use axum::Json;
use axum::extract::{Path, State};

pub(crate) fn routes() -> Routes<AppState> {
    Routes::new()
        .route(
            "/api/enrollment-codes",
            Methods::new()
                .get(
                    "List enrollment codes, their limits and the workers that used them",
                    "The answer never includes the code itself, which is shown only when it is issued.",
                    list,
                )
                .post(
                    "Issue a permanent or ephemeral worker enrollment code",
                    "Save the code, which is `value` in the answer. It is not shown again. `kind` is \
                     permanent when you leave it out. For a permanent code, `maxUses` is 1 and \
                     `lifetimeHours` is 24 when you leave them out. An ephemeral code takes neither. \
                     `groupId` must be a deployed worker group. It is only a label. The worker still names \
                     its own group.",
                    refusing! { mint,
                        409 => "The leader is rotating its authority, and a code issued now would stop working when \
                            the leader switches to the new authority. Wait until `rotation` in `GET \
                            /api/settings/tls` is null, or abandon the rotation with `DELETE \
                            /api/settings/tls/rotation`.",
                        409 => "The leader's authority has expired. If the leader serves the certificate `leader`, \
                            replace the authority with `POST /api/settings/tls/rotation`. If it serves another, \
                            choose a certificate from a valid authority with `PUT /api/settings/tls`.",
                        409 => "The leader cannot serve the certificate that you chose, and workers cannot verify the \
                            one it serves instead. `unserved` in `GET /api/settings/tls` says why. Fix the cause and \
                            choose the certificate again with `PUT /api/settings/tls`, or choose another one.",
                    },
                ),
        )
        .route(
            "/api/enrollment-codes/{id}",
            Methods::new().delete(
                "Withdraw an enrollment code",
                "Workers that already enrolled keep their own credentials.",
                refusing! { withdraw,
                    404 => "There is no enrollment code with this ID, or it is already withdrawn. Look it up in `GET \
                        /api/enrollment-codes`.",
                },
            ),
        )
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct MintRequest {
    /// The group the command will name. Pre-fills it and binds nothing: a worker names its own group.
    #[serde(default)]
    group_id: String,
    /// `permanent` when absent.
    #[serde(default)]
    kind: Option<WorkerKind>,
    /// A permanent enrollment code's only. An ephemeral enrollment code has no cap and no expiry.
    #[serde(default)]
    max_uses: Option<i64>,
    #[serde(default)]
    lifetime_hours: Option<i64>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Minted {
    code: MintedEnrollmentCode,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct MintedEnrollmentCode {
    id: String,
    /// The whole pasteable value. Shown once: the leader keeps only its hash.
    value: String,
    group_id: String,
    kind: &'static str,
    /// `None`: no expiry of its own.
    expires_at_millis: Option<i64>,
    /// `None`: no cap on how many workers it brings in.
    max_uses: Option<i64>,
}

/// `POST /api/enrollment-codes`.
///
/// `actor` is what the gate attached. It is optional because the router this handler sits in is composed without a
/// gate by tests and by anything embedding the leader; in a served process the gate always ran, and there is no
/// route to here that skips it.
async fn mint(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Json(request): Json<MintRequest>,
) -> Result<Envelope<Minted>, Refusal> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let kind = request.kind.unwrap_or(WorkerKind::Permanent);
    let (max_uses, lifetime_hours) = match kind {
        WorkerKind::Permanent => {
            let max_uses = request.max_uses.unwrap_or(DEFAULT_USES);
            if max_uses < 1 {
                return Err(Refusal::invalid("an enrollment code brings in at least one worker."));
            }
            let lifetime_hours = request.lifetime_hours.unwrap_or(DEFAULT_LIFETIME_HOURS);
            if lifetime_hours < 1 {
                return Err(Refusal::invalid("an enrollment code lasts at least an hour."));
            }
            (Some(max_uses), Some(lifetime_hours))
        }
        // An autoscaler spends it for as long as it runs, so a cap or a date would be scale-out stopping one
        // night with nobody watching. Refused rather than ignored, so nobody believes they bounded one.
        WorkerKind::Ephemeral => {
            if request.max_uses.is_some() || request.lifetime_hours.is_some() {
                return Err(Refusal::invalid(
                    "an ephemeral enrollment code has no cap and no expiry: it brings in workers until it is withdrawn.",
                ));
            }
            (None, None)
        }
    };

    // A group id no worker could run is refused here, where it costs nothing. Accepted, it is copied into a
    // command, spends a use, and buys a credential -- and then every deployment is refused for a name chosen
    // minutes earlier and long forgotten. Empty is the worker naming its own.
    if !request.group_id.is_empty() {
        crate::config_file::group_subtree(&request.group_id).map_err(Refusal::invalid)?;
        // Syntax alone would also accept a group only proposed on a branch, or deleted from `main` since. A worker
        // taking this enrollment code can name no group but the one baked into its command, so one `main` does not yet
        // or no longer serve is exactly the credential no deployment will ever answer for.
        if !crate::leader::deployed_groups(&state.data_dir).contains(&request.group_id) {
            return Err(Refusal::invalid(format!(
                "{:?} is not a deployed worker group. Deploy it, or mint without naming one.",
                request.group_id
            )));
        }
    }

    // An enrollment code names one root, and a rotation is the window where which one it should name has no good
    // answer. The outgoing root is what the leader serves today and will stop serving; the incoming one is what it will
    // serve and does not yet. A worker keeps exactly the certificate its enrollment code names and refuses the rest, so
    // either choice buys a credential the worker cannot then use. The window is bounded and the operator holds both
    // ends of it.
    match tls::rotation(&tls::dir_of(&state.data_dir)) {
        Ok(Some(_)) => {
            return Err(Refusal::conflict(
                "this leader is rotating its certificate authority, and an enrollment code minted now would name a \
                 root it is about to stop serving. Cut the rotation over, or abandon it, and mint again.",
            ));
        }
        Ok(None) => {}
        Err(e) => return Err(Refusal::internal(e)),
    }

    let (authority, authority_expires) = authority_of(&state)?;

    let secret = auth::generate_secret();
    // Named independently of what it holds. An id derived from the secret's hash would be a public prefix of it,
    // and an id is shown, logged and put in a URL.
    let id = format!("ec_{}", &auth::generate_secret()[..24]);
    let now_ms = now_millis();
    // Never past the authority it pins to, whatever kind it is. A worker taking this enrollment code keeps that one
    // certificate and accepts no other, so beyond that date the enrollment code buys a credential for a leader the
    // worker can no longer verify.
    let lasts_until = lifetime_hours.map(|hours| now_ms.saturating_add(hours.saturating_mul(60 * 60 * 1000)));
    let expires_at = match authority_expires {
        Some(root_expires) if root_expires <= now_ms => {
            return Err(Refusal::conflict(
                "this leader's certificate authority has expired, so an enrollment code minted now would pin a worker \
                 to a certificate it will refuse. Replace the authority first.",
            ));
        }
        Some(root_expires) => Some(lasts_until.map_or(root_expires, |until| until.min(root_expires))),
        None => lasts_until,
    };
    let record = NewEnrollmentCode {
        id: id.clone(),
        code_hash: auth::hash_secret(&secret),
        fingerprint: match &authority {
            Authority::Pinned(fingerprint) => fingerprint.clone(),
            Authority::System => String::new(),
        },
        group_id: request.group_id.clone(),
        minted_by: actor.id.clone(),
        minted_at: now_ms,
        expires_at,
        max_uses,
        kind,
    };

    let event = crate::leader::accounts::event_for(&actor, "enrollment-code-minted", &id, "ok");
    run_store(state.store, move |s| s.create_enrollment_code_recorded(&record, &event)).await?;

    Ok(Envelope::ok(Minted {
        code: MintedEnrollmentCode {
            id,
            value: EnrollmentCode {
                authority,
                secret: Secret::from(secret),
            }
            .to_string(),
            group_id: request.group_id,
            kind: kind.as_str(),
            expires_at_millis: expires_at,
            max_uses,
        },
    }))
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct EnrollmentCodeDto {
    id: String,
    group_id: String,
    /// Who minted it, by the name they sign in with. An account id names nobody to the person reading the page.
    minted_by: String,
    minted_at_millis: i64,
    kind: &'static str,
    /// `None`: no expiry of its own.
    expires_at_millis: Option<i64>,
    /// `None`: no cap on how many workers it brings in.
    max_uses: Option<i64>,
    uses: i64,
    used_by: Vec<String>,
    /// When an operator withdrew it. Set means it brings nobody else in, whatever its other dates say.
    withdrawn_at_millis: Option<i64>,
    names_authority: NamesAuthority,
}

/// What `GET /api/enrollment-codes` answers with, carrying `ok` like every other listing. An empty list and a leader
/// that cannot read its enrollment code table are different answers, and a page handed a bare array cannot tell them
/// apart.
#[derive(serde::Serialize, schemars::JsonSchema)]
pub(crate) struct EnrollmentCodes {
    codes: Vec<EnrollmentCodeDto>,
}

/// `GET /api/enrollment-codes`: what is outstanding, and what brought a worker in.
async fn list(State(state): State<AppState>) -> Result<Envelope<EnrollmentCodes>, Refusal> {
    let presenting = Presenting::read(&tls::dir_of(&state.data_dir));
    let now_ms = now_millis();
    // An empty list reads as "nothing outstanding", which is the one answer a leader that cannot read its own enrollment
    // code table must not give.
    let listed = run_store(state.store, move |s| {
        let codes = s.list_enrollment_codes(now_ms)?;
        // Resolved here rather than on the page: the page has no roster, and an account id names nobody.
        let mut named = Vec::with_capacity(codes.len());
        for code in codes {
            let who = s
                .username_of(&code.minted_by)?
                .unwrap_or_else(|| code.minted_by.clone());
            named.push((code, who));
        }
        Ok(named)
    })
    .await?;
    Ok(Envelope::ok(EnrollmentCodes {
        codes: listed
            .into_iter()
            .map(|(code, minted_by)| dto(code, minted_by, &presenting))
            .collect(),
    }))
}

fn dto(code: EnrollmentCodeRecord, minted_by: String, presenting: &Presenting) -> EnrollmentCodeDto {
    let names_authority = match presenting.standing_of(&code.fingerprint) {
        Standing::Good => NamesAuthority::Served,
        Standing::UntilCutover => NamesAuthority::UntilCutover,
        Standing::Stale => NamesAuthority::Replaced,
    };
    EnrollmentCodeDto {
        id: code.id,
        group_id: code.group_id,
        minted_by,
        minted_at_millis: code.minted_at,
        kind: code.kind.as_str(),
        expires_at_millis: code.expires_at,
        max_uses: code.max_uses,
        uses: code.uses,
        used_by: code.used_by,
        withdrawn_at_millis: code.withdrawn_at,
        names_authority,
    }
}

/// `DELETE /api/enrollment-codes/{id}`: stop it bringing in anybody else.
async fn withdraw(
    State(state): State<AppState>,
    actor: Option<axum::Extension<Actor>>,
    Path(id): Path<String>,
) -> Result<Envelope, Refusal> {
    let actor = actor.map(|a| a.0).unwrap_or_else(Actor::system);
    let event = crate::leader::accounts::event_for(&actor, "enrollment-code-withdrawn", &id, "ok");
    // One transaction, like minting: an enrollment code that is gone with nobody recorded as having withdrawn it is the
    // same hole in the audit read from the other end.
    let result = run_store(state.store, move |s| s.withdraw_enrollment_code_recorded(&id, &event)).await;
    match result? {
        true => Ok(Envelope::done()),
        false => Err(Refusal::not_found("that enrollment code is already gone")),
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct EnrollRequest {
    pub(crate) code: String,
    pub(crate) worker_id: String,
}

#[derive(serde::Serialize)]
pub(crate) struct EnrollResult {
    pub(crate) ok: bool,
    pub(crate) error: Option<String>,
    /// Whether sending this same enrollment code again could ever succeed. False for an enrollment code this leader
    /// will refuse for as long as it is asked, which the worker cannot tell from the message: only this leader knows
    /// which of its refusals is about the enrollment code and which is about itself.
    pub(crate) retry: bool,
    /// The issued Bearer token, visible only here. The worker persists it.
    pub(crate) token: Option<String>,
}

/// Spends an enrollment code for a credential. The enrollment code's secret is the gate; nothing else authenticates a
/// first-time worker.
///
/// Every refusal says which it was, because a worker holding an enrollment code it cannot spend has nothing else to go
/// on and an operator reading its log needs to know whether to mint another or to look at the leader. That tells an
/// unauthenticated caller whether a secret it already holds is known here, which is worth far less than an operator
/// sent to the right place.
pub(crate) async fn enroll(State(state): State<AppState>, Json(req): Json<EnrollRequest>) -> Json<EnrollResult> {
    // The enrollment code will be refused the same way however long the worker waits. Every one of these names
    // something an operator has to change: an enrollment code to mint, or an id to free.
    let subject = req.worker_id.clone();
    let settled = |error: String| refused_enrollment(&subject, error, false);
    // This leader could not answer. The enrollment code may be perfectly good, and a worker at a first boot is racing a
    // leader that is still coming up.
    let refuse = |error: String| refused_enrollment(&subject, error, true);

    let code = match req.code.parse::<crate::enrollment_code::EnrollmentCode>() {
        Ok(code) => code,
        // A worker parses its own enrollment code before sending it, so this is a caller that is not one.
        Err(e) => return settled(e),
    };
    // The root this enrollment code had to be minted against, for the spend to hold it to. Not compared here: the
    // authority rides the pasted value in the clear beside the secret, and only the secret is hashed, so whoever holds
    // the enrollment code can edit one and not the other. What the leader wrote down is the copy that cannot be
    // altered.
    let presenting = Presenting::read(&tls::dir_of(&state.data_dir));
    let may_have_named: Option<Vec<String>> = presenting
        .may_have_named()
        .map(|may| may.into_iter().map(str::to_string).collect());
    let Some(may_have_named) = may_have_named else {
        // Nothing read, so nothing to hold this enrollment code to. Answered as "ask again" rather than "come in":
        // accepting here spends the enrollment code against no check at all, which is what every refusal above exists
        // to prevent.
        return refuse(
            "this leader cannot read which certificate authority it signs under, so it cannot tell whether that \
             enrollment code still names one a worker could verify it by. Try again in a moment."
                .to_string(),
        );
    };
    let code_hash = auth::hash_secret(code.secret.expose());
    let token = auth::generate_secret();
    let token_hash = auth::hash_secret(&token);
    // Kept for the rollback below, which may only take back the row this call created.
    let issued = token_hash.clone();
    let worker_id = req.worker_id;
    let now_ms = now_millis();

    // The root the pasted enrollment code names, written the way this leader writes one down. Compared with the row
    // rather than trusted: it rides the value in the clear beside the secret, and only the secret is hashed.
    let presented = match &code.authority {
        crate::enrollment_code::Authority::Pinned(fingerprint) => fingerprint.clone(),
        crate::enrollment_code::Authority::System => String::new(),
    };
    let enrolling = worker_id.clone();
    let spent = run_store(state.store.clone(), move |s| {
        let may: Vec<&str> = may_have_named.iter().map(String::as_str).collect();
        s.spend_enrollment_code(&code_hash, &enrolling, &token_hash, now_ms, &presented, &may)
    })
    .await;

    match spent {
        // Asked again, because the answer above was decided before the code was spent. The roots were read under the
        // lock a certificate replacement holds, and that lock is gone by the time the store commits on another thread,
        // so a cutover in between spends this enrollment code against a root it has just retired, and no withdrawal can
        // be in time for a worker already holding the credential. It measures the enrollment code's own fingerprint, as
        // the leader wrote it down, against what it presents now.
        Ok(Spend::Spent { fingerprint, code_id }) => {
            // Whether the root that fingerprint names is one this leader still presents, and whether it could
            // tell. Not the same question: a rotation landing here retires a root outright, while the files
            // going unreadable mid-spend says nothing either way -- and a credential this leader cannot vouch
            // for is taken back either way, since a worker holding one it cannot verify has nothing else to go
            // on.
            let presenting = Presenting::read(&tls::dir_of(&state.data_dir));
            let (usable, could_tell) = match presenting.may_have_named() {
                Some(may) => (may.contains(&fingerprint.as_str()), true),
                None => (false, false),
            };
            if usable {
                tracing::info!(name: "enrolled", target: "enrollment", subject = %worker_id, "a worker enrolled");
                return Json(EnrollResult {
                    ok: true,
                    error: None,
                    retry: false,
                    token: Some(token),
                });
            }
            if could_tell {
                // Taken back rather than left: a credential nobody can use still counts as a worker enrolled, which
                // holds the next rotation open to its deadline and stands as a warning nobody can clear. The use stays
                // spent -- the enrollment code named a root that is gone, and minting another is the remedy, not asking
                // for this one again. Removed rather than revoked. The token never reached the worker, so there is no
                // identity to keep a record of -- and a revoked row would hold that worker id for good, since an
                // enrollment code cannot be spent by one that has ever enrolled.
                let taken_back = run_store(state.store, move |s| s.remove_worker_credential(&worker_id, &issued)).await;
                if let Err(e) = taken_back {
                    tracing::error!(
                        name: "not_taken_back", target: "enrollment",
                        error = %e,
                        "this leader replaced its authority while a worker was enrolling and could not take back \
                         the credential it had just issued, so a worker that can never reach it reads as enrolled"
                    );
                }
                settled(
                    "this leader replaced the certificate authority it signs under while that enrollment code was \
                     being spent, so a worker taking it could not verify this leader. Mint another on the leader's \
                     Workers page."
                        .to_string(),
                )
            } else {
                // The same fault the pre-spend check above refuses on -- except a credential now exists that nothing
                // has checked, spent from an enrollment code that answer told the worker to send again. Given back in
                // full, not just the credential: a use left spent would make that retry fail on an enrollment code with
                // none left, or collide with the row this spend already wrote on one that has.
                let given_back = run_store(state.store, move |s| {
                    s.unspend_enrollment_code(&code_id, &worker_id, &issued)
                })
                .await;
                if let Err(e) = given_back {
                    tracing::error!(
                        name: "not_taken_back", target: "enrollment",
                        error = %e,
                        "this leader could not read which certificate authority it signs under while a worker was \
                         enrolling and could not give back the enrollment code it had just spent, so a retry the \
                         answer promised will not find one"
                    );
                }
                refuse(
                    "this leader cannot read which certificate authority it signs under, so it cannot tell \
                     whether that enrollment code still names one a worker could verify it by. Try again in a moment."
                        .to_string(),
                )
            }
        }
        Ok(Spend::Unknown) => settled(
            "this leader does not know that enrollment code. It was minted by a different leader, or never minted at \
             all -- mint one on this leader's Workers page."
                .to_string(),
        ),
        Ok(Spend::Expired { .. }) => {
            settled("that enrollment code has expired. Mint another on the leader's Workers page.".to_string())
        }
        Ok(Spend::Withdrawn) => {
            settled("that enrollment code was withdrawn. Mint another on the leader's Workers page.".to_string())
        }
        Ok(Spend::Altered) => settled(
            "that enrollment code names a different certificate authority than the one it was minted against, so it \
             was altered after it was issued. Mint another on the leader's Workers page."
                .to_string(),
        ),
        Ok(Spend::WrongAuthority) => settled(
            "that enrollment code was minted against a certificate authority this leader no longer signs under, so a \
             worker taking it could not verify this leader. Mint another on the leader's Workers page."
                .to_string(),
        ),
        // The count and not the names: this answer goes to whoever holds a spent secret, and the names are the
        // fleet's. An operator wanting to know which workers reads them off the Workers page, behind the gate.
        Ok(Spend::Exhausted { used_by }) => settled(format!(
            "that enrollment code has already brought in every worker it was minted for ({}). Mint another, or mint \
             one for more than one worker.",
            if used_by.len() == 1 {
                "1 worker".to_string()
            } else {
                format!("{} workers", used_by.len())
            }
        )),
        Ok(Spend::AlreadyEnrolled) => settled(
            "a worker with this id has enrolled here before. A worker that lost its credential needs a new worker \
             id: remove its state directory, or move it aside."
                .to_string(),
        ),
        Err(e) => refuse(e.to_string()),
    }
}

/// An enrollment refused, said here: the worker holding the enrollment code reads it in its own log, and an operator
/// reading the leader's sees which worker is stuck and whether waiting will help (`retry`).
fn refused_enrollment(subject: &str, error: String, retry: bool) -> Json<EnrollResult> {
    // A worker told to retry does, on a backoff, and is refused the same way until this leader mends: said once
    // per change and on the interval. A settled refusal is each worker's own, and is said each time.
    if !retry {
        tracing::warn!(name: "refused", target: "enrollment", %subject, %error, retry, "an enrollment was refused");
    } else if let Some(error) = relog(&ENROLLMENT_RETRIED, error.clone()) {
        tracing::warn!(name: "refused", target: "enrollment", %subject, error, retry, "an enrollment was refused");
    }
    Json(EnrollResult {
        ok: false,
        error: Some(error),
        retry,
        token: None,
    })
}
