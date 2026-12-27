//! What the leader serves TLS with, and what a worker must be given to verify it.
//!
//! Behind the gate. Replacing what a leader serves is the one operator action that can put the leader out of reach
//! of the browser performing it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, State};

use crate::core::time::now_millis;
use crate::leader::api::gate::Auth;
use crate::leader::api::route_list::{Methods, Routes, refusing};
use crate::leader::api::secrets::KEY_IS_BROKEN;
use crate::leader::certificates::{self, CertificateList, CertificateRequest, NewCertificate};
use crate::leader::envelope::{Envelope, Refusal};
use crate::leader::store::Actor;
use crate::leader::{accounts, acme, blocking, tls};

/// The live TLS material: where it lives, what is serving it, and what a certificate written here must carry.
pub struct Tls {
    pub dir: PathBuf,
    /// Where a certificate authority's proof goes while an order is validated (`leader::acme`).
    pub proving: Arc<acme::Proving>,
    pub names: Vec<String>,
    /// The name the worker inside this process reaches the leader by, where one runs. A supplied certificate has
    /// to serve it, not merely one of `names`.
    pub from_inside: Option<String>,
    pub validity: Duration,
    /// The order over ACME this leader runs, one at a time.
    pub ordering: crate::leader::api::acme::Ordering,
    /// Enough of the leader to finish a rotation. A rotation ends on a fact workers report, and the heartbeat is
    /// where that arrives -- but a leader whose workers have all gone quiet receives none, and this page is the
    /// one place somebody is still watching for the ending it was promised.
    pub leader: crate::leader::AppState,
}

#[derive(Clone)]
pub(crate) struct Certificates {
    auth: Auth,
    /// `None` where this leader serves plain HTTP, behind a proxy that terminates TLS. The routes stay registered
    /// so the page can say so: a tab that answers "there is nothing here, and why" beats one that 404s.
    tls: Option<Arc<Tls>>,
    /// What stores a certificate in the list, whether or not this leader serves TLS.
    leader: crate::leader::AppState,
}

/// The certificates routes, gated like every other operator surface. `None` where this leader serves plain HTTP:
/// there is no certificate to show and nothing a worker would verify.
pub fn router(auth: Auth, tls: Option<Arc<Tls>>, leader: crate::leader::AppState) -> axum::Router {
    let state = Certificates {
        auth: auth.clone(),
        tls,
        leader,
    };
    routes()
        .router
        .route_layer(axum::middleware::from_fn_with_state(
            auth,
            crate::leader::api::gate::require_principal,
        ))
        .with_state(state)
}

pub(crate) const NO_TLS: &str =
    "The leader does not serve TLS. Change the certificate where TLS ends, in front of the leader.";
const ALREADY_ROTATING: &str =
    "A rotation is already running. Finish or abandon it first. `rotation` in `GET /api/settings/tls` shows it.";
const SERVES_ANOTHER: &str =
    "The leader serves a certificate other than `leader`. Choose `leader` with `PUT /api/settings/tls` first.";
const NOT_THIS_ROTATION: &str =
    "The leader is not rotating to the authority in `incoming`. Read `rotation` in `GET /api/settings/tls` again.";

pub(crate) fn routes() -> Routes<Certificates> {
    Routes::new()
        .route(
            "/api/settings/tls",
            Methods::new()
                .get(
                    "Read the certificate that the leader serves",
                    "`authority` is what a worker needs to verify the leader, and `served` is the \
                     certificate that the leader serves. `source` is `own` for the certificate \
                     `leader`, `acme` for one the leader ordered, or `upload` for any other. \
                     `unserved` says why the leader cannot serve the certificate you chose. \
                     `rotation` is there while the leader moves to another authority, and its \
                     `workers` says which workers hold that authority.\n\n\
                     If `servingTls` is false, the leader serves plain HTTP and has no certificate \
                     to show.",
                    show,
                )
                .put(
                    "Choose the certificate that the leader serves",
                    "In `certificate`, send the name of a certificate from `GET /api/certificates`. \
                     To go back to the one the leader issues itself, send `leader`. For a private \
                     authority, the certificate's chain must end with its root. The certificate \
                     must cover at least one of the `names` in `GET /api/settings/tls`, and also \
                     `workerName` if there is one. If you send the request to one of those `names`, \
                     the certificate must cover that name too.\n\n\
                     A certificate from the same authority is served at once. One from another \
                     authority starts a rotation, and the answer shows it in `rotation`. The leader \
                     then serves the new certificate as soon as every worker holds that authority, \
                     or at `rotation.deadlineMillis`. A worker that does not hold the authority by \
                     then can no longer verify the leader, and must enroll again.",
                    refusing! { install,
                        404 => "There is no certificate with this name. Look it up in `GET /api/certificates`.",
                        404 => "The leader cannot decrypt this certificate's key. Check `state` in `GET \
                            /api/settings/encryption-key`. If it is `held`, send the certificate again with `PUT \
                            /api/certificates/{name}`.",
                        409 => NO_TLS,
                        409 => ALREADY_ROTATING,
                    },
                ),
        )
        .route(
            "/api/settings/tls/rotation",
            Methods::new()
                .post(
                    "Start to rotate the leader's authority",
                    "Before you start, plan for the workers that are offline. A worker that does \
                     not hold the new authority when the rotation ends can no longer verify the \
                     leader, and must enroll again. The workers in `rotation.notFollowing` never \
                     take an authority from the leader, so give them the new one yourself.\n\n\
                     The leader makes a new authority and gives it to the workers. It signs with \
                     the new authority as soon as every worker holds it, and at the latest after \
                     `waitHours`, from 1 to 336. The new authority is valid for \
                     `authorityValidityDays`, from 1 to 36500. If you leave that out, \
                     `leader.tls.ca_validity` decides.",
                    refusing! { begin_rotation,
                        409 => NO_TLS,
                        409 => ALREADY_ROTATING,
                        409 => SERVES_ANOTHER,
                    },
                )
                .delete(
                    "Abandon the rotation of the leader's authority",
                    "The leader keeps the authority and the certificate it has. Send the \
                     `fingerprint` of `rotation.incoming` in `GET /api/settings/tls` as `incoming`.",
                    refusing! { abandon_rotation,
                        409 => NO_TLS,
                        409 => NOT_THIS_ROTATION,
                        409 => "The leader already uses the new authority. Finish the rotation with `POST \
                            /api/settings/tls/rotation/cutover` instead.",
                    },
                ),
        )
        .route(
            "/api/settings/tls/rotation/cutover",
            Methods::new().post(
                "Finish the rotation without waiting for the workers",
                "First check `rotation.workers` in `GET /api/settings/tls`. A worker with \
                     `holdsIncoming` false can no longer verify the leader after this, and must \
                     enroll again. The workers in `rotation.notFollowing` never take an authority \
                     from the leader, so give them the new one yourself. Enrollment codes that name \
                     the old authority stop working.\n\n\
                     Send the `fingerprint` of `rotation.incoming` as `incoming`.",
                refusing! { cut_over,
                    409 => NO_TLS,
                    409 => NOT_THIS_ROTATION,
                    409 => SERVES_ANOTHER,
                    409 => "The new authority or certificate cannot be used. `errors` says why. Abandon the rotation \
                        and start another.",
                },
            ),
        )
        .route(
            "/api/settings/tls/rotation/deadline",
            Methods::new().put(
                "Change when the rotation ends",
                "At `deadlineMillis`, the leader switches to the new authority, even if some \
                     workers do not hold it. Those workers can then no longer verify the leader, \
                     and must enroll again. The time is in milliseconds since 1970. It must be in \
                     the future, and no later than `rotation.latestDeadlineMillis` in `GET \
                     /api/settings/tls`. Send the `fingerprint` of `rotation.incoming` as \
                     `incoming`.",
                refusing! { move_deadline,
                    409 => NO_TLS,
                    409 => NOT_THIS_ROTATION,
                    409 => "The time is not in the future, or is later than `rotation.latestDeadlineMillis`.",
                },
            ),
        )
        .route(
            "/api/certificates",
            Methods::new()
                .get(
                    "List the certificates",
                    "The answer has no private key. `chain` describes the newest version. \
                     `forServers`, `forClients`, `forKafka` and `forSigning` say what the \
                     certificate can be used for. `served` says whether the leader serves it or is \
                     rotating to it. `kept` is there if the leader renews the certificate itself: \
                     `issued` for one it issues, or `acme` for one it orders.",
                    list,
                )
                .post(
                    "Add a certificate, or have the leader issue one",
                    "To add your own, set `kind` to `supplied`. Send the certificate's chain and \
                     its unencrypted private key, both as PEM. For a private authority, end the \
                     chain with its root.\n\n\
                     To have the leader issue one from its own authority, set `kind` to `issued`. \
                     Set `names` to the DNS names and IP addresses it is for. The leader renews it. \
                     Each version is valid for `validityDays`, or until the leader's authority \
                     expires if that is sooner. If you leave out `validityDays`, it is 365.",
                    refusing! { create,
                        409 => "The name is taken by another certificate or a secret. Choose another name, or \
                            replace the certificate with `PUT /api/certificates/{name}`.",
                        409 => KEY_IS_BROKEN,
                        409 => "`kind` is `issued`, but the leader does not serve TLS, so it cannot issue one. \
                            Add your own.",
                    },
                ),
        )
        .route(
            "/api/certificates/{name}",
            Methods::new().put(
                "Replace a certificate with a new version",
                "Send the chain and its unencrypted private key, both as PEM. A worker that \
                     uses the certificate takes the new version from its next heartbeat. If the \
                     leader serves the certificate, it also serves the new version. If that version \
                     is from another authority, this starts a rotation, as in `PUT \
                     /api/settings/tls`.",
                refusing! { replace,
                    404 => "There is no certificate with this name. Add it with `POST /api/certificates`.",
                    409 => "The leader renews this certificate itself, or the new version cannot do something the \
                        old one can, such as serving TLS. Add yours under another name.",
                    409 => KEY_IS_BROKEN,
                    409 => "The leader serves this certificate, the new version is from another authority, and a \
                        rotation is running. Finish or abandon the rotation first.",
                },
            ),
        )
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct CertificatesDto {
    /// Whether this leader terminates TLS itself. False behind a proxy, where the certificate a browser checked
    /// belongs to the proxy and this leader holds none.
    serving_tls: bool,
    /// What a worker must be given to verify this leader.
    authority: Option<tls::Described>,
    /// What a client is shown.
    served: Option<tls::Described>,
    /// Whether an operator supplied what is being served. False means it is this leader's own entry, which it
    /// renews itself; true means replacing it is theirs to do.
    supplied: bool,
    /// Where it came from: this leader's own authority, an upload, or an order from a certificate authority.
    source: acme::Source,
    /// The list entry an upload was copied from, where one is recorded.
    entry: Option<String>,
    /// The names this leader answers to. A supplied certificate covers at least one.
    names: Vec<String>,
    /// The name the worker inside this leader reaches it by, where one runs. A supplied certificate covers it.
    worker_name: Option<String>,
    /// Set while the list entry above is not what clients are shown: a start could not serve it, and serves this
    /// leader's own certificate until one is served again (`tls::unserved`). Says why, and what to do.
    unserved: Option<String>,
    /// The authority this leader is rotating to, while it is doing so. Workers are being given it beside the one
    /// above; nothing is signed under it until they have.
    rotation: Option<RotationDto>,
}

/// An open rotation, as the page shows it.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct RotationDto {
    /// The authority being moved to, which every worker must hold before this leader signs under it.
    incoming: tls::Described,
    started_millis: i64,
    /// When this leader signs under it whatever the fleet holds.
    deadline_millis: i64,
    /// The latest the deadline can move to.
    latest_deadline_millis: i64,
    /// What the cutover puts in force.
    installs: tls::Installs,
    /// Where that comes from.
    source: acme::Source,
    /// Workers that verify this leader by an authority their operator gave them, and so take none from it. The
    /// cutover does not wait for them, and they keep working only while what they hold vouches for what is
    /// served.
    not_following: Vec<String>,
    /// Each worker the cutover waits for.
    workers: Vec<RotationWorkerDto>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
struct RotationWorkerDto {
    id: String,
    holds_incoming: bool,
}

async fn read(tls: Option<&Arc<Tls>>) -> Result<CertificatesDto, String> {
    let Some(serving) = tls else {
        return Ok(CertificatesDto {
            serving_tls: false,
            authority: None,
            served: None,
            supplied: false,
            source: acme::Source::Own,
            entry: None,
            names: Vec::new(),
            worker_name: None,
            unserved: None,
            rotation: None,
        });
    };
    let materials = tls::current(&serving.dir)?;
    let served = materials.served;
    let rotation = tls::rotation(&serving.dir)?;
    let workers = match &rotation {
        Some(state) => {
            crate::leader::registry::rotation_workers(&serving.leader, &state.incoming, state.started_millis)
                .await?
                .into_iter()
                .map(|(id, holds_incoming)| RotationWorkerDto { id, holds_incoming })
                .collect()
        }
        None => Vec::new(),
    };
    Ok(CertificatesDto {
        serving_tls: true,
        // The root that authenticates this leader, of however many the file holds. Showing the first would give an
        // operator mid-rollover the outgoing root's expiry and fingerprint -- the wrong urgency, and the wrong
        // thing to hand to a worker.
        authority: Some(tls::signing_root(&materials.ca_pem, &served)?),
        served: Some(tls::describe(&served, "the certificate")?),
        supplied: materials.supplied,
        source: acme::source(&serving.dir)?,
        entry: tls::served(&serving.dir)?.map(|entry| entry.name),
        names: serving.names.clone(),
        worker_name: serving.from_inside.clone(),
        unserved: tls::unserved(&serving.dir),
        rotation: rotation
            .map(|state| {
                Ok::<_, String>(RotationDto {
                    incoming: tls::describe(state.incoming_pem.as_bytes(), "the incoming authority")?,
                    started_millis: state.started_millis,
                    deadline_millis: state.deadline_millis,
                    latest_deadline_millis: tls::latest_deadline(&serving.dir, &state)?,
                    installs: state.installs,
                    source: acme::incoming(&state),
                    not_following: serving.leader.registry.not_taking_authority(),
                    workers,
                })
            })
            .transpose()?,
    })
}

/// What this leader is serving TLS with, or why there is nothing here to act on.
pub(crate) fn serving_tls(tls: Option<&Arc<Tls>>) -> Result<Arc<Tls>, Refusal> {
    tls.cloned().ok_or_else(|| {
        Refusal::conflict(
            "this leader does not serve TLS itself, so it holds no certificate to change. Whatever terminates TLS \
             in front of it is where its certificate lives.",
        )
    })
}

/// `GET /api/settings/tls`: what is in force, read off the files rather than remembered.
async fn show(State(state): State<Certificates>) -> Result<Envelope<CertificatesDto>, Refusal> {
    // Before reading, so a rotation whose deadline has passed is over by the time this answers rather than one
    // refresh later. Cheap where nothing is rotating, which is almost always.
    if let Some(serving) = &state.tls {
        crate::leader::registry::cut_over_if_due(&serving.leader, now_millis()).await;
    }
    answer(&state).await
}

/// What is in force, as every route here answers with.
async fn answer(state: &Certificates) -> Result<Envelope<CertificatesDto>, Refusal> {
    read(state.tls.as_ref())
        .await
        .map(Envelope::ok)
        .map_err(Refusal::unavailable)
}

/// The names this upload must serve, whatever else it carries.
///
/// One name in `names` verifying is enough to say a certificate belongs to this leader, and a public certificate
/// for `leader.example.com` cannot carry `localhost` at all. But a leader reached at several names has some that
/// nobody can be told to stop using: the worker inside this process, and the session performing the upload, which
/// a certificate dropping its name ends over the connection carrying it.
///
/// The uploading session's name only where this leader is configured to answer to it. Reached by a name it was
/// never told about, it is not serving that name today either, and refusing would block an upload that repairs
/// nothing.
pub(crate) fn must_serve(serving: &Tls, headers: &axum::http::HeaderMap) -> Vec<String> {
    let mut required: Vec<String> = serving.from_inside.iter().cloned().collect();
    // The `Host` header, not `X-Forwarded-Host`: a proxy that terminates TLS holds the certificate that matters,
    // and a header anyone can set is not a thing to check a certificate against.
    let arrived_over = headers
        .get(axum::http::header::HOST)
        .and_then(|host| host.to_str().ok())
        .and_then(crate::startup_config::split_authority)
        .map(|(host, _)| host);
    if let Some(host) = arrived_over
        && serving.names.iter().any(|name| name.eq_ignore_ascii_case(&host))
        && !required.iter().any(|name| name.eq_ignore_ascii_case(&host))
    {
        required.push(host);
    }
    required
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct InstallRequest {
    /// The name of the certificate in the list to serve. Its chain ends with its root where the platform does not
    /// hold that root.
    certificate: String,
}

/// `PUT /api/settings/tls`: serve a certificate from the list.
async fn install(
    State(state): State<Certificates>,
    actor: axum::Extension<Actor>,
    headers: axum::http::HeaderMap,
    Json(request): Json<InstallRequest>,
) -> Result<Envelope<CertificatesDto>, Refusal> {
    let serving = serving_tls(state.tls.as_ref())?;
    // Held across the whole of it. Two administrators choosing at once would otherwise interleave their checks and
    // writes, and record one certificate against the other's choice.
    let _ordered = state.auth.settings_writes.lock().await;
    serve_newest(&state, &actor, &serving, &headers, &request.certificate).await?;
    answer(&state).await
}

/// A certificate that has passed everything serving it requires.
struct Checked {
    /// The root a worker is given for it, PEM.
    ca: String,
    required: Vec<String>,
    /// Whether it is under another root than the one every worker verifies by.
    rotates: bool,
    fingerprint: String,
}

/// Everything serving `certificate` has to satisfy, before a byte is written, so a refusal leaves this leader
/// serving exactly what it served before.
fn checked(serving: &Tls, headers: &axum::http::HeaderMap, certificate: &str, key: &str) -> Result<Checked, Refusal> {
    let (chain, ca) = match tls::split_root(certificate.as_bytes(), b"") {
        Ok(Some(found)) => found,
        Ok(None) => {
            return Err(Refusal::invalid(
                "the certificate's root is missing. End the chain with the root that issued it.",
            ));
        }
        Err(e) => return Err(Refusal::invalid(e)),
    };
    let key = key.as_bytes().to_vec();
    let required = must_serve(serving, headers);
    tls::check_supplied(&chain, &key, ca.as_bytes(), &serving.names, &required).map_err(Refusal::invalid)?;
    // A certificate under the root every worker already verifies by is served at once. One under another root
    // reaches the fleet the way a new authority does: published first, served once the fleet holds it.
    let rotates = tls::supplying_changes_root(&serving.dir, &chain, ca.as_bytes()).map_err(Refusal::unavailable)?;
    // One rotation at a time: an upload that would begin one over an open rotation is refused, where a renewal
    // changes no root and is served whatever is open.
    if rotates {
        tls::rotation_may_begin(&serving.dir, tls::Installs::Supplied)?;
    }
    let fingerprint = tls::describe(&chain, "the certificate")
        .map_err(Refusal::invalid)?
        .fingerprint;
    Ok(Checked {
        ca,
        required,
        rotates,
        fingerprint,
    })
}

/// Serves the newest version of the list entry `name`, at once under the root in force, else as the rotation a
/// certificate under another root begins. Under the settings lock.
async fn serve_newest(
    state: &Certificates,
    actor: &Actor,
    serving: &Arc<Tls>,
    headers: &axum::http::HeaderMap,
    name: &str,
) -> Result<(), Refusal> {
    let unavailable = |e: String| Refusal::unavailable(e);
    let store = state.auth.store.clone();
    let wanted = name.to_string();
    let (version, certificate, key) = blocking(move || certificates::newest_certificate(store.as_ref(), &wanted))
        .await
        .map_err(|e| unavailable(e.to_string()))?
        .ok_or_else(|| Refusal::not_found(format!("there is no certificate named {name:?}")))?;
    let Checked {
        ca,
        required,
        rotates,
        fingerprint,
    } = checked(serving, headers, &certificate, &key)?;
    let entry = tls::Entry {
        name: name.to_string(),
        version,
        ca,
    };
    // Logged before anything is served, against what the certificate itself says it is.
    //
    // A switch is recorded as the rotation it begins, against the root it rotates to: the certificate is served
    // only once the fleet holds that root, and the row for serving it would otherwise be written weeks early, or
    // for a switch that is then abandoned.
    let subject = if rotates {
        (
            "authority-rotation-begun",
            root_in_force(&serving.dir).map_err(unavailable)?,
        )
    } else {
        ("certificate-supplied", fingerprint)
    };
    record(&state.auth, actor, subject.0, &subject.1).await;

    if rotates {
        let now_ms = now_millis();
        // The socket is untouched: what is served has not moved, and the intent that did is what `/api/worker/authority`
        // and the heartbeat read afresh. A fleet with nobody in it to wait for cuts over on the next read.
        tls::begin_supplied_rotation(&serving.dir, &entry, &serving.names, &required, now_ms)
            .map_err(Refusal::conflict)?;
        return Ok(());
    }
    tls::serve(&serving.dir, &entry, &serving.names, &required).map_err(Refusal::invalid)
}

/// Keeps what this leader issues and orders up to date, for as long as it runs. Each hour, and at once after the
/// encryption key is regenerated ([`crate::leader::certificates::RENEW_NOW`]), it renews each certificate it issued that is due,
/// serving the new version where it serves that one, then orders over ACME where that is due.
/// A new version reaches the workers presenting it on their next heartbeat (`leader::heartbeat`).
pub async fn keep_renewed(auth: Auth, serving: Arc<Tls>, leader: crate::leader::AppState) {
    let state = Certificates {
        auth: auth.clone(),
        tls: Some(serving.clone()),
        leader,
    };
    loop {
        tokio::select! {
            _ = tokio::time::sleep(crate::leader::api::acme::RENEWAL_TICK) => {}
            _ = crate::leader::certificates::RENEW_NOW.notified() => {}
        }
        let _pass = tracing::trace_span!(target: "certificates", "a background pass", task = "renew certificates");
        renew_issued(&state, &serving).await;
        crate::leader::api::acme::renew_if_due(&auth, &serving).await;
    }
}

/// One pass of [`keep_renewed`] over the certificates this leader issued.
async fn renew_issued(state: &Certificates, serving: &Arc<Tls>) {
    let _ordered = state.auth.settings_writes.lock().await;
    let now_ms = now_millis();
    let tried = match certificates::renew_issued(&state.leader, now_ms).await {
        Ok(tried) => tried,
        Err(e) => {
            tracing::warn!(name: "renewal_failed", target: "certificates", error = %e, "could not read the certificates to renew");
            return;
        }
    };
    let served = certificates::served_names(&serving.dir).unwrap_or_else(|e| {
        tracing::warn!(name: "served_list_unreadable", target: "heartbeats", error = %e, "which certificates the socket serves could not be read, so a renewed one is not put on it until the next pass");
        Default::default()
    });
    for (name, outcome) in tried {
        let outcome = match outcome {
            Ok(()) if served.contains(&name) => {
                (serve_newest(state, &Actor::system(), serving, &axum::http::HeaderMap::new(), &name).await)
                    .map_err(|refusal| refusal.message())
            }
            // Another entry is named, and the leader presents its own or a temporary certificate in place of it.
            Ok(()) if name == tls::OWN_ENTRY && tls::unserved(&serving.dir).is_some() => tls::choose_again(
                &serving.dir,
                &serving.names,
                serving.validity,
                serving.from_inside.as_slice(),
            ),
            outcome => outcome,
        };
        match outcome {
            Ok(()) => {
                tracing::info!(name: "renewed", target: "certificates", certificate = %name, "renewed a certificate this leader issued")
            }
            Err(e) => tracing::warn!(
                name: "renewal_failed", target: "certificates",
                certificate = %name,
                error = %e,
                "could not renew a certificate this leader issued"
            ),
        }
    }
}

/// `GET /api/certificates`: the certificates in the list.
async fn list(State(state): State<Certificates>) -> Result<Envelope<CertificateList>, Refusal> {
    certificates::list_certificates(State(state.leader)).await
}

/// `POST /api/certificates`: a certificate supplied with its key, or one this leader issues.
async fn create(
    State(state): State<Certificates>,
    actor: axum::Extension<Actor>,
    request: Json<NewCertificate>,
) -> Result<Envelope, Refusal> {
    certificates::create_certificate(State(state.leader), Some(actor), request).await
}

/// `PUT /api/certificates/{name}`: a new version of a certificate in the list. Where the leader serves it, the new
/// version has to be one it can serve, and it is served once stored.
async fn replace(
    State(state): State<Certificates>,
    actor: axum::Extension<Actor>,
    headers: axum::http::HeaderMap,
    Path(name): Path<String>,
    Json(request): Json<CertificateRequest>,
) -> Result<Envelope, Refusal> {
    let store = |request| {
        certificates::replace_certificate(
            State(state.leader.clone()),
            Some(actor.clone()),
            Path(name.clone()),
            Json(request),
        )
    };
    let Some(serving) = state.tls.clone() else {
        return store(request).await;
    };
    let _ordered = state.auth.settings_writes.lock().await;
    match certificates::served_names(&serving.dir) {
        Ok(served) if served.contains(&name) => {}
        Ok(_) => return store(request).await,
        Err(e) => return Err(Refusal::unavailable(e)),
    }
    checked(&serving, &headers, &request.certificate, &request.private_key)?;
    let stored = store(request).await?;
    serve_newest(&state, &actor, &serving, &headers, &name).await?;
    Ok(stored)
}

/// Says who made a certificate change, before it is made.
pub(crate) async fn record(auth: &Auth, actor: &Actor, what: &str, subject: &str) {
    accounts::record_async(auth.store.clone(), actor, what, "leader", subject).await;
}

/// How long an operator is willing to wait for the fleet, in hours, before this leader signs under the incoming
/// authority anyway.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RotateRequest {
    wait_hours: i64,
    /// The incoming authority's lifetime in whole days. It is explicit here:
    /// a rotation is the one time changing an authority's policy takes effect.
    authority_validity_days: Option<i64>,
    #[serde(default)]
    key_type: tls::KeyType,
}

/// At most a fortnight. A rotation held open indefinitely is one an operator forgets, and every hour of it is an
/// hour this leader's certificate is bounded by an authority it is trying to leave.
const MOST_WAIT_HOURS: i64 = 14 * 24;

/// The same guardrails as `startup_config::leader_ca_validity`, expressed in
/// the API's whole-day unit. A CA shorter than a day cannot be usefully
/// distributed; a century is already the configuration ceiling.
const MIN_AUTHORITY_VALIDITY_DAYS: i64 = 1;
const MAX_AUTHORITY_VALIDITY_DAYS: i64 = 100 * 365;

/// `POST /api/settings/tls/rotation`: mint the incoming authority and start the overlap.
///
/// Nothing a client sees changes here. The certificate this leader serves keeps its authority until the fleet has
/// had the new one long enough, which is what the wait is.
async fn begin_rotation(
    State(state): State<Certificates>,
    actor: axum::Extension<Actor>,
    Json(req): Json<RotateRequest>,
) -> Result<Envelope<CertificatesDto>, Refusal> {
    let serving = serving_tls(state.tls.as_ref())?;
    let _ordered = state.auth.settings_writes.lock().await;
    if !(1..=MOST_WAIT_HOURS).contains(&req.wait_hours) {
        return Err(Refusal::invalid(format!(
            "a rotation waits between an hour and {} days for the fleet.",
            MOST_WAIT_HOURS / 24
        )));
    }
    if matches!(
        req.authority_validity_days,
        Some(days) if !(MIN_AUTHORITY_VALIDITY_DAYS..=MAX_AUTHORITY_VALIDITY_DAYS).contains(&days)
    ) {
        return Err(Refusal::invalid(
            "an incoming authority must be valid for between one day and one hundred years.",
        ));
    }
    // What `begin_rotation` refuses for, asked before a row is written saying it happened. That call re-asks it
    // under the lock that makes the answer binding; this is only about not recording a rotation that never began.
    // Asked through the same function rather than restated here, because a copy of the list drifted once already.
    tls::rotation_may_begin(&serving.dir, tls::Installs::NextKey)?;
    let current = root_in_force(&serving.dir).map_err(Refusal::unavailable)?;
    record(&state.auth, &actor, "authority-rotation-begun", &current).await;
    let now_ms = now_millis();
    let deadline = now_ms + req.wait_hours * 60 * 60 * 1000;
    // Older GUI builds did not send this field. Keep their established
    // configured lifetime rather than turning a UI addition into an API break.
    let authority_validity = req
        .authority_validity_days
        .map(|days| std::time::Duration::from_secs(days as u64 * 24 * 60 * 60))
        .unwrap_or(serving.validity);
    // The socket is untouched: what is served has not moved, and the file that did is the one `/api/worker/authority`
    // and the heartbeat read afresh.
    tls::begin_rotation(&serving.dir, authority_validity, req.key_type, deadline, now_ms)?;
    answer(&state).await
}

/// `POST /api/settings/tls/rotation/cutover`: sign under the incoming authority now.
///
/// The operator's answer to a worker that is not coming back. Every worker without the incoming root stops
/// verifying this leader at this moment, which is why it is a button and not a timer.
async fn cut_over(
    State(state): State<Certificates>,
    actor: axum::Extension<Actor>,
    Json(req): Json<RotationNamed>,
) -> Result<Envelope<CertificatesDto>, Refusal> {
    let serving = serving_tls(state.tls.as_ref())?;
    let _ordered = state.auth.settings_writes.lock().await;
    // Every way `tls::cut_over` refuses, asked before the row saying it happened is written. A press from a page
    // showing another rotation, or a late one against an incoming root with no life left, is a refusal. A log that
    // recorded it as a cutover would be the one account of what this leader did that says the opposite.
    tls::rotation_named(&serving.dir, &req.incoming)?;
    tls::cut_over_is_possible(&serving.dir)?;
    record(&state.auth, &actor, "authority-cut-over", &req.incoming).await;
    tls::cut_over(&serving.dir, &req.incoming, serving.names.clone(), serving.validity).map_err(Refusal::conflict)?;
    // The same withdrawal the deadline performs, through the same function: an enrollment code naming the root just
    // retired brings nobody in, and which of the two paths reached the cutover is not something it should depend on.
    crate::leader::enrollment_codes::withdraw_off_authority(&serving.leader, &actor).await;
    answer(&state).await
}

/// The rotation a request acts on, by its incoming root's fingerprint: the one the page showed when it was pressed.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct RotationNamed {
    incoming: String,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeadlineRequest {
    /// As in [`RotationNamed`].
    incoming: String,
    deadline_millis: i64,
}

/// `PUT /api/settings/tls/rotation/deadline`: move when the open rotation cuts over without the fleet.
async fn move_deadline(
    State(state): State<Certificates>,
    actor: axum::Extension<Actor>,
    Json(req): Json<DeadlineRequest>,
) -> Result<Envelope<CertificatesDto>, Refusal> {
    let serving = serving_tls(state.tls.as_ref())?;
    let _ordered = state.auth.settings_writes.lock().await;
    let now_ms = now_millis();
    tls::deadline_may_move(&serving.dir, &req.incoming, req.deadline_millis, now_ms)?;
    record(&state.auth, &actor, "authority-cutover-moved", &req.incoming).await;
    tls::set_deadline(&serving.dir, &req.incoming, req.deadline_millis, now_ms)?;
    answer(&state).await
}

/// `DELETE /api/settings/tls/rotation`: drop the incoming authority and keep serving what is served.
async fn abandon_rotation(
    State(state): State<Certificates>,
    actor: axum::Extension<Actor>,
    Json(req): Json<RotationNamed>,
) -> Result<Envelope<CertificatesDto>, Refusal> {
    let serving = serving_tls(state.tls.as_ref())?;
    let _ordered = state.auth.settings_writes.lock().await;
    let rotation = tls::rotation_named(&serving.dir, &req.incoming)?;
    // Past the promotion there is nothing to go back to, and `abandon_rotation` says so. Asked before the row is
    // written, so a refused request does not leave the log claiming a rotation was abandoned.
    if tls::cut_over_began(&serving.dir).map_err(Refusal::unavailable)? {
        return Err(Refusal::conflict(
            "this leader already signs under the authority it was rotating to, so the rotation cannot be \
             abandoned. Cut it over to finish it.",
        ));
    }
    let ordered = acme::incoming(&rotation) == acme::Source::Acme;
    record(&state.auth, &actor, "authority-rotation-abandoned", &rotation.incoming).await;
    // Named, because `settings_writes` orders these handlers against each other and not against the cutover a
    // heartbeat's deadline runs. Between the check above and here, that cutover can finish this very rotation --
    // and an abandonment reported for it would be its security event describing the opposite of what happened.
    tls::abandon_rotation(&serving.dir, &req.incoming)?;
    if ordered {
        acme::abandoned(&serving.dir).map_err(Refusal::unavailable)?;
    }
    answer(&state).await
}

/// The root this leader signs under now, which is what a rotation's security event names: the authority being left.
/// Of however many the bundle holds, because after a rotation or two it leads with one kept for the workers still
/// verifying by it, and a row naming that one names the wrong authority.
pub(crate) fn root_in_force(dir: &std::path::Path) -> Result<String, String> {
    let materials = tls::current(dir)?;
    Ok(tls::signing_root(&materials.ca_pem, &materials.served)?.fingerprint)
}

#[cfg(test)]
mod renewal_tests {
    use super::*;
    use crate::leader::resolver::Resolver;

    const A_YEAR: Duration = Duration::from_secs(365 * 24 * 60 * 60);

    fn names() -> Vec<String> {
        vec!["localhost".to_string(), "127.0.0.1".to_string()]
    }

    /// A leader whose certificate chosen is the entry `supplied`, under another root.
    fn serving_another(label: &str) -> Certificates {
        let leader = crate::leader::secrets_delivery_tests::state(label);
        let dir = tls::dir_of(&leader.data_dir);
        tls::read_list(&dir, leader.store.clone());
        tls::ensure(&dir, names(), A_YEAR, &[]).expect("the leader's own");
        let theirs = tls::tests::scratch(&format!("{label}-theirs"));
        let ca = tls::ensure(&theirs, names(), A_YEAR, &[]).expect("another root").ca_pem;
        let (chain, key) = tls::to_serve(&theirs).unwrap();
        tls::tests::install(&dir, &chain, &key, &ca, &names(), &[]).expect("served");
        let origin = crate::leader::api::gate::Origin {
            value: "https://localhost".into(),
            aliases: Vec::new(),
            secure: true,
            proxied: false,
        };
        Certificates {
            auth: Auth::new(leader.store.clone(), origin, Default::default()),
            tls: None,
            leader,
        }
    }

    /// What the leader serves TLS with once its socket is up, and that socket.
    fn up(state: &Certificates) -> (Arc<Tls>, Arc<Resolver>) {
        let dir = tls::dir_of(&state.leader.data_dir);
        let socket = tls::socket(&dir).expect("a socket");
        let serving = Tls {
            dir,
            proving: Arc::new(acme::Proving::new(socket.clone(), ([127, 0, 0, 1], 0).into())),
            names: names(),
            from_inside: None,
            validity: A_YEAR,
            ordering: Default::default(),
            leader: state.leader.clone(),
        };
        (Arc::new(serving), socket)
    }

    /// The fingerprint of the newest version of the leader's own entry.
    fn own_newest(state: &Certificates) -> String {
        let (_, chain, _) = certificates::newest_certificate(state.leader.store.as_ref(), tls::OWN_ENTRY)
            .unwrap()
            .expect("the leader's own");
        tls::describe(chain.as_bytes(), "the certificate").unwrap().fingerprint
    }

    fn presented(socket: &Resolver) -> String {
        tls::fingerprint(&socket.presented()[0])
    }

    /// The leader's own entry is renewed while it stands in for the one chosen, and the socket presents the renewal.
    #[tokio::test]
    async fn a_renewal_of_the_stand_in_reaches_the_socket() {
        let state = serving_another("stand-in-renewed");
        let dir = tls::dir_of(&state.leader.data_dir);
        let list = &state.leader.store;
        list.delete_secret_version("supplied", 1, None).unwrap();
        tls::ensure(&dir, names(), A_YEAR, &[]).expect("a start with its entry gone");
        // Issued as from an hour ago for ten seconds from now, so it is past two thirds of its life.
        let (chain, key) = tls::issue(&dir, names(), Duration::from_secs(10), tls::KeyType::default()).unwrap();
        list.add_certificate_version(tls::OWN_ENTRY, &chain, &key, None)
            .unwrap();
        let (serving, socket) = up(&state);
        let due = own_newest(&state);
        assert_eq!(presented(&socket), due);

        renew_issued(&state, &serving).await;
        assert_ne!(own_newest(&state), due, "nothing was renewed");
        assert_eq!(presented(&socket), own_newest(&state));
        assert!(tls::unserved(&dir).is_some_and(|why| why.contains("supplied")));
        assert!(
            tls::current_if_agreed(&dir).is_err(),
            "workers were handed the stand-in's root"
        );
        let refused = crate::leader::enrollment_codes::authority_of(&state.leader).unwrap_err();
        assert_eq!(refused.status, axum::http::StatusCode::CONFLICT, "{refused}");
    }

    /// A start with the encryption key lost serves a temporary certificate. Once the key is regenerated, the leader
    /// presents its own from the list, and the page says the one chosen has to be chosen again.
    #[tokio::test]
    async fn regenerating_the_key_ends_the_temporary_certificate() {
        let state = serving_another("temporary-ends");
        let dir = tls::dir_of(&state.leader.data_dir);
        std::fs::remove_file(state.leader.data_dir.with_extension("key")).unwrap();
        tls::ensure(&dir, names(), A_YEAR, &[]).expect("a start with its key lost");
        let (serving, socket) = up(&state);
        assert!(tls::unserved(&dir).is_some_and(|why| why.contains("temporary")));

        let regenerated = crate::leader::api::secrets::regenerate_encryption_key(
            State(state.leader.clone()),
            axum::Extension(Actor::system()),
        )
        .await
        .unwrap();
        assert!(regenerated.succeeded(), "{:?}", regenerated.errors);
        renew_issued(&state, &serving).await;
        assert_eq!(presented(&socket), own_newest(&state));
        let why = tls::unserved(&dir).expect("the entry chosen is still not served");
        assert!(!why.contains("temporary") && why.contains("supplied"), "{why}");
    }
}
