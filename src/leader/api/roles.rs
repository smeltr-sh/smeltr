//! Managing roles: what each gives, in which area, and which provider groups give it.
//!
//! A role takes effect for whoever holds it on their next request, and for someone newly added to one of its groups
//! at their next sign-in. The built-in administrator role holds everything: it is never removed, and only its groups
//! change. Behind the gate and needing an administrator, like every other change to who may do what.

use std::collections::BTreeMap;

use crate::leader::envelope::{Envelope, Refusal};
use axum::Json;
use axum::extract::{Path, State};

use crate::config_file::{SHARED_DIR, group_subtree};
use crate::leader::access::{ADMINISTRATOR, Level, Role};
use crate::leader::accounts;
use crate::leader::store::Actor;

use crate::leader::api::accounts::{store_call, unprintable};
use crate::leader::api::gate::Auth;
use crate::leader::api::route_list::{Methods, Routes, refusing};

pub(crate) fn routes() -> Routes<Auth> {
    Routes::new()
        .route(
            "/api/roles",
            Methods::new().get(
                "List the roles",
                "`areas` is what a role lets an account do in each area, and `groups` are the \
                     groups at the OpenID provider that give the role. The role with `builtIn` true \
                     is `administrator`. It allows everything, so its `areas` is empty.",
                list_roles,
            ),
        )
        .route(
            "/api/roles/{name}",
            Methods::new()
                .put(
                    "Create or replace a role",
                    "If the role exists, the request replaces all of it. If you leave out `groups` \
                     or `areas`, the role then has none, so send both, starting from `GET \
                     /api/roles`. Write each name in `groups` exactly as the OpenID provider sends \
                     it. For the role `administrator`, send only `groups`. If you leave `groups` \
                     out, no group at the OpenID provider gives that role any more.\n\n\
                     Each key in `areas` is `shared` or a worker group's ID. A `viewer` can read \
                     the area and its samples, run previews, and capture records. An `editor` can \
                     also save changes to it on a branch. A `deployer` can also approve and deploy \
                     changes to it.\n\n\
                     The change applies to each account with the role from its next request on. If \
                     a person's roles then give no level in any area, the person is signed out.",
                    put_role,
                )
                .delete(
                    "Delete a role",
                    "Check who has the role first, with `GET /api/accounts`, because the request is \
                     not refused when accounts still have it. The role is taken from every account \
                     that has it. From its next request on, an account loses what only that role \
                     allowed. A person who has no other role can no longer sign in.\n\n\
                     If you create the role again, you must give it to `local` and `key` accounts \
                     again.",
                    refusing! { delete_role,
                        404 => "There is no role with this name. Look it up in `GET /api/roles`.",
                        409 => "The role `administrator` can never be deleted.",
                    },
                ),
        )
}

/// The longest role or group name, in characters. A provider group can be a distinguished name, which runs long;
/// past this it is not one a person would type into a claim mapping.
const MAX_NAME_CHARS: usize = 256;

/// A role as the API carries it.
#[derive(serde::Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RoleDto {
    pub name: String,
    /// The administrator role, which holds everything and is never removed.
    pub built_in: bool,
    pub groups: Vec<String>,
    pub areas: BTreeMap<String, Level>,
}

impl From<Role> for RoleDto {
    fn from(role: Role) -> RoleDto {
        RoleDto {
            built_in: role.name == ADMINISTRATOR,
            name: role.name,
            groups: role.groups,
            areas: role.areas,
        }
    }
}

/// `PUT /api/roles/{name}`'s body. A level is read as a string so an unknown one is answered with a sentence, not
/// a decoder's error.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PutRole {
    #[serde(default)]
    pub groups: Vec<String>,
    #[serde(default)]
    #[schemars(with = "BTreeMap<String, Level>")]
    pub areas: BTreeMap<String, String>,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct Roles {
    roles: Vec<RoleDto>,
}

/// `GET /api/roles`: every role, by name.
async fn list_roles(State(auth): State<Auth>) -> Result<Envelope<Roles>, Refusal> {
    let store = auth.store.clone();
    let roles = store_call(move || store.list_roles()).await?;
    Ok(Envelope::ok(Roles {
        roles: roles.into_iter().map(RoleDto::from).collect(),
    }))
}

/// `PUT /api/roles/{name}`: create the role, or replace it whole. The administrator role takes only its groups.
async fn put_role(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(name): Path<String>,
    Json(request): Json<PutRole>,
) -> Result<Envelope<RoleDto>, Refusal> {
    let role = role_of(name, request).map_err(Refusal::invalid)?;
    let event = accounts::event_for(&actor, "role-put", &role.name, "ok");
    let store = auth.store.clone();
    let written = role.clone();
    store_call(move || store.put_role(&written, &event)).await?;
    Ok(Envelope::ok(RoleDto::from(role)))
}

/// `DELETE /api/roles/{name}`. Whoever held only this role is signed out at their next request.
async fn delete_role(
    State(auth): State<Auth>,
    actor: axum::Extension<Actor>,
    Path(name): Path<String>,
) -> Result<Envelope, Refusal> {
    if name == ADMINISTRATOR {
        accounts::record_async(auth.store.clone(), &actor, "role-delete", &name, "refused").await;
        return Err(Refusal::conflict(
            "the administrator role is built in and cannot be deleted",
        ));
    }
    let event = accounts::event_for(&actor, "role-delete", &name, "ok");
    let store = auth.store.clone();
    let target = name.clone();
    if store_call(move || store.delete_role(&target, &event)).await? {
        return Ok(Envelope::done());
    }
    accounts::record_async(auth.store.clone(), &actor, "role-delete", &name, "refused").await;
    Err(Refusal::not_found("there is no role by that name"))
}

/// The role `request` describes under `name`, checked. `Err` carries the sentence to answer with.
fn role_of(name: String, request: PutRole) -> Result<Role, String> {
    if name.is_empty() || name.chars().count() > MAX_NAME_CHARS {
        return Err(format!("a role's name is between 1 and {MAX_NAME_CHARS} characters"));
    }
    if name.chars().any(unprintable) {
        return Err("a role's name holds no control or invisible characters".to_string());
    }
    if name == ADMINISTRATOR && !request.areas.is_empty() {
        return Err("the administrator role holds everything, so only its groups can be changed".to_string());
    }
    let mut groups: Vec<String> = Vec::new();
    for group in request.groups {
        if group.is_empty() || group.chars().count() > MAX_NAME_CHARS {
            return Err(format!("a group's name is between 1 and {MAX_NAME_CHARS} characters"));
        }
        // Only controls are refused, because a group's name must match what the provider sends, character for
        // character, and nothing says a provider sends no invisible characters.
        if group.chars().any(char::is_control) {
            return Err("a group's name holds no control characters".to_string());
        }
        if !groups.contains(&group) {
            groups.push(group);
        }
    }
    let mut areas = BTreeMap::new();
    for (area, level) in request.areas {
        if area != SHARED_DIR && group_subtree(&area).is_err() {
            return Err(format!("{area:?} is neither {SHARED_DIR} nor a worker group id"));
        }
        let Some(level) = Level::parse(&level) else {
            return Err(format!("{level:?} is not a level: viewer, editor or deployer"));
        };
        areas.insert(area, level);
    }
    Ok(Role { name, groups, areas })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(areas: &[(&str, &str)]) -> PutRole {
        PutRole {
            groups: Vec::new(),
            areas: areas.iter().map(|(a, l)| (a.to_string(), l.to_string())).collect(),
        }
    }

    #[test]
    fn a_role_names_levels_in_shared_and_in_groups() {
        let role = role_of(
            "smeltr-payments".into(),
            request(&[("shared", "viewer"), ("payments", "deployer")]),
        )
        .unwrap();
        assert_eq!(role.name, "smeltr-payments");
        assert_eq!(role.areas["shared"], Level::Viewer);
        assert_eq!(role.areas["payments"], Level::Deployer);
    }

    /// A distinguished name is a provider group too, commas, equals signs and spaces included. A group named twice
    /// is kept once.
    #[test]
    fn a_group_is_as_the_provider_sends_it() {
        let dn = "CN=Smeltr Editors,OU=Groups,DC=example,DC=com".to_string();
        let mut asked = request(&[]);
        asked.groups = vec![dn.clone(), "smeltr-editors".into(), dn.clone()];
        let role = role_of("editors".into(), asked).unwrap();
        assert_eq!(role.groups, vec![dn, "smeltr-editors".to_string()]);
    }

    #[test]
    fn a_group_is_bounded() {
        for bad in [String::new(), "a".repeat(MAX_NAME_CHARS + 1), "a\nb".into()] {
            let mut asked = request(&[]);
            asked.groups = vec![bad.clone()];
            assert!(role_of("r".into(), asked).is_err(), "{bad:?}");
        }
    }

    /// Model, point 3: the administrator role holds everything, so it gives no level in an area; its groups change.
    #[test]
    fn the_administrator_role_takes_only_groups() {
        assert!(role_of(ADMINISTRATOR.into(), request(&[("payments", "viewer")])).is_err());
        let mut asked = request(&[]);
        asked.groups = vec!["smeltr-admins".into()];
        assert_eq!(
            role_of(ADMINISTRATOR.into(), asked).unwrap().groups,
            vec!["smeltr-admins"]
        );
    }

    #[test]
    fn a_name_is_bounded() {
        assert!(role_of(String::new(), request(&[])).is_err());
        assert!(role_of("a".repeat(MAX_NAME_CHARS), request(&[])).is_ok());
        assert!(role_of("a".repeat(MAX_NAME_CHARS + 1), request(&[])).is_err());
        assert!(role_of("a\nb".into(), request(&[])).is_err());
        assert!(role_of("a\u{202E}b".into(), request(&[])).is_err());
        assert!(role_of("a\u{200B}b".into(), request(&[])).is_err());
    }

    /// A group's name is the provider's, so it is taken as the provider might send it.
    #[test]
    fn a_groups_name_may_hold_what_a_provider_sends() {
        let asked = PutRole {
            groups: vec!["a\u{200B}b".into()],
            areas: BTreeMap::new(),
        };
        assert_eq!(role_of("r".into(), asked).unwrap().groups, vec!["a\u{200B}b"]);
    }

    #[test]
    fn an_unknown_level_is_refused() {
        let refused = role_of("r".into(), request(&[("payments", "owner")])).unwrap_err();
        assert!(refused.contains("owner"), "{refused}");
        assert!(role_of("r".into(), request(&[("payments", "Viewer")])).is_err());
    }

    #[test]
    fn an_area_is_shared_or_a_group_id() {
        for bad in ["", "../etc", "a/b", "groups/payments"] {
            assert!(role_of("r".into(), request(&[(bad, "viewer")])).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_body_takes_nothing_it_does_not_know() {
        assert!(serde_json::from_str::<PutRole>(r#"{"groups":["g"],"areas":{}}"#).is_ok());
        assert!(serde_json::from_str::<PutRole>(r#"{"administrator":true,"areas":{}}"#).is_err());
    }

    /// The handlers behind the gate, mounted as the leader mounts them.
    mod served {
        use super::*;

        use std::path::Path as FsPath;
        use std::sync::Arc;
        use std::time::Instant;

        use crate::leader::store::{OidcSignIn, Store, UserRecord};
        use axum::Router;
        use axum::routing::put;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        use crate::leader::api::gate::{CSRF_HEADER, Origin, require_principal};

        const ORIGIN: &str = "http://127.0.0.1:4000";

        fn store() -> Arc<Store> {
            let key = std::env::temp_dir().join(format!(
                "smeltr-roles-api-{}-{}.key",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            Arc::new(crate::leader::store::Store::open(FsPath::new(":memory:"), &key).unwrap())
        }

        /// An OIDC account given the administrator role by its group.
        fn administrator(store: &Store) -> UserRecord {
            let admins = Role {
                name: ADMINISTRATOR.into(),
                groups: vec!["smeltr-admins".into()],
                areas: BTreeMap::new(),
            };
            let event = accounts::event_for(&Actor::system(), "role-put", &admins.name, "ok");
            store.put_role(&admins, &event).unwrap();
            let groups = admins.groups.clone();
            let new_id = accounts::generate_user_id();
            let created = accounts::event_for(&Actor::system(), "account-create", &new_id, "ok");
            store
                .oidc_sign_in(
                    OidcSignIn {
                        issuer: "https://idp.example.com",
                        subject: "ada",
                        display_name: "ada",
                        groups: &groups,
                        login: None,
                        new_id: &new_id,
                        at: 0,
                    },
                    &created,
                )
                .unwrap()
        }

        async fn serve(auth: Auth) -> std::net::SocketAddr {
            let app = Router::new()
                .route("/api/roles/{name}", put(put_role).delete(delete_role))
                .with_state(auth.clone())
                .route_layer(axum::middleware::from_fn_with_state(auth, require_principal));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            at
        }

        async fn ask(
            at: std::net::SocketAddr,
            auth: &Auth,
            user: &UserRecord,
            method: &str,
            target: &str,
            body: &str,
        ) -> (u16, String) {
            let issued = auth
                .sessions
                .issue(&user.id, user.generation, false, Instant::now())
                .unwrap();
            let request = format!(
                "{method} {target} HTTP/1.1\r\nHost: {at}\r\nCookie: {}={}\r\nOrigin: {ORIGIN}\r\n{CSRF_HEADER}: {}\r\n\
                 Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                auth.origin.cookie_name(),
                issued.token,
                issued.session.csrf,
                body.len(),
            );
            let mut stream = tokio::net::TcpStream::connect(at).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut answer = String::new();
            stream.read_to_string(&mut answer).await.unwrap();
            let status = answer.split(' ').nth(1).unwrap().parse().unwrap();
            let body = answer
                .split_once("\r\n\r\n")
                .map(|(_, b)| b.to_string())
                .unwrap_or_default();
            (status, body)
        }

        fn auth(store: Arc<Store>) -> Auth {
            let origin = Origin {
                value: ORIGIN.into(),
                aliases: Vec::new(),
                secure: false,
                proxied: false,
            };
            Auth::new(store, origin, Default::default())
        }

        /// Keycloak sends a subgroup as its path, `/team/sub`; percent-encoded, it is one segment of the route.
        #[tokio::test]
        async fn a_group_path_is_one_role_name() {
            let store = store();
            let ada = administrator(store.as_ref());
            let auth = auth(store.clone());
            let at = serve(auth.clone()).await;

            let (status, body) = ask(
                at,
                &auth,
                &ada,
                "PUT",
                "/api/roles/%2Fteam%2Fsub",
                r#"{"areas":{"payments":"editor"}}"#,
            )
            .await;
            assert_eq!(status, 200, "{body}");
            assert!(store.list_roles().unwrap().iter().any(|r| r.name == "/team/sub"));

            let (status, body) = ask(at, &auth, &ada, "DELETE", "/api/roles/%2Fteam%2Fsub", "").await;
            assert_eq!(status, 200, "{body}");
            assert!(!store.list_roles().unwrap().iter().any(|r| r.name == "/team/sub"));
        }

        /// Model, point 3: the administrator role always exists, and gives no level in an area.
        #[tokio::test]
        async fn the_administrator_role_stays_and_only_its_groups_change() {
            let store = store();
            let ada = administrator(store.as_ref());
            let auth = auth(store.clone());
            let at = serve(auth.clone()).await;

            let (status, body) = ask(at, &auth, &ada, "DELETE", "/api/roles/administrator", "").await;
            assert_eq!(status, 409, "{body}");
            let (status, body) = ask(
                at,
                &auth,
                &ada,
                "PUT",
                "/api/roles/administrator",
                r#"{"groups":["smeltr-admins"],"areas":{"payments":"viewer"}}"#,
            )
            .await;
            assert_eq!(status, 422, "{body}");
            let (status, body) = ask(
                at,
                &auth,
                &ada,
                "PUT",
                "/api/roles/administrator",
                r#"{"groups":["smeltr-admins","smeltr-ops"]}"#,
            )
            .await;
            assert_eq!(status, 200, "{body}");
            let roles = store.list_roles().unwrap();
            let admin = roles.iter().find(|r| r.name == ADMINISTRATOR).unwrap();
            assert_eq!(admin.groups, vec!["smeltr-admins", "smeltr-ops"]);
        }
    }
}
