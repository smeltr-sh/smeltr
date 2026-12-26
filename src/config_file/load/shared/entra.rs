//! Event Hubs, and signing in with Microsoft Entra.

use super::*;

/// The bootstrap address of an Event Hubs namespace: a bare name is in Azure's public cloud, and a host without a port
/// is reached on 9093, Event Hubs' Kafka port.
pub(crate) fn event_hubs_brokers(namespace: &str) -> String {
    let namespace = namespace.trim();
    if !namespace.contains('.') && !namespace.contains(':') {
        format!("{namespace}.servicebus.windows.net:9093")
    } else if namespace.contains(':') {
        namespace.to_string()
    } else {
        format!("{namespace}:9093")
    }
}

/// What signs a Kafka client in to an Event Hubs namespace at `brokers`, as `sign_in` says: its connection string as
/// the password, else an Entra token for the namespace, obtained with a service principal's secret or, naming
/// neither, from the host's managed identity: the one `managedIdentityClientId` names, else the host's own
/// (`io::kafka::apply_client_config` completes that one on the worker).
pub(in super::super) fn event_hubs_props(
    brokers: &str,
    connection_string: Option<&SecretRefDto>,
    sign_in: &EntraSignInDto,
) -> KafkaProps {
    // Event Hubs always negotiates TLS; only the emulator, on this host, does not.
    let protocol = if brokers.split(',').all(on_loopback) {
        "SASL_PLAINTEXT"
    } else {
        "SASL_SSL"
    };
    // An Entra token is for the namespace, named by its host.
    let namespace = brokers.split(',').next().unwrap_or_default();
    let host = match crate::startup_config::split_authority(namespace) {
        // An IPv6 literal keeps its brackets in a URL.
        Some((h, _)) if h.contains(':') => format!("[{h}]"),
        Some((h, _)) => h,
        None => namespace.to_string(),
    };
    let literal = |pairs: &[(&str, String)]| -> Vec<(String, String)> {
        (pairs.iter().map(|(k, v)| (k.to_string(), v.clone()))).collect()
    };
    // More than one credential, or part of a principal, is refused where the fields are checked.
    if let Some(connection_string) = connection_string {
        return KafkaProps {
            literal: literal(&[
                ("sasl.mechanism", "PLAIN".into()),
                ("sasl.username", "$ConnectionString".into()),
                ("security.protocol", protocol.into()),
            ]),
            credentials: vec![("sasl.password".to_string(), to_secret_ref(connection_string))],
        };
    }
    match to_entra_sign_in(sign_in) {
        EntraSignIn::ServicePrincipal {
            authority,
            tenant_id,
            client_id,
            secret,
        } => {
            let authority = authority.as_deref().unwrap_or(crate::io::entra_authority(&host));
            KafkaProps {
                literal: literal(&[
                    ("sasl.mechanism", "OAUTHBEARER".into()),
                    ("sasl.oauthbearer.method", "oidc".into()),
                    ("sasl.oauthbearer.client.id", client_id),
                    (
                        "sasl.oauthbearer.token.endpoint.url",
                        format!("{authority}/{tenant_id}/oauth2/v2.0/token"),
                    ),
                    ("sasl.oauthbearer.scope", format!("https://{host}/.default")),
                    ("security.protocol", protocol.into()),
                ]),
                credentials: vec![("sasl.oauthbearer.client.secret".to_string(), secret)],
            }
        }
        EntraSignIn::ManagedIdentity { client_id } => KafkaProps {
            literal: literal(&[
                ("sasl.mechanism", "OAUTHBEARER".into()),
                ("sasl.oauthbearer.method", "oidc".into()),
                ("sasl.oauthbearer.metadata.authentication.type", "azure_imds".into()),
                (
                    "sasl.oauthbearer.config",
                    match client_id {
                        Some(client_id) => format!(
                            "query=api-version={IMDS_API_VERSION}&resource=https://{host}&client_id={client_id}"
                        ),
                        None => format!("query=api-version={IMDS_API_VERSION}&resource=https://{host}"),
                    },
                ),
                ("security.protocol", protocol.into()),
            ]),
            credentials: Vec::new(),
        },
    }
}

/// Whether `url` names anything after its host: a path, a query or a fragment.
pub(in super::super) fn names_a_path(url: &str) -> bool {
    let url = url.trim();
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    rest.find(['/', '?', '#']).is_some_and(|i| rest[i..] != *"/")
}

/// Refuses an Event Hubs namespace that is blank or is not a name, a host name or `host:port`.
pub(in super::super) fn check_event_hubs_namespace(namespace: &str, what: &str, errors: &mut ItemErrors<'_>) {
    if namespace.trim().is_empty() {
        errors.at("namespace").push(format!("{what} names no namespace"));
    } else if namespace.contains([',', '/', '?', '#', '\\', '@'])
        || web_url(&format!("https://{}", namespace.trim())).is_none()
    {
        errors.at("namespace").push(format!(
            "{what} names the namespace {namespace:?}; give its name, such as \"acme\", or its host name, such as \
             \"acme.servicebus.usgovcloudapi.net\", without a scheme or a path"
        ));
    }
}

/// Refuses a managed identity's client id that is not one: Azure names an identity by a GUID, and the id is sent
/// in the metadata service's query.
fn check_managed_identity_client_id(client_id: Option<&str>, what: &str, errors: &mut ItemErrors<'_>) {
    let Some(client_id) = client_id.map(str::trim).filter(|c| !c.is_empty()) else {
        return;
    };
    if !client_id.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
        errors.at("managedIdentityClientId").push(format!(
            "{what} has the `client id` {client_id:?}, which is not a client id. Give the managed identity's \
             client id, a GUID, not its name or resource id"
        ));
    }
}

/// Refuses an Event Hubs sign-in that names more than one credential, part of a service principal, or an empty or
/// unused field.
pub(in super::super) fn check_event_hubs_sign_in(
    connection_string: Option<&SecretRefDto>,
    a: &EntraSignInDto,
    what: &str,
    errors: &mut ItemErrors<'_>,
) {
    let named: &[&str] = if connection_string.is_some() {
        &["connectionString"]
    } else {
        &[]
    };
    check_entra_sign_in(a, named, &["connection string"], what, errors);
}

/// Refuses an Entra sign-in that names more than one credential, part of a service principal, or an empty or unused
/// field. `takes` are the labels of the kind's own credentials it may name in place of Entra's, and `named` the
/// settings of them it names.
pub(in super::super) fn check_entra_sign_in(
    a: &EntraSignInDto,
    named: &[&'static str],
    takes: &[&'static str],
    what: &str,
    errors: &mut ItemErrors<'_>,
) {
    let principal = [a.tenant_id.is_some(), a.client_id.is_some(), a.client_secret.is_some()];
    if principal.contains(&true) && principal.contains(&false) {
        let missing = match (&a.tenant_id, &a.client_id) {
            (None, _) => "tenantId",
            (_, None) => "clientId",
            _ => "clientSecret",
        };
        errors.at(missing).push(format!(
            "{what} names part of a service principal. Name `tenant id`, `client id` and `client secret` \
             together, or none of them"
        ));
    }
    let managed = a.managed_identity_client_id.is_some();
    if named.len() + usize::from(principal.contains(&true)) + usize::from(managed) > 1 {
        // Two or more named: the managed identity, or else one of the kind's own credentials, is one of them.
        let field = if managed {
            "managedIdentityClientId"
        } else {
            named.first().copied().unwrap_or("clientSecret")
        };
        let others: String = takes.iter().map(|o| format!("`{o}`, ")).collect();
        errors.at(field).push(format!(
            "{what} names more than one credential. Name one of {others}a service principal and \
             a managed identity's `client id`, or none to use the host's managed identity"
        ));
    }
    if a.auth_endpoint.is_some() && a.client_secret.is_none() {
        errors.at("clientSecret").push(format!(
            "{what} has an `auth endpoint` and no `client secret`; only a service principal obtains a token there"
        ));
    }
    if let Some(endpoint) = a.auth_endpoint.as_deref().filter(|e| names_a_path(e)) {
        errors.at("authEndpoint").push(format!(
            "{what} has `auth endpoint` {endpoint:?}; give the sign-in host alone, such as \
             \"https://login.microsoftonline.us\": the tenant follows it from `tenant id`"
        ));
    }
    check_managed_identity_client_id(a.managed_identity_client_id.as_deref(), what, errors);
    for (field, label, value) in [
        ("authEndpoint", "auth endpoint", &a.auth_endpoint),
        ("tenantId", "tenant id", &a.tenant_id),
        ("clientId", "client id", &a.client_id),
        ("managedIdentityClientId", "client id", &a.managed_identity_client_id),
    ] {
        check_not_blank(value.as_deref(), field, label, what, errors);
    }
}

/// How `sign_in` signs in, as a worker does it. The fields are checked first, so a partial service principal is
/// never seen.
pub(in super::super) fn to_entra_sign_in(sign_in: &EntraSignInDto) -> EntraSignIn {
    match (&sign_in.tenant_id, &sign_in.client_id, &sign_in.client_secret) {
        (Some(tenant_id), Some(client_id), Some(secret)) => EntraSignIn::ServicePrincipal {
            authority: (sign_in.auth_endpoint.as_deref()).map(|a| a.trim().trim_end_matches('/').to_string()),
            tenant_id: tenant_id.trim().to_string(),
            client_id: client_id.trim().to_string(),
            secret: to_secret_ref(secret),
        },
        _ => EntraSignIn::ManagedIdentity {
            client_id: (sign_in.managed_identity_client_id.as_deref()).map(|c| c.trim().to_string()),
        },
    }
}
