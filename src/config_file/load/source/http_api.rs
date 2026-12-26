use super::super::shared::*;
use super::SourceSpec;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HttpApiSourceDto {
    /// The whole address asked, with any fixed query parameters.
    url: String,
    /// `"GET"` (default) or `"POST"`.
    #[serde(default, skip_serializing_if = "ApiMethodDto::is_default")]
    pub(crate) method: ApiMethodDto,
    /// The JSON every POST carries. Absent is a POST of nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body: Option<serde_json::Value>,
    /// Header name -> its value, committed to the config repository.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    headers: BTreeMap<String, String>,
    /// Header name -> the credential holding its value.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    credentials: BTreeMap<String, SecretRefDto>,
    #[serde(flatten)]
    tls: TlsDto,
    /// Where one payload of an answer ends and the next starts. Absent is the whole answer.
    #[serde(flatten)]
    pub(crate) framing: FramingSettingsDto,
    /// How a record's bytes become text. See [`EncodingLabel`].
    #[serde(default, skip_serializing_if = "EncodingLabel::is_default")]
    encoding: EncodingLabel,
    /// Whether a poll follows each answer's `Link: rel="next"` to the next page.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    follow_links: bool,
    /// The query parameter that asks for what happened since a time, sent the start of the last poll whose
    /// records every destination took. Absent reads everything every poll.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    since_param: Option<String>,
    /// How many seconds before the last poll's start `sinceParam` asks from, for an API that records late.
    #[serde(default, skip_serializing_if = "is_zero")]
    since_overlap_secs: u64,
    #[serde(default, skip_serializing_if = "PollIntervalSecs::is_default")]
    poll_interval_secs: PollIntervalSecs,
    /// What the first poll asks for, with `sinceParam`.
    #[serde(default, skip_serializing_if = "ListStartDto::is_default")]
    pub(crate) start: ListStartDto,
    /// Signing in as an app for the token every request carries.
    #[serde(flatten)]
    pub(crate) sign_in: AppSignInDto,
    #[serde(flatten, default)]
    unknown: NoUnknownKeys,
}

impl SourceSpec for HttpApiSourceDto {
    fn check(&self, s: &SourceDto, errors: &mut ItemErrors<'_>) {
        let what = format!("source {:?}", s.id);
        check_api_source(&what, ("url", &self.url), &self.tls, self.poll_interval_secs, errors);
        check_http_headers(
            &what,
            &self.headers,
            &self.credentials,
            SOURCE_HEADERS,
            "for every request",
            errors,
        );
        check_app_sign_in(&what, &self.sign_in, &self.headers, &self.credentials, errors);
        check_encoding(&self.encoding, &s.id, errors);
        check_framing(
            FramingCheck {
                dto: &self.framing,
                default: FramingDto::Object,
                id: &s.id,
                max: crate::io::PAYLOAD_RESERVE,
                unit: "record",
            },
            errors,
        );
        if self.body.is_some() && self.method != ApiMethodDto::Post {
            errors.at("body").push(format!(
                "{what} sends a `body` only with a POST; set `method` to \"POST\""
            ));
        }
        match &self.since_param {
            Some(param) if param.is_empty() || !param.bytes().all(is_query_name_byte) => errors.at("sinceParam").push(
                format!("{what} names the query parameter {param:?}; a name is letters, digits and -._~[] only"),
            ),
            Some(param)
                if reqwest::Url::parse(self.url.trim())
                    .is_ok_and(|u| u.query_pairs().any(|(name, _)| name == param.as_str())) =>
            {
                errors.at("sinceParam").push(format!(
                    "{what} asks for {param:?} in its URL already, and `since parameter` adds it on every poll; \
                         take it out of the URL"
                ))
            }
            Some(_) => {}
            None => {
                if self.since_overlap_secs != 0 {
                    errors.at("sinceOverlapSecs").push(format!(
                        "{what} sets `overlap seconds` and no `since parameter`; the overlap is how far back `since parameter` \
                             asks from"
                    ));
                }
                if self.start != ListStartDto::Everything {
                    errors.at("start").push(format!(
                        "{what} starts at new records and has no `since parameter` to ask for them with; with \
                             none, every poll reads everything"
                    ));
                }
            }
        }
    }

    fn to_kind(&self) -> SourceKind {
        let Self {
            unknown: _,
            url,
            method,
            body,
            headers,
            credentials,
            tls: _,
            framing,
            encoding: _,
            follow_links,
            since_param,
            since_overlap_secs,
            poll_interval_secs,
            start,
            sign_in,
        } = self;
        SourceKind::Api(crate::io::settings::ApiSourceConfig {
            api: crate::io::settings::Api::HttpApi(Box::new(crate::io::settings::HttpApiConfig {
                url: url.trim().to_string(),
                method: match method {
                    ApiMethodDto::Get => crate::io::settings::ApiMethod::Get,
                    ApiMethodDto::Post => crate::io::settings::ApiMethod::Post,
                },
                body: body.as_ref().map(|b| b.to_string()),
                headers: headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                credentials: credentials.iter().map(|(k, r)| (k.clone(), to_secret_ref(r))).collect(),
                framing: to_framing(framing, FramingDto::Object),
                follow_links: *follow_links,
                since: since_param.as_ref().map(|param| crate::io::settings::Since {
                    param: param.clone(),
                    overlap: Duration::from_secs(*since_overlap_secs),
                    start: match start {
                        ListStartDto::Everything => ListStart::Everything,
                        ListStartDto::New => ListStart::New,
                    },
                }),
                sign_in: to_app_sign_in(sign_in),
            })),
            poll_interval: Duration::from_secs(poll_interval_secs.0),
        })
    }

    fn secrets(&self) -> Vec<(&'static str, &SecretRefDto)> {
        let Self {
            credentials, sign_in, ..
        } = self;
        (credentials.values().map(|r| ("credentials", r)))
            .chain(sign_in.secrets())
            .collect()
    }

    fn secrets_mut(&mut self) -> Vec<&mut SecretRefDto> {
        let Self {
            credentials, sign_in, ..
        } = self;
        credentials.values_mut().chain(sign_in.secrets_mut()).collect()
    }

    fn urls(&self) -> Vec<(&'static str, &str)> {
        std::iter::once(("url", self.url.as_str()))
            .chain(self.sign_in.urls())
            .collect()
    }

    fn tls(&self) -> Option<TlsDto> {
        Some(self.tls.clone())
    }

    fn declared_meta(&self) -> SourceMeta {
        SourceMeta::HTTP_API
    }

    fn encoding(&self) -> Encoding {
        self.encoding.encoding()
    }

    fn single_worker(&self) -> bool {
        true
    }
}

/// An app's sign-in, once [`check_app_sign_in`] passed it. `None` from one naming nothing.
fn to_app_sign_in(dto: &AppSignInDto) -> Option<crate::io::settings::AppSignIn> {
    use crate::io::settings::{AppProof, AppSignIn, TokenAt};
    let given = |v: &Option<String>| v.as_deref().map(str::trim).filter(|v| !v.is_empty()).map(String::from);
    let token_at = match (given(&dto.token_url), given(&dto.issuer)) {
        (Some(url), _) => TokenAt::Url(url),
        (None, Some(issuer)) => TokenAt::Issuer(issuer),
        (None, None) => return None,
    };
    let proof = match (&dto.client_secret, &dto.private_key) {
        (Some(secret), _) => AppProof::Secret(to_secret_ref(secret)),
        (None, Some(key)) => AppProof::Key {
            private_key: to_secret_ref(key),
            key_id: given(&dto.key_id),
        },
        (None, None) => return None,
    };
    Some(AppSignIn {
        client_id: given(&dto.client_id)?,
        token_at,
        scope: given(&dto.scope),
        proof,
    })
}

/// That an app's sign-in names an app, one proof and one place to sign in, and that nothing else sets the header
/// its token goes in.
fn check_app_sign_in(
    what: &str,
    sign_in: &AppSignInDto,
    headers: &BTreeMap<String, String>,
    credentials: &BTreeMap<String, SecretRefDto>,
    errors: &mut ItemErrors<'_>,
) {
    if sign_in.is_empty() {
        return;
    }
    let given = |v: &Option<String>| v.as_deref().is_some_and(|v| !v.trim().is_empty());
    if !given(&sign_in.client_id) {
        errors.at("clientId").push(format!(
            "{what} names part of an app's sign-in and no `client id`; give the app's `client id`, or drop the rest"
        ));
    }
    match (&sign_in.client_secret, &sign_in.private_key) {
        (Some(_), Some(_)) => errors.at("clientSecret").push(format!(
            "{what} names both a `client secret` and a `private key`; give the one the app signs in with"
        )),
        (None, None) => errors.at("clientSecret").push(format!(
            "{what} signs in as an app and names no `client secret` or `private key`; give the one the app signs in with"
        )),
        _ => {}
    }
    if sign_in.key_id.is_some() && sign_in.private_key.is_none() {
        errors.at("keyId").push(format!(
            "{what} names a `key id` with no `private key`; give it beside `private key`, or drop it"
        ));
    }
    match (given(&sign_in.token_url), given(&sign_in.issuer)) {
        (true, true) => errors.at("tokenUrl").push(format!(
            "{what} names both a `token URL` and an `issuer`; give the token endpoint, or the issuer that names it"
        )),
        (false, false) => errors.at("tokenUrl").push(format!(
            "{what} signs in as an app and names no `token URL` or `issuer`; give the token endpoint, or the issuer \
             that names it"
        )),
        _ => {}
    }
    // Plain HTTP to a token endpoint loads, as every address a credential goes to does. An issuer's discovery is
    // held to the leader's own login rule, which takes plain HTTP on this host alone.
    if let Some(url) = sign_in
        .token_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !plain_off_this_host(u))
        && let Err(e) = crate::io::discovery::check_url(url, true)
    {
        errors.at("tokenUrl").push(format!("{what} signs in at {e}"));
    }
    if let Some(issuer) = sign_in.issuer.as_deref().map(str::trim)
        && let Err(e) = crate::io::discovery::check_issuer(issuer)
    {
        errors.at("issuer").push(format!("{what} names the issuer {e}"));
    }
    if let Some((map, name)) = (headers.keys().map(|k| ("headers", k)))
        .chain(credentials.keys().map(|k| ("credentials", k)))
        .find(|(_, name)| name.eq_ignore_ascii_case("authorization"))
    {
        errors.at(map).push(format!(
            "{what} sets the header {name:?} and signs in as an app, whose token goes there; give one"
        ));
    }
}

/// Headers smeltr sets on every request an API source sends, by their lowercase names.
const SOURCE_HEADERS: &[&str] = &["content-length", "transfer-encoding", "host"];

/// A byte a query parameter's name may hold without being escaped.
fn is_query_name_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"-._~[]".contains(&b)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The GUI's `APP_SIGN_IN` (`gui-frontend/src/http.ts`) names every field of an app sign-in, as the load reads them.
    #[test]
    fn the_gui_knows_every_field_of_an_app_sign_in() {
        let source = include_str!("../../../../gui-frontend/src/http.ts");
        let list = &source[source.find("APP_SIGN_IN = [").expect("APP_SIGN_IN")..];
        let list = &list[list.find('[').expect("its list") + 1..list.find(']').expect("its end")];
        // Prettier may end the list with a comma.
        let mut offered: Vec<&str> = list
            .split(',')
            .map(|f| f.trim().trim_matches('\''))
            .filter(|f| !f.is_empty())
            .collect();
        let fields = serde_json::to_value(AppSignInDto {
            client_id: Some(String::new()),
            client_secret: Some(SecretRefDto::WorkerLocal(String::new())),
            private_key: Some(SecretRefDto::WorkerLocal(String::new())),
            key_id: Some(String::new()),
            token_url: Some(String::new()),
            issuer: Some(String::new()),
            scope: Some(String::new()),
        })
        .expect("a sign-in serializes");
        let mut want: Vec<&str> = fields
            .as_object()
            .expect("an object")
            .keys()
            .map(String::as_str)
            .collect();
        want.sort_unstable();
        offered.sort_unstable();
        assert_eq!(offered, want);
    }

    /// The GUI's `SOURCE_OWNED_HEADERS` (`gui-frontend/src/http.ts`) refuses, in the row, the headers the load
    /// refuses.
    #[test]
    fn the_gui_refuses_the_headers_an_api_source_sets_itself() {
        let source = include_str!("../../../../gui-frontend/src/http.ts");
        let set = &source[source
            .find("SOURCE_OWNED_HEADERS = new Set([")
            .expect("SOURCE_OWNED_HEADERS")..];
        let set = &set[set.find('[').expect("its list") + 1..set.find(']').expect("its end")];
        let offered: Vec<&str> = set.split(',').map(|h| h.trim().trim_matches('\'')).collect();
        assert_eq!(offered, SOURCE_HEADERS);
    }
}
