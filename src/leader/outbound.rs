//! The clients the leader opens to what it alone talks to, such as the OpenID provider, the model endpoint and the web
//! pages an agent reads. Each verifies an HTTPS far end through AWS-LC against the public roots and the host's own store,
//! and limits how much it reads of each answer.

use std::time::Duration;

use crate::io::discovery::check_url;

/// How long reaching the far end may take, apart from its answer.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// A client for the service at `url`, called `what` in what it says: HTTPS only unless `url` is plain HTTP on this
/// host. `timeout` bounds each request, its answer included.
pub(crate) fn client(
    url: &str,
    what: &str,
    timeout: Duration,
    redirect: reqwest::redirect::Policy,
) -> Result<reqwest::Client, String> {
    let https_only = check_url(url, false)? == "https";
    client_over(https_only, what, timeout, redirect)
}

/// [`client`], for an address the caller has already checked. It may be plain HTTP unless `https_only`.
pub(crate) fn client_over(
    https_only: bool,
    what: &str,
    timeout: Duration,
    redirect: reqwest::redirect::Policy,
) -> Result<reqwest::Client, String> {
    let roots = crate::io::trust::store(None).map_err(|e| e.to_string())?;
    let tls = rustls::ClientConfig::builder_with_provider(crate::crypto::in_use())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("{what}'s TLS: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .https_only(https_only)
        .timeout(timeout)
        .connect_timeout(CONNECT_TIMEOUT)
        .redirect(redirect)
        .build()
        .map_err(|e| format!("could not make a client for {what}: {e}"))
}

/// The body, read a chunk at a time so a service that sends more than `limit` is cut off at it, whatever it says
/// its length is.
pub(crate) async fn read(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| format!("could not read the answer: {e}"))?
    {
        if body.len() + chunk.len() > limit {
            return Err(format!("the answer is longer than {} KiB", limit / 1024));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}
