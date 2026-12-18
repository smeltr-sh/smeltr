//! Storage credentials a service vends, such as a table's catalog: kept, and asked for again shortly before they
//! expire.

use std::sync::Arc;
use std::time::SystemTime;

use object_store::CredentialProvider;
use object_store::aws::AwsCredential;
use object_store::azure::AzureCredential;
use object_store::gcp::GcpCredential;

use crate::io::objects::{Credentials, RENEW_BEFORE};

/// A credential a service vends for storage, of the cloud the storage is in.
#[derive(Clone, Debug)]
pub(crate) enum Credential {
    Aws(Arc<AwsCredential>),
    Azure(Arc<AzureCredential>),
    Gcp(Arc<GcpCredential>),
}

/// Asks the vending service for fresh credentials, and when they expire. Err is why it could not.
type Renew = dyn Fn() -> Result<(Credential, SystemTime), String> + Send + Sync;

/// Returns `first`, the credential already vended and when it expires, renewed by `renew` [`RENEW_BEFORE`] before it
/// expires.
/// `renew` blocks: it runs on tokio's blocking pool, one renewal at a time, and must vend for `first`'s cloud. `what`
/// names the service in an error.
pub(crate) fn vended(
    what: String,
    first: (Credential, SystemTime),
    renew: impl Fn() -> Result<(Credential, SystemTime), String> + Send + Sync + 'static,
) -> Credentials {
    let (renew, expires): (Arc<Renew>, _) = (Arc::new(renew), first.1);
    match first.0 {
        Credential::Aws(first) => Credentials::Aws(Arc::new(Vended::new(what, (first, expires), renew))),
        Credential::Azure(first) => Credentials::Azure(Arc::new(Vended::new(what, (first, expires), renew))),
        Credential::Gcp(first) => Credentials::Gcp(Arc::new(Vended::new(what, (first, expires), renew))),
    }
}

/// One cloud's credential.
trait Cloud: std::fmt::Debug + Send + Sync + 'static {
    /// Returns the credential `vended` holds, when it is this cloud's.
    fn of(vended: Credential) -> Option<Arc<Self>>;
}

impl Cloud for AwsCredential {
    fn of(vended: Credential) -> Option<Arc<Self>> {
        if let Credential::Aws(c) = vended { Some(c) } else { None }
    }
}

impl Cloud for AzureCredential {
    fn of(vended: Credential) -> Option<Arc<Self>> {
        if let Credential::Azure(c) = vended {
            Some(c)
        } else {
            None
        }
    }
}

impl Cloud for GcpCredential {
    fn of(vended: Credential) -> Option<Arc<Self>> {
        if let Credential::Gcp(c) = vended { Some(c) } else { None }
    }
}

/// One cloud's credentials a service vends, renewed [`RENEW_BEFORE`] before they expire.
struct Vended<C> {
    /// Who vends them, as an error names it: `the catalog`, `Unity Catalog`.
    what: String,
    renew: Arc<Renew>,
    /// The credentials, and when they expire.
    cached: tokio::sync::Mutex<(Arc<C>, SystemTime)>,
}

impl<C> Vended<C> {
    fn new(what: String, first: (Arc<C>, SystemTime), renew: Arc<Renew>) -> Vended<C> {
        Vended {
            what,
            renew,
            cached: tokio::sync::Mutex::new(first),
        }
    }
}

impl<C> std::fmt::Debug for Vended<C> {
    /// Who vends them: the credentials are secrets.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Vended").field("what", &self.what).finish()
    }
}

#[async_trait::async_trait]
impl<C: Cloud> CredentialProvider for Vended<C> {
    type Credential = C;

    async fn get_credential(&self) -> object_store::Result<Arc<C>> {
        let mut cached = self.cached.lock().await;
        if SystemTime::now() + RENEW_BEFORE < cached.1 {
            return Ok(cached.0.clone());
        }
        let renew = self.renew.clone();
        let renewed = tokio::task::spawn_blocking(move || renew())
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r)
            .and_then(|(vended, expires)| match C::of(vended) {
                Some(credential) => Ok((credential, expires)),
                None => Err("it now vends them for another cloud".to_string()),
            })
            .map_err(|why| object_store::Error::Generic {
                store: "object store",
                source: format!("renewing the credentials {} vends: {why}", self.what).into(),
            })?;
        *cached = renewed;
        Ok(cached.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    fn credential(key_id: &str) -> Credential {
        Credential::Aws(Arc::new(AwsCredential {
            key_id: key_id.into(),
            secret_key: "SECRET".into(),
            token: None,
        }))
    }

    /// The AWS credentials `vended` signs with now.
    fn key_id(runtime: &tokio::runtime::Runtime, vended: &Credentials) -> object_store::Result<String> {
        let Credentials::Aws(aws) = vended else {
            panic!("AWS credentials were vended");
        };
        Ok(runtime.block_on(aws.get_credential())?.key_id.clone())
    }

    #[test]
    fn credentials_are_renewed_only_when_due() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let asked = Arc::new(AtomicUsize::new(0));
        let fresh = SystemTime::now() + RENEW_BEFORE + Duration::from_secs(3600);
        let counted = asked.clone();
        let kept = vended("the catalog".into(), (credential("first"), fresh), move || {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok((credential("renewed"), fresh))
        });
        assert_eq!(key_id(&runtime, &kept).unwrap(), "first");
        assert_eq!(asked.load(Ordering::SeqCst), 0);

        let due = SystemTime::now() + RENEW_BEFORE - Duration::from_secs(1);
        let counted = asked.clone();
        let renewed = vended("the catalog".into(), (credential("first"), due), move || {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok((credential("renewed"), fresh))
        });
        assert_eq!(key_id(&runtime, &renewed).unwrap(), "renewed");
        assert_eq!(key_id(&runtime, &renewed).unwrap(), "renewed");
        assert_eq!(asked.load(Ordering::SeqCst), 1, "renewed credentials are kept");
        let Credentials::Aws(aws) = renewed else { unreachable!() };
        assert!(!format!("{aws:?}").contains("SECRET"));
    }

    #[test]
    fn a_failed_renewal_names_who_vends_them() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let gone = vended("the catalog".into(), (credential("first"), SystemTime::now()), || {
            Err("the table is gone".into())
        });
        let error = key_id(&runtime, &gone).unwrap_err().to_string();
        assert!(
            error.contains("renewing the credentials the catalog vends: the table is gone"),
            "{error}"
        );
    }

    #[test]
    fn each_cloud_is_kept_and_renewed_only_as_that_cloud() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let sas = |sig: &str| Credential::Azure(Arc::new(AzureCredential::SASToken(vec![("sig".into(), sig.into())])));
        let due = SystemTime::now();
        let azure = vended("the catalog".into(), (sas("first"), due), move || {
            Ok((sas("renewed"), due))
        });
        let Credentials::Azure(azure) = azure else {
            panic!("an Azure SAS token was vended")
        };
        let renewed = runtime.block_on(azure.get_credential()).unwrap();
        assert!(matches!(&*renewed, AzureCredential::SASToken(pairs) if pairs[0].1 == "renewed"));

        let token = |bearer: &str| Credential::Gcp(Arc::new(GcpCredential { bearer: bearer.into() }));
        let gcp = vended("Unity Catalog".into(), (token("first"), due), move || {
            Ok((credential("AK"), due))
        });
        let Credentials::Gcp(gcp) = gcp else {
            panic!("a Google Cloud token was vended")
        };
        let error = runtime.block_on(gcp.get_credential()).unwrap_err().to_string();
        assert!(
            error.contains("Unity Catalog vends: it now vends them for another cloud"),
            "{error}"
        );
    }
}
