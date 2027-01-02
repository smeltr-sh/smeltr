//! The Iceberg catalogs the live tests write through, Apache Polaris and Lakekeeper, behind one type. Both keep their
//! tables in one bucket of SeaweedFS's S3, vend credentials for it, and hold each principal to what it is granted.

use serde_json::{Value, json};
use smeltr::io::http::percent_encode;
use smeltr::io::settings::{CatalogSignIn, SecretRef};
use smeltr::sync::Mutex;

/// What a destination names as its `warehouse` in either catalog.
pub const WAREHOUSE: &str = "smeltr";

/// The bucket in SeaweedFS that holds the tables of both catalogs.
pub const BUCKET: &str = "iceberg-live";

/// The role in `tests/live/seaweedfs/iam.json` that a catalog assumes to vend a table's credentials.
const VENDING_ROLE: &str = "arn:aws:iam::000000000000:role/iceberg-catalog";

/// The client id and secret of Polaris's root principal, which may do anything to [`WAREHOUSE`].
pub const POLARIS_ROOT: (&str, &str) = ("root", "smeltr-live-1");

/// The scope that signs a Polaris principal in with every role it has.
pub const POLARIS_SCOPE: &str = "PRINCIPAL_ROLE:ALL";

/// The Keycloak client that administers Lakekeeper (`tests/live/keycloak/smeltr-realm.json`).
const LAKEKEEPER_ROOT: &str = "lakekeeper-root";

/// What a principal may do to every table of [`WAREHOUSE`].
#[derive(Clone, Copy)]
pub enum Privilege {
    Create,
    Read,
    Write,
}

/// What a principal needs to create tables and write to them.
pub const WRITER: [Privilege; 3] = [Privilege::Create, Privilege::Read, Privilege::Write];

/// A live catalog holding [`WAREHOUSE`], signed in to as the principal that administers it.
pub struct Catalog {
    pub kind: Kind,
    address: String,
    token: String,
    /// What the catalog puts before every path of [`WAREHOUSE`].
    prefix: String,
    /// SeaweedFS's S3 endpoint, where the tables are.
    pub s3: String,
}

#[derive(Clone, PartialEq)]
pub enum Kind {
    Polaris,
    Lakekeeper {
        /// The Keycloak realm whose clients are its principals.
        issuer: String,
    },
}

/// The catalog `ICEBERG_TEST_CATALOG` names, `polaris` when unset or `lakekeeper`, or `None` to skip this test.
pub fn catalog(test_name: &str) -> Option<Catalog> {
    match std::env::var("ICEBERG_TEST_CATALOG").as_deref() {
        Err(_) | Ok("polaris") => polaris(test_name),
        Ok("lakekeeper") => lakekeeper(test_name),
        Ok(other) => panic!("ICEBERG_TEST_CATALOG is {other:?}, which is neither polaris nor lakekeeper"),
    }
}

/// A live Polaris, or `None` to skip this test.
pub fn polaris(test_name: &str) -> Option<Catalog> {
    let address = super::service(test_name, "POLARIS_TEST_URL", "Apache Polaris (`just live-up`)")?;
    let s3 = super::seaweedfs(test_name)?;
    let (id, secret) = POLARIS_ROOT;
    let token = access_token(
        &format!("{address}/api/catalog/v1/oauth/tokens"),
        id,
        secret,
        Some(POLARIS_SCOPE),
    );
    let polaris = Catalog {
        kind: Kind::Polaris,
        address,
        token,
        prefix: WAREHOUSE.to_string(),
        s3,
    };
    super::bucket(&polaris.s3, BUCKET);
    let location = format!("s3://{BUCKET}/");
    polaris.manage(
        "POST",
        "catalogs",
        json!({"catalog": {
            "name": WAREHOUSE,
            "type": "INTERNAL",
            "properties": {"default-base-location": location, "polaris.config.drop-with-purge.enabled": "true"},
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": [location],
                "roleArn": VENDING_ROLE,
                "region": "us-east-1",
                "endpoint": polaris.s3,
                "endpointInternal": "http://seaweedfs:8333",
                "pathStyleAccess": true,
            },
        }}),
    );
    // Root may manage the catalog, but not read or write its tables until it is granted that.
    polaris.grant_role("catalog_admin", "CATALOG_MANAGE_CONTENT");
    Some(polaris)
}

/// A live Lakekeeper, whose principals sign in at Keycloak, or `None` to skip this test.
fn lakekeeper(test_name: &str) -> Option<Catalog> {
    let address = super::service(test_name, "LAKEKEEPER_TEST_URL", "Lakekeeper (`just live-up`)")?;
    let issuer = super::keycloak(test_name)?;
    let s3 = super::seaweedfs(test_name)?;
    let token = access_token(&token_url(&issuer), LAKEKEEPER_ROOT, super::KEYCLOAK_SECRET, None);
    let mut lakekeeper = Catalog {
        kind: Kind::Lakekeeper { issuer },
        address,
        token,
        prefix: String::new(),
        s3,
    };
    super::bucket(&lakekeeper.s3, BUCKET);
    // The first to do this administers Lakekeeper, and every test does it as the same principal. One at a time: the
    // others are told it is done before the first may make the warehouse.
    static SETTING_UP: Mutex<()> = Mutex::new(());
    let setting_up = SETTING_UP.lock();
    lakekeeper.manage("POST", "bootstrap", json!({"accept-terms-of-use": true}));
    lakekeeper.manage(
        "POST",
        "warehouse",
        json!({
            "warehouse-name": WAREHOUSE,
            "storage-profile": {
                "type": "s3",
                "bucket": BUCKET,
                "key-prefix": "lakekeeper",
                "endpoint": lakekeeper.s3,
                "region": "us-east-1",
                "path-style-access": true,
                "flavor": "s3-compat",
                "sts-enabled": true,
                "sts-role-arn": VENDING_ROLE,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "aws-access-key-id": "test",
                "aws-secret-access-key": "test",
            },
            "delete-profile": {"type": "hard"},
        }),
    );
    drop(setting_up);
    let (status, config) = lakekeeper.send("GET", &format!("catalog/v1/config?warehouse={WAREHOUSE}"), Value::Null);
    assert_eq!(status, 200, "Lakekeeper's config: {config}");
    lakekeeper.prefix = config["defaults"]["prefix"].as_str().expect("a prefix").to_string();
    Some(lakekeeper)
}

/// Where the clients of the Keycloak realm `issuer` sign in.
fn token_url(issuer: &str) -> String {
    format!("{issuer}/protocol/openid-connect/token")
}

/// The token `url` trades client credentials for.
fn access_token(url: &str, id: &str, secret: &str, scope: Option<&str>) -> String {
    let form = [
        ("grant_type", "client_credentials"),
        ("client_id", id),
        ("client_secret", secret),
    ];
    let answer: Value = ureq::post(url)
        .send_form(form.into_iter().chain(scope.map(|s| ("scope", s))))
        .unwrap_or_else(|e| panic!("signing in at {url}: {e}"))
        .body_mut()
        .read_json()
        .unwrap();
    answer["access_token"].as_str().expect("a token").to_string()
}

impl Catalog {
    /// The catalog's address, as a destination names it.
    pub fn uri(&self) -> String {
        match self.kind {
            Kind::Polaris => format!("{}/api/catalog", self.address),
            Kind::Lakekeeper { .. } => format!("{}/catalog", self.address),
        }
    }

    /// How a destination signs in as `client_id`, whose secret it holds as `secret`.
    pub fn sign_in(&self, client_id: String, secret: SecretRef) -> CatalogSignIn {
        CatalogSignIn::ClientCredentials {
            token_url: self.token_url(),
            client_id,
            client_secret: secret,
            scope: self.scope().map(str::to_string),
        }
    }

    /// Where a principal signs in, when that is not the catalog itself.
    fn token_url(&self) -> Option<String> {
        match &self.kind {
            Kind::Polaris => None,
            Kind::Lakekeeper { issuer } => Some(token_url(issuer)),
        }
    }

    fn scope(&self) -> Option<&'static str> {
        (self.kind == Kind::Polaris).then_some(POLARIS_SCOPE)
    }

    /// The table `name` of `namespace`, as the file of a source that signs in as `client_id` names it.
    pub fn source(&self, client_id: &str, namespace: &[String], name: &str) -> Value {
        let mut source = json!({"type": "iceberg", "catalog": self.uri(), "warehouse": WAREHOUSE,
                                "clientId": client_id, "clientSecret": {"secret": "client-secret", "version": 1},
                                "namespace": namespace.join("."), "table": name});
        if let Some(url) = self.token_url() {
            source["tokenUrl"] = url.into();
        }
        if let Some(scope) = self.scope() {
            source["scope"] = scope.into();
        }
        source
    }

    /// The table's name in the SQL of the live Trino (`tests/live/trino`).
    pub fn in_trino(&self, namespace: &str, table: &str) -> String {
        let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        let catalog = match self.kind {
            Kind::Polaris => "iceberg",
            Kind::Lakekeeper { .. } => "lakekeeper",
        };
        format!("{catalog}.{}.{}", quoted(namespace), quoted(table))
    }

    /// The catalog's status and JSON answer to `body` sent to `path` of [`WAREHOUSE`], such as [`table_path`].
    pub fn call(&self, method: &str, path: &str, body: Value) -> (u16, Value) {
        let base = match self.kind {
            Kind::Polaris => "api/catalog",
            Kind::Lakekeeper { .. } => "catalog",
        };
        self.send(method, &format!("{base}/v1/{}/{path}", self.prefix), body)
    }

    fn send(&self, method: &str, path: &str, body: Value) -> (u16, Value) {
        let request = ureq::http::Request::builder()
            .method(method)
            .uri(format!("{}/{path}", self.address))
            .header("Authorization", format!("Bearer {}", self.token))
            .header("Content-Type", "application/json")
            .body(if body.is_null() {
                String::new()
            } else {
                body.to_string()
            })
            .unwrap();
        let agent = ureq::Agent::from(ureq::Agent::config_builder().http_status_as_error(false).build());
        let mut answer = agent
            .run(request)
            .unwrap_or_else(|e| panic!("{method} {path} at the catalog: {e}"));
        let text = answer.body_mut().read_to_string().unwrap();
        // Some answers have no body.
        (
            answer.status().as_u16(),
            serde_json::from_str(&text).unwrap_or_default(),
        )
    }

    /// Calls the management API. What `body` makes may exist already, since the tests share the catalog.
    fn manage(&self, method: &str, path: &str, body: Value) -> Value {
        let base = match self.kind {
            Kind::Polaris => "api/management",
            Kind::Lakekeeper { .. } => "management",
        };
        let (status, answer) = self.send(method, &format!("{base}/v1/{path}"), body);
        // Lakekeeper answers these with a 400.
        let made_before = ["CatalogAlreadyBootstrapped", "CreateWarehouseStorageProfileOverlap"];
        let exists = status == 409 || made_before.iter().any(|kind| answer["error"]["type"] == *kind);
        assert!(
            status < 300 || exists,
            "{method} {path} at the catalog: {status} {answer}"
        );
        answer
    }

    /// Lets the principal `name` do what `privilege` names to every table.
    pub fn grant(&self, name: &str, privilege: Privilege) {
        let Kind::Lakekeeper { issuer } = &self.kind else {
            let privilege = match privilege {
                Privilege::Create => "TABLE_CREATE",
                Privilege::Read => "TABLE_READ_DATA",
                Privilege::Write => "TABLE_WRITE_DATA",
            };
            return self.grant_role(name, privilege);
        };
        let relation = match privilege {
            Privilege::Create => "create",
            Privilege::Read => "select",
            Privilege::Write => "write",
        };
        // Lakekeeper knows a principal by the user its tokens name, which for a client is its service account.
        let (bearer, admin) = super::keycloak_admin(issuer);
        let client = super::keycloak_id(&bearer, &format!("{admin}/clients?clientId={name}"));
        let account: Value = ureq::get(format!("{admin}/clients/{client}/service-account-user"))
            .header("authorization", &bearer)
            .call()
            .expect("the client's service account")
            .body_mut()
            .read_json()
            .unwrap();
        let user = format!("oidc~{}", account["id"].as_str().expect("an id"));
        // Made here because Lakekeeper 0.15.2 answers 500 to some of the first requests of a user it does not know yet,
        // when several arrive at once.
        self.manage(
            "POST",
            "user",
            json!({"id": user, "name": name, "user-type": "application"}),
        );
        // The prefix Lakekeeper gives a warehouse is the warehouse's id.
        self.manage(
            "POST",
            &format!("permissions/warehouse/{}/assignments", self.prefix),
            json!({"writes": [{"type": relation, "user": user}]}),
        );
    }

    /// Lets Polaris's catalog role `role` do what `privilege` names to every table.
    fn grant_role(&self, role: &str, privilege: &str) {
        self.manage(
            "PUT",
            &format!("catalogs/{WAREHOUSE}/catalog-roles/{role}/grants"),
            json!({"grant": {"type": "catalog", "privilege": privilege}}),
        );
    }

    /// Makes a principal `name`, which no earlier run made, that holds `privileges`. Returns its client id and secret.
    pub fn principal(&self, name: &str, privileges: &[Privilege]) -> (String, String) {
        let credentials = match &self.kind {
            Kind::Polaris => self.polaris_principal(name),
            Kind::Lakekeeper { issuer } => {
                let (bearer, admin) = super::keycloak_admin(issuer);
                // As the realm file makes `lakekeeper-root`.
                ureq::post(format!("{admin}/clients"))
                    .header("authorization", &bearer)
                    .send_json(json!({
                        "clientId": name, "secret": super::KEYCLOAK_SECRET, "serviceAccountsEnabled": true,
                        "standardFlowEnabled": false, "protocolMappers": [{
                            "name": "audience", "protocol": "openid-connect",
                            "protocolMapper": "oidc-audience-mapper",
                            "config": {"included.custom.audience": "lakekeeper", "access.token.claim": "true"},
                        }],
                    }))
                    .expect("Keycloak made the client");
                (name.to_string(), super::KEYCLOAK_SECRET.to_string())
            }
        };
        for privilege in privileges {
            self.grant(name, *privilege);
        }
        credentials
    }

    /// Makes a Polaris principal `name` with a catalog role of the same name.
    fn polaris_principal(&self, name: &str) -> (String, String) {
        let made = self.manage("POST", "principals", json!({"principal": {"name": name}}));
        let principal_role = json!({"principalRole": {"name": name}});
        let catalog_role = json!({"catalogRole": {"name": name}});
        self.manage("POST", "principal-roles", principal_role.clone());
        self.manage("PUT", &format!("principals/{name}/principal-roles"), principal_role);
        self.manage(
            "POST",
            &format!("catalogs/{WAREHOUSE}/catalog-roles"),
            catalog_role.clone(),
        );
        self.manage(
            "PUT",
            &format!("principal-roles/{name}/catalog-roles/{WAREHOUSE}"),
            catalog_role,
        );
        let credential = |key: &str| made["credentials"][key].as_str().expect("a credential").to_string();
        (credential("clientId"), credential("clientSecret"))
    }

    /// Makes the namespace `levels`, whose parents exist. One that exists already is left as it is.
    pub fn make_namespace(&self, levels: &[String]) {
        let (status, answer) = self.call("POST", "namespaces", json!({ "namespace": levels }));
        assert!(
            status == 200 || status == 409,
            "making the namespace {levels:?}: {status} {answer}"
        );
    }

    /// The table as the catalog answers it.
    pub fn table(&self, namespace: &[String], table: &str) -> Value {
        let (status, answer) = self.call("GET", &table_path(namespace, table), Value::Null);
        assert_eq!(status, 200, "loading the table {table}: {answer}");
        answer
    }

    /// The key of the table's location in [`BUCKET`].
    pub fn table_root(&self, namespace: &[String], table: &str) -> String {
        let answer = self.table(namespace, table);
        let location = answer["metadata"]["location"].as_str().expect("the table's location");
        (location.trim_end_matches('/').strip_prefix(&format!("s3://{BUCKET}/")))
            .unwrap_or_else(|| panic!("{location} is outside the bucket"))
            .to_string()
    }
}

/// The path of `table` in [`WAREHOUSE`], for [`Catalog::call`].
pub fn table_path(namespace: &[String], table: &str) -> String {
    format!(
        "namespaces/{}/tables/{}",
        percent_encode(&namespace.join("\u{1f}")),
        percent_encode(table)
    )
}
