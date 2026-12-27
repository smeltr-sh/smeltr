//! Whether a test that needs a live Kafka broker or Elasticsearch cluster
//! may skip. Skipping is the default; a skipped test reports `ok`, so
//! `SMELTR_LIVE_TESTS=required` (set by `just check-live`) turns a missing
//! service into a failure.

use smeltr::io::http::percent_encode;

/// How long maintenance waits between runs while a fuzzer's writers commit.
pub const MAINTAIN_EVERY: std::time::Duration = std::time::Duration::from_millis(200);

/// Runs `maintenance` on every table a writer here has open, as the worker the leader gives them to does.
pub fn maintain(maintenance: smeltr::io::table::Maintenance) {
    maintain_in("", maintenance);
}

/// [`maintain`], on the tables whose location names `namespace` alone: tests that run beside this one have tables open
/// too, and may count on nothing else changing them.
pub fn maintain_in(namespace: &str, maintenance: smeltr::io::table::Maintenance) {
    let mut tables = smeltr::io::table::listed();
    tables.retain(|table| table.place.contains(namespace));
    smeltr::io::table::assign(tables);
    let memory = smeltr::memory_bank::MemoryBank::new(1 << 30).open(0);
    smeltr::io::table::maintain_now(maintenance, &memory);
}

/// The address of a live Kafka broker, or `None` to skip this test.
pub fn kafka(test_name: &str) -> Option<String> {
    service(test_name, "KAFKA_TEST_BROKERS", "a Kafka broker (`just live-up`)")
}

/// The base URL of a live schema registry answering Confluent's API, or `None` to skip this test.
pub fn schema_registry(test_name: &str) -> Option<String> {
    service(
        test_name,
        "SCHEMA_REGISTRY_TEST_URL",
        "a schema registry (`just live-up`)",
    )
}

/// The base URL of a live Elasticsearch cluster, or `None` to skip.
pub fn elastic(test_name: &str) -> Option<String> {
    service(test_name, "ES_TEST_URL", "an Elasticsearch cluster (`just live-up`)")
}

/// The address of a live S3-compatible service that also answers STS, or `None` to skip this test.
pub fn s3(test_name: &str) -> Option<String> {
    service(test_name, "S3_TEST_ENDPOINT", "an S3 emulator (`just live-up`)")
}

/// The address of SeaweedFS's S3 endpoint, which uses every core, or `None` to skip this test.
pub fn seaweedfs(test_name: &str) -> Option<String> {
    service(test_name, "SEAWEEDFS_TEST_ENDPOINT", "SeaweedFS's S3 (`just live-up`)")
}

/// Runs `test` against each S3 that `just live-up` runs, LocalStack and then SeaweedFS, and passes it that S3's
/// endpoint. A test that needs only S3 runs on both, so it catches a difference between the two stores. A store whose
/// variable is unset is skipped, or fails the test, as `service` decides.
pub fn each_s3(test_name: &str, mut test: impl FnMut(&str)) {
    for (store, endpoint) in [("LocalStack", s3(test_name)), ("SeaweedFS", seaweedfs(test_name))] {
        if let Some(endpoint) = endpoint {
            println!("{test_name} on {store}");
            test(&endpoint);
        }
    }
}

/// Makes `bucket` at the S3 endpoint `s3`. A conflict, which means the bucket exists already, counts as success; any
/// other failure panics.
pub fn bucket(s3: &str, bucket: &str) {
    match ureq::put(format!("{s3}/{bucket}")).send_empty() {
        Ok(_) | Err(ureq::Error::StatusCode(409)) => {}
        Err(e) => panic!("could not make bucket {bucket}: {e}"),
    }
}

/// The catalog in Polaris that the tests write to, which a destination names as its `warehouse`, and Trino as its own
/// (`tests/live/trino/iceberg.properties`).
pub const POLARIS_CATALOG: &str = "smeltr";

/// The bucket in SeaweedFS that holds [`POLARIS_CATALOG`]'s tables.
pub const POLARIS_BUCKET: &str = "iceberg-live";

/// The client id and secret of Polaris's root principal, which may do anything to [`POLARIS_CATALOG`].
pub const POLARIS_ROOT: (&str, &str) = ("root", "smeltr-live-1");

/// The scope that signs a principal in with every role it has.
pub const POLARIS_SCOPE: &str = "PRINCIPAL_ROLE:ALL";

/// What a principal needs to create tables and write to them.
pub const POLARIS_WRITER: [&str; 3] = ["TABLE_CREATE", "TABLE_READ_DATA", "TABLE_WRITE_DATA"];

/// A live Polaris, signed in to as its root principal.
pub struct Polaris {
    address: String,
    token: String,
    /// SeaweedFS's S3 endpoint, where the tables are.
    pub s3: String,
}

/// A live Polaris holding [`POLARIS_CATALOG`], or `None` to skip this test.
pub fn polaris(test_name: &str) -> Option<Polaris> {
    let address = service(test_name, "POLARIS_TEST_URL", "Apache Polaris (`just live-up`)")?;
    let s3 = seaweedfs(test_name)?;
    let (id, secret) = POLARIS_ROOT;
    let answer: serde_json::Value = ureq::post(format!("{address}/api/catalog/v1/oauth/tokens"))
        .send_form([
            ("grant_type", "client_credentials"),
            ("client_id", id),
            ("client_secret", secret),
            ("scope", POLARIS_SCOPE),
        ])
        .expect("signed in to Polaris")
        .body_mut()
        .read_json()
        .unwrap();
    let token = answer["access_token"].as_str().expect("a token").to_string();
    let polaris = Polaris { address, token, s3 };
    bucket(&polaris.s3, POLARIS_BUCKET);
    let location = format!("s3://{POLARIS_BUCKET}/");
    polaris.manage(
        "POST",
        "catalogs",
        serde_json::json!({"catalog": {
            "name": POLARIS_CATALOG,
            "type": "INTERNAL",
            "properties": {"default-base-location": location, "polaris.config.drop-with-purge.enabled": "true"},
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": [location],
                "roleArn": "arn:aws:iam::000000000000:role/polaris",
                "region": "us-east-1",
                "endpoint": polaris.s3,
                "endpointInternal": "http://seaweedfs:8333",
                "pathStyleAccess": true,
            },
        }}),
    );
    // Root may manage the catalog, but not read or write its tables until it is granted that.
    polaris.grant("catalog_admin", "CATALOG_MANAGE_CONTENT");
    Some(polaris)
}

impl Polaris {
    /// The catalog's address, as a destination names it.
    pub fn catalog(&self) -> String {
        format!("{}/api/catalog", self.address)
    }

    /// The table `name` of `namespace`, as the file of a source that signs in as `client_id` names it.
    pub fn source(&self, client_id: &str, namespace: &[String], name: &str) -> serde_json::Value {
        serde_json::json!({"type": "iceberg", "catalog": self.catalog(), "warehouse": POLARIS_CATALOG,
                           "clientId": client_id, "clientSecret": {"secret": "client-secret", "version": 1},
                           "scope": POLARIS_SCOPE, "namespace": namespace.join("."), "table": name})
    }

    /// Polaris's status and JSON answer to `body` sent to `path`.
    pub fn call(&self, method: &str, path: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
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
            .unwrap_or_else(|e| panic!("{method} {path} at Polaris: {e}"));
        let text = answer.body_mut().read_to_string().unwrap();
        // Some answers have no body.
        (
            answer.status().as_u16(),
            serde_json::from_str(&text).unwrap_or_default(),
        )
    }

    /// Calls the management API. What `body` makes may exist already, since the tests share the catalog.
    fn manage(&self, method: &str, path: &str, body: serde_json::Value) -> serde_json::Value {
        let (status, answer) = self.call(method, &format!("api/management/v1/{path}"), body);
        assert!(
            status < 300 || status == 409,
            "{method} {path} at Polaris: {status} {answer}"
        );
        answer
    }

    /// Lets the catalog role `role` do what `privilege` names to every table.
    pub fn grant(&self, role: &str, privilege: &str) {
        self.manage(
            "PUT",
            &format!("catalogs/{POLARIS_CATALOG}/catalog-roles/{role}/grants"),
            serde_json::json!({"grant": {"type": "catalog", "privilege": privilege}}),
        );
    }

    /// Makes a principal `name`, which no earlier run made, with a catalog role of the same name that holds
    /// `privileges`. Returns its client id and secret.
    pub fn principal(&self, name: &str, privileges: &[&str]) -> (String, String) {
        let made = self.manage("POST", "principals", serde_json::json!({"principal": {"name": name}}));
        let principal_role = serde_json::json!({"principalRole": {"name": name}});
        let catalog_role = serde_json::json!({"catalogRole": {"name": name}});
        self.manage("POST", "principal-roles", principal_role.clone());
        self.manage("PUT", &format!("principals/{name}/principal-roles"), principal_role);
        self.manage(
            "POST",
            &format!("catalogs/{POLARIS_CATALOG}/catalog-roles"),
            catalog_role.clone(),
        );
        self.manage(
            "PUT",
            &format!("principal-roles/{name}/catalog-roles/{POLARIS_CATALOG}"),
            catalog_role,
        );
        for privilege in privileges {
            self.grant(name, privilege);
        }
        let credential = |key: &str| made["credentials"][key].as_str().expect("a credential").to_string();
        (credential("clientId"), credential("clientSecret"))
    }

    /// Makes the namespace `levels`, whose parents exist. One that exists already is left as it is.
    pub fn make_namespace(&self, levels: &[String]) {
        let path = format!("api/catalog/v1/{POLARIS_CATALOG}/namespaces");
        let (status, answer) = self.call("POST", &path, serde_json::json!({ "namespace": levels }));
        assert!(
            status == 200 || status == 409,
            "making the namespace {levels:?}: {status} {answer}"
        );
    }

    /// The table as the catalog answers it.
    pub fn table(&self, namespace: &[String], table: &str) -> serde_json::Value {
        let (status, answer) = self.call("GET", &table_path(namespace, table), serde_json::Value::Null);
        assert_eq!(status, 200, "loading the table {table}: {answer}");
        answer
    }
}

/// The path at Polaris of `table` in [`POLARIS_CATALOG`], for [`Polaris::call`].
pub fn table_path(namespace: &[String], table: &str) -> String {
    format!(
        "api/catalog/v1/{POLARIS_CATALOG}/namespaces/{}/tables/{}",
        percent_encode(&namespace.join("\u{1f}")),
        percent_encode(table)
    )
}

/// The base URL of a live Trino, which reads Polaris's Iceberg tables and Delta tables in SeaweedFS, or `None` to
/// skip this test.
pub fn trino(test_name: &str) -> Option<String> {
    service(test_name, "TRINO_TEST_URL", "Trino (`just live-up`)")
}

/// The rows Trino at `url` answers `sql` with, each a JSON array of its columns. Err with Trino's message when the
/// query fails.
pub fn trino_query(url: &str, sql: &str) -> Result<Vec<Vec<serde_json::Value>>, String> {
    trino_query_with(url, "", sql)
}

/// The comment Trino at `url` shows for each column of `table`, by the column's name. Empty for a column without one.
pub fn trino_comments(url: &str, table: &str) -> std::collections::HashMap<String, String> {
    let columns = trino_query(url, &format!("SHOW COLUMNS FROM {table}")).unwrap_or_else(|e| panic!("Trino: {e}"));
    // Each row is a column's name, its type, what else Trino says of it, and its comment.
    let text = |value: &serde_json::Value| value.as_str().unwrap_or_default().to_string();
    columns.iter().map(|c| (text(&c[0]), text(&c[3]))).collect()
}

/// The comment Trino at `url` shows for `table`, named by its catalog, schema and table. Empty for one without.
pub fn trino_table_comment(url: &str, table: &str) -> String {
    let [catalog, schema, name]: [&str; 3] = (table.split('.').map(|part| part.trim_matches('"')))
        .collect::<Vec<_>>()
        .try_into()
        .expect("a table has three names");
    let sql = format!(
        "SELECT comment FROM system.metadata.table_comments WHERE catalog_name = '{catalog}' \
         AND schema_name = '{schema}' AND table_name = '{name}'"
    );
    let rows = trino_query(url, &sql).unwrap_or_else(|e| panic!("Trino: {e}"));
    rows[0][0].as_str().unwrap_or_default().to_string()
}

/// [`trino_query`] with the session properties `session`, as `name=value` pairs a comma apart.
pub fn trino_query_with(url: &str, session: &str, sql: &str) -> Result<Vec<Vec<serde_json::Value>>, String> {
    let mut answer: serde_json::Value = ureq::post(format!("{url}/v1/statement"))
        .header("X-Trino-User", "smeltr-live")
        .header("X-Trino-Session", session)
        .send(sql)
        .map_err(|e| e.to_string())?
        .body_mut()
        .read_json()
        .map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    loop {
        if let Some(error) = answer.get("error") {
            return Err(format!("{sql}: {}", error["message"]));
        }
        if let Some(data) = answer["data"].as_array() {
            rows.extend(data.iter().map(|row| row.as_array().cloned().unwrap_or_default()));
        }
        let Some(next) = answer["nextUri"].as_str() else {
            return Ok(rows);
        };
        answer = ureq::get(next)
            .call()
            .map_err(|e| e.to_string())?
            .body_mut()
            .read_json()
            .map_err(|e| e.to_string())?;
    }
}

/// A live git host with Git LFS: its base URL, and `user:password` for its API. `None` to skip.
pub fn git_host(test_name: &str) -> Option<(String, String)> {
    let what = "a git host (`just live-up`)";
    Some((
        service(test_name, "GIT_TEST_HOST", what)?,
        service(test_name, "GIT_TEST_AUTH", what)?,
    ))
}

/// The address of a live Google Cloud Storage emulator, or `None` to skip this test.
pub fn gcs(test_name: &str) -> Option<String> {
    service(test_name, "GCS_TEST_ENDPOINT", "a GCS emulator (`just live-up`)")
}

/// The address of a live Azure Blob Storage emulator's account, or `None` to skip this test.
pub fn azure(test_name: &str) -> Option<String> {
    service(
        test_name,
        "AZURE_TEST_ENDPOINT",
        "an Azure Blob emulator (`just live-up`)",
    )
}

/// The address of a live Azure Queue Storage emulator's account, or `None` to skip this test.
pub fn azure_queue(test_name: &str) -> Option<String> {
    service(
        test_name,
        "AZURE_QUEUE_TEST_ENDPOINT",
        "an Azure Queue emulator (`just live-up`)",
    )
}

/// The host and port of a live SFTP server, from `SFTP_TEST_HOST` as `host:port`, or `None` to skip this test.
pub fn sftp(test_name: &str) -> Option<(String, u16)> {
    let address = service(test_name, "SFTP_TEST_HOST", "an SFTP server (`just live-up`)")?;
    let (host, port) = address
        .rsplit_once(':')
        .unwrap_or_else(|| panic!("SFTP_TEST_HOST is {address:?}, not host:port"));
    Some((host.to_string(), port.parse().expect("SFTP_TEST_HOST's port")))
}

/// The host and port of a live PostgreSQL, from `POSTGRES_TEST_HOST` as `host:port`, or `None` to skip this test.
pub fn postgres(test_name: &str) -> Option<(String, u16)> {
    let address = service(test_name, "POSTGRES_TEST_HOST", "a PostgreSQL (`just live-up`)")?;
    let (host, port) = address
        .rsplit_once(':')
        .unwrap_or_else(|| panic!("POSTGRES_TEST_HOST is {address:?}, not host:port"));
    Some((host.to_string(), port.parse().expect("POSTGRES_TEST_HOST's port")))
}

/// The host and port of a live MySQL, from `MYSQL_TEST_HOST` as `host:port`, or `None` to skip this test.
pub fn mysql(test_name: &str) -> Option<(String, u16)> {
    host_port(test_name, "MYSQL_TEST_HOST", "a MySQL (`just live-up`)")
}

/// The host and port of a live MariaDB, from `MARIADB_TEST_HOST` as `host:port`, or `None` to skip this test.
pub fn mariadb(test_name: &str) -> Option<(String, u16)> {
    host_port(test_name, "MARIADB_TEST_HOST", "a MariaDB (`just live-up`)")
}

fn host_port(test_name: &str, name: &str, what: &str) -> Option<(String, u16)> {
    let address = service(test_name, name, what)?;
    let (host, port) = address
        .rsplit_once(':')
        .unwrap_or_else(|| panic!("{name} is {address:?}, not host:port"));
    Some((
        host.to_string(),
        port.parse().unwrap_or_else(|_| panic!("{name}'s port")),
    ))
}

/// The address of a live Pub/Sub emulator, or `None` to skip this test.
pub fn pubsub(test_name: &str) -> Option<String> {
    service(test_name, "PUBSUB_TEST_ENDPOINT", "a Pub/Sub emulator (`just live-up`)")
}

/// A live Splunk: its HEC base URL, a token with indexer acknowledgement off and one with it on, its management
/// URL, and `user:password` for searching what landed. `None` to skip.
pub struct Splunk {
    pub hec: String,
    pub token: String,
    pub ack_token: String,
    pub api: String,
    pub auth: String,
}

pub fn splunk(test_name: &str) -> Option<Splunk> {
    let what = "a Splunk with HEC (`just live-up`)";
    Some(Splunk {
        hec: service(test_name, "SPLUNK_TEST_HEC", what)?,
        token: service(test_name, "SPLUNK_TEST_TOKEN", what)?,
        ack_token: service(test_name, "SPLUNK_TEST_ACK_TOKEN", what)?,
        api: service(test_name, "SPLUNK_TEST_API", what)?,
        auth: service(test_name, "SPLUNK_TEST_AUTH", what)?,
    })
}

/// The image of an OpenTelemetry Collector the test runs itself, on the host's network, or `None` to skip this test.
pub fn otel_collector(test_name: &str) -> Option<String> {
    service(
        test_name,
        "OTEL_COLLECTOR_TEST_IMAGE",
        "an OpenTelemetry Collector image and Docker (`just check-live`)",
    )
}

/// The image of Prometheus, which the test runs itself on the host's network, or `None` to skip this test.
pub fn prometheus(test_name: &str) -> Option<String> {
    service(
        test_name,
        "PROMETHEUS_TEST_IMAGE",
        "a Prometheus image and Docker (`just check-live`)",
    )
}

/// The image of Filebeat, which the test runs itself on the host's network, or `None` to skip this test.
pub fn filebeat(test_name: &str) -> Option<String> {
    service(
        test_name,
        "FILEBEAT_TEST_IMAGE",
        "a Filebeat image and Docker (`just check-live`)",
    )
}

/// The image of Fluent Bit, which the test runs itself on the host's network, or `None` to skip this test.
pub fn fluent_bit(test_name: &str) -> Option<String> {
    service(
        test_name,
        "FLUENT_BIT_TEST_IMAGE",
        "a Fluent Bit image and Docker (`just check-live`)",
    )
}

/// The image of OpenTelemetry's `telemetrygen`, which the test runs itself on the host's network, or `None` to skip
/// this test.
pub fn telemetrygen(test_name: &str) -> Option<String> {
    service(
        test_name,
        "TELEMETRYGEN_TEST_IMAGE",
        "a telemetrygen image and Docker (`just check-live`)",
    )
}

/// An image holding util-linux `logger`, which the test runs itself on the host's network, or `None` to skip this
/// test.
pub fn syslog_sender(test_name: &str) -> Option<String> {
    service(
        test_name,
        "SYSLOG_SENDER_TEST_IMAGE",
        "an image with util-linux logger and Docker (`just check-live`)",
    )
}

/// A Python image, which runs the socket receiver fuzzer's own sender (`tests/live/socket-sender/send.py`) on the
/// host's network, or `None` to skip this test.
pub fn socket_sender(test_name: &str) -> Option<String> {
    service(
        test_name,
        "SOCKET_SENDER_TEST_IMAGE",
        "a Python image and Docker (`just check-live`)",
    )
}

/// The image of a Splunk universal forwarder, which the test runs itself, or `None` to skip this test.
pub fn universal_forwarder(test_name: &str) -> Option<String> {
    service(
        test_name,
        "S2S_FORWARDER_TEST_IMAGE",
        "a universal forwarder image and Docker (`just check-live`)",
    )
}

/// `$name` from the environment, or `None` -- a failure when live tests
/// are required.
pub fn service(test_name: &str, name: &str, what: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => Some(v),
        _ if required() => panic!(
            "{test_name} needs {what} and {name} is not set, but SMELTR_LIVE_TESTS=required. \
             Start it or drop the requirement."
        ),
        _ => {
            eprintln!("skipping {test_name}: set {name} to run it against {what}");
            None
        }
    }
}

/// Whether a missing service is a failure rather than a skip.
pub fn required() -> bool {
    std::env::var("SMELTR_LIVE_TESTS").is_ok_and(|v| v == "required")
}

/// The Event Hubs emulator's published connection string, the same on every install.
pub const EVENT_HUBS_CONNECTION_STRING: &str = "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;\
SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

/// The Kafka endpoint of a live Event Hubs emulator, or `None` to skip this test.
pub fn event_hubs(test_name: &str) -> Option<String> {
    service(
        test_name,
        "EVENT_HUBS_TEST_BROKERS",
        "an Event Hubs emulator (`just live-up`)",
    )
}

/// A real Okta org (`just check-okta`): its address, an API token, and a service app's client id and private key,
/// the key as PEM or as that PEM in base64 on one line. `None` to skip.
pub fn okta(test_name: &str) -> Option<[String; 4]> {
    let what = "an Okta org (`just check-okta`)";
    Some([
        service(test_name, "OKTA_ORG", what)?,
        service(test_name, "OKTA_TOKEN", what)?,
        service(test_name, "OKTA_CLIENT_ID", what)?,
        service(test_name, "OKTA_PRIVATE_KEY", what)?,
    ])
}

/// A real data collection rule and the workspace its table is in (`just check-log-analytics`), with a service principal
/// that may send to the rule and read the workspace.
pub struct LogAnalytics {
    pub endpoint: String,
    pub rule_id: String,
    pub stream: String,
    /// The rule's table, which has a `Tag` and a `Message` column.
    pub table: String,
    /// The workspace's id, a GUID.
    pub workspace: String,
    pub tenant_id: String,
    pub client_id: String,
    pub client_secret: String,
}

/// The rule, its workspace and the principal `just check-log-analytics` names, or `None` to skip.
pub fn log_analytics(test_name: &str) -> Option<LogAnalytics> {
    let what = "a data collection rule and its workspace (`just check-log-analytics`)";
    let var = |name: &str| service(test_name, name, what);
    Some(LogAnalytics {
        endpoint: var("LOG_ANALYTICS_TEST_ENDPOINT")?,
        rule_id: var("LOG_ANALYTICS_TEST_RULE_ID")?,
        stream: var("LOG_ANALYTICS_TEST_STREAM")?,
        table: var("LOG_ANALYTICS_TEST_TABLE")?,
        workspace: var("LOG_ANALYTICS_TEST_WORKSPACE")?,
        tenant_id: var("LOG_ANALYTICS_TEST_TENANT_ID")?,
        client_id: var("LOG_ANALYTICS_TEST_CLIENT_ID")?,
        client_secret: var("LOG_ANALYTICS_TEST_CLIENT_SECRET")?,
    })
}

/// The issuer of a live Keycloak's `smeltr` realm (`just live-up`), or `None` to skip this test.
pub fn keycloak(test_name: &str) -> Option<String> {
    service(test_name, "KEYCLOAK_TEST_ISSUER", "a Keycloak (`just live-up`)")
}

/// The directory URL of a live Pebble, Let's Encrypt's test authority (`just live-up`), or `None` to skip this test.
pub fn pebble(test_name: &str) -> Option<String> {
    service(test_name, "PEBBLE_TEST_DIRECTORY", "a Pebble (`just live-up`)")
}

/// A Pebble that validates DNS-01 against challtestsrv, and challtestsrv's DNS and management addresses
/// (`just live-up`), or `None` to skip this test.
pub struct PebbleDns {
    pub directory: String,
    pub dns: std::net::SocketAddr,
    pub management: String,
}

pub fn pebble_dns(test_name: &str) -> Option<PebbleDns> {
    let what = "a Pebble and its challtestsrv (`just live-up`)";
    Some(PebbleDns {
        directory: service(test_name, "PEBBLE_DNS_TEST_DIRECTORY", what)?,
        dns: service(test_name, "CHALLTESTSRV_TEST_DNS", what)?
            .parse()
            .expect("CHALLTESTSRV_TEST_DNS is an address and port"),
        management: service(test_name, "CHALLTESTSRV_TEST_MANAGEMENT", what)?,
    })
}
