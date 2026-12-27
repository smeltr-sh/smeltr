//! The settings the OTLP and Prometheus destinations share, drawn at random for their fuzzers, valid or not.
//!
//! Each fuzzer names its destination's URLs, draws the settings only that destination has, and says how far each
//! bundle gets.

use std::panic::{AssertUnwindSafe, catch_unwind};

use serde_json::{Map, Value, json};
use smeltr::io::secrets::HeldSecrets;

use crate::certs;
use crate::harness::destination::{self, Taken};
use crate::harness::fuzz::{self, Coverage, Rng};

/// One of `items`, owned.
pub fn any(rng: &mut Rng, items: Vec<Value>) -> Value {
    let at = rng.below(items.len());
    items.into_iter().nth(at).expect("at is within items")
}

/// Header names: ordinary ones, one twice in different cases, and every one smeltr sets itself in either case.
const SENT_HEADERS: &[&str] = &[
    "X-Scope-OrgID",
    "x-scope-orgid",
    "Authorization",
    "Content-Type",
    "content-encoding",
    "Content-Length",
    "Transfer-Encoding",
    "Host",
    "Cookie",
];

/// Header names HTTP does not allow, and an ordinary one.
const ODD_HEADERS: &[&str] = &["bad name", "", "X-Ünï", "X:Colon", "X-Tenant"];

fn header_value(rng: &mut Rng) -> Value {
    match rng.below(10) {
        0 => json!(""),
        1 => json!("one\ntwo"),
        2 => json!("carriage\r"),
        3 => json!("\u{7f}del"),
        4 => json!("\ttab"),
        5 => json!("x".repeat(9000)),
        6 => json!(5),
        _ => json!("tenant-1"),
    }
}

/// A credential of a destination of type `kind`.
fn credential(rng: &mut Rng, kind: &str) -> Value {
    match rng.below(8) {
        0 => json!(format!("{}_TOKEN", kind.to_uppercase())),
        1 => json!({"secret": "", "version": 1}),
        2 => json!({"secret": "token", "version": -1}),
        3 => json!({"secret": "newline", "version": 1}),
        4 => json!({"secret": "missing", "version": 9}),
        5 => json!(7),
        _ => json!({"secret": "token", "version": 1}),
    }
}

/// A size as a bundle states one: in and around the bounds, in words and in numbers, and ones that are no size.
fn size(rng: &mut Rng) -> Value {
    match rng.below(16) {
        0 => json!(0),
        1 => json!(1),
        2 => json!(4095),
        3 => json!(4096),
        4 => json!("4 KiB"),
        5 => json!("1 MiB"),
        6 => json!("64 MiB"),
        7 => json!("100 MiB"),
        8 => json!(100 * 1024 * 1024 + 1),
        9 => json!("1 GiB"),
        10 => json!("2 GiB"),
        11 => json!(-1),
        12 => json!(1.5),
        13 => json!("lots"),
        14 => json!(u64::MAX),
        _ => json!(1024 * 1024),
    }
}

/// Up to three headers named from `names`, each holding what `value` draws.
fn headers(rng: &mut Rng, names: &[&str], value: impl Fn(&mut Rng) -> Value) -> Value {
    let mut map = Map::new();
    for _ in 0..rng.below(4) {
        map.insert(rng.pick(names).to_string(), value(rng));
    }
    Value::Object(map)
}

/// A bundle with one destination of random settings.
pub struct Drawn {
    pub json: String,
    /// The settings it sets, and the values among them that its fuzzer must reach.
    set: Vec<String>,
    /// The zone its worker runs in and where it must send, when it names an address for each zone.
    taken: Option<Taken>,
}

/// One destination's settings as they are drawn. Half the destinations take every setting from values the check
/// passes, so valid ones are reached as often as refused ones.
pub struct Settings<'a> {
    rng: &'a mut Rng,
    wild: bool,
    kind: &'static str,
    destination: Map<String, Value>,
    taken: Option<Taken>,
}

impl<'a> Settings<'a> {
    /// A destination of type `kind`.
    pub fn new(rng: &'a mut Rng, kind: &'static str) -> Self {
        let destination = json!({"id": "d", "type": kind});
        Settings {
            wild: rng.chance(2),
            rng,
            kind,
            destination: destination.as_object().expect("an object").clone(),
            taken: None,
        }
    }

    /// Whether this setting may be anything at all.
    fn loose(&mut self) -> bool {
        self.wild && self.rng.chance(2)
    }

    /// Sets `key` once in `one_in` times, to what `anything` draws or to what `valid` does.
    pub fn draw(
        &mut self,
        key: &str,
        one_in: usize,
        anything: impl FnOnce(&mut Rng) -> Value,
        valid: impl FnOnce(&mut Rng) -> Value,
    ) {
        if self.rng.chance(one_in) {
            let value = if self.loose() {
                anything(self.rng)
            } else {
                valid(self.rng)
            };
            self.destination.insert(key.into(), value);
        }
    }

    /// Draws `url` from `urls`, whose first two are valid, and sometimes `zoneUrls`, where `broken_zones` are ones
    /// the check refuses.
    pub fn draw_address(&mut self, urls: &[&str], broken_zones: Vec<Value>) {
        if self.loose() {
            if !self.rng.chance(10) {
                self.destination.insert("url".into(), json!(self.rng.pick(urls)));
            }
        } else {
            self.destination.insert("url".into(), json!(self.rng.pick(&urls[..2])));
        }
        // Each zone's address is checked as `url` is, and a worker takes its own: the drawn `url` is where rows go.
        if self.rng.chance(3) {
            if !self.loose() {
                self.taken = destination::draw_taken(self.rng, &mut self.destination);
            } else if self.rng.chance(2) {
                destination::break_zones(self.rng, &mut self.destination);
            } else {
                let zones = any(self.rng, broken_zones);
                self.destination.insert("zoneUrls".into(), zones);
            }
        }
    }

    /// Draws every other setting the destinations share. `own_headers` are names only this one sets itself,
    /// `in_flight` the values of `inFlight` it refuses and those it takes, and `authority` a certificate in PEM.
    pub fn draw_shared(&mut self, own_headers: &[&str], in_flight: [Vec<Value>; 2], authority: &str) {
        let names = [SENT_HEADERS, own_headers, ODD_HEADERS].concat();
        let kind = self.kind;
        self.draw(
            "headers",
            2,
            |rng| headers(rng, &names, header_value),
            |rng| headers(rng, &["X-Scope-OrgID", "X-Tenant"], |_| json!("tenant-1")),
        );
        self.draw(
            "credentials",
            3,
            |rng| headers(rng, &names, |rng| credential(rng, kind)),
            |rng| {
                headers(rng, &["Authorization"], |rng| {
                    any(
                        rng,
                        vec![
                            json!({"secret": "token", "version": 1}),
                            json!({"secret": "newline", "version": 1}),
                            json!({"secret": "missing", "version": 9}),
                        ],
                    )
                })
            },
        );
        // An authority, what is no certificate, or none; a fingerprint, what is none, or none; a certificate the
        // worker holds, or one it does not; and whether public roots are trusted, which beside none of these is refused.
        self.draw(
            "trustedAuthorities",
            3,
            |rng| {
                any(
                    rng,
                    vec![json!("not a certificate"), json!(""), json!(3), json!(authority)],
                )
            },
            |_| json!(authority),
        );
        let fingerprint = format!("sha-256{}", ":AB".repeat(32));
        self.draw(
            "trustedFingerprints",
            3,
            |rng| {
                any(
                    rng,
                    vec![json!(["AB:CD"]), json!([""]), json!(fingerprint), json!([3]), json!([])],
                )
            },
            |_| json!([fingerprint]),
        );
        self.draw(
            "certificate",
            4,
            |rng| any(rng, vec![json!(""), json!(" "), json!(3), json!("missing")]),
            |_| json!("client"),
        );
        self.draw(
            "trustPublic",
            4,
            |rng| any(rng, vec![json!("yes"), json!(1), json!(true)]),
            |rng| json!(rng.chance(2)),
        );
        let [refused, taken] = in_flight;
        self.draw("inFlight", 2, |rng| any(rng, refused), |rng| any(rng, taken));
        self.draw("maxRequestBytes", 2, size, |rng| {
            any(rng, vec![json!(4096), json!("256 KiB"), json!("4 MiB"), json!(4 << 20)])
        });
        self.draw(
            "stallAfterSecs",
            2,
            |rng| any(rng, vec![json!(0), json!(121), json!(u64::MAX), json!(-1), json!("30")]),
            |rng| any(rng, vec![json!(1), json!(30), json!(120)]),
        );
    }

    /// A bundle of format `version` holding the destination. `values` are the settings' values its fuzzer must reach.
    pub fn bundle(self, version: u32, values: &[(&str, &str)]) -> Drawn {
        let d = self.destination;
        let settings = d.keys().filter(|k| !["id", "type"].contains(&k.as_str())).cloned();
        let values = (values.iter())
            .filter(|(key, value)| d.get(*key) == Some(&json!(value)))
            .map(|(key, value)| format!("{key} {value}"));
        let zones = self.taken.iter().map(|taken| format!("zoneUrls {}", taken.outcome));
        let set = settings.chain(values).chain(zones).collect();
        let json = json!({
            "version": version,
            "sources": [{"id": "s", "type": "kafka", "brokers": "b:9092", "topics": ["t"], "groupId": "g"}],
            "destinations": [d],
            "pipelines": [{"id": "p", "name": "p", "steps": []}],
            "routes": [{"id": "r", "source": "s", "pipeline": "p", "deliver": [{"to": ["d"]}]}],
        });
        Drawn {
            json: json.to_string(),
            set,
            taken: self.taken,
        }
    }
}

/// How far a bundle's settings got.
#[derive(Debug, PartialEq)]
pub enum Settled {
    /// No system configuration at all.
    Unparsed,
    Refused,
    /// Valid, and the destination they make delivered a row.
    Delivered,
    /// Valid, and this worker holds no credential or certificate they name, which the destination says rather than
    /// sending without.
    Unresolved,
}

/// Draws a bundle for each seed with `draw`, given an authority's certificate, and takes it as far as `settle` does.
/// None may panic, and each of `settings`, and each of `values`, is reached in a destination that delivers.
pub fn run(
    settings: &[&str],
    values: &[&str],
    draw: impl Fn(&mut Rng, &str) -> Drawn,
    settle: impl Fn(&str, &HeldSecrets, Option<&Taken>) -> Result<Settled, String>,
) {
    let authority = certs::Authority::new("http-settings-fuzz");
    let client = authority.issue("client", Vec::new());
    let mut secrets = HeldSecrets::default();
    secrets.set_stored([
        ("token".to_string(), 1, "Bearer t-123".to_string()),
        ("newline".to_string(), 1, "Bearer t-123\n".to_string()),
    ]);
    secrets.take([smeltr::heartbeat::SecretDelivery {
        name: "client".to_string(),
        version: 1,
        value: client.key,
        chain: Some(client.certificate),
    }]);
    let delivering = |setting: &str| format!("{setting} in a destination that delivers");
    let zones = ["zoneUrls own", "zoneUrls other", "zoneUrls noZone"];
    let mut coverage = Coverage::new(
        (settings.iter().map(|s| s.to_string()))
            .chain((settings.iter().chain(values).chain(&zones)).map(|s| delivering(s)))
            .chain(["Unparsed", "Refused", "Delivered", "Unresolved"].map(String::from)),
    );
    fuzz::run(1..10_000, |seed| {
        let Drawn { json, set, taken } = draw(&mut Rng::seeded(seed), &authority.pem);
        let settled = match catch_unwind(AssertUnwindSafe(|| settle(&json, &secrets, taken.as_ref()))) {
            Ok(Ok(settled)) => settled,
            Ok(Err(e)) => return Err(format!("{e}\n{json}")),
            Err(_) => return Err(format!("panicked on {json}")),
        };
        coverage.reach(format!("{settled:?}"));
        for setting in set {
            if settled == Settled::Delivered {
                coverage.reach(delivering(&setting));
            }
            if !setting.contains(' ') {
                coverage.reach(setting);
            }
        }
        Ok(())
    });
    coverage.assert_complete();
}
