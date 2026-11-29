//! The security events a test hears: this process's `recorded` lines, read through a tap as a logs source reads
//! them. Each test runs in a process of its own, so what a tap hears is its own test's.

use std::cell::RefCell;
use std::time::{Duration, Instant};

/// A security event by its line's fields: `actor`, `action`, `subject` and `outcome` among them.
pub(crate) type Recorded = std::collections::BTreeMap<String, String>;

/// The security events this process logs from the moment the tap is opened.
pub(crate) struct Heard(smeltr::logs::Tap, RefCell<Vec<Recorded>>);

impl Heard {
    /// Starts this process's logs, unless something already has, and listens from now on.
    pub(crate) fn open() -> Heard {
        smeltr::logs::start();
        Heard(smeltr::logs::tap(), RefCell::default())
    }

    /// Every security event heard so far, oldest first, once `enough` holds of them, or what was heard within five
    /// seconds: the logs reach a tap on a thread of their own.
    pub(crate) fn until(&self, enough: impl Fn(&[Recorded]) -> bool) -> Vec<Recorded> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let mut heard = self.1.borrow_mut();
            for event in self.0.drain(1024) {
                let log = serde_json::to_value(smeltr::heartbeat::LogDto::from(&event)).unwrap_or_default();
                if (log["class"].as_str(), log["type"].as_str()) == (Some("api"), Some("recorded")) {
                    let fields = log["fields"].as_array().into_iter().flatten();
                    heard.push(
                        fields
                            .filter_map(|pair| {
                                Some((pair[0].as_str()?.to_string(), pair[1]["value"].as_str()?.to_string()))
                            })
                            .collect(),
                    );
                }
            }
            if enough(&heard) || Instant::now() >= deadline {
                return heard.clone();
            }
            drop(heard);
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
