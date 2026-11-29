//! The security events a test hears said: every `recorded` line raised on the threads of a runtime it builds, the
//! blocking pool's among them, since the store says each on the thread that writes it.

use std::sync::Arc;

use smeltr::sync::Mutex;
use tracing_subscriber::layer::SubscriberExt;

/// A security event as its `recorded` line says it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Recorded {
    pub actor: String,
    pub action: String,
    pub subject: String,
    pub outcome: String,
}

/// What a test's runtime has said, oldest first.
#[derive(Clone, Default)]
pub(crate) struct Heard(Arc<Mutex<Vec<Recorded>>>);

impl Heard {
    /// Runs `f` on a runtime whose threads, and this one, report each security event they log to this.
    pub(crate) fn run<T>(&self, runtime: tokio::runtime::Builder, f: impl FnOnce(&tokio::runtime::Runtime) -> T) -> T {
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(Catch(self.0.clone())));
        let on_each = dispatch.clone();
        let mut runtime = runtime;
        let runtime = runtime
            .enable_all()
            .on_thread_start(move || {
                // Held for the thread's whole life, which ends with the runtime.
                std::mem::forget(tracing::dispatcher::set_default(&on_each));
            })
            .build()
            .expect("a runtime for the test");
        tracing::dispatcher::with_default(&dispatch, || f(&runtime))
    }

    /// Every security event said so far, oldest first.
    pub(crate) fn recorded(&self) -> Vec<Recorded> {
        self.0.lock().clone()
    }
}

struct Catch(Arc<Mutex<Vec<Recorded>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Catch {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if (event.metadata().target(), event.metadata().name()) != ("api", "recorded") {
            return;
        }
        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        let field = |key: &str| {
            fields
                .0
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        self.0.lock().push(Recorded {
            actor: field("actor"),
            action: field("action"),
            subject: field("subject"),
            outcome: field("outcome"),
        });
    }
}

struct Fields(Vec<(String, String)>);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push((
            field.name().to_string(),
            format!("{value:?}").trim_matches('"').to_string(),
        ));
    }
}
