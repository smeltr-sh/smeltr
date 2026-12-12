//! The `tracing` end of the buffer: what turns an event into something that can cross a thread.

use std::borrow::Cow;
use std::time::{Instant, SystemTime};

use tracing::span::{Attributes, Id};
use tracing::subscriber::Interest;
use tracing::{Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

use super::event::{Collect, Event};
use super::hand_off;

/// Every `tracing` event in the process arrives here -- our own call sites, and anything a library reports
/// through the `log` facade.
///
/// A span of ours lends its fields and its class to every line raised inside it, kept or not, so a line deep in a
/// commit says which source and batch it was about without its call site knowing, and a library's line inside it has
/// a class. When a kept one closes it is said, at its own level, with how long it was open. A library's spans are
/// neither: what it names in them is its own business, and it opens far too many to say.
pub(crate) struct LogLayer;

/// What a span of ours knew, kept on it for the lines raised inside it and for its own closing line.
struct Known {
    /// Its target, which a library's line said inside it takes as its class.
    class: &'static str,
    fields: Vec<(Cow<'static, str>, super::event::Value)>,
    /// When it opened, if it was kept then.
    opened: Option<Instant>,
}

/// The type of the line a span of ours says when it closes.
const FINISHED: &str = "finished";

impl<S> Layer<S> for LogLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    /// A library's call site is asked each time, since its class is the span it is said inside. Ours are asked once
    /// and cached until the levels change.
    fn register_callsite(&self, metadata: &'static tracing::Metadata<'static>) -> Interest {
        if is_library(metadata.target()) {
            Interest::sometimes()
        } else if metadata.is_span() || ours_kept(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    /// Asked once per call site of ours and cached until the levels change, so a site below its level costs its
    /// caller nothing at all: the field expressions and the message are never evaluated. A library's line, through
    /// the `log` facade or not, is asked each time, with the library's own target.
    fn enabled(&self, metadata: &tracing::Metadata<'_>, ctx: Context<'_, S>) -> bool {
        let target = metadata.target();
        let level = as_said_here(target, *metadata.level());
        // The highest any line is kept at first, which needs no lock: a library's line is asked every time.
        if level > super::max_level() {
            return false;
        }
        if !is_library(target) {
            return metadata.is_span() || ours_kept(metadata);
        }
        let class = ctx.lookup_current().and_then(|span| class_around(span.scope()));
        level <= super::levels::kept_at(class, library(target), super::levels::service(target))
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if is_library(attrs.metadata().target()) {
            return;
        }
        let kept = ours_kept(attrs.metadata());
        let mut collected = Collect::default();
        attrs.record(&mut collected);
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(Known {
                class: attrs.metadata().target(),
                fields: collected.fields,
                opened: kept.then(Instant::now),
            });
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
        let mut collected = Collect::default();
        event.record(&mut collected);
        let metadata = event.metadata();

        // `tracing-log` dispatches every record from one callsite per level, whose target is the literal "log",
        // and carries the originating library in a field instead. Our own events have it in their metadata.
        let (class, kind, service) = match collected.log_target.take() {
            Some(target) => {
                let class = ctx.event_scope(event).and_then(class_around);
                let service = super::levels::service(&target);
                (class, Cow::Owned(library(&target).to_string()), service)
            }
            None if is_library(metadata.target()) => {
                let class = ctx.event_scope(event).and_then(class_around);
                let target = metadata.target();
                (class, Cow::Borrowed(library(target)), super::levels::service(target))
            }
            None => (
                Some(metadata.target()),
                Cow::Borrowed(metadata.name()),
                metadata.module_path().and_then(super::levels::service),
            ),
        };
        // Innermost first, so a field the line or a nearer span names wins over the same name further out.
        let mut fields = collected.fields;
        for span in ctx.event_scope(event).into_iter().flatten() {
            lend(&span.extensions(), &mut fields);
        }
        let level = as_said_here(metadata.target(), *metadata.level());
        hand_off(shaped(level, class, kind, service, collected.message, fields));
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let metadata = span.metadata();
        let (mut fields, took) = {
            let extensions = span.extensions();
            let Some((known, opened)) = extensions.get::<Known>().and_then(|k| Some((k, k.opened?))) else {
                return;
            };
            (known.fields.clone(), opened.elapsed())
        };
        for outer in span.scope().skip(1) {
            lend(&outer.extensions(), &mut fields);
        }
        let ms = super::millis(took);
        // The duration wins over a span field of the same name, so `ms` always means how long it was open.
        fields.retain(|(name, _)| name != "ms");
        fields.push(("ms".into(), super::event::Value::Uint(ms)));
        let message = format!("{} finished", metadata.name());
        hand_off(shaped(
            *metadata.level(),
            Some(metadata.target()),
            Cow::Borrowed(FINISHED),
            metadata.module_path().and_then(super::levels::service),
            message,
            fields,
        ));
    }
}

/// Whether a line or span of ours from `metadata` is kept: its class is its target and its type its name, or
/// [`FINISHED`] for a span, whose name is its sentence.
fn ours_kept(metadata: &tracing::Metadata<'_>) -> bool {
    let level = *metadata.level();
    let kind = if metadata.is_span() { FINISHED } else { metadata.name() };
    let service = metadata.module_path().and_then(super::levels::service);
    super::levels::keeps(level, Some(metadata.target()), kind, service)
}

/// The class of the innermost span of ours in `scope`, which a library's line said there takes.
fn class_around<S>(scope: tracing_subscriber::registry::Scope<'_, S>) -> Option<&'static str>
where
    S: for<'a> LookupSpan<'a>,
{
    scope
        .into_iter()
        .find_map(|span| span.extensions().get::<Known>().map(|known| known.class))
}

/// Gives `into` every `field` that each of `from` lends, in place of any it had: how a thread that works for several
/// things at once, such as the Kafka client several sources share, names each of them on its lines as they come and
/// go.
pub(crate) fn gather<'a>(into: &tracing::Span, field: &'static str, from: impl IntoIterator<Item = &'a tracing::Span>) {
    let mut gathered = Vec::new();
    for span in from {
        with_known(span, |known| {
            gathered.extend(known.fields.iter().filter(|(n, _)| n == field).cloned())
        });
    }
    with_known(into, |known| {
        known.fields.retain(|(name, _)| name != field);
        known.fields.append(&mut gathered);
    });
}

/// Runs `f` on what `span` knows, when it is a span of ours.
fn with_known(span: &tracing::Span, f: impl FnOnce(&mut Known)) {
    span.with_subscriber(|(id, dispatch)| {
        let Some(registry) = dispatch.downcast_ref::<tracing_subscriber::Registry>() else {
            return;
        };
        let Some(span) = registry.span(id) else { return };
        if let Some(known) = span.extensions_mut().get_mut::<Known>() {
            f(known);
        }
    });
}

/// A library's line's type: its crate, which is its target's first part.
fn library(target: &str) -> &str {
    target.split_once("::").map_or(target, |(krate, _)| krate)
}

/// `known`'s fields, onto `fields` where they do not already name the same thing. A name the span gives more than
/// once is lent each time.
fn lend(
    extensions: &tracing_subscriber::registry::Extensions<'_>,
    fields: &mut Vec<(Cow<'static, str>, super::event::Value)>,
) {
    let Some(known) = extensions.get::<Known>() else { return };
    let named = fields.len();
    for (name, value) in &known.fields {
        if !fields[..named].iter().any(|(n, _)| n == name) {
            fields.push((name.clone(), value.clone()));
        }
    }
}

/// One line, with what the layer attaches to every line: who and where said it, and its place in this process's
/// life.
fn shaped(
    level: Level,
    class: Option<&'static str>,
    kind: Cow<'static, str>,
    service: Option<&'static str>,
    message: String,
    fields: Vec<(Cow<'static, str>, super::event::Value)>,
) -> Event {
    Event {
        timestamp: SystemTime::now(),
        level,
        class: class.map(Cow::Borrowed),
        r#type: kind,
        service: service.map(Cow::Borrowed),
        message,
        fields,
        worker: super::worker(),
        thread: std::thread::current().name().map(str::to_string),
        local_only: super::delivering(),
        seq: super::next_seq(),
    }
}

/// Whether `target` is a library's: a module path, the `log` facade's relay, or librdkafka, which names itself.
pub(super) fn is_library(target: &str) -> bool {
    target == "log" || target == "librdkafka" || target.contains("::")
}

/// `level` as a line from `target` is kept: a library's info is debug here and its debug is trace, since what a
/// library says at those levels Smeltr says better itself. Its warn and error are what they say. A library's
/// target is a module path; `tracing-log` relays the `log` facade from a callsite whose target is `log`.
fn as_said_here(target: &str, level: Level) -> Level {
    if !is_library(target) {
        return level;
    }
    match level {
        Level::INFO => Level::DEBUG,
        Level::DEBUG | Level::TRACE => Level::TRACE,
        severe => severe,
    }
}

/// The `log` facade's own ceiling for `max`, the threshold the lines are kept at: one step above it, since a
/// library's line is kept one step below what it says.
pub(crate) fn facade_ceiling(max: Level) -> Level {
    match max {
        Level::INFO => Level::WARN,
        Level::DEBUG => Level::INFO,
        same => same,
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// What the layer hands on while `f` runs, everything kept.
    pub(crate) fn handed(f: impl FnOnce()) -> Vec<Event> {
        handed_at(Level::TRACE, f)
    }

    fn handed_at(level: Level, f: impl FnOnce()) -> Vec<Event> {
        use tracing_subscriber::layer::SubscriberExt;
        super::super::levels::set(super::super::levels::Levels::at(level));
        let tap = super::super::tap();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(LogLayer), f);
        tap.drain(100)
    }

    fn field<'a>(event: &'a Event, name: &str) -> Option<&'a super::super::event::Value> {
        event.fields.iter().find(|(n, _)| n == name).map(|(_, v)| v)
    }

    /// A line inside a span of ours carries the span's fields, a nearer one's and its own winning, and the span's
    /// end is a line of its own with how long it was open.
    #[test]
    fn a_span_lends_its_fields_and_says_when_it_ends() {
        use super::super::event::Value;
        let events = handed(|| {
            let outer = tracing::trace_span!(target: "pipelines", "a read", subject = "orders", batch = 7_u64);
            let _outer = outer.enter();
            let inner = tracing::trace_span!(target: "pipelines", "a commit", batch = 8_u64);
            let _inner = inner.enter();
            tracing::trace!(name: "committed", target: "pipelines", partitions = 2_u64, "offsets were committed");
        });
        let line = events.iter().find(|e| e.r#type == "committed").expect("the line");
        assert_eq!(line.class.as_deref(), Some("pipelines"));
        assert_eq!(field(line, "subject"), Some(&Value::Str("orders".into())));
        assert_eq!(field(line, "batch"), Some(&Value::Uint(8)), "the nearer span's");
        assert_eq!(field(line, "partitions"), Some(&Value::Uint(2)));
        let ends: Vec<(&str, &str)> = events
            .iter()
            .filter(|e| field(e, "ms").is_some())
            .map(|e| (e.r#type.as_ref(), e.message.as_str()))
            .collect();
        assert_eq!(
            ends,
            vec![("finished", "a commit finished"), ("finished", "a read finished")]
        );
        let commit = events.iter().find(|e| e.message == "a commit finished").unwrap();
        assert_eq!(commit.message, "a commit finished");
        assert_eq!(
            field(commit, "subject"),
            Some(&Value::Str("orders".into())),
            "an end carries its outer spans' fields too"
        );
    }

    /// A span records only the fields its site names. `#[instrument]` would otherwise record every argument,
    /// and an argument can be a credential or a record's values, so every use of it says `skip_all`.
    #[test]
    fn every_instrumented_function_records_only_what_it_names() {
        fn walk(dir: &std::path::Path, found: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, found);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let text = std::fs::read_to_string(&path).unwrap();
                    for (at, _) in text.match_indices("instrument(") {
                        let before = &text[..at];
                        if !(before.ends_with("#[") || before.ends_with("#[tracing::")) {
                            continue;
                        }
                        let attribute = &text[at..at + text[at..].find(")]").unwrap_or(text.len() - at)];
                        if !attribute.contains("skip_all") {
                            found.push(format!("{}: {attribute}", path.display()));
                        }
                    }
                }
            }
        }
        let mut found = Vec::new();
        walk(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut found,
        );
        assert!(found.is_empty(), "instrumented without skip_all:\n{}", found.join("\n"));
    }

    /// Turning a class up opens its call sites at once, the same sites that were closed, and leaves the rest shut.
    #[test]
    fn a_class_turned_up_is_said_from_then_on() {
        use super::super::levels::{self, Levels};
        use tracing_subscriber::layer::SubscriberExt;
        let tap = super::super::tap();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(LogLayer), || {
            let say = || {
                tracing::trace!(name: "lag_unmeasured", target: "sources", "lag cannot be measured");
                tracing::trace!(name: "statement_ran", target: "store", "a store ran a statement");
            };
            levels::set(Levels::at(Level::INFO));
            say();
            let mut up = Levels::at(Level::INFO);
            up.classes.insert("sources".into(), Level::TRACE);
            levels::set(up);
            say();
            levels::set(Levels::at(Level::INFO));
            say();
        });
        let said: Vec<(Option<String>, String, Option<String>)> = tap
            .drain(100)
            .into_iter()
            .map(|e| (e.class.map(Into::into), e.r#type.into(), e.service.map(Into::into)))
            .collect();
        assert_eq!(said, [(Some("sources".into()), "lag_unmeasured".into(), None)]);
    }

    /// A span held and never entered, as a background pass holds one across its awaits, still says when it ends.
    #[test]
    fn a_span_never_entered_says_when_it_ends() {
        let events = handed(|| {
            let pass = tracing::trace_span!(target: "processes", "a background pass", task = "check alerts");
            drop(pass);
        });
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].message, "a background pass finished");
        assert!(field(&events[0], "task").is_some() && field(&events[0], "ms").is_some());
    }

    /// A library's span lends nothing and says nothing.
    #[test]
    fn a_library_span_is_not_said() {
        let events = handed(|| {
            let span = tracing::trace_span!(target: "hyper::proto", "parse", token = "abc");
            let _entered = span.enter();
            tracing::trace!(name: "polled", target: "pipelines", "a source was polled");
        });
        assert_eq!(events.len(), 1);
        assert!(field(&events[0], "token").is_none());
    }

    /// A library's line takes the class of the span of ours it is said inside, and its crate as its type.
    #[test]
    fn a_library_line_takes_the_class_around_it() {
        let events = handed(|| {
            tracing::trace!(target: "ureq::pool", "outside");
            let span = tracing::trace_span!(target: "destinations", "an egress thread");
            let _entered = span.enter();
            tracing::trace!(target: "ureq::pool", "inside");
        });
        let said: Vec<(Option<&str>, &str)> = events
            .iter()
            .filter(|e| e.r#type == "ureq")
            .map(|e| (e.class.as_deref(), e.message.as_str()))
            .collect();
        assert_eq!(said, [(None, "outside"), (Some("destinations"), "inside")]);
    }

    /// A span below its level still lends its class and its fields, to our lines and a library's alike: the data
    /// path opens its spans at trace, and a line raised inside one at warn must still say which destination it is
    /// about. It says nothing when it ends.
    #[test]
    fn a_span_not_kept_lends_its_class_and_fields() {
        use super::super::event::Value;
        let events = handed_at(Level::INFO, || {
            let span = tracing::trace_span!(target: "destinations", "a destination", destination = "d1");
            let _entered = span.enter();
            tracing::warn!(name: "stalled", target: "destinations", "a destination is stalled");
            tracing::warn!(target: "librdkafka", facility = "FAIL", "a broker is down");
        });
        assert_eq!(events.len(), 2, "no line for the span's end");
        for line in &events {
            assert_eq!(line.class.as_deref(), Some("destinations"));
            assert_eq!(field(line, "destination"), Some(&Value::Str("d1".into())));
        }
    }

    /// A span that gathers another's field lends every value gathered, and gathering again replaces them: a client
    /// several sources share names each one attached now.
    #[test]
    fn a_span_lends_every_value_it_gathered() {
        use super::super::event::Value;
        let sources = |events: &[Event]| -> Vec<Value> {
            let line = events.iter().find(|e| e.r#type == "rebalanced").expect("the line");
            line.fields
                .iter()
                .filter(|(n, _)| n == "source")
                .map(|(_, v)| v.clone())
                .collect()
        };
        let said = |gathered: &[&str]| {
            handed(|| {
                let spans: Vec<_> = (gathered.iter())
                    .map(|name| tracing::trace_span!(target: "sources", "a source", source = *name))
                    .collect();
                let client = tracing::trace_span!(target: "sources", "a Kafka client", group = "g");
                super::gather(&client, "source", &spans);
                client.in_scope(|| tracing::info!(name: "rebalanced", target: "sources", "partitions moved"));
            })
        };
        assert_eq!(
            sources(&said(&["a", "b"])),
            vec![Value::Str("a".into()), Value::Str("b".into())]
        );
        assert_eq!(sources(&said(&[])), vec![]);
    }

    #[test]
    fn a_library_line_is_kept_one_step_below_what_it_says() {
        assert_eq!(as_said_here("ureq::pool", Level::DEBUG), Level::TRACE);
        assert_eq!(as_said_here("log", Level::INFO), Level::DEBUG);
        assert_eq!(as_said_here("hyper_util::client", Level::WARN), Level::WARN);
        assert_eq!(as_said_here("destinations", Level::DEBUG), Level::DEBUG);
        assert_eq!(as_said_here("heartbeats", Level::INFO), Level::INFO);
    }

    #[test]
    fn the_facade_ceiling_admits_what_is_kept_and_no_more() {
        for max in [Level::ERROR, Level::WARN, Level::INFO, Level::DEBUG, Level::TRACE] {
            let ceiling = facade_ceiling(max);
            for said in [Level::ERROR, Level::WARN, Level::INFO, Level::DEBUG, Level::TRACE] {
                let kept = as_said_here("log", said) <= max;
                assert!(
                    !kept || said <= ceiling,
                    "at {max} a library's {said} is kept but the facade drops it"
                );
            }
            assert!(
                as_said_here("log", ceiling) <= max,
                "at {max} the facade admits {ceiling}, which is dropped"
            );
        }
    }
}
