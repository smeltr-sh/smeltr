//! The consumer a deployment's Kafka sources share: one librdkafka client for every source whose client
//! configuration is the same, polled on one thread that serves the group, and each source's records taken straight
//! into batches by the transform threads that fill them (`io::Fill`).
//!
//! ```mermaid
//! flowchart LR
//!   P1[source 1's partitions] -->|forwarded by partition| S1[source 1's fill queues]
//!   PN[source N's partitions] -->|forwarded by partition| SN[source N's fill queues]
//!   S1 -->|fill a batch| T[transform threads]
//!   SN -->|fill a batch| T
//!   C[consumer's queue: rebalances, commits, errors] -->|poll| CT[client thread]
//!   R[readers: commit, place, pause, ask schemas] --> CT
//! ```
//!
//! Each source has one fill queue for each transform thread ([`FillQueue`]), and each partition it is assigned forwards
//! its records to one of them, always the same. A fill takes a batch at a time off a fill queue
//! (`rd_kafka_consume_batch_queue`), so librdkafka takes its per-poll locks once a batch rather than once a record. One
//! fill at a time takes from a fill queue, and it records what each partition read under the batch's id before it lets
//! go, so a partition's batches commit in offset order. Fills of different fill queues run side by side. A fill queue
//! going from empty to holding records wakes the transform threads. Rebalances stay on the consumer's queue, which the
//! client thread polls.
//!
//! librdkafka bounds a forwarded partition's queue by what the queue it forwards to holds, so each fill queue is
//! bounded at its share of the source's queue ([`ClientSizing::queue`]), and a source whose batches nobody fills keeps
//! what librdkafka fetched and fetches no more.
//!
//! One client has one `group.id`, so sources share a client only when they share a group, brokers, TLS,
//! properties, `fetch_bytes` and whether a fresh partition starts at the earliest or the latest record. Topics, the
//! start a source places a fresh partition at, and its stop are each source's own. Two sources may not read one
//! topic in one group: the group would split its partitions between them.
//!
//! A source's partitions are paused while it is blocked, while it keeps its membership, while it settles, while a
//! partition waits to be placed, and while a partition is at its stop. [`Slot::sync`] is the one place that decides.

use crate::sync::{Condvar, Mutex, MutexGuard};
use std::cell::{Cell, OnceCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{CStr, CString, c_void};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rdkafka::ClientContext;
use rdkafka::bindings;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, RebalanceProtocol};
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Headers, Message};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use regex::Regex;

use crate::io::secrets::HeldSecrets;
use crate::io::settings::{KafkaSourceConfig, StartPosition, StopPosition, Tls};
use crate::io::{BatchId, Filled, IoError, Meta, PartitionLag, TopicPartition};

use super::{
    CLIENT_ID, ClientSizing, DECOMPRESS_SLACK_QUARTERS, FETCHED_RECORD_BYTES, LAG_QUERY_TIMEOUT, LAG_SAMPLE_INTERVAL,
    PLACE_TIMEOUT, READER_STALL_AFTER, STATS_INTERVAL, apply_client_config, headers_of, topic_pattern,
};

/// How long the client thread waits in one poll: how soon it sees a stop, a subscription to send, or a reader that
/// stopped reading.
const CLIENT_POLL: Duration = Duration::from_millis(100);

/// How often a resize looks again for the sources still holding the consumer it closes.
const CONSUMER_RELEASE_WAIT: Duration = Duration::from_millis(10);

/// The most records one batch call takes off the client's own queue.
pub(super) const FETCH_BATCH: usize = 256;

/// How long a changed subscription waits for the next change before it is sent. A deployment attaches its sources
/// one after another, and every subscription sent is a rebalance.
const SUBSCRIBE_SETTLE: Duration = Duration::from_millis(200);

/// How often the client thread looks for readers that stopped reading.
const STALL_CHECK_EVERY: Duration = Duration::from_secs(1);

/// How often a client whose sources name topic patterns lists the cluster's topics: how soon a new topic a pattern
/// matches is read.
const TOPIC_LIST_EVERY: Duration = Duration::from_secs(30);

/// How often the sampler thread wakes to see what is due.
const SAMPLER_TICK: Duration = Duration::from_secs(1);

/// A partition the group handed over: its topic and its number.
pub(super) type Assigned = (String, i32);

/// Every shared client of one deployment. A source attaches to the client its configuration names, which is built
/// on the first attach and closed when its last source is dropped.
#[derive(Default)]
pub struct Clients {
    entries: Mutex<Vec<Entry>>,
    /// Numbers each source in the order it attached, so of two that may not both read a topic the later one is
    /// refused.
    attached: AtomicU64,
    /// The fill queues each source has ([`FillQueue`]): one for each transform thread that fills its batches. 0 is one.
    fill_queues: usize,
}

/// One client, as the registry knows it. `routes` outlives the client, so comparing two clients never keeps one
/// alive.
struct Entry {
    key: Vec<(String, String)>,
    /// The static member it joined its group as.
    instance: Option<String>,
    client: Weak<Client>,
    routes: Routes,
}

impl Clients {
    /// The clients of a deployment whose batches `fill_queues` transform threads fill.
    pub fn with_fill_queues(fill_queues: usize) -> Clients {
        Clients {
            fill_queues,
            ..Clients::default()
        }
    }

    /// Attaches a source reading `config` to the client its configuration names, building that client if none is
    /// open. A source that would read a topic another source on the same cluster reads in the same group is
    /// attached refused: it reads nothing and says why (`Slot::refused`).
    pub(super) fn attach(
        self: &Arc<Clients>,
        config: &KafkaSourceConfig,
        tls: Option<&Tls>,
        secrets: &HeldSecrets,
    ) -> Result<(Arc<Client>, Arc<Slot>), IoError> {
        for topic in &config.topics {
            if let Some(Err(e)) = topic_pattern(topic) {
                return Err(IoError::transient(format!(
                    "topic pattern {topic:?} does not compile: {e}"
                )));
            }
        }
        let fill_queues = self.fill_queues.max(1);
        let client_config = client_config(config, tls, secrets, fill_queues)?;
        let key: Vec<(String, String)> = client_config
            .config_map()
            .into_keys()
            // `config_map` masks secrets, and two sources that differ only in a password are two identities.
            .map(|k| (k.to_string(), client_config.get(k).unwrap_or_default().to_string()))
            .collect();
        let slot = Arc::new(Slot::new(
            config,
            self.attached.fetch_add(1, Ordering::Relaxed),
            fill_queues,
        ));

        let mut entries = self.entries.lock();
        entries.retain(|e| e.client.strong_count() > 0);
        let client = match entries
            .iter()
            .find_map(|e| (e.key == key).then(|| e.client.upgrade()).flatten())
        {
            Some(client) => client,
            None => {
                let mut client_config = client_config;
                let instance = config.member.as_ref().map(|member| {
                    // The first place no open client of the group holds: two members under one id fence each other.
                    let held: HashSet<&str> = entries
                        .iter()
                        .filter(|e| e.routes.0.group == config.group_id)
                        .filter_map(|e| e.instance.as_deref())
                        .collect();
                    let id = (0..)
                        .map(|n| instance_id(member, n))
                        .find(|id| !held.contains(id.as_str()))
                        .unwrap();
                    client_config.set("group.instance.id", &id);
                    id
                });
                let client = Client::start(client_config, config, fill_queues, Arc::downgrade(self))?;
                entries.push(Entry {
                    instance,
                    key,
                    client: Arc::downgrade(&client),
                    routes: client.routes.clone(),
                });
                client
            }
        };
        client.routes.attach(&slot);
        if let Some(cluster) = client.routes.0.cluster.get() {
            refuse_overlaps(&entries, &client.routes, cluster);
        }
        Ok((client, slot))
    }

    /// Records that `routes`' client is connected to `cluster`, and settles each topic two sources on that cluster
    /// read in one group from different clients (`refuse_overlaps`): broker lists that differ can name one cluster,
    /// and only the cluster can say so.
    fn note_cluster(&self, routes: &Routes, cluster: String) {
        let entries = self.entries.lock();
        let cluster = routes.0.cluster.get_or_init(|| cluster);
        refuse_overlaps(&entries, routes, cluster);
    }

    /// What `routes`' patterns must skip because a source on another client reads it (`read_elsewhere`). Nothing
    /// until the client knows its cluster: `note_cluster` settles what was matched before then.
    fn read_elsewhere(&self, routes: &Routes) -> HashSet<Arc<str>> {
        let Some(cluster) = routes.0.cluster.get() else {
            return HashSet::new();
        };
        read_elsewhere(&self.entries.lock(), routes, cluster)
    }
}

/// Settles each topic two sources read in `routes`' group on `cluster` from different clients. A source whose pattern
/// matched it skips it (`Routes::skip`), the later one when both did. Of two that name it, the later is refused.
fn refuse_overlaps(entries: &[Entry], routes: &Routes, cluster: &str) {
    for other in entries {
        let theirs = &other.routes;
        if Arc::ptr_eq(&theirs.0, &routes.0)
            || other.client.strong_count() == 0
            || theirs.0.group != routes.0.group
            || theirs.0.cluster.get().map(String::as_str) != Some(cluster)
        {
            continue;
        }
        let (my_slots, their_slots) = (routes.slots(), theirs.slots());
        for mine in &my_slots {
            for their in &their_slots {
                let (later, later_routes, earlier, earlier_routes) = if mine.seq > their.seq {
                    (mine, routes, their, theirs)
                } else {
                    (their, theirs, mine, routes)
                };
                let earlier_names = earlier.names();
                for topic in later.names() {
                    if later.lock().refused.is_some() || earlier.lock().refused.is_some() {
                        break;
                    }
                    if !earlier_names.contains(&topic) {
                        continue;
                    }
                    if !later.topics.contains(&topic) {
                        later_routes.skip(later, &topic);
                        continue;
                    }
                    if !earlier.topics.contains(&topic) {
                        earlier_routes.skip(earlier, &topic);
                        continue;
                    }
                    later_routes.refuse(
                        later,
                        format!(
                            "topic {topic:?} is already read in consumer group {:?} by another source on this worker, \
                             whose brokers {:?} name the same cluster, so the group would split its partitions between \
                             them and each would see part of it. Read it from one source, or give one of them its own \
                             group",
                            routes.0.group, earlier_routes.0.brokers
                        ),
                    );
                }
            }
        }
    }
}

/// Every topic a source not refused reads in `routes`' group on `cluster` through another client: what its patterns
/// skip.
fn read_elsewhere(entries: &[Entry], routes: &Routes, cluster: &str) -> HashSet<Arc<str>> {
    entries
        .iter()
        .filter(|e| {
            !Arc::ptr_eq(&e.routes.0, &routes.0)
                && e.client.strong_count() > 0
                && e.routes.0.group == routes.0.group
                && e.routes.0.cluster.get().map(String::as_str) == Some(cluster)
        })
        .flat_map(|e| e.routes.slots())
        .filter(|s| s.lock().refused.is_none())
        .flat_map(|s| s.names())
        .collect()
}

/// The static member a worker's client joins its group as: the worker, and the client's place among this deployment's
/// clients of the group. Sources attach in the order the bundle lists them, so a redeploy that keeps the group's clients
/// gives each the id it had. Kafka takes ASCII letters, digits, `.`, `_` and `-`, up to 249 of them.
fn instance_id(member: &str, place: usize) -> String {
    let suffix = format!("-{place}");
    member
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .take(249 - suffix.len())
        .chain(suffix.chars())
        .collect()
}

/// Holds the client's memory to `sizing`'s bounds: its fetch request and its queue.
pub(super) fn set_sizing(client_config: &mut ClientConfig, sizing: ClientSizing) {
    client_config
        // Each fill queue, which every partition forwarded to it counts against. Its bounds count payloads and
        // records, and stop the next fetch, never one in flight (`ClientSizing::ceiling`).
        .set(
            "queued.max.messages.kbytes",
            (sizing.queue_payload_bytes() / 1024).to_string(),
        )
        .set("queued.min.messages", sizing.queue_records().to_string())
        // Both caps the same: one hot partition may fill a request.
        .set("fetch.max.bytes", sizing.request().to_string())
        .set("fetch.message.max.bytes", sizing.request().to_string());
}

/// The configuration every source reading `config` over `tls` through one client shares: what makes two sources'
/// clients the same client. Sized as it was built, not as resized: a source attaches to the client its configuration
/// names, whatever that client was last resized to.
fn client_config(
    config: &KafkaSourceConfig,
    tls: Option<&Tls>,
    secrets: &HeldSecrets,
    fill_queues: usize,
) -> Result<ClientConfig, IoError> {
    let mut client_config = ClientConfig::new();
    set_sizing(&mut client_config, ClientSizing::of(config).split_over(fill_queues));
    client_config
        .set("bootstrap.servers", &config.brokers)
        .set("group.id", &config.group_id)
        // The runtime commits explicitly, once a batch's destinations have all acknowledged it (design doc, Runtime
        // stages).
        .set("enable.auto.commit", "false")
        // librdkafka's default waits a second to fetch again once that queue is full, which idles a source whose
        // transform drains it in less: Kafka passthrough on one core went from 181k to 306k rows a second.
        .set("fetch.queue.backoff.ms", "10")
        // What the client received, for `Routes::stats` to weigh against what it took.
        .set("statistics.interval.ms", STATS_INTERVAL.as_millis().to_string())
        // librdkafka's default assignors are eager: every rebalance revokes every partition from every member. A
        // group here spans many topics and routinely thousands of partitions, so one restart would stop all of
        // them; cooperative rebalancing revokes only what moves.
        //
        // Cooperative and eager members must not share a group, so a fleet upgrade is a stop-and-restart, not a
        // rolling one.
        .set("partition.assignment.strategy", "cooperative-sticky")
        // Broker-side logs, metrics and quotas key on this; the default is the literal string "rdkafka".
        .set("client.id", CLIENT_ID);
    if let Some(rack) = &config.rack {
        client_config.set("client.rack", rack);
    }

    // After smeltr's own keys. Load-time validation already refuses the reserved ones
    // (`config_file::load::RESERVED_KAFKA_PROPS`).
    apply_client_config(&mut client_config, &config.props, tls, secrets)?;

    // `auto.offset.reset` places a partition with no committed offset at earliest or latest. For a time,
    // `Routes::place` sets it, and this is the fallback when that cannot.
    client_config.set(
        "auto.offset.reset",
        match config.start {
            StartPosition::Latest => "latest",
            StartPosition::Earliest | StartPosition::Timestamp(_) => "earliest",
        },
    );
    Ok(client_config)
}

/// One shared consumer, its thread, and its lag sampler. Dropped with its last source: the thread is joined, then
/// the consumer leaves its group.
pub(super) struct Client {
    pub(super) routes: Routes,
    /// What its consumer is built from, including the static member id it joins the group with, to build it again
    /// when resized.
    client_config: ClientConfig,
    clients: Weak<Clients>,
    /// The threads serving the consumer. Declared before `consumer`, so they stop before it closes. `None` while the
    /// consumer is rebuilt, and if the rebuilt consumer's threads could not be started.
    engine: Mutex<Option<Engine>>,
    consumer: Mutex<Arc<BaseConsumer<Routes>>>,
    /// The Kerberos ticket the consumer signs in with, renewed while this lives. Last, so it outlives the consumer.
    _ticket: Option<super::kerberos::Held>,
}

/// The client thread and the sampler, both sharing the consumer, and the client's own queues they read.
struct Engine {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
    sampler: Option<Sampler>,
    routes: Routes,
}

impl Engine {
    fn start(
        consumer: &Arc<BaseConsumer<Routes>>,
        queues: Option<Queues>,
        routes: &Routes,
        clients: &Weak<Clients>,
    ) -> Result<Engine, IoError> {
        *routes.0.queues.lock() = queues;
        let mut engine = Engine {
            stop: Arc::new(AtomicBool::new(false)),
            thread: None,
            sampler: Some(Sampler::start(Arc::clone(consumer), routes.clone(), clients.clone())),
            routes: routes.clone(),
        };
        let (consumer, routes, stop, clients) = (
            Arc::clone(consumer),
            routes.clone(),
            Arc::clone(&engine.stop),
            clients.clone(),
        );
        let thread = crate::sync::spawn("kafka-client", move || run(&consumer, &routes, &stop, &clients))
            .map_err(|e| IoError::transient(format!("could not start the Kafka client's thread: {e}")))?;
        engine.thread = Some(thread);
        Ok(engine)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        // librdkafka waits for every queue handle to go before the client it belongs to.
        self.routes.close_queues();
        // The sampler shares the consumer, so it goes before the consumer closes.
        self.sampler.take();
    }
}

impl Client {
    fn start(
        client_config: ClientConfig,
        config: &KafkaSourceConfig,
        fill_queues: usize,
        clients: Weak<Clients>,
    ) -> Result<Arc<Client>, IoError> {
        let routes = Routes(Arc::new(RoutesInner {
            group: config.group_id.clone(),
            brokers: config.brokers.clone(),
            sizing: Mutex::new(ClientSizing::of(config).split_over(fill_queues)),
            ..RoutesInner::default()
        }));
        // Its own span, not the first source's, for it reads for every source that attaches.
        let about = tracing::trace_span!(target: "sources", parent: None, "a Kafka client", group = %config.group_id);
        let _ = routes.0.about.set(about.clone());
        let ticket = super::kerberos::hold(&client_config)?;
        let mut consumer: BaseConsumer<Routes> = client_config.create_with_context(routes.clone())?;
        let queues = routes.open_queues(&mut consumer);
        let consumer = Arc::new(consumer);
        let engine = about.in_scope(|| Engine::start(&consumer, queues, &routes, &clients))?;
        Ok(Arc::new(Client {
            routes,
            client_config,
            clients,
            engine: Mutex::new(Some(engine)),
            consumer: Mutex::new(consumer),
            _ticket: ticket,
        }))
    }

    pub(super) fn consumer(&self) -> Arc<BaseConsumer<Routes>> {
        Arc::clone(&self.consumer.lock())
    }

    /// Builds the consumer again, sized for the expansion its records were measured to take, once every source on it
    /// has settled: a commit covers everything each handed over. The old consumer closes before the new one runs, so
    /// the new one joins the group as the same static member, when its configuration names one, and reads on from
    /// what committed.
    pub(super) fn resize_if_settled(&self) -> Result<(), IoError> {
        let mut engine = self.engine.lock();
        let Some(expansion) = self.routes.resize_due() else {
            return Ok(());
        };
        if !self.routes.settled() {
            return Ok(());
        }
        let sizing = self.routes.sizing().expanding(expansion);
        let mut client_config = self.client_config.clone();
        set_sizing(&mut client_config, sizing);
        // Built before the old one closes, so a failure leaves the old one in place; it joins nothing until it runs.
        let mut consumer: BaseConsumer<Routes> = client_config.create_with_context(self.routes.clone())?;
        // Taken up once the old consumer's queues are released, so the old consumer's rebalances never forward to them.
        let queues = self.routes.open_queues(&mut consumer);
        let consumer = Arc::new(consumer);
        drop(engine.take());
        let mut old = std::mem::replace(&mut *self.consumer.lock(), Arc::clone(&consumer));
        // Closing waits for the commits in flight, and the group's revoke takes back every partition the old one
        // owned. A source holds the consumer only for one call to it.
        loop {
            match Arc::try_unwrap(old) {
                Ok(closing) => break drop(closing),
                Err(shared) => old = shared,
            }
            std::thread::sleep(CONSUMER_RELEASE_WAIT);
        }
        self.routes.resized(sizing);
        // With no thread to serve the consumer, every source on it says why on each poll.
        *engine = Some(
            Engine::start(&consumer, queues, &self.routes, &self.clients)
                .inspect_err(|e| self.routes.fail(KafkaError::ClientCreation(e.to_string())))?,
        );
        Ok(())
    }

    /// Takes `slot` off this client: its topics leave the subscription, and nothing more is routed to it.
    pub(super) fn detach(&self, slot: &Arc<Slot>) {
        self.routes.detach(slot);
    }
}

/// The client thread: polls the consumer for its events, and keeps the subscription to what its sources read.
fn run(consumer: &BaseConsumer<Routes>, routes: &Routes, stop: &AtomicBool, clients: &Weak<Clients>) {
    let mut cluster_known = false;
    let mut stalls_checked = Instant::now();
    let mut polling = crate::logs::Relog::default();
    while !stop.load(Ordering::Relaxed) {
        routes.resubscribe_if_due(consumer);
        routes.settle_if_due(consumer);
        if stalls_checked.elapsed() >= STALL_CHECK_EVERY {
            stalls_checked = Instant::now();
            routes.note_stalls();
        }
        // The cluster id comes with the first metadata the client receives, before the group can hand over a
        // partition, so asking before every poll refuses an overlap before a record arrives. Asked with no wait, so a
        // broker that never sends one costs nothing.
        if !cluster_known && let Some(cluster) = consumer.client().fetch_cluster_id(Duration::ZERO) {
            cluster_known = true;
            if let Some(clients) = clients.upgrade() {
                clients.note_cluster(routes, cluster);
            }
        }
        // A pass takes only what librdkafka already holds, and a batch's rows end it, so the loop comes back round. The
        // consumer's queue holds the client's events, and only records of a partition with nowhere else to go.
        let mut rows = 0;
        let (mut more, fatal) = loop {
            match consumer.poll(Duration::ZERO) {
                // Nothing held, or an event the client handled on the way: a rebalance, a commit's answer, an error.
                None => break (routes.events_held(), None),
                Some(Ok(msg)) => {
                    routes.discard(&msg);
                    rows += 1;
                    if rows >= crate::worker::deploy::TICK_MAX_ROWS {
                        break (true, None);
                    }
                }
                // The client instance is unusable: every source on it says so on its next poll.
                Some(Err(KafkaError::MessageConsumptionFatal(code))) => break (false, Some(code)),
                // Any other consumption error is transient (the client reconnects underneath), or says a partition
                // is caught up.
                Some(Err(KafkaError::MessageConsumption(_) | KafkaError::PartitionEOF(_))) => {}
                Some(Err(e)) => {
                    crate::retry_failed!(polling.fail_due(e.to_string()), name: "poll_failed", target: "sources", "a source could not read from Kafka; trying again", group = %routes.group());
                }
            }
        };
        if fatal.is_none() && rows < crate::worker::deploy::TICK_MAX_ROWS {
            let (took, remain) = routes.take_fetched(crate::worker::deploy::TICK_MAX_ROWS - rows);
            rows += took;
            more |= remain;
        }
        // A fetched record proves the brokers reachable.
        if rows > 0 {
            routes.clear_error();
            crate::recovered!(
                polling.clear(),
                name: "poll_recovered", target: "sources",
                "a source reads from Kafka again",
                group = %routes.group()
            );
        }
        if let Some(code) = fatal {
            routes.fail(KafkaError::MessageConsumptionFatal(code));
            std::thread::sleep(CLIENT_POLL);
        } else if !more {
            routes.0.wake.wait(CLIENT_POLL);
        }
    }
}

/// The client's queue handles of its own (`Routes::open_queues`).
struct Queues {
    /// Where a partition delivers its records when no source reads its topic.
    fetched: QueueHandle,
    /// The consumer's queue, asked only how much it holds.
    events: QueueHandle,
}

/// One of a source's queues, which each partition assigned it forwards its records to, always the same one
/// ([`Slot::queue_of`]). One fill at a time takes from a fill queue: its lock is held for the whole fill.
pub(super) struct FillQueue {
    queue: Mutex<Taking>,
}

/// What a fill holds while it takes from a fill queue.
struct Taking {
    /// `None` once the fill queue is closed: its client closes, or its source leaves the client.
    handle: Option<QueueHandle>,
    /// Records taken off the queue that a fill did not put in its batch: those past the batch's size, and the record
    /// naming an Avro schema the reader has yet to ask for, and the records behind it. The next fill takes them first.
    left: VecDeque<Fetched>,
    /// The Avro schemas this fill queue's fills have seen held, so each is read without the schemas' lock.
    known: crate::io::avro::Known,
}

impl FillQueue {
    /// A queue of the client `rk` that wakes `slot`'s fillers when it goes from empty to holding records.
    fn open(rk: *mut bindings::rd_kafka_t, slot: &Arc<Slot>) -> Option<FillQueue> {
        // SAFETY: `rk` is the live client. The handle is released before it (`Routes::close_queues`). The callback's
        // `slot` outlives the callback: `close` turns it off before the slot can go (`Slot::fill_queues`).
        unsafe {
            let queue = NonNull::new(bindings::rd_kafka_queue_new(rk)).map(QueueHandle)?;
            let slot = Arc::as_ptr(slot).cast_mut().cast::<c_void>();
            bindings::rd_kafka_queue_cb_event_enable(queue.0.as_ptr(), Some(wake_fillers), slot);
            Some(FillQueue {
                queue: Mutex::new(Taking {
                    handle: Some(queue),
                    left: VecDeque::new(),
                    known: crate::io::avro::Known::default(),
                }),
            })
        }
    }

    /// Waits out a fill in progress, then releases the queue and what fills left: no fill takes from it again, and its
    /// callback has returned and is not called again.
    fn close(&self) {
        let mut queue = self.queue.lock();
        queue.left.clear();
        if let Some(handle) = queue.handle.take() {
            // SAFETY: the handle is live until dropped below. librdkafka calls the callback under the queue's lock,
            // which turning it off takes, so no call is in progress once this returns.
            unsafe { bindings::rd_kafka_queue_cb_event_enable(handle.0.as_ptr(), None, std::ptr::null_mut()) };
        }
    }

    /// Waits out a fill in progress, then drops what fills left of `topic`'s `partition`.
    fn forget(&self, topic: &str, partition: i32) {
        self.queue
            .lock()
            .left
            .retain(|msg| !(msg.partition() == partition && msg.topic() == topic));
    }
}

impl Drop for FillQueue {
    fn drop(&mut self) {
        self.close();
    }
}

/// librdkafka's callback for a fill queue going from empty to holding records. Runs under that queue's lock, so it
/// takes no lock anyone holds across a call into librdkafka: it only wakes.
unsafe extern "C" fn wake_fillers(_: *mut bindings::rd_kafka_t, slot: *mut c_void) {
    // SAFETY: `slot` is the source whose fill queue calls this, live until the fill queue closes (`FillQueue::open`).
    let slot = unsafe { &*(slot as *const Slot) };
    slot.wake_fillers();
}

/// A queue of the client's own that wakes the client thread when it goes from empty to holding records.
fn new_queue(rk: *mut bindings::rd_kafka_t, wake: &Arc<Wake>) -> Option<QueueHandle> {
    // SAFETY: `rk` is the live client. The handle is released before it (`Routes::close_queues`). The callback's `wake`
    // is `RoutesInner::wake`, which the consumer's context holds, so it outlives the queue.
    unsafe {
        let queue = NonNull::new(bindings::rd_kafka_queue_new(rk)).map(QueueHandle)?;
        let wake = Arc::as_ptr(wake).cast_mut().cast::<c_void>();
        bindings::rd_kafka_queue_cb_event_enable(queue.0.as_ptr(), Some(wake_client), wake);
        Some(queue)
    }
}

/// A librdkafka queue handle, released when dropped.
struct QueueHandle(NonNull<bindings::rd_kafka_queue_t>);

// SAFETY: librdkafka's queue calls lock the queue themselves, so a handle may be used and released from any thread.
unsafe impl Send for QueueHandle {}

impl Drop for QueueHandle {
    fn drop(&mut self) {
        // SAFETY: each handle is released once, here, before its client is destroyed (`Engine`'s drop).
        unsafe { bindings::rd_kafka_queue_destroy(self.0.as_ptr()) }
    }
}

/// Wakes the client thread when one of its queues goes from empty to holding something.
#[derive(Default)]
pub(super) struct Wake {
    ready: Mutex<bool>,
    arrived: Condvar,
}

impl Wake {
    fn wake(&self) {
        *self.ready.lock() = true;
        self.arrived.notify_one();
    }

    /// Waits for a queue to hold something, up to `timeout`.
    pub(super) fn wait(&self, timeout: Duration) {
        let (mut ready, _) = self
            .arrived
            .wait_timeout_while(self.ready.lock(), timeout, |ready| !*ready);
        *ready = false;
    }
}

/// librdkafka's callback for the client's own queue going from empty to holding records.
unsafe extern "C" fn wake_client(_: *mut bindings::rd_kafka_t, wake: *mut c_void) {
    // SAFETY: `wake` is `RoutesInner::wake`, which the consumer's context holds, so it outlives the queue that calls
    // this (`Routes::open_queues`).
    unsafe { &*(wake as *const Wake) }.wake();
}

/// Takes what `queue` holds now, up to `taken.len()` records, without waiting.
///
/// # Safety
/// `queue` is live for the call.
unsafe fn consume(queue: &QueueHandle, taken: &mut [*mut bindings::rd_kafka_message_t]) -> Vec<Fetched> {
    // SAFETY: as the caller promises, and `taken` holds `taken.len()` pointers.
    let n = unsafe { bindings::rd_kafka_consume_batch_queue(queue.0.as_ptr(), 0, taken.as_mut_ptr(), taken.len()) };
    // A negative count is an error, which leaves nothing taken.
    let n = usize::try_from(n).unwrap_or(0);
    taken[..n]
        .iter()
        .filter_map(|&msg| NonNull::new(msg))
        .map(|msg| Fetched {
            msg,
            headers: OnceCell::new(),
        })
        .collect()
}

/// A record a batch call took off the client's queues, destroyed when dropped.
struct Fetched {
    msg: NonNull<bindings::rd_kafka_message_t>,
    headers: OnceCell<Option<FetchedHeaders>>,
}

impl Fetched {
    /// The error librdkafka put in this message's place, if any.
    fn error(&self) -> Option<bindings::rd_kafka_resp_err_t> {
        // SAFETY: `msg` is live until `drop`.
        let err = unsafe { self.msg.as_ref() }.err;
        (err != bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR).then_some(err)
    }

    fn raw(&self) -> &bindings::rd_kafka_message_t {
        // SAFETY: `msg` is live until `drop`.
        unsafe { self.msg.as_ref() }
    }
}

// SAFETY: librdkafka's messages may be read and destroyed from any thread; a fill queue's lock keeps one thread at a
// time on each.
unsafe impl Send for Fetched {}

impl Drop for Fetched {
    fn drop(&mut self) {
        // SAFETY: the batch call handed this message over, and it is destroyed once, here.
        unsafe { bindings::rd_kafka_message_destroy(self.msg.as_ptr()) }
    }
}

/// A slice librdkafka owns, or none for a null pointer.
///
/// # Safety
/// `ptr` is null or points at `len` bytes that live as long as `'a`.
unsafe fn borrowed<'a>(ptr: *const c_void, len: usize) -> Option<&'a [u8]> {
    // SAFETY: as the caller promises.
    (!ptr.is_null()).then(|| unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) })
}

impl Message for Fetched {
    type Headers = FetchedHeaders;

    fn key(&self) -> Option<&[u8]> {
        let m = self.raw();
        // SAFETY: the key lives as long as the message.
        unsafe { borrowed(m.key, m.key_len) }
    }

    fn payload(&self) -> Option<&[u8]> {
        let m = self.raw();
        // SAFETY: the payload lives as long as the message.
        unsafe { borrowed(m.payload, m.len) }
    }

    unsafe fn payload_mut(&mut self) -> Option<&mut [u8]> {
        let m = self.raw();
        // SAFETY: the payload lives as long as the message, and the caller takes librdkafka's risk (`Message`).
        (!m.payload.is_null()).then(|| unsafe { std::slice::from_raw_parts_mut(m.payload.cast::<u8>(), m.len) })
    }

    fn topic(&self) -> &str {
        // SAFETY: a fetched message names its topic, whose name lives as long as the message.
        let name = unsafe { CStr::from_ptr(bindings::rd_kafka_topic_name(self.raw().rkt)) };
        name.to_str().unwrap_or_default()
    }

    fn partition(&self) -> i32 {
        self.raw().partition
    }

    fn offset(&self) -> i64 {
        self.raw().offset
    }

    fn timestamp(&self) -> rdkafka::Timestamp {
        use bindings::rd_kafka_timestamp_type_t as Kind;
        let mut kind = Kind::RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;
        // SAFETY: `msg` is live until `drop`.
        let millis = unsafe { bindings::rd_kafka_message_timestamp(self.msg.as_ptr(), &mut kind) };
        match kind {
            Kind::RD_KAFKA_TIMESTAMP_CREATE_TIME => rdkafka::Timestamp::CreateTime(millis),
            Kind::RD_KAFKA_TIMESTAMP_LOG_APPEND_TIME => rdkafka::Timestamp::LogAppendTime(millis),
            Kind::RD_KAFKA_TIMESTAMP_NOT_AVAILABLE => rdkafka::Timestamp::NotAvailable,
        }
    }

    fn headers(&self) -> Option<&FetchedHeaders> {
        self.headers
            .get_or_init(|| {
                let mut headers = std::ptr::null_mut();
                // SAFETY: `msg` is live until `drop`; the headers it answers live as long as it does.
                let err = unsafe { bindings::rd_kafka_message_headers(self.msg.as_ptr(), &mut headers) };
                (err == bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR)
                    .then(|| NonNull::new(headers).map(FetchedHeaders))
                    .flatten()
            })
            .as_ref()
    }
}

/// A fetched message's headers, owned by the message.
struct FetchedHeaders(NonNull<bindings::rd_kafka_headers_t>);

impl Headers for FetchedHeaders {
    fn count(&self) -> usize {
        // SAFETY: the headers live as long as their message.
        unsafe { bindings::rd_kafka_header_cnt(self.0.as_ptr()) }
    }

    fn try_get(&self, idx: usize) -> Option<Header<'_, &[u8]>> {
        let (mut name, mut value, mut len) = (std::ptr::null(), std::ptr::null(), 0);
        // SAFETY: the headers live as long as their message; the call fills the three pointers on success.
        let err = unsafe { bindings::rd_kafka_header_get_all(self.0.as_ptr(), idx, &mut name, &mut value, &mut len) };
        if err != bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
            return None;
        }
        // SAFETY: on success `name` is a NUL-terminated string and `value` null or `len` bytes, both owned by the
        // headers.
        let (key, value) = unsafe { (CStr::from_ptr(name), borrowed(value, len)) };
        Some(Header {
            key: key.to_str().unwrap_or_default(),
            value,
        })
    }
}

/// What a record taken off librdkafka holds, as `RoutesInner::taken` counts it: its payload and key, the slack of the
/// buffer they were decompressed into ([`DECOMPRESS_SLACK_QUARTERS`]), and librdkafka's record for it
/// ([`FETCHED_RECORD_BYTES`]).
fn taken_bytes(msg: &impl Message) -> u64 {
    let held = msg.payload().map_or(0, <[u8]>::len) + msg.key().map_or(0, <[u8]>::len);
    (held * DECOMPRESS_SLACK_QUARTERS / 4 + FETCHED_RECORD_BYTES) as u64
}

/// One source on a client: its topics, where it places a fresh partition, its fill queues, and what it read and has not
/// committed.
pub(super) struct Slot {
    /// The topics it names outright.
    pub(super) topics: Vec<Arc<str>>,
    /// The topics it names by pattern (`topic_pattern`). Each topic of the cluster one matches joins
    /// `SlotState::matched` once the client lists it.
    patterns: Vec<Regex>,
    /// Whether the client has listed the cluster's topics since it attached.
    listed: AtomicBool,
    /// Where it reads from (`resolve_starts`).
    pub(super) start: StartPosition,
    /// The deployed commit's committer time, in unix seconds: what orders one `start` after another.
    pub(super) at: i64,
    /// Where each partition ends, before the record there. `None` never ends.
    stop: Option<StopPosition>,
    /// The writers' schemas its payloads name, where they are Avro.
    writers: Option<Arc<crate::io::avro::Writers>>,
    /// The order it attached in (`Clients::attached`).
    seq: u64,
    /// How many fill queues it opens on a consumer.
    count: usize,
    /// Its fill queues on the consumer that assigned it partitions, none before. Replaced whole, so a fill takes from
    /// what it read without holding the list. Declared before what a fill queue's callback touches, so a slot that goes
    /// with its fill queues open closes them first.
    fill_queues: Mutex<Arc<Vec<Arc<FillQueue>>>>,
    /// How many times it was sent back to what it committed ([`Slot::read_again`]). A fill begun before the last takes
    /// from no further fill queue.
    sent_back: AtomicUsize,
    /// Where the next fill starts among `fill_queues`, so fills spread over them.
    next_fill: AtomicUsize,
    /// Wakes the threads that fill this source, once the runtime names them ([`crate::io::Fill::wake_with`]).
    fillers: OnceLock<Box<dyn Fn() + Send + Sync>>,
    /// What its batches read and have not committed. A fill records each partition's under its fill queue's lock, so a
    /// partition's batches are recorded in offset order.
    pub(super) offsets: Mutex<super::Offsets>,
    pub(super) state: Mutex<SlotState>,
    /// Woken when a fill queue goes from empty to holding records, a rebalance touches this source, or the client
    /// fails.
    pub(super) arrived: Wake,
    /// The span its source attached in, which names the source to the client it shares (`Routes::name_sources`).
    about: tracing::Span,
}

/// What a source, its fills and the client thread share, under the slot's lock.
pub(super) struct SlotState {
    /// Paused by `block`, until `release`.
    pub(super) blocked: bool,
    /// Paused by `keep_membership`, until the next `poll_batch`.
    pub(super) keeping: bool,
    /// Whether fills copy each record's headers.
    pub(super) keep_headers: bool,
    /// Every partition of this source's topics the group has assigned to this client.
    pub(super) owned: HashSet<(String, i32)>,
    /// Partitions at their stop. A partition leaves when the group takes it away or hands it over again.
    pub(super) exhausted: HashSet<(String, i32)>,
    /// A fill found partitions at their stop, which its reader pauses (`KafkaSource::serve`).
    pub(super) resync: bool,
    /// Partitions assigned but not yet placed at `start`. A record from one is dropped: it is not where the
    /// partition starts.
    pub(super) unplaced: HashSet<(String, i32)>,
    /// The Avro schemas fills found records naming that the registry has not been asked for, for its reader to ask.
    pub(super) asks: Vec<crate::io::avro::SchemaId>,
    /// Its client's resize is due: it fetches nothing and fills nothing until the consumer is built again.
    pub(super) settling: bool,
    /// Settling, and a commit covers everything its batches read.
    pub(super) settled: bool,
    /// The tag each placed partition's commits carry (`resolve_starts`).
    pub(super) tags: HashMap<(String, i32), String>,
    /// Each commit's answer, oldest first, until `KafkaSource::commit` takes them.
    pub(super) commit_results: Vec<Result<(), KafkaError>>,
    /// The sampler's last measurement of this source, not yet taken.
    pub(super) lag: Vec<PartitionLag>,
    /// Set once the client is unusable.
    pub(super) fatal: Option<KafkaError>,
    /// Why this source reads nothing, when another source reads one of its topics in its group.
    pub(super) refused: Option<String>,
    /// When the reader last served its source or kept its membership.
    seen: Instant,
    /// Its topics are out of the subscription because its reader stopped reading.
    stalled: bool,
    /// The topics of the cluster its patterns matched, in the order they were found.
    matched: Vec<Arc<str>>,
    /// Topics its patterns match that another source reads, each warned of once while it stays skipped.
    skipped: HashSet<Arc<str>>,
}

impl Slot {
    fn new(config: &KafkaSourceConfig, seq: u64, fill_queues: usize) -> Slot {
        Slot {
            topics: config
                .topics
                .iter()
                .filter(|t| topic_pattern(t).is_none())
                .map(|t| Arc::from(t.as_str()))
                .collect(),
            patterns: config.topics.iter().filter_map(|t| topic_pattern(t)?.ok()).collect(),
            listed: AtomicBool::new(false),
            start: config.start,
            at: config.deployed_at,
            stop: config.stop,
            writers: config.avro.as_ref().map(|a| Arc::clone(&a.writers)),
            seq,
            count: fill_queues.max(1),
            fill_queues: Mutex::new(Arc::new(Vec::new())),
            sent_back: AtomicUsize::new(0),
            next_fill: AtomicUsize::new(0),
            fillers: OnceLock::new(),
            about: tracing::Span::current(),
            offsets: Mutex::new(super::Offsets::default()),
            state: Mutex::new(SlotState {
                blocked: false,
                keeping: false,
                keep_headers: false,
                owned: HashSet::new(),
                exhausted: HashSet::new(),
                resync: false,
                unplaced: HashSet::new(),
                asks: Vec::new(),
                settling: false,
                settled: false,
                tags: HashMap::new(),
                commit_results: Vec::new(),
                lag: Vec::new(),
                fatal: None,
                refused: None,
                seen: Instant::now(),
                stalled: false,
                matched: Vec::new(),
                skipped: HashSet::new(),
            }),
            arrived: Wake::default(),
        }
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, SlotState> {
        self.state.lock()
    }

    /// How it places a partition the group hands it.
    pub(super) fn placing(&self) -> Placing {
        Placing {
            start: self.start,
            at: self.at,
        }
    }

    /// Every topic it reads: those it names, and those its patterns matched.
    fn names(&self) -> Vec<Arc<str>> {
        let state = self.lock();
        self.topics.iter().chain(&state.matched).cloned().collect()
    }

    /// Whether one of its patterns matches `topic`.
    fn matches(&self, topic: &str) -> bool {
        self.patterns.iter().any(|p| p.is_match(topic))
    }

    /// Pauses every partition this source owns that it should not be fetching, and resumes the rest: all of them
    /// while it is blocked, keeping its membership, settling or refused; otherwise those at their stop or waiting to be
    /// placed.
    pub(super) fn sync(&self, consumer: &BaseConsumer<Routes>, state: &SlotState) -> Result<(), IoError> {
        let hold_all = state.blocked || state.keeping || state.settling || state.refused.is_some();
        let (mut paused, mut running) = (TopicPartitionList::new(), TopicPartitionList::new());
        for key in &state.owned {
            if hold_all || state.exhausted.contains(key) || state.unplaced.contains(key) {
                paused.add_partition(&key.0, key.1);
            } else {
                running.add_partition(&key.0, key.1);
            }
        }
        if paused.count() > 0 {
            consumer.pause(&paused)?;
        }
        if running.count() > 0 {
            consumer.resume(&running)?;
        }
        Ok(())
    }

    /// Wakes whatever waits for its records: its reader's poll, and the threads that fill it.
    pub(super) fn wake_fillers(&self) {
        self.arrived.wake();
        if let Some(wake) = self.fillers.get() {
            wake();
        }
    }

    /// Its fill queues as they stand.
    fn fill_queues(&self) -> Arc<Vec<Arc<FillQueue>>> {
        Arc::clone(&self.fill_queues.lock())
    }

    /// Its fill queues on the client `rk`, opened if it has none. None if librdkafka could open no queue.
    fn open_fill_queues(self: &Arc<Self>, rk: *mut bindings::rd_kafka_t) -> Arc<Vec<Arc<FillQueue>>> {
        let mut fill_queues = self.fill_queues.lock();
        if fill_queues.is_empty() {
            *fill_queues = Arc::new(
                (0..self.count)
                    .filter_map(|_| FillQueue::open(rk, self).map(Arc::new))
                    .collect(),
            );
        }
        Arc::clone(&fill_queues)
    }

    /// Closes every fill queue it has, once any fill of them is done.
    fn close_fill_queues(&self) {
        let gone = std::mem::take(&mut *self.fill_queues.lock());
        gone.iter().for_each(|s| s.close());
    }

    /// The fill queue `topic`'s `partition` forwards to among `fill_queues`: always the same one, so one fill at a time
    /// takes from a partition.
    fn queue_of(fill_queues: usize, topic: &str, partition: i32) -> usize {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
        // A topic's partitions take the queues in turn, starting at one its name picks, so no queue holds more than one
        // partition more than another.
        let first = BuildHasherDefault::<DefaultHasher>::default().hash_one(topic) % fill_queues as u64;
        // The remainder is below `fill_queues`, a `usize`.
        ((first + u64::from(partition.unsigned_abs())) % fill_queues as u64) as usize
    }

    /// Drops what its fill queues left of `topic`'s `partition`, and forgets what its batches read there: nothing read
    /// before now commits. Waits out a fill of the partition in progress, so what that fill read is forgotten too.
    fn forget(&self, topic: &str, partition: i32) {
        let fill_queues = self.fill_queues();
        if !fill_queues.is_empty() {
            fill_queues[Slot::queue_of(fill_queues.len(), topic, partition)].forget(topic, partition);
        }
        self.offsets
            .lock()
            .lose(&TopicPartition::new(Arc::from(topic), partition));
    }

    /// Sends every partition it owns back to where it last committed: what its batches read and what its fill queues
    /// left is forgotten, and each partition waits to be placed again (`KafkaSource::place_held`).
    pub(super) fn read_again(&self, consumer: &BaseConsumer<Routes>) -> Result<(), IoError> {
        let owned = {
            let mut state = self.lock();
            state.unplaced = state.owned.clone();
            state.exhausted.clear();
            self.sent_back.fetch_add(1, Ordering::Release);
            // Paused before anything is forgotten, so a fill that starts between the two finds nothing old to take.
            self.sync(consumer, &state)?;
            state.owned.clone()
        };
        for (topic, partition) in owned {
            self.forget(&topic, partition);
        }
        Ok(())
    }

    /// How many records its fill queues' fills left for the next.
    pub(super) fn left(&self) -> usize {
        self.fill_queues().iter().map(|s| s.queue.lock().left.len()).sum()
    }

    /// What a fill reads of its state, or `None` while it fills nothing: blocked, keeping its membership, settling,
    /// refused, or on a client that failed.
    fn view(&self) -> Option<View> {
        let state = self.lock();
        if state.blocked || state.keeping || state.settling || state.refused.is_some() || state.fatal.is_some() {
            return None;
        }
        Some(View {
            sent_back: self.sent_back.load(Ordering::Acquire),
            // Each fill counts references to its own copy: fills sharing one would contend on its count on every record.
            names: self
                .topics
                .iter()
                .chain(&state.matched)
                .map(|t| Arc::from(&**t))
                .collect(),
            keep_headers: state.keep_headers,
            unplaced: state.unplaced.clone(),
            exhausted: state.exhausted.clone(),
        })
    }

    /// The reader served its source or kept its membership. Answers whether that brings a stalled source back.
    pub(super) fn touch(&self) -> bool {
        let mut state = self.lock();
        state.seen = Instant::now();
        std::mem::take(&mut state.stalled)
    }
}

/// What one fill reads of its source's state, taken once under the slot's lock.
struct View {
    /// The slot's count when the fill began.
    sent_back: usize,
    /// Its topics, to name each record's by.
    names: Vec<Arc<str>>,
    keep_headers: bool,
    unplaced: HashSet<(String, i32)>,
    exhausted: HashSet<(String, i32)>,
}

impl View {
    /// This source's name for `topic`, interned: a reference count, not an allocation.
    fn name(&self, topic: &str) -> Arc<str> {
        self.names
            .iter()
            .find(|t| t.as_ref() == topic)
            .cloned()
            .unwrap_or_else(|| Arc::from(topic))
    }
}

/// What one fill has put in its batch, across the fill queues it took from.
struct Batch {
    records: crate::io::RecordChunkBuilder,
    /// The headers of the record being pushed, as one variant object.
    headers: Vec<u8>,
    rows: usize,
    bytes: usize,
    /// Records remain past the batch's size.
    more: bool,
    /// A record names an Avro schema the source's reader has yet to ask for.
    ask: Option<crate::io::avro::SchemaId>,
    /// Partitions this fill found at their stop.
    exhausted: Vec<(String, i32)>,
    /// What it took off librdkafka, as `RoutesInner::taken` counts it.
    taken: u64,
}

/// Puts what `queue` holds into `out`, what the fill left there first, and answers the last offset this fill read of
/// each partition. Stops once `out` is full, or at a record naming an Avro schema the reader has yet to ask for.
fn fill_from(
    queue: &mut Taking,
    slot: &Slot,
    view: &View,
    out: &mut Batch,
    max_rows: usize,
    max_bytes: usize,
) -> Vec<(TopicPartition, i64)> {
    let Taking { handle, left, known } = queue;
    let Some(handle) = handle.as_ref() else {
        return Vec::new();
    };
    let mut read: Vec<(TopicPartition, i64)> = Vec::new();
    let mut last: Option<Arc<str>> = None;
    let mut taken = [std::ptr::null_mut(); FETCH_BATCH];
    loop {
        if left.is_empty() {
            let want = FETCH_BATCH.min(max_rows.saturating_sub(out.rows));
            if want == 0 {
                return read;
            }
            // SAFETY: the queue is live while its fill queue's lock is held.
            let fetched = unsafe { consume(handle, &mut taken[..want]) };
            if fetched.is_empty() {
                return read;
            }
            out.taken += fetched.iter().map(taken_bytes).sum::<u64>();
            left.extend(fetched);
        }
        while let Some(msg) = left.front() {
            // An error librdkafka returns in place of a record is transient (the client reconnects underneath), or says
            // a partition is caught up.
            if msg.error().is_some() {
                left.pop_front();
                continue;
            }
            let payload = msg.payload().unwrap_or(&[]);
            let headers = headers_of(msg, view.keep_headers, &mut out.headers);
            // Headers kept are copied into the batch, so they count toward its bytes as the payload does.
            let size = payload.len() + out.headers.len();
            // The first always goes in, however large, as a fresh batch would; the rest only while they fit.
            if out.rows >= max_rows || out.rows > 0 && out.bytes + size > max_bytes {
                out.more = true;
                return read;
            }
            let (topic, partition) = (msg.topic(), msg.partition());
            let key = || (topic.to_string(), partition);
            // Asked of every record, and the key is a fresh string: skipped while no partition is in any. The reader
            // may have placed a partition since the view was read, and what it fetches since is read: so the source's
            // own state, not the view, decides that a record goes unread.
            if !view.unplaced.is_empty() && view.unplaced.contains(&key()) && slot.lock().unplaced.contains(&key())
                || !view.exhausted.is_empty() && view.exhausted.contains(&key())
                || !out.exhausted.is_empty() && out.exhausted.contains(&key())
            {
                left.pop_front();
                continue;
            }
            let timestamp = msg.timestamp().to_millis();
            // A time stop ends a partition at its first record stamped at or after it, the record Kafka's
            // offsets-for-times would name; a record with no timestamp does not end it.
            if matches!((slot.stop, timestamp), (Some(StopPosition::Timestamp(s)), Some(t)) if t >= s) {
                out.exhausted.push(key());
                left.pop_front();
                continue;
            }
            if let Some(writers) = &slot.writers
                && let Some(id) = known.unasked(writers, payload)
            {
                out.ask = Some(id);
                return read;
            }
            // Most records name the topic the one before did.
            let name = match &last {
                Some(name) if name.as_ref() == topic => Arc::clone(name),
                _ => view.name(topic),
            };
            last = Some(Arc::clone(&name));
            let time = timestamp.and_then(|millis| millis.checked_mul(1000));
            out.records.push(
                &[payload],
                &[
                    Meta::Str(name.as_bytes()),
                    Meta::I64(i64::from(partition)),
                    Meta::I64(msg.offset()),
                    time.map_or(Meta::Null, Meta::Time),
                    headers.map_or(Meta::Null, |repaired| Meta::Variant(&out.headers, repaired)),
                ],
            );
            out.rows += 1;
            out.bytes += size;
            match read
                .iter_mut()
                .find(|(tp, _)| tp.partition == partition && tp.topic == name)
            {
                Some((_, last)) => *last = msg.offset(),
                None => read.push((TopicPartition::new(name, partition), msg.offset())),
            }
            left.pop_front();
        }
    }
}

/// A source's batches, filled by transform threads.
pub(super) struct Filler {
    pub(super) routes: Routes,
    /// Weak, so a lane that outlives its source holds nothing of it.
    pub(super) slot: Weak<Slot>,
}

impl crate::io::Fill for Filler {
    fn fill(&self, batch: BatchId, max_rows: usize, max_bytes: usize) -> Filled {
        (self.slot.upgrade()).map_or_else(Filled::default, |slot| {
            self.routes.fill(&slot, batch, max_rows, max_bytes)
        })
    }

    fn wake_with(&self, wake: Box<dyn Fn() + Send + Sync>) {
        if let Some(slot) = self.slot.upgrade() {
            let _ = slot.fillers.set(wake);
        }
    }
}

/// The client's context: routes what librdkafka reports back to the sources it concerns. Every callback here runs
/// from `poll`, on the client thread, or from the consumer's close.
#[derive(Clone, Default)]
pub(super) struct Routes(Arc<RoutesInner>);

#[derive(Default)]
struct RoutesInner {
    group: String,
    brokers: String,
    /// Every source attached, refused or stalled included.
    slots: Mutex<Vec<Arc<Slot>>>,
    /// The source reading each topic. A refused source has none.
    by_topic: Mutex<HashMap<String, Arc<Slot>>>,
    /// Since when the subscription has waited to be sent.
    changed: Mutex<Option<Instant>>,
    /// The client's most recent global error, until a fetch or an assignment proves it reachable (E4).
    last_error: Mutex<Option<String>>,
    /// Signing in refused: librdkafka asks again every few seconds.
    sign_in: Mutex<crate::logs::Relog>,
    /// Listing the cluster's topics failing.
    listing: Mutex<crate::logs::Relog>,
    /// Subscribing failing.
    subscribing: Mutex<crate::logs::Relog>,
    /// The cluster the client is connected to, once it knows.
    cluster: OnceLock<String>,
    /// The client's own queue handles, from its start until its thread has stopped.
    queues: Mutex<Option<Queues>>,
    wake: Arc<Wake>,
    /// Every record the client thread took off librdkafka, counted at its payload and key, the slack of the buffer they
    /// were decompressed into ([`DECOMPRESS_SLACK_QUARTERS`]) and librdkafka's record for it, [`FETCHED_RECORD_BYTES`].
    taken: AtomicU64,
    /// What the consumer was built with: the brokers it names and the expansion its memory is sized for.
    sizing: Mutex<ClientSizing>,
    /// The expansion its records were measured to take, when that is more than `sizing`'s, for the consumer to be
    /// built again at; 0 until then.
    resize: AtomicUsize,
    /// Its sources are settling for a resize (`SlotState::settling`). A source attaches under this field's lock, so
    /// a source attaching as a resize begins or ends settles with the others.
    settling: Mutex<bool>,
    /// What `stats` last weighed.
    expansion: Mutex<Expansion>,
    /// Set as the client starts: the span its threads and librdkafka's callbacks log in, which names every source
    /// attached.
    about: OnceLock<tracing::Span>,
}

/// What the client received and took when `Routes::stats` last weighed them, whether they took more memory per byte
/// received than [`FETCH_EXPANSION`], and whether the client fetched from more brokers than it names.
#[derive(Default)]
struct Expansion {
    received: u64,
    taken: u64,
    over: crate::logs::Relog,
    unnamed: crate::logs::Relog,
}

/// The least received between two weighings: under it, a few records' framing would outweigh what they hold.
const EXPANSION_SAMPLE_BYTES: u64 = 16 << 20;

impl Routes {
    /// Gives the client a queue of its own for the records of partitions no source reads, and has that queue and the
    /// consumer's queue wake the client thread. The client reads them once `Engine::start` takes them up. Without
    /// them, records stay on the consumer's queue, which the client thread polls too.
    fn open_queues(&self, consumer: &mut BaseConsumer<Routes>) -> Option<Queues> {
        let wake = Arc::clone(&self.0.wake);
        consumer.set_nonempty_callback(move || wake.wake());
        let rk = consumer.client().native_ptr();
        // SAFETY: `rk` is the live client. The handle is released before it (`close_queues`).
        let events = unsafe { NonNull::new(bindings::rd_kafka_queue_get_consumer(rk)).map(QueueHandle) };
        new_queue(rk, &self.0.wake)
            .zip(events)
            .map(|(fetched, events)| Queues { fetched, events })
    }

    /// Releases the client's queues and every source's fill queues, once any fill in progress is done.
    fn close_queues(&self) {
        drop(self.0.queues.lock().take());
        for slot in self.slots() {
            slot.close_fill_queues();
        }
    }

    /// Forwards each of `tpl`'s partitions to its fill queue of the source reading its topic, and the rest to the
    /// client's queue for records no source reads. Forwarded before the assignment, so nothing fetched reaches the
    /// consumer's queue.
    fn forward(&self, rk: *mut bindings::rd_kafka_t, tpl: &TopicPartitionList) {
        let queues = self.0.queues.lock();
        let Some(queues) = queues.as_ref() else {
            return;
        };
        for e in tpl.elements() {
            let Ok(topic) = CString::new(e.topic()) else {
                continue;
            };
            let fill_queues = self.slot_for(e.topic()).map(|slot| slot.open_fill_queues(rk));
            let fill_queue = fill_queues
                .as_ref()
                .filter(|fill_queues| !fill_queues.is_empty())
                .map(|fill_queues| {
                    Arc::clone(&fill_queues[Slot::queue_of(fill_queues.len(), e.topic(), e.partition())])
                });
            let to = fill_queue.as_ref().map(|s| s.queue.lock());
            let to = match to.as_ref().and_then(|q| q.handle.as_ref()) {
                Some(handle) => handle.0.as_ptr(),
                None => queues.fetched.0.as_ptr(),
            };
            // SAFETY: `rk` is the live client and `to` a live queue of it, held under its fill queue's lock or the
            // queues' lock. The partition's handle is released once forwarded: the forward holds a reference of its
            // own.
            unsafe {
                if let Some(partition) = NonNull::new(bindings::rd_kafka_queue_get_partition(
                    rk,
                    topic.as_ptr(),
                    e.partition(),
                )) {
                    bindings::rd_kafka_queue_forward(partition.as_ptr(), to);
                    bindings::rd_kafka_queue_destroy(partition.as_ptr());
                }
            }
        }
    }

    /// Whether the consumer's queue still holds events: a poll answers one at a time.
    fn events_held(&self) -> bool {
        let queues = self.0.queues.lock();
        // SAFETY: the handle is live while its lock is held.
        queues
            .as_ref()
            .is_some_and(|q| unsafe { bindings::rd_kafka_queue_length(q.events.0.as_ptr()) } > 0)
    }

    /// Counts a record of a partition no source reads, and lets it go.
    fn discard(&self, msg: &impl Message) {
        self.0.taken.fetch_add(taken_bytes(msg), Ordering::Relaxed);
    }

    /// Takes the records of partitions no source reads off the client's queue a batch at a time, until it is empty or
    /// `rows` have been taken. Answers how many it took, and whether records may remain.
    fn take_fetched(&self, rows: usize) -> (usize, bool) {
        let queues = self.0.queues.lock();
        let Some(queues) = queues.as_ref() else {
            return (0, false);
        };
        let mut taken = [std::ptr::null_mut(); FETCH_BATCH];
        let mut took = 0;
        loop {
            let want = FETCH_BATCH.min(rows - took);
            // SAFETY: the queue is live while its lock is held.
            let fetched = unsafe { consume(&queues.fetched, &mut taken[..want]) };
            fetched.iter().for_each(|msg| self.discard(msg));
            took += fetched.len();
            if took >= rows {
                return (took, true);
            }
            if fetched.len() < want {
                return (took, false);
            }
        }
    }

    /// Fills batch `batch` of `slot` with up to `max_rows` records, and up to `max_bytes` past the first, from the fill
    /// queues no other fill holds, recording what each partition read under its fill queue's lock. A record from a
    /// partition not yet placed, or at or past its stop, is dropped; one past its stop marks the partition at its stop.
    /// A record naming an Avro schema the reader has yet to ask for ends its fill queue's part of the fill, and it and
    /// what is behind it wait in the fill queue for the reader to ask.
    pub(super) fn fill(&self, slot: &Slot, batch: BatchId, max_rows: usize, max_bytes: usize) -> Filled {
        let Some(view) = slot.view() else {
            return Filled::default();
        };
        let mut out = Batch {
            records: crate::io::RecordChunkBuilder::new(super::FIELDS, 0),
            headers: Vec::new(),
            rows: 0,
            bytes: 0,
            more: false,
            ask: None,
            exhausted: Vec::new(),
            taken: 0,
        };
        let fill_queues = slot.fill_queues();
        let start = slot.next_fill.fetch_add(1, Ordering::Relaxed);
        for i in 0..fill_queues.len() {
            if out.rows >= max_rows || out.ask.is_some() {
                break;
            }
            let Some(mut queue) = fill_queues[(start + i) % fill_queues.len()].queue.try_lock() else {
                continue;
            };
            // Read under the fill queue's lock, which `Slot::read_again` takes after it counts.
            if slot.sent_back.load(Ordering::Acquire) != view.sent_back {
                break;
            }
            let read = fill_from(&mut queue, slot, &view, &mut out, max_rows, max_bytes);
            // Recorded before the fill queue is let go, so a revoke that waits for it forgets what this fill read.
            if !read.is_empty() {
                slot.offsets.lock().hold(batch, &read);
            }
        }
        if out.taken > 0 {
            self.0.taken.fetch_add(out.taken, Ordering::Relaxed);
            // A fetched record proves this broker reachable. The other proof, a completed assignment, clears from
            // `Routes::post_rebalance`.
            self.clear_error();
        }
        let mut serve = false;
        if !out.exhausted.is_empty() || out.ask.is_some() {
            let mut state = slot.lock();
            for (topic, partition) in out.exhausted {
                if state.exhausted.insert((topic.clone(), partition)) {
                    tracing::info!(name: "partition_at_stop", target: "sources", group = %self.group(), topic, partition, "a partition reached the stop time set for the source, so it is no longer fetched");
                    state.resync = true;
                    serve = true;
                }
            }
            if let Some(id) = out.ask
                && !state.asks.contains(&id)
            {
                state.asks.push(id);
                serve = true;
            }
        }
        // A fill queue may hold more than this batch took: another thread fills the next. A fill queue wakes its fillers
        // only as it stops being empty, so a batch that filled up wakes them itself.
        if out.more || out.rows >= max_rows {
            slot.wake_fillers();
        }
        Filled {
            records: out.records.finish(),
            serve,
        }
    }

    fn slots(&self) -> Vec<Arc<Slot>> {
        self.0.slots.lock().clone()
    }

    fn slot_for(&self, topic: &str) -> Option<Arc<Slot>> {
        self.0.by_topic.lock().get(topic).cloned()
    }

    /// Marks the subscription to be sent once changes settle.
    pub(super) fn changed(&self) {
        *self.0.changed.lock() = Some(Instant::now());
    }

    /// The expansion the consumer is to be built again at, once its records were measured to take more than it is
    /// sized for.
    pub(super) fn resize_due(&self) -> Option<usize> {
        match self.0.resize.load(Ordering::Relaxed) {
            0 => None,
            expansion => Some(expansion),
        }
    }

    fn sizing(&self) -> ClientSizing {
        *self.0.sizing.lock()
    }

    /// Once a resize is due, every source stops fetching and hands nothing more over, so what it handed over can
    /// commit before the consumer closes.
    fn settle_if_due(&self, consumer: &BaseConsumer<Routes>) {
        let mut settling = self.0.settling.lock();
        if self.resize_due().is_none() || std::mem::replace(&mut *settling, true) {
            return;
        }
        for slot in self.slots() {
            let mut state = slot.lock();
            state.settling = true;
            if let Err(e) = slot.sync(consumer, &state) {
                tracing::warn!(name: "pause", target: "sources", error = %e, "a source could not pause for its client's resize");
            }
            drop(state);
            slot.arrived.wake();
        }
    }

    /// Whether every source on the client has settled for its resize. A refused source holds nothing to commit; a
    /// stalled source's partitions were revoked when its topics left the subscription.
    fn settled(&self) -> bool {
        self.slots().iter().all(|slot| {
            let state = slot.lock();
            state.settled || state.refused.is_some() || state.stalled
        })
    }

    /// The consumer closed and is built again at `sizing`: its sources read again.
    fn resized(&self, sizing: ClientSizing) {
        *self.0.sizing.lock() = sizing;
        self.0.resize.store(0, Ordering::Relaxed);
        let mut settling = self.0.settling.lock();
        *settling = false;
        for slot in self.slots() {
            let mut state = slot.lock();
            (state.settling, state.settled) = (false, false);
        }
        self.changed();
    }

    /// The consumer group this client is in, for its lines.
    pub(super) fn group(&self) -> &str {
        &self.0.group
    }

    /// What `KafkaSource::connection_error` reads of the client.
    pub(super) fn last_error(&self) -> Option<String> {
        self.0.last_error.lock().clone()
    }

    /// Recovery. Called on a fetched record and a completed assignment: either proves the brokers reachable.
    fn clear_error(&self) {
        *self.0.last_error.lock() = None;
    }

    fn attach(&self, slot: &Arc<Slot>) {
        {
            let settling = self.0.settling.lock();
            slot.lock().settling = *settling;
            self.0.slots.lock().push(Arc::clone(slot));
        }
        self.name_sources();
        let taken = {
            let mut by_topic = self.0.by_topic.lock();
            match slot.topics.iter().find(|t| by_topic.contains_key(t.as_ref())) {
                Some(topic) => Some(topic.clone()),
                None => {
                    for topic in &slot.topics {
                        by_topic.insert(topic.to_string(), Arc::clone(slot));
                    }
                    None
                }
            }
        };
        match taken {
            Some(topic) => self.refuse(
                slot,
                format!(
                    "topic {topic:?} is already read in consumer group {:?} by another source on this worker, so the \
                     group would split its partitions between them and each would see part of it. Read it from one \
                     source, or give one of them its own group",
                    self.0.group
                ),
            ),
            None => self.changed(),
        }
    }

    /// Names every source attached on the client's lines, as a source attaches or goes.
    fn name_sources(&self) {
        if let Some(about) = self.0.about.get() {
            crate::logs::gather(about, "source", self.0.slots.lock().iter().map(|s| &s.about));
        }
    }

    fn detach(&self, slot: &Arc<Slot>) {
        self.0.slots.lock().retain(|s| !Arc::ptr_eq(s, slot));
        self.name_sources();
        self.0.by_topic.lock().retain(|_, s| !Arc::ptr_eq(s, slot));
        slot.close_fill_queues();
        self.changed();
    }

    /// Takes `slot`'s topics out of this client and says why on every call its source makes.
    fn refuse(&self, slot: &Arc<Slot>, why: String) {
        slot.close_fill_queues();
        {
            let mut state = slot.lock();
            if state.refused.is_some() {
                return;
            }
            tracing::warn!(name: "source_refused", target: "sources", topics = ?slot.topics, why = %why, "a Kafka source reads nothing");
            state.refused = Some(why);
            // The group's revoke finds no route to this source once it is refused, so it gives its partitions up here:
            // nothing it read commits.
            state.owned.clear();
            state.exhausted.clear();
            state.unplaced.clear();
            state.tags.clear();
            *slot.offsets.lock() = super::Offsets::default();
        }
        self.0.by_topic.lock().retain(|_, s| !Arc::ptr_eq(s, slot));
        slot.arrived.wake();
        self.changed();
    }

    /// Whether a source that names a topic pattern has attached since the client last listed the cluster's topics.
    fn awaits_listing(&self) -> bool {
        self.slots()
            .iter()
            .any(|s| !s.patterns.is_empty() && !s.listed.load(Ordering::Acquire))
    }

    /// Whether `slot` is attached and not refused. Asked under the `by_topic` lock before a route to it is added:
    /// `detach` and `refuse` take its routes out after they change these, so a route added once they have would stay.
    fn routable(&self, slot: &Arc<Slot>) -> bool {
        slot.lock().refused.is_none() && self.0.slots.lock().iter().any(|s| Arc::ptr_eq(s, slot))
    }

    /// Whether any source on this client names a topic pattern.
    fn has_patterns(&self) -> bool {
        self.slots().iter().any(|s| !s.patterns.is_empty())
    }

    /// Hands each topic of `listed` that a source's pattern matches to that source, and subscribes to it, and takes
    /// back each one it matched that `listed` no longer holds: a topic deleted from the cluster. A topic another source
    /// already reads, on this client or in `elsewhere`, the pattern skips (`skip`). Answers whether anything was
    /// handed over.
    fn match_topics(&self, listed: &[String], elsewhere: &HashSet<Arc<str>>) -> bool {
        let mut found = false;
        let present: HashSet<&str> = listed.iter().map(String::as_str).collect();
        for slot in self.slots() {
            if slot.patterns.is_empty() {
                continue;
            }
            slot.listed.store(true, Ordering::Release);
            let gone: Vec<Arc<str>> = {
                let mut state = slot.lock();
                state.skipped.retain(|t| present.contains(t.as_ref()));
                let (kept, gone) = std::mem::take(&mut state.matched)
                    .into_iter()
                    .partition(|t| present.contains(t.as_ref()));
                state.matched = kept;
                gone
            };
            if !gone.is_empty() {
                let mut by_topic = self.0.by_topic.lock();
                for topic in &gone {
                    tracing::info!(name: "topic_gone", target: "sources", topic = %topic, "a topic a Kafka source's pattern matched is gone");
                    if by_topic.get(topic.as_ref()).is_some_and(|s| Arc::ptr_eq(s, &slot)) {
                        by_topic.remove(topic.as_ref());
                    }
                }
                drop(by_topic);
                self.changed();
            }
            for topic in listed {
                if !slot.matches(topic) {
                    continue;
                }
                if elsewhere.contains(topic.as_str()) {
                    self.skip(&slot, topic);
                    continue;
                }
                {
                    let mut by_topic = self.0.by_topic.lock();
                    match by_topic.get(topic.as_str()) {
                        Some(owner) if Arc::ptr_eq(owner, &slot) => continue,
                        Some(_) => {
                            drop(by_topic);
                            self.skip(&slot, topic);
                            continue;
                        }
                        None if !self.routable(&slot) => break,
                        None => {
                            by_topic.insert(topic.clone(), Arc::clone(&slot));
                        }
                    }
                }
                tracing::info!(name: "topic_matched", target: "sources", topic = %topic, "a Kafka source's pattern matched a topic");
                let mut state = slot.lock();
                state.skipped.remove(topic.as_str());
                state.matched.push(Arc::from(topic.as_str()));
                found = true;
            }
        }
        if found {
            self.changed();
        }
        found
    }

    /// Leaves `topic` to the source that reads it: `slot`'s pattern matched it, and another source on the cluster
    /// reads it in this group. Takes it back if `slot` holds it, and warns once while it stays skipped. The next
    /// listing after that source lets it go hands it to `slot`.
    fn skip(&self, slot: &Arc<Slot>, topic: &str) {
        let held = {
            let mut state = slot.lock();
            if !state.skipped.contains(topic) {
                tracing::warn!(
                    name: "topic_skipped", target: "sources",
                    topic = %topic,
                    group = %self.0.group,
                    "a Kafka source's pattern matches a topic another source on this worker reads in its consumer group, \
                     so the source leaves it to that one"
                );
                state.skipped.insert(Arc::from(topic));
            }
            let before = state.matched.len();
            state.matched.retain(|t| t.as_ref() != topic);
            state.matched.len() != before
        };
        if held {
            let mut by_topic = self.0.by_topic.lock();
            if by_topic.get(topic).is_some_and(|s| Arc::ptr_eq(s, slot)) {
                by_topic.remove(topic);
            }
            drop(by_topic);
            self.changed();
        }
    }

    /// Sends the subscription once it has settled: every topic of every source attached, but those refused and those
    /// whose reader stopped reading.
    fn resubscribe_if_due(&self, consumer: &BaseConsumer<Routes>) {
        {
            let mut changed = self.0.changed.lock();
            match *changed {
                Some(at) if at.elapsed() >= SUBSCRIBE_SETTLE => *changed = None,
                _ => return,
            }
        }
        let mut topics: Vec<String> = Vec::new();
        for slot in self.slots() {
            let state = slot.lock();
            if state.refused.is_none() && !state.stalled {
                topics.extend(slot.topics.iter().chain(&state.matched).map(|t| t.to_string()));
            }
        }
        let sent = if topics.is_empty() {
            consumer.unsubscribe();
            Ok(())
        } else {
            let names: Vec<&str> = topics.iter().map(String::as_str).collect();
            consumer.subscribe(&names)
        };
        match sent {
            Err(e) => {
                crate::retry_failed!(self.0.subscribing.lock().fail_due(e.to_string()), name: "subscribe_failed", target: "sources", "a source could not subscribe to its topics; trying again", group = %self.group());
                self.changed();
            }
            Ok(()) => {
                let failed_secs = self.0.subscribing.lock().clear().map(|lasted| lasted.as_secs());
                tracing::info!(name: "subscribed", target: "sources", group = %self.group(), topics = topics.len(), failed_secs, "the client subscribed to its topics")
            }
        }
    }

    /// Takes out of the subscription the topics of every source whose reader has not read for
    /// [`READER_STALL_AFTER`], so the group gives their partitions to members that read. The client keeps polling, so
    /// without this a reader that stopped would hold its partitions forever.
    fn note_stalls(&self) {
        for slot in self.slots() {
            let mut state = slot.lock();
            if !state.stalled && state.refused.is_none() && state.seen.elapsed() >= READER_STALL_AFTER {
                state.stalled = true;
                tracing::warn!(
                    name: "reader_stalled", target: "sources",
                    topics = ?slot.topics,
                    "a Kafka source's reader has not read for five minutes; its partitions go to the group's other \
                     members until it reads again"
                );
                drop(state);
                self.changed();
            }
        }
    }

    /// The client is unusable.
    fn fail(&self, error: KafkaError) {
        for slot in self.slots() {
            slot.lock().fatal = Some(error.clone());
            slot.arrived.wake();
        }
    }

    /// A revoke, cooperative or a lost assignment, names what this client no longer owns, and it is unassigned: from
    /// here librdkafka hands over none of what it fetched of them. Each source that may have read them forgets what its
    /// batches read there and what its fill queues left, once any fill of them is done, and those it reads give them
    /// up. A record read from a revoked partition is its new owner's to commit, and were the partition to come back,
    /// the record would belong to an ownership that has ended.
    fn revoked(&self, tpl: &TopicPartitionList) {
        let slots = self.slots();
        for e in tpl.elements() {
            // Forgotten in whichever source has it, routed to it still or not.
            for slot in &slots {
                slot.forget(e.topic(), e.partition());
            }
            let Some(slot) = self.slot_for(e.topic()) else {
                continue;
            };
            let key = (e.topic().to_string(), e.partition());
            let mut state = slot.lock();
            state.owned.remove(&key);
            state.exhausted.remove(&key);
            state.unplaced.remove(&key);
            state.tags.remove(&key);
            drop(state);
            slot.arrived.wake();
        }
    }

    /// Sets where each newly assigned partition starts (`resolve_starts`), and answers which the broker could not
    /// place, each with the source it belongs to and the tag it carries. Runs inside the group's hand-over, so the
    /// hand-over waits for it. Every partition is asked about, so each knows the tag its commits carry.
    fn place(
        &self,
        consumer: &BaseConsumer<Routes>,
        tpl: &mut TopicPartitionList,
    ) -> Vec<(Arc<Slot>, Assigned, bool, String)> {
        let mut handed = Vec::new();
        let mut query = Vec::new();
        for e in tpl.elements() {
            let Some(slot) = self.slot_for(e.topic()) else {
                continue;
            };
            let key = (e.topic().to_string(), e.partition());
            query.push((key.clone(), slot.placing()));
            handed.push((slot, key));
        }
        let mut tags = HashMap::new();
        let mut unplaced = HashSet::new();
        if !query.is_empty() {
            match resolve_starts(consumer, &query) {
                Ok(resolved) => {
                    for ((t, p), off, tag) in resolved {
                        tags.insert((t.clone(), p), tag);
                        if tpl.set_partition_offset(&t, p, off).is_err() {
                            unplaced.insert((t, p));
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        name: "placement_failed", target: "sources",
                        error = %e,
                        "a source could not place the partitions it was assigned; they wait, paused, and are placed again on a later poll"
                    );
                    unplaced.extend(query.into_iter().map(|(key, _)| key));
                }
            }
        }
        handed
            .into_iter()
            .map(|(slot, key)| {
                let held = unplaced.contains(&key);
                let tag = tags.get(&key).cloned().unwrap_or_default();
                (slot, key, held, tag)
            })
            .collect()
    }
}

impl ClientContext for Routes {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn log(&self, level: rdkafka::config::RDKafkaLogLevel, fac: &str, message: &str) {
        let _about = self.0.about.get().map(tracing::Span::enter);
        super::librdkafka_said(level, fac, message);
    }

    /// Runs on librdkafka's own thread. Weighs what the client took against what it received, and the brokers it
    /// fetches from against those it names: more than [`FETCH_EXPANSION`] for each byte received, or more brokers, can
    /// take the client past the memory it is sized to.
    fn stats(&self, stats: rdkafka::Statistics) {
        let _about = self.0.about.get().map(tracing::Span::enter);
        let received: u64 = stats.brokers.values().map(|b| b.rxbytes).sum();
        let taken = self.0.taken.load(Ordering::Relaxed);
        let mut last = self.0.expansion.lock();
        // The brokers learned from the cluster's metadata have node ids; those the bootstrap list names have none.
        let learned = stats.brokers.values().filter(|b| b.nodeid >= 0).count();
        let sizing = self.sizing();
        if learned <= sizing.brokers {
            last.unnamed.clear();
        } else if let Some(due) = last.unnamed.fail_due(format!(
            "the client fetches from {learned} brokers, but memory is sized for only {} brokers in its bootstrap list",
            sizing.brokers
        )) {
            tracing::warn!(name: "unnamed_brokers", target: "sources", group = %self.group(), error = due.error, "a Kafka source reads from more brokers than its `brokers` field names, so its worker may run out of memory; name every broker of the cluster there");
        }
        // A broker the client no longer lists takes its count with it.
        if received < last.received {
            (last.received, last.taken) = (received, taken);
            return;
        }
        let fetched = received - last.received;
        if fetched < EXPANSION_SAMPLE_BYTES {
            return;
        }
        let took = taken - last.taken;
        (last.received, last.taken) = (received, taken);
        if took <= fetched * sizing.expansion as u64 {
            last.over.clear();
            return;
        }
        // A quarter more than measured, so records a little larger than these do not resize it again.
        let measured = usize::try_from((took * 5).div_ceil(fetched * 4)).unwrap_or(usize::MAX);
        if sizing.expanding(measured).request() < sizing.request() {
            if self.0.resize.fetch_max(measured, Ordering::Relaxed) == 0 {
                tracing::info!(name: "fetch_resized", target: "sources", group = %self.group(), from = sizing.expansion, to = measured, "a Kafka source's records take more memory for each byte fetched than its client is sized for, so the client stops fetching and, once what its sources handed over has committed, is built again to fetch less at once");
            }
        } else if let Some(due) = last.over.fail_due(format!(
            "records took {:.1} times the memory of the bytes fetched for them, where memory is sized for {}",
            // A ratio for a person to read: a tenth is all it shows.
            took as f64 / fetched as f64,
            sizing.expansion
        )) {
            tracing::warn!(name: "fetch_expansion", target: "sources", group = %self.group(), error = due.error, "a Kafka source's records decompress to more than its memory is sized for, so its worker may run out of memory; give the worker more memory");
        }
    }

    fn generate_oauth_token(
        &self,
        config: Option<&str>,
    ) -> Result<rdkafka::client::OAuthToken, Box<dyn std::error::Error>> {
        let _about = self.0.about.get().map(tracing::Span::enter);
        // librdkafka asks again on its own schedule, so a refusal stalls the client until one is answered.
        match super::entra::token(config) {
            Ok(token) => {
                crate::recovered!(
                    self.0.sign_in.lock().clear(),
                    name: "sign_in_recovered", target: "sources",
                    "a source signed in to Kafka as the pod's workload identity again",
                    group = %self.group()
                );
                tracing::debug!(name: "token_refreshed", target: "sources", group = %self.group(), principal = %token.principal_name, "signed in to Kafka as the pod's workload identity");
                Ok(token)
            }
            Err(e) => {
                crate::retry_failed!(self.0.sign_in.lock().fail_due(e.to_string()), name: "sign_in_failed", target: "sources", "a source could not sign in to Kafka as the pod's workload identity, so it cannot connect until a sign-in works", group = %self.group());
                Err(e)
            }
        }
    }

    /// The most recent global error wins: a DNS failure that later becomes a connection refusal should read as the
    /// latter, not stay frozen on the first symptom seen.
    fn error(&self, error: KafkaError, reason: &str) {
        *self.0.last_error.lock() = Some(format!("{error}: {reason}"));
    }
}

impl ConsumerContext for Routes {
    /// rdkafka's own handler with steps added: an assignment is placed (`place`), forwarded to its sources' fill queues
    /// and taken by them before it is assigned, and each source pauses what it should not fetch once it is; a revoke is
    /// forgotten once it is unassigned (`revoked`).
    fn rebalance(
        &self,
        base_consumer: &BaseConsumer<Self>,
        err: bindings::rd_kafka_resp_err_t,
        tpl: &mut TopicPartitionList,
    ) {
        let assign = matches!(err, bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS);
        let revoke = matches!(err, bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS);
        if !assign && !revoke {
            tracing::warn!(name: "rebalance_failed", target: "sources", group = %self.group(), error = %KafkaError::Rebalance(err.into()), "a rebalance failed, so this client's partitions stay as they were");
            self.post_rebalance(base_consumer, &Rebalance::Error(KafkaError::Rebalance(err.into())));
            return;
        }
        let rk = base_consumer.client().native_ptr();
        // Each source takes its partitions before they are assigned, so a fill that meets a record of one knows
        // whether it is placed.
        let mut touched: Vec<Arc<Slot>> = Vec::new();
        if assign {
            for (slot, key, held, tag) in self.place(base_consumer, tpl) {
                {
                    let mut state = slot.lock();
                    state.exhausted.remove(&key);
                    state.unplaced.remove(&key);
                    if held {
                        state.unplaced.insert(key.clone());
                    } else {
                        state.tags.insert(key.clone(), tag);
                    }
                    state.owned.insert(key);
                }
                if !touched.iter().any(|s| Arc::ptr_eq(s, &slot)) {
                    touched.push(slot);
                }
            }
            self.forward(rk, tpl);
        }
        let cooperative = matches!(base_consumer.rebalance_protocol(), RebalanceProtocol::Cooperative);
        let taken = match (assign, cooperative) {
            (true, true) => base_consumer.incremental_assign(tpl),
            (true, false) => base_consumer.assign(tpl),
            (false, true) => base_consumer.incremental_unassign(tpl),
            (false, false) => base_consumer.unassign(),
        };
        if let Err(error) = taken {
            tracing::warn!(name: "assign_failed", target: "sources", group = %self.group(), error = %error, "a Kafka client could not take on or let go of partitions after a rebalance");
        }
        if revoke {
            self.revoked(tpl);
            self.post_rebalance(base_consumer, &Rebalance::Revoke(tpl));
            return;
        }
        // A pause before the assignment would be lost.
        for slot in touched {
            if let Err(e) = slot.sync(base_consumer, &slot.lock()) {
                tracing::warn!(name: "placement_failed", target: "sources", error = %e, "a source could not hold the partitions it was assigned; they are placed again on a later poll");
            }
            slot.wake_fillers();
        }
        self.post_rebalance(base_consumer, &Rebalance::Assign(tpl));
    }

    /// A completed assignment means this client just reached the group coordinator and the brokers owning its
    /// partitions -- proof of reachability that holds even for a topic that goes on to receive nothing, the
    /// ordinary idle case `error()` must not be mistaken for (E4's requirement: idle and unreachable read alike
    /// otherwise). A revoke or a rebalance error proves nothing either way, so only `Assign` clears.
    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        match rebalance {
            Rebalance::Assign(tpl) => {
                tracing::info!(name: "assigned", target: "sources", group = %self.group(), partitions = tpl.count(), "the group assigned partitions to this client");
                self.clear_error();
            }
            Rebalance::Revoke(tpl) => {
                tracing::info!(name: "revoked", target: "sources", group = %self.group(), partitions = tpl.count(), "the group took partitions from this client");
            }
            Rebalance::Error(_) => {}
        }
    }

    /// The broker's answer to a commit `KafkaSource::commit_async` handed the client, kept for the source whose
    /// topics it names. An answer naming no partition is every source's.
    fn commit_callback(&self, result: Result<(), KafkaError>, offsets: &rdkafka::TopicPartitionList) {
        let mut named: Vec<Arc<Slot>> = Vec::new();
        for e in offsets.elements() {
            if let Some(slot) = self.slot_for(e.topic())
                && !named.iter().any(|s| Arc::ptr_eq(s, &slot))
            {
                named.push(slot);
            }
        }
        if offsets.count() == 0 {
            named = self.slots();
        }
        for slot in named {
            slot.lock().commit_results.push(result.clone());
        }
    }
}

/// How a source places a partition the group hands it: its `start`, and the time of the deployed commit it runs.
#[derive(Clone, Copy, Debug)]
pub(super) struct Placing {
    pub(super) start: StartPosition,
    /// The deployed commit's committer time, in unix seconds.
    pub(super) at: i64,
}

/// A partition, where it starts, and the tag its commits carry from now on.
pub(super) type Start = ((String, i32), Offset, String);

/// What a commit's metadata says before its tag, so a string another tool committed is not read as one.
const START_TAG: &str = "smeltr-start=";

/// The `start` a committed offset descends from, and the time of the deployed commit that placed it there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Tag {
    pub(super) start: String,
    pub(super) at: i64,
}

impl Tag {
    pub(super) fn new(start: StartPosition, at: i64) -> Tag {
        let start = match start {
            StartPosition::Earliest => "earliest".to_string(),
            StartPosition::Latest => "latest".to_string(),
            StartPosition::Timestamp(ms) => format!("ts:{ms}"),
        };
        Tag { start, at }
    }

    /// The tag a commit's metadata carries: `None` for one made by anything but smeltr.
    pub(super) fn parse(metadata: &str) -> Option<Tag> {
        let (start, at) = metadata.strip_prefix(START_TAG)?.rsplit_once(";at=")?;
        Some(Tag {
            start: start.to_string(),
            at: at.parse().ok()?,
        })
    }

    pub(super) fn metadata(&self) -> String {
        format!("{START_TAG}{};at={}", self.start, self.at)
    }
}

/// Where each of `partitions` starts, and the tag its commits carry.
///
/// A partition with a committed offset reads on from it, unless its tag names another `start` than its source's
/// and was made under an older deployed commit: then it moves to its source's `start`, committed at once under the
/// new tag, so a rebalance before its first record is read finds it moved and does not resolve latest or a time
/// again. A worker still on an older commit keeps the newer tag, so a rolling deploy never moves a partition back.
/// An untagged commit, from an older build or another tool, is honoured and committed again at once under its
/// source's tag. A partition with no committed offset moves to its source's `start` the same way, so a client built
/// again, or a rebalance before its first commit, finds the partition at that `start`.
///
/// One round trip for the committed offsets, and one for every time asked. A move, including a fresh partition's,
/// adds a watermark query for each partition it moves to earliest or latest, and one synchronous commit.
pub(super) fn resolve_starts(
    consumer: &BaseConsumer<Routes>,
    partitions: &[((String, i32), Placing)],
) -> Result<Vec<Start>, KafkaError> {
    let mut query = TopicPartitionList::new();
    for ((t, p), _) in partitions {
        query.add_partition(t, *p);
    }
    let placing: HashMap<(&str, i32), Placing> =
        partitions.iter().map(|((t, p), at)| ((t.as_str(), *p), *at)).collect();
    let committed = consumer.committed_offsets(query, PLACE_TIMEOUT)?;
    let mut starts = Vec::new();
    let mut moves = TopicPartitionList::new();
    let mut move_times = TopicPartitionList::new();
    let mut tags: HashMap<(String, i32), String> = HashMap::new();
    for e in committed.elements() {
        let key = (e.topic().to_string(), e.partition());
        let Some(at) = placing.get(&(e.topic(), e.partition())).copied() else {
            continue;
        };
        let own = Tag::new(at.start, at.at);
        if let Offset::Offset(v) = e.offset() {
            match Tag::parse(e.metadata()) {
                Some(held) if held.start != own.start && own.at > held.at => {}
                // A newer commit with the same start claims the partition at once, so a rolling deploy's older
                // commit, with another start, finds it newer than itself and moves nothing.
                Some(held) if own.at > held.at => {
                    tags.insert(key.clone(), own.metadata());
                    moves.add_partition_offset(&key.0, key.1, Offset::Offset(v))?;
                    continue;
                }
                Some(held) => {
                    starts.push((key, Offset::Offset(v), held.metadata()));
                    continue;
                }
                // Tagged at once, as a move is: a quiet partition would otherwise stay untagged until its next
                // record, and a `start` changed before then would find nothing to move.
                None => {
                    tags.insert(key.clone(), own.metadata());
                    moves.add_partition_offset(&key.0, key.1, Offset::Offset(v))?;
                    continue;
                }
            }
        }
        tags.insert(key.clone(), own.metadata());
        match at.start {
            StartPosition::Timestamp(ms) => move_times.add_partition_offset(&key.0, key.1, Offset::Offset(ms))?,
            StartPosition::Earliest | StartPosition::Latest => {
                let (low, high) = consumer.fetch_watermarks(&key.0, key.1, PLACE_TIMEOUT)?;
                let v = if at.start == StartPosition::Earliest { low } else { high };
                moves.add_partition_offset(&key.0, key.1, Offset::Offset(v))?;
            }
        }
    }
    let tag_of =
        |tags: &HashMap<(String, i32), String>, key: &(String, i32)| tags.get(key).cloned().unwrap_or_default();
    if move_times.count() > 0 {
        for e in consumer.offsets_for_times(move_times, PLACE_TIMEOUT)?.elements() {
            let v = match e.offset() {
                Offset::Offset(v) => v,
                // Nothing at or after the time yet: the end, as a start at that time would wait there.
                _ => consumer.fetch_watermarks(e.topic(), e.partition(), PLACE_TIMEOUT)?.1,
            };
            moves.add_partition_offset(e.topic(), e.partition(), Offset::Offset(v))?;
        }
    }
    if moves.count() > 0 {
        let mut tagged = TopicPartitionList::new();
        for e in moves.elements() {
            let key = (e.topic().to_string(), e.partition());
            let tag = tag_of(&tags, &key);
            tagged.add_partition_offset(&key.0, key.1, e.offset())?;
            if let Some(mut entry) = tagged.find_partition(&key.0, key.1) {
                entry.set_metadata(tag.clone());
            }
            starts.push((key, e.offset(), tag));
        }
        consumer.commit(&tagged, CommitMode::Sync)?;
    }
    Ok(starts)
}

/// What the client thread must never wait on a broker for, asked on a thread of its own for every source on one
/// client: each source's lag, and the topics its patterns match.
///
/// A reader must never wait on a broker to report lag, and lag must keep updating while a source is blocked or
/// backpressured -- the states in which librdkafka's own statistics stop refreshing the high watermark, because a
/// paused or queue-full partition sends no fetches. The high-watermark query is the one broker call lag still needs,
/// and this thread pays for it.
///
/// ```text
///   sampler thread ──(every LAG_SAMPLE_INTERVAL)──► position, fetch_watermarks ──► each source's slot
///                  ──(every TOPIC_LIST_EVERY, while a source names a pattern)──► the cluster's topics ──► Routes
///   reader thread  ──(every step)──► KafkaSource::lag: take its slot's
/// ```
struct Sampler {
    /// `true` once the client is dropping. The condvar wakes the thread from its sleep.
    stop: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<JoinHandle<()>>,
}

impl Sampler {
    fn start(consumer: Arc<BaseConsumer<Routes>>, routes: Routes, clients: Weak<Clients>) -> Sampler {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let thread = {
            let stop = Arc::clone(&stop);
            crate::sync::spawn("kafka-sampler", move || {
                // Both are due at once: a fresh source should show its backlog on the first heartbeat, and read
                // what its patterns match without waiting out a listing.
                let mut sampled: Option<Instant> = None;
                let mut unmeasured = crate::logs::Relog::new();
                let listed: Cell<Option<Instant>> = Cell::new(None);
                // Also run between lag queries, so a slow broker behind one partition does not hold back a new
                // topic. A source that names a pattern and attached since the last listing is listed for now.
                let list_if_due = || {
                    if routes.has_patterns()
                        && (routes.awaits_listing() || listed.get().is_none_or(|at| at.elapsed() >= TOPIC_LIST_EVERY))
                    {
                        listed.set(Some(Instant::now()));
                        list_topics(&consumer, &routes, &clients);
                    }
                };
                loop {
                    let stopped = || *stop.0.lock();
                    list_if_due();
                    if sampled.is_none_or(|at| at.elapsed() >= LAG_SAMPLE_INTERVAL) {
                        sampled = Some(Instant::now());
                        measure_lag(&consumer, &routes, &stopped, &list_if_due, &mut unmeasured);
                    }
                    let (flag, wake) = &*stop;
                    let guard = flag.lock();
                    let (guard, _) = wake.wait_timeout_while(guard, SAMPLER_TICK, |stopped| !*stopped);
                    if *guard {
                        return;
                    }
                }
            })
            .expect("spawning the Kafka sampler thread")
        };
        Sampler {
            stop,
            thread: Some(thread),
        }
    }
}

/// Lists the cluster's topics and hands those a pattern matches to its source. A topic whose name starts with `__`
/// is the cluster's own, and no pattern reads it. Once a topic is handed over, the sources on other clients on the
/// same cluster are checked against it.
fn list_topics(consumer: &BaseConsumer<Routes>, routes: &Routes, clients: &Weak<Clients>) {
    let metadata = match consumer.fetch_metadata(None, LAG_QUERY_TIMEOUT) {
        Ok(metadata) => metadata,
        Err(e) => {
            crate::retry_failed!(routes.0.listing.lock().fail_due(e.to_string()), name: "topic_list_failed", target: "sources", "the cluster's topics could not be listed, so a new topic that a pattern matches is not read yet; trying again", group = %routes.group());
            return;
        }
    };
    crate::recovered!(
        routes.0.listing.lock().clear(),
        name: "topic_list_recovered", target: "sources",
        "the cluster's topics are listed again",
        group = %routes.group()
    );
    let listed: Vec<String> = metadata
        .topics()
        .iter()
        .map(|t| t.name().to_string())
        .filter(|t| !t.starts_with("__"))
        .collect();
    let clients = clients.upgrade();
    let elsewhere = clients.as_ref().map(|c| c.read_elsewhere(routes)).unwrap_or_default();
    if routes.match_topics(&listed, &elsewhere)
        && let Some(cluster) = routes.0.cluster.get()
        && let Some(clients) = clients
    {
        clients.note_cluster(routes, cluster.clone());
    }
}

impl Drop for Sampler {
    /// Joins the thread, so the consumer it shares is closed when the client is gone and not when the thread next
    /// wakes. Waits at most one query in flight ([`LAG_QUERY_TIMEOUT`]).
    fn drop(&mut self) {
        let (flag, wake) = &*self.stop;
        *flag.lock() = true;
        wake.notify_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// A partition and the offset this consumer reads next on it.
type Position = (String, i32, i64);

/// Every assigned partition's lag against the offset this consumer reads next: how far reading is behind, whatever
/// the destinations still hold. A blocked or rebalancing source still has a position and a broker to ask, so this
/// reports through both -- exactly when lag is worth seeing grow. Each source's lag is handed to it as soon as its own
/// partitions are measured, so a slow broker behind one source does not hold back the others. Nothing is handed over
/// when the broker did not answer, or once `stopped` turns true.
fn measure_lag(
    consumer: &BaseConsumer<Routes>,
    routes: &Routes,
    stopped: &dyn Fn() -> bool,
    between: &dyn Fn(),
    unmeasured: &mut crate::logs::Relog,
) {
    // Each assigned partition's read position, which the client keeps, so no broker call.
    let positions = match consumer.position() {
        Ok(positions) => positions,
        Err(e) => {
            crate::retry_failed!(unmeasured.fail_due(format!("the consumer's positions could not be fetched: {e}")), name: "lag_unmeasured", target: "sources", "a source's lag could not be measured, so its lag stays as last measured; trying again", group = %routes.group());
            return;
        }
    };

    // Each source's partitions, with the offset read next on each.
    let mut by_slot: Vec<(Arc<Slot>, Vec<Position>)> = Vec::new();
    for elem in positions.elements() {
        let Some(slot) = routes.slot_for(elem.topic()) else {
            continue;
        };
        let position = match elem.offset() {
            Offset::Offset(position) => position,
            // librdkafka has no position for this partition: nothing to measure it against.
            _ => continue,
        };
        let partition = (elem.topic().to_string(), elem.partition(), position);
        match by_slot.iter_mut().find(|(s, _)| Arc::ptr_eq(s, &slot)) {
            Some((_, partitions)) => partitions.push(partition),
            None => by_slot.push((slot, vec![partition])),
        }
    }

    if by_slot.is_empty() {
        unmeasured.clear();
        return;
    }

    let mut failed = None;
    for (slot, partitions) in by_slot {
        let mut lags = Vec::new();
        for (topic, partition, position) in partitions {
            // One query per partition, so a dropping client is not made to wait for all of them.
            if stopped() {
                return;
            }
            between();
            // No batched form of this call exists in librdkafka -- one round trip per partition.
            let (_, high) = match consumer.fetch_watermarks(&topic, partition, LAG_QUERY_TIMEOUT) {
                Ok(marks) => marks,
                Err(e) => {
                    failed = Some((topic, partition, e));
                    continue;
                }
            };
            let topic = slot
                .topics
                .iter()
                .find(|t| t.as_ref() == topic)
                .cloned()
                .unwrap_or_else(|| Arc::from(topic.as_str()));
            lags.push(PartitionLag {
                partition: TopicPartition::new(topic, partition),
                lag: (high - position).max(0),
            });
        }
        if !lags.is_empty() {
            slot.lock().lag = lags;
        }
    }
    // Once for the round, whatever number of partitions failed in it. The partition is a field, not part of the
    // message: each failing partition would otherwise be a new one.
    if let Some((topic, partition, e)) = failed {
        crate::retry_failed!(
            unmeasured.fail_due(format!("a high watermark could not be read: {e}")),
            name: "lag_unmeasured", target: "sources",
            "a partition's lag could not be measured; trying again",
            group = %routes.group(),
            %topic,
            partition
        );
    } else {
        crate::recovered!(unmeasured.clear(), name: "lag_measured_again", target: "sources", "a source's lag is measured again", group = %routes.group());
    }
}

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::SourceRecord;
    use crate::io::kafka::FETCH_EXPANSION;
    use rdkafka::error::RDKafkaErrorCode;

    #[test]
    fn a_client_starts_clear_and_keeps_its_most_recent_error() {
        let routes = Routes::default();
        assert_eq!(routes.last_error(), None, "nothing has gone wrong yet");

        ClientContext::error(
            &routes,
            KafkaError::Rebalance(RDKafkaErrorCode::BrokerTransportFailure),
            "first symptom: DNS",
        );
        assert!(routes.last_error().unwrap().contains("first symptom"));

        // A later, different error replaces it: the operator should see what is wrong *now*, not what was wrong
        // first.
        ClientContext::error(
            &routes,
            KafkaError::Rebalance(RDKafkaErrorCode::BrokerTransportFailure),
            "second symptom: refused",
        );
        assert!(routes.last_error().unwrap().contains("second symptom"));
    }

    /// Only a completed assignment counts as proof of reachability. A revoke or a rebalance error reached this
    /// callback at all only because the broker *is* reachable, but neither is itself evidence of that -- a revoke
    /// fires on the way out of a group too, and an error is the opposite of reachable -- so recorded errors must
    /// survive both.
    #[test]
    fn only_a_completed_assignment_clears_the_recorded_error() {
        let routes = Routes::default();
        let tpl = TopicPartitionList::new();
        // The callbacks name the consumer they belong to; this one is never polled.
        let consumer: BaseConsumer<Routes> = ClientConfig::new().create_with_context(routes.clone()).unwrap();

        ClientContext::error(
            &routes,
            KafkaError::Rebalance(RDKafkaErrorCode::BrokerTransportFailure),
            "down",
        );
        routes.post_rebalance(&consumer, &Rebalance::Revoke(&tpl));
        assert!(routes.last_error().is_some(), "a revoke is not proof of reachability");

        routes.post_rebalance(
            &consumer,
            &Rebalance::Error(KafkaError::Rebalance(RDKafkaErrorCode::BrokerTransportFailure)),
        );
        assert!(
            routes.last_error().is_some(),
            "a rebalance error is not proof of reachability either"
        );

        routes.post_rebalance(&consumer, &Rebalance::Assign(&tpl));
        assert_eq!(
            routes.last_error(),
            None,
            "an assignment is proof: it reached the group coordinator"
        );
    }

    fn config(topics: &[&str]) -> KafkaSourceConfig {
        KafkaSourceConfig {
            service: crate::io::settings::KafkaService::Kafka,
            fetch_bytes: 64 * 1024 * 1024,
            brokers: "127.0.0.1:1".to_string(),
            topics: topics.iter().map(|t| t.to_string()).collect(),
            group_id: "g".to_string(),
            start: StartPosition::Earliest,
            stop: None,
            deployed_at: 0,
            member: None,
            rack: None,
            props: Default::default(),
            avro: None,
        }
    }

    /// A commit's answer goes to the source whose topic it names, in order and once; one naming no partition is every
    /// source's.
    #[test]
    fn a_commit_answer_goes_to_the_source_whose_topic_it_names() {
        let routes = Routes::default();
        let (a, b) = (
            Arc::new(Slot::new(&config(&["a"]), 0, 1)),
            Arc::new(Slot::new(&config(&["b"]), 1, 1)),
        );
        routes.attach(&a);
        routes.attach(&b);

        let mut names_b = TopicPartitionList::new();
        names_b.add_partition("b", 0);
        let refused = || Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::RebalanceInProgress));
        routes.commit_callback(Ok(()), &names_b);
        routes.commit_callback(refused(), &names_b);
        routes.commit_callback(Ok(()), &TopicPartitionList::new());

        assert_eq!(a.lock().commit_results, vec![Ok(())]);
        assert_eq!(b.lock().commit_results, vec![Ok(()), refused(), Ok(())]);
    }

    /// A source refused after the group handed it partitions gives them up: it owns nothing, and nothing its batches
    /// read commits.
    #[test]
    fn a_source_refused_after_its_assignment_gives_its_partitions_up() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        routes.attach(&slot);
        {
            let mut state = slot.lock();
            for p in 0..2 {
                state.owned.insert(("a".to_string(), p));
            }
            state.exhausted.insert(("a".to_string(), 0));
            state.unplaced.insert(("a".to_string(), 1));
        }
        slot.offsets
            .lock()
            .hold(7, &[(TopicPartition::new(Arc::from("a"), 0), 3)]);
        routes.refuse(&slot, "refused".to_string());

        let state = slot.lock();
        assert!(state.owned.is_empty() && state.exhausted.is_empty() && state.unplaced.is_empty());
        assert!(slot.offsets.lock().is_empty(), "what it read commits nothing");
    }

    /// Of two sources reading one topic in one group on one client, the later reads nothing and says why.
    #[test]
    fn a_second_source_on_a_topic_is_refused() {
        let routes = Routes::default();
        let first = Arc::new(Slot::new(&config(&["a", "b"]), 0, 1));
        let second = Arc::new(Slot::new(&config(&["c", "b"]), 1, 1));
        routes.attach(&first);
        routes.attach(&second);

        assert!(first.lock().refused.is_none());
        let why = second
            .lock()
            .refused
            .clone()
            .expect("the second reader of b is refused");
        assert!(why.contains("\"b\""), "{why}");
        assert!(Arc::ptr_eq(&routes.slot_for("b").unwrap(), &first));
        assert!(routes.slot_for("c").is_none(), "a refused source routes nothing");
    }

    /// A pattern matches whole topic names, and only once the client lists them; each topic it matches routes to its
    /// source and joins the subscription.
    #[test]
    fn a_pattern_reads_the_listed_topics_it_matches_whole() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["^orders-.*", "audit"]), 0, 1));
        routes.attach(&slot);
        assert!(
            routes.slot_for("orders-eu").is_none(),
            "nothing is matched before a listing"
        );

        let listed = ["orders-eu", "orders-us", "old-orders-eu", "orders", "audit"].map(String::from);
        assert!(routes.match_topics(&listed, &HashSet::new()));
        for topic in ["orders-eu", "orders-us", "audit"] {
            assert!(Arc::ptr_eq(&routes.slot_for(topic).unwrap(), &slot), "{topic}");
        }
        for topic in ["old-orders-eu", "orders"] {
            assert!(routes.slot_for(topic).is_none(), "{topic} is not matched whole");
        }
        let mut names: Vec<String> = slot.names().iter().map(|t| t.to_string()).collect();
        names.sort();
        assert_eq!(names, ["audit", "orders-eu", "orders-us"]);
        assert!(
            !routes.match_topics(&listed, &HashSet::new()),
            "a second listing of the same topics hands nothing over"
        );

        // Deleted from the cluster: taken back, and handed over again once it is back.
        let without = ["orders-us", "audit"].map(String::from);
        routes.match_topics(&without, &HashSet::new());
        assert!(routes.slot_for("orders-eu").is_none(), "a deleted topic routes nowhere");
        let mut names: Vec<String> = slot.names().iter().map(|t| t.to_string()).collect();
        names.sort();
        assert_eq!(
            names,
            ["audit", "orders-us"],
            "a literal topic stays whatever a listing says"
        );
        assert!(routes.match_topics(&listed, &HashSet::new()));
        assert!(Arc::ptr_eq(&routes.slot_for("orders-eu").unwrap(), &slot));
    }

    /// A topic a pattern matches that another source on the client already reads is skipped: the pattern's source
    /// reads the rest, and the other keeps it. A source that names a topic a pattern already holds is refused.
    #[test]
    fn a_pattern_skips_a_topic_another_source_reads() {
        let listed = ["orders-eu", "orders-us", "billing-eu"].map(String::from);
        let none = HashSet::new();

        for seqs in [(0, 1), (1, 0)] {
            let routes = Routes::default();
            let literal = Arc::new(Slot::new(&config(&["orders-eu"]), seqs.0, 1));
            let pattern = Arc::new(Slot::new(&config(&["^orders-.*"]), seqs.1, 1));
            routes.attach(&literal);
            routes.attach(&pattern);
            routes.match_topics(&listed, &none);
            assert!(literal.lock().refused.is_none(), "{seqs:?}");
            assert!(pattern.lock().refused.is_none(), "{seqs:?}");
            assert!(
                Arc::ptr_eq(&routes.slot_for("orders-eu").unwrap(), &literal),
                "{seqs:?}"
            );
            assert!(
                Arc::ptr_eq(&routes.slot_for("orders-us").unwrap(), &pattern),
                "{seqs:?}"
            );
        }

        let routes = Routes::default();
        let orders = Arc::new(Slot::new(&config(&["^orders-.*"]), 0, 1));
        let eu = Arc::new(Slot::new(&config(&["^.*-eu"]), 1, 1));
        routes.attach(&orders);
        routes.attach(&eu);
        routes.match_topics(&listed, &none);
        assert!(orders.lock().refused.is_none());
        assert!(eu.lock().refused.is_none(), "overlapping patterns are both read");
        assert!(Arc::ptr_eq(&routes.slot_for("orders-eu").unwrap(), &orders));
        assert!(Arc::ptr_eq(&routes.slot_for("billing-eu").unwrap(), &eu));
        assert!(eu.lock().skipped.contains("orders-eu"));
        assert!(
            !routes.match_topics(&listed, &none),
            "a skipped topic stays skipped while its reader reads it"
        );

        // Once the source that reads it is gone, the next listing hands it over.
        routes.detach(&orders);
        assert!(routes.match_topics(&listed, &none));
        assert!(Arc::ptr_eq(&routes.slot_for("orders-eu").unwrap(), &eu));
        assert!(eu.lock().skipped.is_empty());

        // A source that names a topic a pattern already holds is refused.
        let late = Arc::new(Slot::new(&config(&["billing-eu"]), 2, 1));
        routes.attach(&late);
        assert!(late.lock().refused.is_some());
        assert!(Arc::ptr_eq(&routes.slot_for("billing-eu").unwrap(), &eu));
    }

    /// A topic a pattern matches that a source on another client on the same cluster reads is skipped, whichever
    /// came first.
    #[test]
    fn a_pattern_skips_a_topic_read_through_another_client_on_one_cluster() {
        let listed = ["orders-eu", "orders-us"].map(String::from);
        let clients = Arc::new(Clients::default());
        let (first_client, first) = clients
            .attach(&config(&["orders-eu"]), None, &Default::default())
            .unwrap();
        let mut elsewhere = config(&["^orders-.*"]);
        elsewhere.brokers = "127.0.0.1:2".to_string();
        let (second_client, second) = clients.attach(&elsewhere, None, &Default::default()).unwrap();

        // Matched before the client knew its cluster: settled once it does.
        second_client
            .routes
            .match_topics(&listed, &clients.read_elsewhere(&second_client.routes));
        assert_eq!(second.names().len(), 2);
        clients.note_cluster(&first_client.routes, "cluster-1".to_string());
        clients.note_cluster(&second_client.routes, "cluster-1".to_string());
        assert!(first.lock().refused.is_none());
        assert!(second.lock().refused.is_none(), "the pattern's source is not refused");
        assert_eq!(second.names(), [Arc::<str>::from("orders-us")]);
        assert!(second_client.routes.slot_for("orders-eu").is_none());

        // Matched once the cluster is known: skipped from the start.
        assert!(
            !second_client
                .routes
                .match_topics(&listed, &clients.read_elsewhere(&second_client.routes))
        );
        assert_eq!(second.names(), [Arc::<str>::from("orders-us")]);

        // A source on another client that names a topic a pattern holds takes it: the pattern lets it go.
        let mut late = config(&["orders-us"]);
        late.brokers = "127.0.0.1:3".to_string();
        let (late_client, late) = clients.attach(&late, None, &Default::default()).unwrap();
        clients.note_cluster(&late_client.routes, "cluster-1".to_string());
        assert!(late.lock().refused.is_none());
        assert!(second.lock().refused.is_none());
        assert!(second.names().is_empty());
        assert!(second_client.routes.slot_for("orders-us").is_none());

        // A pattern that attached first but matched before its client knew the cluster still leaves the topic to the
        // source that names it.
        let clients = Arc::new(Clients::default());
        let mut early = config(&["^a-.*"]);
        early.brokers = "127.0.0.1:2".to_string();
        let (pattern_client, pattern) = clients.attach(&early, None, &Default::default()).unwrap();
        let (literal_client, literal) = clients.attach(&config(&["a-1"]), None, &Default::default()).unwrap();
        pattern_client
            .routes
            .match_topics(&["a-1".to_string()], &clients.read_elsewhere(&pattern_client.routes));
        clients.note_cluster(&literal_client.routes, "cluster-1".to_string());
        clients.note_cluster(&pattern_client.routes, "cluster-1".to_string());
        assert!(
            literal.lock().refused.is_none(),
            "the source that names it is not refused"
        );
        assert!(pattern.lock().refused.is_none());
        assert!(pattern.names().is_empty());
    }

    /// A pattern that does not compile is refused when its source attaches.
    #[test]
    fn a_pattern_that_does_not_compile_is_refused_on_attach() {
        let clients = Arc::new(Clients::default());
        let Err(e) = clients.attach(&config(&["^orders-("]), None, &Default::default()) else {
            panic!("attached")
        };
        assert!(e.to_string().contains("orders-("), "{e}");
    }

    /// smeltr leaves `max.poll.interval.ms` to librdkafka's default, or to the source's own properties.
    #[test]
    fn max_poll_interval_is_the_sources_own() {
        let built = client_config(&config(&["a"]), None, &Default::default(), 1).unwrap();
        assert_eq!(built.get("max.poll.interval.ms"), None);
        let mut own = config(&["a"]);
        own.props.literal = vec![("max.poll.interval.ms".into(), "600000".into())];
        let built = client_config(&own, None, &Default::default(), 1).unwrap();
        assert_eq!(built.get("max.poll.interval.ms"), Some("600000"));
        built.create_native_config().expect("librdkafka takes it");
    }

    /// A worker's zone is its consumers' rack.
    #[test]
    fn a_zone_is_the_rack() {
        let mut zoned = config(&["a"]);
        zoned.rack = Some("eu-west-1a".to_string());
        let built = client_config(&zoned, None, &Default::default(), 1).unwrap();
        assert_eq!(built.get("client.rack"), Some("eu-west-1a"));
        assert_eq!(
            client_config(&config(&["a"]), None, &Default::default(), 1)
                .unwrap()
                .get("client.rack"),
            None
        );
    }

    /// A static member's id is the worker's and its place among the group's clients, in what Kafka takes.
    #[test]
    fn a_static_members_id_is_the_worker_and_its_place() {
        assert_eq!(instance_id("host-1.zone_a", 0), "host-1.zone_a-0");
        assert_eq!(instance_id("host 1/ä", 2), "host_1__-2");
        let long = instance_id(&"w".repeat(300), 12);
        assert_eq!(long.len(), 249);
        assert!(long.ends_with("w-12"));
    }

    /// Each client of a group joins under a place no open client of the group holds.
    #[test]
    fn each_client_of_a_group_joins_under_its_own_id() {
        let clients = Arc::new(Clients::default());
        let member = |brokers: &str, group: &str| {
            let mut c = config(&["a"]);
            c.member = Some("w".to_string());
            c.brokers = brokers.to_string();
            c.group_id = group.to_string();
            c
        };
        // Each open client's group and id, in the order they attached.
        let ids = |clients: &Clients| -> Vec<(String, Option<String>)> {
            let entries = clients.entries.lock();
            entries
                .iter()
                .filter(|e| e.client.strong_count() > 0)
                .map(|e| (e.routes.0.group.clone(), e.instance.clone()))
                .collect()
        };
        let joined = |group: &str, id: &str| (group.to_string(), Some(id.to_string()));
        let (first, _) = clients
            .attach(&member("127.0.0.1:1", "g"), None, &Default::default())
            .unwrap();
        let (second, _) = clients
            .attach(&member("127.0.0.1:2", "g"), None, &Default::default())
            .unwrap();
        let (_other, _) = clients
            .attach(&member("127.0.0.1:1", "h"), None, &Default::default())
            .unwrap();
        assert_eq!(
            ids(&clients),
            [joined("g", "w-0"), joined("g", "w-1"), joined("h", "w-0")]
        );

        // The place a closed client let go is taken again, rather than a second w-1.
        drop(first);
        let (_third, _) = clients
            .attach(&member("127.0.0.1:3", "g"), None, &Default::default())
            .unwrap();
        assert_eq!(
            ids(&clients),
            [joined("g", "w-1"), joined("h", "w-0"), joined("g", "w-0")]
        );
        drop(second);
    }

    /// Sources with the same client configuration share one client; another group is another client.
    #[test]
    fn sources_with_one_configuration_share_one_client() {
        let clients = Arc::new(Clients::default());
        let (one, _) = clients.attach(&config(&["a"]), None, &Default::default()).unwrap();
        let (two, _) = clients.attach(&config(&["b"]), None, &Default::default()).unwrap();
        let mut other = config(&["c"]);
        other.group_id = "h".to_string();
        let (three, _) = clients.attach(&other, None, &Default::default()).unwrap();

        assert!(Arc::ptr_eq(&one, &two));
        assert!(!Arc::ptr_eq(&one, &three));
    }

    /// Two sources that differ only in a password are two identities, each on a client of its own.
    #[test]
    fn sources_that_differ_only_in_a_password_do_not_share_a_client() {
        let clients = Arc::new(Clients::default());
        let with_password = |password: &str| {
            let mut c = config(&["a"]);
            c.props.literal = vec![
                ("sasl.username".to_string(), "u".to_string()),
                ("sasl.password".to_string(), password.to_string()),
            ];
            c
        };
        let (one, _) = clients.attach(&with_password("p1"), None, &Default::default()).unwrap();
        let (two, _) = clients.attach(&with_password("p2"), None, &Default::default()).unwrap();

        assert!(!Arc::ptr_eq(&one, &two));
    }

    /// Two clients whose broker lists differ but name one cluster refuse the later of two sources reading one topic
    /// in one group.
    #[test]
    fn a_second_source_on_a_topic_through_another_client_on_one_cluster_is_refused() {
        let clients = Arc::new(Clients::default());
        let (first_client, first) = clients.attach(&config(&["a"]), None, &Default::default()).unwrap();
        let mut elsewhere = config(&["a"]);
        elsewhere.brokers = "127.0.0.1:2".to_string();
        let (second_client, second) = clients.attach(&elsewhere, None, &Default::default()).unwrap();
        assert!(!Arc::ptr_eq(&first_client, &second_client));

        clients.note_cluster(&first_client.routes, "cluster-1".to_string());
        assert!(
            second.lock().refused.is_none(),
            "the second client's cluster is not known yet"
        );
        clients.note_cluster(&second_client.routes, "cluster-1".to_string());
        assert!(first.lock().refused.is_none());
        let why = second.lock().refused.clone().expect("the later source is refused");
        assert!(
            why.contains("127.0.0.1:1"),
            "it names the other source's brokers: {why}"
        );
    }

    /// How long a test waits to show that a call is still waiting.
    const QUIET: Duration = Duration::from_millis(200);

    /// A wake before the client thread waits ends its next wait at once, and that wait consumes the wake.
    #[test]
    fn a_wake_ends_the_next_wait_once() {
        let wake = Wake::default();
        wake.wake();
        let started = Instant::now();
        wake.wait(Duration::from_secs(30));
        assert!(started.elapsed() < Duration::from_secs(5), "the wake ended the wait");
        let started = Instant::now();
        wake.wait(QUIET);
        assert!(started.elapsed() >= QUIET, "the wake was used up");
    }

    /// A wakeup with no wake behind it, as a condition variable may give, does not end a wait.
    #[test]
    fn a_wakeup_without_a_wake_does_not_end_a_wait() {
        let wake = Wake::default();
        let waited = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                while !waited.load(Ordering::Relaxed) {
                    wake.arrived.notify_all();
                }
            });
            let started = Instant::now();
            wake.wait(QUIET);
            waited.store(true, Ordering::Relaxed);
            assert!(started.elapsed() >= QUIET, "the wait outlasted the wakeups");
        });
    }

    /// A mock cluster holding `n` records of `bytes` each on partition 0 of each of `topics`, and a client on it whose
    /// sources `slots` each read their topic from the start. The sources' partitions forward to their fill queues.
    fn client_on(
        topics: &[&str],
        n: usize,
        bytes: usize,
        slots: &[Arc<Slot>],
    ) -> (
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        Routes,
        TestConsumer,
    ) {
        client_with(topics, &vec![vec![b'x'; bytes]; n], slots)
    }

    /// [`client_on`], with `payloads` on partition 0 of each of `topics`, stamped 1, 2, 3 ... milliseconds and each
    /// carrying header `h`.
    fn client_with(
        topics: &[&str],
        payloads: &[Vec<u8>],
        slots: &[Arc<Slot>],
    ) -> (
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        Routes,
        TestConsumer,
    ) {
        use rdkafka::message::{Header, OwnedHeaders};
        use rdkafka::producer::Producer;
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        let producer: rdkafka::producer::BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        for topic in topics {
            mock.create_topic(topic, 1, 1).unwrap();
            for (i, payload) in payloads.iter().enumerate() {
                let headers = OwnedHeaders::new().insert(Header {
                    key: "h",
                    value: Some("v"),
                });
                producer
                    .send(
                        rdkafka::producer::BaseRecord::<(), [u8]>::to(topic)
                            .partition(0)
                            .payload(payload)
                            .timestamp(i as i64 + 1)
                            .headers(headers),
                    )
                    .unwrap();
            }
        }
        producer.flush(Duration::from_secs(10)).unwrap();
        let routes = Routes::default();
        for slot in slots {
            routes.attach(slot);
        }
        let mut consumer: BaseConsumer<Routes> = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .set("group.id", "source-fill-queues")
            .set("enable.auto.commit", "false")
            .create_with_context(routes.clone())
            .unwrap();
        *routes.0.queues.lock() = routes.open_queues(&mut consumer);
        let mut assigned = TopicPartitionList::new();
        for topic in topics {
            assigned.add_partition_offset(topic, 0, Offset::Beginning).unwrap();
        }
        for slot in slots {
            slot.lock().owned.extend(slot.topics.iter().map(|t| (t.to_string(), 0)));
        }
        routes.forward(consumer.client().native_ptr(), &assigned);
        consumer.assign(&assigned).unwrap();
        (mock, routes, TestConsumer(consumer))
    }

    /// A test's consumer. It closes its fill queues before librdkafka is destroyed, as `run` does, since a fill queue
    /// still open holds the client's destroy forever; so a test that fails before it closes them still ends.
    struct TestConsumer(BaseConsumer<Routes>);

    impl std::ops::Deref for TestConsumer {
        type Target = BaseConsumer<Routes>;

        fn deref(&self) -> &BaseConsumer<Routes> {
            &self.0
        }
    }

    impl Drop for TestConsumer {
        fn drop(&mut self) {
            self.0.context().close_queues();
        }
    }

    /// Fills batch `batch` of `slot` until a fill takes nothing for `idle`, a batch's rows at most each fill.
    fn fill_all(routes: &Routes, slot: &Arc<Slot>, batch: BatchId, rows: usize, idle: Duration) -> Vec<SourceRecord> {
        let mut read = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut quiet_since = Instant::now();
        while quiet_since.elapsed() < idle {
            assert!(Instant::now() < deadline, "still filling after 30 s");
            let filled = routes.fill(slot, batch, rows, usize::MAX);
            if filled.records.is_empty() {
                slot.arrived.wait(Duration::from_millis(10));
            } else {
                quiet_since = Instant::now();
                read.extend(filled.records);
            }
        }
        read
    }

    /// Fills `slot` until `n` records are read, a batch's rows at most each fill.
    fn fill_n(routes: &Routes, slot: &Arc<Slot>, batch: BatchId, n: usize) -> Vec<SourceRecord> {
        let mut read = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while read.len() < n {
            assert!(Instant::now() < deadline, "read {} of {n}", read.len());
            let filled = routes.fill(slot, batch, n - read.len(), usize::MAX);
            if filled.records.is_empty() {
                slot.arrived.wait(Duration::from_millis(100));
            }
            read.extend(filled.records);
        }
        read
    }

    /// What `slot`'s fill queues hold: what librdkafka fetched for it and no fill has taken.
    fn queued(slot: &Arc<Slot>) -> usize {
        slot.fill_queues()
            .iter()
            .map(|s| {
                let queue = s.queue.lock();
                // SAFETY: the handle is live while its fill queue's lock is held.
                queue
                    .handle
                    .as_ref()
                    .map_or(0, |q| unsafe { bindings::rd_kafka_queue_length(q.0.as_ptr()) })
            })
            .sum()
    }

    fn offsets(records: &[SourceRecord]) -> Vec<i64> {
        records.iter().map(|r| r.int("__source.offset").unwrap()).collect()
    }

    /// An assigned partition forwards its records to its source's fill queue; that wakes the source's fillers, and a
    /// fill takes them into its batch and records what the batch read. Records left on the consumer's queue would never
    /// reach a fill.
    #[test]
    fn an_assigned_partition_forwards_to_its_fill_queue_and_a_fill_reads_it() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 4));
        let woken = Arc::new(Wake::default());
        let wake = Arc::clone(&woken);
        let _ = slot.fillers.set(Box::new(move || wake.wake()));
        let (_mock, routes, _consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));

        assert_eq!(slot.fill_queues().len(), 4, "one fill queue for each filling thread");
        woken.wait(Duration::from_secs(30));
        let read = fill_n(&routes, &slot, 9, 3);
        assert_eq!(offsets(&read), [0, 1, 2]);
        let mut held = slot.offsets.lock();
        assert_eq!(held.waiting(), 0);
        let through = held.done(&[9]);
        assert_eq!(
            through.get(&TopicPartition::new(Arc::from("a"), 0)),
            Some(&2),
            "the batch commits what it read"
        );
        drop(held);
        routes.close_queues();
    }

    /// Records nobody fills stay in the librdkafka queue behind a fill queue, which librdkafka keeps and fetches no more past its bound;
    /// once filled, every record is read once, in order.
    #[test]
    fn what_nobody_fills_stays_queued_and_is_read_once_in_order() {
        const N: usize = 300;
        let mut source = config(&["a"]);
        source.fetch_bytes = 1 << 20;
        let slot = Arc::new(Slot::new(&source, 0, 1));
        let (_mock, routes, _consumer) = client_on(&["a"], N, 10_000, std::slice::from_ref(&slot));

        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) == 0 {
            assert!(Instant::now() < deadline, "librdkafka fetched nothing");
            std::thread::sleep(Duration::from_millis(10));
        }
        let read = fill_n(&routes, &slot, 1, N);
        assert_eq!(
            offsets(&read),
            (0..N as i64).collect::<Vec<_>>(),
            "every record once, in order"
        );
        routes.close_queues();
    }

    /// A fill takes a batch's rows at most, and the first record past the batch's bytes ends it, though the first
    /// record always goes in. What it took and did not put in the batch is the next fill's first.
    #[test]
    fn a_fill_stops_at_a_batchs_rows_and_bytes_and_the_next_reads_on() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        let (_mock, routes, _consumer) = client_on(&["a"], 10, 100, std::slice::from_ref(&slot));
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) < 10 {
            assert!(Instant::now() < deadline, "librdkafka fetched {} of 10", queued(&slot));
            std::thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(
            offsets(&routes.fill(&slot, 1, 3, usize::MAX).records),
            [0, 1, 2],
            "a batch's rows"
        );
        assert_eq!(
            offsets(&routes.fill(&slot, 2, 10, 250).records),
            [3, 4],
            "a batch's bytes"
        );
        assert_eq!(
            offsets(&routes.fill(&slot, 3, 10, 1).records),
            [5],
            "the first goes in however large"
        );
        assert_eq!(
            slot.left(),
            4,
            "what the fills took past their batches waits in the fill queue"
        );
        assert_eq!(offsets(&routes.fill(&slot, 4, 10, usize::MAX).records), [6, 7, 8, 9]);
        assert_eq!(slot.left(), 0);
        routes.close_queues();
    }

    /// A fill that leaves records behind wakes another filler; one that takes everything wakes nobody.
    #[test]
    fn a_fill_that_leaves_records_wakes_another_filler() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        let wakes = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&wakes);
        let _ = slot.fillers.set(Box::new(move || {
            count.fetch_add(1, Ordering::AcqRel);
        }));
        let (_mock, routes, _consumer) = client_on(&["a"], 4, 1, std::slice::from_ref(&slot));
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) < 4 {
            assert!(Instant::now() < deadline, "librdkafka fetched {} of 4", queued(&slot));
            std::thread::sleep(Duration::from_millis(10));
        }

        let before = wakes.load(Ordering::Acquire);
        routes.fill(&slot, 1, 2, usize::MAX);
        assert_eq!(wakes.load(Ordering::Acquire), before + 1, "two remain");
        routes.fill(&slot, 2, 10, usize::MAX);
        assert_eq!(wakes.load(Ordering::Acquire), before + 1, "nothing remains");
        routes.close_queues();
    }

    /// Fills on many threads read each record once, each batch in its partition's order, and a partition's batches
    /// commit in order.
    #[test]
    fn fills_on_many_threads_read_each_record_once_in_order() {
        const N: usize = 2_000;
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 4));
        let (_mock, routes, _consumer) = client_on(&["a"], N, 10, std::slice::from_ref(&slot));

        let next = AtomicU64::new(1);
        let read = Mutex::new(Vec::new());
        let deadline = Instant::now() + Duration::from_secs(30);
        std::thread::scope(|threads| {
            for _ in 0..4 {
                threads.spawn(|| {
                    while read
                        .lock()
                        .iter()
                        .map(|(_, r): &(BatchId, Vec<i64>)| r.len())
                        .sum::<usize>()
                        < N
                    {
                        assert!(Instant::now() < deadline, "still filling after 30 s");
                        let batch = next.fetch_add(1, Ordering::AcqRel);
                        let filled = routes.fill(&slot, batch, 50, usize::MAX);
                        if !filled.records.is_empty() {
                            read.lock().push((batch, offsets(&filled.records)));
                        }
                    }
                });
            }
        });
        let read = read.into_inner();
        for (_, batch) in &read {
            assert!(batch.is_sorted(), "a batch reads its partition in order: {batch:?}");
        }
        let mut all: Vec<i64> = read.iter().flat_map(|(_, b)| b.iter().copied()).collect();
        all.sort();
        assert_eq!(all, (0..N as i64).collect::<Vec<_>>(), "every record once");
        // Done in the opposite order to how they read: the partition commits through each only once those before it
        // are done.
        let mut by_offset = read.clone();
        by_offset.sort_by_key(|(_, b)| b[0]);
        let ids: Vec<BatchId> = by_offset.iter().map(|(id, _)| *id).collect();
        let mut held = slot.offsets.lock();
        assert!(held.done(&ids[1..]).is_empty(), "nothing commits past the first batch");
        let through = held.done(&ids[..1]);
        assert_eq!(
            through.get(&TopicPartition::new(Arc::from("a"), 0)),
            Some(&(N as i64 - 1))
        );
        drop(held);
        routes.close_queues();
    }

    /// How long a revoke is shown to wait on a fill in progress.
    const FILL_HELD: Duration = Duration::from_millis(200);

    /// A revoke waits out a fill of the partition in progress, then forgets what every batch read of it and what the
    /// fill queue left of it: nothing read before the revoke commits.
    #[test]
    fn a_revoke_waits_out_a_fill_and_forgets_what_was_read() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        let (_mock, routes, consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) < 3 {
            assert!(Instant::now() < deadline, "librdkafka fetched {} of 3", queued(&slot));
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            routes.fill(&slot, 1, 10, 1).records.len(),
            1,
            "the batch's bytes stop the fill"
        );
        assert_eq!(slot.left(), 2);

        let fill_queue = Arc::clone(&slot.fill_queues()[0]);
        let filling = fill_queue.queue.lock();
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("a", 0);
        std::thread::scope(|threads| {
            let revoke = threads.spawn(|| {
                consumer.incremental_unassign(&revoked).unwrap();
                routes.revoked(&revoked);
            });
            std::thread::sleep(FILL_HELD);
            assert!(!revoke.is_finished(), "the revoke waits for the fill");
            drop(filling);
        });
        assert!(slot.offsets.lock().is_empty(), "what the batch read commits nothing");
        assert_eq!(slot.left(), 0, "what the fill queue held is the new owner's");
        assert!(!slot.lock().owned.contains(&("a".to_string(), 0)));
        assert!(
            routes.fill(&slot, 2, 10, usize::MAX).records.is_empty(),
            "nothing is read of it"
        );
        routes.close_queues();
    }

    /// A fill in progress on one source holds up no fill of another on the same client.
    #[test]
    fn a_fill_of_one_source_holds_up_no_other() {
        let (one, other) = (
            Arc::new(Slot::new(&config(&["a"]), 0, 1)),
            Arc::new(Slot::new(&config(&["b"]), 1, 1)),
        );
        let (_mock, routes, _consumer) = client_on(&["a", "b"], 3, 1, &[Arc::clone(&one), Arc::clone(&other)]);

        let fill_queues = one.fill_queues();
        let filling = fill_queues[0].queue.lock();
        assert_eq!(fill_n(&routes, &other, 1, 3).len(), 3);
        assert!(
            routes.fill(&one, 2, 10, usize::MAX).records.is_empty(),
            "a fill queue being filled is passed over"
        );
        drop(filling);
        routes.close_queues();
    }

    /// A source blocked, keeping its membership, settling or refused fills nothing; what its fill queues hold waits.
    #[test]
    fn a_source_that_holds_fills_nothing() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        let (_mock, routes, _consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) < 3 {
            assert!(Instant::now() < deadline, "librdkafka fetched {} of 3", queued(&slot));
            std::thread::sleep(Duration::from_millis(10));
        }
        let holds: [fn(&mut SlotState, bool); 3] =
            [|s, on| s.blocked = on, |s, on| s.keeping = on, |s, on| s.settling = on];
        for hold in holds {
            hold(&mut slot.lock(), true);
            assert!(routes.fill(&slot, 1, 10, usize::MAX).records.is_empty());
            hold(&mut slot.lock(), false);
        }
        slot.lock().fatal = Some(KafkaError::Canceled);
        assert!(
            routes.fill(&slot, 1, 10, usize::MAX).records.is_empty(),
            "a failed client"
        );
        slot.lock().fatal = None;
        assert_eq!(
            fill_n(&routes, &slot, 1, 3).len(),
            3,
            "what waited is read once the source reads again"
        );
        routes.close_queues();
    }

    /// A record from a partition not yet placed is dropped: it is not where the partition starts.
    #[test]
    fn a_record_from_an_unplaced_partition_is_dropped() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        slot.lock().unplaced.insert(("a".to_string(), 0));
        let (_mock, routes, _consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));
        assert!(fill_all(&routes, &slot, 1, 10, QUIET).is_empty());
        assert!(slot.offsets.lock().is_empty(), "nothing read, nothing to commit");
        routes.close_queues();
    }

    /// A partition whose lag cannot be measured is logged at warn as it begins and while it lasts, and once it is
    /// measured again.
    #[test]
    fn lag_that_cannot_be_measured_is_logged_until_it_is() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let slot = Arc::new(Slot::new(&config(&["a", "b"]), 0, 1));
        let (mock, routes, consumer) = client_on(&["a", "b"], 3, 1, std::slice::from_ref(&slot));
        assert_eq!(fill_n(&routes, &slot, 3, 6).len(), 6);
        let mut unmeasured = crate::logs::Relog::new();
        let mut measure = |age: bool| {
            if age {
                unmeasured.age();
            }
            crate::logs::tried(|| measure_lag(&consumer, &routes, &|| false, &|| (), &mut unmeasured))
        };
        let unread = |tries| [("lag_unmeasured".to_string(), Some(tries))];
        let refused = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 20];
        mock.request_errors(RDKafkaApiKey::ListOffsets, &refused);
        assert_eq!(measure(false), unread(1));
        assert_eq!(measure(false), [], "logged already");
        assert_eq!(
            measure(true),
            unread(2),
            "a round is one try, however many partitions fail in it"
        );
        mock.clear_request_errors(RDKafkaApiKey::ListOffsets);
        assert_eq!(measure(false), [("lag_measured_again".to_string(), None)]);
        mock.request_errors(RDKafkaApiKey::ListOffsets, &refused);
        assert_eq!(measure(false), unread(1));
        consumer.unassign().unwrap();
        assert_eq!(measure(false), [], "with no partition left nothing is measured");
        routes.close_queues();
    }

    /// A partition the reader places while a fill runs is read: the source's state, not the fill's view, decides that a
    /// record goes unread.
    #[test]
    fn a_partition_placed_while_a_fill_runs_is_read() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        slot.lock().unplaced.insert(("a".to_string(), 0));
        let (_mock, _routes, _consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) < 3 {
            assert!(Instant::now() < deadline, "librdkafka fetched {} of 3", queued(&slot));
            std::thread::sleep(Duration::from_millis(10));
        }
        let view = slot.view().expect("a view");
        slot.lock().unplaced.clear();
        let mut out = Batch {
            records: crate::io::RecordChunkBuilder::new(crate::io::kafka::FIELDS, 0),
            headers: Vec::new(),
            rows: 0,
            bytes: 0,
            more: false,
            ask: None,
            exhausted: Vec::new(),
            taken: 0,
        };
        let read = fill_from(
            &mut slot.fill_queues()[0].queue.lock(),
            &slot,
            &view,
            &mut out,
            10,
            usize::MAX,
        );
        assert_eq!(out.rows, 3);
        assert_eq!(read, [(TopicPartition::new(Arc::from("a"), 0), 2)]);
    }

    /// A record stamped at or past the source's stop ends its partition: it and those after it are dropped, the
    /// partition is marked at its stop, once, and the reader is asked to pause it.
    #[test]
    fn a_record_at_the_stop_ends_its_partition_and_asks_the_reader_to_pause_it() {
        let mut source = config(&["a"]);
        source.stop = Some(StopPosition::Timestamp(3));
        let slot = Arc::new(Slot::new(&source, 0, 1));
        let (_mock, routes, _consumer) = client_on(&["a"], 5, 1, std::slice::from_ref(&slot));

        let read = fill_n(&routes, &slot, 1, 2);
        assert_eq!(offsets(&read), [0, 1], "stamped 1 and 2 ms, before the stop");
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut served = false;
        while !slot.lock().exhausted.contains(&("a".to_string(), 0)) {
            assert!(Instant::now() < deadline, "the partition never reached its stop");
            let filled = routes.fill(&slot, 2, 10, usize::MAX);
            assert!(filled.records.is_empty(), "nothing at or past the stop is read");
            served |= filled.serve;
        }
        assert!(served, "the reader is asked to pause it");
        assert!(slot.lock().resync);
        let filled = routes.fill(&slot, 3, 10, usize::MAX);
        assert!(filled.records.is_empty() && !filled.serve, "asked once");
        routes.close_queues();
    }

    /// A record naming an Avro schema the reader has yet to ask for stops its fill queue's fills, and the reader is
    /// asked once to ask the registry. Once the schema is held, the record and those behind it are read.
    #[test]
    fn a_record_naming_an_unasked_schema_waits_for_the_reader_to_ask() {
        let id = crate::io::avro::SchemaId::new(7);
        let framed = |n: u8| [&[0, 0, 0, 0, 7][..], &[n]].concat();
        let mut slot = Slot::new(&config(&["a"]), 0, 1);
        let writers = Arc::new(crate::io::avro::Writers::default());
        slot.writers = Some(Arc::clone(&writers));
        let slot = Arc::new(slot);
        let (_mock, routes, _consumer) = client_with(&["a"], &[framed(1), framed(2)], std::slice::from_ref(&slot));

        let deadline = Instant::now() + Duration::from_secs(30);
        let filled = loop {
            assert!(Instant::now() < deadline, "the schema was never asked for");
            let filled = routes.fill(&slot, 1, 10, usize::MAX);
            if filled.serve {
                break filled;
            }
            slot.arrived.wait(Duration::from_millis(10));
        };
        assert!(filled.records.is_empty(), "the record waits for its schema");
        assert_eq!(slot.lock().asks, [id]);
        let again = routes.fill(&slot, 2, 10, usize::MAX);
        assert!(again.records.is_empty() && !again.serve, "asked once");

        writers.insert(id, Err("refused".to_string()));
        assert_eq!(
            offsets(&fill_n(&routes, &slot, 3, 2)),
            [0, 1],
            "read once the schema is held"
        );
        routes.close_queues();
    }

    /// A fill copies each record's headers while they are asked for, and not before.
    #[test]
    fn a_fill_copies_headers_while_they_are_asked_for() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        let (_mock, routes, _consumer) = client_on(&["a"], 2, 1, std::slice::from_ref(&slot));
        let first = fill_n(&routes, &slot, 1, 1);
        assert!(!first[0].has("__source.headers"));
        slot.lock().keep_headers = true;
        let second = fill_n(&routes, &slot, 2, 1);
        let mut headers = Vec::new();
        crate::io::chunk::text_object(&mut headers, [("h", &b"v"[..])].into_iter());
        let kept = second[0].chunk.source_column("__source.headers").unwrap();
        assert_eq!(
            kept.column.constant_value(),
            Some(&crate::core::column::Scalar::Variant(
                crate::core::variant::EncodedBuf::check(headers)
            ))
        );
        routes.close_queues();
    }

    /// Headers a fill copies count toward its batch's bytes as the payload does.
    #[test]
    fn headers_kept_count_toward_a_batchs_bytes() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0, 1));
        slot.lock().keep_headers = true;
        let (_mock, routes, _consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) < 3 {
            assert!(Instant::now() < deadline, "librdkafka fetched {} of 3", queued(&slot));
            std::thread::sleep(Duration::from_millis(10));
        }
        // Each record is a 1-byte payload and a 2-byte header: the second would take the batch to 6 bytes.
        assert_eq!(routes.fill(&slot, 1, 10, 5).records.len(), 1);
    }

    /// A partition always forwards to the same fill queue, one of the source's, and a topic's partitions take each
    /// fill queue in turn.
    #[test]
    fn a_partition_always_forwards_to_the_same_fill_queue() {
        for fill_queues in [1, 4, 64] {
            for partition in 0..100 {
                let at = Slot::queue_of(fill_queues, "orders", partition);
                assert!(at < fill_queues);
                assert_eq!(at, Slot::queue_of(fill_queues, "orders", partition));
            }
        }
        for (fill_queues, partitions) in [(4, 100), (64, 64), (64, 130)] {
            let mut each = vec![0; fill_queues];
            for p in 0..partitions {
                each[Slot::queue_of(fill_queues, "orders", p)] += 1;
            }
            let (least, most) = (each.iter().min().unwrap(), each.iter().max().unwrap());
            assert!(
                most - least <= 1,
                "a topic's partitions spread evenly over the fill queues: {each:?}"
            );
        }
    }

    /// What librdkafka's statistics say of each broker: its node id (-1 for a broker known only from the bootstrap
    /// list) and the bytes received from it.
    fn statistics(brokers: &[(i32, u64)]) -> rdkafka::Statistics {
        rdkafka::Statistics {
            brokers: brokers
                .iter()
                .enumerate()
                .map(|(i, &(nodeid, rxbytes))| {
                    let broker = rdkafka::statistics::Broker {
                        nodeid,
                        rxbytes,
                        ..Default::default()
                    };
                    (format!("b{i}"), broker)
                })
                .collect(),
            ..Default::default()
        }
    }

    fn routes_naming(named: usize) -> Routes {
        Routes(Arc::new(RoutesInner {
            sizing: Mutex::new(ClientSizing {
                brokers: named,
                ..ClientSizing::default()
            }),
            ..RoutesInner::default()
        }))
    }

    #[test]
    fn records_taking_more_than_fetch_expansion_per_byte_received_raise_the_warning_until_they_take_less() {
        let routes = routes_naming(1);
        let fetched = EXPANSION_SAMPLE_BYTES;
        routes
            .0
            .taken
            .store(fetched * FETCH_EXPANSION as u64, Ordering::Relaxed);
        routes.stats(statistics(&[(1, fetched)]));
        assert_eq!(
            routes.0.expansion.lock().over.why(),
            None,
            "no warning at the expansion memory is sized for"
        );

        routes
            .0
            .taken
            .fetch_add(fetched * FETCH_EXPANSION as u64 + 1, Ordering::Relaxed);
        routes.stats(statistics(&[(1, 2 * fetched)]));
        assert!(routes.0.expansion.lock().over.why().is_some(), "a warning past it");

        routes.0.taken.fetch_add(fetched, Ordering::Relaxed);
        routes.stats(statistics(&[(1, 3 * fetched)]));
        assert_eq!(routes.0.expansion.lock().over.why(), None, "no warning back within it");
    }

    #[test]
    fn a_broker_leaving_the_statistics_raises_no_expansion_warning() {
        let routes = routes_naming(2);
        let fetched = EXPANSION_SAMPLE_BYTES;
        routes.0.taken.store(fetched, Ordering::Relaxed);
        routes.stats(statistics(&[(1, fetched), (2, fetched)]));
        routes
            .0
            .taken
            .fetch_add(fetched * FETCH_EXPANSION as u64, Ordering::Relaxed);
        routes.stats(statistics(&[(1, fetched)]));
        assert_eq!(
            routes.0.expansion.lock().over.why(),
            None,
            "no warning when a broker leaves and the received total drops"
        );
        assert_eq!(routes.0.expansion.lock().received, fetched);
    }

    #[test]
    fn too_few_bytes_received_raise_no_expansion_warning() {
        let routes = routes_naming(1);
        routes.0.taken.store(u64::MAX / 2, Ordering::Relaxed);
        routes.stats(statistics(&[(1, EXPANSION_SAMPLE_BYTES - 1)]));
        assert_eq!(routes.0.expansion.lock().over.why(), None);
    }

    #[test]
    fn brokers_learned_beyond_the_named_raise_the_warning_and_the_named_are_not_counted() {
        let routes = routes_naming(2);
        routes.stats(statistics(&[(-1, 0), (-1, 0), (1, 0), (2, 0)]));
        assert_eq!(routes.0.expansion.lock().unnamed.why(), None);
        routes.stats(statistics(&[(-1, 0), (-1, 0), (1, 0), (2, 0), (3, 0)]));
        assert!(routes.0.expansion.lock().unnamed.why().is_some());
    }

    #[test]
    fn records_taking_more_than_the_client_is_sized_for_resize_it() {
        let routes = Routes(Arc::new(RoutesInner {
            sizing: Mutex::new(ClientSizing {
                fetch_bytes: 240 << 20,
                ..ClientSizing::default()
            }),
            ..RoutesInner::default()
        }));
        let fetched = EXPANSION_SAMPLE_BYTES;
        routes.0.taken.store(fetched * 20, Ordering::Relaxed);
        routes.stats(statistics(&[(1, fetched)]));
        assert_eq!(routes.resize_due(), Some(25), "a quarter more than the 20 measured");
        assert_eq!(
            routes.0.expansion.lock().over.why(),
            None,
            "no warning, since a resize holds them"
        );
    }

    fn resizing_config() -> KafkaSourceConfig {
        KafkaSourceConfig {
            fetch_bytes: 240 << 20,
            member: Some("a-member".to_string()),
            ..config(&["a-topic"])
        }
    }

    /// The case a resize must not lose records in: `start: latest` and nothing committed yet, where a consumer
    /// built again with no commit to read on from would start at the end. Partition 1 hands nothing over before the
    /// resize.
    #[test]
    fn a_resized_client_reads_on_from_what_its_source_committed() {
        use super::super::tests::produce_to;
        let topic = "resize-topic";
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, 2, 1).unwrap();
        let config = KafkaSourceConfig {
            brokers: mock.bootstrap_servers(),
            group_id: "resize-group".to_string(),
            topics: vec![topic.to_string()],
            start: StartPosition::Latest,
            // The mock broker hands the rebuilt consumer its partitions only once the old member's session lapses.
            props: crate::io::settings::KafkaProps {
                literal: vec![("session.timeout.ms".to_string(), "6000".to_string())],
                credentials: vec![],
            },
            ..resizing_config()
        };
        let clients = Arc::new(Clients::default());
        let mut source = super::super::KafkaSource::open(&config, None, &Default::default(), &clients).unwrap();
        let client = Arc::clone(&source.client);
        let mut polled = Vec::new();
        let poll = |source: &mut super::super::KafkaSource, polled: &mut Vec<crate::io::BatchId>| {
            let batch = crate::io::next_batch_id();
            polled.push(batch);
            crate::io::Source::poll_batch(source, batch, 100, 1 << 20, Duration::from_millis(100)).unwrap()
        };
        // A consumer built again joins the group anew, which takes the mock broker a while.
        let deadline = Instant::now() + Duration::from_secs(90);
        // Placed at the end once the client first fetches: records produced before then are not read.
        let mut handed = Vec::new();
        while handed.is_empty() {
            assert!(Instant::now() < deadline, "never read");
            produce_to(&mock, topic, 0, 1);
            handed.extend(
                poll(&mut source, &mut polled)
                    .into_iter()
                    .map(|r| r.int("__source.offset").unwrap()),
            );
        }
        let first = handed[0];
        produce_to(&mock, topic, 0, 4);
        while handed.len() < 5 {
            assert!(Instant::now() < deadline, "handed over {} of 5", handed.len());
            handed.extend(
                poll(&mut source, &mut polled)
                    .into_iter()
                    .map(|r| r.int("__source.offset").unwrap()),
            );
        }

        let old = Arc::downgrade(&client.consumer());
        client.routes.0.resize.store(25, Ordering::Relaxed);
        client.routes.settle_if_due(&old.upgrade().unwrap());
        produce_to(&mock, topic, 0, 5);
        produce_to(&mock, topic, 1, 3);
        assert!(
            poll(&mut source, &mut polled).is_empty(),
            "a settling source hands nothing over"
        );
        assert!(
            old.upgrade().is_some(),
            "the consumer stays while what was handed over is uncommitted"
        );

        let read: Vec<crate::io::BatchId> = std::mem::take(&mut polled);
        crate::io::Source::commit(&mut source, &read).unwrap();
        assert!(
            old.upgrade().is_none(),
            "the consumer closed once a commit covered what was handed over"
        );
        assert_eq!(client.routes.sizing().expansion, 25);
        assert!(
            client.routes.0.queues.lock().is_some(),
            "the new consumer's partitions deliver to the client's own queue"
        );
        let (_, high) = client
            .consumer()
            .fetch_watermarks(topic, 0, Duration::from_secs(10))
            .unwrap();
        let mut other = Vec::new();
        while handed.last() < Some(&(high - 1)) || other.len() < 3 {
            assert!(
                Instant::now() < deadline,
                "handed over {handed:?} to {high}, and {other:?}"
            );
            for r in poll(&mut source, &mut polled) {
                match r.int("__source.partition").unwrap() {
                    0 => handed.push(r.int("__source.offset").unwrap()),
                    _ => other.push(r.int("__source.offset").unwrap()),
                }
            }
        }
        assert_eq!(
            handed,
            (first..high).collect::<Vec<i64>>(),
            "every record once, in order"
        );
        assert_eq!(
            other,
            vec![0, 1, 2],
            "a partition that handed nothing over reads on from where it was placed"
        );
        let second = super::super::KafkaSource::open(&config, None, &Default::default(), &clients).unwrap();
        assert!(
            Arc::ptr_eq(&second.client, &client),
            "a source opened later attaches to the resized client"
        );
    }

    /// Asked to read again, a source reads on from what it committed, in the group all the while: what it had read past
    /// that comes again, and nothing it read before commits.
    #[test]
    fn a_source_asked_to_read_again_reads_on_from_its_commit() {
        use super::super::tests::produce_to;
        use crate::io::Source;
        let topic = "again-topic";
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        mock.create_topic(topic, 1, 1).unwrap();
        produce_to(&mock, topic, 0, 6);
        let config = KafkaSourceConfig {
            brokers: mock.bootstrap_servers(),
            group_id: "again-group".to_string(),
            topics: vec![topic.to_string()],
            start: StartPosition::Earliest,
            ..config(&[topic])
        };
        let mut source =
            super::super::KafkaSource::open(&config, None, &Default::default(), &Arc::new(Clients::default())).unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let read = |source: &mut super::super::KafkaSource, rows: usize| {
            let (mut offsets, mut batches) = (Vec::new(), Vec::new());
            while offsets.len() < rows {
                assert!(Instant::now() < deadline, "read {offsets:?} of {rows}");
                let batch = crate::io::next_batch_id();
                let polled = source.poll_batch(batch, rows - offsets.len(), 1 << 20, Duration::from_millis(100));
                offsets.extend(polled.unwrap().iter().map(|r| r.int("__source.offset").unwrap()));
                batches.push(batch);
            }
            (offsets, batches)
        };
        let (first, committed) = read(&mut source, 2);
        assert_eq!(first, [0, 1]);
        source.commit(&committed).unwrap();
        // The commit is answered by the client's thread, and what is read again starts at the last to land.
        while source.slot.lock().commit_results.is_empty() {
            assert!(Instant::now() < deadline, "the commit was never answered");
            std::thread::sleep(Duration::from_millis(10));
        }
        let (second, given_up) = read(&mut source, 3);
        assert_eq!(second, [2, 3, 4]);

        let owned = source.assigned_partitions();
        source.block().unwrap();
        assert_eq!(
            source.read_again(&[(given_up[0], 3)]).unwrap(),
            crate::io::GivenBack::Lost(0)
        );
        assert_eq!(source.assigned_partitions(), owned, "it stays in the group");
        source.commit(&given_up).unwrap();
        source.release().unwrap();
        assert_eq!(read(&mut source, 4).0, [2, 3, 4, 5]);
    }

    /// A revoke leaves nothing of the partition uncommitted, so a resize does not wait on it.
    #[test]
    fn a_revoke_leaves_nothing_for_a_resize_to_wait_on() {
        let source = super::super::KafkaSource::open(
            &resizing_config(),
            None,
            &Default::default(),
            &Arc::new(Clients::default()),
        )
        .unwrap();
        source
            .slot
            .offsets
            .lock()
            .hold(1, &[(TopicPartition::new(Arc::from("a-topic"), 0), 4)]);
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("a-topic", 0);
        source.client.routes.revoked(&revoked);
        assert!(source.slot.offsets.lock().is_empty());
    }

    #[test]
    fn a_refused_source_stays_refused_across_a_resize() {
        let clients = Arc::new(Clients::default());
        let mut first =
            super::super::KafkaSource::open(&resizing_config(), None, &Default::default(), &clients).unwrap();
        let mut second =
            super::super::KafkaSource::open(&resizing_config(), None, &Default::default(), &clients).unwrap();
        assert!(second.slot.lock().refused.is_some());
        let client = Arc::clone(&first.client);
        client.routes.0.resize.store(25, Ordering::Relaxed);
        client.routes.settle_if_due(&client.consumer());

        let _ = crate::io::Source::poll_batch(&mut second, 1, 10, 1_000_000, Duration::ZERO);
        crate::io::Source::poll_batch(&mut first, 2, 10, 1_000_000, Duration::ZERO).unwrap();
        assert_eq!(client.routes.resize_due(), None, "resized once both settled");
        assert!(first.slot.lock().refused.is_none());
        assert!(
            second.slot.lock().refused.is_some(),
            "the source refused before is the one refused after"
        );
    }

    #[test]
    fn a_failed_assign_is_logged() {
        // A consumer without a `group.id` has every assign refused, which gives the test the failed assign it needs.
        let consumer: BaseConsumer<Routes> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:9")
            .create_with_context(Routes::default())
            .unwrap();
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition("t", 0);
        let said = crate::logs::said(|| {
            consumer.context().rebalance(
                &consumer,
                bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS,
                &mut tpl,
            );
        });
        let failed = said.iter().find(|(_, _, name, _)| name == "assign_failed");
        let (level, _, _, fields) = failed.expect("the failed assign is logged");
        assert_eq!(*level, crate::logs::Level::WARN);
        assert!(
            fields.iter().any(|(k, v)| k == "error" && v.contains("Unknown group")),
            "with librdkafka's reason: {fields:?}"
        );
    }
}
