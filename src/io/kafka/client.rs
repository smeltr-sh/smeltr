//! The consumer a deployment's Kafka sources share: one librdkafka client for every source whose client
//! configuration is the same, polled on one thread that serves the group, and each assigned partition's records taken
//! into its source's inbox by the source's fillers.
//!
//! ```mermaid
//! flowchart LR
//!   P1[source 1's partitions] -->|each its own queue| F1[fillers: reader 1, idle transform threads]
//!   PN[source N's partitions] -->|each its own queue| FN[fillers: reader N, idle transform threads]
//!   F1 --> I1[inbox of source 1] --> R1[reader 1]
//!   FN --> IN[inbox of source N] --> RN[reader N]
//!   C[consumer's queue: rebalances, commits, errors] -->|poll| T[client thread]
//!   R1 & RN -->|commit, place, pause| T
//! ```
//!
//! Every partition a source reads delivers its records to a queue of its own ([`PartitionQueue`]). A filler takes a
//! batch at a time (`rd_kafka_consume_batch_queue`), so librdkafka takes its per-poll locks once a batch rather than
//! once a record. One filler at a time takes from a partition, so its records reach the inbox in offset order, and
//! fillers of different partitions take from them side by side. A partition's queue going from empty to
//! holding records wakes its source's fillers. Rebalances stay on the consumer's queue, which the client thread polls.
//!
//! One client has one `group.id`, so sources share a client only when they share a group, brokers, TLS,
//! properties, `fetchBytes` and whether a fresh partition starts at the earliest or the latest record. Topics, the
//! start a source places a fresh partition at, and its stop are each source's own. Two sources may not read one
//! topic in one group: the group would split its partitions between them.
//!
//! A source whose inbox is full is not filled: its partitions' queues fill to librdkafka's bound, and librdkafka stops
//! fetching them and keeps what it fetched. A source's partitions are paused while it is blocked, while it keeps its
//! membership, while it settles, while a partition waits to be placed, and while a partition is at its stop.
//! [`Slot::sync`] is the one place that decides.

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
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Headers, Message};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use regex::Regex;

use crate::io::batch_wait::BatchWait;
use crate::io::secrets::HeldSecrets;
use crate::io::settings::{KafkaSourceConfig, StartPosition, Tls};
use crate::io::{IoError, PartitionLag, SourceRecord, TopicPartition};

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
        let client_config = client_config(config, tls, secrets)?;
        let key: Vec<(String, String)> = client_config
            .config_map()
            .into_keys()
            // `config_map` masks secrets, and two sources that differ only in a password are two identities.
            .map(|k| (k.to_string(), client_config.get(k).unwrap_or_default().to_string()))
            .collect();
        let slot = Arc::new(Slot::new(config, self.attached.fetch_add(1, Ordering::Relaxed)));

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
                let client = Client::start(client_config, config, Arc::downgrade(self))?;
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
        // The client's queue, before its records are routed to each source's inbox. Its bounds count payloads and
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
) -> Result<ClientConfig, IoError> {
    let mut client_config = ClientConfig::new();
    set_sizing(&mut client_config, ClientSizing::of(config));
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
        clients: Weak<Clients>,
    ) -> Result<Arc<Client>, IoError> {
        let routes = Routes(Arc::new(RoutesInner {
            group: config.group_id.clone(),
            brokers: config.brokers.clone(),
            sizing: Mutex::new(ClientSizing::of(config)),
            ..RoutesInner::default()
        }));
        let ticket = super::kerberos::hold(&client_config)?;
        let mut consumer: BaseConsumer<Routes> = client_config.create_with_context(routes.clone())?;
        let queues = routes.open_queues(&mut consumer);
        let consumer = Arc::new(consumer);
        let engine = Engine::start(&consumer, queues, &routes, &clients)?;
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

/// The client thread: polls the consumer, routes each record, and keeps the subscription to what its sources read.
fn run(consumer: &BaseConsumer<Routes>, routes: &Routes, stop: &AtomicBool, clients: &Weak<Clients>) {
    let mut cluster_known = false;
    let mut stalls_checked = Instant::now();
    // A poll failing: said once per change and on the interval, not per poll.
    let mut polling = crate::logs::Relog::default();
    while !stop.load(Ordering::Relaxed) {
        routes.resubscribe_if_due(consumer);
        routes.refetch_if_due(consumer);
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
        // A pass takes only what librdkafka already holds, until a source's inbox would be full, so a reader is handed
        // a fetch's records together rather than its first few; a batch's rows also end the pass, so records arriving
        // as fast as they are drained still reach the reader. The consumer's queue goes first: its events, and the
        // records of a partition with no queue of its own.
        let mut drain = Drain::new(routes);
        let (mut more, full, fatal) = loop {
            match consumer.poll(Duration::ZERO) {
                // Nothing held, or an event the client handled on the way: a rebalance, a commit's answer, an error.
                None => break (routes.events_held(), false, None),
                Some(Ok(msg)) => {
                    let full = drain.push(&msg);
                    if full || drain.rows >= crate::worker::deploy::TICK_MAX_ROWS {
                        break (true, full, None);
                    }
                }
                // The client instance is unusable: every source on it says so on its next poll.
                Some(Err(KafkaError::MessageConsumptionFatal(code))) => break (false, false, Some(code)),
                // Any other consumption error is transient (the client reconnects underneath), or says a partition
                // is caught up.
                Some(Err(KafkaError::MessageConsumption(_) | KafkaError::PartitionEOF(_))) => {}
                Some(Err(e)) => {
                    if let Some(error) = polling.fail_due(e.to_string()) {
                        tracing::warn!(name: "poll_failed", target: "sources", group = %routes.group(), error, "a source could not read from Kafka; trying again");
                    }
                }
            }
        };
        if fatal.is_none() && !full && drain.rows < crate::worker::deploy::TICK_MAX_ROWS {
            more |= routes.take_fetched(&mut drain);
        }
        for slot in drain.hand_off() {
            slot.arrived.notify_all();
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

/// Partition queues opened for each source and not yet filled from (`Routes::deliver_to_own_queue`).
type Opened = Vec<(Arc<Slot>, Vec<Arc<PartitionQueue>>)>;

/// One assigned partition of a source, delivering its records to a queue of its own, which the source's fillers take
/// from (`Routes::fill`). librdkafka stops fetching a partition once its queue holds its bound, so while the source's
/// inbox is full and nothing takes from the queue, librdkafka keeps what it fetched.
pub(super) struct PartitionQueue {
    topic: String,
    partition: i32,
    /// Held for a whole fill, so one filler at a time takes from the partition and its records reach the inbox in
    /// offset order. `None` once the group takes the partition back or the client closes.
    queue: Mutex<Option<QueueHandle>>,
}

impl PartitionQueue {
    /// Takes `topic`'s `partition` off the consumer's queue and has it wake `slot`'s fillers when it goes from empty to
    /// holding records.
    fn open(rk: *mut bindings::rd_kafka_t, topic: &str, partition: i32, slot: &Arc<Slot>) -> Option<PartitionQueue> {
        let name = CString::new(topic).ok()?;
        // SAFETY: `rk` is the live client. The handle is released before it (`Routes::close_queues`). The partition's
        // queue is forwarded to nothing, so the partition keeps its records on its own queue, and an assignment leaves
        // them there. The callback's
        // `slot` outlives the callback: `close` turns it off before the slot can go (`Slot::partitions`).
        unsafe {
            let queue =
                NonNull::new(bindings::rd_kafka_queue_get_partition(rk, name.as_ptr(), partition)).map(QueueHandle)?;
            bindings::rd_kafka_queue_forward(queue.0.as_ptr(), std::ptr::null_mut());
            let slot = Arc::as_ptr(slot).cast_mut().cast::<c_void>();
            bindings::rd_kafka_queue_cb_event_enable(queue.0.as_ptr(), Some(wake_fillers), slot);
            Some(PartitionQueue {
                topic: topic.to_string(),
                partition,
                queue: Mutex::new(Some(queue)),
            })
        }
    }

    fn is(&self, topic: &str, partition: i32) -> bool {
        self.partition == partition && self.topic == topic
    }

    /// Waits out a fill in progress, then releases the queue: no filler takes from it again, and its callback has
    /// returned and is not called again.
    fn close(&self) {
        if let Some(queue) = self.queue.lock().take() {
            // SAFETY: the handle is live until dropped below. librdkafka calls the callback under the queue's lock,
            // which turning it off takes, so no call is in progress once this returns.
            unsafe { bindings::rd_kafka_queue_cb_event_enable(queue.0.as_ptr(), None, std::ptr::null_mut()) };
        }
    }
}

impl Drop for PartitionQueue {
    fn drop(&mut self) {
        self.close();
    }
}

/// librdkafka's callback for a partition's own queue going from empty to holding records. Runs under that queue's
/// lock, so it takes no lock anyone holds across a call into librdkafka: it only wakes.
unsafe extern "C" fn wake_fillers(_: *mut bindings::rd_kafka_t, slot: *mut c_void) {
    // SAFETY: `slot` is the source whose partition calls this, live until the partition's queue closes
    // (`PartitionQueue::open`).
    let slot = unsafe { &*(slot as *const Slot) };
    // Without the slot's lock, a reader about to wait may miss this; the fillers it wakes hand over under the lock.
    slot.arrived.notify_all();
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
struct Wake {
    ready: Mutex<bool>,
    arrived: Condvar,
}

impl Wake {
    fn wake(&self) {
        *self.ready.lock() = true;
        self.arrived.notify_one();
    }

    /// Waits for a queue to hold something, up to `timeout`.
    fn wait(&self, timeout: Duration) {
        let mut ready = self.ready.lock();
        if !*ready {
            ready = self.arrived.wait_timeout(ready, timeout).0;
        }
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

/// What the client took off librdkafka in one pass, built into a chunk per source on the client thread, so a
/// source's inbox takes a pass's records in one hand-off and its reader copies nothing.
struct Drain<'r> {
    routes: &'r Routes,
    /// Each topic this pass met, interned, and which of `sources` reads it: `None` for a topic no source reads.
    topics: Vec<(Arc<str>, Option<usize>)>,
    sources: Vec<Drained>,
    /// Every record taken, routed or not.
    rows: usize,
    /// `RoutesInner::revokes` as the pass began.
    revokes: u64,
    /// Every record taken, as `RoutesInner::taken` counts it.
    taken: u64,
}

/// One source's records of a pass.
struct Drained {
    slot: Arc<Slot>,
    /// Whether these records were copied with their headers.
    keep_headers: bool,
    /// What the inbox had left before its cap when the pass met this source. Its reader only takes bytes out, so it
    /// has at least this much until the hand-off; the pass stops taking from the source's queue once `records` fill
    /// the inbox.
    room: usize,
    records: crate::io::RecordChunkBuilder,
}

impl<'r> Drain<'r> {
    fn new(routes: &'r Routes) -> Drain<'r> {
        Drain {
            routes,
            topics: Vec::new(),
            sources: Vec::new(),
            rows: 0,
            revokes: routes.0.revokes.load(Ordering::Acquire),
            taken: 0,
        }
    }

    /// Copies `msg` into the chunk of the source reading its topic. Answers whether that source's room is filled,
    /// which ends the pass.
    fn push(&mut self, msg: &impl Message) -> bool {
        // A fetch that returned a real record proves this broker is reachable. The other proof, a completed
        // assignment, clears from `Routes::post_rebalance`. Cleared at the pass's first record, before its later
        // polls, so an error one of them reports stands.
        if self.rows == 0 {
            self.routes.clear_error();
        }
        self.rows += 1;
        let held = msg.payload().map_or(0, <[u8]>::len) + msg.key().map_or(0, <[u8]>::len);
        self.taken += (held * DECOMPRESS_SLACK_QUARTERS / 4 + FETCHED_RECORD_BYTES) as u64;
        // Read once: each read of a message's topic measures and checks the name again.
        let topic = msg.topic();
        let (name, at) = match self.topics.iter().find(|(t, _)| t.as_ref() == topic) {
            Some((name, at)) => (Arc::clone(name), *at),
            None => self.meet(topic),
        };
        let Some(at) = at else {
            return false;
        };
        let source = &mut self.sources[at];
        source.records.push_stamped(
            msg.payload().unwrap_or(&[]),
            msg.offset(),
            msg.partition(),
            name,
            headers_of(msg, source.keep_headers),
            msg.timestamp().to_millis().and_then(|millis| millis.checked_mul(1000)),
        );
        source.records.size() >= source.room
    }

    /// A pass over `slot`'s own partitions, which needs no lookup of each topic's source. Takes nothing while the inbox
    /// is full, while the source settles or waits to be fetched again, or if it is refused.
    fn of(routes: &'r Routes, slot: &Arc<Slot>) -> Option<Drain<'r>> {
        let state = slot.lock();
        if state.full || state.settling || state.refetch || state.refused.is_some() {
            return None;
        }
        let mut drain = Drain::new(routes);
        drain.topics = slot
            .topics
            .iter()
            .chain(&state.matched)
            .map(|t| (Arc::clone(t), Some(0)))
            .collect();
        drain.sources.push(Drained {
            slot: Arc::clone(slot),
            keep_headers: state.keep_headers,
            room: slot.cap.saturating_sub(state.bytes),
            records: crate::io::RecordChunkBuilder::new(),
        });
        Some(drain)
    }

    /// Copies each of `fetched` that is a record. An error librdkafka returns in place of one is transient (the client
    /// reconnects underneath) or says a partition is caught up, as on the poll path.
    fn push_all(&mut self, fetched: &[Fetched]) {
        for msg in fetched.iter().filter(|msg| msg.error().is_none()) {
            self.push(msg);
        }
    }

    /// The source reading `topic`, looked up once a pass, and its name for the topic.
    fn meet(&mut self, topic: &str) -> (Arc<str>, Option<usize>) {
        let found = self.routes.slot_for(topic).map(|slot| {
            let (name, keep_headers, room) = {
                let state = slot.lock();
                (
                    slot.intern(&state, topic),
                    state.keep_headers,
                    slot.cap.saturating_sub(state.bytes),
                )
            };
            let at = match self.sources.iter().position(|s| Arc::ptr_eq(&s.slot, &slot)) {
                Some(at) => at,
                None => {
                    self.sources.push(Drained {
                        slot,
                        keep_headers,
                        room,
                        records: crate::io::RecordChunkBuilder::new(),
                    });
                    self.sources.len() - 1
                }
            };
            (name, at)
        });
        let entry = match found {
            Some((name, at)) => (name, Some(at)),
            None => (Arc::from(topic), None),
        };
        self.topics.push(entry.clone());
        entry
    }

    /// Hands each source its records. The client takes nothing more for a source whose inbox this fills, until its
    /// reader drains it. Answers the sources whose reader needs waking ([`BatchWait::arrived`]), for the caller to wake.
    fn hand_off(self) -> Vec<Arc<Slot>> {
        let routes = self.routes;
        routes.0.taken.fetch_add(self.taken, Ordering::Relaxed);
        // A revoke inside the pass's polls took partitions some of its records came from: theirs to the new owner.
        let revoked = routes.0.revokes.load(Ordering::Acquire) != self.revokes;
        let mut woken = Vec::new();
        for Drained {
            slot,
            keep_headers,
            records,
            ..
        } in self.sources
        {
            if records.is_empty() {
                continue;
            }
            let mut records = records.finish();
            let mut state = slot.lock();
            if revoked {
                records.retain(|r| state.owned.contains(&(r.topic.to_string(), r.partition)));
                if records.is_empty() {
                    continue;
                }
            }
            // Headers were asked for while these were copied without them: fetched again, as those already in the
            // inbox are (`Slot::refetch`).
            if state.keep_headers && !keep_headers {
                state.refetch = true;
                routes.request_refetch();
            }
            if !state.sought.is_empty() {
                for r in &records {
                    let key = (r.topic.to_string(), r.partition);
                    if state.sought.get(&key).is_some_and(|&at| r.offset >= at) {
                        state.sought.remove(&key);
                    }
                }
            }
            let (first, before) = (state.inbox.is_empty(), state.bytes);
            let after = before + records.iter().map(SourceRecord::size).sum::<usize>();
            state.bytes = after;
            state.inbox.extend(records);
            let wake = state.wait.arrived(first, before, after);
            if state.bytes >= slot.cap {
                state.full = true;
            }
            drop(state);
            if wake {
                woken.push(slot);
            }
        }
        woken
    }
}

/// One source on a client: its topics, where it places a fresh partition, and what it holds between the client
/// thread and its reader.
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
    /// What the inbox holds before the client stops taking records for it: half of `fetchBytes`.
    pub(super) cap: usize,
    /// The order it attached in (`Clients::attached`).
    seq: u64,
    /// Each partition the group assigned it, with the queue its records are taken from. Replaced whole on a rebalance,
    /// so a fill takes from what it read without holding the list. Declared before what a partition's callback
    /// touches, so a slot that goes with its partitions open closes them first.
    partitions: Mutex<Arc<Vec<Arc<PartitionQueue>>>>,
    /// Where the next fill starts among `partitions`, so fillers spread over them.
    next_fill: AtomicUsize,
    /// Wakes the threads that fill this source besides its reader, once the runtime names them ([`crate::io::Fill::wake_with`]).
    fillers: OnceLock<Box<dyn Fn() + Send + Sync>>,
    pub(super) state: Mutex<SlotState>,
    /// Signalled when a record arrives, a rebalance touches this source, or the client fails.
    pub(super) arrived: Condvar,
}

/// What a source and the client thread share, under the slot's lock.
pub(super) struct SlotState {
    /// Records routed here and not read yet, oldest first.
    pub(super) inbox: VecDeque<SourceRecord>,
    /// What `inbox` holds, as `SourceRecord::size` counts it.
    bytes: usize,
    /// When the reader hands `inbox` over.
    wait: BatchWait,
    /// The inbox reached its cap: the client takes nothing more for it until the reader drains it to half.
    full: bool,
    /// Paused by `block`, until `release`.
    pub(super) blocked: bool,
    /// Paused by `keep_membership`, until the next `poll_batch`.
    pub(super) keeping: bool,
    /// Whether the client copies each record's headers.
    pub(super) keep_headers: bool,
    /// Headers were asked for while the inbox held records copied without them. The client fetches those again
    /// (`Slot::refetch`), and the reader takes nothing until it has.
    pub(super) refetch: bool,
    /// Every partition of this source's topics the group has assigned to this client.
    pub(super) owned: HashSet<(String, i32)>,
    /// Partitions at their stop. A partition leaves when the group takes it away or hands it over again.
    pub(super) exhausted: HashSet<(String, i32)>,
    /// Partitions assigned but not yet placed at `start`. A record from one is dropped: it is not where the
    /// partition starts.
    pub(super) unplaced: HashSet<(String, i32)>,
    /// Its client's resize is due: it fetches nothing and hands nothing over until the consumer is built again.
    pub(super) settling: bool,
    /// Settling, and a commit covers everything its source handed over.
    pub(super) settled: bool,
    /// Partitions the group took, oldest first, until the source takes them.
    pub(super) revoked: Vec<(String, i32)>,
    /// Where each partition sought back (`seek_back`) reads next. Until a record from there arrives librdkafka knows
    /// no position for the partition, so its lag is measured from this.
    sought: HashMap<(String, i32), i64>,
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
    /// When the reader last asked for records or kept its membership.
    seen: Instant,
    /// Its topics are out of the subscription because its reader stopped reading.
    stalled: bool,
    /// The topics of the cluster its patterns matched, in the order they were found.
    matched: Vec<Arc<str>>,
    /// Topics its patterns match that another source reads, each warned of once while it stays skipped.
    skipped: HashSet<Arc<str>>,
}

impl SlotState {
    /// How much longer the reader waits before it takes what the inbox holds ([`BatchWait::left`]).
    pub(super) fn wait_left(&self) -> Duration {
        self.wait.left(self.bytes)
    }
}

impl Slot {
    fn new(config: &KafkaSourceConfig, seq: u64) -> Slot {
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
            cap: (config.fetch_bytes / 2).max(1),
            seq,
            partitions: Mutex::new(Arc::new(Vec::new())),
            next_fill: AtomicUsize::new(0),
            fillers: OnceLock::new(),
            state: Mutex::new(SlotState {
                inbox: VecDeque::new(),
                bytes: 0,
                wait: BatchWait::default(),
                full: false,
                blocked: false,
                keeping: false,
                keep_headers: false,
                refetch: false,
                owned: HashSet::new(),
                exhausted: HashSet::new(),
                unplaced: HashSet::new(),
                settling: false,
                settled: false,
                sought: HashMap::new(),
                revoked: Vec::new(),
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
            arrived: Condvar::new(),
        }
    }

    /// What the inbox holds now, as its cap counts it.
    pub(super) fn held(&self) -> usize {
        self.lock().bytes
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, SlotState> {
        self.state.lock()
    }

    /// This source's name for `topic`, interned: a reference count, not an allocation.
    fn intern(&self, state: &SlotState, topic: &str) -> Arc<str> {
        self.topics
            .iter()
            .chain(&state.matched)
            .find(|t| t.as_ref() == topic)
            .cloned()
            .unwrap_or_else(|| Arc::from(topic))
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

    /// The oldest record in the inbox, taken out.
    pub(super) fn take(&self, state: &mut SlotState) -> Option<SourceRecord> {
        let p = state.inbox.pop_front()?;
        state.bytes -= p.size();
        self.resume_if_drained(state);
        Some(p)
    }

    /// Draining a full inbox to half its cap has its fillers take from its partitions again.
    fn resume_if_drained(&self, state: &mut SlotState) {
        if state.full && state.bytes <= self.cap / 2 {
            state.full = false;
            self.wake_fillers();
        }
    }

    fn wake_fillers(&self) {
        if let Some(wake) = self.fillers.get() {
            wake();
        }
    }

    /// Its partitions as they stand.
    fn partitions(&self) -> Arc<Vec<Arc<PartitionQueue>>> {
        Arc::clone(&self.partitions.lock())
    }

    /// Takes `topic`'s `partition` out of its partitions, once any fill of it has handed over.
    fn close_partition(&self, topic: &str, partition: i32) {
        let gone = {
            let mut partitions = self.partitions.lock();
            let (gone, kept) = partitions
                .iter()
                .cloned()
                .partition::<Vec<_>, _>(|p| p.is(topic, partition));
            *partitions = Arc::new(kept);
            gone
        };
        gone.iter().for_each(|p| p.close());
    }

    /// Closes every partition it has, once any fill of them has handed over.
    fn close_partitions(&self) {
        let gone = std::mem::take(&mut *self.partitions.lock());
        gone.iter().for_each(|p| p.close());
    }

    /// Drops what the inbox holds and seeks each partition it came from back to its oldest record, so the client
    /// fetches them again, now with what `keep_headers` asks of them. Runs while no fill is in progress, so no record
    /// taken off a queue before the seek is still on its way to the inbox; librdkafka discards those still queued. A partition not placed yet or at its stop is left as it is: what it holds is dropped when read. So is
    /// one whose seek fails, its records read as they were copied.
    fn refetch(&self, consumer: &BaseConsumer<Routes>, state: &mut SlotState) {
        let mut oldest: HashMap<(Arc<str>, i32), i64> = HashMap::new();
        for r in &state.inbox {
            let key = (r.topic.to_string(), r.partition);
            if state.owned.contains(&key) && !state.unplaced.contains(&key) && !state.exhausted.contains(&key) {
                let at = oldest.entry((Arc::clone(&r.topic), r.partition)).or_insert(r.offset);
                *at = (*at).min(r.offset);
            }
        }
        if oldest.is_empty() {
            return;
        }
        let sought = seek_back(consumer, oldest.iter().map(|((t, p), o)| (t.as_ref(), *p, *o)));
        for (key, offset) in oldest {
            let key = (key.0.to_string(), key.1);
            if sought.contains(&key) {
                state.sought.insert(key, offset);
            }
        }
        state
            .inbox
            .retain(|r| !sought.contains(&(r.topic.to_string(), r.partition)));
        state.bytes = state.inbox.iter().map(SourceRecord::size).sum();
        self.resume_if_drained(state);
    }

    /// The reader asked for records or kept its membership. Answers whether that brings a stalled source back.
    pub(super) fn touch(&self) -> bool {
        let mut state = self.lock();
        state.seen = Instant::now();
        std::mem::take(&mut state.stalled)
    }
}

/// A source's partitions, filled by threads other than its reader.
pub(super) struct Filler {
    pub(super) routes: Routes,
    /// Weak, so a lane that outlives its source holds nothing of it.
    pub(super) slot: Weak<Slot>,
}

impl crate::io::Fill for Filler {
    fn fill(&self) -> bool {
        self.slot.upgrade().is_some_and(|slot| self.routes.fill(&slot))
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
    /// Signing in refused, said once per change and on the interval: librdkafka asks again every few seconds.
    sign_in: Mutex<crate::logs::Relog>,
    /// The cluster the client is connected to, once it knows.
    cluster: OnceLock<String>,
    /// Some source waits for its inbox to be fetched again (`SlotState::refetch`).
    refetch: AtomicBool,
    /// How many revokes the client has been told of: a pass that saw one filters what it drained (`Drain::hand_off`).
    revokes: AtomicU64,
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

    /// Releases the client's queues and every source's partitions, once any fill in progress has handed over.
    fn close_queues(&self) {
        drop(self.0.queues.lock().take());
        for slot in self.slots() {
            slot.close_partitions();
        }
    }

    /// Gives each of `tpl`'s partitions a queue of its own when a source reads its topic, and has the rest deliver to
    /// the client's queue for records no source reads. Answers the queues opened, by source, for [`Routes::fill_from`]
    /// once each source has taken its partitions.
    fn deliver_to_own_queue(&self, rk: *mut bindings::rd_kafka_t, tpl: &TopicPartitionList) -> Opened {
        let queues = self.0.queues.lock();
        let Some(queues) = queues.as_ref() else {
            return Vec::new();
        };
        let mut opened: Opened = Vec::new();
        for e in tpl.elements() {
            if let Some(slot) = self.slot_for(e.topic())
                && let Some(partition) = PartitionQueue::open(rk, e.topic(), e.partition(), &slot)
            {
                match opened.iter_mut().find(|(s, _)| Arc::ptr_eq(s, &slot)) {
                    Some((_, partitions)) => partitions.push(Arc::new(partition)),
                    None => opened.push((slot, vec![Arc::new(partition)])),
                }
                continue;
            }
            let Ok(topic) = CString::new(e.topic()) else {
                continue;
            };
            // SAFETY: `rk` is the live client. The partition's handle is released once forwarded: the forward holds a
            // reference of its own.
            unsafe {
                if let Some(partition) = NonNull::new(bindings::rd_kafka_queue_get_partition(
                    rk,
                    topic.as_ptr(),
                    e.partition(),
                )) {
                    bindings::rd_kafka_queue_forward(partition.as_ptr(), queues.fetched.0.as_ptr());
                    bindings::rd_kafka_queue_destroy(partition.as_ptr());
                }
            }
        }
        opened
    }

    /// Has each source's fillers take from the partition queues `opened` for it, and wakes them for what the queues
    /// already hold: a queue that held records before this wakes no one.
    fn fill_from(opened: Opened) {
        for (slot, added) in opened {
            for p in &added {
                slot.close_partition(&p.topic, p.partition);
            }
            {
                let mut partitions = slot.partitions.lock();
                *partitions = Arc::new(partitions.iter().cloned().chain(added).collect());
            }
            slot.arrived.notify_all();
            slot.wake_fillers();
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

    /// Takes the records of partitions no source reads off the client's queue a batch at a time, until it is empty or
    /// `drain` holds a batch's rows. Returns whether records may remain.
    fn take_fetched(&self, drain: &mut Drain<'_>) -> bool {
        let queues = self.0.queues.lock();
        let Some(queues) = queues.as_ref() else {
            return false;
        };
        let mut taken = [std::ptr::null_mut(); FETCH_BATCH];
        loop {
            let want = FETCH_BATCH.min(crate::worker::deploy::TICK_MAX_ROWS.saturating_sub(drain.rows));
            // SAFETY: the queue is live while its lock is held.
            let fetched = unsafe { consume(&queues.fetched, &mut taken[..want]) };
            drain.push_all(&fetched);
            if drain.rows >= crate::worker::deploy::TICK_MAX_ROWS {
                return true;
            }
            if fetched.len() < want {
                return false;
            }
        }
    }

    /// Takes a batch of `slot`'s records off one of its partitions that no other filler is taking from, and hands them
    /// to its inbox. Takes nothing while its inbox is full, while it settles, while it waits to be fetched again, or if
    /// it is refused. Answers whether it took any.
    pub(super) fn fill(&self, slot: &Arc<Slot>) -> bool {
        let Some(mut drain) = Drain::of(self, slot) else {
            return false;
        };
        let partitions = slot.partitions();
        let start = slot.next_fill.fetch_add(1, Ordering::Relaxed);
        let mut taken = [std::ptr::null_mut(); FETCH_BATCH];
        for i in 0..partitions.len() {
            let Some(queue) = partitions[(start + i) % partitions.len()].queue.try_lock() else {
                continue;
            };
            let Some(handle) = queue.as_ref() else {
                continue;
            };
            // SAFETY: the queue is live while its lock is held.
            let fetched = unsafe { consume(handle, &mut taken) };
            if fetched.is_empty() {
                continue;
            }
            drain.push_all(&fetched);
            // Handed over before the partition is let go, so a revoke that waits for it finds its records in the inbox.
            let woken = drain.hand_off();
            drop(queue);
            for slot in woken {
                slot.arrived.notify_all();
            }
            return true;
        }
        false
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
            slot.arrived.notify_all();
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

    fn detach(&self, slot: &Arc<Slot>) {
        self.0.slots.lock().retain(|s| !Arc::ptr_eq(s, slot));
        self.0.by_topic.lock().retain(|_, s| !Arc::ptr_eq(s, slot));
        slot.close_partitions();
        self.changed();
    }

    /// Takes `slot`'s topics out of this client and says why on every call its source makes.
    fn refuse(&self, slot: &Arc<Slot>, why: String) {
        slot.close_partitions();
        {
            let mut state = slot.lock();
            if state.refused.is_some() {
                return;
            }
            tracing::warn!(name: "source_refused", target: "sources", topics = ?slot.topics, why = %why, "a Kafka source reads nothing");
            state.refused = Some(why);
            state.inbox.clear();
            state.bytes = 0;
            // The group's revoke finds no route to this source once it is refused, so it gives its partitions up here.
            let owned = std::mem::take(&mut state.owned);
            state.exhausted.clear();
            state.unplaced.clear();
            state.sought.clear();
            state.tags.clear();
            state.revoked.extend(owned);
        }
        self.0.by_topic.lock().retain(|_, s| !Arc::ptr_eq(s, slot));
        slot.arrived.notify_all();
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

    /// Asks the client thread to fetch again what a source's inbox holds (`SlotState::refetch`).
    pub(super) fn request_refetch(&self) {
        self.0.refetch.store(true, Ordering::Release);
    }

    /// Fetches again the inbox of every source that asked, and wakes its reader.
    fn refetch_if_due(&self, consumer: &BaseConsumer<Routes>) {
        if !self.0.refetch.swap(false, Ordering::Acquire) {
            return;
        }
        for slot in self.slots() {
            if !slot.lock().refetch {
                continue;
            }
            // Fills hold their partition and then the slot, so partitions are locked first.
            let partitions = slot.partitions();
            let _filling: Vec<_> = partitions.iter().map(|p| p.queue.lock()).collect();
            let mut state = slot.lock();
            if std::mem::take(&mut state.refetch) {
                slot.refetch(consumer, &mut state);
                drop(state);
                slot.arrived.notify_all();
            }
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
                tracing::warn!(name: "subscribe_failed", target: "sources", group = %self.group(), error = %e, "a source could not subscribe to its topics; trying again");
                self.changed();
            }
            Ok(()) => {
                tracing::info!(name: "subscribed", target: "sources", group = %self.group(), topics = topics.len(), "the client subscribed to its topics")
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
            slot.arrived.notify_all();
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
        super::librdkafka_said("sources", level, fac, message);
    }

    /// Runs on librdkafka's own thread. Weighs what the client took against what it received, and the brokers it
    /// fetches from against those it names: more than [`FETCH_EXPANSION`] for each byte received, or more brokers, can
    /// take the client past the memory it is sized to.
    fn stats(&self, stats: rdkafka::Statistics) {
        let received: u64 = stats.brokers.values().map(|b| b.rxbytes).sum();
        let taken = self.0.taken.load(Ordering::Relaxed);
        let mut last = self.0.expansion.lock();
        // The brokers learned from the cluster's metadata have node ids; those the bootstrap list names have none.
        let learned = stats.brokers.values().filter(|b| b.nodeid >= 0).count();
        let sizing = self.sizing();
        if learned <= sizing.brokers {
            last.unnamed.clear();
        } else if let Some(error) = last.unnamed.fail_due(format!(
            "the client fetches from {learned} brokers, where memory is sized for the {} its bootstrap list names",
            sizing.brokers
        )) {
            tracing::warn!(name: "unnamed_brokers", target: "sources", group = %self.group(), error, "a Kafka source reads from more brokers than its `brokers` field names, so its worker may run out of memory; name every broker of the cluster there");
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
        } else if let Some(error) = last.over.fail_due(format!(
            "records took {:.1} times the memory of the bytes fetched for them, where memory is sized for {}",
            // A ratio for a person to read: a tenth is all it shows.
            took as f64 / fetched as f64,
            sizing.expansion
        )) {
            tracing::warn!(name: "fetch_expansion", target: "sources", group = %self.group(), error, "a Kafka source's records decompress to more than its memory is sized for, so its worker may run out of memory; lower its `fetchBytes` or give the worker more memory");
        }
    }

    fn generate_oauth_token(
        &self,
        config: Option<&str>,
    ) -> Result<rdkafka::client::OAuthToken, Box<dyn std::error::Error>> {
        // librdkafka asks again on its own schedule, so a refusal stalls the client until one is answered.
        match super::entra::token(config) {
            Ok(token) => {
                self.0.sign_in.lock().clear();
                tracing::debug!(name: "token_refreshed", target: "sources", group = %self.group(), principal = %token.principal_name, "signed in to Kafka as the pod's workload identity");
                Ok(token)
            }
            Err(e) => {
                if let Some(error) = self.0.sign_in.lock().fail_due(e.to_string()) {
                    tracing::warn!(name: "sign_in_failed", target: "sources", group = %self.group(), error, "a source could not sign in to Kafka as the pod's workload identity, so it cannot connect until a sign-in works");
                }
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
    /// rdkafka's own handler with two steps added: an assignment is placed (`place`) before it is taken, and each
    /// source pauses what it should not fetch once it is.
    fn rebalance(
        &self,
        base_consumer: &BaseConsumer<Self>,
        err: bindings::rd_kafka_resp_err_t,
        tpl: &mut TopicPartitionList,
    ) {
        let assign = matches!(err, bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS);
        let revoke = matches!(err, bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS);
        let handed = if assign {
            self.place(base_consumer, tpl)
        } else {
            Vec::new()
        };
        let rebalance = if assign {
            Rebalance::Assign(tpl)
        } else if revoke {
            Rebalance::Revoke(tpl)
        } else {
            tracing::warn!(name: "rebalance_failed", target: "sources", group = %self.group(), error = %KafkaError::Rebalance(err.into()), "a rebalance failed, so this client's partitions stay as they were");
            Rebalance::Error(KafkaError::Rebalance(err.into()))
        };
        self.pre_rebalance(base_consumer, &rebalance);
        let rk = base_consumer.client().native_ptr();
        let cooperative = matches!(base_consumer.rebalance_protocol(), RebalanceProtocol::Cooperative);
        // Opened before the assignment, so nothing fetched reaches the consumer's queue, and filled from only once each
        // source has taken its partitions below, so no record arrives before its partition's placing.
        let opened = if assign {
            self.deliver_to_own_queue(rk, tpl)
        } else {
            Vec::new()
        };
        // SAFETY: `rk` is the live client calling this handler, and `tpl` is the list it handed over, alive for the
        // call. The same calls rdkafka's default handler makes.
        unsafe {
            match (assign, cooperative) {
                (true, true) => {
                    bindings::rd_kafka_incremental_assign(rk, tpl.ptr());
                }
                (true, false) => {
                    bindings::rd_kafka_assign(rk, tpl.ptr());
                }
                (false, true) => {
                    bindings::rd_kafka_incremental_unassign(rk, tpl.ptr());
                }
                (false, false) => {
                    bindings::rd_kafka_assign(rk, std::ptr::null());
                }
            }
        }
        // Each source takes its partitions now that they are assigned: a pause before the assignment would be lost.
        let mut touched: Vec<Arc<Slot>> = Vec::new();
        for (slot, key, held, tag) in handed {
            {
                let mut state = slot.lock();
                state.exhausted.remove(&key);
                state.unplaced.remove(&key);
                state.sought.remove(&key);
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
        for slot in touched {
            if let Err(e) = slot.sync(base_consumer, &slot.lock()) {
                tracing::warn!(name: "placement_failed", target: "sources", error = %e, "a source could not hold the partitions it was assigned; they are placed again on a later poll");
            }
            slot.arrived.notify_all();
        }
        Routes::fill_from(opened);
        self.post_rebalance(base_consumer, &rebalance);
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

    /// A revoke, cooperative or a lost assignment, names what this client no longer owns. Each source forgets the
    /// partitions it lost, drops what its inbox holds of them, and is told. A record held from a revoked partition is
    /// its new owner's to read, and were the partition to come back, the record would belong to an ownership that
    /// has ended.
    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let Rebalance::Revoke(tpl) = rebalance else {
            return;
        };
        self.0.revokes.fetch_add(1, Ordering::AcqRel);
        let slots = self.slots();
        for e in tpl.elements() {
            // Closed in whichever source has it, routed to it still or not, and before the slot's lock, which a fill
            // takes while it holds the partition.
            for slot in &slots {
                slot.close_partition(e.topic(), e.partition());
            }
            let Some(slot) = self.slot_for(e.topic()) else {
                continue;
            };
            let key = (e.topic().to_string(), e.partition());
            let mut state = slot.lock();
            state.owned.remove(&key);
            state.exhausted.remove(&key);
            state.unplaced.remove(&key);
            state.sought.remove(&key);
            state.tags.remove(&key);
            let before = state.inbox.len();
            state
                .inbox
                .retain(|r| !(r.partition == key.1 && r.topic.as_ref() == key.0.as_str()));
            if state.inbox.len() != before {
                state.bytes = state.inbox.iter().map(SourceRecord::size).sum();
                // Drained by the revoke rather than by its reader, which may now have nothing to take.
                slot.resume_if_drained(&mut state);
            }
            state.revoked.push(key);
            drop(state);
            slot.arrived.notify_all();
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
                // Lag that goes unmeasured round after round is said at debug once in a while, not every round.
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
            tracing::debug!(name: "topic_list_failed", target: "sources", group = %routes.group(), error = %e, "the cluster's topics could not be listed, so sources on other clients are not checked against them this round");
            return;
        }
    };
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

/// Seeks each partition to its offset in `to`, so the client fetches from there again. Sent without waiting:
/// librdkafka drops what each partition already fetched as the call is made, and moves its fetch position on its
/// broker thread afterwards. Returns the partitions sought; one the client does not know is left out.
fn seek_back<'t>(
    consumer: &BaseConsumer<Routes>,
    to: impl IntoIterator<Item = (&'t str, i32, i64)>,
) -> HashSet<(String, i32)> {
    let mut seeks = TopicPartitionList::new();
    for (topic, partition, offset) in to {
        if let Err(e) = seeks.add_partition_offset(topic, partition, Offset::Offset(offset)) {
            tracing::warn!(name: "seek_failed", target: "sources", error = %e, %topic, partition, "could not ask to fetch records again");
        }
    }
    if seeks.count() == 0 {
        return HashSet::new();
    }
    match consumer.seek_partitions(seeks, Duration::ZERO) {
        Ok(seeks) => seeks
            .elements()
            .iter()
            .filter(|e| {
                matches!(
                    e.error(),
                    Ok(()) | Err(KafkaError::OffsetFetch(RDKafkaErrorCode::InProgress))
                )
            })
            .map(|e| (e.topic().to_string(), e.partition()))
            .collect(),
        Err(e) => {
            tracing::warn!(name: "seek_failed", target: "sources", error = %e, "could not ask to fetch records again");
            HashSet::new()
        }
    }
}

/// Every assigned partition's lag against the offset this consumer reads next: how far reading is behind, whatever
/// the destinations still hold. A blocked or rebalancing source still has a position and a broker to ask, so this
/// reports through both -- exactly when lag is worth seeing grow. Each source's lag is handed to it as soon as its own
/// partitions are measured, so a slow broker behind one source does not hold back the others. Nothing is handed over
/// when the broker did not answer, or once `stopped` turns true.
///
/// Each failure is said at trace; while they go on, `unmeasured` says the latest at debug every
/// [`crate::logs::RELOG_EVERY`].
fn measure_lag(
    consumer: &BaseConsumer<Routes>,
    routes: &Routes,
    stopped: &dyn Fn() -> bool,
    between: &dyn Fn(),
    unmeasured: &mut crate::logs::Relog,
) {
    // Each failure is said at trace, and at debug when it starts and every RELOG_EVERY while it goes on.
    let mut failed = |why: String| unmeasured.fail_due(why).is_some();
    // Each assigned partition's read position, which the client keeps, so no broker call.
    let positions = match consumer.position() {
        Ok(positions) => positions,
        Err(e) => {
            let due = failed(format!("the consumer's positions could not be fetched: {e}"));
            crate::debug_when!(due, name: "lag_unmeasured", target: "sources", group = %routes.group(), error = %e, "the consumer's positions could not be fetched, so lag is not measured this round");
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
            // librdkafka has no position for this partition. If it was sought back, its lag is measured from where it
            // was sought; if not, there is nothing to measure it against and it is skipped.
            _ => match slot.lock().sought.get(&(elem.topic().to_string(), elem.partition())) {
                Some(&position) => position,
                None => continue,
            },
        };
        let partition = (elem.topic().to_string(), elem.partition(), position);
        match by_slot.iter_mut().find(|(s, _)| Arc::ptr_eq(s, &slot)) {
            Some((_, partitions)) => partitions.push(partition),
            None => by_slot.push((slot, vec![partition])),
        }
    }

    let mut any_failed = false;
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
                    any_failed = true;
                    // The partition is a field, not part of the fault: each failing partition would otherwise be a new one.
                    let due = failed(format!("a high watermark could not be read: {e}"));
                    crate::debug_when!(due, name: "lag_unmeasured", target: "sources", group = %routes.group(), %topic, partition, error = %e, "a partition's high watermark could not be read, so its lag is not measured this round");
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
    if !any_failed {
        unmeasured.clear();
    }
}

#[cfg(test)]
mod fuzz;

#[cfg(test)]
mod tests {
    use super::*;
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
            Arc::new(Slot::new(&config(&["a"]), 0)),
            Arc::new(Slot::new(&config(&["b"]), 1)),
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

    /// A message of `bytes` at `offset` of partition `partition` of topic `a`.
    fn message(partition: i32, offset: i64, bytes: usize) -> rdkafka::message::OwnedMessage {
        rdkafka::message::OwnedMessage::new(
            Some(vec![b'x'; bytes]),
            None,
            "a".into(),
            rdkafka::Timestamp::NotAvailable,
            partition,
            offset,
            None,
        )
    }

    /// What a pass drained of a partition the group revoked before it handed off is the partition's new owner's: the
    /// hand-off drops it and keeps the rest.
    #[test]
    fn a_revoke_during_a_pass_drops_what_it_drained_of_that_partition() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        for partition in 0..2 {
            slot.lock().owned.insert(("a".to_string(), partition));
        }
        let mut drain = Drain::new(&routes);
        drain.push(&message(0, 7, 1));
        drain.push(&message(1, 7, 1));
        // What `pre_rebalance` does for a revoke of partition 1, which runs inside the pass's polls.
        routes.0.revokes.fetch_add(1, Ordering::AcqRel);
        slot.lock().owned.remove(&("a".to_string(), 1));
        drain.hand_off();

        let state = slot.lock();
        let kept: Vec<i32> = state.inbox.iter().map(|r| r.partition).collect();
        assert_eq!(kept, vec![0]);
        assert_eq!(state.bytes, 1, "the inbox counts only what it kept");
    }

    /// An error reported by a poll after the pass's first record stands through the hand-off.
    #[test]
    fn an_error_reported_later_in_a_pass_stands() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        routes.error(KafkaError::Subscription("before".into()), "before");
        let mut drain = Drain::new(&routes);
        drain.push(&message(0, 1, 1));
        assert_eq!(routes.last_error(), None, "a record clears the error before it");
        routes.error(KafkaError::Subscription("after".into()), "after");
        drain.push(&message(0, 2, 1));
        drain.hand_off();
        assert!(routes.last_error().is_some_and(|e| e.contains("after")));
    }

    /// A pass ends once a source's records fill what its inbox had left before its cap, however few rows it took, so
    /// large records cannot run the inbox far past its cap before the hand-off.
    #[test]
    fn a_pass_ends_once_a_source_fills_its_inbox() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        slot.lock().bytes = slot.cap - 10;
        let mut drain = Drain::new(&routes);
        assert!(!drain.push(&message(0, 1, 5)), "room is left");
        assert!(drain.push(&message(0, 2, 5)), "the inbox is full");
    }

    /// Headers asked for while a pass copied records without them: the client fetches those again, as it does the
    /// inbox's (`Slot::refetch`), and the reader takes nothing until it has.
    #[test]
    fn records_drained_without_headers_asked_for_meanwhile_are_fetched_again() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        let mut drain = Drain::new(&routes);
        drain.push(&message(0, 7, 1));
        slot.lock().keep_headers = true;
        drain.hand_off();

        assert!(slot.lock().refetch);
        assert!(routes.0.refetch.load(Ordering::Acquire));
    }

    /// The first records into an empty inbox wake its reader, and so do those that make it a batch's worth; until
    /// then the reader waits for more.
    #[test]
    fn the_first_records_and_a_batchs_worth_wake_the_reader() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        let pass = |records: &[rdkafka::message::OwnedMessage]| {
            let mut drain = Drain::new(&routes);
            for r in records {
                drain.push(r);
            }
            !drain.hand_off().is_empty()
        };

        assert!(pass(&[message(0, 0, 100), message(0, 1, 100)]), "the first records");
        assert!(!pass(&[message(0, 2, 100)]), "one more, short of a batch's worth");
        assert!(slot.lock().wait_left() > Duration::ZERO, "the reader waits for more");
        let worth = crate::worker::LEAST_BATCH_BYTES;
        assert!(pass(&[message(0, 3, worth)]), "the record that makes a batch's worth");
        assert_eq!(slot.lock().wait_left(), Duration::ZERO, "the reader takes it at once");
    }

    /// A source refused after the group handed it partitions gives them up: it owns nothing, and its reader hears
    /// them revoked.
    #[test]
    fn a_source_refused_after_its_assignment_gives_its_partitions_up() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        {
            let mut state = slot.lock();
            for p in 0..2 {
                state.owned.insert(("a".to_string(), p));
            }
            state.exhausted.insert(("a".to_string(), 0));
            state.unplaced.insert(("a".to_string(), 1));
            state.sought.insert(("a".to_string(), 1), 5);
        }
        routes.refuse(&slot, "refused".to_string());

        let mut state = slot.lock();
        assert!(state.owned.is_empty() && state.exhausted.is_empty() && state.unplaced.is_empty());
        assert!(
            state.sought.is_empty(),
            "a seek was measured for a partition this client no longer owns"
        );
        state.revoked.sort();
        assert_eq!(state.revoked, [("a".to_string(), 0), ("a".to_string(), 1)]);
    }

    /// Of two sources reading one topic in one group on one client, the later reads nothing and says why.
    #[test]
    fn a_second_source_on_a_topic_is_refused() {
        let routes = Routes::default();
        let first = Arc::new(Slot::new(&config(&["a", "b"]), 0));
        let second = Arc::new(Slot::new(&config(&["c", "b"]), 1));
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
        let slot = Arc::new(Slot::new(&config(&["^orders-.*", "audit"]), 0));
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
            let literal = Arc::new(Slot::new(&config(&["orders-eu"]), seqs.0));
            let pattern = Arc::new(Slot::new(&config(&["^orders-.*"]), seqs.1));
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
        let orders = Arc::new(Slot::new(&config(&["^orders-.*"]), 0));
        let eu = Arc::new(Slot::new(&config(&["^.*-eu"]), 1));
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
        let late = Arc::new(Slot::new(&config(&["billing-eu"]), 2));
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
        let built = client_config(&config(&["a"]), None, &Default::default()).unwrap();
        assert_eq!(built.get("max.poll.interval.ms"), None);
        let mut own = config(&["a"]);
        own.props.literal = vec![("max.poll.interval.ms".into(), "600000".into())];
        let built = client_config(&own, None, &Default::default()).unwrap();
        assert_eq!(built.get("max.poll.interval.ms"), Some("600000"));
        built.create_native_config().expect("librdkafka takes it");
    }

    /// A worker's zone is its consumers' rack.
    #[test]
    fn a_zone_is_the_rack() {
        let mut zoned = config(&["a"]);
        zoned.rack = Some("eu-west-1a".to_string());
        let built = client_config(&zoned, None, &Default::default()).unwrap();
        assert_eq!(built.get("client.rack"), Some("eu-west-1a"));
        assert_eq!(
            client_config(&config(&["a"]), None, &Default::default())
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

    /// Only a partition the client knows is sought: one it was never assigned is left out, so its records are pushed
    /// to the inbox rather than lost.
    #[test]
    fn seek_back_leaves_out_a_partition_the_client_does_not_know() {
        let routes = Routes::default();
        let consumer: BaseConsumer<Routes> = ClientConfig::new()
            .set("group.id", "seek")
            .create_with_context(routes.clone())
            .unwrap();
        let mut assigned = TopicPartitionList::new();
        assigned.add_partition_offset("a", 0, Offset::Offset(0)).unwrap();
        consumer.assign(&assigned).unwrap();

        let sought = seek_back(&consumer, [("a", 0, 5), ("b", 0, 5)]);
        assert_eq!(sought, HashSet::from([("a".to_string(), 0)]));
    }

    /// A partition sought back keeps where it was sought until a record from that position reaches the inbox. Records from
    /// before it, taken in the same pass as the seek, do not clear it.
    #[test]
    fn a_record_from_where_a_partition_was_sought_ends_its_sought_offset() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        slot.lock().sought.insert(("a".to_string(), 0), 5);
        let pass = |records: &[rdkafka::message::OwnedMessage]| {
            let mut drain = Drain::new(&routes);
            for r in records {
                drain.push(r);
            }
            drain.hand_off();
        };

        pass(&[message(0, 3, 1), message(0, 4, 1), message(1, 9, 1)]);
        assert_eq!(
            slot.lock().sought.get(&("a".to_string(), 0)),
            Some(&5),
            "records from before the seek"
        );
        pass(&[message(0, 5, 1)]);
        assert!(slot.lock().sought.is_empty(), "the record it was sought to");
    }

    /// A revoked partition has no seek to measure from: it is no longer this client's to read.
    #[test]
    fn a_revoke_ends_a_partitions_sought_offset() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        let consumer: BaseConsumer<Routes> = ClientConfig::new().create_with_context(routes.clone()).unwrap();
        {
            let mut state = slot.lock();
            state.owned.insert(("a".to_string(), 0));
            state.owned.insert(("a".to_string(), 1));
            state.sought.insert(("a".to_string(), 0), 5);
            state.sought.insert(("a".to_string(), 1), 7);
        }
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("a", 0);
        routes.pre_rebalance(&consumer, &Rebalance::Revoke(&revoked));

        let state = slot.lock();
        assert_eq!(state.sought, HashMap::from([(("a".to_string(), 1), 7)]));
    }

    /// The group handing a partition over again clears its seek: the partition is placed afresh.
    #[test]
    fn an_assignment_ends_a_partitions_sought_offset() {
        let routes = Routes::default();
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        routes.attach(&slot);
        let consumer: BaseConsumer<Routes> = ClientConfig::new()
            .set("group.id", "seek")
            .create_with_context(routes.clone())
            .unwrap();
        slot.lock().sought.insert(("a".to_string(), 0), 5);
        let mut assigned = TopicPartitionList::new();
        assigned.add_partition("a", 0);
        routes.rebalance(
            &consumer,
            bindings::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS,
            &mut assigned,
        );

        let state = slot.lock();
        assert!(state.owned.contains(&("a".to_string(), 0)));
        assert!(state.sought.is_empty());
    }

    /// An assigned partition delivers its records to a queue of its own; that wakes its source's fillers, and a fill
    /// takes records from it. Records left on the consumer's queue would never reach a fill.
    #[test]
    fn an_assigned_partition_delivers_to_a_queue_of_its_own() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        let woken = Arc::new(Wake::default());
        let wake = Arc::clone(&woken);
        let _ = slot.fillers.set(Box::new(move || wake.wake()));
        let (_mock, routes, _consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));

        let deadline = Instant::now() + Duration::from_secs(30);
        let mut taken = Vec::new();
        while taken.len() < 3 {
            assert!(
                Instant::now() < deadline,
                "took {} of 3 off the partition's queue",
                taken.len()
            );
            woken.wait(Duration::from_secs(1));
            while routes.fill(&slot) {}
            taken.extend(slot.lock().inbox.drain(..).map(|r| r.offset));
        }
        assert_eq!(taken, [0, 1, 2]);
        routes.close_queues();
    }

    /// A mock cluster holding `n` records of `bytes` each on partition 0 of each of `topics`, and a client on it whose
    /// sources `slots` each read their topic from the start. The sources' partitions deliver to their own queues.
    fn client_on(
        topics: &[&str],
        n: usize,
        bytes: usize,
        slots: &[Arc<Slot>],
    ) -> (
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        Routes,
        BaseConsumer<Routes>,
    ) {
        use rdkafka::producer::Producer;
        let mock = rdkafka::mocking::MockCluster::new(1).unwrap();
        let producer: rdkafka::producer::BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", mock.bootstrap_servers())
            .create()
            .unwrap();
        let value = vec![b'x'; bytes];
        for topic in topics {
            mock.create_topic(topic, 1, 1).unwrap();
            for _ in 0..n {
                producer
                    .send(
                        rdkafka::producer::BaseRecord::<(), [u8]>::to(topic)
                            .partition(0)
                            .payload(&value),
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
            .set("group.id", "source-queues")
            .create_with_context(routes.clone())
            .unwrap();
        *routes.0.queues.lock() = routes.open_queues(&mut consumer);
        let mut assigned = TopicPartitionList::new();
        for topic in topics {
            assigned.add_partition_offset(topic, 0, Offset::Beginning).unwrap();
        }
        let opened = routes.deliver_to_own_queue(consumer.client().native_ptr(), &assigned);
        consumer.assign(&assigned).unwrap();
        for slot in slots {
            slot.lock().owned.extend(slot.topics.iter().map(|t| (t.to_string(), 0)));
        }
        Routes::fill_from(opened);
        (mock, routes, consumer)
    }

    /// Fills `slot` until it takes nothing more, after waiting up to `wait` for something to arrive.
    fn fill(routes: &Routes, slot: &Arc<Slot>, wait: Duration) {
        drop(slot.arrived.wait_timeout(slot.lock(), wait));
        while routes.fill(slot) {}
    }

    /// What `slot`'s partitions' queues hold: what librdkafka fetched for it and no fill has taken.
    fn queued(slot: &Arc<Slot>) -> usize {
        let partitions = slot.partitions();
        partitions
            .iter()
            .map(|p| {
                let queue = p.queue.lock();
                // SAFETY: the handle is live while its lock is held.
                queue
                    .as_ref()
                    .map_or(0, |q| unsafe { bindings::rd_kafka_queue_length(q.0.as_ptr()) })
            })
            .sum()
    }

    /// A full inbox stops its fills, and nothing is paused: what librdkafka fetched stays queued. Once the reader drains
    /// the inbox to half its cap, fills take again, and every record is read once, in order.
    #[test]
    fn a_full_inbox_keeps_what_was_fetched_and_reads_each_record_once() {
        const N: usize = 300;
        let mut source = config(&["a"]);
        // An inbox of about fifty 10 kB records.
        source.fetch_bytes = 1 << 20;
        let slot = Arc::new(Slot::new(&source, 0));
        let (_mock, routes, _consumer) = client_on(&["a"], N, 10_000, std::slice::from_ref(&slot));

        let deadline = Instant::now() + Duration::from_secs(30);
        while !slot.lock().full {
            assert!(Instant::now() < deadline, "the inbox never filled");
            fill(&routes, &slot, Duration::from_millis(100));
        }
        let held = slot.lock().inbox.len();
        assert!(held < N, "the inbox holds {held} of {N}");
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) == 0 {
            assert!(
                Instant::now() < deadline,
                "librdkafka fetched nothing past the full inbox"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!routes.fill(&slot), "a fill takes nothing for a full inbox");
        assert_eq!(slot.lock().inbox.len(), held);
        assert!(queued(&slot) > 0, "what was fetched stays queued");

        let mut read = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while read.len() < N {
            assert!(Instant::now() < deadline, "read {} of {N}", read.len());
            {
                let mut state = slot.lock();
                while let Some(r) = slot.take(&mut state) {
                    read.push(r.offset);
                }
            }
            fill(&routes, &slot, Duration::from_millis(100));
        }
        assert_eq!(read, (0..N as i64).collect::<Vec<_>>(), "every record once, in order");
        routes.close_queues();
    }

    /// One source's full inbox holds up no other source on its client.
    #[test]
    fn a_full_source_holds_up_no_other_source_on_its_client() {
        const N: usize = 300;
        let mut full = config(&["a"]);
        full.fetch_bytes = 1 << 20;
        let (full, other) = (Arc::new(Slot::new(&full, 0)), Arc::new(Slot::new(&config(&["b"]), 1)));
        let (_mock, routes, _consumer) = client_on(&["a", "b"], N, 10_000, &[Arc::clone(&full), Arc::clone(&other)]);

        let deadline = Instant::now() + Duration::from_secs(30);
        while !full.lock().full || other.lock().inbox.len() < N {
            assert!(
                Instant::now() < deadline,
                "the other source read {} of {N}",
                other.lock().inbox.len()
            );
            fill(&routes, &full, Duration::ZERO);
            fill(&routes, &other, Duration::from_millis(100));
        }
        assert_eq!(other.lock().inbox.len(), N);
        routes.close_queues();
    }

    /// Fillers on many threads take one partition's records into the inbox once each, in offset order.
    #[test]
    fn fillers_on_many_threads_keep_a_partitions_order() {
        const N: usize = 2_000;
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        let (_mock, routes, _consumer) = client_on(&["a"], N, 10, std::slice::from_ref(&slot));

        let deadline = Instant::now() + Duration::from_secs(30);
        std::thread::scope(|threads| {
            for _ in 0..4 {
                threads.spawn(|| {
                    while slot.lock().inbox.len() < N {
                        assert!(Instant::now() < deadline, "read {} of {N}", slot.lock().inbox.len());
                        routes.fill(&slot);
                    }
                });
            }
        });
        let read: Vec<i64> = slot.lock().inbox.iter().map(|r| r.offset).collect();
        assert_eq!(read, (0..N as i64).collect::<Vec<_>>(), "every record once, in order");
        routes.close_queues();
    }

    /// How long a revoke is shown to wait on a fill in progress.
    const FILL_HELD: Duration = Duration::from_millis(200);

    /// A revoke waits out a fill of the partition in progress, and the partition is filled no more: what it fetched is
    /// the new owner's.
    #[test]
    fn a_revoke_waits_out_a_fill_and_ends_the_partitions_fills() {
        let slot = Arc::new(Slot::new(&config(&["a"]), 0));
        let (_mock, routes, consumer) = client_on(&["a"], 3, 1, std::slice::from_ref(&slot));
        let deadline = Instant::now() + Duration::from_secs(30);
        while queued(&slot) < 3 {
            assert!(Instant::now() < deadline, "librdkafka fetched {} of 3", queued(&slot));
            std::thread::sleep(Duration::from_millis(10));
        }

        let partition = Arc::clone(&slot.partitions()[0]);
        let filling = partition.queue.lock();
        let mut revoked = TopicPartitionList::new();
        revoked.add_partition("a", 0);
        std::thread::scope(|threads| {
            let revoke = threads.spawn(|| routes.pre_rebalance(&consumer, &Rebalance::Revoke(&revoked)));
            std::thread::sleep(FILL_HELD);
            assert!(!revoke.is_finished(), "the revoke waits for the fill");
            drop(filling);
        });
        assert!(partition.queue.lock().is_none(), "the partition's queue is released");
        assert!(slot.partitions().is_empty());
        assert!(!routes.fill(&slot), "nothing is filled from a revoked partition");
        assert!(slot.lock().inbox.is_empty());
        routes.close_queues();
    }

    /// A fill in progress on one source holds up no fill of another on the same client.
    #[test]
    fn a_fill_of_one_source_holds_up_no_other() {
        let (one, other) = (
            Arc::new(Slot::new(&config(&["a"]), 0)),
            Arc::new(Slot::new(&config(&["b"]), 1)),
        );
        let (_mock, routes, _consumer) = client_on(&["a", "b"], 3, 1, &[Arc::clone(&one), Arc::clone(&other)]);

        let partitions = one.partitions();
        let filling = partitions[0].queue.lock();
        let deadline = Instant::now() + Duration::from_secs(30);
        while other.lock().inbox.len() < 3 {
            assert!(
                Instant::now() < deadline,
                "the other source read {} of 3",
                other.lock().inbox.len()
            );
            fill(&routes, &other, Duration::from_millis(100));
        }
        assert!(!routes.fill(&one), "a partition being filled is passed over");
        drop(filling);
        routes.close_queues();
    }

    /// What librdkafka's statistics say of each broker: its node id (-1 for a broker known only from the bootstrap list)
    /// and the bytes received from it.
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
            handed.extend(poll(&mut source, &mut polled).into_iter().map(|r| r.offset));
        }
        let first = handed[0];
        produce_to(&mock, topic, 0, 4);
        while handed.len() < 5 {
            assert!(Instant::now() < deadline, "handed over {} of 5", handed.len());
            handed.extend(poll(&mut source, &mut polled).into_iter().map(|r| r.offset));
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
                match r.partition {
                    0 => handed.push(r.offset),
                    _ => other.push(r.offset),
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

    /// A revoke leaves nothing of the partition uncommitted, so a resize does not wait on it.
    #[test]
    fn a_revoke_leaves_nothing_for_a_resize_to_wait_on() {
        let mut source = super::super::KafkaSource::open(
            &resizing_config(),
            None,
            &Default::default(),
            &Arc::new(Clients::default()),
        )
        .unwrap();
        let record = SourceRecord {
            chunk: crate::io::RecordChunk::of_bytes(b"x"),
            row: 0,
            offset: 4,
            partition: 0,
            topic: Arc::from("a-topic"),
            headers: None,
        };
        source.offsets.read(1, &[record], &[]);
        source.slot.lock().revoked.push(("a-topic".to_string(), 0));
        crate::io::Source::commit(&mut source, &[]).unwrap();
        assert!(source.offsets.is_empty());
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
}
