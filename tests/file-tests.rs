//! The file destination (`io::files`): files open across batches, a commit on the interval, on the bytes held or at the
//! barrier, and a batch complete only once its commit lands. Against an in-memory store, a recording committer and a
//! partitioner by the row's text.

use smeltr::sync::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, Attributes, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::ParquetMetaData;
use smeltr::core::column::DataType;
use smeltr::io::files::{
    CommitError, Committer, DataFile, FileConfig, FileDestination, FileEncoder, FileFormat, FileRow, Layout, Opener,
    ParquetFormat, Partition, Partitioner, Refused, TAKE_BYTES, Tables, Target, Unpartitioned, Writes,
};
use smeltr::io::parquet::{Chunk, Columns, RowGroups, Schema};
use smeltr::io::settings::{Compression, RecordOf};
use smeltr::io::{BatchCompletion, Destination, IoError, ListedColumns, OwnedRecord, Rejection, Unsent, held_bytes};
use smeltr::memory_bank::{MemoryAccount, MemoryBank, MemoryGrant};
use smeltr::plan::config::Payload;

const INTERVAL: Duration = Duration::from_millis(300);
const LONG: Duration = Duration::from_secs(60);
const DEADLINE: Duration = Duration::from_secs(10);

fn raw_schema() -> Schema {
    Schema::new(&DataType::Struct(vec![("_raw".into(), DataType::Str)], false)).unwrap()
}

/// `texts` as the rows of one `{_raw: str}` chunk, each one a record whose value is its text.
fn rows(schema: &Schema, texts: &[&str]) -> Vec<OwnedRecord> {
    rows_of(schema, "_raw", texts)
}

/// `texts` as the rows of one chunk of `schema`, whose one field is `field`, each one a record whose value is its text.
fn rows_of(schema: &Schema, field: &str, texts: &[&str]) -> Vec<OwnedRecord> {
    use smeltr::core::column::{StrBuilder, VarType};
    let mut pool = smeltr::core::buffer::BufferPool::new();
    let mut raw = StrBuilder::new(&mut pool, VarType::Str, texts.len());
    raw.reserve(&mut pool, texts.iter().map(|t| t.len()).sum());
    for text in texts {
        raw.push(text.as_bytes());
    }
    let raw = raw.finish();
    let view = smeltr::format::record::RecordView::from_named([(field, &raw)]);
    let at: Vec<u32> = (0..texts.len() as u32).collect();
    let chunk = Arc::new(Chunk::cut(schema, &[(&view, &at)], 0, &mut pool));
    drop(view);
    raw.reclaim(&mut pool);
    texts
        .iter()
        .enumerate()
        .map(|(row, text)| OwnedRecord {
            value: text.as_bytes().to_vec(),
            payload: Payload::text("_raw"),
            columns: Some(Columns {
                chunk: chunk.clone(),
                row: row as u32,
            }),
            record_of: Some(RecordOf::Route(0)),
            ..OwnedRecord::default()
        })
        .collect()
}

// --- the partitioner ----------------------------------------------------------

/// Partitions a row by the first character of its text: `k=<char>`. A text starting with `!` is refused. The chunk
/// keeps its columns to itself, so the text is looked up by chunk and row, as `partitioned_rows` registered it; a row
/// without columns goes to `k=?`, for the format to refuse.
struct ByFirstChar;

/// Every test row's text by its chunk's address and row. The rows hold their chunk alive, so its address names it
/// for as long as they do.
static TEXTS: LazyLock<Mutex<HashMap<(usize, u32), String>>> = LazyLock::new(Mutex::default);

fn key(columns: &Columns) -> (usize, u32) {
    (Arc::as_ptr(&columns.chunk) as usize, columns.row)
}

/// `rows`, with each row's text registered for `ByFirstChar`.
fn partitioned_rows(schema: &Schema, texts: &[&str]) -> Vec<OwnedRecord> {
    let rows = rows(schema, texts);
    let mut registry = TEXTS.lock();
    for (row, text) in rows.iter().zip(texts) {
        registry.insert(key(row.columns.as_ref().unwrap()), text.to_string());
    }
    rows
}

impl Partitioner for ByFirstChar {
    fn partition(&self, row: &OwnedRecord) -> Result<Partition, String> {
        let Some(columns) = row.columns.as_ref() else {
            return Ok(Partition {
                table: None,
                part: 0,
                path: vec!["k=?".into()],
                values: vec![("k".into(), "?".into())],
            });
        };
        let text = TEXTS
            .lock()
            .get(&key(columns))
            .cloned()
            .expect("a row of a registered chunk");
        let first = text.chars().next().unwrap_or(' ');
        if first == '!' {
            return Err(format!("{text:?} starts with `!`, which the partitioner refuses"));
        }
        Ok(Partition {
            table: None,
            part: 0,
            path: vec![format!("k={first}")],
            values: vec![("k".into(), first.to_string())],
        })
    }
}

/// Partitions a row into the part its value's first byte names, `0` or `1`, under `p=<part>`. The value is the
/// row's text, so the part need not be looked up.
struct ByPartDigit;

impl Partitioner for ByPartDigit {
    fn partition(&self, row: &OwnedRecord) -> Result<Partition, String> {
        let part = (row.value[0] - b'0') as usize;
        Ok(Partition {
            table: None,
            part,
            path: vec![format!("p={part}")],
            values: Vec::new(),
        })
    }
}

// --- the committer ------------------------------------------------------------

#[derive(Clone, Copy)]
enum Answer {
    Ok,
    Conflict,
    Transient,
    Unknown,
    Unfit,
}

#[derive(Default)]
struct Recorded {
    /// Every `commit` call's files, in order.
    commits: Vec<Vec<DataFile>>,
    /// Every path `file_path` named, in order.
    paths: Vec<String>,
}

type Record = Arc<Mutex<Recorded>>;

/// Names files `data/<partition>/<id>.parquet`, records each commit and answers it from the script, repeating the
/// script's last answer once it runs out; `Ok` for an empty script.
struct Recording {
    answers: Arc<Mutex<VecDeque<Answer>>>,
    record: Record,
}

impl Committer for Recording {
    fn file_path(&self, partition: &Partition, id: &str) -> String {
        // A Parquet file's id is a UUID, and that of any other format is 32 hex characters.
        let hex: String = id.split('-').collect();
        assert_eq!(
            hex.len(),
            32,
            "an id of 32 hex characters, with or without dashes: {id}"
        );
        assert!(hex.bytes().all(|b| b.is_ascii_hexdigit()), "a hex id: {id}");
        let mut path = String::from("data");
        for segment in &partition.path {
            path.push('/');
            path.push_str(segment);
        }
        path.push_str(&format!("/{id}.parquet"));
        self.record.lock().paths.push(path.clone());
        path
    }

    fn commit(&mut self, files: &[DataFile]) -> Result<(), CommitError> {
        self.record.lock().commits.push(files.to_vec());
        let mut answers = self.answers.lock();
        let answer = match answers.len() {
            0 => Answer::Ok,
            1 => answers[0],
            _ => answers.pop_front().expect("some"),
        };
        match answer {
            Answer::Ok => Ok(()),
            Answer::Conflict => Err(CommitError::Conflict),
            Answer::Transient => Err(CommitError::Transient("the catalog is away".into())),
            Answer::Unknown => Err(CommitError::Unknown("the answer was lost".into())),
            Answer::Unfit => Err(CommitError::Unfit("another writer changed the table".into())),
        }
    }
}

// --- the destination ----------------------------------------------------------

/// How one put to an `Unsteady` store goes.
#[derive(Clone, Copy, Debug)]
enum Put {
    Fine,
    Fail,
    /// It never answers.
    Hang,
}

/// An in-memory store whose puts go as scripted, one by one, then fine. Once `deletes_hang` is set, its deletes never
/// answer.
#[derive(Debug, Default)]
struct Unsteady {
    inner: InMemory,
    puts: Mutex<VecDeque<Put>>,
    deletes_hang: AtomicBool,
}

impl std::fmt::Display for Unsteady {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Unsteady({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Unsteady {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let put = self.puts.lock().pop_front().unwrap_or(Put::Fine);
        match put {
            Put::Fine => self.inner.put_opts(location, payload, opts).await,
            Put::Fail => Err(object_store::Error::Generic {
                store: "Unsteady",
                source: "the store refused the put".into(),
            }),
            Put::Hang => std::future::pending().await,
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        if self.deletes_hang.load(Ordering::Relaxed) {
            return Box::pin(futures_util::stream::pending());
        }
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

struct Table {
    d: FileDestination,
    account: Arc<MemoryAccount>,
    /// What each batch in flight holds of `account`, as its egress queue takes it.
    grants: HashMap<u64, Option<MemoryGrant>>,
    store: Arc<Unsteady>,
    runtime: Arc<tokio::runtime::Runtime>,
    record: Record,
}

/// The record type of each route, by its index, that a destination writing tables writes.
const ROUTE_RECORDS: [DataType; 3] = [DataType::Str, DataType::I64, DataType::F64];

/// How rows become files of a table that is opened again.
type Again = Box<dyn Fn() -> Result<Layout, IoError> + Send + Sync>;

/// A test destination's settings: the file writer's, its default table's, and what opens the other tables rows name,
/// if they may name any.
struct Config {
    files: FileConfig,
    others: Option<Opener>,
    /// The sort order of a table opened for rows that name none.
    sort_order: Vec<String>,
    layout: Layout,
    /// What opens the default table once it was closed, if a test closes it.
    again: Option<Again>,
    max_file_bytes: usize,
}

impl std::ops::Deref for Config {
    type Target = FileConfig;

    fn deref(&self) -> &FileConfig {
        &self.files
    }
}

impl std::ops::DerefMut for Config {
    fn deref_mut(&mut self) -> &mut FileConfig {
        &mut self.files
    }
}

fn config(schema: &Schema, partitioner: Arc<dyn Partitioner>) -> Config {
    Config {
        others: None,
        sort_order: Vec::new(),
        files: FileConfig {
            commit_interval: INTERVAL,
            head_start: Duration::ZERO,
            stall_after: Duration::from_secs(30),
            attributes: Attributes::new(),
            parts_in_flight: 4,
            encoders: 1,
        },
        layout: Layout {
            format: Arc::new(ParquetFormat::new(vec![schema.clone()], Compression::None.into())),
            partitioner,
        },
        again: None,
        max_file_bytes: 64 * 1024 * 1024,
    }
}

/// The share of memory a test's destination is given, unless the test gives another (`sharing`).
const SHARE: usize = 64 * 1024 * 1024;

/// A destination of `config` whose committer gives `answers`, given a share of [`SHARE`].
fn table(config: Config, answers: &[Answer]) -> Table {
    sharing(config, answers, SHARE)
}

/// A destination of `config` whose committer gives `answers`, its account on a bank of its own of `share` bytes.
fn sharing(config: Config, answers: &[Answer], share: usize) -> Table {
    let store = Arc::new(Unsteady::default());
    let runtime = smeltr::io::objects::runtime().unwrap();
    let record: Record = Arc::default();
    let answers = Arc::new(Mutex::new(answers.iter().copied().collect()));
    let Config {
        files,
        others,
        sort_order,
        layout,
        again,
        max_file_bytes,
    } = config;
    let default = {
        let (store, record) = (store.clone(), record.clone());
        move |layout| {
            let committer = Box::new(Recording {
                answers: answers.clone(),
                record: record.clone(),
            });
            Target::new(layout, store.clone(), committer, max_file_bytes)
        }
    };
    let writes = if others.is_none() && again.is_none() {
        Writes::One(default(layout))
    } else {
        let first = Mutex::new(Some(layout));
        Writes::Tables(Tables {
            sort_order,
            default: "main".into(),
            records: (0..)
                .zip(ROUTE_RECORDS)
                .map(|(r, t)| (RecordOf::Route(r), t.into()))
                .collect(),
            open: Box::new(move |name, record, listed, comment| {
                if name != "main" {
                    return others.as_ref().expect("rows name no other table")(name, record, listed, comment);
                }
                let first = first.lock().take();
                Ok(default(match first {
                    Some(layout) => layout,
                    None => again.as_ref().expect("main opens once")()?,
                }))
            }),
        })
    };
    let account = MemoryBank::new(share).open(share);
    let d = FileDestination::new("table", "d", files, writes, runtime.clone(), account.clone());
    Table {
        d,
        account,
        grants: HashMap::new(),
        store,
        runtime,
        record,
    }
}

impl Table {
    /// Opens the tables `rows` write and hands them over as `batch`, which the destination takes in flight. The batch
    /// holds what its rows and their files do, unless that is more than the destination's share.
    fn deliver(&mut self, batch: u64, rows: &[OwnedRecord]) -> Vec<Rejection> {
        let room = self.account.try_take(2 * held_bytes(rows));
        self.grants.insert(batch, room.ok().flatten());
        self.d.prepare(rows).unwrap();
        self.d.send(batch, rows).unwrap()
    }

    /// Polls, as egress does, until a completion comes or `within` passes: what came.
    fn completions_within(&mut self, within: Duration) -> Result<Vec<BatchCompletion>, IoError> {
        let done = crate::harness::wait_for("a batch to finish", within, || match self.d.poll_completions() {
            Ok(got) if got.is_empty() => None,
            answer => Some(answer),
        })
        .unwrap_or(Ok(Vec::new()))?;
        for completion in &done {
            self.grants.remove(&completion.batch);
        }
        Ok(done)
    }

    /// Polls until `poll_completions` errs or `within` passes.
    fn error_within(&mut self, within: Duration) -> Option<IoError> {
        crate::harness::wait_for("the destination to fail", within, || self.d.poll_completions().err()).ok()
    }

    /// The batches that complete, waiting up to `DEADLINE` for `n` of them.
    fn completed(&mut self, n: usize) -> Vec<u64> {
        self.completed_within(n, DEADLINE)
    }

    /// The batches that complete, waiting up to `within` for `n` of them.
    fn completed_within(&mut self, n: usize, within: Duration) -> Vec<u64> {
        let deadline = Instant::now() + within;
        let mut ids = Vec::new();
        while ids.len() < n && Instant::now() < deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            ids.extend(self.completions_within(left).unwrap().into_iter().map(|c| c.batch));
        }
        ids.sort_unstable();
        ids
    }

    fn commits(&self) -> Vec<Vec<DataFile>> {
        self.record.lock().commits.clone()
    }

    /// Every object in the store, by path.
    fn objects(&self) -> Vec<String> {
        let store = self.store.clone();
        let metas: Vec<object_store::ObjectMeta> = self
            .runtime
            .block_on(async move { store.list(None).try_collect().await })
            .unwrap();
        let mut paths: Vec<String> = metas.into_iter().map(|m| m.location.to_string()).collect();
        paths.sort();
        paths
    }

    /// The file at `path`, read back: its metadata and its `_raw` texts.
    fn read_back(&self, path: &str) -> (Arc<ParquetMetaData>, Vec<String>) {
        self.read_column(path, "_raw")
    }

    /// The file at `path`, read back: its metadata and the texts of its string column `column`.
    fn read_column(&self, path: &str, column: &str) -> (Arc<ParquetMetaData>, Vec<String>) {
        let store = self.store.clone();
        let location = Path::from(path);
        let bytes = self
            .runtime
            .block_on(async move { store.get(&location).await.unwrap().bytes().await })
            .unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let metadata = builder.metadata().clone();
        let mut texts = Vec::new();
        for batch in builder.build().unwrap() {
            let batch = batch.unwrap();
            let values = batch.column_by_name(column).unwrap().as_string::<i32>();
            texts.extend(values.iter().map(|v| v.unwrap().to_string()));
        }
        (metadata, texts)
    }
}

/// The `_raw` column's min and max over `metadata`'s first row group.
fn min_max(metadata: &ParquetMetaData) -> (String, String) {
    let stats = metadata
        .row_group(0)
        .column(0)
        .statistics()
        .expect("statistics are written");
    let text = |b: Option<&[u8]>| String::from_utf8(b.expect("a bound").to_vec()).unwrap();
    (text(stats.min_bytes_opt()), text(stats.max_bytes_opt()))
}

// --- the cases ----------------------------------------------------------------

#[test]
fn rows_of_two_partitions_make_two_files_under_the_committers_paths() {
    let schema = raw_schema();
    let mut t = table(config(&schema, Arc::new(ByFirstChar)), &[]);
    let rows = partitioned_rows(&schema, &["apple", "banana", "avocado", "blueberry", "apricot"]);
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);

    let commits = t.commits();
    assert_eq!(commits.len(), 1, "one commit: {commits:?}");
    let mut files = commits[0].clone();
    files.sort_by(|a, b| a.partition.path.cmp(&b.partition.path));
    assert_eq!(files.len(), 2, "a file per partition: {files:?}");

    let a = &files[0];
    assert_eq!(a.partition.path, vec!["k=a".to_string()]);
    assert_eq!(a.partition.values, vec![("k".to_string(), "a".to_string())]);
    assert!(
        a.path.starts_with("data/k=a/") && a.path.ends_with(".parquet"),
        "{}",
        a.path
    );
    assert_eq!(a.record_count, 3);
    let (metadata, mut texts) = t.read_back(&a.path);
    texts.sort();
    assert_eq!(texts, vec!["apple", "apricot", "avocado"]);
    assert_eq!(metadata.file_metadata().num_rows(), 3);
    assert_eq!(min_max(&metadata), ("apple".to_string(), "avocado".to_string()));
    let written = a.metadata.as_ref().expect("a Parquet file's metadata");
    assert_eq!(written.file_metadata().num_rows(), 3);
    assert_eq!(min_max(written), ("apple".to_string(), "avocado".to_string()));

    let b = &files[1];
    assert_eq!(b.partition.path, vec!["k=b".to_string()]);
    assert!(b.path.starts_with("data/k=b/"), "{}", b.path);
    assert_eq!(b.record_count, 2);
    let (metadata, mut texts) = t.read_back(&b.path);
    texts.sort();
    assert_eq!(texts, vec!["banana", "blueberry"]);
    assert_eq!(min_max(&metadata), ("banana".to_string(), "blueberry".to_string()));

    // The store holds exactly the committed files, each as large as the committer was told.
    let mut paths: Vec<String> = files.iter().map(|f| f.path.clone()).collect();
    paths.sort();
    assert_eq!(t.objects(), paths);
    let store = t.store.clone();
    for f in &files {
        let location = Path::from(f.path.as_str());
        let store = store.clone();
        let meta = t.runtime.block_on(async move { store.head(&location).await }).unwrap();
        assert_eq!(meta.size, f.size_bytes, "{}", f.path);
    }
}

#[test]
fn a_batch_completes_only_after_its_commit() {
    let schema = raw_schema();
    let mut t = table(config(&schema, Arc::new(Unpartitioned)), &[]);
    let rows = rows(&schema, &["one", "two"]);
    assert!(t.deliver(7, &rows).is_empty());

    // Nothing before the interval.
    let early = t.completions_within(INTERVAL / 3).unwrap();
    assert!(early.is_empty(), "completed before the interval: {early:?}");
    assert!(t.commits().is_empty(), "committed before the interval");

    // One completion after it, and the commit it came from.
    assert_eq!(t.completed(1), vec![7]);
    assert_eq!(t.commits().len(), 1);
    assert!(
        t.completions_within(INTERVAL * 2).unwrap().is_empty(),
        "completed twice"
    );
}

#[test]
fn open_files_report_what_they_buffer_until_the_commit_closes_them() {
    let schema = raw_schema();
    let mut t = table(config(&schema, Arc::new(Unpartitioned)), &[]);
    assert_eq!(t.d.open_bytes(), Some(0));
    assert!(t.deliver(7, &rows(&schema, &["one", "two"])).is_empty());
    // The writer thread measures after it takes the batch.
    let open = |t: &Table, held: fn(usize) -> bool| {
        let _ = crate::harness::wait_for("the writer to report the bytes its open files hold", DEADLINE, || {
            held(t.d.open_bytes().unwrap()).then_some(())
        });
        t.d.open_bytes().unwrap()
    };
    assert!(open(&t, |b| b > 0) > 0, "nothing reported open before the commit");
    assert_eq!(t.completed(1), vec![7]);
    assert_eq!(open(&t, |b| b == 0), 0);
}

#[test]
fn the_interval_fires_with_no_new_batch() {
    let schema = raw_schema();
    let mut t = table(config(&schema, Arc::new(Unpartitioned)), &[]);
    let rows = rows(&schema, &["only"]);
    assert!(t.deliver(3, &rows).is_empty());
    // Egress goes idle: nothing is handed over, it only comes back to poll.
    assert_eq!(t.completed(1), vec![3]);
    assert_eq!(t.commits().len(), 1);
}

/// Delivers a batch, then one that holds half as much again, to a destination whose interval never comes, given a share
/// of three times what the first batch holds as the egress queue's account counts it: its rows and as much again for
/// their files. A share that small is committed at half of it, so the first waits and the second forces the one commit.
fn the_second_batch_forces_the_commit(mut c: Config) {
    let schema = raw_schema();
    let small = rows(&schema, &["a"]);
    c.commit_interval = LONG;
    let mut t = sharing(c, &[], three_first_batches());
    assert!(t.deliver(1, &small).is_empty());
    assert!(t.completions_within(Duration::from_millis(500)).unwrap().is_empty());
    assert!(t.commits().is_empty());

    let big: String = "x".repeat(held_bytes(&small) / 2);
    let large = rows(&schema, &[big.as_str()]);
    assert!(t.deliver(2, &large).is_empty());
    assert_eq!(t.completed(2), vec![1, 2]);
    let commits = t.commits();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].iter().map(|f| f.record_count).sum::<u64>(), 2);
}

/// Three times what the first batch of `the_second_batch_forces_the_commit` holds, as the account counts it.
fn three_first_batches() -> usize {
    2 * held_bytes(&rows(&raw_schema(), &["a"])) * 3
}

/// The destination commits at its queue's share of memory less `COMMIT_ROOM`, and at no less than half the share.
#[test]
fn bytes_held_past_the_commit_point_force_a_commit_before_the_interval() {
    the_second_batch_forces_the_commit(config(&raw_schema(), Arc::new(Unpartitioned)));
}

/// Collects the name and level of each event destinations log, from every thread, once installed as the global
/// subscriber.
struct Named(Arc<Mutex<Vec<(String, tracing::Level)>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Named {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let meta = event.metadata();
        if meta.target() == "destinations" {
            self.0.lock().push((meta.name().to_string(), *meta.level()));
        }
    }
}

/// The name and level of each event destinations log while `run` runs.
fn logged(run: impl FnOnce()) -> Vec<(String, tracing::Level)> {
    let events = Arc::new(Mutex::new(Vec::new()));
    // The writer logs on its own thread, which only a global subscriber hears.
    let installed = tracing::subscriber::set_global_default(tracing_subscriber::layer::SubscriberExt::with(
        tracing_subscriber::registry(),
        Named(events.clone()),
    ));
    assert!(
        installed.is_ok(),
        "another test set the global subscriber: run this test by itself"
    );
    run();
    events.lock().clone()
}

/// The levels of the events named `name` among `events`.
fn levels(events: &[(String, tracing::Level)], name: &str) -> Vec<tracing::Level> {
    events
        .iter()
        .filter(|(n, _)| n == name)
        .map(|(_, level)| *level)
        .collect()
}

fn the_second_batch_forces_an_unpartitioned_commit() {
    the_second_batch_forces_the_commit(config(&raw_schema(), Arc::new(Unpartitioned)));
}

/// A commit forced by the records held is logged, so an administrator can see why a destination's files come out small.
#[test]
fn a_commit_forced_by_the_records_held_is_logged() {
    let events = logged(the_second_batch_forces_an_unpartitioned_commit);
    assert_eq!(levels(&events, "committed_for_room").len(), 1);
}

/// Each commit is logged at debug: a destination commits every interval, so at info its lines would crowd out the rest,
/// and a commit that ends no warning logs nothing at info.
#[test]
fn a_commit_is_logged_at_debug() {
    let events = logged(the_second_batch_forces_an_unpartitioned_commit);
    assert_eq!(levels(&events, "committed"), vec![tracing::Level::DEBUG]);
    assert!(levels(&events, "recovered").is_empty());
}

/// A commit that lands after the `commit_failed` warning logs `recovered` at info, so the warning is seen to end.
#[test]
fn a_commit_that_lands_after_a_failure_logs_recovered() {
    let events = logged(|| {
        let schema = raw_schema();
        let mut t = table(
            config(&schema, Arc::new(Unpartitioned)),
            &[Answer::Transient, Answer::Ok],
        );
        assert!(t.deliver(1, &rows(&schema, &["a"])).is_empty());
        assert_eq!(t.completed(1), vec![1]);
    });
    assert_eq!(levels(&events, "commit_failed"), vec![tracing::Level::WARN]);
    assert_eq!(levels(&events, "recovered"), vec![tracing::Level::INFO]);
}

/// Codecs larger than the share raise only the room for open files, not the commit: egress hands over no more than
/// the share, so a commit past it would wait for the interval.
#[test]
fn codecs_larger_than_the_share_leave_the_commit_at_the_share() {
    let mut c = config(&raw_schema(), Arc::new(Unpartitioned));
    c.layout.format = Arc::new(HeavyCodecLines(10 * three_first_batches()));
    the_second_batch_forces_the_commit(c);
}

#[test]
fn a_group_larger_than_a_row_group_is_written_in_several_row_groups() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.max_file_bytes = 4 * TAKE_BYTES;
    let mut t = sharing(c, &[], 8 * TAKE_BYTES);
    // Forty distinct texts of a mebibyte each, uncompressed: more than one row group's worth in one batch.
    let texts: Vec<String> = (0..40u8)
        .map(|i| ((b'a' + i) as char).to_string().repeat(1024 * 1024))
        .collect();
    let rows = rows(&schema, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);

    let commits = t.commits();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].len(), 1, "one file: {:?}", commits[0]);
    let file = &commits[0][0];
    assert_eq!(file.record_count, 40);
    let groups = file
        .metadata
        .as_ref()
        .expect("a Parquet file's metadata")
        .num_row_groups();
    assert!(groups >= 2, "{groups} row groups");
    let (metadata, mut read) = t.read_back(&file.path);
    assert_eq!(metadata.file_metadata().num_rows(), 40);
    read.sort();
    assert_eq!(read, texts);
}

/// The open files' room is smaller than a part, so bytes waiting to make up a part fill the room. The rows after them
/// still go into row groups of many rows.
#[test]
fn a_room_smaller_than_a_part_still_makes_row_groups_of_many_rows() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.commit_interval = LONG;
    let mut t = sharing(c, &[], TAKE_BYTES / 4);
    let texts: Vec<String> = (0..6000).map(|i| format!("{i:08}").repeat(128)).collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    assert!(t.deliver(1, &rows(&schema, &texts)).is_empty());
    t.d.finish();
    assert_eq!(t.completed(1), [1]);
    let files = t.commits().concat();
    let groups: usize = (files.iter())
        .map(|file| file.metadata.as_ref().unwrap().num_row_groups())
        .sum();
    assert!(groups <= 12, "{groups} row groups");
}

#[test]
fn a_row_group_ends_at_the_bytes_asked_past_a_files_share_or_short_of_it() {
    // Forty distinct texts of a mebibyte each, uncompressed.
    let texts: Vec<String> = (0..40u8)
        .map(|i| ((b'a' + i) as char).to_string().repeat(1024 * 1024))
        .collect();
    let small = 4 * 1024 * 1024;
    // A mebibyte of one letter compresses to nearly nothing, so forty fit a small row group counted compressed.
    for (codec, bytes, uncompressed, want) in [
        (Compression::None, 2 * TAKE_BYTES, false, 1..=1),
        (Compression::None, small, false, 10..=14),
        (Compression::Zstd(3), small, false, 1..=1),
        (Compression::Zstd(3), small, true, 10..=14),
    ] {
        let schema = raw_schema().with_row_groups(RowGroups { bytes, uncompressed });
        let mut c = config(&schema, Arc::new(Unpartitioned));
        c.max_file_bytes = 4 * TAKE_BYTES;
        c.layout.format = Arc::new(ParquetFormat::new(vec![schema.clone()], codec.into()));
        let mut t = sharing(c, &[], 8 * TAKE_BYTES);
        let rows = rows(&schema, &texts.iter().map(String::as_str).collect::<Vec<_>>());
        assert!(t.deliver(1, &rows).is_empty());
        assert_eq!(t.completed(1), vec![1]);
        let commits = t.commits();
        let metadata = commits[0][0].metadata.as_ref().expect("a Parquet file's metadata");
        let groups = metadata.num_row_groups();
        assert!(want.contains(&groups), "{groups} row groups of {bytes} bytes");
    }
}

#[test]
fn one_batch_larger_than_max_file_bytes_makes_several_files_none_far_past_the_limit() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.max_file_bytes = 2 * 1024 * 1024;
    let mut t = table(c, &[]);
    // Forty texts of 128 KiB each, all different: five mebibytes, past twice the limit.
    let texts: Vec<String> = (0..40u32).map(|i| format!("{i:04}").repeat(32 * 1024)).collect();
    let rows = rows(&schema, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);

    let files = &t.commits()[0];
    assert!(files.len() >= 3, "{} files", files.len());
    assert!(
        // A file can pass the limit by its page headers and footer.
        files.iter().all(|f| f.size_bytes <= 2 * 1024 * 1024 + 32 * 1024),
        "{:?}",
        files.iter().map(|f| f.size_bytes).collect::<Vec<_>>()
    );
    assert_eq!(files.iter().map(|f| f.record_count).sum::<u64>(), 40);
}

#[test]
fn max_file_bytes_closes_a_file_early_even_within_a_batch_and_the_next_commit_carries_all() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.max_file_bytes = 1;
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    let first = rows(&schema, &["first", "second"]);
    let second = rows(&schema, &["third"]);
    assert!(t.deliver(1, &first).is_empty());
    assert!(t.deliver(2, &second).is_empty());
    t.d.finish();
    assert_eq!(t.completed(2), vec![1, 2]);

    let commits = t.commits();
    assert_eq!(commits.len(), 1, "one commit: {commits:?}");
    let files = &commits[0];
    // A row is past a one-byte limit, so the first batch's two rows go to two files.
    assert_eq!(files.len(), 3, "a file per row of the one partition: {files:?}");
    assert!(
        files
            .iter()
            .all(|f| f.partition == files[0].partition && f.record_count == 1)
    );
    let mut texts: Vec<String> = files.iter().flat_map(|f| t.read_back(&f.path).1).collect();
    texts.sort();
    assert_eq!(texts, vec!["first", "second", "third"]);
}

#[test]
fn a_refused_partition_a_row_without_columns_and_an_unfit_row_are_rejected_at_deliver() {
    let schema = raw_schema();
    let mut t = table(config(&schema, Arc::new(ByFirstChar)), &[]);
    let mut rows = partitioned_rows(&schema, &["fine", "!refused", "no columns", "unfit"]);
    rows[2].columns = None;
    rows[3].unfit = Some("it is not a record".into());

    let mut refused = t.deliver(1, &rows);
    refused.sort_by_key(|r| r.doc);
    let docs: Vec<usize> = refused.iter().map(|r| r.doc).collect();
    assert_eq!(docs, vec![1, 2, 3], "{refused:?}");
    assert!(refused[0].reason.contains("refuses"), "{}", refused[0].reason);
    assert!(refused[1].reason.contains("columns"), "{}", refused[1].reason);
    assert!(refused[2].reason.contains("not a record"), "{}", refused[2].reason);
    for r in &refused {
        let record = r.record.as_ref().expect("deliver holds the row it refuses");
        assert_eq!(record.value, rows[r.doc].value);
    }

    // The one fine row is written and the batch completes with no further refusal.
    let completions = t.completions_within(DEADLINE).unwrap();
    assert_eq!(completions.len(), 1);
    assert_eq!(completions[0].batch, 1);
    assert!(completions[0].rejections.is_empty(), "{:?}", completions[0].rejections);
    let commits = t.commits();
    assert_eq!(commits.len(), 1);
    assert_eq!(commits[0].len(), 1);
    assert_eq!(commits[0][0].record_count, 1);
    assert_eq!(t.read_back(&commits[0][0].path).1, vec!["fine"]);
}

#[test]
fn a_commit_transient_past_stall_after_fails_the_destination_and_leaves_no_finished_file() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.stall_after = Duration::from_secs(1);
    let mut t = table(c, &[Answer::Transient]);
    let rows = rows(&schema, &["lost", "and found"]);
    assert!(t.deliver(1, &rows).is_empty());

    let started = Instant::now();
    let error = t.error_within(DEADLINE).expect("the destination fails");
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "failed after {:?}, before stall_after",
        started.elapsed()
    );
    assert!(error.message.contains("catalog is away"), "{}", error.message);
    assert!(t.commits().len() >= 2, "retried: {} attempts", t.commits().len());

    // The failure is reported once; egress hands the batch over again.
    assert!(t.completions_within(INTERVAL * 2).unwrap().is_empty());
    assert_eq!(t.objects(), Vec::<String>::new(), "the uncommitted data left a file");
}

#[test]
fn files_unfit_for_the_table_fail_the_destination_at_once_and_the_rows_open_it_again() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    let format = c.layout.format.clone();
    c.again = Some(Box::new(move || {
        let partitioner: Arc<dyn Partitioner> = Arc::new(ByFirstChar);
        Ok(Layout {
            format: format.clone(),
            partitioner,
        })
    }));
    let mut t = table(c, &[Answer::Unfit, Answer::Ok]);
    assert!(t.deliver(1, &partitioned_rows(&schema, &["apple"])).is_empty());

    let error = t.error_within(DEADLINE).expect("the destination fails");
    assert!(
        error.message.contains("another writer changed the table"),
        "{}",
        error.message
    );
    assert_eq!(t.commits().len(), 1, "an unfit commit is not tried again");
    assert_eq!(t.objects(), Vec::<String>::new(), "the unfit file is deleted");

    assert!(t.deliver(2, &partitioned_rows(&schema, &["apple"])).is_empty());
    assert_eq!(t.completed(1), [2]);
    assert!(
        t.commits()[1][0].path.starts_with("data/k=a/"),
        "{}",
        t.commits()[1][0].path
    );
}

#[test]
fn a_batch_the_table_no_longer_fits_is_refused_nothing_and_sent_again_in_the_layout_opening_it_again_gives() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.layout.format = Arc::new(UnfitLines);
    c.again = Some(Box::new(|| {
        Ok(Layout {
            format: Arc::new(Lines),
            partitioner: Arc::new(Unpartitioned),
        })
    }));
    let mut t = table(c, &[Answer::Ok]);
    let rows = rows(&schema, &["a", "b"]);

    assert!(t.deliver(1, &rows).is_empty(), "no row is refused");
    let error = t.error_within(DEADLINE).expect("the destination fails");
    assert!(
        error.message.contains("another writer changed the table"),
        "{}",
        error.message
    );
    assert!(t.commits().is_empty());

    assert!(t.deliver(2, &rows).is_empty());
    assert_eq!(t.completed(1), [2]);
    assert_eq!(t.commits().len(), 1);
}

#[test]
fn a_closed_table_that_cannot_be_read_holds_its_rows_until_it_can() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    let opens = AtomicUsize::new(0);
    let format = c.layout.format.clone();
    c.again = Some(Box::new(move || match opens.fetch_add(1, Ordering::Relaxed) {
        0 => Err(IoError::transient("the table cannot be read")),
        _ => Ok(Layout {
            format: format.clone(),
            partitioner: Arc::new(Unpartitioned),
        }),
    }));
    let mut t = table(c, &[Answer::Unfit, Answer::Ok]);
    let rows = rows(&schema, &["a"]);
    assert!(t.deliver(1, &rows).is_empty());
    t.error_within(DEADLINE)
        .expect("the unfit commit fails the destination");

    let error = t.d.prepare(&rows).unwrap_err();
    assert!(!error.is_rejection(), "{}", error.message);
    assert!(error.message.contains("cannot be read"), "{}", error.message);
    assert!(matches!(t.d.send(2, &rows), Err(Unsent::Waits)));
    assert_eq!(t.objects(), Vec::<String>::new(), "no file is written meanwhile");

    assert!(t.deliver(2, &rows).is_empty());
    assert_eq!(t.completed(1), [2]);
    assert_eq!(t.commits().len(), 2);
}

#[test]
fn a_batch_handed_over_after_one_its_generation_failed_on_is_not_written() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.layout.format = Arc::new(Lines);
    let opens = Arc::new(AtomicUsize::new(0));
    let counted = opens.clone();
    // Opened again, the table takes no row the first time, and every row the second.
    c.again = Some(Box::new(move || {
        let format: Arc<dyn FileFormat> = match counted.fetch_add(1, Ordering::Relaxed) {
            0 => Arc::new(UnfitLines),
            _ => Arc::new(Lines),
        };
        Ok(Layout {
            format,
            partitioner: Arc::new(Unpartitioned),
        })
    }));
    let mut t = table(c, &[Answer::Unfit, Answer::Ok]);
    let rows = rows(&schema, &["a"]);
    assert!(t.deliver(1, &rows).is_empty());
    t.error_within(DEADLINE)
        .expect("the unfit commit fails the destination");

    assert!(t.deliver(2, &rows).is_empty());
    crate::harness::wait_for("batch 2 to close the table", DEADLINE, || {
        t.d.prepare(&rows).unwrap();
        (opens.load(Ordering::Relaxed) == 2).then_some(())
    })
    .unwrap();
    assert!(t.deliver(3, &rows).is_empty());
    t.error_within(DEADLINE).expect("batch 2 fails the destination");

    assert!(t.deliver(4, &rows).is_empty());
    assert_eq!(t.completed(1), [4], "batch 3 was taken back with its generation");
}

#[test]
fn rows_an_encoder_still_holds_when_the_table_is_closed_open_no_file_in_its_new_layout() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.layout.format = Arc::new(SlowUnlessUnfit);
    let opened = Arc::new(AtomicBool::new(false));
    let watched = opened.clone();
    c.again = Some(Box::new(move || {
        Ok(Layout {
            format: Arc::new(Watched(watched.clone())),
            partitioner: Arc::new(ByFirstChar),
        })
    }));
    let mut t = table(c, &[Answer::Ok]);
    // The one encoder writes `apple` slowly, with `banana` waiting behind it, as `unfit` reaches the writer.
    for (batch, text) in [(1, "apple"), (2, "banana"), (3, "unfit")] {
        assert!(t.deliver(batch, &partitioned_rows(&schema, &[text])).is_empty());
    }

    t.error_within(DEADLINE).expect("the unfit batch fails the destination");
    assert!(!opened.load(Ordering::Relaxed), "no file opened in the new layout");
    assert!(t.deliver(4, &partitioned_rows(&schema, &["apple"])).is_empty());
    assert_eq!(t.completed(1), [4]);
    assert!(opened.load(Ordering::Relaxed));
}

/// Partitions as `Unpartitioned`, but once armed, holds each row until `open` says to go on.
struct Gated {
    armed: AtomicBool,
    open: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Partitioner for Gated {
    fn partition(&self, row: &OwnedRecord) -> Result<Partition, String> {
        if self.armed.load(Ordering::Relaxed) {
            self.open.lock().recv().expect("the test lets the row go on");
        }
        Unpartitioned.partition(row)
    }
}

#[test]
fn rows_admitted_before_the_table_is_closed_are_not_written_in_its_new_layout() {
    let schema = raw_schema();
    let (go, open) = std::sync::mpsc::channel();
    let gated = Arc::new(Gated {
        armed: AtomicBool::new(false),
        open: Mutex::new(open),
    });
    let mut c = config(&schema, gated.clone());
    let format = c.layout.format.clone();
    c.again = Some(Box::new(move || {
        let partitioner: Arc<dyn Partitioner> = Arc::new(ByFirstChar);
        Ok(Layout {
            format: format.clone(),
            partitioner,
        })
    }));
    let t = table(c, &[Answer::Unfit, Answer::Ok]);
    let send = |batch, text| {
        let rows = partitioned_rows(&schema, &[text]);
        t.d.prepare(&rows).unwrap();
        t.d.send(batch, &rows).unwrap()
    };
    assert!(send(1, "apple").is_empty());
    gated.armed.store(true, Ordering::Relaxed);

    std::thread::scope(|scope| {
        // Admitted in the old layout, and handed over only after the failure that closed the table was polled.
        let late = scope.spawn(|| t.d.send(2, &partitioned_rows(&schema, &["avocado"])));
        crate::harness::wait_for("the unfit commit to fail the destination", DEADLINE, || {
            t.d.poll_completions().err()
        })
        .unwrap();
        gated.armed.store(false, Ordering::Relaxed);
        go.send(()).unwrap();
        assert!(late.join().unwrap().unwrap().is_empty());
    });

    let error = crate::harness::wait_for("the late batch to fail the destination", DEADLINE, || {
        t.d.poll_completions().err()
    })
    .unwrap();
    assert!(error.message.contains("the table was closed"), "{}", error.message);
    assert!(send(3, "avocado").is_empty());
    crate::harness::wait_for("the batch sent again to commit", DEADLINE, || {
        (t.commits().len() == 2).then_some(())
    })
    .unwrap();
    let paths: Vec<String> = t.commits().concat().into_iter().map(|f| f.path).collect();
    assert!(paths[1..].iter().all(|p| p.starts_with("data/k=a/")), "{paths:?}");
}

#[test]
fn a_destination_that_fails_deletes_its_closed_files_side_by_side() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.stall_after = Duration::from_secs(1);
    let mut t = table(c, &[Answer::Transient]);
    t.store.deletes_hang.store(true, Ordering::Relaxed);
    let rows = partitioned_rows(&schema, &["apple", "banana", "cherry", "date", "elderberry", "fig"]);
    assert!(t.deliver(1, &rows).is_empty());

    let started = Instant::now();
    t.error_within(DEADLINE).expect("the destination fails");
    // The commit is retried for `stall_after`, then the six deletes wait `stall_after` together, not one after another.
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "failed after {:?}",
        started.elapsed()
    );
    assert_eq!(t.objects().len(), 6, "no delete answered, so every file is left");
}

#[test]
fn a_destination_that_gives_up_after_a_commit_that_may_have_landed_keeps_its_files() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.stall_after = Duration::from_secs(1);
    let mut t = table(c, &[Answer::Unknown, Answer::Transient]);
    assert!(t.deliver(1, &rows(&schema, &["maybe"])).is_empty());

    t.error_within(DEADLINE).expect("the destination fails");
    let commits = t.commits();
    assert_eq!(
        t.objects(),
        vec![commits[0][0].path.clone()],
        "a snapshot that landed may name the file"
    );
}

#[test]
fn a_commit_retried_after_a_conflict_carries_every_file() {
    let schema = raw_schema();
    let mut t = table(
        config(&schema, Arc::new(ByFirstChar)),
        &[Answer::Conflict, Answer::Conflict, Answer::Ok],
    );
    let rows = partitioned_rows(&schema, &["alpha", "beta", "gamma"]);
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);

    let commits = t.commits();
    assert_eq!(commits.len(), 3, "two conflicts and the commit: {commits:?}");
    for attempt in &commits {
        assert_eq!(attempt.len(), 3, "every file, each time: {attempt:?}");
        let mut paths: Vec<&str> = attempt.iter().map(|f| f.path.as_str()).collect();
        paths.sort_unstable();
        let mut first: Vec<&str> = commits[0].iter().map(|f| f.path.as_str()).collect();
        first.sort_unstable();
        assert_eq!(paths, first, "the same files again");
    }
    let partitions: HashSet<&Partition> = commits[2].iter().map(|f| &f.partition).collect();
    assert_eq!(partitions.len(), 3);
    assert_eq!(t.objects().len(), 3);
}

#[test]
fn the_first_commit_comes_sooner_by_the_head_start_and_the_next_after_a_whole_interval() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.commit_interval = LONG;
    c.head_start = LONG - INTERVAL;
    let mut t = table(c, &[]);
    let rows = rows(&schema, &["one"]);
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed_within(1, LONG / 2), vec![1]);

    assert!(t.deliver(2, &rows).is_empty());
    assert_eq!(t.completed_within(1, INTERVAL * 5), Vec::<u64>::new());
}

#[test]
fn finishing_commits_what_is_held_at_once() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    let rows = rows(&schema, &["now", "please"]);
    assert!(t.deliver(1, &rows).is_empty());
    assert!(t.deliver(2, &rows).is_empty());

    let started = Instant::now();
    t.d.finish();
    assert_eq!(t.completed(2), vec![1, 2]);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "finishing waited for the interval"
    );
    assert_eq!(t.commits().len(), 1, "one commit");
    assert_eq!(t.commits()[0].iter().map(|f| f.record_count).sum::<u64>(), 4);
}

#[test]
fn the_sixty_fifth_partition_closes_the_least_recently_written_file_and_both_are_committed() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    // 65 partitions: one per distinct first character. Two batches, so that the first partition's file is the least
    // recently written when the 65th opens.
    let chars: Vec<char> = ('a'..='z')
        .chain('A'..='Z')
        .chain('0'..='9')
        .chain("-_.".chars())
        .collect();
    assert_eq!(chars.len(), 65);
    let first_texts: Vec<String> = chars[..1].iter().map(|c| format!("{c}-first")).collect();
    let rest_texts: Vec<String> = chars[1..].iter().map(|c| format!("{c}-rest")).collect();
    let first = partitioned_rows(&schema, &first_texts.iter().map(String::as_str).collect::<Vec<_>>());
    let rest = partitioned_rows(&schema, &rest_texts.iter().map(String::as_str).collect::<Vec<_>>());
    assert!(t.deliver(1, &first).is_empty());
    assert!(t.deliver(2, &rest).is_empty());
    t.d.finish();
    assert_eq!(t.completed(2), vec![1, 2]);

    let commits = t.commits();
    assert_eq!(commits.len(), 1, "one commit: {} commits", commits.len());
    let files = &commits[0];
    assert_eq!(files.len(), 65, "a file per partition");
    let partitions: HashSet<&Partition> = files.iter().map(|f| &f.partition).collect();
    assert_eq!(partitions.len(), 65);
    assert!(files.iter().all(|f| f.record_count == 1));
    let closed_early = files
        .iter()
        .find(|f| f.partition.path == vec![format!("k={}", chars[0])])
        .expect("the first partition's file");
    assert_eq!(t.read_back(&closed_early.path).1, vec![first_texts[0].clone()]);
    assert_eq!(t.objects().len(), 65);
}

/// The record of `{text: str}`: a second schema beside `raw_schema`'s.
fn text_schema() -> Schema {
    Schema::new(&DataType::Struct(vec![("text".into(), DataType::Str)], false)).unwrap()
}

#[test]
fn each_part_is_written_on_its_own_schema() {
    let raw = raw_schema();
    let text = text_schema();
    let mut c = config(&raw, Arc::new(ByPartDigit));
    c.layout.format = Arc::new(ParquetFormat::new(
        vec![raw.clone(), text.clone()],
        Compression::None.into(),
    ));
    let mut t = table(c, &[]);
    let mut mixed = rows(&raw, &["0-first", "0-second"]);
    mixed.extend(rows_of(&text, "text", &["1-first"]));
    assert!(t.deliver(1, &mixed).is_empty());
    assert_eq!(t.completed(1), vec![1]);

    let commits = t.commits();
    assert_eq!(commits.len(), 1, "one commit: {commits:?}");
    let mut files = commits[0].clone();
    files.sort_by_key(|f| f.partition.part);
    assert_eq!(files.len(), 2, "a file per part: {files:?}");

    assert!(files[0].path.starts_with("data/p=0/"), "{}", files[0].path);
    let (metadata, mut texts) = t.read_back(&files[0].path);
    texts.sort();
    assert_eq!(texts, vec!["0-first", "0-second"]);
    assert_eq!(metadata.file_metadata().schema_descr().column(0).name(), "_raw");

    assert!(files[1].path.starts_with("data/p=1/"), "{}", files[1].path);
    let (metadata, texts) = t.read_column(&files[1].path, "text");
    assert_eq!(texts, vec!["1-first"]);
    assert_eq!(metadata.file_metadata().schema_descr().column(0).name(), "text");
}

#[test]
fn a_row_not_of_its_parts_schema_or_of_a_part_with_no_schema_is_refused_at_deliver() {
    let raw = raw_schema();
    let text = text_schema();
    let mut c = config(&raw, Arc::new(ByPartDigit));
    c.layout.format = Arc::new(ParquetFormat::new(
        vec![raw.clone(), text.clone()],
        Compression::None.into(),
    ));
    let mut t = table(c, &[]);
    // Part 1 is of `text`; part 2 has no schema.
    let mut mixed = rows(&raw, &["0-fine", "1-raw", "2-nowhere"]);
    mixed.extend(rows_of(&text, "text", &["0-text"]));

    let mut refused = t.deliver(1, &mixed);
    refused.sort_by_key(|r| r.doc);
    let docs: Vec<usize> = refused.iter().map(|r| r.doc).collect();
    assert_eq!(docs, vec![1, 2, 3], "{refused:?}");
    assert!(refused[0].reason.contains("schema"), "{}", refused[0].reason);
    assert!(refused[1].reason.contains("part 2"), "{}", refused[1].reason);
    assert!(refused[2].reason.contains("schema"), "{}", refused[2].reason);

    assert_eq!(t.completed(1), vec![1]);
    let commits = t.commits();
    assert_eq!(commits[0].len(), 1, "{:?}", commits[0]);
    assert_eq!(t.read_back(&commits[0][0].path).1, vec!["0-fine"]);
}

#[test]
fn the_configured_attributes_reach_every_uploaded_file() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    let mut attributes = Attributes::new();
    attributes.insert(
        Attribute::ContentType,
        AttributeValue::from("application/vnd.apache.parquet"),
    );
    attributes.insert(Attribute::StorageClass, AttributeValue::from("STANDARD_IA"));
    c.attributes = attributes.clone();
    let mut t = table(c, &[]);
    let rows = rows(&schema, &["labelled"]);
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);

    let commits = t.commits();
    let location = Path::from(commits[0][0].path.as_str());
    let store = t.store.clone();
    let got = t
        .runtime
        .block_on(async move { store.get(&location).await })
        .unwrap()
        .attributes;
    assert_eq!(got, attributes);
}

/// Takes no row: another writer changed its table.
struct UnfitLines;

impl FileFormat for UnfitLines {
    fn admit(&self, _row: &OwnedRecord, _partition: &mut Partition) -> Result<FileRow, Refused> {
        Err(Refused::Unfit("another writer changed the table".into()))
    }

    fn open(&self, _partition: &Partition) -> Box<dyn FileEncoder> {
        Box::new(LineEncoder::default())
    }

    fn codec_bytes(&self) -> usize {
        0
    }
}

/// As `SlowLines`, but takes no row whose value starts with `u`: another writer changed its table.
struct SlowUnlessUnfit;

impl FileFormat for SlowUnlessUnfit {
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused> {
        match row.value.starts_with(b"u") {
            true => Err(Refused::Unfit("another writer changed the table".into())),
            false => SlowLines.admit(row, partition),
        }
    }

    fn open(&self, partition: &Partition) -> Box<dyn FileEncoder> {
        SlowLines.open(partition)
    }

    fn codec_bytes(&self) -> usize {
        0
    }
}

/// As `Lines`, noting when it opens a file.
struct Watched(Arc<AtomicBool>);

impl FileFormat for Watched {
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused> {
        Lines.admit(row, partition)
    }

    fn open(&self, partition: &Partition) -> Box<dyn FileEncoder> {
        self.0.store(true, Ordering::Relaxed);
        Lines.open(partition)
    }

    fn codec_bytes(&self) -> usize {
        0
    }
}

/// Each row's value as a line, buffered whole until taken.
struct Lines;

/// `Lines`, each write taking `SLOW_WRITE`, so the writer finds its encoders behind.
struct SlowLines;

const SLOW_WRITE: Duration = Duration::from_millis(200);

/// How long one encoder takes to write and commit every slow row it is handed, with room to spare.
const ONE_ENCODER_COMMITS: Duration = Duration::from_secs(60);

/// `Lines`, each file's codec holding this many bytes while it is open.
struct HeavyCodecLines(usize);

/// `Lines` whose files each end at their first take, as a sorted Parquet file does. Two files' codecs leave 4 KiB of
/// the open files' room for rows.
struct LinesEndingAtTake;

/// `HeavyCodecLines` whose writes take `SLOW_WRITE`, as `SlowLines`.
struct SlowHeavyCodecLines(usize);

#[derive(Default)]
struct LineEncoder {
    /// How long each write takes.
    pause: Duration,
    /// What its codec holds.
    codec: usize,
    ends_at_take: bool,
    buffered: Vec<u8>,
    taken: usize,
    rows: u64,
}

impl FileFormat for HeavyCodecLines {
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused> {
        Lines.admit(row, partition)
    }

    fn open(&self, _partition: &Partition) -> Box<dyn FileEncoder> {
        Box::new(LineEncoder {
            codec: self.0,
            ..LineEncoder::default()
        })
    }

    fn codec_bytes(&self) -> usize {
        self.0
    }
}

impl FileFormat for LinesEndingAtTake {
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused> {
        Lines.admit(row, partition)
    }

    fn open(&self, _partition: &Partition) -> Box<dyn FileEncoder> {
        Box::new(LineEncoder {
            ends_at_take: true,
            codec: SHARE / 2 - 2 * 1024,
            ..LineEncoder::default()
        })
    }

    fn codec_bytes(&self) -> usize {
        SHARE / 2
    }
}

impl FileFormat for SlowHeavyCodecLines {
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused> {
        Lines.admit(row, partition)
    }

    fn open(&self, _partition: &Partition) -> Box<dyn FileEncoder> {
        Box::new(LineEncoder {
            codec: self.0,
            pause: SLOW_WRITE,
            ..LineEncoder::default()
        })
    }

    fn codec_bytes(&self) -> usize {
        self.0
    }
}

impl FileFormat for Lines {
    fn admit(&self, row: &OwnedRecord, _partition: &mut Partition) -> Result<FileRow, Refused> {
        Ok(FileRow::Line(row.value.clone()))
    }

    fn open(&self, _partition: &Partition) -> Box<dyn FileEncoder> {
        Box::new(LineEncoder::default())
    }

    fn codec_bytes(&self) -> usize {
        0
    }
}

impl FileFormat for SlowLines {
    fn admit(&self, row: &OwnedRecord, partition: &mut Partition) -> Result<FileRow, Refused> {
        Lines.admit(row, partition)
    }

    fn open(&self, _partition: &Partition) -> Box<dyn FileEncoder> {
        Box::new(LineEncoder {
            pause: SLOW_WRITE,
            ..LineEncoder::default()
        })
    }

    fn codec_bytes(&self) -> usize {
        0
    }
}

impl FileEncoder for LineEncoder {
    fn write(&mut self, rows: &[FileRow]) {
        std::thread::sleep(self.pause);
        assert!(!self.ends_at_take || self.taken == 0, "rows after the file's one take");
        for row in rows {
            let FileRow::Line(line) = row else {
                panic!("Lines admits only lines")
            };
            self.buffered.extend_from_slice(line);
            self.buffered.push(b'\n');
            self.rows += 1;
        }
    }

    fn in_progress_bytes(&self) -> usize {
        self.buffered.len()
    }

    fn memory_bytes(&self) -> usize {
        self.buffered.len() + self.codec
    }

    fn ends_at_take(&self) -> bool {
        self.ends_at_take
    }

    fn take(&mut self) -> Vec<u8> {
        self.taken += self.buffered.len();
        std::mem::take(&mut self.buffered)
    }

    fn bytes_written(&self) -> usize {
        self.taken + self.buffered.len()
    }

    fn rows(&self) -> u64 {
        self.rows
    }

    fn finish(self: Box<Self>) -> (Vec<u8>, Option<smeltr::io::parquet::Written>) {
        (self.buffered, None)
    }
}

#[test]
fn a_format_other_than_parquet_writes_its_own_bytes() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.layout.format = Arc::new(Lines);
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    assert!(t.deliver(1, &rows(&schema, &["one", "two"])).is_empty());
    assert!(t.deliver(2, &rows(&schema, &["three"])).is_empty());
    t.d.finish();
    assert_eq!(t.completed(2), vec![1, 2]);

    let commits = t.commits();
    assert_eq!(commits.len(), 1, "one commit: {commits:?}");
    assert_eq!(commits[0].len(), 1, "one file: {:?}", commits[0]);
    let file = &commits[0][0];
    assert_eq!(file.record_count, 3);
    assert!(file.metadata.is_none(), "metadata of a file that is not Parquet");
    let store = t.store.clone();
    let location = Path::from(file.path.as_str());
    let bytes = t
        .runtime
        .block_on(async move { store.get(&location).await.unwrap().bytes().await })
        .unwrap();
    assert_eq!(&bytes[..], b"one\ntwo\nthree\n");
    assert_eq!(file.size_bytes, bytes.len() as u64);
}

/// Codecs count against the open files' room as takes do: two files whose codecs fill it close the one not being
/// written, so writing to `a`, `b` and `a` again makes three files.
#[test]
fn an_open_files_codec_filling_the_room_closes_it_before_another_partition_is_written() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.layout.format = Arc::new(HeavyCodecLines(SHARE / 2));
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    for (batch, text) in [(1, "a-one"), (2, "b-one"), (3, "a-two")] {
        assert!(t.deliver(batch, &partitioned_rows(&schema, &[text])).is_empty());
    }
    t.d.finish();
    assert_eq!(t.completed(3), vec![1, 2, 3]);
    let commits = t.commits();
    assert_eq!(commits.len(), 1, "one commit: {} commits", commits.len());
    let mut partitions: Vec<String> = commits[0].iter().map(|f| f.partition.path.join("/")).collect();
    partitions.sort();
    assert_eq!(partitions, ["k=a", "k=a", "k=b"]);
}

/// Two partitions' rows fill the open files' room many times, and each time the rows of one file are taken to make room.
/// A file that ends at its take gets no more rows, so its partition's next row opens another.
#[test]
fn a_file_that_ends_at_its_take_gets_no_rows_after_one_that_makes_room() {
    let schema = raw_schema();
    let row = "x".repeat(1024);
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.layout.format = Arc::new(LinesEndingAtTake);
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    for batch in 1..=32 {
        let partition = ["a", "b"][usize::from(batch % 2 == 0)];
        let rows = partitioned_rows(&schema, &[&format!("{partition}{row}")]);
        assert!(t.deliver(batch, &rows).is_empty());
    }
    t.d.finish();
    assert_eq!(t.completed(32), (1..=32).collect::<Vec<_>>());
    let files = t.commits().concat();
    assert_eq!(files.iter().map(|f| f.record_count).sum::<u64>(), 32);
    let files = files.len();
    assert!(
        (3..32).contains(&files),
        "a file that is taken from ends, but not at every row: {files}"
    );
}

/// Twenty-six files of a hundred columns would use more than the open files' room if each opened its columns at its
/// first row. Their rows wait instead, so each partition still gets one file of one row group.
#[test]
fn many_small_files_of_many_columns_are_each_written_whole() {
    let names: Vec<String> = (0..100).map(|c| format!("c{c}")).collect();
    let mut fields = vec![("_raw".into(), DataType::Str)];
    fields.extend(names.iter().map(|name| (name.as_str().into(), DataType::Str)));
    let schema = Schema::new(&DataType::Struct(fields, true)).unwrap();
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    let texts: Vec<String> = ('a'..='z').map(|partition| format!("{partition}-text")).collect();
    let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
    for batch in 1..=4 {
        assert!(t.deliver(batch, &partitioned_rows(&schema, &texts)).is_empty());
    }
    t.d.finish();
    assert_eq!(t.completed(4), [1, 2, 3, 4]);
    let files = t.commits().concat();
    assert_eq!(files.len(), 26);
    for file in &files {
        assert_eq!(file.record_count, 4);
        assert_eq!(file.metadata.as_ref().unwrap().num_row_groups(), 1);
    }
}

/// The codec of the file being written counts too: four files whose codecs each hold under a third of the share close
/// one early, so writing to the four partitions twice makes more than four files.
#[test]
fn the_codec_of_the_file_being_written_counts_against_the_room() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.layout.format = Arc::new(HeavyCodecLines(SHARE * 3 / 10));
    c.commit_interval = LONG;
    let mut t = table(c, &[]);
    let texts = ["a-1", "b-1", "c-1", "d-1", "a-2", "b-2", "c-2", "d-2"];
    for (batch, text) in (1..).zip(texts) {
        assert!(t.deliver(batch, &partitioned_rows(&schema, &[text])).is_empty());
    }
    t.d.finish();
    assert_eq!(t.completed(8), (1..=8).collect::<Vec<_>>());
    let commits = t.commits();
    assert!(commits[0].len() > 4, "{} files", commits[0].len());
}

/// Open files' room under twice one file's codecs grows to hold them, so the destination writes and commits every row.
#[test]
fn a_room_under_its_codecs_grows_to_hold_them() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.layout.format = Arc::new(HeavyCodecLines(SHARE / 2 + 1));
    let mut t = table(c, &[]);
    assert!(t.deliver(1, &partitioned_rows(&schema, &["a-1"])).is_empty());
    t.d.finish();
    assert_eq!(t.completed(1), [1]);
    assert_eq!(t.commits().concat().len(), 1, "one file");
}

/// No further encoder starts once its share could not hold a file's codec twice: with each codec two fifths of the
/// share, one encoder writes every row.
#[test]
fn an_encoder_starts_only_while_its_share_holds_a_files_codec() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    let share = 1024 * 1024 * 1024;
    c.layout.format = Arc::new(SlowHeavyCodecLines(share * 2 / 5));
    c.commit_interval = LONG;
    // So one encoder's rows make one file.
    c.max_file_bytes = share;
    c.encoders = 3;
    let mut t = sharing(c, &[], share);
    // As `an_encoder_behind_starts_another_and_the_commit_carries_every_file` sends them, which starts three.
    let batches = 70;
    for batch in 0..batches {
        let text = format!("{batch}-{}", "x".repeat(1024 * 1024));
        assert!(t.deliver(batch, &rows(&schema, &[&text])).is_empty());
        std::thread::sleep(SLOW_WRITE / 4);
    }
    t.d.finish();
    assert_eq!(
        t.completed_within(batches as usize, ONE_ENCODER_COMMITS),
        (0..batches).collect::<Vec<_>>()
    );
    let commits = t.commits();
    assert_eq!(commits[0].len(), 1, "one encoder's file: {:?}", commits[0]);
}

/// A file past one part goes up in parts and reads back whole. Every smaller file in this module is a single put.
#[test]
fn a_file_larger_than_one_part_reads_back_whole() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.layout.format = Arc::new(Lines);
    let mut t = table(c, &[]);
    // Forty mebibytes of lines: one take of the encoder's output fills several parts.
    let texts: Vec<String> = (0..40u8)
        .map(|i| ((b'a' + i % 26) as char).to_string().repeat(1024 * 1024))
        .collect();
    assert!(
        t.deliver(1, &rows(&schema, &texts.iter().map(String::as_str).collect::<Vec<_>>()))
            .is_empty()
    );
    assert_eq!(t.completed(1), vec![1]);

    let commits = t.commits();
    assert_eq!(commits[0].len(), 1, "one file: {:?}", commits[0]);
    let file = &commits[0][0];
    let store = t.store.clone();
    let location = Path::from(file.path.as_str());
    let bytes = t
        .runtime
        .block_on(async move { store.get(&location).await.unwrap().bytes().await })
        .unwrap();
    let mut expected = texts.join("\n").into_bytes();
    expected.push(b'\n');
    assert!(
        bytes[..] == expected[..],
        "{} bytes, expected {}",
        bytes.len(),
        expected.len()
    );
    assert_eq!(file.size_bytes, bytes.len() as u64);
}

/// A compressed file is held to its limit by its written size: rows that compress well fill one file far past the
/// limit in raw bytes.
#[test]
fn a_compressed_file_is_finished_by_its_written_size() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.layout.format = Arc::new(smeltr::io::lines::LineFormat::new(
        smeltr::io::settings::ObjectFormat::Ndjson,
        smeltr::io::settings::Compression::Gzip(smeltr::io::settings::GzipLevel::Igzip(
            smeltr::io::settings::IgzipLevel::DEFAULT,
        )),
    ));
    c.max_file_bytes = 1024 * 1024;
    let mut t = table(c, &[]);
    // Eight mebibytes of one repeated line, a few kilobytes gzipped.
    let line = format!("{{\"m\":\"{}\"}}", "x".repeat(1000));
    let lines = vec![line.as_str(); 8 * 1024];
    assert!(t.deliver(1, &rows(&schema, &lines)).is_empty());
    assert_eq!(t.completed(1), vec![1]);

    let commits = t.commits();
    assert_eq!(commits[0].len(), 1, "one file: {:?}", commits[0]);
    assert_eq!(commits[0][0].record_count, lines.len() as u64);
}

/// While a core is free, batches that keep coming faster than one encoder writes them start more encoders, each
/// writing its own file; the commit carries every row once.
#[test]
fn an_encoder_behind_starts_another_and_the_commit_carries_every_file() {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(Unpartitioned));
    c.layout.format = Arc::new(SlowLines);
    c.commit_interval = LONG;
    c.encoders = 3;
    let mut t = sharing(c, &[], 1024 * 1024 * 1024);
    // A batch comes four times as fast as an encoder writes one, for long enough that the writer reads a core free
    // twice, `MEASURE_EVERY` apart: once for the second encoder and once for the third.
    let batches = 70;
    let mut sent = Vec::new();
    for batch in 0..batches {
        let text = format!("{batch}-{}", "x".repeat(1024 * 1024));
        assert!(t.deliver(batch, &rows(&schema, &[&text])).is_empty());
        sent.push(text);
        std::thread::sleep(SLOW_WRITE / 4);
    }
    t.d.finish();
    assert_eq!(t.completed(batches as usize), (0..batches).collect::<Vec<_>>());

    let commits = t.commits();
    assert_eq!(commits.len(), 1, "one commit: {commits:?}");
    assert_eq!(commits[0].len(), 3, "a file from each encoder");
    let mut landed = Vec::new();
    for file in &commits[0] {
        let store = t.store.clone();
        let location = Path::from(file.path.as_str());
        let bytes = t
            .runtime
            .block_on(async move { store.get(&location).await.unwrap().bytes().await })
            .unwrap();
        let lines: Vec<String> = bytes
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| String::from_utf8(l.to_vec()).unwrap())
            .collect();
        assert_eq!(file.record_count, lines.len() as u64);
        landed.extend(lines);
    }
    landed.sort();
    sent.sort();
    assert!(landed == sent, "every row lands once");
}

/// Three files are open at a commit and one file's put goes as `put` says: the commit fails, and the files that were
/// put beside it are deleted, so the batches sent again are the only copy of their rows. `encoders` hold the three
/// files one each, or one encoder holds all three, one per partition.
fn one_put_of_three_goes_wrong(put: Put, encoders: usize) {
    let schema = raw_schema();
    let mut c = config(&schema, Arc::new(ByFirstChar));
    c.layout.format = Arc::new(SlowLines);
    c.commit_interval = LONG;
    c.stall_after = Duration::from_secs(1);
    c.encoders = encoders;
    let mut t = sharing(c, &[], 1024 * 1024 * 1024);
    *t.store.puts.lock() = VecDeque::from([Put::Fine, put, Put::Fine]);
    // Each batch is more than a poll's worth, so with encoders to spare each goes to one of its own.
    for (batch, first) in ["a", "b", "c"].into_iter().enumerate() {
        let text = format!("{first}{}", "x".repeat(1024 * 1024));
        assert!(
            t.deliver(batch as u64, &partitioned_rows(&schema, &[text.as_str(); 5]))
                .is_empty()
        );
    }
    t.d.finish();
    assert!(t.error_within(DEADLINE).is_some(), "the commit failed");
    assert!(t.commits().is_empty(), "nothing was committed");
    assert_eq!(t.objects(), Vec::<String>::new(), "the files that landed are deleted");
}

#[test]
fn a_failed_put_fails_the_commit_and_leaves_no_file_on_any_encoder() {
    one_put_of_three_goes_wrong(Put::Fail, 3);
}

#[test]
fn a_put_that_never_answers_fails_the_commit_and_leaves_no_file_on_any_encoder() {
    one_put_of_three_goes_wrong(Put::Hang, 3);
}

#[test]
fn a_put_that_never_answers_beside_two_of_one_encoder_that_landed_leaves_no_file() {
    one_put_of_three_goes_wrong(Put::Hang, 1);
}

// --- many tables --------------------------------------------------------------

/// What a destination's opener did: each table's committer record, by name, and every name it was asked to open,
/// with the record type of the row it was opened for.
#[derive(Default)]
struct Opened {
    records: Mutex<HashMap<String, Record>>,
    stores: Mutex<HashMap<String, Arc<InMemory>>>,
    asked: Mutex<Vec<(String, DataType)>>,
    /// The comment each table was opened with, in the order they were opened.
    comments: Mutex<Vec<Option<String>>>,
    /// What each table was opened with, by name, then all it was asked for.
    listed: Arc<Mutex<Vec<Asked>>>,
}

/// A table's name, and what it was asked for.
type Asked = (String, ListedColumns);

impl Opened {
    fn commits(&self, table: &str) -> Vec<Vec<DataFile>> {
        self.records.lock()[table].lock().commits.clone()
    }

    fn asked(&self) -> Vec<String> {
        self.asked.lock().iter().map(|(name, _)| name.clone()).collect()
    }
}

/// A destination whose default table is `main`, its committer answering `answers`, and which opens each other table a
/// row names as `open` answers for it: its committer's answers, or why it cannot be opened.
fn many(
    answers: &[Answer],
    open: impl Fn(&str) -> Result<Vec<Answer>, IoError> + Send + Sync + 'static,
) -> (Table, Arc<Opened>) {
    many_of(config(&raw_schema(), Arc::new(Unpartitioned)), answers, open)
}

/// As [`many`], the destination of `c`.
fn many_of(
    mut c: Config,
    answers: &[Answer],
    open: impl Fn(&str) -> Result<Vec<Answer>, IoError> + Send + Sync + 'static,
) -> (Table, Arc<Opened>) {
    let opened = Arc::new(Opened::default());
    let asked = opened.clone();
    c.others = Some(Box::new(move |name, record, listed, comment| {
        asked.listed.lock().push((name.to_string(), listed.clone()));
        asked.comments.lock().push(comment);
        asked.asked.lock().push((name.to_string(), record.record.clone()));
        let answers = open(name)?;
        let record = Record::default();
        asked.records.lock().insert(name.to_string(), record.clone());
        let layout = Layout {
            format: Arc::new(ParquetFormat::new(vec![raw_schema()], Compression::None.into())),
            partitioner: Arc::new(Unpartitioned),
        };
        let committer = Box::new(Recording {
            answers: Arc::new(Mutex::new(answers.into())),
            record,
        });
        let store = Arc::new(InMemory::new());
        asked.stores.lock().insert(name.to_string(), store.clone());
        Ok(
            Target::new(layout, store, committer, 64 * 1024 * 1024).asking(Box::new({
                let (added, name) = (asked.listed.clone(), name.to_string());
                move |listed, format| {
                    added.lock().push((name.clone(), listed.clone()));
                    // After a commit, the table is asked for nothing, so that the next files follow the table.
                    if *listed == ListedColumns::default() {
                        return;
                    }
                    let mut options = parquet::file::properties::WriterProperties::builder();
                    for column in &listed.bloom_filters {
                        options = options.set_column_bloom_filter_enabled(column.as_str().into(), true);
                    }
                    format.set_options(options.build(), None);
                }
            })),
        )
    }));
    let t = table(c, answers);
    opened.records.lock().insert("main".into(), t.record.clone());
    (t, opened)
}

/// `texts` as rows, each naming the table its text starts with, before a `:`: `"other:a"` names `other`.
fn naming(texts: &[&str]) -> Vec<OwnedRecord> {
    let mut rows = rows(&raw_schema(), texts);
    for (row, text) in rows.iter_mut().zip(texts) {
        row.placement = text.split_once(':').map(|(table, _)| table.to_string());
        row.record_of = Some(RecordOf::Route(0));
    }
    rows
}

/// The rows `commits` hold, in all.
fn rows_in(commits: &[Vec<DataFile>]) -> u64 {
    commits.iter().flatten().map(|f| f.record_count).sum()
}

#[test]
fn a_batch_naming_a_table_not_open_waits_until_prepare_opens_it_and_each_table_commits_its_own_rows() {
    let (mut t, opened) = many(&[], |_| Ok(Vec::new()));
    let rows = naming(&["a", "other:b", "main:c", "other:d"]);
    assert!(matches!(t.d.send(1, &rows), Err(Unsent::Waits)));
    t.d.prepare(&rows).unwrap();
    assert_eq!(opened.asked(), ["other"], "a row naming the default table goes to it");
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);
    assert_eq!(rows_in(&opened.commits("main")), 2);
    assert_eq!(rows_in(&opened.commits("other")), 2);
}

/// A table is asked once for each list its rows name, starting with the lists of the rows it is opened for. A batch that
/// names a list the table was not asked for waits until `prepare` asks for it. Files opened from then on carry its bloom
/// filters.
#[test]
fn a_table_is_asked_once_for_each_bloom_filter_and_sort_order_its_rows_name() {
    let (mut t, opened) = many(&[], |_| Ok(Vec::new()));
    let listed = |filters: &[&str], order: &[&str]| ListedColumns {
        bloom_filters: filters.iter().map(|f| f.to_string()).collect(),
        sort_order: (!order.is_empty()).then(|| order.iter().map(|c| c.to_string()).collect()),
    };
    let named = |texts: &[&str], lists: &[ListedColumns]| {
        let mut rows = naming(texts);
        for (row, listed) in rows.iter_mut().zip(lists) {
            row.listed = Some(Arc::new(listed.clone()));
        }
        rows
    };
    let filtered = |t: &str, batch: usize| {
        let commit = &opened.commits(t)[batch];
        let metadata = commit[0].metadata.as_ref().expect("a Parquet file's metadata");
        metadata.row_group(0).column(0).bloom_filter_offset().is_some()
    };

    // `main` takes nothing a row lists, so a row for it that lists something waits for nothing. `other` opens with every
    // filter its rows name and the first order, and is asked for each list, so that it can say which order it keeps.
    let (first, second) = (listed(&["x"], &["b", "a"]), listed(&["y"], &["a"]));
    let rows = named(
        &["other:a", "other:b", "c"],
        &[first.clone(), second.clone(), listed(&["z"], &[])],
    );
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);
    let lists: Vec<ListedColumns> = opened.listed.lock().iter().map(|(_, listed)| listed.clone()).collect();
    let after_commit = ListedColumns::default();
    assert_eq!(
        lists,
        [listed(&["x", "y"], &["b", "a"]), first.clone(), second, after_commit]
    );
    assert!(!filtered("other", 0), "no file has a column x or y");

    let rows = named(&["other:a", "other:b"], &[first, listed(&["_raw"], &[])]);
    assert!(matches!(t.d.send(2, &rows), Err(Unsent::Waits)));
    assert!(t.deliver(2, &rows).is_empty());
    assert_eq!(t.completed(1), vec![2]);
    assert_eq!(opened.listed.lock().len(), 6, "one new list, and the commit");
    assert!(
        filtered("other", 1),
        "the file opened after `_raw` was added carries its filter"
    );

    assert!(
        t.d.send(3, &rows).unwrap().is_empty(),
        "it was asked for both, so nothing waits"
    );
    assert_eq!(t.completed(1), vec![3]);
}

/// A table opened for rows that name no sort order is asked for the destination's, beside the bloom filters they name. One
/// whose rows name an order, or an empty one, is not.
#[test]
fn a_table_whose_rows_name_no_sort_order_is_asked_for_the_destinations() {
    let mut c = config(&raw_schema(), Arc::new(Unpartitioned));
    c.sort_order = vec!["host".into()];
    let (mut t, opened) = many_of(c, &[], |_| Ok(Vec::new()));
    let listed = |filters: &[&str], order: &[&str]| ListedColumns {
        bloom_filters: filters.iter().map(|f| f.to_string()).collect(),
        sort_order: (!order.is_empty()).then(|| order.iter().map(|c| c.to_string()).collect()),
    };
    let mut rows = naming(&["plain:a", "filtered:b", "sorted:c", "unsorted:d"]);
    rows[1].listed = Some(Arc::new(listed(&["x"], &[])));
    rows[2].listed = Some(Arc::new(listed(&[], &["time"])));
    let no_order = ListedColumns {
        sort_order: Some(Vec::new()),
        ..Default::default()
    };
    rows[3].listed = Some(Arc::new(no_order.clone()));
    t.d.prepare(&rows).unwrap();
    let asked_of = |table: &str| -> Vec<ListedColumns> {
        (opened.listed.lock().iter())
            .filter(|(name, _)| name == table)
            .map(|(_, listed)| listed.clone())
            .collect()
    };
    // The first is what the table is opened with, and the rest what it is asked for then.
    let default = listed(&[], &["host"]);
    assert_eq!(asked_of("plain"), [default.clone(), default.clone()]);
    assert_eq!(
        asked_of("filtered"),
        [listed(&["x"], &["host"]), listed(&["x"], &[]), default]
    );
    let own = listed(&[], &["time"]);
    assert_eq!(asked_of("sorted"), [own.clone(), own]);
    assert_eq!(asked_of("unsorted"), [ListedColumns::default(), no_order]);
    assert!(t.deliver(1, &rows).is_empty(), "no row waits for the default order");
}

#[test]
fn each_table_is_opened_for_the_record_type_of_the_first_row_for_it_the_destination_writes() {
    let (mut t, opened) = many(&[], |_| Ok(Vec::new()));
    // `one`'s first row is of no record type the destination writes, so `one` is opened for its second row's.
    let mut rows = naming(&["one:z", "one:a", "two:b", "one:c", "three:d"]);
    for (row, route) in rows.iter_mut().zip([None, Some(1), Some(2), Some(0), None]) {
        row.record_of = route.map(RecordOf::Route);
    }
    let refused = t.deliver(1, &rows);
    assert_eq!(refused.len(), 1);
    assert!(refused[0].reason.contains("record type"), "{}", refused[0].reason);
    let mut asked = opened.asked.lock().clone();
    asked.sort_by(|a, b| a.0.cmp(&b.0));
    let [_, one, two] = ROUTE_RECORDS;
    assert_eq!(asked, [("one".to_string(), one), ("two".to_string(), two)]);
}

#[test]
fn a_table_that_refuses_to_open_refuses_its_rows_until_the_next_commit() {
    let (mut t, opened) = many(&[], |_| Err(IoError::rejected("auto create is off")));
    let rows = naming(&["a", "gone:b"]);
    t.d.prepare(&rows).unwrap();
    let refused = t.deliver(1, &rows);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].reason, "auto create is off");
    assert_eq!(t.completed(1), vec![1]);
    // The commit forgets the refusal: the table is opened again for the next row that names it.
    assert!(matches!(t.d.send(2, &rows), Err(Unsent::Waits)));
    t.d.prepare(&rows).unwrap();
    assert_eq!(opened.asked(), ["gone", "gone"]);
}

/// How long a table takes to open: many commit intervals of [`tables_a_batch_names_stay_open_while_the_others_open`].
const OPENING: Duration = Duration::from_millis(30);

/// Every table a batch names stays open, or refused, until the batch is handed over, however many commits pass while the
/// others open.
#[test]
fn tables_a_batch_names_stay_open_while_the_others_open() {
    let mut c = config(&raw_schema(), Arc::new(Unpartitioned));
    c.commit_interval = Duration::from_millis(1);
    let (mut t, opened) = many_of(c, &[], |name| {
        std::thread::sleep(OPENING);
        match name {
            "gone" => Err(IoError::rejected("auto create is off")),
            _ => Ok(Vec::new()),
        }
    });
    let refused = crate::harness::fake::hand_over(&t.d, 1, &naming(&["one:a", "two:b", "gone:c"])).unwrap();
    assert_eq!(refused.len(), 1);
    assert_eq!(t.completed(1), vec![1]);
    assert_eq!(rows_in(&opened.commits("one")), 1);
}

/// A table opens with the first description its rows give that is not blank, as a comment.
#[test]
fn a_table_opens_with_the_first_description_of_its_rows() {
    let (t, opened) = many(&[], |_| Ok(Vec::new()));
    let mut rows = naming(&["one:a", "one:b", "one:c", "one:d"]);
    for (row, description) in rows
        .iter_mut()
        .zip([None, Some(" \n"), Some("The\nfirst"), Some("later")])
    {
        row.table_description = description.map(str::to_string);
    }
    rows.extend(naming(&["two:e"]));
    t.d.prepare(&rows[..4]).unwrap();
    t.d.prepare(&rows[4..]).unwrap();
    assert_eq!(*opened.comments.lock(), [Some("The first".to_string()), None]);
}

#[test]
fn a_table_that_cannot_be_reached_holds_its_batch() {
    let (t, opened) = many(&[], |_| Err(IoError::transient("the catalog is away")));
    let rows = naming(&["a", "away:b"]);
    let held = t.d.prepare(&rows).unwrap_err();
    assert!(!held.is_rejection(), "{held}");
    assert!(matches!(t.d.send(1, &rows), Err(Unsent::Waits)));
    assert_eq!(opened.asked(), ["away"]);
}

#[test]
fn a_table_without_rows_since_the_last_commit_is_closed() {
    let (mut t, opened) = many(&[], |_| Ok(Vec::new()));
    let rows = naming(&["other:a"]);
    t.d.prepare(&rows).unwrap();
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);
    // It had rows since the commit before, so it stays open.
    assert!(t.deliver(2, &naming(&["other:b", "c"])).is_empty());
    assert_eq!(t.completed(1), vec![2]);
    assert!(t.deliver(3, &naming(&["d"])).is_empty());
    assert_eq!(t.completed(1), vec![3]);
    assert!(matches!(t.d.send(4, &rows), Err(Unsent::Waits)));
    assert_eq!(opened.asked(), ["other"]);
}

#[test]
fn a_table_whose_files_landed_is_not_committed_again_while_another_retries() {
    let (mut t, opened) = many(&[Answer::Transient, Answer::Ok], |_| Ok(Vec::new()));
    let rows = naming(&["a", "other:b"]);
    t.d.prepare(&rows).unwrap();
    assert!(t.deliver(1, &rows).is_empty());
    assert_eq!(t.completed(1), vec![1]);
    assert_eq!(opened.commits("main").len(), 2, "tried again");
    assert_eq!(opened.commits("other").len(), 1, "landed at once");
}

#[test]
fn a_table_whose_commit_answer_was_lost_keeps_its_files_while_one_that_failed_outright_deletes_its_own() {
    let (mut t, opened) = many(&[Answer::Unfit], |_| Ok(vec![Answer::Unknown]));
    let rows = naming(&["a", "other:b"]);
    t.d.prepare(&rows).unwrap();
    assert!(t.deliver(1, &rows).is_empty());

    t.error_within(DEADLINE).expect("the destination fails");
    let store = opened.stores.lock()["other"].clone();
    let kept: Vec<object_store::ObjectMeta> = t
        .runtime
        .block_on(async move { store.list(None).try_collect().await })
        .unwrap();
    let committed = opened.commits("other");
    assert_eq!(
        kept.iter().map(|m| m.location.to_string()).collect::<Vec<_>>(),
        vec![committed[0][0].path.clone()],
        "a snapshot that landed may name the file"
    );
    assert_eq!(t.objects(), Vec::<String>::new(), "no snapshot names the unfit file");
}

#[test]
fn a_table_a_queued_batch_names_stays_open_through_the_commits_before_it() {
    let mut c = config(&raw_schema(), Arc::new(Unpartitioned));
    c.commit_interval = Duration::ZERO;
    // The default table's first commit is tried again after a backoff, while the batches below queue behind it.
    let (mut t, opened) = many_of(c, &[Answer::Transient, Answer::Ok], |_| Ok(Vec::new()));
    assert!(t.deliver(1, &naming(&["a"])).is_empty());
    let named = naming(&["other:b"]);
    t.d.prepare(&named).unwrap();
    assert!(t.deliver(2, &named).is_empty());
    assert!(t.deliver(3, &naming(&["c"])).is_empty());
    assert!(t.deliver(4, &naming(&["d"])).is_empty());
    assert!(t.deliver(5, &naming(&["other:e"])).is_empty());
    assert_eq!(t.completed(5), vec![1, 2, 3, 4, 5]);
    assert_eq!(rows_in(&opened.commits("other")), 2);
}
