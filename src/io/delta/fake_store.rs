//! The store the table tests write to and read from.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};

use tokio_util::bytes::Bytes;

use crate::sync::Mutex;

/// What goes wrong with the store's next create.
#[derive(Clone, Copy, Debug)]
pub(super) enum Fault {
    /// It is written, and its answer is an error.
    Lost,
    /// It is written, and its answer is that the object exists: the store's client sent it again after a server error.
    Resent,
    /// It is not written, and its answer is an error.
    Dropped,
    /// Its answer is an error, and it is written only when the test lands it.
    Late,
    /// Another writer's commit, while one is armed in `taken`, takes the version this writer's commit would have
    /// taken.
    Taken,
}

/// An in-memory bucket that does what no test can wait for or bring about in a real one.
#[derive(Debug, Default)]
pub(crate) struct FakeStore {
    pub(crate) inner: Arc<InMemory>,
    /// Each object here is listed that many days older than it is.
    pub(crate) aged: Mutex<HashMap<String, u64>>,
    pub(super) faults: Mutex<VecDeque<Fault>>,
    pub(super) late: Mutex<Option<(Path, PutPayload)>>,
    pub(super) taken: Mutex<Option<PutPayload>>,
    /// While set, a put that may overwrite, such as a checkpoint's, fails.
    pub(super) refuse_overwrites: AtomicBool,
    /// The bucket that answers in place of `inner` once this many more requests are answered.
    pub(super) then: Option<(AtomicUsize, Arc<InMemory>)>,
    /// The parts uploading now, and the most that were ever uploading at once.
    pub(crate) uploading: Arc<Mutex<(usize, usize)>>,
    /// How long a part's upload takes, so that parts sent together are uploading at the same time.
    pub(crate) part_takes: Duration,
    /// Set it, and the next multipart upload fails once `part_takes` has passed.
    pub(crate) fail_next_upload: AtomicBool,
}

/// A multipart upload that counts its parts in [`FakeStore::uploading`].
#[derive(Debug)]
struct Parts {
    inner: Box<dyn MultipartUpload>,
    uploading: Arc<Mutex<(usize, usize)>>,
    part_takes: Duration,
}

#[async_trait]
impl MultipartUpload for Parts {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let (part, uploading, takes) = (self.inner.put_part(data), self.uploading.clone(), self.part_takes);
        {
            let mut counts = uploading.lock();
            counts.0 += 1;
            counts.1 = counts.1.max(counts.0);
        }
        Box::pin(async move {
            tokio::time::sleep(takes).await;
            uploading.lock().0 -= 1;
            part.await
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.inner.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

impl FakeStore {
    /// Counts the request being made, and returns the bucket that answers it.
    fn now(&self) -> &InMemory {
        let one_less = |left: usize| left.checked_sub(1);
        match &self.then {
            Some((left, then)) if left.try_update(Ordering::Relaxed, Ordering::Relaxed, one_less).is_err() => then,
            _ => &self.inner,
        }
    }

    /// Every object in the bucket, by its key.
    pub(super) fn objects(&self) -> BTreeMap<String, Bytes> {
        let all = async {
            let listed: Vec<ObjectMeta> = self.inner.list(None).try_collect().await?;
            let mut objects = BTreeMap::new();
            for meta in listed {
                let bytes = self.inner.get(&meta.location).await?.bytes().await?;
                objects.insert(meta.location.to_string(), bytes);
            }
            Ok::<_, object_store::Error>(objects)
        };
        futures_util::FutureExt::now_or_never(all)
            .expect("memory never waits")
            .expect("every object it lists is there")
    }
}

impl fmt::Display for FakeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FakeStore({})", self.inner)
    }
}

fn lost_answer() -> object_store::Error {
    object_store::Error::Generic {
        store: "FakeStore",
        source: "the connection reset before the answer".into(),
    }
}

#[async_trait]
impl ObjectStore for FakeStore {
    async fn put_opts(&self, to: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let fault = if matches!(opts.mode, PutMode::Create) {
            self.faults.lock().pop_front()
        } else if self.refuse_overwrites.load(Ordering::Relaxed) {
            Some(Fault::Dropped)
        } else {
            None
        };
        let now = self.now();
        match fault {
            None => now.put_opts(to, payload, opts).await,
            Some(Fault::Lost) => {
                now.put_opts(to, payload, opts).await?;
                Err(lost_answer())
            }
            Some(Fault::Resent) => {
                now.put_opts(to, payload.clone(), opts.clone()).await?;
                now.put_opts(to, payload, opts).await
            }
            Some(Fault::Dropped) => Err(lost_answer()),
            Some(Fault::Late) => {
                *self.late.lock() = Some((to.clone(), payload));
                Err(lost_answer())
            }
            Some(Fault::Taken) => {
                let theirs = self.taken.lock().clone();
                if let Some(theirs) = theirs {
                    now.put_opts(to, theirs, opts.clone()).await?;
                }
                now.put_opts(to, payload, opts).await
            }
        }
    }

    async fn put_multipart_opts(&self, to: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        if self.fail_next_upload.swap(false, Ordering::Relaxed) {
            tokio::time::sleep(self.part_takes).await;
            return Err(lost_answer());
        }
        Ok(Box::new(Parts {
            inner: self.now().put_multipart_opts(to, opts).await?,
            uploading: self.uploading.clone(),
            part_takes: self.part_takes,
        }))
    }

    async fn get_opts(&self, from: &Path, opts: GetOptions) -> Result<GetResult> {
        self.now().get_opts(from, opts).await
    }

    fn delete_stream(&self, paths: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.now().delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let aged = self.aged.lock().clone();
        let older = move |mut meta: ObjectMeta| {
            if let Some(days) = aged.get(meta.location.as_ref()) {
                meta.last_modified -= Duration::from_secs(days * 24 * 60 * 60);
            }
            meta
        };
        self.now().list(prefix).map(move |meta| meta.map(&older)).boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.now().list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.now().copy_opts(from, to, opts).await
    }
}
