//! Which part of the process issued a store call (ADR-5559 decision 1).
//!
//! The task is a property of the store handle. A subsystem takes a handle
//! tagged with [`ForTask::for_task`] and every call it makes through that
//! handle counts under its [`StoreTask`] in the
//! [`StoreMetrics`](crate::StoreMetrics) the handle's store already records
//! into. The query path takes a handle from [`ForTask::for_query`], which reads
//! the task of each call from the [`GetPhase`] in scope when the call is
//! issued. Observability only: a tag changes no request and no result.
//!
//! # How the tag reaches the counters
//!
//! The tag is stored in the handle, so a handle moved into `tokio::spawn` takes
//! it along. For the duration of one call the handle also installs the task in
//! a `tokio` task-local, as the S3 connector does for the operation, and the
//! counting layers below read it there: [`InstrumentedStore`] and the scheduled
//! handles of [`ClassedStore`] for a completed call, the HTTP connector for an
//! attempt. A store that ran its inner call on another task would lose it.
//!
//! When a tagged handle is tagged again, or wrapped in a decorator that is
//! itself tagged, the outermost tag counts. A decorator that wraps a tagged
//! handle and counts or routes calls itself asks the handle for its task
//! through [`ObjectStoreBackend::issuing_task`].
//!
//! [`InstrumentedStore`]: crate::InstrumentedStore
//! [`ClassedStore`]: crate::ClassedStore

use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;

use crate::get_latency::{GetPhase, current_phase};
use crate::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, Pin, PinnedRead, PutOptions, PutOutcome, StoreError,
    UploadChecksum,
};

/// Who issued a store call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoreTask {
    Ingest,
    Compaction,
    Maintenance,
    Fold,
    /// The four query tasks mirror the [`GetPhase`] variants of the same name.
    Resolve,
    Plan,
    Probe,
    Scan,
    /// A bench's or a gate's own checks.
    Harness,
    /// The process's housekeeping that serves no tenant request.
    Control,
    /// No tag: a handle nobody tagged, or a query handle used outside any
    /// phase.
    Unattributed,
}

/// Number of [`StoreTask`] variants.
pub const STORE_TASK_COUNT: usize = 11;

impl StoreTask {
    /// Every variant, in [`index`](Self::index) order.
    pub const ALL: [StoreTask; STORE_TASK_COUNT] = [
        StoreTask::Ingest,
        StoreTask::Compaction,
        StoreTask::Maintenance,
        StoreTask::Fold,
        StoreTask::Resolve,
        StoreTask::Plan,
        StoreTask::Probe,
        StoreTask::Scan,
        StoreTask::Harness,
        StoreTask::Control,
        StoreTask::Unattributed,
    ];

    /// Dense array index, `< STORE_TASK_COUNT`.
    pub fn index(self) -> usize {
        match self {
            StoreTask::Ingest => 0,
            StoreTask::Compaction => 1,
            StoreTask::Maintenance => 2,
            StoreTask::Fold => 3,
            StoreTask::Resolve => 4,
            StoreTask::Plan => 5,
            StoreTask::Probe => 6,
            StoreTask::Scan => 7,
            StoreTask::Harness => 8,
            StoreTask::Control => 9,
            StoreTask::Unattributed => 10,
        }
    }

    /// Label value, for an export built on a snapshot.
    pub fn name(self) -> &'static str {
        match self {
            StoreTask::Ingest => "ingest",
            StoreTask::Compaction => "compaction",
            StoreTask::Maintenance => "maintenance",
            StoreTask::Fold => "fold",
            StoreTask::Resolve => "resolve",
            StoreTask::Plan => "plan",
            StoreTask::Probe => "probe",
            StoreTask::Scan => "scan",
            StoreTask::Harness => "harness",
            StoreTask::Control => "control",
            StoreTask::Unattributed => "unattributed",
        }
    }
}

impl From<GetPhase> for StoreTask {
    fn from(phase: GetPhase) -> Self {
        match phase {
            GetPhase::Resolve => StoreTask::Resolve,
            GetPhase::Plan => StoreTask::Plan,
            GetPhase::Probe => StoreTask::Probe,
            GetPhase::Scan => StoreTask::Scan,
            GetPhase::Unattributed => StoreTask::Unattributed,
        }
    }
}

/// Take a tagged handle to a shared store.
///
/// The returned handle forwards every call to the store it came from, so it
/// shares that store's [`StoreMetrics`](crate::StoreMetrics), scheduler and
/// connections; only the task its calls count under differs. The handle it came
/// from keeps its own tag, or none.
pub trait ForTask {
    /// A handle whose calls count under `task`.
    fn for_task(&self, task: StoreTask) -> Arc<dyn ObjectStoreBackend>;

    /// A handle whose calls each count under the task of the
    /// [`current_phase`] when the call is issued, and under
    /// [`StoreTask::Unattributed`] outside any phase.
    fn for_query(&self) -> Arc<dyn ObjectStoreBackend>;
}

impl<T: ObjectStoreBackend + ?Sized> ForTask for Arc<T> {
    fn for_task(&self, task: StoreTask) -> Arc<dyn ObjectStoreBackend> {
        Arc::new(TaggedStore {
            inner: Arc::clone(self),
            tag: Tag::Task(task),
        })
    }

    fn for_query(&self) -> Arc<dyn ObjectStoreBackend> {
        Arc::new(TaggedStore {
            inner: Arc::clone(self),
            tag: Tag::Phase,
        })
    }
}

tokio::task_local! {
    /// The task of the store call being polled. Unset outside a call through a
    /// tagged handle.
    static CURRENT_TASK: StoreTask;
}

fn task_in_scope() -> Option<StoreTask> {
    CURRENT_TASK.try_with(|task| *task).ok()
}

/// The task a count recorded here belongs to: the one a tagged handle further
/// out installed, or [`StoreTask::Unattributed`].
pub(crate) fn current_task() -> StoreTask {
    task_in_scope().unwrap_or(StoreTask::Unattributed)
}

/// The task a call that a decorator passes to `inner` counts under: the one a
/// tagged handle further out installed, else `inner`'s own.
pub(crate) fn task_through(inner: &dyn ObjectStoreBackend) -> StoreTask {
    task_in_scope()
        .or_else(|| inner.issuing_task())
        .unwrap_or(StoreTask::Unattributed)
}

/// Run one store call as `task`, unless a tagged handle further out already
/// named one.
pub(crate) async fn as_task<F: Future>(task: StoreTask, call: F) -> F::Output {
    let task = task_in_scope().unwrap_or(task);
    CURRENT_TASK.scope(task, call).await
}

#[derive(Debug, Clone, Copy)]
enum Tag {
    Task(StoreTask),
    /// The task is the read phase in scope.
    Phase,
}

struct TaggedStore<T: ?Sized> {
    inner: Arc<T>,
    tag: Tag,
}

impl<T: ObjectStoreBackend + ?Sized> TaggedStore<T> {
    fn task(&self) -> StoreTask {
        match self.tag {
            Tag::Task(task) => task,
            Tag::Phase => current_phase().into(),
        }
    }
}

#[async_trait::async_trait]
impl<T: ObjectStoreBackend + ?Sized> ObjectStoreBackend for TaggedStore<T> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        as_task(self.task(), self.inner.put(key, data, opts)).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        as_task(self.task(), self.inner.get(key, range)).await
    }

    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &Pin,
    ) -> Result<PinnedRead, StoreError> {
        as_task(self.task(), self.inner.get_pinned(key, range, pin)).await
    }

    async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
        as_task(self.task(), self.inner.get_with_pin(key, range)).await
    }

    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
        as_task(self.task(), self.inner.pin_of(key)).await
    }

    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        let upload = as_task(self.task(), self.inner.put_multipart(key)).await?;
        Ok(Box::new(TaggedUpload {
            inner: upload,
            store: self,
        }))
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        as_task(self.task(), self.inner.head(key)).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        as_task(self.task(), self.inner.list(prefix, page)).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        as_task(
            self.task(),
            self.inner.list_after(prefix, start_after, page),
        )
        .await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        as_task(self.task(), self.inner.list_delimited(prefix)).await
    }

    async fn list_objects(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<crate::ObjectPage, StoreError> {
        as_task(self.task(), self.inner.list_objects(prefix, page)).await
    }

    async fn list_versions(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<crate::VersionPage, StoreError> {
        as_task(self.task(), self.inner.list_versions(prefix, page)).await
    }

    async fn list_uploads(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<crate::UploadPage, StoreError> {
        as_task(self.task(), self.inner.list_uploads(prefix, page)).await
    }

    async fn list_upload_parts(
        &self,
        key: &str,
        upload_id: &str,
        page: Option<PageToken>,
    ) -> Result<crate::UploadPartsPage, StoreError> {
        as_task(
            self.task(),
            self.inner.list_upload_parts(key, upload_id, page),
        )
        .await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        as_task(self.task(), self.inner.delete(key)).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }

    fn issuing_task(&self) -> Option<StoreTask> {
        Some(self.task())
    }
}

/// A multipart upload whose later calls run as `store`'s task: they are issued
/// after the `put_multipart` call that opened it has returned.
pub(crate) struct TaggedUpload<'a> {
    pub(crate) inner: Box<dyn MultipartUpload + 'a>,
    pub(crate) store: &'a dyn ObjectStoreBackend,
}

#[async_trait::async_trait]
impl MultipartUpload for TaggedUpload<'_> {
    async fn put_part(
        &mut self,
        data: Bytes,
        checksum: Option<UploadChecksum>,
    ) -> Result<(), StoreError> {
        as_task(
            task_through(self.store),
            self.inner.put_part(data, checksum),
        )
        .await
    }

    async fn complete(&mut self) -> Result<PutOutcome, StoreError> {
        as_task(task_through(self.store), self.inner.complete()).await
    }

    async fn abort(&mut self) -> Result<(), StoreError> {
        as_task(task_through(self.store), self.inner.abort()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_indices_are_dense_and_labels_are_pinned() {
        for (expected, task) in StoreTask::ALL.iter().enumerate() {
            assert_eq!(task.index(), expected, "{} index moved", task.name());
        }
        assert_eq!(
            StoreTask::ALL.map(StoreTask::name),
            [
                "ingest",
                "compaction",
                "maintenance",
                "fold",
                "resolve",
                "plan",
                "probe",
                "scan",
                "harness",
                "control",
                "unattributed",
            ]
        );
    }
}
