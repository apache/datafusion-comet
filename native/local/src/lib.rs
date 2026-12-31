// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Query-scoped execution, independent of Spark tasks and JNI.
//!
//! A caller supplies a fresh graph for each execution, or the means to plan each of its
//! partitions, and receives one result stream. The caller owns the Tokio runtime and must keep
//! it running until cleanup finishes. Spark admission and JNI live outside this crate.

pub mod handle;

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, RecordBatchStream, SendableRecordBatchStream,
};
use futures::future::poll_fn;
use futures::task::AtomicWaker;
use futures::{FutureExt, Stream, StreamExt};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// Batches each root partition may always hold ahead of delivery, whatever the read-ahead
/// limit.
const PARTITION_BUFFER: usize = 2;

/// How many partitions may run at once as of now.
pub type RunningLimit = Arc<dyn Fn() -> usize + Send + Sync>;

/// Starts a root partition: its stream, with the query's task context.
pub type PartitionStart =
    Arc<dyn Fn(usize, Arc<TaskContext>) -> Result<SendableRecordBatchStream> + Send + Sync>;

/// One execution's graph and resources. Consumed when execution starts; not a plan cache.
pub struct LocalQuery {
    schema: SchemaRef,
    partitions: usize,
    start: PartitionStart,
    context: Arc<TaskContext>,
    max_running: usize,
    running_limit: Option<RunningLimit>,
    read_ahead: usize,
}

impl LocalQuery {
    /// Takes ownership of a fresh graph and its query-scoped context.
    ///
    /// The root partitions are delivered one after another, in partition order, as Spark returns
    /// the partitions of a result. Up to `max_running` partitions run at once, and another one
    /// starts whenever one finishes, as Spark runs at most as many tasks as it has cores and
    /// starts the next whenever one ends. A partition's operators register their memory
    /// consumers when it starts and are dropped when it finishes, so this also bounds how many
    /// share the memory pool.
    ///
    /// A finished partition waits for its turn with the batches it has not delivered. Once
    /// `max_running` partitions are started and not delivered, another starts only while the
    /// batches they all hold total less than `read_ahead` bytes, so that partitions which finish
    /// ahead of a slow one do not pile up their batches.
    ///
    /// A partition starts its operators on the runtime's blocking pool, so a start that waits,
    /// for instance to register a memory consumer, holds up neither delivery nor a worker. A
    /// failure to start is reported in the partition's turn. Once a partition fails, no other
    /// starts, since none after it can be delivered.
    ///
    /// The running partitions do not wait for their turn: each runs ahead of delivery while the
    /// batches they all hold total less than `read_ahead` bytes, and up to a few batches beyond
    /// that. The root's partitions must not share an exchange: a partition that waits to be
    /// delivered would otherwise leave its exchange buffering for the others.
    ///
    /// The planner must satisfy operator distribution and ordering requirements. It must not
    /// reuse stateful operator instances from another query or attempt.
    pub fn new(
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
        max_running: usize,
        read_ahead: usize,
    ) -> Self {
        let (schema, partitions) = (plan.schema(), plan.output_partitioning().partition_count());
        let start: PartitionStart =
            Arc::new(move |partition, context| plan.execute(partition, context));
        Self::from_partitions(schema, partitions, start, context, max_running, read_ahead)
    }

    /// As [`Self::new`], for a graph whose root partitions `start` plans as each one starts, so
    /// that only the running partitions hold their operators. Each stream must have `schema`.
    /// `start` runs on the blocking pool of the caller's runtime, so it may block, including on
    /// a runtime, as creating a file scan's object store can.
    pub fn from_partitions(
        schema: SchemaRef,
        partitions: usize,
        start: PartitionStart,
        context: Arc<TaskContext>,
        max_running: usize,
        read_ahead: usize,
    ) -> Self {
        Self {
            schema,
            partitions,
            start,
            context,
            max_running: max_running.max(1),
            running_limit: None,
            read_ahead,
        }
    }

    /// Lowers the number of partitions that may run at once to what `limit` returns whenever
    /// another partition would start, and to at least one. Partitions already running keep
    /// running.
    pub fn with_running_limit(mut self, limit: RunningLimit) -> Self {
        self.running_limit = Some(limit);
        self
    }

    /// Starts the first root partitions and exposes one streaming result. No result-wide
    /// collection is performed here.
    pub fn execute(self) -> Result<LocalQueryStream> {
        tokio::runtime::Handle::try_current().map_err(|_| {
            DataFusionError::Execution("LocalQuery requires an active Tokio runtime".into())
        })?;
        let schema = Arc::clone(&self.schema);
        let turn = Arc::new(AtomicUsize::new(0));
        let stream = in_partition_order(&self, Arc::clone(&turn));
        Ok(LocalQueryStream {
            stream: Some(stream),
            query: Some(self),
            schema,
            turn,
        })
    }
}

fn in_partition_order(query: &LocalQuery, turn: Arc<AtomicUsize>) -> SendableRecordBatchStream {
    let mut order = PartitionOrder {
        turn,
        partitions: query.partitions,
        start: Arc::clone(&query.start),
        context: Arc::clone(&query.context),
        runtime: tokio::runtime::Handle::current(),
        next: 0,
        max_running: query.max_running,
        running_limit: query.running_limit.clone(),
        read_ahead: Arc::new(ReadAhead {
            limit: query.read_ahead,
            held: AtomicUsize::new(0),
            delivered: Notify::new(),
            finished: AtomicWaker::new(),
            failed: AtomicBool::new(false),
        }),
        running: VecDeque::new(),
    };
    order.start_partitions();
    Box::pin(RecordBatchStreamAdapter::new(
        Arc::clone(&query.schema),
        order,
    ))
}

/// What the running partitions hold ahead of delivery, shared by them.
struct ReadAhead {
    /// Bytes the partitions may hold before each waits at `PARTITION_BUFFER` batches.
    limit: usize,
    /// Bytes of the batches sent and not yet delivered.
    held: AtomicUsize,
    /// Notified whenever a batch is delivered.
    delivered: Notify,
    /// Woken whenever a partition finishes, so that another can start.
    finished: AtomicWaker,
    /// Set before `finished` once a partition fails. The partitions after it cannot be
    /// delivered, so none starts from then on.
    failed: AtomicBool,
}

/// One root partition running on its own Tokio task, ahead of delivery.
struct Partition {
    /// Each batch with its size in bytes.
    batches: tokio::sync::mpsc::UnboundedReceiver<Result<(RecordBatch, usize)>>,
    /// Batches sent and not yet delivered.
    queued: Arc<AtomicUsize>,
    /// Set once the task has sent the stream's last batch. The channel closes whenever the
    /// task ends, and a runtime that shuts down cancels its tasks, so only this tells that
    /// every batch arrived.
    ended: Arc<AtomicBool>,
    /// Set once the task has dropped the partition's stream, however it ended.
    finished: Arc<AtomicBool>,
    /// The partition's stream. The task locks it only while polling it, so dropping the
    /// partition can take it whenever the task is waiting.
    stream: Arc<Mutex<Slot>>,
    task: JoinHandle<()>,
}

/// A partition's stream over its lifetime.
enum Slot {
    /// The task is starting the partition's operators.
    Starting,
    Running(SendableRecordBatchStream),
    /// The partition was dropped, or its task finished. A task that started the stream after
    /// the partition was dropped drops it.
    Closed,
}

impl Partition {
    fn spawn(order: &PartitionOrder, partition: usize) -> Self {
        let (sender, batches) = tokio::sync::mpsc::unbounded_channel();
        let queued = Arc::new(AtomicUsize::new(0));
        let ended = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        let stream = Arc::new(Mutex::new(Slot::Starting));
        let (task_queued, task_ended, task_finished, polled) = (
            Arc::clone(&queued),
            Arc::clone(&ended),
            Arc::clone(&finished),
            Arc::clone(&stream),
        );
        let read_ahead = Arc::clone(&order.read_ahead);
        let (start, context) = (Arc::clone(&order.start), Arc::clone(&order.context));
        let task = order.runtime.spawn(async move {
            let result = AssertUnwindSafe(async {
                // Off the workers: planning a partition can block, and a worker that blocks on
                // a runtime panics. The started stream goes into the slot on the same thread, so
                // there is no wait in which dropping the partition could not take it.
                let starting = Arc::clone(&polled);
                let started = tokio::task::spawn_blocking(move || {
                    let started = start(partition, context)?;
                    let mut slot = lock(&starting);
                    if matches!(*slot, Slot::Closed) {
                        drop(slot);
                        drop(started);
                        return Ok(false);
                    }
                    *slot = Slot::Running(started);
                    Ok(true)
                })
                .await
                .unwrap_or_else(|_| {
                    Err(DataFusionError::Execution(
                        "Local query partition panicked while starting".into(),
                    ))
                });
                match started {
                    Ok(true) => {}
                    Ok(false) => return,
                    Err(error) => {
                        read_ahead.failed.store(true, Ordering::Release);
                        let _ = sender.send(Err(error));
                        return;
                    }
                }
                loop {
                    // Wait before polling while this partition holds `PARTITION_BUFFER` batches
                    // and the partitions together hold the read-ahead limit. The first partition
                    // is being delivered, so it never waits for long.
                    loop {
                        let delivered = read_ahead.delivered.notified();
                        if task_queued.load(Ordering::Acquire) < PARTITION_BUFFER
                            || read_ahead.held.load(Ordering::Acquire) < read_ahead.limit
                        {
                            break;
                        }
                        delivered.await;
                    }
                    let next = poll_fn(|cx| match &mut *lock(&polled) {
                        Slot::Running(stream) => stream.poll_next_unpin(cx),
                        Slot::Starting | Slot::Closed => Poll::Ready(None),
                    })
                    .await;
                    match next {
                        Some(Ok(batch)) => {
                            let size = batch.get_array_memory_size();
                            task_queued.fetch_add(1, Ordering::AcqRel);
                            read_ahead.held.fetch_add(size, Ordering::AcqRel);
                            if sender.send(Ok((batch, size))).is_err() {
                                return;
                            }
                        }
                        Some(Err(error)) => {
                            read_ahead.failed.store(true, Ordering::Release);
                            let _ = sender.send(Err(error));
                            return;
                        }
                        None => {
                            // A taken stream also ends here, but then nobody reads the flag.
                            task_ended.store(true, Ordering::Release);
                            return;
                        }
                    }
                }
            })
            .catch_unwind()
            .await;
            if result.is_err() {
                read_ahead.failed.store(true, Ordering::Release);
                let _ = sender.send(Err(DataFusionError::Execution(
                    "Local query partition panicked".into(),
                )));
            }
            // Release the operators, and their memory, before another partition takes the slot.
            let stream = std::mem::replace(&mut *lock(&polled), Slot::Closed);
            let _ = std::panic::catch_unwind(AssertUnwindSafe(|| drop(stream)));
            task_finished.store(true, Ordering::Release);
            read_ahead.finished.wake();
        });
        Self {
            batches,
            queued,
            ended,
            finished,
            stream,
            task,
        }
    }
}

impl Drop for Partition {
    /// Drops the partition's stream on the calling thread, since cancelling the task only takes
    /// effect once a Tokio worker is free. See `QueryHandle::cancel`.
    fn drop(&mut self) {
        self.task.abort();
        let stream = std::mem::replace(&mut *lock(&self.stream), Slot::Closed);
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| drop(stream)));
    }
}

/// Delivers the partitions in turn. A partition's error is reported when its turn comes, as
/// Spark's `executeTake` evaluates a later partition only when it needs that partition's rows:
/// a consumer that stops early never sees the failure of a partition it did not reach.
struct PartitionOrder {
    partitions: usize,
    start: PartitionStart,
    context: Arc<TaskContext>,
    runtime: tokio::runtime::Handle,
    /// The first partition not started yet.
    next: usize,
    max_running: usize,
    running_limit: Option<RunningLimit>,
    read_ahead: Arc<ReadAhead>,
    /// Started partitions, the first of which is being delivered.
    running: VecDeque<Partition>,
    /// The partition whose turn it is, shared with the query's stream.
    turn: Arc<AtomicUsize>,
}

impl PartitionOrder {
    fn start_partitions(&mut self) {
        let partitions = self.partitions;
        // Every partition before a failed one has started, so stopping here cannot stall
        // delivery.
        if self.next >= partitions || self.read_ahead.failed.load(Ordering::Acquire) {
            return;
        }
        let limit = self
            .running_limit
            .as_ref()
            .map_or(self.max_running, |limit| limit().clamp(1, self.max_running));
        let mut running = self
            .running
            .iter()
            .filter(|partition| !partition.finished.load(Ordering::Acquire))
            .count();
        while running < limit
            && self.next < partitions
            && (self.running.len() < limit
                || self.read_ahead.held.load(Ordering::Acquire) < self.read_ahead.limit)
        {
            running += 1;
            let partition = Partition::spawn(self, self.next);
            self.running.push_back(partition);
            self.next += 1;
        }
    }

    fn fail(&mut self, error: DataFusionError) -> Poll<Option<Result<RecordBatch>>> {
        self.running.clear();
        self.next = usize::MAX;
        Poll::Ready(Some(Err(error)))
    }
}

impl Stream for PartitionOrder {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            // Registered before the partitions are counted, so a partition that finishes after
            // they are counted wakes this reader to start another.
            self.read_ahead.finished.register(cx.waker());
            self.start_partitions();
            let turn = self.next - self.running.len();
            self.turn.store(turn, Ordering::Release);
            let Some(partition) = self.running.front_mut() else {
                return Poll::Ready(None);
            };
            match partition.batches.poll_recv(cx) {
                Poll::Ready(Some(Ok((batch, size)))) => {
                    partition.queued.fetch_sub(1, Ordering::AcqRel);
                    self.read_ahead.held.fetch_sub(size, Ordering::AcqRel);
                    self.read_ahead.delivered.notify_waiters();
                    return Poll::Ready(Some(Ok(batch)));
                }
                Poll::Ready(Some(Err(error))) => return self.fail(error),
                Poll::Ready(None) if partition.ended.load(Ordering::Acquire) => {
                    self.running.pop_front();
                }
                Poll::Ready(None) => {
                    return self.fail(DataFusionError::Execution(
                        "Local query partition stopped without completing".into(),
                    ))
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Locks `mutex`, ignoring poisoning: the guarded values stay consistent across a panic.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// Owns the graph until EOF, the first error, cancellation, or drop.
///
/// Cancellation requests teardown by dropping DataFusion streams. Spawned tasks finish
/// aborting asynchronously on the caller's runtime; this is not a join barrier.
pub struct LocalQueryStream {
    // Drop streams before releasing our graph/context references.
    stream: Option<SendableRecordBatchStream>,
    query: Option<LocalQuery>,
    schema: SchemaRef,
    turn: Arc<AtomicUsize>,
}

impl LocalQueryStream {
    /// The partition whose turn it is: the one the last batch or error came from, or that is
    /// being waited for.
    pub fn partition(&self) -> usize {
        self.turn.load(Ordering::Acquire)
    }

    /// Stops result delivery and requests cancellation of the whole native execution.
    /// Calling this again, or polling afterwards, is harmless.
    pub fn cancel(&mut self) {
        self.stream = None;
        self.query = None;
    }
}

impl Stream for LocalQueryStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(stream) = self.stream.as_mut() else {
            return Poll::Ready(None);
        };
        let result = stream.as_mut().poll_next(cx);
        if matches!(result, Poll::Ready(None | Some(Err(_)))) {
            self.cancel();
        }
        result
    }
}

impl RecordBatchStream for LocalQueryStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
