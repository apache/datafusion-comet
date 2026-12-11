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

//! Joining the rest of a partition with a sort-merge join, once its probe rows turn out to match
//! many build rows each.
//!
//! A hash join pays for every match with a step along a chain of build rows and with gathers from
//! wherever the matched rows are in the build batch, and once the build side outgrows the CPU
//! cache, most of them miss. A sort-merge join pays once to sort both sides, and then reads the
//! matches of each key in order. So when probe rows match many build rows each, the sort-merge
//! join is several times faster. In TPC-DS q72, the join of `catalog_sales` and `inventory`
//! matches each probe row with hundreds of build rows on the item alone, and its residual filter
//! keeps a few of them.
//!
//! A running inner join switches at the first probe batch boundary where
//!
//! - its probe rows have matched at least `min_matches_per_probe_row` build rows each on average,
//!   counted before the residual filter,
//! - its probe has spent at least `min_nanos_per_match` on each match, which shows that the build
//!   side does not fit in the cache, and
//! - its probe has taken at least `min_probe_to_build_time` times its build. Sorting the build side
//!   costs about as much as building its hash table, so by then the hash join has spent more than
//!   switching costs, however much probe input is left.
//!
//! It reads all three from the `HashJoinExec`'s own metrics. The inner join then stops reading
//! probe batches and finishes the one it has, and a sort-merge join joins its build side with the
//! rest of the probe input. Each probe row is joined by one of the two, which is exact for inner
//! joins, the only join type that switches. The spilled pairs that follow are joined by sort-merge
//! joins too, when their build side fits in memory, and otherwise as hash joins.
//!
//! The build side is one batch in memory, which a `SortExec` could sort only by reserving twice its
//! size at once. So the operator sorts the batch's row indices by the join keys instead, and the
//! sort-merge join reads the rows in that order. Only the probe side is sorted by a `SortExec`,
//! which fails rather than spills if it cannot reserve its merge memory and its first batch. So the
//! join switches only once the memory for both sorts is reserved, beyond what the inner join's hash
//! table, which it drops, had reserved, and a spilled pair after it is sort-merged only then too.
//!
//! The sort reserves that memory for consumers of its own, which a pool can refuse what it granted
//! the join: Comet's `fair_unified` pool limits each consumer that can spill to a share of what the
//! consumers that cannot spill leave. So the join hands what it reserved for the sort's start to
//! the pool, and starts the sort on its first probe batch while the rest of the probe input waits
//! (see [`ProbeSort::try_start`]). Only once the sort holds what it needs, and can spill, does the
//! join drop its hash table. A join whose sort is refused carries on as a hash join without trying
//! again, since the pool would likely refuse the sort for as long as the hash table is held, and a
//! spilled pair whose sort is refused is joined as a hash join.

use std::fmt::Debug;
use std::mem::size_of;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};

use arrow::array::{Array, AsArray, UInt32Array};
use arrow::compute::{lexsort_to_indices, take_record_batch, SortColumn, SortOptions};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::common::{internal_datafusion_err, internal_err, JoinSide, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExprRef, PhysicalSortExpr};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::metrics::{Metric, MetricValue, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, RecordBatchStream, SendableRecordBatchStream};
use futures::{Stream, StreamExt};
use parking_lot::Mutex;

use super::memory::{is_refusal, try_reserve};
use super::source::StreamSourceExec;

/// When an inner join switches to a sort-merge join. See the [module documentation](self).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SortMergeFallback {
    /// Probe rows an inner join reads before it can switch.
    pub min_probe_rows: usize,
    /// Build rows each probe row has matched on average, before the residual filter.
    pub min_matches_per_probe_row: f64,
    /// Time the probe has spent on each match, in nanoseconds.
    pub min_nanos_per_match: f64,
    /// Time the probe has taken, as a multiple of the time the build took.
    pub min_probe_to_build_time: f64,
}

impl Default for SortMergeFallback {
    fn default() -> Self {
        Self {
            min_probe_rows: 16 * 1024,
            min_matches_per_probe_row: 16.0,
            // Between the 10 ns a match of a build side that fits in the cache and the 28 ns or
            // more of one that does not, in TPC-DS q72. See the spilling hash join design doc.
            min_nanos_per_match: 20.0,
            min_probe_to_build_time: 4.0,
        }
    }
}

impl SortMergeFallback {
    /// Switches at the first probe batch boundary after a match, for tests.
    pub fn always() -> Self {
        Self {
            min_probe_rows: 1,
            min_matches_per_probe_row: 0.0,
            min_nanos_per_match: 0.0,
            min_probe_to_build_time: 0.0,
        }
    }
}

/// The metrics of a running inner `HashJoinExec` that decide whether it switches.
pub(super) struct JoinProgress {
    probe_rows: Arc<Metric>,
    /// `avg_fanout`, whose part counts the matches before the residual filter.
    matches: Arc<Metric>,
    probe_time: Arc<Metric>,
    build_time: Arc<Metric>,
}

impl JoinProgress {
    /// Finds the metrics among those of an inner join that has started executing.
    pub(super) fn find(metrics: &MetricsSet) -> Option<Self> {
        let find = |name: &str| {
            metrics
                .iter()
                .find(|metric| metric.value().name() == name)
                .cloned()
        };
        Some(Self {
            probe_rows: find("input_rows")?,
            matches: find("avg_fanout")?,
            probe_time: find("join_time")?,
            build_time: find("build_time")?,
        })
    }

    fn should_switch(&self, fallback: &SortMergeFallback) -> bool {
        let probe_rows = self.probe_rows.value().as_usize();
        if probe_rows < fallback.min_probe_rows {
            return false;
        }
        let MetricValue::Ratio { ratio_metrics, .. } = self.matches.value() else {
            return false;
        };
        let matches = ratio_metrics.part() as f64;
        let probe_nanos = self.probe_time.value().as_usize() as f64;
        let build_nanos = self.build_time.value().as_usize() as f64;
        matches > 0.0
            && matches >= fallback.min_matches_per_probe_row * probe_rows as f64
            && probe_nanos >= fallback.min_nanos_per_match * matches
            && probe_nanos >= fallback.min_probe_to_build_time * build_nanos
    }
}

/// The probe input of an inner join that may switch to a sort-merge join, shared by the inner
/// join, which reads it through [`HandoffStream`], and the operator.
pub(super) struct ProbeHandoff {
    state: Mutex<HandoffState>,
    fallback: SortMergeFallback,
    probe_sort: ProbeSort,
}

struct HandoffState {
    input: Option<SendableRecordBatchStream>,
    /// Set once the inner join has started executing.
    progress: Option<JoinProgress>,
    /// What the switch needs beyond what the inner join's hash table has reserved, which the join
    /// reserves here before it switches: `build_sort_bytes` to sort the build side, and what the
    /// sort of the probe side reserves to start on the probe batch the join switches before.
    sort_memory: MemoryReservation,
    build_sort_bytes: usize,
    /// The sort of the probe side, started on the probe batch the join switched before, once the
    /// join has switched.
    sort: Option<StartedSort>,
    /// Set once the pool has refused the sort of the probe side its start.
    refused: bool,
}

impl ProbeHandoff {
    /// Returns the handoff, and the stream for the inner join to read `input` through. The join
    /// switches only once `sort_memory` has reserved `build_sort_bytes` and what `probe_sort`
    /// needs to start, and `probe_sort` has started.
    pub(super) fn new(
        input: SendableRecordBatchStream,
        fallback: SortMergeFallback,
        probe_sort: ProbeSort,
        sort_memory: MemoryReservation,
        build_sort_bytes: usize,
    ) -> (Arc<Self>, SendableRecordBatchStream) {
        let schema = input.schema();
        let handoff = Arc::new(Self {
            state: Mutex::new(HandoffState {
                input: Some(input),
                progress: None,
                sort_memory,
                build_sort_bytes,
                sort: None,
                refused: false,
            }),
            fallback,
            probe_sort,
        });
        let stream = HandoffStream {
            handoff: Arc::clone(&handoff),
            schema,
        };
        (handoff, Box::pin(stream))
    }

    /// Lets the handoff watch the metrics of the inner join that reads it.
    pub(super) fn watch(&self, progress: Option<JoinProgress>) {
        self.state.lock().progress = progress;
    }

    /// The probe input that the inner join left unread when it switched, sorted, and the memory
    /// reserved for sorting its build side, or None if it did not switch.
    pub(super) fn take_switched_input(
        &self,
    ) -> Option<(SendableRecordBatchStream, MemoryReservation)> {
        let mut state = self.state.lock();
        let sort = state.sort.take()?;
        let input = state.input.take()?;
        Some((sort.finish(input), state.sort_memory.take()))
    }
}

/// The inner join's view of a [`ProbeHandoff`]: the probe input, which ends early at a batch
/// boundary when the join switches.
struct HandoffStream {
    handoff: Arc<ProbeHandoff>,
    schema: SchemaRef,
}

impl Stream for HandoffStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut state = self.handoff.state.lock();
        if state.sort.is_some() {
            return Poll::Ready(None);
        }
        let Some(input) = state.input.as_mut() else {
            return Poll::Ready(None);
        };
        let batch = match ready!(input.poll_next_unpin(cx)) {
            Some(Ok(batch)) => batch,
            None => {
                state.input = None;
                return Poll::Ready(None);
            }
            error => return Poll::Ready(error),
        };
        // The join switches only with probe input left to give the sort-merge join, and starts
        // the probe side's sort on a batch with rows, which is when the sort reserves. Without the
        // memory for both sorts, it carries on, and asks again at the next batch. Once the sort
        // itself is refused, it stops asking.
        let switch = batch.num_rows() > 0
            && !state.refused
            && state
                .progress
                .as_ref()
                .is_some_and(|progress| progress.should_switch(&self.handoff.fallback));
        if !switch {
            return Poll::Ready(Some(Ok(batch)));
        }
        let probe_sort = &self.handoff.probe_sort;
        let start_bytes = probe_sort.start_bytes(sort_batch_bytes(&batch)?);
        if !try_reserve(
            &state.sort_memory,
            state.build_sort_bytes.saturating_add(start_bytes),
        )? {
            return Poll::Ready(Some(Ok(batch)));
        }
        // The sort reserves its start itself, while the hash table is still held.
        state.sort_memory.shrink(start_bytes);
        match probe_sort.try_start(batch.clone())? {
            Some(sort) => {
                state.sort = Some(sort);
                Poll::Ready(None)
            }
            None => {
                state.sort_memory.free();
                state.refused = true;
                Poll::Ready(Some(Ok(batch)))
            }
        }
    }
}

impl RecordBatchStream for HandoffStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

/// What a `SortExec` reserves for `batch`: its memory, and its size when each column is sliced,
/// which counts a buffer that columns share once for each column. Follows
/// `get_reserved_bytes_for_record_batch` in DataFusion, which is not public.
pub(super) fn sort_batch_bytes(batch: &RecordBatch) -> Result<usize> {
    let mut sliced = 0;
    for array in batch.columns() {
        sliced += array.to_data().get_slice_memory_size()?;
        // The slice size of a view array counts only its views, and a slice keeps its data buffers.
        let data_buffers = if let Some(views) = array.as_string_view_opt() {
            views.data_buffers()
        } else if let Some(views) = array.as_binary_view_opt() {
            views.data_buffers()
        } else {
            &[]
        };
        sliced += data_buffers.iter().map(|b| b.capacity()).sum::<usize>();
    }
    Ok(get_record_batch_memory_size(batch).saturating_add(sliced))
}

/// What a `SortExec` reserves for its merge, which DataFusion sorts do only when they can spill.
fn sort_merge_bytes(context: &TaskContext) -> usize {
    if context.runtime_env().disk_manager.tmp_files_enabled() {
        context
            .session_config()
            .options()
            .execution
            .sort_spill_reservation_bytes
    } else {
        0
    }
}

/// Sorts the probe side of a sort-merge join, by the probe keys of a hash join.
#[derive(Clone)]
pub(super) struct ProbeSort {
    ordering: LexOrdering,
    context: Arc<TaskContext>,
}

impl ProbeSort {
    /// Sorts the probe side of `template` in `context`'s pool.
    pub(super) fn try_new(template: &HashJoinExec, context: Arc<TaskContext>) -> Result<Self> {
        Ok(Self {
            ordering: probe_ordering(template)?,
            context,
        })
    }

    /// What the sort reserves before it can spill: its merge memory, and `batch_bytes` for its first
    /// batch, which [`sort_batch_bytes`] gives. For a batch read back from a spill file, whose
    /// columns share no buffers, that is twice the batch's memory.
    pub(super) fn start_bytes(&self, batch_bytes: usize) -> usize {
        sort_merge_bytes(&self.context).saturating_add(batch_bytes)
    }

    /// Starts sorting on `first`, a batch with rows, and returns None if the pool refuses the sort
    /// what it reserves to start: its merge memory and `first`. Past that, the sort spills rather
    /// than fails when the pool refuses it.
    pub(super) fn try_start(&self, first: RecordBatch) -> Result<Option<StartedSort>> {
        let schema = first.schema();
        let gate = Arc::new(Mutex::new(Gate {
            first: Some(first),
            rest: None,
        }));
        let input = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            GateStream(Arc::clone(&gate)),
        ));
        let sort = SortExec::new(self.ordering.clone(), StreamSourceExec::new_arc(input));
        let mut output = sort.execute(0, Arc::clone(&self.context))?;
        // The sort reserves as it inserts `first`, and then waits on the gate, so one poll either
        // fails or leaves it waiting with its reservations made. Nothing waits on the gate after
        // this poll, which is why it needs no waker: the sort-merge join polls the sort again.
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        match output.poll_next_unpin(&mut cx) {
            Poll::Pending if gate.lock().first.is_none() => Ok(Some(StartedSort { output, gate })),
            Poll::Pending => internal_err!("a sort waited before reading its first batch"),
            Poll::Ready(Some(Err(e))) if is_refusal(&e) => Ok(None),
            Poll::Ready(Some(Err(e))) => Err(e),
            Poll::Ready(_) => internal_err!("a sort emitted before the end of its input"),
        }
    }
}

/// A sort of the probe side that has started on its first batch, and waits for the rest.
pub(super) struct StartedSort {
    output: SendableRecordBatchStream,
    gate: Arc<Mutex<Gate>>,
}

impl StartedSort {
    /// The sorted probe side, after the sort has read `rest`.
    pub(super) fn finish(self, rest: SendableRecordBatchStream) -> SendableRecordBatchStream {
        self.gate.lock().rest = Some(rest);
        self.output
    }
}

/// The input of a [`StartedSort`]: its first batch, and then nothing until the rest arrives.
struct Gate {
    first: Option<RecordBatch>,
    rest: Option<SendableRecordBatchStream>,
}

struct GateStream(Arc<Mutex<Gate>>);

impl Stream for GateStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut gate = self.0.lock();
        if let Some(first) = gate.first.take() {
            return Poll::Ready(Some(Ok(first)));
        }
        match gate.rest.as_mut() {
            Some(rest) => rest.poll_next_unpin(cx),
            None => Poll::Pending,
        }
    }
}

/// The order of the probe keys of `template`, in which a sort-merge join reads both sides.
fn probe_ordering(template: &HashJoinExec) -> Result<LexOrdering> {
    LexOrdering::new(
        template
            .on()
            .iter()
            .map(|(_, key)| PhysicalSortExpr::new_default(Arc::clone(key))),
    )
    .ok_or_else(|| internal_datafusion_err!("a hash join has join keys"))
}

/// The memory that sorting the row indices of `rows` build rows by `keys` join keys can take: the
/// indices, and while they are sorted, an index and a key or a reference to it for each row.
pub(super) fn sort_memory(rows: usize, keys: usize) -> usize {
    rows.saturating_mul(2 * size_of::<u32>() + keys * 24)
}

/// A build batch and the order of its rows by the join keys, in which a sort-merge join reads them.
pub(super) struct SortedBuild {
    batch: RecordBatch,
    order: UInt32Array,
}

impl SortedBuild {
    /// Sorts the rows of `batch`, the build side of `template`, by its join keys.
    pub(super) fn try_new(template: &HashJoinExec, batch: RecordBatch) -> Result<Self> {
        let rows = batch.num_rows();
        let keys = template
            .on()
            .iter()
            .map(|(key, _)| {
                Ok(SortColumn {
                    values: key.evaluate(&batch)?.into_array(rows)?,
                    options: Some(SortOptions::default()),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let order = lexsort_to_indices(&keys, None)?;
        Ok(Self { batch, order })
    }

    /// The memory that the order of the rows takes.
    pub(super) fn order_size(&self) -> usize {
        self.order.get_array_memory_size()
    }

    /// The rows in order, in batches of up to `batch_size` rows.
    fn into_stream(self, batch_size: usize) -> SendableRecordBatchStream {
        let Self { batch, order } = self;
        let schema = batch.schema();
        let rows = order.len();
        let batch_size = batch_size.max(1);
        let batches = (0..rows).step_by(batch_size).map(move |start| {
            let indices = order.slice(start, batch_size.min(rows - start));
            Ok(take_record_batch(&batch, &indices)?)
        });
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches),
        ))
    }
}

/// Joins `build` with `probe`, sorted by a [`ProbeSort`], by a sort-merge join, as `template`, an
/// inner join, would join them, and returns the output, with `template`'s schema.
pub(super) fn sort_merge_join(
    template: &HashJoinExec,
    build: SortedBuild,
    probe: SendableRecordBatchStream,
    context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream> {
    let sort_options = vec![SortOptions::default(); template.on().len()];
    let probe = StreamSourceExec::new_arc(probe);
    let build = StreamSourceExec::new_arc(build.into_stream(context.session_config().batch_size()));
    let join: Arc<dyn ExecutionPlan> = Arc::new(SortMergeJoinExec::try_new(
        build,
        probe,
        template.on().to_vec(),
        template.filter().map(left_columns_first).transpose()?,
        template.join_type,
        sort_options,
        template.null_equality(),
    )?);
    let plan: Arc<dyn ExecutionPlan> = match &template.projection {
        Some(projection) => {
            let schema = join.schema();
            let columns = projection.iter().map(|&index| {
                let name = schema.field(index).name();
                let column: PhysicalExprRef = Arc::new(Column::new(name, index));
                (column, name.clone())
            });
            Arc::new(ProjectionExec::try_new(columns, join)?)
        }
        None => join,
    };
    if plan.schema().fields() != template.schema().fields() {
        return internal_err!(
            "the sort-merge join of a hash join emits {:?} instead of {:?}",
            plan.schema(),
            template.schema()
        );
    }
    // The plan reads one stream for each side, so it has a single partition.
    plan.execute(0, context)
}

/// `filter`, with the columns of the left side listed first. In DataFusion 55, `SortMergeJoinExec`
/// passes a filter the columns of the left side and then those of the right side, whatever the
/// order of the filter's own columns, and a filter swapped along with the inputs of its join lists
/// those of the right side first. apache/datafusion#25489 fixes it.
fn left_columns_first(filter: &JoinFilter) -> Result<JoinFilter> {
    let columns = filter.column_indices();
    let (left, right): (Vec<usize>, Vec<usize>) =
        (0..columns.len()).partition(|&column| columns[column].side == JoinSide::Left);
    let order: Vec<usize> = left.into_iter().chain(right).collect();
    // The position of each of the filter's columns in `order`.
    let mut positions = vec![0; order.len()];
    for (position, &column) in order.iter().enumerate() {
        positions[column] = position;
    }
    let expression = Arc::clone(filter.expression())
        .transform(|expr| {
            Ok(match expr.downcast_ref::<Column>() {
                Some(column) => Transformed::yes(Arc::new(Column::new(
                    column.name(),
                    positions[column.index()],
                )) as PhysicalExprRef),
                None => Transformed::no(expr),
            })
        })
        .data()?;
    let schema = filter.schema();
    let fields: Vec<_> = order
        .iter()
        .map(|&column| Arc::clone(&schema.fields()[column]))
        .collect();
    Ok(JoinFilter::new(
        expression,
        order
            .iter()
            .map(|&column| columns[column].clone())
            .collect(),
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
    ))
}
