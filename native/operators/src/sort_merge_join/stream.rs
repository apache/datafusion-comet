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

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::buffer::BooleanBuffer;
use arrow::compute::{concat_batches, SortOptions};
use arrow::datatypes::SchemaRef;
use datafusion::common::config::SpillCompression;
use datafusion::common::{JoinType, Result};
use datafusion::execution::disk_manager::DiskManager;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr_common::utils::evaluate_expressions_to_arrays;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, SpillMetrics, Time,
};
use datafusion::physical_plan::spill::get_record_batch_memory_size;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{stream, StreamExt};
use parking_lot::Mutex;

use super::filter::{
    PairFilter, Track, GROUP_TRACKER, NO_TRACKER, ROWS_COMPLETE, SMALL_GROUP, SMALL_GROUP_END,
    SMALL_GROUP_ROWS,
};
use super::keys::{BatchKeys, KeyEncoder};
use super::output::{unset_ranges, OutputBuilder, SideColumns};
use super::spill::{GroupSpill, SpillArgs, SpillReader};
use super::InputColumns;
use crate::spilling_hash_join::is_refusal;

pub(super) fn is_supported_join_type(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
    )
}

/// The join's memory consumer. Each held batch takes its own share of the reservation and
/// returns it when dropped. Growing or shrinking the reservation calls into the JVM, and the join
/// keeps taking shares of about the size of those it just gave back: the next input batch, or
/// the next output batch once the batches the last one referred to are released. So bytes given
/// back are kept as slack for later shares, up to four times the largest share taken, and the
/// reservation is what is alive plus at most that slack.
pub(super) struct MemTracker {
    reservation: MemoryReservation,
    shares: Mutex<Shares>,
    peak: Gauge,
}

#[derive(Default)]
struct Shares {
    held: usize,
    largest: usize,
}

impl MemTracker {
    pub fn new(reservation: MemoryReservation, peak: Gauge) -> Self {
        Self {
            reservation,
            shares: Mutex::new(Shares::default()),
            peak,
        }
    }

    fn try_track(self: &Arc<Self>, bytes: usize) -> Result<Tracked> {
        self.take(bytes, |r, n| r.try_grow(n))
    }

    pub fn track_infallible(self: &Arc<Self>, bytes: usize) -> Tracked {
        self.take(bytes, |r, n| {
            r.grow(n);
            Ok(())
        })
        .expect("growing a reservation is infallible")
    }

    fn take(
        self: &Arc<Self>,
        bytes: usize,
        grow: impl FnOnce(&MemoryReservation, usize) -> Result<()>,
    ) -> Result<Tracked> {
        let mut shares = self.shares.lock();
        let free = self.reservation.size() - shares.held;
        if bytes > free {
            grow(&self.reservation, bytes - free)?;
        }
        shares.held += bytes;
        shares.largest = shares.largest.max(bytes);
        self.peak.set_max(self.reservation.size());
        Ok(Tracked {
            bytes,
            tracker: Arc::clone(self),
        })
    }

    fn give_back(&self, bytes: usize) {
        let mut shares = self.shares.lock();
        shares.held -= bytes;
        let slack = self.reservation.size() - shares.held;
        let keep = 4 * shares.largest;
        if slack > keep {
            self.reservation.shrink(slack - keep);
        }
    }
}

/// A share of the join's reservation, given back on drop.
pub(super) struct Tracked {
    bytes: usize,
    tracker: Arc<MemTracker>,
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.tracker.give_back(self.bytes);
    }
}

/// An input batch the join holds, with its share of the reservation.
pub(super) struct HeldBatch {
    pub batch: RecordBatch,
    _tracked: Tracked,
}

/// Join keys with their share of the reservation.
struct TrackedKeys {
    keys: BatchKeys,
    _tracked: Tracked,
}

/// An input batch at a cursor, with its join keys. The keys are dropped with the cursor unless a
/// key group refers to them, while the batch lives on as long as a key group or the output
/// refers to it.
struct KeyedBatch {
    held: Arc<HeldBatch>,
    keys: Arc<TrackedKeys>,
}

impl KeyedBatch {
    fn num_rows(&self) -> usize {
        self.held.batch.num_rows()
    }

    fn keys(&self) -> &BatchKeys {
        &self.keys.keys
    }

    fn is_null(&self, row: usize) -> bool {
        self.keys().is_null(row)
    }

    /// The end of the run of rows from `start` equal to the group key.
    fn run_end(&self, start: usize, key: &GroupKey) -> usize {
        self.keys()
            .run_end(start, self.num_rows(), key.keys(), key.row)
    }
}

/// One input, read a batch at a time.
struct Cursor {
    input: SendableRecordBatchStream,
    key_exprs: Vec<PhysicalExprRef>,
    /// The input's columns that the join keeps after encoding the keys, or `None` for all.
    kept: Option<Vec<usize>>,
    batch: Option<Arc<KeyedBatch>>,
    pos: usize,
    exhausted: bool,
}

impl Cursor {
    fn current(&self) -> Option<&Arc<KeyedBatch>> {
        self.batch.as_ref().filter(|b| self.pos < b.num_rows())
    }
}

/// A key group's key: a row of the keys of the buffered batch it starts in, or a copy of that
/// row once the group spills, so the group does not keep those keys alive.
#[derive(Clone)]
struct GroupKey {
    keys: Arc<TrackedKeys>,
    row: usize,
}

impl GroupKey {
    fn keys(&self) -> &BatchKeys {
        &self.keys.keys
    }

    fn matches(&self, batch: &KeyedBatch, row: usize) -> bool {
        batch.keys().eq(row, self.keys(), self.row)
    }
}

/// The buffered rows of the key the streamed side is at, and the key itself.
#[derive(Default)]
struct KeyGroup {
    /// `None` when there is no group.
    key: Option<GroupKey>,
    /// In-memory rows, after those in `spill`.
    chunks: Vec<(Arc<HeldBatch>, Range<usize>)>,
    chunk_rows: usize,
    spill: GroupSpill,
    /// Set while an ended group of a full join with a filter outputs its rows that no pair passed
    /// with.
    failed: Option<FailedRows>,
}

/// The rows of an ended key group that no pair passed with, output an output batch at a time.
struct FailedRows {
    /// Which rows passed, by their position in the group, and its reservation.
    passed: (BooleanBuffer, Option<Tracked>),
    spill_reader: SpillReader,
    chunks: std::vec::IntoIter<(Arc<HeldBatch>, Range<usize>)>,
    /// The position in the group of the next batch's first row.
    offset: usize,
}

impl KeyGroup {
    fn clear(&mut self) {
        self.key = None;
        self.chunks.clear();
        self.chunk_rows = 0;
        self.spill = GroupSpill::default();
        self.failed = None;
    }

    fn is_single_chunk(&self) -> bool {
        self.spill.is_empty() && self.chunks.len() == 1
    }
}

/// A streamed run joining with a key group, paused when an output batch fills.
struct CrossJoin {
    streamed: Arc<HeldBatch>,
    streamed_rows: Range<usize>,
    /// Whether the spilled rows have been joined, then the next in-memory chunk to join.
    spill_done: bool,
    spill_reader: SpillReader,
    next_chunk: usize,
    current: Option<Chunk>,
    /// The tracker of `streamed_rows` in an outer join with a filter, else `NO_TRACKER`.
    tracker: u32,
    /// The position in the key group of the next chunk's first row.
    next_offset: usize,
}

/// Buffered rows a streamed run is joining with, and how far the join has got.
struct Chunk {
    batch: Arc<HeldBatch>,
    rows: Range<usize>,
    /// The streamed row being joined, and the first of `rows` it has not been joined with.
    streamed_row: usize,
    next: usize,
    /// The position in the key group of the first of `rows`.
    offset: usize,
}

struct Metrics {
    baseline: BaselineMetrics,
    join_time: Time,
    input_batches: Count,
    input_rows: Count,
}

pub(super) struct StreamArgs<'a> {
    pub schema: SchemaRef,
    pub join_type: JoinType,
    pub sort_options: Vec<SortOptions>,
    pub left: SendableRecordBatchStream,
    pub right: SendableRecordBatchStream,
    pub left_keys: Vec<PhysicalExprRef>,
    pub right_keys: Vec<PhysicalExprRef>,
    pub left_columns: InputColumns,
    pub right_columns: InputColumns,
    pub filter: Option<PairFilter>,
    pub batch_size: usize,
    pub reservation: MemoryReservation,
    pub context: Arc<TaskContext>,
    pub metrics: &'a ExecutionPlanMetricsSet,
    pub partition: usize,
}

/// What the merge loop does with a key that a streamed run and a buffered run of one batch share.
#[derive(Clone, Copy, PartialEq)]
enum Pairing {
    /// A semi join outputs the streamed rows.
    Semi,
    /// An anti join drops them.
    Anti,
    /// An outer join with a filter pairs them and tracks which rows pass.
    Tracked,
    /// The other joins pair them.
    Pairs,
}

struct JoinState {
    join_type: JoinType,
    /// Decided once, so that the merge loop dispatches on one value per key.
    pairing: Pairing,
    streamed: Cursor,
    buffered: Cursor,
    encoder: KeyEncoder,
    group: KeyGroup,
    cross: Option<CrossJoin>,
    output: OutputBuilder,
    memory: Arc<MemTracker>,
    disk_manager: Arc<DiskManager>,
    buffered_schema: SchemaRef,
    spill_compression: SpillCompression,
    spill_metrics: SpillMetrics,
    metrics: Metrics,
    batch_size: usize,
    done: bool,
}

pub(super) fn create_stream(args: StreamArgs<'_>) -> Result<SendableRecordBatchStream> {
    let StreamArgs {
        schema,
        join_type,
        sort_options,
        left,
        right,
        left_keys,
        right_keys,
        left_columns,
        right_columns,
        filter,
        batch_size,
        reservation,
        context,
        metrics,
        partition,
    } = args;
    let batch_size = batch_size.max(1);
    let streamed_is_left = join_type != JoinType::Right;
    let ((streamed, streamed_keys, streamed_columns), (buffered, buffered_keys, buffered_columns)) =
        if streamed_is_left {
            (
                (left, left_keys, left_columns),
                (right, right_keys, right_columns),
            )
        } else {
            (
                (right, right_keys, right_columns),
                (left, left_keys, left_columns),
            )
        };
    let key_types = streamed_keys
        .iter()
        .map(|k| k.data_type(&streamed.schema()))
        .collect::<Result<Vec<_>>>()?;
    let project = |schema: SchemaRef, columns: &Option<Vec<usize>>| -> Result<SchemaRef> {
        Ok(match columns {
            Some(c) => Arc::new(schema.project(c)?),
            None => schema,
        })
    };
    let streamed_schema = project(streamed.schema(), &streamed_columns.kept)?;
    let buffered_schema = project(buffered.schema(), &buffered_columns.kept)?;
    let encoder = KeyEncoder::try_new(key_types, &sort_options)?;
    let memory = Arc::new(MemTracker::new(
        reservation,
        MetricBuilder::new(metrics).peak_memory_usage("peak_mem_used", partition),
    ));
    let has_buffered_output = !matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let emitted = |held: &SchemaRef, emit: Option<Vec<usize>>| -> Result<SideColumns> {
        Ok(SideColumns {
            schema: project(Arc::clone(held), &emit)?,
            emit,
        })
    };
    let output = OutputBuilder::new(
        Arc::clone(&schema),
        emitted(&streamed_schema, streamed_columns.emit)?,
        has_buffered_output
            .then(|| emitted(&buffered_schema, buffered_columns.emit))
            .transpose()?,
        streamed_is_left,
        batch_size,
        Arc::clone(&memory),
        filter,
    );
    let pairing = match join_type {
        JoinType::LeftSemi => Pairing::Semi,
        JoinType::LeftAnti => Pairing::Anti,
        _ if output.tracks_streamed() => Pairing::Tracked,
        _ => Pairing::Pairs,
    };
    let state = JoinState {
        join_type,
        pairing,
        streamed: Cursor {
            input: streamed,
            key_exprs: streamed_keys,
            kept: streamed_columns.kept,
            batch: None,
            pos: 0,
            exhausted: false,
        },
        buffered: Cursor {
            input: buffered,
            key_exprs: buffered_keys,
            kept: buffered_columns.kept,
            batch: None,
            pos: 0,
            exhausted: false,
        },
        encoder,
        group: KeyGroup::default(),
        cross: None,
        output,
        memory,
        disk_manager: Arc::clone(&context.runtime_env().disk_manager),
        buffered_schema,
        spill_compression: context.session_config().spill_compression(),
        spill_metrics: SpillMetrics::new(metrics, partition),
        metrics: Metrics {
            baseline: BaselineMetrics::new(metrics, partition),
            join_time: MetricBuilder::new(metrics).subset_time("join_time", partition),
            input_batches: MetricBuilder::new(metrics).counter("input_batches", partition),
            input_rows: MetricBuilder::new(metrics).counter("input_rows", partition),
        },
        batch_size,
        done: false,
    };
    let batches = stream::try_unfold(state, |mut state| async move {
        let batch = state.next_output().await?;
        Ok(batch.map(|b| (b, state)))
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
}

/// A side of the join.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Side {
    Streamed,
    Buffered,
}

impl JoinState {
    fn emits_unmatched_streamed(&self) -> bool {
        matches!(
            self.join_type,
            JoinType::Left | JoinType::Right | JoinType::Full | JoinType::LeftAnti
        )
    }

    fn emits_unmatched_buffered(&self) -> bool {
        self.join_type == JoinType::Full
    }

    fn keeps_group_rows(&self) -> bool {
        !matches!(self.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
    }

    fn cursor(&mut self, side: Side) -> &mut Cursor {
        match side {
            Side::Streamed => &mut self.streamed,
            Side::Buffered => &mut self.buffered,
        }
    }

    async fn next_output(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.output.pop_ready() {
                self.metrics.baseline.record_output(batch.num_rows());
                self.metrics.baseline.output_batches().add(1);
                return Ok(Some(batch));
            }
            if self.done {
                self.group.clear();
                // `join_time` is all of the join's own work.
                let elapsed = self.metrics.baseline.elapsed_compute();
                if elapsed.value() == 0 {
                    elapsed.add(&self.metrics.join_time);
                }
                return Ok(None);
            }
            self.step().await?;
        }
    }

    /// Advances the join until an output batch is ready, an input needs another batch, or the
    /// join ends.
    async fn step(&mut self) -> Result<()> {
        if self.cross.is_some() {
            return self.continue_cross().await;
        }
        if !self.ensure_batch(Side::Streamed).await? {
            if self.emits_unmatched_buffered() {
                if !self.try_end_group()? {
                    return Ok(());
                }
                while self.ensure_batch(Side::Buffered).await? {
                    let b = Arc::clone(self.buffered.current().expect("buffered batch"));
                    let rows = self.buffered.pos..b.num_rows();
                    self.buffered.pos = rows.end;
                    self.output.push_buffered(&b.held, rows)?;
                    if self.output.has_ready() {
                        return Ok(());
                    }
                }
            }
            self.output.flush()?;
            self.done = true;
            return Ok(());
        }
        let buffered_ready = self.ensure_batch(Side::Buffered).await?;
        let join_time = self.metrics.join_time.clone();
        let timer = join_time.timer();
        if let Some((batch, start)) = self.merge(buffered_ready)? {
            timer.done();
            self.collect_group(batch, start).await?;
        }
        Ok(())
    }

    /// Merges the current streamed and buffered batches until one of them is used up, an output
    /// batch is ready, or a key group may continue past the buffered batch. In that last case it
    /// returns where the group starts, for [`Self::collect_group`] to read.
    fn merge(&mut self, buffered_ready: bool) -> Result<Option<(Arc<KeyedBatch>, usize)>> {
        let s = Arc::clone(self.streamed.batch.as_ref().expect("streamed batch"));
        let s_len = s.num_rows();
        let b = buffered_ready
            .then(|| Arc::clone(self.buffered.batch.as_ref().expect("buffered batch")));
        let mut i = self.streamed.pos;
        let mut k = self.buffered.pos;
        let result = loop {
            if i == s_len || self.output.has_ready() || self.cross.is_some() || self.done {
                break None;
            }

            if self.group.key.is_some() {
                let run_end = {
                    let key = self.group.key.as_ref().expect("group key");
                    key.matches(&s, i).then(|| s.run_end(i, key))
                };
                match run_end {
                    Some(end) => {
                        self.join_group(&s.held, i..end)?;
                        i = end;
                        continue;
                    }
                    None => {
                        if !self.try_end_group()? {
                            break None;
                        }
                    }
                }
            }

            if s.is_null(i) {
                let mut end = i + 1;
                while end < s_len && s.is_null(end) {
                    end += 1;
                }
                self.unmatched_streamed(&s, i..end)?;
                i = end;
                continue;
            }

            let Some(b) = &b else {
                if self.emits_unmatched_streamed() {
                    self.output.push_streamed(&s.held, i..s_len)?;
                } else {
                    // Nothing on the streamed side can match any more.
                    self.output.flush()?;
                    self.done = true;
                }
                i = s_len;
                continue;
            };
            let b_len = b.num_rows();
            if k == b_len {
                break None;
            }
            if b.is_null(k) {
                let mut end = k + 1;
                while end < b_len && b.is_null(end) {
                    end += 1;
                }
                if self.emits_unmatched_buffered() {
                    self.output.push_buffered(&b.held, k..end)?;
                }
                k = end;
                continue;
            }

            match s.keys().cmp(i, b.keys(), k) {
                Ordering::Less => {
                    let end = s.keys().less_end(i + 1, s_len, b.keys(), k);
                    self.unmatched_streamed(&s, i..end)?;
                    i = end;
                }
                Ordering::Greater => {
                    let end = b.keys().less_end(k + 1, b_len, s.keys(), i);
                    if self.emits_unmatched_buffered() {
                        self.output.push_buffered(&b.held, k..end)?;
                    }
                    k = end;
                }
                Ordering::Equal => {
                    let j = b.keys().run_end(k + 1, b_len, b.keys(), k);
                    if j == b_len {
                        break Some((Arc::clone(b), k));
                    }
                    let e = s.keys().run_end(i + 1, s_len, b.keys(), k);
                    let pairs = (e - i) * (j - k);
                    let fits = match self.join_type {
                        JoinType::LeftSemi | JoinType::LeftAnti => true,
                        _ => pairs <= self.output.remaining(),
                    };
                    if e == s_len || !fits {
                        // The streamed run may continue in the next batch, or the pairs need
                        // more than one output batch: keep the rows as a key group.
                        self.group.clear();
                        self.group.key = Some(GroupKey {
                            keys: Arc::clone(&b.keys),
                            row: k,
                        });
                        if self.keeps_group_rows() {
                            self.group.chunks.push((Arc::clone(&b.held), k..j));
                            self.group.chunk_rows = j - k;
                        }
                        self.output.start_group();
                        k = j;
                        continue;
                    }
                    match self.pairing {
                        Pairing::Semi => self.output.push_streamed(&s.held, i..e)?,
                        Pairing::Anti => {}
                        Pairing::Tracked => self.push_whole_group(&s.held, i..e, &b.held, k..j)?,
                        Pairing::Pairs if j - k == 1 => {
                            self.output.push_pairs(&s.held, i..e, &b.held, k..j)?
                        }
                        // One push per row of the shorter side, so that the runs are long. Only the
                        // key order is reported, so the pairs of a key may come in either order.
                        Pairing::Pairs if j - k < e - i => {
                            for r in k..j {
                                self.output.push_pairs(&s.held, i..e, &b.held, r..r + 1)?;
                            }
                        }
                        Pairing::Pairs => {
                            for r in i..e {
                                self.output.push_pairs(&s.held, r..r + 1, &b.held, k..j)?;
                            }
                        }
                    }
                    i = e;
                    k = j;
                }
            }
        };
        self.streamed.pos = i;
        self.buffered.pos = k;
        Ok(result)
    }

    /// Pairs every one of `streamed_rows` with every one of `buffered_rows`, all the rows of their
    /// key on both sides, in an outer join with a filter. With one row on either side the pairs
    /// are one run, which decides the rows of both sides as it is filtered, so a full join tracks
    /// its buffered rows only for groups with several rows on both sides.
    // Out of line, so that the merge loop of the other joins stays small.
    #[inline(never)]
    fn push_whole_group(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
    ) -> Result<()> {
        let buffered_tracker = if !self.output.tracks_buffered() {
            NO_TRACKER
        } else if streamed_rows.len() == 1 || buffered_rows.len() == 1 {
            ROWS_COMPLETE
        } else if buffered_rows.len() <= SMALL_GROUP_ROWS {
            SMALL_GROUP
        } else {
            self.output
                .start_tracker(Side::Buffered, buffered, buffered_rows.clone())
        };
        let track = Track {
            streamed: ROWS_COMPLETE,
            buffered: buffered_tracker,
            buffered_offset: 0,
        };
        if buffered_tracker == SMALL_GROUP {
            // A run per streamed row, the last one marked so that the output then decides the
            // buffered rows. A whole group fits in the pending pairs, so its runs are filtered
            // together.
            let last = streamed_rows.end - 1;
            for row in streamed_rows {
                let buffered_end = if row == last {
                    SMALL_GROUP_END
                } else {
                    SMALL_GROUP
                };
                let track = Track {
                    buffered: buffered_end,
                    ..track
                };
                self.output.push_tracked_pairs(
                    streamed,
                    row..row + 1,
                    buffered,
                    buffered_rows.clone(),
                    track,
                )?;
            }
            return Ok(());
        }
        self.output
            .push_tracked_pairs(streamed, streamed_rows, buffered, buffered_rows, track)?;
        if !matches!(buffered_tracker, NO_TRACKER | ROWS_COMPLETE) {
            self.output.end_tracker(buffered_tracker)?;
        }
        Ok(())
    }

    /// Ends the key group, first outputting, in a full join with a filter, the group's rows that
    /// no pair passed with. Returns false if an output batch is ready first: the group then stays,
    /// and the next call goes on with its rows.
    fn try_end_group(&mut self) -> Result<bool> {
        if self.output.tracks_buffered() && !self.push_failed_group_rows()? {
            return Ok(false);
        }
        self.group.clear();
        Ok(true)
    }

    /// Outputs, with nulls, the rows of the key group of a full join with a filter that no pair
    /// passed with, read back if the group has spilled. It pauses, returning false, whenever an
    /// output batch is ready, so that a group larger than the pool does not pile up in the output.
    #[inline(never)]
    fn push_failed_group_rows(&mut self) -> Result<bool> {
        if let Some(passed) = self.output.finish_group()? {
            self.group.spill.finish(&self.spill_metrics)?;
            self.group.failed = Some(FailedRows {
                passed,
                spill_reader: SpillReader::default(),
                chunks: std::mem::take(&mut self.group.chunks).into_iter(),
                offset: 0,
            });
        }
        while let Some(failed) = &mut self.group.failed {
            if self.output.has_ready() {
                return Ok(false);
            }
            let (held, rows) = match failed.spill_reader.next(&self.group.spill)? {
                Some(batch) => {
                    // The output holds at most a bounded number of these batches until it
                    // flushes.
                    let tracked = self
                        .memory
                        .track_infallible(get_record_batch_memory_size(&batch));
                    let rows = 0..batch.num_rows();
                    let held = HeldBatch {
                        batch,
                        _tracked: tracked,
                    };
                    (Arc::new(held), rows)
                }
                None => match failed.chunks.next() {
                    Some(chunk) => chunk,
                    None => break,
                },
            };
            for range in unset_ranges(&failed.passed.0, failed.offset, rows.len()) {
                let range = rows.start + range.start..rows.start + range.end;
                self.output.push_buffered(&held, range)?;
            }
            failed.offset += rows.len();
        }
        Ok(true)
    }

    /// The tracking of pairs with the key group's buffered rows from `offset` on, for pushes that
    /// hold every pair of their streamed rows.
    fn group_track(&self, offset: usize) -> Track {
        Track {
            streamed: ROWS_COMPLETE,
            buffered: if self.output.tracks_buffered() {
                GROUP_TRACKER
            } else {
                NO_TRACKER
            },
            buffered_offset: offset,
        }
    }

    /// Joins streamed `rows`, whose key is the key group's, with the group.
    fn join_group(&mut self, streamed: &Arc<HeldBatch>, rows: Range<usize>) -> Result<()> {
        match self.join_type {
            JoinType::LeftSemi => self.output.push_streamed(streamed, rows),
            JoinType::LeftAnti => Ok(()),
            _ => self.start_cross(streamed, rows),
        }
    }

    fn unmatched_streamed(&mut self, s: &Arc<KeyedBatch>, rows: Range<usize>) -> Result<()> {
        if self.emits_unmatched_streamed() {
            self.output.push_streamed(&s.held, rows)?;
        }
        Ok(())
    }

    /// Reads every buffered row whose key equals the key at `start` of `batch` into the key
    /// group. Reading the next buffered batch spills the group if the pool refuses it, and once
    /// a group has spilled, its rows go to disk a batch at a time.
    async fn collect_group(&mut self, batch: Arc<KeyedBatch>, start: usize) -> Result<()> {
        self.group.clear();
        self.group.key = Some(GroupKey {
            keys: Arc::clone(&batch.keys),
            row: start,
        });
        self.output.start_group();
        self.read_group_rows(batch, start).await
    }

    async fn read_group_rows(&mut self, batch: Arc<KeyedBatch>, start: usize) -> Result<()> {
        let keep_rows = self.keeps_group_rows();
        let mut b = batch;
        let mut k = start;
        loop {
            let end = b.run_end(k, self.group.key.as_ref().expect("group key"));
            self.buffered.pos = end;
            if keep_rows {
                self.group.chunks.push((Arc::clone(&b.held), k..end));
                self.group.chunk_rows += end - k;
                if !self.group.spill.is_empty() && self.group.chunk_rows >= self.batch_size {
                    self.output.flush()?;
                    self.spill_group()?;
                }
            }
            if end < b.num_rows() {
                return Ok(());
            }
            drop(b);
            if !self.ensure_batch(Side::Buffered).await? {
                return Ok(());
            }
            b = Arc::clone(self.buffered.current().expect("buffered batch"));
            k = 0;
            if !self.group.key.as_ref().expect("group key").matches(&b, 0) {
                return Ok(());
            }
        }
    }

    /// Joins `rows` of a streamed batch with the key group.
    fn start_cross(&mut self, streamed: &Arc<HeldBatch>, rows: Range<usize>) -> Result<()> {
        if self.group.is_single_chunk() {
            let (chunk, range) = &self.group.chunks[0];
            if rows.len() * range.len() <= self.output.remaining() {
                let (chunk, range) = (Arc::clone(chunk), range.clone());
                if self.output.tracks_streamed() {
                    // The group's only chunk holds every pair of the streamed rows.
                    let track = self.group_track(0);
                    return self
                        .output
                        .push_tracked_pairs(streamed, rows, &chunk, range, track);
                }
                if range.len() == 1 {
                    return self.output.push_pairs(streamed, rows, &chunk, range);
                }
                if range.len() < rows.len() {
                    for r in range {
                        self.output
                            .push_pairs(streamed, rows.clone(), &chunk, r..r + 1)?;
                    }
                    return Ok(());
                }
                for r in rows {
                    self.output
                        .push_pairs(streamed, r..r + 1, &chunk, range.clone())?;
                }
                return Ok(());
            }
        }
        let tracker = if self.output.tracks_streamed() {
            self.output
                .start_tracker(Side::Streamed, streamed, rows.clone())
        } else {
            NO_TRACKER
        };
        self.cross = Some(CrossJoin {
            streamed: Arc::clone(streamed),
            streamed_rows: rows,
            spill_done: false,
            spill_reader: SpillReader::default(),
            next_chunk: 0,
            current: None,
            tracker,
            next_offset: 0,
        });
        Ok(())
    }

    /// Produces the next rows of the paused streamed run and key group, up to one output batch.
    /// Each buffered chunk is joined with the whole run before the next is read, so a spilled
    /// group is read once per streamed batch.
    async fn continue_cross(&mut self) -> Result<()> {
        let mut cross = self.cross.take().expect("cross join in progress");
        loop {
            if cross.current.is_none() {
                match self.next_group_chunk(&mut cross).await? {
                    Some((batch, rows)) => {
                        let offset = cross.next_offset;
                        cross.next_offset += rows.len();
                        cross.current = Some(Chunk {
                            batch,
                            next: rows.start,
                            rows,
                            streamed_row: cross.streamed_rows.start,
                            offset,
                        })
                    }
                    None => {
                        if cross.tracker != NO_TRACKER {
                            self.output.end_tracker(cross.tracker)?;
                        }
                        return Ok(());
                    }
                }
            }
            let join_time = self.metrics.join_time.clone();
            let _timer = join_time.timer();
            let chunk = cross.current.as_mut().expect("current chunk");
            while chunk.streamed_row < cross.streamed_rows.end {
                let n = (chunk.rows.end - chunk.next).min(self.output.remaining().max(1));
                let rows = chunk.next..chunk.next + n;
                let row = chunk.streamed_row;
                if cross.tracker == NO_TRACKER {
                    self.output
                        .push_pairs(&cross.streamed, row..row + 1, &chunk.batch, rows)?;
                } else {
                    let track = Track {
                        streamed: cross.tracker,
                        ..self.group_track(chunk.offset + rows.start - chunk.rows.start)
                    };
                    self.output.push_tracked_pairs(
                        &cross.streamed,
                        row..row + 1,
                        &chunk.batch,
                        rows,
                        track,
                    )?;
                }
                chunk.next += n;
                if chunk.next == chunk.rows.end {
                    chunk.streamed_row += 1;
                    chunk.next = chunk.rows.start;
                }
                if self.output.has_ready() {
                    self.cross = Some(cross);
                    return Ok(());
                }
            }
            cross.current = None;
        }
    }

    async fn next_group_chunk(
        &mut self,
        cross: &mut CrossJoin,
    ) -> Result<Option<(Arc<HeldBatch>, Range<usize>)>> {
        if !cross.spill_done {
            // Rows may have been spilled since the group was collected, by a reservation the
            // pool refused, so end the open file before reading.
            self.group.spill.finish(&self.spill_metrics)?;
            if let Some(batch) = cross.spill_reader.next(&self.group.spill)? {
                let bytes = get_record_batch_memory_size(&batch);
                let tracked = match self.memory.try_track(bytes) {
                    // The output and the pending pairs may keep earlier batches of the group
                    // alive, which a flush gives back. Spilling the group's in-memory rows
                    // appends them to the files being read, and they are read back after these.
                    Err(e) if is_refusal(&e) => {
                        self.output.flush()?;
                        if self.spill_group()? {
                            self.group.spill.finish(&self.spill_metrics)?;
                        }
                        self.memory.try_track(bytes)
                    }
                    result => result,
                }
                .map_err(|e| e.context("reading back a spilled sort-merge join key group"))?;
                let rows = 0..batch.num_rows();
                return Ok(Some((
                    Arc::new(HeldBatch {
                        batch,
                        _tracked: tracked,
                    }),
                    rows,
                )));
            }
            cross.spill_done = true;
        }
        if cross.next_chunk < self.group.chunks.len() {
            let (chunk, range) = &self.group.chunks[cross.next_chunk];
            cross.next_chunk += 1;
            return Ok(Some((Arc::clone(chunk), range.clone())));
        }
        Ok(None)
    }

    /// Appends the key group's in-memory rows to its spill file and drops them. Returns false if
    /// there was nothing to spill.
    fn spill_group(&mut self) -> Result<bool> {
        if self.group.chunks.is_empty() {
            return Ok(false);
        }
        let args = SpillArgs {
            disk_manager: &self.disk_manager,
            schema: &self.buffered_schema,
            compression: self.spill_compression,
            metrics: &self.spill_metrics,
        };
        // Small batches cost a message each, so coalesce to `batch_size` rows. Each batch is
        // copied and written before the next, so the spill needs only one batch more memory.
        let chunks = std::mem::take(&mut self.group.chunks);
        self.group.chunk_rows = 0;
        let mut pending: Vec<RecordBatch> = Vec::with_capacity(chunks.len());
        let mut pending_rows = 0;
        for (i, (b, r)) in chunks.iter().enumerate() {
            pending.push(b.batch.slice(r.start, r.len()));
            pending_rows += r.len();
            if pending_rows >= self.batch_size || i + 1 == chunks.len() {
                let batch = concat_batches(&self.buffered_schema, &pending)?;
                self.group.spill.append(&batch, &args)?;
                pending.clear();
                pending_rows = 0;
            }
        }
        drop(chunks);
        if let Some(key) = &self.group.key {
            let keys = self.encoder.copy_row(key.keys(), key.row);
            let tracked = self.memory.track_infallible(keys.size());
            self.group.key = Some(GroupKey {
                keys: Arc::new(TrackedKeys {
                    keys,
                    _tracked: tracked,
                }),
                row: 0,
            });
        }
        Ok(true)
    }

    /// Makes sure the cursor of `side` is at a row, reading batches as needed. Returns false
    /// when the input is exhausted.
    async fn ensure_batch(&mut self, side: Side) -> Result<bool> {
        if self.cursor(side).current().is_some() {
            return Ok(true);
        }
        let cursor = self.cursor(side);
        // Drop the cursor's batch before reading the next one, so the keys are released first.
        cursor.batch = None;
        cursor.pos = 0;
        if cursor.exhausted {
            return Ok(false);
        }
        loop {
            let next = self.cursor(side).input.next().await;
            let batch = match next {
                None => {
                    self.cursor(side).exhausted = true;
                    return Ok(false);
                }
                Some(batch) => batch?,
            };
            if batch.num_rows() == 0 {
                continue;
            }
            if side == Side::Streamed {
                self.metrics.input_batches.add(1);
                self.metrics.input_rows.add(batch.num_rows());
            }
            let keyed = self.key_batch(side, batch)?;
            let cursor = self.cursor(side);
            cursor.batch = Some(Arc::new(keyed));
            cursor.pos = 0;
            return Ok(true);
        }
    }

    fn key_batch(&mut self, side: Side, batch: RecordBatch) -> Result<KeyedBatch> {
        let join_time = self.metrics.join_time.clone();
        let _timer = join_time.timer();
        let cursor = match side {
            Side::Streamed => &self.streamed,
            Side::Buffered => &self.buffered,
        };
        let key_columns = evaluate_expressions_to_arrays(&cursor.key_exprs, &batch)?;
        let keys = self.encoder.encode(&key_columns)?;
        // Byte keys share their column's buffers. A kept column of the batch is reserved with it,
        // but a computed key column, or one the join does not keep, is not.
        let unreserved: usize = if keys.shares_columns() {
            cursor
                .key_exprs
                .iter()
                .zip(&key_columns)
                .filter(|(e, _)| match (e.downcast_ref::<Column>(), &cursor.kept) {
                    (None, _) => true,
                    (Some(c), Some(kept)) => !kept.contains(&c.index()),
                    (Some(_), None) => false,
                })
                .map(|(_, c)| c.get_array_memory_size())
                .sum()
        } else {
            0
        };
        drop(key_columns);
        let batch = match &cursor.kept {
            Some(c) => batch.project(c)?,
            None => batch,
        };
        let held = self.track_with_spill(get_record_batch_memory_size(&batch))?;
        let held = Arc::new(HeldBatch {
            batch,
            _tracked: held,
        });
        let tracked = self.track_with_spill(keys.size() + unreserved)?;
        Ok(KeyedBatch {
            held,
            keys: Arc::new(TrackedKeys {
                keys,
                _tracked: tracked,
            }),
        })
    }

    /// Reserves `bytes`. If the pool refuses, materializes the output, whose references keep
    /// input batches and the group's batches alive, spills the key group, and asks again: the
    /// flush alone can make room when there is no group to spill. Any other error from the pool,
    /// as a failed Spark acquire, is the query's.
    fn track_with_spill(&mut self, bytes: usize) -> Result<Tracked> {
        match self.memory.try_track(bytes) {
            Err(e) if is_refusal(&e) => {}
            result => return result,
        }
        self.output.flush()?;
        self.spill_group()?;
        self.memory.try_track(bytes)
    }
}
