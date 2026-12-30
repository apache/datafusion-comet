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

//! The join filter, applied before the pairs it drops are materialized.
//!
//! The join hands the output its pairs as runs: one streamed row with a range of buffered rows,
//! or a range of streamed rows with one buffered row. With a filter, the runs wait here until
//! `batch_size` pairs have collected, and single pairs that each take the next row of both inputs,
//! as the consecutive keys of a 1:1 join do, wait as one diagonal run. Only the columns the filter
//! reads are then copied out of the runs, as slices of the inputs for a diagonal run, the filter is
//! evaluated once for all of them, and only the pairs that pass go on to the output, which
//! materializes a batch once `batch_size` pairs have passed. A selective filter so neither copies
//! the other columns of the pairs it drops nor emits small batches, as apache/datafusion#27278 and
//! #27928 do in DataFusion's join.
//!
//! An outer join also outputs, with nulls, each row of its outer sides that matches on the keys
//! but whose pairs all fail. A run that holds every pair of its streamed rows decides that for
//! them as it is filtered. Otherwise a tracker records which rows passed with some pair, and once
//! the join has pushed all of their pairs, an [`Extra::End`] behind them outputs the others. The
//! rows the output takes without a pair wait here too, so that the output keeps the order the join
//! pushed it in.

use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use arrow::buffer::BooleanBuffer;
use arrow::datatypes::SchemaRef;
use datafusion::common::{exec_err, Result};
use datafusion::physical_expr::PhysicalExpr;

use super::output::{materialize_runs, slot_of, Run, MAX_SLOTS, MIN_COPIED_RUN_LEN};
use super::stream::{HeldBatch, Side};

/// A column the filter reads: its input, and its index in the batches the join holds of it.
#[derive(Clone, Copy, Debug)]
pub(super) enum FilterColumn {
    Streamed(usize),
    Buffered(usize),
}

/// The rows a join outputs with nulls when they match on the keys but all of their pairs fail
/// the filter.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum OuterRows {
    /// An inner join.
    None,
    /// A left or right join: its streamed rows.
    Streamed,
    /// A full join: the rows of both sides.
    Both,
}

/// A join filter over the batches the join holds.
pub(super) struct PairFilter {
    pub expression: Arc<dyn PhysicalExpr>,
    /// The schema of the batch the expression reads: one field per column of `columns`.
    pub schema: SchemaRef,
    pub columns: Vec<FilterColumn>,
    pub outer_rows: OuterRows,
}

/// No rows to track.
pub(super) const NO_TRACKER: u32 = u32::MAX;
/// The run holds every pair of its rows on that side.
pub(super) const ROWS_COMPLETE: u32 = u32::MAX - 1;
/// The buffered rows of the key group the join holds, by their position in the group.
pub(super) const GROUP_TRACKER: u32 = u32::MAX - 2;
/// A run of a whole key group of a full join with at most [`SMALL_GROUP_ROWS`] buffered rows and
/// several streamed rows: the output marks the group's passing buffered rows in a word, run by run.
pub(super) const SMALL_GROUP: u32 = u32::MAX - 3;
/// The last run of such a group, after which the output outputs, with nulls, the group's buffered
/// rows that no pair passed with.
pub(super) const SMALL_GROUP_END: u32 = u32::MAX - 4;
/// The most buffered rows of a key group marked in a word.
pub(super) const SMALL_GROUP_ROWS: usize = 64;

/// How the pairs of a run tell an outer join which of its rows passed with some pair.
#[derive(Clone, Copy, Debug)]
pub(super) struct Track {
    /// [`ROWS_COMPLETE`], a tracker of the streamed rows, or [`NO_TRACKER`].
    pub streamed: u32,
    /// [`ROWS_COMPLETE`], [`GROUP_TRACKER`], [`SMALL_GROUP`], [`SMALL_GROUP_END`], a tracker of
    /// the buffered rows, or [`NO_TRACKER`].
    pub buffered: u32,
    /// The position of the run's first buffered row among the rows of its buffered tracker. A key
    /// group can hold more than `u32::MAX` buffered rows.
    pub buffered_offset: usize,
}

impl Track {
    pub const NONE: Track = Track {
        streamed: NO_TRACKER,
        buffered: NO_TRACKER,
        buffered_offset: 0,
    };

    fn is_none(&self) -> bool {
        self.streamed == NO_TRACKER && self.buffered == NO_TRACKER
    }

    /// Whether the run decides its rows as it is filtered: it holds every pair of its streamed
    /// rows, and of its buffered rows unless it tracks none.
    pub fn decides_rows(&self) -> bool {
        self.streamed == ROWS_COMPLETE && matches!(self.buffered, NO_TRACKER | ROWS_COMPLETE)
    }

    /// Whether the output can take the run in bulk: it decides its rows, or its buffered rows are
    /// those of the key group, which marks them by position and outputs the failed ones itself,
    /// or of a small group, which the output marks in a word.
    pub fn goes_in_bulk(&self) -> bool {
        self.decides_rows()
            || (self.streamed == ROWS_COMPLETE
                && matches!(self.buffered, GROUP_TRACKER | SMALL_GROUP | SMALL_GROUP_END))
    }

    pub fn in_small_group(&self) -> bool {
        matches!(self.buffered, SMALL_GROUP | SMALL_GROUP_END)
    }
}

/// `streamed_len` streamed rows from `streamed_start` paired with `buffered_len` buffered rows
/// from `buffered_start`: one row of one side with each row of the other, or, in a diagonal run
/// (equal lengths above 1), each streamed row with the buffered row at its position.
#[derive(Clone, Copy)]
pub(super) struct PairRun {
    pub streamed_slot: u32,
    pub streamed_start: u32,
    pub streamed_len: u32,
    pub buffered_slot: u32,
    pub buffered_start: u32,
    buffered_len: u32,
}

impl PairRun {
    pub fn len(&self) -> usize {
        // One length is 1, or both are the run's length.
        self.streamed_len.max(self.buffered_len) as usize
    }

    pub fn is_diagonal(&self) -> bool {
        self.streamed_len > 1 && self.buffered_len > 1
    }

    /// One side's rows of the run: its one row repeated for each pair, or its range.
    fn side_run(&self, slot: u32, start: u32, len: u32) -> Run {
        let pairs = self.len() as u32;
        if len == 1 && pairs > 1 {
            Run::Repeat {
                slot,
                row: start,
                len: pairs,
            }
        } else {
            Run::Range { slot, start, len }
        }
    }

    fn streamed_run(&self) -> Run {
        self.side_run(self.streamed_slot, self.streamed_start, self.streamed_len)
    }

    fn buffered_run(&self) -> Run {
        self.side_run(self.buffered_slot, self.buffered_start, self.buffered_len)
    }

    /// The pairs at `offsets` of this run, as streamed rows and buffered rows.
    pub fn rows(&self, offsets: Range<usize>) -> (Range<usize>, Range<usize>) {
        // A side of one row has it in every pair, and a longer side a row per pair.
        let side = |start: u32, len: u32| {
            let start = start as usize;
            if len == 1 {
                start..start + 1
            } else {
                start + offsets.start..start + offsets.end
            }
        };
        (
            side(self.streamed_start, self.streamed_len),
            side(self.buffered_start, self.buffered_len),
        )
    }
}

/// What the output takes in order with the pending pairs, besides pairs.
#[derive(Clone, Copy)]
pub(super) enum Extra {
    /// Rows `start..start + len` of a streamed slot, with nulls for the buffered columns.
    Streamed { slot: u32, start: u32, len: u32 },
    /// Rows `start..start + len` of a buffered slot, with nulls for the streamed columns.
    Buffered { slot: u32, start: u32, len: u32 },
    /// Every pair of a tracker's rows is pending: the rows that none passed with get nulls.
    End(u32),
}

/// Pairs waiting for the filter, and the input batches they come from.
pub(super) struct PendingPairs {
    filter: PairFilter,
    pub streamed: Vec<Arc<HeldBatch>>,
    pub buffered: Vec<Arc<HeldBatch>>,
    pub runs: Vec<PairRun>,
    /// The tracking of each run, in a join that tracks rows. An inner join leaves it empty, so
    /// that its runs stay small.
    pub tracks: Vec<Track>,
    pub tracks_rows: bool,
    /// The extras, each with the number of runs before it. Only a join that tracks rows has them.
    pub extras: Vec<(usize, Extra)>,
    /// Whether every run can go in bulk ([`Track::goes_in_bulk`]) and no tracker ends among the
    /// extras, so that the output can take the pending pairs in bulk. Always true in an inner
    /// join.
    pub complete: bool,
    /// Whether a run is diagonal.
    pub diagonal: bool,
    num_pairs: usize,
    /// The pairs and the rows of the extras.
    num_rows: usize,
    capacity: usize,
}

impl PendingPairs {
    pub fn new(filter: PairFilter, capacity: usize) -> Self {
        let tracks_rows = filter.outer_rows != OuterRows::None;
        Self {
            filter,
            streamed: Vec::with_capacity(MAX_SLOTS),
            buffered: Vec::with_capacity(MAX_SLOTS),
            runs: vec![],
            tracks: vec![],
            tracks_rows,
            extras: vec![],
            complete: true,
            diagonal: false,
            num_pairs: 0,
            num_rows: 0,
            capacity,
        }
    }

    pub fn remaining(&self) -> usize {
        self.capacity.saturating_sub(self.num_rows)
    }

    pub fn num_pairs(&self) -> usize {
        self.num_pairs
    }

    /// The pairs and the rows of the extras.
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty() && self.extras.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.num_rows >= self.capacity
    }

    /// Whether the join outputs, with nulls, the buffered rows whose pairs all fail: a full join.
    pub fn outputs_failed_buffered(&self) -> bool {
        self.filter.outer_rows == OuterRows::Both
    }

    /// Adds the pairs `streamed_rows × buffered_rows`, where one side is a single row, or returns
    /// false if their batches would exceed the input batches pending pairs may keep alive. A single
    /// pair may extend the last run as a diagonal run instead of starting one.
    pub fn push(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
        track: Track,
    ) -> bool {
        debug_assert!(streamed_rows.len() == 1 || buffered_rows.len() == 1);
        let (Some(streamed_slot), Some(buffered_slot)) = (
            slot_of(&mut self.streamed, streamed),
            slot_of(&mut self.buffered, buffered),
        ) else {
            return false;
        };
        let n = streamed_rows.len() * buffered_rows.len();
        self.num_pairs += n;
        self.num_rows += n;
        debug_assert!(
            self.tracks_rows || track.is_none(),
            "a join that does not track rows"
        );
        if n == 1
            && self.extend_diagonal(
                streamed_slot,
                streamed_rows.start as u32,
                buffered_slot,
                buffered_rows.start as u32,
                track,
            )
        {
            return true;
        }
        if self.tracks_rows {
            self.complete &= track.goes_in_bulk();
            self.tracks.push(track);
        }
        self.runs.push(PairRun {
            streamed_slot,
            streamed_start: streamed_rows.start as u32,
            streamed_len: streamed_rows.len() as u32,
            buffered_slot,
            buffered_start: buffered_rows.start as u32,
            buffered_len: buffered_rows.len() as u32,
        });
        true
    }

    /// Extends the last run as a diagonal run with the pair of `streamed_row` and `buffered_row`,
    /// or returns false if the pair does not continue it: the last run must be a single pair or
    /// diagonal, from the same batches, with no extra after it, and the pair must take the next
    /// row of both. In an outer join both must decide their rows as they are filtered, so that a
    /// diagonal run has nothing to track row by row.
    fn extend_diagonal(
        &mut self,
        streamed_slot: u32,
        streamed_row: u32,
        buffered_slot: u32,
        buffered_row: u32,
        track: Track,
    ) -> bool {
        if self
            .extras
            .last()
            .is_some_and(|&(at, _)| at == self.runs.len())
        {
            return false;
        }
        if self.tracks_rows
            && !(track.decides_rows()
                && self
                    .tracks
                    .last()
                    .is_some_and(|last| last.decides_rows() && last.buffered == track.buffered))
        {
            return false;
        }
        let Some(last) = self.runs.last_mut() else {
            return false;
        };
        if last.streamed_len != last.buffered_len
            || last.streamed_slot != streamed_slot
            || last.buffered_slot != buffered_slot
            || last.streamed_start + last.streamed_len != streamed_row
            || last.buffered_start + last.buffered_len != buffered_row
        {
            return false;
        }
        last.streamed_len += 1;
        last.buffered_len += 1;
        self.diagonal = true;
        true
    }

    /// Adds rows of `batch` that the output takes with nulls for the other side, or returns false
    /// if `batch` would exceed the input batches pending pairs may keep alive.
    pub fn push_rows(&mut self, side: Side, batch: &Arc<HeldBatch>, rows: Range<usize>) -> bool {
        let slots = match side {
            Side::Streamed => &mut self.streamed,
            Side::Buffered => &mut self.buffered,
        };
        let Some(slot) = slot_of(slots, batch) else {
            return false;
        };
        let (start, len) = (rows.start as u32, rows.len() as u32);
        let extra = match side {
            Side::Streamed => Extra::Streamed { slot, start, len },
            Side::Buffered => Extra::Buffered { slot, start, len },
        };
        self.num_rows += rows.len();
        self.push_extra(extra);
        true
    }

    pub fn push_extra(&mut self, extra: Extra) {
        self.complete &= !matches!(extra, Extra::End(_));
        self.extras.push((self.runs.len(), extra));
    }

    /// Whether each pending pair passes the filter, in the order the pairs were pushed. A null
    /// result does not pass.
    pub fn evaluate(&self) -> Result<BooleanBuffer> {
        let n = self.num_pairs;
        if n == 0 {
            return Ok(BooleanBuffer::new_unset(0));
        }
        // Each side's runs, and their gather, are built once for all the columns read of it.
        let mut streamed_runs: Option<Vec<Run>> = None;
        let mut buffered_runs: Option<Vec<Run>> = None;
        let (mut streamed_gather, mut buffered_gather) = (None, None);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.filter.columns.len());
        for (column, field) in self.filter.columns.iter().zip(self.filter.schema.fields()) {
            let (slots, index, runs, gather) = match *column {
                FilterColumn::Streamed(i) => (
                    &self.streamed,
                    i,
                    &*streamed_runs.get_or_insert_with(|| self.side_runs(PairRun::streamed_run)),
                    &mut streamed_gather,
                ),
                FilterColumn::Buffered(i) => (
                    &self.buffered,
                    i,
                    &*buffered_runs.get_or_insert_with(|| self.side_runs(PairRun::buffered_run)),
                    &mut buffered_gather,
                ),
            };
            let sources: Vec<&ArrayRef> = slots.iter().map(|b| b.batch.column(index)).collect();
            columns.push(materialize_runs(
                &sources,
                runs,
                n,
                field.data_type(),
                gather,
            )?);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(n));
        let batch =
            RecordBatch::try_new_with_options(Arc::clone(&self.filter.schema), columns, &options)?;
        let result = self.filter.expression.evaluate(&batch)?.into_array(n)?;
        let Some(mask) = result.as_boolean_opt() else {
            return exec_err!(
                "the sort-merge join filter returned {}, not Boolean",
                result.data_type()
            );
        };
        Ok(match mask.nulls() {
            Some(nulls) if nulls.null_count() > 0 => mask.values() & nulls.inner(),
            _ => mask.values().clone(),
        })
    }

    /// Whether the rows of one side look contiguous: from the first to the last of one batch,
    /// they are as many as the pairs, as the buffered rows of 1:1 keys with gaps are. It is a
    /// guess, checked in constant time, and [`Self::side_runs`] is exact either way.
    fn contiguous(&self, side: fn(&PairRun) -> Run) -> bool {
        let (Some(first), Some(last)) = (self.runs.first(), self.runs.last()) else {
            return false;
        };
        // The last range can start before the first, as a key group's chunks do.
        match (side(first), side(last)) {
            (
                Run::Range { slot, start, .. },
                Run::Range {
                    slot: s,
                    start: t,
                    len,
                },
            ) if slot == s => (t + len).checked_sub(start) == Some(self.num_pairs as u32),
            _ => false,
        }
    }

    /// The rows of one side of the pending pairs, in pair order: a run per pair run. When those
    /// runs are too short to copy but the side's rows look [`Self::contiguous`], the runs that
    /// continue a range join it, so that the side is sliced rather than gathered.
    fn side_runs(&self, side: fn(&PairRun) -> Run) -> Vec<Run> {
        let runs = self.runs.iter().map(side);
        if self.num_pairs >= self.runs.len() * MIN_COPIED_RUN_LEN || !self.contiguous(side) {
            return runs.collect();
        }
        let mut merged: Vec<Run> = Vec::with_capacity(1);
        for run in runs {
            if let (
                Some(Run::Range { slot, start, len }),
                Run::Range {
                    slot: s,
                    start: t,
                    len: n,
                },
            ) = (merged.last_mut(), run)
            {
                if *slot == s && *start + *len == t {
                    *len += n;
                    continue;
                }
            }
            merged.push(run);
        }
        merged
    }

    pub fn clear(&mut self) {
        self.streamed.clear();
        self.buffered.clear();
        self.runs.clear();
        self.tracks.clear();
        self.extras.clear();
        self.complete = true;
        self.diagonal = false;
        self.num_pairs = 0;
        self.num_rows = 0;
    }
}
