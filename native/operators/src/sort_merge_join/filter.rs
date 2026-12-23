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
//! `batch_size` pairs have collected. Single pairs that each take the next row of both inputs, as
//! the consecutive keys of a 1:1 join do, wait as one diagonal run, whose columns the filter reads
//! as slices of its inputs. Only the columns the filter reads are then copied out of
//! them, the filter is evaluated once for all of them, and only the pairs that pass go on to the
//! output, which materializes a batch once `batch_size` pairs have passed. A selective filter so
//! neither copies the other columns of the pairs it drops nor emits small batches, as
//! apache/datafusion#27278 and #27928 do in DataFusion's join.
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

use super::output::{materialize_runs, slot_of, Run};
use super::stream::HeldBatch;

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
/// The run holds every pair of its streamed rows.
pub(super) const ROWS_COMPLETE: u32 = u32::MAX - 1;
/// The buffered rows of the key group the join holds, by their position in the group.
pub(super) const GROUP_TRACKER: u32 = u32::MAX - 2;

/// How the pairs of a run tell an outer join which of its rows passed with some pair.
#[derive(Clone, Copy, Debug)]
pub(super) struct Track {
    /// [`ROWS_COMPLETE`], a tracker of the streamed rows, or [`NO_TRACKER`].
    pub streamed: u32,
    /// [`GROUP_TRACKER`], a tracker of the buffered rows, or [`NO_TRACKER`].
    pub buffered: u32,
    /// The position of the run's first buffered row among the rows of its buffered tracker.
    pub buffered_offset: u32,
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
}

/// `streamed_len` streamed rows from `streamed_start` paired with `buffered_len` buffered rows
/// from `buffered_start`, where one of the two lengths is 1. A diagonal run has two lengths of
/// the same value above 1 and pairs the rows in step instead: each streamed row with the
/// buffered row at its position.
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

    fn streamed_run(&self) -> Run {
        if self.streamed_len == 1 {
            Run::Repeat {
                slot: self.streamed_slot,
                row: self.streamed_start,
                len: self.buffered_len,
            }
        } else {
            Run::Range {
                slot: self.streamed_slot,
                start: self.streamed_start,
                len: self.streamed_len,
            }
        }
    }

    fn buffered_run(&self) -> Run {
        if self.buffered_len == 1 && self.streamed_len > 1 {
            Run::Repeat {
                slot: self.buffered_slot,
                row: self.buffered_start,
                len: self.streamed_len,
            }
        } else {
            Run::Range {
                slot: self.buffered_slot,
                start: self.buffered_start,
                len: self.buffered_len,
            }
        }
    }

    /// The pairs at `offsets` of this run, as streamed rows and buffered rows: one side a single
    /// row, paired with each row of the other, or, in a diagonal run, two ranges of the same
    /// length paired in step.
    pub fn rows(&self, offsets: Range<usize>) -> (Range<usize>, Range<usize>) {
        let (s, b) = (self.streamed_start as usize, self.buffered_start as usize);
        if self.streamed_len == 1 {
            (s..s + 1, b + offsets.start..b + offsets.end)
        } else if self.buffered_len == 1 {
            (s + offsets.start..s + offsets.end, b..b + 1)
        } else {
            (
                s + offsets.start..s + offsets.end,
                b + offsets.start..b + offsets.end,
            )
        }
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
    /// Whether the join tracks rows.
    tracks_rows: bool,
    /// The extras, each with the number of runs before it.
    pub extras: Vec<(usize, Extra)>,
    /// Whether a run tracks rows or an extra is pending, so that the output takes the runs one by
    /// one, in order with the extras.
    pub in_order: bool,
    /// Whether every run holds every pair of its streamed rows, or the join is an inner join, and
    /// no tracker ends among the extras, so that the output can take the pending pairs in bulk.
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
            streamed: vec![],
            buffered: vec![],
            runs: vec![],
            tracks: vec![],
            tracks_rows,
            extras: vec![],
            in_order: tracks_rows,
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
        if n == 1 {
            let (s, b) = (streamed_rows.start as u32, buffered_rows.start as u32);
            if let Some(last) = self.diagonal_end(streamed_slot, s, buffered_slot, b, track) {
                last.streamed_len += 1;
                last.buffered_len += 1;
                self.diagonal = true;
                return true;
            }
        }
        if self.tracks_rows {
            self.complete &= track.streamed == ROWS_COMPLETE && track.buffered == NO_TRACKER;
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

    /// The last run, if the pair of `streamed_row` and `buffered_row` continues it as a diagonal
    /// run: it is a single pair or diagonal, from the same batches, and the pair takes the next
    /// row of both, with no extra in between. In an outer join both decide their streamed rows as
    /// they are filtered and track no buffered rows, so that a diagonal run has nothing to track
    /// row by row.
    fn diagonal_end(
        &mut self,
        streamed_slot: u32,
        streamed_row: u32,
        buffered_slot: u32,
        buffered_row: u32,
        track: Track,
    ) -> Option<&mut PairRun> {
        if self
            .extras
            .last()
            .is_some_and(|&(at, _)| at == self.runs.len())
        {
            return None;
        }
        if self.tracks_rows {
            let decided = |t: &Track| t.streamed == ROWS_COMPLETE && t.buffered == NO_TRACKER;
            if !decided(&track) || !self.tracks.last().is_some_and(decided) {
                return None;
            }
        }
        let last = self.runs.last_mut()?;
        (last.streamed_len == last.buffered_len
            && last.streamed_slot == streamed_slot
            && last.buffered_slot == buffered_slot
            && last.streamed_start + last.streamed_len == streamed_row
            && last.buffered_start + last.buffered_len == buffered_row)
            .then_some(last)
    }

    /// Adds rows of `batch` that the output takes with nulls for the other side, or returns false
    /// if `batch` would exceed the input batches pending pairs may keep alive.
    pub fn push_rows(
        &mut self,
        streamed: bool,
        batch: &Arc<HeldBatch>,
        rows: Range<usize>,
    ) -> bool {
        let slots = if streamed {
            &mut self.streamed
        } else {
            &mut self.buffered
        };
        let Some(slot) = slot_of(slots, batch) else {
            return false;
        };
        let (start, len) = (rows.start as u32, rows.len() as u32);
        let extra = if streamed {
            Extra::Streamed { slot, start, len }
        } else {
            Extra::Buffered { slot, start, len }
        };
        self.num_rows += rows.len();
        self.push_extra(extra);
        true
    }

    pub fn push_extra(&mut self, extra: Extra) {
        self.in_order = true;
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
        let mut streamed_runs: Option<Vec<Run>> = None;
        let mut buffered_runs: Option<Vec<Run>> = None;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.filter.columns.len());
        for (column, field) in self.filter.columns.iter().zip(self.filter.schema.fields()) {
            let (slots, index, runs) = match *column {
                FilterColumn::Streamed(i) => (
                    &self.streamed,
                    i,
                    &*streamed_runs.get_or_insert_with(|| {
                        self.runs.iter().map(PairRun::streamed_run).collect()
                    }),
                ),
                FilterColumn::Buffered(i) => (
                    &self.buffered,
                    i,
                    &*buffered_runs.get_or_insert_with(|| {
                        self.runs.iter().map(PairRun::buffered_run).collect()
                    }),
                ),
            };
            let sources: Vec<&ArrayRef> = slots.iter().map(|b| b.batch.column(index)).collect();
            columns.push(materialize_runs(&sources, runs, n, field.data_type())?);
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

    pub fn clear(&mut self) {
        self.streamed.clear();
        self.buffered.clear();
        self.runs.clear();
        self.tracks.clear();
        self.extras.clear();
        self.in_order = self.tracks_rows;
        self.complete = true;
        self.diagonal = false;
        self.num_pairs = 0;
        self.num_rows = 0;
    }
}
