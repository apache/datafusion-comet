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

//! The join filter of an inner join, applied before the pairs it drops are materialized.
//!
//! The join hands the output its pairs as runs: one streamed row with a range of buffered rows,
//! or a range of streamed rows with one buffered row. With a filter, the runs wait here until
//! `batch_size` pairs have collected. Only the columns the filter reads are then copied out of
//! them, the filter is evaluated once for all of them, and only the pairs that pass go on to the
//! output, which materializes a batch once `batch_size` pairs have passed. A selective filter so
//! neither copies the other columns of the pairs it drops nor emits small batches, as
//! apache/datafusion#27278 and #27928 do in DataFusion's join.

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

/// A join filter over the batches the join holds.
pub(super) struct PairFilter {
    pub expression: Arc<dyn PhysicalExpr>,
    /// The schema of the batch the expression reads: one field per column of `columns`.
    pub schema: SchemaRef,
    pub columns: Vec<FilterColumn>,
}

/// `streamed_len` streamed rows from `streamed_start` paired with `buffered_len` buffered rows
/// from `buffered_start`, where one of the two lengths is 1.
#[derive(Clone, Copy)]
pub(super) struct PairRun {
    pub streamed_slot: u32,
    streamed_start: u32,
    streamed_len: u32,
    pub buffered_slot: u32,
    buffered_start: u32,
    buffered_len: u32,
}

impl PairRun {
    pub fn len(&self) -> usize {
        self.streamed_len as usize * self.buffered_len as usize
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
        if self.streamed_len == 1 {
            Run::Range {
                slot: self.buffered_slot,
                start: self.buffered_start,
                len: self.buffered_len,
            }
        } else {
            Run::Repeat {
                slot: self.buffered_slot,
                row: self.buffered_start,
                len: self.streamed_len,
            }
        }
    }

    /// The streamed row and buffered row of the pair at `offset` of this run.
    pub fn pair(&self, offset: usize) -> (u32, u32) {
        let offset = offset as u32;
        if self.streamed_len == 1 {
            (self.streamed_start, self.buffered_start + offset)
        } else {
            (self.streamed_start + offset, self.buffered_start)
        }
    }

    /// The pairs at `offsets` of this run, as streamed rows and buffered rows.
    pub fn rows(&self, offsets: Range<usize>) -> (Range<usize>, Range<usize>) {
        let (s, b) = (self.streamed_start as usize, self.buffered_start as usize);
        if self.streamed_len == 1 {
            (s..s + 1, b + offsets.start..b + offsets.end)
        } else {
            (s + offsets.start..s + offsets.end, b..b + 1)
        }
    }
}

/// Pairs waiting for the filter, and the input batches they come from.
pub(super) struct PendingPairs {
    filter: PairFilter,
    pub streamed: Vec<Arc<HeldBatch>>,
    pub buffered: Vec<Arc<HeldBatch>>,
    pub runs: Vec<PairRun>,
    num_pairs: usize,
    capacity: usize,
}

impl PendingPairs {
    pub fn new(filter: PairFilter, capacity: usize) -> Self {
        Self {
            filter,
            streamed: vec![],
            buffered: vec![],
            runs: vec![],
            num_pairs: 0,
            capacity,
        }
    }

    pub fn remaining(&self) -> usize {
        self.capacity.saturating_sub(self.num_pairs)
    }

    pub fn num_pairs(&self) -> usize {
        self.num_pairs
    }

    pub fn is_full(&self) -> bool {
        self.num_pairs >= self.capacity
    }

    /// Adds the pairs `streamed_rows × buffered_rows`, where one side is a single row, or returns
    /// false if their batches would exceed the input batches pending pairs may keep alive.
    pub fn push(
        &mut self,
        streamed: &Arc<HeldBatch>,
        streamed_rows: Range<usize>,
        buffered: &Arc<HeldBatch>,
        buffered_rows: Range<usize>,
    ) -> bool {
        debug_assert!(streamed_rows.len() == 1 || buffered_rows.len() == 1);
        let (Some(streamed_slot), Some(buffered_slot)) = (
            slot_of(&mut self.streamed, streamed),
            slot_of(&mut self.buffered, buffered),
        ) else {
            return false;
        };
        self.num_pairs += streamed_rows.len() * buffered_rows.len();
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

    /// Whether each pending pair passes the filter, in the order the pairs were pushed. A null
    /// result does not pass.
    pub fn evaluate(&self) -> Result<BooleanBuffer> {
        let n = self.num_pairs;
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
        self.num_pairs = 0;
    }
}
