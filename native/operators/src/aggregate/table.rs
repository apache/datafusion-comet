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

use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray};
use arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_plan::aggregates::group_values::{new_group_values, GroupValues};
use datafusion::physical_plan::aggregates::order::GroupOrdering;

/// One hash table of groups: the keys in a [`GroupValues`] and one [`GroupsAccumulator`] per
/// aggregate, indexed by the group ids the keys get.
pub(super) struct GroupTable {
    group_values: Box<dyn GroupValues>,
    accumulators: Vec<Box<dyn GroupsAccumulator>>,
    group_indices: Vec<usize>,
}

impl GroupTable {
    pub(super) fn try_new(
        group_schema: SchemaRef,
        aggr_expr: &[Arc<AggregateFunctionExpr>],
    ) -> Result<Self> {
        Ok(Self {
            group_values: new_group_values(group_schema, &GroupOrdering::None)?,
            accumulators: aggr_expr
                .iter()
                .map(|e| e.create_groups_accumulator())
                .collect::<Result<_>>()?,
            group_indices: Vec::new(),
        })
    }

    pub(super) fn len(&self) -> usize {
        self.group_values.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.group_values.is_empty()
    }

    pub(super) fn size(&self) -> usize {
        self.group_values.size()
            + self.group_indices.capacity() * size_of::<usize>()
            + self.accumulators.iter().map(|a| a.size()).sum::<usize>()
    }

    /// Adds a batch's rows to their groups: raw values when `merge` is false, the states of
    /// other tables when it is true.
    pub(super) fn aggregate(
        &mut self,
        keys: &[ArrayRef],
        args: &[Vec<ArrayRef>],
        filters: &[Option<BooleanArray>],
        merge: bool,
    ) -> Result<()> {
        self.group_values.intern(keys, &mut self.group_indices)?;
        let total = self.group_values.len();
        for ((acc, values), filter) in self.accumulators.iter_mut().zip(args).zip(filters) {
            if merge {
                debug_assert!(filter.is_none());
                acc.merge_batch(values, &self.group_indices, total)?;
            } else {
                acc.update_batch(values, &self.group_indices, filter.as_ref(), total)?;
            }
        }
        Ok(())
    }

    /// Takes every group as its keys followed by each aggregate's state columns, and leaves the
    /// table empty.
    pub(super) fn take_states(&mut self) -> Result<Vec<ArrayRef>> {
        let mut columns = self.group_values.emit(EmitTo::All)?;
        for acc in &mut self.accumulators {
            columns.extend(acc.state(EmitTo::All)?);
        }
        self.reset();
        Ok(columns)
    }

    /// Takes every group as its keys followed by each aggregate's result, and leaves the table
    /// empty.
    pub(super) fn take_results(&mut self) -> Result<Vec<ArrayRef>> {
        let mut columns = self.group_values.emit(EmitTo::All)?;
        for acc in &mut self.accumulators {
            columns.push(acc.evaluate(EmitTo::All)?);
        }
        self.reset();
        Ok(columns)
    }

    fn reset(&mut self) {
        self.group_values.clear_shrink(0);
        self.group_indices = Vec::new();
    }
}
