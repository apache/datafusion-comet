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

//! An input whose rows an outer join pads with NULL.

use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{internal_err, JoinType, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};

/// Passes `input` through unchanged and declares nothing about its rows: no constants,
/// equivalence classes or orderings, and unknown statistics.
///
/// DataFusion 55 keeps the equivalence properties of the side an outer join pads with NULL, so a
/// constant from a filter on that side still holds for the join's output, where padded rows carry
/// NULL instead, and a sort above the join can find its order satisfied and pass rows through.
/// The join derives its properties only from its inputs, so the planner wraps each side that a
/// hash or sort merge outer join pads. DataFusion 56 clears that side itself
/// (`EquivalenceClass::null_pad`), so this wrapper can be removed once Comet is on DataFusion 56.
#[derive(Debug)]
pub(crate) struct NullPaddedInputExec {
    input: Arc<dyn ExecutionPlan>,
    cache: Arc<PlanProperties>,
}

impl NullPaddedInputExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        let cache = Arc::new(
            input
                .properties()
                .as_ref()
                .clone()
                .with_eq_properties(EquivalenceProperties::new(input.schema())),
        );
        Self { input, cache }
    }

    /// `left` and `right`, each in a `NullPaddedInputExec` when a `join_type` join pads it.
    pub(crate) fn wrap_padded_sides(
        join_type: JoinType,
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> (Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) {
        let (pad_left, pad_right) = match join_type {
            JoinType::Left => (false, true),
            JoinType::Right => (true, false),
            JoinType::Full => (true, true),
            JoinType::Inner
            | JoinType::LeftSemi
            | JoinType::RightSemi
            | JoinType::LeftAnti
            | JoinType::RightAnti
            | JoinType::LeftMark
            | JoinType::RightMark => (false, false),
        };
        let wrap = |plan: Arc<dyn ExecutionPlan>, pad: bool| -> Arc<dyn ExecutionPlan> {
            if pad {
                Arc::new(Self::new(plan))
            } else {
                plan
            }
        };
        (wrap(left, pad_left), wrap(right, pad_right))
    }
}

impl DisplayAs for NullPaddedInputExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "NullPaddedInputExec")
    }
}

impl ExecutionPlan for NullPaddedInputExec {
    fn name(&self) -> &str {
        "NullPaddedInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!("NullPaddedInputExec requires one child");
        }
        Ok(Arc::new(Self::new(children.remove(0))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::compute::SortOptions;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::NullEquality;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, col, lit, Column};
    use datafusion::physical_expr::PhysicalSortExpr;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::joins::{
        HashJoinExec, JoinOn, PartitionMode, SortMergeJoinExec,
    };
    use datafusion::physical_plan::ExecutionPlanProperties;

    fn scan(value: &str) -> Arc<dyn ExecutionPlan> {
        let fields = ["k", value].map(|name| Field::new(name, DataType::Int32, true));
        Arc::new(EmptyExec::new(Arc::new(Schema::new(fields.to_vec()))))
    }

    /// A scan of `k` and `c` filtered on `c = 5`, which makes `c` a constant.
    fn c_is_five() -> Arc<dyn ExecutionPlan> {
        let input = scan("c");
        let schema = input.schema();
        let predicate = binary(col("c", &schema).unwrap(), Operator::Eq, lit(5), &schema).unwrap();
        Arc::new(FilterExec::try_new(predicate, input).unwrap())
    }

    fn on(left: &Arc<dyn ExecutionPlan>, right: &Arc<dyn ExecutionPlan>) -> JoinOn {
        vec![(
            col("k", &left.schema()).unwrap(),
            col("k", &right.schema()).unwrap(),
        )]
    }

    fn hash_join(
        join_type: JoinType,
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        let on = on(&left, &right);
        Arc::new(
            HashJoinExec::try_new(
                left,
                right,
                on,
                None,
                &join_type,
                None,
                PartitionMode::Partitioned,
                NullEquality::NullEqualsNothing,
                false,
            )
            .unwrap(),
        )
    }

    fn sort_merge_join(
        join_type: JoinType,
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Arc<dyn ExecutionPlan> {
        let on = on(&left, &right);
        Arc::new(
            SortMergeJoinExec::try_new(
                left,
                right,
                on,
                None,
                join_type,
                vec![SortOptions::default()],
                NullEquality::NullEqualsNothing,
            )
            .unwrap(),
        )
    }

    /// Whether the output of `join` reports itself sorted on its column `c` at `index`.
    fn sorted_on_c(join: &Arc<dyn ExecutionPlan>, index: usize) -> bool {
        assert_eq!(join.schema().field(index).name(), "c");
        let c = Arc::new(Column::new("c", index));
        join.equivalence_properties()
            .ordering_satisfy([PhysicalSortExpr::new_default(c)])
            .unwrap()
    }

    type Build =
        fn(JoinType, Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan>;

    /// `c` sits at `index` in the join's output. The raw join reports it sorted, though padded
    /// rows hold NULL in it; the join over the wrapped inputs does not.
    fn assert_padded_constant_dropped(
        build: Build,
        join_type: JoinType,
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        index: usize,
    ) {
        let raw = build(join_type, Arc::clone(&left), Arc::clone(&right));
        assert!(sorted_on_c(&raw, index));
        let (left, right) = NullPaddedInputExec::wrap_padded_sides(join_type, left, right);
        assert!(!sorted_on_c(&build(join_type, left, right), index));
    }

    #[test]
    fn hash_right_join_drops_constant_of_left() {
        assert_padded_constant_dropped(hash_join, JoinType::Right, c_is_five(), scan("v"), 1);
    }

    #[test]
    fn hash_full_join_drops_constant_of_right() {
        assert_padded_constant_dropped(hash_join, JoinType::Full, scan("v"), c_is_five(), 3);
    }

    #[test]
    fn hash_full_join_drops_constant_of_left() {
        assert_padded_constant_dropped(hash_join, JoinType::Full, c_is_five(), scan("v"), 1);
    }

    #[test]
    fn sort_merge_left_join_drops_constant_of_right() {
        assert_padded_constant_dropped(sort_merge_join, JoinType::Left, scan("v"), c_is_five(), 3);
    }

    #[test]
    fn inner_join_inputs_stay_unwrapped() {
        let (left, right) = (c_is_five(), scan("v"));
        let (wrapped_left, wrapped_right) = NullPaddedInputExec::wrap_padded_sides(
            JoinType::Inner,
            Arc::clone(&left),
            Arc::clone(&right),
        );
        assert!(Arc::ptr_eq(&left, &wrapped_left) && Arc::ptr_eq(&right, &wrapped_right));
        assert!(sorted_on_c(
            &hash_join(JoinType::Inner, wrapped_left, wrapped_right),
            1
        ));
    }
}
