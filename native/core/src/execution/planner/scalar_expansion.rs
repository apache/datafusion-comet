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

//! Bounds the rows per batch under an operator that expands a large string scalar.
//!
//! An aggregate, a hash partitioner and most string kernels expand a scalar argument to the
//! batch's length: a 256 KiB string over the default 8192-row batch needs 2 GiB of value bytes,
//! past the 32-bit offsets of Arrow's `Utf8` and `Binary` arrays. Spark evaluates such scalars
//! row by row and never materializes the column. See
//! <https://github.com/apache/datafusion-comet/issues/7247>.
//!
//! The bound is enforced right under the operator that evaluates the expressions, with a
//! [`BatchSplitExec`], because the operators below do not keep the batch size they were
//! handed: a filter coalesces its output back up to the session's batch size, a window emits
//! its whole partition and a broadcast arrives as a few wide batches. No width can be assumed,
//! so the split is installed whenever the operator expands a string or binary scalar at all.
//! It splits only at the scalar's own cap: a batch at or under it passes through unsliced, so a
//! scalar of ordinary size never hands the operator zero-copy slices of a shared buffer, which
//! DataFusion's `ExternalSorter` would reserve one by one
//! (<https://github.com/apache/datafusion/issues/25804>).
//!
//! The operators bounded are the projection, the filter, the hash aggregate, `ExpandExec`, a
//! sort, a join filter and the hash and range shuffle writers. A window's partition and order
//! expressions need no bound, since Spark moves them into a projection below the window. A
//! generator still expands a large scalar over the whole batch it receives. See
//! <https://github.com/apache/datafusion-comet/issues/7689>.
//!
//! To measure a scalar, the planner evaluates each widest column-free string, binary or nested
//! subtree in these operators' expressions on a one-row batch, once per task. Nearly all of them are
//! literals. A scalar function that is expensive to evaluate should be treated as per row in
//! `PhysicalPlanner::expansion`, as a JVM UDF is.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::logical_expr::{ColumnarValue, Operator, Volatility};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_comet_operators::{BatchSizeScopeExec, BatchSplitExec};
use datafusion_comet_spark_expr::jvm_udf::JvmScalarUdfExpr;
use datafusion_comet_spark_expr::monotonically_increasing_id::MonotonicallyIncreasingId;
use datafusion_comet_spark_expr::{
    RandExpr, RandStrExpr, RandnExpr, ShuffleExpr, Subquery, UuidExpr,
};

use super::{PhysicalPlanner, TEST_EXEC_CONTEXT_ID};

/// The most value bytes the string and binary scalars of one operator may take once expanded to
/// a batch's length. Arrow's 32-bit offsets make 2 GiB the hard limit; half of it leaves room for
/// kernels that append to the expanded value, such as `concat`, and matches what an Arrow Java
/// vector can hold before its reallocation fails.
const SCALAR_EXPANSION_BYTES: usize = 1 << 30;

/// The most rows per batch at which `scalar_bytes`, expanded to the batch's length, stay within
/// `SCALAR_EXPANSION_BYTES`; unbounded when there is nothing to expand.
fn scalar_rows_cap(scalar_bytes: usize) -> usize {
    if scalar_bytes == 0 {
        return usize::MAX;
    }
    (SCALAR_EXPANSION_BYTES / scalar_bytes).max(1)
}

impl PhysicalPlanner {
    /// Wraps `input` so that the batches it emits keep the string and binary scalars in `exprs`,
    /// expanded to a batch's length, within `SCALAR_EXPANSION_BYTES`. Returns `input` as is when
    /// `exprs` expand no scalar.
    pub(crate) fn bound_scalar_expansion<'a>(
        &self,
        input: Arc<dyn ExecutionPlan>,
        exprs: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
    ) -> Arc<dyn ExecutionPlan> {
        let schema = input.schema();
        match self.scalar_expansion_rows(exprs, &schema) {
            Some(rows) => Arc::new(BatchSplitExec::new(input, rows)),
            None => input,
        }
    }

    /// Runs `join` at a batch size that keeps the string and binary scalars its filter expands
    /// within `SCALAR_EXPANSION_BYTES`. A join evaluates the filter over up to a batch size of
    /// the row pairs it matched, however wide its inputs, so a split under it would not bound
    /// that. Returns `join` as is when the filter expands no scalar or the session's batch size
    /// already keeps it within the bound.
    pub(crate) fn bound_join_filter_expansion(
        &self,
        join: Arc<dyn ExecutionPlan>,
        filter: Option<&JoinFilter>,
    ) -> Arc<dyn ExecutionPlan> {
        let Some(filter) = filter else {
            return join;
        };
        let batch_size = self.session_ctx.copied_config().batch_size();
        match self.scalar_expansion_rows([filter.expression()], filter.schema()) {
            Some(rows) if rows < batch_size => Arc::new(BatchSizeScopeExec::new(join, rows)),
            _ => join,
        }
    }

    /// Splits the probe input of a nested-loop join whose filter expands a string or binary
    /// scalar at the rows that keep it within `SCALAR_EXPANSION_BYTES`. The join evaluates the
    /// filter for one build row against a whole probe batch, whatever the session batch size, and
    /// some inputs, such as a range, size their batches when they are planned.
    pub(crate) fn bound_join_filter_probe(
        &self,
        probe: Arc<dyn ExecutionPlan>,
        filter: Option<&JoinFilter>,
    ) -> Arc<dyn ExecutionPlan> {
        match filter.and_then(|f| self.scalar_expansion_rows([f.expression()], f.schema())) {
            Some(rows) => Arc::new(BatchSplitExec::new(probe, rows)),
            None => probe,
        }
    }

    /// The most rows per batch at which the string and binary scalars `exprs` expand stay within
    /// `SCALAR_EXPANSION_BYTES`, or `None` when they expand no scalar.
    pub(crate) fn scalar_expansion_rows<'a>(
        &self,
        exprs: impl IntoIterator<Item = &'a Arc<dyn PhysicalExpr>>,
        schema: &Schema,
    ) -> Option<usize> {
        let bytes: usize = exprs
            .into_iter()
            .map(|expr| self.expanded_scalar_bytes(expr, schema))
            .sum();
        (bytes > 0).then(|| scalar_rows_cap(bytes))
    }

    /// The bytes of the string and binary scalars that evaluating `expr` expands to the batch's
    /// length, including those inside a list, struct or map scalar, added up, so that a scalar
    /// used twice counts twice.
    fn expanded_scalar_bytes(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> usize {
        match self.expansion(expr, schema) {
            Expansion::Scalar => self.scalar_bytes(expr, schema),
            Expansion::PerRow(bytes) => bytes,
        }
    }

    /// Classifies `expr` in one pass over its tree.
    ///
    /// A scalar is any subtree without a column reference or a volatile function. Only the widest
    /// scalar subtrees under an expression evaluated per row are evaluated, by `scalar_bytes`:
    /// `repeat(<subquery>, 8)` is wider than the subquery result it is built from. A scalar that a
    /// comparison or an `IN` list takes as a constant is compared and never expanded, and an
    /// operand computed per row counts the scalars it contains.
    fn expansion(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Expansion {
        // Evaluating a volatile function advances its seeded generator. A JVM UDF is the user's
        // code, which may have side effects or be slow, and a planner unit test has no JVM to
        // read a subquery result from.
        let per_row = expr.is::<Column>()
            || is_volatile(expr)
            || expr.is::<JvmScalarUdfExpr>()
            || (self.exec_context_id == TEST_EXEC_CONTEXT_ID && expr.is::<Subquery>());
        if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
            // The tested value is expanded to the batch's length. A member that IN compares as
            // a constant is not.
            let tested = self.expansion(in_list.expr(), schema);
            let members: Vec<_> = in_list
                .list()
                .iter()
                .map(|member| self.expansion(member, schema))
                .collect();
            if !per_row && tested.is_scalar() && members.iter().all(Expansion::is_scalar) {
                return Expansion::Scalar;
            }
            return Expansion::PerRow(
                self.bytes(in_list.expr(), tested, schema)
                    + members.iter().map(Expansion::per_row_bytes).sum::<usize>(),
            );
        }
        let children = expr.children();
        let expansions: Vec<_> = children
            .iter()
            .map(|child| self.expansion(child, schema))
            .collect();
        if !per_row && expansions.iter().all(Expansion::is_scalar) {
            return Expansion::Scalar;
        }
        let compared = expr
            .downcast_ref::<BinaryExpr>()
            .is_some_and(|binary| compares_as_datum(binary.op()));
        if compared {
            return Expansion::PerRow(expansions.iter().map(Expansion::per_row_bytes).sum());
        }
        Expansion::PerRow(
            children
                .into_iter()
                .zip(expansions)
                .map(|(child, expansion)| self.bytes(child, expansion, schema))
                .sum(),
        )
    }

    /// The bytes `expr` expands to the batch's length, given its `expansion`.
    fn bytes(&self, expr: &Arc<dyn PhysicalExpr>, expansion: Expansion, schema: &Schema) -> usize {
        match expansion {
            Expansion::Scalar => self.scalar_bytes(expr, schema),
            Expansion::PerRow(bytes) => bytes,
        }
    }

    /// The string and binary bytes of the scalar `expr`, evaluated here on a one-row batch. A
    /// scalar that fails to evaluate counts nothing, so that its error surfaces where Spark's
    /// would, at execution.
    fn scalar_bytes(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> usize {
        if !expr
            .data_type(schema)
            .is_ok_and(|data_type| holds_offset_bytes(&data_type))
        {
            return 0;
        }
        // One row, so that a kernel that expands its scalar arguments still yields one value.
        let Ok(one_row) = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        ) else {
            return 0;
        };
        let value = match expr.evaluate(&one_row) {
            Ok(ColumnarValue::Scalar(value)) => match value.to_array_of_size(1) {
                Ok(array) => array,
                Err(_) => return 0,
            },
            Ok(ColumnarValue::Array(array)) if array.len() == 1 => array,
            _ => return 0,
        };
        offset_bytes(&value)
    }
}

/// Whether an expression yields one value for a batch, computed at plan time, or a value per
/// row, with the bytes of the scalars that evaluating it expands to the batch's length.
#[derive(Clone, Copy)]
enum Expansion {
    Scalar,
    PerRow(usize),
}

impl Expansion {
    fn is_scalar(&self) -> bool {
        matches!(self, Expansion::Scalar)
    }

    /// The bytes an operand compared as a constant when it is a scalar expands.
    fn per_row_bytes(&self) -> usize {
        match self {
            Expansion::Scalar => 0,
            Expansion::PerRow(bytes) => *bytes,
        }
    }
}

/// Whether a value of `data_type` holds string or binary bytes behind 32-bit offsets, at the
/// top level or inside a list, struct or map, all of which an expansion repeats.
fn holds_offset_bytes(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::Binary => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => holds_offset_bytes(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| holds_offset_bytes(field.data_type())),
        _ => false,
    }
}

/// The string and binary value bytes in `array`, at the top level and inside its lists, structs
/// and maps.
fn offset_bytes(array: &ArrayRef) -> usize {
    match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value_data().len(),
        DataType::Binary => array.as_binary::<i32>().value_data().len(),
        DataType::List(_) => offset_bytes(array.as_list::<i32>().values()),
        DataType::LargeList(_) => offset_bytes(array.as_list::<i64>().values()),
        DataType::FixedSizeList(_, _) => offset_bytes(array.as_fixed_size_list().values()),
        DataType::Map(_, _) => {
            let entries: ArrayRef = Arc::new(array.as_map().entries().clone());
            offset_bytes(&entries)
        }
        DataType::Struct(_) => array.as_struct().columns().iter().map(offset_bytes).sum(),
        _ => 0,
    }
}

/// Whether DataFusion's `BinaryExpr` evaluates `op` with `apply_cmp`, which takes a scalar
/// operand as a `Datum` instead of expanding it to the batch's length.
fn compares_as_datum(op: &Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
            | Operator::LikeMatch
            | Operator::ILikeMatch
            | Operator::NotLikeMatch
            | Operator::NotILikeMatch
    )
}

fn is_volatile(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.is::<UuidExpr>()
        || expr.is::<RandStrExpr>()
        || expr.is::<RandExpr>()
        || expr.is::<RandnExpr>()
        || expr.is::<ShuffleExpr>()
        || expr.is::<MonotonicallyIncreasingId>()
        || expr
            .downcast_ref::<ScalarFunctionExpr>()
            .is_some_and(|f| f.fun().signature().volatility == Volatility::Volatile)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Field;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, col, in_list, lit};

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ])
    }

    fn bytes(expr: Arc<dyn PhysicalExpr>) -> usize {
        PhysicalPlanner::default().expanded_scalar_bytes(&expr, &schema())
    }

    #[test]
    fn scalar_rows_cap_bounds_the_rows_by_the_expanded_bytes() {
        assert_eq!(scalar_rows_cap(0), usize::MAX);
        assert_eq!(scalar_rows_cap(1024), 1024 * 1024);
        // A 256 KiB scalar expanded to 8192 rows needs 2 GiB; 4096 rows keep it at 1 GiB.
        assert_eq!(scalar_rows_cap(256 * 1024), 4096);
        // A scalar past 1 GiB still gets one row per batch.
        assert_eq!(scalar_rows_cap(2 * 1024 * 1024 * 1024), 1);
    }

    #[test]
    fn counts_string_scalars_and_not_columns() {
        assert_eq!(bytes(lit("abcd")), 4);
        assert_eq!(bytes(lit(7)), 0);
        assert_eq!(bytes(col("s", &schema()).unwrap()), 0);
    }

    #[test]
    fn counts_the_strings_inside_a_nested_scalar() {
        use arrow::array::{Int32Array, StringArray, StructArray};
        use datafusion::common::ScalarValue;
        let strings = ScalarValue::new_list_nullable(
            &[
                ScalarValue::Utf8(Some("abcd".into())),
                ScalarValue::Utf8(Some("ef".into())),
            ],
            &DataType::Utf8,
        );
        assert_eq!(bytes(lit(ScalarValue::List(Arc::clone(&strings)))), 6);
        let nested = ScalarValue::new_list_nullable(
            &[ScalarValue::List(strings)],
            &DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        );
        assert_eq!(bytes(lit(ScalarValue::List(nested))), 6);
        let ints = ScalarValue::new_list_nullable(&[ScalarValue::Int32(Some(7))], &DataType::Int32);
        assert_eq!(bytes(lit(ScalarValue::List(ints))), 0);
        let record = StructArray::from(vec![
            (
                Arc::new(Field::new("s", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["abcdefgh"])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("k", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            ),
        ]);
        assert_eq!(bytes(lit(ScalarValue::Struct(Arc::new(record)))), 8);
    }

    #[test]
    fn counts_a_scalar_built_by_an_expression_at_its_final_width() {
        let schema = schema();
        let built = binary(lit("abcd"), Operator::StringConcat, lit("efgh"), &schema).unwrap();
        assert_eq!(bytes(Arc::clone(&built)), 8);
        // Under a column reference the scalar subtree still counts, once per use.
        let over_column = binary(
            Arc::clone(&built),
            Operator::StringConcat,
            col("s", &schema).unwrap(),
            &schema,
        )
        .unwrap();
        assert_eq!(bytes(Arc::clone(&over_column)), 8);
        let twice = binary(over_column, Operator::StringConcat, built, &schema).unwrap();
        assert_eq!(bytes(twice), 16);
    }

    #[test]
    fn measuring_a_seeded_generator_does_not_advance_it() {
        use datafusion_comet_spark_expr::UuidExpr;
        let one_row = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .unwrap();
        let first_draw =
            |expr: &Arc<dyn PhysicalExpr>| expr.evaluate(&one_row).unwrap().into_array(1).unwrap();
        let measured: Arc<dyn PhysicalExpr> = Arc::new(UuidExpr::new(0));
        assert_eq!(bytes(Arc::clone(&measured)), 0);
        let fresh: Arc<dyn PhysicalExpr> = Arc::new(UuidExpr::new(0));
        assert_eq!(*first_draw(&measured), *first_draw(&fresh));
    }

    #[test]
    fn splits_at_the_scalar_cap_whatever_the_session_batch_size() {
        use datafusion::execution::context::SessionContext;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::prelude::SessionConfig;
        let session = SessionContext::new_with_config(SessionConfig::new().with_batch_size(256));
        let planner = PhysicalPlanner::new(Arc::new(session), 0);
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(schema())));
        // The operators below do not keep to the session's 256 rows, so the split is still
        // installed, at the 4096 rows a 256 KiB scalar allows.
        let wide = lit("x".repeat(256 * 1024));
        let bounded = planner.bound_scalar_expansion(input, [&wide]);
        let split = bounded
            .downcast_ref::<BatchSplitExec>()
            .expect("a split under the expanding operator");
        assert_eq!(4096, split.batch_size());
    }

    #[test]
    fn counts_a_scalar_beside_a_volatile_sibling_without_evaluating_the_sibling() {
        use datafusion_comet_spark_expr::UuidExpr;
        let schema = schema();
        let one_row = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .unwrap();
        let first_draw =
            |expr: &Arc<dyn PhysicalExpr>| expr.evaluate(&one_row).unwrap().into_array(1).unwrap();
        let uuid: Arc<dyn PhysicalExpr> = Arc::new(UuidExpr::new(0));
        let mixed = binary(
            lit("x".repeat(256 * 1024)),
            Operator::StringConcat,
            Arc::clone(&uuid),
            &schema,
        )
        .unwrap();
        assert_eq!(bytes(mixed), 256 * 1024);
        let fresh: Arc<dyn PhysicalExpr> = Arc::new(UuidExpr::new(0));
        assert_eq!(*first_draw(&uuid), *first_draw(&fresh));
    }

    #[test]
    fn skips_the_members_of_an_in_list() {
        let schema = schema();
        let expr = in_list(
            col("s", &schema).unwrap(),
            vec![lit("abcd"), lit("efgh")],
            &false,
            &schema,
        )
        .unwrap();
        assert_eq!(bytes(expr), 0);
    }

    #[test]
    fn counts_the_scalar_in_a_list_member_computed_per_row() {
        use datafusion_comet_spark_expr::spark_in_list;
        let schema = schema();
        let per_row = binary(
            lit("x".repeat(256 * 1024)),
            Operator::StringConcat,
            col("s", &schema).unwrap(),
            &schema,
        )
        .unwrap();
        // The per-row member expands its scalar for every input row; the literal is compared.
        let expr = spark_in_list(
            col("s", &schema).unwrap(),
            vec![per_row, lit("foo")],
            false,
            &schema,
        )
        .unwrap();
        assert!(expr.is::<InListExpr>());
        assert_eq!(bytes(expr), 256 * 1024);
    }

    #[test]
    fn wraps_the_input_at_the_scalar_cap() {
        use datafusion::physical_plan::empty::EmptyExec;
        let planner = PhysicalPlanner::default();
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(schema())));
        let none = planner.bound_scalar_expansion(Arc::clone(&input), [&lit(7)]);
        assert_eq!("EmptyExec", none.name());
        let split_at = |exprs: &[Arc<dyn PhysicalExpr>]| {
            planner
                .bound_scalar_expansion(Arc::clone(&input), exprs)
                .downcast_ref::<BatchSplitExec>()
                .expect("a split under the expanding operator")
                .batch_size()
        };
        // A small scalar allows more rows than any batch holds, so the split slices nothing.
        assert_eq!(256 * 1024 * 1024, split_at(&[lit("abcd")]));
        let wide = lit("x".repeat(256 * 1024));
        assert_eq!(2048, split_at(&[Arc::clone(&wide), wide]));
    }

    #[test]
    fn bounds_a_join_by_the_scalar_its_filter_expands() {
        use datafusion::common::JoinSide;
        use datafusion::physical_plan::empty::EmptyExec;
        use datafusion::physical_plan::joins::utils::ColumnIndex;
        let planner = PhysicalPlanner::default();
        let join: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(schema())));
        let filter_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let filter = |scalar: Arc<dyn PhysicalExpr>| {
            let expr = binary(
                scalar,
                Operator::StringConcat,
                col("s", &filter_schema).unwrap(),
                &filter_schema,
            )
            .unwrap();
            let side = ColumnIndex {
                index: 1,
                side: JoinSide::Left,
            };
            JoinFilter::new(expr, vec![side], Arc::clone(&filter_schema))
        };
        let wide = filter(lit("x".repeat(256 * 1024)));
        let bounded = planner.bound_join_filter_expansion(Arc::clone(&join), Some(&wide));
        let scope = bounded
            .downcast_ref::<BatchSizeScopeExec>()
            .expect("a batch size scope above the join");
        assert_eq!(4096, scope.batch_size());
        // A scalar the session batch size already keeps within the bound, or no filter at all,
        // leaves the join as it is.
        let small = filter(lit("abcd"));
        let unbounded = planner.bound_join_filter_expansion(Arc::clone(&join), Some(&small));
        assert!(Arc::ptr_eq(&unbounded, &join));
        assert!(Arc::ptr_eq(
            &planner.bound_join_filter_expansion(Arc::clone(&join), None),
            &join
        ));
        // A nested-loop join's probe input is split, since the join evaluates the filter over a
        // whole probe batch, at the cap even when the session batch size is within it.
        let probe = planner.bound_join_filter_probe(Arc::clone(&join), Some(&wide));
        let split = probe
            .downcast_ref::<BatchSplitExec>()
            .expect("a split under the probe side");
        assert_eq!(4096, split.batch_size());
        let small_probe = planner.bound_join_filter_probe(Arc::clone(&join), Some(&small));
        assert_eq!(
            256 * 1024 * 1024,
            small_probe
                .downcast_ref::<BatchSplitExec>()
                .unwrap()
                .batch_size()
        );
        assert!(Arc::ptr_eq(
            &planner.bound_join_filter_probe(Arc::clone(&join), None),
            &join
        ));
    }

    #[test]
    fn skips_a_scalar_that_a_comparison_takes_as_a_datum() {
        let schema = schema();
        let wide = lit("x".repeat(256 * 1024));
        for op in [
            Operator::Eq,
            Operator::NotEq,
            Operator::Lt,
            Operator::IsNotDistinctFrom,
        ] {
            let direct =
                binary(col("s", &schema).unwrap(), op, Arc::clone(&wide), &schema).unwrap();
            assert_eq!(bytes(direct), 0, "{op}");
            // An operand computed per row still expands the scalar it contains.
            let per_row = binary(
                Arc::clone(&wide),
                Operator::StringConcat,
                col("s", &schema).unwrap(),
                &schema,
            )
            .unwrap();
            let compared = binary(col("s", &schema).unwrap(), op, per_row, &schema).unwrap();
            assert_eq!(bytes(compared), 256 * 1024, "{op}");
        }
    }
}
