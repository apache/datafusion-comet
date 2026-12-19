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
//! The operators bounded are the projection, the filter, the hash aggregate, a sort with a limit
//! and the hash and range shuffle writers. A join filter, hash join keys, `ExpandExec`, a
//! window's partition and order expressions, a generator, a sort without a limit and the body
//! of a lambda function still expand a large scalar over the whole batch they receive. See
//! <https://github.com/apache/datafusion-comet/issues/7689>.
//!
//! To measure a scalar, the planner evaluates each widest column-free subtree that holds a
//! string, binary or nested value in these operators' expressions on a two-row batch, once per
//! task, and again for each operand of a kernel that returns an array for it. Nearly all of them
//! are literals. A scalar function that is expensive to evaluate should be treated as per row in
//! `PhysicalPlanner::expansion`, as a JVM UDF is.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::logical_expr::{ColumnarValue, Operator, Volatility};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_comet_operators::BatchSplitExec;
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
        let bytes: usize = exprs
            .into_iter()
            .map(|expr| self.expanded_scalar_bytes(expr, &schema))
            .sum();
        if bytes == 0 {
            return input;
        }
        Arc::new(BatchSplitExec::new(input, scalar_rows_cap(bytes)))
    }

    /// The bytes of the string and binary scalars that evaluating `expr` expands to the batch's
    /// length, including those inside a list, struct or map scalar, added up, so that a scalar
    /// used twice counts twice.
    fn expanded_scalar_bytes(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> usize {
        let expansion = self.expansion(expr, schema);
        self.bytes(expr, expansion, Use::Expanded, schema)
    }

    /// Classifies `expr` in one pass over its tree.
    ///
    /// A scalar is any subtree without a column reference or a volatile function. Only the widest
    /// scalar subtrees are evaluated, by `scalar_bytes`: `repeat(<subquery>, 8)` is wider than the
    /// subquery result it is built from.
    fn expansion(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Expansion {
        // Evaluating a volatile function advances its seeded generator. A JVM UDF is the user's
        // code, which may have side effects or be slow, and a planner unit test has no JVM to
        // read a subquery result from.
        let per_row = expr.is::<Column>()
            || is_volatile(expr)
            || expr.is::<JvmScalarUdfExpr>()
            || (self.exec_context_id == TEST_EXEC_CONTEXT_ID && expr.is::<Subquery>());
        let children = expr.children();
        let expansions: Vec<_> = children
            .iter()
            .map(|child| self.expansion(child, schema))
            .collect();
        if !per_row && expansions.iter().all(Expansion::is_scalar) {
            let strings = expr
                .data_type(schema)
                .is_ok_and(|data_type| holds_offset_bytes(&data_type))
                || expansions
                    .iter()
                    .any(|expansion| matches!(expansion, Expansion::Scalar { strings: true }));
            return Expansion::Scalar { strings };
        }
        Expansion::PerRow(self.operand_bytes(expr, children, expansions, schema))
    }

    /// The bytes `expr` expands to the batch's length from its operands, given their
    /// `expansions`. A comparison or an `IN` list compares an operand that evaluates to a
    /// scalar as a constant and does not expand it. `IN` expands a scalar tested value when a
    /// member is not constant. When every member is, it compares the value against a static
    /// filter instead, but the value is counted either way, which costs at most a split that
    /// slices nothing it needed to.
    fn operand_bytes(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        children: Vec<&Arc<dyn PhysicalExpr>>,
        expansions: Vec<Expansion>,
        schema: &Schema,
    ) -> usize {
        let is_in_list = expr.is::<InListExpr>();
        let compared = expr
            .downcast_ref::<BinaryExpr>()
            .is_some_and(|binary| compares_as_datum(binary.op()));
        children
            .into_iter()
            .zip(expansions)
            .enumerate()
            .map(|(i, (child, expansion))| {
                let tested = is_in_list && i == 0;
                let used = if compared || (is_in_list && !tested) {
                    Use::Compared
                } else {
                    Use::Expanded
                };
                self.bytes(child, expansion, used, schema)
            })
            .sum()
    }

    /// The bytes `expr` expands to the batch's length, given its `expansion` and how its parent
    /// `used` it.
    fn bytes(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        expansion: Expansion,
        used: Use,
        schema: &Schema,
    ) -> usize {
        match expansion {
            Expansion::Scalar { strings: true } => self.scalar_bytes(expr, used, schema),
            Expansion::Scalar { strings: false } => 0,
            Expansion::PerRow(bytes) => bytes,
        }
    }

    /// The bytes the scalar `expr` expands to the batch's length, evaluated here on a two-row
    /// batch. A kernel that returns `ColumnarValue::Scalar` computes one value per batch, which
    /// counts unless the parent compares it as a constant. One that returns an array, such as
    /// `element_at` over a list or an `IN` list, has expanded its value to the batch's length
    /// along with the scalars it takes, and those are measured in turn. A scalar that fails to
    /// evaluate counts nothing, so that its error surfaces where Spark's would, at execution.
    fn scalar_bytes(&self, expr: &Arc<dyn PhysicalExpr>, used: Use, schema: &Schema) -> usize {
        match expr.evaluate(&two_rows()) {
            Ok(ColumnarValue::Scalar(value)) => {
                let own = match (used, value.to_array_of_size(1)) {
                    (Use::Expanded, Ok(array)) => offset_bytes(&array),
                    _ => 0,
                };
                own + self.batch_wide_bytes(expr, schema)
            }
            Ok(ColumnarValue::Array(array)) if array.len() == 2 => {
                let children = expr.children();
                let expansions = children
                    .iter()
                    .map(|child| self.expansion(child, schema))
                    .collect();
                offset_bytes(&array).div_ceil(2)
                    + self.operand_bytes(expr, children, expansions, schema)
            }
            _ => 0,
        }
    }

    /// The bytes that the children of the scalar `expr` expand to the batch's length although
    /// `expr` returns a scalar. A `CASE` whose rows all choose one branch returns that branch's
    /// value, after evaluating its `WHEN` over the whole batch, which an `IN` can expand. A child
    /// that returns an array ran over the batch and is measured; one that returns a scalar is
    /// searched in turn, without counting its own value, since `expr` took it as computed once.
    fn batch_wide_bytes(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> usize {
        expr.children()
            .into_iter()
            .map(|child| match child.evaluate(&two_rows()) {
                Ok(ColumnarValue::Array(_)) => self.scalar_bytes(child, Use::Expanded, schema),
                Ok(ColumnarValue::Scalar(_)) => self.batch_wide_bytes(child, schema),
                Err(_) => 0,
            })
            .sum()
    }
}

/// An empty batch of two rows, so that a kernel that expands its scalar arguments returns an
/// array.
fn two_rows() -> RecordBatch {
    RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(2)),
    )
    .expect("a batch without columns takes any row count")
}

/// Whether an expression yields one value for a batch, computed at plan time, or a value per
/// row, with the bytes of the scalars that evaluating it expands to the batch's length.
#[derive(Clone, Copy)]
enum Expansion {
    /// No column reference or volatile function. `strings` is whether a node in the subtree
    /// holds string or binary bytes, without which it has nothing to measure.
    Scalar {
        strings: bool,
    },
    PerRow(usize),
}

impl Expansion {
    fn is_scalar(&self) -> bool {
        matches!(self, Expansion::Scalar { .. })
    }
}

/// How an operator uses an operand.
#[derive(Clone, Copy)]
enum Use {
    /// Expanded to the batch's length, as most kernels do with a scalar argument.
    Expanded,
    /// Compared as a constant by a comparison or an `IN` list.
    Compared,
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
        use datafusion::config::ConfigOptions;
        let schema = schema();
        // Spark's `concat`, which returns a scalar for scalar arguments.
        let built: Arc<dyn PhysicalExpr> = Arc::new(
            ScalarFunctionExpr::try_new(
                datafusion::functions::string::concat(),
                vec![lit("abcd"), lit("efgh")],
                &schema,
                Arc::new(ConfigOptions::default()),
            )
            .unwrap(),
        );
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
        // The `||` operator expands both scalar operands to the batch's length before it
        // concatenates them, so they count along with its result.
        let operator = binary(lit("abcd"), Operator::StringConcat, lit("efgh"), &schema).unwrap();
        assert_eq!(bytes(operator), 16);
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
    fn counts_the_tested_value_of_a_column_free_in_list() {
        use datafusion::common::ScalarValue;
        use datafusion_comet_spark_expr::{create_query_context_map, ListExtract};
        let schema = schema();
        let wide = lit("x".repeat(256 * 1024));
        // element_at(array('a'), 1) returns an array, so the member is not constant and IN
        // expands its tested value to the batch's length, even though nothing is a column.
        let list =
            ScalarValue::new_list_nullable(&[ScalarValue::Utf8(Some("a".into()))], &DataType::Utf8);
        let member: Arc<dyn PhysicalExpr> = Arc::new(ListExtract::new(
            lit(ScalarValue::List(list)),
            lit(1),
            None,
            true,
            false,
            None,
            create_query_context_map(),
        ));
        let expr = in_list(wide, vec![member, lit("b")], &false, &schema).unwrap();
        // The tested value, plus the member's one-byte value and the list it came from.
        assert_eq!(bytes(expr), 256 * 1024 + 2);
    }

    #[test]
    fn counts_what_a_constant_case_expands_in_its_when() {
        use datafusion::common::ScalarValue;
        use datafusion_comet_spark_expr::{
            create_case_when, create_query_context_map, ListExtract,
        };
        let schema = schema();
        let list =
            ScalarValue::new_list_nullable(&[ScalarValue::Utf8(Some("a".into()))], &DataType::Utf8);
        let member: Arc<dyn PhysicalExpr> = Arc::new(ListExtract::new(
            lit(ScalarValue::List(list)),
            lit(1),
            None,
            true,
            false,
            None,
            create_query_context_map(),
        ));
        let when = in_list(
            lit("x".repeat(256 * 1024)),
            vec![member, lit("b")],
            &false,
            &schema,
        )
        .unwrap();
        // Every row chooses ELSE, so the CASE returns 2 as a scalar, but only after its WHEN
        // expanded the tested value to the batch's length.
        let case = create_case_when(vec![(when, lit(-1i64))], Some(lit(2i64)), &schema).unwrap();
        let k = Arc::new(datafusion::physical_expr::expressions::CastExpr::new(
            col("k", &schema).unwrap(),
            DataType::Int64,
            None,
        ));
        let expr = binary(k, Operator::Eq, case, &schema).unwrap();
        assert_eq!(bytes(expr), 256 * 1024 + 2);
    }

    #[test]
    fn counts_a_compared_scalar_whose_kernel_expands_it() {
        use datafusion::common::ScalarValue;
        use datafusion_comet_spark_expr::{create_query_context_map, ListExtract};
        let schema = schema();
        let wide = ScalarValue::new_list_nullable(
            &[ScalarValue::Utf8(Some("x".repeat(256 * 1024)))],
            &DataType::Utf8,
        );
        // element_at(array(<wide>), 1) has no column, but `ListExtract` expands its list to the
        // batch's length, so the comparison receives an array, not a constant.
        let element: Arc<dyn PhysicalExpr> = Arc::new(ListExtract::new(
            lit(ScalarValue::List(wide)),
            lit(1),
            None,
            true,
            false,
            None,
            create_query_context_map(),
        ));
        let compared = binary(col("s", &schema).unwrap(), Operator::Eq, element, &schema).unwrap();
        // The extracted value and the list it came from.
        assert_eq!(bytes(compared), 2 * 256 * 1024);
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
