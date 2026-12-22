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
//! To measure a scalar, the planner evaluates each node that holds a string, binary or nested
//! value in each widest column-free subtree of these operators' expressions once per task, on a
//! two-row batch and over the values its operands already gave. Nearly all of them are literals.
//! A scalar function that is expensive to evaluate should be treated as per row in
//! `PhysicalPlanner::expansion`, as a JVM UDF is.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, FieldRef, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::logical_expr::{ColumnarValue, Operator, Volatility};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, Literal};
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
    /// `expansions`, each used as `operand_use` says.
    fn operand_bytes(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        children: Vec<&Arc<dyn PhysicalExpr>>,
        expansions: Vec<Expansion>,
        schema: &Schema,
    ) -> usize {
        children
            .into_iter()
            .zip(expansions)
            .enumerate()
            .map(|(i, (child, expansion))| {
                self.bytes(child, expansion, operand_use(expr, i), schema)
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
            Expansion::Scalar { strings: true } => {
                let probe = self.probe(expr, schema);
                match used {
                    Use::Expanded => probe.expanded,
                    Use::Compared => probe.compared,
                }
            }
            Expansion::Scalar { strings: false } => 0,
            Expansion::PerRow(bytes) => bytes,
        }
    }

    /// Measures the scalar `expr` bottom up, evaluating each node that holds string or binary
    /// bytes once on a two-row batch, over the values its operands' probes computed.
    ///
    /// A kernel that returns `ColumnarValue::Scalar` computes one value per batch, which counts
    /// unless the parent compares it as a constant. Its operands that returned an array still ran
    /// over the whole batch, as the `WHEN` of a `CASE` whose rows all choose one branch does, and
    /// count too; those that returned a scalar are searched in turn, without counting their own
    /// value. A kernel that returns an array, such as `element_at` over a list or an `IN` list,
    /// has expanded its value to the batch's length along with the operands it takes. A node
    /// whose operands hold more than `PROBE_BYTES` per row is not evaluated, since expanding them
    /// to two rows could pass Arrow's offsets, and every operand counts as expanded. A scalar that
    /// fails to evaluate counts nothing, so that its error surfaces where Spark's would, at
    /// execution.
    fn probe(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Probe {
        let children = expr.children();
        let probes: Vec<Probe> = children
            .iter()
            .map(|child| self.probe(child, schema))
            .collect();
        let strings = expr
            .data_type(schema)
            .is_ok_and(|data_type| holds_offset_bytes(&data_type))
            || probes.iter().any(|probe| probe.strings);
        if !strings {
            return Probe::unmeasured();
        }
        if probes
            .iter()
            .any(|probe| matches!(probe.outcome, Outcome::TooWide))
            || probes.iter().map(|probe| probe.row_bytes).sum::<usize>() > PROBE_BYTES
        {
            let bytes = probes.iter().map(|probe| probe.expanded).sum();
            return Probe {
                outcome: Outcome::TooWide,
                strings,
                row_bytes: 0,
                expanded: bytes,
                compared: bytes,
                batch_wide: bytes,
            };
        }
        let batch_wide = probes
            .iter()
            .map(|probe| match &probe.outcome {
                Outcome::Value(ColumnarValue::Array(_)) => probe.expanded,
                Outcome::Value(ColumnarValue::Scalar(_)) => probe.batch_wide,
                _ => 0,
            })
            .sum();
        let outcome = match evaluate_over(expr, &children, &probes) {
            Ok(value) => Outcome::Value(value),
            Err(_) => Outcome::Failed,
        };
        let (row_bytes, expanded, compared) = match &outcome {
            Outcome::Value(ColumnarValue::Scalar(value)) => {
                let own = value
                    .to_array_of_size(1)
                    .map_or(0, |array| offset_bytes(&array));
                (own, own + batch_wide, batch_wide)
            }
            Outcome::Value(ColumnarValue::Array(array)) if array.len() == 2 => {
                let own = offset_bytes(array).div_ceil(2);
                let operands: usize = probes
                    .iter()
                    .enumerate()
                    .map(|(i, probe)| match operand_use(expr, i) {
                        Use::Expanded => probe.expanded,
                        Use::Compared => probe.compared,
                    })
                    .sum();
                (own, own + operands, own + operands)
            }
            _ => (0, 0, 0),
        };
        Probe {
            outcome,
            strings,
            row_bytes,
            expanded,
            compared,
            batch_wide,
        }
    }
}

/// The most bytes per row that a node's operands may hold for it to be evaluated on two rows.
/// A kernel that expands them builds twice that, which must stay within Arrow's 32-bit offsets.
const PROBE_BYTES: usize = if cfg!(test) {
    // Small enough for a test to pass without allocating half a gigabyte.
    1 << 20
} else {
    SCALAR_EXPANSION_BYTES / 2
};

/// How `expr` uses its `i`th operand. A comparison or an `IN` list compares an operand that
/// evaluates to a scalar as a constant and does not expand it. `IN` expands a scalar tested value
/// when a member is not constant. When every member is, it compares the value against a static
/// filter instead, but the value is counted either way, which costs at most a split that slices
/// nothing it needed to.
fn operand_use(expr: &Arc<dyn PhysicalExpr>, i: usize) -> Use {
    let compared = expr
        .downcast_ref::<BinaryExpr>()
        .is_some_and(|binary| compares_as_datum(binary.op()));
    if compared || (expr.is::<InListExpr>() && i > 0) {
        Use::Compared
    } else {
        Use::Expanded
    }
}

/// Evaluates `expr` on two rows, with each operand that is not a literal replaced by the value
/// its probe computed, so that no subtree is evaluated again for each node above it.
fn evaluate_over(
    expr: &Arc<dyn PhysicalExpr>,
    children: &[&Arc<dyn PhysicalExpr>],
    probes: &[Probe],
) -> datafusion::common::Result<ColumnarValue> {
    if children.is_empty() {
        return expr.evaluate(&two_rows());
    }
    let operands = children
        .iter()
        .zip(probes)
        .map(|(child, probe)| match &probe.outcome {
            Outcome::Value(value) if !child.is::<Literal>() => Arc::new(Evaluated {
                expr: Arc::clone(child),
                value: value.clone(),
            })
                as Arc<dyn PhysicalExpr>,
            _ => Arc::clone(child),
        })
        .collect();
    Arc::clone(expr)
        .with_new_children(operands)?
        .evaluate(&two_rows())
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

/// What evaluating a scalar subtree on two rows gave.
enum Outcome {
    /// It holds no string or binary bytes, so it was left for its parent to evaluate.
    Unmeasured,
    Value(ColumnarValue),
    Failed,
    /// It was not evaluated, since its operands were too wide to expand to two rows.
    TooWide,
}

/// The measurement of a scalar subtree, which its parent reads instead of evaluating it again.
struct Probe {
    outcome: Outcome,
    /// Whether a node in the subtree holds string or binary bytes.
    strings: bool,
    /// The bytes of one row of its value.
    row_bytes: usize,
    /// The bytes it expands to the batch's length when its parent expands it, and when its
    /// parent compares it as a constant.
    expanded: usize,
    compared: usize,
    /// The bytes its operands expand to the batch's length although it returns a scalar.
    batch_wide: usize,
}

impl Probe {
    fn unmeasured() -> Self {
        Self {
            outcome: Outcome::Unmeasured,
            strings: false,
            row_bytes: 0,
            expanded: 0,
            compared: 0,
            batch_wide: 0,
        }
    }
}

/// An operand already evaluated, which returns its value without evaluating it again.
#[derive(Debug)]
struct Evaluated {
    expr: Arc<dyn PhysicalExpr>,
    value: ColumnarValue,
}

impl std::hash::Hash for Evaluated {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.expr.hash(state);
    }
}

impl PartialEq for Evaluated {
    fn eq(&self, other: &Self) -> bool {
        self.expr.eq(&other.expr)
    }
}

impl Eq for Evaluated {}

impl std::fmt::Display for Evaluated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.expr.fmt(f)
    }
}

impl PhysicalExpr for Evaluated {
    fn data_type(&self, input_schema: &Schema) -> datafusion::common::Result<DataType> {
        self.expr.data_type(input_schema)
    }

    fn nullable(&self, input_schema: &Schema) -> datafusion::common::Result<bool> {
        self.expr.nullable(input_schema)
    }

    fn return_field(&self, input_schema: &Schema) -> datafusion::common::Result<FieldRef> {
        self.expr.return_field(input_schema)
    }

    fn evaluate(&self, _batch: &RecordBatch) -> datafusion::common::Result<ColumnarValue> {
        Ok(self.value.clone())
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> datafusion::common::Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.expr.fmt_sql(f)
    }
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
    fn counts_what_a_case_expands_below_a_scalar_operand() {
        use datafusion::common::ScalarValue;
        use datafusion::physical_expr::expressions::is_not_null;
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
        // coalesce(CASE WHEN <IN> THEN -1 END, 2), as Comet plans it. No row chooses a branch of
        // the inner CASE, which returns a scalar NULL, so the outer CASE returns 2 as a scalar.
        // Both see only scalars, but the IN under them expanded its tested value.
        let inner = create_case_when(vec![(when, lit(-1i64))], None, &schema).unwrap();
        let outer = create_case_when(
            vec![(is_not_null(Arc::clone(&inner)).unwrap(), inner)],
            Some(lit(2i64)),
            &schema,
        )
        .unwrap();
        let k = Arc::new(datafusion::physical_expr::expressions::CastExpr::new(
            col("k", &schema).unwrap(),
            DataType::Int64,
            None,
        ));
        let expr = binary(k, Operator::Eq, outer, &schema).unwrap();
        // The inner CASE is an operand twice, in the WHEN and as the THEN, and counts for each.
        assert_eq!(bytes(expr), 2 * (256 * 1024 + 2));
    }

    /// Counts how often its child is evaluated.
    #[derive(Debug)]
    struct Counted {
        child: Arc<dyn PhysicalExpr>,
        evaluations: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl std::hash::Hash for Counted {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            self.child.hash(state);
        }
    }

    impl PartialEq for Counted {
        fn eq(&self, other: &Self) -> bool {
            self.child.eq(&other.child)
        }
    }

    impl Eq for Counted {}

    impl std::fmt::Display for Counted {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "counted({})", self.child)
        }
    }

    impl PhysicalExpr for Counted {
        fn data_type(&self, schema: &Schema) -> datafusion::common::Result<DataType> {
            self.child.data_type(schema)
        }

        fn nullable(&self, schema: &Schema) -> datafusion::common::Result<bool> {
            self.child.nullable(schema)
        }

        fn evaluate(&self, batch: &RecordBatch) -> datafusion::common::Result<ColumnarValue> {
            self.evaluations
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.child.evaluate(batch)
        }

        fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
            vec![&self.child]
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn PhysicalExpr>>,
        ) -> datafusion::common::Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Counted {
                child: Arc::clone(&children[0]),
                evaluations: Arc::clone(&self.evaluations),
            }))
        }

        fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            self.child.fmt_sql(f)
        }
    }

    fn counted(
        child: Arc<dyn PhysicalExpr>,
    ) -> (Arc<dyn PhysicalExpr>, Arc<std::sync::atomic::AtomicUsize>) {
        let evaluations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let expr = Arc::new(Counted {
            child,
            evaluations: Arc::clone(&evaluations),
        });
        (expr, evaluations)
    }

    #[test]
    fn evaluates_each_node_of_a_scalar_chain_once() {
        use datafusion::config::ConfigOptions;
        let schema = schema();
        let (leaf, evaluations) = counted(lit("abcd"));
        // repeat(repeat(...repeat(leaf, 1)..., 1), 1), as nested `concat`s of one argument.
        let mut chain = leaf;
        for _ in 0..8 {
            chain = Arc::new(
                ScalarFunctionExpr::try_new(
                    datafusion::functions::string::concat(),
                    vec![chain],
                    &schema,
                    Arc::new(ConfigOptions::default()),
                )
                .unwrap(),
            );
        }
        assert_eq!(bytes(chain), 4);
        assert_eq!(evaluations.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn does_not_probe_an_in_list_over_a_value_too_wide_for_two_rows() {
        use datafusion::common::ScalarValue;
        use datafusion_comet_spark_expr::{create_query_context_map, ListExtract};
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
        // A tested value wider than `PROBE_BYTES` would pass the offsets if the dynamic list
        // expanded it to two rows, so the IN, and the expression over it, are not evaluated.
        let wide = lit("x".repeat(PROBE_BYTES + 1));
        let in_list = in_list(wide, vec![member, lit("b")], &false, &schema).unwrap();
        let (expr, evaluations) = counted(in_list);
        // Every operand counts as expanded: the value, the member's value and the list it came
        // from, and the literal member.
        assert_eq!(bytes(expr), PROBE_BYTES + 1 + 2 + 1);
        assert_eq!(evaluations.load(std::sync::atomic::Ordering::Relaxed), 0);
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
