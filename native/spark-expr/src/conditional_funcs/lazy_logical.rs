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

use super::case_when::{cannot_fail, is_infallible};
use super::null_short_circuit::{evaluate_projected, project};
use crate::{
    spark_comparison, spark_in_list, CaseWhenExpr, Cast, CheckedBinaryExpr, FloatOperands,
    GetStructField, IfExpr, NormalizeNaNAndZero, SparkComparison, WideDecimalBinaryExpr,
};
use arrow::array::{Array, BooleanArray};
use arrow::compute::{and_kleene, or_kleene};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::common::cast::as_boolean_array;
use datafusion::common::{internal_datafusion_err, Result};
use datafusion::logical_expr::Volatility;
use datafusion::logical_expr::{ColumnarValue, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, IsNotNullExpr, IsNullExpr, LambdaVariable, Literal, NotExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Spark's `AND` and `OR`, which evaluate the right operand only for the rows that the left one
/// has not decided: the rows where it is not false for `AND`, and not true for `OR`.
///
/// DataFusion's `BinaryExpr` evaluates both operands over the whole batch, so a right operand that
/// can fail, such as an ANSI division or cast, would fail on a row that Spark never evaluates it
/// for, such as `v != 0 AND 100 / v > 1` on a row where `v = 0`.
#[derive(Debug)]
pub struct LazyLogical {
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
    /// The input columns that `right` reads
    projection: Vec<usize>,
    /// `right` reading those columns from a batch of just them, so that skipping rows filters no
    /// other column. It is evaluated in place of `right` for every batch, since rebuilding it gave
    /// it its own copy of any state kept across batches
    projected: Arc<dyn PhysicalExpr>,
    /// Whether to try `right` over the whole batch first when most rows need it, which costs less
    /// than selecting rows. That is wrong for an expression whose result depends on the rows it
    /// has seen, so it requires a deterministic `right`. If that fails on a row that Spark skips,
    /// the rows are selected instead, here and for the batches after it.
    speculate: AtomicBool,
}

impl LazyLogical {
    /// Creates `left op right`, where `op` is `AND` or `OR`, over Boolean operands. It evaluates `right`
    /// lazily if `right` could fail on a row that `left` decides, and is a plain [`BinaryExpr`]
    /// otherwise.
    pub fn wrap(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
        input_schema: &Schema,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let booleans = left.data_type(input_schema).ok() == Some(DataType::Boolean)
            && right.data_type(input_schema).ok() == Some(DataType::Boolean);
        if !booleans || cannot_fail(&right, input_schema) {
            return Ok(Arc::new(BinaryExpr::new(left, op, right)));
        }
        Ok(Arc::new(Self::try_new(left, op, right)?))
    }

    fn try_new(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
    ) -> Result<Self> {
        let (projection, projected) = project(&right)?;
        let speculate = AtomicBool::new(is_deterministic(&right));
        Ok(Self {
            left,
            op,
            right,
            projection,
            projected,
            speculate,
        })
    }
}

/// Creates `value IN (candidates)` as the chain of equalities that Spark evaluates it as, each
/// candidate that can fail only for the rows that no earlier one has matched, or `None` if it has
/// no such form. A run of candidates that cannot fail is one `IN`, so that it keeps a hash set.
///
/// Spark's `In` returns true at the first candidate that equals the value, and NULL if none does
/// and one is NULL, which is that of `value = c1 OR value = c2 OR ...`. A candidate that can fail
/// is then evaluated only for the rows that the ones before it have not matched, and no candidate
/// is evaluated at all for a row whose value is NULL, which Spark returns NULL for at once: the
/// first candidate is assumed always evaluated only when the value cannot be NULL. The value is
/// evaluated once per term, so this requires it to be a cheap expression: one that
/// `is_infallible` accepts, or a column, a struct field, a literal, a widening cast, or
/// arithmetic over them, however it can fail.
/// This returns `None` when no candidate after the first can fail (the first included when the
/// value can be NULL), when the value is not one of those cheap expressions, and when a candidate
/// has another type than the value.
pub fn lazy_in_list(
    value: &Arc<dyn PhysicalExpr>,
    candidates: &[Arc<dyn PhysicalExpr>],
    negated: bool,
    schema: &Schema,
) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let nullable = value.nullable(schema)?;
    // Spark evaluates no candidate for a row whose value is NULL
    let mut skipped = candidates.iter().skip(usize::from(!nullable));
    if skipped.all(|c| cannot_fail(c, schema)) || !is_cheap(value, schema) {
        return Ok(None);
    }
    let value_type = value.data_type(schema)?;
    if !candidates
        .iter()
        .all(|c| c.data_type(schema).is_ok_and(|t| t == value_type))
    {
        return Ok(None);
    }
    // A run of candidates that cannot fail is matched at once, as the IN it would be alone. The
    // chain evaluates a candidate that can fail only for the rows that the ones before it did not
    // match.
    let mut terms = vec![];
    let mut rest = candidates;
    while !rest.is_empty() {
        let run = rest.iter().take_while(|c| cannot_fail(c, schema)).count();
        terms.push(if run > 0 {
            let (run, remaining) = rest.split_at(run);
            rest = remaining;
            spark_in_list(Arc::clone(value), run.to_vec(), false, schema)?
        } else {
            let candidate = &rest[0];
            rest = &rest[1..];
            spark_comparison(
                Arc::clone(value),
                Operator::Eq,
                Arc::clone(candidate),
                schema,
                FloatOperands::Normalize,
            )?
        });
    }
    let mut chain = balanced_or(&terms, schema)?;
    if nullable {
        let value_is_set: Arc<dyn PhysicalExpr> = Arc::new(IsNotNullExpr::new(Arc::clone(value)));
        chain = Arc::new(CaseWhenExpr::try_new(vec![(value_is_set, chain)], None)?);
    }
    Ok(Some(if negated {
        Arc::new(NotExpr::new(chain))
    } else {
        chain
    }))
}

/// `terms` joined by `OR` in a balanced tree, so that a long list is no deeper than its logarithm.
/// Each term is still evaluated only for the rows that the ones before it have not matched, since
/// `OR` is associative.
fn balanced_or(terms: &[Arc<dyn PhysicalExpr>], schema: &Schema) -> Result<Arc<dyn PhysicalExpr>> {
    match terms {
        [term] => Ok(Arc::clone(term)),
        _ => {
            let (left, right) = terms.split_at(terms.len() / 2);
            LazyLogical::wrap(
                balanced_or(left, schema)?,
                Operator::Or,
                balanced_or(right, schema)?,
                schema,
            )
        }
    }
}

/// Whether `expr` returns the same for a row whichever rows it has been evaluated for. That holds
/// for the expressions that Comet plans from deterministic ones, and is not assumed of any other.
fn is_deterministic(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let node_is_deterministic = expr.is::<Column>()
        || expr.is::<LambdaVariable>()
        || expr.is::<Literal>()
        || expr.is::<Cast>()
        || expr.is::<BinaryExpr>()
        || expr.is::<SparkComparison>()
        || expr.is::<CheckedBinaryExpr>()
        || expr.is::<WideDecimalBinaryExpr>()
        || expr.is::<NormalizeNaNAndZero>()
        || expr.is::<NotExpr>()
        || expr.is::<IsNullExpr>()
        || expr.is::<IsNotNullExpr>()
        || expr.is::<CaseWhenExpr>()
        || expr.is::<IfExpr>()
        // A field of a struct is deterministic, the same as `infallible` in `case_when.rs`
        || expr.is::<GetStructField>()
        || expr
            .downcast_ref::<ScalarFunctionExpr>()
            .is_some_and(|f| f.fun().signature().volatility == Volatility::Immutable);
    node_is_deterministic && expr.children().into_iter().all(is_deterministic)
}

/// Whether `expr` is cheap enough for [`lazy_in_list`] to evaluate once per term rather than
/// once: what [`is_infallible`] accepts, or a column, a struct field, a literal, a widening cast,
/// or arithmetic over them, however it can fail.
///
/// [`is_deterministic`] alone would also admit a `Cast` that parses a string and any immutable
/// scalar function, either of which can cost much more than reading or computing from a column,
/// and the chain would pay that cost once per term instead of the once the eager `InListExpr` it
/// replaces pays.
fn is_cheap(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    if is_infallible(expr, schema) {
        return true;
    }
    let node_is_cheap = expr.is::<Column>()
        || expr.is::<LambdaVariable>()
        || expr.is::<Literal>()
        || expr.is::<GetStructField>()
        || expr.is::<BinaryExpr>()
        || expr.is::<CheckedBinaryExpr>()
        || expr.is::<WideDecimalBinaryExpr>()
        || expr
            .downcast_ref::<Cast>()
            .is_some_and(|cast| cast.is_infallible(schema))
        || expr
            .downcast_ref::<NormalizeNaNAndZero>()
            .is_some_and(|normalize| normalize.is_infallible())
        // The planner builds checked integer arithmetic and float division as these functions
        || expr.downcast_ref::<ScalarFunctionExpr>().is_some_and(|f| {
            matches!(
                f.fun().name(),
                "checked_add" | "checked_sub" | "checked_mul" | "checked_div"
            )
        });
    node_is_cheap
        && expr
            .children()
            .into_iter()
            .all(|child| is_cheap(child, schema))
}

impl Hash for LazyLogical {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.left.hash(state);
        self.op.hash(state);
        self.right.hash(state);
    }
}

impl PartialEq for LazyLogical {
    fn eq(&self, other: &Self) -> bool {
        self.left.eq(&other.left) && self.op == other.op && self.right.eq(&other.right)
    }
}

impl Eq for LazyLogical {}

impl Display for LazyLogical {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {} {}", self.left, self.op, self.right)
    }
}

impl PhysicalExpr for LazyLogical {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        Ok(self.left.nullable(input_schema)? || self.right.nullable(input_schema)?)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let num_rows = batch.num_rows();
        let left = self.left.evaluate(batch)?.into_array(num_rows)?;
        let left = as_boolean_array(&left)?;
        // The rows that the left operand has not decided: not false for AND, not true for OR
        let pending = match (self.op, left.nulls()) {
            (Operator::And, None) => left.values().clone(),
            (Operator::And, Some(nulls)) => left.values() | &!nulls.inner(),
            (_, None) => !left.values(),
            (_, Some(nulls)) => !&(left.values() & nulls.inner()),
        };
        let pending_rows = pending.count_set_bits();
        if pending_rows == 0 {
            // No row needs the right operand, and the left one is the result on every row
            return Ok(ColumnarValue::Array(Arc::new(left.clone())));
        }
        let mut right = None;
        if pending_rows * 2 > num_rows && self.speculate.load(Ordering::Relaxed) {
            // Whatever the right operand returns for a row that the left one decides is ignored
            // below, so it only matters if it fails there
            right = evaluate_projected(&self.projection, &self.projected, batch, None).ok();
            if right.is_none() {
                self.speculate.store(false, Ordering::Relaxed);
            }
        }
        let right = match right {
            Some(right) => right,
            None => {
                let pending = BooleanArray::new(pending, None);
                evaluate_projected(&self.projection, &self.projected, batch, Some(&pending))?
            }
        }
        .into_array(num_rows)?;
        let right = as_boolean_array(&right)?;
        // The right operand is NULL on the rows it was skipped for, which the left one decides
        let result: BooleanArray = match self.op {
            Operator::And => and_kleene(left, right)?,
            _ => or_kleene(left, right)?,
        };
        Ok(ColumnarValue::Array(Arc::new(result)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let [left, right] = <[_; 2]>::try_from(children).map_err(|children| {
            internal_datafusion_err!("LazyLogical expects 2 children, got {}", children.len())
        })?;
        Ok(Arc::new(Self::try_new(left, self.op, right)?))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "(")?;
        self.left.fmt_sql(f)?;
        write!(f, " {} ", self.op)?;
        self.right.fmt_sql(f)?;
        write!(f, ")")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{create_comet_physical_fun_with_eval_mode, Cast, EvalMode, SparkCastOptions};
    use arrow::array::{ArrayRef, Float64Array, Int32Array, ListArray, StringArray, StructArray};
    use arrow::datatypes::{Field, Float64Type};
    use datafusion::common::ScalarValue;
    use datafusion::functions_nested::make_array::make_array_udf;
    use datafusion::physical_expr::expressions::{col, lit, Literal};
    use datafusion::prelude::SessionContext;

    fn batch(v: Vec<Option<i32>>, s: Vec<&str>) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int32, true),
            Field::new("s", DataType::Utf8, false),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(v)),
                Arc::new(StringArray::from(s)),
            ],
        )
        .unwrap()
    }

    /// An ANSI cast, which fails on a string that is not a number
    fn ansi_cast(child: Arc<dyn PhysicalExpr>, to: DataType) -> Arc<dyn PhysicalExpr> {
        Arc::new(Cast::new(
            child,
            to,
            SparkCastOptions::new_without_timezone(EvalMode::Ansi),
            None,
            None,
        ))
    }

    /// ANSI arithmetic as the planner builds it, such as `checked_add` for `+` on integers
    fn ansi_arithmetic(
        name: &str,
        left: Arc<dyn PhysicalExpr>,
        right: Arc<dyn PhysicalExpr>,
        data_type: DataType,
    ) -> Arc<dyn PhysicalExpr> {
        let fun = create_comet_physical_fun_with_eval_mode(
            name,
            data_type.clone(),
            &SessionContext::new().state(),
            None,
            EvalMode::Ansi,
        )
        .unwrap();
        Arc::new(ScalarFunctionExpr::new(
            name,
            fun,
            vec![left, right],
            Arc::new(Field::new(name, data_type, true)),
            Arc::default(),
        ))
    }

    /// `CAST(s AS INT) > 1` under ANSI
    fn parsed_gt_one(schema: &Schema) -> Arc<dyn PhysicalExpr> {
        let cast = ansi_cast(col("s", schema).unwrap(), DataType::Int32);
        Arc::new(BinaryExpr::new(cast, Operator::Gt, lit(1)))
    }

    fn v_cmp(schema: &Schema, op: Operator, value: i32) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(col("v", schema).unwrap(), op, lit(value)))
    }

    /// `v <guard> value`, then `op`, then `CAST(s AS INT) > 1`
    fn guarded(
        schema: &Schema,
        guard: Operator,
        value: i32,
        op: Operator,
    ) -> Arc<dyn PhysicalExpr> {
        let lazy = LazyLogical::wrap(
            v_cmp(schema, guard, value),
            op,
            parsed_gt_one(schema),
            schema,
        );
        lazy.unwrap()
    }

    fn evaluate(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Result<Vec<Option<bool>>> {
        let array: ArrayRef = expr.evaluate(batch)?.into_array(batch.num_rows())?;
        Ok(as_boolean_array(&array)?.iter().collect())
    }

    #[test]
    fn skips_rows_the_left_operand_decides() -> Result<()> {
        let batch = batch(vec![Some(0), Some(1), Some(0)], vec!["bad", "5", "worse"]);
        let schema = batch.schema();
        let and = guarded(&schema, Operator::NotEq, 0, Operator::And);
        assert!(and.is::<LazyLogical>());
        assert_eq!(
            evaluate(&and, &batch)?,
            vec![Some(false), Some(true), Some(false)]
        );
        let or = guarded(&schema, Operator::Eq, 0, Operator::Or);
        assert_eq!(
            evaluate(&or, &batch)?,
            vec![Some(true), Some(true), Some(true)]
        );
        Ok(())
    }

    #[test]
    fn null_left_operand_evaluates_the_right_one() -> Result<()> {
        let failing = batch(vec![None], vec!["bad"]);
        let batch = batch(vec![None, Some(0), None], vec!["5", "bad", "0"]);
        let schema = batch.schema();
        let and = guarded(&schema, Operator::NotEq, 0, Operator::And);
        // NULL AND true is NULL, false AND (not evaluated) is false, NULL AND false is false
        assert_eq!(
            evaluate(&and, &batch)?,
            vec![None, Some(false), Some(false)]
        );
        // A row with a NULL left operand is evaluated, so its right operand can fail
        assert!(evaluate(&and, &failing).is_err());
        Ok(())
    }

    #[test]
    fn evaluates_every_row_when_none_is_decided() -> Result<()> {
        let batch = batch(vec![Some(1), Some(2)], vec!["5", "0"]);
        let schema = batch.schema();
        let and = guarded(&schema, Operator::NotEq, 0, Operator::And);
        assert_eq!(evaluate(&and, &batch)?, vec![Some(true), Some(false)]);
        // An empty batch evaluates nothing
        assert!(evaluate(&and, &batch.slice(0, 0))?.is_empty());
        Ok(())
    }

    #[test]
    fn infallible_right_operand_stays_a_binary_expr() -> Result<()> {
        let batch = batch(vec![Some(1)], vec!["5"]);
        let schema = batch.schema();
        let expr = LazyLogical::wrap(
            v_cmp(&schema, Operator::NotEq, 0),
            Operator::And,
            v_cmp(&schema, Operator::Lt, 5),
            &schema,
        )?;
        assert!(expr.is::<BinaryExpr>());
        Ok(())
    }

    #[test]
    fn scalar_left_operand() -> Result<()> {
        let batch = batch(vec![Some(1), None], vec!["bad", "worse"]);
        let schema = batch.schema();
        let lazy = LazyLogical::wrap(
            Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
            Operator::And,
            parsed_gt_one(&schema),
            &schema,
        )?;
        assert_eq!(evaluate(&lazy, &batch)?, vec![Some(false); 2]);
        Ok(())
    }

    #[test]
    fn right_operand_that_reads_no_column() -> Result<()> {
        // CAST('bad' AS INT) > 1 fails for any row it is evaluated for
        let batch = batch(vec![Some(0), Some(1)], vec!["a", "b"]);
        let schema = batch.schema();
        let failing: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            ansi_cast(lit("bad"), DataType::Int32),
            Operator::Gt,
            lit(1),
        ));
        let or = |value| {
            LazyLogical::wrap(
                v_cmp(&schema, Operator::Eq, value),
                Operator::Or,
                Arc::clone(&failing),
                &schema,
            )
        };
        // Row 0 is decided by `v = 0`, and row 1 is not
        assert!(evaluate(&or(0)?, &batch).is_err());
        // Every row is decided
        let decided = LazyLogical::wrap(
            v_cmp(&schema, Operator::Lt, 5),
            Operator::Or,
            Arc::clone(&failing),
            &schema,
        )?;
        assert_eq!(evaluate(&decided, &batch)?, vec![Some(true); 2]);
        Ok(())
    }

    #[test]
    fn in_list_evaluates_a_candidate_for_unmatched_rows() -> Result<()> {
        // v IN (0, CAST(s AS INT)): the second candidate is skipped where v = 0, and also where
        // v is NULL, so CAST(s AS INT) never runs on a 'bad' string on either of those rows
        let batch = batch(
            vec![Some(0), Some(5), None, Some(7)],
            vec!["bad", "5", "bad", "8"],
        );
        let schema = batch.schema();
        let candidates = vec![lit(0), ansi_cast(col("s", &schema)?, DataType::Int32)];
        let value = col("v", &schema)?;
        let expr = crate::spark_in_list(Arc::clone(&value), candidates.clone(), false, &schema)?;
        assert_eq!(
            evaluate(&expr, &batch)?,
            vec![Some(true), Some(true), None, Some(false)]
        );
        let expr = crate::spark_in_list(value, candidates, true, &schema)?;
        assert_eq!(
            evaluate(&expr, &batch)?,
            vec![Some(false), Some(false), None, Some(true)]
        );
        Ok(())
    }

    #[test]
    fn in_list_skips_every_candidate_for_a_null_value_even_the_first() -> Result<()> {
        // v IN (CAST(s AS INT), 1): the only candidate that can fail is the first one, so
        // `skip(1)` used to see no candidate left to protect and fall back to the eager list,
        // which cast a 'bad' string on the row Spark never evaluates it for because v is NULL
        let batch = batch(vec![Some(0), None, Some(2)], vec!["0", "bad", "2"]);
        let schema = batch.schema();
        let value = col("v", &schema)?;
        let candidates = vec![ansi_cast(col("s", &schema)?, DataType::Int32), lit(1)];
        let expr = crate::spark_in_list(Arc::clone(&value), candidates.clone(), false, &schema)?;
        assert_eq!(evaluate(&expr, &batch)?, vec![Some(true), None, Some(true)]);
        let expr = crate::spark_in_list(value, candidates, true, &schema)?;
        assert_eq!(
            evaluate(&expr, &batch)?,
            vec![Some(false), None, Some(false)]
        );
        Ok(())
    }

    #[test]
    fn in_list_of_a_struct_field_value() -> Result<()> {
        // s.x IN (0, CAST(t AS INT)): row 0 matches the first candidate, so a correct lazy chain
        // never evaluates CAST(t) there, even though `t` holds a string CAST cannot parse.
        // `is_deterministic` used to reject a `GetStructField` value, which fell back to the
        // eager list and evaluated CAST(t) for every row instead.
        let x = Int32Array::from(vec![0, 5]);
        let s = StructArray::from(vec![(
            Arc::new(Field::new("x", DataType::Int32, false)),
            Arc::new(x) as ArrayRef,
        )]);
        let t = StringArray::from(vec!["bad", "5"]);
        let schema = Schema::new(vec![
            Field::new("s", s.data_type().clone(), false),
            Field::new("t", DataType::Utf8, false),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(s), Arc::new(t)])?;
        let schema = batch.schema();
        let value: Arc<dyn PhysicalExpr> = Arc::new(GetStructField::new(col("s", &schema)?, 0));
        let candidates = vec![lit(0), ansi_cast(col("t", &schema)?, DataType::Int32)];
        let expr = crate::spark_in_list(value, candidates, false, &schema)?;
        assert_eq!(evaluate(&expr, &batch)?, vec![Some(true), Some(true)]);
        Ok(())
    }

    #[test]
    fn in_list_of_a_cast_value_falls_back_to_the_eager_list() -> Result<()> {
        // CAST(s AS INT) IN (0, 1): the value is a Cast that parses a string, which is
        // deterministic but not cheap (see `is_cheap_accepts_...`), so lazy_in_list declines it
        // rather than evaluating the cast once per term, and the eager InListExpr runs it once
        // instead, exactly as it did before this PR's `is_deterministic` gate existed
        let batch = batch(vec![Some(0), Some(1)], vec!["0", "1"]);
        let schema = batch.schema();
        let value: Arc<dyn PhysicalExpr> = ansi_cast(col("s", &schema)?, DataType::Int32);
        let candidates = vec![lit(0), lit(1)];
        let expr = crate::spark_in_list(value, candidates, false, &schema)?;
        assert!(expr.is::<datafusion::physical_expr::expressions::InListExpr>());
        assert_eq!(evaluate(&expr, &batch)?, vec![Some(true), Some(true)]);
        Ok(())
    }

    #[test]
    fn is_cheap_accepts_columns_struct_fields_and_arithmetic_but_not_parsing_or_functions(
    ) -> Result<()> {
        let schema = Schema::new(vec![
            Field::new("v", DataType::Int32, true),
            Field::new("s", DataType::Utf8, false),
        ]);
        let v = col("v", &schema)?;
        // A column, a struct field, a widening cast, and checked arithmetic over them are cheap
        assert!(is_cheap(&v, &schema));
        assert!(is_cheap(
            &(Arc::new(GetStructField::new(Arc::clone(&v), 0)) as _),
            &schema
        ));
        assert!(is_cheap(
            &ansi_cast(Arc::clone(&v), DataType::Float64),
            &schema
        ));
        let plus_one = ansi_arithmetic("checked_add", Arc::clone(&v), lit(1), DataType::Int32);
        assert!(is_cheap(&plus_one, &schema));
        assert!(is_cheap(
            &ansi_cast(Arc::clone(&plus_one), DataType::Float64),
            &schema
        ));
        assert!(is_cheap(
            &(Arc::new(CheckedBinaryExpr::new(plus_one, None)) as _),
            &schema
        ));
        // So is anything that cannot fail, such as a null check
        assert!(is_cheap(
            &(Arc::new(IsNullExpr::new(Arc::clone(&v))) as _),
            &schema
        ));
        // A Cast that parses a string is deterministic, but not cheap, and neither is a function
        let parsed = ansi_cast(col("s", &schema)?, DataType::Int32);
        assert!(is_deterministic(&parsed));
        assert!(!is_cheap(&parsed, &schema));
        let array: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            make_array_udf(),
            vec![v],
            &schema,
            Arc::default(),
        )?);
        assert!(!is_cheap(&array, &schema));
        Ok(())
    }

    #[test]
    fn in_list_of_floats_matches_nan() -> Result<()> {
        let d = Float64Array::from(vec![Some(f64::NAN), Some(1.5), Some(0.0), None]);
        let s = StringArray::from(vec!["bad", "bad", "2.5", "1"]);
        let schema = Schema::new(vec![
            Field::new("d", DataType::Float64, true),
            Field::new("s", DataType::Utf8, false),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(d), Arc::new(s)])?;
        let schema = batch.schema();
        let candidates: Vec<Arc<dyn PhysicalExpr>> = vec![
            lit(f64::NAN),
            lit(1.5f64),
            ansi_cast(col("s", &schema)?, DataType::Float64),
        ];
        // The rows with 'bad' match an earlier candidate, so the cast is never evaluated for them
        let expr = crate::spark_in_list(col("d", &schema)?, candidates, false, &schema)?;
        assert_eq!(
            evaluate(&expr, &batch)?,
            vec![Some(true), Some(true), Some(false), None]
        );
        Ok(())
    }

    #[test]
    fn in_list_of_a_nested_float_value() -> Result<()> {
        // a IN (b, array(CAST(s AS DOUBLE))): the cast is skipped where a = b and where a is NULL
        let list = |rows: Vec<Option<Vec<Option<f64>>>>| -> ArrayRef {
            Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>(rows))
        };
        let a = list(vec![Some(vec![Some(0.0)]), Some(vec![Some(1.0)]), None]);
        let b = list(vec![
            Some(vec![Some(-0.0)]),
            Some(vec![Some(2.0)]),
            Some(vec![]),
        ]);
        let s: ArrayRef = Arc::new(StringArray::from(vec!["bad", "1", "bad"]));
        let schema = Schema::new(vec![
            Field::new("a", a.data_type().clone(), true),
            Field::new("b", b.data_type().clone(), true),
            Field::new("s", DataType::Utf8, false),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![a, b, s])?;
        let schema = batch.schema();
        let parsed: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            make_array_udf(),
            vec![ansi_cast(col("s", &schema)?, DataType::Float64)],
            &schema,
            Arc::default(),
        )?);
        let candidates = vec![col("b", &schema)?, parsed];
        let value = col("a", &schema)?;
        let expr = crate::spark_in_list(Arc::clone(&value), candidates.clone(), false, &schema)?;
        assert_eq!(evaluate(&expr, &batch)?, vec![Some(true), Some(true), None]);
        let expr = crate::spark_in_list(value, candidates, true, &schema)?;
        assert_eq!(
            evaluate(&expr, &batch)?,
            vec![Some(false), Some(false), None]
        );
        Ok(())
    }

    #[test]
    fn speculative_evaluation_falls_back_to_selected_rows() -> Result<()> {
        // Most rows are pending, so the right operand is tried over the whole batch first, and
        // fails on the row that the left operand decides
        let failing = batch(vec![Some(1); 4], vec!["5", "5", "bad", "5"]);
        let mut values = vec![Some(1); 9];
        values.push(Some(0));
        let mut strings = vec!["5"; 9];
        strings.push("bad");
        let batch = batch(values, strings);
        let schema = batch.schema();
        let and = guarded(&schema, Operator::NotEq, 0, Operator::And);
        let mut expected = vec![Some(true); 9];
        expected.push(Some(false));
        assert_eq!(evaluate(&and, &batch)?, expected);
        // Later batches select rows from the start
        assert_eq!(evaluate(&and, &batch)?, expected);
        // A row that is pending still fails
        assert!(evaluate(&and, &failing).is_err());
        Ok(())
    }

    #[test]
    fn in_list_matches_runs_of_candidates_at_once() -> Result<()> {
        // v IN (0, 1, CAST(s AS INT), 5, 6)
        let batch = batch(
            vec![Some(0), Some(1), Some(2), Some(5), Some(9), None],
            vec!["bad", "bad", "2", "8", "8", "1"],
        );
        let schema = batch.schema();
        let candidates = vec![
            lit(0),
            lit(1),
            ansi_cast(col("s", &schema)?, DataType::Int32),
            lit(5),
            lit(6),
        ];
        let expr = crate::spark_in_list(col("v", &schema)?, candidates, false, &schema)?;
        assert_eq!(
            evaluate(&expr, &batch)?,
            vec![
                Some(true),
                Some(true),
                Some(true),
                Some(true),
                Some(false),
                None
            ]
        );
        Ok(())
    }

    #[test]
    fn long_in_list_does_not_deepen_the_stack() {
        // 4096 candidates that can fail, on a stack too small for a call per candidate
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| -> Result<()> {
                let batch = batch(vec![Some(7), Some(9)], vec!["1", "2"]);
                let schema = batch.schema();
                let candidates = (0..4096)
                    .map(|_| ansi_cast(col("s", &schema).unwrap(), DataType::Int32))
                    .collect::<Vec<_>>();
                let expr = crate::spark_in_list(col("v", &schema)?, candidates, false, &schema)?;
                assert_eq!(evaluate(&expr, &batch)?, vec![Some(false); 2]);
                Ok(())
            })
            .unwrap();
        handle.join().unwrap().unwrap();
    }
}
