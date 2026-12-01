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

//! Fused wide-decimal binary expression for Decimal128 add/sub/mul that may overflow.
//!
//! Instead of building a 4-node expression tree (Cast→BinaryExpr→Cast→Cast), this performs
//! exact intermediate arithmetic in a single expression, producing only one output array.

use crate::error::unwrap_arrow_external_error;
use crate::math_funcs::utils::get_precision_scale;
use crate::{EvalMode, SparkError};
use arrow::array::{Array, ArrayRef, AsArray, Decimal128Array};
use arrow::datatypes::{format_decimal_str, i256, DataType, Decimal128Type, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use num::{BigInt, Integer, Signed, ToPrimitive};
use std::cell::Cell;
use std::fmt::{Display, Formatter};
use std::hash::Hash;
use std::sync::Arc;

/// The arithmetic operation to perform.
#[derive(Debug, Hash, PartialEq, Eq, Clone, Copy)]
pub enum WideDecimalOp {
    Add,
    Subtract,
    Multiply,
}

impl Display for WideDecimalOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            WideDecimalOp::Add => write!(f, "+"),
            WideDecimalOp::Subtract => write!(f, "-"),
            WideDecimalOp::Multiply => write!(f, "*"),
        }
    }
}

/// A fused expression that evaluates Decimal128 add/sub/mul using exact intermediate arithmetic,
/// applies scale adjustment with HALF_UP rounding, checks precision bounds, and outputs
/// a single Decimal128 array.
#[derive(Debug, Eq)]
pub struct WideDecimalBinaryExpr {
    left: Arc<dyn PhysicalExpr>,
    right: Arc<dyn PhysicalExpr>,
    op: WideDecimalOp,
    output_precision: u8,
    output_scale: i8,
    eval_mode: EvalMode,
}

impl Hash for WideDecimalBinaryExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.left.hash(state);
        self.right.hash(state);
        self.op.hash(state);
        self.output_precision.hash(state);
        self.output_scale.hash(state);
        self.eval_mode.hash(state);
    }
}

impl PartialEq for WideDecimalBinaryExpr {
    fn eq(&self, other: &Self) -> bool {
        self.left.eq(&other.left)
            && self.right.eq(&other.right)
            && self.op == other.op
            && self.output_precision == other.output_precision
            && self.output_scale == other.output_scale
            && self.eval_mode == other.eval_mode
    }
}

impl WideDecimalBinaryExpr {
    pub fn new(
        left: Arc<dyn PhysicalExpr>,
        right: Arc<dyn PhysicalExpr>,
        op: WideDecimalOp,
        output_precision: u8,
        output_scale: i8,
        eval_mode: EvalMode,
    ) -> Self {
        Self {
            left,
            right,
            op,
            output_precision,
            output_scale,
            eval_mode,
        }
    }
}

impl Display for WideDecimalBinaryExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "WideDecimalBinaryExpr [{} {} {}, output: Decimal128({}, {})]",
            self.left, self.op, self.right, self.output_precision, self.output_scale
        )
    }
}

/// Compute `value / divisor` with HALF_UP rounding.
#[inline]
fn div_round_half_up(value: i256, divisor: i256) -> i256 {
    let quot = value / divisor;
    // `quot` truncates toward zero, so `|quot * divisor| <= |value|` and neither step overflows.
    let rem = value.wrapping_sub(quot.wrapping_mul(divisor));
    // HALF_UP: if |remainder| * 2 >= |divisor|, round away from zero
    let abs_rem_x2 = if rem < i256::ZERO {
        rem.wrapping_neg()
    } else {
        rem
    }
    .wrapping_mul(i256::from_i128(2));
    let abs_divisor = if divisor < i256::ZERO {
        divisor.wrapping_neg()
    } else {
        divisor
    };
    if abs_rem_x2 >= abs_divisor {
        if (value < i256::ZERO) != (divisor < i256::ZERO) {
            quot.wrapping_sub(i256::ONE)
        } else {
            quot.wrapping_add(i256::ONE)
        }
    } else {
        quot
    }
}

/// i256 constant for 10.
const I256_TEN: i256 = i256::from_i128(10);

/// Compute 10^exp as i256. Panics if exp > 76 (max representable power of 10 in i256).
#[inline]
fn i256_pow10(exp: u32) -> i256 {
    assert!(exp <= 76, "i256_pow10: exponent {exp} exceeds maximum 76");
    let mut result = i256::ONE;
    for _ in 0..exp {
        result = result.wrapping_mul(I256_TEN);
    }
    result
}

/// Maximum i128 value for a given decimal precision (1-indexed).
/// precision p allows values in [-10^p + 1, 10^p - 1].
#[inline]
fn max_for_precision(precision: u8) -> i256 {
    i256_pow10(precision as u32).wrapping_sub(i256::ONE)
}

// Two aligned coefficients with at most 76 digits each sum to less than 2 * 10^76,
// which fits in signed i256. A valid Decimal128 result type alone does not bound
// the intermediate. Include any output scale-up and the power needed to round down.
fn add_sub_needs_bigint((p1, s1): (u8, i8), (p2, s2): (u8, i8), out: i8) -> bool {
    let scale = i16::from(s1.max(s2));
    let widest = scale.max(i16::from(out));
    i16::from(p1) + widest - i16::from(s1) > 76
        || i16::from(p2) + widest - i16::from(s2) > 76
        || scale - i16::from(out) > 76
}

// Only extreme scale gaps need heap-backed arithmetic. Compute all powers once per batch.
fn add_sub_bigint(
    left: &Decimal128Array,
    right: &Decimal128Array,
    op: WideDecimalOp,
    precision: u8,
    scale: i8,
    mode: EvalMode,
    overflowed: &Cell<bool>,
) -> Result<Decimal128Array, ArrowError> {
    let (_, ls) = get_precision_scale(left.data_type());
    let (_, rs) = get_precision_scale(right.data_type());
    let aligned = ls.max(rs);
    let shift = i16::from(aligned) - i16::from(scale);
    let ten = BigInt::from(10);
    let left_factor = ten.pow((i16::from(aligned) - i16::from(ls)) as u32);
    let right_factor = ten.pow((i16::from(aligned) - i16::from(rs)) as u32);
    let factor = ten.pow(u32::from(shift.unsigned_abs()));
    let bound = 10_i128.pow(u32::from(precision)) - 1;
    arrow::compute::kernels::arity::try_binary(left, right, |l, r| {
        let left = BigInt::from(l) * &left_factor;
        let right = BigInt::from(r) * &right_factor;
        let raw = if op == WideDecimalOp::Add {
            left + right
        } else {
            left - right
        };
        let value = if shift > 0 {
            let (mut quotient, remainder) = raw.div_rem(&factor);
            if remainder.abs() * 2 >= factor {
                quotient += if raw.is_negative() { -1 } else { 1 };
            }
            quotient.to_i128()
        } else if shift < 0 {
            (&raw * &factor).to_i128()
        } else {
            raw.to_i128()
        };
        if let Some(v) = value.filter(|v| (-bound..=bound).contains(v)) {
            return Ok(v);
        }
        if mode != EvalMode::Ansi {
            overflowed.set(true);
            return Ok(i128::MAX);
        }
        let text = raw.to_string();
        let digits = text.trim_start_matches('-').len();
        Err(ArrowError::ExternalError(Box::new(
            SparkError::NumericValueOutOfRange {
                value: format_decimal_str(&text, digits, aligned),
                precision,
                scale,
            },
        )))
    })
}

impl PhysicalExpr for WideDecimalBinaryExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Decimal128(
            self.output_precision,
            self.output_scale,
        ))
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(true)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let left_val = self.left.evaluate(batch)?;
        let right_val = self.right.evaluate(batch)?;

        // Track scalar-ness so we can return a Scalar when both inputs are scalars.
        // Without this, a (Scalar op Scalar) result would be returned as a length-1
        // Array, and downstream comparisons against full batches would incorrectly
        // see two Array operands with mismatched lengths instead of (Array, Scalar),
        // crashing arrow-ord's compare_op with "Cannot compare arrays of different
        // lengths". This pattern appears, for example, in TPC-DS q23's BHJ filter
        // `0.95 * scalar_subquery > ssales`.
        let both_scalar = matches!(
            (&left_val, &right_val),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
        );
        let (left_arr, right_arr): (ArrayRef, ArrayRef) = match (&left_val, &right_val) {
            (ColumnarValue::Array(l), ColumnarValue::Array(r)) => (Arc::clone(l), Arc::clone(r)),
            (ColumnarValue::Scalar(l), ColumnarValue::Array(r)) => {
                (l.to_array_of_size(r.len())?, Arc::clone(r))
            }
            (ColumnarValue::Array(l), ColumnarValue::Scalar(r)) => {
                (Arc::clone(l), r.to_array_of_size(l.len())?)
            }
            (ColumnarValue::Scalar(l), ColumnarValue::Scalar(r)) => (l.to_array()?, r.to_array()?),
        };

        let left = left_arr.as_primitive::<Decimal128Type>();
        let right = right_arr.as_primitive::<Decimal128Type>();
        let (p1, s1) = get_precision_scale(left.data_type());
        let (p2, s2) = get_precision_scale(right.data_type());

        let p_out = self.output_precision;
        let s_out = self.output_scale;
        let op = self.op;
        let eval_mode = self.eval_mode;

        let bound = max_for_precision(p_out);
        let neg_bound = i256::ZERO.wrapping_sub(bound);
        // Records overflow during evaluation so no-overflow batches can skip the
        // null-masking pass below. The `Cell` write is an observable side effect
        // inside the kernel closure and costs 3-5% on overflow-bearing batches even
        // when only a single row overflows, so the cost comes from inhibited
        // optimization of the closure rather than the number of stores. #5309
        // tracks removing the sentinel and `Cell` by writing null bits directly.
        let overflowed = Cell::new(false);

        let result: std::result::Result<Decimal128Array, ArrowError> = match op {
            WideDecimalOp::Add | WideDecimalOp::Subtract
                if add_sub_needs_bigint((p1, s1), (p2, s2), s_out) =>
            {
                add_sub_bigint(left, right, op, p_out, s_out, eval_mode, &overflowed)
            }
            WideDecimalOp::Add | WideDecimalOp::Subtract => {
                let max_scale = std::cmp::max(s1, s2);
                let l_scale_up = i256_pow10((i16::from(max_scale) - i16::from(s1)) as u32);
                let r_scale_up = i256_pow10((i16::from(max_scale) - i16::from(s2)) as u32);
                // After add/sub at max_scale, we may need to rescale to s_out
                let scale_diff = max_scale as i16 - s_out as i16;
                let (need_scale_down, need_scale_up) = (scale_diff > 0, scale_diff < 0);
                let rescale_divisor = if need_scale_down {
                    i256_pow10(scale_diff as u32)
                } else {
                    i256::ONE
                };
                let scale_up_factor = if need_scale_up {
                    i256_pow10((-scale_diff) as u32)
                } else {
                    i256::ONE
                };

                arrow::compute::kernels::arity::try_binary(left, right, |l, r| {
                    let l256 = i256::from_i128(l).wrapping_mul(l_scale_up);
                    let r256 = i256::from_i128(r).wrapping_mul(r_scale_up);
                    let raw = match op {
                        WideDecimalOp::Add => l256.wrapping_add(r256),
                        WideDecimalOp::Subtract => l256.wrapping_sub(r256),
                        _ => unreachable!(),
                    };
                    let result = if need_scale_down {
                        div_round_half_up(raw, rescale_divisor)
                    } else if need_scale_up {
                        raw.wrapping_mul(scale_up_factor)
                    } else {
                        raw
                    };
                    check_overflow_and_convert(
                        result,
                        bound,
                        neg_bound,
                        p_out,
                        s_out,
                        raw,
                        max_scale,
                        op,
                        eval_mode,
                        &overflowed,
                    )
                })
            }
            WideDecimalOp::Multiply => {
                let natural_scale = s1 + s2;
                let scale_diff = natural_scale as i16 - s_out as i16;
                let (need_scale_down, need_scale_up) = (scale_diff > 0, scale_diff < 0);
                let rescale_divisor = if need_scale_down {
                    i256_pow10(scale_diff as u32)
                } else {
                    i256::ONE
                };
                let scale_up_factor = if need_scale_up {
                    i256_pow10((-scale_diff) as u32)
                } else {
                    i256::ONE
                };

                arrow::compute::kernels::arity::try_binary(left, right, |l, r| {
                    let raw = i256::from_i128(l).wrapping_mul(i256::from_i128(r));
                    let result = if need_scale_down {
                        div_round_half_up(raw, rescale_divisor)
                    } else if need_scale_up {
                        raw.wrapping_mul(scale_up_factor)
                    } else {
                        raw
                    };
                    check_overflow_and_convert(
                        result,
                        bound,
                        neg_bound,
                        p_out,
                        s_out,
                        raw,
                        natural_scale,
                        op,
                        eval_mode,
                        &overflowed,
                    )
                })
            }
        };
        let result = result.map_err(unwrap_arrow_external_error)?;

        let result = if overflowed.get() {
            // Every non-sentinel value is already within ±(10^p_out - 1), so the extra
            // null-masking pass can only null sentinels. Checking the overflow flag lets
            // the common no-overflow case skip this pass and its allocation entirely.
            // ANSI mode errors before setting the flag, so it also skips this pass.
            result.null_if_overflow_precision(p_out)
        } else {
            result
        };
        let result = result.with_data_type(DataType::Decimal128(p_out, s_out));
        if both_scalar {
            // Convert the length-1 result back into a Scalar so downstream
            // expressions (binary ops, comparisons) can take the scalar fast-path
            // and propagate the scalar tag (Datum::is_scalar) through arrow-rs
            // kernels.
            let scalar = datafusion::common::ScalarValue::try_from_array(&result, 0)?;
            Ok(ColumnarValue::Scalar(scalar))
        } else {
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.left, &self.right]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if children.len() != 2 {
            return Err(datafusion::common::DataFusionError::Internal(format!(
                "WideDecimalBinaryExpr expects 2 children, got {}",
                children.len()
            )));
        }
        Ok(Arc::new(WideDecimalBinaryExpr::new(
            Arc::clone(&children[0]),
            Arc::clone(&children[1]),
            self.op,
            self.output_precision,
            self.output_scale,
            self.eval_mode,
        )))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

/// Check if the rescaled i256 result fits in the output precision. In Ansi mode, return an
/// error on overflow. In Legacy/Try mode, record the overflow and return i128::MAX as a sentinel
/// value that will be nullified by `null_if_overflow_precision`.
///
/// ANSI overflow messages format `report_value` at `report_scale` (Spark's pre-toPrecision
/// intermediate), not the rescaled result. Multiplication also applies Spark's
/// MathContext(39, DOWN).
#[inline]
#[allow(clippy::too_many_arguments)]
fn check_overflow_and_convert(
    result: i256,
    bound: i256,
    neg_bound: i256,
    precision: u8,
    scale: i8,
    report_value: i256,
    report_scale: i8,
    op: WideDecimalOp,
    eval_mode: EvalMode,
    overflowed: &Cell<bool>,
) -> Result<i128, ArrowError> {
    if result > bound || result < neg_bound {
        if eval_mode == EvalMode::Ansi {
            let value = match op {
                WideDecimalOp::Multiply => {
                    spark_multiply_overflow_value(&report_value.to_string(), report_scale)?
                }
                WideDecimalOp::Add | WideDecimalOp::Subtract => {
                    let unscaled = report_value.to_string();
                    let digits = unscaled.trim_start_matches('-').len();
                    format_decimal_str(&unscaled, digits, report_scale)
                }
            };
            return Err(ArrowError::ExternalError(Box::new(
                SparkError::NumericValueOutOfRange {
                    value,
                    precision,
                    scale,
                },
            )));
        }
        // TODO: Write the null bit directly and remove the sentinel/masking pass.
        // https://github.com/apache/datafusion-comet/issues/5309
        // Sentinel value — will be nullified by null_if_overflow_precision
        overflowed.set(true);
        Ok(i128::MAX)
    } else {
        Ok(result.to_i128().unwrap())
    }
}

/// Emulate Spark multiply's `MathContext(39, DOWN)` before `toPlainString()`.
fn spark_multiply_overflow_value(unscaled: &str, scale: i8) -> Result<String, ArrowError> {
    const MC_PRECISION: usize = 39; // DecimalType.MAX_PRECISION + 1
    let negative = unscaled.starts_with('-');
    let digits = unscaled.trim_start_matches('-');
    if digits.is_empty() {
        return Ok("0".to_string());
    }

    if digits.len() <= MC_PRECISION {
        return Ok(format_decimal_str(unscaled, digits.len(), scale));
    }

    let truncated = &digits[..MC_PRECISION];
    let dropped = digits.len() - MC_PRECISION;
    let new_scale = i8::try_from(scale as i16 - dropped as i16).map_err(|_| {
        ArrowError::ComputeError(format!(
            "Spark multiply overflow value scale is out of range: scale={scale}, dropped={dropped}"
        ))
    })?;
    let truncated = if negative {
        format!("-{truncated}")
    } else {
        truncated.to_string()
    };
    Ok(format_decimal_str(&truncated, MC_PRECISION, new_scale))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Decimal128Array;
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::common::DataFusionError;
    use datafusion::physical_expr::expressions::Column;

    fn make_batch(
        left_values: Vec<Option<i128>>,
        left_precision: u8,
        left_scale: i8,
        right_values: Vec<Option<i128>>,
        right_precision: u8,
        right_scale: i8,
    ) -> RecordBatch {
        let left_arr = Decimal128Array::from(left_values)
            .with_data_type(DataType::Decimal128(left_precision, left_scale));
        let right_arr = Decimal128Array::from(right_values)
            .with_data_type(DataType::Decimal128(right_precision, right_scale));
        let schema = Schema::new(vec![
            Field::new("left", left_arr.data_type().clone(), true),
            Field::new("right", right_arr.data_type().clone(), true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(left_arr), Arc::new(right_arr)],
        )
        .unwrap()
    }

    fn eval_expr(
        batch: &RecordBatch,
        op: WideDecimalOp,
        output_precision: u8,
        output_scale: i8,
        eval_mode: EvalMode,
    ) -> Result<ArrayRef> {
        let left: Arc<dyn PhysicalExpr> = Arc::new(Column::new("left", 0));
        let right: Arc<dyn PhysicalExpr> = Arc::new(Column::new("right", 1));
        let expr =
            WideDecimalBinaryExpr::new(left, right, op, output_precision, output_scale, eval_mode);
        match expr.evaluate(batch)? {
            ColumnarValue::Array(arr) => Ok(arr),
            _ => panic!("expected array"),
        }
    }

    /// HALF_UP division computed from `/` and `%` separately.
    fn div_round_half_up_reference(value: i256, divisor: i256) -> i256 {
        let (quot, rem) = (value / divisor, value % divisor);
        let twice_rem = rem.wrapping_abs().wrapping_mul(i256::from_i128(2));
        if twice_rem >= divisor.wrapping_abs() {
            if (value < i256::ZERO) != (divisor < i256::ZERO) {
                quot.wrapping_sub(i256::ONE)
            } else {
                quot.wrapping_add(i256::ONE)
            }
        } else {
            quot
        }
    }

    #[test]
    fn extreme_add_sub_alignment_preserves_overflow_nulls_and_zero() {
        let batch = make_batch(
            vec![Some(1), Some(0), None, Some(-1)],
            19,
            -128,
            vec![Some(7), Some(7), Some(7), None],
            3,
            0,
        );
        for (op, zero_result) in [(WideDecimalOp::Add, 7), (WideDecimalOp::Subtract, -7)] {
            for mode in [EvalMode::Try, EvalMode::Legacy] {
                let result = eval_expr(&batch, op, 38, 0, mode).unwrap();
                let values = result.as_primitive::<Decimal128Type>();
                assert_eq!(values.data_type(), &DataType::Decimal128(38, 0));
                assert_eq!(
                    values.iter().collect::<Vec<_>>(),
                    vec![None, Some(zero_result), None, None]
                );
            }
            let err = eval_expr(&batch, op, 38, 0, EvalMode::Ansi).unwrap_err();
            let expected = if op == WideDecimalOp::Add {
                format!("1{}7", "0".repeat(127))
            } else {
                format!("{}3", "9".repeat(127))
            };
            let DataFusionError::External(error) = err else {
                panic!("expected external ANSI error");
            };
            assert!(matches!(
                error.downcast_ref::<SparkError>(),
                Some(SparkError::NumericValueOutOfRange {value, precision: 38, scale: 0})
                    if value == &expected
            ));
        }
    }

    #[test]
    fn aligned_precision_selects_bigint_and_rounds_after_addition() {
        assert!(!add_sub_needs_bigint((38, 0), (38, 38), 6));
        assert!(add_sub_needs_bigint((38, -1), (38, 38), 6));
        // A 39-digit shift fits in i256; a 38-digit coefficient shifted by 39 may not.
        // Small coefficients can still produce a valid answer after reducing to scale 6.
        let half = 5_i128 * 10_i128.pow(31);
        let huge = 10_i128.pow(38) - 1;
        // 10 + (-0.0000005) rounds to 10.000000. Rounding the second operand first gives 9.999999.
        let batch = make_batch(
            vec![Some(1), Some(-1), Some(1), Some(huge)],
            38,
            -1,
            vec![Some(half), Some(-half), Some(-half), Some(0)],
            38,
            38,
        );
        let sum = eval_expr(&batch, WideDecimalOp::Add, 38, 6, EvalMode::Try).unwrap();
        assert_eq!(
            sum.as_primitive::<Decimal128Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(10_000_001), Some(-10_000_001), Some(10_000_000), None]
        );
        // Reverse the operands to exercise alignment of the subtrahend.
        let reverse = make_batch(vec![Some(-half)], 38, 38, vec![Some(1)], 38, -1);
        let diff = eval_expr(&reverse, WideDecimalOp::Subtract, 38, 6, EvalMode::Ansi).unwrap();
        assert_eq!(diff.as_primitive::<Decimal128Type>().value(0), -10_000_001);

        let overflow = make_batch(vec![Some(huge)], 38, -39, vec![Some(0)], 1, 0);
        let err = eval_expr(&overflow, WideDecimalOp::Add, 38, 0, EvalMode::Ansi).unwrap_err();
        let DataFusionError::External(error) = err else {
            panic!("expected ANSI overflow");
        };
        let expected = format!("{huge}{}", "0".repeat(39));
        assert!(matches!(
            error.downcast_ref::<SparkError>(),
            Some(SparkError::NumericValueOutOfRange {value, ..}) if value == &expected
        ));
    }

    #[test]
    fn test_div_round_half_up_matches_reference() {
        // Callers divide by 10^k for k in 1..=76.
        for exp in [1, 2, 6, 18, 19, 38, 39, 76] {
            let divisor = i256_pow10(exp);
            let half = divisor / i256::from_i128(2);
            let values = [
                i256::ZERO,
                i256::ONE,
                half - i256::ONE,
                half,
                half + i256::ONE,
                divisor - i256::ONE,
                divisor,
                divisor + half,
                i256::from_i128(i128::MAX),
                i256::from_i128(i128::MIN),
                i256::MAX,
                i256::MIN,
                i256::MAX - half,
                i256::MIN + half,
            ];
            for value in values {
                for value in [value, value.wrapping_neg()] {
                    assert_eq!(
                        div_round_half_up(value, divisor),
                        div_round_half_up_reference(value, divisor),
                        "value {value}, divisor 10^{exp}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_add_same_scale() {
        // Decimal128(38, 10) + Decimal128(38, 10) -> Decimal128(38, 10)
        let batch = make_batch(
            vec![Some(1000000000), Some(2500000000)], // 0.1, 0.25 (scale 10 → divide by 10^10 mentally)
            38,
            10,
            vec![Some(2000000000), Some(7500000000)],
            38,
            10,
        );
        let result = eval_expr(&batch, WideDecimalOp::Add, 38, 10, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 3000000000); // 0.1 + 0.2
        assert_eq!(arr.value(1), 10000000000); // 0.25 + 0.75
    }

    #[test]
    fn test_subtract_same_scale() {
        let batch = make_batch(
            vec![Some(5000), Some(1000)],
            38,
            2,
            vec![Some(3000), Some(2000)],
            38,
            2,
        );
        let result = eval_expr(&batch, WideDecimalOp::Subtract, 38, 2, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 2000); // 50.00 - 30.00
        assert_eq!(arr.value(1), -1000); // 10.00 - 20.00
    }

    #[test]
    fn test_add_different_scales() {
        // Decimal128(10, 2) + Decimal128(10, 4) -> output scale 4
        let batch = make_batch(
            vec![Some(150)], // 1.50
            10,
            2,
            vec![Some(2500)], // 0.2500
            10,
            4,
        );
        let result = eval_expr(&batch, WideDecimalOp::Add, 38, 4, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 17500); // 1.5000 + 0.2500 = 1.7500
    }

    #[test]
    fn test_multiply_with_scale_reduction() {
        // Decimal128(20, 5) * Decimal128(20, 5) -> natural scale 10, output scale 6
        // 1.00000 * 2.00000 = 2.000000
        let batch = make_batch(
            vec![Some(100000)], // 1.00000
            20,
            5,
            vec![Some(200000)], // 2.00000
            20,
            5,
        );
        let result = eval_expr(&batch, WideDecimalOp::Multiply, 38, 6, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 2000000); // 2.000000
    }

    #[test]
    fn test_multiply_half_up_rounding() {
        // Test HALF_UP rounding: 1.5 * 1.5 = 2.25, but if output scale=1, should round to 2.3
        // Input: scale 1, values 15 (1.5) * 15 (1.5) = natural scale 2, raw = 225
        // Output scale 1: 225 / 10 = 22 remainder 5 -> HALF_UP rounds to 23
        let batch = make_batch(
            vec![Some(15)], // 1.5
            10,
            1,
            vec![Some(15)], // 1.5
            10,
            1,
        );
        let result = eval_expr(&batch, WideDecimalOp::Multiply, 38, 1, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 23); // 2.3
    }

    #[test]
    fn test_multiply_half_up_rounding_negative() {
        // -1.5 * 1.5 = -2.25, output scale 1: -225/10 => -22 rem -5 -> HALF_UP rounds to -23
        let batch = make_batch(
            vec![Some(-15)], // -1.5
            10,
            1,
            vec![Some(15)], // 1.5
            10,
            1,
        );
        let result = eval_expr(&batch, WideDecimalOp::Multiply, 38, 1, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), -23); // -2.3
    }

    #[test]
    fn test_overflow_legacy_mode_returns_null() {
        // Use precision 1 (max value 9), so 5 + 5 = 10 overflows
        let batch = make_batch(vec![Some(5)], 38, 0, vec![Some(5)], 38, 0);
        let result = eval_expr(&batch, WideDecimalOp::Add, 1, 0, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert!(arr.is_null(0));
    }

    #[test]
    fn test_overflow_with_nulls_legacy_mode() {
        let batch = make_batch(
            vec![Some(4), Some(5), None],
            38,
            0,
            vec![Some(5), Some(5), Some(1)],
            38,
            0,
        );
        let result = eval_expr(&batch, WideDecimalOp::Add, 1, 0, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 9);
        assert!(arr.is_null(1));
        assert!(arr.is_null(2));
    }

    #[test]
    fn test_overflow_ansi_mode_returns_spark_error() {
        let cases = [
            (
                make_batch(vec![Some(5)], 38, 1, vec![Some(5)], 38, 1),
                WideDecimalOp::Add,
                1,
                1,
                "1.0",
            ),
            (
                make_batch(vec![Some(99)], 2, 1, vec![Some(10)], 2, 1),
                WideDecimalOp::Multiply,
                1,
                0,
                "9.90",
            ),
            (
                make_batch(
                    vec![Some(11_000_000_000_000_000_000)],
                    20,
                    0,
                    vec![Some(11_000_000_000_000_000_000)],
                    20,
                    0,
                ),
                WideDecimalOp::Multiply,
                38,
                6,
                "121000000000000000000000000000000000000",
            ),
            (
                make_batch(
                    vec![Some(11_000_000_000_000_000_000i128 * 10i128.pow(18))],
                    38,
                    18,
                    vec![Some(11_000_000_000_000_000_000i128 * 10i128.pow(18))],
                    38,
                    18,
                ),
                WideDecimalOp::Multiply,
                38,
                6,
                "121000000000000000000000000000000000000",
            ),
            (
                make_batch(vec![Some(5)], 38, 0, vec![Some(5)], 38, 0),
                WideDecimalOp::Add,
                1,
                2,
                "10",
            ),
        ];

        for (batch, op, precision, scale, expected_value) in cases {
            let result = eval_expr(&batch, op, precision, scale, EvalMode::Ansi);
            match result {
                Err(DataFusionError::External(error)) => match error.downcast_ref::<SparkError>() {
                    Some(SparkError::NumericValueOutOfRange {
                        value,
                        precision: actual_precision,
                        scale: actual_scale,
                    }) => {
                        assert_eq!(value, expected_value);
                        assert_eq!(*actual_precision, precision);
                        assert_eq!(*actual_scale, scale);
                    }
                    other => panic!("expected NumericValueOutOfRange, got {other:?}"),
                },
                other => panic!("expected external SparkError, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_null_propagation() {
        let batch = make_batch(vec![Some(100), None], 10, 2, vec![None, Some(200)], 10, 2);
        let result = eval_expr(&batch, WideDecimalOp::Add, 38, 2, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert!(arr.is_null(0));
        assert!(arr.is_null(1));
    }

    #[test]
    fn test_zeros() {
        let batch = make_batch(vec![Some(0)], 38, 10, vec![Some(0)], 38, 10);
        let result = eval_expr(&batch, WideDecimalOp::Multiply, 38, 10, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 0);
    }

    #[test]
    fn test_max_precision_values() {
        // Max Decimal128(38,0) value: 10^38 - 1
        let max_val = 10i128.pow(38) - 1;
        let batch = make_batch(vec![Some(max_val)], 38, 0, vec![Some(0)], 38, 0);
        let result = eval_expr(&batch, WideDecimalOp::Add, 38, 0, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), max_val);
    }

    #[test]
    fn test_add_scale_up_to_output() {
        // When s_out > max(s1, s2), result must be scaled UP
        // Decimal128(10, 2) + Decimal128(10, 2) with output scale 4
        // 1.50 + 0.25 = 1.75, at scale 4 = 17500
        let batch = make_batch(
            vec![Some(150)], // 1.50
            10,
            2,
            vec![Some(25)], // 0.25
            10,
            2,
        );
        let result = eval_expr(&batch, WideDecimalOp::Add, 38, 4, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 17500); // 1.7500
    }

    #[test]
    fn test_subtract_scale_up_to_output() {
        // s_out (4) > max(s1, s2) (2) — verify scale-up path for subtract
        let batch = make_batch(
            vec![Some(300)], // 3.00
            10,
            2,
            vec![Some(100)], // 1.00
            10,
            2,
        );
        let result = eval_expr(&batch, WideDecimalOp::Subtract, 38, 4, EvalMode::Legacy).unwrap();
        let arr = result.as_primitive::<Decimal128Type>();
        assert_eq!(arr.value(0), 20000); // 2.0000
    }

    /// Regression test for the Scalar x Scalar wide-decimal evaluation path.
    ///
    /// When both inputs are `ColumnarValue::Scalar`, `evaluate` must return a
    /// `ColumnarValue::Scalar` -- not a length-1 `ColumnarValue::Array`. Otherwise
    /// downstream comparisons against full batches see two `Array` operands with
    /// mismatched lengths and arrow-ord's `compare_op` rejects them with
    /// "Cannot compare arrays of different lengths, got N vs 1". This pattern
    /// appears, for example, in TPC-DS q23's BHJ filter
    /// `0.95 * scalar_subquery > ssales`.
    #[test]
    fn test_scalar_scalar_returns_scalar() {
        use datafusion::common::ScalarValue;
        use datafusion::physical_expr::expressions::Literal;

        // 0.95 * 100.00 -- the same Scalar x Scalar decimal multiply pattern that
        // appears in TPC-DS q23's filter `0.95 * scalar_subquery > ssales`.
        let left: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Decimal128(Some(95), 38, 2)));
        let right: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Decimal128(Some(10000), 38, 2)));

        let expr = WideDecimalBinaryExpr::new(
            left,
            right,
            WideDecimalOp::Multiply,
            38,
            2,
            EvalMode::Legacy,
        );

        // Empty schema -- both inputs are Literals so no columns are needed.
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        match expr.evaluate(&batch).unwrap() {
            ColumnarValue::Scalar(ScalarValue::Decimal128(Some(v), 38, 2)) => {
                // 0.95 * 100.00 = 95.00 -> at scale 2, integer 9500
                assert_eq!(v, 9500);
            }
            ColumnarValue::Scalar(other) => {
                panic!("expected Decimal128(Some(_), 38, 2), got {other:?}");
            }
            ColumnarValue::Array(_) => {
                panic!("Scalar x Scalar must return ColumnarValue::Scalar, not Array");
            }
        }
    }

    #[test]
    fn test_scalar_scalar_overflow_returns_null_scalar() {
        use datafusion::common::ScalarValue;
        use datafusion::physical_expr::expressions::Literal;

        let value = ScalarValue::Decimal128(Some(5), 38, 0);
        let expr = WideDecimalBinaryExpr::new(
            Arc::new(Literal::new(value.clone())),
            Arc::new(Literal::new(value)),
            WideDecimalOp::Multiply,
            1,
            0,
            EvalMode::Legacy,
        );
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));

        assert!(matches!(
            expr.evaluate(&batch).unwrap(),
            ColumnarValue::Scalar(ScalarValue::Decimal128(None, 1, 0))
        ));
    }

    /// Companion test: when at least one input is an Array, the result must remain an Array.
    /// Guards against over-eager scalar-unwrapping in the fix.
    #[test]
    fn test_array_input_returns_array() {
        let batch = make_batch(
            vec![Some(150), Some(250)],
            38,
            2,
            vec![Some(100), Some(200)],
            38,
            2,
        );
        let result = eval_expr(&batch, WideDecimalOp::Add, 38, 2, EvalMode::Legacy).unwrap();
        assert_eq!(result.len(), 2);
    }
}
