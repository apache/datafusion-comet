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

use arrow::array::{Array, ArrowNativeTypeOp, BooleanBufferBuilder, PrimitiveArray};
use arrow::array::{ArrayRef, AsArray};

use crate::{divide_by_zero_error, EvalMode, SparkError};
use array::{Datum, Scalar};
use arrow::array;
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::compute::kernels::{arity, numeric};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Float16Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type,
};
use arrow::error::ArrowError;
use datafusion::common::DataFusionError;
use datafusion::common::ScalarValue;
use datafusion::physical_plan::ColumnarValue;
use std::collections::TryReserveError;
use std::ops::BitOr;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MathOp {
    Add,
    Sub,
    Mul,
    Div,
}

impl MathOp {
    fn function_name(self) -> &'static str {
        match self {
            Self::Add => "try_add",
            Self::Sub => "try_subtract",
            Self::Mul => "try_multiply",
            Self::Div => "try_divide",
        }
    }
}

/// Arrow's error does not carry the failing row. Only after its fast kernel reports an
/// overflow, recover the first non-null overflowing pair for Spark's Byte/Short error.
/// Keep scalar broadcasting and array offsets intact; never inspect values beneath NULLs.
fn binary_overflow_error<T: ArrowPrimitiveType>(
    left: &dyn Datum,
    right: &dyn Datum,
    op: MathOp,
) -> Option<SparkError>
where
    T::Native: std::fmt::Display,
{
    let (left, left_scalar) = left.get();
    let (right, right_scalar) = right.get();
    let left = left.as_primitive::<T>();
    let right = right.as_primitive::<T>();
    let len = if left_scalar { right.len() } else { left.len() };
    for row in 0..len {
        let l = if left_scalar { 0 } else { row };
        let r = if right_scalar { 0 } else { row };
        if left.is_null(l) || right.is_null(r) {
            continue;
        }
        let l = left.value(l);
        let r = right.value(r);
        let (result, symbol) = match op {
            MathOp::Add => (l.add_checked(r), "+"),
            MathOp::Sub => (l.sub_checked(r), "-"),
            MathOp::Mul => (l.mul_checked(r), "*"),
            MathOp::Div => return None,
        };
        if result.is_err() {
            return Some(SparkError::BinaryArithmeticOverflow {
                value1: l.to_string(),
                symbol: symbol.to_string(),
                value2: r.to_string(),
                function_name: op.function_name().to_string(),
            });
        }
    }
    None
}

fn try_div_kernel<T>(
    left: &PrimitiveArray<T>,
    right: &PrimitiveArray<T>,
) -> Result<ArrayRef, DataFusionError>
where
    T: ArrowPrimitiveType,
{
    checked_binary(left, right, |l, r| l.div_checked(r))
}

/// A per-row overflow flag that can be combined across rows with `|`.
///
/// The default value means no overflow. Signed integers use their own sign bit,
/// so LLVM doesn't narrow a vector of flags to one byte per row on every
/// iteration.
trait OverflowFlag: Copy + Default + BitOr<Output = Self> {
    fn is_set(self) -> bool;
}

impl OverflowFlag for bool {
    #[inline]
    fn is_set(self) -> bool {
        self
    }
}

/// Wrapping `+`, `-` and `*` that also report whether they overflowed, written
/// so that LLVM vectorizes a loop over them. This mirrors the private
/// `OverflowingOp` in arrow-arith (apache/arrow-rs#12058, apache/arrow-rs#12866).
///
/// LLVM versions before 23 don't vectorize a loop over the signed
/// `overflowing_add` or `overflowing_sub`, so the impls compare the wrapping
/// result with the left operand.
trait OverflowingOp: OverflowFlag {
    fn add_overflowing(self, rhs: Self) -> (Self, Self);
    fn sub_overflowing(self, rhs: Self) -> (Self, Self);
    fn mul_overflowing(self, rhs: Self) -> (Self, bool);
}

macro_rules! signed_overflowing_op {
    ($($t:ty $(=> $wide:ty)?),*) => {$(
        impl OverflowFlag for $t {
            #[inline]
            fn is_set(self) -> bool {
                self < 0
            }
        }

        impl OverflowingOp for $t {
            #[inline]
            fn add_overflowing(self, rhs: Self) -> (Self, Self) {
                let sum = self.wrapping_add(rhs);
                // Without overflow, `sum < self` iff `rhs` is negative. Inverting
                // `rhs` when `sum < self` sets the sign bit iff the two disagree.
                (sum, if sum < self { !rhs } else { rhs })
            }

            #[inline]
            fn sub_overflowing(self, rhs: Self) -> (Self, Self) {
                let difference = self.wrapping_sub(rhs);
                // As in `add_overflowing`, but without overflow `difference > self`
                // iff `rhs` is negative.
                (difference, if difference > self { !rhs } else { rhs })
            }

            #[inline]
            fn mul_overflowing(self, rhs: Self) -> (Self, bool) {
                signed_mul_overflowing!(self, rhs, $t $(, $wide)?)
            }
        }
    )*};
}

/// The wrapping product of two signed integers and whether it overflowed.
macro_rules! signed_mul_overflowing {
    // The truncating cast is the wrapping product. It overflowed iff widening
    // it back doesn't give the full product.
    ($l:expr, $r:expr, $t:ty, $wide:ty) => {{
        let product = <$wide>::from($l) * <$wide>::from($r);
        (product as $t, <$wide>::from(product as $t) != product)
    }};
    // Widened to `i128`, an `i64` multiply stays a scalar `imul` on x86-64, and
    // LLVM packs each row's overflow flag into vector registers around it,
    // which measured 0.65x of arrow-rs's checked kernel with
    // `-C target-cpu=x86-64-v3` (apache/arrow-rs#12058).
    ($l:expr, $r:expr, $t:ty) => {
        $l.overflowing_mul($r)
    };
}

signed_overflowing_op!(i8 => i16, i16 => i32, i32 => i64, i64);

fn try_integer_arithmetic<T>(
    left: &ColumnarValue,
    right: &ColumnarValue,
    op: MathOp,
) -> Result<ColumnarValue, DataFusionError>
where
    T: ArrowPrimitiveType,
    T::Native: OverflowingOp,
{
    let datum = |value: &ColumnarValue| match value {
        ColumnarValue::Array(array) => Ok((Arc::clone(array), false)),
        ColumnarValue::Scalar(scalar) => Ok::<_, DataFusionError>((scalar.to_array()?, true)),
    };
    fn primitive<T: ArrowPrimitiveType>(
        array: &ArrayRef,
    ) -> Result<&PrimitiveArray<T>, DataFusionError> {
        array.as_primitive_opt::<T>().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "try arithmetic expected {} but got {}",
                T::DATA_TYPE,
                array.data_type()
            ))
        })
    }
    let ((l, l_s), (r, r_s)) = (datum(left)?, datum(right)?);
    let (l, r) = (primitive::<T>(&l)?, primitive::<T>(&r)?);
    let array = match op {
        MathOp::Add => overflowing_op(l, l_s, r, r_s, T::Native::add_overflowing)?,
        MathOp::Sub => overflowing_op(l, l_s, r, r_s, T::Native::sub_overflowing)?,
        MathOp::Mul => overflowing_op(l, l_s, r, r_s, T::Native::mul_overflowing)?,
        MathOp::Div => {
            return Err(DataFusionError::Internal(
                "try_integer_arithmetic doesn't divide".to_string(),
            ))
        }
    };
    if l_s && r_s {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(Arc::new(array)))
    }
}

/// Applies `op` to every slot of `l` and `r`, including null slots, without
/// branching on overflow, and makes every row that overflowed null.
///
/// `l_s` and `r_s` say whether each side is a scalar, held as a one-row array.
fn overflowing_op<T, F, Flag>(
    l: &PrimitiveArray<T>,
    l_s: bool,
    r: &PrimitiveArray<T>,
    r_s: bool,
    op: F,
) -> Result<PrimitiveArray<T>, DataFusionError>
where
    T: ArrowPrimitiveType,
    F: Fn(T::Native, T::Native) -> (T::Native, Flag),
    Flag: OverflowFlag,
{
    match (l_s, r_s) {
        (true, true) | (false, false) => {
            if l.len() != r.len() {
                return Err(DataFusionError::Internal(format!(
                    "try arithmetic on arrays of length {} and {}",
                    l.len(),
                    r.len()
                )));
            }
            let pairs = l.values().iter().zip(r.values());
            let values = collect_overflowing(pairs.map(|(&l, &r)| op(l, r)))?;
            let nulls = NullBuffer::union(l.nulls(), r.nulls());
            let (l, r) = (l.values(), r.values());
            Ok(null_overflows(values, nulls, |i| op(l[i], r[i]).1.is_set()))
        }
        (true, false) => match (l.null_count() == 0).then(|| l.value(0)) {
            None => Ok(PrimitiveArray::new_null(r.len())),
            Some(l) => {
                let values = collect_overflowing(r.values().iter().map(|&r| op(l, r)))?;
                let (nulls, r) = (r.nulls().cloned(), r.values());
                Ok(null_overflows(values, nulls, |i| op(l, r[i]).1.is_set()))
            }
        },
        (false, true) => match (r.null_count() == 0).then(|| r.value(0)) {
            None => Ok(PrimitiveArray::new_null(l.len())),
            Some(r) => {
                let values = collect_overflowing(l.values().iter().map(|&l| op(l, r)))?;
                let (nulls, l) = (l.nulls().cloned(), l.values());
                Ok(null_overflows(values, nulls, |i| op(l[i], r).1.is_set()))
            }
        },
    }
}

/// Builds the array from the output of [`collect_overflowing`], with every row
/// that overflowed set to null.
///
/// Only a batch where a slot overflowed recomputes the overflow of every row.
fn null_overflows<T: ArrowPrimitiveType>(
    (values, overflow): (Vec<T::Native>, bool),
    nulls: Option<NullBuffer>,
    overflowed: impl Fn(usize) -> bool,
) -> PrimitiveArray<T> {
    let nulls = if overflow {
        let valid = BooleanBuffer::collect_bool(values.len(), |i| !overflowed(i));
        NullBuffer::union(nulls.as_ref(), Some(&NullBuffer::new(valid)))
    } else {
        nulls
    };
    PrimitiveArray::new(values.into(), nulls)
}

/// Converts an allocation failure in [`collect_overflowing`].
///
/// One shared, out-of-line copy keeps the formatting code out of every
/// instance of [`collect_overflowing`].
#[cold]
#[inline(never)]
fn memory_error(e: TryReserveError) -> DataFusionError {
    DataFusionError::ResourcesExhausted(e.to_string())
}

/// Collects the values of `iter`, and whether any was flagged as overflowed.
///
/// This intentional `inline(never)` keeps `overflow` in a register. Inlined
/// into a large caller under thin LTO, LLVM can keep the flag in memory and
/// load and store it on every row, which serializes the loop and keeps it
/// from vectorizing (apache/arrow-rs#12058). Unlike arrow-rs, this collects
/// with `extend` instead of an `unsafe` loop over the spare capacity, because
/// every instance here keeps the flag in a register with `extend` in release
/// builds for `neoverse-n1` and `x86-64-v3`. All but `i64` `mul` vectorize.
#[inline(never)]
fn collect_overflowing<N, Flag: OverflowFlag>(
    iter: impl ExactSizeIterator<Item = (N, Flag)>,
) -> Result<(Vec<N>, bool), DataFusionError> {
    let mut values = Vec::new();
    values.try_reserve_exact(iter.len()).map_err(memory_error)?;
    let mut overflow = Flag::default();
    values.extend(iter.map(|(value, overflowed)| {
        overflow = overflow | overflowed;
        value
    }));
    Ok((values, overflow.is_set()))
}

fn integer_type_name(data_type: &DataType) -> Result<&'static str, DataFusionError> {
    match data_type {
        DataType::Int64 => Ok("long"),
        DataType::Int32 => Ok("integer"),
        DataType::Int16 => Ok("short"),
        DataType::Int8 => Ok("byte"),
        _ => Err(DataFusionError::Internal(format!(
            "Unsupported integer data type: {:?}",
            data_type
        ))),
    }
}

fn float_type_name(data_type: &DataType) -> Result<&'static str, DataFusionError> {
    match data_type {
        DataType::Float64 => Ok("double"),
        DataType::Float32 | DataType::Float16 => Ok("float"),
        _ => Err(DataFusionError::Internal(format!(
            "Unsupported float data type: {:?}",
            data_type
        ))),
    }
}

fn ansi_arithmetic_kernel(
    left: &ColumnarValue,
    right: &ColumnarValue,
    op: MathOp,
    data_type: &DataType,
) -> Result<ColumnarValue, DataFusionError> {
    let from_type = integer_type_name(data_type)?;
    let run_kernel = |l: &dyn Datum, r: &dyn Datum| {
        let result = match op {
            MathOp::Add => numeric::add(l, r),
            MathOp::Sub => numeric::sub(l, r),
            MathOp::Mul => numeric::mul(l, r),
            MathOp::Div => numeric::div(l, r),
        };
        result.map_err(|error| match error {
            ArrowError::DivideByZero => divide_by_zero_error().into(),
            ArrowError::ArithmeticOverflow(_) => {
                let binary_error = if op != MathOp::Div {
                    match data_type {
                        DataType::Int8 => binary_overflow_error::<Int8Type>(l, r, op),
                        DataType::Int16 => binary_overflow_error::<Int16Type>(l, r, op),
                        _ => None,
                    }
                } else {
                    None
                };
                DataFusionError::from(binary_error.unwrap_or_else(|| {
                    SparkError::ArithmeticOverflow {
                        from_type: from_type.to_string(),
                        function_name: op.function_name().to_string(),
                    }
                }))
            }
            _ => error.into(),
        })
    };

    let is_scalars = matches!(
        (left, right),
        (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
    );

    let result_array = match (left, right) {
        (ColumnarValue::Array(l), ColumnarValue::Array(r)) => run_kernel(&l, &r),
        (ColumnarValue::Scalar(l), ColumnarValue::Array(r)) => {
            let l_arr = l.to_array()?;
            let l_scalar = Scalar::new(l_arr);
            run_kernel(&l_scalar, &r)
        }
        (ColumnarValue::Array(l), ColumnarValue::Scalar(r)) => {
            let r_arr = r.to_array()?;
            let r_scalar = Scalar::new(r_arr);
            run_kernel(&l, &r_scalar)
        }
        (ColumnarValue::Scalar(l), ColumnarValue::Scalar(r)) => {
            let l_arr = l.to_array()?;
            let r_arr = r.to_array()?;
            let l_scalar = Scalar::new(l_arr);
            let r_scalar = Scalar::new(r_arr);
            run_kernel(&l_scalar, &r_scalar)
        }
    };

    let array = result_array?;

    if is_scalars {
        let scalar_val = ScalarValue::try_from_array(array.as_ref(), 0)?;
        Ok(ColumnarValue::Scalar(scalar_val))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

fn ansi_float_div<T>(
    left: &PrimitiveArray<T>,
    right: &PrimitiveArray<T>,
) -> Result<ArrayRef, DataFusionError>
where
    T: ArrowPrimitiveType,
{
    let from_type = float_type_name(left.data_type())?;
    arity::try_binary::<_, _, _, T>(left, right, |l, r| l.div_checked(r))
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(|e| match e {
            ArrowError::DivideByZero => divide_by_zero_error().into(),
            _ => DataFusionError::from(SparkError::ArithmeticOverflow {
                from_type: String::from(from_type),
                function_name: String::new(),
            }),
        })
}

fn checked_binary<T, F>(
    left: &PrimitiveArray<T>,
    right: &PrimitiveArray<T>,
    op: F,
) -> Result<ArrayRef, DataFusionError>
where
    T: ArrowPrimitiveType,
    F: Fn(T::Native, T::Native) -> Result<T::Native, ArrowError>,
{
    let len = left.len();
    let lhs = &left.values()[..len];
    let rhs = &right.values()[..len];
    let nulls = NullBuffer::union(left.nulls(), right.nulls());

    let mut values = vec![T::Native::default(); len];
    let mut overflowed: Vec<usize> = Vec::new();

    for (i, (out, (&l, &r))) in values.iter_mut().zip(lhs.iter().zip(rhs)).enumerate() {
        match op(l, r) {
            Ok(v) => *out = v,
            Err(_) => {
                overflowed.push(i);
            }
        }
    }

    let nulls = if overflowed.is_empty() {
        nulls
    } else {
        let mut validity = BooleanBufferBuilder::new(len);
        match &nulls {
            Some(n) => validity.append_buffer(n.inner()),
            None => validity.append_n(len, true),
        }
        for i in overflowed {
            validity.set_bit(i, false);
        }
        Some(NullBuffer::new(validity.finish()))
    };

    if let Some(n) = &nulls {
        if n.null_count() > 0 {
            for (out, valid) in values.iter_mut().zip(n.iter()) {
                if !valid {
                    *out = T::Native::default();
                }
            }
        }
    }

    Ok(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls)) as ArrayRef)
}

pub fn checked_add(
    args: &[ColumnarValue],
    data_type: &DataType,
    eval_mode: EvalMode,
) -> Result<ColumnarValue, DataFusionError> {
    checked_arithmetic_internal(args, data_type, MathOp::Add, eval_mode)
}

pub fn checked_sub(
    args: &[ColumnarValue],
    data_type: &DataType,
    eval_mode: EvalMode,
) -> Result<ColumnarValue, DataFusionError> {
    checked_arithmetic_internal(args, data_type, MathOp::Sub, eval_mode)
}

pub fn checked_mul(
    args: &[ColumnarValue],
    data_type: &DataType,
    eval_mode: EvalMode,
) -> Result<ColumnarValue, DataFusionError> {
    checked_arithmetic_internal(args, data_type, MathOp::Mul, eval_mode)
}

pub fn checked_div(
    args: &[ColumnarValue],
    data_type: &DataType,
    eval_mode: EvalMode,
) -> Result<ColumnarValue, DataFusionError> {
    checked_arithmetic_internal(args, data_type, MathOp::Div, eval_mode)
}

#[inline]
fn is_integer_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

fn checked_arithmetic_internal(
    args: &[ColumnarValue],
    data_type: &DataType,
    op: MathOp,
    eval_mode: EvalMode,
) -> Result<ColumnarValue, DataFusionError> {
    let left = &args[0];
    let right = &args[1];

    let is_ansi_mode = match eval_mode {
        EvalMode::Try => false,
        EvalMode::Ansi => true,
        _ => {
            return Err(DataFusionError::Internal(format!(
                "Unsupported mode : {:?}",
                eval_mode
            )))
        }
    };

    // Early return for integer types in ANSI mode using the fast Datum/Scalar path
    if is_ansi_mode && is_integer_type(data_type) {
        return ansi_arithmetic_kernel(left, right, op, data_type);
    }

    if op != MathOp::Div {
        match data_type {
            DataType::Int8 => return try_integer_arithmetic::<Int8Type>(left, right, op),
            DataType::Int16 => return try_integer_arithmetic::<Int16Type>(left, right, op),
            DataType::Int32 => return try_integer_arithmetic::<Int32Type>(left, right, op),
            DataType::Int64 => return try_integer_arithmetic::<Int64Type>(left, right, op),
            _ => {}
        }
    }

    // Materialize operands for division
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let (left_arr, right_arr) = (&arrays[0], &arrays[1]);

    let result_array = match data_type {
        DataType::Int8 => try_div_kernel(
            left_arr.as_primitive::<Int8Type>(),
            right_arr.as_primitive::<Int8Type>(),
        ),
        DataType::Int16 => try_div_kernel(
            left_arr.as_primitive::<Int16Type>(),
            right_arr.as_primitive::<Int16Type>(),
        ),
        DataType::Int32 => try_div_kernel(
            left_arr.as_primitive::<Int32Type>(),
            right_arr.as_primitive::<Int32Type>(),
        ),
        DataType::Int64 => try_div_kernel(
            left_arr.as_primitive::<Int64Type>(),
            right_arr.as_primitive::<Int64Type>(),
        ),
        DataType::Float16 if op == MathOp::Div => {
            if is_ansi_mode {
                ansi_float_div(
                    left_arr.as_primitive::<Float16Type>(),
                    right_arr.as_primitive::<Float16Type>(),
                )
            } else {
                try_div_kernel(
                    left_arr.as_primitive::<Float16Type>(),
                    right_arr.as_primitive::<Float16Type>(),
                )
            }
        }
        DataType::Float32 if op == MathOp::Div => {
            if is_ansi_mode {
                ansi_float_div(
                    left_arr.as_primitive::<Float32Type>(),
                    right_arr.as_primitive::<Float32Type>(),
                )
            } else {
                try_div_kernel(
                    left_arr.as_primitive::<Float32Type>(),
                    right_arr.as_primitive::<Float32Type>(),
                )
            }
        }
        DataType::Float64 if op == MathOp::Div => {
            if is_ansi_mode {
                ansi_float_div(
                    left_arr.as_primitive::<Float64Type>(),
                    right_arr.as_primitive::<Float64Type>(),
                )
            } else {
                try_div_kernel(
                    left_arr.as_primitive::<Float64Type>(),
                    right_arr.as_primitive::<Float64Type>(),
                )
            }
        }
        _ => Err(DataFusionError::Internal(format!(
            "Unsupported data type: {:?}",
            data_type
        ))),
    };

    Ok(ColumnarValue::Array(result_array?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int32Array};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn int32_args(left: Vec<Option<i32>>, right: Vec<Option<i32>>) -> Vec<ColumnarValue> {
        vec![
            ColumnarValue::Array(Arc::new(Int32Array::from(left))),
            ColumnarValue::Array(Arc::new(Int32Array::from(right))),
        ]
    }

    fn as_int32(value: ColumnarValue) -> Int32Array {
        let ColumnarValue::Array(array) = value else {
            unreachable!()
        };
        array.as_primitive::<Int32Type>().clone()
    }

    #[test]
    fn test_checked_add_propagates_nulls() {
        let args = int32_args(
            vec![Some(1), None, Some(3), None],
            vec![Some(10), Some(20), None, None],
        );
        let result = as_int32(checked_add(&args, &DataType::Int32, EvalMode::Ansi).unwrap());
        assert_eq!(result, Int32Array::from(vec![Some(11), None, None, None]));
    }

    #[test]
    fn test_checked_add_overflow_is_null_in_try_mode() {
        let args = int32_args(vec![Some(i32::MAX), Some(1)], vec![Some(1), Some(1)]);
        let result = as_int32(checked_add(&args, &DataType::Int32, EvalMode::Try).unwrap());
        assert_eq!(result, Int32Array::from(vec![None, Some(2)]));
    }

    #[test]
    fn test_checked_add_overflow_errors_in_ansi_mode() {
        let args = int32_args(vec![Some(i32::MAX)], vec![Some(1)]);
        let result = checked_add(&args, &DataType::Int32, EvalMode::Ansi);
        assert!(result.is_err());
        assert!(result
            .err()
            .unwrap()
            .message()
            .contains("[ARITHMETIC_OVERFLOW] integer overflow"));
    }

    #[test]
    fn test_checked_sub_and_mul_overflow() {
        let args = int32_args(vec![Some(i32::MIN), Some(5)], vec![Some(1), Some(3)]);
        let result = as_int32(checked_sub(&args, &DataType::Int32, EvalMode::Try).unwrap());
        assert_eq!(result, Int32Array::from(vec![None, Some(2)]));

        let args = int32_args(vec![Some(i32::MAX), Some(5)], vec![Some(2), Some(3)]);
        let result = as_int32(checked_mul(&args, &DataType::Int32, EvalMode::Try).unwrap());
        assert_eq!(result, Int32Array::from(vec![None, Some(15)]));
    }

    #[test]
    fn test_checked_div_by_zero() {
        let args = vec![
            ColumnarValue::Array(Arc::new(Float64Array::from(vec![Some(1.0), Some(8.0)]))),
            ColumnarValue::Array(Arc::new(Float64Array::from(vec![Some(0.0), Some(2.0)]))),
        ];
        let ColumnarValue::Array(array) =
            checked_div(&args, &DataType::Float64, EvalMode::Try).unwrap()
        else {
            unreachable!()
        };
        assert_eq!(
            array.as_primitive::<Float64Type>(),
            &Float64Array::from(vec![None, Some(4.0)])
        );

        assert!(checked_div(&args, &DataType::Float64, EvalMode::Ansi).is_err());
    }

    /// A null slot may hold any value in its underlying buffer (e.g. after a filter or a slice).
    /// Such a row must not overflow-error in ANSI mode, and its result slot must read back as a
    /// null holding the default value.
    #[test]
    fn test_null_row_with_garbage_value_does_not_error_in_ansi_mode() {
        let nulls = NullBuffer::from(vec![false, true]);
        let left = Int32Array::new(vec![i32::MAX, 1].into(), Some(nulls));
        let right = Int32Array::from(vec![Some(1), Some(1)]);
        let args = vec![
            ColumnarValue::Array(Arc::new(left)),
            ColumnarValue::Array(Arc::new(right)),
        ];

        let result = as_int32(checked_add(&args, &DataType::Int32, EvalMode::Ansi).unwrap());
        assert_eq!(result, Int32Array::from(vec![None, Some(2)]));
        assert_eq!(result.values()[0], 0);
    }

    #[test]
    fn test_ansi_integer_div_by_zero() {
        let args = int32_args(vec![Some(10)], vec![Some(0)]);
        let result = checked_div(&args, &DataType::Int32, EvalMode::Ansi);
        assert!(result.is_err());
    }

    #[test]
    fn test_ansi_scalar_operand() {
        let args = vec![
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(10), Some(20)]))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(5))),
        ];
        let result = as_int32(checked_add(&args, &DataType::Int32, EvalMode::Ansi).unwrap());
        assert_eq!(result, Int32Array::from(vec![Some(15), Some(25)]));
    }

    #[test]
    fn test_ansi_int64_overflow() {
        let args = vec![
            ColumnarValue::Array(Arc::new(array::Int64Array::from(vec![Some(i64::MAX)]))),
            ColumnarValue::Array(Arc::new(array::Int64Array::from(vec![Some(1)]))),
        ];
        let result = checked_add(&args, &DataType::Int64, EvalMode::Ansi);
        assert!(result.is_err());
        assert!(result
            .err()
            .unwrap()
            .message()
            .contains("[ARITHMETIC_OVERFLOW] long overflow"));
    }

    #[test]
    fn test_ansi_scalar_operands() {
        let args_right = vec![
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(10), Some(20)]))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(5))),
        ];
        let res_right =
            as_int32(checked_add(&args_right, &DataType::Int32, EvalMode::Ansi).unwrap());
        assert_eq!(res_right, Int32Array::from(vec![Some(15), Some(25)]));

        let args_left = vec![
            ColumnarValue::Scalar(ScalarValue::Int32(Some(5))),
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(10), Some(20)]))),
        ];
        let res_left = as_int32(checked_add(&args_left, &DataType::Int32, EvalMode::Ansi).unwrap());
        assert_eq!(res_left, Int32Array::from(vec![Some(15), Some(25)]));

        let args_scalar = vec![
            ColumnarValue::Scalar(ScalarValue::Int32(Some(10))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(20))),
        ];
        let res_scalar = checked_add(&args_scalar, &DataType::Int32, EvalMode::Ansi).unwrap();
        match res_scalar {
            ColumnarValue::Scalar(ScalarValue::Int32(v)) => assert_eq!(v, Some(30)),
            _ => panic!("Expected scalar result"),
        }
    }

    fn overflow_json(error: DataFusionError) -> serde_json::Value {
        let DataFusionError::External(error) = error else {
            panic!("Expected structured Spark error, got {error:?}")
        };
        let error = error.downcast_ref::<SparkError>().unwrap();
        serde_json::from_str(&error.to_json()).unwrap()
    }

    #[test]
    fn test_ansi_integral_overflow_payloads() {
        // Both overflow signs and all scalar/array shapes. In particular, subtraction must
        // preserve operand order when the scalar is on the left.
        for (data_type, min, max) in [
            (DataType::Int8, i8::MIN as i64, i8::MAX as i64),
            (DataType::Int16, i16::MIN as i64, i16::MAX as i64),
            (DataType::Int32, i32::MIN as i64, i32::MAX as i64),
            (DataType::Int64, i64::MIN, i64::MAX),
        ] {
            let value = |v| match data_type {
                DataType::Int8 => ScalarValue::Int8(Some(v as i8)),
                DataType::Int16 => ScalarValue::Int16(Some(v as i16)),
                DataType::Int32 => ScalarValue::Int32(Some(v as i32)),
                DataType::Int64 => ScalarValue::Int64(Some(v)),
                _ => unreachable!(),
            };
            for (op, symbol, function, pairs) in [
                (MathOp::Add, "+", "try_add", [(max, 1), (min, -1)]),
                (MathOp::Sub, "-", "try_subtract", [(min, 1), (max, -1)]),
                (MathOp::Mul, "*", "try_multiply", [(max, 2), (min, -1)]),
            ] {
                for (l, r) in pairs {
                    for (left_scalar, right_scalar) in
                        [(false, false), (true, false), (false, true), (true, true)]
                    {
                        let operand = |v: ScalarValue, scalar| {
                            if scalar {
                                ColumnarValue::Scalar(v)
                            } else {
                                ColumnarValue::Array(v.to_array().unwrap())
                            }
                        };
                        let args = [
                            operand(value(l), left_scalar),
                            operand(value(r), right_scalar),
                        ];
                        let error = overflow_json(
                            checked_arithmetic_internal(&args, &data_type, op, EvalMode::Ansi)
                                .unwrap_err(),
                        );
                        let expected = if matches!(data_type, DataType::Int8 | DataType::Int16) {
                            serde_json::json!({
                                "value1": l.to_string(), "symbol": symbol,
                                "value2": r.to_string(), "functionName": function
                            })
                        } else {
                            serde_json::json!({
                                "fromType": integer_type_name(&data_type).unwrap(),
                                "functionName": function
                            })
                        };
                        let class = if matches!(data_type, DataType::Int8 | DataType::Int16) {
                            "BINARY_ARITHMETIC_OVERFLOW"
                        } else {
                            "ARITHMETIC_OVERFLOW"
                        };
                        assert_eq!(error["errorClass"], class, "{data_type:?} {op:?}");
                        assert_eq!(error["params"], expected, "{data_type:?} {op:?}");
                        // TRY must still return a typed NULL for the identical inputs.
                        let result =
                            checked_arithmetic_internal(&args, &data_type, op, EvalMode::Try)
                                .unwrap();
                        assert_eq!(result.into_array(1).unwrap().null_count(), 1);
                    }
                }
            }
        }
    }

    #[test]
    fn test_ansi_wide_integer_overflow_suggestion() {
        // A separate regression so the baseline also demonstrates the missing suggestion.
        let args = int32_args(vec![Some(i32::MAX)], vec![Some(1)]);
        let error =
            overflow_json(checked_add(&args, &DataType::Int32, EvalMode::Ansi).unwrap_err());
        assert_eq!(error["params"]["functionName"], "try_add");
    }

    #[test]
    fn test_ansi_small_integer_overflow_skips_nulls_and_respects_slices() {
        macro_rules! check {
            ($ty:ty, $native:ty) => {{
                // Ignore both the row before the slice and overflowing garbage beneath NULLs.
                let left = PrimitiveArray::<$ty>::new(
                    vec![<$native>::MAX, <$native>::MAX, 1, <$native>::MAX].into(),
                    Some(NullBuffer::from(vec![true, false, true, true])),
                )
                .slice(1, 3);
                let right = PrimitiveArray::<$ty>::from_iter_values([1, 1, 2]);
                let args = [
                    ColumnarValue::Array(Arc::new(left.clone())),
                    ColumnarValue::Array(Arc::new(right)),
                ];
                let error = overflow_json(
                    checked_add(&args, left.data_type(), EvalMode::Ansi).unwrap_err(),
                );
                assert_eq!(error["params"]["value1"], <$native>::MAX.to_string());
                assert_eq!(error["params"]["value2"], "2");

                let args = [
                    ColumnarValue::Array(Arc::new(left.slice(0, 2))),
                    ColumnarValue::Array(Arc::new(PrimitiveArray::<$ty>::from_iter_values([1, 1]))),
                ];
                let result = checked_add(&args, left.data_type(), EvalMode::Ansi)
                    .unwrap()
                    .into_array(2)
                    .unwrap();
                assert_eq!(
                    result.as_primitive::<$ty>(),
                    &PrimitiveArray::<$ty>::from_iter([None, Some(2)])
                );
            }};
        }
        check!(Int8Type, i8);
        check!(Int16Type, i16);
    }

    /// Checks every row of a try-mode result against exact `i128` arithmetic: the row is null
    /// when either operand is null or the exact result doesn't fit `T`.
    fn check_try_against_i128<T>(left: ColumnarValue, right: ColumnarValue, op: MathOp, len: usize)
    where
        T: ArrowPrimitiveType,
        T::Native: Into<i128> + TryFrom<i128>,
    {
        let args = [left, right];
        let result = checked_arithmetic_internal(&args, &T::DATA_TYPE, op, EvalMode::Try)
            .unwrap()
            .into_array(len)
            .unwrap();
        let result = result.as_primitive::<T>();
        assert_eq!(result.len(), len);
        let [l, r] = args.map(|a| a.into_array(len).unwrap());
        let (l, r) = (l.as_primitive::<T>(), r.as_primitive::<T>());
        for i in 0..len {
            let expected = l
                .is_valid(i)
                .then(|| l.value(i).into())
                .and_then(|a: i128| {
                    let b: i128 = r.is_valid(i).then(|| r.value(i).into())?;
                    let exact = match op {
                        MathOp::Add => a + b,
                        MathOp::Sub => a - b,
                        MathOp::Mul => a * b,
                        MathOp::Div => unreachable!(),
                    };
                    T::Native::try_from(exact).ok()
                });
            let actual = result.is_valid(i).then(|| result.value(i));
            assert_eq!(
                actual.map(Into::into),
                expected.map(Into::into),
                "{:?} {op:?} row {i}: {:?} and {:?}",
                T::DATA_TYPE,
                l.is_valid(i).then(|| l.value(i).into()),
                r.is_valid(i).then(|| r.value(i).into()),
            );
        }
    }

    fn native<T: ArrowPrimitiveType>(v: i128) -> T::Native
    where
        T::Native: TryFrom<i128>,
    {
        T::Native::try_from(v).ok().unwrap()
    }

    fn type_bounds<T: ArrowPrimitiveType>() -> (i128, i128) {
        let bits = 8 * std::mem::size_of::<T::Native>() as u32;
        (-(1i128 << (bits - 1)), (1i128 << (bits - 1)) - 1)
    }

    fn try_overflow_cases<T>(rng: &mut StdRng)
    where
        T: ArrowPrimitiveType,
        T::Native: Into<i128> + TryFrom<i128>,
    {
        let (min, max) = type_bounds::<T>();
        let scalar = |v: Option<i128>| {
            ColumnarValue::Scalar(
                ScalarValue::new_primitive::<T>(v.map(native::<T>), &T::DATA_TYPE).unwrap(),
            )
        };
        let array = |v: &[Option<i128>]| {
            ColumnarValue::Array(Arc::new(PrimitiveArray::<T>::from_iter(
                v.iter().map(|v| v.map(native::<T>)),
            )) as ArrayRef)
        };

        // Every pair of edge values, with no null mask, in each layout.
        let mut pool = vec![min, min + 1, -2, -1, 0, 1, 2, max - 1, max];
        pool.extend((0..7).map(|_| rng.random_range(min..=max)));
        let (ls, rs): (Vec<_>, Vec<_>) = pool
            .iter()
            .flat_map(|&a| pool.iter().map(move |&b| (Some(a), Some(b))))
            .unzip();
        let (ls, rs) = (array(&ls), array(&rs));
        let pool_array = array(&pool.iter().copied().map(Some).collect::<Vec<_>>());
        let n = pool.len();
        for op in [MathOp::Add, MathOp::Sub, MathOp::Mul] {
            check_try_against_i128::<T>(ls.clone(), rs.clone(), op, n * n);
            for &v in &pool {
                check_try_against_i128::<T>(scalar(Some(v)), pool_array.clone(), op, n);
                check_try_against_i128::<T>(pool_array.clone(), scalar(Some(v)), op, n);
                for &w in &pool {
                    check_try_against_i128::<T>(scalar(Some(v)), scalar(Some(w)), op, 1);
                }
            }
            // A null scalar makes every row null.
            check_try_against_i128::<T>(scalar(None), pool_array.clone(), op, n);
            check_try_against_i128::<T>(pool_array.clone(), scalar(None), op, n);
            check_try_against_i128::<T>(scalar(None), scalar(Some(1)), op, 1);
            let empty = array(&[]);
            check_try_against_i128::<T>(empty.clone(), empty.clone(), op, 0);
            check_try_against_i128::<T>(empty.clone(), scalar(Some(1)), op, 0);
            check_try_against_i128::<T>(scalar(Some(1)), empty.clone(), op, 0);
            check_try_against_i128::<T>(empty, scalar(None), op, 0);
        }

        // One overflowing row moved through a sliced batch of 300 rows, valid and null, in each
        // layout. The arrays hold small random values elsewhere. In the null case, the other null
        // slots hold a value that overflows too, so some batches overflow only under nulls.
        const LEN: usize = 300;
        const OFFSET: usize = 5;
        for op in [MathOp::Add, MathOp::Sub, MathOp::Mul] {
            // (left, right) pairs that overflow. The filler, in [-10, 10], doesn't overflow with
            // the scalar side of either pair.
            let (array_left, scalar_left) = match op {
                MathOp::Add => ((max, 1), (1, max)),
                MathOp::Sub => ((min, 1), (-2, max)),
                MathOp::Mul => ((max, 2), (2, max)),
                MathOp::Div => unreachable!(),
            };
            for k in 0..LEN {
                for null_row in [false, true] {
                    let side = |overflow: i128, rng: &mut StdRng| {
                        let mut values = Vec::with_capacity(LEN + OFFSET + 1);
                        let mut valid = Vec::with_capacity(LEN + OFFSET + 1);
                        for i in 0..LEN + OFFSET + 1 {
                            let null = null_row && (i == k + OFFSET || rng.random_bool(0.1));
                            values.push(if i == k + OFFSET || null {
                                overflow
                            } else {
                                rng.random_range(-10..=10)
                            });
                            valid.push(!null);
                        }
                        let array = PrimitiveArray::<T>::new(
                            values.into_iter().map(native::<T>).collect(),
                            Some(NullBuffer::from(valid)),
                        )
                        .slice(OFFSET, LEN);
                        ColumnarValue::Array(Arc::new(array) as ArrayRef)
                    };
                    let (a, b) = array_left;
                    let (l, r) = (side(a, rng), side(b, rng));
                    check_try_against_i128::<T>(l.clone(), r, op, LEN);
                    check_try_against_i128::<T>(l, scalar(Some(b)), op, LEN);
                    let (a, b) = scalar_left;
                    let r = side(b, rng);
                    check_try_against_i128::<T>(scalar(Some(a)), r, op, LEN);
                }
            }
        }
    }

    #[test]
    fn test_try_invalid_operands_error() {
        let int32 = |v: Vec<i32>| ColumnarValue::Array(Arc::new(Int32Array::from(v)) as ArrayRef);
        for op in [MathOp::Add, MathOp::Sub, MathOp::Mul] {
            let lengths = [int32(vec![1, 2]), int32(vec![1])];
            assert!(
                checked_arithmetic_internal(&lengths, &DataType::Int32, op, EvalMode::Try).is_err()
            );
            let types = [int32(vec![1]), int32(vec![2])];
            assert!(
                checked_arithmetic_internal(&types, &DataType::Int64, op, EvalMode::Try).is_err()
            );
        }
    }

    #[test]
    fn test_try_scalar_operands_return_scalar() {
        for (l, expected) in [(1, Some(3)), (i32::MAX, None)] {
            let args = [
                ColumnarValue::Scalar(ScalarValue::Int32(Some(l))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(2))),
            ];
            match checked_add(&args, &DataType::Int32, EvalMode::Try).unwrap() {
                ColumnarValue::Scalar(ScalarValue::Int32(v)) => assert_eq!(v, expected),
                other => panic!("expected an Int32 scalar, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_try_integer_arithmetic_matches_i128() {
        let mut rng = StdRng::seed_from_u64(42);
        try_overflow_cases::<Int8Type>(&mut rng);
        try_overflow_cases::<Int16Type>(&mut rng);
        try_overflow_cases::<Int32Type>(&mut rng);
        try_overflow_cases::<Int64Type>(&mut rng);
    }

    #[test]
    fn test_ansi_small_integer_null_and_empty_scalar_broadcasts() {
        for data_type in [DataType::Int8, DataType::Int16] {
            let null = ScalarValue::try_from(&data_type).unwrap();
            let max = if data_type == DataType::Int8 {
                ScalarValue::Int8(Some(i8::MAX))
            } else {
                ScalarValue::Int16(Some(i16::MAX))
            };
            for op in [MathOp::Add, MathOp::Sub, MathOp::Mul] {
                for args in [
                    [
                        ColumnarValue::Scalar(null.clone()),
                        ColumnarValue::Array(max.to_array_of_size(3).unwrap()),
                    ],
                    [
                        ColumnarValue::Array(max.to_array_of_size(3).unwrap()),
                        ColumnarValue::Scalar(null.clone()),
                    ],
                    [
                        ColumnarValue::Scalar(max.clone()),
                        ColumnarValue::Array(max.to_array_of_size(0).unwrap()),
                    ],
                    [
                        ColumnarValue::Array(max.to_array_of_size(0).unwrap()),
                        ColumnarValue::Scalar(max.clone()),
                    ],
                    [
                        ColumnarValue::Scalar(null.clone()),
                        ColumnarValue::Scalar(max.clone()),
                    ],
                ] {
                    let result =
                        checked_arithmetic_internal(&args, &data_type, op, EvalMode::Ansi).unwrap();
                    match result {
                        ColumnarValue::Array(array) => assert_eq!(array.len(), array.null_count()),
                        ColumnarValue::Scalar(value) => assert!(value.is_null()),
                    }
                }
            }
        }
    }
}
