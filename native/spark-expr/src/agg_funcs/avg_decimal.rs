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

use arrow::array::{
    builder::PrimitiveBuilder,
    cast::AsArray,
    types::{Decimal128Type, Decimal256Type, DecimalType, Int64Type},
    Array, ArrayRef, Decimal128Array, Int64Array, PrimitiveArray,
};
use arrow::datatypes::{i256, DataType, Field, FieldRef};
use arrow::{array::BooleanBufferBuilder, buffer::NullBuffer, compute::sum};
use datafusion::common::{not_impl_err, Result, ScalarValue};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, ReversedUDAF, Signature,
};
use datafusion::physical_expr::expressions::format_state_name;
use std::sync::Arc;

use super::collect::filter_to_nulls;
use crate::utils::{build_bool_state, unlikely, Decimal128Bounds};
use crate::{decimal_sum_overflow_error, EvalMode, SparkErrorWithContext};
use arrow::array::ArrowNativeTypeOp;
use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DECIMAL128_MAX_SCALE, DECIMAL256_MAX_PRECISION,
    MAX_DECIMAL128_FOR_EACH_PRECISION, MIN_DECIMAL128_FOR_EACH_PRECISION,
};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::Volatility::Immutable;
use num::{integer::div_ceil, Integer};
use DataType::*;

fn avg_return_type(_name: &str, data_type: &DataType) -> Result<DataType> {
    match data_type {
        Decimal128(precision, scale) => {
            // In the spark, the result type is DECIMAL(min(38,precision+4), min(38,scale+4)).
            // Ref: https://github.com/apache/spark/blob/fcf636d9eb8d645c24be3db2d599aba2d7e2955a/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/aggregate/Average.scala#L66
            let new_precision = DECIMAL128_MAX_PRECISION.min(*precision + 4);
            let new_scale = DECIMAL128_MAX_SCALE.min(*scale + 4);
            Ok(Decimal128(new_precision, new_scale))
        }
        _ => not_impl_err!("Avg return type for {data_type}"),
    }
}

/// AVG aggregate expression
#[derive(Debug, Clone)]
pub struct AvgDecimal {
    signature: Signature,
    sum_data_type: DataType,
    result_data_type: DataType,
    eval_mode: EvalMode,
    expr_id: Option<u64>,
    registry: Arc<crate::QueryContextMap>,
}

// Manually implement PartialEq, Eq, and Hash excluding the registry field
impl PartialEq for AvgDecimal {
    fn eq(&self, other: &Self) -> bool {
        self.sum_data_type == other.sum_data_type
            && self.result_data_type == other.result_data_type
            && self.eval_mode == other.eval_mode
            && self.expr_id == other.expr_id
    }
}

impl Eq for AvgDecimal {}

impl std::hash::Hash for AvgDecimal {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.sum_data_type.hash(state);
        self.result_data_type.hash(state);
        self.eval_mode.hash(state);
        self.expr_id.hash(state);
    }
}

impl AvgDecimal {
    /// Create a new AVG aggregate function
    pub fn new(
        result_type: DataType,
        sum_type: DataType,
        eval_mode: EvalMode,
        expr_id: Option<u64>,
        registry: Arc<crate::QueryContextMap>,
    ) -> Self {
        Self {
            signature: Signature::user_defined(Immutable),
            result_data_type: result_type,
            sum_data_type: sum_type,
            eval_mode,
            expr_id,
            registry,
        }
    }
}

impl AggregateUDFImpl for AvgDecimal {
    fn accumulator(&self, _acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        match (&self.sum_data_type, &self.result_data_type) {
            (Decimal128(sum_precision, sum_scale), Decimal128(target_precision, target_scale)) => {
                Ok(Box::new(AvgDecimalAccumulator::new(
                    *sum_scale,
                    *sum_precision,
                    *target_precision,
                    *target_scale,
                    self.eval_mode,
                    self.expr_id,
                    Arc::clone(&self.registry),
                )))
            }
            _ => not_impl_err!(
                "AvgDecimalAccumulator for ({} --> {})",
                self.sum_data_type,
                self.result_data_type
            ),
        }
    }

    fn state_fields(&self, _args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Arc::new(Field::new(
                format_state_name(self.name(), "sum"),
                self.sum_data_type.clone(),
                true,
            )),
            Arc::new(Field::new(
                format_state_name(self.name(), "count"),
                DataType::Int64,
                true,
            )),
        ])
    }

    fn name(&self) -> &str {
        "avg"
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        _args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        // instantiate specialized accumulator based for the type
        match (&self.sum_data_type, &self.result_data_type) {
            (Decimal128(sum_precision, sum_scale), Decimal128(target_precision, target_scale)) => {
                Ok(Box::new(AvgDecimalGroupsAccumulator::new(
                    &self.result_data_type,
                    &self.sum_data_type,
                    *target_precision,
                    *target_scale,
                    *sum_precision,
                    *sum_scale,
                    self.eval_mode,
                    self.expr_id,
                    Arc::clone(&self.registry),
                )))
            }
            _ => not_impl_err!(
                "AvgDecimalGroupsAccumulator for ({} --> {})",
                self.sum_data_type,
                self.result_data_type
            ),
        }
    }

    fn default_value(&self, _data_type: &DataType) -> Result<ScalarValue> {
        match &self.result_data_type {
            Decimal128(target_precision, target_scale) => Ok(ScalarValue::Decimal128(
                None,
                *target_precision,
                *target_scale,
            )),
            _ => not_impl_err!(
                "The result_data_type of AvgDecimal should be Decimal128 but got{}",
                self.result_data_type
            ),
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        avg_return_type(self.name(), &arg_types[0])
    }

    fn is_nullable(&self) -> bool {
        // In Spark, Sum.nullable and Average.nullable both return true irrespective of ANSI mode.
        // AvgDecimal is always nullable because overflows can cause null values.
        true
    }
}

/// An accumulator to compute the average for decimals
#[derive(Debug)]
struct AvgDecimalAccumulator {
    /// Some(0) with a zero count is empty; None is a sticky overflow marker.
    sum: Option<i128>,
    count: i64,
    sum_scale: i8,
    sum_precision: u8,
    target_precision: u8,
    target_scale: i8,
    eval_mode: EvalMode,
    expr_id: Option<u64>,
    registry: Arc<crate::QueryContextMap>,
}

impl AvgDecimalAccumulator {
    pub fn new(
        sum_scale: i8,
        sum_precision: u8,
        target_precision: u8,
        target_scale: i8,
        eval_mode: EvalMode,
        expr_id: Option<u64>,
        registry: Arc<crate::QueryContextMap>,
    ) -> Self {
        Self {
            sum: Some(0),
            count: 0,
            sum_scale,
            sum_precision,
            target_precision,
            target_scale,
            eval_mode,
            expr_id,
            registry,
        }
    }

    /// Wrap a SparkError with QueryContext if expr_id is available
    fn wrap_error_with_context(
        &self,
        error: crate::SparkError,
    ) -> datafusion::common::DataFusionError {
        if let Some(expr_id) = self.expr_id {
            if let Some(query_ctx) = self.registry.get(expr_id) {
                let wrapped = SparkErrorWithContext::with_context(error, query_ctx);
                return datafusion::common::DataFusionError::External(Box::new(wrapped));
            }
        }
        datafusion::common::DataFusionError::from(error)
    }
}

impl Accumulator for AvgDecimalAccumulator {
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Decimal128(self.sum, self.sum_precision, self.sum_scale),
            ScalarValue::from(self.count),
        ])
    }

    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.sum.is_none() {
            return Ok(());
        }
        for value in values[0].as_primitive::<Decimal128Type>().iter().flatten() {
            self.sum = self
                .sum
                .and_then(|sum| sum.checked_add(value))
                .filter(|sum| Decimal128Type::is_valid_decimal_precision(*sum, self.sum_precision));
            self.count += 1;
        }
        Ok(())
    }

    /// Merge partial sum/count arrays, preserving null sums as overflow markers.
    /// Empty partials carry zero sums; grouped overflow may also carry a null count.
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let partial_sums = states[0].as_primitive::<Decimal128Type>();
        let partial_counts = states[1].as_primitive::<Int64Type>();
        self.count += sum(partial_counts).unwrap_or_default();

        if partial_sums.null_count() > 0 {
            self.sum = None;
        } else {
            self.sum = self
                .sum
                .and_then(|value| value.checked_add(sum(partial_sums).unwrap_or_default()))
                .filter(|value| {
                    Decimal128Type::is_valid_decimal_precision(*value, self.sum_precision)
                });
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.sum.is_none() && self.eval_mode == EvalMode::Ansi {
            let error = decimal_sum_overflow_error("avg");
            return Err(self.wrap_error_with_context(error));
        }
        if self.count == 0 {
            return Ok(ScalarValue::Decimal128(
                None,
                self.target_precision,
                self.target_scale,
            ));
        }

        let scaler = 10_i128.pow(self.target_scale.saturating_sub(self.sum_scale) as u32);
        let target_min = MIN_DECIMAL128_FOR_EACH_PRECISION[self.target_precision as usize];
        let target_max = MAX_DECIMAL128_FOR_EACH_PRECISION[self.target_precision as usize];
        let result = match self.sum {
            Some(sum) => match avg(sum, self.count as i128, target_min, target_max, scaler) {
                Ok(value) => Some(value),
                Err(value) if self.eval_mode == EvalMode::Ansi => {
                    return Err(self.wrap_error_with_context(avg_result_overflow_error(
                        value,
                        self.target_precision,
                        self.target_scale,
                    )));
                }
                Err(_) => None,
            },
            None => None,
        };
        Ok(ScalarValue::Decimal128(
            result,
            self.target_precision,
            self.target_scale,
        ))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

#[derive(Debug)]
struct AvgDecimalGroupsAccumulator {
    /// Tracks if the value is null
    is_not_null: BooleanBufferBuilder,

    /// The type of the avg return type
    return_data_type: DataType,
    target_precision: u8,
    target_scale: i8,

    /// Count per group (use i64 to make Int64Array)
    counts: Vec<i64>,

    /// Sums per group, stored as i128
    sums: Vec<i128>,

    /// The type of the sum
    sum_data_type: DataType,
    /// The values a sum holds. Its precision is input_precision + 10 to be consistent with Spark
    sum_bounds: Decimal128Bounds,
    sum_scale: i8,

    /// Evaluation mode for error handling
    eval_mode: EvalMode,
    /// Optional expression ID for query context lookup during error creation
    expr_id: Option<u64>,
    /// Session-scoped query context registry for error reporting
    registry: Arc<crate::QueryContextMap>,
}

impl AvgDecimalGroupsAccumulator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        return_data_type: &DataType,
        sum_data_type: &DataType,
        target_precision: u8,
        target_scale: i8,
        sum_precision: u8,
        sum_scale: i8,
        eval_mode: EvalMode,
        expr_id: Option<u64>,
        registry: Arc<crate::QueryContextMap>,
    ) -> Self {
        Self {
            is_not_null: BooleanBufferBuilder::new(0),
            return_data_type: return_data_type.clone(),
            target_precision,
            target_scale,
            sum_data_type: sum_data_type.clone(),
            sum_bounds: Decimal128Bounds::new(sum_precision),
            sum_scale,
            counts: vec![],
            sums: vec![],
            eval_mode,
            expr_id,
            registry,
        }
    }

    /// Wrap a SparkError with QueryContext if expr_id is available
    fn wrap_error_with_context(
        &self,
        error: crate::SparkError,
    ) -> datafusion::common::DataFusionError {
        if let Some(expr_id) = self.expr_id {
            if let Some(query_ctx) = self.registry.get(expr_id) {
                let wrapped = SparkErrorWithContext::with_context(error, query_ctx);
                return datafusion::common::DataFusionError::External(Box::new(wrapped));
            }
        }
        datafusion::common::DataFusionError::from(error)
    }

    #[inline]
    fn update_single(&mut self, group_index: usize, value: i128) {
        let (new_sum, is_overflow) = self.sums[group_index].overflowing_add(value);
        self.counts[group_index] += 1;
        self.sums[group_index] = new_sum;

        if unlikely(is_overflow || !self.sum_bounds.contains(new_sum)) {
            // Overflow: set to null. Error will be thrown during evaluate in ANSI mode.
            // This matches Spark's DecimalAddNoOverflowCheck behavior.
            self.is_not_null.set_bit(group_index, false);
        }
    }
}

fn ensure_bit_capacity(builder: &mut BooleanBufferBuilder, capacity: usize) {
    if builder.len() < capacity {
        let additional = capacity - builder.len();
        builder.append_n(additional, true);
    }
}

impl GroupsAccumulator for AvgDecimalGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&arrow::array::BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        assert_eq!(values.len(), 1, "single argument to update_batch");
        let values = values[0].as_primitive::<Decimal128Type>();
        let data = values.values();

        // increment counts, update sums
        self.counts.resize(total_num_groups, 0);
        self.sums.resize(total_num_groups, 0);
        ensure_bit_capacity(&mut self.is_not_null, total_num_groups);

        let iter = group_indices.iter().zip(data.iter());
        if opt_filter.is_none() && values.null_count() == 0 {
            for (&group_index, &value) in iter {
                self.update_single(group_index, value);
            }
        } else {
            for (idx, (&group_index, &value)) in iter.enumerate() {
                if let Some(f) = opt_filter {
                    if !f.is_valid(idx) || !f.value(idx) {
                        continue;
                    }
                }
                if values.is_null(idx) {
                    continue;
                }
                self.update_single(group_index, value);
            }
        }
        Ok(())
    }

    /// Merge parallel sum/count arrays into the indexed groups. Sum nulls also cover
    /// null counts: native state shares their validity buffer and Spark counts are valid.
    /// Keep overflow in the group state and defer ANSI errors until evaluation.
    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        assert_eq!(values.len(), 2, "two arguments to merge_batch");
        // first batch is partial sums, second is counts
        let partial_sums = values[0].as_primitive::<Decimal128Type>();
        let partial_counts = values[1].as_primitive::<Int64Type>();
        // update counts with partial counts
        self.counts.resize(total_num_groups, 0);
        let iter1 = group_indices.iter().zip(partial_counts.values().iter());
        for (&group_index, &partial_count) in iter1 {
            self.counts[group_index] += partial_count;
        }

        // update sums
        self.sums.resize(total_num_groups, 0);
        // Ensure bit capacity BEFORE setting any bits
        ensure_bit_capacity(&mut self.is_not_null, total_num_groups);

        let iter2 = group_indices.iter().zip(partial_sums.values().iter());
        for (idx, (&group_index, &new_value)) in iter2.enumerate() {
            // Check if partial sum is null (indicates overflow in that partition)
            if partial_sums.is_null(idx) {
                self.is_not_null.set_bit(group_index, false);
                continue;
            }

            let sum = self.sums[group_index];
            let (new_sum, is_overflow) = sum.overflowing_add(new_value);

            if is_overflow || !self.sum_bounds.contains(new_sum) {
                // Preserve overflow in intermediate/spilled state without throwing. Like
                // Spark's decimal AVG, report ANSI overflow only when evaluate emits the
                // affected group; a prefix emission may not need this group yet.
                self.is_not_null.set_bit(group_index, false);
            } else {
                self.sums[group_index] = new_sum;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let nulls = build_bool_state(&mut self.is_not_null, &emit_to);
        let counts = emit_to.take_needed(&mut self.counts);
        let sums = emit_to.take_needed(&mut self.sums);

        let mut builder = PrimitiveBuilder::<Decimal128Type>::with_capacity(sums.len())
            .with_data_type(self.return_data_type.clone());
        let iter = sums.into_iter().zip(counts);

        let scaler = 10_i128.pow(self.target_scale.saturating_sub(self.sum_scale) as u32);
        let target_min = MIN_DECIMAL128_FOR_EACH_PRECISION[self.target_precision as usize];
        let target_max = MAX_DECIMAL128_FOR_EACH_PRECISION[self.target_precision as usize];

        for (is_not_null, (sum, count)) in nulls.into_iter().zip(iter) {
            // A null state marks overflow even if a shuffle zeroed its null count
            // payload. Empty/all-null groups keep valid zero buffers instead.
            if !is_not_null && self.eval_mode == EvalMode::Ansi {
                let error = decimal_sum_overflow_error("avg");
                return Err(self.wrap_error_with_context(error));
            }

            if !is_not_null || count == 0 {
                builder.append_null();
                continue;
            }

            match avg(sum, count as i128, target_min, target_max, scaler) {
                Ok(value) => builder.append_value(value),
                Err(value) if self.eval_mode == EvalMode::Ansi => {
                    return Err(self.wrap_error_with_context(avg_result_overflow_error(
                        value,
                        self.target_precision,
                        self.target_scale,
                    )));
                }
                Err(_) => builder.append_null(),
            }
        }
        let array: PrimitiveArray<Decimal128Type> = builder.finish();

        Ok(Arc::new(array))
    }

    // return arrays for sums and counts
    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let nulls = build_bool_state(&mut self.is_not_null, &emit_to);
        let nulls = Some(NullBuffer::new(nulls));

        let counts = emit_to.take_needed(&mut self.counts);
        let counts = Int64Array::new(counts.into(), nulls.clone());

        let sums = emit_to.take_needed(&mut self.sums);
        let sums =
            Decimal128Array::new(sums.into(), nulls).with_data_type(self.sum_data_type.clone());

        Ok(vec![
            Arc::new(sums) as ArrayRef,
            Arc::new(counts) as ArrayRef,
        ])
    }

    /// Each row's own partial state, as `state` emits it for a group holding only that row: the
    /// value and a count of one, or a zero sum and count for a null or filtered-out row. A value
    /// outside the sum's precision is an overflow, which nulls its sum and count.
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&arrow::array::BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = values[0].as_primitive::<Decimal128Type>();
        let filter_nulls = opt_filter.map(filter_to_nulls);
        let included = NullBuffer::union(filter_nulls.as_ref(), values.nulls());

        let mut sums = Vec::with_capacity(values.len());
        let mut counts = Vec::with_capacity(values.len());
        let mut is_not_null = BooleanBufferBuilder::new(values.len());
        for (idx, &value) in values.values().iter().enumerate() {
            if included
                .as_ref()
                .is_some_and(|included| included.is_null(idx))
            {
                sums.push(0);
                counts.push(0);
                is_not_null.append(true);
            } else {
                sums.push(value);
                counts.push(1);
                is_not_null.append(self.sum_bounds.contains(value));
            }
        }

        let nulls = Some(NullBuffer::new(is_not_null.finish()));
        let sums = Decimal128Array::new(sums.into(), nulls.clone())
            .with_data_type(self.sum_data_type.clone());
        Ok(vec![
            Arc::new(sums) as ArrayRef,
            Arc::new(Int64Array::new(counts.into(), nulls)) as ArrayRef,
        ])
    }

    fn size(&self) -> usize {
        self.counts.capacity() * std::mem::size_of::<i64>()
            + self.sums.capacity() * std::mem::size_of::<i128>()
    }
}

/// Returns the `sum`/`count` as a i128 Decimal128 with
/// target_scale and target_precision, returning the rounded wide value on overflow.
///
/// * sum: The total sum value stored as Decimal128 with sum_scale
/// * count: total count, stored as a i128 (*NOT* a Decimal128 value)
/// * target_min: The minimum output value possible to represent with the target precision
/// * target_max: The maximum output value possible to represent with the target precision
/// * scaler: scale factor for avg
#[inline(always)]
fn avg(
    sum: i128,
    count: i128,
    target_min: i128,
    target_max: i128,
    scaler: i128,
) -> std::result::Result<i128, i256> {
    // The scaled numerator can exceed i128 while both the sum and final average fit.
    // Use the inexpensive path when it fits, and widen only that intermediate otherwise.
    let rounded = if let Some(value) = sum.checked_mul(scaler) {
        let (div, rem) = value.div_rem(&count);
        let half = div_ceil(count, 2);
        let rounded = match value >= 0 {
            true if rem >= half => div.add_wrapping(1),
            false if rem <= half.neg_wrapping() => div.sub_wrapping(1),
            _ => div,
        };
        i256::from_i128(rounded)
    } else {
        // A Decimal128 numerator times the Decimal128 scale factor fits within i256.
        let value = i256::from_i128(sum) * i256::from_i128(scaler);
        let divisor = i256::from_i128(count);
        let (div, rem) = (value / divisor, value % divisor);
        let half = i256::from_i128(div_ceil(count, 2));
        if rem >= half {
            div + i256::ONE
        } else if rem <= -half {
            div - i256::ONE
        } else {
            div
        }
    };
    if rounded >= i256::from_i128(target_min) && rounded <= i256::from_i128(target_max) {
        Ok(rounded.to_i128().expect("bounded Decimal128 average"))
    } else {
        Err(rounded)
    }
}

fn avg_result_overflow_error(value: i256, precision: u8, scale: i8) -> crate::SparkError {
    crate::SparkError::NumericValueOutOfRange {
        value: Decimal256Type::format_decimal(value, DECIMAL256_MAX_PRECISION, scale),
        precision,
        scale,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::BooleanArray;

    fn accumulator(mode: EvalMode) -> AvgDecimalAccumulator {
        AvgDecimalAccumulator::new(
            38,
            38,
            38,
            38,
            mode,
            None,
            crate::create_query_context_map(),
        )
    }

    #[test]
    fn decimal_average_scales_widely_and_reports_result_overflow() -> Result<()> {
        for mode in [EvalMode::Legacy, EvalMode::Try, EvalMode::Ansi] {
            for sign in [-1_i128, 1] {
                for (value, count, expected) in [
                    (9 * 10_i128.pow(33), 2, Some(sign * 9 * 10_i128.pow(37))),
                    (10_i128.pow(35), 1, None),
                ] {
                    let values: ArrayRef = Arc::new(
                        Decimal128Array::from(vec![sign * value; count])
                            .with_precision_and_scale(38, 18)?,
                    );
                    let mut scalar = AvgDecimalAccumulator::new(
                        18,
                        38,
                        38,
                        22,
                        mode,
                        None,
                        crate::create_query_context_map(),
                    );
                    scalar.update_batch(&[Arc::clone(&values)])?;
                    let mut grouped = AvgDecimalGroupsAccumulator::new(
                        &DataType::Decimal128(38, 22),
                        &DataType::Decimal128(38, 18),
                        38,
                        22,
                        38,
                        18,
                        mode,
                        None,
                        crate::create_query_context_map(),
                    );
                    grouped.update_batch(&[values], &vec![0; count], None, 1)?;
                    let scalar_result = scalar.evaluate();
                    let grouped_result = grouped.evaluate(EmitTo::All);
                    if expected.is_none() && mode == EvalMode::Ansi {
                        for error in [scalar_result.unwrap_err(), grouped_result.unwrap_err()] {
                            assert!(
                                error.to_string().contains("NUMERIC_VALUE_OUT_OF_RANGE"),
                                "{error}"
                            );
                        }
                    } else {
                        assert_eq!(scalar_result?, ScalarValue::Decimal128(expected, 38, 22));
                        assert_eq!(
                            grouped_result?
                                .as_primitive::<Decimal128Type>()
                                .iter()
                                .collect::<Vec<_>>(),
                            vec![expected]
                        );
                    }
                }
            }
        }
        // HALF_UP rounding must agree for positive and negative values on the widened path.
        let sum = 2 * 10_i128.pow(34) + 2;
        let min = MIN_DECIMAL128_FOR_EACH_PRECISION[38];
        let max = MAX_DECIMAL128_FOR_EACH_PRECISION[38];
        let expected = 5 * 10_i128.pow(33) + 1;
        assert_eq!(avg(sum, 40_000, min, max, 10_000), Ok(expected));
        assert_eq!(avg(-sum, 40_000, min, max, 10_000), Ok(-expected));
        Ok(())
    }

    #[test]
    fn empty_partial_state_matches_spark() -> Result<()> {
        let mut partial = accumulator(EvalMode::Ansi);
        let empty = vec![
            ScalarValue::Decimal128(Some(0), 38, 38),
            ScalarValue::Int64(Some(0)),
        ];
        assert_eq!(partial.state()?, empty);
        let values = Decimal128Array::from(vec![None, None]).with_precision_and_scale(38, 38)?;
        partial.update_batch(&[Arc::new(values)])?;
        assert_eq!(partial.state()?, empty);

        let state = partial
            .state()?
            .into_iter()
            .map(|value| value.to_array_of_size(1))
            .collect::<Result<Vec<_>>>()?;
        let mut final_acc = accumulator(EvalMode::Ansi);
        final_acc.merge_batch(&state)?;
        assert_eq!(final_acc.evaluate()?, ScalarValue::Decimal128(None, 38, 38));

        let values = Decimal128Array::from(vec![Some(100), None, Some(300)])
            .with_precision_and_scale(38, 38)?;
        final_acc.update_batch(&[Arc::new(values)])?;
        final_acc.merge_batch(&state)?;
        assert_eq!(
            final_acc.evaluate()?,
            ScalarValue::Decimal128(Some(200), 38, 38)
        );
        Ok(())
    }

    #[test]
    fn scalar_overflow_stays_null() -> Result<()> {
        for mode in [EvalMode::Ansi, EvalMode::Legacy] {
            let max = 10_i128.pow(38) - 1;
            let mut updated = accumulator(mode);
            // A cancelling value cannot revive a sum that already overflowed.
            let values =
                Decimal128Array::from(vec![max, max, -max]).with_precision_and_scale(38, 38)?;
            updated.update_batch(&[Arc::new(values)])?;

            let mut merged = accumulator(mode);
            let sums = Decimal128Array::from(vec![6 * 10_i128.pow(37); 2])
                .with_precision_and_scale(38, 38)?;
            merged.merge_batch(&[Arc::new(sums), Arc::new(Int64Array::from(vec![1, 1]))])?;
            for mut acc in [updated, merged] {
                assert_eq!(acc.state()?[0], ScalarValue::Decimal128(None, 38, 38));
                if mode == EvalMode::Ansi {
                    let error = acc.evaluate().unwrap_err().to_string();
                    assert!(error.contains("ARITHMETIC_OVERFLOW"), "{error}");
                } else {
                    assert_eq!(acc.evaluate()?, ScalarValue::Decimal128(None, 38, 38));
                }
            }
        }
        Ok(())
    }

    /// Grouped merge overflow survives a shuffle that zeroes null count payloads and
    /// later updates. ANSI evaluation fails only when the affected group is emitted.
    #[test]
    fn grouped_merge_overflow_survives_roundtrip() -> Result<()> {
        for mode in [EvalMode::Ansi, EvalMode::Legacy] {
            let new_acc = || {
                AvgDecimalGroupsAccumulator::new(
                    &DataType::Decimal128(38, 38),
                    &DataType::Decimal128(38, 38),
                    38,
                    38,
                    38,
                    38,
                    mode,
                    None,
                    crate::create_query_context_map(),
                )
            };
            let mut partial = new_acc();
            let large = 6 * 10_i128.pow(37);
            // Group 0 is empty, group 1 is valid, and group 2 overflows during merge.
            let sums = Decimal128Array::from(vec![0, 100, large, large])
                .with_precision_and_scale(38, 38)?;
            partial.merge_batch(
                &[Arc::new(sums), Arc::new(Int64Array::from(vec![0, 1, 1, 1]))],
                &[0, 1, 2, 2],
                3,
            )?;
            let state = partial.state(EmitTo::All)?;
            // Rebuilding logical values models a shuffle: null payloads become zero.
            let sums = state[0]
                .as_primitive::<Decimal128Type>()
                .iter()
                .collect::<Decimal128Array>()
                .with_precision_and_scale(38, 38)?;
            let counts = state[1]
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Int64Array>();
            assert!(sums.is_null(2));
            assert!(counts.is_null(2));
            assert_eq!(counts.value(2), 0);
            let state: Vec<ArrayRef> = vec![Arc::new(sums), Arc::new(counts)];

            // A scalar final also treats a null sum/count as overflow, not empty input.
            let mut scalar = accumulator(mode);
            scalar.merge_batch(&[state[0].slice(2, 1), state[1].slice(2, 1)])?;
            assert_eq!(scalar.state()?[0], ScalarValue::Decimal128(None, 38, 38));
            if mode == EvalMode::Ansi {
                let error = scalar.evaluate().unwrap_err().to_string();
                assert!(error.contains("ARITHMETIC_OVERFLOW"), "{error}");
            } else {
                assert_eq!(scalar.evaluate()?, ScalarValue::Decimal128(None, 38, 38));
            }

            let mut final_acc = new_acc();
            final_acc.merge_batch(&state, &[0, 1, 2], 3)?;
            let prefix = final_acc.evaluate(EmitTo::First(2))?;
            assert_eq!(
                prefix
                    .as_primitive::<Decimal128Type>()
                    .iter()
                    .collect::<Vec<_>>(),
                vec![None, Some(100)]
            );
            // Prefix emission shifts the overflowing group to index 0.
            let values = Decimal128Array::from(vec![-large]).with_precision_and_scale(38, 38)?;
            final_acc.update_batch(&[Arc::new(values)], &[0], None, 1)?;
            if mode == EvalMode::Ansi {
                let error = final_acc.evaluate(EmitTo::All).unwrap_err().to_string();
                assert!(error.contains("ARITHMETIC_OVERFLOW"), "{error}");
            } else {
                let result = final_acc.evaluate(EmitTo::All)?;
                assert_eq!(result.len(), 1);
                assert!(result.is_null(0));
            }
        }
        Ok(())
    }

    #[test]
    fn grouped_latches_at_the_sum_precision_below_38() -> Result<()> {
        // A DECIMAL(15,2) input sums as DECIMAL(25,2) and averages as DECIMAL(19,6), so a latch
        // that used the result precision would also null group 0.
        let max = 10_i128.pow(25) - 1;
        let new_acc = || {
            AvgDecimalGroupsAccumulator::new(
                &DataType::Decimal128(19, 6),
                &DataType::Decimal128(25, 2),
                19,
                6,
                25,
                2,
                EvalMode::Legacy,
                None,
                crate::create_query_context_map(),
            )
        };
        let sums = || Decimal128Array::from(vec![max, max, 1]).with_precision_and_scale(25, 2);
        let mut updated = new_acc();
        updated.update_batch(&[Arc::new(sums()?)], &[0, 1, 1], None, 2)?;
        let mut merged = new_acc();
        merged.merge_batch(
            &[Arc::new(sums()?), Arc::new(Int64Array::from(vec![1; 3]))],
            &[0, 1, 1],
            2,
        )?;
        for mut acc in [updated, merged] {
            let state = acc.state(EmitTo::All)?;
            let sums = state[0].as_primitive::<Decimal128Type>();
            assert_eq!(sums.iter().collect::<Vec<_>>(), vec![Some(max), None]);
        }
        Ok(())
    }

    #[test]
    fn convert_to_state_matches_one_row_groups() -> Result<()> {
        // Input decimal(5, 2) with a sum of decimal(5, 2), so 1000.00 is past the sum's precision.
        let new_accumulator = || {
            AvgDecimalGroupsAccumulator::new(
                &DataType::Decimal128(9, 6),
                &DataType::Decimal128(5, 2),
                9,
                6,
                5,
                2,
                EvalMode::Legacy,
                None,
                crate::create_query_context_map(),
            )
        };
        let check = |values: &Decimal128Array, filter: Option<&BooleanArray>| -> Result<()> {
            let values: ArrayRef = Arc::new(values.clone());
            let converted = new_accumulator().convert_to_state(&[Arc::clone(&values)], filter)?;
            let groups: Vec<usize> = (0..values.len()).collect();
            let mut grouped = new_accumulator();
            grouped.update_batch(&[values], &groups, filter, groups.len())?;
            assert_eq!(converted, grouped.state(EmitTo::All)?);
            Ok(())
        };

        let values = Decimal128Array::from(vec![
            Some(150),
            None,
            Some(-200),
            Some(100_000),
            Some(99_999),
            None,
        ])
        .with_precision_and_scale(5, 2)?;
        let no_nulls =
            Decimal128Array::from(vec![150, -200, 400, 99_999]).with_precision_and_scale(5, 2)?;
        // A null predicate, as `FILTER (WHERE d > 1)` gives where `d` is null, excludes its row.
        let filter = BooleanArray::from(vec![
            Some(true),
            Some(true),
            None,
            Some(false),
            Some(true),
            Some(true),
        ]);

        for values in [&values, &no_nulls] {
            check(values, None)?;
            check(values, Some(&filter.slice(0, values.len())))?;
        }
        // Inputs and filters whose buffers start at an offset.
        check(&values.slice(1, 4), None)?;
        check(&values.slice(1, 4), Some(&filter.slice(2, 4)))?;
        check(&no_nulls.slice(1, 3), Some(&filter.slice(1, 3)))?;
        Ok(())
    }
}
