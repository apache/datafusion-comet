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

use crate::SparkError;
use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, FieldRef, Int32Type};
use arrow::error::ArrowError;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_spark::function::bitwise::bit_get::SparkBitGet as DataFusionBitGet;

/// `bit_get` from datafusion-spark, with its out-of-range error replaced by Spark's.
#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub struct SparkBitGet {
    inner: DataFusionBitGet,
}

impl ScalarUDFImpl for SparkBitGet {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let inputs = args.args.clone();
        self.inner.invoke_with_args(args).map_err(|error| {
            // The kernel reports a bad position as an untyped compute error.
            if !matches!(&error, DataFusionError::ArrowError(e, _) if matches!(**e, ArrowError::ComputeError(_)))
            {
                return error;
            }
            match out_of_range_position(&inputs) {
                Some((position, bit_width)) => SparkError::BitPositionOutOfRange {
                    position,
                    bit_width,
                }
                .into(),
                None => error,
            }
        })
    }
}

/// Finds the position and bit width of the first row Spark would reject. Spark checks the position
/// only when both inputs are non-null.
fn out_of_range_position(inputs: &[ColumnarValue]) -> Option<(i32, i32)> {
    let arrays = ColumnarValue::values_to_arrays(inputs).ok()?;
    let [value, position] = arrays.as_slice() else {
        return None;
    };
    let bit_width = (value.data_type().primitive_width()? * 8) as i32;
    position
        .as_primitive_opt::<Int32Type>()?
        .iter()
        .enumerate()
        .filter(|(row, _)| value.is_valid(*row))
        .find_map(|(_, position)| position.filter(|p| !(0..bit_width).contains(p)))
        .map(|position| (position, bit_width))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Float32Array, Int32Array, Int8Array};
    use arrow::datatypes::Field;
    use datafusion::common::ScalarValue;
    use datafusion::config::ConfigOptions;
    use std::sync::Arc;

    fn bit_get(value: ColumnarValue, position: ColumnarValue, rows: usize) -> Result<ArrayRef> {
        let args = vec![value, position];
        let arg_fields = args
            .iter()
            .map(|arg| Arc::new(Field::new("arg", arg.data_type(), true)))
            .collect();
        SparkBitGet::default()
            .invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields,
                number_rows: rows,
                return_field: Arc::new(Field::new("bit_get", DataType::Int8, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .into_array(rows)
    }

    fn array(array: impl Array + 'static) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(array))
    }

    fn rejected_position(result: Result<ArrayRef>) -> (i32, i32) {
        match result.unwrap_err() {
            DataFusionError::External(e) => match e.downcast_ref::<SparkError>() {
                Some(SparkError::BitPositionOutOfRange {
                    position,
                    bit_width,
                }) => (*position, *bit_width),
                other => panic!("unexpected error: {other:?}"),
            },
            other => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn reports_the_first_non_null_out_of_range_row() {
        let values = Int32Array::from(vec![Some(1), None, Some(1), Some(1), Some(1)]);
        let positions = Int32Array::from(vec![Some(31), Some(99), None, Some(-30), Some(32)]);
        let result = bit_get(array(values), array(positions), 5);
        assert_eq!(rejected_position(result), (-30, 32));
    }

    #[test]
    fn reports_a_scalar_position_with_the_width_of_the_value() {
        let position = ColumnarValue::Scalar(ScalarValue::Int32(Some(8)));
        let result = bit_get(array(Int8Array::from(vec![None, Some(1)])), position, 2);
        assert_eq!(rejected_position(result), (8, 8));
    }

    #[test]
    fn ignores_an_out_of_range_position_when_the_value_is_null() {
        let values = Int32Array::from(vec![None, Some(2)]);
        let positions = Int32Array::from(vec![99, 1]);
        let result = bit_get(array(values), array(positions), 2).unwrap();
        assert_eq!(result.as_ref(), &Int8Array::from(vec![None, Some(1)]));
    }

    #[test]
    fn keeps_other_errors() {
        let result = bit_get(
            array(Float32Array::from(vec![1.0])),
            array(Int32Array::from(vec![-1])),
            1,
        );
        assert!(matches!(result, Err(DataFusionError::Internal(_))));
    }
}
