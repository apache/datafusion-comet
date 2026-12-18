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

//! Spark functions that datafusion-spark does not have yet.

use std::sync::Arc;

use datafusion::arrow::array::{Array, Float64Array, NullArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::cast::as_boolean_array;
use datafusion::common::{exec_err, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility,
};

/// The functions of this module.
pub fn spark_extra_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        Arc::new(ScalarUDF::new_from_impl(Random::new(false))),
        Arc::new(ScalarUDF::new_from_impl(Random::new(true))),
        Arc::new(ScalarUDF::new_from_impl(AssertTrue::new())),
        Arc::new(ScalarUDF::new_from_impl(RaiseError::new())),
        Arc::new(ScalarUDF::new_from_impl(Base64::new())),
    ]
}

/// The error class Spark gives an error that `raise_error` or `assert_true` raises.
pub const USER_RAISED_EXCEPTION: &str = "[USER_RAISED_EXCEPTION]";

/// A splitmix64 generator.
struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1).
    fn next_double(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Standard normal, by the Box-Muller transform.
    fn next_gaussian(&mut self) -> f64 {
        let u1 = 1.0 - self.next_double();
        let u2 = self.next_double();
        (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
    }
}

/// Spark's `rand([seed])` and `randn([seed])`. With a seed, each batch gives the same values on
/// every run. The values come from a different generator than Spark's, so they do not match
/// Spark's for the same seed, and each batch starts the sequence again from the seed.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Random {
    gaussian: bool,
    signature: Signature,
    aliases: Vec<String>,
}

impl Random {
    fn new(gaussian: bool) -> Self {
        let seeds = [DataType::Int64, DataType::Int32, DataType::Null];
        let mut signatures = vec![TypeSignature::Nullary];
        signatures.extend(seeds.into_iter().map(|t| TypeSignature::Exact(vec![t])));
        Self {
            gaussian,
            signature: Signature::one_of(signatures, Volatility::Volatile),
            aliases: if gaussian {
                vec![]
            } else {
                vec!["random".into()]
            },
        }
    }
}

impl ScalarUDFImpl for Random {
    fn name(&self) -> &str {
        if self.gaussian {
            "randn"
        } else {
            "rand"
        }
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let seed = match args.args.first() {
            None => None,
            Some(ColumnarValue::Scalar(s)) => match s {
                ScalarValue::Int64(v) => *v,
                ScalarValue::Int32(v) => v.map(i64::from),
                _ => None,
            },
            Some(ColumnarValue::Array(_)) => {
                return exec_err!("{} takes a constant seed", self.name())
            }
        };
        let seed = seed.map(|s| s as u64).unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or_default()
        });
        let mut rng = SplitMix(seed);
        let n = args.number_rows;
        let values = if self.gaussian {
            Float64Array::from_iter_values((0..n).map(|_| rng.next_gaussian()))
        } else {
            Float64Array::from_iter_values((0..n).map(|_| rng.next_double()))
        };
        Ok(ColumnarValue::Array(Arc::new(values)))
    }
}

/// Spark's `assert_true(condition, message)`: NULL where the condition is true, an error where
/// it is false or NULL. The planner gives it Spark's message when the call has none.
#[derive(Debug, PartialEq, Eq, Hash)]
struct AssertTrue {
    signature: Signature,
}

impl AssertTrue {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Boolean, DataType::Utf8],
                Volatility::Volatile,
            ),
        }
    }
}

impl ScalarUDFImpl for AssertTrue {
    fn name(&self) -> &str {
        "assert_true"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let conditions = args.args[0].to_array(n)?;
        let conditions = as_boolean_array(&conditions)?;
        if conditions.null_count() == 0 && conditions.true_count() == n {
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(n))));
        }
        let Some(failed) = (0..n).find(|&i| conditions.is_null(i) || !conditions.value(i)) else {
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(n))));
        };
        let message = match &args.args[1] {
            ColumnarValue::Scalar(m) => m.clone(),
            ColumnarValue::Array(m) => ScalarValue::try_from_array(m, failed)?,
        };
        exec_err!("{USER_RAISED_EXCEPTION} {message}")
    }
}

/// Spark's `raise_error(message)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RaiseError {
    signature: Signature,
}

impl RaiseError {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for RaiseError {
    fn name(&self) -> &str {
        "raise_error"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(0))));
        }
        let messages = ColumnarValue::values_to_arrays(&args.args)?;
        let message = ScalarValue::try_from_array(&messages[0], 0)?;
        exec_err!("{USER_RAISED_EXCEPTION} {message}")
    }
}

/// Spark's `base64`, as datafusion-spark's, but calling DataFusion's `encode` itself.
/// datafusion-spark's `base64` simplifies to a call of `encode` by name, and Ballista sends a
/// plan's functions by name: on an executor, `encode` is Spark's `encode`, which takes a charset
/// (apache/datafusion-spark#501).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Base64 {
    spark: ScalarUDF,
    encode: ScalarUDF,
}

impl Base64 {
    fn new() -> Self {
        Self {
            spark: ScalarUDF::new_from_impl(
                datafusion_spark::function::string::base64::SparkBase64::new(),
            ),
            encode: datafusion::functions::encoding::encode().as_ref().clone(),
        }
    }
}

impl ScalarUDFImpl for Base64 {
    fn name(&self) -> &str {
        "base64"
    }

    fn signature(&self) -> &Signature {
        self.spark.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.spark.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        self.spark.return_field_from_args(args)
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args.push(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            "base64pad".into(),
        ))));
        args.arg_fields
            .push(Arc::new(Field::new("method", DataType::Utf8, false)));
        self.encode.invoke_with_args(args)
    }
}
