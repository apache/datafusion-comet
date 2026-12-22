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

use crate::conversion_funcs::boolean::{
    cast_boolean_to_numeric, cast_boolean_to_timestamp, cast_boolean_to_utf8,
    is_df_cast_from_bool_spark_compatible,
};
use crate::conversion_funcs::numeric::{
    cast_decimal128_to_float32, cast_decimal128_to_float64, cast_decimal128_to_utf8,
    cast_decimal_to_timestamp, cast_float32_to_decimal128, cast_float64_to_decimal128,
    cast_float_to_timestamp, cast_int_to_decimal128, cast_int_to_timestamp,
    is_df_cast_from_decimal_spark_compatible, is_df_cast_from_float_spark_compatible,
    is_df_cast_from_int_spark_compatible, spark_cast_decimal_to_boolean,
    spark_cast_float32_to_utf8, spark_cast_float64_to_utf8, spark_cast_int_to_int,
    spark_cast_nonintegral_numeric_to_integral,
};
use crate::conversion_funcs::string::{
    cast_string_to_date, cast_string_to_decimal, cast_string_to_float, cast_string_to_int,
    cast_string_to_timestamp, cast_string_to_timestamp_ntz,
    is_df_cast_from_string_spark_compatible, spark_cast_utf8_to_boolean,
};
use crate::conversion_funcs::temporal::{
    cast_date_to_timestamp, is_df_cast_from_date_spark_compatible,
    is_df_cast_from_timestamp_spark_compatible,
};
use crate::conversion_funcs::utils::spark_cast_postprocess;
use crate::utils::{
    array_with_timezone, cast_timestamp_to_ntz, checked_output_size, timestamp_ntz_to_timestamp,
};
use crate::EvalMode::Legacy;
use crate::{cast_whole_num_to_binary, BinaryOutputStyle};
use crate::{EvalMode, SparkError};
use arrow::array::builder::{GenericStringBuilder, StringBuilder};
use arrow::array::{
    new_null_array, BinaryBuilder, GenericByteArray, GenericStringArray, ListArray, MapArray,
    StringArray, StructArray,
};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    format_decimal_str, DataType, Float32Type, Float64Type, GenericBinaryType, Int16Type,
    Int32Type, Int64Type, Int8Type, Schema,
};
use arrow::error::ArrowError;
use arrow::{
    array::{
        cast::AsArray, types::Decimal128Type, Array, ArrayRef, Int16Array, Int32Array, Int64Array,
        Int8Array, OffsetSizeTrait,
    },
    compute::{cast_with_options, rescale_decimal, CastOptions},
    record_batch::RecordBatch,
    util::display::FormatOptions,
};
use base64::prelude::BASE64_STANDARD_NO_PAD;
use base64::Engine;
use datafusion::common::{internal_err, DataFusionError, Result as DataFusionResult, ScalarValue};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ColumnarValue;
use datafusion_comet_common::write_utf8_spark_lossy;
use std::{
    fmt::{Debug, Display, Formatter, Write},
    hash::Hash,
    sync::Arc,
};

static TIMESTAMP_FORMAT: Option<&str> = Some("%Y-%m-%d %H:%M:%S%.f");

static CAST_OPTIONS: CastOptions = CastOptions {
    safe: true,
    format_options: FormatOptions::new()
        .with_timestamp_tz_format(TIMESTAMP_FORMAT)
        .with_timestamp_format(TIMESTAMP_FORMAT),
};

#[derive(Debug, Eq)]
pub struct Cast {
    pub child: Arc<dyn PhysicalExpr>,
    pub data_type: DataType,
    pub cast_options: SparkCastOptions,
    pub expr_id: Option<u64>,
    pub query_context: Option<Arc<crate::QueryContext>>,
}

impl PartialEq for Cast {
    fn eq(&self, other: &Self) -> bool {
        self.child.eq(&other.child)
            && self.data_type.eq(&other.data_type)
            && self.cast_options.eq(&other.cast_options)
    }
}

impl Hash for Cast {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.child.hash(state);
        self.data_type.hash(state);
        self.cast_options.hash(state);
    }
}

impl Cast {
    pub fn new(
        child: Arc<dyn PhysicalExpr>,
        data_type: DataType,
        cast_options: SparkCastOptions,
        expr_id: Option<u64>,
        query_context: Option<Arc<crate::QueryContext>>,
    ) -> Self {
        Self {
            child,
            data_type,
            cast_options,
            expr_id,
            query_context,
        }
    }

    /// Whether the cast cannot fail for any value, in any eval mode, and costs little more than
    /// reading its input: a cast to the child's own type, from NULL, or to a wider number.
    /// `cast_array` rejects a dictionary target first.
    pub(crate) fn is_infallible(&self, input_schema: &Schema) -> bool {
        use DataType::*;
        let Ok(from) = self.child.data_type(input_schema) else {
            return false;
        };
        !matches!(self.data_type, Dictionary(_, _))
            && (from == self.data_type
                || from == Null
                || matches!(
                    (&from, &self.data_type),
                    (Int8, Int16 | Int32 | Int64 | Float32 | Float64)
                        | (Int16, Int32 | Int64 | Float32 | Float64)
                        | (Int32, Int64 | Float32 | Float64)
                        | (Int64, Float32 | Float64)
                        | (Float32, Float64)
                ))
    }

    /// Whether the cast cannot fail for any value: what [`Self::is_infallible`] accepts, and a cast
    /// from a string to an integer in LEGACY or TRY mode, which returns NULL for a string it cannot
    /// parse. Parsing costs far more per row than those casts.
    pub(crate) fn cannot_fail(&self, input_schema: &Schema) -> bool {
        use DataType::*;
        self.is_infallible(input_schema)
            || (self
                .child
                .data_type(input_schema)
                .is_ok_and(|from| matches!(from, Utf8 | LargeUtf8))
                && matches!(self.data_type, Int8 | Int16 | Int32 | Int64)
                && self.cast_options.eval_mode != EvalMode::Ansi)
    }
}

/// Spark cast options
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct SparkCastOptions {
    /// Spark evaluation mode
    pub eval_mode: EvalMode,
    /// When cast from/to timezone related types, we need timezone, which will be resolved with
    /// session local timezone by an analyzer in Spark.
    // TODO we should change timezone to Tz to avoid repeated parsing
    pub timezone: String,
    /// True when running against Spark 4.0+. Enables version-specific cast behaviour
    /// such as the handling of leading whitespace before T-prefixed time-only strings.
    pub is_spark4_plus: bool,
    /// True when the running Spark casts a zero string with any exponent ("0e39") to decimal as
    /// 0 instead of applying the integral-digit limit to it (SPARK-60118).
    pub decimal_zero_any_exponent: bool,
    /// True when the running Spark casts a string far below the target scale's ulp to decimal as 0
    /// even when the difference to the target scale does not fit in an int, instead of failing
    /// in `BigDecimal.setScale` (SPARK-60119).
    pub decimal_tiny_to_zero: bool,
    /// True when Spark does not apply the 38 integral-digit limit when it casts a string to
    /// decimal, as it does not with `spark.sql.legacy.allowNegativeScaleOfDecimal`.
    pub decimal_skip_integral_digit_limit: bool,
    /// Support casting unsigned ints to signed ints (used by Parquet SchemaAdapter)
    pub allow_cast_unsigned_ints: bool,
    /// We also use the cast logic for adapting Parquet schemas, so this flag is used
    /// for that use case. The reader owns the arrays then, so a cast may share their buffers;
    /// see [cast_binary_to_string].
    pub is_adapting_schema: bool,
    /// String to use to represent null values
    pub null_string: String,
    /// SparkSQL's binaryOutputStyle
    pub binary_output_style: Option<BinaryOutputStyle>,
}

impl SparkCastOptions {
    pub fn new(eval_mode: EvalMode, timezone: &str) -> Self {
        Self {
            eval_mode,
            timezone: timezone.to_string(),
            is_spark4_plus: false,
            decimal_zero_any_exponent: false,
            decimal_tiny_to_zero: false,
            decimal_skip_integral_digit_limit: false,
            allow_cast_unsigned_ints: false,
            is_adapting_schema: false,
            null_string: "null".to_string(),
            binary_output_style: None,
        }
    }

    pub fn new_without_timezone(eval_mode: EvalMode) -> Self {
        Self {
            eval_mode,
            timezone: "".to_string(),
            is_spark4_plus: false,
            decimal_zero_any_exponent: false,
            decimal_tiny_to_zero: false,
            decimal_skip_integral_digit_limit: false,
            allow_cast_unsigned_ints: false,
            is_adapting_schema: false,
            null_string: "null".to_string(),
            binary_output_style: None,
        }
    }

    pub fn new_with_version(eval_mode: EvalMode, timezone: &str, is_spark4_plus: bool) -> Self {
        Self {
            is_spark4_plus,
            ..Self::new(eval_mode, timezone)
        }
    }
}

/// Spark-compatible cast implementation. Defers to DataFusion's cast where that is known
/// to be compatible, and returns an error when a not supported and not DF-compatible cast
/// is requested.
pub fn spark_cast(
    arg: ColumnarValue,
    data_type: &DataType,
    cast_options: &SparkCastOptions,
) -> DataFusionResult<ColumnarValue> {
    let result = match arg {
        ColumnarValue::Array(array) => {
            let result_array = cast_array(array, data_type, cast_options)?;
            ColumnarValue::Array(result_array)
        }
        ColumnarValue::Scalar(scalar) => {
            // Note that normally CAST(scalar) should be fold in Spark JVM side. However, for
            // some cases e.g., scalar subquery, Spark will not fold it, so we need to handle it
            // here.
            let array = scalar.to_array()?;
            let scalar =
                ScalarValue::try_from_array(&cast_array(array, data_type, cast_options)?, 0)?;
            ColumnarValue::Scalar(scalar)
        }
    };

    Ok(result)
}

pub(crate) fn cast_array(
    array: ArrayRef,
    to_type: &DataType,
    cast_options: &SparkCastOptions,
) -> DataFusionResult<ArrayRef> {
    use DataType::*;
    let from_type = array.data_type().clone();

    // Spark's SQL data-type grammar cannot express Dictionary as a cast target:
    // https://github.com/apache/spark/blob/v4.2.0/sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBaseParser.g4#L1477-L1525
    if matches!(to_type, Dictionary(_, _)) {
        return internal_err!("Spark cannot specify dictionary types as cast targets");
    }

    if &from_type == to_type {
        return Ok(Arc::new(array));
    }

    let array = array_with_timezone(array, cast_options.timezone.clone(), Some(to_type))?;
    let eval_mode = cast_options.eval_mode;

    let native_cast_options: CastOptions = CastOptions {
        safe: !matches!(cast_options.eval_mode, EvalMode::Ansi), // take safe mode from cast_options passed
        format_options: FormatOptions::new()
            .with_timestamp_tz_format(TIMESTAMP_FORMAT)
            .with_timestamp_format(TIMESTAMP_FORMAT),
    };

    // Spark infers Parquet schemas from its own metadata or the Parquet MessageType, not
    // ARROW:schema, so Arrow can expose a dictionary source while Spark requests its value type:
    // https://github.com/apache/spark/blob/v4.2.0/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/parquet/ParquetFileFormat.scala#L585-L599
    if let Dictionary(_, value_type) = &from_type {
        if matches!(value_type.as_ref(), Utf8 | LargeUtf8 | Binary | LargeBinary) {
            let dictionary = array.as_any_dictionary();
            let values = cast_array(Arc::clone(dictionary.values()), to_type, cast_options)?;
            let dictionary = dictionary.with_values(values);
            let casted_result = cast_with_options(&dictionary, to_type, &native_cast_options)?;
            return Ok(spark_cast_postprocess(casted_result, &from_type, to_type));
        }
    }

    let cast_result = match (&from_type, to_type) {
        // Null arrays carry no concrete values, so Arrow's native cast can change only the
        // logical type while preserving length and nullness.
        (Null, _) => Ok(cast_with_options(&array, to_type, &native_cast_options)?),
        (Utf8, Boolean) => spark_cast_utf8_to_boolean::<i32>(&array, eval_mode),
        (LargeUtf8, Boolean) => spark_cast_utf8_to_boolean::<i64>(&array, eval_mode),
        (Utf8, Timestamp(_, None)) => {
            cast_string_to_timestamp_ntz(&array, eval_mode, true, cast_options.is_spark4_plus)
        }
        (Utf8, Timestamp(_, _)) => cast_string_to_timestamp(
            &array,
            to_type,
            eval_mode,
            &cast_options.timezone,
            cast_options.is_spark4_plus,
        ),
        (Utf8, Date32) => cast_string_to_date(&array, to_type, eval_mode),
        (Date32, Int32) => {
            // Date32 is stored as days since epoch (i32), so this is a simple reinterpret cast
            Ok(cast_with_options(&array, to_type, &CAST_OPTIONS)?)
        }
        (Utf8, Float32 | Float64) => cast_string_to_float(&array, to_type, eval_mode),
        (Utf8 | LargeUtf8, Decimal128(precision, scale)) => cast_string_to_decimal(
            &array,
            to_type,
            precision,
            scale,
            eval_mode,
            cast_options.decimal_zero_any_exponent,
            cast_options.decimal_tiny_to_zero,
            cast_options.decimal_skip_integral_digit_limit,
        ),
        (Utf8 | LargeUtf8, Decimal256(precision, scale)) => cast_string_to_decimal(
            &array,
            to_type,
            precision,
            scale,
            eval_mode,
            cast_options.decimal_zero_any_exponent,
            cast_options.decimal_tiny_to_zero,
            cast_options.decimal_skip_integral_digit_limit,
        ),
        (Decimal128(input_precision, input_scale), Decimal128(output_precision, output_scale))
            if eval_mode == EvalMode::Ansi =>
        {
            cast_with_options(&array, to_type, &native_cast_options).map_err(|error| {
                array
                    .as_primitive::<Decimal128Type>()
                    .iter()
                    .flatten()
                    .find(|value| {
                        rescale_decimal::<Decimal128Type, Decimal128Type>(
                            *value,
                            *input_precision,
                            *input_scale,
                            *output_precision,
                            *output_scale,
                        )
                        .is_none()
                    })
                    .map_or_else(
                        || error.into(),
                        |value| SparkError::NumericValueOutOfRange {
                            value: format_decimal_str(
                                &value.to_string(),
                                *input_precision as usize,
                                *input_scale,
                            ),
                            precision: *output_precision,
                            scale: *output_scale,
                        },
                    )
            })
        }
        (Int64, Int32)
        | (Int64, Int16)
        | (Int64, Int8)
        | (Int32, Int16)
        | (Int32, Int8)
        | (Int16, Int8)
            if eval_mode != EvalMode::Try =>
        {
            spark_cast_int_to_int(&array, eval_mode, &from_type, to_type)
        }
        (Int8 | Int16 | Int32 | Int64, Decimal128(precision, scale)) => {
            cast_int_to_decimal128(&array, eval_mode, &from_type, to_type, *precision, *scale)
        }
        (Utf8, Int8 | Int16 | Int32 | Int64) => {
            cast_string_to_int::<i32>(to_type, &array, eval_mode)
        }
        (LargeUtf8, Int8 | Int16 | Int32 | Int64) => {
            cast_string_to_int::<i64>(to_type, &array, eval_mode)
        }
        (Float64, Utf8) => spark_cast_float64_to_utf8::<i32>(&array, eval_mode),
        (Float64, LargeUtf8) => spark_cast_float64_to_utf8::<i64>(&array, eval_mode),
        (Float32, Utf8) => spark_cast_float32_to_utf8::<i32>(&array, eval_mode),
        (Float32, LargeUtf8) => spark_cast_float32_to_utf8::<i64>(&array, eval_mode),
        (Float32, Decimal128(precision, scale)) => {
            cast_float32_to_decimal128(&array, *precision, *scale, eval_mode)
        }
        (Float64, Decimal128(precision, scale)) => {
            cast_float64_to_decimal128(&array, *precision, *scale, eval_mode)
        }
        (Float32, Int8)
        | (Float32, Int16)
        | (Float32, Int32)
        | (Float32, Int64)
        | (Float64, Int8)
        | (Float64, Int16)
        | (Float64, Int32)
        | (Float64, Int64)
        | (Decimal128(_, _), Int8)
        | (Decimal128(_, _), Int16)
        | (Decimal128(_, _), Int32)
        | (Decimal128(_, _), Int64)
            if eval_mode != EvalMode::Try =>
        {
            spark_cast_nonintegral_numeric_to_integral(&array, eval_mode, &from_type, to_type)
        }
        (Decimal128(_p, _s), Boolean) => spark_cast_decimal_to_boolean(&array),
        // Spark rounds the exact decimal value once (BigDecimal.doubleValue / floatValue);
        // DataFusion's `(unscaled as f64) / 10^scale` rounds twice and can be off by one ulp.
        // The conversion cannot fail, so it is the same in every eval mode.
        (Decimal128(_, scale), Float64) => cast_decimal128_to_float64(&array, *scale),
        (Decimal128(_, scale), Float32) => cast_decimal128_to_float32(&array, *scale),
        // Spark LEGACY cast uses Java BigDecimal.toString() which produces scientific notation
        // when adjusted_exponent < -6 (e.g. "0E-18" for zero with scale=18).
        // TRY and ANSI use plain notation ("0.000000000000000000") so DataFusion handles those.
        (Decimal128(_, scale), Utf8) if eval_mode == EvalMode::Legacy => {
            cast_decimal128_to_utf8(&array, *scale)
        }
        (Utf8View, Utf8) => Ok(cast_with_options(&array, to_type, &CAST_OPTIONS)?),
        (Struct(_), Utf8) => Ok(casts_struct_to_string(array.as_struct(), cast_options)?),
        (Struct(_), Struct(_)) => Ok(cast_struct_to_struct(
            array.as_struct(),
            &from_type,
            to_type,
            cast_options,
        )?),
        (List(_), Utf8) => Ok(cast_array_to_string(array.as_list(), cast_options)?),
        (List(_), List(to)) => {
            // Cast list elements recursively so nested array casts follow Spark semantics
            // instead of relying on Arrow's top-level cast support.
            let list_array = array.as_list::<i32>();
            let casted_values = match (list_array.values().data_type(), to.data_type()) {
                // Spark legacy array casts produce null elements for array<Date> -> array<Int>.
                (Date32, Int32) => new_null_array(to.data_type(), list_array.values().len()),
                _ => cast_array(
                    Arc::clone(list_array.values()),
                    to.data_type(),
                    cast_options,
                )?,
            };
            Ok(Arc::new(ListArray::new(
                Arc::clone(to),
                list_array.offsets().clone(),
                casted_values,
                list_array.nulls().cloned(),
            )) as ArrayRef)
        }
        (Map(_, _), Map(_, _)) => Ok(cast_map_to_map(&array, &from_type, to_type, cast_options)?),
        (UInt8 | UInt16 | UInt32 | UInt64, Int8 | Int16 | Int32 | Int64)
            if cast_options.allow_cast_unsigned_ints =>
        {
            Ok(cast_with_options(&array, to_type, &CAST_OPTIONS)?)
        }
        (Binary, Utf8) => Ok(cast_binary_to_string::<i32>(&array, cast_options)?),
        (Date32, Timestamp(_, tz)) => Ok(cast_date_to_timestamp(&array, cast_options, tz)?),
        (Int8, Binary) if (eval_mode == Legacy) => cast_whole_num_to_binary!(&array, Int8Array, 1),
        (Int16, Binary) if (eval_mode == Legacy) => {
            cast_whole_num_to_binary!(&array, Int16Array, 2)
        }
        (Int32, Binary) if (eval_mode == Legacy) => {
            cast_whole_num_to_binary!(&array, Int32Array, 4)
        }
        (Int64, Binary) if (eval_mode == Legacy) => {
            cast_whole_num_to_binary!(&array, Int64Array, 8)
        }
        (Int8 | Int16 | Int32 | Int64, Timestamp(_, tz)) => cast_int_to_timestamp(&array, tz),
        (Float32 | Float64, Timestamp(_, tz)) => cast_float_to_timestamp(&array, tz, eval_mode),
        (Boolean, Timestamp(_, tz)) => cast_boolean_to_timestamp(&array, tz),
        (Boolean, Int8) => Ok(cast_boolean_to_numeric::<Int8Type>(&array)),
        (Boolean, Int16) => Ok(cast_boolean_to_numeric::<Int16Type>(&array)),
        (Boolean, Int32) => Ok(cast_boolean_to_numeric::<Int32Type>(&array)),
        (Boolean, Int64) => Ok(cast_boolean_to_numeric::<Int64Type>(&array)),
        (Boolean, Float32) => Ok(cast_boolean_to_numeric::<Float32Type>(&array)),
        (Boolean, Float64) => Ok(cast_boolean_to_numeric::<Float64Type>(&array)),
        (Boolean, Utf8) => Ok(cast_boolean_to_utf8(&array)),
        (Decimal128(_, scale), Timestamp(_, tz)) => cast_decimal_to_timestamp(&array, tz, *scale),
        // NTZ → TIMESTAMP: interpret NTZ local-epoch value as session-TZ local time, convert to UTC.
        // Must come before the is_datafusion_spark_compatible fallthrough which would
        // incorrectly copy raw μs without any timezone conversion.
        (Timestamp(_, None), Timestamp(_, Some(target_tz))) => Ok(timestamp_ntz_to_timestamp(
            array,
            &cast_options.timezone,
            Some(target_tz.as_ref()),
        )?),
        // TIMESTAMP → NTZ: shift UTC epoch to local time in session TZ, store as local epoch.
        (Timestamp(_, Some(_)), Timestamp(_, None)) => {
            Ok(cast_timestamp_to_ntz(array, &cast_options.timezone)?)
        }
        // NTZ → Date32 and NTZ → Utf8 are handled by the DataFusion fall-through below
        // (is_df_cast_from_timestamp_spark_compatible returns true for Date32 and Utf8).
        // These casts are timezone-independent and DataFusion's implementation matches Spark.
        _ if cast_options.is_adapting_schema
            || is_datafusion_spark_compatible(&from_type, to_type) =>
        {
            // use DataFusion cast only when we know that it is compatible with Spark
            Ok(cast_with_options(&array, to_type, &native_cast_options)?)
        }
        _ => {
            // we should never reach this code because the Scala code should be checking
            // for supported cast operations and falling back to Spark for anything that
            // is not yet supported
            Err(SparkError::Internal(format!(
                "Native cast invoked for unsupported cast from {from_type:?} to {to_type:?}"
            )))
        }
    };

    Ok(spark_cast_postprocess(cast_result?, &from_type, to_type))
}

/// Determines if DataFusion supports the given cast in a way that is
/// compatible with Spark
fn is_datafusion_spark_compatible(from_type: &DataType, to_type: &DataType) -> bool {
    if from_type == to_type {
        return true;
    }
    match from_type {
        DataType::Null => {
            matches!(to_type, DataType::List(_))
        }
        DataType::Boolean => is_df_cast_from_bool_spark_compatible(to_type),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            is_df_cast_from_int_spark_compatible(to_type)
        }
        DataType::Float32 | DataType::Float64 => is_df_cast_from_float_spark_compatible(to_type),
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            is_df_cast_from_decimal_spark_compatible(to_type)
        }
        DataType::Utf8 => is_df_cast_from_string_spark_compatible(to_type),
        DataType::Date32 => is_df_cast_from_date_spark_compatible(to_type),
        DataType::Timestamp(_, _) => is_df_cast_from_timestamp_spark_compatible(to_type),
        DataType::Binary => {
            // note that this is not completely Spark compatible because
            // DataFusion only supports binary data containing valid UTF-8 strings
            matches!(to_type, DataType::Utf8)
        }
        _ => false,
    }
}

/// Cast between struct types based on logic in
/// `org.apache.spark.sql.catalyst.expressions.Cast#castStruct`.
fn cast_struct_to_struct(
    array: &StructArray,
    from_type: &DataType,
    to_type: &DataType,
    cast_options: &SparkCastOptions,
) -> DataFusionResult<ArrayRef> {
    match (from_type, to_type) {
        (DataType::Struct(from_fields), DataType::Struct(to_fields)) => {
            let cast_fields: Vec<ArrayRef> = from_fields
                .iter()
                .enumerate()
                .zip(to_fields.iter())
                .map(|((idx, _from), to)| {
                    let from_field = Arc::clone(array.column(idx));
                    let array_length = from_field.len();
                    let cast_result = spark_cast(
                        ColumnarValue::from(from_field),
                        to.data_type(),
                        cast_options,
                    )?;
                    cast_result.to_array(array_length)
                })
                .collect::<DataFusionResult<Vec<_>>>()?;

            Ok(Arc::new(StructArray::try_new(
                to_fields.clone(),
                cast_fields,
                array.nulls().cloned(),
            )?))
        }
        _ => unreachable!(),
    }
}

/// Cast between map types, including the relabel case where the child types match and only
/// field names, nullability or metadata differ.
///
/// - Rename-only (unchanged key/value types and sort order): delegate to arrow's `cast`, which
///   relabels to the target fields and preserves their metadata with no value transformation.
/// - Otherwise (a child type or the sort flag differs): recurse with Comet's `cast_array` for a
///   changed child and hand-build the result with the target sort flag. `try_new` is used so a
///   malformed target returns `Err` rather than panicking.
///
/// Either way the result `data_type()` equals `to_type`.
///
/// The target sort flag is copied, not re-derived. `serde.rs` builds every map type with
/// `sorted = false` and the planner propagates that unchanged, so a target asking for
/// `sorted = true` does not arise today. A producer that started emitting one would need the flag
/// recomputed here, because casting the key type can reorder keys.
fn cast_map_to_map(
    array: &ArrayRef,
    from_type: &DataType,
    to_type: &DataType,
    cast_options: &SparkCastOptions,
) -> DataFusionResult<ArrayRef> {
    let map_array = array
        .as_any()
        .downcast_ref::<MapArray>()
        .expect("Expected a MapArray");

    match (from_type, to_type) {
        (
            DataType::Map(from_entries_field, from_sorted),
            DataType::Map(to_entries_field, to_sorted),
        ) => {
            let (from_fields, to_fields) =
                match (from_entries_field.data_type(), to_entries_field.data_type()) {
                    (DataType::Struct(f), DataType::Struct(t)) => (f, t),
                    (from_struct_type, to_struct_type) => {
                        return Err(DataFusionError::Internal(format!(
                            "Map entries must be structs, got {from_struct_type:?} and \
                             {to_struct_type:?}"
                        )))
                    }
                };
            // Both field lists are indexed below. This guard is load-bearing for a target with 0
            // or 1 fields, which would otherwise panic on that indexing. A target with 3 or more is
            // already rejected without it, by `MapArray::try_new`'s entries-type check on the
            // delegated path and by `StructArray::try_new` on the hand-built one, so there the guard
            // only makes the error clearer.
            if to_fields.len() != 2 {
                return Err(DataFusionError::Internal(format!(
                    "Map entries struct in the cast target must have exactly 2 fields \
                     (key, value), got {}",
                    to_fields.len()
                )));
            }
            // No matching guard on `from_fields`: a `MapArray` from arrow's safe constructors
            // cannot have any other entries field count. `MapArray::try_new` rejects a declared
            // entries field whose type differs from the entries array, `try_new_from_array_data`
            // requires a two-field entries struct, and `ArrayData::validate_child_data` requires
            // matching child types.
            let key_type_unchanged = from_fields[0].data_type() == to_fields[0].data_type();
            let value_type_unchanged = from_fields[1].data_type() == to_fields[1].data_type();

            // Rename-only path: the key and value types and the sort order are unchanged, so only
            // the field labels, nullability and metadata differ. Delegate to arrow's cast, whose
            // map arm requires matching sort flags and relabels to the target fields, preserving
            // their metadata and values. The hand-built path below produces the same array for
            // this case, so this reuses arrow's kernel rather than behaving differently.
            // `test_cast_map_to_map_both_paths_agree` pins that equivalence.
            if key_type_unchanged && value_type_unchanged && from_sorted == to_sorted {
                // The eval mode cannot matter here. Both child types are unchanged, so arrow casts
                // each child with `from_type == to_type` and returns it untouched without ever
                // reading `safe`. Use the shared static rather than threading the mode through, so
                // this does not read as if the mode changed the result.
                return Ok(cast_with_options(array, to_type, &CAST_OPTIONS)?);
            }

            // Otherwise a child type or the sort flag differs. Recurse with Comet's Spark-compatible
            // casts for the changed children and hand-build the result carrying the target sort flag.
            // `try_new` reports a malformed target as `Err` rather than panicking.
            let keys = map_array.keys();
            let cast_keys = if key_type_unchanged {
                Arc::clone(keys)
            } else {
                cast_array(Arc::clone(keys), to_fields[0].data_type(), cast_options)?
            };
            let values = map_array.values();
            let cast_values = if value_type_unchanged {
                Arc::clone(values)
            } else {
                cast_array(Arc::clone(values), to_fields[1].data_type(), cast_options)?
            };

            // `None` rather than the source entries null buffer, which is always absent.
            // `MapArray::try_new` rejects entries carrying any null, `StructArray::try_new`
            // discards an all-valid null buffer, and the `ArrayData` route normalizes one to
            // `None` in `ArrayDataBuilder::build` before validation is even reached. So
            // `entries().nulls()` is `None` however the `MapArray` was built. Reading it back
            // would suggest a null buffer can survive here when none can exist.
            let entries_struct =
                StructArray::try_new(to_fields.clone(), vec![cast_keys, cast_values], None)?;
            let new_map = MapArray::try_new(
                Arc::clone(to_entries_field),
                map_array.offsets().clone(),
                entries_struct,
                map_array.nulls().cloned(),
                *to_sorted,
            )?;
            Ok(Arc::new(new_map))
        }
        _ => unreachable!("cast_map_to_map called with non-Map types"),
    }
}

fn cast_array_to_string(
    array: &ListArray,
    spark_cast_options: &SparkCastOptions,
) -> DataFusionResult<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(array.len(), array.len() * 16);

    let casted_values = cast_array(
        Arc::clone(array.values()),
        &DataType::Utf8,
        spark_cast_options,
    )?;
    let string_values = casted_values
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("Casted values should be StringArray");

    let offsets = array.offsets();
    for row_index in 0..array.len() {
        if array.is_null(row_index) {
            builder.append_null();
        } else {
            let start = offsets[row_index] as usize;
            let end = offsets[row_index + 1] as usize;

            // Write the row straight into the builder's value buffer, then end it with an empty
            // `append_value`, instead of assembling it in a scratch `String` and copying it again.
            let written = builder.write_char('[').and_then(|()| {
                for idx in start..end {
                    if idx > start {
                        builder.write_str(", ")?;
                    }
                    if string_values.is_null(idx) {
                        builder.write_str(&spark_cast_options.null_string)?;
                    } else {
                        builder.write_str(string_values.value(idx))?;
                    }
                }
                builder.write_char(']')
            });
            written.expect("writing to a string builder cannot fail");
            builder.append_value("");
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn casts_struct_to_string(
    array: &StructArray,
    spark_cast_options: &SparkCastOptions,
) -> DataFusionResult<ArrayRef> {
    // cast each field to a string
    let string_arrays: Vec<ArrayRef> = array
        .columns()
        .iter()
        .map(|arr| {
            spark_cast(
                ColumnarValue::Array(Arc::clone(arr)),
                &DataType::Utf8,
                spark_cast_options,
            )
            .and_then(|cv| cv.into_array(arr.len()))
        })
        .collect::<DataFusionResult<Vec<_>>>()?;
    let string_arrays: Vec<&StringArray> =
        string_arrays.iter().map(|arr| arr.as_string()).collect();
    // build the struct string containing entries in the format `"field_name":field_value`
    let mut builder = StringBuilder::with_capacity(array.len(), array.len() * 16);
    let mut str = String::with_capacity(array.len() * 16);
    for row_index in 0..array.len() {
        if array.is_null(row_index) {
            builder.append_null();
        } else {
            str.clear();
            let mut any_fields_written = false;
            str.push('{');
            for field in &string_arrays {
                if any_fields_written {
                    str.push_str(", ");
                }
                if field.is_null(row_index) {
                    str.push_str(&spark_cast_options.null_string);
                } else {
                    str.push_str(field.value(row_index));
                }
                any_fields_written = true;
            }
            str.push('}');
            builder.append_value(&str);
        }
    }
    Ok(Arc::new(builder.finish()))
}

impl Display for Cast {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Cast [data_type: {}, timezone: {}, child: {}, eval_mode: {:?}]",
            self.data_type, self.cast_options.timezone, self.child, self.cast_options.eval_mode
        )
    }
}

impl PhysicalExpr for Cast {
    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }

    fn data_type(&self, _: &Schema) -> DataFusionResult<DataType> {
        Ok(self.data_type.clone())
    }

    fn nullable(&self, _: &Schema) -> DataFusionResult<bool> {
        Ok(true)
    }

    fn evaluate(&self, batch: &RecordBatch) -> DataFusionResult<ColumnarValue> {
        // `CometIntegralDivide` builds its inner `CheckOverflow` without an expression id, so a
        // bare child `SparkError` deliberately inherits the outer Cast's query context here.
        let result = self
            .child
            .evaluate(batch)
            .and_then(|arg| spark_cast(arg, &self.data_type, &self.cast_options));

        // If there's an error and we have query_context, wrap it
        match result {
            Err(DataFusionError::External(e)) if self.query_context.is_some() => {
                if let Some(spark_err) = e.downcast_ref::<crate::SparkError>() {
                    let wrapped = crate::SparkErrorWithContext::with_context(
                        spark_err.clone(),
                        Arc::clone(self.query_context.as_ref().unwrap()),
                    );
                    Err(DataFusionError::External(Box::new(wrapped)))
                } else {
                    Err(DataFusionError::External(e))
                }
            }
            other => other,
        }
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> datafusion::common::Result<Arc<dyn PhysicalExpr>> {
        match children.len() {
            1 => Ok(Arc::new(Cast::new(
                Arc::clone(&children[0]),
                self.data_type.clone(),
                self.cast_options.clone(),
                self.expr_id,
                self.query_context.clone(),
            ))),
            _ => internal_err!("Cast should have exactly one child"),
        }
    }
}

const UPPER_HEX_DIGITS: [u8; 16] = *b"0123456789ABCDEF";

/// Writes `byte` as two uppercase hex digits.
#[inline]
fn write_upper_hex<W: Write>(out: &mut W, byte: u8) -> std::fmt::Result {
    let buf = [
        UPPER_HEX_DIGITS[(byte >> 4) as usize],
        UPPER_HEX_DIGITS[(byte & 0x0f) as usize],
    ];
    // SAFETY: both bytes come from the ASCII UPPER_HEX_DIGITS table, so `buf` is valid UTF-8.
    out.write_str(unsafe { std::str::from_utf8_unchecked(&buf) })
}

/// Writes `byte` reinterpreted as a signed decimal, as Spark does when printing a byte array.
#[inline]
fn write_i8<W: Write>(out: &mut W, byte: u8) -> std::fmt::Result {
    let value = byte as i8;
    let mut magnitude = value.unsigned_abs();
    // At most "-128": a sign and three digits, filled from the end.
    let mut buf = [0u8; 4];
    let mut start = buf.len();
    loop {
        start -= 1;
        buf[start] = b'0' + magnitude % 10;
        magnitude /= 10;
        if magnitude == 0 {
            break;
        }
    }
    if value < 0 {
        start -= 1;
        buf[start] = b'-';
    }
    // SAFETY: `buf[start..]` holds only ASCII digits and an optional '-', so it is valid UTF-8.
    out.write_str(unsafe { std::str::from_utf8_unchecked(&buf[start..]) })
}

/// Writes the bytes of `value` between square brackets, encoded with `encode` and joined by
/// `separator`.
fn write_bracketed<W: Write>(
    out: &mut W,
    value: &[u8],
    separator: &str,
    encode: fn(&mut W, u8) -> std::fmt::Result,
) -> std::fmt::Result {
    out.write_char('[')?;
    for (i, byte) in value.iter().enumerate() {
        if i > 0 {
            out.write_str(separator)?;
        }
        encode(out, *byte)?;
    }
    out.write_char(']')
}

struct StringOutputSize {
    size: Option<usize>,
    limit: usize,
}

impl Write for StringOutputSize {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.add(Some(value.len()))
    }
}

impl StringOutputSize {
    fn add(&mut self, bytes: Option<usize>) -> std::fmt::Result {
        self.size = self.size.and_then(|n| n.checked_add(bytes?));
        match self.size {
            Some(n) if n <= self.limit => Ok(()),
            _ => Err(std::fmt::Error),
        }
    }
}

fn binary_string_output_size<O: OffsetSizeTrait>(
    input: &GenericByteArray<GenericBinaryType<O>>,
    style: Option<BinaryOutputStyle>,
    limit: usize,
) -> DataFusionResult<usize> {
    let mut size = StringOutputSize {
        size: Some(0),
        limit,
    };
    for value in input.iter().flatten() {
        let result = match style {
            None | Some(BinaryOutputStyle::Utf8) => write_utf8_spark_lossy(value, &mut size),
            Some(BinaryOutputStyle::Basic) => write_bracketed(&mut size, value, ", ", write_i8),
            Some(BinaryOutputStyle::Base64) => {
                size.add((value.len() / 3).checked_mul(4).and_then(|n| {
                    n.checked_add(if value.len() % 3 == 0 {
                        0
                    } else {
                        value.len() % 3 + 1
                    })
                }))
            }
            Some(BinaryOutputStyle::Hex) => size.add(value.len().checked_mul(2)),
            Some(BinaryOutputStyle::HexDiscrete) => size.add(
                value
                    .len()
                    .checked_mul(3)
                    .and_then(|n| n.checked_add(if value.is_empty() { 2 } else { 1 })),
            ),
        };
        if result.is_err() {
            break;
        }
    }
    checked_output_size("binary-to-string cast", size.size, limit)
}

/// Casts a binary array to a string array. Without a binary output style, or with the `UTF8`
/// style, the bytes are decoded the way the JVM's `new String(bytes, UTF_8)` does, replacing each
/// ill-formed sequence with U+FFFD. Spark's `Cast` keeps the bytes, so the strings match what
/// Spark returns but byte-level results can differ (#4764). Valid input is copied once, or
/// shares the input's buffers when a scan adapts its schema, where the reader owns them. A plain
/// cast can run on a batch imported over the Arrow C stream, where each buffer keeps the whole
/// batch alive, wide sibling columns included, for as long as a sort or a join holds the result.
///
/// The other styles mimic the [BinaryFormatter]: https://github.com/apache/spark/blob/v4.0.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/ToStringBase.scala#L449-L468
/// used by SparkSQL's ToPrettyString expression.
/// The BinaryFormatter was [introduced]: https://issues.apache.org/jira/browse/SPARK-47911 in Spark 4.0.0
/// Before Spark 4.0.0, the default is SPACE_DELIMITED_UPPERCASE_HEX
fn cast_binary_to_string<O: OffsetSizeTrait>(
    array: &dyn Array,
    spark_cast_options: &SparkCastOptions,
) -> Result<ArrayRef, ArrowError> {
    let limit = if O::IS_LARGE {
        i64::MAX as usize
    } else {
        i32::MAX as usize
    };
    cast_binary_to_string_with_limit::<O>(array, spark_cast_options, limit)
}

fn cast_binary_to_string_with_limit<O: OffsetSizeTrait>(
    array: &dyn Array,
    spark_cast_options: &SparkCastOptions,
    limit: usize,
) -> Result<ArrayRef, ArrowError> {
    let input = array
        .as_any()
        .downcast_ref::<GenericByteArray<GenericBinaryType<O>>>()
        .unwrap();

    let num_rows = input.len();
    let offsets = input.value_offsets();
    let start = offsets[0].as_usize();
    let end = offsets[num_rows].as_usize();
    // Bytes of the non-null rows. A null row can still span bytes, for example after `nullif`.
    // Each run of non-null rows is one subtraction, so sparse nulls don't cost a pass over the rows.
    let live_bytes = match input.nulls().filter(|nulls| nulls.null_count() > 0) {
        Some(nulls) => nulls
            .valid_slices()
            .map(|(from, to)| offsets[to].as_usize() - offsets[from].as_usize())
            .sum(),
        None => end - start,
    };

    // Check the bytes the rows span once. If they are valid UTF-8, copy them, or reuse the
    // input's buffers when the reader owns them and the rows fill at least half of their
    // allocations; otherwise copy the rows in the valid prefix and decode the rest. Skip this
    // when null rows span more than half of those bytes: decoding the live rows one at a time
    // then reads less and returns a compact buffer instead of keeping the null rows' bytes alive.
    let utf8_style = matches!(
        spark_cast_options.binary_output_style,
        None | Some(BinaryOutputStyle::Utf8)
    );
    let mut valid_prefix = "";
    let mut checked = false;
    if utf8_style && live_bytes >= (end - start).div_ceil(2) {
        checked = true;
        let data = input.value_data();
        match std::str::from_utf8(&data[start..end]) {
            Ok(valid) => {
                // An offset splits a code point only if it points at a continuation byte.
                // The span check only matters for the smaller limits injected by tests;
                // production binary offsets already enforce the corresponding string limit.
                if end - start <= limit
                    && offsets.iter().all(|offset| {
                        let offset = offset.as_usize();
                        offset == end || !matches!(data[offset], 0x80..=0xBF)
                    })
                {
                    // Reuse a buffer only when the reader owns it and the rows fill at least
                    // half of its allocation. A slice of a large array shares the whole
                    // allocation, and memory accounting such as a sort's charges all of it to
                    // every batch that holds it, so the offsets, values and validity bitmap are
                    // copied then, without decoding the values again. An imported buffer reports
                    // its length as its capacity, so it is told apart by the caller instead.
                    let share = spark_cast_options.is_adapting_schema;
                    let offset_buffer = input.offsets().inner().inner();
                    let offsets =
                        if share && start == 0 && fills(offset_buffer, offset_buffer.len()) {
                            input.offsets().clone()
                        } else {
                            // Rebases a slice's offsets onto the narrowed value buffer.
                            OffsetBuffer::from_lengths(input.offsets().lengths())
                        };
                    let values = if share && fills(input.values(), end - start) {
                        input.values().slice_with_length(start, end - start)
                    } else {
                        Buffer::from_slice_ref(&data[start..end])
                    };
                    let nulls = input.nulls().map(|nulls| {
                        if share && fills(nulls.buffer(), nulls.len().div_ceil(8)) {
                            nulls.clone()
                        } else {
                            // `sliced` shares the bitmap when the slice starts on a byte boundary.
                            let bits = Buffer::from_slice_ref(nulls.inner().sliced());
                            NullBuffer::new(BooleanBuffer::new(bits, 0, nulls.len()))
                        }
                    });
                    // SAFETY: the value buffer is valid UTF-8 and every offset falls on a char
                    // boundary, which is what `GenericStringArray::try_new` checks.
                    let strings =
                        unsafe { GenericStringArray::<O>::new_unchecked(offsets, values, nulls) };
                    return Ok(Arc::new(strings));
                }
                valid_prefix = valid;
            }
            // SAFETY: `valid_up_to` is the length of the longest prefix that is valid UTF-8.
            Err(error) => {
                valid_prefix =
                    unsafe { std::str::from_utf8_unchecked(&data[start..][..error.valid_up_to()]) }
            }
        }
    }

    let style = spark_cast_options.binary_output_style;
    let upper = match style {
        None | Some(BinaryOutputStyle::Utf8) => live_bytes.checked_mul(3),
        Some(BinaryOutputStyle::Basic) => live_bytes
            .checked_mul(6)
            .and_then(|n| n.checked_add(num_rows.checked_mul(2)?)),
        Some(BinaryOutputStyle::Base64) => live_bytes
            .div_ceil(3)
            .checked_mul(4)
            .and_then(|n| n.checked_add(num_rows.saturating_sub(1).checked_mul(4)?)),
        Some(BinaryOutputStyle::Hex) => live_bytes.checked_mul(2),
        Some(BinaryOutputStyle::HexDiscrete) => live_bytes
            .checked_mul(3)
            .and_then(|n| n.checked_add(num_rows.checked_mul(2)?)),
    };
    let capacity = if let Some(upper) = upper.filter(|&n| n <= limit) {
        // Keep the existing tight reservation for a mostly valid UTF-8 batch. The separate
        // upper bound also covers rows whose offsets split a code point in the valid prefix.
        if utf8_style {
            if checked {
                valid_prefix.len() + 3 * live_bytes.saturating_sub(valid_prefix.len())
            } else {
                live_bytes
            }
        } else {
            upper
        }
    } else {
        binary_string_output_size(input, style, limit)
            .map_err(|e| ArrowError::ComputeError(e.to_string()))?
    };

    let mut builder = GenericStringBuilder::<O>::with_capacity(num_rows, capacity);
    // Base64 is the only style that cannot encode straight into the builder.
    let mut base64_buffer = String::new();
    for (value, range) in input.iter().zip(offsets.windows(2)) {
        let Some(value) = value else {
            // The previous iteration always finalized its row with `append_value("")`, so no
            // bytes are pending in the builder here; a future edit that adds a `continue` or
            // an early return inside the match below would break that invariant.
            builder.append_null();
            continue;
        };
        // Encode directly into the builder's value buffer; `append_value("")` then terminates
        // the row. Writing to the builder is infallible.
        let written = match spark_cast_options.binary_output_style {
            // Default CAST(binary AS string) and the UTF8 ToPrettyString style (Spark 4.0+) both
            // render via `new String(bytes, UTF_8)`. Values in the valid prefix are copied as is;
            // the rest go through the shared JVM-compatible lossy decoder so ill-formed bytes
            // become U+FFFD (matching Spark) instead of being reinterpreted unchecked (UB) or
            // panicking on non-UTF-8 input (#4488, #4763). Divergence for byte-level round-trips
            // such as CAST(CAST(x AS string) AS binary) and value identity is documented in the
            // compatibility guide and tracked by #4764.
            None | Some(BinaryOutputStyle::Utf8) => {
                let row_start = range[0].as_usize() - start;
                let row_end = range[1].as_usize() - start;
                match valid_prefix.get(row_start..row_end) {
                    Some(valid) => builder.write_str(valid),
                    None => {
                        // The row holds the first ill-formed sequence, follows it, or starts or
                        // ends inside a code point. Copy the part of it that was checked when
                        // the row starts on a character boundary, and decode only the rest: the
                        // decoder restarts at every boundary, so the result is the same as
                        // decoding the whole row.
                        let validated = valid_prefix
                            .get(row_start..row_end.min(valid_prefix.len()))
                            .unwrap_or("");
                        builder.write_str(validated).and_then(|()| {
                            write_utf8_spark_lossy(&value[validated.len()..], &mut builder)
                        })
                    }
                }
            }
            Some(BinaryOutputStyle::Basic) => write_bracketed(&mut builder, value, ", ", write_i8),
            Some(BinaryOutputStyle::Base64) => {
                base64_buffer.clear();
                BASE64_STANDARD_NO_PAD.encode_string(value, &mut base64_buffer);
                builder.write_str(&base64_buffer)
            }
            Some(BinaryOutputStyle::Hex) => value
                .iter()
                .try_for_each(|byte| write_upper_hex(&mut builder, *byte)),
            // Spark's default SPACE_DELIMITED_UPPERCASE_HEX
            Some(BinaryOutputStyle::HexDiscrete) => {
                write_bracketed(&mut builder, value, " ", write_upper_hex)
            }
        };
        written.expect("writing to a string builder cannot fail");
        builder.append_value("");
    }
    let strings = builder.finish();
    // A replacement that grows the value buffer past its capacity doubles the allocation, which
    // memory accounting then charges in full. Return a compact copy when the rows fill less than
    // half of it.
    if utf8_style && !fills(strings.values(), strings.values().len()) {
        let values = Buffer::from_slice_ref(strings.values().as_slice());
        let (offsets, _, nulls) = strings.into_parts();
        // SAFETY: the builder produced valid UTF-8 and offsets on character boundaries, and
        // only the value buffer's allocation changes.
        let strings = unsafe { GenericStringArray::<O>::new_unchecked(offsets, values, nulls) };
        return Ok(Arc::new(strings));
    }
    Ok(Arc::new(strings))
}

/// True when the `used` bytes of `buffer` fill at least half of its allocation, which is when
/// sharing the buffer costs less than a compact copy.
fn fills(buffer: &Buffer, used: usize) -> bool {
    2 * used >= buffer.capacity()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        BinaryArray, Decimal128Array, ListArray, NullArray, PrimitiveArray, StringArray,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{Field, Fields, Int32Type, TimestampMicrosecondType};
    use datafusion_comet_common::decode_utf8_spark_lossy;

    fn check_binary_cast_limits<O: OffsetSizeTrait>() {
        let input = GenericByteArray::<GenericBinaryType<O>>::from(vec![
            Some(&[0xff, 0x80][..]),
            None,
            Some(&b"a"[..]),
            Some(&b""[..]),
        ]);
        for style in [
            None,
            Some(BinaryOutputStyle::Utf8),
            Some(BinaryOutputStyle::Basic),
            Some(BinaryOutputStyle::Base64),
            Some(BinaryOutputStyle::Hex),
            Some(BinaryOutputStyle::HexDiscrete),
        ] {
            let mut options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
            options.binary_output_style = style;
            let expected = cast_binary_to_string::<O>(&input, &options).unwrap();
            let size = expected.as_string::<O>().value_data().len();
            let error =
                cast_binary_to_string_with_limit::<O>(&input, &options, size - 1).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("binary-to-string cast output size"),
                "{error}"
            );
            assert!(error.to_string().contains("reduce spark.comet.batchSize"));
            let actual = cast_binary_to_string_with_limit::<O>(&input, &options, size).unwrap();
            assert_eq!(actual.as_ref(), expected.as_ref());
        }
    }

    #[test]
    fn binary_cast_checks_each_style_at_the_exact_batch_limit() {
        check_binary_cast_limits::<i32>();
        check_binary_cast_limits::<i64>();
        let mut size = StringOutputSize {
            size: Some(usize::MAX),
            limit: usize::MAX,
        };
        assert!(size.write_str("a").is_err());
        assert_eq!(size.size, None);
    }

    #[test]
    fn binary_cast_limit_handles_surrogates_and_split_code_points() {
        let options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let input = BinaryArray::from(vec![&[0xed, 0xa0, 0x80][..]]);
        let out = cast_binary_to_string_with_limit::<i32>(&input, &options, 3).unwrap();
        assert_eq!(out.as_string::<i32>().value(0), "\u{fffd}");
        assert!(cast_binary_to_string_with_limit::<i32>(&input, &options, 2).is_err());
        // The whole buffer validates, but each row needs a replacement character.
        let input = BinaryArray::new(
            OffsetBuffer::new(vec![0, 1, 2].into()),
            Buffer::from("é".as_bytes()),
            None,
        );
        assert!(cast_binary_to_string_with_limit::<i32>(&input, &options, 5).is_err());
        let out = cast_binary_to_string_with_limit::<i32>(&input, &options, 6).unwrap();
        assert_eq!(
            out.as_string::<i32>(),
            &StringArray::from(vec!["\u{fffd}", "\u{fffd}"])
        );
    }

    #[test]
    fn binary_cast_limit_ignores_hidden_bytes_and_counts_base64_per_row() {
        let input = BinaryArray::new(
            OffsetBuffer::new(vec![0, 64, 65, 66].into()),
            Buffer::from(vec![b'a'; 66]),
            Some(NullBuffer::from(vec![false, true, true])),
        );
        let mut options = scan_cast_options();
        for style in [
            None,
            Some(BinaryOutputStyle::Utf8),
            Some(BinaryOutputStyle::Basic),
            Some(BinaryOutputStyle::Base64),
            Some(BinaryOutputStyle::Hex),
            Some(BinaryOutputStyle::HexDiscrete),
        ] {
            options.binary_output_style = style;
            let visible = input.slice(1, 2);
            let expected = cast_binary_to_string::<i32>(&visible, &options).unwrap();
            let size = expected.as_string::<i32>().value_data().len();
            let out = cast_binary_to_string_with_limit::<i32>(&input, &options, size).unwrap();
            assert!(out.is_null(0));
            assert_eq!(out.slice(1, 2).as_ref(), expected.as_ref());
            assert!(cast_binary_to_string_with_limit::<i32>(&input, &options, size - 1).is_err());
            for null in [input.slice(0, 1), input.slice(0, 0)] {
                let out = cast_binary_to_string_with_limit::<i32>(&null, &options, 0).unwrap();
                assert!(out.as_string::<i32>().value_data().is_empty());
            }
        }
    }

    #[test]
    fn test_cast_to_dictionary_is_rejected() {
        let error = cast_array(
            Arc::new(StringArray::from(vec!["a"])),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
        )
        .unwrap_err();

        assert!(error
            .to_string()
            .contains("Spark cannot specify dictionary types as cast targets"));
    }

    #[test]
    fn test_cast_decimal_to_decimal_ansi_overflow_returns_spark_error() {
        let cases = [
            (
                vec![None, Some(1), Some(-123_456_789)],
                DataType::Decimal128(10, 4),
                DataType::Decimal128(6, 2),
                "-12345.6789",
                6,
                2,
            ),
            (
                vec![None, Some(1), Some(-999)],
                DataType::Decimal128(3, 0),
                DataType::Decimal128(3, 2),
                "-999",
                3,
                2,
            ),
        ];

        for (values, input_type, output_type, expected_value, expected_precision, expected_scale) in
            cases
        {
            let input: ArrayRef =
                Arc::new(Decimal128Array::from(values).with_data_type(input_type));
            let error = cast_array(
                input,
                &output_type,
                &SparkCastOptions::new_without_timezone(EvalMode::Ansi),
            )
            .unwrap_err();

            match error {
                DataFusionError::External(error) => match error.downcast_ref::<SparkError>() {
                    Some(SparkError::NumericValueOutOfRange {
                        value,
                        precision,
                        scale,
                    }) => {
                        assert_eq!(value, expected_value);
                        assert_eq!(*precision, expected_precision);
                        assert_eq!(*scale, expected_scale);
                    }
                    other => panic!("expected NumericValueOutOfRange, got {other:?}"),
                },
                other => panic!("expected external SparkError, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_cast_decimal_to_int32_ansi_truncates_exactly() {
        let input: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                None,
                Some(-21_474_836_489_999_999),
                Some(21_474_836_479_999_999),
                Some(10_000_000_009_999_999),
            ])
            .with_data_type(DataType::Decimal128(18, 7)),
        );
        let output = cast_array(
            input,
            &DataType::Int32,
            &SparkCastOptions::new_without_timezone(EvalMode::Ansi),
        )
        .unwrap();
        let ints = output.as_primitive::<Int32Type>();
        assert!(ints.is_null(0));
        assert_eq!(ints.value(1), i32::MIN);
        assert_eq!(ints.value(2), i32::MAX);
        assert_eq!(ints.value(3), 1_000_000_000);

        for unscaled in [-21_474_836_490_000_000_i128, 21_474_836_480_000_000_i128] {
            let overflow_input: ArrayRef = Arc::new(
                Decimal128Array::from(vec![Some(unscaled)])
                    .with_data_type(DataType::Decimal128(18, 7)),
            );
            let error = cast_array(
                overflow_input,
                &DataType::Int32,
                &SparkCastOptions::new_without_timezone(EvalMode::Ansi),
            )
            .unwrap_err();
            match error {
                DataFusionError::External(error) => {
                    assert!(
                        matches!(
                            error.downcast_ref::<SparkError>(),
                            Some(SparkError::CastOverFlow { .. })
                        ),
                        "expected CastOverFlow, got {error:?}"
                    );
                }
                other => panic!("expected external SparkError, got {other:?}"),
            }
        }
    }

    #[test]
    fn utf8_cast_checks_decoded_row_lengths_against_offset_limit() {
        // C2 A2 spans two rows, each requiring a replacement. The surrogate in
        // the last row decodes to one replacement, for nine bytes in total.
        let input = BinaryArray::from_opt_vec(vec![
            Some(&[0xC2]),
            None,
            Some(&[0xA2]),
            Some(&[0xED, 0xA0, 0x80]),
        ]);
        let options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let output = cast_binary_to_string_with_limit::<i32>(&input, &options, 9).unwrap();
        assert_eq!(
            output.as_string::<i32>(),
            &StringArray::from(vec![
                Some("\u{fffd}"),
                None,
                Some("\u{fffd}"),
                Some("\u{fffd}"),
            ])
        );
        let error = cast_binary_to_string_with_limit::<i32>(&input, &options, 8).unwrap_err();
        assert!(matches!(
            error,
            ArrowError::ComputeError(message) if message.contains("binary-to-string cast output size")
        ));
    }

    #[test]
    fn test_cast_binary_to_string_replaces_invalid_utf8_jvm_compatibly() {
        // Invalid bytes are replaced with U+FFFD instead of reinterpreted as an invalid `str`,
        // and the granularity matches the JVM: the surrogate-range sequence [ED A0 80] collapses
        // to a single U+FFFD (Rust's `from_utf8_lossy` would emit three). Valid UTF-8 ("abc") is
        // preserved exactly and NULL stays NULL.
        let input = BinaryArray::from_opt_vec(vec![
            Some(&[0xFFu8, 0xFE][..]),
            None,
            Some("abc".as_bytes()),
            Some(&[0xEDu8, 0xA0, 0x80][..]),
        ]);
        // binary_output_style defaults to None, i.e. the plain (non-ToPrettyString) cast path.
        let cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");

        let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();

        let strings = result.as_string::<i32>();
        assert_eq!(strings.len(), 4);
        assert_eq!(strings.value(0), "\u{FFFD}\u{FFFD}");
        assert!(strings.is_null(1));
        assert_eq!(strings.value(2), "abc");
        assert_eq!(strings.value(3), "\u{FFFD}");
    }

    #[test]
    fn test_cast_binary_to_string_utf8_output_style_replaces_invalid_utf8() {
        // Spark's `binaryOutputStyle=UTF8` (Spark 4.0+) ToPrettyString formatter renders binary via
        // `new String(bytes, UTF_8)`. Previously this arm called `String::from_utf8(..).unwrap()`,
        // which panicked the executor on non-UTF-8 input. It must now decode JVM-compatibly-lossily,
        // matching the default cast path's replacement behavior.
        let input = BinaryArray::from_opt_vec(vec![
            Some(&[0xFFu8, 0xFE][..]),
            None,
            Some("abc".as_bytes()),
            Some(&[0xEDu8, 0xA0, 0x80][..]),
        ]);
        let mut cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        cast_options.binary_output_style = Some(BinaryOutputStyle::Utf8);

        let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();

        let strings = result.as_string::<i32>();
        assert_eq!(strings.len(), 4);
        assert_eq!(strings.value(0), "\u{FFFD}\u{FFFD}");
        assert!(strings.is_null(1));
        assert_eq!(strings.value(2), "abc");
        assert_eq!(strings.value(3), "\u{FFFD}");
    }

    #[test]
    fn test_cast_binary_to_string_styles() {
        let input: ArrayRef = Arc::new(BinaryArray::from_opt_vec(vec![
            Some(b"\x00\x01\xfe".as_slice()),
            Some(b"".as_slice()),
            None,
            Some(b"hi".as_slice()),
        ]));
        let cast = |style: Option<BinaryOutputStyle>| {
            let mut options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
            options.binary_output_style = style;
            let result = spark_cast(
                ColumnarValue::Array(Arc::clone(&input)),
                &DataType::Utf8,
                &options,
            )
            .unwrap()
            .into_array(input.len())
            .unwrap();
            let result = result.as_string::<i32>();
            (0..result.len())
                .map(|i| (!result.is_null(i)).then(|| result.value(i).to_string()))
                .collect::<Vec<_>>()
        };

        assert_eq!(
            cast(Some(BinaryOutputStyle::HexDiscrete)),
            vec![
                Some("[00 01 FE]".to_string()),
                Some("[]".to_string()),
                None,
                Some("[68 69]".to_string()),
            ]
        );
        assert_eq!(
            cast(Some(BinaryOutputStyle::Hex)),
            vec![
                Some("0001FE".to_string()),
                Some("".to_string()),
                None,
                Some("6869".to_string()),
            ]
        );
        assert_eq!(
            cast(Some(BinaryOutputStyle::Basic)),
            vec![
                Some("[0, 1, -2]".to_string()),
                Some("[]".to_string()),
                None,
                Some("[104, 105]".to_string()),
            ]
        );
        assert_eq!(
            cast(Some(BinaryOutputStyle::Base64)),
            vec![
                Some("AAH+".to_string()),
                Some("".to_string()),
                None,
                Some("aGk".to_string()),
            ]
        );
    }

    #[test]
    fn test_cast_binary_to_string_default_style_valid_utf8_through_spark_cast() {
        // Exercises the default cast path through the public `spark_cast` entry point. Invalid bytes
        // decode JVM-compatibly-lossily to U+FFFD (#4763), while valid multi-byte UTF-8 ("héllo") is
        // preserved exactly.
        let input: ArrayRef = Arc::new(BinaryArray::from_opt_vec(vec![
            Some(b"\xff\xfe".as_slice()),
            None,
            Some("héllo".as_bytes()),
        ]));
        let options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let result = spark_cast(
            ColumnarValue::Array(Arc::clone(&input)),
            &DataType::Utf8,
            &options,
        )
        .unwrap()
        .into_array(input.len())
        .unwrap();
        let result = result.as_string::<i32>();
        assert_eq!(result.value(0), "\u{FFFD}\u{FFFD}");
        assert!(result.is_null(1));
        assert_eq!(result.value(2), "héllo");
    }

    /// Cast options of a scan adapting its schema, where the reader owns the input's buffers
    /// and a valid input can share them.
    fn scan_cast_options() -> SparkCastOptions {
        let mut cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        cast_options.is_adapting_schema = true;
        cast_options
    }

    #[test]
    fn test_cast_binary_to_string_valid_utf8_reuses_buffers() {
        use arrow::buffer::NullBuffer;

        // The rows fill the value buffer's allocation, which a builder would round up.
        let input = BinaryArray::new(
            OffsetBuffer::new(vec![0, 6, 6, 6].into()),
            Buffer::from_vec("héllo".as_bytes().to_vec()),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        for style in [None, Some(BinaryOutputStyle::Utf8)] {
            let mut cast_options = scan_cast_options();
            cast_options.binary_output_style = style;

            let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();

            let strings = result.as_string::<i32>();
            assert_eq!(strings.values().as_ptr(), input.values().as_ptr());
            assert_eq!(strings.nulls(), input.nulls());
            assert_eq!(strings.value(0), "héllo");
            assert!(strings.is_null(1));
            assert_eq!(strings.value(2), "");
        }
    }

    /// Outside a scan, the input may be a batch imported over the Arrow C stream, where each
    /// buffer keeps the whole batch alive. A plain cast copies the valid bytes once instead.
    #[test]
    fn test_cast_binary_to_string_outside_scan_copies_valid_utf8() {
        let cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let payload = [b'a'; 1024];
        let input = BinaryArray::from_opt_vec(
            (0..64)
                .map(|i| (i % 8 != 3).then_some(payload.as_slice()))
                .collect(),
        );
        for input in [input.clone(), input.slice(8, 48)] {
            let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();
            let strings = result.as_string::<i32>();
            assert_ne!(strings.values().as_ptr(), input.value(0).as_ptr());
            assert_ne!(
                strings.value_offsets().as_ptr(),
                input.value_offsets().as_ptr()
            );
            assert_ne!(
                strings.nulls().unwrap().buffer().as_ptr(),
                input.nulls().unwrap().buffer().as_ptr()
            );
            // The copies are compact and hold the same rows, rebased to the slice's bytes.
            let offsets = input.value_offsets();
            let bytes = &input.value_data()[offsets[0] as usize..offsets[input.len()] as usize];
            assert_eq!(strings.value_data(), bytes);
            assert!(strings.values().capacity() < bytes.len() + 128);
            assert_eq!(strings.value_offsets()[0], 0);
            assert!(strings.offsets().lengths().eq(input.offsets().lengths()));
            assert_eq!(strings.nulls(), input.nulls());
            assert_eq!(strings.value(0).as_bytes(), payload);
            assert!(strings.is_null(3));
        }

        let no_nulls = BinaryArray::from(vec![payload.as_slice(); 8]);
        let result = cast_binary_to_string::<i32>(&no_nulls, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_ne!(strings.values().as_ptr(), no_nulls.value(0).as_ptr());
        assert!(strings.nulls().is_none());
        assert_eq!(strings.value_offsets(), no_nulls.value_offsets());
        assert_eq!(strings.value(7).as_bytes(), payload);
    }

    #[test]
    fn test_cast_binary_to_string_null_prefix_does_not_double_capacity() {
        use arrow::buffer::{Buffer, NullBuffer};

        let mut bytes = vec![b'a'; 8195];
        bytes[8194] = 0xff;
        let input = BinaryArray::new(
            OffsetBuffer::new(vec![0, 3, 8195].into()),
            Buffer::from(bytes),
            Some(NullBuffer::from(vec![false, true])),
        );
        let options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let result = cast_binary_to_string::<i32>(&input, &options).unwrap();
        let strings = result.as_string::<i32>();
        assert!(strings.is_null(0));
        assert_eq!(strings.value(1), format!("{}\u{fffd}", "a".repeat(8191)));
        assert_eq!(strings.values().len(), 8194);
        assert!(strings.values().capacity() < 8194 + 128);
    }

    #[test]
    fn test_cast_binary_to_string_invalid_bytes_under_null_fall_back() {
        use arrow::buffer::{Buffer, NullBuffer};

        let cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");

        let under_null = BinaryArray::new(
            OffsetBuffer::new(vec![0, 3, 4, 6].into()),
            Buffer::from(b"abc\xff\xc3\xa9".as_slice()),
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let result = cast_binary_to_string::<i32>(&under_null, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.len(), 3);
        assert_eq!(strings.value(0), "abc");
        assert!(strings.is_null(1));
        assert_eq!(strings.value(2), "é");

        // An offset that splits a code point turns both halves into U+FFFD.
        let split = BinaryArray::from(vec![b"\xc3".as_slice(), b"\xa9".as_slice()]);
        let result = cast_binary_to_string::<i32>(&split, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.value(0), "\u{FFFD}");
        assert_eq!(strings.value(1), "\u{FFFD}");
    }

    #[test]
    fn test_cast_binary_to_string_slice_checks_only_its_rows() {
        use arrow::buffer::NullBuffer;

        let cast_options = scan_cast_options();
        // `\xff`, `ab`, null, `cé` and `\xff`, in a value buffer exactly as large as its bytes.
        let parent = BinaryArray::new(
            OffsetBuffer::new(vec![0, 1, 3, 3, 6, 7].into()),
            Buffer::from_vec(b"\xffabc\xc3\xa9\xff".to_vec()),
            Some(NullBuffer::from(vec![true, true, false, true, true])),
        );

        let valid = parent.slice(1, 3);
        let result = cast_binary_to_string::<i32>(&valid, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.values().as_ptr(), valid.value(0).as_ptr());
        assert_eq!(strings.value_data(), "abcé".as_bytes());
        assert_eq!(strings.value_offsets(), [0, 2, 2, 5]);
        assert_eq!(strings.nulls(), valid.nulls());
        assert_eq!(strings.value(0), "ab");
        assert!(strings.is_null(1));
        assert_eq!(strings.value(2), "cé");

        // In a slice with an invalid row, the rows before it are unchanged and it becomes U+FFFD.
        let invalid = parent.slice(1, 4);
        let result = cast_binary_to_string::<i32>(&invalid, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.len(), 4);
        assert_eq!(strings.value(0), "ab");
        assert!(strings.is_null(1));
        assert_eq!(strings.value(2), "cé");
        assert_eq!(strings.value(3), "\u{FFFD}");

        // An offset inside a slice that splits a code point turns both halves into U+FFFD.
        let split = BinaryArray::from(vec![
            b"\xff".as_slice(),
            b"\xc3".as_slice(),
            b"\xa9".as_slice(),
        ])
        .slice(1, 2);
        let result = cast_binary_to_string::<i32>(&split, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.value(0), "\u{FFFD}");
        assert_eq!(strings.value(1), "\u{FFFD}");
    }

    #[test]
    fn test_cast_binary_to_string_small_slice_gets_compact_copy() {
        use arrow::buffer::MutableBuffer;

        let cast_options = scan_cast_options();
        let payload = [b'a'; 1024];
        let parent = BinaryArray::from(vec![payload.as_slice(); 64]);

        // The slice's bytes fill an eighth of the allocation it shares, so they are copied.
        let small = parent.slice(16, 8);
        let result = cast_binary_to_string::<i32>(&small, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_ne!(strings.values().as_ptr(), small.value(0).as_ptr());
        assert_eq!(strings.value_data().len(), 8 * payload.len());
        assert!(strings.values().capacity() < 2 * 8 * payload.len());
        assert_eq!(strings.value_offsets()[0], 0);
        assert!((0..8).all(|i| strings.value(i).as_bytes() == payload));

        // The first slice's offsets need no rebasing, but they fill little of the parent's
        // offsets allocation, so they are rebuilt as well.
        let first = parent.slice(0, 8);
        let result = cast_binary_to_string::<i32>(&first, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_ne!(strings.values().as_ptr(), first.value(0).as_ptr());
        assert_ne!(
            strings.value_offsets().as_ptr(),
            first.value_offsets().as_ptr()
        );
        assert_eq!(strings.value_offsets(), first.value_offsets());

        // An unsliced array whose value buffer is oversized keeps its offsets.
        let mut oversized = MutableBuffer::with_capacity(8 * payload.len());
        oversized.extend_from_slice(&payload);
        let unsliced = BinaryArray::new(
            OffsetBuffer::new(vec![0, 1024].into()),
            oversized.into(),
            None,
        );
        let result = cast_binary_to_string::<i32>(&unsliced, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_ne!(strings.values().as_ptr(), unsliced.value(0).as_ptr());
        assert_eq!(
            strings.value_offsets().as_ptr(),
            unsliced.value_offsets().as_ptr()
        );
        assert_eq!(strings.value(0).as_bytes(), payload);

        // A slice whose bytes fill at least half of it still reuses the buffer.
        let large = parent.slice(16, 40);
        let result = cast_binary_to_string::<i32>(&large, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.values().as_ptr(), large.value(0).as_ptr());
        assert_eq!(strings.value_data().len(), 40 * payload.len());
    }

    #[test]
    fn test_cast_binary_to_string_small_slice_gets_compact_nulls() {
        let cast_options = scan_cast_options();
        // One null row in every eight, like a nullable grouped key that is emitted in slices.
        let parent = BinaryArray::from_opt_vec(
            (0..4096)
                .map(|i| (i % 8 != 3).then_some(b"ab".as_slice()))
                .collect(),
        );
        let parent_nulls = parent.nulls().unwrap().buffer();

        // The slice's bits fill a thirty-second of the parent's bitmap, so they are copied,
        // whether or not the slice starts on a byte boundary.
        for offset in [1024, 1027] {
            let small = parent.slice(offset, 128);
            let result = cast_binary_to_string::<i32>(&small, &cast_options).unwrap();
            let strings = result.as_string::<i32>();
            let nulls = strings.nulls().unwrap();
            assert_ne!(nulls.buffer().as_ptr(), parent_nulls.as_ptr());
            assert!(2 * nulls.buffer().capacity() < parent_nulls.capacity());
            assert_eq!(strings.nulls(), small.nulls());
            assert_eq!(strings.null_count(), 16);
        }

        // A slice whose bits fill at least half of the bitmap shares it.
        let large = parent.slice(1024, 3072);
        let result = cast_binary_to_string::<i32>(&large, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(
            strings.nulls().unwrap().buffer().as_ptr(),
            large.nulls().unwrap().buffer().as_ptr()
        );
        assert_eq!(strings.nulls(), large.nulls());
    }

    #[test]
    fn test_cast_binary_to_string_mostly_null_copies_live_rows() {
        use arrow::buffer::NullBuffer;

        let cast_options = scan_cast_options();
        let payload = [b'a'; 1024];
        let values = BinaryArray::from(vec![payload.as_slice(); 64]);
        let with_nulls = |live: &dyn Fn(usize) -> bool| {
            let nulls = NullBuffer::from((0..64).map(live).collect::<Vec<_>>());
            BinaryArray::new(
                values.offsets().clone(),
                values.values().clone(),
                Some(nulls),
            )
            .slice(16, 32)
        };

        // Nulls hide most of the slice's bytes: only the two live rows are copied.
        let mostly_null = with_nulls(&|i| i == 20 || i == 40);
        let result = cast_binary_to_string::<i32>(&mostly_null, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_ne!(strings.values().as_ptr(), mostly_null.value(0).as_ptr());
        assert_eq!(strings.value_data().len(), 2 * payload.len());
        assert!(strings.values().capacity() < 4 * payload.len());
        assert_eq!(strings.null_count(), 30);
        assert_eq!(strings.value(4).as_bytes(), payload);
        assert_eq!(strings.value(24).as_bytes(), payload);

        // Nulls hide less than half: the slice's bytes are checked and reused.
        let mostly_live = with_nulls(&|i| i % 4 != 0);
        let result = cast_binary_to_string::<i32>(&mostly_live, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.values().as_ptr(), mostly_live.value(0).as_ptr());
        assert_eq!(strings.nulls(), mostly_live.nulls());
    }

    /// One null per 128 short rows still takes the fast path, which counts the live bytes by
    /// run of non-null rows rather than by row.
    #[test]
    fn test_cast_binary_to_string_sparse_nulls_share_buffer() {
        let cast_options = scan_cast_options();
        let rows: Vec<Option<&[u8]>> = (0..8192)
            .map(|i| (i % 128 != 127).then_some(b"eightbyt".as_slice()))
            .collect();
        let input = BinaryArray::from(rows);
        let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.values().as_ptr(), input.value(0).as_ptr());
        assert_eq!(strings.null_count(), 64);
        assert_eq!(strings.value(126), "eightbyt");
        assert!(strings.is_null(127));

        // Null rows that span bytes count for nothing, run by run.
        let hidden = BinaryArray::new(
            input.offsets().clone(),
            input.values().clone(),
            Some(NullBuffer::from(
                (0..8192).map(|i| i % 2 == 0).collect::<Vec<_>>(),
            )),
        );
        let result = cast_binary_to_string::<i32>(&hidden, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.values().as_ptr(), hidden.value(0).as_ptr());
        assert_eq!(strings.null_count(), 4096);
    }

    /// The rows from the first ill-formed sequence on decode one at a time. The row that holds
    /// it reuses its checked prefix, and a row that starts or ends inside a code point is decoded
    /// whole; both match decoding each row on its own.
    #[test]
    fn test_cast_binary_to_string_row_decoding_matches_per_row_decoding() {
        let cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let wide = "é".repeat(50_000).into_bytes();
        let truncated: Vec<u8> = [wide.as_slice(), b"abc", &[0xE9]].concat();
        let rows: Vec<Vec<u8>> = vec![
            "é".as_bytes().to_vec(),
            truncated,
            b"ok".to_vec(),
            vec![0xC3],
            vec![0xA9, 0xFF, b'x'],
            vec![0xFF],
            "日本".as_bytes().to_vec(),
        ];
        // Rows 3 and 4 split a code point between them, so the span of all rows is valid up to
        // row 1's truncated byte and row 3 starts on a boundary while row 4 does not.
        for (first, last) in [(0, 7), (3, 7), (0, 4), (1, 2)] {
            let input = BinaryArray::from_iter_values(rows[first..last].iter());
            let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();
            let strings = result.as_string::<i32>();
            for (i, row) in rows[first..last].iter().enumerate() {
                assert_eq!(
                    strings.value(i),
                    decode_utf8_spark_lossy(row),
                    "rows {first}..{last}, row {i}"
                );
            }
        }

        // A slice whose first row is the one with the truncated byte reuses its checked prefix.
        let input = BinaryArray::from_iter_values(rows.iter()).slice(1, 2);
        let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        assert_eq!(strings.value(0), decode_utf8_spark_lossy(&rows[1]));
        assert_eq!(strings.value(1), "ok");
    }

    /// A replacement that grows the builder's value buffer past its capacity doubles the
    /// allocation. The result holds a compact copy instead.
    #[test]
    fn test_cast_binary_to_string_fallback_buffer_is_compact() {
        let cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let payload = [b'a'; 64];
        let mut rows = vec![payload.as_slice(); 8191];
        let last = [b"aaaaaaaa".as_slice(), &[0xFF]].concat();
        rows.push(last.as_slice());
        let input = BinaryArray::from(rows);
        let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        let len = strings.values().len();
        assert_eq!(len, 8191 * 64 + 8 + 3);
        assert!(
            strings.values().capacity() < len + 128,
            "capacity {} for {len} bytes",
            strings.values().capacity()
        );
        assert_eq!(strings.value(0).as_bytes(), payload);
        assert_eq!(strings.value(8191), "aaaaaaaa\u{fffd}");

        // An ill-formed byte in the first row sizes the buffer for the worst case, which is
        // then compacted as well.
        let first = [&[0xFF], b"aaaaaaaa".as_slice()].concat();
        let mut rows = vec![first.as_slice()];
        rows.extend(std::iter::repeat_n(payload.as_slice(), 8191));
        let input = BinaryArray::from(rows);
        let result = cast_binary_to_string::<i32>(&input, &cast_options).unwrap();
        let strings = result.as_string::<i32>();
        let len = strings.values().len();
        assert!(strings.values().capacity() < len + 128);
        assert_eq!(strings.value(0), "\u{fffd}aaaaaaaa");
    }

    #[test]
    fn test_cast_unsupported_timestamp_to_date() {
        // Since datafusion uses chrono::Datetime internally not all dates representable by TimestampMicrosecondType are supported
        let timestamps: PrimitiveArray<TimestampMicrosecondType> = vec![i64::MAX].into();
        let cast_options = SparkCastOptions::new(EvalMode::Legacy, "UTC");
        let result = cast_array(
            Arc::new(timestamps.with_timezone("Europe/Copenhagen")),
            &DataType::Date32,
            &cast_options,
        );
        assert!(result.is_err())
    }

    #[test]
    fn test_cast_invalid_timezone() {
        let timestamps: PrimitiveArray<TimestampMicrosecondType> = vec![i64::MAX].into();
        let cast_options = SparkCastOptions::new(EvalMode::Legacy, "Not a valid timezone");
        let result = cast_array(
            Arc::new(timestamps.with_timezone("Europe/Copenhagen")),
            &DataType::Date32,
            &cast_options,
        );
        assert!(result.is_err())
    }

    #[test]
    fn test_cast_struct_to_utf8() {
        let a: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(2),
            None,
            Some(4),
            Some(5),
        ]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"]));
        let c: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::new(Field::new("a", DataType::Int32, true)), a),
            (Arc::new(Field::new("b", DataType::Utf8, true)), b),
        ]));
        let string_array = cast_array(
            c,
            &DataType::Utf8,
            &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
        )
        .unwrap();
        let string_array = string_array.as_string::<i32>();
        assert_eq!(5, string_array.len());
        assert_eq!(r#"{1, a}"#, string_array.value(0));
        assert_eq!(r#"{2, b}"#, string_array.value(1));
        assert_eq!(r#"{null, c}"#, string_array.value(2));
        assert_eq!(r#"{4, d}"#, string_array.value(3));
        assert_eq!(r#"{5, e}"#, string_array.value(4));
    }

    #[test]
    fn test_cast_struct_to_struct() {
        let a: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(2),
            None,
            Some(4),
            Some(5),
        ]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"]));
        let c: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::new(Field::new("a", DataType::Int32, true)), a),
            (Arc::new(Field::new("b", DataType::Utf8, true)), b),
        ]));
        // change type of "a" from Int32 to Utf8
        let fields = Fields::from(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let cast_array = spark_cast(
            ColumnarValue::Array(c),
            &DataType::Struct(fields),
            &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
        )
        .unwrap();
        if let ColumnarValue::Array(cast_array) = cast_array {
            assert_eq!(5, cast_array.len());
            let a = cast_array.as_struct().column(0).as_string::<i32>();
            assert_eq!("1", a.value(0));
        } else {
            unreachable!()
        }
    }

    /// Struct min/max casts its input this way to relabel nullable fields as non-nullable,
    /// so the values, including a UTC timestamp, must come through unchanged.
    #[test]
    fn test_cast_struct_relabels_nullable_fields_as_non_nullable() {
        let ts_type =
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into()));
        let ts: ArrayRef = Arc::new(
            PrimitiveArray::<TimestampMicrosecondType>::from(vec![-1, 0, 1]).with_timezone("UTC"),
        );
        let s: ArrayRef = Arc::new(StringArray::from(vec!["a", "中文", ""]));
        let inner_from = Fields::from(vec![Field::new("s", DataType::Utf8, true)]);
        let inner_to = Fields::from(vec![Field::new("s", DataType::Utf8, false)]);
        let inner: ArrayRef = Arc::new(StructArray::new(inner_from.clone(), vec![s], None));
        let from_fields = Fields::from(vec![
            Field::new("ts", ts_type.clone(), true),
            Field::new("inner", DataType::Struct(inner_from), true),
        ]);
        let to_fields = Fields::from(vec![
            Field::new("ts", ts_type, false),
            Field::new("inner", DataType::Struct(inner_to), false),
        ]);
        // The outer struct itself may be null.
        let outer: ArrayRef = Arc::new(StructArray::new(
            from_fields,
            vec![ts, inner],
            Some(vec![true, false, true].into()),
        ));
        let to_type = DataType::Struct(to_fields);

        let result = cast_array(
            Arc::clone(&outer),
            &to_type,
            &SparkCastOptions::new_without_timezone(EvalMode::Legacy),
        )
        .unwrap();

        assert_eq!(result.data_type(), &to_type);
        assert_eq!(result.nulls(), outer.nulls());
        let result = result.as_struct();
        let original = outer.as_struct();
        assert_eq!(result.column(0).as_ref(), original.column(0).as_ref());
        assert_eq!(
            result.column(1).as_struct().column(0).as_ref(),
            original.column(1).as_struct().column(0).as_ref()
        );
    }

    /// A null under a field relabeled as non-nullable must be an error, not a panic.
    #[test]
    fn test_cast_struct_to_non_nullable_field_with_null_returns_error() {
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        let from_fields = Fields::from(vec![Field::new("v", DataType::Int64, true)]);
        let to_fields = Fields::from(vec![Field::new("v", DataType::Int64, false)]);
        let array: ArrayRef = Arc::new(StructArray::new(from_fields, vec![values], None));

        let result = cast_array(
            array,
            &DataType::Struct(to_fields),
            &SparkCastOptions::new_without_timezone(EvalMode::Legacy),
        );

        assert!(result.is_err());
    }

    #[test]
    fn test_cast_nested_struct_to_struct_ansi_overflow_returns_error() {
        let inner_values: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(128), None]));
        let from_nested_fields =
            Fields::from(vec![Field::new("long_value", DataType::Int64, true)]);
        let nested: ArrayRef = Arc::new(StructArray::new(
            from_nested_fields.clone(),
            vec![inner_values],
            None,
        ));
        let from_fields = Fields::from(vec![Field::new(
            "nested",
            DataType::Struct(from_nested_fields),
            true,
        )]);
        let outer: ArrayRef = Arc::new(StructArray::new(from_fields, vec![nested], None));

        let to_nested_fields = Fields::from(vec![Field::new("byte_value", DataType::Int8, true)]);
        let to_fields = Fields::from(vec![Field::new(
            "renamed_nested",
            DataType::Struct(to_nested_fields),
            true,
        )]);
        let result = spark_cast(
            ColumnarValue::Array(outer),
            &DataType::Struct(to_fields),
            &SparkCastOptions::new(EvalMode::Ansi, "UTC"),
        );

        assert!(result.is_err());
    }

    #[test]
    fn test_cast_struct_to_struct_drop_column() {
        let a: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(2),
            None,
            Some(4),
            Some(5),
        ]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"]));
        let c: ArrayRef = Arc::new(StructArray::from(vec![
            (Arc::new(Field::new("a", DataType::Int32, true)), a),
            (Arc::new(Field::new("b", DataType::Utf8, true)), b),
        ]));
        // change type of "a" from Int32 to Utf8 and drop "b"
        let fields = Fields::from(vec![Field::new("a", DataType::Utf8, true)]);
        let cast_array = spark_cast(
            ColumnarValue::Array(c),
            &DataType::Struct(fields),
            &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
        )
        .unwrap();
        if let ColumnarValue::Array(cast_array) = cast_array {
            assert_eq!(5, cast_array.len());
            let struct_array = cast_array.as_struct();
            assert_eq!(1, struct_array.columns().len());
            let a = struct_array.column(0).as_string::<i32>();
            assert_eq!("1", a.value(0));
        } else {
            unreachable!()
        }
    }

    #[test]
    fn test_cast_string_array_to_string() {
        let values_array =
            StringArray::from(vec![Some("a"), Some("b"), Some("c"), Some("a"), None, None]);
        let offsets_buffer = OffsetBuffer::<i32>::new(vec![0, 3, 5, 6, 6].into());
        let item_field = Arc::new(Field::new("item", DataType::Utf8, true));
        let list_array = Arc::new(ListArray::new(
            item_field,
            offsets_buffer,
            Arc::new(values_array),
            None,
        ));
        let string_array =
            cast_array_to_string(&list_array, &SparkCastOptions::new(EvalMode::Legacy, "UTC"))
                .unwrap();
        let string_array = string_array.as_string::<i32>();
        assert_eq!(r#"[a, b, c]"#, string_array.value(0));
        assert_eq!(r#"[a, null]"#, string_array.value(1));
        assert_eq!(r#"[null]"#, string_array.value(2));
        assert_eq!(r#"[]"#, string_array.value(3));
    }

    #[test]
    fn test_cast_i32_array_to_string() {
        let values_array = Int32Array::from(vec![Some(1), Some(2), Some(3), Some(1), None, None]);
        let offsets_buffer = OffsetBuffer::<i32>::new(vec![0, 3, 5, 6, 6].into());
        let item_field = Arc::new(Field::new("item", DataType::Int32, true));
        let list_array = Arc::new(ListArray::new(
            item_field,
            offsets_buffer,
            Arc::new(values_array),
            None,
        ));
        let string_array =
            cast_array_to_string(&list_array, &SparkCastOptions::new(EvalMode::Legacy, "UTC"))
                .unwrap();
        let string_array = string_array.as_string::<i32>();
        assert_eq!(r#"[1, 2, 3]"#, string_array.value(0));
        assert_eq!(r#"[1, null]"#, string_array.value(1));
        assert_eq!(r#"[null]"#, string_array.value(2));
        assert_eq!(r#"[]"#, string_array.value(3));
    }

    #[test]
    fn test_cast_sliced_array_with_null_rows_to_string() {
        // A null row writes no bytes, so the rows after it must still start at the right offset,
        // and a sliced list reads its values from a non-zero offset into the child array.
        let list_array = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(0)]),
            Some(vec![Some(1), None]),
            None,
            Some(vec![]),
            None,
            Some(vec![Some(-2), Some(3)]),
        ]);
        let sliced = list_array.slice(1, 5);
        let string_array =
            cast_array_to_string(&sliced, &SparkCastOptions::new(EvalMode::Legacy, "UTC")).unwrap();
        let string_array = string_array.as_string::<i32>();
        assert_eq!(string_array.len(), 5);
        assert_eq!(string_array.value(0), "[1, null]");
        assert!(string_array.is_null(1));
        assert_eq!(string_array.value(2), "[]");
        assert!(string_array.is_null(3));
        assert_eq!(string_array.value(4), "[-2, 3]");
    }

    #[test]
    fn test_write_i8_matches_signed_display_for_every_byte() {
        for byte in 0..=u8::MAX {
            let mut out = String::new();
            write_i8(&mut out, byte).unwrap();
            assert_eq!(out, (byte as i8).to_string(), "byte {byte}");
        }
    }

    #[test]
    fn test_cast_array_of_nulls_to_array() {
        let offsets_buffer = OffsetBuffer::<i32>::new(vec![0, 2, 3, 3].into());
        let from_item_field = Arc::new(Field::new("item", DataType::Null, true));
        let from_array: ArrayRef = Arc::new(ListArray::new(
            from_item_field,
            offsets_buffer,
            Arc::new(NullArray::new(3)),
            None,
        ));

        let to_type = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let to_array = cast_array(
            from_array,
            &to_type,
            &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
        )
        .unwrap();

        let result = to_array.as_list::<i32>();
        assert_eq!(3, result.len());
        assert_eq!(result.value_offsets(), &[0, 2, 3, 3]);

        let values = result.values().as_primitive::<Int32Type>();
        assert_eq!(3, values.len());
        assert_eq!(3, values.null_count());
        assert!(values.iter().all(|value| value.is_none()));
    }
    fn legacy_opts() -> SparkCastOptions {
        SparkCastOptions::new(EvalMode::Legacy, "UTC")
    }

    /// Build a `Map<Utf8, Int32>` MapArray (Parquet-style "key_value" field names).
    fn build_str_i32_map(
        keys: Vec<&str>,
        values: Vec<Option<i32>>,
        offsets: Vec<i32>,
        map_nulls: Option<arrow::buffer::NullBuffer>,
        sorted: bool,
    ) -> MapArray {
        use arrow::array::{Int32Array, StringArray};
        let key_field = Arc::new(Field::new("key_value_key", DataType::Utf8, false));
        let value_field = Arc::new(Field::new("key_value_value", DataType::Int32, true));
        let entries_fields = Fields::from(vec![key_field, value_field]);
        let ks = Arc::new(StringArray::from(keys)) as ArrayRef;
        let vs = Arc::new(Int32Array::from(values)) as ArrayRef;
        // Entries nulls are always None: MapArray::new rejects entries carrying any null.
        let entries_struct = StructArray::new(entries_fields, vec![ks, vs], None);
        let entries_field = Arc::new(Field::new(
            "key_value",
            DataType::Struct(entries_struct.fields().clone()),
            false,
        ));
        MapArray::new(
            entries_field,
            OffsetBuffer::<i32>::new(offsets.into()),
            entries_struct,
            map_nulls,
            sorted,
        )
    }

    /// Build a target `Map<Utf8, val_type>` type ("entries"/"key"/"value" Spark-style names).
    fn build_to_map_type(val_type: DataType, val_nullable: bool, sorted: bool) -> DataType {
        let to_key = Arc::new(Field::new("key", DataType::Utf8, false));
        let to_val = Arc::new(Field::new("value", val_type, val_nullable));
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![to_key, to_val])),
            false,
        ));
        DataType::Map(entries, sorted)
    }

    /// Assert which branch of `cast_map_to_map` a (from, to) type pair selects, by checking the
    /// three inputs the branch condition is built from.
    fn assert_map_child_types_and_sort(
        from_type: &DataType,
        to_type: &DataType,
        expect_key_unchanged: bool,
        expect_value_unchanged: bool,
        expect_same_sort: bool,
    ) {
        let children = |t: &DataType| match t {
            DataType::Map(entries, sorted) => match entries.data_type() {
                DataType::Struct(f) => {
                    assert_eq!(f.len(), 2, "map entries must be (key, value)");
                    (f[0].data_type().clone(), f[1].data_type().clone(), *sorted)
                }
                other => panic!("map entries must be a struct, got {other:?}"),
            },
            other => panic!("expected a Map type, got {other:?}"),
        };
        let (from_key, from_val, from_sorted) = children(from_type);
        let (to_key, to_val, to_sorted) = children(to_type);
        assert_eq!(
            from_key == to_key,
            expect_key_unchanged,
            "key type unchanged: {from_key:?} vs {to_key:?}"
        );
        assert_eq!(
            from_val == to_val,
            expect_value_unchanged,
            "value type unchanged: {from_val:?} vs {to_val:?}"
        );
        assert_eq!(
            from_sorted == to_sorted,
            expect_same_sort,
            "sort flag unchanged: {from_sorted} vs {to_sorted}"
        );
    }

    fn sorted_src(from_sorted: bool) -> ArrayRef {
        Arc::new(build_str_i32_map(
            vec!["a", "b", "c"],
            vec![Some(1), Some(2), Some(3)],
            vec![0, 3],
            None,
            from_sorted,
        )) as ArrayRef
    }

    #[test]
    fn test_cast_map_to_map_sorted_true_to_false() {
        // Downgrade a sorted map to unsorted: allowed, result carries the target (false) flag.
        let to_type = build_to_map_type(DataType::Int32, true, false);
        let casted = cast_array(sorted_src(true), &to_type, &legacy_opts()).unwrap();
        assert_eq!(casted.data_type(), &to_type);
        match casted.data_type() {
            DataType::Map(_, is_sorted) => assert!(!*is_sorted),
            _ => panic!("Expected Map DataType"),
        }
    }

    #[test]
    fn test_cast_map_to_map_preserves_metadata_and_child_type_casts() {
        use arrow::array::{Int32Array, Int64Array, StringArray};
        use std::collections::HashMap;

        let key_field = Arc::new(Field::new("key_value_key", DataType::Utf8, false));
        let value_field = Arc::new(Field::new("key_value_value", DataType::Int32, true));
        let entries_fields = Fields::from(vec![key_field, value_field]);

        let keys = Arc::new(StringArray::from(vec!["k1", "k2"]));
        let values = Arc::new(Int32Array::from(vec![10, 20]));
        let entries_struct = StructArray::new(entries_fields, vec![keys, values], None);

        let from_entries_field = Arc::new(Field::new(
            "key_value",
            DataType::Struct(entries_struct.fields().clone()),
            false,
        ));
        let map_array = Arc::new(MapArray::new(
            from_entries_field,
            OffsetBuffer::<i32>::new(vec![0, 2].into()),
            entries_struct,
            None,
            false,
        )) as ArrayRef;

        // `serde.rs` attaches the Parquet field id to the map key and value fields, so a rebuild
        // with `Field::new` drops it. Use the real metadata key (`PARQUET_FIELD_ID_META_KEY` in
        // `parquet::arrow`, whose value is "PARQUET:field_id") so this pins that consequence and
        // not just metadata in general.
        let field_id_key = "PARQUET:field_id";
        let to_key_field = Arc::new(
            Field::new("key", DataType::Utf8, false)
                .with_metadata(HashMap::from([(field_id_key.to_string(), "7".to_string())])),
        );
        // The source value field is nullable and the target's is not, so the result type carries a
        // nullability delta as well as a type change.
        let to_value_field = Arc::new(
            Field::new("value", DataType::Int64, false)
                .with_metadata(HashMap::from([(field_id_key.to_string(), "8".to_string())])),
        );
        // Metadata on the entries field itself, not only on the key field. This is the level the
        // production change fixed by reusing `to_entries_field` rather than rebuilding it with
        // `Field::new`, and the value type change below routes this through the hand-built path.
        let mut entries_meta = HashMap::new();
        entries_meta.insert("tag".to_string(), "map_entries_meta".to_string());
        let to_entries_field = Arc::new(
            Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![to_key_field, to_value_field])),
                false,
            )
            .with_metadata(entries_meta),
        );
        let to_type = DataType::Map(to_entries_field, false);

        let casted = cast_array(
            map_array,
            &to_type,
            &SparkCastOptions::new(EvalMode::Legacy, "UTC"),
        )
        .unwrap();

        let casted_map = casted.as_any().downcast_ref::<MapArray>().unwrap();
        // Result type is exactly the requested target type (incl. field metadata).
        assert_eq!(casted_map.data_type(), &to_type);
        // Assert the Parquet field ids survive on both the key and the value field
        assert_eq!(
            casted_map.entries().fields()[0]
                .metadata()
                .get(field_id_key),
            Some(&"7".to_string())
        );
        assert_eq!(
            casted_map.entries().fields()[1]
                .metadata()
                .get(field_id_key),
            Some(&"8".to_string())
        );
        assert!(!casted_map.entries().fields()[1].is_nullable());
        // Assert entries field metadata is preserved, which is what reusing `to_entries_field` fixed
        match casted_map.data_type() {
            DataType::Map(entries_field, _) => assert_eq!(
                entries_field.metadata().get("tag"),
                Some(&"map_entries_meta".to_string())
            ),
            other => panic!("expected a Map type, got {other:?}"),
        }

        // Assert child values were cast from Int32 to Int64
        let casted_values = casted_map
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(casted_values.value(0), 10i64);
        assert_eq!(casted_values.value(1), 20i64);
    }

    #[test]
    fn test_cast_map_to_map_rename_only_preserves_values_offsets_and_nulls() {
        use arrow::array::{Int32Array, StringArray};
        use arrow::buffer::NullBuffer;
        use std::collections::HashMap;

        // Key/value types unchanged and sort order unchanged -> the rename-only path (arrow
        // cast) is used. Three rows including a null row so offsets and map nulls are non-trivial.
        let map_nulls = NullBuffer::from(vec![true, false, true]);
        let src = build_str_i32_map(
            vec!["a", "b", "c"],
            vec![Some(1), Some(2), Some(3)],
            vec![0, 2, 2, 3],
            Some(map_nulls.clone()),
            false,
        );
        let src_offsets: Vec<i32> = src.offsets().as_ref().to_vec();
        let map_array = Arc::new(src) as ArrayRef;

        // Complete target schema: renamed entries/key/value fields, outer + key metadata, same
        // (unchanged) child types, same sort flag.
        let mut outer_meta = HashMap::new();
        outer_meta.insert("outer".to_string(), "entries_meta".to_string());
        let mut key_meta = HashMap::new();
        key_meta.insert("k".to_string(), "kmeta".to_string());
        let to_key = Arc::new(Field::new("key", DataType::Utf8, false).with_metadata(key_meta));
        let to_val = Arc::new(Field::new("value", DataType::Int32, true));
        let to_entries = Arc::new(
            Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![to_key, to_val])),
                false,
            )
            .with_metadata(outer_meta),
        );
        let to_type = DataType::Map(Arc::clone(&to_entries), false);

        let casted = cast_array(map_array, &to_type, &legacy_opts()).unwrap();
        let casted_map = casted.as_any().downcast_ref::<MapArray>().unwrap();

        // The complete target schema is reproduced exactly (field names, metadata, nullability, sort).
        assert_eq!(casted_map.data_type(), &to_type);
        // Map-level nulls and offsets are unchanged by the relabel.
        assert_eq!(casted_map.nulls(), Some(&map_nulls));
        assert!(casted_map.is_null(1));
        assert_eq!(casted_map.offsets().as_ref(), src_offsets.as_slice());
        // Keys and values are unchanged by the relabel.
        let keys = casted_map
            .keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let vals = casted_map
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(
            (0..3).map(|i| keys.value(i)).collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        assert_eq!(vals.values(), &[1, 2, 3]);
    }

    #[test]
    fn test_cast_map_to_map_both_paths_agree() {
        use arrow::array::{Int32Array, StringArray};
        // Two independent implementations reach the same target type, so pin that they agree.
        // The only difference between the two inputs is the source `sorted` flag, which is not
        // part of the output type: equal flags select the arrow delegation, differing flags
        // select the hand-built path. Everything else (values, offsets, map-level nulls) matches,
        // so the two results must be identical.
        let rows = |sorted: bool| {
            Arc::new(build_str_i32_map(
                vec!["a", "b", "c", "d"],
                vec![Some(1), None, Some(3), Some(4)],
                vec![0, 1, 3, 3, 4],
                Some(arrow::buffer::NullBuffer::from(vec![
                    true, true, false, true,
                ])),
                sorted,
            )) as ArrayRef
        };
        // Slice off the first row so both paths see a non-zero offset window and a null row.
        let unsorted_src = rows(false).slice(1, 3);
        let sorted_src = rows(true).slice(1, 3);
        let to_type = build_to_map_type(DataType::Int32, true, false);

        // Fast path: child types and sort flag all unchanged.
        assert_map_child_types_and_sort(unsorted_src.data_type(), &to_type, true, true, true);
        // Hand-built path: child types unchanged but the sort flag differs (true -> false).
        assert_map_child_types_and_sort(sorted_src.data_type(), &to_type, true, true, false);

        let fast = cast_array(unsorted_src, &to_type, &legacy_opts()).unwrap();
        let hand_built = cast_array(sorted_src, &to_type, &legacy_opts()).unwrap();

        assert_eq!(fast.data_type(), &to_type);
        assert_eq!(hand_built.data_type(), &to_type);
        assert_eq!(fast.to_data(), hand_built.to_data());

        // Assert the shared result is actually right, so agreement on a wrong value cannot pass.
        let m = fast.as_any().downcast_ref::<MapArray>().unwrap();
        assert_eq!(m.len(), 3);
        assert!(m.is_valid(0) && !m.is_valid(1) && m.is_valid(2));
        let keys = m.keys().as_any().downcast_ref::<StringArray>().unwrap();
        let vals = m.values().as_any().downcast_ref::<Int32Array>().unwrap();
        let o = m.offsets();
        let (start, end) = (o[0] as usize, o[3] as usize);
        let got_keys: Vec<&str> = (start..end).map(|i| keys.value(i)).collect();
        let got_vals: Vec<Option<i32>> = (start..end)
            .map(|i| (!vals.is_null(i)).then(|| vals.value(i)))
            .collect();
        assert_eq!(got_keys, vec!["b", "c", "d"]);
        assert_eq!(got_vals, vec![None, Some(3), Some(4)]);
    }

    #[test]
    fn test_cast_map_to_map_casts_key_and_value() {
        use arrow::array::{Int32Array, Int64Array};
        use std::collections::HashMap;
        // Source Map<Int32, Int32> -> target Map<Int64, Int64>: both key and value are cast.
        let key_field = Arc::new(Field::new("key_value_key", DataType::Int32, false));
        let value_field = Arc::new(Field::new("key_value_value", DataType::Int32, true));
        let entries_fields = Fields::from(vec![key_field, value_field]);
        let ks = Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef;
        let vs = Arc::new(Int32Array::from(vec![10, 20])) as ArrayRef;
        let entries_struct = StructArray::new(entries_fields, vec![ks, vs], None);
        let entries_field = Arc::new(Field::new(
            "key_value",
            DataType::Struct(entries_struct.fields().clone()),
            false,
        ));
        let src = Arc::new(MapArray::new(
            entries_field,
            OffsetBuffer::<i32>::new(vec![0, 2].into()),
            entries_struct,
            None,
            false,
        )) as ArrayRef;

        // The target key carries metadata so this pins the metadata as well as the cast. Without
        // it a plain type change is reproduced exactly by rebuilding the fields with
        // `Field::new`, and the test would pass against the unfixed function.
        let to_key = Arc::new(Field::new("key", DataType::Int64, false).with_metadata(
            HashMap::from([("PARQUET:field_id".to_string(), "7".to_string())]),
        ));
        let to_val = Arc::new(Field::new("value", DataType::Int64, true));
        let to_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![to_key, to_val])),
            false,
        ));
        let to_type = DataType::Map(Arc::clone(&to_entries), false);

        let casted = cast_array(src, &to_type, &legacy_opts()).unwrap();
        assert_eq!(casted.data_type(), &to_type);
        let m = casted.as_any().downcast_ref::<MapArray>().unwrap();
        let keys = m.keys().as_any().downcast_ref::<Int64Array>().unwrap();
        let vals = m.values().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(keys.values(), &[1i64, 2]);
        assert_eq!(vals.values(), &[10i64, 20]);
    }

    #[test]
    fn test_cast_map_to_map_malformed_target_returns_err_without_panic() {
        // Source value has a NULL; the target changes the value type (Int32 -> Int64) AND declares
        // it NON-nullable. The type change routes through the hand-built child-cast path, and the
        // resulting null in a non-nullable field makes `StructArray::try_new` return Err (no panic).
        let src = Arc::new(build_str_i32_map(
            vec!["a", "b"],
            vec![Some(1), None],
            vec![0, 2],
            None,
            false,
        )) as ArrayRef;
        let to_type = build_to_map_type(DataType::Int64, false, false);
        let err = cast_array(src, &to_type, &legacy_opts()).unwrap_err();
        assert!(
            err.to_string()
                .contains(r#"Found unmasked nulls for non-nullable StructArray field "value""#),
            "a null in a non-nullable target child must fail in StructArray::try_new, got: {err}"
        );
    }

    fn one_row_src() -> ArrayRef {
        Arc::new(build_str_i32_map(
            vec!["a"],
            vec![Some(1)],
            vec![0, 1],
            None,
            false,
        )) as ArrayRef
    }

    fn map_target_with_entry_fields(fields: Vec<Arc<Field>>) -> DataType {
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(fields)),
            false,
        ));
        DataType::Map(entries, false)
    }

    fn entry_field(n: &str, t: DataType) -> Arc<Field> {
        Arc::new(Field::new(n, t, false))
    }

    // A target whose entries struct is not exactly (key, value) must hit the field-count guard. The
    // 0- and 1-field cases would otherwise panic on the `[0]`/`[1]` indexing. A 3-field target is
    // rejected downstream even without the guard, so these assert the guard's own message rather
    // than bare `is_err`, which an unrelated failure would satisfy just as well.
    // Split per field-count so a panic in one case cannot hide the others.
    #[test]
    fn test_cast_map_to_map_zero_entry_fields_errs() {
        let to_type = map_target_with_entry_fields(vec![]);
        let err = cast_array(one_row_src(), &to_type, &legacy_opts()).unwrap_err();
        assert!(
            err.to_string()
                .contains("Map entries struct in the cast target must have exactly 2 fields"),
            "0 entry fields must hit the target field-count guard, got: {err}"
        );
    }

    #[test]
    fn test_cast_map_to_map_one_entry_field_errs() {
        let to_type = map_target_with_entry_fields(vec![entry_field("key", DataType::Utf8)]);
        let err = cast_array(one_row_src(), &to_type, &legacy_opts()).unwrap_err();
        assert!(
            err.to_string()
                .contains("Map entries struct in the cast target must have exactly 2 fields"),
            "1 entry field must hit the target field-count guard, got: {err}"
        );
    }

    #[test]
    fn test_cast_map_to_map_three_entry_fields_errs() {
        let to_type = map_target_with_entry_fields(vec![
            entry_field("key", DataType::Utf8),
            entry_field("value", DataType::Int32),
            entry_field("extra", DataType::Int32),
        ]);
        let err = cast_array(one_row_src(), &to_type, &legacy_opts()).unwrap_err();
        assert!(
            err.to_string()
                .contains("Map entries struct in the cast target must have exactly 2 fields"),
            "3 entry fields must hit the target field-count guard, got: {err}"
        );
    }
}
