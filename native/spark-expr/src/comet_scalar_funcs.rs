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

use crate::datetime_funcs::spark_seconds_of_time;
use crate::hash_funcs::*;
use crate::hll_scalar::{spark_hll_sketch_estimate, spark_hll_union};
use crate::json_funcs::JsonArrayLength;
use crate::map_funcs::{spark_map_sort, SparkMapFromArrays};
use crate::math_funcs::abs::abs;
use crate::math_funcs::checked_arithmetic::{checked_add, checked_div, checked_mul, checked_sub};
use crate::math_funcs::log::spark_log;
use crate::math_funcs::modulo_expr::spark_modulo;
use crate::math_funcs::numeric_guard::NumericGuard;
use crate::math_funcs::pow::spark_pow;
use crate::math_funcs::signum::spark_signum;
use crate::math_funcs::sqrt::spark_sqrt;
use crate::math_funcs::SparkGreatestLeast;
use crate::{
    spark_ceil, spark_day_name, spark_decimal_div, spark_decimal_integral_div, spark_floor,
    spark_isnan, spark_lpad, spark_make_decimal, spark_month_name, spark_read_side_padding,
    spark_round, spark_rpad, spark_sequence, spark_sequence_recomputed, spark_to_time, spark_unhex,
    spark_unscaled_value, EvalMode, SparkArrayExtrema, SparkArrayPositionFunc, SparkArrayRemove,
    SparkArraySetOp, SparkArraySlice, SparkArraySort, SparkArraysOverlap, SparkContains,
    SparkDateDiff, SparkDateFromUnixDate, SparkDateTrunc, SparkDayOfWeek, SparkFlatten,
    SparkFloatArrayContains, SparkIcebergBucket, SparkIcebergTemporalTransform,
    SparkIcebergTruncate, SparkMakeDate, SparkMakeInterval, SparkMakeTime, SparkMapExtract,
    SparkNextDay, SparkSecondsToTimestamp, SparkSizeFunc, SparkSortArray, SparkWeekDay,
};
use arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion::config::ConfigOptions;
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::{
    ScalarFunctionArgs, ScalarFunctionImplementation, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::physical_plan::ColumnarValue;
use datafusion_spark::function::string::elt::SparkElt;
use std::fmt::Debug;
use std::sync::Arc;

macro_rules! make_comet_scalar_udf {
    ($name:expr, $func:ident, $data_type:ident) => {{
        let scalar_func = CometScalarFunction::new(
            $name.to_string(),
            Signature::variadic_any(Volatility::Immutable),
            $data_type.clone(),
            Arc::new(move |args| $func(args, &$data_type)),
        );
        Ok(Arc::new(ScalarUDF::new_from_impl(scalar_func)))
    }};
    ($name:expr, $func:expr, without $data_type:ident) => {{
        let scalar_func = CometScalarFunction::new(
            $name.to_string(),
            Signature::variadic_any(Volatility::Immutable),
            $data_type,
            $func,
        );
        Ok(Arc::new(ScalarUDF::new_from_impl(scalar_func)))
    }};
    ($name:expr, $func:ident, without $data_type:ident, $fail_on_error:ident) => {{
        let scalar_func = CometScalarFunction::new(
            $name.to_string(),
            Signature::variadic_any(Volatility::Immutable),
            $data_type,
            Arc::new(move |args| $func(args, $fail_on_error)),
        );
        Ok(Arc::new(ScalarUDF::new_from_impl(scalar_func)))
    }};
    ($name:expr, $func:ident, $data_type:ident, $eval_mode:ident) => {{
        let scalar_func = CometScalarFunction::new(
            $name.to_string(),
            Signature::variadic_any(Volatility::Immutable),
            $data_type.clone(),
            Arc::new(move |args| $func(args, &$data_type, $eval_mode)),
        );
        Ok(Arc::new(ScalarUDF::new_from_impl(scalar_func)))
    }};
    ($name:expr, $func:ident, $data_type:ident, $eval_mode:ident, $fail_on_error:ident) => {{
        let scalar_func = CometScalarFunction::new(
            $name.to_string(),
            Signature::variadic_any(Volatility::Immutable),
            $data_type.clone(),
            Arc::new(move |args| $func(args, &$data_type, $eval_mode, $fail_on_error)),
        );
        Ok(Arc::new(ScalarUDF::new_from_impl(scalar_func)))
    }};
}

/// Create a physical scalar function.
pub fn create_comet_physical_fun(
    fun_name: &str,
    data_type: DataType,
    registry: &dyn FunctionRegistry,
    fail_on_error: Option<bool>,
) -> Result<Arc<ScalarUDF>, DataFusionError> {
    create_comet_physical_fun_with_eval_mode(
        fun_name,
        data_type,
        registry,
        fail_on_error,
        EvalMode::Legacy,
    )
}

/// Create a physical scalar function with eval mode. Goal is to deprecate above function once all the operators have ANSI support
pub fn create_comet_physical_fun_with_eval_mode(
    fun_name: &str,
    data_type: DataType,
    registry: &dyn FunctionRegistry,
    fail_on_error: Option<bool>,
    eval_mode: EvalMode,
) -> Result<Arc<ScalarUDF>, DataFusionError> {
    resolve_comet_physical_fun(
        fun_name,
        data_type,
        registry,
        fail_on_error.unwrap_or(false),
        eval_mode,
        false,
    )
}

/// Resolve a scalar function that will use the supplied execution config.
pub fn create_comet_physical_fun_with_config(
    fun_name: &str,
    data_type: DataType,
    registry: &dyn FunctionRegistry,
    config: &ConfigOptions,
) -> Result<Arc<ScalarUDF>, DataFusionError> {
    resolve_comet_physical_fun(
        fun_name,
        data_type,
        registry,
        config.execution.enable_ansi_mode,
        EvalMode::Legacy,
        true,
    )
}

fn resolve_comet_physical_fun(
    fun_name: &str,
    data_type: DataType,
    registry: &dyn FunctionRegistry,
    fail_on_error: bool,
    eval_mode: EvalMode,
    has_execution_config: bool,
) -> Result<Arc<ScalarUDF>, DataFusionError> {
    match fun_name {
        "spark_concat_ws" => Ok(Arc::new(ScalarUDF::new_from_impl(
            crate::string_funcs::CometConcatWs::default(),
        ))),
        "ceil" => {
            make_comet_scalar_udf!("ceil", spark_ceil, data_type)
        }
        "spark_sequence" => {
            make_comet_scalar_udf!("spark_sequence", spark_sequence, data_type)
        }
        "spark_sequence_recomputed" => {
            make_comet_scalar_udf!(
                "spark_sequence_recomputed",
                spark_sequence_recomputed,
                data_type
            )
        }
        "floor" => {
            make_comet_scalar_udf!("floor", spark_floor, data_type)
        }
        "read_side_padding" => {
            let func = Arc::new(spark_read_side_padding);
            make_comet_scalar_udf!("read_side_padding", func, without data_type)
        }
        "dayname" => {
            let func = Arc::new(spark_day_name);
            make_comet_scalar_udf!("dayname", func, without data_type)
        }
        "monthname" => {
            let func = Arc::new(spark_month_name);
            make_comet_scalar_udf!("monthname", func, without data_type)
        }
        "rpad" => {
            let func = Arc::new(spark_rpad);
            make_comet_scalar_udf!("rpad", func, without data_type)
        }
        "lpad" => {
            let func = Arc::new(spark_lpad);
            make_comet_scalar_udf!("lpad", func, without data_type)
        }
        "round" => {
            make_comet_scalar_udf!("round", spark_round, data_type, fail_on_error)
        }
        "unscaled_value" => {
            let func = Arc::new(spark_unscaled_value);
            make_comet_scalar_udf!("unscaled_value", func, without data_type)
        }
        "make_decimal" => {
            // fail_on_error corresponds to Spark's nullOnOverflow = false (ANSI mode): the
            // unscaled long must fit the target precision or the query fails.
            make_comet_scalar_udf!("make_decimal", spark_make_decimal, data_type, fail_on_error)
        }
        "unhex" => {
            let func = Arc::new(spark_unhex);
            make_comet_scalar_udf!("unhex", func, without data_type)
        }
        "decimal_div" => {
            make_comet_scalar_udf!("decimal_div", spark_decimal_div, data_type, eval_mode)
        }
        "decimal_integral_div" => {
            // the planner repurposes the fail_on_error slot to carry check_divide_overflow
            // (see MathExpr.check_divide_overflow in expr.proto)
            let check_divide_overflow = fail_on_error;
            make_comet_scalar_udf!(
                "decimal_integral_div",
                spark_decimal_integral_div,
                data_type,
                eval_mode,
                check_divide_overflow
            )
        }
        "checked_add" => {
            make_comet_scalar_udf!("checked_add", checked_add, data_type, eval_mode)
        }
        "checked_sub" => {
            make_comet_scalar_udf!("checked_sub", checked_sub, data_type, eval_mode)
        }
        "checked_mul" => {
            make_comet_scalar_udf!("checked_mul", checked_mul, data_type, eval_mode)
        }
        "checked_div" => {
            make_comet_scalar_udf!("checked_div", checked_div, data_type, eval_mode)
        }
        "murmur3_hash" => {
            let func = Arc::new(spark_murmur3_hash);
            make_comet_scalar_udf!("murmur3_hash", func, without data_type)
        }
        "xxhash64" => {
            let func = Arc::new(spark_xxhash64);
            make_comet_scalar_udf!("xxhash64", func, without data_type)
        }
        "isnan" => {
            let func = Arc::new(spark_isnan);
            make_comet_scalar_udf!("isnan", func, without data_type)
        }
        "spark_modulo" => {
            let func = Arc::new(spark_modulo);
            make_comet_scalar_udf!("spark_modulo", func, without data_type, fail_on_error)
        }
        "spark_null_if_non_positive" => Ok(Arc::new(ScalarUDF::new_from_impl(
            NumericGuard::NullIfNonPositive,
        ))),
        "abs" => {
            let func = Arc::new(abs);
            make_comet_scalar_udf!("abs", func, without data_type)
        }
        "spark_log" => {
            let func = Arc::new(spark_log);
            make_comet_scalar_udf!("spark_log", func, without data_type)
        }
        "pow" => {
            let func = Arc::new(spark_pow);
            make_comet_scalar_udf!("pow", func, without data_type)
        }
        "spark_signum" => {
            let func = Arc::new(spark_signum);
            make_comet_scalar_udf!("spark_signum", func, without data_type)
        }
        "spark_sqrt" => {
            let func = Arc::new(spark_sqrt);
            make_comet_scalar_udf!("spark_sqrt", func, without data_type)
        }
        "base64" => {
            let func = Arc::new(crate::string_funcs::spark_base64);
            make_comet_scalar_udf!("base64", func, without data_type)
        }
        "unbase64" => {
            let func = Arc::new(crate::string_funcs::spark_unbase64);
            make_comet_scalar_udf!("unbase64", func, without data_type)
        }
        "split" => {
            // One cache per planned expression: the pattern is a literal, so the regex
            // compiles on the first batch and is reused for the rest.
            let cache = crate::string_funcs::PatternCache::new();
            let func: ScalarFunctionImplementation =
                Arc::new(move |args| crate::string_funcs::spark_split(args, &cache));
            make_comet_scalar_udf!("split", func, without data_type)
        }
        "split_sql" => {
            let func = Arc::new(crate::string_funcs::spark_split_sql);
            make_comet_scalar_udf!("split_sql", func, without data_type)
        }
        "regexp_extract" => {
            let cache = crate::string_funcs::PatternCache::new();
            let func: ScalarFunctionImplementation =
                Arc::new(move |args| crate::string_funcs::spark_regexp_extract(args, &cache));
            make_comet_scalar_udf!("regexp_extract", func, without data_type)
        }
        "regexp_extract_all" => {
            let cache = crate::string_funcs::PatternCache::new();
            let func: ScalarFunctionImplementation =
                Arc::new(move |args| crate::string_funcs::spark_regexp_extract_all(args, &cache));
            make_comet_scalar_udf!("regexp_extract_all", func, without data_type)
        }
        "get_json_object" => {
            let func = Arc::new(crate::string_funcs::spark_get_json_object);
            make_comet_scalar_udf!("get_json_object", func, without data_type)
        }
        "map" => Ok(Arc::new(ScalarUDF::new_from_impl(
            SparkMapFromArrays::default(),
        ))),
        "map_sort" => {
            let func = Arc::new(spark_map_sort);
            make_comet_scalar_udf!("spark_map_sort", func, without data_type)
        }
        "hll_sketch_estimate" => {
            let func = Arc::new(|args: &[ColumnarValue]| spark_hll_sketch_estimate(args));
            make_comet_scalar_udf!("hll_sketch_estimate", func, without data_type)
        }
        "hll_union" => {
            let func = Arc::new(|args: &[ColumnarValue]| spark_hll_union(args));
            make_comet_scalar_udf!("hll_union", func, without data_type)
        }
        "seconds_of_time" => {
            let func = Arc::new(spark_seconds_of_time);
            make_comet_scalar_udf!("seconds_of_time", func, without data_type)
        }
        "to_time" => {
            make_comet_scalar_udf!("to_time", spark_to_time, without data_type, fail_on_error)
        }
        "flatten" => Ok(Arc::new(ScalarUDF::new_from_impl(SparkFlatten::new()))),
        // make_date and next_day must be constructed with the ANSI flag (fail_on_error) so they
        // throw on invalid input under ANSI rather than returning NULL.
        "make_date" => Ok(Arc::new(ScalarUDF::new_from_impl(SparkMakeDate::new(
            fail_on_error,
        )))),
        "make_interval" => Ok(Arc::new(ScalarUDF::new_from_impl(SparkMakeInterval::new(
            fail_on_error,
        )))),
        "next_day" => Ok(Arc::new(ScalarUDF::new_from_impl(SparkNextDay::new(
            fail_on_error,
        )))),
        "levenshtein" => {
            let func = Arc::new(crate::string_funcs::spark_levenshtein);
            make_comet_scalar_udf!("levenshtein", func, without data_type)
        }
        // Spark 4.1+ serde always sets fail_on_error=true (always-throw semantics).
        // SparkMakeTime already throws on invalid input, so accept the flag here rather
        // than falling through to the registry fail-closed path.
        "make_time" => Ok(Arc::new(ScalarUDF::new_from_impl(SparkMakeTime::new()))),
        // Floats need Spark's float ordering, and arrays and structs also Spark's ordering of the
        // nulls inside them. Other types keep DataFusion's `greatest` and `least` from the
        // registry.
        "greatest" | "least" if SparkGreatestLeast::handles(&data_type) => Ok(Arc::new(
            ScalarUDF::new_from_impl(SparkGreatestLeast::new(fun_name == "greatest")),
        )),
        _ => {
            let udf = registry.udf(fun_name);
            if fail_on_error
                && !(has_execution_config
                    && udf.as_ref().is_ok_and(|udf| udf.inner().is::<SparkElt>()))
            {
                return Err(DataFusionError::Execution(format!(
                    "Function '{fun_name}' is resolved from the UDF registry and cannot \
                     honor fail_on_error=true. Use a name-based ANSI/try variant \
                     (e.g. parse_url / try_parse_url) or a dedicated match arm that \
                     consumes the flag."
                )));
            }
            udf.map_err(|e| {
                DataFusionError::Execution(format!(
                    "Function {fun_name} not found in the registry: {e}",
                ))
            })
        }
    }
}

fn all_scalar_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        Arc::new(ScalarUDF::new_from_impl(SparkArrayExtrema::new(true))),
        Arc::new(ScalarUDF::new_from_impl(SparkArrayExtrema::new(false))),
        Arc::new(ScalarUDF::new_from_impl(SparkArrayPositionFunc::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkArrayRemove::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkArraySetOp::distinct())),
        Arc::new(ScalarUDF::new_from_impl(SparkArraySetOp::union())),
        Arc::new(ScalarUDF::new_from_impl(SparkFloatArrayContains::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkArraySlice::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkArraysOverlap::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkArraysOverlap::normalized())),
        Arc::new(ScalarUDF::new_from_impl(SparkSortArray::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkArraySort::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkContains::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkDateDiff::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkDateFromUnixDate::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkDateTrunc::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkDayOfWeek::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkWeekDay::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkFlatten::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkIcebergBucket::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkIcebergTruncate::default())),
        Arc::new(ScalarUDF::new_from_impl(
            SparkIcebergTemporalTransform::years(),
        )),
        Arc::new(ScalarUDF::new_from_impl(
            SparkIcebergTemporalTransform::months(),
        )),
        Arc::new(ScalarUDF::new_from_impl(
            SparkIcebergTemporalTransform::days(),
        )),
        Arc::new(ScalarUDF::new_from_impl(
            SparkIcebergTemporalTransform::hours(),
        )),
        Arc::new(ScalarUDF::new_from_impl(SparkMakeDate::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkMakeTime::default())),
        // Overrides datafusion-functions-nested' `map_extract` with a vectorized lookup that
        // returns the value itself rather than a one-element list (#5795). It carries the same
        // `element_at` alias so both registry entries the override replaces point here.
        Arc::new(ScalarUDF::new_from_impl(SparkMapExtract::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkNextDay::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkSecondsToTimestamp::default())),
        Arc::new(ScalarUDF::new_from_impl(SparkSizeFunc::default())),
        Arc::new(ScalarUDF::new_from_impl(JsonArrayLength::default())),
    ]
}

/// Registers all custom UDFs
pub fn register_all_comet_functions(registry: &mut dyn FunctionRegistry) -> DataFusionResult<()> {
    // This will override existing UDFs with the same name
    all_scalar_functions()
        .into_iter()
        .try_for_each(|udf| registry.register_udf(udf).map(|_| ()))?;

    Ok(())
}

struct CometScalarFunction {
    name: String,
    signature: Signature,
    data_type: DataType,
    func: ScalarFunctionImplementation,
}

impl PartialEq for CometScalarFunction {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.signature == other.signature
            && self.data_type == other.data_type
        // Note: we do not test ScalarFunctionImplementation equality, relying on function metadata.
    }
}

impl Eq for CometScalarFunction {}

impl std::hash::Hash for CometScalarFunction {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.signature.hash(state);
        self.data_type.hash(state);
        // Note: we do not hash ScalarFunctionImplementation, relying on function metadata.
    }
}

impl Debug for CometScalarFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CometScalarFunction")
            .field("name", &self.name)
            .field("signature", &self.signature)
            .field("data_type", &self.data_type)
            .finish()
    }
}

impl CometScalarFunction {
    fn new(
        name: String,
        signature: Signature,
        data_type: DataType,
        func: ScalarFunctionImplementation,
    ) -> Self {
        Self {
            name,
            signature,
            data_type,
            func,
        }
    }
}

impl ScalarUDFImpl for CometScalarFunction {
    fn name(&self) -> &str {
        self.name.as_str()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DataFusionResult<DataType> {
        Ok(self.data_type.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        (self.func)(&args.args)
    }
}
