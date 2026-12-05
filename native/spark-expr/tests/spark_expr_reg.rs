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

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, TimeUnit};
    use datafusion::error::Result;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::execution::FunctionRegistry;
    use datafusion::prelude::SessionContext;
    use datafusion_comet_spark_expr::create_comet_physical_fun;
    use datafusion_comet_spark_expr::register_all_comet_functions;

    #[tokio::test]
    async fn sequence_reserves_the_complete_scalar_batch_without_folding() -> Result<()> {
        use arrow::datatypes::Field;
        use datafusion::execution::memory_pool::{
            GreedyMemoryPool, MemoryPool, TrackConsumersPool,
        };
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;
        use std::num::NonZeroUsize;
        use std::sync::Arc;
        let data_type = DataType::List(Arc::new(Field::new_list_field(DataType::Int64, false)));
        // One row fits, while the values and offsets for eight rows exceed the pool.
        let pool = Arc::new(TrackConsumersPool::new(
            GreedyMemoryPool::new(128),
            NonZeroUsize::new(10).unwrap(),
        ));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as _)
            .build_arc()?;
        let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
        for name in ["spark_sequence", "spark_sequence_recomputed"] {
            let udf = create_comet_physical_fun(name, data_type.clone(), &ctx.state(), None)?;
            assert_eq!(udf.name(), name);
            ctx.register_udf(udf.as_ref().clone());
            let query = format!("SELECT {name}(1::BIGINT, 4::BIGINT)");
            let frame = ctx
                .sql(&format!(
                    "{query} FROM (VALUES (1), (2), (3), (4), (5), (6), (7), (8)) t(x)"
                ))
                .await?;
            assert!(frame
                .clone()
                .into_optimized_plan()?
                .to_string()
                .contains(name));
            assert_eq!(pool.reserved(), 0);
            let message = frame.collect().await.unwrap_err().to_string();
            assert!(message.contains("Sequence"), "{message}");
            assert!(message.contains("top memory consumers"), "{message}");
            assert!(
                message.contains("Lower `spark.comet.batchSize`"),
                "{message}"
            );
            assert_eq!(pool.reserved(), 0);
            let output = ctx.sql(&query).await?.collect().await?;
            assert_eq!(output[0].num_rows(), 1);
            assert_eq!(pool.reserved(), 0);
        }
        Ok(())
    }

    #[test]
    fn test_concat_ws_runtime_scalars() -> Result<()> {
        use arrow::datatypes::Field;
        use datafusion::common::{config::ConfigOptions, ScalarValue};
        use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs};
        use std::sync::Arc;

        let state = SessionStateBuilder::new().build();
        let udf = create_comet_physical_fun("spark_concat_ws", DataType::Utf8, &state, None)?;
        let value = ScalarValue::Utf8(Some("a".into()));
        let list = ScalarValue::List(ScalarValue::new_list(
            &[
                value.clone(),
                ScalarValue::Utf8(None),
                ScalarValue::Utf8(Some("".into())),
            ],
            &DataType::Utf8,
            true,
        ));
        for (input, expected) in [(value, "a"), (list, "a,")] {
            for number_rows in [8, 1, 0] {
                for separator in [Some(",".to_string()), None] {
                    let expected =
                        ScalarValue::Utf8(separator.as_ref().map(|_| expected.to_string()));
                    let result = udf.invoke_with_args(ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Scalar(ScalarValue::Utf8(separator)),
                            ColumnarValue::Scalar(input.clone()),
                        ],
                        arg_fields: vec![],
                        number_rows,
                        return_field: Arc::new(Field::new("result", DataType::Utf8, true)),
                        config_options: Arc::new(ConfigOptions::default()),
                    })?;
                    let ColumnarValue::Scalar(result) = result else {
                        panic!("expected scalar output");
                    };
                    assert_eq!(result, expected);
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_concat_ws_array_arguments() -> Result<()> {
        use arrow::array::{AsArray, StringArray};

        let ctx = SessionContext::new();
        let state = ctx.state();
        let udf = create_comet_physical_fun("spark_concat_ws", DataType::Utf8, &state, None)?;
        ctx.register_udf(udf.as_ref().clone());
        let results = ctx
            .sql(
                "SELECT concat_ws(sep, make_array(a, NULL, b), 'tail', make_array(b, a))
                 FROM (VALUES ('|', '', 'é'), ('', NULL, 'x'), (NULL, 'a', 'b'))
                 AS t(sep, a, b)",
            )
            .await?
            .collect()
            .await?;
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].column(0).as_string::<i32>(),
            &StringArray::from(vec![Some("|é|tail|é|"), Some("xtailx"), None])
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_udf_registration() -> Result<()> {
        // 1. Setup session with UDF registration of existing Spark-compatible expression
        let mut session_state = SessionStateBuilder::new().build();
        let _ = session_state.register_udf(create_comet_physical_fun(
            "xxhash64",
            DataType::Int64,
            &session_state,
            None,
        )?);
        let ctx = SessionContext::new_with_state(session_state);

        // 2. Execute SQL with literal values
        let df = ctx
            .sql("SELECT xxhash64('valid',64) AS hash_value")
            .await
            .unwrap();
        let results = df.collect().await?;

        // 3. Ensure results are returned, i.e UDF is registered. no need to validate the actual value
        assert!(!results.is_empty(), "Results should not be empty");

        Ok(())
    }

    #[tokio::test]
    async fn test_make_date_returns_null_for_invalid_input() -> Result<()> {
        // Setup session with all Comet functions registered
        let mut ctx = SessionContext::new();
        register_all_comet_functions(&mut ctx)?;

        // Test that make_date returns NULL for invalid month (0)
        // DataFusion's built-in make_date would throw an error
        let df = ctx.sql("SELECT make_date(2023, 0, 15)").await?;
        let results = df.collect().await?;

        // Should return one row with NULL
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 1);

        // The result should be NULL for invalid input
        let column = results[0].column(0);
        assert!(column.is_null(0), "Expected NULL for invalid month");

        Ok(())
    }

    #[tokio::test]
    async fn test_make_date_valid_input() -> Result<()> {
        // Setup session with all Comet functions registered
        let mut ctx = SessionContext::new();
        register_all_comet_functions(&mut ctx)?;

        // Test that make_date works for valid input
        let df = ctx.sql("SELECT make_date(1970, 1, 1)").await?;
        let results = df.collect().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].num_rows(), 1);

        // Should return epoch date (1970-01-01 = day 0)
        let column = results[0].column(0);
        assert!(!column.is_null(0), "Expected valid date for epoch");

        Ok(())
    }

    /// Dedicated match arm must honor fail_on_error=true at execution time (#5074).
    #[tokio::test]
    async fn test_make_date_ansi_invalid_input_errors() -> Result<()> {
        let ctx = SessionContext::new();
        let udf = {
            let session_state = ctx.state();
            create_comet_physical_fun("make_date", DataType::Date32, &session_state, Some(true))?
        };
        ctx.register_udf(udf.as_ref().clone());

        let df = ctx.sql("SELECT make_date(2023, 0, 15)").await?;
        let result = df.collect().await;
        assert!(
            result.is_err(),
            "make_date with fail_on_error=true must error on invalid date, got Ok"
        );

        Ok(())
    }

    /// Registry catch-all must fail closed when fail_on_error=true (#5074).
    #[tokio::test]
    async fn test_registry_udf_rejects_fail_on_error() -> Result<()> {
        // SessionContext registers DataFusion built-ins (e.g. acos) used by the catch-all.
        let ctx = SessionContext::new();
        let session_state = ctx.state();
        // "acos" is a DataFusion built-in resolved only via the registry catch-all.
        let err = create_comet_physical_fun("acos", DataType::Float64, &session_state, Some(true));
        assert!(
            err.is_err(),
            "registry UDF must reject fail_on_error=true, got Ok"
        );
        let msg = err.unwrap_err().to_string();
        assert!(msg.contains("acos"), "unexpected error message: {msg}");
        assert!(
            msg.contains("fail_on_error=true"),
            "unexpected error message: {msg}"
        );

        let udf_false =
            create_comet_physical_fun("acos", DataType::Float64, &session_state, Some(false))?;
        assert_eq!(udf_false.name(), "acos");

        let udf_none = create_comet_physical_fun("acos", DataType::Float64, &session_state, None)?;
        assert_eq!(udf_none.name(), "acos");

        // Dedicated match arms that consume the flag still accept fail_on_error=true.
        let make_date =
            create_comet_physical_fun("make_date", DataType::Date32, &session_state, Some(true))?;
        assert_eq!(make_date.name(), "make_date");

        // Spark 4.1+ make_time serde always passes fail_on_error=true; the dedicated arm
        // must accept it even though SparkMakeTime does not take the flag as a constructor arg.
        let make_time = create_comet_physical_fun(
            "make_time",
            DataType::Time64(TimeUnit::Nanosecond),
            &session_state,
            Some(true),
        )?;
        assert_eq!(make_time.name(), "make_time");

        Ok(())
    }
}
