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
//! The Spark SQL session in one process, without Ballista.

use std::any::Any;
use std::sync::Arc;

use comet_unplugged::dialect::plan_sql;
use comet_unplugged::{spark_session_config, spark_session_state};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_spark::{MapKeyDedupPolicy, SparkOptions};

fn context() -> SessionContext {
    SessionContext::new_with_state(spark_session_state(spark_session_config()).unwrap())
}

async fn query(ctx: &SessionContext, sql: &str) -> Result<String> {
    let batches = ctx.sql(sql).await?.collect().await?;
    Ok(pretty_format_batches(&batches)?.to_string())
}

fn table(lines: &[&str]) -> String {
    lines.join("\n")
}

#[tokio::test]
async fn parses_spark_sql_and_divides_like_spark() {
    let ctx = context();
    assert_eq!(
        query(&ctx, "SELECT CAST(1 AS LONG) AS l, 1 / 2 AS d")
            .await
            .unwrap(),
        table(&[
            "+---+-----+",
            "| l | d   |",
            "+---+-----+",
            "| 1 | 0.5 |",
            "+---+-----+",
        ])
    );
}

#[tokio::test]
async fn spark_functions_replace_datafusion_functions() {
    let ctx = context();
    // DataFusion's concat skips NULL arguments; Spark's returns NULL.
    let sql = "SELECT concat(a, b) AS c FROM (VALUES ('x', CAST(NULL AS STRING))) t(a, b)";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&["+---+", "| c |", "+---+", "|   |", "+---+"])
    );
}

#[tokio::test]
async fn ascending_sorts_put_nulls_first() {
    let ctx = context();
    let sql = "SELECT a FROM (VALUES (1), (NULL), (2)) t(a) ORDER BY a";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&["+---+", "| a |", "+---+", "|   |", "| 1 |", "| 2 |", "+---+"])
    );
}

#[tokio::test]
async fn ansi_mode_is_on_and_can_be_turned_off() {
    let ctx = context();
    let sql = "SELECT abs(a) AS a FROM (VALUES (CAST(-2147483648 AS INT))) t(a)";
    let err = query(&ctx, sql).await.unwrap_err().to_string();
    assert!(err.contains("overflow"), "{err}");

    ctx.sql("SET datafusion.execution.enable_ansi_mode = false")
        .await
        .unwrap();
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&[
            "+-------------+",
            "| a           |",
            "+-------------+",
            "| -2147483648 |",
            "+-------------+",
        ])
    );
}

#[tokio::test]
async fn spark_options_can_be_set() {
    let ctx = context();
    ctx.sql("SET spark.map_key_dedup_policy = 'LAST_WIN'")
        .await
        .unwrap();
    let state = ctx.state();
    let options = state.config().options().extensions.get::<SparkOptions>();
    assert_eq!(
        options.unwrap().map_key_dedup_policy,
        MapKeyDedupPolicy::LastWin
    );
}

/// Ballista rebuilds the session state on the client, the scheduler and every executor, so a
/// rebuilt state must resolve every function name as the original does, or the scheduler and the
/// executors can disagree on which `avg` a plan uses.
#[test]
fn rebuilding_the_session_state_keeps_the_spark_functions() {
    // Building a state recreates the functions that depend on the config, so functions are
    // compared by name and implementation, not by pointer.
    fn same(name: &str, a: &dyn Any, b: &dyn Any, a_name: &str, b_name: &str) {
        assert_eq!(a.type_id(), b.type_id(), "{name}");
        assert_eq!(a_name, b_name, "{name}");
    }
    let state = spark_session_state(spark_session_config()).unwrap();
    for _ in 0..20 {
        let rebuilt = SessionStateBuilder::new_from_existing(state.clone()).build();
        for (name, f) in state.scalar_functions() {
            let g = &rebuilt.scalar_functions()[name];
            same(
                name,
                f.inner().as_ref(),
                g.inner().as_ref(),
                f.name(),
                g.name(),
            );
        }
        for (name, f) in state.aggregate_functions() {
            let g = &rebuilt.aggregate_functions()[name];
            same(
                name,
                f.inner().as_ref(),
                g.inner().as_ref(),
                f.name(),
                g.name(),
            );
        }
        for (name, f) in state.window_functions() {
            let g = &rebuilt.window_functions()[name];
            same(
                name,
                f.inner().as_ref(),
                g.inner().as_ref(),
                f.name(),
                g.name(),
            );
        }
    }
}

#[tokio::test]
async fn mean_is_spark_avg() {
    let ctx = context();
    let state = ctx.state();
    assert!(Arc::ptr_eq(
        &state.aggregate_functions()["mean"],
        &state.aggregate_functions()["avg"]
    ));
    assert_eq!(
        query(&ctx, "SELECT mean(a) AS m FROM (VALUES (1), (2)) t(a)")
            .await
            .unwrap(),
        table(&["+-----+", "| m   |", "+-----+", "| 1.5 |", "+-----+"])
    );
}

#[tokio::test]
async fn generators_and_range_are_table_functions() {
    let ctx = context();
    assert_eq!(
        query(&ctx, "SELECT * FROM posexplode_outer(array(10, 20))")
            .await
            .unwrap(),
        table(&[
            "+-----+-----+",
            "| pos | col |",
            "+-----+-----+",
            "| 0   | 10  |",
            "| 1   | 20  |",
            "+-----+-----+",
        ])
    );
    assert_eq!(
        query(&ctx, "SELECT * FROM stack(2, 1, 'a', 2, 'b')")
            .await
            .unwrap(),
        table(&[
            "+------+------+",
            "| col0 | col1 |",
            "+------+------+",
            "| 1    | a    |",
            "| 2    | b    |",
            "+------+------+",
        ])
    );
    assert_eq!(
        query(&ctx, "SELECT * FROM range(5, 0, -2)").await.unwrap(),
        table(&["+----+", "| id |", "+----+", "| 5  |", "| 3  |", "| 1  |", "+----+"])
    );
}

#[tokio::test]
async fn spark_sql_gets_spark_literal_types_and_names() {
    let ctx = context();
    let plan = plan_sql(
        &ctx.state(),
        "SELECT 1, 1 + 2L, struct(1) AS s, map('k', 1) AS m",
    )
    .await
    .unwrap();
    let schema = plan.schema().as_arrow().clone();
    let fields: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| format!("{}: {}", f.name(), f.data_type()))
        .collect();
    assert_eq!(fields[0], "1: Int32");
    assert_eq!(fields[1], "(1 + 2): Int64");
    assert!(fields[2].contains("col1"), "{}", fields[2]);
    assert!(fields[3].starts_with("m: Map"), "{}", fields[3]);
}

#[tokio::test]
async fn seeded_random_functions_repeat() {
    let ctx = context();
    let sql = "SELECT rand(7) AS r, randn(7) AS n FROM range(0, 5)";
    let first = query(&ctx, sql).await.unwrap();
    assert_eq!(first, query(&ctx, sql).await.unwrap());
    let batches = ctx
        .sql("SELECT min(rand(3)) >= 0 AND max(rand(3)) < 1 AS ok FROM range(0, 1000)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        table(&["+------+", "| ok   |", "+------+", "| true |", "+------+"])
    );
}

#[tokio::test]
async fn assert_true_and_raise_error_raise_user_errors() {
    let ctx = context();
    assert_eq!(
        query(
            &ctx,
            "SELECT assert_true(id < 3, 'big') AS v FROM range(0, 3)"
        )
        .await
        .unwrap(),
        table(&["+---+", "| v |", "+---+", "|   |", "|   |", "|   |", "+---+"])
    );
    let failed = query(
        &ctx,
        "SELECT assert_true(id < 2, 'too big') FROM range(0, 3)",
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        failed.contains("[USER_RAISED_EXCEPTION] too big"),
        "{failed}"
    );
    let raised = query(&ctx, "SELECT raise_error('boom')")
        .await
        .unwrap_err()
        .to_string();
    assert!(raised.contains("[USER_RAISED_EXCEPTION] boom"), "{raised}");
}

#[tokio::test]
async fn volatile_filters_run_once_a_row() {
    let ctx = context();
    // Without `IsolateVolatileFilters`, DataFusion runs the filter once, on the row the unnest
    // reads, and keeps all of the rows or none (apache/datafusion#28433).
    let sql = "SELECT count(*) > 1000 AND count(*) < 9000 AS ok \
               FROM (SELECT unnest(range(0, 10000)) AS id) WHERE rand(1) < 0.5";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&["+------+", "| ok   |", "+------+", "| true |", "+------+"])
    );
}

#[tokio::test]
async fn spark_function_names_resolve_in_sql() {
    let ctx = context();
    let sql = "SELECT startswith('spark', 'sp') AS s, endswith('spark', 'rk') AS e, \
               listagg(v, '-') AS l, approx_count_distinct(v) AS n \
               FROM (VALUES ('a'), ('b')) t(v)";
    assert_eq!(
        query(&ctx, sql).await.unwrap(),
        table(&[
            "+------+------+-----+---+",
            "| s    | e    | l   | n |",
            "+------+------+-----+---+",
            "| true | true | a-b | 2 |",
            "+------+------+-----+---+",
        ])
    );
}

#[tokio::test]
async fn spark_functions_keep_names_datafusion_also_has() {
    let ctx = context();
    // Spark's `array_position` returns a BIGINT; DataFusion's, which it shadows, a UInt64.
    let plan = plan_sql(
        &ctx.state(),
        "SELECT array_position(array(1, 2, 3), 1) AS p",
    )
    .await
    .unwrap();
    assert_eq!(
        plan.schema().field(0).data_type(),
        &datafusion::arrow::datatypes::DataType::Int64
    );
}
