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
