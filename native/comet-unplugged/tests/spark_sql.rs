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

use comet_unplugged::{spark_session_config, spark_session_state};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::Result;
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
