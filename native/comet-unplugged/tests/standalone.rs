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
//! Spark SQL on Ballista, with the scheduler and an executor in this process.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::SessionContext;

#[tokio::test]
async fn executors_run_spark_functions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT * FROM (VALUES (1, 'x', 'y'), (2, 'x', NULL), (3, 'z', 'w')) \
             AS t(k, a, b)) TO '{}' STORED AS PARQUET",
            path.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let ctx = comet_unplugged::standalone().await.unwrap();
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{}'",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    // The GROUP BY adds a shuffle, so the Spark functions run in a stage on the executor.
    let batches = ctx
        .sql(
            "SELECT concat(a, b) AS c, count(*) AS n, sha2(max(a), 256) AS h \
             FROM t GROUP BY concat(a, b) ORDER BY c",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+----+---+------------------------------------------------------------------+",
            "| c  | n | h                                                                |",
            "+----+---+------------------------------------------------------------------+",
            "|    | 1 | 2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881 |",
            "| xy | 1 | 2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881 |",
            "| zw | 1 | 594e519ae499312b29433b7dd8a97ff068defcba9755b6d5d00e84c524d67b06 |",
            "+----+---+------------------------------------------------------------------+",
        ]
        .join("\n")
    );
    // datafusion-spark's base64 becomes a call of DataFusion's encode, which the executor must not
    // take for Spark's encode, whose second argument is a charset.
    let batches = ctx
        .sql("SELECT base64(a) AS b, count(*) AS n FROM t GROUP BY base64(a) ORDER BY b")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+------+---+",
            "| b    | n |",
            "+------+---+",
            "| eA== | 2 |",
            "| eg== | 1 |",
            "+------+---+",
        ]
        .join("\n")
    );
}
