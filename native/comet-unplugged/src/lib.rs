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
//! Spark SQL on [Apache DataFusion Ballista], with the Spark functions of [datafusion-spark].
//!
//! The scheduler, every executor and every client need the same session setup: the client to
//! parse and plan Spark SQL, the scheduler to decode and plan the client's logical plans, and the
//! executors to decode the functions of the stages they run. [`spark_session_config`] and
//! [`spark_session_state`] are that setup.
//!
//! Spark semantics are best effort. The Comet Spark plugin is the choice when results must match
//! Spark.
//!
//! [Apache DataFusion Ballista]: https://datafusion.apache.org/ballista/
//! [datafusion-spark]: https://github.com/apache/datafusion-spark

pub mod connect;
pub mod logging;

use ballista::prelude::SessionContextExt;
use ballista_core::object_store::{session_config_with_s3_support, session_state_with_s3_support};
use ballista_core::registry::BallistaFunctionRegistry;
use datafusion::common::config::Dialect;
use datafusion::error::Result;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_spark::{SessionStateBuilderSpark, SparkOptions};

/// Ballista's session config with S3 support, plus the Spark SQL dialect, the
/// `spark.*` options of datafusion-spark, and Spark 4's defaults for null ordering and ANSI mode.
pub fn spark_session_config() -> SessionConfig {
    let mut config =
        session_config_with_s3_support().with_option_extension(SparkOptions::default());
    let options = config.options_mut();
    options.sql_parser.dialect = Dialect::Spark;
    options.sql_parser.default_null_ordering = "nulls_min".to_string();
    options.execution.enable_ansi_mode = true;
    config
}

/// Ballista's session state with S3 support, with the Spark functions and expression planner of
/// datafusion-spark in place of DataFusion's functions of the same names.
///
/// `config` must come from [`spark_session_config`], possibly with settings changed: a config
/// without the `spark.*` options would silently use their defaults.
pub fn spark_session_state(config: SessionConfig) -> Result<SessionState> {
    let state = session_state_with_s3_support(config)?;
    Ok(SessionStateBuilder::new_from_existing(state)
        .with_spark_features()
        .build())
}

/// The functions an executor decodes stage plans with.
pub fn spark_function_registry() -> Result<BallistaFunctionRegistry> {
    Ok((&spark_session_state(spark_session_config())?).into())
}

/// A session that runs Spark SQL on the Ballista scheduler at `url`, such as
/// `df://localhost:50050`. The scheduler and executors must be `comet-scheduler` and
/// `comet-executor`, or set up with this crate's session config and state.
pub async fn remote(url: &str) -> Result<SessionContext> {
    let state = spark_session_state(spark_session_config())?;
    let ctx = SessionContext::remote_with_state(url, state).await?;
    register_spark_functions(&ctx)?;
    Ok(ctx)
}

/// A session that runs Spark SQL on a scheduler and an executor in this process.
pub async fn standalone() -> Result<SessionContext> {
    let state = spark_session_state(spark_session_config())?;
    let ctx = SessionContext::standalone_with_state(state).await?;
    register_spark_functions(&ctx)?;
    Ok(ctx)
}

/// Ballista 56 replaces the functions of the state given to `remote_with_state` and
/// `standalone_with_state` with DataFusion's defaults on the client
/// (apache/datafusion-ballista#2959), so they are registered again.
fn register_spark_functions(ctx: &SessionContext) -> Result<()> {
    datafusion_spark::register_all(&mut *ctx.state_ref().write())
}
