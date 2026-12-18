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
pub mod dialect;
pub mod functions;
pub mod generate;
pub mod logging;
pub mod optimizer;
pub mod rewrite;

use std::collections::HashMap;
use std::sync::Arc;

use ballista::prelude::SessionContextExt;
use ballista_core::object_store::{session_config_with_s3_support, session_state_with_s3_support};
use ballista_core::registry::BallistaFunctionRegistry;
use datafusion::common::config::Dialect;
use datafusion::error::Result;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_spark::{SessionStateBuilderSpark, SparkOptions};

/// Ballista's session config with S3 support, plus the Spark SQL dialect, Spark's default catalog
/// and database names (`spark_catalog` and `default`), the `spark.*` options of datafusion-spark,
/// and Spark 4's defaults for null ordering and ANSI mode.
pub fn spark_session_config() -> SessionConfig {
    let mut config =
        session_config_with_s3_support().with_option_extension(SparkOptions::default());
    let options = config.options_mut();
    options.sql_parser.dialect = Dialect::Spark;
    options.catalog.default_catalog = "spark_catalog".to_string();
    options.catalog.default_schema = "default".to_string();
    options.sql_parser.default_null_ordering = "nulls_min".to_string();
    options.execution.enable_ansi_mode = true;
    config
}

/// Ballista's session state with S3 support, with the Spark functions and expression planner of
/// datafusion-spark in place of DataFusion's functions of the same names, and Spark's generators
/// as table functions.
///
/// `config` must come from [`spark_session_config`], possibly with settings changed: a config
/// without the `spark.*` options would silently use their defaults.
pub fn spark_session_state(config: SessionConfig) -> Result<SessionState> {
    let state = session_state_with_s3_support(config)?;
    let mut rules = state.optimizers().to_vec();
    rules.insert(0, Arc::new(optimizer::IsolateVolatileFilters));
    let state = SessionStateBuilder::new_from_existing(state)
        .with_spark_features()
        .with_optimizer_rules(rules)
        .build();
    let mut state = without_shadowed_functions(state);
    for f in functions::spark_extra_functions() {
        datafusion::execution::FunctionRegistry::register_udf(&mut state, f)?;
    }
    for (name, f) in generate::generator_table_functions() {
        state.register_udtf(&name, f);
    }
    Ok(state)
}

/// Spark's names for functions that are registered under other names: `mean` stays as Spark's
/// `avg`, and the rest are names Spark has that DataFusion spells differently.
const SCALAR_ALIASES: &[(&str, &str)] = &[("starts_with", "startswith"), ("ends_with", "endswith")];
const AGGREGATE_ALIASES: &[(&str, &str)] = &[
    ("avg", "mean"),
    ("approx_distinct", "approx_count_distinct"),
    ("string_agg", "listagg"),
];

/// Drops each DataFusion function that a Spark function took a name or alias from, such as
/// DataFusion's `avg`, which kept only its alias `mean`, and `array_has`, which lost its alias
/// `array_contains`. Ballista rebuilds the session state on the client, the scheduler and every
/// executor, registering each function under all of its names in no fixed order. A function
/// left like this would take its names back in some of the rebuilt states, and the scheduler and
/// the executors could then plan and run the same query with different functions.
///
/// The names that go with them are not Spark's. It then adds Spark's names from the tables above.
fn without_shadowed_functions(state: SessionState) -> SessionState {
    fn owning<F>(
        functions: &HashMap<String, Arc<F>>,
        names: impl Fn(&F) -> Vec<String>,
    ) -> Vec<Arc<F>> {
        let mut kept: Vec<Arc<F>> = vec![];
        for f in functions.values() {
            let owns_all = names(f)
                .iter()
                .all(|n| functions.get(n).is_some_and(|g| Arc::ptr_eq(f, g)));
            if owns_all && !kept.iter().any(|k| Arc::ptr_eq(k, f)) {
                kept.push(Arc::clone(f));
            }
        }
        kept
    }
    let mut scalar = owning(state.scalar_functions(), |f| {
        [vec![f.name().to_string()], f.aliases().to_vec()].concat()
    });
    let mut aggregate = owning(state.aggregate_functions(), |f| {
        [vec![f.name().to_string()], f.aliases().to_vec()].concat()
    });
    let window = owning(state.window_functions(), |f| {
        [vec![f.name().to_string()], f.aliases().to_vec()].concat()
    });
    for f in scalar.iter_mut() {
        if let Some((_, alias)) = SCALAR_ALIASES.iter().find(|(n, _)| f.name() == *n) {
            if !f.aliases().iter().any(|a| a == alias) {
                *f = Arc::new(f.as_ref().clone().with_aliases([*alias]));
            }
        }
    }
    for f in aggregate.iter_mut() {
        if let Some((_, alias)) = AGGREGATE_ALIASES.iter().find(|(n, _)| f.name() == *n) {
            if !f.aliases().iter().any(|a| a == alias) {
                *f = Arc::new(f.as_ref().clone().with_aliases([*alias]));
            }
        }
    }
    SessionStateBuilder::new_from_existing(state)
        .with_scalar_functions(scalar)
        .with_aggregate_functions(aggregate)
        .with_window_functions(window)
        .build()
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
    with_spark_functions(ctx)
}

/// A session that runs Spark SQL on a scheduler and an executor in this process.
pub async fn standalone() -> Result<SessionContext> {
    let state = spark_session_state(spark_session_config())?;
    let ctx = SessionContext::standalone_with_state(state).await?;
    with_spark_functions(ctx)
}

/// Ballista 56 replaces the functions of the state given to `remote_with_state` and
/// `standalone_with_state` with DataFusion's defaults on the client
/// (apache/datafusion-ballista#2959), so they are replaced with those of [`spark_session_state`]
/// again. Registering the Spark functions on top of DataFusion's would leave DataFusion functions
/// that share names with them, which [`without_shadowed_functions`] removes.
fn with_spark_functions(ctx: SessionContext) -> Result<SessionContext> {
    let spark = spark_session_state(spark_session_config())?;
    let state = SessionStateBuilder::new_from_existing(ctx.state())
        .with_scalar_functions(spark.scalar_functions().values().cloned().collect())
        .with_aggregate_functions(spark.aggregate_functions().values().cloned().collect())
        .with_window_functions(spark.window_functions().values().cloned().collect())
        .with_table_functions(spark.table_functions().clone())
        .build();
    Ok(SessionContext::new_with_state(state))
}
