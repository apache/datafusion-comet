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

//! Spark's settings, as the client sees them.

use std::collections::BTreeMap;

use std::sync::Arc;

use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;

/// Spark's defaults for the settings Spark Connect clients read.
const DEFAULTS: &[(&str, &str)] = &[
    ("spark.sql.session.timeZone", "UTC"),
    ("spark.sql.sources.default", "parquet"),
    ("spark.sql.ansi.enabled", "true"),
    ("spark.sql.timestampType", "TIMESTAMP_LTZ"),
    // Above this size, clients upload a local relation as an artifact, which this server does
    // not support, instead of sending it in the plan.
    ("spark.sql.session.localRelationCacheThreshold", "67108864"),
    ("spark.sql.session.localRelationChunkSizeRows", "10000"),
    ("spark.sql.session.localRelationChunkSizeBytes", "16777216"),
    (
        "spark.sql.session.localRelationBatchOfChunksSizeBytes",
        "1073741824",
    ),
    ("spark.sql.repl.eagerEval.enabled", "false"),
    ("spark.sql.repl.eagerEval.maxNumRows", "20"),
    ("spark.sql.repl.eagerEval.truncate", "20"),
    ("spark.sql.pyspark.inferNestedDictAsStruct.enabled", "false"),
    (
        "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled",
        "false",
    ),
    (
        "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled",
        "false",
    ),
    ("spark.sql.execution.pandas.inferPandasDictAsMap", "false"),
    (
        "spark.sql.execution.pandas.convertToArrowArraySafely",
        "true",
    ),
    ("spark.sql.execution.pandas.structHandlingMode", "legacy"),
    ("spark.sql.execution.arrow.useLargeVarTypes", "false"),
    (
        "spark.sql.execution.arrow.pyspark.selfDestruct.enabled",
        "false",
    ),
    ("spark.sql.execution.pythonUDF.arrow.enabled", "false"),
    ("spark.sql.execution.pythonUDTF.arrow.enabled", "false"),
    ("spark.sql.execution.pyspark.binaryAsBytes", "true"),
    ("spark.sql.pyspark.jvmStacktrace.enabled", "false"),
    ("spark.sql.connect.serverStacktrace.enabled", "false"),
];

/// Spark settings with a DataFusion setting of the same meaning.
const DATAFUSION_KEYS: &[(&str, &str)] = &[
    (
        "spark.sql.ansi.enabled",
        "datafusion.execution.enable_ansi_mode",
    ),
    (
        "spark.sql.session.timeZone",
        "datafusion.execution.time_zone",
    ),
];

/// The Spark settings of a session that DataFusion has no equivalent of, kept with the session's
/// DataFusion settings so that planning can read them.
#[derive(Debug, Default, Clone)]
pub struct SparkSettings {
    values: BTreeMap<String, String>,
    user: String,
}

impl SparkSettings {
    fn of(state: &SessionState) -> Option<Arc<Self>> {
        state.config().get_extension::<Self>()
    }

    /// The value of `key` in the session of `state`, or its default.
    pub fn get(state: &SessionState, key: &str) -> Option<String> {
        Self::of(state)
            .and_then(|s| s.values.get(key).cloned())
            .or_else(|| {
                DEFAULTS
                    .iter()
                    .find(|(k, _)| *k == key)
                    .map(|(_, v)| v.to_string())
            })
    }

    /// The user the client connected as, which Spark's `current_user()` returns.
    pub fn user(state: &SessionState) -> String {
        Self::of(state).map(|s| s.user.clone()).unwrap_or_default()
    }

    /// `spark.sql.sources.default`, or the source given, as the name of a file format: Spark also
    /// takes a source's class or package name, such as `org.apache.spark.sql.json`.
    pub fn source_format(state: &SessionState, given: Option<&str>) -> String {
        let source = match given {
            Some(s) => s.to_string(),
            None => Self::get(state, "spark.sql.sources.default").unwrap_or_default(),
        };
        source
            .rsplit('.')
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase()
    }
}

/// A session's settings, as `spark.conf` reads and writes them: DataFusion's own, and the
/// session's [`SparkSettings`].
pub struct SessionConf;

impl SessionConf {
    /// Gives the session of `ctx` its Spark settings, for the client's `user`.
    pub fn init(ctx: &SessionContext, user: &str) {
        let settings = SparkSettings {
            values: BTreeMap::new(),
            user: user.to_string(),
        };
        ctx.state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(settings));
    }

    pub fn get(ctx: &SessionContext, key: &str) -> Option<String> {
        let state = ctx.state_ref();
        let state = state.read();
        SparkSettings::get(&state, key).or_else(|| {
            state
                .config_options()
                .entries()
                .into_iter()
                .find(|e| e.key == key)
                .map(|e| e.value.unwrap_or_default())
        })
    }

    pub fn set(ctx: &SessionContext, key: &str, value: &str) -> Result<(), String> {
        let df_key = DATAFUSION_KEYS
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, d)| *d)
            .unwrap_or(key);
        let result = ctx
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .set(df_key, value);
        // Spark's own settings that DataFusion has no equivalent of are kept in the session's
        // `SparkSettings`, for the client to read back and for planning.
        if let Err(e) = result {
            if df_key.starts_with("datafusion.") {
                return Err(e.to_string());
            }
        }
        Self::update(ctx, |values| {
            values.insert(key.to_string(), value.to_string());
        });
        Ok(())
    }

    pub fn unset(ctx: &SessionContext, key: &str) {
        Self::update(ctx, |values| {
            values.remove(key);
        });
    }

    fn update(ctx: &SessionContext, change: impl FnOnce(&mut BTreeMap<String, String>)) {
        let state = ctx.state_ref();
        let mut state = state.write();
        let config = state.config_mut();
        let mut settings = config
            .get_extension::<SparkSettings>()
            .map(|s| s.as_ref().clone())
            .unwrap_or_default();
        change(&mut settings.values);
        config.set_extension(Arc::new(settings));
    }

    pub fn all(ctx: &SessionContext, prefix: Option<&str>) -> Vec<(String, String)> {
        let state = ctx.state_ref();
        let state = state.read();
        let mut all: BTreeMap<String, String> = DEFAULTS
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        for e in state.config_options().entries() {
            all.insert(e.key, e.value.unwrap_or_default());
        }
        if let Some(s) = SparkSettings::of(&state) {
            all.extend(s.values.clone());
        }
        all.into_iter()
            .filter(|(k, _)| prefix.is_none_or(|p| k.starts_with(p)))
            .collect()
    }
}
