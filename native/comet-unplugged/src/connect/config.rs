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
#[derive(Debug, Default)]
pub struct SparkSettings(pub BTreeMap<String, String>);

impl SparkSettings {
    /// The value of `key` in the session of `state`, or its default.
    pub fn get(state: &datafusion::execution::SessionState, key: &str) -> Option<String> {
        state
            .config()
            .get_extension::<SparkSettings>()
            .and_then(|s| s.0.get(key).cloned())
            .or_else(|| {
                DEFAULTS
                    .iter()
                    .find(|(k, _)| *k == key)
                    .map(|(_, v)| v.to_string())
            })
    }
}

#[derive(Default)]
pub struct SessionConf {
    values: BTreeMap<String, String>,
}

impl SessionConf {
    pub fn get(&self, ctx: &SessionContext, key: &str) -> Option<String> {
        if let Some(v) = self.values.get(key) {
            return Some(v.clone());
        }
        if let Some((_, v)) = DEFAULTS.iter().find(|(k, _)| *k == key) {
            return Some(v.to_string());
        }
        ctx.state()
            .config_options()
            .entries()
            .into_iter()
            .find(|e| e.key == key)
            .map(|e| e.value.unwrap_or_default())
    }

    pub fn set(&mut self, ctx: &SessionContext, key: &str, value: &str) -> Result<(), String> {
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
        // Spark's own settings DataFusion has no equivalent of are kept for the client to read
        // back, but change nothing.
        if let Err(e) = result {
            if df_key.starts_with("datafusion.") {
                return Err(e.to_string());
            }
        }
        self.values.insert(key.to_string(), value.to_string());
        self.publish(ctx);
        Ok(())
    }

    pub fn unset(&mut self, ctx: &SessionContext, key: &str) {
        self.values.remove(key);
        self.publish(ctx);
    }

    fn publish(&self, ctx: &SessionContext) {
        let settings = SparkSettings(self.values.clone());
        ctx.state_ref()
            .write()
            .config_mut()
            .set_extension(std::sync::Arc::new(settings));
    }

    pub fn all(&self, ctx: &SessionContext, prefix: Option<&str>) -> Vec<(String, String)> {
        let mut all: BTreeMap<String, String> = DEFAULTS
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        for e in ctx.state().config_options().entries() {
            all.insert(e.key, e.value.unwrap_or_default());
        }
        all.extend(self.values.clone());
        all.into_iter()
            .filter(|(k, _)| prefix.is_none_or(|p| k.starts_with(p)))
            .collect()
    }
}
