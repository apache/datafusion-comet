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

//! Native leaf scans linked by distributions that embed Comet as an rlib.
//!
//! This experimental Rust API can change between releases. Pin Comet to a Git
//! revision and build providers against the same DataFusion and Arrow types as core.
//!
//! The scalar UDF SDK processes arrays that are already available. A scan can
//! wait for I/O between batches. Returning a DataFusion plan lets Comet poll
//! its asynchronous stream directly and drop it on cancellation. Arrow C Stream's
//! blocking `get_next` would need a bridge, or a separate asynchronous protocol.
//! This choice trades independent loading for a shared execution model. Access
//! to `TaskContext` is optional.
//!
//! The distribution links the provider crates into the same JNI library as
//! Comet. Load that library on the driver and every executor. If the driver
//! selects a scan and the executor lacks its provider, the task fails.
//!
//! Comet checks its built-in Delta handlers first. They match type URL suffixes
//! and can use Comet's private physical planner to prepare files and object stores.
//! A registered provider matches the exact type URL and receives only the payload
//! bytes at planning time. Its plan can access Comet's session configuration,
//! object store registry and memory pool through the DataFusion `TaskContext`
//! passed to `ExecutionPlan::execute`.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_comet_proto::spark_operator::SparkStructField;

use super::planner::convert_spark_types_to_arrow_schema;

/// A provider decodes its own ContribScan payload and constructs a leaf plan.
pub struct NativeScanProvider {
    /// Exact type URL in the JVM's `ContribScan` envelope.
    pub type_url: &'static str,
    /// Decode the envelope's value into a plan with exactly one output partition.
    /// Comet executes only partition 0 for the current Spark task.
    pub plan: fn(&[u8]) -> Result<Arc<dyn ExecutionPlan>>,
}

/// Declare one static per reader with `#[linkme::distributed_slice(SCAN_PROVIDERS)]`.
/// The final `cdylib` must link the provider crate. If nothing else references
/// it, add `use my_reader as _;` in the final crate to retain its declaration.
/// An ordinary Comet build has an empty slice. No JNI registration is required.
#[linkme::distributed_slice]
pub static SCAN_PROVIDERS: [NativeScanProvider];

/// Link order must never decide which planner handles a type URL.
pub(crate) fn validate(providers: &[NativeScanProvider]) -> Result<()> {
    for (i, provider) in providers.iter().enumerate() {
        if providers[..i]
            .iter()
            .any(|p| p.type_url == provider.type_url)
        {
            return Err(DataFusionError::Configuration(format!(
                "Duplicate native scan provider for {}",
                provider.type_url
            )));
        }
    }
    Ok(())
}

pub(crate) fn lookup(type_url: &str) -> Option<&'static NativeScanProvider> {
    SCAN_PROVIDERS.iter().find(|p| p.type_url == type_url)
}

/// Plan a linked scan by its exact type URL after built-in handlers decline it.
/// A distribution can also use this to test its provider without starting Spark.
pub fn plan(type_url: &str, payload: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
    let provider = lookup(type_url).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Received a contrib_scan operator (type_url: {type_url}) but core was built without a \
             contrib that handles it. Enable the matching Cargo feature or link a \
             native scan provider for this type URL."
        ))
    })?;
    let exec = (provider.plan)(payload)?;
    let count = exec.output_partitioning().partition_count();
    if count != 1 {
        return Err(DataFusionError::Plan(format!(
            "Native scan provider {type_url} returned {count} output partitions, expected exactly one"
        )));
    }
    Ok(exec)
}

/// Convert a projection using the same supported Spark types and metadata as
/// Comet's built-in scans. The provider must validate its projection on the JVM.
pub fn output_schema(fields: &[SparkStructField]) -> Result<SchemaRef> {
    if let Some(field) = fields.iter().find(|field| field.data_type.is_none()) {
        return Err(DataFusionError::Plan(format!(
            "Missing type for scan field {}",
            field.name
        )));
    }
    Ok(convert_spark_types_to_arrow_schema(fields))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_provider_urls_are_rejected() {
        const PROVIDER: NativeScanProvider = NativeScanProvider {
            type_url: "type.googleapis.com/test.ExampleScan",
            plan: |_| unreachable!(),
        };
        let error = validate(&[PROVIDER, PROVIDER]).unwrap_err();
        assert!(error.to_string().contains(PROVIDER.type_url));
    }

    #[test]
    fn output_schema_rejects_a_field_without_a_type() {
        let field = SparkStructField {
            name: "amount".into(),
            ..Default::default()
        };
        let error = output_schema(&[field]).unwrap_err();
        assert!(error
            .to_string()
            .contains("Missing type for scan field amount"));
    }
}
