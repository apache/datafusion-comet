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
//! The distribution links core and its readers into one JNI library. Both the
//! driver and the executor load that library and install the same providers.
//! Providers must use the same DataFusion execution plan types as core.

use std::sync::{Arc, OnceLock};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_comet_proto::spark_operator::SparkStructField;

use super::planner::convert_spark_types_to_arrow_schema;

/// A provider decodes its own ContribScan payload and constructs a leaf plan.
pub struct NativeScanProvider {
    /// Exact type URL in the JVM's `ContribScan` envelope.
    pub type_url: &'static str,
    /// Names queried through `NativeBase.isFeatureEnabled`.
    pub capabilities: &'static [&'static str],
    /// Decode the envelope's value and return the execution plan for this task.
    pub plan: fn(&[u8]) -> Result<Arc<dyn ExecutionPlan>>,
}

static PROVIDERS: OnceLock<&'static [NativeScanProvider]> = OnceLock::new();

/// Install all providers once when the native library loads, before Spark queries
/// its capabilities. A second installation or duplicate type URL is rejected.
pub fn install(providers: &'static [NativeScanProvider]) -> Result<()> {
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
    PROVIDERS.set(providers).map_err(|_| {
        DataFusionError::Configuration("Native scan providers already installed".into())
    })
}

pub(crate) fn supports(feature: &str) -> bool {
    PROVIDERS
        .get()
        .is_some_and(|providers| providers.iter().any(|p| p.capabilities.contains(&feature)))
}

pub(crate) fn lookup(type_url: &str) -> Option<&'static NativeScanProvider> {
    PROVIDERS.get()?.iter().find(|p| p.type_url == type_url)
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
    use crate::execution::planner::PhysicalPlanner;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion_comet_proto::spark_operator::{operator::OpStruct, ContribScan, Operator};

    #[test]
    fn registered_scan_is_discoverable_and_planned_by_type_url() {
        const URL: &str = "type.googleapis.com/test.ExampleScan";
        static SCANS: &[NativeScanProvider] = &[NativeScanProvider {
            type_url: URL,
            capabilities: &["example-reader"],
            plan: |payload| {
                assert_eq!(payload, b"partition 3");
                Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))))
            },
        }];
        let op = Operator {
            plan_id: 42,
            op_struct: Some(OpStruct::ContribScan(ContribScan {
                type_url: URL.into(),
                value: b"partition 3".to_vec(),
            })),
            ..Default::default()
        };
        let planner = PhysicalPlanner::default();
        assert!(!crate::is_feature_enabled("example-reader"));
        let error = planner.create_plan(&op, &mut vec![], 1).unwrap_err();
        assert!(error.to_string().contains(URL));

        install(SCANS).unwrap();
        assert!(crate::is_feature_enabled("example-reader"));
        assert!(lookup("type.googleapis.com/other.ExampleScan").is_none());
        let (_, _, plan) = planner.create_plan(&op, &mut vec![], 1).unwrap();
        assert_eq!(plan.plan_id, op.plan_id);
        assert!(plan.native_plan.is::<EmptyExec>());
    }
}
