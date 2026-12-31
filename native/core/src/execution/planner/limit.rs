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

use std::sync::Arc;

use datafusion::physical_plan::{
    limit::{GlobalLimitExec, LocalLimitExec},
    ExecutionPlan,
};
use datafusion_comet_proto::spark_operator::Operator;
use jni::objects::{Global, JObject};

use super::{operator_registry::OperatorBuilder, PhysicalPlanner, PlanCreationResult};
use crate::{
    execution::{operators::ExecutionError, spark_plan::SparkPlan},
    extract_op,
};

/// Builder for Spark `Limit` operators.
pub struct LimitBuilder;

impl OperatorBuilder for LimitBuilder {
    fn build(
        &self,
        spark_plan: &Operator,
        inputs: &mut Vec<Arc<Global<JObject<'static>>>>,
        partition_count: usize,
        planner: &PhysicalPlanner,
    ) -> PlanCreationResult {
        let limit = extract_op!(spark_plan, Limit);
        let children = &spark_plan.children;

        assert_eq!(children.len(), 1);
        let num = limit.limit;
        let offset: i32 = limit.offset;
        if num != -1 && offset > num {
            return Err(ExecutionError::GeneralError(format!(
                "Invalid limit/offset combination: [{num}. {offset}]"
            )));
        }
        let (scans, shuffle_scans, child) =
            planner.create_plan(&children[0], inputs, partition_count)?;
        let limit_exec: Arc<dyn ExecutionPlan> = if offset == 0 {
            Arc::new(LocalLimitExec::new(
                Arc::clone(&child.native_plan),
                num as usize,
            ))
        } else {
            let fetch = if num == -1 {
                None
            } else {
                Some((num - offset) as usize)
            };
            Arc::new(GlobalLimitExec::new(
                Arc::clone(&child.native_plan),
                offset as usize,
                fetch,
            ))
        };
        Ok((
            scans,
            shuffle_scans,
            Arc::new(SparkPlan::new(spark_plan.plan_id, limit_exec, vec![child])),
        ))
    }
}
