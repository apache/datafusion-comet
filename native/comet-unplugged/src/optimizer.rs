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

//! Optimizer rules that run before DataFusion's own.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::Column;
use datafusion::error::Result;
use datafusion::logical_expr::{col, Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

/// Computes a volatile filter predicate, such as `rand(1) < 0.5`, in a projection below the
/// filter, which then filters on that column. DataFusion's `PushDownFilter` pushes a predicate
/// that has no columns below an `Unnest`, where it runs once a row of the unnest's input instead
/// of once a row of its output (apache/datafusion#28433). It keeps a filter above a projection
/// whose expression is volatile.
#[derive(Debug, Default)]
pub struct IsolateVolatileFilters;

const PREDICATE: &str = "__volatile_predicate";

impl OptimizerRule for IsolateVolatileFilters {
    fn name(&self) -> &str {
        "isolate_volatile_filters"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(filter) = plan else {
            return Ok(Transformed::no(plan));
        };
        if !filter.predicate.is_volatile() {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        }
        let input = Arc::unwrap_or_clone(filter.input);
        let columns: Vec<Expr> = input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        let plan = LogicalPlanBuilder::from(input)
            .project(
                columns
                    .iter()
                    .cloned()
                    .chain([filter.predicate.alias(PREDICATE)]),
            )?
            .filter(col(Column::new_unqualified(PREDICATE)))?
            .project(columns)?
            .build()?;
        Ok(Transformed::yes(plan))
    }
}
