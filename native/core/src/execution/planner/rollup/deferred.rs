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

//! Carry matched build strings through a private join/rollup path as Arrow
//! dictionaries. Each group that reaches a hash table is decoded first, so
//! distinct dictionaries never make identical keys appear different.

use super::*;
use datafusion::{
    common::{JoinType, NullEquality},
    physical_expr::expressions::{CastExpr, Column},
    physical_plan::{
        joins::{HashJoinExec, PartitionMode},
        projection::ProjectionExec,
    },
};

fn independent(expr: &Arc<dyn PhysicalExpr>, changed: &[bool]) -> bool {
    if let Some(col) = expr.downcast_ref::<Column>() {
        return changed.get(col.index()) == Some(&false);
    }
    expr.children()
        .iter()
        .all(|child| independent(child, changed))
}

pub(super) fn defer(
    input: &Arc<dyn ExecutionPlan>,
    spec: &RollupSpec,
) -> Option<Arc<dyn ExecutionPlan>> {
    let mut chain = vec![];
    let mut node = input;
    while let Some(p) = node.downcast_ref::<ProjectionExec>() {
        chain.push(p);
        node = p.input();
    }
    let join = node.downcast_ref::<HashJoinExec>()?;
    let [(build, probe)] = join.on() else {
        return None;
    };
    let key = build.downcast_ref::<Column>()?.index();
    let schema = join.left().schema();
    if join.join_type() != &JoinType::Inner
        || join.filter().is_some()
        || join.partition_mode() != &PartitionMode::Partitioned
        || join.null_equality() != NullEquality::NullEqualsNothing
        || join.contains_projection()
        || !join.dynamic_expressions_produced().is_empty()
        || !probe.is::<Column>()
        || !schema.fields().get(key)?.data_type().is_signed_integer()
    {
        return None;
    }
    // A projection may refer to a label more than once. Follow ordinals,
    // including the projection that restores a build-right join's column order.
    let mut changed: Vec<bool> = schema
        .fields()
        .iter()
        .map(|f| f.data_type() == &DataType::Utf8)
        .collect();
    if !changed.iter().any(|x| *x) {
        return None;
    }
    let projected = schema.fields().iter().enumerate().map(|(i, f)| {
        let e: Arc<dyn PhysicalExpr> = Arc::new(Column::new(f.name(), i));
        let e: Arc<dyn PhysicalExpr> = if changed[i] {
            Arc::new(CastExpr::new(
                e,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                None,
            ))
        } else {
            e
        };
        (e, f.name().clone())
    });
    let build = Arc::new(ProjectionExec::try_new(projected, Arc::clone(join.left())).ok()?);
    // Reuse the original join's metrics and keep the full matching algorithm,
    // including every duplicate pair and the original null semantics.
    let mut narrow = join
        .builder()
        .with_new_children(vec![build, Arc::clone(join.right())])
        .ok()?
        .recompute_properties()
        .build_exec()
        .ok()?;
    changed.resize(narrow.schema().fields().len(), false);
    for projection in chain.into_iter().rev() {
        let next = projection
            .expr()
            .iter()
            .map(|e| {
                if let Some(c) = e.expr.downcast_ref::<Column>() {
                    return changed.get(c.index()).copied();
                }
                independent(&e.expr, &changed).then_some(false)
            })
            .collect::<Option<Vec<_>>>()?;
        narrow = Arc::new(ProjectionExec::try_new(projection.expr().iter().cloned(), narrow).ok()?);
        changed = next;
    }
    if !*changed.get(*spec.sources.first()?)?
        || spec
            .arguments
            .iter()
            .any(|&i| changed.get(i) != Some(&false))
    {
        return None;
    }
    Some(narrow)
}

pub(super) fn materialize(a: &ArrayRef) -> Result<ArrayRef> {
    if let DataType::Dictionary(_, value) = a.data_type() {
        Ok(arrow::compute::cast(a, value)?)
    } else {
        Ok(Arc::clone(a))
    }
}
