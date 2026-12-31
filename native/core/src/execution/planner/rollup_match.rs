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

//! Recognize a nested chain of grouping sets and bind each SUM before Expand.
//! Decimal arithmetic also needs the execution-time overflow guard in the rollup stream.

use std::{collections::HashSet, sync::Arc};

use arrow::datatypes::DataType;
use datafusion::{
    physical_expr::{
        expressions::{Column, Literal},
        PhysicalExpr,
    },
    physical_plan::{
        aggregates::{AggregateExec, AggregateMode},
        projection::ProjectionExec,
        ExecutionPlan,
    },
    scalar::ScalarValue,
};
use datafusion_comet_operators::ExpandExec;
use datafusion_comet_spark_expr::SumDecimal;

#[derive(Clone, Debug)]
pub(super) struct Level {
    /// Positions in the aggregate output. Every other position is a constant.
    pub keys: Vec<usize>,
    pub constants: Vec<(usize, ScalarValue)>,
}

#[derive(Clone, Debug)]
pub(super) struct RollupSpec {
    pub levels: Vec<Level>,
    /// Positions before Expand, in the same order as the finest level's keys.
    pub sources: Vec<usize>,
    pub arguments: Vec<usize>,
    pub precisions: Vec<u8>,
}

// The sum argument can read only the same source columns at every level.
// A masked column or grouping ID has no single value before Expand.
fn bind(
    expr: &Arc<dyn PhysicalExpr>,
    expand: &ExpandExec,
    input: &arrow::datatypes::SchemaRef,
) -> Option<Arc<dyn PhysicalExpr>> {
    if let Some(col) = expr.downcast_ref::<Column>() {
        let slot = col.index();
        let branches = expand.projections();
        let first = branches.first()?.get(slot)?;
        let source = first.downcast_ref::<Column>()?.index();
        if input.fields().get(source)?.data_type()
            != expand.schema().fields().get(slot)?.data_type()
            || !branches.iter().all(|branch| branch[slot].eq(first))
        {
            return None;
        }
        return Some(Arc::clone(first));
    }
    if expr.is::<Literal>() {
        return Some(Arc::clone(expr));
    }
    let children = expr.children();
    if expr.is_volatile_node() || children.is_empty() {
        return None;
    }
    let args = children
        .into_iter()
        .map(|c| bind(c, expand, input))
        .collect::<Option<Vec<_>>>()?;
    Arc::clone(expr).with_new_children(args).ok()
}

pub(super) fn recognize(agg: &AggregateExec) -> Option<(RollupSpec, Arc<dyn ExecutionPlan>)> {
    if agg.mode() != &AggregateMode::Partial
        || !agg.group_expr().is_single()
        || agg.limit_options().is_some()
        || agg.aggr_expr().is_empty()
        || agg.filter_expr().iter().any(Option::is_some)
    {
        return None;
    }
    let expand = agg.input().downcast_ref::<ExpandExec>()?;
    let source = Arc::clone(*expand.children().first()?);
    let input = source.schema();
    let expanded = expand.schema();
    let branches = expand.projections();
    if branches.len() < 2
        || branches.iter().any(|branch| {
            branch.len() != expanded.fields().len()
                || branch
                    .iter()
                    .any(|e| !e.is::<Column>() && !e.is::<Literal>())
        })
    {
        return None;
    }

    let mut computed = Vec::new();
    let mut arguments = Vec::new();
    let mut precisions = Vec::new();
    for sum in agg.aggr_expr() {
        if !sum.fun().inner().is::<SumDecimal>()
            || sum.is_distinct()
            || sum.ignore_nulls()
            || !sum.order_bys().is_empty()
        {
            return None;
        }
        let args = sum.expressions();
        let [arg] = args.as_slice() else { return None };
        let value = bind(arg, expand, &input)?;
        let dt = value.data_type(&input).ok()?;
        let slot = if let Some(col) = value.downcast_ref::<Column>() {
            col.index()
        } else {
            let i = input.fields().len() + computed.len();
            computed.push((value, format!("rollup_arg_{i}")));
            i
        };
        let state = sum.state_fields().ok()?;
        let [total, empty] = state.as_slice() else {
            return None;
        };
        let (DataType::Decimal128(p, s), DataType::Decimal128(precision, scale)) =
            (&dt, total.data_type())
        else {
            return None;
        };
        if arg.data_type(&expanded).ok()? != dt
            || p > precision
            || s != scale
            || *precision == 0
            || *precision > 38
            || empty.data_type() != &DataType::Boolean
        {
            return None;
        }
        arguments.push(slot);
        precisions.push(*precision);
    }

    let keys = agg.group_expr().expr();
    let mut sources = vec![None; keys.len()];
    let mut id_slot = None;
    let mut ids = HashSet::new();
    let mut levels = Vec::new();
    for branch in branches {
        let mut level = Level {
            keys: Vec::new(),
            constants: Vec::new(),
        };
        let mut id = None;
        for (pos, (expr, _)) in keys.iter().enumerate() {
            let slot = expr.downcast_ref::<Column>()?.index();
            let dt = expanded.fields().get(slot)?.data_type();
            let value = branch.get(slot)?;
            if let Some(col) = value.downcast_ref::<Column>() {
                let source = col.index();
                if input.fields().get(source)?.data_type() != dt
                    || !matches!(
                        dt,
                        DataType::Boolean
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::Date32
                            | DataType::Decimal128(_, _)
                            | DataType::Utf8
                            | DataType::LargeUtf8
                            | DataType::Utf8View
                            | DataType::Binary
                            | DataType::LargeBinary
                            | DataType::BinaryView
                    )
                    || sources[pos].is_some_and(|old| old != source)
                {
                    return None;
                }
                sources[pos] = Some(source);
                level.keys.push(pos);
            } else {
                let literal = value.downcast_ref::<Literal>()?.value();
                if literal.is_null() {
                    level.constants.push((pos, ScalarValue::try_from(dt).ok()?));
                } else {
                    // The ID distinguishes a masked key from a real input null. Its
                    // numeric encoding is opaque, so explicit grouping sets also work.
                    if !matches!(literal, ScalarValue::Int32(_) | ScalarValue::Int64(_))
                        || &literal.data_type() != dt
                        || id.replace(pos).is_some()
                        || !ids.insert(literal.clone())
                    {
                        return None;
                    }
                    level.constants.push((pos, literal.clone()));
                }
            }
        }
        let id = id?;
        if id_slot.replace(id).is_some_and(|old| old != id) {
            return None;
        }
        levels.push(level);
    }
    levels.sort_by_key(|level| std::cmp::Reverse(level.keys.len()));
    if levels.first()?.constants.len() != 1
        || levels.windows(2).any(|pair| {
            let fine = &pair[0].keys;
            let coarse = &pair[1].keys;
            coarse.len() >= fine.len() || coarse.iter().any(|k| fine.binary_search(k).is_err())
        })
    {
        return None;
    }
    let input: Arc<dyn ExecutionPlan> = if computed.is_empty() {
        source
    } else {
        let columns = input.fields().iter().enumerate().map(|(i, f)| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(f.name(), i));
            (column, f.name().clone())
        });
        Arc::new(ProjectionExec::try_new(columns.chain(computed), source).ok()?)
    };
    Some((
        RollupSpec {
            levels,
            sources: sources.into_iter().flatten().collect(),
            arguments,
            precisions,
        },
        input,
    ))
}
