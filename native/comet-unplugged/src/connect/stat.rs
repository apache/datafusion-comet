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

//! `sample`, `unpivot`, `to`, and the `DataFrame.stat` relations.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use datafusion::arrow::compute::cast as cast_array;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{Column, DFSchema, ExprSchema, ScalarValue};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::core::expr_fn::named_struct;
use datafusion::functions_aggregate::expr_fn::{approx_percentile_cont, corr, count, covar_samp};
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use datafusion::logical_expr::{
    cast, col, lit, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder,
};
use datafusion::prelude::DataFrame;

use super::plan::{batches_plan, required, spark_name, struct_schema, Planner};
use super::proto;

fn plan_err<T>(msg: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Plan(msg.into()))
}

fn column(schema: &DFSchema, i: usize) -> Expr {
    let (q, f) = schema.qualified_field(i);
    Expr::Column(Column::new(q.cloned(), f.name()))
}

fn find(schema: &DFSchema, name: &str) -> Result<Expr> {
    schema
        .iter()
        .find(|(_, f)| f.name().eq_ignore_ascii_case(name))
        .map(|(q, f)| Expr::Column(Column::new(q.cloned(), f.name())))
        .ok_or_else(|| {
            DataFusionError::Plan(format!(
                "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column with name `{name}` cannot be \
                 resolved."
            ))
        })
}

impl Planner {
    /// `df.sample(fraction, seed)`: the rows whose `rand(seed)` is in `[lower, upper)`.
    pub(super) async fn sample(&mut self, s: &proto::Sample) -> Result<LogicalPlan> {
        let input = self.relation(required(&s.input, "sample input")?).await?;
        if s.with_replacement == Some(true) {
            return Err(DataFusionError::NotImplemented(
                "Spark Connect: sampling with replacement".into(),
            ));
        }
        let fraction = s.upper_bound - s.lower_bound;
        if !(0.0..=1.0).contains(&s.lower_bound) || !(0.0..=1.0).contains(&s.upper_bound) {
            return plan_err(format!(
                "requirement failed: Sampling fraction ({fraction}) must be on interval [0, 1] \
                 without replacement"
            ));
        }
        let seed = s
            .seed
            .map(lit)
            .unwrap_or_else(|| lit(ScalarValue::Int64(None)));
        // `rand` is a column of a projection: as a filter it has no column, and DataFusion pushes
        // a filter without columns below the plan's leaves, where it runs on no rows.
        let columns: Vec<Expr> = (0..input.schema().fields().len())
            .map(|i| column(input.schema(), i))
            .collect();
        let rand = self.function_call("rand", vec![seed])?.alias("__sample");
        let r = col("__sample");
        LogicalPlanBuilder::from(input)
            .project(columns.iter().cloned().chain([rand]))?
            .filter(
                r.clone()
                    .gt_eq(lit(s.lower_bound))
                    .and(r.lt(lit(s.upper_bound))),
            )?
            .project(columns)?
            .build()
    }

    /// `df.unpivot(ids, values, variable, value)`: a row for each value column of each row.
    pub(super) async fn unpivot(&mut self, u: &proto::Unpivot) -> Result<LogicalPlan> {
        let input = self.relation(required(&u.input, "unpivot input")?).await?;
        let schema = Arc::clone(input.schema());
        let ids = u
            .ids
            .iter()
            .map(|e| self.named_expr(e, &schema))
            .collect::<Result<Vec<_>>>()?;
        let values: Vec<(String, Expr)> = match &u.values {
            Some(v) => v
                .values
                .iter()
                .map(|e| Ok((spark_name(e), self.expr(e, &schema)?)))
                .collect::<Result<_>>()?,
            None => {
                let id_names: Vec<String> =
                    ids.iter().map(|e| e.schema_name().to_string()).collect();
                schema
                    .iter()
                    .enumerate()
                    .filter(|(_, (_, f))| !id_names.iter().any(|n| n == f.name()))
                    .map(|(i, (_, f))| (f.name().clone(), column(&schema, i)))
                    .collect()
            }
        };
        if values.is_empty() {
            return plan_err(
                "[UNPIVOT_REQUIRES_VALUE_COLUMNS] At least one value column needs to be \
                 specified for UNPIVOT, all columns specified as ids.",
            );
        }
        let types = values
            .iter()
            .map(|(_, e)| e.get_type(&schema))
            .collect::<Result<Vec<_>>>()?;
        let compatible =
            types.iter().all(|t| t.is_numeric()) || types.windows(2).all(|w| w[0] == w[1]);
        let value_type = compatible
            .then(|| type_union_resolution(&types))
            .flatten()
            .ok_or_else(|| {
                let listed: Vec<String> = values
                    .iter()
                    .zip(&types)
                    .map(|((n, _), t)| format!("`{n}` {t}"))
                    .collect();
                DataFusionError::Plan(format!(
                    "[UNPIVOT_VALUE_DATA_TYPE_MISMATCH] Unpivot value columns must share a least \
                     common type, some types do not: [{}].",
                    listed.join(", ")
                ))
            })?;
        // One array of (variable, value) structs a row, unnested, gives Spark's order: each row's
        // values in turn.
        let pairs = values
            .into_iter()
            .map(|(name, value)| {
                named_struct(vec![
                    lit("var"),
                    lit(name),
                    lit("val"),
                    cast(value, value_type.clone()),
                ])
            })
            .collect::<Vec<_>>();
        let n = ids.len();
        let mut exprs = ids;
        exprs.push(self.function_call("make_array", pairs)?.alias("__unpivot"));
        let projected = LogicalPlanBuilder::from(input)
            .project(exprs)?
            .unnest_column("__unpivot")?
            .build()?;
        let out = Arc::clone(projected.schema());
        let pair = column(&out, n);
        let mut exprs: Vec<Expr> = (0..n).map(|i| column(&out, i)).collect();
        exprs.push(pair.clone().field("var").alias(&u.variable_column_name));
        exprs.push(pair.field("val").alias(&u.value_column_name));
        LogicalPlanBuilder::from(projected).project(exprs)?.build()
    }

    /// `df.to(schema)`: the columns of `schema`, found by name and cast to its types.
    pub(super) async fn conform_to_schema(&mut self, t: &proto::ToSchema) -> Result<LogicalPlan> {
        let input = self.relation(required(&t.input, "to input")?).await?;
        let target = struct_schema(required(&t.schema, "to schema")?)?;
        let schema = Arc::clone(input.schema());
        let mut exprs = vec![];
        for field in target.fields() {
            let source = find(&schema, field.name())?;
            let from = schema.field_from_column(match &source {
                Expr::Column(c) => c,
                _ => unreachable!(),
            })?;
            exprs.push(upcast(source, from, field, field.name())?.alias(field.name()));
        }
        LogicalPlanBuilder::from(input).project(exprs)?.build()
    }

    /// `df.stat.cov` and `df.stat.corr`: one row of one double.
    pub(super) async fn stat_pair(
        &mut self,
        input: &Option<Box<proto::Relation>>,
        col1: &str,
        col2: &str,
        function: &str,
    ) -> Result<LogicalPlan> {
        let input = self.relation(required(input, "stat input")?).await?;
        let schema = Arc::clone(input.schema());
        let (a, b) = (
            cast(find(&schema, col1)?, DataType::Float64),
            cast(find(&schema, col2)?, DataType::Float64),
        );
        let aggregate = match function {
            "corr" => corr(a, b),
            _ => covar_samp(a, b),
        };
        LogicalPlanBuilder::from(input)
            .aggregate(
                Vec::<Expr>::new(),
                vec![aggregate.alias(format!("{function}({col1}, {col2})"))],
            )?
            .build()
    }

    /// `df.stat.approxQuantile(cols, probabilities, relativeError)`: one row, whose one column
    /// holds an array of the quantiles of each column.
    pub(super) async fn approx_quantile(
        &mut self,
        q: &proto::StatApproxQuantile,
    ) -> Result<LogicalPlan> {
        let input = self
            .relation(required(&q.input, "approxQuantile input")?)
            .await?;
        let schema = Arc::clone(input.schema());
        let mut aggregates = vec![];
        for c in &q.cols {
            let value = cast(find(&schema, c)?, DataType::Float64);
            for p in &q.probabilities {
                aggregates.push(
                    approx_percentile_cont(value.clone().sort(true, false), lit(*p), None)
                        .alias(format!("q{}", aggregates.len())),
                );
            }
        }
        let n = q.probabilities.len();
        let aggregated = LogicalPlanBuilder::from(input)
            .aggregate(Vec::<Expr>::new(), aggregates)?
            .build()?;
        let mut arrays = vec![];
        for c in 0..q.cols.len() {
            let items: Vec<Expr> = (0..n).map(|i| col(format!("q{}", c * n + i))).collect();
            arrays.push(self.function_call("make_array", items)?);
        }
        let all = self.function_call("make_array", arrays)?;
        LogicalPlanBuilder::from(aggregated)
            .project(vec![all.alias("approx_quantile")])?
            .build()
    }

    /// `df.stat.crosstab(col1, col2)`: a row for each value of `col1`, and a column of counts for
    /// each value of `col2`. The columns depend on the data, so the counts are computed here.
    pub(super) async fn crosstab(&mut self, c: &proto::StatCrosstab) -> Result<LogicalPlan> {
        let input = self.relation(required(&c.input, "crosstab input")?).await?;
        let schema = Arc::clone(input.schema());
        let (a, b) = (
            cast(find(&schema, &c.col1)?, DataType::Utf8).alias("a"),
            cast(find(&schema, &c.col2)?, DataType::Utf8).alias("b"),
        );
        let grouped = LogicalPlanBuilder::from(input)
            .aggregate(vec![a, b], vec![count(lit(1)).alias("n")])?
            .build()?;
        let batches = DataFrame::new(self.ctx.state(), grouped).collect().await?;
        let null = "null".to_string();
        let mut table: BTreeMap<String, BTreeMap<String, i64>> = BTreeMap::new();
        let mut columns: Vec<String> = vec![];
        for batch in &batches {
            let strings = |i: usize| -> Result<ArrayRef> {
                Ok(cast_array(batch.column(i), &DataType::Utf8)?)
            };
            let (av, bv) = (strings(0)?, strings(1)?);
            let av = av
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("cast to Utf8");
            let bv = bv
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("cast to Utf8");
            let nv = cast_array(batch.column(2), &DataType::Int64)?;
            let nv = nv
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("cast to Int64");
            for i in 0..batch.num_rows() {
                let key = |v: &StringArray| {
                    if v.is_null(i) {
                        null.clone()
                    } else {
                        v.value(i).to_string()
                    }
                };
                let (ka, kb) = (key(av), key(bv));
                if !columns.contains(&kb) {
                    columns.push(kb.clone());
                }
                *table.entry(ka).or_default().entry(kb).or_default() += nv.value(i);
            }
        }
        columns.sort();
        let mut fields = vec![Field::new(
            format!("{}_{}", c.col1, c.col2),
            DataType::Utf8,
            true,
        )];
        fields.extend(columns.iter().map(|n| Field::new(n, DataType::Int64, true)));
        let out = Arc::new(Schema::new(fields));
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(table.keys()))];
        for name in &columns {
            arrays.push(Arc::new(Int64Array::from_iter_values(
                table
                    .values()
                    .map(|row| row.get(name).copied().unwrap_or(0)),
            )));
        }
        let batch = RecordBatch::try_new(Arc::clone(&out), arrays)?;
        batches_plan(out, &[batch])
    }
}

/// `source`, of the field `from`, as the field `to`, if Spark's `to` can cast it without losing
/// information.
fn upcast(source: Expr, from: &Field, to: &Field, path: &str) -> Result<Expr> {
    if from.is_nullable() && !to.is_nullable() {
        return plan_err(format!(
            "[NULLABLE_COLUMN_OR_FIELD] Column or field `{path}` is nullable while it's required \
             to be non-nullable."
        ));
    }
    match (from.data_type(), to.data_type()) {
        (f, t) if f == t => Ok(source),
        (DataType::Struct(ff), DataType::Struct(tf)) => upcast_struct(source, ff, tf, path),
        (f, t) if can_upcast(f, t) => Ok(cast(source, t.clone())),
        (f, t) => plan_err(format!(
            "[INVALID_COLUMN_OR_FIELD_DATA_TYPE] Column or field `{path}` is of type {f} while \
             it's required to be {t}."
        )),
    }
}

fn upcast_struct(source: Expr, from: &Fields, to: &Fields, path: &str) -> Result<Expr> {
    let mut args = vec![];
    for field in to {
        let Some(f) = from
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(field.name()))
        else {
            return plan_err(format!(
                "[UNRESOLVED_FIELD] A field with name `{}` cannot be resolved in `{path}`.",
                field.name()
            ));
        };
        let value = source.clone().field(f.name());
        args.push(lit(field.name().clone()));
        args.push(upcast(
            value,
            f,
            field,
            &format!("{path}.{}", field.name()),
        )?);
    }
    Ok(named_struct(args))
}

/// Spark's `Cast.canUpCast`, for the types this server has.
fn can_upcast(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    let rank = |t: &DataType| match t {
        Int8 => Some(1),
        Int16 => Some(2),
        Int32 => Some(3),
        Int64 => Some(4),
        Float32 => Some(5),
        Float64 => Some(6),
        _ => None,
    };
    match (from, to) {
        (Null, _) => true,
        (_, Utf8 | LargeUtf8 | Utf8View) => !matches!(from, Binary | List(_) | Struct(_) | Map(..)),
        (Date32, Timestamp(..)) => true,
        (f, t) => matches!((rank(f), rank(t)), (Some(a), Some(b)) if a <= b),
    }
}
