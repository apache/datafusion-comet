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

//! Turns the unresolved plans of Spark Connect into DataFusion logical plans.
//!
//! Spark's analyzer resolves names case-insensitively and disambiguates columns of the same name by
//! the `plan_id` of the DataFrame they came from. This planner does both, but types are coerced by
//! DataFusion, not by Spark's rules.

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::cast as arrow_cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::common::{Column, DFSchema, DFSchemaRef, JoinType, ScalarValue, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionState;
use datafusion::functions::core::expr_fn::{coalesce, get_field};
use datafusion::functions_nested::expr_fn::array_element;
use datafusion::logical_expr::expr::{
    AggregateFunction, AggregateFunctionParams, NullTreatment, ScalarFunction,
};
use datafusion::logical_expr::planner::{PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    binary_expr, cast, lit, try_cast, Aggregate, Case, EmptyRelation, Expr, GroupingSet, Like,
    LogicalPlan, LogicalPlanBuilder, Operator, SortExpr,
};
use datafusion::prelude::{CsvReadOptions, JsonReadOptions, ParquetReadOptions, SessionContext};
use datafusion::sql::sqlparser::ast::BinaryOperator;
use futures::future::BoxFuture;
use futures::FutureExt;

use super::ddl::parse_schema;
use super::proto::expression::{self as pe, ExprType};
use super::proto::relation::RelType;
use super::proto::{self, Expression, Relation};
use super::select::Item;
use super::types::{arrow_type, parse_type_string};
use crate::dialect::plan_sql;

pub struct Planner {
    pub(super) ctx: SessionContext,
    pub(super) state: SessionState,
    /// The schema of each relation the client gave a `plan_id`, to resolve its columns by.
    plans: HashMap<i64, DFSchemaRef>,
    next_alias: usize,
    /// The plans of the enclosing `WithRelations`, by plan id.
    pub(super) references: HashMap<i64, Relation>,
    /// The planned subqueries, by the plan id of their relation.
    pub(super) subqueries: HashMap<i64, LogicalPlan>,
    /// The schemas of the queries around the one being planned, innermost last.
    pub(super) outer: Vec<DFSchemaRef>,
    /// The table names that a leaf's own alias hid, such as `t` of `VALUES ... AS t(a)`, with
    /// that alias, so that `t.a` still resolves.
    hidden_names: HashMap<String, String>,
}

fn not_impl<T>(what: impl Into<String>) -> Result<T> {
    Err(DataFusionError::NotImplemented(format!(
        "Spark Connect: {} is not supported",
        what.into()
    )))
}

fn plan_err<T>(msg: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Plan(msg.into()))
}

pub(super) fn required<'a, T>(v: &'a Option<T>, what: &str) -> Result<&'a T> {
    v.as_ref()
        .ok_or_else(|| DataFusionError::Plan(format!("missing {what}")))
}

impl Planner {
    pub fn new(ctx: &SessionContext) -> Self {
        Self {
            ctx: ctx.clone(),
            state: ctx.state(),
            plans: HashMap::new(),
            next_alias: 0,
            references: HashMap::new(),
            subqueries: HashMap::new(),
            outer: vec![],
            hidden_names: HashMap::new(),
        }
    }

    pub fn relation<'a>(&'a mut self, rel: &'a Relation) -> BoxFuture<'a, Result<LogicalPlan>> {
        async move {
            let plan = self.relation_inner(rel).await?;
            if let Some(id) = rel.common.as_ref().and_then(|c| c.plan_id) {
                self.plans.insert(id, Arc::clone(plan.schema()));
            }
            Ok(plan)
        }
        .boxed()
    }

    /// Leaves get a qualifier of their own, so the columns of two leaves never clash in a join.
    fn leaf(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        self.next_alias += 1;
        let alias = format!("__r{}", self.next_alias);
        let hidden = {
            let mut qualifiers = plan
                .schema()
                .iter()
                .filter_map(|(q, _)| q.map(|q| q.table().to_string()));
            qualifiers
                .next()
                .filter(|first| !first.starts_with("__r") && qualifiers.all(|q| q == *first))
        };
        if let Some(name) = hidden {
            self.hidden_names
                .insert(name.to_ascii_lowercase(), alias.clone());
        }
        LogicalPlanBuilder::from(plan).alias(alias)?.build()
    }

    async fn relation_inner(&mut self, rel: &Relation) -> Result<LogicalPlan> {
        let Some(rel_type) = &rel.rel_type else {
            return plan_err("relation without a type");
        };
        match rel_type {
            #[allow(deprecated)]
            RelType::Sql(sql) => {
                if !sql.named_arguments.is_empty()
                    || !sql.pos_arguments.is_empty()
                    || !sql.args.is_empty()
                    || !sql.pos_args.is_empty()
                {
                    return not_impl("SQL parameters");
                }
                let plan = plan_sql(&self.state, &sql.query).await?;
                self.leaf(plan)
            }
            RelType::Read(read) => {
                if read.is_streaming {
                    return not_impl("streaming reads");
                }
                let plan = match &read.read_type {
                    Some(proto::read::ReadType::NamedTable(t)) => self
                        .ctx
                        .table(t.unparsed_identifier.as_str())
                        .await?
                        .into_unoptimized_plan(),
                    Some(proto::read::ReadType::DataSource(ds)) => self.data_source(ds).await?,
                    None => return plan_err("read without a source"),
                };
                self.leaf(plan)
            }
            RelType::LocalRelation(local) => {
                let plan = self.local_relation(local)?;
                self.leaf(plan)
            }
            RelType::Range(range) => {
                let plan = self
                    .state
                    .create_logical_plan(&range_sql(
                        range.start.unwrap_or(0),
                        range.end,
                        range.step,
                    ))
                    .await?;
                self.leaf(plan)
            }
            RelType::Project(p) => {
                let input = match &p.input {
                    Some(input) => self.relation(input).await?,
                    // `spark.range(1).select(...)` has an input, `select 1` does not.
                    None => LogicalPlanBuilder::empty(true).build()?,
                };
                let schema = Arc::clone(input.schema());
                self.prepare_subqueries(&p.expressions, &schema).await?;
                let mut items = vec![];
                for e in &p.expressions {
                    items.extend(self.select_items(e, &schema)?);
                }
                self.select(input, items)
            }
            RelType::Filter(f) => {
                let input = self.relation(required(&f.input, "filter input")?).await?;
                let condition = required(&f.condition, "filter condition")?;
                self.prepare_subqueries([condition], input.schema()).await?;
                let cond = self.expr(condition, input.schema())?;
                LogicalPlanBuilder::from(input).filter(cond)?.build()
            }
            RelType::Limit(l) => {
                let input = self.relation(required(&l.input, "limit input")?).await?;
                LogicalPlanBuilder::from(input)
                    .limit(0, Some(l.limit as usize))?
                    .build()
            }
            RelType::Offset(o) => {
                let input = self.relation(required(&o.input, "offset input")?).await?;
                LogicalPlanBuilder::from(input)
                    .limit(o.offset as usize, None)?
                    .build()
            }
            RelType::Sort(s) => {
                let input = self.relation(required(&s.input, "sort input")?).await?;
                let keys = s.order.iter().filter_map(|o| o.child.as_deref());
                self.prepare_subqueries(keys, input.schema()).await?;
                let order = s
                    .order
                    .iter()
                    .map(|o| self.sort_order(o, input.schema()))
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlanBuilder::from(input).sort(order)?.build()
            }
            RelType::Aggregate(a) => self.aggregate(a).await,
            RelType::Join(j) => self.join(j).await,
            RelType::SetOp(s) => {
                let left = self
                    .relation(required(&s.left_input, "left input")?)
                    .await?;
                let right = self
                    .relation(required(&s.right_input, "right input")?)
                    .await?;
                let is_all = s.is_all.unwrap_or(false);
                use proto::set_operation::SetOpType;
                match SetOpType::try_from(s.set_op_type).unwrap_or(SetOpType::Unspecified) {
                    SetOpType::Union => {
                        let b = LogicalPlanBuilder::from(left);
                        match (s.by_name.unwrap_or(false), is_all) {
                            (true, true) => b.union_by_name(right)?.build(),
                            (true, false) => b.union_by_name_distinct(right)?.build(),
                            (false, true) => b.union(right)?.build(),
                            (false, false) => b.union_distinct(right)?.build(),
                        }
                    }
                    SetOpType::Intersect => LogicalPlanBuilder::intersect(left, right, is_all),
                    SetOpType::Except => LogicalPlanBuilder::except(left, right, is_all),
                    SetOpType::Unspecified => plan_err("set operation without a type"),
                }
            }
            RelType::SubqueryAlias(a) => {
                let input = self.relation(required(&a.input, "alias input")?).await?;
                LogicalPlanBuilder::from(input)
                    .alias(a.alias.as_str())?
                    .build()
            }
            RelType::ToDf(t) => {
                let input = self.relation(required(&t.input, "toDF input")?).await?;
                if t.column_names.len() != input.schema().fields().len() {
                    return plan_err(format!(
                        "toDF expects {} column names, got {}",
                        input.schema().fields().len(),
                        t.column_names.len()
                    ));
                }
                let exprs: Vec<Expr> = input
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(&t.column_names)
                    .map(|(c, n)| Expr::Column(c).alias(n))
                    .collect();
                LogicalPlanBuilder::from(input).project(exprs)?.build()
            }
            RelType::WithColumns(w) => {
                let input = self
                    .relation(required(&w.input, "withColumns input")?)
                    .await?;
                let schema = Arc::clone(input.schema());
                let exprs = w.aliases.iter().filter_map(|a| a.expr.as_deref());
                self.prepare_subqueries(exprs, &schema).await?;
                let mut exprs: Vec<(String, Expr)> = schema
                    .columns()
                    .into_iter()
                    .map(|c| (c.name.clone(), Expr::Column(c)))
                    .collect();
                for alias in &w.aliases {
                    let [name] = alias.name.as_slice() else {
                        return not_impl("multi-part aliases");
                    };
                    let e = self
                        .expr(required(&alias.expr, "withColumn expression")?, &schema)?
                        .alias(name);
                    match exprs.iter_mut().find(|(n, _)| n.eq_ignore_ascii_case(name)) {
                        Some(slot) => slot.1 = e,
                        None => exprs.push((name.clone(), e)),
                    }
                }
                let items = exprs.into_iter().map(|(_, e)| Item::Expr(e)).collect();
                self.select(input, items)
            }
            RelType::WithColumnsRenamed(w) => {
                let input = self.relation(required(&w.input, "rename input")?).await?;
                let mut renames: Vec<(String, String)> = w
                    .renames
                    .iter()
                    .map(|r| (r.col_name.clone(), r.new_col_name.clone()))
                    .collect();
                #[allow(deprecated)]
                renames.extend(w.rename_columns_map.clone());
                let exprs: Vec<Expr> = input
                    .schema()
                    .columns()
                    .into_iter()
                    .map(|c| {
                        match renames
                            .iter()
                            .find(|(from, _)| from.eq_ignore_ascii_case(&c.name))
                        {
                            Some((_, to)) => Expr::Column(c).alias(to),
                            None => Expr::Column(c),
                        }
                    })
                    .collect();
                LogicalPlanBuilder::from(input).project(exprs)?.build()
            }
            RelType::Drop(d) => {
                let input = self.relation(required(&d.input, "drop input")?).await?;
                let schema = Arc::clone(input.schema());
                self.prepare_subqueries(&d.columns, &schema).await?;
                let mut dropped: Vec<Column> = vec![];
                for e in &d.columns {
                    if let Expr::Column(c) = self.expr(e, &schema)? {
                        dropped.push(c);
                    }
                }
                let exprs: Vec<Expr> = schema
                    .columns()
                    .into_iter()
                    .filter(|c| {
                        !dropped.contains(c)
                            && !d
                                .column_names
                                .iter()
                                .any(|n| n.eq_ignore_ascii_case(&c.name))
                    })
                    .map(Expr::Column)
                    .collect();
                LogicalPlanBuilder::from(input).project(exprs)?.build()
            }
            RelType::Deduplicate(d) => {
                let input = self
                    .relation(required(&d.input, "dropDuplicates input")?)
                    .await?;
                if d.all_columns_as_keys.unwrap_or(false) || d.column_names.is_empty() {
                    return LogicalPlanBuilder::from(input).distinct()?.build();
                }
                let schema = Arc::clone(input.schema());
                let on = d
                    .column_names
                    .iter()
                    .map(|n| self.column(n, None, &schema).map(Expr::Column))
                    .collect::<Result<Vec<_>>>()?;
                let select: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
                LogicalPlanBuilder::from(input)
                    .distinct_on(on, select, None)?
                    .build()
            }
            RelType::UnresolvedTableValuedFunction(f) => {
                let plan = self.table_function(f).await?;
                self.leaf(plan)
            }
            RelType::Catalog(c) => {
                let plan = self.catalog(c).await?;
                self.leaf(plan)
            }
            RelType::WithRelations(w) => {
                for r in &w.references {
                    if let Some(id) = r.common.as_ref().and_then(|c| c.plan_id) {
                        self.references.insert(id, r.clone());
                    }
                }
                self.relation(required(&w.root, "WithRelations root")?)
                    .await
            }
            RelType::LateralJoin(j) => self.lateral_join(j).await,
            RelType::Hint(h) => self.relation(required(&h.input, "hint input")?).await,
            RelType::Repartition(r) => {
                self.relation(required(&r.input, "repartition input")?)
                    .await
            }
            RelType::RepartitionByExpression(r) => {
                self.relation(required(&r.input, "repartition input")?)
                    .await
            }
            RelType::Sample(s) => self.sample(s).await,
            RelType::Unpivot(u) => self.unpivot(u).await,
            RelType::ToSchema(t) => self.conform_to_schema(t).await,
            RelType::Cov(c) => {
                self.stat_pair(&c.input, &c.col1, &c.col2, "covar_samp")
                    .await
            }
            RelType::Corr(c) => {
                if c.method.as_deref().is_some_and(|m| m != "pearson") {
                    return not_impl("correlation methods other than pearson");
                }
                self.stat_pair(&c.input, &c.col1, &c.col2, "corr").await
            }
            RelType::ApproxQuantile(q) => self.approx_quantile(q).await,
            RelType::Crosstab(c) => self.crosstab(c).await,
            other => not_impl(format!("relation {}", rel_type_name(other))),
        }
    }

    async fn data_source(&self, ds: &proto::read::DataSource) -> Result<LogicalPlan> {
        let schema = match ds.schema.as_deref().filter(|s| !s.is_empty()) {
            Some(s) => Some(struct_schema(&super::ddl::parse_schema(s)?)?),
            None => None,
        };
        let option = |key: &str| {
            ds.options
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .map(|(_, v)| v.as_str())
        };
        let paths = ds.paths.clone();
        let partitions = match paths.as_slice() {
            [path] => partition_columns(path),
            _ => vec![],
        };
        let format = match ds.format.as_deref() {
            Some(f) => f.to_string(),
            None => super::config::SparkSettings::get(&self.state, "spark.sql.sources.default")
                .unwrap_or_else(|| "parquet".into()),
        };
        // Spark also takes a source's class or package name, such as `org.apache.spark.sql.json`.
        let format = format
            .rsplit('.')
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let df = match format.as_str() {
            "parquet" => {
                let mut opts = ParquetReadOptions::default().table_partition_cols(partitions);
                opts.schema = schema.as_ref();
                self.ctx.read_parquet(paths, opts).await?
            }
            "csv" => {
                let delimiter = option("sep").or(option("delimiter")).unwrap_or(",");
                let opts = CsvReadOptions::new()
                    .has_header(option("header") == Some("true"))
                    .delimiter(*delimiter.as_bytes().first().unwrap_or(&b','))
                    .file_extension("")
                    .table_partition_cols(partitions);
                let opts = match &schema {
                    Some(s) => opts.schema(s),
                    None => opts,
                };
                self.ctx.read_csv(paths, opts).await?
            }
            "json" => {
                let opts = JsonReadOptions {
                    file_extension: "",
                    table_partition_cols: partitions,
                    schema: schema.as_ref(),
                    ..Default::default()
                };
                self.ctx.read_json(paths, opts).await?
            }
            other => return not_impl(format!("format {other:?}")),
        };
        Ok(df.into_unoptimized_plan())
    }

    /// The relation's schema, given as DDL or JSON, names the columns and sets their types: the
    /// client sends the data with Arrow types of its own choosing.
    fn local_relation(&self, local: &proto::LocalRelation) -> Result<LogicalPlan> {
        let schema = match local.schema.as_deref().filter(|s| !s.is_empty()) {
            Some(s) => Some(Arc::new(struct_schema(&parse_schema(s)?)?)),
            None => None,
        };
        let (data_schema, batches) = match &local.data {
            Some(data) => {
                let reader = StreamReader::try_new(Cursor::new(data.as_slice()), None)?;
                let data_schema = reader.schema();
                let batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
                (data_schema, batches)
            }
            None => match &schema {
                Some(s) => (Arc::clone(s), vec![]),
                None => return plan_err("a local relation without data or schema"),
            },
        };
        let target = match schema {
            Some(s) if s.fields().len() == data_schema.fields().len() => s,
            _ => data_schema,
        };
        let batches = batches
            .iter()
            .map(|b| {
                let columns = b
                    .columns()
                    .iter()
                    .zip(target.fields())
                    .map(|(c, f)| Ok(arrow_cast(c, f.data_type())?))
                    .collect::<Result<Vec<_>>>()?;
                Ok(RecordBatch::try_new(Arc::clone(&target), columns)?)
            })
            .collect::<Result<Vec<_>>>()?;
        batches_plan(target, &batches)
    }

    async fn aggregate(&mut self, a: &proto::Aggregate) -> Result<LogicalPlan> {
        use proto::aggregate::GroupType;
        let input = self
            .relation(required(&a.input, "aggregate input")?)
            .await?;
        let schema = Arc::clone(input.schema());
        let exprs = a
            .grouping_expressions
            .iter()
            .chain(&a.aggregate_expressions);
        self.prepare_subqueries(exprs, &schema).await?;
        let groups = a
            .grouping_expressions
            .iter()
            .map(|e| self.named_expr(e, &schema))
            .collect::<Result<Vec<_>>>()?;
        let groups = match GroupType::try_from(a.group_type).unwrap_or(GroupType::Unspecified) {
            GroupType::Groupby | GroupType::Unspecified => groups,
            GroupType::Rollup => vec![Expr::GroupingSet(GroupingSet::Rollup(groups))],
            GroupType::Cube => vec![Expr::GroupingSet(GroupingSet::Cube(groups))],
            GroupType::Pivot => return not_impl("pivot"),
            GroupType::GroupingSets => return not_impl("grouping sets"),
        };
        let aggs = a
            .aggregate_expressions
            .iter()
            .map(|e| self.named_expr(e, &schema))
            .collect::<Result<Vec<_>>>()?;
        let plan = LogicalPlanBuilder::from(input)
            .aggregate(groups, aggs)?
            .build()?;
        // Grouping sets add an internal grouping id that Spark does not output.
        if !plan
            .schema()
            .has_column_with_unqualified_name(Aggregate::INTERNAL_GROUPING_ID)
        {
            return Ok(plan);
        }
        let exprs: Vec<Expr> = plan
            .schema()
            .columns()
            .into_iter()
            .filter(|c| c.name != Aggregate::INTERNAL_GROUPING_ID)
            .map(Expr::Column)
            .collect();
        LogicalPlanBuilder::from(plan).project(exprs)?.build()
    }

    async fn join(&mut self, j: &proto::Join) -> Result<LogicalPlan> {
        use proto::join::JoinType as J;
        let left = self.relation(required(&j.left, "join left")?).await?;
        let right = self.relation(required(&j.right, "join right")?).await?;
        let jt = J::try_from(j.join_type).unwrap_or(J::Unspecified);
        let join_type = match jt {
            J::Inner | J::Unspecified | J::Cross => JoinType::Inner,
            J::FullOuter => JoinType::Full,
            J::LeftOuter => JoinType::Left,
            J::RightOuter => JoinType::Right,
            J::LeftAnti => JoinType::LeftAnti,
            J::LeftSemi => JoinType::LeftSemi,
        };
        if !j.using_columns.is_empty() {
            return self.join_using(left, right, join_type, &j.using_columns);
        }
        let Some(cond) = &j.join_condition else {
            return LogicalPlanBuilder::from(left).cross_join(right)?.build();
        };
        let schema = Arc::new(left.schema().join(right.schema())?);
        self.prepare_subqueries([cond], &schema).await?;
        let cond = self.expr(cond, &schema)?;
        LogicalPlanBuilder::from(left)
            .join_on(right, join_type, vec![cond])?
            .build()
    }

    /// Spark puts the `USING` columns first, once, then the other columns of each side.
    fn join_using(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        names: &[String],
    ) -> Result<LogicalPlan> {
        let (ls, rs) = (Arc::clone(left.schema()), Arc::clone(right.schema()));
        let lkeys = names
            .iter()
            .map(|n| self.column(n, None, &ls))
            .collect::<Result<Vec<_>>>()?;
        let rkeys = names
            .iter()
            .map(|n| self.column(n, None, &rs))
            .collect::<Result<Vec<_>>>()?;
        let plan = LogicalPlanBuilder::from(left)
            .join(right, join_type, (lkeys.clone(), rkeys.clone()), None)?
            .build()?;
        let mut exprs: Vec<Expr> = lkeys
            .iter()
            .zip(&rkeys)
            .zip(names)
            .map(|((l, r), n)| match join_type {
                JoinType::Right => Expr::Column(r.clone()).alias(n),
                JoinType::Full => {
                    coalesce(vec![Expr::Column(l.clone()), Expr::Column(r.clone())]).alias(n)
                }
                _ => Expr::Column(l.clone()).alias(n),
            })
            .collect();
        exprs.extend(
            ls.columns()
                .into_iter()
                .filter(|c| !lkeys.contains(c))
                .map(Expr::Column),
        );
        if !matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            exprs.extend(
                rs.columns()
                    .into_iter()
                    .filter(|c| !rkeys.contains(c))
                    .map(Expr::Column),
            );
        }
        LogicalPlanBuilder::from(plan).project(exprs)?.build()
    }

    /// Finds the qualifier `name` names in `schema`, ignoring case.
    pub(super) fn qualifier(&self, name: &str, schema: &DFSchema) -> Result<TableReference> {
        schema
            .iter()
            .filter_map(|(q, _)| q)
            .find(|q| q.table().eq_ignore_ascii_case(name) || q.to_string() == name)
            .cloned()
            .ok_or_else(|| DataFusionError::Plan(format!("cannot resolve {name}.*")))
    }

    /// An expression named the way Spark names its output column.
    pub(super) fn named_expr(&self, e: &Expression, schema: &DFSchema) -> Result<Expr> {
        let expr = self.expr(e, schema)?;
        Ok(match expr {
            Expr::Column(_) | Expr::Alias(_) => expr,
            _ => expr.alias(spark_name(e)),
        })
    }

    pub(super) fn sort_order(&self, o: &pe::SortOrder, schema: &DFSchema) -> Result<SortExpr> {
        use pe::sort_order::{NullOrdering, SortDirection};
        let e = self.expr(required(&o.child, "sort expression")?, schema)?;
        let asc = SortDirection::try_from(o.direction) != Ok(SortDirection::Descending);
        let nulls_first = match NullOrdering::try_from(o.null_ordering) {
            Ok(NullOrdering::SortNullsFirst) => true,
            Ok(NullOrdering::SortNullsLast) => false,
            _ => asc,
        };
        Ok(e.sort(asc, nulls_first))
    }

    pub fn expr(&self, e: &Expression, schema: &DFSchema) -> Result<Expr> {
        let Some(expr_type) = &e.expr_type else {
            return plan_err("expression without a type");
        };
        match expr_type {
            ExprType::Literal(l) => Ok(lit(literal(l)?)),
            ExprType::UnresolvedAttribute(a) => {
                self.attribute(&a.unparsed_identifier, a.plan_id, schema)
            }
            ExprType::UnresolvedFunction(f) => {
                self.function(&f.function_name, &f.arguments, f.is_distinct, schema)
            }
            ExprType::CallFunction(f) => {
                self.function(&f.function_name, &f.arguments, false, schema)
            }
            ExprType::ExpressionString(s) => self.state.create_logical_expr(&s.expression, schema),
            ExprType::Alias(a) => {
                let [name] = a.name.as_slice() else {
                    return not_impl("multi-part aliases");
                };
                Ok(self
                    .expr(required(&a.expr, "aliased expression")?, schema)?
                    .alias(name))
            }
            ExprType::Cast(c) => {
                use pe::cast::{CastToType, EvalMode};
                let e = self.expr(required(&c.expr, "cast expression")?, schema)?;
                let to = match &c.cast_to_type {
                    Some(CastToType::Type(t)) => arrow_type(t)?,
                    Some(CastToType::TypeStr(s)) => parse_type_string(s)?,
                    None => return plan_err("cast without a type"),
                };
                Ok(if EvalMode::try_from(c.eval_mode) == Ok(EvalMode::Try) {
                    try_cast(e, to)
                } else {
                    cast(e, to)
                })
            }
            ExprType::UnresolvedExtractValue(x) => {
                let child = self.expr(required(&x.child, "extract child")?, schema)?;
                let Some(ExprType::Literal(key)) =
                    &required(&x.extraction, "extraction")?.expr_type
                else {
                    return not_impl("a non-literal extraction");
                };
                match literal(key)? {
                    ScalarValue::Utf8(Some(field)) => Ok(get_field(child, field)),
                    ScalarValue::Int32(Some(i)) => Ok(array_element(child, lit(i as i64 + 1))),
                    other => not_impl(format!("extracting {other}")),
                }
            }
            ExprType::UnresolvedStar(_) => not_impl("* outside a select or count"),
            ExprType::Window(w) => self.window(w, schema),
            ExprType::SubqueryExpression(s) => self.subquery(s, schema),
            other => not_impl(format!("expression {}", expr_type_name(other))),
        }
    }

    fn attribute(&self, name: &str, plan_id: Option<i64>, schema: &DFSchema) -> Result<Expr> {
        let parts = parse_identifier(name);
        if let Some(c) = plan_id
            .and_then(|id| self.plans.get(&id))
            .and_then(|s| find_column(s, &parts).ok())
            .filter(|c| schema.has_column(c))
        {
            return Ok(Expr::Column(c));
        }
        let found = find_column(schema, &parts).or_else(|e| {
            self.unhidden(&parts)
                .and_then(|p| find_column(schema, &p).ok())
                .ok_or(e)
        });
        match found {
            Ok(c) => Ok(Expr::Column(c)),
            // `s.x` where `s` is a struct column.
            Err(e) if parts.len() > 1 => match find_column(schema, &parts[..1]) {
                Ok(c) => Ok(parts[1..]
                    .iter()
                    .fold(Expr::Column(c), |acc, f| get_field(acc, f.as_str()))),
                Err(_) => self.outer_reference(&parts).ok_or(e),
            },
            Err(e) => self.outer_reference(&parts).ok_or(e),
        }
    }

    /// `parts` with a table name that a leaf's alias hid replaced by that alias.
    fn unhidden(&self, parts: &[String]) -> Option<Vec<String>> {
        let [table, rest @ ..] = parts else {
            return None;
        };
        if rest.is_empty() {
            return None;
        }
        let alias = self.hidden_names.get(&table.to_ascii_lowercase())?;
        Some([vec![alias.clone()], rest.to_vec()].concat())
    }

    /// The column `parts` names in the innermost query around this one that has it.
    fn outer_reference(&self, parts: &[String]) -> Option<Expr> {
        let unhidden = self.unhidden(parts);
        self.outer.iter().rev().find_map(|schema| {
            let c = find_column(schema, parts)
                .ok()
                .or_else(|| find_column(schema, unhidden.as_deref()?).ok())?;
            let (_, field) = schema.qualified_field_from_column(&c).ok()?;
            Some(Expr::OuterReferenceColumn(Arc::clone(field), c))
        })
    }

    fn column(&self, name: &str, plan_id: Option<i64>, schema: &DFSchema) -> Result<Column> {
        match self.attribute(name, plan_id, schema)? {
            Expr::Column(c) => Ok(c),
            _ => plan_err(format!("{name} is not a column")),
        }
    }

    fn function(
        &self,
        name: &str,
        args: &[Expression],
        distinct: bool,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let lower = name.to_ascii_lowercase();
        let is_star = |e: &Expression| matches!(e.expr_type, Some(ExprType::UnresolvedStar(_)));
        if lower == "count" && args.len() == 1 && is_star(&args[0]) {
            let count = self
                .state
                .aggregate_functions()
                .get("count")
                .cloned()
                .ok_or_else(|| DataFusionError::Plan("no count function".into()))?;
            return Ok(Expr::AggregateFunction(AggregateFunction::new_udf(
                count,
                vec![lit(1i32)],
                false,
                None,
                vec![],
                None,
            )));
        }
        if (lower == "map" || lower == "create_map") && args.len().is_multiple_of(2) {
            // Spark's `map(k1, v1, k2, v2)`; DataFusion's `map` takes an array of keys and one
            // of values.
            let mut keys = vec![];
            let mut values = vec![];
            for (i, a) in args.iter().enumerate() {
                let e = self.expr(a, schema)?;
                if i % 2 == 0 {
                    keys.push(e);
                } else {
                    values.push(e);
                }
            }
            let f = |name: &str| {
                self.state
                    .scalar_functions()
                    .get(name)
                    .cloned()
                    .ok_or_else(|| DataFusionError::Plan(format!("no {name} function")))
            };
            // An empty map is a `map<string,string>`.
            let array = |items: Vec<Expr>| -> Result<Expr> {
                Ok(if items.is_empty() {
                    lit(ScalarValue::List(ScalarValue::new_list(
                        &[],
                        &DataType::Utf8,
                        true,
                    )))
                } else {
                    Expr::ScalarFunction(ScalarFunction::new_udf(f("make_array")?, items))
                })
            };
            let (keys, values) = (array(keys)?, array(values)?);
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                f("map")?,
                vec![keys, values],
            )));
        }
        if lower == "struct" {
            // Spark names a field after its alias or column, else `col{n}`.
            let mut named = vec![];
            for (i, a) in args.iter().enumerate() {
                let field = match &a.expr_type {
                    Some(ExprType::Alias(_)) | Some(ExprType::UnresolvedAttribute(_)) => {
                        spark_name(a)
                    }
                    _ => format!("col{}", i + 1),
                };
                named.push(lit(field));
                named.push(self.expr(a, schema)?);
            }
            let f = self
                .state
                .scalar_functions()
                .get("named_struct")
                .cloned()
                .ok_or_else(|| DataFusionError::Plan("no named_struct function".into()))?;
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(f, named)));
        }
        let message = (lower == "assert_true" && args.len() == 1)
            .then(|| lit(format!("'{}' is not true!", spark_name(&args[0]))));
        let mut args = args
            .iter()
            .map(|a| self.expr(a, schema))
            .collect::<Result<Vec<_>>>()?;
        args.extend(message);

        if let Some((op, sql_op)) = binary_operator(&lower) {
            let [l, r] = <[Expr; 2]>::try_from(args)
                .map_err(|_| DataFusionError::Plan(format!("{name} takes two arguments")))?;
            return self.binary(op, sql_op, l, r, schema);
        }
        let mut args = args;
        let one = |args: &mut Vec<Expr>| -> Result<Expr> {
            if args.len() != 1 {
                return plan_err(format!("{name} takes one argument"));
            }
            Ok(args.remove(0))
        };
        match lower.as_str() {
            "and" | "or" => {
                let [l, r] = <[Expr; 2]>::try_from(args)
                    .map_err(|_| DataFusionError::Plan(format!("{name} takes two arguments")))?;
                let op = if lower == "and" {
                    Operator::And
                } else {
                    Operator::Or
                };
                return Ok(binary_expr(l, op, r));
            }
            "not" | "!" => return Ok(Expr::Not(Box::new(one(&mut args)?))),
            "~" => return self.function_call("bitwise_not", args),
            "current_user" | "user" | "session_user" => {
                let user = std::env::var("USER").unwrap_or_else(|_| "spark".into());
                return Ok(lit(user));
            }
            "assert_true" | "raise_error" => {
                let message = args.pop().map(|m| cast(m, DataType::Utf8));
                args.extend(message);
                return self.function_call(&lower, args);
            }
            "approx_count_distinct" => {
                args.truncate(1);
                return self.aggregate_call("approx_distinct", args, distinct, None);
            }
            "startswith" => return self.function_call("starts_with", args),
            "endswith" => return self.function_call("ends_with", args),
            "listagg" | "string_agg" => {
                if args.len() == 1 {
                    args.push(lit(""));
                }
                return self.aggregate_call("string_agg", args, distinct, None);
            }
            "first" | "last" | "first_value" | "last_value" => {
                let ignore_nulls = match args.get(1) {
                    Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => *b,
                    Some(_) => return plan_err(format!("{name} takes a constant ignoreNulls")),
                    None => false,
                };
                args.truncate(1);
                let f = if lower.starts_with("first") {
                    "first_value"
                } else {
                    "last_value"
                };
                let nulls = ignore_nulls.then_some(NullTreatment::IgnoreNulls);
                return self.aggregate_call(f, args, distinct, nulls);
            }
            "negative" => return Ok(Expr::Negative(Box::new(one(&mut args)?))),
            "-" if args.len() == 1 => return Ok(Expr::Negative(Box::new(one(&mut args)?))),
            "isnull" => return Ok(one(&mut args)?.is_null()),
            "isnotnull" => return Ok(one(&mut args)?.is_not_null()),
            "in" => {
                if args.is_empty() {
                    return plan_err("in takes at least one argument");
                }
                let value = args.remove(0);
                return Ok(value.in_list(args, false));
            }
            "when" => {
                let otherwise = (args.len() % 2 == 1).then(|| Box::new(args.pop().unwrap()));
                let mut pairs = vec![];
                let mut it = args.into_iter();
                while let (Some(c), Some(v)) = (it.next(), it.next()) {
                    pairs.push((Box::new(c), Box::new(v)));
                }
                return Ok(Expr::Case(Case::new(None, pairs, otherwise)));
            }
            "like" | "ilike" if args.len() == 2 => {
                let pattern = args.pop().unwrap();
                let value = args.pop().unwrap();
                return Ok(Expr::Like(Like::new(
                    false,
                    Box::new(value),
                    Box::new(pattern),
                    None,
                    lower == "ilike",
                )));
            }
            _ => {}
        }

        if let Some(f) = self.state.aggregate_functions().get(&lower) {
            return Ok(Expr::AggregateFunction(AggregateFunction {
                func: Arc::clone(f),
                params: AggregateFunctionParams {
                    args,
                    distinct,
                    filter: None,
                    order_by: vec![],
                    null_treatment: None,
                },
            }));
        }
        if let Some(f) = self.state.scalar_functions().get(&lower) {
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::clone(f),
                args,
            )));
        }
        not_impl(format!("function {name}"))
    }

    pub(super) fn function_call(&self, name: &str, args: Vec<Expr>) -> Result<Expr> {
        let f = self
            .state
            .scalar_functions()
            .get(name)
            .cloned()
            .ok_or_else(|| DataFusionError::Plan(format!("no {name} function")))?;
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(f, args)))
    }

    fn aggregate_call(
        &self,
        name: &str,
        args: Vec<Expr>,
        distinct: bool,
        null_treatment: Option<NullTreatment>,
    ) -> Result<Expr> {
        let func = self
            .state
            .aggregate_functions()
            .get(name)
            .cloned()
            .ok_or_else(|| DataFusionError::Plan(format!("no {name} function")))?;
        Ok(Expr::AggregateFunction(AggregateFunction {
            func,
            params: AggregateFunctionParams {
                args,
                distinct,
                filter: None,
                order_by: vec![],
                null_treatment,
            },
        }))
    }

    /// Plans a binary operator the way the session plans it in SQL, so that `/` is Spark's
    /// division in both.
    fn binary(
        &self,
        op: Operator,
        sql_op: BinaryOperator,
        left: Expr,
        right: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let mut raw = RawBinaryExpr {
            op: sql_op,
            left,
            right,
        };
        for planner in self.state.expr_planners() {
            match planner.plan_binary_op(raw, schema)? {
                PlannerResult::Planned(e) => return Ok(e),
                PlannerResult::Original(r) => raw = r,
            }
        }
        Ok(binary_expr(raw.left, op, raw.right))
    }
}

/// The rows of `batches` as `VALUES`, which Ballista can send to its scheduler, where it cannot
/// send an in-memory table.
pub(super) fn batches_plan(schema: SchemaRef, batches: &[RecordBatch]) -> Result<LogicalPlan> {
    let df_schema = Arc::new(DFSchema::try_from(Arc::clone(&schema))?);
    let mut rows: Vec<Vec<Expr>> = vec![];
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|c| Ok(lit(ScalarValue::try_from_array(c, row)?)))
                    .collect::<Result<_>>()?,
            );
        }
    }
    if rows.is_empty() || schema.fields().is_empty() {
        return Ok(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: df_schema,
        }));
    }
    let values = LogicalPlanBuilder::values_with_schema(rows, &df_schema)?.build()?;
    // `VALUES` takes only the types from the schema, and names its columns `column1`, `column2`.
    let names: Vec<Expr> = values
        .schema()
        .columns()
        .into_iter()
        .zip(schema.fields())
        .map(|(c, f)| Expr::Column(c).alias(f.name()))
        .collect();
    LogicalPlanBuilder::from(values).project(names)?.build()
}

/// The schema of rows of Spark type `t`: its fields for a struct, else one column named `value`.
pub(super) fn struct_schema(t: &proto::DataType) -> Result<Schema> {
    use proto::data_type::Kind;
    match &t.kind {
        Some(Kind::Struct(s)) => Ok(Schema::new(
            s.fields
                .iter()
                .map(|f| {
                    Ok(Field::new(
                        &f.name,
                        arrow_type(f.data_type.as_ref().unwrap_or(&proto::DataType::default()))?,
                        f.nullable,
                    ))
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        _ => Ok(Schema::new(vec![Field::new("value", arrow_type(t)?, true)])),
    }
}

/// `spark.range` as SQL. `range` the table function cannot be sent to a Ballista scheduler, and
/// `unnest(range(...))` builds the whole list, so a large range is the cross join of two lists of
/// about the square root of its length.
fn range_sql(start: i64, end: i64, step: i64) -> String {
    let step = if step == 0 { 1 } else { step };
    let count =
        ((end as i128 - start as i128) + step as i128 - step.signum() as i128) / step as i128;
    let count = count.max(0) as i64;
    if count <= 1_000_000 {
        return format!("SELECT CAST(unnest(range({start}, {end}, {step})) AS BIGINT) AS id");
    }
    let inner = (count as f64).sqrt().ceil() as i64;
    let outer = (count + inner - 1) / inner;
    format!(
        "SELECT CAST({start} + (a * {inner} + b) * {step} AS BIGINT) AS id \
         FROM (SELECT unnest(range(0, {outer})) AS a) AS o \
         CROSS JOIN (SELECT unnest(range(0, {inner})) AS b) AS i \
         WHERE a * {inner} + b < {count}"
    )
}

fn binary_operator(name: &str) -> Option<(Operator, BinaryOperator)> {
    Some(match name {
        "==" | "=" => (Operator::Eq, BinaryOperator::Eq),
        "!=" | "<>" => (Operator::NotEq, BinaryOperator::NotEq),
        "<" => (Operator::Lt, BinaryOperator::Lt),
        "<=" => (Operator::LtEq, BinaryOperator::LtEq),
        ">" => (Operator::Gt, BinaryOperator::Gt),
        ">=" => (Operator::GtEq, BinaryOperator::GtEq),
        "<=>" => (Operator::IsNotDistinctFrom, BinaryOperator::Spaceship),
        "+" => (Operator::Plus, BinaryOperator::Plus),
        "-" => (Operator::Minus, BinaryOperator::Minus),
        "*" => (Operator::Multiply, BinaryOperator::Multiply),
        "/" => (Operator::Divide, BinaryOperator::Divide),
        "%" => (Operator::Modulo, BinaryOperator::Modulo),
        "&" => (Operator::BitwiseAnd, BinaryOperator::BitwiseAnd),
        "|" => (Operator::BitwiseOr, BinaryOperator::BitwiseOr),
        "^" => (Operator::BitwiseXor, BinaryOperator::BitwiseXor),
        _ => return None,
    })
}

/// Splits a Spark identifier such as ``t.`a.b` `` into its parts.
fn parse_identifier(name: &str) -> Vec<String> {
    let mut parts = vec![];
    let mut cur = String::new();
    let mut quoted = false;
    let mut chars = name.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '`' if quoted && chars.peek() == Some(&'`') => {
                chars.next();
                cur.push('`');
            }
            '`' => quoted = !quoted,
            '.' if !quoted => parts.push(std::mem::take(&mut cur)),
            c => cur.push(c),
        }
    }
    parts.push(cur);
    parts
}

/// Finds the column `parts` names in `schema`: an exact match first, then one ignoring case.
fn find_column(schema: &DFSchema, parts: &[String]) -> Result<Column> {
    let (qualifier, name) = match parts {
        [name] => (None, name),
        [rest @ .., name] => (Some(rest.join(".")), name),
        [] => return plan_err("empty column name"),
    };
    let matches = |exact: bool| -> Vec<Column> {
        let eq = |a: &str, b: &str| {
            if exact {
                a == b
            } else {
                a.eq_ignore_ascii_case(b)
            }
        };
        schema
            .iter()
            .filter(|(q, f)| {
                eq(f.name(), name)
                    && match (&qualifier, q) {
                        (None, _) => true,
                        (Some(want), Some(q)) => eq(q.table(), want) || eq(&q.to_string(), want),
                        (Some(_), None) => false,
                    }
            })
            .map(|(q, f)| Column::new(q.cloned(), f.name()))
            .collect()
    };
    let mut found = matches(true);
    if found.is_empty() {
        found = matches(false);
    }
    match found.len() {
        1 => Ok(found.remove(0)),
        0 => plan_err(format!(
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column with name `{}` cannot be resolved. \
             Did you mean one of the following? [{}]",
            parts.join("."),
            schema
                .fields()
                .iter()
                .map(|f| format!("`{}`", f.name()))
                .collect::<Vec<_>>()
                .join(", ")
        )),
        _ => plan_err(format!(
            "[AMBIGUOUS_REFERENCE] Reference `{}` is ambiguous",
            parts.join(".")
        )),
    }
}

fn literal(l: &pe::Literal) -> Result<ScalarValue> {
    use pe::literal::LiteralType as L;
    let Some(t) = &l.literal_type else {
        return plan_err("literal without a type");
    };
    Ok(match t {
        L::Null(t) => ScalarValue::try_from(&arrow_type(t)?)?,
        L::Binary(b) => ScalarValue::Binary(Some(b.clone())),
        L::Boolean(b) => ScalarValue::Boolean(Some(*b)),
        L::Byte(v) => ScalarValue::Int8(Some(*v as i8)),
        L::Short(v) => ScalarValue::Int16(Some(*v as i16)),
        L::Integer(v) => ScalarValue::Int32(Some(*v)),
        L::Long(v) => ScalarValue::Int64(Some(*v)),
        L::Float(v) => ScalarValue::Float32(Some(*v)),
        L::Double(v) => ScalarValue::Float64(Some(*v)),
        L::String(s) => ScalarValue::Utf8(Some(s.clone())),
        L::Date(d) => ScalarValue::Date32(Some(*d)),
        L::Timestamp(t) => ScalarValue::TimestampMicrosecond(Some(*t), Some("UTC".into())),
        L::TimestampNtz(t) => ScalarValue::TimestampMicrosecond(Some(*t), None),
        L::DayTimeInterval(v) => ScalarValue::DurationMicrosecond(Some(*v)),
        L::YearMonthInterval(v) => ScalarValue::IntervalYearMonth(Some(*v)),
        L::Decimal(d) => {
            let digits = d.value.trim_start_matches('-');
            let scale = d
                .scale
                .unwrap_or_else(|| digits.split_once('.').map_or(0, |(_, f)| f.len() as i32));
            let precision = d.precision.unwrap_or_else(|| {
                (digits.chars().filter(|c| c.is_ascii_digit()).count() as i32).max(scale + 1)
            });
            ScalarValue::Utf8(Some(d.value.clone()))
                .cast_to(&DataType::Decimal128(precision as u8, scale as i8))?
        }
        L::Array(a) => {
            let values = a.elements.iter().map(literal).collect::<Result<Vec<_>>>()?;
            let element_type = values
                .first()
                .map(|v| v.data_type())
                .unwrap_or(DataType::Null);
            ScalarValue::List(ScalarValue::new_list(&values, &element_type, true))
        }
        other => return not_impl(format!("literal {other:?}")),
    })
}

/// The partition columns of the files under the local directory `path`, from the `key=value`
/// directories in it, as Spark discovers them: a column whose values are all integers is an `INT`
/// or a `BIGINT`, any other a `STRING`.
fn partition_columns(path: &str) -> Vec<(String, DataType)> {
    let root = std::path::PathBuf::from(path.strip_prefix("file://").unwrap_or(path));
    let mut columns: Vec<(String, Vec<String>)> = vec![];
    let mut level = vec![root];
    loop {
        let mut key: Option<String> = None;
        let mut values = vec![];
        let mut next = vec![];
        for dir in &level {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return vec![];
            };
            for entry in entries.flatten() {
                if !entry.path().is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().to_string();
                let Some((k, v)) = name.split_once('=') else {
                    continue;
                };
                if key.as_deref().is_some_and(|key| key != k) {
                    return vec![];
                }
                key = Some(k.to_string());
                values.push(v.to_string());
                next.push(entry.path());
            }
        }
        match key {
            Some(k) => columns.push((k, values)),
            None => break,
        }
        level = next;
    }
    columns
        .into_iter()
        .map(|(k, values)| {
            let present = values.iter().filter(|v| *v != "__HIVE_DEFAULT_PARTITION__");
            let t = if present.clone().all(|v| v.parse::<i32>().is_ok()) {
                DataType::Int32
            } else if present.clone().all(|v| v.parse::<i64>().is_ok()) {
                DataType::Int64
            } else {
                DataType::Utf8
            };
            (k, t)
        })
        .collect()
}

/// The name Spark gives the output column of an unaliased expression.
pub fn spark_name(e: &Expression) -> String {
    let Some(t) = &e.expr_type else {
        return "col".into();
    };
    match t {
        ExprType::Literal(l) => match literal(l) {
            Ok(ScalarValue::Utf8(Some(s))) => s,
            Ok(v) if v.is_null() => "NULL".into(),
            Ok(ScalarValue::TimestampMicrosecond(..)) | Ok(ScalarValue::Date32(_)) => {
                "literal".into()
            }
            Ok(v) => v.to_string(),
            Err(_) => "literal".into(),
        },
        ExprType::UnresolvedAttribute(a) => parse_identifier(&a.unparsed_identifier)
            .pop()
            .unwrap_or_default(),
        ExprType::UnresolvedFunction(f) => {
            function_name(&f.function_name, &f.arguments, f.is_distinct)
        }
        ExprType::CallFunction(f) => function_name(&f.function_name, &f.arguments, false),
        ExprType::Alias(a) => a.name.join("."),
        ExprType::Cast(c) => {
            use pe::cast::CastToType;
            let to = match &c.cast_to_type {
                Some(CastToType::Type(t)) => {
                    arrow_type(t).map(|t| sql_type_name(&t)).unwrap_or_default()
                }
                Some(CastToType::TypeStr(s)) => s.to_ascii_uppercase(),
                None => String::new(),
            };
            let child = c.expr.as_deref().map(spark_name).unwrap_or_default();
            format!("CAST({child} AS {to})")
        }
        ExprType::ExpressionString(s) => s.expression.clone(),
        ExprType::UnresolvedStar(_) => "*".into(),
        ExprType::UnresolvedExtractValue(x) => {
            let child = x.child.as_deref().map(spark_name).unwrap_or_default();
            let key = x.extraction.as_deref().map(spark_name).unwrap_or_default();
            format!("{child}[{key}]")
        }
        ExprType::Window(w) => window_name(w),
        ExprType::SubqueryExpression(s) => {
            use super::proto::subquery_expression::SubqueryType;
            match SubqueryType::try_from(s.subquery_type) {
                Ok(SubqueryType::Exists) => "exists()".into(),
                Ok(SubqueryType::In) => {
                    let values: Vec<String> = s.in_subquery_values.iter().map(spark_name).collect();
                    format!("({} IN (listquery()))", values.join(", "))
                }
                _ => "scalarsubquery()".into(),
            }
        }
        _ => "col".into(),
    }
}

/// Spark's name for a window expression, such as
/// `rank() OVER (PARTITION BY k ORDER BY v ASC NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`.
fn window_name(w: &pe::Window) -> String {
    use pe::window::window_frame::{frame_boundary::Boundary, FrameBoundary, FrameType};
    let function = w
        .window_function
        .as_deref()
        .map(spark_name)
        .unwrap_or_default();
    let mut spec = vec![];
    if !w.partition_spec.is_empty() {
        let keys: Vec<String> = w.partition_spec.iter().map(spark_name).collect();
        spec.push(format!("PARTITION BY {}", keys.join(", ")));
    }
    if !w.order_spec.is_empty() {
        let keys: Vec<String> = w.order_spec.iter().map(sort_order_name).collect();
        spec.push(format!("ORDER BY {}", keys.join(", ")));
    }
    let bound = |b: Option<&FrameBoundary>, lower: bool| match b.and_then(|b| b.boundary.as_ref()) {
        Some(Boundary::CurrentRow(_)) => "CURRENT ROW".to_string(),
        Some(Boundary::Value(v)) => {
            let n = spark_name(v);
            match n.strip_prefix('-') {
                Some(abs) => format!("{abs} PRECEDING"),
                None if n == "0" => "CURRENT ROW".into(),
                None => format!("{n} FOLLOWING"),
            }
        }
        _ if lower => "UNBOUNDED PRECEDING".into(),
        _ => "UNBOUNDED FOLLOWING".into(),
    };
    let frame = match &w.frame_spec {
        Some(f) => {
            let units = if FrameType::try_from(f.frame_type) == Ok(FrameType::Row) {
                "ROWS"
            } else {
                "RANGE"
            };
            format!(
                "{units} BETWEEN {} AND {}",
                bound(f.lower.as_deref(), true),
                bound(f.upper.as_deref(), false)
            )
        }
        None if w.order_spec.is_empty() => {
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING".into()
        }
        None => {
            let ranking = function.starts_with("row_number(")
                || function.starts_with("rank(")
                || function.starts_with("dense_rank(")
                || function.starts_with("percent_rank(")
                || function.starts_with("cume_dist(")
                || function.starts_with("ntile(")
                || function.starts_with("lag(")
                || function.starts_with("lead(");
            if ranking {
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW".into()
            } else {
                "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW".into()
            }
        }
    };
    spec.push(frame);
    format!("{function} OVER ({})", spec.join(" "))
}

fn sort_order_name(o: &pe::SortOrder) -> String {
    use pe::sort_order::{NullOrdering, SortDirection};
    let child = o.child.as_deref().map(spark_name).unwrap_or_default();
    let descending = SortDirection::try_from(o.direction) == Ok(SortDirection::Descending);
    let nulls_first = match NullOrdering::try_from(o.null_ordering) {
        Ok(NullOrdering::SortNullsFirst) => true,
        Ok(NullOrdering::SortNullsLast) => false,
        _ => !descending,
    };
    format!(
        "{child} {} NULLS {}",
        if descending { "DESC" } else { "ASC" },
        if nulls_first { "FIRST" } else { "LAST" }
    )
}

fn function_name(name: &str, args: &[Expression], distinct: bool) -> String {
    let a: Vec<String> = args.iter().map(spark_name).collect();
    let lower = name.to_ascii_lowercase();
    let symbol = match lower.as_str() {
        "==" => Some("="),
        "and" => Some("AND"),
        "or" => Some("OR"),
        _ if binary_operator(&lower).is_some() => Some(name),
        _ => None,
    };
    match (lower.as_str(), a.as_slice()) {
        (_, [l, r]) if symbol.is_some() => format!("({l} {} {r})", symbol.unwrap()),
        ("not" | "!", [x]) => format!("(NOT {x})"),
        ("negative" | "-", [x]) => format!("(- {x})"),
        ("~", [x]) => format!("~{x}"),
        ("isnull", [x]) => format!("({x} IS NULL)"),
        ("isnotnull", [x]) => format!("({x} IS NOT NULL)"),
        ("in", [x, rest @ ..]) => format!("({x} IN ({}))", rest.join(", ")),
        ("count", [x]) if x == "*" => "count(1)".into(),
        ("when", _) => {
            let mut s = String::from("CASE");
            for pair in a.chunks(2) {
                match pair {
                    [c, v] => s.push_str(&format!(" WHEN {c} THEN {v}")),
                    [o] => s.push_str(&format!(" ELSE {o}")),
                    _ => {}
                }
            }
            s.push_str(" END");
            s
        }
        _ => format!(
            "{lower}({}{})",
            if distinct { "DISTINCT " } else { "" },
            a.join(", ")
        ),
    }
}

fn sql_type_name(t: &DataType) -> String {
    match t {
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 => "TINYINT".into(),
        DataType::Int16 => "SMALLINT".into(),
        DataType::Int32 => "INT".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Utf8 => "STRING".into(),
        DataType::Binary => "BINARY".into(),
        DataType::Date32 => "DATE".into(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => "TIMESTAMP".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".into(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        other => other.to_string().to_ascii_uppercase(),
    }
}

fn rel_type_name(r: &RelType) -> String {
    let debug = format!("{r:?}");
    debug.split('(').next().unwrap_or("").to_string()
}

fn expr_type_name(e: &ExprType) -> String {
    let debug = format!("{e:?}");
    debug.split('(').next().unwrap_or("").to_string()
}
