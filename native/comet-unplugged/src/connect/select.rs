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

//! `select` and `withColumn`, with Spark's generators (`explode`, `posexplode`, `inline` and their
//! `_outer` forms) and window functions.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Column, DFSchema, ScalarValue, UnnestOptions};
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::expr::{
    ScalarFunction, WindowFunction, WindowFunctionDefinition, WindowFunctionParams,
};
use datafusion::logical_expr::{
    cast, lit, Case, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, WindowFrame,
    WindowFrameBound, WindowFrameUnits,
};
use datafusion::prelude::DataFrame;

use super::plan::Planner;
use super::proto::expression::window::window_frame::{frame_boundary::Boundary, FrameType};
use super::proto::expression::{self as pe, ExprType};
use super::proto::Expression;

const GENERATED: &str = "__generated";
const POSITION: &str = "__generated_pos";

/// One item of a select list.
pub(super) enum Item {
    Expr(Expr),
    Generator(Generator),
}

pub(super) struct Generator {
    function: String,
    with_position: bool,
    outer: bool,
    arg: Expr,
    /// The names an alias gave the generated columns, if any.
    names: Vec<String>,
}

fn plan_err<T>(msg: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Plan(msg.into()))
}

impl Planner {
    /// The generator `e` calls, if it is one, possibly under an alias.
    pub(super) fn generator(&self, e: &Expression, schema: &DFSchema) -> Result<Option<Generator>> {
        let (inner, names) = match &e.expr_type {
            Some(ExprType::Alias(a)) => match a.expr.as_deref() {
                Some(inner) => (inner, a.name.clone()),
                None => return Ok(None),
            },
            _ => (e, vec![]),
        };
        let Some(ExprType::UnresolvedFunction(f)) = &inner.expr_type else {
            return Ok(None);
        };
        let function = f.function_name.to_ascii_lowercase();
        let (with_position, outer) = match function.as_str() {
            "explode" | "inline" => (false, false),
            "explode_outer" | "inline_outer" => (false, true),
            "posexplode" => (true, false),
            "posexplode_outer" => (true, true),
            _ => return Ok(None),
        };
        let [arg] = f.arguments.as_slice() else {
            return plan_err(format!("{function} takes one argument"));
        };
        Ok(Some(Generator {
            function,
            with_position,
            outer,
            arg: self.expr(arg, schema)?,
            names,
        }))
    }

    /// A table-valued function: a generator over one row, or `range`.
    pub(super) async fn table_function(
        &mut self,
        f: &super::proto::UnresolvedTableValuedFunction,
    ) -> Result<LogicalPlan> {
        let name = f.function_name.to_ascii_lowercase();
        if name == "range" {
            let mut bounds = vec![];
            for a in &f.arguments {
                let value = match &a.expr_type {
                    Some(ExprType::Literal(l)) => match l.literal_type {
                        Some(pe::literal::LiteralType::Integer(v)) => i64::from(v),
                        Some(pe::literal::LiteralType::Long(v)) => v,
                        _ => return plan_err("range takes integer literals"),
                    },
                    _ => return plan_err("range takes integer literals"),
                };
                bounds.push(value);
            }
            let (start, end, step) = match bounds.as_slice() {
                [end] => (0, *end, 1),
                [start, end] => (*start, *end, 1),
                [start, end, step, ..] => (*start, *end, *step),
                [] => return plan_err("range takes one to four arguments"),
            };
            let range = super::proto::Relation {
                common: None,
                rel_type: Some(super::proto::relation::RelType::Range(
                    super::proto::Range {
                        start: Some(start),
                        end,
                        step,
                        num_partitions: None,
                    },
                )),
            };
            return self.relation(&range).await;
        }
        let call = Expression {
            common: None,
            expr_type: Some(ExprType::UnresolvedFunction(pe::UnresolvedFunction {
                function_name: name.clone(),
                arguments: f.arguments.clone(),
                ..Default::default()
            })),
        };
        let one_row = LogicalPlanBuilder::empty(true).build()?;
        match self.generator(&call, one_row.schema())? {
            Some(g) => self.select(one_row, vec![Item::Generator(g)]),
            None => Err(DataFusionError::NotImplemented(format!(
                "Spark Connect: table function {name} is not supported"
            ))),
        }
    }

    /// The items `e` adds to a select list: the columns of `*`, a generator, or an expression.
    pub(super) fn select_items(&self, e: &Expression, schema: &DFSchema) -> Result<Vec<Item>> {
        if let Some(ExprType::UnresolvedStar(star)) = &e.expr_type {
            let qualifier = match star.unparsed_target.as_deref() {
                None => None,
                Some(target) => {
                    Some(self.qualifier(target.strip_suffix(".*").unwrap_or(target), schema)?)
                }
            };
            return Ok(schema
                .iter()
                .filter(|(q, _)| qualifier.is_none() || q.as_ref() == qualifier.as_ref().as_ref())
                .map(|(q, f)| Item::Expr(Expr::Column(Column::new(q.cloned(), f.name()))))
                .collect());
        }
        if let Some(g) = self.generator(e, schema)? {
            return Ok(vec![Item::Generator(g)]);
        }
        Ok(vec![Item::Expr(self.named_expr(e, schema)?)])
    }

    /// Projects `items` from `input`: a generator first unnests its rows, then window functions
    /// and aggregates are planned as DataFusion's `DataFrame::select` plans them.
    pub(super) fn select(&self, input: LogicalPlan, items: Vec<Item>) -> Result<LogicalPlan> {
        let generators = items
            .iter()
            .filter(|i| matches!(i, Item::Generator(_)))
            .count();
        if generators > 1 {
            return plan_err(
                "[UNSUPPORTED_GENERATOR.MULTI_GENERATOR] Only one generator is allowed per SELECT \
                 clause",
            );
        }
        let (plan, exprs) = if generators == 1 {
            self.unnest(input, items)?
        } else {
            let exprs = items
                .into_iter()
                .filter_map(|i| match i {
                    Item::Expr(e) => Some(e),
                    Item::Generator(_) => None,
                })
                .collect();
            (input, exprs)
        };
        Ok(DataFrame::new(self.state.clone(), plan)
            .select(exprs)?
            .into_unoptimized_plan())
    }

    fn scalar(&self, name: &str, args: Vec<Expr>) -> Result<Expr> {
        let f = self
            .state
            .scalar_functions()
            .get(name)
            .ok_or_else(|| DataFusionError::Plan(format!("no function {name}")))?;
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
            f.clone(),
            args,
        )))
    }

    /// Unnests the array or map of the one generator in `items`, and returns the expressions of
    /// `items` over the unnested rows.
    fn unnest(&self, input: LogicalPlan, items: Vec<Item>) -> Result<(LogicalPlan, Vec<Expr>)> {
        let schema = input.schema().clone();
        let Some(Item::Generator(g)) = items.iter().find(|i| matches!(i, Item::Generator(_)))
        else {
            unreachable!("unnest is called with a generator");
        };
        let arg_type = g.arg.get_type(&schema)?;
        let (list, element) = match &arg_type {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                (g.arg.clone(), f.data_type().clone())
            }
            DataType::Map(entries, _) if !g.function.starts_with("inline") => (
                self.scalar("map_entries", vec![g.arg.clone()])?,
                entries.data_type().clone(),
            ),
            other => {
                return plan_err(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve {}: the argument \
                     must be an array or a map, not {other}",
                    g.function
                ))
            }
        };
        let size = cast(
            self.scalar("cardinality", vec![list.clone()])?,
            DataType::Int64,
        );
        // Unnesting keeps a row for a NULL list, but none for an empty one, where Spark's outer
        // generators keep a row of NULLs.
        let list = if g.outer {
            Expr::Case(Case::new(
                None,
                vec![(Box::new(size.clone().gt(lit(0i64))), Box::new(list))],
                Some(Box::new(lit(ScalarValue::try_from(&arg_type_of_list(
                    &element,
                ))?))),
            ))
        } else {
            list
        };
        let mut pre: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
        pre.push(list.alias(GENERATED));
        let mut unnested = vec![Column::from_name(GENERATED)];
        if g.with_position {
            pre.push(self.scalar("range", vec![lit(0i64), size])?.alias(POSITION));
            unnested.push(Column::from_name(POSITION));
        }
        let plan = LogicalPlanBuilder::from(input)
            .project(pre)?
            .unnest_columns_with_options(
                unnested,
                UnnestOptions::new().with_preserve_nulls(g.outer),
            )?
            .build()?;

        let value = Expr::Column(Column::from_name(GENERATED));
        let mut outputs: Vec<(String, Expr)> = vec![];
        if g.with_position {
            outputs.push((
                "pos".into(),
                cast(Expr::Column(Column::from_name(POSITION)), DataType::Int32),
            ));
        }
        match (&element, g.function.starts_with("inline")) {
            (DataType::Struct(fields), true) => {
                for f in fields {
                    outputs.push((
                        f.name().clone(),
                        get_field(value.clone(), f.name().as_str()),
                    ));
                }
            }
            (_, true) => {
                return plan_err(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve {}: the argument \
                     must be an array of structs",
                    g.function
                ))
            }
            (_, false) if matches!(arg_type, DataType::Map(..)) => {
                outputs.push(("key".into(), get_field(value.clone(), "key")));
                outputs.push(("value".into(), get_field(value, "value")));
            }
            _ => outputs.push(("col".into(), value)),
        }
        if !g.names.is_empty() {
            if g.names.len() != outputs.len() {
                return plan_err(format!(
                    "[UDTF_ALIAS_NUMBER_MISMATCH] {} returns {} columns, but the alias names {}",
                    g.function,
                    outputs.len(),
                    g.names.len()
                ));
            }
            for (o, n) in outputs.iter_mut().zip(&g.names) {
                o.0 = n.clone();
            }
        }

        let mut exprs = vec![];
        for item in items {
            match item {
                Item::Expr(e) => exprs.push(e),
                Item::Generator(_) => {
                    exprs.extend(outputs.iter().map(|(n, e)| e.clone().alias(n)));
                }
            }
        }
        Ok((plan, exprs))
    }

    /// A window function over a Spark window spec.
    pub(super) fn window(&self, w: &pe::Window, schema: &DFSchema) -> Result<Expr> {
        let (name, args, distinct) = match w
            .window_function
            .as_deref()
            .and_then(|f| f.expr_type.as_ref())
        {
            Some(ExprType::UnresolvedFunction(f)) => (
                f.function_name.to_ascii_lowercase(),
                &f.arguments,
                f.is_distinct,
            ),
            Some(ExprType::CallFunction(f)) => {
                (f.function_name.to_ascii_lowercase(), &f.arguments, false)
            }
            _ => {
                return Err(DataFusionError::NotImplemented(
                    "Spark Connect: a window over something other than a function".into(),
                ))
            }
        };
        let is_star = |e: &Expression| matches!(e.expr_type, Some(ExprType::UnresolvedStar(_)));
        let args = if name == "count" && args.len() == 1 && is_star(&args[0]) {
            vec![lit(1i32)]
        } else {
            args.iter()
                .map(|a| self.expr(a, schema))
                .collect::<Result<Vec<_>>>()?
        };
        let fun = if let Some(f) = self.state.window_functions().get(&name) {
            WindowFunctionDefinition::WindowUDF(f.clone())
        } else if let Some(f) = self.state.aggregate_functions().get(&name) {
            WindowFunctionDefinition::AggregateUDF(f.clone())
        } else {
            return Err(DataFusionError::NotImplemented(format!(
                "Spark Connect: window function {name} is not supported"
            )));
        };
        let partition_by = w
            .partition_spec
            .iter()
            .map(|e| self.expr(e, schema))
            .collect::<Result<Vec<_>>>()?;
        let order_by = w
            .order_spec
            .iter()
            .map(|o| self.sort_order(o, schema))
            .collect::<Result<Vec<_>>>()?;
        let window_frame = match &w.frame_spec {
            // Spark's default frame, as DataFusion's: up to the current row and its peers when
            // the window is ordered, else the whole partition.
            None => WindowFrame::new((!order_by.is_empty()).then_some(false)),
            Some(frame) => {
                // DataFusion's DataFrame path does not coerce a RANGE offset to the type of the
                // ordering key, and an offset of another type gives wrong frames.
                let key_type = match order_by.as_slice() {
                    [key] => Some(key.expr.get_type(schema)?),
                    _ => None,
                };
                window_frame(frame, key_type.as_ref())?
            }
        };
        Ok(Expr::from(WindowFunction {
            fun,
            params: WindowFunctionParams {
                args,
                partition_by,
                order_by,
                window_frame,
                filter: None,
                null_treatment: None,
                distinct,
            },
        }))
    }
}

/// The type of a list of `element`, for a typed NULL of it.
fn arg_type_of_list(element: &DataType) -> DataType {
    DataType::new_list(element.clone(), true)
}

fn window_frame(
    frame: &pe::window::WindowFrame,
    key_type: Option<&DataType>,
) -> Result<WindowFrame> {
    let rows = FrameType::try_from(frame.frame_type) == Ok(FrameType::Row);
    let bound = |b: Option<&pe::window::window_frame::FrameBoundary>,
                 lower: bool|
     -> Result<WindowFrameBound> {
        let unbounded = || {
            if lower {
                WindowFrameBound::Preceding(ScalarValue::Null)
            } else {
                WindowFrameBound::Following(ScalarValue::Null)
            }
        };
        Ok(match b.and_then(|b| b.boundary.as_ref()) {
            None | Some(Boundary::Unbounded(true)) => unbounded(),
            Some(Boundary::CurrentRow(_)) | Some(Boundary::Unbounded(false)) => {
                WindowFrameBound::CurrentRow
            }
            Some(Boundary::Value(v)) => {
                let Some(ExprType::Literal(l)) = &v.expr_type else {
                    return Err(DataFusionError::NotImplemented(
                        "Spark Connect: a window frame bound that is not a literal".into(),
                    ));
                };
                let offset = match &l.literal_type {
                    Some(pe::literal::LiteralType::Integer(v)) => *v as i64,
                    Some(pe::literal::LiteralType::Long(v)) => *v,
                    other => {
                        return Err(DataFusionError::NotImplemented(format!(
                            "Spark Connect: window frame bound {other:?}"
                        )))
                    }
                };
                let value = |n: i64| -> Result<ScalarValue> {
                    if rows {
                        return Ok(ScalarValue::UInt64(Some(n.unsigned_abs())));
                    }
                    let offset = ScalarValue::Int64(Some(n.abs()));
                    match key_type {
                        Some(t) if t.is_numeric() => offset.cast_to(t),
                        _ => Ok(offset),
                    }
                };
                match offset {
                    0 => WindowFrameBound::CurrentRow,
                    n if n < 0 => WindowFrameBound::Preceding(value(n)?),
                    n => WindowFrameBound::Following(value(n)?),
                }
            }
        })
    };
    Ok(WindowFrame::new_bounds(
        if rows {
            WindowFrameUnits::Rows
        } else {
            WindowFrameUnits::Range
        },
        bound(frame.lower.as_deref(), true)?,
        bound(frame.upper.as_deref(), false)?,
    ))
}
