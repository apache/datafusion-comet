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

//! Spark's generators `explode`, `posexplode`, `inline`, their `_outer` forms, and `stack`, as
//! unnesting plans, and as table functions for SQL such as `SELECT * FROM explode(array(1, 2))`.
//!
//! A table function returns a view, which the SQL planner inlines, so a plan that uses one holds
//! only DataFusion's own nodes and Ballista can send it to its executors.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{Column, DFSchema, ScalarValue, UnnestOptions};
use datafusion::datasource::ViewTable;
use datafusion::error::{DataFusionError, Result};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    cast, lit, Case, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ScalarUDF,
};

const GENERATED: &str = "__generated";
const POSITION: &str = "__generated_pos";

/// The names of Spark's generators.
pub const GENERATORS: [&str; 7] = [
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
    "stack",
];

fn plan_err<T>(msg: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Plan(msg.into()))
}

fn scalar(
    functions: &HashMap<String, Arc<ScalarUDF>>,
    name: &str,
    args: Vec<Expr>,
) -> Result<Expr> {
    let f = functions
        .get(name)
        .ok_or_else(|| DataFusionError::Plan(format!("no function {name}")))?;
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::clone(f),
        args,
    )))
}

/// A call of a generator.
#[derive(Debug, Clone)]
pub struct Generator {
    function: String,
    with_position: bool,
    outer: bool,
    /// The array or map whose elements become rows. `stack` is planned as `inline` of an array
    /// of structs.
    arg: Expr,
    /// The names an alias gave the generated columns, if any.
    pub names: Vec<String>,
}

impl Generator {
    /// The generator `function` names, called with `args` over `schema`, or `None` if `function`
    /// is not one.
    pub fn try_new(
        function: &str,
        args: Vec<Expr>,
        schema: &DFSchema,
        functions: &HashMap<String, Arc<ScalarUDF>>,
    ) -> Result<Option<Self>> {
        let function = function.to_ascii_lowercase();
        let (with_position, outer) = match function.as_str() {
            "explode" | "inline" | "stack" => (false, false),
            "explode_outer" | "inline_outer" => (false, true),
            "posexplode" => (true, false),
            "posexplode_outer" => (true, true),
            _ => return Ok(None),
        };
        let arg = if function == "stack" {
            stack_rows(args, schema, functions)?
        } else {
            let [arg] = <[Expr; 1]>::try_from(args)
                .map_err(|_| DataFusionError::Plan(format!("{function} takes one argument")))?;
            arg
        };
        Ok(Some(Self {
            function,
            with_position,
            outer,
            arg,
            names: vec![],
        }))
    }

    fn is_inline(&self) -> bool {
        self.function.starts_with("inline") || self.function == "stack"
    }

    /// Unnests the generator's rows from each row of `input`. Returns the plan, which keeps the
    /// columns of `input`, and the generated columns with their names.
    pub fn unnest(
        &self,
        input: LogicalPlan,
        functions: &HashMap<String, Arc<ScalarUDF>>,
    ) -> Result<(LogicalPlan, Vec<(String, Expr)>)> {
        let schema = Arc::clone(input.schema());
        let arg_type = self.arg.get_type(&schema)?;
        let (list, element) = match &arg_type {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                (self.arg.clone(), f.data_type().clone())
            }
            DataType::Map(entries, _) if !self.is_inline() => (
                scalar(functions, "map_entries", vec![self.arg.clone()])?,
                entries.data_type().clone(),
            ),
            other => {
                return plan_err(format!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve {}: the argument \
                     must be an array or a map, not {other}",
                    self.function
                ))
            }
        };
        let size = cast(
            scalar(functions, "cardinality", vec![list.clone()])?,
            DataType::Int64,
        );
        // Unnesting keeps a row for a NULL list, but none for an empty one, where Spark's outer
        // generators keep a row of NULLs.
        let list = if self.outer {
            let null_list = DataType::new_list(element.clone(), true);
            Expr::Case(Case::new(
                None,
                vec![(Box::new(size.clone().gt(lit(0i64))), Box::new(list))],
                Some(Box::new(lit(ScalarValue::try_from(&null_list)?))),
            ))
        } else {
            list
        };
        let mut pre: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
        pre.push(list.alias(GENERATED));
        let mut unnested = vec![Column::from_name(GENERATED)];
        if self.with_position {
            pre.push(scalar(functions, "range", vec![lit(0i64), size])?.alias(POSITION));
            unnested.push(Column::from_name(POSITION));
        }
        let plan = LogicalPlanBuilder::from(input)
            .project(pre)?
            .unnest_columns_with_options(
                unnested,
                UnnestOptions::new().with_preserve_nulls(self.outer),
            )?
            .build()?;

        let value = Expr::Column(Column::from_name(GENERATED));
        let mut outputs: Vec<(String, Expr)> = vec![];
        if self.with_position {
            outputs.push((
                "pos".into(),
                cast(Expr::Column(Column::from_name(POSITION)), DataType::Int32),
            ));
        }
        match (&element, self.is_inline()) {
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
                    self.function
                ))
            }
            (_, false) if matches!(arg_type, DataType::Map(..)) => {
                outputs.push(("key".into(), get_field(value.clone(), "key")));
                outputs.push(("value".into(), get_field(value, "value")));
            }
            _ => outputs.push(("col".into(), value)),
        }
        if !self.names.is_empty() {
            if self.names.len() != outputs.len() {
                return plan_err(format!(
                    "[UDTF_ALIAS_NUMBER_MISMATCH] {} returns {} columns, but the alias names {}",
                    self.function,
                    outputs.len(),
                    self.names.len()
                ));
            }
            for (o, n) in outputs.iter_mut().zip(&self.names) {
                o.0 = n.clone();
            }
        }
        Ok((plan, outputs))
    }
}

/// `stack(n, v1, v2, ...)`: the values in `n` rows, as an array of structs with fields `col0`,
/// `col1`, ... A last row that is short is filled with NULLs of each column's type.
fn stack_rows(
    args: Vec<Expr>,
    schema: &DFSchema,
    functions: &HashMap<String, Arc<ScalarUDF>>,
) -> Result<Expr> {
    let mut args = args.into_iter();
    let rows = match args.next().map(unwrap_cast) {
        Some(Expr::Literal(v, _)) => match v.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(n)) if n > 0 => n as usize,
            _ => return plan_err("stack takes a positive number of rows"),
        },
        _ => return plan_err("stack takes the number of rows as its first argument"),
    };
    let values: Vec<Expr> = args.collect();
    if values.is_empty() {
        return plan_err("stack takes at least one value");
    }
    let columns = values.len().div_ceil(rows);
    let mut types = vec![];
    for c in 0..columns {
        let typed = (0..rows)
            .filter_map(|r| values.get(r * columns + c))
            .map(|v| v.get_type(schema))
            .collect::<Result<Vec<_>>>()?;
        types.push(
            typed
                .into_iter()
                .find(|t| *t != DataType::Null)
                .unwrap_or(DataType::Null),
        );
    }
    let mut structs = vec![];
    for r in 0..rows {
        let mut fields = vec![];
        for (c, t) in types.iter().enumerate() {
            let v = match values.get(r * columns + c) {
                Some(v) => cast(v.clone(), t.clone()),
                None => lit(ScalarValue::try_from(t)?),
            };
            fields.push(lit(format!("col{c}")));
            fields.push(v);
        }
        structs.push(scalar(functions, "named_struct", fields)?);
    }
    scalar(functions, "make_array", structs)
}

/// The literal under the casts that [`crate::rewrite`] puts on integer literals.
fn unwrap_cast(e: Expr) -> Expr {
    match e {
        Expr::Cast(c) if matches!(*c.expr, Expr::Literal(..)) => *c.expr,
        e => e,
    }
}

/// A generator as a SQL table function.
#[derive(Debug)]
struct GeneratorFunction {
    name: &'static str,
}

impl TableFunctionImpl for GeneratorFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let functions = args.session().scalar_functions();
        let one_row = LogicalPlanBuilder::empty(true).build()?;
        let generator = Generator::try_new(
            self.name,
            args.exprs().to_vec(),
            one_row.schema(),
            functions,
        )?
        .ok_or_else(|| DataFusionError::Plan(format!("{} is not a generator", self.name)))?;
        let (plan, outputs) = generator.unnest(one_row, functions)?;
        let plan = LogicalPlanBuilder::from(plan)
            .project(outputs.into_iter().map(|(n, e)| e.alias(n)))?
            .build()?;
        Ok(Arc::new(ViewTable::new(plan, None)))
    }
}

/// Spark's `range(end)`, `range(start, end)` and `range(start, end, step)`: a column `id` of
/// `BIGINT`s, as unnested arrays. DataFusion's own `range` names its column `value`, and Ballista
/// cannot send it to executors.
#[derive(Debug)]
struct RangeFunction;

impl TableFunctionImpl for RangeFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let mut bounds = vec![];
        for e in args.exprs() {
            match unwrap_cast(e.clone()) {
                Expr::Literal(v, _) => match v.cast_to(&DataType::Int64)? {
                    ScalarValue::Int64(Some(n)) => bounds.push(n),
                    _ => return plan_err("range takes integers"),
                },
                _ => return plan_err("range takes integer literals"),
            }
        }
        let (start, end, step) = match bounds.as_slice() {
            [end] => (0, *end, 1),
            [start, end] => (*start, *end, 1),
            [start, end, step] | [start, end, step, _] => (*start, *end, *step),
            _ => return plan_err("range takes one to four arguments"),
        };
        if step == 0 {
            return plan_err("[FAILED_FUNCTION_CALL] range: the step must not be 0");
        }
        let plan = range_plan(start, end, step, args.session().scalar_functions())?;
        Ok(Arc::new(ViewTable::new(plan, None)))
    }
}

/// `id` from `start` to `end`, not included, by `step`. Above a million rows the ids come from the
/// cross join of two shorter ranges, so that no row holds an array of all of them.
pub fn range_plan(
    start: i64,
    end: i64,
    step: i64,
    functions: &HashMap<String, Arc<ScalarUDF>>,
) -> Result<LogicalPlan> {
    let count =
        ((end as i128 - start as i128) + step as i128 - step.signum() as i128) / step as i128;
    let count = count.max(0) as i64;
    let series = |name: &str, end: i64| -> Result<LogicalPlan> {
        let array = scalar(functions, "range", vec![lit(0i64), lit(end)])?;
        LogicalPlanBuilder::empty(true)
            .project([array.alias(name)])?
            .unnest_column(name)?
            .build()
    };
    let column = |name: &str| Expr::Column(Column::from_name(name));
    let (plan, index) = if count <= 1_000_000 {
        (series("i", count)?, column("i"))
    } else {
        let inner = (count as f64).sqrt().ceil() as i64;
        let outer = (count + inner - 1) / inner;
        let index = column("a") * lit(inner) + column("b");
        let plan = LogicalPlanBuilder::from(series("a", outer)?)
            .cross_join(series("b", inner)?)?
            .filter(index.clone().lt(lit(count)))?
            .build()?;
        (plan, index)
    };
    LogicalPlanBuilder::from(plan)
        .project([(lit(start) + index * lit(step)).alias("id")])?
        .build()
}

/// Spark's generators and `range` as SQL table functions, by name.
pub fn generator_table_functions() -> Vec<(String, Arc<dyn TableFunctionImpl>)> {
    let mut functions: Vec<(String, Arc<dyn TableFunctionImpl>)> = GENERATORS
        .iter()
        .map(|name| {
            let f: Arc<dyn TableFunctionImpl> = Arc::new(GeneratorFunction { name });
            (name.to_string(), f)
        })
        .collect();
    functions.push(("range".into(), Arc::new(RangeFunction)));
    functions
}
