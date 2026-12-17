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
//! Runs Spark SQL statements on a `comet-scheduler`, or on a scheduler and executor in this
//! process, and prints their results.

use std::path::PathBuf;

use clap::Parser;
use datafusion::arrow::util::pretty::print_batches;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::DFParserBuilder;
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use tokio::io::AsyncReadExt;

/// Statements come from `--command` and `--file` in that order, or from stdin without either.
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// The scheduler to run on, such as `df://localhost:50050`. Without it, a scheduler and an
    /// executor run in this process.
    #[arg(long)]
    scheduler: Option<String>,

    /// SQL statements to run. Can be given more than once.
    #[arg(short = 'c', long = "command")]
    commands: Vec<String>,

    /// Files of SQL statements to run. Can be given more than once.
    #[arg(short = 'f', long = "file")]
    files: Vec<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let ctx = match &args.scheduler {
        Some(url) => comet_unplugged::remote(url).await?,
        None => comet_unplugged::standalone().await?,
    };

    let mut scripts = args.commands;
    for file in &args.files {
        scripts.push(tokio::fs::read_to_string(file).await?);
    }
    if scripts.is_empty() {
        let mut sql = String::new();
        tokio::io::stdin().read_to_string(&mut sql).await?;
        scripts.push(sql);
    }
    for sql in &scripts {
        run_script(&ctx, sql).await?;
    }
    Ok(())
}

async fn run_script(ctx: &SessionContext, sql: &str) -> Result<()> {
    let state = ctx.state();
    let options = state.config().options();
    let dialect = &options.sql_parser.dialect;
    let dialect = dialect_from_str(dialect)
        .ok_or_else(|| DataFusionError::Plan(format!("Unsupported SQL dialect: {dialect}")))?;
    let statements = DFParserBuilder::new(sql)
        .with_dialect(dialect.as_ref())
        .with_recursion_limit(options.sql_parser.recursion_limit.get())
        .build()?
        .parse_statements()?;
    for statement in statements {
        // Each statement is planned against the session as the ones before it left it.
        let plan = ctx.state().statement_to_plan(statement).await?;
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        if !batches.is_empty() {
            print_batches(&batches)?;
        }
    }
    Ok(())
}
