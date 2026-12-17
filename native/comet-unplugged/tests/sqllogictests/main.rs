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
//! Spark SQL on [Apache DataFusion Ballista], with the Spark functions of [datafusion-spark].
//! Runs the sqllogictest files with Spark's answers that `CometSqlFileTestSuite` writes on the
//! comet-unplugged session, and reports how many records pass. CI generates the files on each run,
//! so they are not in the repository: without them there is nothing to run. See README.md.
//!
//! It fails only when a file can't be parsed or run. Records that give other results than Spark
//! are reported, not failed.
//!
//! ```shell
//! cargo test --test sqllogictests                 # every file in tests/slt
//! cargo test --test sqllogictests -- string/      # files whose path contains `string/`, with each failure
//! COMET_UNPLUGGED_SLT_VERBOSE=1 cargo test --test sqllogictests  # the first line of each failure
//! COMET_UNPLUGGED_SLT_DIR=/path/to/slt cargo test --test sqllogictests  # another directory
//! ```

mod format;

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

use async_trait::async_trait;
use comet_unplugged::{spark_session_config, spark_session_state};
use datafusion::common::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use futures::FutureExt;
use regex::Regex;
use sqllogictest::{strict_column_validator, AsyncDB, ColumnType, DBOutput, Record, Runner};

use format::{type_char, Formatter};

const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, PartialEq, Eq, Clone)]
struct SparkColumnType(char);

impl ColumnType for SparkColumnType {
    fn from_char(value: char) -> Option<Self> {
        Some(Self(value))
    }

    fn to_char(&self) -> char {
        self.0
    }
}

#[derive(Clone)]
struct Unplugged {
    ctx: SessionContext,
    time_zone: String,
}

impl Unplugged {
    fn new(settings: &[(String, String)]) -> Result<Self> {
        let mut db = Self {
            ctx: SessionContext::new_with_state(spark_session_state(spark_session_config())?),
            time_zone: "UTC".to_string(),
        };
        for (key, value) in settings {
            db.apply_spark_setting(key, value);
        }
        Ok(db)
    }

    /// Applies the Spark settings that have an equivalent here, and ignores the others.
    fn apply_spark_setting(&mut self, key: &str, value: &str) {
        let state = self.ctx.state_ref();
        let mut state = state.write();
        let options: &mut ConfigOptions = state.config_mut().options_mut();
        match key {
            "spark.sql.ansi.enabled" => {
                options.execution.enable_ansi_mode = value.eq_ignore_ascii_case("true");
            }
            "spark.sql.session.timeZone" => {
                if options.set("datafusion.execution.time_zone", value).is_ok() {
                    self.time_zone = value.to_string();
                }
            }
            "spark.sql.mapKeyDedupPolicy" => {
                let _ = options.set("spark.map_key_dedup_policy", value);
            }
            _ => {}
        }
    }
}

#[async_trait]
impl AsyncDB for Unplugged {
    type Error = DataFusionError;
    type ColumnType = SparkColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<SparkColumnType>> {
        if let Some((key, value)) = spark_set(sql) {
            self.apply_spark_setting(&key, &value);
            return Ok(DBOutput::StatementComplete(0));
        }
        let sql = rewrite_ddl(sql).unwrap_or_else(|| sql.to_string());
        let df = self.ctx.sql(&sql).await?;
        let returns_rows = !matches!(
            df.logical_plan(),
            LogicalPlan::Dml(_)
                | LogicalPlan::Ddl(_)
                | LogicalPlan::Copy(_)
                | LogicalPlan::Statement(_)
        );
        let schema = df.schema().as_arrow().clone();
        let batches = df.collect().await?;
        if !returns_rows || schema.fields().is_empty() {
            return Ok(DBOutput::StatementComplete(0));
        }
        let types = schema
            .fields()
            .iter()
            .map(|f| SparkColumnType(type_char(f.data_type())))
            .collect();
        let rows = Formatter::new(&self.time_zone)?.rows(&batches)?;
        Ok(DBOutput::Rows { types, rows })
    }

    async fn shutdown(&mut self) {}

    fn engine_name(&self) -> &str {
        "comet-unplugged"
    }
}

/// `SET spark.x=y`, as the SQL file tests write it.
fn spark_set(sql: &str) -> Option<(String, String)> {
    let rest = sql.trim();
    let rest = rest
        .get(..4)?
        .eq_ignore_ascii_case("set ")
        .then(|| &rest[4..])?;
    let (key, value) = rest.split_once('=')?;
    let key = key.trim();
    key.starts_with("spark.")
        .then(|| (key.to_string(), value.trim().to_string()))
}

/// Spark's `CREATE TABLE ... USING <format>` as a memory table, the nearest DataFusion has until
/// comet-unplugged supports it.
fn rewrite_ddl(sql: &str) -> Option<String> {
    static TABLE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"(?is)^\s*create\s+(?:or\s+replace\s+)?table\b").unwrap());
    static USING: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\s+using\s+\w+").unwrap());
    (TABLE.is_match(sql) && USING.is_match(sql)).then(|| USING.replace(sql, "").into_owned())
}

/// The `# spark-config: key=value` lines of a file's header.
fn spark_configs(text: &str) -> Vec<(String, String)> {
    text.lines()
        .filter_map(|line| line.strip_prefix("# spark-config: "))
        .filter_map(|kv| {
            let (key, value) = kv.split_once('=')?;
            Some((key.to_string(), value.to_string()))
        })
        .collect()
}

struct FileResult {
    passed: usize,
    total: usize,
    failures: Vec<String>,
}

async fn run_file(path: &Path) -> Result<FileResult, String> {
    let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
    let records = sqllogictest::parse::<SparkColumnType>(&text).map_err(|e| e.to_string())?;
    let db = Unplugged::new(&spark_configs(&text)).map_err(|e| e.to_string())?;
    let mut runner = Runner::new(move || {
        let db = db.clone();
        async move { Ok(db) }
    });
    runner.with_column_validator(strict_column_validator);

    let mut result = FileResult {
        passed: 0,
        total: 0,
        failures: Vec::new(),
    };
    for record in records {
        let line = match &record {
            Record::Statement { loc, .. } | Record::Query { loc, .. } => loc.line(),
            _ => {
                let _ = runner.run_async(record).await;
                continue;
            }
        };
        result.total += 1;
        let run = AssertUnwindSafe(runner.run_async(record)).catch_unwind();
        let failure = match tokio::time::timeout(TIMEOUT, run).await {
            Err(_) => Some("timeout".to_string()),
            Ok(Err(panic)) => Some(format!(
                "panic: {}",
                panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default()
            )),
            Ok(Ok(Err(e))) => Some(e.display(false).to_string()),
            Ok(Ok(Ok(_))) => None,
        };
        match failure {
            None => result.passed += 1,
            Some(message) => result.failures.push(format!("line {line}: {message}")),
        }
    }
    Ok(result)
}

fn slt_files(dir: &Path, files: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            slt_files(&path, files);
        } else if path.extension().is_some_and(|e| e == "slt") {
            files.push(path);
        }
    }
}

/// Passing and total records per directory, then per file, for a GitHub job summary.
fn summary(results: &BTreeMap<String, (usize, usize)>) -> String {
    let mut dirs: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for (file, (passed, total)) in results {
        let dir = file.rsplit_once('/').map_or(".", |(d, _)| d);
        let entry = dirs.entry(dir).or_default();
        entry.0 += passed;
        entry.1 += total;
    }
    let (passed, total) = dirs
        .values()
        .fold((0, 0), |(p, t), (dp, dt)| (p + dp, t + dt));
    let mut s = format!(
        "## comet-unplugged on Spark's answers to the SQL file tests\n\n\
         {passed} of {total} records pass, in {} files.\n\n\
         | directory | passing records |\n| --- | ---: |\n",
        results.len()
    );
    for (dir, (passed, total)) in dirs {
        s.push_str(&format!("| {dir} | {passed}/{total} |\n"));
    }
    s.push_str(
        "\n<details><summary>Files</summary>\n\n| file | passing records |\n| --- | ---: |\n",
    );
    for (file, (passed, total)) in results {
        s.push_str(&format!("| {file} | {passed}/{total} |\n"));
    }
    s.push_str("\n</details>\n");
    s
}

#[tokio::main]
async fn main() {
    // Panics are recorded as failures. The default hook would also print each one.
    std::panic::set_hook(Box::new(|_| {}));
    let filters: Vec<String> = std::env::args()
        .skip(1)
        .filter(|a| !a.starts_with('-'))
        .collect();
    let verbose = std::env::var_os("COMET_UNPLUGGED_SLT_VERBOSE").is_some() || !filters.is_empty();

    let dir = std::env::var_os("COMET_UNPLUGGED_SLT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/slt"));
    let mut files = Vec::new();
    slt_files(&dir, &mut files);
    files.sort();
    if files.is_empty() {
        println!(
            "No .slt files in {}: CometSqlFileTestSuite generates them, see README.md",
            dir.display()
        );
        return;
    }

    let mut results = BTreeMap::new();
    let mut broken = Vec::new();
    for path in files {
        let name = path
            .strip_prefix(&dir)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if !filters.is_empty() && !filters.iter().any(|f| name.contains(f.as_str())) {
            continue;
        }
        let result = match run_file(&path).await {
            Ok(result) => result,
            Err(e) => {
                println!("{name}: cannot run: {e}");
                broken.push(name);
                continue;
            }
        };
        println!("{name}: {}/{}", result.passed, result.total);
        if verbose {
            for failure in &result.failures {
                if filters.is_empty() {
                    println!("  {}", failure.lines().next().unwrap_or_default());
                } else {
                    println!("  {failure}");
                }
            }
        }
        results.insert(name, (result.passed, result.total));
    }

    let summary = summary(&results);
    println!("{}", summary.lines().nth(2).unwrap_or_default());
    if let Some(path) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .expect("job summary");
        file.write_all(summary.as_bytes()).expect("job summary");
    }
    if !broken.is_empty() {
        println!("Files that can't be run: {}", broken.join(", "));
        std::process::exit(1);
    }
}
