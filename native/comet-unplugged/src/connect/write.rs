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

//! `DataFrame.write` and `DataFrame.writeTo`. A path is written as a directory of Parquet, CSV
//! or JSON files. A table is a managed table: its files are in a directory of its own under
//! `spark.sql.warehouse.dir`, which is emptied when the table is created or replaced, and it is
//! registered with the session as a listing table of that directory.
//!
//! Bucketing, clustering and sorting are ignored: they change how Spark lays out the files, not
//! what the table holds.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::config::{CsvOptions, JsonOptions, TableParquetOptions};
use datafusion::common::TableReference;
use datafusion::dataframe::{DataFrame, DataFrameWriteOptions};
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::json::JsonFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{cast, col, Expr};
use datafusion::prelude::SessionContext;

use super::plan::{required, Planner};
use super::proto::write_operation::save_table::TableSaveMethod;
use super::proto::write_operation::{SaveMode, SaveType};
use super::proto::write_operation_v2::Mode;
use super::proto::{WriteOperation, WriteOperationV2};

fn plan_err<T>(msg: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Plan(msg.into()))
}

/// A file format Spark writes, with the options given to the writer.
#[derive(Clone)]
struct Format {
    name: String,
    options: HashMap<String, String>,
}

impl Format {
    fn new(source: Option<&str>, options: &HashMap<String, String>) -> Result<Self> {
        let name = source.unwrap_or("parquet").to_ascii_lowercase();
        if !matches!(name.as_str(), "parquet" | "csv" | "json") {
            return Err(DataFusionError::NotImplemented(format!(
                "Spark Connect: writing format \"{name}\" is not supported"
            )));
        }
        let options = options
            .iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
            .collect();
        Ok(Self { name, options })
    }

    fn option(&self, key: &str) -> Option<&str> {
        self.options.get(key).map(String::as_str)
    }

    fn header(&self) -> bool {
        self.option("header")
            .is_some_and(|h| h.eq_ignore_ascii_case("true"))
    }

    fn delimiter(&self) -> Option<u8> {
        self.option("sep")
            .or(self.option("delimiter"))
            .and_then(|s| s.bytes().next())
    }

    fn file_format(&self) -> Arc<dyn FileFormat> {
        match self.name.as_str() {
            "csv" => {
                let mut format = CsvFormat::default().with_has_header(self.header());
                if let Some(d) = self.delimiter() {
                    format = format.with_delimiter(d);
                }
                Arc::new(format)
            }
            "json" => Arc::new(JsonFormat::default()),
            _ => Arc::new(ParquetFormat::default()),
        }
    }

    fn extension(&self) -> String {
        format!(".{}", self.name)
    }

    /// Writes `df` as files under the directory `dir`.
    async fn write(&self, df: DataFrame, dir: &str, partition_by: Vec<String>) -> Result<()> {
        let dir = if dir.ends_with('/') {
            dir.to_string()
        } else {
            format!("{dir}/")
        };
        let options = DataFrameWriteOptions::new()
            .with_single_file_output(false)
            .with_partition_by(partition_by);
        match self.name.as_str() {
            "csv" => {
                let mut csv = CsvOptions::default().with_has_header(self.header());
                if let Some(d) = self.delimiter() {
                    csv = csv.with_delimiter(d);
                }
                if let Some(n) = self.option("nullvalue") {
                    csv.null_value = Some(n.to_string());
                }
                df.write_csv(&dir, options, Some(csv)).await?;
            }
            "json" => {
                df.write_json(&dir, options, Some(JsonOptions::default()))
                    .await?;
            }
            _ => {
                let mut parquet = TableParquetOptions::default();
                if let Some(c) = self.option("compression") {
                    parquet.global.compression = Some(c.to_ascii_lowercase().parse()?);
                }
                df.write_parquet(&dir, options, Some(parquet)).await?;
            }
        }
        Ok(())
    }
}

/// A local path, or `None` for an object store URL, whose files this server cannot list.
fn local_path(path: &str) -> Option<PathBuf> {
    match path.strip_prefix("file://") {
        Some(p) => Some(PathBuf::from(p)),
        None if !path.contains("://") => Some(PathBuf::from(path)),
        None => None,
    }
}

fn exists(path: &str) -> bool {
    local_path(path).is_some_and(|p| p.exists())
}

fn remove(path: &str) -> Result<()> {
    if let Some(p) = local_path(path) {
        if p.is_dir() {
            std::fs::remove_dir_all(&p)?;
        } else if p.exists() {
            std::fs::remove_file(&p)?;
        }
    }
    Ok(())
}

impl Planner {
    async fn input_frame(&mut self, input: &super::proto::Relation) -> Result<DataFrame> {
        let plan = self.relation(input).await?;
        Ok(DataFrame::new(self.ctx.state(), plan))
    }

    /// `df.write...save(path)`, `saveAsTable` and `insertInto`.
    pub(super) async fn write(&mut self, w: &WriteOperation, warehouse: &str) -> Result<()> {
        let df = self.input_frame(required(&w.input, "write input")?).await?;
        let format = Format::new(w.source.as_deref(), &w.options)?;
        let mode = SaveMode::try_from(w.mode).unwrap_or(SaveMode::Unspecified);
        let path = w.options.get("path").cloned();
        match &w.save_type {
            Some(SaveType::Path(path)) => {
                self.write_path(df, &format, path, mode, &w.partitioning_columns)
                    .await
            }
            None => match path {
                Some(path) => {
                    self.write_path(df, &format, &path, mode, &w.partitioning_columns)
                        .await
                }
                None => plan_err("'path' is not specified."),
            },
            Some(SaveType::Table(t)) => {
                let method = TableSaveMethod::try_from(t.save_method)
                    .unwrap_or(TableSaveMethod::SaveAsTable);
                if method == TableSaveMethod::InsertInto {
                    let overwrite = mode == SaveMode::Overwrite;
                    return self.insert_into(df, &t.table_name, overwrite, false).await;
                }
                let exists = self.ctx.table_exist(t.table_name.as_str())?;
                match (mode, exists) {
                    (SaveMode::Append, true) => {
                        self.insert_into(df, &t.table_name, false, true).await
                    }
                    (SaveMode::Ignore, true) => Ok(()),
                    (SaveMode::Overwrite, true) | (_, false) => {
                        self.create_managed_table(
                            df,
                            &t.table_name,
                            &format,
                            warehouse,
                            &w.partitioning_columns,
                        )
                        .await
                    }
                    (_, true) => already_exists(&t.table_name),
                }
            }
        }
    }

    async fn write_path(
        &mut self,
        df: DataFrame,
        format: &Format,
        path: &str,
        mode: SaveMode,
        partition_by: &[String],
    ) -> Result<()> {
        match mode {
            SaveMode::Append => {}
            SaveMode::Overwrite => remove(path)?,
            SaveMode::Ignore if exists(path) => return Ok(()),
            _ if exists(path) => {
                return plan_err(format!(
                    "[PATH_ALREADY_EXISTS] Path {path} already exists. Set mode as \
                     \"overwrite\" to overwrite the existing path."
                ))
            }
            _ => {}
        }
        format.write(df, path, partition_by.to_vec()).await
    }

    /// `df.writeTo(table)`, with its `create`, `replace`, `createOrReplace`, `append`,
    /// `overwrite` and `overwritePartitions`.
    pub(super) async fn write_v2(&mut self, w: &WriteOperationV2, warehouse: &str) -> Result<()> {
        let df = self
            .input_frame(required(&w.input, "writeTo input")?)
            .await?;
        let format = Format::new(w.provider.as_deref(), &w.options)?;
        let mut partition_by = vec![];
        for e in &w.partitioning_columns {
            match self.expr(e, df.schema())? {
                Expr::Column(c) => partition_by.push(c.name),
                other => {
                    return Err(DataFusionError::NotImplemented(format!(
                        "Spark Connect: partitioning by {other}"
                    )))
                }
            }
        }
        let exists = self.ctx.table_exist(w.table_name.as_str())?;
        match Mode::try_from(w.mode).unwrap_or(Mode::Unspecified) {
            Mode::Create if exists => already_exists(&w.table_name),
            Mode::Replace if !exists => not_found(&w.table_name),
            Mode::Create | Mode::Replace | Mode::CreateOrReplace => {
                self.create_managed_table(df, &w.table_name, &format, warehouse, &partition_by)
                    .await
            }
            Mode::Append => self.insert_into(df, &w.table_name, false, true).await,
            Mode::Overwrite | Mode::OverwritePartitions => {
                if !exists {
                    return not_found(&w.table_name);
                }
                self.insert_into(df, &w.table_name, true, true).await
            }
            Mode::Unspecified => plan_err("writeTo without a mode"),
        }
    }

    /// Creates the managed table `name` from `df`, replacing a table of that name.
    async fn create_managed_table(
        &mut self,
        df: DataFrame,
        name: &str,
        format: &Format,
        warehouse: &str,
        partition_by: &[String],
    ) -> Result<()> {
        let reference = TableReference::from(name);
        if self.ctx.table_exist(reference.clone())? {
            self.ctx.deregister_table(reference.clone())?;
        }
        let dir = Path::new(warehouse).join(reference.table().to_ascii_lowercase());
        let dir = dir.to_string_lossy().to_string();
        remove(&dir)?;
        std::fs::create_dir_all(&dir)?;

        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        let mut file_fields = vec![];
        let mut partition_cols = vec![];
        for f in schema.fields() {
            if partition_by
                .iter()
                .any(|p| p.eq_ignore_ascii_case(f.name()))
            {
                partition_cols.push((f.name().clone(), f.data_type().clone()));
            } else {
                file_fields.push(Arc::clone(f));
            }
        }
        let listing = ListingOptions::new(format.file_format())
            .with_file_extension(format.extension())
            .with_table_partition_cols(partition_cols.clone());
        let url = ListingTableUrl::parse(format!("{dir}/"))?;
        let config = ListingTableConfig::new(url)
            .with_listing_options(listing)
            .with_schema(Arc::new(Schema::new(file_fields)));
        let table = ListingTable::try_new(config)?;
        self.ctx.register_table(reference, Arc::new(table))?;

        // A partitioned table has its partition columns last.
        let columns: Vec<Expr> = schema
            .fields()
            .iter()
            .filter(|f| !partition_cols.iter().any(|(n, _)| n == f.name()))
            .chain(
                partition_cols
                    .iter()
                    .filter_map(|(n, _)| schema.fields().iter().find(|f| f.name() == n)),
            )
            .map(|f| col(format!("\"{}\"", f.name())))
            .collect();
        let df = df.select(columns)?;
        df.write_table(name, DataFrameWriteOptions::new()).await?;
        Ok(())
    }

    /// Inserts `df` into the table `name`, by column name or, as `insertInto` does, by position.
    async fn insert_into(
        &mut self,
        df: DataFrame,
        name: &str,
        overwrite: bool,
        by_name: bool,
    ) -> Result<()> {
        let provider = self
            .ctx
            .table_provider(name)
            .await
            .map_err(|_| not_found::<()>(name).unwrap_err())?;
        let table_schema = provider.schema();
        let input = df.schema().clone();
        if input.fields().len() != table_schema.fields().len() {
            return plan_err(format!(
                "[INSERT_COLUMN_ARITY_MISMATCH] Cannot write to `{name}`: the table has {} \
                 columns, the data has {}.",
                table_schema.fields().len(),
                input.fields().len()
            ));
        }
        let mut columns = vec![];
        for (i, target) in table_schema.fields().iter().enumerate() {
            let (qualifier, source) = if by_name {
                input
                    .iter()
                    .find(|(_, f)| f.name().eq_ignore_ascii_case(target.name()))
                    .unwrap_or_else(|| input.qualified_field(i))
            } else {
                input.qualified_field(i)
            };
            let source_expr = Expr::Column(datafusion::common::Column::new(
                qualifier.cloned(),
                source.name(),
            ));
            let value = if source.data_type() == target.data_type() {
                source_expr
            } else {
                cast(source_expr, target.data_type().clone())
            };
            columns.push(value.alias(target.name()));
        }
        let df = df.select(columns)?;
        if overwrite {
            self.empty_table(&provider)?;
        }
        df.write_table(name, DataFrameWriteOptions::new()).await?;
        Ok(())
    }

    /// Deletes the files of a listing table, for an overwrite: DataFusion's listing tables only
    /// append.
    fn empty_table(&self, provider: &Arc<dyn datafusion::catalog::TableProvider>) -> Result<()> {
        let Some(listing) = provider.as_ref().downcast_ref::<ListingTable>() else {
            return Err(DataFusionError::NotImplemented(
                "Spark Connect: overwriting a table that is not a file table".into(),
            ));
        };
        for url in listing.table_paths() {
            let path = url.as_str();
            if let Some(dir) = local_path(path) {
                if dir.is_dir() {
                    std::fs::remove_dir_all(&dir)?;
                    std::fs::create_dir_all(&dir)?;
                }
            }
        }
        Ok(())
    }
}

fn already_exists<T>(name: &str) -> Result<T> {
    plan_err(format!(
        "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `{name}` because it already \
         exists."
    ))
}

fn not_found<T>(name: &str) -> Result<T> {
    plan_err(format!(
        "[TABLE_OR_VIEW_NOT_FOUND] The table or view `{name}` cannot be found."
    ))
}

/// Forgets the file listings, statistics and metadata the session cached, which a write makes
/// stale.
pub(super) fn clear_file_caches(ctx: &SessionContext) {
    let caches = &ctx.runtime_env().cache_manager;
    if let Some(c) = caches.get_list_files_cache() {
        c.clear();
    }
    if let Some(c) = caches.get_file_statistic_cache() {
        c.clear();
    }
    caches.get_file_metadata_cache().clear();
}

/// The directory managed tables are written to: `spark.sql.warehouse.dir`, or `spark-warehouse`
/// in the server's working directory, as in Spark.
pub(super) fn warehouse_dir(configured: Option<String>) -> String {
    let dir = configured.unwrap_or_else(|| "spark-warehouse".into());
    let dir = dir.strip_prefix("file:").unwrap_or(&dir).to_string();
    match std::path::absolute(&dir) {
        Ok(p) => p.to_string_lossy().to_string(),
        Err(_) => dir,
    }
}
