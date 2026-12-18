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
//! `spark.sql.warehouse.dir`, and it is registered with the session as a listing table of that
//! directory. Creating or replacing a table writes its files to a directory of their own first,
//! and moves it into place only once the write succeeds.
//!
//! Bucketing, clustering and sorting are ignored: they change how Spark lays out the files, not
//! what the table holds.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::{CsvOptions, JsonOptions, TableParquetOptions};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, TableReference};
use datafusion::dataframe::{DataFrame, DataFrameWriteOptions};
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::json::JsonFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::{source_as_provider, ViewTable};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{cast, Expr, LogicalPlan};
use datafusion::object_store::{ObjectStore, ObjectStoreExt};
use datafusion::prelude::SessionContext;
use futures::{StreamExt, TryStreamExt};

use super::catalog::not_found;
use super::config::SparkSettings;
use super::plan::{not_impl, plan_err, required, Planner};
use super::proto::write_operation::save_table::TableSaveMethod;
use super::proto::write_operation::SaveTable;
use super::proto::write_operation::{SaveMode, SaveType};
use super::proto::write_operation_v2::Mode;
use super::proto::{WriteOperation, WriteOperationV2};

/// A file format Spark writes, with the options given to the writer.
struct Format {
    name: String,
    options: HashMap<String, String>,
}

impl Format {
    fn new(name: String, options: &HashMap<String, String>) -> Result<Self> {
        if !matches!(name.as_str(), "parquet" | "csv" | "json") {
            return not_impl(format!("writing format {name:?}"));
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

/// A path's location, with the object store that holds it.
fn location(ctx: &SessionContext, path: &str) -> Result<(ListingTableUrl, Arc<dyn ObjectStore>)> {
    let url = ListingTableUrl::parse(path)?;
    let store = ctx.runtime_env().object_store(url.object_store())?;
    Ok((url, store))
}

/// Whether `path` is a file, or a directory with a file under it.
async fn exists(ctx: &SessionContext, path: &str) -> Result<bool> {
    let (url, store) = location(ctx, path)?;
    if store.head(url.prefix()).await.is_ok() {
        return Ok(true);
    }
    Ok(store
        .list(Some(url.prefix()))
        .next()
        .await
        .transpose()?
        .is_some())
}

/// Deletes the file `path`, or the files under the directory `path`.
async fn remove(ctx: &SessionContext, path: &str) -> Result<()> {
    let (url, store) = location(ctx, path)?;
    let files = store
        .list(Some(url.prefix()))
        .map_ok(|o| o.location)
        .boxed();
    store.delete_stream(files).try_collect::<Vec<_>>().await?;
    if store.head(url.prefix()).await.is_ok() {
        store.delete(url.prefix()).await?;
    }
    Ok(())
}

/// The URLs of the files and directories that `plan` reads.
fn read_urls(plan: &LogicalPlan, urls: &mut Vec<String>) -> Result<()> {
    plan.apply_with_subqueries(|p| {
        if let LogicalPlan::TableScan(scan) = p {
            if let Ok(provider) = source_as_provider(&scan.source) {
                if let Some(t) = provider.as_ref().downcast_ref::<ListingTable>() {
                    urls.extend(t.table_paths().iter().map(|u| u.as_str().to_string()));
                } else if let Some(v) = provider.as_ref().downcast_ref::<ViewTable>() {
                    read_urls(v.logical_plan(), urls)?;
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// Whether `df` reads a file at or under `url`, or a directory that holds `url`.
fn reads_from(df: &DataFrame, url: &str) -> Result<bool> {
    let dir = |u: &str| format!("{}/", u.trim_end_matches('/'));
    let target = dir(url);
    let mut urls = vec![];
    read_urls(df.logical_plan(), &mut urls)?;
    Ok(urls
        .iter()
        .map(|u| dir(u))
        .any(|u| u.starts_with(&target) || target.starts_with(&u)))
}

fn overwrite_read_path<T>() -> Result<T> {
    plan_err(
        "[UNSUPPORTED_OVERWRITE.PATH] Can't overwrite the target that is also being read from.",
    )
}

impl Planner {
    async fn input_frame(&mut self, input: &super::proto::Relation) -> Result<DataFrame> {
        let plan = self.relation(input).await?;
        Ok(DataFrame::new(self.ctx.state(), plan))
    }

    /// `df.write...save(path)`, `saveAsTable` and `insertInto`.
    pub(super) async fn write(&mut self, w: &WriteOperation) -> Result<()> {
        let df = self.input_frame(required(&w.input, "write input")?).await?;
        let format = Format::new(
            SparkSettings::source_format(&self.state, w.source.as_deref()),
            &w.options,
        )?;
        let mode = SaveMode::try_from(w.mode).unwrap_or(SaveMode::Unspecified);
        let path = match &w.save_type {
            Some(SaveType::Table(t)) => return self.save_table(df, t, &format, mode, w).await,
            Some(SaveType::Path(path)) => Some(path),
            None => w.options.get("path"),
        };
        let Some(path) = path else {
            return plan_err("'path' is not specified.");
        };
        self.write_path(df, &format, path, mode, &w.partitioning_columns)
            .await
    }

    /// `saveAsTable` and `insertInto`.
    async fn save_table(
        &mut self,
        df: DataFrame,
        t: &SaveTable,
        format: &Format,
        mode: SaveMode,
        w: &WriteOperation,
    ) -> Result<()> {
        let method =
            TableSaveMethod::try_from(t.save_method).unwrap_or(TableSaveMethod::SaveAsTable);
        if method == TableSaveMethod::InsertInto {
            let overwrite = mode == SaveMode::Overwrite;
            return self.insert_into(df, &t.table_name, overwrite, false).await;
        }
        match (mode, self.ctx.table_exist(t.table_name.as_str())?) {
            (SaveMode::Append, true) => self.insert_into(df, &t.table_name, false, true).await,
            (SaveMode::Ignore, true) => Ok(()),
            (SaveMode::Overwrite, true) | (_, false) => {
                self.create_managed_table(df, &t.table_name, format, &w.partitioning_columns)
                    .await
            }
            (_, true) => already_exists(&t.table_name),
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
            SaveMode::Overwrite => {
                if reads_from(&df, ListingTableUrl::parse(path)?.as_str())? {
                    return overwrite_read_path();
                }
                remove(&self.ctx, path).await?;
            }
            SaveMode::Ignore => {
                if exists(&self.ctx, path).await? {
                    return Ok(());
                }
            }
            SaveMode::ErrorIfExists | SaveMode::Unspecified => {
                if exists(&self.ctx, path).await? {
                    return plan_err(format!(
                        "[PATH_ALREADY_EXISTS] Path {path} already exists. Set mode as \
                         \"overwrite\" to overwrite the existing path."
                    ));
                }
            }
        }
        format.write(df, path, partition_by.to_vec()).await
    }

    /// `df.writeTo(table)`, with its `create`, `replace`, `createOrReplace`, `append`,
    /// `overwrite` and `overwritePartitions`.
    pub(super) async fn write_v2(&mut self, w: &WriteOperationV2) -> Result<()> {
        let df = self
            .input_frame(required(&w.input, "writeTo input")?)
            .await?;
        let format = Format::new(
            SparkSettings::source_format(&self.state, w.provider.as_deref()),
            &w.options,
        )?;
        let mut partition_by = vec![];
        for e in &w.partitioning_columns {
            match self.expr(e, df.schema())? {
                Expr::Column(c) => partition_by.push(c.name),
                other => return not_impl(format!("partitioning by {other}")),
            }
        }
        let exists = self.ctx.table_exist(w.table_name.as_str())?;
        match Mode::try_from(w.mode).unwrap_or(Mode::Unspecified) {
            Mode::Create if exists => already_exists(&w.table_name),
            Mode::Replace if !exists => Err(not_found("table", &w.table_name)),
            Mode::Create | Mode::Replace | Mode::CreateOrReplace => {
                self.create_managed_table(df, &w.table_name, &format, &partition_by)
                    .await
            }
            Mode::Append => self.insert_into(df, &w.table_name, false, true).await,
            Mode::Overwrite | Mode::OverwritePartitions => {
                if !exists {
                    return Err(not_found("table", &w.table_name));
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
        partition_by: &[String],
    ) -> Result<()> {
        let reference = TableReference::from(name);
        let warehouse = warehouse_dir(SparkSettings::get(&self.state, "spark.sql.warehouse.dir"));
        let dir = Path::new(&warehouse).join(reference.table().to_ascii_lowercase());
        // Written beside the table's directory, so that `df` can read the table it replaces.
        let staging = PathBuf::from(format!(
            "{}.writing-{}",
            dir.display(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&staging)?;
        let schema = df.schema().as_arrow().clone();
        let written = format
            .write(df, &staging.to_string_lossy(), partition_by.to_vec())
            .await;
        if let Err(e) = written {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(e);
        }

        self.ctx.deregister_table(reference.clone())?;
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::rename(&staging, &dir)?;

        // The files hold the columns that are not partition columns, which the table puts last.
        let (partitions, files): (Vec<_>, Vec<_>) = schema.fields().iter().partition(|f| {
            partition_by
                .iter()
                .any(|p| p.eq_ignore_ascii_case(f.name()))
        });
        let partition_cols = partitions
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect();
        let listing = ListingOptions::new(format.file_format())
            .with_file_extension(format.extension())
            .with_table_partition_cols(partition_cols);
        let url = ListingTableUrl::parse(format!("{}/", dir.display()))?;
        let config = ListingTableConfig::new(url)
            .with_listing_options(listing)
            .with_schema(Arc::new(Schema::new(
                files.into_iter().cloned().collect::<Vec<_>>(),
            )));
        self.ctx
            .register_table(reference, Arc::new(ListingTable::try_new(config)?))?;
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
            .map_err(|_| not_found("table", name))?;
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
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA] Cannot write \
                             incompatible data for the table `{name}`: Cannot find data for the \
                             output column `{}`.",
                            target.name()
                        ))
                    })?
            } else {
                input.qualified_field(i)
            };
            let source_expr = Expr::Column(Column::from((qualifier, source)));
            let value = if source.data_type() == target.data_type() {
                source_expr
            } else {
                cast(source_expr, target.data_type().clone())
            };
            columns.push(value.alias(target.name()));
        }
        let df = df.select(columns)?;
        if overwrite {
            let Some(table) = provider.as_ref().downcast_ref::<ListingTable>() else {
                return not_impl("overwriting a table that is not a file table");
            };
            for url in table.table_paths() {
                if reads_from(&df, url.as_str())? {
                    return plan_err(format!(
                        "[UNSUPPORTED_OVERWRITE.TABLE] Can't overwrite the target that is also \
                         being read from. The table is `{name}`."
                    ));
                }
            }
            // DataFusion's listing tables only append.
            for url in table.table_paths() {
                remove(&self.ctx, url.as_str()).await?;
            }
        }
        df.write_table(name, DataFrameWriteOptions::new()).await?;
        Ok(())
    }
}

fn already_exists<T>(name: &str) -> Result<T> {
    plan_err(format!(
        "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `{name}` because it already \
         exists."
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
fn warehouse_dir(configured: Option<String>) -> String {
    let dir = configured.unwrap_or_else(|| "spark-warehouse".into());
    let dir = dir.strip_prefix("file:").unwrap_or(&dir).to_string();
    match std::path::absolute(&dir) {
        Ok(p) => p.to_string_lossy().to_string(),
        Err(_) => dir,
    }
}
