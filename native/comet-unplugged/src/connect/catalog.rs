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

//! Spark's `Catalog` API on the session's DataFusion catalogs. Spark's databases are DataFusion's
//! schemas. Views are reported as Spark's temporary views, the other tables as external tables.
//! Nothing is cached, so the caching calls do nothing. Refreshing a table or a path forgets the
//! file listings the session cached.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, ListBuilder, RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::TableReference;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{EmptyRelation, LogicalPlan};

use super::plan::{batches_plan, Planner};
use super::proto::catalog::CatType;
use super::proto::{self};
use super::types::{catalog_string, client_type};

/// One column of a catalog result.
enum Col {
    Str(&'static str, Vec<Option<String>>),
    Bool(&'static str, Vec<bool>),
    StrList(&'static str, Vec<Option<Vec<String>>>),
}

fn rows(columns: Vec<Col>) -> Result<LogicalPlan> {
    let mut fields = vec![];
    let mut arrays: Vec<ArrayRef> = vec![];
    for c in columns {
        match c {
            Col::Str(name, values) => {
                fields.push(Field::new(name, DataType::Utf8, true));
                arrays.push(Arc::new(StringArray::from(values)));
            }
            Col::Bool(name, values) => {
                fields.push(Field::new(name, DataType::Boolean, false));
                arrays.push(Arc::new(BooleanArray::from(values)));
            }
            Col::StrList(name, values) => {
                let mut builder = ListBuilder::new(StringBuilder::new());
                for v in values {
                    match v {
                        Some(items) => {
                            for item in items {
                                builder.values().append_value(item);
                            }
                            builder.append(true);
                        }
                        None => builder.append(false),
                    }
                }
                let array = builder.finish();
                fields.push(Field::new(name, array.data_type().clone(), true));
                arrays.push(Arc::new(array));
            }
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
    batches_plan(schema, &[batch])
}

fn one_bool(name: &'static str, value: bool) -> Result<LogicalPlan> {
    rows(vec![Col::Bool(name, vec![value])])
}

fn one_str(name: &'static str, value: String) -> Result<LogicalPlan> {
    rows(vec![Col::Str(name, vec![Some(value)])])
}

fn nothing() -> LogicalPlan {
    LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::new(datafusion::common::DFSchema::empty()),
    })
}

/// Spark's catalog patterns: `*` matches any characters, `|` separates alternatives, case ignored.
fn matches(pattern: Option<&str>, name: &str) -> bool {
    let Some(pattern) = pattern else {
        return true;
    };
    fn glob(p: &[char], s: &[char]) -> bool {
        match p.split_first() {
            None => s.is_empty(),
            Some(('*', rest)) => (0..=s.len()).any(|i| glob(rest, &s[i..])),
            Some((c, rest)) => s
                .split_first()
                .is_some_and(|(d, srest)| c.eq_ignore_ascii_case(d) && glob(rest, srest)),
        }
    }
    let name: Vec<char> = name.chars().collect();
    pattern.split('|').any(|alt| {
        let alt: Vec<char> = alt.trim().chars().collect();
        glob(&alt, &name)
    })
}

pub(super) fn not_found(kind: &str, name: &str) -> DataFusionError {
    let class = if kind == "table" {
        "TABLE_OR_VIEW_NOT_FOUND"
    } else if kind == "database" {
        "SCHEMA_NOT_FOUND"
    } else {
        "UNRESOLVED_ROUTINE"
    };
    DataFusionError::Plan(format!("[{class}] The {kind} `{name}` cannot be found."))
}

struct TableInfo {
    name: String,
    catalog: Option<String>,
    namespace: Option<Vec<String>>,
    table_type: &'static str,
    temporary: bool,
}

impl Planner {
    fn current_catalog(&self) -> String {
        self.ctx
            .state()
            .config_options()
            .catalog
            .default_catalog
            .clone()
    }

    fn current_database(&self) -> String {
        self.ctx
            .state()
            .config_options()
            .catalog
            .default_schema
            .clone()
    }

    fn catalog_provider(&self) -> Result<Arc<dyn CatalogProvider>> {
        let name = self.current_catalog();
        self.ctx
            .catalog(&name)
            .ok_or_else(|| not_found("catalog", &name))
    }

    fn database(&self, name: &str) -> Result<Arc<dyn SchemaProvider>> {
        self.catalog_provider()?
            .schema(name)
            .ok_or_else(|| not_found("database", name))
    }

    fn table_ref(name: &str, db: Option<&str>) -> TableReference {
        match db {
            Some(db) => TableReference::partial(db, name),
            None => TableReference::from(name),
        }
    }

    async fn table_info(&self, db: &str, name: &str) -> Result<Option<TableInfo>> {
        let schema = self.database(db)?;
        let Some(table_type) = schema.table_type(name).await? else {
            return Ok(None);
        };
        let temporary = table_type != TableType::Base;
        Ok(Some(TableInfo {
            name: name.to_string(),
            catalog: (!temporary).then(|| self.current_catalog()),
            namespace: Some(if temporary {
                vec![]
            } else {
                vec![db.to_string()]
            }),
            table_type: if temporary { "TEMPORARY" } else { "EXTERNAL" },
            temporary,
        }))
    }

    fn tables_plan(tables: Vec<TableInfo>) -> Result<LogicalPlan> {
        rows(vec![
            Col::Str(
                "name",
                tables.iter().map(|t| Some(t.name.clone())).collect(),
            ),
            Col::Str(
                "catalog",
                tables.iter().map(|t| t.catalog.clone()).collect(),
            ),
            Col::StrList(
                "namespace",
                tables.iter().map(|t| t.namespace.clone()).collect(),
            ),
            Col::Str("description", tables.iter().map(|_| None).collect()),
            Col::Str(
                "tableType",
                tables
                    .iter()
                    .map(|t| Some(t.table_type.to_string()))
                    .collect(),
            ),
            Col::Bool("isTemporary", tables.iter().map(|t| t.temporary).collect()),
        ])
    }

    fn function_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .state
            .scalar_functions()
            .keys()
            .chain(self.state.aggregate_functions().keys())
            .chain(self.state.window_functions().keys())
            .cloned()
            .collect();
        names.sort();
        names.dedup();
        names
    }

    fn functions_plan(names: Vec<String>) -> Result<LogicalPlan> {
        let n = names.len();
        rows(vec![
            Col::Str("name", names.into_iter().map(Some).collect()),
            Col::Str("catalog", vec![None; n]),
            Col::StrList("namespace", vec![None; n]),
            Col::Str("description", vec![None; n]),
            Col::Str("className", vec![Some(String::new()); n]),
            Col::Bool("isTemporary", vec![true; n]),
        ])
    }

    fn databases_plan(&self, names: Vec<String>) -> Result<LogicalPlan> {
        let n = names.len();
        rows(vec![
            Col::Str("name", names.into_iter().map(Some).collect()),
            Col::Str("catalog", vec![Some(self.current_catalog()); n]),
            Col::Str("description", vec![None; n]),
            Col::Str("locationUri", vec![None; n]),
        ])
    }

    pub(super) async fn catalog(&mut self, c: &proto::Catalog) -> Result<LogicalPlan> {
        let Some(cat_type) = &c.cat_type else {
            return Err(DataFusionError::Plan(
                "catalog request without a type".into(),
            ));
        };
        match cat_type {
            CatType::CurrentCatalog(_) => one_str("currentCatalog", self.current_catalog()),
            CatType::SetCurrentCatalog(s) => {
                if self.ctx.catalog(&s.catalog_name).is_none() {
                    return Err(not_found("catalog", &s.catalog_name));
                }
                self.ctx
                    .state_ref()
                    .write()
                    .config_mut()
                    .options_mut()
                    .catalog
                    .default_catalog = s.catalog_name.clone();
                Ok(nothing())
            }
            CatType::ListCatalogs(l) => {
                let mut names: Vec<String> = self
                    .ctx
                    .catalog_names()
                    .into_iter()
                    .filter(|n| matches(l.pattern.as_deref(), n))
                    .collect();
                names.sort();
                let n = names.len();
                rows(vec![
                    Col::Str("name", names.into_iter().map(Some).collect()),
                    Col::Str("description", vec![None; n]),
                ])
            }
            CatType::CurrentDatabase(_) => one_str("currentDatabase", self.current_database()),
            CatType::SetCurrentDatabase(s) => {
                self.database(&s.db_name)?;
                self.ctx
                    .state_ref()
                    .write()
                    .config_mut()
                    .options_mut()
                    .catalog
                    .default_schema = s.db_name.clone();
                Ok(nothing())
            }
            CatType::ListDatabases(l) => {
                let mut names: Vec<String> = self
                    .catalog_provider()?
                    .schema_names()
                    .into_iter()
                    .filter(|n| matches(l.pattern.as_deref(), n))
                    .collect();
                names.sort();
                self.databases_plan(names)
            }
            CatType::GetDatabase(g) => {
                self.database(&g.db_name)?;
                self.databases_plan(vec![g.db_name.clone()])
            }
            CatType::DatabaseExists(d) => one_bool(
                "databaseExists",
                self.catalog_provider()?.schema(&d.db_name).is_some(),
            ),
            CatType::ListTables(l) => {
                let db = l.db_name.clone().unwrap_or_else(|| self.current_database());
                let mut names = self.database(&db)?.table_names();
                names.sort();
                let mut tables = vec![];
                for name in names {
                    if matches(l.pattern.as_deref(), &name) {
                        tables.extend(self.table_info(&db, &name).await?);
                    }
                }
                Self::tables_plan(tables)
            }
            CatType::GetTable(g) => {
                let reference = Self::table_ref(&g.table_name, g.db_name.as_deref());
                let db = reference
                    .schema()
                    .map(str::to_string)
                    .unwrap_or_else(|| self.current_database());
                match self.table_info(&db, reference.table()).await? {
                    Some(info) => Self::tables_plan(vec![info]),
                    None => Err(not_found("table", &g.table_name)),
                }
            }
            CatType::TableExists(t) => {
                let reference = Self::table_ref(&t.table_name, t.db_name.as_deref());
                one_bool(
                    "tableExists",
                    self.ctx.table_exist(reference).unwrap_or(false),
                )
            }
            CatType::ListColumns(l) => {
                let reference = Self::table_ref(&l.table_name, l.db_name.as_deref());
                let provider = self
                    .ctx
                    .table_provider(reference)
                    .await
                    .map_err(|_| not_found("table", &l.table_name))?;
                let schema = provider.schema();
                let n = schema.fields().len();
                rows(vec![
                    Col::Str(
                        "name",
                        schema
                            .fields()
                            .iter()
                            .map(|f| Some(f.name().clone()))
                            .collect(),
                    ),
                    Col::Str("description", vec![None; n]),
                    Col::Str(
                        "dataType",
                        schema
                            .fields()
                            .iter()
                            .map(|f| Some(catalog_string(&client_type(f.data_type(), "UTC"))))
                            .collect(),
                    ),
                    Col::Bool(
                        "nullable",
                        schema.fields().iter().map(|f| f.is_nullable()).collect(),
                    ),
                    Col::Bool("isPartition", vec![false; n]),
                    Col::Bool("isBucket", vec![false; n]),
                    Col::Bool("isCluster", vec![false; n]),
                ])
            }
            CatType::ListFunctions(l) => Self::functions_plan(
                self.function_names()
                    .into_iter()
                    .filter(|n| matches(l.pattern.as_deref(), n))
                    .collect(),
            ),
            CatType::FunctionExists(f) => {
                let name = f.function_name.to_ascii_lowercase();
                one_bool("functionExists", self.function_names().contains(&name))
            }
            CatType::GetFunction(f) => {
                let name = f.function_name.to_ascii_lowercase();
                if !self.function_names().contains(&name) {
                    return Err(not_found("function", &f.function_name));
                }
                Self::functions_plan(vec![name])
            }
            CatType::DropTempView(d) => {
                let reference = TableReference::from(d.view_name.as_str());
                let is_view = match self.ctx.table_provider(reference.clone()).await {
                    Ok(p) => p.table_type() != TableType::Base,
                    Err(_) => false,
                };
                if is_view {
                    self.ctx.deregister_table(reference)?;
                }
                one_bool("dropTempView", is_view)
            }
            CatType::DropGlobalTempView(_) => one_bool("dropGlobalTempView", false),
            CatType::IsCached(_) => one_bool("isCached", false),
            CatType::CacheTable(_)
            | CatType::UncacheTable(_)
            | CatType::ClearCache(_)
            | CatType::RecoverPartitions(_) => Ok(nothing()),
            CatType::RefreshTable(_) | CatType::RefreshByPath(_) => {
                super::write::clear_file_caches(&self.ctx);
                Ok(nothing())
            }
            CatType::CreateTable(t) => {
                self.create_table(
                    &t.table_name,
                    t.path.as_deref(),
                    t.source.as_deref(),
                    t.schema.is_some(),
                    &t.options,
                )
                .await
            }
            CatType::CreateExternalTable(t) => {
                self.create_table(
                    &t.table_name,
                    t.path.as_deref(),
                    t.source.as_deref(),
                    t.schema.is_some(),
                    &t.options,
                )
                .await
            }
        }
    }

    /// Registers the files at `path` as a table, as `CREATE EXTERNAL TABLE` does.
    async fn create_table(
        &self,
        name: &str,
        path: Option<&str>,
        source: Option<&str>,
        has_schema: bool,
        options: &std::collections::HashMap<String, String>,
    ) -> Result<LogicalPlan> {
        let Some(path) = path else {
            return Err(DataFusionError::NotImplemented(
                "Spark Connect: a table without a path is not supported".into(),
            ));
        };
        if has_schema {
            return Err(DataFusionError::NotImplemented(
                "Spark Connect: a table with a schema is not supported".into(),
            ));
        }
        let format =
            super::config::SparkSettings::source_format(&self.state, source).to_ascii_uppercase();
        let mut opts = vec![];
        for (k, v) in options {
            let key = match k.to_ascii_lowercase().as_str() {
                "header" => "format.has_header",
                "sep" | "delimiter" => "format.delimiter",
                _ => continue,
            };
            opts.push(format!("'{key}' '{}'", v.replace('\'', "''")));
        }
        let options = if opts.is_empty() {
            String::new()
        } else {
            format!(" OPTIONS ({})", opts.join(", "))
        };
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let sql = format!(
            "CREATE EXTERNAL TABLE {quoted} STORED AS {format} LOCATION '{}'{options}",
            path.replace('\'', "''")
        );
        self.ctx.sql(&sql).await?.collect().await?;
        Ok(self.ctx.table(name).await?.into_unoptimized_plan())
    }
}

#[cfg(test)]
mod tests {
    use super::matches;

    #[test]
    fn matches_spark_patterns() {
        assert!(matches(None, "t"));
        assert!(matches(Some("t*"), "Tab"));
        assert!(matches(Some("x|tab"), "tab"));
        assert!(!matches(Some("t?b"), "tab"));
        assert!(!matches(Some("a*"), "tab"));
    }
}
