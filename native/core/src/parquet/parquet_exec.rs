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

use crate::execution::operators::ExecutionError;
use crate::parquet::eager_page_index_reader_factory::{EagerPageIndexReaderFactory, ScanIoSource};
use crate::parquet::encryption_support::{CometEncryptionConfig, ENCRYPTION_FACTORY_ID};
use crate::parquet::file_error_context::ParquetErrorContext;
use crate::parquet::metadata_cache::store_metadata_cache;
use crate::parquet::name_fold::fold_schema_names;
use crate::parquet::parquet_support::{
    object_store_authority, ObjectStoreBackend, SparkParquetOptions,
};
use crate::parquet::schema_adapter::SparkPhysicalExprAdapterFactory;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::parquet_config::DFTimeUnit;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::{ParquetOptions, TableParquetOptions};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, FileSource, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    in_list, BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, Literal,
};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use datafusion_comet_spark_expr::jvm_udf::JvmScalarUdfExpr;
use datafusion_comet_spark_expr::{Cast, EvalMode, SparkCastOptions};
use datafusion_datasource::TableSchema;
use parquet::variant::VariantType;
use std::collections::HashMap;
use std::sync::Arc;

#[cfg(test)]
mod variant_tests;

/// Footer/page-index prefetch size for metadata reads, same as DataFusion's default. Shared
/// with the Delta DV path so its cache-populating footer fetch issues the identical read the
/// scan would.
pub(crate) const METADATA_SIZE_HINT: usize = 512 * 1024;

/// Native Parquet scan options that are not DataFusion options.
/// `prepare_datafusion_session_context` attaches them to each plan's `SessionConfig` from the
/// plan's Comet configs, and every scan the plan builds reads them there. A session without them
/// scans with every option off.
#[derive(Debug)]
pub(crate) struct CometParquetScanOptions {
    /// Load the next file's footer and page index while the current file is read
    /// (`spark.comet.parquet.prefetchNextFileMetadata.enabled`).
    pub prefetch_next_file_metadata: bool,
}

/// Keep top-level Spark string fields as binary while arrow-rs decodes Parquet. arrow-rs only
/// validates UTF-8 for columns annotated as strings, so decoding an unannotated BINARY column that
/// `spark.sql.parquet.binaryAsString=true` types as a string straight into Arrow Utf8 would admit
/// invalid UTF-8. A projection added at the scan boundary converts the binary arrays to valid Utf8
/// with Spark-compatible replacement semantics.
fn binary_as_string_read_schema(schema: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(binary_as_string_read_field)
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

/// The field `binary_as_string_read_schema` reads a top-level `field` as. Spark's StringType is
/// Arrow Utf8.
fn binary_as_string_read_field(field: &FieldRef) -> FieldRef {
    if is_binary_as_string_read(field.data_type()) {
        Arc::new(field.as_ref().clone().with_data_type(DataType::Binary))
    } else {
        Arc::clone(field)
    }
}

/// Whether `binary_as_string_read_schema` reads a top-level field of `data_type` as Binary.
fn is_binary_as_string_read(data_type: &DataType) -> bool {
    data_type == &DataType::Utf8
}

/// Whether `column`, bound against the required columns followed by the partition columns the
/// way the planner binds data filters, is a string column that `binary_as_string_read_schema`
/// reads as Binary.
fn reads_binary(column: &Column, required_schema: &Schema) -> bool {
    column.index() < required_schema.fields().len()
        && is_binary_as_string_read(required_schema.field(column.index()).data_type())
}

/// Rewrites a data filter for a scan that reads string columns as Binary (see
/// `binary_as_string_read_schema`). The planner types the filter against the Utf8 output, so each
/// reference to such a column has to change.
///
/// The scan decodes each such column with replacement: a valid value decodes to itself, and an
/// invalid one to a string containing U+FFFD. So for a literal without U+FFFD, `s = 'lit'` on the
/// decoded string holds exactly when `s = X'<bytes of lit>'` holds on the raw bytes, and the same
/// goes for `IN`. `IS [NOT] NULL` holds on both, because decoding keeps nulls. Those compare the
/// column itself, so a file that doesn't annotate it as a string can still prune on them.
///
/// Every other reference becomes `decode(s)`, the expression the scan's projection outputs, so
/// the filter keeps its meaning. A range has to compare decoded values because decoding can
/// reorder them: `"a\x80"` sorts below `"aé"` as bytes, but `"a\u{FFFD}"` sorts above it. For a
/// file that annotates the column as a string, `SparkPhysicalExprAdapter` reduces `decode(s)` to
/// the column, and the filter prunes as it does with the setting off. For other files it is
/// opaque to pruning and only filters rows.
fn binary_as_string_pushdown_filter(
    filter: Arc<dyn PhysicalExpr>,
    required_schema: &Schema,
    filter_read_schema: &Schema,
    parquet_options: &SparkParquetOptions,
) -> Result<Arc<dyn PhysicalExpr>, ExecutionError> {
    let reads_binary = |expr: &Arc<dyn PhysicalExpr>| {
        expr.downcast_ref::<Column>()
            .is_some_and(|column| reads_binary(column, required_schema))
    };
    // Don't descend into a rewritten node: the column beneath it is already read as intended.
    let done = |expr: Arc<dyn PhysicalExpr>| Transformed::new(expr, true, TreeNodeRecursion::Jump);

    let rewritten = filter.transform_down(|expr| {
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            if binary.op() == &Operator::Eq {
                let (left, right) = (binary.left(), binary.right());
                if reads_binary(left) {
                    if let Some(literal) = binary_literal(right) {
                        let eq = BinaryExpr::new(Arc::clone(left), Operator::Eq, literal);
                        return Ok(done(Arc::new(eq)));
                    }
                }
                if reads_binary(right) {
                    if let Some(literal) = binary_literal(left) {
                        let eq = BinaryExpr::new(literal, Operator::Eq, Arc::clone(right));
                        return Ok(done(Arc::new(eq)));
                    }
                }
            }
        } else if let Some(list) = expr.downcast_ref::<InListExpr>() {
            if !list.negated() && reads_binary(list.expr()) {
                if let Some(values) = list.list().iter().map(binary_literal).collect() {
                    let column = Arc::clone(list.expr());
                    return Ok(done(in_list(column, values, &false, filter_read_schema)?));
                }
            }
        } else if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
            if reads_binary(is_null.arg()) {
                return Ok(done(expr));
            }
        } else if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
            if reads_binary(is_not_null.arg()) {
                return Ok(done(expr));
            }
        } else if reads_binary(&expr) {
            return Ok(done(spark_read_cast(
                expr,
                &DataType::Utf8,
                parquet_options,
            )));
        }
        Ok(Transformed::no(expr))
    })?;
    Ok(rewritten.data)
}

/// The Spark cast a Parquet read applies to turn `child` into `data_type`.
fn spark_read_cast(
    child: Arc<dyn PhysicalExpr>,
    data_type: &DataType,
    parquet_options: &SparkParquetOptions,
) -> Arc<dyn PhysicalExpr> {
    let mut cast_options =
        SparkCastOptions::new(parquet_options.eval_mode, &parquet_options.timezone);
    cast_options.allow_cast_unsigned_ints = parquet_options.allow_cast_unsigned_ints;
    cast_options.is_adapting_schema = true;
    Arc::new(Cast::new(
        child,
        data_type.clone(),
        cast_options,
        None,
        None,
    ))
}

/// `expr` as a Binary literal holding the same bytes, if it is a string literal without U+FFFD.
fn binary_literal(expr: &Arc<dyn PhysicalExpr>) -> Option<Arc<dyn PhysicalExpr>> {
    match expr.downcast_ref::<Literal>()?.value() {
        ScalarValue::Utf8(Some(value)) if !value.contains(char::REPLACEMENT_CHARACTER) => {
            let bytes = value.as_bytes().to_vec();
            Some(Arc::new(Literal::new(ScalarValue::Binary(Some(bytes)))))
        }
        _ => None,
    }
}

fn binary_as_string_projection(
    read_schema: &SchemaRef,
    output_schema: &SchemaRef,
    projection: Option<&[usize]>,
    parquet_options: &SparkParquetOptions,
) -> ProjectionExprs {
    let indices: Vec<usize> = projection
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..read_schema.fields().len()).collect());

    ProjectionExprs::new(indices.into_iter().map(|index| {
        let read_field = read_schema.field(index);
        let output_field = output_schema.field(index);
        let child: Arc<dyn PhysicalExpr> = Arc::new(Column::new(read_field.name().as_str(), index));
        let expr = if read_field.data_type() == output_field.data_type() {
            child
        } else {
            spark_read_cast(child, output_field.data_type(), parquet_options)
        };
        ProjectionExpr::new(expr, output_field.name())
    }))
}

/// Initializes a DataSourceExec plan with a ParquetSource for Comet's native Parquet scan.
///
///   `required_schema`: Schema to be projected by the scan.
///
///   `data_schema`: Schema of the underlying data. It is optional and, if provided, is used
/// instead of `required_schema` to initialize the file scan
///
///   `partition_schema` and `partition_fields` are optional. If `partition_schema` is specified,
/// then `partition_fields` must also be specified
///
///   `object_store_url`: Url to read data from
///
///   `file_groups`: A collection of groups of `PartitionedFiles` that are to be read by the scan
///
///   `projection_vector`: A vector of the indexes in the schema of the fields to be projected
///
///   `data_filters`: Any predicate that must be applied to the data returned by the scan. An empty
/// `Vec` means Spark supplied filters that Comet could not serialize. If specified, then
/// `data_schema` must also be specified.
#[allow(clippy::too_many_arguments)]
pub(crate) fn init_datasource_exec(
    required_schema: SchemaRef,
    data_schema: Option<SchemaRef>,
    partition_schema: Option<SchemaRef>,
    object_store_url: ObjectStoreUrl,
    object_store_backend: ObjectStoreBackend,
    file_groups: Vec<Vec<PartitionedFile>>,
    projection_vector: Option<Vec<usize>>,
    data_filters: Option<Vec<Arc<dyn PhysicalExpr>>>,
    default_values: Option<HashMap<Column, ScalarValue>>,
    session_timezone: &str,
    case_sensitive: bool,
    return_null_struct_if_all_fields_missing: bool,
    allow_type_promotion: bool,
    allow_timestamp_ltz_to_ntz: bool,
    binary_as_string: bool,
    session_ctx: &Arc<SessionContext>,
    encryption_enabled: bool,
    use_field_id: bool,
    require_field_ids: bool,
    rebase_from_file_metadata: bool,
    datetime_rebase_mode_in_read: &str,
    int96_rebase_mode_in_read: &str,
) -> Result<Arc<DataSourceExec>, ExecutionError> {
    // Computed once and reused below for `try_pushdown_filters`. `copied_config()` clones only
    // `SessionConfig` (an `Arc<ConfigOptions>` plus a small extensions map); `SessionContext::
    // state()` would clone the whole `SessionState`, including the function registries (~250+
    // UDFs) and optimizer rules, on every scan init.
    let session_config = session_ctx.copied_config();
    let (table_parquet_options, mut spark_parquet_options) = get_options(
        session_timezone,
        case_sensitive,
        return_null_struct_if_all_fields_missing,
        allow_type_promotion,
        allow_timestamp_ltz_to_ntz,
        &object_store_url,
        encryption_enabled,
        &session_config.options().execution.parquet,
    );
    spark_parquet_options.use_field_id = use_field_id;
    // Spark can discard filtered-out values before timestamp conversion using statistics,
    // dictionary, and row-level filters. Comet cannot mirror every pruning path, so applying
    // checked conversion in a filtered scan can fail on values Spark never reads. Preserve the
    // existing safe cast for filtered scans and use checked conversion only when every value is
    // necessarily read.
    spark_parquet_options.checked_timestamp_overflow = data_filters.is_none();
    spark_parquet_options.rebase_from_file_metadata = rebase_from_file_metadata;
    spark_parquet_options.datetime_rebase_mode_in_read = datetime_rebase_mode_in_read.to_string();
    spark_parquet_options.int96_rebase_mode_in_read = int96_rebase_mode_in_read.to_string();

    // Determine the schema and projection to use for ParquetSource.
    // When data_schema is provided, use it as the base schema so DataFusion knows the full
    // file schema. Compute a projection vector to select only the required columns.
    let (base_schema, projection) = match (&data_schema, &projection_vector) {
        (Some(schema), Some(proj)) => (Arc::clone(schema), Some(proj.clone())),
        (Some(schema), None) => {
            // Compute projection: map required_schema field names to data_schema indices.
            // This is needed for schema pruning when the data_schema has more columns than
            // the required_schema.
            // Fold the data and required field names once (the same JVM `toLowerCase(Locale.ROOT)`
            // fold the schema adapter uses), then match on the folded names so this plan-time
            // projection stays consistent with the adapter's case-insensitive remap.
            let data_folded = fold_schema_names(schema, case_sensitive)?;
            let required_folded = fold_schema_names(&required_schema, case_sensitive)?;
            let projection: Vec<usize> = required_folded
                .iter()
                .filter_map(|req| data_folded.iter().position(|d| d == req))
                .collect();
            // Only use data_schema + projection when all required fields were found by name.
            // When some fields can't be matched (e.g., Parquet field ID mapping where names
            // differ between required and data schemas), fall back to using required_schema
            // directly with no projection.
            if projection.len() == required_schema.fields().len() {
                (Arc::clone(schema), Some(projection))
            } else {
                (Arc::clone(&required_schema), None)
            }
        }
        _ => (Arc::clone(&required_schema), None),
    };

    // DataFusion's parquet opener skips the physical-expr adapter entirely when no predicate
    // is pushed down AND the logical and physical file schemas compare equal (the
    // `needs_rewrite` fast path in `opener/mod.rs`). A parquet file with no footer key-value
    // metadata -- exactly the non-Spark files whose rebase policy falls back to the session
    // read modes -- can produce a physical schema identical to the logical one, silently
    // bypassing the per-file rebase handling (which must refuse, or rebase, ancient values).
    // Stamp a marker into the logical file schema's metadata so that equality can never hold
    // for a rebase-enabled scan: parquet footers do not produce this key (Spark-written files
    // carry `org.apache.spark.*` pairs that already break equality, and a crafted file
    // embedding the marker via `ARROW:schema` merely degrades to the skip behavior). The
    // marker propagates into `DataSourceExec::schema()`'s schema-level metadata (TableSchema
    // copies it); that stays native-side only -- the JVM FFI export in `prepare_output` reads
    // per-FIELD metadata, never the schema-level map -- but a future consumer comparing this
    // scan's full `Schema` (metadata included) against an independently built one must expect
    // the key.
    let base_schema = if rebase_from_file_metadata {
        let mut metadata = base_schema.metadata().clone();
        metadata.insert(
            "comet.rebase_from_file_metadata".to_string(),
            "true".to_string(),
        );
        Arc::new(Schema::new_with_metadata(
            base_schema.fields().clone(),
            metadata,
        ))
    } else {
        base_schema
    };

    let partition_fields: Vec<FieldRef> = partition_schema
        .iter()
        .flat_map(|s| s.fields().iter())
        .map(|f| Arc::new(Field::new(f.name(), f.data_type().clone(), f.is_nullable())))
        .collect();
    let output_table_schema = TableSchema::builder(Arc::clone(&base_schema))
        .with_table_partition_cols(partition_fields.clone())
        .build();
    // A scan that projects no string column has nothing to read as Binary, so it keeps the
    // projection-indices path below.
    let binary_as_string = binary_as_string
        && required_schema
            .fields()
            .iter()
            .any(|field| is_binary_as_string_read(field.data_type()));
    let read_base_schema = if binary_as_string {
        binary_as_string_read_schema(&base_schema)
    } else {
        Arc::clone(&base_schema)
    };
    let table_schema = TableSchema::builder(read_base_schema)
        .with_table_partition_cols(partition_fields.clone())
        .build();

    let binary_projection = binary_as_string.then(|| {
        binary_as_string_projection(
            table_schema.table_schema(),
            output_table_schema.table_schema(),
            projection.as_deref(),
            &spark_parquet_options,
        )
    });

    let mut parquet_source = ParquetSource::new(table_schema)
        .with_table_parquet_options(table_parquet_options)
        .with_metadata_size_hint(METADATA_SIZE_HINT);

    let projects_variant = required_schema
        .fields()
        .iter()
        .any(|field| field.has_valid_extension_type::<VariantType>());
    if projects_variant && encryption_enabled {
        return Err(ExecutionError::GeneralError(
            "Projected Variant with Parquet encryption requires Spark fallback".to_string(),
        ));
    }
    if encryption_enabled {
        parquet_source = parquet_source.with_encryption_factory(
            session_ctx
                .runtime_env()
                .parquet_encryption_factory(ENCRYPTION_FACTORY_ID)?,
        );
    }

    // DataFusion's opener requests `PageIndexPolicy::Skip` on the initial metadata load and
    // defers loading the page index until row-group pruning shows it is still needed
    // (apache/datafusion#22857). That deferred load bypasses `FileMetadataCache` entirely, so on
    // a predicate that never resolves to fully-matched by row-group statistics alone (e.g. `IS
    // NOT NULL` on a column whose row groups don't carry `null_count` stats, as with TPC-DS
    // `store_sales`), the page index is re-fetched, uncached, on every open (comet#3978).
    // `EagerPageIndexReaderFactory` forces the page index to load on the first fetch and be
    // cached with the footer, at the cost of losing the skip's benefit when it would have
    // applied. Filed upstream as apache/datafusion#23978.
    //
    // Preserve bytes_scanned's existing requested data/Bloom-filter range accounting. Footer
    // and page-index reads through get_metadata bypass it, and coalescing may fetch extra bytes.
    // The scan I/O counters expose those gaps without changing task inputMetrics.bytesRead or
    // scan_efficiency_ratio, which continue to derive from bytes_scanned.
    let runtime_env = session_ctx.runtime_env();
    let store = runtime_env.object_store(&object_store_url)?;
    // One runtime serves every scan of a native plan, so the cache is keyed by store too.
    let metadata_cache = store_metadata_cache(&runtime_env, &object_store_url);
    //
    // A rebase-enabled scan also has the factory stamp each file's INT96 leaf ordinals into
    // its footer metadata (see `datetime_rebase.rs`), which is how the expression adapter
    // attributes timestamp columns to Spark's INT64 vs INT96 rebase specs.
    let scan_io_source = scan_io_source(object_store_backend);
    // Comet's scans read one file group, the only shape the prefetch handles. An encrypted scan
    // never prefetches, since a prefetch carries no decryption properties.
    let prefetch_files = match file_groups.as_slice() {
        [files]
            if !encryption_enabled
                && session_config
                    .get_extension::<CometParquetScanOptions>()
                    .is_some_and(|options| options.prefetch_next_file_metadata) =>
        {
            Some(files.as_slice())
        }
        _ => None,
    };
    let reader_factory = Arc::new(
        EagerPageIndexReaderFactory::new(
            store,
            metadata_cache,
            scan_io_source,
            parquet_source.metrics(),
        )
        .with_spark_variant_schema(projects_variant)
        .with_require_field_ids(require_field_ids)
        .with_int96_leaf_stamp(rebase_from_file_metadata)
        .with_conversion_check(
            Arc::clone(&required_schema),
            SparkParquetOptions {
                reject_fixed_binary_as_string: binary_as_string,
                ..spark_parquet_options.clone()
            },
            session_config.options().execution.parquet.pushdown_filters
                && data_filters
                    .as_ref()
                    .is_some_and(|filters| !filters.is_empty()),
        )
        .with_next_file_metadata_prefetch(prefetch_files),
    );
    parquet_source = parquet_source.with_parquet_file_reader_factory(reader_factory);

    // Route data filters through `try_pushdown_filters` rather than calling
    // `with_predicate` directly. This is the contract DataFusion's optimizer
    // uses, and it correctly classifies any filter ParquetSource cannot
    // evaluate as a `RowFilter` (e.g. virtual-column refs like Parquet
    // `row_number`) as `PushedDown::No`. The predicate still flows into
    // `source.predicate` for row-group / page-index / bloom-filter pruning
    // even when `datafusion.execution.parquet.pushdown_filters=false`; that
    // config only gates per-row `RowFilter` evaluation. We discard
    // `propagation.parent_pushdown_result` because Spark's Filter above the
    // scan re-evaluates every dataFilter, so No-classified filters stay
    // correct without us inserting a FilterExec here. That also makes it safe
    // to drop the filters that call into the JVM first; see `calls_jvm`.
    let data_filters = data_filters.map(|filters| {
        filters
            .into_iter()
            .filter(|filter| !calls_jvm(filter))
            .collect::<Vec<_>>()
    });
    // In binaryAsString mode the filters are typed against the Utf8 output schema, but the scan
    // reads the string columns as Binary. Rewrite the filters to read those columns as the scan
    // does. Filters on other columns are pushed as is.
    let data_filters = match data_filters {
        Some(filters) if binary_as_string => {
            // The planner binds data filters against the required columns followed by the
            // partition columns, so a column's index says which field it reads.
            let filter_read_schema = Schema::new(
                required_schema
                    .fields()
                    .iter()
                    .map(binary_as_string_read_field)
                    .chain(partition_fields.iter().cloned())
                    .collect::<Vec<_>>(),
            );
            let filters = filters.into_iter().map(|filter| {
                binary_as_string_pushdown_filter(
                    filter,
                    &required_schema,
                    &filter_read_schema,
                    &spark_parquet_options,
                )
            });
            Some(filters.collect::<Result<Vec<_>, _>>()?)
        }
        other => other,
    };
    let mut file_source: Arc<dyn FileSource> = match data_filters {
        Some(filters) if !filters.is_empty() => {
            let propagation =
                parquet_source.try_pushdown_filters(filters, session_config.options())?;
            // `updated_node` is `None` when every filter classified as `No`
            // (nothing pushable); keep the unmodified source in that case.
            propagation
                .updated_node
                .unwrap_or_else(|| Arc::new(parquet_source))
        }
        _ => Arc::new(parquet_source),
    };

    if let Some(binary_projection) = &binary_projection {
        file_source = file_source
            .try_pushdown_projection(binary_projection)?
            .ok_or_else(|| {
                ExecutionError::GeneralError(
                    "ParquetSource rejected binaryAsString projection pushdown".to_string(),
                )
            })?;
    }

    // Every native Parquet scan names the failing file in its per-file errors.
    let file_source = ParquetErrorContext::wrap(file_source);
    let expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(
        SparkPhysicalExprAdapterFactory::new(spark_parquet_options, default_values),
    );

    let file_groups = file_groups
        .iter()
        .map(|files| FileGroup::new(files.clone()))
        .collect();

    let mut file_scan_config_builder = FileScanConfigBuilder::new(object_store_url, file_source)
        .with_file_groups(file_groups)
        .with_expr_adapter(Some(expr_adapter_factory));

    if binary_projection.is_none() {
        if let Some(projection) = projection {
            file_scan_config_builder =
                file_scan_config_builder.with_projection_indices(Some(projection))?;
        }
    }

    let file_scan_config = file_scan_config_builder.build();

    let data_source_exec = Arc::new(DataSourceExec::new(Arc::new(file_scan_config)));

    Ok(data_source_exec)
}

/// Whether `expr` evaluates any part of itself in the JVM. Such a filter is kept out of the scan:
/// DataFusion's parquet `RowFilter` flattens an evaluation error to a string, which drops the Java
/// throwable a JVM UDF raises (e.g. a Spark `SparkIllegalArgumentException`) and surfaces it as a
/// generic `CometNativeException`. Spark's Filter above the scan evaluates the predicate anyway, and
/// a JVM call is opaque to row-group, page-index, and bloom-filter pruning, so nothing is lost.
fn calls_jvm(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|e| Ok(e.downcast_ref::<JvmScalarUdfExpr>().is_some()))
        .unwrap_or(true)
}

// Registration URLs use a reserved suffix to distinguish backend/configuration
// identities. Encryption must use the physical URI that Spark registered. Match
// the complete suffix, from the right, so custom Hadoop schemes are preserved.
fn physical_object_store_scheme(object_store_url: &ObjectStoreUrl) -> &str {
    let store_url: &url::Url = object_store_url.as_ref();
    let scheme = store_url.scheme();
    if let Some((physical_scheme, identity)) = scheme.rsplit_once("+comet-") {
        if let Some((hash, backend)) = identity.split_once('-') {
            if hash.len() == 16
                && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                && matches!(backend, "native" | "hdfs")
            {
                return physical_scheme;
            }
        }
    }
    scheme
}

fn scan_io_source(backend: ObjectStoreBackend) -> ScanIoSource {
    match backend {
        ObjectStoreBackend::Local => ScanIoSource::Local,
        ObjectStoreBackend::Remote => ScanIoSource::ObjectStore,
        ObjectStoreBackend::Other => ScanIoSource::OtherObjectStore,
    }
}

#[allow(clippy::too_many_arguments)]
fn get_options(
    session_timezone: &str,
    case_sensitive: bool,
    return_null_struct_if_all_fields_missing: bool,
    allow_type_promotion: bool,
    allow_timestamp_ltz_to_ntz: bool,
    object_store_url: &ObjectStoreUrl,
    encryption_enabled: bool,
    session_parquet_options: &ParquetOptions,
) -> (TableParquetOptions, SparkParquetOptions) {
    let mut table_parquet_options = TableParquetOptions::new();

    // Reader options that reach `ParquetSource`'s actual per-file execution path
    // (`ParquetMorselizer`, built from `table_parquet_options.global`) rather than only
    // `ParquetFormat::infer_schema`'s schema-inference path, which Comet never calls (Comet
    // always supplies its own schema, translated from Spark's catalog). Seeded from the
    // session so `spark.comet.datafusion.execution.parquet.*` (behind
    // `spark.comet.exec.respectDataFusionConfigs`) and `spark.comet.parquet.
    // rowFilterPushdown.enabled` actually take effect on the native scan (#4990); a fresh
    // `TableParquetOptions::new()` ignored the session entirely.
    //
    // Deliberately an allowlist, not `table_parquet_options.global = session_parquet_options.
    // clone()`: a new DataFusion reader option should be silently ignored here until someone
    // checks whether it is safe to pass through for Spark semantics (as `coerce_int96`/
    // `coerce_int96_tz` below are not), not silently active. Recheck this list against
    // `ParquetOptions` whenever the DataFusion dependency version changes.
    table_parquet_options.global.pushdown_filters = session_parquet_options.pushdown_filters;
    table_parquet_options.global.reorder_filters = session_parquet_options.reorder_filters;
    table_parquet_options.global.force_filter_selections =
        session_parquet_options.force_filter_selections;
    table_parquet_options.global.bloom_filter_on_read =
        session_parquet_options.bloom_filter_on_read;
    table_parquet_options.global.max_predicate_cache_size =
        session_parquet_options.max_predicate_cache_size;
    // Only gates whether the page index is used for row-group/page pruning
    // (datafusion's `enable_page_index` check around `page_pruning_predicate`). It does not
    // stop the index from being fetched: `EagerPageIndexReaderFactory` always forces
    // `PageIndexPolicy::Optional` on unencrypted files regardless of the requested policy, so
    // disabling this reduces pruning, not read I/O.
    table_parquet_options.global.enable_page_index = session_parquet_options.enable_page_index;
    table_parquet_options.global.pruning = session_parquet_options.pruning;

    // Hardcoded for Spark compatibility, not session-overridable.
    table_parquet_options.global.coerce_int96 = Some(DFTimeUnit::Microsecond);
    // INT96 columns encode UTC-adjusted instants; attaching the UTC timezone
    // preserves that signal at the Arrow level so the schema adapter can
    // distinguish INT96-derived TimestampLTZ from a true TimestampNTZ source
    // and apply the pre-Spark-4 SPARK-36182 rejection (#4219).
    table_parquet_options.global.coerce_int96_tz =
        Some("UTC".parse().expect("UTC is a valid time zone"));
    let mut spark_parquet_options = SparkParquetOptions::new(EvalMode::Legacy, session_timezone);
    spark_parquet_options.allow_cast_unsigned_ints = true;
    spark_parquet_options.case_sensitive = case_sensitive;
    spark_parquet_options.return_null_struct_if_all_fields_missing =
        return_null_struct_if_all_fields_missing;
    spark_parquet_options.allow_type_promotion = allow_type_promotion;
    spark_parquet_options.allow_timestamp_ltz_to_ntz = allow_timestamp_ltz_to_ntz;

    if encryption_enabled {
        let store_url: &url::Url = object_store_url.as_ref();
        table_parquet_options.crypto.configure_factory(
            ENCRYPTION_FACTORY_ID,
            &CometEncryptionConfig {
                uri_base: format!(
                    "{}://{}/",
                    physical_object_store_scheme(object_store_url),
                    object_store_authority(store_url),
                ),
            },
        );
    }

    (table_parquet_options, spark_parquet_options)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::parquet_support::{
        hash_object_store_configs, object_store_cache, prepare_object_store_with_configs,
        CometObjectStoreRegistry,
    };
    use arrow::array::{AsArray, BinaryArray, Date32Array, Int32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use bytes::Bytes;
    use datafusion::datasource::physical_plan::parquet::metadata::{
        CachedParquetMetaData, DFParquetMetadata,
    };
    use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
    use datafusion::execution::cache::cache_manager::CachedFileMetadataEntry;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, LikeExpr, Literal};
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::{displayable, ExecutionPlan};
    use datafusion::prelude::SessionConfig;
    use datafusion_comet_spark_expr::test_common::file_util::get_temp_filename;
    use futures::StreamExt;
    use object_store::memory::InMemory;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};
    use object_store::{ObjectStore, ObjectStoreExt};
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::arrow::ArrowWriter;
    use parquet::encryption::decrypt::{FileDecryptionProperties, KeyRetriever};
    use parquet::encryption::encrypt::FileEncryptionProperties;
    use parquet::file::metadata::{KeyValue, PageIndexPolicy, ParquetMetaDataReader};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use std::collections::BTreeMap;
    use std::fs::File;
    use std::time::Duration;

    #[test]
    fn calls_jvm_finds_a_nested_jvm_udf() {
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
        let udf: Arc<dyn PhysicalExpr> = Arc::new(JvmScalarUdfExpr::new(
            "org.example.Udf".to_string(),
            vec![Arc::clone(&column)],
            DataType::Int32,
            true,
            None,
            None,
            0,
            0,
        ));
        let literal: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int32(Some(1))));
        let nested: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(udf, Operator::Gt, Arc::clone(&literal)));
        let native: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(column, Operator::Gt, literal));

        assert!(calls_jvm(&nested));
        assert!(!calls_jvm(&native));
    }

    /// How many rows of a scan hold each decoded value of `s`.
    type DecodedCounts = BTreeMap<Option<String>, usize>;

    /// Writes three 500-row row groups with `a` counting from 0, 1,000 and 2,000, and `s` holding
    /// `values[i]` in every row of group `i` as `s_type`. A scan's values then show which groups a
    /// filter pruned.
    fn write_binary_as_string_fixture(
        s_type: DataType,
        values: [Option<&[u8]>; 3],
    ) -> PartitionedFile {
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("s", s_type.clone(), true),
        ]));
        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(500))
            .build();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&file_schema), Some(props)).unwrap();
        for (group, value) in values.into_iter().enumerate() {
            let start = group as i32 * 1_000;
            let s = arrow::compute::cast(&BinaryArray::from(vec![value; 500]), &s_type).unwrap();
            let a = Arc::new(Int32Array::from((start..start + 500).collect::<Vec<i32>>()));
            let batch = RecordBatch::try_new(Arc::clone(&file_schema), vec![a, s]).unwrap();
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        PartitionedFile::from_path(filename).unwrap()
    }

    fn binary_as_string_required_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("s", DataType::Utf8, true),
        ]))
    }

    /// A session whose scans evaluate pushed filters on every row when `row_filter` is set, and
    /// otherwise use them only to prune row groups.
    fn binary_as_string_session(row_filter: bool) -> Arc<SessionContext> {
        let mut config = SessionConfig::new();
        config.options_mut().execution.parquet.pushdown_filters = row_filter;
        Arc::new(SessionContext::new_with_config(config))
    }

    /// A scan of `files` with `binaryAsString` on, reading `s` as a string.
    fn binary_as_string_scan(
        files: Vec<PartitionedFile>,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        session_ctx: &Arc<SessionContext>,
    ) -> Arc<DataSourceExec> {
        let required_schema = binary_as_string_required_schema();
        init_datasource_exec(
            Arc::clone(&required_schema),
            Some(required_schema),
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![files],
            Some(vec![0, 1]),
            Some(filters),
            None,
            "UTC",
            true,
            false,
            false,
            false,
            true,
            session_ctx,
            false,
            false,
            false,
            false,
            "",
            "",
        )
        .unwrap()
    }

    /// Counts the decoded values of `s` that `scan` returns. The scan has no residual filter, so
    /// it returns every row of each row group its filters keep, or with row filters only the rows
    /// they match.
    async fn decoded_counts(
        scan: &Arc<DataSourceExec>,
        session_ctx: &Arc<SessionContext>,
    ) -> DecodedCounts {
        let batches: Vec<RecordBatch> = scan
            .execute(0, session_ctx.task_ctx())
            .unwrap()
            .map(|batch| batch.unwrap())
            .collect()
            .await;
        let mut counts = BTreeMap::new();
        for batch in &batches {
            assert_eq!(batch.schema().field(1).data_type(), &DataType::Utf8);
            for value in batch.column(1).as_string::<i32>() {
                *counts.entry(value.map(str::to_string)).or_insert(0) += 1;
            }
        }
        counts
    }

    async fn scan_binary_as_string(
        file: &PartitionedFile,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        row_filter: bool,
    ) -> DecodedCounts {
        let session_ctx = binary_as_string_session(row_filter);
        decoded_counts(
            &binary_as_string_scan(vec![file.clone()], filters, &session_ctx),
            &session_ctx,
        )
        .await
    }

    fn compare_s(op: Operator, value: &str) -> Arc<dyn PhysicalExpr> {
        let literal = Literal::new(ScalarValue::Utf8(Some(value.to_string())));
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("s", 1)),
            op,
            Arc::new(literal),
        ))
    }

    fn s_in(values: &[&str], negated: bool) -> Arc<dyn PhysicalExpr> {
        let values = values
            .iter()
            .map(|value| {
                let literal = Literal::new(ScalarValue::Utf8(Some(value.to_string())));
                Arc::new(literal) as Arc<dyn PhysicalExpr>
            })
            .collect();
        let schema = binary_as_string_required_schema();
        in_list(Arc::new(Column::new("s", 1)), values, &negated, &schema).unwrap()
    }

    fn groups(values: &[Option<&str>]) -> DecodedCounts {
        values
            .iter()
            .map(|value| (value.map(str::to_string), 500))
            .collect()
    }

    /// A `binaryAsString` scan that projects no string column has nothing to read as Binary, so
    /// it builds the same plan as with the setting off, with the projection as indices.
    #[test]
    fn binary_as_string_leaves_scan_without_string_columns_unchanged() {
        use datafusion_datasource::file_scan_config::FileScanConfig;

        let file = write_binary_as_string_fixture(DataType::Binary, [Some(b"one"), None, None]);
        let required_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let session_ctx = binary_as_string_session(false);
        let plan = |binary_as_string: bool| {
            let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            ));
            let scan = init_datasource_exec(
                Arc::clone(&required_schema),
                Some(binary_as_string_required_schema()),
                None,
                ObjectStoreUrl::local_filesystem(),
                ObjectStoreBackend::Local,
                vec![vec![file.clone()]],
                Some(vec![0]),
                Some(vec![filter]),
                None,
                "UTC",
                true,
                false,
                false,
                false,
                binary_as_string,
                &session_ctx,
                false,
                false,
                false,
                false,
                "",
                "",
            )
            .unwrap();
            let config = scan.data_source().downcast_ref::<FileScanConfig>().unwrap();
            let schema = config.file_source.table_schema().table_schema();
            assert_eq!(
                schema.field_with_name("s").unwrap().data_type(),
                &DataType::Utf8
            );
            let plan = displayable(scan.as_ref()).indent(true).to_string();
            plan
        };
        let plan_off = plan(false);
        assert!(plan_off.contains("projection=[a]"), "{plan_off}");
        assert_eq!(plan(true), plan_off);
    }

    /// A filter, the row groups left when it only prunes, and the groups whose rows match it.
    type FilterCase = (
        &'static str,
        Arc<dyn PhysicalExpr>,
        DecodedCounts,
        DecodedCounts,
    );

    /// Runs each case with pushed filters only pruning row groups, and then filtering rows too.
    async fn assert_binary_as_string_filters(file: &PartitionedFile, cases: Vec<FilterCase>) {
        for (name, filter, pruned, matched) in cases {
            for (row_filter, expected) in [(false, &pruned), (true, &matched)] {
                assert_eq!(
                    &scan_binary_as_string(file, vec![Arc::clone(&filter)], row_filter).await,
                    expected,
                    "{name}, row filter {row_filter}"
                );
            }
        }
    }

    /// An unannotated BINARY column read as a string prunes on `=`, `IN` and `IS [NOT] NULL`
    /// compared as raw bytes. Filters that could disagree with the decoded strings compare the
    /// decoded values, which filters rows but can't prune.
    #[tokio::test]
    async fn binary_as_string_pushes_raw_byte_filters_on_unannotated_binary() {
        let file = write_binary_as_string_fixture(
            DataType::Binary,
            [Some(b"one".as_slice()), Some(&[0xff]), None],
        );
        let s = || Arc::new(Column::new("s", 1)) as Arc<dyn PhysicalExpr>;
        let a_below_1000: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1_000)))),
        ));
        let every_group = groups(&[Some("one"), Some("\u{fffd}"), None]);
        let cases: Vec<FilterCase> = vec![
            (
                "=",
                compare_s(Operator::Eq, "one"),
                groups(&[Some("one")]),
                groups(&[Some("one")]),
            ),
            (
                "IN",
                s_in(&["one", "zzz"], false),
                groups(&[Some("one")]),
                groups(&[Some("one")]),
            ),
            (
                "IS NULL",
                Arc::new(IsNullExpr::new(s())),
                groups(&[None]),
                groups(&[None]),
            ),
            (
                "IS NOT NULL",
                Arc::new(IsNotNullExpr::new(s())),
                groups(&[Some("one"), Some("\u{fffd}")]),
                groups(&[Some("one"), Some("\u{fffd}")]),
            ),
            // A range on the decoded strings can disagree with the same range on the bytes, so it
            // doesn't prune on the byte statistics. `[0xff]` matches because it decodes to U+FFFD.
            (
                "range",
                compare_s(Operator::Gt, "a"),
                every_group.clone(),
                groups(&[Some("one"), Some("\u{fffd}")]),
            ),
            (
                "NOT IN",
                s_in(&["one"], true),
                every_group.clone(),
                groups(&[Some("\u{fffd}")]),
            ),
            // The invalid group decodes to U+FFFD, so comparing the literal's bytes would prune a
            // group that matches.
            (
                "U+FFFD literal",
                compare_s(Operator::Eq, "\u{fffd}"),
                every_group.clone(),
                groups(&[Some("\u{fffd}")]),
            ),
            // Nor is an `IN` list holding one: pushing its other values would prune that group too.
            (
                "IN with a U+FFFD literal",
                s_in(&["one", "\u{fffd}"], false),
                every_group,
                groups(&[Some("one"), Some("\u{fffd}")]),
            ),
            // A filter on another column still prunes beside one on the decoded strings.
            (
                "AND",
                Arc::new(BinaryExpr::new(
                    a_below_1000,
                    Operator::And,
                    compare_s(Operator::Gt, "a"),
                )),
                groups(&[Some("one")]),
                groups(&[Some("one")]),
            ),
        ];
        assert_binary_as_string_filters(&file, cases).await;
    }

    #[tokio::test]
    async fn binary_as_string_topk_prunes_with_a_projected_annotated_string() {
        use crate::execution::operators::TopKReaderFilterExec;
        use arrow::datatypes::Int32Type;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::{collect, sorts::sort::SortExec};

        let session = Arc::new(SessionContext::new_with_config(
            SessionConfig::new().with_batch_size(100),
        ));
        let file =
            write_binary_as_string_fixture(DataType::Utf8, [Some(b"one"), Some(b"two"), None]);
        let scan = binary_as_string_scan(vec![file], vec![], &session);
        let key = Arc::new(Column::new("a", 0));
        let order = LexOrdering::new(vec![PhysicalSortExpr::new_default(key)]).unwrap();
        let sort = SortExec::new(order, Arc::clone(&scan) as _).with_fetch(Some(1));
        let topk = TopKReaderFilterExec::try_new(&sort, session.copied_config().options())
            .unwrap()
            .unwrap();
        let batches = collect(Arc::new(topk), session.task_ctx()).await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(batches[0].column(0).as_primitive::<Int32Type>().value(0), 0);
        assert_eq!(batches[0].column(1).as_string::<i32>().value(0), "one");
        assert_eq!(
            scan.metrics()
                .unwrap()
                .sum_by_name("row_groups_pruned_dynamic_filter")
                .unwrap()
                .as_usize(),
            2
        );
    }

    /// A join or TopK dynamic filter is pushed onto the scan's output, which holds the decoded
    /// strings, so the scan maps it through its decoding projection and it compares decoded
    /// values rather than bytes. `"a\x80"` sorts below `"aé"` as bytes, but it decodes to
    /// `"a\u{FFFD}"`, which sorts above it.
    #[tokio::test]
    async fn binary_as_string_output_filter_compares_decoded_strings() {
        let file = write_binary_as_string_fixture(
            DataType::Binary,
            [Some(b"a\x80".as_slice()), Some(b"a"), None],
        );
        let session_ctx = binary_as_string_session(true);
        let scan = binary_as_string_scan(vec![file], vec![], &session_ctx);
        let config = session_ctx.copied_config();
        let pushed = scan
            .data_source()
            .try_pushdown_filters(vec![compare_s(Operator::Lt, "aé")], config.options())
            .unwrap()
            .updated_node
            .expect("the scan should accept the filter");
        let scan = Arc::new(scan.as_ref().clone().with_data_source(pushed));
        assert_eq!(
            decoded_counts(&scan, &session_ctx).await,
            groups(&[Some("a")])
        );
    }

    /// A column the file annotates as a string is read as Binary too, and the adapter's cast back
    /// would hide it from pruning. The adapter compares the column directly instead, so ranges
    /// and `LIKE` prune as they do with the setting off.
    #[tokio::test]
    async fn binary_as_string_prunes_annotated_strings() {
        let file = write_binary_as_string_fixture(
            DataType::Utf8,
            [Some(b"one".as_slice()), Some(b"two"), None],
        );
        let s = || Arc::new(Column::new("s", 1)) as Arc<dyn PhysicalExpr>;
        let prefix = Arc::new(Literal::new(ScalarValue::Utf8(Some("t%".to_string()))));
        let like = LikeExpr::new(false, false, s(), prefix);
        // Every case prunes down to the groups that match.
        let case = |name, filter: Arc<dyn PhysicalExpr>, matched: &[Option<&str>]| -> FilterCase {
            (name, filter, groups(matched), groups(matched))
        };
        let cases = vec![
            case("=", compare_s(Operator::Eq, "one"), &[Some("one")]),
            case("IN", s_in(&["two"], false), &[Some("two")]),
            case("NOT IN", s_in(&["one"], true), &[Some("two")]),
            case("IS NULL", Arc::new(IsNullExpr::new(s())), &[None]),
            case(
                "IS NOT NULL",
                Arc::new(IsNotNullExpr::new(s())),
                &[Some("one"), Some("two")],
            ),
            case("<", compare_s(Operator::Lt, "two"), &[Some("one")]),
            case(">=", compare_s(Operator::GtEq, "p"), &[Some("two")]),
            case("LIKE", Arc::new(like), &[Some("two")]),
            case("U+FFFD literal", compare_s(Operator::Eq, "\u{fffd}"), &[]),
        ];
        assert_binary_as_string_filters(&file, cases).await;
    }

    #[tokio::test]
    async fn binary_as_string_prunes_mixed_files() {
        let annotated =
            write_binary_as_string_fixture(DataType::Utf8, [Some(b"a"), Some(b"z"), None]);
        let binary =
            write_binary_as_string_fixture(DataType::Binary, [Some(b"b"), Some(b"b\x80"), None]);

        // Only the annotated file can prune on this range. The raw bytes b\x80 sort below bé,
        // but their decoded string sorts above it.
        for (row_filter, expected) in [
            (
                false,
                groups(&[Some("a"), Some("b"), Some("b\u{fffd}"), None]),
            ),
            (true, groups(&[Some("a"), Some("b")])),
        ] {
            let session = binary_as_string_session(row_filter);
            for files in [
                vec![annotated.clone(), binary.clone()],
                vec![binary.clone(), annotated.clone()],
            ] {
                let scan =
                    binary_as_string_scan(files, vec![compare_s(Operator::Lt, "bé")], &session);
                assert_eq!(decoded_counts(&scan, &session).await, expected);
            }
        }
    }

    #[test]
    fn binary_as_string_keeps_decode_only_for_binary_file_columns() {
        use arrow::array::StringArray;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::arrow::arrow_writer::ArrowWriterOptions;
        use parquet::arrow::ARROW_SCHEMA_META_KEY;
        use parquet::basic::ConvertedType;
        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        let schema = binary_as_string_required_schema();
        let read_schema = binary_as_string_read_schema(&schema);
        let options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        let projection = binary_as_string_projection(&read_schema, &schema, None, &options);
        let decode = &projection.as_ref()[1].expr;
        assert!(decode.downcast_ref::<Cast>().is_some());
        let adapter_factory = SparkPhysicalExprAdapterFactory::new(options, None);
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some(r#"{"value":"one"}"#), None])),
            ],
        )
        .unwrap();
        for (annotation, embedded_schema, converted_type, file_type) in [
            ("(UTF8)", false, ConvertedType::UTF8, DataType::Utf8),
            ("(JSON)", false, ConvertedType::JSON, DataType::Utf8),
            ("", true, ConvertedType::NONE, DataType::Utf8),
            ("", false, ConvertedType::NONE, DataType::Binary),
        ] {
            let parquet_schema = SchemaDescriptor::new(Arc::new(
                parse_message_type(&format!(
                    "message test {{ required int32 a; optional binary s {annotation}; }}"
                ))
                .unwrap(),
            ));
            let file = tempfile::NamedTempFile::new().unwrap();
            let options = ArrowWriterOptions::new()
                .with_parquet_schema(parquet_schema)
                .with_skip_arrow_metadata(!embedded_schema);
            let mut writer = ArrowWriter::try_new_with_options(
                file.reopen().unwrap(),
                Arc::clone(&schema),
                options,
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();

            let reader = ParquetRecordBatchReaderBuilder::try_new(file.reopen().unwrap()).unwrap();
            assert_eq!(
                reader.parquet_schema().column(1).converted_type(),
                converted_type
            );
            let has_schema_hint = reader
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .is_some_and(|entries| {
                    entries
                        .iter()
                        .any(|entry| entry.key == ARROW_SCHEMA_META_KEY)
                });
            assert_eq!(has_schema_hint, embedded_schema);
            assert_eq!(reader.schema().field(1).data_type(), &file_type);

            let adapted = adapter_factory
                .create(Arc::clone(&read_schema), Arc::clone(reader.schema()))
                .unwrap()
                .rewrite(Arc::clone(decode))
                .unwrap();
            if file_type == DataType::Binary {
                assert!(adapted.downcast_ref::<Cast>().is_some());
            } else {
                assert_eq!(adapted.downcast_ref::<Column>(), Some(&Column::new("s", 1)));
            }
        }
    }

    #[tokio::test]
    async fn binary_as_string_rejects_fixed_binary_requested_as_string() {
        use futures::TryStreamExt;
        let fixed = write_binary_as_string_fixture(
            DataType::FixedSizeBinary(3),
            [Some(b"one"), Some(b"two"), None],
        );
        for row_filter in [false, true] {
            let session = binary_as_string_session(row_filter);
            // Spark cannot push a string equality onto FIXED_LEN_BYTE_ARRAY. Keeping the cast
            // on FixedSizeBinary prevents `s = 'missing'` from pruning every row group, which
            // would skip the data read that raises the conversion error.
            for filters in [vec![], vec![compare_s(Operator::Eq, "missing")]] {
                let scan = binary_as_string_scan(vec![fixed.clone()], filters, &session);
                let error = scan
                    .execute(0, session.task_ctx())
                    .unwrap()
                    .try_collect::<Vec<RecordBatch>>()
                    .await
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains("FIXED_LEN_BYTE_ARRAY") && error.contains("string"),
                    "{error}"
                );
            }
        }
        // An empty file never asks Spark's vectorized reader for a conversion updater.
        let empty = datafusion_comet_spark_expr::test_common::file_util::get_temp_filename();
        let file = File::create(&empty).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("s", DataType::FixedSizeBinary(3), true),
        ]));
        ArrowWriter::try_new(file, schema, None)
            .unwrap()
            .close()
            .unwrap();
        let empty = PartitionedFile::from_path(empty.to_str().unwrap().to_string()).unwrap();
        for row_filter in [false, true] {
            assert!(scan_binary_as_string(&empty, vec![], row_filter)
                .await
                .is_empty());
        }
    }

    fn write_scan_io_fixture() -> (String, SchemaRef) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let first = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from((0..500).collect::<Vec<i32>>())),
                Arc::new(Int32Array::from((10_000..10_500).collect::<Vec<i32>>())),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from((1_000..1_500).collect::<Vec<i32>>())),
                Arc::new(Int32Array::from((11_000..11_500).collect::<Vec<i32>>())),
            ],
        )
        .unwrap();

        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(100)
            .set_max_row_group_row_count(Some(500))
            .build();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&first).unwrap();
        writer.write(&second).unwrap();
        writer.close().unwrap();

        (filename, schema)
    }

    fn init_test_scan(
        required_schema: SchemaRef,
        data_schema: SchemaRef,
        partitioned_file: PartitionedFile,
        projection: Option<Vec<usize>>,
        filters: Option<Vec<Arc<dyn PhysicalExpr>>>,
        session_ctx: &Arc<SessionContext>,
    ) -> Arc<DataSourceExec> {
        init_datasource_exec(
            required_schema,
            Some(data_schema),
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![vec![partitioned_file]],
            projection,
            filters,
            None,
            "UTC",
            true,
            false,
            false,
            false,
            false,
            session_ctx,
            false,
            false,
            false,
            false,
            "",
            "",
        )
        .unwrap()
    }

    async fn drain_scan(scan: &Arc<DataSourceExec>, session_ctx: &Arc<SessionContext>) {
        let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
    }

    fn scan_metric(scan: &Arc<DataSourceExec>, name: &str) -> usize {
        scan.metrics()
            .unwrap()
            .sum_by_name(name)
            .unwrap_or_else(|| panic!("missing metric {name}"))
            .as_usize()
    }

    fn reader_metric(metrics: &ExecutionPlanMetricsSet, name: &str) -> usize {
        metrics
            .clone_inner()
            .sum_by_name(name)
            .unwrap_or_else(|| panic!("missing metric {name}"))
            .as_usize()
    }

    #[test]
    fn preserves_physical_uri_for_isolated_encrypted_object_stores() {
        fn encryption_uri(url: &str) -> String {
            let object_store_url = ObjectStoreUrl::parse(url).unwrap();
            let (options, _) = get_options(
                "UTC",
                true,
                false,
                false,
                false,
                &object_store_url,
                true,
                &ParquetOptions::default(),
            );
            let encryption: CometEncryptionConfig = options
                .crypto
                .factory_options
                .to_extension_options()
                .unwrap();
            encryption.uri_base
        }

        // Native s3a is canonicalized to s3 before registration; Hadoop-selected
        // s3a keeps its physical spelling. Both must strip only the identity suffix.
        for scheme in ["s3", "s3a", "abfss", "custom+comet-existing"] {
            let normal = format!("{scheme}://bucket:9000/");
            for backend in ["native", "hdfs"] {
                let isolated = format!("{scheme}+comet-0123456789abcdef-{backend}://bucket:9000/");
                assert_eq!(encryption_uri(&isolated), encryption_uri(&normal));
                assert_eq!(encryption_uri(&isolated), normal);
            }
        }
        assert_eq!(encryption_uri("file:///"), "file:///");
        assert_eq!(
            encryption_uri("file+comet-0123456789abcdef-hdfs:///"),
            "file:///"
        );
        assert_eq!(
            encryption_uri(
                "abfss+comet-0123456789abcdef-native://container@account.dfs.core.windows.net/"
            ),
            "abfss://container@account.dfs.core.windows.net/"
        );
        // A physical custom scheme containing a similar, incomplete suffix is not
        // itself a synthetic registration URL.
        for scheme in ["custom+comet-name", "custom+comet-1234-native"] {
            let normal = format!("{scheme}://bucket/");
            assert_eq!(encryption_uri(&normal), normal);
        }
    }

    /// End-to-end pin for the per-file datetime rebase (see `datetime_rebase.rs`): the parquet
    /// footer's Spark writer metadata must survive DataFusion's opener into the expr adapter,
    /// and the resulting scan must return rebased dates -- but ONLY when the arm opted in.
    /// The hybrid day count a legacy writer stores for Julian `1500-01-01` is numerically the
    /// proleptic day of `1500-01-10` (-171655); rebasing restores proleptic `1500-01-01`
    /// (-171664), the exact 9-day shift of the silent-corruption repro.
    async fn scan_legacy_date_file(rebase_from_file_metadata: bool) -> Vec<i32> {
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Date32Array::from(vec![-171655, 0]))],
        )
        .unwrap();

        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![
                KeyValue::new("org.apache.spark.version".to_string(), "3.5.9".to_string()),
                KeyValue::new(
                    "org.apache.spark.legacyDateTime".to_string(),
                    "".to_string(),
                ),
                KeyValue::new("org.apache.spark.timeZone".to_string(), "UTC".to_string()),
            ]))
            .build();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());
        let scan = init_datasource_exec(
            Arc::clone(&schema),
            None,
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![vec![partitioned_file]],
            None,
            None,
            None,
            "UTC",
            true,
            false,
            false,
            false,
            false,
            &session_ctx,
            false,
            false,
            false,
            rebase_from_file_metadata,
            "",
            "",
        )
        .unwrap();

        let mut values = Vec::new();
        let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            let dates = batch
                .column(0)
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap();
            values.extend(dates.iter().map(|v| v.unwrap()));
        }
        values
    }

    #[tokio::test]
    async fn rebases_legacy_dates_from_file_metadata_when_opted_in() {
        assert_eq!(scan_legacy_date_file(true).await, vec![-171664, 0]);
    }

    #[tokio::test]
    async fn keeps_no_rebase_behavior_when_not_opted_in() {
        // NativeScan's documented behavior (#5010): the legacy flag is ignored and the raw
        // day count comes back unchanged.
        assert_eq!(scan_legacy_date_file(false).await, vec![-171655, 0]);
    }

    /// End-to-end pin for the session-read-mode fallback: a file with NO Spark writer metadata
    /// (a non-Spark writer) resolves its rebase policy from the forwarded read modes --
    /// `DataSourceUtils.getRebaseSpec`'s `modeByConfig` fallback -- which must survive
    /// `init_datasource_exec` into the expr adapter.
    async fn scan_no_metadata_date_file(datetime_rebase_mode: &str) -> Result<Vec<i32>, String> {
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Date32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Date32Array::from(vec![-171655, 0]))],
        )
        .unwrap();

        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());
        let scan = init_datasource_exec(
            Arc::clone(&schema),
            None,
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![vec![partitioned_file]],
            None,
            None,
            None,
            "UTC",
            true,
            false,
            false,
            false,
            false,
            &session_ctx,
            false,
            false,
            false,
            true,
            datetime_rebase_mode,
            datetime_rebase_mode,
        )
        .unwrap();

        let mut values = Vec::new();
        let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| e.to_string())?;
            let dates = batch
                .column(0)
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap();
            values.extend(dates.iter().map(|v| v.unwrap()));
        }
        Ok(values)
    }

    #[tokio::test]
    async fn non_spark_file_reads_ancient_dates_verbatim_under_corrected_read_mode() {
        // Spark 4.0's default read mode: values pass through untouched, ancient included.
        assert_eq!(
            scan_no_metadata_date_file("CORRECTED").await.unwrap(),
            vec![-171655, 0]
        );
    }

    #[tokio::test]
    async fn non_spark_file_rebases_ancient_dates_under_legacy_read_mode() {
        // LEGACY read mode: the stored hybrid-calendar day count rebases to proleptic
        // Gregorian (dates are zone-free, so the full rebase applies).
        assert_eq!(
            scan_no_metadata_date_file("LEGACY").await.unwrap(),
            vec![-171664, 0]
        );
    }

    #[tokio::test]
    async fn non_spark_file_refuses_ancient_dates_under_default_read_mode() {
        // An empty mode (older proto producer) keeps the conservative EXCEPTION posture.
        let err = scan_no_metadata_date_file("").await.unwrap_err();
        assert!(err.contains("rebase"), "unexpected error: {err}");
    }

    /// The reader keeps the nested types of a file's ARROW:schema, so an Arrow writer's
    /// `LargeBinary`, `BinaryView` or dictionary-encoded list elements reach the conversion to
    /// Spark's string type as those types, not as `Binary`. A malformed value must still decode
    /// to U+FFFD.
    #[tokio::test]
    #[ignore = "DataFusion 56 coerces nested BINARY to unvalidated Utf8: https://github.com/apache/datafusion-comet/issues/7469"]
    async fn nested_arrow_binary_types_read_as_string_decode_invalid_utf8() {
        use arrow::array::{Array, AsArray, BinaryArray, ListArray};
        use arrow::buffer::OffsetBuffer;

        for binary_type in [
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary)),
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::LargeBinary)),
        ] {
            let element = Arc::new(Field::new("element", binary_type.clone(), true));
            let values = arrow::compute::cast(
                &BinaryArray::from(vec![b"one".as_slice(), &[0xff]]),
                &binary_type,
            )
            .unwrap();
            let list = ListArray::new(element, OffsetBuffer::new(vec![0, 2].into()), values, None);
            let file_schema = Arc::new(Schema::new(vec![Field::new(
                "s",
                list.data_type().clone(),
                true,
            )]));
            let batch =
                RecordBatch::try_new(Arc::clone(&file_schema), vec![Arc::new(list)]).unwrap();

            let filename = get_temp_filename()
                .as_path()
                .as_os_str()
                .to_str()
                .unwrap()
                .to_string();
            let file = File::create(&filename).unwrap();
            let mut writer = ArrowWriter::try_new(file, file_schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();

            let string_list = DataType::List(Arc::new(Field::new("element", DataType::Utf8, true)));
            let required_schema = Arc::new(Schema::new(vec![Field::new("s", string_list, true)]));
            let session_ctx = Arc::new(SessionContext::new());
            let scan = init_datasource_exec(
                required_schema,
                None,
                None,
                ObjectStoreUrl::local_filesystem(),
                ObjectStoreBackend::Local,
                vec![vec![PartitionedFile::from_path(filename).unwrap()]],
                None,
                None,
                None,
                "UTC",
                true,
                false,
                false,
                false,
                false,
                &session_ctx,
                false,
                false,
                false,
                true,
                "CORRECTED",
                "CORRECTED",
            )
            .unwrap();

            let mut strings = Vec::new();
            let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                let values = batch.column(0).as_list::<i32>().values();
                let values = values.as_string::<i32>();
                strings.extend(values.iter().map(|v| v.map(str::to_string)));
            }
            assert_eq!(
                strings,
                vec![Some("one".to_string()), Some("\u{fffd}".to_string())],
                "{binary_type}"
            );
        }
    }

    /// Writes a metadata-free parquet file with one INT64 `TIMESTAMP_MICROS` column (`ts`) and
    /// one INT96 column (`ts96`) through the low-level writer (arrow's writer cannot emit
    /// INT96), then scans it with the given session read modes. `int96_days` is the day count
    /// since the epoch the INT96 value nominally encodes (its Julian Day Number is
    /// `2440588 + int96_days`). Returns the two values of the single row.
    async fn scan_int96_and_int64_file(
        int64_micros: i64,
        int96_days: i32,
        datetime_rebase_mode: &str,
        int96_rebase_mode: &str,
    ) -> Result<(i64, i64), String> {
        use parquet::data_type::{Int64Type, Int96, Int96Type};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let parquet_schema = Arc::new(
            parse_message_type(
                "message m { required int64 ts (TIMESTAMP(MICROS,true)); required int96 ts96; }",
            )
            .unwrap(),
        );
        let file = File::create(&filename).unwrap();
        let mut writer =
            SerializedFileWriter::new(file, parquet_schema, Arc::new(WriterProperties::default()))
                .unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        let mut col = row_group.next_column().unwrap().unwrap();
        col.typed::<Int64Type>()
            .write_batch(&[int64_micros], None, None)
            .unwrap();
        col.close().unwrap();
        let mut col = row_group.next_column().unwrap().unwrap();
        let mut int96 = Int96::new();
        int96.set_data(0, 0, (2_440_588 + int96_days as i64) as u32);
        col.typed::<Int96Type>()
            .write_batch(&[int96], None, None)
            .unwrap();
        col.close().unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let ts_type =
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts", ts_type.clone(), false),
            Field::new("ts96", ts_type, false),
        ]));
        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());
        let scan = init_datasource_exec(
            Arc::clone(&schema),
            None,
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![vec![partitioned_file]],
            None,
            None,
            None,
            "UTC",
            true,
            false,
            false,
            false,
            false,
            &session_ctx,
            false,
            false,
            false,
            true,
            datetime_rebase_mode,
            int96_rebase_mode,
        )
        .unwrap();

        let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
        let mut values = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| e.to_string())?;
            let ts = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                .unwrap();
            let ts96 = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                .unwrap();
            values.extend(
                ts.values()
                    .iter()
                    .zip(ts96.values().iter())
                    .map(|(a, b)| (*a, *b)),
            );
        }
        assert_eq!(values.len(), 1);
        Ok(values[0])
    }

    /// Proleptic `1500-01-01T00:00:00Z` in days / micros since the epoch.
    const ANCIENT_DAYS: i32 = -171_664;
    const ANCIENT_MICROS: i64 = ANCIENT_DAYS as i64 * 86_400_000_000;

    #[tokio::test]
    async fn int64_timestamps_follow_the_datetime_spec_when_the_int96_spec_differs() {
        // Spark selects `datetimeRebaseSpec` for INT64 MICROS/MILLIS columns and `int96RebaseSpec`
        // only for INT96 columns: under datetime CORRECTED + int96 EXCEPTION, an ancient INT64
        // timestamp reads verbatim even though the INT96 spec would refuse an ancient INT96
        // value. The INT96 column here holds a modern value, so the whole row must read.
        assert_eq!(
            scan_int96_and_int64_file(ANCIENT_MICROS, 0, "CORRECTED", "EXCEPTION")
                .await
                .unwrap(),
            (ANCIENT_MICROS, 0)
        );
    }

    #[tokio::test]
    async fn int96_timestamps_follow_the_int96_spec() {
        // Same modes, ancient INT96 value: the INT96 spec (EXCEPTION) refuses it, naming the
        // INT96 column -- not the INT64 one, which is fine under CORRECTED.
        let err = scan_int96_and_int64_file(0, ANCIENT_DAYS, "CORRECTED", "EXCEPTION")
            .await
            .unwrap_err();
        assert!(err.contains("rebase"), "unexpected error: {err}");
        assert!(err.contains("'ts96'"), "unexpected error: {err}");

        // Mirror image: datetime EXCEPTION + int96 CORRECTED reads an ancient INT96 value
        // verbatim while a modern INT64 value passes the check.
        assert_eq!(
            scan_int96_and_int64_file(0, ANCIENT_DAYS, "EXCEPTION", "CORRECTED")
                .await
                .unwrap(),
            (0, ANCIENT_MICROS)
        );
    }

    /// The one value of a raw timestamp column, written through the low-level writer.
    enum RawTimestamp {
        Int64(i64),
        /// Midnight of the day with this Julian Day Number, INT96-encoded.
        Int96Midnight(u32),
    }

    /// Writes a parquet file holding the single column `ts` of `message_type` (footer key-value
    /// pairs from `key_values`, none by default: a non-Spark writer) with the one value
    /// `value`, then scans it with `ts` requested as `requested` under the given session read
    /// modes. Returns the column's microsecond values.
    async fn scan_single_timestamp_column(
        message_type: &str,
        value: RawTimestamp,
        key_values: Option<Vec<KeyValue>>,
        requested: DataType,
        allow_timestamp_ltz_to_ntz: bool,
        datetime_rebase_mode: &str,
        int96_rebase_mode: &str,
    ) -> Result<Vec<i64>, String> {
        use parquet::data_type::{Int64Type, Int96, Int96Type};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let parquet_schema = Arc::new(parse_message_type(message_type).unwrap());
        let props = WriterProperties::builder()
            .set_key_value_metadata(key_values)
            .build();
        let file = File::create(&filename).unwrap();
        let mut writer = SerializedFileWriter::new(file, parquet_schema, Arc::new(props)).unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        let mut col = row_group.next_column().unwrap().unwrap();
        match value {
            RawTimestamp::Int64(micros) => {
                col.typed::<Int64Type>()
                    .write_batch(&[micros], None, None)
                    .unwrap();
            }
            RawTimestamp::Int96Midnight(julian_day) => {
                let mut int96 = Int96::new();
                int96.set_data(0, 0, julian_day);
                col.typed::<Int96Type>()
                    .write_batch(&[int96], None, None)
                    .unwrap();
            }
        }
        col.close().unwrap();
        row_group.close().unwrap();
        writer.close().unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("ts", requested, false)]));
        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());
        let scan = init_datasource_exec(
            Arc::clone(&schema),
            None,
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![vec![partitioned_file]],
            None,
            None,
            None,
            "UTC",
            true,
            false,
            false,
            allow_timestamp_ltz_to_ntz,
            false,
            &session_ctx,
            false,
            false,
            false,
            true,
            datetime_rebase_mode,
            int96_rebase_mode,
        )
        .unwrap();

        let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
        let mut values = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| e.to_string())?;
            let ts = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                .unwrap();
            values.extend(ts.values().iter().copied());
        }
        Ok(values)
    }

    /// Julian `1500-01-01T00:00:00` as a legacy writer stores it: the hybrid day count is
    /// numerically the proleptic day of `1500-01-10`, so a UTC rebase restores `ANCIENT_MICROS`.
    const HYBRID_1500_MICROS: i64 = -171_655 * 86_400_000_000;
    /// Proleptic `1800-01-01T00:00:00Z` as a Julian Day Number and in micros since the epoch:
    /// 62091 days before the epoch, ancient by Spark's 1900-01-01 timestamp cutoff.
    const JDN_1800_01_01: u32 = 2_378_497;
    const MICROS_1800_01_01: i64 = (JDN_1800_01_01 as i64 - 2_440_588) * 86_400_000_000;

    const TZ_FREE_INT64_MICROS: &str = "message m { required int64 ts (TIMESTAMP(MICROS,false)); }";
    const ADJUSTED_INT64_MICROS: &str = "message m { required int64 ts (TIMESTAMP(MICROS,true)); }";
    const INT96: &str = "message m { required int96 ts; }";

    fn ltz_micros() -> DataType {
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into()))
    }

    fn ntz_micros() -> DataType {
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None)
    }

    #[tokio::test]
    async fn tz_free_int64_timestamps_requested_as_ltz_follow_the_datetime_spec() {
        // Spark's INT64 branch keys on the requested type and checks only the unit
        // (isTimestampTypeMatched), so a TIMESTAMP(MICROS, isAdjustedToUTC=false) column read
        // as TIMESTAMP takes LongWithRebaseUpdater under the datetime spec: EXCEPTION refuses
        // the ancient value, CORRECTED passes it verbatim, and LEGACY rebases it (exactly with
        // a UTC writer zone, refused without one, since the JVM default zone is unknown here).
        let err = scan_single_timestamp_column(
            TZ_FREE_INT64_MICROS,
            RawTimestamp::Int64(HYBRID_1500_MICROS),
            None,
            ltz_micros(),
            false,
            "EXCEPTION",
            "CORRECTED",
        )
        .await
        .unwrap_err();
        assert!(err.contains("rebase"), "unexpected error: {err}");
        assert!(err.contains("'ts'"), "unexpected error: {err}");

        assert_eq!(
            scan_single_timestamp_column(
                TZ_FREE_INT64_MICROS,
                RawTimestamp::Int64(HYBRID_1500_MICROS),
                None,
                ltz_micros(),
                false,
                "CORRECTED",
                "EXCEPTION",
            )
            .await
            .unwrap(),
            vec![HYBRID_1500_MICROS]
        );

        let err = scan_single_timestamp_column(
            TZ_FREE_INT64_MICROS,
            RawTimestamp::Int64(HYBRID_1500_MICROS),
            None,
            ltz_micros(),
            false,
            "LEGACY",
            "CORRECTED",
        )
        .await
        .unwrap_err();
        assert!(err.contains("timezone tables"), "unexpected error: {err}");

        assert_eq!(
            scan_single_timestamp_column(
                TZ_FREE_INT64_MICROS,
                RawTimestamp::Int64(HYBRID_1500_MICROS),
                Some(vec![KeyValue::new(
                    "org.apache.spark.timeZone".to_string(),
                    "UTC".to_string(),
                )]),
                ltz_micros(),
                false,
                "LEGACY",
                "CORRECTED",
            )
            .await
            .unwrap(),
            vec![ANCIENT_MICROS]
        );

        // Read as TIMESTAMP_NTZ, the same column takes LongUpdater: no rebase in any mode.
        assert_eq!(
            scan_single_timestamp_column(
                TZ_FREE_INT64_MICROS,
                RawTimestamp::Int64(HYBRID_1500_MICROS),
                None,
                ntz_micros(),
                false,
                "EXCEPTION",
                "EXCEPTION",
            )
            .await
            .unwrap(),
            vec![HYBRID_1500_MICROS]
        );
    }

    #[tokio::test]
    async fn timestamps_requested_as_ntz_are_never_rebased() {
        // Spark 4.x reads an INT96 column as TIMESTAMP_NTZ through BinaryToSQLTimestampUpdater
        // and an adjusted INT64 column through LongUpdater; neither consults a rebase mode
        // (Spark 3.x refuses the pairing before any rebase decision, which Comet's
        // allow_timestamp_ltz_to_ntz gate reproduces).
        for (datetime_mode, int96_mode) in [
            ("EXCEPTION", "EXCEPTION"),
            ("CORRECTED", "CORRECTED"),
            ("LEGACY", "LEGACY"),
        ] {
            assert_eq!(
                scan_single_timestamp_column(
                    INT96,
                    RawTimestamp::Int96Midnight(JDN_1800_01_01),
                    None,
                    ntz_micros(),
                    true,
                    datetime_mode,
                    int96_mode,
                )
                .await
                .unwrap_or_else(|e| panic!("{datetime_mode}/{int96_mode}: {e}")),
                vec![MICROS_1800_01_01],
                "{datetime_mode}/{int96_mode}"
            );
        }
        assert_eq!(
            scan_single_timestamp_column(
                ADJUSTED_INT64_MICROS,
                RawTimestamp::Int64(ANCIENT_MICROS),
                None,
                ntz_micros(),
                true,
                "EXCEPTION",
                "EXCEPTION",
            )
            .await
            .unwrap(),
            vec![ANCIENT_MICROS]
        );
    }

    // Regression test for #4990: a fresh `TableParquetOptions::new()` ignored session-level
    // `datafusion.execution.parquet.*` settings entirely, so `spark.comet.datafusion.
    // execution.parquet.*` (behind `respectDataFusionConfigs`) and `spark.comet.parquet.
    // rowFilterPushdown.enabled` had no effect on the native scan.
    #[test]
    fn seeds_allowlisted_fields_from_session_but_protects_spark_compat_fields() {
        let session_parquet_options = ParquetOptions {
            pushdown_filters: true,
            reorder_filters: true,
            force_filter_selections: true,
            bloom_filter_on_read: false,
            max_predicate_cache_size: Some(0),
            enable_page_index: false,
            pruning: false,
            // An escape-hatch attempt to override Spark-compat fields; must not take effect.
            coerce_int96: None,
            coerce_int96_tz: None,
            ..Default::default()
        };

        let (table_parquet_options, _) = get_options(
            "UTC",
            true,
            false,
            false,
            false,
            &ObjectStoreUrl::local_filesystem(),
            false,
            &session_parquet_options,
        );

        let global = &table_parquet_options.global;
        assert!(global.pushdown_filters);
        assert!(global.reorder_filters);
        assert!(global.force_filter_selections);
        assert!(!global.bloom_filter_on_read);
        assert_eq!(global.max_predicate_cache_size, Some(0));
        assert!(!global.enable_page_index);
        assert!(!global.pruning);

        // Spark-compat fields stay hardcoded regardless of the session.
        assert_eq!(global.coerce_int96, Some(DFTimeUnit::Microsecond));
        assert_eq!(global.coerce_int96_tz, Some("UTC".parse().unwrap()));
    }

    // Regression test for #3978: DataFusion's opener requests `PageIndexPolicy::Skip` on the
    // initial metadata load and only loads the page index later, on demand, when row-group
    // pruning shows it is still needed (apache/datafusion#22857). That on-demand load bypasses
    // `FileMetadataCache` entirely, so on a predicate that never resolves to fully-matched (e.g.
    // non-null `IS NOT NULL` join keys without row-group `null_count` stats), the page index is
    // re-fetched, uncached, on every open. `EagerPageIndexReaderFactory` ignores the requested
    // policy and always loads the page index into the cache on the first fetch, so it asserts
    // present here even though this scan has no pruning predicate to request it.
    #[tokio::test]
    async fn caches_full_metadata_with_page_index() {
        // A file with a page index (page-level statistics and a small data page row limit) so we can
        // assert the cached metadata includes it rather than lacking it because none was written.
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from((0..1000).collect::<Vec<i32>>()))],
        )
        .unwrap();

        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(100)
            .build();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let location = partitioned_file.object_meta.location.clone();

        let session_ctx = Arc::new(SessionContext::new());
        let scan = init_datasource_exec(
            Arc::clone(&schema),
            None,
            None,
            ObjectStoreUrl::local_filesystem(),
            ObjectStoreBackend::Local,
            vec![vec![partitioned_file]],
            None,
            None,
            None,
            "UTC",
            true,
            false,
            false,
            false,
            false,
            &session_ctx,
            false,
            false,
            false,
            false,
            "",
            "",
        )
        .unwrap();

        // Drain the scan so the reader opens the file and populates the cache.
        let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }

        // The per-task RuntimeEnv metadata cache holds this file's metadata with the page index
        // (column + offset index) loaded, even though this scan pushed no pruning predicate.
        let cache = store_metadata_cache(
            &session_ctx.runtime_env(),
            &ObjectStoreUrl::local_filesystem(),
        );
        let entry = cache
            .get(&location)
            .expect("file metadata should be cached");
        let parquet_meta = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()
            .expect("cached entry should hold Parquet metadata")
            .parquet_metadata();
        assert!(
            parquet_meta
                .page_index()
                .is_some_and(|page_index| page_index.is_complete()),
            "cached metadata must include the page index"
        );
    }

    #[tokio::test]
    async fn reports_cold_and_warm_metadata_io_without_data_reads() {
        let (filename, _schema) = write_scan_io_fixture();
        let file_bytes = std::fs::read(&filename).unwrap();
        let footer_bytes = usize::try_from(u32::from_le_bytes(
            file_bytes[file_bytes.len() - 8..file_bytes.len() - 4]
                .try_into()
                .unwrap(),
        ))
        .unwrap();
        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());
        let runtime_env = session_ctx.runtime_env();
        let store = runtime_env
            .object_store(ObjectStoreUrl::local_filesystem())
            .unwrap();
        let cold_metrics = ExecutionPlanMetricsSet::new();
        let metadata_cache = runtime_env.cache_manager.get_file_metadata_cache();
        let cold_factory = EagerPageIndexReaderFactory::new(
            Arc::clone(&store),
            Arc::clone(&metadata_cache),
            ScanIoSource::Local,
            &cold_metrics,
        );
        let mut cold_reader = cold_factory
            .create_reader(0, partitioned_file.clone(), Some(512 * 1024), &cold_metrics)
            .unwrap();
        cold_reader.get_metadata(None).await.unwrap();

        let cold_metadata_bytes = reader_metric(&cold_metrics, "scan_io_metadata_bytes");
        assert!(cold_metadata_bytes > footer_bytes);
        assert_eq!(reader_metric(&cold_metrics, "scan_io_data_bytes"), 0);
        assert_eq!(reader_metric(&cold_metrics, "scan_io_footer_reads"), 1);
        assert_eq!(
            reader_metric(&cold_metrics, "scan_io_footer_bytes"),
            footer_bytes
        );
        assert_eq!(
            reader_metric(&cold_metrics, "scan_io_object_store_get_calls"),
            0
        );
        assert_eq!(
            reader_metric(&cold_metrics, "scan_io_object_store_get_requested_bytes"),
            0
        );
        assert_eq!(
            reader_metric(&cold_metrics, "scan_io_object_store_response_bytes_read"),
            0
        );
        assert_eq!(
            reader_metric(&cold_metrics, "scan_io_metadata_cache_hits"),
            0
        );
        assert_eq!(
            reader_metric(&cold_metrics, "scan_io_metadata_cache_misses"),
            1
        );

        let warm_metrics = ExecutionPlanMetricsSet::new();
        let warm_factory = EagerPageIndexReaderFactory::new(
            store,
            metadata_cache,
            ScanIoSource::Local,
            &warm_metrics,
        );
        let mut warm_reader = warm_factory
            .create_reader(0, partitioned_file, Some(512 * 1024), &warm_metrics)
            .unwrap();
        warm_reader.get_metadata(None).await.unwrap();

        assert_eq!(reader_metric(&warm_metrics, "scan_io_metadata_bytes"), 0);
        assert_eq!(reader_metric(&warm_metrics, "scan_io_footer_reads"), 0);
        assert_eq!(reader_metric(&warm_metrics, "scan_io_footer_bytes"), 0);
        assert_eq!(
            reader_metric(&warm_metrics, "scan_io_metadata_cache_hits"),
            1
        );
        assert_eq!(
            reader_metric(&warm_metrics, "scan_io_metadata_cache_misses"),
            0
        );
    }

    #[tokio::test]
    async fn upgrades_partial_cached_metadata_with_local_direct_reads() {
        let (filename, _schema) = write_scan_io_fixture();
        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());
        let runtime_env = session_ctx.runtime_env();
        let store = runtime_env
            .object_store(ObjectStoreUrl::local_filesystem())
            .unwrap();
        let metadata_cache = runtime_env.cache_manager.get_file_metadata_cache();
        let footer_metadata = DFParquetMetadata::new(store.as_ref(), &partitioned_file.object_meta)
            .with_page_index_policy(Some(PageIndexPolicy::Skip))
            .fetch_metadata()
            .await
            .unwrap();
        assert!(footer_metadata.page_index().is_none());
        metadata_cache.put(
            &partitioned_file.object_meta.location,
            CachedFileMetadataEntry::new(
                partitioned_file.object_meta.clone(),
                Arc::new(CachedParquetMetaData::new(footer_metadata)),
            ),
        );

        let metrics = ExecutionPlanMetricsSet::new();
        let factory =
            EagerPageIndexReaderFactory::new(store, metadata_cache, ScanIoSource::Local, &metrics);
        let mut reader = factory
            .create_reader(0, partitioned_file, Some(512 * 1024), &metrics)
            .unwrap();
        let metadata = reader.get_metadata(None).await.unwrap();

        assert!(metadata
            .page_index()
            .is_some_and(|page_index| page_index.is_complete()));
        let metadata_bytes = reader_metric(&metrics, "scan_io_metadata_bytes");
        assert!(metadata_bytes > 0);
        assert_eq!(reader_metric(&metrics, "scan_io_data_bytes"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_footer_bytes"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_cache_hits"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_cache_misses"), 1);

        let column = metadata.row_group(0).column(0);
        let page_index_offset = u64::try_from(column.column_index_offset().unwrap()).unwrap();
        let page_index_length = u64::try_from(column.column_index_length().unwrap()).unwrap();
        reader
            .get_bytes(page_index_offset..page_index_offset + page_index_length)
            .await
            .unwrap();
        assert_eq!(
            reader_metric(&metrics, "scan_io_metadata_bytes"),
            metadata_bytes + page_index_length as usize
        );
        assert_eq!(reader_metric(&metrics, "scan_io_data_bytes"), 0);
    }

    #[test]
    fn registers_scan_io_metrics_once_per_execution_plan() {
        let (filename, _schema) = write_scan_io_fixture();
        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());
        let runtime_env = session_ctx.runtime_env();
        let store = runtime_env
            .object_store(ObjectStoreUrl::local_filesystem())
            .unwrap();
        let metadata_cache = runtime_env.cache_manager.get_file_metadata_cache();
        let metrics = ExecutionPlanMetricsSet::new();
        let factory =
            EagerPageIndexReaderFactory::new(store, metadata_cache, ScanIoSource::Local, &metrics);

        for partition in 0..8 {
            factory
                .create_reader(partition, partitioned_file.clone(), None, &metrics)
                .unwrap();
        }

        let registered_metrics = metrics.clone_inner();
        let scan_io_metrics = registered_metrics
            .iter()
            .filter(|metric| metric.value().name().starts_with("scan_io_"))
            .collect::<Vec<_>>();
        assert_eq!(scan_io_metrics.len(), 12);
        for metric in scan_io_metrics {
            assert!(metric.labels().is_empty());
            assert_eq!(metric.partition(), None);
        }
    }

    #[tokio::test]
    async fn reports_object_store_read_amplification_after_range_coalescing() {
        let file_size = 524_416;
        let location = object_store::path::Path::from("coalesced.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(&location, Bytes::from(vec![0; file_size]).into())
            .await
            .unwrap();

        let session_ctx = Arc::new(SessionContext::new());
        let metadata_cache = session_ctx
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let metrics = ExecutionPlanMetricsSet::new();
        let factory = EagerPageIndexReaderFactory::new(
            store,
            metadata_cache,
            ScanIoSource::ObjectStore,
            &metrics,
        );
        let mut reader = factory
            .create_reader(
                0,
                PartitionedFile::new(location.to_string(), file_size as u64),
                None,
                &metrics,
            )
            .unwrap();
        let buffers = reader
            .get_byte_ranges(vec![0..64, 524_352..524_416])
            .await
            .unwrap();

        assert_eq!(buffers.iter().map(Bytes::len).sum::<usize>(), 128);
        assert_eq!(reader_metric(&metrics, "bytes_scanned"), 128);
        assert_eq!(reader_metric(&metrics, "scan_io_data_bytes"), 128);
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_bytes"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_object_store_get_calls"), 1);
        // Logical GETs do not imply coverage by the S3 HTTP connector.
        assert_eq!(reader_metric(&metrics, "scan_io_http_observed_gets"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_http_retries"), 0);
        assert_eq!(
            reader_metric(&metrics, "scan_io_object_store_get_requested_bytes"),
            file_size
        );
        assert_eq!(
            reader_metric(&metrics, "scan_io_object_store_response_bytes_read"),
            file_size
        );
    }

    #[tokio::test]
    async fn reports_object_store_footer_and_metadata_reads() {
        let (filename, _schema) = write_scan_io_fixture();
        let file_bytes = std::fs::read(filename).unwrap();
        let file_size = file_bytes.len();
        let footer_bytes = usize::try_from(u32::from_le_bytes(
            file_bytes[file_size - 8..file_size - 4].try_into().unwrap(),
        ))
        .unwrap();
        let location = object_store::path::Path::from("footer.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(&location, Bytes::from(file_bytes).into())
            .await
            .unwrap();

        let session_ctx = Arc::new(SessionContext::new());
        let metadata_cache = session_ctx
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let metrics = ExecutionPlanMetricsSet::new();
        let factory = EagerPageIndexReaderFactory::new(
            store,
            metadata_cache,
            ScanIoSource::ObjectStore,
            &metrics,
        );
        let mut reader = factory
            .create_reader(
                0,
                PartitionedFile::new(location.to_string(), file_size as u64),
                Some(512 * 1024),
                &metrics,
            )
            .unwrap();
        reader.get_metadata(None).await.unwrap();

        assert_eq!(reader_metric(&metrics, "scan_io_data_bytes"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_bytes"), file_size);
        assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 1);
        assert_eq!(
            reader_metric(&metrics, "scan_io_footer_bytes"),
            footer_bytes
        );
        assert_eq!(reader_metric(&metrics, "scan_io_object_store_get_calls"), 1);
        assert_eq!(
            reader_metric(&metrics, "scan_io_object_store_get_requested_bytes"),
            file_size
        );
        assert_eq!(
            reader_metric(&metrics, "scan_io_object_store_response_bytes_read"),
            file_size
        );
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_cache_misses"), 1);
    }

    #[tokio::test]
    async fn reports_plaintext_footer_before_page_index_read() {
        let (filename, _schema) = write_scan_io_fixture();
        let file_bytes = std::fs::read(filename).unwrap();
        let file_size = file_bytes.len();
        let footer_bytes = usize::try_from(u32::from_le_bytes(
            file_bytes[file_size - 8..file_size - 4].try_into().unwrap(),
        ))
        .unwrap();
        let location = object_store::path::Path::from("plaintext-footer.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(10),
                ..Default::default()
            },
        ));
        store
            .put(&location, Bytes::from(file_bytes).into())
            .await
            .unwrap();

        let session_ctx = Arc::new(SessionContext::new());
        let metadata_cache = session_ctx
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let metrics = ExecutionPlanMetricsSet::new();
        let factory = EagerPageIndexReaderFactory::new(
            store,
            metadata_cache,
            ScanIoSource::ObjectStore,
            &metrics,
        );
        let mut reader = factory
            .create_reader(
                0,
                PartitionedFile::new(location.to_string(), file_size as u64),
                Some(footer_bytes + 8),
                &metrics,
            )
            .unwrap();
        let metadata = reader.get_metadata(None);
        tokio::pin!(metadata);

        tokio::select! {
            result = &mut metadata => {
                panic!("metadata load completed before the page-index read: {result:?}");
            }
            () = async {
                while reader_metric(&metrics, "scan_io_object_store_get_calls") < 2 {
                    tokio::task::yield_now().await;
                }
            } => {
                assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 1);
                assert_eq!(reader_metric(&metrics, "scan_io_footer_bytes"), footer_bytes);
            }
        }

        metadata.await.unwrap();
        assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 1);
        assert_eq!(
            reader_metric(&metrics, "scan_io_footer_bytes"),
            footer_bytes
        );
    }

    #[tokio::test]
    async fn reports_plaintext_footer_when_prefetched_page_index_is_invalid() {
        let (filename, _schema) = write_scan_io_fixture();
        let mut file_bytes = std::fs::read(filename).unwrap();
        let file_size = file_bytes.len();
        let footer_bytes = usize::try_from(u32::from_le_bytes(
            file_bytes[file_size - 8..file_size - 4].try_into().unwrap(),
        ))
        .unwrap();
        let footer_start = file_size - 8 - footer_bytes;
        let footer =
            ParquetMetaDataReader::decode_metadata(&file_bytes[footer_start..file_size - 8])
                .unwrap();
        let column = footer.row_group(0).column(0);
        let index_start = usize::try_from(column.column_index_offset().unwrap()).unwrap();
        let index_bytes = usize::try_from(column.column_index_length().unwrap()).unwrap();
        file_bytes[index_start..index_start + index_bytes].fill(0xff);

        let location = object_store::path::Path::from("invalid-prefetched-page-index.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(&location, Bytes::from(file_bytes).into())
            .await
            .unwrap();

        let session_ctx = Arc::new(SessionContext::new());
        let metadata_cache = session_ctx
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let metrics = ExecutionPlanMetricsSet::new();
        let factory = EagerPageIndexReaderFactory::new(
            store,
            metadata_cache,
            ScanIoSource::ObjectStore,
            &metrics,
        );
        let mut reader = factory
            .create_reader(
                0,
                PartitionedFile::new(location.to_string(), file_size as u64),
                Some(512 * 1024),
                &metrics,
            )
            .unwrap();

        assert!(reader.get_metadata(None).await.is_err());
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_bytes"), file_size);
        assert_eq!(reader_metric(&metrics, "scan_io_object_store_get_calls"), 1);
        assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 1);
        assert_eq!(
            reader_metric(&metrics, "scan_io_footer_bytes"),
            footer_bytes
        );
    }

    #[tokio::test]
    async fn reports_encrypted_footer_before_key_retrieval() {
        assert_encrypted_footer_before_key_retrieval(0, false).await;
    }

    #[tokio::test]
    async fn does_not_report_encrypted_footer_before_payload_is_read() {
        assert_encrypted_footer_before_key_retrieval(512 * 1024, false).await;
    }

    #[tokio::test]
    async fn counts_complete_encrypted_footer_even_when_authentication_fails() {
        assert_encrypted_footer_before_key_retrieval(0, true).await;
    }

    async fn assert_encrypted_footer_before_key_retrieval(footer_padding: usize, corrupt: bool) {
        struct ObservingKeyRetriever {
            key: Vec<u8>,
            metrics: Arc<ExecutionPlanMetricsSet>,
            footer_bytes: usize,
        }

        impl KeyRetriever for ObservingKeyRetriever {
            fn retrieve_key(&self, _key_metadata: &[u8]) -> parquet::errors::Result<Vec<u8>> {
                assert_eq!(reader_metric(&self.metrics, "scan_io_footer_reads"), 1);
                assert_eq!(
                    reader_metric(&self.metrics, "scan_io_footer_bytes"),
                    self.footer_bytes
                );
                Ok(self.key.clone())
            }
        }

        let key = b"0123456789012345".to_vec();
        let encryption = FileEncryptionProperties::builder(key.clone())
            .with_footer_key_metadata(b"footer".to_vec())
            .build()
            .unwrap();
        let properties = WriterProperties::builder()
            .with_file_encryption_properties(encryption)
            .set_key_value_metadata((footer_padding > 0).then(|| {
                vec![KeyValue::new(
                    "padding".to_string(),
                    "x".repeat(footer_padding),
                )]
            }))
            .build();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let filename = get_temp_filename();
        let mut writer =
            ArrowWriter::try_new(File::create(&filename).unwrap(), schema, Some(properties))
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let mut file_bytes = std::fs::read(&filename).unwrap();
        let file_size = file_bytes.len();
        let footer_bytes = usize::try_from(u32::from_le_bytes(
            file_bytes[file_size - 8..file_size - 4].try_into().unwrap(),
        ))
        .unwrap();
        let location = object_store::path::Path::from("encrypted-footer.parquet");
        if corrupt {
            // Corrupt the encrypted payload's authentication tag, preserving its length/trailer
            // and key metadata. Complete I/O is counted before decryption is attempted.
            file_bytes[file_size - 9] ^= 1;
        }
        let store: Arc<dyn ObjectStore> = if footer_padding > 0 {
            assert!(footer_bytes > 512 * 1024);
            Arc::new(ThrottledStore::new(
                InMemory::new(),
                ThrottleConfig {
                    wait_get_per_call: Duration::from_millis(10),
                    ..Default::default()
                },
            ))
        } else {
            Arc::new(InMemory::new())
        };
        store
            .put(&location, Bytes::from(file_bytes).into())
            .await
            .unwrap();

        let session_ctx = Arc::new(SessionContext::new());
        let metadata_cache = session_ctx
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let metrics = Arc::new(ExecutionPlanMetricsSet::new());
        let factory = EagerPageIndexReaderFactory::new(
            store,
            metadata_cache,
            ScanIoSource::ObjectStore,
            &metrics,
        );
        let mut reader = factory
            .create_reader(
                0,
                PartitionedFile::new(location.to_string(), file_size as u64),
                Some(512 * 1024),
                &metrics,
            )
            .unwrap();
        let decryption =
            FileDecryptionProperties::with_key_retriever(Arc::new(ObservingKeyRetriever {
                key,
                metrics: Arc::clone(&metrics),
                footer_bytes,
            }))
            .build()
            .unwrap();
        let options = ArrowReaderOptions::new().with_file_decryption_properties(decryption);

        if footer_padding > 0 {
            let metadata = reader.get_metadata(Some(&options));
            tokio::pin!(metadata);

            tokio::select! {
                result = &mut metadata => {
                    panic!("metadata load completed before the second footer read: {result:?}");
                }
                () = async {
                    while reader_metric(&metrics, "scan_io_object_store_get_calls") < 2 {
                        tokio::task::yield_now().await;
                    }
                } => {
                    assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 0);
                    assert_eq!(reader_metric(&metrics, "scan_io_footer_bytes"), 0);
                }
            }

            metadata.await.unwrap();
        } else if corrupt {
            assert!(reader.get_metadata(Some(&options)).await.is_err());
        } else {
            reader.get_metadata(Some(&options)).await.unwrap();
        }

        assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 1);
        assert_eq!(
            reader_metric(&metrics, "scan_io_footer_bytes"),
            footer_bytes
        );
    }

    #[tokio::test]
    async fn does_not_report_footer_metrics_when_metadata_decoding_fails() {
        let (filename, _schema) = write_scan_io_fixture();
        let mut file_bytes = std::fs::read(&filename).unwrap();
        let file_size = file_bytes.len();
        let footer_bytes = usize::try_from(u32::from_le_bytes(
            file_bytes[file_size - 8..file_size - 4].try_into().unwrap(),
        ))
        .unwrap();
        file_bytes[file_size - 8 - footer_bytes..file_size - 8].fill(0xff);
        std::fs::write(&filename, file_bytes).unwrap();

        let session_ctx = Arc::new(SessionContext::new());
        let runtime_env = session_ctx.runtime_env();
        let store = runtime_env
            .object_store(ObjectStoreUrl::local_filesystem())
            .unwrap();
        let metadata_cache = runtime_env.cache_manager.get_file_metadata_cache();
        let metrics = ExecutionPlanMetricsSet::new();
        let factory =
            EagerPageIndexReaderFactory::new(store, metadata_cache, ScanIoSource::Local, &metrics);
        let mut reader = factory
            .create_reader(
                0,
                PartitionedFile::from_path(filename).unwrap(),
                Some(512 * 1024),
                &metrics,
            )
            .unwrap();

        assert!(reader.get_metadata(None).await.is_err());
        assert!(reader_metric(&metrics, "scan_io_metadata_bytes") > 0);
        assert_eq!(reader_metric(&metrics, "scan_io_footer_reads"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_footer_bytes"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_cache_hits"), 0);
        assert_eq!(reader_metric(&metrics, "scan_io_metadata_cache_misses"), 0);
    }

    #[tokio::test]
    async fn classifies_bloom_filter_reads_as_metadata() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(
                (0..500).map(|value| value * 2).collect::<Vec<i32>>(),
            ))],
        )
        .unwrap();
        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_bloom_filter_max_ndv(500)
            .set_bloom_filter_fpp(0.0001)
            .build();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(501)))),
        ));
        let session_ctx = Arc::new(SessionContext::new());
        let scan = init_test_scan(
            Arc::clone(&schema),
            schema,
            PartitionedFile::from_path(filename).unwrap(),
            None,
            Some(vec![filter]),
            &session_ctx,
        );
        drain_scan(&scan, &session_ctx).await;

        let bloom_bytes = scan_metric(&scan, "bytes_scanned");
        assert!(bloom_bytes > 0);
        assert_eq!(scan_metric(&scan, "scan_io_data_bytes"), 0);
        assert!(scan_metric(&scan, "scan_io_metadata_bytes") >= bloom_bytes);
    }

    /// A bloom filter holds the bits of each value, so `-0.0` and `0.0` are separate entries in it,
    /// while Spark's `=` matches either zero. A data filter that only prunes (no row-level
    /// pushdown) probes the filter for both zeros, so the row group holding `-0.0` and no `0.0`
    /// is read for `d = 0.0` and for `d = -0.0`, and a value the filter does not hold still
    /// prunes it. The column statistics cover all three values, so only the bloom filter prunes.
    #[tokio::test]
    async fn bloom_filter_pruning_matches_either_signed_zero() {
        use arrow::array::Float64Array;
        use datafusion::physical_plan::metrics::MetricValue;
        use datafusion_comet_spark_expr::{spark_comparison, FloatOperands};

        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![-1.0, -0.0, 1.0]))],
        )
        .unwrap();
        let filename = get_temp_filename()
            .as_path()
            .as_os_str()
            .to_str()
            .unwrap()
            .to_string();
        let props = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .build();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let session_ctx = Arc::new(SessionContext::new());
        for (value, read) in [(-0.0, true), (0.0, true), (0.5, false)] {
            let filter = spark_comparison(
                Arc::new(Column::new("d", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Float64(Some(value)))),
                &schema,
                FloatOperands::Raw,
            )
            .unwrap();
            let scan = init_test_scan(
                Arc::clone(&schema),
                Arc::clone(&schema),
                PartitionedFile::from_path(filename.clone()).unwrap(),
                None,
                Some(vec![filter]),
                &session_ctx,
            );
            let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
            let mut rows = 0;
            while let Some(batch) = stream.next().await {
                rows += batch.unwrap().num_rows();
            }
            let bloom_filter = scan
                .metrics()
                .unwrap()
                .sum_by_name("row_groups_pruned_bloom_filter");
            let Some(MetricValue::PruningMetrics {
                pruning_metrics, ..
            }) = bloom_filter
            else {
                panic!("missing bloom filter pruning metrics: {bloom_filter:?}");
            };
            let expected = if read { (0, 1, 3) } else { (1, 0, 0) };
            assert_eq!(
                (pruning_metrics.pruned(), pruning_metrics.matched(), rows),
                expected,
                "d = {value:?}"
            );
        }
    }

    #[tokio::test]
    async fn reports_projected_and_predicate_pruned_data_io() {
        let (filename, schema) = write_scan_io_fixture();
        let partitioned_file = PartitionedFile::from_path(filename).unwrap();
        let session_ctx = Arc::new(SessionContext::new());

        let full_scan = init_test_scan(
            Arc::clone(&schema),
            Arc::clone(&schema),
            partitioned_file.clone(),
            None,
            None,
            &session_ctx,
        );
        drain_scan(&full_scan, &session_ctx).await;

        let projected_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let projected_scan = init_test_scan(
            Arc::clone(&projected_schema),
            Arc::clone(&schema),
            partitioned_file.clone(),
            Some(vec![0]),
            None,
            &session_ctx,
        );
        drain_scan(&projected_scan, &session_ctx).await;

        let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(500)))),
        ));
        let filtered_scan = init_test_scan(
            projected_schema,
            schema,
            partitioned_file,
            Some(vec![0]),
            Some(vec![filter]),
            &session_ctx,
        );
        drain_scan(&filtered_scan, &session_ctx).await;

        let full_data = scan_metric(&full_scan, "scan_io_data_bytes");
        let projected_data = scan_metric(&projected_scan, "scan_io_data_bytes");
        let filtered_data = scan_metric(&filtered_scan, "scan_io_data_bytes");
        assert!(
            projected_data < full_data,
            "projection should request fewer data bytes: projected={projected_data}, full={full_data}"
        );
        assert!(
            filtered_data < projected_data,
            "row-group pruning should request fewer data bytes: filtered={filtered_data}, projected={projected_data}"
        );

        for scan in [&full_scan, &projected_scan, &filtered_scan] {
            assert_eq!(
                scan_metric(scan, "bytes_scanned"),
                scan_metric(scan, "scan_io_data_bytes")
            );
            assert_eq!(scan_metric(scan, "scan_io_object_store_get_calls"), 0);
            assert_eq!(
                scan_metric(scan, "scan_io_object_store_get_requested_bytes"),
                0
            );
            assert_eq!(
                scan_metric(scan, "scan_io_object_store_response_bytes_read"),
                0
            );
        }
    }

    /// Stores `url_a` and `url_b` of one `RuntimeEnv` each get a different file at the same path
    /// with the same byte length. `FileMetadataCache` is keyed by the path alone and an entry is
    /// valid when size and `last_modified` match, and every scan file carries the epoch as
    /// `last_modified`, so store B's scan must not be answered from store A's footer. A second
    /// scan of store A must still be answered from the footer its first scan cached.
    async fn assert_stores_do_not_share_cached_metadata(
        session_ctx: Arc<SessionContext>,
        url_a: ObjectStoreUrl,
        url_b: ObjectStoreUrl,
    ) {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        // Two row groups of 500 fixed-width values, no dictionary and no compression, so the two
        // files differ only in the values and in the statistics the footer records for them.
        let write = |first: i32| -> Vec<u8> {
            let props = WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_max_row_group_row_count(Some(500))
                .build();
            let mut bytes = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), Some(props)).unwrap();
            for start in [first, first + 1_000] {
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from(
                        (start..start + 500).collect::<Vec<i32>>(),
                    ))],
                )
                .unwrap();
                writer.write(&batch).unwrap();
            }
            writer.close().unwrap();
            bytes
        };
        // Store A holds 0..500 and 1000..1500, store B holds 5000..5500 and 6000..6500.
        let bytes_a = write(0);
        let bytes_b = write(5_000);
        assert_eq!(
            bytes_a.len(),
            bytes_b.len(),
            "the files must be the same size"
        );
        assert_ne!(bytes_a, bytes_b);
        let size = bytes_a.len() as u64;

        let location = "data/part-0.parquet";
        for (url, bytes) in [(&url_a, bytes_a), (&url_b, bytes_b)] {
            session_ctx
                .runtime_env()
                .object_store(url)
                .unwrap()
                .put(
                    &object_store::path::Path::from(location),
                    Bytes::from(bytes).into(),
                )
                .await
                .unwrap();
        }

        // (rows, metadata cache hits, footer reads) of a scan of `a >= 5000` over `url`.
        let scan = |url: ObjectStoreUrl| {
            let schema = Arc::clone(&schema);
            let session_ctx = Arc::clone(&session_ctx);
            // The file the planner's `get_partitioned_files` builds: the epoch as `last_modified`.
            let file = PartitionedFile::new_with_range(location.to_string(), size, 0, size as i64);
            let filter: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::GtEq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(5_000)))),
            ));
            async move {
                let scan = init_datasource_exec(
                    Arc::clone(&schema),
                    Some(schema),
                    None,
                    url,
                    ObjectStoreBackend::Remote,
                    vec![vec![file]],
                    None,
                    Some(vec![filter]),
                    None,
                    "UTC",
                    true,
                    false,
                    false,
                    false,
                    false,
                    &session_ctx,
                    false,
                    false,
                    false,
                    false,
                    "",
                    "",
                )
                .unwrap();
                let mut rows = 0;
                let mut stream = scan.execute(0, session_ctx.task_ctx()).unwrap();
                while let Some(batch) = stream.next().await {
                    rows += batch.unwrap().num_rows();
                }
                (
                    rows,
                    scan_metric(&scan, "scan_io_metadata_cache_hits"),
                    scan_metric(&scan, "scan_io_footer_reads"),
                )
            }
        };

        assert_eq!(scan(url_a.clone()).await, (0, 0, 1), "store A");
        assert_eq!(
            scan(url_b).await,
            (1_000, 0, 1),
            "store B's scan was answered from store A's footer"
        );
        assert_eq!(
            scan(url_a).await,
            (0, 1, 0),
            "store A's second scan did not reuse the footer its first scan cached"
        );
    }

    #[tokio::test]
    async fn same_path_and_size_in_two_stores_do_not_share_cached_metadata() {
        let session_ctx = Arc::new(SessionContext::new());
        let url_a = ObjectStoreUrl::parse("s3://bucket-a").unwrap();
        let url_b = ObjectStoreUrl::parse("s3://bucket-b").unwrap();
        for url in [&url_a, &url_b] {
            session_ctx
                .runtime_env()
                .register_object_store(url.as_ref(), Arc::new(InMemory::new()));
        }
        assert_stores_do_not_share_cached_metadata(session_ctx, url_a, url_b).await;
    }

    /// Two ABFS containers of one account differ only in the userinfo of the store URL, which
    /// `CometObjectStoreRegistry` keeps and DataFusion's `ObjectStoreUrl` handling may drop.
    /// Seeds and removes two in-memory object store cache entries; no remote requests are made.
    #[tokio::test]
    async fn same_path_and_size_in_two_abfs_containers_do_not_share_cached_metadata() {
        let options = HashMap::from([
            ("comet.azure.resolution".to_string(), "resolved".to_string()),
            ("comet.azure.auth.type".to_string(), "SharedKey".to_string()),
            ("fs.azure.account.key".to_string(), "c2VjcmV0".to_string()),
        ]);
        let runtime = RuntimeEnvBuilder::new()
            .with_object_store_registry(Arc::new(CometObjectStoreRegistry::default()))
            .build_arc()
            .unwrap();
        let account = "metadatacache.dfs.core.windows.net";
        let register = |container: &str| {
            let key = (
                format!("abfss://{container}@{account}"),
                hash_object_store_configs(&options),
                false,
            );
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            object_store_cache()
                .write()
                .unwrap()
                .insert(key.clone(), Arc::clone(&store));
            let (url, _, backend) = prepare_object_store_with_configs(
                Arc::clone(&runtime),
                format!("abfss://{container}@{account}/file.parquet"),
                &options,
            )
            .unwrap();
            object_store_cache().write().unwrap().remove(&key);
            assert_eq!(backend, ObjectStoreBackend::Remote);
            assert!(Arc::ptr_eq(&runtime.object_store(&url).unwrap(), &store));
            url
        };
        let url_a = register("container-a");
        let url_b = register("container-b");

        let session_ctx = Arc::new(SessionContext::new_with_config_rt(
            SessionConfig::new(),
            runtime,
        ));
        assert_stores_do_not_share_cached_metadata(session_ctx, url_a, url_b).await;
    }
}
