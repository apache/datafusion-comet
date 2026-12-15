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

use crate::parquet::cast_column::CometCastColumnExpr;
use crate::parquet::datetime_rebase::{
    resolve_file_rebase_policies, wrap_datetime_rebase, FileRebasePolicies, RebaseReadMode,
    SessionRebaseModes,
};
use crate::parquet::field_resolver::{duplicate_name_error, FieldClaim, FieldResolver};
use crate::parquet::name_fold::{fold_name, fold_names, fold_schema_names};
use crate::parquet::parquet_support::{
    duplicate_parquet_field_error, field_id, is_binary_string_source, match_struct_fields,
    spark_parquet_convert, SparkParquetOptions,
};
use arrow::array::new_empty_array;
use arrow::compute::can_cast_types;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ColumnarValue;
use datafusion::scalar::ScalarValue;
use datafusion_comet_common::SparkError;
use datafusion_comet_spark_expr::{Cast, SparkCastOptions};
use datafusion_physical_expr_adapter::{
    replace_columns_with_literals, DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter,
    PhysicalExprAdapterFactory,
};
use itertools::Itertools;
use parquet::variant::VariantType;
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Display};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Factory for creating Spark-compatible physical expression adapters.
///
/// This factory creates adapters that rewrite expressions at planning time
/// to inject Spark-compatible casts where needed.
#[derive(Clone, Debug)]
pub struct SparkPhysicalExprAdapterFactory {
    /// Spark-specific parquet options for type conversions
    parquet_options: SparkParquetOptions,
    /// Default values for columns that may be missing from the physical schema.
    /// The key is the Column (containing name and index).
    default_values: Option<HashMap<Column, ScalarValue>>,
    /// The Spark read schema (`requiredSchema`), which is what Spark clips the Parquet schema to
    /// before converting it. The logical file schema can be wider: Spark's schema pruning keeps
    /// unrequested top-level fields in the relation's data schema, and Comet passes that whole
    /// schema with a separate projection. Roots outside this schema are never converted by
    /// Spark, so the VARIANT annotation check skips them. `None` checks every root.
    required_schema: Option<SchemaRef>,
}

impl SparkPhysicalExprAdapterFactory {
    /// Create a new factory with the given options.
    pub fn new(
        parquet_options: SparkParquetOptions,
        default_values: Option<HashMap<Column, ScalarValue>>,
    ) -> Self {
        Self {
            parquet_options,
            default_values,
            required_schema: None,
        }
    }

    /// Restrict the VARIANT annotation check to the roots Spark actually reads.
    pub fn with_required_schema(mut self, required_schema: SchemaRef) -> Self {
        self.required_schema = Some(required_schema);
        self
    }
}

/// Returns true when casting `physical_type` to `target_type` is a *pure* structural
/// narrowing (dropping unrequested struct/list fields, no leaf-level value reinterpretation)
/// that DataFusion's own `datafusion_common::nested_struct::cast_column` already computes
/// identically to Comet's `spark_parquet_convert`. `ColumnarValue::cast_to` (the function a
/// plain, un-swapped `CastExpr` runs at execution time; see
/// datafusion/expr-common/src/columnar_value.rs) routes to that same function whenever
/// `datafusion_common::nested_struct::requires_nested_struct_cast` holds, matching arbitrary
/// struct/list fields by name, null-filling missing target fields, and dropping extra source
/// fields, exactly the shape apache/datafusion-comet#4859 needs pruned. Confirmed
/// byte-identical to `spark_parquet_convert` for the covered shapes by
/// `test::nested_struct_narrowing_cast_matches_datafusion_generic_cast`.
///
/// When this returns `true`, `replace_with_spark_cast` leaves DataFusion's `CastExpr` in
/// place instead of swapping in `CometCastColumnExpr`, so DataFusion's leaf-pruning
/// (`build_projection_read_plan`'s cast-clipping, apache/datafusion#24090) can see the cast
/// and read only the requested Parquet leaves, instead of falling back to a full-column read
/// because it can't recognize `CometCastColumnExpr`.
/// This is also a decoder-safety obligation: returning true bypasses full-subtree duplicate
/// validation, so every omitted sibling must actually be clipped from the read.
///
/// This is deliberately an allow list, not a deny list: it only recurses through the two
/// container shapes `nested_struct::cast_column` actually implements (Struct, List /
/// LargeList), and requires every leaf it bottoms out at to be an *exact* type match. Pruning
/// (the only case this predicate needs to cover, see apache/datafusion-comet#4859) only
/// changes which struct/list fields are kept, never a leaf's type, so exact-match leaves are
/// sufficient. A deny list here (enumerate every case where Comet's nested cast differs from
/// Arrow's, allow everything else) would fail open: a future addition to
/// `parquet_convert_array` that this predicate does not know to also exclude would silently
/// start producing wrong results instead of just missing an optimization.
fn is_pure_structural_narrowing(
    physical_type: &DataType,
    target_type: &DataType,
    parquet_options: &SparkParquetOptions,
) -> DataFusionResult<bool> {
    Ok(match (physical_type, target_type) {
        (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
            // Comet matches by Parquet field id first when the target carries one;
            // DataFusion's generic cast has no field-id concept, so any field-id-bearing
            // target field is a potential divergence.
            if parquet_options.use_field_id && target_fields.iter().any(|f| field_id(f).is_some()) {
                return Ok(false);
            }
            // Fold the source field names once (O(sources), not O(targets x sources)), matching
            // this file's bulk-fold convention.
            let source_folded: Vec<String> = source_fields
                .iter()
                .map(|f| fold_name(f.name(), parquet_options.case_sensitive))
                .collect::<DataFusionResult<_>>()?;
            // Read schemas with duplicate sibling names are declined by the JVM scan checks.
            for target_field in target_fields {
                // DataFusion's retained `CastExpr` resolves struct fields by *exact* name, so
                // keeping it is only sound when Spark's configured resolver would pick the same
                // single source field. Two requirements:
                //
                // 1. An exact-name match must exist. `nested_struct::cast_column` matches by exact
                //    name, so a target Comet would resolve only case-insensitively (or null-fill as
                //    missing) must not keep the cast. This also sidesteps the missing-field
                //    nullability divergence: DataFusion errors on a missing non-nullable target,
                //    Comet null-fills unconditionally.
                // 2. The target must fold to exactly one source field under the configured
                //    resolver. `struct<id,ID>` projecting `id` case-insensitively is ambiguous;
                //    Spark and Comet's converter reject it, but DataFusion's cast would silently
                //    return the exact-case field, so the cast must not be retained.
                let folded_target = fold_name(target_field.name(), parquet_options.case_sensitive)?;
                let resolver_matches = source_folded
                    .iter()
                    .filter(|&f| f == &folded_target)
                    .count();
                if resolver_matches != 1 {
                    return Ok(false);
                }
                let Some(source_field) = source_fields
                    .iter()
                    .find(|f| f.name() == target_field.name())
                else {
                    return Ok(false);
                };
                if !is_pure_structural_narrowing(
                    source_field.data_type(),
                    target_field.data_type(),
                    parquet_options,
                )? {
                    return Ok(false);
                }
            }
            true
        }
        (DataType::List(source_item), DataType::List(target_item))
        | (DataType::LargeList(source_item), DataType::LargeList(target_item)) => {
            is_pure_structural_narrowing(
                source_item.data_type(),
                target_item.data_type(),
                parquet_options,
            )?
        }
        // Map is excluded structurally, not by the equality check below: `replace_with_spark_cast`
        // only reaches this predicate after its own top-level `physical_type == target_type`
        // check, but `is_pure_structural_narrowing` is tested (and may be called) independently
        // of that guard, so an equal Map must not slip through here either.
        (DataType::Map(_, _), _) | (_, DataType::Map(_, _)) => false,
        // Every other shape, including Dictionary and any leaf-level type change (timestamp
        // tz relabeling, `nanosAsLong`, decimal/numeric promotion, and so on), must be an
        // exact match. Comet's nested cast handling for those shapes carries Spark-specific
        // value or matching semantics that `nested_struct::cast_column` does not replicate,
        // and none of them arise from pruning alone.
        _ => physical_type == target_type,
    })
}

/// `field` under `name`, keeping everything else the file says about it.
fn renamed_field(field: &FieldRef, name: impl Into<String>) -> FieldRef {
    Arc::new(field.as_ref().clone().with_name(name))
}

/// `field` under the name of the logical field that selected it, recording the
/// `logical name -> physical name` pair so the adapter can restore the physical name.
fn rename_to_logical(
    field: &FieldRef,
    logical_name: &str,
    name_map: &mut HashMap<String, String>,
) -> FieldRef {
    if field.name() == logical_name {
        return Arc::clone(field);
    }
    name_map.insert(logical_name.to_string(), field.name().clone());
    renamed_field(field, logical_name)
}

/// Remap physical schema field names to match logical schema field names. Mirrors Spark's
/// `clipParquetGroupFields`: when id matching is enabled, a logical field carrying
/// `PARQUET:field_id` resolves only by id, never falling back to name if the id is missing.
/// Other fields resolve by name using the configured case sensitivity. `resolver` resolves
/// the logical root fields against the physical ones.
///
/// The remap only changes top-level field NAMES so that `DefaultPhysicalExprAdapter`'s
/// exact-name lookup hits. Indices, types, nullability, and metadata stay as in the file.
/// Returns the rewritten schema and a `logical_name -> original_physical_name` map used
/// downstream to restore the original physical names before stream consumption.
fn remap_physical_schema(
    resolver: &FieldResolver,
) -> DataFusionResult<(SchemaRef, HashMap<String, String>)> {
    let resolutions = resolver.file_claims()?;

    // Placeholder names for shadowed file columns, Spark's `generateFakeColumnName`. A
    // placeholder skips every folded logical and physical name, the names downstream lookups
    // compare, so no requested column can reach a shadowed column through its placeholder, even
    // one whose name differs from the placeholder only in case. Most reads shadow nothing, so
    // the reserved names are gathered only when one does.
    let reserved: HashSet<&str> = if resolutions.contains(&FieldClaim::Shadowed) {
        resolver
            .requested_folded()
            .iter()
            .chain(resolver.file_folded())
            .map(String::as_str)
            .collect()
    } else {
        HashSet::new()
    };
    let mut placeholders: usize = 0;
    let mut placeholder = || loop {
        placeholders += 1;
        let name = format!("__comet_unmatched_field_id_{placeholders}");
        if !reserved.contains(name.as_str()) {
            break name;
        }
    };

    let mut name_map: HashMap<String, String> = HashMap::new();
    let remapped_fields: Vec<FieldRef> = resolver
        .file_fields()
        .iter()
        .zip(resolutions)
        .map(|(field, resolution)| match resolution {
            FieldClaim::IdMatch(logical) | FieldClaim::NameMatch(logical) => {
                let logical_name = resolver.requested_fields()[logical].name();
                rename_to_logical(field, logical_name, &mut name_map)
            }
            FieldClaim::Shadowed => renamed_field(field, placeholder()),
            FieldClaim::Unchanged => Arc::clone(field),
        })
        .collect();

    Ok((Arc::new(Schema::new(remapped_fields)), name_map))
}

/// Format an Arrow `DataType` as Spark's catalog string (e.g. `Int64` -> `bigint`),
/// so SchemaColumnConvertNotSupportedException messages match Spark's vectorized reader.
fn spark_catalog_name(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 => "tinyint".to_string(),
        DataType::Int16 => "smallint".to_string(),
        DataType::Int32 => "int".to_string(),
        DataType::Int64 => "bigint".to_string(),
        DataType::Float32 => "float".to_string(),
        DataType::Float64 => "double".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 => "string".to_string(),
        DataType::Binary | DataType::LargeBinary => "binary".to_string(),
        DataType::Date32 => "date".to_string(),
        DataType::Timestamp(_, Some(_)) => "timestamp".to_string(),
        DataType::Timestamp(_, None) => "timestamp_ntz".to_string(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
            format!("decimal({p},{s})")
        }
        // Spark's `catalogString` for the complex types (e.g. `array<int>`), so a
        // scalar-vs-complex rejection reads like Spark's.
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => {
            format!("array<{}>", spark_catalog_name(item.data_type()))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!(
                "map<{},{}>",
                spark_catalog_name(kv[0].data_type()),
                spark_catalog_name(kv[1].data_type())
            ),
            _ => "unknown".to_string(),
        },
        DataType::Struct(fields) => format!(
            "struct<{}>",
            fields
                .iter()
                .map(|f| format!("{}:{}", f.name(), spark_catalog_name(f.data_type())))
                .collect::<Vec<_>>()
                .join(",")
        ),
        _ => "unknown".to_string(),
    }
}

/// Format an Arrow `DataType` as the Parquet primitive type name
/// (e.g. `Int64` -> `INT64`, matching `PrimitiveTypeName.toString()` in parquet-mr).
fn parquet_primitive_name(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 | DataType::Int16 | DataType::Int32 => "INT32",
        DataType::Int64 => "INT64",
        DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => "BINARY",
        // Spark stores DATE as INT32 with a DATE logical-type annotation.
        DataType::Date32 => "INT32",
        // Spark stores TIMESTAMP as INT64 with a timestamp annotation, or as
        // INT96 (legacy nanos). arrow-rs surfaces both as `Timestamp`; without
        // the original physical name we report INT64, which matches the
        // common case.
        DataType::Timestamp(_, _) => "INT64",
        // Mirror Spark's `SparkToParquetSchemaConverter` decimal mapping:
        // precision 1-9 -> INT32, 10-18 -> INT64, 19+ -> FIXED_LEN_BYTE_ARRAY.
        DataType::Decimal128(p, _) | DataType::Decimal256(p, _) => {
            if *p <= 9 {
                "INT32"
            } else if *p <= 18 {
                "INT64"
            } else {
                "FIXED_LEN_BYTE_ARRAY"
            }
        }
        _ => "UNKNOWN",
    }
}

fn is_string_or_binary(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
    )
}

/// Approximate Spark's `DataType.sql` for the variant rejection message. `spark_catalog_name`
/// bottoms out at "unknown" for nested types, which is exactly the shape a hand-written Variant
/// read schema has, so the nested cases are spelled out here.
///
/// This is close to `DataType.sql` but not identical. Spark's `StructField.sql` wraps names in
/// `QuotingUtils.quoteIfNeeded` and appends the nullability and comment DDL, none of which is
/// reproduced here, so a field named `has space` renders bare. The whole message already differs
/// from Spark's by design (see `variant_annotation_err`), and the rendering exists to tell a user
/// which type they asked for, so it is kept simple rather than made byte-identical.
fn spark_read_type_name(dt: &DataType) -> String {
    match dt {
        DataType::Struct(fields) => {
            let rendered = fields
                .iter()
                .map(|field| {
                    format!(
                        "{}: {}",
                        field.name(),
                        spark_read_type_name(field.data_type())
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("STRUCT<{rendered}>")
        }
        DataType::List(item) | DataType::LargeList(item) => {
            format!("ARRAY<{}>", spark_read_type_name(item.data_type()))
        }
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => format!(
                "MAP<{}, {}>",
                spark_read_type_name(fields[0].data_type()),
                spark_read_type_name(fields[1].data_type())
            ),
            other => format!("MAP<{}>", spark_read_type_name(other)),
        },
        other => spark_catalog_name(other).to_uppercase(),
    }
}

/// Build the carrier for a Parquet field whose VARIANT logical type annotation is incompatible
/// with the requested Spark read type. The JVM shim turns these into Spark's
/// `_LEGACY_ERROR_TEMP_3071` `AnalysisException`.
///
/// `column` is the dotted path to the offending field. Spark's own message interpolates the
/// Parquet `Type` itself, roughly `optional group v (VARIANT(1)) { ... }`, so the two messages
/// deliberately differ. `ParquetVariantShreddingSuite` matches on `Invalid Spark read type` and
/// accepts either, and a path is the more useful of the two once the field is nested.
fn variant_annotation_err(column: &str, target_type: &DataType) -> DataFusionError {
    DataFusionError::External(Box::new(SparkError::ParquetVariantAnnotationMismatch {
        file_path: String::new(),
        column: column.to_string(),
        spark_type: spark_read_type_name(target_type),
    }))
}

/// Whether `field` is marked as a Variant. On a physical field the marker is the Parquet VARIANT
/// logical type annotation, which arrow-rs surfaces as the `arrow.parquet.variant` Arrow
/// extension type for struct fields, list elements and map values alike. On a requested field it
/// is the same marker Comet's serde applies for `VariantType`. `check_variant_annotation` relies
/// on both sides using it, so it compares them through this one predicate.
///
/// The marker does not carry the annotation's spec version, and Spark keys its handling off that
/// version. `ParquetToSparkSchemaConverter.convertGroupField` matches
/// `case v: VariantLogicalTypeAnnotation if v.getSpecVersion == 1`, and an annotation failing
/// that guard falls through to `case _ => throw unrecognizedParquetTypeError(...)`, which is
/// `PARQUET_TYPE_NOT_RECOGNIZED`. arrow-rs matches `LogicalType::Variant(_)` for any version, so
/// this predicate cannot tell the two apart. Spark's writer emits version 1. An Arrow-based
/// writer emits no version at all, which parquet-java reads back as 0.
///
/// Both engines therefore reject a non-v1 annotation, with different error classes: Spark raises
/// `PARQUET_TYPE_NOT_RECOGNIZED` and Comet raises `_LEGACY_ERROR_TEMP_3071`.
/// `variant_annotation_without_a_spec_version_is_also_rejected` pins that.
///
/// The one behavioral gap is `ignore_variant_annotation` on a non-v1 annotation. Spark's guard
/// fails before it reaches its own ignore branch, so Spark still raises
/// `PARQUET_TYPE_NOT_RECOGNIZED`, while Comet skips the check entirely and reads the plain
/// struct. Comet is the more permissive of the two there. Closing it means either reading the
/// version from the Parquet schema or arrow-rs carrying it on the extension type.
fn is_variant_marked(field: &Field) -> bool {
    field.has_valid_extension_type::<VariantType>()
}

/// Reject reading a Parquet field that carries the VARIANT logical type annotation as anything
/// other than Spark's `VariantType`, mirroring the `checkConversionRequirement` in Spark's
/// `ParquetToSparkSchemaConverter.convertGroupField`.
///
/// Comet's scan never runs Spark's schema converter, so this is the only place the file's
/// annotation is ever compared against the requested type. The two sides are compared
/// symmetrically through `is_variant_marked`: a marked request is a legitimate Variant read (see
/// `parquet_exec::init_datasource_exec`'s `projects_variant`) and must not be rejected.
/// Identifying a Variant by its `value`/`metadata` child names instead would misclassify ordinary
/// structs, which is what apache/datafusion-comet#5741 rules out.
///
/// Runs once per file when the reader opens it, before any row group is inspected, so a file with
/// no row groups is rejected too. That matches Spark, which rejects while converting the schema,
/// and is the opposite of the type-promotion checks in this module, which `RejectOnNonEmpty`
/// defers to execution to match Spark's per-row-group behavior.
fn check_variant_annotation(
    logical: &FieldRef,
    physical: &FieldRef,
    parquet_options: &SparkParquetOptions,
    path: &mut Vec<String>,
) -> DataFusionResult<()> {
    path.push(logical.name().clone());
    if is_variant_marked(physical) && !is_variant_marked(logical) {
        return Err(variant_annotation_err(&path.join("."), logical.data_type()));
    }
    match (logical.data_type(), physical.data_type()) {
        (DataType::Struct(logical_fields), DataType::Struct(physical_fields)) => {
            // Resolve nested fields exactly as `spark_parquet_convert` does when it reads them,
            // including field-id precedence and case folding, so the field inspected here is the
            // one the read pulls from the file. A logical field with no counterpart in the file is
            // null-filled and carries no annotation to check.
            //
            // A resolution failure means duplicate or case-ambiguous children, which is the read
            // `check_decoded_field_names` and the nested convert already reject, each with the
            // error Spark raises for its own case (#5786). No pairing exists to inspect, so leave
            // the rejection to them rather than pre-empting it with this error at plan time.
            if let Ok(physical_indices) =
                match_struct_fields(physical_fields, logical_fields, parquet_options)
            {
                // Inspect a selection that lost its file field to an id match or a shadow too:
                // `check_nested_conversion` below validates those as well, and the annotation is
                // the file's whether or not the runtime replaces this field's value with NULL.
                for (logical_child, (physical_index, _)) in
                    logical_fields.iter().zip(physical_indices.iter())
                {
                    if let Some(i) = physical_index {
                        check_variant_annotation(
                            logical_child,
                            &physical_fields[i],
                            parquet_options,
                            path,
                        )?;
                    }
                }
            }
        }
        (DataType::List(logical_item), DataType::List(physical_item))
        | (DataType::LargeList(logical_item), DataType::LargeList(physical_item))
        | (DataType::List(logical_item), DataType::LargeList(physical_item))
        | (DataType::LargeList(logical_item), DataType::List(physical_item)) => {
            check_variant_annotation(logical_item, physical_item, parquet_options, path)?;
        }
        (DataType::Map(logical_entries, _), DataType::Map(physical_entries, _)) => {
            // Map children are read by position, not by name: `MapArray::keys` and `values` take
            // columns 0 and 1, and Spark's converter takes `getChild(0)` and `getChild(1)`. The
            // file may name them anything, so pair them positionally rather than through
            // `match_struct_fields`.
            if let (DataType::Struct(logical_children), DataType::Struct(physical_children)) =
                (logical_entries.data_type(), physical_entries.data_type())
            {
                path.push(logical_entries.name().clone());
                for (logical_child, physical_child) in
                    logical_children.iter().zip(physical_children.iter())
                {
                    check_variant_annotation(logical_child, physical_child, parquet_options, path)?;
                }
                path.pop();
            }
        }
        _ => {}
    }
    path.pop();
    Ok(())
}

/// Build a Spark-shaped `SchemaColumnConvertNotSupportedException` carrier for a
/// rejected Parquet -> Spark conversion. `column` is the Spark-style column path (`a`, or
/// `s, x` for a nested leaf); the bracketed wrapping mirrors
/// `Arrays.toString(descriptor.getPath())` in Spark's vectorized reader.
fn parquet_schema_convert_err(
    column: &str,
    physical_type: &DataType,
    target_type: &DataType,
) -> DataFusionError {
    DataFusionError::External(Box::new(SparkError::ParquetSchemaConvert {
        file_path: String::new(),
        column: format!("[{}]", column),
        physical_type: parquet_primitive_name(physical_type).to_string(),
        spark_type: spark_catalog_name(target_type),
    }))
}

/// Build a `RejectOnNonEmpty` expr wrapping `child`. The rejection fires only
/// when the input batch is non-empty (mirrors Spark's per-row-group check).
/// `column` is the Spark-style column path, as for [`parquet_schema_convert_err`].
fn reject_on_non_empty_expr(
    child: Arc<dyn PhysicalExpr>,
    target_field: &FieldRef,
    column: &str,
    physical_type: &DataType,
    target_type: &DataType,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(RejectOnNonEmpty {
        child,
        target_field: Arc::clone(target_field),
        column: format!("[{}]", column),
        physical_type: parquet_primitive_name(physical_type).to_string(),
        spark_type: spark_catalog_name(target_type),
    })
}

/// Outcome of checking one Parquet (physical) -> Spark (logical) type pair against the
/// conversion rules of Spark's vectorized Parquet reader. A pair Spark rejects when it opens
/// the file, before it decodes anything, is an error from [`check_field_conversion`] instead.
enum ConversionCheck {
    /// Spark has an updater for the pair (for a same-shape complex pair: for every leaf).
    Accept,
    /// Spark rejects the pair, but only while decoding a row group, so the rejection is
    /// deferred to runtime via [`RejectOnNonEmpty`] (SPARK-26709). A file with nothing to
    /// decode, empty or with every row group pruned, reads. Carries the offending
    /// leaf's column path and physical / requested types for the error message.
    RejectOnNonEmpty {
        column: String,
        physical_type: DataType,
        target_type: DataType,
    },
}

/// Whether Parquet stores `data_type` as a group: a struct, a list or a map.
fn is_complex(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
    )
}

/// Check a pair that [`check_field_conversion`] doesn't walk: two primitives, or two types of
/// different shape. `column` is the Spark-style column path used in the error (`a` for a
/// top-level column, `s, x` for a nested leaf, mirroring `Arrays.toString(descriptor.getPath())`).
///
/// A shape mismatch (e.g. TIMESTAMP read as ARRAY<TIMESTAMP>, or STRUCT read as ARRAY) fails
/// when Spark opens the file if Spark can't clip the file's type to the requested one: a group
/// read as another type (`ParquetToSparkSchemaConverter`), or a primitive read as a struct, or
/// as an array or map with a complex element (`ParquetReadSupport.clipParquetType`). Every
/// other pair Spark rejects, including a primitive read as an array or map of primitives
/// (SPARK-45604), is rejected only by `getUpdater`, which Spark calls while decoding a row
/// group, so the rejection is deferred to runtime (#6506).
fn check_leaf_conversion(
    physical_type: &DataType,
    target_type: &DataType,
    column: &str,
    options: &SparkParquetOptions,
    nanos_timestamp: bool,
) -> DataFusionResult<ConversionCheck> {
    if physical_type == target_type {
        return Ok(ConversionCheck::Accept);
    }
    if is_complex(physical_type) || is_complex(target_type) {
        let is_unclipped = !is_complex(physical_type)
            && match target_type {
                DataType::List(item)
                | DataType::LargeList(item)
                | DataType::FixedSizeList(item, _)
                | DataType::ListView(item)
                | DataType::LargeListView(item) => !is_complex(item.data_type()),
                DataType::Map(entries, _) => matches!(
                    entries.data_type(),
                    DataType::Struct(kv) if kv.iter().all(|f| !is_complex(f.data_type()))
                ),
                _ => false,
            };
        if !is_unclipped {
            return Err(parquet_schema_convert_err(
                column,
                physical_type,
                target_type,
            ));
        }
    } else if spark_has_updater(physical_type, target_type, options, nanos_timestamp) {
        return Ok(ConversionCheck::Accept);
    }
    Ok(ConversionCheck::RejectOnNonEmpty {
        column: column.to_string(),
        physical_type: physical_type.clone(),
        target_type: target_type.clone(),
    })
}

/// Whether Spark's `ParquetVectorUpdaterFactory.getUpdater` has an updater that reads the
/// primitive Parquet (physical) type as the requested (logical) type. The same rules apply to
/// top-level columns and, through [`check_field_conversion`], to nested leaves.
/// `nanos_timestamp` is whether the file declares the leaf `TIMESTAMP(NANOS)` (see
/// [`NANOS_TIMESTAMP_KEY`]).
fn spark_has_updater(
    physical_type: &DataType,
    target_type: &DataType,
    options: &SparkParquetOptions,
    nanos_timestamp: bool,
) -> bool {
    // Reject reading a string/binary Parquet column as anything else. Spark's
    // `ParquetVectorUpdaterFactory.getUpdater` BINARY case allows StringType /
    // BinaryType, or DecimalType only when the column carries a
    // `DecimalLogicalTypeAnnotation` (which arrow-rs surfaces as `Decimal128`,
    // not `Binary`). Without this guard, runtime cast paths silently return
    // nulls, parse strings, or surface as a generic Arrow type-mismatch error.
    // See #4088 and #4351.
    if is_string_or_binary(physical_type) && !is_string_or_binary(target_type) {
        return false;
    }

    // Reject reading a primitive numeric Parquet column as StringType /
    // BinaryType. Spark has no `int -> string` etc. updater.
    let physical_is_primitive_numeric = matches!(
        physical_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
    );
    if physical_is_primitive_numeric && is_string_or_binary(target_type) {
        return false;
    }

    // Decimal-to-decimal narrowing. Spark's `isDecimalTypeMatched` (the
    // `DecimalLogicalTypeAnnotation` branch) allows the read only when
    //   `dst_scale >= src_scale` AND
    //   `dst_precision - dst_scale >= src_precision - src_scale`.
    // Either failure means silently dropping fractional digits or losing
    // integer-side magnitude. See #4089 and #4343.
    if let (DataType::Decimal128(src_p, src_s), DataType::Decimal128(dst_p, dst_s)) =
        (physical_type, target_type)
    {
        let src_int_precision = i32::from(*src_p) - i32::from(*src_s);
        let dst_int_precision = i32::from(*dst_p) - i32::from(*dst_s);
        if dst_s < src_s || dst_int_precision < src_int_precision {
            return false;
        }
    }

    // Integer-to-decimal narrowing. Spark's `canReadAsDecimal` requires
    // `precision - scale >= 10` for an INT32 source and `>= 20` for INT64.
    // Unconditional in all Spark versions. See #4344.
    let int_decimal_min_int_precision = match physical_type {
        DataType::Int8 | DataType::Int16 | DataType::Int32 => Some(10i32),
        DataType::Int64 => Some(20i32),
        _ => None,
    };
    if let Some(min_int_precision) = int_decimal_min_int_precision {
        let dst_precision_scale = match target_type {
            DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => Some((*p, *s)),
            _ => None,
        };
        if let Some((dst_p, dst_s)) = dst_precision_scale {
            let dst_int_precision = i32::from(dst_p) - i32::from(dst_s);
            if dst_int_precision < min_int_precision {
                return false;
            }
        }
    }

    // Type promotion (widening). When `allow_type_promotion` is false,
    // reject the three widenings (INT32→INT64, FLOAT→DOUBLE, INT32→DOUBLE)
    // that Spark 3.x's vectorized reader rejects. The flag tracks Comet's
    // per-Spark-version constant in ShimCometConf.
    if !options.allow_type_promotion {
        let is_disallowed_promotion = matches!(
            (physical_type, target_type),
            (DataType::Int32, DataType::Int64)
                | (DataType::Float32, DataType::Float64)
                | (DataType::Int32, DataType::Float64)
        );
        if is_disallowed_promotion {
            return false;
        }
    }

    // Reject primitive Parquet conversions Spark's vectorized reader rejects
    // on every supported version (no matching branch in
    // `ParquetVectorUpdaterFactory.getUpdater`):
    //
    //   - `INT64 -> Int*` truncates lower bits.
    //   - `INT64 -> Float*` and `INT32 -> Float32` lose precision.
    //   - `Float* -> Int*` and `Float64 -> Float32` truncate / overflow.
    //   - `INT32 -> Timestamp` / `INT64 -> Date32` / `INT64 -> Timestamp`:
    //     date/timestamp-annotated columns surface as Date32 / Timestamp,
    //     so reaching this branch means the column was un-annotated.
    //   - `Date32 -> Timestamp(LTZ)`: Spark only allows Date -> TimestampNTZ.
    //   - `Timestamp -> Date32`: no Timestamp updater branches into Date.
    //
    // See #4297.
    let is_spark_rejected_conversion = matches!(
        (physical_type, target_type),
        // Long -> narrower int.
        (
            DataType::Int64,
            DataType::Int8 | DataType::Int16 | DataType::Int32,
        )
        // Long -> floating point.
        | (DataType::Int64, DataType::Float32 | DataType::Float64)
        // Long -> date / timestamp (raw INT64; annotated columns surface as Date32/Timestamp).
        | (DataType::Int64, DataType::Date32)
        | (DataType::Int64, DataType::Timestamp(_, _))
        // Int -> float (DoubleType is allowed via IntegerToDoubleUpdater; FloatType is not).
        | (
            DataType::Int8 | DataType::Int16 | DataType::Int32,
            DataType::Float32,
        )
        // Int -> timestamp (raw INT32; DATE-annotated columns surface as Date32).
        | (
            DataType::Int8 | DataType::Int16 | DataType::Int32,
            DataType::Timestamp(_, _),
        )
        // Float -> int / Double -> int (no integer branches under FLOAT/DOUBLE).
        | (
            DataType::Float32 | DataType::Float64,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
        )
        // Double -> float (narrowing).
        | (DataType::Float64, DataType::Float32)
        // Date -> Timestamp(LTZ). Spark allows Date -> TimestampNTZ only.
        | (DataType::Date32, DataType::Timestamp(_, Some(_)))
        // Timestamp -> Date.
        | (DataType::Timestamp(_, _), DataType::Date32)
    );
    if is_spark_rejected_conversion {
        return false;
    }

    // Spark has no updater that reads TIMESTAMP(NANOS) as a timestamp; it reads it only as a
    // long, under `spark.sql.legacy.parquet.nanosAsLong`. The Arrow type cannot tell it apart
    // from INT96, which Spark reads as a timestamp and which can also arrive as a nanosecond
    // timestamp, with or without a timezone (#7029, an `ARROW:schema` hint, or the raw footer
    // schema before INT96 coercion). So the rule keys on the leaf's Parquet type, which only
    // the footer check knows. See #7034.
    if nanos_timestamp
        && matches!(
            (physical_type, target_type),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, _),
                DataType::Timestamp(TimeUnit::Microsecond, _)
            )
        )
    {
        return false;
    }

    // Spark 3.x refuses to read a Parquet TimestampLTZ column as
    // TimestampNTZ (SPARK-36182); Spark 4.0 (SPARK-47447) lifted that.
    // The flag tracks Comet's per-Spark-version constant in
    // ShimCometConf. See #4219.
    //
    // This catches all LTZ physical encodings: TIMESTAMP_MICROS /
    // TIMESTAMP_MILLIS arrive as `Timestamp(_, Some(_))` directly, and
    // INT96 arrives as `Timestamp(_, Some("UTC"))` because `coerce_int96_tz`
    // attaches the UTC timezone (see `get_options`) instead of letting
    // `coerce_int96` strip it to a timezone-free `Timestamp(_, None)`.
    if !options.allow_timestamp_ltz_to_ntz
        && matches!(
            (physical_type, target_type),
            (
                DataType::Timestamp(_, Some(_)),
                DataType::Timestamp(_, None)
            )
        )
    {
        return false;
    }

    true
}

/// Combine the verdicts of sibling fields. A rejection at open is an error, so it wins wherever
/// it is, as in Spark, which raises it before it decodes anything. Otherwise the first deferred
/// verdict wins, like Spark, which raises for the first offending column it decodes.
fn combine_checks(
    checks: impl Iterator<Item = DataFusionResult<ConversionCheck>>,
) -> DataFusionResult<ConversionCheck> {
    let mut combined = ConversionCheck::Accept;
    for check in checks {
        let check = check?;
        if matches!(combined, ConversionCheck::Accept) {
            combined = check;
        }
    }
    Ok(combined)
}

/// [`check_field_conversion`] for a bare physical type, which carries no footer marker.
#[cfg(test)]
fn check_conversion(
    physical_type: &DataType,
    target_type: &DataType,
    column: &str,
    options: &SparkParquetOptions,
) -> DataFusionResult<ConversionCheck> {
    check_nested_conversion(physical_type, target_type, column, options, false)
}

/// Check a physical/logical type pair the way Spark's vectorized reader does. Spark runs
/// `getUpdater` on every *leaf* column regardless of nesting, so same-shape complex pairs
/// (struct / list / map, at any depth) are walked and [`check_leaf_conversion`] is applied to
/// each leaf, extending the column path the way `descriptor.getPath()` does (struct field
/// names, the map entries field plus its `key` / `value`, and `list` plus the element field).
/// Arrow omits the repeated list group name, so `list` assumes the standard three-level
/// encoding used by Spark. Legacy or custom group names cannot be recovered from this schema.
/// Requested struct fields resolve to file fields with the same field-id / case-fold rules the runtime
/// convert uses ([`match_struct_fields`]); requested fields missing from the file are skipped
/// (they read as null / default, as before). Independently selected losing fields still undergo
/// open-time shape validation and deferred leaf checks, like Spark's `getUpdater`. Only runtime
/// conversion masks their values with NULL. Sibling verdicts combine as in [`combine_checks`].
///
/// `physical_field` may carry [`NANOS_TIMESTAMP_KEY`].
fn check_field_conversion(
    physical_field: &Field,
    target_type: &DataType,
    column: &str,
    options: &SparkParquetOptions,
) -> DataFusionResult<ConversionCheck> {
    check_nested_conversion(
        physical_field.data_type(),
        target_type,
        column,
        options,
        is_nanos_timestamp(physical_field),
    )
}

/// Whether the footer check marked `field` as a `TIMESTAMP(NANOS)` leaf.
fn is_nanos_timestamp(field: &Field) -> bool {
    field.metadata().contains_key(NANOS_TIMESTAMP_KEY)
}

/// [`check_field_conversion`] where `nanos_timestamp` says whether `physical_type` is the type
/// of a `TIMESTAMP(NANOS)` leaf.
fn check_nested_conversion(
    physical_type: &DataType,
    target_type: &DataType,
    column: &str,
    options: &SparkParquetOptions,
    nanos_timestamp: bool,
) -> DataFusionResult<ConversionCheck> {
    // Normalize before dispatching on shape, including dictionary-wrapped containers.
    if let DataType::Dictionary(_, value_type) = physical_type {
        return check_nested_conversion(value_type, target_type, column, options, nanos_timestamp);
    }
    match (physical_type, target_type) {
        (DataType::Struct(physical_fields), DataType::Struct(target_fields)) => {
            let physical_indices = match_struct_fields(physical_fields, target_fields, options)?;
            combine_checks(
                target_fields
                    .iter()
                    .zip(physical_indices.iter())
                    .filter_map(|(target_field, (physical_index, _))| {
                        let physical_field = &physical_fields[physical_index?];
                        Some(check_nested_conversion(
                            physical_field.data_type(),
                            target_field.data_type(),
                            &format!("{column}, {}", physical_field.name()),
                            options,
                            is_nanos_timestamp(physical_field),
                        ))
                    }),
            )
        }
        (
            DataType::List(physical_item)
            | DataType::LargeList(physical_item)
            | DataType::FixedSizeList(physical_item, _)
            | DataType::ListView(physical_item)
            | DataType::LargeListView(physical_item),
            DataType::List(target_item)
            | DataType::LargeList(target_item)
            | DataType::FixedSizeList(target_item, _)
            | DataType::ListView(target_item)
            | DataType::LargeListView(target_item),
        ) => {
            if physical_item
                .metadata()
                .contains_key(REPEATED_PRIMITIVE_KEY)
                && is_complex(target_item.data_type())
            {
                return Err(parquet_schema_convert_err(
                    column,
                    physical_type,
                    target_type,
                ));
            }
            check_nested_conversion(
                physical_item.data_type(),
                target_item.data_type(),
                &format!("{column}, list, {}", physical_item.name()),
                options,
                is_nanos_timestamp(physical_item),
            )
        }
        (
            DataType::Map(physical_entries, physical_sorted),
            DataType::Map(target_entries, target_sorted),
        ) if physical_sorted == target_sorted => {
            // Map entries are `key` / `value` structs that the runtime convert pairs
            // positionally (`parquet_convert_map_to_map`), so do the same here.
            if let (DataType::Struct(physical_kv), DataType::Struct(target_kv)) =
                (physical_entries.data_type(), target_entries.data_type())
            {
                if physical_kv.len() != 2 || target_kv.len() != 2 {
                    return Err(parquet_schema_convert_err(
                        column,
                        physical_type,
                        target_type,
                    ));
                }
                return combine_checks(physical_kv.iter().zip(target_kv.iter()).map(
                    |(physical_field, target_field)| {
                        check_nested_conversion(
                            physical_field.data_type(),
                            target_field.data_type(),
                            &format!(
                                "{column}, {}, {}",
                                physical_entries.name(),
                                physical_field.name()
                            ),
                            options,
                            is_nanos_timestamp(physical_field),
                        )
                    },
                ));
            }
            Err(parquet_schema_convert_err(
                column,
                physical_type,
                target_type,
            ))
        }
        _ => check_leaf_conversion(physical_type, target_type, column, options, nanos_timestamp),
    }
}

/// A Comet cast is opaque to Parquet leaf clipping and decodes its entire input subtree.
/// Check physical byte-identical names, not requested-name resolution, before that read.
fn check_decoded_field_names(data_type: &DataType) -> DataFusionResult<()> {
    match data_type {
        DataType::Struct(fields) => {
            let mut names = HashSet::with_capacity(fields.len());
            for field in fields {
                if !names.insert(field.name()) {
                    return Err(duplicate_parquet_field_error(field.name()));
                }
                check_decoded_field_names(field.data_type())?;
            }
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => {
            check_decoded_field_names(field.data_type())?;
        }
        DataType::Dictionary(_, value) => check_decoded_field_names(value)?,
        _ => {}
    }
    Ok(())
}

/// Check an expression before it can decode its entire physical subtree.
fn checked_decoded_expr(
    physical_type: &DataType,
    expr: Arc<dyn PhysicalExpr>,
) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
    check_decoded_field_names(physical_type)?;
    Ok(expr)
}

/// Folded logical name -> byte-identical duplicate physical name, for every id-bearing logical
/// field whose id a repeated root name carries. See `SparkPhysicalExprAdapter::id_duplicate_roots`
/// for why such a read is rejected.
fn id_duplicate_roots(
    logical_file_schema: &SchemaRef,
    logical_folded: &[String],
    physical_file_schema: &SchemaRef,
) -> HashMap<String, String> {
    let duplicate_names: HashSet<&String> = physical_file_schema
        .fields()
        .iter()
        .map(|f| f.name())
        .duplicates()
        .collect();
    let duplicated_ids: HashMap<i32, String> = physical_file_schema
        .fields()
        .iter()
        .filter(|f| duplicate_names.contains(f.name()))
        .filter_map(|f| field_id(f).map(|id| (id, f.name().clone())))
        .collect();
    logical_file_schema
        .fields()
        .iter()
        .zip(logical_folded)
        .filter_map(|(field, folded)| {
            field_id(field)
                .and_then(|id| duplicated_ids.get(&id))
                .map(|name| (folded.clone(), name.clone()))
        })
        .collect()
}

impl SparkPhysicalExprAdapterFactory {
    /// Per-file calendar-rebase policies, resolved from the ORIGINAL physical file schema: its
    /// metadata carries the parquet footer's key-value pairs (they survive the parquet -> arrow
    /// schema conversion; the remapped schema rebuilds fields only and keeps no metadata)
    /// including the reader factory's INT96 leaf stamp, and its field tree validates that stamp.
    /// `adapted_physical_folded` holds the folded names of the remapped schema, which keeps the
    /// file's column order. `None` -- the overwhelmingly common case -- means no wrapping in
    /// `rewrite` at all.
    fn resolve_rebase_policies(
        &self,
        logical_file_schema: &SchemaRef,
        logical_folded: &[String],
        physical_file_schema: &SchemaRef,
        adapted_physical_folded: &[String],
    ) -> Option<FileRebasePolicies> {
        if !self.parquet_options.rebase_from_file_metadata {
            return None;
        }
        // The session read modes only matter for files without Spark writer metadata
        // (getRebaseSpec's modeByConfig fallback); empty strings parse to EXCEPTION.
        let session_modes = SessionRebaseModes {
            datetime: RebaseReadMode::from_conf_value(
                &self.parquet_options.datetime_rebase_mode_in_read,
            ),
            int96: RebaseReadMode::from_conf_value(&self.parquet_options.int96_rebase_mode_in_read),
        };
        let policies = resolve_file_rebase_policies(physical_file_schema, session_modes);
        policies.any_rebase_needed().then(|| {
            // Pair each physical column with the logical field the adapter narrows it to,
            // through the folded names computed in `create` (the remap already renamed
            // id-matched columns to their logical names), so the wrapper -- which sits beneath
            // the nested narrowing -- never checks a nested leaf the narrowing drops, and reads
            // each timestamp leaf under the policy of its REQUESTED type (TIMESTAMP_NTZ never
            // rebases, TIMESTAMP always takes a spec), as Spark's updater factory does. An
            // unpaired physical column keeps every leaf under its physical type's policy;
            // nothing references it anyway.
            // First match wins on a folded-name collision, the same tie-break as
            // `wrap_all_type_mismatches` and `remap_physical_schema`.
            let mut logical_index: HashMap<&str, usize> = HashMap::new();
            for (i, name) in logical_folded.iter().enumerate() {
                logical_index.entry(name.as_str()).or_insert(i);
            }
            let requested: Vec<Option<&DataType>> = adapted_physical_folded
                .iter()
                .map(|name| {
                    logical_index
                        .get(name.as_str())
                        .map(|&i| logical_file_schema.field(i).data_type())
                })
                .collect();
            policies.restrict_to_requested(
                physical_file_schema,
                &requested,
                self.parquet_options.case_sensitive,
                self.parquet_options.use_field_id,
            )
        })
    }
}

impl PhysicalExprAdapterFactory for SparkPhysicalExprAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> DataFusionResult<Arc<dyn PhysicalExprAdapter>> {
        // Fold both schemas once, through the JVM for non-ASCII names, so the resolver, the remap
        // and the per-column rewrite paths reuse the folds instead of re-folding on every
        // `rewrite` call. Case-sensitive mode folds to identity.
        let case_sensitive = self.parquet_options.case_sensitive;
        let logical_folded = fold_schema_names(&logical_file_schema, case_sensitive)?;
        let original_folded = fold_schema_names(&physical_file_schema, case_sensitive)?;
        let resolver = FieldResolver::new(
            logical_file_schema.fields(),
            &logical_folded,
            physical_file_schema.fields(),
            &original_folded,
            case_sensitive,
            self.parquet_options.use_field_id,
        );
        let should_match_by_id = resolver.matches_by_id();

        // Remap physical schema field names to match logical names by Parquet field id
        // (when the logical schema carries IDs and `use_field_id` is set) and/or by
        // case-insensitive name match. The DefaultPhysicalExprAdapter uses exact name
        // matching, so without this remapping, columns whose file names differ from the
        // logical names won't match and will be filled with NULLs.
        //
        // We also keep a reverse map (logical name -> original physical name) so that
        // after the default adapter produces expressions, we can remap column names back
        // to the original physical names. This is necessary because downstream code
        // (reassign_expr_columns) looks up columns by name in the actual stream schema,
        // which uses the original physical file column names.
        let (adapted_physical_schema, logical_to_physical_names) =
            if !case_sensitive || should_match_by_id {
                let (remapped, logical_to_physical) = remap_physical_schema(&resolver)?;
                (
                    remapped,
                    (!logical_to_physical.is_empty()).then_some(logical_to_physical),
                )
            } else {
                (Arc::clone(&physical_file_schema), None)
            };

        let original_physical_dup_check = resolver
            .name_collisions()
            .map(|duplicates| (Arc::clone(&physical_file_schema), duplicates));
        // Folded names of logical fields that resolve by Parquet field id. Spark's `matchIdField`
        // selects these by id before comparing names, so the duplicate check must
        // skip them: an explicit `ω` (id 2) can select the file's `ω` (id 2) even when the file
        // also holds `Ω` (id 1). Use the configured fold in both case modes.
        let id_resolved_logical_folded: HashSet<String> = (0..logical_folded.len())
            .filter(|&logical| resolver.requested_id(logical).is_some())
            .map(|logical| logical_folded[logical].clone())
            .collect();
        let id_duplicate_roots = if should_match_by_id {
            id_duplicate_roots(&logical_file_schema, &logical_folded, &physical_file_schema)
        } else {
            HashMap::new()
        };
        let physical_folded = if Arc::ptr_eq(&adapted_physical_schema, &physical_file_schema) {
            original_folded
        } else {
            fold_schema_names(&adapted_physical_schema, case_sensitive)?
        };

        // Compare the file's VARIANT annotations against the requested types before handing the
        // schemas to the default adapter. `adapted_physical_schema` is used so that field-id and
        // case-insensitive resolution has already aligned the two sides' top-level names.
        if !self.parquet_options.ignore_variant_annotation {
            let mut physical_by_folded: HashMap<&str, usize> = HashMap::new();
            for (i, name) in physical_folded.iter().enumerate() {
                physical_by_folded.entry(name.as_str()).or_insert(i);
            }
            // When the read schema is known, check each requested root against its requested
            // type and skip roots Spark would not read. Requested roots share their Spark names
            // with the logical file schema, so the same fold pairs them.
            let required_by_folded: Option<HashMap<String, &FieldRef>> = self
                .required_schema
                .as_ref()
                .map(|required| -> DataFusionResult<_> {
                    let mut map = HashMap::new();
                    for (field, folded) in required
                        .fields()
                        .iter()
                        .zip(fold_schema_names(required, case_sensitive)?)
                    {
                        map.entry(folded).or_insert(field);
                    }
                    Ok(map)
                })
                .transpose()?;
            let mut path = Vec::new();
            for (logical_field, folded) in logical_file_schema.fields().iter().zip(&logical_folded)
            {
                let requested_field = match &required_by_folded {
                    Some(required) => match required.get(folded) {
                        Some(field) => *field,
                        None => continue,
                    },
                    None => logical_field,
                };
                if let Some(&i) = physical_by_folded.get(folded.as_str()) {
                    path.clear();
                    check_variant_annotation(
                        requested_field,
                        &adapted_physical_schema.fields()[i],
                        &self.parquet_options,
                        &mut path,
                    )?;
                }
            }
        }

        let default_factory = DefaultPhysicalExprAdapterFactory;
        let default_adapter = default_factory.create(
            Arc::clone(&logical_file_schema),
            Arc::clone(&adapted_physical_schema),
        )?;

        let rebase_policies = self.resolve_rebase_policies(
            &logical_file_schema,
            &logical_folded,
            &physical_file_schema,
            &physical_folded,
        );

        Ok(Arc::new(SparkPhysicalExprAdapter {
            logical_file_schema,
            physical_file_schema: adapted_physical_schema,
            parquet_options: self.parquet_options.clone(),
            default_values: self.default_values.clone(),
            default_adapter,
            logical_to_physical_names,
            original_physical_dup_check,
            id_resolved_logical_folded,
            id_duplicate_roots,
            logical_folded,
            physical_folded,
            rebase_policies,
        }))
    }
}

/// Spark-compatible physical expression adapter.
///
/// This adapter rewrites expressions at planning time to:
/// 1. Replace references to missing columns with default values or nulls
/// 2. Replace standard DataFusion cast expressions with Spark-compatible casts
/// 3. Handle case-insensitive column matching
#[derive(Debug)]
struct SparkPhysicalExprAdapter {
    /// The logical schema expected by the query
    logical_file_schema: SchemaRef,
    /// The physical schema of the actual file being read
    physical_file_schema: SchemaRef,
    /// Spark-specific options for type conversions
    parquet_options: SparkParquetOptions,
    /// Default values for missing columns (keyed by Column)
    default_values: Option<HashMap<Column, ScalarValue>>,
    /// The default DataFusion adapter to delegate standard handling to
    default_adapter: Arc<dyn PhysicalExprAdapter>,
    /// Mapping from logical column names to original physical column names,
    /// used for case-insensitive mode where names differ in casing.
    /// After the default adapter rewrites expressions using the remapped
    /// physical schema (with logical names), we need to restore the original
    /// physical names so that downstream reassign_expr_columns can find
    /// columns in the actual stream schema.
    logical_to_physical_names: Option<HashMap<String, String>>,
    /// Duplicate detection, built once in `create`: the original (un-remapped)
    /// physical schema paired with a `folded physical name -> field indices` map. A referenced
    /// column whose folded name maps to more than one index is ambiguous. The schema resolves
    /// colliding names on the error path. `None` when no names collide.
    original_physical_dup_check: Option<(SchemaRef, HashMap<String, Vec<usize>>)>,
    /// Folded names of logical fields resolved by Parquet field id (see `create`). Spark selects
    /// these by id before comparing names, so the duplicate check above must not fire for them.
    /// Empty when not matching by id.
    id_resolved_logical_folded: HashSet<String>,
    /// Folded logical name -> byte-identical duplicate physical name. Populated only when
    /// matching by field ID, then checked before the ID-resolved name skip so decoded duplicate
    /// roots still fail.
    ///
    /// This rejects a read even when the requested id is unambiguous, say `a (id 1)` from a
    /// file holding `a (id 1)`, `a (id 2)` and `b (id 3)`, where Spark's `matchIdField` finds
    /// exactly one field. The rejection protects the decoder rather than diverging from a
    /// Spark behaviour Comet could match: with this guard removed Comet returns two rows from
    /// that one-row file for either id, Spark's vectorized reader returns id 1's value for
    /// both ids, and parquet-mr fails outright, all from the name-based leaf lookup #5964
    /// describes. `CometNativeReaderSuite` "duplicate Parquet field names - root group and
    /// unprojected root duplicates" pins the rejection end to end.
    id_duplicate_roots: HashMap<String, String>,
    /// `logical_file_schema` field names pre-folded once (see `fold_names`), parallel to
    /// `logical_file_schema.fields()`. Lets the per-column rewrite fallbacks match by folded name
    /// without re-folding the schema on every `rewrite` call.
    logical_folded: Vec<String>,
    /// `physical_file_schema` field names pre-folded once, parallel to
    /// `physical_file_schema.fields()`. See `logical_folded`.
    physical_folded: Vec<String>,
    /// This file's datetime calendar-rebase policies, resolved once in `create` from the file's
    /// footer metadata. `Some` only when `rebase_from_file_metadata` is set AND some policy is
    /// not the plain proleptic-Gregorian pass-through; see `datetime_rebase.rs`.
    rebase_policies: Option<FileRebasePolicies>,
}

impl PhysicalExprAdapter for SparkPhysicalExprAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        self.check_duplicate_columns(&expr)?;

        // First let the default adapter handle column remapping, missing columns,
        // and simple scalar type casts. Then replace DataFusion's CastColumnExpr
        // with Spark-compatible equivalents.
        //
        // The default adapter may fail for complex nested type casts (List, Map).
        // In that case, fall back to wrapping everything ourselves.
        let expr = self.replace_missing_with_defaults(expr)?;
        let expr = match self.default_adapter.rewrite(Arc::clone(&expr)) {
            Ok(rewritten) => {
                // Replace references to missing columns with default values
                // Replace DataFusion's CastColumnExpr with either:
                // - CometCastColumnExpr (for Struct/List/Map, uses spark_parquet_convert)
                // - Spark Cast (for simple scalar types)
                rewritten
                    .transform(|e| self.replace_with_spark_cast(e))
                    .data()?
            }
            Err(e) => {
                // Default adapter failed (likely complex nested type cast).
                // Handle all type mismatches ourselves using spark_parquet_convert.
                log::debug!("Default schema adapter error: {}", e);
                self.wrap_all_type_mismatches(expr)?
            }
        };
        let expr = self.wrap_direct_variant_column(expr)?;
        let expr = self.restore_physical_names(expr)?;

        // Last, wrap column references to this file's date/timestamp columns per its resolved
        // calendar-rebase policies (Delta arm only; see `datetime_rebase.rs`). Runs after every
        // remap so the wrap keys on the FINAL physical column indices, and wraps the raw column
        // BENEATH any cast the adapters inserted, so casts see rebased (proleptic) values.
        match &self.rebase_policies {
            Some(policies) => wrap_datetime_rebase(expr, &self.physical_file_schema, policies),
            None => Ok(expr),
        }
    }
}

impl SparkPhysicalExprAdapter {
    /// Check if any Column references multiple physical fields under the configured fold.
    /// Only the columns actually referenced trigger the error (not the whole schema).
    fn check_duplicate_columns(&self, expr: &Arc<dyn PhysicalExpr>) -> DataFusionResult<()> {
        let Some((orig_physical, folded_to_indices)) = &self.original_physical_dup_check else {
            return Ok(());
        };
        // Collect referenced column names, then fold them in one JVM crossing rather than one
        // per Column node. Physical names were already folded once in `create()`.
        let mut col_names: Vec<&str> = Vec::new();
        expr.apply(|e| {
            if let Some(col) = e.downcast_ref::<Column>() {
                col_names.push(col.name());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let col_folded = fold_names(&col_names, self.parquet_options.case_sensitive)?;
        for (name, folded) in col_names.iter().zip(&col_folded) {
            if let Some(physical_name) = self.id_duplicate_roots.get(folded) {
                return Err(duplicate_parquet_field_error(physical_name));
            }
            // Fields resolved by Parquet field id are selected by id before names are
            // compared, so an id-resolved column must not trip the name-ambiguity check
            // (mirrors Spark's `matchIdField`, which never raises the duplicate-field error).
            if self.id_resolved_logical_folded.contains(folded) {
                continue;
            }
            // `folded_to_indices` holds only folded names that more than one physical field
            // shares, the ambiguity Spark reports as `_LEGACY_ERROR_TEMP_2093`.
            if let Some(matches) = folded_to_indices.get(folded) {
                return Err(duplicate_name_error(
                    name,
                    orig_physical.fields(),
                    matches,
                    self.parquet_options.case_sensitive,
                ));
            }
        }
        Ok(())
    }

    /// Remap column names from logical back to original physical names. The default adapter
    /// was given a remapped physical schema (with logical names) so it could find columns. But
    /// downstream code (reassign_expr_columns) looks up columns by name in the actual parquet
    /// stream schema, which uses the original physical names.
    fn restore_physical_names(
        &self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        let Some(name_map) = &self.logical_to_physical_names else {
            return Ok(expr);
        };
        expr.transform(|e| {
            if let Some(col) = e.downcast_ref::<Column>() {
                if let Some(physical_name) = name_map.get(col.name()) {
                    return Ok(Transformed::yes(Arc::new(Column::new(
                        physical_name,
                        col.index(),
                    ))));
                }
            }
            Ok(Transformed::no(e))
        })
        .data()
    }

    /// The default adapter leaves an identical physical/logical Field as a bare Column. Variant
    /// still needs normalization because a canonical unshredded value may already have that exact
    /// marked layout.
    fn wrap_direct_variant_column(
        &self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        let Some(column) = expr.downcast_ref::<Column>() else {
            return Ok(expr);
        };
        let Ok(logical_field) = self.logical_file_schema.field_with_name(column.name()) else {
            return Ok(expr);
        };
        if !logical_field.has_valid_extension_type::<VariantType>() {
            return Ok(expr);
        }
        let Some(physical_field) = self.physical_file_schema.fields().get(column.index()) else {
            return Ok(expr);
        };

        let cast: Arc<dyn PhysicalExpr> = Arc::new(
            CometCastColumnExpr::try_new(
                expr,
                Arc::clone(physical_field),
                Arc::new(logical_field.clone()),
                None,
            )?
            .with_parquet_options(self.parquet_options.clone()),
        );
        checked_decoded_expr(physical_field.data_type(), cast)
    }

    /// Wrap ALL Column expressions that have type mismatches with CometCastColumnExpr.
    /// This is the fallback path when the default adapter fails (e.g., for complex
    /// nested type casts like List<Struct> or Map). Uses `spark_parquet_convert`
    /// under the hood for the actual type conversion.
    fn wrap_all_type_mismatches(
        &self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        let case_sensitive = self.parquet_options.case_sensitive;
        // Both schemas were folded once in `create()`; reuse those instead of re-folding here.
        let logical_folded = &self.logical_folded;
        let physical_folded = &self.physical_folded;
        expr.transform(|e| {
            if let Some(column) = e.downcast_ref::<Column>() {
                let col_name = column.name();
                let col_folded = fold_name(col_name, case_sensitive)?;

                // Resolve fields by name because this is the fallback path
                // that runs on the original expression when the default
                // adapter fails. The original expression was built against
                // the required (pruned) schema, so column indices refer to
                // that schema — not the logical or physical file schemas.
                // DataFusion's DefaultPhysicalExprAdapter::resolve_physical_column
                // also resolves by name for the same reason.
                let logical_field = logical_folded
                    .iter()
                    .position(|f| f == &col_folded)
                    .and_then(|i| self.logical_file_schema.fields().get(i));

                // Remap the column index to the physical file schema so
                // downstream evaluation reads the correct column from the
                // parquet batch.
                let physical_index = physical_folded.iter().position(|f| f == &col_folded);
                let physical_field =
                    physical_index.and_then(|i| self.physical_file_schema.fields().get(i));

                if let (Some(logical_field), Some(physical_field), Some(phys_idx)) =
                    (logical_field, physical_field, physical_index)
                {
                    let remapped: Arc<dyn PhysicalExpr> = if column.index() != phys_idx {
                        Arc::new(Column::new(col_name, phys_idx))
                    } else {
                        Arc::clone(&e)
                    };

                    if logical_field.has_valid_extension_type::<VariantType>()
                        || logical_field.data_type() != physical_field.data_type()
                    {
                        // Apply the same Spark conversion rules as `replace_with_spark_cast`;
                        // this branch is reached when the default adapter rejected the cast and
                        // we'd otherwise build a CometCastColumnExpr that silently converts, or
                        // can't actually convert (e.g. BINARY -> DECIMAL with no
                        // `DecimalLogicalTypeAnnotation`). See #4088, #4351 and #5671.
                        match check_field_conversion(
                            physical_field,
                            logical_field.data_type(),
                            physical_field.name(),
                            &self.parquet_options,
                        )? {
                            ConversionCheck::Accept => {}
                            ConversionCheck::RejectOnNonEmpty {
                                column,
                                physical_type: leaf_physical_type,
                                target_type: leaf_target_type,
                            } => {
                                let rejected = reject_on_non_empty_expr(
                                    remapped,
                                    logical_field,
                                    &column,
                                    &leaf_physical_type,
                                    &leaf_target_type,
                                );
                                return Ok(Transformed::yes(checked_decoded_expr(
                                    physical_field.data_type(),
                                    rejected,
                                )?));
                            }
                        }

                        let cast_expr: Arc<dyn PhysicalExpr> = Arc::new(
                            CometCastColumnExpr::try_new(
                                remapped,
                                Arc::clone(physical_field),
                                Arc::clone(logical_field),
                                None,
                            )?
                            .with_parquet_options(self.parquet_options.clone()),
                        );
                        return Ok(Transformed::yes(checked_decoded_expr(
                            physical_field.data_type(),
                            cast_expr,
                        )?));
                    } else if column.index() != phys_idx {
                        return Ok(Transformed::yes(remapped));
                    }
                }
            }
            Ok(Transformed::no(e))
        })
        .data()
    }

    /// Replace CastExpr (DataFusion's cast) with Spark's Cast expression.
    ///
    /// Only the casts that reconcile a file column with its table-schema type are Parquet read
    /// conversions, which Spark's vectorized reader validates. DataFusion's default adapter builds
    /// them with `CastExpr::new_with_target_field`, so `has_explicit_metadata()` is true, also for a
    /// column named `""`. Any other `CastExpr` is part of the predicate itself and is left as the
    /// planner built it. Comet's planner uses `CastExpr::new`, for example to coerce `substring`'s
    /// Int32 literals to Int64, and applying the read rules to that cast rejected valid queries as
    /// a disallowed `INT32 -> bigint` promotion on Spark 3.x.
    fn replace_with_spark_cast(
        &self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> DataFusionResult<Transformed<Arc<dyn PhysicalExpr>>> {
        // Check for CastExpr and replace with spark_expr::Cast
        if let Some(cast) = expr.downcast_ref::<datafusion::physical_expr::expressions::CastExpr>()
        {
            if !cast.has_explicit_metadata() {
                return Ok(Transformed::no(expr));
            }

            let child = Arc::clone(cast.expr());
            let target_type = cast.target_field().data_type();

            // Derive input field from the child Column expression and the physical schema.
            // DF main removed CastColumnExpr in favor of CastExpr, so we recover the input
            // field from the child Column rather than calling cast.input_field().
            let input_field = if let Some(col) = child.downcast_ref::<Column>() {
                Arc::new(self.physical_file_schema.field(col.index()).clone())
            } else {
                // Fallback: synthesize a field from the target field name and child data type
                let child_type = cast.expr().data_type(&self.physical_file_schema)?;
                Arc::new(Field::new(cast.target_field().name(), child_type, true))
            };
            let physical_type = input_field.data_type();

            if cast
                .target_field()
                .has_valid_extension_type::<VariantType>()
            {
                let comet_cast: Arc<dyn PhysicalExpr> = Arc::new(
                    CometCastColumnExpr::try_new(
                        child,
                        Arc::clone(&input_field),
                        Arc::clone(cast.target_field()),
                        None,
                    )?
                    .with_parquet_options(self.parquet_options.clone()),
                );
                let comet_cast = checked_decoded_expr(physical_type, comet_cast)?;
                return Ok(Transformed::yes(comet_cast));
            }

            // Identity cast: DataFusion's default adapter inserts a CastExpr
            // whenever the logical and physical Arrow Fields differ in any
            // attribute (data type, nullability, or metadata), so with identical
            // data types but mismatched nullability or metadata, we receive a
            // no-op cast. Unwrapping is safe because Spark `Cast` with equal
            // source and target types is value-level identity (it does not
            // null-strip or enforce non-null), and field nullability/metadata is
            // informational rather than computational. Leaving the wrapper in
            // place blocks DataFusion's pruning-predicate analyzer from
            // recognizing the column reference, defeating row-group / page-index
            // stats pruning.
            if physical_type == target_type {
                return Ok(Transformed::yes(child));
            }

            // Spark's vectorized reader validates every (file type, requested type) leaf pair
            // in `ParquetVectorUpdaterFactory.getUpdater`, nested or not. Apply the same rules
            // here (see `check_leaf_conversion`) so a pair Spark rejects never reaches a
            // runtime cast that would silently null, parse, or reinterpret values (#5671).
            match check_field_conversion(
                &input_field,
                target_type,
                input_field.name(),
                &self.parquet_options,
            )? {
                ConversionCheck::Accept => {}
                ConversionCheck::RejectOnNonEmpty {
                    column,
                    physical_type: leaf_physical_type,
                    target_type: leaf_target_type,
                } => {
                    let rejected = reject_on_non_empty_expr(
                        child,
                        cast.target_field(),
                        &column,
                        &leaf_physical_type,
                        &leaf_target_type,
                    );
                    return Ok(Transformed::yes(checked_decoded_expr(
                        physical_type,
                        rejected,
                    )?));
                }
            }

            // Leave DataFusion's `CastExpr` in place for a pure structural narrowing instead
            // of swapping in `CometCastColumnExpr` (see `is_pure_structural_narrowing`'s doc
            // comment for why that's safe and apache/datafusion-comet#4859 for why it matters).
            //
            // `ColumnarValue::cast_to` does not always route a `true` result here through
            // `nested_struct::cast_column`: for a List wrapping a Struct-free, leaf-unchanged
            // interior (e.g. `List(Int32)` differing only in the item field's name or
            // nullability, the "read simple ARRAY fields" shape),
            // `nested_struct::requires_nested_struct_cast` is false and it falls to Arrow's
            // plain `cast_with_options` instead. Both dispatch targets independently implement
            // the same "recast values, rewrap with the target field" pattern for List, so they
            // agree regardless of which one runs; confirmed by
            // `test::list_of_unchanged_leaf_with_differing_item_metadata_matches_columnar_value_cast_to`
            // alongside `test::nested_struct_narrowing_cast_matches_datafusion_generic_cast`
            // for the Struct-pruning shape that always does route through
            // `nested_struct::cast_column`.
            if is_pure_structural_narrowing(physical_type, target_type, &self.parquet_options)? {
                // Not an assertion that `nested_struct::cast_column` specifically runs (it may
                // not, see above), only that *some* DataFusion cast path can actually perform
                // this pair, so a bug in the predicate surfaces here at plan time instead of
                // as an opaque `ArrowError` deep inside a parquet read.
                debug_assert!(
                    datafusion::common::nested_struct::requires_nested_struct_cast(
                        physical_type,
                        target_type
                    ) || can_cast_types(physical_type, target_type),
                    "is_pure_structural_narrowing({physical_type:?}, {target_type:?}) returned \
                     true but neither nested_struct::cast_column nor Arrow's plain cast can \
                     perform this pair"
                );
                return Ok(Transformed::no(expr));
            }

            // Plain Binary already uses the replacement decoder in the scalar cast.
            let needs_binary_decode = target_type == &DataType::Utf8
                && physical_type != &DataType::Binary
                && is_binary_string_source(physical_type);

            // Complex casts (including changes in list representation), timestamp tz relabel
            // (e.g. Timestamp(us, None) -> Timestamp(us, Some("UTC")) for INT96 reads), and
            // Timestamp -> Int64
            // (Spark's `nanosAsLong`) need spark_parquet_convert: it handles nested
            // field selection, metadata-only tz changes, and raw-value reinterpretation
            // that Spark's Cast would otherwise convert incorrectly.
            if matches!(
                (physical_type, target_type),
                (DataType::Struct(_), DataType::Struct(_))
                    | (
                        DataType::List(_)
                            | DataType::LargeList(_)
                            | DataType::FixedSizeList(_, _)
                            | DataType::ListView(_)
                            | DataType::LargeListView(_),
                        DataType::List(_)
                            | DataType::LargeList(_)
                            | DataType::FixedSizeList(_, _)
                            | DataType::ListView(_)
                            | DataType::LargeListView(_)
                    )
                    | (DataType::Map(_, _), DataType::Map(_, _))
                    | (DataType::Timestamp(_, _), DataType::Timestamp(_, _))
                    | (DataType::Timestamp(_, _), DataType::Int64)
            ) || needs_binary_decode
            {
                let comet_cast: Arc<dyn PhysicalExpr> = Arc::new(
                    CometCastColumnExpr::try_new(
                        child,
                        Arc::clone(&input_field),
                        Arc::clone(cast.target_field()),
                        None,
                    )?
                    .with_parquet_options(self.parquet_options.clone()),
                );
                let comet_cast = checked_decoded_expr(physical_type, comet_cast)?;
                return Ok(Transformed::yes(comet_cast));
            }

            // For simple scalar type casts, use Spark-compatible Cast expression
            let mut cast_options = SparkCastOptions::new(
                self.parquet_options.eval_mode,
                &self.parquet_options.timezone,
            );
            cast_options.allow_cast_unsigned_ints = self.parquet_options.allow_cast_unsigned_ints;
            cast_options.is_adapting_schema = true;

            let spark_cast = Arc::new(Cast::new(
                child,
                target_type.clone(),
                cast_options,
                None,
                None,
            ));

            return Ok(Transformed::yes(checked_decoded_expr(
                physical_type,
                spark_cast as Arc<dyn PhysicalExpr>,
            )?));
        }

        Ok(Transformed::no(expr))
    }

    /// Replace missing columns with defaults cast to the logical schema, propagating conversion
    /// errors rather than retaining an unconverted value whose fields could not be matched.
    fn replace_missing_with_defaults(
        &self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        let Some(defaults) = &self.default_values else {
            return Ok(expr);
        };

        if defaults.is_empty() {
            return Ok(expr);
        }

        // Build owned (column_name, default_value) pairs for columns missing from the physical file.
        // For each default: filter to only columns absent from physical schema, then type-cast
        // the value to match the logical schema's field type if they differ (using Spark cast semantics).
        let mut missing_column_defaults = Vec::new();
        for (col, val) in defaults {
            let col_name = col.name();
            let col_folded = fold_name(col_name, self.parquet_options.case_sensitive)?;

            // Only include defaults for columns missing from the physical file schema.
            if self.physical_folded.iter().any(|name| name == &col_folded) {
                continue;
            }

            let mut value = val.clone();
            if let Some(field) = self
                .logical_file_schema
                .field_with_name(col_name)
                .ok()
                .filter(|field| val.data_type() != *field.data_type())
            {
                if let ColumnarValue::Scalar(converted) = spark_parquet_convert(
                    ColumnarValue::Scalar(value.clone()),
                    field.data_type(),
                    &self.parquet_options,
                )? {
                    value = converted;
                }
            }
            missing_column_defaults.push((col_name.to_string(), value));
        }

        let name_based: HashMap<&str, &ScalarValue> = missing_column_defaults
            .iter()
            .map(|(k, v)| (k.as_str(), v))
            .collect();

        if name_based.is_empty() {
            return Ok(expr);
        }

        replace_columns_with_literals(expr, &name_based)
    }
}

/// Private, in-memory hint used only while checking the raw footer's LIST encoding.
pub(crate) const REPEATED_PRIMITIVE_KEY: &str = "comet.parquet.repeated_primitive";

/// Private, in-memory hint the raw footer check puts on a leaf the file declares
/// `TIMESTAMP(NANOS)`, so the conversion check can tell it from an INT96 leaf of the same Arrow
/// type. Like [`REPEATED_PRIMITIVE_KEY`], it never reaches the decoder or the shared footer cache.
pub(crate) const NANOS_TIMESTAMP_KEY: &str = "comet.parquet.nanos_timestamp";

/// Check only requested columns, using the same resolver and conversion rules as projection
/// adaptation. Return the first deferred failure, but continue to let open-time errors win.
pub(crate) fn check_file_conversions(
    required: SchemaRef,
    physical: SchemaRef,
    options: SparkParquetOptions,
) -> DataFusionResult<Option<RejectOnNonEmpty>> {
    let adapter = SparkPhysicalExprAdapterFactory::new(options, None)
        .create(Arc::clone(&required), physical)?;
    let mut deferred = None;
    for (index, field) in required.fields().iter().enumerate() {
        let expr = adapter.rewrite(Arc::new(Column::new(field.name(), index)))?;
        expr.apply(|node| {
            if deferred.is_none() {
                if let Some(rejection) = node.downcast_ref::<RejectOnNonEmpty>() {
                    deferred = Some(rejection.clone());
                }
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
    }
    Ok(deferred)
}

/// Defers a Parquet type conversion rejection to runtime: returns an empty array
/// when the input batch has no rows, and raises `ParquetSchemaConvert` otherwise.
///
/// Mirrors Spark's vectorized reader, which only invokes
/// `ParquetVectorUpdaterFactory.getUpdater` while decoding a row group. A
/// Parquet file with no row groups (e.g. one written from an empty DataFrame)
/// never triggers the per-row-group check, so a partition mixing such a file
/// with another whose schema would otherwise fail the conversion check
/// (SPARK-26709) is still readable.
#[derive(Debug, Clone, Eq)]
pub(crate) struct RejectOnNonEmpty {
    child: Arc<dyn PhysicalExpr>,
    target_field: FieldRef,
    column: String,
    physical_type: String,
    spark_type: String,
}

impl PartialEq for RejectOnNonEmpty {
    fn eq(&self, other: &Self) -> bool {
        self.child.eq(&other.child)
            && self.target_field.eq(&other.target_field)
            && self.column == other.column
            && self.physical_type == other.physical_type
            && self.spark_type == other.spark_type
    }
}

impl Hash for RejectOnNonEmpty {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.child.hash(state);
        self.target_field.hash(state);
        self.column.hash(state);
        self.physical_type.hash(state);
        self.spark_type.hash(state);
    }
}

impl Display for RejectOnNonEmpty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "REJECT_PARQUET_TYPE_PROMOTION({} AS {})",
            self.column, self.spark_type
        )
    }
}

impl RejectOnNonEmpty {
    pub(crate) fn error(&self) -> SparkError {
        SparkError::ParquetSchemaConvert {
            file_path: String::new(),
            column: self.column.clone(),
            physical_type: self.physical_type.clone(),
            spark_type: self.spark_type.clone(),
        }
    }
}

impl PhysicalExpr for RejectOnNonEmpty {
    fn data_type(&self, _input_schema: &Schema) -> DataFusionResult<DataType> {
        Ok(self.target_field.data_type().clone())
    }

    fn nullable(&self, _input_schema: &Schema) -> DataFusionResult<bool> {
        Ok(self.target_field.is_nullable())
    }

    fn evaluate(&self, batch: &RecordBatch) -> DataFusionResult<ColumnarValue> {
        if batch.num_rows() == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(
                self.target_field.data_type(),
            )));
        }
        Err(DataFusionError::External(Box::new(
            SparkError::ParquetSchemaConvert {
                file_path: String::new(),
                column: self.column.clone(),
                physical_type: self.physical_type.clone(),
                spark_type: self.spark_type.clone(),
            },
        )))
    }

    fn return_field(&self, _input_schema: &Schema) -> DataFusionResult<FieldRef> {
        Ok(Arc::clone(&self.target_field))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> DataFusionResult<Arc<dyn PhysicalExpr>> {
        assert_eq!(children.len(), 1);
        Ok(Arc::new(RejectOnNonEmpty {
            child: children.pop().expect("child"),
            target_field: Arc::clone(&self.target_field),
            column: self.column.clone(),
            physical_type: self.physical_type.clone(),
            spark_type: self.spark_type.clone(),
        }))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

#[cfg(test)]
pub(crate) mod test {
    use crate::parquet::cast_column::CometCastColumnExpr;
    use crate::parquet::eager_page_index_reader_factory::{
        EagerPageIndexReaderFactory, ScanIoSource,
    };
    use crate::parquet::field_resolver::FieldResolver;
    use crate::parquet::name_fold::fold_schema_names;
    use crate::parquet::parquet_support::SparkParquetOptions;
    use crate::parquet::schema_adapter::{
        check_conversion, check_field_conversion, is_pure_structural_narrowing, ConversionCheck,
        SparkPhysicalExprAdapterFactory, NANOS_TIMESTAMP_KEY,
    };
    use arrow::array::cast::AsArray;
    use arrow::array::UInt32Array;
    use arrow::array::{
        new_null_array, Array, ArrayRef, BinaryArray, Date32Array, Decimal128Array,
        DictionaryArray, FixedSizeListArray, Float32Array, Float64Array, Int32Array, Int64Array,
        LargeListArray, ListArray, MapArray, StringArray, StructArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::SchemaRef;
    use arrow::datatypes::{
        DataType, Field, FieldRef, Fields, Int32Type, Int64Type, Schema, TimeUnit,
        TimestampMicrosecondType,
    };
    use arrow::record_batch::RecordBatch;
    use datafusion::common::{DataFusionError, ScalarValue};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::execution::TaskContext;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
    use datafusion_comet_spark_expr::test_common::file_util::get_temp_filename;
    use datafusion_comet_spark_expr::EvalMode;
    use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
    use futures::StreamExt;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::arrow_writer::ArrowWriterOptions;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::arrow::{ArrowWriter, ARROW_SCHEMA_META_KEY};
    use parquet::basic::{LogicalType, Repetition, Type as PhysicalType};
    use parquet::data_type::{ByteArray, ByteArrayType};
    use parquet::file::metadata::KeyValue;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::printer::print_schema;
    use parquet::schema::types::Type as ParquetType;
    use parquet::variant::VariantType;
    use std::collections::HashMap;
    use std::fs::File;
    use std::sync::{Arc, Mutex};

    /// Build field metadata carrying a Parquet field id, for the field-id remap tests.
    fn id_meta(id: &str) -> HashMap<String, String> {
        HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())])
    }

    /// Reading a non-BINARY Parquet column as `StringType` must raise the same
    /// `_LEGACY_ERROR_TEMP_2063`-shaped error as Spark's vectorized reader
    /// (`ParquetVectorUpdaterFactory.getUpdater` has no INT32 -> string updater).
    #[tokio::test]
    async fn parquet_int_read_as_string_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int32, false),
            values,
            DataType::Utf8,
        )
        .await?;
        assert!(
            msg.contains("Column: [[a]]")
                && msg.contains("Expected: string")
                && msg.contains("Found: INT32"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Companion: BINARY (string physical) read as IntegerType must raise the
    /// same Spark-compatible error.
    #[tokio::test]
    async fn parquet_string_read_as_int_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(StringArray::from(vec!["bcd", "efg"])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Utf8, false),
            values,
            DataType::Int32,
        )
        .await?;
        assert!(
            msg.contains("Column: [[a]]")
                && msg.contains("Expected: int")
                && msg.contains("Found: BINARY"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Reading a plain BINARY Parquet column (no `DecimalLogicalTypeAnnotation`)
    /// as `DecimalType` must raise a Spark-compatible `ParquetSchemaConvert`
    /// error. Spark's `canReadAsDecimal` / `canReadAsBinaryDecimal` both require
    /// the column to carry a `DecimalLogicalTypeAnnotation`. See #4351.
    #[tokio::test]
    async fn parquet_binary_read_as_decimal_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(BinaryArray::from_vec(vec![b"1.2", b"3.4"])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Binary, false),
            values,
            DataType::Decimal128(37, 1),
        )
        .await?;
        assert!(
            msg.contains("Column: [[a]]")
                && msg.contains("Expected: decimal(37,1)")
                && msg.contains("Found: BINARY"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// INT32 -> Decimal where `precision - scale < 10` (the minimum that can
    /// represent the full INT32 range). See #4344.
    #[tokio::test]
    async fn parquet_int32_read_as_narrow_decimal_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int32, false),
            values,
            DataType::Decimal128(9, 0),
        )
        .await?;
        assert!(
            msg.contains("Column: [[a]]")
                && msg.contains("Expected: decimal")
                && msg.contains("Found: INT32"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// INT32 -> Decimal where `precision - scale >= 10` is allowed.
    #[tokio::test]
    async fn parquet_int32_read_as_wide_decimal_succeeds() -> Result<(), DataFusionError> {
        let file_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(Arc::clone(&file_schema), vec![values])?;
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Decimal128(10, 0),
            false,
        )]));
        let _ = roundtrip(&batch, required_schema).await?;
        Ok(())
    }

    /// INT64 -> Decimal where `precision - scale < 20`. See #4344.
    #[tokio::test]
    async fn parquet_int64_read_as_narrow_decimal_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(Int64Array::from(vec![1i64, 2, 3])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int64, false),
            values,
            DataType::Decimal128(19, 0),
        )
        .await?;
        assert!(
            msg.contains("Column: [[a]]")
                && msg.contains("Expected: decimal")
                && msg.contains("Found: INT64"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Non-zero scale that pushes `precision - scale` below the integer minimum
    /// (INT32 -> Decimal(10, 1) leaves int-precision 9).
    #[tokio::test]
    async fn parquet_int32_read_as_decimal_with_scale_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int32, false),
            values,
            DataType::Decimal128(10, 1),
        )
        .await?;
        assert!(
            msg.contains("Column: [[a]]")
                && msg.contains("Expected: decimal")
                && msg.contains("Found: INT32"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Helper to build a tiny decimal Parquet batch for the decimal-to-decimal tests.
    fn decimal_batch(precision: u8, scale: i8) -> Result<RecordBatch, DataFusionError> {
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Decimal128(precision, scale),
            false,
        )]));
        let values = Arc::new(
            Decimal128Array::from(vec![123i128, 456])
                .with_precision_and_scale(precision, scale)
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
        ) as Arc<dyn arrow::array::Array>;
        Ok(RecordBatch::try_new(file_schema, vec![values])?)
    }

    /// Reading Decimal(P, S) as Decimal(P', S) where P' < P (precision-only
    /// narrowing, equal scale) must raise the Spark-compatible error. Spark's
    /// `isDecimalTypeMatched` rejects this because `precisionIncrease < 0`
    /// while `scaleIncrease == 0`. See #4343.
    #[tokio::test]
    async fn parquet_decimal_precision_narrowing_errors() -> Result<(), DataFusionError> {
        let batch = decimal_batch(10, 2)?;
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Decimal128(5, 2),
            false,
        )]));

        let err = roundtrip(&batch, required_schema)
            .await
            .expect_err("expected ParquetSchemaConvert for Decimal(10, 2) -> Decimal(5, 2)");
        let msg = err.to_string();
        assert!(
            msg.contains("Column: [[a]]") && msg.contains("Expected: decimal(5,2)"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Reading Decimal(P, S) as Decimal(P', S') where the integer-precision
    /// `P - S` shrinks must raise the Spark-compatible error. Example:
    /// Decimal(10, 4) (int-precision 6) -> Decimal(5, 2) (int-precision 3).
    /// See #4343.
    #[tokio::test]
    async fn parquet_decimal_int_precision_narrowing_errors() -> Result<(), DataFusionError> {
        let batch = decimal_batch(10, 4)?;
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Decimal128(5, 2),
            false,
        )]));

        let err = roundtrip(&batch, required_schema)
            .await
            .expect_err("expected ParquetSchemaConvert for Decimal(10, 4) -> Decimal(5, 2)");
        let msg = err.to_string();
        assert!(msg.contains("Column: [[a]]"), "unexpected error: {msg}");
        Ok(())
    }

    /// Reading Decimal(P, S) as Decimal(P, S') where S' > S but `P - S` did
    /// not grow means the cast would shift integer digits into the fractional
    /// part and lose the most-significant digit. Example: Decimal(5, 2) ->
    /// Decimal(5, 3): scaleIncrease=1, precisionIncrease=0. See #4343.
    #[tokio::test]
    async fn parquet_decimal_scale_widening_without_precision_errors() -> Result<(), DataFusionError>
    {
        let batch = decimal_batch(5, 2)?;
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Decimal128(5, 3),
            false,
        )]));

        let err = roundtrip(&batch, required_schema)
            .await
            .expect_err("expected ParquetSchemaConvert for Decimal(5, 2) -> Decimal(5, 3)");
        let msg = err.to_string();
        assert!(msg.contains("Column: [[a]]"), "unexpected error: {msg}");
        Ok(())
    }

    /// Sanity check: widening both precision and scale by the same amount is
    /// allowed (the cast is lossless). Decimal(5, 2) -> Decimal(7, 4) gives
    /// scaleIncrease=2, precisionIncrease=2, so `precisionIncrease >= scaleIncrease`.
    #[tokio::test]
    async fn parquet_decimal_widening_succeeds() -> Result<(), DataFusionError> {
        let batch = decimal_batch(5, 2)?;
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Decimal128(7, 4),
            false,
        )]));

        let _ = roundtrip(&batch, required_schema).await?;
        Ok(())
    }

    /// Helper for the #4297 rejection tests: write a 1-row batch and assert
    /// that reading it under `read_type` raises `ParquetSchemaConvert`.
    async fn assert_rejected_conversion(
        file_field: Field,
        values: Arc<dyn arrow::array::Array>,
        read_type: DataType,
    ) -> Result<String, DataFusionError> {
        let file_schema = Arc::new(Schema::new(vec![file_field]));
        let batch = RecordBatch::try_new(Arc::clone(&file_schema), vec![values])?;
        let read_field_name = file_schema.field(0).name();
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            read_field_name,
            read_type,
            false,
        )]));
        let err = roundtrip(&batch, required_schema)
            .await
            .expect_err("expected ParquetSchemaConvert");
        Ok(err.to_string())
    }

    /// Spark allows a Parquet column named `""`, and reading one goes through the same conversion
    /// check as any other column: an `INT64` column named `""` read as `int` is rejected, whether or
    /// not type promotion is allowed, even when every value would fit.
    #[tokio::test]
    async fn empty_named_column_long_read_as_int_errors() -> Result<(), DataFusionError> {
        let file_schema = Arc::new(Schema::new(vec![Field::new("", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![Arc::new(Int64Array::from(vec![1i64, 2]))],
        )?;
        let required_schema = Arc::new(Schema::new(vec![Field::new("", DataType::Int32, true)]));
        for allow_type_promotion in [false, true] {
            let mut options = default_options();
            options.allow_type_promotion = allow_type_promotion;
            let mut stream = scan_parquet(&batch, Arc::clone(&required_schema), options)?;
            let msg = match stream.next().await {
                Some(Err(e)) => e.to_string(),
                other => panic!(
                    "allow_type_promotion={allow_type_promotion}: expected ParquetSchemaConvert, \
                     got {other:?}"
                ),
            };
            assert!(
                msg.contains("Found: INT64") && msg.contains("Expected: int"),
                "allow_type_promotion={allow_type_promotion}: {msg}"
            );
        }
        Ok(())
    }

    /// `INT64 -> INT32` truncates to the lower 32 bits in DataFusion's cast.
    /// Spark's vectorized reader rejects this. See #4297.
    #[tokio::test]
    async fn parquet_long_read_as_int_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(Int64Array::from(vec![1i64, 1 << 33])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int64, false),
            values,
            DataType::Int32,
        )
        .await?;
        assert!(
            msg.contains("Found: INT64") && msg.contains("Expected: int"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `INT64 -> Float64` loses precision for large values; Spark rejects.
    #[tokio::test]
    async fn parquet_long_read_as_double_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(Int64Array::from(vec![1i64, (1i64 << 54) + 1]))
            as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int64, false),
            values,
            DataType::Float64,
        )
        .await?;
        assert!(
            msg.contains("Found: INT64") && msg.contains("Expected: double"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `Float64 -> Float32` overflows / loses precision; Spark rejects.
    #[tokio::test]
    async fn parquet_double_read_as_float_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(Float64Array::from(vec![1.5_f64, 1e40])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Float64, false),
            values,
            DataType::Float32,
        )
        .await?;
        assert!(
            msg.contains("Found: DOUBLE") && msg.contains("Expected: float"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `Float32 -> Int64` truncates the fractional part; Spark rejects.
    #[tokio::test]
    async fn parquet_float_read_as_long_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(Float32Array::from(vec![1.5_f32, 2.5])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Float32, false),
            values,
            DataType::Int64,
        )
        .await?;
        assert!(
            msg.contains("Found: FLOAT") && msg.contains("Expected: bigint"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `Float64 -> Int64` similarly.
    #[tokio::test]
    async fn parquet_double_read_as_long_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(Float64Array::from(vec![1.5_f64, 2.5])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Float64, false),
            values,
            DataType::Int64,
        )
        .await?;
        assert!(
            msg.contains("Found: DOUBLE") && msg.contains("Expected: bigint"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `Int32 -> Float32` loses precision for values past `2^24`. Spark
    /// allows `Int32 -> Float64` but rejects `Int32 -> Float32`.
    #[tokio::test]
    async fn parquet_int_read_as_float_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(Int32Array::from(vec![1, (1 << 25) + 1])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int32, false),
            values,
            DataType::Float32,
        )
        .await?;
        assert!(
            msg.contains("Found: INT32") && msg.contains("Expected: float"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `Int32 -> Timestamp(_, None)`: raw INT32 reinterpreted as epoch seconds
    /// produces dates near the Unix epoch. Only DATE-annotated INT32 columns
    /// (which surface as `Date32`) are allowed to read as `TimestampNTZ`.
    #[tokio::test]
    async fn parquet_int_read_as_timestamp_ntz_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int32, false),
            values,
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
        )
        .await?;
        assert!(
            msg.contains("Found: INT32") && msg.contains("Expected: timestamp"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `TIMESTAMP(NANOS)` read as `timestamp` or `timestamp_ntz`: Spark reads nanosecond
    /// timestamps only as `bigint` (`nanosAsLong`), so the cast to microseconds is rejected
    /// whether or not the file column is UTC-adjusted, at the top level and below a list. See
    /// #7034. The JVM test `native scan rejects TIMESTAMP(NANOS) read as timestamp like Spark`
    /// covers the same reads against Spark; this one pins the leaf path in the error.
    #[tokio::test]
    async fn parquet_nanos_timestamp_read_as_timestamp_errors() -> Result<(), DataFusionError> {
        for file_tz in [Some("UTC"), None] {
            for read_tz in [Some("UTC"), None] {
                let values = Arc::new(
                    TimestampNanosecondArray::from(vec![1_600_000_000_123_456_789i64])
                        .with_timezone_opt(file_tz),
                ) as Arc<dyn arrow::array::Array>;
                let msg = assert_rejected_conversion(
                    Field::new(
                        "t",
                        DataType::Timestamp(TimeUnit::Nanosecond, file_tz.map(Into::into)),
                        false,
                    ),
                    values,
                    DataType::Timestamp(TimeUnit::Microsecond, read_tz.map(Into::into)),
                )
                .await?;
                assert!(
                    msg.contains("Column: [[t]]")
                        && msg.contains("Found: INT64")
                        && msg.contains("Expected: timestamp"),
                    "file tz {file_tz:?}, read tz {read_tz:?}: unexpected error: {msg}"
                );
            }
            // Below a list, the error names the full leaf path.
            let values = TimestampNanosecondArray::from(vec![1_600_000_000_123_456_789i64])
                .with_timezone_opt(file_tz);
            let element = Arc::new(Field::new("element", values.data_type().clone(), true));
            let list = Arc::new(ListArray::new(
                Arc::clone(&element),
                OffsetBuffer::from_lengths([1]),
                Arc::new(values),
                None,
            )) as Arc<dyn arrow::array::Array>;
            let msg = assert_rejected_conversion(
                Field::new("a", DataType::List(element), false),
                list,
                list_type(DataType::Timestamp(
                    TimeUnit::Microsecond,
                    Some("UTC".into()),
                )),
            )
            .await?;
            assert!(
                msg.contains("Column: [[a, list, element]]")
                    && msg.contains("Found: INT64")
                    && msg.contains("Expected: timestamp"),
                "array, file tz {file_tz:?}: unexpected error: {msg}"
            );
        }
        Ok(())
    }

    /// The `TIMESTAMP(NANOS)` rejection keys on the footer check's marker, not on the Arrow
    /// type: a marked leaf is rejected at any depth and with or without a timezone, and an
    /// unmarked nanosecond leaf, which may be INT96, is accepted. Reading nanoseconds as `bigint`
    /// stays allowed.
    #[test]
    fn nanos_timestamp_rejection_keys_on_the_parquet_type() -> Result<(), DataFusionError> {
        let options = default_options();
        let nanos_field = |name: &str, tz: Option<&str>, marked: bool| {
            let field = Field::new(
                name,
                DataType::Timestamp(TimeUnit::Nanosecond, tz.map(Into::into)),
                true,
            );
            if marked {
                field.with_metadata(std::collections::HashMap::from([(
                    NANOS_TIMESTAMP_KEY.to_string(),
                    "true".to_string(),
                )]))
            } else {
                field
            }
        };
        let micros_utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let micros_ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
        for tz in [None, Some("UTC")] {
            for marked in [true, false] {
                let leaf = || Arc::new(nanos_field("t", tz, marked));
                let element = || Arc::new(nanos_field("element", tz, marked));
                let map_of = |value: Field| {
                    DataType::Map(
                        Arc::new(Field::new(
                            "key_value",
                            DataType::Struct(Fields::from(vec![
                                Field::new("key", DataType::Utf8, false),
                                value,
                            ])),
                            false,
                        )),
                        false,
                    )
                };
                for (physical, target) in [
                    (leaf().as_ref().clone(), micros_utc.clone()),
                    (leaf().as_ref().clone(), micros_ntz.clone()),
                    (
                        Field::new("a", DataType::List(element()), true),
                        list_type(micros_utc.clone()),
                    ),
                    (
                        Field::new("a", DataType::Struct(Fields::from(vec![leaf()])), true),
                        struct_type(vec![("t", micros_utc.clone())]),
                    ),
                    (
                        Field::new(
                            "a",
                            DataType::List(Arc::new(Field::new(
                                "element",
                                DataType::Struct(Fields::from(vec![leaf()])),
                                true,
                            ))),
                            true,
                        ),
                        list_type(struct_type(vec![("t", micros_utc.clone())])),
                    ),
                    (
                        Field::new("a", map_of(nanos_field("value", tz, marked)), true),
                        map_of(Field::new("value", micros_utc.clone(), true)),
                    ),
                ] {
                    // Reading a UTC-adjusted timestamp as `timestamp_ntz` is rejected anyway
                    // with the default (Spark 3.x) options; see SPARK-36182.
                    let expected = marked || (tz.is_some() && target == micros_ntz);
                    let check = check_field_conversion(&physical, &target, "a", &options)?;
                    assert_eq!(
                        matches!(check, ConversionCheck::RejectOnNonEmpty { .. }),
                        expected,
                        "{physical:?} (marked: {marked}) read as {target}"
                    );
                }
                let check = check_field_conversion(
                    &leaf().as_ref().clone(),
                    &DataType::Int64,
                    "t",
                    &options,
                )?;
                assert!(matches!(check, ConversionCheck::Accept), "{tz:?} as bigint");
            }
        }
        Ok(())
    }

    /// An INT96 array in the legacy `bag` list layout reaches the conversion check as a
    /// timezone-free nanosecond leaf below a list (#7029), the same Arrow type as a
    /// `TIMESTAMP(NANOS)` leaf, so the `TIMESTAMP(NANOS)` rejection must leave it alone. Write
    /// such a file and read it through the scan.
    #[tokio::test]
    async fn legacy_int96_array_still_reads_as_timestamp() -> Result<(), DataFusionError> {
        use parquet::data_type::{Int96, Int96Type};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let schema = Arc::new(parse_message_type(
            "message spark_schema {
                OPTIONAL GROUP a (LIST) {
                    REPEATED GROUP bag { OPTIONAL INT96 array; }
                }
            }",
        )?);
        // 1970-01-02 00:00:00.001 and 1970-01-03 00:00:00: INT96 holds the nanoseconds of the
        // day (low word first) and then the Julian day.
        const UNIX_EPOCH_JULIAN_DAY: u32 = 2_440_588;
        let mut first = Int96::new();
        first.set_data(1_000_000, 0, UNIX_EPOCH_JULIAN_DAY + 1);
        let mut second = Int96::new();
        second.set_data(0, 0, UNIX_EPOCH_JULIAN_DAY + 2);

        let filename = get_temp_filename().to_str().unwrap().to_string();
        let mut writer =
            SerializedFileWriter::new(File::create(&filename)?, schema, Default::default())?;
        let mut row_group = writer.next_row_group()?;
        let mut a = row_group.next_column()?.unwrap();
        a.typed::<Int96Type>()
            .write_batch(&[first, second], Some(&[3, 3]), Some(&[0, 1]))?;
        a.close()?;
        row_group.close()?;
        writer.close()?;

        let micros_utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let required = Arc::new(Schema::new(vec![Field::new(
            "a",
            list_type(micros_utc),
            true,
        )]));
        let mut stream = scan_parquet_file(filename, required, default_options(), None, false)?;
        let batch = stream.next().await.unwrap()?;
        assert!(stream.next().await.is_none());

        let list = batch.column(0).as_list::<i32>();
        assert_eq!(list.len(), 1);
        let values = list.value(0);
        let expected = TimestampMicrosecondArray::from(vec![86_400_001_000i64, 172_800_000_000])
            .with_timezone("UTC");
        assert_eq!(
            values
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .expect("timestamp(us, UTC) values"),
            &expected
        );
        Ok(())
    }

    /// Write `id INT32 = 1` and `t INT96 = 1970-01-02 00:00:00.001` with the low-level Parquet
    /// writer, adding `arrow_schema` to the footer as the `ARROW:schema` hint when given.
    fn write_int96_file(arrow_schema: Option<&Schema>) -> Result<String, DataFusionError> {
        use parquet::arrow::{encode_arrow_schema, ARROW_SCHEMA_META_KEY};
        use parquet::data_type::{Int32Type as ParquetInt32, Int96, Int96Type};
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let schema = Arc::new(parse_message_type(
            "message spark_schema { REQUIRED INT32 id; OPTIONAL INT96 t; }",
        )?);
        let properties = WriterProperties::builder()
            .set_key_value_metadata(arrow_schema.map(|arrow_schema| {
                vec![KeyValue::new(
                    ARROW_SCHEMA_META_KEY.to_string(),
                    encode_arrow_schema(arrow_schema),
                )]
            }))
            .build();
        let mut t = Int96::new();
        t.set_data(1_000_000, 0, 2_440_589);

        let filename = get_temp_filename().to_str().unwrap().to_string();
        let mut writer =
            SerializedFileWriter::new(File::create(&filename)?, schema, Arc::new(properties))?;
        let mut row_group = writer.next_row_group()?;
        let mut id = row_group.next_column()?.unwrap();
        id.typed::<ParquetInt32>().write_batch(&[1], None, None)?;
        id.close()?;
        let mut column = row_group.next_column()?.unwrap();
        column
            .typed::<Int96Type>()
            .write_batch(&[t], Some(&[1]), None)?;
        column.close()?;
        row_group.close()?;
        writer.close()?;
        Ok(filename)
    }

    /// Read `id` and `t` of [`write_int96_file`] as `int` and `timestamp` with the filter
    /// `id > 0`, with or without row filters, and check that `t` comes back.
    async fn assert_int96_reads_as_timestamp(filename: &str) -> Result<(), DataFusionError> {
        let micros_utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let required = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("t", micros_utc, true),
        ]));
        for row_filters in [false, true] {
            let id_positive: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::Gt,
                Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
            ));
            let mut stream = scan_parquet_file(
                filename.to_string(),
                Arc::clone(&required),
                default_options(),
                Some(id_positive),
                row_filters,
            )?;
            let batch = stream.next().await.unwrap()?;
            assert!(stream.next().await.is_none());
            assert_eq!(
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("timestamp(us, UTC) values"),
                &TimestampMicrosecondArray::from(vec![86_400_001_000i64]).with_timezone("UTC"),
                "row filters: {row_filters}"
            );
        }
        Ok(())
    }

    /// A plain INT96 column reads as `timestamp`, also with row filters, where the footer
    /// check sees it before INT96 coercion, as a timezone-free nanosecond timestamp.
    #[tokio::test]
    async fn int96_reads_as_timestamp_with_row_filters() -> Result<(), DataFusionError> {
        assert_int96_reads_as_timestamp(&write_int96_file(None)?).await
    }

    /// An INT96 column whose `ARROW:schema` hint says `timestamp('ns', tz='UTC')`, as PyArrow
    /// writes with `use_deprecated_int96_timestamps=True`, keeps that timezone through INT96
    /// coercion, and still reads as `timestamp`.
    #[tokio::test]
    async fn int96_with_arrow_timezone_hint_reads_as_timestamp() -> Result<(), DataFusionError> {
        let hint = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
        ]);
        assert_int96_reads_as_timestamp(&write_int96_file(Some(&hint))?).await
    }

    /// `mark_parquet_leaves` counts Parquet leaves while walking the Arrow schema, so every
    /// nested Arrow type must advance the count once per leaf below it. Write leaves
    /// `a.list.element.x INT32`, `a.list.element.n TIMESTAMP(NANOS)` and `t INT96`, with an
    /// `ARROW:schema` hint that restores `a` as a `ListView` or `LargeListView` of the struct,
    /// and read only `t` as `timestamp`: a miscount would put `n`'s marker on `t`.
    #[tokio::test]
    async fn int96_after_list_view_with_nanos_leaf_reads_as_timestamp(
    ) -> Result<(), DataFusionError> {
        use parquet::arrow::{encode_arrow_schema, ARROW_SCHEMA_META_KEY};
        use parquet::data_type::{Int32Type as ParquetInt32, Int64Type, Int96, Int96Type};
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let element = Arc::new(Field::new(
            "element",
            DataType::Struct(Fields::from(vec![
                Field::new("x", DataType::Int32, true),
                Field::new("n", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            ])),
            true,
        ));
        for list_view in [
            DataType::ListView(Arc::clone(&element)),
            DataType::LargeListView(Arc::clone(&element)),
        ] {
            let hint = Schema::new(vec![
                Field::new("a", list_view.clone(), true),
                Field::new(
                    "t",
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                    true,
                ),
            ]);
            let schema = Arc::new(parse_message_type(
                "message spark_schema {
                    OPTIONAL GROUP a (LIST) {
                        REPEATED GROUP list {
                            OPTIONAL GROUP element {
                                OPTIONAL INT32 x;
                                OPTIONAL INT64 n (TIMESTAMP(NANOS, false));
                            }
                        }
                    }
                    OPTIONAL INT96 t;
                }",
            )?);
            let properties = WriterProperties::builder()
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    ARROW_SCHEMA_META_KEY.to_string(),
                    encode_arrow_schema(&hint),
                )]))
                .build();
            let mut t = Int96::new();
            t.set_data(1_000_000, 0, 2_440_589);

            let filename = get_temp_filename().to_str().unwrap().to_string();
            let mut writer =
                SerializedFileWriter::new(File::create(&filename)?, schema, Arc::new(properties))?;
            let mut row_group = writer.next_row_group()?;
            let mut x = row_group.next_column()?.unwrap();
            x.typed::<ParquetInt32>()
                .write_batch(&[1], Some(&[4]), Some(&[0]))?;
            x.close()?;
            let mut n = row_group.next_column()?.unwrap();
            n.typed::<Int64Type>().write_batch(
                &[1_600_000_000_123_456_789],
                Some(&[4]),
                Some(&[0]),
            )?;
            n.close()?;
            let mut column = row_group.next_column()?.unwrap();
            column
                .typed::<Int96Type>()
                .write_batch(&[t], Some(&[1]), None)?;
            column.close()?;
            row_group.close()?;
            writer.close()?;

            let required = Arc::new(Schema::new(vec![Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            )]));
            let mut stream = scan_parquet_file(filename, required, default_options(), None, false)?;
            let batch = stream
                .next()
                .await
                .unwrap()
                .unwrap_or_else(|e| panic!("{list_view}: {e}"));
            assert!(stream.next().await.is_none());
            assert_eq!(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .expect("timestamp(us, UTC) values"),
                &TimestampMicrosecondArray::from(vec![86_400_001_000i64]).with_timezone("UTC"),
                "{list_view}"
            );
        }
        Ok(())
    }

    /// `Int64 -> Date32` similarly: raw INT64 (no DATE annotation, otherwise
    /// the file would surface as `Date32`).
    #[tokio::test]
    async fn parquet_long_read_as_date_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(Int64Array::from(vec![1i64, 2])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Int64, false),
            values,
            DataType::Date32,
        )
        .await?;
        assert!(
            msg.contains("Found: INT64") && msg.contains("Expected: date"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `Date32 -> Timestamp(_, Some(_))` (LTZ). Spark's vectorized reader
    /// allows `Date -> TimestampNTZ` but not `Date -> Timestamp(LTZ)`.
    #[tokio::test]
    async fn parquet_date_read_as_ltz_timestamp_errors() -> Result<(), DataFusionError> {
        let values =
            Arc::new(Date32Array::from(vec![18262, 18263])) as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new("a", DataType::Date32, false),
            values,
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
        )
        .await?;
        assert!(
            msg.contains("Found: INT32") && msg.contains("Expected: timestamp"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `Timestamp(_, _) -> Date32`: no Timestamp updater branches into
    /// `DateType`, so Spark rejects.
    #[tokio::test]
    async fn parquet_timestamp_read_as_date_errors() -> Result<(), DataFusionError> {
        let values = Arc::new(TimestampMicrosecondArray::from(vec![0i64, 1_000_000]))
            as Arc<dyn arrow::array::Array>;
        let msg = assert_rejected_conversion(
            Field::new(
                "a",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
                false,
            ),
            values,
            DataType::Date32,
        )
        .await?;
        assert!(msg.contains("Expected: date"), "unexpected error: {msg}");
        Ok(())
    }

    /// SPARK-26709: an empty Parquet file with a column that would otherwise fail
    /// the type-promotion check (INT32 read as INT64 when allow_type_promotion is
    /// false) must still be readable. Spark's vectorized reader only enforces the
    /// check per row group, so a file with no row groups passes silently. The
    /// adapter's plan-time rejection must not fire for the empty-file case.
    #[tokio::test]
    async fn parquet_empty_file_disallowed_widening() -> Result<(), DataFusionError> {
        let file_schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Int32, false)]));
        let filename = get_temp_filename();
        let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
        let file = File::create(&filename)?;
        let writer = ArrowWriter::try_new(file, Arc::clone(&file_schema), None)?;
        writer.close()?;

        let required_schema =
            Arc::new(Schema::new(vec![Field::new("col", DataType::Int64, false)]));

        let mut spark_parquet_options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        spark_parquet_options.allow_type_promotion = false;

        let expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(
            SparkPhysicalExprAdapterFactory::new(spark_parquet_options, None),
        );

        let object_store_url = ObjectStoreUrl::local_filesystem();
        let parquet_source = ParquetSource::new(required_schema);
        let files = FileGroup::new(vec![PartitionedFile::from_path(filename)?]);
        let file_scan_config =
            FileScanConfigBuilder::new(object_store_url, Arc::new(parquet_source))
                .with_file_groups(vec![files])
                .with_expr_adapter(Some(expr_adapter_factory))
                .build();

        let parquet_exec = DataSourceExec::new(Arc::new(file_scan_config));
        let mut stream = parquet_exec.execute(0, Arc::new(TaskContext::default()))?;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            assert_eq!(batch.num_rows(), 0);
        }
        Ok(())
    }

    /// Companion to `parquet_empty_file_disallowed_widening`: a file with rows
    /// must still raise `ParquetSchemaConvert` when the same widening is
    /// rejected. Verifies the runtime check fires on non-empty input,
    /// matching Spark's per-row-group behavior.
    #[tokio::test]
    async fn parquet_non_empty_file_disallowed_widening_errors() -> Result<(), DataFusionError> {
        let file_schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Int32, false)]));
        let values = Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(Arc::clone(&file_schema), vec![values])?;

        let filename = get_temp_filename();
        let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
        let file = File::create(&filename)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&file_schema), None)?;
        writer.write(&batch)?;
        writer.close()?;

        let required_schema =
            Arc::new(Schema::new(vec![Field::new("col", DataType::Int64, false)]));

        let mut spark_parquet_options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        spark_parquet_options.allow_type_promotion = false;

        let expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(
            SparkPhysicalExprAdapterFactory::new(spark_parquet_options, None),
        );

        let object_store_url = ObjectStoreUrl::local_filesystem();
        let parquet_source = ParquetSource::new(required_schema);
        let files = FileGroup::new(vec![PartitionedFile::from_path(filename)?]);
        let file_scan_config =
            FileScanConfigBuilder::new(object_store_url, Arc::new(parquet_source))
                .with_file_groups(vec![files])
                .with_expr_adapter(Some(expr_adapter_factory))
                .build();

        let parquet_exec = DataSourceExec::new(Arc::new(file_scan_config));
        let mut stream = parquet_exec.execute(0, Arc::new(TaskContext::default()))?;
        let first = stream.next().await.unwrap();
        let err = first.expect_err("expected ParquetSchemaConvert error on non-empty file");
        let msg = err.to_string();
        // The JVM shim sees the inner "[col]" via the JSON `column` field, matching
        // Spark's `Arrays.toString(descriptor.getPath())` format. The Rust display
        // wraps with another `[...]` from the error template.
        assert!(
            msg.contains("Column: [[col]]")
                && msg.contains("Expected: bigint")
                && msg.contains("Found: INT32"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `replace_with_spark_cast` tells the casts DataFusion's default adapter inserts apart from the
    /// casts Comet's planner puts in a predicate by `CastExpr::has_explicit_metadata()`. This pins
    /// what that relies on: `new_with_target_field` sets it, also for a field named `""`, which
    /// Spark allows as a column name. `CastExpr::new` doesn't set it, and `with_new_children` keeps
    /// it.
    #[test]
    fn schema_casts_are_told_apart_by_explicit_target() -> Result<(), DataFusionError> {
        use datafusion::physical_expr::expressions::CastExpr;

        // Built by the planner, from a bare type.
        let planner_cast = CastExpr::new(
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            DataType::Int64,
            None,
        );
        assert!(!planner_cast.has_explicit_metadata());

        // Built by the default adapter, from the table schema's field.
        for name in ["a", ""] {
            let adapter_cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new_with_target_field(
                Arc::new(Column::new(name, 0)),
                Arc::new(Field::new(name, DataType::Int64, true)),
                None,
            ));
            let rebuilt = Arc::clone(&adapter_cast)
                .with_new_children(vec![Arc::new(Column::new(name, 0))])?;
            for cast in [adapter_cast, rebuilt] {
                let cast = cast.downcast_ref::<CastExpr>().expect("a CastExpr");
                assert!(cast.has_explicit_metadata(), "target field {name:?}");
            }
        }
        Ok(())
    }

    /// The pushed-down `substring(s, 1, 2) = 'ab'` data filter over `schema`, the way
    /// `CometNativeScan` sends it: built by the real planner from the proto `CometSubstring` emits,
    /// with Int32 literals for the position and length. `SparkSubstring` takes Int64 positions, so
    /// the planner coerces those literals with `CastExpr::new`.
    fn substring_filter(schema: SchemaRef) -> Result<Arc<dyn PhysicalExpr>, DataFusionError> {
        use crate::execution::planner::PhysicalPlanner;
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::logical_expr::ScalarUDF;
        use datafusion::physical_expr::expressions::CastExpr;
        use datafusion::prelude::SessionContext;
        use datafusion_comet_proto::spark_expression::{self, expr::ExprStruct, literal, Expr};
        use datafusion_spark::function::string::substring::SparkSubstring;

        let session_ctx = Arc::new(SessionContext::new());
        session_ctx.register_udf(ScalarUDF::new_from_impl(SparkSubstring::default()));
        let planner = PhysicalPlanner::new(Arc::clone(&session_ctx), 0);

        let proto_type = |type_id: i32| spark_expression::DataType {
            type_id,
            type_info: None,
        };
        let proto_expr = |expr_struct: ExprStruct| Expr {
            expr_struct: Some(expr_struct),
            query_context: None,
            expr_id: None,
        };
        let int_literal = |value: i32| {
            proto_expr(ExprStruct::Literal(spark_expression::Literal {
                value: Some(literal::Value::IntVal(value)),
                datatype: Some(proto_type(3)), // Int32
                is_null: false,
            }))
        };
        let substring = proto_expr(ExprStruct::ScalarFunc(spark_expression::ScalarFunc {
            func: "substring".to_string(),
            args: vec![
                proto_expr(ExprStruct::Bound(spark_expression::BoundReference {
                    index: 0,
                    datatype: Some(proto_type(7)), // String
                })),
                int_literal(1),
                int_literal(2),
            ],
            return_type: None,
            fail_on_error: false,
            null_short_circuit: false,
        }));
        let predicate = planner.create_expr(
            &proto_expr(ExprStruct::Eq(Box::new(spark_expression::BinaryExpr {
                left: Some(Box::new(substring)),
                right: Some(Box::new(proto_expr(ExprStruct::Literal(
                    spark_expression::Literal {
                        value: Some(literal::Value::StringVal("ab".to_string())),
                        datatype: Some(proto_type(7)),
                        is_null: false,
                    },
                )))),
            }))),
            schema,
        )?;

        // Guard the premise: the planner really does leave DataFusion `CastExpr`s in the predicate.
        let mut casts = 0;
        predicate.apply(|e| {
            if e.downcast_ref::<CastExpr>().is_some() {
                casts += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert!(casts >= 2, "expected planner-inserted casts in {predicate}");
        Ok(predicate)
    }

    /// The casts Comet's planner puts in a pushed-down predicate are not Parquet read conversions.
    /// The file's schema equals the requested schema, so there is no schema evolution of any kind.
    #[tokio::test]
    async fn pushed_substring_filter_keeps_planner_casts() -> Result<(), DataFusionError> {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec![
                "abc", "xyz", "abd", "qrs",
            ]))],
        )?;
        let filename = get_temp_filename().to_str().unwrap().to_string();
        let mut writer = ArrowWriter::try_new(File::create(&filename)?, Arc::clone(&schema), None)?;
        writer.write(&batch)?;
        writer.close()?;
        let predicate = substring_filter(Arc::clone(&schema))?;

        let every_row: &[&str] = &["abc", "xyz", "abd", "qrs"];
        let matching: &[&str] = &["abc", "abd"];
        for (row_filters, allow_type_promotion, expected) in [
            // Control: without row-level filter pushdown (the default) the predicate is only used
            // for row-group and page pruning, so the scan returns every row and leaves the
            // filtering to the Spark `Filter` above it.
            (false, false, every_row),
            // With `spark.comet.parquet.rowFilterPushdown.enabled=true` the predicate is evaluated
            // on every decoded batch. On Spark 3.x (`allow_type_promotion = false`) the planner's
            // Int32 -> Int64 coercion was taken for a disallowed `INT32 -> bigint` promotion, which
            // failed the scan with `ParquetSchemaConvert { column: "[]", .. }`.
            (true, false, matching),
            // Control: Spark 4.x allows that promotion, so this case passed before the fix too.
            (true, true, matching),
        ] {
            let mut options = default_options();
            options.allow_type_promotion = allow_type_promotion;
            let mut stream = scan_parquet_file(
                filename.clone(),
                Arc::clone(&schema),
                options,
                Some(Arc::clone(&predicate)),
                row_filters,
            )?;
            let mut values: Vec<String> = vec![];
            while let Some(batch) = stream.next().await {
                let column = arrow::compute::cast(batch?.column(0), &DataType::Utf8)?;
                values.extend(
                    column
                        .as_string::<i32>()
                        .iter()
                        .flatten()
                        .map(str::to_string),
                );
            }
            assert_eq!(
                values, expected,
                "row_filters={row_filters} allow_type_promotion={allow_type_promotion}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn parquet_roundtrip_unsigned_int() -> Result<(), DataFusionError> {
        let file_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt32, false)]));

        let ids = Arc::new(UInt32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(Arc::clone(&file_schema), vec![ids])?;

        let required_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));

        let _ = roundtrip(&batch, required_schema).await?;

        Ok(())
    }

    /// Write `batch` to a temp Parquet file and execute a `DataSourceExec` over it with
    /// `required_schema` and the Spark adapter configured from `options`, so the
    /// `PhysicalExprAdapter` code runs exactly as it does in a native scan.
    fn scan_parquet(
        batch: &RecordBatch,
        required_schema: SchemaRef,
        options: SparkParquetOptions,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        scan_parquet_with_predicate(batch, required_schema, options, None)
    }

    /// [`scan_parquet`], with `predicate` (if any) given to the scan for row-group pruning.
    fn scan_parquet_with_predicate(
        batch: &RecordBatch,
        required_schema: SchemaRef,
        options: SparkParquetOptions,
        predicate: Option<Arc<dyn PhysicalExpr>>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let filename = get_temp_filename();
        let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
        let file = File::create(&filename)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&batch.schema()), None)?;
        writer.write(batch)?;
        writer.close()?;

        scan_parquet_file(filename, required_schema, options, predicate, false)
    }

    fn scan_parquet_file(
        filename: String,
        required_schema: SchemaRef,
        options: SparkParquetOptions,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        row_filters: bool,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        use crate::parquet::eager_page_index_reader_factory::{
            EagerPageIndexReaderFactory, ScanIoSource,
        };
        use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
        let context = Arc::new(TaskContext::default());
        let reader_factory = EagerPageIndexReaderFactory::new(
            Arc::new(object_store::local::LocalFileSystem::new()),
            context
                .runtime_env()
                .cache_manager
                .get_file_metadata_cache(),
            ScanIoSource::Local,
            &ExecutionPlanMetricsSet::new(),
        )
        .with_conversion_check(Arc::clone(&required_schema), options.clone(), row_filters);
        let object_store_url = ObjectStoreUrl::local_filesystem();

        // Create expression adapter factory for Spark-compatible schema adaptation
        let expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(SparkPhysicalExprAdapterFactory::new(options, None));

        // INT96 coercion as `parquet_exec::get_options` hardcodes it for every native scan.
        let mut table_options = datafusion::config::TableParquetOptions::new();
        table_options.global.coerce_int96 = Some("us".to_string());
        table_options.global.coerce_int96_tz = Some("UTC".to_string());
        let mut parquet_source = ParquetSource::new(required_schema)
            .with_table_parquet_options(table_options)
            .with_pushdown_filters(row_filters)
            .with_enable_page_index(true)
            .with_parquet_file_reader_factory(Arc::new(reader_factory));
        if let Some(predicate) = predicate {
            parquet_source = parquet_source.with_predicate(predicate);
        }

        let files = FileGroup::new(vec![PartitionedFile::from_path(filename)?]);
        let file_scan_config =
            FileScanConfigBuilder::new(object_store_url, Arc::new(parquet_source))
                .with_file_groups(vec![files])
                .with_expr_adapter(Some(expr_adapter_factory))
                .build();

        let parquet_exec = DataSourceExec::new(Arc::new(file_scan_config));
        parquet_exec.execute(0, context)
    }

    /// Create a Parquet file containing a single batch and then read the batch back using
    /// the specified required_schema. This will cause the PhysicalExprAdapter code to be used.
    async fn roundtrip(
        batch: &RecordBatch,
        required_schema: SchemaRef,
    ) -> Result<RecordBatch, DataFusionError> {
        let mut spark_parquet_options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        spark_parquet_options.allow_cast_unsigned_ints = true;
        let mut stream = scan_parquet(batch, required_schema, spark_parquet_options)?;
        stream.next().await.unwrap()
    }

    #[tokio::test]
    async fn adapted_binary_columns_decode_invalid_utf8() -> Result<(), DataFusionError> {
        let values = BinaryArray::from(vec![
            Some("café".as_bytes()),
            None,
            Some(b"A\xed\xa0\x80B".as_slice()),
        ]);
        let required_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let expected = StringArray::from(vec![Some("café"), None, Some("A\u{fffd}B")]);
        let dictionary_type =
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::LargeBinary));

        // DataFusion's binary-to-string coercion matches names exactly and skips dictionaries.
        // These columns reach Comet's case-insensitive schema adapter as binary.
        for (name, binary_type) in [
            ("S", DataType::LargeBinary),
            ("S", DataType::BinaryView),
            ("s", dictionary_type.clone()),
        ] {
            let column = arrow::compute::cast(&values, &binary_type)?;
            let batch = RecordBatch::try_from_iter([(name, column)])?;
            let read = roundtrip(&batch, Arc::clone(&required_schema)).await?;
            let strings = read.column(0).as_string::<i32>();
            assert_eq!(strings, &expected, "{binary_type}");
        }

        let batch = RecordBatch::try_from_iter([("s", new_null_array(&dictionary_type, 3))])?;
        let read = roundtrip(&batch, required_schema).await?;
        assert_eq!(read.column(0).null_count(), 3);
        Ok(())
    }

    #[test]
    fn dictionary_binary_to_string_reports_full_size_on_overflow() -> Result<(), DataFusionError> {
        // Each non-null key references 264,000 replacement bytes. Arrow checks
        // the offsets before allocating the expanded buffer (#7254).
        let wide = vec![0xFF; 88_000];
        let values = BinaryArray::from(vec![wide.as_slice()]);
        let mut keys = vec![Some(0); 8192];
        keys[0] = None;
        let keys = Int32Array::from(keys);
        for value_type in [DataType::Binary, DataType::LargeBinary] {
            let values = arrow::compute::cast(&values, &value_type)?;
            let input = DictionaryArray::<Int32Type>::new(keys.clone(), values);
            let expr = rewrite_events_column(
                input.data_type().clone(),
                DataType::Utf8,
                default_options(),
            )?;
            let batch = RecordBatch::try_from_iter([("events", Arc::new(input) as ArrayRef)])?;
            let error = expr.evaluate(&batch).unwrap_err().to_string();
            assert!(error.contains("2162424000 bytes"), "{value_type}: {error}");
            assert!(
                error.contains("spark.comet.batchSize"),
                "{value_type}: {error}"
            );
        }
        Ok(())
    }

    /// A file whose Arrow schema declares dictionary-typed string and binary columns reads
    /// back as plain `Utf8` and `Binary` when the required schema asks for them, so scalar
    /// functions downstream, `length` among them, never see a `Dictionary` array.
    #[tokio::test]
    async fn dictionary_columns_are_unwrapped_to_required_types() -> Result<(), DataFusionError> {
        let strings: DictionaryArray<Int32Type> =
            vec![Some("hello"), Some("\u{e9}"), None, Some("")]
                .into_iter()
                .collect();
        let keys = Int32Array::from(vec![Some(0), Some(1), None, Some(0)]);
        let values = BinaryArray::from(vec![&b"hello"[..], &[0xff, 0x00][..]]);
        let binaries = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values))?;
        let dictionary =
            |value: DataType| DataType::Dictionary(Box::new(DataType::Int32), Box::new(value));
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", dictionary(DataType::Utf8), true),
            Field::new("b", dictionary(DataType::Binary), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(strings), Arc::new(binaries)])?;
        let required_schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Binary, true),
        ]));

        let read = roundtrip(&batch, required_schema).await?;

        assert_eq!(read.column(0).data_type(), &DataType::Utf8);
        assert_eq!(read.column(1).data_type(), &DataType::Binary);
        let strings = read.column(0).as_string::<i32>();
        assert_eq!(strings.value(1), "\u{e9}");
        assert!(strings.is_null(2));
        let binaries = read.column(1).as_binary::<i32>();
        assert_eq!(binaries.value(1), &[0xff, 0x00]);
        assert!(binaries.is_null(2));
        Ok(())
    }

    #[tokio::test]
    async fn nested_all_null_binary_dictionary_reads_as_string() -> Result<(), DataFusionError> {
        let dictionary =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary));
        let values = new_null_array(&dictionary, 3);
        let batch = struct_batch(Field::new("x", dictionary, true), values)?;
        let required = struct_schema(vec![Field::new("x", DataType::Utf8, true)]);
        let read = roundtrip(&batch, required).await?;
        let parent = read.column(0).as_struct();
        assert_eq!(parent.len(), 3);
        assert_eq!(parent.null_count(), 0);
        assert_eq!(parent.column(0).as_string::<i32>().null_count(), 3);
        Ok(())
    }

    /// Build a one-column batch `s: struct<field>` holding `values`, for the nested
    /// conversion tests (#5671).
    fn struct_batch(field: Field, values: ArrayRef) -> Result<RecordBatch, DataFusionError> {
        let fields = Fields::from(vec![field]);
        let s = StructArray::try_new(fields.clone(), vec![values], None)?;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(fields),
            true,
        )]));
        Ok(RecordBatch::try_new(schema, vec![Arc::new(s)])?)
    }

    /// Read schema `s: struct<fields>` for the nested conversion tests.
    fn struct_schema(fields: Vec<Field>) -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(fields)),
            true,
        )]))
    }

    /// Read `batch` under `required_schema` with the default options, asserting the read is
    /// rejected, and return the error message.
    async fn nested_rejection_message(batch: &RecordBatch, required_schema: SchemaRef) -> String {
        roundtrip(batch, required_schema)
            .await
            .expect_err("expected ParquetSchemaConvert for the nested conversion")
            .to_string()
    }

    /// `INT64 -> int` inside a struct. Spark's vectorized reader runs `getUpdater` per leaf,
    /// so the rejection of the top-level `parquet_long_read_as_int_errors` applies to `s.x`
    /// too; Comet previously cast with `safe: true` and returned `{null}` for the
    /// overflowing row. See #5671.
    #[tokio::test]
    async fn nested_long_read_as_int_errors() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![5_000_000_000i64, 1])),
        )?;
        let msg = nested_rejection_message(
            &batch,
            struct_schema(vec![Field::new("x", DataType::Int32, true)]),
        )
        .await;
        assert!(
            msg.contains("Column: [[s, x]]")
                && msg.contains("Expected: int")
                && msg.contains("Found: INT64"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `INT32 -> string` inside a struct (previously stringified to `"1"`, `"2"`).
    #[tokio::test]
    async fn nested_int_read_as_string_errors() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Int32, true),
            Arc::new(Int32Array::from(vec![1, 2])),
        )?;
        let msg = nested_rejection_message(
            &batch,
            struct_schema(vec![Field::new("x", DataType::Utf8, true)]),
        )
        .await;
        assert!(
            msg.contains("Column: [[s, x]]")
                && msg.contains("Expected: string")
                && msg.contains("Found: INT32"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Decimal precision narrowing inside a struct (previously nulled the value).
    #[tokio::test]
    async fn nested_decimal_narrowing_errors() -> Result<(), DataFusionError> {
        let values = Decimal128Array::from(vec![12_345_678i128])
            .with_precision_and_scale(10, 2)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let batch = struct_batch(
            Field::new("d", DataType::Decimal128(10, 2), true),
            Arc::new(values),
        )?;
        let msg = nested_rejection_message(
            &batch,
            struct_schema(vec![Field::new("d", DataType::Decimal128(5, 2), true)]),
        )
        .await;
        assert!(
            msg.contains("Column: [[s, d]]")
                && msg.contains("Expected: decimal(5,2)")
                && msg.contains("Found: INT64"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `BINARY -> int` inside a struct (previously parsed `"12"` and nulled `"abc"`).
    #[tokio::test]
    async fn nested_string_read_as_int_errors() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Utf8, true),
            Arc::new(StringArray::from(vec!["12", "abc"])),
        )?;
        let msg = nested_rejection_message(
            &batch,
            struct_schema(vec![Field::new("x", DataType::Int32, true)]),
        )
        .await;
        assert!(
            msg.contains("Column: [[s, x]]")
                && msg.contains("Expected: int")
                && msg.contains("Found: BINARY"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `INT32 -> array<int>` inside a struct (previously wrapped each value as `[1]`).
    #[tokio::test]
    async fn nested_int_read_as_list_errors() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Int32, true),
            Arc::new(Int32Array::from(vec![1, 2])),
        )?;
        let list_type = DataType::List(Arc::new(Field::new("element", DataType::Int32, true)));
        let msg = nested_rejection_message(
            &batch,
            struct_schema(vec![Field::new("x", list_type, true)]),
        )
        .await;
        assert!(
            msg.contains("Column: [[s, x]]")
                && msg.contains("Expected: array<int>")
                && msg.contains("Found: INT32"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// `array<int> -> int` inside a struct. Previously the unconverted list array was handed
    /// to `StructArray::new`, which panicked with "Incorrect datatype for StructArray field";
    /// this goes through the default adapter's failure path (`wrap_all_type_mismatches`).
    #[tokio::test]
    async fn nested_list_read_as_int_errors() -> Result<(), DataFusionError> {
        let list = ListArray::new(
            Arc::new(Field::new("element", DataType::Int32, true)),
            OffsetBuffer::new(vec![0, 1, 2].into()),
            Arc::new(Int32Array::from(vec![1, 2])),
            None,
        );
        let batch = struct_batch(
            Field::new("x", list.data_type().clone(), true),
            Arc::new(list),
        )?;
        let msg = nested_rejection_message(
            &batch,
            struct_schema(vec![Field::new("x", DataType::Int32, true)]),
        )
        .await;
        assert!(
            msg.contains("Column: [[s, x]]") && msg.contains("Expected: int"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// The walk descends through lists: `array<struct<x: INT64>>` read as
    /// `array<struct<x: int>>` is rejected at the leaf, with the list element in the path.
    #[tokio::test]
    async fn nested_list_of_struct_long_read_as_int_errors() -> Result<(), DataFusionError> {
        let element_fields = Fields::from(vec![Field::new("x", DataType::Int64, true)]);
        let elements = StructArray::try_new(
            element_fields.clone(),
            vec![Arc::new(Int64Array::from(vec![5_000_000_000i64, 1]))],
            None,
        )?;
        let element_field = Arc::new(Field::new(
            "element",
            DataType::Struct(element_fields),
            true,
        ));
        let list = ListArray::new(
            element_field,
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(elements),
            None,
        );
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            list.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(file_schema, vec![Arc::new(list)])?;

        let read_element = Field::new(
            "element",
            DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int32, true)])),
            true,
        );
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::List(Arc::new(read_element)),
            true,
        )]));
        let msg = nested_rejection_message(&batch, required_schema).await;
        assert!(
            // The synthetic `list` segment assumes standard encoding; Arrow omits custom names.
            msg.contains("Column: [[a, list, element, x]]")
                && msg.contains("Expected: int")
                && msg.contains("Found: INT64"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_representations_preserve_missing_struct_fields() -> Result<(), DataFusionError> {
        let fields = Fields::from(vec![
            Field::new("old", DataType::Int64, true),
            Field::new("keep", DataType::Int64, true),
        ]);
        let values = StructArray::try_new(
            fields.clone(),
            vec![
                Arc::new(Int64Array::from(vec![Some(7), Some(8), None])),
                Arc::new(Int64Array::from(vec![Some(2), Some(3), None])),
            ],
            Some(arrow::buffer::NullBuffer::from(vec![true, true, false])),
        )?;
        let item = Arc::new(Field::new("item", DataType::Struct(fields), true));
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&item),
            OffsetBuffer::new(vec![0, 1, 2, 3].into()),
            Arc::new(values),
            Some(arrow::buffer::NullBuffer::from(vec![true, false, true])),
        )?);
        let requested_item = Arc::new(Field::new(
            "item",
            DataType::Struct(Fields::from(vec![
                Field::new("missing", DataType::Int64, true),
                Field::new("keep", DataType::Int64, true),
            ])),
            true,
        ));
        let representations = |item: &Arc<Field>| {
            [
                DataType::LargeList(Arc::clone(item)),
                DataType::List(Arc::clone(item)),
                DataType::FixedSizeList(Arc::clone(item), 1),
                DataType::ListView(Arc::clone(item)),
                DataType::LargeListView(Arc::clone(item)),
            ]
        };
        for physical in representations(&item) {
            let array = arrow::compute::cast(&list, &physical)?;
            for nested in [false, true] {
                let batch = if nested {
                    struct_batch(Field::new("a", physical.clone(), true), Arc::clone(&array))?
                } else {
                    RecordBatch::try_new(
                        Arc::new(Schema::new(vec![Field::new("a", physical.clone(), true)])),
                        vec![Arc::clone(&array)],
                    )?
                };
                for target in representations(&requested_item) {
                    let field = Field::new("a", target.clone(), true);
                    let schema = if nested {
                        struct_schema(vec![field])
                    } else {
                        Arc::new(Schema::new(vec![field]))
                    };
                    // Write real Parquet, retaining Arrow's list representation metadata.
                    // Field IDs are disabled by roundtrip's default options.
                    let result = roundtrip(&batch, Arc::clone(&schema)).await?;
                    assert_eq!(result.schema(), schema);
                    let output = if nested {
                        result.column(0).as_struct().column(0)
                    } else {
                        result.column(0)
                    };
                    let output =
                        arrow::compute::cast(output, &DataType::List(Arc::clone(&requested_item)))?;
                    let output = output.as_list::<i32>();
                    assert_eq!(output.len(), 3);
                    assert!(output.is_null(1));
                    let first = output.value(0);
                    let first = first.as_struct();
                    assert!(first.column(0).is_null(0), "{physical:?} -> {target:?}, nested={nested}: missing field read old's value");
                    assert_eq!(first.column(1).as_primitive::<Int64Type>().value(0), 2);
                    assert!(output.value(2).is_null(0));
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn nested_list_offset_width_preserves_values() -> Result<(), DataFusionError> {
        for large in [false, true] {
            let values = vec![Some(vec![Some(5_000_000_000i64), None]), None, Some(vec![])];
            let array: ArrayRef = if large {
                Arc::new(LargeListArray::from_iter_primitive::<Int64Type, _, _>(
                    values,
                ))
            } else {
                Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(values))
            };
            let batch = struct_batch(Field::new("a", array.data_type().clone(), true), array)?;
            for large_target in [false, true] {
                let item = Arc::new(Field::new("item", DataType::Int64, true));
                let target = if large_target {
                    DataType::LargeList(item)
                } else {
                    DataType::List(item)
                };
                let schema = struct_schema(vec![Field::new("a", target, true)]);
                let result = roundtrip(&batch, Arc::clone(&schema)).await?;
                assert_eq!(result.schema(), schema);
                let expected = arrow::compute::cast(batch.column(0), schema.field(0).data_type())?;
                assert_eq!(result.column(0).to_data(), expected.to_data());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn nested_list_view_conversion() -> Result<(), DataFusionError> {
        let values = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(5_000_000_000), None]),
            None,
            Some(vec![]),
        ]);
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        for physical_type in [
            DataType::ListView(Arc::clone(&item)),
            DataType::LargeListView(Arc::clone(&item)),
        ] {
            let array = arrow::compute::cast(&values, &physical_type)?;
            let batch = struct_batch(Field::new("a", physical_type, true), array)?;
            let schema = struct_schema(vec![Field::new(
                "a",
                DataType::List(Arc::clone(&item)),
                true,
            )]);
            let result = roundtrip(&batch, Arc::clone(&schema)).await?;
            assert_eq!(result.schema(), schema);
            assert_eq!(
                result.column(0).as_struct().column(0).to_data(),
                values.to_data()
            );

            let narrow_item = Arc::new(Field::new("item", DataType::Int32, true));
            for target in [
                DataType::List(Arc::clone(&narrow_item)),
                DataType::ListView(Arc::clone(&narrow_item)),
                DataType::LargeListView(narrow_item),
            ] {
                let msg = nested_rejection_message(
                    &batch,
                    struct_schema(vec![Field::new("a", target, true)]),
                )
                .await;
                assert!(
                    msg.contains("Column: [[s, a, list, item]]")
                        && msg.contains("Expected: int")
                        && msg.contains("Found: INT64"),
                    "{msg}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn nested_fixed_size_list_preserves_values() -> Result<(), DataFusionError> {
        let values = FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
            vec![
                Some(vec![Some(1), Some(2)]),
                None,
                Some(vec![Some(5_000_000_000), None]),
            ],
            2,
        );
        let batch = struct_batch(
            Field::new("a", values.data_type().clone(), true),
            Arc::new(values),
        )?;
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        for target in [
            DataType::List(Arc::clone(&item)),
            DataType::LargeList(Arc::clone(&item)),
            DataType::FixedSizeList(item, 2),
        ] {
            let schema = struct_schema(vec![Field::new("a", target, true)]);
            let result = roundtrip(&batch, Arc::clone(&schema)).await?;
            assert_eq!(result.schema(), schema);
            let expected = arrow::compute::cast(batch.column(0), schema.field(0).data_type())?;
            assert_eq!(result.column(0).to_data(), expected.to_data());
        }
        Ok(())
    }

    #[tokio::test]
    async fn nested_fixed_size_list_rejects_narrowing() -> Result<(), DataFusionError> {
        let values = FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
            vec![Some(vec![Some(5_000_000_000), Some(1)])],
            2,
        );
        let batch = struct_batch(
            Field::new("a", values.data_type().clone(), true),
            Arc::new(values),
        )?;
        let item = Arc::new(Field::new("item", DataType::Int32, true));
        for target in [
            DataType::List(Arc::clone(&item)),
            DataType::LargeList(Arc::clone(&item)),
            DataType::FixedSizeList(item, 2),
        ] {
            let msg = nested_rejection_message(
                &batch,
                struct_schema(vec![Field::new("a", target, true)]),
            )
            .await;
            assert!(
                msg.contains("Column: [[s, a, list, item]]")
                    && msg.contains("Expected: int")
                    && msg.contains("Found: INT64"),
                "{msg}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn nested_large_list_rejects_narrowing() -> Result<(), DataFusionError> {
        let values =
            LargeListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(
                5_000_000_000i64,
            )])]);
        let batch = struct_batch(
            Field::new("a", values.data_type().clone(), true),
            Arc::new(values),
        )?;
        for large_target in [false, true] {
            let item = Arc::new(Field::new("item", DataType::Int32, true));
            let target = if large_target {
                DataType::LargeList(item)
            } else {
                DataType::List(item)
            };
            let msg = nested_rejection_message(
                &batch,
                struct_schema(vec![Field::new("a", target, true)]),
            )
            .await;
            assert!(
                msg.contains("Column: [[s, a, list, item]]")
                    && msg.contains("Expected: int")
                    && msg.contains("Found: INT64"),
                "{msg}"
            );
        }
        Ok(())
    }

    #[test]
    fn nested_dictionary_containers_are_checked_by_value_type() -> Result<(), DataFusionError> {
        let options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        let physical_struct = DataType::Struct(Fields::from(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("unused", DataType::Int32, true),
        ]));
        let pruned = DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int64, true)]));
        let narrowed = DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int32, true)]));
        for (physical, target, invalid_target) in [
            (physical_struct.clone(), pruned.clone(), narrowed.clone()),
            (
                DataType::LargeList(Arc::new(Field::new("item", physical_struct.clone(), true))),
                DataType::List(Arc::new(Field::new("item", pruned.clone(), true))),
                DataType::List(Arc::new(Field::new("item", narrowed.clone(), true))),
            ),
            (
                map_type(physical_struct),
                map_type(pruned),
                map_type(narrowed),
            ),
        ] {
            let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(physical));
            assert!(matches!(
                check_conversion(&dictionary, &target, "a", &options)?,
                ConversionCheck::Accept
            ));
            assert!(matches!(
                check_conversion(&dictionary, &invalid_target, "a", &options)?,
                ConversionCheck::RejectOnNonEmpty { .. }
            ));
        }
        Ok(())
    }

    #[test]
    fn nested_map_shape_mismatch_is_rejected() -> Result<(), DataFusionError> {
        let options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        let valid = map_type(DataType::Int64);
        let DataType::Map(entries, _) = &valid else {
            unreachable!()
        };
        for invalid in [
            DataType::Map(Arc::clone(entries), true),
            DataType::Map(
                Arc::new(Field::new("key_value", DataType::Int64, false)),
                false,
            ),
            DataType::Map(
                Arc::new(Field::new(
                    "key_value",
                    DataType::Struct(Fields::from(vec![Field::new("key", DataType::Utf8, false)])),
                    false,
                )),
                false,
            ),
        ] {
            for (physical, target) in [(&valid, &invalid), (&invalid, &valid)] {
                assert!(check_conversion(physical, target, "m", &options).is_err());
            }
        }
        Ok(())
    }

    /// Build the Arrow `Map<string, value_type>` type with Parquet's `key_value` / `key` /
    /// `value` names, as Spark-written files surface it.
    fn map_type(value_type: DataType) -> DataType {
        map_type_with_key(DataType::Utf8, value_type)
    }

    /// [`map_type`] with keys of `key_type`.
    fn map_type_with_key(key_type: DataType, value_type: DataType) -> DataType {
        let entries = Fields::from(vec![
            Field::new("key", key_type, false),
            Field::new("value", value_type, true),
        ]);
        DataType::Map(
            Arc::new(Field::new("key_value", DataType::Struct(entries), false)),
            false,
        )
    }

    /// The walk descends through maps: `map<string, INT64>` read as `map<string, int>` is
    /// rejected at the value leaf, with the entries field in the path.
    #[tokio::test]
    async fn nested_map_value_long_read_as_int_errors() -> Result<(), DataFusionError> {
        let DataType::Map(entries_field, _) = map_type(DataType::Int64) else {
            unreachable!()
        };
        let DataType::Struct(entries_fields) = entries_field.data_type() else {
            unreachable!()
        };
        let entries = StructArray::try_new(
            entries_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["k"])),
                Arc::new(Int64Array::from(vec![5_000_000_000i64])),
            ],
            None,
        )?;
        let map = MapArray::try_new(
            Arc::clone(&entries_field),
            OffsetBuffer::new(vec![0, 1].into()),
            entries,
            None,
            false,
        )?;
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "m",
            map.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(file_schema, vec![Arc::new(map)])?;

        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "m",
            map_type(DataType::Int32),
            true,
        )]));
        let msg = nested_rejection_message(&batch, required_schema).await;
        assert!(
            msg.contains("Column: [[m, key_value, value]]")
                && msg.contains("Expected: int")
                && msg.contains("Found: INT64"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Nested fields resolve with the same case-insensitive fold as the runtime convert, so
    /// the rule applies to file field `X` read as `x` and the path names the file field.
    #[tokio::test]
    async fn nested_case_insensitive_field_match_applies_rules() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("X", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![1i64, 2])),
        )?;
        let msg = nested_rejection_message(
            &batch,
            struct_schema(vec![Field::new("x", DataType::Int32, true)]),
        )
        .await;
        assert!(
            msg.contains("Column: [[s, X]]") && msg.contains("Found: INT64"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Nested fields resolve by Parquet field id when `use_field_id` is set (names differ),
    /// and the rule applies to the id-matched pair.
    #[tokio::test]
    async fn nested_field_id_match_applies_rules() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("a", DataType::Int64, true).with_metadata(id_meta("1")),
            Arc::new(Int64Array::from(vec![1i64, 2])),
        )?;
        let required_schema = struct_schema(vec![
            Field::new("b", DataType::Int32, true).with_metadata(id_meta("1"))
        ]);
        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.use_field_id = true;
        let mut stream = scan_parquet(&batch, required_schema, options)?;
        let err = stream
            .next()
            .await
            .unwrap()
            .expect_err("expected ParquetSchemaConvert for the id-matched nested field");
        let msg = err.to_string();
        assert!(
            msg.contains("Column: [[s, a]]")
                && msg.contains("Expected: int")
                && msg.contains("Found: INT64"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// Losing name claims read NULL, but a nested leaf must still pass Spark's conversion
    /// check. Root losing-field validation is tracked separately in #7207.
    #[tokio::test]
    async fn conflicting_field_claims_validate_losing_fields_at_every_depth(
    ) -> Result<(), DataFusionError> {
        use arrow::buffer::NullBuffer;

        for depth in 0..=2 {
            for reverse in [false, true] {
                for losing_type in [DataType::Int64, DataType::Int32] {
                    let values: ArrayRef =
                        Arc::new(Int64Array::from(vec![Some(11), Some(22), None, Some(44)]));
                    let mut batch = RecordBatch::try_new(
                        Arc::new(Schema::new(vec![
                            Field::new("A", DataType::Int64, true).with_metadata(id_meta("1"))
                        ])),
                        vec![Arc::clone(&values)],
                    )?;
                    let mut fields = vec![
                        Field::new("x", DataType::Int64, true).with_metadata(id_meta("1")),
                        Field::new("a", losing_type.clone(), true),
                    ];
                    let mut columns = vec![values, new_null_array(&losing_type, 4)];
                    if reverse {
                        fields.reverse();
                        columns.reverse();
                    }
                    let mut expected =
                        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
                    for level in 0..depth {
                        let wrap = |batch: RecordBatch| -> Result<RecordBatch, DataFusionError> {
                            let array = StructArray::try_new(
                                batch.schema().fields().clone(),
                                batch.columns().to_vec(),
                                Some(NullBuffer::from(vec![true, false, true, true])),
                            )?;
                            Ok(RecordBatch::try_new(
                                Arc::new(Schema::new(vec![Field::new(
                                    format!("s{level}"),
                                    array.data_type().clone(),
                                    true,
                                )])),
                                vec![Arc::new(array)],
                            )?)
                        };
                        batch = wrap(batch)?;
                        expected = wrap(expected)?;
                    }
                    let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
                    options.use_field_id = true;
                    let mut stream = scan_parquet(&batch, expected.schema(), options)?;
                    let read = stream.next().await.unwrap();
                    if depth > 0 && losing_type == DataType::Int32 {
                        let error = read.expect_err("losing nested leaf must still be validated");
                        let message = error.to_string();
                        let column = (0..depth)
                            .rev()
                            .map(|level| format!("s{level}"))
                            .chain(std::iter::once("A".to_string()))
                            .collect::<Vec<_>>()
                            .join(", ");
                        assert!(
                            message.contains(&format!("Column: [[{column}]]")),
                            "{message}"
                        );
                        assert!(message.contains("Expected: int"), "{message}");
                        assert!(message.contains("Found: INT64"), "{message}");
                        continue;
                    }
                    let read = read?;
                    assert_eq!(
                        read, expected,
                        "depth={depth}, reverse={reverse}, losing_type={losing_type}"
                    );
                    assert!(stream.next().await.is_none());
                }
            }
        }
        Ok(())
    }

    /// Disallowed widening (`INT32 -> bigint` with `allow_type_promotion` off) inside a
    /// struct defers to `RejectOnNonEmpty`, like the top level: a non-empty file fails ...
    #[tokio::test]
    async fn nested_disallowed_widening_rejects_non_empty() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Int32, true),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
        )?;
        let required_schema = struct_schema(vec![Field::new("x", DataType::Int64, true)]);
        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.allow_type_promotion = false;
        let mut stream = scan_parquet(&batch, required_schema, options)?;
        let err = stream
            .next()
            .await
            .unwrap()
            .expect_err("expected ParquetSchemaConvert for nested disallowed widening");
        let msg = err.to_string();
        assert!(
            msg.contains("Column: [[s, x]]")
                && msg.contains("Expected: bigint")
                && msg.contains("Found: INT32"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// ... while an empty file (no row groups, SPARK-26709) still reads.
    #[tokio::test]
    async fn nested_disallowed_widening_passes_for_empty_file() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Int32, true),
            Arc::new(Int32Array::from(Vec::<i32>::new())),
        )?;
        let required_schema = struct_schema(vec![Field::new("x", DataType::Int64, true)]);
        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.allow_type_promotion = false;
        let mut stream = scan_parquet(&batch, required_schema, options)?;
        while let Some(batch) = stream.next().await {
            assert_eq!(batch?.num_rows(), 0);
        }
        Ok(())
    }

    /// Spark checks a conversion only while it decodes a row group, so a file with nothing to
    /// decode reads even when a column, top-level or nested, has a type Spark rejects. A file
    /// with a row still fails (#6506).
    #[tokio::test]
    async fn rejected_conversions_pass_for_empty_file() -> Result<(), DataFusionError> {
        for (physical_type, target_type) in [
            (DataType::Utf8, DataType::Int32),
            (DataType::Binary, DataType::Decimal128(37, 1)),
            (DataType::Decimal128(10, 4), DataType::Decimal128(10, 2)),
            (DataType::Int32, DataType::Decimal128(9, 0)),
            (DataType::Int64, DataType::Int32),
            (DataType::Int32, list_type(DataType::Int32)),
            (DataType::Int32, map_type(DataType::Int32)),
        ] {
            for nested in [false, true] {
                let schema = |t: &DataType| {
                    let t = if nested {
                        struct_type(vec![("x", t.clone())])
                    } else {
                        t.clone()
                    };
                    Arc::new(Schema::new(vec![Field::new("s", t, true)]))
                };
                let label = format!("{physical_type} read as {target_type}, nested: {nested}");
                let file_schema = schema(&physical_type);
                let required_schema = schema(&target_type);

                let empty = RecordBatch::new_empty(Arc::clone(&file_schema));
                let mut stream =
                    scan_parquet(&empty, Arc::clone(&required_schema), default_options())?;
                while let Some(batch) = stream.next().await {
                    let batch = batch.unwrap_or_else(|e| panic!("{label}: {e}"));
                    assert_eq!(batch.num_rows(), 0, "{label}");
                }

                let one_row = RecordBatch::try_new(
                    Arc::clone(&file_schema),
                    vec![new_null_array(file_schema.field(0).data_type(), 1)],
                )?;
                let mut stream = scan_parquet(&one_row, required_schema, default_options())?;
                let err = stream.next().await.unwrap().expect_err(&label);
                let column = if nested { "[[s, x]]" } else { "[[s]]" };
                assert!(err.to_string().contains(column), "{label}: {err}");
            }
        }
        Ok(())
    }

    /// A losing leaf's rejection is deferred too: neither an empty file nor a pruned row
    /// group may raise it before any rows are decoded.
    #[tokio::test]
    async fn losing_field_claim_rejection_passes_for_empty_and_pruned_reads(
    ) -> Result<(), DataFusionError> {
        let nested = struct_batch(
            Field::new("A", DataType::Int64, true).with_metadata(id_meta("1")),
            Arc::new(Int64Array::from(vec![7])),
        )?;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                nested.schema().field(0).clone(),
                Field::new("id", DataType::Int32, false),
            ])),
            vec![
                Arc::clone(nested.column(0)),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )?;
        for reverse in [false, true] {
            let mut fields = vec![
                Field::new("x", DataType::Int64, true).with_metadata(id_meta("1")),
                Field::new("a", DataType::Int32, true),
            ];
            if reverse {
                fields.reverse();
            }
            let required = Arc::new(Schema::new(vec![
                struct_schema(fields).field(0).clone(),
                Field::new("id", DataType::Int32, false),
            ]));
            let mut options = default_options();
            options.use_field_id = true;
            let id_is_100: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 1)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(100)))),
            ));
            for (input, predicate) in [
                (RecordBatch::new_empty(batch.schema()), None),
                (batch.clone(), Some(id_is_100)),
            ] {
                let mut stream = scan_parquet_with_predicate(
                    &input,
                    Arc::clone(&required),
                    options.clone(),
                    predicate,
                )?;
                while let Some(read) = stream.next().await {
                    assert_eq!(read?.num_rows(), 0, "reverse={reverse}");
                }
            }
        }
        Ok(())
    }

    /// The same holds for a file whose only row group a filter prunes (#6506).
    #[tokio::test]
    async fn rejected_conversion_passes_for_pruned_row_group() -> Result<(), DataFusionError> {
        for nested in [false, true] {
            let decimals: ArrayRef =
                Arc::new(Decimal128Array::from(vec![12_345i128]).with_precision_and_scale(10, 4)?);
            let (s, read_type) = if nested {
                let fields = Fields::from(vec![Field::new("d", DataType::Decimal128(10, 4), true)]);
                (
                    Arc::new(StructArray::try_new(fields, vec![decimals], None)?) as ArrayRef,
                    struct_type(vec![("d", DataType::Decimal128(10, 2))]),
                )
            } else {
                (decimals, DataType::Decimal128(10, 2))
            };
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("s", s.data_type().clone(), true),
                ])),
                vec![Arc::new(Int32Array::from(vec![1])), s],
            )?;
            let required_schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("s", read_type, true),
            ]));
            let id_is_100: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("id", 0)),
                Operator::Eq,
                Arc::new(Literal::new(ScalarValue::Int32(Some(100)))),
            ));

            let mut stream = scan_parquet_with_predicate(
                &batch,
                Arc::clone(&required_schema),
                default_options(),
                Some(id_is_100),
            )?;
            while let Some(read) = stream.next().await {
                assert_eq!(read?.num_rows(), 0, "nested: {nested}");
            }

            let err = nested_rejection_message(&batch, required_schema).await;
            let column = if nested { "[[s, d]]" } else { "[[s]]" };
            assert!(err.contains(column), "nested: {nested}: {err}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_conversion_precedes_row_filter() -> Result<(), DataFusionError> {
        use parquet::file::properties::WriterProperties;
        for nested in [false, true] {
            let strings: ArrayRef = Arc::new(StringArray::from(vec!["bad", "bad"]));
            let (values, read_type) = if nested {
                let fields = Fields::from(vec![Field::new("x", DataType::Utf8, true)]);
                (
                    Arc::new(StructArray::try_new(fields, vec![strings], None)?) as ArrayRef,
                    struct_type(vec![("x", DataType::Int32)]),
                )
            } else {
                (strings, DataType::Int32)
            };
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("s", values.data_type().clone(), true),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int32Array::from(vec![1, 3])), values],
            )?;
            let required = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("s", read_type, true),
            ]));
            let filename = get_temp_filename().to_str().unwrap().to_string();
            let props = WriterProperties::builder()
                .set_dictionary_enabled(false)
                .build();
            let mut writer = ArrowWriter::try_new(File::create(&filename)?, schema, Some(props))?;
            writer.write(&batch)?;
            writer.close()?;
            for row_filters in [false, true] {
                for id in [2, 100] {
                    let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("id", 0)),
                        Operator::Eq,
                        Arc::new(Literal::new(ScalarValue::Int32(Some(id)))),
                    ));
                    let mut stream = scan_parquet_file(
                        filename.clone(),
                        Arc::clone(&required),
                        default_options(),
                        Some(predicate),
                        row_filters,
                    )?;
                    if id == 100 {
                        while let Some(batch) = stream.next().await {
                            assert_eq!(batch?.num_rows(), 0);
                        }
                    } else {
                        let error = stream
                            .next()
                            .await
                            .unwrap()
                            .expect_err("conversion must precede row selection")
                            .to_string();
                        let column = if nested { "[[s, x]]" } else { "[[s]]" };
                        assert!(
                            error.contains(column)
                                && error.contains("Expected: int")
                                && error.contains("Found: BINARY"),
                            "{error}"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Page-index pruning, like row-group pruning, must finish before the data-read guard.
    #[tokio::test]
    async fn deferred_conversion_respects_page_pruning() -> Result<(), DataFusionError> {
        use parquet::file::properties::{EnabledStatistics, WriterProperties};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 3])),
                Arc::new(StringArray::from(vec!["bad", "bad"])),
            ],
        )?;
        let required = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("s", DataType::Int32, false),
        ]));
        let filename = get_temp_filename().to_str().unwrap().to_string();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(1)
            .set_write_batch_size(1)
            .build();
        let mut writer = ArrowWriter::try_new(File::create(&filename)?, schema, Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
        ));
        for row_filters in [false, true] {
            let mut stream = scan_parquet_file(
                filename.clone(),
                Arc::clone(&required),
                default_options(),
                Some(Arc::clone(&predicate)),
                row_filters,
            )?;
            while let Some(batch) = stream.next().await {
                assert_eq!(batch?.num_rows(), 0);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn legacy_list_shape_rejects_empty_and_pruned_files() -> Result<(), DataFusionError> {
        use parquet::data_type::Int32Type as ParquetInt32;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;
        for nested in [false, true] {
            for legacy in [false, true] {
                for empty in [false, true] {
                    let list = if legacy {
                        "REPEATED INT32 element;"
                    } else {
                        "REPEATED GROUP list { REQUIRED INT32 element; }"
                    };
                    let field = format!("REQUIRED GROUP a (LIST) {{ {list} }}");
                    let field = if nested {
                        format!("REQUIRED GROUP s {{ {field} }}")
                    } else {
                        field
                    };
                    let schema = Arc::new(parse_message_type(&format!(
                        "message schema {{ REQUIRED INT32 id; {field} }}"
                    ))?);
                    let filename = get_temp_filename().to_str().unwrap().to_string();
                    let mut writer = SerializedFileWriter::new(
                        File::create(&filename)?,
                        schema,
                        Default::default(),
                    )?;
                    if !empty {
                        let mut row_group = writer.next_row_group()?;
                        let mut id = row_group.next_column()?.unwrap();
                        id.typed::<ParquetInt32>().write_batch(&[1], None, None)?;
                        id.close()?;
                        let mut a = row_group.next_column()?.unwrap();
                        a.typed::<ParquetInt32>()
                            .write_batch(&[1], Some(&[1]), Some(&[0]))?;
                        a.close()?;
                        row_group.close()?;
                    }
                    writer.close()?;
                    for element in [list_type(DataType::Int32), map_type(DataType::Int32)] {
                        let required = Arc::new(Schema::new(vec![
                            Field::new("id", DataType::Int32, false),
                            if nested {
                                Field::new("s", struct_type(vec![("a", list_type(element))]), false)
                            } else {
                                Field::new("a", list_type(element), false)
                            },
                        ]));
                        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("id", 0)),
                            Operator::Eq,
                            Arc::new(Literal::new(ScalarValue::Int32(Some(100)))),
                        ));
                        let mut stream = scan_parquet_file(
                            filename.clone(),
                            required,
                            default_options(),
                            Some(predicate),
                            true,
                        )?;
                        if legacy {
                            let error = stream
                                .next()
                                .await
                                .unwrap()
                                .expect_err("legacy repeated primitive cannot be clipped")
                                .to_string();
                            let column = if nested {
                                "Column: [[s, a]]"
                            } else {
                                "Column: [[a]]"
                            };
                            assert!(error.contains(column), "{error}");
                        } else {
                            while let Some(batch) = stream.next().await {
                                assert_eq!(batch?.num_rows(), 0);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// A shape mismatch fails when the file is opened only where Spark fails then too, because
    /// it can't clip the file's type to the requested one. Spark doesn't clip a primitive read
    /// as an array or map of primitives, so only decoding a row group rejects that (#6506).
    #[test]
    fn shape_mismatch_rejects_at_open_only_where_spark_cannot_clip() -> Result<(), DataFusionError>
    {
        let options = default_options();
        let int_list = list_type(DataType::Int32);
        for (physical, target) in [
            (DataType::Int32, int_list.clone()),
            (DataType::Int32, map_type(DataType::Int32)),
        ] {
            assert!(
                matches!(
                    check_conversion(&physical, &target, "a", &options)?,
                    ConversionCheck::RejectOnNonEmpty { .. }
                ),
                "{physical} read as {target}"
            );
        }
        for (physical, target) in [
            (int_list.clone(), DataType::Int32),
            (DataType::Int32, struct_type(vec![("y", DataType::Int32)])),
            (DataType::Utf8, struct_type(vec![("y", DataType::Int32)])),
            (DataType::Int32, list_type(int_list.clone())),
            (DataType::Int32, map_type(int_list.clone())),
            (struct_type(vec![("y", DataType::Int32)]), int_list),
        ] {
            assert!(
                check_conversion(&physical, &target, "a", &options).is_err(),
                "{physical} read as {target}"
            );
        }
        Ok(())
    }

    /// Spark fails an unclippable shape when it opens the file, before it decodes a sibling it
    /// would also reject, so the shape mismatch wins over a deferred sibling in either order.
    #[test]
    fn rejection_at_open_wins_over_a_deferred_sibling() {
        let options = default_options();
        let int_list = list_type(DataType::Int32);
        for (physical, target) in [
            (
                struct_type(vec![("a", DataType::Utf8), ("b", int_list.clone())]),
                struct_type(vec![("a", DataType::Int32), ("b", DataType::Int32)]),
            ),
            (
                struct_type(vec![("b", int_list.clone()), ("a", DataType::Utf8)]),
                struct_type(vec![("b", DataType::Int32), ("a", DataType::Int32)]),
            ),
            (
                map_type_with_key(DataType::Int64, int_list.clone()),
                map_type_with_key(DataType::Int32, DataType::Int32),
            ),
        ] {
            assert!(
                check_conversion(&physical, &target, "s", &options).is_err(),
                "{physical} read as {target}"
            );
        }
    }

    #[test]
    fn absent_container_selections_do_not_add_conversion_errors() -> Result<(), DataFusionError> {
        let physical = DataType::Struct(
            vec![Arc::new(
                Field::new("A", DataType::Int64, true).with_metadata(id_meta("1")),
            )]
            .into(),
        );
        for (case_sensitive, missing_id) in [(true, false), (false, true)] {
            let mut options = default_options();
            options.use_field_id = true;
            options.case_sensitive = case_sensitive;
            let mut absent = Field::new("a", struct_type(vec![("v", DataType::Int64)]), true);
            if missing_id {
                absent = absent.with_metadata(id_meta("2"));
            }
            let target = DataType::Struct(
                vec![
                    Arc::new(Field::new("x", DataType::Int64, true).with_metadata(id_meta("1"))),
                    Arc::new(absent),
                ]
                .into(),
            );
            assert!(matches!(
                check_conversion(&physical, &target, "s", &options)?,
                ConversionCheck::Accept
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn wide_field_id_struct_preserves_values_and_parent_nulls_across_batches(
    ) -> Result<(), DataFusionError> {
        use arrow::buffer::NullBuffer;

        let rows = 16_401;
        let fields = (1..=64)
            .map(|id| {
                Arc::new(
                    Field::new(format!("file_{id}"), DataType::Int32, true)
                        .with_metadata(id_meta(&id.to_string())),
                )
            })
            .collect::<Vec<_>>();
        let columns = (1..=64)
            .map(|id| {
                Arc::new(Int32Array::from(
                    (0..rows)
                        .map(|row| (row % 11 != 0).then_some(id * 100_000 + row as i32))
                        .collect::<Vec<_>>(),
                )) as ArrayRef
            })
            .collect::<Vec<_>>();
        let nulls = Some(NullBuffer::from(
            (0..rows).map(|row| row % 7 != 0).collect::<Vec<_>>(),
        ));
        let input = StructArray::new(fields.into(), columns.clone(), nulls.clone());
        let requested = (1..=64)
            .rev()
            .map(|id| {
                Arc::new(
                    Field::new(format!("requested_{id}"), DataType::Int32, true)
                        .with_metadata(id_meta(&id.to_string())),
                )
            })
            .collect::<Vec<_>>();
        let expected =
            StructArray::new(requested.into(), columns.into_iter().rev().collect(), nulls);
        let wrap = |array: StructArray| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "s",
                    array.data_type().clone(),
                    true,
                )])),
                vec![Arc::new(array)],
            )
        };
        let input = wrap(input)?;
        let expected = wrap(expected)?;
        let mut options = default_options();
        options.use_field_id = true;
        let mut stream = scan_parquet(&input, expected.schema(), options)?;
        let mut offset = 0;
        let mut batches = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            assert_eq!(batch, expected.slice(offset, batch.num_rows()));
            offset += batch.num_rows();
            batches += 1;
        }
        assert_eq!(offset, rows);
        assert!(batches > 1);
        Ok(())
    }

    /// Losing selections preserve both open-time shape errors and deferred leaf rejections.
    #[test]
    fn losing_field_claims_preserve_open_and_deferred_errors() -> Result<(), DataFusionError> {
        let mut options = default_options();
        options.use_field_id = true;
        for reverse in [false, true] {
            for wrap in 0..4 {
                for losing_type in [
                    DataType::Int32,
                    struct_type(vec![("v", DataType::Int64)]),
                    list_type(struct_type(vec![("v", DataType::Int64)])),
                    map_type(struct_type(vec![("v", DataType::Int64)])),
                ] {
                    let physical = DataType::Struct(
                        vec![Arc::new(
                            Field::new("A", DataType::Int64, true).with_metadata(id_meta("1")),
                        )]
                        .into(),
                    );
                    let mut requested = vec![
                        Arc::new(
                            Field::new("x", DataType::Int64, true).with_metadata(id_meta("1")),
                        ),
                        Arc::new(Field::new("a", losing_type.clone(), true)),
                    ];
                    if reverse {
                        requested.reverse();
                    }
                    let target = DataType::Struct(requested.into());
                    let (physical, target) = match wrap {
                        0 => (physical, target),
                        1 => (list_type(physical), list_type(target)),
                        2 => (map_type(physical), map_type(target)),
                        _ => (
                            DataType::Dictionary(Box::new(DataType::Int32), Box::new(physical)),
                            target,
                        ),
                    };
                    let result = check_conversion(&physical, &target, "s", &options);
                    if matches!(losing_type, DataType::Int32) {
                        assert!(matches!(
                            result?,
                            ConversionCheck::RejectOnNonEmpty {
                                column,
                                physical_type: DataType::Int64,
                                target_type: DataType::Int32,
                            } if column.ends_with(", A")
                        ));
                    } else {
                        let error = result
                            .err()
                            .expect("losing container must still be clipped");
                        let message = error.to_string();
                        assert!(message.contains("INT64"), "{message}");
                        assert!(message.contains("A"), "{message}");
                        let required = Arc::new(Schema::new(vec![Field::new("s", target, true)]));
                        let physical = Arc::new(Schema::new(vec![Field::new("s", physical, true)]));
                        assert!(
                            super::check_file_conversions(required, physical, options.clone())
                                .is_err()
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Positive: `INT32 -> bigint` inside a struct still converts when type promotion is
    /// allowed (Spark 4.x behaviour).
    #[tokio::test]
    async fn nested_int_widening_succeeds_with_type_promotion() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Int32, true),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
        )?;
        let required_schema = struct_schema(vec![Field::new("x", DataType::Int64, true)]);
        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.allow_type_promotion = true;
        let mut stream = scan_parquet(&batch, required_schema, options)?;
        let result = stream.next().await.unwrap()?;
        let x = result
            .column(0)
            .as_struct()
            .column(0)
            .as_primitive::<Int64Type>();
        assert_eq!(x.values().to_vec(), vec![1i64, 2, 3]);
        Ok(())
    }

    /// Positive: TIMESTAMP_MILLIS inside a list still converts to microseconds.
    #[tokio::test]
    async fn nested_timestamp_millis_read_as_micros_succeeds() -> Result<(), DataFusionError> {
        let list = ListArray::new(
            Arc::new(Field::new(
                "element",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            )),
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(TimestampMillisecondArray::from(vec![
                1_000i64, 2_000, 3_000,
            ])),
            None,
        );
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            list.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(file_schema, vec![Arc::new(list)])?;
        let required_schema = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::List(Arc::new(Field::new(
                "element",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ))),
            true,
        )]));
        let result = roundtrip(&batch, required_schema).await?;
        let values = result
            .column(0)
            .as_list::<i32>()
            .values()
            .as_primitive::<TimestampMicrosecondType>();
        assert_eq!(
            values.values().to_vec(),
            vec![1_000_000i64, 2_000_000, 3_000_000]
        );
        Ok(())
    }

    /// Positive: a requested nested field missing from the file still reads as null while
    /// the present field is passed through.
    #[tokio::test]
    async fn nested_missing_field_reads_as_null() -> Result<(), DataFusionError> {
        let batch = struct_batch(
            Field::new("x", DataType::Int32, true),
            Arc::new(Int32Array::from(vec![1, 2])),
        )?;
        let required_schema = struct_schema(vec![
            Field::new("x", DataType::Int32, true),
            Field::new("y", DataType::Int64, true),
        ]);
        let result = roundtrip(&batch, required_schema).await?;
        let s = result.column(0).as_struct();
        assert_eq!(
            s.column(0)
                .as_primitive::<arrow::datatypes::Int32Type>()
                .values()
                .to_vec(),
            vec![1, 2]
        );
        assert_eq!(s.column(1).null_count(), 2);
        Ok(())
    }

    #[test]
    fn issue_5783_referenced_root_duplicate() {
        for nullable in [false, true] {
            let physical = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
            ]));
            let logical = Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, nullable),
                Field::new("b", DataType::Int64, false),
            ]));
            let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
            options.case_sensitive = true;
            let adapter = SparkPhysicalExprAdapterFactory::new(options, None)
                .create(logical, physical)
                .unwrap();
            let selected = adapter.rewrite(Arc::new(Column::new("a", 0)));
            let error = selected
                .expect_err("selected duplicate root must fail")
                .to_string();
            assert!(error.contains("duplicate"), "{error}");
            assert!(!error.contains("case-insensitive"), "{error}");
            let predicate = datafusion::physical_expr::expressions::BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                datafusion::logical_expr::Operator::Gt,
                Arc::new(datafusion::physical_expr::expressions::Literal::new(
                    datafusion::common::ScalarValue::Int64(Some(0)),
                )),
            );
            assert!(adapter
                .rewrite(Arc::new(predicate))
                .unwrap_err()
                .to_string()
                .contains("duplicate"));
            let safe = adapter.rewrite(Arc::new(Column::new("b", 1))).unwrap();
            assert_eq!(safe.downcast_ref::<Column>().unwrap().index(), 2);
        }
    }

    #[test]
    fn issue_5783_nested_name_duplicate() {
        let fields = vec![
            Arc::new(Field::new("dup", DataType::Int64, true)),
            Arc::new(Field::new("dup", DataType::Int64, true)),
            Arc::new(Field::new("Dup", DataType::Int64, true)),
        ];
        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.case_sensitive = true;
        let error = super::match_struct_fields(&fields, &fields[..1], &options)
            .expect_err("selected duplicate child must fail")
            .to_string();
        assert!(error.contains("duplicate"), "{error}");
        assert!(!error.contains("case-insensitive"), "{error}");
        // A case-sensitive read compares exact names, so `Dup` resolves to itself alone.
        assert_eq!(
            super::match_struct_fields(&fields, &fields[2..], &options)
                .unwrap()
                .into_owned(),
            vec![Some(2)]
        );
    }

    #[test]
    fn issue_5783_fallback_deferred_rejection_checks_decoded_subtree() {
        // An int read as a map of primitives is deferred, like `other`, and DataFusion's
        // default adapter can't cast it, which forces the fallback.
        let logical = struct_schema(vec![
            Field::new("other", DataType::Int32, true),
            Field::new("force_fallback", map_type(DataType::Int32), true),
        ]);
        for duplicate in [false, true] {
            let mut fields = vec![
                Field::new("other", DataType::Int64, true),
                Field::new("force_fallback", DataType::Int32, true),
                Field::new("dup", DataType::Int64, true),
            ];
            if duplicate {
                fields.push(Field::new("dup", DataType::Int64, true));
            }
            let physical = struct_schema(fields);
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("s", 0));
            let default = super::DefaultPhysicalExprAdapterFactory
                .create(Arc::clone(&logical), Arc::clone(&physical))
                .unwrap();
            assert!(
                default.rewrite(Arc::clone(&column)).is_err(),
                "fixture must reach the default-adapter fallback"
            );
            let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
            options.case_sensitive = true;
            let adapter = SparkPhysicalExprAdapterFactory::new(options, None)
                .create(Arc::clone(&logical), Arc::clone(&physical))
                .unwrap();
            let result = adapter.rewrite(column);
            if duplicate {
                let error = result
                    .expect_err("decoded duplicates must fail")
                    .to_string();
                assert!(
                    error.contains("duplicate Parquet field name 'dup'"),
                    "{error}"
                );
            } else {
                let expr = result.unwrap();
                assert!(expr.downcast_ref::<super::RejectOnNonEmpty>().is_some());
                let empty = RecordBatch::new_empty(physical);
                assert_eq!(
                    expr.evaluate(&empty).unwrap().into_array(0).unwrap().len(),
                    0
                );
            }
        }
    }

    #[tokio::test]
    async fn issue_5783_non_pruning_scan_rejects_before_output() {
        for mode in ["deferred", "missing", "dictionary"] {
            let values: ArrayRef = Arc::new(Int64Array::from(vec![900, 901, 902]));
            let other = if mode == "dictionary" {
                arrow::compute::cast(
                    &values,
                    &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64)),
                )
                .unwrap()
            } else {
                Arc::clone(&values)
            };
            let fields = Fields::from(vec![
                Field::new("dup", DataType::Int64, true),
                Field::new("dup", DataType::Int64, true),
                Field::new("other", other.data_type().clone(), true),
            ]);
            let array = StructArray::new(
                fields.clone(),
                vec![Arc::clone(&values), values, other],
                None,
            );
            let batch = RecordBatch::try_new(
                struct_schema(fields.iter().map(|f| f.as_ref().clone()).collect()),
                vec![Arc::new(array)],
            )
            .unwrap();
            let mut requested = vec![Field::new(
                "other",
                if mode == "deferred" {
                    DataType::Int32
                } else {
                    DataType::Int64
                },
                true,
            )];
            if mode == "missing" {
                requested.push(Field::new("missing", DataType::Int64, true));
            }
            let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
            options.case_sensitive = true;
            let mut stream = scan_parquet(&batch, struct_schema(requested), options).unwrap();
            let error = stream
                .next()
                .await
                .unwrap()
                .expect_err("must fail before first batch");
            assert!(
                error
                    .to_string()
                    .contains("duplicate Parquet field name 'dup'"),
                "{mode}: {error}"
            );
        }
    }

    #[tokio::test]
    async fn issue_5783_physical_duplicates_survive_arrow_and_fail_before_output() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        for shape in 0..5 {
            let mut children = vec![
                Field::new("dup", DataType::Int64, true),
                Field::new("dup", DataType::Int64, true),
            ];
            if shape == 1 {
                children.push(Field::new("dup", DataType::Int64, true));
            }
            if shape == 2 {
                children.push(Field::new("other", DataType::Int64, true));
            }
            let fields = Fields::from(children);
            let values: ArrayRef = Arc::new(Int64Array::from(vec![0, 1, 2]));
            let mut array: ArrayRef = Arc::new(StructArray::new(
                fields.clone(),
                (0..fields.len()).map(|_| Arc::clone(&values)).collect(),
                None,
            ));
            let mut requested =
                DataType::Struct(Fields::from(vec![Field::new("dup", DataType::Int64, true)]));
            if shape == 3 {
                array = Arc::new(ListArray::new(
                    Arc::new(Field::new("element", array.data_type().clone(), true)),
                    OffsetBuffer::new(vec![0, 1, 2, 3].into()),
                    array,
                    None,
                ));
                requested = DataType::List(Arc::new(Field::new("element", requested, true)));
            }
            if shape == 4 {
                let entries = StructArray::new(
                    Fields::from(vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", array.data_type().clone(), true),
                    ]),
                    vec![
                        Arc::new(arrow::array::StringArray::from(vec!["k", "k", "k"])),
                        array,
                    ],
                    None,
                );
                array = Arc::new(arrow::array::MapArray::new(
                    Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                    OffsetBuffer::new(vec![0, 1, 2, 3].into()),
                    entries,
                    None,
                    false,
                ));
                requested = DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(Fields::from(vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", requested, true),
                        ])),
                        false,
                    )),
                    false,
                );
            }
            let physical = Arc::new(Schema::new(vec![Field::new(
                "s",
                array.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(physical, vec![array]).unwrap();
            let required = Arc::new(Schema::new(vec![Field::new("s", requested, true)]));
            let mut bytes = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
            assert_eq!(
                reader.schema().field(0).data_type(),
                batch.schema().field(0).data_type()
            );
            assert_ne!(
                reader.schema().field(0).data_type(),
                required.field(0).data_type()
            );
            let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
            options.case_sensitive = true;
            let mut stream = scan_parquet(&batch, required, options).unwrap();
            let error = stream
                .next()
                .await
                .unwrap()
                .expect_err("duplicate must fail before first batch");
            assert!(
                error
                    .to_string()
                    .contains("duplicate Parquet field name 'dup'"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn parquet_duplicate_fields_case_insensitive() {
        // Parquet file has columns "A", "B", "b" - reading "b" in case-insensitive mode
        // should fail with duplicate field error matching Spark's _LEGACY_ERROR_TEMP_2093
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("A", DataType::Int32, false),
            Field::new("B", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));

        let col_a = Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>;
        let col_b1 = Arc::new(Int32Array::from(vec![4, 5, 6])) as Arc<dyn arrow::array::Array>;
        let col_b2 = Arc::new(Int32Array::from(vec![7, 8, 9])) as Arc<dyn arrow::array::Array>;
        let batch =
            RecordBatch::try_new(Arc::clone(&file_schema), vec![col_a, col_b1, col_b2]).unwrap();

        let filename = get_temp_filename();
        let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
        let file = File::create(&filename).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&batch.schema()), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // Read with case-insensitive mode, requesting column "b" which matches both "B" and "b"
        let required_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int32, false)]));

        let mut spark_parquet_options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        spark_parquet_options.case_sensitive = false;

        let expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(
            SparkPhysicalExprAdapterFactory::new(spark_parquet_options, None),
        );

        let object_store_url = ObjectStoreUrl::local_filesystem();
        let parquet_source = ParquetSource::new(required_schema);
        let files = FileGroup::new(vec![
            PartitionedFile::from_path(filename.to_string()).unwrap()
        ]);
        let file_scan_config =
            FileScanConfigBuilder::new(object_store_url, Arc::new(parquet_source))
                .with_file_groups(vec![files])
                .with_expr_adapter(Some(expr_adapter_factory))
                .build();

        let parquet_exec = DataSourceExec::new(Arc::new(file_scan_config));
        let mut stream = parquet_exec
            .execute(0, Arc::new(TaskContext::default()))
            .unwrap();
        let result = stream.next().await.unwrap();

        // Should fail with duplicate field error
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Found duplicate field"),
            "Expected duplicate field error, got: {err_msg}"
        );
    }

    /// Errors while matching nested default fields must abort rewriting instead of inserting the
    /// original, unconverted struct literal for a missing column.
    #[test]
    fn missing_struct_default_propagates_nested_conversion_error() -> Result<(), DataFusionError> {
        let logical = Arc::new(Schema::new(vec![Field::new(
            "missing",
            DataType::Struct(vec![Field::new("résumé", DataType::Int32, true)].into()),
            true,
        )]));
        let physical = Arc::new(Schema::new(vec![Field::new(
            "present",
            DataType::Int32,
            true,
        )]));
        let default = ScalarValue::Struct(Arc::new(StructArray::try_new(
            vec![
                Field::new("RÉSUMÉ", DataType::Int32, true),
                Field::new("résumé", DataType::Int32, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from(vec![10])) as ArrayRef,
                Arc::new(Int32Array::from(vec![20])) as ArrayRef,
            ],
            None,
        )?));
        let defaults = HashMap::from([(Column::new("missing", 0), default)]);
        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.case_sensitive = false;
        let adapter = SparkPhysicalExprAdapterFactory::new(options, Some(defaults))
            .create(logical, physical)?;

        let error = adapter
            .rewrite(Arc::new(Column::new("missing", 0)))
            .expect_err("ambiguous nested defaults must not become literals");
        let message = error.to_string();
        assert!(
            message.contains("Found duplicate field")
                && message.contains("RÉSUMÉ")
                && message.contains("résumé"),
            "expected nested duplicate-field error, got: {message}"
        );
        Ok(())
    }

    /// Resolve `logical` against `physical` with the adapter's fold and remap the physical
    /// root, as `create` does.
    fn remap(
        logical: &SchemaRef,
        physical: &SchemaRef,
        case_sensitive: bool,
        use_field_id: bool,
    ) -> (SchemaRef, HashMap<String, String>) {
        let logical_folded = fold_schema_names(logical, case_sensitive).unwrap();
        let physical_folded = fold_schema_names(physical, case_sensitive).unwrap();
        let resolver = FieldResolver::new(
            logical.fields(),
            &logical_folded,
            physical.fields(),
            &physical_folded,
            case_sensitive,
            use_field_id,
        );
        super::remap_physical_schema(&resolver).unwrap()
    }

    /// Crate-level check of the case-insensitive remap. Under `cargo test` there is no attached
    /// JVM, but ASCII names use the inline fast path; ASCII casing still distinguishes match from
    /// no-match, so this documents that `remap_physical_schema` renames the physical field to the
    /// logical name and records the reverse mapping.
    #[test]
    fn remap_physical_schema_case_insensitive_renames_to_logical() {
        let logical = Arc::new(Schema::new(vec![Field::new("Name", DataType::Int32, true)]));
        let physical = Arc::new(Schema::new(vec![Field::new("NAME", DataType::Int32, true)]));
        let (remapped, name_map) = remap(&logical, &physical, false, false);
        assert_eq!(remapped.field(0).name(), "Name");
        assert_eq!(name_map.get("Name").map(String::as_str), Some("NAME"));
    }

    /// Field-id remap: an ID-bearing logical field whose id is absent from the file must not
    /// name-match a physical field that folds to the same name. The physical field is fake-renamed
    /// (Spark's `generateFakeColumnName`), using the folded name for the collision check.
    #[test]
    fn remap_field_id_missing_fake_renames_colliding_physical() {
        // Logical `foo` carries field id 99; the file has no ids but a physical `FOO` whose folded
        // name collides with `foo`.
        let logical = Arc::new(Schema::new(vec![
            Field::new("foo", DataType::Int32, true).with_metadata(id_meta("99"))
        ]));
        let physical = Arc::new(Schema::new(vec![Field::new("FOO", DataType::Int32, true)]));
        let (remapped, _name_map) = remap(&logical, &physical, false, true);
        assert!(
            remapped
                .field(0)
                .name()
                .starts_with("__comet_unmatched_field_id"),
            "expected fake rename, got {}",
            remapped.field(0).name()
        );
    }

    /// Case-sensitive companion to `remap_field_id_missing_fake_renames_colliding_physical`: an
    /// ID-bearing logical field whose id is absent from the file must NOT fake-rename a physical
    /// field that merely shares its name in case-sensitive mode. Logical `[A(id=5), a(no id)]` read
    /// against a file `[a(id=9)]`: `A`'s id is missing, but the collision check folds to identity
    /// under case-sensitivity, so physical `a` is left alone for the non-id logical `a` to resolve.
    /// Fails with `left: "__comet_unmatched_field_id_1"` if the check reverts to
    /// `eq_ignore_ascii_case`.
    #[test]
    fn remap_field_id_missing_does_not_fake_rename_case_sensitive() {
        let logical = Arc::new(Schema::new(vec![
            Field::new("A", DataType::Int32, true).with_metadata(id_meta("5")),
            Field::new("a", DataType::Int32, true),
        ]));
        let physical = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true).with_metadata(id_meta("9"))
        ]));
        let (remapped, _name_map) = remap(&logical, &physical, true, true);
        assert_eq!(remapped.field(0).name(), "a");
    }

    fn field_names(schema: &SchemaRef) -> Vec<&str> {
        schema.fields().iter().map(|f| f.name().as_str()).collect()
    }

    /// A file column that several requested fields claim takes the strongest claim: an id match
    /// over a shadow, and a shadow over a name match. `A` is selected by id 1 and also by the
    /// name of `a`, so it takes the name `x`. `B` has the name of `b`, whose id 2 the file lacks,
    /// and of `B`, which carries no id, so it hides behind a placeholder. `c` is selected by name
    /// only, and nothing selects `d`.
    #[test]
    fn root_resolution_takes_the_strongest_claim() {
        let logical = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int32, true).with_metadata(id_meta("1")),
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true).with_metadata(id_meta("2")),
            Field::new("B", DataType::Int32, true),
            Field::new("C", DataType::Int32, true),
        ]));
        let physical = Arc::new(Schema::new(vec![
            Field::new("A", DataType::Int32, true).with_metadata(id_meta("1")),
            Field::new("B", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
            Field::new("d", DataType::Int32, true),
        ]));
        let (remapped, _name_map) = remap(&logical, &physical, false, true);
        assert_eq!(
            field_names(&remapped),
            ["x", "__comet_unmatched_field_id_1", "C", "d"]
        );
    }

    /// Field-id precedence in the case-insensitive duplicate check: an explicit `ω` (id 2)
    /// reading a file that holds both `ω` (id 2) and `Ω` (id 1) must resolve by id (Spark's
    /// `matchIdField` selects the id before ever comparing names) rather than raising a
    /// duplicate-field error for the two names that fold together. Exercises the adapter's
    /// `rewrite` so the duplicate check runs. Fails with a `DuplicateFieldCaseInsensitive` error
    /// if id-resolved fields are not exempted from that check.
    #[test]
    fn duplicate_check_skipped_for_id_resolved_field() {
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_expr::PhysicalExpr;
        let logical = Arc::new(Schema::new(vec![
            Field::new("ω", DataType::Int32, true).with_metadata(id_meta("2"))
        ]));
        // The file holds both `Ω` (id 1) and `ω` (id 2); their names fold together.
        let physical = Arc::new(Schema::new(vec![
            Field::new("Ω", DataType::Int32, true).with_metadata(id_meta("1")),
            Field::new("ω", DataType::Int32, true).with_metadata(id_meta("2")),
        ]));

        let mut opts = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        opts.case_sensitive = false;
        opts.use_field_id = true;
        let adapter = SparkPhysicalExprAdapterFactory::new(opts, None)
            .create(Arc::clone(&logical), Arc::clone(&physical))
            .unwrap();

        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ω", 0));
        let rewritten = adapter.rewrite(expr);
        assert!(
            rewritten.is_ok(),
            "id-resolved read must not raise a duplicate-field error: {:?}",
            rewritten.err()
        );
    }

    #[test]
    fn marked_variant_column_is_wrapped_after_unicode_name_remap() {
        let storage = DataType::Struct(Fields::from(vec![
            Field::new("value", DataType::Binary, false),
            Field::new("metadata", DataType::Binary, false),
        ]));
        let logical = Arc::new(Schema::new(vec![Field::new(
            "münchen",
            storage.clone(),
            true,
        )
        .with_extension_type(VariantType)]));
        let physical = Arc::new(Schema::new(vec![
            Field::new("MÜNCHEN", storage, true).with_extension_type(VariantType)
        ]));
        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.case_sensitive = false;
        let adapter = SparkPhysicalExprAdapterFactory::new(options, None)
            .create(Arc::clone(&logical), Arc::clone(&physical))
            .unwrap();

        let expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("münchen", 0));
        let rewritten = adapter.rewrite(expr).unwrap();
        let cast = rewritten
            .downcast_ref::<CometCastColumnExpr>()
            .expect("marked Variant must retain its normalization wrapper");
        assert_eq!(
            cast.children()[0]
                .downcast_ref::<Column>()
                .expect("normalization input must remain a column")
                .name(),
            "MÜNCHEN"
        );
        assert!(rewritten
            .return_field(&physical)
            .unwrap()
            .has_valid_extension_type::<VariantType>());
    }

    #[test]
    fn variant_with_duplicate_physical_children_is_rejected() {
        let physical_type = DataType::Struct(Fields::from(vec![
            Field::new("value", DataType::Binary, false),
            Field::new("value", DataType::Binary, false),
            Field::new("metadata", DataType::Binary, false),
        ]));
        let canonical_type = DataType::Struct(Fields::from(vec![
            Field::new("value", DataType::Binary, false),
            Field::new("metadata", DataType::Binary, false),
        ]));
        for logical_type in [physical_type.clone(), canonical_type] {
            let identical = logical_type == physical_type;
            let logical = Arc::new(Schema::new(vec![
                Field::new("v", logical_type, true).with_extension_type(VariantType)
            ]));
            let physical = Arc::new(Schema::new(vec![Field::new(
                "v",
                physical_type.clone(),
                true,
            )
            .with_extension_type(VariantType)]));
            let default = super::DefaultPhysicalExprAdapterFactory
                .create(Arc::clone(&logical), Arc::clone(&physical))
                .unwrap()
                .rewrite(Arc::new(Column::new("v", 0)))
                .unwrap();
            if identical {
                assert!(default.downcast_ref::<Column>().is_some());
            } else {
                assert!(default
                    .downcast_ref::<datafusion::physical_expr::expressions::CastExpr>()
                    .is_some());
            }
            let adapter = SparkPhysicalExprAdapterFactory::new(
                SparkParquetOptions::new(EvalMode::Legacy, "UTC"),
                None,
            )
            .create(logical, physical)
            .unwrap();
            let error = adapter
                .rewrite(Arc::new(Column::new("v", 0)))
                .expect_err("variant decoding must reject duplicate physical children")
                .to_string();
            assert!(
                error.contains("duplicate Parquet field name 'value'"),
                "{error}"
            );
        }
    }

    #[test]
    fn variant_field_id_wins_over_a_shadowing_name() {
        let storage = DataType::Struct(Fields::from(vec![
            Field::new("value", DataType::Binary, false),
            Field::new("metadata", DataType::Binary, false),
        ]));
        for case_sensitive in [true, false] {
            let logical = Arc::new(Schema::new(vec![Field::new("v", storage.clone(), true)
                .with_metadata(id_meta("1"))
                .with_extension_type(VariantType)]));
            let physical = Arc::new(Schema::new(vec![
                Field::new(
                    if case_sensitive { "v" } else { "V" },
                    DataType::Binary,
                    true,
                )
                .with_metadata(id_meta("2")),
                Field::new("other", storage.clone(), true).with_metadata(id_meta("1")),
                Field::new("__comet_unmatched_field_id_1", DataType::Binary, true),
            ]));
            let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
            options.case_sensitive = case_sensitive;
            options.use_field_id = true;
            let adapter = SparkPhysicalExprAdapterFactory::new(options, None)
                .create(logical, Arc::clone(&physical))
                .unwrap();
            let rewritten = adapter.rewrite(Arc::new(Column::new("v", 0))).unwrap();
            let cast = rewritten.downcast_ref::<CometCastColumnExpr>().unwrap();
            let column = cast.children()[0].downcast_ref::<Column>().unwrap();
            assert_eq!(column.name(), "other");
            assert_eq!(column.index(), 1);
        }
    }

    /// #4859 investigation: for a pure structural narrowing of a nested column (dropping
    /// unrequested struct fields, no leaf-type promotion, no tz relabeling, no field-id
    /// matching, case-sensitive), does Comet's `CometCastColumnExpr` (via
    /// `spark_parquet_convert`) produce the same result as DataFusion's own
    /// `datafusion_common::nested_struct::cast_column`, which is what a plain, un-swapped
    /// `CastExpr` would run at execution time (see `ColumnarValue::cast_to` ->
    /// `cast_array_by_name` in datafusion/expr-common/src/columnar_value.rs)? If so, that
    /// class of cast could be left as DataFusion's own `CastExpr` (like the identity-cast
    /// unwrap in #4730) so DataFusion's #24090 leaf-pruning can see it.
    #[test]
    fn nested_struct_narrowing_cast_matches_datafusion_generic_cast() -> Result<(), DataFusionError>
    {
        use crate::parquet::parquet_support::spark_parquet_convert;
        use arrow::array::{ListArray, StructArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::compute::CastOptions;
        use arrow::datatypes::Fields;
        use datafusion::physical_plan::ColumnarValue;

        // events: array<struct<id: Int64, payload: Utf8>> -> array<struct<id: Int64>>,
        // mirroring the physical vs. logical (Spark-pruned) schema in the #4859 repro.
        let id_array: Arc<dyn arrow::array::Array> =
            Arc::new(Int64Array::from(vec![1i64, 2, 3, 4]));
        let payload_array: Arc<dyn arrow::array::Array> =
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"]));
        let from_struct_fields: Fields = vec![
            Field::new("id", DataType::Int64, true),
            Field::new("payload", DataType::Utf8, true),
        ]
        .into();
        let struct_array = StructArray::new(
            from_struct_fields.clone(),
            vec![id_array, payload_array],
            None,
        );
        let from_item_field = Arc::new(Field::new(
            "element",
            DataType::Struct(from_struct_fields),
            true,
        ));
        let offsets = OffsetBuffer::new(vec![0, 2, 4].into());
        let list_array: Arc<dyn arrow::array::Array> = Arc::new(ListArray::new(
            Arc::clone(&from_item_field),
            offsets,
            Arc::new(struct_array),
            None,
        ));

        let to_struct_fields: Fields = vec![Field::new("id", DataType::Int64, true)].into();
        let to_item_field = Arc::new(Field::new(
            "element",
            DataType::Struct(to_struct_fields),
            true,
        ));
        let target_type = DataType::List(Arc::clone(&to_item_field));

        let spark_parquet_options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        let comet_result = spark_parquet_convert(
            ColumnarValue::Array(Arc::clone(&list_array)),
            &target_type,
            &spark_parquet_options,
        )?;
        let comet_array = match comet_result {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };

        let df_array = datafusion::common::nested_struct::cast_column(
            &list_array,
            &target_type,
            &CastOptions::default(),
        )?;

        assert_eq!(
            format!("{comet_array:?}"),
            format!("{df_array:?}"),
            "Comet's CometCastColumnExpr / spark_parquet_convert and DataFusion's own \
             nested_struct::cast_column disagree for pure struct-narrowing"
        );
        Ok(())
    }

    /// #4859 follow-up: `List(Int32)` with an unchanged leaf type but differing item-field
    /// metadata (Parquet's inferred "element" name, non-nullable vs. Spark's generic "item"
    /// name, nullable) does NOT trigger `requires_nested_struct_cast` (the item type itself,
    /// Int32, is not Struct/List), so `ColumnarValue::cast_to` (what a plain `CastExpr` runs
    /// at execution time) takes the *other* branch: Arrow's plain `cast_with_options`, not
    /// `nested_struct::cast_column`. This is the exact shape from the "read simple ARRAY
    /// fields" CometNativeReaderSuite failure. Compares against `ColumnarValue::cast_to`
    /// directly (the real call site), not `nested_struct::cast_column`, since that is what
    /// actually executes here.
    #[test]
    fn list_of_unchanged_leaf_with_differing_item_metadata_matches_columnar_value_cast_to(
    ) -> Result<(), DataFusionError> {
        use crate::parquet::parquet_support::spark_parquet_convert;
        use arrow::array::{Int32Array, ListArray};
        use arrow::buffer::OffsetBuffer;
        use datafusion::physical_plan::ColumnarValue;

        let values: Arc<dyn arrow::array::Array> = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
        let physical_item_field = Arc::new(Field::new("element", DataType::Int32, false));
        let offsets = OffsetBuffer::new(vec![0, 2, 4].into());
        let list_array: Arc<dyn arrow::array::Array> = Arc::new(ListArray::new(
            Arc::clone(&physical_item_field),
            offsets,
            values,
            None,
        ));

        let target_item_field = Arc::new(Field::new("item", DataType::Int32, true));
        let target_type = DataType::List(Arc::clone(&target_item_field));

        let spark_parquet_options = default_options();
        let comet_result = spark_parquet_convert(
            ColumnarValue::Array(Arc::clone(&list_array)),
            &target_type,
            &spark_parquet_options,
        )?;
        let comet_array = match comet_result {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };

        let df_result =
            ColumnarValue::Array(Arc::clone(&list_array)).cast_to(&target_type, None)?;
        let df_array = match df_result {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };

        assert_eq!(
            format!("{comet_array:?}"),
            format!("{df_array:?}"),
            "Comet's spark_parquet_convert and DataFusion's ColumnarValue::cast_to disagree \
             for a List whose leaf type is unchanged but whose item field metadata differs"
        );
        Ok(())
    }

    fn struct_type(fields: Vec<(&str, DataType)>) -> DataType {
        DataType::Struct(
            fields
                .into_iter()
                .map(|(name, dt)| Field::new(name, dt, true))
                .collect(),
        )
    }

    pub(crate) fn struct_type_with_field_id(fields: Vec<(&str, DataType, i32)>) -> DataType {
        DataType::Struct(
            fields
                .into_iter()
                .map(|(name, dt, id)| {
                    Field::new(name, dt, true).with_metadata(std::collections::HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        id.to_string(),
                    )]))
                })
                .collect(),
        )
    }

    fn list_type(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("element", item, true)))
    }

    fn default_options() -> SparkParquetOptions {
        SparkParquetOptions::new(EvalMode::Legacy, "UTC")
    }

    /// Dropping a struct field by exact name, including through nested struct-in-struct and
    /// list-of-struct, is the actual #4859 pruning shape and must be allowed.
    #[test]
    fn is_pure_structural_narrowing_allows_struct_and_list_field_drop() {
        let opts = default_options();

        let physical = struct_type(vec![("id", DataType::Int64), ("payload", DataType::Utf8)]);
        let target = struct_type(vec![("id", DataType::Int64)]);
        assert!(is_pure_structural_narrowing(&physical, &target, &opts).unwrap());

        let physical = list_type(struct_type(vec![
            ("id", DataType::Int64),
            (
                "inner",
                struct_type(vec![("a", DataType::Int64), ("blob", DataType::Utf8)]),
            ),
        ]));
        let target = list_type(struct_type(vec![(
            "inner",
            struct_type(vec![("a", DataType::Int64)]),
        )]));
        assert!(is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// A target field with no exact-name match in the source (here, only a case-insensitive
    /// one) must be denied: `nested_struct::cast_column` always matches by exact name and
    /// would null-fill this field instead of resolving it the way Comet's case-insensitive
    /// matching does.
    #[test]
    fn is_pure_structural_narrowing_denies_case_insensitive_only_match() {
        let opts = default_options();
        let physical = struct_type(vec![("ID", DataType::Int64)]);
        let target = struct_type(vec![("id", DataType::Int64)]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    #[test]
    fn structural_narrowing_requires_unambiguous_exact_match() -> Result<(), DataFusionError> {
        use datafusion::physical_expr::expressions::CastExpr;
        use datafusion_comet_common::SparkError;

        // #5707: an exact match must not hide a second case-insensitive match.
        for (upper, lower) in [("ID", "id"), ("CAFÉ", "café")] {
            let physical = struct_type(vec![(upper, DataType::Int64), (lower, DataType::Int64)]);
            let target = struct_type(vec![(lower, DataType::Int64)]);
            for (physical, target) in [
                (physical.clone(), target.clone()),
                (
                    struct_type(vec![("inner", physical.clone())]),
                    struct_type(vec![("inner", target.clone())]),
                ),
                (list_type(physical), list_type(target)),
            ] {
                for case_sensitive in [false, true] {
                    let mut opts = default_options();
                    opts.case_sensitive = case_sensitive;
                    assert_eq!(
                        is_pure_structural_narrowing(&physical, &target, &opts).unwrap(),
                        case_sensitive,
                        "{physical:?} -> {target:?}, case_sensitive={case_sensitive}"
                    );
                    let rewritten = rewrite_events_column(physical.clone(), target.clone(), opts);
                    if case_sensitive {
                        assert!(rewritten?.downcast_ref::<CastExpr>().is_some());
                    } else {
                        // Recursive validation now rejects the ambiguity during rewriting.
                        let error = rewritten.unwrap_err();
                        let DataFusionError::External(source) = &error else {
                            panic!("expected duplicate-field error, got {error}");
                        };
                        assert!(matches!(
                            source.downcast_ref::<SparkError>(),
                            Some(SparkError::DuplicateFieldCaseInsensitive {
                                required_field_name,
                                matched_fields,
                            }) if required_field_name == lower
                                && matched_fields == &format!("[{upper}, {lower}]")
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// A target field with no name match at all must be denied: DataFusion's
    /// `nested_struct::cast_column` null-fills it unconditionally, while Comet's behavior
    /// additionally depends on `return_null_struct_if_all_fields_missing` at the struct level.
    #[test]
    fn is_pure_structural_narrowing_denies_missing_target_field() {
        let opts = default_options();
        let physical = struct_type(vec![("id", DataType::Int64)]);
        let target = struct_type(vec![("id", DataType::Int64), ("payload", DataType::Utf8)]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// When `use_field_id` is set and the target struct carries Parquet field ids, Comet
    /// matches by id first; DataFusion's generic cast has no field-id concept at all, so this
    /// must be denied even though the names also happen to match.
    #[test]
    fn is_pure_structural_narrowing_denies_field_id_matching() {
        let mut opts = default_options();
        opts.use_field_id = true;
        let physical = struct_type_with_field_id(vec![("id", DataType::Int64, 1)]);
        let target = struct_type_with_field_id(vec![("id", DataType::Int64, 1)]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// Map value narrowing has no equivalent in `nested_struct::cast_column` (it has no Map
    /// arm), so it must stay on the `CometCastColumnExpr` path regardless of nesting depth.
    #[test]
    fn is_pure_structural_narrowing_denies_map() {
        let opts = default_options();
        let physical = DataType::Map(
            Arc::new(Field::new(
                "entries",
                struct_type(vec![("k", DataType::Int64), ("v", DataType::Utf8)]),
                false,
            )),
            false,
        );
        let target = physical.clone();
        // Even a no-op Map "narrowing" (target == physical) must not be routed through this
        // predicate; Map is excluded structurally, not by an equality shortcut.
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// A leaf-level type change (timestamp tz relabeling, `nanosAsLong`, decimal promotion,
    /// and so on) never arises from pruning alone and must be denied: Comet's nested cast
    /// handling for those shapes carries Spark-specific semantics `nested_struct::cast_column`
    /// does not replicate.
    #[test]
    fn is_pure_structural_narrowing_denies_leaf_type_change() {
        let opts = default_options();
        let physical = struct_type(vec![("id", DataType::Int32)]);
        let target = struct_type(vec![("id", DataType::Int64)]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// NTZ -> LTZ timestamp relabeling (INT96 reads) is a metadata-only reinterpretation
    /// Comet applies via a raw `reinterpret_cast`; Arrow's generic timestamp cast performs an
    /// actual timezone conversion instead, changing the value. Locked in as its own test
    /// because it is the subtlest denial: both sides are "just" Timestamp, so it is exactly
    /// the shape a future refactor might accidentally fold into the equality catch-all.
    #[test]
    fn is_pure_structural_narrowing_denies_timestamp_ntz_to_ltz_relabel() {
        use arrow::datatypes::TimeUnit;
        let opts = default_options();
        let physical = struct_type(vec![(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
        )]);
        let target = struct_type(vec![(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        )]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// Dictionary-encoded columns get Comet's own dictionary-preserving or
    /// dictionary-flattening handling; Arrow's generic cast does not special-case this, so a
    /// Dictionary value narrowing must be denied like Map, Timestamp relabeling, and any other
    /// leaf-level divergence.
    #[test]
    fn is_pure_structural_narrowing_denies_dictionary() {
        let opts = default_options();
        let physical = struct_type(vec![(
            "d",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
        )]);
        let target = struct_type(vec![(
            "d",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::LargeUtf8)),
        )]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// Build a `SparkPhysicalExprAdapter` over a single "events" column and run the real
    /// `PhysicalExprAdapter::rewrite` pipeline on a plain `Column` reference to it, mirroring
    /// exactly what DataFusion's parquet opener does with the un-adapted projection
    /// (`opener/mod.rs`'s `rewriter.rewrite(p)`). Returns the rewritten expression so callers
    /// can assert on its concrete type.
    fn rewrite_events_column(
        physical_type: DataType,
        target_type: DataType,
        opts: SparkParquetOptions,
    ) -> Result<Arc<dyn PhysicalExpr>, DataFusionError> {
        use datafusion::physical_expr::expressions::Column;

        let physical_schema =
            Arc::new(Schema::new(vec![Field::new("events", physical_type, true)]));
        let logical_schema = Arc::new(Schema::new(vec![Field::new("events", target_type, true)]));

        let factory = SparkPhysicalExprAdapterFactory::new(opts, None);
        let adapter = factory.create(Arc::clone(&logical_schema), Arc::clone(&physical_schema))?;

        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("events", 0));
        adapter.rewrite(col_expr)
    }

    /// End-to-end check of the actual wiring, not just the predicate: routing a pure
    /// structural narrowing through the real `PhysicalExprAdapter::rewrite` pipeline (the
    /// same path DataFusion's opener calls with the plain, un-adapted projection Column) must
    /// leave DataFusion's own `CastExpr` in place rather than swapping in
    /// `CometCastColumnExpr`, or DataFusion's leaf-pruning (#24090) would never see it.
    #[test]
    fn replace_with_spark_cast_preserves_cast_expr_for_pure_narrowing(
    ) -> Result<(), DataFusionError> {
        use crate::parquet::cast_column::CometCastColumnExpr;
        use datafusion::physical_expr::expressions::CastExpr;

        let physical_type = struct_type(vec![("id", DataType::Int64), ("payload", DataType::Utf8)]);
        let target_type = struct_type(vec![("id", DataType::Int64)]);
        let rewritten = rewrite_events_column(physical_type, target_type, default_options())?;

        assert!(
            rewritten.downcast_ref::<CastExpr>().is_some(),
            "expected DataFusion's own CastExpr to survive a pure structural narrowing, got: \
             {rewritten}"
        );
        assert!(
            rewritten.downcast_ref::<CometCastColumnExpr>().is_none(),
            "CometCastColumnExpr should not appear for a pure structural narrowing"
        );
        Ok(())
    }

    /// Companion to the previous test: a narrowing the predicate must deny (here, a
    /// case-insensitive-only field match) has to still get `CometCastColumnExpr`'s correctness
    /// handling through the real pipeline, not just fall through untouched.
    #[test]
    fn replace_with_spark_cast_wraps_cast_expr_when_not_pure_narrowing(
    ) -> Result<(), DataFusionError> {
        use crate::parquet::cast_column::CometCastColumnExpr;

        let physical_type = struct_type(vec![("ID", DataType::Int64)]);
        let target_type = struct_type(vec![("id", DataType::Int64)]);
        let mut opts = default_options();
        opts.case_sensitive = false;
        let rewritten = rewrite_events_column(physical_type, target_type, opts)?;

        assert!(
            rewritten.downcast_ref::<CometCastColumnExpr>().is_some(),
            "expected CometCastColumnExpr for a case-insensitive-only match, got: {rewritten}"
        );
        Ok(())
    }

    /// `use_field_id` being enabled session-wide must not deny a struct whose fields simply
    /// don't carry Parquet field-id metadata (e.g. a plain Parquet file read with Iceberg
    /// field-id matching turned on for the table in general). The field-id bail must key off
    /// whether *this* struct's fields actually carry ids, not the config flag alone.
    #[test]
    fn is_pure_structural_narrowing_allows_use_field_id_enabled_without_field_id_metadata() {
        let mut opts = default_options();
        opts.use_field_id = true;
        let physical = struct_type(vec![("id", DataType::Int64), ("payload", DataType::Utf8)]);
        let target = struct_type(vec![("id", DataType::Int64)]);
        assert!(is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// The field-id bail must apply at every nesting level it is reached, not just the
    /// outermost struct: an inner struct carrying field ids must deny the whole cast even
    /// though the outer struct matches cleanly by name.
    #[test]
    fn is_pure_structural_narrowing_denies_field_id_matching_at_nested_level() {
        let mut opts = default_options();
        opts.use_field_id = true;
        let physical = struct_type(vec![(
            "outer",
            struct_type_with_field_id(vec![("id", DataType::Int64, 1)]),
        )]);
        let target = struct_type(vec![(
            "outer",
            struct_type_with_field_id(vec![("id", DataType::Int64, 1)]),
        )]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// A target struct with zero field-name overlap against the source is denied, distinct
    /// from (and in addition to) the partial-overlap case in
    /// `is_pure_structural_narrowing_denies_missing_target_field`: DataFusion's
    /// `validate_struct_compatibility` hard-errors on zero overlap, while Comet null-fills
    /// every field, governed by `return_null_struct_if_all_fields_missing`.
    #[test]
    fn is_pure_structural_narrowing_denies_zero_field_overlap() {
        let opts = default_options();
        let physical = struct_type(vec![("left", DataType::Int64)]);
        let target = struct_type(vec![("right", DataType::Int64)]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// `case_sensitive = true` with an exact-case match must still be allowed: the predicate's
    /// exact-name requirement does not depend on the `case_sensitive` flag's value, only on
    /// whether the names actually match exactly.
    #[test]
    fn is_pure_structural_narrowing_allows_case_sensitive_true_with_exact_match() {
        let mut opts = default_options();
        opts.case_sensitive = true;
        let physical = struct_type(vec![("id", DataType::Int64), ("payload", DataType::Utf8)]);
        let target = struct_type(vec![("id", DataType::Int64)]);
        assert!(is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// `case_sensitive = true` with a case-differing name is denied, same as the
    /// `case_sensitive = false` case. This is conservative rather than strictly necessary: with
    /// `case_sensitive = true`, Comet's own matching would also fail to match "ID" to "id" and
    /// null-fill it, agreeing with DataFusion. Denying here only costs a missed optimization,
    /// never a wrong result, and keeps the predicate's exact-match rule uniform regardless of
    /// `case_sensitive`.
    #[test]
    fn is_pure_structural_narrowing_denies_case_mismatch_even_when_case_sensitive_true() {
        let mut opts = default_options();
        opts.case_sensitive = true;
        let physical = struct_type(vec![("ID", DataType::Int64)]);
        let target = struct_type(vec![("id", DataType::Int64)]);
        assert!(!is_pure_structural_narrowing(&physical, &target, &opts).unwrap());
    }

    /// Verification probe for apache/datafusion-comet#5741.
    ///
    /// Captures the `physical_file_schema` DataFusion hands to
    /// `PhysicalExprAdapterFactory::create`, so the tests below can assert both that `create`
    /// was reached at all and what the file schema looked like when it was.
    #[derive(Debug)]
    struct ProbeFactory {
        inner: SparkPhysicalExprAdapterFactory,
        seen: Arc<Mutex<Option<SchemaRef>>>,
    }

    impl PhysicalExprAdapterFactory for ProbeFactory {
        fn create(
            &self,
            logical_file_schema: SchemaRef,
            physical_file_schema: SchemaRef,
        ) -> datafusion::common::Result<
            Arc<dyn datafusion_physical_expr_adapter::PhysicalExprAdapter>,
        > {
            *self.seen.lock().unwrap() = Some(Arc::clone(&physical_file_schema));
            self.inner.create(logical_file_schema, physical_file_schema)
        }
    }

    /// Recursively drop every Arrow extension marker from `field`, producing the schema a Spark
    /// user's hand-written DDL yields: the same structure, no variant identity. Mirrors the
    /// `.schema("v struct<value binary, metadata binary>")` in Spark's
    /// `ParquetVariantShreddingSuite`, test
    /// `variant logical type annotation - ignore variant annotation`.
    fn strip_extension_markers(field: &FieldRef) -> FieldRef {
        let data_type = match field.data_type() {
            DataType::Struct(fields) => {
                DataType::Struct(fields.iter().map(strip_extension_markers).collect())
            }
            DataType::List(item) => DataType::List(strip_extension_markers(item)),
            DataType::Map(entries, sorted) => {
                DataType::Map(strip_extension_markers(entries), *sorted)
            }
            other => other.clone(),
        };
        let mut metadata = field.metadata().clone();
        metadata.remove("ARROW:extension:name");
        metadata.remove("ARROW:extension:metadata");
        Arc::new(Field::new(field.name(), data_type, field.is_nullable()).with_metadata(metadata))
    }

    /// Write `batch` to a temp Parquet file, then scan it back through `DataSourceExec` asking for
    /// the same schema with every extension marker stripped. Reports the Parquet schema the writer
    /// actually produced alongside the physical file schema `create` observed (`None` when `create`
    /// never ran).
    ///
    /// Returning the Parquet schema separates the two ways a shape can fail: the *writer* never
    /// emitting the VARIANT annotation, versus the *reader* not surfacing it as an Arrow extension
    /// type. Only the second one is a problem for #5741; the first is a limitation of the test.
    ///
    /// `skip_arrow_metadata` controls whether the file embeds an `ARROW:schema` key-value entry.
    /// Spark's writer embeds none, so the Spark-shaped cases pass `true`: a marker on the way back
    /// can then only have come from the Parquet annotation, and a file carrying the hint would let
    /// every assertion below pass vacuously.
    struct VariantProbe {
        /// The Parquet schema the writer actually produced.
        parquet_schema: String,
        /// The physical file schema `create` observed, or `None` when it never ran.
        observed_physical: Option<SchemaRef>,
        /// Total rows read, or the error the scan raised.
        scan: Result<usize, DataFusionError>,
    }

    struct ProbeOptions {
        /// Whether the file omits the embedded `ARROW:schema` hint, as Spark's writer does.
        skip_arrow_metadata: bool,
        /// `spark.sql.parquet.ignoreVariantAnnotation`.
        ignore_variant_annotation: bool,
        /// Keep the Variant markers on the requested schema, modelling a genuine native Variant
        /// projection (`projects_variant` in `parquet_exec.rs`) instead of a hand-written struct.
        keep_request_markers: bool,
        /// Request this schema instead of one derived from the file schema, for cases where
        /// Spark's requested names differ from the names the file was written with.
        requested_schema: Option<SchemaRef>,
    }

    impl Default for ProbeOptions {
        fn default() -> Self {
            Self {
                skip_arrow_metadata: true,
                ignore_variant_annotation: false,
                keep_request_markers: false,
                requested_schema: None,
            }
        }
    }

    async fn probe_variant_annotation(
        batch: RecordBatch,
        options: ProbeOptions,
    ) -> Result<VariantProbe, DataFusionError> {
        let file_schema = batch.schema();
        let filename = get_temp_filename();
        let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
        let file = File::create(&filename)?;
        let mut writer = ArrowWriter::try_new_with_options(
            file,
            Arc::clone(&file_schema),
            ArrowWriterOptions::new().with_skip_arrow_metadata(options.skip_arrow_metadata),
        )?;
        writer.write(&batch)?;
        writer.close()?;

        probe_variant_annotation_file(&filename, &file_schema, options).await
    }

    /// The reading half of `probe_variant_annotation`: reads back the Parquet schema `filename`
    /// actually holds, derives the requested schema from `file_schema` per `options`, and scans
    /// the file through a `ProbeFactory`. Split out so a test can hand it a file the `ArrowWriter`
    /// alone cannot produce, such as one whose `ARROW:schema` hint disagrees with its annotations.
    async fn probe_variant_annotation_file(
        filename: &str,
        file_schema: &SchemaRef,
        options: ProbeOptions,
    ) -> Result<VariantProbe, DataFusionError> {
        let filename = filename.to_string();
        let file_schema = Arc::clone(file_schema);

        let mut printed = Vec::new();
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&filename)?)?;
        print_schema(&mut printed, reader.parquet_schema().root_schema());
        let printed = String::from_utf8(printed).unwrap();

        let requested = if let Some(requested) = options.requested_schema {
            requested
        } else if options.keep_request_markers {
            Arc::clone(&file_schema)
        } else {
            Arc::new(Schema::new(
                file_schema
                    .fields()
                    .iter()
                    .map(strip_extension_markers)
                    .collect::<Fields>(),
            ))
        };

        let mut spark_parquet_options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        spark_parquet_options.ignore_variant_annotation = options.ignore_variant_annotation;
        let seen = Arc::new(Mutex::new(None));
        let expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory> = Arc::new(ProbeFactory {
            inner: SparkPhysicalExprAdapterFactory::new(spark_parquet_options, None),
            seen: Arc::clone(&seen),
        });

        // Install the reader factory `init_datasource_exec` installs, gated the way it gates it:
        // the footer rewrites that decide which fields the reader marks as Variant live there, so
        // a probe without it would read a hint the real scan never sees.
        let projects_variant = requested
            .fields()
            .iter()
            .any(|field| field.has_valid_extension_type::<VariantType>());
        let runtime = Arc::new(RuntimeEnv::default());
        let store = runtime.object_store(ObjectStoreUrl::local_filesystem())?;
        let reader_factory = Arc::new(
            EagerPageIndexReaderFactory::new(
                store,
                runtime.cache_manager.get_file_metadata_cache(),
                ScanIoSource::Local,
                &ExecutionPlanMetricsSet::new(),
            )
            .with_spark_variant_schema(projects_variant)
            .with_reconcile_variant_markers(!options.ignore_variant_annotation),
        );
        let parquet_source =
            ParquetSource::new(requested).with_parquet_file_reader_factory(reader_factory);
        let files = FileGroup::new(vec![PartitionedFile::from_path(filename)?]);
        let file_scan_config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(parquet_source),
        )
        .with_file_groups(vec![files])
        .with_expr_adapter(Some(expr_adapter_factory))
        .build();
        let parquet_exec = DataSourceExec::new(Arc::new(file_scan_config));
        let scan = async {
            let mut stream = parquet_exec.execute(0, Arc::new(TaskContext::default()))?;
            let mut rows = 0;
            while let Some(batch) = stream.next().await {
                rows += batch?.num_rows();
            }
            Ok(rows)
        }
        .await;

        let observed_physical = seen.lock().unwrap().clone();
        Ok(VariantProbe {
            parquet_schema: printed,
            observed_physical,
            scan,
        })
    }

    /// The two-field Variant storage group Spark writes when shredding is off.
    fn variant_storage_fields() -> Fields {
        Fields::from(vec![
            Field::new("value", DataType::Binary, false),
            Field::new("metadata", DataType::Binary, false),
        ])
    }

    /// A `StructArray` holding one Variant value: the encoded integer `1`, matching the
    /// `Row(Array[Byte](12, 1), Array[Byte](1, 0, 0))` the Spark suite expects.
    fn variant_storage_array() -> StructArray {
        let value = Arc::new(BinaryArray::from(vec![Some(&[12u8, 1u8][..])])) as ArrayRef;
        let meta = Arc::new(BinaryArray::from(vec![Some(&[1u8, 0u8, 0u8][..])])) as ArrayRef;
        StructArray::new(variant_storage_fields(), vec![value, meta], None)
    }

    /// An Arrow field named `name` carrying the Variant storage type and the
    /// `arrow.parquet.variant` extension marker, which parquet-rs's writer turns into the Parquet
    /// VARIANT logical type annotation.
    fn variant_field(name: &str) -> FieldRef {
        Arc::new(
            Field::new(name, DataType::Struct(variant_storage_fields()), true)
                .with_extension_type(VariantType),
        )
    }

    /// Assert that `probe_variant_annotation` saw a live `create` call on a file the writer really
    /// annotated, then hand the observed physical schema to `locate` to check the marker survived
    /// at the shape-specific position.
    fn assert_annotation_survived(
        shape: &str,
        probe: &VariantProbe,
        locate: impl Fn(&SchemaRef) -> Option<FieldRef>,
    ) {
        let printed = &probe.parquet_schema;
        assert!(
            printed.contains("VARIANT"),
            "{shape}: parquet-rs did not write the VARIANT annotation, so this file cannot test \
             the reader at all. Parquet schema:\n{printed}"
        );
        let observed = probe.observed_physical.clone().unwrap_or_else(|| {
            panic!(
                "{shape}: PhysicalExprAdapterFactory::create was never called: the logical and \
                 physical file schemas compared equal, so the variant annotation did not survive \
                 into the physical schema"
            )
        });
        let field = locate(&observed).unwrap_or_else(|| {
            panic!("{shape}: could not locate the variant field in {observed:?}")
        });
        assert!(
            field.has_valid_extension_type::<VariantType>(),
            "{shape}: physical file schema lost the variant annotation: {field:?}"
        );
    }

    /// One row of `map<string, variant>`, the `mv` column of the Spark suite, with the map value
    /// child named `value_name` in the file.
    fn map_of_variant_batch(value_name: &str) -> Result<RecordBatch, DataFusionError> {
        let value_field = variant_field(value_name);
        let entry_fields = Fields::from(vec![
            Arc::new(Field::new("key", DataType::Utf8, false)),
            Arc::clone(&value_field),
        ]);
        let entries = StructArray::new(
            entry_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["v2"])) as ArrayRef,
                Arc::new(variant_storage_array()) as ArrayRef,
            ],
            None,
        );
        let entries_field = Arc::new(Field::new("entries", DataType::Struct(entry_fields), false));
        let map = MapArray::new(
            Arc::clone(&entries_field),
            OffsetBuffer::new(vec![0, 1].into()),
            entries,
            None,
            false,
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "mv",
            DataType::Map(entries_field, false),
            true,
        )]));
        Ok(RecordBatch::try_new(schema, vec![Arc::new(map)])?)
    }

    /// Assert the scan was rejected with Spark's `_LEGACY_ERROR_TEMP_3071` shape, naming `column`
    /// (a dotted path) and the requested type.
    fn assert_variant_annotation_rejected(probe: &VariantProbe, column: &str, spark_type: &str) {
        let err = probe
            .scan
            .as_ref()
            .expect_err("reading a VARIANT-annotated field as a plain struct must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("_LEGACY_ERROR_TEMP_3071")
                && msg.contains("Invalid Spark read type")
                && msg.contains(column)
                && msg.contains(spark_type),
            "unexpected error for {column}: {msg}"
        );
    }

    /// The plain struct a hand-written Spark read schema produces for a Variant column.
    fn plain_variant_storage_sql() -> &'static str {
        "STRUCT<value: BINARY, metadata: BINARY>"
    }

    /// #5741: reading a VARIANT-annotated top-level field as
    /// `struct<value binary, metadata binary>` must raise Spark's `_LEGACY_ERROR_TEMP_3071`
    /// instead of silently returning the storage
    /// struct. This is the `v` column of the Spark suite's `false` arm.
    #[tokio::test]
    async fn variant_annotation_read_as_plain_struct_is_rejected() -> Result<(), DataFusionError> {
        let schema = Arc::new(Schema::new(vec![variant_field("v")]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(variant_storage_array())])?;
        let probe = probe_variant_annotation(batch, ProbeOptions::default()).await?;
        assert_variant_annotation_rejected(&probe, "v", plain_variant_storage_sql());
        Ok(())
    }

    /// The `ns struct<nv variant>` case: the annotation is on a nested field, and the rejection
    /// must name the dotted path rather than just the root column.
    #[tokio::test]
    async fn variant_annotation_inside_struct_is_rejected() -> Result<(), DataFusionError> {
        let outer_fields = Fields::from(vec![variant_field("nv")]);
        let outer = StructArray::new(
            outer_fields.clone(),
            vec![Arc::new(variant_storage_array()) as ArrayRef],
            None,
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ns",
            DataType::Struct(outer_fields),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(outer)])?;
        let probe = probe_variant_annotation(batch, ProbeOptions::default()).await?;
        assert_variant_annotation_rejected(&probe, "ns.nv", plain_variant_storage_sql());
        Ok(())
    }

    /// The `av array<variant>` case.
    #[tokio::test]
    async fn variant_annotation_as_list_element_is_rejected() -> Result<(), DataFusionError> {
        let element = variant_field("element");
        let list = ListArray::new(
            Arc::clone(&element),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::new(variant_storage_array()),
            None,
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "av",
            DataType::List(element),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(list)])?;
        let probe = probe_variant_annotation(batch, ProbeOptions::default()).await?;
        assert_variant_annotation_rejected(&probe, "av.element", plain_variant_storage_sql());
        Ok(())
    }

    /// The `mv map<string, variant>` case.
    #[tokio::test]
    async fn variant_annotation_as_map_value_is_rejected() -> Result<(), DataFusionError> {
        let batch = map_of_variant_batch("value")?;
        let probe = probe_variant_annotation(batch, ProbeOptions::default()).await?;
        // The path walks through the Parquet map's `entries` group, as Spark's own error does.
        assert_variant_annotation_rejected(&probe, "mv.entries.value", plain_variant_storage_sql());
        Ok(())
    }

    /// In field-id read mode a nested logical field resolves to the file field with the matching
    /// ID, not the matching name -- that is what `spark_parquet_convert` does when it builds the
    /// read. Pairing by name here instead would inspect the wrong file field (or none) and let the
    /// annotation through unchecked, so the rejection must follow the ID.
    #[test]
    fn variant_annotation_is_found_through_a_nested_field_id_match() {
        let storage = DataType::Struct(variant_storage_fields());
        let logical = Arc::new(Schema::new(vec![Field::new(
            "ns",
            DataType::Struct(Fields::from(vec![Field::new(
                "renamed_since_write",
                storage.clone(),
                true,
            )
            .with_metadata(id_meta("7"))])),
            true,
        )]));
        // The file holds the Variant under a different name, plus a decoy that would win a
        // name-only match and carries no annotation.
        let physical = Arc::new(Schema::new(vec![Field::new(
            "ns",
            DataType::Struct(Fields::from(vec![
                Field::new("renamed_since_write", DataType::Int32, true)
                    .with_metadata(id_meta("9")),
                Field::new("nv", storage, true)
                    .with_metadata(id_meta("7"))
                    .with_extension_type(VariantType),
            ])),
            true,
        )]));

        let mut options = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        options.use_field_id = true;
        let err = SparkPhysicalExprAdapterFactory::new(options, None)
            .create(logical, physical)
            .expect_err("an ID-resolved Variant field must still be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("_LEGACY_ERROR_TEMP_3071") && msg.contains("ns.renamed_since_write"),
            "unexpected error: {msg}"
        );
    }

    /// Write a one-row Parquet file holding a single top-level group annotated as VARIANT with
    /// `spec_version`, using the low-level writer so the annotation is exactly what Spark's writer
    /// emits. `ArrowWriter` cannot do this: `logical_type_for_struct` hardcodes
    /// `LogicalType::variant(None)`, which is a different annotation from Spark's `VARIANT(1)`.
    fn write_annotated_variant_file(spec_version: Option<i8>) -> String {
        let value = Arc::new(
            ParquetType::primitive_type_builder("value", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let metadata = Arc::new(
            ParquetType::primitive_type_builder("metadata", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .unwrap(),
        );
        let variant = Arc::new(
            ParquetType::group_type_builder("v")
                .with_repetition(Repetition::REQUIRED)
                .with_logical_type(Some(LogicalType::variant(spec_version)))
                .with_fields(vec![value, metadata])
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            ParquetType::group_type_builder("schema")
                .with_fields(vec![variant])
                .build()
                .unwrap(),
        );

        let filename = get_temp_filename();
        let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
        let file = File::create(&filename).unwrap();
        let mut writer = SerializedFileWriter::new(file, schema, Default::default()).unwrap();
        let mut row_group = writer.next_row_group().unwrap();
        for bytes in [vec![12u8, 1u8], vec![1u8, 0u8, 0u8]] {
            let mut column = row_group.next_column().unwrap().unwrap();
            column
                .typed::<ByteArrayType>()
                .write_batch(&[ByteArray::from(bytes)], None, None)
                .unwrap();
            column.close().unwrap();
        }
        row_group.close().unwrap();
        writer.close().unwrap();
        filename
    }

    /// Scan `filename` asking for the plain `struct<value binary, metadata binary>` a hand-written
    /// Spark read schema produces, and report the scan outcome.
    async fn scan_as_plain_variant_storage(filename: String) -> Result<usize, DataFusionError> {
        let requested = Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::Struct(variant_storage_fields()),
            false,
        )]));
        let expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory> =
            Arc::new(SparkPhysicalExprAdapterFactory::new(
                SparkParquetOptions::new(EvalMode::Legacy, "UTC"),
                None,
            ));
        let file_scan_config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(requested)),
        )
        .with_file_groups(vec![FileGroup::new(vec![PartitionedFile::from_path(
            filename,
        )?])])
        .with_expr_adapter(Some(expr_adapter_factory))
        .build();
        let exec = DataSourceExec::new(Arc::new(file_scan_config));
        let mut stream = exec.execute(0, Arc::new(TaskContext::default()))?;
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch?.num_rows();
        }
        Ok(rows)
    }

    /// The annotation Spark itself writes is `VARIANT(1)`, and every other rejection test in this
    /// module goes through `ArrowWriter`, which emits `VARIANT(None)` instead. This one writes the
    /// real Spark shape so the rejection is pinned against the annotation users actually have on
    /// disk, not only against the one the test writer happens to produce.
    #[tokio::test]
    async fn variant_annotation_with_spec_version_1_is_rejected() -> Result<(), DataFusionError> {
        let err = scan_as_plain_variant_storage(write_annotated_variant_file(Some(1)))
            .await
            .expect_err("a VARIANT(1) field read as a plain struct must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("_LEGACY_ERROR_TEMP_3071") && msg.contains("Invalid Spark read type"),
            "unexpected error: {msg}"
        );
        Ok(())
    }

    /// An annotation with no spec version, which is what an Arrow-based writer emits and
    /// parquet-java reads back as 0. Spark rejects this too, but through its
    /// `unrecognizedParquetTypeError` catch-all rather than the variant branch, so the error class
    /// differs: `PARQUET_TYPE_NOT_RECOGNIZED` there against `_LEGACY_ERROR_TEMP_3071` here. The
    /// `arrow.parquet.variant` extension type carries no version, so this check cannot tell the
    /// file apart from `VARIANT(1)`. See `check_variant_annotation` for the full comparison. If a
    /// future arrow-rs exposes the version, this test is the one to revisit.
    #[tokio::test]
    async fn variant_annotation_without_a_spec_version_is_also_rejected(
    ) -> Result<(), DataFusionError> {
        let err = scan_as_plain_variant_storage(write_annotated_variant_file(None))
            .await
            .expect_err("Comet rejects an unversioned VARIANT annotation, as Spark does");
        assert!(
            err.to_string().contains("_LEGACY_ERROR_TEMP_3071"),
            "unexpected error: {err}"
        );
        Ok(())
    }

    /// `spark.sql.parquet.ignoreVariantAnnotation=true` is the explicit opt-in to read the
    /// annotated group as its plain underlying struct. The `true` arm of the Spark suite: the read
    /// must succeed and return the Variant storage bytes unchanged.
    #[tokio::test]
    async fn variant_annotation_is_ignored_when_conf_is_set() -> Result<(), DataFusionError> {
        let top_level = Arc::new(Schema::new(vec![variant_field("v")]));
        let cases = vec![
            (
                "top level",
                RecordBatch::try_new(top_level, vec![Arc::new(variant_storage_array())])?,
            ),
            // The conf short-circuits the whole walk, so a nested annotation must be ignored too.
            ("map value", map_of_variant_batch("value")?),
        ];
        for (shape, batch) in cases {
            let probe = probe_variant_annotation(
                batch,
                ProbeOptions {
                    ignore_variant_annotation: true,
                    ..Default::default()
                },
            )
            .await?;
            let rows = probe.scan.unwrap_or_else(|err| {
                panic!(
                    "{shape}: ignoreVariantAnnotation=true must allow the plain struct read: {err}"
                )
            });
            assert_eq!(rows, 1, "{shape}: unexpected row count");
        }
        Ok(())
    }

    /// The other half of the symmetric check: when the *requested* schema is itself marked as a
    /// Variant -- a genuine native Variant projection, which #5794 made reachable -- the annotation
    /// agrees with the request and the read must not be rejected. Without this test, "simplifying"
    /// the check to fire on the physical marker alone would break Variant projection with nothing
    /// turning red.
    #[tokio::test]
    async fn marked_variant_request_is_not_rejected() -> Result<(), DataFusionError> {
        let schema = Arc::new(Schema::new(vec![variant_field("v")]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(variant_storage_array())])?;
        let probe = probe_variant_annotation(
            batch,
            ProbeOptions {
                keep_request_markers: true,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(
            probe
                .scan
                .expect("a marked Variant request must not trip the annotation check"),
            1
        );
        Ok(())
    }

    /// Map children are read by position, so a VARIANT annotation on the second child must be
    /// rejected even when the file names that child something other than the `value` Spark
    /// requests. Pairing by name would find no `value` in the file and skip the annotation while
    /// the read still consumes the child positionally. The error path uses the requested names.
    #[tokio::test]
    async fn variant_annotation_on_a_renamed_map_value_is_rejected() -> Result<(), DataFusionError>
    {
        let requested_entries = Fields::from(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Struct(variant_storage_fields()), true),
        ]);
        let requested = Arc::new(Schema::new(vec![Field::new(
            "mv",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(requested_entries),
                    false,
                )),
                false,
            ),
            true,
        )]));
        let probe = probe_variant_annotation(
            map_of_variant_batch("payload")?,
            ProbeOptions {
                requested_schema: Some(requested),
                ..Default::default()
            },
        )
        .await?;
        assert!(
            probe.parquet_schema.contains("payload"),
            "the file must name the map value `payload` for this case to mean anything"
        );
        assert_variant_annotation_rejected(&probe, "mv.entries.value", plain_variant_storage_sql());
        Ok(())
    }

    /// A requested root is walked with its requested type, not its data-schema type, so an
    /// annotated nested field that the read schema prunes away is not checked. Spark clips the
    /// Parquet schema to the read schema before converting it and never looks at `ns.nv` here.
    #[test]
    fn annotated_field_pruned_from_the_read_schema_is_not_rejected() {
        let storage = DataType::Struct(variant_storage_fields());
        let nested = |nv: Field| {
            Arc::new(Schema::new(vec![Field::new(
                "ns",
                DataType::Struct(Fields::from(vec![
                    Field::new("a", DataType::Int32, true),
                    nv,
                ])),
                true,
            )]))
        };
        let logical = nested(Field::new("nv", storage.clone(), true));
        let physical = nested(Field::new("nv", storage, true).with_extension_type(VariantType));
        let required = Arc::new(Schema::new(vec![Field::new(
            "ns",
            DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, true)])),
            true,
        )]));
        let result = SparkPhysicalExprAdapterFactory::new(
            SparkParquetOptions::new(EvalMode::Legacy, "UTC"),
            None,
        )
        .with_required_schema(required)
        .create(logical, physical);
        assert!(
            result.is_ok(),
            "`ns.nv` is outside the read schema: {:?}",
            result.err()
        );
    }

    /// A file that *does* embed an `ARROW:schema` hint, which Spark never writes but Arrow-based
    /// writers do. #5794 strips that hint before the reader sees it, but only when the *requested*
    /// schema projects a Variant (`projects_variant` in `parquet_exec.rs`); in the #5741 shape the
    /// request is a plain struct, so the hint survives and the reader may rebuild the field from
    /// it instead of from the Parquet annotation. This pins down whether the marker still reaches
    /// the adapter on that path.
    #[tokio::test]
    async fn variant_annotation_survives_with_embedded_arrow_schema() -> Result<(), DataFusionError>
    {
        let schema = Arc::new(Schema::new(vec![variant_field("v")]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(variant_storage_array())])?;
        let probe = probe_variant_annotation(
            batch,
            ProbeOptions {
                skip_arrow_metadata: false,
                ..Default::default()
            },
        )
        .await?;
        assert_annotation_survived("embedded arrow schema", &probe, |s| {
            s.field_with_name("v").ok().map(|f| Arc::new(f.clone()))
        });
        Ok(())
    }

    /// The test above writes a file whose hint and annotation agree. They need not: the physical
    /// side of `check_variant_annotation` is the reader's Arrow field, and `convert_field` in
    /// parquet-rs's `arrow/schema/complex.rs` copies each field's metadata straight from the
    /// `ARROW:schema` hint, never deriving the extension type from the Parquet logical type when a
    /// hint is present. A plain-struct request leaves `projects_variant` false, so
    /// `init_datasource_exec` keeps that hint, and the marker this check reads then comes from the
    /// hint rather than from the file.
    ///
    /// arrow-rs's own `ArrowWriter` produces such a file when built without the
    /// `variant_experimental` feature: `logical_type_for_struct` returns `None`, so the group
    /// carries no annotation, while the hint still records `arrow.parquet.variant`. Spark reads
    /// only the Parquet schema, infers `struct<value binary, metadata binary>` and reads the
    /// column, and so does Comet on main. The check must not reject it.
    #[tokio::test]
    async fn hint_marking_an_unannotated_group_is_read_as_a_struct() -> Result<(), DataFusionError>
    {
        let filename =
            write_with_foreign_hint(&unmarked_storage_schema(), &marked_storage_schema())?;
        let probe = probe_variant_annotation_file(
            &filename,
            &unmarked_storage_schema(),
            ProbeOptions::default(),
        )
        .await?;
        assert!(
            !probe.parquet_schema.contains("VARIANT"),
            "this file must carry no annotation for the test to mean anything. Parquet schema:\n{}",
            probe.parquet_schema
        );
        assert_eq!(
            probe.scan?, 1,
            "a group the writer never annotated must read as a plain struct, as Spark reads it"
        );
        Ok(())
    }

    /// `ignore_variant_annotation` makes `check_variant_annotation` a no-op, and nothing else
    /// reads the physical side's Variant marker, so the footer rewrite that aligns it is skipped
    /// rather than paid for on every open of every hinted file -- which is every scan below Spark
    /// 4.1, where `CometParquetUtils.ignoreVariantAnnotation` is unconditionally true. The
    /// skipped rewrite is observable: the hint's marker reaches the adapter unaligned, on a file
    /// whose group the writer never annotated.
    #[tokio::test]
    async fn the_footer_is_left_alone_when_the_annotation_check_is_off(
    ) -> Result<(), DataFusionError> {
        let filename =
            write_with_foreign_hint(&unmarked_storage_schema(), &marked_storage_schema())?;
        let probe = probe_variant_annotation_file(
            &filename,
            &unmarked_storage_schema(),
            ProbeOptions {
                ignore_variant_annotation: true,
                ..Default::default()
            },
        )
        .await?;
        assert_eq!(probe.scan?, 1);
        let observed = probe
            .observed_physical
            .expect("`create` must still run, to observe what the reader built");
        assert!(
            observed
                .field_with_name("v")
                .expect("`v` is in the physical schema")
                .has_valid_extension_type::<VariantType>(),
            "the hint's marker must survive untouched, proving the rewrite was skipped: {observed:?}"
        );
        Ok(())
    }

    /// The other half of the same disagreement: the group is annotated but the hint does not mark
    /// it, so the hint would hide the annotation from `check_variant_annotation` and hand back the
    /// storage bytes Spark refuses to return. The rejection must follow the file, not the hint.
    #[tokio::test]
    async fn annotated_group_the_hint_leaves_unmarked_is_still_rejected(
    ) -> Result<(), DataFusionError> {
        let filename =
            write_with_foreign_hint(&marked_storage_schema(), &unmarked_storage_schema())?;
        let probe = probe_variant_annotation_file(
            &filename,
            &unmarked_storage_schema(),
            ProbeOptions::default(),
        )
        .await?;
        assert!(
            probe.parquet_schema.contains("VARIANT"),
            "this file must carry the annotation for the test to mean anything. Parquet schema:\n{}",
            probe.parquet_schema
        );
        assert_variant_annotation_rejected(&probe, "v", plain_variant_storage_sql());
        Ok(())
    }

    /// The Variant storage group with the `arrow.parquet.variant` marker, which parquet-rs's
    /// writer turns into the VARIANT annotation.
    fn marked_storage_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![variant_field("v")]))
    }

    /// The same group with no marker, so the writer annotates nothing.
    fn unmarked_storage_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new(
            "v",
            DataType::Struct(variant_storage_fields()),
            true,
        )]))
    }

    /// Write one row of `data_schema` to a temp file that carries no hint of its own, then attach
    /// the `ARROW:schema` hint arrow-rs writes for `hint_schema`. The annotation follows
    /// `data_schema` and the hint follows `hint_schema`, so the two disagree on their Variant
    /// markers — a file no single `ArrowWriter` call produces, and the shape `convert_field`
    /// resolves in the hint's favor. The hint is harvested from a throwaway file rather than
    /// hand-built, so its bytes are the reader's own encoding.
    fn write_with_foreign_hint(
        data_schema: &SchemaRef,
        hint_schema: &SchemaRef,
    ) -> Result<String, DataFusionError> {
        let write = |schema: &SchemaRef, skip_hint: bool| -> Result<String, DataFusionError> {
            let filename = get_temp_filename();
            let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
            let mut writer = ArrowWriter::try_new_with_options(
                File::create(&filename)?,
                Arc::clone(schema),
                ArrowWriterOptions::new().with_skip_arrow_metadata(skip_hint),
            )?;
            writer.write(&RecordBatch::try_new(
                Arc::clone(schema),
                vec![Arc::new(variant_storage_array())],
            )?)?;
            writer.close()?;
            Ok(filename)
        };

        let donor = write(hint_schema, false)?;
        let hint = ParquetRecordBatchReaderBuilder::try_new(File::open(&donor)?)?
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .into_iter()
            .flatten()
            .find(|key_value| key_value.key == ARROW_SCHEMA_META_KEY)
            .and_then(|key_value| key_value.value.clone())
            .expect("arrow-rs wrote no ARROW:schema hint to harvest");

        let filename = get_temp_filename();
        let filename = filename.as_path().as_os_str().to_str().unwrap().to_string();
        let mut writer = ArrowWriter::try_new_with_options(
            File::create(&filename)?,
            Arc::clone(data_schema),
            ArrowWriterOptions::new().with_skip_arrow_metadata(true),
        )?;
        writer.write(&RecordBatch::try_new(
            Arc::clone(data_schema),
            vec![Arc::new(variant_storage_array())],
        )?)?;
        writer.append_key_value_metadata(KeyValue::new(
            ARROW_SCHEMA_META_KEY.to_string(),
            Some(hint),
        ));
        writer.close()?;
        Ok(filename)
    }

    /// A requested schema that repeats an id is declined at planning time and never reaches
    /// the native scan, so the duplicate can only sit in the file. The file holds `s` with
    /// `x` and `y` both carrying id 1 beside `z` with id 2, and the read asks for `x` (id 1),
    /// `y` (id 3) and `z` (id 2). Read positionally the names line up and all three values
    /// come back, but Spark's `clipParquetSchema` raises because requested id 1 resolves to
    /// two file fields. The check runs when the file schema is mapped, before any value is
    /// handed back.
    #[tokio::test]
    async fn parquet_duplicate_file_field_id_rejected_when_requested() {
        let file_type = struct_type_with_field_id(vec![
            ("x", DataType::Int64, 1),
            ("y", DataType::Int64, 1),
            ("z", DataType::Int64, 2),
        ]);
        let requested_type = struct_type_with_field_id(vec![
            ("x", DataType::Int64, 1),
            ("y", DataType::Int64, 3),
            ("z", DataType::Int64, 2),
        ]);
        let DataType::Struct(file_fields) = &file_type else {
            unreachable!()
        };
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("s", file_type.clone(), true).with_metadata(id_meta("10"))
        ]));
        let required_schema = Arc::new(Schema::new(vec![
            Field::new("s", requested_type, true).with_metadata(id_meta("10"))
        ]));
        let children: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(Int64Array::from(vec![42])),
            Arc::new(Int64Array::from(vec![43])),
            Arc::new(Int64Array::from(vec![44])),
        ];
        let col = Arc::new(arrow::array::StructArray::new(
            file_fields.clone(),
            children,
            None,
        )) as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(file_schema, vec![col]).unwrap();

        let mut opts = SparkParquetOptions::new(EvalMode::Legacy, "UTC");
        opts.use_field_id = true;

        let err = match scan_parquet(&batch, required_schema, opts) {
            Ok(mut stream) => stream
                .next()
                .await
                .unwrap()
                .expect_err("requested id 1 matches two file fields and must error"),
            Err(err) => err,
        };
        let msg = err.to_string();
        assert!(
            msg.contains("_LEGACY_ERROR_TEMP_2094") && msg.contains("id=1 matches [x, y]"),
            "expected duplicate field id error, got: {msg}"
        );
    }
}
