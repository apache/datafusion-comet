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

use super::*;
use crate::parquet::field_resolver::{FieldClaim, FieldResolver};
use crate::parquet::name_fold::fold_schema_names;
use datafusion::datasource::file_format::parquet::ObjectStoreFetch;
use parquet::arrow::{parquet_to_arrow_schema_by_columns, ProjectionMask};
use parquet::file::metadata::page_index::PageIndexProvider;
use parquet::file::metadata::ParquetMetaDataOptions;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::file::statistics::Statistics;

/// Hide numeric bounds for decimal leaves read as bytes without copying the cached page index.
#[derive(Debug)]
struct DecimalAsBytesPageIndex {
    inner: Arc<dyn PageIndexProvider>,
    leaves: Vec<usize>,
}

impl PageIndexProvider for DecimalAsBytesPageIndex {
    fn has_offset_indexes(&self) -> bool {
        self.inner.has_offset_indexes()
    }

    fn has_column_indexes(&self) -> bool {
        self.inner.has_column_indexes()
    }

    fn column_index(&self, row_group: usize, column: usize) -> Option<&ColumnIndexMetaData> {
        if self.leaves.binary_search(&column).is_ok() {
            return None;
        }
        self.inner.column_index(row_group, column)
    }

    fn offset_index(&self, row_group: usize, column: usize) -> Option<&OffsetIndexMetaData> {
        self.inner.offset_index(row_group, column)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Spark's BINARY updater returns the stored bytes for a requested STRING, even if the file
/// declares a DECIMAL. Once Arrow has decoded a number, redundant sign bytes cannot be recovered.
fn decimal_byte_schema(
    schema: &SchemaDescriptor,
    requested: &SchemaRef,
    options: &SparkParquetOptions,
) -> ParquetResult<Option<(SchemaDescriptor, Vec<usize>)>> {
    let candidates = schema.columns().iter().enumerate().filter(|(_, col)| {
        col.physical_type() == PhysicalType::BYTE_ARRAY
            && (matches!(col.logical_type_ref(), Some(LogicalType::Decimal(_)))
                || col.converted_type() == ConvertedType::DECIMAL)
            && col.path().parts().len() == 1
            && col.max_rep_level() == 0
    });
    let mut candidates = candidates.peekable();
    if candidates.peek().is_none() {
        return Ok(None);
    }

    let physical = Arc::new(parquet_to_arrow_schema(schema, None)?);
    let requested_names =
        fold_schema_names(requested, options.case_sensitive).map_err(to_parquet_error)?;
    let physical_names =
        fold_schema_names(&physical, options.case_sensitive).map_err(to_parquet_error)?;
    let resolver = FieldResolver::new(
        requested.fields(),
        &requested_names,
        physical.fields(),
        &physical_names,
        options.case_sensitive,
        options.use_field_id,
    );
    // Empty Parquet groups have no Arrow field. Match through the roots that have leaves.
    let mut roots: Vec<_> = (0..schema.num_columns())
        .map(|leaf| schema.get_column_root_idx(leaf))
        .collect();
    roots.dedup();
    let claims = resolver.file_claims().map_err(to_parquet_error)?;
    let mut string_roots = std::collections::HashSet::new();
    for (root, claim) in roots.into_iter().zip(claims) {
        let (FieldClaim::IdMatch(i) | FieldClaim::NameMatch(i)) = claim else {
            continue;
        };
        if requested.field(i).data_type() == &DataType::Utf8 {
            string_roots.insert(root);
        }
    }
    let leaves: Vec<_> = candidates
        .filter(|(leaf, _)| string_roots.contains(&schema.get_column_root_idx(*leaf)))
        .map(|(leaf, _)| leaf)
        .collect();
    if leaves.is_empty() {
        return Ok(None);
    }

    let mut root = schema.root_schema().clone();
    let ParquetType::GroupType { fields, .. } = &mut root else {
        return Err(ParquetError::General(
            "Expected a Parquet root group".into(),
        ));
    };
    for &leaf in &leaves {
        let field = &mut fields[schema.get_column_root_idx(leaf)];
        let info = field.get_basic_info();
        *field = Arc::new(
            ParquetType::primitive_type_builder(field.name(), PhysicalType::BYTE_ARRAY)
                .with_repetition(info.repetition())
                .with_id(info.has_id().then(|| info.id()))
                .build()?,
        );
    }

    Ok(Some((SchemaDescriptor::new(Arc::new(root)), leaves)))
}

impl EagerPageIndexReader {
    pub(super) async fn read_decimal_bytes(
        &self,
        metadata: Arc<ParquetMetaData>,
        required: &SchemaRef,
        options: &SparkParquetOptions,
        decryption: Option<Arc<FileDecryptionProperties>>,
    ) -> ParquetResult<Arc<ParquetMetaData>> {
        let Some((schema, leaves)) =
            decimal_byte_schema(metadata.file_metadata().schema_descr(), required, options)?
        else {
            return Ok(metadata);
        };
        let file = metadata.file_metadata();
        let schema = Arc::new(schema);
        let mut key_values = file.key_value_metadata().cloned();
        if let Some(hint) = key_values
            .iter_mut()
            .flatten()
            .find(|kv| kv.key == ARROW_SCHEMA_META_KEY)
        {
            // Removing DECIMAL must not activate an incompatible Utf8 hint: Arrow would then
            // construct strings from decimal bytes without validating them.
            let hinted = parquet_to_arrow_schema_by_columns(
                &schema,
                ProjectionMask::leaves(&schema, leaves.iter().copied()),
                file.key_value_metadata(),
            )?;
            let as_string = hinted.fields().iter().any(|field| match field.data_type() {
                DataType::Dictionary(_, value) => !value.is_binary(),
                value => !value.is_binary(),
            });
            if as_string {
                if decryption.is_some() {
                    return Err(ParquetError::General(
                        "Encrypted Parquet DECIMAL has a conflicting embedded Arrow string type"
                            .into(),
                    ));
                }
                let original =
                    parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata())?;
                hint.value = Some(encode_arrow_schema(&original));
            }
        }
        let mut builder = if decryption.is_some() {
            // Only the Parquet metadata reader can attach the decryptor to a new schema.
            let object = &self.partitioned_file.object_meta;
            let (store, _, _) = ScanIoObjectStore::for_metadata(
                Arc::clone(&self.store),
                Arc::clone(&self.scan_io_metrics),
                object.size,
                true,
            );
            ParquetMetaDataReader::new()
                .with_metadata_options(Some(ParquetMetaDataOptions::new().with_schema(schema)))
                .with_prefetch_hint(self.metadata_size_hint)
                .with_decryption_properties(decryption)
                .load_and_finish(ObjectStoreFetch::new(&store, object), object.size)
                .await?
                .into_builder()
        } else {
            let file = FileMetaData::new(
                file.version(),
                file.num_rows(),
                file.created_by().map(str::to_owned),
                key_values,
                schema,
                file.column_orders().cloned(),
            );
            ParquetMetaDataBuilder::new(file).set_row_groups(metadata.row_groups().to_vec())
        };
        let mut groups = builder.take_row_groups();
        // Decimal bounds use signed numeric order. Neither row-group nor page bounds describe the
        // ordering of the stored bytes. Clearing the index offsets also prevents a deferred reload.
        for group in &mut groups {
            for &leaf in &leaves {
                let col = &mut group.columns_mut()[leaf];
                let mut chunk = col.clone().into_builder().clear_statistics();
                if let Some(nulls) = col.statistics().and_then(Statistics::null_count_opt) {
                    chunk = chunk.set_statistics(Statistics::byte_array(
                        None,
                        None,
                        None,
                        Some(nulls),
                        false,
                    ));
                }
                *col = chunk
                    .set_column_index_offset(None)
                    .set_column_index_length(None)
                    .build()?;
            }
        }
        let page_index = metadata.page_index().map(|inner| {
            Arc::new(DecimalAsBytesPageIndex {
                inner: Arc::clone(inner),
                leaves,
            }) as Arc<dyn PageIndexProvider>
        });
        let rewritten = builder
            .set_row_groups(groups)
            .set_page_index(page_index)
            .build();
        Ok(Arc::new(rewritten))
    }
}
