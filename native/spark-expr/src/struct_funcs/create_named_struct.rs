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

use arrow::array::StructArray;
use arrow::datatypes::{DataType, Fields, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::common::{Result as DataFusionResult, ScalarValue};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use std::{
    fmt::{Debug, Display, Formatter},
    hash::{Hash, Hasher},
    sync::{Arc, OnceLock},
};

#[derive(Eq)]
pub struct CreateNamedStruct {
    values: Vec<Arc<dyn PhysicalExpr>>,
    names: Vec<String>,
    batch_fields: OnceLock<(SchemaRef, Fields)>,
}

impl Debug for CreateNamedStruct {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateNamedStruct")
            .field("values", &self.values)
            .field("names", &self.names)
            .finish()
    }
}

impl PartialEq for CreateNamedStruct {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values && self.names == other.names
    }
}

impl Hash for CreateNamedStruct {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.values.hash(state);
        self.names.hash(state);
    }
}

impl CreateNamedStruct {
    pub fn new(values: Vec<Arc<dyn PhysicalExpr>>, names: Vec<String>) -> Self {
        Self {
            values,
            names,
            batch_fields: OnceLock::new(),
        }
    }

    fn fields(&self, schema: &Schema) -> DataFusionResult<Fields> {
        self.values
            .iter()
            .zip(&self.names)
            .map(|(expr, name)| {
                let field = expr.return_field(schema)?;
                let mut field = field.as_ref().clone().with_name(name);
                field
                    .metadata_mut()
                    .retain(|key, _| key.starts_with("ARROW:extension:"));
                Ok(field)
            })
            .collect()
    }

    fn fields_for_batch(&self, schema: &SchemaRef) -> DataFusionResult<Fields> {
        if let Some((cached_schema, fields)) = self.batch_fields.get() {
            return if schema == cached_schema {
                Ok(fields.clone())
            } else {
                self.fields(schema)
            };
        }
        let fields = self.fields(schema)?;
        let _ = self.batch_fields.set((Arc::clone(schema), fields.clone()));
        Ok(fields)
    }
}

impl PhysicalExpr for CreateNamedStruct {
    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }

    fn data_type(&self, input_schema: &Schema) -> DataFusionResult<DataType> {
        Ok(DataType::Struct(self.fields(input_schema)?))
    }

    fn nullable(&self, _input_schema: &Schema) -> DataFusionResult<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> DataFusionResult<ColumnarValue> {
        let values = self
            .values
            .iter()
            .map(|expr| expr.evaluate(batch))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        // When every field value is a scalar (e.g. an all-literal `named_struct` that reaches native
        // as a `CreateNamedStruct` because constant folding is disabled), return a scalar struct
        // rather than a length-1 `StructArray`. A downstream consumer such as `make_array` then
        // broadcasts the constant struct to the batch row count instead of failing with a
        // mixed-length error when a sibling child is a full-length column. This matches what a
        // constant-folded struct literal produces, and `GetStructField::evaluate` already handles a
        // scalar struct input.
        let all_scalar =
            !values.is_empty() && values.iter().all(|v| matches!(v, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&values)?;
        let fields = self.fields_for_batch(batch.schema_ref())?;
        let struct_array = StructArray::new(fields, arrays, None);
        if all_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::Struct(Arc::new(
                struct_array,
            ))))
        } else {
            Ok(ColumnarValue::Array(Arc::new(struct_array)))
        }
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.values.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> datafusion::common::Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(CreateNamedStruct::new(
            children.clone(),
            self.names.clone(),
        )))
    }
}

impl Display for CreateNamedStruct {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "CreateNamedStruct [values: {:?}, names: {:?}]",
            self.values, self.names
        )
    }
}

#[cfg(test)]
mod test {
    use super::CreateNamedStruct;
    use arrow::array::{
        Array, BinaryArray, BooleanArray, DictionaryArray, Int32Array, RecordBatch, StringArray,
        StructArray,
    };
    use arrow::compute::kernels::zip::zip;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::Result;
    use datafusion::physical_expr::expressions::Column;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_plan::ColumnarValue;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn test_create_struct_from_dict_encoded_i32() -> Result<()> {
        let keys = Int32Array::from(vec![0, 1, 2]);
        let values = Int32Array::from(vec![0, 111, 233]);
        let dict = DictionaryArray::try_new(keys, Arc::new(values))?;
        let data_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int32));
        let schema = Schema::new(vec![Field::new("a", data_type, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(dict)])?;
        let field_names = vec!["a".to_string()];
        let x = CreateNamedStruct::new(vec![Arc::new(Column::new("a", 0))], field_names);
        let ColumnarValue::Array(x) = x.evaluate(&batch)? else {
            unreachable!()
        };
        assert_eq!(3, x.len());
        Ok(())
    }

    #[test]
    fn test_create_struct_from_dict_encoded_string() -> Result<()> {
        let keys = Int32Array::from(vec![0, 1, 2]);
        let values = StringArray::from(vec!["a".to_string(), "b".to_string(), "c".to_string()]);
        let dict = DictionaryArray::try_new(keys, Arc::new(values))?;
        let data_type = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        let schema = Schema::new(vec![Field::new("a", data_type, false)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(dict)])?;
        let field_names = vec!["a".to_string()];
        let x = CreateNamedStruct::new(vec![Arc::new(Column::new("a", 0))], field_names);
        let ColumnarValue::Array(x) = x.evaluate(&batch)? else {
            unreachable!()
        };
        assert_eq!(3, x.len());
        Ok(())
    }

    #[test]
    fn test_create_struct_preserves_field_metadata() -> Result<()> {
        let extension_metadata = HashMap::from([
            ("ARROW:extension:name".to_string(), "spark.ext".to_string()),
            (
                "ARROW:extension:metadata".to_string(),
                "payload".to_string(),
            ),
        ]);
        let input_field = |name: &str, id: &str| {
            let mut metadata = extension_metadata.clone();
            metadata.insert("PARQUET:field_id".to_string(), id.to_string());
            Field::new(name, DataType::Binary, false).with_metadata(metadata)
        };
        let schema = Arc::new(Schema::new(vec![
            input_field("left", "1"),
            input_field("right", "2"),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BinaryArray::from_vec(vec![b"a", b"b"])),
                Arc::new(BinaryArray::from_vec(vec![b"c", b"d"])),
            ],
        )?;
        let named_struct = |name, index| {
            CreateNamedStruct::new(
                vec![Arc::new(Column::new(name, index))],
                vec!["out_col".to_string()],
            )
        };
        let left = named_struct("left", 0);
        let right = named_struct("right", 1);

        let data_type = left.data_type(&schema)?;
        assert_eq!(data_type, right.data_type(&schema)?);
        assert_eq!(left.return_field(&schema)?.data_type(), &data_type);
        assert_eq!(right.return_field(&schema)?.data_type(), &data_type);
        let DataType::Struct(fields) = &data_type else {
            panic!("expected Struct");
        };
        assert_eq!(fields[0].name(), "out_col");
        assert!(!fields[0].is_nullable());
        assert_eq!(fields[0].metadata(), &extension_metadata);

        let left = left.evaluate(&batch)?.into_array(batch.num_rows())?;
        let right = right.evaluate(&batch)?.into_array(batch.num_rows())?;
        assert_eq!(left.data_type(), &data_type);
        assert_eq!(right.data_type(), &data_type);
        let result = zip(&BooleanArray::from(vec![true, false]), &left, &right)?;
        let expected = StructArray::new(
            fields.clone(),
            vec![Arc::new(BinaryArray::from_vec(vec![b"a", b"d"]))],
            None,
        );
        assert_eq!(result.as_ref(), &expected as &dyn Array);
        Ok(())
    }
}
