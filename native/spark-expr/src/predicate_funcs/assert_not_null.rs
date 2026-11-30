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

use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{new_empty_array, RecordBatch};
use arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::{internal_err, Result};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ColumnarValue;

use crate::SparkError;

/// Spark's `AssertNotNull`: returns its child unchanged, and fails if any row is NULL.
#[derive(Debug, Eq)]
pub struct AssertNotNull {
    child: Arc<dyn PhysicalExpr>,
    /// Spark's `walkedTypePath.mkString("\n", "\n", "\n")`, reported in the error.
    walked_type_path: String,
}

impl Hash for AssertNotNull {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.child.hash(state);
        self.walked_type_path.hash(state);
    }
}

impl PartialEq for AssertNotNull {
    fn eq(&self, other: &Self) -> bool {
        self.child.eq(&other.child) && self.walked_type_path == other.walked_type_path
    }
}

impl AssertNotNull {
    pub fn new(child: Arc<dyn PhysicalExpr>, walked_type_path: String) -> Self {
        Self {
            child,
            walked_type_path,
        }
    }
}

impl Display for AssertNotNull {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "assertnotnull({})", self.child)
    }
}

impl PhysicalExpr for AssertNotNull {
    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }

    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        self.child.data_type(input_schema)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    // Keep the child's field metadata, such as an extension type.
    fn return_field(&self, input_schema: &Schema) -> Result<FieldRef> {
        let field = self.child.return_field(input_schema)?;
        Ok(Arc::new(field.as_ref().clone().with_nullable(false)))
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        // Spark checks each row, so there is nothing to check without one. A scalar from an empty
        // batch would be taken as a constant, as IN does to build its list once, so return an
        // empty array instead.
        if batch.num_rows() == 0 {
            let data_type = self.data_type(&batch.schema())?;
            return Ok(ColumnarValue::Array(new_empty_array(&data_type)));
        }
        let value = self.child.evaluate(batch)?;
        let has_null = match &value {
            ColumnarValue::Scalar(scalar) => scalar.is_null(),
            // Logical nulls also cover NullArray, dictionaries and run-end arrays.
            ColumnarValue::Array(array) => array.logical_null_count() > 0,
        };
        if has_null {
            return Err(SparkError::NotNullAssertViolation {
                walked_type_path: self.walked_type_path.clone(),
            }
            .into());
        }
        Ok(value)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let [child] = children.as_slice() else {
            return internal_err!("AssertNotNull expects 1 child, got {}", children.len());
        };
        Ok(Arc::new(Self::new(
            Arc::clone(child),
            self.walked_type_path.clone(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, DictionaryArray, Int32Array,
        ListArray, NullArray, RunArray, StringArray, StructArray,
    };
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::{Field, Int32Type};
    use datafusion::common::{DataFusionError, ScalarValue};
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, lit, CaseExpr, Column, Literal};

    fn batch(array: ArrayRef) -> RecordBatch {
        let schema = Schema::new(vec![Field::new("c0", array.data_type().clone(), true)]);
        RecordBatch::try_new(Arc::new(schema), vec![array]).unwrap()
    }

    fn assert_col(path: &str) -> AssertNotNull {
        AssertNotNull::new(Arc::new(Column::new("c0", 0)), path.to_string())
    }

    fn violation_path(err: DataFusionError) -> String {
        match err.find_root() {
            DataFusionError::External(e) => match e.downcast_ref::<SparkError>() {
                Some(SparkError::NotNullAssertViolation { walked_type_path }) => {
                    walked_type_path.clone()
                }
                other => panic!("unexpected error {other:?}"),
            },
            other => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn passes_through_without_nulls() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let result = assert_col("\n\n")
            .evaluate(&batch(Arc::clone(&input)))
            .unwrap()
            .into_array(3)
            .unwrap();
        // Returns the child's array without a copy.
        assert!(Arc::ptr_eq(&result, &input));
    }

    #[test]
    fn fails_on_null() {
        let input: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
        let err = assert_col("\ncol_1\n").evaluate(&batch(input)).unwrap_err();
        assert_eq!(violation_path(err), "\ncol_1\n");
    }

    #[test]
    fn checks_only_the_rows_of_a_slice() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(1), Some(2), None]));
        assert!(assert_col("\n\n")
            .evaluate(&batch(input.slice(1, 2)))
            .is_ok());
        assert!(assert_col("\n\n")
            .evaluate(&batch(input.slice(2, 2)))
            .is_err());
    }

    #[test]
    fn uses_logical_nulls() {
        let nulls: ArrayRef = Arc::new(NullArray::new(2));
        assert!(assert_col("\n\n").evaluate(&batch(nulls)).is_err());

        // A valid key that points at a NULL dictionary value is NULL.
        let dict: DictionaryArray<Int32Type> = DictionaryArray::new(
            Int32Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec![Some("a"), None])),
        );
        assert!(assert_col("\n\n").evaluate(&batch(Arc::new(dict))).is_err());

        // A run whose value is NULL is NULL.
        let runs: RunArray<Int32Type> = RunArray::try_new(
            &Int32Array::from(vec![1, 3]),
            &Int32Array::from(vec![Some(7), None]),
        )
        .unwrap();
        let first_run: ArrayRef = Array::slice(&runs, 0, 1);
        assert!(assert_col("\n\n").evaluate(&batch(first_run)).is_ok());
        // A slice that starts inside the NULL run.
        let inside_null_run: ArrayRef = Array::slice(&runs, 2, 1);
        assert!(assert_col("\n\n")
            .evaluate(&batch(inside_null_run))
            .is_err());
        assert!(assert_col("\n\n").evaluate(&batch(Arc::new(runs))).is_err());
    }

    #[test]
    fn checks_only_the_top_level() {
        // A non-null struct with a NULL field passes, as in Spark.
        let field: ArrayRef = Arc::new(Int32Array::from(vec![None, Some(1)]));
        let structs: ArrayRef = Arc::new(StructArray::new(
            vec![Field::new("f", DataType::Int32, true)].into(),
            vec![Arc::clone(&field)],
            None,
        ));
        assert!(assert_col("\n\n")
            .evaluate(&batch(Arc::clone(&structs)))
            .is_ok());

        let null_struct: ArrayRef = Arc::new(StructArray::new(
            vec![Field::new("f", DataType::Int32, true)].into(),
            vec![field],
            Some(NullBuffer::from(vec![true, false])),
        ));
        assert!(assert_col("\n\n").evaluate(&batch(null_struct)).is_err());
    }

    #[test]
    fn null_scalar_fails_only_with_rows() {
        let expr = AssertNotNull::new(
            Arc::new(Literal::new(ScalarValue::Int32(None))),
            "\n\n".to_string(),
        );
        let one_row = batch(Arc::new(Int32Array::from(vec![1])));
        assert!(expr.evaluate(&one_row).is_err());
        let no_rows = batch(Arc::new(Int32Array::from(Vec::<i32>::new())));
        // An empty array, not a scalar that IN would take as a constant and never check again.
        match expr.evaluate(&no_rows).unwrap() {
            ColumnarValue::Array(array) => assert_eq!(array.len(), 0),
            ColumnarValue::Scalar(scalar) => panic!("expected an empty array, got {scalar:?}"),
        }
    }

    #[test]
    fn keeps_the_child_field_metadata() {
        let field = Field::new("c0", DataType::Int32, true)
            .with_metadata([("k".to_string(), "v".to_string())].into());
        let schema = Schema::new(vec![field]);
        let returned = assert_col("\n\n").return_field(&schema).unwrap();
        assert!(!returned.is_nullable());
        assert_eq!(returned.metadata().get("k").map(String::as_str), Some("v"));
    }

    #[test]
    fn checks_only_selected_rows() {
        // The default selection path checks only the selected rows.
        let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let b = batch(input);
        let skip_null = BooleanArray::from(vec![true, false, true]);
        let result = assert_col("\n\n")
            .evaluate_selection(&b, &skip_null)
            .unwrap()
            .into_array(3)
            .unwrap();
        assert_eq!(result.len(), 3);
        let take_null = BooleanArray::from(vec![false, true, false]);
        assert!(assert_col("\n\n")
            .evaluate_selection(&b, &take_null)
            .is_err());
    }

    #[test]
    fn checks_the_result_of_a_child_expression() {
        // The child produces a NULL from non-null input.
        let input: ArrayRef = Arc::new(Int32Array::from(vec![1, 0]));
        let b = batch(input);
        let schema = b.schema();
        let nullif = Arc::new(
            CaseExpr::try_new(
                None,
                vec![(
                    binary(
                        Arc::new(Column::new("c0", 0)),
                        Operator::Eq,
                        lit(0),
                        &schema,
                    )
                    .unwrap(),
                    lit(ScalarValue::Int32(None)),
                )],
                Some(Arc::new(Column::new("c0", 0))),
            )
            .unwrap(),
        );
        let expr = AssertNotNull::new(nullif, "\nc0\n".to_string());
        assert_eq!(violation_path(expr.evaluate(&b).unwrap_err()), "\nc0\n");
    }

    #[test]
    fn checks_every_type_the_same_way() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![Some("你好"), None])),
            Arc::new(BinaryArray::from(vec![Some(b"a".as_ref()), None])),
            Arc::new(Decimal128Array::from(vec![Some(i128::MAX), None])),
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![None]),
                None,
            ])),
        ];
        for array in arrays {
            assert!(assert_col("\n\n")
                .evaluate(&batch(array.slice(0, 1)))
                .is_ok());
            assert!(assert_col("\n\n").evaluate(&batch(array)).is_err());
        }
    }

    #[test]
    fn keeps_the_path_through_with_new_children() {
        let expr: Arc<dyn PhysicalExpr> = Arc::new(assert_col("\ns\na\n"));
        let rebuilt = Arc::clone(&expr)
            .with_new_children(vec![Arc::new(Column::new("c0", 0))])
            .unwrap();
        assert!(rebuilt.as_ref().eq(expr.as_ref()));
        // A wrong child count is an error, not a panic across the JNI boundary.
        assert!(Arc::clone(&expr).with_new_children(vec![]).is_err());
        assert_ne!(
            AssertNotNull::new(Arc::new(Column::new("c0", 0)), "\nx\n".to_string()),
            assert_col("\ny\n")
        );
    }

    #[test]
    fn is_not_nullable() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        let b = batch(input);
        assert!(!assert_col("\n\n").nullable(&b.schema()).unwrap());
        assert_eq!(
            assert_col("\n\n").data_type(&b.schema()).unwrap(),
            DataType::Int32
        );
    }
}
