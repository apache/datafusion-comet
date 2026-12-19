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

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::compute::concat;
use arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::common::{internal_err, Result};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;

/// Evaluates `child` over slices of at most `rows` rows of a batch and concatenates the results,
/// so that a string or binary scalar `child` expands to the batch's length never takes more than
/// `rows` rows' worth of value bytes. Only a deterministic `child` can be wrapped, since it must
/// give each row the result it would give over the whole batch.
#[derive(Debug)]
pub struct SlicedEvalExpr {
    child: Arc<dyn PhysicalExpr>,
    rows: usize,
}

impl SlicedEvalExpr {
    pub fn new(child: Arc<dyn PhysicalExpr>, rows: usize) -> Self {
        Self {
            child,
            rows: rows.max(1),
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }
}

impl Hash for SlicedEvalExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.child.hash(state);
        self.rows.hash(state);
    }
}

impl PartialEq for SlicedEvalExpr {
    fn eq(&self, other: &Self) -> bool {
        self.rows == other.rows && self.child.eq(&other.child)
    }
}

impl Eq for SlicedEvalExpr {}

impl Display for SlicedEvalExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.child)
    }
}

impl PhysicalExpr for SlicedEvalExpr {
    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        self.child.data_type(input_schema)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        self.child.nullable(input_schema)
    }

    fn return_field(&self, input_schema: &Schema) -> Result<FieldRef> {
        self.child.return_field(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let num_rows = batch.num_rows();
        if num_rows <= self.rows {
            return self.child.evaluate(batch);
        }
        let mut pieces: Vec<ArrayRef> = Vec::with_capacity(num_rows.div_ceil(self.rows));
        for start in (0..num_rows).step_by(self.rows) {
            let len = self.rows.min(num_rows - start);
            let piece = self
                .child
                .evaluate(&batch.slice(start, len))?
                .into_array(len)?;
            if piece.len() != len {
                return internal_err!(
                    "{} returned {} rows for a slice of {len}",
                    self.child,
                    piece.len()
                );
            }
            pieces.push(piece);
        }
        let pieces: Vec<&dyn Array> = pieces.iter().map(|piece| piece.as_ref()).collect();
        Ok(ColumnarValue::Array(concat(&pieces)?))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self::new(Arc::clone(&children[0]), self.rows)))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.child.fmt_sql(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, Int32Array};
    use arrow::datatypes::Field;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, col, lit};

    #[test]
    fn matches_the_whole_batch_result_across_slices() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let values = Int32Array::from_iter((0..10).map(|v| (v != 4).then_some(v)));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)]).unwrap();
        let predicate = binary(col("a", &schema).unwrap(), Operator::Gt, lit(5), &schema).unwrap();
        let whole = predicate.evaluate(&batch).unwrap().into_array(10).unwrap();
        for rows in [1, 3, 4, 10, 64] {
            let sliced = SlicedEvalExpr::new(Arc::clone(&predicate), rows)
                .evaluate(&batch)
                .unwrap()
                .into_array(10)
                .unwrap();
            assert_eq!(whole.as_ref(), sliced.as_ref(), "rows={rows}");
        }
        // A result that stays scalar over every slice is expanded to each slice's length.
        let constant = SlicedEvalExpr::new(lit(true), 3)
            .evaluate(&batch)
            .unwrap()
            .into_array(10)
            .unwrap();
        assert_eq!(
            &BooleanArray::from(vec![true; 10]),
            constant.as_any().downcast_ref::<BooleanArray>().unwrap()
        );
    }
}
