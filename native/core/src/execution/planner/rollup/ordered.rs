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

//! Switch to ordinary partial aggregation before a batch can make the order of
//! additions observable. The certified prefix can be collapsed in any order.

use super::*;
use arrow::{array::AsArray, compute::nullif, datatypes::Field};
use datafusion::{
    physical_expr::{
        aggregate::AggregateExprBuilder,
        expressions::{Column, Literal},
    },
    physical_plan::{
        aggregates::{AggregateMode, PhysicalGroupBy},
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use datafusion_comet_operators::ExpandExec;
use futures::StreamExt;
use parking_lot::Mutex;

impl RollupStream {
    pub(super) fn certified(&mut self, batch: &RecordBatch) -> Result<bool> {
        for (&i, left) in self.spec.arguments.iter().zip(&mut self.remaining) {
            let values = decimal(batch.column(i))?;
            let Some(rest) = values
                .iter()
                .flatten()
                .try_fold(*left, |n, x| n.checked_sub(x.unsigned_abs()))
            else {
                return Ok(false);
            };
            *left = rest;
        }
        Ok(true)
    }

    pub(super) fn resume_in_order(
        &mut self,
        batch: Option<RecordBatch>,
    ) -> Result<SendableRecordBatchStream> {
        self.fallbacks.add(1);
        self.ids = vec![];
        self.flush(0)?;
        let key_count = self.spec.sources.len() + 1;
        // The prefix already contains sums. Widen the remaining raw values
        // without changing the scale so a valid prefix is never narrowed.
        let mut fields = self.schema.fields()[..key_count].to_vec();
        for i in 0..self.sums.len() {
            let dt = self.schema.field(key_count + 2 * i).data_type();
            fields.push(Arc::new(Field::new(format!("arg_{i}"), dt.clone(), true)));
        }
        let schema = Arc::new(Schema::new(fields));
        let mut keys = self.spec.levels[0]
            .keys
            .iter()
            .map(|&i| schema.field(i).clone())
            .collect::<Vec<_>>();
        keys.extend(
            schema.fields()[key_count..]
                .iter()
                .map(|f| f.as_ref().clone()),
        );
        let raw = Arc::new(Schema::new(keys));
        let tail = std::mem::replace(
            &mut self.input,
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&raw),
                stream::empty(),
            )),
        );
        let prefix = self.pending.pop();
        let reservation = self.reservation.split(self.reservation.size());
        let state_schema = Arc::clone(&self.schema);
        let spec = Arc::clone(&self.spec);
        let limit = self.batch_size;
        let source_schema = Arc::clone(&raw);
        let prefix_stream =
            stream::try_unfold((prefix, reservation), move |(mut prefix, reservation)| {
                let spec = Arc::clone(&spec);
                let state_schema = Arc::clone(&state_schema);
                let source_schema = Arc::clone(&source_schema);
                async move {
                    let Some(p) = prefix.as_mut() else {
                        return Ok(None);
                    };
                    let b = p.take(&spec.levels[0], &state_schema, limit).await?;
                    let mut cols: Vec<_> = spec.levels[0]
                        .keys
                        .iter()
                        .map(|&k| Arc::clone(b.column(k)))
                        .collect();
                    for pair in b.columns()[key_count..].as_chunks::<2>().0 {
                        cols.push(nullif(pair[0].as_ref(), pair[1].as_boolean())?);
                    }
                    if p.position == p.groups {
                        prefix = None;
                        reservation.free();
                    } else {
                        reservation.try_resize(p.size)?;
                    }
                    Ok(Some((
                        RecordBatch::try_new(source_schema, cols)?,
                        (prefix, reservation),
                    )))
                }
            });
        let spec = Arc::clone(&self.spec);
        let source_schema = Arc::clone(&raw);
        // The prefix has already been counted. The suffix starts with the
        // triggering batch only when it has not yet entered the leaf table.
        let inputs = self.inputs.clone();
        let deferred = self.deferred;
        let encoded = self.deferred_rows.clone();
        let decoded = self.decoded_rows.clone();
        let tail = tail.inspect_ok(move |b| {
            inputs.add(b.num_rows());
            if deferred {
                encoded.add(b.num_rows());
            }
        });
        // The triggering batch has already been counted. Keep the grant
        // through Expand's last use of each decoded slice.
        let scratch = self.reservation.new_empty();
        let suffix = stream::try_unfold(
            (batch, tail, scratch, limit),
            move |(mut pending, mut tail, scratch, mut step)| {
                let spec = Arc::clone(&spec);
                let schema = Arc::clone(&source_schema);
                let decoded = decoded.clone();
                async move {
                    scratch.free();
                    if pending.is_none() {
                        pending = tail.try_next().await?;
                        step = limit;
                    }
                    let Some(b) = pending else { return Ok(None) };
                    let mut slice = b;
                    let mut rest = None;
                    if deferred {
                        step = step.min(slice.num_rows());
                        while !deferred::admit(&slice.slice(0, step), &spec.sources, &scratch)? {
                            step /= 2;
                        }
                        if step < slice.num_rows() {
                            rest = Some(slice.slice(step, slice.num_rows() - step));
                            slice = slice.slice(0, step);
                        }
                        decoded.add(step);
                    }
                    let mut cols: Vec<_> = spec
                        .sources
                        .iter()
                        .map(|&i| deferred::materialize(slice.column(i)))
                        .collect::<Result<Vec<_>>>()?;
                    for (&i, &p) in spec.arguments.iter().zip(&spec.precisions) {
                        let a = decimal(slice.column(i))?;
                        cols.push(Arc::new(a.clone().with_precision_and_scale(p, a.scale())?));
                    }
                    Ok(Some((
                        RecordBatch::try_new(schema, cols)?,
                        (rest, tail, scratch, step),
                    )))
                }
            },
        );
        let input = Arc::new(Once {
            schema: Arc::clone(&raw),
            stream: Mutex::new(Some(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&raw),
                prefix_stream.chain(suffix),
            )))),
        });
        let source =
            StreamingTableExec::try_new(Arc::clone(&raw), vec![input], None, [], false, None)?;
        let column = |s: &SchemaRef, i: usize| {
            Arc::new(Column::new(s.field(i).name(), i)) as Arc<dyn PhysicalExpr>
        };
        let mut projections = Vec::new();
        for level in &self.spec.levels {
            let mut projection = Vec::new();
            for k in 0..key_count {
                if let Some((_, value)) = level.constants.iter().find(|(i, _)| *i == k) {
                    projection.push(Arc::new(Literal::new(value.clone())) as Arc<dyn PhysicalExpr>);
                } else {
                    let Ok(i) = self.spec.levels[0].keys.binary_search(&k) else {
                        return internal_err!("Missing key in finest grouping set");
                    };
                    projection.push(column(&raw, i));
                }
            }
            projection.extend((key_count - 1..raw.fields().len()).map(|i| column(&raw, i)));
            projections.push(projection);
        }
        let expanded = ExpandExec::new(projections, Arc::new(source), Arc::clone(&schema));
        let group = PhysicalGroupBy::new_single(
            (0..key_count)
                .map(|i| (column(&schema, i), schema.field(i).name().clone()))
                .collect(),
        );
        let sums = self
            .sums
            .iter()
            .enumerate()
            .map(|(i, a)| {
                AggregateExprBuilder::new(
                    Arc::new(a.fun().clone()),
                    vec![column(&schema, key_count + i)],
                )
                .schema(Arc::clone(&schema))
                .alias(a.name())
                .build()
                .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let plan = AggregateExec::try_new(
            AggregateMode::Partial,
            group,
            sums,
            vec![None; self.sums.len()],
            Arc::new(expanded),
            schema,
        )?;
        plan.execute(0, Arc::clone(&self.ctx))
    }
}

fn decimal(col: &ArrayRef) -> Result<&Decimal128Array> {
    col.as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| {
            datafusion::common::DataFusionError::Internal("rollup expected decimal128".into())
        })
}

struct Once {
    schema: SchemaRef,
    stream: Mutex<Option<SendableRecordBatchStream>>,
}
impl std::fmt::Debug for Once {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        f.write_str("RollupOrderedInput")
    }
}
impl PartitionStream for Once {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.stream.lock().take().unwrap_or_else(|| {
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream::once(async { internal_err!("Cannot consume rollup input twice") }),
            ))
        })
    }
}
