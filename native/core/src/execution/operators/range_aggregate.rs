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

//! Aggregate a fixed number of integer ranges without splitting a range across partials.

use std::{fmt::Formatter, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    },
    buffer::NullBuffer,
    compute::{filter, filter_record_batch, kernels::cmp::eq, sum},
    datatypes::{DataType, Float64Type, Int32Type},
};
use datafusion::{
    common::{internal_err, tree_node::TreeNodeRecursion, Result},
    execution::{memory_pool::MemoryConsumer, TaskContext},
    functions_aggregate::count::Count,
    logical_expr::ColumnarValue,
    physical_expr::{aggregate::AggregateFunctionExpr, EquivalenceProperties, PhysicalExpr},
    physical_plan::{
        aggregates::{AggregateExec, AggregateMode},
        apply_expression_roots,
        execution_plan::{Boundedness, EmissionType},
        metrics::{
            BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet, RecordOutput,
        },
        stream::RecordBatchStreamAdapter,
        DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
        PlanProperties, SendableRecordBatchStream,
    },
};
use datafusion_comet_spark_expr::Avg;
use futures::TryStreamExt;

/// DataFusion's grouped partial emits and clears its hash table when memory runs low.
/// Adding separately rounded AVG states can then disagree with the original scalar AVG.
/// Here the planner has already assigned dense range IDs. Use them directly as group
/// indices and hold the bounded numeric buffers until the end of the input partition.
#[derive(Debug, Clone)]
pub(crate) struct RangeAggregateExec {
    input: Arc<dyn ExecutionPlan>,
    key: Arc<dyn PhysicalExpr>,
    aggregates: Vec<Arc<AggregateFunctionExpr>>,
    ranges: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl RangeAggregateExec {
    pub(crate) fn try_new(aggregate: AggregateExec, ranges: usize) -> Result<Self> {
        let [(key, _)] = aggregate.group_expr().expr() else {
            return internal_err!("Expected a single range ID");
        };
        let schema = aggregate.schema();
        // Match the bound on the expanded numeric states in DisjointRangeAggregate.
        let width = schema.fields().len() - 1;
        if *aggregate.mode() != AggregateMode::Partial
            || schema.field(0).data_type() != &DataType::Int32
            || aggregate.filter_expr().iter().any(Option::is_some)
            || ranges < 2
            || width.saturating_mul(ranges).saturating_mul(ranges) > (1 << 17)
            || aggregate.aggr_expr().iter().any(|a| {
                let function = a.fun().inner();
                !(function.is::<Avg>() || function.is::<Count>()) || a.is_distinct()
            })
        {
            return internal_err!("Invalid partial aggregate for {ranges} ranges");
        }
        let input = Arc::clone(aggregate.input());
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            key: Arc::clone(key),
            aggregates: aggregate.aggr_expr().to_vec(),
            ranges,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for RangeAggregateExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "CometRangeAggregateExec: ranges={}", self.ranges)
    }
}

impl ExecutionPlan for RangeAggregateExec {
    fn name(&self) -> &str {
        "CometRangeAggregateExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let values = self.aggregates.iter().flat_map(|a| a.expressions());
        apply_expression_roots(std::iter::once(Arc::clone(&self.key)).chain(values), f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.as_slice() else {
            return internal_err!("Range aggregate requires one child");
        };
        let partitions = input.output_partitioning().partition_count();
        let properties = self
            .properties
            .as_ref()
            .clone()
            .with_partitioning(Partitioning::UnknownPartitioning(partitions));
        Ok(Arc::new(Self {
            input: Arc::clone(input),
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
            ..self.as_ref().clone()
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut input = self.input.execute(partition, Arc::clone(&context))?;
        let reservation = MemoryConsumer::new(self.name()).register(context.memory_pool());
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let peak_mem_used =
            MetricBuilder::new(&self.metrics).peak_memory_usage("peak_mem_used", partition);
        let ranges = self.ranges;
        let key = Arc::clone(&self.key);
        let aggregates = self.aggregates.clone();
        let schema = self.schema();
        let stream = futures::stream::once(async move {
            // One presence flag and fixed numeric state per range. COUNT holds one
            // count. AVG also holds the running sum and a subtotal for this batch.
            let slots: usize = aggregates
                .iter()
                .map(|a| if a.fun().inner().is::<Avg>() { 3 } else { 1 })
                .sum();
            reservation.try_resize(ranges * (1 + slots * size_of::<i64>()))?;
            peak_mem_used.set_max(reservation.size());
            let mut seen = vec![false; ranges];
            let mut states: Vec<_> = aggregates
                .iter()
                .map(|a| {
                    let avg = a
                        .fun()
                        .inner()
                        .is::<Avg>()
                        .then(|| (vec![0.0; ranges], vec![0.0; ranges]));
                    (a.expressions(), vec![0_i64; ranges], avg)
                })
                .collect();
            while let Some(batch) = input.try_next().await? {
                let _timer = metrics.elapsed_compute().timer();
                let rows = batch.num_rows();
                let ids = key.evaluate(&batch)?.into_array(rows)?;
                let ids = ids.as_primitive::<Int32Type>();
                if ids.null_count() != 0 {
                    return internal_err!("Null range ID");
                }
                for &id in ids.values() {
                    let index = id as usize;
                    if index >= ranges {
                        return internal_err!("Range ID {id} outside 0..{ranges}");
                    }
                    seen[index] = true;
                }
                for (args, counts, avg) in &mut states {
                    if let Some((sums, subtotals)) = avg {
                        let values = args[0].evaluate(&batch)?.into_array(rows)?;
                        update_avg(
                            ids,
                            values.as_primitive::<Float64Type>(),
                            counts,
                            sums,
                            subtotals,
                        )?;
                    } else {
                        update_count(ids, &batch, args, counts)?;
                    }
                }
            }

            let _timer = metrics.elapsed_compute().timer();
            if !seen.iter().any(|&v| v) {
                return Ok(RecordBatch::new_empty(schema).record_output(&metrics));
            }
            let mut columns: Vec<ArrayRef> =
                vec![Arc::new(Int32Array::from_iter_values(0..ranges as i32))];
            for (_, counts, avg) in states {
                if let Some((sums, _)) = avg {
                    columns.push(Arc::new(Float64Array::from(sums)));
                }
                columns.push(Arc::new(Int64Array::from(counts)));
            }
            let batch = RecordBatch::try_new(schema, columns)?;
            let output = filter_record_batch(&batch, &BooleanArray::from(seen))?;
            Ok(output.record_output(&metrics))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

fn update_count(
    ids: &Int32Array,
    batch: &RecordBatch,
    args: &[Arc<dyn PhysicalExpr>],
    counts: &mut [i64],
) -> Result<()> {
    // As in DataFusion COUNT, a row contributes when all arguments are logically
    // non-null, including dictionary values. COUNT(*) is a non-null constant.
    let mut nulls = None;
    for arg in args {
        match arg.evaluate(batch)? {
            ColumnarValue::Scalar(value) if value.is_null() => return Ok(()),
            ColumnarValue::Scalar(_) => (),
            ColumnarValue::Array(values) => {
                nulls = NullBuffer::union(nulls.as_ref(), values.logical_nulls().as_ref());
            }
        }
    }
    for (row, &id) in ids.values().iter().enumerate() {
        if nulls.as_ref().is_none_or(|n| n.is_valid(row)) {
            counts[id as usize] += 1;
        }
    }
    Ok(())
}

fn update_avg(
    ids: &Int32Array,
    values: &Float64Array,
    counts: &mut [i64],
    sums: &mut [f64],
    subtotals: &mut [f64],
) -> Result<()> {
    // The scalar AVG adds one subtotal per batch. For at most 2^22 inputs of
    // magnitude <= 2^31, every intermediate subtotal is exact in Double.
    if values.len() <= (1 << 22) {
        subtotals.fill(0.0);
        for (&id, value) in ids.values().iter().zip(values) {
            if let Some(value) = value {
                let group = id as usize;
                counts[group] += 1;
                subtotals[group] += value;
            }
        }
        for (sum, subtotal) in sums.iter_mut().zip(subtotals) {
            *sum += *subtotal;
        }
    } else {
        // A cached input can deliver a larger batch than the configured target.
        // Match the scalar path's Arrow reduction order for each filtered range.
        for (group, sum_so_far) in sums.iter_mut().enumerate() {
            let mask = eq(ids, &Int32Array::new_scalar(group as i32))?;
            let selected = filter(values, &mask)?;
            let selected = selected.as_primitive::<Float64Type>();
            counts[group] += (selected.len() - selected.null_count()) as i64;
            *sum_so_far += sum(selected).unwrap_or_default();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Int64Type, Schema};
    use datafusion::{
        common::utils::memory::get_record_batch_memory_size,
        datasource::memory::MemorySourceConfig,
        execution::{memory_pool::GreedyMemoryPool, runtime_env::RuntimeEnvBuilder},
        logical_expr::AggregateUDF,
        physical_expr::{aggregate::AggregateExprBuilder, expressions::col},
        physical_plan::{aggregates::PhysicalGroupBy, collect},
    };

    fn input_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Float64, false),
        ]))
    }

    fn partial_avg(schema: Arc<Schema>, batches: Vec<RecordBatch>) -> Result<AggregateExec> {
        let input = MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&schema), None)?;
        let avg = Avg::new("avg", DataType::Float64);
        let expression = AggregateExprBuilder::new(
            Arc::new(AggregateUDF::new_from_impl(avg)),
            vec![col("v", &schema)?],
        )
        .schema(Arc::clone(&schema))
        .alias("avg")
        .build()?;
        AggregateExec::try_new(
            AggregateMode::Partial,
            PhysicalGroupBy::new_single(vec![(col("id", &schema)?, "id".into())]),
            vec![Arc::new(expression)],
            vec![None],
            input,
            schema,
        )
    }

    #[tokio::test]
    async fn reports_output_and_peak_reservation() -> Result<()> {
        let batch = RecordBatch::try_new(
            input_schema(),
            vec![
                Arc::new(Int32Array::from(vec![0, 1])),
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
            ],
        )?;
        for (batches, rows) in [(vec![], 0), (vec![batch], 2)] {
            let aggregate = partial_avg(input_schema(), batches)?;
            let ranges: Arc<dyn ExecutionPlan> =
                Arc::new(RangeAggregateExec::try_new(aggregate, 2)?);
            let output = collect(Arc::clone(&ranges), Arc::new(TaskContext::default())).await?;
            assert_eq!(output.len(), 1);
            let metrics = ranges.metrics().unwrap();
            let value = |name: &str| {
                metrics
                    .iter()
                    .find(|m| m.value().name() == name)
                    .unwrap()
                    .value()
                    .as_usize()
            };
            assert_eq!(value("output_rows"), rows);
            assert_eq!(value("output_batches"), 1);
            assert_eq!(
                value("output_bytes"),
                get_record_batch_memory_size(&output[0])
            );
            // Each range reserves a presence flag, a count, a sum and a batch subtotal.
            assert_eq!(value("peak_mem_used"), 2 * (1 + 3 * 8));
        }
        Ok(())
    }

    #[test]
    fn oversized_batch_matches_filtered_arrow_sum() -> Result<()> {
        // Once the subtotal reaches -2^53, adding the two -1s sequentially loses
        // both. The scalar AVG uses Arrow's reduction across multiple lanes.
        let n = 1 << 22;
        let mut values = vec![f64::from(i32::MIN); n];
        values.extend([-1.0, -1.0, 17.0]);
        let values = Float64Array::from(values);
        let mut ids = vec![0; n + 2];
        ids.push(1);
        let mut counts = [0; 2];
        let mut sums = [0.0; 2];
        update_avg(
            &Int32Array::from(ids),
            &values,
            &mut counts,
            &mut sums,
            &mut [0.0; 2],
        )?;
        assert_eq!(sums, [sum(&values.slice(0, n + 2)).unwrap(), 17.0]);
        assert_eq!(counts, [n as i64 + 2, 1]);
        Ok(())
    }

    #[tokio::test]
    async fn preserves_avg_under_memory_pressure() -> Result<()> {
        // These are the values after the AVG input cast. All fit in an INT. Build
        // exactly 2^53 in range zero, introduce the other ranges, add one and cancel
        // the large sum. The filtered scalar AVG rounds away the one.
        const ROWS: usize = 4096;
        const RANGES: usize = 256;
        const REPEATS: usize = (1 << 23) / ROWS;
        let schema = input_schema();
        let batch = |ids: Vec<i32>, values: Vec<f64>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Float64Array::from(values)),
                ],
            )
        };
        let large = f64::from(1 << 30);
        let mut batches = vec![batch(vec![0; ROWS], vec![large; ROWS])?; REPEATS];
        batches.push(batch((0..RANGES as i32).collect(), vec![0.0; RANGES])?);
        batches.push(batch(vec![0], vec![1.0])?);
        batches.extend(vec![batch(vec![0; ROWS], vec![-large; ROWS])?; REPEATS]);
        let aggregate = partial_avg(schema, batches)?;

        // The ordinary partial needs 32 KiB for row indices. Its hash table no
        // longer fits when the other ranges arrive. The fixed arrays need < 7 KiB.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(40 * 1024)))
            .build_arc()?;
        let ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let split = collect(Arc::new(aggregate.clone()), Arc::clone(&ctx)).await?;
        let sums = |batches: &[RecordBatch]| {
            let mut sums = vec![];
            for batch in batches {
                let ids = batch.column(0).as_primitive::<Int32Type>();
                let values = batch.column(1).as_primitive::<Float64Type>();
                for i in 0..batch.num_rows() {
                    if ids.value(i) == 0 {
                        sums.push(values.value(i));
                    }
                }
            }
            sums
        };
        let large_sum = (1_i64 << 53) as f64;
        assert_eq!(sums(&split), vec![large_sum, 1.0 - large_sum]);
        assert_eq!(sums(&split).iter().sum::<f64>(), 1.0);

        let ranges = RangeAggregateExec::try_new(aggregate, RANGES)?;
        let output = collect(Arc::new(ranges), Arc::clone(&ctx)).await?;
        assert_eq!(sums(&output), vec![0.0]);
        assert_eq!(output[0].num_rows(), RANGES);
        let counts = output[0].column(2).as_primitive::<Int64Type>();
        assert_eq!(counts.value(0), (1 << 24) + 2);
        assert_eq!(ctx.memory_pool().reserved(), 0);
        Ok(())
    }
}
