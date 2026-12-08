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

//! Compares `CometPartitionedAggregateExec` with DataFusion's `AggregateExec` on time, on the peak memory
//! each reserves from the pool, and on the peak heap the process actually allocates.
//!
//! `cargo bench -p datafusion-comet-operators --bench aggregate [-- filter]`

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Result;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
    UnboundedMemoryPool,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::AggregateUDF;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::SessionConfig;
use datafusion_comet_operators::{CometPartitionedAggregateConfig, CometPartitionedAggregateExec};
use datafusion_comet_spark_expr::{Avg, EvalMode, SumInteger};

struct CountingAlloc;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            if new_size > layout.size() {
                let live = LIVE.fetch_add(new_size - layout.size(), Ordering::Relaxed) + new_size
                    - layout.size();
                PEAK.fetch_max(live, Ordering::Relaxed);
            } else {
                LIVE.fetch_sub(layout.size() - new_size, Ordering::Relaxed);
            }
        }
        p
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

/// A pool that records the most it ever had reserved.
#[derive(Debug)]
struct PeakPool {
    inner: Arc<dyn MemoryPool>,
    peak: AtomicUsize,
}

impl PeakPool {
    fn note(&self) {
        self.peak
            .fetch_max(self.inner.reserved(), Ordering::Relaxed);
    }
}

impl std::fmt::Display for PeakPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PeakPool")
    }
}

impl MemoryPool for PeakPool {
    fn name(&self) -> &str {
        "PeakPool"
    }
    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer)
    }
    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer)
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.note();
    }
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink)
    }
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.inner.try_grow(reservation, additional)?;
        self.note();
        Ok(())
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[derive(Clone, Copy, Debug)]
enum KeyShape {
    /// One `Int64` key.
    Long,
    /// An `Int32` and a `Utf8` key.
    IntString,
}

struct Shape {
    name: &'static str,
    rows: usize,
    groups: u64,
    keys: KeyShape,
}

fn input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("k2", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
    ]))
}

fn input(shape: &Shape, batch_size: usize) -> Vec<RecordBatch> {
    let mut state = 42u64;
    let mut next = move || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 33
    };
    let mut out = vec![];
    let mut done = 0;
    while done < shape.rows {
        let n = batch_size.min(shape.rows - done);
        let keys: Vec<u64> = (0..n).map(|_| next() % shape.groups).collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(keys.iter().map(|&g| g as i64))),
            Arc::new(Int32Array::from_iter_values(
                keys.iter().map(|&g| (g % 8) as i32),
            )),
            Arc::new(StringArray::from_iter_values(
                keys.iter().map(|&g| format!("customer#{:012}", g / 8)),
            )),
            Arc::new(Int64Array::from_iter_values(
                (0..n).map(|_| (next() % 100_000) as i64),
            )),
            Arc::new(Float64Array::from_iter_values(
                (0..n).map(|_| (next() % 100_000) as f64 / 100.0),
            )),
        ];
        out.push(RecordBatch::try_new(input_schema(), columns).unwrap());
        done += n;
    }
    out
}

fn col(name: &str, schema: &Schema) -> Arc<dyn PhysicalExpr> {
    Arc::new(Column::new_with_schema(name, schema).unwrap())
}

fn aggregates(schema: &SchemaRef) -> Vec<Arc<AggregateFunctionExpr>> {
    let build = |udaf: Arc<AggregateUDF>, arg: &str, alias: &str| {
        Arc::new(
            AggregateExprBuilder::new(udaf, vec![col(arg, schema)])
                .schema(Arc::clone(schema))
                .alias(alias)
                .build()
                .unwrap(),
        )
    };
    let sum_int = Arc::new(AggregateUDF::new_from_impl(
        SumInteger::try_new(DataType::Int64, EvalMode::Legacy).unwrap(),
    ));
    let avg = Arc::new(AggregateUDF::new_from_impl(Avg::new(
        "avg",
        DataType::Float64,
    )));
    vec![
        build(count_udaf(), "v", "count"),
        build(sum_int, "v", "sum_v"),
        build(sum_udaf(), "f", "sum_f"),
        build(avg, "f", "avg_f"),
        build(min_udaf(), "v", "min_v"),
        build(max_udaf(), "f", "max_f"),
    ]
}

fn key_names(keys: KeyShape) -> &'static [&'static str] {
    match keys {
        KeyShape::Long => &["k"],
        KeyShape::IntString => &["k2", "s"],
    }
}

fn group_by(keys: KeyShape, schema: &Schema) -> PhysicalGroupBy {
    PhysicalGroupBy::new_single(
        key_names(keys)
            .iter()
            .map(|k| (col(k, schema), k.to_string()))
            .collect(),
    )
}

#[derive(Clone, Copy, PartialEq)]
enum Impl {
    DataFusion,
    Comet,
}

fn wrap(agg: AggregateExec, which: Impl) -> Arc<dyn ExecutionPlan> {
    match which {
        Impl::DataFusion => Arc::new(agg),
        Impl::Comet => Arc::new(
            CometPartitionedAggregateExec::try_from_aggregate(
                &agg,
                CometPartitionedAggregateConfig::default(),
            )
            .unwrap()
            .unwrap(),
        ),
    }
}

fn partial_plan(batches: Vec<RecordBatch>, keys: KeyShape, which: Impl) -> Arc<dyn ExecutionPlan> {
    let schema = input_schema();
    let source = MemorySourceConfig::try_new_exec(&[batches], Arc::clone(&schema), None).unwrap();
    let aggr = aggregates(&schema);
    let agg = AggregateExec::try_new(
        AggregateMode::Partial,
        group_by(keys, &schema),
        aggr.clone(),
        vec![None; aggr.len()],
        source,
        schema,
    )
    .unwrap();
    wrap(agg, which)
}

fn final_plan(
    states: Vec<RecordBatch>,
    state_schema: SchemaRef,
    keys: KeyShape,
    which: Impl,
) -> Arc<dyn ExecutionPlan> {
    let schema = input_schema();
    let source =
        MemorySourceConfig::try_new_exec(&[states], Arc::clone(&state_schema), None).unwrap();
    let aggr = aggregates(&schema);
    let agg = AggregateExec::try_new(
        AggregateMode::Final,
        group_by(keys, &state_schema),
        aggr.clone(),
        vec![None; aggr.len()],
        source,
        schema,
    )
    .unwrap();
    wrap(agg, which)
}

struct Outcome {
    time: Duration,
    reserved_peak: usize,
    heap_peak: usize,
    rows: usize,
    error: Option<String>,
}

fn run(plan: Arc<dyn ExecutionPlan>, limit: Option<usize>, batch_size: usize) -> Outcome {
    let inner: Arc<dyn MemoryPool> = match limit {
        Some(limit) => Arc::new(GreedyMemoryPool::new(limit)),
        None => Arc::new(UnboundedMemoryPool::default()),
    };
    let pool = Arc::new(PeakPool {
        inner,
        peak: AtomicUsize::new(0),
    });
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
        .build_arc()
        .unwrap();
    let ctx = Arc::new(
        TaskContext::default()
            .with_session_config(session_config(batch_size))
            .with_runtime(runtime),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let start = Instant::now();
    // Count output rows without holding the output, as a downstream operator would.
    let result = rt.block_on(async {
        use futures::StreamExt;
        let mut stream = plan.execute(0, ctx)?;
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch?.num_rows();
        }
        Ok::<_, datafusion::common::DataFusionError>(rows)
    });
    let time = start.elapsed();
    let heap_peak = PEAK.load(Ordering::Relaxed).saturating_sub(base);
    let reserved_peak = pool.peak.load(Ordering::Relaxed);
    match result {
        Ok(rows) => Outcome {
            time,
            reserved_peak,
            heap_peak,
            rows,
            error: None,
        },
        Err(e) => Outcome {
            time,
            reserved_peak,
            heap_peak,
            rows: 0,
            error: Some(e.to_string().lines().next().unwrap_or("").to_string()),
        },
    }
}

/// Comet's session settings that matter here: no skipping of partial aggregation.
fn session_config(batch_size: usize) -> SessionConfig {
    let mut config = SessionConfig::new().with_batch_size(batch_size);
    config
        .options_mut()
        .execution
        .skip_partial_aggregation_probe_ratio_threshold = 1.1;
    config
}

fn mib(bytes: usize) -> String {
    format!("{:.1}", bytes as f64 / (1 << 20) as f64)
}

fn report(stage: &str, shape: &Shape, limit: Option<usize>, which: Impl, outcomes: &[Outcome]) {
    let name = match which {
        Impl::DataFusion => "datafusion",
        Impl::Comet => "comet",
    };
    let limit = limit.map_or("none".to_string(), mib);
    if let Some(failed) = outcomes.iter().find(|o| o.error.is_some()) {
        println!(
            "{stage:8} {:28} {limit:>7} {name:10} FAILED: {}",
            shape.name,
            failed.error.as_ref().unwrap()
        );
        return;
    }
    let best = outcomes.iter().map(|o| o.time).min().unwrap();
    let reserved = outcomes.iter().map(|o| o.reserved_peak).max().unwrap();
    let heap = outcomes.iter().map(|o| o.heap_peak).max().unwrap();
    println!(
        "{stage:8} {:28} {limit:>7} {name:10} {:>9.1} ms  reserved {:>7} MiB  heap {:>7} MiB  rows {}",
        shape.name,
        best.as_secs_f64() * 1000.0,
        mib(reserved),
        mib(heap),
        outcomes[0].rows
    );
}

fn main() {
    let filter = std::env::args()
        .skip(1)
        .find(|a| !a.starts_with('-'))
        .unwrap_or_default();
    let iterations: usize = std::env::var("AGG_BENCH_ITERATIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);
    let batch_size = 8192;
    let shapes = [
        Shape {
            name: "long/1K groups/10M rows",
            rows: 10_000_000,
            groups: 1_000,
            keys: KeyShape::Long,
        },
        Shape {
            name: "long/2M groups/10M rows",
            rows: 10_000_000,
            groups: 2_000_000,
            keys: KeyShape::Long,
        },
        Shape {
            name: "long/8M groups/10M rows",
            rows: 10_000_000,
            groups: 10_000_000,
            keys: KeyShape::Long,
        },
        Shape {
            name: "int+str/2M groups/10M rows",
            rows: 10_000_000,
            groups: 2_000_000,
            keys: KeyShape::IntString,
        },
    ];
    println!(
        "stage    shape                        limit   impl       time         reserved peak          heap peak"
    );
    for shape in &shapes {
        if !shape.name.contains(&filter) {
            continue;
        }
        let batches = input(shape, batch_size);

        // Partial stage over raw rows, unlimited and with a limit that forces early emission.
        for limit in [None, Some(32 << 20)]
            .into_iter()
            .filter(|_| std::env::var("AGG_BENCH_FINAL_ONLY").is_err())
        {
            for which in [Impl::DataFusion, Impl::Comet] {
                let outcomes: Vec<Outcome> = (0..iterations)
                    .map(|_| {
                        run(
                            partial_plan(batches.clone(), shape.keys, which),
                            limit,
                            batch_size,
                        )
                    })
                    .collect();
                report("partial", shape, limit, which, &outcomes);
            }
        }

        // Final stage over what 16 map tasks' unlimited partial aggregates emit, the way a
        // shuffle delivers them, so every group arrives once from each task that saw it.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let tasks = 16;
        let per_task = batches.len().div_ceil(tasks);
        let mut states = vec![];
        let mut state_schema = None;
        for chunk in batches.chunks(per_task) {
            let partial = partial_plan(chunk.to_vec(), shape.keys, Impl::DataFusion);
            state_schema = Some(partial.schema());
            let ctx =
                Arc::new(TaskContext::default().with_session_config(session_config(batch_size)));
            states.extend(rt.block_on(collect(partial, ctx)).unwrap());
        }
        let state_schema = state_schema.unwrap();
        println!(
            "final input: {} state rows",
            states.iter().map(|b| b.num_rows()).sum::<usize>()
        );
        drop(batches);
        let final_limits: Vec<Option<usize>> = match std::env::var("AGG_BENCH_FINAL_LIMITS_MIB") {
            Ok(v) => v
                .split(',')
                .map(|l| l.parse::<usize>().ok().map(|m| m << 20))
                .collect(),
            Err(_) => vec![None, Some(256 << 20), Some(64 << 20), Some(16 << 20)],
        };
        for limit in final_limits {
            for which in [Impl::DataFusion, Impl::Comet] {
                let outcomes: Vec<Outcome> = (0..iterations)
                    .map(|_| {
                        run(
                            final_plan(
                                states.clone(),
                                Arc::clone(&state_schema),
                                shape.keys,
                                which,
                            ),
                            limit,
                            batch_size,
                        )
                    })
                    .collect();
                report("final", shape, limit, which, &outcomes);
            }
        }
    }
}
