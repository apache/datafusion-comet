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

use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;

use arrow::array::{Array, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{concat_batches, SortOptions};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::row::{RowConverter, SortField};
use arrow::util::display::array_value_to_string;
use datafusion::common::{JoinSide, JoinType, NullEquality, Result, ScalarValue};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{LexOrdering, PhysicalExprRef, PhysicalSortExpr};
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::{collect, ExecutionPlan};
use datafusion::prelude::{SessionConfig, SessionContext};

use super::CometSortMergeJoinExec;

const JOIN_TYPES: [JoinType; 6] = [
    JoinType::Inner,
    JoinType::Left,
    JoinType::Right,
    JoinType::Full,
    JoinType::LeftSemi,
    JoinType::LeftAnti,
];

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn schema(prefix: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(format!("{prefix}_k1"), DataType::Int32, true),
        Field::new(format!("{prefix}_k2"), DataType::Utf8, true),
        Field::new(format!("{prefix}_v"), DataType::Int64, false),
    ]))
}

/// Rows sorted on the key columns `key_cols` (indices into (k1, k2)) ascending, nulls first,
/// split into batches of random sizes.
fn side_sorted_on(
    rng: &mut Rng,
    prefix: &str,
    rows: usize,
    distinct: u64,
    null_pct: u64,
    max_batch: usize,
    key_cols: &[usize],
) -> Vec<RecordBatch> {
    let mut data: Vec<(Option<i32>, Option<String>, i64)> = (0..rows)
        .map(|i| {
            let k1 = (rng.below(100) >= null_pct).then(|| rng.below(distinct) as i32);
            let k2 = (rng.below(100) >= null_pct / 2).then(|| format!("s{}", rng.below(3)));
            (k1, k2, i as i64)
        })
        .collect();
    if key_cols == [1] {
        data.sort_by(|a, b| a.1.cmp(&b.1));
    } else {
        data.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    }
    let schema = schema(prefix);
    let mut batches = vec![];
    let mut start = 0;
    while start < data.len() {
        let len = (1 + rng.below(max_batch as u64) as usize).min(data.len() - start);
        let chunk = &data[start..start + len];
        batches.push(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(chunk.iter().map(|r| r.0).collect::<Int32Array>()),
                    Arc::new(chunk.iter().map(|r| r.1.clone()).collect::<StringArray>()),
                    Arc::new(chunk.iter().map(|r| r.2).collect::<Int64Array>()),
                ],
            )
            .unwrap(),
        );
        start += len;
        // An empty batch now and then.
        if rng.below(10) == 0 {
            batches.push(RecordBatch::new_empty(Arc::clone(&schema)));
        }
    }
    batches
}

fn side(
    rng: &mut Rng,
    prefix: &str,
    rows: usize,
    distinct: u64,
    null_pct: u64,
    max_batch: usize,
) -> Vec<RecordBatch> {
    side_sorted_on(rng, prefix, rows, distinct, null_pct, max_batch, &[0, 1])
}

fn source(batches: Vec<RecordBatch>, schema: SchemaRef) -> Arc<dyn ExecutionPlan> {
    MemorySourceConfig::try_new_exec(&[batches], schema, None).unwrap()
}

fn keys(n: usize) -> Vec<(PhysicalExprRef, PhysicalExprRef)> {
    key_columns(&(0..n).collect::<Vec<_>>())
}

fn key_columns(cols: &[usize]) -> Vec<(PhysicalExprRef, PhysicalExprRef)> {
    cols.iter()
        .map(|&i| {
            let l: PhysicalExprRef = Arc::new(Column::new(&format!("l_k{}", i + 1), i));
            let r: PhysicalExprRef = Arc::new(Column::new(&format!("r_k{}", i + 1), i));
            (l, r)
        })
        .collect()
}

fn sorted_rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut rows = vec![];
    for b in batches {
        for i in 0..b.num_rows() {
            rows.push(
                b.columns()
                    .iter()
                    .map(|c| {
                        if c.is_null(i) {
                            "NULL".to_string()
                        } else {
                            array_value_to_string(c, i).unwrap()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    rows.sort();
    rows
}

fn context(
    batch_size: usize,
    pool: Option<Arc<dyn MemoryPool>>,
) -> Arc<datafusion::execution::TaskContext> {
    let mut runtime = RuntimeEnvBuilder::new();
    if let Some(pool) = pool {
        runtime = runtime.with_memory_pool(pool);
    }
    let config = SessionConfig::new().with_batch_size(batch_size);
    SessionContext::new_with_config_rt(config, runtime.build_arc().unwrap()).task_ctx()
}

struct Case {
    left: Vec<RecordBatch>,
    right: Vec<RecordBatch>,
    num_keys: usize,
    /// Overrides the first `num_keys` columns as the join keys.
    key_cols: Option<Vec<usize>>,
}

impl Case {
    fn on(&self) -> Vec<(PhysicalExprRef, PhysicalExprRef)> {
        match &self.key_cols {
            Some(cols) => key_columns(cols),
            None => keys(self.num_keys),
        }
    }
}

async fn run_comet(
    case: &Case,
    join_type: JoinType,
    ctx: Arc<datafusion::execution::TaskContext>,
) -> Result<(Vec<RecordBatch>, Arc<CometSortMergeJoinExec>)> {
    let join = Arc::new(CometSortMergeJoinExec::try_new(
        source(case.left.clone(), schema("l")),
        source(case.right.clone(), schema("r")),
        case.on(),
        join_type,
        vec![SortOptions::default(); case.num_keys],
    )?);
    let out = collect(Arc::clone(&join) as _, ctx).await?;
    Ok((out, join))
}

async fn run_datafusion(case: &Case, join_type: JoinType) -> Result<Vec<RecordBatch>> {
    let join = Arc::new(SortMergeJoinExec::try_new(
        source(case.left.clone(), schema("l")),
        source(case.right.clone(), schema("r")),
        case.on(),
        None,
        join_type,
        vec![SortOptions::default(); case.num_keys],
        NullEquality::NullEqualsNothing,
    )?);
    collect(join, context(8192, None)).await
}

fn random_case(seed: u64) -> Case {
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let distinct = 1 + rng.below(40);
    let null_pct = rng.below(30);
    let max_batch = 1 + rng.below(20) as usize;
    let left_rows = rng.below(200) as usize;
    let right_rows = rng.below(200) as usize;
    // An integer key, a string key, or both: each takes a different key encoding.
    let key_cols = match rng.below(3) {
        0 => vec![0],
        1 => vec![1],
        _ => vec![0, 1],
    };
    Case {
        left: side_sorted_on(
            &mut rng, "l", left_rows, distinct, null_pct, max_batch, &key_cols,
        ),
        right: side_sorted_on(
            &mut rng, "r", right_rows, distinct, null_pct, max_batch, &key_cols,
        ),
        num_keys: key_cols.len(),
        key_cols: Some(key_cols),
    }
}

#[tokio::test]
async fn matches_datafusion_on_random_inputs() -> Result<()> {
    for seed in 0..150 {
        let case = random_case(seed);
        for join_type in JOIN_TYPES {
            for batch_size in [1, 3, 64, 8192] {
                let (actual, _) = run_comet(&case, join_type, context(batch_size, None)).await?;
                for b in &actual {
                    assert!(b.num_rows() <= batch_size, "batch over batch_size");
                }
                let expected = run_datafusion(&case, join_type).await?;
                assert_eq!(
                    sorted_rows(&actual),
                    sorted_rows(&expected),
                    "seed {seed} {join_type} batch_size {batch_size}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn empty_inputs() -> Result<()> {
    let mut rng = Rng(7);
    let some = side(&mut rng, "x", 50, 5, 10, 8);
    for (left, right) in [
        (vec![], some.clone()),
        (some.clone(), vec![]),
        (vec![], vec![]),
    ] {
        let case = Case {
            left: left
                .iter()
                .map(|b| RecordBatch::try_new(schema("l"), b.columns().to_vec()).unwrap())
                .collect(),
            right: right
                .iter()
                .map(|b| RecordBatch::try_new(schema("r"), b.columns().to_vec()).unwrap())
                .collect(),
            num_keys: 1,
            key_cols: None,
        };
        for join_type in JOIN_TYPES {
            let (actual, _) = run_comet(&case, join_type, context(16, None)).await?;
            let expected = run_datafusion(&case, join_type).await?;
            assert_eq!(sorted_rows(&actual), sorted_rows(&expected), "{join_type}");
        }
    }
    Ok(())
}

/// One key shared by many rows on both sides, in many batches: the group must spill under a
/// small pool and still produce every pair.
#[tokio::test]
async fn large_key_group_spills() -> Result<()> {
    let mut rng = Rng(42);
    let case = Case {
        left: side(&mut rng, "l", 40, 1, 0, 7),
        right: side(&mut rng, "r", 20000, 1, 0, 100),
        num_keys: 1,
        key_cols: None,
    };
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Full,
        JoinType::Right,
    ] {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 * 1024));
        let (actual, join) =
            run_comet(&case, join_type, context(1024, Some(Arc::clone(&pool)))).await?;
        let expected = run_datafusion(&case, join_type).await?;
        assert_eq!(sorted_rows(&actual), sorted_rows(&expected), "{join_type}");
        drop(actual);
        assert_eq!(pool.reserved(), 0, "{join_type}");
        let metrics = join.metrics().unwrap();
        let spills = metrics.spill_count().unwrap_or(0);
        if join_type == JoinType::Right {
            // The right side streams; the left group of 40 rows fits.
            continue;
        }
        assert!(spills > 0, "{join_type}: expected the key group to spill");
    }
    Ok(())
}

/// Random inputs with a large side and few keys, under pools small enough that key groups
/// spill: groups followed by other keys, outer joins with unmatched rows on both sides of a
/// spilled group, and right joins, whose buffered side is the left.
#[tokio::test]
async fn matches_datafusion_under_small_pools() -> Result<()> {
    let mut spilled = std::collections::HashSet::new();
    for seed in 0..12 {
        let mut rng = Rng(seed * 7919 + 1);
        let distinct = 2 + rng.below(4);
        let null_pct = rng.below(15);
        let large = 2000 + rng.below(2000) as usize;
        let small = 20 + rng.below(60) as usize;
        let (left_rows, right_rows) = if seed % 2 == 0 {
            (small, large)
        } else {
            (large, small)
        };
        let case = Case {
            left: side(&mut rng, "l", left_rows, distinct, null_pct, 200),
            right: side(&mut rng, "r", right_rows, distinct, null_pct, 200),
            num_keys: 1,
            key_cols: None,
        };
        for join_type in JOIN_TYPES {
            let expected = sorted_rows(&run_datafusion(&case, join_type).await?);
            for batch_size in [64, 1024] {
                let pools: [Arc<dyn MemoryPool>; 2] = [
                    Arc::new(FairSpillPool::new(64 * 1024)),
                    Arc::new(GreedyMemoryPool::new(64 * 1024)),
                ];
                for pool in pools {
                    let ctx = context(batch_size, Some(Arc::clone(&pool)));
                    let (actual, join) = run_comet(&case, join_type, ctx).await?;
                    assert_eq!(
                        sorted_rows(&actual),
                        expected,
                        "seed {seed} {join_type} batch_size {batch_size} {}",
                        pool.name()
                    );
                    drop(actual);
                    assert_eq!(pool.reserved(), 0, "seed {seed} {join_type}");
                    if join.metrics().unwrap().spill_count().unwrap_or(0) > 0 {
                        spilled.insert(join_type);
                    }
                }
            }
        }
    }
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
    ] {
        assert!(spilled.contains(&join_type), "no {join_type} join spilled");
    }
    Ok(())
}

/// The join's consumer can spill, so a fair pool limits it to its share rather than to the
/// whole pool. With another spillable consumer registered, a group that fits in the pool but not
/// in half of it must spill.
#[tokio::test]
async fn spills_at_its_share_of_a_fair_pool() -> Result<()> {
    let mut rng = Rng(42);
    let case = Case {
        left: side(&mut rng, "l", 40, 1, 0, 7),
        right: side(&mut rng, "r", 20000, 1, 0, 100),
        num_keys: 1,
        key_cols: None,
    };
    let (_, join) = run_comet(&case, JoinType::Inner, context(1024, None)).await?;
    let peak = join
        .metrics()
        .unwrap()
        .sum_by_name("peak_mem_used")
        .unwrap()
        .as_usize();
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(peak * 3 / 2));
    let _other = MemoryConsumer::new("other")
        .with_can_spill(true)
        .register(&pool);
    let (actual, join) = run_comet(
        &case,
        JoinType::Inner,
        context(1024, Some(Arc::clone(&pool))),
    )
    .await?;
    let expected = run_datafusion(&case, JoinType::Inner).await?;
    assert_eq!(sorted_rows(&actual), sorted_rows(&expected));
    drop(actual);
    assert_eq!(pool.reserved(), 0);
    assert!(join.metrics().unwrap().spill_count().unwrap_or(0) > 0);
    Ok(())
}

/// Refuses the first `try_grow` of at least `threshold` bytes.
#[derive(Debug)]
struct RefuseOnce {
    inner: GreedyMemoryPool,
    threshold: usize,
    refused: std::sync::atomic::AtomicBool,
}

impl std::fmt::Display for RefuseOnce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RefuseOnce")
    }
}

impl MemoryPool for RefuseOnce {
    fn name(&self) -> &str {
        "RefuseOnce"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional)
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink)
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        if additional >= self.threshold && !self.refused.swap(true, AtomicOrdering::Relaxed) {
            return datafusion::common::resources_err!("refused {additional} bytes");
        }
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
}

fn batch_of_keys(prefix: &str, keys: &[i32]) -> RecordBatch {
    RecordBatch::try_new(
        schema(prefix),
        vec![
            Arc::new(keys.iter().map(|&k| Some(k)).collect::<Int32Array>()),
            Arc::new(keys.iter().map(|_| Some("s0")).collect::<StringArray>()),
            Arc::new((0..keys.len() as i64).collect::<Int64Array>()),
        ],
    )
    .unwrap()
}

/// A key group collected in memory spills when the next streamed batch of its key is refused,
/// and is then read back from that spill.
#[tokio::test]
async fn spills_a_collected_group_when_a_streamed_batch_is_refused() -> Result<()> {
    let mut right: Vec<RecordBatch> = (0..30).map(|_| batch_of_keys("r", &[0; 10])).collect();
    right.push(batch_of_keys("r", &[1]));
    let mut big = vec![0; 20];
    big.resize(5000, 2);
    let case = Case {
        left: vec![batch_of_keys("l", &[0]), batch_of_keys("l", &big)],
        right,
        num_keys: 1,
        key_cols: None,
    };
    for join_type in [JoinType::Inner, JoinType::Left, JoinType::Full] {
        let pool = Arc::new(RefuseOnce {
            inner: GreedyMemoryPool::new(64 * 1024 * 1024),
            threshold: 32 * 1024,
            refused: Default::default(),
        });
        let ctx = context(8192, Some(Arc::clone(&pool) as Arc<dyn MemoryPool>));
        let (actual, join) = run_comet(&case, join_type, ctx).await?;
        assert!(pool.refused.load(AtomicOrdering::Relaxed), "{join_type}");
        assert!(
            join.metrics().unwrap().spill_count().unwrap_or(0) > 0,
            "{join_type}"
        );
        let expected = run_datafusion(&case, join_type).await?;
        assert_eq!(sorted_rows(&actual), sorted_rows(&expected), "{join_type}");
        drop(actual);
        assert_eq!(pool.reserved(), 0, "{join_type}");
    }
    Ok(())
}

/// Semi and anti joins keep no group rows, so a huge group needs no memory.
#[tokio::test]
async fn semi_and_anti_do_not_buffer_groups() -> Result<()> {
    let mut rng = Rng(99);
    let case = Case {
        left: side(&mut rng, "l", 500, 2, 0, 50),
        right: side(&mut rng, "r", 20000, 2, 0, 200),
        num_keys: 1,
        key_cols: None,
    };
    for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024));
        let (actual, join) = run_comet(&case, join_type, context(1024, Some(pool))).await?;
        let expected = run_datafusion(&case, join_type).await?;
        assert_eq!(sorted_rows(&actual), sorted_rows(&expected), "{join_type}");
        assert_eq!(join.metrics().unwrap().spill_count().unwrap_or(0), 0);
    }
    Ok(())
}

#[tokio::test]
async fn releases_all_memory() -> Result<()> {
    let mut rng = Rng(5);
    let case = Case {
        left: side(&mut rng, "l", 2000, 3, 5, 100),
        right: side(&mut rng, "r", 2000, 3, 5, 100),
        num_keys: 1,
        key_cols: None,
    };
    for join_type in JOIN_TYPES {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 * 1024));
        let _ = run_comet(&case, join_type, context(512, Some(Arc::clone(&pool)))).await?;
        assert_eq!(pool.reserved(), 0, "{join_type}");
    }
    Ok(())
}

#[test]
fn rejects_unsupported_join_types() {
    let mut rng = Rng(3);
    let l = side(&mut rng, "l", 10, 3, 0, 4);
    let r = side(&mut rng, "r", 10, 3, 0, 4);
    for join_type in [JoinType::RightSemi, JoinType::RightAnti, JoinType::LeftMark] {
        assert!(CometSortMergeJoinExec::try_new(
            source(l.clone(), schema("l")),
            source(r.clone(), schema("r")),
            keys(1),
            join_type,
            vec![SortOptions::default()],
        )
        .is_err());
    }
}

/// Counts the calls that change the pool, which in Comet go to the JVM.
#[derive(Debug)]
struct CountingPool {
    inner: GreedyMemoryPool,
    calls: AtomicUsize,
}

impl std::fmt::Display for CountingPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingPool")
    }
}

impl MemoryPool for CountingPool {
    fn name(&self) -> &str {
        "CountingPool"
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.calls.fetch_add(1, AtomicOrdering::Relaxed);
        self.inner.grow(reservation, additional)
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.calls.fetch_add(1, AtomicOrdering::Relaxed);
        self.inner.shrink(reservation, shrink)
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.calls.fetch_add(1, AtomicOrdering::Relaxed);
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
}

#[tokio::test]
async fn reuses_reservation_across_batches() -> Result<()> {
    let mut rng = Rng(11);
    let case = Case {
        left: side(&mut rng, "l", 100, 1_000_000, 0, 10),
        right: side(&mut rng, "r", 20_000, 1_000_000, 0, 50),
        num_keys: 1,
        key_cols: None,
    };
    let input_batches = case.left.len() + case.right.len();
    let pool = Arc::new(CountingPool {
        inner: GreedyMemoryPool::new(64 * 1024 * 1024),
        calls: AtomicUsize::new(0),
    });
    let _ = run_comet(
        &case,
        JoinType::Inner,
        context(64, Some(Arc::clone(&pool) as Arc<dyn MemoryPool>)),
    )
    .await?;
    assert_eq!(pool.reserved(), 0);
    let calls = pool.calls.load(AtomicOrdering::Relaxed);
    assert!(
        calls * 4 < input_batches,
        "{calls} pool calls for {input_batches} input batches"
    );
    Ok(())
}

async fn run_projected(
    case: &Case,
    join_type: JoinType,
    projection: &[usize],
    ctx: Arc<datafusion::execution::TaskContext>,
) -> Result<(Vec<RecordBatch>, Arc<CometSortMergeJoinExec>)> {
    let join = Arc::new(
        CometSortMergeJoinExec::try_new(
            source(case.left.clone(), schema("l")),
            source(case.right.clone(), schema("r")),
            case.on(),
            join_type,
            vec![SortOptions::default(); case.num_keys],
        )?
        .with_projection(Some(projection.to_vec()))?,
    );
    let out = collect(Arc::clone(&join) as _, ctx).await?;
    Ok((out, join))
}

fn project_rows(batches: &[RecordBatch], projection: &[usize]) -> Vec<String> {
    sorted_rows(
        &batches
            .iter()
            .map(|b| b.project(projection).unwrap())
            .collect::<Vec<_>>(),
    )
}

#[tokio::test]
async fn projection_matches_projected_join() -> Result<()> {
    let projections: [&[usize]; 7] = [&[], &[0], &[2], &[1, 4], &[0, 3, 5], &[3, 4, 5], &[2, 5]];
    for seed in 0..60 {
        let case = random_case(seed);
        for join_type in JOIN_TYPES {
            let width = if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                3
            } else {
                6
            };
            let (full, _) = run_comet(&case, join_type, context(64, None)).await?;
            for projection in projections.iter().filter(|p| p.iter().all(|&i| i < width)) {
                for batch_size in [1, 64] {
                    let (actual, join) =
                        run_projected(&case, join_type, projection, context(batch_size, None))
                            .await?;
                    for b in &actual {
                        assert_eq!(b.schema(), join.schema());
                        assert_eq!(b.num_columns(), projection.len());
                    }
                    assert_eq!(
                        sorted_rows(&actual),
                        project_rows(&full, projection),
                        "seed {seed} {join_type} projection {projection:?} batch_size {batch_size}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// The key group holds and spills only the projected columns: under a pool that the whole
/// group outgrows, a projection without the right side's payload needs no spill.
#[tokio::test]
async fn projection_spills_only_projected_columns() -> Result<()> {
    let mut rng = Rng(42);
    let case = Case {
        left: side(&mut rng, "l", 40, 1, 0, 7),
        right: side(&mut rng, "r", 20000, 1, 0, 100),
        num_keys: 1,
        key_cols: None,
    };
    for join_type in [JoinType::Inner, JoinType::Left, JoinType::Full] {
        let expected = run_datafusion(&case, join_type).await?;
        for projection in [&[][..], &[2, 5], &[0, 2], &[0, 1, 5]] {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024));
            let (actual, join) = run_projected(
                &case,
                join_type,
                projection,
                context(1024, Some(Arc::clone(&pool))),
            )
            .await?;
            assert_eq!(
                sorted_rows(&actual),
                project_rows(&expected, projection),
                "{join_type} {projection:?}"
            );
            drop(actual);
            assert_eq!(pool.reserved(), 0, "{join_type} {projection:?}");
            let spills = join.metrics().unwrap().spill_count().unwrap_or(0);
            // The right side's 20000 values of `r_v` outgrow the pool; its keys are dropped.
            assert_eq!(
                spills > 0,
                projection.contains(&5),
                "{join_type} {projection:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn rejects_invalid_projection() {
    let join = || {
        CometSortMergeJoinExec::try_new(
            source(side(&mut Rng(3), "l", 10, 3, 0, 4), schema("l")),
            source(side(&mut Rng(4), "r", 10, 3, 0, 4), schema("r")),
            keys(1),
            JoinType::Inner,
            vec![SortOptions::default()],
        )
        .unwrap()
    };
    assert!(join().with_projection(Some(vec![1, 0])).is_err());
    assert!(join().with_projection(Some(vec![2, 2])).is_err());
    assert!(join().with_projection(Some(vec![6])).is_err());
    assert!(join().with_projection(Some(vec![0, 5])).is_ok());
}

/// A source that declares the order `side_sorted_on` gives its rows on the keys (k1, k2): its
/// stable sort keeps `v` ascending within a key.
fn sorted_source(batches: Vec<RecordBatch>, prefix: &str) -> Arc<dyn ExecutionPlan> {
    let ordering = LexOrdering::new(["k1", "k2", "v"].iter().enumerate().map(|(i, name)| {
        PhysicalSortExpr::new(
            Arc::new(Column::new(&format!("{prefix}_{name}"), i)),
            SortOptions::default(),
        )
    }))
    .unwrap();
    let source = MemorySourceConfig::try_new(&[batches], schema(prefix), None)
        .unwrap()
        .try_with_sort_information(vec![ordering])
        .unwrap();
    DataSourceExec::from_data_source(source)
}

fn is_sorted_on(ordering: &LexOrdering, batch: &RecordBatch) -> bool {
    let columns: Vec<_> = ordering
        .iter()
        .map(|e| e.expr.evaluate(batch)?.into_array(batch.num_rows()))
        .collect::<Result<_>>()
        .unwrap();
    let fields = ordering
        .iter()
        .zip(&columns)
        .map(|(e, c)| SortField::new_with_options(c.data_type().clone(), e.options))
        .collect();
    let rows = RowConverter::new(fields)
        .unwrap()
        .convert_columns(&columns)
        .unwrap();
    (1..rows.num_rows()).all(|i| rows.row(i - 1) <= rows.row(i))
}

/// Every order the join reports holds in its output, when a key group spans buffered batches and
/// when it spills, both of which make the join take the group a chunk at a time. An inner, left or
/// right join reports the order of its streamed keys.
#[tokio::test]
async fn output_keeps_the_order_it_reports() -> Result<()> {
    let spans_batches = (300, 300, 4, 7, vec![(3, None), (64, None), (8192, None)]);
    let spills = (40, 6000, 2, 100, vec![(64, Some(1 << 16))]);
    for (left_rows, right_rows, distinct, max_batch, runs) in [spans_batches, spills] {
        for seed in 0..10 {
            let mut rng = Rng(2 * seed + 1);
            let left = side_sorted_on(&mut rng, "l", left_rows, distinct, 10, max_batch, &[0, 1]);
            let right = side_sorted_on(&mut rng, "r", right_rows, distinct, 10, max_batch, &[0, 1]);
            for join_type in JOIN_TYPES {
                for &(batch_size, pool_bytes) in &runs {
                    let join = Arc::new(CometSortMergeJoinExec::try_new(
                        sorted_source(left.clone(), "l"),
                        sorted_source(right.clone(), "r"),
                        keys(1),
                        join_type,
                        vec![SortOptions::default()],
                    )?);
                    let pool = pool_bytes
                        .map(|bytes| Arc::new(GreedyMemoryPool::new(bytes)) as Arc<dyn MemoryPool>);
                    let output = collect(Arc::clone(&join) as _, context(batch_size, pool)).await?;
                    let output = concat_batches(&join.schema(), &output)?;
                    let case = format!("seed {seed} {join_type} batch_size {batch_size}");
                    let properties = &join.properties().eq_properties;
                    for ordering in properties.oeq_class().iter() {
                        assert!(
                            is_sorted_on(ordering, &output),
                            "{case}: the output is not in the reported order {ordering}"
                        );
                    }
                    let streamed_key = match join_type {
                        JoinType::Inner | JoinType::Left => Some(Column::new("l_k1", 0)),
                        JoinType::Right => Some(Column::new("r_k1", 3)),
                        _ => None,
                    };
                    if let Some(key) = streamed_key {
                        let key = PhysicalSortExpr::new(Arc::new(key), SortOptions::default());
                        assert!(properties.ordering_satisfy([key])?, "{case}: no key order");
                    }
                    if pool_bytes.is_some()
                        && matches!(join_type, JoinType::Inner | JoinType::Left | JoinType::Full)
                    {
                        let spills = join.metrics().unwrap().spill_count().unwrap_or(0);
                        assert!(spills > 0, "{case}: expected the key groups to spill");
                    }
                }
            }
        }
    }
    Ok(())
}

/// A null value can still span bytes, for example after `nullif`. Repeating a buffered row for
/// every streamed row must not repeat those bytes.
#[tokio::test]
async fn skips_bytes_behind_null_values() -> Result<()> {
    let left_schema = Arc::new(Schema::new(vec![Field::new("l_k", DataType::Int32, false)]));
    let left = RecordBatch::try_new(
        Arc::clone(&left_schema),
        vec![Arc::new(Int32Array::from(vec![1; 512]))],
    )?;
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("r_k", DataType::Int32, false),
        Field::new("r_bin", DataType::Binary, true),
    ]));
    // 15 empty values and a null over 1 KiB.
    let mut offsets = vec![0i32; 17];
    offsets[16] = 1024;
    let mut valid = vec![true; 16];
    valid[15] = false;
    let bin = BinaryArray::try_new(
        OffsetBuffer::new(offsets.into()),
        vec![7u8; 1024].into(),
        Some(NullBuffer::from(valid)),
    )?;
    let right = RecordBatch::try_new(
        Arc::clone(&right_schema),
        vec![Arc::new(Int32Array::from(vec![1; 16])), Arc::new(bin)],
    )?;
    let join = CometSortMergeJoinExec::try_new(
        source(vec![left], left_schema),
        source(vec![right], right_schema),
        vec![(
            Arc::new(Column::new("l_k", 0)),
            Arc::new(Column::new("r_k", 0)),
        )],
        JoinType::Inner,
        vec![SortOptions::default()],
    )?;
    let output = collect(Arc::new(join), context(8192, None)).await?;
    assert_eq!(output.iter().map(|b| b.num_rows()).sum::<usize>(), 512 * 16);
    for batch in &output {
        let bin = batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(bin.null_count(), batch.num_rows() / 16);
        assert_eq!(
            bin.value_data().len(),
            0,
            "the null value's bytes were copied"
        );
    }
    Ok(())
}

/// A join filter over `columns` of the inputs (side, index), as `expression` builds it from the
/// columns of the filter's own schema.
fn join_filter(
    columns: &[(JoinSide, usize)],
    expression: impl FnOnce(&[PhysicalExprRef]) -> PhysicalExprRef,
) -> JoinFilter {
    let (l, r) = (schema("l"), schema("r"));
    let fields: Vec<Field> = columns
        .iter()
        .map(|&(side, i)| match side {
            JoinSide::Left => l.field(i).clone(),
            _ => r.field(i).clone(),
        })
        .collect();
    let inputs: Vec<PhysicalExprRef> = fields
        .iter()
        .enumerate()
        .map(|(i, f)| Arc::new(Column::new(f.name(), i)) as PhysicalExprRef)
        .collect();
    let column_indices = columns
        .iter()
        .map(|&(side, index)| ColumnIndex { index, side })
        .collect();
    JoinFilter::new(
        expression(&inputs),
        column_indices,
        Arc::new(Schema::new(fields)),
    )
}

fn binary(l: &PhysicalExprRef, op: Operator, r: PhysicalExprRef) -> PhysicalExprRef {
    Arc::new(BinaryExpr::new(Arc::clone(l), op, r))
}

fn lit(v: ScalarValue) -> PhysicalExprRef {
    Arc::new(Literal::new(v))
}

/// Filters of each kind: on both inputs, on one input, keeping about half or few of the pairs,
/// on nullable columns whose nulls fail, on strings, and on no column at all.
fn filters() -> Vec<(&'static str, JoinFilter)> {
    use JoinSide::{Left, Right};
    vec![
        (
            "l_v < r_v",
            join_filter(&[(Left, 2), (Right, 2)], |c| {
                binary(&c[0], Operator::Lt, Arc::clone(&c[1]))
            }),
        ),
        (
            "(l_v + r_v) % 7 = 0",
            join_filter(&[(Left, 2), (Right, 2)], |c| {
                let sum = binary(&c[0], Operator::Plus, Arc::clone(&c[1]));
                let rem = binary(&sum, Operator::Modulo, lit(ScalarValue::Int64(Some(7))));
                binary(&rem, Operator::Eq, lit(ScalarValue::Int64(Some(0))))
            }),
        ),
        (
            "r_v % 3 = 1",
            join_filter(&[(Right, 2)], |c| {
                let rem = binary(&c[0], Operator::Modulo, lit(ScalarValue::Int64(Some(3))));
                binary(&rem, Operator::Eq, lit(ScalarValue::Int64(Some(1))))
            }),
        ),
        (
            "l_k1 < r_k1 + 2",
            join_filter(&[(Left, 0), (Right, 0)], |c| {
                let r = binary(&c[1], Operator::Plus, lit(ScalarValue::Int32(Some(2))));
                binary(&c[0], Operator::Lt, r)
            }),
        ),
        (
            "l_k2 <> r_k2",
            join_filter(&[(Left, 1), (Right, 1)], |c| {
                binary(&c[0], Operator::NotEq, Arc::clone(&c[1]))
            }),
        ),
        (
            "false",
            join_filter(&[], |_| lit(ScalarValue::Boolean(Some(false)))),
        ),
        (
            "true",
            join_filter(&[], |_| lit(ScalarValue::Boolean(Some(true)))),
        ),
    ]
}

/// The joins that take a filter.
const FILTERED_JOIN_TYPES: [JoinType; 4] = [
    JoinType::Inner,
    JoinType::Left,
    JoinType::Right,
    JoinType::Full,
];

async fn run_comet_filtered(
    case: &Case,
    join_type: JoinType,
    filter: &JoinFilter,
    projection: Option<&[usize]>,
    ctx: Arc<datafusion::execution::TaskContext>,
) -> Result<(Vec<RecordBatch>, Arc<CometSortMergeJoinExec>)> {
    let join = Arc::new(
        CometSortMergeJoinExec::try_new(
            source(case.left.clone(), schema("l")),
            source(case.right.clone(), schema("r")),
            case.on(),
            join_type,
            vec![SortOptions::default(); case.num_keys],
        )?
        .with_filter(Some(filter.clone()))?
        .with_projection(projection.map(<[usize]>::to_vec))?,
    );
    let out = collect(Arc::clone(&join) as _, ctx).await?;
    Ok((out, join))
}

async fn run_datafusion_filtered(
    case: &Case,
    join_type: JoinType,
    filter: &JoinFilter,
) -> Result<Vec<RecordBatch>> {
    let join = Arc::new(SortMergeJoinExec::try_new(
        source(case.left.clone(), schema("l")),
        source(case.right.clone(), schema("r")),
        case.on(),
        Some(filter.clone()),
        join_type,
        vec![SortOptions::default(); case.num_keys],
        NullEquality::NullEqualsNothing,
    )?);
    collect(join, context(8192, None)).await
}

/// Random inputs with each filter, in every join that takes one. An outer join also outputs, with
/// nulls, the rows that match on the keys but whose pairs all fail.
#[tokio::test]
async fn filtered_matches_datafusion_on_random_inputs() -> Result<()> {
    for seed in 0..120 {
        let case = random_case(seed);
        for (name, filter) in filters() {
            for join_type in FILTERED_JOIN_TYPES {
                let expected =
                    sorted_rows(&run_datafusion_filtered(&case, join_type, &filter).await?);
                for batch_size in [1, 3, 64, 8192] {
                    let (actual, _) = run_comet_filtered(
                        &case,
                        join_type,
                        &filter,
                        None,
                        context(batch_size, None),
                    )
                    .await?;
                    for b in &actual {
                        assert!(b.num_rows() <= batch_size, "batch over batch_size");
                    }
                    assert_eq!(
                        sorted_rows(&actual),
                        expected,
                        "seed {seed} {join_type} filter {name} batch_size {batch_size}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A projection that leaves out the columns only the filter reads: the join holds them for the
/// filter but does not emit them.
#[tokio::test]
async fn filtered_projection_matches_projected_join() -> Result<()> {
    let projections: [&[usize]; 6] = [&[], &[0], &[1, 4], &[0, 3], &[3], &[0, 1, 3, 4]];
    for seed in 0..60 {
        let case = random_case(seed);
        for (name, filter) in filters() {
            for join_type in FILTERED_JOIN_TYPES {
                let full = run_datafusion_filtered(&case, join_type, &filter).await?;
                for projection in projections {
                    for batch_size in [1, 64] {
                        let (actual, join) = run_comet_filtered(
                            &case,
                            join_type,
                            &filter,
                            Some(projection),
                            context(batch_size, None),
                        )
                        .await?;
                        for b in &actual {
                            assert_eq!(b.schema(), join.schema());
                        }
                        assert_eq!(
                            sorted_rows(&actual),
                            project_rows(&full, projection),
                            "seed {seed} {join_type} filter {name} projection {projection:?} \
                             batch_size {batch_size}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

/// Key groups that spill under small pools, joined with a filter and a projection that leaves
/// out the filter's columns. A full join reads a spilled group back to output the group's rows
/// that no pair passed with. The projection keeps the string keys of both sides, so that the
/// groups of the left side, which a right join holds, outgrow the pool too.
#[tokio::test]
async fn filtered_matches_datafusion_under_small_pools() -> Result<()> {
    let projection = [0, 1, 3, 4];
    let mut spilled = std::collections::HashSet::new();
    for seed in 0..8 {
        let mut rng = Rng(seed * 7919 + 1);
        let distinct = 2 + rng.below(4);
        let null_pct = rng.below(15);
        let large = 2000 + rng.below(2000) as usize;
        let small = 20 + rng.below(60) as usize;
        let (left_rows, right_rows) = if seed % 2 == 0 {
            (small, large)
        } else {
            (large, small)
        };
        let case = Case {
            left: side(&mut rng, "l", left_rows, distinct, null_pct, 200),
            right: side(&mut rng, "r", right_rows, distinct, null_pct, 200),
            num_keys: 1,
            key_cols: None,
        };
        for (name, filter) in filters() {
            for join_type in FILTERED_JOIN_TYPES {
                let expected = project_rows(
                    &run_datafusion_filtered(&case, join_type, &filter).await?,
                    &projection,
                );
                for batch_size in [64, 1024] {
                    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 * 1024));
                    let ctx = context(batch_size, Some(Arc::clone(&pool)));
                    let (actual, join) =
                        run_comet_filtered(&case, join_type, &filter, Some(&projection), ctx)
                            .await?;
                    assert_eq!(
                        sorted_rows(&actual),
                        expected,
                        "seed {seed} {join_type} filter {name} batch_size {batch_size}"
                    );
                    drop(actual);
                    assert_eq!(pool.reserved(), 0, "seed {seed} {join_type} filter {name}");
                    if join.metrics().unwrap().spill_count().unwrap_or(0) > 0 {
                        spilled.insert(join_type);
                    }
                }
            }
        }
    }
    for join_type in FILTERED_JOIN_TYPES {
        assert!(
            spilled.contains(&join_type),
            "no filtered {join_type} join spilled"
        );
    }
    Ok(())
}

/// Rows with keys `0..keys`, each kept with a random probability, after a few null keys, sorted
/// on (k1, k2, v), with random values, in batches of random sizes.
fn unique_key_side(rng: &mut Rng, prefix: &str, keys: i32) -> Vec<RecordBatch> {
    let keep = 60 + rng.below(41);
    let nulls = rng.below(4) as usize;
    let max_batch = 1 + rng.below(64);
    let keys: Vec<Option<i32>> = std::iter::repeat_n(None, nulls)
        .chain((0..keys).filter(|_| rng.below(100) < keep).map(Some))
        .collect();
    let mut rows: Vec<(Option<i32>, Option<String>, i64)> = keys
        .into_iter()
        .map(|k| {
            let k2 = (rng.below(10) > 0).then(|| format!("s{}", rng.below(3)));
            (k, k2, rng.below(1000) as i64)
        })
        .collect();
    rows.sort();
    let schema = schema(prefix);
    let mut batches = vec![];
    let mut start = 0;
    while start < rows.len() {
        let len = (1 + rng.below(max_batch) as usize).min(rows.len() - start);
        let chunk = &rows[start..start + len];
        batches.push(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(chunk.iter().map(|r| r.0).collect::<Int32Array>()),
                    Arc::new(chunk.iter().map(|r| r.1.clone()).collect::<StringArray>()),
                    Arc::new(chunk.iter().map(|r| r.2).collect::<Int64Array>()),
                ],
            )
            .unwrap(),
        );
        start += len;
    }
    batches
}

/// Unique keys on both sides, as in a 1:1 join, whose consecutive matches the pending pairs hold
/// as diagonal runs: cut by keys on one side only, by the ends of batches and by the capacity of
/// the pending pairs, with filters that pass every pair, none, about half at random, or long
/// ranges of them. A diagonal run pairs rows of different keys, so the output must keep the order
/// the join reports, which a left join's rows with nulls could break.
#[tokio::test]
async fn filtered_matches_datafusion_on_one_to_one_keys() -> Result<()> {
    for seed in 0..40 {
        let mut rng = Rng(seed * 104_729 + 1);
        let keys = 50 + rng.below(350) as i32;
        let case = Case {
            left: unique_key_side(&mut rng, "l", keys),
            right: unique_key_side(&mut rng, "r", keys),
            num_keys: 1,
            key_cols: None,
        };
        for (name, filter) in filters() {
            for join_type in FILTERED_JOIN_TYPES {
                let expected =
                    sorted_rows(&run_datafusion_filtered(&case, join_type, &filter).await?);
                for batch_size in [1, 3, 64, 8192] {
                    let join = Arc::new(
                        CometSortMergeJoinExec::try_new(
                            sorted_source(case.left.clone(), "l"),
                            sorted_source(case.right.clone(), "r"),
                            case.on(),
                            join_type,
                            vec![SortOptions::default()],
                        )?
                        .with_filter(Some(filter.clone()))?,
                    );
                    let actual = collect(Arc::clone(&join) as _, context(batch_size, None)).await?;
                    let label =
                        format!("seed {seed} {join_type} filter {name} batch_size {batch_size}");
                    assert_eq!(sorted_rows(&actual), expected, "{label}");
                    let output = concat_batches(&join.schema(), &actual)?;
                    let properties = &join.properties().eq_properties;
                    for ordering in properties.oeq_class().iter() {
                        assert!(
                            is_sorted_on(ordering, &output),
                            "{label}: the output is not in the reported order {ordering}"
                        );
                    }
                    let streamed_key = match join_type {
                        JoinType::Inner | JoinType::Left => Some(Column::new("l_k1", 0)),
                        JoinType::Right => Some(Column::new("r_k1", 3)),
                        _ => None,
                    };
                    if let Some(key) = streamed_key {
                        let key = PhysicalSortExpr::new(Arc::new(key), SortOptions::default());
                        assert!(properties.ordering_satisfy([key])?, "{label}: no key order");
                    }
                }
            }
        }
    }
    Ok(())
}

/// A selective filter over a large key group: the pairs that pass are output in full batches,
/// not in one small batch per filtered set of pairs. The streamed rows are one batch, so that each
/// buffered batch, which the source splits at `batch_size`, passes more pairs than fill an output
/// batch. Pairs spread over more input batches than the output keeps alive flush a smaller batch.
#[tokio::test]
async fn filtered_output_fills_batches() -> Result<()> {
    let mut rng = Rng(5);
    let left = side(&mut rng, "l", 50, 1, 0, 7);
    let case = Case {
        left: vec![concat_batches(&schema("l"), &left)?],
        right: side(&mut rng, "r", 5000, 1, 0, 300),
        num_keys: 1,
        key_cols: None,
    };
    let filter = &filters()[1].1;
    let batch_size = 64;
    let (actual, _) = run_comet_filtered(
        &case,
        JoinType::Inner,
        filter,
        None,
        context(batch_size, None),
    )
    .await?;
    let expected = run_datafusion_filtered(&case, JoinType::Inner, filter).await?;
    assert_eq!(sorted_rows(&actual), sorted_rows(&expected));
    let rows: usize = actual.iter().map(|b| b.num_rows()).sum();
    assert!(rows > 10 * batch_size, "{rows} rows pass");
    let (last, full) = actual.split_last().unwrap();
    assert!(full.iter().all(|b| b.num_rows() == batch_size));
    assert!(last.num_rows() <= batch_size);
    Ok(())
}

#[test]
fn rejects_a_filter_in_semi_and_anti_joins() {
    let mut rng = Rng(3);
    let l = side(&mut rng, "l", 10, 3, 0, 4);
    let r = side(&mut rng, "r", 10, 3, 0, 4);
    let filter = filters().swap_remove(0).1;
    for join_type in JOIN_TYPES {
        let join = CometSortMergeJoinExec::try_new(
            source(l.clone(), schema("l")),
            source(r.clone(), schema("r")),
            keys(1),
            join_type,
            vec![SortOptions::default()],
        )
        .unwrap()
        .with_filter(Some(filter.clone()));
        assert_eq!(
            join.is_ok(),
            FILTERED_JOIN_TYPES.contains(&join_type),
            "{join_type}"
        );
    }
}
