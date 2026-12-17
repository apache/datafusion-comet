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

//! Lets a final aggregate read its spill files back past its share of memory (#6254).
//!
//! Once one of DataFusion's final or single aggregates has spilled, it merges its sorted spill
//! files and replays them through a `ClusteredFinalAggregateStream` that has no way to spill, so a
//! refused memory request there fails the task once no group is complete. The aggregates that do
//! this are `FinalHashAggregateStream`, `ClusteredFinalAggregateStream` (over input sorted on some
//! of the grouping keys, and which Comet also runs for a Spark PartialMerge over such input,
//! #6880), `SingleHashAggregateStream` (which Comet runs for other Spark PartialMerges, #6857) and
//! `ClusteredSingleAggregateStream`. The merge reserves read buffers for as many spill files as
//! fit, and those buffers belong to the same consumer as the replay.
//!
//! apache/datafusion#25383 makes the merge check that the consumer could also hold as much again
//! for the replay, but it gives that headroom back before the replay starts. The replay can still
//! be refused when Spark grants the memory elsewhere, when another consumer lowers the fair share
//! in the meantime, or when one group grows past the headroom, as a large `array_agg` state can.
//!
//! [`SpillReplayPool`] wraps a Comet pool. When the pool refuses a request from the replay, it
//! records the request with the pool's `grow` instead, which ignores `CometFairMemoryPool`'s limits
//! and carries what Spark doesn't grant as overcommit.
//!
//! This relies on the following in DataFusion 56, which a DataFusion upgrade has to re-check:
//!
//! - The four aggregates name their consumers `FinalHashAggregateStream[{partition}]`,
//!   `ClusteredFinalAggregateStream[{partition}]`, `SingleHashAggregateStream[{partition}]` and
//!   `ClusteredSingleAggregateStream[{partition}]`, and their merge and replay reserve through
//!   sibling reservations of that consumer (`aggregates/spill.rs`).
//! - While the aggregate reads its input, its table is the consumer's only reservation holding
//!   memory, so a refusal stands and makes it spill.
//! - To start the replay, the aggregate frees its table and builds the replay stream, whose table
//!   reservation takes the consumer's first memory from zero. Only then does the merge pick its
//!   spill files, through a sibling of that reservation. So while the merge picks its files,
//!   including its headroom check, the rest of the consumer holds exactly that first growth, and a
//!   refusal there stands and limits how many files it opens.
//! - During the replay, the merge holds read buffers for at least two spill files, normally far
//!   more than the replay's empty table took. A refusal while the rest of the consumer holds more
//!   than that first growth is the replay's, or the merge's while it streams to the replay. If the
//!   merge holds less, the replay's refusal stands, as it would without this wrapper.
//! - The replay asks for memory only after it has aggregated a batch, so like a `grow`, the request
//!   is for memory that already exists.
//! - The replay emits every finished group after each batch, so it holds about one batch of groups
//!   plus the group in progress, and releasing memory repays the overcommit first.
//! - `ClusteredFinalAggregateStream` registers as able to spill even when its input is sorted on
//!   every grouping key, where it has no spill path, to work around apache/datafusion#17334.
//!   `CometFairMemoryPool` checks its requests only against the pool for that reason (see
//!   `limited_to_its_share` in `fair_pool.rs`). Drop that exception once #17334 is fixed and the
//!   stream registers as able to spill only when it can.
//!
//! #6583 tracks removing this. That needs the replay to be able to spill, or the merge to keep
//! its headroom for the replay.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use log::debug;
use parking_lot::Mutex;

/// Wraps a Comet pool and records the spill replay requests that it refuses; see the
/// [module documentation](self). Every other call, and every other refusal, is passed through
/// unchanged.
#[derive(Debug)]
pub(super) struct SpillReplayPool {
    task_attempt_id: i64,
    inner: Arc<dyn MemoryPool>,
    /// What each final aggregate's consumer holds, keyed by [`MemoryConsumer::id`]. Other
    /// consumers aren't tracked, so they never take the lock.
    final_aggregates: Mutex<HashMap<usize, FinalAggregate>>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct FinalAggregate {
    /// Bytes held across all of the consumer's reservations, because `reservation.size()` covers
    /// only one.
    used: usize,
    /// The most recent growth that started while the consumer held nothing. Once the replay
    /// stream is built, this is what its table took before the merge picks its files.
    first_growth: usize,
}

impl FinalAggregate {
    fn add(&mut self, additional: usize) {
        if self.used == 0 {
            self.first_growth = additional;
        }
        self.used = self.used.saturating_add(additional);
    }
}

impl SpillReplayPool {
    pub(super) fn new(task_attempt_id: i64, inner: Arc<dyn MemoryPool>) -> Self {
        Self {
            task_attempt_id,
            inner,
            final_aggregates: Mutex::new(HashMap::new()),
        }
    }

    /// Applies `update` to what `reservation`'s consumer holds, if it is a final aggregate.
    fn track(&self, reservation: &MemoryReservation, update: impl FnOnce(&mut FinalAggregate)) {
        if is_final_aggregate(reservation.consumer()) {
            if let Some(used) = self
                .final_aggregates
                .lock()
                .get_mut(&reservation.consumer().id())
            {
                update(used);
            }
        }
    }

    /// Whether a refused request from `reservation` comes from a final aggregate reading its spill
    /// files back, the only time its other reservations hold more than its first growth.
    fn is_spill_replay(&self, reservation: &MemoryReservation) -> bool {
        is_final_aggregate(reservation.consumer())
            && self
                .final_aggregates
                .lock()
                .get(&reservation.consumer().id())
                .is_some_and(|tracked| {
                    tracked.used.saturating_sub(reservation.size()) > tracked.first_growth
                })
    }
}

impl fmt::Display for SpillReplayPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.inner.as_ref(), f)
    }
}

impl MemoryPool for SpillReplayPool {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        if is_final_aggregate(consumer) {
            self.final_aggregates
                .lock()
                .insert(consumer.id(), FinalAggregate::default());
        }
        self.inner.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        if is_final_aggregate(consumer) {
            self.final_aggregates.lock().remove(&consumer.id());
        }
        self.inner.unregister(consumer)
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.track(reservation, |tracked| tracked.add(additional));
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
        self.track(reservation, |tracked| {
            tracked.used = tracked.used.saturating_sub(shrink)
        });
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        match self.inner.try_grow(reservation, additional) {
            Ok(()) => {}
            Err(DataFusionError::ResourcesExhausted(refusal))
                if self.is_spill_replay(reservation) =>
            {
                debug!(
                    "Task {} records {additional} bytes for {} while it reads its spill files back: {refusal}",
                    self.task_attempt_id,
                    reservation.consumer().name()
                );
                self.inner.grow(reservation, additional);
            }
            Err(e) => return Err(e),
        }
        self.track(reservation, |tracked| tracked.add(additional));
        Ok(())
    }

    fn transfer(&self, from: &MemoryReservation, to: &MemoryReservation, bytes: usize) {
        self.inner.transfer(from, to, bytes);
        self.track(from, |tracked| {
            tracked.used = tracked.used.saturating_sub(bytes)
        });
        self.track(to, |tracked| tracked.add(bytes));
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

/// The pool that `pool` wraps, if it is a [`SpillReplayPool`].
pub(super) fn unwrap_spill_replay(pool: &Arc<dyn MemoryPool>) -> Option<&Arc<dyn MemoryPool>> {
    pool.downcast_ref::<SpillReplayPool>()
        .map(|replay| &replay.inner)
}

/// The prefix of the name DataFusion gives the consumer of a `ClusteredFinalAggregateStream`, the
/// final aggregate over input sorted on some or all of its keys.
pub(super) const CLUSTERED_FINAL_AGGREGATE: &str = "ClusteredFinalAggregateStream[";

/// Whether `consumer` belongs to a final or single aggregate, whose spill replay can't spill.
fn is_final_aggregate(consumer: &MemoryConsumer) -> bool {
    let name = consumer.name();
    name.starts_with("FinalHashAggregateStream[")
        || name.starts_with(CLUSTERED_FINAL_AGGREGATE)
        || name.starts_with("SingleHashAggregateStream[")
        || name.starts_with("ClusteredSingleAggregateStream[")
}

#[cfg(test)]
mod tests {
    use super::super::spark_memory::fake::FakeSpark;
    use super::super::testing::{hold, spillable};
    use super::super::{create_pool, overcommit, MemoryPoolConfig, MemoryPoolType, RunningTasks};
    use super::*;
    use datafusion::execution::memory_pool::{MergeMemoryPool, UnboundedMemoryPool};

    /// A pool of each type for a task that runs alone, built the way `createPlan` builds it and
    /// connected to a fake Spark that grants at most 100 bytes. The fair pool's own limits are far
    /// above that, so only Spark refuses. Task-shared pools are keyed by task attempt process-wide,
    /// so each pool needs its own id.
    fn each_pool_type(
        task_attempt_ids: [i64; 2],
    ) -> Vec<(&'static str, Arc<dyn MemoryPool>, Arc<FakeSpark>)> {
        [
            ("greedy_unified", MemoryPoolType::GreedyUnified),
            ("fair_unified", MemoryPoolType::FairUnified),
        ]
        .into_iter()
        .zip(task_attempt_ids)
        .map(|((name, pool_type), task_attempt_id)| {
            let fake = FakeSpark::with(100);
            let config = MemoryPoolConfig::new(pool_type, 1000);
            let pool = create_pool(&config, task_attempt_id, &RunningTasks::default(), || {
                fake.memory()
            });
            (name, pool, fake)
        })
        .collect()
    }

    /// A `fair_unified` pool of `pool_size` bytes for a task that runs alone, built the way
    /// `createPlan` builds it and connected to a fake Spark that grants everything, so only the
    /// pool's own limits refuse.
    fn fair_pool(task_attempt_id: i64, pool_size: usize) -> (Arc<dyn MemoryPool>, Arc<FakeSpark>) {
        let fake = FakeSpark::with(usize::MAX);
        let config = MemoryPoolConfig::new(MemoryPoolType::FairUnified, pool_size);
        let pool = create_pool(&config, task_attempt_id, &RunningTasks::default(), || {
            fake.memory()
        });
        (pool, fake)
    }

    /// What the replay stream's empty table reserves when it is built.
    const REPLAY_TABLE: usize = 5;

    /// The reservations of a final aggregate that has spilled, in the order DataFusion makes them:
    /// the aggregate frees its table, builds the replay stream, whose table reserves from zero,
    /// and then gives the merge a sibling of the replay's reservation. Returns `(replay, merge)`.
    fn start_replay(
        name: &str,
        pool: &Arc<dyn MemoryPool>,
    ) -> (MemoryReservation, MemoryReservation) {
        let table = spillable(name, pool);
        hold(&table, 20);
        table.free();
        let replay = table.new_empty();
        replay.try_grow(REPLAY_TABLE).unwrap();
        let merge = replay.new_empty();
        (replay, merge)
    }

    #[test]
    fn a_final_aggregate_reading_its_spill_files_back_carries_what_spark_refuses() {
        for (name, pool, fake) in each_pool_type([-3011, -3012]) {
            let (replay, merge) = start_replay("FinalHashAggregateStream[0]", &pool);
            merge.try_grow(85).unwrap();

            // Spark grants 10 of the replay's 30 bytes, and the other 20 are overcommit.
            replay.try_grow(30).unwrap();
            assert_eq!(pool.reserved(), 120, "{name}");
            assert_eq!(fake.held(), 100, "{name}");
            assert_eq!(overcommit(&pool), 20, "{name}");

            // The replay emits groups and shrinks, which repays the overcommit before Spark.
            replay.shrink(25);
            assert_eq!(overcommit(&pool), 0, "{name}");
            assert_eq!(fake.held(), 95, "{name}");
            drop(merge);
            drop(replay);
            assert_eq!(pool.reserved(), 0, "{name}");
            assert_eq!(fake.held(), 0, "{name}");
        }
    }

    #[test]
    fn a_final_aggregate_reading_its_spill_files_back_may_pass_its_fair_limit() {
        let (pool, fake) = fair_pool(-3013, 100);
        let (replay, merge) = start_replay("FinalHashAggregateStream[0]", &pool);
        merge.try_grow(85).unwrap();

        // The aggregate is the only consumer, so its share is the whole pool.
        replay.try_grow(30).unwrap();
        assert_eq!(pool.reserved(), 120);
        assert_eq!(fake.held(), 120);
        assert_eq!(overcommit(&pool), 0);
    }

    /// The merge asks for its read buffers plus as much again for the replay, then gives the extra
    /// back before the replay starts. A consumer that becomes active in between lowers the
    /// aggregate's share below what the replay needs.
    #[test]
    fn a_final_aggregate_reading_its_spill_files_back_may_pass_a_share_lowered_after_the_merge() {
        let (pool, fake) = fair_pool(-3021, 100);
        let (replay, merge) = start_replay("FinalHashAggregateStream[0]", &pool);
        merge.try_grow(80).unwrap();
        merge.shrink(40);

        let sort = spillable("ExternalSorter[0]", &pool);
        hold(&sort, 10);

        // 5 + 40 + 15 is over the aggregate's share of 50 now that the sort is active.
        replay.try_grow(15).unwrap();
        assert_eq!(pool.reserved(), 70);
        assert_eq!(fake.held(), 70);
        assert_eq!(overcommit(&pool), 0);
    }

    #[test]
    fn a_final_aggregate_reading_its_spill_files_back_may_pass_the_pool_limit() {
        let (pool, fake) = fair_pool(-3014, 100);
        let sort = spillable("ExternalSorter[0]", &pool);
        hold(&sort, 70);
        let (replay, merge) = start_replay("FinalHashAggregateStream[0]", &pool);
        merge.try_grow(20).unwrap();

        // 5 + 20 + 20 is within the aggregate's share of 50, but 70 + 45 is over the pool's 100.
        replay.try_grow(20).unwrap();
        assert_eq!(pool.reserved(), 115);
        assert_eq!(fake.held(), 115);
        assert_eq!(overcommit(&pool), 0);
    }

    #[test]
    fn other_refusals_are_unchanged() {
        for (name, pool, fake) in each_pool_type([-3015, -3016]) {
            // While the aggregate reads its input, its table is the consumer's only reservation
            // holding memory, so a refusal makes it spill.
            let table = spillable("FinalHashAggregateStream[0]", &pool);
            table.try_grow(90).unwrap();
            assert!(table.try_grow(30).is_err(), "{name}");
            drop(table);

            // The merge picks its spill files while the replay holds only its empty table, so a
            // refusal still limits how many it opens.
            let (replay, merge) = start_replay("FinalHashAggregateStream[1]", &pool);
            merge.try_grow(85).unwrap();
            assert!(merge.try_grow(30).is_err(), "{name}");
            drop(merge);
            drop(replay);

            // Any other operator with a sibling holding memory is still refused.
            let sort = MemoryConsumer::new("ExternalSorterMerge[0]").register(&pool);
            let sibling = sort.new_empty();
            sort.try_grow(90).unwrap();
            assert!(sibling.try_grow(30).is_err(), "{name}");
            assert_eq!(pool.reserved(), 90, "{name}");
            assert_eq!(fake.held(), 90, "{name}");
        }
    }

    /// The #6880 PartialMerge failure: the merge's request for replay headroom went past the pool
    /// limit, was taken for the replay's, and was granted, so the merge opened every spill file
    /// and starved the aggregate below it.
    #[test]
    fn the_merge_picking_its_spill_files_keeps_to_the_pool_limit() {
        let (pool, fake) = fair_pool(-3022, 100);
        let partial = spillable("ClusteredPartialAggregateStream[0]", &pool);
        hold(&partial, 10);
        let (replay, merge) = start_replay("ClusteredFinalAggregateStream[0]", &pool);
        merge.try_grow(80).unwrap();

        // 10 + 5 + 80 + 10 is over the pool's 100.
        assert!(merge.try_grow(10).is_err());
        assert_eq!(pool.reserved(), 95);
        assert_eq!(fake.held(), 95);
        assert_eq!(overcommit(&pool), 0);
        drop(replay);
    }

    #[test]
    fn a_failed_spark_call_during_the_replay_is_not_recorded() {
        for (name, pool_type, task_attempt_id) in [
            ("greedy_unified", MemoryPoolType::GreedyUnified, -3017),
            ("fair_unified", MemoryPoolType::FairUnified, -3018),
        ] {
            let fake = FakeSpark::failing();
            let config = MemoryPoolConfig::new(pool_type, 1000);
            let pool = create_pool(&config, task_attempt_id, &RunningTasks::default(), || {
                fake.memory()
            });
            let replay = spillable("FinalHashAggregateStream[0]", &pool);
            replay.grow(REPLAY_TABLE);
            let merge = replay.new_empty();
            merge.grow(85);

            // Only a refusal is recorded. A JNI error goes back to the aggregate.
            let err = replay.try_grow(30).unwrap_err();
            assert!(
                !matches!(err, DataFusionError::ResourcesExhausted(_)),
                "{name}: {err}"
            );
            assert_eq!(pool.reserved(), 90, "{name}");
        }
    }

    #[test]
    fn a_final_aggregate_is_tracked_across_its_reservations_until_it_unregisters() {
        let pool = Arc::new(SpillReplayPool::new(
            -3019,
            Arc::new(UnboundedMemoryPool::default()),
        ));
        let dyn_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as _;
        let table = MemoryConsumer::new("FinalHashAggregateStream[0]").register(&dyn_pool);
        table.try_grow(1).unwrap();
        table.try_grow(89).unwrap();
        table.free();
        let replay = table.new_empty();
        replay.try_grow(REPLAY_TABLE).unwrap();
        let merge = replay.new_empty();
        merge.grow(20);
        merge.shrink(5);
        let sort = MemoryConsumer::new("ExternalSorter[0]").register(&dyn_pool);
        sort.grow(10);
        let id = table.consumer().id();
        assert_eq!(
            *pool.final_aggregates.lock(),
            HashMap::from([(
                id,
                FinalAggregate {
                    used: 20,
                    first_growth: REPLAY_TABLE
                }
            )])
        );

        drop(table);
        drop(replay);
        drop(merge);
        assert!(pool.final_aggregates.lock().is_empty());
    }

    #[test]
    fn memory_moved_to_or_from_a_final_aggregate_is_tracked() {
        let pool = Arc::new(SpillReplayPool::new(
            -3023,
            Arc::new(UnboundedMemoryPool::default()),
        ));
        let dyn_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as _;
        let aggregate = MemoryConsumer::new("FinalHashAggregateStream[0]").register(&dyn_pool);
        aggregate.grow(50);
        let merge = Arc::new(MergeMemoryPool::new(
            Arc::clone(&dyn_pool),
            MemoryConsumer::new("ExternalSorterMerge[0]"),
        ));
        let releases = merge.hold_releases();
        let used = || pool.final_aggregates.lock()[&aggregate.consumer().id()].used;

        releases.hand_off(&aggregate, 20).unwrap();
        assert_eq!(used(), 30);
        assert_eq!(releases.reclaim(&aggregate, 15).unwrap(), 15);
        assert_eq!(used(), 45);
    }

    #[test]
    fn only_final_aggregates_replay_their_spill_files() {
        for name in [
            "FinalHashAggregateStream[3]",
            "ClusteredFinalAggregateStream[0]",
            "SingleHashAggregateStream[0]",
            "ClusteredSingleAggregateStream[0]",
        ] {
            assert!(is_final_aggregate(&MemoryConsumer::new(name)), "{name}");
        }
        // Partial aggregates emit early instead of spilling.
        for name in [
            "PartialHashAggregateStream[0]",
            "ClusteredPartialAggregateStream[0]",
            "PartialReduceHashAggregateStream[0]",
            "ExternalSorterMerge[0]",
        ] {
            assert!(!is_final_aggregate(&MemoryConsumer::new(name)), "{name}");
        }
    }
}
