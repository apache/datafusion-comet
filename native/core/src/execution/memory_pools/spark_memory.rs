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

use std::sync::{
    atomic::{AtomicUsize, Ordering::Relaxed},
    Arc,
};

use jni::objects::{Global, JObject};
use log::warn;
use parking_lot::Mutex;

use crate::{errors::CometResult, jvm_bridge::JVMClasses};

/// Spark's side of a Comet pool: the calls that acquire and release off-heap execution memory.
pub(super) trait SparkMemoryManager: Send + Sync {
    /// Asks Spark for `size` bytes and returns how many it granted.
    fn acquire(&self, size: usize) -> CometResult<i64>;
    fn release(&self, size: usize) -> CometResult<()>;

    /// Grants `size` bytes without calling Spark if the manager already holds them.
    fn acquire_cached(&self, _size: usize) -> Option<i64> {
        None
    }
}

/// Bytes a [`ChunkedManager`] holds on its pool's behalf.
#[derive(Default)]
struct Held {
    /// Granted by Spark and not yet handed to the pool. Stays here during a refill so a
    /// concurrent release when `lent` hits zero can return it to Spark at once.
    kept: usize,
    /// Handed to the pool and not yet given back.
    lent: usize,
    /// Whether a refill call is currently waiting on Spark in [`ChunkedManager::acquire`].
    /// While true, releases go straight back to Spark so the waiting acquire can observe them,
    /// and `acquire_cached` defers to the refill lock so `kept` cannot be stolen mid-refill.
    acquiring: bool,
    /// Whole-grant bytes still needed after a short grant before chunking resumes.
    short_remaining: usize,
}

impl Held {
    /// Returns bytes that the retention rules do not allow keeping, updating `kept`.
    fn take_excess(&mut self, chunk: usize) -> usize {
        let keep = if self.short_remaining > 0 || self.lent == 0 {
            0
        } else if self.kept > chunk.saturating_mul(2) {
            chunk
        } else {
            self.kept
        };
        let to_release = self.kept - keep;
        self.kept = keep;
        to_release
    }
}

/// Puts a chunk between a pool and Spark. It asks Spark for at least `chunk` bytes at a time and
/// keeps up to two chunks that Spark granted but the pool has not taken, so most reservation
/// changes are served without a JNI call. Once Spark grants less than asked, the task is short of
/// memory: it then keeps nothing, handing every release straight back and asking only for what is
/// needed, until whole grants since the short one add up to a chunk. Only one refill calls Spark
/// at a time (Spark serializes a task's acquires anyway), so concurrent threads reuse the first
/// thread's chunk instead of overlapping refills. While that refill waits on Spark, `kept` stays
/// in [`Held`] and releases go straight back to Spark, so the waiting call can see freed memory
/// and returning everything to the pool hands all kept bytes back to Spark at once: the plan that
/// drops the manager can outlive the task, and Spark counts bytes still held when the task ends as
/// leaked.
struct ChunkedManager {
    inner: Box<dyn SparkMemoryManager>,
    chunk: usize,
    refill: Mutex<()>,
    held: Mutex<Held>,
    task_attempt_id: i64,
}

/// Clears `acquiring` and returns any excess `kept` bytes if `inner.acquire` errors or panics.
struct AcquiringGuard<'a> {
    manager: &'a ChunkedManager,
    active: bool,
}

impl Drop for AcquiringGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let to_release = {
            let mut held = self.manager.held.lock();
            held.acquiring = false;
            held.take_excess(self.manager.chunk)
        };
        self.manager.release_excess_or_warn(to_release);
    }
}

impl ChunkedManager {
    fn new(inner: Box<dyn SparkMemoryManager>, chunk: usize, task_attempt_id: i64) -> Self {
        Self {
            inner,
            chunk,
            refill: Mutex::new(()),
            held: Mutex::new(Held::default()),
            task_attempt_id,
        }
    }

    fn release_excess_or_warn(&self, to_release: usize) {
        if to_release > 0 {
            if let Err(e) = self.inner.release(to_release) {
                warn!(
                    "Task {} failed to hand back {to_release} kept bytes to Spark: {e:?}",
                    self.task_attempt_id
                );
            }
        }
    }
}

impl SparkMemoryManager for ChunkedManager {
    fn acquire_cached(&self, size: usize) -> Option<i64> {
        let mut held = self.held.lock();
        if held.acquiring || held.kept < size {
            return None;
        }
        held.kept -= size;
        held.lent += size;
        Some(size as i64)
    }

    fn acquire(&self, size: usize) -> CometResult<i64> {
        let _refill = self.refill.lock();
        loop {
            let (need, ask) = {
                let mut held = self.held.lock();
                if held.kept >= size {
                    held.kept -= size;
                    held.lent += size;
                    let to_release = held.take_excess(self.chunk);
                    drop(held);
                    self.release_excess_or_warn(to_release);
                    return Ok(size as i64);
                }
                let need = size - held.kept;
                let ask = if held.short_remaining > 0 {
                    need
                } else {
                    need.max(self.chunk)
                };
                held.acquiring = true;
                (need, ask)
            };
            let mut guard = AcquiringGuard {
                manager: self,
                active: true,
            };
            let acquired = self.inner.acquire(ask)?;
            let got = granted(ask, acquired);
            guard.active = false;

            let mut held = self.held.lock();
            held.acquiring = false;
            if got < ask {
                held.short_remaining = self.chunk;
            } else {
                held.short_remaining = held.short_remaining.saturating_sub(got);
            }
            held.kept += got;
            if held.kept >= size {
                held.kept -= size;
                held.lent += size;
                let to_release = held.take_excess(self.chunk);
                drop(held);
                self.release_excess_or_warn(to_release);
                return Ok(size as i64);
            }
            if got < need {
                let available = std::mem::take(&mut held.kept);
                held.lent += available;
                drop(held);
                return Ok(available as i64);
            }
            // `got >= need` yet `held.kept < size` means `lent` hit zero during the refill and
            // returned `held.kept` to Spark. Retry with the updated `kept`.
        }
    }

    fn release(&self, size: usize) -> CometResult<()> {
        let to_release = {
            let mut held = self.held.lock();
            held.lent = held.lent.saturating_sub(size);
            if held.acquiring && held.lent > 0 {
                // Hand back only the released bytes so the waiting acquire wakes up without
                // draining the `kept` bytes it is counting on.
                size
            } else {
                held.kept += size;
                held.take_excess(self.chunk)
            }
        };
        if to_release > 0 {
            self.inner.release(to_release)?;
        }
        Ok(())
    }
}

impl Drop for ChunkedManager {
    fn drop(&mut self) {
        let kept = std::mem::take(&mut self.held.get_mut().kept);
        if kept > 0 {
            if let Err(e) = self.inner.release(kept) {
                warn!(
                    "Task {} failed to hand back {kept} kept bytes to Spark: {e:?}",
                    self.task_attempt_id
                );
            }
        }
    }
}

/// `manager`, behind a [`ChunkedManager`] when `chunk` is above zero.
fn with_chunks(
    manager: Box<dyn SparkMemoryManager>,
    chunk: usize,
    task_attempt_id: i64,
) -> Box<dyn SparkMemoryManager> {
    if chunk == 0 {
        manager
    } else {
        Box::new(ChunkedManager::new(manager, chunk, task_attempt_id))
    }
}

/// Calls [`crate::jvm_bridge::CometTaskMemoryManager`] over JNI.
pub(super) struct JniMemoryManager(Arc<Global<JObject<'static>>>);

impl SparkMemoryManager for JniMemoryManager {
    fn acquire(&self, size: usize) -> CometResult<i64> {
        let handle = self.0.as_obj();
        JVMClasses::with_env(|env| unsafe {
            jni_call!(env,
              comet_task_memory_manager(handle).acquire_memory(size as i64) -> i64)
        })
    }

    fn release(&self, size: usize) -> CometResult<()> {
        let handle = self.0.as_obj();
        JVMClasses::with_env(|env| unsafe {
            jni_call!(env, comet_task_memory_manager(handle).release_memory(size as i64) -> ())
        })
    }
}

/// Memory a Comet pool holds from Spark, including any it has recorded without Spark's grant.
///
/// `MemoryPool::grow` must always succeed: DataFusion calls it for memory that already exists,
/// such as a spilled batch read back from disk. When Spark grants less than [`Self::acquire`]
/// asked for, the shortfall is carried as overcommit rather than failing. [`Self::release`] repays
/// it before returning anything to Spark, so Spark is never handed back more than it granted.
/// While any is outstanding, [`Self::try_acquire`] also asks Spark for it, so a pool refuses
/// `try_grow` until Spark can cover both the request and the debt, and the operator spills.
///
/// # Invariant
///
/// Every byte a pool records through this type is backed either by `manager`'s grant or by
/// overcommit, so the bytes lent by `manager` plus `overcommit` equals the bytes recorded and not
/// yet released. When `manager` is a [`ChunkedManager`], Spark itself may also hold additional
/// unused `kept` bytes on the task's behalf. Spark is handed back more than it granted only if a
/// release takes less from `overcommit` than it could. `CometUnifiedMemoryPool` calls in here from
/// several threads without a lock, and updates its own `used` separately, so this rests on three
/// things:
///
/// - `overcommit` only grows by bytes that are being recorded in the same call.
/// - Each repayment takes its share of `overcommit` in a single atomic update, so two concurrent
///   calls can never repay the same debt.
/// - A caller never releases more than it recorded. DataFusion guarantees this, because a shrink
///   cannot exceed the reservation it comes from.
pub(super) struct SparkMemory {
    manager: Box<dyn SparkMemoryManager>,
    overcommit: AtomicUsize,
    task_attempt_id: i64,
}

/// Why [`SparkMemory::try_acquire`] refused a request.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Refusal {
    /// Outstanding overcommit that was asked for on top of the request.
    pub(super) overcommit: usize,
    /// What Spark offered before it was handed back.
    pub(super) granted: usize,
}

impl SparkMemory {
    /// `acquire_chunk_size` is `spark.comet.exec.memoryPool.acquireChunkSize`; zero calls Spark
    /// for every reservation change.
    pub(super) fn new(
        handle: Arc<Global<JObject<'static>>>,
        task_attempt_id: i64,
        acquire_chunk_size: usize,
    ) -> Self {
        let jni = Box::new(JniMemoryManager(handle));
        Self::with_manager(
            with_chunks(jni, acquire_chunk_size, task_attempt_id),
            task_attempt_id,
        )
    }

    pub(super) fn with_manager(manager: Box<dyn SparkMemoryManager>, task_attempt_id: i64) -> Self {
        Self {
            manager,
            overcommit: AtomicUsize::new(0),
            task_attempt_id,
        }
    }

    pub(super) fn task_attempt_id(&self) -> i64 {
        self.task_attempt_id
    }

    /// Acquires `size` bytes plus any outstanding overcommit, or nothing. A full grant repays the
    /// overcommit; a partial one is handed back and reported as a [`Refusal`].
    pub(super) fn try_acquire(&self, size: usize) -> CometResult<Result<(), Refusal>> {
        let debt = self.overcommit.load(Relaxed);
        let request = size.saturating_add(debt);
        let granted = granted(request, self.ask_spark(request)?);
        if granted < request {
            if granted > 0 {
                self.manager.release(granted)?;
            }
            return Ok(Err(Refusal {
                overcommit: debt,
                granted,
            }));
        }
        if debt > 0 {
            // A concurrent release may have repaid part of the debt since it was read, in which
            // case Spark granted more than is still owed and the excess goes back.
            let owed = self.repay(debt);
            if owed < debt {
                self.manager.release(debt - owed)?;
            }
        }
        Ok(Ok(()))
    }

    /// Acquires what Spark will grant toward `size` bytes and carries the rest as overcommit.
    /// Never fails; a failed call to Spark counts as a zero grant.
    pub(super) fn acquire(&self, size: usize) {
        let granted = match self.ask_spark(size) {
            Ok(acquired) => granted(size, acquired),
            Err(e) => {
                warn!(
                    "Task {} failed to acquire {size} bytes from Spark: {e:?}",
                    self.task_attempt_id
                );
                0
            }
        };
        if granted < size {
            self.overcommit.fetch_add(size - granted, Relaxed);
        }
    }

    /// Frees `size` bytes, repaying overcommit before releasing the rest to Spark.
    pub(super) fn release(&self, size: usize) -> CometResult<()> {
        let to_release = size - self.repay(size);
        if to_release > 0 {
            self.manager.release(to_release)?;
        }
        Ok(())
    }

    pub(super) fn overcommit(&self) -> usize {
        self.overcommit.load(Relaxed)
    }

    /// Asks Spark for `size` bytes and returns how many it granted.
    ///
    /// Spark can block the call until other tasks release memory, so it runs in `block_in_place`.
    /// On a Tokio worker that hands the worker's other tasks to another thread while the call
    /// blocks, so they keep running. One of them may be what would release the memory, such as a
    /// task of a released plan that only needs to be cancelled. Bytes the manager already holds
    /// are handed over without calling Spark, so without `block_in_place`.
    fn ask_spark(&self, size: usize) -> CometResult<i64> {
        if let Some(acquired) = self.manager.acquire_cached(size) {
            return Ok(acquired);
        }
        tokio::task::block_in_place(|| self.manager.acquire(size))
    }

    /// Takes up to `size` bytes off the overcommit in one atomic step and returns how many.
    fn repay(&self, size: usize) -> usize {
        let debt = self
            .overcommit
            .update(Relaxed, Relaxed, |debt| debt.saturating_sub(size));
        debt.min(size)
    }
}

/// Clamps Spark's reply to an acquire: it never grants more than asked, and never a negative.
fn granted(requested: usize, acquired: i64) -> usize {
    usize::try_from(acquired).unwrap_or(0).min(requested)
}

/// A stand-in for Spark, shared by the pool tests.
#[cfg(test)]
pub(super) mod fake {
    use super::*;
    use crate::errors::CometError;
    use parking_lot::Mutex;
    use std::sync::atomic::AtomicBool;

    /// Grants up to `limit` bytes in total and records every release. Panics if it is handed
    /// back more than it granted, which is the guarantee the pools must keep.
    #[derive(Default)]
    pub(in crate::execution::memory_pools) struct FakeSpark {
        limit: Mutex<usize>,
        held: Mutex<usize>,
        released: Mutex<Vec<usize>>,
        acquires: AtomicUsize,
        fail: AtomicBool,
        during_acquire: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        after_acquire: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl FakeSpark {
        pub(in crate::execution::memory_pools) fn with(limit: usize) -> Arc<Self> {
            Arc::new(Self {
                limit: Mutex::new(limit),
                ..Default::default()
            })
        }

        pub(in crate::execution::memory_pools) fn failing() -> Arc<Self> {
            Arc::new(Self {
                fail: AtomicBool::new(true),
                ..Default::default()
            })
        }

        pub(in crate::execution::memory_pools) fn set_failing(&self, fail: bool) {
            self.fail.store(fail, Relaxed);
        }

        pub(in crate::execution::memory_pools) fn set_limit(&self, limit: usize) {
            *self.limit.lock() = limit;
        }

        /// Runs `f` inside the next acquire, before Spark answers. That is where a call from
        /// another thread lands while this one waits on JNI.
        pub(in crate::execution::memory_pools) fn during_next_acquire(
            &self,
            f: impl FnOnce() + Send + 'static,
        ) {
            *self.during_acquire.lock() = Some(Box::new(f));
        }

        /// Runs `f` inside the next acquire, after Spark decides its grant but before returning.
        pub(in crate::execution::memory_pools) fn after_next_acquire(
            &self,
            f: impl FnOnce() + Send + 'static,
        ) {
            *self.after_acquire.lock() = Some(Box::new(f));
        }

        /// Bytes granted and not yet handed back.
        pub(in crate::execution::memory_pools) fn held(&self) -> usize {
            *self.held.lock()
        }

        pub(in crate::execution::memory_pools) fn released(&self) -> Vec<usize> {
            self.released.lock().clone()
        }

        /// Calls to `acquire`.
        pub(in crate::execution::memory_pools) fn acquires(&self) -> usize {
            self.acquires.load(Relaxed)
        }

        pub(in crate::execution::memory_pools) fn memory(self: &Arc<Self>) -> SparkMemory {
            SparkMemory::with_manager(Box::new(Arc::clone(self)), 0)
        }
    }

    impl SparkMemoryManager for Arc<FakeSpark> {
        fn acquire(&self, size: usize) -> CometResult<i64> {
            // Run before taking any other lock, so `f` can call back into this fake.
            let during = self.during_acquire.lock().take();
            if let Some(f) = during {
                f();
            }
            self.acquires.fetch_add(1, Relaxed);
            if self.fail.load(Relaxed) {
                return Err(CometError::Internal("jni".to_string()));
            }
            let limit = *self.limit.lock();
            let granted = {
                let mut held = self.held.lock();
                let granted = size.min(limit.saturating_sub(*held));
                *held += granted;
                granted
            };
            let after = self.after_acquire.lock().take();
            if let Some(f) = after {
                f();
            }
            Ok(granted as i64)
        }

        fn release(&self, size: usize) -> CometResult<()> {
            let mut held = self.held.lock();
            assert!(
                size <= *held,
                "Spark was handed back {size} bytes but only granted {held}"
            );
            *held -= size;
            self.released.lock().push(size);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake::FakeSpark;
    use super::*;

    #[test]
    fn try_acquire_hands_back_a_partial_grant() {
        let fake = FakeSpark::with(40);
        let spark = fake.memory();
        assert_eq!(
            spark.try_acquire(100).unwrap(),
            Err(Refusal {
                overcommit: 0,
                granted: 40
            })
        );
        assert_eq!(fake.released(), vec![40]);
        assert_eq!(spark.try_acquire(40).unwrap(), Ok(()));
        assert_eq!(fake.held(), 40);
        assert_eq!(spark.overcommit(), 0);
    }

    #[test]
    fn release_repays_overcommit_before_returning_bytes_to_spark() {
        let fake = FakeSpark::with(40);
        let spark = fake.memory();
        spark.acquire(100);
        assert_eq!(spark.overcommit(), 60);
        spark.release(30).unwrap();
        assert_eq!(spark.overcommit(), 30);
        assert!(fake.released().is_empty());
        spark.release(70).unwrap();
        assert_eq!(spark.overcommit(), 0);
        // Spark gets back exactly the 40 bytes it granted.
        assert_eq!(fake.released(), vec![40]);
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn try_acquire_asks_for_the_overcommit_too() {
        let fake = FakeSpark::with(40);
        let spark = fake.memory();
        spark.acquire(100);
        // Spark has nothing left for the request, let alone the 60 bytes owed.
        assert_eq!(
            spark.try_acquire(10).unwrap(),
            Err(Refusal {
                overcommit: 60,
                granted: 0
            })
        );
        fake.set_limit(200);
        assert_eq!(spark.try_acquire(10).unwrap(), Ok(()));
        assert_eq!(spark.overcommit(), 0);
        assert_eq!(fake.held(), 110);
        spark.release(110).unwrap();
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn try_acquire_hands_back_debt_repaid_by_a_concurrent_release() {
        let fake = FakeSpark::with(40);
        let spark = Arc::new(fake.memory());
        spark.acquire(100);
        fake.set_limit(200);
        // try_acquire reads 60 bytes owed and asks Spark for them with the request. Before
        // Spark answers, another consumer shrinks by 30, which repays half of that debt.
        let other = Arc::clone(&spark);
        fake.during_next_acquire(move || other.release(30).unwrap());
        assert_eq!(spark.try_acquire(10).unwrap(), Ok(()));
        assert_eq!(spark.overcommit(), 0);
        // Spark granted 70 bytes where 40 were still needed, and gets the other 30 back.
        assert_eq!(fake.released(), vec![30]);
        // 70 bytes of the first acquire and all 10 of the second are still recorded.
        assert_eq!(fake.held(), 80);
        spark.release(80).unwrap();
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn failed_acquire_is_all_overcommit() {
        let fake = FakeSpark::failing();
        let spark = fake.memory();
        spark.acquire(64);
        assert_eq!(spark.overcommit(), 64);
        spark.release(64).unwrap();
        assert!(fake.released().is_empty());
    }

    #[test]
    fn granted_is_clamped_to_the_request() {
        assert_eq!(granted(100, 40), 40);
        assert_eq!(granted(100, 150), 100);
        assert_eq!(granted(100, -1), 0);
    }

    fn chunked(fake: &Arc<FakeSpark>, chunk: usize) -> ChunkedManager {
        ChunkedManager::new(Box::new(Arc::clone(fake)), chunk, 0)
    }

    #[test]
    fn chunk_zero_calls_spark_for_every_change() {
        let fake = FakeSpark::with(1000);
        let m = with_chunks(Box::new(Arc::clone(&fake)), 0, 0);
        assert_eq!(m.acquire_cached(10), None);
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(fake.held(), 10);
        m.release(10).unwrap();
        assert_eq!(fake.released(), vec![10]);
        assert_eq!(fake.acquires(), 1);
        drop(m);
        assert_eq!(fake.released(), vec![10]);
    }

    #[test]
    fn a_positive_chunk_asks_spark_for_a_whole_chunk() {
        let fake = FakeSpark::with(1000);
        let m = with_chunks(Box::new(Arc::clone(&fake)), 100, 0);
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(fake.held(), 100);
        assert_eq!(m.acquire_cached(90), Some(90));
    }

    #[test]
    fn small_acquires_are_served_from_one_chunk() {
        let fake = FakeSpark::with(1 << 30);
        let m = chunked(&fake, 1000);
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(fake.held(), 1000);
        for _ in 0..99 {
            assert_eq!(m.acquire_cached(10), Some(10));
        }
        assert_eq!(m.acquire_cached(10), None);
        assert_eq!(fake.acquires(), 1);
    }

    #[test]
    fn releases_keep_at_most_two_chunks_and_drop_hands_back_the_rest() {
        let fake = FakeSpark::with(1 << 30);
        let m = chunked(&fake, 1000);
        // More than a chunk is asked for as is.
        assert_eq!(m.acquire(5000).unwrap(), 5000);
        assert_eq!(fake.held(), 5000);
        m.release(1500).unwrap();
        assert!(fake.released().is_empty());
        m.release(1000).unwrap();
        assert_eq!(fake.released(), vec![1500]);
        // The pool still holds 100, so one chunk is kept.
        m.release(2400).unwrap();
        assert_eq!(fake.released(), vec![1500, 2400]);
        assert_eq!(fake.held(), 1100);
        drop(m);
        assert_eq!(fake.released(), vec![1500, 2400, 1000]);
        assert_eq!(fake.held(), 100);
    }

    #[test]
    fn exactly_two_chunks_are_kept() {
        let fake = FakeSpark::with(1 << 30);
        let m = chunked(&fake, 1000);
        assert_eq!(m.acquire(3000).unwrap(), 3000);
        m.release(2000).unwrap();
        assert!(fake.released().is_empty());
        m.release(1).unwrap();
        assert_eq!(fake.released(), vec![1001]);
    }

    #[test]
    fn a_failed_acquire_hands_kept_bytes_back_once_the_pool_holds_nothing() {
        let fake = FakeSpark::with(1 << 30);
        let m = Arc::new(chunked(&fake, 1000));
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(fake.held(), 1000);
        // Another thread gives everything back while this acquire waits on Spark, which then
        // fails. The 990 kept bytes must go back to Spark during the release itself (not wait for
        // the blocked acquire to return), and `acquiring` must clear so later acquires keep chunks.
        let other = Arc::clone(&m);
        let fake_in_cb = Arc::clone(&fake);
        fake.during_next_acquire(move || {
            other.release(10).unwrap();
            assert_eq!(fake_in_cb.held(), 0);
        });
        fake.set_failing(true);
        assert!(m.acquire(2000).is_err());
        assert_eq!(fake.held(), 0);
        fake.set_failing(false);
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(fake.held(), 1000);
        // A refill that fails while bytes are still lent must still clear `acquiring`, so
        // `acquire_cached` can serve from the remaining kept bytes immediately afterwards.
        fake.set_failing(true);
        assert!(m.acquire(2000).is_err());
        fake.set_failing(false);
        assert_eq!(m.acquire_cached(10), Some(10));
        m.release(20).unwrap();
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn kept_bytes_go_back_to_spark_once_the_pool_holds_nothing() {
        let fake = FakeSpark::with(1 << 30);
        let m = chunked(&fake, 1000);
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(m.acquire_cached(20), Some(20));
        assert_eq!(fake.held(), 1000);
        m.release(10).unwrap();
        assert_eq!(fake.held(), 1000);
        // Spark counts bytes a task still holds when it ends as leaked, and the manager can be
        // dropped after that, so they go back as soon as the pool has given everything back.
        m.release(20).unwrap();
        assert_eq!(fake.held(), 0);
        assert_eq!(fake.released(), vec![1000]);
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(fake.held(), 1000);
        drop(m);
        assert_eq!(fake.held(), 10);
    }

    #[test]
    fn a_short_grant_stops_keeping_bytes() {
        let fake = FakeSpark::with(500);
        let m = chunked(&fake, 1000);
        // A chunk is asked for and 500 granted: enough for the request, but Spark is short, so
        // the other 400 go back at once.
        assert_eq!(m.acquire(100).unwrap(), 100);
        assert_eq!(fake.held(), 100);
        assert_eq!(fake.released(), vec![400]);
        m.release(100).unwrap();
        assert_eq!(fake.held(), 0);
        // Only what is needed is asked for, and a partial grant is passed on whole.
        fake.set_limit(50);
        assert_eq!(m.acquire(100).unwrap(), 50);
        assert_eq!(fake.held(), 50);
        // Back-off stays active across small whole grants until a full chunk has been granted
        // whole since the last short grant.
        fake.set_limit(1 << 30);
        m.release(50).unwrap();
        assert_eq!(m.acquire(100).unwrap(), 100);
        assert_eq!(fake.held(), 100);
        assert_eq!(m.acquire(100).unwrap(), 100);
        assert_eq!(fake.held(), 200);
        assert_eq!(m.acquire(800).unwrap(), 800);
        assert_eq!(fake.held(), 1000);
        // Now 1000 bytes have been granted whole, so chunking resumes on the next acquire.
        assert_eq!(m.acquire(10).unwrap(), 10);
        assert_eq!(fake.held(), 2000);
    }

    #[test]
    fn a_release_during_an_acquire_goes_straight_to_spark() {
        let fake = FakeSpark::with(170);
        let m = Arc::new(chunked(&fake, 100));
        assert_eq!(m.acquire(150).unwrap(), 150);
        assert_eq!(fake.held(), 150);
        // While another thread waits inside Spark for 120 bytes (with only 20 free), a release of
        // 100 from the same task must go straight to Spark rather than sitting in `kept`.
        let other = Arc::clone(&m);
        fake.during_next_acquire(move || other.release(100).unwrap());
        assert_eq!(m.acquire(120).unwrap(), 120);
        assert_eq!(fake.released(), vec![100]);
        assert_eq!(fake.held(), 170);
        m.release(170).unwrap();
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn a_release_during_a_short_chunk_grant_does_not_cause_a_false_refusal() {
        // Chunk is 800, limit is 1200. First acquire takes 300 (leaving 500 kept, 800 held).
        let fake = FakeSpark::with(1200);
        let m = Arc::new(chunked(&fake, 800));
        assert_eq!(m.acquire(300).unwrap(), 300);
        assert_eq!(fake.held(), 800);
        // Next acquire wants 600 (needs 100 more, asks for chunk 800). Spark only has 400 free
        // so it grants 400 (short of 800, but 500 kept + 400 granted = 900 >= 600). Before
        // acquire returns, another thread releases 100 while 200 remain lent: that release must
        // hand back only its 100 bytes and leave the 500 kept bytes for the waiting acquire.
        let other = Arc::clone(&m);
        fake.after_next_acquire(move || other.release(100).unwrap());
        let acquires_before = fake.acquires();
        assert_eq!(m.acquire(600).unwrap(), 600);
        assert_eq!(fake.acquires(), acquires_before + 1);
        assert_eq!(fake.held(), 800);
        m.release(800).unwrap();
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn a_short_chunk_grant_retries_after_release_empties_the_pool() {
        let fake = FakeSpark::with(1200);
        let m = Arc::new(chunked(&fake, 800));
        assert_eq!(m.acquire(300).unwrap(), 300);
        assert_eq!(fake.held(), 800);
        // Next acquire wants 600 (needs 100 more, asks for chunk 800). Spark grants 400 (short
        // of 800, but >= the 100 needed), then another thread releases all 300 lent bytes so the
        // 500 kept bytes also go back to Spark. Acquire must retry for the remaining 200 rather
        // than returning a partial 400.
        let other = Arc::clone(&m);
        fake.after_next_acquire(move || other.release(300).unwrap());
        assert_eq!(m.acquire(600).unwrap(), 600);
        assert_eq!(fake.held(), 600);
        m.release(600).unwrap();
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn overlapping_acquires_serialize_refills_and_reuse_chunks() {
        use std::sync::Barrier;
        use std::time::Duration;

        struct SlowSpark {
            fake: Arc<FakeSpark>,
            in_flight: AtomicUsize,
            max_in_flight: Arc<AtomicUsize>,
        }

        impl SparkMemoryManager for SlowSpark {
            fn acquire(&self, size: usize) -> CometResult<i64> {
                let current = self.in_flight.fetch_add(1, Relaxed) + 1;
                self.max_in_flight.fetch_max(current, Relaxed);
                std::thread::sleep(Duration::from_millis(1));
                let res = self.fake.acquire(size);
                self.in_flight.fetch_sub(1, Relaxed);
                res
            }

            fn release(&self, size: usize) -> CometResult<()> {
                self.fake.release(size)
            }
        }

        let fake = FakeSpark::with(1 << 20);
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let m = Arc::new(ChunkedManager::new(
            Box::new(SlowSpark {
                fake: Arc::clone(&fake),
                in_flight: AtomicUsize::new(0),
                max_in_flight: Arc::clone(&max_in_flight),
            }),
            4096,
            0,
        ));
        let barrier = Arc::new(Barrier::new(4));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let m = Arc::clone(&m);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    for _ in 0..50 {
                        assert_eq!(m.acquire(64).unwrap(), 64);
                    }
                    for _ in 0..50 {
                        m.release(64).unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(max_in_flight.load(Relaxed), 1);
        // 200 acquires * 64 = 12,800 bytes total across 4 KiB chunks should take far fewer than
        // 200 Spark calls even with 4 threads racing on a slow acquire.
        assert!(
            fake.acquires() <= 10,
            "expected serialized refills to reuse chunks, got {} Spark acquires",
            fake.acquires()
        );
        assert_eq!(fake.held(), 0);
    }

    /// Counts the acquires that may block on Spark.
    struct CountedAcquires(ChunkedManager, Arc<AtomicUsize>);

    impl SparkMemoryManager for CountedAcquires {
        fn acquire(&self, size: usize) -> CometResult<i64> {
            self.1.fetch_add(1, Relaxed);
            self.0.acquire(size)
        }

        fn release(&self, size: usize) -> CometResult<()> {
            self.0.release(size)
        }

        fn acquire_cached(&self, size: usize) -> Option<i64> {
            self.0.acquire_cached(size)
        }
    }

    #[test]
    fn spark_memory_takes_kept_bytes_without_a_blocking_call() {
        let fake = FakeSpark::with(1 << 20);
        let blocking = Arc::new(AtomicUsize::new(0));
        let manager = CountedAcquires(chunked(&fake, 4096), Arc::clone(&blocking));
        let spark = SparkMemory::with_manager(Box::new(manager), 0);
        for _ in 0..8 {
            assert_eq!(spark.try_acquire(512).unwrap(), Ok(()));
        }
        assert_eq!(blocking.load(Relaxed), 1);
        assert_eq!(fake.held(), 4096);
        for _ in 0..7 {
            spark.release(512).unwrap();
        }
        assert_eq!(fake.held(), 4096);
        spark.release(512).unwrap();
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn spark_memory_overcommit_still_works_through_chunks() {
        let fake = FakeSpark::with(40);
        let spark = SparkMemory::with_manager(Box::new(chunked(&fake, 4096)), 0);
        spark.acquire(100);
        assert_eq!(spark.overcommit(), 60);
        assert_eq!(fake.held(), 40);
        spark.release(100).unwrap();
        assert_eq!(spark.overcommit(), 0);
        assert_eq!(fake.held(), 0);
        assert_eq!(
            spark.try_acquire(100).unwrap(),
            Err(Refusal {
                overcommit: 0,
                granted: 40
            })
        );
        assert_eq!(fake.held(), 0);
    }

    #[test]
    fn a_partial_grant_includes_the_kept_bytes() {
        let fake = FakeSpark::with(100);
        let spark = SparkMemory::with_manager(Box::new(chunked(&fake, 100)), 0);
        // 20 lent and 80 kept, and Spark has nothing left.
        assert_eq!(spark.try_acquire(20).unwrap(), Ok(()));
        assert_eq!(fake.held(), 100);
        assert_eq!(
            spark.try_acquire(200).unwrap(),
            Err(Refusal {
                overcommit: 0,
                granted: 80
            })
        );
        assert_eq!(fake.held(), 20);
    }

    #[test]
    fn grow_uses_the_kept_bytes_before_overcommitting() {
        let fake = FakeSpark::with(100);
        let spark = SparkMemory::with_manager(Box::new(chunked(&fake, 100)), 0);
        assert_eq!(spark.try_acquire(20).unwrap(), Ok(()));
        spark.acquire(200);
        assert_eq!(spark.overcommit(), 120);
        assert_eq!(fake.held(), 100);
    }

    #[test]
    fn concurrent_changes_through_chunks_hand_spark_back_exactly_what_it_granted() {
        concurrent_changes_through_chunks(1 << 20);
    }

    /// The same with Spark short of memory, so short grants, overcommit and its repayment run
    /// concurrently too.
    #[test]
    fn concurrent_changes_through_chunks_while_spark_is_short() {
        concurrent_changes_through_chunks(64 << 10);
    }

    fn concurrent_changes_through_chunks(limit: usize) {
        let fake = FakeSpark::with(limit);
        let spark = Arc::new(SparkMemory::with_manager(Box::new(chunked(&fake, 4096)), 0));
        let threads: Vec<_> = (0..8u64)
            .map(|t| {
                let spark = Arc::clone(&spark);
                std::thread::spawn(move || {
                    let mut held = Vec::new();
                    let mut x = 13 + t;
                    for i in 0..20_000u64 {
                        x = x
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        let size = 1 + (x >> 33) as usize % 3000;
                        if i % 3 == 2 {
                            spark.acquire(size);
                            held.push(size);
                        } else if spark.try_acquire(size).unwrap().is_ok() {
                            held.push(size);
                        }
                        if held.len() > 20 || (x >> 20) % 2 == 0 {
                            if let Some(n) = held.pop() {
                                spark.release(n).unwrap();
                            }
                        }
                    }
                    for n in held {
                        spark.release(n).unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(spark.overcommit(), 0);
        assert_eq!(fake.held(), 0);
        drop(Arc::into_inner(spark).unwrap());
        assert_eq!(fake.held(), 0);
    }

    /// Spark can block an acquire until another task releases memory, and Comet acquires on Tokio
    /// workers. The worker's other tasks have to keep running meanwhile, since one of them may be
    /// what would release the memory.
    #[test]
    fn a_blocked_acquire_leaves_its_worker_running_other_tasks() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let fake = FakeSpark::with(100);
        let spark = Arc::new(fake.memory());
        let (blocked_tx, blocked_rx) = std::sync::mpsc::channel();
        let (released_tx, released_rx) = std::sync::mpsc::channel::<()>();
        // Spark waits until a task that needs the only worker releases memory.
        fake.during_next_acquire(move || {
            blocked_tx.send(()).unwrap();
            released_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("the worker ran nothing else while the acquire blocked");
        });
        let acquiring = {
            let spark = Arc::clone(&spark);
            runtime.spawn(async move { spark.try_acquire(10) })
        };
        blocked_rx.recv().unwrap();
        runtime.spawn(async move { released_tx.send(()).unwrap() });

        assert_eq!(runtime.block_on(acquiring).unwrap().unwrap(), Ok(()));
        assert_eq!(fake.held(), 10);
    }
}
