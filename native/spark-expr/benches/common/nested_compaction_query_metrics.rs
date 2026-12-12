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

use std::alloc::{GlobalAlloc, Layout, System};
use std::io;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

pub const TRACK_ALLOCATIONS: bool = option_env!("COMET_BENCH_TRACK_ALLOCATIONS").is_some();

struct AccountingAllocator;

#[global_allocator]
static ALLOCATOR: AccountingAllocator = AccountingAllocator;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn change_live(old_size: usize, new_size: usize) {
    if new_size > old_size {
        let growth = new_size - old_size;
        let before = LIVE.fetch_add(growth, Relaxed);
        PEAK.fetch_max(before + growth, Relaxed);
    } else {
        LIVE.fetch_sub(old_size - new_size, Relaxed);
    }
}

// SAFETY: allocation, alignment, and pointer ownership are delegated to System. Counters
// describe requested live bytes, excluding internal platform realloc copies and rounding.
unsafe impl GlobalAlloc for AccountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if TRACK_ALLOCATIONS && !ptr.is_null() {
            change_live(0, layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if TRACK_ALLOCATIONS && !ptr.is_null() {
            change_live(0, layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if TRACK_ALLOCATIONS {
            change_live(layout.size(), 0);
        }
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let ptr = unsafe { System.realloc(ptr, layout, size) };
        if TRACK_ALLOCATIONS && !ptr.is_null() {
            change_live(layout.size(), size);
        }
        ptr
    }
}

pub struct AllocationWindow(usize);

impl AllocationWindow {
    /// Call after the prior runtime has joined all of its workers.
    pub fn start() -> Self {
        let base = LIVE.load(Relaxed);
        PEAK.store(base, Relaxed);
        Self(base)
    }

    pub fn finish(self) -> (usize, usize) {
        (self.0, PEAK.load(Relaxed))
    }
}

pub fn cpu_time() -> io::Result<Duration> {
    let mut usage = MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage initializes the output value on success.
    let usage = unsafe {
        if libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        usage.assume_init()
    };
    let duration = |t: libc::timeval| Duration::new(t.tv_sec as u64, t.tv_usec as u32 * 1000);
    Ok(duration(usage.ru_utime) + duration(usage.ru_stime))
}

pub fn check_counters() {
    if TRACK_ALLOCATIONS {
        let window = AllocationWindow::start();
        let layout = Layout::from_size_align(128, 64).unwrap();
        // SAFETY: the allocation and realloc use matching layouts. Each call is made directly
        // to the benchmark allocator so an optimizing compiler cannot elide the check.
        unsafe {
            let ptr = ALLOCATOR.alloc_zeroed(layout);
            assert!(!ptr.is_null());
            let ptr = ALLOCATOR.realloc(ptr, layout, 512);
            assert!(!ptr.is_null());
            assert_eq!(ptr.align_offset(64), 0);
            let ptr = ALLOCATOR.realloc(ptr, Layout::from_size_align(512, 64).unwrap(), 256);
            assert!(!ptr.is_null());
            ALLOCATOR.dealloc(ptr, Layout::from_size_align(256, 64).unwrap());
        }
        let (base, peak) = window.finish();
        assert_eq!(peak - base, 512);
        assert_eq!(LIVE.load(Relaxed), base);
    }
}
