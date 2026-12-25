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

//! Optional Java 25 binding for pulling batches from a plan created by Native.createPlan.

use super::{
    execute_plan, export_batch, get_execution_context, update_metrics, with_execution_trace,
    ExecutionContext, JVMClasses,
};
use crate::errors::{catch_native, try_unwrap_or_throw, CometError, CometResult};
use crate::jvm_bridge::bindings::{objects::JClass, sys::jlong, EnvUnowned};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};

/// Returns a row count, -1 at EOF, -2 for a plan error, or -3 for an invalid handle.
///
/// # Safety
/// The caller exclusively owns a live plan from `Native.createPlan`. For nonzero `count`,
/// the two tables must each hold that many readable addresses of distinct, empty, writable
/// ArrowArray and ArrowSchema structs. Release all populated structs, even on failure.
#[no_mangle]
pub unsafe extern "C" fn comet_execute_plan_v1(
    stage_id: i32,
    partition: i32,
    exec_context: i64,
    array_addrs: *const i64,
    schema_addrs: *const i64,
    count: i32,
) -> i64 {
    let plan = exec_context as *mut ExecutionContext;
    if plan.is_null() || !plan.is_aligned() {
        return -3;
    }
    let ctx = unsafe { &mut *plan };
    if ctx.ffm_error.is_some() {
        return -2;
    }
    let result = catch_native(std::panic::AssertUnwindSafe(|| {
        let count = usize::try_from(count)
            .map_err(|_| CometError::Internal("Negative FFM column count".to_string()))?;
        let arrays = unsafe { ffm_addresses::<FFI_ArrowArray>(array_addrs, count)? };
        let schemas = unsafe { ffm_addresses::<FFI_ArrowSchema>(schema_addrs, count)? };
        with_execution_trace(ctx, |ctx| {
            let mut publish = |ctx: &ExecutionContext| {
                if ctx.metrics.is_none() {
                    return Ok(());
                }
                JVMClasses::with_env(|env| update_metrics(env, ctx))
            };
            match execute_plan(ctx, stage_id, partition, &mut publish)? {
                Some(batch) => unsafe { export_batch(arrays, schemas, batch, ctx.debug_native) },
                None => Ok(-1),
            }
        })
    }));
    match result {
        Ok(rows) => rows,
        Err(failure) => {
            // The error may own a JVM throwable. Plan teardown also frees an unclaimed error.
            ctx.ffm_error = Some(Box::new(failure.error));
            -2
        }
    }
}

/// # Safety
/// A nonempty table must be readable for `count` entries throughout the returned borrow.
unsafe fn ffm_addresses<'a, T>(table: *const i64, count: usize) -> CometResult<&'a [i64]> {
    if count == 0 {
        // Spark's count-only scans need no addresses. Even an empty Rust slice cannot be null.
        return Ok(&[]);
    }
    if table.is_null()
        || !table.is_aligned()
        || count > isize::MAX as usize / std::mem::size_of::<i64>()
    {
        return Err(CometError::Internal(
            "Invalid FFM address table".to_string(),
        ));
    }
    let addresses = unsafe { std::slice::from_raw_parts(table, count) };
    if addresses
        .iter()
        .any(|&addr| addr == 0 || !(addr as *mut T).is_aligned())
    {
        return Err(CometError::Internal(
            "Invalid FFM Arrow address".to_string(),
        ));
    }
    Ok(addresses)
}

/// # Safety
/// `plan` must still belong to the iterator that received -2 from `comet_execute_plan_v1`.
#[export_name = "comet_BatchBinding_raiseError_v1"]
pub unsafe extern "C" fn raise_error(e: EnvUnowned, _class: JClass, plan: jlong) {
    try_unwrap_or_throw(&e, |_| {
        let ctx = get_execution_context(plan)?;
        match ctx.ffm_error.take() {
            Some(error) => Err(*error),
            None => Err(CometError::Internal("No pending FFM error".to_string())),
        }
    })
}
