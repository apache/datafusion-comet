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

mod planner;

use std::ffi::c_void;

use comet::execution::contrib_scan::{self, NativeScanProvider};
use jni::sys::{jint, JavaVM, JNI_ERR, JNI_VERSION_1_8};

static SCANS: &[NativeScanProvider] = &[NativeScanProvider {
    type_url: "type.googleapis.com/comet.contrib.lance.LanceScan",
    capabilities: &["lance-reader"],
    plan: planner::plan_lance_scan,
}];

#[no_mangle]
pub extern "system" fn JNI_OnLoad(_vm: *mut JavaVM, _reserved: *mut c_void) -> jint {
    match std::panic::catch_unwind(|| contrib_scan::install(SCANS)) {
        Ok(Ok(())) => JNI_VERSION_1_8,
        _ => JNI_ERR,
    }
}
