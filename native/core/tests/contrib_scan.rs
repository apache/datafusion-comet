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

//! This integration test links Comet as an rlib from a separate crate.

use std::sync::Arc;

use comet::execution::contrib_scan::{self, NativeScanProvider, SCAN_PROVIDERS};
use datafusion::arrow::datatypes::Schema;
use datafusion::physical_plan::empty::EmptyExec;

const URL: &str = "type.googleapis.com/test.ExampleScan";

#[linkme::distributed_slice(SCAN_PROVIDERS)]
static READER: NativeScanProvider = NativeScanProvider {
    type_url: URL,
    plan: |payload| {
        let partitions = usize::from(payload[0]);
        Ok(Arc::new(
            EmptyExec::new(Arc::new(Schema::empty())).with_partitions(partitions),
        ))
    },
};

#[test]
fn plans_a_provider_linked_from_another_crate() {
    let plan = contrib_scan::plan(URL, &[1]).unwrap();
    assert!(plan.is::<EmptyExec>());
    assert!(contrib_scan::plan("type.googleapis.com/other.ExampleScan", &[1]).is_err());
}

#[test]
fn rejects_a_provider_that_would_drop_partitions() {
    let error = contrib_scan::plan(URL, &[2]).unwrap_err().to_string();
    assert!(error.contains(URL));
    assert!(error.contains("2 output partitions"));
}
