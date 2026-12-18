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

//! A Spark Connect server: PySpark and the other Spark Connect clients run their queries on a
//! Spark SQL session of this crate.

mod catalog;
mod config;
mod ddl;
mod error;
mod plan;
mod select;
mod service;
mod show;
mod stat;
mod subquery;
mod types;
mod write;

#[allow(clippy::all, missing_docs, rustdoc::all)]
pub mod proto {
    tonic::include_proto!("spark.connect");
}

pub use service::{Backend, SparkConnectServer};
