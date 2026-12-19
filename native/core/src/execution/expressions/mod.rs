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

//! Builders that convert Spark protobuf expressions into DataFusion physical expressions

pub mod arithmetic;
pub mod bitwise;
pub mod comparison;
pub mod logical;
pub mod map_entries;
pub mod nullcheck;
pub mod partition;
pub mod random;
pub mod sliced;
pub mod strings;
pub mod temporal;

pub use datafusion_comet_spark_expr::EvalMode;

// Re-export the extract_expr macro for convenience in expression builders
pub use crate::extract_expr;
