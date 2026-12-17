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
//! Spark SQL on [Apache DataFusion Ballista], with the Spark functions of [datafusion-spark].
//! Unit tests of the sqllogictest runner's formatting, which runs without a test harness.

#[path = "sqllogictests/format.rs"]
#[allow(dead_code)]
mod format;

use format::{java_double, java_float};

#[test]
fn doubles_print_as_java_does() {
    for (v, java) in [
        (0.0, "0.0"),
        (-0.0, "-0.0"),
        (1.0, "1.0"),
        (100.0, "100.0"),
        (1234.5, "1234.5"),
        (0.001, "0.001"),
        (0.0001, "1.0E-4"),
        (1.25e-5, "1.25E-5"),
        (9999999.0, "9999999.0"),
        (1e7, "1.0E7"),
        (1.0e10, "1.0E10"),
        (-2.75, "-2.75"),
        (0.1 + 0.2, "0.30000000000000004"),
        (f64::MAX, "1.7976931348623157E308"),
    ] {
        assert_eq!(java_double(v), java, "{v}");
    }
    assert_eq!(java_float(0.1), "0.1");
    assert_eq!(java_float(1.0e10), "1.0E10");
    assert_eq!(java_double(f64::NAN), "NaN");
    assert_eq!(java_double(f64::NEG_INFINITY), "-Infinity");
}
