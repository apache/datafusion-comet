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

//! Checks that a `datafusion-spark` function returns the same results as the Comet kernel it
//! replaces. To cover another function, add a test that calls [`assert_same`] with the shared
//! inputs for its argument types. Remove the test together with the Comet kernel.
//!
//! This compares two Rust implementations. Agreement with Spark is covered by the SQL file tests.

use crate::json_funcs::json_array_length::JsonArrayLength as CometJsonArrayLength;
use arrow::array::{ArrayRef, LargeStringArray, StringArray};
use arrow::datatypes::Field;
use datafusion::common::{Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_spark::function::json::json_array_length::JsonArrayLength;
use std::sync::Arc;

fn run(udf: &dyn ScalarUDFImpl, args: &[ColumnarValue], rows: usize) -> Result<ArrayRef> {
    let types: Vec<_> = args.iter().map(|a| a.data_type()).collect();
    let arg_fields = types
        .iter()
        .map(|t| Arc::new(Field::new("arg", t.clone(), true)))
        .collect();
    udf.invoke_with_args(ScalarFunctionArgs {
        args: args.to_vec(),
        arg_fields,
        number_rows: rows,
        return_field: Arc::new(Field::new("result", udf.return_type(&types)?, true)),
        config_options: Arc::new(ConfigOptions::default()),
    })?
    .into_array(rows)
}

/// Asserts that both functions return the same type, values and nulls, or both fail. At least one
/// input must succeed, so that a mistake in the arguments does not pass as agreement. Runs
/// `columns` as one batch, then each row as scalar arguments, which kernels often handle in a
/// separate code path.
fn assert_same(comet: &dyn ScalarUDFImpl, upstream: &dyn ScalarUDFImpl, columns: &[ArrayRef]) {
    let compare = |label: &str, args: &[ColumnarValue], rows: usize| match (
        run(comet, args, rows),
        run(upstream, args, rows),
    ) {
        (Ok(c), Ok(u)) => {
            assert_eq!(&c, &u, "{}: {label}", comet.name());
            true
        }
        (Err(_), Err(_)) => false,
        (c, u) => panic!("{}: {label}: Comet {c:?}, upstream {u:?}", comet.name()),
    };

    let rows = columns[0].len();
    let batch: Vec<_> = columns.iter().cloned().map(ColumnarValue::Array).collect();
    let mut any_succeeded = compare("batch", &batch, rows);

    for row in 0..rows {
        let scalars: Vec<_> = columns
            .iter()
            .map(|c| ColumnarValue::Scalar(ScalarValue::try_from_array(c, row).unwrap()))
            .collect();
        any_succeeded |= compare(&format!("scalar row {row}"), &scalars, 1);
    }
    assert!(any_succeeded, "{}: every input failed", comet.name());
}

/// String edge cases, as one column per string type.
fn strings() -> Vec<ArrayRef> {
    let mut values: Vec<Option<String>> = [
        "",
        " ",
        "abc",
        "é日本🎉",
        "a\0b",
        // JSON arrays
        "[]",
        " \t\r\n[ 1 , 2 ] ",
        "[1,2,3]",
        r#"["a","é日本","\u00e9","\"",null,true,-1.5e10]"#,
        r#"[[1,2],[],{"a":[1,2,3]}]"#,
        "[1,2,3] trailing",
        "[1][2,3]",
        // other JSON values
        r#"{"a":[1,2]}"#,
        r#""[1,2]""#,
        "1",
        "null",
        "true",
        // malformed JSON
        "[",
        "]",
        "[1,2",
        "[1,]",
        "[,1]",
        "[1 2]",
        "[01]",
        "[NaN]",
        "['a']",
        "[\"a\nb\"]",
        r#"["\x"]"#,
        r#"["\ud800"]"#,
        "\u{feff}[1]",
    ]
    .into_iter()
    .map(|s| Some(s.to_string()))
    .collect();
    // Jackson, which Spark uses, stops at 1000 nesting levels and 1000-digit numbers
    values.push(Some("[".repeat(1001) + &"]".repeat(1001)));
    values.push(Some(format!("[{}]", "1".repeat(1001))));
    values.push(Some(format!("[{}1]", "1,".repeat(10_000))));
    values.push(None);

    vec![
        Arc::new(StringArray::from(values.clone())),
        Arc::new(LargeStringArray::from(values)),
    ]
}

#[test]
fn json_array_length() {
    for column in strings() {
        assert_same(
            &CometJsonArrayLength::default(),
            &JsonArrayLength::default(),
            &[column],
        );
    }
}
