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

//! Errors in the form Spark Connect clients turn into Spark's exception classes: a
//! `google.rpc.ErrorInfo` whose `classes` name the JVM exception and its superclasses.

use std::collections::HashMap;

use datafusion::arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use prost::Message;
use tonic::{Code, Status};

#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

#[derive(Clone, PartialEq, Message)]
struct ErrorInfo {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(map = "string, string", tag = "3")]
    metadata: HashMap<String, String>,
}

pub fn spark_status(classes: &[&str], error_class: Option<&str>, message: String) -> Status {
    let mut metadata = HashMap::new();
    metadata.insert(
        "classes".to_string(),
        format!(
            "[{}]",
            classes
                .iter()
                .map(|c| format!("\"{c}\""))
                .collect::<Vec<_>>()
                .join(",")
        ),
    );
    if let Some(error_class) = error_class {
        metadata.insert("errorClass".to_string(), error_class.to_string());
    }
    let info = ErrorInfo {
        reason: classes.first().copied().unwrap_or_default().to_string(),
        domain: "org.apache.spark".to_string(),
        metadata,
    };
    let code = Code::Internal;
    let status = RpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_string(),
            value: info.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, status.encode_to_vec().into())
}

const ARITHMETIC: &[&str] = &[
    "org.apache.spark.SparkArithmeticException",
    "java.lang.ArithmeticException",
];

pub fn to_status(e: DataFusionError) -> Status {
    let message = e.to_string();
    let (classes, error_class): (&[&str], _) = match e.find_root() {
        _ if message.contains(crate::functions::USER_RAISED_EXCEPTION) => (
            &[
                "org.apache.spark.SparkRuntimeException",
                "org.apache.spark.SparkException",
            ],
            Some("USER_RAISED_EXCEPTION"),
        ),
        // Scala's `require`, which Spark's planner uses to check arguments.
        _ if message.contains("requirement failed:") => (
            &[
                "java.lang.IllegalArgumentException",
                "java.lang.RuntimeException",
            ],
            None,
        ),
        // Ballista sends an executor's error to the client as text.
        _ if message.contains("ArrowError(DivideByZero)")
            || message.contains("ArrowError(ArithmeticOverflow(") =>
        {
            (ARITHMETIC, None)
        }
        DataFusionError::SQL(..) => (
            &[
                "org.apache.spark.sql.catalyst.parser.ParseException",
                "org.apache.spark.sql.AnalysisException",
            ],
            None,
        ),
        DataFusionError::Plan(_)
        | DataFusionError::SchemaError(..)
        | DataFusionError::NotImplemented(_) => (&["org.apache.spark.sql.AnalysisException"], None),
        DataFusionError::ArrowError(ae, _)
            if matches!(
                ae.as_ref(),
                ArrowError::DivideByZero | ArrowError::ArithmeticOverflow(_)
            ) =>
        {
            (ARITHMETIC, None)
        }
        _ => (&["org.apache.spark.SparkException"], None),
    };
    spark_status(classes, error_class, message)
}
