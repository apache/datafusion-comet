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

//! Common Parquet errors and macros.

use arrow::error::ArrowError;
use datafusion::common::DataFusionError;
use datafusion_comet_common::{error_chain, SparkError, SparkErrorWithContext};
use jni::errors::{Exception, ToException};
use regex::Regex;

use std::{any::Any, convert, panic::UnwindSafe, result, str, str::Utf8Error};

// This is just a pointer. We'll be returning it from our function. We
// can't return one of the objects with lifetime information because the
// lifetime checker won't let us.
use jni::sys::{jboolean, jbyte, jchar, jdouble, jfloat, jint, jlong, jobject, jshort};

use jni::objects::{Global, JThrowable};
use jni::{strings::JNIString, Env, EnvUnowned, Outcome};
use lazy_static::lazy_static;
use parquet::errors::ParquetError;

/// Error returned during executing operators.
#[derive(thiserror::Error, Debug)]
pub enum ExecutionError {
    /// Simple error
    #[allow(dead_code)]
    #[error("General execution error with reason: {0}.")]
    GeneralError(String),

    /// Error when deserializing an operator.
    #[error("Fail to deserialize to native operator with reason: {0}.")]
    DeserializeError(String),

    /// Error when processing Arrow array.
    #[error("Fail to process Arrow array with reason: {0}.")]
    ArrowError(String),

    /// DataFusion error
    #[error("Error from DataFusion: {0}.")]
    DataFusionError(String),

    #[error("{class}: {msg}")]
    JavaException {
        class: String,
        msg: String,
        throwable: Global<JThrowable<'static>>,
    },
}

#[derive(thiserror::Error, Debug)]
pub enum CometError {
    #[error("Configuration Error: {0}")]
    Config(String),

    #[error("{0}")]
    NullPointer(String),

    #[error("Out of bounds{0}")]
    IndexOutOfBounds(usize),

    #[error("Comet Internal Error: {0}")]
    Internal(String),

    /// A remote shuffle frame or its encoding workspace cannot fit the configured limits.
    /// Preserve this classification so Spark can restart the shuffle with a local writer.
    #[error("{0}")]
    ShuffleSizeLimit(String),

    /// Must reach the JVM as `java.lang.IllegalStateException` carrying this exact message: for
    /// runtime checks where Comet reimplements a JVM library's guard and callers match on the
    /// exception that library raises. Internal invariants belong in [`CometError::Internal`].
    #[error("{0}")]
    IllegalState(String),

    /// Must reach the JVM as `java.util.NoSuchElementException` carrying this exact message.
    #[error("{0}")]
    NoSuchElement(String),

    /// `spark.comet.nativeUdf.enabled` or `spark.comet.nativeUdf.allowedPaths` refuses a native
    /// UDF library. Surfaces as `CometNativeUdfNotAllowedException`.
    #[error("{0}")]
    NativeUdfNotAllowed(String),

    /// A native UDF library reports the wrong ABI version or lacks a required symbol. Surfaces as
    /// `CometNativeUdfAbiException`.
    #[error("{0}")]
    NativeUdfAbi(String),

    #[error(transparent)]
    Arrow {
        #[from]
        source: ArrowError,
    },

    #[error(transparent)]
    Parquet {
        #[from]
        source: ParquetError,
    },

    #[error(transparent)]
    Expression {
        #[from]
        source: ExpressionError,
    },

    #[error(transparent)]
    Execution {
        #[from]
        source: ExecutionError,
    },

    #[error(transparent)]
    IO {
        #[from]
        source: std::io::Error,
    },

    #[error(transparent)]
    NumberIntFormat {
        #[from]
        source: std::num::ParseIntError,
    },

    #[error(transparent)]
    NumberFloatFormat {
        #[from]
        source: std::num::ParseFloatError,
    },
    #[error(transparent)]
    BoolFormat {
        #[from]
        source: std::str::ParseBoolError,
    },
    #[error(transparent)]
    Format {
        #[from]
        source: Utf8Error,
    },

    #[error(transparent)]
    JNI {
        #[from]
        source: jni::errors::Error,
    },

    #[error("{msg}")]
    Panic { msg: String },

    #[error("{msg}")]
    DataFusion {
        msg: String,
        #[source]
        source: DataFusionError,
    },

    /// Wraps a SparkError directly, allowing Comet to throw Spark-compatible exceptions
    /// that Spark would return
    #[error(transparent)]
    Spark(SparkError),

    #[error("{class}: {msg}")]
    JavaException {
        class: String,
        msg: String,
        throwable: Global<JThrowable<'static>>,
    },
}

pub fn init() {
    std::panic::set_hook(Box::new(|panic_info| {
        // Log the panic message, location and backtrace to stderr, on the thread that panicked,
        // so they are in the executor log even if the exception message is lost crossing the
        // FFI boundary. The backtrace is not attached to the JVM exception, because a panic can
        // reach the JNI boundary on another thread: DataFusion resumes the panics of its spawned
        // tasks on the consuming thread with `resume_unwind`, which does not run this hook. The
        // boundary therefore cannot tell which captured backtrace belongs to the panic it
        // reports.
        //
        // The report is formatted before it is written: the backtrace resolves its symbols when it
        // is displayed, which can be slow, and `eprintln!` holds the stderr lock while it formats
        // its arguments. One write keeps a panic's lines together when threads panic at once.
        let report = panic_report(panic_info, std::backtrace::Backtrace::force_capture());
        eprintln!("{report}");
    }));
}

/// What the panic hook logs for a panic: its message and location, then its backtrace.
fn panic_report(panic: impl std::fmt::Display, backtrace: impl std::fmt::Display) -> String {
    format!("Comet native panic: {panic}\n{backtrace}")
}

/// Converts the results from `panic::catch_unwind` (e.g. a panic) to a `CometError`
impl convert::From<Box<dyn Any + Send>> for CometError {
    fn from(e: Box<dyn Any + Send>) -> Self {
        CometError::Panic {
            msg: match e.downcast_ref::<&str>() {
                Some(s) => s.to_string(),
                None => match e.downcast_ref::<String>() {
                    Some(msg) => msg.to_string(),
                    None => "unknown panic".to_string(),
                },
            },
        }
    }
}

impl From<DataFusionError> for CometError {
    fn from(value: DataFusionError) -> Self {
        CometError::DataFusion {
            msg: value.message().to_string(),
            source: value,
        }
    }
}

impl From<CometError> for DataFusionError {
    fn from(value: CometError) -> Self {
        match value {
            CometError::DataFusion { msg: _, source } => source,
            // Preserve the original Java throwable (e.g. a SparkRuntimeException raised by Spark's
            // own codegen inside the JVM UDF kernel) as an `External` error so it survives the trip
            // back through DataFusion and can be re-thrown with its exact type at the JNI boundary.
            // Flattening it to a string here would surface it as a generic CometNativeException.
            // The same applies to the classifications that must keep their JVM exception class.
            value @ (CometError::JavaException { .. }
            | CometError::ShuffleSizeLimit(_)
            | CometError::IllegalState(_)
            | CometError::NoSuchElement(_)
            | CometError::NativeUdfNotAllowed(_)
            | CometError::NativeUdfAbi(_)) => DataFusionError::External(Box::new(value)),
            _ => DataFusionError::Execution(value.to_string()),
        }
    }
}

impl From<CometError> for ParquetError {
    fn from(value: CometError) -> Self {
        match value {
            CometError::Parquet { source } => source,
            _ => ParquetError::General(value.to_string()),
        }
    }
}

impl From<CometError> for ExecutionError {
    fn from(value: CometError) -> Self {
        match value {
            CometError::Execution { source } => source,
            CometError::JavaException {
                class,
                msg,
                throwable,
            } => ExecutionError::JavaException {
                class,
                msg,
                throwable,
            },
            _ => ExecutionError::GeneralError(value.to_string()),
        }
    }
}

impl From<prost::DecodeError> for ExpressionError {
    fn from(error: prost::DecodeError) -> ExpressionError {
        ExpressionError::Deserialize(error.to_string())
    }
}

impl From<prost::UnknownEnumValue> for ExpressionError {
    fn from(error: prost::UnknownEnumValue) -> ExpressionError {
        ExpressionError::Deserialize(error.to_string())
    }
}

impl From<prost::DecodeError> for ExecutionError {
    fn from(error: prost::DecodeError) -> ExecutionError {
        ExecutionError::DeserializeError(error.to_string())
    }
}

impl From<prost::UnknownEnumValue> for ExecutionError {
    fn from(error: prost::UnknownEnumValue) -> ExecutionError {
        ExecutionError::DeserializeError(error.to_string())
    }
}

impl From<ArrowError> for ExecutionError {
    fn from(error: ArrowError) -> ExecutionError {
        ExecutionError::ArrowError(error.to_string())
    }
}

impl From<ArrowError> for ExpressionError {
    fn from(error: ArrowError) -> ExpressionError {
        ExpressionError::ArrowError(error.to_string())
    }
}

impl From<ExpressionError> for ArrowError {
    fn from(error: ExpressionError) -> ArrowError {
        ArrowError::ComputeError(error.to_string())
    }
}

impl From<DataFusionError> for ExecutionError {
    fn from(value: DataFusionError) -> Self {
        ExecutionError::DataFusionError(value.message().to_string())
    }
}

impl From<ExecutionError> for DataFusionError {
    fn from(value: ExecutionError) -> Self {
        DataFusionError::Execution(value.to_string())
    }
}

impl From<ExpressionError> for DataFusionError {
    fn from(value: ExpressionError) -> Self {
        DataFusionError::Execution(value.to_string())
    }
}

impl jni::errors::ToException for CometError {
    fn to_exception(&self) -> Exception {
        match self {
            CometError::IndexOutOfBounds(..) => Exception {
                class: "java/lang/IndexOutOfBoundsException".to_string(),
                msg: self.to_string(),
            },
            CometError::NullPointer(..) => Exception {
                class: "java/lang/NullPointerException".to_string(),
                msg: self.to_string(),
            },
            CometError::NumberIntFormat { source: s } => Exception {
                class: "java/lang/NumberFormatException".to_string(),
                msg: s.to_string(),
            },
            CometError::NumberFloatFormat { source: s } => Exception {
                class: "java/lang/NumberFormatException".to_string(),
                msg: s.to_string(),
            },
            CometError::IO { .. } => Exception {
                class: "java/io/IOException".to_string(),
                msg: self.to_string(),
            },
            CometError::Parquet { .. } => Exception {
                class: "org/apache/comet/ParquetRuntimeException".to_string(),
                msg: self.to_string(),
            },
            CometError::Spark(spark_err) => Exception {
                class: spark_err.exception_class().to_string(),
                msg: spark_err.to_string(),
            },
            CometError::ShuffleSizeLimit(message) => Exception {
                class: "org/apache/comet/CometShuffleSizeLimitException".to_string(),
                msg: message.clone(),
            },
            CometError::IllegalState(message) => Exception {
                class: "java/lang/IllegalStateException".to_string(),
                msg: message.clone(),
            },
            CometError::NoSuchElement(message) => Exception {
                class: "java/util/NoSuchElementException".to_string(),
                msg: message.clone(),
            },
            CometError::NativeUdfNotAllowed(message) => Exception {
                class: "org/apache/comet/udf/CometNativeUdfNotAllowedException".to_string(),
                msg: message.clone(),
            },
            CometError::NativeUdfAbi(message) => Exception {
                class: "org/apache/comet/udf/CometNativeUdfAbiException".to_string(),
                msg: message.clone(),
            },
            _other => Exception {
                class: "org/apache/comet/CometNativeException".to_string(),
                msg: self.to_string(),
            },
        }
    }
}

/// Error returned when there is an error during executing an expression.
#[derive(thiserror::Error, Debug)]
pub enum ExpressionError {
    /// Simple error
    #[error("General expression error with reason {0}.")]
    General(String),

    /// Deserialization error
    #[error("Fail to deserialize to native expression with reason {0}.")]
    Deserialize(String),

    /// Evaluation error
    #[error("Fail to evaluate native expression with reason {0}.")]
    Evaluation(String),

    /// Error when processing Arrow array.
    #[error("Fail to process Arrow array with reason {0}.")]
    ArrowError(String),
}

/// A specialized `Result` for Comet errors.
pub type CometResult<T> = result::Result<T, CometError>;

// ----------------------------------------------------------------------
// Convenient macros for different errors

#[macro_export]
macro_rules! general_err {
    ($fmt:expr, $($args:expr),*) => ($crate::errors::CometError::from(parquet::errors::ParquetError::General(format!($fmt, $($args),*))));
}

/// Returns the "default value" for a type.  This is used for JNI code in order to facilitate
/// returning a value in cases where an exception is thrown.  This value will never be used, as the
/// JVM will note the pending exception.
///
/// Default values are often some kind of initial value, identity value, or anything else that
/// may make sense as a default.
///
/// NOTE: We can't just use [Default] since both the trait and the object are defined in other
/// crates.
/// See [Rust Compiler Error Index - E0117](https://doc.rust-lang.org/error-index.html#E0117)
pub trait JNIDefault {
    fn default() -> Self;
}

impl JNIDefault for jboolean {
    fn default() -> jboolean {
        false
    }
}

impl JNIDefault for jbyte {
    fn default() -> jbyte {
        0
    }
}

impl JNIDefault for jchar {
    fn default() -> jchar {
        0
    }
}

impl JNIDefault for jdouble {
    fn default() -> jdouble {
        0.0
    }
}

impl JNIDefault for jfloat {
    fn default() -> jfloat {
        0.0
    }
}

impl JNIDefault for jint {
    fn default() -> jint {
        0
    }
}

impl JNIDefault for jlong {
    fn default() -> jlong {
        0
    }
}

/// The "default value" for all returned objects, such as [jstring], [jlongArray], etc.
impl JNIDefault for jobject {
    fn default() -> jobject {
        std::ptr::null_mut()
    }
}

impl JNIDefault for jshort {
    fn default() -> jshort {
        0
    }
}

impl JNIDefault for () {
    fn default() {}
}

// Unwrap the result returned from `panic::catch_unwind` when `Ok`, otherwise throw a
// `RuntimeException` back to the calling Java.  Since a return result is required, use `JNIDefault`
// to create a reasonable result.  This returned default value will be ignored due to the exception.
pub fn unwrap_or_throw_default<T: JNIDefault>(
    env: &mut Env,
    result: std::result::Result<T, CometError>,
) -> T {
    match result {
        Ok(value) => value,
        Err(err) => {
            let failure = NativeFailure::from(err);
            // Leave an exception already pending on this thread (e.g. raised by an upcall) in
            // place rather than replacing it.
            if !env.exception_check() {
                throw_native_error(env, &failure.native_error());
            }
            T::default()
        }
    }
}

// ----------------------------------------------------------------------
// Native boundary error protocol
//
// A failed native call is reported in two steps. `NativeError::from_comet_error` classifies the
// error into the JVM exception it must surface as; this step uses no JNI, so a non-JNI caller
// can consume it through `NativeError::to_payload`. `throw_native_error` then raises that
// exception through JNI, which is the only transport today.

/// Result of a native boundary call, as a stable code for a non-JNI caller.
#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeStatus {
    Ok = 0,
    /// A Rust error. The payload describes the JVM exception to raise.
    Error = 1,
    /// A panic caught at the boundary. The payload describes the JVM exception to raise.
    Panic = 2,
    /// A JVM throwable raised during an upcall into the JVM. The caller must rethrow that same
    /// throwable, which cannot cross a non-JNI boundary: the JVM side has to keep hold of it when
    /// the upcall returns. The payload's class and message are diagnostic only.
    JavaThrowable = 3,
}

impl NativeStatus {
    fn name(self) -> &'static str {
        match self {
            NativeStatus::Ok => "Ok",
            NativeStatus::Error => "Error",
            NativeStatus::Panic => "Panic",
            NativeStatus::JavaThrowable => "JavaThrowable",
        }
    }
}

/// Version of the JSON document produced by [`NativeError::to_payload`].
pub const NATIVE_ERROR_PAYLOAD_VERSION: u32 = 2;

/// JVM exception carrying a JSON-serialized `SparkError`, which `SparkErrorConverter` turns into
/// the Spark exception with its error class and parameters.
const COMET_QUERY_EXECUTION_EXCEPTION: &str =
    "org/apache/comet/exceptions/CometQueryExecutionException";

/// The JVM exception a failed native call surfaces as.
#[derive(Debug)]
pub enum JvmException<'a> {
    /// A new exception of `class` (a JNI internal name such as
    /// `org/apache/comet/CometNativeException`) with `message`.
    New { class: String, message: String },
    /// A `CometQueryExecutionException` whose message is `json`, the output of
    /// `SparkError::to_json` or `SparkErrorWithContext::to_json`.
    Spark { json: String },
    /// A JVM throwable captured during an upcall, rethrown as is.
    Rethrow {
        class: &'a str,
        message: &'a str,
        throwable: &'a Global<JThrowable<'static>>,
    },
}

/// A failed native call, classified into the JVM exception it surfaces as.
#[derive(Debug)]
pub struct NativeError<'a> {
    pub status: NativeStatus,
    pub exception: JvmException<'a>,
    /// The `Display` of each error in the Rust `source()` chain, outermost first. Diagnostic only:
    /// no Java cause is attached to the thrown exception.
    pub causes: Vec<String>,
}

impl<'a> NativeError<'a> {
    /// Classifies `error` into the JVM exception it must surface as.
    pub fn from_comet_error(error: &'a CometError) -> Self {
        let exception = jvm_exception(error);
        let status = match (&exception, error) {
            (JvmException::Rethrow { .. }, _) => NativeStatus::JavaThrowable,
            (_, CometError::Panic { .. }) => NativeStatus::Panic,
            _ => NativeStatus::Error,
        };
        let mut causes = Vec::new();
        let mut cause = std::error::Error::source(error);
        while let Some(e) = cause {
            causes.push(e.to_string());
            cause = e.source();
        }
        NativeError {
            status,
            exception,
            causes,
        }
    }

    /// The JNI internal name of the exception class to raise.
    pub fn exception_class(&self) -> &str {
        match &self.exception {
            JvmException::New { class, .. } => class,
            JvmException::Spark { .. } => COMET_QUERY_EXECUTION_EXCEPTION,
            JvmException::Rethrow { class, .. } => class,
        }
    }

    /// The exact message of the exception to raise.
    pub fn message(&self) -> &str {
        match &self.exception {
            JvmException::New { message, .. } => message,
            JvmException::Spark { json } => json,
            JvmException::Rethrow { message, .. } => message,
        }
    }

    /// Serializes this error as a versioned JSON document for a caller that cannot raise JVM
    /// exceptions through JNI. `exceptionClass` and `message` reproduce the exception thrown over
    /// JNI; `sparkError` is the parsed `message` of a `CometQueryExecutionException`.
    pub fn to_payload(&self) -> String {
        let (kind, spark_error) = match &self.exception {
            JvmException::New { .. } => ("new", serde_json::Value::Null),
            JvmException::Spark { json } => (
                "spark",
                serde_json::from_str(json).unwrap_or(serde_json::Value::Null),
            ),
            JvmException::Rethrow { .. } => ("rethrow", serde_json::Value::Null),
        };
        serde_json::json!({
            "version": NATIVE_ERROR_PAYLOAD_VERSION,
            "status": self.status.name(),
            "kind": kind,
            "exceptionClass": self.exception_class(),
            "message": self.message(),
            "sparkError": spark_error,
            "causes": self.causes,
        })
        .to_string()
    }
}

/// A failed native call caught at the boundary. A panic's backtrace is logged by the panic hook
/// rather than carried here; see [`init`].
#[derive(Debug)]
pub struct NativeFailure {
    pub error: CometError,
}

impl From<CometError> for NativeFailure {
    fn from(error: CometError) -> Self {
        NativeFailure { error }
    }
}

impl NativeFailure {
    pub fn native_error(&self) -> NativeError<'_> {
        NativeError::from_comet_error(&self.error)
    }
}

/// Runs a native core function without JNI, converting an error or a panic into a
/// [`NativeFailure`]. The boundary for a caller that is not a JNI entry point; JNI entry points use
/// [`try_unwrap_or_throw`].
pub fn catch_native<T, F>(f: F) -> Result<T, NativeFailure>
where
    F: FnOnce() -> CometResult<T> + UnwindSafe,
{
    match std::panic::catch_unwind(f) {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(NativeFailure::from(error)),
        Err(payload) => Err(NativeFailure::from(CometError::from(payload))),
    }
}

/// Raises `error` as a pending JVM exception.
fn throw_native_error(env: &mut Env, error: &NativeError) {
    // Note: in jni 0.22.x, throw/throw_new return Err(JavaException) on success
    // (to signal the pending exception to Rust callers via `?`). We discard the
    // result here because we're in an error-handling path and just need the
    // exception to be pending in the JVM.
    let _ = match &error.exception {
        JvmException::Rethrow { throwable, .. } => env.throw(*throwable),
        JvmException::New { class, message } => env.throw_new(
            JNIString::new(class.as_str()),
            JNIString::new(message.as_str()),
        ),
        JvmException::Spark { json } => env.throw_new(
            JNIString::new(COMET_QUERY_EXECUTION_EXCEPTION),
            JNIString::new(json.as_str()),
        ),
    };
}

/// The JVM exception `error` surfaces as.
fn jvm_exception(error: &CometError) -> JvmException<'_> {
    // DataFusion operators can wrap the original failure in Context, Shared, or External
    // errors. Keep the classifications that own their JVM exception class typed across those
    // wrappers and the JNI boundary.
    if let Some(exception) = typed_jvm_exception(error) {
        return JvmException::New {
            class: exception.class,
            message: exception.msg,
        };
    }
    match error {
        CometError::JavaException {
            class,
            msg,
            throwable,
        }
        | CometError::Execution {
            source:
                ExecutionError::JavaException {
                    class,
                    msg,
                    throwable,
                },
        } => JvmException::Rethrow {
            class,
            message: msg,
            throwable,
        },
        // Handle DataFusion errors carrying a Spark-typed payload at any depth of the
        // `source()` chain (see `extract_spark_payload`).
        CometError::DataFusion { msg: _, source } => match extract_spark_payload(source) {
            Some(SparkPayload::JavaException {
                class,
                msg,
                throwable,
            }) => {
                // A Java exception captured inside a JVM UDF kernel (e.g. Spark codegen
                // raising INVALID_REGEXP_REPLACE). Re-throw the original throwable so callers
                // see the exact Spark exception type rather than a wrapped CometNativeException.
                JvmException::Rethrow {
                    class,
                    message: msg,
                    throwable,
                }
            }
            Some(SparkPayload::WithContext(ctx)) => JvmException::Spark {
                json: ctx.to_json(),
            },
            Some(SparkPayload::Bare(spark_error)) => spark_exception(spark_error),
            // Typed file-read errors (corrupt/truncated parquet, object_store) raised by the
            // native scan -- classified by DataFusionError variant, not message text -- surfaced
            // as FAILED_READ_FILE / FileNotFound via the structured SparkError channel.
            None => match try_classify_file_read_error(source) {
                Some(spark_error) => spark_exception(&spark_error),
                None if matches!(source, DataFusionError::External(_)) => natural_exception(error),
                None => generic_exception(error),
            },
        },
        // Handle direct SparkError - serialize to JSON
        CometError::Spark(spark_error) => spark_exception(spark_error),
        _ => generic_exception(error),
    }
}

/// Payload recovered from a DataFusionError chain.
enum SparkPayload<'a> {
    JavaException {
        class: &'a str,
        msg: &'a str,
        throwable: &'a Global<JThrowable<'static>>,
    },
    WithContext(&'a SparkErrorWithContext),
    Bare(&'a SparkError),
}

/// Returns the first Spark-typed payload found in `err`'s `source()` chain, or `None`.
///
/// The payload is usually wrapped by DataFusion (`External`, `Context`, `Shared`, ...) and, for
/// predicates pushed into the parquet reader, also by Arrow and Parquet errors. Each layer is
/// checked for a Java throwable first, then a `SparkErrorWithContext`, then a bare `SparkError`.
fn extract_spark_payload(err: &DataFusionError) -> Option<SparkPayload<'_>> {
    error_chain(err).find_map(|e| {
        if let Some(CometError::JavaException {
            class,
            msg,
            throwable,
        }) = e.downcast_ref::<CometError>()
        {
            Some(SparkPayload::JavaException {
                class,
                msg,
                throwable,
            })
        } else if let Some(ctx) = e.downcast_ref::<SparkErrorWithContext>() {
            Some(SparkPayload::WithContext(ctx))
        } else {
            e.downcast_ref::<SparkError>().map(SparkPayload::Bare)
        }
    })
}

/// Walks the cause chain for a `CometError` variant that owns its JVM exception class, so class and
/// message survive DataFusion's `Context` / `Shared` / `External` wrappers. The class comes from
/// `to_exception`, keeping one variant-to-class table. Classification is by variant only -- an
/// error that merely mentions the same words keeps its normal classification.
fn typed_jvm_exception(error: &(dyn std::error::Error + 'static)) -> Option<Exception> {
    error_chain(error).find_map(|e| match e.downcast_ref::<CometError>() {
        Some(
            typed @ (CometError::ShuffleSizeLimit(_)
            | CometError::IllegalState(_)
            | CometError::NoSuchElement(_)
            | CometError::NativeUdfNotAllowed(_)
            | CometError::NativeUdfAbi(_)),
        ) => Some(typed.to_exception()),
        _ => None,
    })
}

/// Generic fallback for an error that isn't a structured `SparkError`. Recognises a file-not-found
/// arriving through non-typed wrapping paths and duplicate-field errors; otherwise the error's
/// natural JVM exception.
fn generic_exception(error: &CometError) -> JvmException<'static> {
    let error_msg = error.to_string();
    // A file-not-found that arrived through a non-typed wrapping path (the typed classification
    // is handled by `try_classify_file_read_error`).
    if error_msg.contains("not found") && error_msg.contains("No such file or directory") {
        let spark_error = SparkError::FileNotFound { message: error_msg };
        spark_exception(&spark_error)
    } else if let Some(spark_error) = try_convert_duplicate_field_error(&error_msg) {
        spark_exception(&spark_error)
    } else {
        natural_exception(error)
    }
}

/// The error's own JVM exception from `to_exception`.
fn natural_exception(error: &CometError) -> JvmException<'static> {
    let exception = error.to_exception();
    JvmException::New {
        class: exception.class,
        message: with_comet_config_hint(exception.msg),
    }
}

/// The config key DataFusion's spill-limit error tells users to raise. Comet sets the limit
/// from `spark.comet.maxTempDirectorySize` instead, and DataFusion raises the error as a plain
/// `std::io::Error`, so the key in the message text is the only thing to match on.
const DATAFUSION_SPILL_LIMIT_KEY: &str = "`datafusion.runtime.max_temp_directory_size`";

const SPILL_LIMIT_HINT: &str = "Comet does not use `datafusion.runtime.*` settings: \
     the spill limit is `spark.comet.maxTempDirectorySize`. It applies to each Comet native plan \
     separately, so an executor can use several times that much disk.";

/// The first config key DataFusion's external-sort OOM error tells users to change. Comet never
/// uses it, and the sort is identified only by the `Context` string around `ResourcesExhausted`,
/// so this quoted text is what to match on.
const DATAFUSION_SORT_MEMORY_KEY: &str = "'datafusion.runtime.memory_limit'";

const SORT_MEMORY_HINT: &str = "Comet does not use `datafusion.runtime.memory_limit`, and in \
     production it keeps `datafusion.execution.sort_spill_reservation_bytes` at DataFusion's \
     default of 10 MiB. Native operators reserve memory from Spark's off-heap pool, sized by \
     `spark.memory.offHeap.size`, and each running task gets a share of it. Raise \
     `spark.memory.offHeap.size` or run fewer tasks per executor. See the Comet tuning guide: \
     https://datafusion.apache.org/comet/user-guide/latest/tuning.html";

/// DataFusion error text that names settings unavailable for production tuning in Comet,
/// paired with the hint that points users at the Comet settings to change instead.
const COMET_CONFIG_HINTS: &[(&str, &str)] = &[
    (DATAFUSION_SPILL_LIMIT_KEY, SPILL_LIMIT_HINT),
    (DATAFUSION_SORT_MEMORY_KEY, SORT_MEMORY_HINT),
];

/// Appends the matching hint on its own line: the DataFusion text it follows can end mid-sentence,
/// for example with the `Reserved: N` of a memory pool refusal.
fn with_comet_config_hint(message: String) -> String {
    match COMET_CONFIG_HINTS
        .iter()
        .find(|(datafusion_key, _)| message.contains(datafusion_key))
    {
        Some((_, hint)) => format!("{message}\n{hint}"),
        None => message,
    }
}

/// A CometQueryExecutionException with JSON-encoded SparkError
fn spark_exception(spark_error: &SparkError) -> JvmException<'static> {
    JvmException::Spark {
        json: spark_error.to_json(),
    }
}

/// Classify a `DataFusionError` as a per-file read failure by TYPED variant (not message text),
/// returning `SparkError::CannotReadFile` if so. This is the structured replacement for the
/// previous JVM-side substring matching on error prose.
///
/// A file-read failure is any of:
///   - `ParquetError` (corrupt footer/page, EOF, "failed to fill whole buffer", etc.)
///   - `ObjectStore` (truncated/empty/deleted file, range errors) -- `NotFound` carries the path
///   - `ArrowError`, when it wraps a `ParquetError` (the parquet reader surfaces some failures as
///     `ArrowError::ParquetError`)
///   - `IoError` (filesystem read failures)
///
/// `Context`/`Shared` wrappers are unwrapped recursively. Note we do NOT match `Execution`/
/// `Internal`/`External`-string or `object_store::Error::Generic`: those also carry non-file
/// errors (e.g. "Hdfs support is not enabled in this build") that must surface as-is.
///
/// `file_path` is populated from `object_store::Error::NotFound { path, .. }` when available;
/// otherwise it is left empty and the JVM side fills it from the per-task file list.
fn try_classify_file_read_error(error: &DataFusionError) -> Option<SparkError> {
    use datafusion::common::DataFusionError as DFE;
    match error {
        // A pushed-down filter predicate that throws while the scan is reading (e.g. an ANSI
        // divide-by-zero in a `WHERE`, now reachable by default since Scala UDF codegen dispatch
        // landed) is an EXPRESSION failure, not a file-read failure, and must not be relabelled
        // FAILED_READ_FILE. DataFusion's row filter returns such a failure as `ArrowError`
        // (`ComputeError`), which the parquet reader then wraps as `ParquetError::External(<arrow>)`.
        // Genuine corrupt/truncated/missing-file errors are `ParquetError::General`/`EOF`/
        // `External(io|object_store)` and never wrap an `ArrowError`, so this TYPED check (not the
        // error-message text, which DataFusion produces via `{:?}`) tells the two apart. Bail so the
        // underlying error surfaces through the normal native-exception path.
        DFE::ParquetError(pe) if parquet_external_wraps_arrow_error(pe) => None,
        // A genuinely-missing file (object_store NotFound) is distinct from a corrupt/truncated
        // one: Spark surfaces it as `readCurrentFileNotFoundError` ("It is possible the underlying
        // files have been updated."), not `cannotReadFilesError`. The NotFound may arrive directly
        // (`DFE::ObjectStore`) or wrapped by the parquet reader as `ParquetError::External(..)`, so
        // inspect the source chain. Delta's CDC-after-VACUUM read depends on this distinction. The
        // message fallback covers the cached reader, which flattens NotFound into a sourceless string.
        DFE::ParquetError(pe)
            if source_chain_has_object_store_not_found(pe.as_ref())
                || parquet_message_has_object_store_not_found(pe) =>
        {
            Some(SparkError::FileNotFound {
                message: error.to_string(),
            })
        }
        // NB: only ParquetError / ObjectStore / ArrowError(ParquetError) are treated as file reads.
        // A bare `IoError` is intentionally NOT classified here: a scan surfaces read failures as a
        // typed ParquetError or ObjectStore error, whereas an `IoError` can also originate from
        // non-scan paths (spill, shuffle), which must not be relabelled FAILED_READ_FILE.
        DFE::ParquetError(_) => Some(SparkError::CannotReadFile {
            file_path: String::new(),
            message: cannot_read_file_message(error),
        }),
        DFE::ObjectStore(e) => match e.as_ref() {
            datafusion::object_store::Error::NotFound { .. } => Some(SparkError::FileNotFound {
                message: error.to_string(),
            }),
            _ => Some(SparkError::CannotReadFile {
                file_path: String::new(),
                message: cannot_read_file_message(error),
            }),
        },
        // The parquet reader sometimes surfaces a failure as ArrowError::ParquetError.
        DFE::ArrowError(e, _) => match e.as_ref() {
            ArrowError::ParquetError(_) if source_chain_has_object_store_not_found(e.as_ref()) => {
                Some(SparkError::FileNotFound {
                    message: error.to_string(),
                })
            }
            ArrowError::ParquetError(_) => Some(SparkError::CannotReadFile {
                file_path: String::new(),
                message: cannot_read_file_message(error),
            }),
            _ => None,
        },
        // Unwrap context/shared wrappers and re-classify the inner error.
        DFE::Context(_, inner) => try_classify_file_read_error(inner),
        DFE::Shared(inner) => try_classify_file_read_error(inner),
        _ => None,
    }
}

/// Names `file_path` in an error raised while scanning that one file, when the error is a
/// per-file failure that does not name its file yet. Other errors are returned unchanged.
///
/// The native Parquet scan calls this inside each file's planning and stream, where the file is
/// still known. Without it, a schema-conversion error names no file, and a read failure reaches
/// the JVM without a path, which then names every file of the task (#4316, #7213). A read
/// failure is classified here exactly as at the JNI boundary, so only its path changes.
pub fn with_scan_file_path(error: DataFusionError, file_path: &str) -> DataFusionError {
    let named = match extract_spark_payload(&error) {
        Some(SparkPayload::Bare(spark_error)) => spark_error_with_file_path(spark_error, file_path),
        // A Java exception or a Spark error with query context is surfaced as is.
        Some(_) => None,
        None => match try_classify_file_read_error(&error) {
            Some(SparkError::CannotReadFile {
                file_path: found,
                message,
            }) if found.is_empty() => Some(SparkError::CannotReadFile {
                file_path: file_path.to_string(),
                message,
            }),
            _ => None,
        },
    };
    named.map(DataFusionError::from).unwrap_or(error)
}

/// `error` naming `file_path`, if it is a per-file scan error. A path the error already carries
/// is kept, except for `ParquetTimestampOverflow`, whose reader never knows the original Spark
/// path.
fn spark_error_with_file_path(error: &SparkError, file_path: &str) -> Option<SparkError> {
    let file_path = file_path.to_string();
    match error {
        SparkError::ParquetTimestampOverflow { .. } => {
            Some(SparkError::ParquetTimestampOverflow { file_path })
        }
        SparkError::ParquetSchemaConvert {
            file_path: found,
            column,
            physical_type,
            spark_type,
        } if found.is_empty() => Some(SparkError::ParquetSchemaConvert {
            file_path,
            column: column.clone(),
            physical_type: physical_type.clone(),
            spark_type: spark_type.clone(),
        }),
        SparkError::ParquetMissingFieldIds { file_path: found } if found.is_empty() => {
            Some(SparkError::ParquetMissingFieldIds { file_path })
        }
        SparkError::CannotReadFile {
            file_path: found,
            message,
        } if found.is_empty() => Some(SparkError::CannotReadFile {
            file_path,
            message: message.clone(),
        }),
        _ => None,
    }
}

/// True if `pe` is a `ParquetError::External` wrapping an `ArrowError`. DataFusion's parquet row
/// filter returns a pushed-down predicate's evaluation failure as an `ArrowError` (e.g.
/// `ComputeError` for an ANSI divide-by-zero), which the parquet reader then surfaces as
/// `ParquetError::External(<arrow error>)`. That is an expression failure that merely happened
/// during the scan, not a corrupt/truncated/missing file -- genuine read failures are
/// `ParquetError::General`/`EOF`/`External(io|object_store)` and never wrap an `ArrowError`. Matching
/// on the wrapped type (rather than the message text DataFusion builds with `{:?}`) keeps the
/// distinction robust to upstream message changes.
fn parquet_external_wraps_arrow_error(pe: &ParquetError) -> bool {
    matches!(pe, ParquetError::External(inner) if inner.downcast_ref::<ArrowError>().is_some())
}

/// True if `err` or any error in its `source()` chain is an `object_store` `NotFound` -- i.e. a
/// genuinely-missing file. Used to tell a missing file apart from a corrupt/truncated one: the
/// parquet reader wraps the object_store error as `ParquetError::External(..)`, so the typed
/// `NotFound` is only reachable by walking the source chain (we match the typed variant, never the
/// message text).
fn source_chain_has_object_store_not_found(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(os) = e.downcast_ref::<datafusion::object_store::Error>() {
            if matches!(os, datafusion::object_store::Error::NotFound { .. }) {
                return true;
            }
        }
        current = e.source();
    }
    false
}

/// Fallback for the one path that loses the typed error: DataFusion's `CachedParquetFileReader`
/// flattens a missing-file NotFound into `ParquetError::General(format!(...))` with no `source()` to
/// walk. Match `object_store`'s NotFound `Display`, which is identical across stores (so it holds on
/// S3), unlike the OS-specific "No such file or directory".
fn parquet_message_has_object_store_not_found(pe: &ParquetError) -> bool {
    let msg = pe.to_string();
    msg.contains("Object at location") && msg.contains("not found")
}

/// Build the message for a `CannotReadFile` error. parquet-rs reports a bad magic / unreadable
/// footer as `"Invalid Parquet file. Corrupt footer"`, whereas Spark's own reader (and Spark's
/// `ParquetQuerySuite`) phrase it as `"<file> is not a Parquet file"`. Append Spark's phrasing so
/// the cause carries it; the outer `cannotReadFilesError` wrapper ("Encountered error while reading
/// file …") is unchanged, so this composes with Spark's tests without changing the FAILED_READ_FILE
/// wrapping. Other read failures (corrupt pages, EOF, IO) keep their native message verbatim.
fn cannot_read_file_message(error: &DataFusionError) -> String {
    let msg = error.to_string();
    if msg.contains("Invalid Parquet file") && !msg.contains("is not a Parquet file") {
        format!("{msg} (file is not a Parquet file)")
    } else {
        msg
    }
}

/// Try to convert a DataFusion "Unable to get field named" error into a SparkError.
/// DataFusion produces this error when reading Parquet files with duplicate field names
/// in case-insensitive mode. For example, if a Parquet file has columns "B" and "b",
/// DataFusion may deduplicate them and report: Unable to get field named "b". Valid
/// fields: ["A", "B"]. When the requested field has a case-insensitive match among the
/// valid fields, we convert this to Spark's _LEGACY_ERROR_TEMP_2093 error.
fn try_convert_duplicate_field_error(error_msg: &str) -> Option<SparkError> {
    // Match: Schema error: Unable to get field named "X". Valid fields: [...]
    lazy_static! {
        static ref FIELD_RE: Regex =
            Regex::new(r#"Unable to get field named "([^"]+)"\. Valid fields: \[(.+)\]"#).unwrap();
    }
    if let Some(caps) = FIELD_RE.captures(error_msg) {
        let requested_field = caps.get(1)?.as_str();
        let requested_lower = requested_field.to_lowercase();
        // Parse field names from the Valid fields list: ["A", "B"] or [A, B, b]
        let valid_fields_raw = caps.get(2)?.as_str();
        let all_fields: Vec<String> = valid_fields_raw
            .split(',')
            .map(|s| s.trim().trim_matches('"').to_string())
            .collect();
        // Find fields that match case-insensitively
        let mut matched: Vec<String> = all_fields
            .into_iter()
            .filter(|f| f.to_lowercase() == requested_lower)
            .collect();
        // Need at least one case-insensitive match to treat this as a duplicate field error.
        // DataFusion may deduplicate columns case-insensitively, so the valid fields list
        // might contain only one variant (e.g. "B" when file has both "B" and "b").
        // If requested field differs from the match, both existed in the original file.
        if matched.is_empty() {
            return None;
        }
        // Add the requested field name if it's not already in the list (different case)
        if !matched.iter().any(|f| f == requested_field) {
            matched.push(requested_field.to_string());
        }
        let matched_refs: Vec<&str> = matched.iter().map(String::as_str).collect();
        Some(SparkError::duplicate_field_case_insensitive(
            requested_field,
            &matched_refs,
        ))
    } else {
        None
    }
}

// It is currently undefined behavior to unwind from Rust code into foreign code, so we can wrap
// our JNI functions and turn these panics into a `RuntimeException`.
pub fn try_unwrap_or_throw<T, F>(env: &EnvUnowned, f: F) -> T
where
    T: JNIDefault,
    F: FnOnce(&mut Env) -> Result<T, CometError> + UnwindSafe,
{
    let raw = env.as_raw();
    let mut env1 = unsafe { EnvUnowned::from_raw(raw) };
    match env1.with_env(f).into_outcome() {
        Outcome::Ok(value) => value,
        Outcome::Err(err) => {
            let mut guard = unsafe { jni::AttachGuard::from_unowned(raw) };
            unwrap_or_throw_default(guard.borrow_env_mut(), Err(err))
        }
        Outcome::Panic(payload) => {
            let mut guard = unsafe { jni::AttachGuard::from_unowned(raw) };
            unwrap_or_throw_default(guard.borrow_env_mut(), Err(CometError::from(payload)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io,
        path::PathBuf,
        sync::{Arc, Once},
    };

    use jni::{
        objects::{JClass, JIntArray, JObject, JString, JThrowable},
        sys::{jintArray, jstring},
        EnvUnowned, InitArgsBuilder, JNIVersion, JavaVM,
    };

    use assertables::assert_starts_with;

    pub fn jvm() -> &'static Arc<JavaVM> {
        static mut JVM: Option<Arc<JavaVM>> = None;
        static INIT: Once = Once::new();

        // Install the panic hook
        init();

        INIT.call_once(|| {
            // Add comet-common classes to the classpath so we can find the Comet exception
            // classes (CometNativeException, CometQueryExecutionException, etc.).
            let mut common_classes = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            common_classes.push("../../common/target/classes");
            let mut class_path = common_classes
                .as_path()
                .to_str()
                .expect("common classes as an str")
                .to_string();
            class_path.insert_str(0, "-Djava.class.path=");

            // Build the VM properties
            let jvm_args = InitArgsBuilder::new()
                // Pass the JNI API version (default is 8)
                .version(JNIVersion::V1_8)
                // You can additionally pass any JVM options (standard, like a system property,
                // or VM-specific).
                // Here we enable some extra JNI checks useful during development
                .option("-Xcheck:jni")
                .option(class_path.as_str())
                .build()
                .unwrap_or_else(|e| panic!("{e:#?}"));

            let jvm = JavaVM::new(jvm_args).unwrap_or_else(|e| panic!("{e:#?}"));

            #[allow(static_mut_refs)]
            unsafe {
                JVM = Some(Arc::new(jvm));
            }
        });

        #[allow(static_mut_refs)]
        unsafe {
            JVM.as_ref().unwrap()
        }
    }

    /// Wraps `error` the way a DataFusion operator would, throws it, and asserts the pending Java
    /// exception is `expected_class` with the message intact -- i.e. that the variant kept its own
    /// JVM exception class instead of collapsing into `CometNativeException`.
    fn assert_survives_datafusion_wrappers(error: CometError, message: &str, expected_class: &str) {
        let wrapped = DataFusionError::Shared(Arc::new(DataFusionError::Context(
            "executing operator".to_string(),
            Box::new(DataFusionError::from(error)),
        )));
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                unwrap_or_throw_default::<()>(env, Err(CometError::from(wrapped)));
                assert_pending_java_exception_detailed(env, Some(expected_class), Some(message));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore)] // miri cannot create a JVM.
    fn shuffle_size_limit_survives_datafusion_wrappers_and_jni() {
        let message = "Remote shuffle exceeds spark.comet.shuffle.rss.maxInFlightBytes";
        assert_survives_datafusion_wrappers(
            CometError::ShuffleSizeLimit(message.to_string()),
            message,
            "org/apache/comet/CometShuffleSizeLimitException",
        );
    }

    #[test]
    fn shuffle_size_limit_is_not_inferred_from_error_text() {
        let error = CometError::from(DataFusionError::Execution(
            "Remote shuffle exceeds spark.comet.shuffle.rss.maxInFlightBytes".to_string(),
        ));
        assert!(typed_jvm_exception(&error).is_none());
    }

    /// The native Iceberg writer rejects unclustered input with iceberg-java's own
    /// `IllegalStateException`, so it has to survive the same wrappers.
    #[test]
    #[cfg_attr(miri, ignore)] // miri cannot create a JVM.
    fn illegal_state_survives_datafusion_wrappers_and_jni() {
        let message = "Incoming records violate the writer assumption that records are clustered";
        assert_survives_datafusion_wrappers(
            CometError::IllegalState(message.to_string()),
            message,
            "java/lang/IllegalStateException",
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn error_from_panic() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                let env_unowned = unsafe { EnvUnowned::from_raw(env.get_raw()) };
                try_unwrap_or_throw(&env_unowned, |_| -> CometResult<()> {
                    panic!("oops!");
                });

                assert_pending_java_exception_detailed(
                    env,
                    Some("java/lang/RuntimeException"),
                    Some("oops!"),
                );
                Ok(())
            })
            .unwrap();
    }

    // Verify that functions that return an object are handled correctly.  This is basically
    // a test of the "happy path".
    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn object_result() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                let clazz = env.find_class(jni::jni_str!("java/lang/Object")).unwrap();
                let input = env.new_string("World").unwrap();

                let actual = unsafe {
                    Java_Errors_hello(&EnvUnowned::from_raw(env.get_raw()), clazz, input)
                };
                let actual_s = unsafe { JString::from_raw(env, actual) };

                let actual_string = actual_s.try_to_string(env).unwrap();
                assert_eq!("Hello, World!", actual_string);
                Ok(())
            })
            .unwrap();
    }

    // Verify that functions that return an native time are handled correctly.  This is basically
    // a test of the "happy path".
    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn jlong_result() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                // Class java.lang.object is just a stand-in
                let class = env.find_class(jni::jni_str!("java/lang/Object")).unwrap();
                let a: jlong = 6;
                let b: jlong = 3;
                let actual =
                    unsafe { Java_Errors_div(&EnvUnowned::from_raw(env.get_raw()), class, a, b) };

                assert_eq!(2, actual);
                Ok(())
            })
            .unwrap();
    }

    // Verify that functions that return an array can handle throwing exceptions.  The test
    // causes an exception by dividing by zero.
    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn jlong_panic_exception() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                // Class java.lang.object is just a stand-in
                let class = env.find_class(jni::jni_str!("java/lang/Object")).unwrap();
                let a: jlong = 6;
                let b: jlong = 0;
                let _actual =
                    unsafe { Java_Errors_div(&EnvUnowned::from_raw(env.get_raw()), class, a, b) };

                assert_pending_java_exception_detailed(
                    env,
                    Some("java/lang/RuntimeException"),
                    Some("attempt to divide by zero"),
                );
                Ok(())
            })
            .unwrap();
    }

    // Verify that functions that return an native time are handled correctly.  This is basically
    // a test of the "happy path".
    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn jlong_result_ok() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                // Class java.lang.object is just a stand-in
                let class = env.find_class(jni::jni_str!("java/lang/Object")).unwrap();
                let a: JString = env.new_string("9").unwrap();
                let b: JString = env.new_string("3").unwrap();
                let actual = unsafe {
                    Java_Errors_div_with_parse(&EnvUnowned::from_raw(env.get_raw()), class, a, b)
                };

                assert_eq!(3, actual);
                Ok(())
            })
            .unwrap();
    }

    // Verify that functions that return an native time are handled correctly.  This is basically
    // a test of the "happy path".
    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn jlong_result_err() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                // Class java.lang.object is just a stand-in
                let class = env.find_class(jni::jni_str!("java/lang/Object")).unwrap();
                let a: JString = env.new_string("NaN").unwrap();
                let b: JString = env.new_string("3").unwrap();
                let _actual = unsafe {
                    Java_Errors_div_with_parse(&EnvUnowned::from_raw(env.get_raw()), class, a, b)
                };

                assert_pending_java_exception_detailed(
                    env,
                    Some("java/lang/NumberFormatException"),
                    Some("invalid digit found in string"),
                );
                Ok(())
            })
            .unwrap();
    }

    // Verify that functions that return an array are handled correctly.  This is basically
    // a test of the "happy path".
    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn jint_array_result() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                // Class java.lang.object is just a stand-in
                let class = env.find_class(jni::jni_str!("java/lang/Object")).unwrap();
                let buf = [2, 4, 6];
                let input = env.new_int_array(3).unwrap();
                input.set_region(env, 0, &buf).unwrap();
                let actual = unsafe {
                    Java_Errors_array_div(&EnvUnowned::from_raw(env.get_raw()), class, &input, 2)
                };
                let actual_s = unsafe { JIntArray::from_raw(env, actual) };

                let mut buf: [i32; 3] = [0; 3];
                actual_s.get_region(env, 0, &mut buf).unwrap();
                assert_eq!([1, 2, 3], buf);
                Ok(())
            })
            .unwrap();
    }

    // Verify that functions that return an array can handle throwing exceptions.  The test
    // causes an exception by dividing by zero.
    #[test]
    #[cfg_attr(miri, ignore)] // miri can't call foreign function `dlopen`
    pub fn jint_array_panic_exception() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                // Class java.lang.object is just a stand-in
                let class = env.find_class(jni::jni_str!("java/lang/Object")).unwrap();
                let buf = [2, 4, 6];
                let input = env.new_int_array(3).unwrap();
                input.set_region(env, 0, &buf).unwrap();
                let _actual = unsafe {
                    Java_Errors_array_div(&EnvUnowned::from_raw(env.get_raw()), class, &input, 0)
                };

                assert_pending_java_exception_detailed(
                    env,
                    Some("java/lang/RuntimeException"),
                    Some("attempt to divide by zero"),
                );
                Ok(())
            })
            .unwrap();
    }

    /// Classifies `error` and returns (status, class, message, payload).
    fn classify(error: CometError) -> (NativeStatus, String, String, serde_json::Value) {
        let native_error = NativeError::from_comet_error(&error);
        let payload: serde_json::Value =
            serde_json::from_str(&native_error.to_payload()).expect("payload is JSON");
        (
            native_error.status,
            native_error.exception_class().to_string(),
            native_error.message().to_string(),
            payload,
        )
    }

    const QUERY_EXECUTION_EXCEPTION: &str =
        "org/apache/comet/exceptions/CometQueryExecutionException";

    #[test]
    fn native_error_spark_error() {
        let spark_error = SparkError::DivideByZero;
        let json = spark_error.to_json();
        let (status, class, message, payload) = classify(CometError::Spark(spark_error));
        assert_eq!(status, NativeStatus::Error);
        assert_eq!(class, QUERY_EXECUTION_EXCEPTION);
        assert_eq!(message, json);
        assert_eq!(payload["kind"], "spark");
        assert_eq!(payload["sparkError"]["errorClass"], "DIVIDE_BY_ZERO");
        assert_eq!(payload["sparkError"]["errorType"], "DivideByZero");
    }

    #[test]
    fn native_error_spark_error_through_datafusion() {
        let with_context = SparkErrorWithContext::new(SparkError::DivideByZero);
        let json = with_context.to_json();
        let (_, class, message, _) =
            classify(CometError::from(DataFusionError::from(with_context)));
        assert_eq!(class, QUERY_EXECUTION_EXCEPTION);
        assert_eq!(message, json);

        let (_, class, message, _) = classify(CometError::from(DataFusionError::External(
            Box::new(SparkError::DivideByZero),
        )));
        assert_eq!(class, QUERY_EXECUTION_EXCEPTION);
        assert_eq!(message, SparkError::DivideByZero.to_json());
    }

    #[test]
    fn native_error_read_ancient_datetime_through_datafusion() {
        let spark_error = SparkError::read_ancient_datetime("d", false);
        let json = spark_error.to_json();
        let (status, class, message, payload) = classify(CometError::from(
            DataFusionError::External(Box::new(spark_error)),
        ));
        assert_eq!(status, NativeStatus::Error);
        assert_eq!(class, QUERY_EXECUTION_EXCEPTION);
        assert_eq!(message, json);
        assert_eq!(payload["sparkError"]["errorType"], "ReadAncientDatetime");
        assert_eq!(
            payload["sparkError"]["errorClass"],
            "INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME"
        );
        assert_eq!(payload["sparkError"]["params"]["format"], "Parquet");
    }

    #[test]
    fn native_error_file_read_error() {
        let error = CometError::from(DataFusionError::Context(
            "reading".to_string(),
            Box::new(DataFusionError::ParquetError(Box::new(
                ParquetError::General("Invalid Parquet file. Corrupt footer".to_string()),
            ))),
        ));
        let (status, class, _, payload) = classify(error);
        assert_eq!(status, NativeStatus::Error);
        assert_eq!(class, QUERY_EXECUTION_EXCEPTION);
        assert_eq!(payload["sparkError"]["errorType"], "CannotReadFile");
    }

    #[test]
    fn native_error_typed_class_through_datafusion_wrappers() {
        let message = "Remote shuffle exceeds spark.comet.shuffle.rss.maxInFlightBytes";
        let error = CometError::from(DataFusionError::Shared(Arc::new(DataFusionError::Context(
            "executing operator".to_string(),
            Box::new(DataFusionError::from(CometError::ShuffleSizeLimit(
                message.to_string(),
            ))),
        ))));
        let (status, class, actual_message, payload) = classify(error);
        assert_eq!(status, NativeStatus::Error);
        assert_eq!(class, "org/apache/comet/CometShuffleSizeLimitException");
        assert_eq!(actual_message, message);
        assert_eq!(payload["kind"], "new");
        assert!(payload["sparkError"].is_null());
    }

    #[test]
    fn native_error_natural_exception_classes() {
        let (_, class, message, _) = classify(CometError::Internal("oops".to_string()));
        assert_eq!(class, "org/apache/comet/CometNativeException");
        assert_eq!(message, "Comet Internal Error: oops");

        let parse_error = "x".parse::<i32>().unwrap_err();
        let (_, class, message, _) = classify(CometError::from(parse_error.clone()));
        assert_eq!(class, "java/lang/NumberFormatException");
        assert_eq!(message, parse_error.to_string());

        let (_, class, _, _) = classify(CometError::from(std::io::Error::other("disk gone")));
        assert_eq!(class, "java/io/IOException");

        let (_, class, message, _) = classify(CometError::IllegalState("bad".to_string()));
        assert_eq!(class, "java/lang/IllegalStateException");
        assert_eq!(message, "bad");

        let (_, class, message, _) = classify(CometError::NoSuchElement("gone".to_string()));
        assert_eq!(class, "java/util/NoSuchElementException");
        assert_eq!(message, "gone");
    }

    /// The native UDF failures `CometNativeUDF.register` reports keep their exception class and
    /// exact message, also when DataFusion wraps them.
    #[test]
    fn native_udf_errors_keep_their_class_through_datafusion_wrappers() {
        for (error, expected_class) in [
            (
                CometError::NativeUdfNotAllowed("refused".to_string()),
                "org/apache/comet/udf/CometNativeUdfNotAllowedException",
            ),
            (
                CometError::NativeUdfAbi("refused".to_string()),
                "org/apache/comet/udf/CometNativeUdfAbiException",
            ),
            (
                CometError::NoSuchElement("refused".to_string()),
                "java/util/NoSuchElementException",
            ),
        ] {
            let (status, class, message, _) = classify(error);
            assert_eq!(status, NativeStatus::Error);
            assert_eq!(class, expected_class);
            assert_eq!(message, "refused");
        }

        let wrapped = CometError::from(DataFusionError::Context(
            "planning".to_string(),
            Box::new(DataFusionError::from(CometError::NativeUdfAbi(
                "refused".to_string(),
            ))),
        ));
        let (_, class, message, _) = classify(wrapped);
        assert_eq!(class, "org/apache/comet/udf/CometNativeUdfAbiException");
        assert_eq!(message, "refused");
    }

    #[test]
    fn native_error_message_based_fallbacks() {
        let (_, class, _, payload) = classify(CometError::Internal(
            "file not found: No such file or directory".to_string(),
        ));
        assert_eq!(class, QUERY_EXECUTION_EXCEPTION);
        assert_eq!(payload["sparkError"]["errorType"], "FileNotFound");

        let (_, class, _, _) = classify(CometError::from(DataFusionError::Execution(
            r#"Unable to get field named "b". Valid fields: ["A", "B"]"#.to_string(),
        )));
        assert_eq!(class, QUERY_EXECUTION_EXCEPTION);
    }

    /// DataFusion's spill-limit error, produced by a real `DiskManager` rather than copied, so a
    /// rewording in a DataFusion upgrade fails this test instead of silently dropping the hint.
    fn spill_limit_error() -> io::Error {
        use datafusion::execution::disk_manager::DiskManagerBuilder;
        use std::io::Write;

        let disk_manager = Arc::new(
            DiskManagerBuilder::default()
                .with_max_temp_directory_size(10)
                .build()
                .unwrap(),
        );
        let file = disk_manager.create_tmp_file("spill limit test").unwrap();
        let mut writer = file.open_writer().unwrap();
        writer.write_all(&[0u8; 1024]).unwrap_err()
    }

    #[test]
    fn spill_limit_error_names_the_comet_config() {
        for error in [
            DataFusionError::IoError(spill_limit_error()),
            DataFusionError::ArrowError(Box::new(ArrowError::from(spill_limit_error())), None),
            DataFusionError::External(Box::new(spill_limit_error())),
        ] {
            let error = CometError::from(error);
            assert!(error.to_string().contains(DATAFUSION_SPILL_LIMIT_KEY));
            let expected = format!("{error}\n{SPILL_LIMIT_HINT}");
            let (_, class, message, _) = classify(error);
            assert_eq!(class, "org/apache/comet/CometNativeException");
            assert_eq!(message, expected);
        }

        let other = CometError::from(io::Error::other("disk gone"));
        let expected = other.to_string();
        let (_, _, message, _) = classify(other);
        assert_eq!(message, expected);
    }

    /// DataFusion's external-sort OOM error, produced by a real `SortExec` whose memory pool
    /// cannot hold a single batch, so a rewording in a DataFusion upgrade fails this test instead
    /// of silently dropping the hint.
    fn sort_oom_error() -> DataFusionError {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::execution::TaskContext;
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::sorts::sort::SortExec;
        use datafusion::physical_plan::ExecutionPlan;
        use futures::StreamExt;

        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![3, 1, 2]))],
        )
        .unwrap();
        let input =
            MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None).unwrap();
        let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(
            col("a", &schema).unwrap(),
        )])
        .unwrap();
        let sort = SortExec::new(ordering, input);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(1)))
            .build_arc()
            .unwrap();
        let task_ctx = Arc::new(TaskContext::default().with_runtime(runtime));
        let mut stream = sort.execute(0, task_ctx).unwrap();
        futures::executor::block_on(stream.next())
            .unwrap()
            .unwrap_err()
    }

    #[test]
    fn sort_oom_error_names_the_comet_config() {
        assert_eq!(
            datafusion::common::config::ConfigOptions::default()
                .execution
                .sort_spill_reservation_bytes,
            10 * 1024 * 1024
        );

        for error in [
            sort_oom_error(),
            DataFusionError::Shared(Arc::new(sort_oom_error())),
        ] {
            let error = CometError::from(error);
            assert!(error.to_string().contains(DATAFUSION_SORT_MEMORY_KEY));
            let expected = format!("{error}\n{SORT_MEMORY_HINT}");
            let (_, class, message, _) = classify(error);
            assert_eq!(class, "org/apache/comet/CometNativeException");
            assert_eq!(message, expected);
        }

        let other = CometError::from(DataFusionError::ResourcesExhausted(
            "Failed to acquire 1024 bytes".to_string(),
        ));
        let expected = other.to_string();
        let (_, _, message, _) = classify(other);
        assert_eq!(message, expected);
    }

    #[test]
    fn native_error_panic() {
        let panic = CometError::Panic {
            msg: "Some Error Message".to_string(),
        };
        let (status, class, message, payload) = classify(panic);
        assert_eq!(status, NativeStatus::Panic);
        assert_eq!(class, "org/apache/comet/CometNativeException");
        assert_eq!(message, "Some Error Message");
        assert_eq!(payload["status"], "Panic");
    }

    #[test]
    fn native_error_payload_shape() {
        let error = CometError::from(DataFusionError::Context(
            "outer".to_string(),
            Box::new(DataFusionError::Execution("inner".to_string())),
        ));
        let native_error = NativeError::from_comet_error(&error);
        let payload: serde_json::Value = serde_json::from_str(&native_error.to_payload()).unwrap();
        assert_eq!(payload["version"], NATIVE_ERROR_PAYLOAD_VERSION);
        assert_eq!(payload["status"], "Error");
        assert_eq!(payload["kind"], "new");
        assert_eq!(payload["exceptionClass"], native_error.exception_class());
        assert_eq!(payload["message"], native_error.message());
        assert_eq!(
            payload["causes"],
            serde_json::json!(native_error.causes.clone())
        );
        assert_eq!(
            native_error.causes.first(),
            Some(&error_source_string(&error))
        );
        assert_eq!(NativeStatus::Ok as i32, 0);
        assert_eq!(NativeStatus::Error as i32, 1);
        assert_eq!(NativeStatus::Panic as i32, 2);
        assert_eq!(NativeStatus::JavaThrowable as i32, 3);
    }

    fn error_source_string(error: &CometError) -> String {
        std::error::Error::source(error).unwrap().to_string()
    }

    #[test]
    fn catch_native_reports_errors_and_panics() {
        assert_eq!(catch_native(|| Ok(7)).unwrap(), 7);

        let failure =
            catch_native(|| -> CometResult<()> { Err(CometError::Internal("oops".to_string())) })
                .unwrap_err();
        let native_error = failure.native_error();
        assert_eq!(native_error.status, NativeStatus::Error);
        assert_eq!(native_error.message(), "Comet Internal Error: oops");

        let failure = catch_native(|| -> CometResult<()> { panic!("boom") }).unwrap_err();
        let native_error = failure.native_error();
        assert_eq!(native_error.status, NativeStatus::Panic);
        assert_eq!(
            native_error.exception_class(),
            "org/apache/comet/CometNativeException"
        );
        assert!(native_error.message().starts_with("boom"));
    }

    /// Resumes on this thread a panic raised on another one, as DataFusion does with the panics
    /// of its spawned tasks. `resume_unwind` does not run the panic hook.
    fn resume_panic_from_another_thread() -> CometResult<()> {
        let payload = std::thread::spawn(|| panic!("spawned thread"))
            .join()
            .expect_err("the spawned thread panics");
        std::panic::resume_unwind(payload)
    }

    /// A panic's exception carries its own message, also when it is resumed from another thread
    /// after this thread handled a panic with the same message. The hook logs the backtrace.
    #[test]
    fn panic_exception_carries_only_its_message() {
        init();
        type Call = fn() -> CometResult<()>;
        let cases: [(&str, Call); 2] = [
            ("spawned thread", resume_panic_from_another_thread),
            // A panic with the same message handled during the call.
            ("spawned thread", || {
                let handled = std::panic::catch_unwind(|| panic!("spawned thread"));
                assert!(handled.is_err());
                resume_panic_from_another_thread()
            }),
        ];
        for (message, call) in cases {
            let failure = catch_native(call).unwrap_err();
            let native_error = failure.native_error();
            assert_eq!(native_error.status, NativeStatus::Panic);
            assert_eq!(native_error.message(), message);
        }
    }

    /// The hook logs a panic's message and location, then its backtrace, in one report. The hook
    /// itself is not run here: `PanicHookInfo` cannot be built outside a panic.
    #[test]
    fn panic_report_has_the_panic_and_its_backtrace() {
        let report = panic_report(
            "panicked at src/lib.rs:7:9:\nboom",
            "   0: comet::f\n   1: comet::g",
        );
        assert_eq!(
            report,
            "Comet native panic: panicked at src/lib.rs:7:9:\nboom\n   0: comet::f\n   1: comet::g"
        );
    }

    /// A throwable captured during an upcall is rethrown as the same object.
    #[test]
    #[cfg_attr(miri, ignore)] // miri cannot create a JVM.
    fn java_exception_is_rethrown() {
        jvm()
            .attach_current_thread(|env| -> jni::errors::Result<()> {
                let message: JObject = env.new_string("from jvm")?.into();
                let throwable = env.new_object(
                    jni::jni_str!("java/lang/IllegalArgumentException"),
                    jni::jni_sig!("(Ljava/lang/String;)V"),
                    &[jni::objects::JValue::Object(&message)],
                )?;
                let throwable = unsafe { JThrowable::from_raw(env, throwable.into_raw()) };
                let error = CometError::JavaException {
                    class: "java.lang.IllegalArgumentException".to_string(),
                    msg: "from jvm".to_string(),
                    throwable: env.new_global_ref(throwable)?,
                };
                let native_error = NativeError::from_comet_error(&error);
                assert_eq!(native_error.status, NativeStatus::JavaThrowable);
                let payload: serde_json::Value =
                    serde_json::from_str(&native_error.to_payload()).unwrap();
                assert_eq!(payload["kind"], "rethrow");

                unwrap_or_throw_default::<()>(env, Err(error));
                assert_pending_java_exception_detailed(
                    env,
                    Some("java/lang/IllegalArgumentException"),
                    Some("from jvm"),
                );
                Ok(())
            })
            .unwrap();
    }

    // Example of a simple JNI "Hello World" program.  It can be used to demonstrate:
    // * returning an object
    // * throwing an exception from `.expect()`
    #[no_mangle]
    pub extern "system" fn Java_Errors_hello(
        e: &EnvUnowned,
        _class: JClass,
        input: JString,
    ) -> jstring {
        try_unwrap_or_throw(e, |env| {
            let input: String = input.try_to_string(env).expect("Couldn't get java string!");

            let output = env
                .new_string(format!("Hello, {input}!"))
                .expect("Couldn't create java string!");

            Ok(output.into_raw())
        })
    }

    // Example of a simple JNI function that divides.  It can be used to demonstrate:
    // * returning an native type
    // * throwing an exception when dividing by zero
    #[no_mangle]
    pub extern "system" fn Java_Errors_div(
        env: &EnvUnowned,
        _class: JClass,
        a: jlong,
        b: jlong,
    ) -> jlong {
        try_unwrap_or_throw(env, |_| Ok(a / b))
    }

    #[no_mangle]
    pub extern "system" fn Java_Errors_div_with_parse(
        e: &EnvUnowned,
        _class: JClass,
        a: JString,
        b: JString,
    ) -> jlong {
        try_unwrap_or_throw(e, |env| {
            let a_value: i64 = a.try_to_string(env)?.parse()?;
            let b_value: i64 = b.try_to_string(env)?.parse()?;
            Ok(a_value / b_value)
        })
    }

    // Example of a simple JNI function that divides.  It can be used to demonstrate:
    // * returning an array
    // * throwing an exception when dividing by zero
    #[no_mangle]
    pub extern "system" fn Java_Errors_array_div(
        e: &EnvUnowned,
        _class: JClass,
        input: &JIntArray,
        divisor: jint,
    ) -> jintArray {
        try_unwrap_or_throw(e, |env| {
            let mut input_buf: [jint; 3] = [0; 3];
            input.get_region(env, 0, &mut input_buf)?;

            let buf = input_buf.map(|v| -> jint { v / divisor });

            let result = env.new_int_array(3)?;
            result.set_region(env, 0, &buf)?;
            Ok(result.into_raw())
        })
    }

    // Helper method that asserts there is a pending Java exception which is an `instance_of`
    // `expected_type` with a message matching `expected_message` and clears it if any.
    fn assert_pending_java_exception_detailed(
        env: &mut Env,
        expected_type: Option<&str>,
        expected_message: Option<&str>,
    ) {
        assert!(env.exception_check());
        let exception = env.exception_occurred().expect("Unable to get exception");
        env.exception_clear();

        if let Some(expected_type) = expected_type {
            assert_exception_type(env, &exception, expected_type);
        }

        if let Some(expected_message) = expected_message {
            assert_exception_message(env, exception, expected_message);
        }
    }

    // Asserts that exception is an `instance_of` `expected_type` type.
    fn assert_exception_type(env: &mut Env, exception: &JThrowable, expected_type: &str) {
        if !env
            .is_instance_of(exception, jni::strings::JNIString::new(expected_type))
            .unwrap()
        {
            let class: JClass = env.get_object_class(exception).unwrap();
            let name = env
                .call_method(
                    class,
                    jni::jni_str!("getName"),
                    jni::jni_sig!("()Ljava/lang/String;"),
                    &[],
                )
                .unwrap()
                .l()
                .unwrap();
            let name_string = unsafe { JString::from_raw(env, name.into_raw()) };
            let class_name: String = name_string.try_to_string(env).unwrap();
            assert_eq!(class_name.replace('.', "/"), expected_type);
        };
    }

    // Asserts that exception's message matches `expected_message`.
    fn assert_exception_message(env: &mut Env, exception: JThrowable, expected_message: &str) {
        let message = env
            .call_method(
                exception,
                jni::jni_str!("getMessage"),
                jni::jni_sig!("()Ljava/lang/String;"),
                &[],
            )
            .unwrap()
            .l()
            .unwrap();
        let message_string = unsafe { JString::from_raw(env, message.into_raw()) };
        let msg_rust: String = message_string.try_to_string(env).unwrap();
        println!("{msg_rust}");
        assert_starts_with!(msg_rust, expected_message);
    }

    // --- try_classify_file_read_error: typed classification of file-read DataFusionErrors ---
    // These guard the variant matching that replaced JVM-side error-message string matching. They
    // need no JVM (pure DataFusionError -> Option<SparkError>), so they also run under miri.

    use datafusion::common::DataFusionError;

    fn file_path_of(err: &SparkError) -> &str {
        match err {
            SparkError::CannotReadFile { file_path, .. } => file_path,
            other => panic!("expected CannotReadFile, got {other:?}"),
        }
    }

    /// A `SparkError` the Parquet reader raised on open stays typed through the `ParquetError`
    /// wrapper and through `Context` and `Shared` wrappers, while an ordinary reader error does
    /// not match.
    #[test]
    fn extract_spark_payload_through_parquet_external() {
        let raised = DataFusionError::ParquetError(Box::new(ParquetError::External(Box::new(
            SparkError::ParquetMissingFieldIds {
                file_path: "a.parquet".to_string(),
            },
        ))));
        assert!(matches!(
            extract_spark_payload(&raised),
            Some(SparkPayload::Bare(SparkError::ParquetMissingFieldIds { file_path }))
                if file_path == "a.parquet"
        ));
        let wrapped = DataFusionError::Context("open".to_string(), Box::new(raised));
        assert!(matches!(
            extract_spark_payload(&wrapped),
            Some(SparkPayload::Bare(
                SparkError::ParquetMissingFieldIds { .. }
            ))
        ));
        let shared = DataFusionError::Shared(Arc::new(wrapped));
        assert!(matches!(
            extract_spark_payload(&shared),
            Some(SparkPayload::Bare(
                SparkError::ParquetMissingFieldIds { .. }
            ))
        ));
        let corrupt = DataFusionError::ParquetError(Box::new(ParquetError::General(
            "corrupt footer".to_string(),
        )));
        assert!(extract_spark_payload(&corrupt).is_none());
    }

    #[test]
    fn classify_parquet_error_is_file_read() {
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::General(
            "corrupt footer".to_string(),
        )));
        let classified = try_classify_file_read_error(&e);
        assert!(
            classified.is_some(),
            "ParquetError should classify as file-read"
        );
        // No path available from a bare ParquetError; JVM fills it from the per-task list.
        assert_eq!(file_path_of(&classified.unwrap()), "");
    }

    fn bare_spark_error(error: &DataFusionError) -> &SparkError {
        match extract_spark_payload(error) {
            Some(SparkPayload::Bare(spark_error)) => spark_error,
            _ => panic!("expected a bare Spark error, got {error:?}"),
        }
    }

    /// A read failure classified inside the file's scan names that file, through the wrappers
    /// DataFusion adds, and keeps the message the JNI boundary would have built.
    #[test]
    fn with_scan_file_path_names_read_failures() {
        let path = "file:///data/part-00001.parquet";
        let corrupt = DataFusionError::Context(
            "open".to_string(),
            Box::new(DataFusionError::ParquetError(Box::new(
                ParquetError::General("Corrupt footer".to_string()),
            ))),
        );
        let classified = try_classify_file_read_error(&corrupt).unwrap();
        let named = with_scan_file_path(corrupt, path);
        assert!(matches!((bare_spark_error(&named), &classified),
            (SparkError::CannotReadFile { file_path, message },
                SparkError::CannotReadFile { message: expected, .. })
                if file_path == path && message == expected));
    }

    /// Schema-conversion and missing-field-id errors gain the path when they have none, and keep
    /// a path they already name. Timestamp overflow always takes the scan's original Spark path.
    #[test]
    fn with_scan_file_path_fills_only_missing_paths() {
        let path = "s3a://bucket/part-00000.parquet";
        let convert = |file_path: &str| SparkError::ParquetSchemaConvert {
            file_path: file_path.to_string(),
            column: "[a]".to_string(),
            physical_type: "BINARY".to_string(),
            spark_type: "int".to_string(),
        };
        let named = with_scan_file_path(convert("").into(), path);
        assert!(matches!(bare_spark_error(&named),
            SparkError::ParquetSchemaConvert { file_path, .. } if file_path == path));
        let kept = with_scan_file_path(convert("other.parquet").into(), path);
        assert!(matches!(bare_spark_error(&kept),
            SparkError::ParquetSchemaConvert { file_path, .. } if file_path == "other.parquet"));

        let missing_ids = SparkError::ParquetMissingFieldIds {
            file_path: String::new(),
        };
        let named = with_scan_file_path(missing_ids.into(), path);
        assert!(matches!(bare_spark_error(&named),
            SparkError::ParquetMissingFieldIds { file_path } if file_path == path));

        let overflow = SparkError::ParquetTimestampOverflow {
            file_path: "/normalized/part-00000.parquet".to_string(),
        };
        let named = with_scan_file_path(overflow.into(), path);
        assert!(matches!(bare_spark_error(&named),
            SparkError::ParquetTimestampOverflow { file_path } if file_path == path));
    }

    /// Errors that are not per-file read failures surface unchanged: a missing file, a pushed-down
    /// predicate failing inside the reader, a non-file Spark error, and a plain execution error.
    #[test]
    fn with_scan_file_path_leaves_other_errors() {
        let path = "file:///data/part-00001.parquet";
        let not_found =
            DataFusionError::ObjectStore(Box::new(datafusion::object_store::Error::NotFound {
                path: "data/part-00001.parquet".to_string(),
                source: "gone".into(),
            }));
        assert!(matches!(
            with_scan_file_path(not_found, path),
            DataFusionError::ObjectStore(_)
        ));
        let predicate = DataFusionError::ParquetError(Box::new(ParquetError::External(Box::new(
            ArrowError::ComputeError("Divide by zero".to_string()),
        ))));
        assert!(matches!(
            with_scan_file_path(predicate, path),
            DataFusionError::ParquetError(_)
        ));
        let divide = with_scan_file_path(SparkError::DivideByZero.into(), path);
        assert!(matches!(
            bare_spark_error(&divide),
            SparkError::DivideByZero
        ));
        assert!(matches!(
            with_scan_file_path(DataFusionError::Execution("bug".to_string()), path),
            DataFusionError::Execution(_)
        ));
    }

    #[test]
    fn classify_arrow_parquet_error_is_file_read() {
        // arrow-rs surfaces some parquet read failures as ArrowError::ParquetError.
        let e = DataFusionError::ArrowError(
            Box::new(ArrowError::ParquetError(
                "failed to fill whole buffer".to_string(),
            )),
            None,
        );
        assert!(
            try_classify_file_read_error(&e).is_some(),
            "ArrowError(ParquetError) should classify as file-read"
        );
    }

    #[test]
    fn classify_object_store_not_found_is_file_not_found() {
        // A genuinely-missing file must classify as FileNotFound (-> readCurrentFileNotFoundError
        // on the JVM side), NOT CannotReadFile (-> cannotReadFilesError). The path is carried in
        // the message; the JVM shim extracts it.
        let e = DataFusionError::ObjectStore(Box::new(datafusion::object_store::Error::NotFound {
            path: "file:/tmp/data/part-3.parquet".to_string(),
            source: "missing".into(),
        }));
        match try_classify_file_read_error(&e) {
            Some(SparkError::FileNotFound { message }) => {
                assert!(message.contains("part-3.parquet"), "message was: {message}")
            }
            other => panic!("expected FileNotFound, got {other:?}"),
        }
    }

    #[test]
    fn classify_parquet_error_wrapping_not_found_is_file_not_found() {
        // The parquet reader surfaces a missing data file as ParquetError::External wrapping an
        // object_store NotFound (e.g. a Delta CDC file removed by VACUUM). The NotFound is only
        // reachable through the source chain, but it must still classify as FileNotFound.
        let os = datafusion::object_store::Error::NotFound {
            path: "file:/tmp/t/_change_data/cdc.parquet".to_string(),
            source: "missing".into(),
        };
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::External(
            Box::new(os),
        )));
        match try_classify_file_read_error(&e) {
            Some(SparkError::FileNotFound { .. }) => {}
            other => {
                panic!("expected FileNotFound for a NotFound-wrapping ParquetError, got {other:?}")
            }
        }
    }

    #[test]
    fn classify_flattened_metadata_not_found_is_file_not_found() {
        // DataFusion's CachedParquetFileReader flattens NotFound into a sourceless General error;
        // classification falls back to the message. See #3978.
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::General(
            "Failed to fetch metadata for file /tmp/t/missing.parquet: Object Store error: \
             Object at location /tmp/t/missing.parquet not found: No such file or directory \
             (os error 2)"
                .to_string(),
        )));
        match try_classify_file_read_error(&e) {
            Some(SparkError::FileNotFound { .. }) => {}
            other => {
                panic!("expected FileNotFound for a flattened metadata NotFound, got {other:?}")
            }
        }
    }

    #[test]
    fn classify_corrupt_parquet_error_stays_cannot_read_file() {
        // A corrupt/truncated file (no NotFound in the chain) must remain CannotReadFile
        // (-> FAILED_READ_FILE), unchanged by the FileNotFound carve-out.
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::General(
            "corrupt footer".to_string(),
        )));
        match try_classify_file_read_error(&e) {
            Some(SparkError::CannotReadFile { .. }) => {}
            other => panic!("expected CannotReadFile for a corrupt parquet error, got {other:?}"),
        }
    }

    #[test]
    fn classify_pushed_filter_predicate_error_is_not_file_read() {
        // A pushed-down WHERE predicate that hits an ANSI divide-by-zero while the parquet scan is
        // reading is surfaced by DataFusion's row filter as an ArrowError (ComputeError), which the
        // parquet reader wraps as ParquetError::External(<arrow>). That is an expression failure,
        // NOT a file read, so it must NOT classify as CannotReadFile/FAILED_READ_FILE -- it must
        // fall through (None) so the underlying error surfaces verbatim.
        let predicate_err = ArrowError::ComputeError(
            "Error evaluating filter predicate: External(SparkErrorWithContext { \
             error: DivideByZero, context: Some(..) })"
                .to_string(),
        );
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::External(
            Box::new(predicate_err),
        )));
        assert!(
            try_classify_file_read_error(&e).is_none(),
            "a pushed-down filter-predicate eval error must not be classified as a file read; got {:?}",
            try_classify_file_read_error(&e)
        );
    }

    #[test]
    fn classify_external_io_parquet_error_stays_cannot_read_file() {
        // The structural carve-out above must be narrow: a ParquetError::External wrapping a genuine
        // IO error (a real read failure, not an ArrowError) must STILL classify as CannotReadFile.
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::External(
            Box::new(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "early eof reading footer",
            )),
        )));
        match try_classify_file_read_error(&e) {
            Some(SparkError::CannotReadFile { .. }) => {}
            other => {
                panic!("expected CannotReadFile for an External(io) parquet error, got {other:?}")
            }
        }
    }

    #[test]
    fn classify_invalid_parquet_file_carries_spark_wording() {
        // parquet-rs reports a bad magic / unreadable footer as "Invalid Parquet file. Corrupt
        // footer"; Spark's ParquetQuerySuite asserts the cause says "is not a Parquet file". The
        // CannotReadFile message must carry that phrasing.
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::General(
            "Invalid Parquet file. Corrupt footer".to_string(),
        )));
        match try_classify_file_read_error(&e) {
            Some(SparkError::CannotReadFile { message, .. }) => assert!(
                message.contains("is not a Parquet file"),
                "message was: {message}"
            ),
            other => panic!("expected CannotReadFile, got {other:?}"),
        }
    }

    #[test]
    fn classify_other_parquet_error_keeps_native_message() {
        // A non-magic parquet failure (e.g. corrupt page data) keeps its native message verbatim
        // -- the "is not a Parquet file" phrasing is only added for the magic/footer case.
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::General(
            "could not decode page header".to_string(),
        )));
        match try_classify_file_read_error(&e) {
            Some(SparkError::CannotReadFile { message, .. }) => assert!(
                !message.contains("is not a Parquet file"),
                "message should not be augmented: {message}"
            ),
            other => panic!("expected CannotReadFile, got {other:?}"),
        }
    }

    #[test]
    fn classify_bare_io_error_is_not_file_read() {
        // A bare IoError is not a scan read failure (scans surface ParquetError/ObjectStore); it
        // can come from spill/shuffle, so it must NOT be classified as FAILED_READ_FILE.
        let e = DataFusionError::IoError(io::Error::new(io::ErrorKind::UnexpectedEof, "eof"));
        assert!(try_classify_file_read_error(&e).is_none());
    }

    #[test]
    fn classify_unwraps_context_and_shared() {
        let inner = DataFusionError::ParquetError(Box::new(
            parquet::errors::ParquetError::General("corrupt".to_string()),
        ));
        let ctx = DataFusionError::Context("reading file".to_string(), Box::new(inner));
        assert!(
            try_classify_file_read_error(&ctx).is_some(),
            "Context-wrapped ParquetError should classify"
        );
        let shared = DataFusionError::Shared(Arc::new(DataFusionError::ObjectStore(Box::new(
            datafusion::object_store::Error::NotFound {
                path: "p".to_string(),
                source: "x".into(),
            },
        ))));
        assert!(
            try_classify_file_read_error(&shared).is_some(),
            "Shared-wrapped ObjectStore error should classify"
        );
    }

    #[test]
    fn extract_spark_payload_through_parquet_row_filter() {
        // Shape produced by a pushed-down parquet row filter once DataFusion keeps the typed
        // error (apache/datafusion#24638): the parquet reader wraps the ArrowError it gets
        // from the predicate, which wraps the DataFusionError from the expression.
        let predicate_err =
            DataFusionError::from(SparkErrorWithContext::new(SparkError::DivideByZero))
                .context("Error evaluating filter predicate");
        let e = DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::External(
            Box::new(ArrowError::ExternalError(Box::new(predicate_err))),
        )));
        match extract_spark_payload(&e) {
            Some(SparkPayload::WithContext(ctx)) => {
                assert!(matches!(ctx.error, SparkError::DivideByZero))
            }
            _ => panic!("expected SparkErrorWithContext in {e:?}"),
        }
    }

    #[test]
    fn extract_spark_payload_keeps_context_through_wrappers() {
        // A `SparkErrorWithContext` under a wrapper is returned as is, so its SQL context is kept.
        let e = DataFusionError::from(SparkErrorWithContext::new(SparkError::DivideByZero))
            .context("outer");
        assert!(matches!(
            extract_spark_payload(&e),
            Some(SparkPayload::WithContext(_))
        ));
    }

    #[test]
    fn extract_spark_payload_ignores_stringified_errors() {
        // DataFusion 54/55 formats a failing row-filter predicate into a string, so the typed
        // payload cannot be recovered and the error falls through to generic handling.
        let e = DataFusionError::ArrowError(
            Box::new(ArrowError::ComputeError(
                "Error evaluating filter predicate: External(DivideByZero)".to_string(),
            )),
            None,
        );
        assert!(extract_spark_payload(&e).is_none());
    }

    #[test]
    fn classify_non_file_errors_are_not_file_read() {
        // Execution / Internal errors (and object_store Generic config errors, which arrive as
        // Execution strings) must NOT be masked as file-read failures.
        assert!(try_classify_file_read_error(&DataFusionError::Execution(
            "Hdfs support is not enabled in this build".to_string()
        ))
        .is_none());
        assert!(
            try_classify_file_read_error(&DataFusionError::Internal("bug".to_string())).is_none()
        );
    }
}
