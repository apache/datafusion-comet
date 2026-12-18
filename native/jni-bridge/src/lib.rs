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

//! JVM bridge shared by Comet's Rust crates.
//!
//! The standard build uses jni-rs. The Java 25 build uses the same Rust call sites
//! with opaque handle IDs and a JDK upcall stub. It never receives a JNIEnv.

#![allow(clippy::result_large_err)]

use crate::bindings::objects::JClass;
use crate::bindings::{
    errors::Error,
    objects::{JMethodID, JObject, JString, JThrowable, JValueOwned},
    signature::ReturnType,
    Env, JavaVM,
};
use once_cell::sync::OnceCell;

use errors::{CometError, CometResult};

pub mod errors;
#[cfg(feature = "jni-api")]
pub use jni as bindings;
#[cfg(not(feature = "jni-api"))]
#[path = "ffm/mod.rs"]
pub mod bindings;

#[cfg(feature = "jni-api")]
enum LocalFrameError<E> {
    Closure(E),
    Jni(crate::bindings::errors::Error),
}

#[cfg(feature = "jni-api")]
impl<E> From<crate::bindings::errors::Error> for LocalFrameError<E> {
    fn from(source: crate::bindings::errors::Error) -> Self {
        Self::Jni(source)
    }
}

/// Global reference to the Java VM, initialized during native library setup.
pub static JAVA_VM: OnceCell<JavaVM> = OnceCell::new();

/// Macro for converting JNI Error to Comet Error.
#[macro_export]
macro_rules! jni_map_error {
    ($env:expr, $result:expr) => {{
        match $result {
            Ok(result) => datafusion::error::Result::Ok(result),
            Err(jni_error) => Err($crate::errors::CometError::JNI { source: jni_error }),
        }
    }};
}

/// Macro for converting Rust types to JNI types.
#[macro_export]
macro_rules! jvalues {
    ($($args:expr,)* $(,)?) => {{
        &[$( $crate::bindings::objects::JValue::from($args).as_jni()),*] as &[$crate::bindings::sys::jvalue]
    }}
}

/// Macro for calling a JNI method.
/// The syntax is:
/// jni_call!(env, comet_metric_node(metric_node).add(jname, value) -> ())?;
/// comet_metric_node is the class name stored in [[JVMClasses]].
/// metric_node is the Java object on which the method is called.
/// add is the method name.
/// jname and value are the arguments.
#[macro_export]
macro_rules! jni_call {
    ($env:expr, $clsname:ident($obj:expr).$method:ident($($args:expr),* $(,)?) -> $ret:ty) => {{
        let method_id = paste::paste! {
            $crate::JVMClasses::get().[<$clsname>].[<method_ $method>]
        };
        let ret_type = paste::paste! {
            $crate::JVMClasses::get().[<$clsname>].[<method_ $method _ret>]
        }.clone();
        let args = $crate::jvalues!($($args,)*);

        // Call the JVM method and obtain the returned value
        let ret = $env.call_method_unchecked($obj, method_id, ret_type, args);

        // Check if JVM has thrown any exception, and handle it if so.
        let result = if let Some(exception) = $crate::check_exception($env)? {
            Err(exception.into())
        } else {
            $crate::jni_map_error!($env, ret)
        };

        result.and_then(|result| $crate::jni_map_error!($env, <$ret>::try_from(result)))
    }}
}

#[macro_export]
macro_rules! jni_static_call {
    ($env:expr, $clsname:ident.$method:ident($($args:expr),* $(,)?) -> $ret:ty) => {{
        let clazz = &paste::paste! {
            $crate::JVMClasses::get().[<$clsname>].[<class>]
        };
        let method_id = paste::paste! {
            $crate::JVMClasses::get().[<$clsname>].[<method_ $method>]
        };
        let ret_type = paste::paste! {
            $crate::JVMClasses::get().[<$clsname>].[<method_ $method _ret>]
        }.clone();
        let args = $crate::jvalues!($($args,)*);

        // Call the JVM static method and obtain the returned value
        let ret = $env.call_static_method_unchecked(clazz, method_id, ret_type, args);

        // Check if JVM has thrown any exception, and handle it if so.
        let result = if let Some(exception) = $crate::check_exception($env)? {
            Err(exception.into())
        } else {
            $crate::jni_map_error!($env, ret)
        };

        result.and_then(|result| $crate::jni_map_error!($env, <$ret>::try_from(result)))
    }}
}

/// Macro for creating a new global reference.
#[macro_export]
macro_rules! jni_new_global_ref {
    ($env:expr, $obj:expr) => {{
        $crate::jni_map_error!($env, $env.new_global_ref($obj))
    }};
}

/// Wrapper for JString. Because we cannot implement `TryFrom` trait for `JString` as they
/// are defined in different crates.
pub struct StringWrapper<'a> {
    value: JObject<'a>,
}

impl<'a> StringWrapper<'a> {
    pub fn new(value: JObject<'a>) -> StringWrapper<'a> {
        Self { value }
    }

    pub fn get(&self) -> &JObject<'_> {
        &self.value
    }
}

pub struct BinaryWrapper<'a> {
    value: JObject<'a>,
}

impl<'a> BinaryWrapper<'a> {
    pub fn new(value: JObject<'a>) -> BinaryWrapper<'a> {
        Self { value }
    }

    pub fn get(&self) -> &JObject<'_> {
        &self.value
    }
}

impl<'a> TryFrom<JValueOwned<'a>> for StringWrapper<'a> {
    type Error = Error;

    fn try_from(value: JValueOwned<'a>) -> Result<StringWrapper<'a>, Error> {
        match value {
            JValueOwned::Object(b) => Ok(StringWrapper::new(b)),
            _ => Err(Error::WrongJValueType("object", value.type_name())),
        }
    }
}

impl<'a> TryFrom<JValueOwned<'a>> for BinaryWrapper<'a> {
    type Error = Error;

    fn try_from(value: JValueOwned<'a>) -> Result<BinaryWrapper<'a>, Error> {
        match value {
            JValueOwned::Object(b) => Ok(BinaryWrapper::new(b)),
            _ => Err(Error::WrongJValueType("object", value.type_name())),
        }
    }
}

mod comet_exec;
pub use comet_exec::*;
mod comet_schema_utils;
pub use comet_schema_utils::CometSchemaUtils;
mod arrow_array_stream;
mod comet_metric_node;
mod comet_s3_credential_dispatcher;
mod comet_task_memory_manager;
mod comet_udf_bridge;
mod output_stream_sink;
mod shuffle_block_iterator;
mod shuffle_partition_pusher;

use arrow_array_stream::ArrowArrayStream;
pub use comet_metric_node::*;
pub use comet_s3_credential_dispatcher::CometS3CredentialDispatcher;
pub use comet_task_memory_manager::*;
use comet_udf_bridge::CometUdfBridge;
pub use output_stream_sink::{JavaOutputStreamSink, OutputStreamSink};
use shuffle_block_iterator::CometShuffleBlockIterator;
pub use shuffle_partition_pusher::{JavaShufflePartitionPusher, ShufflePartitionPusher};

/// The JVM classes that are used in the JNI calls.
#[allow(dead_code)] // we need to keep references to Java items to prevent GC
pub struct JVMClasses<'a> {
    /// Cached JClass for "java.lang.Object"
    java_lang_object: JClass<'a>,
    /// Cached JClass for "java.lang.Class"
    java_lang_class: JClass<'a>,
    /// Cached JClass for "java.lang.Throwable"
    java_lang_throwable: JClass<'a>,
    /// Cached method ID for "java.lang.Object#getClass"
    object_get_class_method: JMethodID,
    /// Cached method ID for "java.lang.Class#getName"
    class_get_name_method: JMethodID,
    /// Cached method ID for "java.lang.Throwable#getMessage"
    throwable_get_message_method: JMethodID,
    /// Cached method ID for "java.lang.Throwable#getCause"
    throwable_get_cause_method: JMethodID,

    /// The CometMetricNode class. Used for updating the metrics.
    pub comet_metric_node: CometMetricNode<'a>,
    /// The static CometExec class. Used for getting the subquery result.
    pub comet_exec: CometExec<'a>,
    /// The org.apache.arrow.c.ArrowArrayStream class. Used to get the C struct memory address
    /// when importing a JVM-exported batch stream into native code.
    pub arrow_array_stream: ArrowArrayStream<'a>,
    /// The CometShuffleBlockIterator class. Used for iterating over shuffle blocks.
    pub comet_shuffle_block_iterator: CometShuffleBlockIterator<'a>,
    /// The CometTaskMemoryManager used for interacting with JVM side to
    /// acquire & release native memory.
    pub comet_task_memory_manager: CometTaskMemoryManager<'a>,
    /// The CometUdfBridge class used to dispatch JVM scalar UDFs.
    /// `None` if the class is not on the classpath.
    pub comet_udf_bridge: Option<CometUdfBridge<'a>>,
    /// JNI handles for the CometS3CredentialDispatcher SPI and the CometS3Credentials POJO.
    pub comet_s3_credential_dispatcher: CometS3CredentialDispatcher<'a>,
    /// The CometSchemaUtils class. Used to fold Parquet field names via the JVM's
    /// `String.toLowerCase(Locale.ROOT)` for Spark-compatible case-insensitive resolution.
    /// Holds a global class reference, so unlike the sibling fields it carries no `'a`.
    pub comet_schema_utils: CometSchemaUtils,
}

unsafe impl Send for JVMClasses<'_> {}

unsafe impl Sync for JVMClasses<'_> {}

/// Keeps global references to JVM classes. Used for JNI calls to JVM.
static JVM_CLASSES: OnceCell<JVMClasses> = OnceCell::new();

impl JVMClasses<'_> {
    /// Creates a new JVMClasses struct.
    pub fn init(env: &mut Env) {
        JVM_CLASSES.get_or_init(|| {
            // A hack to make the `Env` static. It is not safe but we don't really use the
            // `Env` except for creating the global references of the classes.
            let env = unsafe { std::mem::transmute::<&mut Env, &'static mut Env>(env) };

            let java_lang_object = env
                .find_class(crate::bindings::jni_str!("java/lang/Object"))
                .unwrap();
            let object_get_class_method = env
                .get_method_id(
                    &java_lang_object,
                    crate::bindings::jni_str!("getClass"),
                    crate::bindings::jni_sig!("()Ljava/lang/Class;"),
                )
                .unwrap();

            let java_lang_class = env
                .find_class(crate::bindings::jni_str!("java/lang/Class"))
                .unwrap();
            let class_get_name_method = env
                .get_method_id(
                    &java_lang_class,
                    crate::bindings::jni_str!("getName"),
                    crate::bindings::jni_sig!("()Ljava/lang/String;"),
                )
                .unwrap();

            let java_lang_throwable = env
                .find_class(crate::bindings::jni_str!("java/lang/Throwable"))
                .unwrap();
            let throwable_get_message_method = env
                .get_method_id(
                    &java_lang_throwable,
                    crate::bindings::jni_str!("getMessage"),
                    crate::bindings::jni_sig!("()Ljava/lang/String;"),
                )
                .unwrap();

            let throwable_get_cause_method = env
                .get_method_id(
                    &java_lang_throwable,
                    crate::bindings::jni_str!("getCause"),
                    crate::bindings::jni_sig!("()Ljava/lang/Throwable;"),
                )
                .unwrap();

            // SAFETY: According to the documentation for `JMethodID`, it is our
            // responsibility to maintain a reference to the `JClass` instances where the
            // methods were accessed from to prevent the methods from being garbage-collected
            JVMClasses {
                java_lang_object,
                java_lang_class,
                java_lang_throwable,
                object_get_class_method,
                class_get_name_method,
                throwable_get_message_method,
                throwable_get_cause_method,
                comet_metric_node: CometMetricNode::new(env).unwrap(),
                comet_exec: CometExec::new(env).unwrap(),
                arrow_array_stream: ArrowArrayStream::new(env).unwrap(),
                comet_shuffle_block_iterator: CometShuffleBlockIterator::new(env).unwrap(),
                comet_task_memory_manager: CometTaskMemoryManager::new(env).unwrap(),
                comet_udf_bridge: {
                    let bridge = CometUdfBridge::new(env).ok();
                    if env.exception_check() {
                        env.exception_clear();
                    }
                    bridge
                },
                comet_s3_credential_dispatcher: CometS3CredentialDispatcher::new(env).unwrap(),
                comet_schema_utils: CometSchemaUtils::new(env).unwrap(),
            }
        });
    }

    pub fn get() -> &'static JVMClasses<'static> {
        debug_assert!(
            JVM_CLASSES.get().is_some(),
            "JVMClasses::get: not initialized"
        );
        unsafe { JVM_CLASSES.get_unchecked() }
    }

    /// Runs a closure with an attached JNI environment for the current thread.
    ///
    /// The closure executes inside a JNI local frame. All JNI local references
    /// created inside the closure are freed when the frame is popped on return.
    /// Callers must return only Rust values (e.g. `Vec`, `ArrayRef`, scalars);
    /// returning a raw JNI local reference will produce a dangling reference
    /// after the frame is popped. Panic safety is guaranteed by
    /// `crate::bindings::Env::with_local_frame`, which pops the frame even on unwinding.
    pub fn with_env<T, E, F>(f: F) -> Result<T, E>
    where
        F: FnOnce(&mut Env) -> Result<T, E>,
        E: From<CometError>,
    {
        // A process that never started a JVM has no VM to attach to, so a path that reaches this
        // fails instead of being undefined behavior.
        let java_vm = JAVA_VM.get().ok_or_else(|| {
            E::from(CometError::Internal(
                "JVMClasses::with_env: there is no JVM in this process".to_string(),
            ))
        })?;
        #[cfg(not(feature = "jni-api"))]
        return f(&mut java_vm.frame());
        #[cfg(feature = "jni-api")]
        unsafe {
            let mut scope = crate::bindings::ScopeToken::default();
            let mut guard = java_vm
                .attach_current_thread_guard(Default::default, &mut scope)
                .map_err(CometError::from)
                .map_err(E::from)?;
            guard
                .borrow_env_mut()
                .with_local_frame(crate::bindings::DEFAULT_LOCAL_FRAME_CAPACITY, |env| {
                    f(env).map_err(LocalFrameError::Closure)
                })
                .map_err(|err| match err {
                    LocalFrameError::Closure(err) => err,
                    LocalFrameError::Jni(err) => E::from(CometError::from(err)),
                })
        }
    }
}

pub fn check_exception(env: &mut Env) -> CometResult<Option<CometError>> {
    let result = if env.exception_check() {
        let exception = env
            .exception_occurred()
            .expect("exception_check returned true without an exception");
        env.exception_clear();
        let exception_err = convert_exception(env, &exception)?;
        Some(exception_err)
    } else {
        None
    };

    Ok(result)
}

/// get the class name of the exception by:
///  1. get the `Class` object of the input `throwable` via `Object#getClass` method
///  2. get the exception class name via calling `Class#getName` on the above object
fn get_throwable_class_name(
    env: &mut Env,
    jvm_classes: &JVMClasses,
    throwable: &JThrowable,
) -> CometResult<String> {
    unsafe {
        let class_obj = env
            .call_method_unchecked(
                throwable,
                jvm_classes.object_get_class_method,
                ReturnType::Object,
                &[],
            )?
            .l()?;
        let class_obj = JClass::from_raw(env, class_obj.into_raw());
        let class_name = env
            .call_method_unchecked(
                &class_obj,
                jvm_classes.class_get_name_method,
                ReturnType::Object,
                &[],
            )?
            .l()?;
        let class_name = JString::from_raw(env, class_name.into_raw());
        let class_name_str = class_name.try_to_string(env)?;

        Ok(class_name_str)
    }
}

/// Get the exception message via calling `Throwable#getMessage` on the throwable object
fn get_throwable_message(
    env: &mut Env,
    jvm_classes: &JVMClasses,
    throwable: &JThrowable,
    depth: usize,
) -> CometResult<String> {
    // Throwable causes may form a cycle. Bound diagnostic rendering on worker
    // threads and keep the original throwable for the error handoff.
    if depth == 16 {
        return Ok("[cause chain truncated]".to_owned());
    }
    unsafe {
        let message: JString = env
            .call_method_unchecked(
                throwable,
                jvm_classes.throwable_get_message_method,
                ReturnType::Object,
                &[],
            )?
            .l()
            .map(|obj| JString::from_raw(env, obj.into_raw()))?;
        let message_str = if !message.is_null() {
            message.try_to_string(env)?
        } else {
            String::from("null")
        };

        let cause: JThrowable = env
            .call_method_unchecked(
                throwable,
                jvm_classes.throwable_get_cause_method,
                ReturnType::Object,
                &[],
            )?
            .l()
            .map(|obj| JThrowable::from_raw(env, obj.into_raw()))?;

        if !cause.is_null() {
            let cause_class_name = get_throwable_class_name(env, jvm_classes, &cause)?;
            let cause_message = get_throwable_message(env, jvm_classes, &cause, depth + 1)?;
            Ok(format!(
                "{message_str}\nCaused by: {cause_class_name}: {cause_message}"
            ))
        } else {
            Ok(message_str)
        }
    }
}

/// Given a `JThrowable` which is thrown from calling a Java method on the native side,
/// this converts it into a `CometError::JavaException` with the exception class name
/// and exception message. This error can then be populated to the JVM side to let
/// users know the cause of the native side error.
pub fn convert_exception(env: &mut Env, throwable: &JThrowable) -> CometResult<CometError> {
    let cache = JVMClasses::get();
    let exception_class_name_str = get_throwable_class_name(env, cache, throwable)?;
    let message_str = get_throwable_message(env, cache, throwable, 0)?;

    Ok(CometError::JavaException {
        class: exception_class_name_str,
        msg: message_str,
        throwable: env.new_global_ref(throwable)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A process with no JVM gets an error, not undefined behavior.
    #[test]
    fn with_env_fails_without_a_jvm() {
        assert!(JAVA_VM.get().is_none());
        let result: Result<(), CometError> = JVMClasses::with_env(|_| Ok(()));
        let error = result.unwrap_err();
        assert!(error.to_string().contains("no JVM"), "{error}");
    }
}
