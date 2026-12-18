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

//! Java 25 transport. The planner and kernels share their Rust object wrappers with
//! the legacy build. On this path an object is an opaque, non-reusable integer key.
//! No foreign thread receives a VM pointer or a function table.
//!
//! AIDEV-NOTE: Keep opcodes and argument widths in sync with FfmCallbacks.invoke.
//! Every upcall uses its own error slot. A native worker may be attached by the
//! JDK for only one upcall, so Java thread-local state cannot hold the frame.

mod objects_impl;
use errors::{Error, Result};
use objects::*;
pub use objects_impl::{objects, signature};
use signature::*;
use std::{
    cell::{Cell, RefCell},
    marker::PhantomData,
    sync::OnceLock,
};

#[cfg(not(target_pointer_width = "64"))]
compile_error!("Comet's Java 25 ABI requires 64-bit addresses");

type Callback = unsafe extern "C" fn(i64, i64, i64, i64, i64, i64, i64, *mut i64) -> i64;
static DISPATCH: OnceLock<Callback> = OnceLock::new();

/// # Safety
/// The stub has the declared ABI and must remain live for the library lifetime.
/// Replacing it could redirect live handles to another class loader.
#[no_mangle]
pub unsafe extern "C" fn comet_register_callbacks_v1(callback: Option<Callback>) -> i32 {
    let Some(f) = callback else { return -1 };
    if std::ptr::fn_addr_eq(*DISPATCH.get_or_init(|| f), f) {
        0
    } else {
        -2
    }
}

#[repr(i64)]
enum Op {
    Attach = 0,
    Release = 1,
    Retain,
    String,
    Utf8,
    Length,
    Element,
    Array,
    Read,
    Write,
    Buffer,
    Address,
    Capacity,
    Class,
    ObjectClass,
    Member,
    Invoke,
    Exception,
    CheckLibhdfsClasspath,
}

fn dispatch(op: Op, args: &[i64]) -> std::result::Result<i64, i64> {
    let Some(callback) = DISPATCH.get() else {
        return Err(0);
    };
    let mut words = [0; 6];
    words[..args.len()].copy_from_slice(args);
    let [a, b, c, d, e, f] = words;
    let mut error = 0;
    // SAFETY: The registered stub is process-lived. Argument memory stays live
    // for the synchronous call. A borrowed buffer is released before its frame ends.
    let value = unsafe { callback(op as i64, a, b, c, d, e, f, &mut error) };
    if error == 0 {
        Ok(value)
    } else {
        Err(error)
    }
}

/// AIDEV-NOTE: An FFM upcall attaches the worker as a daemon before libhdfs
/// can attach it as a non-daemon and block JVM shutdown.
pub fn attach_thread_as_daemon() {
    if let Err(error) = dispatch(Op::Attach, &[]) {
        release(error);
    }
}

/// The first upcall also attaches the short-lived libhdfs initializer as a daemon.
pub fn check_libhdfs_classpath() -> std::io::Result<()> {
    dispatch(Op::CheckLibhdfsClasspath, &[])
        .map(|_| ())
        .map_err(|error| {
            release(error);
            std::io::Error::other(
                "libhdfs requires Hadoop and commons-lang3 on the JVM system classpath",
            )
        })
}

fn release(key: i64) {
    if key != 0 {
        // A destructor must not panic or replace a pending exception.
        if let Err(other) = dispatch(Op::Release, &[key]) {
            if other > 0 {
                let _ = dispatch(Op::Release, &[other]);
            }
        }
    }
}

pub mod errors {
    #[derive(Debug, thiserror::Error)]
    pub enum Error {
        #[error("Comet callback threw an exception")]
        JavaException,
        #[error("Comet callbacks have not been registered")]
        Unregistered,
        #[error("invalid {0} returned through the Java callback")]
        Invalid(&'static str),
        #[error("Expected {0}, got {1}")]
        WrongJValueType(&'static str, &'static str),
    }
    pub type Result<T> = std::result::Result<T, Error>;
    pub struct Exception {
        pub class: String,
        pub msg: String,
    }
    pub trait ToException {
        fn to_exception(&self) -> Exception;
    }
}

#[allow(non_camel_case_types)]
pub mod sys {
    pub type jboolean = bool;
    pub type jbyte = i8;
    pub type jchar = u16;
    pub type jint = i32;
    pub type jlong = i64;
    pub type jshort = i16;
    pub type jdouble = f64;
    pub type jfloat = f32;
    pub type jvalue = i64;
    // Opaque return word, never dereferenced, including by Java.
    #[repr(transparent)]
    #[derive(Default)]
    pub struct jobject(pub i64);
    pub type jstring = jobject;
    pub type jlongArray = jobject;
    pub const JNI_FALSE: bool = false;
}
pub mod strings {
    pub struct JNIString;
    impl JNIString {
        #[allow(clippy::new_ret_no_self)]
        pub fn new(s: &str) -> &str {
            s
        }
    }
}
#[macro_export]
macro_rules! java_literal {
    ($s:literal $(,)?) => {
        $s
    };
}
pub use crate::java_literal as jni_str;
pub use crate::java_literal as jni_sig;

pub struct JavaVM;
impl JavaVM {
    pub(crate) fn frame(&self) -> Env<'_> {
        Env::new(std::ptr::null_mut())
    }
}

/// The caller owns one aligned, zeroed, writable error word until the downcall returns.
#[repr(transparent)]
pub struct EnvUnowned(*mut i64);
impl EnvUnowned {
    pub(crate) fn frame(&self) -> Env<'_> {
        Env::new(self.0)
    }
}

pub struct Env<'a> {
    locals: RefCell<Vec<i64>>,
    pending: Cell<i64>,
    error: *mut i64,
    lifetime: PhantomData<&'a mut i64>,
}
impl Drop for Env<'_> {
    fn drop(&mut self) {
        for key in self.locals.get_mut().drain(..).rev() {
            release(key);
        }
    }
}

impl<'a> Env<'a> {
    fn new(error: *mut i64) -> Self {
        Self {
            locals: RefCell::new(Vec::new()),
            pending: Cell::new(0),
            error,
            lifetime: PhantomData,
        }
    }
    fn local(&self, id: i64) -> i64 {
        if id != 0 {
            self.locals.borrow_mut().push(id);
        }
        id
    }
    fn call(&self, op: Op, args: &[i64]) -> Result<i64> {
        dispatch(op, args).map_err(|id| {
            if id == 0 {
                return Error::Unregistered;
            }
            self.pending.set(self.local(id));
            Error::JavaException
        })
    }
    fn object(&self, op: Op, args: &[i64]) -> Result<JObject<'a>> {
        Ok(JObject::new(self.local(self.call(op, args)?)))
    }
    pub(crate) fn finish(&mut self, returned: i64) {
        let pending = self.pending.get();
        if pending != 0 && !self.error.is_null() {
            // SAFETY: Callers supply the per-downcall slot described on EnvUnowned.
            unsafe {
                *self.error = pending;
            }
        }
        // Transfer only the result the caller consumes. All other handles, including
        // any intermediate errors and borrowed buffers, are released by Drop.
        let transfer = if pending == 0 {
            returned
        } else if self.error.is_null() {
            // A worker frame has no caller that can receive a pending exception.
            0
        } else {
            pending
        };
        if transfer != 0 {
            self.locals.get_mut().retain(|h| *h != transfer);
        }
    }
    pub fn get_java_vm(&self) -> Result<JavaVM> {
        DISPATCH.get().map(|_| JavaVM).ok_or(Error::Unregistered)
    }
    pub fn exception_check(&self) -> bool {
        self.pending.get() != 0
    }
    pub fn exception_clear(&self) {
        self.pending.set(0)
    }
    pub fn exception_occurred(&self) -> Result<JThrowable<'a>> {
        Ok(JObject::new(self.pending.get()))
    }
    pub fn throw(&self, ex: &Global<JThrowable>) -> Result<()> {
        self.pending
            .set(self.local(self.call(Op::Retain, &[ex.id()])?));
        Err(Error::JavaException)
    }
    pub fn throw_new(&self, class: &str, message: &str) -> Result<()> {
        let id = self.call(
            Op::Exception,
            &[
                class.as_ptr() as i64,
                class.len() as i64,
                message.as_ptr() as i64,
                message.len() as i64,
            ],
        )?;
        self.pending.set(self.local(id));
        Err(Error::JavaException)
    }
    pub fn new_global_ref<T: Handle>(&self, value: T) -> Result<Global<T::Owned>> {
        let id = self.call(Op::Retain, &[value.id()])?;
        Ok(Global::new(id))
    }
    pub fn delete_local_ref<T: Handle>(&self, value: T) {
        let id = value.id();
        let mut locals = self.locals.borrow_mut();
        if let Some(i) = locals.iter().position(|h| *h == id) {
            release(locals.swap_remove(i));
        }
    }
    pub fn new_string(&self, s: impl AsRef<str>) -> Result<JString<'a>> {
        let s = s.as_ref();
        self.object(Op::String, &[s.as_ptr() as i64, s.len() as i64])
    }
    pub fn new_long_array(&self, n: usize) -> Result<JLongArray<'a>> {
        self.new_array(n)
    }
    pub fn new_byte_array(&self, n: usize) -> Result<JByteArray<'a>> {
        self.new_array(n)
    }
    fn new_array<T>(&self, n: usize) -> Result<Array<'a, T>> {
        Ok(Array::new(self.object(
            Op::Array,
            &[std::mem::size_of::<T>() as i64, n as i64],
        )?))
    }
    pub fn byte_array_from_slice(&self, b: &[u8]) -> Result<JByteArray<'a>> {
        let array = self.new_byte_array(b.len())?;
        self.call(
            Op::Write,
            &[array.id(), 0, b.len() as i64, b.as_ptr() as i64, 1],
        )?;
        Ok(array)
    }
    pub fn convert_byte_array(&self, bytes: impl AsRef<JByteArray<'a>>) -> Result<Vec<u8>> {
        let array = bytes.as_ref();
        let mut result = vec![0; array.len(self)?];
        self.call(
            Op::Read,
            &[
                array.id(),
                0,
                result.len() as i64,
                result.as_mut_ptr() as i64,
                1,
            ],
        )?;
        Ok(result)
    }
    /// # Safety
    /// The buffer has exclusive access to these bytes for the lifetime of this frame.
    pub unsafe fn new_direct_byte_buffer(
        &self,
        ptr: *mut u8,
        len: usize,
    ) -> Result<JByteBuffer<'a>> {
        self.object(Op::Buffer, &[ptr as i64, len as i64])
    }
    pub fn get_direct_buffer_capacity(&self, buf: &JByteBuffer) -> Result<usize> {
        self.call(Op::Capacity, &[buf.id()])?
            .try_into()
            .map_err(|_| Error::Invalid("buffer capacity"))
    }
    pub fn get_direct_buffer_address(&self, buf: &JByteBuffer) -> Result<*mut u8> {
        Ok(self.call(Op::Address, &[buf.id()])? as *mut u8)
    }
    pub fn find_class(&self, name: &str) -> Result<JClass<'a>> {
        self.object(Op::Class, &[name.as_ptr() as i64, name.len() as i64])
    }
    pub fn get_object_class(&self, obj: &JObject) -> Result<JClass<'a>> {
        self.object(Op::ObjectClass, &[obj.id()])
    }
    fn member(&self, owner: impl ClassName, name: &str, desc: &str, kind: i64) -> Result<i64> {
        let class = owner.resolve(self)?;
        self.call(
            Op::Member,
            &[
                class,
                name.as_ptr() as i64,
                name.len() as i64,
                desc.as_ptr() as i64,
                desc.len() as i64,
                kind,
            ],
        )
    }
    pub fn get_field_id(&self, owner: impl ClassName, name: &str, desc: &str) -> Result<JFieldID> {
        self.member(owner, name, desc, 2)
    }
    pub fn get_method_id(
        &self,
        owner: impl ClassName,
        name: &str,
        desc: &str,
    ) -> Result<JMethodID> {
        self.member(owner, name, desc, if name == "<init>" { 3 } else { 0 })
    }
    pub fn get_static_method_id(
        &self,
        owner: impl ClassName,
        name: &str,
        desc: &str,
    ) -> Result<JStaticMethodID> {
        self.member(owner, name, desc, 1)
    }
    fn invoke(
        &self,
        id: i64,
        receiver: i64,
        ret: ReturnType,
        args: &[i64],
    ) -> Result<JValueOwned<'a>> {
        let word = self.call(
            Op::Invoke,
            &[id, receiver, args.as_ptr() as i64, args.len() as i64],
        )?;
        Ok(match ret {
            ReturnType::Object | ReturnType::Array => {
                JValueOwned::Object(JObject::new(self.local(word)))
            }
            ReturnType::Primitive(p) => JValueOwned::Primitive(p, word),
        })
    }
    /// # Safety
    /// Signature and argument slots must match the registered member.
    pub unsafe fn call_method_unchecked(
        &self,
        obj: &JObject,
        id: i64,
        ret: ReturnType,
        args: &[i64],
    ) -> Result<JValueOwned<'a>> {
        self.invoke(id, obj.id(), ret, args)
    }
    /// # Safety
    /// Signature and argument slots must match the registered static member.
    pub unsafe fn call_static_method_unchecked(
        &self,
        _class: &JClass,
        id: i64,
        ret: ReturnType,
        args: &[i64],
    ) -> Result<JValueOwned<'a>> {
        // The Java method handle already binds its declaring class.
        self.invoke(id, 0, ret, args)
    }
    /// # Safety
    /// Field type and receiver must match the registered getter.
    pub unsafe fn get_field_unchecked(
        &self,
        obj: &JObject,
        id: i64,
        ret: ReturnType,
    ) -> Result<JValueOwned<'a>> {
        self.invoke(id, obj.id(), ret, &[])
    }
    /// # Safety
    /// Argument slots must match the registered constructor.
    pub unsafe fn new_object_unchecked(
        &self,
        _class: &JClass,
        id: i64,
        args: &[i64],
    ) -> Result<JObject<'a>> {
        self.invoke(id, 0, ReturnType::Object, args)?.l()
    }
    pub fn call_static_method(
        &self,
        owner: impl ClassName,
        name: &str,
        desc: &str,
        args: &[JValue],
    ) -> Result<JValueOwned<'a>> {
        let id = self.get_static_method_id(owner, name, desc)?;
        let args: Vec<_> = args.iter().map(JValue::as_jni).collect();
        self.invoke(id, 0, ReturnType::from_descriptor(desc)?, &args)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn success_transfers_only_the_result() {
        let mut error = 0;
        let mut frame = Env::new(&mut error);
        frame.local(11);
        let value = frame.local(12);
        frame.finish(value);
        assert_eq!(error, 0);
        assert_eq!(*frame.locals.borrow(), [11]);
    }

    #[test]
    fn exception_wins_over_a_returned_object() {
        let mut error = 0;
        let mut frame = Env::new(&mut error);
        let value = frame.local(21);
        frame.pending.set(frame.local(22));
        frame.finish(value);
        assert_eq!(error, 22);
        assert_eq!(*frame.locals.borrow(), [21]);
    }

    #[test]
    fn a_worker_without_a_caller_keeps_ownership_of_its_error() {
        let mut frame = JavaVM.frame();
        frame.pending.set(frame.local(31));
        frame.finish(0);
        assert_eq!(*frame.locals.borrow(), [31]);
    }
}
