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

use super::{
    errors::{Error, Result},
    Env, Op,
};

pub mod signature {
    use super::*;
    #[derive(Clone, Copy, Debug)]
    pub enum Primitive {
        Boolean,
        Byte,
        Short,
        Int,
        Long,
        Float,
        Double,
        Void,
    }
    #[derive(Debug, Clone, Copy)]
    pub enum ReturnType {
        Primitive(Primitive),
        Object,
        Array,
    }
    impl ReturnType {
        pub(in super::super) fn from_descriptor(desc: &str) -> Result<Self> {
            match desc.split_once(')').and_then(|(_, s)| s.as_bytes().first()) {
                Some(b'Z') => Ok(Self::Primitive(Primitive::Boolean)),
                _ => Err(Error::Invalid("descriptor")),
            }
        }
    }
}

pub mod objects {
    use super::{signature::Primitive, *};
    use crate::bindings::{release, sys::jobject};
    use std::{marker::PhantomData, ops::Deref};

    pub type JMethodID = i64;
    pub type JStaticMethodID = i64;
    pub type JFieldID = i64;
    pub type JString<'a> = JObject<'a>;
    pub type JClass<'a> = JObject<'a>;
    pub type JThrowable<'a> = JObject<'a>;
    pub type JByteBuffer<'a> = JObject<'a>;
    pub type JByteArray<'a> = Array<'a, i8>;
    pub type JIntArray<'a> = Array<'a, i32>;
    pub type JLongArray<'a> = Array<'a, i64>;

    pub trait Handle {
        type Owned: FromHandle;
        fn id(&self) -> i64;
    }
    pub trait FromHandle: Handle {
        fn from_id(id: i64) -> Self;
    }
    impl<T: Handle> Handle for &T {
        type Owned = T::Owned;
        fn id(&self) -> i64 {
            (*self).id()
        }
    }
    pub trait ClassName {
        fn resolve(&self, env: &Env) -> Result<i64>;
    }
    impl ClassName for &str {
        fn resolve(&self, env: &Env) -> Result<i64> {
            Ok(env.find_class(self)?.id())
        }
    }
    impl ClassName for &JClass<'_> {
        fn resolve(&self, _: &Env) -> Result<i64> {
            Ok(self.id())
        }
    }
    #[repr(transparent)]
    #[derive(Debug)]
    pub struct JObject<'a>(i64, PhantomData<&'a ()>);
    impl AsRef<Self> for JObject<'_> {
        fn as_ref(&self) -> &Self {
            self
        }
    }
    impl<'a, T> From<Array<'a, T>> for JObject<'a> {
        fn from(array: Array<'a, T>) -> Self {
            array.0
        }
    }
    impl Handle for JObject<'_> {
        type Owned = JObject<'static>;
        fn id(&self) -> i64 {
            self.0
        }
    }
    impl FromHandle for JObject<'_> {
        fn from_id(id: i64) -> Self {
            Self::new(id)
        }
    }
    impl JObject<'_> {
        pub(crate) fn new(id: i64) -> Self {
            Self(id, PhantomData)
        }
        pub fn null() -> Self {
            Self::new(0)
        }
        pub fn is_null(&self) -> bool {
            self.0 == 0
        }
        pub fn as_raw(&self) -> jobject {
            jobject(self.0)
        }
        pub fn into_raw(self) -> jobject {
            self.as_raw()
        }
        /// # Safety
        /// The opaque key belongs to the current call or a live global.
        pub unsafe fn from_raw(_env: &Env, raw: jobject) -> Self {
            Self::new(raw.0)
        }
        pub fn try_to_string(&self, env: &Env) -> Result<String> {
            // Null configuration values are handled by caller defaults. Never raise an upcall exception for these.
            if self.is_null() {
                return Err(Error::Invalid("null string"));
            }
            let n = env.call(Op::Utf8, &[self.id(), 0, 0])?;
            let mut bytes =
                vec![0; usize::try_from(n).map_err(|_| Error::Invalid("UTF-8 length"))?];
            if n != 0 && env.call(Op::Utf8, &[self.id(), bytes.as_mut_ptr() as i64, n])? != n {
                return Err(Error::Invalid("UTF-8 count"));
            }
            String::from_utf8(bytes).map_err(|_| Error::Invalid("UTF-8"))
        }
    }
    #[derive(Debug)]
    pub struct Global<T: Handle>(T);
    impl<T: FromHandle> Global<T> {
        pub(crate) fn new(id: i64) -> Self {
            Self(T::from_id(id))
        }
        pub fn as_obj(&self) -> &T {
            &self.0
        }
    }
    impl<T: Handle> Deref for Global<T> {
        type Target = T;
        fn deref(&self) -> &T {
            &self.0
        }
    }
    impl<T: Handle> Drop for Global<T> {
        fn drop(&mut self) {
            release(self.0.id())
        }
    }

    #[repr(transparent)]
    #[derive(Debug)]
    pub struct JObjectArray<'a, T = JObject<'a>>(JObject<'a>, PhantomData<T>);
    impl<'a, T: FromHandle> JObjectArray<'a, T> {
        /// # Safety
        /// The opaque key names a live Java object array.
        pub unsafe fn from_raw(_env: &Env, raw: jobject) -> Self {
            Self(JObject::new(raw.0), PhantomData)
        }
        pub fn len(&self, env: &Env) -> Result<usize> {
            Ok(env.call(Op::Length, &[self.0.id()])? as usize)
        }
        pub fn get_element(&self, env: &Env, index: usize) -> Result<T> {
            Ok(T::from_id(env.local(
                env.call(Op::Element, &[self.0.id(), index as i64])?,
            )))
        }
    }
    #[repr(transparent)]
    #[derive(Debug)]
    pub struct Array<'a, T>(JObject<'a>, PhantomData<T>);
    impl<T: 'static> Handle for Array<'_, T> {
        type Owned = Array<'static, T>;
        fn id(&self) -> i64 {
            self.0.id()
        }
    }
    impl<T: 'static> FromHandle for Array<'_, T> {
        fn from_id(id: i64) -> Self {
            Self::new(JObject::new(id))
        }
    }
    impl<'a, T> Deref for Array<'a, T> {
        type Target = JObject<'a>;
        fn deref(&self) -> &JObject<'a> {
            &self.0
        }
    }
    impl<T> AsRef<Self> for Array<'_, T> {
        fn as_ref(&self) -> &Self {
            self
        }
    }
    pub enum ReleaseMode {
        NoCopyBack,
    }
    impl<'a, T> Array<'a, T> {
        pub(crate) fn new(value: JObject<'a>) -> Self {
            Self(value, PhantomData)
        }
        /// # Safety
        /// The opaque key names a live Java array with matching element type.
        pub unsafe fn from_raw(_env: &Env, raw: jobject) -> Self {
            Self::new(JObject::new(raw.0))
        }
        pub fn into_raw(self) -> jobject {
            self.0.into_raw()
        }
        pub fn len(&self, env: &Env) -> Result<usize> {
            Ok(env.call(Op::Length, &[self.0.id()])? as usize)
        }
    }
    macro_rules! array_impl {
        ($t:ty) => {
            impl Array<'_, $t> {
                pub fn get_region(&self, env: &Env, index: usize, out: &mut [$t]) -> Result<()> {
                    env.call(
                        Op::Read,
                        &[
                            self.id(),
                            index as i64,
                            out.len() as i64,
                            out.as_mut_ptr() as i64,
                            std::mem::size_of::<$t>() as i64,
                        ],
                    )?;
                    Ok(())
                }
                pub fn set_region(&self, env: &Env, index: usize, src: &[$t]) -> Result<()> {
                    env.call(
                        Op::Write,
                        &[
                            self.id(),
                            index as i64,
                            src.len() as i64,
                            src.as_ptr() as i64,
                            std::mem::size_of::<$t>() as i64,
                        ],
                    )?;
                    Ok(())
                }
                /// # Safety
                /// The element type must agree with the originating Java array.
                pub unsafe fn get_elements(
                    &self,
                    env: &Env,
                    _mode: ReleaseMode,
                ) -> Result<Vec<$t>> {
                    let mut v = vec![0; self.len(env)?];
                    self.get_region(env, 0, &mut v)?;
                    Ok(v)
                }
            }
        };
    }
    array_impl!(i8);
    array_impl!(i32);
    array_impl!(i64);

    pub enum JValue<'a> {
        Object(&'a JObject<'a>),
        Int(i32),
        Long(i64),
        Bool(bool),
    }
    impl JValue<'_> {
        pub fn as_jni(&self) -> i64 {
            match self {
                Self::Object(obj) => obj.id(),
                Self::Int(i) => *i as i64,
                Self::Long(l) => *l,
                Self::Bool(b) => *b as i64,
            }
        }
    }
    impl<'a> From<&'a JObject<'a>> for JValue<'a> {
        fn from(o: &'a JObject<'a>) -> Self {
            Self::Object(o)
        }
    }
    impl<'a, T> From<&'a Array<'a, T>> for JValue<'a> {
        fn from(o: &'a Array<'a, T>) -> Self {
            Self::Object(o)
        }
    }
    impl From<i32> for JValue<'_> {
        fn from(i: i32) -> Self {
            Self::Int(i)
        }
    }
    impl From<i64> for JValue<'_> {
        fn from(i: i64) -> Self {
            Self::Long(i)
        }
    }
    impl From<bool> for JValue<'_> {
        fn from(i: bool) -> Self {
            Self::Bool(i)
        }
    }

    pub enum JValueOwned<'a> {
        Object(JObject<'a>),
        Primitive(Primitive, i64),
    }
    impl<'a> JValueOwned<'a> {
        pub fn type_name(&self) -> &'static str {
            match self {
                Self::Object(_) => "object",
                Self::Primitive(..) => "primitive",
            }
        }
        pub fn l(self) -> Result<JObject<'a>> {
            self.try_into()
        }
        pub fn j(self) -> Result<i64> {
            self.try_into()
        }
        pub fn i(self) -> Result<i32> {
            self.try_into()
        }
        pub fn z(self) -> Result<bool> {
            self.try_into()
        }
    }
    impl<'a> TryFrom<JValueOwned<'a>> for JObject<'a> {
        type Error = Error;
        fn try_from(v: JValueOwned<'a>) -> Result<Self> {
            if let JValueOwned::Object(o) = v {
                Ok(o)
            } else {
                Err(Error::Invalid("object"))
            }
        }
    }
    macro_rules! primitive {
        ($t:ty,$p:ident,$from:expr) => {
            impl TryFrom<JValueOwned<'_>> for $t {
                type Error = Error;
                fn try_from(v: JValueOwned<'_>) -> Result<Self> {
                    if let JValueOwned::Primitive(Primitive::$p, word) = v {
                        Ok(($from)(word))
                    } else {
                        Err(Error::Invalid(stringify!($p)))
                    }
                }
            }
        };
    }
    primitive!(bool, Boolean, |i| i != 0);
    primitive!(i8, Byte, |i| i as i8);
    primitive!(i16, Short, |i| i as i16);
    primitive!(i32, Int, |i| i as i32);
    primitive!(i64, Long, |i| i);
    primitive!(f32, Float, |i| f32::from_bits(i as u32));
    primitive!(f64, Double, |i| f64::from_bits(i as u64));
    primitive!((), Void, |_| ());
}
