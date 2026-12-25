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

use crate::bindings::{
    errors::Result as JniResult,
    objects::{JClass, JFieldID, JStaticMethodID},
    signature::{Primitive, ReturnType},
    strings::JNIString,
    Env,
};

/// JNI handles for the JVM `CometS3CredentialDispatcher` SPI plus the `CometS3Credentials` POJO
/// whose fields the native bridge reads back.
pub struct CometS3CredentialDispatcher<'a> {
    pub class: JClass<'a>,
    /// Retained so the cached POJO `JFieldID`s stay alive for the executor lifetime.
    #[allow(dead_code)]
    pub credentials_class: JClass<'a>,
    pub method_ensure_initialized: JStaticMethodID,
    pub method_ensure_initialized_ret: ReturnType,
    pub method_get_credentials_for_path: JStaticMethodID,
    pub method_get_credentials_for_path_ret: ReturnType,
    /// Returns a bucket's policy locations as a `String[]`, or null when the provider does not
    /// implement `CometS3LocationScopedCredentialProvider`.
    pub method_get_policy_locations: JStaticMethodID,
    pub method_get_policy_locations_ret: ReturnType,
    /// Gives back the provider reference `ensureInitialized` took.
    pub method_release: JStaticMethodID,
    pub method_release_ret: ReturnType,
    pub field_access_key_id: JFieldID,
    pub field_secret_access_key: JFieldID,
    pub field_session_token: JFieldID,
    pub field_expiration_epoch_millis: JFieldID,
}

impl<'a> CometS3CredentialDispatcher<'a> {
    pub const JVM_CLASS: &'static str = "org/apache/comet/cloud/s3/CometS3CredentialDispatcher";
    pub const CREDENTIALS_CLASS: &'static str = "org/apache/comet/cloud/s3/CometS3Credentials";

    pub fn new(env: &mut Env<'a>) -> JniResult<CometS3CredentialDispatcher<'a>> {
        let class = env.find_class(JNIString::new(Self::JVM_CLASS))?;
        let credentials_class = env.find_class(JNIString::new(Self::CREDENTIALS_CLASS))?;

        Ok(CometS3CredentialDispatcher {
            method_ensure_initialized: env.get_static_method_id(
                JNIString::new(Self::JVM_CLASS),
                crate::bindings::jni_str!("ensureInitialized"),
                crate::bindings::jni_sig!("(Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;)J"),
            )?,
            method_ensure_initialized_ret: ReturnType::Primitive(Primitive::Long),
            method_get_credentials_for_path: env.get_static_method_id(
                JNIString::new(Self::JVM_CLASS),
                crate::bindings::jni_str!("getCredentialsForPath"),
                crate::bindings::jni_sig!(
                    "(JLjava/lang/String;Ljava/lang/String;I)Lorg/apache/comet/cloud/s3/CometS3Credentials;"
                ),
            )?,
            method_get_credentials_for_path_ret: ReturnType::Object,
            method_get_policy_locations: env.get_static_method_id(
                JNIString::new(Self::JVM_CLASS),
                crate::bindings::jni_str!("getPolicyLocations"),
                crate::bindings::jni_sig!("(JLjava/lang/String;)[Ljava/lang/String;"),
            )?,
            method_get_policy_locations_ret: ReturnType::Array,
            method_release: env.get_static_method_id(
                JNIString::new(Self::JVM_CLASS),
                crate::bindings::jni_str!("release"),
                crate::bindings::jni_sig!("(J)V"),
            )?,
            method_release_ret: ReturnType::Primitive(Primitive::Void),
            field_access_key_id: env.get_field_id(
                &credentials_class,
                crate::bindings::jni_str!("accessKeyId"),
                crate::bindings::jni_sig!("Ljava/lang/String;"),
            )?,
            field_secret_access_key: env.get_field_id(
                &credentials_class,
                crate::bindings::jni_str!("secretAccessKey"),
                crate::bindings::jni_sig!("Ljava/lang/String;"),
            )?,
            field_session_token: env.get_field_id(
                &credentials_class,
                crate::bindings::jni_str!("sessionToken"),
                crate::bindings::jni_sig!("Ljava/lang/String;"),
            )?,
            field_expiration_epoch_millis: env.get_field_id(
                &credentials_class,
                crate::bindings::jni_str!("expirationEpochMillis"),
                crate::bindings::jni_sig!("J"),
            )?,
            class,
            credentials_class,
        })
    }
}
