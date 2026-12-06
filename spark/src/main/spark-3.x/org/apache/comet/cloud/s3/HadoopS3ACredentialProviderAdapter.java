/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.comet.cloud.s3;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.apache.hadoop.fs.s3a.S3AUtils;

import com.amazonaws.auth.AWSCredentialsProvider;

/**
 * Delegates credential resolution to Hadoop S3A's own provider construction, so it accepts
 * everything the {@code fs.s3a.aws.credentials.provider} chain accepts. This is the spark-3.x (AWS
 * SDK v1) body; it calls {@link S3AUtils#createAWSCredentialProviderSet} and returns v1
 * credentials.
 *
 * <p>Like {@code S3AFileSystem.initialize} (HADOOP-17372), it pins the Configuration's class loader
 * to hadoop-aws's own loader before building the chain, so a provider named in {@code
 * fs.s3a.aws.credentials.provider} must be visible to that loader (the same requirement as plain
 * Spark). It does not use the task's context loader; doing so would reintroduce the bug
 * HADOOP-17372 fixed for {@code userClassPathFirst} jars that bundle their own AWS SDK.
 *
 * <p>Enable it (leaving {@code fs.s3a.aws.credentials.provider} untouched) with:
 *
 * <pre>
 * spark.hadoop.fs.s3a.comet.credential.provider.class=org.apache.comet.cloud.s3.HadoopS3ACredentialProviderAdapter
 * </pre>
 */
public class HadoopS3ACredentialProviderAdapter implements CometS3CredentialProvider {

  private Map<String, String> properties;
  // One delegate per bucket: on the Iceberg path the dispatch key is the catalog, so a single
  // instance can serve multiple buckets; the Parquet path is per-bucket and uses a single entry.
  private final ConcurrentHashMap<String, AWSCredentialsProvider> delegates =
      new ConcurrentHashMap<>();

  @Override
  public void initialize(Map<String, String> catalogProperties) {
    this.properties = catalogProperties;
  }

  @Override
  public CometS3Credentials getCredentialsForPath(CometS3CredentialContext context)
      throws Exception {
    AWSCredentialsProvider provider = ensureDelegate(context.getBucket());
    return SdkCredentialExtraction.toCometCredentials(
        context.getBucket(), provider.getCredentials());
  }

  private AWSCredentialsProvider ensureDelegate(String bucket) throws Exception {
    AWSCredentialsProvider existing = delegates.get(bucket);
    if (existing != null) {
      return existing;
    }
    synchronized (this) {
      AWSCredentialsProvider delegate = delegates.get(bucket);
      if (delegate == null) {
        delegate = buildDelegate(bucket);
        delegates.put(bucket, delegate);
      }
      return delegate;
    }
  }

  /** Verifies that an alias filesystem inherits the S3A implementation linked by this adapter. */
  public static boolean sharesProviderFactory(Class<?> fileSystemClass) {
    return org.apache.hadoop.fs.s3a.S3AFileSystem.class.isAssignableFrom(fileSystemClass);
  }

  /** Checks the provider factory linked by this adapter, without creating any providers. */
  public static boolean supportsProviderMapping() throws NoSuchMethodException {
    Class<?> providerList =
        S3AUtils.class
            .getMethod("createAWSCredentialProviderSet", URI.class, Configuration.class)
            .getReturnType();
    if (!AWSCredentialsProvider.class.isAssignableFrom(providerList)) {
      throw new NoSuchMethodException("Incompatible S3A credential provider factory");
    }
    return false;
  }

  /** Prepares the same bucket configuration for planning and provider construction. */
  public static Configuration providerConfiguration(Configuration source, String bucket) {
    Configuration conf = S3AUtils.propagateBucketOptions(source, bucket);
    // Mirror S3AFileSystem.initialize (HADOOP-17372): load named providers through hadoop-aws's
    // own loader, not the task's context loader, so a userClassPathFirst jar's bundled SDK copy
    // can't shadow the interface and make the factory reject the provider.
    conf.setClassLoader(S3AFileSystem.class.getClassLoader());
    AdapterSupport.patchSecurityCredentialProviders(conf);
    AdapterSupport.checkNoDelegationTokenBinding(conf);
    return conf;
  }

  private AWSCredentialsProvider buildDelegate(String bucket) throws Exception {
    Configuration conf = providerConfiguration(AdapterSupport.toConfiguration(properties), bucket);
    URI uri = new URI("s3a://" + bucket + "/");
    try {
      return S3AUtils.createAWSCredentialProviderSet(uri, conf);
    } catch (LinkageError e) {
      // This body targets AWS SDK v1 (Hadoop 3.3.x). If the cluster runs Hadoop 3.4+ (SDK v2) the
      // factory descriptor differs and this surfaces as an opaque NoSuchMethodError; name it.
      throw new IllegalStateException(
          "Failed to build the S3A credential provider list. This Comet build targets AWS SDK v1"
              + " (Hadoop 3.3.x); if the cluster runs Hadoop 3.4+ (SDK v2), use a Comet build for"
              + " that Spark/Hadoop line.",
          e);
    }
  }

  @Override
  public void close() throws Exception {
    for (AWSCredentialsProvider delegate : delegates.values()) {
      if (delegate instanceof AutoCloseable) {
        ((AutoCloseable) delegate).close();
      }
    }
  }
}
