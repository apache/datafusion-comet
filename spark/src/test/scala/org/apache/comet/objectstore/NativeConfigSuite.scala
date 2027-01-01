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

package org.apache.comet.objectstore

import java.net.URI

import org.scalatest.concurrent.TimeLimits.failAfter
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

import org.apache.comet.CometConf.{COMET_LIBHDFS_SCHEMES_KEY, COMET_S3_COMPLIANT_SCHEMES_KEY}
import org.apache.comet.objectstore.AbfsAuthResolver.{Keys, Markers, Providers}

class NativeConfigSuite extends AnyFunSuite with Matchers {

  /**
   * A Hadoop `Configuration` variable reference to `key`, as `Configuration#get` expands it.
   * Built by concatenation: written as a literal, it reads to scalac as a string missing its `s`
   * interpolator, and adding the `s` (escaping the dollar) is then flagged by scalafix as
   * redundant.
   */
  private def varRef(key: String): String = "${" + key + "}"

  test("extractObjectStoreOptions - multiple cloud provider configurations") {
    val hadoopConf = new Configuration()
    // S3A configs
    hadoopConf.set("fs.s3a.access.key", "s3-access-key")
    hadoopConf.set("fs.s3a.secret.key", "s3-secret-key")
    hadoopConf.set("fs.s3a.endpoint.region", "us-east-1")
    hadoopConf.set("fs.s3a.bucket.special-bucket.access.key", "special-access-key")
    hadoopConf.set("fs.s3a.bucket.special-bucket.endpoint.region", "eu-central-1")

    // GCS configs
    hadoopConf.set("fs.gs.project.id", "gcp-project")

    // Azure configs
    hadoopConf.set("fs.azure.account.key.testaccount.blob.core.windows.net", "azure-key")

    // Should extract s3 options
    Seq("s3a://test-bucket/test-object", "s3://test-bucket/test-object").foreach { path =>
      val options = NativeConfig.extractObjectStoreOptions(hadoopConf, new URI(path))
      assert(options("fs.s3a.access.key") == "s3-access-key")
      assert(options("fs.s3a.secret.key") == "s3-secret-key")
      assert(options("fs.s3a.endpoint.region") == "us-east-1")
      assert(options("fs.s3a.bucket.special-bucket.access.key") == "special-access-key")
      assert(options("fs.s3a.bucket.special-bucket.endpoint.region") == "eu-central-1")
      assert(!options.contains("fs.gs.project.id"))
    }
    val gsOptions =
      NativeConfig.extractObjectStoreOptions(hadoopConf, new URI("gs://test-bucket/test-object"))
    assert(gsOptions("fs.gs.project.id") == "gcp-project")
    assert(!gsOptions.contains("fs.s3a.access.key"))

    val azureOptions = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("wasb://test-bucket/test-object"))
    assert(azureOptions("fs.azure.account.key.testaccount.blob.core.windows.net") == "azure-key")
    assert(!azureOptions.contains("fs.s3a.access.key"))

    // Unsupported scheme should return empty options
    val unsupportedOptions = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("unsupported://test-bucket/test-object"))
    assert(unsupportedOptions.isEmpty, "Unsupported scheme should return empty options")
  }

  test("extractObjectStoreOptions - ABFS forwards the auth Hadoop resolves for the account") {
    // ABFS auth lives under fs.azure.*; Hadoop (AbfsConfiguration) picks the mechanism and the
    // values for the URI's account, and only those travel, under the global key names, with the
    // comet.azure.* markers. Account-scoped keys and other accounts' keys stay on the driver.
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.auth.type.myacct.dfs.core.windows.net", "OAuth")
    hadoopConf.set(
      "fs.azure.account.oauth.provider.type.myacct.dfs.core.windows.net",
      "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
    hadoopConf.set(
      "fs.azure.account.oauth2.client.endpoint.myacct.dfs.core.windows.net",
      "https://login.microsoftonline.com/tenant-abc/oauth2/token")
    hadoopConf.set("fs.azure.account.oauth2.client.id.myacct.dfs.core.windows.net", "client-123")
    hadoopConf.set(
      "fs.azure.account.oauth2.client.secret.myacct.dfs.core.windows.net",
      "client-secret-value")
    hadoopConf.set(
      "fs.azure.account.oauth2.client.secret.other.dfs.core.windows.net",
      "other-secret-value")

    Seq(
      "abfs://data@myacct.dfs.core.windows.net/path/file.parquet",
      "abfss://data@myacct.dfs.core.windows.net/path/file.parquet").foreach { path =>
      val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, new URI(path))
      withClue(s"$path: $opts") {
        assert(opts("comet.azure.resolution") == "resolved")
        assert(opts("comet.azure.auth.type") == "OAuth")
        assert(
          opts("comet.azure.oauth.provider.class") ==
            "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
        assert(
          opts("fs.azure.account.oauth2.client.endpoint") ==
            "https://login.microsoftonline.com/tenant-abc/oauth2/token")
        assert(opts("fs.azure.account.oauth2.client.id") == "client-123")
        assert(opts("fs.azure.account.oauth2.client.secret") == "client-secret-value")
        assert(!opts.keys.exists(_.endsWith(".myacct.dfs.core.windows.net")))
        assert(!opts.values.exists(_ == "other-secret-value"))
      }
    }
  }

  test(
    "extractObjectStoreOptions - forwards the substituted value of a " +
      s"${varRef("...")} reference") {
    // Hadoop's own consumers read values through Configuration#get, which expands a ${...}
    // reference against another conf entry. Forwarding the raw, unexpanded literal here would
    // give native a different credential than every Hadoop-side consumer sees.
    val hadoopConf = new Configuration()
    hadoopConf.set("my.custom.access.key", "expanded-access-key")
    hadoopConf.set("fs.s3a.access.key", varRef("my.custom.access.key"))

    val options =
      NativeConfig.extractObjectStoreOptions(hadoopConf, new URI("s3a://test-bucket/test-object"))
    assert(options("fs.s3a.access.key") == "expanded-access-key")
  }

  test(
    s"extractObjectStoreOptions - a cyclic ${varRef("...")} reference falls back to the raw " +
      "value instead of throwing") {
    // Configuration#get raises IllegalStateException once ${...} expansion recurses past
    // Hadoop's MAX_SUBST bound; a two-key mutual cycle triggers this on every call. Extraction
    // must still return a full options map rather than aborting for the whole object store.
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.s3a.access.key", varRef("fs.s3a.secret.key"))
    hadoopConf.set("fs.s3a.secret.key", varRef("fs.s3a.access.key"))

    val options =
      NativeConfig.extractObjectStoreOptions(hadoopConf, new URI("s3a://test-bucket/test-object"))
    assert(options("fs.s3a.access.key") == varRef("fs.s3a.secret.key"))
    assert(options("fs.s3a.secret.key") == varRef("fs.s3a.access.key"))
  }

  test("extractScanObjectStoreOptions - alias bucket settings survive a port or user info") {
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    val endpoint = "https://vendor.example.internal"
    hadoopConf.set("fs.blob.bucket-a.endpoint", endpoint)
    hadoopConf.set("fs.blob.bucket-a.awsAccessKeyId", "AKIA-a")
    hadoopConf.set("fs.blob.bucket-a.awsSecretAccessKey", "secret-a")

    Seq(
      "blob://bucket-a:9000/t/x.parquet",
      "blob://user@bucket-a/t/x.parquet",
      "blob://user:pw@bucket-a:9000/t/x.parquet").foreach { path =>
      val opts =
        NativeConfig.extractScanObjectStoreOptions(hadoopConf, Seq(new URI(path))).toOption.get
      withClue(s"$path: $opts") {
        assert(opts.get("fs.s3a.bucket.bucket-a.endpoint").contains(endpoint))
        assert(opts.get("fs.s3a.bucket.bucket-a.access.key").contains("AKIA-a"))
        assert(opts.get("fs.s3a.bucket.bucket-a.secret.key").contains("secret-a"))
        assert(!opts.keys.exists(key => key.contains(":9000") || key.contains("@")))
      }
    }
  }

  test(
    "extractObjectStoreOptions - alias forwards vendor fs.<scheme>.<authority>.* keys as s3a") {
    // Alias connectors use per-authority keys (just an endpoint, no region). object_store's
    // AmazonS3Builder reads fs.s3a.bucket.<b>.<suffix>, so Comet must translate fs.<scheme>.<b>.*
    // or the read fails ("Failed to resolve region: Bucket not found"). The scheme is not
    // hardcoded, and the configured list is case-insensitive.
    for ((schemeList, scheme) <- Seq("blob" -> "blob", "MinIO, r2" -> "minio")) {
      val hadoopConf = new Configuration()
      hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, schemeList)
      hadoopConf.set(s"fs.$scheme.mybucket.endpoint", "https://s3-compat.example.internal")
      hadoopConf.set(s"fs.$scheme.mybucket.awsAccessKeyId", "AKIA-alias")
      hadoopConf.set(s"fs.$scheme.mybucket.awsSecretAccessKey", "secret-alias")
      // A different authority to make sure translation is per-authority.
      hadoopConf.set(s"fs.$scheme.other.endpoint", "https://other.example.internal")

      val opts = NativeConfig.extractObjectStoreOptions(
        hadoopConf,
        new URI(s"$scheme://mybucket/dataset/part-0.parquet"))

      withClue(s"scheme=$scheme list=$schemeList: ") {
        assert(opts("fs.s3a.bucket.mybucket.endpoint") == "https://s3-compat.example.internal")
        assert(opts("fs.s3a.bucket.mybucket.access.key") == "AKIA-alias")
        assert(opts("fs.s3a.bucket.mybucket.secret.key") == "secret-alias")
        // Path-style is required by most S3-compatible services (signing targets the path form).
        assert(opts("fs.s3a.bucket.mybucket.path.style.access") == "true")
        // Per-authority translation must also apply to the second bucket in the same config.
        assert(opts("fs.s3a.bucket.other.endpoint") == "https://other.example.internal")
        // No region set by the vendor; Comet must not synthesize one (object_store defaults it).
        assert(!opts.contains("fs.s3a.bucket.mybucket.endpoint.region"))
      }
    }
  }

  test(
    "extractObjectStoreOptions - blob:// default authority lands at the resolved bucket scope") {
    // For `blob:///mybucket/...` the blob FS reports authority "default"; the real bucket is the
    // first path segment. `fs.blob.default.*` must land at `fs.s3a.bucket.mybucket.*`: overriding a
    // stale per-bucket key there, and never clobbering an unrelated global `fs.s3a.*`.
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.default.endpoint", "s3-compat.example.com")
    hadoopConf.set("fs.blob.default.awsAccessKeyId", "AKIA-blob")
    hadoopConf.set("fs.blob.default.awsSecretAccessKey", "secret-blob")
    // A stale per-bucket key for the SAME bucket the URL resolves to -- the default must win it.
    hadoopConf.set("fs.s3a.bucket.mybucket.endpoint", "https://stale.example.internal")
    // An unrelated global s3a endpoint -- must be preserved, proving the default never leaks there.
    hadoopConf.set("fs.s3a.endpoint", "other-s3.example.com")

    val opts = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob:///mybucket/dataset/part-0.parquet"))
    assert(opts("fs.s3a.bucket.mybucket.endpoint") == "s3-compat.example.com")
    assert(opts("fs.s3a.bucket.mybucket.access.key") == "AKIA-blob")
    assert(opts("fs.s3a.bucket.mybucket.secret.key") == "secret-blob")
    assert(opts("fs.s3a.bucket.mybucket.path.style.access") == "true")
    // The unrelated global endpoint is intact: the default landed at bucket scope, not global.
    assert(opts("fs.s3a.endpoint") == "other-s3.example.com")
  }

  test("extractObjectStoreOptions - blob translation does not fire for s3:// / s3a://") {
    // The fs.blob.* namespace is scoped to blob:// URIs; do not surface it on plain s3/s3a URIs.
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.mybucket.endpoint", "https://s3-compat.example.internal")
    val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, new URI("s3a://mybucket/x"))
    assert(!opts.contains("fs.s3a.bucket.mybucket.endpoint"))
  }

  test("extractObjectStoreOptions - explicit blob authority beats default authority") {
    // `fs.blob.default.*` (promoted to the URL bucket) and an explicit `fs.blob.mybucket.*` both
    // resolve to `fs.s3a.bucket.mybucket.*`. The explicit authority must win the conflict
    // deterministically, independent of Hadoop config iteration order. Regression guard for the
    // default-before-explicit ordering in translateVendorKeys.
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.default.endpoint", "https://default.example.internal")
    hadoopConf.set("fs.blob.default.awsAccessKeyId", "AKIA-default")
    hadoopConf.set("fs.blob.mybucket.endpoint", "https://explicit.example.internal")

    val opts = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob://mybucket/data/part-0.parquet"))
    // Explicit authority wins the conflicting endpoint...
    assert(opts("fs.s3a.bucket.mybucket.endpoint") == "https://explicit.example.internal")
    // ...and the default authority's non-conflicting key still lands at the same bucket scope.
    assert(opts("fs.s3a.bucket.mybucket.access.key") == "AKIA-default")
  }

  test("extractObjectStoreOptions - blob:// preserves dotted bucket authorities") {
    // Bucket names may contain dots (`my.bucket`); the authority group must keep the full name.
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.my.bucket.endpoint", "https://s3-compat.example.internal")
    hadoopConf.set("fs.blob.my.bucket.awsAccessKeyId", "AKIA-dotted")
    hadoopConf.set("fs.blob.my.bucket.awsSecretAccessKey", "secret-dotted")

    val opts = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob://my.bucket/dataset/part-0.parquet"))

    assert(opts("fs.s3a.bucket.my.bucket.endpoint") == "https://s3-compat.example.internal")
    assert(opts("fs.s3a.bucket.my.bucket.access.key") == "AKIA-dotted")
    assert(opts("fs.s3a.bucket.my.bucket.secret.key") == "secret-dotted")
    assert(opts("fs.s3a.bucket.my.bucket.path.style.access") == "true")
  }

  test("extractObjectStoreOptions - S3-compliant schemes are opt-in (empty by default)") {
    // With no `fs.comet.s3Compliant.schemes`, blob is not claimed, so nothing is extracted.
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.s3a.access.key", "s3-access-key")
    hadoopConf.set("fs.blob.mybucket.endpoint", "https://s3-compat.example.internal")

    val opts = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob://mybucket/dataset/part-0.parquet"))
    assert(opts.isEmpty, "blob must not be treated as S3-compliant unless opted in")
  }

  test("extractObjectStoreOptions - configured blob scheme reuses fs.s3a.* and copies the key") {
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.s3a.access.key", "s3-access-key")
    hadoopConf.set("fs.s3a.secret.key", "s3-secret-key")

    val opts = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob://test-bucket/test-object"))
    assert(opts("fs.s3a.access.key") == "s3-access-key")
    assert(opts("fs.s3a.secret.key") == "s3-secret-key")
    // The configured scheme list is forwarded to the native side.
    assert(opts(COMET_S3_COMPLIANT_SCHEMES_KEY) == "blob")
  }

  test("extractObjectStoreOptions - endpoint path-style synth: only per-bucket suppresses it") {
    // The synthesized path-style is a soft default: an explicit PER-BUCKET setting wins (the
    // escape hatch), but a GLOBAL one must not suppress it -- the global may be ambient or for
    // other s3a workloads, and per-bucket wins natively anyway.
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.pinned.endpoint", "https://pinned.example.internal")
    hadoopConf.set("fs.s3a.bucket.pinned.path.style.access", "false")
    hadoopConf.set("fs.blob.synth.endpoint", "https://synth.example.internal")
    hadoopConf.set("fs.s3a.path.style.access", "false")

    val pinned = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob://pinned/dataset/part-0.parquet"))
    assert(pinned("fs.s3a.bucket.pinned.endpoint") == "https://pinned.example.internal")
    assert(pinned("fs.s3a.bucket.pinned.path.style.access") == "false")

    val synth = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob://synth/dataset/part-0.parquet"))
    assert(synth("fs.s3a.bucket.synth.path.style.access") == "true")
    assert(synth("fs.s3a.path.style.access") == "false")
  }

  test("extractObjectStoreOptions - vendor session token, region, path-style translate") {
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.mybucket.endpoint", "https://s3-compat.example.internal")
    hadoopConf.set("fs.blob.mybucket.awsSessionToken", "session-token-xyz")
    hadoopConf.set("fs.blob.mybucket.region", "us-west-2")
    // An explicit vendor path-style must win over the synthesized endpoint default.
    hadoopConf.set("fs.blob.mybucket.pathStyleAccess", "false")

    val opts = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("blob://mybucket/dataset/part-0.parquet"))
    assert(opts("fs.s3a.bucket.mybucket.session.token") == "session-token-xyz")
    assert(opts("fs.s3a.bucket.mybucket.endpoint.region") == "us-west-2")
    assert(opts("fs.s3a.bucket.mybucket.path.style.access") == "false")
  }

  test("extractObjectStoreOptions over a scan's files forwards every scheme's options") {
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_LIBHDFS_SCHEMES_KEY, "hdfs")
    hadoopConf.set("fs.s3a.access.key", "s3-access-key")
    hadoopConf.set("fs.gs.project.id", "gcp-project")
    hadoopConf.set("fs.azure.account.key.acct.blob.core.windows.net", "azure-key")
    val uris = Seq(
      "file:///tmp/t/p=1/a.parquet",
      "hdfs://nn1/t/p=2/b.parquet",
      "s3a://bucket-a/t/p=3/c.parquet",
      "gs://bucket-b/t/p=4/d.parquet",
      "s3a://bucket-c/t/p=5/e.parquet").map(new URI(_))

    val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, uris)
    assert(opts("fs.s3a.access.key") == "s3-access-key")
    assert(opts("fs.gs.project.id") == "gcp-project")
    assert(opts(COMET_LIBHDFS_SCHEMES_KEY) == "hdfs")
    // No file of the scan is on Azure.
    assert(!opts.contains("fs.azure.account.key.acct.blob.core.windows.net"))
    // The union of the options of each scheme on its own.
    val perScheme = uris.map(NativeConfig.extractObjectStoreOptions(hadoopConf, _))
    assert(opts == perScheme.reduce(_ ++ _))
    assert(NativeConfig.extractObjectStoreOptions(hadoopConf, Nil).isEmpty)
    // A file on Azure brings the Azure options.
    val withAzure = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      uris :+ new URI("wasbs://container@acct.blob.core.windows.net/t/f.parquet"))
    assert(withAzure("fs.azure.account.key.acct.blob.core.windows.net") == "azure-key")
    assert(withAzure("fs.s3a.access.key") == "s3-access-key")
  }

  test("extractObjectStoreOptions over a scan's files keeps two aliases' settings apart") {
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob,wasabi")
    hadoopConf.set("fs.blob.default.endpoint", "https://blob.example.internal")
    hadoopConf.set("fs.wasabi.default.endpoint", "https://wasabi.example.internal")
    val uris = Seq("blob://bucket-a/t/1.parquet", "wasabi://bucket-b/t/2.parquet").map(new URI(_))

    Seq(uris, uris.reverse).foreach { files =>
      val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, files)
      assert(opts("fs.s3a.bucket.bucket-a.endpoint") == "https://blob.example.internal")
      assert(opts("fs.s3a.bucket.bucket-b.endpoint") == "https://wasabi.example.internal")
      assert(!opts.contains("fs.s3a.endpoint"))
    }
  }

  test("extractObjectStoreOptions over a scan's files translates alias settings per bucket") {
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.default.endpoint", "https://blob.example.internal")
    hadoopConf.set("fs.blob.default.awsAccessKeyId", "AKIA-blob")
    // A raw per-bucket key for an alias bucket: the alias translation must win it, even when
    // another file's scheme copies the raw key too.
    hadoopConf.set("fs.s3a.bucket.bucket-a.endpoint", "https://stale.example.internal")
    hadoopConf.set("fs.s3a.bucket.bucket-s3a.endpoint", "https://s3a.example.internal")
    val uris = Seq(
      "blob://bucket-a/t/1.parquet",
      "s3a://bucket-s3a/t/2.parquet",
      "blob:///bucket-b/t/3.parquet").map(new URI(_))

    val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, uris)
    Seq("bucket-a", "bucket-b").foreach { bucket =>
      assert(opts(s"fs.s3a.bucket.$bucket.endpoint") == "https://blob.example.internal")
      assert(opts(s"fs.s3a.bucket.$bucket.access.key") == "AKIA-blob")
      assert(opts(s"fs.s3a.bucket.$bucket.path.style.access") == "true")
    }
    // The plain s3a bucket keeps its own settings, without the alias defaults.
    assert(opts("fs.s3a.bucket.bucket-s3a.endpoint") == "https://s3a.example.internal")
    assert(!opts.contains("fs.s3a.bucket.bucket-s3a.access.key"))
    // Whichever order the files come in.
    assert(NativeConfig.extractObjectStoreOptions(hadoopConf, uris.reverse) == opts)
  }

  test("extractObjectStoreOptions over a scan's files keeps each alias bucket's translation") {
    // Bucket b1's own translation keeps the default path style, while bucket b2's translation
    // derives b1's path style from b1's explicit endpoint. Only b1's own one may apply to b1.
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.default.pathStyleAccess", "false")
    hadoopConf.set("fs.blob.b1.endpoint", "https://b1.example.internal")
    val b1 = new URI("blob://b1/t/1.parquet")
    val b2 = new URI("blob://b2/t/2.parquet")
    val alone = NativeConfig.extractObjectStoreOptions(hadoopConf, b1)
    assert(alone("fs.s3a.bucket.b1.path.style.access") == "false")

    Seq(Seq(b1, b2), Seq(b2, b1)).foreach { uris =>
      val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, uris)
      assert(opts("fs.s3a.bucket.b1.endpoint") == "https://b1.example.internal")
      assert(opts("fs.s3a.bucket.b1.path.style.access") == "false", s"files $uris")
      assert(opts("fs.s3a.bucket.b2.path.style.access") == "false", s"files $uris")
    }
  }

  test("extractObjectStoreOptions over a scan's files translates no alias read through libhdfs") {
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set(COMET_LIBHDFS_SCHEMES_KEY, "hdfs,blob")
    hadoopConf.set("fs.s3a.endpoint", "http://s3.example.internal:19001")
    hadoopConf.set("fs.blob.default.endpoint", "http://blob.example.internal:19002")
    val s3a = new URI("s3a://bucket/t/1.parquet")
    val blob = new URI("blob://bucket/t/2.parquet")

    // The libhdfs store reads no `fs.s3a.*` keys, so the alias settings must not reach the
    // native S3 store of the same bucket.
    Seq(Seq(s3a, blob), Seq(blob, s3a)).foreach { uris =>
      val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, uris)
      assert(opts("fs.s3a.endpoint") == "http://s3.example.internal:19001", s"files $uris")
      assert(!opts.contains("fs.s3a.bucket.bucket.endpoint"), s"files $uris")
      assert(!opts.contains("fs.s3a.bucket.bucket.path.style.access"), s"files $uris")
      assert(opts == NativeConfig.extractObjectStoreOptions(hadoopConf, Seq(s3a)))
    }

    // An alias read only through libhdfs gets no translated settings either.
    val blobOnly = NativeConfig.extractObjectStoreOptions(hadoopConf, Seq(blob))
    assert(!blobOnly.keys.exists(_.startsWith("fs.s3a.bucket.")))
    assert(blobOnly(COMET_LIBHDFS_SCHEMES_KEY) == "hdfs,blob")

    // An alias the native S3 store reads keeps its translation next to an s3a file.
    hadoopConf.set(COMET_LIBHDFS_SCHEMES_KEY, "hdfs")
    val nativeBlob = new URI("blob://bucket-b/t/3.parquet")
    Seq(Seq(s3a, nativeBlob), Seq(nativeBlob, s3a)).foreach { uris =>
      val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, uris)
      assert(opts("fs.s3a.endpoint") == "http://s3.example.internal:19001", s"files $uris")
      assert(opts("fs.s3a.bucket.bucket-b.endpoint") == "http://blob.example.internal:19002")
      assert(opts("fs.s3a.bucket.bucket-b.path.style.access") == "true")
      assert(!opts.contains("fs.s3a.bucket.bucket.endpoint"), s"files $uris")
    }
  }

  test("bucketForUri - authority, alias path promotion, and non-S3 schemes") {
    // `blob:///mybucket/...` reports authority "default"; the real bucket is the first path
    // segment (matching the native rewrite), but path promotion applies ONLY to S3-family
    // schemes. Non-S3 schemes must yield None rather than a surprising first-segment bucket --
    // a local Hadoop-catalog metadata path must not resolve to bucket `tmp`.
    val cases = Seq(
      ("s3://mybucket/key", Set.empty[String], Some("mybucket")),
      ("s3a://mybucket/key", Set.empty[String], Some("mybucket")),
      // blob is only S3-family when opted in; its authority is still the bucket.
      ("blob://mybucket/key", Set("blob"), Some("mybucket")),
      ("blob:///mybucket/key", Set("blob"), Some("mybucket")),
      // The bucket is the host native looks up: no port, no user info.
      ("blob://mybucket:9000/key", Set("blob"), Some("mybucket")),
      ("s3a://user:secret@mybucket/key", Set.empty[String], Some("mybucket")),
      ("blob://user@mybucket:9000/key", Set("blob"), Some("mybucket")),
      ("s3a://mybucket:9000/key", Set.empty[String], Some("mybucket")),
      ("s3a://[::1]:9000/key", Set.empty[String], Some("[::1]")),
      ("s3a://user@[::1]/key", Set.empty[String], Some("[::1]")),
      // Not opted in -> not S3-family -> no path promotion.
      ("blob:///mybucket/key", Set.empty[String], None),
      ("file:///tmp/warehouse/db/t/metadata/v1.metadata.json", Set("blob"), None),
      ("gs:///tmp/object", Set("blob"), None))

    for ((uri, schemes, expected) <- cases) {
      withClue(s"$uri with aliases $schemes: ") {
        NativeConfig.bucketForUri(new URI(uri), schemes) shouldBe expected
      }
    }
  }

  test("objectStoreKey - matches the native object store key for each path form") {
    // The same table is asserted natively by `object_store_key_matches_jvm_fixture` in
    // native/core/src/parquet/parquet_support.rs. Native scans group files by this key, and the
    // native planner rejects a partition whose files resolve to different stores. The scheme
    // lists are comma-separated; an empty libhdfs list means the `hdfs` default.
    case class Case(path: String, aliases: String, libhdfs: String, key: String, hdfs: Boolean)
    val account = "account.dfs.core.windows.net"
    val cases = Seq(
      // s3a is read through the s3 store; the bucket keeps its case and port.
      Case("s3a://Bucket.Upper/k.parquet", "", "", "s3://Bucket.Upper", hdfs = false),
      Case("s3://bucket:9000/k.parquet", "", "", "s3://bucket:9000", hdfs = false),
      Case("s3a://user:secret@bucket/k.parquet", "", "", "s3://bucket", hdfs = false),
      Case("S3A://bucket/k.parquet", "", "", "s3://bucket", hdfs = false),
      Case("s3a:///bucket/k.parquet", "", "", "s3://bucket", hdfs = false),
      Case("s3n://bucket/k.parquet", "", "", "s3n://bucket", hdfs = false),
      // A scheme routed through libhdfs keeps its spelling; the decision uses the scheme as
      // written, so listing s3 does not capture s3a. The last two share a key but not a store.
      Case("s3a://bucket/k.parquet", "", "s3a", "s3a://bucket", hdfs = true),
      Case("s3a://bucket/k.parquet", "", "s3", "s3://bucket", hdfs = false),
      Case("s3://bucket/k.parquet", "", "s3", "s3://bucket", hdfs = true),
      // An opted-in alias is read through the s3 store, promoting a hostless bucket, unless
      // libhdfs also lists it.
      Case("blob://bucket/k.parquet", "blob", "", "s3://bucket", hdfs = false),
      Case("blob:///bucket/k.parquet", "blob", "", "s3://bucket", hdfs = false),
      Case("blob:/bucket/k.parquet", "blob", "", "s3://bucket", hdfs = false),
      Case("blob://bucket/k.parquet", "", "", "blob://bucket", hdfs = false),
      Case("blob://bucket/k.parquet", "blob", "blob", "blob://bucket", hdfs = true),
      // Hostless plain s3 is not promoted.
      Case("s3:///bucket/k.parquet", "", "", "s3://", hdfs = false),
      // A listed URL-spec special scheme is never an alias.
      Case("file:///tmp/t/k.parquet", "file", "", "file://", hdfs = false),
      Case("file:/tmp/t/k.parquet", "", "", "file://", hdfs = false),
      Case(
        "HTTPS://Host.Example.com/k.parquet",
        "",
        "",
        "https://host.example.com",
        hdfs = false),
      Case("hdfs://nn:8020/t/k.parquet", "", "", "hdfs://nn:8020", hdfs = true),
      Case("hdfs:///t/k.parquet", "", "", "hdfs://", hdfs = true),
      Case("gs://bucket/k.parquet", "", "", "gs://bucket", hdfs = false),
      // ABFS keeps the container from the user info; WASB does not.
      Case(s"abfss://container@$account/k.parquet", "", "", s"abfss://container@$account", false),
      Case(s"abfs://container@$account/k.parquet", "", "", s"abfs://container@$account", false),
      // The password never joins the key; credentials come from the configuration.
      Case(
        s"abfss://container:secret@$account/k.parquet",
        "",
        "",
        s"abfss://container@$account",
        hdfs = false),
      Case(s"abfss://:secret@$account/k.parquet", "", "", s"abfss://$account", hdfs = false),
      Case(
        s"abfss://container:secret@$account:8443/k.parquet",
        "",
        "",
        s"abfss://container@$account:8443",
        hdfs = false),
      Case(
        "wasbs://container@account.blob.core.windows.net/k.parquet",
        "",
        "",
        "wasbs://account.blob.core.windows.net",
        hdfs = false))

    for (c <- cases) {
      val libhdfs = if (c.libhdfs.isEmpty) Set("hdfs") else NativeConfig.parseSchemeSet(c.libhdfs)
      withClue(s"${c.path} with aliases '${c.aliases}' and libhdfs '${c.libhdfs}': ") {
        val key =
          NativeConfig.objectStoreKey(
            new URI(c.path),
            NativeConfig.parseSchemeSet(c.aliases),
            libhdfs)
        (key.key, key.isLibhdfs) shouldBe ((c.key, c.hdfs))
      }
    }
    // A path without a scheme is read from the local file system.
    NativeConfig.objectStoreKey(new URI("/tmp/t/k.parquet"), Set.empty, Set("hdfs")) shouldBe
      NativeConfig.ObjectStoreKey("file://", isLibhdfs = false)
  }

  test("resolveLibhdfsSchemes - hdfs when unset or blank, otherwise the configured list") {
    val conf = new Configuration(false)
    NativeConfig.resolveLibhdfsSchemes(conf) shouldBe Set("hdfs")
    conf.set(COMET_LIBHDFS_SCHEMES_KEY, "  ")
    NativeConfig.resolveLibhdfsSchemes(conf) shouldBe Set("hdfs")
    conf.set(COMET_LIBHDFS_SCHEMES_KEY, " S3A , fake ")
    NativeConfig.resolveLibhdfsSchemes(conf) shouldBe Set("s3a", "fake")
  }

  test("resolveScanLibhdfsSchemes - libhdfs needs the session's list, scan-only is the rest") {
    def conf(schemes: Option[String]): Configuration = {
      val c = new Configuration(false)
      schemes.foreach(c.set(COMET_LIBHDFS_SCHEMES_KEY, _))
      c
    }
    // (session list, scan list, libhdfs, scanOnly)
    val cases = Seq(
      (None, None, Set("hdfs"), Set.empty[String]),
      (None, Some("fake,hdfs"), Set("hdfs"), Set("fake")),
      (None, Some("file"), Set.empty[String], Set("file")),
      (Some("fake,hdfs"), Some("hdfs"), Set("hdfs"), Set.empty[String]),
      (Some("FAKE"), Some(" fake "), Set("fake"), Set.empty[String]))
    for ((session, scan, libhdfs, scanOnly) <- cases) {
      withClue(s"session $session, scan $scan: ") {
        NativeConfig.resolveScanLibhdfsSchemes(conf(session), conf(scan)) shouldBe
          NativeConfig.ScanLibhdfsSchemes(libhdfs, scanOnly)
        // The overload taking the pre-resolved session list agrees.
        NativeConfig.resolveScanLibhdfsSchemes(
          NativeConfig.resolveLibhdfsSchemes(conf(session)),
          conf(scan)) shouldBe NativeConfig.ScanLibhdfsSchemes(libhdfs, scanOnly)
      }
    }
  }

  test("resolveS3CompliantSchemes - comma list is trimmed and lowercased, empty means none") {
    val conf = new Configuration(false)
    assert(
      NativeConfig.resolveS3CompliantSchemes(conf).isEmpty,
      "missing config must yield no aliases (opt-in default)")
    conf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, " Blob , MINIO ,, r2 ")
    assert(
      NativeConfig.resolveS3CompliantSchemes(conf) == Set("blob", "minio", "r2"),
      "schemes must be split on commas, trimmed, lowercased, with blanks dropped")
  }

  test("extractObjectStoreOptions - abfs without Azure auth keys is 'none' with no fs.* keys") {
    // The one case where native may read the AZURE_* environment. A key set under the comet
    // marker name in the Hadoop conf is never forwarded; the resolver's verdict replaces it.
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_LIBHDFS_SCHEMES_KEY, "hdfs")
    hadoopConf.set("comet.azure.resolution", "resolved")
    hadoopConf.set("fs.azure.account.hns.enabled", "true")

    Seq("abfs", "abfss").foreach { scheme =>
      val opts = NativeConfig.extractObjectStoreOptions(
        hadoopConf,
        new URI(s"$scheme://data@myacct.dfs.core.windows.net/path/file.parquet"))
      withClue(s"$scheme: $opts") {
        assert(
          opts == Map(COMET_LIBHDFS_SCHEMES_KEY -> "hdfs", "comet.azure.resolution" -> "none"))
      }
    }
  }

  test("extractObjectStoreOptions - abfs resolution failures travel as error markers only") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.myacct.dfs.core.windows.net", "not-base64-at-all!!!")

    val opts = NativeConfig.extractObjectStoreOptions(
      hadoopConf,
      new URI("abfss://data@myacct.dfs.core.windows.net/path/file.parquet"))
    assert(opts("comet.azure.resolution") == "error", opts.toString)
    assert(opts("comet.azure.error.class").endsWith("KeyProviderException"), opts.toString)
    assert(!opts.keys.exists(_.startsWith("fs.")), opts.toString)
    assert(!opts.values.exists(_.contains("not-base64-at-all!!!")), opts.toString)
  }

  test("extractObjectStoreOptions - wasb still forwards fs.azure.* by prefix, without markers") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.myacct.blob.core.windows.net", "azure-key")
    hadoopConf.set("fs.azure.sas.fixed.token", "sv=2020-08-04&sig=fixed")

    Seq(
      "wasb://data@myacct.blob.core.windows.net/key",
      "wasbs://data@myacct.blob.core.windows.net/key").foreach { path =>
      val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, new URI(path))
      withClue(s"$path: $opts") {
        assert(opts("fs.azure.account.key.myacct.blob.core.windows.net") == "azure-key")
        assert(opts("fs.azure.sas.fixed.token") == "sv=2020-08-04&sig=fixed")
        assert(!opts.keys.exists(_.startsWith("comet.azure.")))
      }
    }
    Seq("s3a://bucket/key", "gs://bucket/key").foreach { path =>
      val opts = NativeConfig.extractObjectStoreOptions(hadoopConf, new URI(path))
      assert(!opts.keys.exists(_.startsWith("comet.azure.")), s"$path: $opts")
    }
  }

  private def abfsFile(container: String, account: String, file: String): URI =
    new URI(s"abfss://$container@$account.dfs.core.windows.net/path/$file")

  private def assertDeclined(hadoopConf: Configuration, uris: Seq[URI]): Unit =
    NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris) match {
      case Left(reason) =>
        reason should include(uris.head.getRawAuthority)
        reason should include(uris.last.getRawAuthority)
      case Right(options) => fail(s"expected a decline, got $options")
    }

  test("extractScanObjectStoreOptions - abfs accounts with different keys decline the scan") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.accta.dfs.core.windows.net", "a2V5LWE=")
    hadoopConf.set("fs.azure.account.key.acctb.dfs.core.windows.net", "a2V5LWI=")
    assertDeclined(
      hadoopConf,
      Seq(
        abfsFile("data", "accta", "a1.parquet"),
        abfsFile("data", "accta", "a2.parquet"),
        abfsFile("data", "acctb", "b1.parquet")))
  }

  test("extractScanObjectStoreOptions - containers of one account decline the scan") {
    // ABFS forwards one container and account's resolution under global keys, so two
    // containers cannot share a scan.
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.accta.dfs.core.windows.net", "a2V5LWE=")
    assertDeclined(
      hadoopConf,
      Seq(abfsFile("data", "accta", "a1.parquet"), abfsFile("logs", "accta", "a2.parquet")))
  }

  test("extractScanObjectStoreOptions - accounts sharing a global key decline the scan") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key", "Z2xvYmFs")
    assertDeclined(
      hadoopConf,
      Seq(abfsFile("data", "accta", "a.parquet"), abfsFile("data", "acctb", "b.parquet")))
  }

  test("extractScanObjectStoreOptions - a decline names ABFS stores without password or query") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.accta.dfs.core.windows.net", "a2V5LWE=")
    val uris = Seq("SECRET", "OTHER").map { password =>
      new URI(s"abfss://data:$password@accta.dfs.core.windows.net/path/a.parquet?sig=SAS-MARKER")
    }

    def declineReason(uris: Seq[URI]): String =
      NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris) match {
        case Left(reason) =>
          Seq("SECRET", "OTHER", "SAS-MARKER", "/path").foreach { leaked =>
            reason should not include leaked
          }
          reason
        case Right(options) => fail(s"expected a decline, got $options")
      }

    declineReason(uris) should include(
      "(abfss://data@accta.dfs.core.windows.net, with different user info)")
    val otherContainer =
      new URI("abfss://logs:OTHER@accta.dfs.core.windows.net/path/b.parquet?sig=SAS-MARKER")
    declineReason(Seq(uris.head, otherContainer)) should include(
      "(abfss://data@accta.dfs.core.windows.net and abfss://logs@accta.dfs.core.windows.net)")
  }

  test("authorityWithoutPassword - an authority without a password is returned as is") {
    for (authority <- Seq("container@acct.dfs.core.windows.net", "container@acct:8443")) {
      val uri = new URI(s"abfss://$authority/k.parquet")
      NativeConfig.authorityWithoutPassword(uri) should be theSameInstanceAs uri.getRawAuthority
    }
    NativeConfig.authorityWithoutPassword(new URI("/tmp/t/k.parquet")) shouldBe ""
  }

  test("displayAuthority - lowercase scheme and no password, path or query") {
    NativeConfig.displayAuthority(
      new URI("ABFSS://data:SECRET@acct.dfs.core.windows.net:8443/p?sig=SAS-MARKER")) shouldBe
      "abfss://data@acct.dfs.core.windows.net:8443"
    NativeConfig.displayAuthority(new URI("/tmp/t/k.parquet")) shouldBe "file://"
  }

  test("displayPath - no password, query or fragment, and user info masked outside ABFS") {
    val cases = Seq(
      "s3a://alice:SECRET@bucket:9000/dir%0A/data?sig=SAS-MARKER#f" ->
        "s3a://***@bucket:9000/dir%0A/data",
      "s3a://alice@bucket/k.parquet" -> "s3a://***@bucket/k.parquet",
      // The ABFS user is the container, which names the store, so it stays.
      "abfss://data:SECRET@acct.dfs.core.windows.net/p%0A?sig=SAS-MARKER#f" ->
        "abfss://data@acct.dfs.core.windows.net/p%0A",
      "file:///tmp/dir%0A/data?sig=SAS-MARKER#f" -> "file:///tmp/dir%0A/data",
      "s3a://alice:SECRET@[::1]:9000/p?sig=SAS-MARKER" -> "s3a://***@[::1]:9000/p",
      // Opaque: there is no authority or path to tell apart from a secret.
      "s3a:alice:SECRET@bucket/p?sig=SAS-MARKER" -> "s3a:")
    for ((raw, shown) <- cases) {
      val display = NativeConfig.displayPath(new URI(raw))
      Seq("alice", "SECRET", "SAS-MARKER").foreach(marker => display should not include marker)
      display shouldBe shown
    }

    // An underscore makes the authority registry-based: no parsed user info, but the raw
    // authority still holds it.
    val registryBased = new URI("s3a://alice:SECRET@my_bucket/p?sig=SAS-MARKER")
    registryBased.getRawUserInfo shouldBe null
    NativeConfig.displayPath(registryBased) shouldBe "s3a://***@my_bucket/p"

    // Nothing to hide: the URI reads as before, spelling included.
    val plain = Seq(
      new URI("file:///tmp/dir%0A/data"),
      new URI("hdfs://nn:8020/t"),
      new URI("abfss://data@acct.dfs.core.windows.net/p"),
      new Path(new Path("file:/tmp/table"), "part-00000\n.snappy.parquet").toUri)
    plain.foreach(uri => NativeConfig.displayPath(uri) shouldBe uri.toString)
    NativeConfig.displayPath(plain.last) shouldBe "file:/tmp/table/part-00000%0A.snappy.parquet"

    // Hadoop's Path has no query: it encodes `?` into the path, which is kept like any path.
    NativeConfig.displayPath(new Path("s3a://bucket/dir\n/data?sig=X").toUri) shouldBe
      "s3a://bucket/dir%0A/data%3Fsig=X"
  }

  test("displayPath - a password whose `/`, `?` or `#` ends the authority early is not shown") {
    val hidden = "s3a://<unparseable>"
    // `URI` ends the authority at the first `/`, `?` or `#`, so the rest of the user info lands
    // in the path, query or fragment. `Path` ends it only at `/` and quotes `?` and `#`.
    val cases = Seq(
      new URI("s3a://alice:/SECRET@bucket/p") -> hidden,
      new Path("s3a://alice:/SECRET@bucket/p").toUri -> hidden,
      new URI("s3a://alice:123/SECRET@bucket/p") -> hidden,
      new Path("s3a://alice:123/SECRET@bucket/p").toUri -> hidden,
      new URI("s3a://alice:SEC/RET@bucket/p") -> hidden,
      new URI("s3a://alice:?SECRET@bucket/p") -> hidden,
      new Path("s3a://alice:?SECRET@bucket/p").toUri -> "s3a://***@bucket/p",
      new URI("s3a://alice:#SECRET@bucket/p") -> hidden,
      new Path("s3a://alice:#SECRET@bucket/p").toUri -> "s3a://***@bucket/p",
      new URI("s3a://alice:p@ss@bucket/p") -> "s3a://***@bucket/p",
      new Path("s3a://alice:p@ss@bucket/p").toUri -> "s3a://***@bucket/p",
      // A real `@` after the authority cannot be told apart from one of these.
      new URI("s3a://bucket/a@b/p") -> hidden,
      new Path("s3a://bucket/a@b/p").toUri -> hidden,
      new URI("a@b/p") -> "<unparseable>",
      // An encoded `@` is not one.
      new URI("s3a://bucket/a%40b/p") -> "s3a://bucket/a%40b/p")
    for ((uri, shown) <- cases) {
      val display = NativeConfig.displayPath(uri)
      withClue(s"$uri: ") {
        Seq("alice", "SEC", "p@ss").foreach(marker => display should not include marker)
        display shouldBe shown
      }
    }
  }

  test("displayLocation - shows a location as displayPath does, or only its scheme") {
    val cases = Seq(
      "s3a://alice:SECRET@bucket/warehouse/db/t?sig=SAS-MARKER#FRAG-MARKER" ->
        "s3a://***@bucket/warehouse/db/t",
      "s3a://alice@bucket/warehouse/db/t" -> "s3a://***@bucket/warehouse/db/t",
      "abfss://data:SECRET@acct.dfs.core.windows.net/warehouse?sig=SAS-MARKER" ->
        "abfss://data@acct.dfs.core.windows.net/warehouse",
      "s3a://alice:/SECRET@bucket/p" -> "s3a://<unparseable>",
      "s3a://alice:?SECRET@bucket/p" -> "s3a://<unparseable>",
      // `URI` rejects a space or a bad escape, which an Iceberg location may still hold.
      "s3a://alice:SECRET@bucket/dir with space/t?sig=SAS-MARKER" -> "s3a://<unparseable>",
      "S3A://alice:SECRET@bucket/bad%zzescape?sig=SAS-MARKER" -> "s3a://<unparseable>",
      "alice:SECRET@bucket/dir with space?sig=SAS-MARKER" -> "<unparseable>",
      "not a scheme://alice:SECRET@bucket/t?sig=SAS-MARKER" -> "<unparseable>",
      "1s3://alice:SECRET@bucket/dir with space" -> "<unparseable>")
    for ((location, shown) <- cases) {
      val display = NativeConfig.displayLocation(location)
      withClue(s"$location: ") {
        Seq("alice", "SECRET", "SAS-MARKER", "FRAG-MARKER").foreach(marker =>
          display should not include marker)
        display shouldBe shown
      }
    }

    Seq(
      "s3://bucket/warehouse/db/t",
      "gs://bucket/warehouse/db/t",
      "abfss://data@acct.dfs.core.windows.net/warehouse",
      "file:/tmp/warehouse/db/t",
      "/tmp/warehouse/db/t").foreach(location =>
      NativeConfig.displayLocation(location) shouldBe location)
  }

  test("redactLocations - shows each location in free text as displayLocation does") {
    NativeConfig.redactLocations(null) shouldBe null
    val plain = Seq(
      "",
      "no location here",
      "at 10:30, ratio 3:1",
      "a :// b",
      "open s3:// failed",
      "open \"s3://\", failed")
    plain.foreach(text => NativeConfig.redactLocations(text) shouldBe text)

    val cases = Seq(
      "open s3a://alice:SECRET@bucket/t/f.parquet?sig=TOKEN failed" ->
        "open s3a://***@bucket/t/f.parquet failed",
      "copy s3://alice:SECRET@a/k to gs://bob:SECRET@b/k#TOKEN" ->
        "copy s3://***@a/k to gs://***@b/k",
      "https://host/p?sig=TOKEN" -> "https://host/p",
      "S3A://alice:SECRET@bucket/k" -> "S3A://***@bucket/k",
      // The token runs to whitespace, so punctuation after it stays in the path.
      "(s3://alice:SECRET@bucket/k), next" -> "(s3://***@bucket/k), next",
      "s3a://alice:SECRET@bucket/k: No such file" -> "s3a://***@bucket/k: No such file",
      "cannot read s3a://alice:SECRET@bucket/k." -> "cannot read s3a://***@bucket/k.",
      "path 's3://alice:SECRET@bucket/k' and \"gs://alice:SECRET@b/k?sig=TOKEN\"" ->
        "path 's3://***@bucket/k' and \"gs://***@b/k\"",
      // A `)` or `,` is legal in user info, so it does not end the token.
      "at s3://alice:SE)C,RET@bucket/k" -> "at s3://***@bucket/k",
      "bad s3://alice:SECRET@bucket/a|b{c} here" -> "bad s3://<unparseable> here",
      "s3a://alice:/SECRET@bucket/p?sig=TOKEN" -> "s3a://<unparseable>")
    for ((text, shown) <- cases) {
      val redacted = NativeConfig.redactLocations(text)
      withClue(s"$text: ") {
        Seq("alice", "bob", "SECRET", "C,RET", "TOKEN").foreach(marker =>
          redacted should not include marker)
        redacted shouldBe shown
        NativeConfig.redactLocations(redacted) shouldBe redacted
      }
    }

    // A location is cut at unencoded whitespace, and the rest of it passes through.
    NativeConfig.redactLocations("s3://alice:SECRET@bucket/my file?sig=TOKEN") shouldBe
      "s3://***@bucket/my file?sig=TOKEN"
  }

  test("redactLocations - a quote inside a location does not end it") {
    val inside = Seq("'", "\"", "`").flatMap { q =>
      // `URI` accepts only the single quote.
      def shown(parsed: String): String = if (q == "'") parsed else "s3://<unparseable>"
      Seq(
        s"Failed to open s3://alice:SEC${q}RET@bucket/k for read" ->
          s"Failed to open ${shown("s3://***@bucket/k")} for read",
        s"s3://bucket/it${q}s/m.json?sig=TOKEN" -> shown("s3://bucket/it's/m.json"),
        s"s3://bucket/k?a=${q}b&sig=TOKEN" -> shown("s3://bucket/k"),
        s"${q}s3://alice:SEC${q}RET@bucket/k$q" -> s"$q${shown("s3://***@bucket/k")}$q",
        // Two locations with no whitespace between them are read as one.
        s"${q}s3://a/k?sig=TOKEN$q,${q}s3://alice:SECRET@b/k$q" -> s"${q}s3://<unparseable>$q")
    }
    val closed = for (q <- Seq("'", "\"", "`"); tail <- Seq("", ",", ").", "]}:;")) yield {
      s"read ${q}s3://alice:SECRET@bucket/k?sig=TOKEN$q$tail now" ->
        s"read ${q}s3://***@bucket/k$q$tail now"
    }
    val notClosed = Seq(
      "'s3://alice:SEC'RET@bucket/k" -> "'s3://***@bucket/k",
      "'s3://alice:SECRET@bucket/k\"" -> "'s3://<unparseable>",
      "\"s3://bucket/k\"?sig=TOKEN" -> "\"s3://<unparseable>",
      "s3://alice:SECRET@bucket/k'" -> "s3://***@bucket/k'",
      "'s3://alice:SECRET@bucket/k)." -> "'s3://***@bucket/k).")
    for ((text, shown) <- inside ++ closed ++ notClosed) {
      val redacted = NativeConfig.redactLocations(text)
      withClue(s"$text: ") {
        Seq("alice", "SEC", "RET", "TOKEN").foreach(marker => redacted should not include marker)
        redacted shouldBe shown
        NativeConfig.redactLocations(redacted) shouldBe redacted
      }
    }
  }

  test("redactLocations - long runs of scheme characters or punctuation take linear time") {
    val letters = "a" * 200000
    val digits = "1" * 200000
    failAfter(Span(30, Seconds)) {
      NativeConfig.redactLocations(s"$letters s3://alice:SECRET@b/k") shouldBe
        s"$letters s3://***@b/k"
      // No letter starts the run, so this `://` is not a location.
      NativeConfig.redactLocations(s"$digits://x s3://alice:SECRET@b/k") shouldBe
        s"$digits://x s3://***@b/k"
      NativeConfig.redactLocations(s"$letters://alice:SECRET@b/k") shouldBe s"$letters://***@b/k"
      val dots = "." * 200000
      Seq("'", "").foreach { closing =>
        NativeConfig.redactLocations(s"'s3://alice:SECRET@b/k$closing$dots") shouldBe
          s"'s3://***@b/k$closing$dots"
      }
      NativeConfig.redactLocations("'s3://alice:SECRET@b/k', " * 20000) shouldBe
        "'s3://***@b/k', " * 20000
    }
  }

  test("redactedThrowable - keeps each class name and stack trace and redacts each message") {
    val root = new IllegalArgumentException("bad s3://alice:SECRET@b/k?sig=TOKEN")
    val top = new IllegalStateException("cannot open gs://alice:SECRET@b/t", root)
    val copy = NativeConfig.redactedThrowable(top)
    copy.getMessage shouldBe "java.lang.IllegalStateException: cannot open gs://***@b/t"
    copy.getStackTrace shouldBe top.getStackTrace
    copy.getCause.getMessage shouldBe "java.lang.IllegalArgumentException: bad s3://***@b/k"
    copy.getCause.getStackTrace shouldBe root.getStackTrace
    copy.getCause.getCause shouldBe null

    NativeConfig.redactedThrowable(new IllegalStateException()).getMessage shouldBe
      "java.lang.IllegalStateException"
  }

  test("redactedThrowable - a long cause chain is copied 16 deep") {
    val chain = (1 to 20).foldLeft(null: Throwable)((cause, level) =>
      new IllegalStateException(s"level $level", cause))
    val copies = Iterator
      .iterate(NativeConfig.redactedThrowable(chain))(_.getCause)
      .takeWhile(_ != null)
      .toList
    copies.size shouldBe 16
    copies.head.getMessage shouldBe "java.lang.IllegalStateException: level 20"
    copies.last.getMessage shouldBe "java.lang.IllegalStateException: level 5"
  }

  test("redactedThrowable - a cyclic cause chain ends at the first repeat") {
    val first = new IllegalStateException("first")
    val second = new IllegalStateException("second", first)
    first.initCause(second)
    val copy = NativeConfig.redactedThrowable(first)
    copy.getCause.getMessage shouldBe "java.lang.IllegalStateException: second"
    copy.getCause.getCause shouldBe null
  }

  test("redactedThrowable - leaves out a message, cause or stack trace it cannot read") {
    def unreadable: Nothing = throw new IllegalStateException("unreadable")
    val root = new IllegalStateException("root")
    val noMessage = new IllegalStateException("top", root) {
      override def getMessage: String = unreadable
    }
    val noCause = new IllegalStateException("top", root) {
      override def getCause: Throwable = unreadable
    }
    val noTrace = new IllegalStateException("top", root) {
      override def getStackTrace: Array[StackTraceElement] = unreadable
    }
    val nullTrace = new IllegalStateException("top", root) {
      override def getStackTrace: Array[StackTraceElement] = null
    }
    val rootCopy = Some("java.lang.IllegalStateException: root")
    for ((top, message, cause, hasTrace) <- Seq(
        (noMessage, "", rootCopy, true),
        (noCause, ": top", None, true),
        (noTrace, ": top", rootCopy, false),
        (nullTrace, ": top", rootCopy, false))) {
      val copy = NativeConfig.redactedThrowable(top)
      copy.getMessage shouldBe top.getClass.getName + message
      Option(copy.getCause).map(_.getMessage) shouldBe cause
      copy.getStackTrace.nonEmpty shouldBe hasTrace
    }
  }

  test("extractScanObjectStoreOptions - files in one container keep the first file's options") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.accta.dfs.core.windows.net", "a2V5LWE=")
    val uris = (1 to 5).map(i => abfsFile("data", "accta", s"a$i.parquet"))

    val single = NativeConfig.extractObjectStoreOptions(hadoopConf, uris.head)
    assert(single("fs.azure.account.key") == "a2V5LWE=", single.toString)
    NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris) shouldBe Right(single)
  }

  test("extractScanObjectStoreOptions - abfs and non-abfs files in one scan decline it") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key", "Z2xvYmFs")
    val abfs = abfsFile("data", "accta", "a.parquet")
    val s3 = new URI("s3a://bucket/path/b.parquet")

    Seq(Seq(abfs, s3), Seq(s3, abfs)).foreach { uris =>
      val result = NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris)
      assert(result.isLeft, s"$uris: $result")
    }
  }

  test("extractScanObjectStoreOptions - abfs and wasb files in one scan decline it") {
    // wasb forwards fs.azure.* by prefix, which would hand raw account keys to the ABFS store.
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.accta.dfs.core.windows.net", "a2V5LWE=")
    hadoopConf.set("fs.azure.account.key.accta.blob.core.windows.net", "a2V5LWI=")
    val abfs = abfsFile("data", "accta", "a.parquet")

    Seq("wasb", "wasbs").foreach { scheme =>
      val wasb = new URI(s"$scheme://data@accta.blob.core.windows.net/path/b.parquet")
      Seq(Seq(abfs, wasb), Seq(wasb, abfs)).foreach { uris =>
        NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris) match {
          case Left(reason) => reason should include("mixes ABFS and other file systems")
          case Right(options) => fail(s"$uris: expected a decline, got $options")
        }
      }
    }
  }

  private def abfsScanConf(pairs: (String, String)*): Configuration = {
    val hadoopConf = new Configuration()
    pairs.foreach { case (key, value) =>
      hadoopConf.set(s"$key.accta.dfs.core.windows.net", value)
    }
    hadoopConf
  }

  private def assertFallsBack(hadoopConf: Configuration, expected: String*): Unit = {
    val uris = Seq(abfsFile("data", "accta", "a.parquet"), abfsFile("data", "accta", "b.parquet"))
    NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris) match {
      case Left(reason) =>
        reason should include("abfss://data@accta.dfs.core.windows.net")
        expected.foreach(text => reason should include(text))
      case Right(options) => fail(s"expected a fallback, got $options")
    }
  }

  test("extractScanObjectStoreOptions - a Custom ABFS auth type falls back to Spark") {
    assertFallsBack(
      abfsScanConf(
        Keys.AUTH_TYPE -> "Custom",
        Keys.OAUTH_PROVIDER_TYPE -> classOf[NeverInstantiatedAccessTokenProvider].getName),
      "auth type Custom")
  }

  test("extractScanObjectStoreOptions - an ABFS fallback reason leaves out a URL password") {
    val hadoopConf = abfsScanConf(Keys.AUTH_TYPE -> "Custom")
    val uri = new URI("abfss://data:url-password@accta.dfs.core.windows.net/path/a.parquet")
    NativeConfig.extractScanObjectStoreOptions(hadoopConf, Seq(uri)) match {
      case Left(reason) =>
        reason should include("abfss://data@accta.dfs.core.windows.net")
        reason should not include "url-password"
      case Right(options) => fail(s"expected a fallback, got $options")
    }
  }

  test("extractScanObjectStoreOptions - a URL password stays out of a Hadoop message") {
    // Hadoop reads `data:url-password` as the container and rejects the short account name with
    // a message that quotes the whole URI.
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.azure.account.key.accta", "a2V5LWE=")
    val uri = new URI("abfss://data:url-password@accta/path/a.parquet")
    NativeConfig.extractScanObjectStoreOptions(hadoopConf, Seq(uri)) match {
      case Left(reason) =>
        reason should include("account name is not fully qualified")
        reason should include("abfss://data@accta")
        reason should not include "url-password"
      case Right(options) => fail(s"expected a fallback, got $options")
    }
  }

  test("nativeFallbackReason - names the classes of a declined Workload Identity and SAS") {
    val uri = abfsFile("data", "accta", "a.parquet")
    val assertion = AbfsAuthResolver.Declined(
      "OAuth",
      Some(Providers.WORKLOAD_IDENTITY),
      Some("com.example.Assertion"))
    val reason = AbfsAuthResolver.nativeFallbackReason(uri, assertion).get
    reason should include("auth type OAuth")
    reason should include(s"with provider ${Providers.WORKLOAD_IDENTITY}")
    reason should include("and client assertion provider com.example.Assertion")

    val userbound = AbfsAuthResolver.Declined("UserboundSASWithOAuth", None)
    AbfsAuthResolver.nativeFallbackReason(uri, userbound).get should include(
      "auth type UserboundSASWithOAuth")
  }

  test("nativeFallbackReason - renders the location as the resolver's other messages do") {
    val uri =
      new URI("ABFSS://data:pw-secret@acct.dfs.core.windows.net/dir/f.parquet?sig=SAS-MARKER")
    val reason =
      AbfsAuthResolver.nativeFallbackReason(uri, AbfsAuthResolver.Declined("Custom", None)).get
    reason should include(NativeConfig.displayAuthority(uri))
    reason should include("abfss://data@acct.dfs.core.windows.net")
    reason should not include "pw-secret"
    reason should not include "SAS-MARKER"
  }

  test("nativeStoreError - passes native's answer through") {
    val options = Map("a" -> "1", "b" -> "2")
    var seen = Map.empty[String, String]
    val error = AbfsAuthResolver.nativeStoreError(
      "abfss://data@accta.dfs.core.windows.net/",
      options,
      (url, keys, values) => {
        url shouldBe "abfss://data@accta.dfs.core.windows.net/"
        seen = keys.zip(values).toMap
        "native says no"
      })
    error shouldBe Some("native says no")
    seen shouldBe options
    AbfsAuthResolver.nativeStoreError("abfss://d@a/", options, (_, _, _) => null) shouldBe None
  }

  test("nativeStoreError - assumes the store builds when the native library is not loaded") {
    AbfsAuthResolver.nativeStoreError(
      "abfss://d@a/",
      Map("a" -> "1"),
      (_, _, _) => throw new UnsatisfiedLinkError("no comet in java.library.path")) shouldBe None
  }

  test("nativeStoreError - a native failure is a reason to fall back") {
    val reason = AbfsAuthResolver
      .nativeStoreError(
        "abfss://d@a/",
        Map("a" -> "1"),
        (_, _, _) => throw new RuntimeException("panicked while building the store"))
      .get
    reason should include("could not ask native whether it can build the ABFS store")
    reason should include("RuntimeException")
    reason should include("panicked while building the store")
  }

  test("extractScanObjectStoreOptions - a custom SAS token provider falls back to Spark") {
    val providerClass = classOf[NeverInstantiatedSasTokenProvider].getName
    assertFallsBack(
      abfsScanConf(Keys.AUTH_TYPE -> "SAS", Keys.SAS_TOKEN_PROVIDER_TYPE -> providerClass),
      "auth type SAS",
      providerClass)
  }

  test("extractScanObjectStoreOptions - RefreshToken and UserPassword OAuth fall back to Spark") {
    assertFallsBack(
      abfsScanConf(
        Keys.AUTH_TYPE -> "OAuth",
        Keys.OAUTH_PROVIDER_TYPE -> Providers.REFRESH_TOKEN,
        Keys.REFRESH_TOKEN -> "refresh-token-value",
        Keys.CLIENT_ID -> "client-123"),
      Providers.REFRESH_TOKEN)
    assertFallsBack(
      abfsScanConf(
        Keys.AUTH_TYPE -> "OAuth",
        Keys.OAUTH_PROVIDER_TYPE -> Providers.USER_PASSWORD,
        Keys.CLIENT_ENDPOINT -> "https://login.microsoftonline.com/tenant/oauth2/token",
        Keys.USER_NAME -> "user@example.com",
        Keys.USER_PASSWORD -> "user-password-value"),
      Providers.USER_PASSWORD)
  }

  private def clientCredsConf(endpoint: String): Configuration =
    abfsScanConf(
      Keys.AUTH_TYPE -> "OAuth",
      Keys.OAUTH_PROVIDER_TYPE -> Providers.CLIENT_CREDS,
      Keys.CLIENT_ENDPOINT -> endpoint,
      Keys.CLIENT_ID -> "client-123",
      Keys.CLIENT_SECRET -> "client-secret-value")

  test("extractScanObjectStoreOptions - a client credentials endpoint follows native") {
    // Native answers for the endpoint: `azure.rs` builds no store for an `http` endpoint or one
    // without a tenant segment, and resolves the URL parser's quirks rather than rejecting them.
    Seq(
      "http://login.microsoftonline.com/tenant/oauth2/token" -> "is not an `https` URL",
      "https://login.microsoftonline.com/" -> "no tenant segment",
      "https://login.microsoftonline.com" -> "no tenant segment").foreach {
      case (endpoint, message) =>
        withClue(s"$endpoint: ") {
          assertFallsBack(clientCredsConf(endpoint), Keys.CLIENT_ENDPOINT, message)
        }
    }
    val uris = Seq(abfsFile("data", "accta", "a.parquet"))
    Seq(
      "https://auth-proxy.example/aad/t/oauth2/v2.0/token",
      "https://h/a/%2e%2e/t/oauth2/token",
      "https://h/a\\b/t/oauth2/token").foreach { endpoint =>
      withClue(s"$endpoint: ") {
        NativeConfig.extractScanObjectStoreOptions(clientCredsConf(endpoint), uris) match {
          case Right(options) => options(Markers.RESOLUTION) shouldBe Markers.RESOLVED
          case Left(reason) => fail(s"expected native options, got a fallback: $reason")
        }
      }
    }
  }

  test("extractScanObjectStoreOptions - a client credentials endpoint password stays out") {
    val hadoopConf = clientCredsConf("http://user:endpoint-password@login.example/t/oauth2/token")
    NativeConfig.extractScanObjectStoreOptions(
      hadoopConf,
      Seq(abfsFile("data", "accta", "a.parquet"))) match {
      case Left(reason) => reason should not include "endpoint-password"
      case Right(options) => fail(s"expected a fallback, got $options")
    }
  }

  test("extractScanObjectStoreOptions - an http Workload Identity authority falls back") {
    val handles = AbfsReflection.handles(getClass.getClassLoader).get
    assume(handles.hasFixedSasTokenProvider, "Workload Identity needs hadoop-azure 3.4.1+")
    def conf(authority: String): Configuration =
      abfsScanConf(
        Keys.AUTH_TYPE -> "OAuth",
        Keys.OAUTH_PROVIDER_TYPE -> Providers.WORKLOAD_IDENTITY,
        Keys.MSI_TENANT -> "tenant-abc",
        Keys.CLIENT_ID -> "client-123",
        Keys.MSI_AUTHORITY -> authority)
    assertFallsBack(
      conf("http://user:authority-password@login.example/"),
      Keys.MSI_AUTHORITY,
      "is not an `https` URL")
    val uris = Seq(abfsFile("data", "accta", "a.parquet"))
    NativeConfig.extractScanObjectStoreOptions(
      conf("http://user:authority-password@login.example/"),
      uris) match {
      case Left(reason) => reason should not include "authority-password"
      case Right(options) => fail(s"expected a fallback, got $options")
    }
    NativeConfig.extractScanObjectStoreOptions(conf("https://login.example/aad/"), uris) match {
      case Right(options) => options(Markers.RESOLUTION) shouldBe Markers.RESOLVED
      case Left(reason) => fail(s"expected native options, got a fallback: $reason")
    }
  }

  test("extractScanObjectStoreOptions - a failed ABFS resolution falls back to Spark") {
    assertFallsBack(
      abfsScanConf(Keys.AUTH_TYPE -> "NotAnAuthType"),
      "failed on the driver",
      "No enum constant")
  }

  test("extractScanObjectStoreOptions - hadoop-azure the driver cannot load falls back") {
    // Also covers a configuration that sets no fs.azure.* key: the handles load first.
    val hadoopConf = new Configuration()
    hadoopConf.setClassLoader(new FlippingLoader(getClass.getClassLoader))
    assertFallsBack(hadoopConf, "hadoop-azure is not on the driver classpath")
  }

  test("extractScanObjectStoreOptions - unconfigured and resolved ABFS stay native") {
    val uris = Seq(abfsFile("data", "accta", "a.parquet"))
    val hadoopConf = new Configuration()
    hadoopConf.set(COMET_LIBHDFS_SCHEMES_KEY, "hdfs,viewfs")
    NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris) shouldBe Right(
      Map(COMET_LIBHDFS_SCHEMES_KEY -> "hdfs,viewfs", Markers.RESOLUTION -> Markers.NONE))

    hadoopConf.set("fs.azure.account.key.accta.dfs.core.windows.net", "a2V5LWE=")
    val options = NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris).toOption.get
    options shouldBe NativeConfig.extractObjectStoreOptions(hadoopConf, uris.head)
    options(Markers.RESOLUTION) shouldBe Markers.RESOLVED
  }

  test("extractScanObjectStoreOptions - every supported OAuth and SAS mechanism stays native") {
    val handles = AbfsReflection.handles(getClass.getClassLoader).get
    val clientEndpoint = "https://login.microsoftonline.com/tenant/oauth2/token"
    val supported = Seq(
      "ClientCredsTokenProvider" -> Seq(
        Keys.AUTH_TYPE -> "OAuth",
        Keys.OAUTH_PROVIDER_TYPE -> Providers.CLIENT_CREDS,
        Keys.CLIENT_ENDPOINT -> clientEndpoint,
        Keys.CLIENT_ID -> "client-123",
        Keys.CLIENT_SECRET -> "client-secret-value"),
      "MsiTokenProvider" -> Seq(
        Keys.AUTH_TYPE -> "OAuth",
        Keys.OAUTH_PROVIDER_TYPE -> Providers.MSI,
        Keys.MSI_TENANT -> "tenant-abc",
        Keys.CLIENT_ID -> "client-123"))
    val needsNewerHadoop = Seq(
      "WorkloadIdentityTokenProvider" -> Seq(
        Keys.AUTH_TYPE -> "OAuth",
        Keys.OAUTH_PROVIDER_TYPE -> Providers.WORKLOAD_IDENTITY,
        Keys.MSI_TENANT -> "tenant-abc",
        Keys.CLIENT_ID -> "client-123"),
      "fixed SAS token" -> Seq(
        Keys.AUTH_TYPE -> "SAS",
        Keys.SAS_FIXED_TOKEN -> "sv=2020-08-04&sig=fixed-signature"))
    val cases = supported ++ (if (handles.hasFixedSasTokenProvider) needsNewerHadoop else Nil)
    val uris = Seq(abfsFile("data", "accta", "a.parquet"))
    cases.foreach { case (name, pairs) =>
      withClue(s"$name: ") {
        val hadoopConf = abfsScanConf(pairs: _*)
        NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris) match {
          case Right(options) => options(Markers.RESOLUTION) shouldBe Markers.RESOLVED
          case Left(reason) => fail(s"expected native options, got a fallback: $reason")
        }
      }
    }
  }

  test("extractScanObjectStoreOptions - non-abfs scans forward every scheme's options") {
    val hadoopConf = new Configuration()
    hadoopConf.set("fs.s3a.access.key", "s3-access-key")
    hadoopConf.set("fs.s3a.bucket.other.access.key", "other-access-key")
    hadoopConf.set("fs.gs.project.id", "gcp-project")
    hadoopConf.set(COMET_S3_COMPLIANT_SCHEMES_KEY, "blob")
    hadoopConf.set("fs.blob.bucket-a.endpoint", "https://a.example.internal")
    hadoopConf.set("fs.blob.bucket-b.endpoint", "https://b.example.internal")
    val uris = Seq(
      new URI("s3a://bucket/path/a.parquet"),
      new URI("s3a://other/path/b.parquet"),
      new URI("s3://bucket/path/c.parquet"),
      new URI("gs://bucket-g/path/d.parquet"),
      new URI("blob://bucket-a/path/e.parquet"),
      new URI("blob://bucket-b/path/f.parquet"))

    val result = NativeConfig.extractScanObjectStoreOptions(hadoopConf, uris)
    result shouldBe Right(NativeConfig.extractObjectStoreOptions(hadoopConf, uris))
    val opts = result.toOption.get
    assert(opts("fs.s3a.access.key") == "s3-access-key")
    assert(opts("fs.gs.project.id") == "gcp-project")
    // Each alias bucket keeps its own translated settings.
    assert(opts("fs.s3a.bucket.bucket-a.endpoint") == "https://a.example.internal", opts.toString)
    assert(opts("fs.s3a.bucket.bucket-b.endpoint") == "https://b.example.internal", opts.toString)
    // The first file's options alone would miss the other schemes.
    val firstFileOnly = NativeConfig.extractObjectStoreOptions(hadoopConf, uris.head)
    assert(!firstFileOnly.contains("fs.gs.project.id"), firstFileOnly.toString)
    NativeConfig.extractScanObjectStoreOptions(hadoopConf, Seq.empty) shouldBe Right(Map.empty)
  }
}
