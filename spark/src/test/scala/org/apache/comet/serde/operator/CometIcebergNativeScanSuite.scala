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

package org.apache.comet.serde.operator

import java.io.File
import java.lang.reflect.InvocationTargetException
import java.net.{URI, URL, URLClassLoader}
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path, RawLocalFileSystem}
import org.apache.iceberg.{DeleteFile, FileContent}
import org.apache.iceberg.expressions.{Expression, Expressions}
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.types.{ArrayType, DoubleType, FloatType, IntegerType, MapType, StringType, StructType}

import org.apache.comet.CometSparkSessionExtensions.isSpark40Plus
import org.apache.comet.iceberg.IcebergReflection

/** Unit tests for Iceberg native-scan serde helpers that do not require a Spark session. */
class CometIcebergNativeScanSuite extends AnyFunSuite with Matchers {

  private val refreshEndpoint =
    Map("client.refresh-credentials-endpoint" -> "/v1/credentials", "uri" -> "https://catalog")
  private val providerKey = CometIcebergNativeScan.IcebergCredentialProviderClassKey

  test("vended refresh endpoint selects the vended credential provider") {
    CometIcebergNativeScan
      .withVendedCredentialProvider(refreshEndpoint, providerAvailable = true)
      .get(providerKey) shouldBe Some(CometIcebergNativeScan.VendedCredentialProviderClass)
  }

  test("refresh-credentials-enabled set to true in any case selects the provider") {
    for (enabled <- Seq("true", "TRUE", "True")) {
      CometIcebergNativeScan
        .withVendedCredentialProvider(
          refreshEndpoint + ("client.refresh-credentials-enabled" -> enabled),
          providerAvailable = true)
        .get(providerKey) shouldBe Some(CometIcebergNativeScan.VendedCredentialProviderClass)
    }
  }

  test("an explicit credential provider, even an empty one, is kept") {
    for (explicit <- Seq("com.example.MyProvider", "")) {
      CometIcebergNativeScan
        .withVendedCredentialProvider(
          refreshEndpoint + (providerKey -> explicit),
          providerAvailable = true)
        .get(providerKey) shouldBe Some(explicit)
    }
  }

  test("no provider is selected without a usable refresh endpoint") {
    for (props <- Seq(
        Map.empty[String, String],
        Map("client.refresh-credentials-endpoint" -> " "),
        refreshEndpoint + ("client.refresh-credentials-enabled" -> "FALSE"),
        // Iceberg parses the flag with Boolean.parseBoolean, untrimmed, so these disable refresh.
        refreshEndpoint + ("client.refresh-credentials-enabled" -> " true "),
        refreshEndpoint + ("client.refresh-credentials-enabled" -> "yes"),
        refreshEndpoint + ("client.refresh-credentials-enabled" -> ""))) {
      withClue(props) {
        CometIcebergNativeScan
          .withVendedCredentialProvider(props, providerAvailable = true) shouldBe props
      }
    }
  }

  test("the public overload selects the provider this build ships") {
    // Spark 4.x builds ship the provider and the AWS SDK v2 it needs; Spark 3.x builds don't.
    val expected =
      if (isSpark40Plus) Some(CometIcebergNativeScan.VendedCredentialProviderClass) else None
    CometIcebergNativeScan.withVendedCredentialProvider(refreshEndpoint).get(providerKey) shouldBe
      expected
  }

  // The class loader layouts the driver-side check has to tell apart. Spark 3.x builds don't ship
  // the provider, so the check is false there whatever the loaders.
  private val sdkPackage = "software.amazon.awssdk."
  private def appLoader: ClassLoader = getClass.getClassLoader

  /** Sees everything the test JVM does except the AWS SDK, like Comet beside a user-jar SDK. */
  private def loaderWithoutSdk: ClassLoader = new ClassLoader(appLoader) {
    override def loadClass(name: String, resolve: Boolean): Class[_] =
      if (name.startsWith(sdkPackage)) throw new ClassNotFoundException(name)
      else super.loadClass(name, resolve)
  }

  private def jarOf(className: String): URL =
    // scalastyle:off classforname
    Class.forName(className, false, appLoader).getProtectionDomain.getCodeSource.getLocation
  // scalastyle:on classforname

  test("the provider is usable when Comet and Iceberg share one AWS SDK") {
    CometIcebergNativeScan.vendedCredentialProviderUsable(appLoader, appLoader) shouldBe
      isSpark40Plus
  }

  test("the provider is not usable when the only AWS SDK is on the user-jar loader") {
    // Iceberg on the context loader resolves the SDK, but Comet's loader can't, so the provider
    // would fail to initialize with NoClassDefFoundError.
    CometIcebergNativeScan.vendedCredentialProviderUsable(loaderWithoutSdk, appLoader) shouldBe
      false
  }

  test("the provider is not usable when Iceberg links against another copy of the AWS SDK") {
    // A loader with its own iceberg-aws and AWS SDK auth jars, and no parent to share them with,
    // as with spark.{driver,executor}.userClassPathFirst and the SDK on both class paths. Spark 3.x
    // test class paths need not carry those jars, and the check is false there anyway.
    assume(isSpark40Plus)
    val isolated = new URLClassLoader(
      Array(
        jarOf("org.apache.iceberg.aws.AwsClientProperties"),
        jarOf("software.amazon.awssdk.auth.credentials.AwsCredentialsProvider"),
        jarOf("software.amazon.awssdk.identity.spi.IdentityProvider")),
      null)
    try {
      CometIcebergNativeScan.vendedCredentialProviderUsable(appLoader, isolated) shouldBe false
    } finally {
      isolated.close()
    }
  }

  test("a refresh endpoint selects the provider only with a catalog uri") {
    // Iceberg's VendedCredentialsProvider rejects a missing uri even for an absolute endpoint.
    for (endpoint <- Seq("/v1/credentials", "https://catalog/v1/credentials")) {
      withClue(endpoint) {
        val props = Map("client.refresh-credentials-endpoint" -> endpoint)
        CometIcebergNativeScan
          .withVendedCredentialProvider(props, providerAvailable = true) shouldBe props
        CometIcebergNativeScan
          .withVendedCredentialProvider(props + ("uri" -> " "), providerAvailable = true)
          .get(providerKey) shouldBe None
        CometIcebergNativeScan
          .withVendedCredentialProvider(
            props + ("uri" -> "https://catalog"),
            providerAvailable = true)
          .get(providerKey) shouldBe Some(CometIcebergNativeScan.VendedCredentialProviderClass)
      }
    }
  }

  test("no provider is selected when the build lacks the provider class") {
    CometIcebergNativeScan
      .withVendedCredentialProvider(refreshEndpoint, providerAvailable = false) shouldBe
      refreshEndpoint
  }

  test("complex type null residuals are not serialized") {
    // Container predicates stay in the post-scan filter, not the native residual pool.
    for (dataType <- Seq(
        ArrayType(IntegerType),
        MapType(StringType, IntegerType),
        new StructType().add("value", IntegerType));
      predicate <- Seq(Expressions.isNull("value"), Expressions.notNull("value"))) {
      withClue(s"$dataType: $predicate") {
        CometIcebergNativeScan
          .icebergExprToProto(predicate, Seq(AttributeReference("value", dataType)()), Set.empty)
          .isEmpty shouldBe true
      }
    }
    CometIcebergNativeScan
      .icebergExprToProto(
        Expressions.notNull("value"),
        Seq(AttributeReference("value", IntegerType)()),
        Set.empty)
      .nonEmpty shouldBe true
  }

  /** The scan output the residual tests below convert against. */
  private val intColumn = Seq(AttributeReference("value", IntegerType)())

  private def serialize(residual: Any) =
    CometIcebergNativeScan.serializeResidual(residual, intColumn, Set.empty)

  private def causes(t: Throwable): Iterator[Throwable] =
    Iterator.iterate(t)(_.getCause).takeWhile(_ != null)

  /**
   * Shaped like an Iceberg `UnboundPredicate` as far as the residual converter is concerned -- it
   * dispatches on the class-name suffix -- but its accessor throws, the way reflection would
   * against an Iceberg whose expression API has moved. It must stay a named class: a local or
   * anonymous one gets a runtime name that no longer ends in `UnboundPredicate`.
   */
  class ThrowingUnboundPredicate {
    def op(): AnyRef = throw new IllegalStateException("residual op() blew up")
  }

  /** Same shape, but the accessor is not declared at all. */
  class AccessorlessUnboundPredicate

  // Serde keeps its two ways of not pushing a residual apart. A reflection failure fails the
  // query: serde runs after CometScanRule has committed the scan to native execution, so there
  // is no fallback left. A residual the converter declines on purpose is left to the post-scan
  // filter. These go through serializeResidual, so a swallowing catch in either it or the
  // converter underneath turns them red.
  test("a residual whose reflection fails is fatal, not a silent drop") {
    val thrown = intercept[RuntimeException](serialize(new ThrowingUnboundPredicate))
    thrown.getMessage should include("Iceberg reflection failure")
    causes(thrown).exists(_.getMessage == "residual op() blew up") shouldBe true
  }

  test("a residual whose accessor is missing is fatal, not a silent drop") {
    val thrown = intercept[RuntimeException](serialize(new AccessorlessUnboundPredicate))
    causes(thrown).exists(_.isInstanceOf[NoSuchMethodException]) shouldBe true
  }

  test("residuals the converter declines are still dropped rather than raised") {
    val declined = Seq(
      // No native predicate models NOT_IN.
      Expressions.notIn("value", Integer.valueOf(1), Integer.valueOf(2)),
      // Not a node type the converter maps.
      Expressions.alwaysTrue(),
      Expressions.alwaysFalse(),
      // Iceberg spells a nested field as a dotted path, which is never a scan output attribute.
      Expressions.equal("outer.value", Integer.valueOf(1)),
      // A conjunct that does not convert elides the whole residual.
      Expressions.and(
        Expressions.equal("value", Integer.valueOf(1)),
        Expressions.notIn("value", Integer.valueOf(2))))
    for (expr <- declined) {
      withClue(s"$expr: ") {
        serialize(expr).isEmpty shouldBe true
      }
    }
    // iceberg-rust cannot use these columns in the page index; the post-scan filter has them.
    CometIcebergNativeScan
      .serializeResidual(Expressions.equal("value", Integer.valueOf(1)), intColumn, Set("value"))
      .isEmpty shouldBe true
    // The same predicate converts when nothing declines it, so the cases above are not vacuous.
    serialize(Expressions.equal("value", Integer.valueOf(1))).nonEmpty shouldBe true
  }

  test("floating-point ranges and zero literals are not pushed") {
    val supported = Expressions.greaterThan("value", Integer.valueOf(5))
    for (dataType <- Seq(FloatType, DoubleType)) {
      val output = intColumn :+ AttributeReference("floating", dataType)()
      def convert(expr: Any) =
        CometIcebergNativeScan.serializeResidual(expr, output, Set.empty)
      def declined(predicate: Expression): Unit =
        withClue(s"$dataType: $predicate: ") {
          convert(predicate).isEmpty shouldBe true
          convert(Expressions.and(supported, predicate)).isEmpty shouldBe true
          convert(Expressions.and(predicate, supported)).isEmpty shouldBe true
          convert(Expressions.or(supported, predicate)).isEmpty shouldBe true
          convert(Expressions.not(predicate)).isEmpty shouldBe true
          convert(Expressions.not(Expressions.and(supported, predicate))).isEmpty shouldBe true
        }

      // The native reader orders floats differently from Spark: it separates the signed zeros
      // and sorts negative NaNs below every number. Range comparisons stay out for every literal.
      for (value <- Seq(-0.0, 0.0, 1.0, Double.NegativeInfinity, Double.PositiveInfinity);
        predicate <- Seq(
          Expressions.lessThan("floating", Double.box(value)),
          Expressions.lessThanOrEqual("floating", Double.box(value)),
          Expressions.greaterThan("floating", Double.box(value)),
          Expressions.greaterThanOrEqual("floating", Double.box(value)))) {
        declined(predicate)
      }
      // A zero literal is declined, including as any element of IN.
      for (value <- Seq(-0.0, 0.0);
        predicate <- Seq(
          Expressions.equal("floating", Double.box(value)),
          Expressions.notEqual("floating", Double.box(value)),
          Expressions.in("floating", Double.box(value), Double.box(2.0)),
          Expressions.in("floating", Double.box(2.0), Double.box(value)))) {
        declined(predicate)
      }
      // Other literals compare the same way in both, so != and IN are pushed in any position.
      for (value <- Seq(1.0, -1.0, Double.NegativeInfinity, Double.PositiveInfinity);
        predicate <- Seq(
          Expressions.notEqual("floating", Double.box(value)),
          Expressions.in("floating", Double.box(value), Double.box(2.0)))) {
        withClue(s"$dataType: $predicate: ") {
          convert(predicate).nonEmpty shouldBe true
          convert(Expressions.or(supported, predicate)).nonEmpty shouldBe true
          convert(Expressions.not(predicate)).nonEmpty shouldBe true
        }
      }
      // Equality under NOT still follows the nullable-column rule tested below.
      val eq = Expressions.equal("floating", Double.box(1.0))
      convert(eq).nonEmpty shouldBe true
      convert(Expressions.not(eq)).isEmpty shouldBe true
      for (predicate <- Seq(Expressions.isNull("floating"), Expressions.notNull("floating"))) {
        convert(predicate).nonEmpty shouldBe true
        convert(Expressions.not(predicate)).nonEmpty shouldBe true
      }
    }
  }

  test("NaN checks are not pushed") {
    // Spark's isnan(f), f = NaN and f != NaN reach the serde as IS_NAN and NOT_NAN.
    val supported = Expressions.greaterThan("value", Integer.valueOf(5))
    for (dataType <- Seq(FloatType, DoubleType);
      predicate <- Seq(Expressions.isNaN("floating"), Expressions.notNaN("floating"))) {
      val output = intColumn :+ AttributeReference("floating", dataType)()
      def convert(expr: Any) =
        CometIcebergNativeScan.serializeResidual(expr, output, Set.empty)
      withClue(s"$dataType: $predicate: ") {
        convert(predicate).isEmpty shouldBe true
        convert(Expressions.not(predicate)).isEmpty shouldBe true
        convert(Expressions.and(supported, predicate)).isEmpty shouldBe true
      }
    }
  }

  test("a FLOAT literal is pushed only when it narrows exactly to a nonzero float") {
    val output = Seq(AttributeReference("floating", FloatType)())
    def convert(value: AnyRef) =
      CometIcebergNativeScan.serializeResidual(
        Expressions.equal("floating", value),
        output,
        Set.empty)
    convert(Float.box(0.1f)).nonEmpty shouldBe true
    convert(Double.box(0.5)).nonEmpty shouldBe true
    // 0.1 is not a float, and 1e-50 narrows to 0.0f.
    convert(Double.box(0.1)).isEmpty shouldBe true
    convert(Double.box(1e-50)).isEmpty shouldBe true
  }

  test("NOT declines equality on a nullable column, which may be a null-safe comparison") {
    // Iceberg converts Spark's `value <=> 1` to `value = 1`. Negated, Spark keeps NULL rows that
    // the native reader's not-equal drops.
    val eq = Expressions.equal("value", Integer.valueOf(1))
    val lt = Expressions.lessThan("value", Integer.valueOf(5))
    serialize(eq).nonEmpty shouldBe true
    for (residual <- Seq(
        Expressions.not(eq),
        Expressions.not(Expressions.and(eq, lt)),
        Expressions.not(Expressions.or(lt, eq)))) {
      withClue(s"$residual: ") {
        serialize(residual).isEmpty shouldBe true
      }
    }
    serialize(Expressions.and(lt, Expressions.not(eq))).isEmpty shouldBe true
    // Spark's other comparisons are NULL for a NULL input, as in the native reader.
    serialize(Expressions.not(lt)).nonEmpty shouldBe true
    serialize(Expressions.notEqual("value", Integer.valueOf(1))).nonEmpty shouldBe true
    // A required column holds no NULLs.
    val required = Seq(AttributeReference("value", IntegerType, nullable = false)())
    CometIcebergNativeScan
      .serializeResidual(Expressions.not(eq), required, Set.empty)
      .nonEmpty shouldBe true
  }

  test("a NOT_NULL conjunct lets equality on the same column convert under NOT") {
    // A NULL value fails the AND in Spark and in the native reader alike, so the negated
    // equality only sees non-NULL values. Spark writes `b = false` as `b IS NOT NULL AND NOT b`.
    val eq = Expressions.equal("value", Integer.valueOf(1))
    val lt = Expressions.lessThan("value", Integer.valueOf(5))
    val notNull = Expressions.notNull("value")
    for (residual <- Seq(
        Expressions.and(notNull, Expressions.not(eq)),
        Expressions.and(Expressions.and(lt, notNull), Expressions.not(eq)),
        Expressions.and(Expressions.and(lt, Expressions.not(eq)), notNull),
        Expressions.and(notNull, Expressions.or(lt, Expressions.not(eq))),
        Expressions.not(Expressions.and(notNull, eq)),
        // A chain below OR or NOT collects its own checks and keeps the enclosing chain's.
        Expressions.and(lt, Expressions.or(lt, Expressions.and(notNull, Expressions.not(eq)))),
        Expressions.and(lt, Expressions.not(Expressions.and(notNull, eq))),
        Expressions.and(notNull, Expressions.or(lt, Expressions.and(lt, Expressions.not(eq)))))) {
      withClue(s"$residual: ") {
        serialize(residual).nonEmpty shouldBe true
      }
    }
    // The check must be a conjunct of an AND that encloses the equality.
    val twoColumns = intColumn :+ AttributeReference("other", IntegerType)()
    for (residual <- Seq(
        Expressions.or(notNull, Expressions.not(eq)),
        Expressions.and(Expressions.or(notNull, lt), Expressions.not(eq)),
        Expressions.and(Expressions.not(notNull), Expressions.not(eq)),
        Expressions.and(Expressions.notNull("other"), Expressions.not(eq)))) {
      withClue(s"$residual: ") {
        CometIcebergNativeScan
          .serializeResidual(residual, twoColumns, Set.empty)
          .isEmpty shouldBe true
      }
    }
  }

  /**
   * A null check on `value` that counts how often the converter reads its operation. Like
   * [[ThrowingUnboundPredicate]], it has to stay a named class.
   */
  class CountingUnboundPredicate(reads: AtomicInteger) extends Expression {
    override def op(): Expression.Operation = {
      reads.incrementAndGet()
      Expression.Operation.NOT_NULL
    }
    def term(): AnyRef = Expressions.ref[Integer]("value")
  }

  test("an AND chain reads two operations per conjunct") {
    // Iceberg ANDs a scan's filters left to right, and the driver converts the residual of every
    // file task. Collecting the NOT_NULL columns again at each AND of the chain would read the
    // conjuncts a quadratic number of times.
    val reads = new AtomicInteger()
    val conjuncts = Seq.fill[Expression](64)(new CountingUnboundPredicate(reads))
    serialize(conjuncts.reduceLeft((l, r) => Expressions.and(l, r))).nonEmpty shouldBe true
    // Once to collect the chain's NOT_NULL columns and once to convert the conjunct.
    reads.get() shouldBe 2 * conjuncts.size
  }

  test("a transform residual is declined rather than read as its source column") {
    // UnboundTransform answers ref() with the source column, so converting the term like a bare
    // reference would push bucket(4, value) = 1 as value = 1 and drop matching rows.
    // CometScanRule declines a non-identity transform during planning, but only when the
    // residual is a bare predicate, so a nested one has to be declined here. The end-to-end
    // wrong answer is pinned in CometIcebergResidualPushdownSuite.
    val bucketed =
      Expressions.equal(Expressions.bucket[Integer]("value", 4), Integer.valueOf(1))
    serialize(bucketed).isEmpty shouldBe true
    val nested = Expressions.and(bucketed, Expressions.equal("value", Integer.valueOf(1)))
    serialize(nested).isEmpty shouldBe true
  }

  private def translate(
      props: Map[String, String],
      targetBucket: Option[String]): Map[String, String] =
    CometIcebergNativeScan.hadoopToIcebergS3Properties(props, targetBucket)

  /** Every `fs.s3a.*` suffix the translator maps, paired with its global iceberg `s3.*` key. */
  private val suffixToIcebergKey = Seq(
    "access.key" -> "s3.access-key-id",
    "secret.key" -> "s3.secret-access-key",
    "session.token" -> "s3.session-token",
    "endpoint" -> "s3.endpoint",
    "path.style.access" -> "s3.path-style-access",
    "endpoint.region" -> "s3.region")

  test("full fs.s3a.* suffix mapping to global s3.* keys") {
    // Mappings are per-key independent (no cross-key interaction), so this table-driven case also
    // covers the "several global fs.s3a.* keys at once" scenario.
    suffixToIcebergKey.foreach { case (hadoopSuffix, icebergKey) =>
      val out = translate(Map(s"fs.s3a.$hadoopSuffix" -> "v"), None)
      out should contain(icebergKey -> "v")
      // The Hadoop key itself is never passed through untranslated.
      out.keys should not contain s"fs.s3a.$hadoopSuffix"
    }
  }

  test("target bucket per-bucket keys are promoted to global s3.*") {
    val props = suffixToIcebergKey.map { case (suffix, _) =>
      s"fs.s3a.bucket.target.$suffix" -> s"value-$suffix"
    }.toMap

    val out = translate(props, Some("target"))

    suffixToIcebergKey.foreach { case (suffix, icebergKey) =>
      out(icebergKey) shouldBe s"value-$suffix"
    }
    // Per-bucket keys are never emitted in s3.bucket.* form (the pinned parser ignores those).
    out.keys.foreach(k => k should not startWith "s3.bucket.")
  }

  test("target bucket keys coexist with a different non-target bucket") {
    val props = Map(
      "fs.s3a.bucket.target.endpoint" -> "https://target.example.com",
      "fs.s3a.bucket.target.access.key" -> "AKIA-target",
      "fs.s3a.bucket.other.endpoint" -> "https://other.example.com",
      "fs.s3a.bucket.other.access.key" -> "AKIA-other")

    val out = translate(props, Some("target"))

    out("s3.endpoint") shouldBe "https://target.example.com"
    out("s3.access-key-id") shouldBe "AKIA-target"
    // The non-target bucket contributes nothing: not promoted, not leaked into the global keys.
    out.values.toSet should not contain "https://other.example.com"
    out.values.toSet should not contain "AKIA-other"
    out.keys.size shouldBe 2
  }

  test("target bucket per-bucket value overrides a conflicting global value") {
    // targetBucketGlobals is merged last, so the per-bucket endpoint wins over the global one.
    val props = Map(
      "fs.s3a.endpoint" -> "https://global.example.com",
      "fs.s3a.access.key" -> "AKIA-global",
      "fs.s3a.bucket.target.endpoint" -> "https://target.example.com")

    val out = translate(props, Some("target"))

    out("s3.endpoint") shouldBe "https://target.example.com"
    // A global key with no per-bucket override survives.
    out("s3.access-key-id") shouldBe "AKIA-global"
  }

  test("dotted target bucket names survive (prefix match, not split)") {
    val props = Map(
      "fs.s3a.bucket.my.bucket.name.endpoint" -> "https://dotted.example.com",
      "fs.s3a.bucket.my.bucket.name.access.key" -> "AKIA-dotted",
      "fs.s3a.bucket.my.bucket.name.secret.key" -> "secret-dotted")

    val out = translate(props, Some("my.bucket.name"))

    out("s3.endpoint") shouldBe "https://dotted.example.com"
    out("s3.access-key-id") shouldBe "AKIA-dotted"
    out("s3.secret-access-key") shouldBe "secret-dotted"
  }

  test("keys already in iceberg s3.* form pass through; unrelated keys are ignored") {
    val props = Map(
      "s3.endpoint" -> "https://passthrough.example.com",
      "s3.access-key-id" -> "AKIA-passthrough",
      "fs.gs.project.id" -> "gcp-project",
      "fs.azure.account.key.acct.blob.core.windows.net" -> "azure-key",
      "spark.sql.shuffle.partitions" -> "200")

    translate(props, Some("target")) shouldBe Map(
      "s3.endpoint" -> "https://passthrough.example.com",
      "s3.access-key-id" -> "AKIA-passthrough")
  }

  test("no target bucket means no per-bucket promotion") {
    // Required-parameter contract: with None, per-bucket keys drop, only global keys survive.
    val props = Map(
      "fs.s3a.bucket.some.endpoint" -> "https://some.example.com",
      "fs.s3a.endpoint" -> "https://global.example.com")

    val out = translate(props, None)

    out("s3.endpoint") shouldBe "https://global.example.com"
    out.values.toSet should not contain "https://some.example.com"
  }

  test("HDFS nameservices are declared from the Hadoop configuration") {
    val conf = new Configuration(false)
    conf.set("dfs.ha.namenodes.ns1", "nn2, nn1")
    conf.set("dfs.namenode.rpc-address.ns1.nn1", "host1:8020")
    conf.set("dfs.namenode.rpc-address.ns1.nn2", "host2:8020")
    // A NameNode without a port cannot be dialed, so ns2 is not declared.
    conf.set("dfs.ha.namenodes.ns2", "nn1")
    conf.set("dfs.namenode.rpc-address.ns2.nn1", "host3")
    val authorities = Set("ns1", "ns2", "ns3", "host4:8020")

    val properties = CometIcebergNativeScan.hadoopToIcebergHdfsProperties(conf, authorities)

    // NameNodes keep their declaration order, an authority with a port needs no declaration, and
    // one the configuration knows nothing of is a host on the default port.
    properties shouldBe Map(
      "hdfs.name-node.ns1" -> "host2:8020,host1:8020",
      "hdfs.name-node.ns3" -> "ns3:8020")
    CometIcebergNativeScan.undeclaredHdfsNameservice(authorities, properties) shouldBe Some("ns2")
    // A catalog's own declaration counts in either form.
    val catalog = Map("hdfs.name-node.ns2" -> "host3:8020", "hadoop.dfs.ha.namenodes.ns3" -> "a")
    CometIcebergNativeScan.undeclaredHdfsNameservice(
      authorities,
      properties ++ catalog) shouldBe None
  }

  test("HDFS authorities with a port need no declaration, IPv6 literals included") {
    val conf = new Configuration(false)
    conf.set("dfs.ha.namenodes.ns1", "nn1")
    conf.set("dfs.namenode.rpc-address.ns1.nn1", "[::1]:8020")
    val authorities = Set("[::1]:8020", "[2001:db8::1]:9000", "[::1]", "ns1")

    val properties = CometIcebergNativeScan.hadoopToIcebergHdfsProperties(conf, authorities)

    // The colons inside the brackets are not a port separator: a bracketed rpc-address keeps
    // its port, and a bracketed literal without one is a portless host, so it gets the default
    // port like any other undeclared host.
    properties shouldBe Map(
      "hdfs.name-node.ns1" -> "[::1]:8020",
      "hdfs.name-node.[::1]" -> "[::1]:8020")
    CometIcebergNativeScan.undeclaredHdfsNameservice(authorities, properties) shouldBe None
  }

  test("an undeclared portless HDFS host is declared on Hadoop's default NameNode port") {
    val conf = new Configuration(false)
    conf.set("dfs.nameservices", "ns1")
    val authorities = Set("nn.example.com", "ns1")

    val properties = CometIcebergNativeScan.hadoopToIcebergHdfsProperties(conf, authorities)

    // What DFSUtilClient.getNNAddress does for the JVM client: a host without a port is dialed on
    // 8020. A name in dfs.nameservices is logical to Hadoop too; without NameNodes it stays
    // undeclared rather than becoming a host.
    properties shouldBe Map("hdfs.name-node.nn.example.com" -> "nn.example.com:8020")
    CometIcebergNativeScan.undeclaredHdfsNameservice(authorities, properties) shouldBe Some("ns1")
  }

  test("HDFS client settings the session sets are forwarded under hadoop.") {
    val conf = new Configuration(false)
    conf.set("dfs.client.use.datanode.hostname", "true")
    conf.set("dfs.client.socket-timeout", "30000")
    // Hadoop's own default is not a setting: forwarded, it would override the executors' XML.
    conf.set("dfs.client.failover.max.attempts", "15", "hdfs-default.xml")
    // What the client does not read, or must not be given, stays behind.
    conf.set("dfs.client.read.shortcircuit", "true")
    conf.set("dfs.data.transfer.protection", "privacy")
    conf.set("dfs.client.failover.random.order.ns1", "true")

    CometIcebergNativeScan.hadoopToIcebergHdfsProperties(conf, Set("nn1:8020")) shouldBe Map(
      "hadoop.dfs.client.use.datanode.hostname" -> "true",
      "hadoop.dfs.client.socket-timeout" -> "30000")
    // A scan with no HDFS files needs none of it.
    CometIcebergNativeScan.hadoopToIcebergHdfsProperties(conf, Set.empty) shouldBe Map.empty
  }

  test("the encryption-zone probe lists each parent directory once and keeps the listing") {
    val root = Files.createTempDirectory("comet_ez_probe").toFile
    def dir(relative: String): String = {
      val dir = new File(root, relative)
      assert(dir.mkdirs())
      s"${CountingHdfsFileSystem.PREFIX}${dir.getAbsolutePath}"
    }
    val dirs = (1 to 3).map(i => dir(s"data/p=$i")).toSet
    val conf = new Configuration(false)
    conf.set("fs.hdfs.impl", classOf[CountingHdfsFileSystem].getName)
    conf.set("fs.hdfs.impl.disable.cache", "true")
    // A configured key provider makes the probe run; the local filesystem has no zones.
    conf.set("hadoop.security.key.provider.path", "kms://http@kms.example.com:9600/kms")
    CountingHdfsFileSystem.reset()

    CometIcebergNativeScan.hdfsEncryptionZoneFallback(conf, dirs) shouldBe None
    // The three partition directories share a parent: one listing, no per-directory status.
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 1
    CountingHdfsFileSystem.getFileStatusCalls.get() shouldBe 0

    CometIcebergNativeScan.hdfsEncryptionZoneFallback(conf, dirs) shouldBe None
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 1

    // A directory the kept listing does not have, a new partition, lists its parent again.
    CometIcebergNativeScan.hdfsEncryptionZoneFallback(conf, dirs + dir("data/p=4")) shouldBe None
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 2

    // An expired listing is taken again: after the TTL when one is set, after an hour otherwise.
    // A listing carries the clock it was taken with, so the second clock counts from the first.
    val later = System.currentTimeMillis() + 61 * 1000
    CometIcebergNativeScan.hdfsEncryptionZoneFallback(
      conf,
      dirs,
      ttlSeconds = 60,
      nowMillis = later) shouldBe None
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 3
    CometIcebergNativeScan.hdfsEncryptionZoneFallback(
      conf,
      dirs,
      nowMillis = later + 3601 * 1000) shouldBe None
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 4

    // Another table at the same directories, say one re-created after a purge, has its own
    // listing.
    CometIcebergNativeScan.hdfsEncryptionZoneFallback(
      conf,
      dirs,
      tableUuid = Some("re-created")) shouldBe None
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 5
    CometIcebergNativeScan.hdfsEncryptionZoneFallback(
      conf,
      dirs,
      tableUuid = Some("re-created")) shouldBe None
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 5

    // More entries than the budget: the scan is declined once that many are listed, the parents
    // listed whole are kept, and the next scan continues from them.
    val spread = (1 to 3).map(i => dir(s"spread/t=$i/p=1")).toSet
    CountingHdfsFileSystem.reset()
    val declined =
      CometIcebergNativeScan.hdfsEncryptionZoneFallback(conf, spread, maxEntries = 2)
    assert(declined.exists(_.contains("2 directory entries")), declined)
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 2
    CometIcebergNativeScan.hdfsEncryptionZoneFallback(conf, spread, maxEntries = 2) shouldBe None
    CountingHdfsFileSystem.listStatusCalls.get() shouldBe 3

    // A directory at the filesystem root has no parent to list.
    CometIcebergNativeScan.hdfsEncryptionZoneFallback(
      conf,
      Set(s"${CountingHdfsFileSystem.PREFIX}/")) shouldBe None
  }

  test("the encryption-zone probe lists a parent of many partitions once, in linear time") {
    val conf = new Configuration(false)
    conf.set("fs.hdfs.impl", classOf[CountingHdfsFileSystem].getName)
    conf.set("fs.hdfs.impl.disable.cache", "true")
    conf.set("hadoop.security.key.provider.path", "kms://http@kms.example.com:9600/kms")
    val prefix = CountingHdfsFileSystem.PREFIX
    def partitions(parent: String): Set[String] =
      (1 to 50000).map(i => s"$prefix/$parent/p=$i").toSet
    // Listings of these parents are made up, not read from disk.
    CountingHdfsFileSystem.synthetic = Map(s"$prefix/wide" -> 50000, s"$prefix/wider" -> 50000)
    CountingHdfsFileSystem.reset()
    try {
      val wide = partitions("wide")
      val keptBefore = CometIcebergNativeScan.keptEncryptionZoneEntries
      val started = System.nanoTime()
      CometIcebergNativeScan.hdfsEncryptionZoneFallback(
        conf,
        wide,
        tableUuid = Some("wide")) shouldBe None
      val elapsedMillis = (System.nanoTime() - started) / 1000000
      // One listing, no per-directory status, and nothing quadratic in the partitions: a lookup
      // that scanned the listing per directory took minutes here.
      CountingHdfsFileSystem.listStatusCalls.get() shouldBe 1
      CountingHdfsFileSystem.getFileStatusCalls.get() shouldBe 0
      assert(elapsedMillis < 10000, s"the probe took $elapsedMillis ms over 50000 partitions")
      CometIcebergNativeScan.keptEncryptionZoneEntries - keptBefore shouldBe 50000

      // The budget counts entries, not listings: a parent beyond it is declined and not kept.
      val declined = CometIcebergNativeScan.hdfsEncryptionZoneFallback(
        conf,
        wide,
        tableUuid = Some("over-budget"),
        maxEntries = 10)
      assert(declined.exists(_.contains("10 directory entries")), declined)
      CountingHdfsFileSystem.listStatusCalls.get() shouldBe 2
      CometIcebergNativeScan.keptEncryptionZoneEntries - keptBefore shouldBe 50000

      // What is kept is bounded in entries too, the least recently used parents leaving first:
      // the first table's listing goes, and its next scan lists again.
      CometIcebergNativeScan.hdfsEncryptionZoneFallback(
        conf,
        partitions("wider"),
        tableUuid = Some("wider"),
        maxKeptEntries = 60000) shouldBe None
      assert(CometIcebergNativeScan.keptEncryptionZoneEntries <= 60000)
      CometIcebergNativeScan.hdfsEncryptionZoneFallback(
        conf,
        wide,
        tableUuid = Some("wide")) shouldBe None
      CountingHdfsFileSystem.listStatusCalls.get() shouldBe 4
    } finally {
      CountingHdfsFileSystem.synthetic = Map.empty
    }
  }

  private def keyMetadataMethod(clazz: Class[_]) = clazz.getMethod("keyMetadata")

  private def serializeDeleteFileWithPath(file: AnyRef) =
    CometIcebergNativeScan.serializeDeleteFile(
      file,
      file.getClass,
      file.getClass,
      keyMetadataMethod(file.getClass))

  private def serializeDeleteFile(file: AnyRef) = serializeDeleteFileWithPath(file)._2

  test("required Iceberg delete-file accessors are present") {
    Seq("content", "specId", "equalityFieldIds").foreach { accessor =>
      IcebergReflection.findMethod(classOf[DeleteFile], accessor).isDefined shouldBe true
    }
  }

  test("Iceberg delete content names match native serde literals") {
    FileContent.POSITION_DELETES.toString shouldBe IcebergReflection.ContentTypes.POSITION_DELETES
    FileContent.EQUALITY_DELETES.toString shouldBe IcebergReflection.ContentTypes.EQUALITY_DELETES
  }

  test("position-delete file with null equality ids serializes without equality ids") {
    val (path, proto) = serializeDeleteFileWithPath(new PositionDeleteFile)
    // The path ships apart from the message, which sets its pool index per partition.
    path shouldBe "s3://bucket/pos-delete.parquet"
    proto.getContentType shouldBe "POSITION_DELETES"
    proto.getPartitionSpecId shouldBe 7
    proto.getEqualityIdsCount shouldBe 0
  }

  test("equality-delete file serializes declared equality ids") {
    val proto = serializeDeleteFile(new EqualityDeleteFile)
    proto.getContentType shouldBe "EQUALITY_DELETES"
    proto.getEqualityIdsCount shouldBe 2
    proto.getEqualityIds(0) shouldBe 3
    proto.getEqualityIds(1) shouldBe 5
  }

  test("equality-delete file with null equality ids is fatal") {
    val ex =
      intercept[IllegalStateException](serializeDeleteFile(new EqualityDeleteFileWithNullIds))
    ex.getMessage shouldBe
      "Iceberg equality delete file 's3://bucket/eq-null-ids.parquet' has no equality field IDs"
  }

  test("equality-delete file with empty equality ids is fatal") {
    val ex =
      intercept[IllegalStateException](serializeDeleteFile(new EqualityDeleteFileWithEmptyIds))
    ex.getMessage shouldBe
      "Iceberg equality delete file 's3://bucket/eq-empty-ids.parquet' has no equality field IDs"
  }

  test("content invocation failure propagates instead of defaulting to position deletes") {
    val ex =
      intercept[InvocationTargetException](serializeDeleteFile(new ThrowingContentDeleteFile))
    ex.getCause.getMessage shouldBe "content boom"
  }

  test("spec id invocation failure propagates instead of defaulting to zero") {
    val ex =
      intercept[InvocationTargetException](serializeDeleteFile(new ThrowingSpecIdDeleteFile))
    ex.getCause.getMessage shouldBe "spec boom"
  }

  test("equality-id invocation failure propagates instead of dropping ids") {
    val ex =
      intercept[InvocationTargetException](serializeDeleteFile(new ThrowingEqualityIdsDeleteFile))
    ex.getCause.getMessage shouldBe "ids boom"
  }

  test("missing content accessor is fatal") {
    assertThrows[NoSuchMethodException](serializeDeleteFile(new NoContentAccessorDeleteFile))
  }

  test("missing equality-id accessor is fatal") {
    assertThrows[NoSuchMethodException](serializeDeleteFile(new NoEqualityIdsAccessorDeleteFile))
  }

  test("missing delete-file path accessor is fatal") {
    val ex = intercept[RuntimeException](serializeDeleteFile(new NoPathAccessorDeleteFile))
    ex.getMessage should include("Neither location() nor path() is declared")
  }

  private abstract class BaseDeleteFile {
    def location(): String
    def format(): String = "PARQUET"
    def recordCount(): java.lang.Long = java.lang.Long.valueOf(1L)
    def keyMetadata(): java.nio.ByteBuffer = null
  }

  private class PositionDeleteFile extends BaseDeleteFile {
    override def location(): String = "s3://bucket/pos-delete.parquet"
    def content(): String = "POSITION_DELETES"
    def specId(): Int = 7
    def equalityFieldIds(): java.util.List[Integer] = null
  }

  private class EqualityDeleteFile extends BaseDeleteFile {
    override def location(): String = "s3://bucket/eq-delete.parquet"
    def content(): String = "EQUALITY_DELETES"
    def specId(): Int = 0
    def equalityFieldIds(): java.util.List[Integer] =
      java.util.List.of(Integer.valueOf(3), Integer.valueOf(5))
  }

  private class EqualityDeleteFileWithNullIds extends BaseDeleteFile {
    override def location(): String = "s3://bucket/eq-null-ids.parquet"
    def content(): String = "EQUALITY_DELETES"
    def specId(): Int = 0
    def equalityFieldIds(): java.util.List[Integer] = null
  }

  private class EqualityDeleteFileWithEmptyIds extends BaseDeleteFile {
    override def location(): String = "s3://bucket/eq-empty-ids.parquet"
    def content(): String = "EQUALITY_DELETES"
    def specId(): Int = 0
    def equalityFieldIds(): java.util.List[Integer] = java.util.List.of[Integer]()
  }

  private class ThrowingContentDeleteFile extends BaseDeleteFile {
    override def location(): String = "s3://bucket/d.parquet"
    def content(): String = throw new RuntimeException("content boom")
    def specId(): Int = 0
    def equalityFieldIds(): java.util.List[Integer] = null
  }

  private class ThrowingSpecIdDeleteFile extends BaseDeleteFile {
    override def location(): String = "s3://bucket/d.parquet"
    def content(): String = "POSITION_DELETES"
    def specId(): Int = throw new RuntimeException("spec boom")
    def equalityFieldIds(): java.util.List[Integer] = null
  }

  private class ThrowingEqualityIdsDeleteFile extends BaseDeleteFile {
    override def location(): String = "s3://bucket/d.parquet"
    def content(): String = "EQUALITY_DELETES"
    def specId(): Int = 0
    def equalityFieldIds(): java.util.List[Integer] = throw new RuntimeException("ids boom")
  }

  private class NoContentAccessorDeleteFile extends BaseDeleteFile {
    override def location(): String = "s3://bucket/d.parquet"
    def specId(): Int = 0
    def equalityFieldIds(): java.util.List[Integer] = null
  }

  private class NoEqualityIdsAccessorDeleteFile extends BaseDeleteFile {
    override def location(): String = "s3://bucket/d.parquet"
    def content(): String = "EQUALITY_DELETES"
    def specId(): Int = 0
  }

  private class NoPathAccessorDeleteFile {
    def keyMetadata(): java.nio.ByteBuffer = null
  }
}

/**
 * A local-disk `hdfs://` filesystem that counts the NameNode calls the planner would make. The
 * local `listStatus` stats each child itself, which a NameNode listing does not, so those inner
 * calls are not counted.
 */
class CountingHdfsFileSystem extends RawLocalFileSystem {
  RawLocalFileSystem.useStatIfAvailable()
  private var listing = false
  override def getScheme: String = "hdfs"
  override def getUri: URI = URI.create(CountingHdfsFileSystem.PREFIX)
  override def listStatus(path: Path): Array[FileStatus] = {
    CountingHdfsFileSystem.listStatusCalls.incrementAndGet()
    CountingHdfsFileSystem.synthetic.get(path.toString) match {
      case Some(children) =>
        Array.tabulate(children)(i =>
          new FileStatus(0, true, 0, 0, 0, new Path(path, s"p=${i + 1}")))
      case None =>
        listing = true
        try super.listStatus(path)
        finally listing = false
    }
  }
  override def getFileStatus(path: Path): FileStatus = {
    if (!listing) CountingHdfsFileSystem.getFileStatusCalls.incrementAndGet()
    super.getFileStatus(path)
  }
}

object CountingHdfsFileSystem {
  val PREFIX = "hdfs://counting"
  val listStatusCalls = new AtomicInteger()
  val getFileStatusCalls = new AtomicInteger()

  /** Parents whose listing is made up of that many `p=<i>` directories, by path. */
  @volatile var synthetic: Map[String, Int] = Map.empty
  def reset(): Unit = {
    listStatusCalls.set(0)
    getFileStatusCalls.set(0)
  }
}
