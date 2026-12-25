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

package org.apache.comet.iceberg

import java.lang.reflect.Modifier
import java.util.Collections

import scala.jdk.CollectionConverters._

import org.scalatest.funsuite.AnyFunSuite

import org.apache.iceberg.BaseMetastoreTableOperations
import org.apache.iceberg.BaseTable
import org.apache.iceberg.DataFiles
import org.apache.iceberg.LocationProviders
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.PartitionSpecParser
import org.apache.iceberg.Schema
import org.apache.iceberg.TableMetadata
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.io.LocationProvider
import org.apache.iceberg.types.Types

class IcebergReflectionSuite extends AnyFunSuite {

  /** Mimics HiveTableOperations/GlueTableOperations which inherit current(). */
  class StubTableOperations extends BaseMetastoreTableOperations {
    override protected def tableName(): String = "test"
    override def refresh(): TableMetadata = null
    override def io(): FileIO = null
  }

  test("getTableMetadata succeeds when operations class inherits current()") {
    val ops = new StubTableOperations()
    val schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()))
    val expectedMetadata = TableMetadata.newTableMetadata(
      schema,
      PartitionSpec.unpartitioned(),
      "file:///tmp/test-table",
      Collections.emptyMap[String, String]())
    val metadataField = classOf[BaseMetastoreTableOperations]
      .getDeclaredField("currentMetadata")
    metadataField.setAccessible(true)
    metadataField.set(ops, expectedMetadata)
    // current() checks shouldRefresh (default true) and calls refresh() instead of
    // returning currentMetadata. Set to false so current() returns our stubbed metadata.
    val refreshField = classOf[BaseMetastoreTableOperations]
      .getDeclaredField("shouldRefresh")
    refreshField.setAccessible(true)
    refreshField.set(ops, false)

    val table = new BaseTable(ops, "test-table")
    val metadata = IcebergReflection.getTableMetadata(table)
    assert(metadata.isDefined)
    assert(metadata.get.isInstanceOf[TableMetadata])
    val extracted = extractScanMetadata(new MetadataScan(table, schema)).get
    assert(extracted.nameMapping.isEmpty)
    assert(extracted.fullTaskSchema.isDefined)
    assert(extracted.prunedTaskSchema.isDefined)
  }

  private val scanSchema =
    new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()))

  private def extractScanMetadata(scan: MetadataScan): Option[CometIcebergNativeScanMetadata] =
    CometIcebergNativeScanMetadata.extract(
      scan,
      "file:///tmp/test-table/metadata.json",
      Map.empty,
      Collections.emptyList[AnyRef](),
      Set.empty)

  test("scan metadata preserves name mapping when present and None when absent") {
    val mapping = """[{"field-id":1,"names":["id","old_id"]}]"""
    for (expected <- Seq(None, Some(mapping))) {
      val properties = new java.util.HashMap[String, String]()
      expected.foreach(properties.put("schema.name-mapping.default", _))
      val table = new MetadataTable(scanSchema, new PropertiesMetadata(() => properties))
      val metadata = extractScanMetadata(new MetadataScan(table, scanSchema)).get
      assert(metadata.nameMapping == expected)
      assert(metadata.fullTaskSchema.isDefined)
      assert(metadata.prunedTaskSchema.isDefined)
      assert(metadata.globalFieldIdMapping == Map("id" -> 1))
    }
  }

  test("scan metadata declines when the properties accessor throws") {
    val metadata =
      new PropertiesMetadata(() => throw new IllegalStateException("properties failed"))
    val table = new MetadataTable(scanSchema, metadata)
    assert(extractScanMetadata(new MetadataScan(table, scanSchema)).isEmpty)
  }

  test("scan metadata declines when the properties accessor is missing") {
    val table = new MetadataTable(scanSchema, new Object)
    assert(extractScanMetadata(new MetadataScan(table, scanSchema)).isEmpty)
  }

  test("scan metadata declines when the properties accessor returns null") {
    val table = new MetadataTable(scanSchema, new PropertiesMetadata(() => null))
    assert(extractScanMetadata(new MetadataScan(table, scanSchema)).isEmpty)
  }

  // Only the metadata's properties accessor varies. Every case has a valid scan/table schema,
  // schema history and operations.current(), so other reflection failures cannot mask the bug.
  class MetadataScan(scanTable: AnyRef, scanSchema: Schema) {
    def table(): AnyRef = scanTable
    def projection(): Schema = scanSchema
  }

  class MetadataTable(tableSchema: Schema, metadata: AnyRef) {
    def schema(): Schema = tableSchema
    def schemas(): java.util.Map[Integer, Schema] =
      Collections.singletonMap(Integer.valueOf(0), tableSchema)
    def operations(): MetadataOperations = new MetadataOperations(metadata)
    def name(): String = "test-table"
  }

  class MetadataOperations(metadata: AnyRef) {
    def current(): AnyRef = metadata
  }

  class PropertiesMetadata(read: () => java.util.Map[String, String]) {
    def properties(): java.util.Map[String, String] = read()
  }

  test("findMethod resolves a method once and returns the cached instance") {
    val first = IcebergReflection.findMethod(classOf[Schema], "columns")
    val second = IcebergReflection.findMethod(classOf[Schema], "columns")
    assert(first.isDefined)
    assert(first.get.getName == "columns")
    // Class.getMethod hands back a fresh copy per call; the cache must not.
    assert(first.get eq second.get)
  }

  test("an absent method is a cached miss, and getMethod still throws for it") {
    assert(IcebergReflection.findMethod(classOf[Schema], "noSuchAccessor").isEmpty)
    assert(IcebergReflection.findMethod(classOf[Schema], "noSuchAccessor").isEmpty)
    assertThrows[NoSuchMethodException] {
      IcebergReflection.getMethod(classOf[Schema], "noSuchAccessor")
    }
  }

  test("findMethod distinguishes overloads by parameter type") {
    val byId = IcebergReflection.findMethod(classOf[Schema], "findField", classOf[Int])
    val byName = IcebergReflection.findMethod(classOf[Schema], "findField", classOf[String])
    assert(byId.isDefined && byName.isDefined)
    assert(byId.get ne byName.get)

    val schema = new Schema(Types.NestedField.required(7, "id", Types.IntegerType.get()))
    val fieldById = byId.get.invoke(schema, Integer.valueOf(7)).asInstanceOf[Types.NestedField]
    val fieldByName = byName.get.invoke(schema, "id").asInstanceOf[Types.NestedField]
    assert(fieldById.name() == "id")
    assert(fieldByName.fieldId() == 7)
  }

  test("findMethodInHierarchy finds an inherited method and caches it") {
    val first = IcebergReflection.findMethodInHierarchy(classOf[StubTableOperations], "current")
    val second = IcebergReflection.findMethodInHierarchy(classOf[StubTableOperations], "current")
    assert(first.isDefined)
    // current() is declared on BaseMetastoreTableOperations, not on the stub itself.
    assert(first.get.getDeclaringClass == classOf[BaseMetastoreTableOperations])
    assert(first.get eq second.get)
    assert(IcebergReflection.findMethodInHierarchy(classOf[StubTableOperations], "nope").isEmpty)
  }

  test("extractFileLocation reads location() when the class has one") {
    val file = new LocationFile("s3://bucket/data/f.parquet")
    assert(
      IcebergReflection.extractFileLocation(classOf[LocationFile], file) ==
        Some("s3://bucket/data/f.parquet"))
  }

  test("extractFileLocation falls back to path() on Iceberg versions without location()") {
    val file = new PathOnlyFile("s3://bucket/data/f.parquet")
    // Called twice: the second call reads the cached "location() is absent" answer.
    assert(
      IcebergReflection.extractFileLocation(classOf[PathOnlyFile], file) ==
        Some("s3://bucket/data/f.parquet"))
    assert(
      IcebergReflection.extractFileLocation(classOf[PathOnlyFile], file) ==
        Some("s3://bucket/data/f.parquet"))
  }

  test("extractFileLocation returns None when the class exposes neither accessor") {
    assert(IcebergReflection.extractFileLocation(classOf[Object], new Object).isEmpty)
  }

  test("extractFileLocation propagates a genuine invoke failure instead of returning None") {
    val file = new ThrowingLocationFile
    val ex = intercept[java.lang.reflect.InvocationTargetException] {
      IcebergReflection.extractFileLocation(classOf[ThrowingLocationFile], file)
    }
    assert(ex.getCause.getMessage == "boom")
  }

  test("taskCommitFileLocations reads plain SparkWrite task commits") {
    val commit = new PlainTaskCommit(
      Array(
        new LocationFile("s3://bucket/data/a.parquet"),
        new LocationFile("s3://bucket/data/b.parquet")))
    assert(
      IcebergReflection.taskCommitFileLocations(commit) ==
        Seq("s3://bucket/data/a.parquet", "s3://bucket/data/b.parquet"))
  }

  test("taskCommitFileLocations reads new files from position-delta task commits") {
    val commit = new DeltaTaskCommit(
      Array(new LocationFile("s3://bucket/data/a.parquet")),
      Array(new LocationFile("s3://bucket/delete/d.parquet")),
      Array(new LocationFile("s3://bucket/delete/old.parquet")))

    assert(
      IcebergReflection.taskCommitFileLocations(commit) ==
        Seq("s3://bucket/data/a.parquet", "s3://bucket/delete/d.parquet"))
  }

  test("getFileFormat reads format() when declared") {
    val file = new FormatFile("PARQUET")
    assert(IcebergReflection.getFileFormat(classOf[FormatFile], file) == Some("PARQUET"))
  }

  test("getFileFormat returns None when format() is not declared") {
    assert(IcebergReflection.getFileFormat(classOf[Object], new Object).isEmpty)
  }

  test("getFileFormat propagates a genuine invoke failure instead of returning None") {
    val file = new ThrowingFormatFile
    val ex = intercept[java.lang.reflect.InvocationTargetException] {
      IcebergReflection.getFileFormat(classOf[ThrowingFormatFile], file)
    }
    assert(ex.getCause.getMessage == "boom")
  }

  test("getEqualityFieldIds reads declared equality field ids") {
    val ids = java.util.List.of(Integer.valueOf(3), Integer.valueOf(5))
    val file = new EqualityIdsFile(ids)
    assert(IcebergReflection.getEqualityFieldIds(classOf[EqualityIdsFile], file) == ids)
  }

  test("getEqualityFieldIds treats a null return (position delete) as empty, not a failure") {
    val file = new NullEqualityIdsFile
    assert(IcebergReflection.getEqualityFieldIds(classOf[NullEqualityIdsFile], file).isEmpty)
  }

  test("getEqualityFieldIds returns empty when equalityFieldIds() is not declared") {
    assert(IcebergReflection.getEqualityFieldIds(classOf[Object], new Object).isEmpty)
  }

  test("getEqualityFieldIds propagates a genuine invoke failure instead of returning empty") {
    val file = new ThrowingEqualityIdsFile
    val ex = intercept[java.lang.reflect.InvocationTargetException] {
      IcebergReflection.getEqualityFieldIds(classOf[ThrowingEqualityIdsFile], file)
    }
    assert(ex.getCause.getMessage == "boom")
  }

  test("a resolved method has access checks suppressed") {
    // Iceberg's concrete file impls are package-private (a built DataFile is a GenericDataFile,
    // and its accessors are declared on the equally package-private BaseFile), so an accessor
    // resolved on one is not invocable from Comet's package until setAccessible has run. The
    // modifier assertions keep the test from going vacuous if Iceberg ever makes them public.
    val file = DataFiles
      .builder(PartitionSpec.unpartitioned())
      .withPath("/tmp/data/f.parquet")
      .withFileSizeInBytes(10)
      .withRecordCount(1)
      .withFormat("PARQUET")
      .build()
    assert(!Modifier.isPublic(file.getClass.getModifiers))

    val method = IcebergReflection.findMethod(file.getClass, "path")
    assert(method.isDefined)
    assert(!Modifier.isPublic(method.get.getDeclaringClass.getModifiers))
    // Without makeAccessible this invoke throws IllegalAccessException.
    assert(method.get.invoke(file).toString == "/tmp/data/f.parquet")
  }

  /** Mimics a table whose operations installed the stock plaintext manager. */
  class PlaintextEncryptionTable {
    def encryption(): AnyRef =
      org.apache.iceberg.encryption.PlaintextEncryptionManager.instance()
  }

  /** Mimics a table whose (possibly custom) operations installed a real encryption manager. */
  class CustomEncryptionTable {
    def encryption(): AnyRef = new Object
  }

  class NoEncryptionMethodTable

  test("getEncryptionManager resolves the manager the table actually installed") {
    val plaintext = IcebergReflection.getEncryptionManager(new PlaintextEncryptionTable)
    assert(
      plaintext.exists(
        _.getClass.getName == "org.apache.iceberg.encryption.PlaintextEncryptionManager"))

    val custom = IcebergReflection.getEncryptionManager(new CustomEncryptionTable)
    assert(custom.isDefined)
    assert(
      custom.get.getClass.getName != "org.apache.iceberg.encryption.PlaintextEncryptionManager")
  }

  test("getEncryptionManager returns None when encryption() cannot be resolved") {
    // The write gate treats None as fail-closed, so a table type without the accessor (or a
    // future rename) declines the native write rather than assuming plaintext.
    assert(IcebergReflection.getEncryptionManager(new NoEncryptionMethodTable).isEmpty)
  }

  class CustomLocationProviderTable {
    def locationProvider(): AnyRef = new Object
  }

  class NoLocationProviderTable

  test("getLocationProvider resolves the provider the table actually installed") {
    val custom = IcebergReflection.getLocationProvider(new CustomLocationProviderTable)
    assert(custom.isDefined)
    assert(custom.get.getClass.getName != IcebergReflection.ClassNames.DEFAULT_LOCATION_PROVIDER)
  }

  test("getLocationProvider returns None when locationProvider() cannot be resolved") {
    // The write gate treats None as fail-closed, so a table type without the accessor (or a
    // future rename) declines the native write rather than assuming DefaultLocationProvider.
    assert(IcebergReflection.getLocationProvider(new NoLocationProviderTable).isEmpty)
  }

  class ProviderTable(
      provider: LocationProvider,
      val location: String,
      val properties: java.util.Map[String, String]) {
    def locationProvider(): LocationProvider = provider
  }

  test("write location resolver and Java provider match the shared object storage fixtures") {
    val source =
      scala.io.Source.fromResource("iceberg-object-storage-layout.tsv")(scala.io.Codec.UTF8)
    try {
      val schema = new Schema(Types.NestedField.optional(1, "p /+%日本", Types.StringType.get()))
      val spec = PartitionSpec.builderFor(schema).identity("p /+%日本").build()
      val cases = source.getLines().filterNot(_.startsWith("#")).filter(_.nonEmpty).toVector
      assert(cases.size == 108)
      cases.foreach { line =>
        val Array(root, context, include, value, filename, expected) = line.split("\t", -1)
        val location = "s3://tables/db/table"
        val properties = Map(
          "write.object-storage.enabled" -> "true",
          "write.object-storage.partitioned-paths" -> include,
          "write.data.path" -> (root + "///")).asJava
        val provider = LocationProviders.locationsFor(location, properties)
        val resolved =
          IcebergReflection.resolveWriteLocationLayout(
            new ProviderTable(provider, location, properties))
        assert(
          resolved == Right(
            IcebergReflection.WriteLocationLayout(
              root,
              Some(IcebergReflection
                .ObjectStorageLayout(include.toBoolean, Option(context).filterNot(_ == "~"))))),
          line)
        val data = new org.apache.iceberg.PartitionData(spec.partitionType())
        data.set(0, if (value == "NULL") null else value)
        val actual =
          if (value == "~") provider.newDataLocation(filename)
          else provider.newDataLocation(spec, data, filename)
        assert(actual == expected, line)
      }
    } finally source.close()
  }

  test("write location resolver fails closed for custom, missing and unreadable providers") {
    assert(IcebergReflection.resolveWriteLocationLayout(new CustomLocationProviderTable).isLeft)
    assert(IcebergReflection.resolveWriteLocationLayout(new NoLocationProviderTable).isLeft)
    val location = "file:/tmp/table"
    val properties = Collections.emptyMap[String, String]()
    val provider = LocationProviders.locationsFor(location, properties)
    val field = provider.getClass.getDeclaredField("dataLocation")
    field.setAccessible(true)
    field.set(provider, null)
    val reason =
      IcebergReflection.resolveWriteLocationLayout(
        new ProviderTable(provider, location, properties))
    assert(reason.left.toOption.exists(_.contains("invalid dataLocation")))
  }

  test("object storage parity probe rejects a different partitioned provider path") {
    val root = "s3://bucket/db/table/data"
    val delegate = LocationProviders.locationsFor(
      "s3://bucket/db/table",
      Map("write.object-storage.enabled" -> "true").asJava)
    val provider = new LocationProvider {
      override def newDataLocation(filename: String): String = delegate.newDataLocation(filename)
      override def newDataLocation(
          spec: PartitionSpec,
          partition: org.apache.iceberg.StructLike,
          filename: String): String = s"$root/${spec.partitionToPath(partition)}/$filename"
    }
    val layout = IcebergReflection.ObjectStorageLayout(includePartitionPaths = true, None)
    assert(IcebergReflection.verifyObjectStorageLocations(delegate, root, layout).isRight)
    assert(
      IcebergReflection
        .verifyObjectStorageLocations(provider, root, layout)
        .left
        .toOption
        .exists(_.contains("parity probe failed")))
  }

  test("legacy object storage entropy reports the minimum layout version") {
    val location = "s3://bucket/db/table"
    val properties = Map("write.object-storage.enabled" -> "true").asJava
    val provider = LocationProviders.locationsFor(location, properties)
    assume(
      !provider.getClass.getDeclaredFields.exists(_.getName == "includePartitionPaths"),
      "the linked provider uses the binary entropy layout")
    val result =
      IcebergReflection.resolveWriteLocationLayout(
        new ProviderTable(provider, location, properties))
    assert(result == Left("object storage writes require the Iceberg 1.7+ binary entropy layout"))
  }

  test("write location resolver preserves the provider's versioned property precedence") {
    val base = Map("write.object-storage.enabled" -> "true")
    val properties = base ++ Map(
      "write.data.path" -> "s3://preferred/data///",
      "write.object-storage.path" -> "s3://legacy/object",
      "write.folder-storage.path" -> "s3://legacy/folder")
    def resolve(props: Map[String, String]): IcebergReflection.WriteLocationLayout = {
      val location = "s3://tables/db/table"
      val provider = LocationProviders.locationsFor(location, props.asJava)
      IcebergReflection
        .resolveWriteLocationLayout(new ProviderTable(provider, location, props.asJava))
        .toOption
        .get
    }
    assert(resolve(properties).dataLocation == "s3://preferred/data")
    Seq("write.object-storage.path", "write.folder-storage.path").foreach { key =>
      val props = base + (key -> "s3://legacy/data///")
      if (IcebergReflection.icebergVersion().startsWith("1.8.")) {
        assert(resolve(props).dataLocation == "s3://legacy/data")
      } else {
        intercept[IllegalArgumentException](resolve(props))
      }
    }
    assert(resolve(Map.empty).dataLocation == "s3://tables/db/table/data")
    assert(resolve(Map.empty).objectStorage.isEmpty)
  }

  test("executor-side reflection surface resolves against the linked Iceberg") {
    // The eligibility gate declines a native write when any class, method, or constructor used
    // by the executor-side commit-message assembly fails to resolve (it would otherwise be a
    // task failure after data files were already written). Asserting the probe is green here
    // means an Iceberg version bump that moves part of that surface fails this test loudly
    // instead of silently falling every native write back to the JVM writer.
    assert(
      IcebergReflection.executorReflectionUnresolved.isEmpty,
      IcebergReflection.executorReflectionUnresolved)
  }

  test("footer re-reads build parquet-mr's read options without a Hadoop Configuration") {
    // `ParquetFileReader.open(InputFile)` builds its read options from a new Hadoop
    // `Configuration` on parquet-mr 1.14 and later, and parsing that configuration's XML
    // resources was most of the cost of rebuilding a native-written file's metrics.
    IcebergReflection.resolveParquetFooterReflection().readOptions match {
      case Some(readOptions) =>
        val options = readOptions.newOptions()
        val configuration = options.getClass.getMethod("getConfiguration").invoke(options)
        assert(configuration.getClass.getSimpleName == "PlainParquetConfiguration")
      case None =>
        // Only parquet-mr without `ParquetConfiguration` keeps `open(InputFile)`, whose
        // defaults are built without Hadoop.
        intercept[ClassNotFoundException] {
          IcebergReflection.loadClass(
            "org.apache.iceberg.shaded.org.apache.parquet.conf.ParquetConfiguration")
        }
    }
  }

  /** Schema the transform tests below partition on, one column per transform source type. */
  private val transformSchema = new Schema(
    Types.NestedField.optional(1, "id", Types.LongType.get()),
    Types.NestedField.optional(2, "s", Types.StringType.get()),
    Types.NestedField.optional(3, "ts", Types.TimestampType.withZone()))

  /**
   * The single-field spec Iceberg parses out of `transform`, applied to source column `sourceId`.
   */
  private def singleFieldSpec(transform: String, sourceId: Int): PartitionSpec =
    PartitionSpecParser.fromJson(
      transformSchema,
      s"""{"spec-id":0,"fields":[{"name":"p","transform":"$transform",""" +
        s""""source-id":$sourceId,"field-id":1000}]}""")

  test("forNative keeps every transform iceberg-rust can deserialize") {
    // Spelled as Iceberg serializes them. The round-trip assertion matters as much as forNative's
    // own answer: forNative matches on Transform.toString, so a version that renders a transform
    // differently from its JSON spelling would silently start rewriting it to "unknown".
    Seq(
      ("identity", 1),
      ("void", 1),
      ("bucket[8]", 1),
      ("truncate[4]", 2),
      ("year", 3),
      ("month", 3),
      ("day", 3),
      ("hour", 3)).foreach { case (transform, sourceId) =>
      val rendered = singleFieldSpec(transform, sourceId).fields().get(0).transform().toString
      assert(rendered == transform, s"Iceberg renders $transform as $rendered")
      assert(IcebergReflection.Transforms.forNative(rendered) == transform)
    }
  }

  test("forNative rewrites a transform Iceberg Java could not resolve") {
    // TestForwardCompatibility's UNKNOWN_SPEC. Iceberg parses "zero" into an UnknownTransform whose
    // toString is the original name; serialized verbatim it fails PartitionSpec deserialization in
    // iceberg-rust, leaving the scan task holding partition values with no spec, which
    // FileScanTask validation rejects ("Non-empty FileScanTask partition requires a partition
    // spec") and the whole scan dies.
    val spec = singleFieldSpec("zero", 1)
    val rendered = spec.fields().get(0).transform().toString
    assert(rendered == "zero")
    assert(IcebergReflection.Transforms.forNative(rendered) == "unknown")

    // The partition type Comet serializes alongside the rewritten spec has to agree with what
    // iceberg-rust derives for Transform::Unknown, which is string.
    assert(spec.partitionType().fields().get(0).`type`().toString == "string")
  }

  class PlainTaskCommit(taskFiles: Array[LocationFile]) {
    def files(): Array[LocationFile] = taskFiles
  }

  class DeltaTaskCommit(
      data: Array[LocationFile],
      deletes: Array[LocationFile],
      rewrittenDeletes: Array[LocationFile]) {
    def dataFiles(): Array[LocationFile] = data
    def deleteFiles(): Array[LocationFile] = deletes
    def rewrittenDeleteFiles(): Array[LocationFile] = rewrittenDeletes
  }

  /** Mimics a newer Iceberg ContentFile, which exposes location(). */
  class LocationFile(loc: String) {
    def location(): String = loc
  }

  /** Mimics Iceberg before 1.7, where ContentFile only exposed path(): CharSequence. */
  class PathOnlyFile(p: String) {
    def path(): CharSequence = p
  }

  /** location() is declared (not a version difference) but the call itself fails. */
  class ThrowingLocationFile {
    def location(): String = throw new RuntimeException("boom")
  }

  class FormatFile(fmt: String) {
    def format(): String = fmt
  }

  /** format() is declared but the call itself fails. */
  class ThrowingFormatFile {
    def format(): String = throw new RuntimeException("boom")
  }

  class EqualityIdsFile(ids: java.util.List[Integer]) {
    def equalityFieldIds(): java.util.List[Integer] = ids
  }

  /** Mimics a position-delete file: the accessor is declared and returns null, not a failure. */
  class NullEqualityIdsFile {
    def equalityFieldIds(): java.util.List[Integer] = null
  }

  /** equalityFieldIds() is declared but the call itself fails. */
  class ThrowingEqualityIdsFile {
    def equalityFieldIds(): java.util.List[Integer] = throw new RuntimeException("boom")
  }
}
