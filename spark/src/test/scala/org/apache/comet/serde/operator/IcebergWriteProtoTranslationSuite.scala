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

import scala.jdk.CollectionConverters._

import org.scalatest.funsuite.AnyFunSuite

import org.apache.comet.iceberg.IcebergReflection
import org.apache.comet.serde.OperatorOuterClass.{CompressionCodec, IcebergWriterMode}

/**
 * Unit tests for the protobuf translation. Iceberg must be on the classpath because the property
 * keys / numeric defaults are looked up reflectively from `org.apache.iceberg.TableProperties`.
 */
class IcebergWriteProtoTranslationSuite extends AnyFunSuite {

  import IcebergWriteProtoTranslation._

  private val TestCreatedBy = "Apache DataFusion Comet (test)"
  private val UnusedSchema = new Object

  test("disabled Bloom entries do not require identifiable runtime naming") {
    Seq("unknown", "1.8.1.2", "1.4.0").foreach { version =>
      assert(
        CometIcebergNativeWrite
          .bloomFilterRuntimeRejection(
            version,
            Map("write.parquet.bloom-filter-enabled.column.id" -> "false"),
            hasEnabledFilters = false)
          .isEmpty)
    }
    assert(
      CometIcebergNativeWrite
        .bloomFilterRuntimeRejection(
          "1.7.2",
          Map("write.parquet.bloom-filter-fpp.column.id" -> "0.01"),
          hasEnabledFilters = false)
        .nonEmpty)
  }

  test("Bloom path resolution rejects unidentified Iceberg naming conventions") {
    val resolution = IcebergReflection.ParquetPathResolution(
      Map("tags.element.a" -> "tags.list.element.a"),
      Map(1 -> "tags.list.element.a"),
      Set("tags.list.element.a"),
      Set.empty,
      Set.empty)
    Seq("unknown", "", "vendor-build", "1.8.bad", "1.10", "2.0.0").foreach { version =>
      assert(
        CometIcebergNativeWrite
          .bloomFilterParquetPaths(Seq("tags.a"), resolution, version, UnusedSchema) ==
          Left(s"Cannot determine Iceberg Bloom column-name convention for version '$version'"))
    }
  }

  test("Bloom path resolution preserves recognized runtime naming conventions") {
    val physicalPath = "tags.list.element.a"
    val resolution = IcebergReflection.ParquetPathResolution(
      Map("tags.element.a" -> physicalPath, "order id" -> "order_x20id"),
      Map(1 -> physicalPath),
      Set(physicalPath, "order_x20id"),
      Set("order_x20id"),
      Set.empty)
    assert(
      CometIcebergNativeWrite.bloomFilterParquetPaths(
        Seq("tags.a"),
        resolution,
        "1.8.1.2",
        UnusedSchema,
        hasEnabledFilters = false) == Right(Map.empty))
    Seq("1.10.0", "1.11.0", "1.11.0-SNAPSHOT", "1.11.0+vendor").foreach { version =>
      assert(
        CometIcebergNativeWrite.bloomFilterParquetPaths(
          Seq("tags.element.a", "tags.a"),
          resolution,
          version,
          UnusedSchema) == Right(Map("tags.element.a" -> physicalPath)))
    }
  }

  test("Bloom writes reject older runtimes even when the version is identifiable") {
    Seq("1.0.0", "1.4.2", "1.4.2-SNAPSHOT").foreach { version =>
      assert(
        CometIcebergNativeWrite
          .bloomFilterRuntimeRejection(version)
          .exists(_.contains("Iceberg 1.5 or later")))
    }
  }

  test(
    "legacy raw Bloom paths normalize trailing empty components without losing property names") {
    val resolution = IcebergReflection.ParquetPathResolution(
      Map("id" -> "id"),
      Map(1 -> "id"),
      Set("id", "tags.list.element.a"),
      Set.empty,
      Set.empty)
    Seq("id", "id.", "id..").foreach { name =>
      assert(
        CometIcebergNativeWrite
          .bloomFilterParquetPaths(
            Seq(name, "missing"),
            resolution,
            "1.5.2",
            UnusedSchema) == Right(Map(name -> "id")))
    }
    assert(CometIcebergNativeWrite
      .bloomFilterParquetPaths(Seq("tags.list.element.a."), resolution, "1.5.2", UnusedSchema) ==
      Right(Map("tags.list.element.a." -> "tags.list.element.a")))
    assert(
      CometIcebergNativeWrite
        .bloomFilterParquetPaths(Seq("id", "id."), resolution, "1.5.2", UnusedSchema) ==
        Left("Multiple Bloom column names resolve to the same Parquet leaf: id (id, id.)"))
  }

  test("legacy list and map aliases resolve by field ID and colliding spellings use Java") {
    val version = IcebergReflection.icebergVersion().split("[.-]", 3)
    assume(version.length >= 2 && scala.util.Try(version(1).toInt >= 8).getOrElse(false))
    val json = """{"type":"struct","schema-id":0,"fields":[
      {"id":1,"name":"tags","required":false,"type":{"type":"list","element-id":2,
        "element-required":false,"element":{"type":"struct","fields":[
          {"id":3,"name":"a","required":false,"type":"int"}]}}},
      {"id":4,"name":"attrs","required":false,"type":{"type":"map","key-id":5,
        "key":"string","value-id":6,"value-required":false,
        "value":{"type":"struct","fields":[
          {"id":7,"name":"b","required":false,"type":"int"}]}}}]}"""
    val schema = IcebergReflection
      .loadClass("org.apache.iceberg.SchemaParser")
      .getMethod("fromJson", classOf[String])
      .invoke(null, json)
    val resolution = IcebergReflection.getParquetPathResolution(schema).get
    Seq(
      ("tags.a", "tags.element.a", "tags.list.element.a"),
      ("attrs.b", "attrs.value.b", "attrs.key_value.value.b")).foreach {
      case (short, canonical, physical) =>
        assert(
          CometIcebergNativeWrite
            .bloomFilterParquetPaths(Seq(short, "missing"), resolution, "1.8.1", schema) ==
            Right(Map(short -> physical)))
        assert(
          CometIcebergNativeWrite.bloomFilterParquetPaths(
            Seq(short, canonical),
            resolution,
            "1.8.1",
            schema,
            hasEnabledFilters = false) == Right(Map(short -> physical, canonical -> physical)))
        assert(
          CometIcebergNativeWrite
            .bloomFilterParquetPaths(Seq(short, canonical), resolution, "1.8.1", schema) == Left(
            s"Multiple Bloom column names resolve to the same Parquet leaf: $physical " +
              s"(${Seq(short, canonical).sorted.mkString(", ")})"))
    }
  }

  test("empty legacy Bloom names retain Java validation and lookup failures remain failures") {
    val resolution = IcebergReflection.ParquetPathResolution(
      Map.empty,
      Map.empty,
      Set.empty,
      Set.empty,
      Set.empty)
    Seq("1.8.1", "1.9.1").foreach { version =>
      assert(
        CometIcebergNativeWrite
          .bloomFilterParquetPaths(Seq(""), resolution, version, UnusedSchema) ==
          Left("Empty Bloom column name requires Java validation"))
    }
    class MissingSchema {
      def findField(name: String): AnyRef = {
        require(name.nonEmpty)
        null
      }
    }
    assert(
      CometIcebergNativeWrite
        .bloomFilterParquetPaths(Seq("missing"), resolution, "1.8.1", new MissingSchema) ==
        Right(Map.empty))
    class FailingSchema {
      def findField(name: String): AnyRef =
        throw new IllegalArgumentException(s"lookup failed: $name")
    }
    val error = intercept[IllegalArgumentException] {
      CometIcebergNativeWrite.bloomFilterParquetPaths(
        Seq("id"),
        resolution,
        "1.8.1",
        new FailingSchema)
    }
    assert(error.getMessage.contains("lookup failed: id"))
  }

  test("Iceberg 1.6 and 1.7 retain independent FPP validation even without enabled columns") {
    val fpp = Map("write.parquet.bloom-filter-fpp.column.missing" -> "garbage")
    Seq("1.6.1", "1.7.2").foreach { version =>
      Seq(fpp, fpp + ("write.parquet.bloom-filter-enabled.column.id" -> "false")).foreach {
        props =>
          assert(
            CometIcebergNativeWrite
              .bloomFilterRuntimeRejection(version, props)
              .exists(_.contains("independently")))
      }
    }
    Seq("1.5.2", "1.8.1", "1.10.0", "1.11.0").foreach { version =>
      assert(
        !CometIcebergNativeWrite
          .bloomFilterRuntimeRejection(version, fpp)
          .exists(_.contains("independently")))
    }
  }

  // -- compression -----------------------------------------------------------

  test("compression defaults to zstd at parquet-mr's level 3 when no property is set") {
    val settings = buildParquetSettings(Map.empty, TestCreatedBy)
    assert(settings.getCompression == CompressionCodec.Zstd)
    // See the dedicated zstd-default test below for the rationale.
    assert(settings.getCompressionLevel == 3)
  }

  test("compression maps each Iceberg codec string to the matching enum") {
    val mapping = Seq(
      "uncompressed" -> CompressionCodec.None,
      "snappy" -> CompressionCodec.Snappy,
      "gzip" -> CompressionCodec.Gzip,
      "lz4" -> CompressionCodec.Lz4,
      "zstd" -> CompressionCodec.Zstd,
      "brotli" -> CompressionCodec.Brotli)
    mapping.foreach { case (codec, expected) =>
      val settings =
        buildParquetSettings(Map(Keys.ParquetCompression -> codec), TestCreatedBy)
      assert(settings.getCompression == expected, s"codec=$codec")
    }
  }

  test("brotli detection ignores case but does not trim the codec name") {
    Seq("brotli", "BROTLI", "Brotli").foreach { codec =>
      assert(compressesWithBrotli(Map(Keys.ParquetCompression -> codec)), s"codec='$codec'")
    }
    // iceberg-java does not trim either, so a padded name is not brotli to it; the codec gate
    // declines such a write before the brotli class check matters.
    Seq(" brotli ", "zstd", "ZSTD", "snappy", "gzip", "uncompressed", "").foreach { codec =>
      assert(!compressesWithBrotli(Map(Keys.ParquetCompression -> codec)), s"codec='$codec'")
    }
    // Unset, the codec defaults to zstd.
    assert(!compressesWithBrotli(Map.empty))
  }

  test("compression codec parsing is case-insensitive") {
    val settings =
      buildParquetSettings(Map(Keys.ParquetCompression -> "ZSTD"), TestCreatedBy)
    assert(settings.getCompression == CompressionCodec.Zstd)
  }

  test("compression codec rejection follows iceberg-java's name resolution") {
    // iceberg-java upper-cases the name and calls `CompressionCodecName.valueOf`: no trimming,
    // and `none` is ORC's spelling, not a Parquet codec.
    Seq("uncompressed", "UNCOMPRESSED", "Snappy", "gzip", "LZ4", "zstd", "brotli").foreach {
      codec =>
        assert(
          compressionCodecRejection(Map(Keys.ParquetCompression -> codec)).isEmpty,
          s"codec=$codec")
    }
    assert(compressionCodecRejection(Map.empty).isEmpty)
    Seq("none", " gzip", "gzip ", "", "lzo", "lz4_raw", "bogus").foreach { codec =>
      assert(
        compressionCodecRejection(Map(Keys.ParquetCompression -> codec)).isDefined,
        s"codec='$codec'")
    }
  }

  test("unknown compression codec throws") {
    // The gate declines these first; the throw is the defensive path behind it. It resolves the
    // name as iceberg-java does, so a padded name and ORC's `none` are as unknown as `lzo`.
    Seq("lzo", " gzip", "none").foreach { codec =>
      val ex = intercept[IllegalArgumentException] {
        buildParquetSettings(Map(Keys.ParquetCompression -> codec), TestCreatedBy)
      }
      assert(ex.getMessage.contains(codec), s"codec='$codec'")
    }
  }

  test("compression level is emitted when present and parseable") {
    val settings = buildParquetSettings(Map(Keys.ParquetCompressionLevel -> "9"), TestCreatedBy)
    assert(settings.hasCompressionLevel)
    assert(settings.getCompressionLevel == 9)
  }

  test("non-numeric compression level throws rather than being silently dropped") {
    // iceberg-java throws NumberFormatException for such a value at write time; the eligibility
    // gate (`requireNativeSupportedCompressionLevel`) declines it before translation ever runs, so a
    // throw here can only mean a gate/translation mismatch -- never a silent normalisation.
    intercept[NumberFormatException] {
      buildParquetSettings(
        Map(Keys.ParquetCompression -> "snappy", Keys.ParquetCompressionLevel -> "fast"),
        TestCreatedBy)
    }
  }

  test("compressionLevelRejection enforces parquet-rs per-codec level ranges") {
    // iceberg-java never validates the level (the raw string flows into codec-specific writer
    // properties), so anything parquet-rs would reject at writer construction must be declined
    // by the gate instead of failing the native task. Bounds: zstd 1..=22, gzip 0..=9,
    // brotli 0..=11.
    val rejected =
      Seq("zstd" -> "0", "zstd" -> "-3", "zstd" -> "23", "gzip" -> "-1", "brotli" -> "12")
    rejected.foreach { case (codec, level) =>
      val reason = compressionLevelRejection(
        Map(Keys.ParquetCompression -> codec, Keys.ParquetCompressionLevel -> level))
      assert(
        reason.exists(r => r.contains(codec) && r.contains("range")),
        s"$codec level $level should be rejected, got $reason")
    }

    val accepted = Seq(
      "zstd" -> "1",
      "zstd" -> "22",
      "gzip" -> "0",
      "gzip" -> "9",
      "brotli" -> "0",
      "brotli" -> "11",
      // Codecs with no native level concept ignore the property on both sides.
      "snappy" -> "999",
      "lz4" -> "-42",
      "uncompressed" -> "7")
    accepted.foreach { case (codec, level) =>
      val reason = compressionLevelRejection(
        Map(Keys.ParquetCompression -> codec, Keys.ParquetCompressionLevel -> level))
      assert(reason.isEmpty, s"$codec level $level should be accepted, got $reason")
    }

    // An unset codec resolves to the zstd default, so the zstd range applies.
    assert(compressionLevelRejection(Map(Keys.ParquetCompressionLevel -> "0")).isDefined)
    assert(
      compressionLevelRejection(Map(Keys.ParquetCompressionLevel -> "fast"))
        .exists(_.contains("not a Java int")))
    assert(compressionLevelRejection(Map.empty).isEmpty)
  }

  test("zstd without explicit level gets parquet-mr's default of 3") {
    // parquet-mr defaults zstd to level 3 but parquet-rs defaults to 1; we substitute 3 to keep
    // file sizes consistent with iceberg-java.
    val settings = buildParquetSettings(Map.empty, TestCreatedBy)
    assert(settings.getCompression == CompressionCodec.Zstd)
    assert(settings.hasCompressionLevel)
    assert(settings.getCompressionLevel == 3)
  }

  test("explicit zstd compression level wins over the parquet-mr default") {
    val settings = buildParquetSettings(
      Map(Keys.ParquetCompression -> "zstd", Keys.ParquetCompressionLevel -> "15"),
      TestCreatedBy)
    assert(settings.getCompressionLevel == 15)
  }

  test("non-zstd codecs without explicit level emit no level") {
    Seq("snappy", "gzip", "lz4", "brotli", "uncompressed").foreach { codec =>
      val settings =
        buildParquetSettings(Map(Keys.ParquetCompression -> codec), TestCreatedBy)
      assert(!settings.hasCompressionLevel, s"codec=$codec should leave compression level unset")
    }
  }

  // -- sizes / limits --------------------------------------------------------

  test("row-group/page/dict sizes fall back to Iceberg defaults when unset") {
    val settings = buildParquetSettings(Map.empty, TestCreatedBy)
    assert(settings.getRowGroupSizeBytes == Defaults.RowGroupSizeBytes)
    assert(settings.getPageSizeBytes == Defaults.PageSizeBytes)
    assert(settings.getDictSizeBytes == Defaults.DictSizeBytes)
    assert(settings.getPageRowLimit == Defaults.PageRowLimit)
  }

  test("sizes are read from properties when set") {
    val settings = buildParquetSettings(
      Map(
        Keys.ParquetRowGroupSizeBytes -> "67108864",
        Keys.ParquetPageSizeBytes -> "65536",
        Keys.ParquetDictSizeBytes -> "1048576",
        Keys.ParquetPageRowLimit -> "1000"),
      TestCreatedBy)
    assert(settings.getRowGroupSizeBytes == 67108864L)
    assert(settings.getPageSizeBytes == 65536L)
    assert(settings.getDictSizeBytes == 1048576L)
    assert(settings.getPageRowLimit == 1000)
  }

  test("per-column bloom filter properties are translated deterministically") {
    val prefix = Keys.ParquetBloomFilterColumnEnabledPrefix
    val settings = buildParquetSettings(
      Map(
        s"${prefix}region" -> "TRUE",
        s"${prefix}id" -> "true",
        s"${prefix}amount" -> "false",
        s"${Keys.ParquetBloomFilterColumnFppPrefix}region" -> "0.02",
        s"${Keys.ParquetBloomFilterColumnNdvPrefix}id" -> "1234"),
      TestCreatedBy)
    assert(settings.getBloomFiltersList.asScala.map(_.getParquetPath) == Seq("id", "region"))
    val bloomFilters = settings.getBloomFiltersList.asScala.map(p => p.getParquetPath -> p).toMap
    assert(bloomFilters.keySet == Set("id", "region"))
    assert(settings.getBloomFilterMaxBytes == 1024L * 1024L)
    assert(bloomFilters("id").getFpp == 0.01d)
    assert(bloomFilters("region").getFpp == 0.02d)
    assert(bloomFilters("id").getNdv == 1234L)
    assert(!bloomFilters("region").hasNdv)
    assert(!bloomFilters.contains("amount"))
  }

  test("an explicit NDV re-enables a bloom filter after enabled=false") {
    val prefix = Keys.ParquetBloomFilterColumnEnabledPrefix
    val configuredFpp = 0.02d
    val configuredNdv = 1234L
    val settings = buildParquetSettings(
      Map(
        s"${prefix}id" -> "false",
        s"${Keys.ParquetBloomFilterColumnFppPrefix}id" -> configuredFpp.toString,
        s"${Keys.ParquetBloomFilterColumnNdvPrefix}id" -> configuredNdv.toString),
      TestCreatedBy)

    val bloomFilter = settings.getBloomFilters(0)
    assert(bloomFilter.getParquetPath == "id")
    assert(bloomFilter.getFpp == configuredFpp)
    assert(bloomFilter.getNdv == configuredNdv)
  }

  test("bloom filter properties use physical Parquet paths for list and map leaves") {
    val prefix = Keys.ParquetBloomFilterColumnEnabledPrefix
    val settings = buildParquetSettings(
      Map(
        s"${prefix}tags.element" -> "true",
        s"${prefix}attrs.key" -> "true",
        s"${prefix}attrs.value" -> "true",
        s"${prefix}missing" -> "true",
        s"${Keys.ParquetBloomFilterColumnFppPrefix}tags.element" -> "0.02",
        s"${Keys.ParquetBloomFilterColumnNdvPrefix}attrs.value" -> "1234"),
      TestCreatedBy,
      Map(
        "tags.element" -> "tags.list.element",
        "attrs.key" -> "attrs.key_value.key",
        "attrs.value" -> "attrs.key_value.value"))

    val bloomFilters = settings.getBloomFiltersList.asScala.map(p => p.getParquetPath -> p).toMap
    assert(
      bloomFilters.keySet ==
        Set("attrs.key_value.key", "attrs.key_value.value", "tags.list.element"))
    assert(bloomFilters("tags.list.element").getFpp == 0.02d)
    assert(bloomFilters("attrs.key_value.value").getNdv == 1234L)
    assert(!bloomFilters.contains("missing"))
  }

  test("Iceberg bloom filter defaults and explicit max are translated exactly") {
    val enabled = Keys.ParquetBloomFilterColumnEnabledPrefix + "id"
    val defaults = buildParquetSettings(Map(enabled -> "true"), TestCreatedBy)
    assert(defaults.getBloomFilterMaxBytes == Defaults.BloomFilterMaxBytes)
    assert(Defaults.BloomFilterMaxBytes == 1024 * 1024)
    assert(defaults.getBloomFilters(0).getFpp == Defaults.BloomFilterFpp)
    assert(Defaults.BloomFilterFpp == 0.01d)

    val explicit = buildParquetSettings(
      Map(enabled -> "true", Keys.ParquetBloomFilterMaxBytes -> "67108864"),
      TestCreatedBy)
    assert(explicit.getBloomFilterMaxBytes == 64L * 1024L * 1024L)
  }

  test("Bloom sizing arithmetic stays aligned with the native writer") {
    import CometIcebergNativeWrite.{bloomFilterSizesRepresentable, MinBloomFilterBytes, parquetMrBloomFilterBytes}

    val kibibyte = 1024
    val mebibyte = kibibyte * kibibyte
    val twiceMinimum = 2 * MinBloomFilterBytes
    // Keep this table in sync with BLOOM_FILTER_SIZING_CASES in iceberg_write.rs. These fixed
    // expectations make JVM planning and native task sizing fail independently if either drifts.
    val cases = Seq(
      (None, 0.01d, mebibyte, mebibyte),
      (Some(1L), 0.01d, mebibyte, MinBloomFilterBytes),
      (Some(1000L), 0.01d, mebibyte, 2 * kibibyte),
      (Some(1000L), 0.005d, mebibyte, 2 * kibibyte),
      (Some(1000000L), 0.0001d, twiceMinimum, twiceMinimum),
      (Some(100000000L), 0.01d, 4 * kibibyte, 4 * kibibyte))

    cases.foreach { case (ndv, fpp, maxBytes, expectedBytes) =>
      assert(
        parquetMrBloomFilterBytes(ndv, fpp, maxBytes) == expectedBytes,
        s"ndv=$ndv fpp=$fpp maxBytes=$maxBytes")
      assert(
        bloomFilterSizesRepresentable(maxBytes, fpp),
        s"ndv=$ndv fpp=$fpp maxBytes=$maxBytes")
    }
    assert(
      !bloomFilterSizesRepresentable(mebibyte, java.lang.Double.MIN_NORMAL),
      "the gate must reject a target for which native synthetic-NDV sizing fails")
  }

  test("size properties are parsed with Java Integer.parseInt semantics") {
    // No trimming and no values past Int.MaxValue -- exactly what iceberg-java's
    // PropertyUtil.propertyAsInt would do. The eligibility gate declines these values
    // (`requirePositiveIntParquetSizes`) before translation runs.
    Seq("garbage", " 1024", "2147483648").foreach { bad =>
      intercept[NumberFormatException] {
        buildParquetSettings(Map(Keys.ParquetRowGroupSizeBytes -> bad), TestCreatedBy)
      }
    }
  }

  // -- metrics modes are not translated --------------------------------------

  test("metrics-mode properties do not shape the parquet settings") {
    // Manifest metrics are re-derived on the JVM from the written footers with Iceberg's own
    // MetricsConfig logic before commit, so the native writer always emits full, untruncated
    // footer statistics and every write.metadata.metrics.* value is ignored here.
    val settings = buildParquetSettings(
      Map(
        "write.metadata.metrics.default" -> "none",
        "write.metadata.metrics.column.id" -> "counts"),
      TestCreatedBy)
    assert(settings == buildParquetSettings(Map.empty, TestCreatedBy))
  }

  // -- writer mode resolution -----------------------------------------------

  test("resolveWriterMode picks UNPARTITIONED for unpartitioned spec regardless of fanout") {
    assert(
      resolveWriterMode(specIsUnpartitioned = true, useFanoutWriter = false) ==
        IcebergWriterMode.ICEBERG_WRITER_UNPARTITIONED)
    assert(
      resolveWriterMode(specIsUnpartitioned = true, useFanoutWriter = true) ==
        IcebergWriterMode.ICEBERG_WRITER_UNPARTITIONED)
  }

  test("resolveWriterMode picks FANOUT for partitioned + fanout") {
    assert(
      resolveWriterMode(specIsUnpartitioned = false, useFanoutWriter = true) ==
        IcebergWriterMode.ICEBERG_WRITER_FANOUT)
  }

  test("resolveWriterMode picks CLUSTERED for partitioned + non-fanout") {
    assert(
      resolveWriterMode(specIsUnpartitioned = false, useFanoutWriter = false) ==
        IcebergWriterMode.ICEBERG_WRITER_CLUSTERED)
  }

  // -- common message --------------------------------------------------------

  test("buildCommon round-trips every field") {
    val settings = buildParquetSettings(Map.empty, TestCreatedBy)
    val common = buildCommon(
      catalogProperties = Map("s3.access-key-id" -> "AKIA", "s3.region" -> "us-east-1"),
      metadataLocation = "s3://bucket/warehouse/db/t/metadata/v3.metadata.json",
      icebergSchemaJson = """{"schema-id":0,"fields":[]}""",
      partitionSpecJson = """{"spec-id":0,"fields":[]}""",
      sortOrderId = 4,
      dataLocation = "s3://bucket/warehouse/db/t/data",
      operationId = "abc-123",
      targetFileSizeBytes = 512L * 1024 * 1024,
      writerMode = IcebergWriterMode.ICEBERG_WRITER_CLUSTERED,
      parquetSettings = settings,
      catalogName = Some("prod_glue"))

    assert(common.getMetadataLocation == "s3://bucket/warehouse/db/t/metadata/v3.metadata.json")
    assert(common.getIcebergSchemaJson == """{"schema-id":0,"fields":[]}""")
    assert(common.getPartitionSpecJson == """{"spec-id":0,"fields":[]}""")
    assert(common.getSortOrderId == 4)
    assert(common.getDataLocation == "s3://bucket/warehouse/db/t/data")
    assert(common.getOperationId == "abc-123")
    assert(common.getTargetFileSizeBytes == 512L * 1024 * 1024)
    assert(common.getWriterMode == IcebergWriterMode.ICEBERG_WRITER_CLUSTERED)
    assert(common.getParquetSettings == settings)
    assert(common.getCatalogName == "prod_glue")
    val cp = common.getCatalogPropertiesMap
    assert(cp.get("s3.access-key-id") == "AKIA")
    assert(cp.get("s3.region") == "us-east-1")
  }

  test("buildCommon omits the catalog map when no entries are provided") {
    val common = buildCommon(
      catalogProperties = Map.empty,
      metadataLocation = "file:/tmp/t/metadata/v1.metadata.json",
      icebergSchemaJson = "{}",
      partitionSpecJson = "{}",
      sortOrderId = 0,
      dataLocation = "file:/tmp/t/data",
      operationId = "op",
      targetFileSizeBytes = 1024L,
      writerMode = IcebergWriterMode.ICEBERG_WRITER_UNPARTITIONED,
      parquetSettings = buildParquetSettings(Map.empty, TestCreatedBy),
      catalogName = None)
    assert(common.getCatalogPropertiesMap.isEmpty)
    assert(common.getCatalogName.isEmpty)
  }

  // -- created_by passthrough ------------------------------------------------

  test("createdBy is written into the settings message verbatim") {
    val settings = buildParquetSettings(Map.empty, "Some Custom Identifier")
    assert(settings.getCreatedBy == "Some Custom Identifier")
  }
}
