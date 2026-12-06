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

package org.apache.comet

import java.util.concurrent.atomic.AtomicReference

import scala.jdk.CollectionConverters._

import org.apache.hadoop.util.VersionInfo
import org.apache.spark.SparkConf
import org.apache.spark.sql.comet.{CometIcebergNativeScanExec, CometIcebergWriteExec}
import org.apache.spark.sql.execution.SparkPlan

import org.apache.comet.hadoop.fs.BlobSchemeFileSystem.BlobOnlyCredentialsProvider
import org.apache.comet.iceberg.RESTCatalogHelper

import software.amazon.awssdk.services.s3.model.ListObjectsV2Request

class IcebergReadFromS3Suite
    extends CometS3TestBase
    with RESTCatalogHelper
    with CometIcebergTestBase {

  // Both base traits define it, the same way.
  override protected def icebergAvailable: Boolean = super[CometIcebergTestBase].icebergAvailable

  override protected val testBucketName = "test-iceberg-bucket"

  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf

    conf.set("spark.sql.catalog.s3_catalog", "org.apache.iceberg.spark.SparkCatalog")
    conf.set("spark.sql.catalog.s3_catalog.type", "hadoop")
    conf.set("spark.sql.catalog.s3_catalog.warehouse", s"s3a://$testBucketName/warehouse")
    applyS3CatalogProps(conf, "s3_catalog")

    // blob:// variant: opt into the `blob` alias (shared setup in CometS3TestBase). Exercises the
    // delete-matching invariant: the Iceberg path rewrites nothing, so metadata, delete, and data
    // file paths all stay raw blob:// and iceberg-rust's exact-string delete match lines up.
    applyBlobSchemeProps(conf, testBucketName)

    conf.set("spark.sql.catalog.blob_catalog", "org.apache.iceberg.spark.SparkCatalog")
    conf.set("spark.sql.catalog.blob_catalog.type", "hadoop")
    conf.set("spark.sql.catalog.blob_catalog.warehouse", s"blob://$testBucketName/warehouse-blob")
    applyS3CatalogProps(conf, "blob_catalog")

    conf.set(CometConf.COMET_ENABLED.key, "true")
    conf.set(CometConf.COMET_EXEC_ENABLED.key, "true")
    conf.set(CometConf.COMET_ICEBERG_NATIVE_ENABLED.key, "true")

    conf
  }

  /** Collects all CometIcebergNativeScanExec nodes from a plan */
  private def collectIcebergNativeScans(plan: SparkPlan): Seq[CometIcebergNativeScanExec] = {
    collect(plan) { case scan: CometIcebergNativeScanExec =>
      scan
    }
  }

  /**
   * Helper to verify query correctness and that exactly one CometIcebergNativeScanExec is used.
   */
  private def checkIcebergNativeScan(query: String): Unit = {
    val (_, cometPlan) = checkSparkAnswer(query)
    val icebergScans = collectIcebergNativeScans(cometPlan)
    assert(
      icebergScans.length == 1,
      s"Expected exactly 1 CometIcebergNativeScanExec but found ${icebergScans.length}. Plan:\n$cometPlan")
  }

  test("create and query simple Iceberg table from MinIO") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    spark.sql("""
      CREATE TABLE s3_catalog.db.simple_table (
        id INT,
        name STRING,
        value DOUBLE
      ) USING iceberg
    """)

    spark.sql("""
      INSERT INTO s3_catalog.db.simple_table
      VALUES (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7)
    """)

    checkIcebergNativeScan("SELECT * FROM s3_catalog.db.simple_table ORDER BY id")

    spark.sql("DROP TABLE s3_catalog.db.simple_table")
  }

  test("read partitioned Iceberg table from MinIO") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    spark.sql("""
      CREATE TABLE s3_catalog.db.partitioned_table (
        id INT,
        category STRING,
        value DOUBLE
      ) USING iceberg
      PARTITIONED BY (category)
    """)

    spark.sql("""
      INSERT INTO s3_catalog.db.partitioned_table VALUES
      (1, 'A', 10.5), (2, 'B', 20.3), (3, 'C', 30.7),
      (4, 'A', 15.2), (5, 'B', 25.8), (6, 'C', 35.0)
    """)

    checkIcebergNativeScan("SELECT * FROM s3_catalog.db.partitioned_table ORDER BY id")
    checkIcebergNativeScan(
      "SELECT * FROM s3_catalog.db.partitioned_table WHERE category = 'A' ORDER BY id")

    spark.sql("DROP TABLE s3_catalog.db.partitioned_table")
  }

  test("filter pushdown to S3-backed Iceberg table") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    spark.sql("""
      CREATE TABLE s3_catalog.db.filter_test (
        id INT,
        name STRING,
        value DOUBLE
      ) USING iceberg
    """)

    spark.sql("""
      INSERT INTO s3_catalog.db.filter_test VALUES
      (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7),
      (4, 'Diana', 15.2), (5, 'Eve', 25.8)
    """)

    checkIcebergNativeScan("SELECT * FROM s3_catalog.db.filter_test WHERE id = 3")
    checkIcebergNativeScan("SELECT * FROM s3_catalog.db.filter_test WHERE value > 20.0")
    checkIcebergNativeScan("SELECT * FROM s3_catalog.db.filter_test WHERE name = 'Alice'")

    spark.sql("DROP TABLE s3_catalog.db.filter_test")
  }

  test("multiple files in S3 - verify no duplicates") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withSQLConf("spark.sql.files.maxRecordsPerFile" -> "50") {
      spark.sql("""
        CREATE TABLE s3_catalog.db.multifile_test (
          id INT,
          data STRING
        ) USING iceberg
      """)

      spark.sql("""
        INSERT INTO s3_catalog.db.multifile_test
        SELECT id, CONCAT('data_', CAST(id AS STRING)) as data
        FROM range(200)
      """)

      checkIcebergNativeScan("SELECT COUNT(DISTINCT id) FROM s3_catalog.db.multifile_test")
      checkIcebergNativeScan(
        "SELECT * FROM s3_catalog.db.multifile_test WHERE id < 10 ORDER BY id")

      spark.sql("DROP TABLE s3_catalog.db.multifile_test")
    }
  }

  test("large scale partitioned table - 100 partitions with many files") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    withSQLConf(
      "spark.sql.files.maxRecordsPerFile" -> "50",
      "spark.sql.adaptive.enabled" -> "false") {
      spark.sql("""
        CREATE TABLE s3_catalog.db.large_partitioned_test (
          id INT,
          data STRING,
          partition_id INT
        ) USING iceberg
        PARTITIONED BY (partition_id)
      """)

      spark.sql("""
        INSERT INTO s3_catalog.db.large_partitioned_test
        SELECT
          id,
          CONCAT('data_', CAST(id AS STRING)) as data,
          (id % 100) as partition_id
        FROM range(500000)
      """)

      checkIcebergNativeScan(
        "SELECT COUNT(DISTINCT id) FROM s3_catalog.db.large_partitioned_test")
      checkIcebergNativeScan(
        "SELECT * FROM s3_catalog.db.large_partitioned_test WHERE id < 10 ORDER BY id")
      checkIcebergNativeScan(
        "SELECT SUM(id) FROM s3_catalog.db.large_partitioned_test WHERE partition_id = 0")
      checkIcebergNativeScan(
        "SELECT SUM(id) FROM s3_catalog.db.large_partitioned_test WHERE partition_id IN (0, 50, 99)")

      spark.sql("DROP TABLE s3_catalog.db.large_partitioned_test PURGE")
    }
  }

  // The blob:// case additionally exercises the delete-matching invariant: data files and the
  // delete file's stored `file_path` both carry blob://, and the Iceberg path rewrites neither, so
  // the raw data_file_path and the delete file's raw recorded location match by exact string
  // compare. A scheme rewrite on either side would desync the two and silently leak deleted rows.
  Seq("s3_catalog" -> "mor_delete_test", "blob_catalog" -> "mor_delete_blob").foreach {
    case (catalog, table) =>
      test(s"MOR table with deletes in $catalog") {
        assume(icebergAvailable, "Iceberg not available in classpath")

        spark.sql(s"""
          CREATE TABLE $catalog.db.$table (
            id INT,
            name STRING,
            value DOUBLE
          ) USING iceberg
          TBLPROPERTIES (
            'write.delete.mode' = 'merge-on-read',
            'write.merge.mode' = 'merge-on-read'
          )
        """)

        spark.sql(s"""
          INSERT INTO $catalog.db.$table VALUES
          (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7),
          (4, 'Diana', 15.2), (5, 'Eve', 25.8)
        """)

        spark.sql(s"DELETE FROM $catalog.db.$table WHERE id IN (2, 4)")

        checkIcebergNativeScan(s"SELECT * FROM $catalog.db.$table ORDER BY id")

        spark.sql(s"DROP TABLE $catalog.db.$table")
      }
  }

  test("REST catalog credential vending rejects wrong credentials") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    val wrongCreds = Map(
      "s3.access-key-id" -> "WRONG_ACCESS_KEY",
      "s3.secret-access-key" -> "WRONG_SECRET_KEY",
      "s3.endpoint" -> minioContainer.getS3URL,
      "s3.region" -> "us-east-1",
      "client.region" -> "us-east-1",
      "s3.path-style-access" -> "true")
    val warehouse = s"s3a://$testBucketName/warehouse-bad-creds"

    withRESTCatalog(vendedCredentials = wrongCreds, warehouseLocation = Some(warehouse)) {
      (restUri, _, _) =>
        withSQLConf(
          "spark.sql.catalog.bad_cat" -> "org.apache.iceberg.spark.SparkCatalog",
          "spark.sql.catalog.bad_cat.catalog-impl" -> "org.apache.iceberg.rest.RESTCatalog",
          "spark.sql.catalog.bad_cat.uri" -> restUri,
          "spark.sql.catalog.bad_cat.warehouse" -> warehouse) {

          spark.sql("CREATE NAMESPACE bad_cat.db")

          // CREATE TABLE succeeds (metadata only, no S3 access needed)
          spark.sql("CREATE TABLE bad_cat.db.test (id INT) USING iceberg")

          // INSERT fails because S3FileIO uses the wrong vended credentials
          val e = intercept[Exception] {
            spark.sql("INSERT INTO bad_cat.db.test VALUES (1)")
          }
          assert(e.getMessage.contains("403"), s"Expected S3 403 error but got: ${e.getMessage}")
        }
    }
  }

  test("REST catalog credential vending with native Iceberg scan on S3") {
    assume(icebergAvailable, "Iceberg not available in classpath")

    val vendedCreds = Map(
      "s3.access-key-id" -> userName,
      "s3.secret-access-key" -> password,
      "s3.endpoint" -> minioContainer.getS3URL,
      "s3.region" -> "us-east-1",
      "client.region" -> "us-east-1",
      "s3.path-style-access" -> "true")
    val warehouse = s"s3a://$testBucketName/warehouse-vending"

    withRESTCatalog(vendedCredentials = vendedCreds, warehouseLocation = Some(warehouse)) {
      (restUri, _, _) =>
        withSQLConf(
          "spark.sql.catalog.vend_cat" -> "org.apache.iceberg.spark.SparkCatalog",
          "spark.sql.catalog.vend_cat.catalog-impl" -> "org.apache.iceberg.rest.RESTCatalog",
          "spark.sql.catalog.vend_cat.uri" -> restUri,
          "spark.sql.catalog.vend_cat.warehouse" -> warehouse,
          CometConf.COMET_EXPLAIN_FALLBACK_ENABLED.key -> "true") {

          spark.sql("CREATE NAMESPACE vend_cat.db")

          spark.sql("""
            CREATE TABLE vend_cat.db.simple (
              id INT, name STRING, value DOUBLE
            ) USING iceberg
          """)
          spark.sql("""
            INSERT INTO vend_cat.db.simple
            VALUES (1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7)
          """)
          checkIcebergNativeScan("SELECT * FROM vend_cat.db.simple ORDER BY id")

          spark.sql("DROP TABLE vend_cat.db.simple")
          spark.sql("DROP NAMESPACE vend_cat.db")
        }
    }
  }

  test("native Iceberg write signs with an explicit S3A provider list") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    // With fs.s3a.aws.credentials.provider set, iceberg-java's S3A writer signs with exactly that
    // list, and the native writer runs the same list through HadoopS3ACredentialProviderAdapter.
    // The catalog's hadoop.* override reaches the adapter only through the write proto.
    val providerCatalog = "s3a_provider_cat"
    withSQLConf(
      s"spark.sql.catalog.$providerCatalog" -> "org.apache.iceberg.spark.SparkCatalog",
      s"spark.sql.catalog.$providerCatalog.type" -> "hadoop",
      s"spark.sql.catalog.$providerCatalog.warehouse" ->
        s"s3a://$testBucketName/warehouse-s3a-provider",
      s"spark.sql.catalog.$providerCatalog.s3.endpoint" -> minioContainer.getS3URL,
      s"spark.sql.catalog.$providerCatalog.s3.region" -> "us-east-1",
      s"spark.sql.catalog.$providerCatalog.s3.path-style-access" -> "true",
      s"spark.sql.catalog.$providerCatalog.hadoop.fs.s3a.aws.credentials.provider" ->
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
      CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "true",
      CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
      val rows = "(1, 'Alice', 10.5), (2, 'Bob', 20.3), (3, 'Charlie', 30.7)"
      spark.sql(
        s"CREATE TABLE $providerCatalog.db.native_write (id INT, name STRING, value DOUBLE) " +
          "USING iceberg")
      val plans = capturePlans(spark) {
        spark.sql(s"INSERT INTO $providerCatalog.db.native_write VALUES $rows")
      }
      assert(
        plans.exists(plan =>
          collectWithSubqueries(plan) { case w: CometIcebergWriteExec => w }.nonEmpty),
        s"expected the native Iceberg write in:\n${plans.mkString("\n--\n")}")

      // The same rows through iceberg-java's writer, which uses the same provider list.
      withSQLConf(CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "false") {
        spark.sql(
          s"CREATE TABLE $providerCatalog.db.jvm_write (id INT, name STRING, value DOUBLE) " +
            "USING iceberg")
        spark.sql(s"INSERT INTO $providerCatalog.db.jvm_write VALUES $rows")
      }
      checkAnswer(
        spark.sql(s"SELECT * FROM $providerCatalog.db.native_write"),
        spark.sql(s"SELECT * FROM $providerCatalog.db.jvm_write"))

      spark.sql(s"DROP TABLE $providerCatalog.db.native_write")
      spark.sql(s"DROP TABLE $providerCatalog.db.jvm_write")
    }
  }

  private def wroteWithComet(plans: Seq[SparkPlan]): Boolean =
    plans.exists(p => collectWithSubqueries(p) { case w: CometIcebergWriteExec => w }.nonEmpty)

  test("S3-compatible Iceberg writes use the S3A credential provider mapping") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    assume(
      !VersionInfo.getVersion.startsWith("3.3."),
      "S3A provider mappings require Hadoop 3.4+")
    val bucket = "alias-mapped-provider"
    createBucketIfNotExists(bucket)
    withTempIcebergDir { warehouse =>
      val catalog = "alias_mapped_provider_cat"
      val credentials = s"spark.sql.catalog.$catalog.hadoop.fs.s3a.bucket.$bucket.aws.credentials"
      val original = classOf[BlobOnlyCredentialsProvider].getName
      val simple = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
      val nativeTable = s"$catalog.db.native_write"
      val jvmTable = s"$catalog.db.jvm_write"

      withSQLConf(
        s"spark.sql.catalog.$catalog" -> "org.apache.iceberg.spark.SparkCatalog",
        s"spark.sql.catalog.$catalog.type" -> "hadoop",
        s"spark.sql.catalog.$catalog.warehouse" -> warehouse.getAbsolutePath,
        s"$credentials.provider" -> original,
        s"$credentials.provider.mapping" -> s"$original=$simple",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "false",
        CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "true",
        CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
        spark.sql(
          s"CREATE TABLE $nativeTable (id INT) USING iceberg " +
            s"TBLPROPERTIES ('write.data.path'='blob://$bucket/native')")
        spark.sql(
          s"CREATE TABLE $jvmTable (id INT) USING iceberg " +
            s"TBLPROPERTIES ('write.data.path'='blob://$bucket/jvm')")
        val plans = capturePlans(spark) { spark.sql(s"INSERT INTO $nativeTable VALUES (1), (2)") }
        assert(wroteWithComet(plans), plans.mkString("\n--\n"))
        withSQLConf(CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "false") {
          spark.sql(s"INSERT INTO $jvmTable VALUES (1), (2)")
        }
        checkAnswer(spark.table(nativeTable), spark.table(jvmTable))
      }
    }
  }

  test("S3-compatible Iceberg writes fall back for unsupported endpoints or providers") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val uriAwareProvider = classOf[BlobOnlyCredentialsProvider].getName
    Seq("endpoint", "provider", "expanded-provider").foreach { name =>
      val bucket = s"alias-$name-bucket"
      createBucketIfNotExists(bucket)
      withTempIcebergDir { warehouse =>
        val catalog = s"alias_${name.replace('-', '_')}_cat"
        val table = s"$catalog.db.target"
        val hadoop = s"spark.sql.catalog.$catalog.hadoop"
        val bucketProvider = s"$hadoop.fs.s3a.bucket.$bucket.aws.credentials.provider"
        val settings = name match {
          case "endpoint" => Seq(s"$hadoop.fs.blob.$bucket.endpoint" -> "http://127.0.0.1:1")
          case "provider" => Seq(bucketProvider -> uriAwareProvider)
          case "expanded-provider" =>
            Seq(
              s"$hadoop.fs.s3a.aws.credentials.provider" ->
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
              bucketProvider -> uriAwareProvider,
              s"$bucketProvider.mapping" ->
                s"$uriAwareProvider=$${fs.s3a.aws.credentials.provider}")
        }
        withSQLConf(
          (settings ++ Seq(
            s"spark.sql.catalog.$catalog" -> "org.apache.iceberg.spark.SparkCatalog",
            s"spark.sql.catalog.$catalog.type" -> "hadoop",
            s"spark.sql.catalog.$catalog.warehouse" -> warehouse.getAbsolutePath,
            s"$hadoop.fs.s3a.bucket.$bucket.endpoint" -> minioContainer.getS3URL,
            CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "false",
            CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "true",
            CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true")): _*) {
          spark.sql(
            s"CREATE TABLE $table (id INT) USING iceberg " +
              s"TBLPROPERTIES ('write.data.path'='blob://$bucket/data')")
          val plans = capturePlans(spark) {
            spark.sql(s"INSERT INTO $table VALUES (1)")
          }
          assert(!wroteWithComet(plans), plans.mkString("\n--\n"))
          assert(spark.table(table).collect().map(_.getInt(0)).toSeq == Seq(1))
        }
      }
    }
  }

  test("S3-compatible Iceberg writes preserve alias paths and clean up failed attempts") {
    assume(icebergAvailable, "Iceberg not available in classpath")
    val bucket = "alias.write-bucket"
    createBucketIfNotExists(bucket)
    withTempIcebergDir { warehouse =>
      val catalog = "alias_write_cat"
      val hadoop = s"spark.sql.catalog.$catalog.hadoop"
      val nativeTable = s"$catalog.db.alias_native"
      val jvmTable = s"$catalog.db.alias_jvm"
      val nativeData = s"blob://$bucket/native/data"
      val optIn = s"$hadoop.${CometConf.COMET_S3_COMPLIANT_SCHEMES_KEY}"

      def parquetKeys: Set[String] = withS3Client { client =>
        val request = ListObjectsV2Request.builder().bucket(bucket).build()
        client
          .listObjectsV2Paginator(request)
          .contents()
          .iterator()
          .asScala
          .map(_.key())
          .filter(_.endsWith(".parquet"))
          .toSet
      }

      withSQLConf(
        s"spark.sql.catalog.$catalog" -> "org.apache.iceberg.spark.SparkCatalog",
        s"spark.sql.catalog.$catalog.type" -> "hadoop",
        s"spark.sql.catalog.$catalog.warehouse" -> warehouse.getAbsolutePath,
        optIn -> " BLOB ",
        s"$hadoop.fs.s3a.endpoint" -> "http://127.0.0.1:1",
        s"$hadoop.fs.s3a.bucket.$bucket.endpoint" -> minioContainer.getS3URL,
        s"$hadoop.fs.s3a.bucket.$bucket.other.endpoint" -> "http://127.0.0.1:2",
        s"$hadoop.fs.s3a.bucket.$bucket.aws.credentials.provider" ->
          "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "false",
        CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "true",
        CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key -> "true") {
        spark.sql(
          s"CREATE TABLE $nativeTable (id INT, name STRING) USING iceberg " +
            s"TBLPROPERTIES ('write.data.path'='$nativeData')")
        spark.sql(
          s"CREATE TABLE $jvmTable (id INT, name STRING) USING iceberg " +
            s"TBLPROPERTIES ('write.data.path'='blob://$bucket/jvm/data')")

        for ((command, rows) <- Seq(
            "INSERT INTO" -> "(1, 'Alice')",
            "INSERT OVERWRITE" -> "(2, 'Bob')")) {
          val plans = capturePlans(spark) {
            spark.sql(s"$command $nativeTable VALUES $rows")
          }
          assert(wroteWithComet(plans), plans.mkString("\n--\n"))
          withSQLConf(CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key -> "false") {
            spark.sql(s"$command $jvmTable VALUES $rows")
          }
          checkAnswer(spark.table(nativeTable), spark.table(jvmTable))
          val paths = spark.sql(s"SELECT file_path FROM $nativeTable.files").collect()
          assert(paths.nonEmpty && paths.forall(_.getString(0).startsWith(s"$nativeData/")))
        }

        val before = parquetKeys
        val keysBeforeHandoff = new AtomicReference[Set[String]](Set.empty)
        val (nativeAbortPlans, nativeAbortError) = CometIcebergWriteExec
          .withPreNativeHandoffFailpoint { () =>
            keysBeforeHandoff.set(parquetKeys)
            throw new IllegalStateException("injected alias write failure before handoff")
          } {
            captureFailedPlans(spark) {
              spark.sql(s"INSERT OVERWRITE $nativeTable VALUES (3, 'Carol')")
            }
          }
        assert(nativeAbortError.nonEmpty && wroteWithComet(nativeAbortPlans))
        assert((keysBeforeHandoff.get() -- before).exists(_.startsWith("native/data/")))
        assert(parquetKeys == before)

        val writtenPaths = new AtomicReference[Seq[String]](Seq.empty)
        val (failedPlans, error) = CometIcebergWriteExec.withPostNativeHandoffFailpoint { paths =>
          writtenPaths.set(paths)
          throw new IllegalStateException("injected alias write failure")
        } {
          captureFailedPlans(spark) {
            spark.sql(s"INSERT OVERWRITE $nativeTable VALUES (3, 'Carol')")
          }
        }
        assert(error.nonEmpty && wroteWithComet(failedPlans))
        assert(
          writtenPaths.get().nonEmpty && writtenPaths.get().forall(_.startsWith(s"$nativeData/")))
        assert(parquetKeys == before)
        checkAnswer(spark.table(nativeTable), spark.table(jvmTable))

        withSQLConf(optIn -> "") {
          val plans = capturePlans(spark) {
            spark.sql(s"INSERT INTO $nativeTable VALUES (4, 'Dana')")
          }
          assert(!wroteWithComet(plans), plans.mkString("\n--\n"))
        }
        assert(spark.table(nativeTable).count() == 2L)
      }
    }
  }
}
