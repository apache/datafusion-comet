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

import java.net.URI

import scala.jdk.CollectionConverters._

import org.apache.iceberg.{PartitionData, Table}
import org.apache.iceberg.aws.s3.S3FileIO
import org.apache.iceberg.hadoop.HadoopFileIO
import org.apache.iceberg.io.FileIO
import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.comet.CometIcebergWriteExec

import org.apache.comet.iceberg.IcebergReflection

import software.amazon.awssdk.services.s3.model.ListObjectsV2Request

class CometIcebergWriteToS3Suite extends CometS3TestBase with CometIcebergTestBase {
  override protected def icebergAvailable: Boolean = super[CometIcebergTestBase].icebergAvailable

  override protected val testBucketName = "iceberg-object-storage"
  private val s3FileIOCatalog = "s3_file_io"
  private val catalogs: Seq[(String, Class[_ <: FileIO])] =
    Seq("hadoop_file_io" -> classOf[HadoopFileIO], s3FileIOCatalog -> classOf[S3FileIO])

  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf
      .set(CometConf.COMET_ENABLED.key, "true")
      .set(CometConf.COMET_EXEC_ENABLED.key, "true")
      .set(CometConf.COMET_EXEC_LOCAL_TABLE_SCAN_ENABLED.key, "true")
      .set(CometConf.COMET_ICEBERG_NATIVE_WRITE_ENABLED.key, "true")
    catalogs.foreach { case (catalog, ioClass) =>
      val prefix = s"spark.sql.catalog.$catalog"
      conf.set(prefix, "org.apache.iceberg.spark.SparkCatalog")
      conf.set(s"$prefix.type", "hadoop")
      conf.set(s"$prefix.warehouse", s"s3a://$testBucketName/$catalog")
      conf.set(s"$prefix.io-impl", ioClass.getName)
      applyS3CatalogProps(conf, catalog)
    }
    conf
      .set(s"spark.sql.catalog.$s3FileIOCatalog.client.region", "us-east-1")
      .set(s"spark.sql.catalog.$s3FileIOCatalog.s3.access-key-id", userName)
      .set(s"spark.sql.catalog.$s3FileIOCatalog.s3.secret-access-key", password)
  }

  for {
    (catalog, ioClass) <- catalogs
    includePartitions <- Seq(true, false)
  } {
    test(
      s"native Iceberg object storage write to MinIO using ${ioClass.getSimpleName} " +
        s"with partition paths=$includePartitions") {
      assume(icebergAvailable, "Iceberg not available in classpath")
      val name = s"object_storage_$includePartitions"
      val tableName = s"$catalog.db.$name"
      spark.sql(s"""
        CREATE TABLE $tableName (id INT, region STRING, amount DOUBLE) USING iceberg
        PARTITIONED BY (region)
        TBLPROPERTIES ('format-version'='2', 'write.object-storage.enabled'='true',
          'write.object-storage.partitioned-paths'='$includePartitions')
      """)
      try {
        val plans = capturePlans(spark) {
          spark.sql(
            s"INSERT INTO $tableName VALUES (1, '台中', 10.5), " +
              "(2, '東京', 20.5), (3, '台中', 30.5)")
        }
        assert(
          plans.exists(plan =>
            collectWithSubqueries(plan) { case writer: CometIcebergWriteExec =>
              writer
            }.nonEmpty),
          s"expected CometIcebergWriteExec in:\n${plans.mkString("\n--\n")}")

        withSQLConf(CometConf.COMET_ICEBERG_NATIVE_ENABLED.key -> "false") {
          checkAnswer(
            spark.sql(s"SELECT * FROM $tableName"),
            Seq(Row(1, "台中", 10.5), Row(2, "東京", 20.5), Row(3, "台中", 30.5)))
        }

        val table = loadIcebergTable(spark, catalog, "db", name).asInstanceOf[Table]
        val fileIO = table.io()
        assert(ioClass.isInstance(fileIO), s"expected ${ioClass.getName}, got ${fileIO.getClass}")
        val layout = IcebergReflection.resolveWriteLocationLayout(table).toOption.get
        assert(
          layout.objectStorage.contains(
            IcebergReflection.ObjectStorageLayout(includePartitions, None)))
        val root = URI.create(layout.dataLocation)
        assert(root.getScheme == "s3a" && root.getHost == testBucketName)
        val provider = table.locationProvider()
        val spec = table.spec()
        val files = spark
          .sql(s"SELECT content, file_path, partition.region FROM $tableName.files")
          .collect()
          .toSeq
        assert(files.map(_.getString(2)).toSet == Set("台中", "東京"))
        val paths = files.map { file =>
          assert(file.getInt(0) == 0, file)
          val path = file.getString(1)
          assert(path.startsWith(s"${layout.dataLocation}/"), path)
          val relative = path.stripPrefix(s"${layout.dataLocation}/")
          val partition = new PartitionData(spec.partitionType())
          partition.set(0, file.getString(2))
          val partitionPath = spec.partitionToPath(partition)
          val basename = relative.substring(relative.lastIndexOf('/') + 1)
          val filename = if (includePartitions) {
            assert(
              relative.matches(s"[01]{4}/[01]{4}/[01]{4}/[01]{8}/$partitionPath/[^/]+\\.parquet"),
              path)
            basename
          } else {
            assert(relative.matches("[01]{4}/[01]{4}/[01]{4}/[01]{8}-[^/]+\\.parquet"), path)
            basename.substring(9)
          }
          val expected = provider.newDataLocation(spec, partition, filename)
          assert(path == expected, s"$path != $expected")
          val input = fileIO.newInputFile(path).newStream()
          try assert(input.read() >= 0, path)
          finally input.close()
          path
        }

        def objectKeys: Set[String] = withS3Client { client =>
          val request = ListObjectsV2Request
            .builder()
            .bucket(testBucketName)
            .prefix(root.getRawPath.stripPrefix("/") + "/")
            .build()
          // S3A can recreate an empty parent directory marker when it deletes a data file.
          client
            .listObjectsV2(request)
            .contents()
            .asScala
            .map(_.key())
            .filterNot(_.endsWith("/"))
            .toSet
        }
        assert(
          objectKeys == paths.map(path => URI.create(path).getRawPath.stripPrefix("/")).toSet)
        paths.foreach(fileIO.deleteFile)
        assert(objectKeys.isEmpty)
      } finally spark.sql(s"DROP TABLE $tableName")
    }
  }
}
