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

package org.apache.spark.sql.comet

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.execution.datasources.HadoopFsRelation
import org.apache.spark.util.ThreadUtils

import org.apache.comet.rules.CometScanContrib

object ScanRowUpperBound {
  // Use the scan's cached file listing before dynamic pruning and splitting. A file appearing
  // twice in that listing can contribute twice. A file split across tasks contributes only once.
  private[comet] def apply(relation: HadoopFsRelation, files: Seq[Path]): Option[BigInt] =
    if (CometScanExec.isFileFormatSupported(relation.fileFormat)) {
      parquet(relation, files)
    } else {
      CometScanContrib.rowUpperBound(relation, files)
    }

  /** Physical Parquet rows, including any rows that the reader will subsequently discard. */
  def parquet(relation: HadoopFsRelation, files: Seq[Path]): Option[BigInt] = {
    // Bound additional planning I/O. Never sample or reuse counts across snapshots.
    if (files.size > 4096) return None
    val conf = relation.sparkSession.sessionState.newHadoopConfWithOptions(relation.options)
    val counts = ThreadUtils
      .parmap(files.distinct, "comet-rollup-footer", 8) { path =>
        val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))
        try {
          val rows = reader.getFooter.getBlocks.asScala.iterator.map { block =>
            val count = block.getRowCount
            require(count >= 0, "Invalid Parquet row count")
            BigInt(count)
          }.sum
          path -> rows
        } finally reader.close()
      }
      .toMap
    Some(files.iterator.map(counts).sum)
  }
}
