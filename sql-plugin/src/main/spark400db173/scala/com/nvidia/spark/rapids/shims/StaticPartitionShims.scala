/*
 * Copyright (c) 2024-2026, NVIDIA CORPORATION.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*** spark-rapids-shim-json-lines
{"spark":["400db173","410db183"],"carryForward":"none"}
spark-rapids-shim-json-lines ***/
package com.nvidia.spark.rapids.shims

import scala.util.Try

import com.databricks.sql.transaction.tahoe.files.TahoeFileIndexWithStaticPartitions
import com.nvidia.spark.rapids.perf.ScanSplitHeuristic

import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.FilePartition
import org.apache.spark.sql.execution.datasources.HadoopFsRelation
import org.apache.spark.sql.execution.datasources.PartitionDirectory
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.rapids.shims.FilePartitionShims
import org.apache.spark.sql.rapids.GpuFileSourceScanExec

object StaticPartitionShims {
  private val PRORATE_ENABLED = "spark.databricks.sql.files.prorateMaxPartitionBytes.enabled"
  private val PRORATE_UBOUND = "spark.databricks.sql.files.prorateMaxPartitionBytes.ubound"

  def getPartitionPlanningScan(scan: FileSourceScanExec): Option[FileSourceScanExec] = {
    if (scan.relation.fileFormat.isInstanceOf[CSVFileFormat]) Some(scan) else None
  }

  def getPartitions(scan: GpuFileSourceScanExec): Option[Seq[FilePartition]] = {
    getStaticPartitions(scan.relation).orElse {
      scan.partitionPlanningScan.map(FilePartitionShims.getCsvPartitions(_, scan))
    }
  }

  /** Get the static partitions associated with a relation, if any. */
  def getStaticPartitions(relation: HadoopFsRelation): Option[Seq[FilePartition]] = {
    relation.location match {
      case t: TahoeFileIndexWithStaticPartitions => Some(t.getStaticPartitions)
      case _ => None
    }
  }

  /**
   * The split size for a non-bucketed scan of `selected`: Spark's, raised for a Parquet scan
   * that reads only some of the columns as the Databricks CPU scan raises it (see
   * spark.cudf.sql.format.parquet.prorateMaxPartitionBytes.enabled), but at most to the GPU's
   * own ubound, which is below the Databricks default. Spark's
   * `FilePartition.maxSplitBytes` does not prorate, so without this a GPU scan of a few columns
   * of large files reads one file per task. Like Spark's, the size is at most the listed bytes
   * per core, so a small scan keeps its parallelism, and it is never below Spark's.
   */
  def maxSplitBytes(scan: GpuFileSourceScanExec, selected: Array[PartitionDirectory]): Long = {
    val spark = scan.relation.sparkSession
    val sparkSplit = FilePartition.maxSplitBytes(spark, selected)
    val sqlConf = spark.sessionState.conf
    // Each row size is the sum of the columns' DataType.defaultSize, as Spark estimates it.
    val readRowSize = math.max(scan.requiredSchema.defaultSize, 1)
    val fileRowSize = scan.relation.dataSchema.defaultSize
    val prorate = scan.rapidsConf.isParquetProrateMaxPartitionBytesEnabled &&
      scan.relation.fileFormat.isInstanceOf[ParquetFileFormat] && fileRowSize > readRowSize &&
      Try(sqlConf.getConfString(PRORATE_ENABLED).toBoolean).getOrElse(false)
    if (prorate) {
      val dbrUbound = Try(JavaUtils.byteStringAsBytes(sqlConf.getConfString(PRORATE_UBOUND)))
        .getOrElse(sqlConf.filesMaxPartitionBytes)
      val ubound = math.min(dbrUbound, scan.rapidsConf.parquetProrateMaxPartitionBytesUbound)
      val prorated = math.min(ubound,
        (BigDecimal(sqlConf.filesMaxPartitionBytes) * fileRowSize / readRowSize).toLong)
      val openCost = sqlConf.filesOpenCostInBytes
      val totalBytes = selected.iterator.flatMap(_.files.iterator.map(_.getLen + openCost)).sum
      val bytesPerCore = totalBytes / ScanSplitHeuristic.minPartitionNum(spark)
      math.max(sparkSplit, math.min(prorated, math.max(openCost, bytesPerCore)))
    } else {
      sparkSplit
    }
  }
}
