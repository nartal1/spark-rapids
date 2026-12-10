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

import com.databricks.sql.DatabricksSQLConf
import com.databricks.sql.transaction.tahoe.files.TahoeBatchFileIndex
import com.databricks.sql.transaction.tahoe.files.TahoeFileIndexWithStaticPartitions

import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.FilePartition
import org.apache.spark.sql.execution.datasources.HadoopFsRelation
import org.apache.spark.sql.execution.datasources.PartitionDirectory
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.parquet.DatabricksSpecificParquetRecordReaderBase
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.rapids.shims.FilePartitionShims
import org.apache.spark.sql.rapids.GpuFileSourceScanExec
import org.apache.spark.sql.types.{LongType, StructField, StructType}

object StaticPartitionShims {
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
   * The split size for a non-bucketed scan of `selected`: Spark's, or for a Parquet scan that
   * reads only some of the columns, the split size the Databricks CPU scan prorates it to (see
   * [[databricksProratedSplitBytes]]). Spark's `FilePartition.maxSplitBytes` does not prorate,
   * so without this a GPU scan of a few columns of large files reads one file per task.
   */
  def maxSplitBytes(scan: GpuFileSourceScanExec, selected: Array[PartitionDirectory]): Long = {
    val prorated = if (scan.rapidsConf.isParquetProrateMaxPartitionBytesEnabled &&
        scan.relation.fileFormat.isInstanceOf[ParquetFileFormat]) {
      databricksProratedSplitBytes(scan.relation, scan.requiredSchema, selected)
    } else {
      None
    }
    prorated.getOrElse(FilePartition.maxSplitBytes(scan.relation.sparkSession, selected))
  }

  private val internalColumnNames = Set(
    DatabricksSpecificParquetRecordReaderBase.ROW_INDEX_COLUMN_NAME,
    DatabricksSpecificParquetRecordReaderBase.SKIP_COLUMN_NAME)

  private def rowSize(fields: Seq[StructField]): Long =
    fields.map(_.dataType.defaultSize.toLong).sum

  /**
   * The split size the Databricks CPU scan uses for a Parquet scan of `selected` that reads
   * `requiredSchema` of `relation`, when it prorates the split size by the columns read, and
   * None when it does not. This follows the Databricks scan's own rule: with
   * spark.databricks.sql.files.prorateMaxPartitionBytes.enabled and a relation whose file index
   * does not disable proration, spark.sql.files.maxPartitionBytes times the ratio, rounded down,
   * of the estimated row sizes of the table's columns and of the columns read, at most the
   * listed bytes per core divided by spark.databricks.sql.files.prorateMaxPartitionBytes.
   * parallelismFactor and at most spark.databricks.sql.files.prorateMaxPartitionBytes.ubound,
   * and then at most the bytes per core. It does not prorate a scan too small to have that many
   * bytes per core, and the split size is then Spark's.
   */
  def databricksProratedSplitBytes(
      relation: HadoopFsRelation,
      requiredSchema: StructType,
      selected: Seq[PartitionDirectory]): Option[Long] = {
    val spark = relation.sparkSession
    val conf = spark.sessionState.conf
    val disabled = relation.location match {
      case t: TahoeBatchFileIndex => t.disableScanTaskProration
      case _ => false
    }
    val dataFields = relation.dataSchema.fields.toSeq.filterNot(f => internalColumnNames(f.name))
    if (!conf.getConf(DatabricksSQLConf.FILES_PRORATE_MAX_PARTITION_BYTES_ENABLED) || disabled ||
        dataFields.isEmpty) {
      return None
    }
    val dataSize = if (conf.getConf(
        DatabricksSQLConf.Optimizer.STRUCT_SIZE_IN_BYTES_ESTIMATE_INCLUDE_SCHEMA_PRUNING)) {
      val (num, den) = relation.schemaPruningFactor(true)
      (BigInt(rowSize(dataFields)) * den / num).toLong
    } else {
      rowSize(dataFields)
    }
    val readFields = requiredSchema.fields.toSeq.filterNot(f => internalColumnNames(f.name))
    val readSize =
      if (readFields.nonEmpty) rowSize(readFields) else math.min(LongType.defaultSize, dataSize)
    if (dataSize == readSize) {
      return None
    }
    val openCost = conf.filesOpenCostInBytes
    val totalBytes = selected.iterator.flatMap(_.files.iterator)
      .map(f => f.getLen * relation.compressorFactor + openCost).sum
    val parallelism = math.min(
      conf.getConf(DatabricksSQLConf.AdaptiveExecution
        .ADAPTIVE_PARALLELISM_MAX_PARALLELISM_FOR_DATASOURCESCANEXEC),
      spark.sharedState.adaptiveParallelism.defaultParallelism)
    val bytesPerCore = totalBytes.toLong / parallelism
    val factor =
      conf.getConf(DatabricksSQLConf.FILES_PRORATE_MAX_PARTITION_BYTES_PARALLELISM_FACTOR)
    val cap = math.min((bytesPerCore / factor).toInt.toLong,
      conf.getConf(DatabricksSQLConf.FILES_PRORATE_MAX_PARTITION_BYTES_UBOUND))
    val maxPartitionBytes = conf.filesMaxPartitionBytes
    if (maxPartitionBytes >= cap) {
      return None
    }
    val prorated =
      if (readSize == 0) cap else math.min(maxPartitionBytes * (dataSize / readSize), cap)
    Some(math.min(prorated, math.max(openCost, bytesPerCore)))
  }
}
