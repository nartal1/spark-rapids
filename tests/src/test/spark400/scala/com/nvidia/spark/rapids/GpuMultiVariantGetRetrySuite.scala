/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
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
{"spark":["400","420"],"carryForward":"all"}
{"spark":["400db173","410db183"],"carryForward":"none"}
spark-rapids-shim-json-lines ***/
package com.nvidia.spark.rapids

import java.util.Arrays

import ai.rapids.cudf.{ColumnVector, DType, HostColumnVector, Rmm}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.RmmSpark

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSeq,
  BoundReference, ExprId, Literal}
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, IntegerType, StringType, VariantType}
import org.apache.spark.sql.vectorized.ColumnarBatch

class GpuMultiVariantGetRetrySuite extends RmmSparkRetrySuiteBase {
  private val NumRows = 500
  private val v = AttributeReference("v", VariantType)(ExprId(10))
  // Keys "id" and "s".
  private val metadata = Array[Byte](1, 2, 0, 2, 3, 'i'.toByte, 'd'.toByte, 's'.toByte)

  // {"id": i % 100, "s": "r" + i % 10}
  private def row(i: Int): Array[Byte] = {
    val s = s"r${i % 10}".getBytes("UTF-8")
    Array[Byte](2, 2, 0, 1, 0, 2, (3 + s.length).toByte, 12, (i % 100).toByte,
      ((s.length << 2) | 1).toByte) ++ s
  }

  private val byteListType = new HostColumnVector.ListType(
    true, new HostColumnVector.BasicType(false, DType.UINT8))

  private def byteLists(rows: Seq[Array[Byte]]): ColumnVector =
    ColumnVector.fromLists(byteListType, rows.map(b => Arrays.asList(b.map(Byte.box): _*)): _*)

  private def newSpillable(): SpillableColumnarBatch = {
    val rows = (0 until NumRows).map(row)
    val variant = withResource(byteLists(rows)) { values =>
      withResource(byteLists(rows.map(_ => metadata))) { metas =>
        ColumnVector.makeStruct(NumRows, values, metas)
      }
    }
    val batch = new ColumnarBatch(Array(new GpuColumnVector(VariantType, variant)), NumRows)
    SpillableColumnarBatch(batch, SpillPriorities.ACTIVE_ON_DECK_PRIORITY)
  }

  private def get(path: String, dt: DataType): GpuVariantGet = {
    val cpu = VariantGet(BoundReference(0, VariantType, nullable = true), Literal(path), dt,
      failOnError = false, timeZoneId = Some("UTC"))
    GpuVariantGet(v, path, dt, cpu)
  }

  // "$.s" as an int needs the CPU bridge for every batch.
  private def exprs: Seq[GpuExpression] = Seq(
    GpuAlias(get("$.id", IntegerType), "id")(),
    GpuAlias(get("$.s", StringType), "s")(),
    GpuAlias(get("$.s", IntegerType), "s_int")())

  private def bind(): GpuTieredProject = {
    val tiered = GpuBindReferences.bindGpuReferencesTieredNoMetrics(exprs, AttributeSeq(Seq(v)),
      new SQLConf)
    assert(tiered.exprTiers.flatten.exists(_.find(_.isInstanceOf[GpuMultiVariantGet]).isDefined))
    assert(tiered.areAllRetryable)
    tiered
  }

  private def assertExpected(cb: ColumnarBatch): Unit = {
    assert(cb.numRows() == NumRows)
    def host[T](col: Int)(f: HostColumnVector => T): T =
      withResource(cb.column(col).asInstanceOf[GpuColumnVector].getBase.copyToHost())(f)
    host(0)(h => (0 until NumRows).foreach(i => assert(h.getInt(i) == i % 100)))
    host(1)(h => (0 until NumRows).foreach(i => assert(h.getJavaString(i) == s"r${i % 10}")))
    host(2)(h => (0 until NumRows).foreach(i => assert(h.isNull(i))))
  }

  test("combined extractions give the same result after a retry") {
    val tiered = bind()
    val sb = newSpillable()
    RmmSpark.forceRetryOOM(RmmSpark.getCurrentThreadId, 1,
      RmmSpark.OomInjectionType.GPU.ordinal, 0)
    withResource(tiered.projectAndCloseWithRetrySingleBatch(sb))(assertExpected)
    assert(RmmSpark.getAndResetNumRetryThrow(1) > 0)
  }

  test("combined extractions give the same result after a split and retry") {
    val tiered = bind()
    val sb = newSpillable()
    RmmSpark.forceSplitAndRetryOOM(RmmSpark.getCurrentThreadId, 1,
      RmmSpark.OomInjectionType.GPU.ordinal, 0)
    withResource(tiered.projectAndCloseWithRetrySingleBatch(sb))(assertExpected)
    assert(RmmSpark.getAndResetNumSplitRetryThrow(1) > 0)
  }

  test("OOMs at any point of a multi-path evaluation retry without leaking") {
    // $.id and $.s share one call. Injecting after a growing number of allocations lands the
    // OOM in the extraction, the decoders, the checks and the CPU bridge's input in turn.
    val conf = new SQLConf
    conf.setConfString(RapidsConf.VARIANT_MULTI_FIELD_MAX_PATHS_PER_CALL.key, "2")
    SQLConf.withExistingConf(conf) {
      val tiered = GpuBindReferences.bindGpuReferencesTieredNoMetrics(exprs,
        AttributeSeq(Seq(v)), conf)
      val multi = tiered.exprTiers.flatten.flatMap(_.collect { case m: GpuMultiVariantGet => m })
      assert(multi.length == 1 && multi.head.fields.map(_.path).distinct.length == 2)
      Seq(0, 1, 2, 3, 5, 8, 13, 21).foreach { skip =>
        withClue(s"skip=$skip") {
          val before = Rmm.getTotalBytesAllocated
          val sb = newSpillable()
          RmmSpark.forceRetryOOM(RmmSpark.getCurrentThreadId, 1,
            RmmSpark.OomInjectionType.GPU.ordinal, skip)
          withResource(tiered.projectAndCloseWithRetrySingleBatch(sb))(assertExpected)
          assert(RmmSpark.getAndResetNumRetryThrow(1) > 0)
          assert(Rmm.getTotalBytesAllocated == before)
        }
      }
    }
  }
}
