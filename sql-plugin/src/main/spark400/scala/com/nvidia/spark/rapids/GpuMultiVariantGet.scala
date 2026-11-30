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

import java.util.Optional

import scala.collection.immutable.BitSet
import scala.collection.mutable

import ai.rapids.cudf.{ColumnVector, ColumnView, DType}
import com.nvidia.spark.Retryable
import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}
import com.nvidia.spark.rapids.RapidsPluginImplicits._

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{CreateNamedStruct, Expression, Literal,
  NamedExpression}
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.rapids.catalyst.expressions.{GpuExpressionCombiner,
  GpuExpressionEquals}
import org.apache.spark.sql.types.{DataType, StructField, StructType}

/** One combined extraction: its path, its target type and Spark's expression for it. */
case class VariantFieldSpec(path: String, dataType: DataType, cpuFallback: VariantGet)

/**
 * Groups `GpuVariantGet`s over semantically equal inputs that convert other stored types the
 * same way. Each distinct extraction gets a dense slot in one shared `GpuMultiVariantGet`, and is
 * replaced by a `GpuMultiVariantGetField` of its slot.
 * Without the multi-path cuDF API no two combiners are equal, so nothing is combined.
 */
class VariantGetCombiner(private val exp: GpuVariantGet) extends GpuExpressionCombiner {
  // Asked once per combiner, so grouping costs no reflection per comparison.
  private val combinable = GpuVariantGet.isVariantMultiFieldCudfAvailable
  private val toCombine = mutable.LinkedHashMap.empty[GpuExpressionEquals, Int]
  private var built = false
  addExpression(exp)

  override def toString: String = s"VariantGetCombiner $toCombine"

  override def hashCode: Int = "GpuVariantGet".hashCode + exp.child.semanticHash() * 17

  override def equals(o: Any): Boolean = o match {
    case other: VariantGetCombiner =>
      combinable && other.combinable && exp.coercion == other.exp.coercion &&
        exp.child.semanticEquals(other.exp.child)
    case _ => false
  }

  override def addExpression(e: Expression): Unit = {
    // The shared expression is built from the members on first use, so they must not change
    // after. Each grouping pass creates its own combiners, so this holds within the framework.
    require(!built, s"cannot add $e after the combined Variant extraction was built")
    val key = GpuExpressionEquals(e)
    if (!toCombine.contains(key)) {
      toCombine.put(key, toCombine.size)
    }
  }

  override def useCount: Int = toCombine.size

  private lazy val multiGet: GpuMultiVariantGet = {
    built = true
    val fields = toCombine.toSeq.sortBy(_._2).map { case (key, _) =>
      val get = key.e.asInstanceOf[GpuVariantGet]
      VariantFieldSpec(get.path, get.dataType, get.cpuFallback)
    }
    val conf = SQLConf.get
    GpuMultiVariantGet(exp.child, fields)(
      RapidsConf.VARIANT_MULTI_FIELD_MAX_PATHS_PER_CALL.get(conf),
      GpuMultiVariantGet.maxExtraBytesPerCall(conf), exp.coercion)
  }

  override def getReplacementExpression(e: Expression): Option[Expression] = {
    toCombine.get(GpuExpressionEquals(e)).map { slot =>
      GpuMultiVariantGetField(multiGet, slot)
    }
  }
}

/**
 * Evaluates several `try_variant_get` extractions over one Variant input into a struct with one
 * field per extraction. Each field gives the same result as its own `GpuVariantGet`: a field
 * that needs Spark's semantics for any row is evaluated on the CPU, together with the other such
 * fields of the batch, while the rest stay on the GPU. Every field converts values stored as
 * another type as `coercion` says.
 */
case class GpuMultiVariantGet(child: Expression, fields: Seq[VariantFieldSpec])(
    private[rapids] val maxPathsPerCall: Int,
    private[rapids] val maxExtraBytesPerCall: Long,
    private[rapids] val coercion: VariantCoercion = VariantCoercion.Off)
  extends GpuUnaryExpression
  with Retryable
  with GpuMetricsInjectable
  with Logging {

  override def otherCopyArgs: Seq[AnyRef] =
    Seq(Int.box(maxPathsPerCall), Long.box(maxExtraBytesPerCall), coercion)

  override def dataType: StructType = StructType(fields.zipWithIndex.map { case (field, i) =>
    StructField(GpuMultiVariantGet.fieldName(i), field.dataType, nullable = true)
  })

  override def nullable: Boolean = false
  override def hasSideEffects: Boolean = true
  override def prettyName: String = "multi_variant_get"

  private var bridgeMetrics: Map[String, GpuMetric] = Map.empty

  // One bridge per set of fields that fell back, so each is generated once. Few distinct sets
  // occur in practice; past the cap a bridge is built for the batch and not kept, which costs
  // generating its projection again for every such batch.
  @transient private lazy val bridges = mutable.HashMap.empty[BitSet, GpuCpuBridgeExpression]
  @transient private var bridgeCacheFull = false

  private[rapids] def cachedBridgeCount: Int = bridges.synchronized(bridges.size)

  override def injectMetrics(metrics: Map[String, GpuMetric]): Unit = bridges.synchronized {
    bridgeMetrics = metrics
    bridges.values.foreach(_.injectMetrics(metrics))
  }

  private[rapids] def bridgeFor(slots: Seq[Int]): GpuCpuBridgeExpression = bridges.synchronized {
    val key = BitSet(slots: _*)
    bridges.getOrElse(key, {
      val inputRef = GpuBoundReference(0, child.dataType, child.nullable)(
        NamedExpression.newExprId, "_variant")
      val struct = CreateNamedStruct(slots.flatMap { i =>
        Seq(Literal(GpuMultiVariantGet.fieldName(i)), fields(i).cpuFallback)
      })
      val bridge = GpuCpuBridgeExpression(Seq(inputRef), struct, struct.dataType, false)
      bridge.injectMetrics(bridgeMetrics)
      if (bridges.size < GpuMultiVariantGet.MaxCachedBridges) {
        bridges.put(key, bridge)
      } else if (!bridgeCacheFull) {
        bridgeCacheFull = true
        logWarning(s"More than ${GpuMultiVariantGet.MaxCachedBridges} different sets of " +
          s"fields of $prettyName needed the CPU; bridges for further sets are not cached.")
      }
      bridge
    })
  }

  override def doColumnar(input: GpuColumnVector): ColumnVector = {
    GpuVariantMultiExtraction.evaluate(input.getBase, fields.map(f => (f.path, f.dataType)),
        maxPathsPerCall, maxExtraBytesPerCall, coercion = coercion,
        timeZoneIds = fields.map(f => Option(f.cpuFallback).flatMap(_.timeZoneId))) { slots =>
      GpuVariantGet.evaluateOnCpu(input, bridgeFor(slots))
    }
  }

  override def checkpoint(): Unit = ()

  override def restore(): Unit = ()
}

object GpuMultiVariantGet {
  private[rapids] val MaxCachedBridges = 16

  def fieldName(slot: Int): String = s"_mvg_$slot"

  /** The configured budget, or by default the target batch size. */
  def maxExtraBytesPerCall(conf: SQLConf): Long =
    RapidsConf.VARIANT_MULTI_FIELD_MAX_EXTRA_BYTES_PER_CALL.get(conf)
      .getOrElse(RapidsConf.GPU_BATCH_SIZE_BYTES.get(conf))
}

/**
 * One field of a `GpuMultiVariantGet`'s struct. The field is shared with the struct rather than
 * copied, so the extraction's output is not copied on its way to the consumers.
 */
case class GpuMultiVariantGetField(child: Expression, ordinal: Int) extends GpuUnaryExpression {
  private def field: StructField = child.dataType.asInstanceOf[StructType](ordinal)

  override def dataType: DataType = field.dataType
  override def nullable: Boolean = true
  override def toString: String = s"$child.${field.name}"
  override def sql: String = s"${child.sql}.${field.name}"

  override protected def doColumnar(input: GpuColumnVector): ColumnVector =
    GpuVariantStructColumns.field(input.getBase, ordinal)
}

/**
 * STRUCT columns over children they own, which is how combined extractions hand their fields to
 * their consumers without copying them. `ColumnVector.makeStruct` deep copies every child, and a
 * copy of a nullable child also counts its nulls on the device, with a synchronizing readback.
 */
private[rapids] object GpuVariantStructColumns {
  // Closes the children when the struct's last reference is closed. The struct's view holds
  // copies of the children's views, which stay valid until then.
  private final class OwnedChildren(children: Array[ColumnVector])
      extends ColumnVector.EventHandler {
    def child(i: Int): ColumnVector = children(i)

    override def onClosed(cv: ColumnVector, refCount: Int): Unit = {
      if (refCount == 0) {
        children.safeClose()
      }
    }
  }

  /**
   * A non-null STRUCT column of `rows` rows over `children`, which must all have `rows` rows.
   * Takes ownership of the children, also when it fails.
   */
  def make(rows: Long, children: Array[ColumnVector]): ColumnVector = {
    closeOnExcept(children) { _ =>
      val struct = new ColumnVector(DType.STRUCT, rows, Optional.of[java.lang.Long](0L),
        null, null, null, null, children.map(_.getNativeView))
      struct.setEventHandler(new OwnedChildren(children))
      struct
    }
  }

  /**
   * Child `i` of `struct` as an owning column: the child itself when `make` built the struct,
   * otherwise a copy.
   */
  def field(struct: ColumnVector, i: Int): ColumnVector = struct.getEventHandler match {
    case owned: OwnedChildren => owned.child(i).incRefCount()
    case _ => withResource(struct.getChildColumnView(i))(_.copyToColumnVector())
  }

  private[rapids] def isShared(struct: ColumnVector): Boolean =
    struct.getEventHandler.isInstanceOf[OwnedChildren]
}

/**
 * Evaluates several extractions over one Variant input. Kept apart from the expression so that
 * other consumers, such as a scan that assembles requested Variant fields, can reuse it.
 */
private[rapids] object GpuVariantMultiExtraction {
  // Device bytes one path needs per row besides its payload: offsets, status, and the native
  // call's temporaries.
  private val BytesPerPathRow = 13L

  private def isPrefix(prefix: String, path: String): Boolean =
    path.length > prefix.length && path.startsWith(prefix) &&
      (path.charAt(prefix.length) == '.' || path.charAt(prefix.length) == '[')

  private val stepOrdering: Ordering[Seq[String]] = Ordering.Implicits.seqOrdering

  /**
   * Distinct paths ordered step by step, so that the paths under one parent are adjacent and
   * share a call where the calls have to be split.
   */
  def orderPaths(paths: Seq[String]): Seq[String] =
    paths.sortBy(p => GpuVariantGet.supportedPathSteps(p).getOrElse(Seq(p)))(stepOrdering)

  /**
   * Splits distinct paths, in order, into native calls. A call is bounded by the memory it needs
   * beyond what extracting one path needs anyway: 13 bytes per row for each further path, plus
   * the payload. A row's values at paths none of which is a prefix of another are disjoint byte
   * ranges of that row's value, so their payload together is at most `valueBytes`; each level of
   * nesting among a call's paths adds at most `valueBytes` more. A path that would push the call
   * over `maxExtraBytesPerCall`, or past `maxPathsPerCall` paths, starts the next call.
   */
  def planCalls(
      paths: Seq[String],
      rows: Long,
      valueBytes: Long,
      maxPathsPerCall: Int,
      maxExtraBytesPerCall: Long): Seq[Seq[String]] = {
    val calls = mutable.ArrayBuffer[Seq[String]]()
    val current = mutable.ArrayBuffer.empty[String]
    // For each path of the current call, how many of the call's other paths are its prefixes.
    val depths = mutable.ArrayBuffer.empty[Int]
    var nesting = 0
    paths.foreach { path =>
      val depth = current.count(isPrefix(_, path))
      val under = current.indices.filter(i => isPrefix(path, current(i)))
      val nextNesting = (depth +: under.map(depths(_) + 1)).max.max(nesting)
      val extraBytes = BytesPerPathRow * rows * current.length + valueBytes * nextNesting
      if (current.nonEmpty &&
          (current.length >= maxPathsPerCall || extraBytes > maxExtraBytesPerCall)) {
        calls += current.toList
        current.clear()
        depths.clear()
        current += path
        depths += 0
        nesting = 0
      } else {
        under.foreach(i => depths(i) += 1)
        current += path
        depths += depth
        nesting = nextNesting
      }
    }
    if (current.nonEmpty) {
      calls += current.toList
    }
    calls.toSeq
  }

  /**
   * Device bytes one fused path needs per row besides its string payload: the native call's
   * temporaries, 9 bytes, and its typed output, which is the value or, for a string, its offset,
   * plus one byte for the stored type of a target that returns it. Its validity adds one bit.
   */
  private[rapids] def typedBytesPerRow(dtype: DType, sourceTypes: Boolean = false): Long =
    9L + (if (dtype == DType.STRING) 4 else dtype.getSizeInBytes) + (if (sourceTypes) 1 else 0)

  /**
   * Distinct fused targets ordered step by step like `orderPaths`, and then by type, so that the
   * targets under one parent, and the targets of one path, are adjacent.
   */
  def orderTargets(
      targets: Seq[GpuVariantExtraction.TypedTarget]): Seq[GpuVariantExtraction.TypedTarget] = {
    targets.sortBy { t =>
      (GpuVariantGet.supportedPathSteps(t.path).getOrElse(Seq(t.path)),
        (t.dtype.getTypeId.getNativeId, t.dtype.getScale, t.anyWidthInteger,
          t.sparkDecimalPrecision))
    }(Ordering.Tuple2(stepOrdering, Ordering[(Int, Int, Boolean, Int)]))
  }

  /**
   * Splits distinct fused targets, in order, into native calls. A call is bounded, like the raw
   * calls of `planCalls`, by the memory it needs beyond what extracting one path needs anyway:
   * for each further target, its temporaries and its typed output for every row
   * (`typedBytesPerRow` plus a validity bit). A fused call adds no payload: its only payload is
   * the characters of its string targets, and a row's strings are disjoint byte ranges of its
   * value whatever the nesting of their paths, since a string has no children, so together they
   * are at most `valueBytes`, which one string path can need. A target that would push the call
   * over `maxExtraBytesPerCall`, or past `maxPathsPerCall` targets, starts the next call.
   */
  def planTypedCalls(
      targets: Seq[GpuVariantExtraction.TypedTarget],
      rows: Long,
      maxPathsPerCall: Int,
      maxExtraBytesPerCall: Long): Seq[Seq[GpuVariantExtraction.TypedTarget]] = {
    val calls = mutable.ArrayBuffer[Seq[GpuVariantExtraction.TypedTarget]]()
    val current = mutable.ArrayBuffer.empty[GpuVariantExtraction.TypedTarget]
    var extraBytes = 0L
    targets.foreach { target =>
      val nextExtraBytes =
        extraBytes + rows * typedBytesPerRow(target.dtype, target.returnsSourceTypes) +
          (rows + 7) / 8
      if (current.isEmpty) {
        current += target
      } else if (current.length >= maxPathsPerCall || nextExtraBytes > maxExtraBytesPerCall) {
        calls += current.toList
        current.clear()
        current += target
        extraBytes = 0L
      } else {
        current += target
        extraBytes = nextExtraBytes
      }
    }
    if (current.nonEmpty) {
      calls += current.toList
    }
    calls.toSeq
  }

  /**
   * Returns a STRUCT column with one child per field, in field order, each equal to what that
   * field's own `GpuVariantGet` returns.
   *
   * When cuDF has the fused typed extraction, every field it can decode is extracted and decoded
   * by it: each distinct path and target type once, in calls planned by `planTypedCalls` over the
   * targets in `orderTargets` order, and checked by `decodeTyped`. Every other field, and every
   * field without the fused API, goes through a raw extraction: each distinct path once, in calls
   * planned by `planCalls` over the paths in `orderPaths` order, and decoded by `decode` for each
   * field that requests it. Both share the batch's input checks. A field whose decoder declines
   * the batch is not covered. The uncovered fields are passed to `cpuEval` in field order, once,
   * after every extraction has been released; it returns a STRUCT column with one child per
   * uncovered field, in that order. An input layout that cuDF cannot view sends every field to
   * `cpuEval`. Every fused field converts values stored as another type as `coercion` says, in
   * its session time zone from `timeZoneIds` (one per field; empty when no field needs one).
   */
  def evaluate(
      variantStruct: ColumnView,
      fields: Seq[(String, DataType)],
      maxPathsPerCall: Int,
      maxExtraBytesPerCall: Long,
      decode: (GpuVariantExtraction.Extraction, DataType) => Option[ColumnVector] =
        GpuVariantGet.decodeVariantField,
      decodeTyped: GpuVariantExtraction.TypedExtraction => Option[ColumnVector] =
        GpuVariantGet.decodeTypedField,
      coercion: VariantCoercion = VariantCoercion.Off,
      timeZoneIds: Seq[Option[String]] = Seq.empty)
      (cpuEval: Seq[Int] => ColumnVector): ColumnVector = {
    require(timeZoneIds.isEmpty || timeZoneIds.length == fields.length,
      s"expected one time zone per field, got ${timeZoneIds.length} for ${fields.length} fields")
    val rows = variantStruct.getRowCount
    withResource(new Array[ColumnVector](fields.length)) { decoded =>
      if (GpuVariantExtraction.supportsLayout(variantStruct)) {
        val slotsByTarget =
          mutable.LinkedHashMap.empty[GpuVariantExtraction.TypedTarget, mutable.ArrayBuffer[Int]]
        val slotsByPath = mutable.LinkedHashMap.empty[String, mutable.ArrayBuffer[Int]]
        fields.zipWithIndex.foreach { case ((path, dt), i) =>
          val timeZoneId = timeZoneIds.lift(i).flatten
          GpuVariantGet.typedTargetIfAvailable(path, dt, coercion, timeZoneId) match {
            case Some(target) =>
              slotsByTarget.getOrElseUpdate(target, mutable.ArrayBuffer.empty[Int]) += i
            case None =>
              slotsByPath.getOrElseUpdate(path, mutable.ArrayBuffer.empty[Int]) += i
          }
        }
        GpuVariantExtraction.withExtractionScope(variantStruct) { scope =>
          if (slotsByTarget.nonEmpty) {
            val calls = planTypedCalls(orderTargets(slotsByTarget.keys.toSeq), rows,
              maxPathsPerCall, maxExtraBytesPerCall)
            scope.typedCalls(calls, GpuVariantGet.UnrecognizedPrimitiveTypeMask) { extraction =>
              slotsByTarget(extraction.target).foreach { i =>
                decoded(i) = decodeTyped(extraction).orNull
              }
            }
          }
          if (slotsByPath.nonEmpty) {
            val calls = planCalls(orderPaths(slotsByPath.keys.toSeq), rows,
              GpuVariantExtraction.valueBytes(variantStruct), maxPathsPerCall,
              maxExtraBytesPerCall)
            scope.rawCalls(calls) { extraction =>
              slotsByPath(extraction.path).foreach { i =>
                decoded(i) = decode(extraction, fields(i)._2).orNull
              }
            }
          }
        }
      }
      val uncovered = fields.indices.filter(decoded(_) == null)
      val cpu = if (uncovered.isEmpty) None else Some(cpuEval(uncovered))
      withResource(cpu) { _ =>
        NvtxRegistry.VARIANT_ASSEMBLE {
          cpu.foreach { struct =>
            uncovered.zipWithIndex.foreach { case (slot, i) =>
              decoded(slot) = GpuVariantStructColumns.field(struct, i)
            }
          }
          GpuVariantStructColumns.make(rows, decoded.map(_.incRefCount()))
        }
      }
    }
  }
}
