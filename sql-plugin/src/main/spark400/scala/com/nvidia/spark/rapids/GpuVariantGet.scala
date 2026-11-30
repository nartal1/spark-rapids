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

import scala.util.Try

import ai.rapids.cudf.{ColumnVector, ColumnView, DType, Scalar, VariantOperationStatus,
  VariantUtils}
import com.nvidia.spark.Retryable
import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}
import com.nvidia.spark.rapids.RapidsPluginImplicits._

import org.apache.spark.SparkThrowable
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression, Literal,
  NamedExpression}
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.rapids.catalyst.expressions.{GpuCombinable, GpuExpressionCombiner}
import org.apache.spark.sql.types.{BooleanType, ByteType, DataType, DecimalType, DoubleType,
  FloatType, IntegerType, LongType, ShortType, StringType, TimestampType, VariantType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

case class GpuVariantGetMeta(
    expr: VariantGet,
    override val conf: RapidsConf,
    p: Option[RapidsMeta[_, _, _]],
    rule: DataFromReplacementRule)
  extends BinaryExprMeta[VariantGet](expr, conf, p, rule) {

  override def isTimeZoneSupported: Boolean = true

  override def tagExprForGpu(): Unit = {
    if (!GpuColumnVector.isVariantType(expr.child.dataType)) {
      willNotWorkOnGpu(s"input type ${expr.child.dataType.simpleString} is not VariantType")
    }

    if (!GpuVariantGet.isSupportedTargetType(expr.targetType)) {
      willNotWorkOnGpu(s"target type ${expr.targetType.simpleString} is not supported; " +
        "supported types are boolean, tinyint, smallint, int, bigint, float, double, string, " +
        "timestamp, and decimal with nonnegative scale")
    }

    GpuVariantGet.parseSupportedPath(expr.path) match {
      case Some(_) =>
      case None =>
        willNotWorkOnGpu("path must be a literal object-field/array-index path like " +
          "$.field, $.nested.field, or $.items[0].field")
    }

    if (expr.failOnError) {
      willNotWorkOnGpu("strict variant_get is not supported; use try_variant_get")
    }

    if (!GpuVariantGet.isVariantCudfAvailable) {
      willNotWorkOnGpu("cuDF Java lacks the Variant status extraction APIs " +
        "(VariantUtils.getVariantFieldValueWithStatus and castVariantValue)")
    } else if (expr.targetType.isInstanceOf[DecimalType] &&
        !GpuVariantGet.isVariantTypedDecimalCudfAvailable &&
        !GpuVariantGet.isVariantDecimalCudfAvailable) {
      willNotWorkOnGpu("decimal targets need VariantUtils.castVariantValueWithStatus and " +
        "VariantOperationStatus.ROW_NULL, or the fused extraction with Spark decimal " +
        "precisions, which this cuDF Java lacks")
    } else if (expr.targetType == TimestampType &&
        !GpuVariantGet.isVariantTypedTimestampCudfAvailable) {
      willNotWorkOnGpu("timestamp targets need the fused extraction with the stored types of " +
        "mismatched rows (VariantOperationResult.getSourceTypes), which this cuDF Java lacks")
    }

    if (!conf.isCpuBridgeEnabled) {
      willNotWorkOnGpu("Variant extraction requires the CPU bridge for runtime coercion fallback")
    }
  }

  override def convertToGpu(lhs: Expression, rhs: Expression): GpuExpression = {
    val path = GpuVariantGet.parseSupportedPath(expr.path).get
    val cpuFallback = expr.copy(
      child = BoundReference(0, expr.child.dataType, expr.child.nullable))
    // Doubles and floats read as STRING are converted with the plugin's cast of a floating-point
    // value to a string, and strings read as TIMESTAMP with its cast of a string to a timestamp,
    // so they follow those casts' configs; other stored types and targets are unaffected.
    val coercion = VariantCoercion(enabled = true,
      castFloatToString = conf.isCastFloatToStringEnabled,
      castStringToTimestamp = conf.isCastStringToTimestampEnabled)
    GpuVariantGet(lhs, path, expr.targetType, cpuFallback, coercion)
  }
}

/**
 * `try_variant_get` of one path. `coercion` says how a value stored as another type than
 * `dataType` is converted on the GPU; with `VariantCoercion.Off` every batch with such a value is
 * evaluated on the CPU.
 */
case class GpuVariantGet(
    child: Expression,
    path: String,
    override val dataType: DataType,
    cpuFallback: VariantGet,
    coercion: VariantCoercion = VariantCoercion.Off)
  extends GpuUnaryExpression
  with GpuCombinable
  with Retryable
  with GpuMetricsInjectable {

  override def nullable: Boolean = true
  // A try extraction still raises Spark's error for malformed input, so it must not be combined
  // with, or evaluated ahead of, the branches of a conditional.
  override def hasSideEffects: Boolean = true

  // Extractions over the same input are evaluated together when the projection is bound. The
  // same expression can be bound more than once, so each call gets a combiner of its own: the
  // grouping keeps the first one per input and looks the others up by equality.
  override def getCombiner(): GpuExpressionCombiner = new VariantGetCombiner(this)

  private var bridgeMetrics: Map[String, GpuMetric] = Map.empty

  override def injectMetrics(metrics: Map[String, GpuMetric]): Unit = {
    bridgeMetrics = metrics
  }

  @transient private lazy val fallbackBridge = {
    val inputRef = GpuBoundReference(0, child.dataType, child.nullable)(
      NamedExpression.newExprId, "_variant")
    val bridge = GpuCpuBridgeExpression(Seq(inputRef), cpuFallback, dataType, nullable)
    bridge.injectMetrics(bridgeMetrics)
    bridge
  }

  override def doColumnar(input: GpuColumnVector): ColumnVector = {
    if (!GpuVariantExtraction.supportsLayout(input.getBase)) {
      GpuVariantGet.evaluateOnCpu(input, fallbackBridge)
    } else {
      val timeZoneId = Option(cpuFallback).flatMap(_.timeZoneId)
      GpuVariantGet.typedTargetIfAvailable(path, dataType, coercion, timeZoneId) match {
        case Some(target) =>
          GpuVariantExtraction.withTypedExtraction(input.getBase, target,
              GpuVariantGet.UnrecognizedPrimitiveTypeMask)(GpuVariantGet.decodeTypedField)
            // The typed result is released before CPU conversion starts.
            .getOrElse(GpuVariantGet.evaluateOnCpu(input, fallbackBridge))
        case None =>
          GpuVariantExtraction.extractOrElse(input.getBase, path) { extraction =>
            GpuVariantGet.decodeVariantField(extraction, dataType)
          } {
            // Extraction and decoding temporaries are released before CPU conversion starts.
            GpuVariantGet.evaluateOnCpu(input, fallbackBridge)
          }
      }
    }
  }

  override def checkpoint(): Unit = ()

  override def restore(): Unit = ()
}

object GpuVariantGet extends Logging {
  // One grammar for both validating a path and splitting it into steps.
  private val PathStepPattern = """\.[A-Za-z_][A-Za-z0-9_]*|\[[0-9]+\]"""
  private val SupportedPath = ("^\\$(?:" + PathStepPattern + ")+$").r
  private val PathStep = PathStepPattern.r
  private val ArrayIndex = """\[([0-9]+)\]""".r

  def isSupportedTargetType(dt: DataType): Boolean = dt match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType |
        DoubleType | StringType | TimestampType => true
    case target: DecimalType => GpuVariantDecimal.isSupportedTargetType(target)
    case _ => false
  }

  // Checked against this class's defining loader, which also resolves the expression's cuDF
  // classes, rather than the tagging thread's context loader. Only a positive answer is cached; a
  // negative one is recomputed on each tagging pass, which costs a few reflective lookups.
  @volatile private var variantCudfAvailable = false
  @volatile private var variantDecimalCudfAvailable = false
  @volatile private var variantMultiFieldCudfAvailable = false

  // Lets tests force the multi-field probe's answer; None asks cuDF.
  @volatile private[rapids] var multiFieldCudfAvailableOverride: Option[Boolean] = None

  @volatile private var variantIntegerDecodeCudfAvailable = false

  // Lets tests force the integer-decode probe's answer; None asks cuDF.
  @volatile private[rapids] var integerDecodeCudfAvailableOverride: Option[Boolean] = None

  private def loadCudfClass(name: String): Class[_] =
    Class.forName(name, false, getClass.getClassLoader)

  def isVariantCudfAvailable: Boolean = variantCudfAvailable || {
    val available = GpuVariantExtraction.hasRequiredApis(loadCudfClass)
    variantCudfAvailable = available
    available
  }

  def isVariantDecimalCudfAvailable: Boolean = variantDecimalCudfAvailable || {
    val available = GpuVariantExtraction.hasDecimalApis(loadCudfClass)
    variantDecimalCudfAvailable = available
    available
  }

  /**
   * Whether cuDF decodes every Variant integer width in one call and counts a batch's statuses
   * in one pass. Without these, integer targets decode each width separately and coverage counts
   * one status at a time.
   */
  def isVariantIntegerDecodeCudfAvailable: Boolean =
    integerDecodeCudfAvailableOverride.getOrElse {
      variantIntegerDecodeCudfAvailable || {
        val available = GpuVariantExtraction.hasIntegerDecodeApis(loadCudfClass)
        variantIntegerDecodeCudfAvailable = available
        available
      }
    }

  @volatile private var variantTypedExtractionCudfAvailable = false

  // Lets tests force the fused typed extraction probe's answer; None asks cuDF.
  @volatile private[rapids] var typedExtractionCudfAvailableOverride: Option[Boolean] = None

  /**
   * Whether cuDF extracts several paths and decodes them to their target types in one call,
   * returning each path's status counts and reporting a path step through a primitive type ID
   * that Spark does not recognize. With it, every target but decimal skips the raw extraction,
   * the per-field decode, the status counts and the prefix probe.
   */
  def isVariantTypedExtractionCudfAvailable: Boolean =
    typedExtractionCudfAvailableOverride.getOrElse {
      variantTypedExtractionCudfAvailable || {
        val available = GpuVariantExtraction.hasTypedExtractionApis(loadCudfClass)
        variantTypedExtractionCudfAvailable = available
        available
      }
    }

  @volatile private var variantTryCastCudfAvailable = false

  // Lets tests force the TRY cast probe's answer; None asks cuDF.
  @volatile private[rapids] var tryCastCudfAvailableOverride: Option[Boolean] = None

  /**
   * Whether the fused extraction also converts a value stored as another type as Spark's TRY
   * cast does, and returns the stored type of each row it leaves TYPE_MISMATCH. Without it, a
   * batch with any such row is evaluated on the CPU.
   */
  def isVariantTryCastCudfAvailable: Boolean =
    tryCastCudfAvailableOverride.getOrElse {
      variantTryCastCudfAvailable || {
        val available = GpuVariantExtraction.hasTypedTryCastApis(loadCudfClass)
        variantTryCastCudfAvailable = available
        available
      }
    }

  /**
   * Whether the fused extraction returns the stored types of mismatched rows and decodes
   * microsecond timestamps, which a TIMESTAMP target needs: cuDF converts nothing to a
   * timestamp, so the target decodes STRING and the stored types say which other rows are
   * timestamps to decode, which are null and which need the CPU. cuDF decodes microsecond
   * timestamps in the fused extraction since 26.12, and the stored types came after that, so the
   * TRY cast probe answers for both.
   */
  def isVariantTypedTimestampCudfAvailable: Boolean =
    isVariantTypedExtractionCudfAvailable && isVariantTryCastCudfAvailable

  @volatile private var variantTypedDecimalCudfAvailable = false

  // Lets tests force the fused decimal probe's answer; None asks cuDF.
  @volatile private[rapids] var typedDecimalCudfAvailableOverride: Option[Boolean] = None

  /**
   * Whether the fused extraction decodes a decimal target as Spark's `try_variant_get` does
   * (`VariantUtils.extractTypedVariantFields` with Spark decimal precisions): a stored decimal is
   * rescaled with HALF_UP or is OVERFLOW, and with the TRY cast integers and booleans are
   * converted too. Without it, decimal targets decode from the raw extraction through
   * `GpuVariantDecimal`.
   */
  def isVariantTypedDecimalCudfAvailable: Boolean =
    typedDecimalCudfAvailableOverride.getOrElse {
      variantTypedDecimalCudfAvailable || {
        val available = GpuVariantExtraction.hasTypedDecimalApis(loadCudfClass)
        variantTypedDecimalCudfAvailable = available
        available
      }
    }

  /**
   * How the fused extraction decodes `path` as `dt`, or None for a target that decodes from the
   * raw value: a decimal when cuDF lacks Spark's decimal decode (see
   * `isVariantTypedDecimalCudfAvailable`), whose checks then read the encoded precision and
   * scale. Integer targets accept every encoded width, as `decodeAnyWidthInteger` does. With
   * `coercion` enabled and a cuDF that has the TRY cast, values stored as another type are
   * converted as Spark does, by cuDF and by the plugin's GPU cast (see `GpuVariantCoercion`);
   * a STRING target also converts doubles and floats when `coercion.castFloatToString` allows.
   *
   * A TIMESTAMP target (`TypedTarget.timestamp`) decodes the path as STRING with the stored types
   * of the rows it leaves mismatched, since cuDF has no TRY cast to a timestamp, and carries the
   * session time zone `timeZoneId`, in which the plugin casts the strings; values stored as
   * timestamps are decoded by one more call (see `GpuVariantCoercion.decodeTimestamps`). It
   * needs `coercion` and a cuDF with the stored types, else None: the meta keeps such a plan on
   * the CPU, and without coercion every batch is evaluated on the CPU.
   */
  private[rapids] def typedTarget(
      path: String,
      dt: DataType,
      coercion: VariantCoercion = VariantCoercion.Off,
      timeZoneId: Option[String] = None)
      : Option[GpuVariantExtraction.TypedTarget] = {
    val tryCast = coercion.enabled && isVariantTryCastCudfAvailable
    def target(dtype: DType, anyWidthInteger: Boolean = false, decimalPrecision: Int = 0) = {
      val gpuCastSources =
        if (tryCast) {
          GpuVariantCoercion.gpuCastSources(dt, castFloatToString = coercion.castFloatToString)
        } else {
          Set.empty[Int]
        }
      Some(GpuVariantExtraction.TypedTarget(path, dtype, anyWidthInteger, tryCast,
        gpuCastSources, decimalPrecision))
    }
    dt match {
      case BooleanType => target(DType.BOOL8)
      case FloatType => target(DType.FLOAT32)
      case DoubleType => target(DType.FLOAT64)
      case StringType => target(DType.STRING)
      case ByteType | ShortType | IntegerType | LongType =>
        target(integerDType(dt), anyWidthInteger = true)
      case dec: DecimalType if GpuVariantDecimal.isSupportedTargetType(dec) &&
          isVariantTypedDecimalCudfAvailable =>
        target(DecimalUtil.createCudfDecimal(dec), decimalPrecision = dec.precision)
      case TimestampType if tryCast =>
        Some(GpuVariantExtraction.TypedTarget(path, DType.STRING, anyWidthInteger = false,
          gpuCastSources =
            GpuVariantCoercion.gpuCastSources(dt,
              castStringToTimestamp = coercion.castStringToTimestamp, timeZoneId = timeZoneId),
          sourceTypes = true, timeZoneId = timeZoneId, timestamp = true))
      case _ => None
    }
  }

  /** `typedTarget` when this cuDF has the fused extraction, else None. */
  private[rapids] def typedTargetIfAvailable(
      path: String,
      dt: DataType,
      coercion: VariantCoercion = VariantCoercion.Off,
      timeZoneId: Option[String] = None)
      : Option[GpuVariantExtraction.TypedTarget] =
    if (isVariantTypedExtractionCudfAvailable) typedTarget(path, dt, coercion, timeZoneId)
    else None

  /** Whether extractions over the same input can be combined into one multi-path call. */
  def isVariantMultiFieldCudfAvailable: Boolean = multiFieldCudfAvailableOverride.getOrElse {
    variantMultiFieldCudfAvailable || {
      val available = GpuVariantExtraction.hasMultiFieldApis(loadCudfClass)
      variantMultiFieldCudfAvailable = available
      available
    }
  }

  /**
   * Decodes the extracted field on the GPU into an owning column, or returns None when any row
   * needs Spark's CPU semantics, so that the caller evaluates the whole batch on the CPU.
   *
   * The batch stays on the GPU when every row is a SQL-null parent, a missing path, a Variant null,
   * or a value one of the exact-type decoders accepts. Decimal targets, which come here only
   * with a cuDF that lacks the fused decimal decode, are stricter: a missing path or Variant null
   * also falls back (see `GpuVariantDecimal.decode`). Spark returns NULL for a
   * Variant null whatever the target type, and no decoder accepts one. Extraction leaves the raw
   * value null only for ROW_NULL, MISSING_PATH and MALFORMED_VARIANT, and a decoder leaves a row
   * valid only when it decoded the row. Malformed bytes found during extraction, and rows that
   * Spark's Variant constructor rejects, fall back so that Spark raises its error. So do missing
   * paths where a step met a primitive type ID that Spark does not recognize.
   */
  private[rapids] def decodeVariantField(
      extraction: GpuVariantExtraction.Extraction,
      dt: DataType): Option[ColumnVector] = NvtxRegistry.VARIANT_DECODE {
    def covered(decoded: ColumnView) = isCovered(extraction, decoded)
    dt match {
      case BooleanType => decodeExactType(extraction, DType.BOOL8, covered)
      case FloatType => decodeExactType(extraction, DType.FLOAT32, covered)
      case DoubleType => decodeExactType(extraction, DType.FLOAT64, covered)
      case StringType => decodeExactType(extraction, DType.STRING, covered)
      case target: DecimalType => GpuVariantDecimal.decode(extraction, target)
      case ByteType | ShortType | IntegerType | LongType if isVariantIntegerDecodeCudfAvailable =>
        decodeAnyWidthInteger(extraction, integerDType(dt))
      case ByteType | ShortType | IntegerType | LongType =>
        val decoded = Seq(DType.INT8, DType.INT16, DType.INT32, DType.INT64).safeMap {
          sourceType => VariantUtils.castVariantValue(extraction.getValue, sourceType)
        }
        // Coverage uses the combined column, so a row two decoders accept is counted once.
        withResource(withResource(decoded)(normalizeIntegers)) { logicalLongs =>
          if (covered(logicalLongs)) Some(narrowInteger(logicalLongs, dt)) else None
        }
      // Only the fused extraction tells a TIMESTAMP from a TIMESTAMP_NTZ value; without it, a
      // TIMESTAMP target is kept on the CPU at planning, and any batch that reaches here is too.
      case TimestampType => None
      case other =>
        throw new IllegalArgumentException(s"unsupported variant target type: $other")
    }
  }

  private def decodeExactType(
      extraction: GpuVariantExtraction.Extraction,
      targetType: DType,
      covered: ColumnView => Boolean): Option[ColumnVector] = {
    withResource(VariantUtils.castVariantValue(extraction.getValue, targetType)) { decoded =>
      if (covered(decoded)) Some(decoded.incRefCount()) else None
    }
  }

  private[rapids] def isCovered(
      extraction: GpuVariantExtraction.Extraction,
      decoded: ColumnView): Boolean = NvtxRegistry.VARIANT_COVERAGE {
    val rows = extraction.rowCount
    val parentNullCount = extraction.parentNullCount
    val rawNulls = extraction.getValue.getNullCount
    val undecoded = rows - rawNulls - (decoded.getRowCount - decoded.getNullCount)
    val status = extraction.getStatus
    // The status reductions and byte checks run only when the null counts leave a question open.
    // When every raw null is a SQL-null parent, no row is missing or malformed at extraction.
    // With the one-pass count, the statuses are read once however many of them are needed.
    lazy val counts =
      if (isVariantIntegerDecodeCudfAvailable) Some(VariantUtils.countVariantStatuses(status))
      else None
    def count(s: VariantOperationStatus): Long =
      counts.map(_(s.getNativeId)).getOrElse(countStatus(status, s))
    def contains(s: VariantOperationStatus): Boolean =
      counts.map(_(s.getNativeId) > 0).getOrElse(containsStatus(status, s))
    (undecoded == 0 || undecoded == count(VariantOperationStatus.VARIANT_NULL)) &&
      (rawNulls == parentNullCount ||
        (!contains(VariantOperationStatus.MALFORMED_VARIANT) &&
          !extraction.hasUnrecognizedPrimitiveStep)) &&
      (parentNullCount == rows || !extraction.failsVariantConstructor())
  }

  private def integerDType(dt: DataType): DType = dt match {
    case ByteType => DType.INT8
    case ShortType => DType.INT16
    case IntegerType => DType.INT32
    case LongType => DType.INT64
    case other =>
      throw new IllegalArgumentException(s"unsupported integral Variant target type: $other")
  }

  /**
   * Decodes an integer target in one cuDF call that accepts every encoded width and returns
   * NULL, with an OVERFLOW status, for a value that does not fit the target, as Spark's try cast
   * does. The batch stays on the GPU under the same rules as `isCovered`: when every row under a
   * non-null parent decoded, only the constructor check remains; otherwise one count of the final
   * statuses shows whether any row is a type mismatch or malformed, which Spark evaluates on the
   * CPU, and whether a missing path needs the unrecognized-type check.
   */
  private def decodeAnyWidthInteger(
      extraction: GpuVariantExtraction.Extraction,
      targetType: DType): Option[ColumnVector] = {
    withResource(VariantUtils.castVariantIntegerWithStatus(
        extraction.getValue, targetType, extraction.getStatus)) { decoded =>
      val value = decoded.getValue
      val rows = extraction.rowCount
      val parentNullCount = extraction.parentNullCount
      val allDecoded = value.getNullCount == parentNullCount
      val covered = NvtxRegistry.VARIANT_COVERAGE {
        (allDecoded || {
          val counts = VariantUtils.countVariantStatuses(decoded.getStatus)
          def count(s: VariantOperationStatus): Long = counts(s.getNativeId)
          count(VariantOperationStatus.TYPE_MISMATCH) == 0 &&
            count(VariantOperationStatus.MALFORMED_VARIANT) == 0 &&
            count(VariantOperationStatus.INVALID_CONVERSION) == 0 &&
            (count(VariantOperationStatus.MISSING_PATH) == 0 ||
              !extraction.hasUnrecognizedPrimitiveStep)
        }) && (parentNullCount == rows || !extraction.failsVariantConstructor())
      }
      if (covered) Some(value.incRefCount()) else None
    }
  }

  // Final statuses that leave a fused field on the GPU, whatever its target.
  private val TypedCoveredStatuses: Set[Int] = Set(VariantOperationStatus.SUCCESS,
    VariantOperationStatus.ROW_NULL, VariantOperationStatus.MISSING_PATH,
    VariantOperationStatus.VARIANT_NULL).map(_.getNativeId)

  /**
   * The decoded value of a fused extraction as an owning column, or None when any row needs
   * Spark's CPU semantics, so that the caller evaluates the field on the CPU. Mismatched rows
   * that the plugin's GPU cast converts are converted here, unless their stored values turn out
   * malformed. See `typedCoverage`; a TIMESTAMP target also needs
   * `GpuVariantCoercion.decodeTimestamps`.
   */
  private[rapids] def decodeTypedField(
      extraction: GpuVariantExtraction.TypedExtraction): Option[ColumnVector] =
    NvtxRegistry.VARIANT_DECODE {
      typedCoverage(extraction).flatMap { sources =>
        if (extraction.target.timestamp) {
          GpuVariantCoercion.decodeTimestamps(extraction, sources)
        } else if (sources.isEmpty) {
          Some(extraction.getValue.incRefCount())
        } else {
          GpuVariantCoercion.convertMismatched(extraction, sources)
        }
      }
    }

  /**
   * Whether a fused extraction gives Spark's result for every row: Some with the stored types
   * whose mismatched rows still need the plugin's GPU cast, often none, or None when the field
   * needs the CPU. It decides from the final status counts what `isCovered` and
   * `decodeAnyWidthInteger` decide for a raw extraction: a row stays on the GPU when it decoded,
   * has a SQL-null parent, is a missing path or is a Variant null, and for an integer, Spark
   * decimal or TRY cast target also when it overflows, which Spark's try cast returns as NULL. A
   * type mismatch stays on the GPU only for a TRY cast target or one that returns its stored
   * types (a TIMESTAMP), when every mismatched row has a stored type that Spark converts to null
   * or that the GPU cast converts
   * (`GpuVariantCoercion.sourcesToCast`). Any other status needs Spark's semantics: an invalid
   * conversion, malformed bytes, which Spark reports even in a try (for a decimal target also a
   * stored decimal that Spark's `checkDecimal` rejects), or UNKNOWN_TYPE. The extraction
   * reports UNKNOWN_TYPE exactly for the rows the raw extraction reports missing because a path
   * step met a primitive type ID that Spark rejects, which is what the prefix probe looks for, so
   * no probe runs. A status this code does not know also falls back. The Variant constructor
   * check is the same as for a raw extraction.
   */
  private[rapids] def typedCoverage(
      extraction: GpuVariantExtraction.TypedExtraction): Option[Seq[Int]] =
    NvtxRegistry.VARIANT_COVERAGE {
      val counts = extraction.statusCounts
      val target = extraction.target
      val overflowId = VariantOperationStatus.OVERFLOW.getNativeId
      val mismatchId = VariantOperationStatus.TYPE_MISMATCH.getNativeId
      val statusesCovered = counts.indices.forall { id =>
        counts(id) == 0 || TypedCoveredStatuses(id) ||
          (id == overflowId && (target.anyWidthInteger || target.sparkTryCast ||
            target.sparkDecimalPrecision > 0)) ||
          (id == mismatchId && target.returnsSourceTypes)
      }
      // Only read when the statuses allow it, so a target without them never asks for them.
      def sourcesToCast: Option[Seq[Int]] =
        if (counts.lift(mismatchId).getOrElse(0L) == 0) Some(Seq.empty)
        else GpuVariantCoercion.sourcesToCast(extraction)
      if (statusesCovered) {
        sourcesToCast.filter { _ =>
          extraction.parentNullCount == extraction.rowCount ||
            !extraction.failsVariantConstructor()
        }
      } else {
        None
      }
    }

  /** Bit `i` set for each primitive type ID `i` in `ids`, which are 0 to 63. */
  private[rapids] def typeIdMask(ids: Seq[Int]): Long = ids.foldLeft(0L) { (mask, id) =>
    require(id >= 0 && id < 64, s"Variant primitive type IDs are 0 to 63, got $id")
    mask | (1L << id)
  }

  /** `UnrecognizedPrimitiveTypeIds` as the fused extraction's unknown type mask. */
  private[rapids] lazy val UnrecognizedPrimitiveTypeMask: Long =
    typeIdMask(UnrecognizedPrimitiveTypeIds)

  // The status column is non-nullable UINT8. If cuDF changes that, contains fails the query
  // rather than reading the wrong width.
  private def statusScalar(status: VariantOperationStatus): Scalar =
    Scalar.fromUnsignedByte(status.getNativeId.toByte)

  private def containsStatus(statuses: ColumnView, status: VariantOperationStatus): Boolean = {
    withResource(statusScalar(status))(needle => statuses.contains(needle))
  }

  private def countStatus(statuses: ColumnView, status: VariantOperationStatus): Long = {
    withResource(statusScalar(status)) { needle =>
      withResource(statuses.equalTo(needle)) { matches =>
        withResource(matches.sum(DType.INT64)) { count =>
          if (count.isValid) count.getLong else 0L
        }
      }
    }
  }

  private def normalizeIntegers(decoded: Seq[ColumnVector]): ColumnVector = {
    require(decoded.length == 4, s"expected four integer decoders, got ${decoded.length}")

    withResource(new CloseableHolder(decoded(3).copyToColumnVector())) { result =>
      decoded.take(3).reverse.foreach { value =>
        withResource(value.castTo(DType.INT64)) { widened =>
          result.setAndCloseOld(result.get.replaceNulls(widened))
        }
      }
      result.get.incRefCount()
    }
  }

  private def narrowInteger(input: ColumnVector, dt: DataType): ColumnVector = dt match {
    case LongType => input.incRefCount()
    case ByteType =>
      nullifyOutOfRangeAndCast(input, Byte.MinValue.toLong, Byte.MaxValue.toLong, DType.INT8)
    case ShortType =>
      nullifyOutOfRangeAndCast(input, Short.MinValue.toLong, Short.MaxValue.toLong, DType.INT16)
    case IntegerType =>
      nullifyOutOfRangeAndCast(input, Int.MinValue.toLong, Int.MaxValue.toLong, DType.INT32)
    case other =>
      throw new IllegalArgumentException(s"unsupported integral Variant target type: $other")
  }

  private def nullifyOutOfRangeAndCast(
      input: ColumnView,
      minValue: Long,
      maxValue: Long,
      targetType: DType): ColumnVector = {
    val aboveMin = withResource(Scalar.fromLong(minValue)) { min =>
      input.greaterOrEqualTo(min)
    }
    val belowMax = closeOnExcept(aboveMin) { _ =>
      withResource(Scalar.fromLong(maxValue)) { max =>
        input.lessOrEqualTo(max)
      }
    }
    val inRange = withResource(Seq(aboveMin, belowMax)) { _ =>
      aboveMin.and(belowMax)
    }
    val masked = withResource(inRange) { inRange =>
      withResource(Scalar.fromNull(DType.INT64)) { nullValue =>
        inRange.ifElse(input, nullValue)
      }
    }
    withResource(masked)(_.castTo(targetType))
  }

  private[rapids] def evaluateOnCpu(
      input: GpuColumnVector,
      fallbackBridge: GpuCpuBridgeExpression): ColumnVector = NvtxRegistry.VARIANT_CPU_BRIDGE {
    val inputColumns = Array[org.apache.spark.sql.vectorized.ColumnVector](input.incRefCount())
    withResource(new ColumnarBatch(inputColumns, input.getBase.getRowCount.toInt)) { batch =>
      withResource(fallbackBridge.columnarEval(batch)) { result =>
        result.getBase.incRefCount()
      }
    }
  }

  /** The steps of a supported path, so `$.a[0]` gives `.a` and `[0]`; None for other paths. */
  def supportedPathSteps(path: String): Option[Seq[String]] =
    parseSupportedPath(path).map(p => PathStep.findAllIn(p.substring(1)).toSeq)

  /**
   * The primitive type IDs (0 to 63) that this JVM's Spark rejects, found by evaluating Spark's own
   * `try_variant_get` once per ID on a one-byte primitive at the root. A path step that meets a
   * primitive reads only its type, so Spark throws exactly for the IDs it does not recognize.
   * Spark 4.0 to 4.2 recognize 0 to 16 and 20. Asking Spark keeps the GPU in step with any build,
   * including Databricks, that recognizes a different set.
   */
  private[rapids] lazy val UnrecognizedPrimitiveTypeIds: Seq[Int] = {
    val probe = VariantGet(BoundReference(0, VariantType, nullable = true), Literal("$[0]"),
      IntegerType, failOnError = false, timeZoneId = Some("UTC"))
    val metadata = Array[Byte](1, 0, 0)
    probeUnrecognizedIds { id =>
      probe.eval(InternalRow(new VariantVal(Array((id << 2).toByte), metadata)))
    }
  }

  private val UnknownPrimitiveCondition = "UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT"

  /**
   * The IDs for which `eval` throws Spark's unknown-primitive error. Any other failure says nothing
   * about the ID, so it is logged and the ID is treated as unrecognized: that costs a CPU fallback
   * for batches with missing rows but never returns NULL where Spark would throw.
   */
  private[rapids] def probeUnrecognizedIds(eval: Int => Unit): Seq[Int] = {
    val unexpected = scala.collection.mutable.ArrayBuffer[(Int, Throwable)]()
    val ids = (0 until 64).filter { id =>
      try {
        eval(id)
        false
      } catch {
        case e: SparkThrowable if e.getCondition == UnknownPrimitiveCondition => true
        case e @ (_: Exception | _: LinkageError) =>
          unexpected += id -> e
          true
      }
    }
    unexpected.headOption.foreach { case (id, e) =>
      logWarning("Probing Spark's Variant primitive type IDs failed unexpectedly for " +
        s"${unexpected.size} of 64 IDs (${unexpected.map(_._1).mkString(", ")}). " +
        "try_variant_get batches with missing paths fall back to the CPU when they meet those " +
        s"IDs. First failure, for ID $id:", e)
    }
    ids
  }

  def parseSupportedPath(pathExpr: Expression): Option[String] = pathExpr match {
    case Literal(path: UTF8String, _) => parseSupportedPath(path.toString)
    case Literal(path: String, _) => parseSupportedPath(path)
    case _ => None
  }

  def parseSupportedPath(path: String): Option[String] = {
    val validIndexes =
      ArrayIndex.findAllMatchIn(path).forall(index => Try(index.group(1).toInt).isSuccess)
    if (SupportedPath.pattern.matcher(path).matches && validIndexes) {
      Some(path)
    } else {
      None
    }
  }
}
