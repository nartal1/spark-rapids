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

import java.lang.reflect.Modifier
import java.util.Optional

import scala.collection.mutable

import ai.rapids.cudf.{ColumnVector, ColumnView, DType, Scalar, Table, VariantOperationResult,
  VariantUtils}
import ai.rapids.cudf.ast.{AstExpression, BinaryOperation, BinaryOperator, ColumnReference,
  Literal}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.RapidsPluginImplicits._

/**
 * Adapts Spark's physical Variant layout to cuDF and scopes ownership of raw extraction results.
 * This is not a validator for the complete Variant encoding or an implementation of Spark casts.
 */
private[rapids] object GpuVariantExtraction {
  /** Extraction and the exact-type cast, which every target needs. */
  def hasRequiredApis(loadClass: String => Class[_]): Boolean =
    hasApis(loadClass, statusCastRequired = false)

  /** The APIs above plus the status-aware cast, which only decimal targets decode through. */
  def hasDecimalApis(loadClass: String => Class[_]): Boolean =
    hasApis(loadClass, statusCastRequired = true)

  /**
   * The required APIs plus the multi-path extraction, which only combined extractions call: a
   * static `getVariantFieldValuesWithStatus(ColumnView, String[])` returning one result per path.
   */
  def hasMultiFieldApis(loadClass: String => Class[_]): Boolean = {
    hasRequiredApis(loadClass) && {
      try {
        val utils = loadClass("ai.rapids.cudf.VariantUtils")
        val result = loadClass("ai.rapids.cudf.VariantOperationResult")
        val extract = utils.getMethod("getVariantFieldValuesWithStatus", classOf[ColumnView],
          classOf[Array[String]])
        extract.getReturnType == java.lang.reflect.Array.newInstance(result, 0).getClass &&
          Modifier.isStatic(extract.getModifiers)
      } catch {
        case _: ClassNotFoundException | _: NoSuchMethodException | _: LinkageError => false
      }
    }
  }

  /**
   * The required APIs plus the integer decode that accepts every encoded width,
   * `castVariantIntegerWithStatus(ColumnView, DType, ColumnView)`, and the one-pass status count,
   * `countVariantStatuses(ColumnView)`, both static.
   */
  def hasIntegerDecodeApis(loadClass: String => Class[_]): Boolean = {
    hasRequiredApis(loadClass) && {
      try {
        val utils = loadClass("ai.rapids.cudf.VariantUtils")
        val result = loadClass("ai.rapids.cudf.VariantOperationResult")
        val cast = utils.getMethod("castVariantIntegerWithStatus", classOf[ColumnView],
          classOf[DType], classOf[ColumnView])
        val count = utils.getMethod("countVariantStatuses", classOf[ColumnView])
        cast.getReturnType == result && count.getReturnType == classOf[Array[Long]] &&
          Seq(cast, count).forall(m => Modifier.isStatic(m.getModifiers))
      } catch {
        case _: ClassNotFoundException | _: NoSuchMethodException | _: LinkageError => false
      }
    }
  }

  /**
   * The required APIs plus the fused typed extraction: a static
   * `extractTypedVariantFields(ColumnView, String[], DType[], boolean[], long, boolean)` returning
   * one result per path, results that carry their status counts (`getStatusCounts()`), and the
   * `UNKNOWN_TYPE` status that a path step through a masked primitive type ID reports.
   */
  def hasTypedExtractionApis(loadClass: String => Class[_]): Boolean = {
    hasRequiredApis(loadClass) && {
      try {
        val utils = loadClass("ai.rapids.cudf.VariantUtils")
        val result = loadClass("ai.rapids.cudf.VariantOperationResult")
        val status = loadClass("ai.rapids.cudf.VariantOperationStatus")
        val extract = utils.getMethod("extractTypedVariantFields", classOf[ColumnView],
          classOf[Array[String]], classOf[Array[DType]], classOf[Array[Boolean]],
          java.lang.Long.TYPE, java.lang.Boolean.TYPE)
        extract.getReturnType == java.lang.reflect.Array.newInstance(result, 0).getClass &&
          Modifier.isStatic(extract.getModifiers) &&
          result.getMethod("getStatusCounts").getReturnType == classOf[Array[Long]] &&
          status.getField("UNKNOWN_TYPE").getType == status
      } catch {
        case _: ClassNotFoundException | _: NoSuchMethodException | _: NoSuchFieldException |
            _: LinkageError => false
      }
    }
  }

  /**
   * The fused typed extraction plus Spark's TRY cast and the stored types of mismatched rows: a
   * static `extractTypedVariantFields(ColumnView, String[], DType[], boolean[], boolean[], long,
   * boolean, boolean)` returning one result per path, results that carry the stored types
   * (`getSourceTypes()`, `getSourceTypeCounts()`), and `VariantLogicalType`, which numbers them.
   */
  def hasTypedTryCastApis(loadClass: String => Class[_]): Boolean = {
    hasTypedExtractionApis(loadClass) && {
      try {
        val utils = loadClass("ai.rapids.cudf.VariantUtils")
        val result = loadClass("ai.rapids.cudf.VariantOperationResult")
        val logicalType = loadClass("ai.rapids.cudf.VariantLogicalType")
        val flags = classOf[Array[Boolean]]
        val extract = utils.getMethod("extractTypedVariantFields", classOf[ColumnView],
          classOf[Array[String]], classOf[Array[DType]], flags, flags, java.lang.Long.TYPE,
          java.lang.Boolean.TYPE, java.lang.Boolean.TYPE)
        extract.getReturnType == java.lang.reflect.Array.newInstance(result, 0).getClass &&
          Modifier.isStatic(extract.getModifiers) &&
          result.getMethod("getSourceTypes").getReturnType == classOf[ColumnVector] &&
          result.getMethod("getSourceTypeCounts").getReturnType == classOf[Array[Long]] &&
          logicalType.getMethod("getNativeId").getReturnType == java.lang.Integer.TYPE
      } catch {
        case _: ClassNotFoundException | _: NoSuchMethodException | _: LinkageError => false
      }
    }
  }

  /**
   * The TRY cast plus Spark's decimal targets: a static `extractTypedVariantFields(ColumnView,
   * String[], DType[], boolean[], boolean[], int[] sparkDecimalPrecisions, long, boolean,
   * boolean)` returning one result per path. A decimal path with a precision decodes as
   * `try_variant_get` to `decimal(precision, -scale)` does.
   */
  def hasTypedDecimalApis(loadClass: String => Class[_]): Boolean = {
    hasTypedTryCastApis(loadClass) && {
      try {
        val utils = loadClass("ai.rapids.cudf.VariantUtils")
        val result = loadClass("ai.rapids.cudf.VariantOperationResult")
        val flags = classOf[Array[Boolean]]
        val extract = utils.getMethod("extractTypedVariantFields", classOf[ColumnView],
          classOf[Array[String]], classOf[Array[DType]], flags, flags, classOf[Array[Int]],
          java.lang.Long.TYPE, java.lang.Boolean.TYPE, java.lang.Boolean.TYPE)
        extract.getReturnType == java.lang.reflect.Array.newInstance(result, 0).getClass &&
          Modifier.isStatic(extract.getModifiers)
      } catch {
        case _: ClassNotFoundException | _: NoSuchMethodException | _: LinkageError => false
      }
    }
  }

  /**
   * The Spark decimal targets plus Java 17's text of DOUBLE and FLOAT values read as STRING: a
   * static `extractTypedVariantFields(ColumnView, String[], DType[], TypedExtractOptions)`
   * returning one result per path, whose options builder takes every option the other overloads
   * take and `withSparkFloatToString(SparkFloatToString)`, with `SparkFloatToString.JAVA17`.
   */
  def hasTypedFloatToStringApis(loadClass: String => Class[_]): Boolean = {
    hasTypedDecimalApis(loadClass) && {
      try {
        val utils = loadClass("ai.rapids.cudf.VariantUtils")
        val result = loadClass("ai.rapids.cudf.VariantOperationResult")
        val options = loadClass("ai.rapids.cudf.VariantUtils$TypedExtractOptions")
        val builder = loadClass("ai.rapids.cudf.VariantUtils$TypedExtractOptions$Builder")
        val format = loadClass("ai.rapids.cudf.VariantUtils$SparkFloatToString")
        val extract = utils.getMethod("extractTypedVariantFields", classOf[ColumnView],
          classOf[Array[String]], classOf[Array[DType]], options)
        val flags = classOf[Array[Boolean]]
        val setters = Seq(
          builder.getMethod("withAnyWidthInteger", flags),
          builder.getMethod("withSparkTryCast", flags),
          builder.getMethod("withSparkDecimalPrecisions", classOf[Array[Int]]),
          builder.getMethod("withUnknownTypeMask", java.lang.Long.TYPE),
          builder.getMethod("withStatus", java.lang.Boolean.TYPE),
          builder.getMethod("withSourceTypes", java.lang.Boolean.TYPE),
          builder.getMethod("withSparkFloatToString", format))
        extract.getReturnType == java.lang.reflect.Array.newInstance(result, 0).getClass &&
          Modifier.isStatic(extract.getModifiers) &&
          Modifier.isStatic(options.getMethod("builder").getModifiers) &&
          setters.forall(_.getReturnType == builder) &&
          builder.getMethod("build").getReturnType == options &&
          format.getField("JAVA17").getType == format
      } catch {
        case _: ClassNotFoundException | _: NoSuchMethodException | _: NoSuchFieldException |
            _: LinkageError => false
      }
    }
  }

  private def hasApis(loadClass: String => Class[_], statusCastRequired: Boolean): Boolean = {
    try {
      val utils = loadClass("ai.rapids.cudf.VariantUtils")
      val result = loadClass("ai.rapids.cudf.VariantOperationResult")
      val status = loadClass("ai.rapids.cudf.VariantOperationStatus")
      val extract = utils.getMethod("getVariantFieldValueWithStatus", classOf[ColumnView],
        classOf[String])
      val cast = utils.getMethod("castVariantValue", classOf[ColumnView], classOf[DType])
      val statusCast = if (statusCastRequired) {
        Seq(utils.getMethod("castVariantValueWithStatus", classOf[ColumnView], classOf[DType],
          classOf[ColumnView]))
      } else {
        Seq.empty
      }
      extract.getReturnType == result &&
        cast.getReturnType == classOf[ColumnVector] &&
        statusCast.forall(_.getReturnType == result) &&
        (Seq(extract, cast) ++ statusCast).forall(m => Modifier.isStatic(m.getModifiers)) &&
        classOf[AutoCloseable].isAssignableFrom(result) &&
        result.getMethod("getValue").getReturnType == classOf[ColumnVector] &&
        result.getMethod("getStatus").getReturnType == classOf[ColumnVector] &&
        result.getMethod("close").getReturnType == java.lang.Void.TYPE &&
        status.getMethod("getNativeId").getReturnType == java.lang.Integer.TYPE &&
        status.getField("VARIANT_NULL").getType == status &&
        status.getField("MALFORMED_VARIANT").getType == status
    } catch {
      case _: ClassNotFoundException | _: NoSuchMethodException | _: NoSuchFieldException |
          _: LinkageError => false
    }
  }

  /**
   * The checks that depend only on one batch's input, or on a path prefix, shared by every
   * extraction from that input so that each runs at most once per batch. Holds only the answers;
   * the view belongs to the scope that created this object, and no check runs after it closes.
   *
   * Prefixes are resolved one per call, in path order, stopping at the first prefix that settles
   * the answer. The check reads only a header byte, but extraction copies the whole value at the
   * prefix, and the prefixes of one path are nested, so a combined call could hold several
   * copies of the same bytes.
   */
  final class BatchChecks private[GpuVariantExtraction] (cudfVariant: ColumnView) {
    private val sizeChecks = mutable.HashMap.empty[Long, Boolean]
    private var headerCheck: Option[Boolean] = None
    private val rootChecks = mutable.HashMap.empty[Seq[Int], Boolean]
    private val prefixChecks = mutable.HashMap.empty[(Seq[Int], String), Boolean]

    // How often each check ran, for tests.
    private[rapids] var sizeCheckRuns = 0
    private[rapids] var headerCheckRuns = 0
    private[rapids] var rootCheckRuns = 0
    private[rapids] var prefixesResolved = 0

    def exceedsSizeLimit(sizeLimit: Long): Boolean = sizeChecks.getOrElseUpdate(sizeLimit, {
      sizeCheckRuns += 1
      GpuVariantExtraction.exceedsSizeLimit(cudfVariant, sizeLimit)
    })

    def hasInvalidMetadataHeader: Boolean = headerCheck.getOrElse {
      headerCheckRuns += 1
      val invalid = GpuVariantExtraction.hasInvalidMetadataHeader(cudfVariant)
      headerCheck = Some(invalid)
      invalid
    }

    /** See `Extraction.failsVariantConstructor`. */
    def failsVariantConstructor(path: String, sizeLimit: Long): Boolean =
      exceedsSizeLimit(sizeLimit) || (!path.startsWith("$.") && hasInvalidMetadataHeader)

    // Rows under a SQL-null parent can carry any bytes, so the root is read through a view with
    // the parent's validity.
    def rootHasUnrecognizedPrimitive(unrecognizedIds: Seq[Int]): Boolean =
      rootChecks.getOrElseUpdate(unrecognizedIds, NvtxRegistry.VARIANT_PREFIX_PROBE {
        rootCheckRuns += 1
        withResource(cudfVariant.getChildColumnView(1)) { value =>
          withResource(value.getChildColumnView(0)) { bytes =>
            withResource(new ColumnView(DType.LIST, cudfVariant.getRowCount,
                Optional.of[java.lang.Long](cudfVariant.getNullCount), cudfVariant.getValid,
                value.getOffsets, Array(bytes))) { parentValue =>
              withResource(parentValue.extractListElement(0)) { header =>
                anyUnrecognizedPrimitive(header, unrecognizedIds)
              }
            }
          }
        }
      })

    /** True when any row's value at any of `prefixes` is such a primitive. */
    def anyPrefixHasUnrecognizedPrimitive(
        prefixes: Seq[String],
        unrecognizedIds: Seq[Int]): Boolean = {
      def known(prefix: String) = prefixChecks.get((unrecognizedIds, prefix))
      prefixes.exists(known(_).contains(true)) || {
        prefixes.distinct.filter(known(_).isEmpty).exists { prefix =>
          resolvePrefix(prefix, unrecognizedIds)
        }
      }
    }

    private def resolvePrefix(
        prefix: String,
        unrecognizedIds: Seq[Int]): Boolean = NvtxRegistry.VARIANT_PREFIX_PROBE {
      prefixesResolved += 1
      val unrecognized =
        withResource(VariantUtils.getVariantFieldValueWithStatus(cudfVariant, prefix)) { step =>
          withResource(step.getValue.extractListElement(0)) { header =>
            anyUnrecognizedPrimitive(header, unrecognizedIds)
          }
        }
      prefixChecks.put((unrecognizedIds, prefix), unrecognized)
      unrecognized
    }
  }

  /**
   * The extraction result for one batch, together with the normalized cuDF Variant view it was
   * computed from and the checks shared by every extraction from that view, so that the checks
   * below reuse the view instead of rebuilding it.
   */
  final class Extraction private[GpuVariantExtraction] (
      result: VariantOperationResult,
      cudfVariant: ColumnView,
      val path: String,
      private[rapids] val checks: BatchChecks) {
    def getValue: ColumnVector = result.getValue
    def getStatus: ColumnVector = result.getStatus
    def rowCount: Long = cudfVariant.getRowCount
    def parentNullCount: Long = cudfVariant.getNullCount

    /**
     * Returns true when a row could fail Spark's Variant constructor, which runs before Spark
     * reads the path. The constructor rejects metadata that is empty or has a version other than
     * 1, and a value or metadata longer than `sizeLimit` bytes. cuDF with Spark's object lookup
     * reports such rows as MALFORMED_VARIANT on every path. Earlier cuDF builds never checked the
     * sizes, and checked the metadata header only when they resolved an object key, which for a
     * path that starts with an object key happens for every row with a non-null parent, so these
     * checks remain. Rows under a SQL-null parent are ignored by the header check; the size check
     * may count them, which only costs a fallback. Both checks depend only on the input, so they
     * run once per batch.
     */
    def failsVariantConstructor(sizeLimit: Long = SparkVariantSizeLimit): Boolean =
      checks.failsVariantConstructor(path, sizeLimit)

    /**
     * Returns true when a row may have reported MISSING_PATH because a path step met a primitive
     * with a type ID that Spark does not recognize. Spark raises an error for such a row, while
     * cuDF reports the step as missing. Checks the root value of every row with a non-null parent,
     * and the value at every proper prefix of the path: a prefix that resolves to such a primitive
     * leaves the next step missing. A leaf with such a type ID is rejected by every decoder, so
     * it is not checked here.
     */
    def hasUnrecognizedPrimitiveStep: Boolean = {
      hasUnrecognizedPrimitiveStep(GpuVariantGet.UnrecognizedPrimitiveTypeIds)
    }

    private[rapids] def hasUnrecognizedPrimitiveStep(unrecognizedIds: Seq[Int]): Boolean = {
      // Every row with a non-null parent reaches the root: a decoded value, a Variant null or a
      // missing step under an object or array root cannot have such a root, and the caller has
      // already ruled out malformed rows. The root and each prefix are checked once per batch.
      unrecognizedIds.nonEmpty && (pathPrefixes(path) match {
        // A path the shared parser cannot split falls back rather than skipping the prefixes.
        case None => true
        case Some(prefixes) =>
          checks.rootHasUnrecognizedPrimitive(unrecognizedIds) ||
            checks.anyPrefixHasUnrecognizedPrimitive(prefixes, unrecognizedIds)
      })
    }
  }

  /**
   * One path of a fused extraction and the cuDF type it is decoded to. `anyWidthInteger` decodes
   * every encoded integer width into a signed integer target, as `castVariantIntegerWithStatus`
   * does, with OVERFLOW for a value that does not fit.
   *
   * `sparkTryCast` has cuDF convert a value stored as another type as Spark's TRY cast does where
   * it can (see `GpuVariantCoercion`), and return the stored type of every row it leaves
   * TYPE_MISMATCH. `gpuCastSources` are the stored types, as `VariantLogicalType` IDs, whose
   * mismatched rows the plugin then converts with its own GPU cast; they need `sparkTryCast`.
   *
   * A nonzero `sparkDecimalPrecision` p, for a decimal `dtype` of scale -s, decodes the path as
   * Spark's `decimal(p, s)`: a stored decimal is rescaled with HALF_UP, and one that does not fit
   * is OVERFLOW; with `sparkTryCast`, integers and booleans are converted too. Zero keeps cuDF's
   * plain decimal decode.
   *
   * `java17FloatText`, for a STRING target with `sparkTryCast`, has cuDF also convert a value
   * stored as DOUBLE or FLOAT, to the text of Java 17's `Double.toString` or `Float.toString`,
   * which is what Spark prints on Java 17 and 18 only (see `GpuVariantGet.isJava17FloatTextJvm`).
   * cuDF takes this option per call: it applies to every STRING target with `sparkTryCast` of a
   * call that has a target with this flag.
   */
  case class TypedTarget(
      path: String,
      dtype: DType,
      anyWidthInteger: Boolean,
      sparkTryCast: Boolean = false,
      gpuCastSources: Set[Int] = Set.empty,
      sparkDecimalPrecision: Int = 0,
      java17FloatText: Boolean = false) {
    require(sparkTryCast || gpuCastSources.isEmpty,
      "converting mismatched rows on the GPU needs their stored types, which need sparkTryCast")
    require(sparkDecimalPrecision == 0 || dtype.isDecimalType,
      s"a Spark decimal precision needs a decimal target, got $dtype")
    require(!java17FloatText || (sparkTryCast && dtype == DType.STRING),
      s"the Java 17 text of doubles and floats needs a STRING target with sparkTryCast, got " +
        s"$dtype with sparkTryCast $sparkTryCast")
  }

  /**
   * The typed result of one path of a fused extraction, with the input it was computed from and
   * the checks shared by every extraction from that input. The value is decoded already, and its
   * final status counts came back with it, so deciding coverage needs no device access beyond the
   * input checks.
   */
  final class TypedExtraction private[GpuVariantExtraction] (
      result: VariantOperationResult,
      cudfVariant: ColumnView,
      val target: TypedTarget,
      private[rapids] val checks: BatchChecks,
      unknownTypeMask: Long) {
    def path: String = target.path
    def getValue: ColumnVector = result.getValue
    def rowCount: Long = cudfVariant.getRowCount
    def parentNullCount: Long = cudfVariant.getNullCount

    /** The number of rows with each final status, indexed by the status's native ID. */
    def statusCounts: Array[Long] = result.getStatusCounts

    /**
     * For a `sparkTryCast` target, the number of TYPE_MISMATCH rows of each stored type, indexed
     * by `VariantLogicalType` ID; they came back with the status counts. None for other targets.
     */
    def sourceTypeCounts: Option[Array[Long]] =
      if (target.sparkTryCast) Option(result.getSourceTypeCounts) else None

    /**
     * For a `sparkTryCast` target, each row's stored type when its status is TYPE_MISMATCH, and
     * `VariantOperationResult.NO_SOURCE_TYPE` otherwise: a non-nullable UINT8 column, borrowed.
     */
    def getSourceTypes: ColumnVector = {
      require(target.sparkTryCast, s"$path was extracted without its stored types")
      result.getSourceTypes
    }

    /**
     * The value at this path decoded as exactly `dtype` with one more fused call, without any
     * conversion: rows stored as another type are null. The caller owns the column.
     */
    def decodeStored(dtype: DType): ColumnVector = {
      val results = extractTyped(cudfVariant, Seq(TypedTarget(path, dtype, false)),
        unknownTypeMask)
      withResource(results)(_.head.getValue.incRefCount())
    }

    /** See `Extraction.failsVariantConstructor`. */
    def failsVariantConstructor(sizeLimit: Long = SparkVariantSizeLimit): Boolean =
      checks.failsVariantConstructor(path, sizeLimit)
  }

  /**
   * One batch's normalized Variant view and the checks that every extraction from it shares,
   * whether raw or typed. Valid only inside `withExtractionScope`.
   */
  final class ExtractionScope private[GpuVariantExtraction] (cudfVariant: ColumnView) {
    private[rapids] val checks = new BatchChecks(cudfVariant)

    /** See `withRawExtractionCalls`. */
    def rawCalls(calls: Seq[Seq[String]])(f: Extraction => Unit): Unit = {
      require(calls.forall(_.nonEmpty), "every extraction call needs at least one path")
      calls.foreach { chunk =>
        consumeEach(extract(cudfVariant, chunk)) { (result, i) =>
          f(new Extraction(result, cudfVariant, chunk(i), checks))
        }
      }
    }

    /**
     * Extracts and decodes the targets with one fused native call per element of `calls`,
     * calling `f` once per target in order. Each result is borrowed only for its callback, which
     * must retain any column it keeps. A path step through a primitive whose type ID has its bit
     * set in `unknownTypeMask` reports UNKNOWN_TYPE instead of MISSING_PATH.
     */
    def typedCalls(
        calls: Seq[Seq[TypedTarget]],
        unknownTypeMask: Long)(f: TypedExtraction => Unit): Unit = {
      require(calls.forall(_.nonEmpty), "every extraction call needs at least one path")
      calls.foreach { chunk =>
        consumeEach(extractTyped(cudfVariant, chunk, unknownTypeMask)) { (result, i) =>
          f(new TypedExtraction(result, cudfVariant, chunk(i), checks, unknownTypeMask))
        }
      }
    }
  }

  /**
   * Returns false when a binary child cannot be viewed as LIST<UINT8>: a STRING child that holds
   * Int.MaxValue bytes or more uses 64-bit offsets, which a LIST view cannot read. Such a batch
   * has to be evaluated on the CPU.
   */
  /**
   * The bytes of the Variant value child. An extracted value is a byte range of its row's value,
   * so this bounds the payload of one extraction.
   */
  def valueBytes(variantStruct: ColumnView): Long = {
    withResource(variantStruct.getChildColumnView(0)) { value =>
      value.getType match {
        case DType.LIST => withResource(value.getChildColumnView(0))(_.getRowCount)
        case _ => dataLength(value)
      }
    }
  }

  def supportsLayout(variantStruct: ColumnView): Boolean = {
    (0 until variantStruct.getNumChildren).forall { i =>
      withResource(variantStruct.getChildColumnView(i)) { child =>
        child.getType != DType.STRING || dataLength(child) < Int.MaxValue
      }
    }
  }

  /**
   * Returns the decoder's owning column, or invokes fallback after extraction temporaries close.
   * Production and lifecycle tests share this boundary, so fallback never runs while extraction,
   * decoded columns, or STRING-to-LIST views are still held. Callers check `supportsLayout` first.
   */
  def extractOrElse(
      variantStruct: ColumnView,
      path: String)(decode: Extraction => Option[ColumnVector])
      (fallback: => ColumnVector): ColumnVector = {
    withRawExtraction(variantStruct, path)(decode).getOrElse(fallback)
  }

  /**
   * The callback borrows both result columns. Retain any returned column before this scope closes.
   * Callers check `supportsLayout` first.
   */
  def withRawExtraction[T](
      variantStruct: ColumnView,
      path: String)(f: Extraction => T): T = {
    withCudfVariantView(variantStruct) { cudfVariant =>
      withResource(extract(cudfVariant, Seq(path)).head) { result =>
        f(new Extraction(result, cudfVariant, path, new BatchChecks(cudfVariant)))
      }
    }
  }

  /** Extracts `paths` in calls of at most `pathsPerCall` paths; see the overload below. */
  def withRawExtractions(
      variantStruct: ColumnView,
      paths: Seq[String],
      pathsPerCall: Int)(f: Extraction => Unit): Unit = {
    require(pathsPerCall > 0, s"pathsPerCall must be positive, got $pathsPerCall")
    withRawExtractionCalls(variantStruct, paths.grouped(pathsPerCall).toSeq)(f)
  }

  /**
   * Extracts several paths from one batch, one native call per element of `calls`, calling `f`
   * once per path in order. The extractions share one `BatchChecks`. Each one is borrowed only
   * for its call: its columns are released as soon as `f` returns, so at most one call's raw
   * columns are held at once. A call with more than one path uses the multi-path API.
   * Callers check `supportsLayout` first.
   */
  def withRawExtractionCalls(
      variantStruct: ColumnView,
      calls: Seq[Seq[String]])(f: Extraction => Unit): Unit =
    withExtractionScope(variantStruct)(_.rawCalls(calls)(f))

  /**
   * Runs `f` over one batch's normalized Variant view, through which raw and typed extractions
   * from the batch share their checks. Callers check `supportsLayout` first.
   */
  def withExtractionScope[T](variantStruct: ColumnView)(f: ExtractionScope => T): T =
    withCudfVariantView(variantStruct)(cudfVariant => f(new ExtractionScope(cudfVariant)))

  /**
   * Extracts and decodes one path with the fused API. The callback borrows the result; retain any
   * returned column before this scope closes. Callers check `supportsLayout` first.
   */
  def withTypedExtraction[T](
      variantStruct: ColumnView,
      target: TypedTarget,
      unknownTypeMask: Long)(f: TypedExtraction => T): T = {
    withCudfVariantView(variantStruct) { cudfVariant =>
      withResource(extractTyped(cudfVariant, Seq(target), unknownTypeMask).head) { result =>
        f(new TypedExtraction(result, cudfVariant, target, new BatchChecks(cudfVariant),
          unknownTypeMask))
      }
    }
  }

  /** One owning result per path, from one native call. */
  private def extract(cudfVariant: ColumnView, paths: Seq[String]): Array[VariantOperationResult] =
    NvtxRegistry.VARIANT_EXTRACT {
      paths match {
        case Seq(path) => Array(VariantUtils.getVariantFieldValueWithStatus(cudfVariant, path))
        case _ => VariantUtils.getVariantFieldValuesWithStatus(cudfVariant, paths.toArray)
      }
    }

  /**
   * One owning typed result per target, with its status counts and without a status column,
   * from one native call. When any target has `sparkTryCast`, the call converts those targets
   * and returns the stored types of every path's mismatched rows; the overload with these
   * options is only called then, so an older cuDF without it serves the other targets. Likewise
   * the overload with Spark decimal precisions is only called when a target has one, and the
   * overload with options when a target asks for the Java 17 text of doubles and floats.
   */
  private def extractTyped(
      cudfVariant: ColumnView,
      targets: Seq[TypedTarget],
      unknownTypeMask: Long): Array[VariantOperationResult] = NvtxRegistry.VARIANT_EXTRACT {
    val paths = targets.map(_.path).toArray
    val dtypes = targets.map(_.dtype).toArray
    val anyWidthIntegers = targets.map(_.anyWidthInteger).toArray
    if (targets.exists(_.java17FloatText)) {
      extractTypedJava17FloatText(cudfVariant, targets, unknownTypeMask)
    } else if (targets.exists(_.sparkDecimalPrecision > 0)) {
      VariantUtils.extractTypedVariantFields(cudfVariant, paths, dtypes, anyWidthIntegers,
        targets.map(_.sparkTryCast).toArray, targets.map(_.sparkDecimalPrecision).toArray,
        unknownTypeMask, false, targets.exists(_.sparkTryCast))
    } else if (targets.exists(_.sparkTryCast)) {
      VariantUtils.extractTypedVariantFields(cudfVariant, paths, dtypes, anyWidthIntegers,
        targets.map(_.sparkTryCast).toArray, unknownTypeMask, false, true)
    } else {
      VariantUtils.extractTypedVariantFields(cudfVariant, paths, dtypes, anyWidthIntegers,
        unknownTypeMask, false)
    }
  }

  // Kept apart so that only a cuDF with the options overload (see hasTypedFloatToStringApis)
  // resolves its classes. A target with java17FloatText has sparkTryCast, so the call returns
  // the stored types, as the TRY cast overloads do.
  private def extractTypedJava17FloatText(
      cudfVariant: ColumnView,
      targets: Seq[TypedTarget],
      unknownTypeMask: Long): Array[VariantOperationResult] = {
    val precisions =
      if (targets.exists(_.sparkDecimalPrecision > 0)) {
        targets.map(_.sparkDecimalPrecision).toArray
      } else {
        null
      }
    val options = VariantUtils.TypedExtractOptions.builder()
      .withAnyWidthInteger(targets.map(_.anyWidthInteger).toArray)
      .withSparkTryCast(targets.map(_.sparkTryCast).toArray)
      .withSparkDecimalPrecisions(precisions)
      .withUnknownTypeMask(unknownTypeMask)
      .withStatus(false)
      .withSourceTypes(true)
      .withSparkFloatToString(VariantUtils.SparkFloatToString.JAVA17)
      .build()
    VariantUtils.extractTypedVariantFields(cudfVariant, targets.map(_.path).toArray,
      targets.map(_.dtype).toArray, options)
  }

  /**
   * Passes each result to `f` in order and closes it as soon as `f` returns. Every result is
   * closed, including those not yet reached when `f` fails.
   */
  private def consumeEach[R <: AutoCloseable](results: Array[R])(f: (R, Int) => Unit): Unit = {
    var next = 0
    try {
      while (next < results.length) {
        val i = next
        next += 1
        withResource(results(i))(f(_, i))
      }
    } finally {
      results.drop(next).safeClose()
    }
  }

  /**
   * Spark's VariantUtil.SIZE_LIMIT as this JVM sees it: 128 MiB in Spark 4.0, and in 4.1 unless
   * spark.testing lowers it to 16 MiB. Where VariantUtil is not visible, as on Databricks, the
   * smallest known limit keeps the check conservative; a lower limit only costs a fallback.
   */
  private[rapids] lazy val SparkVariantSizeLimit: Long = {
    try {
      Class.forName("org.apache.spark.types.variant.VariantUtil", true, getClass.getClassLoader)
        .getField("SIZE_LIMIT").getInt(null).toLong
    } catch {
      case _: ReflectiveOperationException | _: LinkageError => SmallestSparkVariantSizeLimit
    }
  }
  private val SmallestSparkVariantSizeLimit = 16L * 1024 * 1024
  private val VersionMask: Byte = 0x0F
  private val MetadataVersion: Byte = 1

  /**
   * The proper prefixes of a path, from the same parser that accepted it: `$.a.b[0]` gives `$.a`
   * and `$.a.b`. None for a path that parser does not accept.
   */
  private[rapids] def pathPrefixes(path: String): Option[Seq[String]] = {
    GpuVariantGet.supportedPathSteps(path).map { steps =>
      (1 until steps.length).map(n => "$" + steps.take(n).mkString)
    }
  }

  /** Groups sorted IDs into inclusive runs: 17, 18, 19, 21, 22 gives (17, 19) and (21, 22). */
  private[rapids] def idRanges(ids: Seq[Int]): Seq[(Int, Int)] = {
    ids.sorted.foldLeft(List.empty[(Int, Int)]) {
      case ((lo, hi) :: rest, id) if id == hi + 1 => (lo, id) :: rest
      case (acc, id) => (id, id) :: acc
    }.reverse
  }

  // A primitive (basic type 0) has its type ID in the upper six bits of the header byte, so a run
  // of IDs is a range of header values with the low two bits clear.
  // The AST is compiled per call: a CompiledExpression kept for the JVM's lifetime is reported
  // as leaked, and compiling costs about 0.1 ms.
  private def anyUnrecognizedPrimitive(header: ColumnView, unrecognizedIds: Seq[Int]): Boolean = {
    val h = new ColumnReference(0)
    val inRange = idRanges(unrecognizedIds).map { case (lo, hi) =>
      new BinaryOperation(BinaryOperator.NULL_LOGICAL_AND,
        new BinaryOperation(BinaryOperator.GREATER_EQUAL, h, Literal.ofInt(lo << 2)),
        new BinaryOperation(BinaryOperator.LESS_EQUAL, h, Literal.ofInt(hi << 2)))
    }.reduce[AstExpression](new BinaryOperation(BinaryOperator.NULL_LOGICAL_OR, _, _))
    val unrecognized = new BinaryOperation(BinaryOperator.NULL_LOGICAL_AND,
      new BinaryOperation(BinaryOperator.EQUAL,
        new BinaryOperation(BinaryOperator.BITWISE_AND, h, Literal.ofInt(3)), Literal.ofInt(0)),
      inRange)
    // AST literals are signed, so the UINT8 header is widened first.
    val flags = withResource(header.castTo(DType.INT32)) { widened =>
      withResource(new Table(widened)) { table =>
        withResource(unrecognized.compile())(_.computeColumn(table))
      }
    }
    withResource(flags) { f =>
      withResource(f.any()) { any => any.isValid && any.getBoolean }
    }
  }

  private def exceedsSizeLimit(cudfVariant: ColumnView, sizeLimit: Long): Boolean = {
    (0 until cudfVariant.getNumChildren).exists { i =>
      withResource(cudfVariant.getChildColumnView(i)) { bytes =>
        // No row can be longer than all of the child's bytes, so most batches need no kernel.
        val totalBytes = withResource(bytes.getChildColumnView(0))(_.getRowCount)
        totalBytes > sizeLimit && withResource(bytes.countElements()) { lengths =>
          withResource(lengths.max()) { longest => longest.isValid && longest.getInt > sizeLimit }
        }
      }
    }
  }

  // Counts the rows with a valid header under a non-null parent. The metadata list is viewed with
  // the parent's validity, so rows under a SQL-null parent give a null header, as does empty
  // metadata. The metadata's own null mask is not consulted: Spark never writes null metadata
  // under a non-null Variant, and such a row is read through its offsets.
  private def hasInvalidMetadataHeader(cudfVariant: ColumnView): Boolean = {
    val expected = cudfVariant.getRowCount - cudfVariant.getNullCount
    expected > 0 && expected != withResource(metadataHeaders(cudfVariant))(countVersionOne)
  }

  /** The first metadata byte of each row; null under a SQL-null parent or for empty metadata. */
  private def metadataHeaders(cudfVariant: ColumnView): ColumnVector = {
    withResource(cudfVariant.getChildColumnView(0)) { metadata =>
      withResource(metadata.getChildColumnView(0)) { bytes =>
        withResource(new ColumnView(DType.LIST, cudfVariant.getRowCount,
            Optional.of[java.lang.Long](cudfVariant.getNullCount), cudfVariant.getValid,
            metadata.getOffsets, Array(bytes))) { parentMetadata =>
          parentMetadata.extractListElement(0)
        }
      }
    }
  }

  private def countVersionOne(header: ColumnView): Long = {
    val version = withResource(Scalar.fromUnsignedByte(VersionMask)) { mask =>
      header.bitAnd(mask)
    }
    val matches = withResource(version) { v =>
      withResource(Scalar.fromUnsignedByte(MetadataVersion))(one => v.equalTo(one))
    }
    withResource(matches) { m =>
      withResource(m.sum(DType.INT64)) { count => if (count.isValid) count.getLong else 0L }
    }
  }

  // Keep physical access separate from extraction policy: is_variant_null, for example, must not
  // validate metadata or traverse a path.
  private def withCudfVariantView[T](variantStruct: ColumnView)(f: ColumnView => T): T = {
    require(variantStruct.getType == DType.STRUCT,
      s"expected Variant struct input, got ${variantStruct.getType}")
    require(variantStruct.getNumChildren == 2,
      s"expected Variant struct with value and metadata children, got " +
        s"${variantStruct.getNumChildren} children")

    variantStruct match {
      case owned: ColumnVector => withNormalizedVariantView(owned)(f)
      case _ =>
        // A borrowed view can carry a nonzero parent offset. getChildColumnView and getValid
        // expose unsliced children and the original mask, so rebuilding it directly loses that
        // offset. Materialize views first; the normal owning-column execution path needs no copy.
        withResource(variantStruct.copyToColumnVector()) { normalized =>
          withNormalizedVariantView(normalized)(f)
        }
    }
  }

  private def withNormalizedVariantView[T](variantStruct: ColumnVector)(f: ColumnView => T): T = {
    withResource(variantStruct.getChildColumnView(0)) { value =>
      withResource(variantStruct.getChildColumnView(1)) { metadata =>
        withByteList(metadata) { metadataBytes =>
          withByteList(value) { valueBytes =>
            withResource(new ColumnView(DType.STRUCT, variantStruct.getRowCount,
              Optional.of[java.lang.Long](variantStruct.getNullCount), variantStruct.getValid,
              null.asInstanceOf[ai.rapids.cudf.BaseDeviceMemoryBuffer],
              Array[ColumnView](metadataBytes, valueBytes)))(f)
          }
        }
      }
    }
  }

  private def withByteList[T](cv: ColumnView)(f: ColumnView => T): T = {
    cv.getType match {
      case DType.LIST => f(cv)
      case DType.STRING => withByteListView(cv)(f)
      case other =>
        throw new IllegalArgumentException(
          s"expected Variant physical binary child to be STRING or LIST, got $other")
    }
  }

  // Reinterprets STRING as LIST<UINT8> without a copy. The native LIST view copies the child view
  // by value and borrows the string buffers, which the owning input keeps alive during f.
  private def withByteListView[T](cv: ColumnView)(f: ColumnView => T): T = {
    val dataBuf = cv.getData
    val length = dataLength(cv)
    // A LIST view reads 32-bit offsets. cuDF switches to 64-bit offsets from Int.MaxValue bytes
    // by default; LIBCUDF_LARGE_STRINGS_THRESHOLD can lower that, which cudf-spark does not do.
    // supportsLayout sends larger children to the CPU before extraction.
    require(length < Int.MaxValue,
      s"Variant binary child with $length bytes needs 64-bit offsets, which is not supported")
    withResource(new ColumnView(DType.UINT8, length, Optional.of(0L), dataBuf,
        null)) { data =>
      withResource(new ColumnView(DType.LIST, cv.getRowCount,
          Optional.of[java.lang.Long](cv.getNullCount), cv.getValid, cv.getOffsets,
          Array(data)))(f)
    }
  }

  private def dataLength(cv: ColumnView): Long = Option(cv.getData).map(_.getLength).getOrElse(0L)
}
