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

import java.time.ZoneId
import java.util.concurrent.ConcurrentHashMap

import ai.rapids.cudf.{ColumnVector, ColumnView, DType, Scalar, VariantLogicalType,
  VariantOperationStatus}
import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.jni.GpuTimeZoneDB

import org.apache.spark.internal.Logging
import org.apache.spark.sql.types.{BooleanType, ByteType, DataType, DoubleType, FloatType,
  IntegerType, LongType, ShortType, StringType, TimestampType}

/**
 * Whether `try_variant_get` converts on the GPU a value stored as another type than its target.
 * `Off` sends every batch with such a value to the CPU, as before the conversion existed.
 * `castFloatToString` is `spark.rapids.sql.castFloatToString.enabled` when the plan was made:
 * when false, doubles and floats read as STRING are converted on the CPU, as the plugin's own
 * cast of a floating-point value to a string is then disabled. `castStringToTimestamp` is
 * `spark.rapids.sql.castStringToTimestamp.enabled` when the plan was made: when false, strings
 * read as TIMESTAMP are converted on the CPU, as the plugin's own cast of a string to a timestamp
 * is then disabled.
 */
case class VariantCoercion(
    enabled: Boolean,
    castFloatToString: Boolean = true,
    castStringToTimestamp: Boolean = true)

object VariantCoercion {
  val Off: VariantCoercion = VariantCoercion(enabled = false)
  val On: VariantCoercion = VariantCoercion(enabled = true)
}

/**
 * Spark's `try_variant_get` of a value stored as another type than the target, on the GPU.
 *
 * Spark (`VariantGet.cast`) turns a scalar into a literal of its stored type, every integer width
 * a BIGINT and a decimal its own DECIMAL(p, s), and evaluates `Cast(literal, target, TRY)` when
 * `Cast.canAnsiCast` allows the pair, else returns null. A UUID only casts to STRING, and an
 * object or array to STRING is its JSON. cuDF's fused extraction with `sparkTryCast` converts the
 * numeric and boolean pairs, and booleans, integers, decimals and UUIDs to STRING, itself; for a
 * decimal target (with its Spark precision) that is decimals, integers and booleans. It leaves
 * the other rows TYPE_MISMATCH with their stored type. This object decides from the stored
 * types which of those the GPU can still finish: some always give null, and strings, and
 * doubles and floats read as STRING, the plugin converts with its own cast. Any other
 * mismatched row, and every MALFORMED_VARIANT or UNKNOWN_TYPE row, needs the CPU.
 *
 * DOUBLE and FLOAT to STRING use the plugin's cast of a floating-point value to a string, as
 * `CAST(double AS STRING)` does, so they follow its config,
 * `spark.rapids.sql.castFloatToString.enabled`, and its incompatibility: the GPU prints the
 * shortest digits that read back as the value (ryu), while Java 17's `Double.toString` and
 * `Float.toString`, which Spark uses, print more digits for some values
 * (1.23456789012345664E17, where the GPU prints 1.2345678901234566E17, and 1.23456792E8), and
 * the GPU prints 5.0E-324 for Java's 4.9E-324. The text always reads back as the same value.
 * With the config disabled these rows stay on the CPU.
 *
 * These GPU casts are not Spark's, so those pairs stay on the CPU:
 * - STRING to DOUBLE and FLOAT: the GPU parse is not always correctly rounded
 *   (1.7976931348623157E307 comes out one unit in the last place off, and
 *   1.7976931348623158E308 infinite where Java rounds to `Double.MaxValue`), a FLOAT is the
 *   DOUBLE rounded again (1.00000017881393432617187499 rounds up where Java rounds down), and it
 *   does not read Java's hexadecimal floats (0x1p3).
 * - STRING to DECIMAL: Spark parses with `java.math.BigDecimal`, which reads any Unicode digit
 *   (Arabic-Indic U+0661 U+0662 is 12) and throws, even in `try_variant_get`, for an exponent
 *   it cannot represent (`1e2147483647`); the GPU parse returns null for both, and for some
 *   strings with an exponent and surrounding whitespace that Spark reads, and rounds others
 *   differently (`+980.452013675E-12` as DECIMAL(28,10) is 1.0E-9 in Spark, 1.00E-8 on the GPU).
 * - DOUBLE and FLOAT to DECIMAL: Spark converts the digits of `Double.toString`, while the GPU
 *   cast uses others (0.0005417633169827369 as DECIMAL(38,37) is ...3369 in Spark and ...33699
 *   on the GPU), and its non-ANSI mode returns a wrapped value instead of null for some values
 *   that overflow (1e20 as DECIMAL(9,2) gives 4134894.08).
 *
 * TIMESTAMP targets (`decodeTimestamps`): cuDF has no TRY cast to a timestamp, so the fused call
 * decodes the path as STRING and reports the other stored types. A value stored as a microsecond
 * TIMESTAMP is decoded by one more call. A STRING is cast by the plugin in the session time zone,
 * which gives
 * Spark's result for every format Spark reads (checked against CPU Spark 4.0 and 4.1.1 for ISO
 * 8601 with `Z`, offsets and zone names, 0 to 9 fractional digits, a space for `T`, dates alone,
 * surrounding whitespace and control characters, invalid text and DST gaps and overlaps), with
 * one exception: the instant of `Long.MinValue` microseconds, -290308-12-21T19:59:05.224192Z,
 * is null on the GPU and that instant in Spark, as for the plugin's own cast of a string to a
 * timestamp, which `spark.rapids.sql.castStringToTimestamp.enabled` gates; it gates these rows
 * too. A BOOLEAN, OBJECT, ARRAY or UUID is null (`Cast.canAnsiCast` rejects BOOLEAN, and Spark
 * reads no payload for any of them). LONG, DECIMAL, DOUBLE and FLOAT (Spark's own conversions of
 * seconds), DATE and TIMESTAMP_NTZ (shifted by the session time zone) and BINARY stay on the CPU.
 *
 * Only cuDF builds with the TRY cast reach this object, so it may refer to `VariantLogicalType`.
 */
private[rapids] object GpuVariantCoercion extends Logging {
  val ObjectType: Int = VariantLogicalType.OBJECT.getNativeId
  val ArrayType: Int = VariantLogicalType.ARRAY.getNativeId
  val BooleanSource: Int = VariantLogicalType.BOOLEAN.getNativeId
  val StringSource: Int = VariantLogicalType.STRING.getNativeId
  val DoubleSource: Int = VariantLogicalType.DOUBLE_VALUE.getNativeId
  val FloatSource: Int = VariantLogicalType.FLOAT_VALUE.getNativeId
  val TimestampSource: Int = VariantLogicalType.TIMESTAMP.getNativeId
  val UuidSource: Int = VariantLogicalType.UUID.getNativeId

  private val TypeMismatch = VariantOperationStatus.TYPE_MISMATCH.getNativeId
  private val Malformed = VariantOperationStatus.MALFORMED_VARIANT.getNativeId
  private val Success = VariantOperationStatus.SUCCESS.getNativeId

  /**
   * The stored types whose mismatched rows Spark returns as null for a `target` other than
   * STRING without reading the value's payload: an object or array (`invalidCast`) and a UUID.
   * The other stored types `Cast.canAnsiCast` rejects for a numeric or boolean target, DATE,
   * TIMESTAMP_NTZ and BINARY, and TIMESTAMP for BOOLEAN, are not here. Spark reads their payload
   * into a literal first and raises MALFORMED_VARIANT when it is truncated, which cuDF does not
   * check for a mismatched row; and cuDF's TIMESTAMP and TIMESTAMP_NTZ include the nanosecond
   * encodings, which Spark 4.0 to 4.2 reject with UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT.
   */
  def alwaysNullSources(target: DType): Set[Int] =
    if (target == DType.STRING) Set.empty else Set(ObjectType, ArrayType, UuidSource)

  /**
   * `alwaysNullSources` of a TIMESTAMP target, whose cuDF type is STRING: an object, array or
   * UUID, and a BOOLEAN, which `Cast.canAnsiCast` rejects and whose value is in its header.
   */
  val TimestampNullSources: Set[Int] = Set(ObjectType, ArrayType, UuidSource, BooleanSource)

  /**
   * The stored types whose mismatched rows the plugin converts to `target` with its GPU cast,
   * where that cast gives Spark's TRY result: a STRING to BOOLEAN and the integers. cuDF
   * converts every other numeric and boolean pair itself, except a decimal it cannot round
   * provably as Java does to FLOAT or DOUBLE; the GPU cast from a decimal is not Java's
   * `BigDecimal.doubleValue` either, so those rows stay on the CPU. A decimal target has none:
   * the GPU casts from STRING, DOUBLE and FLOAT are not Spark's (see above). A STRING target
   * converts a DOUBLE and a FLOAT when `castFloatToString` allows the plugin's cast of a
   * floating-point value to a string (see above). A TIMESTAMP target converts a STRING when
   * `castStringToTimestamp` allows it and the GPU parses strings in the session time zone
   * `timeZoneId` (see `gpuParsesStringsIn`).
   */
  def gpuCastSources(
      target: DataType,
      castFloatToString: Boolean = false,
      castStringToTimestamp: Boolean = false,
      timeZoneId: Option[String] = None): Set[Int] = target match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => Set(StringSource)
    case StringType if castFloatToString => Set(DoubleSource, FloatSource)
    case TimestampType
        if castStringToTimestamp && timeZoneId.exists(gpuParsesStringsIn) => Set(StringSource)
    case _ => Set.empty
  }

  /** `timeZoneId` as the plugin's cast of a string to a timestamp passes it to the parser. */
  private def parserTimeZone(timeZoneId: String): String =
    ZoneId.of(timeZoneId, ZoneId.SHORT_IDS).normalized().toString

  private val parsesStringsIn = new ConcurrentHashMap[String, java.lang.Boolean]()

  /**
   * Whether the GPU parses strings to timestamps in the session time zone `timeZoneId`: the
   * parser takes the time zones of its time zone database, which has the region time zones and
   * the whole-hour offsets (`-08:00`, `GMT+8`), and fails the whole batch for any other session
   * time zone, such as a fixed offset that is not a whole hour (`+05:30`). Strings read as
   * TIMESTAMP in such a zone are converted on the CPU. The answer for a zone is kept once the
   * plugin's time zone database has loaded; a failure, such as a database that did not load,
   * converts those strings on the CPU and is asked again for the next batch.
   */
  def gpuParsesStringsIn(timeZoneId: String): Boolean =
    Option(parsesStringsIn.get(timeZoneId)).map(_.booleanValue()).getOrElse {
      try {
        val parses =
          GpuTimeZoneDB.getIndexToTransitionTable(parserTimeZone(timeZoneId)) != null
        parsesStringsIn.put(timeZoneId, java.lang.Boolean.valueOf(parses))
        parses
      } catch {
        case e @ (_: Exception | _: LinkageError) =>
          logWarning(s"Checking whether the GPU parses timestamps in time zone $timeZoneId " +
            "failed; strings read as TIMESTAMP in that zone are converted on the CPU.", e)
          false
      }
    }

  /**
   * The stored types of `extraction`'s mismatched rows that need the GPU cast, when the GPU can
   * finish every mismatched row: each has a stored type that either always gives null or is one
   * of the target's `gpuCastSources`. None when some mismatched row needs the CPU, or the target
   * has no stored types. For a TIMESTAMP target, the stored type the GPU finishes is TIMESTAMP,
   * which `decodeTimestamps` decodes; its STRING rows are not mismatched.
   */
  def sourcesToCast(extraction: GpuVariantExtraction.TypedExtraction): Option[Seq[Int]] =
    extraction.sourceTypeCounts.flatMap { counts =>
      val target = extraction.target
      val (alwaysNull, converted) =
        if (target.timestamp) (TimestampNullSources, Set(TimestampSource))
        else (alwaysNullSources(target.dtype), target.gpuCastSources)
      val present = counts.indices.filter(counts(_) > 0)
      // Every mismatched row has a stored type; the sum guards against a row without one.
      val allTyped = counts.sum == extraction.statusCounts(TypeMismatch)
      if (allTyped && present.forall(s => alwaysNull(s) || converted(s))) {
        Some(present.filter(converted))
      } else {
        None
      }
    }

  /** The Spark type of a fused target's cuDF type. */
  private def sparkType(dtype: DType): DataType = dtype match {
    case DType.BOOL8 => BooleanType
    case DType.INT8 => ByteType
    case DType.INT16 => ShortType
    case DType.INT32 => IntegerType
    case DType.INT64 => LongType
    case DType.FLOAT32 => FloatType
    case DType.FLOAT64 => DoubleType
    case DType.STRING => StringType
    case DType.TIMESTAMP_MICROSECONDS => TimestampType
    case other => throw new IllegalArgumentException(s"unsupported Variant target type $other")
  }

  /** How a stored type is decoded unconverted, and its Spark type. */
  private def storedType(source: Int): (DType, DataType) = source match {
    case StringSource => (DType.STRING, StringType)
    case DoubleSource => (DType.FLOAT64, DoubleType)
    case FloatSource => (DType.FLOAT32, FloatType)
    case other => throw new IllegalArgumentException(s"no GPU cast from Variant type $other")
  }

  /**
   * Spark's `Cast(_, to, EvalMode.TRY)` of `input` for the pairs of `gpuCastSources`. The GPU
   * cast has no TRY mode, but for these pairs Spark's TRY cast is its non-ANSI cast with nulls
   * for the values ANSI rejects:
   * - STRING to an integer: ANSI parses with `UTF8String.toLongExact` and its narrower forms,
   *   which reject a decimal point that the non-ANSI parse accepts and truncates (`4.2`, `4.`);
   *   both trim the same whitespace and return null, or fail, for anything else. So a string
   *   with a `.` is null and every other row is the non-ANSI result.
   * - STRING to BOOLEAN: ANSI fails exactly where the non-ANSI cast is null.
   * - DOUBLE and FLOAT to STRING: no mode fails or gives null; this is the GPU cast of
   *   `CAST(double AS STRING)`, with its digits (see the object's notes).
   * - STRING to TIMESTAMP, in the session time zone `timeZoneId`: Spark's TRY cast is the
   *   non-ANSI `stringToTimestamp`, null for a string it cannot read, which is the GPU's
   *   non-ANSI cast (see the object's notes for the one instant that differs).
   */
  def tryCast(
      input: ColumnView,
      from: DataType,
      to: DataType,
      timeZoneId: Option[String] = None): ColumnVector = (from, to) match {
    case (DoubleType | FloatType, StringType) =>
      GpuCast.doCast(input, from, to)
    case (StringType, TimestampType) =>
      require(timeZoneId.isDefined, "a string is read as a timestamp in a session time zone")
      GpuCast.castStringToTimestamp(input, ansiMode = false, timeZoneId)
    case (StringType, ByteType | ShortType | IntegerType | LongType) =>
      withResource(GpuCast.doCast(input, from, to)) { legacy =>
        val hasPoint = withResource(Scalar.fromString("."))(input.stringContains)
        withResource(hasPoint) { _ =>
          withResource(Scalar.fromNull(legacy.getType)) { nul =>
            hasPoint.ifElse(nul, legacy)
          }
        }
      }
    case (StringType, BooleanType) =>
      GpuCast.doCast(input, from, to)
    case _ =>
      throw new IllegalArgumentException(s"no GPU TRY cast from $from to $to")
  }

  /**
   * `extraction`'s value with the mismatched rows of each of `sources` converted: each stored type
   * is decoded unconverted with one more fused call, cast with `tryCast`, and taken where the row's
   * stored type is that one. Returns an owning column of the target's type, or None when that
   * decode finds a value of the stored type malformed, such as a truncated double: Spark reads
   * the value before it casts it and raises MALFORMED_VARIANT, which the CPU then raises, while
   * the first call does not read the payload of a mismatched row.
   */
  def convertMismatched(
      extraction: GpuVariantExtraction.TypedExtraction,
      sources: Seq[Int]): Option[ColumnVector] = {
    val to = sparkType(extraction.target.dtype)
    sources.foldLeft(Option(extraction.getValue.incRefCount())) { (previous, source) =>
      previous.flatMap { current =>
        withResource(current) { _ =>
          val (dtype, from) = storedType(source)
          extraction.withStoredDecode(dtype) { stored =>
            if (stored.statusCounts.lift(Malformed).getOrElse(0L) > 0) {
              None
            } else {
              withResource(tryCast(stored.getValue, from, to, extraction.target.timeZoneId)) {
                converted =>
                  val isSource = withResource(Scalar.fromUnsignedByte(source.toByte)) { id =>
                    extraction.getSourceTypes.equalTo(id)
                  }
                  Some(withResource(isSource)(_.ifElse(converted, current)))
              }
            }
          }
        }
      }
    }
  }

  /**
   * The value of a TIMESTAMP target's extraction as an owning TIMESTAMP column, or None when some
   * row needs the CPU. The extraction decoded the path as STRING with the stored types of the
   * other rows, and `sources` (see `sourcesToCast`) holds TIMESTAMP when some rows hold one.
   *
   * The decoded strings, the JSON-derived case, are cast in the session time zone where the
   * target allows it (`gpuCastSources`), else the batch needs the CPU; this costs no more calls.
   * A TIMESTAMP_NTZ value is its own stored type, so it never reaches here. Values stored as
   * TIMESTAMP are decoded by one more fused call as TIMESTAMP_MICROSECONDS, which also accepts
   * TIMESTAMP_NTZ (none is left) and leaves the nanosecond encodings, which Spark rejects, null:
   * unless it decodes every TIMESTAMP row, the batch needs the CPU. The rows of the two are
   * disjoint, so each fills the other's nulls.
   */
  def decodeTimestamps(
      extraction: GpuVariantExtraction.TypedExtraction,
      sources: Seq[Int]): Option[ColumnVector] = {
    val target = extraction.target
    require(target.timestamp, s"${target.path} is not a TIMESTAMP target")
    require(sources.forall(_ == TimestampSource), s"no GPU conversion to TIMESTAMP from $sources")
    val strings = extraction.statusCounts.lift(Success).getOrElse(0L)
    if (strings > 0 && !target.gpuCastSources(StringSource)) {
      None
    } else {
      val cast = if (strings > 0) {
        tryCast(extraction.getValue, StringType, TimestampType, target.timeZoneId)
      } else {
        withResource(Scalar.fromNull(DType.TIMESTAMP_MICROSECONDS)) { nul =>
          ColumnVector.fromScalar(nul, extraction.rowCount.toInt)
        }
      }
      withResource(cast) { _ =>
        if (sources.isEmpty) {
          Some(cast.incRefCount())
        } else {
          val stored = extraction.sourceTypeCounts.map(_(TimestampSource)).getOrElse(-1L)
          extraction.withStoredDecode(DType.TIMESTAMP_MICROSECONDS, sourceTypes = false) {
            timestamps =>
              if (timestamps.statusCounts.lift(Success).getOrElse(0L) != stored) {
                None
              } else {
                Some(cast.replaceNulls(timestamps.getValue))
              }
          }
        }
      }
    }
  }
}
