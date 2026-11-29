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

import ai.rapids.cudf.{ColumnVector, ColumnView, DType, Scalar, VariantLogicalType,
  VariantOperationStatus}
import com.nvidia.spark.rapids.Arm.withResource

import org.apache.spark.sql.types.{BooleanType, ByteType, DataType, DoubleType, FloatType,
  IntegerType, LongType, ShortType, StringType}

/**
 * Whether `try_variant_get` converts on the GPU a value stored as another type than its target.
 * `Off` sends every batch with such a value to the CPU, as before the conversion existed.
 */
case class VariantCoercion(enabled: Boolean)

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
 * decimal target (with its Spark precision) that is decimals, integers and booleans. Where
 * Spark prints with Java 17's `Double.toString` and `Float.toString`, which it does on Java 17
 * and 18 (`GpuVariantGet.isVariantJava17FloatTextAvailable`), cuDF also prints doubles and
 * floats read as STRING with that text. It leaves the other rows TYPE_MISMATCH with their stored
 * type. This object decides from the stored types which of those the GPU can still finish: some
 * always give null, and strings the plugin converts with its own cast. Any other mismatched row,
 * and every MALFORMED_VARIANT or UNKNOWN_TYPE row, needs the CPU.
 *
 * These GPU casts are not Spark's, so those pairs stay on the CPU:
 * - DOUBLE and FLOAT to STRING when cuDF does not print them: the GPU cast prints the shortest
 *   digits that read back as the value, while Java 17's `Double.toString` and `Float.toString`
 *   print more digits for some values (1.23456789012345664E17, 1.23456792E8), and the GPU cast
 *   prints 5.0E-324 for Java's 4.9E-324. Java 19 and later print the shortest digits
 *   (JDK-4511638), which cuDF's Java 17 text does not match, so on those JVMs these rows stay
 *   on the CPU.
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
 * Only cuDF builds with the TRY cast reach this object, so it may refer to `VariantLogicalType`.
 */
private[rapids] object GpuVariantCoercion {
  val ObjectType: Int = VariantLogicalType.OBJECT.getNativeId
  val ArrayType: Int = VariantLogicalType.ARRAY.getNativeId
  val StringSource: Int = VariantLogicalType.STRING.getNativeId
  val UuidSource: Int = VariantLogicalType.UUID.getNativeId

  private val TypeMismatch = VariantOperationStatus.TYPE_MISMATCH.getNativeId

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
   * The stored types whose mismatched rows the plugin converts to `target` with its GPU cast,
   * where that cast gives Spark's TRY result: a STRING to BOOLEAN and the integers. cuDF
   * converts every other numeric and boolean pair itself, except a decimal it cannot round
   * provably as Java does to FLOAT or DOUBLE; the GPU cast from a decimal is not Java's
   * `BigDecimal.doubleValue` either, so those rows stay on the CPU. A decimal target has none:
   * the GPU casts from STRING, DOUBLE and FLOAT are not Spark's (see above).
   */
  def gpuCastSources(target: DataType): Set[Int] = target match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => Set(StringSource)
    case _ => Set.empty
  }

  /**
   * The stored types of `extraction`'s mismatched rows that need the GPU cast, when the GPU can
   * finish every mismatched row: each has a stored type that either always gives null or is one
   * of the target's `gpuCastSources`. None when some mismatched row needs the CPU, or the target
   * has no stored types.
   */
  def sourcesToCast(extraction: GpuVariantExtraction.TypedExtraction): Option[Seq[Int]] =
    extraction.sourceTypeCounts.flatMap { counts =>
      val target = extraction.target
      val alwaysNull = alwaysNullSources(target.dtype)
      val present = counts.indices.filter(counts(_) > 0)
      // Every mismatched row has a stored type; the sum guards against a row without one.
      val allTyped = counts.sum == extraction.statusCounts(TypeMismatch)
      if (allTyped && present.forall(s => alwaysNull(s) || target.gpuCastSources(s))) {
        Some(present.filter(target.gpuCastSources))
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
    case other => throw new IllegalArgumentException(s"unsupported Variant target type $other")
  }

  /** How a stored type is decoded unconverted, and its Spark type. */
  private def storedType(source: Int): (DType, DataType) = source match {
    case StringSource => (DType.STRING, StringType)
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
   */
  def tryCast(input: ColumnView, from: DataType, to: DataType): ColumnVector = (from, to) match {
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
   * stored type is that one. Returns an owning column of the target's type.
   */
  def convertMismatched(
      extraction: GpuVariantExtraction.TypedExtraction,
      sources: Seq[Int]): ColumnVector = {
    val to = sparkType(extraction.target.dtype)
    sources.foldLeft(extraction.getValue.incRefCount()) { (current, source) =>
      withResource(current) { _ =>
        val (dtype, from) = storedType(source)
        val converted = withResource(extraction.decodeStored(dtype)) { stored =>
          tryCast(stored, from, to)
        }
        withResource(converted) { _ =>
          val isSource = withResource(Scalar.fromUnsignedByte(source.toByte)) { id =>
            extraction.getSourceTypes.equalTo(id)
          }
          withResource(isSource)(_.ifElse(converted, current))
        }
      }
    }
  }
}
