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

import java.util.{Arrays, Optional}

import scala.collection.mutable

import ai.rapids.cudf.{ColumnVector, ColumnView, DType, HostColumnVector,
  VariantOperationStatus, VariantUtils}
import com.nvidia.spark.rapids.Arm.withResource
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Literal}
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DataType, DateType,
  Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType,
  TimestampNTZType, TimestampType, VariantType}
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

class GpuVariantGetSuite extends AnyFunSuite {
  private val byteListType = new HostColumnVector.ListType(
    true, new HostColumnVector.BasicType(false, DType.UINT8))
  private val encodedMetadata = Array[Byte](1, 1, 0, 2, 'i'.toByte, 'd'.toByte)
  private val encodedValue = Array[Byte](2, 1, 0, 0, 2, 12, 1)

  private def makeBinaryColumn(bytes: Array[Byte], asString: Boolean): ColumnVector = {
    if (asString) {
      ColumnVector.fromUTF8Strings(bytes)
    } else {
      ColumnVector.fromLists(byteListType, Arrays.asList(bytes.map(Byte.box): _*))
    }
  }

  private def assertMixedVariantExtraction(
      valueAsString: Boolean,
      metadataAsString: Boolean): Unit = {
    withResource(makeBinaryColumn(encodedValue, valueAsString)) { value =>
      withResource(makeBinaryColumn(encodedMetadata, metadataAsString)) { metadata =>
        withResource(ColumnVector.makeStruct(1, value, metadata)) { variant =>
          withResource(new GpuColumnVector(VariantType, variant.incRefCount())) { input =>
            val expression = GpuVariantGet(Literal(0), "$.id", IntegerType, null)
            withResource(expression.doColumnar(input)) { result =>
              withResource(result.copyToHost()) { host =>
                assert(!host.isNull(0))
                assert(host.getInt(0) == 1)
              }
            }
          }
        }
      }
    }
  }

  // Spark Variant binary encoding for [true, 1.25f, -2.5d]. Keep this encoded because
  // Databricks Spark 4.0 does not expose the OSS org.apache.spark.types.variant API.
  private val exactScalarArrayValue = Array[Byte](
    3, 3, 0, 1, 6, 15, 4, 56, 0, 0, -96, 63, 28, 0, 0, 0, 0, 0, 0, 4, -64)
  private val emptyMetadata = Array[Byte](1, 0, 0)

  private def binaryRows(rows: Seq[Array[Byte]], asString: Boolean): ColumnVector = {
    if (asString) {
      ColumnVector.fromUTF8Strings(rows: _*)
    } else {
      val lists = rows.map(bytes => Arrays.asList(bytes.map(Byte.box): _*))
      ColumnVector.fromLists(byteListType, lists: _*)
    }
  }

  private def withVariant[T](
      rows: Seq[Array[Byte]],
      metadata: Array[Byte] = encodedMetadata,
      valueAsString: Boolean = false,
      metadataAsString: Boolean = false)(f: ColumnView => T): T = {
    withResource(binaryRows(rows, valueAsString)) { values =>
      withResource(binaryRows(rows.map(_ => metadata), metadataAsString)) { metas =>
        withResource(ColumnVector.makeStruct(rows.length, values, metas))(f)
      }
    }
  }

  private def integerObject(value: Long, width: Int): Array[Byte] = {
    val tag = Map(1 -> 12, 2 -> 16, 4 -> 20, 8 -> 24)(width).toByte
    val payload = Array(tag) ++ Array.tabulate(width)(i => (value >> (8 * i)).toByte)
    Array[Byte](2, 1, 0, 0, payload.length.toByte) ++ payload
  }

  private def noFallback: ColumnVector = fail("unexpected CPU fallback")

  private def decode(raw: GpuVariantExtraction.Extraction, dt: DataType)(
      fallback: => ColumnVector): ColumnVector =
    GpuVariantGet.decodeVariantField(raw, dt).getOrElse(fallback)

  private def withParentNulls[T](variant: ColumnView, nullRows: Set[Int])(
      f: ColumnView => T): T = {
    val rows = variant.getRowCount.toInt
    val validity = (0 until rows).map { i =>
      if (nullRows(i)) null else java.lang.Integer.valueOf(i)
    }
    withResource(ColumnVector.fromBoxedInts(validity: _*)) { mask =>
      withResource(variant.getChildColumnView(0)) { value =>
        withResource(variant.getChildColumnView(1)) { metadata =>
          withResource(new ColumnView(DType.STRUCT, rows,
              Optional.of[java.lang.Long](mask.getNullCount), mask.getValid, null,
              Array[ColumnView](value, metadata)))(f)
        }
      }
    }
  }

  /**
   * Checks the GPU result and returns Some, or returns None when the batch fell back. The fused
   * extraction, where the target has one, must fall back exactly when the raw extraction does
   * and otherwise return the same values.
   */
  private def decodeOrFallback(variant: ColumnView, dt: DataType, path: String = "$.id")(
      check: HostColumnVector => Unit): Option[Unit] = {
    val raw = GpuVariantExtraction.withRawExtraction(variant, path) { raw =>
      var calls = 0
      withResource(decode(raw, dt) {
        calls += 1
        ColumnVector.fromBoxedInts(Seq.fill(variant.getRowCount.toInt)(
          null.asInstanceOf[java.lang.Integer]): _*)
      }) { result =>
        if (calls == 0) {
          Some(withResource(result.copyToHost()) { host =>
            check(host)
            hostRows(host)
          })
        } else {
          None
        }
      }
    }
    GpuVariantGet.typedTarget(path, dt).foreach { target =>
      withClue(s"fused $path as $dt") {
        assert(typedOrFallback(variant, target) == raw)
      }
    }
    raw.map(_ => ())
  }

  /** The fused extraction's values, or None when it falls back. */
  private def typedOrFallback(
      variant: ColumnView,
      target: GpuVariantExtraction.TypedTarget,
      unknownTypeMask: Long = GpuVariantGet.UnrecognizedPrimitiveTypeMask): Option[Seq[Any]] = {
    GpuVariantExtraction.withTypedExtraction(variant, target, unknownTypeMask)(
      GpuVariantGet.decodeTypedField).map { result =>
      withResource(result)(r => withResource(r.copyToHost())(hostRows))
    }
  }

  private def hostRows(host: HostColumnVector): Seq[Any] = {
    (0 until host.getRowCount.toInt).map { i =>
      if (host.isNull(i)) {
        null
      } else {
        host.getType match {
          case DType.BOOL8 => host.getBoolean(i)
          case DType.INT8 => host.getByte(i)
          case DType.INT16 => host.getShort(i)
          case DType.INT32 => host.getInt(i)
          case DType.INT64 => host.getLong(i)
          case DType.FLOAT32 => host.getFloat(i)
          case DType.FLOAT64 => host.getDouble(i)
          case DType.STRING => host.getJavaString(i)
          case DType.TIMESTAMP_MICROSECONDS => host.getLong(i)
          case t if t.isDecimalType => host.getBigDecimal(i)
          case other => fail(s"unexpected type $other")
        }
      }
    }
  }

  private val emptyObject = Array[Byte](2, 0, 0)
  private val variantNull = Array[Byte](2, 1, 0, 0, 1, 0)
  private val stringId = Array[Byte](2, 1, 0, 0, 2, 5, 'x'.toByte)

  test("SQL-null parents, missing paths and decoded values stay on the GPU") {
    withVariant(Seq(encodedValue, emptyObject, encodedValue, emptyObject)) { variant =>
      withParentNulls(variant, Set(2)) { nullable =>
        Seq(IntegerType, LongType, ByteType).foreach { dt =>
          withClue(dt) {
            assert(decodeOrFallback(nullable, dt) { host =>
              assert(!host.isNull(0))
              Seq(1, 2, 3).foreach(i => assert(host.isNull(i)))
            }.isDefined)
          }
        }
      }
    }
    // A batch where every row is missing still needs no CPU work.
    withVariant(Seq(emptyObject, emptyObject)) { variant =>
      Seq(IntegerType, StringType, BooleanType, DoubleType).foreach { dt =>
        withClue(dt) {
          assert(decodeOrFallback(variant, dt)(host => assert(host.getRowCount == 2)).isDefined)
        }
      }
    }
  }

  test("malformed extraction and type mismatches invoke the CPU fallback") {
    Seq(
      "malformed" -> Seq(encodedValue, Array.emptyByteArray),
      "malformed with missing" -> Seq(encodedValue, emptyObject, Array.emptyByteArray),
      "type mismatch" -> Seq(encodedValue, stringId),
      "type mismatch with Variant null" -> Seq(variantNull, stringId)).foreach {
      case (name, rows) =>
        withClue(name) {
          withVariant(rows) { variant =>
            assert(decodeOrFallback(variant, IntegerType)(_ => ()).isEmpty)
          }
        }
    }
    // A malformed row under a SQL-null parent is hidden, so the batch stays on the GPU.
    withVariant(Seq(encodedValue, Array.emptyByteArray, emptyObject)) { variant =>
      withParentNulls(variant, Set(1)) { nullable =>
        assert(decodeOrFallback(nullable, IntegerType) { host =>
          assert(host.getInt(0) == 1)
          assert(host.isNull(1) && host.isNull(2))
        }.isDefined)
      }
    }
  }

  test("all integer widths decode independently and retain the original extraction status") {
    val numbers = Seq(7L, 300L, 40000L, 3000000000L, -9L)
    val rows = numbers.zip(Seq(1, 2, 4, 8, 1)).map { case (n, width) =>
      integerObject(n, width)
    }
    withVariant(rows) { variant =>
      GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
        assert(raw.getStatus.getValid == null)
        withResource(raw.getStatus.copyToHost()) { before =>
          withResource(VariantUtils.castVariantValueWithStatus(
              raw.getValue, DType.INT8, raw.getStatus)) { first =>
            withResource(first.getStatus.copyToHost()) { host =>
              assert(host.getByte(1) == VariantOperationStatus.TYPE_MISMATCH.getNativeId)
              assert(before.getByte(1) == VariantOperationStatus.SUCCESS.getNativeId)
            }
          }
          withResource(decode(raw, LongType)(noFallback)) { result =>
            withResource(result.copyToHost()) { host =>
              numbers.indices.foreach(i => assert(host.getLong(i) == numbers(i)))
            }
          }
          withResource(raw.getStatus.copyToHost()) { after =>
            numbers.indices.foreach(i => assert(after.getByte(i) == before.getByte(i)))
          }
          withResource(decode(raw, ByteType)(noFallback)) { result =>
            withResource(result.copyToHost()) { host =>
              assert(host.getByte(0) == 7)
              assert(host.getByte(4) == -9)
              Seq(1, 2, 3).foreach(i => assert(host.isNull(i)))
            }
          }
        }
      }
    }
  }

  private def decodeIntegers(variant: ColumnView, dt: DataType, native: Boolean)
      : Option[(DType, Seq[Option[Long]])] = {
    val previous = GpuVariantGet.integerDecodeCudfAvailableOverride
    GpuVariantGet.integerDecodeCudfAvailableOverride = Some(native)
    try {
      GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
        GpuVariantGet.decodeVariantField(raw, dt).map { result =>
          withResource(result) { _ =>
            withResource(result.copyToHost()) { host =>
              val rows = (0 until host.getRowCount.toInt).map { i =>
                if (host.isNull(i)) None else Some(host.getType match {
                  case DType.INT8 => host.getByte(i).toLong
                  case DType.INT16 => host.getShort(i).toLong
                  case DType.INT32 => host.getInt(i).toLong
                  case _ => host.getLong(i)
                })
              }
              (host.getType, rows)
            }
          }
        }
      }
    } finally {
      GpuVariantGet.integerDecodeCudfAvailableOverride = previous
    }
  }

  private def decodeIntegersTyped(variant: ColumnView, dt: DataType)
      : Option[(DType, Seq[Option[Long]])] = {
    GpuVariantExtraction.withTypedExtraction(variant, GpuVariantGet.typedTarget("$.id", dt).get,
        GpuVariantGet.UnrecognizedPrimitiveTypeMask)(GpuVariantGet.decodeTypedField).map {
      result =>
        withResource(result) { _ =>
          withResource(result.copyToHost()) { host =>
            (host.getType, hostRows(host).map(v => Option(v).map {
              case b: java.lang.Byte => b.longValue
              case s: java.lang.Short => s.longValue
              case i: java.lang.Integer => i.longValue
              case l: java.lang.Long => l.longValue
              case other => fail(s"unexpected value $other")
            }))
          }
        }
    }
  }

  test("the one-call integer decode matches the per-width decode for every target") {
    // The cuDF on the test classpath has to provide it, or this would compare the old path with
    // itself.
    assert(GpuVariantGet.isVariantIntegerDecodeCudfAvailable)
    val byWidth = Seq(
      1 -> Seq(-128L, 127L, 0L, -1L),
      2 -> Seq(-32768L, 32767L, 128L, -129L),
      4 -> Seq(Int.MinValue.toLong, Int.MaxValue.toLong, 32768L, -70000L),
      8 -> Seq(Long.MinValue, Long.MaxValue, Int.MaxValue + 1L, -(1L << 40), 5L))
    val values = byWidth.flatMap { case (width, ns) => ns.map(n => integerObject(n, width)) }
    val rows = values ++ Seq(variantNull, emptyObject) ++ values.take(3)
    val nullParents = Set(1, values.length + 2)
    withVariant(rows) { variant =>
      withParentNulls(variant, nullParents) { nullable =>
        Seq(ByteType, ShortType, IntegerType, LongType).foreach { dt =>
          withClue(dt) {
            val native = decodeIntegers(nullable, dt, native = true)
            val perWidth = decodeIntegers(nullable, dt, native = false)
            assert(native.isDefined)
            assert(native == perWidth)
            assert(decodeIntegersTyped(nullable, dt) == native)
          }
        }
      }
    }
  }

  test("the one-call integer decode falls back exactly when the per-width decode does") {
    assert(GpuVariantGet.isVariantIntegerDecodeCudfAvailable)
    Seq(
      "type mismatch" -> Seq(integerObject(1, 4), stringId),
      "malformed" -> Seq(integerObject(1, 8), Array.emptyByteArray),
      "overflow and Variant null only" -> Seq(integerObject(1L << 40, 8), variantNull),
      "missing only" -> Seq(emptyObject, integerObject(3, 2))).foreach { case (name, rows) =>
      withVariant(rows) { variant =>
        Seq(ByteType, IntegerType, LongType).foreach { dt =>
          withClue(s"$name $dt") {
            val native = decodeIntegers(variant, dt, native = true)
            assert(native == decodeIntegers(variant, dt, native = false))
            assert(decodeIntegersTyped(variant, dt) == native)
          }
        }
      }
    }
  }

  test("a SQL-null parent hides poisoned children without CPU fallback") {
    withVariant(Seq(Array[Byte](0xfc.toByte)), metadata = Array[Byte](0)) { variant =>
      withResource(ColumnVector.fromBoxedInts(null.asInstanceOf[java.lang.Integer])) { mask =>
        withResource(variant.getChildColumnView(0)) { value =>
          withResource(variant.getChildColumnView(1)) { metadata =>
            withResource(new ColumnView(DType.STRUCT, 1, Optional.of(1L), mask.getValid,
                null, Array[ColumnView](value, metadata))) { nullable =>
              GpuVariantExtraction.withRawExtraction(nullable, "$[0]") { raw =>
                withResource(raw.getStatus.copyToHost()) { host =>
                  assert(host.getByte(0) == VariantOperationStatus.ROW_NULL.getNativeId)
                }
                withResource(decode(raw, IntegerType)(noFallback)) {
                  result => assert(result.getNullCount == 1)
                }
                withResource(decode(raw, StringType)(noFallback)) {
                  result =>
                    assert(result.getType == DType.STRING)
                    assert(result.getNullCount == 1)
                }
              }
            }
          }
        }
      }
    }
  }

  test("missing paths stay on the GPU and a type mismatch invokes the whole-batch fallback once") {
    withVariant(Seq(encodedValue, encodedValue)) { variant =>
      GpuVariantExtraction.withRawExtraction(variant, "$.missing") { raw =>
        withResource(raw.getStatus.copyToHost()) { host =>
          assert(host.getByte(0) == VariantOperationStatus.MISSING_PATH.getNativeId)
          assert(host.getByte(1) == VariantOperationStatus.MISSING_PATH.getNativeId)
        }
        withResource(decode(raw, IntegerType)(noFallback)) {
          result => assert(result.getNullCount == 2)
        }
      }
    }
    withVariant(Seq(variantNull, stringId)) { variant =>
      var calls = 0
      GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
        withResource(decode(raw, IntegerType) {
          calls += 1
          ColumnVector.fromInts(71, 83)
        }) { result =>
          assert(calls == 1)
          withResource(result.copyToHost()) { host =>
            assert(host.getInt(0) == 71)
            assert(host.getInt(1) == 83)
          }
        }
      }
    }
  }

  test("Variant nulls stay on the GPU as NULL for every target type") {
    Seq(BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType,
      StringType).foreach { dt =>
      withClue(dt) {
        val cpu = VariantGet(BoundReference(0, VariantType, nullable = true), Literal("$.id"),
          dt, failOnError = false, timeZoneId = Some("UTC"))
        assert(cpu.eval(InternalRow(new VariantVal(variantNull, encodedMetadata))) == null)
        withVariant(Seq(variantNull, emptyObject, variantNull)) { variant =>
          GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
            withResource(raw.getStatus.copyToHost()) { host =>
              assert(host.getByte(0) == VariantOperationStatus.VARIANT_NULL.getNativeId)
            }
          }
          assert(decodeOrFallback(variant, dt) { host =>
            (0 until 3).foreach(i => assert(host.isNull(i)))
          }.isDefined)
        }
      }
    }
    withVariant(Seq(encodedValue, variantNull)) { variant =>
      assert(decodeOrFallback(variant, IntegerType) { host =>
        assert(host.getInt(0) == 1)
        assert(host.isNull(1))
      }.isDefined)
    }
  }

  test("metadata that Spark rejects falls back when the path starts with an array index") {
    // Spark's Variant constructor rejects bad metadata before it reads the path. cuDF reports
    // such rows as malformed on every path, and the constructor check rejects them as well.
    val values = Seq(
      "missing" -> (Array[Byte](12, 1), None),
      "decoded" -> (Array[Byte](3, 1, 0, 2, 12, 1), Some(1)),
      "Variant null" -> (Array[Byte](3, 1, 0, 1, 0), None))
    val badMetadata = Seq(Array[Byte](2, 0, 0), Array[Byte](0), Array.emptyByteArray)
    for ((name, (bytes, expected)) <- values; asString <- Seq(false, true)) {
      withClue(s"$name string=$asString") {
        for (metadata <- badMetadata; path <- Seq("$[0]", "$[0].id")) {
          withClue(s"${metadata.mkString("[", ",", "]")} $path") {
            val cpu = VariantGet(BoundReference(0, VariantType, nullable = true),
              Literal(path), IntegerType, failOnError = false, timeZoneId = Some("UTC"))
            val error = intercept[Exception] {
              cpu.eval(InternalRow(new VariantVal(bytes, metadata)))
            }
            assert(error.getMessage.contains("[MALFORMED_VARIANT]"))
            withVariant(Seq(bytes), metadata, metadataAsString = asString) { variant =>
              GpuVariantExtraction.withRawExtraction(variant, path) { raw =>
                withResource(raw.getStatus.copyToHost()) { host =>
                  assert(host.getByte(0) == VariantOperationStatus.MALFORMED_VARIANT.getNativeId)
                }
              }
              assert(decodeOrFallback(variant, IntegerType, path)(_ => ()).isEmpty)
            }
          }
        }
        withVariant(Seq(bytes), emptyMetadata, metadataAsString = asString) { variant =>
          assert(decodeOrFallback(variant, IntegerType, "$[0]") { host =>
            expected match {
              case Some(value) => assert(host.getInt(0) == value)
              case None => assert(host.isNull(0))
            }
          }.isDefined)
        }
      }
    }
    // A SQL-null parent hides its bad metadata.
    val array = Array[Byte](3, 1, 0, 2, 12, 1)
    withResource(binaryRows(Seq(array, array), asString = false)) { values =>
      withResource(binaryRows(Seq(emptyMetadata, Array[Byte](2, 0, 0)), asString = false)) {
        metadata =>
          withResource(ColumnVector.makeStruct(2, values, metadata)) { variant =>
            assert(decodeOrFallback(variant, IntegerType, "$[0]")(_ => ()).isEmpty)
            withParentNulls(variant, Set(1)) { nullable =>
              assert(decodeOrFallback(nullable, IntegerType, "$[0]") { host =>
                assert(host.getInt(0) == 1)
                assert(host.isNull(1))
              }.isDefined)
            }
          }
      }
    }
  }

  test("cuDF rejects bad metadata when the path starts with an object key") {
    // decodeVariantField skips the metadata check for these paths, whatever the root holds.
    val roots = Seq(encodedValue, Array[Byte](3, 1, 0, 2, 12, 1), Array[Byte](12, 1),
      Array[Byte](0))
    val badMetadata = Seq(Array[Byte](2, 0, 0), Array[Byte](0), Array.emptyByteArray)
    for (bytes <- roots; metadata <- badMetadata; path <- Seq("$.id", "$.id[0]")) {
      withClue(s"${bytes.mkString("[", ",", "]")} ${metadata.mkString("[", ",", "]")} $path") {
        withVariant(Seq(bytes), metadata) { variant =>
          GpuVariantExtraction.withRawExtraction(variant, path) { raw =>
            withResource(raw.getStatus.copyToHost()) { host =>
              assert(host.getByte(0) == VariantOperationStatus.MALFORMED_VARIANT.getNativeId)
            }
          }
          assert(decodeOrFallback(variant, IntegerType, path)(_ => ()).isEmpty)
        }
      }
    }
  }

  test("rows longer than the Variant size limit fail the constructor check") {
    def fails(variant: ColumnView, limit: Long = 4): Boolean =
      GpuVariantExtraction.withRawExtraction(variant, "$.id")(_.failsVariantConstructor(limit))
    val small = Array[Byte](12, 1)
    val large = Array[Byte](3, 1, 0, 2, 12, 1)
    Seq(false, true).foreach { asString =>
      withClue(s"string=$asString") {
        def variant[T](rows: Seq[Array[Byte]], metadata: Array[Byte])(f: ColumnView => T): T =
          withVariant(rows, metadata, valueAsString = asString, metadataAsString = asString)(f)
        // Each child holds more bytes than the limit in total, but no single row does.
        variant(Seq(small, small, small), emptyMetadata)(v => assert(!fails(v)))
        variant(Seq(small, large), emptyMetadata)(v => assert(fails(v)))
        variant(Seq(small), encodedMetadata)(v => assert(fails(v)))
        variant(Seq(large), encodedMetadata)(v => assert(!fails(v, limit = 6)))
      }
    }
    withVariant(Seq(large)) { variant =>
      assert(!GpuVariantExtraction.withRawExtraction(variant, "$[0]")(_.failsVariantConstructor()))
    }
  }

  test("a Variant null under metadata that Spark rejects raises Spark's constructor error") {
    // [null]: array tag, one element, offsets 0/1, then the encoded null payload.
    // A root null followed by [0] would instead report MISSING_PATH. cuDF applies Spark's
    // constructor checks to every path, so the row is malformed rather than a Variant null.
    val bytes = Array[Byte](3, 1, 0, 1, 0)
    val invalidMetadata = Array[Byte](0)
    val cpu = VariantGet(BoundReference(0, VariantType, nullable = true), Literal("$[0]"),
      IntegerType, failOnError = false, timeZoneId = Some("UTC"))
    val input = InternalRow(new VariantVal(bytes, invalidMetadata))
    val expected = intercept[Exception](cpu.eval(input))
    withVariant(Seq(bytes), metadata = invalidMetadata) { variant =>
      var calls = 0
      val actual = intercept[Exception] {
        GpuVariantExtraction.withRawExtraction(variant, "$[0]") { raw =>
          withResource(raw.getStatus.copyToHost()) { host =>
            assert(host.getByte(0) == VariantOperationStatus.MALFORMED_VARIANT.getNativeId)
          }
          decode(raw, IntegerType) {
            calls += 1
            cpu.eval(input)
            fail("Spark must reject invalid metadata even for Variant null")
          }
        }
      }
      assert(calls == 1)
      assert(actual.getClass == expected.getClass)
      assert(actual.getMessage == expected.getMessage)
    }
  }

  test("empty and truncated encoded bodies match Spark") {
    // Spark rejects an empty body but returns NULL when an array path meets a primitive root,
    // without reading its payload. Only the empty body needs the CPU fallback.
    Seq(Array.emptyByteArray, Array[Byte](12), Array[Byte](24, 1)).foreach { bytes =>
      val cpu = VariantGet(BoundReference(0, VariantType, nullable = true), Literal("$[0]"),
        IntegerType, failOnError = false, timeZoneId = Some("UTC"))
      val sparkThrows = scala.util.Try(
        cpu.eval(InternalRow(new VariantVal(bytes, emptyMetadata)))) match {
        case scala.util.Success(value) => assert(value == null); false
        case scala.util.Failure(_) => true
      }
      withVariant(Seq(bytes), metadata = emptyMetadata) { variant =>
        withClue(bytes.mkString("[", ",", "]")) {
          val gpu = decodeOrFallback(variant, IntegerType, "$[0]")(h => assert(h.isNull(0)))
          assert(sparkThrows == bytes.isEmpty)
          assert(gpu.isEmpty == sparkThrows)
        }
      }
    }
  }

  test("a path step that meets an unrecognized primitive type ID falls back as Spark rejects it") {
    // cuDF reports MISSING_PATH when an object or array step meets a primitive with a type ID
    // that Spark does not recognize, while Spark rejects the value. The GPU checks the root and
    // the value at every proper prefix of the path whenever a row is missing.
    def primitive(id: Int, payload: Int): Array[Byte] =
      Array((id << 2).toByte) ++ new Array[Byte](payload)
    def field(bytes: Array[Byte]): Array[Byte] =
      Array[Byte](2, 1, 0, 0, bytes.length.toByte) ++ bytes
    def element(bytes: Array[Byte]): Array[Byte] =
      Array[Byte](3, 1, 0, bytes.length.toByte) ++ bytes
    def placements(p: Array[Byte]): Seq[(Array[Byte], String)] = Seq(
      p -> "$[0]", p -> "$.id", field(p) -> "$.id.id", field(p) -> "$.id[0]",
      element(p) -> "$[0].id", element(p) -> "$[0][0]", field(element(p)) -> "$.id[0].id")
    def spark(bytes: Array[Byte], path: String) = scala.util.Try {
      VariantGet(BoundReference(0, VariantType, nullable = true), Literal(path), IntegerType,
        failOnError = false, timeZoneId = Some("UTC"))
        .eval(InternalRow(new VariantVal(bytes, encodedMetadata)))
    }
    // Type IDs 17 to 19 and 21 to 63 are unrecognized; 20 (UUID) and short strings are not.
    // cuDF already reports MALFORMED_VARIANT for an object field whose value has ID 21 or more,
    // so IDs 17 to 19 cover the prefix check for object fields; root and array placements cover
    // it for every ID.
    for ((id, payload) <- Seq(17 -> 8, 18 -> 8, 19 -> 8, 21 -> 0, 40 -> 4, 63 -> 0);
        (bytes, path) <- placements(primitive(id, payload))) {
      withClue(s"id=$id $path") {
        assert(spark(bytes, path).isFailure)
        withVariant(Seq(encodedValue, emptyObject, bytes)) { variant =>
          assert(decodeOrFallback(variant, IntegerType, path)(_ => ()).isEmpty)
          // The same bytes under a SQL-null parent stay hidden.
          withParentNulls(variant, Set(2)) { nullable =>
            assert(decodeOrFallback(nullable, IntegerType, path)(_ => ()).isDefined)
          }
        }
      }
    }
    for (p <- Seq(primitive(20, 16), Array[Byte](5, 'x'.toByte), primitive(16, 4));
        (bytes, path) <- placements(p)) {
      withClue(s"${p.head} $path") {
        assert(spark(bytes, path).get == null)
        withVariant(Seq(bytes)) { variant =>
          assert(decodeOrFallback(variant, IntegerType, path)(h => assert(h.isNull(0))).isDefined)
        }
      }
    }
  }

  test("the unrecognized type IDs come from Spark and drive the header check") {
    // Spark 4.0 to 4.2 recognize primitive type IDs 0 to 16 and 20. Check only what every build
    // must agree on, so a runtime that recognizes a different set of newer IDs still passes.
    val unrecognized = GpuVariantGet.UnrecognizedPrimitiveTypeIds
    assert((0 to 16).forall(id => !unrecognized.contains(id)))
    assert((21 to 63).forall(unrecognized.contains))
    assert(GpuVariantExtraction.idRanges(Seq(21, 17, 19, 18, 22, 63)) ==
      Seq((17, 19), (21, 22), (63, 63)))
    val uuid = Array[Byte](0x50) ++ new Array[Byte](16)
    withVariant(Seq(encodedValue, uuid)) { variant =>
      GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
        // A build that does not recognize UUID (20) must fall back where this Spark does not.
        assert(!raw.hasUnrecognizedPrimitiveStep)
        assert(raw.hasUnrecognizedPrimitiveStep(Seq(20)))
        assert(!raw.hasUnrecognizedPrimitiveStep(Seq(16, 21)))
        assert(!raw.hasUnrecognizedPrimitiveStep(Seq.empty))
      }
    }
  }

  test("the fused extraction reports UNKNOWN_TYPE where the raw one reports a missing path") {
    def primitive(id: Int, payload: Int): Array[Byte] =
      Array((id << 2).toByte) ++ new Array[Byte](payload)
    def field(bytes: Array[Byte]): Array[Byte] =
      Array[Byte](2, 1, 0, 0, bytes.length.toByte) ++ bytes
    def element(bytes: Array[Byte]): Array[Byte] =
      Array[Byte](3, 1, 0, bytes.length.toByte) ++ bytes
    def statuses(variant: ColumnView, path: String, mask: Long): Seq[Long] = {
      GpuVariantExtraction.withTypedExtraction(variant,
          GpuVariantExtraction.TypedTarget(path, DType.INT32, anyWidthInteger = true), mask) {
        typed => typed.statusCounts.toSeq
      }
    }
    def rawStatus(variant: ColumnView, path: String): Int = {
      GpuVariantExtraction.withRawExtraction(variant, path) { raw =>
        withResource(raw.getStatus.copyToHost())(_.getByte(0).toInt)
      }
    }
    val unknown = VariantOperationStatus.UNKNOWN_TYPE.getNativeId
    val missing = VariantOperationStatus.MISSING_PATH.getNativeId
    val mask17 = GpuVariantGet.typeIdMask(Seq(17))
    // The root and each value a step is taken from are checked, but not the leaf.
    Seq(primitive(17, 8) -> "$.id", primitive(17, 8) -> "$[0]",
        field(primitive(17, 8)) -> "$.id.x", field(primitive(17, 8)) -> "$.id[0]",
        element(primitive(17, 8)) -> "$[0][0]",
        field(element(primitive(17, 8))) -> "$.id[0].id").foreach { case (bytes, path) =>
      withClue(path) {
        withVariant(Seq(bytes)) { variant =>
          assert(rawStatus(variant, path) == missing)
          val counts = statuses(variant, path, mask17)
          assert(counts.length == VariantOperationStatus.values().length)
          assert(counts(unknown) == 1 && counts(missing) == 0)
          // Without the mask the step reads as missing, as in the raw extraction.
          val unmasked = statuses(variant, path, 0L)
          assert(unmasked(unknown) == 0 && unmasked(missing) == 1)
          // Another ID in the mask leaves it missing.
          assert(statuses(variant, path, GpuVariantGet.typeIdMask(Seq(18)))(missing) == 1)
        }
      }
    }
    // A leaf with a masked ID is decoded as usual: a type mismatch, not UNKNOWN_TYPE.
    withVariant(Seq(field(primitive(17, 8)))) { variant =>
      assert(statuses(variant, "$.id", mask17)(unknown) == 0)
    }
    // A build that rejects UUID (20) must fall back where this Spark does not, as the probe does.
    val uuid = Array[Byte](0x50) ++ new Array[Byte](16)
    withVariant(Seq(encodedValue, uuid, field(uuid))) { variant =>
      val target = GpuVariantExtraction.TypedTarget("$.id.x", DType.INT32, true)
      assert(typedOrFallback(variant, target).isDefined)
      assert(typedOrFallback(variant, target, GpuVariantGet.typeIdMask(Seq(20))).isEmpty)
      GpuVariantExtraction.withRawExtraction(variant, "$.id.x") { raw =>
        assert(!raw.hasUnrecognizedPrimitiveStep)
        assert(raw.hasUnrecognizedPrimitiveStep(Seq(20)))
      }
    }
    // The mask is Spark's unrecognized IDs.
    val mask = GpuVariantGet.UnrecognizedPrimitiveTypeMask
    (0 until 64).foreach { id =>
      assert(((mask >>> id) & 1) == 1 == GpuVariantGet.UnrecognizedPrimitiveTypeIds.contains(id))
    }
    assert(GpuVariantGet.typeIdMask(Seq(0, 63)) == (1L | Long.MinValue))
    intercept[IllegalArgumentException](GpuVariantGet.typeIdMask(Seq(64)))
  }

  test("doColumnar gives the same results with and without the fused extraction") {
    // Without the fused API, the expression takes the raw extraction.
    val rows = Seq(encodedValue, emptyObject, variantNull, integerObject(300, 2),
      integerObject(3000000000L, 8))
    withVariant(rows) { variant =>
      withParentNulls(variant, Set(1)) { nullable =>
        withResource(nullable.copyToColumnVector()) { owned =>
          withResource(new GpuColumnVector(VariantType, owned.incRefCount())) { input =>
            Seq(ByteType, ShortType, IntegerType, LongType).foreach { dt =>
              withClue(dt) {
                val results = Seq(true, false).map { typed =>
                  val previous = GpuVariantGet.typedExtractionCudfAvailableOverride
                  GpuVariantGet.typedExtractionCudfAvailableOverride = Some(typed)
                  try {
                    withResource(GpuVariantGet(Literal(0), "$.id", dt, null).doColumnar(input)) {
                      result => withResource(result.copyToHost())(hostRows)
                    }
                  } finally {
                    GpuVariantGet.typedExtractionCudfAvailableOverride = previous
                  }
                }
                assert(results.head == results(1))
                // 1, 300 and 3000000000 where they fit; the rest overflow, are a Variant null
                // or have a SQL-null parent.
                val expected = Map(ByteType -> 1, ShortType -> 2, IntegerType -> 2, LongType -> 3)
                assert(results.head.count(_ != null) == expected(dt))
              }
            }
          }
        }
      }
    }
  }

  test("only Spark's unknown-primitive error marks a type ID as unrecognized") {
    // Spark's own exception class is private[spark], so stand in for it. Apache Spark leaves only
    // getCondition abstract, but Databricks 17.3 also leaves getErrorClass abstract.
    class ConditionError(condition: String) extends RuntimeException(condition)
        with SparkThrowable {
      override def getCondition: String = condition
      override def getErrorClass: String = condition
    }
    // Unrelated failures are logged and treated as unrecognized, the conservative choice.
    val ids = GpuVariantGet.probeUnrecognizedIds { id =>
      if (id == 30) {
        throw new IllegalStateException("unrelated")
      } else if (id == 31) {
        throw new NoClassDefFoundError("unrelated")
      } else if (id == 32) {
        throw new ConditionError("MALFORMED_VARIANT")
      } else if (id > 40) {
        throw new ConditionError("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT")
      }
    }
    assert(ids == Seq(30, 31, 32) ++ (41 to 63))
  }

  test("path prefixes come from the parser that accepts the path") {
    Seq(
      "$.a" -> Seq(),
      "$[0]" -> Seq(),
      "$.a.b" -> Seq("$.a"),
      "$.a[0].b_1" -> Seq("$.a", "$.a[0]"),
      "$[1][2].c[3]" -> Seq("$[1]", "$[1][2]", "$[1][2].c")).foreach { case (path, prefixes) =>
      withClue(path) {
        assert(GpuVariantExtraction.pathPrefixes(path).contains(prefixes))
        assert(GpuVariantGet.supportedPathSteps(path).map(_.mkString("$", "", "")).contains(path))
      }
    }
    Seq("$", "$.", "$['a']", "$.a.*", "$[99999999999]", "a").foreach { path =>
      withClue(path)(assert(GpuVariantExtraction.pathPrefixes(path).isEmpty))
    }
  }

  test("ASCII keys are found among non-ASCII keys sorted in Spark's UTF-16 order") {
    // Spark sorts object keys by UTF-16 code units, so it writes "id" < U+1F600 < U+FF21, while
    // UTF-8 byte order puts U+FF21 before U+1F600. Objects below 32 fields are scanned in slot
    // order, by Spark and by cuDF, so the key order does not matter here.
    val keys = Seq("\uFF21", "\uD83D\uDE00", "id").map(_.getBytes("UTF-8"))
    val offsets = keys.scanLeft(0)(_ + _.length).map(_.toByte)
    val metadata = Array[Byte](1, 3) ++ offsets ++ keys.flatten
    val bytes = Array[Byte](2, 3, 2, 1, 0, 0, 2, 4, 6, 12, 3, 12, 1, 12, 2)
    val cpu = VariantGet(BoundReference(0, VariantType, nullable = true), Literal("$.id"),
      IntegerType, failOnError = false, timeZoneId = Some("UTC"))
    assert(cpu.eval(InternalRow(new VariantVal(bytes, metadata))) == 3)
    withVariant(Seq(bytes, emptyObject), metadata) { variant =>
      assert(decodeOrFallback(variant, IntegerType, "$.id") { host =>
        assert(host.getInt(0) == 3)
        assert(host.isNull(1))
      }.isDefined)
    }
  }

  // The customer probe layouts of NVIDIA/cudf-spark#25454: an object with two INT8 fields, 7 and
  // 8, with the given field ids, over the dictionary "id" (encodedMetadata) or "aa", "id".
  private val aaIdMetadata =
    Array[Byte](1, 2, 0, 2, 4, 'a'.toByte, 'a'.toByte, 'i'.toByte, 'd'.toByte)

  private def twoFieldObject(firstId: Int, secondId: Int): Array[Byte] =
    Array[Byte](2, 2, firstId.toByte, secondId.toByte, 0, 2, 4, 12, 7, 12, 8)

  // 40 keys k00..k39, and an object of 40 fields with the given ids whose slot i holds INT8 i.
  private val k40Metadata = {
    val keys = (0 until 40).map(i => f"k$i%02d".getBytes("UTF-8"))
    Array[Byte](1, 40) ++ (0 to 40).map(i => (3 * i).toByte) ++ keys.flatten
  }

  private def k40Object(ids: Seq[Int]): Array[Byte] =
    Array[Byte](2, 40) ++ ids.map(_.toByte) ++ (0 to 40).map(i => (2 * i).toByte) ++
      (0 until 40).flatMap(i => Seq[Byte](12, i.toByte))

  /** Spark's result for one row, or the condition of the error it raises. */
  private def sparkResult(
      bytes: Array[Byte],
      metadata: Array[Byte],
      path: String,
      dt: DataType): Either[String, Any] = {
    val cpu = VariantGet(BoundReference(0, VariantType, nullable = true), Literal(path), dt,
      failOnError = false, timeZoneId = Some("UTC"))
    try {
      Right(cpu.eval(InternalRow(new VariantVal(bytes, metadata))))
    } catch {
      case e: SparkThrowable => Left(e.getCondition)
    }
  }

  /**
   * Checks the extraction status and the GPU decision for rows of one object: `expected` is the
   * value every row decodes to on the GPU (null for a missing path), or None when the object is
   * malformed for this path, so that both extractions fall back and the CPU raises Spark's
   * error. Off Databricks, also checks that this is Spark's result.
   */
  private def assertObjectLookup(
      metadata: Array[Byte],
      bytes: Array[Byte],
      path: String,
      dt: DataType,
      expected: Option[Any]): Unit = {
    if (!ShimLoader.getShimVersion.isInstanceOf[DatabricksShimVersion]) {
      // A vendor runtime may look fields up in another order.
      assert(sparkResult(bytes, metadata, path, dt) ==
        expected.map(Right(_)).getOrElse(Left("MALFORMED_VARIANT")))
    }
    val status = expected match {
      case None => VariantOperationStatus.MALFORMED_VARIANT
      case Some(null) => VariantOperationStatus.MISSING_PATH
      case Some(_) => VariantOperationStatus.SUCCESS
    }
    withVariant(Seq(bytes, bytes), metadata) { variant =>
      GpuVariantExtraction.withRawExtraction(variant, path) { raw =>
        withResource(raw.getStatus.copyToHost()) { host =>
          (0 until 2).foreach(i => assert(host.getByte(i) == status.getNativeId))
        }
      }
      GpuVariantGet.typedTarget(path, dt).foreach { target =>
        GpuVariantExtraction.withTypedExtraction(variant, target,
            GpuVariantGet.UnrecognizedPrimitiveTypeMask) { typed =>
          assert(typed.statusCounts(status.getNativeId) == 2)
        }
      }
      // Runs the raw and the fused extraction and checks that they agree.
      val gpu = decodeOrFallback(variant, dt, path) { host =>
        assert(hostRows(host) == Seq.fill(2)(expected.get))
      }
      assert(gpu.isDefined == expected.isDefined)
    }
  }

  test("objects below 32 fields are scanned as Spark scans them") {
    // Spark reads each slot's key from the dictionary in slot order, failing on an id outside
    // it, and takes the first match. So an invalid id read before the match, or anywhere when
    // the key is absent, is malformed, an id after the match is not read, and unsorted ids find
    // their key. cuDF does the same; a malformed row goes to the CPU, which raises the error.
    Seq(
      ("original_invalid_id_missing", encodedMetadata, twoFieldObject(127, 0), "$.z",
        LongType, None),
      ("invalid_id_missing", aaIdMetadata, twoFieldObject(127, 1), "$.z", LongType, None),
      ("unsorted_present", aaIdMetadata, twoFieldObject(1, 0), "$.id", LongType, Some(7L)),
      ("all_native_success_invalid_id", aaIdMetadata, twoFieldObject(127, 1), "$.id",
        IntegerType, None),
      ("invalid id after the match", aaIdMetadata, twoFieldObject(0, 127), "$.aa", LongType,
        Some(7L)),
      ("unsorted missing", aaIdMetadata, twoFieldObject(1, 0), "$.z", LongType, Some(null)),
      ("wellformed_missing", aaIdMetadata, twoFieldObject(0, 1), "$.z", LongType, Some(null)),
      ("wellformed_present", aaIdMetadata, twoFieldObject(0, 1), "$.id", LongType, Some(8L)),
      ("unsorted ids, second key", aaIdMetadata, twoFieldObject(1, 0), "$.aa", IntegerType,
        Some(8)),
      ("id outside the dictionary, key absent", encodedMetadata, twoFieldObject(5, 0), "$.c",
        IntegerType, None)
    ).foreach { case (name, metadata, bytes, path, dt, expected) =>
      withClue(name)(assertObjectLookup(metadata, bytes, path, dt, expected))
    }
  }

  test("objects from 32 fields are binary-searched as Spark searches them") {
    // Spark probes slot (low + high) >>> 1 and reads only the probed slots' ids. Among sorted
    // ids k20 is found through slots 19, 29, 24, 21 and 20; among reversed ids k20 is in slot 19,
    // the first probe, and k05 is in slot 34, which the search never probes.
    val sorted = 0 until 40
    Seq(
      ("sorted", sorted, "$.k20", Some(20L)),
      ("reversed", sorted.reverse, "$.k20", Some(19L)),
      ("reversed, key not probed", sorted.reverse, "$.k05", Some(null)),
      ("invalid id in a slot not probed", 99 +: sorted.tail, "$.k20", Some(20L)),
      ("invalid id in a probed slot", sorted.updated(29, 99), "$.k20", None)
    ).foreach { case (name, ids, path, expected) =>
      withClue(name)(assertObjectLookup(k40Metadata, k40Object(ids), path, LongType, expected))
    }
  }

  test("decoded output outlives extraction and input remains reusable after callback failures") {
    withVariant(Seq(encodedValue)) { variant =>
      withResource(GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
        decode(raw, IntegerType)(noFallback)
      }) { result =>
        withResource(result.copyToHost())(host => assert(host.getInt(0) == 1))
      }
      Seq[Throwable](new IllegalStateException("callback failure"),
        new OutOfMemoryError("injected callback OOM"),
        new NoClassDefFoundError("injected callback linkage error")).foreach { failure =>
        var rawValue: ColumnVector = null
        var rawStatus: ColumnVector = null
        val actual = intercept[Throwable] {
          GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
            rawValue = raw.getValue
            rawStatus = raw.getStatus
            throw failure
          }
        }
        assert(actual eq failure)
        assert(rawValue.getRefCount == 0)
        assert(rawStatus.getRefCount == 0)
        // This checks sequential reuse, not allocation OOM or the task retry machinery.
        GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
          withResource(decode(raw, IntegerType)(noFallback)) { result =>
            withResource(result.copyToHost())(host => assert(host.getInt(0) == 1))
          }
        }
      }
    }
  }

  test("a single extraction has its own checks, and each runs once per size limit") {
    withVariant(Seq(encodedValue, emptyObject)) { variant =>
      val first = GpuVariantExtraction.withRawExtraction(variant, "$[0]") { raw =>
        assert(!raw.failsVariantConstructor())
        assert(!raw.failsVariantConstructor())
        assert(raw.failsVariantConstructor(sizeLimit = 4))
        assert(raw.checks.sizeCheckRuns == 2)
        assert(raw.checks.headerCheckRuns == 1)
        raw.checks
      }
      GpuVariantExtraction.withRawExtraction(variant, "$[0]") { raw =>
        assert(!(raw.checks eq first))
        assert(raw.checks.sizeCheckRuns == 0)
      }
    }
  }

  test("batched extractions release each result after its callback, even on failure") {
    val paths = Seq("$.id", "$[0]", "$.missing")
    withVariant(Seq(encodedValue)) { variant =>
      Seq(1, 2, 3).foreach { pathsPerCall =>
        withClue(s"pathsPerCall=$pathsPerCall") {
          val held = mutable.ArrayBuffer[ColumnVector]()
          GpuVariantExtraction.withRawExtractions(variant, paths, pathsPerCall) { raw =>
            // The previous result is closed before the next callback starts.
            held.foreach(column => assert(column.getRefCount == 0))
            assert(raw.getValue.getRefCount > 0)
            held += raw.getValue
          }
          assert(held.length == paths.length && held.forall(_.getRefCount == 0))
          val failure = new IllegalStateException("callback failure")
          held.clear()
          val actual = intercept[IllegalStateException] {
            GpuVariantExtraction.withRawExtractions(variant, paths, pathsPerCall) { raw =>
              held += raw.getValue
              throw failure
            }
          }
          assert(actual eq failure)
          assert(held.length == 1 && held.head.getRefCount == 0)
        }
      }
      // The input stays usable.
      GpuVariantExtraction.withRawExtractions(variant, Seq("$.id"), 1) { raw =>
        withResource(decode(raw, IntegerType)(noFallback)) { result =>
          withResource(result.copyToHost())(host => assert(host.getInt(0) == 1))
        }
      }
    }
  }

  test("empty batches and nonzero-offset real views preserve mixed binary rows") {
    Seq((false, true), (true, false)).foreach { case (valueString, metadataString) =>
      withVariant(Seq.empty, valueAsString = valueString,
          metadataAsString = metadataString) { variant =>
        GpuVariantExtraction.withRawExtraction(variant, "$.id") { raw =>
          withResource(decode(raw, IntegerType)(noFallback)) { result =>
            assert(result.getRowCount == 0)
          }
        }
      }
      val rows = (0 until 100).map(i => integerObject(i, 1))
      withVariant(rows, valueAsString = valueString,
          metadataAsString = metadataString) { variant =>
        val validity = (0 until 100).map { i =>
          if (i % 7 == 0) null else java.lang.Integer.valueOf(i)
        }
        withResource(ColumnVector.fromBoxedInts(validity: _*)) { mask =>
          withResource(variant.getChildColumnView(0)) { value =>
            withResource(variant.getChildColumnView(1)) { metadata =>
              withResource(new ColumnView(DType.STRUCT, 100,
                  Optional.of[java.lang.Long](mask.getNullCount), mask.getValid,
                  null, Array[ColumnView](value, metadata))) { nullable =>
                // Real offsets cross packed validity words and end with a partial word.
                withResource(nullable.splitAsViews(31, 96)) { views =>
                  GpuVariantExtraction.withRawExtraction(views(1), "$.id") { raw =>
                    assert(raw.getStatus.getValid == null)
                    withResource(decode(raw, IntegerType)(noFallback)) {
                      result =>
                        withResource(result.copyToHost()) { host =>
                          assert(host.getRowCount == 65)
                          (0 until 65).foreach { i =>
                            if ((i + 31) % 7 == 0) assert(host.isNull(i))
                            else assert(host.getInt(i) == i + 31)
                          }
                        }
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
  }

  test("extracts Variant with mixed binary child representations") {
    assertMixedVariantExtraction(valueAsString = true, metadataAsString = false)
    assertMixedVariantExtraction(valueAsString = false, metadataAsString = true)
  }

  test("directly decodes exact Boolean, Float, and Double Variant values") {
    withResource(makeBinaryColumn(exactScalarArrayValue, asString = false)) { value =>
      withResource(makeBinaryColumn(emptyMetadata, asString = false)) { metadata =>
        withResource(ColumnVector.makeStruct(1, value, metadata)) { variant =>
          withResource(new GpuColumnVector(VariantType, variant.incRefCount())) { input =>
            def assertDecoded(path: String, dataType: DataType)(check: HostColumnVector => Unit)
                : Unit = {
              // A null fallback makes any unexpected CPU bridge use fail this test.
              val expression = GpuVariantGet(Literal(0), path, dataType, null)
              withResource(expression.doColumnar(input)) { result =>
                withResource(result.copyToHost()) { host =>
                  assert(host.getRowCount == 1)
                  assert(!host.isNull(0))
                  check(host)
                }
              }
            }

            assertDecoded("$[0]", BooleanType)(host => assert(host.getBoolean(0)))
            assertDecoded("$[1]", FloatType)(host => assert(host.getFloat(0) == 1.25f))
            assertDecoded("$[2]", DoubleType)(host => assert(host.getDouble(0) == -2.5))
          }
        }
      }
    }
  }

  test("doColumnar directly decodes exact String Variant values without CPU fallback") {
    val expected = "hi\u0000\u00e9"
    val utf8 = expected.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    // Object field id contains a short string: low bits 01, upper bits UTF-8 byte length.
    val payload = Array(((utf8.length << 2) | 1).toByte) ++ utf8
    val bytes = Array[Byte](2, 1, 0, 0, payload.length.toByte) ++ payload
    Seq((false, true), (true, false)).foreach { case (valueString, metadataString) =>
      withResource(makeBinaryColumn(bytes, valueString)) { value =>
        withResource(makeBinaryColumn(encodedMetadata, metadataString)) { metadata =>
          withResource(ColumnVector.makeStruct(1, value, metadata)) { variant =>
            withResource(new GpuColumnVector(VariantType, variant.incRefCount())) { input =>
              // A null CPU fallback fails if doColumnar accidentally enters the bridge.
              val expression = GpuVariantGet(Literal(0), "$.id", StringType, null)
              withResource(expression.doColumnar(input)) { result =>
                assert(result.getType == DType.STRING)
                withResource(result.copyToHost()) { host =>
                  assert(host.getRowCount == 1)
                  assert(!host.isNull(0))
                  assert(host.getJavaString(0) == expected)
                }
              }
            }
          }
        }
      }
    }
  }

  test("supported Variant target types") {
    Seq(BooleanType, ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType,
      StringType, TimestampType, DecimalType(1, 0), DecimalType(9, 2),
      DecimalType(38, 38)).foreach { dataType =>
      assert(GpuVariantGet.isSupportedTargetType(dataType))
    }
    Seq(BinaryType, DateType, TimestampNTZType).foreach { dataType =>
      assert(!GpuVariantGet.isSupportedTargetType(dataType))
    }
    // OSS's low-level constructor permits precision zero; a vendor may reject it earlier.
    scala.util.Try(DecimalType(0, 0)).foreach { target =>
      assert(!GpuVariantGet.isSupportedTargetType(target))
    }
    val sqlConf = new SQLConf
    sqlConf.setConfString("spark.sql.legacy.allowNegativeScaleOfDecimal", "true")
    SQLConf.withExistingConf(sqlConf) {
      assert(!GpuVariantGet.isSupportedTargetType(DecimalType(10, -2)))
    }
  }

  test("supported Variant paths") {
    Seq("$.field", "$._field", "$.a1.b_2", "$.items[0].name", "$[0]", "$[0][01]",
      "$[2147483647]").foreach { path =>
      assert(GpuVariantGet.parseSupportedPath(path).contains(path))
    }
  }

  test("unsupported Variant paths") {
    Seq("$", "$['field']", "$[\"field\"]", "$.bad-field", "field", "$.a.", "$.1a",
      "$[-1]", "$[+1]", "$[*]", "$[]", "$[2147483648]")
        .foreach { path =>
          assert(GpuVariantGet.parseSupportedPath(path).isEmpty)
        }
  }

  test("Variant path expression must be a string literal") {
    val utf8Path = UTF8String.fromString("$.field")
    assert(GpuVariantGet.parseSupportedPath(Literal(utf8Path, StringType)).contains("$.field"))
    assert(GpuVariantGet.parseSupportedPath(Literal("$.field")).contains("$.field"))
    val nonLiteralPath = BoundReference(0, StringType, nullable = false)
    assert(GpuVariantGet.parseSupportedPath(nonLiteralPath).isEmpty)
  }

  // Spark's TRY cast of values stored as another type, on the GPU.

  private val coerceAll = VariantCoercion.On
  // spark.rapids.sql.castFloatToString.enabled=false when the plan was made.
  private val noFloatToString = VariantCoercion.On.copy(castFloatToString = false)

  private def littleEndian(n: Long, width: Int): Array[Byte] =
    Array.tabulate(width)(i => (n >> (8 * i)).toByte)
  private def idField(bytes: Array[Byte]): Array[Byte] =
    Array[Byte](2, 1, 0, 0, bytes.length.toByte) ++ bytes
  private def leafDouble(d: Double): Array[Byte] =
    Array[Byte](28) ++ littleEndian(java.lang.Double.doubleToRawLongBits(d), 8)
  private def leafFloat(f: Float): Array[Byte] =
    Array[Byte](56) ++ littleEndian(java.lang.Float.floatToRawIntBits(f).toLong, 4)
  private def leafString(s: String): Array[Byte] = {
    val utf8 = s.getBytes("UTF-8")
    require(utf8.length < 64)
    Array(((utf8.length << 2) | 1).toByte) ++ utf8
  }
  private def leafInt(n: Long, width: Int): Array[Byte] =
    Array(Map(1 -> 12, 2 -> 16, 4 -> 20, 8 -> 24)(width).toByte) ++ littleEndian(n, width)
  private def leafDecimal4(unscaled: Int, scale: Int): Array[Byte] =
    Array[Byte](32, scale.toByte) ++ littleEndian(unscaled.toLong, 4)
  private val leafUuid = Array[Byte](0x50) ++ (0 until 16).map(_.toByte)

  // Every stored type cuDF or the GPU cast converts, or that always gives null, for a target
  // other than STRING: integers of each width, booleans, doubles and floats with their edges,
  // decimals, strings Spark parses or rejects for each target, UUIDs, objects and arrays, plus a
  // Variant null. A missing path is added by the tests.
  private val coercedLeaves: Seq[Array[Byte]] = Seq(
    leafInt(42, 1), leafInt(-300, 2), leafInt(40000, 4), leafInt(3000000000L, 8),
    leafInt(Long.MinValue, 8), Array[Byte](4), Array[Byte](8),
    leafDouble(1.5), leafDouble(-2.5), leafDouble(1e10), leafDouble(-0.0), leafDouble(1e-5),
    leafDouble(3e9), leafDouble(0.1), leafDouble(1.2345678901234567e17), leafDouble(Double.NaN),
    leafDouble(Double.PositiveInfinity), leafDouble(Double.MinPositiveValue),
    leafFloat(0.1f), leafFloat(1e10f), leafFloat(-0.0f), leafFloat(1.0e-5f), leafFloat(Float.NaN),
    leafFloat(Float.NegativeInfinity), leafFloat(123456789f), leafFloat(1.0e7f),
    leafDecimal4(150, 2), leafDecimal4(-5, 1), leafDecimal4(1234567, 3),
    leafString("42"), leafString(" 42 "), leafString("\t7\n"), leafString("4.2"),
    leafString("1."), leafString("1e3"), leafString("+5"), leafString("-0"),
    leafString("127"), leafString("128"), leafString("32768"), leafString("2147483648"),
    leafString("9223372036854775807"), leafString("9223372036854775808"), leafString(""),
    leafString("abc"), leafString("true"), leafString(" yes "),
    leafString("T"), leafString("n"), leafString("0"), leafString("1"), leafString("2"),
    leafString("NaN"), leafString("Infinity"), leafString("-inf"), leafString("INF"),
    leafString("1.5f"), leafString("1.5D"), leafString(".5"),
    leafString("1e-400"), leafString("3.4028236e38"), leafString("hié"),
    // Digits that need correct rounding.
    leafString("0.1"), leafString("3.141592653589793238462643383279"),
    leafString("9007199254740993"), leafString("123456789012345678901234567890"),
    leafString("-1.5e-7"), leafString("1.0000001788139343"),
    leafUuid, Array[Byte](2, 0, 0), Array[Byte](3, 0, 0), Array[Byte](0))

  private val coercionTargets = Seq(BooleanType, ByteType, ShortType, IntegerType, LongType,
    FloatType, DoubleType, StringType)

  private def isFloatLeaf(row: Array[Byte]): Boolean = isLeaf(row, 28, 56)

  /**
   * Whether two texts of a double, or of a float when `float`, read back as the same value: the
   * GPU prints the shortest digits that do, where Java 17 sometimes prints more.
   */
  private def sameFloatValue(gpu: Any, spark: Any, float: Boolean): Boolean = (gpu, spark) match {
    case (g: String, s: String) if float =>
      java.lang.Float.floatToIntBits(g.toFloat) == java.lang.Float.floatToIntBits(s.toFloat)
    case (g: String, s: String) =>
      java.lang.Double.doubleToLongBits(g.toDouble) == java.lang.Double.doubleToLongBits(s.toDouble)
    case _ => false
  }

  /** A value of Spark or of the GPU in one comparable form: floats by their bits. */
  private def comparable(value: Any): Any = value match {
    case null => null
    case s: UTF8String => s.toString
    case f: java.lang.Float => s"float ${java.lang.Float.floatToIntBits(f)}"
    case d: java.lang.Double => s"double ${java.lang.Double.doubleToLongBits(d)}"
    case b: java.lang.Byte => b.longValue
    case s: java.lang.Short => s.longValue
    case i: java.lang.Integer => i.longValue
    case d: Decimal => d.toJavaBigDecimal
    case other => other
  }

  private def sparkRows(rows: Seq[Array[Byte]], dt: DataType): Seq[Any] =
    rows.map { bytes =>
      sparkResult(bytes, encodedMetadata, "$.id", dt) match {
        case Right(v) => comparable(v)
        case Left(condition) => fail(s"Spark raised $condition")
      }
    }

  private def coercionTarget(
      dt: DataType,
      coercion: VariantCoercion = coerceAll): GpuVariantExtraction.TypedTarget =
    GpuVariantGet.typedTarget("$.id", dt, coercion).get

  private def withTryCastProbe[T](available: Option[Boolean])(f: => T): T = {
    val previous = GpuVariantGet.tryCastCudfAvailableOverride
    GpuVariantGet.tryCastCudfAvailableOverride = available
    try f finally GpuVariantGet.tryCastCudfAvailableOverride = previous
  }

  test("the cuDF on the test classpath has the TRY cast, with the stored type IDs used here") {
    // Otherwise the coercion tests below would only exercise the CPU fallback.
    assert(GpuVariantExtraction.hasTypedTryCastApis(
      name => Class.forName(name, false, getClass.getClassLoader)))
    assert(GpuVariantGet.isVariantTryCastCudfAvailable)
    assert(Seq(GpuVariantCoercion.ObjectType, GpuVariantCoercion.ArrayType,
      GpuVariantCoercion.StringSource, GpuVariantCoercion.DoubleSource,
      GpuVariantCoercion.FloatSource, GpuVariantCoercion.UuidSource) == Seq(0, 1, 5, 6, 11, 13))
  }

  test("targets ask for the TRY cast and the GPU cast of strings where it is Spark's") {
    val off = VariantCoercion.Off
    coercionTargets.foreach { dt =>
      withClue(dt) {
        assert(!GpuVariantGet.typedTarget("$.id", dt).get.sparkTryCast)
        assert(!GpuVariantGet.typedTarget("$.id", dt, off).get.sparkTryCast)
        assert(coercionTarget(dt).sparkTryCast)
        // A cuDF without the TRY cast keeps the plain fused extraction.
        withTryCastProbe(Some(false)) {
          val target = coercionTarget(dt)
          assert(!target.sparkTryCast && target.gpuCastSources.isEmpty)
        }
      }
    }
    import GpuVariantCoercion.StringSource
    Seq(BooleanType, ByteType, ShortType, IntegerType, LongType).foreach { dt =>
      assert(coercionTarget(dt).gpuCastSources == Set(StringSource))
    }
    // Strings to DOUBLE and FLOAT are not Spark's on the GPU.
    Seq(FloatType, DoubleType).foreach { dt =>
      assert(coercionTarget(dt).gpuCastSources.isEmpty)
    }
    // DOUBLE and FLOAT to STRING use the GPU cast of a floating-point value to a string, unless
    // spark.rapids.sql.castFloatToString.enabled was false when the plan was made.
    import GpuVariantCoercion.{DoubleSource, FloatSource}
    assert(coercionTarget(StringType).gpuCastSources == Set(DoubleSource, FloatSource))
    assert(coercionTarget(StringType, noFloatToString).gpuCastSources.isEmpty)
    Seq(BooleanType, LongType, DoubleType).foreach { dt =>
      assert(coercionTarget(dt, noFloatToString).gpuCastSources ==
        coercionTarget(dt).gpuCastSources)
    }
    intercept[IllegalArgumentException] {
      GpuVariantExtraction.TypedTarget("$.id", DType.INT32, false, false, Set(StringSource))
    }
  }

  private def isLeaf(row: Array[Byte], headers: Int*): Boolean =
    row.length > 5 && headers.contains(row(5) & 0xff)
  private def isShortString(row: Array[Byte]): Boolean = row.length > 5 && (row(5) & 3) == 1

  test("values of every other stored type match Spark's try_variant_get on the GPU") {
    val rows = (coercedLeaves.map(idField) :+ emptyObject).toIndexedSeq
    withVariant(rows) { variant =>
      coercionTargets.foreach { dt =>
        withClue(dt) {
          // Objects and arrays read as STRING are JSON, which only the CPU writes, and strings
          // read as DOUBLE or FLOAT need Java's parse. Doubles and floats read as STRING use the
          // GPU cast, whose digits read back as Spark's (see below).
          val (gpuRows, cpuRows) = dt match {
            case StringType => rows.partition(r => !isLeaf(r, 2, 3))
            case FloatType | DoubleType => rows.partition(r => !isShortString(r))
            case _ => (rows, Seq.empty)
          }
          withVariant(gpuRows) { gpuVariant =>
            val gpu = typedOrFallback(gpuVariant, coercionTarget(dt))
            assert(gpu.isDefined, "fell back to the CPU")
            val spark = sparkRows(gpuRows, dt)
            gpuRows.indices.foreach { i =>
              val g = comparable(gpu.get(i))
              withClue(s"row $i: GPU $g, Spark ${spark(i)}") {
                if (dt == StringType && isFloatLeaf(gpuRows(i))) {
                  assert(g == spark(i) || sameFloatValue(g, spark(i), isLeaf(gpuRows(i), 56)))
                } else {
                  assert(g == spark(i))
                }
              }
            }
          }
          cpuRows.foreach { row =>
            withVariant(gpuRows :+ row) { mixed =>
              assert(typedOrFallback(mixed, coercionTarget(dt)).isEmpty)
            }
          }
          // With spark.rapids.sql.castFloatToString.enabled=false, a double or float read as
          // STRING needs the CPU.
          if (dt == StringType) {
            gpuRows.filter(isFloatLeaf).foreach { row =>
              withVariant(gpuRows.filterNot(isFloatLeaf) :+ row) { mixed =>
                assert(typedOrFallback(mixed, coercionTarget(dt, noFloatToString)).isEmpty)
              }
            }
            withVariant(gpuRows.filterNot(isFloatLeaf)) { others =>
              assert(typedOrFallback(others, coercionTarget(dt, noFloatToString)).isDefined)
            }
          }
          // Without coercion, the same batch falls back as before.
          assert(typedOrFallback(variant, coercionTarget(dt, VariantCoercion.Off)).isEmpty)
        }
      }
    }
  }

  test("the second GPU step runs only for the stored types that need it") {
    import GpuVariantCoercion.StringSource
    def coverage(rows: Seq[Array[Byte]], dt: DataType): Option[Seq[Int]] =
      withVariant(rows) { variant =>
        GpuVariantExtraction.withTypedExtraction(variant, coercionTarget(dt),
          GpuVariantGet.UnrecognizedPrimitiveTypeMask)(GpuVariantGet.typedCoverage)
      }
    val ints = (0 until 90).map(i => idField(leafInt(i, 1)))
    val drifted = ints ++ Seq("10", "11", " 12 ", "x", "1.5").map(s => idField(leafString(s)))
    // Values of the target's own type, overflow, a missing path and a Variant null need nothing.
    assert(coverage(ints :+ idField(leafInt(300, 2)) :+ emptyObject :+ variantNull, ByteType)
      .contains(Seq.empty))
    // Strings in an integer or boolean field are cast on the GPU; UUIDs, objects and arrays are
    // null.
    assert(coverage(drifted, LongType).contains(Seq(StringSource)))
    assert(coverage(drifted, BooleanType).contains(Seq(StringSource)))
    assert(coverage(ints ++ Seq(leafUuid, Array[Byte](2, 0, 0), Array[Byte](3, 0, 0))
      .map(idField), IntegerType).contains(Seq.empty))
    // Integers, booleans and decimals read as STRING are converted by cuDF; doubles and floats
    // by the GPU cast, unless spark.rapids.sql.castFloatToString.enabled is false, when they
    // need the CPU, as do strings read as DOUBLE.
    import GpuVariantCoercion.{DoubleSource, FloatSource}
    def coverageOf(rows: Seq[Array[Byte]], target: GpuVariantExtraction.TypedTarget) =
      withVariant(rows) { variant =>
        GpuVariantExtraction.withTypedExtraction(variant, target,
          GpuVariantGet.UnrecognizedPrimitiveTypeMask)(GpuVariantGet.typedCoverage)
      }
    val numbers = Seq(leafInt(1, 1), Array[Byte](4), leafDecimal4(5, 1)).map(idField)
    assert(coverage(numbers, StringType).contains(Seq.empty))
    assert(coverage(numbers :+ idField(leafDouble(1.5)), StringType).contains(Seq(DoubleSource)))
    assert(coverage(numbers :+ idField(leafFloat(0.5f)), StringType).contains(Seq(FloatSource)))
    assert(coverage(numbers ++ Seq(leafFloat(0.5f), leafDouble(1.5)).map(idField), StringType)
      .contains(Seq(DoubleSource, FloatSource)))
    val noFloatText = coercionTarget(StringType, noFloatToString)
    assert(coverageOf(numbers, noFloatText).contains(Seq.empty))
    assert(coverageOf(numbers :+ idField(leafDouble(1.5)), noFloatText).isEmpty)
    assert(coverageOf(numbers :+ idField(leafFloat(0.5f)), noFloatText).isEmpty)
    assert(coverage(drifted, DoubleType).isEmpty)
    assert(coverage(ints :+ idField(leafDecimal4(5, 1)), DoubleType).contains(Seq.empty))
    Seq(LongType, IntegerType, ShortType, BooleanType).foreach { dt =>
      withVariant(drifted) { variant =>
        val gpu = typedOrFallback(variant, coercionTarget(dt)).get
        assert(gpu.map(comparable) == sparkRows(drifted, dt))
      }
    }
    withVariant(drifted) { variant =>
      assert(typedOrFallback(variant, coercionTarget(LongType)).get.takeRight(5) ==
        Seq(10L, 11L, 12L, null, null))
    }
    // Spark's Java 17 text of doubles and floats, which the GPU cast does not always print, and
    // the correctly rounded parse that keeps strings read as DOUBLE or FLOAT on the CPU.
    def sparkString(leaf: Array[Byte]) = sparkRows(Seq(idField(leaf)), StringType).head
    assert(sparkString(leafDouble(1.2345678901234566e17)) == "1.23456789012345664E17")
    assert(sparkString(leafDouble(Double.MinPositiveValue)) == "4.9E-324")
    assert(sparkString(leafFloat(123456792f)) == "1.23456792E8")
    def sparkParse(s: String, dt: DataType) = sparkRows(Seq(idField(leafString(s))), dt).head
    assert(sparkParse("1.7976931348623158E308", DoubleType) == comparable(Double.MaxValue))
    assert(sparkParse("0x1p3", DoubleType) == comparable(8.0))
    assert(sparkParse("1.00000017881393432617187499", FloatType) ==
      comparable(java.lang.Float.intBitsToFloat(1065353217)))
  }

  test("stored types whose payload Spark reads, or that Spark rejects, stay on the CPU") {
    def leaf(id: Int, payload: Array[Byte]): Array[Byte] = Array((id << 2).toByte) ++ payload
    val date = leaf(11, littleEndian(1, 4))
    val timestamp = leaf(12, littleEndian(1000000, 8))
    val timestampNtz = leaf(13, littleEndian(0, 8))
    val binary = leaf(15, littleEndian(1, 4) :+ 7.toByte)
    // Spark gives null for these with an integer target, but only after reading the payload: a
    // truncated one raises MALFORMED_VARIANT, which cuDF does not check for a mismatched row.
    Seq(date, timestampNtz, binary).foreach { bytes =>
      assert(sparkResult(idField(bytes), encodedMetadata, "$.id", IntegerType) == Right(null))
      assert(sparkResult(idField(bytes.take(1)), encodedMetadata, "$.id", IntegerType) ==
        Left("MALFORMED_VARIANT"))
    }
    // A timestamp casts to an integer; nanosecond timestamps and TIME are unknown to Spark, but
    // cuDF reports them as TIMESTAMP, TIMESTAMP_NTZ and TIME_NTZ.
    assert(sparkResult(idField(timestamp), encodedMetadata, "$.id", LongType) == Right(1L))
    Seq(17, 18, 19).foreach { id =>
      assert(sparkResult(idField(leaf(id, new Array[Byte](8))), encodedMetadata, "$.id",
        LongType) == Left("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT"))
    }
    val others = Seq(date, date.take(1), timestamp, timestampNtz, binary, binary.take(1),
      leaf(17, new Array[Byte](8)), leaf(18, new Array[Byte](8)), leaf(19, new Array[Byte](8)))
    others.foreach { bytes =>
      withClue(bytes.toSeq) {
        withVariant(Seq(encodedValue, idField(bytes))) { variant =>
          coercionTargets.foreach { dt =>
            withClue(dt)(assert(typedOrFallback(variant, coercionTarget(dt)).isEmpty))
          }
        }
      }
    }
    // Malformed values still raise Spark's error: an empty value and a truncated long string.
    withVariant(Seq(encodedValue, Array.emptyByteArray)) { variant =>
      coercionTargets.foreach { dt =>
        withClue(dt)(assert(typedOrFallback(variant, coercionTarget(dt)).isEmpty))
      }
    }
  }

  test("doColumnar converts other stored types without the CPU when coercion is on") {
    val rows = Seq(idField(leafInt(7, 1)), idField(leafString("8")), idField(leafDouble(2.5)),
      emptyObject, variantNull)
    withVariant(rows) { variant =>
      withResource(new GpuColumnVector(VariantType, variant.copyToColumnVector())) { input =>
        Seq(LongType -> Seq(7L, 8L, 2L, null, null),
          BooleanType -> Seq(true, null, true, null, null)).foreach { case (dt, expected) =>
          withClue(dt) {
            // A null CPU fallback fails if the bridge is entered.
            val expression = GpuVariantGet(Literal(0), "$.id", dt, null, coerceAll)
            withResource(expression.doColumnar(input)) { result =>
              withResource(result.copyToHost()) { host =>
                assert(hostRows(host) == expected)
              }
            }
            assert(sparkRows(rows, dt) == expected.map(comparable))
          }
        }
      }
    }
  }

  // Doubles and floats read as STRING, with the GPU cast of a floating-point value to a string.

  private def doubleBits(hex: String): Double =
    java.lang.Double.longBitsToDouble(java.lang.Long.parseUnsignedLong(hex, 16))
  private def floatBits(hex: String): Float =
    java.lang.Float.intBitsToFloat(java.lang.Integer.parseUnsignedInt(hex, 16))
  private def doubleNeighbours(d: Double): Seq[Double] = {
    val bits = java.lang.Double.doubleToRawLongBits(d)
    Seq(-1L, 0L, 1L).map(k => java.lang.Double.longBitsToDouble(bits + k))
  }
  private def floatNeighbours(f: Float): Seq[Float] = {
    val bits = java.lang.Float.floatToRawIntBits(f)
    Seq(-1, 0, 1).map(k => java.lang.Float.intBitsToFloat(bits + k))
  }

  // Values whose Java 17 digits are not the shortest that read back as the value.
  private val java17NonShortestDoubles = Seq("437b69b4ba630f34", "437b69b4ba630f33",
    "437b69b4ba630f36", "437b69b4ba630f32", "44b52d02c7e14af6", "447c7e83209e90b2",
    "4376345785d8a001", "4376345785d89fff", "43abc16d674ec801", "43abc16d674ec7fe",
    "43a0e30c2d480caf", "43602cf0b0cc567d", "43dca5f7c49d14ac", "5100000000000000",
    "437d5487d0fd1107", "0e80000000000000", "43674d77a0000000", "0000000000000012")
    .map(doubleBits)
  private val java17NonShortestFloats = Seq("4ceb79a3", "4ceb79a2", "4ceb79a0", "501502fc",
    "501502f6", "5c435e36", "5e189c56", "58b12bde", "00000004", "00000007", "00000200",
    "00800000").map(floatBits)

  private val floatTextDoubles: Seq[Double] = {
    val specials = Seq(0.0, -0.0, Double.NaN, Double.PositiveInfinity, Double.NegativeInfinity,
      Double.MinPositiveValue, -Double.MinPositiveValue, java.lang.Double.MIN_NORMAL,
      Double.MaxValue, Double.MinValue, doubleBits("000fffffffffffff"), 0.1, 1.5, -2.5,
      0.30000000000000004, 1e21, 1e-5, 123456.789)
    // Plain notation for 1e-3 <= |v| < 1e7, else computerized scientific notation.
    val boundaries = Seq(1e-3, 1e7, 1e-4, 1e8, 1e-2, 1e6).flatMap(doubleNeighbours)
      .flatMap(d => Seq(d, -d))
    val rng = new scala.util.Random(20261130)
    val random = Seq.fill(400)(java.lang.Double.longBitsToDouble(rng.nextLong())) ++
      Seq.fill(200)((rng.nextInt(2000001) - 1000000) / 1000.0)
    specials ++ boundaries ++ java17NonShortestDoubles ++ random
  }

  private val floatTextFloats: Seq[Float] = {
    val specials = Seq(0.0f, -0.0f, Float.NaN, Float.PositiveInfinity, Float.NegativeInfinity,
      Float.MinPositiveValue, -Float.MinPositiveValue, java.lang.Float.MIN_NORMAL, Float.MaxValue,
      floatBits("007fffff"), 0.1f, 1.5f, -2.5f, 3.4028235e38f, 1.6777216e7f)
    val boundaries = Seq(1e-3f, 1e7f, 1e-4f, 1e8f).flatMap(floatNeighbours)
      .flatMap(f => Seq(f, -f))
    val rng = new scala.util.Random(20261201)
    val random = Seq.fill(400)(java.lang.Float.intBitsToFloat(rng.nextInt())) ++
      Seq.fill(200)((rng.nextInt(200001) - 100000) / 100.0f)
    specials ++ boundaries ++ java17NonShortestFloats ++ random
  }

  test("doubles and floats read as STRING give Spark's text, or the shortest that reads back") {
    val rows = (floatTextDoubles.map(leafDouble) ++ floatTextFloats.map(leafFloat) ++
      Seq(leafInt(7, 1), leafString("s"), Array[Byte](4), leafDecimal4(125, 2), leafUuid))
      .map(idField) ++ Seq(emptyObject, variantNull)
    withVariant(rows) { variant =>
      val gpu = typedOrFallback(variant, coercionTarget(StringType))
      assert(gpu.isDefined, "fell back to the CPU")
      val spark = sparkRows(rows, StringType)
      var differ = 0
      rows.indices.foreach { i =>
        withClue(s"row $i: GPU ${gpu.get(i)}, Spark ${spark(i)}") {
          if (gpu.get(i) != spark(i)) {
            differ += 1
            // Only where Java 17 does not print the shortest digits: both read back the same.
            assert(isFloatLeaf(rows(i)))
            assert(sameFloatValue(gpu.get(i), spark(i), isLeaf(rows(i), 56)))
          }
        }
      }
      // The values Java 17 prints with more digits than the shortest differ.
      assert(differ > 0)
      // The other stored types are exact, and so are these doubles and floats.
      Seq(0.1, 1.5, -0.0, 1e7, 9999999.0, 1e-3, 9.999999999999998e-4, 1e21, Double.NaN,
          Double.NegativeInfinity).foreach { d =>
        val text = sparkRows(Seq(idField(leafDouble(d))), StringType).head
        withVariant(Seq(idField(leafDouble(d)))) { one =>
          assert(typedOrFallback(one, coercionTarget(StringType)).get == Seq(text))
        }
      }
    }
    // Java 17 prints more digits for these than the GPU, which prints the shortest.
    def gpuText(leaf: Array[Byte]): String = withVariant(Seq(idField(leaf))) { one =>
      typedOrFallback(one, coercionTarget(StringType)).get.head.asInstanceOf[String]
    }
    Seq(leafDouble(1.2345678901234566e17) -> "1.23456789012345664E17",
        leafFloat(123456792f) -> "1.23456792E8",
        leafDouble(Double.MinPositiveValue) -> "4.9E-324").foreach { case (leaf, java17) =>
      assert(sparkRows(Seq(idField(leaf)), StringType).head == java17)
      val text = gpuText(leaf)
      assert(text != java17 && text.length <= java17.length)
      assert(sameFloatValue(text, java17, isLeaf(idField(leaf), 56)))
    }
    // As docs/compatibility.md shows them.
    assert(gpuText(leafDouble(1.2345678901234566e17)) == "1.2345678901234566E17")
    assert(gpuText(leafDouble(Double.MinPositiveValue)) == "5.0E-324")
  }

  test("malformed doubles, floats and strings that the GPU cast reads raise Spark's error") {
    val good = Seq(idField(leafDouble(2.5)), idField(leafFloat(1.5f)), idField(leafString("9")))
    // A double, a float and a long string with part of the payload cut off. Spark reads the
    // value before it casts it, so it raises MALFORMED_VARIANT even in try_variant_get.
    val truncated = Seq(StringType -> idField(leafDouble(1.5).take(5)),
      StringType -> idField(leafFloat(1.5f).take(3)),
      LongType -> idField(Array[Byte](64) ++ littleEndian(10, 4) ++ "12".getBytes("UTF-8")))
    truncated.foreach { case (dt, row) =>
      withClue(s"$dt ${row.toSeq}") {
        assert(sparkResult(row, encodedMetadata, "$.id", dt) == Left("MALFORMED_VARIANT"))
        withVariant(good :+ row) { variant =>
          assert(typedOrFallback(variant, coercionTarget(dt)).isEmpty)
        }
        withVariant(good) { variant =>
          assert(typedOrFallback(variant, coercionTarget(dt)).isDefined)
        }
      }
    }
  }

  test("doColumnar converts doubles and floats to STRING without the CPU when enabled") {
    val rows = Seq(idField(leafDouble(2.5)), idField(leafFloat(0.1f)), idField(leafInt(7, 1)),
      idField(leafDouble(1e7)), emptyObject, variantNull)
    val expected = Seq("2.5", "0.1", "7", "1.0E7", null, null)
    assert(sparkRows(rows, StringType) == expected)
    withVariant(rows) { variant =>
      withResource(new GpuColumnVector(VariantType, variant.copyToColumnVector())) { input =>
        // A null CPU fallback fails if the bridge is entered.
        val expression = GpuVariantGet(Literal(0), "$.id", StringType, null, coerceAll)
        withResource(expression.doColumnar(input)) { result =>
          withResource(result.copyToHost())(host => assert(hostRows(host) == expected))
        }
      }
      // With spark.rapids.sql.castFloatToString.enabled=false the batch needs the CPU.
      assert(typedOrFallback(variant, coercionTarget(StringType, noFloatToString)).isEmpty)
    }
  }

  // Spark's decimal targets in the fused extraction.

  private def leafDecimal(unscaled: BigInt, scale: Int, width: Int): Array[Byte] =
    Array(Map(4 -> 32, 8 -> 36, 16 -> 40)(width).toByte, scale.toByte) ++
      Array.tabulate(width)(i => ((unscaled >> (8 * i)) & 255).toByte)

  private val decimalTargets = Seq(DecimalType(1, 0), DecimalType(9, 2), DecimalType(18, 4),
    DecimalType(19, 0), DecimalType(38, 10), DecimalType(38, 38))

  private def withTypedDecimalProbe[T](available: Option[Boolean])(f: => T): T = {
    val previous = GpuVariantGet.typedDecimalCudfAvailableOverride
    GpuVariantGet.typedDecimalCudfAvailableOverride = available
    try f finally GpuVariantGet.typedDecimalCudfAvailableOverride = previous
  }

  // Every stored type that cuDF decodes to a Spark decimal, or that always gives null: decimals
  // of each width with HALF_UP ties of both signs, values that overflow some targets before or
  // after rounding and the width extremes; integers of each width; booleans; a Variant null;
  // UUIDs, objects and arrays. A missing path is added by the tests.
  private val decimalLeaves: Seq[Array[Byte]] = {
    val ten = BigInt(10)
    Seq(
      leafDecimal(12345, 2, 4), leafDecimal(-12345, 2, 4), leafDecimal(5, 1, 4),
      leafDecimal(-5, 1, 4), leafDecimal(15, 2, 4), leafDecimal(-15, 2, 4),
      leafDecimal(125, 3, 4), leafDecimal(-125, 3, 4), leafDecimal(99995, 3, 4),
      leafDecimal(999999999, 0, 4), leafDecimal(-999999999, 9, 4), leafDecimal(0, 0, 4),
      leafDecimal(0, 9, 4), leafDecimal(-4999, 4, 4), leafDecimal(9999999995L, 3, 8),
      leafDecimal(ten.pow(18) - 1, 0, 8), leafDecimal(-(ten.pow(18) - 1), 18, 8),
      leafDecimal(BigInt("123456789012345678"), 4, 8), leafDecimal(5, 0, 8),
      leafDecimal(ten.pow(38) - 1, 0, 16), leafDecimal(-(ten.pow(38) - 1), 38, 16),
      leafDecimal(ten.pow(37) * 5, 38, 16), leafDecimal(1, 38, 16), leafDecimal(15, 38, 16),
      leafDecimal(BigInt("12345678901234567890123"), 10, 16),
      leafDecimal(BigInt("9223372036854775808"), 0, 16), leafDecimal(-(ten.pow(19)), 0, 16),
      leafInt(0, 1), leafInt(9, 1), leafInt(-10, 1), leafInt(127, 1), leafInt(-300, 2),
      leafInt(99999, 4), leafInt(1000000000, 4), leafInt(Long.MaxValue, 8),
      leafInt(Long.MinValue, 8), leafInt(-999999999999999999L, 8),
      Array[Byte](4), Array[Byte](8), Array[Byte](0),
      leafUuid, Array[Byte](2, 0, 0), Array[Byte](3, 0, 0))
  }

  test("the cuDF on the test classpath decodes Spark decimals in the fused extraction") {
    // Otherwise the decimal tests below would only exercise the raw route.
    assert(GpuVariantExtraction.hasTypedDecimalApis(
      name => Class.forName(name, false, getClass.getClassLoader)))
    assert(GpuVariantGet.isVariantTypedDecimalCudfAvailable)
    val target = coercionTarget(DecimalType(18, 4))
    assert(target.dtype == DType.create(DType.DTypeEnum.DECIMAL64, -4))
    assert(target.sparkDecimalPrecision == 18 && target.sparkTryCast)
    assert(!target.anyWidthInteger && target.gpuCastSources.isEmpty)
    assert(coercionTarget(DecimalType(9, 2)).dtype == DType.create(DType.DTypeEnum.DECIMAL32, -2))
    assert(coercionTarget(DecimalType(38, 38)).dtype ==
      DType.create(DType.DTypeEnum.DECIMAL128, -38))
    // Without coercion the decimal still decodes as Spark's, but other stored types do not
    // convert.
    val off = coercionTarget(DecimalType(18, 4), VariantCoercion.Off)
    assert(off.sparkDecimalPrecision == 18 && !off.sparkTryCast)
    // An older cuDF keeps the raw extraction and GpuVariantDecimal.
    withTypedDecimalProbe(Some(false)) {
      decimalTargets.foreach { dt =>
        assert(GpuVariantGet.typedTarget("$.id", dt, coerceAll).isEmpty)
      }
    }
    intercept[IllegalArgumentException] {
      GpuVariantExtraction.TypedTarget("$.id", DType.INT64, false, sparkDecimalPrecision = 18)
    }
  }

  test("decimal targets match Spark's try_variant_get on the GPU for every converted type") {
    val rows = (decimalLeaves.map(idField) :+ emptyObject).toIndexedSeq
    withVariant(rows) { variant =>
      decimalTargets.foreach { dt =>
        withClue(dt) {
          val gpu = typedOrFallback(variant, coercionTarget(dt))
          assert(gpu.isDefined, "fell back to the CPU")
          assert(gpu.get.map(comparable) == sparkRows(rows, dt))
          // A SQL-null parent hides a row.
          withParentNulls(variant, Set(0, rows.length - 1)) { nullable =>
            val expected = sparkRows(rows, dt).zipWithIndex.map { case (v, i) =>
              if (i == 0 || i == rows.length - 1) null else v
            }
            assert(typedOrFallback(nullable, coercionTarget(dt)).map(_.map(comparable))
              .contains(expected))
          }
          // No mismatched row needs the second GPU step.
          GpuVariantExtraction.withTypedExtraction(variant, coercionTarget(dt),
              GpuVariantGet.UnrecognizedPrimitiveTypeMask) { extraction =>
            assert(GpuVariantGet.typedCoverage(extraction).contains(Seq.empty))
          }
        }
      }
    }
    // Ties round half up, away from zero, and rounding can overflow.
    def spark(leaf: Array[Byte], dt: DecimalType) = sparkRows(Seq(idField(leaf)), dt).head
    assert(spark(leafDecimal(-15, 2, 4), DecimalType(9, 1)) == new java.math.BigDecimal("-0.2"))
    assert(spark(leafDecimal(5, 1, 4), DecimalType(1, 0)) == new java.math.BigDecimal("1"))
    assert(spark(leafDecimal(99995, 3, 4), DecimalType(4, 2)) == null)
    assert(spark(Array[Byte](4), DecimalType(38, 38)) == null)
    assert(spark(leafUuid, DecimalType(9, 2)) == null)
  }

  test("decimal targets without coercion decode decimals, missing paths and Variant nulls") {
    val decimals = decimalLeaves.filter(b => Set(32, 36, 40).contains(b(0) & 0xff))
    val rows = (decimals.map(idField) :+ emptyObject :+ variantNull :+ idField(Array[Byte](0)))
      .toIndexedSeq
    withVariant(rows) { variant =>
      decimalTargets.foreach { dt =>
        withClue(dt) {
          val off = coercionTarget(dt, VariantCoercion.Off)
          assert(typedOrFallback(variant, off).map(_.map(comparable)).contains(
            sparkRows(rows, dt)))
        }
      }
    }
    // Integers and booleans need the TRY cast.
    Seq(leafInt(7, 1), Array[Byte](4)).foreach { leaf =>
      withVariant(Seq(idField(leaf), emptyObject)) { variant =>
        decimalTargets.foreach { dt =>
          assert(typedOrFallback(variant, coercionTarget(dt, VariantCoercion.Off)).isEmpty)
          assert(typedOrFallback(variant, coercionTarget(dt)).isDefined)
        }
      }
    }
  }

  test("decimal targets send strings, doubles, floats and payload-reading types to the CPU") {
    def leaf(id: Int, payload: Array[Byte]): Array[Byte] = Array((id << 2).toByte) ++ payload
    val date = leaf(11, littleEndian(1, 4))
    val timestamp = leaf(12, littleEndian(1000000, 8))
    val timestampNtz = leaf(13, littleEndian(0, 8))
    val binary = leaf(15, littleEndian(1, 4) :+ 7.toByte)
    // Spark parses strings and converts doubles and floats through Java's text, which the GPU
    // casts do not match; it reads the payload of a date, a TIMESTAMP_NTZ or a binary before
    // returning null, and converts a timestamp.
    assert(sparkRows(Seq(idField(leafString("1.5"))), DecimalType(9, 2)).head ==
      new java.math.BigDecimal("1.50"))
    assert(sparkRows(Seq(idField(leafDouble(1.005))), DecimalType(9, 2)).head ==
      new java.math.BigDecimal("1.01"))
    Seq(date, timestampNtz, binary).foreach { bytes =>
      assert(sparkResult(idField(bytes), encodedMetadata, "$.id", DecimalType(9, 2)) ==
        Right(null))
      assert(sparkResult(idField(bytes.take(1)), encodedMetadata, "$.id", DecimalType(9, 2)) ==
        Left("MALFORMED_VARIANT"))
    }
    val cpuOnly = Seq(leafString("1.5"), leafString("12"), leafString(""), leafDouble(1.5),
      leafDouble(Double.NaN), leafFloat(0.5f), date, date.take(1), timestamp, timestampNtz,
      binary, binary.take(1), leaf(17, new Array[Byte](8)), leaf(18, new Array[Byte](8)),
      leaf(19, new Array[Byte](8)))
    val clean = decimalLeaves.take(5).map(idField) :+ emptyObject
    cpuOnly.foreach { bytes =>
      withClue(bytes.toSeq) {
        withVariant(clean :+ idField(bytes)) { variant =>
          decimalTargets.foreach { dt =>
            withClue(dt)(assert(typedOrFallback(variant, coercionTarget(dt)).isEmpty))
          }
        }
      }
    }
  }

  test("malformed decimals still raise Spark's error for decimal targets") {
    val ten = BigInt(10)
    // More digits, or a larger scale, than the width allows, which Spark's checkDecimal
    // rejects, and truncated values.
    val malformed = Seq(leafDecimal(1234567890, 0, 4), leafDecimal(1, 10, 4),
      leafDecimal(ten.pow(18), 0, 8), leafDecimal(1, 19, 8), leafDecimal(ten.pow(38), 0, 16),
      leafDecimal(1, 39, 16), leafDecimal(5, 1, 4).take(4), leafDecimal(5, 1, 16).take(9))
    malformed.foreach { bytes =>
      withClue(bytes.toSeq) {
        decimalTargets.foreach { dt =>
          assert(sparkResult(idField(bytes), encodedMetadata, "$.id", dt) ==
            Left("MALFORMED_VARIANT"))
        }
        withVariant(Seq(idField(leafDecimal(5, 1, 4)), idField(bytes))) { variant =>
          decimalTargets.foreach { dt =>
            withClue(dt)(assert(typedOrFallback(variant, coercionTarget(dt)).isEmpty))
          }
        }
      }
    }
  }

  test("doColumnar decodes decimal targets without the CPU") {
    val rows = Seq(idField(leafDecimal(1235, 3, 4)), idField(leafInt(7, 1)),
      idField(Array[Byte](4)), idField(leafDecimal(10000000, 0, 4)), emptyObject, variantNull,
      idField(leafUuid), idField(Array[Byte](2, 0, 0)))
    withVariant(rows) { variant =>
      withParentNulls(variant, Set(7)) { nullable =>
        withResource(new GpuColumnVector(VariantType, nullable.copyToColumnVector())) { input =>
          val dt = DecimalType(9, 2)
          // A null CPU fallback fails if the bridge is entered.
          val expression = GpuVariantGet(Literal(0), "$.id", dt, null, coerceAll)
          withResource(expression.doColumnar(input)) { result =>
            assert(result.getType == DType.create(DType.DTypeEnum.DECIMAL32, -2))
            withResource(result.copyToHost()) { host =>
              val expected = Seq("1.24", "7.00", "1.00", null, null, null, null, null)
                .map(s => Option(s).map(new java.math.BigDecimal(_)).orNull)
              assert(hostRows(host) == expected)
              assert(sparkRows(rows.take(7), dt) == expected.take(7))
            }
          }
        }
      }
    }
  }

  // Spark's try_variant_get to TIMESTAMP on the GPU.

  // The plugin loads the time zone database when an executor starts; the GPU parses strings in
  // a session time zone only once it has.
  private lazy val timeZoneDbLoaded: Unit =
    com.nvidia.spark.rapids.jni.GpuTimeZoneDB.cacheDatabase()

  private def leafTimestamp(micros: Long, id: Int = 12): Array[Byte] =
    Array((id << 2).toByte) ++ littleEndian(micros, 8)

  private val timestampZones = Seq("UTC", "America/Los_Angeles", "Asia/Kolkata")

  // Strings in the formats Spark reads, and some it does not, as the plugin's string cast was
  // checked against CPU Spark.
  private val timestampStrings = Seq("2026-11-29T10:00:00Z", "2026-11-29T10:00:00.123Z",
    "2026-11-29t10:00:00z", "2026-11-29T10:00:00+00:00", "2026-11-29T10:00:00-08:00",
    "2026-11-29T10:00:00+05:30", "2026-11-29T10:00:00+0530", "2026-11-29T10:00:00 UTC",
    "2026-11-29T10:00:00 America/New_York", "2026-11-29T10:00:00.", "2026-11-29T10:00:00.1",
    "2026-11-29T10:00:00.123456", "2026-11-29T10:00:00.1234567", "2026-11-29T10:00:00.123456789",
    "2026-11-29 10:00:00", "2026-11-29 10:00", "2026-1-2 3:4:5", "2026-11-29", "2026-11-29T",
    "2026-11", "2026", "+2026-11-29", "-0001-01-01", "1582-10-10", "9999-12-31T23:59:59.999999Z",
    "294247-01-10T04:00:54.775807Z", "294247-01-10T04:00:54.775808Z",
    " 2026-11-29T10:00:00Z ", "\t2026-11-29 10:00:00\n", "\u00012026-11-29\u001f", "", " ",
    "abc", "null", "2026-13-01", "2026-02-30T00:00:00", "2026-11-29T25:00:00",
    "2026-12-31T23:59:60Z", "2026/11/29", "2026-11-29T10:00:00+25:00", "2026-11-29T10:00:00ZZ",
    "2026-03-08T02:30:00", "2026-11-01T01:30:00", "2026-03-29T02:30:00", "2026-10-25T02:30:00")

  /** Spark's try_variant_get of each row's `$.id` as TIMESTAMP in session time zone `zone`. */
  private def sparkTimestamps(rows: Seq[Array[Byte]], zone: String): Seq[Any] = {
    val cpu = VariantGet(BoundReference(0, VariantType, nullable = true), Literal("$.id"),
      TimestampType, failOnError = false, timeZoneId = Some(zone))
    rows.map(row => cpu.eval(InternalRow(new VariantVal(row, encodedMetadata))))
  }

  private def timestampTarget(
      zone: String,
      coercion: VariantCoercion = coerceAll): GpuVariantExtraction.TypedTarget = {
    timeZoneDbLoaded
    GpuVariantGet.typedTarget("$.id", TimestampType, coercion, Some(zone)).get
  }

  test("TIMESTAMP targets return stored types and cast strings where the GPU parses the zone") {
    import GpuVariantCoercion.StringSource
    // Whole-hour fixed offsets are in the GPU parser's time zone database too.
    (timestampZones ++ Seq("Z", "Europe/Berlin", "-08:00", "GMT+8", "Etc/GMT-3")).foreach { zone =>
      withClue(zone) {
        val target = timestampTarget(zone)
        // cuDF has no TRY cast to a timestamp: the path is decoded as STRING, whose values the
        // plugin casts, and the stored types of the other rows are asked for on their own.
        assert(target.timestamp && target.dtype == DType.STRING && !target.anyWidthInteger)
        assert(target.sourceTypes && !target.sparkTryCast && target.returnsSourceTypes)
        assert(target.gpuCastSources == Set(StringSource))
        assert(target.timeZoneId.contains(zone))
      }
    }
    // The GPU parser rejects a fixed offset that is not a whole hour, so those strings need the
    // CPU.
    Seq("+05:30", "UTC+05:30").foreach { zone =>
      withClue(zone)(assert(timestampTarget(zone).gpuCastSources.isEmpty))
    }
    assert(!GpuVariantCoercion.gpuParsesStringsIn("+05:30"))
    assert(GpuVariantCoercion.gpuParsesStringsIn("America/Los_Angeles"))
    // So does spark.rapids.sql.castStringToTimestamp.enabled=false, and a target without a zone.
    assert(timestampTarget("UTC", VariantCoercion.On.copy(castStringToTimestamp = false))
      .gpuCastSources.isEmpty)
    assert(GpuVariantGet.typedTarget("$.id", TimestampType, coerceAll).get.gpuCastSources.isEmpty)
    // Without coercion every batch is evaluated on the CPU.
    assert(GpuVariantGet.typedTarget("$.id", TimestampType, VariantCoercion.Off, Some("UTC"))
      .isEmpty)
    // A cuDF without the stored types cannot tell TIMESTAMP_NTZ values apart.
    withTryCastProbe(Some(false)) {
      assert(GpuVariantGet.typedTarget("$.id", TimestampType, coerceAll, Some("UTC")).isEmpty)
      assert(!GpuVariantGet.isVariantTypedTimestampCudfAvailable)
    }
    assert(GpuVariantGet.isVariantTypedTimestampCudfAvailable)
    intercept[IllegalArgumentException] {
      GpuVariantExtraction.TypedTarget("$.id", DType.INT64, false, timeZoneId = Some("UTC"))
    }
    intercept[IllegalArgumentException] {
      GpuVariantExtraction.TypedTarget("$.id", DType.STRING, false,
        gpuCastSources = Set(StringSource))
    }
    // A TIMESTAMP target is a STRING decode with its stored types and without the TRY cast.
    intercept[IllegalArgumentException] {
      GpuVariantExtraction.TypedTarget("$.id", DType.TIMESTAMP_MICROSECONDS, false,
        sourceTypes = true, timestamp = true)
    }
    intercept[IllegalArgumentException] {
      GpuVariantExtraction.TypedTarget("$.id", DType.STRING, false, timestamp = true)
    }
    intercept[IllegalArgumentException] {
      GpuVariantExtraction.TypedTarget("$.id", DType.STRING, false, sparkTryCast = true,
        sourceTypes = true, timestamp = true)
    }
  }

  test("stored timestamps, strings and values Spark reads as null match Spark on the GPU") {
    val stored = Seq(0L, 1L, -1L, 1764410400123456L, -62135596800000000L, Long.MaxValue,
      Long.MinValue).map(micros => idField(leafTimestamp(micros)))
    val strings = timestampStrings.map(s => idField(leafString(s)))
    // Booleans, UUIDs, objects and arrays are null, as are a missing path and a Variant null.
    val nulls = Seq(idField(Array[Byte](4)), idField(Array[Byte](8)), idField(leafUuid),
      idField(Array[Byte](2, 0, 0)), idField(Array[Byte](3, 0, 0)), emptyObject, variantNull)
    val rows = (stored ++ strings ++ nulls).toIndexedSeq
    timestampZones.foreach { zone =>
      withClue(zone) {
        Seq(rows, stored, strings, nulls, strings ++ nulls).foreach { batch =>
          withVariant(batch) { variant =>
            val gpu = typedOrFallback(variant, timestampTarget(zone))
            assert(gpu.isDefined, "fell back to the CPU")
            assert(gpu.get == sparkTimestamps(batch, zone))
          }
        }
      }
    }
    def spark(s: String, zone: String) = sparkTimestamps(Seq(idField(leafString(s))), zone).head
    assert(spark("1970-01-01T00:00:01Z", "America/Los_Angeles") == 1000000L)
    assert(spark("1970-01-01 00:00:00", "America/Los_Angeles") == 28800000000L)
    assert(spark("1970-01-01", "Asia/Kolkata") == -19800000000L)
    assert(spark("abc", "UTC") == null)
    assert(sparkTimestamps(nulls, "UTC").forall(_ == null))
    // Strings that Spark reads, so the batches above convert values and not only nulls.
    assert(sparkTimestamps(strings, "UTC").count(_ != null) > 30)
  }

  test("TIMESTAMP_NTZ, numbers, dates, binaries and unknown or malformed values need the CPU") {
    def leaf(id: Int, payload: Array[Byte]): Array[Byte] = Array((id << 2).toByte) ++ payload
    val ntz = idField(leafTimestamp(0L, id = 13))
    // cuDF decodes a TIMESTAMP_NTZ value as a timestamp, but Spark shifts it by the session time
    // zone; in UTC that is no shift, but such values still need the CPU there.
    assert(sparkTimestamps(Seq(ntz), "America/Los_Angeles") == Seq(28800000000L))
    assert(sparkTimestamps(Seq(ntz), "UTC") == Seq(0L))
    // Spark converts numbers as seconds and dates at midnight in the session time zone.
    assert(sparkTimestamps(Seq(idField(leafInt(42, 1))), "UTC") == Seq(42000000L))
    assert(sparkTimestamps(Seq(idField(leaf(11, littleEndian(1, 4)))), "UTC") ==
      Seq(86400000000L))
    val others = Seq(ntz, idField(leafInt(42, 1)), idField(leafInt(1L << 40, 8)),
      idField(leafDouble(1.5)), idField(leafFloat(2.5f)), idField(leafDecimal4(150, 2)),
      idField(leaf(11, littleEndian(1, 4))), idField(leaf(15, littleEndian(1, 4) :+ 7.toByte)),
      // TIME and the nanosecond timestamps, which Spark rejects, and a truncated timestamp.
      idField(leaf(17, new Array[Byte](8))), idField(leaf(18, new Array[Byte](8))),
      idField(leaf(19, new Array[Byte](8))), idField(leaf(12, new Array[Byte](3))),
      idField(leaf(13, new Array[Byte](3))), Array.emptyByteArray)
    val clean = Seq(idField(leafTimestamp(5L)), idField(leafString("2026-11-29")), emptyObject)
    timestampZones.foreach { zone =>
      others.foreach { row =>
        withClue(s"$zone ${row.toSeq}") {
          withVariant(clean :+ row) { variant =>
            assert(typedOrFallback(variant, timestampTarget(zone)).isEmpty)
          }
          withVariant(Seq(row)) { variant =>
            assert(typedOrFallback(variant, timestampTarget(zone)).isEmpty)
          }
        }
      }
    }
  }

  test("strings read as TIMESTAMP need the CPU where the GPU does not parse them as Spark") {
    timeZoneDbLoaded
    val mixed = Seq(idField(leafString("2026-11-29T10:00:00Z")), idField(leafTimestamp(7L)))
    withVariant(mixed) { variant =>
      assert(typedOrFallback(variant, timestampTarget("+05:30")).isEmpty)
      assert(typedOrFallback(variant,
        timestampTarget("UTC", VariantCoercion.On.copy(castStringToTimestamp = false))).isEmpty)
      assert(typedOrFallback(variant, timestampTarget("UTC")).get ==
        sparkTimestamps(mixed, "UTC"))
    }
    // Stored timestamps need no string cast, so they stay on the GPU in any zone and with the
    // config disabled.
    val stored = Seq(idField(leafTimestamp(7L)), emptyObject, variantNull, idField(Array[Byte](4)))
    withVariant(stored) { variant =>
      Seq("+05:30", "UTC", "America/Los_Angeles").foreach { zone =>
        assert(typedOrFallback(variant, timestampTarget(zone)).get ==
          sparkTimestamps(stored, zone))
      }
      assert(typedOrFallback(variant,
        timestampTarget("UTC", VariantCoercion.On.copy(castStringToTimestamp = false))).get ==
        sparkTimestamps(stored, "UTC"))
    }
    // The one string the GPU reads otherwise than Spark, which the cast's config gates: the
    // instant of Long.MinValue microseconds.
    val min = Seq(idField(leafString("-290308-12-21T19:59:05.224192Z")))
    assert(sparkTimestamps(min, "UTC") == Seq(Long.MinValue))
    withVariant(min)(v => assert(typedOrFallback(v, timestampTarget("UTC")).get == Seq(null)))
  }

  test("doColumnar reads TIMESTAMP targets in the session time zone without the CPU") {
    timeZoneDbLoaded
    val rows = Seq(idField(leafTimestamp(1500000L)), idField(leafString("1970-01-01 00:00:00")),
      idField(leafString("1970-01-01T00:00:01Z")), idField(leafString("x")),
      idField(Array[Byte](4)), emptyObject, variantNull, idField(leafTimestamp(9L)))
    assert(sparkTimestamps(rows, "America/Los_Angeles").take(3) ==
      Seq(1500000L, 28800000000L, 1000000L))
    timestampZones.foreach { zone =>
      withClue(zone) {
        // The CPU fallback reads a column that the bridge's batch lacks, so it fails if entered.
        val cpu = VariantGet(BoundReference(1, VariantType, nullable = true), Literal("$.id"),
          TimestampType, failOnError = false, timeZoneId = Some(zone))
        val expected = sparkTimestamps(rows, zone).dropRight(1) :+ null
        withVariant(rows) { variant =>
          withParentNulls(variant, Set(rows.length - 1)) { nullable =>
            withResource(new GpuColumnVector(VariantType, nullable.copyToColumnVector())) {
              input =>
                val expression = GpuVariantGet(Literal(0), "$.id", TimestampType, cpu, coerceAll)
                withResource(expression.doColumnar(input)) { result =>
                  withResource(result.copyToHost())(host => assert(hostRows(host) == expected))
                }
            }
          }
        }
      }
    }
  }
}
