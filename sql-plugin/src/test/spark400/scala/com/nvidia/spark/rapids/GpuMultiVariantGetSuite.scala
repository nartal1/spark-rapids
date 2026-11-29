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

import java.nio.{ByteBuffer, ByteOrder}
import java.util.{Arrays, Optional}

import scala.collection.mutable

import ai.rapids.cudf.{ColumnVector, ColumnView, DType, HostColumnVector}
import com.nvidia.spark.rapids.Arm.{closeOnExcept, withResource}
import com.nvidia.spark.rapids.spill.SpillFramework
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSeq,
  BoundReference, Coalesce, Expression, Literal, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.rapids.{GpuAnd, GpuOr}
import org.apache.spark.sql.rapids.catalyst.expressions.GpuEquivalentExpressions
import org.apache.spark.sql.types.{BooleanType, ByteType, DataType, Decimal, DecimalType,
  DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, StructField, StructType,
  VariantType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.unsafe.types.{UTF8String, VariantVal}

class GpuMultiVariantGetSuite extends AnyFunSuite with BeforeAndAfterAll {
  private var previousProbe: Option[Boolean] = None

  override def beforeAll(): Unit = {
    super.beforeAll()
    previousProbe = GpuVariantGet.multiFieldCudfAvailableOverride
    GpuVariantGet.multiFieldCudfAvailableOverride = None
    // The CPU bridge uses spillable columnar-to-row conversion, even for small batches.
    SpillFramework.initialize(new RapidsConf(Map(
      RapidsConf.CHUNKED_PACK_BOUNCE_BUFFER_SIZE.key -> "1MB",
      RapidsConf.CHUNKED_PACK_BOUNCE_BUFFER_COUNT.key -> "1",
      RapidsConf.SPILL_TO_DISK_BOUNCE_BUFFER_SIZE.key -> "1MB",
      RapidsConf.SPILL_TO_DISK_BOUNCE_BUFFER_COUNT.key -> "1")))
  }

  override def afterAll(): Unit = {
    try {
      SpillFramework.shutdown()
      GpuVariantGet.multiFieldCudfAvailableOverride = previousProbe
    } finally {
      super.afterAll()
    }
  }

  // A small Variant encoder: one-byte field ids, offsets and sizes, and keys sorted by name, so
  // that a field's id order is its name order. DBR does not expose the OSS VariantBuilder.
  private val keys = Seq("a", "b", "c", "d", "h", "n", "p", "s", "x", "y")
  private val metadata: Array[Byte] = {
    val bytes = keys.map(_.getBytes("UTF-8"))
    Array[Byte](1, keys.length.toByte) ++ bytes.scanLeft(0)(_ + _.length).map(_.toByte) ++
      bytes.flatten
  }

  private def obj(fields: (String, Array[Byte])*): Array[Byte] = {
    val sorted = fields.sortBy(_._1)
    val offsets = sorted.scanLeft(0)(_ + _._2.length)
    Array[Byte](2, sorted.length.toByte) ++ sorted.map(f => keys.indexOf(f._1).toByte) ++
      offsets.map(_.toByte) ++ sorted.flatMap(_._2)
  }

  private def arr(elements: Array[Byte]*): Array[Byte] = {
    val offsets = elements.scanLeft(0)(_ + _.length)
    Array[Byte](3, elements.length.toByte) ++ offsets.map(_.toByte) ++ elements.flatten
  }

  private def int8(v: Int): Array[Byte] = Array[Byte](12, v.toByte)
  private def int16(v: Int): Array[Byte] = Array[Byte](16, v.toByte, (v >> 8).toByte)
  private def str(s: String): Array[Byte] = {
    val utf8 = s.getBytes("UTF-8")
    Array(((utf8.length << 2) | 1).toByte) ++ utf8
  }
  private def dbl(d: Double): Array[Byte] =
    Array[Byte](28) ++ ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putDouble(d).array
  private def dec4(unscaled: Int, scale: Int): Array[Byte] =
    Array[Byte](32, scale.toByte) ++
      ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(unscaled).array
  private def unknownPrimitive(id: Int, payload: Int): Array[Byte] =
    Array((id << 2).toByte) ++ new Array[Byte](payload)
  private val variantNull = Array[Byte](0)
  private val variantTrue = Array[Byte](4)

  // Covers decoded values, missing paths, Variant nulls, a SQL-null parent (None), type
  // mismatches that need the CPU, non-ASCII strings, arrays and decimals.
  private val rows: Seq[Option[Array[Byte]]] = Seq(
    Some(obj("a" -> obj("b" -> int8(1), "c" -> str("x")), "b" -> int16(300),
      "d" -> arr(int8(1), int8(2)), "h" -> int8(3), "n" -> dec4(12345, 2), "s" -> str("hi"),
      "x" -> dbl(1.5), "y" -> variantTrue)),
    Some(obj("a" -> obj("b" -> int8(-7)), "b" -> int8(5), "d" -> arr(int8(4)),
      "h" -> str("oops"), "n" -> dec4(-5, 1), "s" -> str("été"), "x" -> dbl(-0.25),
      "y" -> variantTrue)),
    Some(obj("a" -> variantNull, "b" -> variantNull, "s" -> variantNull, "n" -> dec4(1, 0))),
    None,
    Some(obj()),
    Some(obj("a" -> obj("c" -> str("y")), "b" -> int16(-32000), "h" -> str("12"),
      "n" -> dec4(99, 3))))

  private case class Field(path: String, dataType: DataType) {
    def cpu: VariantGet = VariantGet(BoundReference(0, VariantType, nullable = true),
      Literal(path), dataType, failOnError = false, timeZoneId = Some("UTC"))
    def gpu(child: Expression): GpuVariantGet = GpuVariantGet(child, path, dataType, cpu)
    def spec: VariantFieldSpec = VariantFieldSpec(path, dataType, cpu)
  }

  // Clean fields that stay on the GPU, $.b read as two types, $.b as a string and $.h, which
  // need the CPU, a decimal with missing rows, which needs the CPU, and a missing path.
  private val fields = Seq(
    Field("$.a.b", IntegerType), Field("$.a.c", StringType), Field("$.b", LongType),
    Field("$.b", ShortType), Field("$.b", StringType), Field("$.d[0]", ByteType),
    Field("$.d[1]", IntegerType), Field("$.h", IntegerType), Field("$.n", DecimalType(10, 2)),
    Field("$.s", StringType), Field("$.x", DoubleType), Field("$.y", BooleanType),
    Field("$.missing", FloatType))

  private val inputRef =
    GpuBoundReference(0, VariantType, nullable = true)(NamedExpression.newExprId, "v")

  private val byteListType = new HostColumnVector.ListType(
    true, new HostColumnVector.BasicType(false, DType.UINT8))

  private def byteLists(values: Seq[Array[Byte]]): ColumnVector =
    ColumnVector.fromLists(byteListType, values.map(b => Arrays.asList(b.map(Byte.box): _*)): _*)

  /** An owning Variant column; a None row has a SQL-null parent over `hidden`. */
  private def variantColumn(
      input: Seq[Option[Array[Byte]]],
      hidden: Array[Byte] = obj(),
      variantMetadata: Array[Byte] = metadata): ColumnVector = {
    val values = input.map(_.getOrElse(hidden))
    withResource(byteLists(values)) { value =>
      withResource(byteLists(values.map(_ => variantMetadata))) { meta =>
        val validity = input.zipWithIndex.map { case (row, i) =>
          row.map(_ => java.lang.Integer.valueOf(i)).orNull
        }
        withResource(ColumnVector.fromBoxedInts(validity: _*)) { mask =>
          withResource(new ColumnView(DType.STRUCT, input.length,
              Optional.of[java.lang.Long](mask.getNullCount), mask.getValid, null,
              Array[ColumnView](value, meta))) { view =>
            view.copyToColumnVector()
          }
        }
      }
    }
  }

  private def withBatch[T](
      input: Seq[Option[Array[Byte]]],
      hidden: Array[Byte] = obj(),
      variantMetadata: Array[Byte] = metadata)(f: ColumnarBatch => T): T = {
    val column = new GpuColumnVector(VariantType, variantColumn(input, hidden, variantMetadata))
    withResource(new ColumnarBatch(Array(column), input.length))(f)
  }

  private def hostValues(column: ColumnView, dataType: DataType): Seq[Any] = {
    withResource(column.copyToHost()) { host =>
      (0 until host.getRowCount.toInt).map { i =>
        if (host.isNull(i)) {
          null
        } else {
          dataType match {
            case BooleanType => host.getBoolean(i)
            case ByteType => host.getByte(i)
            case ShortType => host.getShort(i)
            case IntegerType => host.getInt(i)
            case LongType => host.getLong(i)
            case FloatType => host.getFloat(i)
            case DoubleType => host.getDouble(i)
            case StringType => host.getJavaString(i)
            case _: DecimalType => host.getBigDecimal(i)
            case other => fail(s"unexpected type $other")
          }
        }
      }
    }
  }

  private def sparkValues(
      input: Seq[Option[Array[Byte]]],
      field: Field,
      variantMetadata: Array[Byte] = metadata): Seq[Any] = {
    val cpu = field.cpu
    input.map { row =>
      val value = cpu.eval(InternalRow(row.map(new VariantVal(_, variantMetadata)).orNull))
      value match {
        case s: UTF8String => s.toString
        case d: Decimal => d.toJavaBigDecimal
        case other => other
      }
    }
  }

  private def multi(
      fs: Seq[Field],
      maxPathsPerCall: Int = 16,
      maxExtraBytesPerCall: Long = DefaultExtraBytes): GpuMultiVariantGet =
    GpuMultiVariantGet(inputRef, fs.map(_.spec))(maxPathsPerCall, maxExtraBytesPerCall)

  private val DefaultExtraBytes = 256L << 20

  /** Evaluates the combined expression and checks every slot against Spark and the single. */
  private def assertMatchesSpark(
      input: Seq[Option[Array[Byte]]],
      fs: Seq[Field],
      expression: GpuMultiVariantGet,
      hidden: Array[Byte] = obj(),
      variantMetadata: Array[Byte] = metadata): Unit = {
    withBatch(input, hidden, variantMetadata) { batch =>
      withResource(expression.columnarEval(batch)) { result =>
        assert(result.getBase.getNumChildren == fs.length)
        fs.zipWithIndex.foreach { case (field, i) =>
          withClue(field) {
            val expected = sparkValues(input, field, variantMetadata)
            val combined = withResource(result.getBase.getChildColumnView(i)) { child =>
              hostValues(child, field.dataType)
            }
            val single = withResource(field.gpu(inputRef).columnarEval(batch)) { col =>
              hostValues(col.getBase, field.dataType)
            }
            assert(combined == expected)
            assert(single == expected)
          }
        }
      }
    }
  }

  test("combined fields match Spark and the single expressions") {
    assertMatchesSpark(rows, fields, multi(fields))
  }

  test("chunking by path count and by byte budget does not change results") {
    Seq(1, 2, 3, 16).foreach { maxPaths =>
      withClue(s"maxPathsPerCall=$maxPaths") {
        assertMatchesSpark(rows, fields, multi(fields, maxPathsPerCall = maxPaths))
      }
    }
    // A budget too small for a second path extracts one path per call.
    assertMatchesSpark(rows, fields, multi(fields, maxExtraBytesPerCall = 0))
  }

  test("calls are planned from the row count, the value bytes and the nesting of paths") {
    import GpuVariantMultiExtraction.planCalls
    val disjoint = (0 until 16).map(i => s"$$.f$i")
    // 13 bytes per extra path and row: all 16 fit at 1M rows, 3 per call at 8M rows.
    assert(planCalls(disjoint, 1L << 20, 1L << 30, 16, DefaultExtraBytes) == Seq(disjoint))
    assert(planCalls(disjoint, 8L << 20, 1L << 30, 16, DefaultExtraBytes).map(_.length) ==
      Seq(3, 3, 3, 3, 3, 1))
    assert(planCalls(disjoint, 100, 0, 4, DefaultExtraBytes).map(_.length) == Seq(4, 4, 4, 4))
    assert(planCalls(disjoint, 100, 0, 16, 0).map(_.length) == Seq.fill(16)(1))
    assert(planCalls(disjoint, 0, 0, 16, 0) == Seq(disjoint))
    // Disjoint values share the value bytes, but a path under another one in the same call
    // copies them again.
    val big = 300L << 20
    assert(planCalls(Seq("$.a", "$.b", "$.c[0]"), 1000, big, 16, DefaultExtraBytes).length == 1)
    assert(planCalls(Seq("$.a", "$.a.b"), 1000, big, 16, DefaultExtraBytes) ==
      Seq(Seq("$.a"), Seq("$.a.b")))
    assert(planCalls(Seq("$.a", "$.a[0]", "$.b"), 1000, 1 << 20, 16, DefaultExtraBytes) ==
      Seq(Seq("$.a", "$.a[0]", "$.b")))
    // A shared name prefix is not a path prefix.
    assert(planCalls(Seq("$.a", "$.ab"), 1000, big, 16, DefaultExtraBytes).length == 1)
  }

  test("the default budget fits wide projections in one call at the default batch size") {
    import GpuVariantMultiExtraction.planCalls
    val wide = (0 until 64).map(i => s"$$.f$i")
    val batchSize = 1L << 30
    assert(planCalls(wide, 1L << 19, 1L << 28, 128, batchSize) == Seq(wide))
    assert(planCalls(wide, 4L << 20, 1L << 30, 128, batchSize).map(_.length) ==
      Seq(20, 20, 20, 4))
    assert(planCalls((0 until 200).map(i => s"$$.f$i"), 1000, 0, 128, batchSize)
      .map(_.length) == Seq(128, 72))
  }

  test("paths are ordered step by step so that siblings share a call") {
    import GpuVariantMultiExtraction.{orderPaths, planCalls}
    assert(orderPaths(Seq("$.b.x", "$.a", "$.c", "$.b.y", "$.a.z", "$.aZ", "$.a[0]")) ==
      Seq("$.a", "$.a.z", "$.a[0]", "$.aZ", "$.b.x", "$.b.y", "$.c"))
    val interleaved = Seq("$.a.x", "$.b.x", "$.a.y", "$.b.y", "$.a.z", "$.b.z")
    assert(planCalls(orderPaths(interleaved), 100, 0, 3, DefaultExtraBytes) ==
      Seq(Seq("$.a.x", "$.a.y", "$.a.z"), Seq("$.b.x", "$.b.y", "$.b.z")))
  }

  test("incremental call planning matches planning each call from scratch") {
    import GpuVariantMultiExtraction.planCalls
    def isPrefix(prefix: String, path: String): Boolean =
      path.length > prefix.length && path.startsWith(prefix) &&
        (path.charAt(prefix.length) == '.' || path.charAt(prefix.length) == '[')
    // The planner as first written, which recomputes a call's nesting for every path.
    def reference(paths: Seq[String], rows: Long, valueBytes: Long, maxPaths: Int,
        maxBytes: Long): Seq[Seq[String]] = {
      def extraBytes(call: Seq[String]): Long = {
        val nesting = call.map(p => call.count(isPrefix(_, p))).max
        13L * rows * (call.length - 1) + valueBytes * nesting
      }
      paths.foldLeft(Vector.empty[Vector[String]]) { (calls, path) =>
        calls.lastOption.map(_ :+ path) match {
          case Some(next) if next.length <= maxPaths && extraBytes(next) <= maxBytes =>
            calls.init :+ next
          case _ => calls :+ Vector(path)
        }
      }
    }
    val random = new scala.util.Random(42)
    val steps = Seq(".a", ".b", ".c", "[0]", "[1]")
    (0 until 200).foreach { _ =>
      val paths = Seq.fill(1 + random.nextInt(20)) {
        "$" + Seq.fill(1 + random.nextInt(4))(steps(random.nextInt(steps.length))).mkString
      }.distinct
      val rows = random.nextInt(1000).toLong
      val valueBytes = random.nextInt(100000).toLong
      val maxPaths = 1 + random.nextInt(8)
      val maxBytes = random.nextInt(400000).toLong
      withClue((paths, rows, valueBytes, maxPaths, maxBytes)) {
        assert(planCalls(paths, rows, valueBytes, maxPaths, maxBytes) ==
          reference(paths, rows, valueBytes, maxPaths, maxBytes))
      }
    }
  }

  test("fused calls are planned from the row count and the typed outputs") {
    import GpuVariantMultiExtraction.{planTypedCalls, typedBytesPerRow}
    def targets(n: Int, dtype: DType) =
      (0 until n).map(i => GpuVariantExtraction.TypedTarget(s"$$.f$i", dtype, false))
    assert(typedBytesPerRow(DType.INT64) == 17)
    assert(typedBytesPerRow(DType.BOOL8) == 10)
    // A string's output is its offset; its characters are within the value bytes.
    assert(typedBytesPerRow(DType.STRING) == 13)
    val batchSize = 1L << 30
    // 64 bigint fields fit in one call at the 524,288-row batches of the wide benchmark; at 4M
    // rows each further path costs about 72 MB, so 14 fit beside the first.
    val wide = targets(64, DType.INT64)
    assert(planTypedCalls(wide, 1L << 19, 128, batchSize) == Seq(wide))
    assert(planTypedCalls(wide, 4L << 20, 128, batchSize).map(_.length) ==
      Seq(15, 15, 15, 15, 4))
    assert(planTypedCalls(targets(200, DType.INT8), 1000, 128, batchSize).map(_.length) ==
      Seq(128, 72))
    // The first path of a call is free, so a zero budget makes one call per path.
    assert(planTypedCalls(targets(5, DType.STRING), 100, 16, 0).map(_.length) ==
      Seq.fill(5)(1))
    assert(planTypedCalls(targets(5, DType.STRING), 0, 16, 0).map(_.length) == Seq(5))
    // Exactly at the budget still fits: 2 further int paths of 100 rows need 2 * 1313 bytes.
    val ints = targets(3, DType.INT32)
    assert(planTypedCalls(ints, 100, 16, 2 * (100 * 13 + 13)) == Seq(ints))
    assert(planTypedCalls(ints, 100, 16, 2 * (100 * 13 + 13) - 1).map(_.length) == Seq(2, 1))
  }

  test("fused targets are ordered step by step, then by type") {
    import GpuVariantExtraction.TypedTarget
    val ordered = GpuVariantMultiExtraction.orderTargets(Seq(
      TypedTarget("$.b", DType.STRING, false), TypedTarget("$.a.x", DType.INT64, true),
      TypedTarget("$.b", DType.INT16, true), TypedTarget("$.a", DType.FLOAT64, false),
      TypedTarget("$.b", DType.INT64, true)))
    assert(ordered.map(t => (t.path, t.dtype)) == Seq("$.a" -> DType.FLOAT64,
      "$.a.x" -> DType.INT64, "$.b" -> DType.INT16, "$.b" -> DType.INT64, "$.b" -> DType.STRING))
  }

  private def withTypedExtraction[T](enabled: Boolean)(f: => T): T = {
    val previous = GpuVariantGet.typedExtractionCudfAvailableOverride
    GpuVariantGet.typedExtractionCudfAvailableOverride = Some(enabled)
    try f finally GpuVariantGet.typedExtractionCudfAvailableOverride = previous
  }

  // Whether decimal targets use the fused extraction (Spark decimal precisions), when the fused
  // extraction is used at all.
  private def withTypedDecimal[T](enabled: Boolean)(f: => T): T = {
    val previous = GpuVariantGet.typedDecimalCudfAvailableOverride
    GpuVariantGet.typedDecimalCudfAvailableOverride = Some(enabled)
    try f finally GpuVariantGet.typedDecimalCudfAvailableOverride = previous
  }

  test("the cuDF on the test classpath has the fused extraction") {
    // Otherwise the fused tests below would compare the raw path with itself.
    assert(GpuVariantExtraction.hasTypedExtractionApis(
      name => Class.forName(name, false, getClass.getClassLoader)))
    assert(GpuVariantGet.isVariantTypedExtractionCudfAvailable)
  }

  test("fused and raw extractions give the same values and send the same fields to the CPU") {
    // Unknown primitives under a path step, at a leaf, and under a SQL-null parent; a
    // malformed row; and the clean and heterogeneous rows above.
    val unknown = Seq(Some(obj("a" -> obj("b" -> int8(2)), "p" -> unknownPrimitive(17, 8))),
      Some(obj("a" -> unknownPrimitive(19, 8), "b" -> int8(1), "s" -> unknownPrimitive(18, 8))),
      None)
    val unknownFields = Seq(Field("$.a.b", IntegerType), Field("$.p.x", LongType),
      Field("$.s", StringType), Field("$.b", ByteType), Field("$.p", IntegerType),
      Field("$.a.c", StringType), Field("$.missing.x", DoubleType))
    val cases = Seq(
      "rows" -> (rows, fields),
      "unknown types" -> (unknown, unknownFields),
      "unknown types beside the rows" -> (rows ++ unknown, fields ++ unknownFields),
      "overflow" -> (Seq(Some(obj("b" -> int16(300))), Some(obj("b" -> int8(-3)))),
        Seq(Field("$.b", ByteType), Field("$.b", ShortType))),
      "all SQL-null parents" -> (Seq(None, None), fields),
      "empty batch" -> (Seq.empty[Option[Array[Byte]]], fields))
    cases.foreach { case (name, (input, fs)) =>
      withClue(name) {
        // Decimals keep the raw route in both runs: the fused decimal decode covers missing
        // paths, which the raw route sends to the CPU (see the decimal test below).
        def run(typed: Boolean): (Seq[Seq[Any]], Seq[Seq[Int]]) =
          withTypedDecimal(false)(withTypedExtraction(typed) {
            val cpuCalls = mutable.ArrayBuffer[Seq[Int]]()
            val values = evaluateWithHook(input, fs)(cpuCalls += _)
            (values, cpuCalls.toSeq)
          })
        val (fusedValues, fusedCpu) = run(typed = true)
        val (rawValues, rawCpu) = run(typed = false)
        assert(fusedCpu == rawCpu)
        assert(fusedValues == rawValues)
        // Fields that stayed on the GPU match Spark.
        fs.indices.filterNot(fusedCpu.flatten.contains).foreach { i =>
          withClue(fs(i))(assert(fusedValues(i) == sparkValues(input, fs(i))))
        }
      }
    }
    // A field with a step through an unknown primitive, or with one at its leaf, falls back;
    // the missing paths of the others stay on the GPU.
    val cpu = withTypedExtraction(true) {
      val calls = mutable.ArrayBuffer[Seq[Int]]()
      evaluateWithHook(unknown, unknownFields)(calls += _)
      calls.toSeq
    }
    assert(cpu == Seq(Seq(0, 1, 2, 4, 5)))
  }

  test("without the fused API every field goes through the raw extraction") {
    val fs = Seq(Field("$.a.b", IntegerType), Field("$.s", StringType),
      Field("$.n", DecimalType(10, 2)), Field("$.y", BooleanType))
    def routes(typed: Boolean, decimal: Boolean = true): (Seq[String], Seq[String]) =
      withTypedDecimal(decimal)(withTypedExtraction(typed) {
        val raw = mutable.ArrayBuffer[String]()
        val fused = mutable.ArrayBuffer[String]()
        evaluateWithHook(rows, fs, (extraction, dt) => {
          raw += extraction.path
          GpuVariantGet.decodeVariantField(extraction, dt)
        }, extraction => {
          fused += extraction.path
          GpuVariantGet.decodeTypedField(extraction)
        })(_ => ())
        (raw.toSeq, fused.toSeq)
      })
    // Decimals take the fused extraction when cuDF decodes Spark decimals; otherwise they keep
    // the raw extraction, whose checks read the encoded precision and scale.
    assert(routes(typed = true) == (Seq.empty, Seq("$.a.b", "$.n", "$.s", "$.y")))
    assert(routes(typed = true, decimal = false) == (Seq("$.n"), Seq("$.a.b", "$.s", "$.y")))
    assert(routes(typed = false) == (Seq("$.a.b", "$.n", "$.s", "$.y"), Seq.empty))
    // The single expression takes the same routes, with the same results.
    fs.foreach { field =>
      withClue(field) {
        val results = Seq(true, false).map { typed =>
          withTypedExtraction(typed) {
            withBatch(rows) { batch =>
              withResource(field.gpu(inputRef).columnarEval(batch)) { col =>
                hostValues(col.getBase, field.dataType)
              }
            }
          }
        }
        assert(results.head == results(1))
        assert(results.head == sparkValues(rows, field))
      }
    }
  }

  test("one fused call serves every field with the same path and type") {
    val seen = mutable.ArrayBuffer[GpuVariantExtraction.TypedExtraction]()
    val fs = Seq(Field("$.b", LongType), Field("$.s", StringType), Field("$.b", ShortType),
      Field("$.b", LongType), Field("$.b", StringType))
    withTypedExtraction(true) {
      evaluateWithHook(rows, fs, decodeTyped = extraction => {
        seen += extraction
        GpuVariantGet.decodeTypedField(extraction)
      })(_ => ())
    }
    // Ordered by path, then type; the repeated $.b bigint is extracted once for both fields.
    assert(seen.map(e => (e.path, e.target.dtype)) == Seq("$.b" -> DType.INT16,
      "$.b" -> DType.INT64, "$.b" -> DType.INT64, "$.b" -> DType.STRING, "$.s" -> DType.STRING))
    assert(seen(1) eq seen(2))
    assert(seen.map(_.checks).distinct.length == 1)
  }

  test("fused fields consult only the input checks, once per batch, and no prefix probe") {
    // The same fields as the raw test below: every one has missing rows, and $[0] needs the
    // metadata header check. The decimal shares the batch's checks through the fused route.
    val checks = mutable.Set[GpuVariantExtraction.BatchChecks]()
    val fs = Seq(Field("$.a.b", IntegerType), Field("$.a.c", StringType),
      Field("$[0]", IntegerType), Field("$.x.y", IntegerType), Field("$.a.b", LongType),
      Field("$.n", DecimalType(10, 2)))
    withTypedExtraction(true) {
      evaluateWithHook(rows, fs, (extraction, dt) => {
        checks += extraction.checks
        GpuVariantGet.decodeVariantField(extraction, dt)
      }, extraction => {
        checks += extraction.checks
        GpuVariantGet.decodeTypedField(extraction)
      })(_ => ())
    }
    assert(checks.size == 1)
    val shared = checks.head
    assert(shared.sizeCheckRuns == 1)
    assert(shared.headerCheckRuns == 1)
    assert(shared.rootCheckRuns == 0)
    assert(shared.prefixesResolved == 0)
  }

  test("all SQL-null parents, an empty batch and a sliced input stay equivalent") {
    assertMatchesSpark(Seq(None, None), fields, multi(fields))
    assertMatchesSpark(Seq.empty, fields, multi(fields))
    // A borrowed view with a nonzero offset is normalized once for every field: every
    // extraction shares the checks built over that one normalized view.
    withResource(variantColumn(rows)) { variant =>
      withResource(variant.splitAsViews(2)) { views =>
        val tail = rows.drop(2)
        val checks = mutable.Set[GpuVariantExtraction.BatchChecks]()
        var cpuCalls = 0
        withResource(GpuVariantMultiExtraction.evaluate(views(1),
            fields.map(f => (f.path, f.dataType)), 16, DefaultExtraBytes, (extraction, dt) => {
              checks += extraction.checks
              GpuVariantGet.decodeVariantField(extraction, dt)
            }, extraction => {
              checks += extraction.checks
              GpuVariantGet.decodeTypedField(extraction)
            }) { slots =>
          cpuCalls += 1
          // The CPU sees the same slice.
          val slice = new GpuColumnVector(VariantType, views(1).copyToColumnVector())
          withResource(new ColumnarBatch(Array(slice), tail.length)) { batch =>
            withResource(multi(slots.map(fields)).columnarEval(batch))(_.getBase.incRefCount())
          }
        }) { result =>
          assert(checks.size == 1)
          assert(cpuCalls == 1)
          fields.zipWithIndex.foreach { case (field, i) =>
            withClue(field) {
              withResource(result.getChildColumnView(i)) { child =>
                assert(hostValues(child, field.dataType) == sparkValues(tail, field))
              }
            }
          }
        }
      }
    }
  }

  private def evaluateWithHook(
      input: Seq[Option[Array[Byte]]],
      fs: Seq[Field],
      decode: (GpuVariantExtraction.Extraction, DataType) => Option[ColumnVector] =
        GpuVariantGet.decodeVariantField,
      decodeTyped: GpuVariantExtraction.TypedExtraction => Option[ColumnVector] =
        GpuVariantGet.decodeTypedField,
      variantMetadata: Array[Byte] = metadata)(
      onCpu: Seq[Int] => Unit): Seq[Seq[Any]] = {
    withResource(variantColumn(input, variantMetadata = variantMetadata)) { variant =>
      withResource(GpuVariantMultiExtraction.evaluate(variant,
          fs.map(f => (f.path, f.dataType)), 16, DefaultExtraBytes, decode,
          decodeTyped) { slots =>
        onCpu(slots)
        val children = slots.map { i =>
          withResource(GpuScalar.from(null, fs(i).dataType)) { s =>
            ColumnVector.fromScalar(s, input.length)
          }
        }
        withResource(children)(c => ColumnVector.makeStruct(input.length, c: _*))
      }) { result =>
        fs.indices.map { i =>
          withResource(result.getChildColumnView(i))(hostValues(_, fs(i).dataType))
        }
      }
    }
  }

  test("only the fields that need Spark's semantics go to the CPU, in one call") {
    val clean = Seq(Field("$.a.b", IntegerType), Field("$.s", StringType),
      Field("$.y", BooleanType))
    def cpuCalls(fs: Seq[Field]): Seq[Seq[Int]] = {
      val calls = mutable.ArrayBuffer[Seq[Int]]()
      val values = evaluateWithHook(rows, fs)(calls += _)
      fs.indices.filterNot(calls.flatten.contains).foreach { i =>
        withClue(fs(i))(assert(values(i) == sparkValues(rows, fs(i))))
      }
      calls.toSeq
    }
    assert(cpuCalls(clean).isEmpty)
    // A heterogeneous field falls back alone.
    assert(cpuCalls(clean :+ Field("$.h", IntegerType)) == Seq(Seq(3)))
    // A decimal with missing rows stays on the GPU; with a cuDF that lacks the fused decimal
    // decode, it falls back alone, while missing rows keep the others on the GPU.
    assert(cpuCalls(Field("$.n", DecimalType(10, 2)) +: clean).isEmpty)
    withTypedDecimal(false) {
      assert(cpuCalls(Field("$.n", DecimalType(10, 2)) +: clean) == Seq(Seq(0)))
    }
    // Two uncovered fields share one call, and so does a group where every field falls back.
    assert(cpuCalls(Seq(Field("$.h", IntegerType), Field("$.a.b", IntegerType),
      Field("$.b", StringType))) == Seq(Seq(0, 2)))
    assert(cpuCalls(Seq(Field("$.h", IntegerType), Field("$.b", StringType))) ==
      Seq(Seq(0, 1)))
  }

  test("one raw extraction serves every field with the same path") {
    val seen = mutable.ArrayBuffer[(GpuVariantExtraction.Extraction, String)]()
    val fs = Seq(Field("$.b", LongType), Field("$.s", StringType), Field("$.b", ShortType),
      Field("$.b", StringType))
    withTypedExtraction(false) {
      evaluateWithHook(rows, fs, (extraction, dt) => {
        seen += extraction -> extraction.path
        GpuVariantGet.decodeVariantField(extraction, dt)
      })(_ => ())
    }
    assert(seen.map(_._2) == Seq("$.b", "$.b", "$.b", "$.s"))
    assert(seen.take(3).forall(_._1 eq seen.head._1))
    assert(!(seen(3)._1 eq seen.head._1))
  }

  test("no extraction is open while the CPU fallback runs") {
    Seq(true, false).foreach { typed =>
      withClue(s"typed=$typed") {
        val held = mutable.ArrayBuffer[ColumnVector]()
        var calls = 0
        withTypedExtraction(typed) {
          evaluateWithHook(rows, fields, (extraction, dt) => {
            held += extraction.getValue
            held += extraction.getStatus
            GpuVariantGet.decodeVariantField(extraction, dt)
          }, extraction => {
            // A covered field keeps its own reference to the value, which the struct owns.
            val decoded = GpuVariantGet.decodeTypedField(extraction)
            if (decoded.isEmpty) held += extraction.getValue
            decoded
          }) { _ =>
            calls += 1
            assert(held.nonEmpty)
            held.foreach(column => assert(column.getRefCount == 0))
          }
        }
        assert(calls == 1)
      }
    }
  }

  test("raw extraction checks run once per batch and shared prefixes are resolved once") {
    val checks = mutable.Set[GpuVariantExtraction.BatchChecks]()
    // Every field has missing rows, so each one consults the size, root and prefix checks;
    // $[0] also needs the metadata header check.
    val fs = Seq(Field("$.a.b", IntegerType), Field("$.a.c", StringType),
      Field("$[0]", IntegerType), Field("$.x.y", IntegerType), Field("$.a.b", LongType))
    val values = withTypedExtraction(false) {
      evaluateWithHook(rows, fs, (extraction, dt) => {
        checks += extraction.checks
        GpuVariantGet.decodeVariantField(extraction, dt)
      })(slots => fail(s"unexpected CPU fallback for $slots"))
    }
    fs.indices.foreach(i => withClue(fs(i))(assert(values(i) == sparkValues(rows, fs(i)))))
    assert(checks.size == 1)
    val shared = checks.head
    assert(shared.sizeCheckRuns == 1)
    assert(shared.headerCheckRuns == 1)
    assert(shared.rootCheckRuns == 1)
    // $.a for both $.a fields, and $.x.
    assert(shared.prefixesResolved == 2)
  }

  test("prefix checks are resolved once per batch and stop at a known answer") {
    def primitive17 = unknownPrimitive(17, 8)
    withResource(variantColumn(Seq(Some(obj("p" -> obj("a" -> obj()))), Some(obj())))) {
      variant =>
        val seen = mutable.ArrayBuffer[GpuVariantExtraction.BatchChecks]()
        GpuVariantExtraction.withRawExtractions(variant, Seq("$.p.a.b.c", "$.p.a.x"), 16) {
          extraction =>
            seen += extraction.checks
            assert(!extraction.hasUnrecognizedPrimitiveStep(Seq(17)))
        }
        // $.p, $.p.a and $.p.a.b; the second path finds $.p and $.p.a in the memo.
        assert(seen.head eq seen.last)
        assert(seen.head.prefixesResolved == 3)
    }
    withResource(variantColumn(Seq(Some(obj("p" -> obj("a" -> primitive17))), Some(obj())))) {
      variant =>
        val seen = mutable.ArrayBuffer[GpuVariantExtraction.BatchChecks]()
        GpuVariantExtraction.withRawExtractions(variant, Seq("$.p.a.b.c", "$.p.a.x"), 16) {
          extraction =>
            seen += extraction.checks
            assert(extraction.hasUnrecognizedPrimitiveStep(Seq(17)))
        }
        // $.p, then $.p.a settles it; the second path finds $.p.a in the memo.
        assert(seen.head.prefixesResolved == 2)
    }
    // The first prefix that settles the answer stops the check, as the single extraction
    // always has.
    withResource(variantColumn(Seq(Some(obj("p" -> primitive17))))) { variant =>
      GpuVariantExtraction.withRawExtractions(variant, Seq("$.p.a.b"), 1) { extraction =>
        assert(extraction.hasUnrecognizedPrimitiveStep(Seq(17)))
        assert(extraction.checks.prefixesResolved == 1)
      }
    }
  }

  test("malformed rows raise Spark's error, and the first failing row decides which") {
    // Row 1 fails only $.b.x and row 2 only $.a.x. Spark evaluates row by row, so the
    // projection ($.a.x, $.b.x) raises row 1's error, for type ID 17. Evaluated one field at a
    // time, $.a.x would raise row 2's error first, for type ID 18.
    val input = Seq(Some(obj("a" -> obj(), "b" -> obj())),
      Some(obj("a" -> obj(), "b" -> unknownPrimitive(17, 8))),
      Some(obj("a" -> unknownPrimitive(18, 8), "b" -> obj())))
    val fs = Seq(Field("$.a.x", IntegerType), Field("$.b.x", IntegerType))
    val cpuError = intercept[Exception] {
      input.foreach(row => fs.foreach(f => sparkValues(Seq(row), f)))
    }
    assert(cpuError.getMessage.contains("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT"))
    withBatch(input) { batch =>
      val combinedError = intercept[Exception](multi(fs).columnarEval(batch).close())
      assert(combinedError.getMessage == cpuError.getMessage)
    }
    // An empty value fails Spark's constructor for every field.
    val malformed = Seq(rows.head, Some(Array.emptyByteArray))
    withBatch(malformed) { batch =>
      val error = intercept[Exception](multi(fields).columnarEval(batch).close())
      assert(error.getMessage.contains("MALFORMED_VARIANT"))
    }
    // Under a SQL-null parent the same bytes are hidden.
    assertMatchesSpark(Seq(rows.head, None), fields, multi(fields),
      hidden = Array.emptyByteArray)
  }

  test("object fields are looked up as Spark does, and only malformed lookups go to the CPU") {
    // The customer probe layouts of NVIDIA/cudf-spark#25454: two INT8 fields, 7 and 8, with the
    // given field ids, over the dictionary "aa", "id". Spark scans small objects slot by slot and
    // takes the first match, so an id outside the dictionary is malformed only for the keys
    // read after it, and unsorted ids find their key.
    val aaId = Array[Byte](1, 2, 0, 2, 4, 'a'.toByte, 'a'.toByte, 'i'.toByte, 'd'.toByte)
    def twoFields(first: Int, second: Int): Option[Array[Byte]] =
      Some(Array[Byte](2, 2, first.toByte, second.toByte, 0, 2, 4, 12, 7, 12, 8))
    val fs = Seq(Field("$.aa", LongType), Field("$.id", LongType), Field("$.z", LongType),
      Field("$.id", IntegerType))
    Seq(
      ("unsorted ids", Seq(twoFields(1, 0), None, twoFields(0, 1)), Seq.empty[Int]),
      ("invalid first id", Seq(twoFields(127, 1)), Seq(0, 1, 2, 3)),
      ("invalid id after the match of $.aa", Seq(twoFields(0, 127)), Seq(1, 2, 3)),
      ("one malformed row", Seq(twoFields(0, 1), twoFields(1, 0), twoFields(0, 127)),
        Seq(1, 2, 3))
    ).foreach { case (name, input, expectedCpu) =>
      withClue(name) {
        Seq(true, false).foreach { typed =>
          withClue(s"fused=$typed") {
            val cpuCalls = mutable.ArrayBuffer[Seq[Int]]()
            val values = withTypedExtraction(typed) {
              evaluateWithHook(input, fs, variantMetadata = aaId)(cpuCalls += _)
            }
            assert(cpuCalls.toSeq == Seq(expectedCpu).filter(_.nonEmpty))
            fs.indices.filterNot(expectedCpu.contains).foreach { i =>
              withClue(fs(i))(assert(values(i) == sparkValues(input, fs(i), aaId)))
            }
          }
        }
        if (expectedCpu.isEmpty) {
          assertMatchesSpark(input, fs, multi(fs), variantMetadata = aaId)
        } else {
          // The CPU raises Spark's error for the combined projection.
          withBatch(input, variantMetadata = aaId) { batch =>
            val error = intercept[Exception](multi(fs).columnarEval(batch).close())
            assert(error.getMessage.contains("MALFORMED_VARIANT"))
          }
        }
      }
    }
    assert(sparkValues(Seq(twoFields(0, 127)), fs.head, aaId) == Seq(7L))
  }

  test("bridges are cached per set of fallen-back fields, up to a limit") {
    val expression = multi((0 until 5).map(i => Field(s"$$.f$i", IntegerType)))
    val first = expression.bridgeFor(Seq(0))
    assert(expression.bridgeFor(Seq(0)) eq first)
    assert(!(expression.bridgeFor(Seq(0, 1)) eq first))
    assert(expression.cachedBridgeCount == 2)
    val subsets = (1 until 32).map(mask => (0 until 5).filter(i => (mask & (1 << i)) != 0))
    subsets.foreach(expression.bridgeFor)
    assert(expression.cachedBridgeCount == GpuMultiVariantGet.MaxCachedBridges)
    // Past the limit a bridge is built for each use and not kept.
    val uncached = subsets.last
    assert(!(expression.bridgeFor(uncached) eq expression.bridgeFor(uncached)))
    assert(expression.bridgeFor(Seq(0)) eq first)
    assert(expression.bridgeFor(Seq(0, 1)).cpuExpression.dataType ==
      StructType(Seq(0, 1).map(i => StructField(s"_mvg_$i", IntegerType))))
  }

  test("bridges receive the metrics") {
    val processing = new LocalGpuMetric
    val waiting = new LocalGpuMetric
    val expression = multi(Seq(Field("$.h", IntegerType), Field("$.a.b", IntegerType)))
    expression.injectMetrics(Map(GpuMetric.CPU_BRIDGE_PROCESSING_TIME -> processing,
      GpuMetric.CPU_BRIDGE_WAIT_TIME -> waiting))
    withBatch(rows.take(1)) { batch =>
      withResource(expression.columnarEval(batch))(_ => ())
    }
    assert(processing.value == 0 && waiting.value == 0)
    withBatch(rows) { batch =>
      withResource(expression.columnarEval(batch))(_ => ())
    }
    assert(processing.value > 0 && waiting.value > 0)
  }

  // A STRING column with no characters has no data buffer.
  private def dataAddress(column: ColumnView): Long =
    Option(column.getData).map(_.getAddress).getOrElse(0L)

  test("each field is handed to its consumer without a copy") {
    val expression = multi(fields)
    val structRef = GpuBoundReference(0, expression.dataType, nullable = false)(
      NamedExpression.newExprId, "s")
    withBatch(rows) { batch =>
      val struct = expression.columnarEval(batch)
      val consumed = withResource(struct) { _ =>
        assert(GpuVariantStructColumns.isShared(struct.getBase))
        withResource(new ColumnarBatch(Array(struct.incRefCount()), rows.length)) { structs =>
          fields.indices.map { i =>
            val field = GpuMultiVariantGetField(structRef, i).columnarEval(structs)
            withResource(struct.getBase.getChildColumnView(i)) { child =>
              assert(dataAddress(field.getBase) == dataAddress(child), fields(i))
              assert(field.getBase.getNullCount == child.getNullCount, fields(i))
            }
            // Held by the struct and by the consumer.
            assert(field.getBase.getRefCount == 2, fields(i))
            field
          }
        }
      }
      // The struct is closed, and each field now has only its consumer.
      withResource(consumed) { _ =>
        consumed.zip(fields).foreach { case (field, f) =>
          withClue(f) {
            assert(field.getBase.getRefCount == 1)
            assert(field.dataType == f.dataType)
            assert(hostValues(field.getBase, f.dataType) == sparkValues(rows, f))
          }
        }
      }
    }
  }

  test("a struct that combining did not build is copied from") {
    val values = Seq[java.lang.Long](1L, null, 3L)
    withResource(ColumnVector.fromBoxedLongs(values: _*)) { child =>
      withResource(ColumnVector.makeStruct(3, child)) { struct =>
        assert(!GpuVariantStructColumns.isShared(struct))
        withResource(GpuVariantStructColumns.field(struct, 0)) { field =>
          withResource(struct.getChildColumnView(0)) { view =>
            assert(dataAddress(field) != dataAddress(view))
          }
          assert(hostValues(field, LongType) == Seq(1L, null, 3L))
        }
      }
    }
  }

  test("the children of a combined struct are released with it") {
    val children = Array(ColumnVector.fromBoxedInts(Integer.valueOf(1), null),
      ColumnVector.fromStrings("a", null))
    val struct = GpuVariantStructColumns.make(2, children.map(_.incRefCount()))
    val borrowed = withResource(struct) { _ =>
      assert(struct.getNullCount == 0)
      assert(struct.getNumChildren == 2)
      children.foreach(c => assert(c.getRefCount == 2))
      GpuVariantStructColumns.field(struct, 1)
    }
    children.foreach(_.close())
    assert(children(0).getRefCount == 0)
    withResource(borrowed) { b =>
      assert(b.getRefCount == 1)
      assert(hostValues(b, StringType) == Seq("a", null))
    }
    assert(children(1).getRefCount == 0)
  }

  // Grouping, through the same entry point the tiered projection uses.

  private val v = AttributeReference("v", VariantType)()
  private val w = AttributeReference("w", VariantType)()

  private def combine(exprs: Seq[Expression], conf: SQLConf = new SQLConf): Seq[Expression] =
    GpuEquivalentExpressions.replaceMultiExpressions(exprs, conf)

  private def multis(exprs: Seq[Expression]): Seq[GpuMultiVariantGet] = {
    val found = exprs.flatMap(_.collect { case m: GpuMultiVariantGet => m })
    found.foldLeft(List.empty[GpuMultiVariantGet]) { (acc, m) =>
      if (acc.exists(_ eq m)) acc else acc :+ m
    }
  }

  private def onlyMulti(exprs: Seq[Expression]): GpuMultiVariantGet = {
    val found = multis(exprs)
    assert(found.length == 1, s"expected one combined expression in $exprs")
    found.head
  }

  private def slotOf(e: Expression): (GpuMultiVariantGet, Int) = e match {
    case GpuMultiVariantGetField(m: GpuMultiVariantGet, ordinal) => (m, ordinal)
    case other => fail(s"not combined: $other")
  }

  test("extractions over the same input combine into one expression") {
    val a = Field("$.a", IntegerType).gpu(v)
    val b = Field("$.b.c", StringType).gpu(v)
    val decimal = Field("$.a", DecimalType(10, 2)).gpu(v)
    val result = combine(Seq(a, b, decimal))
    val m = onlyMulti(result)
    assert(m.fields.map(f => (f.path, f.dataType)).toSet ==
      Set(("$.a", IntegerType), ("$.b.c", StringType), ("$.a", DecimalType(10, 2))))
    assert(result.map(slotOf).map(_._2).toSet == Set(0, 1, 2))
    result.zip(Seq(a, b, decimal)).foreach { case (replaced, original) =>
      val (owner, slot) = slotOf(replaced)
      assert(owner eq m)
      assert(m.fields(slot).path == original.path)
      assert(replaced.dataType == original.dataType)
      assert(replaced.nullable)
    }
    // Binding the same expressions again, as a re-executed plan does, combines them again.
    val again = onlyMulti(combine(Seq(a, b, decimal)))
    assert(!(again eq m))
    assert(again.fields == m.fields)
    assert(onlyMulti(combine(Seq(a, b))).fields.length == 2)
  }

  test("identical extractions share a slot and different inputs stay apart") {
    val a = Field("$.a", IntegerType)
    val result = combine(Seq(a.gpu(v), Field("$.b", LongType).gpu(v), a.gpu(v)))
    assert(multis(result).length == 1)
    assert(multis(result).head.fields.length == 2)
    assert(slotOf(result.head) == slotOf(result(2)))

    val apart = Seq(a.gpu(v), a.gpu(w))
    assert(combine(apart) == apart)
    val two = combine(Seq(a.gpu(v), Field("$.b", LongType).gpu(v), a.gpu(w),
      Field("$.c", StringType).gpu(w)))
    assert(multis(two).length == 2)
    assert(multis(two).map(_.child).toSet == Set(v, w))
  }

  test("calls default to 128 paths and to the target batch size in extra bytes") {
    val exprs = Seq(Field("$.a", IntegerType).gpu(v), Field("$.b", StringType).gpu(v))
    def limits(settings: (String, String)*): (Int, Long) = {
      val conf = new SQLConf
      settings.foreach { case (k, value) => conf.setConfString(k, value) }
      SQLConf.withExistingConf(conf) {
        val m = onlyMulti(combine(exprs, conf))
        (m.maxPathsPerCall, m.maxExtraBytesPerCall)
      }
    }
    assert(limits() == (128, 1L << 30))
    assert(limits(RapidsConf.GPU_BATCH_SIZE_BYTES.key -> "512m") == (128, 512L << 20))
    assert(limits(RapidsConf.GPU_BATCH_SIZE_BYTES.key -> "512m",
      RapidsConf.VARIANT_MULTI_FIELD_MAX_EXTRA_BYTES_PER_CALL.key -> "1000",
      RapidsConf.VARIANT_MULTI_FIELD_MAX_PATHS_PER_CALL.key -> "7") == (7, 1000L))
  }

  test("a single extraction is not combined") {
    val single = Seq(Field("$.a", IntegerType).gpu(v))
    assert(combine(single) == single)
  }

  test("extractions only inside conditional branches are not combined") {
    val p = Field("$.p", IntegerType).gpu(v)
    val t = Field("$.t", IntegerType).gpu(v)
    val f = Field("$.f", IntegerType).gpu(v)
    val q = Field("$.q", IntegerType).gpu(v)

    def assertOnlyPredicateAndTopLevel(conditional: Expression): Unit = {
      withClue(conditional.getClass.getSimpleName) {
        val result = combine(Seq(conditional, q))
        val m = onlyMulti(result)
        assert(m.fields.map(_.path).toSet == Set("$.p", "$.q"))
        val remaining = result.head.collect { case g: GpuVariantGet => g.path }
        assert(remaining.toSet == Set("$.t", "$.f"))
      }
    }
    assertOnlyPredicateAndTopLevel(GpuIf(GpuIsNull(p), t, f))
    assertOnlyPredicateAndTopLevel(GpuCaseWhen(Seq((GpuIsNull(p), t)), Some(f)))
    assertOnlyPredicateAndTopLevel(GpuCoalesce(Seq(p, t, f)))
    // AND and OR evaluate their right side only on the rows the left side leaves open.
    Seq[(Expression, Expression) => Expression](GpuAnd(_, _), GpuOr(_, _)).foreach { op =>
      val result = combine(Seq(op(GpuIsNull(p), GpuIsNull(t)), q))
      val m = onlyMulti(result)
      assert(m.fields.map(_.path).toSet == Set("$.p", "$.q"))
      assert(result.head.collect { case g: GpuVariantGet => g.path } == Seq("$.t"))
    }

    // An extraction that also runs unconditionally is combined everywhere it appears.
    val result = combine(Seq(GpuIf(GpuIsNull(p), t, f), t))
    val m = onlyMulti(result)
    assert(m.fields.map(_.path).toSet == Set("$.p", "$.t"))
    assert(result.head.collect { case g: GpuVariantGet => g.path } == Seq("$.f"))
  }

  test("the kill switch and a missing multi-path API leave the expressions unchanged") {
    val exprs = Seq(Field("$.a", IntegerType).gpu(v), Field("$.b", StringType).gpu(v))
    val off = new SQLConf
    off.setConfString(RapidsConf.ENABLE_COMBINED_EXPR_PREFIX + "GpuVariantGet", "false")
    assert(combine(exprs, off) == exprs)
    GpuVariantGet.multiFieldCudfAvailableOverride = Some(false)
    try {
      assert(combine(exprs) == exprs)
    } finally {
      GpuVariantGet.multiFieldCudfAvailableOverride = None
    }
    assert(multis(combine(exprs)).length == 1)
  }

  test("tiered projections with combining on and off give the same results") {
    val exprs = fields.zipWithIndex.map { case (field, i) =>
      GpuAlias(field.gpu(v), s"f$i")()
    }
    def project(enabled: Boolean): Seq[Seq[Any]] = {
      val conf = new SQLConf
      conf.setConfString(RapidsConf.ENABLE_COMBINED_EXPR_PREFIX + "GpuVariantGet",
        enabled.toString)
      val tiered = GpuBindReferences.bindGpuReferencesTieredNoMetrics(exprs, AttributeSeq(Seq(v)),
        conf)
      val combined = tiered.exprTiers.flatten.flatMap(_.collect {
        case m: GpuMultiVariantGet => m
      })
      assert(combined.nonEmpty == enabled)
      val consumers = tiered.exprTiers.flatten.flatMap(_.collect {
        case f: GpuMultiVariantGetField => f
      })
      assert(consumers.length == (if (enabled) fields.length else 0))
      withBatch(rows) { batch =>
        withResource(tiered.project(batch)) { out =>
          fields.indices.map { i =>
            hostValues(out.column(i).asInstanceOf[GpuColumnVector].getBase, fields(i).dataType)
          }
        }
      }
    }
    val expected = fields.map(sparkValues(rows, _))
    assert(project(enabled = true) == expected)
    assert(project(enabled = false) == expected)
  }

  // COALESCE. Spark runs a child after the first only on the rows that every earlier child
  // leaves null, so an extraction there must not fail on a row that Spark never gives it.

  /** A batch of a Variant column followed by string columns. */
  private def withStringsBatch[T](
      input: Seq[Option[Array[Byte]]],
      strings: Seq[String]*)(f: ColumnarBatch => T): T = {
    val columns = closeOnExcept(new GpuColumnVector(VariantType, variantColumn(input))) {
      variant =>
        variant +: strings.map { values =>
          assert(values.length == input.length)
          new GpuColumnVector(StringType, ColumnVector.fromStrings(values: _*))
        }
    }
    withResource(new ColumnarBatch(columns.toArray, input.length))(f)
  }

  private def stringRef(ordinal: Int): GpuBoundReference =
    GpuBoundReference(ordinal, StringType, nullable = true)(NamedExpression.newExprId,
      s"s$ordinal")

  private def cpuString(ordinal: Int): BoundReference =
    BoundReference(ordinal, StringType, nullable = true)

  /** Spark's result for each row, or the message of the first error Spark raises. */
  private def sparkRows(
      input: Seq[Option[Array[Byte]]],
      strings: Seq[Seq[String]],
      exprs: Seq[Expression]): Either[String, Seq[Seq[Any]]] = {
    try {
      Right(input.indices.map { i =>
        val row = InternalRow.fromSeq(input(i).map(new VariantVal(_, metadata)).orNull +:
          strings.map(c => Option(c(i)).map(UTF8String.fromString).orNull))
        exprs.map(e => Option(e.eval(row)).map(_.toString).orNull)
      })
    } catch {
      case e: Exception => Left(e.getMessage)
    }
  }

  private def gpuRows(
      input: Seq[Option[Array[Byte]]],
      strings: Seq[Seq[String]],
      eval: ColumnarBatch => Seq[ColumnView]): Either[String, Seq[Seq[Any]]] = {
    withStringsBatch(input, strings: _*) { batch =>
      try {
        val columns = eval(batch).map { c =>
          withResource(c)(hostValues(_, StringType))
        }
        Right(input.indices.map(i => columns.map(_(i))))
      } catch {
        case e: Exception => Left(e.getMessage)
      }
    }
  }

  private val malformed = Some(Array.emptyByteArray)
  private val unknownAtH = unknownPrimitive(17, 8)

  test("COALESCE runs a later extraction only on the rows its head leaves null") {
    val s = Field("$.s", StringType)
    val gpu = GpuCoalesce(Seq(stringRef(1), s.gpu(inputRef)))
    val cpu = Coalesce(Seq(cpuString(1), s.cpu))
    def check(input: Seq[Option[Array[Byte]]], heads: Seq[String]): Unit = {
      val expected = sparkRows(input, Seq(heads), Seq(cpu))
      assert(gpuRows(input, Seq(heads), b => Seq(gpu.columnarEval(b).getBase)) == expected)
    }
    // Every head is set, so the malformed values are never read: Spark returns the heads.
    check(Seq(malformed, malformed), Seq("h0", "h1"))
    // Mixed heads: only rows 1, 3 and 4 are extracted.
    check(Seq(malformed, rows.head, malformed, None, Some(obj())),
      Seq("h0", null, "h2", null, null))
    // No head is set: every row is extracted.
    check(Seq(rows.head, rows(1), None), Seq(null, null, null))
    check(Seq.empty, Seq.empty)
    // A row that needs a malformed value raises Spark's error.
    val input = Seq(rows.head, malformed)
    val failing = sparkRows(input, Seq(Seq("h0", null)), Seq(cpu))
    assert(failing.left.exists(_.contains("MALFORMED_VARIANT")))
    assert(gpuRows(input, Seq(Seq("h0", null)), b => Seq(gpu.columnarEval(b).getBase)) ==
      failing)
  }

  test("COALESCE runs each later extraction only where all the children before it are null") {
    // $.h holds a primitive that Spark rejects when the path reaches it.
    val s = Field("$.s", StringType)
    val h = Field("$.h", StringType)
    val gpu = GpuCoalesce(Seq(stringRef(1), s.gpu(inputRef), h.gpu(inputRef)))
    val cpu = Coalesce(Seq(cpuString(1), s.cpu, h.cpu))
    def check(input: Seq[Option[Array[Byte]]], heads: Seq[String]): Unit = {
      val expected = sparkRows(input, Seq(heads), Seq(cpu))
      assert(gpuRows(input, Seq(heads), b => Seq(gpu.columnarEval(b).getBase)) == expected)
    }
    val input = Seq(Some(obj("s" -> str("x"), "h" -> unknownAtH)), Some(obj("h" -> str("y"))),
      malformed, Some(obj()), None)
    check(input, Seq(null, null, "h2", null, null))
    assert(sparkRows(input, Seq(Seq(null, null, "h2", null, null)), Seq(cpu)) ==
      Right(Seq(Seq("x"), Seq("y"), Seq("h2"), Seq(null), Seq(null))))
    val failing = input :+ Some(obj("h" -> unknownAtH))
    val heads = Seq(null, null, "h2", null, null, null)
    assert(sparkRows(failing, Seq(heads), Seq(cpu)).left.exists(
      _.contains("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT")))
    check(failing, heads)
  }

  /** Passes its child through and records the number of rows of each evaluation. */
  private case class RowCounting(child: Expression, canFail: Boolean)
      extends GpuUnaryExpression {
    val seen: mutable.ArrayBuffer[Long] = mutable.ArrayBuffer.empty[Long]
    override def dataType: DataType = child.dataType
    override def hasSideEffects: Boolean = canFail || super.hasSideEffects
    override protected def doColumnar(input: GpuColumnVector): ColumnVector = {
      seen.synchronized(seen += input.getRowCount)
      input.getBase.incRefCount()
    }
  }

  test("COALESCE evaluates every child on every row unless a later one can fail") {
    val heads = Seq("a", null, "c", null, null)
    val seconds = Seq(null, "b", null, null, "e")
    val input = heads.map(_ => Some(obj()))
    def run(children: Seq[Expression], expected: Seq[String]): Unit = {
      val result = gpuRows(input, Seq(heads, seconds),
        b => Seq(GpuCoalesce(children).columnarEval(b).getBase))
      assert(result == Right(expected.map(Seq(_))))
    }
    def z(canFail: Boolean) = RowCounting(GpuLiteral("z", StringType), canFail)

    // Nothing after the head can fail: one evaluation of every row, as before.
    val eager = z(canFail = false)
    run(Seq(stringRef(1), eager), Seq("a", "z", "c", "z", "z"))
    assert(eager.seen == Seq(5))
    // A head that can fail is always evaluated on every row and does not change that.
    val head = RowCounting(stringRef(1), canFail = true)
    val last = z(canFail = false)
    run(Seq(head, last), Seq("a", "z", "c", "z", "z"))
    assert(head.seen == Seq(5) && last.seen == Seq(5))

    // A later child that can fail sees only the rows the head leaves null.
    val lazyZ = z(canFail = true)
    run(Seq(stringRef(1), lazyZ), Seq("a", "z", "c", "z", "z"))
    assert(lazyZ.seen == Seq(3))
    // Each child sees only the rows that every child before it leaves null.
    val second = RowCounting(stringRef(2), canFail = true)
    val third = z(canFail = true)
    run(Seq(stringRef(1), second, third), Seq("a", "b", "c", "z", "e"))
    assert(second.seen == Seq(3) && third.seen == Seq(1))
    // Once nothing after a child can fail, the rest run together on the open rows.
    val secondOnly = RowCounting(stringRef(2), canFail = true)
    val thirdEager = z(canFail = false)
    run(Seq(stringRef(1), secondOnly, thirdEager), Seq("a", "b", "c", "z", "e"))
    assert(secondOnly.seen == Seq(3) && thirdEager.seen == Seq(3))

    // A head without nulls decides every row, and a head of only nulls leaves every row open.
    val unused = z(canFail = true)
    assert(gpuRows(input, Seq(Seq("1", "2", "3", "4", "5")),
      b => Seq(GpuCoalesce(Seq(stringRef(1), unused)).columnarEval(b).getBase)) ==
      Right(Seq("1", "2", "3", "4", "5").map(Seq(_))))
    assert(unused.seen.isEmpty)
    val all = z(canFail = true)
    assert(gpuRows(input, Seq(heads.map(_ => null)),
      b => Seq(GpuCoalesce(Seq(stringRef(1), all)).columnarEval(b).getBase)) ==
      Right(heads.map(_ => Seq("z"))))
    assert(all.seen == Seq(5))
    val empty = z(canFail = true)
    assert(gpuRows(Seq.empty, Seq(Seq.empty),
      b => Seq(GpuCoalesce(Seq(stringRef(1), empty)).columnarEval(b).getBase)) ==
      Right(Seq.empty))
    assert(empty.seen.isEmpty)
  }

  test("COALESCE keeps later extractions lazy in tiered projections, combined or not") {
    val headAttr = AttributeReference("head", StringType)()
    val s = Field("$.s", StringType)
    val h = Field("$.h", StringType)
    val c = Field("$.a.c", StringType)
    // $.s and $.a.c always run and are combined; $.h runs only where COALESCE needs it.
    val exprs = Seq(
      GpuAlias(GpuCoalesce(Seq(s.gpu(v), h.gpu(v))), "sh")(),
      GpuAlias(c.gpu(v), "c")(),
      GpuAlias(GpuCoalesce(Seq(headAttr, h.gpu(v))), "head_h")())
    val cpu = Seq(Coalesce(Seq(s.cpu, h.cpu)), c.cpu, Coalesce(Seq(cpuString(1), h.cpu)))
    def project(enabled: Boolean, input: Seq[Option[Array[Byte]]], heads: Seq[String]) = {
      val conf = new SQLConf
      conf.setConfString(RapidsConf.ENABLE_COMBINED_EXPR_PREFIX + "GpuVariantGet",
        enabled.toString)
      val tiered = GpuBindReferences.bindGpuReferencesTieredNoMetrics(exprs,
        AttributeSeq(Seq(v, headAttr)), conf)
      val combined = multis(tiered.exprTiers.flatten)
      assert(combined.nonEmpty == enabled)
      assert(combined.flatMap(_.fields.map(_.path)).toSet ==
        (if (enabled) Set("$.s", "$.a.c") else Set.empty[String]))
      gpuRows(input, Seq(heads), b => withResource(tiered.project(b)) { out =>
        exprs.indices.map(i => out.column(i).asInstanceOf[GpuColumnVector].getBase
          .incRefCount())
      })
    }
    val input = Seq(Some(obj("s" -> str("x"), "h" -> unknownAtH)),
      Some(obj("a" -> obj("c" -> str("y")), "h" -> str("z"))), None, Some(obj()))
    val heads = Seq("h0", null, null, "h3")
    val expected = sparkRows(input, Seq(heads), cpu)
    assert(expected == Right(Seq(Seq("x", null, "h0"), Seq("z", "y", "z"),
      Seq(null, null, null), Seq(null, null, "h3"))))
    // Row 4 needs $.h only for head_h, and Spark rejects it there.
    val failing = input :+ Some(obj("s" -> str("q"), "h" -> unknownAtH))
    val failingHeads = heads :+ null
    val failure = sparkRows(failing, Seq(failingHeads), cpu)
    assert(failure.left.exists(_.contains("UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT")))
    Seq(true, false).foreach { enabled =>
      withClue(s"combined=$enabled") {
        assert(project(enabled, input, heads) == expected)
        assert(project(enabled, failing, failingHeads) == failure)
      }
    }
  }

  /**
   * The CPU calls and the values (null for the fields of a CPU call) of a combined evaluation of
   * `fs` over `input` with `maxPaths` paths per call.
   */
  private def coercedCalls(
      input: Seq[Option[Array[Byte]]],
      fs: Seq[Field],
      maxPaths: Int,
      coercion: VariantCoercion = VariantCoercion.On): (Seq[Seq[Int]], Seq[Seq[Any]]) = {
    val calls = mutable.ArrayBuffer[Seq[Int]]()
    val values = withResource(variantColumn(input)) { variant =>
      withResource(GpuVariantMultiExtraction.evaluate(variant,
          fs.map(f => (f.path, f.dataType)), maxPaths, DefaultExtraBytes,
          coercion = coercion) { slots =>
        calls += slots
        val children = slots.map { i =>
          withResource(GpuScalar.from(null, fs(i).dataType)) { s =>
            ColumnVector.fromScalar(s, input.length)
          }
        }
        withResource(children)(c => ColumnVector.makeStruct(input.length, c: _*))
      }) { result =>
        fs.indices.map { i =>
          withResource(result.getChildColumnView(i))(hostValues(_, fs(i).dataType))
        }
      }
    }
    (calls.toSeq, values)
  }

  private def withJava17FloatTextJvm[T](answer: Option[Boolean])(f: => T): T = {
    val previous = GpuVariantGet.java17FloatTextJvmOverride
    GpuVariantGet.java17FloatTextJvmOverride = answer
    try f finally GpuVariantGet.java17FloatTextJvmOverride = previous
  }

  test("with coercion, fields of other stored types stay on the GPU unless they need Java") {
    val coerce = VariantCoercion.On
    // $.h holds an int and the strings "oops" and "12"; $.b ints read as STRING; $.x doubles
    // read as STRING, which cuDF prints as Java 17 does on this JVM; $.y booleans read as INT;
    // $.s strings read as BIGINT; $.n decimals read as DOUBLE; $.a objects read as INT. $.a
    // objects read as STRING need their JSON and $.h strings read as DOUBLE Java's parse, which
    // only the CPU gives.
    val fs = Seq(Field("$.h", IntegerType), Field("$.b", StringType), Field("$.x", StringType),
      Field("$.y", IntegerType), Field("$.a", StringType), Field("$.s", LongType),
      Field("$.n", DoubleType), Field("$.a", IntegerType), Field("$.h", DoubleType))
    Seq(1, 16).foreach { maxPaths =>
      withClue(s"maxPathsPerCall=$maxPaths") {
        val (calls, values) = coercedCalls(rows, fs, maxPaths)
        // Only those two go to the CPU, without the fields beside them.
        assert(calls == Seq(Seq(4, 8)))
        fs.indices.filterNot(Seq(4, 8).contains).foreach { i =>
          withClue(fs(i))(assert(values(i) == sparkValues(rows, fs(i))))
        }
        assert(values.head == Seq(3, null, null, null, null, 12))
        assert(values(2) == Seq("1.5", "-0.25", null, null, null, null))
        // On a JVM whose Spark does not print Java 17's text, the doubles need the CPU too.
        withJava17FloatTextJvm(Some(false)) {
          assert(coercedCalls(rows, fs, maxPaths)._1 == Seq(Seq(2, 4, 8)))
        }
      }
    }
    // The expressions give Spark's results, combined and single, including the CPU field.
    withBatch(rows) { batch =>
      val expression = GpuMultiVariantGet(inputRef, fs.map(_.spec))(16, DefaultExtraBytes, coerce)
      withResource(expression.columnarEval(batch)) { result =>
        fs.zipWithIndex.foreach { case (field, i) =>
          withClue(field) {
            val combined = withResource(result.getBase.getChildColumnView(i)) { child =>
              hostValues(child, field.dataType)
            }
            val single = withResource(GpuVariantGet(inputRef, field.path, field.dataType,
                field.cpu, coerce).columnarEval(batch)) { col =>
              hostValues(col.getBase, field.dataType)
            }
            assert(combined == sparkValues(rows, field))
            assert(single == combined)
          }
        }
      }
    }
  }

  test("extractions that convert other stored types differently are not combined") {
    val coerce = VariantCoercion.On
    val field = Field("$.h", IntegerType)
    def get(c: VariantCoercion) = GpuVariantGet(inputRef, field.path, field.dataType, field.cpu, c)
    assert(new VariantGetCombiner(get(coerce)) == new VariantGetCombiner(get(coerce)))
    assert(new VariantGetCombiner(get(coerce)) != new VariantGetCombiner(get(VariantCoercion.Off)))
    // The combined expression takes the coercion of its members.
    val combiner = new VariantGetCombiner(get(coerce))
    val replaced = combiner.getReplacementExpression(get(coerce)).get
      .asInstanceOf[GpuMultiVariantGetField].child.asInstanceOf[GpuMultiVariantGet]
    assert(replaced.coercion == coerce)
  }

  test("a TRY cast target plans one more byte per row for its stored types") {
    import GpuVariantMultiExtraction.typedBytesPerRow
    assert(typedBytesPerRow(DType.INT64, sparkTryCast = true) == 18)
    assert(typedBytesPerRow(DType.STRING, sparkTryCast = true) == 14)
    // A decimal plans its storage width.
    assert(typedBytesPerRow(DType.create(DType.DTypeEnum.DECIMAL32, -2), true) == 14)
    assert(typedBytesPerRow(DType.create(DType.DTypeEnum.DECIMAL128, -10), true) == 26)
  }

  test("decimal fields stay on the GPU with missing paths, nulls and integers, combined or not") {
    val coerce = VariantCoercion.On
    // $.n decimals at three targets, overflowing (1,0); $.b integers, Variant nulls and missing
    // rows; $.y booleans, which overflow (38,38); $.a objects, Variant nulls and missing rows,
    // which are null; $.d arrays. $.x doubles and $.h strings and integers need Spark's parse,
    // so only they go to the CPU.
    val fs = Seq(Field("$.n", DecimalType(10, 2)), Field("$.n", DecimalType(1, 0)),
      Field("$.n", DecimalType(38, 38)), Field("$.b", DecimalType(9, 2)),
      Field("$.y", DecimalType(38, 38)), Field("$.y", DecimalType(18, 4)),
      Field("$.x", DecimalType(9, 2)), Field("$.a", DecimalType(18, 4)),
      Field("$.h", DecimalType(9, 2)), Field("$.d", DecimalType(19, 0)),
      Field("$.missing", DecimalType(38, 10)))
    val cpuSlots = Seq(6, 8)
    Seq(1, 16).foreach { maxPaths =>
      withClue(s"maxPathsPerCall=$maxPaths") {
        val calls = mutable.ArrayBuffer[Seq[Int]]()
        val values = withResource(variantColumn(rows)) { variant =>
          withResource(GpuVariantMultiExtraction.evaluate(variant,
              fs.map(f => (f.path, f.dataType)), maxPaths, DefaultExtraBytes,
              coercion = coerce) { slots =>
            calls += slots
            val children = slots.map { i =>
              withResource(GpuScalar.from(null, fs(i).dataType)) { s =>
                ColumnVector.fromScalar(s, rows.length)
              }
            }
            withResource(children)(c => ColumnVector.makeStruct(rows.length, c: _*))
          }) { result =>
            fs.indices.map { i =>
              withResource(result.getChildColumnView(i))(hostValues(_, fs(i).dataType))
            }
          }
        }
        assert(calls.toSeq == Seq(cpuSlots))
        fs.indices.filterNot(cpuSlots.contains).foreach { i =>
          withClue(fs(i))(assert(values(i) == sparkValues(rows, fs(i))))
        }
        assert(values.head.map(Option(_).map(_.toString).orNull) ==
          Seq("123.45", "-0.50", "1.00", null, null, "0.10"))
        assert(values(3).map(Option(_).map(_.toString).orNull) ==
          Seq("300.00", "5.00", null, null, null, "-32000.00"))
      }
    }
    // Without coercion the fields of other stored types also need the CPU; with a cuDF that
    // lacks the fused decimal decode every field here does, since each has missing rows.
    def cpuCalls(coercion: VariantCoercion): Seq[Seq[Int]] = {
      val calls = mutable.ArrayBuffer[Seq[Int]]()
      withResource(variantColumn(rows)) { variant =>
        withResource(GpuVariantMultiExtraction.evaluate(variant,
            fs.map(f => (f.path, f.dataType)), 16, DefaultExtraBytes, coercion = coercion) {
          slots =>
            calls += slots
            val children = slots.map { i =>
              withResource(GpuScalar.from(null, fs(i).dataType)) { s =>
                ColumnVector.fromScalar(s, rows.length)
              }
            }
            withResource(children)(c => ColumnVector.makeStruct(rows.length, c: _*))
        })(_ => ())
      }
      calls.toSeq
    }
    assert(cpuCalls(VariantCoercion.Off) == Seq(Seq(3, 4, 5, 6, 7, 8, 9)))
    withTypedDecimal(false) {
      assert(cpuCalls(coerce) == Seq(fs.indices))
    }
    // The expressions give Spark's results, combined and single, including the CPU fields.
    withBatch(rows) { batch =>
      val expression = GpuMultiVariantGet(inputRef, fs.map(_.spec))(16, DefaultExtraBytes, coerce)
      withResource(expression.columnarEval(batch)) { result =>
        fs.zipWithIndex.foreach { case (field, i) =>
          withClue(field) {
            val combined = withResource(result.getBase.getChildColumnView(i)) { child =>
              hostValues(child, field.dataType)
            }
            val single = withResource(GpuVariantGet(inputRef, field.path, field.dataType,
                field.cpu, coerce).columnarEval(batch)) { col =>
              hostValues(col.getBase, field.dataType)
            }
            assert(combined == sparkValues(rows, field))
            assert(single == combined)
          }
        }
      }
    }
  }

  private def flt(f: Float): Array[Byte] =
    Array[Byte](56) ++ ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putFloat(f).array

  test("doubles and floats read as STRING stay on the GPU on Java 17, combined or not") {
    val coerce = VariantCoercion.On
    // $.x and $.a.c drift between doubles, floats, integers, decimals, strings, booleans,
    // Variant nulls and missing rows; $.p holds floats whose Java 17 digits are not the
    // shortest; $.d[0] doubles in an array. Each is read as STRING beside other targets of the
    // same paths and others, so the calls mix STRING targets with and without doubles.
    val input: Seq[Option[Array[Byte]]] = Seq(
      Some(obj("x" -> dbl(1.2345678901234566e17), "a" -> obj("c" -> flt(0.1f)),
        "p" -> flt(123456792f), "d" -> arr(dbl(1e7)), "b" -> int8(3), "s" -> str("s"))),
      Some(obj("x" -> int8(7), "a" -> obj("c" -> dbl(-0.0)), "p" -> flt(1.17549435e-38f),
        "d" -> arr(dbl(9.999999999999998e-4)), "b" -> dbl(0.001))),
      Some(obj("x" -> dec4(12345, 2), "a" -> obj("c" -> str("t")), "p" -> flt(Float.NaN),
        "d" -> arr(dbl(Double.MinPositiveValue)), "b" -> variantTrue)),
      None,
      Some(obj("x" -> variantNull, "a" -> obj(), "p" -> flt(Float.NegativeInfinity),
        "d" -> arr(dbl(Double.MaxValue)))),
      Some(obj("x" -> dbl(Double.NaN), "a" -> obj("c" -> flt(1e10f)), "p" -> flt(-0.0f),
        "d" -> arr(dbl(Double.PositiveInfinity)), "b" -> str("1.5"))),
      Some(obj()),
      Some(obj("x" -> dbl(9999999.999999998), "a" -> obj("c" -> dbl(1e-3)), "p" -> flt(1e7f),
        "d" -> arr(dbl(2.0e-3)), "h" -> dbl(8.409999999999999e21))))
    val fs = Seq(Field("$.x", StringType), Field("$.a.c", StringType), Field("$.p", StringType),
      Field("$.d[0]", StringType), Field("$.b", StringType), Field("$.x", LongType),
      Field("$.b", LongType), Field("$.s", StringType), Field("$.h", StringType),
      Field("$.missing", StringType), Field("$.d[0]", IntegerType))
    val expected = fs.map(sparkValues(input, _))
    assert(expected.head.take(2) == Seq("1.23456789012345664E17", "7"))
    assert(expected(2).take(2) == Seq("1.23456792E8", "1.17549435E-38"))
    assert(expected(3)(1) == "9.999999999999998E-4" && expected(3).last == "0.002")
    Seq(1, 3, 16).foreach { maxPaths =>
      withClue(s"maxPathsPerCall=$maxPaths") {
        val (calls, values) = coercedCalls(input, fs, maxPaths)
        assert(calls.isEmpty)
        fs.indices.foreach(i => withClue(fs(i))(assert(values(i) == expected(i))))
        // Elsewhere every STRING field holding a double or a float goes to the CPU, in one
        // call, and the others stay on the GPU.
        withJava17FloatTextJvm(Some(false)) {
          val (offCalls, offValues) = coercedCalls(input, fs, maxPaths)
          assert(offCalls == Seq(Seq(0, 1, 2, 3, 4, 8)))
          Seq(5, 6, 7, 9, 10).foreach(i => withClue(fs(i))(assert(offValues(i) == expected(i))))
        }
      }
    }
    // Without coercion they need the CPU, as before.
    assert(coercedCalls(input, fs, 16, VariantCoercion.Off)._1.head.contains(0))
    // The expressions give Spark's results, combined and single, also when a CPU bridge exists.
    withBatch(input) { batch =>
      val expression = GpuMultiVariantGet(inputRef, fs.map(_.spec))(16, DefaultExtraBytes, coerce)
      withResource(expression.columnarEval(batch)) { result =>
        fs.zipWithIndex.foreach { case (field, i) =>
          withClue(field) {
            val combined = withResource(result.getBase.getChildColumnView(i)) { child =>
              hostValues(child, field.dataType)
            }
            val single = withResource(GpuVariantGet(inputRef, field.path, field.dataType,
                field.cpu, coerce).columnarEval(batch)) { col =>
              hostValues(col.getBase, field.dataType)
            }
            assert(combined == expected(i))
            assert(single == combined)
          }
        }
      }
      assert(expression.cachedBridgeCount == 0)
    }
    // A STRING target asks for the text only with the TRY cast, and a call asks for it when one
    // of its targets does.
    val targets = fs.flatMap(f => GpuVariantGet.typedTargetIfAvailable(f.path, f.dataType, coerce))
    assert(targets.filter(_.java17FloatText).map(_.path) ==
      fs.filter(_.dataType == StringType).map(_.path))
    assert(fs.flatMap(f => GpuVariantGet.typedTargetIfAvailable(f.path, f.dataType))
      .forall(!_.java17FloatText))
  }
}
