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

import com.nvidia.spark.rapids.Arm.withResource
import com.nvidia.spark.rapids.VariantApiTestFixtures._
import org.apache.commons.io.IOUtils
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.sql.catalyst.expressions.{BoundReference, Literal}
import org.apache.spark.sql.catalyst.expressions.variant.VariantGet
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, DecimalType, DoubleType, IntegerType, StringType,
  TimestampNTZType, TimestampType, VariantType}

class GpuVariantGetMetaSuite extends AnyFunSuite {
  private def loadClass(name: String): Class[_] = Class.forName(name, false,
    Thread.currentThread().getContextClassLoader)

  test("cached status capability uses the expression loader rather than the context loader") {
    val moduleName = "com.nvidia.spark.rapids.GpuVariantGet$"
    val parent = classOf[GpuVariantGet].getClassLoader
    val resource = parent.getResourceAsStream(moduleName.replace('.', '/') + ".class")
    assert(resource != null)
    val definition = withResource(resource)(IOUtils.toByteArray)
    class FreshModuleLoader extends ClassLoader(parent) {
      def defineModule(): Class[_] = defineClass(moduleName, definition, 0, definition.length)
    }
    // A fresh companion avoids inheriting a cached true from a different suite in the same JVM.
    val moduleClass = new FreshModuleLoader().defineModule()
    val thread = Thread.currentThread()
    val original = thread.getContextClassLoader
    try {
      thread.setContextClassLoader(new ClassLoader(null) {})
      val module = moduleClass.getField("MODULE$").get(null)
      Seq("isVariantCudfAvailable", "isVariantDecimalCudfAvailable",
          "isVariantMultiFieldCudfAvailable", "isVariantIntegerDecodeCudfAvailable",
          "isVariantTypedExtractionCudfAvailable", "isVariantTryCastCudfAvailable",
          "isVariantTypedDecimalCudfAvailable").foreach {
          probe =>
        withClue(probe) {
          assert(moduleClass.getMethod(probe).invoke(module) == java.lang.Boolean.TRUE)
        }
      }
    } finally {
      thread.setContextClassLoader(original)
    }
  }

  private def fixtureApis(
      utils: Class[_] = classOf[Utils],
      result: Class[_] = classOf[Result],
      status: Class[_] = classOf[Status],
      check: (String => Class[_]) => Boolean = GpuVariantExtraction.hasDecimalApis): Boolean = {
    check {
      case "ai.rapids.cudf.VariantUtils" => utils
      case "ai.rapids.cudf.VariantOperationResult" => result
      case "ai.rapids.cudf.VariantOperationStatus" => status
      case name => throw new ClassNotFoundException(name)
    }
  }

  test("coordinated reflection fixtures satisfy every required API") {
    assert(fixtureApis())
    assert(fixtureApis(check = GpuVariantExtraction.hasRequiredApis))
  }

  // Each rejected fixture differs from the accepted one in one member. Checking the accepted
  // fixtures in the same call shows that the rejection is not a failure to load the fixtures.
  private def assertFixtureRejected(
      utils: Class[_] = classOf[Utils],
      result: Class[_] = classOf[Result],
      status: Class[_] = classOf[Status]): Unit = {
    assert(fixtureApis())
    assert(!fixtureApis(utils, result, status))
    assert(!fixtureApis(utils, result, status, GpuVariantExtraction.hasRequiredApis))
  }

  test("plain cast must be static, accept a value and type, and return ColumnVector") {
    Seq(classOf[StatusCastOnlyUtils], classOf[WrongCastParametersUtils],
      classOf[WrongCastReturnUtils], classOf[NonStaticCastUtils]).foreach { utils =>
      withClue(utils.getSimpleName) { assertFixtureRejected(utils = utils) }
    }
  }

  test("only decimal needs a static status cast that takes the prior status") {
    // A cuDF without a usable status cast keeps every other target on the GPU.
    Seq(classOf[PlainCastUtils], classOf[WrongStatusCastParametersUtils],
      classOf[WrongStatusCastReturnUtils], classOf[NonStaticStatusCastUtils]).foreach { utils =>
      withClue(utils.getSimpleName) {
        assert(fixtureApis())
        assert(!fixtureApis(utils = utils))
        assert(fixtureApis(utils = utils, check = GpuVariantExtraction.hasRequiredApis))
      }
    }
  }

  test("extraction must be static and return the result owner") {
    Seq(classOf[WrongExtractionReturnUtils], classOf[NonStaticExtractionUtils]).foreach { utils =>
      withClue(utils.getSimpleName) { assertFixtureRejected(utils = utils) }
    }
  }

  test("result must implement AutoCloseable even if it declares close") {
    assertFixtureRejected(utils = classOf[NonOwningUtils], result = classOf[NonOwningResult])
    // An AutoCloseable already inherits close():void, so a missing/wrong close return cannot
    // be isolated with a legal Java fixture after the assignability check succeeds.
  }

  test("result value getter must exist and return ColumnVector") {
    Seq((classOf[MissingValueUtils], classOf[MissingValueResult]),
      (classOf[WrongValueUtils], classOf[WrongValueResult])).foreach { case (utils, result) =>
      withClue(result.getSimpleName) { assertFixtureRejected(utils = utils, result = result) }
    }
  }

  test("result status getter must exist and return ColumnVector") {
    Seq((classOf[MissingStatusUtils], classOf[MissingStatusResult]),
      (classOf[WrongStatusUtils], classOf[WrongStatusResult])).foreach { case (utils, result) =>
      withClue(result.getSimpleName) { assertFixtureRejected(utils = utils, result = result) }
    }
  }

  test("status native ID must exist and return primitive int") {
    Seq(classOf[MissingNativeIdStatus], classOf[WrongNativeIdStatus]).foreach { status =>
      withClue(status.getSimpleName) { assertFixtureRejected(status = status) }
    }
  }

  test("each required status field must exist and have the status type") {
    Seq(classOf[MissingVariantNullStatus], classOf[WrongVariantNullStatus],
      classOf[MissingMalformedStatus], classOf[WrongMalformedStatus]).foreach { status =>
      withClue(status.getSimpleName) { assertFixtureRejected(status = status) }
    }
  }

  test("only decimal needs a ROW_NULL status field of the status type") {
    // The decimal decoder reads ROW_NULL; no other target does.
    Seq(classOf[MissingRowNullStatus], classOf[WrongRowNullStatus]).foreach { status =>
      withClue(status.getSimpleName) {
        assert(fixtureApis())
        assert(!fixtureApis(status = status))
        assert(fixtureApis(status = status, check = GpuVariantExtraction.hasRequiredApis))
      }
    }
  }

  test("the multi-path extraction must be static, take a path array, and return results") {
    def multiField(utils: Class[_]): Boolean =
      fixtureApis(utils = utils, check = GpuVariantExtraction.hasMultiFieldApis)
    assert(multiField(classOf[MultiFieldUtils]))
    // Without it, single extractions keep every target on the GPU.
    assert(!multiField(classOf[Utils]))
    assert(fixtureApis(utils = classOf[Utils]))
    Seq(classOf[WrongMultiFieldReturnUtils], classOf[WrongMultiFieldParametersUtils],
      classOf[NonStaticMultiFieldUtils], classOf[MultiFieldWithoutPlainCastUtils]).foreach {
      utils => withClue(utils.getSimpleName) { assert(!multiField(utils)) }
    }
    assert(!GpuVariantExtraction.hasMultiFieldApis(_ => throw new ClassNotFoundException))
    assert(!GpuVariantExtraction.hasMultiFieldApis(_ => throw new NoClassDefFoundError))
    // The cuDF on the test classpath provides it.
    assert(GpuVariantExtraction.hasMultiFieldApis(loadClass))
  }

  test("the integer decode and status count must be static with their expected shapes") {
    def integerDecode(utils: Class[_]): Boolean =
      fixtureApis(utils = utils, check = GpuVariantExtraction.hasIntegerDecodeApis)
    assert(integerDecode(classOf[IntegerDecodeUtils]))
    assert(!integerDecode(classOf[Utils]))
    Seq(classOf[IntegerCastOnlyUtils], classOf[WrongIntegerCastReturnUtils],
      classOf[WrongStatusCountReturnUtils], classOf[NonStaticStatusCountUtils]).foreach {
      utils => withClue(utils.getSimpleName) { assert(!integerDecode(utils)) }
    }
    assert(!GpuVariantExtraction.hasIntegerDecodeApis(_ => throw new ClassNotFoundException))
    // The cuDF on the test classpath provides them.
    assert(GpuVariantExtraction.hasIntegerDecodeApis(loadClass))
  }

  test("the fused typed extraction must be static with its expected shape") {
    def typed(utils: Class[_], result: Class[_] = classOf[Result],
        status: Class[_] = classOf[Status]): Boolean =
      fixtureApis(utils, result, status, GpuVariantExtraction.hasTypedExtractionApis)
    assert(typed(classOf[TypedUtils]))
    assert(!typed(classOf[Utils]))
    Seq(classOf[WrongTypedReturnUtils], classOf[WrongTypedParametersUtils],
      classOf[NonStaticTypedUtils], classOf[TypedWithoutPlainCastUtils]).foreach {
      utils => withClue(utils.getSimpleName) { assert(!typed(utils)) }
    }
    // Results without status counts, and a status enum without UNKNOWN_TYPE, are rejected,
    // although both satisfy the other APIs.
    assert(fixtureApis(classOf[NoCountsUtils], classOf[NoCountsResult]))
    assert(!typed(classOf[NoCountsUtils], classOf[NoCountsResult]))
    assert(fixtureApis(status = classOf[MissingUnknownTypeStatus]))
    assert(!typed(classOf[TypedUtils], status = classOf[MissingUnknownTypeStatus]))
    assert(!GpuVariantExtraction.hasTypedExtractionApis(_ => throw new ClassNotFoundException))
    assert(!GpuVariantExtraction.hasTypedExtractionApis(_ => throw new NoClassDefFoundError))
    // The cuDF on the test classpath provides it.
    assert(GpuVariantExtraction.hasTypedExtractionApis(loadClass))
  }

  test("a missing multi-path API tags nothing off the GPU and combines nothing") {
    val previous = GpuVariantGet.multiFieldCudfAvailableOverride
    try {
      Seq(false, true).foreach { available =>
        GpuVariantGet.multiFieldCudfAvailableOverride = Some(available)
        val conf = new RapidsConf(Map(
          RapidsConf.ENABLE_CPU_BRIDGE.key -> "true",
          RapidsConf.INCOMPATIBLE_OPS.key -> "true"))
        val gets = Seq("$.a" -> IntegerType, "$.b" -> DecimalType(10, 2)).map {
          case (path, target) =>
            val meta = GpuOverrides.wrapExpr(VariantGet(
              BoundReference(0, VariantType, nullable = true), Literal(path), target,
              failOnError = false, timeZoneId = Some("UTC")), conf, None)
            meta.tagForGpu()
            withClue(s"available=$available $path") { assert(meta.canThisBeReplaced) }
            meta.convertToGpu().asInstanceOf[GpuVariantGet]
        }
        assert((gets.head.getCombiner() == gets(1).getCombiner()) == available)
      }
    } finally {
      GpuVariantGet.multiFieldCudfAvailableOverride = previous
    }
  }

  test("status extraction capability rejects missing, legacy, and incomplete APIs") {
    assert(GpuVariantExtraction.hasRequiredApis(loadClass))
    assert(!GpuVariantExtraction.hasRequiredApis(_ => throw new ClassNotFoundException))
    assert(!GpuVariantExtraction.hasRequiredApis { name =>
      if (name == "ai.rapids.cudf.VariantUtils") classOf[String] else loadClass(name)
    })
    Seq("ai.rapids.cudf.VariantOperationResult", "ai.rapids.cudf.VariantOperationStatus")
      .foreach { missing =>
        assert(!GpuVariantExtraction.hasRequiredApis { name =>
          if (name == missing) throw new ClassNotFoundException(name) else loadClass(name)
        })
      }
    // This checks the first return-type predicate; the coordinated fixtures above reach the
    // remaining predicates without short-circuiting at that first comparison.
    assert(!GpuVariantExtraction.hasRequiredApis { name =>
      if (name == "ai.rapids.cudf.VariantOperationResult") classOf[AutoCloseable]
      else loadClass(name)
    })
    // A class can exist while one of its binary dependencies cannot be linked.
    assert(!GpuVariantExtraction.hasRequiredApis(_ => throw new NoClassDefFoundError))
  }

  private def assertRejected(
      targetType: DataType,
      strict: Boolean = false,
      bridge: Boolean = true,
      incompatible: Boolean = true): Unit = {
    val expression = VariantGet(BoundReference(0, VariantType, nullable = true),
      Literal("$.id"), targetType, failOnError = strict, timeZoneId = Some("UTC"))
    val conf = new RapidsConf(Map(
      RapidsConf.ENABLE_CPU_BRIDGE.key -> bridge.toString,
      RapidsConf.INCOMPATIBLE_OPS.key -> incompatible.toString))
    val meta = GpuOverrides.wrapExpr(expression, conf, None)
    meta.tagForGpu()
    assert(!meta.canThisBeReplaced)
  }

  test("TIMESTAMP_NTZ targets, strict mode, and disabled gates stay on the CPU") {
    assertRejected(targetType = TimestampNTZType)
    Seq(IntegerType, TimestampType, DecimalType(10, 2), DecimalType(38, 38)).foreach { target =>
      assertRejected(targetType = target, strict = true)
      assertRejected(targetType = target, bridge = false)
      assertRejected(targetType = target, incompatible = false)
    }
  }

  test("decimal target registration preserves precision and scale through GPU conversion") {
    Seq(DecimalType(1, 0), DecimalType(9, 2), DecimalType(10, 1), DecimalType(18, 0),
      DecimalType(19, 18), DecimalType(38, 37), DecimalType(38, 38)).foreach { target =>
      val expression = VariantGet(BoundReference(0, VariantType, nullable = true),
        Literal("$.id"), target, failOnError = false, timeZoneId = Some("UTC"))
      val conf = new RapidsConf(Map(
        RapidsConf.ENABLE_CPU_BRIDGE.key -> "true",
        RapidsConf.INCOMPATIBLE_OPS.key -> "true"))
      val meta = GpuOverrides.wrapExpr(expression, conf, None)
      meta.tagForGpu()
      assert(meta.canThisBeReplaced, s"decimal registration rejected $target")
      val gpu = meta.convertToGpu().asInstanceOf[GpuVariantGet]
      assert(gpu.dataType == target)
      assert(gpu.cpuFallback.targetType == target)
    }
  }

  test("decimal support metadata reports the nonnegative-scale restriction") {
    val rule = GpuOverrides.expressions(classOf[VariantGet])
    val checks = rule.getChecks.get.asInstanceOf[ExprChecks]
    val support = checks.support(TypeEnum.DECIMAL)(ProjectExprContext)("result")
    assert(support.text == "PS")
    support match {
      case partial: PartiallySupported =>
        assert(partial.note.exists(_.contains("nonnegative")))
      case other => fail(s"Expected partial decimal support, got ${other.text}")
    }
    assert(rule.incompatDoc.isDefined)
  }

  test("legacy negative decimal scales fall back during planning") {
    val sqlConf = new SQLConf
    sqlConf.setConfString("spark.sql.legacy.allowNegativeScaleOfDecimal", "true")
    SQLConf.withExistingConf(sqlConf) {
      assertRejected(targetType = DecimalType(10, -2))
    }
  }

  test("Variant extraction is supported outside UTC") {
    val expression = VariantGet(
      BoundReference(0, VariantType, nullable = true),
      Literal("$.id"),
      IntegerType,
      failOnError = false,
      timeZoneId = Some("Asia/Shanghai"))
    val conf = new RapidsConf(Map(
      RapidsConf.ENABLE_CPU_BRIDGE.key -> "true",
      RapidsConf.INCOMPATIBLE_OPS.key -> "true"))

    val meta = GpuOverrides.wrapExpr(expression, conf, None)
    meta.tagForGpu()

    assert(meta.canThisBeReplaced)
    val gpuExpression = meta.convertToGpu().asInstanceOf[GpuVariantGet]
    assert(gpuExpression.cpuFallback.timeZoneId.contains("Asia/Shanghai"))
  }

  test("the TRY cast probe needs the fused extraction, its options and the stored types") {
    // The cuDF on the test classpath provides them.
    assert(GpuVariantExtraction.hasTypedTryCastApis(loadClass))
    assert(!GpuVariantExtraction.hasTypedTryCastApis(_ => throw new ClassNotFoundException))
    assert(!GpuVariantExtraction.hasTypedTryCastApis(_ => throw new NoClassDefFoundError))
    // An older cuDF: the fused extraction without the TRY cast overload, or no stored types.
    assert(!GpuVariantExtraction.hasTypedTryCastApis { name =>
      if (name == "ai.rapids.cudf.VariantLogicalType") throw new ClassNotFoundException(name)
      else loadClass(name)
    })
    assert(fixtureApis(classOf[TypedUtils], check = GpuVariantExtraction.hasTypedExtractionApis))
    assert(!fixtureApis(classOf[TypedUtils], check = GpuVariantExtraction.hasTypedTryCastApis))
  }

  test("the fused decimal probe needs the TRY cast and the Spark decimal precisions") {
    // The cuDF on the test classpath provides them.
    assert(GpuVariantExtraction.hasTypedDecimalApis(loadClass))
    assert(!GpuVariantExtraction.hasTypedDecimalApis(_ => throw new ClassNotFoundException))
    assert(!GpuVariantExtraction.hasTypedDecimalApis(_ => throw new NoClassDefFoundError))
    // An older cuDF: without the stored types there is no TRY cast, and a fused extraction
    // without either overload has no decimal precisions.
    assert(!GpuVariantExtraction.hasTypedDecimalApis { name =>
      if (name == "ai.rapids.cudf.VariantLogicalType") throw new ClassNotFoundException(name)
      else loadClass(name)
    })
    assert(fixtureApis(classOf[TypedUtils], check = GpuVariantExtraction.hasTypedExtractionApis))
    assert(!fixtureApis(classOf[TypedUtils], check = GpuVariantExtraction.hasTypedDecimalApis))
  }

  test("try_variant_get converts other stored types on the GPU") {
    val conf = new RapidsConf(Map(
      RapidsConf.ENABLE_CPU_BRIDGE.key -> "true",
      RapidsConf.INCOMPATIBLE_OPS.key -> "true"))
    val targets = Seq(StringType, DoubleType, IntegerType, DecimalType(10, 2), DecimalType(38, 38))
    targets.foreach { target =>
      withClue(target) {
        val meta = GpuOverrides.wrapExpr(VariantGet(
          BoundReference(0, VariantType, nullable = true), Literal("$.a"), target,
          failOnError = false, timeZoneId = Some("UTC")), conf, None)
        meta.tagForGpu()
        assert(meta.canThisBeReplaced)
        val gpu = meta.convertToGpu().asInstanceOf[GpuVariantGet]
        assert(gpu.coercion == VariantCoercion.On)
        // Decimals too take the fused extraction with the TRY cast.
        val typed = GpuVariantGet.typedTargetIfAvailable(gpu.path, target, gpu.coercion)
        assert(typed.exists(_.sparkTryCast))
        target match {
          case dt: DecimalType => assert(typed.get.sparkDecimalPrecision == dt.precision)
          case _ => assert(typed.get.sparkDecimalPrecision == 0)
        }
      }
    }
  }

  test("doubles and floats read as STRING follow spark.rapids.sql.castFloatToString.enabled") {
    def plan(target: DataType, settings: (String, String)*): GpuVariantGet = {
      val conf = new RapidsConf(Map(
        RapidsConf.ENABLE_CPU_BRIDGE.key -> "true",
        RapidsConf.INCOMPATIBLE_OPS.key -> "true") ++ settings)
      val meta = GpuOverrides.wrapExpr(VariantGet(
        BoundReference(0, VariantType, nullable = true), Literal("$.a"), target,
        failOnError = false, timeZoneId = Some("UTC")), conf, None)
      meta.tagForGpu()
      assert(meta.canThisBeReplaced)
      meta.convertToGpu().asInstanceOf[GpuVariantGet]
    }
    def gpuCastSources(gpu: GpuVariantGet): Set[Int] =
      GpuVariantGet.typedTargetIfAvailable(gpu.path, gpu.dataType, gpu.coercion).get
        .gpuCastSources
    import GpuVariantCoercion.{DoubleSource, FloatSource, StringSource}
    // Enabled by default, as for CAST(double AS STRING): the GPU cast converts them.
    val enabled = plan(StringType)
    assert(enabled.coercion == VariantCoercion.On && enabled.coercion.castFloatToString)
    assert(gpuCastSources(enabled) == Set(DoubleSource, FloatSource))
    assert(gpuCastSources(plan(StringType, RapidsConf.ENABLE_CAST_FLOAT_TO_STRING.key -> "true"))
      == Set(DoubleSource, FloatSource))
    // Disabled, they are converted on the CPU, but the expression stays on the GPU for the other
    // stored types, and the other targets are unaffected.
    val disabled = plan(StringType, RapidsConf.ENABLE_CAST_FLOAT_TO_STRING.key -> "false")
    assert(disabled.coercion == VariantCoercion(enabled = true, castFloatToString = false))
    assert(gpuCastSources(disabled).isEmpty)
    assert(GpuVariantGet.typedTargetIfAvailable(disabled.path, StringType, disabled.coercion)
      .get.sparkTryCast)
    assert(gpuCastSources(plan(IntegerType, RapidsConf.ENABLE_CAST_FLOAT_TO_STRING.key ->
      "false")) == Set(StringSource))
    // Fields planned with the cast enabled and disabled are not combined.
    assert(new VariantGetCombiner(disabled) != new VariantGetCombiner(enabled))
  }

  test("try_variant_get to TIMESTAMP runs on the GPU in the session time zone") {
    def plan(zone: String, settings: (String, String)*): GpuVariantGet = {
      val conf = new RapidsConf(Map(
        RapidsConf.ENABLE_CPU_BRIDGE.key -> "true",
        RapidsConf.INCOMPATIBLE_OPS.key -> "true") ++ settings)
      val meta = GpuOverrides.wrapExpr(VariantGet(
        BoundReference(0, VariantType, nullable = true), Literal("$.a"), TimestampType,
        failOnError = false, timeZoneId = Some(zone)), conf, None)
      meta.tagForGpu()
      assert(meta.canThisBeReplaced)
      meta.convertToGpu().asInstanceOf[GpuVariantGet]
    }
    Seq("UTC", "America/Los_Angeles").foreach { zone =>
      withClue(zone) {
        val gpu = plan(zone)
        assert(gpu.dataType == TimestampType && gpu.coercion == VariantCoercion.On)
        assert(gpu.cpuFallback.timeZoneId.contains(zone))
        val typed = GpuVariantGet.typedTargetIfAvailable(gpu.path, TimestampType, gpu.coercion,
          gpu.cpuFallback.timeZoneId).get
        assert(typed.sourceTypes && typed.timeZoneId.contains(zone))
      }
    }
    // With the plugin's string to timestamp cast disabled, strings are converted on the CPU, but
    // the expression stays on the GPU for values stored as timestamps.
    val disabled = plan("UTC", RapidsConf.ENABLE_CAST_STRING_TO_TIMESTAMP.key -> "false")
    assert(disabled.coercion == VariantCoercion(enabled = true, castStringToTimestamp = false))
    assert(GpuVariantGet.typedTargetIfAvailable(disabled.path, TimestampType, disabled.coercion,
      Some("UTC")).get.gpuCastSources.isEmpty)
    // Fields that read strings as TIMESTAMP with the cast enabled and disabled are not combined.
    assert(new VariantGetCombiner(disabled) != new VariantGetCombiner(plan("UTC")))
  }
}
