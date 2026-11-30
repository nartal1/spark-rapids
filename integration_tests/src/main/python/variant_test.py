# Copyright (c) 2026, NVIDIA CORPORATION.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import json
import math
import random
import struct

import pytest

from asserts import (assert_cpu_and_gpu_are_equal_collect_with_capture,
                     assert_equal_with_signed_zero,
                     assert_metric_unset_or_zero,
                     assert_gpu_and_cpu_are_equal_collect,
                     assert_spark_exception,
                     assert_gpu_fallback_write,
                     assert_gpu_fallback_collect,
                     collect_plan_nodes,
                     plan_metric,
                     run_with_cpu_and_gpu)
from conftest import is_databricks_runtime, is_not_utc, spark_jvm
from data_gen import idfn
from marks import (allow_non_gpu, allow_non_gpu_conditional, ignore_order, incompat,
                   validate_execs_in_gpu_plan)
from spark_session import (is_before_spark_400, is_spark_40x,
                           is_spark_410_or_later, is_spark_411_or_later, with_cpu_session,
                           with_gpu_session)

_variant_parquet_conf = {
    'spark.rapids.sql.format.parquet.enabled': 'true',
    'spark.rapids.sql.format.parquet.read.enabled': 'true',
    'spark.rapids.sql.format.parquet.write.enabled': 'true',
    'spark.sql.sources.useV1SourceList': 'parquet'
}

_variant_write_conf = {}

if not is_before_spark_400():
    # Keep extraction above the scan in tests intended to exercise GpuVariantGet.
    _variant_parquet_conf['spark.sql.variant.pushVariantIntoScan'] = 'false'

if is_spark_410_or_later():
    # Spark 4.1+ (including Databricks 18.3, which reports Spark 4.1.0) may write shredded
    # Variant columns. The GPU implementation currently operates on unshredded Variant columns,
    # so require unshredded reads when exercising GpuVariantGet.
    _variant_parquet_conf['spark.sql.variant.allowReadingShredded'] = 'false'
    _variant_write_conf['spark.sql.variant.writeShredding.enabled'] = 'false'


_variant_pushdown_scan_params = [
    pytest.param('parquet', 'FileSourceScanExec', False, id='v1'),
    pytest.param('', 'BatchScanExec', True, id='v2')
]


def _with_cpu_variant_session(func):
    return with_cpu_session(func, conf=_variant_write_conf)


def _write_variant_parquet(spark, path):
    spark.sql("""
      SELECT parse_json('{"x":7,"s":300,"i":40000,"l":3000000000,"m":7,"y":"hi","n":{"inner":"deep","num":9},"arr":[10,20],"flag":true}') AS v
      UNION ALL
      SELECT parse_json('{"x":42,"s":32000,"i":50000,"l":4000000000,"m":300,"z":"skip","n":{"inner":"value","num":11},"arr":[30],"flag":false}') AS v
      UNION ALL
      SELECT parse_json('{"y":"zzz","m":40000}') AS v
      UNION ALL
      SELECT parse_json('{"m":3000000000}') AS v
    """).write.mode('overwrite').parquet(path)


def _write_array_variant_parquet(spark, path):
    spark.sql("""
      SELECT id, parse_json(json) AS v
      FROM VALUES
        (0, '{"items":[{"sku":"a","qty":1},{"sku":"b","qty":2}],"matrix":[[10,11],[20]]}'),
        (1, '{"items":[],"matrix":[]}'),
        (2, '{"items":[null],"matrix":[[30]]}'),
        (3, '{"items":"wrong container","matrix":40}'),
        (4, '[{"sku":"root"}]'),
        (5, 'null'),
        (6, NULL)
      AS source(id, json)
    """).write.mode('overwrite').parquet(path)


def _write_common_scalar_variant_parquet(spark, path):
    spark.sql("""
      SELECT id, to_variant_object(named_struct(
        'bool_value', bool_value,
        'float_value', float_value,
        'double_value', double_value)) AS v
      FROM VALUES
        (0, true, CAST(1.25 AS FLOAT), CAST(2.5 AS DOUBLE)),
        (1, false,
          CAST(-1.0 AS FLOAT) * CAST(0.0 AS FLOAT),
          CAST(-1.0 AS DOUBLE) * CAST(0.0 AS DOUBLE)),
        (2, true, CAST('NaN' AS FLOAT), CAST('Infinity' AS DOUBLE))
      AS source(id, bool_value, float_value, double_value)
      UNION ALL
      SELECT 3 AS id, CAST(NULL AS VARIANT) AS v
    """).write.mode('overwrite').parquet(path)


def _write_heterogeneous_variant_parquet(spark, path):
    spark.sql("""
      SELECT id, parse_json(json) AS v
      FROM VALUES
        (0, '{"x":42}'),
        (1, '{"x":"42"}'),
        (2, '{"x":7}'),
        (3, '{"x":true}'),
        (4, '{"x":false}'),
        (5, '{"x":"bad"}'),
        (6, '{"x":null}'),
        (7, '{"y":"missing"}'),
        (8, '{"x":128}'),
        (9, '{"x":32768}'),
        (10, '{"x":2147483648}')
      AS source(id, json)
    """).write.mode('overwrite').parquet(path)


def _write_variant_with_path_parquet(spark, path):
    spark.sql("""
      SELECT parse_json(json) AS v, path
      FROM VALUES
        ('{"x":7}', '$.x'),
        ('{"x":42}', '$.x'),
        ('{}', '$.x')
      AS source(json, path)
    """).write.mode('overwrite').parquet(path)


def _write_variant_if_parquet(spark, path):
    spark.sql("""
      SELECT id, parse_json(left_json) AS left_v, parse_json(right_json) AS right_v
      FROM VALUES
        (0, '{"x":1}', '{"x":10}'),
        (1, '{"x":2}', '{"x":20}'),
        (2, NULL, '{"x":30}'),
        (3, '{"x":4}', NULL)
      AS source(id, left_json, right_json)
    """).write.mode('overwrite').parquet(path)


@incompat
@allow_non_gpu('RDDScanExec')
@ignore_order(local=True)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_cpu_rows_convert_to_gpu():
    def make_rows(spark):
        df = spark.sql("""
          SELECT id, parse_json(json) AS v
          FROM VALUES
            (0, '{"x":7,"s":"a"}'),
            (1, '{"x":42,"s":"longer-value"}'),
            (2, NULL)
          AS source(id, json)
        """)
        return df.collect(), df.schema

    rows, schema = with_cpu_session(make_rows)

    def do_it(spark):
        # A DataFrame backed by local VariantVal rows produces a row-based RDDScanExec.
        return spark.createDataFrame(rows, schema).selectExpr(
            'id',
            "try_variant_get(v, '$.x', 'bigint') AS x",
            "try_variant_get(v, '$.s', 'string') AS s")

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it,
        exist_classes='RDDScanExec,GpuRowToColumnarExec,GpuProjectExec,GpuVariantGet',
        non_exist_classes='HostColumnarToGpu',
        conf={'spark.sql.adaptive.enabled': 'false'},
        require_non_empty=True)


@incompat
@allow_non_gpu('RDDScanExec')
@validate_execs_in_gpu_plan('GpuProjectExec')
@pytest.mark.parametrize('value,metadata,error', [
    pytest.param(b'', b'\x01\x00\x00', 'MALFORMED_VARIANT', id='empty-value'),
    # Spark rejects metadata version 2 for any path, before it reads the path.
    pytest.param(b'\x03\x01\x00\x02\x0c\x01', b'\x02\x00\x00', 'MALFORMED_VARIANT',
                 id='bad-metadata-version'),
    # cuDF reports MISSING_PATH when a path step meets a type ID that Spark does not recognize.
    # The GPU checks the root and path prefixes of missing rows for such headers and falls back.
    pytest.param(b'\xfc', b'\x01\x00\x00', 'UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT',
                 id='unknown-primitive'),
    pytest.param(b'\x44' + b'\x00' * 8, b'\x01\x00\x00', 'UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT',
                 id='unknown-primitive-17'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_malformed_input_preserves_error(value, metadata, error):
    from pyspark.sql.types import VariantVal

    def do_it(spark, require_gpu=False):
        # Local rows preserve the encoded bytes without a Parquet writer validating them.
        # Spark throws for malformed bytes even in try_variant_get.
        df = spark.createDataFrame(
            [(VariantVal(value, metadata),)], 'v variant').selectExpr(
                "try_variant_get(v, '$[0]', 'bigint') AS x")
        if require_gpu:
            # The validate_execs marker checks plan nodes only; this helper also checks
            # expressions. Assert before collection, which is expected to fail.
            spark_jvm().org.apache.spark.sql.rapids.ExecutionPlanCaptureCallback.assertContains(
                df._jdf, 'GpuVariantGet')
        return df.collect()

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true'}
    assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), error)
    assert_spark_exception(
        lambda: with_gpu_session(lambda spark: do_it(spark, require_gpu=True), conf=conf), error)


@incompat
@allow_non_gpu('RDDScanExec')
@ignore_order(local=True)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_array_statuses_and_coercions():
    from pyspark.sql.types import VariantVal

    rows = [(i, VariantVal.parseJson(json) if json is not None else None)
            for i, json in enumerate(['[7]', '[]', '[null]', None, '["42"]', '["bad"]'])]

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.createDataFrame(rows, 'id int, v variant').selectExpr(
            'id', "try_variant_get(v, '$[0]', 'bigint') AS x"),
        exist_classes='GpuRowToColumnarExec,GpuVariantGet',
        conf={'spark.sql.adaptive.enabled': 'false'},
        require_non_empty=True)


@incompat
@allow_non_gpu('FileSourceScanExec', 'ColumnarToRowExec')
@ignore_order(local=True)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_cpu_vectorized_parquet_variant_converts_via_rows(spark_tmp_path):
    data_path = spark_tmp_path + '/CPU_VECTORIZED_VARIANT_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x",
            "try_variant_get(v, '$.y', 'string') AS y")

    conf = dict(_variant_parquet_conf)
    conf.update({
        'spark.sql.adaptive.enabled': 'false',
        'spark.sql.parquet.enableVectorizedReader': 'true',
        # Force a CPU columnar scan while leaving its Variant consumer GPU-eligible.
        'spark.rapids.sql.format.parquet.read.enabled': 'false',
        'spark.sql.variant.pushVariantIntoScan': 'false',
        'spark.sql.variant.allowReadingShredded': 'false',
    })
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it,
        exist_classes=('FileSourceScanExec,ColumnarToRowExec,'
                       'GpuRowToColumnarExec,GpuProjectExec,GpuVariantGet'),
        non_exist_classes='HostColumnarToGpu',
        conf=conf,
        require_non_empty=True)


@incompat
@allow_non_gpu('DataWritingCommandExec', 'WriteFilesExec',
               'ColumnarToRowExec', 'FileSourceScanExec')
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_write_falls_back(spark_tmp_path):
    source_path = spark_tmp_path + '/VARIANT_WRITE_SOURCE'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, source_path))

    def write_data(spark, path):
        spark.read.parquet(source_path).write.mode('overwrite').parquet(path)

    def read_data(spark, path):
        return spark.read.parquet(path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x",
            "try_variant_get(v, '$.y', 'string') AS y",
            "try_variant_get(v, '$.n.inner', 'string') AS inner",
            "try_variant_get(v, '$.n.num', 'int') AS num")

    write_conf = dict(_variant_parquet_conf)
    write_conf.update(_variant_write_conf)
    write_conf['spark.rapids.sql.format.parquet.read.enabled'] = 'false'
    assert_gpu_fallback_write(
        write_data, read_data, spark_tmp_path, ['DataWritingCommandExec', 'WriteFilesExec'],
        conf=write_conf)


@allow_non_gpu('FileSourceScanExec', 'BatchScanExec', 'ColumnarToRowExec')
@incompat
@pytest.mark.parametrize(
    'v1_enabled_list,fallback_class,requires_v2_pushdown', _variant_pushdown_scan_params)
@pytest.mark.skipif(not is_spark_40x(),
                    reason='This test covers Variant scan pushdown on Spark 4.0.x')
def test_parquet_variant_scan_pushdown_falls_back(
        spark_tmp_path, v1_enabled_list, fallback_class, requires_v2_pushdown):
    if requires_v2_pushdown:
        supports_v2_pushdown = spark_jvm().com.nvidia.spark.rapids.shims \
            .ParquetVariantShims.supportsV2VariantPushdown()
        if not supports_v2_pushdown:
            pytest.skip('The selected shim does not support V2 Variant scan pushdown')

    data_path = spark_tmp_path + '/VARIANT_SCAN_PUSHDOWN_FALLBACK_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x",
            "try_variant_get(v, '$.y', 'string') AS y")

    read_conf = dict(_variant_parquet_conf)
    read_conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    read_conf['spark.sql.variant.pushVariantIntoScan'] = 'true'
    # TODO(#14251): Replace this fallback assertion when pushed Variant scans run on GPU.
    assert_gpu_fallback_collect(
        do_it, fallback_class, conf=read_conf)


@allow_non_gpu('FileSourceScanExec', 'ColumnarToRowExec')
@incompat
@pytest.mark.skipif(not is_spark_411_or_later(),
                    reason='Variant scan pushdown is available in Spark 4.1.1+')
def test_parquet_variant_shredding_and_scan_pushdown_fall_back(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_SCAN_PUSHDOWN_FALLBACK_PARQUET'
    write_conf = {'spark.sql.variant.writeShredding.enabled': 'true'}
    with_cpu_session(
        lambda spark: _write_variant_parquet(spark, data_path), conf=write_conf)

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x",
            "try_variant_get(v, '$.y', 'string') AS y")

    read_conf = dict(_variant_parquet_conf)
    read_conf['spark.sql.variant.pushVariantIntoScan'] = 'true'
    read_conf['spark.sql.variant.allowReadingShredded'] = 'true'
    # TODO(#14251): Replace this fallback assertion when pushed Variant scans run on GPU.
    assert_gpu_fallback_collect(
        do_it, 'FileSourceScanExec', conf=read_conf)


@allow_non_gpu('FileSourceScanExec', 'BatchScanExec', 'ColumnarToRowExec',
               'ProjectExec', 'VariantGet', 'ShuffleExchangeExec')
@incompat
@pytest.mark.parametrize('pushdown_enabled,nested_pass_through,repartition_before_extract', [
    ('true', True, False),
    ('false', False, False),
    ('false', False, True),
], ids=['nested-pass-through', 'pushdown-disabled', 'aqe-query-stage'])
@pytest.mark.parametrize('v1_enabled_list,fallback_class', [
    ('parquet', 'FileSourceScanExec'),
    ('', 'BatchScanExec'),
], ids=['v1', 'v2'])
@pytest.mark.skipif(not is_spark_411_or_later(),
                    reason='Variant shredding is enabled by default in Spark 4.1.1+')
def test_parquet_shredded_raw_variant_scan_falls_back(
        spark_tmp_path, pushdown_enabled, nested_pass_through, repartition_before_extract,
        v1_enabled_list, fallback_class):
    data_path = spark_tmp_path + '/RAW_SHREDDED_VARIANT_SCAN_FALLBACK_PARQUET'

    def write_data(spark):
        spark.sql("""
          SELECT
            parse_json('{"x":7}') AS v,
            named_struct('payload', parse_json('{"x":42}')) AS nested
        """).write.mode('overwrite').parquet(data_path)

    write_conf = {'spark.sql.variant.writeShredding.enabled': 'true'}
    with_cpu_session(write_data, conf=write_conf)

    def do_it(spark):
        df = spark.read.parquet(data_path)
        if nested_pass_through:
            return df.selectExpr('to_json(nested) AS nested')
        if repartition_before_extract:
            df = df.repartition(2)
        return df.selectExpr("try_variant_get(v, '$.x', 'int') AS x")

    read_conf = dict(_variant_parquet_conf)
    read_conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    read_conf['spark.sql.adaptive.enabled'] = 'true'
    read_conf['spark.sql.variant.pushVariantIntoScan'] = pushdown_enabled
    read_conf['spark.sql.variant.allowReadingShredded'] = 'true'
    assert_gpu_fallback_collect(
        do_it, fallback_class, conf=read_conf)


@allow_non_gpu('FileSourceScanExec', 'BatchScanExec', 'ColumnarToRowExec',
               'ProjectExec', 'VariantGet')
@incompat
@pytest.mark.parametrize('v1_enabled_list,fallback_class', [
    ('parquet', 'FileSourceScanExec'),
    ('', 'BatchScanExec'),
], ids=['v1', 'v2'])
@pytest.mark.skipif(not is_spark_411_or_later(),
                    reason='Variant shredding is enabled by default in Spark 4.1.1+')
def test_parquet_shredded_variant_aggregate_returns_to_gpu(
        spark_tmp_path, v1_enabled_list, fallback_class):
    data_path = spark_tmp_path + '/SHREDDED_VARIANT_AGGREGATE_PARQUET'
    write_conf = {'spark.sql.variant.writeShredding.enabled': 'true'}
    with_cpu_session(
        lambda spark: _write_variant_parquet(spark, data_path), conf=write_conf)

    def do_it(spark):
        return spark.read.parquet(data_path) \
            .selectExpr("try_variant_get(v, '$.x', 'int') AS x") \
            .selectExpr('sum(x) AS total')

    read_conf = dict(_variant_parquet_conf)
    read_conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    read_conf['spark.sql.adaptive.enabled'] = 'true'
    read_conf['spark.sql.variant.pushVariantIntoScan'] = 'false'
    read_conf['spark.sql.variant.allowReadingShredded'] = 'true'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it,
        exist_classes=f'{fallback_class},ProjectExec,GpuHashAggregateExec',
        non_exist_classes='GpuVariantGet',
        conf=read_conf)


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_string(spark_tmp_path, v1_enabled_list):
    data_path = spark_tmp_path + '/VARIANT_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    read_conf = dict(_variant_parquet_conf)
    read_conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.y', 'string') AS y"),
        exist_classes='GpuVariantGet',
        conf=read_conf)


@pytest.mark.parametrize('field_name,target_type', [
    ('x', 'tinyint'),
    ('x', 'smallint'),
    ('x', 'int'),
    ('x', 'bigint'),
    ('s', 'tinyint'),
    ('s', 'smallint'),
    ('s', 'int'),
    ('s', 'bigint'),
    ('i', 'int'),
    ('i', 'bigint'),
    ('l', 'bigint'),
    ('m', 'tinyint'),
    ('m', 'smallint'),
    ('m', 'int'),
    ('m', 'bigint')
], ids=idfn)
@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_integral_targets(spark_tmp_path, field_name, target_type):
    data_path = spark_tmp_path + '/VARIANT_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            f"try_variant_get(v, '$.{field_name}', '{target_type}') AS x"),
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_nested_object_path(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.n.inner', 'string') AS inner",
            "try_variant_get(v, '$.n.num', 'int') AS num"),
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_nested_struct_variant_try_get(spark_tmp_path):
    data_path = spark_tmp_path + '/NESTED_STRUCT_VARIANT_PARQUET'

    def write_data(spark):
        spark.sql("""
          SELECT id, named_struct('payload', parse_json(json)) AS nested
          FROM VALUES
            (0, '{"x":7}'),
            (1, '{"x":42}'),
            (2, '{}')
          AS source(id, json)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write_data)

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "id",
            "try_variant_get(nested.payload, '$.x', 'int') AS x").orderBy("id"),
        conf=_variant_parquet_conf)


@incompat
@allow_non_gpu_conditional(is_not_utc(), 'ProjectExec', 'VariantGet')
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_nested_array_map_variant_try_get(spark_tmp_path):
    data_path = spark_tmp_path + '/NESTED_ARRAY_MAP_VARIANT_PARQUET'

    def write_data(spark):
        spark.sql("""
          SELECT id,
            array(parse_json(object_json), parse_json(array_json)) AS items,
            map('object', parse_json(object_json), 'array', parse_json(array_json)) AS attributes
          FROM VALUES
            (0, '{"x":7}', '[11]'),
            (1, '{}', '[]'),
            (2, NULL, 'null')
          AS source(id, object_json, array_json)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write_data)

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "id",
            "try_variant_get(items[0], '$.x', 'int') AS array_object_x",
            "try_variant_get(items[1], '$[0]', 'int') AS array_value",
            "try_variant_get(attributes['object'], '$.x', 'int') AS map_object_x",
            "try_variant_get(attributes['array'], '$[0]', 'int') AS map_array_value"),
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_null_variant_rows(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_NULL_PARQUET'

    def write_data(spark):
        spark.sql("""
          SELECT parse_json('{"x":7,"y":"hi"}') AS v
          UNION ALL
          SELECT parse_json(NULL) AS v
          UNION ALL
          SELECT parse_json('{"x":42}') AS v
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write_data)

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x",
            "try_variant_get(v, '$.y', 'string') AS y"),
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_null_and_missing_fields(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_NULL_FIELDS_PARQUET'

    def write_data(spark):
        spark.sql("""
          SELECT parse_json('{"x":null,"n":null,"scalar":5}') AS v
          UNION ALL
          SELECT parse_json('{"n":{"inner":"deep"},"scalar":{"inner":9}}') AS v
          UNION ALL
          SELECT parse_json('{"x":7}') AS v
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write_data)

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x",
            "try_variant_get(v, '$.missing', 'string') AS missing",
            "try_variant_get(v, '$.n.inner', 'string') AS nested",
            "try_variant_get(v, '$.scalar.inner', 'int') AS scalar_nested"),
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_with_non_ascii_keys(spark_tmp_path):
    # Spark sorts object keys in UTF-16 order and cuDF searches them in UTF-8 byte order. The two
    # orders differ only among non-ASCII keys, and every ASCII key sorts before them in both, so a
    # lookup by a supported (ASCII) path finds the same field as Spark.
    data_path = spark_tmp_path + '/VARIANT_NON_ASCII_KEYS_PARQUET'

    def write_data(spark):
        spark.sql("""
          SELECT parse_json(json) AS v
          FROM VALUES
            ('{"\\uFF21":2,"\\uD83D\\uDE00":1,"id":3,"z":{"\\uFFFD":0,"\\uD800\\uDC00":1,"id":4}}'),
            ('{"\\uD83D\\uDE00":1,"\\uFF21":2}'),
            ('{"id":5,"\\uFF49\\uFF44":6,"z":{"\\uD83D\\uDE00":7}}')
          AS source(json)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write_data)

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.id', 'bigint') AS id",
            "try_variant_get(v, '$.z.id', 'int') AS nested_id",
            "try_variant_get(v, '$.missing', 'string') AS missing"),
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_integral_boundaries(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_INTEGRAL_BOUNDARIES_PARQUET'

    def write_data(spark):
        spark.sql("""
          SELECT parse_json(
            '{"bmin":-128,"bmax":127,"smin":-32768,"smax":32767,' ||
            '"imin":-2147483648,"imax":2147483647,' ||
            '"lmin":-9223372036854775808,"lmax":9223372036854775807,' ||
            '"byte_overflow":128,"short_overflow":32768,' ||
            '"int_overflow":2147483648,' ||
            '"byte_underflow":-129,"short_underflow":-32769,' ||
            '"int_underflow":-2147483649}') AS v
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write_data)

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.bmin', 'tinyint') AS bmin",
            "try_variant_get(v, '$.bmin', 'int') AS bmin_as_int",
            "try_variant_get(v, '$.bmin', 'bigint') AS bmin_as_bigint",
            "try_variant_get(v, '$.bmax', 'tinyint') AS bmax",
            "try_variant_get(v, '$.smin', 'smallint') AS smin",
            "try_variant_get(v, '$.smin', 'int') AS smin_as_int",
            "try_variant_get(v, '$.smin', 'bigint') AS smin_as_bigint",
            "try_variant_get(v, '$.smax', 'smallint') AS smax",
            "try_variant_get(v, '$.imin', 'int') AS imin",
            "try_variant_get(v, '$.imin', 'bigint') AS imin_as_bigint",
            "try_variant_get(v, '$.imax', 'int') AS imax",
            "try_variant_get(v, '$.lmin', 'bigint') AS lmin",
            "try_variant_get(v, '$.lmax', 'bigint') AS lmax",
            "try_variant_get(v, '$.byte_overflow', 'tinyint') AS byte_overflow",
            "try_variant_get(v, '$.short_overflow', 'smallint') AS short_overflow",
            "try_variant_get(v, '$.int_overflow', 'int') AS int_overflow",
            "try_variant_get(v, '$.byte_underflow', 'tinyint') AS byte_underflow",
            "try_variant_get(v, '$.short_underflow', 'smallint') AS short_underflow",
            "try_variant_get(v, '$.int_underflow', 'int') AS int_underflow"),
        exist_classes='GpuVariantGet',
        conf=_variant_parquet_conf)


@incompat
@allow_non_gpu('Or', 'IsNull', 'GreaterThanOrEqual')
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_pass_through_filter_project(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_PASS_THROUGH_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path)
            .selectExpr("v", "try_variant_get(v, '$.x', 'int') AS x")
            .filter("x IS NULL OR x >= 7")
            .selectExpr(
                "try_variant_get(v, '$.n.inner', 'string') AS inner",
                "try_variant_get(v, '$.m', 'bigint') AS m")
            .orderBy("inner", "m"),
        conf=_variant_parquet_conf)


@incompat
@allow_non_gpu('And', 'IsNotNull', 'GreaterThan')
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_direct_filter(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_FILTER_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path)
            .filter("try_variant_get(v, '$.x', 'int') > 10")
            .selectExpr("try_variant_get(v, '$.x', 'int') AS x")
            .orderBy("x"),
        conf=_variant_parquet_conf)


@incompat
@allow_non_gpu('HashAggregateExec', 'ShuffleExchangeExec')
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_aggregate(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_AGGREGATE_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "sum(try_variant_get(v, '$.x', 'int')) AS total"),
        conf=_variant_parquet_conf)


@incompat
@ignore_order(local=True)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_heterogeneous_values(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_HETEROGENEOUS_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_heterogeneous_variant_parquet(spark, data_path))

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "id",
            "try_variant_get(v, '$.x', 'tinyint') AS byte_value",
            "try_variant_get(v, '$.x', 'smallint') AS short_value",
            "try_variant_get(v, '$.x', 'int') AS int_value",
            "try_variant_get(v, '$.x', 'bigint') AS long_value",
            "try_variant_get(v, '$.x', 'boolean') AS boolean_value",
            "try_variant_get(v, '$.x', 'float') AS float_value",
            "try_variant_get(v, '$.x', 'double') AS double_value",
            "try_variant_get(v, '$.x', 'string') AS string_value"),
        exist_classes='GpuVariantGet',
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_before_shuffle(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_SHUFFLE_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x",
            "try_variant_get(v, '$.n.inner', 'string') AS inner").repartition(2)
            .orderBy("x", "inner"),
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_if(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_IF_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_if_parquet(spark, data_path))

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.read.parquet(data_path)
            .selectExpr("id", "IF(id % 2 = 0, left_v, right_v) AS selected_v")
            .selectExpr(
                "id",
                "try_variant_get(selected_v, '$.x', 'int') AS x")
            .orderBy("id"),
        exist_classes='GpuIf',
        conf=_variant_parquet_conf)


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_array_paths(spark_tmp_path, v1_enabled_list):
    data_path = spark_tmp_path + '/VARIANT_ARRAY_PATH_PARQUET'
    read_conf = dict(_variant_parquet_conf)
    read_conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    _with_cpu_variant_session(lambda spark: _write_array_variant_parquet(spark, data_path))

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            'id',
            "try_variant_get(v, '$.items[0].sku', 'string') AS first_sku",
            "try_variant_get(v, '$.items[1].qty', 'bigint') AS second_qty",
            "try_variant_get(v, '$.matrix[0][1]', 'int') AS matrix_value",
            "try_variant_get(v, '$[0].sku', 'string') AS root_sku",
            "try_variant_get(v, '$.items[99].sku', 'string') AS out_of_bounds",
            "try_variant_get(v, '$.items[0][0]', 'int') AS wrong_container")
            .orderBy('id'),
        exist_classes='GpuVariantGet',
        conf=read_conf)


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_common_scalar_targets(spark_tmp_path, v1_enabled_list):
    data_path = spark_tmp_path + '/VARIANT_COMMON_SCALAR_PARQUET'
    read_conf = dict(_variant_parquet_conf)
    read_conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    _with_cpu_variant_session(
        lambda spark: _write_common_scalar_variant_parquet(spark, data_path))

    def do_it(spark):
        return (spark.read.parquet(data_path).selectExpr(
            'id',
            "try_variant_get(v, '$.bool_value', 'boolean') AS bool_value",
            "try_variant_get(v, '$.float_value', 'float') AS float_value",
            "try_variant_get(v, '$.double_value', 'double') AS double_value",
            "try_variant_get(v, '$.float_value', 'double') AS float_as_double",
            "try_variant_get(v, '$.double_value', 'float') AS double_as_float")
            .orderBy('id'))

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it,
        exist_classes='GpuVariantGet',
        conf=read_conf)

    (from_cpu, _), (from_gpu, _) = run_with_cpu_and_gpu(
        do_it, 'COLLECT_WITH_DATAFRAME', conf=read_conf)
    assert_equal_with_signed_zero(from_cpu, from_gpu)


@allow_non_gpu('ProjectExec', 'VariantGet')
@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_non_literal_path_falls_back(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_NON_LITERAL_PATH_FALLBACK_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_with_path_parquet(spark, data_path))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, path, 'int') AS x")

    assert_gpu_fallback_collect(do_it, 'VariantGet', conf=_variant_parquet_conf)


@allow_non_gpu('ProjectExec', 'VariantGet')
@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_quoted_path_falls_back(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_QUOTED_PATH_FALLBACK_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$[\"x\"]', 'int') AS x")

    assert_gpu_fallback_collect(do_it, 'VariantGet', conf=_variant_parquet_conf)


@allow_non_gpu('ProjectExec', 'VariantGet')
@incompat
@pytest.mark.parametrize('target_type', ['int', 'decimal(9,2)'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_get_strict_mode_falls_back(spark_tmp_path, target_type):
    data_path = spark_tmp_path + '/VARIANT_STRICT_MODE_FALLBACK_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            f"variant_get(v, '$.x', '{target_type}') AS x")

    assert_gpu_fallback_collect(do_it, 'VariantGet', conf=_variant_parquet_conf)


@allow_non_gpu('ProjectExec', 'VariantGet')
@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_unsupported_target_type_falls_back(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_TARGET_TYPE_FALLBACK_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'date') AS date_value")

    assert_gpu_fallback_collect(do_it, 'VariantGet', conf=_variant_parquet_conf)


@allow_non_gpu('ProjectExec', 'VariantGet')
@incompat
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_cpu_bridge_disabled_falls_back(spark_tmp_path):
    data_path = spark_tmp_path + '/VARIANT_CPU_BRIDGE_DISABLED_FALLBACK_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_variant_parquet(spark, data_path))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            "try_variant_get(v, '$.x', 'int') AS x")

    conf = dict(_variant_parquet_conf)
    conf['spark.rapids.sql.expression.cpuBridge.enabled'] = 'false'
    assert_gpu_fallback_collect(do_it, 'VariantGet', conf=conf)


# Deliberately cover both physical output-width boundaries and the guard-scale boundary.
# The source decimals include enough significant digits to exercise decimal4/8/16 encodings;
# raw-width and internal no-bridge assertions live in GpuVariantDecimalSuite.
_decimal_target_cases = [
    pytest.param(1, 0, 9, 2, ['0.49', '0.50', '-0.50', '9.50'], id='p1-s0'),
    pytest.param(9, 2, 9, 3, ['123456.789', '9.995', '-9.995', '999999.999'], id='p9-s2'),
    pytest.param(9, 6, 9, 2, ['1.25', '-1.25', '123.45', '0.01'], id='upscale-s2-to-s6'),
    pytest.param(10, 1, 18, 2,
                 ['1234567890123456.78', '9.95', '-9.95', '999999999.95'], id='p10-s1'),
    pytest.param(18, 0, 18, 2,
                 ['1234567890123456.78', '0.50', '-0.50', '9999999999999999.99'], id='p18-s0'),
    pytest.param(38, 0, 38, 1,
                 ['9' * 37 + '.4', '9' * 37 + '.5', '-' + '9' * 37 + '.5', '2.5', '-2.5'],
                 id='p38-s0-native-rounding'),
    pytest.param(19, 18, 38, 20,
                 ['0.12345678901234567895', '-0.12345678901234567895',
                  '9.99999999999999999995'], id='p19-s18'),
    pytest.param(38, 37, 38, 38,
                 ['0.' + '9' * 38, '-0.' + '9' * 38, '0.' + '0' * 37 + '5'], id='p38-s37'),
    pytest.param(38, 38, 38, 38,
                 ['0.' + '9' * 38, '-0.' + '9' * 38, '0.' + '0' * 37 + '1'], id='p38-s38'),
]


def _assert_decimal_bridge(gpu_plan, expected_fallback):
    projects = [node for node in collect_plan_nodes(gpu_plan, include_wrapped=True,
                                                   deduplicate=True)
                if node.getClass().getSimpleName() == 'GpuProjectExec']
    assert projects, 'Expected a GPU project evaluating the decimal expression'
    processing = [plan_metric(node, 'cpuBridgeProcessingTime') for node in projects]
    assert all(value is not None for value in processing), 'Missing DEBUG CPU bridge metrics'
    if expected_fallback:
        assert any(value > 0 for value in processing), 'Expected decimal CPU bridge execution'
    else:
        for node in projects:
            assert_metric_unset_or_zero(node, 'cpuBridgeProcessingTime')
            assert_metric_unset_or_zero(node, 'cpuBridgeWaitTime')


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.parametrize('precision,scale,source_precision,source_scale,values', _decimal_target_cases)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_decimal_targets(
        spark_tmp_path, v1_enabled_list, precision, scale, source_precision, source_scale, values):
    from pyspark.sql.types import DecimalType

    data_path = spark_tmp_path + '/VARIANT_DECIMAL_TARGET_PARQUET'
    literals = ','.join(f"({i}, '{value}')" for i, value in enumerate(values))

    def write(spark):
        spark.sql(f"""
          SELECT id, to_variant_object(named_struct(
            'x', CAST(value AS DECIMAL({source_precision},{source_scale})))) AS v
          FROM VALUES {literals} AS source(id, value)
          UNION ALL SELECT {len(values)}, CAST(NULL AS VARIANT)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        df = spark.read.parquet(data_path).selectExpr(
            'id', f"try_variant_get(v, '$.x', 'decimal({precision},{scale})') AS x")
        assert df.schema['x'].dataType == DecimalType(precision, scale)
        return df.orderBy('id')

    conf = dict(_variant_parquet_conf)
    conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    conf['spark.rapids.sql.metrics.level'] = 'DEBUG'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=conf, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, False))


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_decimal_nested_gpu_decode(spark_tmp_path, v1_enabled_list):
    data_path = spark_tmp_path + '/VARIANT_DECIMAL_NESTED_GPU_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, parse_json(json) AS v FROM VALUES
            (0, '{"items":[{"x":9.995}],"a":{"b":1.25}}'),
            (1, '{"items":[{"x":-9.995}],"a":{"b":-1.25}}'),
            (2, '{"items":[{"x":12.345}],"a":{"b":123.45}}'),
            (3, NULL)
          AS source(id, json)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.items[0].x', 'decimal(9,2)') AS rounded",
            "try_variant_get(v, '$.a.b', 'decimal(9,6)') AS upscaled").orderBy('id')

    conf = dict(_variant_parquet_conf)
    conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    conf['spark.rapids.sql.metrics.level'] = 'DEBUG'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=conf, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, False))


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_decimal_guard_overflow(spark_tmp_path, v1_enabled_list):
    data_path = spark_tmp_path + '/VARIANT_DECIMAL_GUARD_OVERFLOW_PARQUET'

    def write(spark):
        # Decimal payloads, not JSON exponent literals (which parse_json encodes as doubles).
        # Both signs fit the final decimal(38,0), but not the scale1 rounding intermediate of the
        # raw route; the fused decimal decode needs no intermediate, so no row needs the bridge.
        spark.sql("""
          SELECT id, to_variant_object(named_struct(
            'x', CAST(value AS DECIMAL(38,0)))) AS v
          FROM VALUES
            (0, '50000000000000000000000000000000000000'),
            (1, '-50000000000000000000000000000000000000')
          AS source(id, value)
          UNION ALL SELECT 2, CAST(NULL AS VARIANT)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.x', 'decimal(38,0)') AS x").orderBy('id')

    conf = dict(_variant_parquet_conf)
    conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    conf['spark.rapids.sql.metrics.level'] = 'DEBUG'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=conf, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, False))


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_try_get_decimal_mixed_nested_coercions(spark_tmp_path, v1_enabled_list):
    from pyspark.sql.types import DecimalType

    data_path = spark_tmp_path + '/VARIANT_DECIMAL_MIXED_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, parse_json(json) AS v FROM VALUES
            (0, '{"items":[{"x":9.995}]}'),
            (1, '{"items":[{"x":-9.995}]}'),
            (2, '{"items":[{"x":"12.345"}]}'),
            (3, '{"items":[{"x":12}]}'),
            (4, '{"items":[{"x":true}]}'),
            (5, '{"items":[{"x":"bad"}]}'),
            (6, '{"items":[{"x":null}]}'),
            (7, '{"items":[{}]}'),
            (8, '{"items":[]}'),
            (9, '{"items":[{"x":1e100}]}'),
            (10, 'null'), (11, NULL)
          AS source(id, json)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        df = spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.items[0].x', 'decimal(3,2)') AS narrow",
            "try_variant_get(v, '$.items[0].x', 'decimal(19,2)') AS wide")
        assert df.schema['narrow'].dataType == DecimalType(3, 2)
        assert df.schema['wide'].dataType == DecimalType(19, 2)
        return df.orderBy('id')

    conf = dict(_variant_parquet_conf)
    conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    conf['spark.rapids.sql.metrics.level'] = 'DEBUG'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=conf, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, True))


def _decimal_array_bytes(width, scale, coefficient):
    # Primitive decimal4/8/16 headers, followed by unsigned scale and little-endian coefficient.
    payload = bytes([{4: 32, 8: 36, 16: 40}[width], scale]) + coefficient.to_bytes(
        width, byteorder='little', signed=True)
    return bytes([3, 1, 0, len(payload)]) + payload


@incompat
@allow_non_gpu('RDDScanExec')
@pytest.mark.parametrize('scale', [2, 38])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_decimal_encoded_widths(scale):
    from pyspark.sql.types import DecimalType, VariantVal

    # Explicit bytes guarantee each source width independently of Spark builder minimization.
    values = [(4, 9, 123456789), (8, 18, 123456789012345678),
              (16, 38, 10 ** 38 - 1), (16, 38, -(10 ** 38 - 1)), (16, 37, 10 ** 36)]
    rows = [(i, VariantVal(_decimal_array_bytes(*value), b'\x01\x00\x00'))
            for i, value in enumerate(values)] + [(len(values), None)]

    def do_it(spark):
        df = spark.createDataFrame(rows, 'id int, v variant').selectExpr(
            'id', f"try_variant_get(v, '$[0]', 'decimal(38,{scale})') AS x")
        assert df.schema['x'].dataType == DecimalType(38, scale)
        return df.orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuRowToColumnarExec,GpuProjectExec,GpuVariantGet',
        conf={'spark.sql.adaptive.enabled': 'false',
              'spark.rapids.sql.metrics.level': 'DEBUG'}, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, False))


@incompat
@allow_non_gpu('RDDScanExec')
@validate_execs_in_gpu_plan('GpuProjectExec')
@pytest.mark.parametrize('value', [
    pytest.param(_decimal_array_bytes(4, 9, 10 ** 9), id='decimal4-invalid-precision'),
    pytest.param(_decimal_array_bytes(4, 9, -(10 ** 9)), id='decimal4-negative-invalid-precision'),
    pytest.param(_decimal_array_bytes(8, 18, 10 ** 18), id='decimal8-invalid-precision'),
    pytest.param(_decimal_array_bytes(16, 38, 10 ** 38), id='decimal16-invalid-precision'),
    pytest.param(_decimal_array_bytes(4, 10, 0), id='decimal4-invalid-scale-zero'),
    pytest.param(_decimal_array_bytes(8, 19, 0), id='decimal8-invalid-scale-zero'),
    pytest.param(_decimal_array_bytes(16, 255, 0), id='unsigned-invalid-scale'),
    pytest.param(bytes([3, 1, 0, 2, 32, 0]), id='truncated-decimal-body'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_malformed_decimal_preserves_error(value):
    from pyspark.sql.types import VariantVal

    def do_it(spark, require_gpu_variant=False):
        # RDDScanExec is required only to inject bytes that a Parquet writer may validate.
        df = spark.createDataFrame(
            [(VariantVal(value, b'\x01\x00\x00'),)], 'v variant').selectExpr(
                "try_variant_get(v, '$[0]', 'decimal(9,0)') AS x")
        if require_gpu_variant:
            # Check expression selection before execution raises the expected malformed error.
            spark_jvm().org.apache.spark.sql.rapids.ExecutionPlanCaptureCallback.assertContains(
                df._jdf, 'GpuVariantGet')
        return df.collect()

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true'}
    assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), 'MALFORMED_VARIANT')
    assert_spark_exception(
        lambda: with_gpu_session(lambda spark: do_it(spark, True), conf=conf), 'MALFORMED_VARIANT')


@incompat
@pytest.mark.parametrize('v1_enabled_list', ['parquet', ''], ids=['v1', 'v2'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_decimal_and_legacy_scalar_projection(spark_tmp_path, v1_enabled_list):
    # This is mixed-projection parity coverage, not proof that every expression avoids the
    # CPU bridge. The decimal-only cases above assert runtime GPU decoding separately.
    data_path = spark_tmp_path + '/VARIANT_DECIMAL_AND_SCALARS_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, to_variant_object(named_struct(
            'd', CAST(value AS DECIMAL(9,3)), 'i', id, 'b', id = 0,
            'f', CAST(id + 0.25 AS FLOAT), 'g', CAST(id - 0.5 AS DOUBLE),
            's', CAST(id AS STRING))) AS v
          FROM VALUES (0, '1.255'), (1, '-9.995') AS source(id, value)
          UNION ALL SELECT 2, parse_json(
            '{"d":"12.345","i":"42","b":true,"f":1.25,"g":-2.5,"s":"mixed"}')
          UNION ALL SELECT 3, parse_json('{"d":null}')
          UNION ALL SELECT 4, parse_json('{}')
          UNION ALL SELECT 5, CAST(NULL AS VARIANT)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.d', 'decimal(9,2)') AS d",
            "try_variant_get(v, '$.i', 'tinyint') AS byte_value",
            "try_variant_get(v, '$.i', 'smallint') AS short_value",
            "try_variant_get(v, '$.i', 'int') AS int_value",
            "try_variant_get(v, '$.i', 'bigint') AS long_value",
            "try_variant_get(v, '$.b', 'boolean') AS b",
            "try_variant_get(v, '$.f', 'float') AS f",
            "try_variant_get(v, '$.g', 'double') AS g",
            "try_variant_get(v, '$.s', 'string') AS s").orderBy('id')

    conf = dict(_variant_parquet_conf)
    conf['spark.sql.sources.useV1SourceList'] = v1_enabled_list
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=conf, require_non_empty=True)


# Extractions over the same input are combined into one GPU evaluation when the projection is
# bound, which happens after the plan is captured, so these tests compare results with
# combining on and off rather than asserting the combined expression in the plan.
_combined_variant_get_key = 'spark.rapids.sql.expression.combined.GpuVariantGet'
_combined_params = [pytest.param(True, id='combined'), pytest.param(False, id='separate')]


def _combined_conf(combined, base=None):
    conf = dict(_variant_parquet_conf if base is None else base)
    conf[_combined_variant_get_key] = str(combined).lower()
    return conf


def _write_multi_field_variant_parquet(spark, path):
    spark.sql("""
      SELECT id, parse_json(json) AS v
      FROM VALUES
        (0, '{"a":{"b":1,"c":"x","d":{"e":2.5}},"k1":1,"k2":"two","k3":3.5,"k4":true,"k5":12.345,"arr":[1,{"q":"r"}],"h":7}'),
        (1, '{"a":{"b":-7,"c":"été","d":{"e":null}},"k1":300,"k2":"","k3":-2.25,"k4":false,"k5":-1.5,"arr":[],"h":"oops"}'),
        (2, '{"a":null,"k1":null,"k2":null,"h":null}'),
        (3, '{}'),
        (4, 'null'),
        (5, NULL),
        (6, '{"a":{"b":"9","c":7},"k1":"42","k2":2,"k3":"1.5","k4":"true","k5":"3.14159","arr":"no","h":12}'),
        (7, '{"a":[1,2],"k1":2147483648,"k5":1e40,"arr":[[1]]}')
      AS source(id, json)
    """).write.mode('overwrite').parquet(path)


_shared_prefix_fields = [
    "try_variant_get(v, '$.a.b', 'int') AS ab",
    "try_variant_get(v, '$.a.c', 'string') AS ac",
    "try_variant_get(v, '$.a.d.e', 'double') AS ade",
    "try_variant_get(v, '$.a.b', 'string') AS ab_string",
]

_disjoint_fields = [
    "try_variant_get(v, '$.k1', 'bigint') AS k1",
    "try_variant_get(v, '$.k2', 'string') AS k2",
    "try_variant_get(v, '$.k3', 'double') AS k3",
    "try_variant_get(v, '$.k4', 'boolean') AS k4",
    "try_variant_get(v, '$.k5', 'decimal(10,2)') AS k5",
    "try_variant_get(v, '$.h', 'int') AS h",
    "try_variant_get(v, '$.missing', 'int') AS missing",
    "try_variant_get(v, '$.arr[1].q', 'string') AS arr_q",
]


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('fields', [
    pytest.param(_shared_prefix_fields[:2], id='shared-2'),
    pytest.param(_shared_prefix_fields, id='shared-4'),
    pytest.param(_disjoint_fields[:2], id='disjoint-2'),
    pytest.param(_disjoint_fields[:4], id='disjoint-4'),
    pytest.param(_disjoint_fields, id='disjoint-8'),
    pytest.param(_shared_prefix_fields + _disjoint_fields, id='mixed-12'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_fields(spark_tmp_path, fields, combined):
    data_path = spark_tmp_path + '/VARIANT_COMBINED_FIELDS_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.read.parquet(data_path).selectExpr('id', *fields).orderBy('id'),
        exist_classes='GpuProjectExec,GpuVariantGet',
        conf=_combined_conf(combined))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('max_paths_per_call', ['1', '3'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_fields_chunked(spark_tmp_path, combined, max_paths_per_call):
    data_path = spark_tmp_path + '/VARIANT_COMBINED_CHUNKED_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    conf = _combined_conf(combined)
    conf['spark.rapids.sql.variant.multiField.maxPathsPerCall'] = max_paths_per_call
    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path)
            .selectExpr('id', *(_shared_prefix_fields + _disjoint_fields)).orderBy('id'),
        conf=conf)


def _write_wide_variant_parquet(spark, path):
    # Three objects of twelve fields each: bigint, string and double values in turn, each
    # missing in some rows and a JSON null in others. Doubles are written in exponent form so
    # that parse_json stores them as doubles rather than decimals.
    def literal(row, g, f):
        v = row * (g * 12 + f + 1)
        return [str(v), '"s{}"'.format(v), '{:.6e}'.format(v / 4.0)][f % 3]

    def row_json(row):
        groups = []
        for g in range(3):
            fields = ['"f{}":{}'.format(f, 'null' if row % (7 + g) == 0 else literal(row, g, f))
                      for f in range(12) if row % (5 + f) != 0]
            groups.append('"g{}":{{{}}}'.format(g, ','.join(fields)))
        return '{' + ','.join(groups) + '}'

    rows = [(i, row_json(i)) for i in range(2048)]
    spark.createDataFrame(rows, 'id long, json string').repartition(2) \
        .selectExpr('id', 'parse_json(json) AS v').write.mode('overwrite').parquet(path)


def _wide_field(g, f):
    # $.g2.f1 holds strings read as int, which needs the CPU for that field alone.
    target = 'int' if (g, f) == (2, 1) else ['bigint', 'string', 'double'][f % 3]
    return "try_variant_get(v, '$.g{0}.f{1}', '{2}') AS g{0}f{1}".format(g, f, target)


# Listed field by field across the objects, so ordering the paths groups the siblings of each
# object.
_wide_fields = [_wide_field(g, f) for f in range(12) for g in range(3)]


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('chunking', [
    pytest.param({}, id='default'),
    pytest.param({'spark.rapids.sql.variant.multiField.maxPathsPerCall': '5'}, id='paths-5'),
    pytest.param({'spark.rapids.sql.variant.multiField.maxExtraBytesPerCall': '40000'},
                 id='bytes-40k'),
    pytest.param({'spark.rapids.sql.batchSizeBytes': '40000'}, id='batch-40k'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_wide_fields(spark_tmp_path, combined, chunking):
    data_path = spark_tmp_path + '/VARIANT_COMBINED_WIDE_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_wide_variant_parquet(spark, data_path))

    conf = _combined_conf(combined)
    conf.update(chunking)
    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr('id', *_wide_fields).orderBy('id'),
        conf=conf)


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_same_path_many_targets(spark_tmp_path, combined):
    data_path = spark_tmp_path + '/VARIANT_COMBINED_SAME_PATH_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            'id',
            "try_variant_get(v, '$.k1', 'int') AS k1_int",
            "try_variant_get(v, '$.k1', 'tinyint') AS k1_byte",
            "try_variant_get(v, '$.k1', 'string') AS k1_string",
            "try_variant_get(v, '$.k1', 'decimal(10,2)') AS k1_decimal",
            "try_variant_get(v, '$.k1', 'double') AS k1_double",
            "try_variant_get(v, '$.k1', 'int') + 1 AS k1_plus_one").orderBy('id'),
        conf=_combined_conf(combined))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_decimal_fields_stay_on_gpu(spark_tmp_path, combined):
    # Every row decodes for both decimal fields, so neither needs the CPU bridge when combined.
    data_path = spark_tmp_path + '/VARIANT_COMBINED_DECIMAL_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, parse_json(json) AS v FROM VALUES
            (0, '{"p":{"x":9.995,"y":1.25},"q":"a"}'),
            (1, '{"p":{"x":-9.995,"y":-1.25},"q":"b"}'),
            (2, NULL)
          AS source(id, json)
        """).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.p.x', 'decimal(9,2)') AS x",
            "try_variant_get(v, '$.p.y', 'decimal(9,6)') AS y",
            "try_variant_get(v, '$.q', 'string') AS q").orderBy('id')

    conf = _combined_conf(combined)
    conf['spark.rapids.sql.metrics.level'] = 'DEBUG'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=conf, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, False))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_decimal_missing_falls_back_alone(spark_tmp_path, combined):
    # The decimal field has a string and a double row, which need the bridge; the other fields
    # do not. Its missing row and Variant null stay on the GPU.
    data_path = spark_tmp_path + '/VARIANT_COMBINED_DECIMAL_MISSING_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    conf = _combined_conf(combined)
    conf['spark.rapids.sql.metrics.level'] = 'DEBUG'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.k5', 'decimal(10,2)') AS k5",
            "try_variant_get(v, '$.a.b', 'int') AS ab",
            "try_variant_get(v, '$.k2', 'string') AS k2").orderBy('id'),
        exist_classes='GpuProjectExec,GpuVariantGet', conf=conf, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, True))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_conditionals(spark_tmp_path, combined):
    # Only the unconditionally evaluated extractions are combined; extractions inside the
    # branches keep their own evaluation, so a branch that is not taken never runs.
    data_path = spark_tmp_path + '/VARIANT_COMBINED_CONDITIONAL_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            'id',
            "CASE WHEN try_variant_get(v, '$.k4', 'boolean') "
            "THEN try_variant_get(v, '$.k1', 'int') "
            "ELSE try_variant_get(v, '$.a.b', 'int') END AS case_value",
            "IF(try_variant_get(v, '$.k1', 'int') > 10, try_variant_get(v, '$.k2', 'string'), "
            "try_variant_get(v, '$.a.c', 'string')) AS if_value",
            "COALESCE(try_variant_get(v, '$.a.b', 'int'), try_variant_get(v, '$.k1', 'int'), "
            "try_variant_get(v, '$.h', 'int')) AS coalesce_value",
            "try_variant_get(v, '$.k3', 'double') AS k3").orderBy('id'),
        conf=_combined_conf(combined))


@incompat
@allow_non_gpu('And', 'IsNotNull', 'GreaterThan', 'Or', 'IsNull')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_filter_project(spark_tmp_path, combined):
    data_path = spark_tmp_path + '/VARIANT_COMBINED_FILTER_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path)
            .filter("try_variant_get(v, '$.k1', 'bigint') > 0 OR "
                    "try_variant_get(v, '$.k2', 'string') IS NULL")
            .selectExpr('id', *_shared_prefix_fields, "try_variant_get(v, '$.k1', 'bigint') AS k1")
            .orderBy('id'),
        conf=_combined_conf(combined))


@incompat
@allow_non_gpu('HashAggregateExec', 'ShuffleExchangeExec')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_aggregate_input(spark_tmp_path, combined):
    data_path = spark_tmp_path + '/VARIANT_COMBINED_AGGREGATE_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    assert_gpu_and_cpu_are_equal_collect(
        lambda spark: spark.read.parquet(data_path).selectExpr(
            "sum(try_variant_get(v, '$.k1', 'bigint')) AS k1_sum",
            "max(try_variant_get(v, '$.a.b', 'int')) AS ab_max",
            "count(try_variant_get(v, '$.a.c', 'string')) AS ac_count",
            "sum(try_variant_get(v, '$.k3', 'double')) AS k3_sum"),
        conf=_combined_conf(combined))


@incompat
@ignore_order(local=True)
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_parquet_variant_combined_grouping_sets(spark_tmp_path, combined):
    data_path = spark_tmp_path + '/VARIANT_COMBINED_GROUPING_SETS_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_multi_field_variant_parquet(spark, data_path))

    def do_it(spark):
        spark.read.parquet(data_path).createOrReplaceTempView('variant_combined_grouping')
        # The extractions run in the projection below the Expand, which cannot carry Variant.
        return spark.sql("""
          SELECT k2, ac, count(*) AS cnt, sum(k1) AS k1_sum
          FROM (SELECT try_variant_get(v, '$.k2', 'string') AS k2,
                       try_variant_get(v, '$.a.c', 'string') AS ac,
                       try_variant_get(v, '$.k1', 'bigint') AS k1
                FROM variant_combined_grouping)
          GROUP BY GROUPING SETS ((k2), (ac), ())
        """)

    assert_gpu_and_cpu_are_equal_collect(do_it, conf=_combined_conf(combined))


@incompat
@allow_non_gpu('RDDScanExec')
@validate_execs_in_gpu_plan('GpuProjectExec')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('value,metadata,error', [
    pytest.param(b'', b'\x01\x00\x00', 'MALFORMED_VARIANT', id='empty-value'),
    pytest.param(b'\x03\x01\x00\x02\x0c\x01', b'\x02\x00\x00', 'MALFORMED_VARIANT',
                 id='bad-metadata-version'),
    pytest.param(b'\x44' + b'\x00' * 8, b'\x01\x00\x00', 'UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT',
                 id='unknown-primitive-17'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_combined_malformed_input_preserves_error(value, metadata, error, combined):
    from pyspark.sql.types import VariantVal

    def do_it(spark):
        # A valid row first, so that the failing row is not the first one in the batch. One
        # partition keeps both rows in that batch.
        rows = [(VariantVal(b'\x03\x01\x00\x02\x0c\x01', b'\x01\x00\x00'),),
                (VariantVal(value, metadata),)]
        df = spark.createDataFrame(
            spark.sparkContext.parallelize(rows, 1), 'v variant').selectExpr(
                "try_variant_get(v, '$[0]', 'bigint') AS x",
                "try_variant_get(v, '$[0].a', 'string') AS y",
                "try_variant_get(v, '$[1]', 'int') AS z")
        return df.collect()

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true',
            _combined_variant_get_key: str(combined).lower()}
    assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), error)
    assert_spark_exception(lambda: with_gpu_session(do_it, conf=conf), error)


@incompat
@allow_non_gpu('RDDScanExec')
@ignore_order(local=True)
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_combined_non_parquet_input_with_default_confs(combined):
    # With Spark's default settings, including scan pushdown on Spark 4.1+, extractions reach
    # the GPU when the Variant does not come straight from a Parquet scan.
    from pyspark.sql.types import VariantVal

    jsons = ['{"a":{"b":1,"c":"x"},"k1":1,"k2":"two","h":7}',
             '{"a":{"b":"9"},"k1":300,"k2":2,"h":"oops"}',
             '{}', 'null', None]
    rows = [(i, VariantVal.parseJson(j) if j is not None else None) for i, j in enumerate(jsons)]

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        lambda spark: spark.createDataFrame(rows, 'id int, v variant').selectExpr(
            'id', *(_shared_prefix_fields[:2] + _disjoint_fields)),
        exist_classes='GpuVariantGet',
        conf={'spark.sql.adaptive.enabled': 'false',
              _combined_variant_get_key: str(combined).lower()},
        require_non_empty=True)


def _and_or_variant_rows():
    from pyspark.sql.types import VariantVal

    # Keys "a" and "b". $.b is an object, or a primitive with type ID 17, which Spark rejects
    # when a path steps into it.
    metadata = b'\x01\x02\x00\x01\x02ab'

    def row(a, b):
        a_bytes = bytes([12, a & 0xff])
        offsets = bytes([0, len(a_bytes), len(a_bytes) + len(b)])
        return VariantVal(b'\x02\x02\x00\x01' + offsets + a_bytes + b, metadata)

    empty_object = b'\x02\x00\x00'
    unknown_primitive = bytes([17 << 2]) + b'\x00' * 8
    return [(0, row(5, empty_object)),
            (1, row(-1, unknown_primitive)),
            (2, row(0, unknown_primitive))]


@incompat
@allow_non_gpu('RDDScanExec')
@ignore_order(local=True)
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('use_filter', [True, False], ids=['filter', 'project'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_combined_keeps_and_or_right_side_lazy(combined, use_filter):
    # Spark evaluates the right side of AND and OR only for rows the left side leaves open, so
    # rows 1 and 2, whose $.b.x and $.b.y Spark would reject, never reach it. Combining must not
    # evaluate those for every row. Each right side appears once, because Spark's own common
    # subexpression elimination evaluates an expression used twice for every row.
    rows = _and_or_variant_rows()
    left = "try_variant_get(v, '$.a', 'int')"
    and_condition = f"{left} > 0 AND try_variant_get(v, '$.b.x', 'int') IS NULL"
    or_condition = f"{left} <= 0 OR try_variant_get(v, '$.b.y', 'int') IS NULL"

    def do_it(spark):
        df = spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), 'id int, v variant')
        if use_filter:
            return df.filter(and_condition).union(df.filter(or_condition)).selectExpr(
                'id', f"{left} AS a", "try_variant_get(v, '$.a', 'string') AS a_string")
        return df.selectExpr('id', f"{and_condition} AS and_value",
                             f"{or_condition} AS or_value", f"{left} AS a",
                             "try_variant_get(v, '$.a', 'string') AS a_string")

    # Constraint propagation adds isnotnull(v) in front of each filter, which runs on the GPU.
    assert_gpu_and_cpu_are_equal_collect(
        do_it,
        conf={'spark.sql.adaptive.enabled': 'false',
              _combined_variant_get_key: str(combined).lower()})


def _assert_no_cpu_bridge(gpu_plan):
    plan = gpu_plan.toString()
    assert 'GpuCpuBridge' not in plan, 'Unexpected CPU bridge in GPU plan:\n' + plan


@incompat
@ignore_order(local=True)
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('query', ['predicate', 'is_not_null', 'is_null', 'project'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_null_checks_run_on_gpu(spark_tmp_path, combined, query):
    # A filter on a Variant field makes Spark add isnotnull(v) to the filter. IS NULL and
    # IS NOT NULL on a Variant column check only the row's own validity, so they run on the GPU
    # rather than through the CPU bridge.
    data_path = spark_tmp_path + '/VARIANT_NULL_CHECK_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, IF(id % 4 = 0, CAST(NULL AS VARIANT),
                        parse_json(IF(id % 3 = 0, '{"b": 1}',
                                      format_string('{"a": %d}', id)))) AS v
          FROM range(200)
        """).repartition(2).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        df = spark.read.parquet(data_path)
        if query == 'predicate':
            return df.filter("try_variant_get(v, '$.a', 'int') > 50").selectExpr(
                'id', "try_variant_get(v, '$.a', 'int') AS a")
        if query == 'is_not_null':
            return df.filter('v IS NOT NULL').selectExpr(
                'id', "try_variant_get(v, '$.a', 'int') AS a")
        if query == 'is_null':
            return df.filter('v IS NULL').selectExpr('id')
        return df.selectExpr('id', 'v IS NULL AS n', 'v IS NOT NULL AS nn')

    conf = dict(_variant_parquet_conf)
    conf[_combined_variant_get_key] = str(combined).lower()
    exist = 'GpuProjectExec' if query == 'project' else 'GpuFilterExec'
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes=exist, conf=conf, require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_no_cpu_bridge(gpu))


# Raw Variant objects for the object field lookup tests. Spark scans objects below 32 fields slot
# by slot, reads each slot's key from the metadata dictionary (an id outside it is malformed) and
# takes the first match; from 32 fields it binary-searches the slots and reads only the probed
# ones. Spark and parse_json never write unsorted or out-of-range ids, so these bytes are built by
# hand, as in the customer probes of NVIDIA/cudf-spark#25454.
_id_metadata = bytes([1, 1, 0, 2]) + b'id'
_aa_id_metadata = bytes([1, 2, 0, 2, 4]) + b'aaid'


def _two_field_object(first_id, second_id):
    # Two INT8 fields, 7 and 8, with the given field ids.
    return bytes([2, 2, first_id, second_id, 0, 2, 4, 12, 7, 12, 8])


_k40_keys = [('k%02d' % i).encode() for i in range(40)]
_k40_metadata = bytes([1, 40] + [3 * i for i in range(41)]) + b''.join(_k40_keys)


def _k40_object(ids):
    # 40 fields; slot i holds the INT8 value i, whatever its id.
    return bytes([2, 40] + list(ids) + [2 * i for i in range(41)] +
                 [b for i in range(40) for b in (12, i)])


_sorted40 = list(range(40))
_object_lookup_params = [
    pytest.param(_id_metadata, _two_field_object(127, 0), '$.z', 'bigint', 'MALFORMED_VARIANT',
                 id='original_invalid_id_missing'),
    pytest.param(_aa_id_metadata, _two_field_object(127, 1), '$.z', 'bigint',
                 'MALFORMED_VARIANT', id='invalid_id_missing'),
    pytest.param(_aa_id_metadata, _two_field_object(1, 0), '$.id', 'bigint', None,
                 id='unsorted_present'),
    pytest.param(_aa_id_metadata, _two_field_object(127, 1), '$.id', 'int', 'MALFORMED_VARIANT',
                 id='all_native_success_invalid_id'),
    pytest.param(_aa_id_metadata, _two_field_object(0, 127), '$.aa', 'bigint', None,
                 id='invalid_id_after_match'),
    # k20 is found through slots 19, 29, 24, 21 and 20.
    pytest.param(_k40_metadata, _k40_object(reversed(_sorted40)), '$.k20', 'bigint', None,
                 id='40_fields_unsorted_present'),
    pytest.param(_k40_metadata, _k40_object(reversed(_sorted40)), '$.k05', 'bigint', None,
                 id='40_fields_unsorted_not_probed'),
    pytest.param(_k40_metadata, _k40_object([99] + _sorted40[1:]), '$.k20', 'bigint', None,
                 id='40_fields_invalid_id_not_probed'),
    pytest.param(_k40_metadata, _k40_object(_sorted40[:29] + [99] + _sorted40[30:]), '$.k20',
                 'bigint', 'MALFORMED_VARIANT', id='40_fields_invalid_id_probed'),
]


@incompat
@allow_non_gpu('RDDScanExec')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('metadata,value,path,target,error', _object_lookup_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_object_lookup_matches_spark(metadata, value, path, target, error,
                                                     combined):
    from pyspark.sql.types import VariantVal

    # A second extraction of the same path makes the projection combinable.
    rows = [(i, VariantVal(value, metadata)) for i in range(4)] + [(4, None)]

    def make_df(spark):
        return spark.createDataFrame(spark.sparkContext.parallelize(rows, 1),
                                     'id int, v variant').selectExpr(
            'id', f"try_variant_get(v, '{path}', '{target}') AS x",
            f"try_variant_get(v, '{path}', 'smallint') AS y")

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true',
            'spark.rapids.sql.metrics.level': 'DEBUG',
            _combined_variant_get_key: str(combined).lower()}
    if error is None:
        # cuDF looks the fields up as Spark does, so no row needs the CPU bridge.
        assert_cpu_and_gpu_are_equal_collect_with_capture(
            make_df, exist_classes='GpuProjectExec,GpuVariantGet', conf=conf,
            require_non_empty=True,
            gpu_plan_assertion=lambda cpu, gpu: _assert_decimal_bridge(gpu, False))
    else:
        def do_it(spark, require_gpu=False):
            df = make_df(spark)
            if require_gpu:
                spark_jvm().org.apache.spark.sql.rapids.ExecutionPlanCaptureCallback \
                    .assertContains(df._jdf, 'GpuVariantGet')
            return df.collect()

        # try_variant_get raises Spark's error for malformed bytes; the GPU hands the batch to
        # the CPU bridge, which raises the same error.
        assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), error)
        assert_spark_exception(
            lambda: with_gpu_session(lambda spark: do_it(spark, require_gpu=True), conf=conf),
            error)


# try_variant_get of a value stored as another type than the target. Spark casts the stored
# value with a TRY cast; the GPU converts every pair below without the CPU bridge: cuDF converts
# the numeric, boolean and decimal pairs and booleans, integers, decimals and UUIDs to STRING,
# the plugin's GPU cast converts strings to booleans and integers, and doubles and floats to
# STRING, and objects, arrays and UUIDs read as anything but STRING are null. Strings read as
# DOUBLE or FLOAT need Java's correctly rounded parse, which the GPU cast does not give, so those
# stay on the CPU. The GPU's text of a double or float is the shortest that reads back as the
# value, which is not always Java 17's (see test_variant_try_get_double_float_string_values).
def _sql_string(s):
    # A SQL expression for a Python string, with control characters through char().
    parts = []
    for c in s:
        if ord(c) < 32 or c in "'\\":
            parts.append(f'char({ord(c)})')
        elif parts and parts[-1].startswith("'"):
            parts[-1] = parts[-1][:-1] + c + "'"
        else:
            parts.append(f"'{c}'")
    if not parts:
        return "''"
    return parts[0] if len(parts) == 1 else 'concat(' + ', '.join(parts) + ')'


_coercion_doubles = ['1.5', '-2.5', '0.0', '-0.0', '1.0E10', '1.0E-5', '3.0E9', '1.0E300', 'NaN',
                     'Infinity', '-Infinity', '0.1', '9.223372036854776E18',
                     '1.2345678901234568E17', '4.9E-324', '2.2250738585072014E-308',
                     '1.7976931348623157E308', '0.30000000000000004', '1.0E7', '9999999.0',
                     '1.0E-3', '1.0E-4', '1.0E21', '127.9', '-128.9', '32767.5', '2147483647.5',
                     '-9.3E18']
_coercion_floats = ['0.1', '1.0E10', '-0.0', '1.0E-5', 'NaN', '-Infinity', '1.23456792E8',
                    '1.0E7', '3.4028235E38', '1.4E-45', '1.6777216E7', '0.001', '1.0E-4', '100.0',
                    '9999999.0', '-1.5', '3.0E9', '127.5']
_coercion_decimals = [('1.50', 5, 2), ('-0.5', 3, 1), ('123456.789', 9, 3), ('0.0000001', 10, 7),
                      ('127.9', 4, 1), ('2147483648.5', 11, 1), ('12345678901.25', 13, 2),
                      ('-32768.99', 7, 2), ('0', 1, 0)]
# Strings each target parses or rejects.
_coercion_strings = ['42', ' 42 ', '\t7\n', '4.2', '1.', '.5', '1e3', '+5', '-0', '-12', '127',
                     '128', '-129', '32767', '32768', '2147483647', '2147483648', '-2147483649',
                     '9223372036854775807', '9223372036854775808', '-9223372036854775808', '',
                     ' ', 'abc', '1_000', '1,5', '1.5f', '1.5D', '+.5e+2', '1e', 'e5', '--1',
                     'true', 'TRUE', 'True', ' yes ', 'Y', 'T', 't', 'no', 'n', 'F', 'false',
                     'fAlSe', '0', '1', '2', 'NaN', 'nan',
                     'Infinity', '-Infinity', '+Infinity', 'inf', '-inf', 'INF', 'Inf',
                     ' 1.5 ', '1.5e-3', '1e-400', '3.4028236e38',
                     ' 1', 'été', '٣', '7 7', '0.1',
                     '3.141592653589793238462643383279', '9007199254740993',
                     '1.0000001788139343', '123456789012345678901234567890', '-1.5e-7',
                     '1.7976931348623157e307', '0.000001', '1e22', '1e23']


def _coercion_sources():
    """(source label, SQL expression of the stored value) for every covered stored type."""
    sources = [('tinyint', 'CAST(42 AS TINYINT)'), ('tinyint', 'CAST(-128 AS TINYINT)'),
               ('smallint', 'CAST(300 AS SMALLINT)'), ('smallint', 'CAST(-32768 AS SMALLINT)'),
               ('int', 'CAST(40000 AS INT)'), ('int', 'CAST(2147483647 AS INT)'),
               ('int', 'CAST(-2147483648 AS INT)'), ('bigint', 'CAST(0 AS BIGINT)'),
               ('bigint', 'CAST(3000000000 AS BIGINT)'),
               ('bigint', 'CAST(9223372036854775807 AS BIGINT)'),
               ('bigint', 'CAST(-9223372036854775808 AS BIGINT)'),
               ('boolean', 'true'), ('boolean', 'false'),
               ('object', "named_struct('a', 1)"), ('array', 'array(1, 2)')]
    sources += [('double', f"CAST('{d}' AS DOUBLE)") for d in _coercion_doubles]
    sources += [('float', f"CAST('{f}' AS FLOAT)") for f in _coercion_floats]
    sources += [('decimal', f"CAST('{d}' AS DECIMAL({p},{s}))") for d, p, s in _coercion_decimals]
    sources += [('string', _sql_string(s)) for s in _coercion_strings]
    return sources


def _write_coercion_variant_parquet(spark, path, sources, partitions=1):
    selects = [f"SELECT {i} AS id, '{src}' AS src, to_variant_object(named_struct('x', {expr})) "
               f"AS v" for i, (src, expr) in enumerate(sources)]
    n = len(sources)
    selects += [f"SELECT {n} AS id, 'variant_null' AS src, parse_json('{{\"x\":null}}') AS v",
                f"SELECT {n + 1} AS id, 'missing' AS src, parse_json('{{\"y\":1}}') AS v",
                f"SELECT {n + 2} AS id, 'sql_null' AS src, CAST(NULL AS VARIANT) AS v"]
    spark.sql(' UNION ALL '.join(selects)).repartition(partitions) \
        .write.mode('overwrite').parquet(path)


_coercion_targets = ['boolean', 'tinyint', 'smallint', 'int', 'bigint', 'float', 'double',
                     'string']

_cast_float_to_string_key = 'spark.rapids.sql.castFloatToString.enabled'


def _assert_cpu_bridge_used(gpu_plan, expected):
    # The bridge of a Variant extraction is created at run time, so it is not in the plan; its
    # metrics show whether a batch used it.
    _assert_no_cpu_bridge(gpu_plan)
    _assert_decimal_bridge(gpu_plan, expected)


def _coercion_conf(combined, extra=None):
    conf = _combined_conf(combined)
    conf['spark.rapids.sql.metrics.level'] = 'DEBUG'
    conf.update(extra or {})
    return conf


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('target', _coercion_targets + ['all'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_other_stored_types_on_gpu(spark_tmp_path, target, combined):
    data_path = spark_tmp_path + '/VARIANT_COERCION_PARQUET'
    _with_cpu_variant_session(
        lambda spark: _write_coercion_variant_parquet(spark, data_path, _coercion_sources()))
    targets = _coercion_targets if target == 'all' else [target]

    def do_it(spark):
        df = spark.read.parquet(data_path)
        # An object or array read as STRING is its JSON and a string read as a float Java's
        # parse, which need the CPU; see below. A double or float read as STRING is not always
        # Java 17's text, so it is compared below, where the texts may differ.
        excluded = set()
        if 'string' in targets:
            excluded |= {'object', 'array', 'double', 'float'}
        if 'float' in targets or 'double' in targets:
            excluded.add('string')
        if excluded:
            df = df.filter('src NOT IN (%s)' % ', '.join(f"'{e}'" for e in sorted(excluded)))
        return df.selectExpr('id', 'src', *[
            f"try_variant_get(v, '$.x', '{t}') AS x_{t}" for t in targets]).orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_coercion_conf(combined),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_drifted_types_on_gpu(spark_tmp_path, combined):
    # Most rows hold the target's type and a few drifted: an int field with numeric and invalid
    # strings, a double field with a few floats and decimals, a boolean field with strings, and
    # a smallint field with objects and arrays. Every batch stays on the GPU.
    data_path = spark_tmp_path + '/VARIANT_DRIFT_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, to_variant_object(named_struct(
            'a', CASE WHEN id % 10 = 3 THEN CAST(CASE id % 4 WHEN 0 THEN ' 42 ' WHEN 1 THEN '4.2'
                        WHEN 2 THEN 'x' ELSE CAST(id * 1000003 AS STRING) END AS VARIANT)
                      WHEN id % 10 = 7 THEN CAST(CAST(id * 3000000000 AS STRING) AS VARIANT)
                      WHEN id % 50 = 11 THEN parse_json('null')
                      ELSE CAST(id * 37 AS VARIANT) END,
            'b', CASE WHEN id % 20 = 1 THEN CAST(CAST(id / 3 AS FLOAT) AS VARIANT)
                      WHEN id % 20 = 2 THEN CAST(CAST(id / 7 AS DECIMAL(12, 4)) AS VARIANT)
                      ELSE CAST(id / 3D AS VARIANT) END,
            'c', CASE WHEN id % 8 = 5 THEN CAST(IF(id % 16 = 5, 'yes', 'no') AS VARIANT)
                      ELSE CAST(id % 3 = 0 AS VARIANT) END,
            'o', CASE WHEN id % 9 = 4 THEN to_variant_object(named_struct('z', id))
                      WHEN id % 9 = 5 THEN CAST(array(id) AS VARIANT)
                      ELSE CAST(CAST(id AS SMALLINT) AS VARIANT) END))
            AS v
          FROM range(2000)
          UNION ALL SELECT 2000, CAST(NULL AS VARIANT)
          UNION ALL SELECT 2001, parse_json('{}')
        """).repartition(3).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id',
            "try_variant_get(v, '$.a', 'bigint') AS a_bigint",
            "try_variant_get(v, '$.a', 'int') AS a_int",
            "try_variant_get(v, '$.a', 'string') AS a_string",
            "try_variant_get(v, '$.b', 'double') AS b_double",
            "try_variant_get(v, '$.b', 'float') AS b_float",
            "try_variant_get(v, '$.c', 'boolean') AS c_boolean",
            "try_variant_get(v, '$.c', 'string') AS c_string",
            "try_variant_get(v, '$.o', 'int') AS o_int",
            "try_variant_get(v, '$.o', 'boolean') AS o_boolean").orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_coercion_conf(combined),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))


# Pairs that keep the CPU bridge: (source label, SQL expression, target, extra conf).
_coercion_bridge_params = [
    pytest.param("named_struct('a', 1, 'b', 'x')", 'string', {}, id='object-string'),
    pytest.param('array(1, 2)', 'string', {}, id='array-string'),
    # Spark reads the payload of these before it decides on null, and raises for a truncated
    # one, which cuDF does not check for a value of another type.
    pytest.param("DATE'2024-01-02'", 'int', {}, id='date-int'),
    pytest.param("CAST('ab' AS BINARY)", 'bigint', {}, id='binary-bigint'),
    pytest.param("TIMESTAMP_NTZ'2024-01-02 03:04:05'", 'double', {}, id='timestamp_ntz-double'),
    pytest.param("TIMESTAMP'2024-01-02 03:04:05'", 'bigint', {}, id='timestamp-bigint'),
    pytest.param("TIMESTAMP'2024-01-02 03:04:05'", 'boolean', {}, id='timestamp-boolean'),
    # No GPU cast of these to STRING.
    pytest.param("DATE'2024-01-02'", 'string', {}, id='date-string'),
    # Doubles and floats read as STRING follow spark.rapids.sql.castFloatToString.enabled, as
    # CAST(double AS STRING) does: disabled, they use the bridge and print Java 17's digits. (The
    # test session disables it by default; it is set here to say so.)
    pytest.param("CAST('1.2345678901234567E17' AS DOUBLE)", 'string',
                 {_cast_float_to_string_key: 'false'}, id='double-string-cast-disabled'),
    pytest.param("CAST('1.23456792E8' AS FLOAT)", 'string', {_cast_float_to_string_key: 'false'},
                 id='float-string-cast-disabled'),
    # The GPU cast from a string to a float is not always Java's correctly rounded parse.
    pytest.param("'1.7976931348623157E307'", 'double', {}, id='string-double'),
    pytest.param("'1.00000017881393432617187499'", 'float', {}, id='string-float'),
    pytest.param("'0x1p3'", 'double', {}, id='hex-string-double'),
    pytest.param("TIMESTAMP'2024-01-02 03:04:05'", 'string', {}, id='timestamp-string'),
    pytest.param("CAST('ab' AS BINARY)", 'string', {}, id='binary-string'),
    # A decimal that cuDF cannot convert with correct rounding; the GPU cast from a decimal is
    # not Java's BigDecimal.doubleValue.
    pytest.param("CAST('12345678901234567.0123456789' AS DECIMAL(38,10))", 'double', {},
                 id='wide-decimal-double'),
]


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('expr,target,extra_conf', _coercion_bridge_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_other_stored_types_use_cpu_bridge(spark_tmp_path, expr, target,
                                                           extra_conf, combined):
    # The batch with the pair uses the CPU bridge and matches Spark; with combining on, the
    # other field of the projection stays on the GPU.
    data_path = spark_tmp_path + '/VARIANT_COERCION_BRIDGE_PARQUET'
    sources = [('bigint', 'CAST(7 AS BIGINT)'), ('pair', expr), ('string', "'8'")]
    _with_cpu_variant_session(
        lambda spark: _write_coercion_variant_parquet(spark, data_path, sources))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', f"try_variant_get(v, '$.x', '{target}') AS x",
            "try_variant_get(v, '$.x', 'bigint') AS x_bigint").orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet',
        conf=_coercion_conf(combined, extra_conf), require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, True))


@incompat
@allow_non_gpu('RDDScanExec')
@validate_execs_in_gpu_plan('GpuProjectExec')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('value', [
    # [date] with the date's payload cut off, read as an int: Spark reads the payload and
    # raises, cuDF reports a type mismatch, so the batch goes to the CPU bridge.
    pytest.param(b'\x03\x01\x00\x01\x2c', id='truncated-date'),
    pytest.param(b'\x03\x01\x00\x01\x3c', id='truncated-binary'),
    # [timestamp in nanoseconds], which Spark 4.0 to 4.2 do not recognize.
    pytest.param(b'\x03\x01\x00\x09\x48' + b'\x00' * 8, id='timestamp-nanos'),
    # [double] and [float] with part of the payload cut off.
    pytest.param(b'\x03\x01\x00\x05\x1c\x00\x00\x00\x00', id='truncated-double'),
    pytest.param(b'\x03\x01\x00\x03\x38\x00\x00', id='truncated-float'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_other_stored_type_errors_preserved(value, combined):
    from pyspark.sql.types import VariantVal

    def do_it(spark):
        rows = [(VariantVal(b'\x03\x01\x00\x02\x0c\x07', b'\x01\x00\x00'),),
                (VariantVal(value, b'\x01\x00\x00'),)]
        return spark.createDataFrame(rows, 'v variant').selectExpr(
            "try_variant_get(v, '$[0]', 'int') AS x",
            "try_variant_get(v, '$[0]', 'string') AS y").collect()

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true',
            _cast_float_to_string_key: 'true',
            _combined_variant_get_key: str(combined).lower()}
    error = 'UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT' if value[4] == 0x48 else 'MALFORMED_VARIANT'
    assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), error)
    assert_spark_exception(lambda: with_gpu_session(do_it, conf=conf), error)


# try_variant_get of a DOUBLE or FLOAT to STRING is Spark's cast, Double.toString or
# Float.toString. The GPU converts these rows with the plugin's cast of a floating-point value to
# a string, as CAST(double AS STRING), when spark.rapids.sql.castFloatToString.enabled is true
# (the default). That cast prints the shortest digits that read back as the value, which Java 17
# does not always print (1.23456789012345664E17, not 1.2345678901234566E17), so where Java 17
# prints more digits the texts are compared by the value they read back as.
def _double_from_bits(h):
    return struct.unpack('>d', bytes.fromhex(h))[0]


def _float_from_bits(h):
    return struct.unpack('>f', bytes.fromhex(h))[0]


def _double_neighbours(x):
    bits = struct.unpack('>q', struct.pack('>d', x))[0]
    return [struct.unpack('>d', struct.pack('>q', bits + k))[0] for k in (-1, 0, 1)]


def _float_neighbours(x):
    bits = struct.unpack('>i', struct.pack('>f', x))[0]
    return [struct.unpack('>f', struct.pack('>i', bits + k))[0] for k in (-1, 0, 1)]


# Values whose Java 17 digits are not the shortest, from cuDF's Java 17 table, and the
# neighbours of 2.0E-3.
_java17_non_shortest_doubles = (
    '437b69b4ba630f34 437b69b4ba630f33 437b69b4ba630f36 437b69b4ba630f32 44b52d02c7e14af6 '
    '447c7e83209e90b2 4376345785d8a001 4376345785d89fff 43abc16d674ec801 43abc16d674ec7fe '
    '43a0e30c2d480caf 43602cf0b0cc567d 43dca5f7c49d14ac 43badaa6ebbf4829 43d1be9ce92923c1 '
    '43df7b1484b8247a 43c76112272fd120 43ab328f61bfd3da 43dfb16df8bcbc2f 43aaefb6cb9ad23c '
    '43a6261367a7a30d 43dcf6d1c1123069 43993f6e65ae58bf 43de3e288a5cc6f6 43d8bbbbe6a17c95 '
    '43a11bde34846ead 43aaff72092ea209 43b9b23b750f122d 43dbd21394104686 43d0a43a8969560b '
    '43d84d9940fa35cb 43ce916920ebdd9d 43cb30e5eeeaf474 43a8bd9e56eeade4 43d477bf47b7d73e '
    '5100000000000000 437d5487d0fd1107 0e80000000000000 43674d77a0000000 0000000000000012'
).split()
_java17_non_shortest_floats = (
    '4ceb79a3 4ceb79a2 4ceb79a0 501502fc 501502f6 5c435e36 5e189c56 58b12bde 5a0a50f3 '
    '522beaf2 53f5fbd8 571d998d 57b5a17c 51b25240 4fd3332f 5bdd5547 5c6bf380 4d6acae6 '
    '5e6d057d 51cce3c2 4edf6d7f 00000004 00000007 00000200 00800000'
).split()


def _double_float_text_values(kind):
    """(stored type, value) pairs of one kind of doubles and floats."""
    if kind == 'specials':
        doubles = [0.0, -0.0, float('nan'), float('inf'), float('-inf')] + [
            _double_from_bits(h) for h in (
                '0000000000000001', '8000000000000001', '0000000000000002', '0000000000000003',
                '000fffffffffffff', '0008000000000000', '00000000000003e8', '0010000000000000',
                '0010000000000001', '7fefffffffffffff', '7feffffffffffffe', 'ffefffffffffffff')]
        floats = [0.0, -0.0, float('nan'), float('inf'), float('-inf')] + [
            _float_from_bits(h) for h in ('00000001', '80000001', '00000002', '007fffff',
                                          '00400000', '00800000', '00800001', '7f7fffff',
                                          'ff7fffff')]
    elif kind == 'boundaries':
        # Plain notation for 1e-3 <= |v| < 1e7, else computerized scientific notation.
        doubles = [v * sign for x in (1e-3, 1e7, 1e-4, 1e8, 1e-2, 1e6)
                   for v in _double_neighbours(x) for sign in (1, -1)]
        floats = [v * sign for x in (1e-3, 1e7, 1e-4, 1e8)
                  for v in _float_neighbours(x) for sign in (1, -1)]
    elif kind == 'non_shortest':
        doubles = [_double_from_bits(h) for h in _java17_non_shortest_doubles] + \
            _double_neighbours(2.0e-3) + [-_double_from_bits(_java17_non_shortest_doubles[0])]
        floats = [_float_from_bits(h) for h in _java17_non_shortest_floats] + \
            _float_neighbours(2.0e-3)
    else:
        # Random bit patterns, every exponent, and realistic values.
        rng = random.Random(20261129)
        doubles = [_double_from_bits('%016x' % rng.getrandbits(64)) for _ in range(300)] + \
            [rng.randint(-10 ** 6, 10 ** 6) / 1000.0 for _ in range(200)]
        floats = [_float_from_bits('%08x' % rng.getrandbits(32)) for _ in range(300)] + \
            [_float_from_bits(struct.pack('>f', rng.randint(-10 ** 5, 10 ** 5) / 100.0).hex())
             for _ in range(200)]
    return [('double', d) for d in doubles] + [('float', f) for f in floats]


def _write_double_float_variant_parquet(spark, path, values):
    from pyspark.sql.types import DoubleType, FloatType, LongType, StringType, StructField, \
        StructType
    schema = StructType([StructField('id', LongType()), StructField('src', StringType()),
                         StructField('d', DoubleType()), StructField('f', FloatType())])
    rows = [(i, src, value if src == 'double' else None, value if src == 'float' else None)
            for i, (src, value) in enumerate(values)]
    # Other stored types, a Variant null, a missing path and a SQL null between them.
    spark.createDataFrame(rows, schema).createOrReplaceTempView('double_float_values')
    n = len(rows)
    spark.sql(f"""
      SELECT id, src, to_variant_object(named_struct('x', CASE src
          WHEN 'double' THEN CAST(d AS VARIANT) ELSE CAST(f AS VARIANT) END)) AS v
        FROM double_float_values
      UNION ALL SELECT {n}, 'bigint', to_variant_object(named_struct('x', CAST(7 AS BIGINT)))
      UNION ALL SELECT {n + 1}, 'decimal',
        to_variant_object(named_struct('x', CAST('-12.50' AS DECIMAL(9, 2))))
      UNION ALL SELECT {n + 2}, 'string', to_variant_object(named_struct('x', '1.5'))
      UNION ALL SELECT {n + 3}, 'boolean', to_variant_object(named_struct('x', true))
      UNION ALL SELECT {n + 4}, 'variant_null', parse_json('{{"x":null}}')
      UNION ALL SELECT {n + 5}, 'missing', parse_json('{{"y":1}}')
      UNION ALL SELECT {n + 6}, 'sql_null', CAST(NULL AS VARIANT)
    """).repartition(2).write.mode('overwrite').parquet(path)


def _significant_digits(text):
    """The number of significant digits of Java's or the GPU's text of a finite value."""
    return len(text.lstrip('-').split('E')[0].replace('.', '').strip('0')) or 1


def _shortest_digits(value, is_float):
    """The fewest significant digits of a text that reads back as the finite `value`."""
    if value == 0:
        return 1
    if is_float:
        target = struct.pack('>f', value)
        return next(p for p in range(1, 10)
                    if struct.pack('>f', float('%.*e' % (p - 1, value))) == target)
    # Python's repr is the shortest text that reads back as the double.
    return _significant_digits(repr(value).upper())


def _reads_back_as(text, value, is_float):
    fmt = '>f' if is_float else '>d'
    parsed = float(text)
    if math.isnan(value):
        return math.isnan(parsed)
    return struct.pack(fmt, parsed) == struct.pack(fmt, value)


def _assert_float_text(cpu_text, gpu_text, value, is_float):
    """
    Spark's text of a double or float, `cpu_text`, and the GPU's: the same, unless Java 17 prints
    more digits than the shortest that read back as `value`, which the GPU prints instead. Returns
    whether they differ.
    """
    assert _reads_back_as(cpu_text, value, is_float), (cpu_text, value)
    if cpu_text == gpu_text:
        return False
    assert math.isfinite(value) and value != 0, (cpu_text, gpu_text)
    shortest = _shortest_digits(value, is_float)
    assert _significant_digits(cpu_text) > shortest, \
        f'GPU {gpu_text} differs from Spark {cpu_text}, which is the shortest text'
    assert _significant_digits(gpu_text) == shortest, (cpu_text, gpu_text)
    assert _reads_back_as(gpu_text, value, is_float), (cpu_text, gpu_text)
    return True


def _float_text_conf(combined, extra=None):
    # The test session disables the GPU cast of a floating-point value to a string by default.
    conf = _coercion_conf(combined, extra)
    conf['spark.rapids.sql.incompatibleOps.enabled'] = 'true'
    conf.setdefault(_cast_float_to_string_key, 'true')
    return conf


def _collect_cpu_and_gpu(do_it, conf):
    """Spark's rows and the GPU's, sorted by the first column, and the GPU's executed plan."""
    def collect(spark, gpu):
        df = do_it(spark)
        rows = df.collect()
        if gpu:
            spark_jvm().org.apache.spark.sql.rapids.ExecutionPlanCaptureCallback \
                .assertContains(df._jdf, 'GpuVariantGet')
        return sorted(rows, key=lambda r: r[0]), df._jdf.queryExecution().executedPlan()
    cpu, _ = with_cpu_session(lambda spark: collect(spark, False), conf=conf)
    gpu, gpu_plan = with_gpu_session(lambda spark: collect(spark, True), conf=conf)
    assert len(cpu) > 0 and len(cpu) == len(gpu)
    return cpu, gpu, gpu_plan


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('kind', ['specials', 'boundaries', 'non_shortest', 'random'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_double_float_string_values(spark_tmp_path, kind, combined):
    # Doubles and floats read as STRING beside the same path read as BIGINT, with the other
    # stored types around them: no batch uses the CPU bridge, a value whose Java 17 text is the
    # shortest has Spark's text, and any other has the shortest text that reads back as it.
    data_path = spark_tmp_path + '/VARIANT_DOUBLE_STRING_PARQUET'
    values = _double_float_text_values(kind)
    _with_cpu_variant_session(
        lambda spark: _write_double_float_variant_parquet(spark, data_path, values))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', 'src', "try_variant_get(v, '$.x', 'string') AS x_string",
            "try_variant_get(v, '$.x', 'bigint') AS x_bigint")

    cpu, gpu, gpu_plan = _collect_cpu_and_gpu(do_it, _float_text_conf(combined))
    _assert_cpu_bridge_used(gpu_plan, False)
    differ = 0
    for c, g in zip(cpu, gpu):
        assert c['id'] == g['id'] and c['x_bigint'] == g['x_bigint'], (c, g)
        if c['src'] in ('double', 'float') and c['x_string'] is not None:
            _, value = values[c['id']]
            differ += _assert_float_text(c['x_string'], g['x_string'], value,
                                         c['src'] == 'float')
        else:
            assert c['x_string'] == g['x_string'], (c, g)
    if kind == 'non_shortest':
        assert differ > 0, 'Expected values whose Java 17 text is not the shortest'


def _float_or_double_text_matches(cpu_text, gpu_text):
    # The texts in one column of the mixed batches, whose stored types vary: the same, or both
    # the text of one double or one float, the GPU's with fewer digits.
    if cpu_text == gpu_text:
        return True
    if cpu_text is None or gpu_text is None:
        return False
    try:
        cpu_value, gpu_value = float(cpu_text), float(gpu_text)
    except ValueError:
        return False
    same = cpu_value == gpu_value or (
        _significant_digits(cpu_text) <= 9 and
        struct.pack('>f', cpu_value) == struct.pack('>f', gpu_value))
    return same and _significant_digits(gpu_text) < _significant_digits(cpu_text)


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_double_float_string_mixed_batches(spark_tmp_path, combined):
    # Fields that drift between doubles, floats, integers, decimals, strings, booleans, Variant
    # nulls and missing rows, over 3 partitions, read as STRING beside other targets that the
    # GPU converts every stored type of $.a to: no batch needs the CPU bridge. $.o.x crosses 1e7
    # and $.s 1e-3, where the notation changes; $.w holds large doubles printed in scientific
    # notation.
    data_path = spark_tmp_path + '/VARIANT_DOUBLE_STRING_DRIFT_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, CASE WHEN id % 13 = 0 THEN parse_json('{"i":1}') ELSE to_variant_object(
            named_struct(
              'a', CASE id % 10 WHEN 0 THEN CAST(id / 7D AS VARIANT)
                                WHEN 1 THEN CAST(CAST(id / 3 AS FLOAT) AS VARIANT)
                                WHEN 2 THEN CAST(id * 1000003 AS VARIANT)
                                WHEN 3 THEN CAST(CAST(id / 8 AS DECIMAL(12, 3)) AS VARIANT)
                                WHEN 4 THEN CAST(CAST(id * 11 AS STRING) AS VARIANT)
                                WHEN 5 THEN parse_json('null')
                                WHEN 6 THEN CAST(id % 4 = 0 AS VARIANT)
                                ELSE CAST(-id * 1.2345678901234567E15D AS VARIANT) END,
              'o', named_struct('x', 9999990D + id / 100D),
              's', CASE WHEN id % 3 = 0 THEN CAST(CAST(id * 1E-6D AS FLOAT) AS VARIANT)
                        ELSE CAST(id * 1E-6D AS VARIANT) END,
              'w', CAST(POW(10D, id % 40) * 1.2345678901234567D AS VARIANT))) END AS v
          FROM range(3000)
          UNION ALL SELECT 3000, CAST(NULL AS VARIANT)
          UNION ALL SELECT 3001, parse_json('{}')
        """).repartition(3).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)
    string_columns = ['a_string', 'o_x_string', 's_string', 'w_string', 'i_string',
                      'missing_string']

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id',
            "try_variant_get(v, '$.a', 'string') AS a_string",
            "try_variant_get(v, '$.a', 'boolean') AS a_boolean",
            "try_variant_get(v, '$.a', 'bigint') AS a_bigint",
            "try_variant_get(v, '$.o.x', 'string') AS o_x_string",
            "try_variant_get(v, '$.o.x', 'double') AS o_x_double",
            "try_variant_get(v, '$.s', 'string') AS s_string",
            "try_variant_get(v, '$.w', 'string') AS w_string",
            "try_variant_get(v, '$.i', 'string') AS i_string",
            "try_variant_get(v, '$.missing', 'string') AS missing_string")

    cpu, gpu, gpu_plan = _collect_cpu_and_gpu(do_it, _float_text_conf(combined))
    _assert_cpu_bridge_used(gpu_plan, False)
    for c, g in zip(cpu, gpu):
        for name in c.asDict():
            if name in string_columns:
                assert _float_or_double_text_matches(c[name], g[name]), (name, c, g)
            else:
                assert c[name] == g[name], (name, c, g)


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('enabled', [True, False], ids=['cast_enabled', 'cast_disabled'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_double_float_string_cast_config(spark_tmp_path, enabled, combined):
    # Doubles and floats whose Java 17 text is the shortest, read as STRING, give Spark's text
    # either way: with spark.rapids.sql.castFloatToString.enabled on the GPU, with no CPU bridge
    # in the plan or run, and with it disabled through the bridge, which runs for these rows.
    data_path = spark_tmp_path + '/VARIANT_DOUBLE_STRING_CONFIG_PARQUET'
    sources = [('double', f"CAST('{d}' AS DOUBLE)") for d in
               ['1.5', '-2.5', '0.1', '1.0E7', '9999999.0', '0.001', '1.0E-4', '1.0E21', 'NaN',
                '-Infinity', '-0.0', '2.2250738585072014E-308', '1.7976931348623157E308']]
    sources += [('float', f"CAST('{f}' AS FLOAT)") for f in
                ['0.1', '1.0E10', '-0.0', '1.0E-5', 'Infinity', '3.4028235E38', '100.0']]
    sources += [('bigint', 'CAST(7 AS BIGINT)'), ('string', "'8'"), ('boolean', 'true')]
    _with_cpu_variant_session(
        lambda spark: _write_coercion_variant_parquet(spark, data_path, sources))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', 'src', "try_variant_get(v, '$.x', 'string') AS x",
            "try_variant_get(v, '$.x', 'bigint') AS x_bigint").orderBy('id')

    # No GpuCpuBridge in the plan either way; the bridge metrics show whether a batch used it.
    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet',
        conf=_coercion_conf(combined, {_cast_float_to_string_key: str(enabled).lower()}),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, not enabled))


@incompat
@allow_non_gpu('RDDScanExec')
@validate_execs_in_gpu_plan('GpuProjectExec')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('value', [
    # [double] and [float] with part of the payload cut off. Spark reads the value before it
    # casts it to STRING, so it raises even in try_variant_get.
    pytest.param(b'\x03\x01\x00\x05\x1c\x00\x00\x00\x00', id='truncated-double'),
    pytest.param(b'\x03\x01\x00\x03\x38\x00\x00', id='truncated-float'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_double_float_string_errors_preserved(value, combined):
    # Only STRING targets, so that the GPU cast of the double or float is what would read it.
    from pyspark.sql.types import VariantVal

    def do_it(spark):
        double = b'\x03\x01\x00\x09\x1c' + struct.pack('<d', 2.5)
        rows = [(VariantVal(double, b'\x01\x00\x00'),),
                (VariantVal(value, b'\x01\x00\x00'),)]
        return spark.createDataFrame(rows, 'v variant').selectExpr(
            "try_variant_get(v, '$[0]', 'string') AS x",
            "try_variant_get(v, '$[1]', 'string') AS y").collect()

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true',
            _cast_float_to_string_key: 'true',
            _combined_variant_get_key: str(combined).lower()}
    assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), 'MALFORMED_VARIANT')
    assert_spark_exception(lambda: with_gpu_session(do_it, conf=conf), 'MALFORMED_VARIANT')


# try_variant_get to DECIMAL(p, s). cuDF decodes a stored decimal as Spark does (HALF_UP, null on
# overflow) and converts integers and booleans with the TRY cast; objects, arrays and UUIDs are
# null. Strings, doubles and floats need Java's BigDecimal, which the GPU casts do not match, and
# dates, timestamps and binaries Spark's payload checks, so those keep the CPU bridge.
_decimal_coercion_targets = [(1, 0), (9, 2), (18, 4), (19, 0), (38, 10), (38, 38)]

_decimal_coercion_decimals = [
    ('0.45', 2, 2), ('0.5', 1, 1), ('-0.5', 1, 1), ('0.15', 2, 2), ('-0.15', 2, 2),
    ('1.005', 4, 3), ('-1.005', 4, 3), ('12.345', 5, 3), ('9.995', 4, 3), ('-9.995', 4, 3),
    ('999999.995', 9, 3), ('9999999.995', 10, 3), ('123456789', 9, 0), ('-999999999', 9, 0),
    ('0.000000001', 9, 9), ('9999999999999999.995', 19, 3), ('999999999999999999', 18, 0),
    ('-999999999999999999', 18, 0), ('9223372036854775807', 19, 0),
    ('-9223372036854775808', 19, 0), ('9999999999999999999', 19, 0),
    ('12345678901234567890.1234567890', 30, 10), ('9' * 38, 38, 0), ('-' + '9' * 38, 38, 0),
    ('0.' + '9' * 38, 38, 38), ('0.' + '0' * 37 + '5', 38, 38), ('-0.' + '0' * 37 + '5', 38, 38),
    ('0', 1, 0), ('0.00', 3, 2)]


def _decimal_coercion_sources():
    """(source label, SQL expression) for every stored type a decimal target keeps on the GPU."""
    sources = [('decimal', f"CAST('{d}' AS DECIMAL({p},{s}))")
               for d, p, s in _decimal_coercion_decimals]
    sources += [('tinyint', 'CAST(42 AS TINYINT)'), ('tinyint', 'CAST(-128 AS TINYINT)'),
                ('smallint', 'CAST(300 AS SMALLINT)'), ('int', 'CAST(2147483647 AS INT)'),
                ('int', 'CAST(-2147483648 AS INT)'), ('int', 'CAST(99999 AS INT)'),
                ('bigint', 'CAST(0 AS BIGINT)'), ('bigint', 'CAST(-10 AS BIGINT)'),
                ('bigint', 'CAST(1000000000 AS BIGINT)'),
                ('bigint', 'CAST(9223372036854775807 AS BIGINT)'),
                ('bigint', 'CAST(-9223372036854775808 AS BIGINT)'),
                ('boolean', 'true'), ('boolean', 'false'),
                ('object', "named_struct('a', 1)"), ('array', 'array(1, 2)')]
    return sources


def _decimal_name(p, s):
    return f'x_decimal_{p}_{s}'


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('target', [f'{p}_{s}' for p, s in _decimal_coercion_targets] + ['all'])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_decimal_targets_on_gpu(spark_tmp_path, target, combined):
    # Decimals with HALF_UP ties and overflow before and after rounding, integers, booleans,
    # objects, arrays, a Variant null, a missing path and a SQL null: no batch needs the bridge.
    data_path = spark_tmp_path + '/VARIANT_DECIMAL_COERCION_PARQUET'
    _with_cpu_variant_session(lambda spark: _write_coercion_variant_parquet(
        spark, data_path, _decimal_coercion_sources()))
    targets = _decimal_coercion_targets if target == 'all' else \
        [tuple(int(x) for x in target.split('_'))]

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr('id', 'src', *[
            f"try_variant_get(v, '$.x', 'decimal({p},{s})') AS {_decimal_name(p, s)}"
            for p, s in targets]).orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_coercion_conf(combined),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_decimal_mixed_batches_on_gpu(spark_tmp_path, combined):
    # Decimal fields that drifted to integers, booleans, objects and Variant nulls, with missing
    # rows and HALF_UP ties, read beside integer, string and boolean fields over 3 partitions.
    data_path = spark_tmp_path + '/VARIANT_DECIMAL_DRIFT_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, CASE WHEN id % 13 = 0 THEN parse_json('{"i":1}') ELSE to_variant_object(
            named_struct(
              'd', CASE WHEN id % 10 = 3 THEN CAST(id * 37 AS VARIANT)
                        WHEN id % 10 = 7 THEN CAST(id % 3 = 0 AS VARIANT)
                        WHEN id % 50 = 11 THEN parse_json('null')
                        WHEN id % 50 = 19 THEN to_variant_object(named_struct('z', id))
                        ELSE CAST(CAST(id / 8 - 60 AS DECIMAL(12, 3)) AS VARIANT) END,
              'e', CASE WHEN id % 7 = 1 THEN CAST(CAST(id * 1000000007 AS DECIMAL(20, 0))
                                                  AS VARIANT)
                        WHEN id % 7 = 2 THEN CAST(CAST(id AS SMALLINT) AS VARIANT)
                        ELSE CAST(CAST(id / 3 - 300 AS DECIMAL(38, 20)) AS VARIANT) END,
              'i', CAST(id AS VARIANT),
              's', CAST(CAST(id - 1000 AS STRING) AS VARIANT),
              'b', CAST(id % 2 = 0 AS VARIANT))) END AS v
          FROM range(2000)
          UNION ALL SELECT 2000, CAST(NULL AS VARIANT)
          UNION ALL SELECT 2001, parse_json('{}')
        """).repartition(3).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id',
            "try_variant_get(v, '$.d', 'decimal(9,2)') AS d_9_2",
            "try_variant_get(v, '$.d', 'decimal(1,0)') AS d_1_0",
            "try_variant_get(v, '$.d', 'decimal(38,38)') AS d_38_38",
            "try_variant_get(v, '$.e', 'decimal(9,2)') AS e_9_2",
            "try_variant_get(v, '$.e', 'decimal(18,4)') AS e_18_4",
            "try_variant_get(v, '$.e', 'decimal(38,10)') AS e_38_10",
            "try_variant_get(v, '$.e', 'decimal(19,0)') AS e_19_0",
            "try_variant_get(v, '$.i', 'int') AS i_int",
            "try_variant_get(v, '$.i', 'decimal(5,1)') AS i_5_1",
            "try_variant_get(v, '$.s', 'bigint') AS s_bigint",
            "try_variant_get(v, '$.b', 'boolean') AS b_boolean",
            "try_variant_get(v, '$.b', 'decimal(1,0)') AS b_1_0").orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_coercion_conf(combined),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))


# Pairs with a decimal target that keep the CPU bridge: (SQL expression, decimal target).
_decimal_bridge_params = [
    # Spark parses a string with java.math.BigDecimal: exponents, surrounding whitespace, a
    # sign, any Unicode digits; the GPU parse differs for some of these.
    pytest.param("'1.5'", (9, 2), id='string-1.5'),
    pytest.param("'1e2'", (9, 2), id='string-1e2'),
    pytest.param("'1.5E-3'", (38, 10), id='string-1.5E-3'),
    pytest.param("' 1.5 '", (9, 2), id='string-spaces'),
    pytest.param("'+'", (9, 2), id='string-plus'),
    pytest.param("'.'", (9, 2), id='string-point'),
    pytest.param("''", (9, 2), id='string-empty'),
    pytest.param("'12.345'", (1, 0), id='string-overflow'),
    pytest.param("'0.125'", (18, 2), id='string-half-up'),
    pytest.param("'\u0661\u0662'", (9, 2), id='string-arabic-digits'),
    pytest.param("'+980.452013675E-12'", (28, 10), id='string-exponent-rounding'),
    # Spark converts the digits of Double.toString; the GPU cast does not.
    pytest.param("CAST('0.1' AS DOUBLE)", (9, 2), id='double-0.1'),
    pytest.param("CAST('1.0E20' AS DOUBLE)", (9, 2), id='double-overflow'),
    pytest.param("CAST('1.005' AS DOUBLE)", (9, 2), id='double-1.005'),
    pytest.param("CAST('NaN' AS DOUBLE)", (9, 2), id='double-nan'),
    pytest.param("CAST('Infinity' AS DOUBLE)", (38, 10), id='double-inf'),
    pytest.param("CAST('5.417633169827369E-4' AS DOUBLE)", (38, 37), id='double-digits'),
    pytest.param("CAST('0.1' AS FLOAT)", (18, 18), id='float-0.1'),
    pytest.param("CAST('1.1' AS FLOAT)", (9, 2), id='float-1.1'),
    # Spark reads the payload of these before it decides on null; a timestamp is castable.
    pytest.param("DATE'2024-01-02'", (9, 2), id='date'),
    pytest.param("TIMESTAMP'2024-01-02 03:04:05'", (18, 4), id='timestamp'),
    pytest.param("TIMESTAMP_NTZ'2024-01-02 03:04:05'", (9, 2), id='timestamp_ntz'),
    pytest.param("CAST('ab' AS BINARY)", (9, 2), id='binary'),
]


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('expr,target', _decimal_bridge_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_decimal_targets_use_cpu_bridge(spark_tmp_path, expr, target, combined):
    # Only the pair needs the bridge: the other rows are a decimal, an integer, a Variant null, a
    # missing path and a SQL null, which stay on the GPU without it (see above).
    data_path = spark_tmp_path + '/VARIANT_DECIMAL_BRIDGE_PARQUET'
    sources = [('decimal', "CAST('1.25' AS DECIMAL(5,2))"), ('pair', expr),
               ('bigint', 'CAST(7 AS BIGINT)')]
    _with_cpu_variant_session(
        lambda spark: _write_coercion_variant_parquet(spark, data_path, sources))
    p, s = target

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', f"try_variant_get(v, '$.x', 'decimal({p},{s})') AS x",
            "try_variant_get(v, '$.z', 'decimal(9,2)') AS z").orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_coercion_conf(combined),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, True))


def _short_string_array_bytes(text):
    # [text] with a short string element.
    data = text.encode('utf-8')
    payload = bytes([(len(data) << 2) | 1]) + data
    return bytes([3, 1, 0, len(payload)]) + payload


@incompat
@allow_non_gpu('RDDScanExec')
@validate_execs_in_gpu_plan('GpuProjectExec')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('value,error', [
    # Decimals that Spark's checkDecimal rejects: more digits or a larger scale than the width
    # allows, and a truncated value. cuDF reports them malformed, so the bridge raises.
    pytest.param(_decimal_array_bytes(4, 0, 1234567890), 'MALFORMED_VARIANT', id='decimal4-10'),
    pytest.param(_decimal_array_bytes(4, 10, 1), 'MALFORMED_VARIANT', id='decimal4-scale10'),
    pytest.param(_decimal_array_bytes(8, 0, 10 ** 18), 'MALFORMED_VARIANT', id='decimal8-19'),
    pytest.param(_decimal_array_bytes(16, 0, 10 ** 38), 'MALFORMED_VARIANT', id='decimal16-39'),
    pytest.param(bytes([3, 1, 0, 4, 32, 1, 5, 0]), 'MALFORMED_VARIANT', id='truncated'),
    # Spark's BigDecimal parse and rescale throw for an exponent they cannot represent, even
    # in a try; the string keeps the bridge, which raises the same error.
    pytest.param(_short_string_array_bytes('1e2147483647'), 'java.lang.ArithmeticException',
                 id='string-huge-exponent'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_decimal_errors_preserved(value, error, combined):
    from pyspark.sql.types import VariantVal

    def do_it(spark):
        rows = [(VariantVal(_decimal_array_bytes(4, 2, 125), b'\x01\x00\x00'),),
                (VariantVal(value, b'\x01\x00\x00'),)]
        return spark.createDataFrame(rows, 'v variant').selectExpr(
            "try_variant_get(v, '$[0]', 'decimal(9,2)') AS x",
            "try_variant_get(v, '$[0]', 'decimal(38,10)') AS y").collect()

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true',
            _combined_variant_get_key: str(combined).lower()}
    assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), error)
    assert_spark_exception(lambda: with_gpu_session(do_it, conf=conf), error)


# try_variant_get to TIMESTAMP. A value stored as TIMESTAMP is decoded by cuDF, and a string is
# Spark's TRY cast of a string to a timestamp in the session time zone, which the plugin's GPU
# cast gives. Booleans, objects and arrays are null. The other stored types keep the CPU bridge:
# TIMESTAMP_NTZ and DATE, which Spark shifts by the session time zone, numbers, which Spark reads
# as seconds, and binaries. Strings whose year Python cannot hold, in any process time zone the
# tests run in, are left to the unit tests.
_timestamp_strings = [
    # ISO 8601 with Z, offsets and zone names.
    '2026-11-29T10:00:00Z', '2026-11-29T10:00:00.123Z', '2026-11-29T10:00:00.000Z',
    '2026-11-29t10:00:00z', '2026-11-29T10:00Z', '2026-11-29T10:00:00 Z', '2026-11-29T10:00:00ZZ',
    '2026-11-29T10:00:00+00:00', '2026-11-29T10:00:00-00:00', '2026-11-29T10:00:00+05:30',
    '2026-11-29T10:00:00-08:00', '2026-11-29T10:00:00+0530', '2026-11-29T10:00:00+05',
    '2026-11-29T10:00:00+14:00', '2026-11-29T10:00:00-18:00', '2026-11-29T10:00:00+19:00',
    '2026-11-29T10:00:00UTC', '2026-11-29T10:00:00 UTC', '2026-11-29T10:00:00GMT+01:00',
    '2026-11-29T10:00:00 America/New_York', '2026-11-29T10:00:00 Asia/Kolkata',
    '2026-11-29T10:00:00 Nowhere/City', '2026-11-29T10:00:00.5+01:00',
    # 0 to 9 fractional digits, and more.
    *['2026-11-29T10:00:00.' + '123456789'[:n] for n in range(10)],
    '2026-11-29T10:00:00.999999999Z', '2026-11-29T10:00:00.1234567890',
    # A space for T, and no zone.
    '2026-11-29 10:00:00', '2026-11-29 10:00:00.5', '2026-11-29 10:00', '2026-11-29 10',
    '2026-1-2 3:4:5', '2026-11-29  10:00:00', '2026-11-29T10:00:00',
    # Dates alone, and partial dates.
    '2026-11-29', '2026-11-29T', '2026-11-29 ', '2026-11', '2026', '2026-1-2', '+2026-11-29',
    '1582-10-10', '1900-01-01T00:00:00', '9999-12-30T23:59:59.999999Z', '02026-11-29',
    # Surrounding whitespace and control characters.
    ' 2026-11-29T10:00:00Z', '2026-11-29T10:00:00Z ', '  2026-11-29T10:00:00Z  ',
    '\t2026-11-29T10:00:00Z\n', '\r\n2026-11-29 10:00:00\r\n', '\u00a02026-11-29T10:00:00Z',
    '2026-11-29T10:00:00Z\u3000', '\x0b2026-11-29\x0c', '2026-11-29\x01', ' 2026-11-29 ',
    '2026-11-29 T10:00:00', '\x1f2026-11-29T10:00:00Z',
    # Invalid text.
    '', ' ', 'abc', 'null', '2026-13-01', '2026-02-30T00:00:00', '2026-02-29', '2024-02-29',
    '2026-11-29T25:00:00', '2026-11-29T24:00:00', '2026-11-29T10:60:00', '2026-12-31T23:59:60Z',
    '2026/11/29', '29-11-2026', '2026-11-29T10:00:00+25:00', '1e10', '2026-11-29X10:00:00',
    '2026-11-29T10:00:00.abc', '\uff12\uff10\uff12\uff16-11-29', '2026-11-29T10:00:00-',
    '--2026', '2026-11-29T10:00:00Z[UTC]',
    # DST gaps and overlaps in the test time zones.
    '2026-03-08T02:30:00', '2026-11-01T01:30:00', '2026-03-29T02:30:00', '2026-10-25T02:30:00',
    # As JSON event producers commonly write them.
    '2026-11-29T10:00:00.000000Z', '2026-11-29T10:00:00.123456+00:00', '2025-01-01T00:00:00.000Z']

_timestamp_zones = [pytest.param('UTC', id='UTC'),
                    pytest.param('America/Los_Angeles', id='LA'),
                    pytest.param('Asia/Kolkata', id='Kolkata')]


def _timestamp_conf(combined, tz, extra=None):
    conf = _coercion_conf(combined, extra)
    conf['spark.sql.session.timeZone'] = tz
    return conf


def _timestamp_null_sources():
    return [('boolean', 'true'), ('boolean', 'false'), ('object', "named_struct('a', 1)"),
            ('array', 'array(1, 2)')]


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('tz', _timestamp_zones)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_timestamp_strings_on_gpu(spark_tmp_path, tz, combined):
    # Every format, with nulls, a Variant null, a missing path and a SQL-null row, on the GPU.
    data_path = spark_tmp_path + '/VARIANT_TIMESTAMP_STRINGS_PARQUET'
    sources = [('string', _sql_string(s)) for s in _timestamp_strings] + _timestamp_null_sources()
    _with_cpu_variant_session(
        lambda spark: _write_coercion_variant_parquet(spark, data_path, sources, partitions=2))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', 'src', "try_variant_get(v, '$.x', 'timestamp') AS x_ts").orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_timestamp_conf(combined, tz),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('tz', _timestamp_zones)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_timestamp_mixed_stored_types_on_gpu(spark_tmp_path, tz, combined):
    # One path holds stored timestamps, strings, booleans, objects, arrays and Variant nulls,
    # mixed in every batch, read with other targets of the same and other paths.
    data_path = spark_tmp_path + '/VARIANT_TIMESTAMP_MIXED_PARQUET'

    def write(spark):
        spark.sql("""
          SELECT id, to_variant_object(named_struct(
            't', CASE id % 9
                   WHEN 0 THEN CAST(TIMESTAMP'2026-11-29 10:00:00' + make_interval(0, 0, 0, 0, 0,
                                    0, id * 37.123457) AS VARIANT)
                   WHEN 1 THEN CAST(TIMESTAMP'1969-12-31 23:59:59.999999' AS VARIANT)
                   WHEN 2 THEN CAST(date_format(TIMESTAMP'2026-01-01 00:00:00' +
                                    make_interval(0, 0, 0, CAST(id AS INT), 0, 0, id * 1.5),
                                    "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'") AS VARIANT)
                   WHEN 3 THEN CAST(CAST(DATE'2026-01-01' + CAST(id AS INT) AS STRING) AS VARIANT)
                   WHEN 4 THEN CAST(concat(' 2026-03-08 0', id % 10, ':30:00 ') AS VARIANT)
                   WHEN 5 THEN CAST(IF(id % 2 = 0, 'not a time', '') AS VARIANT)
                   WHEN 6 THEN CAST(id % 4 = 0 AS VARIANT)
                   WHEN 7 THEN IF(id % 2 = 0, to_variant_object(named_struct('z', id)),
                                  CAST(array(id) AS VARIANT))
                   ELSE parse_json('null') END,
            'n', id,
            's', CAST(id + 1000 AS STRING)))
            AS v
          FROM range(3000)
          UNION ALL SELECT 3000, CAST(NULL AS VARIANT)
          UNION ALL SELECT 3001, parse_json('{}')
        """).repartition(3).write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)

    def do_it(spark):
        # A stored TIMESTAMP read as STRING or BIGINT needs the CPU (see
        # _coercion_bridge_params), so $.t is read only as TIMESTAMP here.
        exprs = ['id',
                 "try_variant_get(v, '$.t', 'timestamp') AS t_ts",
                 "try_variant_get(v, '$.n', 'bigint') AS n_bigint",
                 "try_variant_get(v, '$.s', 'string') AS s_string",
                 "try_variant_get(v, '$.s', 'timestamp') AS s_ts",
                 "try_variant_get(v, '$.missing', 'timestamp') AS m_ts"]
        if tz == 'UTC':
            exprs.append("date_trunc('HOUR', try_variant_get(v, '$.t', 'timestamp')) AS t_hour")
        return spark.read.parquet(data_path).selectExpr(*exprs).orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_timestamp_conf(combined, tz),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))


# Stored types read as TIMESTAMP that keep the CPU bridge: (SQL expression, session time zone,
# extra conf).
_timestamp_bridge_params = [
    # cuDF decodes a TIMESTAMP_NTZ value as a timestamp, but Spark shifts it by the session time
    # zone, so it needs the CPU in every zone.
    pytest.param("TIMESTAMP_NTZ'2024-01-02 03:04:05'", 'UTC', {}, id='timestamp_ntz-UTC'),
    pytest.param("TIMESTAMP_NTZ'2024-01-02 03:04:05'", 'America/Los_Angeles', {},
                 id='timestamp_ntz-LA'),
    pytest.param("DATE'2024-01-02'", 'Asia/Kolkata', {}, id='date'),
    # Spark reads numbers as seconds since the epoch.
    pytest.param('CAST(1700000000 AS BIGINT)', 'UTC', {}, id='bigint'),
    pytest.param('CAST(1.7E9 AS DOUBLE)', 'UTC', {}, id='double'),
    pytest.param("CAST('1700000000.5' AS DECIMAL(12, 1))", 'UTC', {}, id='decimal'),
    pytest.param("CAST('ab' AS BINARY)", 'UTC', {}, id='binary'),
    # The GPU parser rejects a session time zone that is a fixed offset of a part of an hour.
    pytest.param("'2026-11-29T10:00:00'", '+05:30', {}, id='string-fixed-offset-zone'),
    # The plugin's string to timestamp cast is disabled.
    pytest.param("'2026-11-29T10:00:00'", 'UTC',
                 {'spark.rapids.sql.castStringToTimestamp.enabled': 'false'},
                 id='string-cast-disabled'),
]


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('expr,tz,extra_conf', _timestamp_bridge_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_timestamp_uses_cpu_bridge(spark_tmp_path, expr, tz, extra_conf,
                                                    combined):
    data_path = spark_tmp_path + '/VARIANT_TIMESTAMP_BRIDGE_PARQUET'
    sources = [('timestamp', "TIMESTAMP'2024-01-02 03:04:05'"), ('pair', expr),
               ('string', "'2026-11-29T10:00:00Z'"), ('boolean', 'true')]
    _with_cpu_variant_session(
        lambda spark: _write_coercion_variant_parquet(spark, data_path, sources))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.x', 'timestamp') AS x").orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet',
        conf=_timestamp_conf(combined, tz, extra_conf), require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, True))


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_timestamp_stored_only_in_fixed_offset_zone(spark_tmp_path, combined):
    # Values stored as TIMESTAMP need no string parse, so they stay on the GPU in a session time
    # zone the GPU parser rejects.
    data_path = spark_tmp_path + '/VARIANT_TIMESTAMP_STORED_PARQUET'
    sources = [('timestamp', "TIMESTAMP'2024-01-02 03:04:05'"),
               ('timestamp', "TIMESTAMP'1900-01-01 00:00:00.000001'"), ('boolean', 'false'),
               ('object', "named_struct('a', 1)")]
    _with_cpu_variant_session(
        lambda spark: _write_coercion_variant_parquet(spark, data_path, sources))

    def do_it(spark):
        return spark.read.parquet(data_path).selectExpr(
            'id', "try_variant_get(v, '$.x', 'timestamp') AS x").orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet',
        conf=_timestamp_conf(combined, '+05:30'), require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))


@incompat
@allow_non_gpu('RDDScanExec')
@validate_execs_in_gpu_plan('GpuProjectExec')
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('value', [
    # [timestamp in nanoseconds] and [TIME], which Spark 4.0 to 4.2 do not recognize.
    pytest.param(b'\x03\x01\x00\x09\x48' + b'\x00' * 8, id='timestamp-nanos'),
    pytest.param(b'\x03\x01\x00\x09\x44' + b'\x00' * 8, id='time'),
    # [timestamp] and [timestamp_ntz] with part of the payload cut off.
    pytest.param(b'\x03\x01\x00\x04\x30\x00\x00\x00', id='truncated-timestamp'),
    pytest.param(b'\x03\x01\x00\x04\x34\x00\x00\x00', id='truncated-timestamp_ntz'),
])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_timestamp_errors_preserved(value, combined):
    from pyspark.sql.types import VariantVal

    def do_it(spark):
        # A string first, so that the batch also has a row the GPU converts.
        rows = [(VariantVal(b'\x03\x01\x00\x0b\x29' + b'2026-11-29', b'\x01\x00\x00'),),
                (VariantVal(value, b'\x01\x00\x00'),)]
        return spark.createDataFrame(rows, 'v variant').selectExpr(
            "try_variant_get(v, '$[0]', 'timestamp') AS x").collect()

    conf = {'spark.sql.adaptive.enabled': 'false',
            'spark.rapids.sql.incompatibleOps.enabled': 'true',
            _combined_variant_get_key: str(combined).lower()}
    error = 'UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT' if value[4] in (0x48, 0x44) \
        else 'MALFORMED_VARIANT'
    assert_spark_exception(lambda: with_cpu_session(do_it, conf=conf), error)
    assert_spark_exception(lambda: with_gpu_session(do_it, conf=conf), error)


# A CloudEvents-style JSON event: BIGINT, BOOLEAN, STRING and five timestamp fields under $.data,
# a string array, and top-level strings with a timestamp string.
def _json_event(i):
    def ts(day, second):
        return '2026-%02d-%02dT%02d:%02d:%02d.%03dZ' % (
            1 + day % 12, 1 + day % 28, second % 24, second % 60, (second * 7) % 60, second % 1000)
    data = {
        'itemId': 'item-%06d' % i, 'tags': ['tag-%d' % (i % 7), 'tag-%d' % (i % 5)],
        'count1': 100 + i, 'createdAt': ts(i, i * 13), 'flag': i % 3 == 0,
        'kind': 'kind-%d' % (i % 4), 'count2': i * 3, 'count3': i % 17,
        'state': ['A', 'B', 'C'][i % 3],
        'orderId': 'order-%08d' % i, 'time1': ts(i + 30, i),
        'time2': ts(i + 31, i + 1), 'time3': ts(i + 1, i + 2),
        'time4': ts(i, i + 3), 'group': 'group-%d' % (i % 3)}
    if i % 11 == 0:
        data['createdAt'] = '2026-11-29 10:00:00'
    if i % 13 == 0:
        data['time1'] = None
    if i % 17 == 0:
        del data['time2']
    return json.dumps({
        'data': data, 'datacontenttype': 'application/json', 'id': 'evt-%08d' % i,
        'source': 'urn:example', 'specversion': '1.0', 'subject': 'order-%08d' % i,
        'time': ts(i, i * 29), 'type': 'example.updated'})


@incompat
@pytest.mark.parametrize('combined', _combined_params)
@pytest.mark.parametrize('tz', [pytest.param('UTC', id='UTC'),
                                pytest.param('America/Los_Angeles', id='LA')])
@pytest.mark.skipif(is_before_spark_400(), reason='VariantType is available in Spark 4.0+')
def test_variant_try_get_json_event_on_gpu(spark_tmp_path, tz, combined):
    data_path = spark_tmp_path + '/VARIANT_JSON_EVENT_PARQUET'

    def write(spark):
        rows = [(i, _json_event(i)) for i in range(500)]
        spark.createDataFrame(rows, 'id long, json string') \
            .selectExpr('id', 'parse_json(json) AS v').repartition(2) \
            .write.mode('overwrite').parquet(data_path)

    _with_cpu_variant_session(write)
    typed = {'count1': 'bigint', 'count2': 'bigint', 'count3': 'bigint', 'flag': 'boolean',
             'createdAt': 'timestamp', 'time1': 'timestamp', 'time2': 'timestamp',
             'time3': 'timestamp', 'time4': 'timestamp', 'itemId': 'string', 'kind': 'string',
             'state': 'string', 'orderId': 'string', 'group': 'string'}

    def do_it(spark):
        exprs = ['id'] + [f"try_variant_get(v, '$.data.{k}', '{t}') AS {k}"
                          for k, t in typed.items()]
        exprs += [f"try_variant_get(v, '$.{k}', 'string') AS top_{k}"
                  for k in ['datacontenttype', 'id', 'source', 'specversion', 'subject', 'type']]
        exprs.append("try_variant_get(v, '$.time', 'timestamp') AS time")
        if tz == 'UTC':
            exprs.append("date_trunc('HOUR', try_variant_get(v, '$.time', 'timestamp')) AS hour")
        return spark.read.parquet(data_path).selectExpr(*exprs).orderBy('id')

    assert_cpu_and_gpu_are_equal_collect_with_capture(
        do_it, exist_classes='GpuProjectExec,GpuVariantGet', conf=_timestamp_conf(combined, tz),
        require_non_empty=True,
        gpu_plan_assertion=lambda cpu, gpu: _assert_cpu_bridge_used(gpu, False))
