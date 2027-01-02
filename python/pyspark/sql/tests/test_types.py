#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import array
import contextlib
import ctypes
import datetime
import json
import os
import pickle
import re
import sys
import time
import unittest
import uuid
from collections import deque
from dataclasses import asdict, dataclass
from typing import Iterator

from pyspark.errors import (
    AnalysisException,
    IllegalArgumentException,
    ParseException,
    PySparkNotImplementedError,
    PySparkRuntimeError,
    PySparkTypeError,
    PySparkValueError,
    PythonException,
    SparkRuntimeException,
)
from pyspark.sql import Observation, Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    CalendarIntervalType,
    CharType,
    DataType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FileRef,
    FileType,
    FileTypeMode,
    FloatType,
    Geography,
    GeographyType,
    Geometry,
    GeometryType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    ShortType,
    SqlObjectType,
    StringType,
    StructField,
    StructType,
    TimestampLTZNanosType,
    TimestampNTZNanosType,
    TimestampNTZType,
    TimestampType,
    TimeType,
    UserDefinedType,
    UuidType,
    VarcharType,
    VariantType,
    VariantVal,
    VectorDataType,
    YearMonthIntervalType,
    _array_signed_int_typecode_ctype_mappings,
    _array_type_mappings,
    _array_unsigned_int_typecode_ctype_mappings,
    _check_no_char_varchar,
    _create_converter,
    _create_row,
    _infer_schema,
    _infer_type,
    _make_type_verifier,
    _merge_type,
)
from pyspark.testing.objects import (
    ExamplePoint,
    ExamplePointUDT,
    MyObject,
    PythonOnlyPoint,
    PythonOnlyUDT,
)
from pyspark.testing.sqlutils import ReusedSQLTestCase
from pyspark.testing.utils import PySparkErrorTestUtils, have_pandas, have_pyarrow
from pyspark.util import PythonEvalType


class TypesTestsMixin:
    def test_apply_schema_to_row(self):
        df = self.spark.read.json(self.sc.parallelize(["""{"a":2}"""]))
        df2 = self.spark.createDataFrame(df.rdd.map(lambda x: x), df.schema)
        self.assertEqual(df.collect(), df2.collect())

        rdd = self.sc.parallelize(range(10)).map(lambda x: Row(a=x))
        df3 = self.spark.createDataFrame(rdd, df.schema)
        self.assertEqual(10, df3.count())

    def test_infer_schema_to_local(self):
        input = [{"a": 1}, {"b": "coffee"}]
        rdd = self.sc.parallelize(input)
        df = self.spark.createDataFrame(input)
        df2 = self.spark.createDataFrame(rdd, samplingRatio=1.0)
        self.assertEqual(df.schema, df2.schema)

        rdd = self.sc.parallelize(range(10)).map(lambda x: Row(a=x, b=None))
        df3 = self.spark.createDataFrame(rdd, df.schema)
        self.assertEqual(10, df3.count())

    def test_apply_schema_to_dict_and_rows(self):
        schema = StructType().add("a", IntegerType()).add("b", StringType())
        input = [{"a": 1}, {"b": "coffee"}]
        rdd = self.sc.parallelize(input)
        for verify in [False, True]:
            df = self.spark.createDataFrame(input, schema, verifySchema=verify)
            df2 = self.spark.createDataFrame(rdd, schema, verifySchema=verify)
            self.assertEqual(df.schema, df2.schema)

            rdd = self.sc.parallelize(range(10)).map(lambda x: Row(a=x, b=None))
            df3 = self.spark.createDataFrame(rdd, schema, verifySchema=verify)
            self.assertEqual(10, df3.count())
            input = [Row(a=x, b=str(x)) for x in range(10)]
            df4 = self.spark.createDataFrame(input, schema, verifySchema=verify)
            self.assertEqual(10, df4.count())

    def test_create_dataframe_schema_mismatch(self):
        rdd = self.sc.parallelize(range(3)).map(lambda i: Row(a=i))
        schema = StructType([StructField("a", IntegerType()), StructField("b", StringType())])
        df = self.spark.createDataFrame(rdd, schema)
        self.assertRaises(Exception, lambda: df.show())

    def test_infer_schema(self):
        d = [Row(l=[], d={}, s=None), Row(l=[Row(a=1, b="s")], d={"key": Row(c=1.0, d="2")}, s="")]
        rdd = self.sc.parallelize(d)

        with self.assertRaises(PySparkTypeError) as pe:
            self.spark.createDataFrame(rdd, schema=123)

        self.check_error(
            exception=pe.exception,
            errorClass="NOT_EXPECTED_TYPE",
            messageParameters={
                "expected_type": "list, None or StructType",
                "arg_name": "schema",
                "arg_type": "int",
            },
        )

        df = self.spark.createDataFrame(rdd)
        self.assertEqual([], df.rdd.map(lambda r: r.l).first())
        self.assertEqual([None, ""], df.rdd.map(lambda r: r.s).collect())

        with self.temp_view("test"):
            df.createOrReplaceTempView("test")
            result = self.spark.sql("SELECT l from test")
            self.assertEqual([], result.head()[0])
            # We set `spark.sql.ansi.enabled` to False for this case
            # since it occurs an error in ANSI mode if there is a list index
            # or key that does not exist.
            with self.sql_conf({"spark.sql.ansi.enabled": False}):
                result = self.spark.sql("SELECT l[0].a from test where d['key'].d = '2'")
                self.assertEqual(1, result.head()[0])

        df2 = self.spark.createDataFrame(rdd, samplingRatio=1.0)
        self.assertEqual(df.schema, df2.schema)
        self.assertEqual({}, df2.rdd.map(lambda r: r.d).first())
        self.assertEqual([None, ""], df2.rdd.map(lambda r: r.s).collect())

        with self.temp_view("test2"):
            df2.createOrReplaceTempView("test2")
            result = self.spark.sql("SELECT l from test2")
            self.assertEqual([], result.head()[0])
            # We set `spark.sql.ansi.enabled` to False for this case
            # since it occurs an error in ANSI mode if there is a list index
            # or key that does not exist.
            with self.sql_conf({"spark.sql.ansi.enabled": False}):
                result = self.spark.sql("SELECT l[0].a from test2 where d['key'].d = '2'")
                self.assertEqual(1, result.head()[0])

    def test_infer_schema_specification(self):
        from decimal import Decimal

        class A:
            def __init__(self):
                self.a = 1

        data = [
            True,
            1,
            "a",
            "a",
            datetime.date(1970, 1, 1),
            datetime.datetime(1970, 1, 1, 0, 0),
            datetime.time(hour=1, minute=2, second=3),
            datetime.timedelta(microseconds=123456678),
            1.0,
            array.array("d", [1]),
            [1],
            (1,),
            {"a": 1},
            bytearray(1),
            Decimal(1),
            Row(a=1),
            Row("a")(1),
            A(),
            Row(b=Row(c=datetime.datetime(1970, 1, 1, 0, 0))),
        ]

        df = self.spark.createDataFrame([data])
        actual = list(map(lambda x: x.dataType.simpleString(), df.schema))
        expected = [
            "boolean",
            "bigint",
            "string",
            "string",
            "date",
            "timestamp",
            "time(6)",
            "interval day to second",
            "double",
            "array<double>",
            "array<bigint>",
            "struct<_1:bigint>",
            "map<string,bigint>",
            "binary",
            "decimal(38,18)",
            "struct<a:bigint>",
            "struct<a:bigint>",
            "struct<a:bigint>",
            "struct<b:struct<c:timestamp>>",
        ]
        self.assertEqual(actual, expected)

        actual = list(df.first())
        expected = [
            True,
            1,
            "a",
            "a",
            datetime.date(1970, 1, 1),
            datetime.datetime(1970, 1, 1, 0, 0),
            datetime.time(hour=1, minute=2, second=3),
            datetime.timedelta(microseconds=123456678),
            1.0,
            [1.0],
            [1],
            Row(_1=1),
            {"a": 1},
            bytearray(b"\x00"),
            Decimal("1.000000000000000000"),
            Row(a=1),
            Row(a=1),
            Row(a=1),
            Row(b=Row(c=datetime.datetime(1970, 1, 1, 0, 0))),
        ]
        self.assertEqual(actual, expected)

        with self.sql_conf({"spark.sql.timestampType": "TIMESTAMP_NTZ"}):
            with self.sql_conf({"spark.sql.session.timeZone": "America/Sao_Paulo"}):
                data = [
                    (
                        datetime.datetime(1970, 1, 1, 0, 0),
                        Row(a=Row(a=datetime.datetime(1970, 1, 1, 0, 0))),
                    )
                ]
                df = self.spark.createDataFrame(data)
                self.assertEqual(list(df.schema)[0].dataType.simpleString(), "timestamp_ntz")
                self.assertEqual(df.first()[0], datetime.datetime(1970, 1, 1, 0, 0))
                self.assertEqual(
                    list(df.schema)[1].dataType.simpleString(), "struct<a:struct<a:timestamp_ntz>>"
                )
                self.assertEqual(df.first()[1], Row(a=Row(a=datetime.datetime(1970, 1, 1, 0, 0))))

            df = self.spark.createDataFrame(
                [
                    (datetime.datetime(1970, 1, 1, 0, 0),),
                    (datetime.datetime(1970, 1, 1, 0, 0, tzinfo=datetime.timezone.utc),),
                ]
            )
            self.assertEqual(list(df.schema)[0].dataType.simpleString(), "timestamp")

    def test_infer_schema_not_enough_names(self):
        df = self.spark.createDataFrame([["a", "b"]], ["col1"])
        self.assertEqual(df.columns, ["col1", "_2"])

    def test_infer_schema_upcast_int_to_string(self):
        df = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize([[1, 1], ["x", 1]]),
            schema=["a", "b"],
            samplingRatio=0.99,
        )
        self.assertEqual([Row(a="1", b=1), Row(a="x", b=1)], df.collect())

    def test_infer_schema_upcast_float_to_string(self):
        df = self.spark.createDataFrame([[1.33, 1], ["2.1", 1]], schema=["a", "b"])
        self.assertEqual([Row(a="1.33", b=1), Row(a="2.1", b=1)], df.collect())

    def test_infer_schema_upcast_boolean_to_string(self):
        df = self.spark.createDataFrame([[True, 1], ["false", 1]], schema=["a", "b"])
        self.assertEqual([Row(a="true", b=1), Row(a="false", b=1)], df.collect())

    def test_infer_nested_schema(self):
        NestedRow = Row("f1", "f2")
        nestedRdd1 = self.sc.parallelize(
            [NestedRow([1, 2], {"row1": 1.0}), NestedRow([2, 3], {"row2": 2.0})]
        )
        df = self.spark.createDataFrame(nestedRdd1)
        self.assertEqual(Row(f1=[1, 2], f2={"row1": 1.0}), df.collect()[0])

        nestedRdd2 = self.sc.parallelize(
            [NestedRow([[1, 2], [2, 3]], [1, 2]), NestedRow([[2, 3], [3, 4]], [2, 3])]
        )
        df = self.spark.createDataFrame(nestedRdd2)
        self.assertEqual(Row(f1=[[1, 2], [2, 3]], f2=[1, 2]), df.collect()[0])

        from collections import namedtuple

        CustomRow = namedtuple("CustomRow", "field1 field2")
        rdd = self.sc.parallelize(
            [
                CustomRow(field1=1, field2="row1"),
                CustomRow(field1=2, field2="row2"),
                CustomRow(field1=3, field2="row3"),
            ]
        )
        df = self.spark.createDataFrame(rdd)
        self.assertEqual(Row(field1=1, field2="row1"), df.first())

    def test_infer_nested_dict_as_struct(self):
        # SPARK-35929: Test inferring nested dict as a struct type.
        NestedRow = Row("f1", "f2")

        with self.sql_conf({"spark.sql.pyspark.inferNestedDictAsStruct.enabled": True}):
            data = [
                NestedRow([{"payment": 200.5, "name": "A"}], [1, 2]),
                NestedRow([{"payment": 100.5, "name": "B"}], [2, 3]),
            ]

            df = self.spark.createDataFrame(data)
            self.assertEqual(Row(f1=[Row(payment=200.5, name="A")], f2=[1, 2]), df.first())

    def test_infer_nested_dict_as_struct_with_rdd(self):
        # SPARK-35929: Test inferring nested dict as a struct type.
        NestedRow = Row("f1", "f2")

        with self.sql_conf({"spark.sql.pyspark.inferNestedDictAsStruct.enabled": True}):
            data = [
                NestedRow([{"payment": 200.5, "name": "A"}], [1, 2]),
                NestedRow([{"payment": 100.5, "name": "B"}], [2, 3]),
            ]

            nestedRdd = self.sc.parallelize(data)
            df = self.spark.createDataFrame(nestedRdd)
            self.assertEqual(Row(f1=[Row(payment=200.5, name="A")], f2=[1, 2]), df.first())

    def test_infer_array_merge_element_types(self):
        # SPARK-39168: Test inferring array element type from all values in array
        ArrayRow = Row("f1", "f2")

        data = [ArrayRow([1, None], [None, 2])]

        df = self.spark.createDataFrame(data)
        self.assertEqual(Row(f1=[1, None], f2=[None, 2]), df.first())

        # Test legacy behavior inferring only from the first element
        with self.sql_conf(
            {"spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": True}
        ):
            # Legacy: f2 schema inferred as an array of nulls, should raise error
            self.assertRaises(ValueError, lambda: self.spark.createDataFrame(data))

        # an array with only null values should raise an error
        data2 = [ArrayRow([1], [None])]
        self.assertRaises(ValueError, lambda: self.spark.createDataFrame(data2))

        # an array with no values should raise an error
        data3 = [ArrayRow([1], [])]
        self.assertRaises(ValueError, lambda: self.spark.createDataFrame(data3))

        # an array with conflicting types should raise an error
        # in this case this is ArrayType(StringType) and ArrayType(NullType)
        data4 = [ArrayRow([1, "1"], [None])]
        with self.assertRaisesRegex(ValueError, "types cannot be determined after inferring"):
            self.spark.createDataFrame(data4)

    def test_infer_array_merge_element_types_with_rdd(self):
        # SPARK-39168: Test inferring array element type from all values in array
        ArrayRow = Row("f1", "f2")

        data = [ArrayRow([1, None], [None, 2])]

        rdd = self.sc.parallelize(data)
        df = self.spark.createDataFrame(rdd)
        self.assertEqual(Row(f1=[1, None], f2=[None, 2]), df.first())

    def test_infer_array_element_type_empty_rdd(self):
        # SPARK-39168: Test inferring array element type from all rows
        ArrayRow = Row("f1")

        data = [ArrayRow([]), ArrayRow([None]), ArrayRow([1])]

        rdd = self.sc.parallelize(data)
        df = self.spark.createDataFrame(rdd)
        rows = df.collect()
        self.assertEqual(Row(f1=[]), rows[0])
        self.assertEqual(Row(f1=[None]), rows[1])
        self.assertEqual(Row(f1=[1]), rows[2])

    def test_infer_array_element_type_empty(self):
        # SPARK-39168: Test inferring array element type from all rows
        ArrayRow = Row("f1")

        data = [ArrayRow([]), ArrayRow([None]), ArrayRow([1])]

        df = self.spark.createDataFrame(data)
        rows = df.collect()
        self.assertEqual(Row(f1=[]), rows[0])
        self.assertEqual(Row(f1=[None]), rows[1])
        self.assertEqual(Row(f1=[1]), rows[2])

    def test_infer_array_element_type_with_struct(self):
        # SPARK-39168: Test inferring array of struct type from all struct values
        NestedRow = Row("f1")

        with self.sql_conf({"spark.sql.pyspark.inferNestedDictAsStruct.enabled": True}):
            data = [NestedRow([{"payment": 200.5}, {"name": "A"}])]

            df = self.spark.createDataFrame(data)
            self.assertEqual(
                Row(f1=[Row(payment=200.5, name=None), Row(payment=None, name="A")]), df.first()
            )

            # Test legacy behavior inferring only from the first element; excludes "name" field
            with self.sql_conf(
                {"spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": True}
            ):
                df = self.spark.createDataFrame(data)
                self.assertEqual(Row(f1=[Row(payment=200.5), Row(payment=None)]), df.first())

    def test_infer_map_merge_pair_types_with_rdd(self):
        # SPARK-48247: Test inferring map pair type from all values in array
        MapRow = Row("f1", "f2")

        data = [MapRow({"a": 1, "b": None}, {"a": None, "b": 1})]

        rdd = self.sc.parallelize(data)
        df = self.spark.createDataFrame(rdd)
        self.assertEqual(Row(f1={"a": 1, "b": None}, f2={"a": None, "b": 1}), df.first())

    def test_infer_map_pair_type_empty_rdd(self):
        # SPARK-48247: Test inferring map pair type from all rows
        MapRow = Row("f1")

        data = [MapRow({}), MapRow({"a": None}), MapRow({"a": 1})]

        rdd = self.sc.parallelize(data)
        df = self.spark.createDataFrame(rdd)
        rows = df.collect()
        self.assertEqual(Row(f1={}), rows[0])
        self.assertEqual(Row(f1={"a": None}), rows[1])
        self.assertEqual(Row(f1={"a": 1}), rows[2])

    def test_infer_map_pair_type_empty(self):
        # SPARK-48247: Test inferring map pair type from all rows
        MapRow = Row("f1")

        data = [MapRow({}), MapRow({"a": None}), MapRow({"a": 1})]

        df = self.spark.createDataFrame(data)
        rows = df.collect()
        self.assertEqual(Row(f1={}), rows[0])
        self.assertEqual(Row(f1={"a": None}), rows[1])
        self.assertEqual(Row(f1={"a": 1}), rows[2])

    def test_infer_map_pair_type_with_nested_maps(self):
        # SPARK-48247: Test inferring nested map
        NestedRow = Row("f1", "f2")

        data = [
            NestedRow({"payment": 200.5, "name": "A"}, {"outer": {"payment": 200.5, "name": "A"}})
        ]
        df = self.spark.createDataFrame(data)
        self.assertEqual(
            Row(
                f1={"payment": "200.5", "name": "A"},
                f2={"outer": {"payment": "200.5", "name": "A"}},
            ),
            df.first(),
        )

    def test_infer_variant_type(self):
        # SPARK-52355: Test inferring variant type
        value = VariantVal.parseJson('{"a": 1}')

        data = [Row(f1=value)]
        df = self.spark.createDataFrame(data)
        actual = df.first()["f1"]

        self.assertEqual(type(df.schema["f1"].dataType), VariantType)
        # As of writing VariantVal can also include bytearray
        self.assertEqual(
            bytes(actual.value),
            bytes(value.value),
        )
        self.assertEqual(
            bytes(actual.metadata),
            bytes(value.metadata),
        )

    def test_create_dataframe_from_dict_respects_schema(self):
        df = self.spark.createDataFrame([{"a": 1}], ["b"])
        self.assertEqual(df.columns, ["b"])

    def test_create_dataframe_from_dataclasses(self):
        @dataclass
        class User:
            name: str
            age: int
            is_active: bool

        user = User(name="John", age=30, is_active=True)
        r = self.spark.createDataFrame([user]).first()
        self.assertEqual(asdict(user), r.asDict())

    def test_negative_decimal(self):
        with self.sql_conf({"spark.sql.legacy.allowNegativeScaleOfDecimal": True}):
            df = self.spark.createDataFrame([(1,), (11,)], ["value"])
            ret = df.select(F.col("value").cast(DecimalType(1, -1))).collect()
            actual = list(map(lambda r: int(r.value), ret))
            self.assertEqual(actual, [0, 10])

    def test_create_dataframe_from_objects(self):
        data = [MyObject(1, "1"), MyObject(2, "2")]
        df = self.spark.createDataFrame(data)
        self.assertEqual(df.dtypes, [("key", "bigint"), ("value", "string")])
        self.assertEqual(df.first(), Row(key=1, value="1"))

    def test_apply_schema(self):
        from datetime import date, datetime, time, timedelta

        rdd = self.sc.parallelize(
            [
                (
                    127,
                    -128,
                    -32768,
                    32767,
                    2147483647,
                    1.0,
                    date(2010, 1, 1),
                    time(23, 23, 59, 999999),
                    datetime(2010, 1, 1, 1, 1, 1),
                    timedelta(days=1),
                    {"a": 1},
                    (2,),
                    [1, 2, 3],
                    None,
                )
            ]
        )
        schema = StructType(
            [
                StructField("byte1", ByteType(), False),
                StructField("byte2", ByteType(), False),
                StructField("short1", ShortType(), False),
                StructField("short2", ShortType(), False),
                StructField("int1", IntegerType(), False),
                StructField("float1", FloatType(), False),
                StructField("date1", DateType(), False),
                StructField("time", TimeType(), False),
                StructField("time1", TimestampType(), False),
                StructField("daytime1", DayTimeIntervalType(), False),
                StructField("map1", MapType(StringType(), IntegerType(), False), False),
                StructField("struct1", StructType([StructField("b", ShortType(), False)]), False),
                StructField("list1", ArrayType(ByteType(), False), False),
                StructField("null1", DoubleType(), True),
            ]
        )
        df = self.spark.createDataFrame(rdd, schema)
        results = df.rdd.map(
            lambda x: (
                x.byte1,
                x.byte2,
                x.short1,
                x.short2,
                x.int1,
                x.float1,
                x.date1,
                x.time,
                x.time1,
                x.daytime1,
                x.map1["a"],
                x.struct1.b,
                x.list1,
                x.null1,
            )
        )
        r = (
            127,
            -128,
            -32768,
            32767,
            2147483647,
            1.0,
            date(2010, 1, 1),
            time(23, 23, 59, 999999),
            datetime(2010, 1, 1, 1, 1, 1),
            timedelta(days=1),
            1,
            2,
            [1, 2, 3],
            None,
        )
        self.assertEqual(r, results.first())

        with self.temp_view("table2"):
            df.createOrReplaceTempView("table2")
            r = self.spark.sql(
                "SELECT byte1 - 1 AS byte1, byte2 + 1 AS byte2, "
                + "short1 + 1 AS short1, short2 - 1 AS short2, int1 - 1 AS int1, "
                + "float1 + 1.5 as float1 FROM table2"
            ).first()

            self.assertEqual((126, -127, -32767, 32766, 2147483646, 2.5), tuple(r))

    def test_convert_row_to_dict(self):
        row = Row(l=[Row(a=1, b="s")], d={"key": Row(c=1.0, d="2")})
        self.assertEqual(1, row.asDict()["l"][0].a)
        df = self.spark.createDataFrame([row])

        with self.temp_view("test"):
            df.createOrReplaceTempView("test")
            row = self.spark.sql("select l, d from test").head()
            self.assertEqual(1, row.asDict()["l"][0].a)
            self.assertEqual(1.0, row.asDict()["d"]["key"].c)

    def test_convert_list_to_str(self):
        data = [[[123], 120]]
        schema = StructType(
            [
                StructField("name", StringType(), True),
                StructField("income", LongType(), True),
            ]
        )
        df = self.spark.createDataFrame(data, schema)
        self.assertEqual(df.schema, schema)
        self.assertEqual(df.count(), 1)
        self.assertEqual(df.head(), Row(name="[123]", income=120))

    def test_string_type_simple_string(self):
        self.assertEqual(StringType().simpleString(), "string")
        self.assertEqual(StringType("UTF8_BINARY").simpleString(), "string")
        self.assertEqual(StringType("UTF8_LCASE").simpleString(), "string collate UTF8_LCASE")
        self.assertEqual(StringType("UNICODE").simpleString(), "string collate UNICODE")

    def test_check_no_char_varchar(self):
        from pyspark.testing.objects import ExamplePointUDT

        _check_no_char_varchar(StringType(), "Python UDF return types")
        _check_no_char_varchar(ArrayType(StringType()), "Python UDF return types")

        cases = [
            CharType(3),
            VarcharType(8),
            ArrayType(CharType(5)),
            MapType(VarcharType(4), StringType()),
            MapType(StringType(), VarcharType(4)),
            MapType(StringType(), ArrayType(CharType(3))),
            StructType([StructField("c", CharType(3))]),
        ]
        for dt in cases:
            with self.subTest(dt=dt.simpleString()):
                with self.assertRaises(PySparkNotImplementedError) as pe:
                    _check_no_char_varchar(dt, "Python UDF return types")
                self.check_error(
                    exception=pe.exception,
                    errorClass="CHAR_VARCHAR_NOT_SUPPORTED_IN_PYTHON",
                    messageParameters={
                        "feature": "Python UDF return types",
                        "data_type": dt.simpleString(),
                    },
                )

        class CharStorageUDT(ExamplePointUDT):
            @classmethod
            def sqlType(cls):
                return StructType([StructField("x", CharType(3))])

        with self.assertRaises(PySparkNotImplementedError) as pe:
            _check_no_char_varchar(CharStorageUDT(), "Python UDF return types")
        self.check_error(
            exception=pe.exception,
            errorClass="CHAR_VARCHAR_NOT_SUPPORTED_IN_PYTHON",
            messageParameters={
                "feature": "Python UDF return types",
                "data_type": CharStorageUDT().simpleString(),
            },
        )

    def test_char_varchar_type_collations(self):
        from pyspark.sql.types import _parse_datatype_json_string

        self.assertEqual(CharType(4).simpleString(), "char(4)")
        self.assertEqual(CharType(4, "UTF8_LCASE").simpleString(), "char(4) collate UTF8_LCASE")
        self.assertEqual(VarcharType(6).simpleString(), "varchar(6)")
        self.assertEqual(
            VarcharType(6, "UNICODE_CI").simpleString(), "varchar(6) collate UNICODE_CI"
        )

        data_types = [
            CharType(4),
            CharType(4, "UTF8_BINARY"),
            CharType(4, "UTF8_LCASE"),
            VarcharType(6),
            VarcharType(6, "UTF8_BINARY"),
            VarcharType(6, "UNICODE_CI"),
            StructType(
                [
                    StructField("c", CharType(4, "UTF8_LCASE")),
                    StructField("v", ArrayType(VarcharType(6, "UNICODE_CI"))),
                ]
            ),
            StructType(
                [
                    StructField(
                        "mixed",
                        MapType(
                            CharType(4, "UTF8_BINARY"),
                            VarcharType(6, "UNICODE_CI"),
                        ),
                    )
                ]
            ),
            StructType([StructField("", ArrayType(CharType(4, "UTF8_LCASE")))]),
            StructType(
                [
                    StructField(
                        "",
                        MapType(
                            CharType(4, "UTF8_BINARY"),
                            VarcharType(6, "UNICODE_CI"),
                        ),
                    )
                ]
            ),
        ]
        for data_type in data_types:
            self.assertEqual(data_type, _parse_datatype_json_string(data_type.json()))

        compatibility_schema = StructType(
            [
                StructField("plain", CharType(3)),
                StructField("binary", CharType(4, "UTF8_BINARY")),
                StructField(
                    "nested",
                    ArrayType(VarcharType(6, "UNICODE_CI")),
                ),
            ]
        )
        self.assertEqual(
            compatibility_schema.jsonValue(),
            {
                "type": "struct",
                "fields": [
                    {
                        "name": "plain",
                        "type": "char(3)",
                        "nullable": True,
                        "metadata": {},
                    },
                    {
                        "name": "binary",
                        "type": "char(4)",
                        "nullable": True,
                        "metadata": {
                            "__CHAR_VARCHAR_COLLATIONS": {"binary": "spark.UTF8_BINARY"},
                        },
                    },
                    {
                        "name": "nested",
                        "type": {
                            "type": "array",
                            "elementType": "varchar(6)",
                            "containsNull": True,
                        },
                        "nullable": True,
                        "metadata": {
                            "__CHAR_VARCHAR_COLLATIONS": {"nested.element": "icu.UNICODE_CI"},
                        },
                    },
                ],
            },
        )

        mixed_field = StructField(
            "mixed",
            MapType(StringType("UTF8_LCASE"), CharType(4, "UNICODE_CI")),
        )
        self.assertEqual(
            mixed_field.getCollationMetadata(),
            {"mixed.key": "spark.UTF8_LCASE"},
        )
        self.assertEqual(
            mixed_field.getCharVarcharCollationMetadata(),
            {"mixed.value": "icu.UNICODE_CI"},
        )
        mixed_metadata = mixed_field.jsonValue()["metadata"]
        self.assertEqual(
            mixed_field.getCollationsMap(mixed_metadata),
            {"mixed.key": "UTF8_LCASE"},
        )
        self.assertEqual(
            mixed_field.getCharVarcharCollationsMap(mixed_metadata),
            {"mixed.value": "UNICODE_CI"},
        )

    def test_standalone_collated_char_varchar_json_is_current_reader_only(self):
        from pyspark.sql.types import _parse_datatype_json_string

        standalone = CharType(4, "UTF8_LCASE")
        self.assertEqual(standalone.jsonValue(), "char(4) collate UTF8_LCASE")
        self.assertEqual(_parse_datatype_json_string(standalone.json()), standalone)

        field_json = StructType([StructField("c", standalone)]).jsonValue()["fields"][0]
        self.assertEqual(field_json["type"], "char(4)")
        self.assertEqual(
            field_json["metadata"]["__CHAR_VARCHAR_COLLATIONS"],
            {"c": "spark.UTF8_LCASE"},
        )

    def test_char_varchar_json_rejects_trailing_tokens(self):
        from pyspark.sql.types import _parse_datatype_json_string

        for data_type in [
            "char(4) collate UTF8_LCASE junk",
            "varchar(6) collate UNICODE_CI junk",
        ]:
            with self.subTest(data_type=data_type):
                self.assertRaises(
                    PySparkValueError,
                    lambda: _parse_datatype_json_string(json.dumps(data_type)),
                )

    def test_schema_with_collations_json_ser_de(self):
        from pyspark.sql.types import _parse_datatype_json_string

        unicode_collation = "UNICODE"
        utf8_lcase_collation = "UTF8_LCASE"

        standalone_string = StringType(unicode_collation)

        standalone_array = ArrayType(StringType(unicode_collation))

        standalone_map = MapType(StringType(utf8_lcase_collation), StringType(unicode_collation))

        standalone_nested = ArrayType(
            MapType(StringType(utf8_lcase_collation), ArrayType(StringType(unicode_collation)))
        )

        simple_struct = StructType([StructField("c1", StringType(unicode_collation))])

        nested_struct = StructType([StructField("nested", simple_struct)])

        array_in_schema = StructType(
            [StructField("array", ArrayType(StringType(unicode_collation)))]
        )

        map_in_schema = StructType(
            [
                StructField(
                    "map", MapType(StringType(unicode_collation), StringType(unicode_collation))
                )
            ]
        )

        nested_map = StructType(
            [
                StructField(
                    "nested",
                    StructType(
                        [
                            StructField(
                                "mapField",
                                MapType(
                                    StringType(unicode_collation), StringType(unicode_collation)
                                ),
                            )
                        ]
                    ),
                )
            ]
        )

        array_in_map = StructType(
            [
                StructField(
                    "arrInMap",
                    MapType(
                        StringType(unicode_collation), ArrayType(StringType(unicode_collation))
                    ),
                )
            ]
        )

        nested_array_in_map_value = StructType(
            [
                StructField(
                    "nestedArrayInMap",
                    ArrayType(
                        MapType(
                            StringType(unicode_collation),
                            ArrayType(ArrayType(StringType(unicode_collation))),
                        )
                    ),
                )
            ]
        )

        schema_with_multiple_fields = StructType(
            simple_struct.fields
            + nested_struct.fields
            + array_in_schema.fields
            + map_in_schema.fields
            + nested_map.fields
            + array_in_map.fields
            + nested_array_in_map_value.fields
        )

        schemas = [
            standalone_string,
            standalone_array,
            standalone_map,
            standalone_nested,
            simple_struct,
            nested_struct,
            array_in_schema,
            map_in_schema,
            nested_map,
            nested_array_in_map_value,
            array_in_map,
            schema_with_multiple_fields,
        ]

        for schema in schemas:
            scala_datatype = self.spark._jsparkSession.parseDataType(schema.json())
            python_datatype = _parse_datatype_json_string(scala_datatype.json())
            assert schema == python_datatype
            assert schema == _parse_datatype_json_string(schema.json())

    def test_schema_rejects_inline_and_metadata_collations(self):
        from pyspark.sql.types import (
            _CHAR_VARCHAR_COLLATIONS_METADATA_KEY,
            _COLLATIONS_METADATA_KEY,
            _parse_datatype_json_string,
        )

        for data_type, metadata_collation in [
            ("char(4) collate UTF8_LCASE", "spark.UTF8_LCASE"),
            ("varchar(6) collate UTF8_LCASE", "icu.UNICODE_CI"),
        ]:
            schema_json = {
                "type": "struct",
                "fields": [
                    {
                        "name": "c",
                        "type": data_type,
                        "nullable": True,
                        "metadata": {
                            _CHAR_VARCHAR_COLLATIONS_METADATA_KEY: {"c": metadata_collation},
                        },
                    }
                ],
            }
            self.assertRaises(
                PySparkTypeError,
                lambda: _parse_datatype_json_string(json.dumps(schema_json)),
            )

        collations_on_char_json = {
            "type": "struct",
            "fields": [
                {
                    "name": "c",
                    "type": "char(4)",
                    "nullable": True,
                    "metadata": {
                        _COLLATIONS_METADATA_KEY: {"c": "spark.UTF8_LCASE"},
                    },
                }
            ],
        }
        self.assertRaises(
            PySparkTypeError,
            lambda: _parse_datatype_json_string(json.dumps(collations_on_char_json)),
        )

        char_varchar_collations_on_decimal_json = {
            "type": "struct",
            "fields": [
                {
                    "name": "d",
                    "type": "decimal(10,2)",
                    "nullable": True,
                    "metadata": {
                        _CHAR_VARCHAR_COLLATIONS_METADATA_KEY: {"d": "spark.UTF8_LCASE"},
                    },
                }
            ],
        }
        self.assertRaises(
            PySparkTypeError,
            lambda: _parse_datatype_json_string(
                json.dumps(char_varchar_collations_on_decimal_json)
            ),
        )

    def test_char_varchar_collation_metadata_key_collision_is_rejected(self):
        from pyspark.sql.types import _CHAR_VARCHAR_COLLATIONS_METADATA_KEY

        field = StructField(
            "c",
            CharType(4, "UTF8_LCASE"),
            metadata={_CHAR_VARCHAR_COLLATIONS_METADATA_KEY: {"caller": "value"}},
        )
        with self.assertRaises(PySparkTypeError) as pe:
            field.jsonValue()
        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_CHAR_VARCHAR_COLLATION_METADATA.RESERVED_METADATA_KEY",
            messageParameters={"metadataKey": _CHAR_VARCHAR_COLLATIONS_METADATA_KEY},
        )

    def test_schema_rejects_malformed_char_varchar_collation_metadata(self):
        from pyspark.sql.types import (
            _CHAR_VARCHAR_COLLATIONS_METADATA_KEY,
            _parse_datatype_json_string,
        )

        def schema_json(metadata_value):
            return json.dumps(
                {
                    "type": "struct",
                    "fields": [
                        {
                            "name": "c",
                            "type": "char(4)",
                            "nullable": True,
                            "metadata": {
                                _CHAR_VARCHAR_COLLATIONS_METADATA_KEY: metadata_value,
                            },
                        }
                    ],
                }
            )

        cases = [
            (
                "caller",
                "INVALID_CHAR_VARCHAR_COLLATION_METADATA.INVALID_VALUE",
                {"value": '"caller"'},
            ),
            (
                {"c": 1},
                "INVALID_CHAR_VARCHAR_COLLATION_METADATA.INVALID_VALUE",
                {"value": "1"},
            ),
            (
                {"c": "spark."},
                "INVALID_CHAR_VARCHAR_COLLATION_METADATA.INVALID_VALUE",
                {"value": '"spark."'},
            ),
            (
                {"c": ".UTF8_LCASE"},
                "INVALID_CHAR_VARCHAR_COLLATION_METADATA.INVALID_VALUE",
                {"value": '".UTF8_LCASE"'},
            ),
            (
                {"c": "spark.UTF8_LCASE", "typo": "spark.UTF8_LCASE"},
                "INVALID_CHAR_VARCHAR_COLLATION_METADATA.UNRECOGNIZED_PATH",
                {"fieldPath": "typo"},
            ),
        ]
        for metadata_value, error_class, message_parameters in cases:
            with self.assertRaises(PySparkTypeError) as pe:
                _parse_datatype_json_string(schema_json(metadata_value))
            self.check_error(
                exception=pe.exception,
                errorClass=error_class,
                messageParameters=message_parameters,
            )

    def test_preceding_reader_retains_unknown_char_varchar_collation_metadata(self):
        # Reduced independent reader copied from the relevant parser branches at base
        # 389de941f002a5c92e22dc3ed0f65af602a174db. It intentionally does not use any
        # current parsing helper, so unknown metadata exercises the preceding-reader contract.
        def preceding_read_type(value):
            if isinstance(value, str):
                if match := re.fullmatch(r"char\((\d+)\)", value):
                    return CharType(int(match.group(1)))
                if match := re.fullmatch(r"varchar\((\d+)\)", value):
                    return VarcharType(int(match.group(1)))
                raise AssertionError(f"unsupported pinned-reader type: {value}")

            if value["type"] == "array":
                return ArrayType(preceding_read_type(value["elementType"]), value["containsNull"])
            if value["type"] == "map":
                return MapType(
                    preceding_read_type(value["keyType"]),
                    preceding_read_type(value["valueType"]),
                    value["valueContainsNull"],
                )
            if value["type"] == "struct":
                return StructType([preceding_read_field(field) for field in value["fields"]])
            raise AssertionError(f"unsupported pinned-reader type: {value}")

        def preceding_read_field(value):
            return StructField(
                value["name"],
                preceding_read_type(value["type"]),
                value.get("nullable", True),
                value.get("metadata"),
            )

        schema = StructType(
            [
                StructField("c", CharType(4, "UTF8_LCASE")),
                StructField("nested", ArrayType(VarcharType(6, "UNICODE_CI"))),
                StructField(
                    "mapped",
                    MapType(
                        CharType(3, "UTF8_BINARY"),
                        VarcharType(5, "UTF8_LCASE"),
                    ),
                ),
                StructField(
                    "nestedStruct",
                    StructType([StructField("c", CharType(2, "UNICODE_CI"))]),
                ),
            ]
        )
        preceding_schema = preceding_read_type(json.loads(schema.json()))
        self.assertEqual(preceding_schema["c"].dataType, CharType(4))
        self.assertEqual(
            preceding_schema["nested"].dataType,
            ArrayType(VarcharType(6)),
        )
        self.assertEqual(
            preceding_schema["mapped"].dataType,
            MapType(CharType(3), VarcharType(5)),
        )
        nested_struct = preceding_schema["nestedStruct"].dataType
        self.assertEqual(nested_struct["c"].dataType, CharType(2))

        metadata_key = "__CHAR_VARCHAR_COLLATIONS"
        self.assertEqual(
            preceding_schema["c"].metadata[metadata_key],
            {"c": "spark.UTF8_LCASE"},
        )
        self.assertEqual(
            preceding_schema["nested"].metadata[metadata_key],
            {"nested.element": "icu.UNICODE_CI"},
        )
        self.assertEqual(
            preceding_schema["mapped"].metadata[metadata_key],
            {
                "mapped.key": "spark.UTF8_BINARY",
                "mapped.value": "spark.UTF8_LCASE",
            },
        )
        self.assertEqual(
            nested_struct["c"].metadata[metadata_key],
            {"c": "icu.UNICODE_CI"},
        )

    def test_schema_with_collations_on_non_string_types(self):
        from pyspark.sql.types import _COLLATIONS_METADATA_KEY, _parse_datatype_json_string

        collations_on_int_col_json = f"""
        {{
          "type": "struct",
          "fields": [
            {{
              "name": "c1",
              "type": "integer",
              "nullable": true,
              "metadata": {{
                "{_COLLATIONS_METADATA_KEY}": {{
                  "c1": "icu.UNICODE"
                }}
              }}
            }}
          ]
        }}
        """

        collations_in_array_element_json = f"""
        {{
          "type": "struct",
          "fields": [
            {{
              "name": "arrayField",
              "type": {{
                  "type": "array",
                  "elementType": "integer",
                  "containsNull": true
              }},
              "nullable": true,
              "metadata": {{
                "{_COLLATIONS_METADATA_KEY}": {{
                  "arrayField.element": "icu.UNICODE"
                }}
              }}
            }}
          ]
        }}
        """

        collations_on_array_json = f"""
        {{
          "type": "struct",
          "fields": [
            {{
              "name": "arrayField",
              "type": {{
                  "type": "array",
                  "elementType": "integer",
                  "containsNull": true
              }},
              "nullable": true,
              "metadata": {{
                "{_COLLATIONS_METADATA_KEY}": {{
                  "arrayField": "icu.UNICODE"
                }}
              }}
            }}
          ]
        }}
        """

        collations_in_nested_map_json = f"""
        {{
          "type": "struct",
          "fields": [
            {{
              "name": "nested",
              "type": {{
                "type": "struct",
                "fields": [
                  {{
                    "name": "mapField",
                    "type": {{
                      "type": "map",
                      "keyType": "string",
                      "valueType": "integer",
                      "valueContainsNull": true
                    }},
                    "nullable": true,
                    "metadata": {{
                      "{_COLLATIONS_METADATA_KEY}": {{
                        "mapField.value": "icu.UNICODE"
                      }}
                    }}
                  }}
                ]
              }},
              "nullable": true,
              "metadata": {{}}
            }}
          ]
        }}
        """

        self.assertRaises(
            PySparkTypeError, lambda: _parse_datatype_json_string(collations_on_int_col_json)
        )

        self.assertRaises(
            PySparkTypeError, lambda: _parse_datatype_json_string(collations_in_array_element_json)
        )

        self.assertRaises(
            PySparkTypeError, lambda: _parse_datatype_json_string(collations_on_array_json)
        )

        self.assertRaises(
            PySparkTypeError, lambda: _parse_datatype_json_string(collations_in_nested_map_json)
        )

    def test_array_type_from_json(self):
        arrayWithoutCollations = ArrayType(StringType(), True)
        arrayWithCollations = ArrayType(StringType("UNICODE"), True)
        array_json = {"type": "array", "elementType": "string", "containsNull": True}
        collationsMap = {"element": "UNICODE"}

        self.assertEqual(arrayWithoutCollations, ArrayType.fromJson(array_json))
        self.assertEqual(
            arrayWithCollations,
            ArrayType.fromJson(array_json, fieldPath="", collationsMap=collationsMap),
        )
        self.assertEqual(
            arrayWithCollations, ArrayType.fromJson(array_json, collationsMap=collationsMap)
        )

    def test_map_type_from_json(self):
        mapWithoutCollations = MapType(StringType(), StringType(), True)
        mapWithCollations = MapType(StringType("UNICODE"), StringType("UNICODE"), True)
        map_json = {
            "type": "map",
            "keyType": "string",
            "valueType": "string",
            "valueContainsNull": True,
        }
        collationsMap = {"key": "UNICODE", "value": "UNICODE"}

        self.assertEqual(mapWithoutCollations, MapType.fromJson(map_json))
        self.assertEqual(
            mapWithCollations, MapType.fromJson(map_json, fieldPath="", collationsMap=collationsMap)
        )
        self.assertEqual(mapWithCollations, MapType.fromJson(map_json, collationsMap=collationsMap))

    def test_schema_with_bad_collations_provider(self):
        from pyspark.sql.types import _COLLATIONS_METADATA_KEY, _parse_datatype_json_string

        schema_json = f"""
        {{
          "type": "struct",
          "fields": [
            {{
              "name": "c1",
              "type": "string",
              "nullable": "true",
              "metadata": {{
                "{_COLLATIONS_METADATA_KEY}": {{
                  "c1": "badProvider.UNICODE"
                }}
              }}
            }}
          ]
        }}
        """

        self.assertRaises(PySparkValueError, lambda: _parse_datatype_json_string(schema_json))

    def test_geography_json_serde(self):
        from pyspark.sql.types import _parse_datatype_json_string, _parse_datatype_json_value

        valid_test_cases = [
            ("geography", GeographyType(4326)),
            ("geography(OGC:CRS84)", GeographyType(4326)),
            ("geography(OGC:CRS84, SPHERICAL)", GeographyType(4326)),
            ("geography(SPHERICAL)", GeographyType(4326)),
            ("geography(SRID:ANY)", GeographyType("ANY")),
            ("geography(srid:any)", GeographyType("ANY")),
        ]
        for json_value, expected in valid_test_cases:
            python_datatype = _parse_datatype_json_value(json_value)
            self.assertEqual(python_datatype, expected)
            self.assertEqual(expected, _parse_datatype_json_string(expected.json()))

        invalid_test_cases = [
            "geography()",
            "geography(())",
            "geography(0)",
            "geography(1)",
            "geography(3857)",
            "geography(4326)",
            "geography(ANY)",
            "geography(any)",
            "geography(SRID)",
            "geography(srid)",
            "geography(CRS)",
            "geography(crs)",
            "geography(asdf)",
            "geography(asdf:fdsa)",
            "geography(123:123)",
            "geography(srid:srid)",
            "geography(SRID:0)",
            "geography(SRID:1)",
            "geography(SRID:123)",
            "geography(EPSG:123)",
            "geography(ESRI:123)",
            "geography(OCG:123)",
            "geography(OCG:CRS123)",
            "geography(SRID:0,)",
            "geography(SRID0)",
            "geography(SRID:4326, ALG)",
        ]
        for json_value in invalid_test_cases:
            with self.assertRaises(Exception):
                _parse_datatype_json_value(json_value)

    def test_geometry_json_serde(self):
        from pyspark.sql.types import _parse_datatype_json_string, _parse_datatype_json_value

        valid_test_cases = [
            ("geometry", GeometryType(4326)),
            ("geometry(OGC:CRS84)", GeometryType(4326)),
            ("geometry(SRID:ANY)", GeometryType("ANY")),
            ("geometry(srid:any)", GeometryType("ANY")),
        ]
        for json_value, expected in valid_test_cases:
            python_datatype = _parse_datatype_json_value(json_value)
            self.assertEqual(python_datatype, expected)
            self.assertEqual(expected, _parse_datatype_json_string(expected.json()))

        invalid_test_cases = [
            "geometry()",
            "geometry(())",
            "geometry(0)",
            "geometry(1)",
            "geometry(3857)",
            "geometry(4326)",
            "geometry(ANY)",
            "geometry(any)",
            "geometry(SRID)",
            "geometry(srid)",
            "geometry(CRS)",
            "geometry(crs)",
            "geometry(asdf)",
            "geometry(asdf:fdsa)",
            "geometry(123:123)",
            "geometry(srid:srid)",
            "geometry(SRID:1)",
            "geometry(SRID:123)",
            "geometry(EPSG:123)",
            "geometry(ESRI:123)",
            "geometry(OCG:123)",
            "geometry(OCG:CRS123)",
            "geometry(SRID:0,)",
            "geometry(SRID0)",
        ]
        for json_value in invalid_test_cases:
            with self.assertRaises(Exception):
                _parse_datatype_json_value(json_value)

    def test_udt(self):
        from pyspark.sql.types import _infer_type, _make_type_verifier, _parse_datatype_json_string

        def check_datatype(datatype):
            pickled = pickle.loads(pickle.dumps(datatype))
            assert datatype == pickled
            scala_datatype = self.spark._jsparkSession.parseDataType(datatype.json())
            python_datatype = _parse_datatype_json_string(scala_datatype.json())
            assert datatype == python_datatype

        check_datatype(ExamplePointUDT())
        structtype_with_udt = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("point", ExamplePointUDT(), False),
            ]
        )
        check_datatype(structtype_with_udt)
        p = ExamplePoint(1.0, 2.0)
        self.assertEqual(_infer_type(p), ExamplePointUDT())
        _make_type_verifier(ExamplePointUDT())(ExamplePoint(1.0, 2.0))
        self.assertRaises(ValueError, lambda: _make_type_verifier(ExamplePointUDT())([1.0, 2.0]))

        check_datatype(PythonOnlyUDT())
        structtype_with_udt = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("point", PythonOnlyUDT(), False),
            ]
        )
        check_datatype(structtype_with_udt)
        p = PythonOnlyPoint(1.0, 2.0)
        self.assertEqual(_infer_type(p), PythonOnlyUDT())
        _make_type_verifier(PythonOnlyUDT())(PythonOnlyPoint(1.0, 2.0))
        self.assertRaises(ValueError, lambda: _make_type_verifier(PythonOnlyUDT())([1.0, 2.0]))

    def test_udt_from_json_import_type_mismatch(self):
        json = {
            "type": "udt",
            "pyClass": "random.random",
            "serializedClass": "",
            "sqlType": StringType().jsonValue(),
        }
        with self.assertRaises(PySparkTypeError):
            UserDefinedType.fromJson(json)

    def test_simple_udt_in_df(self):
        schema = StructType().add("key", LongType()).add("val", PythonOnlyUDT())
        df = self.spark.createDataFrame(
            [(i % 3, PythonOnlyPoint(float(i), float(i))) for i in range(10)], schema=schema
        )
        df.collect()

    def test_nested_udt_in_df(self):
        schema = StructType().add("key", LongType()).add("val", ArrayType(PythonOnlyUDT()))
        df = self.spark.createDataFrame(
            [(i % 3, [PythonOnlyPoint(float(i), float(i))]) for i in range(10)], schema=schema
        )
        df.collect()

        schema = (
            StructType().add("key", LongType()).add("val", MapType(LongType(), PythonOnlyUDT()))
        )
        df = self.spark.createDataFrame(
            [(i % 3, {i % 3: PythonOnlyPoint(float(i + 1), float(i + 1))}) for i in range(10)],
            schema=schema,
        )
        df.collect()

    def test_complex_nested_udt_in_df(self):
        schema = StructType().add("key", LongType()).add("val", PythonOnlyUDT())
        df = self.spark.createDataFrame(
            [(i % 3, PythonOnlyPoint(float(i), float(i))) for i in range(10)], schema=schema
        )
        df.collect()

        gd = df.groupby("key").agg({"val": "collect_list"})
        gd.collect()
        udf = F.udf(lambda k, v: [(k, v[0])], ArrayType(df.schema))
        gd.select(udf(*gd)).collect()

        arrow_udf = F.udf(lambda k, v: [(k, v[0])], ArrayType(df.schema), useArrow=True)
        gd.select(arrow_udf(*gd)).collect()

    def test_udt_with_none(self):
        df = self.spark.range(0, 10, 1, 1)

        def myudf(x):
            if x > 0:
                return PythonOnlyPoint(float(x), float(x))

        with self.temp_func("udf"):
            self.spark.catalog.registerFunction("udf", myudf, PythonOnlyUDT())
            rows = [r[0] for r in df.selectExpr("udf(id)").take(2)]
            self.assertEqual(rows, [None, PythonOnlyPoint(1, 1)])

    def test_infer_schema_with_udt(self):
        row = Row(label=1.0, point=ExamplePoint(1.0, 2.0))
        df = self.spark.createDataFrame([row])
        schema = df.schema
        field = [f for f in schema.fields if f.name == "point"][0]
        self.assertEqual(type(field.dataType), ExamplePointUDT)

        with self.temp_view("labeled_point"):
            df.createOrReplaceTempView("labeled_point")
            point = self.spark.sql("SELECT point FROM labeled_point").head().point
            self.assertEqual(point, ExamplePoint(1.0, 2.0))

        row = Row(label=1.0, point=PythonOnlyPoint(1.0, 2.0))
        df = self.spark.createDataFrame([row])
        schema = df.schema
        field = [f for f in schema.fields if f.name == "point"][0]
        self.assertEqual(type(field.dataType), PythonOnlyUDT)

        with self.temp_view("labeled_point"):
            df.createOrReplaceTempView("labeled_point")
            point = self.spark.sql("SELECT point FROM labeled_point").head().point
            self.assertEqual(point, PythonOnlyPoint(1.0, 2.0))

    def test_infer_schema_with_udt_with_column_names(self):
        row = (1.0, ExamplePoint(1.0, 2.0))
        df = self.spark.createDataFrame([row], ["label", "point"])
        schema = df.schema
        field = [f for f in schema.fields if f.name == "point"][0]
        self.assertEqual(type(field.dataType), ExamplePointUDT)

        with self.temp_view("labeled_point"):
            df.createOrReplaceTempView("labeled_point")
            point = self.spark.sql("SELECT point FROM labeled_point").head().point
            self.assertEqual(point, ExamplePoint(1.0, 2.0))

        row = (1.0, PythonOnlyPoint(1.0, 2.0))
        df = self.spark.createDataFrame([row], ["label", "point"])
        schema = df.schema
        field = [f for f in schema.fields if f.name == "point"][0]
        self.assertEqual(type(field.dataType), PythonOnlyUDT)

        with self.temp_view("labeled_point"):
            df.createOrReplaceTempView("labeled_point")
            point = self.spark.sql("SELECT point FROM labeled_point").head().point
            self.assertEqual(point, PythonOnlyPoint(1.0, 2.0))

    def test_apply_schema_with_udt(self):
        row = (1.0, ExamplePoint(1.0, 2.0))
        schema = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("point", ExamplePointUDT(), False),
            ]
        )
        df = self.spark.createDataFrame([row], schema)
        point = df.head().point
        self.assertEqual(point, ExamplePoint(1.0, 2.0))

        row = (1.0, PythonOnlyPoint(1.0, 2.0))
        schema = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("point", PythonOnlyUDT(), False),
            ]
        )
        df = self.spark.createDataFrame([row], schema)
        point = df.head().point
        self.assertEqual(point, PythonOnlyPoint(1.0, 2.0))

    def test_apply_schema_with_nullable_udt(self):
        rows = [(1.0, ExamplePoint(1.0, 2.0)), (2.0, None)]
        schema = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("point", ExamplePointUDT(), True),
            ]
        )
        df = self.spark.createDataFrame(rows, schema)
        points = [row.point for row in df.collect()]
        self.assertEqual(points, [ExamplePoint(1.0, 2.0), None])

        rows = [(1.0, PythonOnlyPoint(1.0, 2.0)), (2.0, None)]
        schema = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("point", PythonOnlyUDT(), True),
            ]
        )
        df = self.spark.createDataFrame(rows, schema)
        points = [row.point for row in df.collect()]
        self.assertEqual(points, [PythonOnlyPoint(1.0, 2.0), None])

    def test_udf_with_udt(self):
        # UDT input
        row = Row(label=1.0, point=ExamplePoint(1.0, 2.0))
        df = self.spark.createDataFrame([row])
        udf = F.udf(lambda p: p.y, DoubleType())
        self.assertEqual(2.0, df.select(udf(df.point)).first()[0])
        arrow_udf = F.udf(lambda p: p.y, DoubleType(), useArrow=True)
        self.assertEqual(2.0, df.select(arrow_udf(df.point)).first()[0])

        udf2 = F.udf(lambda p: ExamplePoint(p.x + 1, p.y + 1), ExamplePointUDT())
        self.assertEqual(ExamplePoint(2.0, 3.0), df.select(udf2(df.point)).first()[0])
        arrow_udf2 = F.udf(
            lambda p: ExamplePoint(p.x + 1, p.y + 1), ExamplePointUDT(), useArrow=True
        )
        self.assertEqual(ExamplePoint(2.0, 3.0), df.select(arrow_udf2(df.point)).first()[0])

        row = Row(label=1.0, point=PythonOnlyPoint(1.0, 2.0))
        df = self.spark.createDataFrame([row])
        udf = F.udf(lambda p: p.y, DoubleType())
        self.assertEqual(2.0, df.select(udf(df.point)).first()[0])
        arrow_udf = F.udf(lambda p: p.y, DoubleType(), useArrow=True)
        self.assertEqual(2.0, df.select(arrow_udf(df.point)).first()[0])

        udf2 = F.udf(lambda p: PythonOnlyPoint(p.x + 1, p.y + 1), PythonOnlyUDT())
        self.assertEqual(PythonOnlyPoint(2.0, 3.0), df.select(udf2(df.point)).first()[0])
        arrow_udf2 = F.udf(
            lambda p: PythonOnlyPoint(p.x + 1, p.y + 1), PythonOnlyUDT(), useArrow=True
        )
        self.assertEqual(PythonOnlyPoint(2.0, 3.0), df.select(arrow_udf2(df.point)).first()[0])

    def test_rdd_with_udt(self):
        row = Row(label=1.0, point=ExamplePoint(1.0, 2.0))
        df = self.spark.createDataFrame([row])
        self.assertEqual(1.0, df.rdd.map(lambda r: r.point.x).first())

        row = Row(label=1.0, point=PythonOnlyPoint(1.0, 2.0))
        df = self.spark.createDataFrame([row])
        self.assertEqual(1.0, df.rdd.map(lambda r: r.point.x).first())

    def test_parquet_with_udt(self):
        row = Row(label=1.0, point=ExamplePoint(1.0, 2.0))
        df0 = self.spark.createDataFrame([row])
        output_dir = os.path.join(self.tempdir.name, "labeled_point")
        df0.write.parquet(output_dir)
        df1 = self.spark.read.parquet(output_dir)
        point = df1.head().point
        self.assertEqual(point, ExamplePoint(1.0, 2.0))

        row = Row(label=1.0, point=PythonOnlyPoint(1.0, 2.0))
        df0 = self.spark.createDataFrame([row])
        df0.write.parquet(output_dir, mode="overwrite")
        df1 = self.spark.read.parquet(output_dir)
        point = df1.head().point
        self.assertEqual(point, PythonOnlyPoint(1.0, 2.0))

    def test_union_with_udt(self):
        row1 = (1.0, ExamplePoint(1.0, 2.0))
        row2 = (2.0, ExamplePoint(3.0, 4.0))
        schema = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("point", ExamplePointUDT(), False),
            ]
        )
        df1 = self.spark.createDataFrame([row1], schema)
        df2 = self.spark.createDataFrame([row2], schema)

        result = df1.union(df2).orderBy("label").collect()
        self.assertEqual(
            result,
            [
                Row(label=1.0, point=ExamplePoint(1.0, 2.0)),
                Row(label=2.0, point=ExamplePoint(3.0, 4.0)),
            ],
        )

    def test_cast_to_string_with_udt(self):
        row = (ExamplePoint(1.0, 2.0), PythonOnlyPoint(3.0, 4.0))
        schema = StructType(
            [
                StructField("point", ExamplePointUDT(), False),
                StructField("pypoint", PythonOnlyUDT(), False),
            ]
        )
        df = self.spark.createDataFrame([row], schema)

        result = df.select(F.col("point").cast("string"), F.col("pypoint").cast("string")).head()
        self.assertEqual(result, Row(point="(1.0, 2.0)", pypoint="[3.0, 4.0]"))

    def test_cast_to_udt_with_udt(self):
        row = Row(point=ExamplePoint(1.0, 2.0), python_only_point=PythonOnlyPoint(1.0, 2.0))
        df = self.spark.createDataFrame([row])
        with self.assertRaises(AnalysisException):
            df.select(F.col("point").cast(PythonOnlyUDT())).collect()
        with self.assertRaises(AnalysisException):
            df.select(F.col("python_only_point").cast(ExamplePointUDT())).collect()

    def test_struct_type(self):
        struct1 = StructType().add("f1", StringType(), True).add("f2", StringType(), True, None)
        struct2 = StructType(
            [StructField("f1", StringType(), True), StructField("f2", StringType(), True, None)]
        )
        self.assertEqual(struct1.fieldNames(), struct2.names)
        self.assertEqual(struct1, struct2)

        struct1 = StructType().add("f1", StringType(), True).add("f2", StringType(), True, None)
        struct2 = StructType([StructField("f1", StringType(), True)])
        self.assertNotEqual(struct1.fieldNames(), struct2.names)
        self.assertNotEqual(struct1, struct2)

        struct1 = (
            StructType()
            .add(StructField("f1", StringType(), True))
            .add(StructField("f2", StringType(), True, None))
        )
        struct2 = StructType(
            [StructField("f1", StringType(), True), StructField("f2", StringType(), True, None)]
        )
        self.assertEqual(struct1.fieldNames(), struct2.names)
        self.assertEqual(struct1, struct2)

        struct1 = (
            StructType()
            .add(StructField("f1", StringType(), True))
            .add(StructField("f2", StringType(), True, None))
        )
        struct2 = StructType([StructField("f1", StringType(), True)])
        self.assertNotEqual(struct1.fieldNames(), struct2.names)
        self.assertNotEqual(struct1, struct2)

        # Catch exception raised during improper construction
        self.assertRaises(ValueError, lambda: StructType().add("name"))

        struct1 = StructType().add("f1", StringType(), True).add("f2", StringType(), True, None)
        for field in struct1:
            self.assertIsInstance(field, StructField)

        struct1 = StructType().add("f1", StringType(), True).add("f2", StringType(), True, None)
        self.assertEqual(len(struct1), 2)

        struct1 = StructType().add("f1", StringType(), True).add("f2", StringType(), True, None)
        self.assertIs(struct1["f1"], struct1.fields[0])
        self.assertIs(struct1[0], struct1.fields[0])
        self.assertEqual(struct1[0:1], StructType(struct1.fields[0:1]))
        self.assertRaises(KeyError, lambda: struct1["f9"])
        self.assertRaises(IndexError, lambda: struct1[9])
        self.assertRaises(TypeError, lambda: struct1[9.9])

    def test_parse_datatype_json_string(self):
        from pyspark.sql.types import _parse_datatype_json_string

        for dataType in [
            StringType(),
            CharType(5),
            VarcharType(10),
            BinaryType(),
            BooleanType(),
            DecimalType(),
            DecimalType(10, 2),
            FloatType(),
            DoubleType(),
            ByteType(),
            ShortType(),
            IntegerType(),
            LongType(),
            DateType(),
            TimeType(5),
            TimestampType(),
            TimestampNTZType(),
            NullType(),
            GeographyType(4326),
            GeographyType("ANY"),
            GeometryType(0),
            GeometryType(4326),
            GeometryType("ANY"),
            VariantType(),
            YearMonthIntervalType(),
            YearMonthIntervalType(YearMonthIntervalType.YEAR),
            YearMonthIntervalType(YearMonthIntervalType.YEAR, YearMonthIntervalType.MONTH),
            DayTimeIntervalType(),
            DayTimeIntervalType(DayTimeIntervalType.DAY),
            DayTimeIntervalType(DayTimeIntervalType.HOUR, DayTimeIntervalType.SECOND),
            CalendarIntervalType(),
        ]:
            json_str = dataType.json()
            parsed = _parse_datatype_json_string(json_str)
            self.assertEqual(dataType, parsed)

    def test_parse_datatype_string(self):
        from pyspark.sql.types import _all_mappable_types, _parse_datatype_string

        for k, t in _all_mappable_types.items():
            self.assertEqual(t(), _parse_datatype_string(k))

        self.assertEqual(IntegerType(), _parse_datatype_string("int"))
        self.assertEqual(StringType(), _parse_datatype_string("string"))
        self.assertEqual(CharType(1), _parse_datatype_string("char(1)"))
        self.assertEqual(CharType(10), _parse_datatype_string("char( 10   )"))
        self.assertEqual(CharType(11), _parse_datatype_string("char( 11)"))
        self.assertEqual(VarcharType(1), _parse_datatype_string("varchar(1)"))
        self.assertEqual(VarcharType(10), _parse_datatype_string("varchar( 10   )"))
        self.assertEqual(VarcharType(11), _parse_datatype_string("varchar( 11)"))
        self.assertEqual(DecimalType(1, 1), _parse_datatype_string("decimal(1  ,1)"))
        self.assertEqual(DecimalType(10, 1), _parse_datatype_string("decimal( 10,1 )"))
        self.assertEqual(DecimalType(11, 1), _parse_datatype_string("decimal(11,1)"))
        self.assertEqual(ArrayType(IntegerType()), _parse_datatype_string("array<int >"))
        self.assertEqual(
            MapType(IntegerType(), DoubleType()), _parse_datatype_string("map< int, double  >")
        )
        self.assertEqual(
            StructType([StructField("a", IntegerType()), StructField("c", DoubleType())]),
            _parse_datatype_string("struct<a:int, c:double >"),
        )
        self.assertEqual(
            StructType([StructField("a", IntegerType()), StructField("c", DoubleType())]),
            _parse_datatype_string("a:int, c:double"),
        )
        self.assertEqual(
            StructType([StructField("a", IntegerType()), StructField("c", DoubleType())]),
            _parse_datatype_string("a INT, c DOUBLE"),
        )
        self.assertEqual(VariantType(), _parse_datatype_string("variant"))
        self.assertEqual(TimeType(5), _parse_datatype_string("time(5)"))
        self.assertEqual(TimeType(), _parse_datatype_string("time( 6 )"))

    def test_tree_string(self):
        schema1 = DataType.fromDDL("c1 INT, c2 STRUCT<c3: INT, c4: STRUCT<c5: INT, c6: INT>>")

        self.assertEqual(
            schema1.treeString().split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: struct (nullable = true)",
                " |    |-- c3: integer (nullable = true)",
                " |    |-- c4: struct (nullable = true)",
                " |    |    |-- c5: integer (nullable = true)",
                " |    |    |-- c6: integer (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema1.treeString(-1).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: struct (nullable = true)",
                " |    |-- c3: integer (nullable = true)",
                " |    |-- c4: struct (nullable = true)",
                " |    |    |-- c5: integer (nullable = true)",
                " |    |    |-- c6: integer (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema1.treeString(0).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: struct (nullable = true)",
                " |    |-- c3: integer (nullable = true)",
                " |    |-- c4: struct (nullable = true)",
                " |    |    |-- c5: integer (nullable = true)",
                " |    |    |-- c6: integer (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema1.treeString(1).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: struct (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema1.treeString(2).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: struct (nullable = true)",
                " |    |-- c3: integer (nullable = true)",
                " |    |-- c4: struct (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema1.treeString(3).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: struct (nullable = true)",
                " |    |-- c3: integer (nullable = true)",
                " |    |-- c4: struct (nullable = true)",
                " |    |    |-- c5: integer (nullable = true)",
                " |    |    |-- c6: integer (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema1.treeString(4).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: struct (nullable = true)",
                " |    |-- c3: integer (nullable = true)",
                " |    |-- c4: struct (nullable = true)",
                " |    |    |-- c5: integer (nullable = true)",
                " |    |    |-- c6: integer (nullable = true)",
                "",
            ],
        )

        schema2 = DataType.fromDDL(
            "c1 INT, c2 ARRAY<STRUCT<c3: INT>>, c4 STRUCT<c5: INT, c6: ARRAY<ARRAY<INT>>>"
        )
        self.assertEqual(
            schema2.treeString(0).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: array (nullable = true)",
                " |    |-- element: struct (containsNull = true)",
                " |    |    |-- c3: integer (nullable = true)",
                " |-- c4: struct (nullable = true)",
                " |    |-- c5: integer (nullable = true)",
                " |    |-- c6: array (nullable = true)",
                " |    |    |-- element: array (containsNull = true)",
                " |    |    |    |-- element: integer (containsNull = true)",
                "",
            ],
        )
        self.assertEqual(
            schema2.treeString(1).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: array (nullable = true)",
                " |-- c4: struct (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema2.treeString(2).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: array (nullable = true)",
                " |    |-- element: struct (containsNull = true)",
                " |-- c4: struct (nullable = true)",
                " |    |-- c5: integer (nullable = true)",
                " |    |-- c6: array (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema2.treeString(3).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: array (nullable = true)",
                " |    |-- element: struct (containsNull = true)",
                " |    |    |-- c3: integer (nullable = true)",
                " |-- c4: struct (nullable = true)",
                " |    |-- c5: integer (nullable = true)",
                " |    |-- c6: array (nullable = true)",
                " |    |    |-- element: array (containsNull = true)",
                "",
            ],
        )
        self.assertEqual(
            schema2.treeString(4).split("\n"),
            [
                "root",
                " |-- c1: integer (nullable = true)",
                " |-- c2: array (nullable = true)",
                " |    |-- element: struct (containsNull = true)",
                " |    |    |-- c3: integer (nullable = true)",
                " |-- c4: struct (nullable = true)",
                " |    |-- c5: integer (nullable = true)",
                " |    |-- c6: array (nullable = true)",
                " |    |    |-- element: array (containsNull = true)",
                " |    |    |    |-- element: integer (containsNull = true)",
                "",
            ],
        )

        schema3 = DataType.fromDDL(
            "c1 MAP<INT, STRUCT<c2: MAP<INT, INT>>>, c3 STRUCT<c4: MAP<INT, MAP<INT, INT>>>"
        )
        self.assertEqual(
            schema3.treeString(0).split("\n"),
            [
                "root",
                " |-- c1: map (nullable = true)",
                " |    |-- key: integer",
                " |    |-- value: struct (valueContainsNull = true)",
                " |    |    |-- c2: map (nullable = true)",
                " |    |    |    |-- key: integer",
                " |    |    |    |-- value: integer (valueContainsNull = true)",
                " |-- c3: struct (nullable = true)",
                " |    |-- c4: map (nullable = true)",
                " |    |    |-- key: integer",
                " |    |    |-- value: map (valueContainsNull = true)",
                " |    |    |    |-- key: integer",
                " |    |    |    |-- value: integer (valueContainsNull = true)",
                "",
            ],
        )
        self.assertEqual(
            schema3.treeString(1).split("\n"),
            [
                "root",
                " |-- c1: map (nullable = true)",
                " |-- c3: struct (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema3.treeString(2).split("\n"),
            [
                "root",
                " |-- c1: map (nullable = true)",
                " |    |-- key: integer",
                " |    |-- value: struct (valueContainsNull = true)",
                " |-- c3: struct (nullable = true)",
                " |    |-- c4: map (nullable = true)",
                "",
            ],
        )
        self.assertEqual(
            schema3.treeString(3).split("\n"),
            [
                "root",
                " |-- c1: map (nullable = true)",
                " |    |-- key: integer",
                " |    |-- value: struct (valueContainsNull = true)",
                " |    |    |-- c2: map (nullable = true)",
                " |-- c3: struct (nullable = true)",
                " |    |-- c4: map (nullable = true)",
                " |    |    |-- key: integer",
                " |    |    |-- value: map (valueContainsNull = true)",
                "",
            ],
        )
        self.assertEqual(
            schema3.treeString(4).split("\n"),
            [
                "root",
                " |-- c1: map (nullable = true)",
                " |    |-- key: integer",
                " |    |-- value: struct (valueContainsNull = true)",
                " |    |    |-- c2: map (nullable = true)",
                " |    |    |    |-- key: integer",
                " |    |    |    |-- value: integer (valueContainsNull = true)",
                " |-- c3: struct (nullable = true)",
                " |    |-- c4: map (nullable = true)",
                " |    |    |-- key: integer",
                " |    |    |-- value: map (valueContainsNull = true)",
                " |    |    |    |-- key: integer",
                " |    |    |    |-- value: integer (valueContainsNull = true)",
                "",
            ],
        )

    def test_tree_string_for_builtin_types(self):
        schema = (
            StructType()
            .add("n", NullType())
            .add("str", StringType())
            .add("c", CharType(10))
            .add("v", VarcharType(10))
            .add("bin", BinaryType())
            .add("bool", BooleanType())
            .add("date", DateType())
            .add("time", TimeType())
            .add("ts", TimestampType())
            .add("ts_ntz", TimestampNTZType())
            .add("dec", DecimalType(10, 2))
            .add("double", DoubleType())
            .add("float", FloatType())
            .add("long", LongType())
            .add("int", IntegerType())
            .add("short", ShortType())
            .add("byte", ByteType())
            .add("ym_interval_1", YearMonthIntervalType())
            .add("ym_interval_2", YearMonthIntervalType(YearMonthIntervalType.YEAR))
            .add(
                "ym_interval_3",
                YearMonthIntervalType(YearMonthIntervalType.YEAR, YearMonthIntervalType.MONTH),
            )
            .add("dt_interval_1", DayTimeIntervalType())
            .add("dt_interval_2", DayTimeIntervalType(DayTimeIntervalType.DAY))
            .add(
                "dt_interval_3",
                DayTimeIntervalType(DayTimeIntervalType.HOUR, DayTimeIntervalType.SECOND),
            )
            .add("cal_interval", CalendarIntervalType())
            .add("var", VariantType())
        )
        self.assertEqual(
            schema.treeString().split("\n"),
            [
                "root",
                " |-- n: void (nullable = true)",
                " |-- str: string (nullable = true)",
                " |-- c: char(10) (nullable = true)",
                " |-- v: varchar(10) (nullable = true)",
                " |-- bin: binary (nullable = true)",
                " |-- bool: boolean (nullable = true)",
                " |-- date: date (nullable = true)",
                " |-- time: time(6) (nullable = true)",
                " |-- ts: timestamp (nullable = true)",
                " |-- ts_ntz: timestamp_ntz (nullable = true)",
                " |-- dec: decimal(10,2) (nullable = true)",
                " |-- double: double (nullable = true)",
                " |-- float: float (nullable = true)",
                " |-- long: long (nullable = true)",
                " |-- int: integer (nullable = true)",
                " |-- short: short (nullable = true)",
                " |-- byte: byte (nullable = true)",
                " |-- ym_interval_1: interval year to month (nullable = true)",
                " |-- ym_interval_2: interval year (nullable = true)",
                " |-- ym_interval_3: interval year to month (nullable = true)",
                " |-- dt_interval_1: interval day to second (nullable = true)",
                " |-- dt_interval_2: interval day (nullable = true)",
                " |-- dt_interval_3: interval hour to second (nullable = true)",
                " |-- cal_interval: interval (nullable = true)",
                " |-- var: variant (nullable = true)",
                "",
            ],
        )

    def test_metadata_null(self):
        schema = StructType(
            [
                StructField("f1", StringType(), True, None),
                StructField("f2", StringType(), True, {"a": None}),
            ]
        )
        self.spark.createDataFrame([["a", "b"], ["c", "d"]], schema)

    def test_access_nested_types(self):
        df = self.spark.createDataFrame([Row(l=[1], r=Row(a=1, b="b"), d={"k": "v"})])
        self.assertEqual(1, df.select(df.l[0]).first()[0])
        self.assertEqual(1, df.select(df.l.getItem(0)).first()[0])
        self.assertEqual(1, df.select(df.r.a).first()[0])
        self.assertEqual("b", df.select(df.r.getField("b")).first()[0])
        self.assertEqual("v", df.select(df.d["k"]).first()[0])
        self.assertEqual("v", df.select(df.d.getItem("k")).first()[0])

        # Deprecated behaviors
        map_col = F.create_map(F.lit(0), F.lit(100), F.lit(1), F.lit(200))
        self.assertEqual(
            self.spark.range(1).withColumn("mapped", map_col.getItem(F.col("id"))).first()[1], 100
        )

        struct_col = F.struct(F.lit(0), F.lit(100), F.lit(1), F.lit(200))
        self.assertEqual(
            self.spark.range(1).withColumn("struct", struct_col.getField(F.lit("col1"))).first()[1],
            0,
        )

    def test_infer_long_type(self):
        longrow = [Row(f1="a", f2=100000000000000)]
        df = self.sc.parallelize(longrow).toDF()
        self.assertEqual(df.schema.fields[1].dataType, LongType())

        # this saving as Parquet caused issues as well.
        output_dir = os.path.join(self.tempdir.name, "infer_long_type")
        df.write.parquet(output_dir)
        df1 = self.spark.read.parquet(output_dir)
        self.assertEqual("a", df1.first().f1)
        self.assertEqual(100000000000000, df1.first().f2)

        self.assertEqual(_infer_type(1), LongType())
        self.assertEqual(_infer_type(2**10), LongType())
        self.assertEqual(_infer_type(2**20), LongType())
        self.assertEqual(_infer_type(2**31 - 1), LongType())
        self.assertEqual(_infer_type(2**31), LongType())
        self.assertEqual(_infer_type(2**61), LongType())
        self.assertEqual(_infer_type(2**71), LongType())

    def test_infer_binary_type(self):
        binaryrow = [Row(f1="a", f2=b"abcd")]
        df = self.sc.parallelize(binaryrow).toDF()
        self.assertEqual(df.schema.fields[1].dataType, BinaryType())

        # this saving as Parquet caused issues as well.
        output_dir = os.path.join(self.tempdir.name, "infer_binary_type")
        df.write.parquet(output_dir)
        df1 = self.spark.read.parquet(output_dir)
        self.assertEqual("a", df1.first().f1)
        self.assertEqual(b"abcd", df1.first().f2)

        self.assertEqual(_infer_type(b""), BinaryType())
        self.assertEqual(_infer_type(b"1234"), BinaryType())

    def test_merge_type(self):
        self.assertEqual(_merge_type(LongType(), NullType()), LongType())
        self.assertEqual(_merge_type(NullType(), LongType()), LongType())

        self.assertEqual(_merge_type(LongType(), LongType()), LongType())

        self.assertEqual(
            _merge_type(ArrayType(LongType()), ArrayType(LongType())), ArrayType(LongType())
        )
        with self.assertRaises(PySparkTypeError) as pe:
            _merge_type(ArrayType(LongType()), ArrayType(DoubleType()))
        self.check_error(
            exception=pe.exception,
            errorClass="CANNOT_MERGE_TYPE",
            messageParameters={"data_type1": "LongType", "data_type2": "DoubleType"},
        )

        self.assertEqual(
            _merge_type(MapType(StringType(), LongType()), MapType(StringType(), LongType())),
            MapType(StringType(), LongType()),
        )

        self.assertEqual(
            _merge_type(MapType(StringType(), LongType()), MapType(DoubleType(), LongType())),
            MapType(StringType(), LongType()),
        )

        with self.assertRaises(PySparkTypeError) as pe:
            _merge_type(MapType(StringType(), LongType()), MapType(StringType(), DoubleType()))
        self.check_error(
            exception=pe.exception,
            errorClass="CANNOT_MERGE_TYPE",
            messageParameters={"data_type1": "LongType", "data_type2": "DoubleType"},
        )

        self.assertEqual(
            _merge_type(
                StructType([StructField("f1", LongType()), StructField("f2", StringType())]),
                StructType([StructField("f1", LongType()), StructField("f2", StringType())]),
            ),
            StructType([StructField("f1", LongType()), StructField("f2", StringType())]),
        )
        with self.assertRaises(PySparkTypeError) as pe:
            _merge_type(
                StructType([StructField("f1", LongType()), StructField("f2", StringType())]),
                StructType([StructField("f1", DoubleType()), StructField("f2", StringType())]),
            )
        self.check_error(
            exception=pe.exception,
            errorClass="CANNOT_MERGE_TYPE",
            messageParameters={"data_type1": "LongType", "data_type2": "DoubleType"},
        )

        self.assertEqual(
            _merge_type(
                StructType([StructField("f1", StructType([StructField("f2", LongType())]))]),
                StructType([StructField("f1", StructType([StructField("f2", LongType())]))]),
            ),
            StructType([StructField("f1", StructType([StructField("f2", LongType())]))]),
        )
        self.assertEqual(
            _merge_type(
                StructType([StructField("f1", StructType([StructField("f2", LongType())]))]),
                StructType([StructField("f1", StructType([StructField("f2", StringType())]))]),
            ),
            StructType([StructField("f1", StructType([StructField("f2", StringType())]))]),
        )

        self.assertEqual(
            _merge_type(
                StructType(
                    [StructField("f1", ArrayType(LongType())), StructField("f2", StringType())]
                ),
                StructType(
                    [StructField("f1", ArrayType(LongType())), StructField("f2", StringType())]
                ),
            ),
            StructType([StructField("f1", ArrayType(LongType())), StructField("f2", StringType())]),
        )
        with self.assertRaises(PySparkTypeError) as pe:
            _merge_type(
                StructType(
                    [StructField("f1", ArrayType(LongType())), StructField("f2", StringType())]
                ),
                StructType(
                    [StructField("f1", ArrayType(DoubleType())), StructField("f2", StringType())]
                ),
            )
        self.check_error(
            exception=pe.exception,
            errorClass="CANNOT_MERGE_TYPE",
            messageParameters={"data_type1": "LongType", "data_type2": "DoubleType"},
        )

        self.assertEqual(
            _merge_type(
                StructType(
                    [
                        StructField("f1", MapType(StringType(), LongType())),
                        StructField("f2", StringType()),
                    ]
                ),
                StructType(
                    [
                        StructField("f1", MapType(StringType(), LongType())),
                        StructField("f2", StringType()),
                    ]
                ),
            ),
            StructType(
                [
                    StructField("f1", MapType(StringType(), LongType())),
                    StructField("f2", StringType()),
                ]
            ),
        )
        with self.assertRaises(PySparkTypeError) as pe:
            _merge_type(
                StructType(
                    [
                        StructField("f1", MapType(StringType(), LongType())),
                        StructField("f2", StringType()),
                    ]
                ),
                StructType(
                    [
                        StructField("f1", MapType(StringType(), DoubleType())),
                        StructField("f2", StringType()),
                    ]
                ),
            )
        self.check_error(
            exception=pe.exception,
            errorClass="CANNOT_MERGE_TYPE",
            messageParameters={"data_type1": "LongType", "data_type2": "DoubleType"},
        )

        self.assertEqual(
            _merge_type(
                StructType([StructField("f1", ArrayType(MapType(StringType(), LongType())))]),
                StructType([StructField("f1", ArrayType(MapType(StringType(), LongType())))]),
            ),
            StructType([StructField("f1", ArrayType(MapType(StringType(), LongType())))]),
        )
        self.assertEqual(
            _merge_type(
                StructType([StructField("f1", ArrayType(MapType(StringType(), LongType())))]),
                StructType([StructField("f1", ArrayType(MapType(DoubleType(), LongType())))]),
            ),
            StructType([StructField("f1", ArrayType(MapType(StringType(), LongType())))]),
        )

    # test for SPARK-16542
    def test_array_types(self):
        # This test need to make sure that the Scala type selected is at least
        # as large as the python's types. This is necessary because python's
        # array types depend on C implementation on the machine. Therefore there
        # is no machine independent correspondence between python's array types
        # and Scala types.
        # See: https://docs.python.org/2/library/array.html

        def assertCollectSuccess(typecode, value):
            row = Row(myarray=array.array(typecode, [value]))
            df = self.spark.createDataFrame([row])
            self.assertEqual(df.first()["myarray"][0], value)

        # supported string types
        #
        # String types in python's array are "u" for Py_UNICODE and "c" for char.
        # "u" will be removed in python 4, and "c" is not supported in python 3.
        supported_string_types = []
        if sys.version_info[0] < 4:
            supported_string_types += ["u"]
            # test unicode
            assertCollectSuccess("u", "a")

        # supported float and double
        #
        # Test max, min, and precision for float and double, assuming IEEE 754
        # floating-point format.
        supported_fractional_types = ["f", "d"]
        assertCollectSuccess("f", ctypes.c_float(1e38).value)
        assertCollectSuccess("f", ctypes.c_float(1e-38).value)
        assertCollectSuccess("f", ctypes.c_float(1.123456).value)
        assertCollectSuccess("d", sys.float_info.max)
        assertCollectSuccess("d", sys.float_info.min)
        assertCollectSuccess("d", sys.float_info.epsilon)

        # supported signed int types
        #
        # The size of C types changes with implementation, we need to make sure
        # that there is no overflow error on the platform running this test.
        supported_signed_int_types = list(
            set(_array_signed_int_typecode_ctype_mappings.keys()).intersection(
                set(_array_type_mappings.keys())
            )
        )
        for t in supported_signed_int_types:
            ctype = _array_signed_int_typecode_ctype_mappings[t]
            max_val = 2 ** (ctypes.sizeof(ctype) * 8 - 1)
            assertCollectSuccess(t, max_val - 1)
            assertCollectSuccess(t, -max_val)

        # supported unsigned int types
        #
        # JVM does not have unsigned types. We need to be very careful to make
        # sure that there is no overflow error.
        supported_unsigned_int_types = list(
            set(_array_unsigned_int_typecode_ctype_mappings.keys()).intersection(
                set(_array_type_mappings.keys())
            )
        )
        for t in supported_unsigned_int_types:
            ctype = _array_unsigned_int_typecode_ctype_mappings[t]
            assertCollectSuccess(t, 2 ** (ctypes.sizeof(ctype) * 8) - 1)

        # all supported types
        #
        # Make sure the types tested above:
        # 1. are all supported types
        # 2. cover all supported types
        supported_types = (
            supported_string_types
            + supported_fractional_types
            + supported_signed_int_types
            + supported_unsigned_int_types
        )
        self.assertEqual(set(supported_types), set(_array_type_mappings.keys()))

        # all unsupported types
        #
        # Keys in _array_type_mappings is a complete list of all supported types,
        # and types not in _array_type_mappings are considered unsupported.
        # PyPy seems not having array.typecodes.
        all_types = set(["b", "B", "u", "h", "H", "i", "I", "l", "L", "q", "Q", "f", "d"])
        unsupported_types = all_types - set(supported_types)
        # test unsupported types
        for t in unsupported_types:
            with self.assertRaises(PySparkTypeError) as pe:
                a = array.array(t)
                self.spark.createDataFrame([Row(myarray=a)]).collect()

            self.check_error(
                exception=pe.exception,
                errorClass="CANNOT_INFER_TYPE_FOR_FIELD",
                messageParameters={"field_name": "myarray"},
            )

    def test_repr(self):
        instances = [
            NullType(),
            StringType(),
            StringType("UTF8_BINARY"),
            StringType("UTF8_LCASE"),
            StringType("UNICODE"),
            StringType("UNICODE_CI"),
            CharType(10),
            CharType(10, "UTF8_BINARY"),
            CharType(10, "UTF8_LCASE"),
            VarcharType(10),
            VarcharType(10, "UTF8_BINARY"),
            VarcharType(10, "UNICODE_CI"),
            BinaryType(),
            BooleanType(),
            DateType(),
            TimeType(),
            TimestampType(),
            DecimalType(),
            DoubleType(),
            FloatType(),
            ByteType(),
            IntegerType(),
            LongType(),
            ShortType(),
            CalendarIntervalType(),
            ArrayType(StringType()),
            MapType(StringType(), IntegerType()),
            StructField("f1", StringType(), True),
            StructType([StructField("f1", StringType(), True)]),
            VariantType(),
        ]
        for instance in instances:
            self.assertEqual(eval(repr(instance)), instance)

    def test_hashable(self):
        for dt in [
            NullType(),
            StringType(),
            StringType("UTF8_BINARY"),
            StringType("UTF8_LCASE"),
            StringType("UNICODE"),
            StringType("UNICODE_CI"),
            CharType(10),
            VarcharType(10),
            BinaryType(),
            BooleanType(),
            DateType(),
            TimeType(),
            TimestampType(),
            TimestampNTZType(),
            TimeType(),
            DecimalType(),
            DoubleType(),
            FloatType(),
            ByteType(),
            IntegerType(),
            LongType(),
            ShortType(),
            DayTimeIntervalType(),
            YearMonthIntervalType(),
            CalendarIntervalType(),
            ArrayType(StringType()),
            MapType(StringType(), IntegerType()),
            StructField("f1", StringType(), True),
            StructType([StructField("f1", StringType(), True)]),
            VariantType(),
            GeometryType(0),
            GeographyType(4326),
            ExamplePointUDT(),
        ]:
            _ = hash(dt)

    def test_daytime_interval_type_constructor(self):
        # SPARK-37277: Test constructors in day time interval.
        self.assertEqual(DayTimeIntervalType().simpleString(), "interval day to second")
        self.assertEqual(
            DayTimeIntervalType(DayTimeIntervalType.DAY).simpleString(), "interval day"
        )
        self.assertEqual(
            DayTimeIntervalType(
                DayTimeIntervalType.HOUR, DayTimeIntervalType.SECOND
            ).simpleString(),
            "interval hour to second",
        )

        with self.assertRaises(PySparkRuntimeError) as pe:
            DayTimeIntervalType(endField=DayTimeIntervalType.SECOND)

        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_INTERVAL_CASTING",
            messageParameters={"start_field": "None", "end_field": "3"},
        )

        with self.assertRaises(PySparkRuntimeError) as pe:
            DayTimeIntervalType(123)

        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_INTERVAL_CASTING",
            messageParameters={"start_field": "123", "end_field": "123"},
        )

        with self.assertRaises(PySparkRuntimeError) as pe:
            DayTimeIntervalType(DayTimeIntervalType.DAY, 321)

        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_INTERVAL_CASTING",
            messageParameters={"start_field": "0", "end_field": "321"},
        )

    def test_daytime_interval_type(self):
        # SPARK-37277: Support DayTimeIntervalType in createDataFrame
        timedetlas = [
            (datetime.timedelta(microseconds=123),),
            (
                datetime.timedelta(
                    days=1, seconds=23, microseconds=123, milliseconds=4, minutes=5, hours=11
                ),
            ),
            (datetime.timedelta(microseconds=-123),),
            (datetime.timedelta(days=-1),),
            (datetime.timedelta(microseconds=388629894454999981),),
            (datetime.timedelta(days=-1, seconds=86399, microseconds=999999),),  # -1 microsecond
        ]
        df = self.spark.createDataFrame(timedetlas, schema="td interval day to second")
        self.assertEqual(set(r.td for r in df.collect()), set(set(r[0] for r in timedetlas)))

        exprs = [
            "INTERVAL '1 02:03:04' DAY TO SECOND AS a",
            "INTERVAL '1 02:03' DAY TO MINUTE AS b",
            "INTERVAL '1 02' DAY TO HOUR AS c",
            "INTERVAL '1' DAY AS d",
            "INTERVAL '26:03:04' HOUR TO SECOND AS e",
            "INTERVAL '26:03' HOUR TO MINUTE AS f",
            "INTERVAL '26' HOUR AS g",
            "INTERVAL '1563:04' MINUTE TO SECOND AS h",
            "INTERVAL '1563' MINUTE AS i",
            "INTERVAL '93784' SECOND AS j",
        ]
        df = self.spark.range(1).selectExpr(exprs)

        actual = list(df.first())
        expected = [
            datetime.timedelta(days=1, hours=2, minutes=3, seconds=4),
            datetime.timedelta(days=1, hours=2, minutes=3),
            datetime.timedelta(days=1, hours=2),
            datetime.timedelta(days=1),
            datetime.timedelta(hours=26, minutes=3, seconds=4),
            datetime.timedelta(hours=26, minutes=3),
            datetime.timedelta(hours=26),
            datetime.timedelta(minutes=1563, seconds=4),
            datetime.timedelta(minutes=1563),
            datetime.timedelta(seconds=93784),
        ]

        for n, (a, e) in enumerate(zip(actual, expected)):
            self.assertEqual(a, e, "%s does not match with %s" % (exprs[n], expected[n]))

    def test_timestamp_nanos_type(self):
        from pyspark.sql.types import _parse_datatype_string

        # SPARK-57462: createDataFrame / collect with an explicit nanosecond timestamp schema.
        # The types are behind a preview flag on the server; it is on under tests, but set it
        # explicitly rather than relying on that default.
        with self.sql_conf({"spark.sql.timestampNanosTypes.enabled": True}):
            schema = StructType(
                [
                    StructField("ntz", TimestampNTZNanosType(9), True),
                    StructField("ltz", TimestampLTZNanosType(7), True),
                ]
            )
            # The JVM DDL parser and the Python JSON reader must agree on the type names.
            self.assertEqual(
                schema,
                _parse_datatype_string("ntz timestamp_ntz(9), ltz timestamp_ltz(7)"),
            )

            # datetime.datetime is microsecond-resolution, so values cross the Python boundary at
            # microsecond precision; naive values round-trip exactly (see the class docstrings).
            ts = datetime.datetime(2020, 1, 2, 3, 4, 5, 123456)
            df = self.spark.createDataFrame([(ts, ts), (None, None)], schema)
            self.assertEqual(schema, df.schema)

            rows = df.collect()
            self.assertEqual(2, len(rows))
            self.assertEqual(ts, rows[0].ntz)
            self.assertEqual(ts, rows[0].ltz)
            self.assertIsNone(rows[1].ntz)
            self.assertIsNone(rows[1].ltz)

            # The server keeps the full precision: the microsecond truncation above is a property
            # of datetime.datetime, not of the stored value.
            nanos = self.spark.sql(
                "SELECT CAST('2020-01-02 03:04:05.123456789' AS TIMESTAMP_NTZ(9)) AS ts"
            )
            self.assertEqual(TimestampNTZNanosType(9), nanos.schema["ts"].dataType)
            self.assertEqual(
                "2020-01-02 03:04:05.123456789",
                nanos.select(F.col("ts").cast("string")).first()[0],
            )
            # ... and the same value truncates to microseconds when collected as a datetime.
            self.assertEqual(datetime.datetime(2020, 1, 2, 3, 4, 5, 123456), nanos.first().ts)

    def test_timestamp_nanos_type_preview_flag_off(self):
        # SPARK-57462: with the preview flag off, the classic explicit-schema createDataFrame
        # path (which goes through EvaluatePython.makeFromJava, not the row encoder) must not
        # execute; the eager guard on makeFromJava enforces that with FEATURE_NOT_ENABLED.
        schema = StructType([StructField("ts", TimestampNTZNanosType(9))])
        data = [(datetime.datetime(2020, 1, 1),)]
        with self.sql_conf({"spark.sql.timestampNanosTypes.enabled": False}):
            with self.assertRaises(Exception) as pe:
                self.spark.createDataFrame(data, schema).collect()
            # Assert the specific condition rather than any failure (the JVM SparkThrowable message
            # carries the [FEATURE_NOT_ENABLED] token); a bare assertRaises would pass on any error.
            self.assertIn("FEATURE_NOT_ENABLED", str(pe.exception))

    def test_timestamp_nanos_type_python_udf(self):
        # SPARK-57462: a Python UDF with a nanosecond return type exercises makeFromJava
        # (Python -> JVM). useArrow=False forces the classic Py4J path; the Arrow-based UDF path is
        # covered by test_timestamp_nanos_type_arrow_udf. The value round-trips at microsecond
        # resolution.
        from pyspark.sql.functions import udf

        with self.sql_conf({"spark.sql.timestampNanosTypes.enabled": True}):
            value = datetime.datetime(2021, 6, 7, 8, 9, 10, 123456)
            nanos_udf = udf(lambda _: value, returnType=TimestampLTZNanosType(9), useArrow=False)
            row = self.spark.range(1).select(nanos_udf("id").alias("ts")).first()
            self.assertEqual(value, row.ts)

    def test_timestamp_nanos_type_map_key_collision(self):
        # SPARK-57462: two nanosecond keys that differ only below a microsecond collapse to the
        # same microsecond-resolution Python key. Rather than silently drop a map entry, the
        # Python-side guard fails deterministically with a specific error naming the key type.
        with self.sql_conf({"spark.sql.timestampNanosTypes.enabled": True}):
            df = self.spark.sql(
                "SELECT map("
                "CAST('2020-01-01 00:00:00.123456700' AS TIMESTAMP_NTZ(9)), 1, "
                "CAST('2020-01-01 00:00:00.123456800' AS TIMESTAMP_NTZ(9)), 2) AS m"
            )
            with self.assertRaises(PySparkTypeError) as pe:
                df.collect()
            self.check_error(
                exception=pe.exception,
                errorClass="TIMESTAMP_NANOS_PYTHON_MAP_KEY",
                messageParameters={"type": "timestamp_ntz(9)"},
            )

    def test_timestamp_nanos_type_python_udf_input(self):
        # SPARK-57462: a Python UDF that takes a nanosecond column as an *argument* exercises the
        # JVM -> Python direction of EvaluatePython.toJava (the TimestampNanosVal -> epochMicros
        # arm) through the UDF-input caller, which the collect-based tests above do not reach.
        # useArrow=False forces the classic Py4J path; the value round-trips at microsecond
        # resolution (datetime.datetime is microsecond-precision).
        from pyspark.sql.functions import udf

        with self.sql_conf({"spark.sql.timestampNanosTypes.enabled": True}):
            value = datetime.datetime(2021, 6, 7, 8, 9, 10, 123456)
            df = self.spark.createDataFrame(
                [(value,)], StructType([StructField("ts", TimestampNTZNanosType(9))])
            )
            # Prove toJava actually handed the UDF a datetime.datetime (the epochMicros -> datetime
            # arm), not a raw epoch-micros int: with `lambda x: x` alone a leaked int would be
            # rebuilt into a datetime by makeFromJava and the round-trip below would still pass.
            type_probe = udf(lambda x: type(x).__name__, returnType=StringType(), useArrow=False)
            self.assertEqual("datetime", df.select(type_probe("ts")).first()[0])
            # ... and the value itself round-trips at microsecond resolution.
            identity_udf = udf(lambda x: x, returnType=TimestampNTZNanosType(9), useArrow=False)
            row = df.select(identity_udf("ts").alias("out")).first()
            self.assertEqual(value, row.out)

    def test_timestamp_nanos_type_map_key_python_udf_input(self):
        # SPARK-57462: feeding a map with nanosecond keys into a Python UDF reaches the map-key
        # rejection branch in EvaluatePython.toJava (the "Python UDF input path" its own comment
        # cites). The collect-based collision test does not reach it -- collect() trips the earlier
        # Python-side guard in classic/dataframe.py first. The UDF returns a non-map type so the
        # result collect does not re-trip that Python-side guard; the failure must come from the
        # nanosecond-map-key input conversion.
        from pyspark.sql.functions import udf

        with self.sql_conf({"spark.sql.timestampNanosTypes.enabled": True}):
            df = self.spark.sql(
                "SELECT map("
                "CAST('2020-01-01 00:00:00.123456700' AS TIMESTAMP_NTZ(9)), 1, "
                "CAST('2020-01-01 00:00:00.123456800' AS TIMESTAMP_NTZ(9)), 2) AS m"
            )
            size_udf = udf(
                lambda m: 0 if m is None else len(m),
                returnType=IntegerType(),
                useArrow=False,
            )
            with self.assertRaises(Exception) as pe:
                df.select(size_udf("m").alias("n")).collect()
            # The JVM toJava map-key branch raises TIMESTAMP_NANOS_PYTHON_MAP_KEY (a
            # SparkRuntimeException); assert that condition rather than any failure.
            self.assertIn("TIMESTAMP_NANOS_PYTHON_MAP_KEY", str(pe.exception))

    def test_timestamp_nanos_type_arrow_conversion(self):
        # SPARK-57462 follow-up: the Arrow / pandas value path carries the nanosecond timestamp
        # types as an Arrow timestamp[ns], so -- unlike the microsecond-resolution
        # datetime.datetime boundary used by collect() / Python UDFs -- DataFrame.toPandas and
        # createDataFrame from a pandas DataFrame preserve full nanosecond precision (pandas
        # datetime64[ns]). The session time zone is pinned so the timezone-aware LTZ value is
        # deterministic.
        import pandas as pd

        with self.sql_conf(
            {
                "spark.sql.timestampNanosTypes.enabled": True,
                "spark.sql.session.timeZone": "UTC",
                "spark.sql.execution.arrow.pyspark.enabled": True,
            }
        ):
            # Read path: toPandas keeps the sub-microsecond digits.
            pdf = self.spark.sql(
                "SELECT CAST('2020-01-02 03:04:05.123456789' AS TIMESTAMP_NTZ(9)) AS ts"
            ).toPandas()
            self.assertEqual("datetime64[ns]", str(pdf["ts"].dtype))
            self.assertEqual(pd.Timestamp("2020-01-02 03:04:05.123456789"), pdf["ts"][0])
            # The sub-microsecond digits survive; datetime.datetime could not carry them.
            self.assertEqual(789, pdf["ts"][0].nanosecond)

            # Write path: a datetime64[ns] pandas column round-trips its nanoseconds back to Spark,
            # for both the NTZ and the timezone-aware LTZ nanosecond types.
            ns_string = "2020-01-02 03:04:05.123456789"
            in_pdf = pd.DataFrame({"ts": pd.to_datetime(pd.Series([ns_string]))})
            self.assertEqual("datetime64[ns]", str(in_pdf["ts"].dtype))
            for nanos_type in (TimestampNTZNanosType(9), TimestampLTZNanosType(9)):
                schema = StructType([StructField("ts", nanos_type)])
                df = self.spark.createDataFrame(in_pdf, schema)
                self.assertEqual(schema, df.schema)
                # The stored value keeps all nine fractional digits (checked server-side).
                self.assertEqual(
                    ns_string,
                    df.select(F.col("ts").cast("string")).first()[0],
                )
                # ... and a full pandas -> Spark -> pandas round-trip is lossless.
                self.assertEqual(pd.Timestamp(ns_string), df.toPandas()["ts"][0])

    def test_timestamp_nanos_type_arrow_conversion_non_utc(self):
        # SPARK-57462 follow-up: a naive Arrow timestamp[ns] column ingested as the timezone-aware
        # LTZ nanosecond type under a non-UTC session time zone must be localized to that zone
        # (assume_timezone), exactly like TimestampType -- otherwise it is silently read as UTC and
        # the instant is off by the session offset. This exercises the createDataFrame from a
        # pyarrow.Table path (createDataFrame from a pandas DataFrame uses a different, already
        # covered converter). NTZ is the control: it stays a naive wall clock either way.
        import pandas as pd
        import pyarrow as pa

        ns_string = "2020-06-15 12:30:00.123456789"
        with self.sql_conf(
            {
                "spark.sql.timestampNanosTypes.enabled": True,
                "spark.sql.session.timeZone": "America/New_York",
                "spark.sql.execution.arrow.pyspark.enabled": True,
            }
        ):
            table = pa.table({"ts": pa.array([pd.Timestamp(ns_string)], type=pa.timestamp("ns"))})
            for nanos_type in (TimestampNTZNanosType(9), TimestampLTZNanosType(9)):
                schema = StructType([StructField("ts", nanos_type)])
                df = self.spark.createDataFrame(table, schema)
                self.assertEqual(schema, df.schema)
                # Rendered in the session time zone the wall clock is unchanged: NTZ carries no
                # zone, and LTZ interpreted the naive input in the session zone (not UTC -- which
                # would shift it by the session offset).
                self.assertEqual(ns_string, df.select(F.col("ts").cast("string")).first()[0])
                # Nanoseconds survive the Arrow round-trip.
                self.assertEqual(789, df.toPandas()["ts"][0].nanosecond)

    def test_timestamp_nanos_type_nested_arrow_conversion(self):
        # SPARK-57462 follow-up: to_arrow_type carries the nanosecond precision tag on nested Arrow
        # fields (array element, struct field, map value), so a nested nanosecond value ingested
        # through the Arrow value path keeps its declared (non-9) precision rather than being
        # silently reconstructed at a different precision (e.g. a dropped tag on a nested
        # map<_, NTZNanos(7)> -> precision 9). Exercises createDataFrame from a pyarrow.Table -- the
        # Spark Connect createDataFrame path -- for both the NTZ and the timezone-aware LTZ
        # nanosecond types at a non-9 precision.
        import pandas as pd
        import pyarrow as pa

        ns_string = "2020-01-02 03:04:05.123456789"
        ts = pd.Timestamp(ns_string)
        with self.sql_conf(
            {
                "spark.sql.timestampNanosTypes.enabled": True,
                "spark.sql.session.timeZone": "UTC",
                "spark.sql.execution.arrow.pyspark.enabled": True,
            }
        ):
            for nanos_type in (TimestampNTZNanosType(7), TimestampLTZNanosType(8)):
                arrow_ns = pa.timestamp("ns")
                table = pa.table(
                    {
                        "arr": pa.array([[ts, ts]], type=pa.list_(arrow_ns)),
                        "st": pa.array([{"a": ts}], type=pa.struct([("a", arrow_ns)])),
                        "mp": pa.array([[("k", ts)]], type=pa.map_(pa.string(), arrow_ns)),
                    }
                )
                schema = StructType(
                    [
                        StructField("arr", ArrayType(nanos_type)),
                        StructField("st", StructType([StructField("a", nanos_type)])),
                        StructField("mp", MapType(StringType(), nanos_type)),
                    ]
                )
                df = self.spark.createDataFrame(table, schema)
                # The declared non-9 precision survives on every nested field -- the precision tag
                # is not dropped, so nothing (including the map value) is silently widened to
                # precision 9.
                self.assertEqual(schema, df.schema)
                # The value round-trips to the declared nanosecond type without corruption. The
                # first seven fractional digits are shared by precisions 7/8/9, so this holds
                # regardless of how the reader floors the sub-microsecond remainder.
                row = df.selectExpr(
                    "cast(arr[0] as string) as a0",
                    "cast(st.a as string) as sa",
                    "cast(mp['k'] as string) as mv",
                ).first()
                self.assertTrue(row.a0.startswith("2020-01-02 03:04:05.1234567"), row.a0)
                self.assertTrue(row.sa.startswith("2020-01-02 03:04:05.1234567"), row.sa)
                self.assertTrue(row.mv.startswith("2020-01-02 03:04:05.1234567"), row.mv)

    def test_timestamp_nanos_type_arrow_conversion_floors_to_precision(self):
        # Arrow timestamp[ns] carries nine fractional digits; a lower declared precision must floor
        # them, or values equal at that precision compare and group as different.
        import pandas as pd
        import pyarrow as pa

        cases = [
            (
                TimestampNTZNanosType(7),
                ["2020-01-02 03:04:05.123456789", "2020-01-02 03:04:05.123456712"],
                "2020-01-02 03:04:05.1234567",
            ),
            (
                TimestampLTZNanosType(8),
                ["2020-01-02 03:04:05.123456789", "2020-01-02 03:04:05.123456781"],
                "2020-01-02 03:04:05.12345678",
            ),
            # Pre-epoch values floor toward -inf, not toward zero.
            (
                TimestampNTZNanosType(7),
                ["1969-12-31 23:59:59.999999999", "1969-12-31 23:59:59.999999901"],
                "1969-12-31 23:59:59.9999999",
            ),
        ]
        with self.sql_conf(
            {
                "spark.sql.timestampNanosTypes.enabled": True,
                "spark.sql.session.timeZone": "UTC",
                "spark.sql.execution.arrow.pyspark.enabled": True,
            }
        ):
            for nanos_type, values, floored in cases:
                pdf = pd.DataFrame({"ts": pd.to_datetime(pd.Series(values))})
                table = pa.table({"ts": pa.array(pdf["ts"], type=pa.timestamp("ns"))})
                schema = StructType([StructField("ts", nanos_type)])
                floored_literal = f"CAST('{floored}' AS {nanos_type.simpleString()})"
                for data in (pdf, table):
                    df = self.spark.createDataFrame(data, schema)
                    self.assertEqual(1, df.distinct().count())
                    self.assertEqual(2, df.where(f"ts = {floored_literal}").count())
                    self.assertEqual([pd.Timestamp(floored)] * 2, list(df.toPandas()["ts"]))

    def test_timestamp_nanos_type_arrow_udf(self):
        # SPARK-57462 follow-up: with the eager Arrow-conversion reject removed, an Arrow-optimized
        # Python UDF (useArrow=True) can take and return the nanosecond timestamp types through the
        # Arrow value path (the reject previously blocked returning nanoseconds from an Arrow UDF).
        # A microsecond-precision value round-trips: the Arrow encoding carries nanoseconds, but the
        # datetime.datetime Python boundary is microsecond-resolution.
        from pyspark.sql.functions import udf

        with self.sql_conf({"spark.sql.timestampNanosTypes.enabled": True}):
            value = datetime.datetime(2021, 6, 7, 8, 9, 10, 123456)
            df = self.spark.createDataFrame(
                [(value,)], StructType([StructField("ts", TimestampNTZNanosType(9))])
            )
            identity_udf = udf(lambda x: x, returnType=TimestampNTZNanosType(9), useArrow=True)
            row = df.select(identity_udf("ts").alias("out")).first()
            self.assertEqual(value, row.out)

    def test_yearmonth_interval_type_constructor(self):
        self.assertEqual(YearMonthIntervalType().simpleString(), "interval year to month")
        self.assertEqual(
            YearMonthIntervalType(YearMonthIntervalType.YEAR).simpleString(), "interval year"
        )
        self.assertEqual(
            YearMonthIntervalType(
                YearMonthIntervalType.YEAR, YearMonthIntervalType.MONTH
            ).simpleString(),
            "interval year to month",
        )

        with self.assertRaises(PySparkRuntimeError) as pe:
            YearMonthIntervalType(endField=3)

        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_INTERVAL_CASTING",
            messageParameters={"start_field": "None", "end_field": "3"},
        )

        with self.assertRaises(PySparkRuntimeError) as pe:
            YearMonthIntervalType(123)

        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_INTERVAL_CASTING",
            messageParameters={"start_field": "123", "end_field": "123"},
        )

        with self.assertRaises(PySparkRuntimeError) as pe:
            YearMonthIntervalType(YearMonthIntervalType.YEAR, 321)

        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_INTERVAL_CASTING",
            messageParameters={"start_field": "0", "end_field": "321"},
        )

    def test_yearmonth_interval_type(self):
        schema1 = self.spark.sql("SELECT INTERVAL '10-8' YEAR TO MONTH AS interval").schema
        self.assertEqual(schema1.fields[0].dataType, YearMonthIntervalType(0, 1))

        schema2 = self.spark.sql("SELECT INTERVAL '10' YEAR AS interval").schema
        self.assertEqual(schema2.fields[0].dataType, YearMonthIntervalType(0, 0))

        schema3 = self.spark.sql("SELECT INTERVAL '8' MONTH AS interval").schema
        self.assertEqual(schema3.fields[0].dataType, YearMonthIntervalType(1, 1))

    def test_calendar_interval_type_constructor(self):
        self.assertEqual(CalendarIntervalType().simpleString(), "interval")

        with self.assertRaisesRegex(TypeError, "takes 1 positional argument but 2 were given"):
            CalendarIntervalType(3)

    def test_calendar_interval_type(self):
        schema1 = self.spark.sql("SELECT make_interval(100, 11, 1, 1, 12, 30, 01.001001)").schema
        self.assertEqual(schema1.fields[0].dataType, CalendarIntervalType())

    def test_calendar_interval_type_with_sf(self):
        schema1 = self.spark.range(1).select(F.make_interval(F.lit(1))).schema
        self.assertEqual(schema1.fields[0].dataType, CalendarIntervalType())

    def test_variant_type(self):
        from decimal import Decimal

        self.assertEqual(VariantType().simpleString(), "variant")

        # Holds a tuple of (key, json string value, python value)
        expected_values = [
            ("str", '"%s"' % ("0123456789" * 10), "0123456789" * 10),
            ("short_str", '"abc"', "abc"),
            ("null", "null", None),
            ("true", "true", True),
            ("false", "false", False),
            ("int1", "1", 1),
            ("-int1", "-5", -5),
            ("int2", "257", 257),
            ("-int2", "-124", -124),
            ("int4", "65793", 65793),
            ("-int4", "-69633", -69633),
            ("int8", "4295033089", 4295033089),
            ("-int8", "-4294967297", -4294967297),
            ("float4", "3.402e+38", 3.402e38),
            ("-float4", "-3.402e+38", -3.402e38),
            ("float8", "1.79769e+308", 1.79769e308),
            ("-float8", "-1.79769e+308", -1.79769e308),
            ("dec4", "123.456", Decimal("123.456")),
            ("-dec4", "-321.654", Decimal("-321.654")),
            ("dec8", "429.4967297", Decimal("429.4967297")),
            ("-dec8", "-5.678373902", Decimal("-5.678373902")),
            ("dec16", "467440737095.51617", Decimal("467440737095.51617")),
            ("-dec16", "-67.849438003827263", Decimal("-67.849438003827263")),
            ("arr", '[1.1,"2",[3],{"4":5}]', [Decimal("1.1"), "2", [3], {"4": 5}]),
            ("obj", '{"a":["123",{"b":2}],"c":3}', {"a": ["123", {"b": 2}], "c": 3}),
        ]
        json_str = "{%s}" % ",".join(['"%s": %s' % (t[0], t[1]) for t in expected_values])

        df = self.spark.createDataFrame([{"json": json_str}])
        row = df.select(
            F.parse_json(df.json).alias("v"),
            F.array([F.parse_json(F.lit('{"a": 1}'))]).alias("a"),
            F.struct([F.parse_json(F.lit('{"b": "2"}'))]).alias("s"),
            F.create_map([F.lit("k"), F.parse_json(F.lit('{"c": true}'))]).alias("m"),
        ).collect()[0]

        # These data types are not supported by parse_json yet so they are being handled
        # separately - Date, Timestamp, TimestampNTZ, Binary, Float (Single Precision)
        date_columns = self.spark.sql(
            "select cast(Date('2021-01-01')"
            + " as variant) as d0, cast(Date('1800-12-31')"
            + " as variant) as d1"
        ).collect()[0]
        float_columns = self.spark.sql(
            "select cast(Float(5.5)" + " as variant) as f0, cast(Float(-5.5) as variant) as f1"
        ).collect()[0]
        binary_columns = self.spark.sql(
            "select cast(binary(x'324FA69E')" + " as variant) as b"
        ).collect()[0]
        timetamp_ntz_columns = self.spark.sql(
            "select cast(cast('1940-01-01 12:33:01.123'"
            + " as timestamp_ntz) as variant) as tntz0, cast(cast('2522-12-31 05:57:13'"
            + " as timestamp_ntz) as variant) as tntz1, cast(cast('0001-07-15 17:43:26+08:00'"
            + " as timestamp_ntz) as variant) as tntz2"
        ).collect()[0]
        timetamp_columns = self.spark.sql(
            "select cast(cast('1940-01-01 12:35:13.123+7:30'"
            + " as timestamp) as variant) as t0, cast(cast('2522-12-31 00:00:00-5:23'"
            + " as timestamp) as variant) as t1, cast(cast('0001-12-31 01:01:01+08:00'"
            + " as timestamp) as variant) as t2"
        ).collect()[0]

        variants = [
            row["v"],
            row["a"][0],
            row["s"]["col1"],
            row["m"]["k"],
            date_columns["d0"],
            date_columns["d1"],
            float_columns["f0"],
            float_columns["f1"],
            binary_columns["b"],
            timetamp_ntz_columns["tntz0"],
            timetamp_ntz_columns["tntz1"],
            timetamp_ntz_columns["tntz2"],
            timetamp_columns["t0"],
            timetamp_columns["t1"],
            timetamp_columns["t2"],
        ]

        for v in variants:
            self.assertEqual(type(v), VariantVal)

        # check str (to_json)
        as_string = str(variants[0])
        for key, expected, _ in expected_values:
            self.assertTrue('"%s":%s' % (key, expected) in as_string)
        self.assertEqual(str(variants[1]), '{"a":1}')
        self.assertEqual(str(variants[2]), '{"b":"2"}')
        self.assertEqual(str(variants[3]), '{"c":true}')
        self.assertEqual(str(variants[4]), '"2021-01-01"')
        self.assertEqual(str(variants[5]), '"1800-12-31"')
        self.assertEqual(str(variants[6]), "5.5")
        self.assertEqual(str(variants[7]), "-5.5")
        self.assertEqual(str(variants[8]), '"Mk+mng=="')
        self.assertEqual(str(variants[9]), '"1940-01-01 12:33:01.123000"')
        self.assertEqual(str(variants[10]), '"2522-12-31 05:57:13"')
        self.assertEqual(str(variants[11]), '"0001-07-15 17:43:26"')
        self.assertEqual(str(variants[12]), '"1940-01-01 05:05:13.123000+00:00"')
        self.assertEqual(str(variants[13]), '"2522-12-31 05:23:00+00:00"')
        self.assertEqual(str(variants[14]), '"0001-12-30 17:01:01+00:00"')

        # Check to_json on timestamps with custom timezones
        self.assertEqual(
            variants[12].toJson("America/Los_Angeles"), '"1939-12-31 21:05:13.123000-08:00"'
        )

        # check toPython
        as_python = variants[0].toPython()
        for key, _, obj in expected_values:
            self.assertEqual(as_python[key], obj)
        self.assertEqual(variants[1].toPython(), {"a": 1})
        self.assertEqual(variants[2].toPython(), {"b": "2"})
        self.assertEqual(variants[3].toPython(), {"c": True})
        self.assertEqual(variants[4].toPython(), datetime.date(2021, 1, 1))
        self.assertEqual(variants[5].toPython(), datetime.date(1800, 12, 31))
        self.assertEqual(variants[6].toPython(), float(5.5))
        self.assertEqual(variants[7].toPython(), float(-5.5))
        self.assertEqual(variants[8].toPython(), bytearray(b"2O\xa6\x9e"))
        self.assertEqual(variants[9].toPython(), datetime.datetime(1940, 1, 1, 12, 33, 1, 123000))
        self.assertEqual(variants[10].toPython(), datetime.datetime(2522, 12, 31, 5, 57, 13))
        self.assertEqual(variants[11].toPython(), datetime.datetime(1, 7, 15, 17, 43, 26))
        self.assertEqual(
            variants[12].toPython(),
            datetime.datetime(
                1940,
                1,
                1,
                12,
                35,
                13,
                123000,
                tzinfo=datetime.timezone(datetime.timedelta(hours=7, minutes=30)),
            ),
        )
        self.assertEqual(
            variants[13].toPython(),
            datetime.datetime(
                2522,
                12,
                31,
                3,
                3,
                31,
                tzinfo=datetime.timezone(datetime.timedelta(hours=-2, minutes=-20, seconds=31)),
            ),
        )
        self.assertEqual(
            variants[14].toPython(),
            datetime.datetime(
                1,
                12,
                31,
                16,
                3,
                23,
                tzinfo=datetime.timezone(datetime.timedelta(hours=23, minutes=2, seconds=22)),
            ),
        )

        # check repr
        self.assertEqual(str(variants[0]), str(eval(repr(variants[0]))))

        metadata = bytes([1, 0, 0])
        self.assertEqual(str(VariantVal(bytes([32, 0, 1, 0, 0, 0]), metadata)), "1")
        self.assertEqual(str(VariantVal(bytes([32, 1, 2, 0, 0, 0]), metadata)), "0.2")
        self.assertEqual(str(VariantVal(bytes([32, 2, 3, 0, 0, 0]), metadata)), "0.03")
        self.assertEqual(str(VariantVal(bytes([32, 0, 1, 0, 0, 0]), metadata)), "1")
        self.assertEqual(str(VariantVal(bytes([32, 0, 255, 201, 154, 59]), metadata)), "999999999")
        self.assertRaises(
            PySparkValueError, lambda: str(VariantVal(bytes([32, 0, 0, 202, 154, 59]), metadata))
        )
        self.assertRaises(
            PySparkValueError, lambda: str(VariantVal(bytes([32, 10, 1, 0, 0, 0]), metadata))
        )

        # check parse_json
        for key, json_value, obj in expected_values:
            self.assertEqual(VariantVal.parseJson(json_value).toJson(), json_value)
            self.assertEqual(VariantVal.parseJson(json_value).toPython(), obj)

        # compare the parse_json in Spark vs python. `json_str` contains all of `expected_values`.
        parse_json_spark_output = variants[0]
        parse_json_python_output = VariantVal.parseJson(json_str)
        self.assertEqual(parse_json_spark_output.value, parse_json_python_output.value)
        self.assertEqual(parse_json_spark_output.metadata, parse_json_python_output.metadata)

        # Test createDataFrame
        create_df_variants = self.spark.createDataFrame(
            [
                (
                    VariantVal.parseJson("2"),
                    [VariantVal.parseJson("3")],
                    {"v": VariantVal.parseJson("4")},
                    {"v": VariantVal.parseJson("5")},
                ),
                (None, [None], {"v": None}, {"v": None}),
                (None, None, None, None),
            ],
            "v variant, a array<variant>, s struct<v variant>, m map<string, variant>",
        ).collect()
        self.assertEqual(create_df_variants[0][0].toJson(), "2")
        self.assertEqual(create_df_variants[0][1][0].toJson(), "3")
        self.assertEqual(create_df_variants[0][2][0].toJson(), "4")
        self.assertEqual(create_df_variants[0][3]["v"].toJson(), "5")
        self.assertEqual(create_df_variants[1][0], None)
        self.assertEqual(create_df_variants[1][1][0], None)
        self.assertEqual(create_df_variants[1][2][0], None)
        self.assertEqual(create_df_variants[1][3]["v"], None)
        self.assertEqual(create_df_variants[2][0], None)
        self.assertEqual(create_df_variants[2][1], None)
        self.assertEqual(create_df_variants[2][2], None)
        self.assertEqual(create_df_variants[2][3], None)

        # Rows in createDataFrame cannot be of type VariantVal
        with self.assertRaises(PySparkValueError, msg="Rows cannot be of type VariantVal"):
            self.spark.createDataFrame([VariantVal.parseJson("2")], "v variant")

    def test_variant_to_pandas(self):
        import json

        import pandas as pd

        expected_values = [
            ("str", '"%s"' % ("0123456789" * 10), "0123456789" * 10),
            ("short_str", '"abc"', "abc"),
        ]
        json_str = "{%s}" % ",".join(['"%s": %s' % (t[0], t[1]) for t in expected_values])
        df = self.spark.createDataFrame([{"json": json_str}])
        df_variant = df.select(F.parse_json(df.json).alias("v"))
        pandas = df_variant.toPandas()
        test_record = json.loads(pandas["v"].iloc[0].toJson())
        self.assertIsInstance(pandas, pd.DataFrame)
        self.assertEqual(expected_values[0][2], test_record["str"])
        self.assertEqual(expected_values[1][2], test_record["short_str"])

    _object_type = SqlObjectType(
        [
            StructField("a", IntegerType()),
            StructField("d", DateType()),
            StructField("s", StructType([StructField("x", StringType())])),
        ]
    )
    _object_value = Row(a=1, d=datetime.date(2026, 1, 2), s=Row(x="y"))

    def test_object_type_create_dataframe(self):
        obj = self._object_type
        value = self._object_value
        schema = (
            StructType()
            .add("o", obj)
            .add("arr", ArrayType(obj))
            .add("m", MapType(StringType(), obj))
            .add("n", SqlObjectType([StructField("inner", obj, False)]))
        )
        expected = [
            Row(o=value, arr=[value, None], m={"k": value}, n=Row(inner=value)),
            Row(o=None, arr=None, m=None, n=None),
        ]
        as_dict = {"a": 1, "s": {"x": "y"}, "d": datetime.date(2026, 1, 2)}
        as_tuple = (1, datetime.date(2026, 1, 2), ("y",))
        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            for data in (
                expected,
                [(as_dict, [as_dict, None], {"k": as_dict}, {"inner": as_dict}), (None,) * 4],
                [(as_tuple, [as_tuple, None], {"k": as_tuple}, (as_tuple,)), (None,) * 4],
            ):
                df = self.spark.createDataFrame(data, schema)
                self.assertEqual(df.schema, schema)
                # The schema that the JVM has.
                self.assertEqual(df.select("*").schema, schema)
                self.assertEqual(df.collect(), expected)
            self.assertEqual(self.spark.createDataFrame([], schema).schema, schema)
            self.assertEqual(self.spark.createDataFrame([], schema).collect(), [])

            # OBJECT is never inferred.
            inferred = self.spark.createDataFrame([(value,)], ["o"]).schema["o"].dataType
            self.assertIsInstance(inferred, StructType)

            df = self.spark.createDataFrame(expected, schema)
            self.assertEqual(df.select("o.a", df.o["d"]).first(), Row(1, value.d))
            self.assertEqual(df.to(schema).schema, schema)

    def test_object_type_create_dataframe_converts_attributes(self):
        ts = datetime.datetime(2026, 7, 1, 12, 30)
        obj = SqlObjectType(
            [StructField("t", TimestampType()), StructField("a", IntegerType(), False)]
        )
        schema = StructType([StructField("o", obj)])
        with (
            self.sql_conf({"spark.sql.objectType.enabled": True}),
            self._local_time_zone("America/Los_Angeles"),
        ):
            for value in (Row(t=ts, a=1), (ts, 1), {"t": ts, "a": 1}):
                with self.subTest(value=value):
                    df = self.spark.createDataFrame([(value,)], schema)
                    self.assertEqual(df.collect(), [Row(o=Row(t=ts, a=1))])
            for value in (Row(t=ts, a=None), (ts, None), {"t": ts, "a": None}):
                with self.subTest(value=value), self.assertRaises(PySparkValueError):
                    self.spark.createDataFrame([(value,)], schema).collect()

    @contextlib.contextmanager
    def _local_time_zone(self, tz):
        """Set the local time zone of the Python process."""
        previous = os.environ.get("TZ")
        os.environ["TZ"] = tz
        time.tzset()
        try:
            yield
        finally:
            if previous is None:
                del os.environ["TZ"]
            else:
                os.environ["TZ"] = previous
            time.tzset()

    def test_object_type_nanos_map_keys(self):
        # As in test_timestamp_nanos_type_map_key_collision, for a map in an OBJECT and for a map
        # with OBJECT keys.
        first, second = [
            f"CAST('2020-01-01 00:00:00.123456{nanos}' AS TIMESTAMP_NTZ(9))"
            for nanos in ("700", "800")
        ]
        confs = {
            "spark.sql.objectType.enabled": True,
            "spark.sql.timestampNanosTypes.enabled": True,
        }
        with self.sql_conf(confs):
            object_keys = f"map(object('t', {first}), 1, object('t', {second}), 2)"
            for column, key_type in (
                (f"object('m', map({first}, 1, {second}, 2))", "timestamp_ntz(9)"),
                (object_keys, "object<t:timestamp_ntz(9)>"),
            ):
                with self.subTest(key_type=key_type):
                    with self.assertRaises(PySparkTypeError) as pe:
                        self.spark.sql(f"SELECT {column} AS c").collect()
                    self.check_error(
                        exception=pe.exception,
                        errorClass="TIMESTAMP_NANOS_PYTHON_MAP_KEY",
                        messageParameters={"type": key_type},
                    )
            size = F.udf(lambda m: len(m), IntegerType(), useArrow=False)
            with self.assertRaisesRegex(Exception, "TIMESTAMP_NANOS_PYTHON_MAP_KEY"):
                self.spark.sql(f"SELECT {object_keys} AS m").select(size("m")).collect()

    def test_object_type_ddl(self):
        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            ddl = "o OBJECT<a: INT, d: DATE, s: STRUCT<x: STRING>>"
            schema = StructType([StructField("o", self._object_type)])
            self.assertEqual(DataType.fromDDL(ddl), schema)
            self.assertEqual(DataType.fromDDL(schema.simpleString()), schema)
            self.assertEqual(DataType.fromDDL(schema.toDDL()), schema)
            self.assertEqual(
                self.spark.createDataFrame([(self._object_value,)], ddl).collect(),
                [Row(o=self._object_value)],
            )
            df = self.spark.sql("SELECT object('a', 1, 'b', object('c', 'x')) AS o")
            self.assertEqual(df.first(), Row(o=Row(a=1, b=Row(c="x"))))
            self.assertEqual(
                df.schema["o"].dataType.simpleString(), "object<a:int,b:object<c:string>>"
            )
            casted = df.select(df.o.b.cast("object<c: varchar(5)>").alias("c"))
            self.assertIsInstance(casted.schema["c"].dataType, SqlObjectType)

        confs = {
            "spark.sql.objectType.enabled": True,
            "spark.sql.charVarchar.standardSemantics.enabled": True,
            "spark.sql.legacy.charVarcharAsString": False,
        }
        with self.sql_conf(confs):
            df = self.spark.createDataFrame([(("xyz",),)], "o OBJECT<c: CHAR(3)>")
            self.assertEqual(df.schema["o"].dataType.simpleString(), "object<c:char(3)>")
            self.assertEqual(df.collect(), [Row(o=Row(c="xyz"))])

    def test_object_type_errors(self):
        schema = StructType([StructField("o", self._object_type)])
        for data in ([(self._object_value,)], []):
            with (
                self.subTest(data=data),
                self.sql_conf({"spark.sql.objectType.enabled": False}),
                self.assertRaisesRegex(Exception, "FEATURE_NOT_ENABLED"),
            ):
                self.spark.createDataFrame(data, schema).collect()

        fields = [StructField("a", IntegerType()), StructField("A", IntegerType())]
        schema = StructType([StructField("o", SqlObjectType(fields))])
        with self.sql_conf(
            {"spark.sql.objectType.enabled": True, "spark.sql.caseSensitive": False}
        ):
            with self.assertRaisesRegex(Exception, "OBJECT_DUPLICATE_ATTRIBUTE"):
                self.spark.createDataFrame([((1, 2),)], schema).collect()
        with self.sql_conf({"spark.sql.objectType.enabled": True, "spark.sql.caseSensitive": True}):
            self.assertEqual(
                self.spark.createDataFrame([((1, 2),)], schema).collect(), [Row(o=Row(a=1, A=2))]
            )

    def test_object_type_udf(self):
        obj = self._object_type
        value = self._object_value
        schema = StructType([StructField("o", obj), StructField("arr", ArrayType(obj))])
        plus_one = Row(a=2, d=value.d, s=value.s)

        def add_one(o):
            assert o is None or isinstance(o, Row)
            return None if o is None else Row(a=o.a + 1, d=o.d, s=o.s)

        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            df = self.spark.createDataFrame([(value, [value, None]), (None, None)], schema)
            for use_arrow in [False] + ([True] if have_pandas and have_pyarrow else []):
                with self.subTest(use_arrow=use_arrow):
                    one = F.udf(add_one, obj, useArrow=use_arrow)
                    many = F.udf(
                        lambda arr: None if arr is None else [add_one(o) for o in arr],
                        ArrayType(obj),
                        useArrow=use_arrow,
                    )
                    result = df.select(one("o").alias("o"), many("arr").alias("arr"))
                    self.assertEqual(result.schema, schema)
                    self.assertEqual(
                        result.collect(),
                        [Row(o=plus_one, arr=[plus_one, None]), Row(o=None, arr=None)],
                    )

    def test_object_type_checks_of_function_results(self):
        # The checks do not depend on the flags of the other types that are checked there.
        other_flags = [f"spark.sql.{t}Type.enabled" for t in ("file", "vector", "uuid")]
        fields = [StructField("a", IntegerType()), StructField("A", IntegerType())]

        class Udtf:
            def eval(self):
                yield ((1, 2),)

        def row_schema(obj):
            return StructType([StructField("o", obj)])

        df = self.spark.range(1)
        functions = {
            "udf": lambda obj: df.select(F.udf(lambda _: (1, 2), obj)("id")),
            "udf array": lambda obj: df.select(F.udf(lambda _: [(1, 2)], ArrayType(obj))("id")),
            "udtf": lambda obj: F.udtf(Udtf, returnType=row_schema(obj))(),
        }
        if have_pandas and have_pyarrow:
            functions.update(
                {
                    "arrow udf": lambda obj: df.select(
                        F.udf(lambda _: (1, 2), obj, useArrow=True)("id")
                    ),
                    "mapInPandas": lambda obj: df.mapInPandas(lambda it: it, row_schema(obj)),
                    "applyInPandas": lambda obj: df.groupBy("id").applyInPandas(
                        lambda pdf: pdf, row_schema(obj)
                    ),
                }
            )

        for others in (True, False):
            conf = {flag: others for flag in other_flags}
            for enabled, dt, condition in (
                (False, SqlObjectType(fields[:1]), "FEATURE_NOT_ENABLED"),
                (True, SqlObjectType(fields), "OBJECT_DUPLICATE_ATTRIBUTE"),
            ):
                conf["spark.sql.objectType.enabled"] = enabled
                conf["spark.sql.caseSensitive"] = False
                with self.sql_conf(conf):
                    for name, function in functions.items():
                        with (
                            self.subTest(others=others, condition=condition, name=name),
                            self.assertRaisesRegex(Exception, condition),
                        ):
                            function(dt).collect()

    @unittest.skipIf(
        not have_pandas or not have_pyarrow, "Pandas and PyArrow are required to run the test"
    )
    def test_object_type_map_and_grouped_functions(self):
        import pyarrow as pa

        obj = SqlObjectType([StructField("a", IntegerType()), StructField("b", StringType())])
        schema = StructType(
            [
                StructField("k", IntegerType()),
                StructField("o", obj),
                StructField("arr", ArrayType(obj)),
            ]
        )
        rows = [Row(k=1, o=Row(a=1, b="x"), arr=[Row(a=2, b="y")]), Row(k=2, o=None, arr=None)]

        def without_marker(t):
            # The type of a string depends on `useLargeVarTypes`.
            string = t.schema.field("o").type.field("b").type
            struct = pa.struct([("a", pa.int32()), ("b", string)])
            target = pa.schema([("k", pa.int32()), ("o", struct), ("arr", pa.list_(struct))])
            columns = [pa.array(t.column(f.name).to_pylist(), f.type) for f in target]
            return type(t).from_arrays(columns, schema=target)

        def same(value):
            return value

        def map_without_marker(batches):
            for batch in batches:
                yield without_marker(batch)

        for large in (False, True):
            confs = {
                "spark.sql.objectType.enabled": True,
                "spark.sql.execution.arrow.useLargeVarTypes": large,
            }
            with self.sql_conf(confs):
                df = self.spark.createDataFrame(rows, schema)
                grouped = df.groupBy("k")
                for name, result in {
                    "mapInPandas": df.mapInPandas(same, schema),
                    "mapInArrow": df.mapInArrow(same, schema),
                    "mapInArrow without the marker": df.mapInArrow(map_without_marker, schema),
                    "applyInPandas": grouped.applyInPandas(same, schema),
                    "applyInArrow": grouped.applyInArrow(same, schema),
                    "applyInArrow without the marker": grouped.applyInArrow(without_marker, schema),
                    "cogroup": grouped.cogroup(grouped).applyInArrow(lambda a, _: a, schema),
                }.items():
                    with self.subTest(name=name, large=large):
                        self.assertEqual(result.schema, schema)
                        self.assertEqual(sorted(result.collect(), key=lambda r: r.k), rows)

    def test_object_type_in_udt(self):
        value = self._object_value
        schema = StructType([StructField("u", _ObjectStorage())])
        data = [Row(u=_ObjectWrapper(value.a)), Row(u=None)]
        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            df = self.spark.createDataFrame(data, schema)
            self.assertEqual(df.schema, schema)
            self.assertEqual(df.collect(), data)
            self.assertEqual(df.select(F.udf(lambda u: u and u.a, "int")("u")).first()[0], value.a)
        with (
            self.sql_conf({"spark.sql.objectType.enabled": False}),
            self.assertRaisesRegex(Exception, "FEATURE_NOT_ENABLED"),
        ):
            self.spark.createDataFrame(data, schema).collect()

    @unittest.skipIf(
        not have_pandas or not have_pyarrow, "Pandas and PyArrow are required to run the test"
    )
    def test_object_type_pandas_and_arrow(self):
        import pandas as pd

        obj = SqlObjectType([StructField("a", IntegerType()), StructField("b", StringType())])
        schema = StructType(
            [
                StructField("o", obj),
                StructField("arr", ArrayType(obj)),
                StructField("m", MapType(StringType(), obj)),
            ]
        )
        rows = [
            Row(o=Row(a=1, b="x"), arr=[Row(a=2, b="y"), None], m={"k": Row(a=3, b="z")}),
            Row(o=None, arr=None, m=None),
        ]
        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            df = self.spark.createDataFrame(rows, schema)

            table = df.toArrow()
            self.assertEqual(self.spark.createDataFrame(table).schema, schema)
            self.assertEqual(self.spark.createDataFrame(table).collect(), rows)
            self.assertEqual(self.spark.createDataFrame(table, schema).collect(), rows)
            self.assertEqual(self.spark.createDataFrame(table, schema.names).schema, schema)

            nested = StructType(
                [
                    StructField("s", StructType([StructField("o", obj)])),
                    StructField("oo", SqlObjectType([StructField("o", obj)])),
                    StructField("mk", MapType(obj, IntegerType())),
                ]
            )
            value = Row(a=1, b="x")
            nested_rows = [Row(s=Row(o=value), oo=Row(o=value), mk={value: 1})]
            table = self.spark.createDataFrame(nested_rows, nested).toArrow()
            for df_schema in (None, nested.names):
                from_table = self.spark.createDataFrame(table, df_schema)
                self.assertEqual(from_table.schema, nested)
                self.assertEqual(from_table.collect(), nested_rows)

            for arrow_enabled in (True, False):
                with (
                    self.subTest(arrow_enabled=arrow_enabled),
                    self.sql_conf(
                        {
                            "spark.sql.execution.arrow.pyspark.enabled": arrow_enabled,
                            "spark.sql.execution.arrow.pyspark.fallback.enabled": False,
                            "spark.sql.execution.pandas.structHandlingMode": "row",
                        }
                    ),
                ):
                    # The same values as for a STRUCT. The conversion of an array of structs with
                    # a NULL fails for both.
                    without_null = "filter(arr, x -> x IS NOT NULL)"
                    objects = df.selectExpr("o", "m", f"{without_null} AS arr").toPandas()
                    structs = df.selectExpr(
                        "CAST(o AS STRUCT<a: INT, b: STRING>)",
                        "CAST(m AS MAP<STRING, STRUCT<a: INT, b: STRING>>)",
                        f"CAST({without_null} AS ARRAY<STRUCT<a: INT, b: STRING>>) AS arr",
                    ).toPandas()
                    self.assertEqual(objects["o"][0], rows[0].o)
                    self.assertEqual(repr(objects.to_dict()), repr(structs.to_dict()))
                    pdf = pd.DataFrame({"o": [{"a": 1, "b": "x"}, None]})
                    from_pandas = self.spark.createDataFrame(pdf, StructType([schema["o"]]))
                    self.assertEqual(from_pandas.schema["o"].dataType, obj)
                    self.assertEqual(from_pandas.collect(), [Row(o=rows[0].o), Row(o=None)])

                    # The time zone of the session is not the local one of the Python process.
                    pdf = pd.DataFrame({"c": [{"t": datetime.datetime(2026, 7, 1, 12, 30)}]})
                    fields = [StructField("t", TimestampType())]
                    with (
                        self.sql_conf({"spark.sql.session.timeZone": "Asia/Tokyo"}),
                        self._local_time_zone("America/Los_Angeles"),
                    ):
                        values = [
                            self.spark.createDataFrame(pdf, StructType([StructField("c", dt)]))
                            .selectExpr("CAST(c.t AS STRING)")
                            .first()[0]
                            for dt in (SqlObjectType(fields), StructType(fields))
                        ]
                    self.assertEqual(values, ["2026-07-01 12:30:00"] * 2)

            # The value of an OBJECT is a pandas.DataFrame, as for a STRUCT.
            @F.pandas_udf(obj)
            def pandas_add(o: pd.DataFrame) -> pd.DataFrame:
                return o.assign(a=o["a"] + 1)

            result = df.where("o IS NOT NULL").select(pandas_add("o").alias("o"))
            self.assertEqual(result.schema["o"].dataType, obj)
            self.assertEqual(result.collect(), [Row(o=Row(a=2, b="x"))])

            identity = F.arrow_udf(lambda o: o, obj)
            result = df.select(identity("o").alias("o"))
            self.assertEqual(result.schema["o"].dataType, obj)
            self.assertEqual(result.collect(), [Row(o=rows[0].o), Row(o=None)])

            def identity_iter(it):
                yield from it

            for name in ("mapInPandas", "mapInArrow"):
                with self.subTest(name=name):
                    mapped = getattr(df.select("o"), name)(
                        identity_iter, "o object<a:int,b:string>"
                    )
                    self.assertEqual(mapped.schema["o"].dataType, obj)
                    self.assertEqual(mapped.collect(), [Row(o=rows[0].o), Row(o=None)])
            # A declared STRUCT accepts the OBJECT that the function passes on.
            mapped = df.select("o").mapInArrow(identity_iter, "o struct<a:int,b:string>")
            self.assertEqual(mapped.collect(), [Row(o=rows[0].o), Row(o=None)])

            for name in ("applyInPandas", "applyInArrow"):
                with self.subTest(name=name):
                    grouped = df.where("o IS NOT NULL").select("o").groupBy("o.b")
                    applied = getattr(grouped, name)(lambda t: t, StructType([schema["o"]]))
                    self.assertEqual(applied.schema["o"].dataType, obj)
                    self.assertEqual(applied.collect(), [Row(o=rows[0].o)])

    @unittest.skipIf(
        not have_pandas or not have_pyarrow, "Pandas and PyArrow are required to run the test"
    )
    def test_object_type_pandas_udf(self):
        import pandas as pd

        obj = SqlObjectType([StructField("a", IntegerType()), StructField("b", StringType())])
        schema = StructType([StructField("o", obj), StructField("arr", ArrayType(obj))])
        rows = [
            Row(o=Row(a=1, b="x"), arr=[Row(a=2, b="y"), Row(a=3, b="z")]),
            Row(o=Row(a=4, b="w"), arr=[]),
        ]

        def add_one(pdf: pd.DataFrame) -> pd.DataFrame:
            return pdf.assign(a=pdf["a"] + 1)

        def add_one_iter(it: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
            for pdf in it:
                yield add_one(pdf)

        def series(pdf: pd.DataFrame) -> pd.Series:
            return pdf["a"]

        def series_iter(it: Iterator[pd.DataFrame]) -> Iterator[pd.Series]:
            for pdf in it:
                yield pdf["a"]

        def scalar(pdf: pd.DataFrame) -> pd.Series:
            return 1

        confs = {
            "spark.sql.objectType.enabled": True,
            "spark.sql.execution.pythonUDF.inHigherOrderFunction.enabled": True,
        }
        with self.sql_conf(confs):
            df = self.spark.createDataFrame(rows, schema)
            for func in (add_one, add_one_iter):
                with self.subTest(func=func.__name__):
                    udf = F.pandas_udf(func, obj)
                    result = df.select(udf("o").alias("o"), F.transform("arr", udf).alias("arr"))
                    self.assertEqual(result.schema["o"].dataType, obj)
                    self.assertEqual(result.schema["arr"].dataType.elementType, obj)
                    self.assertEqual(
                        result.collect(),
                        [
                            Row(o=Row(a=2, b="x"), arr=[Row(a=3, b="y"), Row(a=4, b="z")]),
                            Row(o=Row(a=5, b="w"), arr=[]),
                        ],
                    )
            # The result has to be a DataFrame, as for a STRUCT.
            for func in (series, series_iter, scalar):
                udf = F.pandas_udf(func, obj)
                for column in (udf("o"), F.transform("arr", udf)):
                    with (
                        self.subTest(func=func.__name__, column=str(column)),
                        self.assertRaisesRegex(
                            Exception,
                            "StructType or SqlObjectType" if func is series else "pandas.DataFrame",
                        ),
                    ):
                        df.select(column).collect()

            for use_arrow in (False, True):
                with self.subTest(use_arrow=use_arrow):
                    udf = F.udf(lambda o: {"a": o.a + 1, "b": o.b}, obj, useArrow=use_arrow)
                    self.assertEqual(
                        df.select(F.transform("arr", udf).alias("arr")).first(),
                        Row(arr=[Row(a=3, b="y"), Row(a=4, b="z")]),
                    )

            def first(pdf: pd.DataFrame) -> dict:
                return {"a": 1, "b": "x"}

            with self.assertRaises(PySparkNotImplementedError):
                F.pandas_udf(first, obj, F.PandasUDFType.GROUPED_AGG)

            # The columns have the same pandas types as for a STRUCT.
            @F.pandas_udf(StringType())
            def dtypes(pdf: pd.DataFrame) -> pd.Series:
                return pd.Series([str(pdf.dtypes.to_dict())] * len(pdf))

            numbers = [StructField("a", IntegerType()), StructField("d", DoubleType())]
            with self.sql_conf(
                {"spark.sql.execution.pythonUDF.pandas.preferIntExtensionDtype": False}
            ):
                results = [
                    self.spark.createDataFrame(
                        [((1, 1.5),), ((None, 2.5),)], StructType([StructField("c", dt)])
                    )
                    .coalesce(1)
                    .select(dtypes("c"))
                    .collect()
                    for dt in (SqlObjectType(numbers), StructType(numbers))
                ]
            self.assertEqual(results[0], results[1])
            self.assertIn("'a': dtype('float64')", results[0][0][0])

    def test_object_type_udtf(self):
        obj = self._object_type
        value = self._object_value

        class Repeat:
            def eval(self, o: Row):
                yield (o,)
                yield (o,)

        returnType = StructType([StructField("r", obj)])
        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            df = self.spark.createDataFrame([(value,)], StructType([StructField("o", obj)]))
            for use_arrow in [False] + ([True] if have_pandas and have_pyarrow else []):
                with self.subTest(use_arrow=use_arrow):
                    func = F.udtf(Repeat, returnType=returnType, useArrow=use_arrow)
                    result = df.lateralJoin(func(F.col("o").outer())).select("r")
                    self.assertEqual(result.schema["r"].dataType, obj)
                    self.assertEqual(result.collect(), [Row(r=value)] * 2)

        class NullAttribute:
            def eval(self):
                yield ((None,),)

        # The nested NOT NULL is checked, as for a STRUCT.
        for dt in (SqlObjectType, StructType):
            returnType = StructType(
                [StructField("r", dt([StructField("a", IntegerType(), False)]))]
            )
            with (
                self.subTest(dt=dt.__name__),
                self.sql_conf({"spark.sql.objectType.enabled": True}),
                self.assertRaisesRegex(Exception, "UDTF_EXEC_ERROR|UDTF_INVALID_OUTPUT_ROW"),
            ):
                F.udtf(NullAttribute, returnType=returnType, useArrow=False)().collect()

    def test_object_type_observed_metrics(self):
        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            observation = Observation("object")
            self.spark.range(3).observe(
                observation,
                F.expr("object('n', count(*), 'o', object('m', max(id)))").alias("o"),
                F.expr("array(object('n', count(*)))").alias("arr"),
            ).collect()
            self.assertEqual(observation.get, {"o": Row(n=3, o=Row(m=2)), "arr": [Row(n=3)]})

    def test_geospatial_encoding(self):
        df = self.spark.createDataFrame(
            [
                (
                    bytes.fromhex("0101000000000000000000F03F0000000000000040"),
                    4326,
                )
            ],
            ["wkb", "srid"],
        )
        row = df.select(
            F.st_geomfromwkb(df.wkb).alias("geom"),
            F.st_geogfromwkb(df.wkb).alias("geog"),
        ).collect()[0]

        self.assertEqual(type(row["geom"]), Geometry)
        self.assertEqual(type(row["geog"]), Geography)
        self.assertEqual(
            row["geom"].getBytes(), bytes.fromhex("0101000000000000000000F03F0000000000000040")
        )
        self.assertEqual(row["geom"].getSrid(), 0)
        self.assertEqual(
            row["geog"].getBytes(), bytes.fromhex("0101000000000000000000F03F0000000000000040")
        )
        self.assertEqual(row["geog"].getSrid(), 4326)

    def test_geospatial_create_dataframe_rdd(self):
        schema = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("geom", GeometryType(0), True),
                StructField("geom4326", GeometryType(4326), True),
                StructField("geog", GeographyType(4326), True),
            ]
        )
        geospatial_data = [
            (
                1,
                Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 0),
                Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 4326),
                Geography.fromWKB(
                    bytes.fromhex("010100000000000000000031400000000000001c40"), 4326
                ),
            ),
            (
                2,
                Geometry.fromWKB(bytes.fromhex("010100000000000000000014400000000000001440"), 0),
                Geometry.fromWKB(bytes.fromhex("010100000000000000000014400000000000001440"), 4326),
                Geography.fromWKB(
                    bytes.fromhex("010100000000000000000014400000000000001440"), 4326
                ),
            ),
        ]
        rdd_data = self.sc.parallelize(geospatial_data)
        df = self.spark.createDataFrame(rdd_data, schema)
        rows = df.select(
            F.st_asbinary(df.geom).alias("geom_wkb"),
            F.st_srid(df.geom).alias("geom_srid"),
            F.st_asbinary(df.geom4326).alias("geom4326_wkb"),
            F.st_srid(df.geom4326).alias("geom4326_srid"),
            F.st_asbinary(df.geog).alias("geog_wkb"),
            F.st_srid(df.geog).alias("geog_srid"),
        ).collect()

        point0_wkb = bytes.fromhex("010100000000000000000031400000000000001c40")
        point1_wkb = bytes.fromhex("010100000000000000000014400000000000001440")
        self.assertEqual(rows[0]["geom_wkb"], point0_wkb)
        self.assertEqual(rows[0]["geom4326_wkb"], point0_wkb)
        self.assertEqual(rows[0]["geog_wkb"], point0_wkb)
        self.assertEqual(rows[1]["geom_wkb"], point1_wkb)
        self.assertEqual(rows[1]["geom4326_wkb"], point1_wkb)
        self.assertEqual(rows[1]["geog_wkb"], point1_wkb)
        self.assertEqual(rows[0]["geom_srid"], 0)
        self.assertEqual(rows[0]["geom4326_srid"], 4326)
        self.assertEqual(rows[0]["geog_srid"], 4326)
        self.assertEqual(rows[1]["geom_srid"], 0)
        self.assertEqual(rows[1]["geom4326_srid"], 4326)
        self.assertEqual(rows[1]["geog_srid"], 4326)
        schema_df = self.spark.createDataFrame(rdd_data).select(
            F.col("_1").alias("id"),
            F.col("_2").alias("geom"),
            F.col("_3").alias("geom4326"),
            F.col("_4").alias("geog"),
        )
        self.assertEqual(df.collect(), schema_df.collect())

    def test_geospatial_create_dataframe(self):
        # Positive Test: Creating DataFrame from a list of tuples with explicit schema
        geospatial_data = [
            (
                1,
                Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 0),
                Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 4326),
                Geography.fromWKB(
                    bytes.fromhex("010100000000000000000031400000000000001c40"), 4326
                ),
            ),
            (
                2,
                Geometry.fromWKB(bytes.fromhex("010100000000000000000014400000000000001440"), 0),
                Geometry.fromWKB(bytes.fromhex("010100000000000000000014400000000000001440"), 4326),
                Geography.fromWKB(
                    bytes.fromhex("010100000000000000000014400000000000001440"), 4326
                ),
            ),
        ]
        named_geospatial_data = [
            {
                "id": 1,
                "geom": Geometry.fromWKB(
                    bytes.fromhex("010100000000000000000031400000000000001c40"), 0
                ),
                "geom4326": Geometry.fromWKB(
                    bytes.fromhex("010100000000000000000031400000000000001c40"), 4326
                ),
                "geog": Geography.fromWKB(
                    bytes.fromhex("010100000000000000000031400000000000001c40"), 4326
                ),
            },
            {
                "id": 2,
                "geom": Geometry.fromWKB(
                    bytes.fromhex("010100000000000000000014400000000000001440"), 0
                ),
                "geom4326": Geometry.fromWKB(
                    bytes.fromhex("010100000000000000000014400000000000001440"), 4326
                ),
                "geog": Geography.fromWKB(
                    bytes.fromhex("010100000000000000000014400000000000001440"), 4326
                ),
            },
        ]
        GeospatialRow = Row("id", "geom", "geom4326", "geog")
        spark_row_data = [
            GeospatialRow(
                1,
                Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 0),
                Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 4326),
                Geography.fromWKB(
                    bytes.fromhex("010100000000000000000031400000000000001c40"), 4326
                ),
            ),
            GeospatialRow(
                2,
                Geometry.fromWKB(bytes.fromhex("010100000000000000000014400000000000001440"), 0),
                Geometry.fromWKB(bytes.fromhex("010100000000000000000014400000000000001440"), 4326),
                Geography.fromWKB(
                    bytes.fromhex("010100000000000000000014400000000000001440"), 4326
                ),
            ),
        ]
        schema = StructType(
            [
                StructField("id", IntegerType(), True),
                StructField("geom", GeometryType(0), True),
                StructField("geom4326", GeometryType(4326), True),
                StructField("geog", GeographyType(4326), True),
            ]
        )
        # Negative Test: Schema mismatch
        mismatched_schema = StructType(
            [
                StructField("id", IntegerType(), True),  # Should be GeometryType
                StructField("geom", GeometryType(4326), True),  # Should be GeometryType
                StructField("geom4326", GeometryType(4326), True),  # Should be GeometryType
                StructField("geog", GeographyType(4326), True),  # Should be GeographyType
            ]
        )

        # Explicitly validate single test case
        # rest will be compared with this one.
        df = self.spark.createDataFrame(geospatial_data, schema)
        rows = df.select(
            F.st_asbinary(df.geom).alias("geom_wkb"),
            F.st_srid(df.geom).alias("geom_srid"),
            F.st_asbinary(df.geom4326).alias("geom4326_wkb"),
            F.st_srid(df.geom4326).alias("geom4326_srid"),
            F.st_asbinary(df.geog).alias("geog_wkb"),
            F.st_srid(df.geog).alias("geog_srid"),
        ).collect()

        point0_wkb = bytes.fromhex("010100000000000000000031400000000000001c40")
        point1_wkb = bytes.fromhex("010100000000000000000014400000000000001440")
        self.assertEqual(rows[0]["geom_wkb"], point0_wkb)
        self.assertEqual(rows[0]["geom4326_wkb"], point0_wkb)
        self.assertEqual(rows[0]["geog_wkb"], point0_wkb)
        self.assertEqual(rows[1]["geom_wkb"], point1_wkb)
        self.assertEqual(rows[1]["geom4326_wkb"], point1_wkb)
        self.assertEqual(rows[1]["geog_wkb"], point1_wkb)
        self.assertEqual(rows[0]["geom_srid"], 0)
        self.assertEqual(rows[0]["geom4326_srid"], 4326)
        self.assertEqual(rows[0]["geog_srid"], 4326)
        self.assertEqual(rows[1]["geom_srid"], 0)
        self.assertEqual(rows[1]["geom4326_srid"], 4326)
        self.assertEqual(rows[1]["geog_srid"], 4326)

        # Just the data set without parameters.
        self.assertEqual(
            self.spark.createDataFrame(named_geospatial_data)
            .select("id", "geom", "geom4326", "geog")
            .collect(),
            df.collect(),
        )
        self.assertEqual(self.spark.createDataFrame(geospatial_data).collect(), df.collect())
        self.assertEqual(self.spark.createDataFrame(spark_row_data).collect(), df.collect())

        # Define DataFrame creation methods
        datasets = [named_geospatial_data, geospatial_data, spark_row_data]
        schemas = [
            schema,
            "id INT, geom GEOMETRY(0), geom4326 GEOMETRY(4326), geog GEOGRAPHY(4326)",
            ["id", "geom", "geom4326", "geog"],
        ]

        for dataset_to_check, schema_to_check in zip(datasets, schemas):
            df_to_check = self.spark.createDataFrame(dataset_to_check, schema_to_check).select(
                "id", "geom", "geom4326", "geog"
            )
            self.assertEqual(df_to_check.collect(), df.collect(), "DataFrame creation with schema")

        # Negative Test: Schema mismatch
        for dataset_to_check in datasets:
            with self.assertRaises(SparkRuntimeException) as pe:
                self.spark.createDataFrame(dataset_to_check, mismatched_schema).collect()

            self.check_error(
                exception=pe.exception,
                errorClass="GEO_ENCODER_SRID_MISMATCH_ERROR",
                messageParameters={"type": "GEOMETRY", "typeSrid": "4326", "valueSrid": "0"},
            )

    def test_geospatial_schema_inferrence(self):
        # Mixed data with different SRIDs
        wkb = bytes.fromhex("010100000000000000000031400000000000001c40")
        geometry_dataset = [
            (Geometry.fromWKB(wkb, 0), Geometry.fromWKB(wkb, 4326), Geometry.fromWKB(wkb, 4326)),
            (Geometry.fromWKB(wkb, 0), Geometry.fromWKB(wkb, 4326), Geometry.fromWKB(wkb, 0)),
            (Geometry.fromWKB(wkb, 0), Geometry.fromWKB(wkb, 4326), Geometry.fromWKB(wkb, 4326)),
            (Geometry.fromWKB(wkb, 0), Geometry.fromWKB(wkb, 4326), Geometry.fromWKB(wkb, 0)),
        ]
        # Create DataFrame with mixed data types
        df = self.spark.createDataFrame(geometry_dataset, ["geom0", "geom4326", "geom_any"])
        expected_schema = StructType(
            [
                StructField("geom0", GeometryType(0), True),
                StructField("geom4326", GeometryType(4326), True),
                StructField("geom_any", GeometryType("ANY"), True),
            ]
        )
        self.assertEqual(df.schema, expected_schema)

        rows = df.select(
            F.st_asbinary("geom0").alias("geom0_wkb"),
            F.st_srid("geom0").alias("geom0_srid"),
            F.st_asbinary("geom4326").alias("geom4326_wkb"),
            F.st_srid("geom4326").alias("geom4326_srid"),
            F.st_asbinary("geom_any").alias("geom_any_wkb"),
            F.st_srid("geom_any").alias("geom_any_srid"),
        ).collect()

        point_wkb = bytes.fromhex("010100000000000000000031400000000000001c40")
        self.assertEqual(rows[0]["geom0_wkb"], point_wkb)
        self.assertEqual(rows[1]["geom0_wkb"], point_wkb)
        self.assertEqual(rows[0]["geom4326_wkb"], point_wkb)
        self.assertEqual(rows[1]["geom4326_wkb"], point_wkb)
        self.assertEqual(rows[0]["geom_any_wkb"], point_wkb)
        self.assertEqual(rows[1]["geom_any_wkb"], point_wkb)
        self.assertEqual(rows[0]["geom0_srid"], 0)
        self.assertEqual(rows[1]["geom0_srid"], 0)
        self.assertEqual(rows[0]["geom4326_srid"], 4326)
        self.assertEqual(rows[1]["geom4326_srid"], 4326)
        self.assertEqual(rows[0]["geom_any_srid"], 4326)
        self.assertEqual(rows[1]["geom_any_srid"], 0)

    def test_geospatial_mixed_check_srid_validity(self):
        geometry_mixed_invalid_data = [
            (1, Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 0)),
            (2, Geometry.fromWKB(bytes.fromhex("010100000000000000000031400000000000001c40"), 1)),
        ]

        with self.assertRaises(IllegalArgumentException) as pe:
            self.spark.createDataFrame(geometry_mixed_invalid_data).collect()
        self.check_error(
            exception=pe.exception,
            errorClass="ST_INVALID_SRID_VALUE",
            messageParameters={"srid": "1"},
        )

        with self.assertRaises(IllegalArgumentException) as pe:
            self.spark.createDataFrame(
                geometry_mixed_invalid_data, "id INT, geom GEOMETRY(ANY)"
            ).collect()
        self.check_error(
            exception=pe.exception,
            errorClass="ST_INVALID_SRID_VALUE",
            messageParameters={"srid": "1"},
        )

    def test_geospatial_result_encoding(self):
        point_wkb = "010100000000000000000031400000000000001c40"
        point_bytes = bytes.fromhex(point_wkb)
        df = self.spark.sql(f"""
            SELECT ST_GeomFromWKB(X'{point_wkb}') AS geom,
            ST_GeogFromWKB(X'{point_wkb}') AS geog""")
        GeospatialRow = Row("geom", "geog")
        self.assertEqual(
            df.collect(),
            [
                GeospatialRow(
                    Geometry.fromWKB(point_bytes, 0),
                    Geography.fromWKB(point_bytes, 4326),
                )
            ],
        )

    def test_to_ddl(self):
        schema = StructType().add("a", NullType()).add("b", BooleanType()).add("c", BinaryType())
        self.assertEqual(schema.toDDL(), "a VOID,b BOOLEAN,c BINARY")

        schema = StructType().add("a", IntegerType()).add("b", StringType())
        self.assertEqual(schema.toDDL(), "a INT,b STRING")

        schema = StructType().add("a", FloatType()).add("b", LongType(), False)
        self.assertEqual(schema.toDDL(), "a FLOAT,b BIGINT NOT NULL")

        schema = StructType().add("a", ArrayType(DoubleType()), False).add("b", DateType())
        self.assertEqual(schema.toDDL(), "a ARRAY<DOUBLE> NOT NULL,b DATE")

        schema = (
            StructType().add("a", TimestampType()).add("b", TimestampNTZType()).add("c", TimeType())
        )
        self.assertEqual(schema.toDDL(), "a TIMESTAMP,b TIMESTAMP_NTZ,c TIME(6)")

    def test_from_ddl(self):
        self.assertEqual(DataType.fromDDL("long"), LongType())
        self.assertEqual(
            DataType.fromDDL("a: int, b: string"),
            StructType([StructField("a", IntegerType()), StructField("b", StringType())]),
        )
        self.assertEqual(
            DataType.fromDDL("a int, b string"),
            StructType([StructField("a", IntegerType()), StructField("b", StringType())]),
        )
        self.assertEqual(
            DataType.fromDDL("a int, v variant"),
            StructType([StructField("a", IntegerType()), StructField("v", VariantType())]),
        )
        self.assertEqual(
            DataType.fromDDL("a time(6)"),
            StructType([StructField("a", TimeType(6))]),
        )

    def test_file_type_from_ddl(self):
        self.assertEqual(DataType.fromDDL("file"), FileType())
        self.assertEqual(DataType.fromDDL("file external"), FileType.external())
        self.assertEqual(
            DataType.fromDDL(
                "a file external, b file, c array<file external>, d map<string, file external>, "
                "e struct<x: file external>"
            ),
            StructType(
                [
                    StructField("a", FileType.external()),
                    StructField("b", FileType()),
                    StructField("c", ArrayType(FileType.external())),
                    StructField("d", MapType(StringType(), FileType.external())),
                    StructField("e", StructType([StructField("x", FileType.external())])),
                ]
            ),
        )

    # Ensures that changing the implementation of `DataType.fromDDL` in PR #47253 does not change
    # `fromDDL`'s behavior.
    def test_spark48834_from_ddl_matches_udf_schema_string(self):
        from pyspark.sql.functions import udf

        def schema_from_udf(ddl):
            schema = (
                self.spark.active().range(0).select(udf(lambda x: x, returnType=ddl)("id")).schema
            )
            assert len(schema) == 1
            return schema[0].dataType

        tests = [
            ("a:int, b:string", True),
            (
                "a struct<>, b map<int, binary>, "
                + "c array<array<map<struct<a: int, b: int>, binary>>>",
                True,
            ),
            ("struct<>", True),
            ("struct<a: string, b: array<long>>", True),
            ("", True),
            ("a: int, b: variant", True),
            ("<a: int, b: variant>", False),
            ("randomstring", False),
            ("struct", False),
        ]
        for test, is_valid_input in tests:
            if is_valid_input:
                self.assertEqual(DataType.fromDDL(test), schema_from_udf(test))
            else:
                with self.assertRaises(ParseException) as from_ddl_pe:
                    DataType.fromDDL(test)
                with self.assertRaises(ParseException) as udf_pe:
                    schema_from_udf(test)
                self.assertEqual(
                    from_ddl_pe.exception.getCondition(), udf_pe.exception.getCondition()
                )

    def test_collated_string(self):
        dfs = [
            self.spark.sql("SELECT 'abc' collate UTF8_LCASE"),
            self.spark.createDataFrame(
                [], StructType([StructField("id", StringType("UTF8_LCASE"))])
            ),
        ]
        for df in dfs:
            # performs both datatype -> proto & proto -> datatype conversions
            self.assertEqual(
                df.to(StructType([StructField("new", StringType("UTF8_LCASE"))]))
                .schema[0]
                .dataType,
                StringType("UTF8_LCASE"),
            )

    def test_infer_nested_array_element_type_with_struct(self):
        # SPARK-48248: Nested array to respect legacy conf of inferArrayTypeFromFirstElement
        with self.sql_conf(
            {"spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": True}
        ):
            self.assertEqual(
                ArrayType(ArrayType(LongType())),
                self.spark.createDataFrame([[[[1, 1.0]]]]).schema.fields[0].dataType,
            )

    def test_ym_interval_in_collect(self):
        with self.assertRaises(PySparkNotImplementedError):
            self.spark.sql("SELECT INTERVAL '10-8' YEAR TO MONTH AS interval").first()

        with self.temp_env({"PYSPARK_YM_INTERVAL_LEGACY": "1"}):
            self.assertEqual(
                self.spark.sql("SELECT INTERVAL '10-8' YEAR TO MONTH AS interval").first(),
                Row(interval=128),
            )

    def test_cal_interval_in_collect(self):
        with self.assertRaises(PySparkNotImplementedError):
            self.spark.sql("SELECT make_interval(100, 11, 1, 1, 12, 30, 01.001001)").first()[0]


class DataTypeTests(unittest.TestCase, PySparkErrorTestUtils):
    def test_uuid_type(self):
        from pyspark.sql.types import _parse_datatype_json_string

        dt = UuidType()
        self.assertEqual(dt.simpleString(), "uuid")
        self.assertEqual(dt.json(), '"uuid"')
        self.assertEqual(_parse_datatype_json_string(dt.json()), dt)
        self.assertIsNone(dt.toInternal(None))
        self.assertIsNone(dt.fromInternal(None))
        for value in (
            uuid.UUID(int=0),
            uuid.UUID("00112233-4455-6677-8899-aabbccddeeff"),
            uuid.UUID(int=(1 << 128) - 1),
        ):
            self.assertEqual(dt.toInternal(value), value.bytes)
            self.assertEqual(dt.fromInternal(value.bytes), value)
            self.assertEqual(dt.fromInternal(bytearray(value.bytes)), value)
            _make_type_verifier(dt)(value)
        for invalid in (str(uuid.UUID(int=0)), bytes(16), 0):
            with self.assertRaises(PySparkTypeError) as err:
                _make_type_verifier(dt)(invalid)
            self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")
        for length in (0, 15, 17):
            with self.assertRaises(ValueError):
                dt.fromInternal(bytes(length))

    def test_from_json_does_not_mutate_collation_metadata(self):
        import copy

        for data_type in [
            StringType("UTF8_LCASE"),
            ArrayType(StringType("UNICODE_CI")),
            MapType(StringType("UTF8_LCASE"), StringType("UNICODE_CI")),
            StructType([StructField("nested", StringType("UTF8_LCASE"))]),
        ]:
            with self.subTest(data_type=data_type):
                schema = StructType([StructField("s", data_type, metadata={"comment": "keep"})])
                payload = schema.jsonValue()
                original = copy.deepcopy(payload)
                self.assertEqual(StructType.fromJson(payload), schema)
                self.assertEqual(payload, original)
                self.assertEqual(StructType.fromJson(payload), schema)
                self.assertEqual(payload, original)

    # regression test for SPARK-6055
    def test_data_type_eq(self):
        lt = LongType()
        lt2 = pickle.loads(pickle.dumps(LongType()))
        self.assertEqual(lt, lt2)

    # regression test for SPARK-7978
    def test_decimal_type(self):
        t1 = DecimalType()
        t2 = DecimalType(10, 2)
        self.assertTrue(t2 is not t1)
        self.assertNotEqual(t1, t2)
        t3 = DecimalType(8)
        self.assertNotEqual(t2, t3)

    def test_char_type(self):
        v1 = CharType(10)
        v2 = CharType(20)
        self.assertTrue(v2 is not v1)
        self.assertNotEqual(v1, v2)
        v3 = CharType(10)
        self.assertEqual(v1, v3)
        self.assertFalse(v1 is v3)

    def test_varchar_type(self):
        v1 = VarcharType(10)
        v2 = VarcharType(20)
        self.assertTrue(v2 is not v1)
        self.assertNotEqual(v1, v2)
        v3 = VarcharType(10)
        self.assertEqual(v1, v3)
        self.assertFalse(v1 is v3)

    def test_file_type(self):
        external, unknown = FileType.external(), FileType()
        self.assertEqual(FileTypeMode.UNKNOWN, unknown.mode)
        self.assertEqual(FileTypeMode.EXTERNAL, external.mode)
        self.assertEqual(external, FileType(FileTypeMode.EXTERNAL))
        # The mode is part of the type identity.
        self.assertNotEqual(external, unknown)
        self.assertNotEqual(hash(external), hash(unknown))

        self.assertEqual("file external", external.simpleString())
        self.assertEqual("file", unknown.simpleString())
        self.assertEqual("file", FileType.typeName())
        self.assertEqual("FileType(FileTypeMode.EXTERNAL)", repr(external))
        self.assertEqual("FileType()", repr(unknown))
        self.assertEqual("file external", DataType._get_jvm_type_name(external))
        self.assertEqual('"file external"', external.json())
        self.assertEqual('"file unknown"', unknown.json())

        with self.assertRaises(PySparkTypeError) as pe:
            FileType("external")  # type: ignore[arg-type]
        self.check_error(
            exception=pe.exception,
            errorClass="NOT_EXPECTED_TYPE",
            messageParameters={
                "arg_name": "mode",
                "expected_type": "FileTypeMode",
                "arg_type": "str",
            },
        )

    def test_file_type_json(self):
        from pyspark.sql.types import _parse_datatype_json_string, _parse_datatype_json_value

        # Outside a struct field, the JSON carries the mode, and a plain "file" is unknown.
        for json_value, expected in [
            ("file external", FileType.external()),
            ("file unknown", FileType()),
            ("file", FileType()),
        ]:
            with self.subTest(json_value=json_value):
                self.assertEqual(expected, _parse_datatype_json_value(json_value))
        for dt in [FileType(), FileType.external(), ArrayType(FileType.external())]:
            with self.subTest(dt=dt):
                self.assertEqual(dt, _parse_datatype_json_string(dt.json()))
        for json_value in ["file other", "file external unknown", "files"]:
            with self.subTest(json_value=json_value):
                with self.assertRaises(PySparkValueError) as pe:
                    _parse_datatype_json_value(json_value)
                self.check_error(
                    exception=pe.exception,
                    errorClass="CANNOT_PARSE_DATATYPE",
                    messageParameters={"msg": json_value},
                )
        # Outside a struct field, a plain "file" in an array or a map is unknown too.
        self.assertEqual(
            ArrayType(FileType()),
            _parse_datatype_json_value(
                {"type": "array", "elementType": "file", "containsNull": True}
            ),
        )
        self.assertEqual(
            MapType(StringType(), FileType()),
            _parse_datatype_json_value(
                {
                    "type": "map",
                    "keyType": "string",
                    "valueType": "file",
                    "valueContainsNull": True,
                }
            ),
        )

        # In a struct field, and in an array or map of one, an external file is the plain "file"
        # and a plain "file" is read as external. An unknown file keeps its mode.
        schema = StructType(
            [
                StructField("a", FileType.external()),
                StructField("b", FileType()),
                StructField("c", ArrayType(FileType.external())),
                StructField("d", MapType(StringType(), FileType.external())),
                StructField("e", StructType([StructField("x", FileType.external())])),
                StructField("k", MapType(FileType.external(), IntegerType())),
            ]
        )
        fields = schema.jsonValue()["fields"]
        self.assertEqual("file", fields[0]["type"])
        self.assertEqual("file unknown", fields[1]["type"])
        self.assertEqual("file", fields[2]["type"]["elementType"])
        self.assertEqual("file", fields[3]["type"]["valueType"])
        self.assertEqual("file", fields[4]["type"]["fields"][0]["type"])
        self.assertEqual("file", fields[5]["type"]["keyType"])
        self.assertEqual(schema, _parse_datatype_json_string(schema.json()))
        self.assertEqual(
            StructField("f", FileType.external()),
            StructField.fromJson({"name": "f", "type": "file"}),
        )
        self.assertEqual(
            StructField("f", ArrayType(FileType.external())),
            StructField.fromJson(
                {
                    "name": "f",
                    "type": {"type": "array", "elementType": "file", "containsNull": True},
                }
            ),
        )

    def test_file_type_json_with_collations(self):
        from pyspark.sql.types import _parse_datatype_json_string

        # A field that has both a collated string and an external file in a map.
        field = StructField("m", MapType(StringType("UNICODE"), FileType.external()))
        json_value = field.jsonValue()
        self.assertEqual("string", json_value["type"]["keyType"])
        self.assertEqual("file", json_value["type"]["valueType"])
        self.assertEqual({"m.key": "icu.UNICODE"}, json_value["metadata"]["__COLLATIONS"])
        schema = StructType([field])
        self.assertEqual(schema, _parse_datatype_json_string(schema.json()))

    def test_vector_data_type(self):
        vector = VectorDataType(FloatType(), 768)
        self.assertEqual(vector.elementType, FloatType())
        self.assertEqual(vector.dimension, 768)
        self.assertEqual(VectorDataType.typeName(), "vector")
        self.assertEqual(vector.typeName(), "vector(768,float)")
        self.assertEqual(vector.simpleString(), "vector(768,float)")
        self.assertEqual(repr(vector), "VectorDataType(FloatType(), 768)")
        self.assertEqual(vector, VectorDataType(elementType=FloatType(), dimension=768))
        self.assertNotEqual(vector, VectorDataType(FloatType(), 1536))
        self.assertNotEqual(vector, VectorDataType(DoubleType(), 768))
        self.assertNotIsInstance(vector, ArrayType)
        self.assertNotEqual(vector, ArrayType(FloatType(), containsNull=False))

    def test_vector_data_type_invalid_arguments(self):
        for element in [None, "float", FloatType, IntegerType(), ArrayType(FloatType())]:
            with self.subTest(element=element):
                with self.assertRaises(PySparkTypeError) as pe:
                    VectorDataType(element, 3)
                self.check_error(
                    pe.exception,
                    "NOT_EXPECTED_TYPE",
                    {
                        "arg_name": "elementType",
                        "expected_type": "FloatType or DoubleType",
                        "arg_type": type(element).__name__,
                    },
                )
        for dimension in [None, True, False, "3", 3.0, 2.5]:
            with self.subTest(dimension=dimension):
                with self.assertRaises(PySparkTypeError) as pe:
                    VectorDataType(FloatType(), dimension)
                self.check_error(
                    pe.exception,
                    "NOT_EXPECTED_TYPE",
                    {
                        "arg_name": "dimension",
                        "expected_type": "int",
                        "arg_type": type(dimension).__name__,
                    },
                )
        for dimension in [-1, 0, 16385, 2**31]:
            with self.subTest(dimension=dimension):
                with self.assertRaises(PySparkValueError) as pe:
                    VectorDataType(DoubleType(), dimension)
                self.check_error(
                    pe.exception,
                    "VALUE_NOT_BETWEEN",
                    {"arg_name": "dimension", "min": "1", "max": "16384"},
                )

    def test_vector_data_type_json(self):
        from pyspark.sql.types import _parse_datatype_json_string

        for element, dimension in [(FloatType(), 1), (DoubleType(), 16384)]:
            vector = VectorDataType(element, dimension)
            expected = {"type": "vector", "elementType": element.typeName(), "dimension": dimension}
            self.assertEqual(json.loads(vector.json()), expected)
            self.assertEqual(_parse_datatype_json_string(json.dumps(expected)), vector)

        vector = VectorDataType(DoubleType(), 3)
        schema = StructType(
            [
                StructField("embedding", VectorDataType(FloatType(), 768), False, {"id": 1}),
                StructField("history", MapType(StringType(), ArrayType(vector, False), False)),
                StructField("weights", ArrayType(DoubleType(), False)),
            ]
        )
        self.assertEqual(StructType.fromJson(schema.jsonValue()), schema)
        self.assertIn("element: vector(3,double) (containsNull = false)", schema.treeString())
        self.assertEqual(
            schema.toNullable()["history"].dataType, MapType(StringType(), ArrayType(vector))
        )

    def test_vector_data_type_invalid_json(self):
        from pyspark.sql.types import _parse_datatype_json_string

        valid = {"type": "vector", "elementType": "float", "dimension": 3}
        for invalid in [
            "vector",
            "vector(3,float)",
            {"type": "vector", "elementType": "float"},
            {"type": "vector", "dimension": 3},
            dict(valid, containsNull=False),
            dict(valid, elementType=None),
            dict(valid, elementType=valid),
            dict(valid, dimension=0),
            dict(valid, dimension=16385),
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(PySparkValueError):
                _parse_datatype_json_string(json.dumps(invalid))
        for invalid in [
            dict(valid, elementType="integer"),
            dict(valid, dimension=True),
            dict(valid, dimension=3.0),
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(PySparkTypeError):
                _parse_datatype_json_string(json.dumps(invalid))

    def test_vector_data_type_unsupported_values(self):
        from decimal import Decimal

        vector = VectorDataType(FloatType(), 2)
        schema = StructType().add("history", ArrayType(vector))
        verify = _make_type_verifier(schema)
        verify(([None],))
        self.assertEqual(schema.toInternal(([None],)), ([None],))
        self.assertEqual(schema.fromInternal(([None],)), Row(history=[None]))
        for convert in [verify, schema.toInternal, schema.fromInternal]:
            with self.subTest(convert=convert):
                with self.assertRaises(PySparkNotImplementedError) as pe:
                    convert(([[1.0, 2.0]],))
                self.check_error(
                    pe.exception,
                    "NOT_IMPLEMENTED",
                    {"feature": "Conversion of non-null VECTOR values"},
                )
        with self.assertRaises(PySparkNotImplementedError):
            _make_type_verifier(vector)(Decimal("NaN"))
        with self.assertRaises(PySparkValueError) as pe:
            _make_type_verifier(vector, nullable=False)(None)
        self.check_error(pe.exception, "FIELD_NOT_NULLABLE", {})

    def test_timestamp_nanos_type_precision(self):
        for cls in [TimestampNTZNanosType, TimestampLTZNanosType]:
            with self.subTest(cls=cls.__name__):
                # The default precision is the maximum, 9 (nanoseconds).
                self.assertEqual(9, cls().precision)
                for p in [7, 8, 9]:
                    self.assertEqual(p, cls(p).precision)
                # Precision 6 and below is the standard microsecond type's territory, and 10 is
                # past nanoseconds; both are rejected the same way the JVM side rejects them.
                for p in [-1, 0, 5, 6, 10]:
                    with self.assertRaises(PySparkValueError) as pe:
                        cls(p)
                    self.check_error(
                        exception=pe.exception,
                        errorClass="INVALID_TIMESTAMP_PRECISION",
                        messageParameters={
                            "precision": str(p),
                            "type": cls._sqlTypeName.upper(),
                        },
                    )
                # Non-integer precision must be rejected rather than silently accepted by the
                # range check (7.5 and NaN are both between the bounds under `<` / `>`).
                for p in [7.5, float("nan"), "8"]:
                    with self.assertRaises(PySparkValueError) as pe:
                        cls(p)
                    self.check_error(
                        exception=pe.exception,
                        errorClass="INVALID_TIMESTAMP_PRECISION",
                        messageParameters={
                            "precision": repr(p),
                            "type": cls._sqlTypeName.upper(),
                        },
                    )

    def test_timestamp_nanos_type_string_representations(self):
        # simpleString / jsonValue must match the JVM `typeName` so a schema round-trips.
        self.assertEqual("timestamp_ntz(9)", TimestampNTZNanosType(9).simpleString())
        self.assertEqual("timestamp_ntz(7)", TimestampNTZNanosType(7).jsonValue())
        self.assertEqual('"timestamp_ntz(8)"', TimestampNTZNanosType(8).json())
        self.assertEqual("timestamp_ltz(9)", TimestampLTZNanosType(9).simpleString())
        self.assertEqual("timestamp_ltz(7)", TimestampLTZNanosType(7).jsonValue())
        self.assertEqual('"timestamp_ltz(8)"', TimestampLTZNanosType(8).json())
        self.assertEqual("TimestampNTZNanosType(9)", repr(TimestampNTZNanosType(9)))
        self.assertEqual("TimestampLTZNanosType(7)", repr(TimestampLTZNanosType(7)))
        # typeName() carries the precision (matching the JVM), rather than the "timestampntznanos"
        # the DataType.typeName classmethod would derive from the class name.
        self.assertEqual("timestamp_ntz(9)", TimestampNTZNanosType(9).typeName())
        self.assertEqual("timestamp_ltz(7)", TimestampLTZNanosType(7).typeName())
        # printSchema() / treeString() must render the precision rather than the name derived
        # from the class, so these have to count as parameterized types in _get_jvm_type_name.
        self.assertEqual("timestamp_ntz(9)", DataType._get_jvm_type_name(TimestampNTZNanosType(9)))
        self.assertEqual("timestamp_ltz(7)", DataType._get_jvm_type_name(TimestampLTZNanosType(7)))
        self.assertIn(
            "|-- ts: timestamp_ntz(8) (nullable = true)",
            StructType([StructField("ts", TimestampNTZNanosType(8))]).treeString(),
        )

    def test_object_type(self):
        from pyspark.sql.types import _parse_datatype_json_string

        fields = [
            StructField("a", IntegerType(), False, {"comment": "c"}),
            StructField("b", ArrayType(StringType())),
        ]
        obj = SqlObjectType(fields)
        struct = StructType(fields)
        self.assertEqual(obj.typeName(), "object")
        self.assertEqual(obj.simpleString(), "object<a:int,b:array<string>>")
        self.assertEqual(eval(repr(obj)).fieldNames(), ["a", "b"])
        self.assertEqual(obj.json(), struct.json().replace('"type":"struct"', '"type":"object"'))
        self.assertEqual(
            (list(obj), len(obj), obj["b"], obj[0], obj.names),
            (fields, 2, fields[1], fields[0], ["a", "b"]),
        )
        self.assertEqual(obj[1:], SqlObjectType(fields[1:]))
        self.assertIn("|    |-- a: integer", StructType([StructField("o", obj)]).treeString())
        for dt in (
            obj,
            SqlObjectType(),
            SqlObjectType([StructField("o", obj)]),
            ArrayType(obj),
            MapType(StringType(), obj),
            StructType([StructField("o", obj)]),
            SqlObjectType(
                [
                    StructField("s", StringType("UNICODE_CI")),
                    StructField("v", ArrayType(VarcharType(3, "UTF8_LCASE"))),
                ]
            ),
        ):
            with self.subTest(dt=dt):
                self.assertEqual(_parse_datatype_json_string(dt.json()), dt)
                self.assertEqual(pickle.loads(pickle.dumps(dt)), dt)

        # OBJECT and STRUCT are different types, and so are other names and another order.
        self.assertEqual(obj, SqlObjectType(list(fields)))
        self.assertEqual(hash(obj), hash(SqlObjectType(list(fields))))
        self.assertNotEqual(obj, struct)
        self.assertNotEqual(struct, obj)
        self.assertNotEqual(obj, SqlObjectType(fields[::-1]))
        self.assertTrue(all(f.nullable for f in obj._as_nullable()))
        self.assertFalse(obj["a"].nullable)

        # Changing the list afterwards does not change the type.
        fields.append(fields[0])
        self.assertEqual(len(obj), 2)

        with self.assertRaises(PySparkValueError) as pe:
            SqlObjectType(fields)
        self.check_error(
            exception=pe.exception,
            errorClass="OBJECT_DUPLICATE_ATTRIBUTE",
            messageParameters={
                "attributeName": "a",
                "objectType": "object<a:int,b:array<string>,a:int>",
            },
        )
        with self.assertRaises(PySparkValueError) as pe:
            SqlObjectType([StructField("a", IntegerType()), StructField("", IntegerType())])
        self.check_error(
            exception=pe.exception,
            errorClass="OBJECT_EMPTY_ATTRIBUTE_NAME",
            messageParameters={"attributePosition": "2", "objectType": "object<a:int,:int>"},
        )

    def test_timestamp_nanos_type_equality(self):
        self.assertEqual(TimestampNTZNanosType(9), TimestampNTZNanosType(9))
        self.assertEqual(TimestampNTZNanosType(), TimestampNTZNanosType(9))
        self.assertNotEqual(TimestampNTZNanosType(9), TimestampNTZNanosType(7))
        # NTZ and LTZ are distinct types at the same precision, and neither equals the microsecond
        # type whose name they parameterize.
        self.assertNotEqual(TimestampNTZNanosType(9), TimestampLTZNanosType(9))
        self.assertNotEqual(TimestampNTZNanosType(9), TimestampNTZType())
        self.assertNotEqual(TimestampLTZNanosType(9), TimestampType())
        # Distinct types must not collide as dict keys / in sets.
        self.assertEqual(
            3,
            len(
                {
                    TimestampNTZNanosType(9),
                    TimestampNTZNanosType(7),
                    TimestampLTZNanosType(9),
                    TimestampNTZNanosType(9),
                }
            ),
        )
        for t in [TimestampNTZNanosType(8), TimestampLTZNanosType(8)]:
            self.assertEqual(t, pickle.loads(pickle.dumps(t)))

    def test_timestamp_nanos_type_from_json(self):
        from pyspark.sql.types import _parse_datatype_json_value

        # Mirrors DataType.parseDataType in sql/api: 7-9 are the nanosecond types, 6 is the
        # standard microsecond type, everything else is rejected.
        for name, expected in [
            ("timestamp_ntz(7)", TimestampNTZNanosType(7)),
            ("timestamp_ntz(8)", TimestampNTZNanosType(8)),
            ("timestamp_ntz(9)", TimestampNTZNanosType(9)),
            ("timestamp_ltz(7)", TimestampLTZNanosType(7)),
            ("timestamp_ltz( 9 )", TimestampLTZNanosType(9)),
            ("timestamp_ntz(6)", TimestampNTZType()),
            ("timestamp_ltz(6)", TimestampType()),
            ("timestamp_ntz", TimestampNTZType()),
        ]:
            with self.subTest(name=name):
                self.assertEqual(expected, _parse_datatype_json_value(name))

        for name, sql_type in [
            ("timestamp_ntz(5)", "TIMESTAMP_NTZ"),
            ("timestamp_ntz(10)", "TIMESTAMP_NTZ"),
            ("timestamp_ltz(0)", "TIMESTAMP_LTZ"),
        ]:
            with self.subTest(name=name):
                with self.assertRaises(PySparkValueError) as pe:
                    _parse_datatype_json_value(name)
                self.check_error(
                    exception=pe.exception,
                    errorClass="INVALID_TIMESTAMP_PRECISION",
                    messageParameters={
                        "precision": name[name.index("(") + 1 : -1],
                        "type": sql_type,
                    },
                )

        # The type-name regexes are fully anchored (fullmatch), matching the JVM extractor, so
        # trailing junk is not silently accepted as a valid nanosecond type.
        for name in ["timestamp_ntz(9)garbage", "timestamp_ltz(9) ", "xtimestamp_ntz(9)"]:
            with self.subTest(name=name):
                with self.assertRaises(PySparkValueError):
                    _parse_datatype_json_value(name)

    def test_timestamp_nanos_type_nested_json_round_trip(self):
        from pyspark.sql.types import _parse_datatype_json_string

        schema = StructType(
            [
                StructField("ntz", TimestampNTZNanosType(9)),
                StructField("ltz", TimestampLTZNanosType(7), False),
                StructField("arr", ArrayType(TimestampNTZNanosType(8))),
                StructField("map", MapType(TimestampLTZNanosType(9), TimestampNTZNanosType(7))),
                StructField("nested", StructType([StructField("a", TimestampLTZNanosType(8))])),
            ]
        )
        self.assertEqual(schema, _parse_datatype_json_string(schema.json()))
        self.assertEqual(
            "struct<ntz:timestamp_ntz(9),ltz:timestamp_ltz(7),arr:array<timestamp_ntz(8)>,"
            "map:map<timestamp_ltz(9),timestamp_ntz(7)>,nested:struct<a:timestamp_ltz(8)>>",
            schema.simpleString(),
        )

    def test_timestamp_nanos_type_internal_conversion(self):
        # The external Python value is datetime.datetime, so the internal representation is epoch
        # microseconds -- identical to the microsecond types, whose conversion these mirror.
        naive = datetime.datetime(2020, 1, 2, 3, 4, 5, 123456)
        ntz = TimestampNTZNanosType(9)
        self.assertEqual(TimestampNTZType().toInternal(naive), ntz.toInternal(naive))
        self.assertEqual(naive, ntz.fromInternal(ntz.toInternal(naive)))

        aware = datetime.datetime(2020, 1, 2, 3, 4, 5, 123456, tzinfo=datetime.timezone.utc)
        ltz = TimestampLTZNanosType(7)
        self.assertEqual(TimestampType().toInternal(aware), ltz.toInternal(aware))

        for t in [ntz, ltz]:
            self.assertTrue(t.needConversion())
            self.assertIsNone(t.toInternal(None))
            self.assertIsNone(t.fromInternal(None))

    # regression test for SPARK-10392
    def test_datetype_equal_zero(self):
        dt = DateType()
        self.assertEqual(dt.fromInternal(0), datetime.date(1970, 1, 1))

    # regression test for SPARK-17035
    def test_timestamp_microsecond(self):
        tst = TimestampType()
        self.assertEqual(tst.toInternal(datetime.datetime.max) % 1000000, 999999)

    def test_bare_timestamp_ltz_json_value(self):
        # SPARK-57462: bare "timestamp_ltz" is the LTZ spelling of the default TimestampType,
        # matching the JVM parser; the JSON reader must accept it, like bare "timestamp_ntz".
        from pyspark.sql.types import _parse_datatype_json_string

        self.assertEqual(TimestampType(), _parse_datatype_json_string('"timestamp_ltz"'))
        self.assertEqual(TimestampNTZType(), _parse_datatype_json_string('"timestamp_ntz"'))

    # regression test for SPARK-23299
    def test_row_without_column_name(self):
        row = Row("Alice", 11)
        self.assertEqual(repr(row), "<Row('Alice', 11)>")

        # test __repr__ with unicode values
        self.assertEqual(repr(Row("数", "量")), "<Row('数', '量')>")

    # SPARK-44643: test __repr__ with empty Row
    def test_row_repr_with_empty_row(self):
        self.assertEqual(repr(Row(a=Row())), "Row(a=<Row()>)")
        self.assertEqual(repr(Row(Row())), "<Row(<Row()>)>")

        EmptyRow = Row()
        self.assertEqual(repr(Row(a=EmptyRow())), "Row(a=Row())")
        self.assertEqual(repr(Row(EmptyRow())), "<Row(Row())>")

    def test_empty_row(self):
        row = Row()
        self.assertEqual(len(row), 0)

    def test_struct_field_type_name(self):
        struct_field = StructField("a", IntegerType())
        self.assertRaises(TypeError, struct_field.typeName)

    def test_invalid_create_row(self):
        row_class = Row("c1", "c2")
        self.assertRaises(ValueError, lambda: row_class(1, 2, 3))

    def test_row_with_duplicated_fields(self):
        for fields, values, expected in [
            (["a", "a"], [1, 1], "Row(a=1, a=1)"),
            (["a", "a", "a", "b", "b"], [1, 2, 3, 4, 5], "Row(a=1, a=2, a=3, b=4, b=5)"),
            (["a", "a"], [1, _create_row(["a", "a"], [2, 3])], "Row(a=1, a=Row(a=2, a=3))"),
            (["a", "a"], [1, _create_row(["b", "b"], [2, 2])], "Row(a=1, a=Row(b=2, b=2))"),
        ]:
            row = _create_row(fields, values)
            self.assertEqual(str(row), expected)

        r = _create_row(["a", "a", "a"], [1, 2, 3])
        self.assertEqual(r.a, 1)
        self.assertEqual(r["a"], 1)
        self.assertEqual(r[0], 1)
        self.assertEqual(r[1], 2)
        self.assertEqual(r[2], 3)
        self.assertEqual(list(r), [1, 2, 3])
        self.assertEqual([v for v in r], [1, 2, 3])

    def test_variant_uuid(self):
        metadata = bytes([1, 0, 0])
        values = [uuid.UUID(int=0), uuid.UUID(int=2**128 - 1), uuid.UUID(bytes=bytes(range(16)))]
        for value in values:
            raw = bytes([20 << 2]) + value.bytes
            variant = VariantVal(raw, metadata)
            self.assertEqual(variant.toPython(), value)
            self.assertEqual(variant.toJson(), f'"{value}"')
            with self.assertRaises(PySparkValueError) as error:
                VariantVal(raw[:-1], metadata).toPython()
            self.assertEqual(error.exception.getCondition(), "MALFORMED_VARIANT")

    def test_variant_builder_size_limit(self):
        from pyspark.sql.variant_utils import VariantBuilder

        for json_str in ['"%s"' % ("a" * 100), '{"%s": 1}' % ("k" * 100)]:
            with self.assertRaises(PySparkValueError) as pe:
                VariantBuilder(size_limit=64).build(json_str)

            self.check_error(
                exception=pe.exception,
                errorClass="VARIANT_SIZE_LIMIT",
                messageParameters={"sizeLimit": "64"},
            )

    def test_infer_type_list_respects_prefer_timestamp_ntz(self):
        # SPARK-62845: the flags of _infer_type must reach the elements of a list.
        naive = datetime.datetime(2020, 11, 1, 1, 30)

        self.assertEqual(_infer_type(naive, prefer_timestamp_ntz=True), TimestampNTZType())
        self.assertEqual(_infer_type(naive), TimestampType())

        for nested, expected in [
            ([naive], ArrayType(TimestampNTZType())),
            ([[naive]], ArrayType(ArrayType(TimestampNTZType()))),
            ([{"a": naive}], ArrayType(MapType(StringType(), TimestampNTZType()))),
        ]:
            with self.subTest(nested=nested):
                self.assertEqual(_infer_type(nested, prefer_timestamp_ntz=True), expected)

        # The flag is also honored when the element type is inferred from the first element.
        self.assertEqual(
            _infer_type(
                [naive],
                infer_array_from_first_element=True,
                prefer_timestamp_ntz=True,
            ),
            ArrayType(TimestampNTZType()),
        )

        # Without the flag, the elements keep the default TimestampType.
        self.assertEqual(_infer_type([naive]), ArrayType(TimestampType()))

    def test_infer_type_list_respects_infer_map_from_first_pair(self):
        # SPARK-62845: infer_map_from_first_pair must reach the dicts inside a list, and
        # prefer_timestamp_ntz must not be taken for it.
        mixed = {"a": 1, "b": "x"}

        # All pairs are merged by default, so the long and the string become a string.
        self.assertEqual(_infer_type(mixed), MapType(StringType(), StringType()))
        self.assertEqual(_infer_type([mixed]), ArrayType(MapType(StringType(), StringType())))
        self.assertEqual(
            _infer_type([mixed], prefer_timestamp_ntz=True),
            ArrayType(MapType(StringType(), StringType())),
        )

        # The legacy behavior only looks at the first pair.
        self.assertEqual(
            _infer_type(mixed, infer_map_from_first_pair=True), MapType(StringType(), LongType())
        )
        for nested, expected in [
            ([mixed], ArrayType(MapType(StringType(), LongType()))),
            ([[mixed]], ArrayType(ArrayType(MapType(StringType(), LongType())))),
        ]:
            with self.subTest(nested=nested):
                self.assertEqual(_infer_type(nested, infer_map_from_first_pair=True), expected)
                self.assertEqual(
                    _infer_type(
                        nested,
                        infer_map_from_first_pair=True,
                        infer_array_from_first_element=True,
                    ),
                    expected,
                )

    def test_infer_type_nested_row_respects_infer_map_from_first_pair(self):
        # SPARK-62845: a Row nested in another value is inferred by _infer_schema, which must
        # receive infer_map_from_first_pair as well.
        mixed = {"a": 1, "b": "x"}
        first_pair = MapType(StringType(), LongType())
        all_pairs = MapType(StringType(), StringType())

        # A top-level Row gets all the flags from the caller, so it is the reference.
        self.assertEqual(
            _infer_schema(Row(m=mixed), infer_map_from_first_pair=True),
            StructType([StructField("m", first_pair)]),
        )
        self.assertEqual(
            _infer_schema(Row(m=mixed)),
            StructType([StructField("m", all_pairs)]),
        )

        for nested, expected in [
            (Row(m=mixed), StructType([StructField("m", first_pair)])),
            ([Row(m=mixed)], ArrayType(StructType([StructField("m", first_pair)]))),
            (
                {"k": Row(m=mixed)},
                MapType(StringType(), StructType([StructField("m", first_pair)])),
            ),
        ]:
            with self.subTest(nested=nested):
                self.assertEqual(_infer_type(nested, infer_map_from_first_pair=True), expected)

        # Without the flag, all the pairs are merged.
        self.assertEqual(
            _infer_type([Row(m=mixed)]),
            ArrayType(StructType([StructField("m", all_pairs)])),
        )
        self.assertEqual(
            _infer_schema(Row(n=Row(m=mixed)), infer_map_from_first_pair=True),
            StructType([StructField("n", StructType([StructField("m", first_pair)]))]),
        )

    def test_infer_type_nested_row_respects_the_other_flags(self):
        # SPARK-62845: the other flags must reach a Row nested in another value as well.
        naive = datetime.datetime(2020, 11, 1, 1, 30)

        self.assertEqual(
            _infer_type([Row(t=naive)], prefer_timestamp_ntz=True),
            ArrayType(StructType([StructField("t", TimestampNTZType())])),
        )
        self.assertEqual(
            _infer_type([Row(t=naive)]),
            ArrayType(StructType([StructField("t", TimestampType())])),
        )

        # Only the first element is used with the legacy array behavior.
        self.assertEqual(
            _infer_type([Row(a=[1, "x"])], infer_array_from_first_element=True),
            ArrayType(StructType([StructField("a", ArrayType(LongType()))])),
        )
        self.assertEqual(
            _infer_type([Row(a=[1, "x"])]),
            ArrayType(StructType([StructField("a", ArrayType(StringType()))])),
        )

        # A dict in a nested Row is a struct only with infer_dict_as_struct.
        self.assertEqual(
            _infer_type([Row(d={"x": 1})], infer_dict_as_struct=True),
            ArrayType(StructType([StructField("d", StructType([StructField("x", LongType())]))])),
        )
        self.assertEqual(
            _infer_type([Row(d={"x": 1})]),
            ArrayType(StructType([StructField("d", MapType(StringType(), LongType()))])),
        )


class DataTypeVerificationTests(unittest.TestCase, PySparkErrorTestUtils):
    def test_verify_type_exception_msg(self):
        with self.assertRaises(PySparkValueError) as pe:
            _make_type_verifier(StringType(), nullable=False, name="test_name")(None)

        self.check_error(
            exception=pe.exception,
            errorClass="FIELD_NOT_NULLABLE_WITH_NAME",
            messageParameters={
                "field_name": "test_name",
            },
        )

        schema = StructType([StructField("a", StructType([StructField("b", IntegerType())]))])
        with self.assertRaises(PySparkTypeError) as pe:
            _make_type_verifier(schema)([["data"]])

        self.check_error(
            exception=pe.exception,
            errorClass="FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME",
            messageParameters={
                "data_type": "IntegerType()",
                "field_name": "field b in field a",
                "obj": "'data'",
                "obj_type": "<class 'str'>",
            },
        )

    def test_verify_type_ok_nullable(self):
        obj = None
        types = [IntegerType(), FloatType(), StringType(), StructType([])]
        for data_type in types:
            try:
                _make_type_verifier(data_type, nullable=True)(obj)
            except Exception:
                self.fail("verify_type(%s, %s, nullable=True)" % (obj, data_type))

    def test_verify_type_not_nullable(self):
        import array
        import datetime
        import decimal

        schema = StructType(
            [
                StructField("s", StringType(), nullable=False),
                StructField("i", IntegerType(), nullable=True),
            ]
        )

        class MyObj:
            def __init__(self, **kwargs):
                for k, v in kwargs.items():
                    setattr(self, k, v)

        # obj, data_type
        success_spec = [
            # String
            ("", StringType()),
            (1, StringType()),
            (1.0, StringType()),
            ([], StringType()),
            ({}, StringType()),
            ("", StringType("UTF8_LCASE")),
            # Char
            ("", CharType(10)),
            (1, CharType(10)),
            (1.0, CharType(10)),
            ([], CharType(10)),
            ({}, CharType(10)),
            # Varchar
            ("", VarcharType(10)),
            (1, VarcharType(10)),
            (1.0, VarcharType(10)),
            ([], VarcharType(10)),
            ({}, VarcharType(10)),
            # UDT
            (ExamplePoint(1.0, 2.0), ExamplePointUDT()),
            # Boolean
            (True, BooleanType()),
            # Byte
            (-(2**7), ByteType()),
            (2**7 - 1, ByteType()),
            # Short
            (-(2**15), ShortType()),
            (2**15 - 1, ShortType()),
            # Integer
            (-(2**31), IntegerType()),
            (2**31 - 1, IntegerType()),
            # Long
            (-(2**63), LongType()),
            (2**63 - 1, LongType()),
            # Float & Double
            (1.0, FloatType()),
            (1.0, DoubleType()),
            # Decimal
            (decimal.Decimal("1.0"), DecimalType()),
            # Binary
            (bytearray([1, 2]), BinaryType()),
            # Date/Time/Timestamp
            (datetime.date(2000, 1, 2), DateType()),
            (datetime.time(1, 0, 0), TimeType()),
            (datetime.datetime(2000, 1, 2, 3, 4), DateType()),
            (datetime.datetime(2000, 1, 2, 3, 4), TimestampType()),
            (datetime.datetime(2000, 1, 2, 3, 4), TimestampNTZNanosType(9)),
            (datetime.datetime(2000, 1, 2, 3, 4), TimestampLTZNanosType(7)),
            # Array
            ([], ArrayType(IntegerType())),
            (["1", None], ArrayType(StringType(), containsNull=True)),
            ([1, 2], ArrayType(IntegerType())),
            ((1, 2), ArrayType(IntegerType())),
            (array.array("h", [1, 2]), ArrayType(IntegerType())),
            # Map
            ({}, MapType(StringType(), IntegerType())),
            ({"a": 1}, MapType(StringType(), IntegerType())),
            ({"a": None}, MapType(StringType(), IntegerType(), valueContainsNull=True)),
            # Struct
            ({"s": "a", "i": 1}, schema),
            ({"s": "a", "i": None}, schema),
            ({"s": "a"}, schema),
            ({"s": "a", "f": 1.0}, schema),
            (Row(s="a", i=1), schema),
            (Row(s="a", i=None), schema),
            (["a", 1], schema),
            (["a", None], schema),
            (("a", 1), schema),
            (MyObj(s="a", i=1), schema),
            (MyObj(s="a", i=None), schema),
            (MyObj(s="a"), schema),
        ]

        # obj, data_type, exception class
        failure_spec = [
            # String (match anything but None)
            (None, StringType(), ValueError),
            (None, StringType("UTF8_LCASE"), ValueError),
            # CharType (match anything but None)
            (None, CharType(10), ValueError),
            # VarcharType (match anything but None)
            (None, VarcharType(10), ValueError),
            # UDT
            (ExamplePoint(1.0, 2.0), PythonOnlyUDT(), ValueError),
            # Boolean
            (1, BooleanType(), TypeError),
            ("True", BooleanType(), TypeError),
            ([1], BooleanType(), TypeError),
            # Byte
            (-(2**7) - 1, ByteType(), ValueError),
            (2**7, ByteType(), ValueError),
            ("1", ByteType(), TypeError),
            (1.0, ByteType(), TypeError),
            # Short
            (-(2**15) - 1, ShortType(), ValueError),
            (2**15, ShortType(), ValueError),
            # Integer
            (-(2**31) - 1, IntegerType(), ValueError),
            (2**31, IntegerType(), ValueError),
            # Float & Double
            (1, FloatType(), TypeError),
            (1, DoubleType(), TypeError),
            # Decimal
            (1.0, DecimalType(), TypeError),
            (1, DecimalType(), TypeError),
            ("1.0", DecimalType(), TypeError),
            # Binary
            (1, BinaryType(), TypeError),
            # Date/Time/Timestamp
            ("2000-01-02", DateType(), TypeError),
            ("23:59:59", TimeType(), TypeError),
            (946811040, TimestampType(), TypeError),
            (946811040, TimestampNTZNanosType(9), TypeError),
            ("2000-01-02 03:04:05.123456789", TimestampLTZNanosType(9), TypeError),
            # Array
            (["1", None], ArrayType(StringType(), containsNull=False), ValueError),
            ([1, "2"], ArrayType(IntegerType()), TypeError),
            # Map
            ({"a": 1}, MapType(IntegerType(), IntegerType()), TypeError),
            ({"a": "1"}, MapType(StringType(), IntegerType()), TypeError),
            (
                {"a": None},
                MapType(StringType(), IntegerType(), valueContainsNull=False),
                ValueError,
            ),
            # Struct
            ({"s": "a", "i": "1"}, schema, TypeError),
            (Row(s="a"), schema, ValueError),  # Row can't have missing field
            (Row(s="a", i="1"), schema, TypeError),
            (["a"], schema, ValueError),
            (["a", "1"], schema, TypeError),
            (MyObj(s="a", i="1"), schema, TypeError),
            (MyObj(s=None, i="1"), schema, ValueError),
        ]

        # Check success cases
        for obj, data_type in success_spec:
            try:
                _make_type_verifier(data_type, nullable=False)(obj)
            except Exception:
                self.fail("verify_type(%s, %s, nullable=False)" % (obj, data_type))

        # Check failure cases
        for obj, data_type, exp in failure_spec:
            msg = "verify_type(%s, %s, nullable=False) == %s" % (obj, data_type, exp)
            with self.assertRaises(exp, msg=msg):
                _make_type_verifier(data_type, nullable=False)(obj)

    def test_row_without_field_sorting(self):
        r = Row(b=1, a=2)
        TestRow = Row("b", "a")
        expected = TestRow(1, 2)

        self.assertEqual(r, expected)
        self.assertEqual(repr(r), "Row(b=1, a=2)")

    def test_struct_field_from_json(self):
        # SPARK-40820: fromJson with only name and type
        json = {"name": "c1", "type": "string"}
        struct_field = StructField.fromJson(json)

        self.assertEqual(repr(struct_field), "StructField('c1', StringType(), True)")


# UDTs must be importable by name when Spark reconstructs the result schema.
class _Id:
    def __init__(self, value):
        self.value = value


@dataclass
class _ObjectWrapper:
    a: int


class _ObjectStorage(UserDefinedType):
    """A UDT stored as an OBJECT."""

    @classmethod
    def sqlType(cls):
        return SqlObjectType([StructField("a", IntegerType())])

    @classmethod
    def module(cls):
        return __name__

    def serialize(self, obj):
        return None if obj is None else (obj.a,)

    def deserialize(self, datum):
        return _ObjectWrapper(datum[0])


_ObjectWrapper.__UDT__ = _ObjectStorage()


class _IdStorage(UserDefinedType):
    @classmethod
    def module(cls):
        return cls.__module__

    def serialize(self, obj):
        return obj.value

    def deserialize(self, datum):
        return _Id(datum)


class _IdType(_IdStorage):
    @classmethod
    def sqlType(cls):
        return UuidType()


class _IdsType(_IdStorage):
    @classmethod
    def sqlType(cls):
        return ArrayType(UuidType())


class TypesTests(TypesTestsMixin, ReusedSQLTestCase):
    def test_object_type_classic(self):
        obj = self._object_type
        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            # An OBJECT is one column and not the schema of the rows, as for an ARRAY or a MAP.
            df = self.spark.createDataFrame([self._object_value], obj)
            self.assertEqual(df.schema, StructType([StructField("value", obj)]))
            self.assertEqual(df.collect(), [Row(value=self._object_value)])

            schema = StructType([StructField("o", obj)])
            with self.assertRaises(PySparkTypeError) as pe:
                self.spark.createDataFrame([(("x", None, None),)], schema)
            self.assertEqual(pe.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME")
            rdd = self.sc.parallelize([(self._object_value,)])
            self.assertEqual(
                self.spark.createDataFrame(rdd, schema).collect(), [Row(o=self._object_value)]
            )

    def test_variant_uuid_from_sql(self):
        value = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            (row,) = self.spark.sql(
                f"SELECT to_variant_object(named_struct('a', array(UUID '{value}', NULL)))"
            ).collect()
            self.assertEqual(row[0].toPython(), {"a": [value, None]})
            self.assertEqual(row[0].toJson(), f'{{"a":["{value}",null]}}')

    def test_uuid_inference_with_column_names(self):
        value = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
        rows = [(value,), (None,)]
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            df = self.spark.createDataFrame(rows, ["id"])
            self.assertEqual(df.schema, StructType().add("id", UuidType()))
            self.assertEqual(df.collect(), rows)
            self.assertEqual(df.selectExpr("CAST(id AS STRING)").first()[0], str(value))

    def test_uuid_inferred_schema(self):
        nil = uuid.UUID(int=0)
        value = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
        maximum = uuid.UUID(int=(1 << 128) - 1)
        rows = [
            Row(id=None, items=[], lookup={}),
            Row(id=nil, items=[None, Row(id=value)], lookup={nil: maximum, value: None}),
            Row(id=maximum, items=[Row(id=None)], lookup=None),
        ]
        schema = (
            StructType()
            .add("id", UuidType())
            .add("items", ArrayType(StructType().add("id", UuidType())))
            .add("lookup", MapType(UuidType(), UuidType()))
        )
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.pyspark.inferNestedDictAsStruct.enabled": False,
                "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": False,
                "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled": False,
            }
        ):
            rdd = self.sc.parallelize(rows, 2)
            for data, ratio in [(rows, None), (rdd, None), (rdd, 1.0)]:
                with self.subTest(local=data is rows, samplingRatio=ratio):
                    df = self.spark.createDataFrame(data, samplingRatio=ratio)
                    self.assertEqual(df.schema, schema)
                    self.assertEqual(df.collect(), rows)

    def test_uuid_inferred_schema_disabled(self):
        rows = [([uuid.UUID(int=0)],)]
        with self.sql_conf({"spark.sql.uuidType.enabled": False}):
            for data in (rows, self.sc.parallelize(rows)):
                with self.subTest(local=data is rows):
                    with self.assertRaises(AnalysisException) as err:
                        self.spark.createDataFrame(data, ["ids"])
                    self.assertEqual(err.exception.getCondition(), "UNSUPPORTED_UUID_TYPE")

    def test_uuid_inference_validates_misplaced_values_when_disabled(self):
        u1, u2 = uuid.UUID(int=1), uuid.UUID(int=2)
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": False,
                "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": True,
                "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled": True,
                "spark.sql.pyspark.inferNestedDictAsStruct.enabled": False,
            }
        ):
            for rows in [
                [Row(a=u1, b="s"), Row(b="t", a=u2)],
                [([u1, 1],)],
                [({"a": u1, "b": 1},)],
            ]:
                with self.subTest(rows=rows):
                    with self.assertRaises(PySparkTypeError) as err:
                        self.spark.createDataFrame(rows)
                    self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

    def test_uuid_inference_preserves_string_and_binary(self):
        value = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
        rows = [(str(value), value.bytes, bytearray(value.bytes))]
        schema = (
            StructType()
            .add("text", StringType())
            .add("raw", BinaryType())
            .add("mutable", BinaryType())
        )
        for enabled in (False, True):
            with self.sql_conf({"spark.sql.uuidType.enabled": enabled}):
                df = self.spark.createDataFrame(rows, schema.names)
                self.assertEqual(df.schema, schema)
                self.assertEqual(df.collect(), rows)

    def test_uuid_inference_rejects_mixed_types(self):
        value = uuid.UUID(int=0)
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            for other in (str(value), value.bytes, 0):
                for pair in [(value, other), (other, value)]:
                    with self.subTest(pair=pair):
                        with self.assertRaises(PySparkTypeError) as err:
                            self.spark.createDataFrame([(v,) for v in pair])
                        self.assertEqual(err.exception.getCondition(), "CANNOT_MERGE_TYPE")

            for pair in [(1, "x"), ("x", 1), ("x", "y")]:
                df = self.spark.createDataFrame([(v,) for v in pair], ["s"])
                self.assertEqual(df.schema, StructType().add("s", StringType()))

    def test_uuid_inference_rejects_reordered_fields(self):
        value = uuid.UUID(int=1)
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            for rows in [
                [Row(a=value, b="s"), Row(b=None, a=uuid.UUID(int=2))],
                [Row(a=1, b=None), Row(b=[value], a=None)],
            ]:
                with self.subTest(rows=rows):
                    with self.assertRaises(PySparkTypeError) as err:
                        self.spark.createDataFrame(rows)
                    self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

    def test_uuid_inference_validates_unsampled_values(self):
        value = uuid.UUID(int=1)
        with (
            self.sql_conf(
                {
                    "spark.sql.uuidType.enabled": True,
                    "spark.sql.pyspark.inferNestedDictAsStruct.enabled": False,
                }
            ),
            self.quiet(),
        ):
            # RDD inference normally sees only the first row.
            for pair in [
                (value, str(value)),
                (str(value), value),
                (value.bytes, value),
                ({"a": 1}, {"b": value}),
                ({1: 2}, {value: 3}),
                ("x", {value: 1}),
                ("x", {"a": value}),
                ("x", (1, value)),
                ("x", {value}),
                ("x", frozenset({value})),
                ("x", deque([value])),
                (1, [value]),
                (1, (value,)),
                (1, {"k": value}),
                ([1, 2], {"k": value}),
            ]:
                with self.subTest(pair=pair):
                    rdd = self.sc.parallelize([(v,) for v in pair], 2)
                    with self.assertRaisesRegex(PythonException, "FIELD_DATA_TYPE_UNACCEPTABLE"):
                        self.spark.createDataFrame(rdd).collect()

        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": True,
            }
        ):
            for items in [
                [value, value.bytes],
                [str(value), value],
                ["x", [value]],
                ["x", {value}],
                [1, [value]],
            ]:
                with self.subTest(items=items):
                    with self.assertRaises(PySparkTypeError) as err:
                        self.spark.createDataFrame([(items,)])
                    self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

    def test_uuid_inference_validates_unsampled_map_entries(self):
        value = uuid.UUID(int=1)
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.pyspark.inferNestedDictAsStruct.enabled": False,
                "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled": True,
            }
        ):
            for mapping in ({"a": "x", "b": value}, {1: 2, value: 3}):
                with self.subTest(mapping=mapping):
                    with self.assertRaises(PySparkTypeError) as err:
                        self.spark.createDataFrame([(mapping,)])
                    self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

    def test_uuid_inference_preserves_string_coercion(self):
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            rows = [("x",), ({"a": 1},), ({1, 2},), (True,), (42,), (None,)]
            rdd = self.sc.parallelize(rows, 2)
            self.assertEqual(
                self.spark.createDataFrame(rdd).collect(),
                [("x",), ("{'a': 1}",), (str({1, 2}),), ("true",), ("42",), (None,)],
            )
            rdd = self.sc.parallelize([(1,), ([2],)], 2)
            self.assertEqual(self.spark.createDataFrame(rdd).collect(), [(1,), (None,)])

    def test_uuid_inference_checks_nested_collections(self):
        value = uuid.UUID(int=1)
        mapping = {value: "v", "k": value}
        cycle = []
        cycle.append(cycle)
        for data_type in (LongType(), StringType()):
            convert = _create_converter(data_type, check_uuid=True)
            for obj in [mapping.keys(), mapping.values(), mapping.items(), [deque([{value}])]]:
                with self.subTest(data_type=data_type, obj=obj):
                    with self.assertRaises(PySparkTypeError) as err:
                        convert(obj)
                    self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")
        self.assertEqual(_create_converter(StringType(), check_uuid=True)(cycle), str(cycle))

    def test_uuid_inference_rejects_wrong_collection_shapes(self):
        value = uuid.UUID(int=1)
        for data_type, inputs in [
            (ArrayType(LongType()), [5, value, {"k": value}]),
            (ArrayType(StringType()), [{"k": value}]),
            (MapType(LongType(), LongType()), [5, [1, 2]]),
            (MapType(StringType(), UuidType()), [value, [None]]),
        ]:
            convert = _create_converter(data_type, check_uuid=True)
            for obj in inputs:
                with self.subTest(data_type=data_type, obj=obj):
                    with self.assertRaises(PySparkTypeError) as err:
                        convert(obj)
                    self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")
                    self.assertEqual(
                        err.exception.getMessageParameters()["data_type"], str(data_type)
                    )

        for data_type in (ArrayType(LongType()), MapType(LongType(), LongType())):
            self.assertEqual(_create_converter(data_type)(5), 5)

    def test_uuid_inference_preserves_row_width_checks(self):
        with self.sql_conf({"spark.sql.uuidType.enabled": True}), self.quiet():
            rdd = self.sc.parallelize([(1,), (2, 3)], 2)
            with self.assertRaisesRegex(PythonException, "FIELD_STRUCT_LENGTH_MISMATCH"):
                self.spark.createDataFrame(rdd).collect()

    def test_uuid_inference_preserves_primitive_collections(self):
        class NoIteration(array.array):
            def __iter__(self):
                raise AssertionError("A primitive typed array does not need a UUID scan")

        convert = _create_converter(ArrayType(LongType()), check_uuid=True)
        for values in ([1, 2], (1, 2), array.array("l", [1, 2]), NoIteration("l", [1, 2])):
            self.assertIs(convert(values), values)
        mapping = {1: 2}
        self.assertIs(_create_converter(_infer_type(mapping), check_uuid=True)(mapping), mapping)
        for element_type in (UuidType(), ArrayType(LongType())):
            convert = _create_converter(ArrayType(element_type), check_uuid=True)
            with self.assertRaises(PySparkTypeError) as err:
                convert(array.array("l", [1]))
            self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

    def test_uuid_inference_rejects_subclass(self):
        class CustomUUID(uuid.UUID):
            pass

        value = CustomUUID(int=1)
        with self.subTest(enabled=False), self.sql_conf({"spark.sql.uuidType.enabled": False}):
            df = self.spark.createDataFrame([(value,)], ["id"])
            self.assertEqual(df.schema, StructType().add("id", StructType()))
            self.assertEqual(df.collect(), [Row(id=Row())])

        with self.subTest(enabled=True), self.sql_conf({"spark.sql.uuidType.enabled": True}):
            with self.assertRaises(PySparkTypeError) as err:
                self.spark.createDataFrame([(value,)], ["id"])
            self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

        for first in (1, Row(x=1), uuid.UUID(int=0)):
            with self.subTest(first=first):
                convert = _create_converter(_infer_type(first), check_uuid=True)
                with self.assertRaises(PySparkTypeError) as err:
                    convert(value)
                self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

    def test_uuid_inference_preserves_udt_subclass(self):
        class UserId(uuid.UUID):
            __UDT__ = _IdType()

            @property
            def value(self):
                return uuid.UUID(int=self.int)

        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            value = UserId(int=1)
            df = self.spark.createDataFrame([(value,)], ["id"])
            self.assertEqual(df.schema, StructType().add("id", _IdType()))
            self.assertEqual(df.first().id.value, value.value)

    def test_uuid_inference_checks_scalar_values(self):
        value = uuid.UUID(int=1)
        for data_type in (LongType(), StringType(), NullType(), _IdType()):
            convert = _create_converter(data_type, check_uuid=True)
            self.assertIsNone(convert(None))
            with self.assertRaises(PySparkTypeError) as err:
                convert(value)
            self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")
        self.assertIsNone(_create_converter(NullType(), check_uuid=True)(1))

    def test_uuid_inference_preserves_variant_and_file_values(self):
        value = uuid.UUID(int=1)
        for obj in (VariantVal.parseJson('{"a": 1}'), FileRef("/a.pdf")):
            convert = _create_converter(_infer_type(obj), check_uuid=True)
            self.assertIs(convert(obj), obj)
            for invalid in (value, [value]):
                with self.assertRaises(PySparkTypeError) as err:
                    convert(invalid)
                self.assertEqual(err.exception.getCondition(), "FIELD_DATA_TYPE_UNACCEPTABLE")

    def test_uuid_inference_rejects_null_map_keys(self):
        value = uuid.UUID(int=0)
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.pyspark.inferNestedDictAsStruct.enabled": False,
            }
        ):
            for key in (value, "key"):
                with self.assertRaises(PySparkValueError) as err:
                    self.spark.createDataFrame([({key: value, None: value},)])
                self.assertEqual(err.exception.getCondition(), "FIELD_NOT_NULLABLE")

    def test_uuid_explicit_schema(self):
        value = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
        schema = (
            StructType()
            .add("id", UuidType())
            .add("ids", ArrayType(UuidType()))
            .add("lookup", MapType(UuidType(), UuidType()))
        )
        rows = [(value, [None, value], {value: value}), (None, [], {})]
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            self.assertEqual(DataType.fromDDL("UUID"), UuidType())
            df = self.spark.createDataFrame(rows, schema)
            self.assertEqual(df.schema, schema)
            for as_bytes in (False, True):
                with self.sql_conf({"spark.sql.execution.pyspark.binaryAsBytes": as_bytes}):
                    self.assertEqual(df.collect(), rows)
            self.assertEqual(df.selectExpr("CAST(id AS STRING)").first()[0], str(value))
            self.assertEqual(self.spark.sql(f"SELECT UUID '{value}'").first()[0], value)

    def test_uuid_udt_schema_verification(self):
        value = uuid.UUID(int=7)
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            for storage, data in [(_IdType(), value), (_IdsType(), [value, None])]:
                obj = _Id(data)
                obj.__UDT__ = storage
                df = self.spark.createDataFrame([(obj,)], StructType().add("id", storage))
                self.assertEqual(df.first().id.value, data)
                obj.value = "invalid"
                with self.assertRaises(PySparkTypeError):
                    _make_type_verifier(storage)(obj)

    def test_uuid_udt_json_keys_and_cast(self):
        key = _Id(uuid.UUID(int=7))
        key.__UDT__ = _IdType()
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            schema = StructType().add("id", _IdType()).add("m", MapType(_IdType(), IntegerType()))
            df = self.spark.createDataFrame([(key, {key: 1})], schema)
            with self.assertRaises(AnalysisException) as err:
                df.select(F.to_json("m")).collect()
            self.assertEqual(
                err.exception.getCondition(), "DATATYPE_MISMATCH.CANNOT_CONVERT_TO_JSON"
            )
        with self.sql_conf({"spark.sql.uuidType.enabled": False}):
            with self.assertRaises(AnalysisException) as err:
                df.select(F.col("id").cast("string")).collect()
            self.assertEqual(err.exception.getCondition(), "UNSUPPORTED_UUID_TYPE")

    def test_uuid_udf_disabled_with_other_previews_enabled(self):
        with self.sql_conf(
            {
                "spark.sql.fileType.enabled": True,
                "spark.sql.vectorType.enabled": True,
                "spark.sql.uuidType.enabled": False,
            }
        ):
            make_id = F.udf(lambda: uuid.UUID(int=0), UuidType(), useArrow=False)
            with self.assertRaises(AnalysisException) as err:
                self.spark.range(1).select(make_id()).collect()
            self.assertEqual(err.exception.getCondition(), "UNSUPPORTED_UUID_TYPE")

    def test_uuid_udf_arguments(self):
        value = uuid.UUID(int=7)
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.execution.pythonUDF.arrow.enabled": True,
            }
        ):
            df = self.spark.createDataFrame([(value,)], "id UUID")
            as_hex = F.udf(lambda u: u.hex, "string")
            is_uuid = F.udf(lambda a: int(isinstance(a[0], uuid.UUID)), "int")
            if have_pandas and have_pyarrow:
                self.assertEqual(as_hex.evalType, PythonEvalType.SQL_ARROW_BATCHED_UDF)
                self.assertEqual(is_uuid.evalType, PythonEvalType.SQL_ARROW_BATCHED_UDF)
            self.assertEqual(df.select(as_hex("id")).first()[0], value.hex)
            self.assertEqual(df.select(is_uuid(F.array("id"))).first()[0], 1)

    def test_uuid_udtf_declared_result(self):
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.execution.pythonUDTF.arrow.enabled": True,
            }
        ):

            @F.udtf(returnType="id UUID")
            class MakeId:
                def eval(self):
                    yield (uuid.UUID(int=7),)

            if have_pandas and have_pyarrow:
                self.assertEqual(MakeId.evalType, PythonEvalType.SQL_ARROW_TABLE_UDF)
            self.assertEqual(MakeId().collect(), [(uuid.UUID(int=7),)])

    def test_uuid_udtf_analyzed_result(self):
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.execution.pythonUDTF.arrow.enabled": True,
            }
        ):

            @F.udtf
            class MakeId:
                @staticmethod
                def analyze():
                    return F.AnalyzeResult(StructType().add("id", UuidType()))

                def eval(self):
                    yield (uuid.UUID(int=7),)

            if have_pandas and have_pyarrow:
                self.assertEqual(MakeId.evalType, PythonEvalType.SQL_ARROW_TABLE_UDF)
            self.assertEqual(MakeId().collect(), [(uuid.UUID(int=7),)])

    def test_uuid_udtf_argument(self):
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.execution.pythonUDTF.arrow.enabled": True,
            }
        ):

            @F.udtf(returnType="hex STRING")
            class AsHex:
                def eval(self, u):
                    yield (u.hex,)

            value = uuid.UUID(int=7)
            if have_pandas and have_pyarrow:
                self.assertEqual(AsHex.evalType, PythonEvalType.SQL_ARROW_TABLE_UDF)
            self.assertEqual(AsHex(F.lit(str(value)).cast("uuid")).collect(), [(value.hex,)])

    def test_uuid_udf_return_type(self):
        with self.sql_conf(
            {
                "spark.sql.uuidType.enabled": True,
                "spark.sql.execution.pythonUDF.arrow.enabled": True,
            }
        ):
            value = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
            df = self.spark.createDataFrame([(value,), (None,)], "id UUID")
            for result in (UuidType(), "UUID"):
                identity = F.udf(lambda x: x, result)
                self.assertEqual(df.select(identity("id")).collect(), [(value,), (None,)])
            wrap = F.udf(lambda x: [x], ArrayType(UuidType()))
            self.assertEqual(df.select(wrap("id")).collect(), [([value],), ([None],)])

    def test_uuid_udf_explicit_arrow(self):
        with self.sql_conf({"spark.sql.uuidType.enabled": True}):
            if have_pandas and have_pyarrow:
                with self.assertRaises(PySparkNotImplementedError) as err:
                    F.udf(lambda x: x, UuidType(), useArrow=True)
                self.assertEqual(err.exception.getCondition(), "NOT_IMPLEMENTED")
            else:
                with self.assertWarnsRegex(RuntimeWarning, "Falling back"):
                    identity = F.udf(lambda x: x, UuidType(), useArrow=True)
                value = uuid.UUID(int=7)
                df = self.spark.createDataFrame([(value,)], "id UUID")
                self.assertEqual(df.select(identity("id")).first()[0], value)

    def test_uuid_explicit_schema_disabled(self):
        value = uuid.UUID(int=0)
        with self.sql_conf({"spark.sql.uuidType.enabled": False}):
            with self.assertRaises(AnalysisException) as err:
                self.spark.createDataFrame(
                    [([value],)], StructType().add("ids", ArrayType(UuidType()))
                )
            self.assertEqual(err.exception.getCondition(), "UNSUPPORTED_UUID_TYPE")

    def test_vector_data_type_ddl(self):
        with self.sql_conf({"spark.sql.vectorType.enabled": True}):
            embedding = VectorDataType(FloatType(), 768)
            point = VectorDataType(DoubleType(), 3)
            self.assertEqual(DataType.fromDDL("vector(768, real)"), embedding)
            schema = StructType(
                [
                    StructField("vector", embedding, False),
                    StructField("history", ArrayType(StructType().add("v", point))),
                    StructField("by_id", MapType(StringType(), point)),
                    StructField("weights", ArrayType(FloatType())),
                ]
            )
            ddl = (
                "vector VECTOR(768, FLOAT) NOT NULL, history ARRAY<STRUCT<v: VECTOR(3, DOUBLE)>>, "
                "by_id MAP<STRING, VECTOR(3, DOUBLE)>, weights ARRAY<FLOAT>"
            )
            self.assertEqual(DataType.fromDDL(ddl), schema)
            rendered = schema.toDDL()
            self.assertIn("VECTOR(768, FLOAT) NOT NULL", rendered)
            self.assertEqual(DataType.fromDDL(rendered), schema)

    def test_vector_data_type_disabled(self):
        from pyspark.sql.types import _parse_datatype_json_string

        with self.sql_conf({"spark.sql.vectorType.enabled": False}):
            self.assertEqual(
                DataType.fromDDL("vector INT"), StructType().add("vector", IntegerType())
            )
            for ddl in ["VECTOR(3, FLOAT)", "v ARRAY<VECTOR(3, DOUBLE)>"]:
                with self.subTest(ddl=ddl):
                    with self.assertRaises(ParseException) as pe:
                        DataType.fromDDL(ddl)
                    self.assertEqual(pe.exception.getCondition(), "PARSE_SYNTAX_ERROR")

            jvm_data_type = self.spark._jvm.org.apache.spark.sql.types.DataType
            for vector in [VectorDataType(FloatType(), 768), VectorDataType(DoubleType(), 3)]:
                jvm_type = jvm_data_type.fromJson(vector.json())
                self.assertEqual(vector.typeName(), jvm_type.typeName())
                self.assertEqual(vector.simpleString(), jvm_type.simpleString())
                self.assertEqual(vector.jsonValue(), json.loads(jvm_type.json()))
                self.assertEqual(vector, _parse_datatype_json_string(jvm_type.json()))

    def test_file_type_json_matches_jvm(self):
        from pyspark.sql.types import _parse_datatype_json_string

        jvm_data_type = self.spark._jvm.org.apache.spark.sql.types.DataType
        for dt in [
            FileType(),
            FileType.external(),
            ArrayType(FileType.external()),
            StructType(
                [
                    StructField("a", FileType.external()),
                    StructField("b", FileType()),
                    StructField("c", ArrayType(FileType.external())),
                    StructField("d", MapType(StringType(), FileType.external())),
                    StructField("k", MapType(FileType.external(), IntegerType())),
                ]
            ),
        ]:
            with self.subTest(dt=dt):
                jvm_json = jvm_data_type.fromJson(dt.json()).json()
                # The JVM does not sort the keys, so the parsed JSON is compared.
                self.assertEqual(json.loads(dt.json()), json.loads(jvm_json))
                self.assertEqual(dt, _parse_datatype_json_string(jvm_json))


if __name__ == "__main__":
    from pyspark.testing import main

    main()
