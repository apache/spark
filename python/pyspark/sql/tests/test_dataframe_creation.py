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

import os
import time
import unittest
import weakref
from collections import OrderedDict
from decimal import Decimal
from unittest.mock import patch

import pyspark.sql.functions as F
from pyspark.errors import (
    AnalysisException,
    PySparkTypeError,
    PySparkValueError,
)
from pyspark.sql import Row
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
    TimeType,
)
from pyspark.testing import assertDataFrameEqual
from pyspark.testing.sqlutils import ReusedSQLTestCase
from pyspark.testing.utils import (
    have_pandas,
    have_pyarrow,
    pandas_requirement_message,
    pyarrow_requirement_message,
)


class DataFrameCreationTestsMixin:
    def test_create_str_from_dict(self):
        data = [
            {"broker": {"teamId": 3398, "contactEmail": "abc.xyz@123.ca"}},
        ]

        for schema in [
            StructType([StructField("broker", StringType())]),
            "broker: string",
        ]:
            df = self.spark.createDataFrame(data, schema=schema)
            self.assertEqual(
                df.first().broker,
                """{'teamId': 3398, 'contactEmail': 'abc.xyz@123.ca'}""",
            )

    def test_create_dataframe_from_array_of_long(self):
        import array

        data = [Row(longarray=array.array("l", [-9223372036854775808, 0, 9223372036854775807]))]
        df = self.spark.createDataFrame(data)
        self.assertEqual(df.first(), Row(longarray=[-9223372036854775808, 0, 9223372036854775807]))

    def test_create_dataframe_from_datetime_time(self):
        import datetime

        df = self.spark.createDataFrame(
            [
                (datetime.time(1, 2, 3),),
                (datetime.time(4, 5, 6),),
                (datetime.time(7, 8, 9),),
            ],
            ["t"],
        )
        self.assertIsInstance(df.schema["t"].dataType, TimeType)
        self.assertEqual(df.count(), 3)

    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    def test_create_dataframe_from_pandas_with_timestamp(self):
        from datetime import datetime

        import pandas as pd

        pdf = pd.DataFrame(
            {"ts": [datetime(2017, 10, 31, 1, 1, 1)], "d": [pd.Timestamp.now().date()]},
            columns=["d", "ts"],
        )
        # test types are inferred correctly without specifying schema
        df = self.spark.createDataFrame(pdf)
        self.assertIsInstance(df.schema["ts"].dataType, TimestampType)
        self.assertIsInstance(df.schema["d"].dataType, DateType)
        # test with schema will accept pdf as input
        df = self.spark.createDataFrame(pdf, schema="d date, ts timestamp")
        self.assertIsInstance(df.schema["ts"].dataType, TimestampType)
        self.assertIsInstance(df.schema["d"].dataType, DateType)
        df = self.spark.createDataFrame(pdf, schema="d date, ts timestamp_ntz")
        self.assertIsInstance(df.schema["ts"].dataType, TimestampNTZType)
        self.assertIsInstance(df.schema["d"].dataType, DateType)

    @unittest.skipIf(have_pandas, "Required Pandas was found.")
    def test_create_dataframe_required_pandas_not_found(self):
        with self.quiet():
            with self.assertRaisesRegex(
                ImportError, "(Pandas >= .* must be installed|No module named '?pandas'?)"
            ):
                from datetime import datetime

                import pandas as pd

                pdf = pd.DataFrame(
                    {"ts": [datetime(2017, 10, 31, 1, 1, 1)], "d": [pd.Timestamp.now().date()]}
                )
                self.spark.createDataFrame(pdf)

    # Regression test for SPARK-23360
    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    def test_create_dataframe_from_pandas_with_dst(self):
        from datetime import datetime

        import pandas as pd
        from pandas.testing import assert_frame_equal

        pdf = pd.DataFrame({"time": [datetime(2015, 10, 31, 22, 30)]})

        df = self.spark.createDataFrame(pdf)
        assert_frame_equal(pdf, df.toPandas())

        orig_env_tz = os.environ.get("TZ", None)
        try:
            tz = "America/Los_Angeles"
            os.environ["TZ"] = tz
            time.tzset()
            with self.sql_conf({"spark.sql.session.timeZone": tz}):
                df = self.spark.createDataFrame(pdf)
                assert_frame_equal(pdf, df.toPandas())
        finally:
            del os.environ["TZ"]
            if orig_env_tz is not None:
                os.environ["TZ"] = orig_env_tz
            time.tzset()

    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    def test_create_dataframe_from_pandas_with_day_time_interval(self):
        # SPARK-37277: Test DayTimeIntervalType in createDataFrame without Arrow.
        from datetime import timedelta

        import pandas as pd

        df = self.spark.createDataFrame(pd.DataFrame({"a": [timedelta(microseconds=123)]}))
        self.assertEqual(df.toPandas().a.iloc[0], timedelta(microseconds=123))

    # test for SPARK-36337
    def test_create_nan_decimal_dataframe(self):
        self.assertEqual(
            self.spark.createDataFrame(data=[Decimal("NaN")], schema="decimal").collect(),
            [Row(value=None)],
        )

    def test_check_decimal_nan(self):
        data = [Row(dec=Decimal("NaN"))]
        schema = StructType([StructField("dec", DecimalType(), False)])
        with self.assertRaises(PySparkValueError):
            self.spark.createDataFrame(data=data, schema=schema)

    def test_decimal_round(self):
        df = self.spark.createDataFrame([(Decimal(1.234),)], ["d"])
        rounded = df.first().d
        self.assertEqual(rounded, Decimal("1.233999999999999986"))

    def test_invalid_argument_create_dataframe(self):
        with self.assertRaises(PySparkTypeError) as pe:
            self.spark.createDataFrame([(1, 2)], schema=123)

        self.check_error(
            exception=pe.exception,
            errorClass="NOT_EXPECTED_TYPE",
            messageParameters={
                "expected_type": "list, None or StructType",
                "arg_name": "schema",
                "arg_type": "int",
            },
        )

        with self.assertRaises(PySparkTypeError) as pe:
            self.spark.createDataFrame(self.spark.range(1))

        self.check_error(
            exception=pe.exception,
            errorClass="INVALID_TYPE",
            messageParameters={"arg_name": "data", "arg_type": "DataFrame"},
        )

    def test_partial_inference_failure(self):
        with self.assertRaises(PySparkValueError) as pe:
            self.spark.createDataFrame([(None, 1)])

        self.check_error(
            exception=pe.exception,
            errorClass="CANNOT_DETERMINE_TYPE",
            messageParameters={},
        )

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_schema_inference_from_pandas_with_dict(self):
        # SPARK-47543: test for verifying if inferring `dict` as `MapType` work properly.
        import pandas as pd

        pdf = pd.DataFrame({"str_col": ["second"], "dict_col": [{"first": 0.7, "second": 0.3}]})

        with self.sql_conf(
            {
                "spark.sql.execution.arrow.pyspark.enabled": True,
                "spark.sql.execution.arrow.pyspark.fallback.enabled": False,
                "spark.sql.execution.pandas.inferPandasDictAsMap": True,
            }
        ):
            sdf = self.spark.createDataFrame(pdf)
            self.assertEqual(
                sdf.withColumn("test", F.col("dict_col")[F.col("str_col")]).collect(),
                [Row(str_col="second", dict_col={"first": 0.7, "second": 0.3}, test=0.3)],
            )

            # Empty dict should fail
            pdf_empty_struct = pd.DataFrame({"str_col": ["second"], "dict_col": [{}]})

            with self.assertRaises(PySparkValueError) as pe:
                self.spark.createDataFrame(pdf_empty_struct)

            self.check_error(
                exception=pe.exception,
                errorClass="CANNOT_INFER_EMPTY_SCHEMA",
                messageParameters={},
            )

            # Dict has different types of values should fail
            pdf_different_type = pd.DataFrame(
                {"str_col": ["second"], "dict_col": [{"first": 0.7, "second": "0.3"}]}
            )
            self.assertRaises(
                PySparkValueError, lambda: self.spark.createDataFrame(pdf_different_type)
            )

        with self.sql_conf(
            {
                "spark.sql.execution.arrow.pyspark.enabled": False,
                "spark.sql.execution.pandas.inferPandasDictAsMap": True,
            }
        ):
            sdf = self.spark.createDataFrame(pdf)
            self.assertEqual(
                sdf.withColumn("test", F.col("dict_col")[F.col("str_col")]).collect(),
                [Row(str_col="second", dict_col={"first": 0.7, "second": 0.3}, test=0.3)],
            )

    def test_empty_dataframe_with_struct_type(self):
        schema = StructType(
            [
                StructField("name", StringType(), True),
                StructField("age", IntegerType(), True),
            ]
        )
        df = self.spark.emptyDataFrame(schema)
        self.assertEqual(df.schema, schema)
        self.assertEqual(df.count(), 0)
        self.assertEqual(df.collect(), [])

    def test_empty_dataframe_with_ddl_string(self):
        df = self.spark.emptyDataFrame("name STRING, age INT")
        self.assertEqual(len(df.schema.fields), 2)
        self.assertEqual(df.schema.fields[0].name, "name")
        self.assertIsInstance(df.schema.fields[0].dataType, StringType)
        self.assertEqual(df.schema.fields[1].name, "age")
        self.assertIsInstance(df.schema.fields[1].dataType, IntegerType)
        self.assertEqual(df.count(), 0)
        self.assertEqual(df.collect(), [])

    def test_empty_schema(self):
        schema = StructType()
        for data in [[], [Row()]]:
            with self.subTest(data=data):
                sdf = self.spark.createDataFrame(data, schema)
                assertDataFrameEqual(sdf, data)

    @unittest.skipIf(
        not have_pandas or not have_pyarrow,
        pandas_requirement_message or pyarrow_requirement_message,
    )
    def test_from_pandas_dataframe_with_zero_columns(self):
        """SPARK-55600: Test that row count is preserved when creating DataFrame from
        pandas with 0 columns but with explicit schema in classic Spark."""
        import pandas as pd

        # Create a pandas DataFrame with 5 rows but 0 columns
        pdf = pd.DataFrame(index=range(5))
        schema = StructType([])

        # Test with Arrow optimization enabled
        with self.sql_conf(
            {
                "spark.sql.execution.arrow.pyspark.enabled": True,
                "spark.sql.execution.arrow.pyspark.fallback.enabled": False,
            }
        ):
            df = self.spark.createDataFrame(pdf, schema=schema)
            self.assertEqual(df.schema, schema)
            self.assertEqual(df.count(), 5)
            self.assertEqual(len(df.collect()), 5)

        # Test with Arrow optimization disabled
        with self.sql_conf({"spark.sql.execution.arrow.pyspark.enabled": False}):
            df = self.spark.createDataFrame(pdf, schema=schema)
            self.assertEqual(df.schema, schema)
            self.assertEqual(df.count(), 5)
            self.assertEqual(len(df.collect()), 5)


class DataFrameCreationTests(
    DataFrameCreationTestsMixin,
    ReusedSQLTestCase,
):
    _STATS_CONF = "spark.sql.pyspark.localDataFrameStats.enabled"

    def _local_frame(self, data, schema, *, report_stats=True):
        with self.sql_conf({self._STATS_CONF: str(report_stats).lower()}):
            return self.spark.createDataFrame(data, schema)

    @staticmethod
    def _rows_and_bytes(df):
        stats = df._jdf.queryExecution().optimizedPlan().stats()
        count = stats.rowCount()
        return (count.get() if count.isDefined() else None, stats.sizeInBytes())

    def test_local_stats_require_opt_in(self):
        session = self.spark.newSession()
        rows = [(1,)]
        session.conf.unset(self._STATS_CONF)
        default = session.createDataFrame(rows, "k long")
        session.conf.set(self._STATS_CONF, "true")
        local = session.createDataFrame(rows, "k long")
        distributed = session.createDataFrame(self.sc.parallelize(rows), "k long")
        session.conf.set(self._STATS_CONF, "false")
        disabled = session.createDataFrame(rows, "k long")

        fallback = (None, session._jconf.defaultSizeInBytes())
        self.assertEqual(fallback, self._rows_and_bytes(default))
        self.assertEqual((1, 16), self._rows_and_bytes(local))
        self.assertEqual(fallback, self._rows_and_bytes(disabled))
        self.assertEqual(fallback, self._rows_and_bytes(distributed))

    def test_local_buffers_are_serialized_before_owner_release(self):
        buffers = [b"abc", b"xyz"]

        def rows():
            for value in buffers:
                row = OrderedDict(payload=bytearray(value))
                weakref.finalize(row, row["payload"].clear)
                yield row

        for report_stats in (False, True):
            df = self._local_frame(rows(), "payload binary", report_stats=report_stats)
            self.assertEqual(buffers, [bytes(r.payload) for r in df.collect()])

    def test_local_input_bytes_match_unsafe_rows(self):
        wide_schema = ",".join(f"c{i} long" for i in range(65))
        cases = [
            ([], "a map<long, string>"),
            ([(None, None)], "label string, data binary"),
            ([(1234,)], "a string"),
            ([tuple(range(65))], wide_schema),
            ([(Decimal("1.25"),), (None,)], ["inferred_decimal"]),
            (
                [(Decimal("1"), Decimal("1"), b"x"), (None, None, None)],
                "compact decimal(18,0), wide decimal(19,0), payload binary",
            ),
            (
                [(1, "éé🍊", b"123456789"), (2, "éé🍊a", None), (None, None, b"")],
                "id int, label string, data binary",
            ),
            ([("same",)] * 34, ["label"]),
        ]
        for rows, schema in cases:
            with self.subTest(schema=schema):
                df = self._local_frame(iter(rows), schema)
                row_count, size_in_bytes = self._rows_and_bytes(df)
                self.assertEqual(len(rows), row_count)
                actual = df._jdf.queryExecution().executedPlan().executeCollect()
                self.assertEqual(sum(r.getSizeInBytes() for r in actual), size_in_bytes)

        no_columns = self._local_frame([()], "struct<>")
        row_count, size_in_bytes = self._rows_and_bytes(no_columns)
        self.assertEqual(1, row_count)
        self.assertGreater(size_in_bytes, 0)

    def test_local_stats_budget_counts_only_variable_width_cells(self):
        row = (1, "é", 2, b"123456789")
        schema = "id long, s string, k long, b binary"
        rows = 4096
        measured = self._local_frame([row] * rows, schema)
        actual = measured.limit(1)._jdf.queryExecution().executedPlan().executeCollect()
        self.assertEqual((rows, rows * actual[0].getSizeInBytes()), self._rows_and_bytes(measured))

        over_budget = self._local_frame([row] * (rows + 1), schema)
        fallback = (None, self.spark._jconf.defaultSizeInBytes())
        self.assertEqual(fallback, self._rows_and_bytes(over_budget))

    def test_local_stats_with_oversized_schema(self):
        fallback = (None, self.spark._jconf.defaultSizeInBytes())
        metadata = {"description": "x" * 65536}
        for data_type, value, expected in [("long", 1, (1, 16)), ("string", "x", fallback)]:
            with self.subTest(data_type=data_type):
                schema = StructType().add("k", data_type, metadata=metadata)
                df = self._local_frame([(value,)], schema)
                self.assertEqual(expected, self._rows_and_bytes(df))

    def test_local_stats_match_variable_positions_to_the_schema_sent_to_the_jvm(self):
        declared = StructType().add("a", "long").add("b", "string")
        sent = StructType().add("a", "string").add("b", "long")
        # Simulate a schema whose JSON moves the variable-width field to another ordinal.
        with patch.object(declared, "json", return_value=sent.json()):
            df = self._local_frame([(1, "23")], declared)
        fallback = (None, self.spark._jconf.defaultSizeInBytes())
        self.assertEqual(fallback, self._rows_and_bytes(df))

    def test_unmeasured_local_input_uses_planning_time_default(self):
        for rows, schema in [
            ([([1, 2],)], "a array<int>"),
            ([(bytearray(b"abc"),)], "a binary"),
            ([("🍊" * 65536,)], "a string"),
            ([("a",)] * 10000, "a string"),
        ]:
            with self.subTest(schema=schema, count=len(rows)):
                with self.sql_conf({"spark.sql.defaultSizeInBytes": "1m"}):
                    df = self._local_frame(rows, schema)
                with self.sql_conf({"spark.sql.defaultSizeInBytes": "128m"}):
                    self.assertEqual((None, 128 * 1024**2), self._rows_and_bytes(df))

    def test_local_stats_survive_self_join(self):
        rows = [("a",), ("123456789",)]
        with self.sql_conf({"spark.sql.analyzer.failAmbiguousSelfJoin": "true"}):
            local = self._local_frame(rows, "k string")
            with self.assertRaisesRegex(AnalysisException, "ambiguous"):
                local.crossJoin(local).select(local.k)

        self.assertEqual((2, 56), self._rows_and_bytes(local))
        stats = local._jdf.queryExecution().optimizedPlan().stats()
        joined = local.alias("l").join(local.alias("r"), "k")
        leaves = joined._jdf.queryExecution().optimizedPlan().collectLeaves()
        self.assertEqual(2, leaves.length())
        for i in range(2):
            self.assertEqual(stats, leaves.apply(i).stats())

    def test_local_stats_respect_join_threshold_and_hint(self):
        facts = self.spark.range(100).selectExpr("cast(id as string) as k")
        keys = self._local_frame([("1",), ("123456789",)], ["k"])
        unknown_width = self._local_frame([("1",), ("🍊" * 65536,)], "k string")
        for threshold, lookup, broadcast in [
            (55, keys, False),
            (56, keys, True),
            (56, unknown_width, False),
            (56, keys.hint("merge"), False),
        ]:
            with (
                self.subTest(threshold=threshold, broadcast=broadcast),
                self.sql_conf(
                    {
                        "spark.sql.adaptive.enabled": "false",
                        "spark.sql.cbo.enabled": "false",
                        "spark.sql.autoBroadcastJoinThreshold": str(threshold),
                        "spark.sql.shuffle.partitions": "2",
                    }
                ),
            ):
                query = facts.join(lookup, "k", "left_semi")
                plan = query._jdf.queryExecution().executedPlan().toString()
                self.assertEqual(broadcast, "BroadcastHashJoin" in plan, plan)
                self.assertEqual([Row(k="1")], query.collect())


if __name__ == "__main__":
    from pyspark.testing import main

    main()
