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

import unittest

from pyspark.errors import PySparkValueError
from pyspark.sql import Row
from pyspark.sql.functions import lit
from pyspark.testing import assertDataFrameEqual
from pyspark.testing.sqlutils import ReusedSQLTestCase
from pyspark.testing.utils import have_numpy


class SQLTestsMixin:
    def test_simple(self):
        res = self.spark.sql("SELECT 1 + 1").collect()
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0][0], 2)

    def test_args_dict(self):
        with self.temp_view("test"):
            self.spark.range(10).createOrReplaceTempView("test")
            df = self.spark.sql(
                "SELECT * FROM IDENTIFIER(:table_name)",
                args={"table_name": "test"},
            )

            self.assertEqual(df.count(), 10)
            self.assertEqual(df.limit(5).count(), 5)
            self.assertEqual(df.offset(5).count(), 5)

            self.assertEqual(df.take(1), [Row(id=0)])
            self.assertEqual(df.tail(1), [Row(id=9)])

    def test_args_list(self):
        with self.temp_view("test"):
            self.spark.range(10).createOrReplaceTempView("test")
            df = self.spark.sql(
                "SELECT * FROM test WHERE ? < id AND id < ?",
                args=[1, 6],
            )

            self.assertEqual(df.count(), 4)
            self.assertEqual(df.limit(3).count(), 3)
            self.assertEqual(df.offset(3).count(), 1)

            self.assertEqual(df.take(1), [Row(id=2)])
            self.assertEqual(df.tail(1), [Row(id=5)])

    @unittest.skipIf(not have_numpy, "NumPy is required for this test.")
    def test_args_numpy_arrays(self):
        import numpy as np

        values = [
            (np.array([1, 2]), "array<bigint>", [1, 2]),
            (np.array([1, 2], np.int32), "array<int>", [1, 2]),
            (np.array([1.5], np.float32), "array<float>", [1.5]),
            (np.array([True, False]), "array<boolean>", [True, False]),
            (np.array(["a", "b"]), "array<string>", ["a", "b"]),
        ]
        for value, type_name, expected in values:
            with self.subTest(value=value):
                row = self.spark.sql("SELECT typeof(:a) AS t, :a AS v", args={"a": value}).first()
                self.assertEqual((row.t, row.v), (type_name, expected))
                row = self.spark.sql("SELECT typeof(?) AS t, ? AS v", args=[value, value]).first()
                self.assertEqual((row.t, row.v), (type_name, expected))

    @unittest.skipIf(not have_numpy, "NumPy is required for this test.")
    def test_args_numpy_arrays_in_lists(self):
        import numpy as np

        values = [
            ([np.array([1, 2]), np.array([3])], "array<array<bigint>>", [[1, 2], [3]]),
            (
                [[np.array([1, 2])], [np.array([3])]],
                "array<array<array<bigint>>>",
                [[[1, 2]], [[3]]],
            ),
            ([np.array([1, 2]), np.array([], np.int64)], "array<array<bigint>>", [[1, 2], []]),
            (np.array([], np.int64), "array<void>", []),
            ([[1], [2, 3]], "array<array<int>>", [[1], [2, 3]]),
        ]
        # The element type of an empty array depends on this config.
        with self.sql_conf({"spark.sql.legacy.createEmptyCollectionUsingStringType": False}):
            for value, type_name, expected in values:
                with self.subTest(value=value):
                    row = self.spark.sql(
                        "SELECT typeof(:a) AS t, :a AS v", args={"a": value}
                    ).first()
                    self.assertEqual((row.t, row.v), (type_name, expected))
                    row = self.spark.sql(
                        "SELECT typeof(?) AS t, ? AS v", args=[value, value]
                    ).first()
                    self.assertEqual((row.t, row.v), (type_name, expected))

        with self.assertRaises(PySparkValueError) as pe:
            self.spark.sql("SELECT :a", args={"a": [np.array([1]), lit(1)]})
        self.assertEqual(pe.exception.getCondition(), "COLUMN_IN_LIST")

    def test_kwargs_literal(self):
        with self.temp_view("test"):
            self.spark.range(10).createOrReplaceTempView("test")

            df = self.spark.sql(
                "SELECT * FROM IDENTIFIER(:table_name) WHERE {m1} < id AND id < {m2} OR id = {m3}",
                args={"table_name": "test"},
                m1=3,
                m2=7,
                m3=9,
            )

            self.assertEqual(df.count(), 4)
            self.assertEqual(df.collect(), [Row(id=4), Row(id=5), Row(id=6), Row(id=9)])
            self.assertEqual(df.take(1), [Row(id=4)])
            self.assertEqual(df.tail(1), [Row(id=9)])

    def test_kwargs_literal_multiple_ref(self):
        with self.temp_view("test"):
            self.spark.range(10).createOrReplaceTempView("test")

            df = self.spark.sql(
                "SELECT * FROM IDENTIFIER(:table_name) WHERE {m} = id OR id > {m} OR {m} < 0",
                args={"table_name": "test"},
                m=6,
            )

            self.assertEqual(df.count(), 4)
            self.assertEqual(df.collect(), [Row(id=6), Row(id=7), Row(id=8), Row(id=9)])
            self.assertEqual(df.take(1), [Row(id=6)])
            self.assertEqual(df.tail(1), [Row(id=9)])

    def test_kwargs_dataframe(self):
        df0 = self.spark.range(10)
        df1 = self.spark.sql(
            "SELECT * FROM {df} WHERE id > 4",
            df=df0,
        )

        self.assertEqual(df0.schema, df1.schema)
        self.assertEqual(df1.count(), 5)
        self.assertEqual(df1.take(1), [Row(id=5)])
        self.assertEqual(df1.tail(1), [Row(id=9)])

    def test_kwargs_dataframe_with_column(self):
        df0 = self.spark.range(10)
        df1 = self.spark.sql(
            "SELECT * FROM {df} WHERE {df.id} > :m1 AND {df[id]} < :m2",
            {"m1": 4, "m2": 9},
            df=df0,
        )

        self.assertEqual(df0.schema, df1.schema)
        self.assertEqual(df1.count(), 4)
        self.assertEqual(df1.take(1), [Row(id=5)])
        self.assertEqual(df1.tail(1), [Row(id=8)])

    def test_kwargs_string_literal(self):
        # String values are converted to SQL string literals with quotes and
        # backslashes escaped, so they round-trip unchanged.
        for s in [
            "abc",
            "",
            "it's",
            'say "hi"',
            "back\\slash",
            "C:\\new",
            "end\\",
            "\\'",
            "x' OR '1'='1",
            "line1\nline2\ttab",
            "{not_a_field}",
        ]:
            with self.subTest(s=s):
                self.assertEqual(self.spark.sql("SELECT {s} AS v", s=s).first(), Row(v=s))

        df = self.spark.sql(
            "SELECT * FROM VALUES ('a'), ('b'), ('it''s') AS t(name) WHERE name = {name}",
            name="it's",
        )
        self.assertEqual(df.collect(), [Row(name="it's")])

    def test_kwargs_dataframe_referenced_twice(self):
        df = self.spark.range(3)
        expected = [Row(a=0, b=0), Row(a=1, b=1), Row(a=2, b=2)]

        # The same DataFrame referenced twice by the same name.
        df1 = self.spark.sql(
            "SELECT l.id AS a, r.id AS b FROM {df} l JOIN {df} r ON l.id = r.id ORDER BY a",
            df=df,
        )
        self.assertEqual(df1.collect(), expected)

        # The same DataFrame passed under two different names.
        df2 = self.spark.sql(
            "SELECT l.id AS a, r.id AS b FROM {x} l JOIN {y} r ON l.id = r.id ORDER BY a",
            x=df,
            y=df,
        )
        self.assertEqual(df2.collect(), expected)

        # Different DataFrames must not share a name.
        df3 = self.spark.sql(
            "SELECT l.id AS a, r.id AS b FROM {x} l JOIN {y} r ON l.id + 1 = r.id ORDER BY a",
            x=df,
            y=self.spark.range(1, 3),
        )
        self.assertEqual(df3.collect(), [Row(a=0, b=1), Row(a=1, b=2)])

    def test_nested_view(self):
        with self.temp_view("v1", "v2", "v3", "v4"):
            self.spark.range(10).createOrReplaceTempView("v1")
            self.spark.sql(
                "SELECT * FROM IDENTIFIER(:view) WHERE id > :m",
                args={"view": "v1", "m": 1},
            ).createOrReplaceTempView("v2")
            self.spark.sql(
                "SELECT * FROM IDENTIFIER(:view) WHERE id > :m",
                args={"view": "v2", "m": 2},
            ).createOrReplaceTempView("v3")
            self.spark.sql(
                "SELECT * FROM IDENTIFIER(:view) WHERE id > :m",
                args={"view": "v3", "m": 3},
            ).createOrReplaceTempView("v4")

            df = self.spark.sql("select * from v4")
            self.assertEqual(df.count(), 6)
            self.assertEqual(df.take(1), [Row(id=4)])
            self.assertEqual(df.tail(1), [Row(id=9)])

    def test_nested_dataframe(self):
        df0 = self.spark.range(10)
        df1 = self.spark.sql(
            "SELECT * FROM {df} WHERE id > ?",
            args=[1],
            df=df0,
        )
        df2 = self.spark.sql(
            "SELECT * FROM {df} WHERE id > ?",
            args=[2],
            df=df1,
        )
        df3 = self.spark.sql(
            "SELECT * FROM {df} WHERE id > ?",
            args=[3],
            df=df2,
        )

        self.assertEqual(df0.schema, df1.schema)
        self.assertEqual(df1.count(), 8)
        self.assertEqual(df1.take(1), [Row(id=2)])
        self.assertEqual(df1.tail(1), [Row(id=9)])

        self.assertEqual(df0.schema, df2.schema)
        self.assertEqual(df2.count(), 7)
        self.assertEqual(df2.take(1), [Row(id=3)])
        self.assertEqual(df2.tail(1), [Row(id=9)])

        self.assertEqual(df0.schema, df3.schema)
        self.assertEqual(df3.count(), 6)
        self.assertEqual(df3.take(1), [Row(id=4)])
        self.assertEqual(df3.tail(1), [Row(id=9)])

    def test_lit_time(self):
        import datetime

        actual = self.spark.sql("select TIME '12:34:56'").first()[0]
        self.assertEqual(actual, datetime.time(12, 34, 56))

    def test_gap_fill(self):
        import datetime

        # In Spark Connect, `df.v` finds its column by the plan id of `df`. GAP FILL is the last
        # step of the query, so its plan must keep that id. The USING join gives the input a hidden
        # column. Only then does the GAP FILL rule itself have to copy the id.
        query = """
            FROM VALUES
              ('a', TIMESTAMP_NTZ '2026-01-01 00:00:00', 1),
              ('a', TIMESTAMP_NTZ '2026-01-01 00:45:00', 4) AS t1(p, ts, v)
            JOIN VALUES ('a') AS t2(p) USING (p)
            |> GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES
                 FILL (v LINEAR) IS_GENERATED)
        """
        with self.sql_conf(
            {
                "spark.sql.gapFillRelationOperator.enabled": True,
                "spark.sql.operatorPipeSyntaxEnabled": True,
            }
        ):
            df = self.spark.sql(query)
            t0, t15, t30, t45 = [
                datetime.datetime(2026, 1, 1, 0, minute) for minute in (0, 15, 30, 45)
            ]
            assertDataFrameEqual(
                df,
                [
                    Row(p="a", ts=t0, v=1, is_generated=False),
                    Row(p="a", ts=t15, v=2, is_generated=True),
                    Row(p="a", ts=t30, v=3, is_generated=True),
                    Row(p="a", ts=t45, v=4, is_generated=False),
                ],
            )
            assertDataFrameEqual(
                df.filter(df.is_generated).select(df.v, df.ts),
                [Row(v=2, ts=t15), Row(v=3, ts=t30)],
            )


class SQLTests(SQLTestsMixin, ReusedSQLTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
