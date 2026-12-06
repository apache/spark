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
import datetime
import decimal
import unittest

from pyspark.errors import AnalysisException
from pyspark.sql import Row
from pyspark.sql import functions as sf
from pyspark.testing import assertDataFrameEqual
from pyspark.testing.sqlutils import ReusedSQLTestCase
from pyspark.testing.utils import (
    have_pandas,
    have_pyarrow,
    pandas_requirement_message,
    pyarrow_requirement_message,
)


class GroupTestsMixin:
    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    @unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
    def test_agg_func(self):
        data = [Row(key=1, value=10), Row(key=1, value=20), Row(key=1, value=30)]
        df = self.spark.createDataFrame(data)
        g = df.groupBy("key")
        assertDataFrameEqual(g.max("value"), [Row(**{"key": 1, "max(value)": 30})])
        assertDataFrameEqual(g.min("value"), [Row(**{"key": 1, "min(value)": 10})])
        assertDataFrameEqual(g.sum("value"), [Row(**{"key": 1, "sum(value)": 60})])
        assertDataFrameEqual(g.count(), [Row(key=1, count=3)])
        assertDataFrameEqual(g.mean("value"), [Row(**{"key": 1, "avg(value)": 20.0})])

        data = [
            Row(electronic="Smartphone", year=2018, sales=150000),
            Row(electronic="Tablet", year=2018, sales=120000),
            Row(electronic="Smartphone", year=2019, sales=180000),
            Row(electronic="Tablet", year=2019, sales=50000),
        ]

        df_pivot = self.spark.createDataFrame(data)
        assertDataFrameEqual(
            df_pivot.groupBy("year").pivot("electronic", ["Smartphone", "Tablet"]).sum("sales"),
            df_pivot.groupBy("year").pivot("electronic").sum("sales"),
        )

    def test_aggregator(self):
        df = self.df
        g = df.groupBy()
        self.assertEqual([99, 100], sorted(g.agg({"key": "max", "value": "count"}).collect()[0]))
        assertDataFrameEqual([Row(**{"AVG(key#0)": 49.5})], g.mean().collect())

        from pyspark.sql import functions

        self.assertEqual(
            (0, "99"), tuple(g.agg(functions.first(df.key), functions.last(df.value)).first())
        )
        self.assertTrue(95 < g.agg(functions.approx_count_distinct(df.key)).first()[0])
        # test deprecated countDistinct
        self.assertEqual(100, g.agg(functions.countDistinct(df.value)).first()[0])

    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    @unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
    def test_agg_dict_method_aliases(self):
        df = self.spark.createDataFrame([(1, 1.0), (1, 3.0), (2, 5.0)], "k int, v double")
        for method, name, value in [
            ("avg", "avg(v)", 3.0),
            ("average", "avg(v)", 3.0),
            ("mean", "avg(v)", 3.0),
            ("MEAN", "avg(v)", 3.0),
            ("stddev", "stddev(v)", 2.0),
            ("std", "stddev(v)", 2.0),
            ("count", "count(v)", 3),
            ("size", "count(v)", 3),
            ("max", "max(v)", 5.0),
        ]:
            with self.subTest(method=method):
                for result in [df.agg({"v": method}), df.groupBy().agg({"v": method})]:
                    self.assertEqual(result.columns, [name])
                    self.assertEqual(result.first()[0], value)

                result = df.groupBy("k").agg({"v": method})
                self.assertEqual(result.columns, ["k", name])

    def test_group_by_ordinal(self):
        spark = self.spark
        df = spark.createDataFrame(
            [
                (1, 1),
                (1, 2),
                (2, 1),
                (2, 2),
                (3, 1),
                (3, 2),
            ],
            ["a", "b"],
        )

        with self.temp_view("v"):
            df.createOrReplaceTempView("v")

            # basic case
            df1 = spark.sql("select a, sum(b) from v group by 1;")
            df2 = df.groupBy(1).agg(sf.sum("b"))
            assertDataFrameEqual(df1, df2)

            # constant case
            df1 = spark.sql("select 1, 2, sum(b) from v group by 1, 2;")
            df2 = df.select(sf.lit(1), sf.lit(2), "b").groupBy(1, 2).agg(sf.sum("b"))
            assertDataFrameEqual(df1, df2)

            # duplicate group by column
            df1 = spark.sql("select a, 1, sum(b) from v group by a, 1;")
            df2 = df.select("a", sf.lit(1), "b").groupBy("a", 2).agg(sf.sum("b"))
            assertDataFrameEqual(df1, df2)

            df1 = spark.sql("select a, 1, sum(b) from v group by 1, 2;")
            df2 = df.select("a", sf.lit(1), "b").groupBy(1, 2).agg(sf.sum("b"))
            assertDataFrameEqual(df1, df2)

            # group by a non-aggregate expression's ordinal
            df1 = spark.sql("select a, b + 2, count(2) from v group by a, 2;")
            df2 = df.select("a", df.b + 2).groupBy(1, 2).agg(sf.count(sf.lit(2)))
            assertDataFrameEqual(df1, df2)

            # negative cases: ordinal out of range
            with self.assertRaises(IndexError):
                df.groupBy(0).agg(sf.sum("b"))

            with self.assertRaises(IndexError):
                df.groupBy(-1).agg(sf.sum("b"))

            with self.assertRaises(IndexError):
                df.groupBy(3).agg(sf.sum("b"))

            with self.assertRaises(IndexError):
                df.groupBy(10).agg(sf.sum("b"))

    def test_numeric_agg_with_nest_type(self):
        df = self.spark.createDataFrame(
            [
                Row(a="a", b=Row(c=1)),
                Row(a="a", b=Row(c=2)),
                Row(a="a", b=Row(c=3)),
                Row(a="b", b=Row(c=4)),
                Row(a="b", b=Row(c=5)),
            ]
        )

        res = df.groupBy("a").max("b.c").sort("a").collect()
        # [Row(a='a', max(b.c AS c)=3), Row(a='b', max(b.c AS c)=5)]

        self.assertEqual([["a", 3], ["b", 5]], [list(r) for r in res])

    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    @unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
    def test_order_by_ordinal(self):
        spark = self.spark
        df = spark.createDataFrame(
            [
                (1, 1),
                (1, 2),
                (2, 1),
                (2, 2),
                (3, 1),
                (3, 2),
            ],
            ["a", "b"],
        )

        with self.temp_view("v"):
            df.createOrReplaceTempView("v")

            df1 = spark.sql("select * from v order by 1 desc;")
            df2 = df.orderBy(-1)
            assertDataFrameEqual(df1, df2)

            df1 = spark.sql("select * from v order by 1 desc, b desc;")
            df2 = df.orderBy(-1, df.b.desc())
            assertDataFrameEqual(df1, df2)

            df1 = spark.sql("select * from v order by 1 desc, 2 desc;")
            df2 = df.orderBy(-1, -2)
            assertDataFrameEqual(df1, df2)

            # groupby ordinal with orderby ordinal
            df1 = spark.sql("select a, 1, sum(b) from v group by 1, 2 order by 1;")
            df2 = df.select("a", sf.lit(1), "b").groupBy(1, 2).agg(sf.sum("b")).sort(1)
            assertDataFrameEqual(df1, df2)

            df1 = spark.sql("select a, 1, sum(b) from v group by 1, 2 order by 3, 1;")
            df2 = df.select("a", sf.lit(1), "b").groupBy(1, 2).agg(sf.sum("b")).sort(3, 1)
            assertDataFrameEqual(df1, df2)

            # negative cases: ordinal out of range
            with self.assertRaises(IndexError):
                df.sort(0)

            with self.assertRaises(IndexError):
                df.orderBy(3)

            with self.assertRaises(IndexError):
                df.orderBy(-3)

    def test_pivot_values_with_null_date_and_decimal(self):
        # SPARK-60279: pivot values can be None, date or Decimal
        df = self.spark.createDataFrame(
            [(1, "a", datetime.date(2020, 1, 1), 10), (2, None, datetime.date(2020, 1, 2), 20)],
            "k int, s string, d date, v int",
        ).withColumn("dec", sf.col("v").cast("decimal(10,1)"))

        values = [r.s for r in df.select("s").distinct().sort("s").collect()]
        res = df.groupBy("k").pivot("s", values).sum("v")
        self.assertEqual(res.columns, ["k", "null", "a"])
        assertDataFrameEqual(res, [Row(k=1, null=None, a=10), Row(k=2, null=20, a=None)])

        res = df.groupBy("k").pivot("d", [datetime.date(2020, 1, 1)]).sum("v")
        self.assertEqual(res.columns, ["k", "2020-01-01"])
        assertDataFrameEqual(res, [Row(1, 10), Row(2, None)])

        res = df.groupBy("k").pivot("dec", [decimal.Decimal("10.0")]).sum("v")
        self.assertEqual(res.columns, ["k", "10.0"])
        assertDataFrameEqual(res, [Row(1, 10), Row(2, None)])

    def test_pivot_exceed_max_values(self):
        with self.assertRaises(AnalysisException):
            self.spark.range(100001).groupBy(sf.lit(1)).pivot("id").count().show()


class GroupTests(GroupTestsMixin, ReusedSQLTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
