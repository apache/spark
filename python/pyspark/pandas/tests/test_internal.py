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

import numpy as np
import pandas as pd

from pyspark.pandas.internal import (
    SPARK_DEFAULT_INDEX_NAME,
    SPARK_INDEX_NAME_FORMAT,
    InternalField,
    InternalFrame,
)
from pyspark.pandas.utils import spark_column_equals
from pyspark.sql.types import (
    BooleanType,
    DayTimeIntervalType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.testing.pandasutils import PandasOnSparkTestCase


class InternalFrameTestsMixin:
    def test_from_pandas(self):
        pdf = pd.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})

        internal = InternalFrame.from_pandas(pdf)
        sdf = internal.spark_frame

        self.assert_eq(internal.index_spark_column_names, [SPARK_DEFAULT_INDEX_NAME])
        self.assert_eq(internal.index_names, [None])
        self.assert_eq(internal.column_labels, [("a",), ("b",)])
        self.assert_eq(internal.data_spark_column_names, ["a", "b"])
        self.assertTrue(spark_column_equals(internal.spark_column_for(("a",)), sdf["a"]))
        self.assertTrue(spark_column_equals(internal.spark_column_for(("b",)), sdf["b"]))

        self.assert_eq(internal.to_pandas_frame, pdf)

        # non-string column name
        pdf1 = pd.DataFrame({0: [1, 2, 3], 1: [4, 5, 6]})

        internal = InternalFrame.from_pandas(pdf1)
        sdf = internal.spark_frame

        self.assert_eq(internal.index_spark_column_names, [SPARK_DEFAULT_INDEX_NAME])
        self.assert_eq(internal.index_names, [None])
        self.assert_eq(internal.column_labels, [(0,), (1,)])
        self.assert_eq(internal.data_spark_column_names, ["0", "1"])
        self.assertTrue(spark_column_equals(internal.spark_column_for((0,)), sdf["0"]))
        self.assertTrue(spark_column_equals(internal.spark_column_for((1,)), sdf["1"]))

        self.assert_eq(internal.to_pandas_frame, pdf1)

        # categorical column
        pdf2 = pd.DataFrame({0: [1, 2, 3], 1: pd.Categorical([4, 5, 6])})
        internal = InternalFrame.from_pandas(pdf2)
        sdf = internal.spark_frame

        self.assert_eq(internal.index_spark_column_names, [SPARK_DEFAULT_INDEX_NAME])
        self.assert_eq(internal.index_names, [None])
        self.assert_eq(internal.column_labels, [(0,), (1,)])
        self.assert_eq(internal.data_spark_column_names, ["0", "1"])
        self.assertTrue(spark_column_equals(internal.spark_column_for((0,)), sdf["0"]))
        self.assertTrue(spark_column_equals(internal.spark_column_for((1,)), sdf["1"]))

        self.assert_eq(internal.to_pandas_frame, pdf2)

        # multi-index
        pdf.set_index("a", append=True, inplace=True)

        internal = InternalFrame.from_pandas(pdf)
        sdf = internal.spark_frame

        self.assert_eq(
            internal.index_spark_column_names,
            [SPARK_INDEX_NAME_FORMAT(0), SPARK_INDEX_NAME_FORMAT(1)],
        )
        self.assert_eq(internal.index_names, [None, ("a",)])
        self.assert_eq(internal.column_labels, [("b",)])
        self.assert_eq(internal.data_spark_column_names, ["b"])
        self.assertTrue(spark_column_equals(internal.spark_column_for(("b",)), sdf["b"]))

        self.assert_eq(internal.to_pandas_frame, pdf)

        # multi-index columns
        pdf.columns = pd.MultiIndex.from_tuples([("x", "b")])

        internal = InternalFrame.from_pandas(pdf)
        sdf = internal.spark_frame

        self.assert_eq(
            internal.index_spark_column_names,
            [SPARK_INDEX_NAME_FORMAT(0), SPARK_INDEX_NAME_FORMAT(1)],
        )
        self.assert_eq(internal.index_names, [None, ("a",)])
        self.assert_eq(internal.column_labels, [("x", "b")])
        self.assert_eq(internal.data_spark_column_names, ["(x, b)"])
        self.assertTrue(spark_column_equals(internal.spark_column_for(("x", "b")), sdf["(x, b)"]))

        self.assert_eq(internal.to_pandas_frame, pdf)

    def test_attach_distributed_column(self):
        sdf1 = self.spark.range(10)
        self.assert_eq(
            InternalFrame.attach_distributed_sequence_column(sdf1, "index").schema,
            StructType(
                [
                    StructField("index", LongType(), False),
                    StructField("id", LongType(), False),
                ]
            ),
        )

        # zero columns
        sdf2 = self.spark.range(10).select()
        self.assert_eq(
            InternalFrame.attach_distributed_sequence_column(sdf2, "index").schema,
            StructType([StructField("index", LongType(), False)]),
        )

        # empty dataframe, zero columns
        sdf3 = self.spark.range(10).where("id < 0").select()
        self.assert_eq(
            InternalFrame.attach_distributed_sequence_column(sdf3, "index").schema,
            StructType([StructField("index", LongType(), False)]),
        )

    def test_restore_index_object_dtype(self):
        def restore_index(pdf, dtypes, spark_types):
            names = list(pdf.columns)
            return InternalFrame.restore_index(
                pdf,
                index_columns=names,
                index_names=[(name,) for name in names],
                data_columns=[],
                column_labels=[],
                column_label_names=[None],
                fields=[
                    InternalField(dtype=dtype, struct_field=StructField(name, spark_type))
                    for name, dtype, spark_type in zip(names, dtypes, spark_types)
                ],
            ).index

        obj = np.dtype("O")
        timestamps = pd.to_datetime(["2020-01-01", None, "2020-01-03"])
        timedeltas = pd.to_timedelta(["1 day", None, "3 days"])

        # A single index with the object dtype stays an object Index, instead of being inferred
        # as a DatetimeIndex or TimedeltaIndex by pandas.
        for values, spark_type in [
            (timestamps, TimestampType()),
            (timedeltas, DayTimeIntervalType()),
        ]:
            index = restore_index(pd.DataFrame({"x": values}), [obj], [spark_type])
            self.assertEqual(type(index), pd.Index)
            self.assertEqual(index.dtype, obj)
            self.assertEqual(index.name, "x")
            self.assertEqual(index.isnull().tolist(), [False, True, False])

        index = restore_index(pd.DataFrame({"x": timestamps[:0]}), [obj], [TimestampType()])
        self.assertEqual(index.dtype, obj)
        self.assertEqual(len(index), 0)

        # Other single indexes are unaffected.
        index = restore_index(
            pd.DataFrame({"x": timestamps}), [np.dtype("datetime64[ns]")], [TimestampType()]
        )
        self.assertIsInstance(index, pd.DatetimeIndex)
        index = restore_index(
            pd.DataFrame({"x": timedeltas}), [np.dtype("timedelta64[ns]")], [DayTimeIntervalType()]
        )
        self.assertIsInstance(index, pd.TimedeltaIndex)
        index = restore_index(pd.DataFrame({"x": ["a", "b"]}), [obj], [StringType()])
        self.assertEqual(index.dtype, obj)
        # An object dtype over other Spark types keeps the dtype pandas infers, as before.
        for values, spark_type, expected in [
            ([1, 2], LongType(), np.dtype("int64")),
            ([1.5, 2.5], DoubleType(), np.dtype("float64")),
            ([True, False], BooleanType(), np.dtype("bool")),
        ]:
            index = restore_index(pd.DataFrame({"x": values}), [obj], [spark_type])
            self.assertEqual(index.dtype, expected)
        index = restore_index(
            pd.DataFrame({"x": np.array([1, 2], dtype="int32")}), [np.dtype("int32")], [LongType()]
        )
        self.assertEqual(index.dtype, np.dtype("int32"))

        # Multiple index columns make a MultiIndex, whose levels keep their own dtypes.
        index = restore_index(
            pd.DataFrame({"x": timestamps, "y": [1, 2, 3]}),
            [obj, np.dtype("int64")],
            [TimestampType(), LongType()],
        )
        self.assertIsInstance(index, pd.MultiIndex)
        self.assertIsInstance(index.levels[0], pd.DatetimeIndex)

    def test_from_pandas_object_datetime_like(self):
        # An object column of timestamps or timedeltas is stored as datetime64 or timedelta64,
        # so that the object dtype only comes from an explicit `astype(object)`.
        obj = np.dtype("O")
        timestamps = [pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-02")]
        timedeltas = [pd.Timedelta("1 day"), pd.Timedelta("2 days")]
        pdf = pd.DataFrame(
            {
                "ts": pd.Series(timestamps, dtype=obj),
                "td": pd.Series(timedeltas, dtype=obj),
                "date": pd.Series([datetime.date(2020, 1, 1)] * 2, dtype=obj),
                "int": pd.Series([1, 2], dtype=obj),
                "str": ["a", "b"],
            }
        )
        internal = InternalFrame.from_pandas(pdf)
        self.assertEqual(
            [field.dtype for field in internal.data_fields],
            [
                np.dtype("datetime64[ns]"),
                np.dtype("timedelta64[ns]"),
                obj,
                obj,
                obj,
            ],
        )
        self.assert_eq(internal.to_pandas_frame["ts"], pd.Series(timestamps, name="ts"))
        self.assert_eq(internal.to_pandas_frame["td"], pd.Series(timedeltas, name="td"))

        # The same holds for the index.
        internal = InternalFrame.from_pandas(pdf.set_index(pd.Index(timestamps, dtype=obj)))
        self.assertEqual(internal.index_fields[0].dtype, np.dtype("datetime64[ns]"))


class InternalFrameTests(InternalFrameTestsMixin, PandasOnSparkTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
