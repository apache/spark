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

from pyspark.loose_version import LooseVersion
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

    def test_restore_index_object_cast(self):
        def restore_index(pdf, dtypes, spark_types, is_object_cast=False):
            names = list(pdf.columns)
            return InternalFrame.restore_index(
                pdf,
                index_columns=names,
                index_names=[(name,) for name in names],
                data_columns=[],
                column_labels=[],
                column_label_names=[None],
                fields=[
                    InternalField(
                        dtype=dtype,
                        struct_field=StructField(name, spark_type),
                        is_object_cast=is_object_cast,
                    )
                    for name, dtype, spark_type in zip(names, dtypes, spark_types)
                ],
            ).index

        obj = np.dtype("O")
        is_pandas_3 = LooseVersion(pd.__version__) >= LooseVersion("3.0.0")
        timestamps = pd.to_datetime(["2020-01-01", None, "2020-01-03"])
        timedeltas = pd.to_timedelta(["1 day", None, "3 days"])

        for values, spark_type, index_type in [
            (timestamps, TimestampType(), pd.DatetimeIndex),
            (timedeltas, DayTimeIntervalType(), pd.TimedeltaIndex),
        ]:
            # A field cast by `astype(object)` stays an object Index, instead of being inferred
            # as a DatetimeIndex or TimedeltaIndex by pandas.
            index = restore_index(pd.DataFrame({"x": values}), [obj], [spark_type], True)
            self.assertEqual(type(index), pd.Index)
            self.assertEqual(index.dtype, obj)
            self.assertEqual(index.name, "x")
            self.assertEqual(index.isnull().tolist(), [False, True, False])
            index = restore_index(pd.DataFrame({"x": values[:0]}), [obj], [spark_type], True)
            self.assertEqual(index.dtype, obj)
            self.assertEqual(len(index), 0)

            # Any other object field, e.g. from an object column in pandas, is inferred by
            # pandas as before. pandas 3 does not infer it and keeps the object Index.
            index = restore_index(pd.DataFrame({"x": values}), [obj], [spark_type])
            if is_pandas_3:
                self.assertEqual(type(index), pd.Index)
                self.assertEqual(index.dtype, obj)
            else:
                self.assertIsInstance(index, index_type)
            index = restore_index(pd.DataFrame({"x": values}), [values.dtype], [spark_type])
            self.assertIsInstance(index, index_type)

        for values, spark_type, expected in [
            (["a", "b"], StringType(), obj),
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
        if is_pandas_3:
            self.assertEqual(index.levels[0].dtype, obj)
        else:
            self.assertIsInstance(index.levels[0], pd.DatetimeIndex)

    def test_internal_field_object_cast(self):
        field = InternalField(
            dtype=np.dtype("O"),
            struct_field=StructField("x", TimestampType()),
            is_object_cast=True,
        )
        self.assertTrue(field.is_object_cast)
        self.assertFalse(
            InternalField(np.dtype("O"), StructField("x", TimestampType())).is_object_cast
        )

        # The flag is kept while the dtype stays the same, and it does not affect equality.
        self.assertTrue(field.copy(name="y").is_object_cast)
        self.assertFalse(field.copy(dtype=np.dtype("datetime64[ns]")).is_object_cast)
        self.assertFalse(field.copy(is_object_cast=False).is_object_cast)
        self.assertEqual(field, field.copy(is_object_cast=False))

        # The dtype is inferred again from the Spark type when the flag is dropped.
        reinferred = field.without_object_cast()
        self.assertFalse(reinferred.is_object_cast)
        self.assertEqual(reinferred.dtype, pd.to_datetime(["2020-01-01"]).dtype)
        plain = InternalField(np.dtype("O"), StructField("x", TimestampType()))
        self.assertIs(plain.without_object_cast(), plain)

    def test_from_pandas_object_datetime_like(self):
        # An object column of timestamps or timedeltas keeps the object dtype at ingestion, and
        # pandas infers datetime64 or timedelta64 again in to_pandas() (not with pandas 3, which
        # keeps object). This is the existing behavior, which `astype(object)` must not change.
        obj = np.dtype("O")
        is_pandas_3 = LooseVersion(pd.__version__) >= LooseVersion("3.0.0")
        expected_dtype = obj if is_pandas_3 else None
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
        self.assertEqual([field.dtype for field in internal.data_fields], list(pdf.dtypes))
        self.assertFalse(any(field.is_object_cast for field in internal.data_fields))
        self.assert_eq(
            internal.to_pandas_frame["ts"], pd.Series(timestamps, name="ts", dtype=expected_dtype)
        )
        self.assert_eq(
            internal.to_pandas_frame["td"], pd.Series(timedeltas, name="td", dtype=expected_dtype)
        )

        internal = InternalFrame.from_pandas(pdf.set_index(pd.Index(timestamps, dtype=obj)))
        self.assertFalse(internal.index_fields[0].is_object_cast)


class InternalFrameTests(InternalFrameTestsMixin, PandasOnSparkTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
