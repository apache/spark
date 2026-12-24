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

import pandas as pd

from pyspark import pandas as ps
from pyspark.errors import PySparkException
from pyspark.pandas.internal import (
    SPARK_DEFAULT_INDEX_NAME,
    SPARK_INDEX_NAME_FORMAT,
    InternalFrame,
)
from pyspark.pandas.utils import spark_column_equals
from pyspark.sql.types import FileRef, FileType, LongType, StructField, StructType
from pyspark.testing.pandasutils import PandasOnSparkTestCase


class FileRefPreparationTests(unittest.TestCase):
    def test_prepare_file_ref_column(self):
        ref = FileRef("file:///example.pdf", 2, 4, "application/pdf", "etag")
        for missing in (None, float("nan"), pd.NaT, pd.NA):
            with self.subTest(missing=missing):
                pdf = pd.DataFrame({"file": [missing, ref]})
                prepared, _, _, _, fields = InternalFrame.prepare_pandas_frame(pdf)
                self.assertEqual(fields[0].spark_type, FileType())
                self.assertEqual(prepared["file"].tolist(), [None, ref])


class InternalFrameTestsMixin:
    def test_file_ref_round_trip(self):
        ref = FileRef("file:///example.pdf", 2, 4, "application/pdf", "etag")
        pdf = pd.DataFrame({"file": [None, ref]})
        for arrow_enabled in ("true", "false"):
            with (
                self.subTest(arrow_enabled=arrow_enabled),
                self.sql_conf(
                    {
                        "spark.sql.fileType.enabled": "true",
                        "spark.sql.execution.arrow.pyspark.enabled": arrow_enabled,
                        "spark.sql.execution.arrow.pyspark.fallback.enabled": "false",
                    }
                ),
            ):
                internal = InternalFrame.from_pandas(pdf)
                self.assertEqual(internal.data_fields[0].spark_type, FileType())
                self.assert_eq(internal.to_pandas_frame, pdf)

    def test_file_ref_pandas_api(self):
        ref = FileRef("file:///example.pdf", 2, 4, "application/pdf", "etag")
        schema = StructType([StructField("file", FileType.external())])
        with self.sql_conf({"spark.sql.fileType.enabled": "true"}):
            psdf = self.spark.createDataFrame([(ref,), (None,)], schema).pandas_api()
            self.assert_eq(psdf.to_pandas(), pd.DataFrame({"file": [ref, None]}))

            col = psdf["file"]
            for name, operation, condition in (
                ("sort", col.sort_values, "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE"),
                ("equality", lambda: col == col, "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE"),
                ("value_counts", col.value_counts, "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE"),
            ):
                with self.subTest(operation=name):
                    with self.assertRaises(PySparkException) as error:
                        operation().to_pandas()
                    self.assertEqual(error.exception.getCondition(), condition)

            with self.assertRaisesRegex(TypeError, "astype can not be applied to files"):
                col.astype(str)

    def test_file_ref_from_pandas_with_feature_disabled(self):
        pdf = pd.DataFrame({"file": [FileRef("file:///example.pdf")]})
        with self.sql_conf({"spark.sql.fileType.enabled": "false"}):
            with self.assertRaises(PySparkException) as error:
                ps.from_pandas(pdf)
            self.assertEqual(error.exception.getCondition(), "UNSUPPORTED_FILE_TYPE")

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


class InternalFrameTests(InternalFrameTestsMixin, PandasOnSparkTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
