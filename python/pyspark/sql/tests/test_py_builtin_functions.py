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

from pyspark.errors import PySparkTypeError, PySparkValueError
from pyspark.sql import Column
from pyspark.sql import functions as sf
from pyspark.testing.sqlutils import ReusedSQLTestCase


class PyBuiltinFunctionsTestsMixin:
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        df = cls.spark.range(1).withColumnRenamed("id", "value")
        cls.columns = [("col", sf.col("value")), ("attribute", df.value), ("index", df["value"])]

    def assert_not_iterable(self, operation):
        with self.assertRaises(PySparkTypeError) as error:
            operation()
        self.check_error(
            exception=error.exception,
            errorClass="NOT_ITERABLE",
            messageParameters={"objectName": "Column"},
        )

    def test_bool(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                with self.assertRaises(PySparkValueError) as error:
                    bool(column)
                self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_iter(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: iter(column))

    def test_len(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                len(column)

    def test_list(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: list(column))

    def test_tuple(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: tuple(column))

    def test_set(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: set(column))

    def test_frozenset(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: frozenset(column))

    def test_dict(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                dict(column)

    def test_sorted(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: sorted(column))

    def test_reversed(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                reversed(column)

    def test_enumerate(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: enumerate(column))

    def test_zip(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: zip(column))

    def test_map(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: map(str, column))

    def test_filter(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: filter(None, column))

    def test_all(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: all(column))
                with self.assertRaises(PySparkValueError) as error:
                    all([column])
                self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_any(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: any(column))
                with self.assertRaises(PySparkValueError) as error:
                    any([column])
                self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_min(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: min(column))

    def test_max(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: max(column))

    def test_sum(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: sum(column))

    def test_int(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                int(column)

    def test_float(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                float(column)

    def test_complex(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                complex(column)

    def test_abs(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                abs(column)

    def test_round(self):
        for name, column in self.columns:
            with self.subTest(column=name), self.assertRaises(TypeError):
                round(column)

    def test_contains_operator(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                with self.assertRaises(PySparkValueError) as error:
                    1 in column
                self.check_error(
                    exception=error.exception,
                    errorClass="CANNOT_APPLY_IN_FOR_COLUMN",
                    messageParameters={},
                )
                self.assertIsInstance(column.contains("a"), Column)

    def test_comparison_expression(self):
        for name, column in self.columns:
            with self.subTest(column=name):
                self.assertIsInstance(column == 1, Column)


class PyBuiltinFunctionsTests(PyBuiltinFunctionsTestsMixin, ReusedSQLTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
