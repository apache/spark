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

from io import StringIO

from pyspark.errors import PySparkTypeError, PySparkValueError
from pyspark.sql import Column
from pyspark.sql import functions as sf
from pyspark.testing.sqlutils import ReusedSQLTestCase


class ColumnPyBuiltinFunctionsTestsMixin:
    def setUp(self):
        super().setUp()
        self.df = self.spark.range(3).withColumnRenamed("id", "value")
        self.columns = {"sf.col": sf.col("value"), "df.value": self.df.value}

    def assert_not_iterable(self, operation):
        with self.assertRaises(PySparkTypeError) as error:
            operation()
        self.check_error(
            exception=error.exception,
            errorClass="NOT_ITERABLE",
            messageParameters={"objectName": "Column"},
        )

    def test_iter(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: iter(column))

    def test_len(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    len(column)

    def test_list(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: list(column))

    def test_tuple(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: tuple(column))

    def test_slice(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIsInstance(column[slice(1, 3)], Column)

    def test_set(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: set(column))

    def test_frozenset(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: frozenset(column))

    def test_dict(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    dict(column)

    def test_sorted(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: sorted(column))

    def test_reversed(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    reversed(column)

    def test_enumerate(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: enumerate(column))

    def test_zip(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: zip(column))

    def test_map(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: map(str, column))

    def test_filter(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: filter(None, column))

    def test_all(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: all(column))
                with self.assertRaises(PySparkValueError) as error:
                    all([column])
                self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_any(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: any(column))
                with self.assertRaises(PySparkValueError) as error:
                    any([column])
                self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_min(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: min(column))

    def test_max(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: max(column))

    def test_sum(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assert_not_iterable(lambda: sum(column))

    def test_aiter(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    aiter(column)

    def test_anext(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    anext(column)

    def test_next(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    next(column)

    def test_contains_operator(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(PySparkValueError) as error:
                    1 in column
                self.check_error(
                    exception=error.exception,
                    errorClass="CANNOT_APPLY_IN_FOR_COLUMN",
                    messageParameters={},
                )
                self.assertIsInstance(column.contains("a"), Column)

    def test_bool(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(PySparkValueError) as error:
                    bool(column)
                self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_int(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    int(column)

    def test_float(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    float(column)

    def test_complex(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    complex(column)

    def test_abs(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    abs(column)

    def test_round(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    round(column)

    def test_pow(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIsInstance(pow(column, 2), Column)
                self.assertIsInstance(pow(2, column), Column)
                result = self.df.select(pow(column, 2), pow(2, column)).collect()
                self.assertEqual(
                    sorted(tuple(row) for row in result), [(0.0, 1.0), (1.0, 2.0), (4.0, 4.0)]
                )

    def test_divmod(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    divmod(column, 2)

    def test_bin(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    bin(column)

    def test_oct(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    oct(column)

    def test_hex(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    hex(column)

    def test_range(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    range(column)

    def test_str(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIn("value", str(column))

    def test_repr(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIn("value", repr(column))

    def test_print(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                output = StringIO()
                print(column, file=output)
                self.assertEqual(output.getvalue(), str(column) + "\n")

    def test_ascii(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIn("value", ascii(column))

    def test_format(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertEqual(format(column), str(column))

    def test_chr(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    chr(column)

    def test_ord(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    ord(column)

    def test_bytes(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    bytes(column)

    def test_bytearray(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    bytearray(column)

    def test_memoryview(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    memoryview(column)

    def test_comparison_expression(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIsInstance(column == 1, Column)
                result = self.df.select(column == 1).collect()
                self.assertEqual(sorted(row[0] for row in result), [False, False, True])

    def test_callable(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertFalse(callable(column))

    def test_dir(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIn("cast", dir(column))

    def test_getattr(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertIsInstance(getattr(column, "field"), Column)

    def test_hasattr(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertTrue(hasattr(column, "cast"))
                self.assertFalse(hasattr(column, "__missing_column_attribute__"))

    def test_hash(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                with self.assertRaises(TypeError):
                    hash(column)

    def test_isinstance(self):
        for name, column in self.columns.items():
            with self.subTest(column=name):
                self.assertTrue(isinstance(column, Column))


class ColumnPyBuiltinFunctionsTests(ColumnPyBuiltinFunctionsTestsMixin, ReusedSQLTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
