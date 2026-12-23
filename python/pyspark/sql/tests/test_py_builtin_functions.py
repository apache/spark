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
from pyspark.testing.utils import PySparkErrorTestUtils, ReusedPySparkTestCase


class PyBuiltinFunctionsTestsMixin:
    def setUp(self):
        super().setUp()
        self.column = sf.col("value")

    def assert_not_iterable(self, operation):
        with self.assertRaises(PySparkTypeError) as error:
            operation()
        self.check_error(
            exception=error.exception,
            errorClass="NOT_ITERABLE",
            messageParameters={"objectName": "Column"},
        )

    def test_bool(self):
        with self.assertRaises(PySparkValueError) as error:
            bool(self.column)
        self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_iter(self):
        self.assert_not_iterable(lambda: iter(self.column))

    def test_len(self):
        with self.assertRaises(TypeError):
            len(self.column)

    def test_list(self):
        self.assert_not_iterable(lambda: list(self.column))

    def test_tuple(self):
        self.assert_not_iterable(lambda: tuple(self.column))

    def test_set(self):
        self.assert_not_iterable(lambda: set(self.column))

    def test_frozenset(self):
        self.assert_not_iterable(lambda: frozenset(self.column))

    def test_dict(self):
        with self.assertRaises(TypeError):
            dict(self.column)

    def test_sorted(self):
        self.assert_not_iterable(lambda: sorted(self.column))

    def test_reversed(self):
        with self.assertRaises(TypeError):
            reversed(self.column)

    def test_enumerate(self):
        self.assert_not_iterable(lambda: enumerate(self.column))

    def test_zip(self):
        self.assert_not_iterable(lambda: zip(self.column))

    def test_map(self):
        self.assert_not_iterable(lambda: map(str, self.column))

    def test_filter(self):
        self.assert_not_iterable(lambda: filter(None, self.column))

    def test_all(self):
        self.assert_not_iterable(lambda: all(self.column))
        with self.assertRaises(PySparkValueError) as error:
            all([self.column])
        self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_any(self):
        self.assert_not_iterable(lambda: any(self.column))
        with self.assertRaises(PySparkValueError) as error:
            any([self.column])
        self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

    def test_min(self):
        self.assert_not_iterable(lambda: min(self.column))

    def test_max(self):
        self.assert_not_iterable(lambda: max(self.column))

    def test_sum(self):
        self.assert_not_iterable(lambda: sum(self.column))

    def test_int(self):
        with self.assertRaises(TypeError):
            int(self.column)

    def test_float(self):
        with self.assertRaises(TypeError):
            float(self.column)

    def test_complex(self):
        with self.assertRaises(TypeError):
            complex(self.column)

    def test_abs(self):
        with self.assertRaises(TypeError):
            abs(self.column)

    def test_round(self):
        with self.assertRaises(TypeError):
            round(self.column)

    def test_contains_operator(self):
        with self.assertRaises(PySparkValueError) as error:
            1 in self.column
        self.check_error(
            exception=error.exception,
            errorClass="CANNOT_APPLY_IN_FOR_COLUMN",
            messageParameters={},
        )
        self.assertIsInstance(self.column.contains("a"), Column)

    def test_comparison_expression(self):
        self.assertIsInstance(self.column == 1, Column)


class PyBuiltinFunctionsTests(
    PyBuiltinFunctionsTestsMixin, ReusedPySparkTestCase, PySparkErrorTestUtils
):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
