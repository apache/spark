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
from pyspark.testing.utils import PySparkErrorTestUtils, ReusedPySparkTestCase


class ColumnPyBuiltinFunctionsTestsMixin:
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

    def test_iter(self):
        self.assert_not_iterable(lambda: iter(self.column))

    def test_len(self):
        with self.assertRaises(TypeError):
            len(self.column)

    def test_list(self):
        self.assert_not_iterable(lambda: list(self.column))

    def test_tuple(self):
        self.assert_not_iterable(lambda: tuple(self.column))

    def test_slice(self):
        self.assertIsInstance(self.column[slice(1, 3)], Column)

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

    def test_aiter(self):
        with self.assertRaises(TypeError):
            aiter(self.column)

    def test_anext(self):
        with self.assertRaises(TypeError):
            anext(self.column)

    def test_next(self):
        with self.assertRaises(TypeError):
            next(self.column)

    def test_contains_operator(self):
        with self.assertRaises(PySparkValueError) as error:
            1 in self.column
        self.check_error(
            exception=error.exception,
            errorClass="CANNOT_APPLY_IN_FOR_COLUMN",
            messageParameters={},
        )
        self.assertIsInstance(self.column.contains("a"), Column)

    def test_bool(self):
        with self.assertRaises(PySparkValueError) as error:
            bool(self.column)
        self.assertEqual(error.exception.getCondition(), "CANNOT_CONVERT_COLUMN_INTO_BOOL")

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

    def test_pow(self):
        self.assertIsInstance(pow(self.column, 2), Column)
        self.assertIsInstance(pow(2, self.column), Column)

    def test_divmod(self):
        with self.assertRaises(TypeError):
            divmod(self.column, 2)

    def test_bin(self):
        with self.assertRaises(TypeError):
            bin(self.column)

    def test_oct(self):
        with self.assertRaises(TypeError):
            oct(self.column)

    def test_hex(self):
        with self.assertRaises(TypeError):
            hex(self.column)

    def test_range(self):
        with self.assertRaises(TypeError):
            range(self.column)

    def test_str(self):
        self.assertIn("value", str(self.column))

    def test_repr(self):
        self.assertIn("value", repr(self.column))

    def test_print(self):
        output = StringIO()
        print(self.column, file=output)
        self.assertEqual(output.getvalue(), str(self.column) + "\n")

    def test_ascii(self):
        self.assertIn("value", ascii(self.column))

    def test_format(self):
        self.assertEqual(format(self.column), str(self.column))

    def test_chr(self):
        with self.assertRaises(TypeError):
            chr(self.column)

    def test_ord(self):
        with self.assertRaises(TypeError):
            ord(self.column)

    def test_bytes(self):
        with self.assertRaises(TypeError):
            bytes(self.column)

    def test_bytearray(self):
        with self.assertRaises(TypeError):
            bytearray(self.column)

    def test_memoryview(self):
        with self.assertRaises(TypeError):
            memoryview(self.column)

    def test_comparison_expression(self):
        self.assertIsInstance(self.column == 1, Column)

    def test_callable(self):
        self.assertFalse(callable(self.column))

    def test_dir(self):
        self.assertIn("cast", dir(self.column))

    def test_getattr(self):
        self.assertIsInstance(getattr(self.column, "field"), Column)

    def test_hasattr(self):
        self.assertTrue(hasattr(self.column, "cast"))
        self.assertFalse(hasattr(self.column, "__missing_column_attribute__"))

    def test_hash(self):
        with self.assertRaises(TypeError):
            hash(self.column)

    def test_isinstance(self):
        self.assertTrue(isinstance(self.column, Column))


class ColumnPyBuiltinFunctionsTests(
    ColumnPyBuiltinFunctionsTestsMixin, ReusedPySparkTestCase, PySparkErrorTestUtils
):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
