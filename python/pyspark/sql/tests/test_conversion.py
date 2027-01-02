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
import itertools
import unittest
import unittest.mock
from zoneinfo import ZoneInfo

from pyspark.errors import PySparkRuntimeError, PySparkTypeError, PySparkValueError
from pyspark.sql.conversion import (
    ArrowArrayConversion,
    ArrowBatchTransformer,
    ArrowTableToRowsConversion,
    ArrowToPandasConversion,
    LocalDataToArrowConversion,
    PandasToArrowConversion,
)
from pyspark.sql.pandas.types import to_arrow_type
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    DecimalType,
    DoubleType,
    Geography,
    GeographyType,
    Geometry,
    GeometryType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    Row,
    SqlObjectType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
    UserDefinedType,
    VariantType,
    VariantVal,
)
from pyspark.testing.objects import ExamplePoint, ExamplePointUDT, PythonOnlyPoint, PythonOnlyUDT
from pyspark.testing.utils import (
    have_pandas,
    have_pyarrow,
    pandas_requirement_message,
    pyarrow_requirement_message,
)


class ScoreUDT(UserDefinedType):
    @classmethod
    def sqlType(cls):
        return IntegerType()

    def serialize(self, obj):
        return obj.score

    def deserialize(self, datum):
        return Score(datum)


class Score:
    __UDT__ = ScoreUDT()

    def __init__(self, score):
        self.score = score

    def __eq__(self, other):
        return self.score == other.score


# SPARK-63498: UDTs that differ in how they are stored.
class ObjectUDT(UserDefinedType):
    """A UDT of dicts, stored as an OBJECT."""

    @classmethod
    def sqlType(cls):
        return SqlObjectType([StructField("x", IntegerType()), StructField("s", StringType())])

    def serialize(self, obj):
        return (obj["x"], obj["s"])


class ChainedVectorUDT(UserDefinedType):
    """A UDT stored as a VectorUDT."""

    @classmethod
    def sqlType(cls):
        from pyspark.ml.linalg import VectorUDT

        return VectorUDT()

    def serialize(self, obj):
        return obj.vector


class EmptyUDT(UserDefinedType):
    """A UDT stored as a struct without fields."""

    @classmethod
    def sqlType(cls):
        return StructType([])

    def serialize(self, obj):
        return ()


class NoneUDT(EmptyUDT):
    """A UDT whose ``serialize`` returns None."""

    @classmethod
    def sqlType(cls):
        return StructType([StructField("x", IntegerType())])

    def serialize(self, obj):
        return None


class Moment:
    """The value of the timestamp-backed UDTs, which holds the deserialized SQL value."""

    def __init__(self, value):
        self.value = value


class MomentUDT(UserDefinedType):
    @classmethod
    def sqlType(cls):
        return TimestampType()

    def serialize(self, obj):
        return obj.value

    def deserialize(self, datum):
        return Moment(datum)


class MomentArrayUDT(MomentUDT):
    @classmethod
    def sqlType(cls):
        return ArrayType(TimestampType())


class MomentStructUDT(MomentUDT):
    @classmethod
    def sqlType(cls):
        return StructType([StructField("ts", TimestampType())])


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
class ArrowBatchTransformerTests(unittest.TestCase):
    def test_flatten_struct_basic(self):
        """Test flattening a struct column into separate columns."""
        import pyarrow as pa

        struct_array = pa.StructArray.from_arrays(
            [pa.array([1, 2, 3]), pa.array(["a", "b", "c"])],
            names=["x", "y"],
        )
        batch = pa.RecordBatch.from_arrays([struct_array], ["_0"])

        flattened = ArrowBatchTransformer.flatten_struct(batch)

        self.assertEqual(flattened.num_columns, 2)
        self.assertEqual(flattened.column(0).to_pylist(), [1, 2, 3])
        self.assertEqual(flattened.column(1).to_pylist(), ["a", "b", "c"])
        self.assertEqual(flattened.schema.names, ["x", "y"])

    def test_flatten_struct_empty_batch(self):
        """Test flattening an empty batch."""
        import pyarrow as pa

        struct_type = pa.struct([("x", pa.int64()), ("y", pa.string())])
        struct_array = pa.array([], type=struct_type)
        batch = pa.RecordBatch.from_arrays([struct_array], ["_0"])

        flattened = ArrowBatchTransformer.flatten_struct(batch)

        self.assertEqual(flattened.num_rows, 0)
        self.assertEqual(flattened.num_columns, 2)

    def test_select_columns(self):
        """Test selecting columns reads the batch's column and name lists only once."""
        import pyarrow as pa

        num_columns = 3
        batch = pa.RecordBatch.from_arrays(
            [pa.array([i]) for i in range(num_columns)], [f"c{i}" for i in range(num_columns)]
        )
        # pyarrow classes are immutable, so count property reads through a stand-in batch.
        # Each read builds a new list of all columns, which is quadratic if done per column.
        schema = unittest.mock.Mock()
        type(schema).names = names = unittest.mock.PropertyMock(return_value=batch.schema.names)
        counted = unittest.mock.Mock(schema=schema)
        type(counted).columns = columns = unittest.mock.PropertyMock(return_value=batch.columns)

        indices = list(range(num_columns - 1, 0, -1))
        selected = ArrowBatchTransformer.select_columns(counted, indices)

        self.assertEqual(selected.schema.names, [f"c{i}" for i in indices])
        self.assertEqual([c.to_pylist() for c in selected.columns], [[i] for i in indices])
        self.assertEqual(columns.call_count, 1)
        self.assertEqual(names.call_count, 1)

    def test_concat_batches(self):
        import pyarrow as pa

        schema = pa.schema([("x", pa.int64())])
        batches = [
            pa.RecordBatch.from_pylist([{"x": 1}, {"x": 2}], schema=schema),
            pa.RecordBatch.from_pylist([{"x": 3}], schema=schema),
        ]
        for kwargs in ({}, {"schema": schema}):
            result = ArrowBatchTransformer.concat_batches(iter(batches), **kwargs)
            self.assertEqual(result.column(0).to_pylist(), [1, 2, 3])
            result = ArrowBatchTransformer.concat_batches(iter(batches[:1]), **kwargs)
            self.assertIs(result, batches[0])
        other = pa.RecordBatch.from_pylist([{"y": 1}])
        with self.assertRaises(pa.ArrowInvalid):
            ArrowBatchTransformer.concat_batches(iter([batches[0], other]), schema)

    def test_concat_batches_drops_zero_row_batches(self):
        import pyarrow as pa

        schema = pa.schema([("x", pa.int64())])
        batch = pa.RecordBatch.from_pylist([{"x": 1}], schema=schema)
        empty = pa.RecordBatch.from_pylist([], schema=schema)
        untyped_empty = pa.RecordBatch.from_pylist([])
        for kwargs in ({}, {"schema": schema}):
            result = ArrowBatchTransformer.concat_batches(
                iter([empty, batch, untyped_empty]), **kwargs
            )
            self.assertIs(result, batch)
        for batches in ([], [empty, untyped_empty]):
            result = ArrowBatchTransformer.concat_batches(iter(batches), schema)
            self.assertEqual((result.num_rows, result.schema), (0, schema))
            with self.assertRaisesRegex(PySparkValueError, "needs a schema"):
                ArrowBatchTransformer.concat_batches(iter(batches))

    def test_wrap_struct_basic(self):
        """Test wrapping columns into a struct."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays(
            [pa.array([1, 2, 3]), pa.array(["a", "b", "c"])],
            names=["x", "y"],
        )

        wrapped = ArrowBatchTransformer.wrap_struct(batch)

        self.assertEqual(wrapped.num_columns, 1)
        self.assertEqual(wrapped.schema.names, ["_0"])

        struct_col = wrapped.column(0)
        self.assertEqual(len(struct_col), 3)
        self.assertEqual(struct_col.field(0).to_pylist(), [1, 2, 3])
        self.assertEqual(struct_col.field(1).to_pylist(), ["a", "b", "c"])

    def test_wrap_struct_empty_columns(self):
        """Test wrapping a batch with no columns."""
        import pyarrow as pa

        schema = pa.schema([])
        batch = pa.RecordBatch.from_arrays([], schema=schema)

        wrapped = ArrowBatchTransformer.wrap_struct(batch)

        self.assertEqual(wrapped.num_columns, 1)
        self.assertEqual(wrapped.num_rows, 0)

    def test_wrap_struct_empty_batch(self):
        """Test wrapping an empty batch with schema."""
        import pyarrow as pa

        schema = pa.schema([("x", pa.int64()), ("y", pa.string())])
        batch = pa.RecordBatch.from_arrays(
            [pa.array([], type=pa.int64()), pa.array([], type=pa.string())],
            schema=schema,
        )

        wrapped = ArrowBatchTransformer.wrap_struct(batch)

        self.assertEqual(wrapped.num_rows, 0)
        self.assertEqual(wrapped.num_columns, 1)

    def test_enforce_schema_nested_cast(self):
        """Nested struct and list types are cast recursively by Arrow."""
        import pyarrow as pa

        inner = pa.struct([("a", pa.int32()), ("b", pa.float32())])
        batch = pa.RecordBatch.from_arrays(
            [
                pa.array([{"a": 1, "b": 2.0}], type=inner),
                pa.array([[1, 2]], type=pa.list_(pa.int32())),
            ],
            names=["s", "l"],
        )
        target = pa.schema(
            [
                ("s", pa.struct([("a", pa.int64()), ("b", pa.float64())])),
                ("l", pa.list_(pa.int64())),
            ]
        )
        result = ArrowBatchTransformer.enforce_schema(batch, target)
        self.assertEqual(result.schema, target)

    def test_enforce_schema_arrow_cast_false(self):
        """arrow_cast=False raises on type mismatch instead of casting."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([1], type=pa.int32())], names=["x"])
        target = pa.schema([("x", pa.int64())])
        with self.assertRaises(PySparkRuntimeError) as cm:
            ArrowBatchTransformer.enforce_schema(batch, target, arrow_cast=False)
        self.assertEqual(cm.exception.getCondition(), "RESULT_COLUMN_TYPES_MISMATCH")

    def test_enforce_schema_safecheck(self):
        """safecheck=True rejects overflow; safecheck=False allows it."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([999], type=pa.int64())], names=["x"])
        target = pa.schema([("x", pa.int8())])
        with self.assertRaises(PySparkRuntimeError) as cm:
            ArrowBatchTransformer.enforce_schema(batch, target, safecheck=True)
        self.assertEqual(cm.exception.getCondition(), "RESULT_COLUMN_TYPES_MISMATCH")
        result = ArrowBatchTransformer.enforce_schema(batch, target, safecheck=False)
        self.assertEqual(result.schema, target)

    def test_enforce_schema_missing_column(self):
        """Missing column raises RESULT_COLUMN_NAMES_MISMATCH."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([1])], names=["a"])
        with self.assertRaises(PySparkRuntimeError) as cm:
            ArrowBatchTransformer.enforce_schema(batch, pa.schema([("missing", pa.int64())]))
        self.assertEqual(cm.exception.getCondition(), "RESULT_COLUMN_NAMES_MISMATCH")

    def test_enforce_schema_extra_column(self):
        """Extra column raises RESULT_COLUMN_NAMES_MISMATCH with the extra name listed."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([1]), pa.array([2])], names=["a", "b"])
        with self.assertRaises(PySparkRuntimeError) as cm:
            ArrowBatchTransformer.enforce_schema(batch, pa.schema([("a", pa.int64())]))
        self.assertEqual(cm.exception.getCondition(), "RESULT_COLUMN_NAMES_MISMATCH")
        self.assertIn("b", str(cm.exception))

    def test_enforce_schema_reorder_by_name(self):
        """reorder_by_name=True reorders input columns to match target schema order."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array(["x"]), pa.array([1])], names=["b", "a"])
        target = pa.schema([("a", pa.int64()), ("b", pa.string())])
        result = ArrowBatchTransformer.enforce_schema(batch, target)
        self.assertEqual(result.schema.names, ["a", "b"])
        self.assertEqual(result.column(0).to_pylist(), [1])
        self.assertEqual(result.column(1).to_pylist(), ["x"])

    def test_enforce_schema_positional(self):
        """reorder_by_name=False matches columns by index, preserving input names."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([1]), pa.array(["x"])], names=["foo", "bar"])
        target = pa.schema([("a", pa.int64()), ("b", pa.string())])
        result = ArrowBatchTransformer.enforce_schema(batch, target, reorder_by_name=False)
        # Input column names are preserved
        self.assertEqual(result.schema.names, ["foo", "bar"])
        self.assertEqual(result.column(0).to_pylist(), [1])
        self.assertEqual(result.column(1).to_pylist(), ["x"])

    def test_enforce_schema_positional_count_mismatch(self):
        """reorder_by_name=False with wrong column count raises RESULT_COLUMN_SCHEMA_MISMATCH."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([1])], names=["a"])
        target = pa.schema([("x", pa.int64()), ("y", pa.int64())])
        with self.assertRaises(PySparkRuntimeError) as cm:
            ArrowBatchTransformer.enforce_schema(batch, target, reorder_by_name=False)
        self.assertEqual(cm.exception.getCondition(), "RESULT_COLUMN_SCHEMA_MISMATCH")

    def test_enforce_schema_table_input(self):
        """enforce_schema accepts pa.Table and returns pa.Table."""
        import pyarrow as pa

        table = pa.table({"x": pa.array([1], type=pa.int32())})
        target = pa.schema([("x", pa.int64())])
        result = ArrowBatchTransformer.enforce_schema(table, target)
        self.assertIsInstance(result, pa.Table)
        self.assertEqual(result.schema, target)

    def test_resize_batches_splits_large_batch(self):
        """A large batch is split into ceil(nbytes/max_bytes) row-balanced pieces."""
        import pyarrow as pa

        # 100 int64 values -> 800 bytes; max_bytes=100 -> ceil(800/100) = 8 slices.
        batch = pa.RecordBatch.from_arrays([pa.array(range(100))], ["x"])
        max_bytes = 100

        slices = list(ArrowBatchTransformer.resize_batches(iter([batch]), max_bytes))

        self.assertEqual(len(slices), 8)
        # Slices are row-balanced (counts differ by at most one).
        row_counts = [s.num_rows for s in slices]
        self.assertLessEqual(max(row_counts) - min(row_counts), 1)
        # Rows are preserved in order across the slices.
        rejoined = [v for s in slices for v in s.column(0).to_pylist()]
        self.assertEqual(rejoined, list(range(100)))

    def test_resize_batches_keeps_small_batch(self):
        """A batch already within max_bytes passes through unchanged."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([1, 2, 3])], ["x"])

        slices = list(ArrowBatchTransformer.resize_batches(iter([batch]), 10_000))

        self.assertEqual(len(slices), 1)
        self.assertEqual(slices[0].column(0).to_pylist(), [1, 2, 3])

    def test_resize_batches_empty_batch(self):
        """A zero-row batch passes through unchanged."""
        import pyarrow as pa

        batch = pa.RecordBatch.from_arrays([pa.array([], type=pa.int64())], ["x"])

        slices = list(ArrowBatchTransformer.resize_batches(iter([batch]), 100))

        self.assertEqual(len(slices), 1)
        self.assertEqual(slices[0].num_rows, 0)

    def test_resize_batches_row_larger_than_cap(self):
        """Rows individually larger than the cap yield one-row slices, never empty ones."""
        import pyarrow as pa

        # 3 rows of ~1 KB each; max_bytes=1 forces num_slices == num_rows.
        batch = pa.RecordBatch.from_arrays([pa.array([b"x" * 1000] * 3)], ["x"])

        slices = list(ArrowBatchTransformer.resize_batches(iter([batch]), 1))

        self.assertEqual(len(slices), 3)
        self.assertTrue(all(s.num_rows == 1 for s in slices))
        rejoined = [v for s in slices for v in s.column(0).to_pylist()]
        self.assertEqual(rejoined, [b"x" * 1000] * 3)


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
@unittest.skipIf(not have_pandas, pandas_requirement_message)
class PandasToArrowConversionTests(unittest.TestCase):
    def test_from_pandas(self):
        """Test basic DataFrame/Series to Arrow RecordBatch conversion."""
        import pandas as pd
        import pyarrow as pa

        # Basic DataFrame conversion
        df = pd.DataFrame({"a": [1, 2, 3], "b": [1.0, 2.0, 3.0]})
        schema = StructType([StructField("a", IntegerType()), StructField("b", DoubleType())])
        result = PandasToArrowConversion.from_pandas(df, schema)
        self.assertIsInstance(result, pa.RecordBatch)
        self.assertEqual(result.num_rows, 3)
        self.assertEqual(result.num_columns, 2)
        self.assertEqual(result.schema.names, ["a", "b"])

        # List of Series input
        series_list = [pd.Series([1, 2, 3]), pd.Series([1.0, 2.0, 3.0])]
        result = PandasToArrowConversion.from_pandas(series_list, schema)
        self.assertEqual(result.num_rows, 3)

        # With nulls
        df = pd.DataFrame({"a": [1, None, 3], "b": [1.0, 2.0, None]})
        result = PandasToArrowConversion.from_pandas(df, schema)
        self.assertEqual(result.column(0).to_pylist(), [1, None, 3])

        # Empty DataFrame (0 rows)
        df = pd.DataFrame({"a": pd.Series([], dtype=int), "b": pd.Series([], dtype=float)})
        result = PandasToArrowConversion.from_pandas(df, schema)
        self.assertEqual(result.num_rows, 0)

        # Empty schema (0 columns) should preserve row count
        df = pd.DataFrame({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})
        result = PandasToArrowConversion.from_pandas(df, StructType([]))
        self.assertEqual(result.num_columns, 0)
        self.assertEqual(result.num_rows, 3)

    def test_from_pandas_assign_cols_by_name(self):
        """Test assign_cols_by_name reorders columns to match schema."""
        import pandas as pd

        # DataFrame columns in different order than schema
        df = pd.DataFrame({"b": ["x", "y", "z"], "a": [1, 2, 3]})
        schema = StructType([StructField("a", IntegerType()), StructField("b", StringType())])

        # With assign_cols_by_name=True - reorders columns to match schema field names
        result = PandasToArrowConversion.from_pandas(df, schema, assign_cols_by_name=True)
        self.assertEqual(result.column(0).to_pylist(), [1, 2, 3])  # a
        self.assertEqual(result.column(1).to_pylist(), ["x", "y", "z"])  # b

        # Without assign_cols_by_name - uses positional order (b first, a second)
        df = pd.DataFrame({"b": [10, 20, 30], "a": [1.0, 2.0, 3.0]})
        schema = StructType([StructField("x", IntegerType()), StructField("y", DoubleType())])
        result = PandasToArrowConversion.from_pandas(df, schema, assign_cols_by_name=False)
        self.assertEqual(result.column(0).to_pylist(), [10, 20, 30])  # positional: b -> x
        self.assertEqual(result.column(1).to_pylist(), [1.0, 2.0, 3.0])  # positional: a -> y

    def test_from_pandas_timezone(self):
        """Test timezone handling for timestamp conversion."""
        import pandas as pd

        # Create DataFrame with timezone-naive timestamps
        df = pd.DataFrame({"ts": pd.to_datetime(["2023-01-01 12:00:00", "2023-01-02 12:00:00"])})
        schema = StructType([StructField("ts", TimestampType())])

        # Convert with timezone
        result = PandasToArrowConversion.from_pandas(df, schema, timezone="UTC")
        self.assertEqual(result.num_rows, 2)
        self.assertEqual(result.num_columns, 1)

    def test_from_pandas_arrow_cast(self):
        """Test arrow_cast allows type coercion on mismatch."""
        import pandas as pd

        # DataFrame with int32, schema expects int64
        df = pd.DataFrame({"a": pd.array([1, 2, 3], dtype="int32")})
        schema = StructType([StructField("a", LongType())])

        # With arrow_cast=True, should allow the conversion
        result = PandasToArrowConversion.from_pandas(df, schema, arrow_cast=True)
        self.assertEqual(result.column(0).to_pylist(), [1, 2, 3])

    def test_from_pandas_decimal(self):
        """Test int to decimal coercion."""
        from decimal import Decimal

        import pandas as pd

        # DataFrame with integers, schema expects decimal
        df = pd.DataFrame({"a": [1, 2, 3]})
        schema = StructType([StructField("a", DecimalType(10, 2))])

        # With int_to_decimal_coercion_enabled=True
        result = PandasToArrowConversion.from_pandas(
            df, schema, int_to_decimal_coercion_enabled=True
        )
        self.assertEqual(result.num_rows, 3)
        # Values should be converted to decimal
        values = result.column(0).to_pylist()
        self.assertEqual(values, [Decimal("1.00"), Decimal("2.00"), Decimal("3.00")])

    def test_from_pandas_struct(self):
        """Test struct type conversion via nested DataFrame columns."""
        import pandas as pd
        import pyarrow as pa

        schema = StructType(
            [
                StructField("id", IntegerType()),
                StructField(
                    "info",
                    StructType([StructField("x", IntegerType()), StructField("y", DoubleType())]),
                ),
            ]
        )
        # List input: second element is a DataFrame (struct column)
        data = [pd.Series([1, 2]), pd.DataFrame({"x": [10, 20], "y": [1.1, 2.2]})]
        result = PandasToArrowConversion.from_pandas(data, schema)
        self.assertEqual(result.num_rows, 2)
        self.assertEqual(result.num_columns, 2)
        # Struct column should be a StructArray
        self.assertTrue(pa.types.is_struct(result.column(1).type))

        # Empty DataFrame for struct type
        data = [
            pd.Series([], dtype=int),
            pd.DataFrame({"x": pd.Series([], dtype=int), "y": pd.Series([], dtype=float)}),
        ]
        result = PandasToArrowConversion.from_pandas(data, schema)
        self.assertEqual(result.num_rows, 0)

    def test_from_pandas_error_messages(self):
        """Test error messages include series name from schema field."""
        import pandas as pd

        schema = StructType([StructField("age", IntegerType()), StructField("name", StringType())])

        # Type mismatch: string data for integer column
        data = [pd.Series(["not_int", "bad"]), pd.Series(["a", "b"])]
        with self.assertRaises((PySparkValueError, PySparkTypeError)) as ctx:
            PandasToArrowConversion.from_pandas(data, schema)
        # Error message should use the new format and reference the schema field name
        self.assertIn("age", str(ctx.exception))

    def test_from_pandas_use_legacy_error_handling(self):
        """Test use_legacy_error_handling=True uses the legacy error format."""
        import pandas as pd

        schema = StructType([StructField("val", DoubleType())])
        data = [pd.Series(["not_a_number", "bad"])]

        # ValueError path (string -> double)
        with self.assertRaises(PySparkValueError) as ctx:
            PandasToArrowConversion.from_pandas(data, schema, use_legacy_error_handling=True)
        self.assertIn("Exception thrown when converting pandas.Series", str(ctx.exception))
        self.assertIn("val", str(ctx.exception))

        # TypeError path (int -> struct): ArrowTypeError inherits from TypeError.
        # ignore_unexpected_complex_type_values=True lets the bad value pass through
        # to Arrow, which raises ArrowTypeError (a TypeError subclass).
        struct_schema = StructType(
            [StructField("x", StructType([StructField("a", IntegerType())]))]
        )
        data = [pd.Series([0, 1])]
        with self.assertRaises(PySparkTypeError) as ctx:
            PandasToArrowConversion.from_pandas(
                data,
                struct_schema,
                use_legacy_error_handling=True,
                ignore_unexpected_complex_type_values=True,
            )
        self.assertIn("Exception thrown when converting pandas.Series", str(ctx.exception))
        self.assertIn("x", str(ctx.exception))

    def test_from_pandas_prefers_large_types(self):
        """Test prefers_large_types produces large Arrow types."""
        import pandas as pd
        import pyarrow as pa

        df = pd.DataFrame({"s": ["hello", "world"]})
        schema = StructType([StructField("s", StringType())])

        result = PandasToArrowConversion.from_pandas(df, schema, prefers_large_types=True)
        self.assertEqual(result.column(0).type, pa.large_string())

        result = PandasToArrowConversion.from_pandas(df, schema, prefers_large_types=False)
        self.assertEqual(result.column(0).type, pa.string())

    def test_from_pandas_categorical(self):
        """Test CategoricalDtype series is correctly converted."""
        import pandas as pd

        cat_series = pd.Series(pd.Categorical(["a", "b", "a", "c"]))
        schema = StructType([StructField("cat", StringType())])
        result = PandasToArrowConversion.from_pandas([cat_series], schema)
        self.assertEqual(result.column(0).to_pylist(), ["a", "b", "a", "c"])

    def test_from_pandas_chunked_array_backed(self):
        """Test a chunked arrow-backed series is converted to a single Array."""
        import pandas as pd
        import pyarrow as pa

        # pa.Array.from_pandas returns a ChunkedArray here, which
        # pa.RecordBatch.from_arrays rejects.
        chunked = pa.chunked_array([pa.array(["a", "b"]), pa.array(["c", "d", "e"])])
        series = pd.Series(chunked, dtype="string[pyarrow]")
        schema = StructType([StructField("s", StringType())])

        result = PandasToArrowConversion.from_pandas([series], schema, arrow_cast=True)
        self.assertIsInstance(result.column(0), pa.Array)
        self.assertEqual(result.column(0).to_pylist(), ["a", "b", "c", "d", "e"])

    # SPARK-63498: pandas UDFs return UDT values in the form in which they receive them.
    def test_from_pandas_udt_round_trip(self):
        """Test UDT values read without their UDT, as by a pandas UDF, convert back to the same
        Arrow data."""
        from pyspark.ml.linalg import Matrices, MatrixUDT, Vectors, VectorUDT

        dense, sparse = Vectors.dense(1.0, 2.0), Vectors.sparse(3, [1], [5.0])
        matrix, point = Matrices.dense(1, 2, [1.0, 2.0]), ExamplePoint(1.0, 2.0)
        for data_type, values in (
            (VectorUDT(), [dense, None, sparse]),
            (VectorUDT(), [None, None]),
            (MatrixUDT(), [matrix, None]),
            (ExamplePointUDT(), [point, None]),
            (ScoreUDT(), [Score(1), None]),
            (ObjectUDT(), [{"x": 1, "s": "a"}, None]),
            (ArrayType(VectorUDT()), [[dense, None, sparse], [], None]),
            (ArrayType(ArrayType(ExamplePointUDT())), [[[point], None, []], None]),
            (ArrayType(ScoreUDT()), [[Score(1), None], None]),
            (MapType(StringType(), MatrixUDT()), [{"a": matrix, "b": None}, {}, None]),
            (
                StructType().add("v", VectorUDT()).add("a", ArrayType(ExamplePointUDT())),
                [(sparse, [point, None]), (None, None)],
            ),
        ):
            schema = StructType([StructField("c", data_type)])
            table = LocalDataToArrowConversion.convert(
                [(v,) for v in values], schema, use_large_var_types=False
            )
            for source, df_for_struct, prefer_int_ext_dtype in itertools.product(
                (table, table.slice(0, 0)), (False, True), (False, True)
            ):
                with self.subTest(
                    data_type=data_type,
                    num_rows=source.num_rows,
                    df_for_struct=df_for_struct,
                    prefer_int_ext_dtype=prefer_int_ext_dtype,
                ):
                    columns = ArrowToPandasConversion.to_pandas(
                        source,
                        timezone="UTC",
                        df_for_struct=df_for_struct,
                        prefer_int_ext_dtype=prefer_int_ext_dtype,
                    )
                    result = PandasToArrowConversion.from_pandas(
                        columns, schema, timezone="UTC", arrow_cast=True
                    )
                    result.validate(full=True)
                    self.assertEqual(result.to_pylist(), source.to_pylist())
                    self.assertEqual(result.schema.types, source.schema.types)

    # SPARK-63498: a pandas UDF receives a struct-backed UDT as a DataFrame.
    def test_from_pandas_dataframe_for_udt(self):
        """Test a DataFrame is accepted for a struct-backed UDT, and only for that."""
        import pandas as pd

        from pyspark.ml.linalg import Vectors, VectorUDT

        fields = VectorUDT.sqlType().names
        rows = [VectorUDT().serialize(Vectors.dense(1.0)), (None,) * 4]
        df = pd.DataFrame(rows, columns=fields, dtype=object)
        series = pd.Series([Vectors.dense(1.0), None])

        for prefers_large_types in (False, True):
            schema = StructType([StructField("v", VectorUDT())])
            options = {"prefers_large_types": prefers_large_types}
            expected = PandasToArrowConversion.from_pandas([series], schema, **options)
            with self.subTest(prefers_large_types=prefers_large_types):
                # A row of nulls is a null UDT value.
                result = PandasToArrowConversion.from_pandas([df], schema, **options)
                self.assertTrue(result.equals(expected))
                self.assertIsNone(result.column(0).to_pylist()[1])
                # The batches of one stream must have the same schema, including nullability.
                self.assertTrue(result.schema.equals(expected.schema))
                self.assertFalse(result.schema.field(0).type.field("type").nullable)

                result = PandasToArrowConversion.from_pandas(
                    [df[fields[::-1]]], schema, assign_cols_by_name=True, **options
                )
                self.assertTrue(result.equals(expected))

                # a DataFrame without rows, or without columns
                for pdf in (df.iloc[:0], pd.DataFrame(), pd.DataFrame(index=range(2))):
                    result = PandasToArrowConversion.from_pandas([pdf], schema, **options)
                    self.assertEqual(result.column(0).to_pylist(), [None] * len(pdf))
                    self.assertTrue(result.schema.equals(expected.schema))

        chained_schema = StructType([StructField("v", ChainedVectorUDT())])
        result = PandasToArrowConversion.from_pandas([df], chained_schema)
        self.assertEqual(result.to_pylist(), expected.to_pylist())

        with self.assertRaisesRegex(AssertionError, "Cannot convert a pandas.DataFrame"):
            PandasToArrowConversion.from_pandas([df], StructType().add("p", ExamplePointUDT()))

        # A row of nulls of a plain struct is still a struct of nulls.
        schema = StructType([StructField("s", StructType([StructField("a", IntegerType())]))])
        result = PandasToArrowConversion.from_pandas([pd.DataFrame({"a": [None, 1]})], schema)
        self.assertEqual(result.column(0).to_pylist(), [{"a": None}, {"a": 1}])

    def test_from_pandas_dataframe_for_udt_without_fields(self):
        # SPARK-63498: the number of rows is kept, though there are no columns to take it from.
        import pandas as pd

        schema = StructType([StructField("e", EmptyUDT())])
        expected = PandasToArrowConversion.from_pandas([pd.Series([object()] * 2)], schema)
        self.assertEqual(expected.column(0).to_pylist(), [{}, {}])
        for num_rows in (2, 0):
            with self.subTest(num_rows=num_rows):
                result = PandasToArrowConversion.from_pandas(
                    [pd.DataFrame(index=range(num_rows))], schema
                )
                self.assertTrue(result.equals(expected.slice(0, num_rows)))

    def test_from_pandas_udt_serialized_to_none(self):
        # SPARK-63498: the value becomes a null.
        import pandas as pd

        schema = StructType([StructField("n", NoneUDT())])
        result = PandasToArrowConversion.from_pandas([pd.Series([object(), None])], schema)
        self.assertEqual(result.column(0).to_pylist(), [None, None])

    # SPARK-63498: missing values are nulls, and other values are rejected by serialize().
    def test_from_pandas_udt_missing_and_invalid_values(self):
        import pandas as pd

        from pyspark.ml.linalg import Vectors, VectorUDT

        schema = StructType([StructField("v", VectorUDT())])
        series = pd.Series([Vectors.dense(1.0), float("nan"), pd.NA, None])
        result = PandasToArrowConversion.from_pandas([series], schema)
        self.assertEqual(
            result.column(0).to_pylist(),
            [{"type": 1, "size": None, "indices": None, "values": [1.0]}] + [None] * 3,
        )

        with self.assertRaisesRegex(TypeError, "cannot serialize"):
            PandasToArrowConversion.from_pandas([pd.Series([{"values": [1.0]}])], schema)


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
class ConversionTests(unittest.TestCase):
    def test_conversion(self):
        data = [
            # Schema, Test cases (Before, After_If_Different)
            (NullType(), (None,)),
            (IntegerType(), (1,), (None,)),
            ((IntegerType(), {"nullable": False}), (1,)),
            (StringType(), ("a",)),
            # bool coerced to string matches the JVM (EvaluatePython.makeFromJava).
            (StringType(), (True, "true"), (False, "false")),
            (BinaryType(), (b"a",)),
            (GeographyType("ANY"), (None,)),
            (GeometryType("ANY"), (None,)),
            (ArrayType(IntegerType()), ([1, None],)),
            (ArrayType(IntegerType(), containsNull=False), ([1, 2],)),
            (ArrayType(BinaryType()), ([b"a", b"b"],)),
            # array<string> with already-str, coerced (int/bool) and null elements.
            (
                ArrayType(StringType()),
                (["ok", 42, True, False, None], ["ok", "42", "true", "false", None]),
            ),
            (MapType(StringType(), IntegerType()), ({"a": 1, "b": None},)),
            (
                MapType(StringType(), IntegerType(), valueContainsNull=False),
                ({"a": 1},),
            ),
            (MapType(StringType(), BinaryType()), ({"a": b"a"},)),
            (
                StructType(
                    [
                        StructField("i", IntegerType()),
                        StructField("i_n", IntegerType()),
                        StructField("ii", IntegerType(), nullable=False),
                        StructField("s", StringType()),
                        StructField("b", BinaryType()),
                    ]
                ),
                ((1, None, 1, "a", b"a"), Row(i=1, i_n=None, ii=1, s="a", b=b"a")),
                (
                    {"b": b"a", "s": "a", "ii": 1, "in": None, "i": 1},
                    Row(i=1, i_n=None, ii=1, s="a", b=b"a"),
                ),
            ),
            (ExamplePointUDT(), (ExamplePoint(1.0, 1.0),)),
            (ScoreUDT(), (Score(1),)),
        ]

        schema = StructType()

        input_row = []
        expected = []

        index = 0
        for row_schema, *tests in data:
            if isinstance(row_schema, tuple):
                row_schema, kwargs = row_schema
            else:
                kwargs = {}
            for test in tests:
                if len(test) == 1:
                    before, after = test[0], test[0]
                else:
                    before, after = test
                schema.add(f"{row_schema.simpleString()}_{index}", row_schema, **kwargs)
                input_row.append(before)
                expected.append(after)
                index += 1

        tbl = LocalDataToArrowConversion.convert(
            [tuple(input_row)], schema, use_large_var_types=False
        )
        actual = ArrowTableToRowsConversion.convert(tbl, schema)

        for a, e in zip(
            actual[0],
            expected,
        ):
            with self.subTest(expected=e):
                self.assertEqual(a, e)

    def test_none_as_row(self):
        schema = StructType([StructField("x", IntegerType())])
        tbl = LocalDataToArrowConversion.convert([None], schema, use_large_var_types=False)
        actual = ArrowTableToRowsConversion.convert(tbl, schema)
        self.assertEqual(actual[0], Row(x=None))

    def test_return_as_tuples(self):
        schema = StructType([StructField("x", IntegerType())])
        tbl = LocalDataToArrowConversion.convert([(1,)], schema, use_large_var_types=False)
        actual = ArrowTableToRowsConversion.convert(tbl, schema, return_as_tuples=True)
        self.assertEqual(actual[0], (1,))

        schema = StructType()
        tbl = LocalDataToArrowConversion.convert([tuple()], schema, use_large_var_types=False)
        actual = ArrowTableToRowsConversion.convert(tbl, schema, return_as_tuples=True)
        self.assertEqual(actual[0], tuple())

    def test_binary_as_bytes_conversion(self):
        data = [
            (
                str(i).encode(),  # simple binary
                [str(j).encode() for j in range(3)],  # array of binary
                {str(j): str(j).encode() for j in range(2)},  # map with binary values
                {"b": str(i).encode()},  # struct with binary
            )
            for i in range(2)
        ]
        schema = (
            StructType()
            .add("b", BinaryType())
            .add("arr_b", ArrayType(BinaryType()))
            .add("map_b", MapType(StringType(), BinaryType()))
            .add("struct_b", StructType().add("b", BinaryType()))
        )

        tbl = LocalDataToArrowConversion.convert(data, schema, use_large_var_types=False)

        for binary_as_bytes, expected_type in [(True, bytes), (False, bytearray)]:
            actual = ArrowTableToRowsConversion.convert(
                tbl, schema, binary_as_bytes=binary_as_bytes
            )

            for row in actual:
                # Simple binary field
                self.assertIsInstance(row.b, expected_type)
                # Array elements
                for elem in row.arr_b:
                    self.assertIsInstance(elem, expected_type)
                # Map values
                for value in row.map_b.values():
                    self.assertIsInstance(value, expected_type)
                # Struct field
                self.assertIsInstance(row.struct_b.b, expected_type)

    def test_invalid_conversion(self):
        data = [
            (NullType(), 1),
            (ArrayType(IntegerType(), containsNull=False), [1, None]),
            (ArrayType(ScoreUDT(), containsNull=False), [None]),
        ]

        for row_schema, value in data:
            schema = StructType([StructField("x", row_schema)])
            with self.assertRaises(PySparkValueError):
                LocalDataToArrowConversion.convert([(value,)], schema, use_large_var_types=False)

    def test_arrow_array_localize_tz(self):
        import pyarrow as pa

        tz1 = ZoneInfo("Asia/Singapore")
        tz2 = ZoneInfo("America/Los_Angeles")
        tz3 = ZoneInfo("UTC")

        ts0 = datetime.datetime(2026, 1, 5, 15, 0, 1)
        ts1 = datetime.datetime(2026, 1, 5, 15, 0, 1, tzinfo=tz1)
        ts2 = datetime.datetime(2026, 1, 5, 15, 0, 1, tzinfo=tz2)
        ts3 = datetime.datetime(2026, 1, 5, 15, 0, 1, tzinfo=tz3)

        # non-timestampe types
        for arr in [
            pa.array([1, 2]),
            pa.array([["x", "y"]]),
            pa.array([[[3.0, 4.0]]]),
            pa.StructArray.from_arrays([pa.array([1, 2]), pa.array(["x", "y"])], names=["a", "b"]),
            pa.array([{1: None, 2: "x"}], type=pa.map_(pa.int32(), pa.string())),
        ]:
            output = ArrowArrayConversion.localize_tz(arr)
            self.assertTrue(output is arr, f"MUST not generate a new array {output.tolist()}")

        # timestampe types
        for arr, expected in [
            (pa.array([ts0, None]), pa.array([ts0, None])),  # ts-ntz
            (pa.array([ts1, None]), pa.array([ts0, None])),  # ts-ltz
            (pa.array([[ts2, None]]), pa.array([[ts0, None]])),  # array<ts-ltz>
            (pa.array([[[ts3, None]]]), pa.array([[[ts0, None]]])),  # array<array<ts-ltz>>
            (
                pa.StructArray.from_arrays(
                    [pa.array([1, 2]), pa.array([ts0, None]), pa.array([ts1, None])],
                    names=["a", "b", "c"],
                ),
                pa.StructArray.from_arrays(
                    [pa.array([1, 2]), pa.array([ts0, None]), pa.array([ts0, None])],
                    names=["a", "b", "c"],
                ),
            ),  # struct<int, ts-ntz, ts-ltz>
            (
                pa.StructArray.from_arrays(
                    [pa.array([1, 2]), pa.array([[ts2], [None]])], names=["a", "b"]
                ),
                pa.StructArray.from_arrays(
                    [pa.array([1, 2]), pa.array([[ts0], [None]])], names=["a", "b"]
                ),
            ),  # struct<int, array<ts-ltz>>
            (
                pa.StructArray.from_arrays(
                    [
                        pa.array([ts2, None]),
                        pa.StructArray.from_arrays(
                            [pa.array(["a", "b"]), pa.array([[ts3], [None]])], names=["x", "y"]
                        ),
                    ],
                    names=["a", "b"],
                ),
                pa.StructArray.from_arrays(
                    [
                        pa.array([ts0, None]),
                        pa.StructArray.from_arrays(
                            [pa.array(["a", "b"]), pa.array([[ts0], [None]])], names=["x", "y"]
                        ),
                    ],
                    names=["a", "b"],
                ),
            ),  # struct<ts-ltz, struct<str, array<ts-ltz>>>
            (
                pa.array(
                    [{1: None, 2: ts1}],
                    type=pa.map_(pa.int32(), pa.timestamp("us", tz=tz1)),
                ),
                pa.array(
                    [{1: None, 2: ts0}],
                    type=pa.map_(pa.int32(), pa.timestamp("us")),
                ),
            ),  # map<int, ts-ltz>
            (
                pa.array(
                    [{1: [None], 2: [ts2, None]}],
                    type=pa.map_(pa.int32(), pa.list_(pa.timestamp("us", tz=tz2))),
                ),
                pa.array(
                    [{1: [None], 2: [ts0, None]}],
                    type=pa.map_(pa.int32(), pa.list_(pa.timestamp("us"))),
                ),
            ),  # map<int, array<ts-ltz>>
        ]:
            output = ArrowArrayConversion.localize_tz(arr)
            self.assertEqual(output, expected, f"{output.tolist()} != {expected.tolist()}")


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
class ArrowToPandasConversionTests(unittest.TestCase):
    def test_convert_array_numpy_ser_name_survives_preprocess_time(self):
        # _convert_array_numpy reads the Arrow field name before preprocess_time, because the
        # pa.compute kernels it runs for timestamps return a new array with no field name.
        import pyarrow as pa

        for pa_type in [pa.timestamp("us", tz="UTC"), pa.timestamp("s"), pa.timestamp("ns")]:
            ts = pa.array([datetime.datetime(2020, 6, 15, 12, 30)], type=pa.timestamp("us")).cast(
                pa_type
            )
            col = pa.RecordBatch.from_arrays([ts], ["tscol"]).column(0)
            spark_type = TimestampType() if pa_type.tz is not None else TimestampNTZType()
            result = ArrowToPandasConversion._convert_array_numpy(col, spark_type, timezone="UTC")
            self.assertEqual(result.name, "tscol", f"name lost for {pa_type}")

    def test_udt_convert_array_numpy(self):
        import pyarrow as pa

        udt = ExamplePointUDT()

        # basic conversion with nulls
        arr = pa.array([[1.0, 2.0], None, [3.0, 4.0]], type=pa.list_(pa.float64()))
        result = ArrowToPandasConversion._convert_array_numpy(arr, udt, ser_name="my_point")
        self.assertIsInstance(result.iloc[0], ExamplePoint)
        self.assertEqual(result.iloc[0], ExamplePoint(1.0, 2.0))
        self.assertIsNone(result.iloc[1])
        self.assertEqual(result.iloc[2], ExamplePoint(3.0, 4.0))
        self.assertEqual(result.name, "my_point")

        # empty
        result = ArrowToPandasConversion._convert_array_numpy(
            pa.array([], type=pa.list_(pa.float64())), udt
        )
        self.assertEqual(len(result), 0)

        # PythonOnlyUDT
        result = ArrowToPandasConversion._convert_array_numpy(
            pa.array([[5.0, 6.0]], type=pa.list_(pa.float64())), PythonOnlyUDT()
        )
        self.assertIsInstance(result.iloc[0], PythonOnlyPoint)
        self.assertEqual(result.iloc[0], PythonOnlyPoint(5.0, 6.0))

    def test_udt_convert_array_timestamp_backed(self):
        # SPARK-63498: timestamps are shifted to the session timezone once, and back.
        import pandas as pd
        import pyarrow as pa

        timezone = "America/New_York"
        utc = datetime.datetime(2024, 1, 1, 12, tzinfo=datetime.timezone.utc)
        local = datetime.datetime(2024, 1, 1, 7)
        for udt, stored, value in (
            (MomentUDT(), utc, local),
            (MomentArrayUDT(), [utc, utc], [local, local]),
            (MomentStructUDT(), {"ts": utc}, Row(ts=local)),
        ):
            schema = StructType([StructField("c", udt)])
            for arrow_timezone in ("UTC", timezone):
                with self.subTest(udt=udt, arrow_timezone=arrow_timezone):
                    arrow_type = to_arrow_type(udt, timezone=arrow_timezone)
                    column = pa.array([stored], arrow_type)
                    series = ArrowToPandasConversion._convert_array(
                        column, udt, ser_name="c", timezone=timezone
                    )
                    # as a field of a struct that is read as a DataFrame
                    df = ArrowToPandasConversion._convert_array(
                        pa.StructArray.from_arrays([column], names=["c"]),
                        schema,
                        timezone=timezone,
                        df_for_struct=True,
                    )
                    self.assertIsInstance(df, pd.DataFrame)
                    for decoded in (series, df["c"]):
                        self.assertIsInstance(decoded.iloc[0], Moment)
                        self.assertEqual(decoded.iloc[0].value, value)

                    for data in ([series], df):
                        result = PandasToArrowConversion.from_pandas(
                            data, schema, timezone=timezone
                        )
                        self.assertEqual(result.column(0).to_pylist(), [stored])

                    if arrow_timezone != timezone:
                        # Plain timestamps are read in the timezone of the Arrow type.
                        continue

                    # as in a pandas UDF, without the UDT, where a struct is a DataFrame
                    raw = ArrowToPandasConversion._convert_array(
                        column, udt.sqlType(), timezone=timezone, df_for_struct=True
                    )
                    self.assertEqual(isinstance(raw, pd.DataFrame), udt == MomentStructUDT())
                    result = PandasToArrowConversion.from_pandas([raw], schema, timezone=timezone)
                    self.assertEqual(result.column(0).to_pylist(), [stored])

    def test_udt_convert_array_without_timezone(self):
        # SPARK-63498: the timezone is only required for timestamps.
        import pyarrow as pa

        result = ArrowToPandasConversion._convert_array(
            pa.array([[1.0, 2.0], None]), ExamplePointUDT(), timezone=None
        )
        self.assertEqual(result.tolist(), [ExamplePoint(1.0, 2.0), None])

    def test_udt_convert_array_struct_backed(self):
        # SPARK-63498: the UDT deserializes a Row of the SQL type, not the dict that PyArrow gives.
        from pyspark.ml.linalg import Matrices, MatrixUDT, Vectors, VectorUDT

        for udt, values in (
            (VectorUDT(), [Vectors.dense(1.0, 2.0), None, Vectors.sparse(3, [1], [2.0])]),
            (MatrixUDT(), [Matrices.dense(1, 2, [1.0, 2.0]), None]),
        ):
            with self.subTest(udt=udt):
                table = LocalDataToArrowConversion.convert(
                    [(v,) for v in values],
                    StructType([StructField("c", udt)]),
                    use_large_var_types=False,
                )
                result = ArrowToPandasConversion._convert_array(table.column(0), udt, ser_name="c")
                self.assertEqual(result.tolist(), values)
                self.assertEqual(result.name, "c")

    # SPARK-63498: nulls do not turn the other values into floats.
    def test_udt_convert_array_integer_backed_with_nulls(self):
        import pyarrow as pa

        result = ArrowToPandasConversion._convert_array(pa.array([1, None], pa.int32()), ScoreUDT())
        self.assertEqual(result.iloc[0], Score(1))
        self.assertIsInstance(result.iloc[0].score, int)
        self.assertIsNone(result.iloc[1])

    def test_udt_chunked_array(self):
        import pyarrow as pa

        chunk1 = pa.array([[1.0, 2.0]], type=pa.list_(pa.float64()))
        chunk2 = pa.array([[3.0, 4.0]], type=pa.list_(pa.float64()))
        chunked = pa.chunked_array([chunk1, chunk2])
        result = ArrowToPandasConversion._convert_array_numpy(chunked, ExamplePointUDT())
        self.assertEqual(result.iloc[0], ExamplePoint(1.0, 2.0))
        self.assertEqual(result.iloc[1], ExamplePoint(3.0, 4.0))

    def test_variant_convert_array_numpy(self):
        import pyarrow as pa

        variant_type = pa.struct(
            [
                pa.field("value", pa.binary(), nullable=False),
                pa.field("metadata", pa.binary(), nullable=False, metadata={b"variant": b"true"}),
            ]
        )

        # basic conversion with nulls
        arr = pa.array(
            [
                {"value": b"\x01", "metadata": b"\x02"},
                None,
                {"value": b"\x03", "metadata": b"\x04"},
            ],
            type=variant_type,
        )
        result = ArrowToPandasConversion._convert_array_numpy(arr, VariantType(), ser_name="v")
        self.assertIsInstance(result.iloc[0], VariantVal)
        self.assertEqual(result.iloc[0].value, b"\x01")
        self.assertEqual(result.iloc[0].metadata, b"\x02")
        self.assertIsNone(result.iloc[1])
        self.assertEqual(result.iloc[2].value, b"\x03")
        self.assertEqual(result.iloc[2].metadata, b"\x04")
        self.assertEqual(result.name, "v")

        # empty
        result = ArrowToPandasConversion._convert_array_numpy(
            pa.array([], type=variant_type), VariantType()
        )
        self.assertEqual(len(result), 0)

    def test_geography_convert_array_numpy(self):
        import pyarrow as pa

        geography_type = pa.struct(
            [
                pa.field("srid", pa.int32(), nullable=False),
                pa.field(
                    "wkb",
                    pa.binary(),
                    nullable=False,
                    metadata={b"geography": b"true", b"srid": b"4326"},
                ),
            ]
        )

        # basic conversion with nulls
        # POINT(1.0, 2.0) and POINT(17.0, 7.0) in WKB format
        wkb1 = bytes.fromhex("0101000000000000000000F03F0000000000000040")
        wkb2 = bytes.fromhex("010100000000000000000031400000000000001c40")
        arr = pa.array(
            [
                {"srid": 4326, "wkb": wkb1},
                None,
                {"srid": 4326, "wkb": wkb2},
            ],
            type=geography_type,
        )
        result = ArrowToPandasConversion._convert_array_numpy(
            arr, GeographyType(4326), ser_name="g"
        )
        self.assertEqual(result.iloc[0], Geography(wkb1, 4326))
        self.assertIsNone(result.iloc[1])
        self.assertEqual(result.iloc[2], Geography(wkb2, 4326))
        self.assertEqual(result.name, "g")

        # empty
        result = ArrowToPandasConversion._convert_array_numpy(
            pa.array([], type=geography_type), GeographyType(4326)
        )
        self.assertEqual(len(result), 0)

    def test_geometry_convert_array_numpy(self):
        import pyarrow as pa

        geometry_type = pa.struct(
            [
                pa.field("srid", pa.int32(), nullable=False),
                pa.field(
                    "wkb",
                    pa.binary(),
                    nullable=False,
                    metadata={b"geometry": b"true", b"srid": b"0"},
                ),
            ]
        )

        # basic conversion with nulls
        # POINT(1.0, 2.0) and POINT(17.0, 7.0) in WKB format
        wkb1 = bytes.fromhex("0101000000000000000000F03F0000000000000040")
        wkb2 = bytes.fromhex("010100000000000000000031400000000000001c40")
        arr = pa.array(
            [
                {"srid": 0, "wkb": wkb1},
                None,
                {"srid": 0, "wkb": wkb2},
            ],
            type=geometry_type,
        )
        result = ArrowToPandasConversion._convert_array_numpy(arr, GeometryType(0), ser_name="g")
        self.assertEqual(result.iloc[0], Geometry(wkb1, 0))
        self.assertIsNone(result.iloc[1])
        self.assertEqual(result.iloc[2], Geometry(wkb2, 0))
        self.assertEqual(result.name, "g")

        # empty
        result = ArrowToPandasConversion._convert_array_numpy(
            pa.array([], type=geometry_type), GeometryType(0)
        )
        self.assertEqual(len(result), 0)


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
class ArrowColumnToPylistTests(unittest.TestCase):
    """
    ArrowTableToRowsConversion._to_pylist must return exactly what
    column.to_pylist() returns, including exact element types.
    """

    def setUp(self):
        # Force the manual bulk paths so they stay covered regardless of the
        # installed PyArrow version (with a fast native PyArrow the method
        # short-circuits to column.to_pylist()).
        self._gate_patcher = unittest.mock.patch.object(
            ArrowTableToRowsConversion, "_should_manual_bulk", lambda: True
        )
        self._gate_patcher.start()

    def tearDown(self):
        self._gate_patcher.stop()

    def test_native_to_pylist_gate(self):
        import pyarrow as pa

        column = pa.array([[1, None], None], type=pa.list_(pa.int32()))
        with unittest.mock.patch.object(
            ArrowTableToRowsConversion, "_should_manual_bulk", lambda: False
        ):
            self.assertEqual(ArrowTableToRowsConversion._to_pylist(column), [[1, None], None])

    def _assert_identical_types(self, actual, expected):
        self.assertIs(type(actual), type(expected))
        if isinstance(actual, (list, tuple)):
            self.assertEqual(len(actual), len(expected))
            for a, e in zip(actual, expected):
                self._assert_identical_types(a, e)

    def test_matches_to_pylist(self):
        import pyarrow as pa

        columns = [
            pa.array([[1, None, 3], None, [], [4]], type=pa.list_(pa.int32())),
            pa.array([["a", None], None, [], ["bcd", ""]], type=pa.list_(pa.string())),
            pa.array([["a", None], None, ["b"]], type=pa.large_list(pa.string())),
            pa.array([[[1], None, [2, None]], None], type=pa.list_(pa.list_(pa.int32()))),
            pa.array(
                [[{"a": 1, "b": "x"}, None], None],
                type=pa.list_(pa.struct([("a", pa.int32()), ("b", pa.string())])),
            ),
            pa.array([[("k1", 1), ("k2", None)], None, []], type=pa.map_(pa.string(), pa.int32())),
            pa.array([[1.5, None], [float("nan")]], type=pa.list_(pa.float64())),
            pa.array([1, None, 3], type=pa.int64()),
            pa.array(["x", None], type=pa.string()),
            pa.array([], type=pa.list_(pa.int32())),
            pa.array([None, None], type=pa.list_(pa.string())),
            pa.array([[1, 2], None], type=pa.list_(pa.int64(), 2)),
            # non-list leaves keep as_py semantics (native to_pylist)
            pa.array([b"", None, b"\x00\xff"], type=pa.binary()),
            pa.array([datetime.date(2020, 1, 2), None], type=pa.date32()),
            pa.array([decimal.Decimal("1.23"), None], type=pa.decimal128(10, 2)),
            pa.array([[b"x", None], None, [b""]], type=pa.list_(pa.binary())),
            pa.array([[True, None], [False]], type=pa.list_(pa.bool_())),
            # struct and map bulk paths
            pa.array(
                [{"a": 1, "b": "x"}, None, {"a": None, "b": None}],
                type=pa.struct([("a", pa.int64()), ("b", pa.string())]),
            ),
            pa.array(
                [{"s": {"a": 1}, "l": [1, None]}, None],
                type=pa.struct(
                    [("s", pa.struct([("a", pa.int32())])), ("l", pa.list_(pa.int64()))]
                ),
            ),
            pa.array([{}, None, {}], type=pa.struct([])),
            pa.array([None] * 4, type=pa.struct([("a", pa.int32())])),
            pa.array(
                [[("k1", [1, None]), ("k2", None)], None, []],
                type=pa.map_(pa.string(), pa.list_(pa.int32())),
            ),
            pa.array(
                [{"m": [("k", 1)]}, None],
                type=pa.struct([("m", pa.map_(pa.string(), pa.int64()))]),
            ),
            pa.array(
                [[{"a": 1}, None], None],
                type=pa.list_(pa.struct([("a", pa.int64())])),
            ),
        ]
        for column in columns:
            views = [column, column.slice(1), column.slice(0, max(len(column) - 1, 0))]
            views.append(pa.chunked_array([column, column.slice(1)], type=column.type))
            for view in views:
                with self.subTest(type=str(column.type), length=len(view)):
                    actual = ArrowTableToRowsConversion._to_pylist(view)
                    expected = view.to_pylist()
                    # NaN != NaN; compare via repr for the float case
                    self.assertEqual(repr(actual), repr(expected))
                    self._assert_identical_types(actual, expected)

    def test_int_list_with_nulls_stays_int(self):
        # The exact case that makes a pandas round trip unusable: ints must not
        # become floats/NaN when the list contains nulls.
        import pyarrow as pa

        result = ArrowTableToRowsConversion._to_pylist(
            pa.array([[1, None, 3]], type=pa.list_(pa.int32()))
        )
        self.assertEqual(result, [[1, None, 3]])
        self.assertEqual([type(v) for v in result[0]], [int, type(None), int])

    def test_struct_duplicate_field_names_still_raises(self):
        import pyarrow as pa

        dup = pa.StructArray.from_arrays([pa.array([1, 2]), pa.array(["a", "b"])], names=["x", "x"])
        with self.assertRaises(ValueError):
            ArrowTableToRowsConversion._to_pylist(dup)

    def test_struct_rows_are_distinct_dicts(self):
        import pyarrow as pa

        result = ArrowTableToRowsConversion._to_pylist(pa.array([{}, {}], type=pa.struct([])))
        self.assertEqual(result, [{}, {}])
        self.assertIsNot(result[0], result[1])

    def test_convert_table_with_list_columns(self):
        import pyarrow as pa

        schema = (
            StructType()
            .add("arr", ArrayType(IntegerType()))
            .add("nested", ArrayType(ArrayType(StringType())))
        )
        tbl = pa.table(
            {
                "arr": pa.array([[1, None], None, []], type=pa.list_(pa.int32())),
                "nested": pa.array(
                    [[["a"], None], [[]], None], type=pa.list_(pa.list_(pa.string()))
                ),
            }
        )
        actual = ArrowTableToRowsConversion.convert(tbl, schema)
        self.assertEqual(actual[0], Row(arr=[1, None], nested=[["a"], None]))
        self.assertEqual(actual[1], Row(arr=None, nested=[[]]))
        self.assertEqual(actual[2], Row(arr=[], nested=None))


if __name__ == "__main__":
    from pyspark.testing import main

    main()
