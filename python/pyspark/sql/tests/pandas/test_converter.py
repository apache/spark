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
import unittest
from collections import namedtuple
from decimal import Decimal

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FileRef,
    FileType,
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
    TimeType,
    UserDefinedType,
    VariantType,
    VariantVal,
    YearMonthIntervalType,
)
from pyspark.testing.objects import ExamplePoint, ExamplePointUDT
from pyspark.testing.utils import (
    have_pandas,
    have_pyarrow,
    pandas_requirement_message,
    pyarrow_requirement_message,
)

if have_pandas:
    import numpy as np
    import pandas as pd
    from pandas.testing import assert_series_equal

    # pyspark.ml requires numpy.
    from pyspark.ml.linalg import Matrices, MatrixUDT, Vectors, VectorUDT
    from pyspark.sql.pandas.types import (
        _create_converter_from_pandas,
        _create_converter_to_pandas,
        _create_storage_value_check,
        _udt_storage_type,
    )

if have_pyarrow:
    import pyarrow as pa  # noqa: F401


# SPARK-63498: UDTs whose values, or serialize(), are easy to confuse with the stored form.
class PairUDT(UserDefinedType):
    """A UDT of tuples, which have no ``__UDT__``, whose ``serialize`` accepts any iterable."""

    @classmethod
    def sqlType(cls):
        return StructType().add("a", StringType()).add("b", StringType())

    def serialize(self, obj):
        return tuple(obj)


class ObjectPairUDT(PairUDT):
    """``PairUDT`` stored as an OBJECT."""

    @classmethod
    def sqlType(cls):
        return SqlObjectType([StructField("a", StringType()), StructField("b", StringType())])


class UpperUDT(UserDefinedType):
    """A UDT whose user class is the builtin type that also stores it."""

    @classmethod
    def sqlType(cls):
        return StringType()

    def serialize(self, obj):
        return obj.upper()


Ratio = namedtuple("Ratio", ["ratio"])


class RatioUDT(UserDefinedType):
    """A UDT stored as a floating-point number, for which NaN is a value."""

    @classmethod
    def sqlType(cls):
        return DoubleType()

    def serialize(self, obj):
        return obj.ratio


class LabelUDT(UserDefinedType):
    """A UDT stored as an integer."""

    @classmethod
    def sqlType(cls):
        return LongType()

    def serialize(self, obj):
        return int(obj.removeprefix("label-"))


class AssertingLabelUDT(LabelUDT):
    """A UDT whose ``serialize`` rejects non-instances with ``assert isinstance(...)``."""

    def serialize(self, obj):
        assert isinstance(obj, str)
        return super().serialize(obj)


Interval = namedtuple("Interval", ["start", "end"])


class IntervalUDT(UserDefinedType):
    """A struct-backed UDT of a namedtuple, whose fields differ from the ones of the SQL type."""

    @classmethod
    def sqlType(cls):
        return StructType().add("start", LongType(), False).add("length", LongType(), False)

    def serialize(self, obj):
        return (obj.start, obj.end - obj.start)


class GridUDT(UserDefinedType):
    """An array-backed UDT of 2-D NumPy arrays."""

    @classmethod
    def sqlType(cls):
        return ArrayType(DoubleType(), False)

    def serialize(self, obj):
        rows, columns = obj.shape
        return [float(rows), float(columns), *obj.ravel().tolist()]


class EventUDT(UserDefinedType):
    """A struct-backed UDT whose fields need a conversion of their own."""

    @classmethod
    def sqlType(cls):
        return StructType().add("at", TimestampType()).add("point", ExamplePointUDT())

    def serialize(self, obj):
        return (obj.at, obj.point)


class TextUDT(UserDefinedType):
    """A UDT whose ``serialize`` accepts anything."""

    @classmethod
    def sqlType(cls):
        return StringType()

    def serialize(self, obj):
        return str(obj)


class EmailUDT(UserDefinedType):
    """A UDT of strings, stored as they are, whose ``serialize`` validates them."""

    @classmethod
    def sqlType(cls):
        return StringType()

    def serialize(self, obj):
        if "@" not in obj:
            raise ValueError("bad email")
        return obj


class NoneUDT(UserDefinedType):
    """A struct-backed UDT whose ``serialize`` returns None."""

    @classmethod
    def sqlType(cls):
        return StructType().add("a", LongType())

    def serialize(self, obj):
        return None


Place = namedtuple("Place", ["lat", "lon"])


class PlaceUDT(UserDefinedType):
    """A UDT stored as another UDT."""

    @classmethod
    def sqlType(cls):
        return ExamplePointUDT()

    def serialize(self, obj):
        return ExamplePoint(obj.lat, obj.lon)


@unittest.skipIf(
    not have_pandas or not have_pyarrow,
    pandas_requirement_message or pyarrow_requirement_message,
)
class ConverterTests(unittest.TestCase):
    def test_converter_to_pandas_array(self):
        # _element_conv is None
        conv = _create_converter_to_pandas(ArrayType(IntegerType()))
        pser = pd.Series([[1, 2, 3, None], np.array([4, 5, None]), None])
        self.assertIs(conv(pser), pser)

        # _element_conv is not None
        conv = _create_converter_to_pandas(
            ArrayType(StructType().add("a", IntegerType())), struct_in_pandas="dict"
        )
        pser = pd.Series([[Row(a=1), Row(a=2), None], np.array([{"a": 3}, None]), None])
        assert_series_equal(
            conv(pser), pd.Series([[{"a": 1}, {"a": 2}, None], np.array([{"a": 3}, None]), None])
        )

        # ndarray_as_list=True

        # _element_conv is None
        conv = _create_converter_to_pandas(ArrayType(IntegerType()), ndarray_as_list=True)
        pser = pd.Series([[1, 2, 3, None], np.array([4, 5, None]), None])
        assert_series_equal(conv(pser), pd.Series([[1, 2, 3, None], [4, 5, None], None]))

        # _element_conv is not None
        conv = _create_converter_to_pandas(
            ArrayType(StructType().add("a", IntegerType())),
            struct_in_pandas="dict",
            ndarray_as_list=True,
        )
        pser = pd.Series([[Row(a=1), Row(a=2), None], np.array([{"a": 3}, None]), None])
        assert_series_equal(
            conv(pser), pd.Series([[{"a": 1}, {"a": 2}, None], [{"a": 3}, None], None])
        )

    def test_converter_from_pandas_array(self):
        # _element_conv is None
        conv = _create_converter_from_pandas(ArrayType(IntegerType()))
        pser = pd.Series([[1, 2, 3, None], np.array([4, 5, None]), None])
        assert_series_equal(
            conv(pser),
            pd.Series([[1, 2, 3, None], [4, 5, None], None]),
        )

        # _element_conv is not None
        conv = _create_converter_from_pandas(ArrayType(StructType().add("a", IntegerType())))
        pser = pd.Series(
            [[{"a": 1}, {"a": 2}, {"a": 3}, None], np.array([{"a": 4}, {"a": 5}, None]), None]
        )
        assert_series_equal(
            conv(pser),
            pd.Series([[{"a": 1}, {"a": 2}, {"a": 3}, None], [{"a": 4}, {"a": 5}, None], None]),
        )

        # ignore_unexpected_complex_type_values=True

        # _element_conv is None
        conv = _create_converter_from_pandas(
            ArrayType(IntegerType()), ignore_unexpected_complex_type_values=True
        )
        pser = pd.Series([[1, 2, 3, None], np.array([4, 5, None]), None, 100])
        assert_series_equal(conv(pser), pd.Series([[1, 2, 3, None], [4, 5, None], None, 100]))

        # _element_conv is not None
        conv = _create_converter_from_pandas(
            ArrayType(StructType().add("a", IntegerType())),
            ignore_unexpected_complex_type_values=True,
        )
        pser = pd.Series(
            [[{"a": 1}, {"a": 2}, {"a": 3}, None], np.array([{"a": 4}, {"a": 5}, None]), None, 100]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [[{"a": 1}, {"a": 2}, {"a": 3}, None], [{"a": 4}, {"a": 5}, None], None, 100]
            ),
        )

    def test_converter_to_pandas_map(self):
        # _key_conv is None and _value_conv is None
        conv = _create_converter_to_pandas(MapType(StringType(), IntegerType()))
        pser = pd.Series(
            [[("x", 1), ("y", 2), ("z", None), (None, 3)], {"x": 4, "y": None, None: 5}, None]
        )
        assert_series_equal(
            conv(pser),
            pd.Series([{"x": 1, "y": 2, "z": None, None: 3}, {"x": 4, "y": None, None: 5}, None]),
        )

        # _key_conv is None and _value_conv is not None
        conv = _create_converter_to_pandas(
            MapType(StringType(), StructType().add("a", IntegerType())), struct_in_pandas="row"
        )
        pser = pd.Series(
            [
                [("x", Row(a=1)), ("y", Row(a=2)), ("z", None), (None, Row(a=3))],
                {"x": Row(a=4), "y": None, None: Row(a=5)},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {"x": Row(a=1), "y": Row(a=2), "z": None, None: Row(a=3)},
                    {"x": Row(a=4), "y": None, None: Row(a=5)},
                    None,
                ]
            ),
        )

        # _key_conv is not None and _value_conv is None
        conv = _create_converter_to_pandas(
            MapType(StructType().add("a", StringType()), IntegerType()), struct_in_pandas="row"
        )
        pser = pd.Series(
            [
                [(Row(a="x"), 1), (Row(a="y"), 2), (Row(a="z"), None), (None, 3)],
                {Row(a="x"): 4, Row(a="y"): None, None: 5},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {Row(a="x"): 1, Row(a="y"): 2, Row(a="z"): None, None: 3},
                    {Row(a="x"): 4, Row(a="y"): None, None: 5},
                    None,
                ]
            ),
        )

    def test_converter_from_pandas_map(self):
        # _key_conv is None and _value_conv is None
        conv = _create_converter_from_pandas(MapType(StringType(), IntegerType()))
        pser = pd.Series([{"x": 1, "y": 2, "z": None, None: 3}, {"x": 4, "y": None, None: 5}, None])
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    [("x", 1), ("y", 2), ("z", None), (None, 3)],
                    [("x", 4), ("y", None), (None, 5)],
                    None,
                ]
            ),
        )

        # _key_conv is None and _value_conv is not None
        conv = _create_converter_from_pandas(
            MapType(StringType(), StructType().add("a", IntegerType()))
        )
        pser = pd.Series(
            [
                {"x": Row(a=1), "y": Row(a=2), "z": None, None: Row(a=3)},
                {"x": Row(a=4), "y": None, None: Row(a=5)},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    [("x", {"a": 1}), ("y", {"a": 2}), ("z", None), (None, {"a": 3})],
                    [("x", {"a": 4}), ("y", None), (None, {"a": 5})],
                    None,
                ]
            ),
        )

        # _key_conv is None and _value_conv is not None
        conv = _create_converter_from_pandas(
            MapType(StructType().add("a", StringType()), IntegerType())
        )
        pser = pd.Series(
            [
                {Row(a="x"): 1, Row(a="y"): 2, Row(a="z"): None, None: 3},
                {Row(a="x"): 4, Row(a="y"): None, None: 5},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    [({"a": "x"}, 1), ({"a": "y"}, 2), ({"a": "z"}, None), (None, 3)],
                    [({"a": "x"}, 4), ({"a": "y"}, None), (None, 5)],
                    None,
                ]
            ),
        )

        # ignore_unexpected_complex_type_values=True

        # _key_conv is None and _value_conv is None
        conv = _create_converter_from_pandas(
            MapType(StringType(), IntegerType()), ignore_unexpected_complex_type_values=True
        )
        pser = pd.Series(
            [{"x": 1, "y": 2, "z": None, None: 3}, {"x": 4, "y": None, None: 5}, None, 100]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    [("x", 1), ("y", 2), ("z", None), (None, 3)],
                    [("x", 4), ("y", None), (None, 5)],
                    None,
                    100,
                ]
            ),
        )

        # _key_conv is None and _value_conv is not None
        conv = _create_converter_from_pandas(
            MapType(StringType(), StructType().add("a", IntegerType())),
            ignore_unexpected_complex_type_values=True,
        )
        pser = pd.Series(
            [
                {"x": Row(a=1), "y": Row(a=2), "z": None, None: Row(a=3)},
                {"x": Row(a=4), "y": None, None: Row(a=5)},
                None,
                100,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    [("x", {"a": 1}), ("y", {"a": 2}), ("z", None), (None, {"a": 3})],
                    [("x", {"a": 4}), ("y", None), (None, {"a": 5})],
                    None,
                    100,
                ]
            ),
        )

        # _key_conv is None and _value_conv is not None
        conv = _create_converter_from_pandas(
            MapType(StructType().add("a", StringType()), IntegerType()),
            ignore_unexpected_complex_type_values=True,
        )
        pser = pd.Series(
            [
                {Row(a="x"): 1, Row(a="y"): 2, Row(a="z"): None, None: 3},
                {Row(a="x"): 4, Row(a="y"): None, None: 5},
                None,
                100,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    [({"a": "x"}, 1), ({"a": "y"}, 2), ({"a": "z"}, None), (None, 3)],
                    [({"a": "x"}, 4), ({"a": "y"}, None), (None, 5)],
                    None,
                    100,
                ]
            ),
        )

    def test_converter_to_pandas_struct(self):
        # struct_in_pandas="row"

        # all the convs are None
        conv = _create_converter_to_pandas(
            StructType().add("x", StringType()).add("y", IntegerType()), struct_in_pandas="row"
        )
        pser = pd.Series(
            [
                Row(x="a", y=1),
                Row(x="b", y=2),
                Row(x="c", y=None),
                Row(x=None, y=3),
                {"x": "d", "y": 4},
                {"x": "e"},
                {"y": 5},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    Row(x="a", y=1),
                    Row(x="b", y=2),
                    Row(x="c", y=None),
                    Row(x=None, y=3),
                    Row(x="d", y=4),
                    Row(x="e", y=None),
                    Row(x=None, y=5),
                    None,
                ]
            ),
        )

        # one of the convs is not None
        conv = _create_converter_to_pandas(
            StructType().add("x", StringType()).add("y", StructType().add("i", IntegerType())),
            struct_in_pandas="row",
        )
        pser = pd.Series(
            [
                Row(x="a", y=Row(i=1)),
                Row(x="b", y={"i": 2}),
                Row(x="c", y=None),
                Row(x=None, y=Row(i=3)),
                {"x": "d", "y": Row(i=4)},
                {"x": "e"},
                {"y": {"i": 5}},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    Row(x="a", y=Row(i=1)),
                    Row(x="b", y=Row(i=2)),
                    Row(x="c", y=None),
                    Row(x=None, y=Row(i=3)),
                    Row(x="d", y=Row(i=4)),
                    Row(x="e", y=None),
                    Row(x=None, y=Row(i=5)),
                    None,
                ]
            ),
        )

        # struct_in_pandas="dict"

        # all the convs are None
        conv = _create_converter_to_pandas(
            StructType().add("x", StringType()).add("y", IntegerType()), struct_in_pandas="dict"
        )
        pser = pd.Series(
            [
                Row(x="a", y=1),
                Row(x="b", y=2),
                Row(x="c", y=None),
                Row(x=None, y=3),
                {"x": "d", "y": 4},
                {"x": "e"},
                {"y": 5},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {"x": "a", "y": 1},
                    {"x": "b", "y": 2},
                    {"x": "c", "y": None},
                    {"x": None, "y": 3},
                    {"x": "d", "y": 4},
                    {"x": "e", "y": None},
                    {"x": None, "y": 5},
                    None,
                ]
            ),
        )

        # one of the convs is not None
        conv = _create_converter_to_pandas(
            StructType().add("x", StringType()).add("y", StructType().add("i", IntegerType())),
            struct_in_pandas="dict",
        )
        pser = pd.Series(
            [
                Row(x="a", y=Row(i=1)),
                Row(x="b", y={"i": 2}),
                Row(x="c", y=None),
                Row(x=None, y=Row(i=3)),
                {"x": "d", "y": Row(i=4)},
                {"x": "e"},
                {"y": {"i": 5}},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {"x": "a", "y": {"i": 1}},
                    {"x": "b", "y": {"i": 2}},
                    {"x": "c", "y": None},
                    {"x": None, "y": {"i": 3}},
                    {"x": "d", "y": {"i": 4}},
                    {"x": "e", "y": None},
                    {"x": None, "y": {"i": 5}},
                    None,
                ]
            ),
        )

    def test_converter_from_pandas_struct(self):
        # all the convs are None
        conv = _create_converter_from_pandas(
            StructType().add("x", StringType()).add("y", IntegerType())
        )
        pser = pd.Series(
            [
                Row(x="a", y=1),
                Row(x="b", y=2),
                Row(x="c", y=None),
                Row(x=None, y=3),
                {"x": "d", "y": 4},
                {"x": "e"},
                {"y": 5},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {"x": "a", "y": 1},
                    {"x": "b", "y": 2},
                    {"x": "c", "y": None},
                    {"x": None, "y": 3},
                    {"x": "d", "y": 4},
                    {"x": "e", "y": None},
                    {"x": None, "y": 5},
                    None,
                ]
            ),
        )

        # one of the convs is not None
        conv = _create_converter_from_pandas(
            StructType().add("x", StringType()).add("y", StructType().add("i", IntegerType()))
        )
        pser = pd.Series(
            [
                Row(x="a", y=Row(i=1)),
                Row(x="b", y={"i": 2}),
                Row(x="c", y=None),
                Row(x=None, y=Row(i=3)),
                {"x": "d", "y": Row(i=4)},
                {"x": "e"},
                {"y": {"i": 5}},
                None,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {"x": "a", "y": {"i": 1}},
                    {"x": "b", "y": {"i": 2}},
                    {"x": "c", "y": None},
                    {"x": None, "y": {"i": 3}},
                    {"x": "d", "y": {"i": 4}},
                    {"x": "e", "y": None},
                    {"x": None, "y": {"i": 5}},
                    None,
                ]
            ),
        )

        # ignore_unexpected_complex_type_values=True

        # all the convs are None
        conv = _create_converter_from_pandas(
            StructType().add("x", StringType()).add("y", IntegerType()),
            ignore_unexpected_complex_type_values=True,
        )
        pser = pd.Series(
            [
                Row(x="a", y=1),
                Row(x="b", y=2),
                Row(x="c", y=None),
                Row(x=None, y=3),
                {"x": "d", "y": 4},
                {"x": "e"},
                {"y": 5},
                None,
                100,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {"x": "a", "y": 1},
                    {"x": "b", "y": 2},
                    {"x": "c", "y": None},
                    {"x": None, "y": 3},
                    {"x": "d", "y": 4},
                    {"x": "e", "y": None},
                    {"x": None, "y": 5},
                    None,
                    100,
                ]
            ),
        )

        # one of the convs is not None
        conv = _create_converter_from_pandas(
            StructType().add("x", StringType()).add("y", StructType().add("i", IntegerType())),
            ignore_unexpected_complex_type_values=True,
        )
        pser = pd.Series(
            [
                Row(x="a", y=Row(i=1)),
                Row(x="b", y={"i": 2}),
                Row(x="c", y=None),
                Row(x=None, y=Row(i=3)),
                {"x": "d", "y": Row(i=4)},
                {"x": "e"},
                {"y": {"i": 5}},
                None,
                100,
            ]
        )
        assert_series_equal(
            conv(pser),
            pd.Series(
                [
                    {"x": "a", "y": {"i": 1}},
                    {"x": "b", "y": {"i": 2}},
                    {"x": "c", "y": None},
                    {"x": None, "y": {"i": 3}},
                    {"x": "d", "y": {"i": 4}},
                    {"x": "e", "y": None},
                    {"x": None, "y": {"i": 5}},
                    None,
                    100,
                ]
            ),
        )

    def _from_pandas(self, data_type, values, **kwargs):
        """Convert ``values``, as a column of objects, and return the converted ones."""
        conv = _create_converter_from_pandas(data_type, **kwargs)
        return conv(pd.Series(values, dtype=object)).tolist()

    # SPARK-63498: serialized values convert like the user objects.
    def test_converter_from_pandas_udt(self):
        dense = {"type": 1, "size": None, "indices": None, "values": [1.0, 2.0]}
        sparse = {"type": 0, "size": 3, "indices": [1], "values": [5.0]}
        self.assertEqual(
            self._from_pandas(
                VectorUDT(),
                [
                    Vectors.dense(1.0, 2.0),
                    # as PyArrow gives it
                    {**dense, "values": np.array([1.0, 2.0])},
                    dense,
                    (1, None, None, [1.0, 2.0]),
                    Row(1, None, None, [1.0, 2.0]),
                    None,
                    Vectors.sparse(3, [1], [5.0]),
                    {**sparse, "indices": np.array([1], dtype=np.int32)},
                ],
            ),
            [dense] * 5 + [None] + [sparse] * 2,
        )

        matrix = Matrices.dense(1, 2, [1.0, 2.0])
        serialized = dict(zip(MatrixUDT.sqlType().names, MatrixUDT().serialize(matrix)))
        self.assertEqual(
            self._from_pandas(MatrixUDT(), [matrix, serialized, None]),
            [serialized, serialized, None],
        )

        # array-backed
        self.assertEqual(
            self._from_pandas(
                ExamplePointUDT(), [ExamplePoint(1.0, 2.0), np.array([1.0, 2.0]), [1.0, 2.0], None]
            ),
            [[1.0, 2.0]] * 3 + [None],
        )

    # SPARK-63498: the same inside arrays, maps and structs.
    def test_converter_from_pandas_nested_udt(self):
        dense = {"type": 1, "size": None, "indices": None, "values": [1.0]}
        mixed = [dense, Vectors.dense(1.0), None]
        expected = [dense, dense, None]
        self.assertEqual(self._from_pandas(ArrayType(VectorUDT()), [mixed, None]), [expected, None])
        self.assertEqual(
            self._from_pandas(MapType(StringType(), VectorUDT()), [dict(zip("abc", mixed))]),
            [list(zip("abc", expected))],
        )
        self.assertEqual(
            self._from_pandas(StructType().add("v", VectorUDT()), [{"v": v} for v in mixed]),
            [{"v": v} for v in expected],
        )

    # SPARK-63498: e.g. timestamps in a serialized value.
    def test_converter_from_pandas_udt_converts_storage_value(self):
        # The serialized form is still converted as a value of the SQL type.
        at = datetime.datetime(2024, 1, 1)
        for point in (np.array([1.0, 2.0]), ExamplePoint(1.0, 2.0)):
            with self.subTest(point=point):
                (event,) = self._from_pandas(
                    EventUDT(), [{"at": at, "point": point}], timezone="America/New_York"
                )
                self.assertEqual(event["at"].isoformat(), "2024-01-01T00:00:00-05:00")
                self.assertEqual(event["point"], [1.0, 2.0])

    # SPARK-63498: a UDT may be stored as another UDT.
    def test_converter_from_pandas_chained_udt(self):
        self.assertEqual(_udt_storage_type(PlaceUDT()), ArrayType(DoubleType(), False))
        self.assertEqual(_udt_storage_type(LongType()), LongType())

        self.assertEqual(
            self._from_pandas(
                PlaceUDT(), [Place(1.0, 2.0), np.array([1.0, 2.0]), [1.0, 2.0], np.nan, None]
            ),
            [[1.0, 2.0]] * 3 + [None] * 2,
        )

    # SPARK-63498: serialize() decides if a value is a user object.
    def test_converter_from_pandas_udt_object_without_udt_attribute(self):
        # A dict of the fields is a storage value, though tuple(dict) would return its keys.
        pair = {"a": "x", "b": "y"}
        for udt in (PairUDT(), ObjectPairUDT()):
            with self.subTest(udt=udt):
                self.assertEqual(self._from_pandas(udt, [("x", "y"), pair]), [pair] * 2)

        # serialize() takes precedence when the user class is the storage type.
        self.assertEqual(self._from_pandas(UpperUDT(), ["a", "B"]), ["A", "B"])

        # The namedtuple is a 2-tuple of integers like the SQL type, but has to be serialized.
        self.assertEqual(
            self._from_pandas(
                IntervalUDT(), [Interval(3, 10), {"start": 3, "length": 7}, (3, 7), Row(3, 7)]
            ),
            [{"start": 3, "length": 7}] * 4,
        )

        # The 2-D array has to be serialized. The 1-D array is a storage value.
        grid = [2.0, 1.0, 5.0, 6.0]
        self.assertEqual(
            self._from_pandas(GridUDT(), [np.array([[5.0], [6.0]]), np.array(grid)]), [grid] * 2
        )

        for udt in (LabelUDT(), AssertingLabelUDT()):
            self.assertEqual(self._from_pandas(udt, ["label-3", 3, np.int64(3)]), [3] * 3)

    # SPARK-63498: the missing values of pandas are nulls.
    def test_converter_from_pandas_udt_missing_values(self):
        # e.g. introduced by an outer merge
        missing = [np.nan, pd.NA, pd.NaT, None]
        for udt in (VectorUDT(), ExamplePointUDT(), UpperUDT(), IntervalUDT(), GridUDT()):
            with self.subTest(udt=udt):
                self.assertEqual(self._from_pandas(udt, missing), [None] * 4)
                self.assertEqual(self._from_pandas(ArrayType(udt), [missing]), [[None] * 4])

        # NaN is a value of a floating-point type.
        ((value, np_nan, nan, na, nat),) = self._from_pandas(
            ArrayType(RatioUDT()), [[Ratio(0.5), np.float32("nan"), float("nan"), pd.NA, pd.NaT]]
        )
        self.assertEqual(value, 0.5)
        self.assertTrue(np.isnan(np_nan))
        self.assertTrue(np.isnan(nan))
        self.assertIsNone(na)
        self.assertIsNone(nat)

        # A permissive serialize() does not see the missing values.
        self.assertEqual(self._from_pandas(TextUDT(), [*missing, 1]), [None] * 4 + ["1"])

        # pandas turns an integer column with nulls into floats, or uses pd.NA.
        for pser in (pd.Series([3.0, np.nan]), pd.Series([3, None], dtype="Int64")):
            with self.subTest(dtype=pser.dtype):
                converted = _create_converter_from_pandas(LabelUDT())(pser)
                self.assertEqual(converted[0], 3)
                self.assertTrue(pd.isna(converted[1]))

    # SPARK-63498: values in neither form are not passed to Arrow.
    def test_converter_from_pandas_udt_rejects_invalid_value(self):
        # The error of serialize() is raised for a value that is in neither form.
        for value in ({"type": 1}, {"x": 1}, "a", [1.0], 1):
            with self.subTest(value=value), self.assertRaisesRegex(TypeError, "cannot serialize"):
                self._from_pandas(VectorUDT(), [value])

        for udt, values in (
            (ExamplePointUDT(), ("a", 1.0, [1.0, "b"], np.array(["a", "b"]), np.array(1.0))),
            (IntervalUDT(), ({"start": 3}, {"start": 3, "length": "x"}, (3, "x"), [3, 7])),
            (LabelUDT(), (3.5, float("inf"), True)),
        ):
            for value in values:
                with self.subTest(udt=udt, value=value), self.assertRaises(AttributeError):
                    self._from_pandas(udt, [value])

    def test_converter_from_pandas_udt_keeps_validation_error(self):
        # SPARK-63498: a string is a storage value, but serialize() rejected it as a user object.
        self.assertEqual(self._from_pandas(EmailUDT(), ["a@b", None]), ["a@b", None])
        with self.assertRaisesRegex(ValueError, "bad email"):
            self._from_pandas(EmailUDT(), ["a"])

    def test_converter_from_pandas_udt_serialized_to_none(self):
        # SPARK-63498: None is not passed to the converter of the SQL type.
        self.assertEqual(self._from_pandas(NoneUDT(), ["a"]), [None])
        self.assertEqual(self._from_pandas(ArrayType(NoneUDT()), [["a", None]]), [[None, None]])

    def test_storage_value_check_numpy_integer_array(self):
        # SPARK-63498: one element is enough for an integer array, but not for a float one.
        class CountingArray(np.ndarray):
            iterations = 0

            def __iter__(self):
                type(self).iterations += 1
                return super().__iter__()

        check = _create_storage_value_check(ArrayType(IntegerType()))
        for dtype in (np.int32, np.int64):
            self.assertTrue(check(np.arange(3, dtype=dtype).view(CountingArray)))
        self.assertEqual(CountingArray.iterations, 0)
        self.assertTrue(check(np.array([1.0, np.nan]).view(CountingArray)))
        self.assertFalse(check(np.array([1.0, 1.5]).view(CountingArray)))
        self.assertEqual(CountingArray.iterations, 2)
        self.assertFalse(check(np.array([True])))

    # SPARK-63498: the predicate that tells a serialized UDT value from a user object.
    def test_storage_value_check(self):
        date, time = datetime.date(2024, 1, 1), datetime.time(1, 2)
        timestamp, delta = datetime.datetime(2024, 1, 1), datetime.timedelta(1)
        array, map_ = ArrayType(LongType()), MapType(StringType(), LongType())
        for data_type, accepted, rejected in (
            (IntegerType(), [1, 1.0, np.int8(1), np.float64(1)], [True, 1.5, np.inf, "1"]),
            (DoubleType(), [1.5, 1, np.float32(1), np.int8(1), np.nan], [True, "1", Decimal(1)]),
            (BooleanType(), [True, np.bool_(True)], [1, "true"]),
            (StringType(), ["a", np.str_("a")], [b"a", 1]),
            (BinaryType(), [b"a", bytearray(b"a"), np.bytes_(b"a")], ["a", [1]]),
            (DecimalType(), [Decimal(1)], [1, 1.0]),
            (DateType(), [date], [timestamp, pd.Timestamp(timestamp), time]),
            (TimeType(), [time], [timestamp, delta]),
            (TimestampType(), [timestamp, pd.Timestamp(timestamp), np.datetime64(1, "s")], [date]),
            (TimestampNTZType(), [timestamp, np.datetime64(1, "s")], [date, 1]),
            (DayTimeIntervalType(), [delta, pd.Timedelta(delta), np.timedelta64(1, "s")], [1]),
            (YearMonthIntervalType(), [1, np.int32(1)], [True, 1.0, delta]),
            (VariantType(), [VariantVal(b"", b"")], [{"value": b"", "metadata": b""}]),
            (FileType(), [FileRef("a"), {"uri": "a"}, {}], [{"path": "a"}, "a"]),
            (NullType(), [], [1]),
            (
                array,
                [[], [None, 1], np.array([1, 2]), np.array([1.0, np.nan]), np.array([])],
                [(1,), [1, "a"], np.array([1.0, 1.5]), np.array([[1]]), np.array(1), {}],
            ),
            (
                ArrayType(TimestampType()),
                [np.array(["NaT", "2024-01-01"], dtype="datetime64[us]"), np.array([])],
                [np.array([np.nan]), np.array([1])],
            ),
            (map_, [{}, {"a": 1, "b": None}], [{"a": 1, "b": "x"}, {"a": 1, 2: 1}, [("a", 1)]]),
            (
                StructType().add("a", array).add("p", ExamplePointUDT()),
                [
                    {"a": [1], "p": ExamplePoint(1.0, 2.0)},
                    {"p": np.array([1.0]), "a": None},
                    ([1], None),
                    Row(a=[1], p=[1.0]),
                ],
                [{"a": [1]}, {"a": ["x"], "p": None}, ([1],), ([1], "x"), [[1], None]],
            ),
        ):
            check = _create_storage_value_check(data_type)
            for values, expected in ((accepted, True), (rejected, False)):
                for value in values:
                    with self.subTest(data_type=data_type, value=value):
                        self.assertIs(bool(check(value)), expected)


if __name__ == "__main__":
    from pyspark.testing import main

    main()
