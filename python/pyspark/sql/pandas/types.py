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

"""
Type-specific codes between pandas and PyArrow. Also contains some utils to correct
pandas instances during the type conversion.
"""

import datetime
import functools
import itertools
import json
import math
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Optional, Union

from pyspark.errors import PySparkTypeError, PySparkValueError, UnsupportedOperationException
from pyspark.loose_version import LooseVersion
from pyspark.sql.types import (
    AnyTimestampNanoType,
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    CharType,
    DataType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FileRef,
    FileType,
    FileTypeMode,
    FloatType,
    Geography,
    GeographyType,
    Geometry,
    GeometryType,
    IntegerType,
    IntegralType,
    LongType,
    MapType,
    NullType,
    Row,
    ShortType,
    SqlObjectType,
    StringType,
    StructField,
    StructType,
    TimestampLTZNanosType,
    TimestampNTZNanosType,
    TimestampNTZType,
    TimestampType,
    TimeType,
    UserDefinedType,
    VarcharType,
    VariantType,
    VariantVal,
    YearMonthIntervalType,
    _create_row,
    cast,
)

if TYPE_CHECKING:
    import numpy as np
    import pandas as pd
    import pyarrow as pa

    from pyspark.sql.pandas._typing import DataFrameLike as PandasDataFrameLike
    from pyspark.sql.pandas._typing import SeriesLike as PandasSeriesLike


# Should keep in line with org.apache.spark.sql.util.ArrowUtils.metadataKey
metadata_key = b"SPARK::metadata::json"

# Should keep in line with org.apache.spark.sql.util.ArrowUtils.timestampNanosPrecisionKey. The
# nanosecond timestamp types map to an Arrow Timestamp(NANOSECOND) field whose declared precision
# (7-9) cannot be recovered from the Arrow type alone; the JVM ArrowUtils.fromArrowField reads the
# precision from this field-metadata key (defaulting to the maximum when it is absent). Tagging it
# here keeps the precision through a Python -> Arrow -> JVM round trip (e.g. createDataFrame over
# Spark Connect, which reconstructs the schema from the Arrow field rather than a passed schema).
timestamp_nanos_precision_key = b"SPARK::timestampNanos::precision"

# Should keep in line with org.apache.spark.sql.util.ArrowUtils.objectStructKey. An OBJECT is
# an Arrow struct whose field has this key in its metadata.
object_struct_key = b"SPARK::object::struct"


def _with_type_tag(
    dt: DataType, metadata: Optional[Dict[bytes, bytes]]
) -> Optional[Dict[bytes, bytes]]:
    """Merge the tag of a type that the Arrow type alone does not identify into the metadata of
    its Arrow field: the precision of a nanosecond timestamp type, mirroring the JVM's
    ``toPrecisionTaggedArrowField``, or the marker of an OBJECT. A UDT is tagged as its storage
    type, as in the JVM's ``ArrowUtils.toArrowField``. Other types are unchanged."""
    if isinstance(dt, UserDefinedType):
        return _with_type_tag(dt._cachedSqlType(), metadata)
    if isinstance(dt, SqlObjectType):
        merged = dict(metadata) if metadata else {}
        merged[object_struct_key] = b"true"
        return merged
    if isinstance(dt, AnyTimestampNanoType):
        merged = dict(metadata) if metadata else {}
        merged[timestamp_nanos_precision_key] = str(dt.precision).encode("utf-8")
        return merged
    return metadata


# Arrow field metadata of the ``uri`` child that tags a struct as a FILE value, and the key of the
# tag that carries the mode of the FILE. This is the layout of the Arrow serialization of FILE in
# ``org.apache.spark.sql.util.ArrowUtils``.
_ARROW_FILE_TAG_KEY = b"file"
_ARROW_FILE_TAG_VAL = b"true"
_ARROW_FILE_MODE_KEY = b"file_mode"


def _file_ref_dict(value: FileRef) -> Dict[str, Any]:
    """The fields of a FILE value as a dict keyed by field name, for an Arrow struct builder."""
    return {
        "uri": value.uri,
        "offset": value.offset,
        "size": value.size,
        "content_type": value.content_type,
        "checksum": value.checksum,
        "inline": value._inline,
    }


_FIRST_PRESENT_MAX_SLICE = 1 << 14


def _first_present_position(is_present: Callable[[Any], Any], values: Any) -> Optional[int]:
    """
    The position of the first entry of ``values`` for which the vectorized ``is_present``
    returns True, or None. It checks slices that grow fourfold up to
    ``_FIRST_PRESENT_MAX_SLICE`` entries, so a column whose first entry is present costs one
    lookup, leading missing entries are skipped in C, not in Python, and fewer than that many
    entries past the first present one are checked.
    """
    n = len(values)
    start, size = 0, 1
    while start < n:
        present = is_present(values[start : start + size])
        if present.any():
            return start + int(present.argmax())
        start += size
        size = min(size * 4, _FIRST_PRESENT_MAX_SLICE)
    return None


def _file_ref_column_positions(pdf: "PandasDataFrameLike") -> List[int]:
    """
    The positions of the columns of a pandas DataFrame whose first non-missing value is a
    :class:`FileRef`. Only numpy object columns, and categorical columns through their
    categories, are read. Every other column is decided from its dtype alone and never read,
    so a sparse object column is not detected even when it holds FileRef values. Positions are
    used because the labels of a frame need not be unique or strings.

    Cost: on a frame without FileRef values, each object column is read up to its first present
    value, so an all-missing column is read in full, in vectorized slices that grow up to
    ``_FIRST_PRESENT_MAX_SLICE`` entries (about 7 ns per leading missing row). Only detecting FileRef columns after PyArrow's own inference
    rejects the frame or a column would avoid that read, at the cost of handling that failure and
    inferring again. The read is accepted.
    """
    import pandas as pd

    positions: List[int] = []
    if len(pdf) == 0:
        return positions
    for i, dtype in enumerate(pdf.dtypes):
        if isinstance(dtype, pd.CategoricalDtype):
            col = pdf.iloc[:, i]
            codes = col.cat.codes.to_numpy()
            first = _first_present_position(lambda c: c >= 0, codes)
            if first is not None and isinstance(col.cat.categories[codes[first]], FileRef):
                positions.append(i)
        elif pd.api.types.is_object_dtype(dtype) and not isinstance(dtype, pd.SparseDtype):
            values = pdf.iloc[:, i].to_numpy()
            first = _first_present_position(lambda v: ~pd.isna(v), values)
            if first is not None and isinstance(values[first], FileRef):
                positions.append(i)
    return positions


def _without_file_refs(pdf: "PandasDataFrameLike", positions: List[int]) -> "PandasDataFrameLike":
    """
    A shallow copy of a pandas DataFrame in which the columns at ``positions`` are replaced by
    all-None columns, which PyArrow can infer a type for, where it has no rule for a FileRef.
    The caller's frame is not modified.
    """
    standin = pdf.copy(deep=False)
    for i in positions:
        standin.isetitem(i, [None] * len(pdf))
    return standin


def to_arrow_metadata(metadata: Optional[Dict[str, Any]] = None) -> Optional[Dict[bytes, bytes]]:
    if metadata is not None and len(metadata) > 0:
        return {metadata_key: json.dumps(metadata).encode("utf-8")}
    else:
        return None


def from_arrow_metadata(metadata: Optional[Dict[bytes, bytes]]) -> Optional[Dict[str, Any]]:
    if metadata is not None and metadata_key in metadata:
        return json.loads(metadata[metadata_key].decode("utf-8"))
    else:
        return None


def to_arrow_type(
    dt: DataType,
    *,
    error_on_duplicated_field_names_in_struct: bool = False,
    timezone: Optional[str] = None,
    prefers_large_types: bool = False,
) -> "pa.DataType":
    """
    Convert Spark data type to PyArrow type

    Parameters
    ----------
    dt : :class:`DataType`
        The Spark data type.
    error_on_duplicated_field_names_in_struct: bool, default False
        Whether to raise an exception when there are duplicated field names in a
        :class:`pyspark.sql.types.StructType`. (default ``False``)
    timezone : str, default None
        timeZone required for TimestampType

    Returns
    -------
    :class:`pyarrow.DataType`
    """
    import pyarrow as pa

    if isinstance(dt, BooleanType):
        arrow_type = pa.bool_()
    elif isinstance(dt, ByteType):
        arrow_type = pa.int8()
    elif isinstance(dt, ShortType):
        arrow_type = pa.int16()
    elif isinstance(dt, IntegerType):
        arrow_type = pa.int32()
    elif isinstance(dt, LongType):
        arrow_type = pa.int64()
    elif isinstance(dt, FloatType):
        arrow_type = pa.float32()
    elif isinstance(dt, DoubleType):
        arrow_type = pa.float64()
    elif isinstance(dt, DecimalType):
        arrow_type = pa.decimal128(dt.precision, dt.scale)
    elif isinstance(dt, StringType):
        arrow_type = pa.large_string() if prefers_large_types else pa.string()
    elif isinstance(dt, BinaryType):
        arrow_type = pa.large_binary() if prefers_large_types else pa.binary()
    elif isinstance(dt, DateType):
        arrow_type = pa.date32()
    elif isinstance(dt, TimestampType):
        assert timezone is not None
        arrow_type = pa.timestamp("us", tz=timezone)
    elif isinstance(dt, TimestampNTZType):
        arrow_type = pa.timestamp("us", tz=None)
    elif isinstance(dt, TimestampLTZNanosType):
        # Nanosecond-precision timestamps interchange as Arrow Timestamp(NANOSECOND), matching the
        # JVM ArrowUtils mapping. This is the LTZ (timezone-aware) variant, so the session timezone
        # is attached exactly like TimestampType. The precision (7-9) is carried out of band by the
        # Spark schema; the Arrow unit is always nanoseconds.
        assert timezone is not None
        arrow_type = pa.timestamp("ns", tz=timezone)
    elif isinstance(dt, TimestampNTZNanosType):
        arrow_type = pa.timestamp("ns", tz=None)
    elif isinstance(dt, DayTimeIntervalType):
        arrow_type = pa.duration("us")
    elif isinstance(dt, TimeType):
        arrow_type = pa.time64("ns")
    elif isinstance(dt, ArrayType):
        field = pa.field(
            "element",
            to_arrow_type(
                dt.elementType,
                error_on_duplicated_field_names_in_struct=error_on_duplicated_field_names_in_struct,
                timezone=timezone,
                prefers_large_types=prefers_large_types,
            ),
            nullable=dt.containsNull,
            metadata=_with_type_tag(dt.elementType, None),
        )
        arrow_type = pa.list_(field)
    elif isinstance(dt, MapType):
        key_field = pa.field(
            "key",
            to_arrow_type(
                dt.keyType,
                error_on_duplicated_field_names_in_struct=error_on_duplicated_field_names_in_struct,
                timezone=timezone,
                prefers_large_types=prefers_large_types,
            ),
            nullable=False,
            metadata=_with_type_tag(dt.keyType, None),
        )
        value_field = pa.field(
            "value",
            to_arrow_type(
                dt.valueType,
                error_on_duplicated_field_names_in_struct=error_on_duplicated_field_names_in_struct,
                timezone=timezone,
                prefers_large_types=prefers_large_types,
            ),
            nullable=dt.valueContainsNull,
            metadata=_with_type_tag(dt.valueType, None),
        )
        arrow_type = pa.map_(key_field, value_field)
    elif isinstance(dt, (StructType, SqlObjectType)):
        field_names = dt.names
        if error_on_duplicated_field_names_in_struct and len(set(field_names)) != len(field_names):
            raise UnsupportedOperationException(
                errorClass="DUPLICATED_FIELD_NAME_IN_ARROW_STRUCT",
                messageParameters={"field_names": str(field_names)},
            )
        fields = [
            pa.field(
                field.name,
                to_arrow_type(
                    field.dataType,
                    error_on_duplicated_field_names_in_struct=error_on_duplicated_field_names_in_struct,
                    timezone=timezone,
                    prefers_large_types=prefers_large_types,
                ),
                nullable=field.nullable,
                metadata=_with_type_tag(field.dataType, to_arrow_metadata(field.metadata)),
            )
            for field in dt
        ]
        arrow_type = pa.struct(fields)
    elif isinstance(dt, NullType):
        arrow_type = pa.null()
    elif isinstance(dt, UserDefinedType):
        arrow_type = to_arrow_type(
            dt.sqlType(),
            error_on_duplicated_field_names_in_struct=error_on_duplicated_field_names_in_struct,
            timezone=timezone,
            prefers_large_types=prefers_large_types,
        )
    elif isinstance(dt, VariantType):
        fields = [
            pa.field("value", pa.binary(), nullable=False),
            # The metadata field is tagged so we can identify that the arrow struct actually
            # represents a variant.
            pa.field("metadata", pa.binary(), nullable=False, metadata={b"variant": b"true"}),
        ]
        arrow_type = pa.struct(fields)
    elif isinstance(dt, GeometryType):
        fields = [
            pa.field("srid", pa.int32(), nullable=False),
            pa.field(
                "wkb",
                pa.binary(),
                nullable=False,
                metadata={b"geometry": b"true", b"srid": str(dt.srid)},
            ),
        ]
        arrow_type = pa.struct(fields)
    elif isinstance(dt, GeographyType):
        fields = [
            pa.field("srid", pa.int32(), nullable=False),
            pa.field(
                "wkb",
                pa.binary(),
                nullable=False,
                metadata={b"geography": b"true", b"srid": str(dt.srid)},
            ),
        ]
        arrow_type = pa.struct(fields)
    elif isinstance(dt, FileType):
        string_type = pa.large_string() if prefers_large_types else pa.string()
        fields = [
            pa.field(
                "uri",
                string_type,
                nullable=True,
                metadata={
                    _ARROW_FILE_TAG_KEY: _ARROW_FILE_TAG_VAL,
                    _ARROW_FILE_MODE_KEY: dt.mode.value.encode("utf-8"),
                },
            ),
            pa.field("offset", pa.int64()),
            pa.field("size", pa.int64()),
            pa.field("content_type", string_type),
            pa.field("checksum", string_type),
            pa.field("inline", pa.large_binary() if prefers_large_types else pa.binary()),
        ]
        arrow_type = pa.struct(fields)
    else:
        raise PySparkTypeError(
            errorClass="UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION",
            messageParameters={"data_type": str(dt)},
        )
    return arrow_type


def to_arrow_schema(
    schema: StructType,
    *,
    error_on_duplicated_field_names_in_struct: bool = False,
    timezone: Optional[str] = None,
    prefers_large_types: bool = False,
) -> "pa.Schema":
    """
    Convert a schema from Spark to Arrow

    Parameters
    ----------
    schema : :class:`StructType`
        The Spark schema.
    error_on_duplicated_field_names_in_struct: bool, default False
        Whether to raise an exception when there are duplicated field names in an inner
        :class:`pyspark.sql.types.StructType`. (default ``False``)
    timezone : str, default None
        timeZone required for TimestampType

    Returns
    -------
    :class:`pyarrow.Schema`
    """
    import pyarrow as pa

    fields = [
        pa.field(
            field.name,
            to_arrow_type(
                field.dataType,
                error_on_duplicated_field_names_in_struct=error_on_duplicated_field_names_in_struct,
                timezone=timezone,
                prefers_large_types=prefers_large_types,
            ),
            nullable=field.nullable,
            metadata=_with_type_tag(field.dataType, to_arrow_metadata(field.metadata)),
        )
        for field in schema
    ]
    return pa.schema(fields)


def is_variant(at: "pa.DataType") -> bool:
    """Check if a PyArrow struct data type represents a variant"""
    import pyarrow.types as types

    assert types.is_struct(at)

    return any(
        (
            field.name == "metadata"
            and field.metadata is not None
            and b"variant" in field.metadata
            and field.metadata[b"variant"] == b"true"
        )
        for field in at
    ) and any(field.name == "value" for field in at)


def is_geometry(at: "pa.DataType") -> bool:
    """Check if a PyArrow struct data type represents a geometry"""
    import pyarrow.types as types

    assert types.is_struct(at)

    return any(
        (
            field.name == "wkb"
            and field.metadata is not None
            and b"geometry" in field.metadata
            and field.metadata[b"geometry"] == b"true"
        )
        for field in at
    ) and any(field.name == "srid" for field in at)


def is_geography(at: "pa.DataType") -> bool:
    """Check if a PyArrow struct data type represents a geography"""
    import pyarrow.types as types

    assert types.is_struct(at)

    return any(
        (
            field.name == "wkb"
            and field.metadata is not None
            and b"geography" in field.metadata
            and field.metadata[b"geography"] == b"true"
        )
        for field in at
    ) and any(field.name == "srid" for field in at)


def is_file_ref(at: "pa.DataType") -> bool:
    """Check if a PyArrow struct data type represents a FILE value.

    The check is strict: the struct has exactly the fields of :attr:`FileType.FIELDS` in order,
    with the types of the Arrow layout of FILE, all nullable, and the ``uri`` field is tagged.
    """
    import pyarrow.types as types

    assert types.is_struct(at)

    if at.num_fields != len(FileType.FIELDS) or [f.name for f in at] != list(FileType.FIELDS):
        return False
    if not all(f.nullable for f in at):
        return False
    uri = at.field("uri")
    if uri.metadata is None or uri.metadata.get(_ARROW_FILE_TAG_KEY) != _ARROW_FILE_TAG_VAL:
        return False

    def is_string_like(t: "pa.DataType") -> bool:
        return (
            types.is_string(t)
            or types.is_large_string(t)
            or (hasattr(types, "is_string_view") and types.is_string_view(t))
        )

    def is_binary_like(t: "pa.DataType") -> bool:
        return (
            types.is_binary(t)
            or types.is_large_binary(t)
            or (hasattr(types, "is_binary_view") and types.is_binary_view(t))
        )

    return (
        is_string_like(uri.type)
        and types.is_int64(at.field("offset").type)
        and types.is_int64(at.field("size").type)
        and is_string_like(at.field("content_type").type)
        and is_string_like(at.field("checksum").type)
        and is_binary_like(at.field("inline").type)
    )


def _file_ref_mode(at: "pa.DataType") -> FileTypeMode:
    """The mode of a FILE struct, from the ``file_mode`` tag of its ``uri`` field."""
    mode = at.field("uri").metadata.get(_ARROW_FILE_MODE_KEY)
    if mode is not None:
        for m in FileTypeMode:
            if m.value.encode("utf-8") == mode:
                return m
    return FileTypeMode.UNKNOWN


def from_arrow_type(
    at: "pa.DataType",
    prefer_timestamp_ntz: bool = True,
) -> DataType:
    """Convert pyarrow type to Spark data type.

    Parameters
    ----------
    at : :class:`pyarrow.DataType`
        pyarrow data type
    prefer_timestamp_ntz: bool, default True
        When the input timezone is None, whether to convert it to timezone-naive TimestampNTZType.
        The to_arrow_type always convert timezone-naive TimestampNTZType to pa.timestamp
        without timezone. The default value is True, so that
        from_arrow_type(to_arrow_type(TimestampNTZType)) returns TimestampNTZType.
        It only makes sense to explicitly set it in case like creating dataframe
        from arrow/pandas data according to config `spark.sql.timestampType`.

    Notes
    -----
    Different from JVM side ArrowUtils.fromArrowType, the unit ('ns'/'us'/etc) in types
    pa.timestamp/pa.duration/pa.time64 is ignored in this function.
    That is because this function is also used in data type inference in creating dataframe
    from arrow/pandas data, in which the input data may use a different unit.
    """

    import pyarrow.types as types

    spark_type: DataType
    if types.is_boolean(at):
        spark_type = BooleanType()
    elif types.is_int8(at):
        spark_type = ByteType()
    elif types.is_int16(at):
        spark_type = ShortType()
    elif types.is_int32(at):
        spark_type = IntegerType()
    elif types.is_int64(at):
        spark_type = LongType()
    elif types.is_float32(at):
        spark_type = FloatType()
    elif types.is_float64(at):
        spark_type = DoubleType()
    elif types.is_decimal(at):
        spark_type = DecimalType(precision=at.precision, scale=at.scale)
    elif types.is_string(at):
        spark_type = StringType()
    elif types.is_large_string(at):
        spark_type = StringType()
    elif types.is_binary(at):
        spark_type = BinaryType()
    elif types.is_fixed_size_binary(at):
        spark_type = BinaryType()
    elif types.is_large_binary(at):
        spark_type = BinaryType()
    elif types.is_date32(at):
        spark_type = DateType()
    elif types.is_time64(at):
        spark_type = TimeType()
    elif types.is_timestamp(at):
        if at.tz is None and prefer_timestamp_ntz:
            spark_type = TimestampNTZType()
        else:
            spark_type = TimestampType()
    elif types.is_duration(at):
        spark_type = DayTimeIntervalType()
    elif at.id == 21:  # Arrow Type.INTERVAL_MONTHS
        # The JVM serializes Spark's YearMonthIntervalType to an Arrow YEAR_MONTH interval
        # (an integer number of months); see ArrowUtils.scala / ArrowWriter.scala. Unlike
        # DayTimeIntervalType (sent as an Arrow Duration), PyArrow exposes no factory or
        # is_*() helper for this type -- only MONTH_DAY_NANO is in pyarrow.types -- so match
        # on the stable Arrow type id (Type::INTERVAL_MONTHS == 21).
        spark_type = YearMonthIntervalType()
    elif types.is_list(at):
        spark_type = ArrayType(
            elementType=_from_arrow_field_type(at.value_field, prefer_timestamp_ntz),
            containsNull=at.value_field.nullable,
        )
    elif types.is_fixed_size_list(at):
        spark_type = ArrayType(
            elementType=_from_arrow_field_type(at.value_field, prefer_timestamp_ntz),
            containsNull=at.value_field.nullable,
        )
    elif types.is_large_list(at):
        spark_type = ArrayType(
            elementType=_from_arrow_field_type(at.value_field, prefer_timestamp_ntz),
            containsNull=at.value_field.nullable,
        )
    elif types.is_map(at):
        spark_type = MapType(
            keyType=_from_arrow_field_type(at.key_field, prefer_timestamp_ntz),
            valueType=_from_arrow_field_type(at.item_field, prefer_timestamp_ntz),
            valueContainsNull=at.item_field.nullable,
        )
    elif types.is_struct(at):
        if is_variant(at):
            return VariantType()
        elif is_geometry(at):
            srid = int(at.field("wkb").metadata.get(b"srid"))
            if srid == GeometryType.MIXED_SRID:
                return GeometryType("ANY")
            else:
                return GeometryType(srid)
        elif is_geography(at):
            srid = int(at.field("wkb").metadata.get(b"srid"))
            if srid == GeographyType.MIXED_SRID:
                return GeographyType("ANY")
            else:
                return GeographyType(srid)
        elif is_file_ref(at):
            return FileType(_file_ref_mode(at))
        return StructType(
            [
                StructField(
                    field.name,
                    _from_arrow_field_type(field, prefer_timestamp_ntz),
                    nullable=field.nullable,
                    metadata=from_arrow_metadata(field.metadata),
                )
                for field in at
            ]
        )
    elif types.is_dictionary(at):
        spark_type = from_arrow_type(at.value_type, prefer_timestamp_ntz)
    elif types.is_null(at):
        spark_type = NullType()
    else:
        raise PySparkTypeError(
            errorClass="UNSUPPORTED_DATA_TYPE_FOR_ARROW_CONVERSION",
            messageParameters={"data_type": str(at)},
        )
    return spark_type


def _from_arrow_field_type(field: "pa.Field", prefer_timestamp_ntz: bool = True) -> DataType:
    """Convert the type of an Arrow field to Spark data type. A struct with the marker of an
    OBJECT in the metadata of its field is an OBJECT."""
    spark_type = from_arrow_type(field.type, prefer_timestamp_ntz)
    if (
        isinstance(spark_type, StructType)
        and field.metadata is not None
        and field.metadata.get(object_struct_key) == b"true"
    ):
        return SqlObjectType(spark_type.fields)
    return spark_type


def from_arrow_schema(
    arrow_schema: "pa.Schema",
    prefer_timestamp_ntz: bool = True,
) -> StructType:
    """Convert schema from Arrow to Spark."""
    return StructType(
        [
            StructField(
                field.name,
                _from_arrow_field_type(field, prefer_timestamp_ntz),
                nullable=field.nullable,
                metadata=from_arrow_metadata(field.metadata),
            )
            for field in arrow_schema
        ]
    )


def _get_local_timezone() -> str:
    """Get local timezone using pytz with environment variable, or dateutil.

    If there is a 'TZ' environment variable, pass it to pandas to use pytz and use it as timezone
    string, otherwise use the special word 'dateutil/:' which means that pandas uses dateutil and
    it reads system configuration to know the system local timezone.

    See also:
    - https://github.com/pandas-dev/pandas/blob/0.19.x/pandas/tslib.pyx#L1753
    - https://github.com/dateutil/dateutil/blob/2.6.1/dateutil/tz/tz.py#L1338
    """
    import os

    return os.environ.get("TZ", "dateutil/:")


def _check_arrow_array_timestamps_localize(
    a: Union["pa.Array", "pa.ChunkedArray"],
    dt: DataType,
    truncate: bool = True,
    timezone: Optional[str] = None,
) -> Union["pa.Array", "pa.ChunkedArray"]:
    """
    Convert Arrow timestamps to timezone-naive in the specified timezone if the specified Spark
    data type is TimestampType, and optionally truncate nanosecond timestamps to microseconds.

    This function works on Arrow Arrays and ChunkedArrays, and it recurses to convert nested
    timestamps.

    Parameters
    ----------
    a : :class:`pyarrow.Array` or :class:`pyarrow.ChunkedArray`
    dt : :class:`DataType`
        The Spark data type corresponding to the Arrow Array to be converted.
    truncate : bool, default True
        Whether to truncate nanosecond timestamps to microseconds. (default ``True``)
    timezone : str, optional
        The timezone to convert from. If there is a timestamp type, it's required.

    Returns
    -------
    :class:`pyarrow.Array` or :class:`pyarrow.ChunkedArray`
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.types as types

    if isinstance(a, pa.ChunkedArray) and (types.is_nested(a.type) or types.is_dictionary(a.type)):
        return pa.chunked_array(
            [
                _check_arrow_array_timestamps_localize(chunk, dt, truncate, timezone)
                for chunk in a.iterchunks()
            ]
        )

    if (
        types.is_timestamp(a.type)
        and truncate
        and a.type.unit == "ns"
        and not isinstance(dt, AnyTimestampNanoType)
    ):
        # Nanosecond timestamps are floored to microseconds for the microsecond-precision Spark
        # types, but a nanosecond-precision target type keeps its full resolution.
        a = pc.floor_temporal(a, unit="microsecond")

    if (
        types.is_timestamp(a.type)
        and a.type.tz is None
        and isinstance(dt, (TimestampType, TimestampLTZNanosType))
    ):
        assert timezone is not None

        # Localize naive Arrow timestamps whose target is a Spark local-time-zone timestamp
        # (TimestampType or the nanosecond LTZ type); leave NTZ / NTZ-nanos targets naive.
        return pc.assume_timezone(a, timezone)
    if types.is_list(a.type):
        # Return the ListArray as-is if it contains no nested fields or timestamps
        if not types.is_nested(a.type.value_type) and not types.is_timestamp(a.type.value_type):
            return a

        at: ArrayType = cast(ArrayType, dt)
        return pa.ListArray.from_arrays(
            a.offsets,
            _check_arrow_array_timestamps_localize(a.values, at.elementType, truncate, timezone),
            mask=a.is_null() if a.null_count else None,
        )
    if types.is_map(a.type):
        # Return the MapArray as-is if it contains no nested fields or timestamps
        if (
            not types.is_nested(a.type.key_type)
            and not types.is_nested(a.type.item_type)
            and not types.is_timestamp(a.type.key_type)
            and not types.is_timestamp(a.type.item_type)
        ):
            return a

        mt: MapType = cast(MapType, dt)

        params = {
            "offsets": a.offsets,
            "keys": _check_arrow_array_timestamps_localize(a.keys, mt.keyType, truncate, timezone),
            "items": _check_arrow_array_timestamps_localize(
                a.items, mt.valueType, truncate, timezone
            ),
        }
        if a.null_count:
            params["mask"] = a.is_null()

        return pa.MapArray.from_arrays(**params)
    if types.is_struct(a.type):
        # Return the StructArray as-is if it contains no nested fields or timestamps
        if all(
            [
                not types.is_nested(a.type.field(i).type)
                and not types.is_timestamp(a.type.field(i).type)
                for i in range(a.type.num_fields)
            ]
        ):
            return a

        st: StructType = cast(StructType, dt)
        assert len(a.type) == len(st.fields)

        return pa.StructArray.from_arrays(
            [
                _check_arrow_array_timestamps_localize(
                    a.field(i), st.fields[i].dataType, truncate, timezone
                )
                for i in range(len(a.type))
            ],
            [a.type[i].name for i in range(len(a.type))],
            mask=a.is_null() if a.null_count else None,
        )
    if types.is_dictionary(a.type):
        return pa.DictionaryArray.from_arrays(
            a.indices,
            _check_arrow_array_timestamps_localize(a.dictionary, dt, truncate, timezone),
        )
    return a


def _check_arrow_table_timestamps_localize(
    table: "pa.Table", schema: StructType, truncate: bool = True, timezone: Optional[str] = None
) -> "pa.Table":
    """
    Convert timestamps in a PyArrow Table to timezone-naive in the specified timezone if the
    corresponding Spark data type is TimestampType in the specified Spark schema is TimestampType,
    and optionally truncate nanosecond timestamps to microseconds.

    Parameters
    ----------
    table : :class:`pyarrow.Table`
    schema : :class:`StructType`
        The Spark schema corresponding to the schema of the Arrow Table.
    truncate : bool, default True
        Whether to truncate nanosecond timestamps to microseconds. (default ``True``)
    timezone : str, optional
        The timezone to convert from. If there is a timestamp type, it's required.

    Returns
    -------
    :class:`pyarrow.Table`
    """
    import pyarrow as pa
    import pyarrow.types as types

    # Return the table as-is if it contains no nested fields or timestamps
    if all([not types.is_nested(at) and not types.is_timestamp(at) for at in table.schema.types]):
        return table

    assert len(table.schema) == len(schema.fields)

    return pa.Table.from_arrays(
        [
            _check_arrow_array_timestamps_localize(a, f.dataType, truncate, timezone)
            for a, f in zip(table.columns, schema.fields)
        ],
        schema=table.schema,
    )


def _check_series_localize_timestamps(s: "PandasSeriesLike", timezone: str) -> "PandasSeriesLike":
    """
    Convert timezone aware timestamps to timezone-naive in the specified timezone or local timezone.

    If the input series is not a timestamp series, then the same series is returned. If the input
    series is a timestamp series, then a converted series is returned.

    Parameters
    ----------
    s : pandas.Series
    timezone : str
        the timezone to convert. if None then use local timezone

    Returns
    -------
    pandas.Series
        `pandas.Series` that have been converted to tz-naive
    """
    from pyspark.sql.pandas.utils import require_minimum_pandas_version

    require_minimum_pandas_version()

    import pandas as pd

    tz = timezone or _get_local_timezone()
    # TODO: handle nested timestamps, such as ArrayType(TimestampType())?
    if isinstance(s.dtype, pd.DatetimeTZDtype):
        return s.dt.tz_convert(tz).dt.tz_localize(None)
    else:
        return s


def _check_series_convert_timestamps_internal(
    s: "PandasSeriesLike", timezone: str
) -> "PandasSeriesLike":
    """
    Convert a tz-naive timestamp in the specified timezone or local timezone to UTC normalized for
    Spark internal storage

    Parameters
    ----------
    s : pandas.Series
    timezone : str
        the timezone to convert. if None then use local timezone

    Returns
    -------
    pandas.Series
        `pandas.Series` where if it is a timestamp, has been UTC normalized without a time zone
    """
    from pyspark.sql.pandas.utils import require_minimum_pandas_version

    require_minimum_pandas_version()

    import pandas as pd
    from pandas.api.types import is_datetime64_dtype

    # TODO: handle nested timestamps, such as ArrayType(TimestampType())?
    if is_datetime64_dtype(s.dtype):
        # When tz_localize a tz-naive timestamp, the result is ambiguous if the tz-naive
        # timestamp is during the hour when the clock is adjusted backward during due to
        # daylight saving time (dst).
        # E.g., for America/New_York, the clock is adjusted backward on 2015-11-01 2:00 to
        # 2015-11-01 1:00 from dst-time to standard time, and therefore, when tz_localize
        # a tz-naive timestamp 2015-11-01 1:30 with America/New_York timezone, it can be either
        # dst time (2015-01-01 1:30-0400) or standard time (2015-11-01 1:30-0500).
        #
        # Here we explicit choose to use standard time. This matches the default behavior of
        # pytz.
        #
        # Here are some code to help understand this behavior:
        # >>> import datetime
        # >>> import pandas as pd
        # >>> import pytz
        # >>>
        # >>> t = datetime.datetime(2015, 11, 1, 1, 30)
        # >>> ts = pd.Series([t])
        # >>> tz = pytz.timezone('America/New_York')
        # >>>
        # >>> ts.dt.tz_localize(tz, ambiguous=True)
        # 0   2015-11-01 01:30:00-04:00
        # dtype: datetime64[ns, America/New_York]
        # >>>
        # >>> ts.dt.tz_localize(tz, ambiguous=False)
        # 0   2015-11-01 01:30:00-05:00
        # dtype: datetime64[ns, America/New_York]
        # >>>
        # >>> str(tz.localize(t))
        # '2015-11-01 01:30:00-05:00'
        tz = timezone or _get_local_timezone()
        return s.dt.tz_localize(tz, ambiguous=False).dt.tz_convert("UTC")
    elif isinstance(s.dtype, pd.DatetimeTZDtype):
        return s.dt.tz_convert("UTC")
    else:
        return s


def _check_series_convert_timestamps_localize(
    s: "PandasSeriesLike", from_timezone: Optional[str], to_timezone: Optional[str]
) -> "PandasSeriesLike":
    """
    Convert timestamp to timezone-naive in the specified timezone or local timezone

    Parameters
    ----------
    s : pandas.Series
    from_timezone : str
        the timezone to convert from. if None then use local timezone
    to_timezone : str
        the timezone to convert to. if None then use local timezone

    Returns
    -------
    pandas.Series
        `pandas.Series` where if it is a timestamp, has been converted to tz-naive
    """
    from pyspark.sql.pandas.utils import require_minimum_pandas_version

    require_minimum_pandas_version()

    import pandas as pd
    from pandas.api.types import is_datetime64_dtype

    from_tz = from_timezone or _get_local_timezone()
    to_tz = to_timezone or _get_local_timezone()
    # TODO: handle nested timestamps, such as ArrayType(TimestampType())?
    if isinstance(s.dtype, pd.DatetimeTZDtype):
        return s.dt.tz_convert(to_tz).dt.tz_localize(None)
    elif is_datetime64_dtype(s.dtype) and from_tz != to_tz:
        # `s.dt.tz_localize('tzlocal()')` doesn't work properly when including NaT.
        return s.apply(
            lambda ts: (  # type: ignore[arg-type]
                ts.tz_localize(from_tz, ambiguous=False).tz_convert(to_tz).tz_localize(None)  # type: ignore[return-value]
                if ts is not pd.NaT
                else pd.NaT
            )
        )
    else:
        return s


def _check_series_convert_timestamps_local_tz(
    s: "PandasSeriesLike", timezone: str
) -> "PandasSeriesLike":
    """
    Convert timestamp to timezone-naive in the specified timezone or local timezone

    Parameters
    ----------
    s : pandas.Series
    timezone : str
        the timezone to convert to. if None then use local timezone

    Returns
    -------
    pandas.Series
        `pandas.Series` where if it is a timestamp, has been converted to tz-naive
    """
    return _check_series_convert_timestamps_localize(s, None, timezone)


def _check_series_convert_timestamps_tz_local(
    s: "PandasSeriesLike", timezone: str
) -> "PandasSeriesLike":
    """
    Convert timestamp to timezone-naive in the specified timezone or local timezone

    Parameters
    ----------
    s : pandas.Series
    timezone : str
        the timezone to convert from. if None then use local timezone

    Returns
    -------
    pandas.Series
        `pandas.Series` where if it is a timestamp, has been converted to tz-naive
    """
    return _check_series_convert_timestamps_localize(s, timezone, None)


def _convert_map_items_to_dict(s: "PandasSeriesLike") -> "PandasSeriesLike":
    """
    Convert a series with items as list of (key, value), as made from an Arrow column of map type,
    to dict for compatibility with non-arrow MapType columns.
    :param s: pandas.Series of lists of (key, value) pairs
    :return: pandas.Series of dictionaries
    """
    return s.apply(lambda m: None if m is None else {k: v for k, v in m})


def _convert_dict_to_map_items(s: "PandasSeriesLike") -> "PandasSeriesLike":
    """
    Convert a series of dictionaries to list of (key, value) pairs to match expected data
    for Arrow column of map type.
    :param s: pandas.Series of dictionaries
    :return: pandas.Series of lists of (key, value) pairs
    """
    return s.apply(lambda d: list(d.items()) if d is not None else None)


def _to_corrected_pandas_type(dt: DataType) -> Optional[Any]:
    """
    When converting Spark SQL records to Pandas `pandas.DataFrame`, the inferred data type
    may be wrong. This method gets the corrected data type for Pandas if that type may be
    inferred incorrectly.
    """
    import numpy as np
    import pandas as pd

    if isinstance(dt, ByteType):
        return np.int8
    elif isinstance(dt, ShortType):
        return np.int16
    elif isinstance(dt, IntegerType):
        return np.int32
    elif isinstance(dt, LongType):
        return np.int64
    elif isinstance(dt, FloatType):
        return np.float32
    elif isinstance(dt, DoubleType):
        return np.float64
    elif isinstance(dt, BooleanType):
        return bool
    elif isinstance(dt, TimestampType):
        if LooseVersion(pd.__version__) < "3.0.0":
            return np.dtype("datetime64[ns]")
        else:
            return np.dtype("datetime64[us]")
    elif isinstance(dt, TimestampNTZType):
        if LooseVersion(pd.__version__) < "3.0.0":
            return np.dtype("datetime64[ns]")
        else:
            return np.dtype("datetime64[us]")
    elif isinstance(dt, AnyTimestampNanoType):
        # Nanosecond-precision timestamps always map to datetime64[ns] regardless of pandas
        # version -- it is the only pandas resolution that preserves the sub-microsecond digits.
        return np.dtype("datetime64[ns]")
    elif isinstance(dt, DayTimeIntervalType):
        if LooseVersion(pd.__version__) < "3.0.0":
            return np.dtype("timedelta64[ns]")
        else:
            return np.dtype("timedelta64[us]")
    elif isinstance(dt, StringType):
        if LooseVersion(pd.__version__) < "3.0.0":
            return None
        else:
            return pd.StringDtype(na_value=np.nan)
    else:
        return None


def _to_corrected_pandas_ext_type(dt: DataType) -> Optional[Any]:
    """
    Convert spark datatype to a Pandas extension type which support nullable data.
    """
    import pandas as pd

    if isinstance(dt, ByteType):
        return pd.Int8Dtype()
    elif isinstance(dt, ShortType):
        return pd.Int16Dtype()
    elif isinstance(dt, IntegerType):
        return pd.Int32Dtype()
    elif isinstance(dt, LongType):
        return pd.Int64Dtype()
    elif isinstance(dt, FloatType):
        return pd.Float32Dtype()
    elif isinstance(dt, DoubleType):
        return pd.Float64Dtype()
    elif isinstance(dt, BooleanType):
        return pd.BooleanDtype()
    elif isinstance(dt, StringType):
        return pd.StringDtype()
    else:
        return None


@functools.lru_cache(maxsize=64)
def _create_converter_to_pandas(
    data_type: DataType,
    nullable: bool = True,
    *,
    timezone: Optional[str] = None,
    struct_in_pandas: Optional[str] = None,
    error_on_duplicated_field_names: bool = True,
    timestamp_utc_localized: bool = True,
    ndarray_as_list: bool = False,
    integer_object_nulls: bool = False,
) -> Callable[["pd.Series"], "pd.Series"]:
    """
    Create a converter of pandas Series that is created from Spark's Python objects,
    or `pyarrow.Table.to_pandas` method.

    Parameters
    ----------
    data_type : :class:`DataType`
        The data type corresponding to the pandas Series to be converted.
    nullable : bool, optional
        Whether the column is nullable or not. (default ``True``)
    timezone : str, optional
        The timezone to convert from. If there is a timestamp type, it's required.
    struct_in_pandas : str, optional
        How to handle struct type. If there is a struct type, it's required.
        When ``row``, :class:`Row` object will be used.
        When ``dict``, :class:`dict` will be used. If there are duplicated field names,
        The fields will be suffixed, like `a_0`, `a_1`.
        Must be one of: ``row``, ``dict``.
    error_on_duplicated_field_names : bool, optional
        Whether raise an exception when there are duplicated field names.
        (default ``True``)
    timestamp_utc_localized : bool, optional
        Whether the timestamp values are localized to UTC or not.
        The timestamp values from Arrow are localized to UTC,
        whereas the ones from `df.collect()` are localized to the local timezone.
    ndarray_as_list : bool, optional
        Whether `np.ndarray` is converted to a list or not (default ``False``).
    integer_object_nulls : bool, optional
        When True, means input series containing integers with nulls is cast to
        objects. It is usually generated by pa.Array.to_pandas(integer_object_nulls=Ture).

    Returns
    -------
    The converter of `pandas.Series`
    """
    import numpy as np
    import pandas as pd

    pandas_type = _to_corrected_pandas_type(data_type)

    if pandas_type is not None:
        if isinstance(data_type, IntegralType) and nullable:
            if integer_object_nulls:
                # pandas_type like np.int64 doesn't support nullable data
                # use Pandas extension type instead
                nullable_type = _to_corrected_pandas_ext_type(data_type)
            else:
                nullable_type = np.float64

            def correct_dtype(pser: pd.Series) -> pd.Series:
                if pser.isnull().any():
                    return pser.astype(nullable_type, copy=False)  # type: ignore[arg-type]
                else:
                    return pser.astype(pandas_type, copy=False)

        elif isinstance(data_type, BooleanType) and nullable:

            def correct_dtype(pser: pd.Series) -> pd.Series:
                if pser.isnull().any():
                    return pser.astype(object, copy=False)
                else:
                    return pser.astype(pandas_type, copy=False)

        elif isinstance(data_type, (TimestampType, TimestampLTZNanosType)):
            # TimestampLTZNanosType is the nanosecond-precision, timezone-aware timestamp; it is
            # localized to the session timezone exactly like TimestampType. Its pandas_type is
            # datetime64[ns] (see _to_corrected_pandas_type), so full resolution is preserved.
            assert timezone is not None

            def correct_dtype(pser: pd.Series) -> pd.Series:
                if not isinstance(pser.dtype, pd.DatetimeTZDtype):
                    pser = pser.astype(pandas_type, copy=False)
                pser = _check_series_convert_timestamps_local_tz(pser, timezone=timezone)
                if LooseVersion(pd.__version__) < "3.0.0":
                    return pser
                else:
                    return pser.astype(pandas_type, copy=False)

        else:

            def correct_dtype(pser: pd.Series) -> pd.Series:
                return pser.astype(pandas_type, copy=False)

        return correct_dtype

    def _converter(
        dt: DataType, _struct_in_pandas: Optional[str], _ndarray_as_list: bool
    ) -> Optional[Callable[[Any], Any]]:
        if isinstance(dt, ArrayType):
            _element_conv = _converter(dt.elementType, _struct_in_pandas, _ndarray_as_list)

            if _ndarray_as_list:
                if _element_conv is None:

                    def convert_array_ndarray_as_list(value: Any) -> Any:
                        # In Arrow Python UDF, ArrayType is converted to `np.ndarray`
                        # whereas a list is expected.
                        return list(value)

                else:
                    assert _element_conv is not None

                    def convert_array_ndarray_as_list(value: Any) -> Any:
                        # In Arrow Python UDF, ArrayType is converted to `np.ndarray`
                        # whereas a list is expected.
                        return [_element_conv(v) if v is not None else None for v in value]

                return convert_array_ndarray_as_list
            else:
                if _element_conv is None:
                    return None

                assert _element_conv is not None

                def convert_array_ndarray_as_ndarray(value: Any) -> Any:
                    if isinstance(value, np.ndarray):
                        # `pyarrow.Table.to_pandas` uses `np.ndarray`.
                        return np.array(
                            [_element_conv(v) if v is not None else None for v in value]
                        )
                    else:
                        # otherwise, `list` should be used.
                        return [_element_conv(v) if v is not None else None for v in value]

                return convert_array_ndarray_as_ndarray

        elif isinstance(dt, MapType):
            _key_conv = _converter(dt.keyType, _struct_in_pandas, _ndarray_as_list)
            _value_conv = _converter(dt.valueType, _struct_in_pandas, _ndarray_as_list)

            if _key_conv is None and _value_conv is None:

                def convert_map(value: Any) -> Any:
                    # `pyarrow.Table.to_pandas` uses `list` of key-value tuple.
                    # otherwise, `dict` should be used.
                    return dict(value)

            else:

                def convert_map(value: Any) -> Any:
                    if isinstance(value, list):
                        # `pyarrow.Table.to_pandas` uses `list` of key-value tuple.
                        return {
                            (_key_conv(k) if _key_conv is not None and k is not None else k): (
                                _value_conv(v) if _value_conv is not None and v is not None else v
                            )
                            for k, v in value
                        }
                    else:
                        # otherwise, `dict` should be used.
                        return {
                            (_key_conv(k) if _key_conv is not None and k is not None else k): (
                                _value_conv(v) if _value_conv is not None and v is not None else v
                            )
                            for k, v in value.items()
                        }

            return convert_map

        elif isinstance(dt, (StructType, SqlObjectType)):
            assert _struct_in_pandas is not None

            field_names = dt.names

            if error_on_duplicated_field_names and len(set(field_names)) != len(field_names):
                raise UnsupportedOperationException(
                    errorClass="DUPLICATED_FIELD_NAME_IN_ARROW_STRUCT",
                    messageParameters={"field_names": str(field_names)},
                )

            dedup_field_names = _dedup_names(field_names)

            field_convs = [
                _converter(f.dataType, _struct_in_pandas, _ndarray_as_list) for f in dt.fields
            ]

            if _struct_in_pandas == "row":
                if all(conv is None for conv in field_convs):

                    def convert_struct_as_row(value: Any) -> Any:
                        if isinstance(value, dict):
                            # `pyarrow.Table.to_pandas` uses `dict`.
                            _values = [
                                value.get(name, None) for i, name in enumerate(dedup_field_names)
                            ]
                            return _create_row(field_names, _values)
                        else:
                            # otherwise, `Row` should be used.
                            return _create_row(field_names, value)

                else:

                    def convert_struct_as_row(value: Any) -> Any:
                        if isinstance(value, dict):
                            # `pyarrow.Table.to_pandas` uses `dict`.
                            _values = [
                                conv(v) if conv is not None and v is not None else v
                                for conv, v in zip(
                                    field_convs,
                                    (value.get(name, None) for name in dedup_field_names),
                                )
                            ]
                            return _create_row(field_names, _values)
                        else:
                            # otherwise, `Row` should be used.
                            _values = [
                                conv(v) if conv is not None and v is not None else v
                                for conv, v in zip(field_convs, value)
                            ]
                            return _create_row(field_names, _values)

                return convert_struct_as_row

            elif _struct_in_pandas == "dict":
                if all(conv is None for conv in field_convs):

                    def convert_struct_as_dict(value: Any) -> Any:
                        if isinstance(value, dict):
                            # `pyarrow.Table.to_pandas` uses `dict`.
                            return {name: value.get(name, None) for name in dedup_field_names}
                        else:
                            # otherwise, `Row` should be used.
                            return dict(zip(dedup_field_names, value))

                else:

                    def convert_struct_as_dict(value: Any) -> Any:
                        if isinstance(value, dict):
                            # `pyarrow.Table.to_pandas` uses `dict`.
                            return {
                                name: conv(v) if conv is not None and v is not None else v
                                for name, conv, v in zip(
                                    dedup_field_names,
                                    field_convs,
                                    (value.get(name, None) for name in dedup_field_names),
                                )
                            }
                        else:
                            # otherwise, `Row` should be used.
                            return {
                                name: conv(v) if conv is not None and v is not None else v
                                for name, conv, v in zip(dedup_field_names, field_convs, value)
                            }

                return convert_struct_as_dict

            else:
                raise PySparkValueError(
                    errorClass="UNKNOWN_VALUE_FOR",
                    messageParameters={"var": str(_struct_in_pandas)},
                )

        elif isinstance(dt, (TimestampType, TimestampLTZNanosType)):
            assert timezone is not None

            local_tz: Union[datetime.tzinfo, str] = (
                datetime.timezone.utc if timestamp_utc_localized else _get_local_timezone()
            )

            def convert_timestamp(value: Any) -> Any:
                if isinstance(value, datetime.datetime) and value.tzinfo is not None:
                    ts = pd.Timestamp(value)
                else:
                    ts = pd.Timestamp(value).tz_localize(local_tz)
                return ts.tz_convert(timezone).tz_localize(None)

            return convert_timestamp

        elif isinstance(dt, (TimestampNTZType, TimestampNTZNanosType)):

            def convert_timestamp_ntz(value: Any) -> Any:
                return pd.Timestamp(value)

            return convert_timestamp_ntz

        elif isinstance(dt, UserDefinedType):
            udt: UserDefinedType = dt

            conv = _converter(udt.sqlType(), _struct_in_pandas="row", _ndarray_as_list=True)

            if conv is None:

                def convert_udt(value: Any) -> Any:
                    if hasattr(value, "__UDT__"):
                        assert isinstance(value.__UDT__, type(udt))
                        return value
                    else:
                        return udt.deserialize(value)

            else:

                def convert_udt(value: Any) -> Any:
                    if hasattr(value, "__UDT__"):
                        assert isinstance(value.__UDT__, type(udt))
                        return value
                    else:
                        return udt.deserialize(conv(value))

            return convert_udt

        elif isinstance(dt, VariantType):

            def convert_variant(value: Any) -> Any:
                if isinstance(value, VariantVal):
                    return value
                if (
                    isinstance(value, dict)
                    and all(key in value for key in ["value", "metadata"])
                    and all(isinstance(value[key], bytes) for key in ["value", "metadata"])
                ):
                    return VariantVal(value["value"], value["metadata"])
                else:
                    raise PySparkValueError(errorClass="MALFORMED_VARIANT")

            return convert_variant

        elif isinstance(dt, GeographyType):

            def convert_geography(value: Any) -> Any:
                if value is None:
                    return None
                elif (
                    isinstance(value, dict)
                    and all(key in value for key in ["wkb", "srid"])
                    and isinstance(value["wkb"], bytes)
                    and isinstance(value["srid"], int)
                ):
                    return Geography.fromWKB(value["wkb"], value["srid"])
                else:
                    raise PySparkValueError(errorClass="MALFORMED_GEOGRAPHY")

            return convert_geography

        elif isinstance(dt, GeometryType):

            def convert_geometry(value: Any) -> Any:
                if value is None:
                    return None
                elif (
                    isinstance(value, dict)
                    and all(key in value for key in ["wkb", "srid"])
                    and isinstance(value["wkb"], bytes)
                    and isinstance(value["srid"], int)
                ):
                    return Geometry.fromWKB(value["wkb"], value["srid"])
                else:
                    raise PySparkValueError(errorClass="MALFORMED_GEOMETRY")

            return convert_geometry

        elif isinstance(dt, FileType):

            def to_int(value: Any) -> Optional[int]:
                # Without integer_object_nulls, pandas gives an int64 field that has nulls as a
                # float: 5.0 for 5, and None for null. toPandas does not set the option; the
                # worker's Arrow-to-pandas route does.
                return None if value is None else int(value)

            def convert_file_ref(value: Any) -> Any:
                if value is None:
                    return None
                if isinstance(value, FileRef):
                    return value
                if (
                    isinstance(value, dict)
                    and "uri" in value
                    and (value["uri"] is None or isinstance(value["uri"], str))
                ):
                    return FileRef(
                        value["uri"],
                        to_int(value.get("offset")),
                        to_int(value.get("size")),
                        value.get("content_type"),
                        value.get("checksum"),
                        value.get("inline"),
                    )
                raise PySparkValueError(
                    errorClass="MALFORMED_FILE_REF.WRONG_TYPE",
                    messageParameters={
                        "expected": "FileRef or dict with 'uri'",
                        "actualType": type(value).__name__,
                    },
                )

            return convert_file_ref

        else:
            return None

    conv = _converter(data_type, struct_in_pandas, ndarray_as_list)
    if conv is not None:
        return lambda pser: pser.apply(lambda x: conv(x) if x is not None else None)
    else:
        return lambda pser: pser


def _udt_storage_type(dt: DataType) -> DataType:
    """The SQL type that stores ``dt``: the innermost ``sqlType()`` of a UDT, else ``dt`` itself."""
    while isinstance(dt, UserDefinedType):
        dt = dt.sqlType()
    return dt


def _is_missing_scalar(value: Any) -> bool:
    """Whether ``value`` is None or a scalar pandas missing marker (NaN, NaT, pd.NA)."""
    import pandas as pd

    return value is None or bool(pd.api.types.is_scalar(value) and pd.isna(value))


def _create_storage_value_check(dt: DataType) -> Callable[[Any], bool]:
    """
    Create a predicate telling whether a non-null value is already in the pandas representation of
    the SQL type ``dt``, as produced by :func:`_create_converter_to_pandas`, or in the equivalent
    plain Python form returned by ``UserDefinedType.serialize``.

    It tells a serialized UDT value from a user object, so containers and most scalars are matched
    by their exact type: an instance of a user-defined subclass, such as a namedtuple, is not a
    storage value. The types are resolved here, once per column, and not for each value.
    """
    import numpy as np
    import pandas as pd

    def nullable_check(data_type: DataType) -> Callable[[Any], bool]:
        check = _create_storage_value_check(data_type)
        return lambda value: value is None or check(value) or _is_missing_scalar(value)

    if isinstance(dt, UserDefinedType):
        check_storage = _create_storage_value_check(_udt_storage_type(dt))
        return lambda value: hasattr(value, "__UDT__") or check_storage(value)

    elif isinstance(dt, (StructType, SqlObjectType)):
        names = dt.names
        name_set = set(names)
        field_checks = [nullable_check(f.dataType) for f in dt.fields]

        def check_struct(value: Any) -> bool:
            if type(value) is dict:
                return value.keys() == name_set and all(
                    check(value[name]) for name, check in zip(names, field_checks)
                )
            return (
                type(value) in (tuple, Row)
                and len(value) == len(names)
                and all(check(v) for v, check in zip(value, field_checks))
            )

        return check_struct

    elif isinstance(dt, ArrayType):
        check_dtype = _create_storage_value_check(dt.elementType)
        check_element = nullable_check(dt.elementType)
        # An integer array with nulls is decoded to floats, whose values have to be checked.
        is_integral = isinstance(_udt_storage_type(dt.elementType), IntegralType)

        def check_array(value: Any) -> bool:
            if isinstance(value, np.ndarray):
                if value.ndim != 1:
                    return False
                if (
                    value.size > 0
                    and value.dtype != object
                    and not (is_integral and value.dtype.kind == "f")
                ):
                    # The elements share one type, so check a single value of it.
                    return check_dtype(value.dtype.type())
            elif type(value) is not list:
                return False
            return all(check_element(v) for v in value)

        return check_array

    elif isinstance(dt, MapType):
        check_key = _create_storage_value_check(dt.keyType)
        check_value = nullable_check(dt.valueType)

        def check_map(value: Any) -> bool:
            return type(value) is dict and all(
                check_key(k) and check_value(v) for k, v in value.items()
            )

        return check_map

    elif isinstance(dt, IntegralType):

        def check_integral(value: Any) -> bool:
            if type(value) is float or isinstance(value, np.floating):
                # pandas turns an integer column with nulls into floats.
                return math.isfinite(value) and float(value).is_integer()
            return type(value) is int or isinstance(value, np.integer)

        return check_integral

    elif isinstance(dt, YearMonthIntervalType):
        return lambda value: type(value) is int or isinstance(value, np.integer)
    elif isinstance(dt, (FloatType, DoubleType)):
        return lambda value: (
            type(value) in (float, int) or isinstance(value, (np.floating, np.integer))
        )
    elif isinstance(dt, BooleanType):
        return lambda value: type(value) is bool or isinstance(value, np.bool_)
    elif isinstance(dt, (StringType, CharType, VarcharType)):
        return lambda value: type(value) is str or isinstance(value, np.str_)
    elif isinstance(dt, BinaryType):
        return lambda value: type(value) in (bytes, bytearray) or isinstance(value, np.bytes_)
    elif isinstance(dt, DecimalType):
        return lambda value: isinstance(value, Decimal)
    elif isinstance(dt, DateType):
        # datetime.datetime is a subclass of datetime.date.
        return lambda value: type(value) is datetime.date
    elif isinstance(dt, TimeType):
        return lambda value: type(value) is datetime.time
    elif isinstance(dt, (TimestampType, TimestampNTZType, AnyTimestampNanoType)):
        return lambda value: isinstance(value, (datetime.datetime, pd.Timestamp, np.datetime64))
    elif isinstance(dt, DayTimeIntervalType):
        return lambda value: isinstance(value, (datetime.timedelta, pd.Timedelta, np.timedelta64))
    elif isinstance(dt, VariantType):
        return lambda value: isinstance(value, VariantVal)
    elif isinstance(dt, GeographyType):
        return lambda value: isinstance(value, Geography)
    elif isinstance(dt, GeometryType):
        return lambda value: isinstance(value, Geometry)
    elif isinstance(dt, FileType):
        return lambda value: (
            isinstance(value, FileRef)
            or (type(value) is dict and set(value).issubset(FileType.FIELDS))
        )
    else:
        return lambda value: False


@functools.lru_cache(maxsize=64)
def _create_converter_from_pandas(
    data_type: DataType,
    *,
    timezone: Optional[str] = None,
    error_on_duplicated_field_names: bool = True,
    ignore_unexpected_complex_type_values: bool = False,
    int_to_decimal_coercion_enabled: bool = False,
) -> Callable[["pd.Series"], "pd.Series"]:
    """
    Create a converter of pandas Series to create Spark DataFrame with Arrow optimization.

    Parameters
    ----------
    data_type : :class:`DataType`
        The data type corresponding to the pandas Series to be converted.
    timezone : str, optional
        The timezone to convert from. If there is a timestamp type, it's required.
    error_on_duplicated_field_names : bool, optional
        Whether raise an exception when there are duplicated field names.
        (default ``True``)
    ignore_unexpected_complex_type_values : bool, optional
        Whether ignore the case where unexpected values are given for complex types.
        If ``False``, each complex type expects:

        * array type: :class:`Iterable`
        * map type: :class:`dict`
        * struct type: :class:`dict` or :class:`tuple`

        and raise an AssertionError when the given value is not the expected type.
        If ``True``, just ignore and return the give value.
        (default ``False``)

    Returns
    -------
    The converter of `pandas.Series`
    """
    import numpy as np
    import pandas as pd

    if isinstance(data_type, (TimestampType, TimestampLTZNanosType)):
        # TimestampLTZNanosType is timezone-aware like TimestampType; the vectorized internal
        # conversion preserves the datetime64[ns] resolution, so nanoseconds survive to Arrow.
        assert timezone is not None

        def correct_timestamp(pser: pd.Series) -> pd.Series:
            return _check_series_convert_timestamps_internal(pser, timezone)

        return correct_timestamp

    elif isinstance(data_type, DecimalType):
        if int_to_decimal_coercion_enabled:
            # For decimal with low precision, e.g. pa.decimal128(1)
            # pa.Array.from_pandas(pd.Series([1,2,3])).cast(pa.decimal128(1)) fails with
            # ArrowInvalid: Precision is not great enough for the result.
            # It should be at least 19.
            # Here change it to
            # pa.Array.from_pandas(pd.Series([1,2,3]).apply(
            #     lambda x: Decimal(x))).cast(pa.decimal128(1))

            def convert_int_to_decimal(pser: pd.Series) -> pd.Series:
                if pd.api.types.is_integer_dtype(pser):
                    return pser.apply(lambda x: Decimal(x) if pd.notna(x) else None)
                else:
                    return pser

            return convert_int_to_decimal

        else:
            return lambda pser: pser

    def _converter(dt: DataType) -> Optional[Callable[[Any], Any]]:
        if isinstance(dt, ArrayType):
            _element_conv = _converter(dt.elementType)

            if ignore_unexpected_complex_type_values:
                if _element_conv is None:

                    def convert_array(value: Any) -> Any:
                        if isinstance(value, Iterable):
                            return list(value)
                        else:
                            return value

                else:
                    assert _element_conv is not None

                    def convert_array(value: Any) -> Any:
                        if isinstance(value, Iterable):
                            return [_element_conv(v) if v is not None else None for v in value]
                        else:
                            return value

            else:
                if _element_conv is None:

                    def convert_array(value: Any) -> Any:
                        return list(value)

                else:
                    assert _element_conv is not None

                    def convert_array(value: Any) -> Any:
                        # Iterable
                        return [_element_conv(v) if v is not None else None for v in value]

            return convert_array

        elif isinstance(dt, MapType):
            _key_conv = _converter(dt.keyType)
            _value_conv = _converter(dt.valueType)

            if ignore_unexpected_complex_type_values:
                if _key_conv is None and _value_conv is None:

                    def convert_map(value: Any) -> Any:
                        if isinstance(value, dict):
                            return list(value.items())
                        else:
                            return value

                else:

                    def convert_map(value: Any) -> Any:
                        if isinstance(value, dict):
                            return [
                                (
                                    _key_conv(k) if _key_conv is not None and k is not None else k,
                                    (
                                        _value_conv(v)
                                        if _value_conv is not None and v is not None
                                        else v
                                    ),
                                )
                                for k, v in value.items()
                            ]
                        else:
                            return value

            else:
                if _key_conv is None and _value_conv is None:

                    def convert_map(value: Any) -> Any:
                        # dict
                        return list(value.items())

                else:

                    def convert_map(value: Any) -> Any:
                        # dict
                        return [
                            (
                                _key_conv(k) if _key_conv is not None and k is not None else k,
                                _value_conv(v) if _value_conv is not None and v is not None else v,
                            )
                            for k, v in value.items()
                        ]

            return convert_map

        elif isinstance(dt, (StructType, SqlObjectType)):
            field_names = dt.names

            if error_on_duplicated_field_names and len(set(field_names)) != len(field_names):
                raise UnsupportedOperationException(
                    errorClass="DUPLICATED_FIELD_NAME_IN_ARROW_STRUCT",
                    messageParameters={"field_names": str(field_names)},
                )

            dedup_field_names = _dedup_names(field_names)

            field_convs = [_converter(f.dataType) for f in dt.fields]

            if ignore_unexpected_complex_type_values:
                if all(conv is None for conv in field_convs):

                    def convert_struct(value: Any) -> Any:
                        if isinstance(value, dict):
                            return {
                                name: value.get(key, None)
                                for name, key in zip(dedup_field_names, field_names)
                            }
                        elif isinstance(value, tuple):
                            return dict(zip(dedup_field_names, value))
                        else:
                            return value

                else:

                    def convert_struct(value: Any) -> Any:
                        if isinstance(value, dict):
                            return {
                                name: conv(v) if conv is not None and v is not None else v
                                for name, conv, v in zip(
                                    dedup_field_names,
                                    field_convs,
                                    (value.get(key, None) for key in field_names),
                                )
                            }
                        elif isinstance(value, tuple):
                            return {
                                name: conv(v) if conv is not None and v is not None else v
                                for name, conv, v in zip(dedup_field_names, field_convs, value)
                            }
                        else:
                            return value

            else:
                if all(conv is None for conv in field_convs):

                    def convert_struct(value: Any) -> Any:
                        if isinstance(value, dict):
                            return {
                                name: value.get(key, None)
                                for name, key in zip(dedup_field_names, field_names)
                            }
                        else:
                            # tuple
                            return dict(zip(dedup_field_names, value))

                else:

                    def convert_struct(value: Any) -> Any:
                        if isinstance(value, dict):
                            return {
                                name: conv(v) if conv is not None and v is not None else v
                                for name, conv, v in zip(
                                    dedup_field_names,
                                    field_convs,
                                    (value.get(key, None) for key in field_names),
                                )
                            }
                        else:
                            # tuple
                            return {
                                name: conv(v) if conv is not None and v is not None else v
                                for name, conv, v in zip(dedup_field_names, field_convs, value)
                            }

            return convert_struct

        elif isinstance(dt, TimestampLTZNanosType):
            assert timezone is not None

            def convert_timestamp_ltz_nanos(value: Any) -> Any:
                if isinstance(value, datetime.datetime) and value.tzinfo is not None:
                    ts = pd.Timestamp(value)
                else:
                    ts = pd.Timestamp(value).tz_localize(timezone)
                # Keep the tz-aware pandas.Timestamp so a nested LTZ nanosecond value retains its
                # sub-microsecond digits through the Arrow build (mirrors the nested NTZ path,
                # which is identity). to_pydatetime() would truncate to microseconds.
                return ts

            return convert_timestamp_ltz_nanos

        elif isinstance(dt, TimestampType):
            assert timezone is not None

            def convert_timestamp(value: Any) -> Any:
                if isinstance(value, datetime.datetime) and value.tzinfo is not None:
                    ts = pd.Timestamp(value)
                else:
                    ts = pd.Timestamp(value).tz_localize(timezone)
                return ts.to_pydatetime()

            return convert_timestamp

        elif isinstance(dt, UserDefinedType):
            udt: UserDefinedType = dt

            conv = _converter(udt.sqlType())
            storage_type = _udt_storage_type(udt)
            is_struct = isinstance(storage_type, (StructType, SqlObjectType))
            is_floating = isinstance(storage_type, (FloatType, DoubleType))
            is_storage_value = _create_storage_value_check(storage_type)

            def convert_udt(value: Any) -> Any:
                # The Arrow input of a Python worker does not carry the UDT, so a pandas UDF
                # receives UDT values in their serialized form, and may return them as they are,
                # next to instances of the user class.
                if hasattr(value, "__UDT__"):
                    sql_value = udt.serialize(value)
                elif (
                    value is pd.NA
                    or value is pd.NaT
                    or (
                        not is_floating
                        and isinstance(value, (float, np.floating))
                        and math.isnan(value)
                    )
                ):
                    # pandas fills missing rows with these, e.g. in an outer merge. A permissive
                    # serialize(), such as str(obj), would accept them. NaN is a value of a
                    # floating-point type.
                    return None
                elif is_struct and type(value) is dict and is_storage_value(value):
                    # A permissive serialize(), such as tuple(obj), would return the dict keys.
                    sql_value = value
                else:
                    # The user class may lack __UDT__, or even be the type that stores the UDT, so
                    # serialize() takes precedence.
                    try:
                        sql_value = udt.serialize(value)
                    except (
                        TypeError,
                        ValueError,
                        AttributeError,
                        KeyError,
                        IndexError,
                        AssertionError,
                    ) as e:
                        # These mean that serialize() did not get an instance of the user class,
                        # except for ValueError, by which it rejects an invalid instance. Only a
                        # NumPy array, the decoded form of an array, also causes a ValueError when
                        # it is unpacked or compared.
                        if isinstance(e, ValueError) and not isinstance(value, np.ndarray):
                            raise
                        if not is_storage_value(value):
                            raise
                        sql_value = value
                return conv(sql_value) if conv is not None and sql_value is not None else sql_value

            return convert_udt

        elif isinstance(dt, VariantType):

            def convert_variant(variant: Any) -> Any:
                assert isinstance(variant, VariantVal)
                return {"value": variant.value, "metadata": variant.metadata}

            return convert_variant

        elif isinstance(dt, GeographyType):

            def convert_geography(value: Any) -> Any:
                assert isinstance(value, Geography)
                return {"srid": value.srid, "wkb": value.wkb}

            return convert_geography

        elif isinstance(dt, GeometryType):

            def convert_geometry(value: Any) -> Any:
                assert isinstance(value, Geometry)
                return {"srid": value.srid, "wkb": value.wkb}

            return convert_geometry

        elif isinstance(dt, FileType):

            def convert_file_ref(value: Any) -> Any:
                # PyArrow's struct builder takes a dict keyed by field name, so a FileRef
                # becomes the dict of its fields, and a dict whose keys are all FILE field
                # names, with or without a uri, is passed on unchanged. A scalar pandas
                # missing marker (NaN, NaT, pd.NA) is returned as None: at the top level of
                # the series, the null mask built from the series then makes it a NULL FILE
                # value, and in a struct, array or map value, PyArrow stores the None as null.
                if value is None:
                    return None
                if isinstance(value, dict):
                    # PyArrow fills only the fields whose names match a key exactly and leaves
                    # the rest NULL, so a misspelled key would silently become a NULL field.
                    unknown = [str(k) for k in value if k not in FileType.FIELDS]
                    if unknown:
                        raise PySparkValueError(
                            errorClass="MALFORMED_FILE_REF.UNKNOWN_FIELD",
                            messageParameters={
                                "fields": ", ".join(unknown),
                                "expected": ", ".join(FileType.FIELDS),
                            },
                        )
                    return value
                # TODO: reject a value with neither a uri nor inline bytes with
                # MALFORMED_FILE_REF.EMPTY_VALUE, as the pickle path does. The check is deferred.
                if isinstance(value, FileRef):
                    return _file_ref_dict(value)
                if pd.api.types.is_scalar(value) and pd.isna(value):
                    return None
                raise PySparkValueError(
                    errorClass="MALFORMED_FILE_REF.WRONG_TYPE",
                    messageParameters={
                        "expected": "FileRef or dict keyed by FILE field names",
                        "actualType": type(value).__name__,
                    },
                )

            return convert_file_ref

        return None

    conv = _converter(data_type)
    if conv is not None:
        return lambda pser: pser.apply(lambda x: conv(x) if x is not None else None)
    else:
        return lambda pser: pser


def _dedup_names(names: List[str]) -> List[str]:
    if len(set(names)) == len(names):
        return names
    else:

        def _gen_dedup(_name: str) -> Callable[[], str]:
            _i = itertools.count()
            return lambda: f"{_name}_{next(_i)}"

        def _gen_identity(_name: str) -> Callable[[], str]:
            return lambda: _name

        gen_new_name = {
            name: _gen_dedup(name) if len(list(group)) > 1 else _gen_identity(name)
            for name, group in itertools.groupby(sorted(names))
        }
        return [gen_new_name[name]() for name in names]


def _deduplicate_field_names(dt: DataType) -> DataType:
    if isinstance(dt, (StructType, SqlObjectType)):
        dedup_field_names = _dedup_names(dt.names)

        return type(dt)(
            [
                StructField(
                    dedup_field_names[i],
                    _deduplicate_field_names(field.dataType),
                    nullable=field.nullable,
                )
                for i, field in enumerate(dt.fields)
            ]
        )
    elif isinstance(dt, ArrayType):
        return ArrayType(_deduplicate_field_names(dt.elementType), containsNull=dt.containsNull)
    elif isinstance(dt, MapType):
        return MapType(
            _deduplicate_field_names(dt.keyType),
            _deduplicate_field_names(dt.valueType),
            valueContainsNull=dt.valueContainsNull,
        )
    else:
        return dt


def _to_numpy_type(type: DataType) -> Optional["np.dtype"]:
    """Convert Spark data type to NumPy type."""
    import numpy as np

    if type == ByteType():
        return np.dtype("int8")
    elif type == ShortType():
        return np.dtype("int16")
    elif type == IntegerType():
        return np.dtype("int32")
    elif type == LongType():
        return np.dtype("int64")
    elif type == FloatType():
        return np.dtype("float32")
    elif type == DoubleType():
        return np.dtype("float64")
    elif type == TimestampType():
        return np.dtype("datetime64[us]")
    elif type == TimestampNTZType():
        return np.dtype("datetime64[us]")
    elif type == DayTimeIntervalType():
        return np.dtype("timedelta64[us]")
    return None


def convert_pandas_using_numpy_type(
    df: "PandasDataFrameLike", schema: StructType
) -> "PandasDataFrameLike":
    for field in schema.fields:
        if isinstance(
            field.dataType,
            (
                ByteType,
                ShortType,
                IntegerType,
                LongType,
                FloatType,
                DoubleType,
                TimestampType,
                TimestampNTZType,
                DayTimeIntervalType,
            ),
        ):
            np_type = _to_numpy_type(field.dataType)
            df[field.name] = df[field.name].astype(np_type)  # type: ignore[arg-type]
    return df
