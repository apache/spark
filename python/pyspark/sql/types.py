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

import base64
import calendar
import ctypes
import datetime
import decimal
import json
import math
import operator
import os
import re
import sys
import time
import uuid
from array import array
from collections import deque
from collections.abc import ItemsView, Iterable, KeysView, ValuesView
from enum import Enum
from functools import reduce
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ClassVar,
    Dict,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
    overload,
)

from pyspark.errors import (
    PySparkAttributeError,
    PySparkIndexError,
    PySparkKeyError,
    PySparkNotImplementedError,
    PySparkRuntimeError,
    PySparkTypeError,
    PySparkValueError,
)
from pyspark.serializers import CloudPickleSerializer
from pyspark.sql.geo_utils import (
    CartesianSpatialReferenceSystemMapper as _CartesianSRSMapper,
)
from pyspark.sql.geo_utils import (
    GeographicSpatialReferenceSystemMapper as _GeographicSRSMapper,
)
from pyspark.sql.utils import (
    IllegalArgumentException,
    StringConcat,
    escape_meta_characters,
    get_active_spark_context,
)
from pyspark.sql.variant_utils import VariantUtils
from pyspark.util import JVM_INT_MAX, is_remote_only

if TYPE_CHECKING:
    import numpy as np
    from py4j.java_gateway import GatewayClient, JavaClass, JavaGateway

T = TypeVar("T")
U = TypeVar("U")

__all__ = [
    "DataType",
    "NullType",
    "CharType",
    "StringType",
    "VarcharType",
    "BinaryType",
    "UuidType",
    "BooleanType",
    "DateType",
    "TimeType",
    "TimestampType",
    "TimestampNTZType",
    "TimestampNTZNanosType",
    "TimestampLTZNanosType",
    "DecimalType",
    "DoubleType",
    "Geography",
    "Geometry",
    "FloatType",
    "ByteType",
    "IntegerType",
    "LongType",
    "DayTimeIntervalType",
    "YearMonthIntervalType",
    "CalendarIntervalType",
    "Row",
    "ShortType",
    "ArrayType",
    "VectorDataType",
    "MapType",
    "StructField",
    "StructType",
    "SqlObjectType",
    "VariantType",
    "VariantVal",
    "GeographyType",
    "GeometryType",
    "FileType",
    "FileTypeMode",
    "FileRef",
]


class DataType:
    """Base class for data types."""

    def __repr__(self) -> str:
        return self.__class__.__name__ + "()"

    def __hash__(self) -> int:
        return hash(str(self))

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, self.__class__) and self.__dict__ == other.__dict__

    def __ne__(self, other: Any) -> bool:
        return not self.__eq__(other)

    @classmethod
    def typeName(cls) -> str:
        return cls.__name__[:-4].lower()

    def simpleString(self) -> str:
        return self.typeName()

    def jsonValue(self) -> Union[str, Dict[str, Any]]:
        return self.typeName()

    def json(self) -> str:
        return json.dumps(self.jsonValue(), separators=(",", ":"), sort_keys=True)

    def needConversion(self) -> bool:
        """
        Does this type needs conversion between Python object and internal SQL object.

        This is used to avoid the unnecessary conversion for ArrayType/MapType/StructType.
        """
        return False

    def toInternal(self, obj: Any) -> Any:
        """
        Converts a Python object into an internal SQL object.
        """
        return obj

    def fromInternal(self, obj: Any) -> Any:
        """
        Converts an internal SQL object into a native Python object.
        """
        return obj

    def _as_nullable(self) -> "DataType":
        return self

    @classmethod
    def fromDDL(cls, ddl: str) -> "DataType":
        """
        Creates :class:`DataType` for a given DDL-formatted string.

        .. versionadded:: 4.0.0

        Parameters
        ----------
        ddl : str
            DDL-formatted string representation of types, e.g.
            :class:`pyspark.sql.types.DataType.simpleString`, except that top level struct
            type can omit the ``struct<>`` for the compatibility reason with
            ``spark.createDataFrame`` and Python UDFs.

        Returns
        -------
        :class:`DataType`

        Examples
        --------
        Create a StructType by the corresponding DDL formatted string.

        >>> from pyspark.sql.types import DataType
        >>> DataType.fromDDL("b string, a int")
        StructType([StructField('b', StringType(), True), StructField('a', IntegerType(), True)])

        Create a single DataType by the corresponding DDL formatted string.

        >>> DataType.fromDDL("decimal(10,10)")
        DecimalType(10,10)

        Create a StructType by the legacy string format.

        >>> DataType.fromDDL("b: string, a: int")
        StructType([StructField('b', StringType(), True), StructField('a', IntegerType(), True)])
        """
        return _parse_datatype_string(ddl)

    @classmethod
    def _data_type_build_formatted_string(
        cls,
        dataType: "DataType",
        prefix: str,
        stringConcat: StringConcat,
        maxDepth: int,
    ) -> None:
        if isinstance(dataType, (ArrayType, StructType, SqlObjectType, MapType)):
            dataType._build_formatted_string(prefix, stringConcat, maxDepth - 1)

    # The method typeName() is not always the same as the Scala side.
    # Add this helper method to make TreeString() compatible with Scala side.
    @classmethod
    def _get_jvm_type_name(cls, dataType: "DataType") -> str:
        if isinstance(
            dataType,
            (
                DecimalType,
                CharType,
                VarcharType,
                DayTimeIntervalType,
                YearMonthIntervalType,
                TimeType,
                AnyTimestampNanoType,
                FileType,
            ),
        ):
            return dataType.simpleString()
        else:
            return dataType.typeName()


# This singleton pattern does not work with pickle, you will get
# another object after pickle and unpickle
class DataTypeSingleton(type):
    """Metaclass for DataType"""

    _instances: ClassVar[Dict[Type["DataTypeSingleton"], "DataTypeSingleton"]] = {}

    def __call__(cls: Type[T]) -> T:
        if cls not in cls._instances:  # type: ignore[attr-defined]
            cls._instances[cls] = super().__call__()  # type: ignore[misc, attr-defined]
        return cls._instances[cls]  # type: ignore[attr-defined]


class NullType(DataType, metaclass=DataTypeSingleton):
    """Null type.

    The data type representing None, used for the types that cannot be inferred.
    """

    @classmethod
    def typeName(cls) -> str:
        return "void"


class AtomicType(DataType):
    """An internal type used to represent everything that is not
    null, UDTs, arrays, structs, and maps."""


class NumericType(AtomicType):
    """Numeric data types."""


class IntegralType(NumericType, metaclass=DataTypeSingleton):
    """Integral data types."""

    pass


class FractionalType(NumericType):
    """Fractional data types."""


class StringType(AtomicType):
    """String data type.

    Parameters
    ----------
    collation : str
        name of the collation, default is UTF8_BINARY.
    """

    providerSpark = "spark"
    providerICU = "icu"
    providers = [providerSpark, providerICU]

    def __init__(self, collation: str = "UTF8_BINARY"):
        self.collation = collation

    @classmethod
    def collationProvider(cls, collationName: str) -> str:
        # TODO: do this properly like on the scala side
        if collationName.startswith("UTF8"):
            return StringType.providerSpark
        return StringType.providerICU

    def simpleString(self) -> str:
        if self.isUTF8BinaryCollation():
            return "string"

        return f"string collate {self.collation}"

    def jsonValue(self) -> str:
        return self.simpleString()

    def __repr__(self) -> str:
        return (
            "StringType()" if self.isUTF8BinaryCollation() else "StringType('%s')" % self.collation
        )

    def isUTF8BinaryCollation(self) -> bool:
        return self.collation == "UTF8_BINARY"


class CharType(AtomicType):
    """Char data type.

    A standalone collated ``CharType`` writes its collation inline in JSON. An older Python
    reader may accept only the ``char(n)`` prefix and silently drop the collation; a current reader
    is required to preserve it. Within a ``StructField``, schema JSON stores the collation in field
    metadata and emits an uncollated ``char(n)`` type so older readers can still read it.

    Parameters
    ----------
    length : int
        the length limitation.
    collation : str, optional
        name of the collation. Defaults to ``None``, which is distinct from explicitly specifying
        ``UTF8_BINARY``.
    """

    def __init__(self, length: int, collation: Optional[str] = None):
        self.length = length
        self.collation = collation

    def simpleString(self) -> str:
        if self.collation is None:
            return "char(%d)" % (self.length)

        return "char(%d) collate %s" % (self.length, self.collation)

    def jsonValue(self) -> str:
        return self.simpleString()

    def __repr__(self) -> str:
        if self.collation is None:
            return "CharType(%d)" % (self.length)

        return "CharType(%d, '%s')" % (self.length, self.collation)

    def isUTF8BinaryCollation(self) -> bool:
        return self.collation is None or self.collation == "UTF8_BINARY"


class VarcharType(AtomicType):
    """Varchar data type.

    A standalone collated ``VarcharType`` writes its collation inline in JSON. An older Python
    reader may accept only the ``varchar(n)`` prefix and silently drop the collation; a current
    reader is required to preserve it. Within a ``StructField``, schema JSON stores the collation
    in field metadata and emits an uncollated ``varchar(n)`` type so older readers can still
    read it.

    Parameters
    ----------
    length : int
        the length limitation.
    collation : str, optional
        name of the collation. Defaults to ``None``, which is distinct from explicitly specifying
        ``UTF8_BINARY``.
    """

    def __init__(self, length: int, collation: Optional[str] = None):
        self.length = length
        self.collation = collation

    def simpleString(self) -> str:
        if self.collation is None:
            return "varchar(%d)" % (self.length)

        return "varchar(%d) collate %s" % (self.length, self.collation)

    def jsonValue(self) -> str:
        return self.simpleString()

    def __repr__(self) -> str:
        if self.collation is None:
            return "VarcharType(%d)" % (self.length)

        return "VarcharType(%d, '%s')" % (self.length, self.collation)

    def isUTF8BinaryCollation(self) -> bool:
        return self.collation is None or self.collation == "UTF8_BINARY"


class BinaryType(AtomicType, metaclass=DataTypeSingleton):
    """Binary (byte array) data type."""

    pass


class UuidType(AtomicType, metaclass=DataTypeSingleton):
    """A 128-bit UUID, represented in Python by :class:`uuid.UUID`.

    Requires ``spark.sql.uuidType.enabled`` to be enabled for use in queries.

    .. versionadded:: 4.5.0
    """

    def needConversion(self) -> bool:
        return True

    def toInternal(self, obj: Optional[uuid.UUID]) -> Optional[bytes]:
        return None if obj is None else obj.bytes

    def fromInternal(self, obj: Optional[Union[bytes, bytearray]]) -> Optional[uuid.UUID]:
        return None if obj is None else uuid.UUID(bytes=bytes(obj))


class BooleanType(AtomicType, metaclass=DataTypeSingleton):
    """Boolean data type."""

    pass


class DatetimeType(AtomicType):
    """Super class of all datetime data type."""


class DateType(DatetimeType, metaclass=DataTypeSingleton):
    """Date (datetime.date) data type."""

    EPOCH_ORDINAL = datetime.datetime(1970, 1, 1).toordinal()

    def needConversion(self) -> bool:
        return True

    @overload
    def toInternal(self, d: datetime.date) -> int: ...

    @overload
    def toInternal(self, d: None) -> None: ...

    def toInternal(self, d: datetime.date | None) -> int | None:
        if d is not None:
            return d.toordinal() - self.EPOCH_ORDINAL
        return None

    @overload
    def fromInternal(self, v: int) -> datetime.date: ...

    @overload
    def fromInternal(self, v: None) -> None: ...

    def fromInternal(self, v: int | None) -> datetime.date | None:
        if v is not None:
            return datetime.date.fromordinal(v + self.EPOCH_ORDINAL)
        return None


class AnyTimeType(DatetimeType):
    """A TIME type of any valid precision."""

    pass


class TimeType(AnyTimeType):
    """
    Time (datetime.time) data type.

    .. versionadded:: 4.1.0
    """

    def __init__(self, precision: int = 6):
        self.precision = precision

    def needConversion(self) -> bool:
        return True

    @overload
    def toInternal(self, t: datetime.time) -> int: ...

    @overload
    def toInternal(self, t: None) -> None: ...

    def toInternal(self, t: datetime.time | None) -> int | None:
        if t is not None:
            return (
                t.hour * 3_600_000_000_000
                + t.minute * 60_000_000_000
                + t.second * 1_000_000_000
                + t.microsecond * 1_000
            )
        return None

    @overload
    def fromInternal(self, nano: int) -> datetime.time: ...

    @overload
    def fromInternal(self, nano: None) -> None: ...

    def fromInternal(self, nano: int | None) -> datetime.time | None:
        if nano is not None:
            hours, remainder = divmod(nano, 3_600_000_000_000)
            minutes, remainder = divmod(remainder, 60_000_000_000)
            seconds, remainder = divmod(remainder, 1_000_000_000)
            microseconds = remainder // 1_000
            return datetime.time(hours, minutes, seconds, microseconds)
        return None

    def simpleString(self) -> str:
        return "time(%d)" % (self.precision)

    def jsonValue(self) -> str:
        return "time(%d)" % (self.precision)

    def __repr__(self) -> str:
        return "TimeType(%d)" % (self.precision)


class TimestampType(DatetimeType, metaclass=DataTypeSingleton):
    """Timestamp (datetime.datetime) data type."""

    def needConversion(self) -> bool:
        return True

    @overload
    def toInternal(self, dt: datetime.datetime) -> int: ...

    @overload
    def toInternal(self, dt: None) -> None: ...

    def toInternal(self, dt: datetime.datetime | None) -> int | None:
        if dt is not None:
            seconds = (
                calendar.timegm(dt.utctimetuple()) if dt.tzinfo else time.mktime(dt.timetuple())
            )
            return int(seconds) * 1000000 + dt.microsecond
        return None

    @overload
    def fromInternal(self, ts: int) -> datetime.datetime: ...

    @overload
    def fromInternal(self, ts: None) -> None: ...

    def fromInternal(self, ts: int | None) -> datetime.datetime | None:
        if ts is not None:
            # using int to avoid precision loss in float
            return datetime.datetime.fromtimestamp(ts // 1000000).replace(microsecond=ts % 1000000)
        return None


class TimestampNTZType(DatetimeType, metaclass=DataTypeSingleton):
    """Timestamp (datetime.datetime) data type without timezone information."""

    def needConversion(self) -> bool:
        return True

    @classmethod
    def typeName(cls) -> str:
        return "timestamp_ntz"

    @overload
    def toInternal(self, dt: datetime.datetime) -> int: ...

    @overload
    def toInternal(self, dt: None) -> None: ...

    def toInternal(self, dt: datetime.datetime | None) -> int | None:
        if dt is not None:
            seconds = calendar.timegm(dt.timetuple())
            return int(seconds) * 1000000 + dt.microsecond
        return None

    @overload
    def fromInternal(self, ts: int) -> datetime.datetime: ...

    @overload
    def fromInternal(self, ts: None) -> None: ...

    def fromInternal(self, ts: int | None) -> datetime.datetime | None:
        if ts is not None:
            # using int to avoid precision loss in float
            return datetime.datetime.fromtimestamp(ts // 1000000, datetime.timezone.utc).replace(
                microsecond=ts % 1000000, tzinfo=None
            )
        return None


class AnyTimestampNanoType(DatetimeType):
    """
    Super class of the nanosecond-capable timestamp data types
    :class:`TimestampNTZNanosType` and :class:`TimestampLTZNanosType`.

    .. versionadded:: 4.4.0
    """

    MIN_PRECISION: int = 7
    MAX_PRECISION: int = 9
    DEFAULT_PRECISION: int = 9
    # Precision of the standard microsecond timestamp types, which the parameterized DDL / JSON
    # type names also accept (``timestamp_ntz(6)`` / ``timestamp_ltz(6)``).
    MICROS_PRECISION: int = 6

    # Set by each subclass to the SQL type name used in the DDL / JSON representation, e.g.
    # "timestamp_ntz". Also used, upper-cased, in the invalid-precision error message.
    _sqlTypeName: str = ""

    def __init__(self, precision: int = DEFAULT_PRECISION):
        # Reject non-integer precision (e.g. 7.5 or float("nan")), which would otherwise slip
        # through the range comparison below. operator.index accepts any integer-like value
        # (including a NumPy integer) and rejects the rest with a TypeError.
        try:
            precision = operator.index(precision)
        except TypeError:
            raise PySparkValueError(
                errorClass="INVALID_TIMESTAMP_PRECISION",
                messageParameters={
                    "precision": repr(precision),
                    "type": self._sqlTypeName.upper(),
                },
            )
        if precision < self.MIN_PRECISION or precision > self.MAX_PRECISION:
            raise PySparkValueError(
                errorClass="INVALID_TIMESTAMP_PRECISION",
                messageParameters={
                    "precision": str(precision),
                    "type": self._sqlTypeName.upper(),
                },
            )
        self.precision = precision

    def needConversion(self) -> bool:
        return True

    def simpleString(self) -> str:
        return "%s(%d)" % (self._sqlTypeName, self.precision)

    def jsonValue(self) -> str:
        return "%s(%d)" % (self._sqlTypeName, self.precision)

    def __repr__(self) -> str:
        return "%s(%d)" % (type(self).__name__, self.precision)

    def typeName(self) -> str:  # type: ignore[override]
        # Instance-level override of the DataType.typeName classmethod, whose default would derive
        # "timestampntznanos" from the class name. Return simpleString() so the public type name
        # carries the precision and matches the JVM (e.g. timestamp_ntz(9)), so callers such as
        # df.schema["ts"].dataType.typeName() and assertSchemaEqual see a sensible name.
        return self.simpleString()


class TimestampNTZNanosType(AnyTimestampNanoType):
    """Timestamp (datetime.datetime) data type without timezone information, with
    nanosecond-capable fractional-second precision (7 to 9 digits).

    Parameters
    ----------
    precision : int, optional
        Number of digits of fractional seconds, one of 7, 8 or 9 (default: 9).

    Notes
    -----
    These types are behind the ``spark.sql.timestampNanosTypes.enabled`` preview flag (disabled
    by default); using them while it is off raises an error.

    ``datetime.datetime`` is microsecond-resolution, so values crossing the Python boundary as
    ``datetime.datetime`` -- :meth:`DataFrame.collect`, :meth:`DataFrame.toLocalIterator`, and
    classic (``useArrow=False``) Python UDF arguments -- are truncated to microseconds, as are
    ``datetime.datetime`` values supplied to :meth:`SparkSession.createDataFrame` from Python
    lists/rows. Arrow-optimized Python UDFs (``useArrow=True``) instead carry the value on the
    Arrow path described below. The value stored by Spark keeps full precision; only this Python
    boundary is microsecond-resolution. A ``map`` with keys of this type that differ only below a
    microsecond would collapse to one entry, so that conversion raises rather than silently
    dropping an entry.

    Arrow-based conversion -- :meth:`DataFrame.toPandas` and
    :meth:`SparkSession.createDataFrame` from a pandas ``DataFrame`` with Arrow enabled
    (``spark.sql.execution.arrow.pyspark.enabled``), including the Spark Connect data path --
    carries the value as an Arrow ``timestamp[ns]`` and preserves full nanosecond precision
    (pandas ``datetime64[ns]``); input with more digits than the declared precision is floored to
    it. Because that Arrow encoding counts nanoseconds since the epoch in
    a 64-bit integer, values outside the ``datetime64[ns]`` range (roughly the years 1677 to 2262)
    cannot be carried on this path. With Arrow disabled, :meth:`DataFrame.toPandas` falls back to
    :meth:`DataFrame.collect` and, like it, truncates to microseconds.

    .. versionadded:: 4.4.0
    """

    _sqlTypeName = "timestamp_ntz"

    @overload
    def toInternal(self, dt: datetime.datetime) -> int: ...

    @overload
    def toInternal(self, dt: None) -> None: ...

    def toInternal(self, dt: datetime.datetime | None) -> int | None:
        # Mirrors TimestampNTZType.toInternal: the value is on the UTC grid and carries no zone.
        if dt is not None:
            seconds = calendar.timegm(dt.timetuple())
            return int(seconds) * 1000000 + dt.microsecond
        return None

    @overload
    def fromInternal(self, ts: int) -> datetime.datetime: ...

    @overload
    def fromInternal(self, ts: None) -> None: ...

    def fromInternal(self, ts: int | None) -> datetime.datetime | None:
        if ts is not None:
            # using int to avoid precision loss in float
            return datetime.datetime.fromtimestamp(ts // 1000000, datetime.timezone.utc).replace(
                microsecond=ts % 1000000, tzinfo=None
            )
        return None


class TimestampLTZNanosType(AnyTimestampNanoType):
    """Timestamp (datetime.datetime) data type with local timezone semantics, with
    nanosecond-capable fractional-second precision (7 to 9 digits).

    Parameters
    ----------
    precision : int, optional
        Number of digits of fractional seconds, one of 7, 8 or 9 (default: 9).

    Notes
    -----
    Carries the same microsecond-only Python boundary as :class:`TimestampNTZNanosType`; see the
    notes there.

    .. versionadded:: 4.4.0
    """

    _sqlTypeName = "timestamp_ltz"

    @overload
    def toInternal(self, dt: datetime.datetime) -> int: ...

    @overload
    def toInternal(self, dt: None) -> None: ...

    def toInternal(self, dt: datetime.datetime | None) -> int | None:
        # Mirrors TimestampType.toInternal: an aware value is converted through UTC, a naive one
        # is interpreted in the local time zone.
        if dt is not None:
            seconds = (
                calendar.timegm(dt.utctimetuple()) if dt.tzinfo else time.mktime(dt.timetuple())
            )
            return int(seconds) * 1000000 + dt.microsecond
        return None

    @overload
    def fromInternal(self, ts: int) -> datetime.datetime: ...

    @overload
    def fromInternal(self, ts: None) -> None: ...

    def fromInternal(self, ts: int | None) -> datetime.datetime | None:
        if ts is not None:
            # using int to avoid precision loss in float
            return datetime.datetime.fromtimestamp(ts // 1000000).replace(microsecond=ts % 1000000)
        return None


class DecimalType(FractionalType):
    """Decimal (decimal.Decimal) data type.

    The DecimalType must have fixed precision (the maximum total number of digits)
    and scale (the number of digits on the right of dot). For example, (5, 2) can
    support the value from [-999.99 to 999.99].

    The precision can be up to 38, the scale must be less or equal to precision.

    When creating a DecimalType, the default precision and scale is (10, 0). When inferring
    schema from decimal.Decimal objects, it will be DecimalType(38, 18).

    Parameters
    ----------
    precision : int, optional
        the maximum (i.e. total) number of digits (default: 10)
    scale : int, optional
        the number of digits on right side of dot. (default: 0)
    """

    def __init__(self, precision: int = 10, scale: int = 0):
        self.precision = precision
        self.scale = scale
        self.hasPrecisionInfo = True  # this is a public API

    def simpleString(self) -> str:
        return "decimal(%d,%d)" % (self.precision, self.scale)

    def jsonValue(self) -> str:
        return "decimal(%d,%d)" % (self.precision, self.scale)

    def __repr__(self) -> str:
        return "DecimalType(%d,%d)" % (self.precision, self.scale)


class DoubleType(FractionalType, metaclass=DataTypeSingleton):
    """Double data type, representing double precision floats."""

    pass


class FloatType(FractionalType, metaclass=DataTypeSingleton):
    """Float data type, representing single precision floats."""

    pass


class SpatialType(AtomicType):
    """Super class of all spatial data types: GeographyType and GeometryType."""

    # Mixed SRID value and the corresponding CRS for geospatial types (Geometry and Geography).
    # These values represent a geospatial type that can hold different SRID values per row.
    MIXED_SRID = -1
    MIXED_CRS = "SRID:ANY"


class GeographyType(SpatialType):
    """
    The data type representing GEOGRAPHY values which are spatial objects, as defined in the Open
    Geospatial Consortium (OGC) Simple Feature Access specification
    (https://portal.ogc.org/files/?artifact_id=25355), with a geographic coordinate system.

    .. versionadded:: 4.1.0
    """

    # The default coordinate reference system (CRS) value and the default edge interpolation
    # algorithm used for geographies, as specified by the Parquet, Delta, and Iceberg
    # specifications. If CRS or algorithm values are omitted, they should default to these.
    DEFAULT_CRS = "OGC:CRS84"
    DEFAULT_ALG = "SPHERICAL"
    DEFAULT_SRID = 4326

    def __init__(self, srid: int | str):
        # Special string value "ANY" is used to represent the mixed SRID GEOGRAPHY type.
        if srid == "ANY":
            self.srid = GeographyType.MIXED_SRID
            self._crs = GeographyType.MIXED_CRS
        # Otherwise, the parameterized GEOGRAPHY type requires a valid integer SRID value.
        elif not isinstance(srid, int) or (crs := _GeographicSRSMapper.get_string_id(srid)) is None:
            raise IllegalArgumentException(
                errorClass="ST_INVALID_SRID_VALUE",
                messageParameters={
                    "srid": str(srid),
                },
            )
        else:
            self.srid = srid
            self._crs = crs
        self._alg = GeographyType.DEFAULT_ALG

    @classmethod
    def _from_crs(cls, crs: str, alg: str) -> "GeographyType":
        # Algorithm value must be validated, although only SPHERICAL is supported currently.
        if alg != cls.DEFAULT_ALG:
            raise IllegalArgumentException(
                errorClass="ST_INVALID_ALGORITHM_VALUE",
                messageParameters={
                    "alg": str(alg),
                },
            )
        # Special CRS value "SRID:ANY" is used to represent the mixed SRID GEOGRAPHY type.
        # Note: unlike the actual CRS values, the special "SRID:ANY" value is case-insensitive.
        if crs.lower() == cls.MIXED_CRS.lower():
            return GeographyType("ANY")
        # Otherwise, JSON parsing for the GEOGRAPHY type requires a valid CRS value.
        srid = _GeographicSRSMapper.get_srid(crs)
        if srid is None:
            raise IllegalArgumentException(
                errorClass="ST_INVALID_CRS_VALUE",
                messageParameters={
                    "crs": str(crs),
                },
            )
        geography = GeographyType(srid)
        geography._crs = crs
        geography._alg = alg
        return geography

    # Equality of GEOGRAPHY types depends on the SRID and the algorithm only, as on the JVM side:
    # the type parsed from "EPSG:4326" and the type constructed from SRID 4326 are the same type,
    # although each keeps the CRS spelling it was created with for its JSON representation.

    def __eq__(self, other: Any) -> bool:
        return (
            isinstance(other, self.__class__)
            and self.srid == other.srid
            and self._alg == other._alg
        )

    def __hash__(self) -> int:
        return hash((self.__class__.__name__, self.srid, self._alg))

    def simpleString(self) -> str:
        if self.srid == GeographyType.MIXED_SRID:
            # The mixed SRID type is displayed with a special string value "ANY".
            return "geography(any)"
        else:
            # The fixed SRID type is displayed with the appropriate SRID value.
            return f"geography({self.srid})"

    def __repr__(self) -> str:
        if self.srid == GeographyType.MIXED_SRID:
            # The mixed SRID type is displayed with a special string value "ANY".
            return "GeographyType(ANY)"
        else:
            # The fixed SRID type is displayed with the appropriate SRID value.
            return f"GeographyType({self.srid})"

    def jsonValue(self) -> Union[str, Dict[str, Any]]:
        # The JSON representation always uses the CRS and algorithm value.
        return f"geography({self._crs}, {self._alg})"

    def needConversion(self) -> bool:
        return True

    def fromInternal(self, obj: Dict) -> Optional["Geography"]:
        if obj is None or not all(key in obj for key in ["srid", "bytes"]):
            return None
        return Geography(obj["bytes"], obj["srid"])

    def toInternal(self, geography: Any) -> Any:
        if geography is None:
            return None
        assert isinstance(geography, Geography)
        return {"srid": geography.srid, "wkb": geography.wkb}


class GeometryType(SpatialType):
    """
    The data type representing GEOMETRY values which are spatial objects, as defined in the Open
    Geospatial Consortium (OGC) Simple Feature Access specification
    (https://portal.ogc.org/files/?artifact_id=25355), with a Cartesian coordinate system.

    Parameters
    ----------
    srid : int or str
        The Spatial Reference System Identifier (SRID) value for the GEOMETRY.

    .. versionadded:: 4.1.0
    """

    # The default coordinate reference system (CRS) value used for geometries, as specified by the
    # Parquet, Delta, and Iceberg specifications. If CRS is omitted, it should default to this.
    DEFAULT_CRS = "OGC:CRS84"
    DEFAULT_SRID = 4326

    """ The constructor for the GEOMETRY type can accept either a single valid geometric integer
    SRID value, or a special string value "ANY" used to represent a mixed SRID GEOMETRY type."""

    def __init__(self, srid: int | str):
        # Special string value "ANY" is used to represent the mixed SRID GEOMETRY type.
        if srid == "ANY":
            self.srid = GeometryType.MIXED_SRID
            self._crs = GeometryType.MIXED_CRS
        # Otherwise, the parameterized GEOMETRY type requires a valid integer SRID value.
        elif not isinstance(srid, int) or (crs := _CartesianSRSMapper.get_string_id(srid)) is None:
            raise IllegalArgumentException(
                errorClass="ST_INVALID_SRID_VALUE",
                messageParameters={
                    "srid": str(srid),
                },
            )
        # If the SRID is valid, initialize the GEOMETRY type with the corresponding CRS value.
        else:
            self.srid = srid
            self._crs = crs

    """ JSON parsing logic for the GEOMETRY type relies on the CRS value, instead of the SRID.
    The method can accept either a single valid geometric string CRS value, or a special case
    insensitive string value "SRID:ANY" used to represent a mixed SRID GEOMETRY type."""

    @classmethod
    def _from_crs(cls, crs: str) -> "GeometryType":
        # Special CRS value "SRID:ANY" is used to represent the mixed SRID GEOMETRY type.
        # Note: unlike the actual CRS values, the special "SRID:ANY" value is case-insensitive.
        if crs.lower() == cls.MIXED_CRS.lower():
            return GeometryType("ANY")
        # Otherwise, JSON parsing for the GEOMETRY type requires a valid CRS value.
        srid = _CartesianSRSMapper.get_srid(crs)
        if srid is None:
            raise IllegalArgumentException(
                errorClass="ST_INVALID_CRS_VALUE",
                messageParameters={
                    "crs": str(crs),
                },
            )
        geometry = GeometryType(srid)
        geometry._crs = crs
        return geometry

    # Equality of GEOMETRY types depends on the SRID only, as on the JVM side: the type parsed
    # from "EPSG:4326" and the type constructed from SRID 4326 are the same type, although each
    # keeps the CRS spelling it was created with for its JSON representation.

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, self.__class__) and self.srid == other.srid

    def __hash__(self) -> int:
        return hash((self.__class__.__name__, self.srid))

    def simpleString(self) -> str:
        if self.srid == GeometryType.MIXED_SRID:
            # The mixed SRID type is displayed with a special string value "ANY".
            return "geometry(any)"
        else:
            # The fixed SRID type is displayed with the appropriate SRID value.
            return f"geometry({self.srid})"

    def __repr__(self) -> str:
        if self.srid == GeometryType.MIXED_SRID:
            # The mixed SRID type is displayed with a special string value "ANY".
            return "GeometryType(ANY)"
        else:
            # The fixed SRID type is displayed with the appropriate SRID value.
            return f"GeometryType({self.srid})"

    def jsonValue(self) -> Union[str, Dict[str, Any]]:
        # The JSON representation always uses the CRS value.
        return f"geometry({self._crs})"

    def needConversion(self) -> bool:
        return True

    def fromInternal(self, obj: Dict) -> Optional["Geometry"]:
        if obj is None or not all(key in obj for key in ["srid", "bytes"]):
            return None
        return Geometry(obj["bytes"], obj["srid"])

    def toInternal(self, geometry: Any) -> Any:
        if geometry is None:
            return None
        assert isinstance(geometry, Geometry)
        return {"srid": geometry.srid, "wkb": geometry.wkb}


class ByteType(IntegralType):
    """Byte data type, representing signed 8-bit integers."""

    def simpleString(self) -> str:
        return "tinyint"


class IntegerType(IntegralType):
    """Int data type, representing signed 32-bit integers."""

    def simpleString(self) -> str:
        return "int"


class LongType(IntegralType):
    """Long data type, representing signed 64-bit integers.

    If the values are beyond the range of [-9223372036854775808, 9223372036854775807],
    please use :class:`DecimalType`.
    """

    def simpleString(self) -> str:
        return "bigint"


class ShortType(IntegralType):
    """Short data type, representing signed 16-bit integers."""

    def simpleString(self) -> str:
        return "smallint"


class AnsiIntervalType(AtomicType):
    """The interval type which conforms to the ANSI SQL standard."""

    pass


class DayTimeIntervalType(AnsiIntervalType):
    """DayTimeIntervalType (datetime.timedelta)."""

    DAY = 0
    HOUR = 1
    MINUTE = 2
    SECOND = 3

    _fields = {
        DAY: "day",
        HOUR: "hour",
        MINUTE: "minute",
        SECOND: "second",
    }

    _inverted_fields = dict(zip(_fields.values(), _fields.keys()))

    def __init__(self, startField: Optional[int] = None, endField: Optional[int] = None):
        if startField is None and endField is None:
            # Default matched to scala side.
            startField = DayTimeIntervalType.DAY
            endField = DayTimeIntervalType.SECOND
        elif startField is not None and endField is None:
            endField = startField

        fields = DayTimeIntervalType._fields
        if startField not in fields.keys() or endField not in fields.keys():
            raise PySparkRuntimeError(
                errorClass="INVALID_INTERVAL_CASTING",
                messageParameters={"start_field": str(startField), "end_field": str(endField)},
            )
        self.startField = startField
        self.endField = endField

    def _str_repr(self) -> str:
        fields = DayTimeIntervalType._fields
        start_field_name = fields[self.startField]
        end_field_name = fields[self.endField]
        if start_field_name == end_field_name:
            return "interval %s" % start_field_name
        else:
            return "interval %s to %s" % (start_field_name, end_field_name)

    simpleString = _str_repr

    jsonValue = _str_repr

    def __repr__(self) -> str:
        return "%s(%d, %d)" % (type(self).__name__, self.startField, self.endField)

    def needConversion(self) -> bool:
        return True

    def toInternal(self, dt: datetime.timedelta) -> Optional[int]:
        if dt is not None:
            return (((dt.days * 86400) + dt.seconds) * 1_000_000) + dt.microseconds

    def fromInternal(self, micros: int) -> Optional[datetime.timedelta]:
        if micros is not None:
            return datetime.timedelta(microseconds=micros)


class YearMonthIntervalType(AnsiIntervalType):
    """YearMonthIntervalType, represents year-month intervals of the SQL standard

    Notes
    -----
    This data type doesn't support collection: df.collect/take/head.
    """

    YEAR = 0
    MONTH = 1

    _fields = {
        YEAR: "year",
        MONTH: "month",
    }

    _inverted_fields = dict(zip(_fields.values(), _fields.keys()))

    def __init__(self, startField: Optional[int] = None, endField: Optional[int] = None):
        if startField is None and endField is None:
            # Default matched to scala side.
            startField = YearMonthIntervalType.YEAR
            endField = YearMonthIntervalType.MONTH
        elif startField is not None and endField is None:
            endField = startField

        fields = YearMonthIntervalType._fields
        if startField not in fields.keys() or endField not in fields.keys():
            raise PySparkRuntimeError(
                errorClass="INVALID_INTERVAL_CASTING",
                messageParameters={"start_field": str(startField), "end_field": str(endField)},
            )
        self.startField = startField
        self.endField = endField

    def _str_repr(self) -> str:
        fields = YearMonthIntervalType._fields
        start_field_name = fields[self.startField]
        end_field_name = fields[self.endField]
        if start_field_name == end_field_name:
            return "interval %s" % start_field_name
        else:
            return "interval %s to %s" % (start_field_name, end_field_name)

    simpleString = _str_repr

    jsonValue = _str_repr

    def needConversion(self) -> bool:
        # If PYSPARK_YM_INTERVAL_LEGACY is not set, needConversion is true,
        # 'df.collect' fails with PySparkNotImplementedError;
        # otherwise, no conversion is needed, and 'df.collect' returns the internal integers.
        return not os.environ.get("PYSPARK_YM_INTERVAL_LEGACY") == "1"

    def toInternal(self, obj: Any) -> Any:
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "YearMonthIntervalType.toInternal"},
        )

    def fromInternal(self, obj: Any) -> Any:
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "YearMonthIntervalType.fromInternal"},
        )

    def __repr__(self) -> str:
        return "%s(%d, %d)" % (type(self).__name__, self.startField, self.endField)


class CalendarIntervalType(DataType, metaclass=DataTypeSingleton):
    """The data type representing calendar intervals.

    The calendar interval is stored internally in three components:
    - an integer value representing the number of `months` in this interval.
    - an integer value representing the number of `days` in this interval.
    - a long value representing the number of `microseconds` in this interval.
    """

    @classmethod
    def typeName(cls) -> str:
        return "interval"

    def needConversion(self) -> bool:
        return True

    def toInternal(self, obj: Any) -> Any:
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "CalendarIntervalType.toInternal"},
        )

    def fromInternal(self, obj: Any) -> Any:
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "CalendarIntervalType.fromInternal"},
        )


class VectorDataType(DataType):
    """A fixed-dimension vector of non-null floating-point coordinates.

    .. versionadded:: 4.5.0

    Parameters
    ----------
    elementType : :class:`FloatType` or :class:`DoubleType`
        The type of each coordinate.
    dimension : int
        The number of coordinates, from 1 through 16384.

    Notes
    -----
    This type describes schemas only. Non-null vector values are not yet supported.
    Parsing ``VECTOR(dimension, elementType)`` in DDL requires ``spark.sql.vectorType.enabled``.

    The name matches the Scala class. In Scala, ``VectorType`` already refers to MLlib's vector
    type in ``org.apache.spark.ml.linalg.SQLDataTypes``.

    Examples
    --------
    >>> from pyspark.sql.types import FloatType, VectorDataType
    >>> VectorDataType(FloatType(), 768).simpleString()
    'vector(768,float)'
    """

    MAX_DIMENSION = 16384

    def __init__(self, elementType: DataType, dimension: int):
        if not isinstance(elementType, (FloatType, DoubleType)):
            raise PySparkTypeError(
                errorClass="NOT_EXPECTED_TYPE",
                messageParameters={
                    "arg_name": "elementType",
                    "expected_type": "FloatType or DoubleType",
                    "arg_type": type(elementType).__name__,
                },
            )
        if not isinstance(dimension, int) or isinstance(dimension, bool):
            raise PySparkTypeError(
                errorClass="NOT_EXPECTED_TYPE",
                messageParameters={
                    "arg_name": "dimension",
                    "expected_type": "int",
                    "arg_type": type(dimension).__name__,
                },
            )
        if not 1 <= dimension <= self.MAX_DIMENSION:
            raise PySparkValueError(
                errorClass="VALUE_NOT_BETWEEN",
                messageParameters={
                    "arg_name": "dimension",
                    "min": "1",
                    "max": str(self.MAX_DIMENSION),
                },
            )
        self.elementType = elementType
        self.dimension = dimension

    def simpleString(self) -> str:
        return f"vector({self.dimension},{self.elementType.simpleString()})"

    class _TypeName:
        """Keep the class name generic and include both parameters on instances, as on the JVM."""

        def __get__(
            self, instance: Optional["VectorDataType"], owner: Type["VectorDataType"]
        ) -> Callable[[], str]:
            return instance.simpleString if instance is not None else lambda: "vector"

    typeName = _TypeName()

    def __repr__(self) -> str:
        return f"VectorDataType({self.elementType!r}, {self.dimension})"

    def jsonValue(self) -> Dict[str, Any]:
        return {
            "type": "vector",
            "elementType": self.elementType.jsonValue(),
            "dimension": self.dimension,
        }

    def needConversion(self) -> bool:
        return True

    def toInternal(self, obj: Any) -> None:
        if obj is not None:
            raise PySparkNotImplementedError(
                errorClass="NOT_IMPLEMENTED",
                messageParameters={"feature": "Conversion of non-null VECTOR values"},
            )

    fromInternal = toInternal


class ArrayType(DataType):
    """Array data type.

    Parameters
    ----------
    elementType : :class:`DataType`
        :class:`DataType` of each element in the array.
    containsNull : bool, optional
        whether the array can contain null (None) values.

    Examples
    --------
    >>> from pyspark.sql.types import ArrayType, StringType, StructField, StructType

    The below example demonstrates how to create class:`ArrayType`:

    >>> arr = ArrayType(StringType())

    The array can contain null (None) values by default:

    >>> ArrayType(StringType()) == ArrayType(StringType(), True)
    True
    >>> ArrayType(StringType(), False) == ArrayType(StringType())
    False
    """

    def __init__(self, elementType: DataType, containsNull: bool = True):
        assert isinstance(elementType, DataType), "elementType %s should be an instance of %s" % (
            elementType,
            DataType,
        )
        self.elementType = elementType
        self.containsNull = containsNull

    def simpleString(self) -> str:
        return "array<%s>" % self.elementType.simpleString()

    def _as_nullable(self) -> "ArrayType":
        return ArrayType(self.elementType._as_nullable(), containsNull=True)

    def toNullable(self) -> "ArrayType":
        """
        Returns the same data type but set all nullability fields are true
        (`StructField.nullable`, `ArrayType.containsNull`, and `MapType.valueContainsNull`).

        .. versionadded:: 4.0.0

        Returns
        -------
        :class:`ArrayType`

        Examples
        --------
        Example 1: Simple nullability conversion

        >>> ArrayType(IntegerType(), containsNull=False).toNullable()
        ArrayType(IntegerType(), True)

        Example 2: Nested nullability conversion

        >>> ArrayType(
        ...     StructType([
        ...         StructField("b", IntegerType(), nullable=False),
        ...         StructField("c", ArrayType(IntegerType(), containsNull=False))
        ...     ]),
        ...     containsNull=False
        ... ).toNullable()
        ArrayType(StructType([StructField('b', IntegerType(), True),
        StructField('c', ArrayType(IntegerType(), True), True)]), True)
        """
        return self._as_nullable()

    def __repr__(self) -> str:
        return "ArrayType(%s, %s)" % (self.elementType, str(self.containsNull))

    def jsonValue(self) -> Dict[str, Any]:
        return {
            "type": self.typeName(),
            "elementType": self.elementType.jsonValue(),
            "containsNull": self.containsNull,
        }

    @classmethod
    def fromJson(
        cls,
        json: Dict[str, Any],
        fieldPath: str = "",
        collationsMap: Optional[Dict[str, str]] = None,
        charVarcharCollationsMap: Optional[Dict[str, str]] = None,
        remainingCharVarcharPaths: Optional[Set[str]] = None,
        inStructField: bool = False,
    ) -> "ArrayType":
        elementType = _parse_datatype_json_value(
            json["elementType"],
            _append_field_to_path(fieldPath, "element"),
            collationsMap,
            charVarcharCollationsMap,
            remainingCharVarcharPaths,
            inStructField,
        )
        return ArrayType(elementType, json["containsNull"])

    def needConversion(self) -> bool:
        return self.elementType.needConversion()

    def toInternal(self, obj: List[Optional[T]]) -> List[Optional[T]]:
        if not self.needConversion():
            return obj
        return obj and [self.elementType.toInternal(v) for v in obj]

    def fromInternal(self, obj: List[Optional[T]]) -> List[Optional[T]]:
        if not self.needConversion():
            return obj
        return obj and [self.elementType.fromInternal(v) for v in obj]

    def _build_formatted_string(
        self,
        prefix: str,
        stringConcat: StringConcat,
        maxDepth: int = JVM_INT_MAX,
    ) -> None:
        if maxDepth > 0:
            stringConcat.append(
                f"{prefix}-- element: {DataType._get_jvm_type_name(self.elementType)} "
                + f"(containsNull = {str(self.containsNull).lower()})\n"
            )
            DataType._data_type_build_formatted_string(
                self.elementType, f"{prefix}    |", stringConcat, maxDepth
            )


class MapType(DataType):
    """Map data type.

    Parameters
    ----------
    keyType : :class:`DataType`
        :class:`DataType` of the keys in the map.
    valueType : :class:`DataType`
        :class:`DataType` of the values in the map.
    valueContainsNull : bool, optional
        indicates whether values can contain null (None) values.

    Notes
    -----
    Keys in a map data type are not allowed to be null (None).

    Examples
    --------
    >>> from pyspark.sql.types import IntegerType, FloatType, MapType, StringType

    The below example demonstrates how to create class:`MapType`:

    >>> map_type = MapType(StringType(), IntegerType())

    The values of the map can contain null (``None``) values by default:

    >>> (MapType(StringType(), IntegerType())
    ...        == MapType(StringType(), IntegerType(), True))
    True
    >>> (MapType(StringType(), IntegerType(), False)
    ...        == MapType(StringType(), FloatType()))
    False
    """

    def __init__(self, keyType: DataType, valueType: DataType, valueContainsNull: bool = True):
        assert isinstance(keyType, DataType), "keyType %s should be an instance of %s" % (
            keyType,
            DataType,
        )
        assert isinstance(valueType, DataType), "valueType %s should be an instance of %s" % (
            valueType,
            DataType,
        )
        self.keyType = keyType
        self.valueType = valueType
        self.valueContainsNull = valueContainsNull

    def simpleString(self) -> str:
        return "map<%s,%s>" % (self.keyType.simpleString(), self.valueType.simpleString())

    def _as_nullable(self) -> "MapType":
        return MapType(
            self.keyType._as_nullable(), self.valueType._as_nullable(), valueContainsNull=True
        )

    def toNullable(self) -> "MapType":
        """
        Returns the same data type but set all nullability fields are true
        (`StructField.nullable`, `ArrayType.containsNull`, and `MapType.valueContainsNull`).

        .. versionadded:: 4.0.0

        Returns
        -------
        :class:`MapType`

        Examples
        --------
        Example 1: Simple nullability conversion

        >>> MapType(IntegerType(), StringType(), valueContainsNull=False).toNullable()
        MapType(IntegerType(), StringType(), True)

        Example 2: Nested nullability conversion

        >>> MapType(
        ...     StringType(),
        ...     MapType(
        ...         IntegerType(),
        ...         ArrayType(IntegerType(), containsNull=False),
        ...         valueContainsNull=False
        ...     ),
        ...     valueContainsNull=False
        ... ).toNullable()
        MapType(StringType(), MapType(IntegerType(), ArrayType(IntegerType(), True), True), True)
        """
        return self._as_nullable()

    def __repr__(self) -> str:
        return "MapType(%s, %s, %s)" % (self.keyType, self.valueType, str(self.valueContainsNull))

    def jsonValue(self) -> Dict[str, Any]:
        return {
            "type": self.typeName(),
            "keyType": self.keyType.jsonValue(),
            "valueType": self.valueType.jsonValue(),
            "valueContainsNull": self.valueContainsNull,
        }

    @classmethod
    def fromJson(
        cls,
        json: Dict[str, Any],
        fieldPath: str = "",
        collationsMap: Optional[Dict[str, str]] = None,
        charVarcharCollationsMap: Optional[Dict[str, str]] = None,
        remainingCharVarcharPaths: Optional[Set[str]] = None,
        inStructField: bool = False,
    ) -> "MapType":
        keyType = _parse_datatype_json_value(
            json["keyType"],
            _append_field_to_path(fieldPath, "key"),
            collationsMap,
            charVarcharCollationsMap,
            remainingCharVarcharPaths,
            inStructField,
        )
        valueType = _parse_datatype_json_value(
            json["valueType"],
            _append_field_to_path(fieldPath, "value"),
            collationsMap,
            charVarcharCollationsMap,
            remainingCharVarcharPaths,
            inStructField,
        )
        return MapType(
            keyType,
            valueType,
            json["valueContainsNull"],
        )

    def needConversion(self) -> bool:
        return self.keyType.needConversion() or self.valueType.needConversion()

    def toInternal(self, obj: Dict[T, Optional[U]]) -> Dict[T, Optional[U]]:
        if not self.needConversion():
            return obj
        return obj and dict(
            (self.keyType.toInternal(k), self.valueType.toInternal(v)) for k, v in obj.items()
        )

    def fromInternal(self, obj: Dict[T, Optional[U]]) -> Dict[T, Optional[U]]:
        if not self.needConversion():
            return obj
        return obj and dict(
            (self.keyType.fromInternal(k), self.valueType.fromInternal(v)) for k, v in obj.items()
        )

    def _build_formatted_string(
        self,
        prefix: str,
        stringConcat: StringConcat,
        maxDepth: int = JVM_INT_MAX,
    ) -> None:
        if maxDepth > 0:
            stringConcat.append(f"{prefix}-- key: {DataType._get_jvm_type_name(self.keyType)}\n")
            DataType._data_type_build_formatted_string(
                self.keyType, f"{prefix}    |", stringConcat, maxDepth
            )
            stringConcat.append(
                f"{prefix}-- value: {DataType._get_jvm_type_name(self.valueType)} "
                + f"(valueContainsNull = {str(self.valueContainsNull).lower()})\n"
            )
            DataType._data_type_build_formatted_string(
                self.valueType, f"{prefix}    |", stringConcat, maxDepth
            )


class StructField(DataType):
    """A field in :class:`StructType`.

    Parameters
    ----------
    name : str
        name of the field.
    dataType : :class:`DataType`
        :class:`DataType` of the field.
    nullable : bool, optional
        whether the field can be null (None) or not.
    metadata : dict, optional
        a dict from string to simple type that can be toInternald to JSON automatically

    Examples
    --------
    >>> from pyspark.sql.types import StringType, StructField
    >>> (StructField("f1", StringType(), True)
    ...      == StructField("f1", StringType(), True))
    True
    >>> (StructField("f1", StringType(), True)
    ...      == StructField("f2", StringType(), True))
    False
    """

    def __init__(
        self,
        name: str,
        dataType: DataType,
        nullable: bool = True,
        metadata: Optional[Dict[str, Any]] = None,
    ):
        assert isinstance(dataType, DataType), "dataType %s should be an instance of %s" % (
            dataType,
            DataType,
        )
        assert isinstance(name, str), "field name %s should be a string" % (name)
        self.name = name
        self.dataType = dataType
        self.nullable = nullable
        self.metadata = metadata or {}

    def simpleString(self) -> str:
        return "%s:%s" % (self.name, self.dataType.simpleString())

    def __repr__(self) -> str:
        return "StructField('%s', %s, %s)" % (self.name, self.dataType, str(self.nullable))

    def jsonValue(self) -> Dict[str, Any]:
        if _CHAR_VARCHAR_COLLATIONS_METADATA_KEY in self.metadata:
            raise PySparkTypeError(
                errorClass="INVALID_CHAR_VARCHAR_COLLATION_METADATA.RESERVED_METADATA_KEY",
                messageParameters={"metadataKey": _CHAR_VARCHAR_COLLATIONS_METADATA_KEY},
            )
        string_metadata = self.getCollationMetadata()
        char_varchar_metadata = self.getCharVarcharCollationMetadata()
        metadata = dict(self.metadata)
        if string_metadata:
            metadata[_COLLATIONS_METADATA_KEY] = string_metadata
        if char_varchar_metadata:
            metadata[_CHAR_VARCHAR_COLLATIONS_METADATA_KEY] = char_varchar_metadata

        return {
            "name": self.name,
            "type": self._dataTypeJsonValue(string_metadata, char_varchar_metadata),
            "nullable": self.nullable,
            "metadata": metadata,
        }

    def _dataTypeJsonValue(
        self,
        string_metadata: Dict[str, str],
        char_varchar_metadata: Dict[str, str],
    ) -> Union[str, Dict[str, Any]]:
        # An external file in a field is the plain "file", the form of a schema written without a
        # mode. Only the field's own type and its array and map types are visited, as in
        # `removeCollations`, since a nested struct writes its own fields.
        def hasExternalFile(dt: DataType) -> bool:
            if isinstance(dt, ArrayType):
                return hasExternalFile(dt.elementType)
            elif isinstance(dt, MapType):
                return hasExternalFile(dt.keyType) or hasExternalFile(dt.valueType)
            else:
                return isinstance(dt, FileType) and dt.mode == FileTypeMode.EXTERNAL

        if not string_metadata and not char_varchar_metadata:
            if not hasExternalFile(self.dataType):
                return self.dataType.jsonValue()

        def removeCollations(dt: DataType) -> DataType:
            # Only recurse into map and array types as any child struct type
            # will have already been processed.
            if isinstance(dt, ArrayType):
                return ArrayType(removeCollations(dt.elementType), dt.containsNull)
            elif isinstance(dt, MapType):
                return MapType(
                    removeCollations(dt.keyType),
                    removeCollations(dt.valueType),
                    dt.valueContainsNull,
                )
            elif isinstance(dt, VarcharType):
                return VarcharType(dt.length)
            elif isinstance(dt, CharType):
                return CharType(dt.length)
            elif isinstance(dt, StringType):
                return StringType()
            else:
                return dt

        def fileTypeJson(dt: DataType) -> Union[str, Dict[str, Any]]:
            if isinstance(dt, ArrayType):
                return {
                    "type": dt.typeName(),
                    "elementType": fileTypeJson(dt.elementType),
                    "containsNull": dt.containsNull,
                }
            elif isinstance(dt, MapType):
                return {
                    "type": dt.typeName(),
                    "keyType": fileTypeJson(dt.keyType),
                    "valueType": fileTypeJson(dt.valueType),
                    "valueContainsNull": dt.valueContainsNull,
                }
            elif isinstance(dt, FileType) and dt.mode == FileTypeMode.EXTERNAL:
                return "file"
            else:
                return dt.jsonValue()

        # As we want to be backwards compatible we should remove all collations information from the
        # json and only keep that information in the metadata.
        dataType = (
            removeCollations(self.dataType)
            if string_metadata or char_varchar_metadata
            else self.dataType
        )
        if not hasExternalFile(dataType):
            return dataType.jsonValue()
        return fileTypeJson(dataType)

    @classmethod
    def fromJson(cls, json: Dict[str, Any]) -> "StructField":
        metadata = json.get("metadata")
        collationsMap = _parse_collation_metadata_map(metadata, _COLLATIONS_METADATA_KEY)
        charVarcharCollationsMap = _parse_collation_metadata_map(
            metadata, _CHAR_VARCHAR_COLLATIONS_METADATA_KEY
        )
        if metadata:
            metadata = {
                key: value
                for key, value in metadata.items()
                if key not in (_COLLATIONS_METADATA_KEY, _CHAR_VARCHAR_COLLATIONS_METADATA_KEY)
            }

        remaining: Set[str] = set(charVarcharCollationsMap)
        parsed_type = _parse_datatype_json_value(
            json["type"],
            json["name"],
            collationsMap,
            charVarcharCollationsMap,
            remaining,
            inStructField=True,
        )
        if remaining:
            raise PySparkTypeError(
                errorClass="INVALID_CHAR_VARCHAR_COLLATION_METADATA.UNRECOGNIZED_PATH",
                messageParameters={"fieldPath": min(remaining)},
            )

        return StructField(
            json["name"],
            parsed_type,
            json.get("nullable", True),
            metadata,
        )

    def getCollationsMap(self, metadata: Dict[str, Any]) -> Dict[str, str]:
        """Return STRING-only collations from ``__COLLATIONS`` in field metadata.

        CHAR/VARCHAR collations are stored separately and are not returned here.
        Use :meth:`getCharVarcharCollationsMap` for ``__CHAR_VARCHAR_COLLATIONS``.
        """
        return _parse_collation_metadata_map(metadata, _COLLATIONS_METADATA_KEY)

    def getCharVarcharCollationsMap(self, metadata: Dict[str, Any]) -> Dict[str, str]:
        """Return CHAR/VARCHAR collations from ``__CHAR_VARCHAR_COLLATIONS`` metadata."""
        return _parse_collation_metadata_map(metadata, _CHAR_VARCHAR_COLLATIONS_METADATA_KEY)

    def getCollationMetadata(self) -> Dict[str, str]:
        """Return field paths and collations for plain STRING types."""
        return self._getCollationMetadata(self._isCollatedPlainString)

    def getCharVarcharCollationMetadata(self) -> Dict[str, str]:
        """Return field paths and collations for CHAR/VARCHAR types."""
        return self._getCollationMetadata(self._isCollatedCharVarchar)

    def _getCollationMetadata(self, include: Callable[[DataType], bool]) -> Dict[str, str]:
        def visitRecursively(dt: DataType, fieldPath: str) -> None:
            if isinstance(dt, ArrayType):
                processDataType(dt.elementType, _append_field_to_path(fieldPath, "element"))
            elif isinstance(dt, MapType):
                processDataType(dt.keyType, _append_field_to_path(fieldPath, "key"))
                processDataType(dt.valueType, _append_field_to_path(fieldPath, "value"))
            elif include(dt):
                collationMetadata[fieldPath] = self.schemaCollationValue(dt)

        def processDataType(dt: DataType, fieldPath: str) -> None:
            if include(dt):
                collationMetadata[fieldPath] = self.schemaCollationValue(dt)
            else:
                visitRecursively(dt, fieldPath)

        collationMetadata: Dict[str, str] = {}
        visitRecursively(self.dataType, self.name)
        return collationMetadata

    def _isCollatedCharVarchar(self, dt: DataType) -> bool:
        return isinstance(dt, (CharType, VarcharType)) and dt.collation is not None

    def _isCollatedPlainString(self, dt: DataType) -> bool:
        return isinstance(dt, StringType) and not dt.isUTF8BinaryCollation()

    def schemaCollationValue(self, dt: DataType) -> str:
        assert isinstance(dt, (StringType, CharType, VarcharType))
        assert dt.collation is not None
        collationName = dt.collation
        provider = StringType.collationProvider(collationName)
        return f"{provider}.{collationName}"

    def needConversion(self) -> bool:
        return self.dataType.needConversion()

    def toInternal(self, obj: T) -> T:
        return self.dataType.toInternal(obj)

    def fromInternal(self, obj: T) -> T:
        return self.dataType.fromInternal(obj)

    def typeName(self) -> str:  # type: ignore[override]
        raise PySparkTypeError(
            errorClass="INVALID_TYPENAME_CALL",
            messageParameters={},
        )

    def _build_formatted_string(
        self,
        prefix: str,
        stringConcat: StringConcat,
        maxDepth: int = JVM_INT_MAX,
    ) -> None:
        if maxDepth > 0:
            stringConcat.append(
                f"{prefix}-- {escape_meta_characters(self.name)}: "
                + f"{DataType._get_jvm_type_name(self.dataType)} "
                + f"(nullable = {str(self.nullable).lower()})\n"
            )
            DataType._data_type_build_formatted_string(
                self.dataType, f"{prefix}    |", stringConcat, maxDepth
            )


class StructType(DataType):
    """Struct type, consisting of a list of :class:`StructField`.

    This is the data type representing a :class:`Row`.

    Iterating a :class:`StructType` will iterate over its :class:`StructField`\\s.
    A contained :class:`StructField` can be accessed by its name or position.

    Examples
    --------
    >>> from pyspark.sql.types import *
    >>> struct1 = StructType([StructField("f1", StringType(), True)])
    >>> struct1["f1"]
    StructField('f1', StringType(), True)
    >>> struct1[0]
    StructField('f1', StringType(), True)

    >>> struct1 = StructType([StructField("f1", StringType(), True)])
    >>> struct2 = StructType([StructField("f1", StringType(), True)])
    >>> struct1 == struct2
    True
    >>> struct1 = StructType([StructField("f1", CharType(10), True)])
    >>> struct2 = StructType([StructField("f1", CharType(10), True)])
    >>> struct1 == struct2
    True
    >>> struct1 = StructType([StructField("f1", VarcharType(10), True)])
    >>> struct2 = StructType([StructField("f1", VarcharType(10), True)])
    >>> struct1 == struct2
    True
    >>> struct1 = StructType([StructField("f1", StringType(), True)])
    >>> struct2 = StructType([StructField("f1", StringType(), True),
    ...     StructField("f2", IntegerType(), False)])
    >>> struct1 == struct2
    False

    The below example demonstrates how to create a DataFrame based on a struct created
    using class:`StructType` and class:`StructField`:

    >>> data = [("Alice", ["Java", "Scala"]), ("Bob", ["Python", "Scala"])]
    >>> schema = StructType([
    ...     StructField("name", StringType()),
    ...     StructField("languagesSkills", ArrayType(StringType())),
    ... ])
    >>> df = spark.createDataFrame(data=data, schema=schema)
    >>> df.printSchema()
    root
     |-- name: string (nullable = true)
     |-- languagesSkills: array (nullable = true)
     |    |-- element: string (containsNull = true)
    >>> df.show()
    +-----+---------------+
    | name|languagesSkills|
    +-----+---------------+
    |Alice|  [Java, Scala]|
    |  Bob|[Python, Scala]|
    +-----+---------------+
    """

    def __init__(self, fields: Optional[List[StructField]] = None):
        if not fields:
            self.fields = []
            self.names = []
        else:
            self.fields = fields
            self.names = [f.name for f in fields]
            assert all(isinstance(f, StructField) for f in fields), (
                "fields should be a list of StructField"
            )
        # Precalculated list of fields that need conversion with fromInternal/toInternal functions
        self._needConversion = [f.needConversion() for f in self]
        self._needSerializeAnyField = any(self._needConversion)

    @overload
    def add(
        self,
        field: str,
        data_type: Union[str, DataType],
        nullable: bool = True,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> "StructType": ...

    @overload
    def add(self, field: StructField) -> "StructType": ...

    def add(
        self,
        field: Union[str, StructField],
        data_type: Optional[Union[str, DataType]] = None,
        nullable: bool = True,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> "StructType":
        """
        Construct a :class:`StructType` by adding new elements to it, to define the schema.
        The method accepts either:

            a) A single parameter which is a :class:`StructField` object.
            b) Between 2 and 4 parameters as (name, data_type, nullable (optional),
               metadata(optional). The data_type parameter may be either a String or a
               :class:`DataType` object.

        Parameters
        ----------
        field : str or :class:`StructField`
            Either the name of the field or a :class:`StructField` object
        data_type : :class:`DataType`, optional
            If present, the DataType of the :class:`StructField` to create
        nullable : bool, optional
            Whether the field to add should be nullable (default True)
        metadata : dict, optional
            Any additional metadata (default None)

        Returns
        -------
        :class:`StructType`

        Examples
        --------
        >>> from pyspark.sql.types import IntegerType, StringType, StructField, StructType
        >>> struct1 = StructType().add("f1", StringType(), True).add("f2", StringType(), True, None)
        >>> struct2 = StructType([StructField("f1", StringType(), True),
        ...     StructField("f2", StringType(), True, None)])
        >>> struct1 == struct2
        True
        >>> struct1 = StructType().add(StructField("f1", StringType(), True))
        >>> struct2 = StructType([StructField("f1", StringType(), True)])
        >>> struct1 == struct2
        True
        >>> struct1 = StructType().add("f1", "string", True)
        >>> struct2 = StructType([StructField("f1", StringType(), True)])
        >>> struct1 == struct2
        True
        """
        if isinstance(field, StructField):
            self.fields.append(field)
            self.names.append(field.name)
        else:
            if isinstance(field, str) and data_type is None:
                raise PySparkValueError(
                    errorClass="ARGUMENT_REQUIRED",
                    messageParameters={
                        "arg_name": "data_type",
                        "condition": "passing name of struct_field to create",
                    },
                )

            if isinstance(data_type, str):
                data_type_f = _parse_datatype_json_value(data_type)
            else:
                data_type_f = data_type
            self.fields.append(StructField(field, data_type_f, nullable, metadata))
            self.names.append(field)
        # Precalculated list of fields that need conversion with fromInternal/toInternal functions
        self._needConversion = [f.needConversion() for f in self]
        self._needSerializeAnyField = any(self._needConversion)
        return self

    def __iter__(self) -> Iterator[StructField]:
        """Iterate the fields"""
        return iter(self.fields)

    def __len__(self) -> int:
        """Return the number of fields."""
        return len(self.fields)

    def __getitem__(self, key: Union[str, int]) -> StructField:
        """Access fields by name or slice."""
        if isinstance(key, str):
            for field in self:
                if field.name == key:
                    return field
            raise PySparkKeyError(errorClass="KEY_NOT_EXISTS", messageParameters={"key": str(key)})
        elif isinstance(key, int):
            try:
                return self.fields[key]
            except IndexError:
                raise PySparkIndexError(
                    errorClass="INDEX_OUT_OF_RANGE",
                    messageParameters={"arg_name": "StructType", "index": str(key)},
                )
        elif isinstance(key, slice):
            return StructType(self.fields[key])
        else:
            raise PySparkTypeError(
                errorClass="NOT_EXPECTED_TYPE",
                messageParameters={
                    "expected_type": "int, slice or str",
                    "arg_name": "key",
                    "arg_type": type(key).__name__,
                },
            )

    def simpleString(self) -> str:
        return "struct<%s>" % (",".join(f.simpleString() for f in self))

    def _as_nullable(self) -> "StructType":
        fields = []
        for field in self.fields:
            fields.append(
                StructField(
                    field.name,
                    field.dataType._as_nullable(),
                    nullable=True,
                    metadata=field.metadata,
                )
            )
        return StructType(fields)

    def toNullable(self) -> "StructType":
        """
        Returns the same data type but set all nullability fields are true
        (`StructField.nullable`, `ArrayType.containsNull`, and `MapType.valueContainsNull`).

        .. versionadded:: 4.0.0

        Returns
        -------
        :class:`StructType`

        Examples
        --------
        Example 1: Simple nullability conversion

        >>> StructType([StructField("a", IntegerType(), nullable=False)]).toNullable()
        StructType([StructField('a', IntegerType(), True)])

        Example 2: Nested nullability conversion

        >>> StructType([
        ...     StructField("a",
        ...         StructType([
        ...             StructField("b", IntegerType(), nullable=False),
        ...             StructField("c", StructType([
        ...                 StructField("d", IntegerType(), nullable=False)
        ...             ]))
        ...         ]),
        ...         nullable=False)
        ... ]).toNullable()
        StructType([StructField('a', StructType([StructField('b', IntegerType(), True),
        StructField('c', StructType([StructField('d', IntegerType(), True)]), True)]), True)])
        """
        return self._as_nullable()

    def __repr__(self) -> str:
        return "StructType([%s])" % ", ".join(str(field) for field in self)

    def jsonValue(self) -> Dict[str, Any]:
        return {"type": self.typeName(), "fields": [f.jsonValue() for f in self]}

    @classmethod
    def fromJson(cls, json: Dict[str, Any]) -> "StructType":
        """
        Constructs :class:`StructType` from a schema defined in JSON format.

        Below is a JSON schema it must adhere to::

            {
              "title":"StructType",
              "description":"Schema of StructType in json format",
              "type":"object",
              "properties":{
                 "fields":{
                    "description":"Array of struct fields",
                    "type":"array",
                    "items":{
                        "type":"object",
                        "properties":{
                           "name":{
                              "description":"Name of the field",
                              "type":"string"
                           },
                           "type":{
                              "description": "Type of the field. Can either be
                                              another nested StructType or primitive type",
                              "type":"object/string"
                           },
                           "nullable":{
                              "description":"If nulls are allowed",
                              "type":"boolean"
                           },
                           "metadata":{
                              "description":"Additional metadata to supply",
                              "type":"object"
                           },
                           "required":[
                              "name",
                              "type",
                              "nullable",
                              "metadata"
                           ]
                        }
                   }
                }
             }
           }

        Parameters
        ----------
        json : dict or a dict-like object e.g. JSON object
            This "dict" must have "fields" key that returns an array of fields
            each of which must have specific keys (name, type, nullable, metadata).

        Returns
        -------
        :class:`StructType`

        Examples
        --------
        >>> json_str = '''
        ...  {
        ...      "fields": [
        ...          {
        ...              "metadata": {},
        ...              "name": "Person",
        ...              "nullable": true,
        ...              "type": {
        ...                  "fields": [
        ...                      {
        ...                          "metadata": {},
        ...                          "name": "name",
        ...                          "nullable": false,
        ...                          "type": "string"
        ...                      },
        ...                      {
        ...                          "metadata": {},
        ...                          "name": "surname",
        ...                          "nullable": false,
        ...                          "type": "string"
        ...                      }
        ...                  ],
        ...                  "type": "struct"
        ...              }
        ...          }
        ...      ],
        ...      "type": "struct"
        ...  }
        ...  '''
        >>> import json
        >>> scheme = StructType.fromJson(json.loads(json_str))
        >>> scheme.simpleString()
        'struct<Person:struct<name:string,surname:string>>'
        """
        return StructType([StructField.fromJson(f) for f in json["fields"]])

    def fieldNames(self) -> List[str]:
        """
        Returns all field names in a list.

        Examples
        --------
        >>> from pyspark.sql.types import StringType, StructField, StructType
        >>> struct = StructType([StructField("f1", StringType(), True)])
        >>> struct.fieldNames()
        ['f1']
        """
        return list(self.names)

    def needConversion(self) -> bool:
        # We need convert Row()/namedtuple into tuple()
        return True

    def toInternal(self, obj: Tuple) -> Tuple:
        if obj is None:
            return

        if isinstance(obj, VariantVal):
            raise PySparkValueError("Rows cannot be of type VariantVal")

        if self._needSerializeAnyField:
            # Only calling toInternal function for fields that need conversion
            if isinstance(obj, dict):
                return tuple(
                    f.toInternal(obj.get(n)) if c else obj.get(n)
                    for n, f, c in zip(self.names, self.fields, self._needConversion)
                )
            elif isinstance(obj, (tuple, list)):
                return tuple(
                    f.toInternal(v) if c else v
                    for f, v, c in zip(self.fields, obj, self._needConversion)
                )
            elif hasattr(obj, "__dict__"):
                if isinstance(obj, FileRef):
                    raise PySparkValueError("Rows cannot be of type FileRef")
                d = obj.__dict__
                return tuple(
                    f.toInternal(d.get(n)) if c else d.get(n)
                    for n, f, c in zip(self.names, self.fields, self._needConversion)
                )
            else:
                raise PySparkValueError(
                    errorClass="UNEXPECTED_TUPLE_WITH_STRUCT",
                    messageParameters={"tuple": str(obj)},
                )
        else:
            if isinstance(obj, dict):
                return tuple(obj.get(n) for n in self.names)
            elif isinstance(obj, (list, tuple)):
                return tuple(obj)
            elif hasattr(obj, "__dict__"):
                if isinstance(obj, FileRef):
                    raise PySparkValueError("Rows cannot be of type FileRef")
                d = obj.__dict__
                return tuple(d.get(n) for n in self.names)
            else:
                raise PySparkValueError(
                    errorClass="UNEXPECTED_TUPLE_WITH_STRUCT",
                    messageParameters={"tuple": str(obj)},
                )

    def fromInternal(self, obj: Tuple) -> "Row":
        if obj is None:
            return
        if isinstance(obj, Row):
            # it's already converted by pickler
            return obj

        values: Union[Tuple, List]
        if self._needSerializeAnyField:
            # Only calling fromInternal function for fields that need conversion
            values = [
                f.fromInternal(v) if c else v
                for f, v, c in zip(self.fields, obj, self._needConversion)
            ]
        else:
            values = obj
        return _create_row(self.names, values)

    def _build_formatted_string(
        self,
        prefix: str,
        stringConcat: StringConcat,
        maxDepth: int = JVM_INT_MAX,
    ) -> None:
        for field in self.fields:
            field._build_formatted_string(prefix, stringConcat, maxDepth)

    def treeString(self, maxDepth: int = JVM_INT_MAX) -> str:
        stringConcat = StringConcat()
        stringConcat.append("root\n")
        prefix = " |"
        depth = maxDepth if maxDepth > 0 else JVM_INT_MAX
        for field in self.fields:
            field._build_formatted_string(prefix, stringConcat, depth)
        return stringConcat.toString()

    def toDDL(self) -> str:
        from pyspark.sql.utils import is_remote

        if is_remote():
            from pyspark.sql.connect.session import SparkSession

            session = SparkSession.getActiveSession()
            assert session is not None
            return session._to_ddl(self)
        else:
            return get_active_spark_context()._to_ddl(self)


class SqlObjectType(DataType):
    """Object type, an ordered collection of named attributes.

    Like for a :class:`StructType`, a value is a :class:`Row`. The attributes of an OBJECT are
    identified by their names, so each name must be non-empty and unique. A type is never inferred
    as OBJECT: it has to be part of an explicit schema or of the return type of a function.

    OBJECT is behind the ``spark.sql.objectType.enabled`` flag (disabled by default); while it
    is off, DDL, local data, the results of Python functions and Python data sources holding
    OBJECT raise an error.

    .. versionadded:: 4.5.0

    Parameters
    ----------
    fields : list of :class:`StructField`, optional
        The attributes.

    Examples
    --------
    >>> from pyspark.sql.types import IntegerType, SqlObjectType, StringType, StructField
    >>> obj = SqlObjectType([StructField("a", IntegerType()), StructField("b", StringType())])
    >>> obj.simpleString()
    'object<a:int,b:string>'
    >>> obj["a"]
    StructField('a', IntegerType(), True)
    >>> obj.fieldNames()
    ['a', 'b']
    """

    def __init__(self, fields: Optional[List[StructField]] = None):
        # The values are converted like the ones of a STRUCT with the same fields.
        self._struct = StructType(list(fields) if fields else None)
        names: Set[str] = set()
        for i, name in enumerate(self._struct.names):
            if not name:
                raise PySparkValueError(
                    errorClass="OBJECT_EMPTY_ATTRIBUTE_NAME",
                    messageParameters={
                        "attributePosition": str(i + 1),
                        "objectType": self.simpleString(),
                    },
                )
            if name in names:
                raise PySparkValueError(
                    errorClass="OBJECT_DUPLICATE_ATTRIBUTE",
                    messageParameters={
                        "attributeName": name,
                        "objectType": self.simpleString(),
                    },
                )
            names.add(name)

    @property
    def fields(self) -> List[StructField]:
        return self._struct.fields

    @property
    def names(self) -> List[str]:
        return self._struct.names

    @classmethod
    def typeName(cls) -> str:
        return "object"

    def __iter__(self) -> Iterator[StructField]:
        """Iterate the attributes"""
        return iter(self._struct)

    def __len__(self) -> int:
        """Return the number of attributes."""
        return len(self._struct)

    def __getitem__(self, key: Union[str, int]) -> StructField:
        """Access attributes by name, position or slice."""
        result = self._struct[key]
        # A slice of a StructType is a StructType.
        return SqlObjectType(result.fields) if isinstance(result, StructType) else result

    def fieldNames(self) -> List[str]:
        """Returns all attribute names in a list."""
        return self._struct.fieldNames()

    def simpleString(self) -> str:
        return "object<%s>" % (",".join(f.simpleString() for f in self))

    def __repr__(self) -> str:
        return "SqlObjectType([%s])" % ", ".join(str(field) for field in self)

    def _as_nullable(self) -> "SqlObjectType":
        return SqlObjectType(self._struct._as_nullable().fields)

    def jsonValue(self) -> Dict[str, Any]:
        return {"type": self.typeName(), "fields": [f.jsonValue() for f in self]}

    @classmethod
    def fromJson(cls, json: Dict[str, Any]) -> "SqlObjectType":
        """Constructs :class:`SqlObjectType` from its JSON representation."""
        return SqlObjectType([StructField.fromJson(f) for f in json["fields"]])

    def needConversion(self) -> bool:
        return self._struct.needConversion()

    def toInternal(self, obj: Tuple) -> Tuple:
        return self._struct.toInternal(obj)

    def fromInternal(self, obj: Tuple) -> "Row":
        return self._struct.fromInternal(obj)

    def _build_formatted_string(
        self,
        prefix: str,
        stringConcat: StringConcat,
        maxDepth: int = JVM_INT_MAX,
    ) -> None:
        self._struct._build_formatted_string(prefix, stringConcat, maxDepth)


class VariantType(AtomicType):
    """
    Variant data type, representing semi-structured values.

    .. versionadded:: 4.0.0
    """

    def needConversion(self) -> bool:
        return True

    def fromInternal(self, obj: Dict) -> Optional["VariantVal"]:
        if obj is None or not all(key in obj for key in ["value", "metadata"]):
            return None
        return VariantVal(obj["value"], obj["metadata"])

    def toInternal(self, variant: Any) -> Any:
        if variant is None:
            return None
        assert isinstance(variant, VariantVal)
        return {"value": variant.value, "metadata": variant.metadata}


class FileTypeMode(Enum):
    """
    The mode of a :class:`FileType`.

    ``EXTERNAL`` files are simple references whose lifecycle is independent of the table.
    ``UNKNOWN`` is used while the mode is not yet determined, such as for the result of a cast or
    of a function.

    .. versionadded:: 4.4.0
    """

    EXTERNAL = "external"
    UNKNOWN = "unknown"


class FileType(DataType):
    """
    File data type, representing a reference to a file, with metadata describing the file.

    In SQL the type is named ``FILE``. A table column must be declared as ``FILE EXTERNAL``,
    while the signature of a function declares a plain ``FILE``. The mode is part of the type
    identity: ``FileType()`` and ``FileType.external()`` are different types.

    The JSON form carries the mode, as ``"file external"`` or ``"file unknown"``, except that an
    external file directly in a struct field, or in an array or map of one, is the plain
    ``"file"``. A plain ``"file"`` is read as external in a struct field and as unknown elsewhere.

    .. versionadded:: 4.4.0

    Parameters
    ----------
    mode : :class:`FileTypeMode`, optional
        The mode of the file. Defaults to ``FileTypeMode.UNKNOWN``.

    Notes
    -----
    FILE is behind the ``spark.sql.fileType.enabled`` preview flag (disabled by default); while it
    is off, DDL, casts and tables holding FILE raise an error, and so do local data, the results
    of Python functions and Python data sources holding FILE.

    A FILE value is a :class:`FileRef` in Python, physically a struct with six fields: ``uri``,
    ``offset``, ``size``, ``content_type``, ``checksum`` and ``inline``. Python functions that
    work on Arrow data directly, such as ``arrow_udf`` and ``mapInArrow``, see a FILE value
    as that struct, with no :class:`FileRef` wrapper. The Arrow struct of a FILE tags its ``uri``
    field with the metadata ``file`` (``"true"``) and ``file_mode`` (``"external"`` or
    ``"unknown"``), and a function must return a struct with the same fields and the tags of the
    FILE type that it declares.

    Examples
    --------
    >>> from pyspark.sql.types import FileType
    >>> FileType.external().simpleString()
    'file external'
    >>> FileType().json()
    '"file unknown"'
    """

    def __init__(self, mode: FileTypeMode = FileTypeMode.UNKNOWN):
        if not isinstance(mode, FileTypeMode):
            raise PySparkTypeError(
                errorClass="NOT_EXPECTED_TYPE",
                messageParameters={
                    "arg_name": "mode",
                    "expected_type": "FileTypeMode",
                    "arg_type": type(mode).__name__,
                },
            )
        self.mode = mode

    # Physical field names, in the order of ``org.apache.spark.sql.types.FileType.FIELDS`` on the
    # JVM. Other code also names these fields or relies on their order: ``_file_ref_dict``,
    # ``to_arrow_type``, ``is_file_ref`` and ``_file_ref_mode`` in pyspark.sql.pandas.types, the
    # FILE converters in pyspark.sql.conversion and pyspark.sql.pandas.types, ``fromInternal`` and
    # ``toInternal`` below, the FileType branch of ``_make_type_verifier``, and the FileRef class.
    # A change to the layout must update them together.
    FIELDS = ("uri", "offset", "size", "content_type", "checksum", "inline")

    @classmethod
    def external(cls) -> "FileType":
        """Returns an external :class:`FileType`."""
        return cls(FileTypeMode.EXTERNAL)

    def simpleString(self) -> str:
        if self.mode == FileTypeMode.EXTERNAL:
            return "file external"
        return "file"

    def jsonValue(self) -> str:
        return "file %s" % self.mode.value

    def __repr__(self) -> str:
        if self.mode == FileTypeMode.EXTERNAL:
            return "FileType(FileTypeMode.EXTERNAL)"
        return "FileType()"

    def needConversion(self) -> bool:
        return True

    def fromInternal(self, obj: Any) -> Optional["FileRef"]:
        if obj is None:
            return None
        if isinstance(obj, FileRef):
            return obj
        # The pickle / StructType path sends a 6-element tuple or Row (positional). Direct
        # callers may pass a dict keyed by field name. Accept both. Either may carry a null
        # uri: a FILE value can store its bytes inline instead of naming a file.
        if isinstance(obj, dict):
            if "uri" not in obj:
                raise PySparkValueError(
                    errorClass="MALFORMED_FILE_REF.MISSING_URI_KEY",
                    messageParameters={},
                )
            uri = obj["uri"]
            if uri is not None and not isinstance(uri, str):
                raise PySparkValueError(
                    errorClass="MALFORMED_FILE_REF.URI_NOT_STRING",
                    messageParameters={"actualType": type(uri).__name__},
                )
            return FileRef(
                uri,
                obj.get("offset"),
                obj.get("size"),
                obj.get("content_type"),
                obj.get("checksum"),
                obj.get("inline"),
            )
        if len(obj) != len(FileType.FIELDS):
            raise PySparkValueError(
                errorClass="MALFORMED_FILE_REF.WRONG_ARITY",
                messageParameters={
                    "expected": str(len(FileType.FIELDS)),
                    "actual": str(len(obj)),
                },
            )
        if obj[0] is not None and not isinstance(obj[0], str):
            raise PySparkValueError(
                errorClass="MALFORMED_FILE_REF.URI_NOT_STRING",
                messageParameters={"actualType": type(obj[0]).__name__},
            )
        return FileRef(obj[0], obj[1], obj[2], obj[3], obj[4], obj[5])

    def toInternal(self, obj: Any) -> Any:
        # Returns a positional tuple so the JVM Python-UDF return path
        # (`EvaluatePython.makeFromJavaDefault` for FileType) can match the
        # `c.getClass.isArray` branch. pyrolite encodes Python tuples as Java
        # `Object[]` but Python dicts as `HashMap`, which would silently null out.
        # Connect's `LocalDataToArrowConversion` builds the dict shape itself for
        # pyarrow, so it does not depend on this method.
        if obj is None:
            return None
        if not isinstance(obj, FileRef):
            raise PySparkValueError(
                errorClass="MALFORMED_FILE_REF.WRONG_TYPE",
                messageParameters={"expected": "FileRef", "actualType": type(obj).__name__},
            )
        return (obj.uri, obj.offset, obj.size, obj.content_type, obj.checksum, obj._inline)


class UserDefinedType(DataType):
    """User-defined type (UDT).

    .. note:: WARN: Spark Internal Use Only
    """

    @classmethod
    def typeName(cls) -> str:
        return cls.__name__.lower()

    @classmethod
    def sqlType(cls) -> DataType:
        """
        Underlying SQL storage type for this UDT.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "sqlType()"},
        )

    @classmethod
    def module(cls) -> str:
        """
        The Python module of the UDT.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "module()"},
        )

    @classmethod
    def scalaUDT(cls) -> str:
        """
        The class name of the paired Scala UDT (could be '', if there
        is no corresponding one).
        """
        return ""

    def needConversion(self) -> bool:
        return True

    @classmethod
    def _cachedSqlType(cls) -> DataType:
        """
        Cache the sqlType() into class, because it's heavily used in `toInternal`.
        """
        if not hasattr(cls, "_cached_sql_type"):
            cls._cached_sql_type = cls.sqlType()  # type: ignore[attr-defined]
        return cls._cached_sql_type  # type: ignore[attr-defined]

    def toInternal(self, obj: Any) -> Any:
        if obj is not None:
            return self._cachedSqlType().toInternal(self.serialize(obj))

    def fromInternal(self, obj: Any) -> Any:
        v = self._cachedSqlType().fromInternal(obj)
        if v is not None:
            return self.deserialize(v)

    def serialize(self, obj: Any) -> Any:
        """
        Converts a user-type object into a SQL datum.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "toInternal()"},
        )

    def deserialize(self, datum: Any) -> Any:
        """
        Converts a SQL datum into a user-type object.
        """
        raise PySparkNotImplementedError(
            errorClass="NOT_IMPLEMENTED",
            messageParameters={"feature": "fromInternal()"},
        )

    def simpleString(self) -> str:
        return "udt"

    def json(self) -> str:
        return json.dumps(self.jsonValue(), separators=(",", ":"), sort_keys=True)

    def jsonValue(self) -> Dict[str, Any]:
        if self.scalaUDT():
            assert self.module() != "__main__", "UDT in __main__ cannot work with ScalaUDT"
            schema = {
                "type": "udt",
                "class": self.scalaUDT(),
                "pyClass": "%s.%s" % (self.module(), type(self).__name__),
                "sqlType": self.sqlType().jsonValue(),
            }
        else:
            ser = CloudPickleSerializer()
            b = ser.dumps(type(self))
            schema = {
                "type": "udt",
                "pyClass": "%s.%s" % (self.module(), type(self).__name__),
                "serializedClass": base64.b64encode(b).decode("utf8"),
                "sqlType": self.sqlType().jsonValue(),
            }
        return schema

    @classmethod
    def fromJson(cls, json: Dict[str, Any]) -> "UserDefinedType":
        pyUDT = str(json["pyClass"])  # convert unicode to str
        split = pyUDT.rfind(".")
        pyModule = pyUDT[:split]
        pyClass = pyUDT[split + 1 :]
        m = __import__(pyModule, globals(), locals(), [pyClass])
        if not hasattr(m, pyClass):
            raise PySparkValueError(
                errorClass="UNSUPPORTED_OPERATION",
                messageParameters={"operation": "unpickling user defined types"},
            )
        else:
            UDT = getattr(m, pyClass)
            if not (isinstance(UDT, type) and issubclass(UDT, UserDefinedType)):
                raise PySparkTypeError(
                    errorClass="FIELD_TYPE_MISMATCH",
                    messageParameters={"obj": str(UDT), "data_type": "UserDefinedType"},
                )
        return UDT()


class VariantVal:
    """
    A class to represent a Variant value in Python.

    .. versionadded:: 4.0.0

    Parameters
    ----------
    value : bytes
        The bytes representing the value component of the Variant.
    metadata : bytes
        The bytes representing the metadata component of the Variant.

    Methods
    -------
    toPython()
        Convert the VariantVal to a Python data structure.

    Examples
    --------
    >>> from pyspark.sql import functions as sf
    >>> df = spark.createDataFrame([ {'json': '''{ "a" : 1 }'''} ])
    >>> v = df.select(sf.parse_json(df.json).alias("var")).head().var
    >>> v.toPython()
    {'a': 1}
    >>> v.toJson()
    '{"a":1}'
    """

    def __init__(self, value: bytes, metadata: bytes):
        self.value = value
        self.metadata = metadata

    def __str__(self) -> str:
        return VariantUtils.to_json(self.value, self.metadata)

    def __repr__(self) -> str:
        return "VariantVal(%r, %r)" % (self.value, self.metadata)

    def toPython(self) -> Any:
        """
        Convert the VariantVal to a Python data structure.

        Returns
        -------
        Any
            A Python object that represents the Variant.
        """
        return VariantUtils.to_python(self.value, self.metadata)

    def toJson(self, zone_id: str = "UTC") -> str:
        """
        Convert the VariantVal to a JSON string. The zone ID represents the time zone that the
        timestamp should be printed in. It is defaulted to UTC. The list of valid zone IDs can be
        found by importing the `zoneinfo` module and running :code:`zoneinfo.available_timezones()`.

        Returns
        -------
        str
            A JSON string that represents the Variant.
        """
        return VariantUtils.to_json(self.value, self.metadata, zone_id)

    @classmethod
    def parseJson(cls, json_str: str) -> "VariantVal":
        """
        Parse a JSON string and construct a VariantVal.

        Returns
        -------
        VariantVal
            A VariantVal representing the parsed Variant value.
        """
        value, metadata = VariantUtils.parse_json(json_str)
        return VariantVal(value, metadata)


class FileRef:
    """
    A class to represent a FILE reference value in Python. Mirrors the Java class
    ``org.apache.spark.sql.types.FileRef``.

    .. versionadded:: 4.5.0

    Parameters
    ----------
    uri : str or None
        The opaque URI to the file, or ``None`` when the value does not name one. A valid FILE
        value without a ``uri`` stores its bytes inline. A value with neither a ``uri`` nor
        inline bytes is rejected with ``MALFORMED_FILE_REF.EMPTY_VALUE`` where Spark converts a
        pickled Python value: rows and RDDs passed to ``createDataFrame`` on classic PySpark, a
        pandas DataFrame passed to it without Arrow (with
        ``spark.sql.execution.arrow.pyspark.enabled`` off, or after the Arrow attempt falls
        back), and the results of Python UDFs and UDTFs that do not use Arrow, except a Python
        UDF called inside the lambda of a higher-order function, which Spark evaluates through
        Arrow. The Arrow paths do not check it yet.
    offset : int, optional
        The start of the referenced byte range.
    size : int, optional
        The length of the referenced byte range, which starts at ``offset``.
    content_type : str, optional
        The MIME/content type of the referenced bytes.
    checksum : str, optional
        An algorithm-tagged integrity token for the referenced bytes, e.g. ``"MD5:<digest>"``,
        or ``"ETAG:<etag>"`` for the whole file.

    Notes
    -----
    Two values are equal, and hash alike, when all their fields, the inline bytes included,
    are equal. The fields can be reassigned, so a value that is changed after it is put in a set,
    used as a dict key or held in a pandas category is no longer found there.

    Examples
    --------
    >>> from pyspark.sql.types import FileRef
    >>> ref = FileRef("s3://bucket/a.pdf", 0, 1024, "application/pdf", "ETAG:etag1")
    >>> ref.uri
    's3://bucket/a.pdf'
    >>> ref.size
    1024
    """

    def __init__(
        self,
        uri: Optional[str],
        offset: Optional[int] = None,
        size: Optional[int] = None,
        content_type: Optional[str] = None,
        checksum: Optional[str] = None,
        _inline: Optional[bytes] = None,
    ):
        if uri is not None and not isinstance(uri, str):
            raise PySparkTypeError(
                errorClass="NOT_EXPECTED_TYPE",
                messageParameters={
                    "arg_name": "uri",
                    "expected_type": "str or None",
                    "arg_type": type(uri).__name__,
                },
            )
        self.uri = uri
        self.offset = offset
        self.size = size
        self.content_type = content_type
        self.checksum = checksum
        # Internal: the bytes of the file, when the value stores them instead of naming a file.
        # A bytearray (classic collect with spark.sql.execution.pyspark.binaryAsBytes=false) is
        # stored as bytes, so the value stays hashable.
        self._inline = bytes(_inline) if isinstance(_inline, bytearray) else _inline

    def __repr__(self) -> str:
        # The inline bytes stay out of the repr, as in the JVM FileRef.toString; only their
        # length is shown, so two values that differ only in their inline bytes print alike
        # when both hold bytes of the same length, and differently otherwise. __eq__ and
        # __hash__ still use the bytes.
        if self._inline is not None:
            return "FileRef(%r, %r, %r, %r, %r, inline=<%d bytes>)" % (
                self.uri,
                self.offset,
                self.size,
                self.content_type,
                self.checksum,
                len(self._inline),
            )
        return "FileRef(%r, %r, %r, %r, %r)" % (
            self.uri,
            self.offset,
            self.size,
            self.content_type,
            self.checksum,
        )

    def __str__(self) -> str:
        return self.__repr__()

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, FileRef):
            return NotImplemented
        return (
            self.uri == other.uri
            and self.offset == other.offset
            and self.size == other.size
            and self.content_type == other.content_type
            and self.checksum == other.checksum
            and self._inline == other._inline
        )

    def __hash__(self) -> int:
        return hash(
            (
                self.uri,
                self.offset,
                self.size,
                self.content_type,
                self.checksum,
                self._inline,
            )
        )


class Geography:
    """
    A class to represent a Geography value in Python.

    .. versionadded:: 4.1.0

    Parameters
    ----------
    wkb : bytes
        The bytes representing the WKB of Geography.

    srid : integer
        The integer value representing SRID of Geography.

    Methods
    -------
    getBytes()
        Returns the WKB of Geography.

    getSrid()
        Returns the SRID of Geography.

    Examples
    --------
    >>> g = Geography.fromWKB(bytes.fromhex('010100000000000000000031400000000000001c40'), 4326)
    >>> g.getBytes().hex()
    '010100000000000000000031400000000000001c40'
    >>> g.getSrid()
    4326
    """

    def __init__(self, wkb: bytes, srid: int):
        self.wkb = wkb
        self.srid = srid

    def __str__(self) -> str:
        return "Geography(%r, %d)" % (self.wkb, self.srid)

    def __repr__(self) -> str:
        return "Geography(%r, %d)" % (self.wkb, self.srid)

    def getSrid(self) -> int:
        """
        Returns the SRID of Geography.
        """
        return self.srid

    def getBytes(self) -> bytes:
        """
        Returns the WKB of Geography.
        """
        return self.wkb

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, Geography):
            # Don't attempt to compare against unrelated types.
            return NotImplemented

        return self.wkb == other.wkb and self.srid == other.srid

    @classmethod
    def fromWKB(cls, wkb: bytes, srid: int) -> "Geography":
        """
        Construct Python Geography object from WKB.
        :return: Python representation of the Geography type value.
        """
        return Geography(wkb, srid)


class Geometry:
    """
    A class to represent a Geometry value in Python.

    .. versionadded:: 4.1.0

    Parameters
    ----------
    wkb : bytes
        The bytes representing the WKB of Geometry.

    srid : integer
        The integer value representing SRID of Geometry.

    Methods
    -------
    getBytes()
        Returns the WKB of Geometry.

    getSrid()
        Returns the SRID of Geometry.

    Examples
    --------
    >>> g = Geometry.fromWKB(bytes.fromhex('010100000000000000000031400000000000001c40'), 0)
    >>> g.getBytes().hex()
    '010100000000000000000031400000000000001c40'
    >>> g.getSrid()
    0
    """

    def __init__(self, wkb: bytes, srid: int):
        self.wkb = wkb
        self.srid = srid

    def __str__(self) -> str:
        return "Geometry(%r, %d)" % (self.wkb, self.srid)

    def __repr__(self) -> str:
        return "Geometry(%r, %d)" % (self.wkb, self.srid)

    def getSrid(self) -> int:
        """
        Returns the SRID of Geometry.
        """
        return self.srid

    def getBytes(self) -> bytes:
        """
        Returns the WKB of Geometry.
        """
        return self.wkb

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, Geometry):
            # Don't attempt to compare against unrelated types.
            return NotImplemented

        return self.wkb == other.wkb and self.srid == other.srid

    @classmethod
    def fromWKB(cls, wkb: bytes, srid: int) -> "Geometry":
        """
        Construct Python Geometry object from WKB.
        :return: Python representation of the Geometry type value.
        """
        return Geometry(wkb, srid)


_atomic_types: List[Type[DataType]] = [
    StringType,
    CharType,
    VarcharType,
    BinaryType,
    UuidType,
    BooleanType,
    DecimalType,
    FloatType,
    DoubleType,
    ByteType,
    ShortType,
    IntegerType,
    LongType,
    DateType,
    TimestampType,
    TimestampNTZType,
    NullType,
    VariantType,
    YearMonthIntervalType,
    DayTimeIntervalType,
]

_complex_types: List[Type[Union[ArrayType, MapType, StructType, SqlObjectType]]] = [
    ArrayType,
    MapType,
    StructType,
    SqlObjectType,
]
_all_complex_types: Dict[str, Type[Union[ArrayType, MapType, StructType, SqlObjectType]]] = {
    "array": ArrayType,
    "map": MapType,
    "struct": StructType,
    "object": SqlObjectType,
}

# Datatypes that can be directly parsed by mapping a json string without regex.
# This dict should be only used in json parsing.
# Note that:
# 1, CharType and VarcharType are not listed here, since they need regex;
# 2, DecimalType can be parsed by both mapping ('decimal') and regex ('decimal(10, 2)');
# 3, CalendarIntervalType is not an atomic type, but can be mapped by 'interval';
_all_mappable_types: Dict[str, Type[DataType]] = {
    "string": StringType,
    "binary": BinaryType,
    "boolean": BooleanType,
    "decimal": DecimalType,
    "float": FloatType,
    "double": DoubleType,
    "byte": ByteType,
    "short": ShortType,
    "integer": IntegerType,
    "long": LongType,
    "date": DateType,
    "timestamp": TimestampType,
    "timestamp_ntz": TimestampNTZType,
    # Bare "timestamp_ltz" (no precision) is the LTZ spelling of the default TimestampType, matching
    # the JVM parser (DataTypeAstBuilder: TIMESTAMP_LTZ with no precision -> TimestampType).
    "timestamp_ltz": TimestampType,
    "void": NullType,
    "variant": VariantType,
    "interval": CalendarIntervalType,
}

_LENGTH_CHAR = re.compile(r"char\(\s*(\d+)\s*\)(?:\s+collate\s+(\w+))?")
_LENGTH_VARCHAR = re.compile(r"varchar\(\s*(\d+)\s*\)(?:\s+collate\s+(\w+))?")
_STRING_WITH_COLLATION = re.compile(r"string\s+collate\s+(\w+)")
_FIXED_DECIMAL = re.compile(r"decimal\(\s*(\d+)\s*,\s*(-?\d+)\s*\)")
_INTERVAL_DAYTIME = re.compile(r"interval (day|hour|minute|second)( to (day|hour|minute|second))?")
_INTERVAL_YEARMONTH = re.compile(r"interval (year|month)( to (year|month))?")
_TIME = re.compile(r"time\(\s*(\d+)\s*\)")
_TIMESTAMP_NTZ_PRECISION = re.compile(r"timestamp_ntz\(\s*(\d+)\s*\)")
_TIMESTAMP_LTZ_PRECISION = re.compile(r"timestamp_ltz\(\s*(\d+)\s*\)")
_FILE = re.compile(r"file(?:\s+(external|unknown))?")
_GEOMETRY = re.compile(r"^geometry$")
_GEOMETRY_CRS = re.compile(r"geometry\(\s*([\w]+:-?[\w]+)\s*\)")
_GEOGRAPHY = re.compile(r"^geography$")
_GEOGRAPHY_CRS = re.compile(r"geography\(\s*([\w]+:-?[\w]+)\s*\)")
_GEOGRAPHY_CRS_ALG = re.compile(r"geography\(\s*([\w]+:-?[\w]+)\s*,\s*(\w+)\s*\)")
_GEOGRAPHY_ALG = re.compile(r"geography\(\s*(\w+)\s*\)")

_COLLATIONS_METADATA_KEY = "__COLLATIONS"
_CHAR_VARCHAR_COLLATIONS_METADATA_KEY = "__CHAR_VARCHAR_COLLATIONS"


def _drop_metadata(d: Union[DataType, StructField]) -> Union[DataType, StructField]:
    assert isinstance(d, (DataType, StructField))
    if isinstance(d, StructField):
        return StructField(d.name, _drop_metadata(d.dataType), d.nullable, None)
    elif isinstance(d, StructType):
        return StructType([cast(StructField, _drop_metadata(f)) for f in d.fields])
    elif isinstance(d, SqlObjectType):
        return SqlObjectType([cast(StructField, _drop_metadata(f)) for f in d.fields])
    elif isinstance(d, ArrayType):
        return ArrayType(_drop_metadata(d.elementType), d.containsNull)
    elif isinstance(d, MapType):
        return MapType(_drop_metadata(d.keyType), _drop_metadata(d.valueType), d.valueContainsNull)
    return d


def _parse_datatype_string(s: str) -> DataType:
    """
    Parses the given data type string to a :class:`DataType`. The data type string format equals
    :class:`DataType.simpleString`, except that the top level struct type can omit
    the ``struct<>``. Since Spark 2.3, this also supports a schema in a DDL-formatted
    string and case-insensitive strings.

    Examples
    --------
    >>> _parse_datatype_string("int ")
    IntegerType()
    >>> _parse_datatype_string("INT ")
    IntegerType()
    >>> _parse_datatype_string("a: byte, b: decimal(  16 , 8   ) ")
    StructType([StructField('a', ByteType(), True), StructField('b', DecimalType(16,8), True)])
    >>> _parse_datatype_string("a DOUBLE, b STRING")
    StructType([StructField('a', DoubleType(), True), StructField('b', StringType(), True)])
    >>> _parse_datatype_string("a DOUBLE, b CHAR( 50 )")
    StructType([StructField('a', DoubleType(), True), StructField('b', CharType(50), True)])
    >>> _parse_datatype_string("a DOUBLE, b VARCHAR( 50 )")
    StructType([StructField('a', DoubleType(), True), StructField('b', VarcharType(50), True)])
    >>> _parse_datatype_string("a: array< short>")
    StructType([StructField('a', ArrayType(ShortType(), True), True)])
    >>> _parse_datatype_string(" map<string , string > ")
    MapType(StringType(), StringType(), True)

    >>> # Error cases
    >>> _parse_datatype_string("blabla") # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ParseException:...
    >>> _parse_datatype_string("a: int,") # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ParseException:...
    >>> _parse_datatype_string("array<int") # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ParseException:...
    >>> _parse_datatype_string("map<int, boolean>>") # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    ParseException:...
    """
    from pyspark.sql.utils import is_remote

    if is_remote():
        from pyspark.sql.connect.session import SparkSession

        return SparkSession.active()._parse_ddl(s)
    else:
        return get_active_spark_context()._parse_ddl(s)


def _parse_datatype_json_string(json_string: str) -> DataType:
    """Parses the given data type JSON string.

    Examples
    --------
    >>> import pickle
    >>> def check_datatype(datatype):
    ...     pickled = pickle.loads(pickle.dumps(datatype))
    ...     assert datatype == pickled
    ...     scala_datatype = spark._jsparkSession.parseDataType(datatype.json())
    ...     python_datatype = _parse_datatype_json_string(scala_datatype.json())
    ...     assert datatype == python_datatype
    ...
    >>> for cls in _all_mappable_types.values():
    ...     check_datatype(cls())

    >>> # Simple ArrayType.
    >>> simple_arraytype = ArrayType(StringType(), True)
    >>> check_datatype(simple_arraytype)

    >>> # Simple MapType.
    >>> simple_maptype = MapType(StringType(), LongType())
    >>> check_datatype(simple_maptype)

    >>> # Simple StructType.
    >>> simple_structtype = StructType([
    ...     StructField("a", DecimalType(), False),
    ...     StructField("b", BooleanType(), True),
    ...     StructField("c", LongType(), True),
    ...     StructField("d", BinaryType(), False)])
    >>> check_datatype(simple_structtype)

    >>> # Complex StructType.
    >>> complex_structtype = StructType([
    ...     StructField("simpleArray", simple_arraytype, True),
    ...     StructField("simpleMap", simple_maptype, True),
    ...     StructField("simpleStruct", simple_structtype, True),
    ...     StructField("boolean", BooleanType(), False),
    ...     StructField("chars", CharType(10), False),
    ...     StructField("words", VarcharType(10), False),
    ...     StructField("withMeta", DoubleType(), False, {"name": "age"})])
    >>> check_datatype(complex_structtype)

    >>> # Complex ArrayType.
    >>> complex_arraytype = ArrayType(complex_structtype, True)
    >>> check_datatype(complex_arraytype)

    >>> # Complex MapType.
    >>> complex_maptype = MapType(complex_structtype,
    ...                           complex_arraytype, False)
    >>> check_datatype(complex_maptype)
    """
    return _parse_datatype_json_value(json.loads(json_string))


def _parse_parameterized_timestamp_type(precision: int, ntz: bool) -> DataType:
    """Maps a parameterized ``timestamp_ntz(p)`` / ``timestamp_ltz(p)`` type name to a type.

    Mirrors ``DataType.parseDataType`` in ``sql/api``: precision 6 denotes the standard
    microsecond type, 7 to 9 the nanosecond-capable types, and any other precision is rejected
    with ``INVALID_TIMESTAMP_PRECISION`` (raised by the nanosecond type's constructor).
    """
    if precision == AnyTimestampNanoType.MICROS_PRECISION:
        return TimestampNTZType() if ntz else TimestampType()
    return TimestampNTZNanosType(precision) if ntz else TimestampLTZNanosType(precision)


def _append_field_to_path(base_path: str, field_name: str) -> str:
    return field_name if not base_path else f"{base_path}.{field_name}"


def _parse_datatype_json_value(  # type: ignore[return]
    json_value: Union[dict, str],
    fieldPath: str = "",
    collationsMap: Optional[Dict[str, str]] = None,
    charVarcharCollationsMap: Optional[Dict[str, str]] = None,
    remainingCharVarcharPaths: Optional[Set[str]] = None,
    inStructField: bool = False,
) -> DataType:
    in_string = collationsMap is not None and fieldPath in collationsMap
    in_char_varchar = charVarcharCollationsMap is not None and fieldPath in charVarcharCollationsMap
    if in_string and in_char_varchar:
        raise PySparkTypeError(
            errorClass="INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
            messageParameters={"jsonType": str(json_value)},
        )
    json_type = json_value["type"] if isinstance(json_value, dict) else json_value
    if in_string:
        assert collationsMap is not None
        _assert_valid_type_for_collation(fieldPath, json_type, collationsMap)
    if in_char_varchar:
        assert charVarcharCollationsMap is not None
        _assert_valid_type_for_char_varchar_collation(
            fieldPath, json_type, charVarcharCollationsMap
        )

    if not isinstance(json_value, dict):
        if json_value in _all_mappable_types.keys():
            if in_string:
                assert collationsMap is not None
                collation_name = collationsMap[fieldPath]
                return StringType(collation_name)
            return _all_mappable_types[json_value]()
        elif json_value == "uuid":
            # Schema metadata is readable even when the UUID preview is disabled.
            return UuidType()
        elif m := _FIXED_DECIMAL.match(json_value):
            return DecimalType(int(m.group(1)), int(m.group(2)))
        elif m := _TIME.match(json_value):
            return TimeType(int(m.group(1)))
        elif m := _TIMESTAMP_NTZ_PRECISION.fullmatch(json_value):
            return _parse_parameterized_timestamp_type(int(m.group(1)), ntz=True)
        elif m := _TIMESTAMP_LTZ_PRECISION.fullmatch(json_value):
            return _parse_parameterized_timestamp_type(int(m.group(1)), ntz=False)
        elif m := _FILE.fullmatch(json_value):
            # A plain "file" has no mode, as in a schema written without one: in a struct field
            # it is an external file, elsewhere an unknown one.
            if m.group(1) == "external" or (m.group(1) is None and inStructField):
                return FileType.external()
            return FileType()
        elif m := _INTERVAL_DAYTIME.match(json_value):
            inverted_fields = DayTimeIntervalType._inverted_fields
            first_field = inverted_fields.get(m.group(1))
            second_field = inverted_fields.get(m.group(3))
            if first_field is not None and second_field is None:
                return DayTimeIntervalType(first_field)
            return DayTimeIntervalType(first_field, second_field)
        elif m := _INTERVAL_YEARMONTH.match(json_value):
            inverted_fields = YearMonthIntervalType._inverted_fields
            first_field = inverted_fields.get(m.group(1))
            second_field = inverted_fields.get(m.group(3))
            if first_field is not None and second_field is None:
                return YearMonthIntervalType(first_field)
            return YearMonthIntervalType(first_field, second_field)
        elif m := _STRING_WITH_COLLATION.match(json_value):
            return StringType(m.group(1))
        elif m := _LENGTH_CHAR.fullmatch(json_value):
            collation = m.group(2)
            if in_char_varchar:
                assert charVarcharCollationsMap is not None
                collation = charVarcharCollationsMap[fieldPath]
                if remainingCharVarcharPaths is not None:
                    remainingCharVarcharPaths.discard(fieldPath)
            return CharType(int(m.group(1)), collation)
        elif m := _LENGTH_VARCHAR.fullmatch(json_value):
            collation = m.group(2)
            if in_char_varchar:
                assert charVarcharCollationsMap is not None
                collation = charVarcharCollationsMap[fieldPath]
                if remainingCharVarcharPaths is not None:
                    remainingCharVarcharPaths.discard(fieldPath)
            return VarcharType(int(m.group(1)), collation)
        elif _GEOMETRY.match(json_value):
            return GeometryType._from_crs(GeometryType.DEFAULT_CRS)
        elif _GEOMETRY_CRS.match(json_value):
            crs = _GEOMETRY_CRS.match(json_value)
            if crs is not None:
                return GeometryType._from_crs(crs.group(1))
        elif _GEOGRAPHY.match(json_value):
            return GeographyType._from_crs(GeographyType.DEFAULT_CRS, GeographyType.DEFAULT_ALG)
        elif _GEOGRAPHY_CRS.match(json_value):
            crs = _GEOGRAPHY_CRS.match(json_value)
            if crs is not None:
                return GeographyType._from_crs(crs.group(1), GeographyType.DEFAULT_ALG)
        elif _GEOGRAPHY_CRS_ALG.match(json_value):
            crs_alg = _GEOGRAPHY_CRS_ALG.match(json_value)
            if crs_alg is not None:
                return GeographyType._from_crs(crs_alg.group(1), crs_alg.group(2))
        elif _GEOGRAPHY_ALG.match(json_value):
            alg = _GEOGRAPHY_ALG.match(json_value)
            if alg is not None:
                return GeographyType._from_crs(GeographyType.DEFAULT_CRS, alg.group(1))
        else:
            raise PySparkValueError(
                errorClass="CANNOT_PARSE_DATATYPE",
                messageParameters={"msg": str(json_value)},
            )
    else:
        tpe = json_value["type"]
        if tpe in _all_complex_types:
            complex_type = _all_complex_types[tpe]
            if complex_type is ArrayType:
                return ArrayType.fromJson(
                    json_value,
                    fieldPath,
                    collationsMap,
                    charVarcharCollationsMap,
                    remainingCharVarcharPaths,
                    inStructField,
                )
            elif complex_type is MapType:
                return MapType.fromJson(
                    json_value,
                    fieldPath,
                    collationsMap,
                    charVarcharCollationsMap,
                    remainingCharVarcharPaths,
                    inStructField,
                )
            return complex_type.fromJson(json_value)
        elif tpe == "vector":
            if json_value.keys() != {"type", "elementType", "dimension"} or not isinstance(
                json_value["elementType"], str
            ):
                raise PySparkValueError(
                    errorClass="CANNOT_PARSE_DATATYPE",
                    messageParameters={"msg": str(json_value)},
                )
            elementType = _parse_datatype_json_value(
                json_value["elementType"],
                _append_field_to_path(fieldPath, "element"),
                collationsMap,
                charVarcharCollationsMap,
                remainingCharVarcharPaths,
                inStructField,
            )
            return VectorDataType(elementType, json_value["dimension"])
        elif tpe == "udt":
            return UserDefinedType.fromJson(json_value)
        else:
            raise PySparkValueError(
                errorClass="UNSUPPORTED_DATA_TYPE",
                messageParameters={"data_type": str(tpe)},
            )


def _parse_collation_metadata_map(metadata: Optional[Dict[str, Any]], key: str) -> Dict[str, str]:
    if not metadata or key not in metadata:
        return {}

    raw = metadata[key]
    if key == _CHAR_VARCHAR_COLLATIONS_METADATA_KEY:
        if not isinstance(raw, dict):
            raise _invalid_char_varchar_collation_metadata(raw)
        parsed: Dict[str, str] = {}
        for path, value in raw.items():
            name_parts = value.split(".") if isinstance(value, str) else None
            if name_parts is None or len(name_parts) != 2:
                raise _invalid_char_varchar_collation_metadata(value)
            provider, name = name_parts
            if not provider or not name:
                raise _invalid_char_varchar_collation_metadata(value)
            _assert_valid_collation_provider(provider)
            parsed[path] = name
        return parsed

    parsed = {}
    for path, value in raw.items():
        nameParts = value.split(".")
        assert len(nameParts) == 2
        provider, name = nameParts[0], nameParts[1]
        _assert_valid_collation_provider(provider)
        parsed[path] = name
    return parsed


def _invalid_char_varchar_collation_metadata(invalid: Any) -> PySparkTypeError:
    return PySparkTypeError(
        errorClass="INVALID_CHAR_VARCHAR_COLLATION_METADATA.INVALID_VALUE",
        messageParameters={"value": json.dumps(invalid, separators=(",", ":"))},
    )


def _assert_valid_type_for_collation(
    fieldPath: str, fieldType: Any, collationMap: Dict[str, str]
) -> None:
    if fieldPath in collationMap and fieldType != "string":
        raise PySparkTypeError(
            errorClass="INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
            messageParameters={"jsonType": fieldType},
        )


def _assert_valid_type_for_char_varchar_collation(
    fieldPath: str, fieldType: Any, collationMap: Dict[str, str]
) -> None:
    char_match = _LENGTH_CHAR.fullmatch(fieldType) if isinstance(fieldType, str) else None
    varchar_match = _LENGTH_VARCHAR.fullmatch(fieldType) if isinstance(fieldType, str) else None
    is_uncollated_char_varchar = (char_match is not None and char_match.group(2) is None) or (
        varchar_match is not None and varchar_match.group(2) is None
    )
    if fieldPath in collationMap and not is_uncollated_char_varchar:
        raise PySparkTypeError(
            errorClass="INVALID_JSON_DATA_TYPE_FOR_COLLATIONS",
            messageParameters={"jsonType": fieldType},
        )


def _assert_valid_collation_provider(provider: str) -> None:
    if provider.lower() not in StringType.providers:
        raise PySparkValueError(
            errorClass="COLLATION_INVALID_PROVIDER",
            messageParameters={
                "provider": provider,
                "supportedProviders": ", ".join(StringType.providers),
            },
        )


# Mapping Python types to Spark SQL DataType
_type_mappings = {
    type(None): NullType,
    Geometry: GeometryType,
    Geography: GeographyType,
    bool: BooleanType,
    int: LongType,
    float: DoubleType,
    str: StringType,
    bytearray: BinaryType,
    decimal.Decimal: DecimalType,
    datetime.date: DateType,
    datetime.datetime: TimestampType,  # can be TimestampNTZType
    datetime.time: TimeType,
    datetime.timedelta: DayTimeIntervalType,
    bytes: BinaryType,
    uuid.UUID: UuidType,
}

# Mapping Python array types to Spark SQL DataType
# We should be careful here. The size of these types in python depends on C
# implementation. We need to make sure that this conversion does not lose any
# precision. Also, JVM only support signed types, when converting unsigned types,
# keep in mind that it require 1 more bit when stored as signed types.
#
# Reference for C integer size, see:
# ISO/IEC 9899:201x specification, chapter 5.2.4.2.1 Sizes of integer types <limits.h>.
# Reference for python array typecode, see:
# https://docs.python.org/2/library/array.html
# https://docs.python.org/3.6/library/array.html
# Reference for JVM's supported integral types:
# http://docs.oracle.com/javase/specs/jvms/se8/html/jvms-2.html#jvms-2.3.1

_array_signed_int_typecode_ctype_mappings = {
    "b": ctypes.c_byte,
    "h": ctypes.c_short,
    "i": ctypes.c_int,
    "l": ctypes.c_long,
}

_array_unsigned_int_typecode_ctype_mappings = {
    "B": ctypes.c_ubyte,
    "H": ctypes.c_ushort,
    "I": ctypes.c_uint,
    "L": ctypes.c_ulong,
}


def _int_size_to_type(
    size: int,
) -> Optional[Union[Type[ByteType], Type[ShortType], Type[IntegerType], Type[LongType]]]:
    """
    Return the Catalyst datatype from the size of integers.
    """
    if size <= 8:
        return ByteType
    elif size <= 16:
        return ShortType
    elif size <= 32:
        return IntegerType
    elif size <= 64:
        return LongType
    else:
        return None


# The list of all supported array typecodes, is stored here
_array_type_mappings: Dict[str, Type[DataType]] = {
    # Warning: Actual properties for float and double in C is not specified in C.
    # On almost every system supported by both python and JVM, they are IEEE 754
    # single-precision binary floating-point format and IEEE 754 double-precision
    # binary floating-point format. And we do assume the same thing here for now.
    "f": FloatType,
    "d": DoubleType,
}

# compute array typecode mappings for signed integer types
for _typecode in _array_signed_int_typecode_ctype_mappings:
    size = ctypes.sizeof(_array_signed_int_typecode_ctype_mappings[_typecode]) * 8
    dt = _int_size_to_type(size)
    if dt is not None:
        _array_type_mappings[_typecode] = dt

# compute array typecode mappings for unsigned integer types
for _typecode in _array_unsigned_int_typecode_ctype_mappings:
    # JVM does not have unsigned types, so use signed types that is at least 1
    # bit larger to store
    size = ctypes.sizeof(_array_unsigned_int_typecode_ctype_mappings[_typecode]) * 8 + 1
    dt = _int_size_to_type(size)
    if dt is not None:
        _array_type_mappings[_typecode] = dt

# Type code 'u' in Python's array is deprecated since version 3.3, and will be
# removed in version 4.0. See: https://docs.python.org/3/library/array.html
if sys.version_info[0] < 4:
    _array_type_mappings["u"] = StringType


def _from_numpy_type(nt: "np.dtype") -> Optional[DataType]:
    """Convert NumPy type to Spark data type."""
    import numpy as np

    if nt == np.dtype("bool"):
        return BooleanType()
    elif nt == np.dtype("int8"):
        return ByteType()
    elif nt == np.dtype("int16"):
        return ShortType()
    elif nt == np.dtype("int32"):
        return IntegerType()
    elif nt == np.dtype("int64"):
        return LongType()
    elif nt == np.dtype("float32"):
        return FloatType()
    elif nt == np.dtype("float64"):
        return DoubleType()
    elif nt.type == np.dtype("str"):
        return StringType()

    return None


def _infer_type(
    obj: Any,
    infer_dict_as_struct: bool = False,
    infer_array_from_first_element: bool = False,
    infer_map_from_first_pair: bool = False,
    prefer_timestamp_ntz: bool = False,
) -> DataType:
    """Infer the DataType from obj"""
    if obj is None:
        return NullType()

    if hasattr(obj, "__UDT__"):
        return obj.__UDT__

    dataType = _type_mappings.get(type(obj))
    if dataType is GeographyType:
        assert isinstance(obj, Geography)
        return GeographyType(obj.getSrid())
    if dataType is GeometryType:
        assert isinstance(obj, Geometry)
        return GeometryType(obj.getSrid())
    if dataType is DecimalType:
        # the precision and scale of `obj` may be different from row to row.
        return DecimalType(38, 18)
    if dataType is TimestampType and prefer_timestamp_ntz and obj.tzinfo is None:
        return TimestampNTZType()
    if dataType is DayTimeIntervalType:
        return DayTimeIntervalType()
    if dataType is YearMonthIntervalType:
        return YearMonthIntervalType()
    if dataType is CalendarIntervalType:
        return CalendarIntervalType()
    elif dataType is not None:
        return dataType()

    if isinstance(obj, dict):
        if infer_dict_as_struct:
            struct = StructType()
            for key, value in obj.items():
                if key is not None and value is not None:
                    struct.add(
                        key,
                        _infer_type(
                            value,
                            infer_dict_as_struct,
                            infer_array_from_first_element,
                            infer_map_from_first_pair,
                            prefer_timestamp_ntz,
                        ),
                        True,
                    )
            return struct
        elif infer_map_from_first_pair:
            for key, value in obj.items():
                if key is not None and value is not None:
                    return MapType(
                        _infer_type(
                            key,
                            infer_dict_as_struct,
                            infer_array_from_first_element,
                            infer_map_from_first_pair,
                            prefer_timestamp_ntz,
                        ),
                        _infer_type(
                            value,
                            infer_dict_as_struct,
                            infer_array_from_first_element,
                            infer_map_from_first_pair,
                            prefer_timestamp_ntz,
                        ),
                        True,
                    )
            return MapType(NullType(), NullType(), True)
        else:
            key_type: DataType = NullType()
            value_type: DataType = NullType()
            for key, value in obj.items():
                if key is not None:
                    key_type = _merge_type(
                        key_type,
                        _infer_type(
                            key,
                            infer_dict_as_struct,
                            infer_array_from_first_element,
                            infer_map_from_first_pair,
                            prefer_timestamp_ntz,
                        ),
                    )
                if value is not None:
                    value_type = _merge_type(
                        value_type,
                        _infer_type(
                            value,
                            infer_dict_as_struct,
                            infer_array_from_first_element,
                            infer_map_from_first_pair,
                            prefer_timestamp_ntz,
                        ),
                    )

            return MapType(key_type, value_type, True)
    elif isinstance(obj, list):
        if len(obj) > 0:
            if infer_array_from_first_element:
                return ArrayType(
                    _infer_type(
                        obj[0],
                        infer_dict_as_struct,
                        infer_array_from_first_element,
                        prefer_timestamp_ntz,
                    ),
                    True,
                )
            else:
                return ArrayType(
                    reduce(
                        _merge_type,
                        (
                            _infer_type(
                                v,
                                infer_dict_as_struct,
                                infer_array_from_first_element,
                                prefer_timestamp_ntz,
                            )
                            for v in obj
                        ),
                    ),
                    True,
                )
        return ArrayType(NullType(), True)
    elif isinstance(obj, array):
        if obj.typecode in _array_type_mappings:
            return ArrayType(_array_type_mappings[obj.typecode](), False)
        else:
            raise PySparkTypeError(
                errorClass="UNSUPPORTED_DATA_TYPE",
                messageParameters={"data_type": f"array({obj.typecode})"},
            )
    elif isinstance(obj, VariantVal):
        return VariantType()
    elif isinstance(obj, FileRef):
        return FileType()
    else:
        try:
            return _infer_schema(
                obj,
                infer_dict_as_struct=infer_dict_as_struct,
                infer_array_from_first_element=infer_array_from_first_element,
                prefer_timestamp_ntz=prefer_timestamp_ntz,
            )
        except TypeError:
            raise PySparkTypeError(
                errorClass="UNSUPPORTED_DATA_TYPE",
                messageParameters={"data_type": type(obj).__name__},
            )


def _infer_schema(
    row: Any,
    names: Optional[List[str]] = None,
    infer_dict_as_struct: bool = False,
    infer_array_from_first_element: bool = False,
    infer_map_from_first_pair: bool = False,
    prefer_timestamp_ntz: bool = False,
) -> StructType:
    """Infer the schema from dict/namedtuple/object"""
    items: Iterable[Tuple[str, Any]]
    if isinstance(row, dict):
        items = sorted(row.items())

    elif isinstance(row, (tuple, list)):
        if hasattr(row, "__fields__"):  # Row
            items = zip(row.__fields__, tuple(row))
        elif hasattr(row, "_fields"):  # namedtuple
            items = zip(row._fields, tuple(row))
        else:
            if names is None:
                names = ["_%d" % i for i in range(1, len(row) + 1)]
            elif len(names) < len(row):
                names.extend("_%d" % i for i in range(len(names) + 1, len(row) + 1))
            items = zip(names, row)

    elif hasattr(row, "__dict__"):  # object
        items = sorted(row.__dict__.items())

    else:
        raise PySparkTypeError(
            errorClass="CANNOT_INFER_SCHEMA_FOR_TYPE",
            messageParameters={"data_type": type(row).__name__},
        )

    fields = []
    for k, v in items:
        try:
            fields.append(
                StructField(
                    k,
                    _infer_type(
                        v,
                        infer_dict_as_struct,
                        infer_array_from_first_element,
                        infer_map_from_first_pair,
                        prefer_timestamp_ntz,
                    ),
                    True,
                )
            )
        except TypeError:
            raise PySparkTypeError(
                errorClass="CANNOT_INFER_TYPE_FOR_FIELD",
                messageParameters={"field_name": k},
            )
    return StructType(fields)


def _has_nulltype(dt: DataType) -> bool:
    """Return whether there is a NullType in `dt` or not"""
    if isinstance(dt, (StructType, SqlObjectType)):
        return any(_has_nulltype(f.dataType) for f in dt.fields)
    elif isinstance(dt, ArrayType):
        return _has_nulltype((dt.elementType))
    elif isinstance(dt, MapType):
        return _has_nulltype(dt.keyType) or _has_nulltype(dt.valueType)
    else:
        return isinstance(dt, NullType)


def _has_type(dt: DataType, dts: Union[type, Tuple[type, ...]]) -> bool:
    """Return whether there are specified types"""
    if isinstance(dt, dts):
        return True
    elif isinstance(dt, (StructType, SqlObjectType)):
        return any(_has_type(f.dataType, dts) for f in dt.fields)
    elif isinstance(dt, ArrayType):
        return _has_type(dt.elementType, dts)
    elif isinstance(dt, MapType):
        return _has_type(dt.keyType, dts) or _has_type(dt.valueType, dts)
    elif isinstance(dt, UserDefinedType):
        return _has_type(dt.sqlType(), dts)
    else:
        return False


def _check_no_char_varchar(dt: DataType, feature: str) -> None:
    """Reject CHAR/VARCHAR at Python/Arrow host boundaries.

    CHAR/VARCHAR are SQL types. Host APIs must declare STRING instead.
    Nested struct/array/map and UDT storage types are included.
    """
    if _has_type(dt, (CharType, VarcharType)):
        raise PySparkNotImplementedError(
            errorClass="CHAR_VARCHAR_NOT_SUPPORTED_IN_PYTHON",
            messageParameters={"feature": feature, "data_type": dt.simpleString()},
        )


def _first_timestamp_nanos_map_key_type(dt: DataType) -> Optional["DataType"]:
    """Return the key type of the first map (depth-first) whose key carries a nanosecond timestamp
    type, or ``None`` if ``dt`` contains no such map.

    Such keys cannot be represented on the Python conversion path: a ``datetime.datetime`` key is
    microsecond-resolution, so two nanosecond keys can collapse to one map entry (SPARK-57462).
    Callers reject this schema shape up front rather than let an entry be silently dropped. Unlike
    a scalar / array / struct-field nanosecond value, which converts fine (truncated to micros),
    only the map-key position is unsafe, so this is narrower than ``_has_type``. The returned key
    type is reported in the error message, mirroring the JVM ``EvaluatePython.toJava`` twin, which
    reports ``mt.keyType.sql``.
    """
    if isinstance(dt, MapType):
        if _has_type(dt.keyType, AnyTimestampNanoType):
            return dt.keyType
        # The check above already proves the whole key subtree carries no nanosecond type (so a map
        # nested inside the key can't have a nanosecond key either); only the value type may still
        # contain such a map.
        return _first_timestamp_nanos_map_key_type(dt.valueType)
    elif isinstance(dt, ArrayType):
        return _first_timestamp_nanos_map_key_type(dt.elementType)
    elif isinstance(dt, (StructType, SqlObjectType)):
        for field in dt.fields:
            found = _first_timestamp_nanos_map_key_type(field.dataType)
            if found is not None:
                return found
        return None
    elif isinstance(dt, UserDefinedType):
        return _first_timestamp_nanos_map_key_type(dt.sqlType())
    else:
        return None


@overload
def _merge_type(a: StructType, b: StructType, name: Optional[str] = None) -> StructType: ...


@overload
def _merge_type(a: ArrayType, b: ArrayType, name: Optional[str] = None) -> ArrayType: ...


@overload
def _merge_type(a: MapType, b: MapType, name: Optional[str] = None) -> MapType: ...


@overload
def _merge_type(a: DataType, b: DataType, name: Optional[str] = None) -> DataType: ...


def _merge_type(
    a: Union[StructType, ArrayType, MapType, DataType],
    b: Union[StructType, ArrayType, MapType, DataType],
    name: Optional[str] = None,
) -> Union[StructType, ArrayType, MapType, DataType]:
    if name is None:

        def new_msg(msg: str) -> str:
            return msg

        def new_name(n: str) -> str:
            return "field %s" % n

    else:

        def new_msg(msg: str) -> str:
            return "%s: %s" % (name, msg)

        def new_name(n: str) -> str:
            return "field %s in %s" % (n, name)

    if isinstance(a, NullType):
        return b
    elif isinstance(b, NullType):
        return a
    elif isinstance(a, TimestampType) and isinstance(b, TimestampNTZType):
        return a
    elif isinstance(a, TimestampNTZType) and isinstance(b, TimestampType):
        return b
    elif isinstance(a, GeometryType) and isinstance(b, GeometryType) and a.srid != b.srid:
        return GeometryType("ANY")
    elif isinstance(a, GeographyType) and isinstance(b, GeographyType) and a.srid != b.srid:
        return GeographyType("ANY")
    elif isinstance(a, AtomicType) and isinstance(b, StringType) and type(a) is not UuidType:
        return b
    elif isinstance(a, StringType) and isinstance(b, AtomicType) and type(b) is not UuidType:
        return a
    elif type(a) is not type(b):
        # TODO: type cast (such as int -> long)
        raise PySparkTypeError(
            errorClass="CANNOT_MERGE_TYPE",
            messageParameters={"data_type1": type(a).__name__, "data_type2": type(b).__name__},
        )

    # same type
    if isinstance(a, StructType):
        nfs = dict((f.name, f.dataType) for f in cast(StructType, b).fields)
        fields = [
            StructField(
                f.name, _merge_type(f.dataType, nfs.get(f.name, NullType()), name=new_name(f.name))
            )
            for f in a.fields
        ]
        names = set([f.name for f in fields])
        for n in nfs:
            if n not in names:
                fields.append(StructField(n, nfs[n]))
        return StructType(fields)

    elif isinstance(a, ArrayType):
        return ArrayType(
            _merge_type(
                a.elementType, cast(ArrayType, b).elementType, name="element in array %s" % name
            ),
            True,
        )

    elif isinstance(a, MapType):
        return MapType(
            _merge_type(a.keyType, cast(MapType, b).keyType, name="key of map %s" % name),
            _merge_type(a.valueType, cast(MapType, b).valueType, name="value of map %s" % name),
            True,
        )
    else:
        return a


def _need_converter(dataType: DataType) -> bool:
    if isinstance(dataType, (StructType, SqlObjectType)):
        return True
    elif isinstance(dataType, ArrayType):
        return _need_converter(dataType.elementType)
    elif isinstance(dataType, MapType):
        return _need_converter(dataType.keyType) or _need_converter(dataType.valueType)
    elif isinstance(dataType, NullType):
        return True
    elif isinstance(dataType, StringType):
        # Coercion to StringType is allowed, e.g. dict -> str
        return True
    else:
        return False


# Skip the UUID scan for exact scalar types. Inference handles VariantVal and FileRef
# separately from _type_mappings, so include both here.
_non_uuid_scalar_types = (frozenset(_type_mappings) - {uuid.UUID}) | {VariantVal, FileRef}


def _contains_uuid(value: Any, seen: Optional[Set[int]] = None) -> bool:
    """Find UUIDs before a collection reaches a scalar or STRING column.

    Check lists, tuples, sets, frozensets, deques, dict keys and values, and dict views.
    """
    if isinstance(value, uuid.UUID):
        return True
    if not isinstance(
        value, (list, tuple, dict, set, frozenset, deque, KeysView, ValuesView, ItemsView)
    ):
        return False

    # A collection can refer to itself. Only skip ancestors of the current value.
    if seen is None:
        seen = set()
    if id(value) in seen:
        return False
    seen.add(id(value))
    try:
        if isinstance(value, dict):
            return any(_contains_uuid(k, seen) or _contains_uuid(v, seen) for k, v in value.items())
        return any(_contains_uuid(item, seen) for item in value)
    finally:
        seen.remove(id(value))


def _create_converter(dataType: DataType, *, check_uuid: bool = False) -> Callable:
    """Create a converter to drop the names of fields in obj"""
    needs_conversion = _need_converter(dataType)
    if not check_uuid:
        if not needs_conversion:
            return lambda x: x
        if isinstance(dataType, NullType):
            return lambda x: None

    def unacceptable_value(value: Any) -> PySparkTypeError:
        return PySparkTypeError(
            errorClass="FIELD_DATA_TYPE_UNACCEPTABLE",
            messageParameters={
                "data_type": str(dataType),
                "obj": repr(value),
                "obj_type": str(type(value)),
            },
        )

    if isinstance(dataType, ArrayType):
        conv = _create_converter(dataType.elementType, check_uuid=check_uuid)
        # A typed array holds only numbers or characters. Only a UUID or nested
        # element type can reject those values when no conversion is needed.
        scan_typed = isinstance(
            dataType.elementType, (UuidType, ArrayType, MapType, StructType, SqlObjectType)
        )

        def convert_array(row: Any) -> Any:
            if row is None:
                return None
            if check_uuid and not isinstance(row, (list, tuple, array)):
                raise unacceptable_value(row)
            if needs_conversion:
                return [conv(v) for v in row]
            # Validation alone should not allocate a second collection.
            if not scan_typed and isinstance(row, array):
                return row
            for item in row:
                conv(item)
            return row

        return convert_array

    elif isinstance(dataType, MapType):
        kconv = _create_converter(dataType.keyType, check_uuid=check_uuid)
        vconv = _create_converter(dataType.valueType, check_uuid=check_uuid)
        check_keys = check_uuid and _has_type(dataType, UuidType)

        def convert_map(row: Any) -> Any:
            if row is None:
                return None
            if check_uuid and not isinstance(row, dict):
                raise unacceptable_value(row)
            if check_keys and None in row:
                raise PySparkValueError(errorClass="FIELD_NOT_NULLABLE", messageParameters={})
            if needs_conversion:
                return {kconv(k): vconv(v) for k, v in row.items()}
            for key, item in row.items():
                kconv(key)
                vconv(item)
            return row

        return convert_map

    elif isinstance(dataType, StringType):

        def convert_string(value: Any) -> Any:
            if value is None or type(value) is str:
                return value
            if check_uuid and _contains_uuid(value):
                raise unacceptable_value(value)
            if isinstance(value, bool):
                # To match the Classic behavior
                return str(value).lower()
            # Coercion to StringType is allowed, e.g. dict -> str
            return str(value)

        return convert_string

    elif not isinstance(dataType, (StructType, SqlObjectType)):
        # A UUID in a list, tuple, dict, set, frozenset, deque or dict view must not
        # become null or text in a scalar or STRING position, including array elements,
        # map keys and values, and struct fields that inference skipped or misplaced.
        # UUID columns require exact UUIDs, but a UDT may use a UUID subclass.
        is_uuid = isinstance(dataType, UuidType)
        is_udt = isinstance(dataType, UserDefinedType)
        is_null = isinstance(dataType, NullType)

        def convert_value(value: Any) -> Any:
            if value is None:
                return None
            if is_uuid:
                if type(value) is not uuid.UUID:
                    raise unacceptable_value(value)
            elif is_udt:
                if type(value) is uuid.UUID:
                    raise unacceptable_value(value)
            elif type(value) not in _non_uuid_scalar_types and _contains_uuid(value):
                raise unacceptable_value(value)
            return None if is_null else value

        return convert_value

    # dataType must be StructType or SqlObjectType
    names = [f.name for f in dataType.fields]
    converters = [_create_converter(f.dataType, check_uuid=check_uuid) for f in dataType.fields]
    convert_fields = check_uuid or any(_need_converter(f.dataType) for f in dataType.fields)

    def convert_struct(obj: Any) -> Optional[Tuple]:
        if obj is None:
            return None

        if isinstance(obj, (tuple, list)):
            if check_uuid and len(obj) != len(converters):
                raise PySparkValueError(
                    errorClass="FIELD_STRUCT_LENGTH_MISMATCH",
                    messageParameters={
                        "object_length": str(len(obj)),
                        "field_length": str(len(converters)),
                    },
                )
            if convert_fields:
                return tuple(conv(v) for v, conv in zip(obj, converters))
            else:
                return tuple(obj)

        if check_uuid and isinstance(obj, uuid.UUID):
            raise unacceptable_value(obj)
        if isinstance(obj, dict):
            d = obj
        elif hasattr(obj, "__dict__"):  # object
            d = obj.__dict__
        else:
            raise PySparkTypeError(
                errorClass="UNSUPPORTED_DATA_TYPE",
                messageParameters={"data_type": type(obj).__name__},
            )

        if convert_fields:
            return tuple([conv(d.get(name)) for name, conv in zip(names, converters)])
        else:
            return tuple([d.get(name) for name in names])

    return convert_struct


_acceptable_types = {
    BooleanType: (bool,),
    ByteType: (int,),
    ShortType: (int,),
    IntegerType: (int,),
    LongType: (int,),
    FloatType: (float,),
    DoubleType: (float,),
    DecimalType: (decimal.Decimal,),
    StringType: (str,),
    CharType: (str,),
    VarcharType: (str,),
    BinaryType: (bytearray, bytes),
    UuidType: (uuid.UUID,),
    DateType: (datetime.date, datetime.datetime),
    TimeType: (datetime.time,),
    TimestampType: (datetime.datetime,),
    TimestampNTZType: (datetime.datetime,),
    TimestampNTZNanosType: (datetime.datetime,),
    TimestampLTZNanosType: (datetime.datetime,),
    DayTimeIntervalType: (datetime.timedelta,),
    ArrayType: (list, tuple, array),
    MapType: (dict,),
    StructType: (tuple, list, dict),
    SqlObjectType: (tuple, list, dict),
    GeometryType: (Geometry,),
    GeographyType: (Geography,),
    FileType: (FileRef,),
    VariantType: (
        bool,
        int,
        float,
        decimal.Decimal,
        str,
        bytearray,
        bytes,
        datetime.date,
        datetime.datetime,
        datetime.timedelta,
        tuple,
        list,
        dict,
        array,
    ),
}


def _make_type_verifier(
    dataType: DataType,
    nullable: bool = True,
    name: Optional[str] = None,
) -> Callable:
    """
    Make a verifier that checks the type of obj against dataType and raises a TypeError if they do
    not match.

    This verifier also checks the value of obj against datatype and raises a ValueError if it's not
    within the allowed range, e.g. using 128 as ByteType will overflow. Note that, Python float is
    not checked, so it will become infinity when cast to Java float, if it overflows.

    Examples
    --------
    >>> _make_type_verifier(StructType([]))(None)
    >>> _make_type_verifier(StringType())("")
    >>> _make_type_verifier(LongType())(0)
    >>> _make_type_verifier(LongType())(1 << 64) # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkValueError:...
    >>> _make_type_verifier(ArrayType(ShortType()))(list(range(3)))
    >>> _make_type_verifier(ArrayType(StringType()))(set()) # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkTypeError:...
    >>> _make_type_verifier(MapType(StringType(), IntegerType()))({})
    >>> _make_type_verifier(StructType([]))(())
    >>> _make_type_verifier(StructType([]))([])
    >>> _make_type_verifier(StructType([]))([1]) # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkValueError:...
    >>> # Check if numeric values are within the allowed range.
    >>> _make_type_verifier(ByteType())(12)
    >>> _make_type_verifier(ByteType())(1234) # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkValueError:...
    >>> _make_type_verifier(ByteType(), False)(None) # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkValueError:...
    >>> _make_type_verifier(
    ...     ArrayType(ShortType(), False))([1, None]) # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkValueError:...
    >>> _make_type_verifier(  # doctest: +IGNORE_EXCEPTION_DETAIL
    ...     MapType(StringType(), IntegerType())
    ...     )({None: 1})
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkValueError:...
    >>> schema = StructType().add("a", IntegerType()).add("b", StringType(), False)
    >>> _make_type_verifier(schema)((1, None)) # doctest: +IGNORE_EXCEPTION_DETAIL
    Traceback (most recent call last):
        ...
    pyspark.errors.exceptions.base.PySparkValueError:...
    """

    if name is None:

        def new_msg(msg: str) -> str:
            return msg

        def new_name(n: str) -> str:
            return "field %s" % n

    else:

        def new_msg(msg: str) -> str:
            return "%s: %s" % (name, msg)

        def new_name(n: str) -> str:
            return "field %s in %s" % (n, name)

    def verify_nullability(obj: Any) -> bool:
        if obj is None or (isinstance(obj, decimal.Decimal) and obj.is_nan()):
            # Spark's DecimalType doesn't support NaN,
            # casting DoubleType NaN to DecimalType will return Null.
            if nullable:
                return True
            else:
                if name is not None:
                    raise PySparkValueError(
                        errorClass="FIELD_NOT_NULLABLE_WITH_NAME",
                        messageParameters={
                            "field_name": str(name),
                        },
                    )
                raise PySparkValueError(
                    errorClass="FIELD_NOT_NULLABLE",
                    messageParameters={},
                )
        else:
            return False

    if isinstance(dataType, VectorDataType):

        def verify_vector(obj: Any) -> None:
            if obj is None:
                verify_nullability(obj)
            else:
                dataType.toInternal(obj)

        return verify_vector

    _type = type(dataType)

    def assert_acceptable_types(obj: Any) -> None:
        assert _type in _acceptable_types, new_msg(
            "unknown datatype: %s for object %r" % (dataType, obj)
        )

    def verify_acceptable_types(obj: Any) -> None:
        # subclass of them can not be fromInternal in JVM
        if type(obj) not in _acceptable_types[_type]:
            if name is not None:
                raise PySparkTypeError(
                    errorClass="FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME",
                    messageParameters={
                        "field_name": str(name),
                        "data_type": str(dataType),
                        "obj": repr(obj),
                        "obj_type": str(type(obj)),
                    },
                )
            raise PySparkTypeError(
                errorClass="FIELD_DATA_TYPE_UNACCEPTABLE",
                messageParameters={
                    "data_type": str(dataType),
                    "obj": repr(obj),
                    "obj_type": str(type(obj)),
                },
            )

    if isinstance(dataType, (StringType, CharType, VarcharType)):
        # StringType, CharType and VarcharType can work with any types
        def verify_value(obj: Any) -> None:
            pass

    elif isinstance(dataType, UserDefinedType):
        storage = dataType.sqlType()
        verifier = _make_type_verifier(storage, name=name)
        # The UUID verifier expects a Python UUID. toInternal has already encoded it as bytes.
        convert_udt = dataType.serialize if _has_type(storage, UuidType) else dataType.toInternal

        def verify_udf(obj: Any) -> None:
            if not (hasattr(obj, "__UDT__") and obj.__UDT__ == dataType):
                if name is not None:
                    raise PySparkValueError(
                        errorClass="FIELD_TYPE_MISMATCH_WITH_NAME",
                        messageParameters={
                            "field_name": str(name),
                            "obj": str(obj),
                            "data_type": str(dataType),
                        },
                    )
                raise PySparkValueError(
                    errorClass="FIELD_TYPE_MISMATCH",
                    messageParameters={
                        "obj": str(obj),
                        "data_type": str(dataType),
                    },
                )
            verifier(convert_udt(obj))

        verify_value = verify_udf

    elif isinstance(dataType, ByteType):

        def verify_byte(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            lower_bound = -128
            upper_bound = 127
            if obj < lower_bound or obj > upper_bound:
                raise PySparkValueError(
                    errorClass="VALUE_OUT_OF_BOUNDS",
                    messageParameters={
                        "arg_name": "obj",
                        "lower_bound": str(lower_bound),
                        "upper_bound": str(upper_bound),
                        "actual": str(obj),
                    },
                )

        verify_value = verify_byte

    elif isinstance(dataType, ShortType):

        def verify_short(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            lower_bound = -32768
            upper_bound = 32767
            if obj < lower_bound or obj > upper_bound:
                raise PySparkValueError(
                    errorClass="VALUE_OUT_OF_BOUNDS",
                    messageParameters={
                        "arg_name": "obj",
                        "lower_bound": str(lower_bound),
                        "upper_bound": str(upper_bound),
                        "actual": str(obj),
                    },
                )

        verify_value = verify_short

    elif isinstance(dataType, IntegerType):

        def verify_integer(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            lower_bound = -2147483648
            upper_bound = 2147483647
            if obj < lower_bound or obj > upper_bound:
                raise PySparkValueError(
                    errorClass="VALUE_OUT_OF_BOUNDS",
                    messageParameters={
                        "arg_name": "obj",
                        "lower_bound": str(lower_bound),
                        "upper_bound": str(upper_bound),
                        "actual": str(obj),
                    },
                )

        verify_value = verify_integer

    elif isinstance(dataType, LongType):

        def verify_long(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            lower_bound = -9223372036854775808
            upper_bound = 9223372036854775807
            if obj < lower_bound or obj > upper_bound:
                raise PySparkValueError(
                    errorClass="VALUE_OUT_OF_BOUNDS",
                    messageParameters={
                        "arg_name": "obj",
                        "lower_bound": str(lower_bound),
                        "upper_bound": str(upper_bound),
                        "actual": str(obj),
                    },
                )

        verify_value = verify_long

    elif isinstance(dataType, ArrayType):
        element_verifier = _make_type_verifier(
            dataType.elementType, dataType.containsNull, name="element in array %s" % name
        )

        def verify_array(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            for i in obj:
                element_verifier(i)

        verify_value = verify_array

    elif isinstance(dataType, MapType):
        key_verifier = _make_type_verifier(dataType.keyType, False, name="key of map %s" % name)
        value_verifier = _make_type_verifier(
            dataType.valueType, dataType.valueContainsNull, name="value of map %s" % name
        )

        def verify_map(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            for k, v in obj.items():
                key_verifier(k)
                value_verifier(v)

        verify_value = verify_map

    elif isinstance(dataType, (StructType, SqlObjectType)):
        verifiers = []
        for f in dataType.fields:
            verifier = _make_type_verifier(f.dataType, f.nullable, name=new_name(f.name))
            verifiers.append((f.name, verifier))

        def verify_struct(obj: Any) -> None:
            assert_acceptable_types(obj)

            if isinstance(obj, dict):
                for f, verifier in verifiers:
                    verifier(obj.get(f))
            elif isinstance(obj, (tuple, list)):
                if len(obj) != len(verifiers):
                    if name is not None:
                        raise PySparkValueError(
                            errorClass="FIELD_STRUCT_LENGTH_MISMATCH_WITH_NAME",
                            messageParameters={
                                "field_name": str(name),
                                "object_length": str(len(obj)),
                                "field_length": str(len(verifiers)),
                            },
                        )
                    raise PySparkValueError(
                        errorClass="FIELD_STRUCT_LENGTH_MISMATCH",
                        messageParameters={
                            "object_length": str(len(obj)),
                            "field_length": str(len(verifiers)),
                        },
                    )
                for v, (_, verifier) in zip(obj, verifiers):
                    verifier(v)
            elif hasattr(obj, "__dict__"):
                d = obj.__dict__
                for f, verifier in verifiers:
                    verifier(d.get(f))
            else:
                if name is not None:
                    raise PySparkTypeError(
                        errorClass="FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME",
                        messageParameters={
                            "field_name": str(name),
                            "data_type": str(dataType),
                            "obj": repr(obj),
                            "obj_type": str(type(obj)),
                        },
                    )
                raise PySparkTypeError(
                    errorClass="FIELD_DATA_TYPE_UNACCEPTABLE",
                    messageParameters={
                        "data_type": str(dataType),
                        "obj": repr(obj),
                        "obj_type": str(type(obj)),
                    },
                )

        verify_value = verify_struct

    elif isinstance(dataType, VariantType):

        def verify_variant(obj: Any) -> None:
            # The variant data type can take in any type.
            pass

        verify_value = verify_variant

    elif isinstance(dataType, GeometryType):

        def verify_geometry(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            assert isinstance(obj, Geometry)

        verify_value = verify_geometry

    elif isinstance(dataType, GeographyType):

        def verify_geography(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            assert isinstance(obj, Geography)

        verify_value = verify_geography

    elif isinstance(dataType, FileType):
        # Check offset and size as a struct column's LongType fields are checked, and the inline
        # bytes as its BinaryType fields are, so that a value the JVM would read as NULL, such
        # as a float size, is rejected here. uri, content_type and checksum must be None or
        # exactly str, which is stricter than a struct column's StringType field: its verifier
        # accepts any value, and the JVM stores such a value as a string.
        offset_verifier = _make_type_verifier(LongType(), True, name=new_name("offset"))
        size_verifier = _make_type_verifier(LongType(), True, name=new_name("size"))
        inline_verifier = _make_type_verifier(BinaryType(), True, name=new_name("inline"))
        string_fields = ("uri", "content_type", "checksum")

        def verify_string_field(field_name: str, value: Any) -> None:
            if value is not None and type(value) is not str:
                raise PySparkTypeError(
                    errorClass="FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME",
                    messageParameters={
                        "field_name": new_name(field_name),
                        "data_type": str(StringType()),
                        "obj": repr(value),
                        "obj_type": str(type(value)),
                    },
                )

        def verify_file(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)
            assert isinstance(obj, FileRef)
            for f in string_fields:
                verify_string_field(f, getattr(obj, f))
            offset_verifier(obj.offset)
            size_verifier(obj.size)
            inline_verifier(obj._inline)

        verify_value = verify_file

    else:

        def verify_default(obj: Any) -> None:
            assert_acceptable_types(obj)
            verify_acceptable_types(obj)

        verify_value = verify_default

    def verify(obj: Any) -> None:
        if not verify_nullability(obj):
            verify_value(obj)

    return verify


# This is used to unpickle a Row from JVM
def _create_row_inbound_converter(dataType: DataType) -> Callable:
    return lambda *a: dataType.fromInternal(a)


def _create_row(
    fields: Union["Row", List[str]], values: Union[Tuple[Any, ...], List[Any]]
) -> "Row":
    row = Row(*values)
    row.__fields__ = fields
    return row


class Row(tuple):
    """
    A row in :class:`DataFrame`.
    The fields in it can be accessed:

    * like attributes (``row.key``)
    * like dictionary values (``row[key]``)

    ``key in row`` will search through row keys.

    Row can be used to create a row object by using named arguments.
    It is not allowed to omit a named argument to represent that the value is
    None or missing. This should be explicitly set to None in this case.

    .. versionchanged:: 3.0.0
        Rows created from named arguments no longer have
        field names sorted alphabetically and will be ordered in the position as
        entered.

    Examples
    --------
    >>> from pyspark.sql import Row
    >>> row = Row(name="Alice", age=11)
    >>> row
    Row(name='Alice', age=11)
    >>> row['name'], row['age']
    ('Alice', 11)
    >>> row.name, row.age
    ('Alice', 11)
    >>> 'name' in row
    True
    >>> 'wrong_key' in row
    False

    Row also can be used to create another Row like class, then it
    could be used to create Row objects, such as

    >>> Person = Row("name", "age")
    >>> Person
    <Row('name', 'age')>
    >>> 'name' in Person
    True
    >>> 'wrong_key' in Person
    False
    >>> Person("Alice", 11)
    Row(name='Alice', age=11)

    This form can also be used to create rows as tuple values, i.e. with unnamed
    fields.

    >>> row1 = Row("Alice", 11)
    >>> row2 = Row(name="Alice", age=11)
    >>> row1 == row2
    True
    """

    @overload
    def __new__(cls, *args: str) -> "Row": ...

    @overload
    def __new__(cls, **kwargs: Any) -> "Row": ...

    def __new__(cls, *args: Optional[str], **kwargs: Optional[Any]) -> "Row":
        if args and kwargs:
            raise PySparkValueError(
                errorClass="CANNOT_SET_TOGETHER",
                messageParameters={"arg_list": "args and kwargs"},
            )
        if kwargs:
            # create row objects
            row = tuple.__new__(cls, list(kwargs.values()))
            row.__fields__ = list(kwargs.keys())
            return row
        else:
            # create row class or objects
            return tuple.__new__(cls, args)

    def asDict(self, recursive: bool = False) -> Dict[str, Any]:
        """
        Return as a dict

        Parameters
        ----------
        recursive : bool, optional
            turns the nested Rows to dict (default: False).

        Notes
        -----
        If a row contains duplicate field names, e.g., the rows of a join
        between two :class:`DataFrame` that both have the fields of same names,
        one of the duplicate fields will be selected by ``asDict``. ``__getitem__``
        will also return one of the duplicate fields, however returned value might
        be different to ``asDict``.

        Examples
        --------
        >>> from pyspark.sql import Row
        >>> Row(name="Alice", age=11).asDict() == {'name': 'Alice', 'age': 11}
        True
        >>> row = Row(key=1, value=Row(name='a', age=2))
        >>> row.asDict() == {'key': 1, 'value': Row(name='a', age=2)}
        True
        >>> row.asDict(True) == {'key': 1, 'value': {'name': 'a', 'age': 2}}
        True
        """
        if not hasattr(self, "__fields__"):
            raise PySparkTypeError(
                errorClass="CANNOT_CONVERT_TYPE",
                messageParameters={
                    "from_type": "Row",
                    "to_type": "dict",
                },
            )

        if recursive:

            def conv(obj: Any) -> Any:
                if isinstance(obj, Row):
                    return obj.asDict(True)
                elif isinstance(obj, list):
                    return [conv(o) for o in obj]
                elif isinstance(obj, dict):
                    return dict((k, conv(v)) for k, v in obj.items())
                else:
                    return obj

            return dict(zip(self.__fields__, (conv(o) for o in self)))
        else:
            return dict(zip(self.__fields__, self))

    def __contains__(self, item: Any) -> bool:
        if hasattr(self, "__fields__"):
            return item in self.__fields__
        else:
            return super().__contains__(item)

    # let object acts like class
    def __call__(self, *args: Any) -> "Row":
        """create new Row object"""
        if len(args) > len(self):
            raise PySparkValueError(
                errorClass="TOO_MANY_VALUES",
                messageParameters={
                    "expected": str(len(self)),
                    "item": "fields",
                    "actual": str(len(args)),
                },
            )
        return _create_row(self, args)

    def __getitem__(self, item: Any) -> Any:
        if isinstance(item, (int, slice)):
            return super().__getitem__(item)
        try:
            # it will be slow when it has many fields,
            # but this will not be used in normal cases
            idx = self.__fields__.index(item)
            return super().__getitem__(idx)
        except IndexError:
            raise PySparkKeyError(errorClass="KEY_NOT_EXISTS", messageParameters={"key": str(item)})
        except ValueError:
            raise PySparkValueError(item)

    def __getattr__(self, item: str) -> Any:
        if item.startswith("__"):
            raise PySparkAttributeError(
                errorClass="ATTRIBUTE_NOT_SUPPORTED", messageParameters={"attr_name": item}
            )
        try:
            # it will be slow when it has many fields,
            # but this will not be used in normal cases
            idx = self.__fields__.index(item)
            return self[idx]
        except IndexError:
            raise PySparkAttributeError(
                errorClass="ATTRIBUTE_NOT_SUPPORTED", messageParameters={"attr_name": item}
            )
        except ValueError:
            raise PySparkAttributeError(
                errorClass="ATTRIBUTE_NOT_SUPPORTED", messageParameters={"attr_name": item}
            )

    def __setattr__(self, key: Any, value: Any) -> None:
        if key != "__fields__":
            raise PySparkRuntimeError(
                errorClass="READ_ONLY",
                messageParameters={"object": "Row"},
            )
        self.__dict__[key] = value

    def __reduce__(
        self,
    ) -> Union[str, Tuple[Any, ...]]:
        """Returns a tuple so Python knows how to pickle Row."""
        if hasattr(self, "__fields__"):
            return (_create_row, (self.__fields__, tuple(self)))
        else:
            return tuple.__reduce__(self)

    def __repr__(self) -> str:
        """Printable representation of Row used in Python REPL."""
        if hasattr(self, "__fields__"):
            return "Row(%s)" % ", ".join(
                "%s=%r" % (k, v) for k, v in zip(self.__fields__, tuple(self))
            )
        else:
            return "<Row(%s)>" % ", ".join(repr(field) for field in self)


class DateConverter:
    def can_convert(self, obj: Any) -> bool:
        return isinstance(obj, datetime.date)

    def convert(self, obj: datetime.date, gateway_client: "GatewayClient") -> "JavaGateway":
        from py4j.java_gateway import JavaClass

        Date = JavaClass("java.sql.Date", gateway_client)
        return Date.valueOf(obj.strftime("%Y-%m-%d"))


class TimeConverter:
    def can_convert(self, obj: Any) -> bool:
        return isinstance(obj, datetime.time)

    def convert(self, obj: datetime.time, gateway_client: "GatewayClient") -> "JavaGateway":
        from py4j.java_gateway import JavaClass

        LocalTime = JavaClass("java.time.LocalTime", gateway_client)
        return LocalTime.of(obj.hour, obj.minute, obj.second, obj.microsecond * 1000)


class DatetimeConverter:
    def can_convert(self, obj: Any) -> bool:
        return isinstance(obj, datetime.datetime)

    def convert(self, obj: datetime.datetime, gateway_client: "GatewayClient") -> "JavaGateway":
        from py4j.java_gateway import JavaClass

        Timestamp = JavaClass("java.sql.Timestamp", gateway_client)
        seconds = (
            calendar.timegm(obj.utctimetuple()) if obj.tzinfo else time.mktime(obj.timetuple())
        )
        t = Timestamp(int(seconds) * 1000)
        t.setNanos(obj.microsecond * 1000)
        return t


class DatetimeNTZConverter:
    def can_convert(self, obj: Any) -> bool:
        from pyspark.sql.utils import is_timestamp_ntz_preferred

        return (
            isinstance(obj, datetime.datetime)
            and obj.tzinfo is None
            and is_timestamp_ntz_preferred()
        )

    def convert(self, obj: datetime.datetime, gateway_client: "GatewayClient") -> "JavaGateway":
        from py4j.java_gateway import JavaClass

        seconds = calendar.timegm(obj.utctimetuple())
        DateTimeUtils = JavaClass(
            "org.apache.spark.sql.catalyst.util.DateTimeUtils",
            gateway_client,
        )
        return DateTimeUtils.microsToLocalDateTime(int(seconds) * 1000000 + obj.microsecond)


class DayTimeIntervalTypeConverter:
    def can_convert(self, obj: Any) -> bool:
        return isinstance(obj, datetime.timedelta)

    def convert(self, obj: datetime.timedelta, gateway_client: "GatewayClient") -> "JavaGateway":
        from py4j.java_gateway import JavaClass

        IntervalUtils = JavaClass(
            "org.apache.spark.sql.catalyst.util.IntervalUtils",
            gateway_client,
        )
        return IntervalUtils.microsToDuration(
            (math.floor(obj.total_seconds()) * 1000000) + obj.microseconds
        )


class NumpyScalarConverter:
    def can_convert(self, obj: Any) -> bool:
        from pyspark.testing.utils import have_numpy

        if have_numpy:
            import numpy as np

            return isinstance(obj, np.generic)
        return False

    def convert(self, obj: "np.generic", gateway_client: "GatewayClient") -> Any:
        return obj.item()


class NumpyArrayConverter:
    def _from_numpy_type_to_java_type(
        self, nt: "np.dtype", gateway: "JavaGateway"
    ) -> Optional["JavaClass"]:
        """Convert NumPy type to Py4J Java type."""
        import numpy as np

        if nt in [np.dtype("int8"), np.dtype("int16")]:
            # Mapping int8 to gateway.jvm.byte causes
            #   TypeError: 'bytes' object does not support item assignment
            return gateway.jvm.short
        elif nt == np.dtype("int32"):
            return gateway.jvm.int
        elif nt == np.dtype("int64"):
            return gateway.jvm.long
        elif nt == np.dtype("float32"):
            return gateway.jvm.float
        elif nt == np.dtype("float64"):
            return gateway.jvm.double
        elif nt == np.dtype("bool"):
            return gateway.jvm.boolean
        elif nt.type == np.dtype("str"):
            return gateway.jvm.String

        return None

    def can_convert(self, obj: Any) -> bool:
        from pyspark.testing.utils import have_numpy

        if have_numpy:
            import numpy as np

            return isinstance(obj, np.ndarray) and obj.ndim == 1
        return False

    def convert(self, obj: "np.ndarray", gateway_client: "GatewayClient") -> "JavaGateway":
        from pyspark import SparkContext

        gateway = SparkContext._gateway
        assert gateway is not None
        plist = obj.tolist()

        jtpe = self._from_numpy_type_to_java_type(obj.dtype, gateway)
        if jtpe is None:
            raise PySparkTypeError(
                errorClass="UNSUPPORTED_NUMPY_ARRAY_SCALAR",
                messageParameters={"dtype": str(obj.dtype)},
            )
        jarr = gateway.new_array(jtpe, len(obj))
        for i in range(len(plist)):
            jarr[i] = plist[i]
        return jarr


if not is_remote_only():
    from py4j.protocol import register_input_converter

    # datetime is a subclass of date, we should register DatetimeConverter first
    register_input_converter(DatetimeNTZConverter())
    register_input_converter(DatetimeConverter())
    register_input_converter(DateConverter())
    register_input_converter(TimeConverter())
    register_input_converter(DayTimeIntervalTypeConverter())
    register_input_converter(NumpyScalarConverter())
    # NumPy array satisfies py4j.java_collections.ListConverter,
    # so prepend NumpyArrayConverter
    register_input_converter(NumpyArrayConverter(), prepend=True)


def _test() -> None:
    import doctest

    from pyspark.sql import SparkSession

    globs = globals()
    globs["spark"] = SparkSession.builder.getOrCreate()
    failure_count, test_count = doctest.testmod(
        globs=globs, optionflags=doctest.ELLIPSIS | doctest.NORMALIZE_WHITESPACE
    )
    if failure_count:
        sys.exit(-1)


if __name__ == "__main__":
    _test()
