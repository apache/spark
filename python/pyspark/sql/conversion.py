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

import array
import datetime
import decimal
import functools
import math
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
    overload,
)

import pyspark
from pyspark.errors import PySparkNotImplementedError, PySparkRuntimeError, PySparkValueError
from pyspark.sql.pandas.types import (
    _create_converter_to_pandas,
    _dedup_names,
    _deduplicate_field_names,
    from_arrow_schema,
    to_arrow_schema,
)
from pyspark.sql.pandas.utils import require_minimum_pyarrow_version
from pyspark.sql.types import (
    AnyTimestampNanoType,
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FileRef,
    FileType,
    FloatType,
    Geography,
    GeographyType,
    Geometry,
    GeometryType,
    IntegerType,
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
    VariantType,
    VariantVal,
    YearMonthIntervalType,
    _create_row,
    _has_type,
)

if TYPE_CHECKING:
    import numpy as np
    import pandas as pd
    import pyarrow as pa


class ArrowBatchTransformer:
    """
    Pure functions that transform Arrow RecordBatches and Tables.
    They should have no side effects (no I/O, no writing to streams).
    """

    @staticmethod
    def resize_batches(
        batches: Iterator["pa.RecordBatch"], max_bytes: int
    ) -> Iterator["pa.RecordBatch"]:
        """
        Slice each RecordBatch down toward ``max_bytes``.

        A batch estimated larger than ``max_bytes`` is split into
        ``ceil(nbytes / max_bytes)`` slices, with the rows divided as evenly as
        possible across them; a batch already within ``max_bytes`` (or empty) is
        yielded unchanged. Slicing is zero-copy: each slice is a view over the
        input batch's buffers, not a copy. This is a best-effort estimate: the
        per-slice byte size is not measured, so a skewed, variable-width batch
        can still exceed ``max_bytes``.

        The examples below use ``max_bytes = 256 MB``.

        Case 1 - larger than max_bytes, so it is split. A 700 MB batch of
        1,000,000 rows -> ceil(700 / 256) = 3 slices; the rows do not divide
        evenly, so they are balanced to 333,333 / 333,333 / 333,334:

          in   +-----------------------------------+
               |       700 MB, 1,000,000 rows      |
               +-----------------------------------+
          out  +-----------+-----------+-----------+
               |  ~233 MB  |  ~233 MB  |  ~233 MB  |
               |  333,333  |  333,333  |  333,334  |
               +-----------+-----------+-----------+

        Case 2 - within max_bytes, so it is passed through unchanged. An 80 MB
        batch of 500,000 rows -> 1 batch, identical to the input:

          in   +-- 80 MB, 500,000 rows --+
               +-------------------------+
          out  +-- 80 MB, 500,000 rows --+
               +-------------------------+

        Case 3 - empty (0 rows), so it is passed through unchanged:

          in   +-- 0 rows --+
               +------------+
          out  +-- 0 rows --+
               +------------+
        """
        for batch in batches:
            num_rows = batch.num_rows
            if num_rows == 0:
                yield batch
                continue

            nbytes = batch.nbytes
            if nbytes <= max_bytes:
                yield batch
                continue

            num_slices = min(math.ceil(nbytes / max_bytes), num_rows)
            for i in range(num_slices):
                offset = i * num_rows // num_slices
                length = (i + 1) * num_rows // num_slices - offset
                yield batch.slice(offset, length)

    @staticmethod
    def flatten_struct(batch: "pa.RecordBatch", column_index: int = 0) -> "pa.RecordBatch":
        """
        Flatten a struct column at given index into a RecordBatch.

        Used by:
            - SQL_GROUPED_MAP_ARROW_UDF mapper
            - SQL_GROUPED_MAP_ARROW_ITER_UDF mapper
        """
        import pyarrow as pa

        struct = batch.column(column_index)
        return pa.RecordBatch.from_arrays(struct.flatten(), schema=pa.schema(struct.type))

    @classmethod
    def select_columns(cls, batch: "pa.RecordBatch", column_indices: list[int]) -> "pa.RecordBatch":
        """
        Select a subset of columns from a RecordBatch by index.

        Used by:
            - SQL_COGROUPED_MAP_ARROW_UDF handler
            - SQL_GROUPED_MAP_ARROW_UDF handler
            - SQL_GROUPED_MAP_ARROW_ITER_UDF handler
        """
        import pyarrow as pa

        # Read once: `columns` and `schema.names` build a new list on each access.
        columns, names = batch.columns, batch.schema.names
        return pa.RecordBatch.from_arrays(
            [columns[i] for i in column_indices],
            [names[i] for i in column_indices],
        )

    @classmethod
    def concat_batches(
        cls, batches: Iterable["pa.RecordBatch"], schema: Optional["pa.Schema"] = None
    ) -> "pa.RecordBatch":
        """Concatenate same-schema RecordBatches by row.

        ``batches`` may be any iterable of RecordBatches and is consumed once, and zero-row
        batches are dropped. If no rows remain, an empty batch of ``schema`` is returned, or an
        error is raised when ``schema`` is not given. A single remaining batch is returned
        unchanged. PyArrow before 19.0.0 has no ``concat_batches``; the fallback concatenates
        the equivalent StructArrays and converts the result back to a RecordBatch.
        """
        import pyarrow as pa

        batches = [batch for batch in batches if batch.num_rows]
        if not batches:
            if schema is None:
                raise PySparkValueError("concat_batches needs a schema when the input has no rows")
            return pa.RecordBatch.from_pylist([], schema=schema)
        if len(batches) == 1:
            return batches[0]
        if hasattr(pa, "concat_batches"):
            return pa.concat_batches(batches)
        return pa.RecordBatch.from_struct_array(
            pa.concat_arrays([batch.to_struct_array() for batch in batches])
        )

    @staticmethod
    def wrap_struct(batch: "pa.RecordBatch") -> "pa.RecordBatch":
        """
        Wrap a RecordBatch's columns into a single struct column.

        Used by: Arrow UDF mappers in worker.py to re-wrap flattened batches
        before serialization.
        """
        import pyarrow as pa

        if batch.num_columns == 0:
            # When batch has no column, it should still create
            # an empty batch with the number of rows set.
            struct = pa.array([{}] * batch.num_rows)
        else:
            struct = pa.StructArray.from_arrays(batch.columns, fields=pa.struct(list(batch.schema)))
        return pa.RecordBatch.from_arrays([struct], ["_0"])

    @classmethod
    def enforce_schema(
        cls,
        batch: Union["pa.RecordBatch", "pa.Table"],
        arrow_schema: "pa.Schema",
        *,
        arrow_cast: bool = True,
        safecheck: bool = True,
        reorder_by_name: bool = True,
    ) -> Union["pa.RecordBatch", "pa.Table"]:
        """
        Enforce a target schema on an Arrow RecordBatch or Table.

        Parameters
        ----------
        batch : pa.RecordBatch or pa.Table
            Input to transform. Output is of the same container type.
        arrow_schema : pa.Schema
            Target Arrow schema. Callers should pre-compute this once via
            to_arrow_schema() to avoid repeated conversion.
        arrow_cast : bool, default True
            If True, cast mismatched types to the target type.
            If False, raise an error on type mismatch instead of casting.
        safecheck : bool, default True
            If True, use safe casting (fails on overflow/truncation).
        reorder_by_name : bool, default True
            If True, match columns by name and reorder to the target order; any
            missing or extra names raise ``RESULT_COLUMN_NAMES_MISMATCH``. Output
            columns are renamed to target names.
            If False, match columns by position (ignore names) and preserve the
            original column names in the output.

        Returns
        -------
        pa.RecordBatch or pa.Table
            Same container type as ``batch``, with columns matched (and possibly
            reordered/cast) per the target schema.

        Raises
        ------
        PySparkRuntimeError
            ``RESULT_COLUMN_NAMES_MISMATCH`` when ``reorder_by_name=True`` and the
            batch has missing or extra column names.
            ``RESULT_COLUMN_TYPES_MISMATCH`` when any column's type does not match
            the target (and either ``arrow_cast=False`` or the cast itself fails).
            ``RESULT_COLUMN_SCHEMA_MISMATCH`` when ``reorder_by_name=False`` and the
            batch has a different number of columns than the target schema.
        """
        import pyarrow as pa

        if batch.num_columns == 0 or len(arrow_schema) == 0:
            return batch

        # Fast path: schema already matches (ignoring metadata), no work needed
        if batch.schema.equals(arrow_schema, check_metadata=False):
            return batch

        target_names = [field.name for field in arrow_schema]

        # Step 1: pick source columns from batch to align with target schema
        if reorder_by_name:
            batch_names = [batch.schema.field(i).name for i in range(batch.num_columns)]
            missing = sorted(set(target_names) - set(batch_names))
            extra = sorted(set(batch_names) - set(target_names))
            if missing or extra:
                raise PySparkRuntimeError(
                    errorClass="RESULT_COLUMN_NAMES_MISMATCH",
                    messageParameters={
                        "missing": f" Missing: {', '.join(missing)}." if missing else "",
                        "extra": f" Unexpected: {', '.join(extra)}." if extra else "",
                    },
                )
            source_columns = [batch.column(name) for name in target_names]
            output_names = target_names
        else:
            # Positional: require exact column-count match, then take columns by
            # index, preserving the batch's original column names.
            if batch.num_columns != len(arrow_schema):
                raise PySparkRuntimeError(
                    errorClass="RESULT_COLUMN_SCHEMA_MISMATCH",
                    messageParameters={
                        "expected": str(len(arrow_schema)),
                        "actual": str(batch.num_columns),
                    },
                )
            source_columns = [batch.column(i) for i in range(len(arrow_schema))]
            output_names = [batch.schema.field(i).name for i in range(len(arrow_schema))]

        # Step 2: check types / cast, collect all mismatches
        type_mismatches = []
        coerced_arrays = []
        for field, arr in zip(arrow_schema, source_columns):
            if arr.type == field.type:
                coerced_arrays.append(arr)
            elif not arrow_cast:
                type_mismatches.append((field.name, field.type, arr.type))
                coerced_arrays.append(arr)
            else:
                try:
                    coerced_arrays.append(arr.cast(target_type=field.type, safe=safecheck))
                except (pa.ArrowInvalid, pa.ArrowTypeError):
                    type_mismatches.append((field.name, field.type, arr.type))
                    coerced_arrays.append(arr)

        if type_mismatches:
            raise PySparkRuntimeError(
                errorClass="RESULT_COLUMN_TYPES_MISMATCH",
                messageParameters={
                    "mismatch": ", ".join(
                        f"column '{name}' (expected {expected}, actual {actual})"
                        for name, expected, actual in type_mismatches
                    )
                },
            )

        # Preserve input container type (Table vs RecordBatch)
        if isinstance(batch, pa.Table):
            return pa.Table.from_arrays(coerced_arrays, names=output_names)
        return pa.RecordBatch.from_arrays(coerced_arrays, names=output_names)


class PandasToArrowConversion:
    """
    Conversion utilities from pandas data to Arrow.
    """

    @classmethod
    def from_pandas(
        cls,
        data: Union["pd.DataFrame", Sequence[Union["pd.Series", "pd.DataFrame"]]],
        schema: StructType,
        *,
        timezone: Optional[str] = None,
        safecheck: bool = True,
        arrow_cast: bool = False,
        prefers_large_types: bool = False,
        assign_cols_by_name: bool = False,
        int_to_decimal_coercion_enabled: bool = False,
        ignore_unexpected_complex_type_values: bool = False,
        use_legacy_error_handling: bool = False,
    ) -> "pa.RecordBatch":
        """
        Convert a pandas DataFrame or list of Series/DataFrames to an Arrow RecordBatch.

        Parameters
        ----------
        data : pd.DataFrame or list of pd.Series/pd.DataFrame
            Input data - either a single DataFrame, or a list of Series/DataFrames
            (one per schema field). A list of DataFrames is used when UDFs return struct
            types as DataFrames (e.g., applyInPandas with state).
        schema : StructType
            Spark schema defining the types for each column
        timezone : str, optional
            Timezone for timestamp conversion
        safecheck : bool
            Whether to use safe Arrow conversion (default True)
        arrow_cast : bool
            Whether to allow Arrow casting on type mismatch (default False)
        prefers_large_types : bool
            Whether to prefer large Arrow types (default False)
        assign_cols_by_name : bool
            Whether to reorder DataFrame columns by name to match schema (default False)
        int_to_decimal_coercion_enabled : bool
            Whether to enable int to decimal coercion (default False)
        ignore_unexpected_complex_type_values : bool
            Whether to ignore unexpected complex type values in converter (default False)
        use_legacy_error_handling : bool
            Whether to use legacy error handling and error messages. Legacy handling
            catches ArrowException (including ArrowTypeError) for the cast fallback.
            The new error handling only catches ArrowInvalid for the fallback;
            ArrowTypeError is raised without retrying the conversion. (default False)

        Returns
        -------
        pa.RecordBatch
        """
        import pandas as pd
        import pyarrow as pa

        from pyspark.sql.pandas.types import to_arrow_type

        # Handle empty schema (0 columns)
        # Use dummy column + select([]) to preserve row count (PyArrow limitation workaround)
        if len(schema.fields) == 0:
            num_rows = len(data[0]) if isinstance(data, list) and data else len(data)
            return pa.RecordBatch.from_pydict({"_": [None] * num_rows}).select([])

        # Handle empty DataFrame (0 columns) with non-empty schema
        # This happens when user returns pd.DataFrame() for struct types
        if isinstance(data, pd.DataFrame) and len(data.columns) == 0:
            arrow_type = to_arrow_type(
                schema, timezone=timezone, prefers_large_types=prefers_large_types
            )
            return pa.RecordBatch.from_struct_array(pa.array([{}] * len(data), arrow_type))

        # Normalize input: reorder DataFrame columns by schema names if needed,
        # then extract columns as a list for uniform iteration.
        columns: List[Union["pd.Series", "pd.DataFrame"]]
        if isinstance(data, pd.DataFrame):
            if assign_cols_by_name and any(isinstance(c, str) for c in data.columns):
                data = data[schema.names]
            columns = [data.iloc[:, i] for i in range(len(schema.fields))]
        else:
            columns = list(data)

        converted: List[Union["pa.Array", "pa.ChunkedArray"]] = []
        for col, field in zip(columns, schema.fields):
            if isinstance(col, pd.DataFrame):
                assert isinstance(field.dataType, (StructType, SqlObjectType))
                nested_batch = cls.from_pandas(
                    col,
                    (
                        field.dataType
                        if isinstance(field.dataType, StructType)
                        else field.dataType._struct
                    ),
                    timezone=timezone,
                    safecheck=safecheck,
                    arrow_cast=arrow_cast,
                    prefers_large_types=prefers_large_types,
                    assign_cols_by_name=assign_cols_by_name,
                    int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
                    ignore_unexpected_complex_type_values=ignore_unexpected_complex_type_values,
                    use_legacy_error_handling=use_legacy_error_handling,
                )
                # Wrap the nested RecordBatch as a single StructArray column
                converted.append(ArrowBatchTransformer.wrap_struct(nested_batch).column(0))
            else:
                assert isinstance(col, pd.Series)
                converted.append(
                    cls._convert_column(
                        col,
                        field,
                        timezone=timezone,
                        safecheck=safecheck,
                        arrow_cast=arrow_cast,
                        prefers_large_types=prefers_large_types,
                        int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
                        ignore_unexpected_complex_type_values=ignore_unexpected_complex_type_values,
                        use_legacy_error_handling=use_legacy_error_handling,
                    )
                )

        # pa.Array.from_pandas returns a pa.ChunkedArray for a chunked arrow-backed Series
        # (e.g. a pyarrow-backed extension dtype), which pa.RecordBatch.from_arrays rejects.
        arrays = [a.combine_chunks() if isinstance(a, pa.ChunkedArray) else a for a in converted]
        return pa.RecordBatch.from_arrays(arrays, schema.names)

    @classmethod
    def _convert_column(
        cls,
        series: "pd.Series",
        field: StructField,
        *,
        timezone: Optional[str] = None,
        safecheck: bool = True,
        arrow_cast: bool = False,
        prefers_large_types: bool = False,
        int_to_decimal_coercion_enabled: bool = False,
        ignore_unexpected_complex_type_values: bool = False,
        use_legacy_error_handling: bool = False,
    ) -> Union["pa.Array", "pa.ChunkedArray"]:
        """Dispatch a pandas column to its conversion strategy."""
        # Future NumPy and PyArrow strategies will be selected here; use legacy for now.
        return cls._convert_column_legacy(
            series,
            field,
            timezone=timezone,
            safecheck=safecheck,
            arrow_cast=arrow_cast,
            prefers_large_types=prefers_large_types,
            int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
            ignore_unexpected_complex_type_values=ignore_unexpected_complex_type_values,
            use_legacy_error_handling=use_legacy_error_handling,
        )

    @classmethod
    def _convert_column_legacy(
        cls,
        series: "pd.Series",
        field: StructField,
        *,
        timezone: Optional[str] = None,
        safecheck: bool = True,
        arrow_cast: bool = False,
        prefers_large_types: bool = False,
        int_to_decimal_coercion_enabled: bool = False,
        ignore_unexpected_complex_type_values: bool = False,
        use_legacy_error_handling: bool = False,
    ) -> Union["pa.Array", "pa.ChunkedArray"]:
        """Convert a pandas column using the legacy conversion strategy."""
        import pandas as pd
        import pyarrow as pa

        from pyspark.errors import PySparkTypeError, PySparkValueError
        from pyspark.sql.pandas.types import _create_converter_from_pandas, to_arrow_type

        field_name = field.name
        ret_type = field.dataType

        if isinstance(series.dtype, pd.CategoricalDtype):
            series = series.astype(series.dtype.categories.dtype)

        arrow_type = to_arrow_type(
            ret_type, timezone=timezone, prefers_large_types=prefers_large_types
        )
        series = _create_converter_from_pandas(
            ret_type,
            timezone=timezone,
            error_on_duplicated_field_names=False,
            int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
            ignore_unexpected_complex_type_values=ignore_unexpected_complex_type_values,
        )(series)

        mask = None if hasattr(series.array, "__arrow_array__") else series.isnull()

        if use_legacy_error_handling:
            # Legacy error handling: both ArrowInvalid and ArrowTypeError can
            # trigger the cast fallback when arrow_cast is enabled.
            try:
                try:
                    return pa.Array.from_pandas(series, mask=mask, type=arrow_type, safe=safecheck)
                except pa.lib.ArrowException:  # broad: includes ArrowTypeError
                    if arrow_cast:
                        return pa.Array.from_pandas(series, mask=mask).cast(
                            target_type=arrow_type, safe=safecheck
                        )
                    raise
            except pa.lib.ArrowException as e:
                error_msg = (
                    "Exception thrown when converting pandas.Series (%s) "
                    "with name '%s' to Arrow Array (%s)." % (series.dtype, field_name, arrow_type)
                )
                if isinstance(e, TypeError):
                    raise PySparkTypeError(error_msg) from e
                if safecheck:
                    error_msg += (
                        " It can be caused by overflows or other "
                        "unsafe conversions warned by Arrow. Arrow safe "
                        "type check can be disabled by using SQL config "
                        "`spark.sql.execution.pandas."
                        "convertToArrowArraySafely`."
                    )
                raise PySparkValueError(error_msg) from e
        else:
            # Non-legacy path: only ArrowInvalid triggers the cast fallback.
            # ArrowTypeError must NOT be silently cast.
            try:
                try:
                    return pa.Array.from_pandas(series, mask=mask, type=arrow_type, safe=safecheck)
                except pa.lib.ArrowInvalid:  # narrow: skip ArrowTypeError
                    if arrow_cast:
                        return pa.Array.from_pandas(series, mask=mask).cast(
                            target_type=arrow_type, safe=safecheck
                        )
                    raise
            except TypeError as e:
                raise PySparkTypeError(
                    f"Cannot convert the output value of the column "
                    f"'{field_name}' with type '{series.dtype}' to the "
                    f"specified return type of the column: '{arrow_type}'."
                    f" Please check if the data types match and try again."
                ) from e
            except ValueError as e:
                error_msg = (
                    f"Failed to convert the value of the column "
                    f"'{field_name}' with type '{series.dtype}' to Arrow "
                    f"type '{arrow_type}'."
                )
                if safecheck:
                    error_msg += (
                        " It can be caused by overflows or other unsafe "
                        "conversions warned by Arrow. Arrow safe type "
                        "check can be disabled by using SQL config "
                        "`spark.sql.execution.pandas."
                        "convertToArrowArraySafely`."
                    )
                raise PySparkValueError(error_msg) from e


class LocalDataToArrowConversion:
    """
    Conversion from local data (except pandas DataFrame and numpy ndarray) to Arrow.
    """

    @staticmethod
    def _need_converter(
        dataType: DataType,
        nullable: bool = True,
    ) -> bool:
        if not nullable:
            # always check the nullability
            return True
        elif isinstance(dataType, NullType):
            # always check the nullability
            return True
        elif isinstance(dataType, (StructType, SqlObjectType)):
            # Struct maybe rows, should convert to dict.
            return True
        elif isinstance(dataType, ArrayType):
            return LocalDataToArrowConversion._need_converter(
                dataType.elementType, dataType.containsNull
            )
        elif isinstance(dataType, MapType):
            # Different from PySpark, here always needs conversion,
            # since an Arrow Map requires a list of tuples.
            return True
        elif isinstance(dataType, BinaryType):
            return True
        elif isinstance(dataType, (TimestampType, TimestampNTZType, AnyTimestampNanoType)):
            # Always truncate
            return True
        elif isinstance(dataType, DecimalType):
            # Convert Decimal('NaN') to None
            # Rescale Decimal values
            return True
        elif isinstance(dataType, StringType):
            # Coercion to StringType is allowed
            return True
        elif isinstance(dataType, UserDefinedType):
            return True
        elif isinstance(dataType, VariantType):
            return True
        elif isinstance(dataType, GeometryType):
            return True
        elif isinstance(dataType, GeographyType):
            return True
        elif isinstance(dataType, FileType):
            return True
        else:
            return False

    @overload
    @staticmethod
    def _create_converter(
        dataType: DataType, nullable: bool = True, *, int_to_decimal_coercion_enabled: bool = False
    ) -> Callable:
        pass

    @overload
    @staticmethod
    def _create_converter(
        dataType: DataType,
        nullable: bool = True,
        *,
        none_on_identity: bool = False,
        int_to_decimal_coercion_enabled: bool = False,
    ) -> Optional[Callable]:
        pass

    @staticmethod
    def _create_converter(
        dataType: DataType,
        nullable: bool = True,
        *,
        none_on_identity: bool = False,
        int_to_decimal_coercion_enabled: bool = False,
    ) -> Optional[Callable]:
        assert dataType is not None and isinstance(dataType, DataType)
        assert isinstance(nullable, bool)

        if not LocalDataToArrowConversion._need_converter(dataType, nullable):
            if none_on_identity:
                return None
            else:
                return lambda value: value

        if isinstance(dataType, NullType):

            def convert_null(value: Any) -> Any:
                if value is not None:
                    raise PySparkValueError(f"input for {dataType} must be None, but got {value}")
                return None

            return convert_null

        elif isinstance(dataType, (StructType, SqlObjectType)):
            field_names = dataType.fieldNames()
            len_field_names = len(field_names)
            dedup_field_names = _dedup_names(dataType.names)

            field_convs = [
                LocalDataToArrowConversion._create_converter(
                    field.dataType,
                    field.nullable,
                    none_on_identity=True,
                    int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
                )
                for field in dataType.fields
            ]

            def convert_struct(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                else:
                    # The `value` should be tuple, dict, or have `__dict__`.
                    if isinstance(value, tuple):  # `Row` inherits `tuple`
                        if len(value) != len_field_names:
                            raise PySparkValueError(
                                errorClass="AXIS_LENGTH_MISMATCH",
                                messageParameters={
                                    "expected_length": str(len_field_names),
                                    "actual_length": str(len(value)),
                                },
                            )
                        return {
                            dedup_field_names[i]: (
                                field_convs[i](value[i])  # type: ignore[misc]
                                if field_convs[i] is not None
                                else value[i]
                            )
                            for i in range(len_field_names)
                        }
                    elif isinstance(value, dict):
                        return {
                            dedup_field_names[i]: (
                                field_convs[i](value.get(field))  # type: ignore[misc]
                                if field_convs[i] is not None
                                else value.get(field)
                            )
                            for i, field in enumerate(field_names)
                        }
                    else:
                        assert hasattr(value, "__dict__"), f"{type(value)} {value}"
                        value = value.__dict__
                        return {
                            dedup_field_names[i]: (
                                field_convs[i](value.get(field))  # type: ignore[misc]
                                if field_convs[i] is not None
                                else value.get(field)
                            )
                            for i, field in enumerate(field_names)
                        }

            return convert_struct

        elif isinstance(dataType, ArrayType):
            element_conv = LocalDataToArrowConversion._create_converter(
                dataType.elementType,
                dataType.containsNull,
                none_on_identity=True,
                int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
            )

            if element_conv is None:

                def convert_array(value: Any) -> Any:
                    if value is None:
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None
                    else:
                        assert isinstance(value, (list, array.array))
                        return list(value)

            elif isinstance(dataType.elementType, (StringType, BinaryType)):
                # Inline the scalar identity fast path so elements that are
                # already the target Python type skip the per-element converter
                # call entirely: `convert_string`/`convert_binary` return such
                # elements unchanged. `str` and immutable `bytes` are the two
                # element types whose converter is a no-op on a matching value.
                # Any other element -- including `None` (whose nullability is
                # enforced by `element_conv`) and values that need coercion (e.g.
                # a bool to string) -- falls back to `element_conv`, reused
                # unchanged.
                fast_type = str if isinstance(dataType.elementType, StringType) else bytes

                def convert_array(value: Any) -> Any:
                    if value is None:
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None
                    else:
                        assert isinstance(value, (list, array.array))
                        return [v if type(v) is fast_type else element_conv(v) for v in value]

            else:

                def convert_array(value: Any) -> Any:
                    if value is None:
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None
                    else:
                        assert isinstance(value, (list, array.array))
                        return [element_conv(v) for v in value]

            return convert_array

        elif isinstance(dataType, MapType):
            key_conv = LocalDataToArrowConversion._create_converter(
                dataType.keyType,
                nullable=False,
                int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
            )
            value_conv = LocalDataToArrowConversion._create_converter(
                dataType.valueType,
                dataType.valueContainsNull,
                none_on_identity=True,
                int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
            )

            if value_conv is None:

                def convert_map(value: Any) -> Any:
                    if value is None:
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None
                    else:
                        assert isinstance(value, dict)
                        return [(key_conv(k), v) for k, v in value.items()]

            else:

                def convert_map(value: Any) -> Any:
                    if value is None:
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None
                    else:
                        assert isinstance(value, dict)
                        return [(key_conv(k), value_conv(v)) for k, v in value.items()]

            return convert_map

        elif isinstance(dataType, BinaryType):

            def convert_binary(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                elif type(value) is bytes:
                    # Fast path: `bytes(value)` returns `value` itself for a `bytes`
                    # input (no copy, as `bytes` is immutable), but still pays the
                    # constructor dispatch per element. Returning it directly skips
                    # that. `bytearray` falls through and is copied into `bytes`.
                    return value
                else:
                    assert isinstance(value, (bytes, bytearray))
                    return bytes(value)

            return convert_binary

        elif isinstance(dataType, (TimestampType, TimestampLTZNanosType)):

            def convert_timestamp(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                else:
                    assert isinstance(value, datetime.datetime)
                    return value.astimezone(datetime.timezone.utc)

            return convert_timestamp

        elif isinstance(dataType, (TimestampNTZType, TimestampNTZNanosType)):

            def convert_timestamp_ntz(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                else:
                    assert isinstance(value, datetime.datetime) and value.tzinfo is None
                    return value

            return convert_timestamp_ntz

        elif isinstance(dataType, DecimalType):
            exp = decimal.Decimal(f"1E-{dataType.scale}")
            ctx = decimal.Context(prec=dataType.precision, rounding=decimal.ROUND_HALF_EVEN)

            def convert_decimal(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                else:
                    if int_to_decimal_coercion_enabled and isinstance(value, int):
                        value = decimal.Decimal(value)

                    assert isinstance(value, decimal.Decimal)
                    if value.is_nan():
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None

                    return value.quantize(exp, context=ctx)

            return convert_decimal

        elif isinstance(dataType, StringType):

            def convert_string(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                elif type(value) is str:
                    # Fast path: `str(value)` returns `value` itself for a `str`
                    # input (no copy), but still pays the constructor dispatch per
                    # element. Returning it directly skips that and the bool check.
                    return value
                elif value is True:
                    # To match the PySpark Classic which convert bool to string in
                    # the JVM side (python.EvaluatePython.makeFromJava)
                    return "true"
                elif value is False:
                    return "false"
                else:
                    return str(value)

            return convert_string

        elif isinstance(dataType, UserDefinedType):
            udt: UserDefinedType = dataType

            conv = LocalDataToArrowConversion._create_converter(
                udt.sqlType(),
                nullable=nullable,
                none_on_identity=True,
                int_to_decimal_coercion_enabled=int_to_decimal_coercion_enabled,
            )

            if conv is None:

                def convert_udt(value: Any) -> Any:
                    if value is None:
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None
                    else:
                        return udt.serialize(value)

            else:

                def convert_udt(value: Any) -> Any:
                    if value is None:
                        if not nullable:
                            raise PySparkValueError(f"input for {dataType} must not be None")
                        return None
                    else:
                        return conv(udt.serialize(value))

            return convert_udt

        elif isinstance(dataType, VariantType):

            def convert_variant(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                elif isinstance(value, VariantVal):
                    return VariantType().toInternal(value)
                else:
                    raise PySparkValueError(errorClass="MALFORMED_VARIANT")

            return convert_variant

        elif isinstance(dataType, GeographyType):

            def convert_geography(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                elif isinstance(value, Geography):
                    return dataType.toInternal(value)
                else:
                    raise PySparkValueError(errorClass="MALFORMED_GEOGRAPHY")

            return convert_geography

        elif isinstance(dataType, GeometryType):

            def convert_geometry(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                elif isinstance(value, Geometry):
                    return dataType.toInternal(value)
                else:
                    raise PySparkValueError(errorClass="MALFORMED_GEOMETRY")

            return convert_geometry

        elif isinstance(dataType, FileType):
            from pyspark.sql.pandas.types import _file_ref_dict

            def convert_file_ref(value: Any) -> Any:
                if value is None:
                    if not nullable:
                        raise PySparkValueError(f"input for {dataType} must not be None")
                    return None
                elif isinstance(value, FileRef):
                    # TODO: reject a value with neither a uri nor inline bytes with
                    # MALFORMED_FILE_REF.EMPTY_VALUE, as the pickle path does. The check is
                    # deferred.
                    return _file_ref_dict(value)
                else:
                    raise PySparkValueError(
                        errorClass="MALFORMED_FILE_REF.WRONG_TYPE",
                        messageParameters={
                            "expected": "FileRef",
                            "actualType": type(value).__name__,
                        },
                    )

            return convert_file_ref

        elif not nullable:

            def convert_other(value: Any) -> Any:
                if value is None:
                    raise PySparkValueError(f"input for {dataType} must not be None")
                return value

            return convert_other
        else:  # pragma: no cover
            assert False, f"Need converter for {dataType} but failed to find one."

    @staticmethod
    def convert(data: Sequence[Any], schema: StructType, use_large_var_types: bool) -> "pa.Table":
        require_minimum_pyarrow_version()
        import pyarrow as pa

        assert isinstance(data, list) and len(data) > 0

        assert schema is not None and isinstance(schema, StructType)

        column_names = schema.fieldNames()
        len_column_names = len(column_names)

        def to_row(item: Any) -> tuple:
            if item is None:
                return tuple([None] * len_column_names)
            elif isinstance(item, tuple):  # `Row` inherits `tuple`
                if len(item) != len_column_names:
                    raise PySparkValueError(
                        errorClass="AXIS_LENGTH_MISMATCH",
                        messageParameters={
                            "expected_length": str(len_column_names),
                            "actual_length": str(len(item)),
                        },
                    )
                return tuple(item)
            elif isinstance(item, dict):
                return tuple([item.get(col) for col in column_names])
            elif isinstance(item, VariantVal):
                raise PySparkValueError("Rows cannot be of type VariantVal")
            elif isinstance(item, FileRef):
                raise PySparkValueError("Rows cannot be of type FileRef")
            elif hasattr(item, "__dict__"):
                item = item.__dict__
                return tuple([item.get(col) for col in column_names])
            else:
                if len(item) != len_column_names:
                    raise PySparkValueError(
                        errorClass="AXIS_LENGTH_MISMATCH",
                        messageParameters={
                            "expected_length": str(len_column_names),
                            "actual_length": str(len(item)),
                        },
                    )
                return tuple(item)

        rows = [to_row(item) for item in data]

        if len_column_names > 0:
            column_convs = [
                LocalDataToArrowConversion._create_converter(
                    field.dataType,
                    field.nullable,
                    none_on_identity=True,
                    # Default to False for general data conversion
                    int_to_decimal_coercion_enabled=False,
                )
                for field in schema.fields
            ]

            pylist = [
                [conv(row[i]) for row in rows] if conv is not None else [row[i] for row in rows]
                for i, conv in enumerate(column_convs)
            ]

            pa_schema = to_arrow_schema(
                StructType(
                    [
                        StructField(
                            field.name, _deduplicate_field_names(field.dataType), field.nullable
                        )
                        for field in schema.fields
                    ]
                ),
                timezone="UTC",
                prefers_large_types=use_large_var_types,
            )

            return pa.Table.from_arrays(pylist, schema=pa_schema)
        else:
            return pa.Table.from_struct_array(pa.array([{}] * len(rows)))


class ArrowTableToRowsConversion:
    """
    Conversion from Arrow Table to Rows.
    """

    @staticmethod
    @functools.cache
    def _should_manual_bulk() -> bool:
        """
        Whether ``_to_pylist`` should convert nested columns manually in bulk.

        Internal helper for ``_to_pylist`` only; do not use externally. Returns True
        when the installed PyArrow still materializes one Scalar per element in
        ``to_pylist`` (apache/arrow#50326, fix expected in PyArrow 25.0.1 — adjust the
        version below if it ships in a different release) and NumPy (used for the
        offsets and validity buffers) is available.

        This method and the manual bulk paths in ``_to_pylist`` should be removed once
        the minimum supported PyArrow version contains the fix.
        """
        import pyarrow as pa

        from pyspark.loose_version import LooseVersion

        if LooseVersion(pa.__version__) >= LooseVersion("25.0.1"):
            # Native to_pylist converts without per-element Scalars.
            return False
        try:
            import numpy  # noqa: F401
        except ImportError:
            return False
        return True

    @staticmethod
    def _to_pylist(column: Union["pa.Array", "pa.ChunkedArray"]) -> List[Any]:
        """
        Equivalent to ``column.to_pylist()``, but converts (nested) list, struct and map
        columns in bulk instead of one scalar at a time. Structs become dicts (with
        a fallback to ``to_pylist`` for duplicate field names, which raise ``ValueError``
        there) and maps become lists of ``(key, value)`` tuples, matching
        ``StructScalar.as_py`` and ``MapScalar.as_py`` exactly.

        Internal helper for the worker and ``convert`` call sites; do not use
        externally.

        ``Array.to_pylist()`` materializes one Scalar per element; for list types each row
        additionally allocates a C++ scalar, a Python Scalar wrapper and a Python Array
        wrapper for the row's values before converting elements one by one, which is
        several times slower than converting the flattened child values in a single pass
        and slicing the resulting Python list per row (see apache/arrow#50326). The values
        themselves are still converted by Arrow's own ``to_pylist``, so results are exactly
        identical: ``None`` stays ``None`` and values inside numeric lists stay Python ints,
        unlike a pandas round trip which would coerce them to floats/NaN. NumPy is used
        only for the offsets (non-null integers) and the validity bitmap (booleans), so no
        value coercion can occur.

        This method should be removed (its call sites reverting to plain
        ``column.to_pylist()``) once the minimum supported PyArrow version includes the
        fix for apache/arrow#50326.
        """
        import pyarrow as pa

        if not ArrowTableToRowsConversion._should_manual_bulk():
            return column.to_pylist()

        if isinstance(column, pa.ChunkedArray):
            result = []
            for chunk in column.chunks:
                result.extend(ArrowTableToRowsConversion._to_pylist(chunk))
            return result

        if len(column) == 0:
            return []

        if pa.types.is_map(column.type):
            # Maps have the same offsets layout as lists; each row becomes a
            # list of (key, value) tuples, matching MapScalar.as_py.
            n = len(column)
            offsets = column.offsets.to_numpy(zero_copy_only=True).tolist()
            start = offsets[0]
            length = offsets[-1] - start
            keys = ArrowTableToRowsConversion._to_pylist(column.keys.slice(start, length))
            items = ArrowTableToRowsConversion._to_pylist(column.items.slice(start, length))
            if column.null_count == 0:
                return [
                    list(
                        zip(
                            keys[offsets[i] - start : offsets[i + 1] - start],
                            items[offsets[i] - start : offsets[i + 1] - start],
                        )
                    )
                    for i in range(n)
                ]
            valid = column.is_valid().to_numpy(zero_copy_only=False).tolist()
            return [
                (
                    list(
                        zip(
                            keys[offsets[i] - start : offsets[i + 1] - start],
                            items[offsets[i] - start : offsets[i + 1] - start],
                        )
                    )
                    if valid[i]
                    else None
                )
                for i in range(n)
            ]

        elif pa.types.is_list(column.type) or pa.types.is_large_list(column.type):
            n = len(column)
            # List offset buffers never carry a validity bitmap, so this conversion is
            # always zero-copy; zero_copy_only=True asserts that invariant and would
            # fail loudly if a future Arrow list variant ever violated it.
            offsets = column.offsets.to_numpy(zero_copy_only=True).tolist()
            start = offsets[0]
            flat = ArrowTableToRowsConversion._to_pylist(
                column.values.slice(start, offsets[-1] - start)
            )
            if column.null_count == 0:
                return [flat[offsets[i] - start : offsets[i + 1] - start] for i in range(n)]
            valid = column.is_valid().to_numpy(zero_copy_only=False).tolist()
            return [
                flat[offsets[i] - start : offsets[i + 1] - start] if valid[i] else None
                for i in range(n)
            ]

        elif pa.types.is_struct(column.type):
            n = len(column)
            names = [column.type.field(i).name for i in range(column.type.num_fields)]
            if len(set(names)) != len(names):
                # StructScalar.as_py raises ValueError on duplicate field names;
                # let the generic path surface the same error.
                return column.to_pylist()
            fields = [
                ArrowTableToRowsConversion._to_pylist(column.field(i))
                for i in range(column.type.num_fields)
            ]
            if column.null_count == 0:
                if not names:
                    return [{} for _ in range(n)]
                return [dict(zip(names, row)) for row in zip(*fields)]
            valid = column.is_valid().to_numpy(zero_copy_only=False).tolist()
            if not names:
                return [{} if m else None for m in valid]
            return [dict(zip(names, row)) if m else None for row, m in zip(zip(*fields), valid)]

        return column.to_pylist()

    @staticmethod
    def _need_converter(dataType: DataType) -> bool:
        if isinstance(dataType, NullType):
            return True
        elif isinstance(dataType, (StructType, SqlObjectType)):
            return True
        elif isinstance(dataType, ArrayType):
            return ArrowTableToRowsConversion._need_converter(dataType.elementType)
        elif isinstance(dataType, MapType):
            # Different from PySpark, here always needs conversion,
            # since the input from Arrow is a list of tuples.
            return True
        elif isinstance(dataType, BinaryType):
            return True
        elif isinstance(dataType, (TimestampType, TimestampNTZType, AnyTimestampNanoType)):
            # Always remove the time zone info for now
            return True
        elif isinstance(dataType, UserDefinedType):
            return True
        elif isinstance(dataType, VariantType):
            return True
        elif isinstance(dataType, GeographyType):
            return True
        elif isinstance(dataType, GeometryType):
            return True
        elif isinstance(dataType, FileType):
            return True
        else:
            return False

    @overload
    @staticmethod
    def _create_converter(dataType: DataType, *, binary_as_bytes: bool = True) -> Callable:
        pass

    @overload
    @staticmethod
    def _create_converter(
        dataType: DataType, *, none_on_identity: bool, binary_as_bytes: bool = True
    ) -> Optional[Callable]:
        pass

    @staticmethod
    def _create_converter(
        dataType: DataType, *, none_on_identity: bool = False, binary_as_bytes: bool = True
    ) -> Optional[Callable]:
        assert dataType is not None and isinstance(dataType, DataType)

        if not ArrowTableToRowsConversion._need_converter(dataType):
            if none_on_identity:
                return None
            else:
                return lambda value: value

        if isinstance(dataType, NullType):
            return lambda value: None

        elif isinstance(dataType, (StructType, SqlObjectType)):
            field_names = dataType.names
            dedup_field_names = _dedup_names(field_names)

            field_convs = [
                ArrowTableToRowsConversion._create_converter(
                    f.dataType, none_on_identity=True, binary_as_bytes=binary_as_bytes
                )
                for f in dataType.fields
            ]

            def convert_struct(value: Any) -> Any:
                if value is None:
                    return None
                else:
                    assert isinstance(value, dict)

                    _values = [
                        (
                            field_convs[i](value.get(name, None))  # type: ignore[misc]
                            if field_convs[i] is not None
                            else value.get(name, None)
                        )
                        for i, name in enumerate(dedup_field_names)
                    ]
                    return _create_row(field_names, _values)

            return convert_struct

        elif isinstance(dataType, ArrayType):
            element_conv = ArrowTableToRowsConversion._create_converter(
                dataType.elementType, none_on_identity=True, binary_as_bytes=binary_as_bytes
            )

            assert element_conv is not None, (
                f"_need_converter() returned True for ArrayType of {dataType.elementType}"
            )

            def convert_array(value: Any) -> Any:
                if value is None:
                    return None
                else:
                    assert isinstance(value, list)
                    return [element_conv(v) for v in value]

            return convert_array

        elif isinstance(dataType, MapType):
            key_conv = ArrowTableToRowsConversion._create_converter(
                dataType.keyType, none_on_identity=True, binary_as_bytes=binary_as_bytes
            )
            value_conv = ArrowTableToRowsConversion._create_converter(
                dataType.valueType, none_on_identity=True, binary_as_bytes=binary_as_bytes
            )

            if key_conv is None:
                if value_conv is None:

                    def convert_map(value: Any) -> Any:
                        if value is None:
                            return None
                        else:
                            assert isinstance(value, list)
                            assert all(isinstance(t, tuple) and len(t) == 2 for t in value)
                            return dict(value)

                else:

                    def convert_map(value: Any) -> Any:
                        if value is None:
                            return None
                        else:
                            assert isinstance(value, list)
                            assert all(isinstance(t, tuple) and len(t) == 2 for t in value)
                            return dict((t[0], value_conv(t[1])) for t in value)

            else:
                if value_conv is None:

                    def convert_map(value: Any) -> Any:
                        if value is None:
                            return None
                        else:
                            assert isinstance(value, list)
                            assert all(isinstance(t, tuple) and len(t) == 2 for t in value)
                            return dict((key_conv(t[0]), t[1]) for t in value)

                else:

                    def convert_map(value: Any) -> Any:
                        if value is None:
                            return None
                        else:
                            assert isinstance(value, list)
                            assert all(isinstance(t, tuple) and len(t) == 2 for t in value)
                            return dict((key_conv(t[0]), value_conv(t[1])) for t in value)

            return convert_map

        elif isinstance(dataType, BinaryType):

            def convert_binary(value: Any) -> Any:
                if value is None:
                    return None
                else:
                    assert isinstance(value, bytes)
                    return value if binary_as_bytes else bytearray(value)

            return convert_binary

        elif isinstance(dataType, (TimestampType, TimestampLTZNanosType)):

            def convert_timestamp(value: Any) -> Any:
                if value is None:
                    return None
                else:
                    assert isinstance(value, datetime.datetime)
                    # A timestamp[ns] value materializes as a pandas.Timestamp; collect()'s
                    # datetime.datetime boundary is microsecond resolution (toPandas is the
                    # lossless path), so drop any sub-microsecond digits to match classic collect().
                    if hasattr(value, "to_pydatetime"):
                        value = value.to_pydatetime(warn=False)
                    return value.astimezone().replace(tzinfo=None)

            return convert_timestamp

        elif isinstance(dataType, (TimestampNTZType, TimestampNTZNanosType)):

            def convert_timestamp_ntz(value: Any) -> Any:
                if value is None:
                    return None
                else:
                    assert isinstance(value, datetime.datetime)
                    # See convert_timestamp: reduce a nanosecond pandas.Timestamp to a microsecond
                    # datetime.datetime so collect() matches the classic path.
                    if hasattr(value, "to_pydatetime"):
                        value = value.to_pydatetime(warn=False)
                    return value

            return convert_timestamp_ntz

        elif isinstance(dataType, UserDefinedType):
            udt: UserDefinedType = dataType

            conv = ArrowTableToRowsConversion._create_converter(
                udt.sqlType(), none_on_identity=True, binary_as_bytes=binary_as_bytes
            )

            if conv is None:

                def convert_udt(value: Any) -> Any:
                    if value is None:
                        return None
                    else:
                        return udt.deserialize(value)

            else:

                def convert_udt(value: Any) -> Any:
                    if value is None:
                        return None
                    else:
                        return udt.deserialize(conv(value))

            return convert_udt

        elif isinstance(dataType, VariantType):

            def convert_variant(value: Any) -> Any:
                if value is None:
                    return None
                elif (
                    isinstance(value, dict)
                    and all(key in value for key in ["value", "metadata"])
                    and all(isinstance(value[key], bytes) for key in ["value", "metadata"])
                ):
                    return VariantVal(value["value"], value["metadata"])
                else:
                    raise PySparkValueError(errorClass="MALFORMED_VARIANT")

            return convert_variant

        elif isinstance(dataType, GeographyType):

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

        elif isinstance(dataType, GeometryType):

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

        elif isinstance(dataType, FileType):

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
                        value.get("offset"),
                        value.get("size"),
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

        else:  # pragma: no cover
            assert False, f"Need converter for {dataType} but failed to find one."

    @overload
    @staticmethod
    def convert(table: "pa.Table", schema: StructType) -> List[Row]:
        pass

    @overload
    @staticmethod
    def convert(table: "pa.Table", schema: StructType, *, binary_as_bytes: bool) -> List[Row]:
        pass

    @overload
    @staticmethod
    def convert(
        table: "pa.Table", schema: StructType, *, return_as_tuples: bool
    ) -> List[Row | tuple]:
        pass

    @staticmethod  # type: ignore[misc]
    def convert(
        table: "pa.Table",
        schema: StructType,
        *,
        return_as_tuples: bool = False,
        binary_as_bytes: bool = True,
    ) -> List[Union[Row, tuple]]:
        require_minimum_pyarrow_version()
        import pyarrow as pa

        assert isinstance(table, pa.Table)

        assert schema is not None and isinstance(schema, StructType)

        # YearMonthIntervalType is serialized by the JVM as an Arrow YEAR_MONTH interval, which
        # PyArrow cannot materialize into Python values: `to_pylist()` raises an opaque
        # `KeyError: <Arrow type id>` from `get_array_class_from_type`. That lookup fails for an
        # empty column too (it resolves the array class before reading any element), so the check
        # below is intentionally unconditional in the row count -- it covers empty results as well,
        # surfacing a clean NOT_IMPLEMENTED instead of the opaque KeyError. Collecting such a value
        # is therefore not supported in the Spark Connect client; raise the same NOT_IMPLEMENTED
        # error as the classic PySpark path (YearMonthIntervalType.fromInternal). Note that, unlike
        # classic, PYSPARK_YM_INTERVAL_LEGACY (returning the integer months) cannot be honored here,
        # and an empty result raises rather than returning [] as classic would.
        if any(_has_type(f.dataType, YearMonthIntervalType) for f in schema.fields):
            raise PySparkNotImplementedError(
                errorClass="NOT_IMPLEMENTED",
                messageParameters={
                    "feature": "Collecting a year-month interval value in Spark Connect"
                },
            )

        fields = schema.fieldNames()

        if len(fields) > 0:
            field_converters = [
                ArrowTableToRowsConversion._create_converter(
                    f.dataType, none_on_identity=True, binary_as_bytes=binary_as_bytes
                )
                for f in schema.fields
            ]

            columnar_data = [
                (
                    [conv(v) for v in ArrowTableToRowsConversion._to_pylist(column)]
                    if conv is not None
                    else ArrowTableToRowsConversion._to_pylist(column)
                )
                for column, conv in zip(table.columns, field_converters)
            ]

            if return_as_tuples:
                rows = [tuple(cols) for cols in zip(*columnar_data)]
            else:
                rows = [_create_row(fields, tuple(cols)) for cols in zip(*columnar_data)]
            assert len(rows) == table.num_rows, f"{len(rows)}, {table.num_rows}"
            return rows
        else:
            if return_as_tuples:
                return [tuple()] * table.num_rows
            else:
                return [_create_row(fields, tuple())] * table.num_rows


class RowFileRefConversion:
    """
    Conversion of the FILE values that the Row transformWithState handlers read and write.

    The handlers read input with ``as_py``, which gives a FILE as a dict of its fields, and write
    output from ``Row.asDict``, which leaves a :class:`FileRef` as it is. A processor would then
    get a dict where a ``udf`` or a ``pandas_udf`` gets a FileRef, could not keep that dict in
    state, and could not return a FileRef, such as one read back from state, which the Arrow
    conversion of the output rejects. Only FILE is converted. The converters of
    :class:`ArrowTableToRowsConversion` would also turn nested structs into Rows and maps into
    dicts, which changes the values that every existing Row processor gets.
    """

    @staticmethod
    def input_converter(arrow_type: "pa.DataType") -> Optional[Callable[[Any], Any]]:
        """A conversion of the FILE values inside a value of ``arrow_type``, as ``as_py``
        returns it, into FileRef, or None when ``arrow_type`` holds no FILE."""
        import pyarrow.types as types

        from pyspark.sql.pandas.types import is_file_ref

        if types.is_struct(arrow_type):
            if is_file_ref(arrow_type):
                return FileType().fromInternal
            field_converters = {}
            for field in arrow_type:
                converter = RowFileRefConversion.input_converter(field.type)
                if converter is not None:
                    field_converters[field.name] = converter
            if not field_converters:
                return None

            def convert_struct(value: Any) -> Any:
                if value is None:
                    return None
                return {
                    name: field_converters[name](v) if name in field_converters else v
                    for name, v in value.items()
                }

            return convert_struct
        if types.is_list(arrow_type) or types.is_large_list(arrow_type):
            element_converter = RowFileRefConversion.input_converter(arrow_type.value_type)
            if element_converter is None:
                return None

            def convert_list(value: Any) -> Any:
                return None if value is None else [element_converter(v) for v in value]

            return convert_list
        if types.is_map(arrow_type):
            # A FILE cannot be a map key.
            item_converter = RowFileRefConversion.input_converter(arrow_type.item_type)
            if item_converter is None:
                return None

            def convert_map(value: Any) -> Any:
                return None if value is None else [(k, item_converter(v)) for k, v in value]

            return convert_map
        return None

    @staticmethod
    def input_converters(
        arrow_types: Iterable["pa.DataType"],
    ) -> Optional[List[Optional[Callable[[Any], Any]]]]:
        """The ``input_converter`` of each column, or None when no column holds a FILE."""
        converters = [RowFileRefConversion.input_converter(t) for t in arrow_types]
        return converters if any(c is not None for c in converters) else None

    @staticmethod
    def cached_input_converters() -> Callable[
        [Union["pa.Schema", "pa.StructType"]], Optional[List[Optional[Callable[[Any], Any]]]]
    ]:
        """A function that gives the ``input_converters`` of the columns of a schema, or of the
        fields of a struct type, built once for each key: the batches of a stream share one
        schema, so its types are not walked again for every batch. Pass a key that the batches
        share, such as a record batch's schema or a struct column's type, rather than one built
        anew for each batch, so the check against the cached key stays cheap."""
        import pyarrow as pa

        cache: List[Any] = []

        def converters_for(
            key: Union["pa.Schema", "pa.StructType"],
        ) -> Optional[List[Optional[Callable[[Any], Any]]]]:
            if not cache or not cache[0].equals(key):
                types = key.types if isinstance(key, pa.Schema) else [f.type for f in key]
                cache[:] = [key, RowFileRefConversion.input_converters(types)]
            return cache[1]

        return converters_for

    @staticmethod
    def convert_row(
        converters: List[Optional[Callable[[Any], Any]]], values: Iterable[Any]
    ) -> List[Any]:
        """Applies ``input_converters`` to the values of one row."""
        return [v if c is None else c(v) for c, v in zip(converters, values)]

    @staticmethod
    def output_converter(data_type: DataType) -> Optional[Callable[[Any], Any]]:
        """A conversion of the FileRef values inside a value of ``data_type``, as
        ``Row.asDict(True)`` returns it, into the dict an Arrow struct builder takes, or None
        when ``data_type`` holds no FILE. Any other value is left as it is, so a FILE returned as
        a dict of its fields still works."""
        if isinstance(data_type, FileType):
            from pyspark.sql.pandas.types import _file_ref_dict

            def convert_file_ref(value: Any) -> Any:
                if not isinstance(value, FileRef):
                    return value
                return _file_ref_dict(value)

            return convert_file_ref
        if isinstance(data_type, (StructType, SqlObjectType)):
            field_converters: List[Tuple[int, str, Callable[[Any], Any]]] = []
            for i, field in enumerate(data_type.fields):
                converter = RowFileRefConversion.output_converter(field.dataType)
                if converter is not None:
                    field_converters.append((i, field.name, converter))
            if not field_converters:
                return None

            def convert_struct(value: Any) -> Any:
                if isinstance(value, dict):
                    value = dict(value)
                    for _, name, converter in field_converters:
                        if name in value:
                            value[name] = converter(value[name])
                elif isinstance(value, (tuple, list)):
                    values = list(value)
                    for i, _, converter in field_converters:
                        if i < len(values):
                            values[i] = converter(values[i])
                    value = tuple(values) if isinstance(value, tuple) else values
                return value

            return convert_struct
        if isinstance(data_type, ArrayType):
            element_converter = RowFileRefConversion.output_converter(data_type.elementType)
            if element_converter is None:
                return None

            def convert_array(value: Any) -> Any:
                if isinstance(value, (tuple, list)):
                    return [element_converter(v) for v in value]
                return value

            return convert_array
        if isinstance(data_type, MapType):
            value_converter = RowFileRefConversion.output_converter(data_type.valueType)
            if value_converter is None:
                return None

            def convert_map(value: Any) -> Any:
                if isinstance(value, dict):
                    return {k: value_converter(v) for k, v in value.items()}
                if isinstance(value, (tuple, list)):
                    return [(k, value_converter(v)) for k, v in value]
                return value

            return convert_map
        return None


class ArrowArrayConversion:
    @classmethod
    def check_conversion(
        cls,
        pa_type: "pa.DataType",
        check_type: Callable[["pa.DataType"], bool],
    ) -> bool:
        import pyarrow.types as types

        if check_type(pa_type):
            return True
        elif (
            types.is_list(pa_type)
            or types.is_large_list(pa_type)
            or types.is_fixed_size_list(pa_type)
            or types.is_dictionary(pa_type)
        ):
            return cls.check_conversion(pa_type.value_type, check_type)
        elif types.is_map(pa_type):
            return any(
                cls.check_conversion(at, check_type)
                for at in [
                    pa_type.key_type,
                    pa_type.item_type,
                ]
            )
        elif types.is_struct(pa_type):
            return any(cls.check_conversion(field.type, check_type) for field in pa_type)
        else:
            return False

    @classmethod
    def convert_array(
        cls,
        arr: "pa.Array",
        check_type: Callable[["pa.DataType"], bool],
        convert: Callable[["pa.Array"], "pa.Array"],
    ) -> "pa.Array":
        import pyarrow as pa
        import pyarrow.types as types

        assert isinstance(arr, pa.Array)

        pa_type = arr.type
        # fastpath
        if not cls.check_conversion(pa_type, check_type):
            return arr

        if check_type(pa_type):
            converted = convert(arr)
            assert len(converted) == len(arr), f"array length changed: {arr} -> {converted}"
            return converted

        if types.is_dictionary(pa_type):
            # Handled before the materialization below: the nulls live in `indices`, which is
            # carried over as-is, so this branch needs no mask and no copy.
            return pa.DictionaryArray.from_arrays(
                indices=arr.indices,
                dictionary=cls.convert_array(arr.dictionary, check_type, convert),
            )

        # The from_arrays constructors below rebuild a nested array from its children, and
        # drop the parent's own validity bitmap unless it is handed back as `mask`. Without
        # it a null list or map silently becomes an empty one, and a null struct becomes a
        # struct of zero values.
        #
        # A slice starting past row 0 has to be materialized first: from_arrays rejects a mask
        # on it ("Null bitmap with offsets slice not supported"). Only such slices pay for the
        # copy. (A prefix slice keeps offset 0 and needs no copy here; the fixed-size list
        # branch trims its child separately, see below.)
        if arr.offset != 0:
            arr = pa.concat_arrays([arr])
        mask = arr.is_null() if arr.null_count else None

        if types.is_list(pa_type):
            return pa.ListArray.from_arrays(
                offsets=arr.offsets,
                values=cls.convert_array(arr.values, check_type, convert),
                mask=mask,
            )
        elif types.is_large_list(pa_type):
            return pa.LargeListArray.from_arrays(
                offsets=arr.offsets,
                values=cls.convert_array(arr.values, check_type, convert),
                mask=mask,
            )
        elif types.is_fixed_size_list(pa_type):
            # FixedSizeListArray.values is the whole child buffer regardless of any slice,
            # including a prefix slice, whose offset is 0. Trim it to this array's rows, or
            # the rebuilt array regains the rows the slice dropped.
            #
            # `list_size`, not `type`: the converted values may have a different type than
            # pa_type's value field (that is the point of the conversion), and passing the
            # stale `type` makes from_arrays reject them as a mismatching list value type.
            list_size = pa_type.list_size
            values = arr.values.slice(arr.offset * list_size, len(arr) * list_size)
            return pa.FixedSizeListArray.from_arrays(
                values=cls.convert_array(values, check_type, convert),
                list_size=list_size,
                mask=mask,
            )
        elif types.is_map(pa_type):
            return pa.MapArray.from_arrays(
                offsets=arr.offsets,
                keys=cls.convert_array(arr.keys, check_type, convert),
                items=cls.convert_array(arr.items, check_type, convert),
                mask=mask,
            )
        elif types.is_struct(pa_type):
            return pa.StructArray.from_arrays(
                arrays=[
                    cls.convert_array(arr.field(i), check_type, convert)
                    for i in range(len(arr.type))
                ],
                names=arr.type.names,
                mask=mask,
            )
        else:  # pragma: no cover
            assert False, f"Need converter for {pa_type} but failed to find one."

    @classmethod
    def convert(
        cls,
        arr: Union["pa.Array", "pa.ChunkedArray"],
        check_type: Callable[["pa.DataType"], bool],
        convert: Callable[["pa.Array"], "pa.Array"],
    ) -> Union["pa.Array", "pa.ChunkedArray"]:
        import pyarrow as pa

        assert isinstance(arr, (pa.Array, pa.ChunkedArray))

        # fastpath
        if not cls.check_conversion(arr.type, check_type):
            return arr

        if isinstance(arr, pa.Array):
            return cls.convert_array(arr, check_type, convert)
        else:
            return pa.chunked_array(
                (cls.convert_array(a, check_type, convert) for a in arr.iterchunks())
            )

    @classmethod
    def localize_tz(
        cls,
        arr: Union["pa.Array", "pa.ChunkedArray"],
    ) -> Union["pa.Array", "pa.ChunkedArray"]:
        """
        Convert Arrow timezone-aware timestamps to timezone-naive in the specified timezone.
        This function works on Arrow Arrays, and it recurses to convert nested types.
        This function is dedicated for Pandas UDF execution.

        Differences from _create_converter_to_pandas + _check_series_convert_timestamps_local_tz:
        1, respect the timezone field in pyarrow timestamp type;
        2, do not use local time at any time;
        3, handle nested types in a consistent way. (_create_converter_to_pandas handles
        simple timestamp series with session timezone, but handles nested series with
        datetime.timezone.utc)

        Differences from _check_arrow_array_timestamps_localize:
        1, respect the timezone field in pyarrow timestamp type;
        2, do not handle timezone-naive timestamp;
        3, do not support unit coercion which won't happen in UDF execution.

        Parameters
        ----------
        arr : :class:`pyarrow.Array`

        Returns
        -------
        :class:`pyarrow.Array`

        Notes
        -----
        Arrow UDF (@arrow_udf/mapInArrow/etc) always preserve the original timezone, and thus
        doesn't need this conversion.
        """
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.types as types

        def check_type_func(pa_type: pa.DataType) -> bool:
            # match timezone-aware TimestampType
            return types.is_timestamp(pa_type) and pa_type.tz is not None

        def convert_func(arr: pa.Array) -> pa.Array:
            assert isinstance(arr, pa.TimestampArray)

            # import datetime
            # from zoneinfo import ZoneInfo
            # ts = datetime.datetime(2022, 1, 5, 15, 0, 1, tzinfo=ZoneInfo('Asia/Singapore'))
            # arr = pa.array([ts])
            # arr[0]
            # <pyarrow.TimestampScalar: '2022-01-05T15:00:01.000000+0800'>
            # arr = pc.local_timestamp(arr)
            # arr[0]
            # <pyarrow.TimestampScalar: '2022-01-05T15:00:01.000000'>
            return pc.local_timestamp(arr)

        return cls.convert(
            arr,
            check_type=check_type_func,
            convert=convert_func,
        )

    @classmethod
    def preprocess_time(
        cls,
        arr: Union["pa.Array", "pa.ChunkedArray"],
    ) -> Union["pa.Array", "pa.ChunkedArray"]:
        """
        1, always drop the timezone from TimestampType;
        2, coerce_temporal_nanoseconds: coerce timestamp time units to nanoseconds
        """
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.types as types

        def check_type_func(pa_type: pa.DataType) -> bool:
            return types.is_timestamp(pa_type) and (pa_type.unit != "ns" or pa_type.tz is not None)

        def convert_func(arr: pa.Array) -> pa.Array:
            assert isinstance(arr, pa.TimestampArray)

            pa_type = arr.type

            if pa_type.tz is not None:
                arr = pc.local_timestamp(arr)
            if pa_type.unit != "ns":
                arr = pc.cast(arr, target_type=pa.timestamp("ns", tz=None))
            return arr

        return cls.convert(
            arr,
            check_type=check_type_func,
            convert=convert_func,
        )


class ArrowToPandasConversion:
    """
    Conversion utilities from Arrow batches and arrays to pandas for UDF execution.
    """

    @classmethod
    def to_pandas(
        cls,
        batch: Union["pa.RecordBatch", "pa.Table"],
        timezone: Optional[str],
        schema: Optional["StructType"] = None,
        struct_in_pandas: str = "dict",
        ndarray_as_list: bool = False,
        prefer_int_ext_dtype: bool = False,
        df_for_struct: bool = False,
    ) -> List[Union["pd.Series", "pd.DataFrame"]]:
        """
        Convert a RecordBatch or Table to a list of pandas Series.

        Parameters
        ----------
        batch : pa.RecordBatch or pa.Table
            The Arrow RecordBatch or Table to convert.
        timezone : str or None
            Timezone for timestamp conversion. Required if the data contains
            timestamp types.
        schema : StructType, optional
            Spark schema for type conversion. If None, types are inferred from Arrow.
        struct_in_pandas : str
            How to represent struct in pandas ("dict", "row", etc.)
        ndarray_as_list : bool
            Whether to convert ndarray as list.
        prefer_int_ext_dtype : bool, optional
            Whether to convert integers to Pandas ExtensionDType.
        df_for_struct : bool
            If True, convert struct columns to DataFrame instead of Series.

        Returns
        -------
        List[Union[pd.Series, pd.DataFrame]]
            List of pandas Series (or DataFrame if df_for_struct=True), one for each column.
        """
        import pandas as pd

        if batch.num_columns == 0:
            return [pd.Series([pyspark._NoValue] * batch.num_rows)]

        if schema is None:
            schema = from_arrow_schema(batch.schema)

        return [
            cls._convert_array(
                batch.column(i),
                schema[i].dataType,
                ser_name=schema[i].name,
                timezone=timezone,
                struct_in_pandas=struct_in_pandas,
                ndarray_as_list=ndarray_as_list,
                prefer_int_ext_dtype=prefer_int_ext_dtype,
                df_for_struct=df_for_struct,
            )
            for i in range(batch.num_columns)
        ]

    @classmethod
    def _convert_array(
        cls,
        arr: Union["pa.Array", "pa.ChunkedArray"],
        spark_type: DataType,
        *,
        ser_name: Optional[str] = None,
        timezone: Optional[str] = None,
        struct_in_pandas: str = "dict",
        ndarray_as_list: bool = False,
        prefer_int_ext_dtype: bool = False,
        df_for_struct: bool = False,
    ) -> Union["pd.Series", "pd.DataFrame"]:
        """
        Convert a PyArrow Array or ChunkedArray to a pandas Series or DataFrame.

        Parameters
        ----------
        arr : pa.Array or pa.ChunkedArray
            The Arrow column to convert.
        spark_type : DataType
            The target Spark type for the column to be converted to.
        ser_name : str
            The name of returned pd.Series. If not set, will try to get it from arr._name.
        timezone : str, optional
            Timezone for timestamp conversion. Required if the data contains timestamp types.
        struct_in_pandas : str, optional
            How to represent struct types in pandas. Valid values are "dict", "row", or "legacy".
            Default is "dict".
        ndarray_as_list : bool, optional
            Whether to convert numpy ndarrays to Python lists. Default is False.
        prefer_int_ext_dtype : bool, optional
            Whether to convert integers to Pandas ExtensionDType.
        df_for_struct : bool, optional
            If True, convert struct columns to a DataFrame with columns corresponding
            to struct fields instead of a Series. Default is False.

        Returns
        -------
        pd.Series or pd.DataFrame
            Converted pandas Series. If df_for_struct is True and the type is StructType,
            returns a DataFrame with columns corresponding to struct fields.
        """
        if cls._prefer_convert_numpy(spark_type, df_for_struct):
            return cls._convert_array_numpy(
                arr,
                spark_type,
                ser_name=ser_name,
                timezone=timezone,
                struct_in_pandas=struct_in_pandas,
                ndarray_as_list=ndarray_as_list,
                prefer_int_ext_dtype=prefer_int_ext_dtype,
                df_for_struct=df_for_struct,
            )

        return cls._convert_array_legacy(
            arr,
            spark_type,
            timezone=timezone,
            struct_in_pandas=struct_in_pandas,
            ndarray_as_list=ndarray_as_list,
            df_for_struct=df_for_struct,
        )

    @classmethod
    def _convert_array_legacy(
        cls,
        arr: Union["pa.Array", "pa.ChunkedArray"],
        spark_type: DataType,
        *,
        timezone: Optional[str] = None,
        struct_in_pandas: Optional[str] = None,
        ndarray_as_list: bool = False,
        df_for_struct: bool = False,
    ) -> Union["pd.Series", "pd.DataFrame"]:
        """
        Convert a PyArrow Array or ChunkedArray to a pandas Series or DataFrame.

        See :meth:`_convert_array` for conversion with strategy selection.

        Parameters
        ----------
        arr : pa.Array or pa.ChunkedArray
            The arrow column to convert.
        spark_type : DataType
            Target Spark type. Must be specified and should match the Arrow array type.
        timezone : str, optional
            The timezone to use for timestamp conversion. Required if the data contains
            timestamp types.
        struct_in_pandas : str, optional
            How to handle struct types in pandas. Valid values are "dict", "row", or "legacy".
            Required if the data contains struct types.
        ndarray_as_list : bool, optional
            Whether to convert numpy ndarrays to Python lists. Default is False.
        df_for_struct : bool, optional
            If True and spark_type is a StructType, return a DataFrame with columns
            corresponding to struct fields instead of a Series. Default is False.

        Returns
        -------
        pd.Series or pd.DataFrame
            Converted pandas Series. If df_for_struct is True and spark_type is StructType,
            returns a DataFrame with columns corresponding to struct fields.

        Notes
        -----
        This method handles date type columns specially to avoid overflow issues with
        datetime64[ns] intermediate representations.
        """
        import pandas as pd
        import pyarrow as pa

        assert isinstance(arr, (pa.Array, pa.ChunkedArray))

        if df_for_struct and isinstance(spark_type, (StructType, SqlObjectType)):
            import pyarrow.types as types

            assert types.is_struct(arr.type)
            assert len(spark_type.names) == len(arr.type.names), (
                f"Schema mismatch: spark_type has {len(spark_type.names)} fields, "
                f"but arrow type has {len(arr.type.names)} fields. "
                f"spark_type={spark_type}, arrow_type={arr.type}"
            )

            series = [
                cls._convert_array_legacy(
                    field_arr,
                    spark_type=field.dataType,
                    timezone=timezone,
                    struct_in_pandas=struct_in_pandas,
                    ndarray_as_list=ndarray_as_list,
                    df_for_struct=False,  # always False for child fields
                )
                for field_arr, field in zip(arr.flatten(), spark_type)
            ]
            pdf = pd.concat(series, axis=1)
            pdf.columns = spark_type.names
            return pdf

        # Convert Arrow array to pandas Series with specific options:
        # - date_as_object: Convert date types to Python datetime.date objects directly
        #   instead of datetime64[ns] to avoid overflow issues
        # - coerce_temporal_nanoseconds: Handle nanosecond precision timestamps correctly
        # - integer_object_nulls: Use object dtype for integer arrays with nulls
        pandas_options = {
            "date_as_object": True,
            "coerce_temporal_nanoseconds": True,
            "integer_object_nulls": True,
        }
        ser = arr.to_pandas(**pandas_options)

        converter = _create_converter_to_pandas(
            data_type=spark_type,
            nullable=True,
            timezone=timezone,
            struct_in_pandas=struct_in_pandas,
            error_on_duplicated_field_names=True,
            ndarray_as_list=ndarray_as_list,
            integer_object_nulls=True,
        )
        return converter(ser)

    @staticmethod
    def _ndarray_to_list(v: "np.ndarray") -> list:
        """Recursively convert numpy ndarrays to Python lists.

        Timestamps do not reach here: they always have an element converter, which boxes them.
        """
        import numpy as np

        return [
            ArrowToPandasConversion._ndarray_to_list(x) if isinstance(x, np.ndarray) else x
            for x in v
        ]

    @staticmethod
    def _wrap_elements(items: list, element_is_array: bool) -> "np.ndarray":
        """Wrap converted array elements into an object ndarray.

        For nested arrays (``element_is_array=True``) each sub-array is kept as a
        distinct element via an explicit object ndarray. This avoids
        ``np.asarray(..., dtype=object)`` collapsing equal-length sub-arrays into a 2-D
        array, so the nested shape is consistent regardless of whether the inner arrays
        happen to be the same length (where ``np.asarray`` would otherwise yield a 2-D
        result for rectangular data and a 1-D array of lists for ragged data).

        For leaf elements, ``np.asarray`` is used to match _convert_array_legacy's
        representation.
        """
        import numpy as np

        if element_is_array:
            out = np.empty(len(items), dtype=object)
            for i, item in enumerate(items):
                out[i] = item
            return out
        return np.asarray(items, dtype=object)

    @staticmethod
    def _create_element_converter(
        element_type: DataType,
        ndarray_as_list: bool = False,
    ) -> Optional[Callable]:
        """
        Create a converter function for elements inside arrays that need post-processing.

        Returns None if no conversion is needed (i.e., to_pandas() output is already correct).

        ``ndarray_as_list`` mirrors :meth:`_convert_array_numpy`: when True, nested arrays are
        emitted as Python lists; when False, as object ndarrays (see ``_wrap_elements``).
        """
        if isinstance(element_type, (TimestampType, TimestampNTZType)):
            # to_pandas() gives datetime64 elements, but _convert_array_legacy boxes array elements
            # into pd.Timestamp / pd.NaT, and a bare np.datetime64 has no datetime API (no
            # .year, and it is not pd.NaT). Box them so arrays keep the representation
            # _convert_array_legacy produces. A scalar timestamp column needs nothing: both paths
            # leave it a native datetime64[ns] Series.
            import pandas as pd

            def convert_timestamp(v: Any) -> Any:
                return pd.Timestamp(v)

            return convert_timestamp

        if isinstance(element_type, UserDefinedType):
            udt: UserDefinedType = element_type

            def convert_udt(v: Any) -> Any:
                if v is None:
                    return None
                return v if hasattr(v, "__UDT__") else udt.deserialize(v)

            return convert_udt
        elif isinstance(element_type, VariantType):

            def convert_variant(v: Any) -> Any:
                if v is None:
                    return None
                if not isinstance(v, dict) or "value" not in v or "metadata" not in v:
                    raise PySparkValueError(errorClass="MALFORMED_VARIANT", messageParameters={})
                return VariantVal(v["value"], v["metadata"])

            return convert_variant
        elif isinstance(element_type, GeographyType):

            def convert_geography(v: Any) -> Any:
                if v is None:
                    return None
                if not isinstance(v, dict) or "wkb" not in v or "srid" not in v:
                    raise PySparkValueError(errorClass="MALFORMED_GEOGRAPHY", messageParameters={})
                return Geography.fromWKB(v["wkb"], v["srid"])

            return convert_geography
        elif isinstance(element_type, GeometryType):

            def convert_geometry(v: Any) -> Any:
                if v is None:
                    return None
                if not isinstance(v, dict) or "wkb" not in v or "srid" not in v:
                    raise PySparkValueError(errorClass="MALFORMED_GEOMETRY", messageParameters={})
                return Geometry.fromWKB(v["wkb"], v["srid"])

            return convert_geometry
        elif isinstance(element_type, ArrayType):
            inner_conv = ArrowToPandasConversion._create_element_converter(
                element_type.elementType, ndarray_as_list=ndarray_as_list
            )
            if inner_conv is None:
                return None

            if ndarray_as_list:

                def convert_array(v: Any) -> Any:
                    if v is None:
                        return None
                    return [inner_conv(e) for e in v]

            else:
                inner_is_array = isinstance(element_type.elementType, ArrayType)

                def convert_array(v: Any) -> Any:
                    if v is None:
                        return None
                    return ArrowToPandasConversion._wrap_elements(
                        [inner_conv(e) for e in v], inner_is_array
                    )

            return convert_array
        return None

    @classmethod
    def _prefer_convert_numpy(
        cls,
        spark_type: DataType,
        df_for_struct: bool,
    ) -> bool:
        supported_types = (
            NullType,
            BinaryType,
            BooleanType,
            FloatType,
            DoubleType,
            ByteType,
            ShortType,
            IntegerType,
            LongType,
            DateType,
            TimeType,
            TimestampType,
            TimestampNTZType,
            UserDefinedType,
            VariantType,
            GeographyType,
            GeometryType,
        )
        if df_for_struct and isinstance(spark_type, (StructType, SqlObjectType)):
            return all(isinstance(f.dataType, supported_types) for f in spark_type.fields)
        elif isinstance(spark_type, supported_types):
            return True
        elif isinstance(spark_type, ArrayType):
            # Array[E] is preferred only when its element type E is itself preferred: nested
            # arrays recurse, otherwise E must be in supported_types. Element types not in
            # supported_types (StringType, DecimalType, the interval types) and MapType/
            # StructType stay on the legacy path, matching the scalar routing, until their
            # parity with _convert_array_legacy is confirmed and they are added to supported_types.
            element_type = spark_type.elementType
            if isinstance(element_type, ArrayType):
                return cls._prefer_convert_numpy(element_type, df_for_struct=False)
            if isinstance(element_type, UserDefinedType):
                # SPARK-55462: _convert_array_numpy's UDT branch hands udt.deserialize the raw
                # arr.to_pandas() value, which is a dict for a StructType sqlType (VectorUDT,
                # MatrixUDT) where deserialize indexes positionally. Keep array<UDT> on the
                # legacy path, which reshapes the sqlType first, until that is fixed.
                return False
            return isinstance(element_type, supported_types)
        # elif isinstance(spark_type, (MapType, StructType)):
        #     TODO: Support MapType, StructType
        else:
            return False

    @classmethod
    def _convert_array_numpy(
        cls,
        arr: Union["pa.Array", "pa.ChunkedArray"],
        spark_type: DataType,
        *,
        ser_name: Optional[str] = None,
        timezone: Optional[str] = None,
        struct_in_pandas: Optional[str] = None,
        ndarray_as_list: bool = False,
        prefer_int_ext_dtype: bool = False,
        df_for_struct: bool = False,
    ) -> Union["pd.Series", "pd.DataFrame"]:
        import pandas as pd
        import pyarrow as pa

        assert isinstance(arr, (pa.Array, pa.ChunkedArray))

        if df_for_struct and isinstance(spark_type, (StructType, SqlObjectType)):
            import pyarrow.types as types

            assert types.is_struct(arr.type)
            assert len(spark_type.names) == len(arr.type.names), f"{spark_type} {arr.type} "

            return pd.concat(
                [
                    cls._convert_array_numpy(
                        field_arr,
                        spark_type=field.dataType,
                        ser_name=field.name,
                        timezone=timezone,
                        struct_in_pandas=struct_in_pandas,
                        ndarray_as_list=ndarray_as_list,
                        prefer_int_ext_dtype=prefer_int_ext_dtype,
                        df_for_struct=False,  # always False for child fields
                    )
                    for field_arr, field in zip(arr.flatten(), spark_type)
                ],
                axis=1,
            )

        if ser_name is None:
            # Arrow array from batch.column(idx) contains name,
            # and this name will be used to rename the pandas series
            # returned by array.to_pandas().
            # This name will be dropped after pa.compute functions.
            ser_name = arr._name

        try:
            arr = ArrowArrayConversion.preprocess_time(arr)
        except pa.lib.ArrowInvalid:
            # preprocess_time coerces timestamps to nanoseconds, which only span 1677-09-21 to
            # 2262-04-11. _convert_array_legacy represents an out-of-range element as a pd.Timestamp
            # object inside an object ndarray, so it handles such an array where the native
            # path cannot; fall back rather than fail a batch that converted before arrays
            # took this path. (A scalar timestamp column out of range fails on both paths, as
            # it already did.)
            fallback = cls._convert_array_legacy(
                arr,
                spark_type,
                timezone=timezone,
                struct_in_pandas=struct_in_pandas,
                ndarray_as_list=ndarray_as_list,
                df_for_struct=df_for_struct,
            )
            if isinstance(fallback, pd.Series) and ser_name is not None:
                fallback.name = ser_name
            return fallback

        series: pd.Series

        # conversion methods are selected based on benchmark python/benchmarks/bench_arrow.py
        if isinstance(spark_type, ByteType):
            if prefer_int_ext_dtype:
                series = arr.to_pandas(types_mapper=pd.ArrowDtype).astype(pd.Int8Dtype())
            else:
                series = arr.to_pandas()
        elif isinstance(spark_type, ShortType):
            if prefer_int_ext_dtype:
                series = arr.to_pandas(types_mapper=pd.ArrowDtype).astype(pd.Int16Dtype())
            else:
                series = arr.to_pandas()
        elif isinstance(spark_type, IntegerType):
            if prefer_int_ext_dtype:
                series = arr.to_pandas(types_mapper=pd.ArrowDtype).astype(pd.Int32Dtype())
            else:
                series = arr.to_pandas()
        elif isinstance(spark_type, LongType):
            if prefer_int_ext_dtype:
                series = arr.to_pandas(types_mapper=pd.ArrowDtype).astype(pd.Int64Dtype())
            else:
                series = arr.to_pandas()
        elif isinstance(
            spark_type,
            (
                NullType,
                BinaryType,
                BooleanType,
                FloatType,
                DoubleType,
                DecimalType,
                StringType,
                DateType,
                TimeType,
                TimestampType,
                TimestampNTZType,
                DayTimeIntervalType,
                YearMonthIntervalType,
            ),
        ):
            series = arr.to_pandas()
        elif isinstance(spark_type, UserDefinedType):
            # _create_element_converter always returns non-None for UDT
            conv = cls._create_element_converter(spark_type)
            assert conv is not None  # for mypy
            series = arr.to_pandas()
            series = series.apply(conv)
        elif isinstance(spark_type, (VariantType, GeographyType, GeometryType)):
            # _create_element_converter always returns non-None for these types
            conv = cls._create_element_converter(spark_type)
            assert conv is not None  # for mypy
            series = arr.to_pandas()
            series = series.map(conv)
        elif isinstance(spark_type, ArrayType):
            # Integer elements with a null anywhere in the column: in list mode, and whenever
            # prefer_int_ext_dtype asks for exact integers, keep them as Python ints and None
            # (integer_object_nulls). Otherwise pyarrow widens the whole flattened child to
            # float64, which rounds int64 magnitudes above 2**53. That widening is accepted
            # only where the scalar integer branches above do the same, i.e. with
            # prefer_int_ext_dtype off, so arrays mirror scalars under both settings.
            exact_ints = ndarray_as_list or prefer_int_ext_dtype
            element_conv = cls._create_element_converter(
                spark_type.elementType, ndarray_as_list=ndarray_as_list
            )
            if element_conv is not None:
                if ndarray_as_list:
                    series = arr.to_pandas(integer_object_nulls=True)
                    series = series.map(
                        lambda x: ([element_conv(e) for e in x] if x is not None else None)
                    )
                else:
                    element_is_array = isinstance(spark_type.elementType, ArrayType)
                    series = arr.to_pandas(integer_object_nulls=exact_ints)
                    series = series.map(
                        lambda x: (
                            cls._wrap_elements([element_conv(e) for e in x], element_is_array)
                            if x is not None
                            else None
                        )
                    )
            elif ndarray_as_list:
                series = arr.to_pandas(integer_object_nulls=True)
                series = series.map(lambda x: cls._ndarray_to_list(x) if x is not None else None)
            else:
                series = arr.to_pandas(integer_object_nulls=exact_ints)
        # elif isinstance(spark_type, (MapType, StructType)):
        #     TODO: Support MapType, StructType
        else:  # pragma: no cover
            assert False, f"Need converter for {spark_type} but failed to find one."

        # `series` is created in this method, so naming it in place is safe; rename() copies it.
        series.name = ser_name
        return series
