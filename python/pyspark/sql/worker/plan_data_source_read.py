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

import functools
from itertools import chain, islice
from typing import IO, Any, Callable, Iterable, Iterator, List, Tuple, Union

import pyarrow as pa

from pyspark.errors import PySparkAssertionError, PySparkNotImplementedError, PySparkRuntimeError
from pyspark.logger.worker_io import capture_outputs
from pyspark.serializers import (
    read_bool,
    read_int,
    write_int,
)
from pyspark.sql import Row
from pyspark.sql.conversion import ArrowTableToRowsConversion, LocalDataToArrowConversion
from pyspark.sql.datasource import (
    DataSource,
    DataSourceReader,
    DataSourceStreamReader,
    InputPartition,
)
from pyspark.sql.datasource_internal import _streamReader
from pyspark.sql.pandas.types import to_arrow_schema
from pyspark.sql.types import (
    BinaryType,
    StructType,
    UuidType,
    _has_type,
    _parse_datatype_json_string,
)
from pyspark.sql.worker.utils import check_pushdown_not_disabled, worker_run
from pyspark.worker_util import (
    get_sock_file_to_executor,
    pickleSer,
    read_command,
    utf8_deserializer,
)


class RowsToArrowConverter:
    """
    Converts the rows that a data source returns, Python tuples, lists or named `Row` objects,
    to PyArrow record batches of `return_type`, checking the length and the type of each row,
    and the field names of a named `Row`. For error messages: `name` returns the name of the
    data source for a read and the class name of the lookup reader for a lookup, and is called
    only for one, `supported_types` lists the types that it may return, and `method` is the
    method whose rows it checks.
    """

    def __init__(
        self,
        return_type: StructType,
        name: Callable[[], str],
        supported_types: str = "tuple, list, `pyspark.sql.types.Row`, `pyarrow.RecordBatch`",
        method: str = "read",
    ):
        if _has_type(return_type, UuidType):
            raise PySparkNotImplementedError(
                errorClass="NOT_IMPLEMENTED",
                messageParameters={"feature": "Returning UUID values from Python data sources"},
            )
        self.pa_schema = to_arrow_schema(return_type, timezone="UTC")
        self.column_names = return_type.fieldNames()
        self.column_converters = [
            LocalDataToArrowConversion._create_converter(field.dataType)
            for field in return_type.fields
        ]
        self.num_cols = len(self.column_names)
        self.col_mapping = {name: i for i, name in enumerate(self.column_names)}
        self.col_name_set = set(self.column_names)
        self.name = name
        self.supported_types = supported_types
        self.method = method

    def convert(self, rows: Iterable[Any]) -> pa.RecordBatch:
        # Bound to locals, as the loop reads them for every row.
        num_cols = self.num_cols
        column_converters = self.column_converters
        column_names = self.column_names
        col_mapping = self.col_mapping
        col_name_set = self.col_name_set
        pylist: List[List] = [[] for _ in range(num_cols)]
        for result in rows:
            # Validate the output row schema.
            if hasattr(result, "__len__") and len(result) != num_cols:
                raise PySparkRuntimeError(
                    errorClass="DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
                    messageParameters={
                        "method": self.method,
                        "expected": str(num_cols),
                        "actual": str(len(result)),
                    },
                )

            # Validate the output row type.
            if not isinstance(result, (list, tuple)):
                raise PySparkRuntimeError(
                    errorClass="DATA_SOURCE_INVALID_RETURN_TYPE",
                    messageParameters={
                        "type": type(result).__name__,
                        "name": self.name(),
                        "supported_types": self.supported_types,
                    },
                )

            # Assign output values by name of the field, not position, if the result is a
            # named `Row` object.
            if isinstance(result, Row) and hasattr(result, "__fields__"):
                # Check if the names are the same as the schema.
                if set(result.__fields__) != col_name_set:
                    raise PySparkRuntimeError(
                        errorClass="DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
                        messageParameters={
                            "method": self.method,
                            "expected": str(column_names),
                            "actual": str(result.__fields__),
                        },
                    )
                # Assign the values by name.
                for name in column_names:
                    idx = col_mapping[name]
                    pylist[idx].append(column_converters[idx](result[name]))
            else:
                for col in range(num_cols):
                    pylist[col].append(column_converters[col](result[col]))
        return pa.RecordBatch.from_arrays(pylist, schema=self.pa_schema)

    def check_batch(self, batch: pa.RecordBatch) -> None:
        """
        Checks a `pyarrow.RecordBatch` that the data source returns: its number of columns, their
        names, and its schema, which must equal the Arrow schema of `return_type`.
        """
        num_columns = batch.num_columns
        if num_columns != self.num_cols:
            raise PySparkRuntimeError(
                errorClass="DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
                messageParameters={
                    "method": self.method,
                    "expected": str(self.num_cols),
                    "actual": str(num_columns),
                },
            )
        # Read once: `batch.schema.names` builds a new list on each access, and a lookup checks
        # every batch that it returns.
        batch_names = batch.schema.names
        batch_name_set = set(batch_names)
        for name in self.column_names:
            if name not in batch_name_set:
                raise PySparkRuntimeError(
                    errorClass="DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
                    messageParameters={
                        "method": self.method,
                        "expected": str(self.column_names),
                        "actual": str(batch_names),
                    },
                )
        # Validate that the Arrow schema types match the expected output schema.
        # This prevents cryptic errors from Arrow's VectorLoader when the batch
        # buffer layout doesn't match what the JVM expects (e.g., SPARK-55583).
        if not self.pa_schema.equals(batch.schema):
            raise PySparkRuntimeError(
                errorClass="DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
                messageParameters={
                    "method": self.method,
                    "expected": str(self.pa_schema),
                    "actual": str(batch.schema),
                },
            )


def records_to_arrow_batches(
    output_iter: Union[Iterator[Tuple], Iterator[pa.RecordBatch]],
    max_arrow_batch_size: int,
    return_type: StructType,
    data_source: DataSource,
) -> Iterable[pa.RecordBatch]:
    """
    First check if the iterator yields PyArrow's `pyarrow.RecordBatch`, if so, yield
    them directly.  Otherwise, convert an iterator of Python tuples to an iterator
    of pyarrow record batches.  For each Python tuple, check the types of each field
    and append it to the records batch.
    """

    converter = RowsToArrowConverter(return_type, data_source.name)

    try:
        first_element = next(output_iter)
    except StopIteration:
        return

    # If the first element is of type pa.RecordBatch yield all elements and return
    if isinstance(first_element, pa.RecordBatch):
        converter.check_batch(first_element)

        yield first_element
        for element in output_iter:
            yield element
        return

    # Put the first element back to the iterator
    output_iter = chain([first_element], output_iter)

    def batched(iterator: Iterator, n: int) -> Iterator:
        return iter(functools.partial(lambda it: list(islice(it, n)), iterator), [])

    for batch in batched(output_iter, max_arrow_batch_size):
        yield converter.convert(batch)


def write_read_func_and_partitions(
    outfile: IO,
    *,
    reader: Union[DataSourceReader, DataSourceStreamReader],
    data_source: DataSource,
    schema: StructType,
    max_arrow_batch_size: int,
    binary_as_bytes: bool,
) -> None:
    # Create input converter.
    converter = ArrowTableToRowsConversion._create_converter(
        BinaryType(), binary_as_bytes=binary_as_bytes
    )

    # Create output converter.
    return_type = schema

    def data_source_read_func(iterator: Iterable[pa.RecordBatch]) -> Iterable[pa.RecordBatch]:
        partition_bytes = None

        # Get the partition value from the input iterator.
        for batch in iterator:
            # There should be only one row/column in the batch.
            assert batch.num_columns == 1 and batch.num_rows == 1, (
                "Expected each batch to have exactly 1 column and 1 row, "
                f"but found {batch.num_columns} columns and {batch.num_rows} rows."
            )
            columns = [column.to_pylist() for column in batch.columns]
            partition_bytes = converter(columns[0][0])

        assert partition_bytes is not None, (
            "The input iterator for Python data source read function is empty."
        )

        # Deserialize the partition value.
        partition = pickleSer.loads(partition_bytes)

        assert isinstance(partition, InputPartition), (
            "Expected the partition value to be of type 'InputPartition', "
            f"but found '{type(partition).__name__}'."
        )

        output_iter = reader.read(partition)

        # Validate the output iterator.
        if not isinstance(output_iter, Iterator):
            raise PySparkRuntimeError(
                errorClass="DATA_SOURCE_INVALID_RETURN_TYPE",
                messageParameters={
                    "type": type(output_iter).__name__,
                    "name": data_source.name(),
                    "supported_types": "iterator",
                },
            )

        return records_to_arrow_batches(output_iter, max_arrow_batch_size, return_type, data_source)

    # Set the module name so UDF worker can recognize that this is a data source function.
    # This is needed when simple worker is used because the __module__ will be set to
    # __main__, which confuses the profiler logic.
    data_source_read_func.__module__ = "pyspark.sql.worker.plan_data_source_read"

    command = (data_source_read_func, return_type)
    pickleSer._write_with_length(command, outfile)

    if not isinstance(reader, DataSourceStreamReader):
        # The partitioning of python batch source read is determined before query execution.
        try:
            partitions = reader.partitions()
        except NotImplementedError:
            # Backward compatibility for data sources that raise NotImplementedError for partitions
            # Our old base class did this so an old client may still be using it.
            partitions = [InputPartition(None)]
        if not isinstance(partitions, list):
            raise PySparkRuntimeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "'partitions' to return a list",
                    "actual": f"'{type(partitions).__name__}'",
                },
            )
        if not all(isinstance(p, InputPartition) for p in partitions):
            partition_types = ", ".join([f"'{type(p).__name__}'" for p in partitions])
            raise PySparkRuntimeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "elements in 'partitions' to be of type 'InputPartition'",
                    "actual": partition_types,
                },
            )
        if len(partitions) == 0:
            partitions = [InputPartition(None)]

        # Return the serialized partition values.
        write_int(len(partitions), outfile)
        for partition in partitions:
            pickleSer._write_with_length(partition, outfile)
    else:
        # Send an empty list of partition for stream reader because partitions are planned
        # in each microbatch during query execution.
        write_int(0, outfile)


def _main(infile: IO, outfile: IO) -> None:
    """
    Main method for planning a data source read.

    This process is invoked from the `UserDefinedPythonDataSourceReadRunner.runInPython`
    method in the optimizer rule `PlanPythonDataSourceScan` in JVM. This process is responsible
    for creating a `DataSourceReader` object and send the information needed back to the JVM.

    The infile and outfile are connected to the JVM via a socket. The JVM sends the following
    information to this process via the socket, in this order (the protocol is positional):
    - a `DataSource` instance representing the data source
    - a `StructType` instance representing the input schema from the child plan
    - a `StructType` instance representing the output schema of the data source
    - the max Arrow batch size (int)
    - whether filter pushdown is enabled (bool)
    - whether limit pushdown is enabled (bool)
    - whether this is a streaming read (bool)
    - whether binary values are returned as `bytes` (bool)

    This process then creates a `DataSourceReader` instance by calling the `reader` method
    on the `DataSource` instance. Then it calls the `partitions()` method of the reader and
    constructs a PyArrow's `RecordBatch` with the data using the `read()` method of the reader.

    The partition values and the Arrow Batch are then serialized and sent back to the JVM
    via the socket.
    """
    # Receive the data source instance.
    data_source = read_command(pickleSer, infile)
    if not isinstance(data_source, DataSource):
        raise PySparkAssertionError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "a Python data source instance of type 'DataSource'",
                "actual": f"'{type(data_source).__name__}'",
            },
        )

    # Receive the output schema from its child plan.
    input_schema_json = utf8_deserializer.loads(infile)
    input_schema = _parse_datatype_json_string(input_schema_json)
    if not isinstance(input_schema, StructType):
        raise PySparkAssertionError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "an input schema of type 'StructType'",
                "actual": f"'{type(input_schema).__name__}'",
            },
        )
    assert len(input_schema) == 1 and isinstance(input_schema[0].dataType, BinaryType), (
        "The input schema of Python data source read should contain only one column of type "
        f"'BinaryType', but got '{input_schema}'"
    )

    # Receive the data source output schema.
    schema_json = utf8_deserializer.loads(infile)
    schema = _parse_datatype_json_string(schema_json)
    if not isinstance(schema, StructType):
        raise PySparkAssertionError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "an output schema of type 'StructType'",
                "actual": f"'{type(schema).__name__}'",
            },
        )

    # Receive the configuration values.
    max_arrow_batch_size = read_int(infile)
    assert max_arrow_batch_size > 0, (
        f"The maximum arrow batch size should be greater than 0, but got '{max_arrow_batch_size}'"
    )
    enable_pushdown = read_bool(infile)
    enable_limit_pushdown = read_bool(infile)

    is_streaming = read_bool(infile)
    binary_as_bytes = read_bool(infile)

    with capture_outputs():
        # Instantiate data source reader.
        if is_streaming:
            reader: Union[DataSourceReader, DataSourceStreamReader] = _streamReader(
                data_source, schema
            )
        else:
            reader = data_source.reader(schema=schema)
            # Validate the reader.
            if not isinstance(reader, DataSourceReader):
                raise PySparkAssertionError(
                    errorClass="DATA_SOURCE_TYPE_MISMATCH",
                    messageParameters={
                        "expected": "an instance of DataSourceReader",
                        "actual": f"'{type(reader).__name__}'",
                    },
                )
            # Do not silently ignore a pushdown method that the reader implements while the
            # corresponding pushdown is disabled. Raise an error to ask the user to enable it.
            check_pushdown_not_disabled(reader, enable_pushdown, enable_limit_pushdown)

        # Send the read function and partitions to the JVM.
        write_read_func_and_partitions(
            outfile,
            reader=reader,
            data_source=data_source,
            schema=schema,
            max_arrow_batch_size=max_arrow_batch_size,
            binary_as_bytes=binary_as_bytes,
        )


def main(infile: IO, outfile: IO) -> None:
    worker_run(_main, infile, outfile)


if __name__ == "__main__":
    with get_sock_file_to_executor() as sock_file:
        main(sock_file, sock_file)
