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

import dataclasses
import io
import json
import os
import re
import sys
from contextlib import contextmanager, nullcontext
from itertools import chain, groupby
from typing import IO, TYPE_CHECKING, Iterator, Optional, Sequence, Tuple, Union

import pyarrow as pa

from pyspark.accumulators import _accumulatorRegistry
from pyspark.errors import (
    IllegalArgumentException,
    PySparkAssertionError,
    PySparkTypeError,
    PySparkValueError,
)
from pyspark.errors.exceptions.base import PySparkException
from pyspark.serializers import (
    SpecialLengths,
    read_int,
    read_long,
    write_int,
    write_with_length,
)
from pyspark.sql.datasource import (
    DataSource,
    DataSourceStreamReader,
    InputPartition,
)
from pyspark.sql.datasource_internal import (
    ReadLimitRegistry,
    _SimpleStreamReaderWrapper,
    _streamReader,
)
from pyspark.sql.pandas.serializers import ArrowStreamSerializer
from pyspark.sql.streaming.datasource import (
    SupportsRealTimeMode,
    SupportsTriggerAvailableNow,
)
from pyspark.sql.streaming.real_time_source import (
    _RealTimePartitionReader,
)
from pyspark.sql.types import (
    StructType,
    _parse_datatype_json_string,
)
from pyspark.sql.worker.plan_data_source_read import records_to_arrow_batches
from pyspark.taskcontext import BarrierTaskContext, TaskContext
from pyspark.util import enable_faulthandler, handle_worker_exception
from pyspark.worker_util import (
    check_python_version,
    get_sock_file_to_executor,
    pickleSer,
    read_command,
    send_accumulator_updates,
    setup_broadcasts,
    setup_memory_limits,
    setup_spark_files,
    utf8_deserializer,
)

if TYPE_CHECKING:
    from typing_extensions import Buffer

_WORKER_ROLE = os.environ.get("SPARK_PYTHON_STREAMING_SOURCE_ROLE", "driver")

# Worker command IDs.
INITIAL_OFFSET_FUNC_ID = 884
LATEST_OFFSET_FUNC_ID = 885
PARTITIONS_FUNC_ID = 886
COMMIT_FUNC_ID = 887
CHECK_SUPPORTED_FEATURES_ID = 888
PREPARE_FOR_TRIGGER_AVAILABLE_NOW_FUNC_ID = 889
LATEST_OFFSET_ADMISSION_CONTROL_FUNC_ID = 890
GET_DEFAULT_READ_LIMIT_FUNC_ID = 891
REPORT_LATEST_OFFSET_FUNC_ID = 892
MERGE_OFFSETS_FUNC_ID = 893
PREPARE_FOR_REAL_TIME_MODE_FUNC_ID = 894
POLL_FUNC_ID = 895
STOP_FUNC_ID = 896
PLAN_REAL_TIME_PARTITIONS_FUNC_ID = 897
INITIALIZE_REAL_TIME_PARTITION_FUNC_ID = 898

# Real-time response frames.
POLL_RESULT = 0
POLL_DATA = 1
POLL_DATA_END = 2

# Poll window completion status.
POLL_COMPLETED = 0
POLL_SKIPPED = 1

PREFETCHED_RECORDS_NOT_FOUND = 0
NON_EMPTY_PYARROW_RECORD_BATCHES = 1
EMPTY_PYARROW_RECORD_BATCHES = 2

SUPPORTS_ADMISSION_CONTROL = 1 << 0
SUPPORTS_TRIGGER_AVAILABLE_NOW = 1 << 1
SUPPORTS_REAL_TIME_MODE = 1 << 2

READ_LIMIT_REGISTRY = ReadLimitRegistry()

# A partition number as the default mergeOffsets() writes it: "0", or ASCII digits without a
# leading zero.
_PARTITION_NUMBER = re.compile("0|[1-9][0-9]*")


def initial_offset_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    offset = reader.initialOffset()
    write_with_length(json.dumps(offset).encode("utf-8"), outfile)


def latest_offset_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    offset = reader.latestOffset()  # type: ignore[call-arg]
    write_with_length(json.dumps(offset).encode("utf-8"), outfile)


def partitions_func(
    reader: DataSourceStreamReader,
    data_source: DataSource,
    schema: StructType,
    max_arrow_batch_size: int,
    infile: IO,
    outfile: IO,
) -> None:
    start_offset = json.loads(utf8_deserializer.loads(infile))
    end_offset = json.loads(utf8_deserializer.loads(infile))
    partitions = reader.partitions(start_offset, end_offset)

    # Return the serialized partition values.
    write_int(len(partitions), outfile)
    for partition in partitions:
        pickleSer._write_with_length(partition, outfile)
    if isinstance(reader, _SimpleStreamReaderWrapper):
        it = reader.getCache(start_offset, end_offset)
        if it is None:
            write_int(PREFETCHED_RECORDS_NOT_FOUND, outfile)
        else:
            send_batch_func(it, outfile, schema, max_arrow_batch_size, data_source)
    else:
        write_int(PREFETCHED_RECORDS_NOT_FOUND, outfile)


def commit_func(reader: DataSourceStreamReader, infile: IO, outfile: IO) -> None:
    end_offset = json.loads(utf8_deserializer.loads(infile))
    reader.commit(end_offset)
    write_int(0, outfile)


def send_batch_func(
    rows: Union[Iterator[Tuple], Iterator[pa.RecordBatch]],
    outfile: IO,
    schema: StructType,
    max_arrow_batch_size: int,
    data_source: DataSource,
) -> None:
    batches = list(records_to_arrow_batches(rows, max_arrow_batch_size, schema, data_source))
    if len(batches) != 0:
        write_int(NON_EMPTY_PYARROW_RECORD_BATCHES, outfile)
        write_int(SpecialLengths.START_ARROW_STREAM, outfile)
        serializer = ArrowStreamSerializer()
        serializer.dump_stream(batches, outfile)
    else:
        write_int(EMPTY_PYARROW_RECORD_BATCHES, outfile)


def check_support_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    support_flags = 0
    if isinstance(reader, _SimpleStreamReaderWrapper):
        # We consider the method of `read` in simple_reader to already have admission control
        # into it.
        support_flags |= SUPPORTS_ADMISSION_CONTROL
        if isinstance(reader.simple_reader, SupportsTriggerAvailableNow):
            support_flags |= SUPPORTS_TRIGGER_AVAILABLE_NOW
    else:
        import inspect

        sig = inspect.signature(reader.latestOffset)
        if len(sig.parameters) == 0:
            # old signature of latestOffset()
            pass
        else:
            # we don't check the number/type of parameters here strictly - we leave the python to
            # raise error when calling the method if the types do not match.
            support_flags |= SUPPORTS_ADMISSION_CONTROL
        if isinstance(reader, SupportsTriggerAvailableNow):
            support_flags |= SUPPORTS_TRIGGER_AVAILABLE_NOW
        if isinstance(reader, SupportsRealTimeMode):
            support_flags |= SUPPORTS_REAL_TIME_MODE
    write_int(support_flags, outfile)


def prepare_for_trigger_available_now_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    if isinstance(reader, _SimpleStreamReaderWrapper):
        if isinstance(reader.simple_reader, SupportsTriggerAvailableNow):
            reader.simple_reader.prepareForTriggerAvailableNow()
        else:
            raise PySparkException(
                "prepareForTriggerAvailableNow is not supported by the underlying simple reader."
            )
    else:
        if isinstance(reader, SupportsTriggerAvailableNow):
            reader.prepareForTriggerAvailableNow()
        else:
            raise PySparkException(
                "prepareForTriggerAvailableNow is not supported by the stream reader."
            )
    write_int(0, outfile)


def latest_offset_admission_control_func(
    reader: DataSourceStreamReader,
    infile: IO,
    outfile: IO,
) -> None:
    start_offset_dict = json.loads(utf8_deserializer.loads(infile))

    limit = json.loads(utf8_deserializer.loads(infile))
    limit_obj = READ_LIMIT_REGISTRY.get(limit)

    offset = reader.latestOffset(start_offset_dict, limit_obj)
    write_with_length(json.dumps(offset).encode("utf-8"), outfile)


def get_default_read_limit_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    limit = reader.getDefaultReadLimit()
    limit_as_dict = dataclasses.asdict(limit) | {  # type: ignore[call-overload]
        "_type": limit.__class__.__name__
    }
    write_with_length(json.dumps(limit_as_dict).encode("utf-8"), outfile)


def report_latest_offset_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    if isinstance(reader, _SimpleStreamReaderWrapper):
        # We do not consider providing latest offset on simple stream reader.
        write_int(0, outfile)
    else:
        offset = reader.reportLatestOffset()
        if offset is None:
            write_int(0, outfile)
        else:
            write_with_length(json.dumps(offset).encode("utf-8"), outfile)


class _RealTimeArrowOutput(io.RawIOBase):
    def __init__(self, output: IO) -> None:
        self.output = output

    def flush(self) -> None:
        self.output.flush()

    def writable(self) -> bool:
        return True

    def write(self, data: "Buffer") -> int:
        view = memoryview(data).cast("B")
        if view:
            write_int(POLL_DATA, self.output)
            write_with_length(view, self.output)
        return len(view)


def poll_func(
    partition_reader: _RealTimePartitionReader,
    data_source: DataSource,
    schema: StructType,
    max_arrow_batch_size: int,
    infile: IO,
    outfile: IO,
) -> None:
    budget_ms = read_long(infile)
    if budget_ms <= 0:
        raise PySparkValueError(
            errorClass="VALUE_NOT_POSITIVE",
            messageParameters={"arg_name": "real-time poll budget", "arg_value": str(budget_ms)},
        )
    # The window starts when the budget is received, so that any later delay counts against it.
    deadline = partition_reader.window_deadline(budget_ms)
    records: Union[Iterator[Tuple], Iterator[pa.RecordBatch]] = partition_reader.poll_batch(
        deadline
    )
    write_int(POLL_RESULT, outfile)
    arrow_output = _RealTimeArrowOutput(outfile)

    if len(schema) == 0:
        original_records = records

        def empty_batch(count: int) -> pa.RecordBatch:
            return pa.RecordBatch.from_arrays([pa.nulls(count)], names=["__rtm_row"]).select([])

        def normalize_empty_rows() -> Iterator[Union[Tuple, pa.RecordBatch]]:
            pending = 0
            for record in original_records:
                if record == ():
                    pending += 1
                    if pending == max_arrow_batch_size:
                        yield empty_batch(pending)
                        pending = 0
                else:
                    if pending:
                        yield empty_batch(pending)
                        pending = 0
                    yield record
            if pending:
                yield empty_batch(pending)

        records = normalize_empty_rows()
    batches = (
        batch
        for _, run in groupby(records, lambda record: isinstance(record, pa.RecordBatch))
        for batch in records_to_arrow_batches(
            run, max_arrow_batch_size, schema, data_source, method="poll"
        )
    )
    first_batch = next(batches, None)
    if first_batch is None:
        write_int(EMPTY_PYARROW_RECORD_BATCHES, arrow_output)
    else:
        write_int(NON_EMPTY_PYARROW_RECORD_BATCHES, arrow_output)
        write_int(SpecialLengths.START_ARROW_STREAM, arrow_output)
        ArrowStreamSerializer(flush_per_batch=True).dump_stream(
            chain([first_batch], batches), arrow_output
        )
    if partition_reader.polled:
        position = json.dumps(partition_reader.offset, allow_nan=False).encode("utf-8")
        write_int(POLL_DATA_END, outfile)
        write_int(POLL_COMPLETED, outfile)
        write_with_length(position, outfile)
    else:
        # The window ended before its first poll, so no position is reported.
        write_int(POLL_DATA_END, outfile)
        write_int(POLL_SKIPPED, outfile)


def _has_partition_number_keys(offset: dict) -> bool:
    return all(_PARTITION_NUMBER.fullmatch(key) for key in offset)


def _encode_real_time_offset(offset: dict) -> bytes:
    if not isinstance(offset, dict):
        raise PySparkTypeError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "a dict for the real-time stream offset",
                "actual": type(offset).__name__,
            },
        )
    return json.dumps(offset, allow_nan=False).encode("utf-8")


def _merge_real_time_offsets(
    reader: SupportsRealTimeMode, offsets: Sequence[dict], start: bytes
) -> bytes:
    if not offsets:
        return start
    merge_offsets = reader.mergeOffsets
    if getattr(
        merge_offsets, "__func__", None
    ) is SupportsRealTimeMode.mergeOffsets and not _has_partition_number_keys(json.loads(start)):
        raise PySparkException(
            errorClass="PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
            messageParameters={
                "msg": "Implement mergeOffsets() to preserve unreported partitions when "
                "the interval's starting offset uses a custom format."
            },
        )
    return _encode_real_time_offset(merge_offsets(json.loads(start), offsets))


def prepare_for_real_time_mode_func(outfile: IO) -> None:
    write_int(0, outfile)


def plan_real_time_partitions_func(
    reader: SupportsRealTimeMode, infile: IO, outfile: IO
) -> Tuple[int, bytes]:
    start = json.loads(utf8_deserializer.loads(infile))
    encoded_start = _encode_real_time_offset(start)
    if getattr(
        reader.mergeOffsets, "__func__", None
    ) is SupportsRealTimeMode.mergeOffsets and not _has_partition_number_keys(start):
        raise PySparkException(
            errorClass="PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
            messageParameters={
                "msg": "Implement mergeOffsets() when using a custom "
                "starting offset format. The implementation must include a "
                "partition's starting offset if none of its poll() calls "
                "complete during the trigger interval."
            },
        )
    partitions = reader.planInputPartitions(start)
    serialized = []
    for partition in partitions:
        if not isinstance(partition, InputPartition):
            raise PySparkTypeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an InputPartition",
                    "actual": type(partition).__name__,
                },
            )
        serialized.append(partition)
    write_int(len(serialized), outfile)
    for partition in serialized:
        pickleSer._write_with_length(partition, outfile)
    return len(serialized), encoded_start


def merge_real_time_offsets_func(
    reader: SupportsRealTimeMode, planned_start: bytes, planned_count: int, infile: IO
) -> bytes:
    offsets = json.loads(utf8_deserializer.loads(infile))
    indices = [offset["partition"] for offset in offsets]
    if len(set(indices)) != len(indices):
        raise PySparkException(
            errorClass="PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
            messageParameters={"msg": "Duplicate real-time partition reports"},
        )
    if any(index < 0 or index >= planned_count for index in indices):
        raise PySparkException(
            errorClass="PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
            messageParameters={"msg": "Out-of-range real-time partition report"},
        )
    return _merge_real_time_offsets(reader, offsets, planned_start)


def initialize_real_time_partition_func(
    reader: SupportsRealTimeMode, infile: IO, batch_delay_ns: int
) -> _RealTimePartitionReader:
    if batch_delay_ns is None:
        raise PySparkTypeError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "an explicit real-time batch delay in nanoseconds",
                "actual": "NoneType",
            },
        )
    partition = read_command(pickleSer, infile)
    return _RealTimePartitionReader(reader, partition, batch_delay_ns)


@contextmanager
def _executor_diagnostics(outfile: IO) -> Iterator[None]:
    try:
        diagnostics = enable_faulthandler()
        diagnostics.__enter__()
    except BaseException as error:
        handle_worker_exception(error, outfile)
        outfile.flush()
        sys.exit(-1)
    try:
        yield
    except BaseException as primary:
        try:
            diagnostics.__exit__(type(primary), primary, primary.__traceback__)
        except BaseException as cleanup:
            primary.add_note(f"Real-time diagnostic cleanup failed: {cleanup!r}")
        raise
    else:
        try:
            diagnostics.__exit__(None, None, None)
        except BaseException as error:
            handle_worker_exception(error, outfile)
            outfile.flush()
            sys.exit(-1)


def main(infile: IO, outfile: IO) -> None:
    is_real_time_executor = _WORKER_ROLE == "executor"
    if is_real_time_executor:
        TaskContext._setTaskContext(None)
        BarrierTaskContext._setTaskContext(None)
    with _executor_diagnostics(outfile) if is_real_time_executor else nullcontext():
        try:
            try:
                if _WORKER_ROLE not in ("driver", "executor"):
                    raise PySparkValueError(
                        errorClass="VALUE_NOT_ALLOWED",
                        messageParameters={
                            "arg_name": "Python streaming source role",
                            "allowed_values": "'driver', 'executor'",
                        },
                    )
                check_python_version(infile)
                if is_real_time_executor:
                    context = TaskContext.from_json(json.loads(utf8_deserializer.loads(infile)))
                    TaskContext._setTaskContext(context)
                setup_spark_files(infile)
                if is_real_time_executor:
                    setup_broadcasts(infile)

                memory_variable = (
                    "PYSPARK_EXECUTOR_MEMORY_MB"
                    if is_real_time_executor
                    else "PYSPARK_PLANNER_MEMORY_MB"
                )
                memory_limit_mb = int(os.environ.get(memory_variable, "-1"))
                setup_memory_limits(memory_limit_mb)

                _accumulatorRegistry.clear()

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

                max_arrow_batch_size = read_int(infile)
                assert max_arrow_batch_size > 0, (
                    "The maximum arrow batch size should be greater than 0, but got "
                    f"'{max_arrow_batch_size}'"
                )

                if is_real_time_executor:
                    batch_delay_ns = read_long(infile)

                # Real-time state: whether prepare ran, the offset answered for LATEST_OFFSET, the
                # planned start, and the executor's active partition reader.
                real_time_prepared = False
                latest_offset: Optional[bytes] = None
                initial_offset: Optional[bytes] = None
                planned_count = 0
                planned_start: bytes = b"{}"
                partition_reader: Optional[_RealTimePartitionReader] = None
                try:
                    # Instantiate data source reader.
                    reader = _streamReader(data_source, schema)
                    # Initialization succeed.
                    write_int(0, outfile)
                    outfile.flush()

                    # handle method call from socket
                    while True:
                        func_id = read_int(infile)
                        if func_id == INITIAL_OFFSET_FUNC_ID:
                            if isinstance(reader, SupportsRealTimeMode):
                                if initial_offset is None:
                                    initial_offset = _encode_real_time_offset(
                                        reader.initialOffset()
                                    )
                                write_with_length(initial_offset, outfile)
                            else:
                                initial_offset_func(reader, outfile)
                        elif func_id == LATEST_OFFSET_FUNC_ID:
                            if real_time_prepared:
                                if latest_offset is None:
                                    if initial_offset is None:
                                        initial_offset = _encode_real_time_offset(
                                            reader.initialOffset()
                                        )
                                    latest_offset = initial_offset
                                write_with_length(latest_offset, outfile)
                            else:
                                latest_offset_func(reader, outfile)
                        elif func_id == PARTITIONS_FUNC_ID:
                            partitions_func(
                                reader, data_source, schema, max_arrow_batch_size, infile, outfile
                            )
                        elif func_id == COMMIT_FUNC_ID:
                            commit_func(reader, infile, outfile)
                        elif func_id == CHECK_SUPPORTED_FEATURES_ID:
                            check_support_func(reader, outfile)
                        elif func_id == PREPARE_FOR_TRIGGER_AVAILABLE_NOW_FUNC_ID:
                            prepare_for_trigger_available_now_func(reader, outfile)
                        elif func_id == LATEST_OFFSET_ADMISSION_CONTROL_FUNC_ID:
                            latest_offset_admission_control_func(reader, infile, outfile)
                        elif func_id == GET_DEFAULT_READ_LIMIT_FUNC_ID:
                            get_default_read_limit_func(reader, outfile)
                        elif func_id == REPORT_LATEST_OFFSET_FUNC_ID:
                            report_latest_offset_func(reader, outfile)
                        elif func_id == STOP_FUNC_ID:
                            break
                        elif func_id in (
                            MERGE_OFFSETS_FUNC_ID,
                            PREPARE_FOR_REAL_TIME_MODE_FUNC_ID,
                            POLL_FUNC_ID,
                            PLAN_REAL_TIME_PARTITIONS_FUNC_ID,
                            INITIALIZE_REAL_TIME_PARTITION_FUNC_ID,
                        ):
                            if (
                                func_id == INITIALIZE_REAL_TIME_PARTITION_FUNC_ID
                                and not is_real_time_executor
                            ):
                                raise PySparkException(
                                    errorClass="PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
                                    messageParameters={
                                        "msg": "Real-time partition initialization is executor-only"
                                    },
                                )
                            if not isinstance(reader, SupportsRealTimeMode):
                                raise PySparkException(
                                    errorClass="UNSUPPORTED_OPERATION",
                                    messageParameters={
                                        "operation": "Real-time mode for this stream reader"
                                    },
                                )
                            if func_id == PREPARE_FOR_REAL_TIME_MODE_FUNC_ID:
                                real_time_prepared = True
                                prepare_for_real_time_mode_func(outfile)
                            elif func_id == MERGE_OFFSETS_FUNC_ID:
                                encoded = merge_real_time_offsets_func(
                                    reader, planned_start, planned_count, infile
                                )
                                latest_offset = encoded
                                write_with_length(encoded, outfile)
                            elif func_id == PLAN_REAL_TIME_PARTITIONS_FUNC_ID:
                                planned_count, planned_start = plan_real_time_partitions_func(
                                    reader, infile, outfile
                                )
                                latest_offset = planned_start
                            elif func_id == INITIALIZE_REAL_TIME_PARTITION_FUNC_ID:
                                partition_reader = initialize_real_time_partition_func(
                                    reader, infile, batch_delay_ns
                                )
                                write_int(0, outfile)
                            elif func_id == POLL_FUNC_ID:
                                if partition_reader is None:
                                    raise PySparkException(
                                        errorClass="PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
                                        messageParameters={
                                            "msg": "Real-time partition has not been initialized"
                                        },
                                    )
                                poll_func(
                                    partition_reader,
                                    data_source,
                                    schema,
                                    max_arrow_batch_size,
                                    infile,
                                    outfile,
                                )
                        else:
                            raise IllegalArgumentException(
                                errorClass="UNSUPPORTED_OPERATION",
                                messageParameters={
                                    "operation": "Function call id not recognized by stream reader"
                                },
                            )
                        outfile.flush()
                finally:
                    if is_real_time_executor:
                        if partition_reader is not None:
                            partition_reader.close()
                    else:
                        reader.stop()
            except BaseException as e:
                handle_worker_exception(e, outfile)
                # ensure that the updates to the socket are flushed
                outfile.flush()
                sys.exit(-1)
            send_accumulator_updates(outfile)

            # Check the caller's terminal frame before advertising a clean invocation.
            if read_int(infile) != SpecialLengths.END_OF_STREAM:
                write_int(SpecialLengths.END_OF_DATA_SECTION, outfile)
                sys.exit(-1)
        finally:
            if is_real_time_executor:
                TaskContext._setTaskContext(None)
                BarrierTaskContext._setTaskContext(None)
    write_int(SpecialLengths.END_OF_STREAM, outfile)
    if is_real_time_executor:
        outfile.flush()


if __name__ == "__main__":
    with get_sock_file_to_executor(timeout=None) as sock_file:
        main(sock_file, sock_file)
