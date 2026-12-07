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

import io
import json
import os
import sys
import unittest
from array import array
from unittest.mock import patch

from pyspark.serializers import SpecialLengths, read_int, write_int, write_long, write_with_length
from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
from pyspark.sql.pandas.serializers import ArrowStreamSerializer
from pyspark.sql.streaming.datasource import SupportsRealTimeMode
from pyspark.sql.streaming.real_time_source import _RealTimePartitionReader
from pyspark.sql.types import LongType, StructField, StructType

# Worker protocol tests import these modules in their required worker runtime context.
with patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
    from pyspark.sql.streaming import python_streaming_source_runner as worker
    from pyspark.sql.streaming.python_streaming_source_runner import poll_func
    from pyspark.worker_util import pickleSer


class RealTimeSourceTests(unittest.TestCase):
    class Reader(SupportsRealTimeMode):
        def __init__(self, results):
            self.results = iter(results)
            self.calls = []
            self.closed = False

        def planInputPartitions(self, start):
            return [InputPartition(start)]

        def open(self, partition):
            self.start = partition.value
            self.partition = partition

        def poll(self, timeout):
            self.calls.append(timeout)
            return next(self.results)

        def close(self):
            self.closed = True

    def test_public_api_matches_approved_signatures_and_defaults(self):
        import inspect

        self.assertEqual(SupportsRealTimeMode.__abstractmethods__, {"planInputPartitions", "poll"})
        for method, parameters in (
            ("planInputPartitions", ["self", "start"]),
            ("open", ["self", "partition"]),
            ("poll", ["self", "timeout"]),
            ("close", ["self"]),
            ("mergeOffsets", ["self", "offsets"]),
        ):
            self.assertEqual(
                list(inspect.signature(getattr(SupportsRealTimeMode, method)).parameters),
                parameters,
            )
        reader = self.Reader([])
        self.assertIsNone(SupportsRealTimeMode.open(reader, InputPartition("opaque")))
        self.assertIsNone(SupportsRealTimeMode.close(reader))

    def test_default_merge_contains_only_completed_reports_including_null(self):
        reader = self.Reader([])
        self.assertEqual(reader.mergeOffsets([]), {})
        self.assertEqual(reader.mergeOffsets([{"partition": 1, "offset": None}]), {"1": None})
        self.assertEqual(
            reader.mergeOffsets([{"partition": 0, "offset": {"cursor": "opaque"}}]),
            {"0": {"cursor": "opaque"}},
        )
        # The helper stays report-only; the driver overlays only its inherited implementation.
        self.assertNotIn("1", reader.mergeOffsets([{"partition": 0, "offset": 18}]))

    def test_zero_delay_admits_one_complete_poll(self):
        reader = self.Reader([(iter([(1,), (2,), (3,)]), 3)])
        helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
        rows = list(helper.pollBatch(1000, lambda: 0))
        offset = helper.offset
        self.assertEqual(list(rows), [(1,), (2,), (3,)])
        self.assertEqual(offset, 3)
        self.assertEqual(len(reader.calls), 1)
        helper.close()
        self.assertTrue(reader.closed)

    def test_unconsumed_response_has_no_completed_offset(self):
        reader = self.Reader([])
        helper = _RealTimePartitionReader(reader, InputPartition(17))
        rows = helper.pollBatch(100, lambda: self.fail())
        rows.close()
        self.assertEqual(reader.calls, [])
        self.assertIsNone(helper.offset)

    def test_coalescing_window_starts_before_lazy_iteration(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        # Delaying conversion must consume the original response's coalescing window.
        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic",
            side_effect=[0.0, 0.02, 0.02],
        ):
            rows = helper.pollBatch(1000, lambda: self.fail())
            self.assertEqual(list(rows), [(1,)])
        self.assertEqual(reader.calls, [0.0])
        self.assertEqual(helper.offset, 1)

    def test_deadline_checked_before_each_additional_poll(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        # A deterministic clock makes the first admitted poll exceed the admission budget.
        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic", side_effect=[0.0, 0.0, 0.020]
        ):
            rows = list(helper.pollBatch(5, lambda: 0))
            offset = helper.offset
        self.assertEqual(list(rows), [(1,)])
        self.assertEqual(offset, 1)
        self.assertEqual(reader.calls, [5.0 / 1000])

    def test_completed_null_replaces_start_and_empty_poll_is_valid(self):
        reader = self.Reader([(iter([]), None)])
        helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
        rows = list(helper.pollBatch(100, lambda: 0))
        offset = helper.offset
        self.assertEqual(list(rows), [])
        self.assertIsNone(offset)
        self.assertEqual(reader.start, 17)

    def test_submillisecond_delay_is_preserved(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(None), 500000)
        self.assertEqual(helper.batch_delay_seconds, 0.0005)
        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic", side_effect=[0.0, 0.0, 0.001]
        ):
            rows = list(helper.pollBatch(1000, lambda: 0))
        self.assertEqual(list(rows), [(1,)])
        self.assertEqual(reader.calls, [0.0005])

    def test_invalid_poll_result_fails(self):
        for result in [iter([]), ([], 1), (iter([]), 1, 2)]:
            with self.subTest(result=result):
                reader = self.Reader([result])
                helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
                with self.assertRaises(TypeError):
                    list(helper.pollBatch(100, lambda: 0))

    def test_poll_response_finishes_arrow_before_success_status(self):
        position = {"id": "A", "position": None}
        reader = self.Reader([(iter([(1,), (2,)]), position)])
        helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
        request = io.BytesIO()
        write_long(1000, request)
        request.seek(0)
        response = io.BytesIO()
        schema = StructType([StructField("id", LongType())])
        poll_func(helper, DataSource({}), schema, 1, request, response)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), 1)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        batches = list(ArrowStreamSerializer().load_stream(arrow_data))
        self.assertEqual([batch.to_pydict() for batch in batches], [{"id": [1]}, {"id": [2]}])
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), position)
        self.assertEqual(response.read(), b"")

    def test_delayed_dispatch_preserves_one_admitted_poll_and_denies_the_next(self):
        engine_deadline = 1.000
        engine_receipt_time = 1.003
        for position in (1, None):
            with self.subTest(position=position):
                reader = self.Reader([(iter([(1,)]), position), (iter([(2,)]), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(17))
                permissions = []

                def authorize():
                    permissions.append(engine_receipt_time)
                    return int(max(0, engine_deadline - engine_receipt_time) * 1000)

                # The Python monotonic origin is unrelated to the engine clock.
                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=9000.0
                ):
                    rows = list(helper.pollBatch(2, authorize))
                    offset = helper.offset
                self.assertEqual(list(rows), [(1,)])
                self.assertEqual(offset, position)
                self.assertEqual(len(reader.calls), 1)
                self.assertEqual(len(permissions), 1)

    def test_additional_poll_requires_one_grant_and_can_complete_with_none(self):
        reader = self.Reader([(iter([(1,)]), 1), (iter([(2,)]), None)])
        helper = _RealTimePartitionReader(reader, InputPartition(17))
        permissions = []

        def authorize():
            grant = 3 if not permissions else 0
            permissions.append(grant)
            return grant

        with patch("pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0):
            rows = list(helper.pollBatch(1000, authorize))
            offset = helper.offset
        self.assertEqual(list(rows), [(1,), (2,)])
        self.assertIsNone(offset)
        self.assertEqual(permissions, [3, 0])
        self.assertEqual(reader.calls, [0.01, 0.003])

    def test_positive_grant_delayed_past_local_window_still_admits_one_poll(self):
        reader = self.Reader([(iter([(1,)]), 1), (iter([(2,)]), 2)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        permissions = []

        def authorize():
            permissions.append(6)
            return 6

        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic",
            side_effect=[0.0, 0.0, 0.002, 0.012, 0.012],
        ):
            rows = list(helper.pollBatch(10, authorize))
            offset = helper.offset
        self.assertEqual(list(rows), [(1,), (2,)])
        self.assertEqual(offset, 2)
        self.assertEqual(permissions, [6])
        self.assertEqual(reader.calls, [0.01, 0.0])

    def test_expired_local_window_and_zero_delay_do_not_request_permission(self):
        for delay, last_time in [(0, 0.0), (10_000_000, 0.01)]:
            with self.subTest(delay=delay):
                reader = self.Reader([(iter([(1,)]), 1)])
                helper = _RealTimePartitionReader(reader, InputPartition(0), delay)
                permissions = []

                def authorize():
                    permissions.append(True)
                    return 1000

                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic",
                    side_effect=[0.0, 0.0, last_time],
                ):
                    rows = list(helper.pollBatch(1000, authorize))
                    offset = helper.offset
                self.assertEqual(list(rows), [(1,)])
                self.assertEqual(offset, 1)
                self.assertEqual(permissions, [])

    def test_permission_frame_and_success_footer_are_unambiguous(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        request = io.BytesIO()
        write_long(2, request)
        write_long(0, request)
        request.seek(0)
        response = io.BytesIO()
        schema = StructType([StructField("id", LongType())])
        with patch("pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0):
            poll_func(helper, DataSource({}), schema, 2, request, response)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        permissions = []
        arrow_data = self._read_arrow_frames(response, permissions)
        self.assertEqual(permissions, [worker.REQUEST_POLL_PERMISSION])
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        self.assertEqual(
            [batch.to_pydict() for batch in ArrowStreamSerializer().load_stream(arrow_data)],
            [{"id": [1]}],
        )
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), 1)
        self.assertEqual(response.read(), b"")
        self.assertEqual(request.read(), b"")
        self.assertEqual(len(reader.calls), 1)

    def _read_arrow_frames(self, response, permissions=None):
        chunks = []
        while True:
            frame = read_int(response)
            if frame == worker.POLL_DATA_END:
                return io.BytesIO(b"".join(chunks))
            if frame == worker.REQUEST_POLL_PERMISSION:
                if permissions is not None:
                    permissions.append(frame)
            else:
                self.assertEqual(frame, worker.POLL_DATA)
                chunks.append(response.read(read_int(response)))

    def test_arrow_delivery_precedes_completion_of_later_poll(self):
        class Output(io.BytesIO):
            flushed = b""

            def flush(self):
                self.flushed = self.getvalue()

        response = Output()
        helper = None

        def later_records():
            yield (2,)
            yield (3,)
            yield (4,)
            # Serialization must have written the first full batch before asking for row five.
            prefix = io.BytesIO(response.flushed)
            self.assertEqual(read_int(prefix), worker.POLL_RESULT)
            chunks = []
            while prefix.tell() < len(prefix.getvalue()):
                frame = read_int(prefix)
                if frame == worker.POLL_DATA:
                    chunks.append(prefix.read(read_int(prefix)))
                else:
                    self.assertEqual(frame, worker.REQUEST_POLL_PERMISSION)
            arrow_data = io.BytesIO(b"".join(chunks))
            self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
            self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
            batch = next(ArrowStreamSerializer().load_stream(arrow_data))
            self.assertEqual(batch.to_pydict(), {"id": [1, 2, 3, 4]})
            self.assertIsNone(helper.offset)
            yield (5,)
            yield (6,)
            yield (7,)
            yield (8,)
            yield (9,)

        reader = self.Reader([(iter([(1,)]), 1), (later_records(), None)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        request = io.BytesIO()
        write_long(1000, request)
        write_long(1000, request)
        write_long(0, request)
        request.seek(0)
        schema = StructType([StructField("id", LongType())])
        with patch("pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0):
            poll_func(helper, DataSource({}), schema, 4, request, response)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        batches = list(ArrowStreamSerializer().load_stream(arrow_data))
        self.assertEqual([b.num_rows for b in batches], [4, 4, 1])
        self.assertEqual(read_int(response), 0)
        self.assertIsNone(json.loads(response.read(read_int(response))))
        self.assertEqual(len(reader.calls), 2)

    def test_arrow_batch_size_does_not_limit_time_authorized_polls(self):
        import pyarrow as pa

        for mode in ("tuple", "native", "zero-column", "empty-tuple", "empty-native"):
            for ending in ("denial", "deadline"):
                with self.subTest(mode=mode, ending=ending):
                    clock = [0.0]
                    first_count = 0 if mode.startswith("empty") else 10001
                    second_count = 10002
                    native = mode.endswith("native")
                    schema = (
                        StructType([])
                        if mode == "zero-column"
                        else StructType([StructField("id", LongType())])
                    )

                    def records(start, count, last=False):
                        if last and ending == "deadline":
                            clock[0] = 0.02
                        if native:
                            yield pa.record_batch(
                                [pa.array(range(start, start + count), type=pa.int64())],
                                names=["id"],
                            )
                        else:
                            for value in range(start, start + count):
                                yield () if mode == "zero-column" else (value,)

                    reader = self.Reader(
                        [
                            (records(0, first_count), 1),
                            (records(first_count, second_count, last=True), None),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(17))
                    request, response = io.BytesIO(), io.BytesIO()
                    write_long(1000, request)
                    write_long(1000, request)
                    if ending == "denial":
                        write_long(0, request)
                    request.seek(0)
                    # The clock changes inside an admitted poll to verify complete consumption.
                    with patch(
                        "pyspark.sql.streaming.real_time_source.time.monotonic",
                        side_effect=lambda: clock[0],
                    ):
                        poll_func(helper, DataSource({}), schema, 10000, request, response)
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    permissions = []
                    arrow_data = self._read_arrow_frames(response, permissions)
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                    expected_count = first_count + second_count
                    expected_sizes = (
                        [first_count, second_count]
                        if native
                        else ([10000] * (expected_count // 10000) + [expected_count % 10000])
                    )
                    self.assertEqual([batch.num_rows for batch in batches], expected_sizes)
                    if mode == "zero-column":
                        self.assertTrue(all(batch.num_columns == 0 for batch in batches))
                    else:
                        self.assertEqual(
                            [value for batch in batches for value in batch.column(0).to_pylist()],
                            list(range(expected_count)),
                        )
                    self.assertEqual(read_int(response), 0)
                    self.assertIsNone(json.loads(response.read(read_int(response))))
                    self.assertEqual(response.read(), b"")
                    self.assertEqual(request.read(), b"")
                    self.assertEqual(len(reader.calls), 2)
                    self.assertEqual(len(permissions), 2 if ending == "denial" else 1)

    def test_poll_formats_can_change_after_an_arrow_batch(self):
        import pyarrow as pa

        class Output(io.BytesIO):
            flushed = b""

            def flush(self):
                self.flushed = self.getvalue()

        def tuple_batch_sizes(count):
            return [10000] * (count // 10000) + ([count % 10000] if count % 10000 else [])

        schema = StructType([StructField("id", LongType())])
        for first_native, second_native in (
            (False, False),
            (True, True),
            (False, True),
            (True, False),
        ):
            for first_count in (0, 1, 10000, 10001):
                with self.subTest(formats=(first_native, second_native), first=first_count):
                    response = Output()
                    second_count = 10003
                    total = first_count + second_count

                    def records(start, count, native, last=False):
                        if last and (first_native or first_count >= 10000):
                            prefix = io.BytesIO(response.flushed)
                            self.assertEqual(read_int(prefix), worker.POLL_RESULT)
                            chunks = []
                            while prefix.tell() < len(prefix.getvalue()):
                                frame = read_int(prefix)
                                if frame == worker.POLL_DATA:
                                    chunks.append(prefix.read(read_int(prefix)))
                                else:
                                    self.assertEqual(frame, worker.REQUEST_POLL_PERMISSION)
                            arrow_data = io.BytesIO(b"".join(chunks))
                            self.assertEqual(
                                read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES
                            )
                            self.assertEqual(
                                read_int(arrow_data), SpecialLengths.START_ARROW_STREAM
                            )
                            first = next(ArrowStreamSerializer().load_stream(arrow_data))
                            self.assertEqual(first.num_rows, first_count if first_native else 10000)
                        if native:
                            yield pa.record_batch(
                                [pa.array(range(start, start + count), type=pa.int64())],
                                names=["id"],
                            )
                        else:
                            yield from ((value,) for value in range(start, start + count))

                    reader = self.Reader(
                        [
                            (records(0, first_count, first_native), first_count),
                            (records(first_count, second_count, second_native, last=True), total),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(0), 1_000_000_000)
                    request = io.BytesIO()
                    for budget in (1000, 1000, 0):
                        write_long(budget, request)
                    request.seek(0)
                    # Fixed time keeps both format transitions inside the coalescing window.
                    with patch(
                        "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                    ):
                        poll_func(helper, DataSource({}), schema, 10000, request, response)
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    permissions = []
                    arrow_data = self._read_arrow_frames(response, permissions)
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                    if first_native == second_native:
                        sizes = (
                            [first_count, second_count]
                            if first_native
                            else tuple_batch_sizes(total)
                        )
                    else:
                        sizes = [first_count] if first_native else tuple_batch_sizes(first_count)
                        sizes += (
                            [second_count] if second_native else tuple_batch_sizes(second_count)
                        )
                    self.assertEqual([batch.num_rows for batch in batches], sizes)
                    self.assertEqual(
                        [value for batch in batches for value in batch.column(0).to_pylist()],
                        list(range(total)),
                    )
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(json.loads(response.read(read_int(response))), total)
                    self.assertEqual(response.read(), b"")
                    self.assertEqual(request.read(), b"")
                    self.assertEqual(permissions, [worker.REQUEST_POLL_PERMISSION] * 2)
                    self.assertEqual(len(reader.calls), 2)

    def test_zero_column_formats_can_change_between_polls(self):
        import pyarrow as pa

        def records(count, native):
            if native:
                yield pa.RecordBatch.from_arrays([pa.nulls(count)], names=["row"]).select([])
            else:
                yield from (() for _ in range(count))

        for first_native in (False, True):
            for first_count in (0, 3):
                with self.subTest(first_native=first_native, first_count=first_count):
                    reader = self.Reader(
                        [
                            (records(first_count, first_native), first_count),
                            (records(5, not first_native), first_count + 5),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(0))
                    request, response = io.BytesIO(), io.BytesIO()
                    for budget in (1000, 1000, 0):
                        write_long(budget, request)
                    request.seek(0)
                    # Fixed time makes the final denied grant end both polls.
                    with patch(
                        "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                    ):
                        poll_func(helper, DataSource({}), StructType([]), 2, request, response)
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    permissions = []
                    arrow_data = self._read_arrow_frames(response, permissions)
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                    sizes = (
                        [first_count, 2, 2, 1]
                        if first_native
                        else ([2, 1, 5] if first_count else [5])
                    )
                    self.assertEqual([batch.num_rows for batch in batches], sizes)
                    self.assertTrue(all(batch.num_columns == 0 for batch in batches))
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(json.loads(response.read(read_int(response))), first_count + 5)
                    self.assertEqual(response.read(), b"")
                    self.assertEqual(request.read(), b"")
                    self.assertEqual(permissions, [worker.REQUEST_POLL_PERMISSION] * 2)
                    self.assertEqual(len(reader.calls), 2)

    def test_later_native_schema_error_has_no_success_footer(self):
        import pyarrow as pa

        for first_native in (False, True):
            with self.subTest(first_native=first_native):
                first = iter([pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])])
                if not first_native:
                    first = iter([(1,), (2,)])
                bad = pa.record_batch([pa.array(["wrong type"])], names=["id"])
                reader = self.Reader([(first, 2), (iter([bad]), 3)])
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                request, response = io.BytesIO(), io.BytesIO()
                for budget in (1000, 1000, 0):
                    write_long(budget, request)
                request.seek(0)
                # Fixed time admits the poll with the invalid native schema.
                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                ):
                    with self.assertRaises(Exception) as error:
                        poll_func(
                            helper,
                            DataSource({}),
                            StructType([StructField("id", LongType())]),
                            2,
                            request,
                            response,
                        )
                self.assertIn("schema", str(error.exception).lower())
                self.assertIsNone(helper.offset)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                while response.tell() < len(response.getvalue()):
                    frame = read_int(response)
                    if frame == worker.POLL_DATA:
                        response.read(read_int(response))
                    else:
                        self.assertEqual(frame, worker.REQUEST_POLL_PERMISSION)

    def test_failed_response_has_no_completion_or_offset_footer(self):
        for failure in ("poll", "conversion", "offset"):
            with self.subTest(failure=failure):

                def records():
                    yield (1,)
                    yield (2,)
                    if failure == "poll":
                        raise RuntimeError("later records failed")
                    if failure == "conversion":
                        yield (3, 4)

                offset = float("nan") if failure == "offset" else 2
                reader = self.Reader([(records(), offset)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                response = io.BytesIO()
                request = io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                schema = StructType([StructField("id", LongType())])
                with self.assertRaises(Exception):
                    poll_func(helper, DataSource({}), schema, 1, request, response)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                while response.tell() < len(response.getvalue()):
                    self.assertEqual(read_int(response), worker.POLL_DATA)
                    response.read(read_int(response))
                if failure != "offset":
                    self.assertIsNone(helper.offset)
                helper.close()
                self.assertTrue(reader.closed)

    def test_empty_response_and_empty_schema_preserve_final_offset(self):
        for rows, position, schema in [
            ([], None, StructType([StructField("id", LongType())])),
            ([(), (), ()], {}, StructType([])),
        ]:
            with self.subTest(rows=rows):
                reader = self.Reader([(iter(rows), position)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                response = io.BytesIO()
                request = io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                poll_func(helper, DataSource({}), schema, 2, request, response)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(response)
                if rows:
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    self.assertEqual(
                        sum(b.num_rows for b in ArrowStreamSerializer().load_stream(arrow_data)), 3
                    )
                else:
                    self.assertEqual(read_int(arrow_data), worker.EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(read_int(response), 0)
                self.assertEqual(json.loads(response.read(read_int(response))), position)
                self.assertEqual(response.read(), b"")

    def test_empty_schema_batches_preserve_row_cap_and_buffered_write_count(self):
        class Output(io.BytesIO):
            writes = 0

            def write(self, data):
                self.writes += 1
                return super().write(data)

        for count, expected in [(1024, [1024]), (2049, [1024, 1024, 1])]:
            with self.subTest(count=count):
                output = Output()
                response = io.BufferedWriter(output)

                def records():
                    for index in range(count):
                        if index == 1024:
                            self.assertGreater(output.writes, 0)
                        yield ()

                reader = self.Reader([(records(), None)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                request = io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                poll_func(helper, DataSource({}), StructType([]), 1024, request, response)
                response.flush()
                self.assertLessEqual(output.writes, len(expected) + 2)
                result = io.BytesIO(output.getvalue())
                self.assertEqual(read_int(result), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(result)
                self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                self.assertEqual([batch.num_rows for batch in batches], expected)
                self.assertTrue(all(batch.num_columns == 0 for batch in batches))
                self.assertEqual(read_int(result), 0)
                self.assertIsNone(json.loads(result.read(read_int(result))))
                response.close()

    def test_empty_schema_preserves_native_arrow_batches_between_tuple_rows(self):
        import pyarrow as pa

        native = pa.RecordBatch.from_arrays([pa.nulls(7)], names=["unused"]).select([])
        reader = self.Reader([(iter([(), (), (), native, (), (), ()]), 13)])
        helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
        request = io.BytesIO()
        write_long(1000, request)
        request.seek(0)
        response = io.BytesIO()
        poll_func(helper, DataSource({}), StructType([]), 2, request, response)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        batches = list(ArrowStreamSerializer().load_stream(arrow_data))
        self.assertEqual([batch.num_rows for batch in batches], [2, 1, 7, 2, 1])
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), 13)

    def test_arrow_output_accepts_mutable_and_typed_buffers(self):
        response = io.BytesIO()
        output = worker._RealTimeArrowOutput(response)
        values = [bytearray(b"abc"), memoryview(array("i", [1, 2, 3]))]
        for value in values:
            self.assertEqual(output.write(value), memoryview(value).nbytes)
        response.seek(0)
        for value in values:
            self.assertEqual(read_int(response), worker.POLL_DATA)
            self.assertEqual(response.read(read_int(response)), memoryview(value).tobytes())
        self.assertEqual(response.read(), b"")

    def test_native_batches_pass_through_until_permission_is_denied(self):
        import pyarrow as pa

        def batch(count):
            return pa.record_batch([pa.array(range(count), type=pa.int32())], names=["id"])

        for first_sizes in ([0], [2], [3], [7], [2, 5]):
            with self.subTest(first_sizes=first_sizes):
                first = [batch(count) for count in first_sizes]
                second = batch(4)
                reader = self.Reader([(iter(first), 1), (iter([second]), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(0), 1_000_000_000)
                grants = []

                def authorize():
                    grant = 1000 if not grants else 0
                    grants.append(grant)
                    return grant

                # Fixed time makes permission denial end the response.
                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                ):
                    actual = list(helper.pollBatch(1000, authorize))
                expected = first + [second]
                self.assertEqual(len(actual), len(expected))
                for result, original in zip(actual, expected):
                    self.assertIs(result, original)
                self.assertEqual(reader.calls, [1.0, 1.0])
                self.assertEqual(grants, [1000, 0])
                self.assertEqual(helper.offset, 2)

    def test_native_empty_batches_preserve_response_rows_and_footer(self):
        import pyarrow as pa

        schema = StructType([StructField("id", LongType())])
        empty = pa.record_batch([pa.array([], type=pa.int64())], names=["id"])
        data = pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])
        for batches in [[empty], [empty, data, empty]]:
            with self.subTest(sizes=[batch.num_rows for batch in batches]):
                reader = self.Reader([(iter(batches), None)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                request, response = io.BytesIO(), io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                poll_func(helper, DataSource({}), schema, 1, request, response)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(response)
                self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                actual = list(ArrowStreamSerializer().load_stream(arrow_data))
                self.assertEqual(
                    [batch.num_rows for batch in actual], [batch.num_rows for batch in batches]
                )
                self.assertEqual(read_int(response), 0)
                self.assertIsNone(json.loads(response.read(read_int(response))))
                self.assertEqual(response.read(), b"")

    def test_driver_default_overlay_retains_stable_slots_without_mutating_start(self):
        reader = self.Reader([])
        start = b'{"0":{"cursor":5},"1":9,"8":"inactive"}'
        for reports, expected in [
            ([{"partition": 0, "offset": 10}], {"0": 10, "1": 9, "8": "inactive"}),
            ([{"partition": 1, "offset": None}], {"0": {"cursor": 5}, "1": None, "8": "inactive"}),
            ([{"partition": 1, "offset": 9}], {"0": {"cursor": 5}, "1": 9, "8": "inactive"}),
        ]:
            with self.subTest(reports=reports):
                result = worker._merge_real_time_offsets(reader, reports, start, 2)
                self.assertEqual(json.loads(result), expected)
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 2), start)
        self.assertEqual(json.loads(start), {"0": {"cursor": 5}, "1": 9, "8": "inactive"})
        self.assertEqual(
            json.loads(
                worker._merge_real_time_offsets(reader, [{"partition": 2, "offset": 3}], b"{}", 3)
            ),
            {"2": 3},
        )

    def test_custom_merge_and_super_helper_remain_authoritative(self):
        class Reader(self.Reader):
            def __init__(self):
                super().__init__([])
                self.reports = []

            def mergeOffsets(self, offsets):
                self.reports.append(offsets)
                return {"only": super().mergeOffsets(offsets)}

        reader = Reader()
        reports = [{"partition": 0, "offset": None}]
        start = b'{"0":5,"1":9}'
        self.assertEqual(
            json.loads(worker._merge_real_time_offsets(reader, reports, start, 2)),
            {"only": {"0": None}},
        )
        self.assertEqual(reader.reports, [reports])
        self.assertIs(reader.reports[0], reports)
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 2), start)
        self.assertEqual(len(reader.reports), 1)
        for custom_start in [b'{"shards":{"A":5,"B":9}}', b'{"0":5,"B":9}']:
            with self.subTest(start=custom_start):
                self.assertEqual(
                    json.loads(worker._merge_real_time_offsets(reader, reports, custom_start, 2)),
                    {"only": {"0": None}},
                )
                self.assertIs(reader.reports[-1], reports)
        self.assertEqual(len(reader.reports), 3)

    def _driver_round_trip(self, data_source, commands):
        request = self._driver_request(data_source, plan=False)
        for operation, payload in commands:
            write_int(operation, request)
            if payload is not None:
                write_with_length(json.dumps(payload).encode(), request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        request.seek(0)
        response = io.BytesIO()
        from pyspark.core.files import SparkFiles

        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual([read_int(response), read_int(response)], [0, 0])
        return response

    def test_driver_plan_snapshot_survives_connector_mutation_merge_latest_and_commit(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def planInputPartitions(self, start):
                partitions = [
                    InputPartition(json.loads(json.dumps(start[key]))) for key in sorted(start)
                ]
                start["0"]["cursor"] = -1
                self.result = start
                return partitions

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

            def mergeOffsets(self, reports):
                self.result = {"native": {"position": reports[0]["offset"]}}
                return self.result

            def commit(self, end):
                self.result.clear()

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        start = {"0": {"cursor": 5}, "1": 9}
        second = {"0": {"cursor": 20}}
        for _ in range(2):
            response = self._driver_round_trip(
                Source({}),
                [
                    (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, start),
                    (worker.LATEST_OFFSET_FUNC_ID, None),
                    (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 0, "offset": 10}]),
                    (worker.COMMIT_FUNC_ID, {"old": "interval"}),
                    (worker.LATEST_OFFSET_FUNC_ID, None),
                    (worker.MERGE_OFFSETS_FUNC_ID, []),
                    (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, second),
                    (worker.MERGE_OFFSETS_FUNC_ID, []),
                ],
            )
            self.assertEqual(read_int(response), 2)
            self.assertEqual(pickleSer._read_with_length(response).value, {"cursor": 5})
            self.assertEqual(pickleSer._read_with_length(response).value, 9)

            def read_json():
                return json.loads(response.read(read_int(response)))

            self.assertEqual(read_json(), start)
            self.assertEqual(read_json(), {"native": {"position": 10}})
            self.assertEqual(read_int(response), 0)
            self.assertEqual(read_json(), {"native": {"position": 10}})
            self.assertEqual(read_json(), start)
            self.assertEqual(read_int(response), 1)
            self.assertEqual(pickleSer._read_with_length(response).value, {"cursor": 20})
            self.assertEqual(read_json(), second)
            self.assertEqual(read_int(response), 0)
            self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_source_native_custom_merge_controls_reorder_new_and_retired_shards(self):
        class Reader(self.Reader):
            def planInputPartitions(self, start):
                self.start = json.loads(json.dumps(start))
                self.order = start["order"]
                return [InputPartition(start["shards"][key]) for key in self.order]

            def mergeOffsets(self, reports):
                self.calls.append(reports)
                result = json.loads(json.dumps(self.start))
                for report in reports:
                    result["shards"][self.order[report["partition"]]] = report["offset"]
                return result

        reader = Reader([])
        initial = {"version": 2, "order": ["B", "A"], "shards": {"A": 5, "B": 9}}
        reader.planInputPartitions(initial)
        reports = [{"partition": 1, "offset": 10}]
        merged = json.loads(
            worker._merge_real_time_offsets(reader, reports, json.dumps(initial).encode(), 2)
        )
        self.assertEqual(merged["shards"], {"A": 10, "B": 9})
        self.assertEqual(reader.calls, [reports])
        next_start = {"version": 2, "order": ["A", "C", "B"], "shards": {"A": 10, "B": 9, "C": 0}}
        reader.planInputPartitions(next_start)
        next_reports = [{"partition": 1, "offset": None}]
        result = json.loads(
            worker._merge_real_time_offsets(
                reader, next_reports, json.dumps(next_start).encode(), 3
            )
        )
        self.assertEqual(result["shards"], {"A": 10, "B": 9, "C": None})
        # Retirement is connector policy; an override may intentionally omit a prior shard.
        result["order"] = ["C", "A"]
        del result["shards"]["B"]
        reader.planInputPartitions(result)
        self.assertEqual(reader.order, ["C", "A"])
        self.assertNotIn("B", reader.start["shards"])

    def test_driver_default_repeated_merges_use_the_original_plan_snapshot(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def planInputPartitions(self, start):
                return [InputPartition(start.get(str(index))) for index in range(2)]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        start = {"0": 5, "1": 9}
        response = self._driver_round_trip(
            Source({}),
            [
                (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, start),
                (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 0, "offset": 10}]),
                (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 1, "offset": None}]),
                (worker.LATEST_OFFSET_FUNC_ID, None),
                (worker.MERGE_OFFSETS_FUNC_ID, []),
            ],
        )
        self.assertEqual(read_int(response), 2)
        self.assertEqual(pickleSer._read_with_length(response).value, 5)
        self.assertEqual(pickleSer._read_with_length(response).value, 9)
        for expected in [{"0": 10, "1": 9}, {"0": 5, "1": None}, {"0": 5, "1": None}, start]:
            self.assertEqual(json.loads(response.read(read_int(response))), expected)
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_default_opaque_bootstrap_with_no_reports_or_full_coverage(self):
        reader = self.Reader([])
        start = b'{"shards":{"A":5},"version":2}'
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 1), start)
        self.assertEqual(
            json.loads(
                worker._merge_real_time_offsets(reader, [{"partition": 0, "offset": 10}], start, 1)
            ),
            {"0": 10},
        )

    def test_default_partial_reports_require_custom_merge_for_custom_start(self):
        reader = self.Reader([])
        reports = [{"partition": 0, "offset": 10}]
        for start in [
            b'{"shards":{"A":5,"B":9},"version":2}',
            b'{"0":5,"B":9}',
            b'{"01":5}',
            b'{"-1":5}',
            b'{"1.0":5}',
        ]:
            with self.subTest(start=start):
                with self.assertRaisesRegex(worker.PySparkException, r"Implement mergeOffsets\(\)"):
                    worker._merge_real_time_offsets(reader, reports, start, 2)
                self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 2), start)
                self.assertEqual(
                    json.loads(
                        worker._merge_real_time_offsets(
                            reader, reports + [{"partition": 1, "offset": None}], start, 2
                        )
                    ),
                    {"0": 10, "1": None},
                )

    def test_driver_reports_custom_start_partial_merge_error_before_success(self):
        from pyspark.core.files import SparkFiles

        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def planInputPartitions(self, start):
                return [InputPartition(5), InputPartition(9)]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = self._driver_request(Source({}), plan=False)
        write_int(worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, request)
        write_with_length(b'{"shards":{"A":5,"B":9}}', request)
        write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
        write_with_length(b'[{"partition":0,"offset":10}]', request)
        request.seek(0)
        response = io.BytesIO()
        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                with self.assertRaises(SystemExit):
                    worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual([read_int(response), read_int(response), read_int(response)], [0, 0, 2])
        self.assertEqual(pickleSer._read_with_length(response).value, 5)
        self.assertEqual(pickleSer._read_with_length(response).value, 9)
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("Implement mergeOffsets()", message)
        self.assertEqual(response.read(), b"")

    def test_inherited_default_callback_runs_once_for_real_reports_and_never_for_empty(self):
        reader = self.Reader([])
        reports = [{"partition": 0, "offset": 10}]
        calls = []
        previous_profile = sys.getprofile()

        def profile(frame, event, arg):
            if event == "call" and frame.f_code is SupportsRealTimeMode.mergeOffsets.__code__:
                calls.append(frame.f_locals["offsets"])

        # Observe the real inherited method without replacing its dispatch or implementation.
        try:
            sys.setprofile(profile)
            result = worker._merge_real_time_offsets(reader, reports, b'{"0":5,"1":9}', 2)
            unchanged = worker._merge_real_time_offsets(reader, [], b'{"0":5,"1":9}', 2)
        finally:
            sys.setprofile(previous_profile)
        self.assertEqual(json.loads(result), {"0": 10, "1": 9})
        self.assertEqual(json.loads(unchanged), {"0": 5, "1": 9})
        self.assertEqual(calls, [reports])
        self.assertIs(calls[0], reports)

    def test_initial_latest_snapshot_does_not_alias_connector_owned_offset(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def initialOffset(self):
                self.initial = {"0": {"cursor": 5}}
                return self.initial

            def planInputPartitions(self, start):
                return []

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

            def commit(self, end):
                self.initial["0"]["cursor"] = -1

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        response = self._driver_round_trip(
            Source({}),
            [
                (worker.INITIAL_OFFSET_FUNC_ID, None),
                (worker.COMMIT_FUNC_ID, {"previous": True}),
                (worker.LATEST_OFFSET_FUNC_ID, None),
            ],
        )
        self.assertEqual(json.loads(response.read(read_int(response))), {"0": {"cursor": 5}})
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), {"0": {"cursor": 5}})
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def _driver_request(self, data_source, plan=True):
        request = io.BytesIO()
        write_with_length(f"{sys.version_info.major}.{sys.version_info.minor}".encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        pickleSer._write_with_length(data_source, request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(1, request)
        write_int(worker.PREPARE_FOR_REAL_TIME_MODE_FUNC_ID, request)
        if plan:
            write_int(worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, request)
            write_with_length(b'{"A":17,"B":29}', request)
        return request

    def test_driver_transports_partition_embedded_starts_and_merges_opaque_offsets(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read records")

            def planInputPartitions(self, start):
                return [InputPartition({"id": key, "position": start[key]}) for key in ("B", "A")]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

            def mergeOffsets(self, reports):
                return {r["offset"]["id"]: r["offset"]["position"] for r in reports}

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = self._driver_request(Source({}))
        write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
        reports = [
            {"partition": 0, "offset": {"id": "B", "position": None}},
            {"partition": 1, "offset": {"id": "A", "position": 17}},
        ]
        write_with_length(json.dumps(reports).encode(), request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        request.seek(0)
        response = io.BytesIO()
        # The worker startup changes SparkFiles state; preserve the test process's state.
        from pyspark.core.files import SparkFiles

        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual([read_int(response), read_int(response), read_int(response)], [0, 0, 2])
        for key, position in [("B", 29), ("A", 17)]:
            self.assertEqual(
                pickleSer._read_with_length(response).value, {"id": key, "position": position}
            )
        self.assertEqual(json.loads(response.read(read_int(response))), {"B": None, "A": 17})
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_driver_rejects_unapproved_planning_pairs_before_partition_transport(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read records")

            def planInputPartitions(self, start):
                return [(InputPartition(17), 17)]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = self._driver_request(Source({}))
        request.seek(0)
        response = io.BytesIO()
        from pyspark.core.files import SparkFiles

        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                with self.assertRaises(SystemExit):
                    worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("DATA_SOURCE_TYPE_MISMATCH", message)
        self.assertIn("an InputPartition", message)

    def test_invalid_global_initial_and_merged_offsets_fail_before_success(self):
        from pyspark.core.files import SparkFiles

        for action in ("initial", "merge"):
            for invalid in (None, [], {"position": float("nan")}):
                with self.subTest(action=action, invalid=invalid):

                    class Reader(DataSourceStreamReader, SupportsRealTimeMode):
                        def read(self, partition):
                            raise AssertionError("The driver must not read records")

                        def initialOffset(self):
                            return invalid

                        def planInputPartitions(self, start):
                            return []

                        def poll(self, timeout):
                            raise AssertionError("The driver must not poll")

                        def mergeOffsets(self, offsets):
                            return invalid

                    class Source(DataSource):
                        def streamReader(self, schema):
                            return Reader()

                    request = self._driver_request(Source({}), plan=action == "merge")
                    if action == "initial":
                        write_int(worker.INITIAL_OFFSET_FUNC_ID, request)
                    else:
                        write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
                        write_with_length(b'[{"partition":0,"offset":null}]', request)
                    request.seek(0)
                    response = io.BytesIO()
                    old_root, old_path = SparkFiles._root_directory, sys.path[:]
                    try:
                        with patch.object(worker, "_WORKER_ROLE", "driver"):
                            with self.assertRaises(SystemExit):
                                worker.main(request, response)
                    finally:
                        SparkFiles._root_directory = old_root
                        sys.path[:] = old_path
                    response.seek(0)
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(read_int(response), 0)
                    if action == "merge":
                        self.assertEqual(read_int(response), 0)
                    self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
                    message = response.read(read_int(response)).decode()
                    self.assertIn(
                        "JSON" if isinstance(invalid, dict) else "DATA_SOURCE_TYPE_MISMATCH",
                        message,
                    )


if __name__ == "__main__":
    unittest.main()
