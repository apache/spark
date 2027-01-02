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

import faulthandler
import io
import json
import os
import pickle
import struct
import sys
import tempfile
import time
import unittest
from array import array
from contextlib import ExitStack, contextmanager, nullcontext
from unittest.mock import patch

from pyspark.errors import PySparkNotImplementedError, PySparkRuntimeError
from pyspark.serializers import SpecialLengths, read_int, write_int, write_long, write_with_length
from pyspark.sql.datasource import (
    DataSource,
    DataSourceReader,
    DataSourceStreamReader,
    InputPartition,
)
from pyspark.sql.pandas.serializers import ArrowStreamSerializer
from pyspark.sql.streaming.datasource import SupportsRealTimeMode
from pyspark.sql.streaming.real_time_source import _RealTimePartitionReader
from pyspark.sql.types import LongType, StructField, StructType
from pyspark.testing.utils import have_pyarrow, pyarrow_requirement_message

# Worker protocol tests import these modules in their required worker runtime context.
if have_pyarrow:
    with patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
        from pyspark.sql.streaming import python_streaming_source_runner as worker
        from pyspark.sql.streaming.python_streaming_source_runner import poll_func
        from pyspark.worker_util import pickleSer


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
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
            try:
                return next(self.results)
            except StopIteration:
                # An extra poll is a test failure, not an error from the exhausted script.
                raise AssertionError(f"unexpected poll {len(self.calls)}") from None

        def close(self):
            self.closed = True

    def test_stream_reader_read_is_optional(self):
        class BaseFirst(DataSourceStreamReader, SupportsRealTimeMode):
            def initialOffset(self):
                return {}

            def planInputPartitions(self, start):
                return []

            def poll(self, timeout):
                return iter([]), None

        class MixinFirst(SupportsRealTimeMode, DataSourceStreamReader):
            def initialOffset(self):
                return {}

            def planInputPartitions(self, start):
                return []

            def poll(self, timeout):
                return iter([]), None

        class MicroBatchOnly(DataSourceStreamReader):
            def initialOffset(self):
                return {}

            def latestOffset(self, start, limit):
                return {}

            def partitions(self, start, end):
                return [InputPartition(0)]

        for reader_class in (BaseFirst, MixinFirst):
            with self.subTest(reader_class=reader_class.__name__):
                self.assertIs(type(reader_class()).read, DataSourceStreamReader.read)
        with self.assertRaises(PySparkNotImplementedError) as context:
            MicroBatchOnly().read(InputPartition(0))
        self.assertEqual(context.exception.getCondition(), "NOT_IMPLEMENTED")
        self.assertEqual(context.exception.getMessageParameters(), {"feature": "read"})

        class MissingBatchRead(DataSourceReader):
            pass

        class MissingPoll(DataSourceStreamReader, SupportsRealTimeMode):
            def planInputPartitions(self, start):
                return []

        for incomplete, method in ((MissingBatchRead, "read"), (MissingPoll, "poll")):
            with self.subTest(incomplete=incomplete.__name__):
                with self.assertRaisesRegex(TypeError, rf"abstract method '?{method}'?"):
                    incomplete()

    def test_public_api_matches_approved_signatures_and_defaults(self):
        import inspect

        class Reader(SupportsRealTimeMode):
            def planInputPartitions(self, start):
                return [InputPartition(start)]

            def poll(self, timeout):
                return iter([]), None

        class MissingPoll(SupportsRealTimeMode):
            def planInputPartitions(self, start):
                return []

        class MissingPlanning(SupportsRealTimeMode):
            def poll(self, timeout):
                return iter([]), None

        for incomplete in (MissingPoll, MissingPlanning):
            with self.assertRaises(TypeError):
                incomplete()
        reader = Reader()
        for method, parameters in (
            ("planInputPartitions", ["start"]),
            ("open", ["partition"]),
            ("poll", ["timeout"]),
            ("close", []),
            ("mergeOffsets", ["start", "offsets"]),
        ):
            self.assertEqual(
                list(inspect.signature(getattr(SupportsRealTimeMode, method)).parameters)[1:],
                parameters,
            )
        self.assertEqual(reader.planInputPartitions(start={"0": 3})[0].value, {"0": 3})
        records, position = reader.poll(timeout=0)
        self.assertEqual(list(records), [])
        self.assertIsNone(position)
        self.assertIsNone(reader.open(partition=InputPartition("opaque")))
        self.assertIsNone(reader.close())

    def test_default_merge_applies_completed_reports_to_start_including_null(self):
        reader = self.Reader([])
        self.assertEqual(reader.mergeOffsets({}, []), {})
        self.assertEqual(
            reader.mergeOffsets({"1": 9}, [{"partition": 1, "offset": None}]), {"1": None}
        )
        self.assertEqual(
            reader.mergeOffsets({}, [{"partition": 0, "offset": {"cursor": "opaque"}}]),
            {"0": {"cursor": "opaque"}},
        )
        self.assertEqual(
            reader.mergeOffsets({"1": 9}, [{"partition": 0, "offset": 18}]), {"0": 18, "1": 9}
        )

    class Clock:
        """A fake monotonic clock that tests move forward explicitly."""

        def __init__(self, now=0.0, sleep_scale=1.0):
            self.now = now
            self.sleeps = []
            # The fraction of a requested sleep that passes, to model an early wake-up.
            self.sleep_scale = sleep_scale

        def __call__(self):
            return self.now

        def sleep(self, seconds):
            self.sleeps.append(seconds)
            self.now += seconds * self.sleep_scale

    def _patch_clock(self, clock):
        # A plain function clock keeps the real sleep; its tests never poll an empty iterator.
        sleep = getattr(clock, "sleep", time.sleep)
        return patch.multiple(
            "pyspark.sql.streaming.real_time_source.time", monotonic=clock, sleep=sleep
        )

    @staticmethod
    def _then(records, clock, now):
        """Yields the records, then moves the clock to `now`."""
        yield from records
        clock.now = now

    def _window(self, helper, clock, budget_ms):
        """Starts one window at the clock's current time, as the worker does on receipt."""
        with self._patch_clock(clock):
            return helper.window_deadline(budget_ms)

    def _poll_window(self, helper, clock, budget_ms):
        deadline = self._window(helper, clock, budget_ms)
        with self._patch_clock(clock):
            return list(helper.poll_batch(deadline))

    def test_zero_delay_admits_one_complete_poll(self):
        reader = self.Reader([(iter([(1,), (2,), (3,)]), 3)])
        helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
        rows = self._poll_window(helper, self.Clock(), 1000)
        self.assertEqual(rows, [(1,), (2,), (3,)])
        self.assertEqual(helper.offset, 3)
        self.assertTrue(helper.polled)
        self.assertEqual(reader.calls, [0.0])
        helper.close()
        self.assertTrue(reader.closed)

    def test_unconsumed_response_has_no_completed_offset(self):
        reader = self.Reader([])
        helper = _RealTimePartitionReader(reader, InputPartition(17))
        clock = self.Clock()
        deadline = self._window(helper, clock, 100)
        with self._patch_clock(clock):
            helper.poll_batch(deadline).close()
        self.assertEqual(reader.calls, [])
        self.assertIsNone(helper.offset)
        self.assertFalse(helper.polled)

    def test_short_budget_is_used_as_is_and_recalculated_before_each_poll(self):
        # P-W1: budget 3 ms under a 10 ms cap.
        clock = self.Clock()
        reader = self.Reader(
            [
                (self._then(iter([(1,)]), clock, 0.001), 1),
                (self._then(iter([(2,)]), clock, 0.003), 2),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        self.assertEqual(self._poll_window(helper, clock, 3), [(1,), (2,)])
        self.assertEqual(len(reader.calls), 2)
        self.assertAlmostEqual(reader.calls[0], 0.003, places=9)
        self.assertAlmostEqual(reader.calls[1], 0.002, places=9)
        self.assertEqual(helper.offset, 2)

    def test_budget_equal_to_and_longer_than_the_cap_uses_the_cap(self):
        # P-W2 and P-W3.
        for budget in (10, 1000):
            with self.subTest(budget=budget):
                clock = self.Clock()
                reader = self.Reader(
                    [
                        (self._then(iter([(1,)]), clock, 0.004), 1),
                        (self._then(iter([(2,)]), clock, 0.010), 2),
                    ]
                )
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                self.assertEqual(self._poll_window(helper, clock, budget), [(1,), (2,)])
                self.assertAlmostEqual(reader.calls[0], 0.01, places=9)
                self.assertAlmostEqual(reader.calls[1], 0.006, places=9)
                self.assertEqual(helper.offset, 2)

    def test_poll_just_before_the_deadline_is_admitted_and_exact_expiry_is_denied(self):
        # P-W4.
        clock = self.Clock()
        reader = self.Reader(
            [
                (self._then(iter([(1,)]), clock, 0.0095), 1),
                (self._then(iter([(2,)]), clock, 0.010), 2),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        self.assertEqual(self._poll_window(helper, clock, 1000), [(1,), (2,)])
        self.assertEqual(len(reader.calls), 2)
        self.assertAlmostEqual(reader.calls[1], 0.0005, places=9)

    def test_empty_poll_waits_for_the_rest_of_the_window_and_ends_it(self):
        # P-W5: an empty poll is not repeated inside its window.
        clock = self.Clock()
        results = [
            (self._then(iter([]), clock, (index + 1) * 0.001), index + 1) for index in range(6)
        ]
        reader = self.Reader(results)
        helper = _RealTimePartitionReader(reader, InputPartition(0), 5_000_000)
        self.assertEqual(self._poll_window(helper, clock, 1000), [])
        self.assertEqual(len(reader.calls), 1)
        self.assertAlmostEqual(reader.calls[0], 0.005, places=9)
        self.assertEqual(len(clock.sleeps), 1)
        self.assertAlmostEqual(clock.sleeps[0], 0.004, places=9)
        self.assertEqual(helper.offset, 1)

    def test_immediately_empty_source_is_polled_once_per_window(self):
        # PC-1.
        clock = self.Clock()
        reader = self.Reader([(iter([]), index) for index in range(3)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        for index in range(3):
            self.assertEqual(self._poll_window(helper, clock, 1000), [])
            self.assertEqual(helper.offset, index)
        self.assertEqual(len(reader.calls), 3)
        self.assertEqual(len(clock.sleeps), 3)
        for actual in clock.sleeps:
            self.assertAlmostEqual(actual, 0.01, places=9)

    def test_empty_poll_waits_only_for_the_unused_time(self):
        # PC-2 and PC-3: the time inside poll and its iterator counts against the window.
        for elapsed, expected in ((0.0002, [0.0098]), (0.006, [0.004]), (0.008, [0.002])) + (
            (0.010, []),
            (0.015, []),
        ):
            with self.subTest(elapsed=elapsed):
                clock = self.Clock()
                reader = self.Reader([(self._then(iter([]), clock, elapsed), 1), (iter([(2,)]), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                self.assertEqual(self._poll_window(helper, clock, 1000), [])
                self.assertEqual(len(reader.calls), 1)
                self.assertEqual(len(clock.sleeps), len(expected))
                for actual, wait in zip(clock.sleeps, expected):
                    self.assertAlmostEqual(actual, wait, places=9)
                self.assertEqual(helper.offset, 1)

    def test_non_empty_polls_never_wait(self):
        # PC-4.
        clock = self.Clock()
        reader = self.Reader(
            [
                (self._then(iter([(1,)]), clock, 0.004), 1),
                (self._then(iter([(2,)]), clock, 0.010), 2),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        self.assertEqual(self._poll_window(helper, clock, 1000), [(1,), (2,)])
        self.assertEqual(clock.sleeps, [])

    def test_empty_poll_keeps_its_offset(self):
        # PC-5.
        for offset in (7, None):
            with self.subTest(offset=offset):
                clock = self.Clock()
                reader = self.Reader([(iter([]), offset)])
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                helper.offset = "previous"
                self.assertEqual(self._poll_window(helper, clock, 1000), [])
                self.assertTrue(helper.polled)
                self.assertEqual(helper.offset, offset)

    def test_early_wake_up_still_ends_the_window(self):
        # PC-6.
        clock = self.Clock(sleep_scale=0.5)
        reader = self.Reader([(iter([]), 1), (self._then(iter([(2,)]), clock, 0.02), 2)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        self.assertEqual(self._poll_window(helper, clock, 1000), [])
        self.assertEqual(len(reader.calls), 1)
        self.assertEqual(len(clock.sleeps), 1)
        self.assertLess(clock.now, 0.01)

    def test_zero_delay_never_waits(self):
        # PC-7.
        for records in ([], [(1,)]):
            with self.subTest(records=records):
                clock = self.Clock()
                reader = self.Reader([(iter(records), 1), (iter([(2,)]), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
                self.assertEqual(self._poll_window(helper, clock, 1000), records)
                self.assertEqual(len(reader.calls), 1)
                self.assertEqual(clock.sleeps, [])

    def test_empty_poll_after_records_waits_after_delivering_them(self):
        # PC-8.
        clock = self.Clock()
        reader = self.Reader(
            [
                (self._then(iter([(1,)]), clock, 0.001), 1),
                (self._then(iter([]), clock, 0.003), 2),
                (iter([(3,)]), 3),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        deadline = self._window(helper, clock, 1000)
        with self._patch_clock(clock):
            records = helper.poll_batch(deadline)
            self.assertEqual(next(records), (1,))
            self.assertEqual(clock.sleeps, [])
            self.assertEqual(list(records), [])
        self.assertEqual(len(reader.calls), 2)
        self.assertEqual(len(clock.sleeps), 1)
        self.assertAlmostEqual(clock.sleeps[0], 0.007, places=9)
        self.assertEqual(helper.offset, 2)

    def test_failures_and_close_do_not_wait(self):
        # PC-9.
        def failing_records():
            raise ValueError("iterator failed")
            yield

        for case in ("poll", "iterator", "close"):
            with self.subTest(case=case):
                clock = self.Clock()
                if case == "poll":

                    class FailingPoll(self.Reader):
                        def poll(self, timeout):
                            raise ValueError("poll failed")

                    reader = FailingPoll([])
                    error = ValueError
                elif case == "iterator":
                    reader = self.Reader([(failing_records(), 1)])
                    error = ValueError
                else:
                    reader = self.Reader([(iter([(1,), (2,)]), 1)])
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                deadline = self._window(helper, clock, 1000)
                with self._patch_clock(clock):
                    records = helper.poll_batch(deadline)
                    if case == "close":
                        self.assertEqual(next(records), (1,))
                        records.close()
                    else:
                        with self.assertRaises(error):
                            list(records)
                self.assertEqual(clock.sleeps, [])
                self.assertFalse(helper.polled)
                self.assertIsNone(helper.offset)

    def test_first_record_close_and_throw_close_the_reader_iterator(self):
        # PC-9: at the first record the worker closes the reader's iterator itself; later
        # records are delegated by yield from, which forwards throw() to the iterator.
        for action, index in (("close", 1), ("throw", 1), ("close", 2), ("throw", 2)):
            with self.subTest(action=action, record=index):
                seen = []

                def records():
                    try:
                        yield (1,)
                        yield (2,)
                    except BaseException as e:
                        seen.append(type(e))
                        raise

                clock = self.Clock()
                reader = self.Reader([(records(), 1)])
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                deadline = self._window(helper, clock, 1000)
                error = ValueError("stop")
                with self._patch_clock(clock):
                    batch = helper.poll_batch(deadline)
                    for _ in range(index):
                        next(batch)
                    if action == "close":
                        batch.close()
                    else:
                        with self.assertRaises(ValueError) as raised:
                            batch.throw(error)
                        self.assertIs(raised.exception, error)
                forwarded = ValueError if action == "throw" and index == 2 else GeneratorExit
                self.assertEqual(seen, [forwarded])
                self.assertEqual(clock.sleeps, [])
                self.assertFalse(helper.polled)
                self.assertIsNone(helper.offset)

    def test_zero_row_arrow_batch_is_not_an_empty_poll(self):
        # PC-10.
        import pyarrow as pa

        batch = pa.RecordBatch.from_pydict({"id": pa.array([], type=pa.int64())})
        clock = self.Clock()
        reader = self.Reader([(iter([batch]), 1), (self._then(iter([]), clock, 0.010), 2)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        self.assertEqual(self._poll_window(helper, clock, 1000), [batch])
        self.assertEqual(len(reader.calls), 2)
        self.assertEqual(clock.sleeps, [])

    def test_delay_after_receipt_counts_against_the_window(self):
        # P-W6: the deadline is fixed at receipt and never rebased.
        clock = self.Clock()
        reader = self.Reader([(self._then(iter([(1,)]), clock, 0.010), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        deadline = self._window(helper, clock, 1000)
        clock.now = 0.004
        with self._patch_clock(clock):
            self.assertEqual(list(helper.poll_batch(deadline)), [(1,)])
        self.assertEqual(len(reader.calls), 1)
        self.assertAlmostEqual(reader.calls[0], 0.006, places=9)

    def test_window_expired_before_first_poll_skips_without_a_connector_call(self):
        # P-W7: each state of an earlier completion is preserved.
        for earlier in ("missing", "none", "value"):
            with self.subTest(earlier=earlier):
                clock = self.Clock()
                results = []
                if earlier != "missing":
                    position = None if earlier == "none" else {"k": 1}
                    results.append((self._then(iter([(1,)]), clock, 0.010), position))
                reader = self.Reader(results)
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                if earlier != "missing":
                    self._poll_window(helper, clock, 1000)
                    self.assertTrue(helper.polled)
                calls = list(reader.calls)
                before = helper.offset
                deadline = self._window(helper, clock, 1000)
                clock.now += 0.012
                with self._patch_clock(clock):
                    self.assertEqual(list(helper.poll_batch(deadline)), [])
                self.assertEqual(reader.calls, calls)
                self.assertFalse(helper.polled)
                self.assertEqual(helper.offset, before)

    def test_zero_cap_admits_one_immediate_poll_even_after_delay(self):
        # P-W8.
        for delay in (0.0, 0.5):
            with self.subTest(delay=delay):
                clock = self.Clock()
                reader = self.Reader([(iter([(1,)]), 1), (iter([(2,)]), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
                deadline = self._window(helper, clock, 1000)
                clock.now = delay
                with self._patch_clock(clock):
                    self.assertEqual(list(helper.poll_batch(deadline)), [(1,)])
                self.assertEqual(reader.calls, [0.0])
                self.assertTrue(helper.polled)

    def test_submillisecond_delay_is_preserved(self):
        # P-W9.
        clock = self.Clock()
        reader = self.Reader([(self._then(iter([(1,)]), clock, 0.001), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(None), 500000)
        self.assertEqual(self._poll_window(helper, clock, 1000), [(1,)])
        self.assertEqual(len(reader.calls), 1)
        self.assertAlmostEqual(reader.calls[0], 0.0005, places=9)

    def test_invalid_poll_result_fails(self):
        for result in [iter([]), ([], 1), (iter([]), 1, 2)]:
            with self.subTest(result=result):
                reader = self.Reader([result])
                helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
                with self.assertRaises(TypeError):
                    self._poll_window(helper, self.Clock(), 100)
                self.assertFalse(helper.polled)

    def test_poll_tuple_arity_error_names_callback_and_length_without_values(self):
        for length in (1, 3):
            sentinels = tuple(f"private-poll-element-{i}" for i in range(length))
            reader = self.Reader([sentinels])
            helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
            with self.subTest(length=length), self.assertRaises(worker.PySparkTypeError) as error:
                helper.poll(100)
            self.assertEqual(error.exception.getCondition(), "DATA_SOURCE_TYPE_MISMATCH")
            parameters = error.exception.getMessageParameters()
            self.assertEqual(parameters["expected"], "an (iterator, offset) tuple")
            for sentinel in sentinels:
                self.assertNotIn(
                    sentinel, str(error.exception), "Poll tuple values must stay private"
                )
                self.assertNotIn(sentinel, json.dumps(parameters))
            self.assertIn("poll()", parameters["actual"])
            self.assertIn(f"length {length}", parameters["actual"])
            self.assertFalse(helper.polled)
            self.assertIsNone(helper.offset)

    def test_poll_non_tuple_and_records_type_errors_keep_existing_parameters(self):
        for result, expected, actual in (
            (None, "an (iterator, offset) tuple", "NoneType"),
            (["private-list-element"], "an (iterator, offset) tuple", "list"),
            ((["private-record-element"], "private-offset"), "an iterator of records", "list"),
        ):
            with self.subTest(actual=actual, expected=expected):
                helper = _RealTimePartitionReader(self.Reader([result]), InputPartition(0), 0)
                with self.assertRaises(worker.PySparkTypeError) as error:
                    helper.poll(100)
                baseline = worker.PySparkTypeError(
                    errorClass="DATA_SOURCE_TYPE_MISMATCH",
                    messageParameters={"expected": expected, "actual": actual},
                )
                self.assertEqual(
                    error.exception.getMessageParameters(), baseline.getMessageParameters()
                )
                self.assertEqual(str(error.exception), str(baseline))
        records = iter([(1,)])
        helper = _RealTimePartitionReader(self.Reader([(records, 7)]), InputPartition(0), 0)
        result = helper.poll(100)
        self.assertIs(result[0], records)
        self.assertEqual(result[1], 7)

    def test_poll_schema_mismatch_names_poll_and_preserves_column_counts(self):
        reader = self.Reader([(iter([(1, 2)]), 9)])
        helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
        request, response = io.BytesIO(), io.BytesIO()
        write_long(1000, request)
        request.seek(0)
        with self.assertRaises(PySparkRuntimeError) as error:
            poll_func(
                helper,
                DataSource({}),
                StructType([StructField("id", LongType())]),
                1,
                request,
                response,
            )
        self.assertEqual(error.exception.getCondition(), "DATA_SOURCE_RETURN_SCHEMA_MISMATCH")
        parameters = error.exception.getMessageParameters()
        self.assertEqual(parameters["method"], "poll")
        self.assertEqual(parameters["expected"], "1")
        self.assertEqual(parameters["actual"], "2")
        self.assertNotIn("'read'", str(error.exception))
        self.assertIsNone(helper.offset)

    def test_cached_simple_mbm_schema_mismatch_keeps_read_label(self):
        from pyspark.errors import PySparkRuntimeError

        with self.assertRaises(PySparkRuntimeError) as error:
            worker.send_batch_func(
                iter([(1, 2)]),
                io.BytesIO(),
                StructType([StructField("id", LongType())]),
                1,
                DataSource({}),
            )
        self.assertEqual(error.exception.getCondition(), "DATA_SOURCE_RETURN_SCHEMA_MISMATCH")
        self.assertEqual(
            error.exception.getMessageParameters(),
            {"method": "read", "expected": "1", "actual": "2"},
        )

    def test_overrunning_poll_is_drained_and_ends_admissions(self):
        # P-W11.
        clock = self.Clock()
        reader = self.Reader([(self._then(iter([(1,), (2,)]), clock, 0.015), 1), (iter([(3,)]), 2)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        self.assertEqual(self._poll_window(helper, clock, 1000), [(1,), (2,)])
        self.assertEqual(len(reader.calls), 1)
        self.assertEqual(helper.offset, 1)

    def test_slow_iterator_delivers_every_row_past_the_deadline(self):
        # P-W12.
        clock = self.Clock()

        def records():
            yield (1,)
            clock.now = 0.020
            yield (2,)
            yield (3,)

        reader = self.Reader([(records(), 3), (iter([(4,)]), 4)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        self.assertEqual(self._poll_window(helper, clock, 1000), [(1,), (2,), (3,)])
        self.assertEqual(len(reader.calls), 1)
        self.assertEqual(helper.offset, 3)

    def test_later_poll_failure_keeps_the_previous_offset(self):
        # P-W15.
        for failure in ("poll", "iterator"):
            with self.subTest(failure=failure):
                clock = self.Clock()

                def failing():
                    yield (2,)
                    raise RuntimeError("later records failed")

                class Reader(self.Reader):
                    def poll(self, timeout):
                        if len(self.calls) == 1 and failure == "poll":
                            self.calls.append(timeout)
                            raise RuntimeError("later poll failed")
                        return super().poll(timeout)

                reader = Reader([(self._then(iter([(1,)]), clock, 0.001), 1), (failing(), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                helper.offset = "earlier"
                with self.assertRaises(RuntimeError):
                    self._poll_window(helper, clock, 1000)
                self.assertEqual(len(reader.calls), 2)
                self.assertEqual(helper.offset, "earlier")
                self.assertFalse(helper.polled)

    def test_closing_mid_window_stops_polling_and_keeps_the_offset(self):
        # P-W16.
        clock = self.Clock()
        reader = self.Reader([(iter([(1,)]), 1), (iter([(2,)]), 2)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        deadline = self._window(helper, clock, 1000)
        with self._patch_clock(clock):
            rows = helper.poll_batch(deadline)
            self.assertEqual(next(rows), (1,))
            rows.close()
        self.assertEqual(len(reader.calls), 1)
        self.assertIsNone(helper.offset)
        self.assertFalse(helper.polled)

    def test_later_polls_need_no_grant_and_can_complete_with_none(self):
        clock = self.Clock()
        reader = self.Reader(
            [
                (self._then(iter([(1,)]), clock, 0.007), 1),
                (self._then(iter([(2,)]), clock, 0.012), None),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(17))
        self.assertEqual(self._poll_window(helper, clock, 1000), [(1,), (2,)])
        self.assertIsNone(helper.offset)
        self.assertTrue(helper.polled)
        self.assertEqual(len(reader.calls), 2)
        self.assertAlmostEqual(reader.calls[0], 0.01, places=9)
        self.assertAlmostEqual(reader.calls[1], 0.003, places=9)

    def test_deadline_ends_admissions_for_expired_window_and_zero_delay(self):
        for delay, last_time in [(0, 0.0), (10_000_000, 0.01)]:
            with self.subTest(delay=delay):
                clock = self.Clock()
                reader = self.Reader(
                    [(self._then(iter([(1,)]), clock, last_time), 1), (iter([(2,)]), 2)]
                )
                helper = _RealTimePartitionReader(reader, InputPartition(0), delay)
                self.assertEqual(self._poll_window(helper, clock, 1000), [(1,)])
                self.assertEqual(helper.offset, 1)
                self.assertEqual(len(reader.calls), 1)

    def _request(self, budget_ms):
        request = io.BytesIO()
        write_long(budget_ms, request)
        request.seek(0)
        return request

    def _read_arrow_frames(self, response):
        chunks = []
        while True:
            frame = read_int(response)
            if frame == worker.POLL_DATA_END:
                return io.BytesIO(b"".join(chunks))
            self.assertEqual(frame, worker.POLL_DATA)
            chunks.append(response.read(read_int(response)))

    def test_window_has_no_jvm_round_trip_and_success_footer_is_unambiguous(self):
        # P-W13.
        clock = self.Clock()
        position = {"id": "A", "position": None}
        reader = self.Reader(
            [
                (self._then(iter([(1,)]), clock, 0.004), 1),
                (self._then(iter([(2,)]), clock, 0.020), position),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        request, response = self._request(1000), io.BytesIO()
        schema = StructType([StructField("id", LongType())])
        with self._patch_clock(clock):
            poll_func(helper, DataSource({}), schema, 2, request, response)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        self.assertEqual(
            [batch.to_pydict() for batch in ArrowStreamSerializer().load_stream(arrow_data)],
            [{"id": [1, 2]}],
        )
        self.assertEqual(read_int(response), worker.POLL_COMPLETED)
        self.assertEqual(json.loads(response.read(read_int(response))), position)
        self.assertEqual(response.read(), b"")
        self.assertEqual(request.read(), b"")
        self.assertEqual(len(reader.calls), 2)

    def test_expired_window_writes_the_skipped_footer(self):
        # P-W7 on the wire: no position, distinct from every success footer.
        times = iter([0.0])

        def clock():
            # Receipt at 0; the first admission check happens after the window ended.
            return next(times, 0.020)

        reader = self.Reader([])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        helper.offset = {"k": 1}
        request, response = self._request(1000), io.BytesIO()
        with self._patch_clock(clock):
            poll_func(helper, DataSource({}), StructType([]), 2, request, response)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(arrow_data.read(), b"")
        self.assertEqual(read_int(response), worker.POLL_SKIPPED)
        self.assertEqual(response.read(), b"")
        self.assertEqual(request.read(), b"")
        self.assertEqual(reader.calls, [])
        self.assertEqual(helper.offset, {"k": 1})
        self.assertFalse(helper.polled)

    def test_nonpositive_budget_fails_before_any_response(self):
        # P-W14.
        from pyspark.errors import PySparkValueError

        for budget in (0, -1):
            for delay in (0, 10_000_000):
                for earlier in (None, {"k": 1}):
                    with self.subTest(budget=budget, delay=delay, earlier=earlier):
                        reader = self.Reader([(iter([(1,)]), 1)])
                        helper = _RealTimePartitionReader(reader, InputPartition(0), delay)
                        helper.offset = earlier
                        request, response = self._request(budget), io.BytesIO()
                        with self.assertRaises(PySparkValueError) as error:
                            poll_func(helper, DataSource({}), StructType([]), 2, request, response)
                        self.assertEqual(error.exception.getCondition(), "VALUE_NOT_POSITIVE")
                        self.assertEqual(reader.calls, [])
                        self.assertEqual(response.getvalue(), b"")
                        self.assertEqual(helper.offset, earlier)

    def test_delayed_dispatch_uses_the_received_budget_from_an_unrelated_clock(self):
        # P-W10: the Python monotonic origin is unrelated to the engine clock.
        clock = self.Clock(9000.0)
        reader = self.Reader(
            [
                (self._then(iter([(1,)]), clock, 9000.001), 1),
                (self._then(iter([(2,)]), clock, 9000.002), 2),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(17))
        request, response = self._request(2), io.BytesIO()
        schema = StructType([StructField("id", LongType())])
        with self._patch_clock(clock):
            poll_func(helper, DataSource({}), schema, 2, request, response)
        self.assertEqual(request.read(), b"")
        self.assertEqual(len(reader.calls), 2)
        self.assertAlmostEqual(reader.calls[0], 0.002, places=9)
        self.assertAlmostEqual(reader.calls[1], 0.001, places=9)
        self.assertEqual(helper.offset, 2)

    def test_arrow_delivery_precedes_completion_of_later_poll(self):
        class Output(io.BytesIO):
            flushed = b""

            def flush(self):
                self.flushed = self.getvalue()

        response = Output()
        helper = None
        clock = self.Clock()

        def later_records():
            yield (2,)
            yield (3,)
            yield (4,)
            # Serialization must have written the first full batch before asking for row five.
            prefix = io.BytesIO(response.flushed)
            self.assertEqual(read_int(prefix), worker.POLL_RESULT)
            chunks = []
            while prefix.tell() < len(prefix.getvalue()):
                self.assertEqual(read_int(prefix), worker.POLL_DATA)
                chunks.append(prefix.read(read_int(prefix)))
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
            clock.now = 0.020

        reader = self.Reader([(iter([(1,)]), 1), (later_records(), None)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        request = self._request(1000)
        schema = StructType([StructField("id", LongType())])
        with self._patch_clock(clock):
            poll_func(helper, DataSource({}), schema, 4, request, response)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        batches = list(ArrowStreamSerializer().load_stream(arrow_data))
        self.assertEqual([b.num_rows for b in batches], [4, 4, 1])
        self.assertEqual(read_int(response), worker.POLL_COMPLETED)
        self.assertIsNone(json.loads(response.read(read_int(response))))
        self.assertEqual(request.read(), b"")
        self.assertEqual(len(reader.calls), 2)

    def test_arrow_batch_size_does_not_limit_polls_within_the_window(self):
        import pyarrow as pa

        for mode, batch_size in (
            ("tuple", 10000),
            # A tuple poll without rows yields no element and ends the window, so it cannot
            # precede a second poll here; see test_empty_poll_waits_for_the_rest_of_the_window.
            ("empty-native", 2),
            ("zero-column", 2),
        ):
            with self.subTest(mode=mode):
                clock = self.Clock()
                first_count = 0 if mode.startswith("empty") else batch_size + 1
                second_count = batch_size + 2
                native = mode.endswith("native")
                schema = (
                    StructType([])
                    if mode == "zero-column"
                    else StructType([StructField("id", LongType())])
                )

                def records(start, count, last=False):
                    if native:
                        yield pa.record_batch(
                            [pa.array(range(start, start + count), type=pa.int64())],
                            names=["id"],
                        )
                    else:
                        for value in range(start, start + count):
                            yield () if mode == "zero-column" else (value,)
                    if last:
                        clock.now = 0.02

                reader = self.Reader(
                    [
                        (records(0, first_count), 1),
                        (records(first_count, second_count, last=True), None),
                    ]
                )
                helper = _RealTimePartitionReader(reader, InputPartition(17))
                request, response = self._request(1000), io.BytesIO()
                # The clock moves inside the last admitted poll to verify complete consumption.
                with self._patch_clock(clock):
                    poll_func(helper, DataSource({}), schema, batch_size, request, response)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(response)
                self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                expected_count = first_count + second_count
                expected_sizes = (
                    [first_count, second_count]
                    if native
                    else (
                        [batch_size] * (expected_count // batch_size)
                        + ([expected_count % batch_size] if expected_count % batch_size else [])
                    )
                )
                self.assertEqual([batch.num_rows for batch in batches], expected_sizes)
                if mode == "zero-column":
                    self.assertTrue(all(batch.num_columns == 0 for batch in batches))
                else:
                    self.assertEqual(
                        [value for batch in batches for value in batch.column(0).to_pylist()],
                        list(range(expected_count)),
                    )
                self.assertEqual(read_int(response), worker.POLL_COMPLETED)
                self.assertIsNone(json.loads(response.read(read_int(response))))
                self.assertEqual(response.read(), b"")
                self.assertEqual(request.read(), b"")
                self.assertEqual(len(reader.calls), 2)

    def test_poll_formats_can_change_after_an_arrow_batch(self):
        import pyarrow as pa

        class Output(io.BytesIO):
            flushed = b""

            def flush(self):
                self.flushed = self.getvalue()

        def tuple_batch_sizes(count):
            return [2] * (count // 2) + ([count % 2] if count % 2 else [])

        schema = StructType([StructField("id", LongType())])
        for first_native, second_native in (
            (False, True),
            (True, False),
        ):
            # A first tuple poll without rows ends the window, so it has no second poll.
            for first_count in (0, 3) if first_native else (3,):
                with self.subTest(formats=(first_native, second_native), first=first_count):
                    response = Output()
                    second_count = 5
                    total = first_count + second_count

                    clock = self.Clock()

                    def records(start, count, native, last=False):
                        if last and (first_native or first_count >= 2):
                            prefix = io.BytesIO(response.flushed)
                            self.assertEqual(read_int(prefix), worker.POLL_RESULT)
                            chunks = []
                            while prefix.tell() < len(prefix.getvalue()):
                                self.assertEqual(read_int(prefix), worker.POLL_DATA)
                                chunks.append(prefix.read(read_int(prefix)))
                            arrow_data = io.BytesIO(b"".join(chunks))
                            self.assertEqual(
                                read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES
                            )
                            self.assertEqual(
                                read_int(arrow_data), SpecialLengths.START_ARROW_STREAM
                            )
                            first = next(ArrowStreamSerializer().load_stream(arrow_data))
                            self.assertEqual(first.num_rows, first_count if first_native else 2)
                        if native:
                            yield pa.record_batch(
                                [pa.array(range(start, start + count), type=pa.int64())],
                                names=["id"],
                            )
                        else:
                            yield from ((value,) for value in range(start, start + count))
                        if last:
                            clock.now = 2.0

                    reader = self.Reader(
                        [
                            (records(0, first_count, first_native), first_count),
                            (records(first_count, second_count, second_native, last=True), total),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(0), 1_000_000_000)
                    request = self._request(1000)
                    # Both format transitions stay inside the window; the last poll ends it.
                    with self._patch_clock(clock):
                        poll_func(helper, DataSource({}), schema, 2, request, response)
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    arrow_data = self._read_arrow_frames(response)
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
                    self.assertEqual(len(reader.calls), 2)

    def test_zero_column_formats_can_change_between_polls(self):
        import pyarrow as pa

        def records(count, native, clock=None):
            if native:
                yield pa.RecordBatch.from_arrays([pa.nulls(count)], names=["row"]).select([])
            else:
                yield from (() for _ in range(count))
            if clock is not None:
                clock.now = 0.02

        for first_native in (False, True):
            # A first tuple poll without rows ends the window, so it has no second poll.
            for first_count in (0, 3) if first_native else (3,):
                with self.subTest(first_native=first_native, first_count=first_count):
                    clock = self.Clock()
                    reader = self.Reader(
                        [
                            (records(first_count, first_native), first_count),
                            (records(5, not first_native, clock), first_count + 5),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(0))
                    request, response = self._request(1000), io.BytesIO()
                    # The second poll ends the window.
                    with self._patch_clock(clock):
                        poll_func(helper, DataSource({}), StructType([]), 2, request, response)
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    arrow_data = self._read_arrow_frames(response)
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
                request, response = self._request(1000), io.BytesIO()
                # Fixed time admits the poll with the invalid native schema.
                with self._patch_clock(self.Clock()):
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
                    self.assertEqual(read_int(response), worker.POLL_DATA)
                    response.read(read_int(response))
                self.assertFalse(helper.polled)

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

    def test_empty_tuple_poll_with_a_delay_writes_one_empty_window(self):
        # The protocol view of an empty tuple poll with a positive delay: one call, one wait for
        # the rest of the window, an empty response with the poll's offset. The next window
        # starts clean and can deliver another format.
        import pyarrow as pa

        clock = self.Clock()
        batch = pa.RecordBatch.from_pydict({"id": pa.array([5], type=pa.int64())})
        reader = self.Reader(
            [
                (self._then(iter([]), clock, 0.003), {"p": 1}),
                # The second window starts at 0.010 after the wait; this poll uses all of it.
                (self._then(iter([batch]), clock, 0.020), {"p": 2}),
            ]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        schema = StructType([StructField("id", LongType())])
        request, response = self._request(1000), io.BytesIO()
        with self._patch_clock(clock):
            poll_func(helper, DataSource({}), schema, 2, request, response)
        self.assertEqual(len(reader.calls), 1)
        self.assertEqual(len(clock.sleeps), 1)
        self.assertAlmostEqual(clock.sleeps[0], 0.007, places=9)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(arrow_data.read(), b"")
        self.assertEqual(read_int(response), worker.POLL_COMPLETED)
        self.assertEqual(json.loads(response.read(read_int(response))), {"p": 1})
        self.assertEqual(response.read(), b"")

        request, response = self._request(1000), io.BytesIO()
        with self._patch_clock(clock):
            poll_func(helper, DataSource({}), schema, 2, request, response)
        self.assertEqual(len(reader.calls), 2)
        self.assertEqual(len(clock.sleeps), 1)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        self.assertEqual(
            [b.to_pydict() for b in ArrowStreamSerializer().load_stream(arrow_data)],
            [{"id": [5]}],
        )
        self.assertEqual(read_int(response), worker.POLL_COMPLETED)
        self.assertEqual(json.loads(response.read(read_int(response))), {"p": 2})
        self.assertEqual(response.read(), b"")

    def test_empty_schema_batches_preserve_rows_and_incremental_delivery(self):
        for count, expected in [(1024, [1024]), (2049, [1024, 1024, 1])]:
            with self.subTest(count=count):
                output = io.BytesIO()
                response = io.BufferedWriter(output)

                def records():
                    for index in range(count):
                        if index == 1024:
                            prefix = io.BytesIO(output.getvalue())
                            self.assertEqual(read_int(prefix), worker.POLL_RESULT)
                            chunks = []
                            while prefix.tell() < len(prefix.getvalue()):
                                self.assertEqual(read_int(prefix), worker.POLL_DATA)
                                size = read_int(prefix)
                                chunk = prefix.read(size)
                                self.assertEqual(len(chunk), size)
                                chunks.append(chunk)
                            arrow = io.BytesIO(b"".join(chunks))
                            self.assertEqual(
                                read_int(arrow), worker.NON_EMPTY_PYARROW_RECORD_BATCHES
                            )
                            self.assertEqual(read_int(arrow), SpecialLengths.START_ARROW_STREAM)
                            first = next(ArrowStreamSerializer().load_stream(arrow))
                            self.assertEqual(first.num_rows, 1024)
                            self.assertEqual(first.num_columns, 0)
                        yield ()

                reader = self.Reader([(records(), None)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                request = io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                poll_func(helper, DataSource({}), StructType([]), 1024, request, response)
                response.flush()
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

    def test_native_batches_pass_through_until_the_window_ends(self):
        import pyarrow as pa

        def batch(count):
            return pa.record_batch([pa.array(range(count), type=pa.int32())], names=["id"])

        first_sizes = [2, 10001]
        first = [batch(count) for count in first_sizes]
        second = batch(4)
        clock = self.Clock()
        reader = self.Reader(
            [(iter(first), 1), (self._then(iter([second]), clock, 2.0), 2), (iter([]), 3)]
        )
        helper = _RealTimePartitionReader(reader, InputPartition(0), 1_000_000_000)
        actual = self._poll_window(helper, clock, 1000)
        expected = first + [second]
        self.assertEqual(len(actual), len(expected))
        for result, original in zip(actual, expected):
            self.assertIs(result, original)
        self.assertEqual(reader.calls, [1.0, 1.0])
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
                result = worker._merge_real_time_offsets(reader, reports, start)
                self.assertEqual(json.loads(result), expected)
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start), start)
        self.assertEqual(
            json.loads(
                worker._merge_real_time_offsets(reader, [{"partition": 2, "offset": 3}], b"{}")
            ),
            {"2": 3},
        )

    def test_custom_merge_and_super_helper_remain_authoritative(self):
        class Reader(self.Reader):
            def __init__(self):
                super().__init__([])
                self.reports = []

            def mergeOffsets(self, start, offsets):
                self.reports.append(offsets)
                return {"only": super().mergeOffsets(start, offsets)}

        reader = Reader()
        reports = [{"partition": 0, "offset": None}]
        start = b'{"0":5,"1":9}'
        self.assertEqual(
            json.loads(worker._merge_real_time_offsets(reader, reports, start)),
            {"only": {"0": None, "1": 9}},
        )
        self.assertEqual(reader.reports, [reports])
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start), start)
        self.assertEqual(len(reader.reports), 1)
        for custom_start, merged in [
            (b'{"shards":{"A":5,"B":9}}', {"shards": {"A": 5, "B": 9}, "0": None}),
            (b'{"0":5,"B":9}', {"0": None, "B": 9}),
        ]:
            with self.subTest(start=custom_start):
                self.assertEqual(
                    json.loads(worker._merge_real_time_offsets(reader, reports, custom_start)),
                    {"only": merged},
                )
        self.assertEqual(len(reader.reports), 3)

    def _driver_round_trip(self, data_source, commands, prepare=True):
        request = self._driver_request(data_source, plan=False, prepare=prepare)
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
        self.assertEqual(read_int(response), 0)
        if prepare:
            self.assertEqual(read_int(response), 0)
        return response

    def _partition_worker_round_trip(
        self,
        role,
        delay_ns=0,
        initialize=True,
        fail_open_ack=False,
        diagnostics=None,
        truncate_delay=False,
    ):
        from pyspark.accumulators import _accumulatorRegistry
        from pyspark.core.files import SparkFiles
        from pyspark.taskcontext import TaskContext

        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def __init__(self):
                self.calls = []
                self.closed = False
                self.events = []

            def open(self, partition):
                self.events.append("open")

            def planInputPartitions(self, start):
                return [InputPartition(start)]

            def poll(self, timeout):
                self.events.append("poll")
                self.calls.append(timeout)
                return iter([]), 1

            def close(self):
                self.events.append("close")
                self.closed = True

            def stop(self):
                self.events.append("stop")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = io.BytesIO()
        write_with_length(f"{sys.version_info.major}.{sys.version_info.minor}".encode(), request)
        if role == "executor":
            context = dict(
                stageId=0,
                partitionId=0,
                attemptNumber=0,
                taskAttemptId=0,
                cpus=1,
                resources={},
                localProperties={},
            )
            write_with_length(json.dumps(context).encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        if role == "executor":
            request.write(b"\x00")  # No broadcast decryption server.
            write_int(0, request)
        pickleSer._write_with_length(Source({}), request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(1, request)
        if truncate_delay:
            request.write(b"\x00\x00")
        else:
            if role == "executor":
                write_long(delay_ns, request)
            if initialize:
                write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
                pickleSer._write_with_length(InputPartition(0), request)
            write_int(worker.POLL_FUNC_ID, request)
            write_long(1000, request)
            write_int(worker.STOP_FUNC_ID, request)
            write_int(SpecialLengths.END_OF_STREAM, request)
        request.seek(0)
        readers, clock = [], self.Clock()

        class Response(io.BytesIO):
            def __init__(self):
                super().__init__()
                self.acks = []

            def write(self, data):
                if data == struct.pack("!i", SpecialLengths.END_OF_STREAM):
                    from pyspark.taskcontext import BarrierTaskContext

                    self.acks.append((TaskContext.get(), BarrierTaskContext._taskContext))
                    if diagnostics is not None:
                        self.events_at_ack = list(diagnostics.events)
                        if hasattr(diagnostics, "snapshot"):
                            self.diagnostic_state_at_ack = diagnostics.snapshot()
                return super().write(data)

        class OpenAckFailureResponse(Response):
            writes = 0
            events_at_error = None

            def write(self, data):
                self.writes += 1
                if self.writes == 2:
                    # Fail before the OPEN acknowledgement reaches the response stream.
                    raise OSError("injected OPEN acknowledgement write failure")
                if self.writes == 3:
                    self.events_at_error = readers[0].events[:]
                return super().write(data)

        response = OpenAckFailureResponse() if fail_open_ack else Response()
        stream_reader = worker._streamReader

        def record_reader(source, schema):
            reader = stream_reader(source, schema)
            readers.append(reader)
            if diagnostics is not None:
                if hasattr(diagnostics, "snapshot"):
                    opened = reader.open

                    def record_open(partition):
                        opened(partition)
                        diagnostics.body_state = diagnostics.snapshot()

                    reader.open = record_open
                close = reader.close

                def record_close():
                    try:
                        close()
                    finally:
                        diagnostics.events.append("close")

                # Observe the source-created reader without serializing the observer in Source.
                reader.close = record_close
            return reader

        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        old_running, old_context = SparkFiles._is_running_on_worker, TaskContext.get()
        old_accumulators = _accumulatorRegistry.copy()
        try:
            TaskContext._setTaskContext(None)
            # Observe the real source-created reader; startup and dispatch still run unchanged.
            with (
                patch.object(worker, "_WORKER_ROLE", role),
                patch.object(worker, "_streamReader", side_effect=record_reader),
                self._patch_clock(clock),
                # Substitute only diagnostic setup/failure, leaving the invocation unchanged.
                patch.object(
                    worker, "enable_faulthandler", diagnostics or worker.enable_faulthandler
                ),
            ):
                if (
                    initialize
                    and not fail_open_ack
                    and not truncate_delay
                    and role == "executor"
                    and (diagnostics is None or not diagnostics.fails)
                ):
                    worker.main(request, response)
                else:
                    with self.assertRaises(SystemExit) as error:
                        worker.main(request, response)
                    self.assertEqual(error.exception.code, -1)
        finally:
            SparkFiles._root_directory = old_root
            SparkFiles._is_running_on_worker = old_running
            TaskContext._setTaskContext(old_context)
            _accumulatorRegistry.clear()
            _accumulatorRegistry.update(old_accumulators)
            sys.path[:] = old_path
        self.assertEqual(
            len(readers), 0 if truncate_delay or (diagnostics and diagnostics.enter_failure) else 1
        )
        response.seek(0)
        return request, response, readers[0] if readers else None

    def test_partition_open_ack_failure_closes_reader(self):
        _, response, reader = self._partition_worker_round_trip("executor", fail_open_ack=True)
        self.assertEqual(
            reader.events,
            ["open", "close"],
            "OPEN acknowledgement failure must close the reader",
        )
        self.assertEqual(response.events_at_error, ["open", "close"])
        self.assertTrue(reader.closed)
        self.assertEqual(reader.calls, [])
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("injected OPEN acknowledgement write failure", message)
        self.assertEqual(response.read(), b"")

    def test_poll_before_partition_initialization_fails(self):
        _, response, reader = self._partition_worker_round_trip("executor", initialize=False)
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR", message)
        self.assertIn("Real-time partition has not been initialized", message)
        self.assertEqual(reader.calls, [])
        # No POLL_RESULT, success footer or accumulator updates follow the Python error.
        self.assertEqual(response.read(), b"")

    def test_partition_worker_executor_delay_wire_alignment(self):
        for role, delay_ns, expected_timeout in (
            ("executor", 0, 0.0),
            ("executor", 500_000, 0.0005),
        ):
            with self.subTest(role=role, delay_ns=delay_ns):
                request, response, reader = self._partition_worker_round_trip(role, delay_ns)
                self.assertEqual([read_int(response), read_int(response)], [0, 0])
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(response)
                self.assertEqual(read_int(arrow_data), worker.EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(arrow_data.read(), b"")
                self.assertEqual(read_int(response), worker.POLL_COMPLETED)
                self.assertEqual(json.loads(response.read(read_int(response))), 1)
                self.assertEqual(read_int(response), 0)  # No accumulator updates.
                self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)
                self.assertEqual(response.read(), b"")
                self.assertEqual(request.read(), b"")
                self.assertEqual(len(reader.calls), 1)
                self.assertAlmostEqual(reader.calls[0], expected_timeout, places=9)
                self.assertEqual(reader.closed, role == "executor")

    def test_partition_initializer_requires_explicit_delay_before_deserialization(self):
        reader = self.Reader([])
        with (
            patch.object(worker, "read_command") as read_command,
            patch.object(reader, "open") as opened,
        ):
            with self.assertRaises(TypeError):
                worker.initialize_real_time_partition_func(reader, io.BytesIO())
            with self.assertRaises(worker.PySparkTypeError) as error:
                worker.initialize_real_time_partition_func(reader, io.BytesIO(), None)
            self.assertEqual(error.exception.getCondition(), "DATA_SOURCE_TYPE_MISMATCH")
            self.assertEqual(
                error.exception.getMessageParameters(),
                {
                    "expected": "an explicit real-time batch delay in nanoseconds",
                    "actual": "NoneType",
                },
            )
            read_command.assert_not_called()
            opened.assert_not_called()

    def test_partition_worker_rejects_truncated_delay_before_open(self):
        _, response, reader = self._partition_worker_round_trip("executor", truncate_delay=True)
        self.assertIsNone(reader)
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        self.assertIn(
            "unpack requires a buffer of 8 bytes", response.read(read_int(response)).decode()
        )
        self.assertEqual(response.read(), b"")
        self.assertEqual(response.acks, [])

    def test_partition_worker_rejects_driver_init_before_open(self):
        with (
            patch.object(worker, "read_command", wraps=worker.read_command) as commands,
            patch.object(worker, "enable_faulthandler") as diagnostics,
        ):
            _, response, reader = self._partition_worker_round_trip("driver")
        self.assertEqual(reader.events, ["stop"], "Driver INIT must not open a partition")
        self.assertEqual(commands.call_count, 1)  # Source only; no partition deserialization.
        diagnostics.assert_not_called()
        self.assertEqual(read_int(response), 0)  # Initial worker setup, not INIT.
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR", message)
        self.assertIn("Real-time partition initialization is executor-only", message)
        self.assertEqual(response.acks, [])
        self.assertEqual(response.read(), b"")

    def test_executor_diagnostics_shared_helper_resets_files_and_periodic_state(self):
        from pathlib import Path

        from pyspark.util import _FaulthandlerHelper

        was_enabled = faulthandler.is_enabled()
        faulthandler.disable()
        try:
            for enabled in (False, True):
                for interval in (0, 3600):
                    with self.subTest(enabled=enabled, interval=interval):
                        with tempfile.TemporaryDirectory() as directory:
                            helper = _FaulthandlerHelper()
                            env = os.environ.copy()
                            env.pop("PYTHON_FAULTHANDLER_DIR", None)
                            env.pop("PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS", None)
                            if enabled:
                                env["PYTHON_FAULTHANDLER_DIR"] = directory
                            if interval:
                                env["PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS"] = str(interval)
                            path = Path(directory) / str(os.getpid())
                            with (
                                patch.dict(os.environ, env, clear=True),
                                ExitStack() as scopes,
                                # Retain contexts so explicit exit, not generator GC, owns cleanup.
                                patch.object(worker, "enable_faulthandler") as enable_scope,
                                patch.object(faulthandler, "dump_traceback_later") as register,
                                patch.object(faulthandler, "cancel_dump_traceback_later") as cancel,
                            ):

                                def retained_scope():
                                    scope = helper.enable_faulthandler()
                                    scopes.callback(scope.__exit__, None, None, None)
                                    return scope

                                enable_scope.side_effect = retained_scope
                                for invocation in range(2):
                                    self.assertIsNone(helper._log_path)
                                    self.assertIsNone(helper._log_file)
                                    self.assertFalse(
                                        helper._periodic_traceback,
                                        f"Invocation {invocation} must start with "
                                        "fresh periodic state",
                                    )
                                    with worker._executor_diagnostics(io.BytesIO()):
                                        self.assertEqual(helper._reentry_depth, 1)
                                        self.assertEqual(path.exists(), enabled)
                                        if enabled:
                                            self.assertTrue(faulthandler.is_enabled())
                                            path.write_text(f"invocation {invocation}")
                                        self.assertEqual(helper._periodic_traceback, bool(interval))
                                    self.assertEqual(helper._reentry_depth, 0)
                                    self.assertFalse(
                                        path.exists(), "Diagnostic file must be removed"
                                    )
                                    self.assertIsNone(helper._log_path)
                                    self.assertIsNone(helper._log_file)
                                    if enabled:
                                        self.assertFalse(faulthandler.is_enabled())
                                self.assertFalse(helper._periodic_traceback)
                                self.assertEqual(register.call_count, 2 if interval else 0)
                                self.assertEqual(cancel.call_count, 2 if interval else 0)
                                if interval:
                                    register.assert_called_with(interval, repeat=True)
        finally:
            if was_enabled:
                faulthandler.enable()

    def test_executor_diagnostics_nested_scope_preserves_daemon_owned_state(self):
        from pathlib import Path

        from pyspark.util import _FaulthandlerHelper

        was_enabled = faulthandler.is_enabled()
        faulthandler.disable()
        try:
            for interval in (0, 3600):
                with self.subTest(interval=interval), tempfile.TemporaryDirectory() as directory:
                    helper = _FaulthandlerHelper()
                    with (
                        patch.dict(
                            os.environ,
                            {
                                "PYTHON_FAULTHANDLER_DIR": directory,
                                "PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS": str(interval),
                            },
                        ),
                        ExitStack() as scopes,
                        # Retain real contexts so explicit exit owns the depth transition.
                        patch.object(worker, "enable_faulthandler") as enable_scope,
                        patch.object(faulthandler, "dump_traceback_later") as register,
                        patch.object(faulthandler, "cancel_dump_traceback_later") as cancel,
                    ):

                        def retained_scope():
                            scope = helper.enable_faulthandler()
                            scopes.callback(scope.__exit__, None, None, None)
                            return scope

                        enable_scope.side_effect = retained_scope
                        with helper.enable_faulthandler():
                            path = Path(helper._log_path)
                            handle = helper._log_file
                            handle.write("daemon-owned diagnostic marker")
                            handle.flush()
                            periodic = helper._periodic_traceback
                            calls = (register.call_count, cancel.call_count)
                            for _ in range(2):
                                with worker._executor_diagnostics(io.BytesIO()):
                                    self.assertEqual(helper._reentry_depth, 2)
                                    self.assertTrue(faulthandler.is_enabled())
                                self.assertEqual(
                                    helper._reentry_depth,
                                    1,
                                    "Nested RTM scope must return to daemon entry depth",
                                )
                                self.assertEqual(helper._log_path, str(path))
                                self.assertIs(helper._log_file, handle)
                                self.assertEqual(helper._periodic_traceback, periodic)
                                self.assertFalse(handle.closed)
                                self.assertEqual(path.read_text(), "daemon-owned diagnostic marker")
                                self.assertEqual((register.call_count, cancel.call_count), calls)
                        self.assertEqual(helper._reentry_depth, 0)
                        self.assertFalse(path.exists())
                        self.assertEqual(register.call_count, 1 if interval else 0)
                        self.assertEqual(cancel.call_count, 1 if interval else 0)
        finally:
            if was_enabled:
                faulthandler.enable()

    def test_executor_diagnostics_main_restores_entry_baseline_before_ack(self):
        from pyspark.util import _FaulthandlerHelper

        was_enabled = faulthandler.is_enabled()
        faulthandler.disable()
        try:
            for nested in (False, True):
                for interval in (0, 3600):
                    with self.subTest(nested=nested, interval=interval):
                        with tempfile.TemporaryDirectory() as directory:
                            helper = _FaulthandlerHelper()

                            def snapshot():
                                return (
                                    helper._reentry_depth,
                                    helper._log_path,
                                    helper._log_file,
                                    helper._periodic_traceback,
                                    faulthandler.is_enabled(),
                                )

                            @contextmanager
                            def observed_scope():
                                observed_scope.entry_state = snapshot()
                                observed_scope.events.append("enter")
                                with helper.enable_faulthandler():
                                    yield
                                observed_scope.events.append("exit")
                                observed_scope.return_state = snapshot()

                            observed_scope.events = []
                            observed_scope.snapshot = snapshot
                            observed_scope.enter_failure = False
                            observed_scope.fails = False
                            with (
                                patch.dict(
                                    os.environ,
                                    {
                                        "PYTHON_FAULTHANDLER_DIR": directory,
                                        "PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS": str(interval),
                                    },
                                ),
                                patch.object(faulthandler, "dump_traceback_later"),
                                patch.object(faulthandler, "cancel_dump_traceback_later"),
                                helper.enable_faulthandler() if nested else nullcontext(),
                            ):
                                # Observe the real RTM wrapper and real backing context at ACK.
                                _, response, reader = self._partition_worker_round_trip(
                                    "executor", diagnostics=observed_scope
                                )
                                entry = observed_scope.entry_state
                                self.assertEqual(entry[0], int(nested))
                                self.assertEqual(observed_scope.body_state[0], entry[0] + 1)
                                self.assertTrue(observed_scope.body_state[4])
                                self.assertEqual(observed_scope.return_state, entry)
                                self.assertEqual(response.diagnostic_state_at_ack, entry)
                                self.assertEqual(response.events_at_ack, ["enter", "close", "exit"])
                                self.assertEqual(response.acks, [(None, None)])
                                self.assertEqual(reader.events[-1], "close")
        finally:
            if was_enabled:
                faulthandler.enable()

    def test_executor_diagnostics_matches_ordinary_mbm_helper_baselines(self):
        from pyspark.util import _FaulthandlerHelper

        was_enabled = faulthandler.is_enabled()
        faulthandler.disable()
        try:
            for nested in (False, True):
                with self.subTest(nested=nested), tempfile.TemporaryDirectory() as directory:
                    helper = _FaulthandlerHelper()
                    with (
                        patch.dict(
                            os.environ,
                            {
                                "PYTHON_FAULTHANDLER_DIR": directory,
                                "PYTHON_TRACEBACK_DUMP_INTERVAL_SECONDS": "3600",
                            },
                        ),
                        patch.object(worker, "enable_faulthandler", helper.enable_faulthandler),
                        patch.object(faulthandler, "dump_traceback_later"),
                        patch.object(faulthandler, "cancel_dump_traceback_later"),
                        helper.enable_faulthandler() if nested else nullcontext(),
                    ):

                        def snapshot():
                            return (
                                helper._reentry_depth,
                                helper._log_path,
                                helper._periodic_traceback,
                                faulthandler.is_enabled(),
                            )

                        # This is ordinary worker.py's helper/decorator pattern, not MBM execution.
                        @helper.with_faulthandler
                        def ordinary_helper():
                            helper.start_periodic_traceback()
                            return snapshot()

                        entry = snapshot()
                        ordinary_body = ordinary_helper()
                        ordinary_return = snapshot()
                        with worker._executor_diagnostics(io.BytesIO()):
                            rtm_body = snapshot()
                        self.assertEqual(rtm_body, ordinary_body)
                        self.assertEqual(snapshot(), ordinary_return)
                        self.assertEqual(snapshot(), entry)
        finally:
            if was_enabled:
                faulthandler.enable()

    def test_executor_diagnostics_preserves_primary_and_serializes_only_new_errors(self):
        primary = SystemExit(23)
        cleanup = RuntimeError("diagnostic cleanup failed")

        class Scope:
            def __enter__(self):
                return None

            def __exit__(self, *args):
                raise cleanup

        response = io.BytesIO()
        with patch.object(worker, "enable_faulthandler", return_value=Scope()):
            try:
                with worker._executor_diagnostics(response):
                    raise primary
            except BaseException as caught:
                self.assertIs(caught, primary, "Diagnostic cleanup must preserve primary identity")
            else:
                self.fail("The primary error must propagate")
        self.assertEqual(primary.code, 23)
        self.assertIn("diagnostic cleanup failed", primary.__notes__[0])
        self.assertEqual(response.getvalue(), b"", "Primary must not be serialized twice")

    def test_executor_diagnostics_main_orders_cleanup_before_ack_and_denies_scope_failures(self):
        from pyspark.taskcontext import BarrierTaskContext, TaskContext

        for mode in ("clean", "enter", "exit"):
            with self.subTest(mode=mode):
                events = []

                @contextmanager
                def scope():
                    events.append("enter")
                    if mode == "enter":
                        raise RuntimeError("diagnostic enter failed")
                    try:
                        yield
                    finally:
                        events.append("exit")
                        if mode == "exit":
                            raise RuntimeError("diagnostic exit failed")

                scope.events = events
                scope.enter_failure = mode == "enter"
                scope.fails = mode != "clean"
                # The real dispatcher, cleanup and ACK run; only the shared context is observed.
                _, response, reader = self._partition_worker_round_trip(
                    "executor", diagnostics=scope
                )
                self.assertIsNone(TaskContext.get())
                self.assertIsNone(BarrierTaskContext._taskContext)
                if mode == "clean":
                    self.assertEqual(reader.events[-1], "close")
                    self.assertEqual(response.events_at_ack, ["enter", "close", "exit"])
                    self.assertEqual(response.acks, [(None, None)])
                else:
                    self.assertEqual(
                        response.acks, [], "Scope failure must not acknowledge success"
                    )
                    if mode == "exit":
                        self.assertEqual(reader.events[-1], "close")
                    contents = response.read()
                    self.assertEqual(contents.count(struct.pack("!i", -2)), 1)
                    self.assertIn(f"diagnostic {mode} failed".encode(), contents)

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

            def mergeOffsets(self, start, reports):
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
                self.order = start["order"]
                return [InputPartition(start["shards"][key]) for key in self.order]

            def mergeOffsets(self, start, reports):
                self.calls.append(reports)
                result = json.loads(json.dumps(start))
                for report in reports:
                    result["shards"][self.order[report["partition"]]] = report["offset"]
                if getattr(self, "retire", False):
                    result["order"] = ["C", "A"]
                    del result["shards"]["B"]
                return result

        reader = Reader([])
        initial = {"version": 2, "order": ["B", "A"], "shards": {"A": 5, "B": 9}}
        reader.planInputPartitions(initial)
        reports = [{"partition": 1, "offset": 10}]
        merged = json.loads(
            worker._merge_real_time_offsets(reader, reports, json.dumps(initial).encode())
        )
        self.assertEqual(merged["shards"], {"A": 10, "B": 9})
        self.assertEqual(reader.calls, [reports])
        next_start = {"version": 2, "order": ["A", "C", "B"], "shards": {"A": 10, "B": 9, "C": 0}}
        reader.planInputPartitions(next_start)
        next_reports = [{"partition": 1, "offset": None}]
        result = json.loads(
            worker._merge_real_time_offsets(reader, next_reports, json.dumps(next_start).encode())
        )
        self.assertEqual(result["shards"], {"A": 10, "B": 9, "C": None})
        reader.planInputPartitions(result)
        reader.retire = True
        retired_reports = [{"partition": 0, "offset": 11}]
        retired = json.loads(
            worker._merge_real_time_offsets(reader, retired_reports, json.dumps(result).encode())
        )
        self.assertEqual(retired["shards"], {"A": 11, "C": None})
        reader.planInputPartitions(retired)
        self.assertEqual(reader.order, ["C", "A"])
        reader.retire = False
        final_reports = [{"partition": 0, "offset": 12}]
        final = json.loads(
            worker._merge_real_time_offsets(reader, final_reports, json.dumps(retired).encode())
        )
        self.assertEqual(final["shards"], {"A": 11, "C": 12})
        self.assertEqual(
            retired, {"version": 2, "order": ["C", "A"], "shards": {"A": 11, "C": None}}
        )
        self.assertEqual(reader.calls, [reports, next_reports, retired_reports, final_reports])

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

    def test_default_merge_with_reports_requires_custom_merge_for_custom_start(self):
        reader = self.Reader([])
        reports = [{"partition": 0, "offset": 10}]
        for start in [
            b'{"shards":{"A":5,"B":9},"version":2}',
            b'{"0":5,"B":9}',
            b'{"01":5}',
            b'{"-1":5}',
            b'{"1.0":5}',
            b'{"1\\n":5}',
            b'{"1\\u0661":5}',
            b'{"":5}',
        ]:
            with self.subTest(start=start):
                with self.assertRaisesRegex(worker.PySparkException, r"Implement mergeOffsets\(\)"):
                    worker._merge_real_time_offsets(reader, reports, start)
                self.assertEqual(worker._merge_real_time_offsets(reader, [], start), start)
                with self.assertRaisesRegex(worker.PySparkException, r"Implement mergeOffsets\(\)"):
                    worker._merge_real_time_offsets(
                        reader, reports + [{"partition": 1, "offset": None}], start
                    )
        self.assertEqual(
            json.loads(worker._merge_real_time_offsets(reader, reports, b'{"0":5,"10":9}')),
            {"0": 10, "10": 9},
        )

    def test_driver_reports_custom_start_partial_merge_error_before_success(self):
        from pyspark.core.files import SparkFiles

        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def planInputPartitions(self, start):
                raise AssertionError("The planner must not run for an incompatible start")

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = self._driver_request(Source({}), plan=False)
        write_int(worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, request)
        write_with_length(b'{"shards":{"A":5,"B":9}}', request)
        write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
        write_with_length(b'[{"partition":0,"offset":10},{"partition":1,"offset":11}]', request)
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
        self.assertEqual([read_int(response), read_int(response)], [0, 0])
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR", message)
        self.assertIn(
            "Failed when running Python streaming data source: Implement mergeOffsets() when "
            "using a custom starting offset format. The implementation must include a "
            "partition's starting offset if none of its poll() calls complete during the "
            "trigger interval.",
            message,
        )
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
            result = worker._merge_real_time_offsets(reader, reports, b'{"0":5,"1":9}')
            unchanged = worker._merge_real_time_offsets(reader, [], b'{"0":5,"1":9}')
        finally:
            sys.setprofile(previous_profile)
        self.assertEqual(json.loads(result), {"0": 10, "1": 9})
        self.assertEqual(json.loads(unchanged), {"0": 5, "1": 9})
        self.assertEqual(calls, [reports])

    def test_driver_empty_and_partial_reports_use_the_current_plan_start(self):
        for count in (0, 2):
            for custom in (False, True):
                with self.subTest(count=count, custom=custom):

                    class Reader(DataSourceStreamReader, SupportsRealTimeMode):
                        def planInputPartitions(self, start):
                            self.calls = 0
                            return [InputPartition(i) for i in range(count)]

                        def poll(self, timeout):
                            raise AssertionError("The driver must not poll")

                    class CustomReader(Reader):
                        def mergeOffsets(self, start, reports):
                            self.calls += 1
                            if not reports or self.calls > 1:
                                raise AssertionError("Unexpected custom merge invocation")
                            result = dict(start)
                            result.update({str(r["partition"]): r["offset"] for r in reports})
                            return result

                    class Source(DataSource):
                        def streamReader(self, schema):
                            return CustomReader() if custom else Reader()

                    start = {"0": 5, "1": 9}
                    commands = [
                        (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, start),
                        (worker.MERGE_OFFSETS_FUNC_ID, []),
                        (worker.LATEST_OFFSET_FUNC_ID, None),
                    ]
                    if count:
                        commands += [
                            (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 0, "offset": None}]),
                            (worker.LATEST_OFFSET_FUNC_ID, None),
                        ]
                    response = self._driver_round_trip(Source({}), commands)
                    self.assertEqual(read_int(response), count)
                    for _ in range(count):
                        pickleSer._read_with_length(response)
                    for expected in [start, start] + ([{"0": None, "1": 9}] * 2 if count else []):
                        self.assertEqual(json.loads(response.read(read_int(response))), expected)
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_initial_offset_is_cached_before_and_after_prepare_without_rewinding_latest(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def __init__(self, empty):
                self.calls = 0
                self.initial = {} if empty else {"0": {"cursor": 42}}

            def initialOffset(self):
                self.calls += 1
                if self.calls != 1:
                    raise AssertionError("initialOffset called more than once")
                return self.initial

            def planInputPartitions(self, start):
                self.initial.clear()
                return [InputPartition(0)]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader(self.options["empty"])

        for empty in (False, True):
            for first in ("latest", "initial", "before-prepare"):
                with self.subTest(empty=empty, first=first):
                    initial = {} if empty else {"0": {"cursor": 42}}
                    commands = []
                    if first == "before-prepare":
                        commands += [(worker.INITIAL_OFFSET_FUNC_ID, None)]
                        commands += [(worker.PREPARE_FOR_REAL_TIME_MODE_FUNC_ID, None)]
                    commands += [
                        (
                            worker.LATEST_OFFSET_FUNC_ID
                            if first == "latest"
                            else worker.INITIAL_OFFSET_FUNC_ID,
                            None,
                        ),
                        (worker.INITIAL_OFFSET_FUNC_ID, None),
                        (worker.LATEST_OFFSET_FUNC_ID, None),
                        (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, {"0": 50}),
                        (worker.INITIAL_OFFSET_FUNC_ID, None),
                        (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 0, "offset": 55}]),
                        (worker.INITIAL_OFFSET_FUNC_ID, None),
                        (worker.LATEST_OFFSET_FUNC_ID, None),
                    ]
                    response = self._driver_round_trip(
                        Source({"empty": empty}), commands, prepare=first != "before-prepare"
                    )

                    def read_json():
                        return json.loads(response.read(read_int(response)))

                    if first == "before-prepare":
                        self.assertEqual(read_json(), initial)
                        self.assertEqual(read_int(response), 0)
                    for _ in range(3):
                        self.assertEqual(read_json(), initial)
                    self.assertEqual(read_int(response), 1)
                    pickleSer._read_with_length(response)
                    self.assertEqual(read_json(), initial)
                    self.assertEqual(read_json(), {"0": 55})
                    self.assertEqual(read_json(), initial)
                    self.assertEqual(read_json(), {"0": 55})
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_driver_rejects_invalid_reports_before_default_or_custom_merge(self):
        from pyspark.core.files import SparkFiles

        for custom in (False, True):
            for reports, count in [
                ([{"partition": 0, "offset": 5}] * 2, 2),
                ([{"partition": 0, "offset": 5}, {"partition": 0, "offset": 6}], 2),
                ([{"partition": -1, "offset": 5}], 2),
                ([{"partition": 2, "offset": 5}], 2),
                ([{"partition": 1, "offset": 5}], 1),
                ([{"partition": 0, "offset": 5}], 0),
            ]:
                with self.subTest(custom=custom, reports=reports, count=count):

                    class Reader(DataSourceStreamReader, SupportsRealTimeMode):
                        def planInputPartitions(self, start):
                            return [InputPartition(i) for i in range(start["0"])]

                        def poll(self, timeout):
                            raise AssertionError("The driver must not poll")

                    class CustomReader(Reader):
                        def mergeOffsets(self, start, offsets):
                            raise AssertionError("Custom merge ran before validation")

                    class Source(DataSource):
                        def streamReader(self, schema):
                            return CustomReader() if custom else Reader()

                    request = self._driver_request(Source({}), start=b'{"0":2}')
                    write_int(worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, request)
                    write_with_length(json.dumps({"0": count}).encode(), request)
                    write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
                    write_with_length(json.dumps(reports).encode(), request)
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
                    self.assertEqual([read_int(response), read_int(response)], [0, 0])
                    for expected_count in (2, count):
                        self.assertEqual(read_int(response), expected_count)
                        for _ in range(expected_count):
                            pickleSer._read_with_length(response)
                    self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
                    message = response.read(read_int(response)).decode()
                    expected = "Duplicate" if len(reports) == 2 else "Out-of-range"
                    self.assertIn(expected + " real-time partition report", message)
                    self.assertNotIn("Custom merge ran", message)
                    self.assertEqual(response.read(), b"")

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

    def test_default_merge_keeps_unreported_start_entries_without_mutating_start(self):
        start = {"0": 5, "1": 9, "8": "x"}
        merged = SupportsRealTimeMode.mergeOffsets(
            self.Reader([]), start, [{"partition": 0, "offset": None}]
        )
        self.assertEqual(merged, {"0": None, "1": 9, "8": "x"})
        self.assertEqual(start, {"0": 5, "1": 9, "8": "x"})

    class StartRecordingReader(Reader):
        def __init__(self):
            super().__init__([])
            self.starts = []

        def mergeOffsets(self, start, offsets):
            self.starts.append(start)
            return {"other": 1}

    def test_merge_receives_a_new_start_copy_on_each_call(self):
        reader = self.StartRecordingReader()
        start = b'{"v":2,"shards":{"A":{"o":5}}}'
        reports = [{"partition": 0, "offset": 6}]
        worker._merge_real_time_offsets(reader, reports, start)
        worker._merge_real_time_offsets(reader, reports, start)
        first, second = reader.starts
        self.assertEqual(first, json.loads(start))
        self.assertEqual(second, json.loads(start))
        self.assertIsNot(first, second)
        self.assertIsNot(first["shards"], second["shards"])

    def test_merge_start_mutation_does_not_reach_later_calls(self):
        class Reader(self.StartRecordingReader):
            def mergeOffsets(self, start, offsets):
                self.starts.append(json.loads(json.dumps(start)))
                start["shards"]["A"] = 99
                return {"other": 1}

        reader = Reader()
        start = b'{"v":2,"shards":{"A":{"o":5}}}'
        reports = [{"partition": 0, "offset": 6}]
        for _ in range(2):
            self.assertEqual(
                json.loads(worker._merge_real_time_offsets(reader, reports, start)),
                {"other": 1},
            )
        self.assertEqual(reader.starts, [json.loads(start)] * 2)

    def test_partial_reports_keep_unreported_start_and_null_for_default_and_custom(self):
        class CopyingReader(self.Reader):
            def mergeOffsets(self, start, offsets):
                merged = json.loads(json.dumps(start))
                merged.update({str(item["partition"]): item["offset"] for item in offsets})
                return merged

        start = b'{"0":5,"1":9,"2":7}'
        reports = [{"partition": 0, "offset": 6}, {"partition": 2, "offset": None}]
        for reader in [self.Reader([]), CopyingReader([])]:
            with self.subTest(reader=type(reader).__name__):
                self.assertEqual(
                    json.loads(worker._merge_real_time_offsets(reader, reports, start)),
                    {"0": 6, "1": 9, "2": None},
                )

    def test_driver_passes_opaque_planned_start_to_custom_merge(self):
        from pyspark.core.files import SparkFiles

        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read records")

            def planInputPartitions(self, start):
                partitions = [InputPartition(start["shards"]["A"])]
                start["shards"]["A"] = "changed by planning"
                return partitions

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class CustomReader(Reader):
            def mergeOffsets(self, start, offsets):
                return {"seen": start, "shards": {"A": offsets[0]["offset"]}}

        start = {"v": 2, "shards": {"A": {"o": 5}}}
        for reader_class in [CustomReader, Reader]:

            class Source(DataSource):
                def streamReader(self, schema):
                    return reader_class()

            request = self._driver_request(Source({}), start=json.dumps(start).encode())
            write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
            write_with_length(b'[{"partition":0,"offset":{"o":6}}]', request)
            write_int(worker.STOP_FUNC_ID, request)
            write_int(SpecialLengths.END_OF_STREAM, request)
            request.seek(0)
            response = io.BytesIO()
            old_root, old_path = SparkFiles._root_directory, sys.path[:]
            try:
                with patch.object(worker, "_WORKER_ROLE", "driver"):
                    if reader_class is Reader:
                        with self.assertRaises(SystemExit):
                            worker.main(request, response)
                    else:
                        worker.main(request, response)
            finally:
                SparkFiles._root_directory = old_root
                sys.path[:] = old_path
            response.seek(0)
            self.assertEqual([read_int(response), read_int(response)], [0, 0])
            if reader_class is Reader:
                self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
                message = response.read(read_int(response)).decode()
                self.assertIn("Implement mergeOffsets() when using a custom starting", message)
            else:
                self.assertEqual(read_int(response), 1)
                self.assertEqual(pickleSer._read_with_length(response).value, {"o": 5})
                self.assertEqual(
                    json.loads(response.read(read_int(response))),
                    {"seen": start, "shards": {"A": {"o": 6}}},
                )

    def _driver_request(self, data_source, plan=True, start=b'{"A":17,"B":29}', prepare=True):
        request = io.BytesIO()
        write_with_length(f"{sys.version_info.major}.{sys.version_info.minor}".encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        pickleSer._write_with_length(data_source, request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(1, request)
        if prepare:
            write_int(worker.PREPARE_FOR_REAL_TIME_MODE_FUNC_ID, request)
        if plan:
            write_int(worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, request)
            write_with_length(start, request)
        return request

    def test_driver_transports_partition_embedded_starts_and_merges_opaque_offsets(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read records")

            def planInputPartitions(self, start):
                return [InputPartition({"id": key, "position": start[key]}) for key in ("B", "A")]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

            def mergeOffsets(self, start, reports):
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

        request = self._driver_request(Source({}), start=b'{"0":17}')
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
                            return [InputPartition(0)]

                        def poll(self, timeout):
                            raise AssertionError("The driver must not poll")

                        def mergeOffsets(self, start, offsets):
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
                        self.assertEqual(read_int(response), 1)
                        pickleSer._read_with_length(response)
                    self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
                    message = response.read(read_int(response)).decode()
                    self.assertIn(
                        "JSON" if isinstance(invalid, dict) else "DATA_SOURCE_TYPE_MISMATCH",
                        message,
                    )

    def _exercise_reused_main(self, directory, values, failure=None):
        from decimal import Decimal
        from pathlib import Path

        from pyspark.accumulators import Accumulator, AddingAccumulatorParam, _accumulatorRegistry
        from pyspark.core.broadcast import _broadcastRegistry
        from pyspark.core.files import SparkFiles
        from pyspark.taskcontext import BarrierTaskContext, TaskContext

        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def __init__(self, source_value):
                self.source_value = source_value
                self.closed = False

            def planInputPartitions(self, start):
                return [InputPartition(start)]

            def open(self, partition):
                from pyspark.accumulators import _accumulatorRegistry
                from pyspark.core.broadcast import _broadcastRegistry

                self.partition = partition.value
                self.context = TaskContext.get()
                self.registry_before = list(_accumulatorRegistry)
                self.accumulator = Accumulator(
                    8000 + partition.value, partition.value, AddingAccumulatorParam(0)
                )
                self.spark_root = SparkFiles.getRootDirectory()
                self.broadcasts = {key: value.value for key, value in _broadcastRegistry.items()}

            def poll(self, timeout):
                return iter([]), self.partition

            def close(self):
                self.closed = True
                self.close_context = TaskContext.get()
                if failure == "close":
                    raise RuntimeError("source close failed")

        class Source(DataSource):
            def streamReader(self, schema):
                if failure == "init":
                    raise RuntimeError("source init failed")
                self.calls = getattr(self, "calls", 0) + 1
                return Reader((self.options["value"], self.calls))

        readers, acks, results = [], [], []
        stream_reader = worker._streamReader

        def record_reader(source, schema):
            reader = stream_reader(source, schema)
            readers.append(reader)
            return reader

        class Response(io.BytesIO):
            def write(self, contents):
                if contents == struct.pack("!i", SpecialLengths.END_OF_STREAM):
                    acks.append(
                        (TaskContext.get(), BarrierTaskContext._taskContext, readers[-1].closed)
                    )
                return super().write(contents)

        old_context, old_barrier = TaskContext.get(), BarrierTaskContext._taskContext
        old_root, old_running, old_path = (
            SparkFiles._root_directory,
            SparkFiles._is_running_on_worker,
            sys.path[:],
        )
        old_accumulators, old_broadcasts = _accumulatorRegistry.copy(), _broadcastRegistry.copy()
        try:
            TaskContext._setTaskContext(None)
            BarrierTaskContext._setTaskContext(None)
            stale = TaskContext(cpuAmount=Decimal("7"))
            TaskContext._setTaskContext(stale)
            BarrierTaskContext._setTaskContext(stale)
            _broadcastRegistry.clear()
            for value in values:
                request = io.BytesIO()
                version = (
                    "invalid"
                    if failure == "version"
                    else (f"{sys.version_info.major}.{sys.version_info.minor}")
                )
                write_with_length(version.encode(), request)
                payload = dict(
                    stageId=value,
                    partitionId=value,
                    attemptNumber=0,
                    taskAttemptId=value + 100,
                    cpus=1,
                    resources={"gpu": {"name": "gpu", "addresses": [str(value)]}},
                    localProperties={"invocation": str(value)},
                )
                write_with_length(json.dumps(payload).encode(), request)
                root = Path(directory) / str(value)
                root.mkdir()
                write_with_length(str(root).encode(), request)
                write_int(1, request)
                write_with_length(f"task-{value}.zip".encode(), request)
                request.write(b"\x00")
                write_int(1 if not results else 2, request)
                if results:
                    write_long(-results[-1]["value"] - 7001, request)
                broadcast = root / "broadcast"
                with broadcast.open("wb") as stream:
                    pickle.dump(value, stream)
                write_long(7000 + value, request)
                write_with_length(str(broadcast).encode(), request)
                pickleSer._write_with_length(Source({"value": str(value)}), request)
                write_with_length(
                    StructType([StructField("id", LongType())]).json().encode(), request
                )
                write_int(1, request)
                write_long(0, request)
                write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
                pickleSer._write_with_length(InputPartition(value), request)
                if failure != "eof":
                    write_int(worker.POLL_FUNC_ID, request)
                    write_long(1000, request)
                    write_int(worker.STOP_FUNC_ID, request)
                    if failure != "tail-eof":
                        write_int(
                            99 if failure == "tail" else SpecialLengths.END_OF_STREAM, request
                        )
                request.seek(0)
                response = Response()
                with (
                    patch.object(worker, "_WORKER_ROLE", "executor"),
                    patch.object(worker, "_streamReader", side_effect=record_reader),
                ):
                    if failure == "accumulator":
                        with patch.object(
                            worker,
                            "send_accumulator_updates",
                            side_effect=RuntimeError("accumulator send failed"),
                        ):
                            with self.assertRaisesRegex(RuntimeError, "accumulator send failed"):
                                worker.main(request, response)
                    elif failure == "tail-eof":
                        with self.assertRaises(EOFError):
                            worker.main(request, response)
                    elif failure:
                        with self.assertRaises(SystemExit) as raised:
                            worker.main(request, response)
                        self.assertEqual(raised.exception.code, -1)
                    else:
                        worker.main(request, response)
                self.assertIsNone(TaskContext.get())
                self.assertIsNone(BarrierTaskContext._taskContext)
                response.seek(0)
                if failure in ("version", "init"):
                    self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
                    response.read(read_int(response))
                else:
                    self.assertEqual([read_int(response), read_int(response)], [0, 0])
                    if failure != "eof":
                        self.assertEqual(read_int(response), worker.POLL_RESULT)
                        arrow_data = self._read_arrow_frames(response)
                        self.assertEqual(read_int(arrow_data), worker.EMPTY_PYARROW_RECORD_BATCHES)
                        self.assertEqual(read_int(response), worker.POLL_COMPLETED)
                        self.assertEqual(json.loads(response.read(read_int(response))), value)
                    if failure in ("eof", "close"):
                        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
                        response.read(read_int(response))
                    elif failure != "accumulator":
                        self.assertEqual(read_int(response), 1)
                        self.assertEqual(
                            pickleSer._read_with_length(response), (8000 + value, value)
                        )
                        if failure == "tail":
                            self.assertEqual(read_int(response), SpecialLengths.END_OF_DATA_SECTION)
                        elif failure is None:
                            self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)
                self.assertEqual(response.read(), b"")
                if failure:
                    self.assertEqual(acks, [])
                else:
                    reader = readers[-1]
                    self.assertIs(reader.close_context, reader.context)
                    self.assertEqual(reader.context.partitionId(), value)
                    self.assertEqual(reader.context.taskAttemptId(), value + 100)
                    self.assertEqual(reader.context.getLocalProperty("invocation"), str(value))
                    self.assertEqual(reader.context.resources()["gpu"].addresses, [str(value)])
                    self.assertIsNone(reader.context._cpuAmount)
                    self.assertEqual(reader.source_value, (str(value), 1))
                    self.assertEqual(reader.partition, value)
                    self.assertEqual(reader.registry_before, [])
                    self.assertEqual(reader.spark_root, str(root))
                    self.assertIn(str(root / f"task-{value}.zip"), sys.path)
                    self.assertEqual(reader.broadcasts, {7000 + value: value})
                    results.append({"value": value, "reader": reader})
            if not failure:
                self.assertEqual(acks, [(None, None, True)] * len(values))
                self.assertIsNot(results[0]["reader"], results[1]["reader"])
                self.assertIsNot(results[0]["reader"].context, results[1]["reader"].context)
        finally:
            TaskContext._setTaskContext(old_context)
            BarrierTaskContext._setTaskContext(old_barrier)
            SparkFiles._root_directory, SparkFiles._is_running_on_worker = old_root, old_running
            sys.path[:] = old_path
            _accumulatorRegistry.clear()
            _accumulatorRegistry.update(old_accumulators)
            _broadcastRegistry.clear()
            _broadcastRegistry.update(old_broadcasts)

    def test_executor_diagnostic_cleanup_keeps_body_failures_and_terminal_rejections(self):
        class Scope:
            exits = 0

            def __enter__(self):
                return None

            def __exit__(self, *args):
                self.exits += 1
                raise RuntimeError("secondary diagnostic cleanup failed")

        for failure in ("version", "init", "close", "accumulator", "tail", "tail-eof", "eof"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                scope = Scope()
                # Inject only the new diagnostic cleanup failure; the body and wire remain real.
                with patch.object(worker, "enable_faulthandler", return_value=scope):
                    self._exercise_reused_main(directory, [11], failure)
                self.assertEqual(scope.exits, 1)

    def test_reused_executor_main_resets_invocations_and_acknowledges_after_close(self):
        with tempfile.TemporaryDirectory() as directory:
            self._exercise_reused_main(directory, [11, 22])

    def test_reused_executor_main_resets_every_failure_exit_without_success_ack(self):
        for failure in ("version", "init", "close", "accumulator", "tail", "tail-eof", "eof"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                self._exercise_reused_main(directory, [11], failure)


if __name__ == "__main__":
    from pyspark.testing import main

    main()
