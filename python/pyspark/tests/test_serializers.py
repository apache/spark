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
import collections
import io
import math
import pickle
import subprocess
import sys
import textwrap
import unittest
from unittest.mock import MagicMock, patch

from pyspark import serializers
from pyspark.serializers import (
    AutoBatchedSerializer,
    BatchedSerializer,
    CartesianDeserializer,
    CloudPickleSerializer,
    CompressedSerializer,
    CPickleSerializer,
    FlattenedValuesSerializer,
    MarshalSerializer,
    NoOpSerializer,
    PairDeserializer,
    UTF8Deserializer,
)
from pyspark.testing.utils import (
    ByteArrayOutput,
    PySparkTestCase,
    have_numpy,
    have_scipy,
    read_int,
    write_int,
)


class SerializationTestCase(unittest.TestCase):
    def test_cloudpickle_with_packaged_python_version(self):
        script = textwrap.dedent(
            """
            import sys
            sys.version = sys.version.replace(" ", " | packaged by example | ", 1)

            from pyspark import cloudpickle

            func = cloudpickle.loads(cloudpickle.dumps(lambda x: x + 1))
            assert func(1) == 2
            """
        )
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_namedtuple(self):
        from collections import namedtuple

        from pyspark.cloudpickle import dumps, loads

        P = namedtuple("P", "x y")
        p1 = P(1, 3)
        p2 = loads(dumps(p1, 2))
        self.assertEqual(p1, p2)

        P2 = loads(dumps(P))
        p3 = P2(1, 3)
        self.assertEqual(p1, p3)

    def test_itemgetter(self):
        from operator import itemgetter

        ser = CloudPickleSerializer()
        d = range(10)
        getter = itemgetter(1)
        getter2 = ser.loads(ser.dumps(getter))
        self.assertEqual(getter(d), getter2(d))

        getter = itemgetter(0, 3)
        getter2 = ser.loads(ser.dumps(getter))
        self.assertEqual(getter(d), getter2(d))

    def test_function_module_name(self):
        ser = CloudPickleSerializer()

        def func(x):
            return x

        func2 = ser.loads(ser.dumps(func))
        self.assertEqual(func.__module__, func2.__module__)

    def test_attrgetter(self):
        from operator import attrgetter

        ser = CloudPickleSerializer()

        class C:
            def __getattr__(self, item):
                return item

        d = C()
        getter = attrgetter("a")
        getter2 = ser.loads(ser.dumps(getter))
        self.assertEqual(getter(d), getter2(d))
        getter = attrgetter("a", "b")
        getter2 = ser.loads(ser.dumps(getter))
        self.assertEqual(getter(d), getter2(d))

        d.e = C()
        getter = attrgetter("e.a")
        getter2 = ser.loads(ser.dumps(getter))
        self.assertEqual(getter(d), getter2(d))
        getter = attrgetter("e.a", "e.b")
        getter2 = ser.loads(ser.dumps(getter))
        self.assertEqual(getter(d), getter2(d))

    # Regression test for SPARK-3415
    def test_pickling_file_handles(self):
        # to be corrected with SPARK-11160
        try:
            import xmlrunner  # noqa: F401
        except ImportError:
            ser = CloudPickleSerializer()
            out1 = sys.stderr
            out2 = ser.loads(ser.dumps(out1))
            self.assertEqual(out1, out2)

    def test_func_globals(self):
        class Unpicklable:
            def __reduce__(self):
                raise RuntimeError("not picklable")

        global exit
        exit = Unpicklable()

        ser = CloudPickleSerializer()
        self.assertRaises(Exception, lambda: ser.dumps(exit))

        def foo():
            sys.exit(0)

        self.assertTrue("exit" in foo.__code__.co_names)
        ser.dumps(foo)

    def test_compressed_serializer(self):
        ser = CompressedSerializer(CPickleSerializer())
        from io import BytesIO as StringIO

        io = StringIO()
        ser.dump_stream(["abc", "123", range(5)], io)
        io.seek(0)
        self.assertEqual(["abc", "123", range(5)], list(ser.load_stream(io)))
        ser.dump_stream(range(1000), io)
        io.seek(0)
        self.assertEqual(["abc", "123", range(5)] + list(range(1000)), list(ser.load_stream(io)))
        io.close()

    def test_hash_serializer(self):
        hash(NoOpSerializer())
        hash(UTF8Deserializer())
        hash(CPickleSerializer())
        hash(MarshalSerializer())
        hash(BatchedSerializer(CPickleSerializer()))
        hash(AutoBatchedSerializer(MarshalSerializer()))
        hash(PairDeserializer(NoOpSerializer(), UTF8Deserializer()))
        hash(CartesianDeserializer(NoOpSerializer(), UTF8Deserializer()))
        hash(CompressedSerializer(CPickleSerializer()))
        hash(FlattenedValuesSerializer(CPickleSerializer()))

    def test_restricted_unpickler(self):
        ser = CloudPickleSerializer(allowed_names=[("collections", "deque")])
        q = collections.deque([1, 2, 3])
        q2 = ser.loads(ser.dumps(q))
        self.assertEqual(q, q2)

        with self.assertRaises(pickle.UnpicklingError):
            ser.loads(ser.dumps(collections.defaultdict(int)))


@unittest.skipIf(not have_scipy, "SciPy not installed")
class SciPyTests(PySparkTestCase):
    """General PySpark tests that depend on scipy"""

    def test_serialize(self):
        from scipy.special import gammaln

        x = range(1, 5)
        expected = list(map(gammaln, x))
        observed = self.sc.parallelize(x).map(gammaln).collect()
        self.assertEqual(expected, observed)


@unittest.skipIf(not have_numpy, "NumPy not installed")
class NumPyTests(PySparkTestCase):
    """General PySpark tests that depend on numpy"""

    def test_statcounter_array(self):
        import numpy as np

        x = self.sc.parallelize([np.array([1.0, 1.0]), np.array([2.0, 2.0]), np.array([3.0, 3.0])])
        s = x.stats()
        self.assertSequenceEqual([2.0, 2.0], s.mean().tolist())
        self.assertSequenceEqual([1.0, 1.0], s.min().tolist())
        self.assertSequenceEqual([3.0, 3.0], s.max().tolist())
        self.assertSequenceEqual([1.0, 1.0], s.sampleStdev().tolist())

        stats_dict = s.asDict()
        self.assertEqual(3, stats_dict["count"])
        self.assertSequenceEqual([2.0, 2.0], stats_dict["mean"].tolist())
        self.assertSequenceEqual([1.0, 1.0], stats_dict["min"].tolist())
        self.assertSequenceEqual([3.0, 3.0], stats_dict["max"].tolist())
        self.assertSequenceEqual([6.0, 6.0], stats_dict["sum"].tolist())
        self.assertSequenceEqual([1.0, 1.0], stats_dict["stdev"].tolist())
        self.assertSequenceEqual([1.0, 1.0], stats_dict["variance"].tolist())

        stats_sample_dict = s.asDict(sample=True)
        self.assertEqual(3, stats_dict["count"])
        self.assertSequenceEqual([2.0, 2.0], stats_sample_dict["mean"].tolist())
        self.assertSequenceEqual([1.0, 1.0], stats_sample_dict["min"].tolist())
        self.assertSequenceEqual([3.0, 3.0], stats_sample_dict["max"].tolist())
        self.assertSequenceEqual([6.0, 6.0], stats_sample_dict["sum"].tolist())
        self.assertSequenceEqual(
            [0.816496580927726, 0.816496580927726], stats_sample_dict["stdev"].tolist()
        )
        self.assertSequenceEqual(
            [0.6666666666666666, 0.6666666666666666], stats_sample_dict["variance"].tolist()
        )


class SerializersTest(unittest.TestCase):
    def test_framed_serializer_length_limit(self):
        ser = NoOpSerializer()
        for length in [(1 << 31) - 1, 1 << 31, (1 << 31) + 1]:
            with self.subTest(length=length):
                payload = MagicMock()
                payload.__len__.return_value = length
                stream = MagicMock()
                if length < 1 << 31:
                    ser.dump_stream([payload], stream)
                    self.assertEqual(stream.write.call_count, 2)
                    header = io.BytesIO(stream.write.call_args_list[0].args[0])
                    self.assertEqual(serializers.read_int(header), length)
                    stream.write.assert_called_with(payload)
                else:
                    with self.assertRaisesRegex(
                        ValueError, "can not serialize object larger than 2G"
                    ):
                        ser.dump_stream([payload], stream)
                    stream.write.assert_not_called()

    def test_auto_batched_serializer_splits_oversized_frame(self):
        # SPARK-49189: simulate a 2 GiB batch without allocating one.
        inner = CPickleSerializer()
        dumps = inner.dumps

        def serialize(values):
            if len(values) > 1:
                payload = MagicMock()
                payload.__len__.return_value = 1 << 31
                return payload
            return dumps(values)

        with patch.object(inner, "dumps", side_effect=serialize) as serialize_mock:
            ser = AutoBatchedSerializer(inner)
            stream = io.BytesIO()
            ser.dump_stream(iter([0, 1, 2]), stream)
            self.assertEqual(
                [call.args[0] for call in serialize_mock.call_args_list],
                [[0], [1, 2], [1], [2]],
            )
            stream.seek(0)
            self.assertEqual(list(ser.load_stream(stream)), [0, 1, 2])

    def test_auto_batched_serializer_split_chunks_and_remainder(self):
        # SPARK-49189: cover multi-record chunks, a short tail and the batch after a split.
        values = list(range(36))
        inner = CPickleSerializer()
        dumps = inner.dumps

        def serialize(batch):
            if len(batch) > 4:
                # Fake an oversized payload without allocating 2 GiB; smaller chunks are real.
                payload = MagicMock()
                payload.__len__.return_value = 1 << 31
                return payload
            return dumps(batch)

        # Intercept dumps to control which batches split and record subsequent batch sizes.
        with patch.object(inner, "dumps", side_effect=serialize) as serialize_mock:
            ser = AutoBatchedSerializer(inner, bestSize=1 << 16)
            stream = io.BytesIO()
            ser.dump_stream(values, stream)
            self.assertEqual(
                [call.args[0] for call in serialize_mock.call_args_list],
                [
                    values[0:1],
                    values[1:3],
                    values[3:7],
                    values[7:15],
                    values[7:11],
                    values[11:15],
                    values[15:19],
                    values[19:27],
                    values[19:23],
                    values[23:27],
                    values[27:31],
                    values[31:36],
                    values[31:33],
                    values[33:35],
                    values[35:36],
                ],
            )
            stream.seek(0)
            self.assertEqual(list(ser.load_stream(stream)), values)

    def test_auto_batched_serializer_reuses_split_batch_size(self):
        # SPARK-49189: the next batch should use a chunk size that already fitted.
        weights = [1] * 7 + [1 << 29] * 16
        oversized = []

        def serialize(batch):
            size = sum(weights[index] for index in batch)
            if size > (1 << 31) - 1:
                oversized.append(list(batch))
            # Report virtual sizes for all payloads instead of allocating multi-GiB data.
            payload = MagicMock()
            payload.__len__.return_value = size
            return payload

        # The mock serializer models a jump from tiny records to 512 MiB records.
        inner = MagicMock()
        inner.dumps.side_effect = serialize
        # A mock stream accepts virtual payloads and records their headers without storing data.
        stream = MagicMock()
        ser = AutoBatchedSerializer(inner, bestSize=1 << 16)
        ser.dump_stream(range(len(weights)), stream)
        self.assertEqual(oversized, [list(range(7, 15)), list(range(7, 11))])
        for call in stream.write.call_args_list[::2]:
            size = serializers.read_int(io.BytesIO(call.args[0]))
            self.assertGreater(size, 0)
            self.assertLessEqual(size, (1 << 31) - 1)

    def test_auto_batched_serializer_does_not_retry_short_split_tail(self):
        # SPARK-49189: shrink the actual oversized tail, not the nominal chunk size.
        weights = [1] * 31 + [300 << 20] * 20 + [1536 << 20] * 2
        values = list(range(len(weights)))
        inner = CPickleSerializer()
        dumps = inner.dumps

        def serialize(batch):
            size = sum(weights[index] for index in batch)
            if size > (1 << 31) - 1:
                # Fake only oversized lengths; fitting slices use real pickles for readback.
                payload = MagicMock()
                payload.__len__.return_value = size
                return payload
            return dumps(batch)

        # Intercept dumps to expose repeated slices without allocating the virtual payloads.
        with patch.object(inner, "dumps", side_effect=serialize) as serialize_mock:
            ser = AutoBatchedSerializer(inner, bestSize=1 << 16)
            stream = io.BytesIO()
            ser.dump_stream(values, stream)
            batches = [tuple(call.args[0]) for call in serialize_mock.call_args_list]
            self.assertEqual(len(batches), len(set(batches)), batches)
            stream.seek(0)
            self.assertEqual(list(ser.load_stream(stream)), values)

    def test_auto_batched_serializer_length_limit(self):
        # SPARK-49189: pin the signed 32-bit boundary, including a single large record.
        for length in [(1 << 31) - 1, 1 << 31, (1 << 31) + 1]:
            with self.subTest(length=length):
                # Fake payload lengths so the test needs no 2 GiB allocation.
                inner = MagicMock()
                payload = inner.dumps.return_value
                payload.__len__.return_value = length
                ser = AutoBatchedSerializer(inner)
                # Mock the stream to record the header and payload writes.
                stream = MagicMock()
                if length < 1 << 31:
                    ser.dump_stream([0], stream)
                    self.assertEqual(stream.write.call_count, 2)
                    header = io.BytesIO(stream.write.call_args_list[0].args[0])
                    self.assertEqual(serializers.read_int(header), length)
                    stream.write.assert_called_with(payload)
                else:
                    with self.assertRaisesRegex(ValueError, "larger than 2G"):
                        ser.dump_stream([0], stream)
                    stream.write.assert_not_called()
                inner.dumps.assert_called_once_with([0])

    def test_auto_batched_serializer_split_round_trip(self):
        # SPARK-49189: exercise repeated splits with real heterogeneous pickle payloads.
        values = [(i, "x" * (40 + i % 11 * 5)) for i in range(31)]
        values[18] = values[17]
        ser = AutoBatchedSerializer(CPickleSerializer(), bestSize=1 << 20)
        stream = io.BytesIO()
        # Lower the frame limit so small real pickles split repeatedly.
        with patch.object(AutoBatchedSerializer, "_MAX_FRAME_SIZE", 128, create=True):
            ser.dump_stream(iter(values), stream)
        stream.seek(0)
        while stream.tell() < len(stream.getvalue()):
            size = serializers.read_int(stream)
            self.assertGreater(size, 0)
            self.assertLessEqual(size, 128)
            self.assertEqual(len(stream.read(size)), size)
        stream.seek(0)
        self.assertEqual(list(ser.load_stream(stream)), values)

    def test_auto_batched_serializer_oversized_record_after_split(self):
        # SPARK-49189: never write an invalid header for an unsplittable record.
        inner = CPickleSerializer()
        dumps = inner.dumps

        def serialize(values):
            if 2 in values:
                # Report 2 GiB without allocating the bytes, even for [2] on its own.
                payload = MagicMock()
                payload.__len__.return_value = 1 << 31
                return payload
            return dumps(values)

        ser = AutoBatchedSerializer(inner)
        stream = io.BytesIO()
        # Use real serialized bytes for batches that do not contain 2.
        with patch.object(inner, "dumps", side_effect=serialize):
            with self.assertRaisesRegex(ValueError, "larger than 2G"):
                ser.dump_stream([0, 1, 2], stream)
        stream.seek(0)
        self.assertEqual(list(ser.load_stream(stream)), [0, 1])

    def test_auto_batched_serializer_normal_batches(self):
        # SPARK-49189: ordinary batches retain their existing bytes and growth behavior.
        inner = CPickleSerializer()
        values = list(range(31))
        expected = io.BytesIO()
        for start, end in [(0, 1), (1, 3), (3, 7), (7, 15), (15, 31)]:
            inner.dump_stream([values[start:end]], expected)
        stream = io.BytesIO()
        AutoBatchedSerializer(inner).dump_stream(iter(values), stream)
        self.assertEqual(stream.getvalue(), expected.getvalue())

    def test_auto_batched_serializer_empty_input(self):
        # SPARK-49189: an empty iterator does not serialize or write anything.
        inner = MagicMock()
        stream = MagicMock()
        AutoBatchedSerializer(inner).dump_stream(iter([]), stream)
        inner.dumps.assert_not_called()
        stream.write.assert_not_called()

    def test_chunked_stream(self):
        original_bytes = bytearray(range(100))
        for data_length in [1, 10, 100]:
            for buffer_length in [1, 2, 3, 5, 20, 99, 100, 101, 500]:
                dest = ByteArrayOutput()
                stream_out = serializers.ChunkedStream(dest, buffer_length)
                stream_out.write(original_bytes[:data_length])
                stream_out.close()
                num_chunks = int(math.ceil(float(data_length) / buffer_length))
                # length for each chunk, and a final -1 at the very end
                exp_size = (num_chunks + 1) * 4 + data_length
                self.assertEqual(len(dest.buffer), exp_size)
                dest_pos = 0
                data_pos = 0
                for chunk_idx in range(num_chunks):
                    chunk_length = read_int(dest.buffer[dest_pos : (dest_pos + 4)])
                    if chunk_idx == num_chunks - 1:
                        exp_length = data_length % buffer_length
                        if exp_length == 0:
                            exp_length = buffer_length
                    else:
                        exp_length = buffer_length
                    self.assertEqual(chunk_length, exp_length)
                    dest_pos += 4
                    dest_chunk = dest.buffer[dest_pos : dest_pos + chunk_length]
                    orig_chunk = original_bytes[data_pos : data_pos + chunk_length]
                    self.assertEqual(dest_chunk, orig_chunk)
                    dest_pos += chunk_length
                    data_pos += chunk_length
                # ends with a -1
                self.assertEqual(dest.buffer[-4:], write_int(-1))


if __name__ == "__main__":
    from pyspark.testing import main

    main()
