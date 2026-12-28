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
import contextlib
import io
import json
import logging
import os
import tempfile
import unittest
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Callable, Iterable, Iterator, List, Tuple, Union
from unittest import mock

from pyspark.errors import AnalysisException, PySparkNotImplementedError, PythonException
from pyspark.memory_profiler_ext import has_memory_profiler
from pyspark.sql.datasource import (
    CaseInsensitiveDict,
    ClusteredDistribution,
    DataSource,
    DataSourceArrowWriter,
    DataSourceLookupReader,
    DataSourceReader,
    DataSourceStreamWriter,
    DataSourceWriter,
    Distribution,
    EqualNullSafe,
    EqualTo,
    Filter,
    GreaterThan,
    GreaterThanOrEqual,
    In,
    InputPartition,
    IsNotNull,
    IsNull,
    LessThan,
    LessThanOrEqual,
    Not,
    NullOrdering,
    OrderedDistribution,
    SortDirection,
    SortOrder,
    StringContains,
    StringEndsWith,
    StringStartsWith,
    UnspecifiedDistribution,
    WriterCommitMessage,
)
from pyspark.sql.functions import lit, spark_partition_id
from pyspark.sql.session import SparkSession
from pyspark.sql.types import DecimalType, IntegerType, Row, StructField, StructType, VariantVal
from pyspark.testing import assertDataFrameEqual
from pyspark.testing.sqlutils import (
    SPARK_HOME,
    ReusedSQLTestCase,
)
from pyspark.testing.utils import (
    PySparkErrorTestUtils,
    eventually,
    have_pyarrow,
    pyarrow_requirement_message,
)
from pyspark.util import is_remote_only


def _binary_variant(data):
    """The JSON of a BINARY filter value, as `PythonDataSourceFilters` sends a Variant."""
    import base64

    # The primitive BINARY type (15), then the length (4 bytes) and the bytes.
    value = bytes([15 << 2]) + len(data).to_bytes(4, "little") + data
    # Version 1, and an empty dictionary.
    metadata = bytes([1, 0, 0])
    return {
        "value": base64.b64encode(value).decode("ascii"),
        "metadata": base64.b64encode(metadata).decode("ascii"),
    }


def _binary_array_variant(items):
    """The JSON of an array of BINARY values, as `PythonDataSourceFilters` sends a Variant."""
    import base64

    elements = [bytes([15 << 2]) + len(i).to_bytes(4, "little") + i for i in items]
    offsets = [0]
    for e in elements:
        offsets.append(offsets[-1] + len(e))
    # An array with 1-byte offsets, then the number of elements, the offsets and the elements.
    value = bytes([3, len(items)]) + bytes(offsets) + b"".join(elements)
    return {
        "value": base64.b64encode(value).decode("ascii"),
        "metadata": base64.b64encode(bytes([1, 0, 0])).decode("ascii"),
    }


def _binary_filters():
    return [
        {
            "name": "EqualTo",
            "columnPath": ["x"],
            "value": _binary_variant(b"ab"),
            "isNegated": False,
        },
        {
            "name": "In",
            "columnPath": ["x"],
            "value": _binary_array_variant([b"ab", b"cd"]),
            "isNegated": False,
        },
    ]


class PythonDataSourceWorkerUtilsTests(unittest.TestCase):
    def test_profiler_accumulators_are_created_only_when_profiling_is_enabled(self):
        from pyspark.accumulators import (
            INT_ACCUMULATOR_PARAM,
            SpecialAccumulatorIds,
            _accumulatorRegistry,
            _deserialize_accumulator,
        )
        from pyspark.serializers import SpecialLengths
        from pyspark.serializers import read_int as read_serialized_int

        with mock.patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
            from pyspark.sql.worker import utils as worker_utils

        self.addCleanup(_accumulatorRegistry.clear)

        def run_worker(profiler, regular_accumulator_id=None):
            infile = io.BytesIO()
            outfile = io.BytesIO()
            main_call_count = 0

            def main(_infile, _outfile):
                nonlocal main_call_count
                main_call_count += 1
                if regular_accumulator_id is not None:
                    _deserialize_accumulator(
                        regular_accumulator_id,
                        0,
                        INT_ACCUMULATOR_PARAM,
                    )

            with mock.patch.multiple(
                worker_utils,
                check_python_version=mock.DEFAULT,
                start_faulthandler_periodic_traceback=mock.DEFAULT,
                setup_memory_limits=mock.DEFAULT,
                setup_spark_files=mock.DEFAULT,
                setup_broadcasts=mock.DEFAULT,
                RunnerConf=mock.DEFAULT,
                read_int=mock.DEFAULT,
                WorkerPerfProfiler=mock.DEFAULT,
                WorkerMemoryProfiler=mock.DEFAULT,
            ) as patched:
                patched["RunnerConf"].return_value.profiler = profiler
                patched["read_int"].return_value = SpecialLengths.END_OF_STREAM
                patched["WorkerPerfProfiler"].return_value = contextlib.nullcontext()
                patched["WorkerMemoryProfiler"].return_value = contextlib.nullcontext()

                worker_utils.worker_run(main, infile, outfile)

                profiler_calls = (
                    patched["WorkerPerfProfiler"].call_count,
                    patched["WorkerMemoryProfiler"].call_count,
                )

            outfile.seek(0)
            return (
                read_serialized_int(outfile),
                set(_accumulatorRegistry),
                profiler_calls,
                main_call_count,
            )

        profiler_accumulator_ids = {
            SpecialAccumulatorIds.SQL_UDF_PROFIER,
            SpecialAccumulatorIds.SQL_UDF_PROFIER_V2,
        }
        test_cases = [
            (None, 0, set(), (0, 0)),
            ("unsupported", 0, set(), (0, 0)),
            ("perf", 2, profiler_accumulator_ids, (1, 0)),
            ("memory", 2, profiler_accumulator_ids, (0, 1)),
        ]
        for profiler, update_count, accumulator_ids, profiler_calls in test_cases:
            with self.subTest(profiler=profiler):
                self.assertEqual(
                    run_worker(profiler),
                    (update_count, accumulator_ids, profiler_calls, 1),
                )

        self.assertEqual(
            run_worker(None, regular_accumulator_id=1),
            (1, {1}, (0, 0), 1),
        )

    @unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
    def test_deserialize_binary_filter_values(self):
        with mock.patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
            from pyspark.sql.worker.data_source_pushdown_filters import deserializeFilter

        equal_to, in_filter = _binary_filters()
        # The default is `bytes`, as with spark.sql.execution.pyspark.binaryAsBytes true.
        self.assertEqual(deserializeFilter(equal_to), EqualTo(("x",), b"ab"))
        self.assertIs(type(deserializeFilter(equal_to).value), bytes)
        for value in deserializeFilter(in_filter).value:
            self.assertIs(type(value), bytes)

        # With binaryAsBytes false, they are `bytearray`, in EqualTo and in the values of In.
        self.assertEqual(
            deserializeFilter(equal_to, binary_as_bytes=False), EqualTo(("x",), bytearray(b"ab"))
        )
        self.assertIs(type(deserializeFilter(equal_to, binary_as_bytes=False).value), bytearray)
        in_values = deserializeFilter(in_filter, binary_as_bytes=False).value
        self.assertEqual(list(in_values), [bytearray(b"ab"), bytearray(b"cd")])
        for value in in_values:
            self.assertIs(type(value), bytearray)

        # Other values are not changed.
        negated = {**equal_to, "isNegated": True}
        self.assertEqual(
            deserializeFilter(negated, binary_as_bytes=False),
            Not(EqualTo(("x",), bytearray(b"ab"))),
        )

    @unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
    def test_deserialize_unsupported_filter(self):
        with mock.patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
            from pyspark.sql.worker.data_source_pushdown_filters import deserializeFilter

        with self.assertRaises(PySparkNotImplementedError) as pe:
            deserializeFilter({"name": "UnknownFilter", "columnPath": ["x"], "isNegated": False})

        self.assertEqual(pe.exception.getCondition(), "UNSUPPORTED_FILTER")
        self.assertEqual(pe.exception.getMessageParameters(), {"name": "UnknownFilter"})


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
class PythonDataSourceLookupPlanningTests(PySparkErrorTestUtils, unittest.TestCase):
    """
    Tests of the driver-side lookup planning, run without a Spark session: the lookup support of a
    class, which registration reads with `_lookup_support`, and the lookup planning of
    `plan_data_source_lookup`.
    """

    @staticmethod
    def _write_utf8(value, infile):
        from pyspark.serializers import write_with_length

        write_with_length(value.encode("utf-8"), infile)

    def _run_planner(
        self,
        reader,
        candidates,
        filters=(),
        filter_pushdown=True,
        outfile=None,
        binary_as_bytes=True,
    ):
        """
        Runs `plan_data_source_lookup` with a data source whose `lookupReader()` returns `reader`,
        and returns its reply, from the start, in `outfile` if given.
        """
        from pyspark.serializers import CloudPickleSerializer

        with mock.patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
            from pyspark.sql.worker import plan_data_source_lookup

        class LookupDataSource(DataSource):
            def lookupReader(self, schema):
                return reader

        schema = StructType().add("id", "long").add("tier", "integer")
        infile = io.BytesIO()
        CloudPickleSerializer()._write_with_length(LookupDataSource(options={}), infile)
        self._write_utf8(schema.json(), infile)
        self._write_utf8(json.dumps(list(filters)), infile)
        self._write_utf8(json.dumps(candidates), infile)
        infile.write(b"\x01" if filter_pushdown else b"\x00")
        infile.write(b"\x01" if binary_as_bytes else b"\x00")
        infile.seek(0)
        outfile = outfile if outfile is not None else io.BytesIO()
        plan_data_source_lookup._main(infile, outfile)
        outfile.seek(0)
        return outfile

    def _plan_lookup(
        self, reader, candidates, filters=(), filter_pushdown=True, binary_as_bytes=True
    ):
        """
        Runs `plan_data_source_lookup` with a data source whose `lookupReader()` returns `reader`,
        and returns the planned reader, the pushed filter indices, the selected candidate
        indices and the maximum number of parameter rows per request.
        """
        from pyspark.serializers import CloudPickleSerializer, read_int

        outfile = self._run_planner(
            reader, candidates, filters, filter_pushdown, binary_as_bytes=binary_as_bytes
        )
        # No planned reader for a selection that Spark rejects.
        length = read_int(outfile)
        planned = CloudPickleSerializer().loads(outfile.read(length)) if length else None
        pushed = [read_int(outfile) for _ in range(read_int(outfile))]
        selected = [read_int(outfile) for _ in range(read_int(outfile))]
        max_rows = read_int(outfile)
        self.assertEqual(outfile.read(), b"")
        return planned, pushed, selected, max_rows

    def _contract_violation(self, reader, candidates):
        """
        Runs `plan_data_source_lookup` with a reader that breaks the contract of the lookup API,
        and returns the subclass and the parameters of the JVM error that it reports.
        """
        from pyspark.serializers import read_int

        with mock.patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
            from pyspark.sql.worker import plan_data_source_lookup

        outfile = self._run_planner(reader, candidates)

        def read_utf8():
            return outfile.read(read_int(outfile)).decode("utf-8")

        self.assertEqual(read_int(outfile), plan_data_source_lookup.LOOKUP_CONTRACT_VIOLATION)
        subclass = read_utf8()
        parameters = dict((read_utf8(), read_utf8()) for _ in range(read_int(outfile)))
        self.assertEqual(outfile.read(), b"")
        return subclass, parameters

    @staticmethod
    def _candidate(op, column, data_type='"long"'):
        return {"op": op, "columnPath": [column], "dataType": data_type}

    class _SelectingReader(DataSourceLookupReader):
        """Records the candidates and selects them with `select`, a function of the candidates."""

        def __init__(self, select):
            self.select = select
            self.candidates = None

        def selectLookupPredicates(self, candidates):
            self.candidates = candidates
            return self.select(candidates)

        def lookup(self, parameters):
            return iter([])

    def test_lookup_support_is_found_on_the_class(self):
        class PlainDataSource(DataSource):
            @classmethod
            def name(cls):
                return "plain"

            def schema(self):
                return "id INT"

            def reader(self, schema): ...

        class HintModeDataSource(PlainDataSource):
            @classmethod
            def name(cls):
                return "hint_mode"

            def lookupReader(self, schema): ...

        class LookupOnlyDataSource(DataSource):
            @classmethod
            def name(cls):
                return "lookup_only"

            def schema(self):
                return "id INT"

            def lookupReader(self, schema): ...

        class WriteOnlyDataSource(DataSource):
            @classmethod
            def name(cls):
                return "write_only"

            def schema(self):
                return "id INT"

            def writer(self, schema, overwrite): ...

        # A subclass inherits the methods that its parent overrides.
        class InheritedHintModeDataSource(HintModeDataSource):
            @classmethod
            def name(cls):
                return "inherited_hint_mode"

        # No data source is created and name() is not called, so none of its code runs.
        class FailingDataSource(LookupOnlyDataSource):
            def __init__(self, options):
                raise AssertionError("a data source was created")

            @classmethod
            def name(cls):
                raise AssertionError("name() was called")

        from pyspark.sql.datasource import _lookup_support

        for data_source_cls, flags in [
            (PlainDataSource, (False, True)),
            (HintModeDataSource, (True, True)),
            (LookupOnlyDataSource, (True, False)),
            (WriteOnlyDataSource, (False, False)),
            (InheritedHintModeDataSource, (True, True)),
            (FailingDataSource, (True, False)),
            # Spark reports a class that is not a DataSource when it creates the data source.
            (object, (False, False)),
        ]:
            with self.subTest(data_source=data_source_cls.__name__):
                self.assertEqual(_lookup_support(data_source_cls), flags)

    def test_plan_lookup_decodes_every_candidate_shape(self):
        from pyspark.sql.datasource import LookupParameter
        from pyspark.sql.types import DateType, DecimalType, LongType, StringType

        ops = [
            ("=", EqualTo, '"long"', LongType()),
            ("<=>", EqualNullSafe, '"string"', StringType()),
            ("<", LessThan, '"date"', DateType()),
            ("<=", LessThanOrEqual, '"decimal(10,2)"', DecimalType(10, 2)),
            (">", GreaterThan, '"long"', LongType()),
            (">=", GreaterThanOrEqual, '"long"', LongType()),
        ]
        reader = self._SelectingReader(lambda candidates: list(range(len(candidates)))[::-1])
        planned, _, selected, _ = self._plan_lookup(
            reader, [self._candidate(op, "id", json_type) for op, _, json_type, _ in ops]
        )
        # The selection keeps the reader's order.
        self.assertEqual(selected, [5, 4, 3, 2, 1, 0])
        self.assertEqual(len(planned.candidates), len(ops))
        for candidate, (op, filter_cls, _, data_type) in zip(planned.candidates, ops):
            with self.subTest(op=op):
                self.assertIs(type(candidate), filter_cls)
                self.assertEqual(candidate.attribute, ("id",))
                self.assertIsInstance(candidate.value, LookupParameter)
                self.assertEqual(candidate.value.dataType, data_type)

    def test_plan_lookup_passes_the_selected_positions(self):
        # Two candidates of the same shape, as from `t.id = s.a AND t.id = s.b`, are told apart
        # by position.
        candidates = [self._candidate("=", "id"), self._candidate("=", "id")]
        for selection, expected in [
            ([1], [1]),
            ((1, 0), [1, 0]),
            (range(2), [0, 1]),
            # A duplicate selection is passed on for the JVM to reject.
            ([0, 0], [0, 0]),
            # Up to its first repeat, which the JVM reports first, as for a Scala connector.
            ([0, 0, 5], [0, 0]),
            ([1, 0, 1, 2**40], [1, 0, 1]),
            # An empty selection too.
            ([], []),
        ]:
            with self.subTest(selection=selection):
                _, _, selected, _ = self._plan_lookup(
                    self._SelectingReader(lambda _: selection), candidates
                )
                self.assertEqual(selected, expected)

        # A candidate's LookupParameter equals only itself, so `index` finds its position.
        reader = self._SelectingReader(lambda candidates: [candidates.index(candidates[1])])
        _, _, selected, _ = self._plan_lookup(reader, candidates)
        self.assertEqual(selected, [1])

        # A position that is not one of a candidate is rejected, with the JVM's error for a
        # Scala connector, also one that a Java int cannot hold.
        for position in [2, -1, 2**40]:
            with self.subTest(position=position):
                self.assertEqual(
                    self._contract_violation(
                        self._SelectingReader(lambda _: [0, position]), candidates
                    ),
                    (
                        "INVALID_SELECTED_PREDICATE_POSITION",
                        {"position": str(position), "maxPosition": "1"},
                    ),
                )
        # A position out of range before a repeat is reported first.
        self.assertEqual(
            self._contract_violation(self._SelectingReader(lambda _: [0, 5, 0]), candidates),
            ("INVALID_SELECTED_PREDICATE_POSITION", {"position": "5", "maxPosition": "1"}),
        )

    def test_plan_lookup_rejects_a_changed_list_of_candidates(self):
        from pyspark.sql.datasource import LookupParameter
        from pyspark.sql.types import LongType

        candidates = [
            self._candidate("=", "id"),
            self._candidate("=", "id"),
            self._candidate("=", "tier"),
        ]

        def changing(change, selection):
            def select(candidates):
                change(candidates)
                return selection

            return self._SelectingReader(select)

        # The positions refer to the offered order, so a reader that changes the list fails, with
        # the JVM's error for a Scala connector.
        for name, change, position in [
            ("reversed", lambda c: c.reverse(), "0"),
            ("removed", lambda c: c.pop(), "2"),
            ("cleared", lambda c: c.clear(), "0"),
            (
                "replaced",
                lambda c: c.__setitem__(1, EqualTo(("id",), LookupParameter(LongType()))),
                "1",
            ),
        ]:
            with self.subTest(change=name):
                self.assertEqual(
                    self._contract_violation(changing(change, [0]), candidates),
                    ("MODIFIED_CANDIDATES", {"position": position}),
                )

        # An equal rebuilt candidate and an appended one change no offered position, and the
        # JVM rejects an empty selection first.
        for name, change, selection in [
            ("rebuilt", lambda c: c.__setitem__(1, EqualTo(c[1].attribute, c[1].value)), [1]),
            ("appended", lambda c: c.append(EqualTo(("id",), 1)), [2]),
            ("cleared with no selection", lambda c: c.clear(), []),
        ]:
            with self.subTest(change=name):
                _, _, selected, _ = self._plan_lookup(changing(change, selection), candidates)
                self.assertEqual(selected, selection)

        # A position of an appended candidate is not one of an offered candidate.
        self.assertEqual(
            self._contract_violation(
                changing(lambda c: c.append(EqualTo(("id",), 1)), [3]), candidates
            ),
            ("INVALID_SELECTED_PREDICATE_POSITION", {"position": "3", "maxPosition": "2"}),
        )

    @unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
    def test_plan_lookup_binary_filter_values(self):
        class FilteringReader(self._SelectingReader):
            def __init__(self):
                super().__init__(lambda candidates: [0])
                self.filters = None

            def pushFilters(self, filters):
                self.filters = filters
                return []

        for binary_as_bytes, expected_type in [(True, bytes), (False, bytearray)]:
            with self.subTest(binary_as_bytes=binary_as_bytes):
                planned, _, _, _ = self._plan_lookup(
                    FilteringReader(),
                    [self._candidate("=", "id")],
                    filters=_binary_filters(),
                    binary_as_bytes=binary_as_bytes,
                )
                equal_to, in_filter = planned.filters
                self.assertIs(type(equal_to.value), expected_type)
                for value in in_filter.value:
                    self.assertIs(type(value), expected_type)

    def test_plan_lookup_pushes_filters_before_selecting_predicates(self):
        class FilteringReader(DataSourceLookupReader):
            def __init__(self):
                # The planning calls, in order. The planned reader is a copy that carries them.
                self.calls = []
                self.pushed = None

            def pushFilters(self, filters):
                self.calls.append("pushFilters")
                self.pushed = [f for f in filters if isinstance(f, IsNotNull)]
                return [f for f in filters if not isinstance(f, IsNotNull)]

            def selectLookupPredicates(self, candidates):
                self.calls.append("selectLookupPredicates")
                return [0]

            def maxParameterRowsPerRequest(self):
                self.calls.append("maxParameterRowsPerRequest")
                return 10

            def lookup(self, parameters):
                return iter([])

        filters = [
            {"name": "IsNull", "columnPath": ["tier"], "isNegated": False},
            {"name": "IsNotNull", "columnPath": ["tier"], "isNegated": False},
        ]
        planned, pushed, selected, max_rows = self._plan_lookup(
            FilteringReader(), [self._candidate("=", "id")], filters=filters
        )
        self.assertEqual(
            planned.calls, ["pushFilters", "selectLookupPredicates", "maxParameterRowsPerRequest"]
        )
        self.assertEqual(pushed, [1])
        self.assertEqual(selected, [0])
        self.assertEqual(max_rows, 10)
        # The planned reader carries the state that the planning methods set.
        self.assertEqual(planned.pushed, [IsNotNull(("tier",))])

        # pushFilters is not called when there are no filters.
        planned, pushed, _, _ = self._plan_lookup(FilteringReader(), [self._candidate("=", "id")])
        self.assertEqual(planned.calls, ["selectLookupPredicates", "maxParameterRowsPerRequest"])
        self.assertEqual(pushed, [])

    def test_plan_lookup_rejects_push_filters_when_pushdown_is_disabled(self):
        from pyspark.errors import PySparkAssertionError

        class FilteringReader(self._SelectingReader):
            def pushFilters(self, filters):
                return filters

        with self.assertRaises(PySparkAssertionError) as pe:
            self._plan_lookup(
                FilteringReader(lambda candidates: [0]),
                [self._candidate("=", "id")],
                filter_pushdown=False,
            )
        self.check_error(
            exception=pe.exception,
            errorClass="DATA_SOURCE_PUSHDOWN_DISABLED",
            messageParameters={
                "type": "FilteringReader",
                "method": "pushFilters",
                "conf": "spark.sql.python.filterPushdown.enabled",
            },
        )

        # A reader that does not override pushFilters plans with pushdown disabled. A method
        # named pushLimit is not a pushdown method of a lookup reader.
        class LimitReader(self._SelectingReader):
            def pushLimit(self, limit):
                return True

        _, pushed, selected, _ = self._plan_lookup(
            LimitReader(lambda candidates: [0]),
            [self._candidate("=", "id")],
            filter_pushdown=False,
        )
        self.assertEqual((pushed, selected), ([], [0]))

    def test_plan_lookup_leaves_a_rejected_selection_to_the_jvm(self):
        import threading

        from pyspark.serializers import read_int

        # A selection that Spark rejects, empty or with a repeated position, is passed on with
        # no planned reader: the reader is neither asked for its request size, which it may
        # derive from its selection, nor pickled, so Spark reports the selection's error.
        class UnsizedReader(self._SelectingReader):
            def selectLookupPredicates(self, candidates):
                self.lock = threading.Lock()
                return super().selectLookupPredicates(candidates)

            def maxParameterRowsPerRequest(self):
                raise AssertionError("maxParameterRowsPerRequest() was called")

        candidates = [self._candidate("=", "id"), self._candidate("=", "id")]
        for selection in ([], [1, 1]):
            with self.subTest(selection=selection):
                outfile = self._run_planner(UnsizedReader(lambda _: selection), candidates)
                self.assertEqual(read_int(outfile), 0)  # no planned reader
                self.assertEqual([read_int(outfile) for _ in range(read_int(outfile))], [])
                selected = [read_int(outfile) for _ in range(read_int(outfile))]
                self.assertEqual(selected, selection)
                self.assertEqual(read_int(outfile), 0)  # no request size
                self.assertEqual(outfile.read(), b"")

    def test_plan_lookup_fails_for_a_reader_that_cannot_be_pickled(self):
        import threading

        class LockingReader(self._SelectingReader):
            def selectLookupPredicates(self, candidates):
                self.lock = threading.Lock()
                return super().selectLookupPredicates(candidates)

        # The planned reader is pickled before anything else is written, so the reply holds
        # nothing that the JVM could misread as a plan.
        outfile = io.BytesIO()
        with self.assertRaisesRegex(Exception, "cannot pickle"):
            self._run_planner(
                LockingReader(lambda _: [0]), [self._candidate("=", "id")], outfile=outfile
            )
        self.assertEqual(outfile.getvalue(), b"")

    def test_pushdown_check_of_a_reader_class_with_both_bases(self):
        from pyspark.errors import PySparkAssertionError
        from pyspark.sql.worker.utils import (
            check_pushdown_not_disabled,
            is_reader_method_overridden,
        )

        # One reader class may serve batch reads and lookups, with its bases in either order.
        class BatchFirstReader(DataSourceReader, DataSourceLookupReader):
            def read(self, partition):
                return iter([])

            def selectLookupPredicates(self, candidates):
                return [0]

            def lookup(self, parameters):
                return iter([])

        class LookupFirstReader(DataSourceLookupReader, DataSourceReader):
            read = BatchFirstReader.read
            selectLookupPredicates = BatchFirstReader.selectLookupPredicates
            lookup = BatchFirstReader.lookup

        for reader_cls in (BatchFirstReader, LookupFirstReader):
            with self.subTest(reader=reader_cls.__name__):
                # It implements no pushdown method, so it passes the checks of both paths.
                check_pushdown_not_disabled(
                    reader_cls(), enable_filter_pushdown=False, enable_limit_pushdown=False
                )
                check_pushdown_not_disabled(reader_cls(), enable_filter_pushdown=False)
                self.assertFalse(is_reader_method_overridden(reader_cls(), "pushFilters"))
                self.assertFalse(is_reader_method_overridden(reader_cls(), "pushLimit"))

                class LimitingReader(reader_cls):
                    def pushLimit(self, limit):
                        return True

                # Its pushLimit is a batch read's method: the batch path finds it, and lookup
                # planning, which checks only pushFilters, does not.
                self.assertTrue(is_reader_method_overridden(LimitingReader(), "pushLimit"))
                with self.assertRaises(PySparkAssertionError) as pe:
                    check_pushdown_not_disabled(
                        LimitingReader(), enable_filter_pushdown=True, enable_limit_pushdown=False
                    )
                self.check_error(
                    exception=pe.exception,
                    errorClass="DATA_SOURCE_PUSHDOWN_DISABLED",
                    messageParameters={
                        "type": "LimitingReader",
                        "method": "pushLimit",
                        "conf": "spark.sql.python.limitPushdown.enabled",
                    },
                )
                check_pushdown_not_disabled(LimitingReader(), enable_filter_pushdown=False)

    def test_plan_lookup_reports_the_request_size(self):
        class SizedReader(self._SelectingReader):
            def __init__(self, max_rows):
                super().__init__(lambda candidates: [0])
                self.max_rows = max_rows

            def maxParameterRowsPerRequest(self):
                return self.max_rows

        candidates = [self._candidate("=", "id")]
        # The default is 1000, Spark's own cap.
        _, _, _, max_rows = self._plan_lookup(
            self._SelectingReader(lambda candidates: [0]), candidates
        )
        self.assertEqual(max_rows, 1000)
        # The JVM rejects a value that is not positive; a value out of the range of a Java int
        # keeps its sign.
        for value, expected in [(0, 0), (-1, -1), (2**40, 2**31 - 1), (-(2**40), -(2**31))]:
            with self.subTest(value=value):
                _, _, _, max_rows = self._plan_lookup(SizedReader(value), candidates)
                self.assertEqual(max_rows, expected)

    def test_plan_lookup_validates_what_the_reader_returns(self):
        # Each violation is reported with the subclass and the parameters of the JVM's error
        # DATA_SOURCE_INVALID_EXTERNAL_LOOKUP, which it raises for a Scala connector.
        candidates = [self._candidate("=", "id")]

        self.assertEqual(
            self._contract_violation(object(), candidates),
            (
                "INVALID_RESULT_TYPE",
                {
                    "method": "DataSource.lookupReader()",
                    "type": "object",
                    "expected": "DataSourceLookupReader",
                },
            ),
        )
        self.assertEqual(
            self._contract_violation(None, candidates),
            ("NULL_RESULT", {"method": "DataSource.lookupReader()"}),
        )

        method = "DataSourceLookupReader.selectLookupPredicates()"

        def result_error(tpe):
            return (
                "INVALID_RESULT_TYPE",
                {"method": method, "type": tpe, "expected": "Sequence[int]"},
            )

        def element_error(tpe, element_type):
            return (
                "INVALID_RESULT_ELEMENT_TYPE",
                {
                    "method": method,
                    "type": tpe,
                    "elementType": element_type,
                    "expected": "Sequence[int]",
                },
            )

        for selection, expected in [
            (None, ("NULL_RESULT", {"method": method})),
            (iter([]), result_error("list_iterator")),
            ({0}, result_error("set")),
            (0, result_error("int")),
            # A string is a sequence, of strings.
            ("0", element_error("str", "str")),
            # A bool is an int in Python, but not a position.
            ([True], element_error("list", "bool")),
            # Only the first element of a wrong type is reported.
            ([0, None, 1.0], element_error("list", "NoneType")),
            ((0.0,), element_error("tuple", "float")),
            ([EqualTo(("id",), 1)], element_error("list", "EqualTo")),
        ]:
            with self.subTest(selection=selection):
                self.assertEqual(
                    self._contract_violation(
                        self._SelectingReader(lambda _: selection), candidates
                    ),
                    expected,
                )

        class SizedReader(self._SelectingReader):
            def __init__(self, max_rows):
                super().__init__(lambda candidates: [0])
                self.max_rows = max_rows

            def maxParameterRowsPerRequest(self):
                return self.max_rows

        method = "DataSourceLookupReader.maxParameterRowsPerRequest()"
        for value in [True, "5", 5.0]:
            with self.subTest(value=value):
                self.assertEqual(
                    self._contract_violation(SizedReader(value), candidates),
                    (
                        "INVALID_RESULT_TYPE",
                        {"method": method, "type": type(value).__name__, "expected": "int"},
                    ),
                )
        self.assertEqual(
            self._contract_violation(SizedReader(None), candidates),
            ("NULL_RESULT", {"method": method}),
        )


@unittest.skipIf(not have_pyarrow, pyarrow_requirement_message)
class BasePythonDataSourceTestsMixin:
    spark: SparkSession

    def test_basic_data_source_class(self):
        class MyDataSource(DataSource): ...

        options = dict(a=1, b=2)
        ds = MyDataSource(options=options)
        self.assertEqual(ds.options, options)
        self.assertEqual(ds.name(), "MyDataSource")
        with self.assertRaises(NotImplementedError):
            ds.schema()
        with self.assertRaises(NotImplementedError):
            ds.reader(None)
        with self.assertRaises(NotImplementedError):
            ds.writer(None, None)

    def test_basic_data_source_reader_class(self):
        class MyDataSourceReader(DataSourceReader):
            def read(self, partition):
                yield (None,)

        reader = MyDataSourceReader()
        self.assertEqual(list(reader.read(None)), [(None,)])

    def test_data_source_register(self):
        class TestReader(DataSourceReader):
            def read(self, partition):
                yield (
                    0,
                    1,
                    VariantVal.parseJson('{"c":1}'),
                    {"v": VariantVal.parseJson('{"d":2}')},
                    [VariantVal.parseJson('{"e":3}')],
                    {"v1": VariantVal.parseJson('{"f":4}'), "v2": VariantVal.parseJson('{"g":5}')},
                )

        class TestDataSource(DataSource):
            def schema(self):
                return (
                    "a INT, b INT, c VARIANT, d STRUCT<v VARIANT>, e ARRAY<VARIANT>,"
                    "f MAP<STRING, VARIANT>"
                )

            def reader(self, schema):
                return TestReader()

        self.spark.dataSource.register(TestDataSource)
        df = self.spark.read.format("TestDataSource").load()
        assertDataFrameEqual(
            df.selectExpr(
                "a", "b", "to_json(c) c", "to_json(d.v) d", "to_json(e[0]) e", "to_json(f['v2']) f"
            ),
            [Row(a=0, b=1, c='{"c":1}', d='{"d":2}', e='{"e":3}', f='{"g":5}')],
        )

        class MyDataSource(TestDataSource):
            @classmethod
            def name(cls):
                return "TestDataSource"

            def schema(self):
                return (
                    "c INT, d INT, e VARIANT, f STRUCT<v VARIANT>, g ARRAY<VARIANT>,"
                    "h MAP<STRING, VARIANT>"
                )

        # Should be able to register the data source with the same name.
        self.spark.dataSource.register(MyDataSource)

        df = self.spark.read.format("TestDataSource").load()
        assertDataFrameEqual(
            df.selectExpr(
                "c", "d", "to_json(e) e", "to_json(f.v) f", "to_json(g[0]) g", "to_json(h['v2']) h"
            ),
            [Row(c=0, d=1, e='{"c":1}', f='{"d":2}', g='{"e":3}', h='{"g":5}')],
        )

    def register_data_source(
        self,
        read_func: Callable,
        partition_func: Callable = None,
        output: Union[str, StructType] = "i int, j int",
        name: str = "test",
    ):
        class TestDataSourceReader(DataSourceReader):
            def __init__(self, schema):
                self.schema = schema

            def partitions(self):
                if partition_func is not None:
                    return partition_func()
                else:
                    return [InputPartition(None)]

            def read(self, partition):
                return read_func(self.schema, partition)

        class TestDataSource(DataSource):
            @classmethod
            def name(cls):
                return name

            def schema(self):
                return output

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader(schema)

        self.spark.dataSource.register(TestDataSource)

    def test_data_source_read_output_tuple(self):
        self.register_data_source(read_func=lambda schema, partition: iter([(0, 1)]))
        df = self.spark.read.format("test").load()
        assertDataFrameEqual(df, [Row(0, 1)])

    def test_data_source_read_output_list(self):
        self.register_data_source(read_func=lambda schema, partition: iter([[0, 1]]))
        df = self.spark.read.format("test").load()
        assertDataFrameEqual(df, [Row(0, 1)])

    def test_data_source_read_output_row(self):
        self.register_data_source(read_func=lambda schema, partition: iter([Row(0, 1)]))
        df = self.spark.read.format("test").load()
        assertDataFrameEqual(df, [Row(0, 1)])

    def test_data_source_read_output_named_row(self):
        self.register_data_source(
            read_func=lambda schema, partition: iter([Row(j=1, i=0), Row(i=1, j=2)])
        )
        df = self.spark.read.format("test").load()
        assertDataFrameEqual(df, [Row(0, 1), Row(1, 2)])

    def test_data_source_read_output_named_row_with_wrong_schema(self):
        self.register_data_source(
            read_func=lambda schema, partition: iter([Row(i=1, j=2), Row(j=3, k=4)])
        )
        with self.assertRaisesRegex(
            PythonException,
            r"\[DATA_SOURCE_RETURN_SCHEMA_MISMATCH\] Return schema mismatch in the result",
        ):
            self.spark.read.format("test").load().show()

    def test_data_source_read_output_none(self):
        self.register_data_source(read_func=lambda schema, partition: None)
        df = self.spark.read.format("test").load()
        with self.assertRaisesRegex(PythonException, "DATA_SOURCE_INVALID_RETURN_TYPE"):
            assertDataFrameEqual(df, [])

    def test_data_source_read_output_empty_iter(self):
        self.register_data_source(read_func=lambda schema, partition: iter([]))
        df = self.spark.read.format("test").load()
        assertDataFrameEqual(df, [])

    def test_data_source_read_cast_output_schema(self):
        self.register_data_source(
            read_func=lambda schema, partition: iter([(0, 1)]), output="i long, j string"
        )
        df = self.spark.read.format("test").load()
        assertDataFrameEqual(df, [Row(i=0, j="1")])

    def test_data_source_read_output_with_partition(self):
        def partition_func():
            return [InputPartition(0), InputPartition(1)]

        def read_func(schema, partition):
            if partition.value == 0:
                return iter([])
            elif partition.value == 1:
                yield (0, 1)

        self.register_data_source(read_func=read_func, partition_func=partition_func)
        df = self.spark.read.format("test").load()
        assertDataFrameEqual(df, [Row(0, 1)])

    def test_data_source_read_output_with_schema_mismatch(self):
        self.register_data_source(read_func=lambda schema, partition: iter([(0, 1)]))
        df = self.spark.read.format("test").schema("i int").load()
        with self.assertRaisesRegex(PythonException, "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"):
            df.collect()
        self.register_data_source(
            read_func=lambda schema, partition: iter([(0, 1)]), output="i int, j int, k int"
        )
        with self.assertRaisesRegex(PythonException, "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"):
            df.collect()

    def test_read_with_invalid_return_row_type(self):
        self.register_data_source(read_func=lambda schema, partition: iter([1]))
        df = self.spark.read.format("test").load()
        with self.assertRaisesRegex(PythonException, "DATA_SOURCE_INVALID_RETURN_TYPE"):
            df.collect()

    def test_in_memory_data_source(self):
        class InMemDataSourceReader(DataSourceReader):
            DEFAULT_NUM_PARTITIONS: int = 3

            def __init__(self, options):
                self.options = options

            def partitions(self):
                if "num_partitions" in self.options:
                    num_partitions = int(self.options["num_partitions"])
                else:
                    num_partitions = self.DEFAULT_NUM_PARTITIONS
                return [InputPartition(i) for i in range(num_partitions)]

            def read(self, partition):
                yield partition.value, str(partition.value)

        class InMemoryDataSource(DataSource):
            @classmethod
            def name(cls):
                return "memory"

            def schema(self):
                return "x INT, y STRING"

            def reader(self, schema) -> "DataSourceReader":
                return InMemDataSourceReader(self.options)

        self.spark.dataSource.register(InMemoryDataSource)
        df = self.spark.read.format("memory").load()
        self.assertEqual(df.select(spark_partition_id()).distinct().count(), 3)
        assertDataFrameEqual(df, [Row(x=0, y="0"), Row(x=1, y="1"), Row(x=2, y="2")])

        df = self.spark.read.format("memory").option("num_partitions", 2).load()
        assertDataFrameEqual(df, [Row(x=0, y="0"), Row(x=1, y="1")])
        self.assertEqual(df.select(spark_partition_id()).distinct().count(), 2)

    def test_filter_pushdown(self):
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.has_filter = False

            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                assert set(filters) == {
                    IsNotNull(("x",)),
                    IsNotNull(("y",)),
                    EqualTo(("x",), 1),
                    EqualTo(("y",), 2),
                }, filters
                self.has_filter = True
                # pretend we support x = 1 filter but in fact we don't
                # so we only return y = 2 filter
                yield filters[filters.index(EqualTo(("y",), 2))]

            def partitions(self):
                assert self.has_filter
                return super().partitions()

            def read(self, partition):
                assert self.has_filter
                yield [1, 1]
                yield [1, 2]
                yield [2, 2]

        class TestDataSource(DataSource):
            @classmethod
            def name(cls):
                return "test"

            def schema(self):
                return "x int, y int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.filterPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("test").load().filter("x = 1 and y = 2")
            # only the y = 2 filter is applied post scan
            assertDataFrameEqual(df, [Row(x=1, y=2), Row(x=2, y=2)])

    def test_filter_pushdown_binary_as_bytes(self):
        # The BINARY values of pushed filters follow spark.sql.execution.pyspark.binaryAsBytes,
        # like the rows of a data source: `bytes` when true, `bytearray` when false.
        def create_data_source(expected_type):
            class TestDataSourceReader(DataSourceReader):
                def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                    equal_to = [f for f in filters if isinstance(f, EqualTo)]
                    in_filter = [f for f in filters if isinstance(f, In)]
                    assert len(equal_to) == 1 and len(in_filter) == 1, filters
                    values = [equal_to[0].value, *in_filter[0].value]
                    for value in values:
                        assert type(value) is expected_type, type(value)
                    return []

                def read(self, partition):
                    yield (bytearray(b"ab"),)

            class TestDataSource(DataSource):
                @classmethod
                def name(cls):
                    return "test_binary_filter"

                def schema(self):
                    return "x binary"

                def reader(self, schema) -> "DataSourceReader":
                    return TestDataSourceReader()

            return TestDataSource

        for binary_as_bytes, expected_type in [(True, bytes), (False, bytearray)]:
            with self.subTest(binary_as_bytes=binary_as_bytes):
                with self.sql_conf(
                    {
                        "spark.sql.python.filterPushdown.enabled": True,
                        "spark.sql.execution.pyspark.binaryAsBytes": binary_as_bytes,
                    }
                ):
                    self.spark.dataSource.register(create_data_source(expected_type))
                    df = self.spark.read.format("test_binary_filter").load()
                    df = df.filter(df.x == lit(b"ab")).filter(df.x.isin(lit(b"ab"), lit(b"cd")))
                    self.assertEqual(df.count(), 1)

    def test_extraneous_filter(self):
        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                yield EqualTo(("x",), 1)

            def partitions(self):
                assert False

            def read(self, partition):
                assert False

        class TestDataSource(DataSource):
            @classmethod
            def name(cls):
                return "test"

            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.filterPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            with self.assertRaisesRegex(
                Exception,
                "DATA_SOURCE_EXTRANEOUS_FILTERS.*returned filters that are not part of the input",
            ):
                self.spark.read.format("test").load().filter("x = 1").show()

    def test_filter_pushdown_error(self):
        error_str = "dummy error"

        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                raise Exception(error_str)

            def read(self, partition):
                yield [1]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.filterPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter("x = 1 or x is null")
            assertDataFrameEqual(df, [Row(x=1)])  # works when not pushing down filters
            with self.assertRaisesRegex(Exception, error_str):
                df.filter("x = 1").explain()

    def test_filter_pushdown_disabled(self):
        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                assert False

            def read(self, partition):
                assert False

        class TestDataSource(DataSource):
            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.filterPushdown.enabled": False}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").schema("x int").load()
            with self.assertRaisesRegex(Exception, "DATA_SOURCE_PUSHDOWN_DISABLED"):
                df.show()

    def test_limit_pushdown(self):
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.limit = None

            def pushLimit(self, limit: int) -> bool:
                self.limit = limit
                return True

            def partitions(self):
                assert self.limit == 2, self.limit
                return super().partitions()

            def read(self, partition):
                assert self.limit == 2, self.limit
                # Only produce as many rows as the query asked for.
                for i in range(self.limit):
                    yield (i,)

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(2)
            assertDataFrameEqual(df, [Row(x=0), Row(x=1)])

    def test_limit_pushdown_not_supported(self):
        class TestDataSourceReader(DataSourceReader):
            def pushLimit(self, limit: int) -> bool:
                # The reader cannot make use of the limit.
                return False

            def read(self, partition):
                yield from [(0,), (1,), (2,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(2)
            assertDataFrameEqual(df, [Row(x=0), Row(x=1)])

    def test_limit_pushdown_rejected_does_not_plan_under_mutated_state(self):
        # A reader may mutate itself while considering a limit and then reject it. partitions()
        # and read() must not run under that rejected state; the scan must behave as if pushLimit
        # was never called.
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.considering_limit = False

            def pushLimit(self, limit: int) -> bool:
                # Mutate self, then reject the limit.
                self.considering_limit = True
                return False

            def partitions(self):
                assert not self.considering_limit, "partitions() planned under rejected limit"
                return [InputPartition(0)]

            def read(self, partition):
                assert not self.considering_limit, "read() planned under rejected limit"
                yield from [(0,), (1,), (2,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(2)
            assertDataFrameEqual(df, [Row(x=0), Row(x=1)])

    def test_limit_pushdown_partitions_planned_after_push_limit(self):
        # With both filter and limit pushdown enabled, partitions() must be planned only after
        # pushLimit -- never in the filter-pushdown pass before the limit is known -- so a reader
        # that shapes partitions from the pushed limit sees it, and does not do (discarded) full
        # partition discovery first.
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.limit = None

            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                return []  # accept all filters

            def pushLimit(self, limit: int) -> bool:
                self.limit = limit
                return True

            def partitions(self):
                # Fails if planned before pushLimit set the limit.
                assert self.limit == 2, self.limit
                return [InputPartition(0)]

            def read(self, partition):
                assert self.limit == 2, self.limit
                yield from [(1,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": True,
                "spark.sql.python.limitPushdown.enabled": True,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter("x = 1").limit(2)
            assertDataFrameEqual(df, [Row(x=1), Row(x=1)])

    def test_limit_pushdown_over_delivering_reader(self):
        # A reader that accepts the limit but ignores it must not change the query result:
        # Spark always applies the limit again after the scan.
        class TestDataSourceReader(DataSourceReader):
            def pushLimit(self, limit: int) -> bool:
                return True

            def read(self, partition):
                yield from [(i,) for i in range(100)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(3)
            self.assertEqual(df.count(), 3)

    def test_limit_pushdown_with_filter(self):
        # The limit is pushed after the filters, and the reader sees both. All filters are
        # accepted here, so no post-scan filter remains to block limit pushdown.
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.filters = []
                self.limit = None

            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                self.filters = list(filters)
                return []

            def pushLimit(self, limit: int) -> bool:
                # pushFilters must have been called before pushLimit.
                assert EqualTo(("x",), 1) in self.filters, self.filters
                self.limit = limit
                return True

            def read(self, partition):
                assert EqualTo(("x",), 1) in self.filters, self.filters
                assert self.limit == 5, self.limit
                yield from [(1,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": True,
                "spark.sql.python.limitPushdown.enabled": True,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter("x = 1").limit(5)
            # All filters are reported as fully pushed, so Spark does not re-apply them.
            assertDataFrameEqual(df, [Row(x=1), Row(x=1)])

    def test_limit_pushdown_blocked_by_post_scan_filter(self):
        # A filter that the reader does not accept stays as a post-scan filter, which prevents
        # LIMIT from being pushed: applying the limit before that filter could drop rows the
        # query needs. The result must still be correct.
        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                # Accept nothing.
                return filters

            def pushLimit(self, limit: int) -> bool:
                raise AssertionError("pushLimit should not be called")

            def read(self, partition):
                yield from [(1,), (2,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": True,
                "spark.sql.python.limitPushdown.enabled": True,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter("x = 1").limit(5)
            assertDataFrameEqual(df, [Row(x=1), Row(x=1)])

    def test_limit_pushdown_rejected_with_accepted_filter(self):
        # The reader accepts the filter but rejects the limit. Because every filter was pushed,
        # no post-scan filter blocks the limit, so pushLimit is called -- and returns False. The
        # worker then plans no read info (the rejected reader may be mutated), so build() re-plans
        # the filters-only read from a fresh reader. That re-plan must reproduce the pushed-filter
        # state, and the reader must return only the matching rows.
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.filters = []

            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                self.filters = list(filters)
                return []  # accept all filters

            def pushLimit(self, limit: int) -> bool:
                # pushLimit runs only after the filters were accepted.
                assert EqualTo(("x",), 1) in self.filters, self.filters
                return False  # reject the limit

            def read(self, partition):
                # Spark removed the accepted filter, so the reader must apply it itself.
                assert EqualTo(("x",), 1) in self.filters, self.filters
                yield from [(1,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": True,
                "spark.sql.python.limitPushdown.enabled": True,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter("x = 1").limit(5)
            assertDataFrameEqual(df, [Row(x=1), Row(x=1)])

    def test_limit_pushdown_nondeterministic_push_filters(self):
        # Pushing a limit replays pushFilters on a fresh reader. Spark has already committed to
        # the first pass's filter decision, so a reader that reports a different supported set
        # the second time must fail the query instead of silently returning wrong rows.
        with tempfile.TemporaryDirectory(prefix="test_limit_pushdown_nondet") as d:
            counter_path = os.path.join(d, "calls")

            class TestDataSourceReader(DataSourceReader):
                def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                    # Accept everything on the first call, nothing on the replay.
                    n = 0
                    if os.path.exists(counter_path):
                        with open(counter_path) as f:
                            n = int(f.read().strip() or 0)
                    with open(counter_path, "w") as f:
                        f.write(str(n + 1))
                    return [] if n == 0 else list(filters)

                def pushLimit(self, limit: int) -> bool:
                    return True

                def read(self, partition):
                    yield from [(1,), (2,), (3,)]

            class TestDataSource(DataSource):
                def schema(self):
                    return "x int"

                def reader(self, schema) -> "DataSourceReader":
                    return TestDataSourceReader()

            with self.sql_conf(
                {
                    "spark.sql.python.filterPushdown.enabled": True,
                    "spark.sql.python.limitPushdown.enabled": True,
                }
            ):
                self.spark.dataSource.register(TestDataSource)
                df = self.spark.read.format("TestDataSource").load().filter("x = 1").limit(5)
                with self.assertRaisesRegex(Exception, "must be deterministic"):
                    df.collect()

    def test_limit_pushdown_rejected_nondeterministic_push_filters(self):
        # When a pushed limit is rejected, planning falls back to a fresh reader. That fallback
        # replay of pushFilters must also be validated: a reader that agrees on the earlier passes
        # but diverges on the fallback must fail the query, not silently read unfiltered rows.
        with tempfile.TemporaryDirectory(prefix="test_limit_pushdown_reject_nondet") as d:
            counter_path = os.path.join(d, "calls")

            class TestDataSourceReader(DataSourceReader):
                def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                    n = 0
                    if os.path.exists(counter_path):
                        with open(counter_path) as f:
                            n = int(f.read().strip() or 0)
                    with open(counter_path, "w") as f:
                        f.write(str(n + 1))
                    # Accept everything on the first two passes, nothing on the fallback replay.
                    return [] if n < 2 else list(filters)

                def pushLimit(self, limit: int) -> bool:
                    return False  # reject the limit, triggering the fresh-reader fallback

                def read(self, partition):
                    yield from [(1,), (2,), (3,)]

            class TestDataSource(DataSource):
                def schema(self):
                    return "x int"

                def reader(self, schema) -> "DataSourceReader":
                    return TestDataSourceReader()

            with self.sql_conf(
                {
                    "spark.sql.python.filterPushdown.enabled": True,
                    "spark.sql.python.limitPushdown.enabled": True,
                }
            ):
                self.spark.dataSource.register(TestDataSource)
                df = self.spark.read.format("TestDataSource").load().filter("x = 1").limit(5)
                with self.assertRaisesRegex(Exception, "must be deterministic"):
                    df.collect()

    def test_limit_pushdown_zero(self):
        # `LIMIT 0` never reaches the data source: EliminateLimits rewrites it to an empty
        # relation before operator pushdown runs, so the scan is removed altogether and neither
        # pushLimit nor read is called.
        class TestDataSourceReader(DataSourceReader):
            def pushLimit(self, limit: int) -> bool:
                raise AssertionError("pushLimit should not be called for LIMIT 0")

            def read(self, partition):
                raise AssertionError("read should not be called for LIMIT 0")

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(0)
            assertDataFrameEqual(df, [])

    def test_limit_pushdown_disabled_with_filter_pushdown_enabled(self):
        # The reader implements pushLimit while limit pushdown is disabled. Filter pushdown runs
        # a different planning worker, which must not silently ignore pushLimit either.
        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                return []

            def pushLimit(self, limit: int) -> bool:
                return True

            def read(self, partition):
                yield from [(1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": True,
                "spark.sql.python.limitPushdown.enabled": False,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter("x = 1").limit(1)
            with self.assertRaisesRegex(Exception, "DATA_SOURCE_PUSHDOWN_DISABLED"):
                df.show()

    def test_filter_pushdown_disabled_with_limit_pushdown_enabled(self):
        # The reader implements pushFilters while filter pushdown is disabled. A limit-only scan
        # runs the limit-pushdown worker, which caches the read info, so `plan_data_source_read`
        # never runs. That worker must not silently ignore pushFilters either. No filter is used
        # here on purpose: with filter pushdown disabled a filter would stay above the scan and
        # block limit pushdown, so the limit worker would never run.
        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                return []

            def pushLimit(self, limit: int) -> bool:
                return True

            def read(self, partition):
                yield from [(1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": False,
                "spark.sql.python.limitPushdown.enabled": True,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(1)
            with self.assertRaisesRegex(Exception, "DATA_SOURCE_PUSHDOWN_DISABLED"):
                df.show()

    def test_limit_pushdown_disabled(self):
        class TestDataSourceReader(DataSourceReader):
            def pushLimit(self, limit: int) -> bool:
                assert False

            def read(self, partition):
                assert False

        class TestDataSource(DataSource):
            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": False}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").schema("x int").load()
            with self.assertRaisesRegex(Exception, "DATA_SOURCE_PUSHDOWN_DISABLED"):
                df.show()

    def test_pushdown_disabled_check_survives_reused_readinfo_cache(self):
        # The provider caches the pushdown-free read info across scans of the same relation. That
        # cache must not hide the DATA_SOURCE_PUSHDOWN_DISABLED check: warming it with pushdown
        # enabled and then rescanning the same relation with pushdown disabled must still raise,
        # because the reader implements a pushdown method the disabled config would silently
        # ignore. The cache records the pushdown flags it was populated under and recomputes when
        # they change, so the check runs for the flags currently in effect.
        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                return []

            def read(self, partition):
                yield from [(0,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        self.spark.dataSource.register(TestDataSource)
        df = self.spark.read.format("TestDataSource").load()

        # Warm the provider's read-info cache with filter pushdown enabled. The query has no
        # filters, so pushFilters is never called and the check passes.
        with self.sql_conf({"spark.sql.python.filterPushdown.enabled": True}):
            assertDataFrameEqual(df, [Row(x=0), Row(x=1)])

        # Rescan the same relation with filter pushdown disabled. `df.select("*")` re-plans the
        # scan on the same (provider-scoped) data source, so a stale cache would skip the check.
        with self.sql_conf({"spark.sql.python.filterPushdown.enabled": False}):
            with self.assertRaisesRegex(Exception, "DATA_SOURCE_PUSHDOWN_DISABLED"):
                df.select("*").collect()

    def test_pushdown_disabled_check_survives_reused_readinfo_cache_limit(self):
        # Symmetric to the filter case above, for the limit flag. The read-info cache is keyed by
        # both pushdown flags, so a regression that dropped only the limit flag from the key must
        # be caught too. Warm the cache with limit pushdown enabled (no LIMIT in the query, so
        # pushLimit is never called and the check passes), then rescan the same relation with
        # limit pushdown disabled and assert the reader's pushLimit implementation is reported
        # instead of silently ignored.
        class TestDataSourceReader(DataSourceReader):
            def pushLimit(self, limit: int) -> bool:
                return True

            def read(self, partition):
                yield from [(0,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        self.spark.dataSource.register(TestDataSource)
        df = self.spark.read.format("TestDataSource").load()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            assertDataFrameEqual(df, [Row(x=0), Row(x=1)])

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": False}):
            with self.assertRaisesRegex(Exception, "DATA_SOURCE_PUSHDOWN_DISABLED"):
                df.select("*").collect()

    def test_limit_pushdown_not_implemented(self):
        # A reader that does not implement pushLimit is unaffected when the conf is on.
        class TestDataSourceReader(DataSourceReader):
            def read(self, partition):
                yield from [(0,), (1,), (2,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(2)
            assertDataFrameEqual(df, [Row(x=0), Row(x=1)])

    def test_limit_pushdown_only_does_not_call_push_filters(self):
        # A limit-only query (no filters) must not trigger a spurious pushFilters([]) call, even
        # when filter pushdown is also enabled: the worker skips pushFilters when there is nothing
        # to push. A reader may therefore implement both and still expect pushFilters to be called
        # only when the query has pushable filters.
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.limit = None

            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                raise AssertionError("pushFilters should not be called without filters")

            def pushLimit(self, limit: int) -> bool:
                self.limit = limit
                return True

            def read(self, partition):
                assert self.limit == 2, self.limit
                yield from [(0,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": True,
                "spark.sql.python.limitPushdown.enabled": True,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(2)
            assertDataFrameEqual(df, [Row(x=0), Row(x=1)])

    def test_limit_pushdown_invalid_return_type(self):
        # pushLimit must return a bool. A non-bool return is rejected during planning.
        class TestDataSourceReader(DataSourceReader):
            def pushLimit(self, limit: int):
                return "yes"

            def read(self, partition):
                yield from [(0,), (1,), (2,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.limitPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().limit(2)
            with self.assertRaisesRegex(Exception, "DATA_SOURCE_INVALID_RETURN_TYPE"):
                df.collect()

    def test_filter_pushdown_no_limit_with_limit_pushdown_enabled(self):
        # Filter pushdown defers planning while limit pushdown is enabled, expecting a possible
        # limit pass. When the query has no limit, that pass never comes, so build() plans the
        # read with the filters only. The reader accepts the filter (so Spark removes it from the
        # plan), which means the deferred re-plan must reproduce the pushed-filter state and the
        # reader itself must return only the matching rows.
        class TestDataSourceReader(DataSourceReader):
            def __init__(self):
                self.filters = []

            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                self.filters = list(filters)
                return []  # accept all filters

            def pushLimit(self, limit: int) -> bool:
                raise AssertionError("pushLimit should not be called without a limit")

            def read(self, partition):
                # Spark removed the accepted filter, so the reader is responsible for it.
                assert EqualTo(("x",), 1) in self.filters, self.filters
                yield from [(1,), (1,)]

        class TestDataSource(DataSource):
            def schema(self):
                return "x int"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": True,
                "spark.sql.python.limitPushdown.enabled": True,
            }
        ):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter("x = 1")
            assertDataFrameEqual(df, [Row(x=1), Row(x=1)])

    def _check_filters(self, sql_type, sql_filter, python_filters):
        """
        Parameters
        ----------
        sql_type: str
            The SQL type of the column x.
        sql_filter: str
            A SQL filter using the column x.
        python_filters: List[Filter]
            The expected python filters to be pushed down.
        """

        class TestDataSourceReader(DataSourceReader):
            def pushFilters(self, filters: List[Filter]) -> Iterable[Filter]:
                actual = [f for f in filters if not isinstance(f, IsNotNull)]
                expected = python_filters
                assert actual == expected, (actual, expected)
                return filters

            def read(self, partition):
                yield from []

        class TestDataSource(DataSource):
            def schema(self):
                return f"x {sql_type}"

            def reader(self, schema) -> "DataSourceReader":
                return TestDataSourceReader()

        with self.sql_conf({"spark.sql.python.filterPushdown.enabled": True}):
            self.spark.dataSource.register(TestDataSource)
            df = self.spark.read.format("TestDataSource").load().filter(sql_filter)
            df.count()

    def test_unsupported_filter(self):
        self._check_filters(
            "struct<a:int, b:int, c:int>", "x.a = 1 and x.b = x.c", [EqualTo(("x", "a"), 1)]
        )
        self._check_filters("int", "x = 1 or x > 2", [])
        self._check_filters("int", "(0 < x and x < 1) or x = 2", [])
        self._check_filters("int", "x % 5 = 1", [])
        self._check_filters("array<int>", "x[0] = 1", [])
        self._check_filters("string", "x like 'a%a%'", [])
        self._check_filters("string", "x ilike 'a'", [])
        self._check_filters("string", "x = 'a' collate zh", [])

    def test_filter_value_type(self):
        self._check_filters("int", "x = 1", [EqualTo(("x",), 1)])
        self._check_filters("int", "x = null", [EqualTo(("x",), None)])
        self._check_filters("float", "x = 3 / 2", [EqualTo(("x",), 1.5)])
        self._check_filters("string", "x = '1'", [EqualTo(("x",), "1")])
        self._check_filters("array<int>", "x = array(1, 2)", [EqualTo(("x",), [1, 2])])
        self._check_filters(
            "struct<x:int>", "x = named_struct('x', 1)", [EqualTo(("x",), {"x": 1})]
        )
        self._check_filters(
            "decimal", "x in (1.1, 2.1)", [In(("x",), [Decimal(1.1), Decimal(2.1)])]
        )
        self._check_filters(
            "timestamp_ntz",
            "x = timestamp_ntz '2020-01-01 00:00:00'",
            [EqualTo(("x",), datetime.strptime("2020-01-01 00:00:00", "%Y-%m-%d %H:%M:%S"))],
        )
        self._check_filters(
            "interval second",
            "x = interval '2' second",
            [],  # intervals are not supported
        )

    def test_filter_type(self):
        self._check_filters("boolean", "x", [EqualTo(("x",), True)])
        self._check_filters("boolean", "not x", [Not(EqualTo(("x",), True))])
        self._check_filters("int", "x is null", [IsNull(("x",))])
        self._check_filters("int", "x <> 0", [Not(EqualTo(("x",), 0))])
        self._check_filters("int", "x <=> 1", [EqualNullSafe(("x",), 1)])
        self._check_filters("int", "1 < x", [GreaterThan(("x",), 1)])
        self._check_filters("int", "1 <= x", [GreaterThanOrEqual(("x",), 1)])
        self._check_filters("int", "x < 1", [LessThan(("x",), 1)])
        self._check_filters("int", "x <= 1", [LessThanOrEqual(("x",), 1)])
        self._check_filters("string", "x like 'a%'", [StringStartsWith(("x",), "a")])
        self._check_filters("string", "x like '%a'", [StringEndsWith(("x",), "a")])
        self._check_filters("string", "x like '%a%'", [StringContains(("x",), "a")])
        self._check_filters(
            "string", "x like 'a%b'", [StringStartsWith(("x",), "a"), StringEndsWith(("x",), "b")]
        )
        self._check_filters("int", "x in (1, 2)", [In(("x",), [1, 2])])

    def test_filter_nested_column(self):
        self._check_filters("struct<y:int>", "x.y = 1", [EqualTo(("x", "y"), 1)])

    def _get_test_json_data_source(self):
        import json
        import os
        from dataclasses import dataclass

        class TestJsonReader(DataSourceReader):
            def __init__(self, options):
                self.options = options

            def read(self, partition):
                path = self.options.get("path")
                if path is None:
                    raise Exception("path is not specified")
                with open(path, "r") as file:
                    for line in file.readlines():
                        if line.strip():
                            data = json.loads(line)
                            yield data.get("name"), data.get("age")

        @dataclass
        class TestCommitMessage(WriterCommitMessage):
            count: int

        class TestJsonWriter(DataSourceWriter):
            def __init__(self, options):
                self.options = options
                self.path = self.options.get("path")

            def write(self, iterator):
                from pyspark import TaskContext

                context = TaskContext.get()
                output_path = os.path.join(self.path, f"{context.partitionId()}.json")
                count = 0
                with open(output_path, "w") as file:
                    for row in iterator:
                        count += 1
                        if "id" in row and row.id > 5:
                            raise Exception("id > 5")
                        file.write(json.dumps(row.asDict()) + "\n")
                return TestCommitMessage(count=count)

            def commit(self, messages):
                total_count = sum(message.count for message in messages)
                with open(os.path.join(self.path, "_success.txt"), "a") as file:
                    file.write(f"count: {total_count}\n")

            def abort(self, messages):
                with open(os.path.join(self.path, "_failed.txt"), "a") as file:
                    file.write("failed")

        class TestJsonDataSource(DataSource):
            @classmethod
            def name(cls):
                return "my-json"

            def schema(self):
                return "name STRING, age INT"

            def reader(self, schema) -> "DataSourceReader":
                return TestJsonReader(self.options)

            def writer(self, schema, overwrite):
                return TestJsonWriter(self.options)

        return TestJsonDataSource

    def test_custom_json_data_source_read(self):
        data_source = self._get_test_json_data_source()
        self.spark.dataSource.register(data_source)
        path1 = os.path.join(SPARK_HOME, "python/test_support/sql/people.json")
        path2 = os.path.join(SPARK_HOME, "python/test_support/sql/people1.json")
        assertDataFrameEqual(
            self.spark.read.format("my-json").load(path1),
            [Row(name="Michael", age=None), Row(name="Andy", age=30), Row(name="Justin", age=19)],
        )
        assertDataFrameEqual(
            self.spark.read.format("my-json").load(path2),
            [Row(name="Jonathan", age=None)],
        )

    def test_custom_json_data_source_write(self):
        data_source = self._get_test_json_data_source()
        self.spark.dataSource.register(data_source)
        input_path = os.path.join(SPARK_HOME, "python/test_support/sql/people.json")
        df = self.spark.read.json(input_path)
        with tempfile.TemporaryDirectory(prefix="test_custom_json_data_source_write") as d:
            df.write.format("my-json").mode("append").save(d)
            assertDataFrameEqual(self.spark.read.json(d), self.spark.read.json(input_path))

    def test_custom_json_data_source_commit(self):
        data_source = self._get_test_json_data_source()
        self.spark.dataSource.register(data_source)
        with tempfile.TemporaryDirectory(prefix="test_custom_json_data_source_commit") as d:
            self.spark.range(0, 5, 1, 3).write.format("my-json").mode("append").save(d)
            with open(os.path.join(d, "_success.txt"), "r") as file:
                text = file.read()
            assert text == "count: 5\n"

    def test_custom_json_data_source_abort(self):
        data_source = self._get_test_json_data_source()
        self.spark.dataSource.register(data_source)
        with tempfile.TemporaryDirectory(prefix="test_custom_json_data_source_abort") as d:
            with self.assertRaises(PythonException):
                self.spark.range(0, 8, 1, 3).write.format("my-json").mode("append").save(d)
            with open(os.path.join(d, "_failed.txt"), "r") as file:
                text = file.read()
            assert text == "failed"

    def test_case_insensitive_dict(self):
        d = CaseInsensitiveDict({"foo": 1, "Bar": 2})
        self.assertEqual(d["foo"], d["FOO"])
        self.assertEqual(d["bar"], d["BAR"])
        self.assertTrue("baR" in d)
        d["BAR"] = 3
        self.assertEqual(d["BAR"], 3)
        # Test update
        d.update({"BaZ": 3})
        self.assertEqual(d["BAZ"], 3)
        d.update({"FOO": 4})
        self.assertEqual(d["foo"], 4)
        # Test delete
        del d["FoO"]
        self.assertFalse("FOO" in d)
        # Test copy
        d2 = d.copy()
        self.assertEqual(d2["BaR"], 3)
        self.assertEqual(d2["baz"], 3)

    def test_arrow_batch_data_source(self):
        import pyarrow as pa

        class ArrowBatchDataSource(DataSource):
            """
            A data source for testing Arrow Batch Serialization
            """

            @classmethod
            def name(cls):
                return "arrowbatch"

            def schema(self):
                return "key int, value string"

            def reader(self, schema: str):
                return ArrowBatchDataSourceReader(schema, self.options)

        class ArrowBatchDataSourceReader(DataSourceReader):
            def __init__(self, schema, options):
                self.schema: str = schema
                self.options = options

            def read(self, partition):
                # Create Arrow Record Batch
                keys = pa.array([1, 2, 3, 4, 5], type=pa.int32())
                values = pa.array(["one", "two", "three", "four", "five"], type=pa.string())
                schema = pa.schema([("key", pa.int32()), ("value", pa.string())])
                record_batch = pa.RecordBatch.from_arrays([keys, values], schema=schema)
                yield record_batch

            def partitions(self):
                # hardcoded number of partitions
                num_part = 1
                return [InputPartition(i) for i in range(num_part)]

        self.spark.dataSource.register(ArrowBatchDataSource)
        df = self.spark.read.format("arrowbatch").load()
        expected_data = [
            Row(key=1, value="one"),
            Row(key=2, value="two"),
            Row(key=3, value="three"),
            Row(key=4, value="four"),
            Row(key=5, value="five"),
        ]
        assertDataFrameEqual(df, expected_data)

        with self.assertRaisesRegex(
            PythonException,
            "PySparkRuntimeError: \\[DATA_SOURCE_RETURN_SCHEMA_MISMATCH\\] Return schema"
            " mismatch in the result from 'read' method\\. Expected: 1 columns, Found: 2 columns",
        ):
            self.spark.read.format("arrowbatch").schema("dummy int").load().show()

        with self.assertRaisesRegex(
            PythonException,
            "PySparkRuntimeError: \\[DATA_SOURCE_RETURN_SCHEMA_MISMATCH\\] Return schema mismatch"
            " in the result from 'read' method\\. Expected: \\['key', 'dummy'\\] columns, Found:"
            " \\['key', 'value'\\] columns",
        ):
            self.spark.read.format("arrowbatch").schema("key int, dummy string").load().show()

        # SPARK-55583: Validate Arrow schema types, not just column count/names.
        # The data source declares "key string, value string" but read() yields
        # a RecordBatch with (int32, string), causing an Arrow schema type mismatch.
        class MismatchedTypeDataSource(DataSource):
            @classmethod
            def name(cls):
                return "arrowbatch_type_mismatch"

            def schema(self):
                return "key string, value string"

            def reader(self, schema: str):
                return MismatchedTypeReader()

        class MismatchedTypeReader(DataSourceReader):
            def read(self, partition):
                keys = pa.array([1, 2], type=pa.int32())
                values = pa.array(["a", "b"], type=pa.string())
                batch = pa.RecordBatch.from_arrays(
                    [keys, values],
                    schema=pa.schema([("key", pa.int32()), ("value", pa.string())]),
                )
                yield batch

            def partitions(self):
                return [InputPartition(0)]

        self.spark.dataSource.register(MismatchedTypeDataSource)
        with self.assertRaisesRegex(
            PythonException,
            "DATA_SOURCE_RETURN_SCHEMA_MISMATCH",
        ):
            self.spark.read.format("arrowbatch_type_mismatch").load().show()

    def test_arrow_batch_sink(self):
        class TestDataSource(DataSource):
            @classmethod
            def name(cls):
                return "arrow_sink"

            def writer(self, schema, overwrite):
                return TestArrowWriter(self.options["path"])

        class TestArrowWriter(DataSourceArrowWriter):
            def __init__(self, path):
                self.path = path

            def write(self, iterator):
                from pyspark import TaskContext

                context = TaskContext.get()
                output_path = os.path.join(self.path, f"{context.partitionId()}.json")
                with open(output_path, "w") as file:
                    for batch in iterator:
                        df = batch.to_pandas()
                        df.to_json(file, orient="records", lines=True)
                return WriterCommitMessage()

        self.spark.dataSource.register(TestDataSource)
        df = self.spark.range(3)
        with tempfile.TemporaryDirectory(prefix="test_arrow_batch_sink") as d:
            df.write.format("arrow_sink").mode("append").save(d)
            df2 = self.spark.read.format("json").load(d)
            assertDataFrameEqual(df2, df)

    WRITE_DIST_CONF = "spark.sql.python.writeDistributionAndOrdering.enabled"

    # AQE coalescing would merge the post-shuffle partitions of these tiny test inputs back
    # into a single task, which hides how the required distribution split them up.
    NO_COALESCE_CONF = "spark.sql.adaptive.coalescePartitions.enabled"

    # Without coalescing, every one of the default 200 shuffle partitions would start a Python
    # write task. Keys "a" and "b" still land in different partitions out of 4.
    SHUFFLE_PARTITIONS_CONF = "spark.sql.shuffle.partitions"

    def _write_conf(self, enabled=True):
        return {
            "spark.sql.adaptive.enabled": True,
            self.WRITE_DIST_CONF: enabled,
            self.NO_COALESCE_CONF: False,
            self.SHUFFLE_PARTITIONS_CONF: 4,
        }

    def _register_write_requirements_source(
        self,
        name,
        path,
        distribution=None,
        ordering=None,
        strictly_required=None,
        num_partitions=None,
        advisory_size=None,
    ):
        """Registers a data source whose writer records the rows each task received.

        Each task writes the rows it was handed to its own JSON file under `path`, so a
        test can read them back with `_read_tasks` and assert on how Spark distributed and
        ordered the data. Files are used rather than an in-memory collection because the
        writer runs in a separate Python worker process.
        """

        class TestWriter(DataSourceWriter):
            def write(self, iterator):
                from pyspark import TaskContext

                rows = [[row.key, row.value] for row in iterator]
                output = os.path.join(path, f"{TaskContext.get().partitionId()}.json")
                with open(output, "w") as f:
                    json.dump(rows, f)
                return WriterCommitMessage()

            if distribution is not None:

                def requiredDistribution(self):
                    return distribution

            if ordering is not None:

                def requiredOrdering(self):
                    return ordering

            if strictly_required is not None:

                def distributionStrictlyRequired(self):
                    return strictly_required

            if num_partitions is not None:

                def requiredNumPartitions(self):
                    return num_partitions

            if advisory_size is not None:

                def advisoryPartitionSizeInBytes(self):
                    return advisory_size

        class TestDataSource(DataSource):
            @classmethod
            def name(cls):
                return name

            def writer(self, schema, overwrite):
                return TestWriter()

        self.spark.dataSource.register(TestDataSource)

    def _read_tasks(self, path):
        """Returns the rows each write task received, as a list of lists of [key, value]."""
        tasks = []
        for entry in sorted(os.listdir(path)):
            with open(os.path.join(path, entry)) as f:
                rows = json.load(f)
            # Skip tasks that got no rows; they say nothing about distribution.
            if rows:
                tasks.append(rows)
        return tasks

    def _input_tasks(self, df):
        """Returns the rows in each non-empty partition of `df`, in `_read_tasks` form."""
        # spark_partition_id rather than df.rdd, which Spark Connect does not support.
        tasks = {}
        for r in df.select("key", "value", spark_partition_id().alias("pid")).collect():
            tasks.setdefault(r.pid, []).append([r.key, r.value])
        return [tasks[pid] for pid in sorted(tasks)]

    def _write_df(self):
        # Start from several partitions with interleaved keys, so that a required
        # distribution has to move rows in order to co-locate them.
        return self.spark.createDataFrame(
            [(k, v) for v in range(3) for k in ["a", "b"]], "key string, value int"
        ).repartition(4)

    def test_write_no_requirements_keeps_input_layout(self):
        with tempfile.TemporaryDirectory(prefix="write_req_default") as d:
            self._register_write_requirements_source("write_req_default", d)
            df = self._write_df()
            with self.sql_conf(self._write_conf()):
                df.write.format("write_req_default").mode("append").save()
                expected = self._input_tasks(df)
            # A writer that asks for nothing gets the input partitioning untouched.
            self.assertEqual(self._read_tasks(d), expected)

    def test_write_clustered_distribution(self):
        with tempfile.TemporaryDirectory(prefix="write_req_clustered") as d:
            self._register_write_requirements_source(
                "write_req_clustered", d, distribution=ClusteredDistribution((("key",),))
            )
            with self.sql_conf(self._write_conf()):
                self._write_df().write.format("write_req_clustered").mode("append").save()
            tasks = self._read_tasks(d)
            # Rows are clustered by `key`, so each task sees exactly one key.
            for rows in tasks:
                self.assertEqual(len({key for key, _ in rows}), 1)
            # The two keys land in two different tasks, and no row is lost.
            self.assertEqual(len(tasks), 2)
            self.assertEqual(sum(len(rows) for rows in tasks), 6)

    def test_write_required_ordering(self):
        with tempfile.TemporaryDirectory(prefix="write_req_ordering") as d:
            self._register_write_requirements_source(
                "write_req_ordering",
                d,
                distribution=ClusteredDistribution((("key",),)),
                ordering=[SortOrder(("key",)), SortOrder(("value",), SortDirection.DESCENDING)],
            )
            with self.sql_conf(self._write_conf()):
                self._write_df().write.format("write_req_ordering").mode("append").save()
            # Within each task rows arrive sorted by key asc, then value desc.
            for rows in self._read_tasks(d):
                self.assertEqual(rows, sorted(rows, key=lambda r: (r[0], -r[1])))

    def test_write_null_ordering(self):
        df = self.spark.createDataFrame(
            [("a", v) for v in [1, None, 2]], "key string, value int"
        ).repartition(3)
        cases = [
            # Without an explicit null ordering, nulls go first for an ascending sort and last
            # for a descending one.
            ("write_req_nulls_default_asc", SortOrder(("value",)), [None, 1, 2]),
            (
                "write_req_nulls_default",
                SortOrder(("value",), SortDirection.DESCENDING),
                [2, 1, None],
            ),
            (
                "write_req_nulls_first",
                SortOrder(("value",), SortDirection.DESCENDING, NullOrdering.NULLS_FIRST),
                [None, 2, 1],
            ),
            (
                "write_req_nulls_last",
                SortOrder(("value",), SortDirection.ASCENDING, NullOrdering.NULLS_LAST),
                [1, 2, None],
            ),
        ]
        for name, order, expected in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(
                    name, d, distribution=ClusteredDistribution((("key",),)), ordering=[order]
                )
                with self.sql_conf(self._write_conf()):
                    df.write.format(name).mode("append").save()
                self.assertEqual([[v for _, v in rows] for rows in self._read_tasks(d)], [expected])

    def test_write_nested_column_path(self):
        with tempfile.TemporaryDirectory(prefix="write_req_nested") as d:
            self._register_write_requirements_source(
                "write_req_nested", d, distribution=ClusteredDistribution((("s", "k"),))
            )
            df = self._write_df().selectExpr(
                "key", "value", "named_struct('k', key, 'v', value) AS s"
            )
            with self.sql_conf(self._write_conf()):
                df.write.format("write_req_nested").mode("append").save()
            # Clustering by the nested field `s.k`, which equals `key`, co-locates each key.
            # Clustering by the whole struct `s` would not, as `s.v` varies within a key.
            tasks = self._read_tasks(d)
            for rows in tasks:
                self.assertEqual(len({key for key, _ in rows}), 1)
            self.assertEqual(len(tasks), 2)
            self.assertEqual(sum(len(rows) for rows in tasks), 6)

    def test_write_requirements_use_writer_inputs(self):
        # The planning writer gets the write's schema, options and overwrite flag: it clusters
        # by the column named in an option, and only when all three are what the write passed.
        # The option is set and read with different casing, as option keys are case-insensitive.
        for mode in ["append", "overwrite"]:
            name = f"write_req_inputs_{mode}"
            expected_overwrite = mode == "overwrite"
            with self.subTest(mode=mode), tempfile.TemporaryDirectory(prefix=name) as d:

                class InputsWriter(DataSourceWriter):
                    def __init__(self, schema, options, overwrite):
                        self.schema = schema
                        self.options = options
                        self.overwrite = overwrite

                    def write(self, iterator):
                        from pyspark import TaskContext

                        rows = [[row.key, row.value] for row in iterator]
                        output = os.path.join(d, f"{TaskContext.get().partitionId()}.json")
                        with open(output, "w") as f:
                            json.dump(rows, f)
                        return WriterCommitMessage()

                    def requiredDistribution(self):
                        assert self.schema.fieldNames() == ["key", "value"], self.schema
                        assert self.overwrite is expected_overwrite, self.overwrite
                        return ClusteredDistribution(((self.options["cluster_by"],),))

                class InputsDataSource(DataSource):
                    @classmethod
                    def name(cls):
                        return name

                    def writer(self, schema, overwrite):
                        return InputsWriter(schema, self.options, overwrite)

                self.spark.dataSource.register(InputsDataSource)
                with self.sql_conf(self._write_conf()):
                    writer = self._write_df().write.format(name)
                    writer.option("Cluster_By", "key").mode(mode).save()
                tasks = self._read_tasks(d)
                for rows in tasks:
                    self.assertEqual(len({key for key, _ in rows}), 1)
                self.assertEqual(len(tasks), 2)
                self.assertEqual(sum(len(rows) for rows in tasks), 6)

    def test_write_requirements_planned_once(self):
        # Spark reads each requirement separately, but asks the Python writer only once per write.
        with tempfile.TemporaryDirectory(prefix="write_req_once") as d:
            calls = os.path.join(d, "calls")

            def record(method):
                with open(calls, "a") as f:
                    f.write(method + "\n")

            class CountingWriter(DataSourceWriter):
                def write(self, iterator):
                    return WriterCommitMessage()

                def requiredDistribution(self):
                    record("requiredDistribution")
                    return ClusteredDistribution((("key",),))

                def distributionStrictlyRequired(self):
                    record("distributionStrictlyRequired")
                    return True

                def requiredNumPartitions(self):
                    record("requiredNumPartitions")
                    return 0

                def advisoryPartitionSizeInBytes(self):
                    record("advisoryPartitionSizeInBytes")
                    return 0

                def requiredOrdering(self):
                    record("requiredOrdering")
                    return [SortOrder(("value",))]

            class CountingDataSource(DataSource):
                @classmethod
                def name(cls):
                    return "write_req_once"

                def writer(self, schema, overwrite):
                    return CountingWriter()

            self.spark.dataSource.register(CountingDataSource)
            with self.sql_conf(self._write_conf()):
                self._write_df().write.format("write_req_once").mode("append").save()
            with open(calls) as f:
                recorded = f.read().split()
            # Each requirement was evaluated exactly once.
            self.assertEqual(
                sorted(recorded),
                [
                    "advisoryPartitionSizeInBytes",
                    "distributionStrictlyRequired",
                    "requiredDistribution",
                    "requiredNumPartitions",
                    "requiredOrdering",
                ],
            )

    def test_write_non_strict_distribution(self):
        # A single key spread over several input partitions, with a tiny advisory size, so that
        # adaptive execution splits its skewed shuffle partition whenever it is allowed to.
        df = self.spark.createDataFrame(
            [("a", v) for v in range(40)], "key string, value int"
        ).repartition(4)
        # None leaves distributionStrictlyRequired unset, which must default to strict.
        for strict in [True, False, None]:
            name = f"write_req_strict_{str(strict).lower()}"
            with self.subTest(strict=strict), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(
                    name,
                    d,
                    distribution=ClusteredDistribution((("key",),)),
                    strictly_required=strict,
                    advisory_size=1,
                )
                with self.sql_conf(self._write_conf()):
                    df.write.format(name).mode("append").save()
                tasks = self._read_tasks(d)
                self.assertEqual(sum(len(rows) for rows in tasks), 40)
                # Only a best-effort distribution may split the key across tasks.
                if strict is False:
                    self.assertGreater(len(tasks), 1)
                else:
                    self.assertEqual(len(tasks), 1)

    def test_write_invalid_strictly_required(self):
        with tempfile.TemporaryDirectory(prefix="write_req_bad_strict") as d:
            self._register_write_requirements_source(
                "write_req_bad_strict",
                d,
                distribution=ClusteredDistribution((("key",),)),
                strictly_required="false",
            )
            with self.sql_conf(self._write_conf()):
                with self.assertRaises(AnalysisException) as cm:
                    self._write_df().write.format("write_req_bad_strict").mode("append").save()
            self.assertIn("DATA_SOURCE_TYPE_MISMATCH", str(cm.exception))

    def test_write_required_num_partitions(self):
        with tempfile.TemporaryDirectory(prefix="write_req_num_parts") as d:
            self._register_write_requirements_source(
                "write_req_num_parts",
                d,
                distribution=ClusteredDistribution((("value",),)),
                num_partitions=2,
            )
            # More distinct values than requested partitions, which the 4 shuffle partitions of
            # `_write_conf` would otherwise spread over more than 2 tasks.
            df = self.spark.createDataFrame(
                [("a", v) for v in range(16)], "key string, value int"
            ).repartition(4)
            with self.sql_conf(self._write_conf()):
                df.write.format("write_req_num_parts").mode("append").save()
            tasks = self._read_tasks(d)
            self.assertEqual(len(tasks), 2)
            self.assertEqual(sum(len(rows) for rows in tasks), 16)

    def test_write_ordered_distribution(self):
        with tempfile.TemporaryDirectory(prefix="write_req_ordered_dist") as d:
            self._register_write_requirements_source(
                "write_req_ordered_dist",
                d,
                distribution=OrderedDistribution((SortOrder(("value",)),)),
            )
            df = self.spark.createDataFrame(
                [("a", v) for v in range(16)], "key string, value int"
            ).repartition(4)
            with self.sql_conf(self._write_conf()):
                df.write.format("write_req_ordered_dist").mode("append").save()
            tasks = self._read_tasks(d)
            # Range partitioning by `value`: each task holds a contiguous range of values, and
            # the ranges increase with the partition id. Hash clustering would interleave them.
            self.assertGreater(len(tasks), 1)
            for prev, cur in zip(tasks, tasks[1:]):
                self.assertLess(max(v for _, v in prev), min(v for _, v in cur))
            self.assertEqual(sorted(v for rows in tasks for _, v in rows), list(range(16)))

    def test_write_unspecified_distribution_with_ordering(self):
        with tempfile.TemporaryDirectory(prefix="write_req_unspec") as d:
            self._register_write_requirements_source(
                "write_req_unspec",
                d,
                distribution=UnspecifiedDistribution(),
                ordering=[SortOrder(("value",))],
            )
            # One partition holding the values in descending order, so the sort must reorder it.
            df = self.spark.createDataFrame(
                [("a", v) for v in reversed(range(6))], "key string, value int"
            ).coalesce(1)
            with self.sql_conf(self._write_conf()):
                df.write.format("write_req_unspec").mode("append").save()
            # Ordering alone is a local sort, so rows stay in their partition but arrive sorted.
            self.assertEqual(
                [[v for _, v in rows] for rows in self._read_tasks(d)], [list(range(6))]
            )

    def test_write_requirements_disabled(self):
        # With the config off, a writer that asks for nothing keeps the input layout.
        with tempfile.TemporaryDirectory(prefix="write_req_disabled") as d:
            self._register_write_requirements_source("write_req_disabled", d)
            df = self._write_df()
            with self.sql_conf(self._write_conf(enabled=False)):
                df.write.format("write_req_disabled").mode("append").save()
                expected = self._input_tasks(df)
            self.assertEqual(self._read_tasks(d), expected)

        # A writer that overrides any requirement method fails rather than have it ignored.
        cases = [
            ("requiredDistribution", dict(distribution=ClusteredDistribution((("key",),)))),
            ("distributionStrictlyRequired", dict(strictly_required=True)),
            ("requiredNumPartitions", dict(num_partitions=2)),
            ("advisoryPartitionSizeInBytes", dict(advisory_size=1)),
            ("requiredOrdering", dict(ordering=[SortOrder(("value",))])),
        ]
        for method, requirements in cases:
            name = f"write_req_disabled_{method.lower()}"
            with self.subTest(method=method), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(name, d, **requirements)
                with self.sql_conf(self._write_conf(enabled=False)):
                    with self.assertRaises(AnalysisException) as cm:
                        self._write_df().write.format(name).mode("append").save()
                self.assertIn("DATA_SOURCE_WRITE_REQUIREMENTS_DISABLED", str(cm.exception))
                self.assertIn(f"implements {method}()", str(cm.exception))
                self.assertEqual(os.listdir(d), [])

    def test_write_requirements_skipped_for_streaming(self):
        # The requirements come from the batch writer, which this streaming-only sink lacks,
        # so a streaming write must not ask for them.
        class StreamOnlyWriter(DataSourceStreamWriter):
            def __init__(self, path):
                self.path = path

            def write(self, iterator):
                from pyspark import TaskContext

                rows = [row.id for row in iterator]
                output = os.path.join(self.path, f"{TaskContext.get().partitionId()}.json")
                with open(output, "w") as f:
                    json.dump(rows, f)
                return WriterCommitMessage()

            def commit(self, messages, batchId):
                pass

            def abort(self, messages, batchId):
                pass

        class StreamOnlySink(DataSource):
            @classmethod
            def name(cls):
                return "write_req_stream_only"

            def streamWriter(self, schema, overwrite):
                return StreamOnlyWriter(self.options["path"])

        with tempfile.TemporaryDirectory(prefix="write_req_stream") as root:
            src, out, ckpt = (os.path.join(root, n) for n in ("src", "out", "ckpt"))
            os.mkdir(out)
            self.spark.range(0, 6).write.json(src)
            self.spark.dataSource.register(StreamOnlySink)
            with self.sql_conf(self._write_conf()):
                q = (
                    self.spark.readStream.schema("id long")
                    .json(src)
                    .writeStream.format("write_req_stream_only")
                    .option("checkpointLocation", ckpt)
                    .trigger(availableNow=True)
                    .start(out)
                )
                q.awaitTermination()
            self.assertIsNone(q.exception())
            written = []
            for entry in os.listdir(out):
                with open(os.path.join(out, entry)) as f:
                    written.extend(json.load(f))
            self.assertEqual(sorted(written), list(range(6)))

    def test_write_requirements_skipped_for_continuous(self):
        # A continuous query builds its write on the thread that starts it, which must not ask
        # the batch writer for requirements either: this sink's batch writer requires a
        # distribution that continuous execution rejects.
        class NoopStreamWriter(DataSourceStreamWriter):
            def write(self, iterator):
                for _ in iterator:
                    pass
                return WriterCommitMessage()

            def commit(self, messages, batchId):
                pass

            def abort(self, messages, batchId):
                pass

        class ClusteredWriter(DataSourceWriter):
            def write(self, iterator):
                return WriterCommitMessage()

            def requiredDistribution(self):
                return ClusteredDistribution((("value",),))

        class ContinuousSink(DataSource):
            @classmethod
            def name(cls):
                return "write_req_continuous"

            def writer(self, schema, overwrite):
                return ClusteredWriter()

            def streamWriter(self, schema, overwrite):
                return NoopStreamWriter()

        self.spark.dataSource.register(ContinuousSink)
        with tempfile.TemporaryDirectory(prefix="write_req_continuous") as ckpt:
            with self.sql_conf(self._write_conf()):
                q = (
                    self.spark.readStream.format("rate")
                    .load()
                    .writeStream.format("write_req_continuous")
                    .option("checkpointLocation", ckpt)
                    .trigger(continuous="1 second")
                    .start()
                )
            try:
                self.assertTrue(q.isActive)
                self.assertIsNone(q.exception())
            finally:
                q.stop()

    def test_write_invalid_requirement_values(self):
        cases = [
            ("write_req_bad_num_parts_bool", dict(num_partitions=True)),
            ("write_req_bad_num_parts_float", dict(num_partitions=1.5)),
            ("write_req_bad_num_parts_big", dict(num_partitions=2**31)),
            ("write_req_bad_advisory_float", dict(advisory_size=1.5)),
            ("write_req_bad_advisory_big", dict(advisory_size=2**63)),
            ("write_req_bad_ordering_type", dict(ordering="value")),
            ("write_req_bad_sort_order", dict(ordering=[("value",)])),
            ("write_req_bad_direction", dict(ordering=[SortOrder(("value",), "asc")])),
            (
                "write_req_bad_null_ordering",
                dict(ordering=[SortOrder(("value",), SortDirection.ASCENDING, "first")]),
            ),
        ]
        for name, requirements in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(
                    name, d, distribution=ClusteredDistribution((("key",),)), **requirements
                )
                with self.sql_conf(self._write_conf()):
                    with self.assertRaises(AnalysisException) as cm:
                        self._write_df().write.format(name).mode("append").save()
                self.assertIn("DATA_SOURCE_TYPE_MISMATCH", str(cm.exception))

    def test_write_partition_sizing_without_distribution(self):
        cases = [
            ("write_req_bad_num_parts", dict(num_partitions=3), "PARTITION_NUM"),
            ("write_req_bad_advisory", dict(advisory_size=1024), "PARTITION_SIZE"),
        ]
        for name, requirements, error in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(
                    name, d, distribution=UnspecifiedDistribution(), **requirements
                )
                with self.sql_conf(self._write_conf()):
                    with self.assertRaises(AnalysisException) as cm:
                        self._write_df().write.format(name).mode("append").save()
                self.assertIn(
                    f"INVALID_WRITE_DISTRIBUTION.{error}_WITH_UNSPECIFIED_DISTRIBUTION",
                    str(cm.exception),
                )

    def test_write_partition_sizing_below_one_means_none(self):
        # Values below 1 mean no requirement, including ones that would overflow the JVM fields.
        with tempfile.TemporaryDirectory(prefix="write_req_below_one") as d:
            self._register_write_requirements_source(
                "write_req_below_one",
                d,
                distribution=UnspecifiedDistribution(),
                num_partitions=-(2**40),
                advisory_size=-(2**70),
            )
            df = self._write_df()
            with self.sql_conf(self._write_conf()):
                df.write.format("write_req_below_one").mode("append").save()
                expected = self._input_tasks(df)
            self.assertEqual(self._read_tasks(d), expected)

    def test_write_num_partitions_and_advisory_size(self):
        with tempfile.TemporaryDirectory(prefix="write_req_both_sizes") as d:
            self._register_write_requirements_source(
                "write_req_both_sizes",
                d,
                distribution=ClusteredDistribution((("key",),)),
                num_partitions=3,
                advisory_size=1024,
            )
            with self.sql_conf(self._write_conf()):
                with self.assertRaises(AnalysisException) as cm:
                    self._write_df().write.format("write_req_both_sizes").mode("append").save()
            self.assertIn("INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_AND_SIZE", str(cm.exception))

    def test_write_empty_distribution(self):
        cases = [
            ("write_req_empty_clustering", ClusteredDistribution(()), "'clustering'"),
            ("write_req_empty_ordering", OrderedDistribution(()), "'ordering'"),
        ]
        for name, distribution, field in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(name, d, distribution=distribution)
                with self.sql_conf(self._write_conf()):
                    with self.assertRaises(AnalysisException) as cm:
                        self._write_df().write.format(name).mode("append").save()
                self.assertIn("DATA_SOURCE_EMPTY_DISTRIBUTION", str(cm.exception))
                self.assertIn(f"empty {field}", str(cm.exception))

    def test_write_invalid_column_path(self):
        # A bare string is a common mistake: a column must be a tuple of name parts.
        cases = [
            (
                "write_req_bad_cluster_column",
                dict(distribution=ClusteredDistribution(("key",))),
                "key",
            ),
            ("write_req_bad_order_column", dict(ordering=[SortOrder("value")]), "value"),
            (
                "write_req_bad_range_column",
                dict(distribution=OrderedDistribution((SortOrder("value"),))),
                "value",
            ),
            ("write_req_empty_order_column", dict(ordering=[SortOrder(())]), ()),
            (
                "write_req_bad_range_column_part",
                dict(distribution=OrderedDistribution((SortOrder(("value", 1)),))),
                ("value", 1),
            ),
        ]
        for name, requirements, column in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(name, d, **requirements)
                with self.sql_conf(self._write_conf()):
                    with self.assertRaises(AnalysisException) as cm:
                        self._write_df().write.format(name).mode("append").save()
                self.assertIn("DATA_SOURCE_INVALID_COLUMN_PATH", str(cm.exception))
                self.assertIn(f"invalid column reference: {column!r}", str(cm.exception))

    def test_write_invalid_distribution_type(self):
        cases = [
            ("write_req_bad_dist", "clustered by key", "an instance of Distribution"),
            ("write_req_base_dist", Distribution(), "one of UnspecifiedDistribution"),
            # A bare string or SortOrder where the field needs a tuple of them.
            (
                "write_req_bad_clustering",
                ClusteredDistribution("key"),
                "a tuple of ColumnPath for 'ClusteredDistribution.clustering'",
            ),
            (
                "write_req_bad_range_ordering",
                OrderedDistribution(SortOrder(("value",))),
                "a tuple of SortOrder for 'OrderedDistribution.ordering'",
            ),
        ]
        for name, distribution, expected in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(prefix=name) as d:
                self._register_write_requirements_source(name, d, distribution=distribution)
                with self.sql_conf(self._write_conf()):
                    with self.assertRaises(AnalysisException) as cm:
                        self._write_df().write.format(name).mode("append").save()
                self.assertIn("DATA_SOURCE_TYPE_MISMATCH", str(cm.exception))
                self.assertIn(f"Expected {expected}", str(cm.exception))

    def test_write_requirements_writer_type_mismatch(self):
        class NotAWriter:
            def write(self, iterator):
                return WriterCommitMessage()

        class NotAWriterDataSource(DataSource):
            @classmethod
            def name(cls):
                return "write_req_not_a_writer"

            def writer(self, schema, overwrite):
                return NotAWriter()

        self.spark.dataSource.register(NotAWriterDataSource)
        with self.sql_conf(self._write_conf()):
            with self.assertRaises(AnalysisException) as cm:
                self._write_df().write.format("write_req_not_a_writer").mode("append").save()
        # Planning asks the writer for its requirements, so it is the first to reject it.
        self.assertIn("write distribution and ordering", str(cm.exception))
        self.assertIn("Expected an instance of DataSourceWriter", str(cm.exception))

    def test_write_unknown_column(self):
        with tempfile.TemporaryDirectory(prefix="write_req_unknown_column") as d:
            self._register_write_requirements_source(
                "write_req_unknown_column", d, distribution=ClusteredDistribution((("nosuch",),))
            )
            with self.sql_conf(self._write_conf()):
                with self.assertRaises(AnalysisException) as cm:
                    self._write_df().write.format("write_req_unknown_column").mode("append").save()
            self.check_error(
                exception=cm.exception,
                errorClass="UNRESOLVED_COLUMN.WITH_SUGGESTION",
                messageParameters={"objectName": "`nosuch`", "proposal": "`key`, `value`"},
            )

    def test_data_source_type_mismatch(self):
        class TestDataSource(DataSource):
            @classmethod
            def name(cls):
                return "test"

            def schema(self):
                return "id int"

            def reader(self, schema):
                return TestReader()

            def writer(self, schema, overwrite):
                return TestWriter()

        class TestReader:
            def partitions(self):
                return []

            def read(self, partition):
                yield (0,)

        class TestWriter:
            def write(self, iterator):
                return WriterCommitMessage()

        self.spark.dataSource.register(TestDataSource)

        with self.assertRaisesRegex(
            AnalysisException,
            r"\[DATA_SOURCE_TYPE_MISMATCH\] Expected an instance of DataSourceReader",
        ):
            self.spark.read.format("test").load().show()

        df = self.spark.range(10)
        with self.assertRaisesRegex(
            AnalysisException,
            r"\[DATA_SOURCE_TYPE_MISMATCH\] Expected an instance of DataSourceWriter",
        ):
            df.write.format("test").mode("append").saveAsTable("test_table")

    def test_decimal_round(self):
        class SimpleDataSource(DataSource):
            @classmethod
            def name(cls) -> str:
                return "simple_decimal"

            def schema(self) -> StructType:
                return StructType(
                    [
                        StructField("i", IntegerType()),
                        StructField("d", DecimalType(38, 18)),
                    ]
                )

            def reader(self, schema: StructType) -> DataSourceReader:
                return SimpleDataSourceReader()

        class SimpleDataSourceReader(DataSourceReader):
            def read(self, partition: InputPartition) -> Iterator[Tuple]:
                yield (1, Decimal(1.234))

        self.spark.dataSource.register(SimpleDataSource)
        df = self.spark.read.format("simple_decimal").load()

        rounded = df.select("d").first().d
        self.assertEqual(rounded, Decimal("1.233999999999999986"))

    def test_data_source_segfault(self):
        import ctypes

        for enabled, expected in [
            (True, "Segmentation fault"),
            (False, "Consider setting .* for the better Python traceback."),
        ]:
            with (
                self.subTest(enabled=enabled),
                self.sql_conf({"spark.sql.execution.pyspark.udf.faulthandler.enabled": enabled}),
            ):
                with self.subTest(worker="pyspark.sql.worker.create_data_source"):

                    class TestDataSource(DataSource):
                        @classmethod
                        def name(cls):
                            return "test"

                        def schema(self):
                            return ctypes.string_at(0)

                    self.spark.dataSource.register(TestDataSource)

                    with self.assertRaisesRegex(Exception, expected):
                        self.spark.read.format("test").load().show()

                with self.subTest(worker="pyspark.worker"):

                    class TestDataSource(DataSource):
                        @classmethod
                        def name(cls):
                            return "test"

                        def schema(self):
                            return "x string"

                        def reader(self, schema):
                            return TestReader2()

                    class TestReader2(DataSourceReader):
                        def read(self, partition):
                            ctypes.string_at(0)
                            yield ("x",)

                    self.spark.dataSource.register(TestDataSource)

                    with self.assertRaisesRegex(Exception, expected):
                        self.spark.read.format("test").load().show()

    @unittest.skipIf(is_remote_only(), "Requires JVM access")
    def test_data_source_reader_with_logging(self):
        logger = logging.getLogger("test_data_source_reader")

        class TestJsonReader(DataSourceReader):
            def __init__(self, options):
                logger.warning(f"TestJsonReader.__init__: {list(options)}")
                self.options = options

            def partitions(self):
                logger.warning("TestJsonReader.partitions")
                return super().partitions()

            def read(self, partition):
                logger.warning(f"TestJsonReader.read: {partition}")
                path = self.options.get("path")
                if path is None:
                    raise Exception("path is not specified")
                with open(path, "r") as file:
                    for line in file.readlines():
                        if line.strip():
                            data = json.loads(line)
                            yield data.get("name"), data.get("age")

        class TestJsonDataSource(DataSource):
            def __init__(self, options):
                super().__init__(options)
                logger.warning(f"TestJsonDataSource.__init__: {list(options)}")

            @classmethod
            def name(cls):
                logger.warning("TestJsonDataSource.name")
                return "my-json"

            def schema(self):
                logger.warning("TestJsonDataSource.schema")
                return "name STRING, age INT"

            def reader(self, schema) -> "DataSourceReader":
                logger.warning(f"TestJsonDataSource.reader: {schema.fieldNames()}")
                return TestJsonReader(self.options)

        self.spark.dataSource.register(TestJsonDataSource)
        path1 = os.path.join(SPARK_HOME, "python/test_support/sql/people.json")

        with self.sql_conf({"spark.sql.pyspark.worker.logging.enabled": "true"}):
            assertDataFrameEqual(
                self.spark.read.format("my-json").load(path1),
                [
                    Row(name="Michael", age=None),
                    Row(name="Andy", age=30),
                    Row(name="Justin", age=19),
                ],
            )

            # Worker logs are captured asynchronously from the worker's stdout and only
            # become visible once the trailing block is flushed, so they may not all be
            # present immediately after the query completes. Poll until they show up.
            @eventually(timeout=5, catch_assertions=True)
            def check_logs():
                logs = self.spark.tvf.python_worker_logs()

                assertDataFrameEqual(
                    logs.select("level", "msg", "context", "logger"),
                    [
                        Row(
                            level="WARNING",
                            msg=msg,
                            context=context,
                            logger="test_data_source_reader",
                        )
                        for msg, context in [
                            (
                                "TestJsonDataSource.__init__: ['path']",
                                {"class_name": "TestJsonDataSource", "func_name": "__init__"},
                            ),
                            (
                                "TestJsonDataSource.name",
                                {"class_name": "TestJsonDataSource", "func_name": "name"},
                            ),
                            (
                                "TestJsonDataSource.schema",
                                {"class_name": "TestJsonDataSource", "func_name": "schema"},
                            ),
                            (
                                "TestJsonDataSource.reader: ['name', 'age']",
                                {"class_name": "TestJsonDataSource", "func_name": "reader"},
                            ),
                            (
                                "TestJsonReader.__init__: ['path']",
                                {"class_name": "TestJsonDataSource", "func_name": "reader"},
                            ),
                            (
                                "TestJsonReader.partitions",
                                {"class_name": "TestJsonReader", "func_name": "partitions"},
                            ),
                            (
                                "TestJsonReader.read: InputPartition(value=None)",
                                {"class_name": "TestJsonReader", "func_name": "read"},
                            ),
                        ]
                    ],
                )

            check_logs()

    @unittest.skipIf(is_remote_only(), "Requires JVM access")
    def test_data_source_reader_pushdown_with_logging(self):
        logger = logging.getLogger("test_data_source_reader_pushdown")

        class TestJsonReader(DataSourceReader):
            def __init__(self, options):
                logger.warning(f"TestJsonReader.__init__: {list(options)}")
                self.options = options

            def pushFilters(self, filters):
                logger.warning(f"TestJsonReader.pushFilters: {filters}")
                return super().pushFilters(filters)

            def partitions(self):
                logger.warning("TestJsonReader.partitions")
                return super().partitions()

            def read(self, partition):
                logger.warning(f"TestJsonReader.read: {partition}")
                path = self.options.get("path")
                if path is None:
                    raise Exception("path is not specified")
                with open(path, "r") as file:
                    for line in file.readlines():
                        if line.strip():
                            data = json.loads(line)
                            yield data.get("name"), data.get("age")

        class TestJsonDataSource(DataSource):
            def __init__(self, options):
                super().__init__(options)
                logger.warning(f"TestJsonDataSource.__init__: {list(options)}")

            @classmethod
            def name(cls):
                logger.warning("TestJsonDataSource.name")
                return "my-json"

            def schema(self):
                logger.warning("TestJsonDataSource.schema")
                return "name STRING, age INT"

            def reader(self, schema) -> "DataSourceReader":
                logger.warning(f"TestJsonDataSource.reader: {schema.fieldNames()}")
                return TestJsonReader(self.options)

        self.spark.dataSource.register(TestJsonDataSource)
        path1 = os.path.join(SPARK_HOME, "python/test_support/sql/people.json")

        with self.sql_conf(
            {
                "spark.sql.python.filterPushdown.enabled": "true",
                "spark.sql.pyspark.worker.logging.enabled": "true",
            }
        ):
            assertDataFrameEqual(
                self.spark.read.format("my-json").load(path1).filter("age is not null"),
                [
                    Row(name="Andy", age=30),
                    Row(name="Justin", age=19),
                ],
            )

            # Worker logs are captured asynchronously from the worker's stdout and only
            # become visible once the trailing block is flushed, so they may not all be
            # present immediately after the query completes. Poll until they show up.
            @eventually(timeout=5, catch_assertions=True)
            def check_logs():
                logs = self.spark.tvf.python_worker_logs()

                assertDataFrameEqual(
                    logs.select("level", "msg", "context", "logger"),
                    [
                        Row(
                            level="WARNING",
                            msg=msg,
                            context=context,
                            logger="test_data_source_reader_pushdown",
                        )
                        for msg, context in [
                            (
                                "TestJsonDataSource.__init__: ['path']",
                                {"class_name": "TestJsonDataSource", "func_name": "__init__"},
                            ),
                            (
                                "TestJsonDataSource.name",
                                {"class_name": "TestJsonDataSource", "func_name": "name"},
                            ),
                            (
                                "TestJsonDataSource.schema",
                                {"class_name": "TestJsonDataSource", "func_name": "schema"},
                            ),
                            (
                                "TestJsonDataSource.reader: ['name', 'age']",
                                {"class_name": "TestJsonDataSource", "func_name": "reader"},
                            ),
                            (
                                "TestJsonReader.pushFilters: [IsNotNull(attribute=('age',))]",
                                {"class_name": "TestJsonReader", "func_name": "pushFilters"},
                            ),
                            (
                                "TestJsonReader.__init__: ['path']",
                                {"class_name": "TestJsonDataSource", "func_name": "reader"},
                            ),
                            (
                                "TestJsonReader.partitions",
                                {"class_name": "TestJsonReader", "func_name": "partitions"},
                            ),
                            (
                                "TestJsonReader.read: InputPartition(value=None)",
                                {"class_name": "TestJsonReader", "func_name": "read"},
                            ),
                        ]
                    ],
                )

            check_logs()

    @unittest.skipIf(is_remote_only(), "Requires JVM access")
    def test_data_source_writer_with_logging(self):
        logger = logging.getLogger("test_datasource_writer")

        @dataclass
        class TestCommitMessage(WriterCommitMessage):
            count: int

        class TestJsonWriter(DataSourceWriter):
            def __init__(self, options):
                logger.warning(f"TestJsonWriter.__init__: {list(options)}")
                self.options = options
                self.path = self.options.get("path")

            def write(self, iterator):
                from pyspark import TaskContext

                if self.options.get("abort", None):
                    logger.warning("TestJsonWriter.write: abort test")
                    raise Exception("abort test")

                context = TaskContext.get()
                output_path = os.path.join(self.path, f"{context.partitionId()}.json")
                count = 0
                rows = []
                with open(output_path, "w") as file:
                    for row in iterator:
                        count += 1
                        rows.append(row.asDict())
                        file.write(json.dumps(row.asDict()) + "\n")

                logger.warning(f"TestJsonWriter.write: {count}, {rows}")

                return TestCommitMessage(count=count)

            def commit(self, messages):
                total_count = sum(message.count for message in messages)
                with open(os.path.join(self.path, "_success.txt"), "w") as file:
                    file.write(f"count: {total_count}\n")

                logger.warning(f"TestJsonWriter.commit: {total_count}")

            def abort(self, messages):
                with open(os.path.join(self.path, "_failed.txt"), "w") as file:
                    file.write("failed")

                logger.warning("TestJsonWriter.abort")

        class TestJsonDataSource(DataSource):
            @classmethod
            def name(cls):
                logger.warning("TestJsonDataSource.name")
                return "my-json"

            def writer(self, schema, overwrite):
                logger.warning(f"TestJsonDataSource.writer: {schema.fieldNames(), {overwrite}}")
                return TestJsonWriter(self.options)

        # Register the data source
        self.spark.dataSource.register(TestJsonDataSource)

        with tempfile.TemporaryDirectory(prefix="test_datasource_write_logging") as d:
            with self.sql_conf({"spark.sql.pyspark.worker.logging.enabled": "true"}):
                # Create a simple DataFrame and write it using our custom datasource
                df = self.spark.createDataFrame(
                    [("Charlie", 35), ("Diana", 28)], "name STRING, age INT"
                ).repartitionByRange(2, "age")
                df.write.format("my-json").mode("overwrite").save(d)

                # Verify the write worked by checking the success file
                with open(os.path.join(d, "_success.txt"), "r") as file:
                    text = file.read()
                self.assertEqual(text, "count: 2\n")

                with self.assertRaises(Exception, msg="abort test"):
                    df.write.format("my-json").mode("append").option("abort", "true").save(d)

                # Worker logs are captured asynchronously from the worker's stdout and only
                # become visible once the trailing block is flushed, so they may not all be
                # present immediately after the query completes. Poll until they show up.
                @eventually(timeout=5, catch_assertions=True)
                def check_logs():
                    logs = self.spark.tvf.python_worker_logs()

                    # We could get either 1 or 2 "TestJsonWriter.write: abort test" logs because
                    # the operation is time sensitive. When the first partition gets aborted,
                    # the executor will cancel the rest of the tasks. Whether we are able to get
                    # the second log depends on whether the second partition starts before the
                    # cancellation. When we use simple worker, the second log is often missing
                    # because the spawn overhead is large.
                    non_abort_logs = logs.select("level", "msg", "context", "logger").filter(
                        "msg != 'TestJsonWriter.write: abort test'"
                    )
                    abort_logs = logs.select("level", "msg", "context", "logger").filter(
                        "msg == 'TestJsonWriter.write: abort test'"
                    )
                    assertDataFrameEqual(
                        non_abort_logs,
                        [
                            Row(
                                level="WARNING",
                                msg=msg,
                                context=context,
                                logger="test_datasource_writer",
                            )
                            for msg, context in [
                                (
                                    "TestJsonDataSource.name",
                                    {"class_name": "TestJsonDataSource", "func_name": "name"},
                                ),
                                (
                                    "TestJsonDataSource.writer: (['name', 'age'], {True})",
                                    {"class_name": "TestJsonDataSource", "func_name": "writer"},
                                ),
                                (
                                    "TestJsonWriter.__init__: ['path']",
                                    {"class_name": "TestJsonDataSource", "func_name": "writer"},
                                ),
                                (
                                    "TestJsonWriter.write: 1, [{'name': 'Diana', 'age': 28}]",
                                    {"class_name": "TestJsonWriter", "func_name": "write"},
                                ),
                                (
                                    "TestJsonWriter.write: 1, [{'name': 'Charlie', 'age': 35}]",
                                    {"class_name": "TestJsonWriter", "func_name": "write"},
                                ),
                                (
                                    "TestJsonWriter.commit: 2",
                                    {"class_name": "TestJsonWriter", "func_name": "commit"},
                                ),
                                (
                                    "TestJsonDataSource.name",
                                    {"class_name": "TestJsonDataSource", "func_name": "name"},
                                ),
                                (
                                    "TestJsonDataSource.writer: (['name', 'age'], {False})",
                                    {"class_name": "TestJsonDataSource", "func_name": "writer"},
                                ),
                                (
                                    "TestJsonWriter.__init__: ['abort', 'path']",
                                    {"class_name": "TestJsonDataSource", "func_name": "writer"},
                                ),
                                (
                                    "TestJsonWriter.abort",
                                    {"class_name": "TestJsonWriter", "func_name": "abort"},
                                ),
                            ]
                        ],
                    )
                    assertDataFrameEqual(
                        abort_logs.dropDuplicates(["msg"]),
                        [
                            Row(
                                level="WARNING",
                                msg="TestJsonWriter.write: abort test",
                                context={"class_name": "TestJsonWriter", "func_name": "write"},
                                logger="test_datasource_writer",
                            )
                        ],
                    )

                check_logs()

    def test_data_source_perf_profiler(self):
        with self.sql_conf({"spark.sql.pyspark.dataSource.profiler": "perf"}):
            self.test_custom_json_data_source_read()
            with contextlib.redirect_stdout(io.StringIO()) as stdout_io:
                self.spark.profile.show(type="perf")
            self.spark.profile.clear()
            stdout = stdout_io.getvalue()
            self.assertIn("Profile of create_data_source", stdout)
            self.assertIn("Profile of plan_data_source_read", stdout)
            self.assertIn("ncalls", stdout)
            self.assertIn("tottime", stdout)
            # We should also found UDF profile results for data source read
            self.assertIn("UDF<id=", stdout)

    @unittest.skipIf(
        "COVERAGE_PROCESS_START" in os.environ, "Fails with coverage enabled, skipping for now."
    )
    @unittest.skipIf(not has_memory_profiler, "Must have memory-profiler installed.")
    def test_data_source_memory_profiler(self):
        with self.sql_conf({"spark.sql.pyspark.dataSource.profiler": "memory"}):
            self.test_custom_json_data_source_read()
            with contextlib.redirect_stdout(io.StringIO()) as stdout_io:
                self.spark.profile.show(type="memory")
            self.spark.profile.clear()
            stdout = stdout_io.getvalue()
            self.assertIn("Profile of create_data_source", stdout)
            self.assertIn("Profile of plan_data_source_read", stdout)
            self.assertIn("Mem usage", stdout)
            # We should also found UDF profile results for data source read
            self.assertIn("UDF<id=", stdout)

    def test_data_source_read_with_udf_perf_profiler(self):
        """udf profiler config should not enable data source profiling"""
        with self.sql_conf({"spark.sql.pyspark.udf.profiler": "perf"}):
            self.test_custom_json_data_source_read()
            with contextlib.redirect_stdout(io.StringIO()) as stdout_io:
                self.spark.profile.show(type="perf")
            self.spark.profile.clear()
            stdout = stdout_io.getvalue()
            self.assertEqual(stdout, "")


class PythonDataSourceTests(BasePythonDataSourceTestsMixin, ReusedSQLTestCase): ...


class PythonDataSourceTestsWithSimpleWorker(PythonDataSourceTests):
    @classmethod
    def conf(self):
        return super().conf().set("spark.python.use.daemon", "false")

    # Simple Worker is super slow because there's no reuse of workers
    # so we skip some tests that create many workers

    def test_filter_type(self):
        pass

    def test_unsupported_filter(self):
        pass

    def test_filter_value_type(self):
        pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
