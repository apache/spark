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

import random
import shutil
import string
import sys
import tempfile
import unittest
from decimal import Decimal

from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    FileRef,
    FileType,
    LongType,
    Row,
    SqlObjectType,
    StringType,
    StructField,
    StructType,
)
from pyspark.testing.sqlutils import ReusedSQLTestCase
from pyspark.testing.utils import (
    assertDataFrameEqual,
    eventually,
    have_pandas,
    have_pyarrow,
    pandas_requirement_message,
    pyarrow_requirement_message,
)

if have_pandas:
    import pandas as pd

if have_pyarrow:
    import pyarrow as pa  # noqa: F401


@unittest.skipIf(
    not have_pandas or not have_pyarrow,
    pandas_requirement_message or pyarrow_requirement_message,
)
class GroupedApplyInPandasWithStateTestsMixin:
    @classmethod
    def conf(cls):
        cfg = super().conf()
        cfg.set("spark.sql.shuffle.partitions", "5")
        return cfg

    def _test_apply_in_pandas_with_state_basic(self, func, check_results, output_type=None):
        if output_type is None:
            output_type = StructType(
                [StructField("key", StringType()), StructField("countAsString", StringType())]
            )

        input_path = tempfile.mkdtemp()

        def prepare_test_resource():
            with open(input_path + "/text-test.txt", "w") as fw:
                fw.write("hello\n")
                fw.write("this\n")

        prepare_test_resource()

        df = self.spark.readStream.format("text").load(input_path)

        for q in self.spark.streams.active:
            q.stop()
        self.assertTrue(df.isStreaming)

        state_type = StructType([StructField("c", LongType())])

        q = (
            df.groupBy(df["value"])
            .applyInPandasWithState(
                func, output_type, state_type, "Update", GroupStateTimeout.NoTimeout
            )
            .writeStream.queryName("this_query")
            .foreachBatch(check_results)
            .outputMode("update")
            .start()
        )

        try:
            self.assertEqual(q.name, "this_query")
            self.assertTrue(q.isActive)
            q.processAllAvailable()
            self.assertTrue(q.exception() is None)
        finally:
            q.stop()
            shutil.rmtree(input_path, ignore_errors=True)

    def test_apply_in_pandas_with_state_basic(self):
        def func(key, pdf_iter, state):
            assert isinstance(state, GroupState)

            total_len = 0
            for pdf in pdf_iter:
                total_len += len(pdf)

            state.update((total_len,))
            assert state.get[0] == 1
            yield pd.DataFrame({"key": [key[0]], "countAsString": [str(total_len)]})

        def check_results(batch_df, _):
            assert set(batch_df.sort("key").collect()) == {
                Row(key="hello", countAsString="1"),
                Row(key="this", countAsString="1"),
            }

        self._test_apply_in_pandas_with_state_basic(func, check_results)

    def test_apply_in_pandas_with_state_below_sort_merge_join(self):
        # SPARK-63433: a compatibility test. A sort-merge join with a static left side does not
        # read its right child in a shuffle partition in which the static side has no rows. The
        # shuffle between the stateful operator and the join gives the operator its own stage here,
        # so the test passes without the change of SPARK-63433. It keeps the result of this
        # query shape checked: the stateful operator must still process its input and commit its
        # state, so that the next micro-batch succeeds.
        output_type = StructType(
            [StructField("key", StringType()), StructField("countAsString", StringType())]
        )
        state_type = StructType([StructField("c", LongType())])

        def func(key, pdf_iter, state):
            total_len = state.get[0] if state.exists else 0
            for pdf in pdf_iter:
                total_len += len(pdf)
            state.update((total_len,))
            yield pd.DataFrame({"key": [key[0]], "countAsString": [str(total_len)]})

        # The function runs in the server process in Spark Connect, so it asserts the result
        # itself, and the query fails when an assertion fails.
        def check_results(batch_df, batch_id):
            rows = sorted(tuple(row) for row in batch_df.collect())
            assert rows == [("hello", 100, "hello", str(batch_id + 1))], (batch_id, rows)

        input_path = tempfile.mkdtemp()
        for q in self.spark.streams.active:
            q.stop()

        def write_input(file_name):
            with open(input_path + "/" + file_name, "w") as fw:
                fw.write("hello\n")

        # The static side has one key, so most of the 5 shuffle partitions of it are empty. The
        # broadcast threshold is off so that the planner picks a sort-merge join.
        static_df = self.spark.createDataFrame([("hello", 100)], "sk string, sv int")
        with self.sql_conf({"spark.sql.autoBroadcastJoinThreshold": "-1"}):
            df = self.spark.readStream.format("text").load(input_path)
            stateful_df = df.groupBy(df["value"]).applyInPandasWithState(
                func, output_type, state_type, "Update", GroupStateTimeout.NoTimeout
            )
            q = (
                static_df.join(stateful_df, static_df["sk"] == stateful_df["key"])
                .writeStream.foreachBatch(check_results)
                .outputMode("update")
                .start()
            )
            try:
                write_input("first.txt")
                q.processAllAvailable()
                write_input("second.txt")
                q.processAllAvailable()
                self.assertTrue(q.exception() is None)
                self.assertEqual(q.lastProgress["batchId"], 1)
            finally:
                q.stop()
                shutil.rmtree(input_path, ignore_errors=True)

    def test_apply_in_pandas_with_state_object_type(self):
        obj = SqlObjectType([StructField("a", LongType()), StructField("b", StringType())])
        output_type = StructType(
            [
                StructField("key", StringType()),
                StructField("o", obj),
                StructField("arr", ArrayType(obj)),
            ]
        )

        def func(key, pdf_iter, state):
            state.update((sum(len(pdf) for pdf in pdf_iter),))
            value = {"a": state.get[0], "b": key[0]}
            yield pd.DataFrame({"key": [key[0]], "o": [value], "arr": [[value]]})

        def check_results(batch_df, _):
            assert batch_df.schema == output_type
            assert batch_df.sort("key").collect() == [
                Row(key=key, o=Row(a=1, b=key), arr=[Row(a=1, b=key)]) for key in ("hello", "this")
            ]

        with self.sql_conf({"spark.sql.objectType.enabled": True}):
            self._test_apply_in_pandas_with_state_basic(func, check_results, output_type)

    def test_apply_in_pandas_with_state_basic_no_state(self):
        def func(key, pdf_iter, state):
            assert isinstance(state, GroupState)
            # 2 data rows
            yield pd.DataFrame({"key": [key[0], "foo"], "countAsString": ["100", "222"]})

        def check_results(batch_df, _):
            assert set(batch_df.sort("key").collect()) == {
                Row(key="hello", countAsString="100"),
                Row(key="this", countAsString="100"),
                Row(key="foo", countAsString="222"),
            }

        self._test_apply_in_pandas_with_state_basic(func, check_results)

    def test_apply_in_pandas_with_state_basic_no_state_no_data(self):
        def func(key, pdf_iter, state):
            assert isinstance(state, GroupState)
            # 2 data rows
            yield pd.DataFrame({"key": [], "countAsString": []})

        def check_results(batch_df, _):
            assert len(set(batch_df.sort("key").collect())) == 0

        self._test_apply_in_pandas_with_state_basic(func, check_results)

    def test_apply_in_pandas_with_state_basic_more_data(self):
        # Test data rows returned are more or fewer than state.
        def func(key, pdf_iter, state):
            state.update((1,))
            assert isinstance(state, GroupState)
            # 3 rows
            yield pd.DataFrame(
                {"key": [key[0], "foo", key[0] + "_2"], "countAsString": ["1", "666", "2"]}
            )

        def check_results(batch_df, _):
            assert set(batch_df.sort("key").collect()) == {
                Row(key="hello", countAsString="1"),
                Row(key="foo", countAsString="666"),
                Row(key="hello_2", countAsString="2"),
                Row(key="this", countAsString="1"),
                Row(key="this_2", countAsString="2"),
            }

        self._test_apply_in_pandas_with_state_basic(func, check_results)

    def test_apply_in_pandas_with_state_basic_fewer_data(self):
        # Test data rows returned are more or fewer than state.
        def func(key, pdf_iter, state):
            state.update((1,))
            assert isinstance(state, GroupState)
            yield pd.DataFrame({"key": [], "countAsString": []})

        def check_results(batch_df, _):
            assert len(set(batch_df.sort("key").collect())) == 0

        self._test_apply_in_pandas_with_state_basic(func, check_results)

    def test_apply_in_pandas_with_state_basic_with_null(self):
        def func(key, pdf_iter, state):
            assert isinstance(state, GroupState)

            total_len = 0
            for pdf in pdf_iter:
                total_len += len(pdf)

            state.update((total_len,))
            assert state.get[0] == 1
            yield pd.DataFrame({"key": [None], "countAsString": [str(total_len)]})

        def check_results(batch_df, _):
            assert set(batch_df.sort("key").collect()) == {Row(key=None, countAsString="1")}

        self._test_apply_in_pandas_with_state_basic(func, check_results)

    def test_apply_in_pandas_with_state_output_batch_slicing(self):
        # The worker packs the data rows (5 per group) and state rows (1 per group) of the groups
        # in a partition into one output batch. Its data and state counts cover the whole batch,
        # so it must not be sliced by the configs below.
        def func(key, pdf_iter, state):
            state.update((1,))
            yield pd.DataFrame(
                {"key": [f"{key[0]}_{i}" for i in range(5)], "countAsString": list("01234")}
            )

        expected = [
            Row(key=f"{k}_{i}", countAsString=str(i)) for k in ["hello", "this"] for i in range(5)
        ]

        def check_results(batch_df, _):
            assertDataFrameEqual(batch_df, expected)

        for conf in [
            {"spark.sql.execution.arrow.maxRecordsPerOutputBatch": "3"},
            {"spark.sql.execution.arrow.maxBytesPerOutputBatch": "3"},
        ]:
            with self.subTest(conf=conf), self.sql_conf(conf):
                self._test_apply_in_pandas_with_state_basic(func, check_results)

    def test_apply_in_pandas_with_state_python_worker_random_failure(self):
        input_path = tempfile.mkdtemp()
        output_path = tempfile.mkdtemp()
        checkpoint_loc = tempfile.mkdtemp()

        shutil.rmtree(output_path)
        shutil.rmtree(checkpoint_loc)

        def prepare_test_resource():
            data_range = list(string.ascii_lowercase)
            for i in range(5):
                picked_data = [
                    data_range[random.randrange(0, len(data_range) - 1)] for x in range(100)
                ]

                with open(input_path + "/part-%i.txt" % i, "w") as fw:
                    for data in picked_data:
                        fw.write(data + "\n")

        def run_query():
            df = (
                self.spark.readStream.format("text")
                .option("maxFilesPerTrigger", "1")
                .load(input_path)
            )

            for q in self.spark.streams.active:
                q.stop()
            self.assertTrue(df.isStreaming)

            output_type = StructType(
                [StructField("value", StringType()), StructField("count", LongType())]
            )
            state_type = StructType([StructField("cnt", LongType())])

            def func(key, pdf_iter, state):
                assert isinstance(state, GroupState)

                # user function call will happen at most 26 times
                # should be huge enough to not trigger kill in every batches
                # but should be also reasonable to trigger kill multiple times across batches
                if random.randrange(30) == 1:
                    sys.exit(1)

                count = state.getOption
                if count is None:
                    count = 0
                else:
                    count = count[0]

                for pdf in pdf_iter:
                    count += len(pdf)

                state.update((count,))
                yield pd.DataFrame({"value": [key[0]], "count": [count]})

            query = (
                df.groupBy(df["value"])
                .applyInPandasWithState(
                    func, output_type, state_type, "Append", GroupStateTimeout.NoTimeout
                )
                .writeStream.queryName("this_query")
                .format("json")
                .outputMode("append")
                .option("path", output_path)
                .option("checkpointLocation", checkpoint_loc)
                .start()
            )

            return query

        prepare_test_resource()

        expected = (
            self.spark.read.format("text")
            .load(input_path)
            .groupBy("value")
            .count()
            .sort("value")
            .collect()
        )

        q = run_query()
        self.assertEqual(q.name, "this_query")
        self.assertTrue(q.isActive)

        def assert_test():
            nonlocal q
            if not q.isActive:
                print("query has been terminated, rerunning query...")

                # rerunning query as the query may have been killed by killed python worker
                q = run_query()

                self.assertEqual(q.name, "this_query")
                self.assertTrue(q.isActive)

            curr_status = q.status
            if not curr_status["isDataAvailable"] and not curr_status["isTriggerActive"]:
                # The query is active but not running due to no further data available
                # Check the output now.
                result = (
                    self.spark.read.schema("value string, count int")
                    .format("json")
                    .load(output_path)
                    .groupBy("value")
                    .max("count")
                    .selectExpr("value", "`max(count)` AS count")
                    .sort("value")
                    .collect()
                )

                return result == expected
            else:
                # still processing the data, defer checking the output.
                return False

        try:
            eventually(timeout=120)(assert_test)()
        finally:
            q.stop()

    def test_apply_in_pandas_with_state_int_to_decimal_coercion(self):
        def func(key, pdf_iter, state):
            assert isinstance(state, GroupState)
            yield pd.DataFrame({"key": [key[0]], "decimal_sum": [1]})

        def check_results(batch_df, _):
            assert set(batch_df.sort("key").collect()) == {
                Row(key="hello", decimal_sum=Decimal("1.00")),
                Row(key="this", decimal_sum=Decimal("1.00")),
            }, "Decimal coercion failed: " + str(batch_df.sort("key").collect())

        output_type = StructType(
            [StructField("key", StringType()), StructField("decimal_sum", DecimalType(10, 2))]
        )

        with self.sql_conf(
            {"spark.sql.execution.pythonUDF.pandas.intToDecimalCoercionEnabled": True}
        ):
            self._test_apply_in_pandas_with_state_basic(func, check_results, output_type)

    def _run_file_query(self, func, output_type, input_has_file):
        """Runs `func` over two keys and returns the rows of the memory sink, sorted by key."""
        input_path = tempfile.mkdtemp()
        with open(input_path + "/text-test.txt", "w") as fw:
            fw.write("a\nb\n")
        df = self.spark.readStream.format("text").load(input_path)
        if input_has_file:
            df = df.selectExpr(
                "value AS k",
                "CAST(named_struct('uri', concat('s3://b/', value), 'offset', CAST(1 AS BIGINT), "
                "'size', CAST(10 AS BIGINT), 'content_type', 'text/plain', "
                "'checksum', 'MD5:abc') AS FILE) AS f",
            )
        else:
            df = df.selectExpr("value AS k")
        name = "file_out_" + str(abs(hash(input_path)))
        q = (
            df.groupBy("k")
            .applyInPandasWithState(
                func,
                output_type,
                StructType([StructField("c", LongType())]),
                "Update",
                GroupStateTimeout.NoTimeout,
            )
            .writeStream.queryName(name)
            .format("memory")
            .outputMode("update")
            .start()
        )
        try:
            q.processAllAvailable()
            self.assertIsNone(q.exception())
            return self.spark.table(name).sort("k").collect()
        finally:
            q.stop()
            shutil.rmtree(input_path, ignore_errors=True)

    def test_apply_in_pandas_with_state_file_in_input(self):
        def func(key, pdf_iter, state):
            for pdf in pdf_iter:
                v = pdf["f"].iloc[0]
                yield pd.DataFrame({"k": [key[0]], "t": [type(v).__name__], "r": [repr(v)]})

        with self.sql_conf({"spark.sql.fileType.enabled": True}):
            rows = self._run_file_query(func, "k string, t string, r string", True)
        expected = [
            (k, "FileRef", repr(FileRef("s3://b/" + k, 1, 10, "text/plain", "MD5:abc")))
            for k in ["a", "b"]
        ]
        self.assertEqual([tuple(r) for r in rows], expected)

    def test_apply_in_pandas_with_state_file_in_output(self):
        ref = FileRef("s3://x/y", 0, 5, "t", "MD5:z")
        as_dict = {
            "uri": "s3://x/y",
            "offset": 0,
            "size": 5,
            "content_type": "t",
            "checksum": "MD5:z",
        }
        for file_type in [FileType(), FileType.external()]:
            for value in [ref, as_dict]:

                def func(key, pdf_iter, state, value=value):
                    for _ in pdf_iter:
                        pass
                    yield pd.DataFrame({"k": [key[0]], "f": [value]})

                output_type = StructType(
                    [StructField("k", StringType()), StructField("f", file_type)]
                )
                with self.subTest(file_type=file_type, value=type(value).__name__):
                    with self.sql_conf({"spark.sql.fileType.enabled": True}):
                        rows = self._run_file_query(func, output_type, False)
                    self.assertEqual([tuple(r) for r in rows], [("a", ref), ("b", ref)])
                    self.assertEqual(rows[0].f.uri, "s3://x/y")


class GroupedApplyInPandasWithStateTests(
    GroupedApplyInPandasWithStateTestsMixin, ReusedSQLTestCase
):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
