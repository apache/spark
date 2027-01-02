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
import json
import os
import tempfile
import time

from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
from pyspark.sql.streaming.datasource import SupportsRealTimeMode
from pyspark.sql.tests.test_python_streaming_datasource import (
    BasePythonStreamingDataSourceTestsMixin,
)
from pyspark.testing.connectutils import ReusedConnectTestCase
from pyspark.testing.utils import eventually


class PythonStreamingDataSourceParityTests(
    BasePythonStreamingDataSourceTestsMixin, ReusedConnectTestCase
):
    pass


class _RtmReader(DataSourceStreamReader, SupportsRealTimeMode):
    def initialOffset(self):
        return {"0": 0}

    def planInputPartitions(self, start):
        return [InputPartition(start["0"])]

    def open(self, partition):
        self.next = partition.value

    def poll(self, timeout):
        time.sleep(min(timeout, 0.05))
        rows = [(self.next + i,) for i in (1, 2)]
        self.next += 2
        return iter(rows), self.next


class _RtmConnectSource(DataSource):
    @classmethod
    def name(cls):
        return "test_rtm_connect_source"

    def schema(self):
        return "id INT"

    def streamReader(self, schema):
        return _RtmReader()


class PythonStreamingDataSourceRealTimeParityTests(ReusedConnectTestCase):
    def test_real_time_python_source_writes_rows_through_foreach(self):
        from pyspark.sql.functions import udf

        # Starts Python workers before the real-time query so the bounded wait measures the
        # real-time path.
        self.spark.range(4).select(udf(lambda x: x, "long")("id")).collect()
        self.spark.dataSource.register(_RtmConnectSource)
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "rows.jsonl")
            open(out, "w").close()

            def write_row(row, path=out):
                with open(path, "a") as f:
                    f.write(json.dumps({"id": row.id}) + "\n")

            with self.sql_conf({"spark.sql.streaming.realTimeMode.minBatchDuration": "5000ms"}):
                q = (
                    self.spark.readStream.format("test_rtm_connect_source")
                    .load()
                    .writeStream.outputMode("update")
                    .foreach(write_row)
                    .trigger(realTime="5 seconds")
                    .start()
                )
                try:

                    def condition():
                        error = q.exception()
                        if error is not None:
                            raise error
                        with open(out) as f:
                            complete = f.read().split("\n")[:-1]
                        self.assertGreaterEqual(len(complete), 10)
                        return True

                    eventually(timeout=30, catch_assertions=True)(condition)()
                finally:
                    q.stop()
            with open(out) as f:
                ids = sorted(json.loads(line)["id"] for line in f.read().splitlines())
            self.assertGreaterEqual(len(ids), 10)
            self.assertEqual(ids, list(range(1, len(ids) + 1)))
            self.assertFalse(q.isActive)
            self.assertIsNone(q.exception())
            self.assertEqual(self.spark.streams.active, [])


if __name__ == "__main__":
    from pyspark.testing import main

    main()
