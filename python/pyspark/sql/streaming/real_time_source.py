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

import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, Callable, Tuple

import pyarrow as pa

from pyspark.errors import PySparkTypeError

if TYPE_CHECKING:
    from pyspark.sql.datasource import InputPartition
    from pyspark.sql.streaming.datasource import SupportsRealTimeMode


class _RealTimePartitionReader:
    def __init__(
        self,
        reader: "SupportsRealTimeMode",
        partition: "InputPartition",
        start: Any,
        batch_delay_ns: int = 10_000_000,
    ) -> None:
        self.reader = reader
        self.offset = start
        self.reader.open(partition, start)
        self.batch_delay_seconds = batch_delay_ns / 1_000_000_000.0

    def poll(self, timeout_ms: float) -> Tuple[Iterator[Tuple], Any]:
        result = self.reader.poll(timeout_ms / 1000.0)
        if not isinstance(result, tuple) or len(result) != 2:
            raise PySparkTypeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an (iterator, offset) tuple",
                    "actual": type(result).__name__,
                },
            )
        records, offset = result
        if not isinstance(records, Iterator):
            raise PySparkTypeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an iterator of records",
                    "actual": type(records).__name__,
                },
            )
        return records, offset

    def pollBatch(
        self,
        timeout_ms: int,
        max_records: int,
        authorize_next_poll: Callable[[], int],
    ) -> Iterator[Tuple]:
        deadline = time.monotonic() + min(
            max(timeout_ms / 1000.0, 0.0),
            self.batch_delay_seconds,
        )

        def records() -> Iterator[Tuple]:
            num_records = 0
            latest_offset = None
            first_poll = True
            while num_records < max_records:
                now = time.monotonic()
                if not first_poll and now >= deadline:
                    break
                remaining_ms = max(0.0, deadline - now) * 1000.0
                if not first_poll:
                    authorized_ms = authorize_next_poll()
                    if authorized_ms <= 0:
                        break
                    remaining_ms = min(
                        authorized_ms, max(0.0, deadline - time.monotonic()) * 1000.0
                    )
                first_poll = False
                poll_records, offset = self.poll(remaining_ms)
                for record in poll_records:
                    num_records += record.num_rows if isinstance(record, pa.RecordBatch) else 1
                    yield record
                latest_offset = offset
            self.offset = latest_offset

        return records()

    def close(self) -> None:
        self.reader.close()
