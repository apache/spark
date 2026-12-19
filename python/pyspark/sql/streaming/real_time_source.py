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
from typing import TYPE_CHECKING, Any, Tuple

from pyspark.errors import PySparkTypeError

if TYPE_CHECKING:
    from pyspark.sql.datasource import InputPartition
    from pyspark.sql.streaming.datasource import SupportsRealTimeMode


class _RealTimePartitionReader:
    def __init__(
        self,
        reader: "SupportsRealTimeMode",
        partition: "InputPartition",
        batch_delay_ns: int = 10_000_000,
    ) -> None:
        self.reader = reader
        self.offset: Any = None
        self.polled = False
        self.reader.open(partition)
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

    def windowDeadline(self, budget_ms: int) -> float:
        """
        Returns the monotonic deadline of the window that starts when the JVM's budget is
        received. The window is at most the configured batch delay and at most the budget.
        """
        return time.monotonic() + min(budget_ms / 1000.0, self.batch_delay_seconds)

    def pollBatch(self, deadline: float) -> Iterator[Tuple]:
        """
        Polls until the fixed monotonic deadline of one window, without asking the JVM again.

        A poll is admitted only while time remains, and each poll's timeout is the time left
        until the deadline. A zero batch delay admits exactly one poll without waiting. An
        admitted poll's records are always drained, even after the deadline. The JVM's later
        stop and deadline decisions are not seen inside the window.

        After the records are drained, ``polled`` tells whether any poll ran. The offset is
        updated only when one did.
        """
        self.polled = False

        def records() -> Iterator[Tuple]:
            latest_offset = None
            polled = False
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0 and (polled or self.batch_delay_seconds > 0):
                    break
                poll_records, offset = self.poll(max(remaining, 0.0) * 1000.0)
                yield from poll_records
                latest_offset = offset
                polled = True
                if remaining <= 0:
                    break
            if polled:
                self.offset = latest_offset
            self.polled = polled

        return records()

    def close(self) -> None:
        self.reader.close()
