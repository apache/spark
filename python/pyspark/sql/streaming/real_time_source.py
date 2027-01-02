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
from typing import TYPE_CHECKING, Any, Tuple, cast

from pyspark.errors import PySparkTypeError

if TYPE_CHECKING:
    from pyspark.sql.datasource import InputPartition
    from pyspark.sql.streaming.datasource import SupportsRealTimeMode

# Marks a poll whose iterator yields no element.
_NO_RECORD = object()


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
        tuple_length = len(result) if isinstance(result, tuple) else None
        if tuple_length != 2:
            raise PySparkTypeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an (iterator, offset) tuple",
                    "actual": (
                        f"a tuple of length {tuple_length} returned by poll()"
                        if tuple_length is not None
                        else type(result).__name__
                    ),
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

    def window_deadline(self, budget_ms: int) -> float:
        """
        Returns the monotonic deadline of the window that starts when the JVM's budget is
        received. The window is at most the configured batch delay and at most the budget.
        """
        return time.monotonic() + min(budget_ms / 1000.0, self.batch_delay_seconds)

    def poll_batch(self, deadline: float) -> Iterator[Tuple]:
        """
        Polls until the fixed monotonic deadline of one window, without asking the JVM again.

        A poll is admitted only while time remains, and each poll's timeout is the time left
        until the deadline. A zero batch delay admits exactly one poll without waiting. An
        admitted poll's records are always drained, even after the deadline. The JVM's later
        stop and deadline decisions are not seen inside the window.

        A poll whose iterator yields no element ends the window: with a positive batch delay,
        the worker first sleeps for the time left until the deadline, measured after the
        iterator is consumed. A source that returns at once without data is then called once
        per window instead of in a busy loop. The empty poll's offset is still kept.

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
                first = next(poll_records, _NO_RECORD)
                if first is not _NO_RECORD:
                    # Unlike yield from, close() or throw() at the first record closes the
                    # reader's iterator instead of forwarding to it, then re-raises the same
                    # exception. Later records are delegated by yield from.
                    try:
                        yield cast(Tuple, first)
                    except BaseException:
                        close = getattr(poll_records, "close", None)
                        if close is not None:
                            close()
                        raise
                    yield from poll_records
                latest_offset = offset
                polled = True
                if remaining <= 0:
                    break
                if first is _NO_RECORD and self.batch_delay_seconds > 0:
                    wait = deadline - time.monotonic()
                    if wait > 0:
                        time.sleep(wait)
                    break
            if polled:
                self.offset = latest_offset
            self.polled = polled

        return records()

    def close(self) -> None:
        self.reader.close()
