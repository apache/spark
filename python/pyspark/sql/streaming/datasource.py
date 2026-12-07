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

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Iterator, Sequence, Tuple

if TYPE_CHECKING:
    from pyspark.sql.datasource import InputPartition


class ReadLimit:
    """
    Specifies limits on how much data to read from a streaming source when
    determining the latest offset.

    As of Spark 4.2.0, only built-in implementations of :class:`ReadLimit` are supported. Please
    refer to the following classes for the supported types:

    - :class:`ReadAllAvailable`
    - :class:`ReadMinRows`
    - :class:`ReadMaxRows`
    - :class:`ReadMaxFiles`
    - :class:`ReadMaxBytes`
    """


@dataclass
class ReadAllAvailable(ReadLimit):
    """
    A :class:`ReadLimit` that indicates to read all available data, regardless of the given source
    options.
    """


@dataclass
class ReadMinRows(ReadLimit):
    """
    A :class:`ReadLimit` that indicates to read minimum N rows. If there is less than N rows
    available for read, the source should skip producing a new offset to read and wait until more
    data arrives.

    Note that the semantic does not work properly with Trigger.AvailableNow since the source
    may end up waiting forever for more data to arrive. It is the source's responsibility to
    handle this case properly.
    """

    min_rows: int


@dataclass
class ReadMaxRows(ReadLimit):
    """
    A :class:`ReadLimit` that indicates to read maximum N rows. The source should not read more
    than N rows when determining the latest offset.
    """

    max_rows: int


@dataclass
class ReadMaxFiles(ReadLimit):
    """
    A :class:`ReadLimit` that indicates to read maximum N files. The source should not read more
    than N files when determining the latest offset.
    """

    max_files: int


@dataclass
class ReadMaxBytes(ReadLimit):
    """
    A :class:`ReadLimit` that indicates to read maximum N bytes. The source should not read more
    than N bytes when determining the latest offset.
    """

    max_bytes: int


class SupportsTriggerAvailableNow(ABC):
    """
    A mixin interface for streaming sources that support Trigger.AvailableNow. This interface can
    be added to both :class:`DataSourceStreamReader` and :class:`SimpleDataSourceStreamReader`.
    """

    @abstractmethod
    def prepareForTriggerAvailableNow(self) -> None:
        """
        This will be called at the beginning of streaming queries with Trigger.AvailableNow, to let
        the source record the offset for the current latest data at the time (a.k.a the target
        offset for the query). The source must behave as if there is no new data coming in after
        the target offset, i.e., the source must not return an offset higher than the target offset
        when :meth:`DataSourceStreamReader.latestOffset()` is called.

        The source can extend the semantic of "current latest data" based on its own logic, but the
        extended semantic must not violate the expectation that the source will not read any data
        which is added later than the time this method has called.

        Note that it is the source's responsibility to ensure that calling
        :meth:`DataSourceStreamReader.latestOffset()` or :meth:`SimpleDataSourceStreamReader.read()`
        after calling this method will eventually reach the target offset, and finally returns the
        same offset as given start parameter, to indicate that there is no more data to read. This
        includes the case where the query is restarted and the source is asked to read from the
        offset being journaled in previous run - source should take care of exceptional cases like
        new partition has added during the restart, etc, to ensure that the query run will be
        completed at some point.
        """
        pass


class SupportsRealTimeMode(ABC):
    """A mixin for streaming data source readers that support Real-Time Mode.

    .. versionadded:: 4.5.0

    Driver callbacks finish their complete request and response before a normal stop. During stop,
    each active driver exchange has a ten-second grace before Spark closes its channel and requests
    worker termination. A shorter
    positive ``spark.sql.streaming.stopTimeout`` aborts an active exchange when that timeout
    expires.
    This grace does not bound total query shutdown or waiting on other components. A callback whose
    acknowledgement is interrupted has an unknown outcome; its channel cannot be reused for pending
    commits.

    Each executor task creates its own reader by calling ``streamReader(schema)``.
    Operator and sink support follows the general Real-Time Mode compatibility checks.
    If a successful operator finishes reading early, Spark consumes the remaining records from
    the current finite response and records its completed offset. It denies additional polls.
    Completing the admitted finite poll can extend task completion past the trigger deadline.
    Spark does not grant a new poll once the trigger deadline expires, including the first poll.
    A reader with no completed poll sends no report. If no partition reports, the stream keeps
    its starting offset. With the default merger and stable partition ordinals, Spark retains
    unreported positions from the interval start and replaces only reported positions.
    A custom merger controls the entire result and must preserve its own unreported positions.
    Failed or canceled attempts can replay records from their last committed offset. If worker
    termination interrupts an open response, the connector's ``close()`` callback may be skipped.
    """

    @abstractmethod
    def planInputPartitions(self, start: dict) -> Sequence["InputPartition"]:
        """
        Plan input partitions for the trigger interval.

        ``start`` is the stream offset at the beginning of the interval. Use it to set the
        starting position in each ``InputPartition``.

        Note: Invoked on the driver once per trigger interval.
        """
        ...

    def open(self, partition: "InputPartition") -> None:
        """
        Prepare the reader to poll the input partition.

        Note: Invoked on an executor once before polling starts.
        """
        pass

    @abstractmethod
    def poll(self, timeout: float) -> Tuple[Iterator[Tuple], Any]:
        """
        Return records available within the timeout and their next unread offset.

        The iterator must be finite and may be empty. The offset is a source-defined resume
        position corresponding to consumption of the entire batch. For a source without offsets,
        return ``None``.

        The timeout is measured in seconds and is capped by
        ``spark.sql.streaming.pythonSource.realTimeMode.maxBatchDelay``, including the first poll
        in each response. With zero delay, every poll has zero timeout and idle partitions can
        busy-poll. Spark finishes an admitted poll batch before
        normally ending the trigger interval, even if the timeout or trigger deadline passes.
        Implementers must bound the batch size and work to keep that overrun acceptable.
        Cancellation and failures can interrupt the batch.

        Note: Invoked repeatedly on an executor during the trigger interval.
        """
        ...

    def close(self) -> None:
        """
        Release resources created by open().

        Spark allows ten seconds for the worker stop exchange, including this method, before
        requesting worker termination.

        Note: Invoked on the executors after polling finishes.
        """
        pass

    def mergeOffsets(self, offsets: Sequence[dict]) -> dict:
        """
        Combine the offsets returned by partition tasks into one stream offset.

        Entries contain ``partition`` as the task partition index and ``offset`` as the
        completed poll position, including ``None``. Partitions with no completed poll
        have no entry. This method's default result contains only reported partitions. When
        this implementation is inherited, Spark overlays that result on the interval's starting
        ordinal map, preserving positions for unreported partitions. A reported ``None`` replaces
        its previous position. Stable ordinals must continue to identify the same source partitions.
        A custom starting format requires an override when only part of the plan reports progress.
        Spark raises an error for that case with the inherited default implementation.

        An override controls the entire stream offset, including when it calls this default
        implementation as a report-map helper. During ``planInputPartitions``, save the native start
        and the mapping from returned partition ordinals to source identities. Apply completed
        reports to that saved state here, retaining or retiring unreported source partitions as
        appropriate for the source. Spark does not infer that mapping from arbitrary offset data.
        For example, a plan ordered B, A maps report partition 1 to source A even if the next plan
        has another order. A custom merger returning only reported shards omits all other shards.

        Note: Invoked on the driver at the end of each trigger interval.
        """
        return {str(item["partition"]): item["offset"] for item in offsets}
