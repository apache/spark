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
    """
    A mixin for :class:`DataSourceStreamReader` implementations that support Real-Time Mode.

    .. versionadded:: 4.5.0

    Notes
    -----
    The driver calls :meth:`planInputPartitions` at the start of each trigger interval and
    :meth:`mergeOffsets` at its end. On executors, Spark calls :meth:`open`, then :meth:`poll`
    repeatedly, and finally :meth:`close` as best-effort cleanup. For a fresh query, Spark passes
    the offset returned by :meth:`DataSourceStreamReader.initialOffset` to
    :meth:`planInputPartitions`. A restarted query resumes from its checkpointed offset. Failed or
    canceled attempts may replay records from the last committed offset.
    """

    @abstractmethod
    def planInputPartitions(self, start: dict) -> Sequence["InputPartition"]:
        """
        Plan the input partitions for one trigger interval.

        Parameters
        ----------
        start : dict
            The stream offset at the beginning of the trigger interval. For a fresh query,
            this comes from :meth:`DataSourceStreamReader.initialOffset`.
            For later intervals, ``start`` is the offset returned by ``mergeOffsets()`` for
            the previous interval. When restarting a query, Spark restores ``start`` from
            the checkpoint.

        Returns
        -------
        sequence of :class:`InputPartition`
            The partitions to read. Each partition must contain its starting position
            derived from ``start``.

        Notes
        -----
        Each returned partition tells an executor which source partition to read and where
        to start. Spark passes one InputPartition to :meth:`open` at a time. The dictionary
        in InputPartition is customizable.

        The default offset merger uses each partition's position in this list. Keep each
        logical partition at the same position across trigger intervals and checkpoint
        restarts. The default merger does not reconcile partitions that are added, removed
        or reordered.

        Examples
        --------
        For example, given the default offset format ``start={"0": 10, "1": 20}``:
        The keys of 0 and 1 are assigned to each InputPartition based on their index in
        the returned list below. The fields ``source_partition`` and ``start_offset`` are
        connector-defined and customizable.

        >>> from pyspark.sql.datasource import InputPartition
        >>> def planInputPartitions(self, start):
        ...     # Keep A at slot 0 and B at slot 1 across intervals and restarts.
        ...     return [
        ...         InputPartition({"source_partition": "A", "start_offset": start["0"]}),
        ...         InputPartition({"source_partition": "B", "start_offset": start["1"]}),
        ...     ]
        """
        ...

    def open(self, partition: "InputPartition") -> None:
        """
        Prepare this reader to poll one input partition. The default does nothing.

        Parameters
        ----------
        partition : :class:`InputPartition`
            A partition returned by :meth:`planInputPartitions`.
        """
        pass

    @abstractmethod
    def poll(self, timeout: float) -> Tuple[Iterator[Tuple], Any]:
        """
        Return the records available within the timeout and their next unread offset.

        Parameters
        ----------
        timeout : float
            Maximum time to wait for records, in seconds. It may be 0.

        Returns
        -------
        records : Iterator[Tuple]
            A finite iterator of records. It may be empty.
        offset : Any
            The source-defined position to resume from after all ``records`` are consumed,
            or ``None`` for a source without offsets.

        Notes
        -----
        In normal execution, Spark will finish consuming the last result even if it
        necessitates exceeding the trigger duration.
        """
        ...

    def close(self) -> None:
        """
        Release resources created by :meth:`open`. The default does nothing.

        Notes
        -----
        Spark calls this method as best-effort cleanup and does not guarantee it runs, for
        example when the worker is terminated. Correctness must not depend on it.
        """
        pass

    def mergeOffsets(self, start: dict, offsets: Sequence[dict]) -> dict:
        """
        Combine the offsets reported by partitions into a dictionary used to start the next
        trigger interval.

        Parameters
        ----------
        start : dict
            The stream offset at the beginning of this trigger interval, the same value
            passed to ``planInputPartitions()``. Spark passes a new copy on each call.
        offsets : sequence of dict
            Each dictionary contains ``partition`` and ``offset``.
            Spark numbers the partitions based on their order returned in
            planInputPartitions(), and the offset is generated from the last offset
            returned by poll().
            The offset may be ``None``.

            If a partition completes no poll calls during the trigger interval, it has no
            entry in this list. With the default implementation, Spark keeps that partition's
            starting offset from ``start``. If you override ``mergeOffsets()``, your
            implementation must preserve the starting offsets of partitions that did not report
            progress.
            A poll that returns an empty iterator still counts as a completed poll.

        Returns
        -------
        dict
            A dictionary of offsets used to start the next trigger interval and recover the
            query from its checkpoint. If you do not override this method, it returns a copy
            of ``start`` with each reported partition number set to its reported offset, for
            example ``{"0": 15, "1": 25}``. Partition numbers are stored as strings.

        Notes
        -----
        For a source wanting to return custom offsets, override this method. Dynamic
        partition topology requires connector-owned stable partition identities, a mapping
        from current ordinal reports to those identities, and a custom merger. Overriding
        this method alone does not make partition positions stable.

        Examples
        --------
        The default implementation combines the starting offset with one Spark-generated
        partition report::

            # start:
            {"0": 10, "1": 25}
            # offsets:
            [{"partition": 0, "offset": 15}]
            # Returns:
            {"0": 15, "1": 25}
        """
        merged = dict(start)
        merged.update({str(item["partition"]): item["offset"] for item in offsets})
        return merged
