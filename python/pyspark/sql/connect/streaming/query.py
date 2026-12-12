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
import sys
import warnings
from threading import Condition, Lock, Thread, current_thread, local
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Optional, Union, cast

import pyspark.sql.connect.proto as pb2
from pyspark.errors import PySparkException, PySparkValueError, StreamingQueryException
from pyspark.errors.exceptions.connect import (
    StreamingQueryException as CapturedStreamingQueryException,
)
from pyspark.sql.connect import proto
from pyspark.sql.metrics import ObservedMetrics, PlanMetrics
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.streaming.listener import (
    QueryIdleEvent,
    QueryProgressEvent,
    QueryStartedEvent,
    QueryTerminatedEvent,
    QueryTriggerStartEvent,
    StreamingQueryProgress,
)
from pyspark.sql.streaming.query import (
    StreamingQuery as PySparkStreamingQuery,
)
from pyspark.sql.streaming.query import (
    StreamingQueryManager as PySparkStreamingQueryManager,
)
from pyspark.sql.streaming.query import _validate_timeout

if TYPE_CHECKING:
    from pyspark.sql.connect.client.core import _ExecutePlanResponseItem
    from pyspark.sql.connect.session import SparkSession


class StreamingQuery:
    def __init__(
        self, session: "SparkSession", queryId: str, runId: str, name: Optional[str] = None
    ) -> None:
        self._session = session
        self._query_id = queryId
        self._run_id = runId
        self._name = name

    @property
    def id(self) -> str:
        return self._query_id

    id.__doc__ = PySparkStreamingQuery.id.__doc__

    @property
    def runId(self) -> str:
        return self._run_id

    runId.__doc__ = PySparkStreamingQuery.runId.__doc__

    @property
    def name(self) -> Optional[str]:
        return self._name

    name.__doc__ = PySparkStreamingQuery.name.__doc__

    @property
    def isActive(self) -> bool:
        return self._fetch_status().is_active

    isActive.__doc__ = PySparkStreamingQuery.isActive.__doc__

    def awaitTermination(self, timeout: Optional[int] = None) -> Optional[bool]:
        cmd = pb2.StreamingQueryCommand()
        if timeout is not None:
            _validate_timeout(timeout)
            if timeout <= 0:
                raise PySparkValueError(
                    errorClass="VALUE_NOT_POSITIVE",
                    messageParameters={"arg_name": "timeout", "arg_value": type(timeout).__name__},
                )
            cmd.await_termination.timeout_ms = max(1, int(timeout * 1000))
            terminated = self._execute_streaming_query_cmd(cmd).await_termination.terminated
            return terminated
        else:
            await_termination_cmd = pb2.StreamingQueryCommand.AwaitTerminationCommand()
            cmd.await_termination.CopyFrom(await_termination_cmd)
            self._execute_streaming_query_cmd(cmd)
            return None

    awaitTermination.__doc__ = PySparkStreamingQuery.awaitTermination.__doc__

    @property
    def status(self) -> Dict[str, Any]:
        proto = self._fetch_status()
        return {
            "message": proto.status_message,
            "isDataAvailable": proto.is_data_available,
            "isTriggerActive": proto.is_trigger_active,
        }

    status.__doc__ = PySparkStreamingQuery.status.__doc__

    @property
    def recentProgress(self) -> List[StreamingQueryProgress]:
        cmd = pb2.StreamingQueryCommand()
        cmd.recent_progress = True
        progress = self._execute_streaming_query_cmd(cmd).recent_progress.recent_progress_json
        return [StreamingQueryProgress.fromJson(json.loads(p)) for p in progress]

    recentProgress.__doc__ = PySparkStreamingQuery.recentProgress.__doc__

    @property
    def lastProgress(self) -> Optional[StreamingQueryProgress]:
        cmd = pb2.StreamingQueryCommand()
        cmd.last_progress = True
        progress = self._execute_streaming_query_cmd(cmd).recent_progress.recent_progress_json
        if len(progress) > 0:
            return StreamingQueryProgress.fromJson(json.loads(progress[-1]))
        else:
            return None

    lastProgress.__doc__ = PySparkStreamingQuery.lastProgress.__doc__

    def processAllAvailable(self) -> None:
        cmd = pb2.StreamingQueryCommand()
        cmd.process_all_available = True
        self._execute_streaming_query_cmd(cmd)

    processAllAvailable.__doc__ = PySparkStreamingQuery.processAllAvailable.__doc__

    def stop(self) -> None:
        cmd = pb2.StreamingQueryCommand()
        cmd.stop = True
        self._execute_streaming_query_cmd(cmd)

    stop.__doc__ = PySparkStreamingQuery.stop.__doc__

    def explain(self, extended: bool = False) -> None:
        cmd = pb2.StreamingQueryCommand()
        cmd.explain.extended = extended
        result = self._execute_streaming_query_cmd(cmd).explain.result
        print(result)

    explain.__doc__ = PySparkStreamingQuery.explain.__doc__

    def exception(self) -> Optional[StreamingQueryException]:
        cmd = pb2.StreamingQueryCommand()
        cmd.exception = True
        exception = self._execute_streaming_query_cmd(cmd).exception
        if not exception.HasField("exception_message"):
            return None
        else:
            # Drop the Java StreamingQueryException type info
            # exception_message maps to the return value of original
            # StreamingQueryException's toString method
            msg = exception.exception_message.split(": ", 1)[1]
            if exception.HasField("stack_trace"):
                msg += f"\n\nJVM stacktrace:\n{exception.stack_trace}"
            return CapturedStreamingQueryException(msg, reason=exception.error_class)

    exception.__doc__ = PySparkStreamingQuery.exception.__doc__

    def _fetch_status(self) -> pb2.StreamingQueryCommandResult.StatusResult:
        cmd = pb2.StreamingQueryCommand()
        cmd.status = True
        return self._execute_streaming_query_cmd(cmd).status

    def _execute_streaming_query_cmd(
        self, cmd: pb2.StreamingQueryCommand
    ) -> pb2.StreamingQueryCommandResult:
        cmd.query_id.id = self._query_id
        cmd.query_id.run_id = self._run_id
        exec_cmd = pb2.Command()
        exec_cmd.streaming_query_command.CopyFrom(cmd)
        _, properties, _ = self._session.client.execute_command(exec_cmd)
        return cast(pb2.StreamingQueryCommandResult, properties["streaming_query_command_result"])


class StreamingQueryManager:
    def __init__(self, session: "SparkSession") -> None:
        self._session = session
        self._sqlb = StreamingQueryListenerBus(self)

    def close(self) -> None:
        self._sqlb.close()

    @property
    def active(self) -> List[StreamingQuery]:
        cmd = pb2.StreamingQueryManagerCommand()
        cmd.active = True
        queries = self._execute_streaming_query_manager_cmd(cmd).active.active_queries
        return [StreamingQuery(self._session, q.id.id, q.id.run_id, q.name) for q in queries]

    active.__doc__ = PySparkStreamingQueryManager.active.__doc__

    def get(self, id: str) -> Optional["StreamingQuery"]:
        cmd = pb2.StreamingQueryManagerCommand()
        cmd.get_query = id
        response = self._execute_streaming_query_manager_cmd(cmd)
        if response.HasField("query"):
            query = response.query
            return StreamingQuery(self._session, query.id.id, query.id.run_id, query.name)
        else:
            return None

    get.__doc__ = PySparkStreamingQueryManager.get.__doc__

    def awaitAnyTermination(self, timeout: Optional[int] = None) -> Optional[bool]:
        cmd = pb2.StreamingQueryManagerCommand()
        if timeout is not None:
            _validate_timeout(timeout)
            if timeout <= 0:
                raise PySparkValueError(
                    errorClass="VALUE_NOT_POSITIVE",
                    messageParameters={"arg_name": "timeout", "arg_value": type(timeout).__name__},
                )
            cmd.await_any_termination.timeout_ms = int(timeout * 1000)
            terminated = self._execute_streaming_query_manager_cmd(
                cmd
            ).await_any_termination.terminated
            return terminated
        else:
            await_any_termination_cmd = (
                pb2.StreamingQueryManagerCommand.AwaitAnyTerminationCommand()
            )
            cmd.await_any_termination.CopyFrom(await_any_termination_cmd)
            self._execute_streaming_query_manager_cmd(cmd)
            return None

    awaitAnyTermination.__doc__ = PySparkStreamingQueryManager.awaitAnyTermination.__doc__

    def resetTerminated(self) -> None:
        cmd = pb2.StreamingQueryManagerCommand()
        cmd.reset_terminated = True
        self._execute_streaming_query_manager_cmd(cmd)

    resetTerminated.__doc__ = PySparkStreamingQueryManager.resetTerminated.__doc__

    def addListener(self, listener: StreamingQueryListener) -> None:
        listener._set_spark_session(self._session)
        self._sqlb.append(listener)

    addListener.__doc__ = PySparkStreamingQueryManager.addListener.__doc__

    def removeListener(self, listener: StreamingQueryListener) -> None:
        self._sqlb.remove(listener)

    removeListener.__doc__ = PySparkStreamingQueryManager.removeListener.__doc__

    def _execute_streaming_query_manager_cmd(
        self, cmd: pb2.StreamingQueryManagerCommand
    ) -> pb2.StreamingQueryManagerCommandResult:
        exec_cmd = pb2.Command()
        exec_cmd.streaming_query_manager_command.CopyFrom(cmd)
        _, properties, _ = self._session.client.execute_command(exec_cmd)
        return cast(
            pb2.StreamingQueryManagerCommandResult,
            properties["streaming_query_manager_command_result"],
        )


class StreamingQueryListenerBus:
    """
    A client side listener bus that is responsible for buffering client side listeners,
    receive listener events and invoke correct listener call backs.
    """

    def __init__(self, sqm: "StreamingQueryManager") -> None:
        self._sqm = sqm
        self._listener_bus: List[StreamingQueryListener] = []
        self._execution_thread: Optional[Thread] = None
        # _thread_lock serializes listener lifecycle ops (append/remove) so at most one
        # event-handling thread exists at a time. It is held across the thread join in
        # remove(), so a listener callback must never acquire it: append() and remove()
        # called from a callback only change the bus, and _sync_handler_thread() then starts
        # or stops the handler thread on another thread.
        self._thread_lock = Lock()
        # _bus_lock guards _listener_bus, _execution_thread, _dispatch_count, _sync_pending
        # and _removal_owed. It must stay free while remove() joins, to avoid deadlock, and
        # it is never held while a listener callback runs.
        self._bus_lock = Lock()
        # Notified when no event is being posted, see _reconcile_handler_thread().
        self._dispatch_done = Condition(self._bus_lock)
        # Number of post_to_all() calls in progress. Events from the server are posted on
        # the handler thread, and a QueryStartedEvent on the thread that starts the query.
        self._dispatch_count = 0
        # Set when a listener callback changed the bus, so the handler thread may have to be
        # started or stopped once no event is being posted.
        self._sync_pending = False
        # Set when _sync_handler_thread() failed to remove the server side listener. The next
        # lifecycle op on another thread sends the removal again.
        self._removal_owed = False
        # The daemon flag of the thread that last added a listener, given to the handler
        # threads, so that a handler thread restarted by _sync_handler_thread() is waited
        # for at exit like one that addListener() started.
        self._handler_daemon: Optional[bool] = None
        # How many post_to_all() calls the current thread is in, see _in_listener_callback().
        self._dispatch_depth = local()

    def close(self) -> None:
        if self._sqm._session.client.is_closed:
            # No removal can be sent on a closed client. After SparkSession.stop(), releasing
            # the session has already removed the server side listener. SparkSession.__del__
            # calls this only after the handler thread has ended, so only clear the local state.
            with self._thread_lock:
                with self._bus_lock:
                    self._clear_local_listeners()
            return
        # remove() deletes from _listener_bus, so iterate over a snapshot taken under the lock.
        with self._bus_lock:
            listeners = list(self._listener_bus)
        for listener in listeners:
            self.remove(listener)
        if self._in_listener_callback():
            # remove() has left the handler thread to _sync_handler_thread().
            return
        # Send a removal that a failed _sync_handler_thread() still owes.
        with self._thread_lock:
            self._reconcile_handler_thread()

    def _clear_local_listeners(self) -> None:
        # Drop every local listener and the reference to the handler thread. The caller holds
        # _bus_lock. The handler thread calls this too, so it must not take _thread_lock.
        self._execution_thread = None
        self._listener_bus.clear()

    def _in_listener_callback(self) -> bool:
        return getattr(self._dispatch_depth, "value", 0) > 0

    def _sync_handler_thread(self) -> None:
        # Runs on its own thread after a listener callback changed the bus.
        with self._thread_lock:
            self._reconcile_handler_thread()

    def _reconcile_handler_thread(self) -> None:
        """
        Start or stop the handler thread so that one runs exactly when the bus has listeners,
        and send a removal of the server side listener that is still owed. The caller holds
        _thread_lock.

        The handler thread is stopped only when no event is being posted: a callback that
        replaces the only listener empties the bus for a moment, which must not remove the
        server side listener.
        """
        with self._bus_lock:
            while True:
                has_listeners = len(self._listener_bus) > 0
                needs_stop = self._execution_thread is not None and (
                    not has_listeners or self._removal_owed
                )
                if not needs_stop or self._dispatch_count == 0:
                    break
                self._dispatch_done.wait()
        if needs_stop:
            try:
                self._stop_handler_thread()
            except Exception as e:
                with self._bus_lock:
                    self._removal_owed = True
                # Releasing a session removes its server side listener, so there is nothing
                # left to remove.
                if not self._is_session_closed_error(e):
                    warnings.warn(
                        f"Failed to remove the server side listener because of exception: "
                        f"{e}\nIt is removed again when a listener is added or removed."
                    )
                return
        with self._bus_lock:
            needs_start = len(self._listener_bus) > 0 and self._execution_thread is None
        if needs_start:
            self._start_handler_thread()

    @staticmethod
    def _is_session_closed_error(e: Exception) -> bool:
        return isinstance(e, PySparkException) and e.getCondition() in (
            "INVALID_HANDLE.SESSION_CLOSED",
            "NO_ACTIVE_SESSION",
        )

    def _start_handler_thread(self) -> None:
        """
        Register the server side listener and start the handler thread. The caller holds
        _thread_lock. If the registration fails, drop the listeners in the bus, which have
        no handler thread, and warn.
        """
        try:
            result_iter = self._register_server_side_listener()
        except Exception as e:
            with self._bus_lock:
                dropped = list(self._listener_bus)
                self._listener_bus.clear()
            if len(dropped) == 1:
                warnings.warn(
                    f"Failed to add the listener because of exception: {e}\n"
                    f"The listener is not added, please add it again."
                )
            else:
                warnings.warn(
                    f"Failed to add the listeners {dropped} because of exception: {e}\n"
                    f"The listeners are not added, please add them again."
                )
            return
        thread = Thread(
            target=self._query_event_handler, args=(result_iter,), daemon=self._handler_daemon
        )
        with self._bus_lock:
            self._execution_thread = thread
        thread.start()

    def _stop_handler_thread(self) -> None:
        """
        Remove the server side listener and wait for the handler thread to process the remaining
        events. The caller holds _thread_lock. Raises if the removal fails.
        """
        cmd = pb2.StreamingQueryListenerBusCommand()
        cmd.remove_listener_bus_listener = True
        exec_cmd = pb2.Command()
        exec_cmd.streaming_query_listener_bus_command.CopyFrom(cmd)
        self._sqm._session.client.execute_command(exec_cmd)
        # Join without holding _bus_lock so the handler thread can keep
        # acquiring it in post_to_all() to drain remaining events and exit.
        # _thread_lock still blocks a concurrent append() from starting a
        # second handler thread. Snapshot the reference first, since the
        # handler's error path may clear it concurrently.
        with self._bus_lock:
            execution_thread = self._execution_thread
            self._removal_owed = False
        if execution_thread is not None:
            execution_thread.join()
            with self._bus_lock:
                self._execution_thread = None

    def append(self, listener: StreamingQueryListener) -> None:
        """
        Append a listener to the local listener bus. When the bus has no handler thread,
        request the server to create the server side listener and start a thread to handle
        query events.

        When called from a listener callback, only add the listener to the bus. A handler
        thread is started on another thread, if needed, once no event is being posted.
        """
        if self._in_listener_callback():
            with self._bus_lock:
                self._listener_bus.append(listener)
                # remove() may be stopping the handler thread, so make sure one runs afterwards.
                self._sync_pending = True
            return

        with self._thread_lock:
            self._handler_daemon = current_thread().daemon
            with self._bus_lock:
                self._listener_bus.append(listener)
            self._reconcile_handler_thread()

    def remove(self, listener: StreamingQueryListener) -> None:
        """
        Remove the listener from the local listener bus.

        When the listener is not presented in the listener bus, do nothing.

        When the removed listener is the last listener, ask the server to remove
        the server side listener.
        As a result, the listener handling thread created before
        will return after processing remaining listener events. This function blocks until
        all events are processed. If an event is being posted while the listener is the last
        one, it first waits until no event is being posted on any thread, including the
        QueryStartedEvent that starting a query posts on its own thread, so a callback that
        replaces a listener does not get the server side listener removed. So do not call it
        while holding a lock that a listener callback takes.

        When called from a listener callback, only remove the listener from the bus and return
        at once. If it was the last listener, the server side listener is removed on another
        thread once no event is being posted.
        """
        if self._in_listener_callback():
            with self._bus_lock:
                if listener not in self._listener_bus:
                    return
                self._listener_bus.remove(listener)
                if len(self._listener_bus) == 0:
                    self._sync_pending = True
            return

        with self._thread_lock:
            with self._bus_lock:
                while True:
                    is_present = listener in self._listener_bus
                    if is_present and len(self._listener_bus) > 1:
                        # Decide and remove at once: a listener callback may remove listeners
                        # concurrently, and the bus must not be left empty with a handler
                        # thread.
                        self._listener_bus.remove(listener)
                        return
                    if not is_present or self._dispatch_count == 0:
                        break
                    # The listener is the last one, but a callback of the event being posted
                    # may be replacing a listener. Decide once no event is being posted.
                    self._dispatch_done.wait()

            if is_present:
                try:
                    self._stop_handler_thread()
                except Exception as e:
                    warnings.warn(
                        f"Failed to remove the listener because of exception: {e}\n"
                        f"The listener is not removed, please remove it again."
                    )
                    return
                with self._bus_lock:
                    # The handler's error path may have cleared the bus while we joined.
                    if listener in self._listener_bus:
                        self._listener_bus.remove(listener)

            # A callback may have added a listener while we joined, or a failed
            # _sync_handler_thread() may still owe a removal.
            self._reconcile_handler_thread()

    @staticmethod
    def _iter_listener_events(
        results: Iterator["_ExecutePlanResponseItem"],
    ) -> Iterator[pb2.StreamingQueryListenerEventsResult]:
        for result in results:
            if isinstance(result, (PlanMetrics, ObservedMetrics)):
                continue
            if (
                not isinstance(result, dict)
                or "streaming_query_listener_events_result" not in result
            ):
                raise PySparkValueError(
                    errorClass="UNKNOWN_RESPONSE",
                    messageParameters={"response": str(result)},
                )
            response = result["streaming_query_listener_events_result"]
            if not isinstance(response, pb2.StreamingQueryListenerEventsResult):
                raise PySparkValueError(
                    errorClass="UNKNOWN_RESPONSE",
                    messageParameters={"response": str(result)},
                )
            yield response

    def _register_server_side_listener(self) -> Iterator["_ExecutePlanResponseItem"]:
        """
        Send add listener request to the server, after received confirmation from the server,
        start a new thread to handle these events.
        """
        cmd = pb2.StreamingQueryListenerBusCommand()
        cmd.add_listener_bus_listener = True
        exec_cmd = pb2.Command()
        exec_cmd.streaming_query_listener_bus_command.CopyFrom(cmd)
        result_iter = self._sqm._session.client.execute_command_as_iterator(exec_cmd)
        # Main thread should block until received listener_added_success message
        for response in self._iter_listener_events(result_iter):
            if response.HasField("listener_bus_listener_added"):
                break
        return result_iter

    def _query_event_handler(self, iter: Iterator["_ExecutePlanResponseItem"]) -> None:
        """
        Handler function passed to the new thread, if there is any error while receiving
        listener events, it means the connection is unstable. In this case, remove all listeners
        and tell the user to add back the listeners.
        """
        try:
            for response in self._iter_listener_events(iter):
                for event in response.events:
                    deserialized_event = self.deserialize(event)
                    self.post_to_all(deserialized_event)

        except Exception as e:
            warnings.warn(
                "StreamingQueryListenerBus Handler thread received exception, all client side "
                f"listeners are removed and handler thread is terminated. The error is: {e}"
            )
            with self._bus_lock:
                self._clear_local_listeners()
            return

    @staticmethod
    def deserialize(
        event: pb2.StreamingQueryListenerEvent,
    ) -> Union[
        "QueryProgressEvent", "QueryIdleEvent", "QueryTerminatedEvent", "QueryTriggerStartEvent"
    ]:
        if event.event_type == proto.StreamingQueryEventType.QUERY_PROGRESS_EVENT:
            return QueryProgressEvent.fromJson(json.loads(event.event_json))
        elif event.event_type == proto.StreamingQueryEventType.QUERY_TERMINATED_EVENT:
            return QueryTerminatedEvent.fromJson(json.loads(event.event_json))
        elif event.event_type == proto.StreamingQueryEventType.QUERY_IDLE_EVENT:
            return QueryIdleEvent.fromJson(json.loads(event.event_json))
        elif event.event_type == proto.StreamingQueryEventType.QUERY_TRIGGER_START_EVENT:
            return QueryTriggerStartEvent.fromJson(json.loads(event.event_json))
        else:
            raise PySparkValueError(
                errorClass="UNKNOWN_VALUE_FOR",
                messageParameters={"var": f"proto.StreamingQueryEventType: {event.event_type}"},
            )

    def post_to_all(
        self,
        event: Union[
            "QueryStartedEvent",
            "QueryProgressEvent",
            "QueryIdleEvent",
            "QueryTerminatedEvent",
            "QueryTriggerStartEvent",
        ],
    ) -> None:
        """
        Post listener events to all active listeners, note that if one listener throws,
        it should not affect other listeners.
        """
        # Call the listeners without holding _bus_lock, so a callback can add or remove
        # listeners. Like the listener bus in the JVM, the listeners of an event are the
        # ones registered when it is posted.
        with self._bus_lock:
            listeners = list(self._listener_bus)
            self._dispatch_count += 1
        depth = getattr(self._dispatch_depth, "value", 0)
        self._dispatch_depth.value = depth + 1
        try:
            for listener in listeners:
                try:
                    if isinstance(event, QueryStartedEvent):
                        listener.onQueryStarted(event)
                    elif isinstance(event, QueryProgressEvent):
                        listener.onQueryProgress(event)
                    elif isinstance(event, QueryIdleEvent):
                        listener.onQueryIdle(event)
                    elif isinstance(event, QueryTerminatedEvent):
                        listener.onQueryTerminated(event)
                    elif isinstance(event, QueryTriggerStartEvent):
                        listener.onQueryTriggerStart(event)
                    else:
                        warnings.warn(f"Unknown StreamingQueryListener event: {event}")
                except Exception as e:
                    warnings.warn(f"Listener {str(listener)} threw an exception\n{e}")
        finally:
            self._dispatch_depth.value = depth
            with self._bus_lock:
                self._dispatch_count -= 1
                sync_pending = self._dispatch_count == 0 and self._sync_pending
                if self._dispatch_count == 0:
                    self._sync_pending = False
                    self._dispatch_done.notify_all()
            if sync_pending:
                Thread(target=self._sync_handler_thread, daemon=True).start()


def _test() -> None:
    import doctest
    import os

    import pyspark.sql.connect.streaming.query
    from pyspark.sql import SparkSession as PySparkSession

    os.chdir(os.environ["SPARK_HOME"])

    globs = pyspark.sql.connect.streaming.query.__dict__.copy()

    globs["spark"] = (
        PySparkSession.builder.appName("sql.connect.streaming.query tests")
        .remote(os.environ.get("SPARK_CONNECT_TESTING_REMOTE", "local[4]"))
        .getOrCreate()
    )

    failure_count, test_count = doctest.testmod(
        pyspark.sql.connect.streaming.query,
        globs=globs,
        optionflags=doctest.ELLIPSIS | doctest.NORMALIZE_WHITESPACE | doctest.REPORT_NDIFF,
    )
    globs["spark"].stop()

    if failure_count:
        sys.exit(-1)


if __name__ == "__main__":
    _test()
