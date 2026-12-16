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
import queue
import threading
import unittest
import uuid
import warnings
from unittest import mock

from pyspark.errors import PySparkValueError
from pyspark.sql.streaming.listener import QueryStartedEvent, StreamingQueryListener
from pyspark.testing.connectutils import connect_requirement_message, should_test_connect
from pyspark.testing.utils import eventually

if should_test_connect:
    from google.protobuf import any_pb2

    import pyspark.sql.connect.proto as pb2
    from pyspark.errors.exceptions.connect import SparkConnectException
    from pyspark.sql.connect import proto
    from pyspark.sql.connect.client.core import PlanObservedMetrics
    from pyspark.sql.connect.streaming.query import StreamingQueryListenerBus
    from pyspark.sql.metrics import PlanMetrics


@unittest.skipIf(not should_test_connect, connect_requirement_message)
class StreamingQueryListenerBusResponseTests(unittest.TestCase):
    def test_ignores_execution_metadata_before_and_after_registration(self):
        listener_added = pb2.StreamingQueryListenerEventsResult(listener_bus_listener_added=True)
        listener_events = pb2.StreamingQueryListenerEventsResult()
        event = listener_events.events.add(event_json="{}")
        results = iter(
            [
                PlanMetrics("metric", 1, 0, []),
                {"streaming_query_listener_events_result": listener_added},
                PlanObservedMetrics("observation", [], []),
                {"streaming_query_listener_events_result": listener_events},
            ]
        )
        manager = mock.Mock()
        manager._session.client.execute_command_as_iterator.return_value = results
        listener_bus = StreamingQueryListenerBus(manager)

        remaining_results = listener_bus._register_server_side_listener()
        with (
            mock.patch.object(
                listener_bus, "deserialize", return_value=mock.sentinel.deserialized_event
            ) as deserialize,
            mock.patch.object(listener_bus, "post_to_all") as post_to_all,
        ):
            listener_bus._query_event_handler(remaining_results)

        deserialize.assert_called_once_with(event)
        post_to_all.assert_called_once_with(mock.sentinel.deserialized_event)

    def test_rejects_unexpected_response(self):
        responses = [
            any_pb2.Any(),
            {"unexpected": object()},
            {"streaming_query_listener_events_result": object()},
        ]
        for response in responses:
            with self.subTest(response=response):
                with self.assertRaises(PySparkValueError) as error:
                    list(StreamingQueryListenerBus._iter_listener_events(iter([response])))

                self.assertEqual(error.exception.getCondition(), "UNKNOWN_RESPONSE")


@unittest.skipIf(not should_test_connect, connect_requirement_message)
class StreamingQueryListenerBusCloseTests(unittest.TestCase):
    def test_close_removes_every_listener_and_server_listener_once(self):
        listener_added = pb2.StreamingQueryListenerEventsResult(listener_bus_listener_added=True)
        manager = mock.Mock()
        manager._session.client.is_closed = False
        manager._session.client.execute_command_as_iterator.return_value = iter(
            [{"streaming_query_listener_events_result": listener_added}]
        )
        listener_bus = StreamingQueryListenerBus(manager)
        listeners = [object(), object(), object()]
        for listener in listeners:
            listener_bus.append(listener)

        listener_bus.close()

        self.assertEqual(listener_bus._listener_bus, [])
        self.assertIsNone(listener_bus._execution_thread)
        manager._session.client.execute_command_as_iterator.assert_called_once()
        manager._session.client.execute_command.assert_called_once()
        remove_cmd = manager._session.client.execute_command.call_args[0][0]
        bus_cmd = remove_cmd.streaming_query_listener_bus_command
        self.assertTrue(bus_cmd.remove_listener_bus_listener)

    def test_close_with_a_closed_client_clears_the_listeners_without_a_removal(self):
        # After SparkSession.stop(), the release of the session has removed the server side
        # listener and the client is closed, so close() sends no removal and warns nothing.
        listener_added = pb2.StreamingQueryListenerEventsResult(listener_bus_listener_added=True)
        manager = mock.Mock()
        manager._session.client.is_closed = False
        manager._session.client.execute_command_as_iterator.return_value = iter(
            [{"streaming_query_listener_events_result": listener_added}]
        )
        manager._session.client.execute_command.side_effect = RuntimeError("closed client")
        listener_bus = StreamingQueryListenerBus(manager)
        for listener in [object(), object()]:
            listener_bus.append(listener)
        # SparkSession.__del__ runs only after the handler thread has ended.
        listener_bus._execution_thread.join(timeout=10)
        manager._session.client.is_closed = True

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            listener_bus.close()

        self.assertEqual([str(w.message) for w in caught], [])
        self.assertEqual(listener_bus._listener_bus, [])
        self.assertIsNone(listener_bus._execution_thread)
        manager._session.client.execute_command.assert_not_called()


class _CallbackListener(StreamingQueryListener):
    """A listener that records started and idle events and runs an optional action on them."""

    def __init__(self, on_event=None):
        self.events = []
        self.called = threading.Event()
        self._on_event = on_event

    def _record(self, event):
        self.events.append(event)
        if self._on_event is not None:
            self._on_event(self)
        self.called.set()

    def onQueryStarted(self, event):
        self._record(event)

    def onQueryProgress(self, event):
        pass

    def onQueryIdle(self, event):
        self._record(event)

    def onQueryTerminated(self, event):
        pass


@unittest.skipIf(not should_test_connect, connect_requirement_message)
class StreamingQueryListenerBusReentrancyTests(unittest.TestCase):
    """
    A listener callback runs on the event handling thread, or for a QueryStartedEvent on the
    thread that starts the query. Adding or removing a listener from it must not deadlock,
    and the server side listener must be removed only when no listener is left.
    """

    TIMEOUT = 10

    def setUp(self):
        self.streams = []
        added = pb2.StreamingQueryListenerEventsResult(listener_bus_listener_added=True)

        def stream(events):
            yield {"streaming_query_listener_events_result": added}
            while True:
                event_json = events.get()
                if event_json is None:
                    return
                result = pb2.StreamingQueryListenerEventsResult()
                result.events.add(
                    event_type=proto.StreamingQueryEventType.QUERY_IDLE_EVENT,
                    event_json=event_json,
                )
                yield {"streaming_query_listener_events_result": result}

        def add_server_listener(_):
            self.streams.append(queue.Queue())
            return stream(self.streams[-1])

        self.server_listener_removed = threading.Event()

        def remove_server_listener(_):
            # Like the server, end the event stream of the server side listener.
            self.streams[-1].put(None)
            self.server_listener_removed.set()

        # Stands in for the Connect client: adding the server side listener returns a fake
        # event stream fed by post_event(), and removing it ends that stream.
        self.manager = mock.Mock()
        self.client = self.manager._session.client
        self.client.is_closed = False
        self.client.execute_command_as_iterator.side_effect = add_server_listener
        self.client.execute_command.side_effect = remove_server_listener
        self.remove_server_listener = remove_server_listener

        # A deadlocked handler thread must fail the test, not keep the test process alive, so
        # every thread the bus starts is a daemon thread. The daemon flag the bus asked for is
        # kept to check it.
        def daemon_thread(*args, daemon=None, **kwargs):
            thread = threading.Thread(*args, daemon=True, **kwargs)
            thread.requested_daemon = daemon
            return thread

        patcher = mock.patch("pyspark.sql.connect.streaming.query.Thread", daemon_thread)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.bus = StreamingQueryListenerBus(self.manager)

    def post_event(self):
        event = {"id": str(uuid.uuid4()), "runId": str(uuid.uuid4()), "timestamp": "0"}
        self.streams[-1].put(json.dumps(event))

    @staticmethod
    def started_event():
        return QueryStartedEvent.fromJson(
            {"id": str(uuid.uuid4()), "runId": str(uuid.uuid4()), "name": None, "timestamp": "0"}
        )

    def assert_called(self, listener):
        self.assertTrue(listener.called.wait(self.TIMEOUT), "listener callback did not run")
        listener.called.clear()

    def assert_thread_ends(self, thread):
        thread.join(self.TIMEOUT)
        self.assertFalse(thread.is_alive(), "thread is blocked")

    def assert_no_listener_left(self, handler_thread, removals=1):
        self.assert_thread_ends(handler_thread)

        @eventually(timeout=self.TIMEOUT, catch_assertions=True)
        def check():
            self.assertIsNone(self.bus._execution_thread)

        check()
        self.assertEqual(self.bus._listener_bus, [])
        self.assertEqual(self.client.execute_command.call_count, removals)

    def assert_waiting_for_the_event(self):
        # Wait until a thread waits in _dispatch_done.wait() for the event being posted.
        # _waiters is private to threading.Condition, like the bus state these tests read.
        @eventually(timeout=self.TIMEOUT, catch_assertions=True)
        def check():
            self.assertEqual(len(self.bus._dispatch_done._waiters), 1)

        check()

    def post_event_before_the_server_removal(self):
        # Like the server, send an event that was in flight when the removal arrived, so that
        # its callbacks run while remove() joins the handler thread.
        def post_and_remove(cmd):
            self.post_event()
            self.remove_server_listener(cmd)

        self.client.execute_command.side_effect = post_and_remove

    def run_with_timeout(self, func):
        thread = threading.Thread(target=func, daemon=True)
        thread.start()
        self.assert_thread_ends(thread)

    def start_in_thread(self, func):
        thread = threading.Thread(target=func, daemon=True)
        thread.start()
        return thread

    def test_remove_the_only_listener_from_its_callback(self):
        listener = _CallbackListener(on_event=self.bus.remove)
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread
        self.assertIs(handler_thread.requested_daemon, False)

        self.post_event()

        self.assert_called(listener)
        self.assert_no_listener_left(handler_thread)
        self.assertEqual(len(listener.events), 1)

    def test_remove_a_listener_from_its_callback_with_other_listeners(self):
        removed = _CallbackListener(on_event=self.bus.remove)
        others = [_CallbackListener(), _CallbackListener()]
        for listener in [others[0], removed, others[1]]:
            self.bus.append(listener)
        handler_thread = self.bus._execution_thread

        self.post_event()
        self.assert_called(removed)
        self.post_event()
        for listener in others:
            self.assert_called(listener)

        @eventually(timeout=self.TIMEOUT, catch_assertions=True)
        def check():
            for listener in others:
                self.assertEqual(len(listener.events), 2)

        check()
        self.assertEqual(len(removed.events), 1)
        self.assertEqual(self.bus._listener_bus, others)
        self.assertIs(self.bus._execution_thread, handler_thread)
        self.assertTrue(handler_thread.is_alive())
        self.client.execute_command.assert_not_called()

        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(handler_thread)

    def test_add_a_listener_from_a_callback(self):
        added = _CallbackListener()

        def add_once(listener):
            if len(listener.events) == 1:
                self.bus.append(added)

        listener = _CallbackListener(on_event=add_once)
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread

        self.post_event()
        self.assert_called(listener)
        self.post_event()
        self.assert_called(added)

        self.assertEqual(self.bus._listener_bus, [listener, added])
        self.assertEqual(len(added.events), 1)
        self.assertIs(self.bus._execution_thread, handler_thread)
        self.client.execute_command_as_iterator.assert_called_once()

        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(handler_thread)

    def test_replace_the_only_listener_from_its_callback(self):
        added = _CallbackListener()

        def replace(listener):
            self.bus.remove(listener)
            self.bus.append(added)

        listener = _CallbackListener(on_event=replace)
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread

        self.post_event()
        self.assert_called(listener)
        self.post_event()
        self.assert_called(added)

        self.assertEqual(self.bus._listener_bus, [added])
        self.assertEqual(len(listener.events), 1)
        self.client.execute_command_as_iterator.assert_called_once()
        self.client.execute_command.assert_not_called()

        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(handler_thread)

    def test_replace_listeners_while_the_handler_thread_is_synced_late(self):
        # The sync started after the first event runs while the callback of the second event
        # has removed its listener but not yet added the replacement. It must wait for that
        # event instead of removing the server side listener.
        can_add = threading.Event()
        third = _CallbackListener()

        def replace_with_third(listener):
            self.bus.remove(listener)
            self.assertTrue(can_add.wait(self.TIMEOUT))
            self.bus.append(third)

        second = _CallbackListener(on_event=replace_with_third)

        def replace_with_second(listener):
            self.bus.remove(listener)
            self.bus.append(second)

        first = _CallbackListener(on_event=replace_with_second)
        self.bus.append(first)
        handler_thread = self.bus._execution_thread

        # Hold back the sync of the first event until the second event's callback runs.
        with self.bus._thread_lock:
            self.post_event()
            self.assert_called(first)
            self.post_event()

            @eventually(timeout=self.TIMEOUT, catch_assertions=True)
            def check():
                self.assertEqual(len(second.events), 1)
                self.assertEqual(self.bus._listener_bus, [])

            check()
        # Let the sync of the first event see the empty bus before the callback goes on.
        self.assert_waiting_for_the_event()
        can_add.set()
        self.assert_called(second)
        self.post_event()
        self.assert_called(third)

        self.assertEqual(self.bus._listener_bus, [third])
        self.assertIs(self.bus._execution_thread, handler_thread)
        self.client.execute_command_as_iterator.assert_called_once()
        self.client.execute_command.assert_not_called()

        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(handler_thread)

    def test_replace_the_only_listener_around_a_query_started_event(self):
        # A QueryStartedEvent posted while a callback replaces the only listener, from that
        # callback or from another thread, must not remove the server side listener.
        for from_callback in [True, False]:
            with self.subTest(from_callback=from_callback):
                self.setUp()
                added = _CallbackListener()
                can_add = threading.Event()

                def replace(listener):
                    self.bus.remove(listener)
                    if from_callback:
                        self.bus.post_to_all(self.started_event())
                    else:
                        self.assertTrue(can_add.wait(self.TIMEOUT))
                    self.bus.append(added)

                listener = _CallbackListener(on_event=replace)
                self.bus.append(listener)
                handler_thread = self.bus._execution_thread

                self.post_event()
                if not from_callback:

                    @eventually(timeout=self.TIMEOUT, catch_assertions=True)
                    def check():
                        self.assertEqual(len(listener.events), 1)
                        self.assertEqual(self.bus._listener_bus, [])

                    check()
                    self.run_with_timeout(lambda: self.bus.post_to_all(self.started_event()))
                    can_add.set()
                self.assert_called(listener)
                self.post_event()
                self.assert_called(added)

                self.assertEqual(self.bus._listener_bus, [added])
                self.assertIs(self.bus._execution_thread, handler_thread)
                self.client.execute_command_as_iterator.assert_called_once()
                self.client.execute_command.assert_not_called()

                self.run_with_timeout(self.bus.close)
                self.assert_no_listener_left(handler_thread)

    def test_remove_the_only_listener_from_on_query_started(self):
        # writeStream.start() posts the QueryStartedEvent on the thread that starts the query.
        listener = _CallbackListener(on_event=self.bus.remove)
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread

        self.run_with_timeout(lambda: self.bus.post_to_all(self.started_event()))

        self.assert_called(listener)
        self.assert_no_listener_left(handler_thread)

    def test_add_a_listener_from_on_query_started(self):
        added = _CallbackListener()

        def add_once(listener):
            if len(listener.events) == 1:
                self.bus.append(added)

        listener = _CallbackListener(on_event=add_once)
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread

        self.run_with_timeout(lambda: self.bus.post_to_all(self.started_event()))
        self.assert_called(listener)
        self.post_event()
        self.assert_called(added)

        self.assertEqual(self.bus._listener_bus, [listener, added])
        self.assertIs(self.bus._execution_thread, handler_thread)
        self.client.execute_command_as_iterator.assert_called_once()

        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(handler_thread)

    def test_add_a_listener_from_another_thread_after_a_callback_removed_the_only_one(self):
        added = _CallbackListener()
        added_from_thread = threading.Event()

        def remove_and_wait(listener):
            self.bus.remove(listener)
            self.run_with_timeout(lambda: self.bus.append(added))
            added_from_thread.set()

        listener = _CallbackListener(on_event=remove_and_wait)
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread

        self.post_event()
        self.assertTrue(added_from_thread.wait(self.TIMEOUT))
        self.assert_called(listener)
        self.post_event()
        self.assert_called(added)

        self.assertEqual(self.bus._listener_bus, [added])
        self.assertIs(self.bus._execution_thread, handler_thread)
        self.client.execute_command_as_iterator.assert_called_once()
        self.client.execute_command.assert_not_called()

        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(handler_thread)

    def test_remove_listeners_from_another_thread_and_a_callback(self):
        # One listener removes itself from its callback while another thread removes the
        # other one. Whichever runs last stops the handler thread, exactly once.
        for callback_first in [True, False]:
            with self.subTest(callback_first=callback_first):
                self.setUp()
                can_finish = threading.Event()

                def remove_self(listener):
                    if callback_first:
                        self.bus.remove(listener)
                    self.assertTrue(can_finish.wait(self.TIMEOUT))
                    if not callback_first:
                        self.bus.remove(listener)

                removing = _CallbackListener(on_event=remove_self)
                other = _CallbackListener()
                self.bus.append(removing)
                self.bus.append(other)
                handler_thread = self.bus._execution_thread

                self.post_event()

                @eventually(timeout=self.TIMEOUT, catch_assertions=True)
                def check():
                    self.assertEqual(len(removing.events), 1)

                check()
                if callback_first:
                    # The removal of the last listener waits for the event being posted, then
                    # blocks until the handler ends.
                    thread = self.start_in_thread(lambda: self.bus.remove(other))
                    self.assert_waiting_for_the_event()
                    self.assertFalse(self.server_listener_removed.is_set())
                    can_finish.set()
                    self.assert_thread_ends(thread)
                else:
                    self.run_with_timeout(lambda: self.bus.remove(other))
                    can_finish.set()

                self.assert_called(removing)
                self.assert_no_listener_left(handler_thread)

    def test_remove_a_listener_from_another_thread_while_a_callback_replaces_another(self):
        # Another thread removes one listener while the callback of the other one has removed
        # it but not yet added its replacement. remove() must wait for that event instead of
        # removing the server side listener.
        can_add = threading.Event()
        replacement = _CallbackListener()

        def replace(listener):
            self.bus.remove(listener)
            self.assertTrue(can_add.wait(self.TIMEOUT))
            self.bus.append(replacement)

        replacing = _CallbackListener(on_event=replace)
        other = _CallbackListener()
        self.bus.append(replacing)
        self.bus.append(other)
        handler_thread = self.bus._execution_thread
        self.post_event()

        @eventually(timeout=self.TIMEOUT, catch_assertions=True)
        def check():
            self.assertEqual(self.bus._listener_bus, [other])

        check()
        thread = self.start_in_thread(lambda: self.bus.remove(other))
        self.assert_waiting_for_the_event()
        can_add.set()
        self.assert_thread_ends(thread)

        self.assertEqual(self.bus._listener_bus, [replacement])
        self.assertIs(self.bus._execution_thread, handler_thread)
        self.client.execute_command.assert_not_called()
        self.post_event()
        self.assert_called(replacement)

        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(handler_thread)

    def test_remove_a_listener_from_its_callback_while_it_is_being_removed(self):
        # remove() of the last listener holds _thread_lock while it joins the handler thread,
        # which is running a callback that removes the same listener.
        listener = _CallbackListener(on_event=self.bus.remove)
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread
        self.post_event_before_the_server_removal()

        self.run_with_timeout(lambda: self.bus.remove(listener))

        self.assert_called(listener)
        self.assert_no_listener_left(handler_thread)

    def test_add_a_listener_from_a_callback_while_the_last_listener_is_being_removed(self):
        added = _CallbackListener()
        listener = _CallbackListener(on_event=lambda _: self.bus.append(added))
        self.bus.append(listener)
        old_handler_thread = self.bus._execution_thread
        self.post_event_before_the_server_removal()

        self.run_with_timeout(lambda: self.bus.remove(listener))
        self.assert_called(listener)
        self.assert_thread_ends(old_handler_thread)

        # The added listener outlives the removed server side listener, so remove() registers
        # a new one and starts a new handler thread for it before it returns.
        self.assertEqual(self.client.execute_command_as_iterator.call_count, 2)
        self.assertEqual(self.bus._listener_bus, [added])
        new_handler_thread = self.bus._execution_thread
        self.assertIsNotNone(new_handler_thread)
        self.assertIsNot(new_handler_thread, old_handler_thread)
        self.assertIs(new_handler_thread.requested_daemon, False)
        self.post_event()
        self.assert_called(added)

        self.client.execute_command.reset_mock()
        self.client.execute_command.side_effect = self.remove_server_listener
        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(new_handler_thread)

    def test_registration_failure_after_a_callback_added_a_listener(self):
        # A callback adds a listener while the last listener is being removed, and the new
        # server side listener cannot be registered.
        added = _CallbackListener()
        listener = _CallbackListener(on_event=lambda _: self.bus.append(added))
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread
        self.client.execute_command_as_iterator.side_effect = RuntimeError("no registration")
        self.post_event_before_the_server_removal()

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.run_with_timeout(lambda: self.bus.remove(listener))

        self.assert_called(listener)
        self.assert_no_listener_left(handler_thread)
        messages = [str(w.message) for w in caught]
        self.assertTrue(any("The listener is not added" in m for m in messages), messages)

    def test_failed_removal_from_another_thread_can_be_retried(self):
        listener = _CallbackListener()
        self.bus.append(listener)
        handler_thread = self.bus._execution_thread
        self.client.execute_command.side_effect = [RuntimeError("no removal"), None]

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.run_with_timeout(lambda: self.bus.remove(listener))

        messages = [str(w.message) for w in caught]
        self.assertTrue(any("please remove it again" in m for m in messages), messages)
        self.assertEqual(self.bus._listener_bus, [listener])
        self.assertTrue(handler_thread.is_alive())

        self.client.execute_command.side_effect = self.remove_server_listener
        self.run_with_timeout(lambda: self.bus.remove(listener))
        self.assert_no_listener_left(handler_thread, removals=2)

    def test_failed_removal_after_a_callback_removed_the_only_listener_is_sent_again(self):
        for retry in ["remove", "close"]:
            with self.subTest(retry=retry):
                self.setUp()
                listener = _CallbackListener(on_event=self.bus.remove)
                self.bus.append(listener)
                handler_thread = self.bus._execution_thread
                self.client.execute_command.side_effect = RuntimeError("no removal")

                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    self.post_event()
                    self.assert_called(listener)

                    @eventually(timeout=self.TIMEOUT, catch_assertions=True)
                    def check():
                        self.assertTrue(self.bus._removal_owed)

                    check()
                messages = [str(w.message) for w in caught]
                self.assertTrue(any("removed again" in m for m in messages), messages)
                self.assertTrue(handler_thread.is_alive())

                self.client.execute_command.side_effect = self.remove_server_listener
                if retry == "remove":
                    self.run_with_timeout(lambda: self.bus.remove(listener))
                else:
                    self.run_with_timeout(self.bus.close)
                self.assert_no_listener_left(handler_thread, removals=2)
                self.assertFalse(self.bus._removal_owed)

    def test_add_a_listener_after_a_failed_removal_that_reached_the_server(self):
        # The removal reaches the server, which ends the event stream, but the call fails.
        listener = _CallbackListener(on_event=self.bus.remove)
        self.bus.append(listener)
        old_handler_thread = self.bus._execution_thread

        def remove_and_fail(cmd):
            self.remove_server_listener(cmd)
            raise RuntimeError("lost response")

        self.client.execute_command.side_effect = remove_and_fail
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            self.post_event()
            self.assert_called(listener)
            self.assert_thread_ends(old_handler_thread)

            @eventually(timeout=self.TIMEOUT, catch_assertions=True)
            def check():
                self.assertTrue(self.bus._removal_owed)

            check()

        self.client.execute_command.side_effect = self.remove_server_listener
        added = _CallbackListener()
        self.run_with_timeout(lambda: self.bus.append(added))

        self.assertEqual(self.client.execute_command.call_count, 2)
        self.assertEqual(self.client.execute_command_as_iterator.call_count, 2)
        new_handler_thread = self.bus._execution_thread
        self.assertIsNot(new_handler_thread, old_handler_thread)
        # The listener was added from the daemon thread of run_with_timeout().
        self.assertIs(new_handler_thread.requested_daemon, True)
        self.post_event()
        self.assert_called(added)

        self.client.execute_command.reset_mock()
        self.run_with_timeout(self.bus.close)
        self.assert_no_listener_left(new_handler_thread)

    def test_removal_on_a_closed_session_after_a_callback_removed_the_listener(self):
        # spark.stop() can deliver a QueryTerminatedEvent while the session is closing. The
        # server side listener goes with the session, so a failed removal does not warn.
        listener = _CallbackListener(on_event=self.bus.remove)
        self.bus.append(listener)
        self.client.execute_command.side_effect = SparkConnectException(
            errorClass="NO_ACTIVE_SESSION", messageParameters={}
        )

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.post_event()
            self.assert_called(listener)

            @eventually(timeout=self.TIMEOUT, catch_assertions=True)
            def check():
                self.assertTrue(self.bus._removal_owed)

            check()

        self.assertEqual([str(w.message) for w in caught], [])
        self.client.execute_command.assert_called_once()


if __name__ == "__main__":
    from pyspark.testing import main

    main()
