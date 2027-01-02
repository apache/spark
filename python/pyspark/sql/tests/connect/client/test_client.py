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
import functools
import importlib
import inspect
import logging
import os
import signal
import sys
import sysconfig
import textwrap
import threading
import time
import types
import unittest
import uuid
from collections.abc import Generator
from typing import Any, Optional, Union
from unittest import mock

from pyspark.testing.connectutils import connect_requirement_message, should_test_connect
from pyspark.testing.utils import eventually

try:
    import IPython  # noqa: F401

    have_ipython = True
except ImportError:
    have_ipython = False

if should_test_connect:
    import google.protobuf.any_pb2 as any_pb2
    import google.protobuf.wrappers_pb2 as wrappers_pb2
    import grpc
    import pandas as pd
    import pyarrow as pa
    from google.rpc import status_pb2
    from google.rpc.error_details_pb2 import ErrorInfo

    import pyspark
    import pyspark.sql.connect
    import pyspark.sql.connect.client.core as core
    import pyspark.sql.connect.proto as proto
    from pyspark.errors import PySparkRuntimeError
    from pyspark.errors.exceptions.connect import SparkConnectGrpcException
    from pyspark.sql.connect.client import DefaultChannelBuilder, SparkConnectClient
    from pyspark.sql.connect.client.core import PlanObservedMetrics, RpcDeadlines
    from pyspark.sql.connect.client.reattach import ExecutePlanResponseReattachableIterator
    from pyspark.sql.connect.client.retries import (
        DefaultPolicy,
        Retrying,
    )
    from pyspark.sql.connect.logging import logger as connect_logger
    from pyspark.sql.connect.session import SparkSession as RemoteSparkSession
    from pyspark.sql.metrics import PlanMetrics
    from pyspark.traceback_utils import CallSite

    class TestPolicy(DefaultPolicy):
        def __init__(self):
            super().__init__(
                max_retries=3,
                backoff_multiplier=4.0,
                initial_backoff=10,
                max_backoff=10,
                jitter=10,
                min_jitter_threshold=10,
            )

    class TestException(grpc.RpcError, grpc.Call):
        """Exception mock to test retryable exceptions."""

        def __init__(
            self,
            msg,
            code=grpc.StatusCode.INTERNAL,
            trailing_status: Union[status_pb2.Status, None] = None,
        ):
            self.msg = msg
            self._code = code
            self._trailer: dict[str, Any] = {}
            if trailing_status is not None:
                self._trailer["grpc-status-details-bin"] = trailing_status.SerializeToString()

        def code(self):
            return self._code

        def __str__(self):
            return self.msg

        def details(self):
            return self.msg

        def trailing_metadata(self):
            return None if not self._trailer else self._trailer.items()

    class ResponseGenerator(Generator):
        """This class is used to generate values that are returned by the streaming
        iterator of the GRPC stub."""

        def __init__(self, funs):
            self._funs = funs
            self._iterator = iter(self._funs)

        def send(self, value: Any) -> proto.ExecutePlanResponse:
            val = next(self._iterator)
            if callable(val):
                return val()
            else:
                return val

        def throw(self, type: Any = None, value: Any = None, traceback: Any = None) -> Any:
            super().throw(type, value, traceback)

        def close(self) -> None:
            return super().close()

    class MockSparkConnectStub:
        """Simple mock class for the GRPC stub used by the re-attachable execution."""

        def __init__(self, execute_ops=None, attach_ops=None):
            self._execute_ops = execute_ops
            self._attach_ops = attach_ops
            # Call counters
            self.execute_calls = 0
            self.release_calls = 0
            self.release_until_calls = 0
            self.attach_calls = 0
            self.execute_metadata = []
            self.attach_metadata = []
            self.release_metadata = []

        def ExecutePlan(self, *args, **kwargs):
            self.execute_calls += 1
            self.execute_metadata.append(kwargs.get("metadata"))
            return self._execute_ops

        def ReattachExecute(self, *args, **kwargs):
            self.attach_calls += 1
            self.attach_metadata.append(kwargs.get("metadata"))
            return self._attach_ops

        def ReleaseExecute(self, req: proto.ReleaseExecuteRequest, *args, **kwargs):
            self.release_metadata.append(kwargs.get("metadata"))
            if req.HasField("release_all"):
                self.release_calls += 1
            elif req.HasField("release_until"):
                self.release_until_calls += 1

    class MockService:
        # Simplest mock of the SparkConnectService.
        # If this needs more complex logic, it needs to be replaced with Python mocking.

        req: Optional[proto.ExecutePlanRequest]

        OperationStatus = proto.GetStatusResponse.OperationStatus
        DEFAULT_OPERATION_STATUSES = [
            OperationStatus(
                operation_id="default-op-1",
                state=OperationStatus.OperationState.OPERATION_STATE_SUCCEEDED,
            ),
            OperationStatus(
                operation_id="default-op-2",
                state=OperationStatus.OperationState.OPERATION_STATE_RUNNING,
            ),
        ]

        def __init__(self, session_id: str, operation_statuses=None, execute_plan_responses=None):
            self._session_id = session_id
            self.req = None
            self.metadata = None
            self.client_user_context_extensions = []
            self._execute_plan_responses = execute_plan_responses
            if operation_statuses is None:
                operation_statuses = self.DEFAULT_OPERATION_STATUSES
            self._operation_statuses = {s.operation_id: s for s in operation_statuses}

        def ExecutePlan(self, req: proto.ExecutePlanRequest, metadata, timeout=None):
            self.req = req
            self.metadata = metadata
            self.client_user_context_extensions = list(req.user_context.extensions)
            if self._execute_plan_responses is not None:
                for response in self._execute_plan_responses:
                    response.session_id = self._session_id
                    response.operation_id = req.operation_id
                return self._execute_plan_responses

            resp = proto.ExecutePlanResponse()
            resp.session_id = self._session_id
            resp.operation_id = req.operation_id

            pdf = pd.DataFrame(data={"col1": [1, 2]})
            schema = pa.Schema.from_pandas(pdf)
            table = pa.Table.from_pandas(pdf)
            sink = pa.BufferOutputStream()

            writer = pa.ipc.new_stream(sink, schema=schema)
            writer.write(table)
            writer.close()

            buf = sink.getvalue()
            resp.arrow_batch.data = buf.to_pybytes()
            resp.arrow_batch.row_count = 2
            return [resp]

        def Interrupt(self, req: proto.InterruptRequest, metadata, timeout=None):
            self.req = req
            self.client_user_context_extensions = list(req.user_context.extensions)
            resp = proto.InterruptResponse()
            resp.session_id = self._session_id
            return resp

        def Config(self, req: proto.ConfigRequest, metadata, timeout=None):
            self.req = req
            self.client_user_context_extensions = list(req.user_context.extensions)
            resp = proto.ConfigResponse()
            resp.session_id = self._session_id
            if req.operation.HasField("get"):
                pair = resp.pairs.add()
                pair.key = req.operation.get.keys[0]
                pair.value = "true"  # Default value
            elif req.operation.HasField("get_with_default"):
                pair = resp.pairs.add()
                pair.key = req.operation.get_with_default.pairs[0].key
                pair.value = req.operation.get_with_default.pairs[0].value or "true"
            return resp

        def AnalyzePlan(self, req: proto.AnalyzePlanRequest, metadata, timeout=None):
            self.req = req
            self.client_user_context_extensions = list(req.user_context.extensions)
            resp = proto.AnalyzePlanResponse()
            resp.session_id = self._session_id
            # Return a minimal response with a semantic hash
            resp.semantic_hash.result = 12345
            return resp

        def GetStatus(self, req: proto.GetStatusRequest, metadata, timeout=None):
            self.req = req
            self.client_user_context_extensions = list(req.user_context.extensions)
            self.received_custom_server_session_id = req.client_observed_server_side_session_id
            resp = proto.GetStatusResponse(session_id=self._session_id)

            # Echo top-level request extensions back in the response
            if req.extensions:
                resp.extensions.extend(req.extensions)

            if not req.HasField("operation_status"):
                return resp

            # Collect operation-status-level extensions from the request to echo back
            op_status_extensions = list(req.operation_status.extensions)

            requested_ids = list(req.operation_status.operation_ids)
            if len(requested_ids) == 0:
                # Empty list — return all statuses
                resp.operation_statuses.extend(self._operation_statuses.values())
                return resp

            OperationStatus = proto.GetStatusResponse.OperationStatus
            for op_id in requested_ids:
                status = self._operation_statuses.get(op_id)
                if status is not None:
                    op_status = OperationStatus(
                        operation_id=status.operation_id,
                        state=status.state,
                    )
                else:
                    op_status = OperationStatus(
                        operation_id=op_id,
                        state=OperationStatus.OperationState.OPERATION_STATE_UNKNOWN,
                    )
                op_status.extensions.extend(op_status_extensions)
                resp.operation_statuses.append(op_status)
            return resp

    # The _cleanup_ml_cache invocation will hang in this test (no valid spark cluster)
    # and it blocks the test process exiting because it is registered as the atexit handler
    # in `SparkConnectClient` constructor. To bypass the issue, patch the method in the test.
    SparkConnectClient._cleanup_ml_cache = lambda _: None


@unittest.skipIf(not should_test_connect, connect_requirement_message)
class SparkConnectClientTestCase(unittest.TestCase):
    def test_command_iterator_yields_all_responses(self):
        command_response = proto.ExecutePlanResponse()
        command_response.pipeline_command_result.SetInParent()
        metadata_response = proto.ExecutePlanResponse()
        metadata_response.metrics.metrics.add(name="metric", plan_id=1)
        metadata_response.observed_metrics.add(name="observation")

        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._stub = MockService(
            client._session_id,
            execute_plan_responses=[command_response, metadata_response],
        )

        results = list(client.execute_command_as_iterator(proto.Command()))

        self.assertEqual(len(results), 3)
        self.assertEqual(list(results[0]), ["pipeline_command_result"])
        self.assertIsInstance(results[1], PlanMetrics)
        self.assertIsInstance(results[2], PlanObservedMetrics)

    def test_command_iterator_yields_extension(self):
        response = proto.ExecutePlanResponse()
        response.extension.Pack(wrappers_pb2.StringValue(value="unexpected"))

        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._stub = MockService(
            client._session_id,
            execute_plan_responses=[response],
        )

        results = list(client.execute_command_as_iterator(proto.Command()))

        self.assertEqual(len(results), 1)
        self.assertIsInstance(results[0], any_pb2.Any)
        value = wrappers_pb2.StringValue()
        self.assertTrue(results[0].Unpack(value))
        self.assertEqual(value.value, "unexpected")

    def test_user_agent_passthrough(self):
        client = SparkConnectClient("sc://foo/;user_agent=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        command = proto.Command()
        client.execute_command(command)

        self.assertIsNotNone(mock.req, "ExecutePlan API was not called when expected")
        self.assertRegex(mock.req.client_type, r"^bar spark/[^ ]+ os/[^ ]+ python/[^ ]+$")

    def test_user_agent_default(self):
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        command = proto.Command()
        client.execute_command(command)

        self.assertIsNotNone(mock.req, "ExecutePlan API was not called when expected")
        self.assertRegex(
            mock.req.client_type, r"^_SPARK_CONNECT_PYTHON spark/[^ ]+ os/[^ ]+ python/[^ ]+$"
        )

    def test_properties(self):
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        self.assertEqual(client.token, "bar")
        self.assertEqual(client.host, "foo")

        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        self.assertIsNone(client.token)

    def test_channel_builder(self):
        class CustomChannelBuilder(DefaultChannelBuilder):
            @property
            def userId(self) -> Optional[str]:
                return "abc"

        client = SparkConnectClient(
            CustomChannelBuilder("sc://foo/"), use_reattachable_execute=False
        )

        self.assertEqual(client._user_id, "abc")

    def test_channel_builder_metadata_is_filtered_per_call(self):
        class CustomChannelBuilder(DefaultChannelBuilder):
            def __init__(self):
                super().__init__("sc://foo/")
                self.metadata_calls = 0

            def metadata(self):
                self.metadata_calls += 1
                return iter(
                    [
                        ("authorization", f"token-{self.metadata_calls}"),
                        ("spark-connect-operation-id", "ignored"),
                    ]
                )

        builder = CustomChannelBuilder()
        client = SparkConnectClient(builder, use_reattachable_execute=False)
        try:
            self.assertEqual(client._artifact_manager._metadata, [("authorization", "token-1")])
            self.assertEqual(client._builder_metadata(), [("authorization", "token-2")])
            self.assertEqual(client._builder_metadata(), [("authorization", "token-3")])
        finally:
            client.close()

    def test_user_context_extension(self):
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        try:
            exlocal = any_pb2.Any()
            exlocal.Pack(wrappers_pb2.StringValue(value="abc"))
            exlocal2 = any_pb2.Any()
            exlocal2.Pack(wrappers_pb2.StringValue(value="def"))
            exglobal = any_pb2.Any()
            exglobal.Pack(wrappers_pb2.StringValue(value="ghi"))
            exglobal2 = any_pb2.Any()
            exglobal2.Pack(wrappers_pb2.StringValue(value="jkl"))

            exlocal_id = client.add_threadlocal_user_context_extension(exlocal)
            exglobal_id = client.add_global_user_context_extension(exglobal)

            mock.client_user_context_extensions = []
            command = proto.Command()
            client.execute_command(command)
            self.assertTrue(exlocal in mock.client_user_context_extensions)
            self.assertTrue(exglobal in mock.client_user_context_extensions)
            self.assertFalse(exlocal2 in mock.client_user_context_extensions)
            self.assertFalse(exglobal2 in mock.client_user_context_extensions)

            client.add_threadlocal_user_context_extension(exlocal2)

            mock.client_user_context_extensions = []
            plan = proto.Plan()
            client.semantic_hash(plan)  # use semantic_hash to test analyze
            self.assertTrue(exlocal in mock.client_user_context_extensions)
            self.assertTrue(exglobal in mock.client_user_context_extensions)
            self.assertTrue(exlocal2 in mock.client_user_context_extensions)
            self.assertFalse(exglobal2 in mock.client_user_context_extensions)

            client.add_global_user_context_extension(exglobal2)

            mock.client_user_context_extensions = []
            client.interrupt_all()
            self.assertTrue(exlocal in mock.client_user_context_extensions)
            self.assertTrue(exglobal in mock.client_user_context_extensions)
            self.assertTrue(exlocal2 in mock.client_user_context_extensions)
            self.assertTrue(exglobal2 in mock.client_user_context_extensions)

            client.remove_user_context_extension(exlocal_id)

            mock.client_user_context_extensions = []
            client.get_configs("foo", "bar")
            self.assertFalse(exlocal in mock.client_user_context_extensions)
            self.assertTrue(exglobal in mock.client_user_context_extensions)
            self.assertTrue(exlocal2 in mock.client_user_context_extensions)
            self.assertTrue(exglobal2 in mock.client_user_context_extensions)

            client.remove_user_context_extension(exglobal_id)

            mock.client_user_context_extensions = []
            command = proto.Command()
            client.execute_command(command)
            self.assertFalse(exlocal in mock.client_user_context_extensions)
            self.assertFalse(exglobal in mock.client_user_context_extensions)
            self.assertTrue(exlocal2 in mock.client_user_context_extensions)
            self.assertTrue(exglobal2 in mock.client_user_context_extensions)

            client.clear_user_context_extensions()

            mock.client_user_context_extensions = []
            plan = proto.Plan()
            client.semantic_hash(plan)  # use semantic_hash to test analyze
            self.assertFalse(exlocal in mock.client_user_context_extensions)
            self.assertFalse(exglobal in mock.client_user_context_extensions)
            self.assertFalse(exlocal2 in mock.client_user_context_extensions)
            self.assertFalse(exglobal2 in mock.client_user_context_extensions)

            mock.client_user_context_extensions = []
            client.interrupt_all()
            self.assertFalse(exlocal in mock.client_user_context_extensions)
            self.assertFalse(exglobal in mock.client_user_context_extensions)
            self.assertFalse(exlocal2 in mock.client_user_context_extensions)
            self.assertFalse(exglobal2 in mock.client_user_context_extensions)

            mock.client_user_context_extensions = []
            client.get_configs("foo", "bar")
            self.assertFalse(exlocal in mock.client_user_context_extensions)
            self.assertFalse(exglobal in mock.client_user_context_extensions)
            self.assertFalse(exlocal2 in mock.client_user_context_extensions)
            self.assertFalse(exglobal2 in mock.client_user_context_extensions)
        finally:
            client.close()

    def test_interrupt_all(self):
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        client.interrupt_all()
        self.assertIsNotNone(mock.req, "Interrupt API was not called when expected")

    def test_is_closed(self):
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)

        self.assertFalse(client.is_closed)
        client.close()
        self.assertTrue(client.is_closed)

    def test_channel_builder_with_session(self):
        dummy = str(uuid.uuid4())
        chan = DefaultChannelBuilder(f"sc://foo/;session_id={dummy}")
        client = SparkConnectClient(chan)
        self.assertEqual(client._session_id, chan.session_id)

    def test_session_hook(self):
        inits = 0
        calls = 0

        class TestHook(RemoteSparkSession.Hook):
            def __init__(self, _session):
                nonlocal inits
                inits += 1

            def on_execute_plan(self, req):
                nonlocal calls
                calls += 1
                return req

        session = (
            RemoteSparkSession.builder.remote("sc://foo")._registerHook(TestHook).getOrCreate()
        )
        try:
            self.assertEqual(inits, 1)
            self.assertEqual(calls, 0)
            session.client._stub = MockService(session.client._session_id)
            session.client.disable_reattachable_execute()

            # Called from _execute_and_fetch_as_iterator
            session.range(1).collect()
            self.assertEqual(inits, 1)
            self.assertEqual(calls, 1)

            # Called from _execute
            session.udf.register("test_func", lambda x: x + 1)
            self.assertEqual(inits, 1)
            self.assertEqual(calls, 2)
        finally:
            # Close the session to avoid leaking dummy session inter-test
            session.stop()

    def test_session_hook_preserved_after_new_session(self):
        calls = 0

        class TestHook(RemoteSparkSession.Hook):
            def __init__(self, _session):
                pass

            def on_execute_plan(self, req):
                nonlocal calls
                calls += 1
                return req

        # Use create() instead of getOrCreate() to avoid picking up a session (and hooks)
        # left active by other tests.
        session = RemoteSparkSession.builder.remote("sc://foo")._registerHook(TestHook).create()
        new_session = session.newSession()
        try:
            # Client-side behavior carries over to the fresh session, as in clone().
            self.assertEqual(new_session.client._session_hooks, session.client._session_hooks)
            self.assertEqual(new_session.client._rpc_deadlines, session.client._rpc_deadlines)

            new_session.client._stub = MockService(new_session.client._session_id)
            new_session.client.disable_reattachable_execute()

            # The hook still observes ExecutePlanRequests issued through the new session.
            self.assertEqual(calls, 0)
            new_session.range(1).collect()
            self.assertEqual(calls, 1)
        finally:
            # Close the clients so their atexit hooks do not try to release sessions
            # against the unreachable endpoint at interpreter shutdown.
            new_session.client.close()
            session.client.close()
            session.stop()

    def test_session_hook_preserves_operation_id(self):
        execute_plan_req = None

        class TestHook(RemoteSparkSession.Hook):
            def __init__(self, _session):
                pass

            def on_execute_plan(self, req):
                replacement = proto.ExecutePlanRequest()
                replacement.CopyFrom(req)
                replacement.ClearField("operation_id")
                return replacement

        class TestService(MockService):
            def ExecutePlan(self, req, metadata, timeout=None):
                nonlocal execute_plan_req
                execute_plan_req = req
                return super().ExecutePlan(req, metadata, timeout)

        session = (
            RemoteSparkSession.builder.remote("sc://foo")._registerHook(TestHook).getOrCreate()
        )
        try:
            mock = TestService(session.client._session_id)
            session.client._stub = mock
            session.client.disable_reattachable_execute()

            df = session.range(1)
            df.collect()
            self.assertIsNotNone(df.executionInfo)
            self.assertIsNotNone(execute_plan_req)
            assert execute_plan_req is not None
            self.assertEqual(execute_plan_req.operation_id, df.executionInfo.operation_id)
            uuid.UUID(execute_plan_req.operation_id)
        finally:
            session.stop()

    def test_new_session_preserves_custom_channel_builder(self):
        class CustomChannelBuilder(DefaultChannelBuilder):
            pass

        client = SparkConnectClient(
            CustomChannelBuilder("sc://foo/"), use_reattachable_execute=False
        )
        new_client = client.newSession()
        try:
            # newSession() deep-copies the connection configuration, so the builder
            # subclass is preserved and the original builder is left untouched.
            self.assertIsInstance(new_client._builder, CustomChannelBuilder)
            self.assertIsNot(new_client._builder, client._builder)
            # The session id is dropped from the copied parameters and regenerated.
            self.assertIsNone(new_client._builder.session_id)
            self.assertNotEqual(new_client._session_id, client._session_id)
        finally:
            new_client.close()
            client.close()

    def test_custom_operation_id(self):
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock
        req = client._execute_plan_request_with_metadata(
            operation_id="10a4c38e-7e87-40ee-9d6f-60ff0751e63b"
        )
        for resp in client._stub.ExecutePlan(req, metadata=None):
            assert resp.operation_id == "10a4c38e-7e87-40ee-9d6f-60ff0751e63b"

    def test_execute_plan_request_generates_operation_id(self):
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        try:
            req = client._execute_plan_request_with_metadata()
            uuid.UUID(req.operation_id)
        finally:
            client.close()

    def test_execute_plan_sends_operation_id_metadata(self):
        client = SparkConnectClient(
            "sc://foo/;spark-connect-operation-id=ignored", use_reattachable_execute=False
        )
        mock = MockService(client._session_id)
        client._stub = mock
        try:
            req = client._execute_plan_request_with_metadata()
            client._execute(req)
            self.assertIsNotNone(mock.metadata)
            values = [v for k, v in mock.metadata if k == "spark-connect-operation-id"]
            self.assertEqual(values, [req.operation_id])
        finally:
            client.close()

    def test_on_exit_calls_release_and_close_when_enabled(self):
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._release_session_on_exit = True
        client._closed = False

        call_tracker = {"release_session": 0, "close": 0}

        def mock_release_session():
            call_tracker["release_session"] += 1

        def mock_close():
            call_tracker["close"] += 1

        client.release_session = mock_release_session
        client.close = mock_close

        client._on_exit()

        self.assertEqual(call_tracker["release_session"], 1)
        self.assertEqual(call_tracker["close"], 1)

    def test_on_exit_does_not_call_when_release_disabled(self):
        """Test _on_exit does nothing when _release_session_on_exit is False."""
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._release_session_on_exit = False
        client._closed = False

        call_tracker = {"release_session": 0, "close": 0}

        def mock_release_session():
            call_tracker["release_session"] += 1

        def mock_close():
            call_tracker["close"] += 1

        client.release_session = mock_release_session
        client.close = mock_close

        client._on_exit()

        self.assertEqual(call_tracker["release_session"], 0)
        self.assertEqual(call_tracker["close"], 0)

    def test_on_exit_does_not_call_when_already_closed(self):
        """Test _on_exit does nothing when client is already closed."""
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._release_session_on_exit = True
        client._closed = True

        call_tracker = {"cleanup_ml_cache": 0, "release_session": 0, "close": 0}

        def mock_cleanup_ml_cache():
            call_tracker["cleanup_ml_cache"] += 1

        def mock_release_session():
            call_tracker["release_session"] += 1

        def mock_close():
            call_tracker["close"] += 1

        client._cleanup_ml_cache = mock_cleanup_ml_cache
        client.release_session = mock_release_session
        client.close = mock_close

        client._on_exit()

        self.assertEqual(call_tracker["cleanup_ml_cache"], 0)
        self.assertEqual(call_tracker["release_session"], 0)
        self.assertEqual(call_tracker["close"], 0)

    def test_on_exit_catches_release_session_exception(self):
        """Test _on_exit continues to call close even if release_session raises."""
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._release_session_on_exit = True
        client._closed = False

        call_tracker = {"release_session": 0, "close": 0}

        def mock_release_session():
            call_tracker["release_session"] += 1
            raise Exception("release error")

        def mock_close():
            call_tracker["close"] += 1

        client.release_session = mock_release_session
        client.close = mock_close

        # Should not raise
        client._on_exit()

        self.assertEqual(call_tracker["release_session"], 1)
        self.assertEqual(call_tracker["close"], 1)

    def test_on_exit_catches_close_exception(self):
        """Test _on_exit silently catches exception from close."""
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._release_session_on_exit = True
        client._closed = False

        call_tracker = {"release_session": 0, "close": 0}

        def mock_release_session():
            call_tracker["release_session"] += 1

        def mock_close():
            call_tracker["close"] += 1
            raise Exception("close error")

        client.release_session = mock_release_session
        client.close = mock_close

        # Should not raise
        client._on_exit()

        self.assertEqual(call_tracker["release_session"], 1)
        self.assertEqual(call_tracker["close"], 1)

    def test_on_exit_catches_both_exceptions(self):
        """Test _on_exit handles both release_session and close raising exceptions."""
        client = SparkConnectClient("sc://foo/", use_reattachable_execute=False)
        client._release_session_on_exit = True
        client._closed = False

        call_tracker = {"release_session": 0, "close": 0}

        def mock_release_session():
            call_tracker["release_session"] += 1
            raise Exception("release error")

        def mock_close():
            call_tracker["close"] += 1
            raise Exception("close error")

        client.release_session = mock_release_session
        client.close = mock_close

        # Should not raise
        client._on_exit()

        self.assertEqual(call_tracker["release_session"], 1)
        self.assertEqual(call_tracker["close"], 1)

    def test_get_operations_statuses_all(self):
        """Test get_operations_statuses returns all operation statuses when no IDs specified."""
        OperationStatus = proto.GetStatusResponse.OperationStatus
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        resp = client._get_operation_statuses()
        result = list(resp.operation_statuses)
        self.assertEqual(len(result), 2)
        status_map = {s.operation_id: s.state for s in result}
        self.assertEqual(
            status_map["default-op-1"],
            OperationStatus.OperationState.OPERATION_STATE_SUCCEEDED,
        )
        self.assertEqual(
            status_map["default-op-2"],
            OperationStatus.OperationState.OPERATION_STATE_RUNNING,
        )

    def test_get_operations_statuses_specific_ids(self):
        """Test get_operations_statuses filters by specific operation IDs."""
        OperationStatus = proto.GetStatusResponse.OperationStatus
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        resp = client._get_operation_statuses(operation_ids=["default-op-1", "unknown-op"])
        result = list(resp.operation_statuses)
        self.assertEqual(len(result), 2)
        status_map = {s.operation_id: s.state for s in result}
        self.assertEqual(
            status_map["default-op-1"],
            OperationStatus.OperationState.OPERATION_STATE_SUCCEEDED,
        )
        self.assertEqual(
            status_map["unknown-op"],
            OperationStatus.OperationState.OPERATION_STATE_UNKNOWN,
        )
        # Verify the request included the operation IDs
        self.assertEqual(
            set(mock.req.operation_status.operation_ids), {"default-op-1", "unknown-op"}
        )

    def test_get_operations_statuses_empty(self):
        """Test get_operations_statuses returns empty list when no operations exist."""
        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id, operation_statuses=[])
        client._stub = mock

        resp = client._get_operation_statuses()
        self.assertEqual(len(list(resp.operation_statuses)), 0)

    def test_get_operations_statuses_with_operation_extensions(self):
        """Test get_operations_statuses passes operation-level extensions and echoes them back per operation."""
        from google.protobuf import any_pb2, wrappers_pb2

        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        op_ext = any_pb2.Any()
        op_ext.Pack(wrappers_pb2.StringValue(value="op_extension"))

        resp = client._get_operation_statuses(
            operation_ids=["default-op-1", "default-op-2"],
            operation_extensions=[op_ext],
        )
        result = list(resp.operation_statuses)
        self.assertEqual(len(result), 2)
        self.assertEqual({s.operation_id for s in result}, {"default-op-1", "default-op-2"})

        # Verify operation-level extensions were included in the request
        self.assertEqual(len(mock.req.operation_status.extensions), 1)
        unpacked = wrappers_pb2.StringValue()
        mock.req.operation_status.extensions[0].Unpack(unpacked)
        self.assertEqual(unpacked.value, "op_extension")

        # Verify operation-level extensions were echoed back per operation
        for op_status in result:
            self.assertEqual(len(op_status.extensions), 1)
            echoed = wrappers_pb2.StringValue()
            op_status.extensions[0].Unpack(echoed)
            self.assertEqual(echoed.value, "op_extension")

    def test_get_operations_statuses_with_request_extensions(self):
        """Test _get_operation_statuses sends request-level extensions and echoes them back."""
        from google.protobuf import any_pb2, wrappers_pb2

        client = SparkConnectClient("sc://foo/;token=bar", use_reattachable_execute=False)
        mock = MockService(client._session_id)
        client._stub = mock

        req_ext = any_pb2.Any()
        req_ext.Pack(wrappers_pb2.StringValue(value="request_extension"))

        resp = client._get_operation_statuses(
            operation_ids=["default-op-1"],
            request_extensions=[req_ext],
        )

        # Verify the operation status is returned
        result = list(resp.operation_statuses)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].operation_id, "default-op-1")

        # Verify request-level extensions were included in the request
        self.assertEqual(len(mock.req.extensions), 1)
        unpacked = wrappers_pb2.StringValue()
        mock.req.extensions[0].Unpack(unpacked)
        self.assertEqual(unpacked.value, "request_extension")

        # Verify request-level extensions were echoed back in the response
        self.assertEqual(len(resp.extensions), 1)
        resp_echoed = wrappers_pb2.StringValue()
        resp.extensions[0].Unpack(resp_echoed)
        self.assertEqual(resp_echoed.value, "request_extension")

    def test_analyze_plan_short_deadline_fires_then_succeeds_after_disabling(self):
        """With a short deadline the call fails; after disabling deadlines it succeeds."""

        class CapturingMock(MockService):
            """Captures the timeout passed by the client; raises DEADLINE_EXCEEDED if set."""

            def __init__(self, session_id):
                super().__init__(session_id)
                self.captured_timeout = "not_called"

            def AnalyzePlan(self, req, metadata, timeout=None):
                self.captured_timeout = timeout
                if timeout is not None:
                    raise TestException("deadline exceeded", grpc.StatusCode.DEADLINE_EXCEEDED)
                return super().AnalyzePlan(req, metadata, timeout=timeout)

        client_with_deadline = SparkConnectClient(
            "sc://foo/",
            use_reattachable_execute=False,
            rpc_deadlines=RpcDeadlines(analyze_plan=0.050),
            retry_policy=dict(max_retries=0),
        )
        mock_with_deadline = CapturingMock(session_id=client_with_deadline._session_id)
        client_with_deadline._stub = mock_with_deadline
        with self.assertRaises(SparkConnectGrpcException) as cm:
            client_with_deadline._analyze("schema", plan=proto.Plan())
        self.assertEqual(cm.exception.getGrpcStatusCode(), grpc.StatusCode.DEADLINE_EXCEEDED)
        self.assertEqual(mock_with_deadline.captured_timeout, 0.050)

        client_disabled = SparkConnectClient(
            "sc://foo/",
            use_reattachable_execute=False,
            rpc_deadlines=RpcDeadlines.disabled(),
            retry_policy=dict(max_retries=0),
        )
        mock_disabled = CapturingMock(session_id=client_disabled._session_id)
        client_disabled._stub = mock_disabled
        client_disabled._analyze("schema", plan=proto.Plan())
        self.assertIsNone(mock_disabled.captured_timeout)

    def _analyze_client(self, stub_cls=None, retry_policy=None):
        client = SparkConnectClient(
            "sc://foo/",
            use_reattachable_execute=False,
            retry_policy=retry_policy or dict(max_retries=0),
        )
        client._stub = (stub_cls or MockService)(session_id=client._session_id)
        return client

    @contextlib.contextmanager
    def _info_logging(self):
        """Enable the Spark Connect logger at INFO and capture its AnalyzePlan records."""
        records = []
        with (
            # The Spark Connect logger is disabled unless SPARK_CONNECT_LOG_LEVEL is set.
            mock.patch.object(connect_logger, "disabled", False),
            self.assertLogs(connect_logger, level="INFO") as logs,
        ):
            yield records
        records.extend(r for r in logs.records if r.getMessage().startswith("AnalyzePlan("))

    @contextlib.contextmanager
    def _fake_clock(self):
        """
        Replace the clock used to time AnalyzePlan calls with one that starts at a non-zero
        reading and that only moves when `advance` is called. `Retrying` binds its own clock
        at import time, so its backoff is not affected.
        """
        clock = dict(now=1000.0)

        def advance(seconds):
            clock["now"] += seconds

        # Only `monotonic` is faked; any other use of `time` in core.py goes to the real module.
        fake_time = mock.Mock(wraps=time, monotonic=lambda: clock["now"])
        with mock.patch.object(core, "time", fake_time):
            yield advance

    @contextlib.contextmanager
    def _user_code_in_this_file(self):
        """
        Narrow PYSPARK_ROOT to the pyspark.sql.connect package so that frames in this test
        file count as user code for the real `_retrieve_stack_frames` helper.
        """
        with mock.patch.object(core, "PYSPARK_ROOT", os.path.dirname(pyspark.sql.connect.__file__)):
            yield

    @staticmethod
    def _define_as_pyspark_source(source, name):
        """
        Compile `source` as if it lived in the pyspark.sql.connect package and return the
        object called `name`, so that the real stack helper treats its frames as PySpark code.
        """
        filename = os.path.join(os.path.dirname(pyspark.sql.connect.__file__), "_fake_api.py")
        return SparkConnectClientTestCase._define_in_file(source, name, filename)

    @staticmethod
    def _define_in_file(source, name, filename):
        """
        Compile `source` under `filename` and return the object called `name`, so that stack
        frames of its code carry that filename.
        """
        namespace = {"functools": functools}
        exec(compile(textwrap.dedent(source), filename, "exec"), namespace)
        return namespace[name]

    @contextlib.contextmanager
    def _fake_python_layout(self, site_packages_in_stdlib):
        """
        Make `_is_non_user_source` see a fake standard library directory, with fake IPython (a
        package) and decorator (a single module) installed in a site-packages directory that
        is either inside it, as in conda, pyenv or Docker images, or outside it, as in a venv.
        The function only compares path strings, so the files do not need to exist.
        """
        root = os.path.join(os.sep, "fake-python")
        stdlib = os.path.join(root, "lib", "python3")
        if site_packages_in_stdlib:
            site_packages = os.path.join(stdlib, "site-packages")
        else:
            site_packages = os.path.join(root, "venv", "site-packages")
        fake_ipython = types.ModuleType("IPython")
        fake_ipython.__file__ = os.path.join(site_packages, "IPython", "__init__.py")
        fake_decorator = types.ModuleType("decorator")
        fake_decorator.__file__ = os.path.join(site_packages, "decorator.py")
        with (
            # Replace the real standard library directories with the fake one. No package
            # directory is configured, so a site-packages inside it is recognized by name alone.
            mock.patch.object(
                core, "_python_install_dirs", return_value=((os.path.join(stdlib, ""),), ())
            ),
            # `_is_non_user_source` finds the notebook packages through `sys.modules`.
            mock.patch.dict(sys.modules, {"IPython": fake_ipython, "decorator": fake_decorator}),
        ):
            yield types.SimpleNamespace(stdlib=stdlib, site_packages=site_packages)

    def test_analyze_logs_duration_and_call_site(self):
        test = self

        # Stub server whose AnalyzePlan takes exactly 0.25 s on the fake clock.
        class StepMock(MockService):
            def AnalyzePlan(self, req, metadata, timeout=None):
                test.advance(0.25)
                return super().AnalyzePlan(req, metadata, timeout=timeout)

        client = self._analyze_client(StepMock)
        call_sites = [
            CallSite(function="main", file="/app/job.py", linenum=10),
            CallSite(function="columns", file="/app/job.py", linenum=57),
        ]
        with (
            self._fake_clock() as self.advance,
            # A fixed stack, so the expected call site does not depend on how the test runs.
            mock.patch.object(
                SparkConnectClient, "_retrieve_stack_frames", return_value=call_sites
            ),
            self._info_logging() as records,
        ):
            client._analyze("schema", plan=proto.Plan())
        self.assertEqual(
            [r.getMessage() for r in records],
            ["AnalyzePlan(schema) took 250 ms, triggered by columns at /app/job.py:57"],
        )

    def test_analyze_logs_retried_call_once_with_total_duration(self):
        test = self

        # Stub server whose first AnalyzePlan attempt fails with a retryable error. Each
        # attempt takes 0.25 s on the fake clock.
        class FlakyMock(MockService):
            attempts = 0

            def AnalyzePlan(self, req, metadata, timeout=None):
                test.advance(0.25)
                FlakyMock.attempts += 1
                if FlakyMock.attempts == 1:
                    raise TestException("unavailable", grpc.StatusCode.UNAVAILABLE)
                return super().AnalyzePlan(req, metadata, timeout=timeout)

        # A 100 ms backoff between the attempts, so the duration must include it.
        client = self._analyze_client(
            FlakyMock,
            retry_policy=dict(max_retries=1, initial_backoff=100, jitter=0, max_backoff=100),
        )
        with (
            self._fake_clock() as self.advance,
            # Only makes the backoff sleep on the fake clock; the retry logic is unchanged.
            # `Retrying` otherwise sleeps through the `time.sleep` bound when retries.py is
            # imported, which does not move the fake clock.
            mock.patch.object(
                client,
                "_retrying",
                lambda: Retrying(
                    client._retry_policies,
                    sleep=self.advance,
                    max_retry_exception_elapsed_time=client._max_retry_exception_elapsed_time,
                ),
            ),
            # No user frames, so the expected message does not depend on how the test runs.
            mock.patch.object(SparkConnectClient, "_retrieve_stack_frames", return_value=[]),
            self._info_logging() as records,
        ):
            client._analyze("schema", plan=proto.Plan())
        self.assertEqual(FlakyMock.attempts, 2)
        # Two attempts of 250 ms and a 100 ms backoff.
        self.assertEqual(
            [r.getMessage() for r in records],
            ["AnalyzePlan(schema) took 600 ms, triggered by unknown call site"],
        )

    def test_analyze_logs_unknown_call_site(self):
        client = self._analyze_client()
        with (
            # Simulate a stack with no user frames.
            mock.patch.object(SparkConnectClient, "_retrieve_stack_frames", return_value=[]),
            self._info_logging() as records,
        ):
            client._analyze("semantic_hash", plan=proto.Plan())
        self.assertEqual(len(records), 1)
        self.assertIn("triggered by unknown call site", records[0].getMessage())

    def test_analyze_logs_failed_call(self):
        # Stub server whose AnalyzePlan fails with a non-retryable error.
        class FailingMock(MockService):
            def AnalyzePlan(self, req, metadata, timeout=None):
                raise TestException("boom", grpc.StatusCode.INVALID_ARGUMENT)

        client = self._analyze_client(FailingMock)
        with (
            # No user frames; this test is only about logging the failed call.
            mock.patch.object(SparkConnectClient, "_retrieve_stack_frames", return_value=[]),
            self._info_logging() as records,
        ):
            with self.assertRaises(SparkConnectGrpcException):
                client._analyze("schema", plan=proto.Plan())
        self.assertEqual(len(records), 1)
        self.assertTrue(records[0].getMessage().startswith("AnalyzePlan(schema) took "))

    def test_analyze_succeeds_when_logging_the_call_fails(self):
        client = self._analyze_client()
        with (
            # The debug call stack extension calls `_retrieve_stack_frames` on its own.
            mock.patch.dict(os.environ, {"SPARK_CONNECT_DEBUG_CLIENT_CALL_STACK": "false"}),
            # Make building the record fail, as a broken module `__file__` or a failing source
            # line lookup could.
            mock.patch.object(
                SparkConnectClient, "_retrieve_stack_frames", side_effect=RuntimeError("boom")
            ) as retrieve,
            # The Spark Connect logger is disabled unless SPARK_CONNECT_LOG_LEVEL is set.
            mock.patch.object(connect_logger, "disabled", False),
            # Sets the level to INFO for the block, so the record is attempted.
            self.assertNoLogs(connect_logger, level="INFO"),
        ):
            result = client._analyze("schema", plan=proto.Plan())
        retrieve.assert_called_once()
        self.assertIsNotNone(result)

    def test_analyze_logs_real_call_site(self):
        client = self._analyze_client()
        with self._user_code_in_this_file(), self._info_logging() as records:
            expected_line = inspect.currentframe().f_lineno + 1
            client._analyze("schema", plan=proto.Plan())
        self.assertEqual(len(records), 1)
        self.assertTrue(
            records[0]
            .getMessage()
            .endswith(f"triggered by _analyze at {__file__}:{expected_line}"),
            records[0].getMessage(),
        )

    def test_analyze_call_site_skips_cached_property_frames(self):
        # A PySpark `functools.cached_property` such as `SparkSession.version` is reached
        # through functools.py, which must not be reported as the call site.
        FakeSession = self._define_as_pyspark_source(
            """
            class FakeSession:
                def __init__(self, client):
                    self._client = client

                @functools.cached_property
                def version(self):
                    return self._client._analyze(method="spark_version")
            """,
            "FakeSession",
        )
        session = FakeSession(self._analyze_client())
        with self._user_code_in_this_file(), self._info_logging() as records:
            expected_line = inspect.currentframe().f_lineno + 1
            session.version
        self.assertEqual(len(records), 1)
        self.assertTrue(
            records[0].getMessage().endswith(f"triggered by version at {__file__}:{expected_line}"),
            records[0].getMessage(),
        )

    def test_analyze_call_site_unknown_on_standard_library_thread(self):
        # When every frame before PySpark is standard-library code, e.g. on a thread started by the
        # client, the record has no user frame to name and says `unknown call site`, even when
        # PySpark runs a user callback, such as a streaming query listener, on that thread.
        client = self._analyze_client()
        with self._user_code_in_this_file(), self._info_logging() as records:
            thread = threading.Thread(
                target=client._analyze, args=("schema",), kwargs=dict(plan=proto.Plan())
            )
            thread.start()
            thread.join()
        self.assertEqual(len(records), 1)
        self.assertTrue(
            records[0].getMessage().endswith("triggered by unknown call site"),
            records[0].getMessage(),
        )

    def test_analyze_call_site_skips_frozen_standard_library_frames(self):
        # CPython 3.11+ runs frozen standard library modules such as runpy under a synthetic
        # `<frozen ...>` filename, e.g. when a process starts with `python -m`.
        call = self._define_in_file(
            """
            def call(client, plan):
                client._analyze(method="schema", plan=plan)
            """,
            "call",
            "<frozen runpy>",
        )
        client = self._analyze_client()
        with self._user_code_in_this_file(), self._info_logging() as records:
            expected_line = inspect.currentframe().f_lineno + 1
            call(client, proto.Plan())
            # On a thread, every frame before PySpark is standard library code.
            thread = threading.Thread(target=call, args=(client, proto.Plan()))
            thread.start()
            thread.join()
        self.assertEqual(len(records), 2)
        self.assertTrue(
            records[0]
            .getMessage()
            .endswith(f"triggered by _analyze at {__file__}:{expected_line}"),
            records[0].getMessage(),
        )
        self.assertTrue(
            records[1].getMessage().endswith("triggered by unknown call site"),
            records[1].getMessage(),
        )

    @unittest.skipIf(not have_ipython, "IPython is not installed")
    def test_analyze_call_site_skips_notebook_display_frames(self):
        # A notebook cell that ends in a DataFrame is displayed through IPython's formatters
        # (wrapped by the decorator package on IPython 8), which must not be reported as the
        # call site.
        from IPython.core.formatters import DisplayFormatter

        FakeDataFrame = self._define_as_pyspark_source(
            """
            class FakeDataFrame:
                def __init__(self, client):
                    self._client = client

                def __repr__(self):
                    self._client._analyze(method="spark_version")
                    return "FakeDataFrame"
            """,
            "FakeDataFrame",
        )
        client = self._analyze_client()
        df = FakeDataFrame(client)
        with (
            self._user_code_in_this_file(),
            self._info_logging() as records,
        ):
            expected_line = inspect.currentframe().f_lineno + 1
            DisplayFormatter().format(df)
        self.assertEqual(len(records), 1)
        self.assertTrue(
            records[0].getMessage().endswith(f"at {__file__}:{expected_line}"),
            records[0].getMessage(),
        )

    def test_notebook_display_sources_are_not_user_code(self):
        for site_packages_in_stdlib in (True, False):
            with (
                self.subTest(site_packages_in_stdlib=site_packages_in_stdlib),
                self._fake_python_layout(site_packages_in_stdlib) as layout,
            ):
                is_non_user = core._is_non_user_source
                site = layout.site_packages
                self.assertTrue(is_non_user(os.path.join(site, "IPython", "lib", "pretty.py")))
                self.assertTrue(is_non_user(os.path.join(site, "decorator.py")))
                self.assertTrue(is_non_user(os.path.join(layout.stdlib, "functools.py")))
                self.assertFalse(is_non_user(os.path.join(site, "mylib", "helpers.py")))
                self.assertFalse(is_non_user(os.path.join(site, "decorator_extras.py")))
                self.assertFalse(is_non_user(os.path.join(os.sep, "app", "my_job.py")))
        # decorator releases before 5.0 compile wrappers under synthetic filenames, and frozen
        # standard library modules run under one too.
        self.assertTrue(core._is_non_user_source("<decorator-gen-17>"))
        self.assertTrue(core._is_non_user_source("<frozen runpy>"))
        self.assertFalse(core._is_non_user_source("<stdin>"))

    def test_every_stdlib_dir_is_checked(self):
        # `_python_install_dirs` lists both the loaded and the configured standard library
        # directory, which differ when one goes through a symlink, so each must be consulted.
        real = os.path.join(os.sep, "fake-python", "real", "lib", "python3")
        link = os.path.join(os.sep, "fake-python", "link", "lib", "python3")
        with mock.patch.object(
            core,
            "_python_install_dirs",
            # Replace the real directories with a fake layout; only path strings are compared.
            return_value=((os.path.join(real, ""), os.path.join(link, "")), ()),
        ):
            is_non_user = core._is_non_user_source
            self.assertTrue(is_non_user(os.path.join(real, "functools.py")))
            self.assertTrue(is_non_user(os.path.join(link, "functools.py")))
            self.assertFalse(is_non_user(os.path.join(link, "site-packages", "mylib", "a.py")))
            self.assertFalse(is_non_user(os.path.join(os.sep, "app", "my_job.py")))

    def test_package_dir_with_other_name_in_stdlib_is_user_code(self):
        # Some layouts configure a package directory inside the standard library directory
        # under a name other than site-packages, e.g. vendor-packages.
        stdlib = os.path.join(os.sep, "fake-python", "lib", "python3")
        vendor = os.path.join(stdlib, "vendor-packages")
        with mock.patch.object(
            core,
            "_python_install_dirs",
            # Replace the real directories with a fake layout; only path strings are compared.
            return_value=((os.path.join(stdlib, ""),), (os.path.join(vendor, ""),)),
        ):
            self.assertFalse(core._is_non_user_source(os.path.join(vendor, "mylib", "a.py")))
            self.assertTrue(core._is_non_user_source(os.path.join(stdlib, "functools.py")))

    def test_python_install_dirs(self):
        stdlib_dirs, package_dirs = core._python_install_dirs()
        self.assertIn(os.path.join(os.path.normcase(os.path.dirname(os.__file__)), ""), stdlib_dirs)
        self.assertIn(os.path.join(os.path.normcase(sysconfig.get_path("stdlib")), ""), stdlib_dirs)
        self.assertIn(
            os.path.join(os.path.normcase(sysconfig.get_path("purelib")), ""), package_dirs
        )
        self.assertTrue(core._is_non_user_source(functools.__file__))

    def test_installed_notebook_display_sources_are_not_user_code(self):
        # IPython versions that wrap their display formatters with the decorator package, such as
        # IPython 8 and 9.2, put its frames between the notebook cell and PySpark, so check each
        # of these packages that is installed.
        checked = 0
        for name in ("IPython", "ipykernel", "decorator"):
            try:
                module = importlib.import_module(name)
            except ImportError:
                continue
            self.assertTrue(core._is_non_user_source(module.__file__), name)
            checked += 1
        if checked == 0:
            self.skipTest("No notebook display package is installed")

    def test_analyze_call_site_skips_fake_notebook_display_frames(self):
        # Runs without IPython installed: a display function compiled under a notebook package
        # path or a generated decorator filename calls a PySpark API, as IPython does when a
        # notebook cell ends in a DataFrame.
        FakeDataFrame = self._define_as_pyspark_source(
            """
            class FakeDataFrame:
                def __init__(self, client):
                    self._client = client

                def __repr__(self):
                    self._client._analyze(method="spark_version")
                    return "FakeDataFrame"
            """,
            "FakeDataFrame",
        )
        display_source = """
            def display(obj):
                return repr(obj)
            """
        for site_packages_in_stdlib in (True, False):
            with self._fake_python_layout(site_packages_in_stdlib) as layout:
                display_files = [
                    os.path.join(layout.site_packages, "IPython", "core", "formatters.py"),
                    "<decorator-gen-1>",
                ]
                for display_file in display_files:
                    display = self._define_in_file(display_source, "display", display_file)
                    df = FakeDataFrame(self._analyze_client())
                    with (
                        self.subTest(layout=layout.site_packages, display_file=display_file),
                        self._user_code_in_this_file(),
                        self._info_logging() as records,
                    ):
                        expected_line = inspect.currentframe().f_lineno + 1
                        display(df)
                    self.assertEqual(len(records), 1)
                    self.assertTrue(
                        records[0]
                        .getMessage()
                        .endswith(f"triggered by __repr__ at {__file__}:{expected_line}"),
                        records[0].getMessage(),
                    )

    def test_analyze_does_not_capture_call_site_when_logging_disabled(self):
        client = self._analyze_client()
        with (
            # The debug call stack extension calls `_retrieve_stack_frames` on its own.
            mock.patch.dict(os.environ, {"SPARK_CONNECT_DEBUG_CLIENT_CALL_STACK": "false"}),
            mock.patch.object(connect_logger, "disabled", True),
            # Spy on the stack helper to check that it is never called.
            mock.patch.object(SparkConnectClient, "_retrieve_stack_frames") as retrieve,
            self.assertNoLogs(connect_logger, level="INFO"),
        ):
            client._analyze("schema", plan=proto.Plan())
        retrieve.assert_not_called()

    def test_analyze_does_not_capture_call_site_when_logger_above_info(self):
        # SPARK_CONNECT_LOG_LEVEL=WARN enables the logger, but not at INFO. Pin the level, since
        # the suite may run with SPARK_CONNECT_LOG_LEVEL set to another level.
        self.addCleanup(connect_logger.setLevel, connect_logger.level)
        connect_logger.setLevel(logging.WARNING)
        client = self._analyze_client()
        with (
            # The debug call stack extension calls `_retrieve_stack_frames` on its own.
            mock.patch.dict(os.environ, {"SPARK_CONNECT_DEBUG_CLIENT_CALL_STACK": "false"}),
            mock.patch.object(connect_logger, "disabled", False),
            # Spy on the stack helper and the log call to check that neither is called.
            mock.patch.object(SparkConnectClient, "_retrieve_stack_frames") as retrieve,
            mock.patch.object(SparkConnectClient, "_log_analyze_call") as log_call,
            self.assertNoLogs(connect_logger, level="WARNING"),
        ):
            client._analyze("schema", plan=proto.Plan())
        retrieve.assert_not_called()
        log_call.assert_not_called()

    def test_each_rpc_receives_configured_deadline(self):
        """Every RPC that accepts a deadline should forward it as timeout to the stub."""

        class TimeoutCapturingMock(MockService):
            """Records the timeout kwarg for each RPC call."""

            def __init__(self, session_id):
                super().__init__(session_id)
                self.captured_timeouts = {}

            def AnalyzePlan(self, req, metadata, timeout=None):
                self.captured_timeouts["AnalyzePlan"] = timeout
                return super().AnalyzePlan(req, metadata, timeout=timeout)

            def Config(self, req, metadata, timeout=None):
                self.captured_timeouts["Config"] = timeout
                return super().Config(req, metadata, timeout=timeout)

            def Interrupt(self, req, metadata, timeout=None):
                self.captured_timeouts["Interrupt"] = timeout
                return super().Interrupt(req, metadata, timeout=timeout)

            def ReleaseSession(self, req, metadata, timeout=None):
                self.captured_timeouts["ReleaseSession"] = timeout
                resp = proto.ReleaseSessionResponse()
                resp.session_id = self._session_id
                return resp

            def GetStatus(self, req, metadata, timeout=None):
                self.captured_timeouts["GetStatus"] = timeout
                return super().GetStatus(req, metadata, timeout=timeout)

        deadlines = RpcDeadlines(
            analyze_plan=11.0,
            config=22.0,
            interrupt=33.0,
            release_session=44.0,
            get_status=55.0,
        )
        client = SparkConnectClient(
            "sc://foo/",
            use_reattachable_execute=False,
            rpc_deadlines=deadlines,
            retry_policy=dict(max_retries=0),
        )
        mock = TimeoutCapturingMock(session_id=client._session_id)
        client._stub = mock

        client._analyze("schema", plan=proto.Plan())
        self.assertEqual(mock.captured_timeouts["AnalyzePlan"], 11.0)

        op = proto.ConfigRequest.Operation()
        op.get.keys.append("spark.sql.shuffle.partitions")
        client.config(op)
        self.assertEqual(mock.captured_timeouts["Config"], 22.0)

        client.interrupt_all()
        self.assertEqual(mock.captured_timeouts["Interrupt"], 33.0)

        client.release_session()
        self.assertEqual(mock.captured_timeouts["ReleaseSession"], 44.0)

        client._get_operation_statuses()
        self.assertEqual(mock.captured_timeouts["GetStatus"], 55.0)

    def test_remove_cached_relation_uses_release_relation_deadline(self):
        """CachedRemoteRelation.__del__ must bound its release RPC with the release_relation
        deadline.

        Regression test: the RemoveRemoteCachedRelation cleanup is a blocking, non-reattachable
        ExecutePlan call issued from a finalizer with no other timeout at any layer. Without a
        client-side deadline it can hang forever if the response is never delivered, which on the
        foreachBatch Connect path stalls the streaming query indefinitely (the Python worker never
        sends its completion signal and the driver JVM blocks on the per-batch read).
        """
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        from pyspark.sql.connect.plan import CachedRemoteRelation

        def make_relation(deadlines):
            client = SparkConnectClient(
                "sc://foo/",
                use_reattachable_execute=False,
                rpc_deadlines=deadlines,
                retry_policy=dict(max_retries=0),
            )
            captured = {}

            def fake_call(req, metadata=None, timeout="unset"):
                captured["timeout"] = timeout
                return proto.ExecutePlanResponse()

            client._channel = MagicMock()
            client._channel.unary_unary.return_value = fake_call
            rel = CachedRemoteRelation("df-id-123", spark_session=SimpleNamespace(client=client))
            return rel, captured

        # A configured deadline is forwarded as the gRPC call timeout.
        rel, captured = make_relation(RpcDeadlines(release_relation=44.0))
        rel.__del__()
        self.assertEqual(captured["timeout"], 44.0)

        # Disabled deadlines forward None (opt out; rely on transport/server-side timeouts).
        rel, captured = make_relation(RpcDeadlines.disabled())
        rel.__del__()
        self.assertIsNone(captured["timeout"])


@unittest.skipIf(not should_test_connect, connect_requirement_message)
class SparkConnectClientReattachTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.request = proto.ExecutePlanRequest()
        self.retrying = lambda: Retrying(TestPolicy())
        self.response = proto.ExecutePlanResponse(
            response_id="1",
        )
        self.finished = proto.ExecutePlanResponse(
            result_complete=proto.ExecutePlanResponse.ResultComplete(),
            response_id="2",
        )

    def _stub_with(self, execute=None, attach=None):
        return MockSparkConnectStub(
            execute_ops=ResponseGenerator(execute) if execute is not None else None,
            attach_ops=ResponseGenerator(attach) if attach is not None else None,
        )

    def test_basic_flow(self):
        stub = self._stub_with([self.response, self.finished])
        ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
        for b in ite:
            pass

        def check_all():
            self.assertEqual(0, stub.attach_calls)
            self.assertEqual(1, stub.release_until_calls)
            self.assertEqual(1, stub.release_calls)
            self.assertEqual(1, stub.execute_calls)

        eventually(timeout=1, catch_assertions=True)(check_all)()

    def test_operation_id_metadata_is_sent_on_all_rpcs(self):
        metadata = [("spark-connect-operation-id", "operation-id")]
        stub = self._stub_with([self.response], [self.finished])
        ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, metadata)
        for _ in ite:
            pass

        def check_all():
            self.assertEqual(stub.execute_metadata, [metadata])
            self.assertEqual(stub.attach_metadata, [metadata])
            self.assertTrue(stub.release_metadata)
            self.assertTrue(all(value == metadata for value in stub.release_metadata))

        eventually(timeout=1, catch_assertions=True)(check_all)()

    def test_fail_during_execute(self):
        def fatal():
            raise TestException("Fatal")

        stub = self._stub_with([self.response, fatal])
        with self.assertRaises(TestException):
            ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
            for b in ite:
                pass

        def check():
            self.assertEqual(0, stub.attach_calls)
            self.assertEqual(1, stub.release_calls)
            self.assertEqual(1, stub.release_until_calls)
            self.assertEqual(1, stub.execute_calls)

        eventually(timeout=1, catch_assertions=True)(check)()

    def test_fail_and_retry_during_execute(self):
        def non_fatal():
            raise TestException("Non Fatal", grpc.StatusCode.UNAVAILABLE)

        stub = self._stub_with(
            [self.response, non_fatal], [self.response, self.response, self.finished]
        )
        ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
        for b in ite:
            pass

        def check():
            self.assertEqual(1, stub.attach_calls)
            self.assertEqual(1, stub.release_calls)
            self.assertEqual(3, stub.release_until_calls)
            self.assertEqual(1, stub.execute_calls)

        eventually(timeout=1, catch_assertions=True)(check)()

    def test_fail_and_retry_during_reattach(self):
        count = 0

        def non_fatal():
            nonlocal count
            if count < 2:
                count += 1
                raise TestException("Non Fatal", grpc.StatusCode.UNAVAILABLE)
            else:
                return proto.ExecutePlanResponse()

        stub = self._stub_with(
            [self.response, non_fatal], [self.response, non_fatal, self.response, self.finished]
        )
        ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
        for b in ite:
            pass

        def check():
            self.assertEqual(2, stub.attach_calls)
            self.assertEqual(3, stub.release_until_calls)
            self.assertEqual(1, stub.release_calls)
            self.assertEqual(1, stub.execute_calls)

        eventually(timeout=1, catch_assertions=True)(check)()

    def test_not_found_recovers(self):
        """SPARK-48056: Assert that the client recovers from session or operation not
        found error if no partial responses were previously received.
        """

        def not_found_recovers(error_code: str):
            def not_found():
                raise TestException(
                    error_code,
                    grpc.StatusCode.UNAVAILABLE,
                    trailing_status=status_pb2.Status(code=14, message=error_code, details=""),
                )

            stub = self._stub_with([not_found, self.finished])
            ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])

            for _ in ite:
                pass

            def checks():
                self.assertEqual(2, stub.execute_calls)
                self.assertEqual(0, stub.attach_calls)
                self.assertEqual(1, stub.release_calls)
                self.assertEqual(0, stub.release_until_calls)

            eventually(timeout=1, catch_assertions=True)(checks)()

        parameters = ["INVALID_HANDLE.SESSION_NOT_FOUND", "INVALID_HANDLE.OPERATION_NOT_FOUND"]
        for b in parameters:
            not_found_recovers(b)

    def test_not_found_fails(self):
        """SPARK-48056: Assert that the client fails from session or operation not found error
        if a partial response was previously received.
        """

        def not_found_fails(error_code: str):
            def not_found():
                raise TestException(
                    error_code,
                    grpc.StatusCode.UNAVAILABLE,
                    trailing_status=status_pb2.Status(code=14, message=error_code, details=""),
                )

            stub = self._stub_with([self.response], [not_found])

            with self.assertRaises(PySparkRuntimeError) as e:
                ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
                for _ in ite:
                    pass

            self.assertTrue("RESPONSE_ALREADY_RECEIVED" in e.exception.getMessage())
            self.assertTrue(error_code in e.exception.getMessage())

            def checks():
                self.assertEqual(1, stub.execute_calls)
                self.assertEqual(1, stub.attach_calls)
                self.assertEqual(1, stub.release_calls)
                self.assertEqual(1, stub.release_until_calls)

            eventually(timeout=1, catch_assertions=True)(checks)()

        parameters = ["INVALID_HANDLE.SESSION_NOT_FOUND", "INVALID_HANDLE.OPERATION_NOT_FOUND"]
        for b in parameters:
            not_found_fails(b)

    def test_observed_session_id(self):
        stub = self._stub_with([self.response, self.finished])
        ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
        session_id = "test-session-id"

        reattach = ite._create_reattach_execute_request()
        self.assertEqual(reattach.client_observed_server_side_session_id, "")

        self.request.client_observed_server_side_session_id = session_id
        reattach = ite._create_reattach_execute_request()
        self.assertEqual(reattach.client_observed_server_side_session_id, session_id)

    def test_deadline_exceeded_triggers_reattach(self):
        """DEADLINE_EXCEEDED mid-stream on ExecutePlan should trigger a ReattachExecute."""

        def deadline_exceeded():
            raise TestException("deadline", grpc.StatusCode.DEADLINE_EXCEEDED)

        stub = self._stub_with(
            [self.response, deadline_exceeded],
            [self.response, self.finished],
        )
        ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
        for _ in ite:
            pass

        def check():
            self.assertEqual(1, stub.execute_calls)
            self.assertEqual(1, stub.attach_calls)
            self.assertEqual(1, stub.release_calls)

        eventually(timeout=1, catch_assertions=True)(check)()

    def test_deadline_exceeded_mid_stream_completes_successfully(self):
        """After a mid-stream DEADLINE_EXCEEDED, reattach resumes and all responses are collected."""

        response2 = proto.ExecutePlanResponse(response_id="2")
        response3 = proto.ExecutePlanResponse(response_id="3")

        def deadline_exceeded():
            raise TestException("deadline", grpc.StatusCode.DEADLINE_EXCEEDED)

        finished = proto.ExecutePlanResponse(
            result_complete=proto.ExecutePlanResponse.ResultComplete(),
            response_id="final",
        )
        stub = self._stub_with(
            [self.response, response2, deadline_exceeded],
            [response3, finished],
        )
        collected = []
        ite = ExecutePlanResponseReattachableIterator(self.request, stub, self.retrying, [])
        for r in ite:
            if not r.HasField("result_complete"):
                collected.append(r.response_id)

        self.assertEqual(collected, ["1", "2", "3"])

        def check():
            self.assertEqual(1, stub.execute_calls)
            self.assertEqual(1, stub.attach_calls)
            self.assertEqual(1, stub.release_calls)

        eventually(timeout=1, catch_assertions=True)(check)()

    def _scripted_stub(self, execute, reattach, empty_hold_s=0.0, now=time.monotonic, advance=None):
        """A stub that scripts each ExecutePlan and ReattachExecute stream by kind."""

        class ScriptedStub:
            def __init__(self):
                self._lock = threading.Lock()
                self._scripts = {"ExecutePlan": list(execute), "ReattachExecute": list(reattach)}
                self._calls = {"ExecutePlan": 0, "ReattachExecute": 0}
                self.times = []
                self.reattach_requests = []

            def set_reattach(self, script):
                with self._lock:
                    self._scripts["ReattachExecute"] = list(script)
                    self._calls["ReattachExecute"] = 0

            def request_times(self, *names):
                with self._lock:
                    return [at for name, at in self.times if name in names]

            def gaps(self, *names):
                times = self.request_times(*names)
                return [round(b - a, 6) for a, b in zip(times, times[1:])]

            def _next_stream(self, method):
                with self._lock:
                    self.times.append((method, now()))
                    script = self._scripts[method]
                    idx = self._calls[method]
                    self._calls[method] = idx + 1
                    kind = script[min(idx, len(script) - 1)]

                def stream():
                    if kind == "complete":
                        yield proto.ExecutePlanResponse(
                            response_id=str(uuid.uuid4()),
                            result_complete=proto.ExecutePlanResponse.ResultComplete(),
                        )
                    elif kind == "batch_then_end":
                        yield proto.ExecutePlanResponse(response_id="first")
                    elif kind == "response":
                        yield proto.ExecutePlanResponse(response_id=str(uuid.uuid4()))
                    elif kind == "empty":
                        if empty_hold_s:
                            if advance is not None:
                                advance(empty_hold_s)
                            else:
                                time.sleep(empty_hold_s)
                    elif kind == "unavailable":
                        raise TestException("unavailable", grpc.StatusCode.UNAVAILABLE)
                    else:
                        raise ValueError(f"Unknown stream {kind}")

                return stream()

            def ExecutePlan(self, req, *args, **kwargs):
                return self._next_stream("ExecutePlan")

            def ReattachExecute(self, req, *args, **kwargs):
                with self._lock:
                    self.reattach_requests.append(req)
                return self._next_stream("ReattachExecute")

            def ReleaseExecute(self, req, *args, **kwargs):
                return proto.ReleaseExecuteResponse()

        return ScriptedStub()

    def _run_paced_script(self, execute, reattach, empty_hold_s=0.0):
        """Run ExecutePlanResponseReattachableIterator against a scripted stub with a fake clock."""
        t = [0.0]
        sleeps = []

        def now():
            return t[0]

        def advance(seconds):
            t[0] += seconds

        def fake_sleep(seconds):
            sleeps.append(seconds)
            t[0] += seconds

        stub = self._scripted_stub(
            execute, reattach, empty_hold_s=empty_hold_s, now=now, advance=advance
        )

        def retrying():
            return Retrying(DefaultPolicy(), sleep=fake_sleep, now=now)

        with mock.patch("pyspark.sql.connect.client.reattach.time.monotonic", now):
            ite = ExecutePlanResponseReattachableIterator(self.request, stub, retrying, [])
            responses = list(ite)
        return stub, responses, sleeps

    def test_reattaches_after_empty_streams_are_paced(self):
        # Empty ReattachExecute streams are paced by DefaultPolicy (0, 50, 200, 800 ms, then
        # 3.2-3.7 s with jitter), rather than spinning in a busy loop, and each reattach resumes
        # from the last response read.
        stub, responses, sleeps = self._run_paced_script(
            execute=["batch_then_end"],
            reattach=["empty"] * 5 + ["complete"],
        )
        self.assertEqual(len(responses), 2)
        self.assertEqual(len(stub.reattach_requests), 6)
        self.assertEqual([r.last_response_id for r in stub.reattach_requests], ["first"] * 6)
        times = stub.request_times("ReattachExecute")
        # First two at 0 s, then after 50, 200 and 800 ms: 5 in the first 3 s.
        for actual, expected in zip(times[:5], [0.0, 0.0, 0.05, 0.25, 1.05]):
            self.assertAlmostEqual(actual, expected)
        self.assertTrue(3.2 <= sleeps[3] <= 3.7, sleeps)
        self.assertEqual(len([at for at in times if at < 3.0]), 5)

    def test_a_response_resets_the_pacing_of_empty_streams(self):
        # Three empty streams, a response, three empty streams and the end: the waits are 0, 50
        # and 200 ms, then 0, 50 and 200 ms again, 0.5 s in all. Without the reset, the last
        # waits would be 0.8, 3.2 and 12.8 s.
        empty = ["empty"] * 3
        stub, responses, sleeps = self._run_paced_script(
            execute=["batch_then_end"],
            reattach=empty + ["response"] + empty + ["complete"],
        )
        self.assertEqual(len(responses), 3)
        self.assertEqual(len(stub.reattach_requests), 8)
        self.assertEqual([round(s, 6) for s in sleeps], [0.05, 0.2, 0.05, 0.2])

    def test_empty_streams_held_open_add_no_wait(self):
        # A server holding each empty stream open for 1 s (as for senderMaxStreamDuration) gets
        # no added wait: four empty streams held 1 s each are reattached 1 s apart.
        stub, responses, sleeps = self._run_paced_script(
            execute=["batch_then_end"],
            reattach=["empty"] * 4 + ["complete"],
            empty_hold_s=1.0,
        )
        self.assertEqual(len(responses), 2)
        self.assertEqual(len(stub.reattach_requests), 5)
        self.assertEqual(sleeps, [])
        self.assertEqual(stub.gaps("ReattachExecute"), [1.0, 1.0, 1.0, 1.0])

    def test_empty_streams_held_open_do_not_grow_the_pacing(self):
        # Ten empty streams held open for 300 ms each are reattached at once with no growth of
        # the backoff. If held-open streams grew the backoff, waits from the fourth on would be
        # 0.5, 2.9 and 12.5 s.
        stub, responses, sleeps = self._run_paced_script(
            execute=["batch_then_end"],
            reattach=["empty"] * 10 + ["complete"],
            empty_hold_s=0.3,
        )
        self.assertEqual(len(responses), 2)
        self.assertEqual(len(stub.reattach_requests), 11)
        self.assertEqual(sleeps, [])
        self.assertEqual(stub.gaps("ReattachExecute"), [0.3] * 10)

    def test_an_unavailable_error_keeps_the_pacing_of_empty_streams(self):
        # Three empty streams, a reattach that fails with UNAVAILABLE, an empty stream and the
        # end. The retry of the failure waits its own 50 ms, and the empty streams around it are
        # paced by one backoff: the waits after them are 0, 50 and 200 ms, then 800 ms.
        stub, responses, _ = self._run_paced_script(
            execute=["batch_then_end"],
            reattach=["empty"] * 3 + ["unavailable", "empty", "complete"],
        )
        self.assertEqual(len(responses), 2)
        self.assertEqual(len(stub.reattach_requests), 6)
        self.assertEqual(stub.gaps("ReattachExecute"), [0.0, 0.05, 0.2, 0.05, 0.8])

    def test_an_execute_plan_stream_with_no_response_is_paced(self):
        # The ExecutePlan stream ends with no response, then two reattached streams do too, and
        # the third gives a response. The ExecutePlan stream is the first empty stream, so the
        # waits after the three are 0, 50 and 200 ms; after the response, the end is read at once.
        stub, responses, _ = self._run_paced_script(
            execute=["empty"],
            reattach=["empty"] * 2 + ["batch_then_end", "complete"],
        )
        self.assertEqual(len(responses), 2)
        self.assertEqual(len(stub.request_times("ExecutePlan")), 1)
        self.assertEqual(len(stub.reattach_requests), 4)
        self.assertEqual(
            stub.gaps("ExecutePlan", "ReattachExecute"),
            [0.0, 0.05, 0.2, 0.0],
        )

    def test_reattaches_that_make_progress_are_not_bounded(self):
        # Each stream that the server ends early sends a new response first: the result goes on
        # for as many reattaches as it takes, with no wait.
        stub, responses, sleeps = self._run_paced_script(
            execute=["batch_then_end"],
            reattach=["response"] * 50 + ["complete"],
        )
        self.assertEqual(len(responses), 52)
        self.assertEqual(len(stub.reattach_requests), 51)
        self.assertEqual(sleeps, [])

    @unittest.skipIf(
        threading.current_thread() is not threading.main_thread()
        or not hasattr(signal, "pthread_kill"),
        "SIGINT delivery to main thread requires main thread and signal.pthread_kill",
    )
    def test_an_interrupt_ends_the_wait_between_empty_streams(self):
        # Ctrl-C after the fifth ReattachExecute, 0.2 s into the 3.2 to 3.7 s wait after it,
        # ends the wait at once with KeyboardInterrupt and no more calls.
        stub = self._scripted_stub(execute=["batch_then_end"], reattach=["empty"])
        main_tid = threading.main_thread().ident
        done = threading.Event()
        lock = threading.Lock()
        interrupted_at = []

        def send_sigint():
            deadline = time.monotonic() + 10
            while len(stub.request_times("ReattachExecute")) < 5 and time.monotonic() < deadline:
                if done.wait(0.01):
                    return
            if done.wait(0.2):
                return
            with lock:
                if done.is_set():
                    return
                if len(stub.request_times("ReattachExecute")) == 5:
                    interrupted_at.append(time.monotonic())
                    signal.pthread_kill(main_tid, signal.SIGINT)
            if interrupted_at and done.wait(5):
                return
            stub.set_reattach(["complete"])

        previous = signal.signal(signal.SIGINT, signal.default_int_handler)
        helper = threading.Thread(target=send_sigint, daemon=True)
        interrupted = False
        ite = ExecutePlanResponseReattachableIterator(
            self.request, stub, lambda: Retrying(DefaultPolicy()), []
        )
        try:
            helper.start()
            try:
                list(ite)
            except KeyboardInterrupt:
                interrupted = True
            ended = time.monotonic()
        finally:
            with lock:
                done.set()
            helper.join(15)
            signal.signal(signal.SIGINT, previous)
            ite.close()

        self.assertTrue(interrupted, "KeyboardInterrupt was not raised during empty-stream wait")
        self.assertLess(ended - interrupted_at[0], 1.0)
        self.assertEqual(len(stub.request_times("ReattachExecute")), 5)

    def test_server_unreachable(self):
        # DNS resolution should fail for "foo". This error is a retriable UNAVAILABLE error.
        client = SparkConnectClient(
            "sc://foo", use_reattachable_execute=False, retry_policy=dict(max_retries=0)
        )
        with self.assertRaises(SparkConnectGrpcException) as cm:
            command = proto.Command()
            client.execute_command(command)
        err = cm.exception
        self.assertEqual(err.getGrpcStatusCode(), grpc.StatusCode.UNAVAILABLE)
        self.assertEqual(err.getErrorClass(), None)
        self.assertEqual(err.getSqlState(), None)

    def test_error_codes(self):
        msg = "Something went wrong on the server"

        def raise_without_status():
            raise TestException(msg=msg, trailing_status=None)

        def raise_without_status_unauthenticated():
            raise TestException(msg=msg, code=grpc.StatusCode.UNAUTHENTICATED)

        def raise_without_status_permission_denied():
            raise TestException(msg=msg, code=grpc.StatusCode.PERMISSION_DENIED)

        def raise_without_details():
            status = status_pb2.Status(
                code=grpc.StatusCode.INTERNAL.value[0], message=msg, details=[]
            )
            raise TestException(msg=msg, trailing_status=status)

        def raise_without_metadata():
            any = any_pb2.Any()
            any.Pack(ErrorInfo())
            status = status_pb2.Status(
                code=grpc.StatusCode.INTERNAL.value[0], message=msg, details=[any]
            )
            raise TestException(msg=msg, trailing_status=status)

        def raise_with_error_class():
            any = any_pb2.Any()
            any.Pack(ErrorInfo(metadata=dict(errorClass="TEST_ERROR_CLASS")))
            status = status_pb2.Status(
                code=grpc.StatusCode.INTERNAL.value[0], message=msg, details=[any]
            )
            raise TestException(msg=msg, trailing_status=status)

        def raise_with_sql_state():
            any = any_pb2.Any()
            any.Pack(ErrorInfo(metadata=dict(sqlState="TEST_SQL_STATE")))
            status = status_pb2.Status(
                code=grpc.StatusCode.INTERNAL.value[0], message=msg, details=[any]
            )
            raise TestException(msg=msg, trailing_status=status)

        test_cases = [
            (raise_without_status, grpc.StatusCode.INTERNAL, None, None),
            (raise_without_status_unauthenticated, grpc.StatusCode.UNAUTHENTICATED, None, None),
            (raise_without_status_permission_denied, grpc.StatusCode.PERMISSION_DENIED, None, None),
            (raise_without_details, grpc.StatusCode.INTERNAL, None, None),
            (raise_without_metadata, grpc.StatusCode.INTERNAL, None, None),
            (raise_with_error_class, grpc.StatusCode.INTERNAL, "TEST_ERROR_CLASS", None),
            (raise_with_sql_state, grpc.StatusCode.INTERNAL, None, "TEST_SQL_STATE"),
        ]

        for (
            response_function,
            expected_status_code,
            expected_error_class,
            expected_sql_state,
        ) in test_cases:
            client = SparkConnectClient(
                "sc://foo", use_reattachable_execute=False, retry_policy=dict(max_retries=0)
            )
            client._stub = self._stub_with([response_function])
            with self.assertRaises(SparkConnectGrpcException) as cm:
                command = proto.Command()
                client.execute_command(command)
            err = cm.exception
            self.assertEqual(err.getGrpcStatusCode(), expected_status_code)
            self.assertEqual(err.getErrorClass(), expected_error_class)
            self.assertEqual(err.getSqlState(), expected_sql_state)


if __name__ == "__main__":
    from pyspark.testing import main

    main()
