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
__all__ = [
    "ChannelBuilder",
    "DefaultChannelBuilder",
    "RpcDeadlines",
    "SparkConnectClient",
]

import atexit
import concurrent.futures
import copy
import functools
import logging
import os
import pickle
import platform
import sys
import threading
import time
import traceback
import urllib.parse
import uuid
import weakref
from dataclasses import dataclass, fields
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    NoReturn,
    Optional,
    Set,
    Tuple,
    Type,
    Union,
    cast,
)

import google.protobuf.message
import grpc
import pandas as pd
import pyarrow as pa
from google.protobuf import any_pb2, text_format
from google.rpc import error_details_pb2
from grpc_status import rpc_status

import pyspark
import pyspark.sql.connect.proto as pb2
import pyspark.sql.connect.proto.base_pb2_grpc as grpc_lib
import pyspark.sql.connect.types as types
from pyspark.accumulators import SpecialAccumulatorIds, specialAccumulatorSer
from pyspark.errors import (
    PySparkAssertionError,
    PySparkNotImplementedError,
    PySparkValueError,
)
from pyspark.errors.exceptions.connect import (
    SparkConnectException,
    SparkConnectGrpcException,
    convert_exception,
    convert_observation_errors,
)
from pyspark.resource.information import ResourceInformation
from pyspark.sql.connect.client.artifact import ArtifactManager
from pyspark.sql.connect.client.reattach import ExecutePlanResponseReattachableIterator
from pyspark.sql.connect.client.retries import (
    DEFAULT_MAX_RETRY_EXCEPTION_ELAPSED_TIME,
    DefaultPolicy,
    Retrying,
    RetryPolicy,
)
from pyspark.sql.connect.conversion import (
    proto_to_storage_level,
    storage_level_to_proto,
)
from pyspark.sql.connect.expressions import (
    CommonInlineUserDefinedFunction,
    JavaUDF,
    LiteralExpression,
    PythonUDF,
)
from pyspark.sql.connect.logging import logger
from pyspark.sql.connect.observation import Observation
from pyspark.sql.connect.plan import (
    CommonInlineUserDefinedDataSource,
    CommonInlineUserDefinedTableFunction,
    PythonDataSource,
    PythonUDTF,
)
from pyspark.sql.connect.profiler import ConnectProfilerCollector
from pyspark.sql.connect.proto.base_pb2 import FetchErrorDetailsResponse
from pyspark.sql.connect.shell.progress import Progress, ProgressHandler, from_proto
from pyspark.sql.connect.utils import get_python_ver
from pyspark.sql.metrics import ExecutionInfo, MetricValue, ObservedMetrics, PlanMetrics
from pyspark.sql.pandas.conversion import _convert_arrow_table_to_pandas
from pyspark.sql.pandas.types import from_arrow_schema
from pyspark.sql.types import DataType, StructType
from pyspark.storagelevel import StorageLevel
from pyspark.traceback_utils import CallSite
from pyspark.util import PythonEvalType, disable_gc, is_remote_only
from pyspark.version import __version__

if TYPE_CHECKING:
    from google.rpc.error_details_pb2 import ErrorInfo
    from google.rpc.status_pb2 import Status

    from pyspark.sql.connect._typing import DataTypeOrString
    from pyspark.sql.connect.session import SparkSession
    from pyspark.sql.datasource import DataSource


PYSPARK_ROOT = os.path.dirname(pyspark.__file__)
_OPERATION_ID_METADATA_KEY = "spark-connect-operation-id"


@dataclass(frozen=True)
class RpcDeadlines:
    """Per-RPC timeout configuration for :class:`SparkConnectClient`.

    Each field controls the timeout (in seconds as a float) for one gRPC call type. Set a field to
    ``None`` to disable the per-RPC timeout for that call. Use :meth:`RpcDeadlines.disabled` to
    create an instance with all timeouts disabled.

    Note on ``reattachable_execute_plan`` and ``reattach_execute``: these timeouts apply to each
    individual gRPC stream segment, not to the overall query execution lifetime. When a deadline
    fires, the server-side operation continues running; the client opens a new ReattachExecute
    stream to resume receiving results. Non-reattachable query ExecutePlan calls have no deadline
    because a timeout there would kill the execution with no recovery path.

    Note on ``release_relation``: the RemoveRemoteCachedRelation cleanup command is sent over a
    blocking, non-reattachable ExecutePlan call issued from
    :meth:`CachedRemoteRelation.__del__`. Unlike a query ExecutePlan, a timeout here does not kill
    any recoverable execution -- it only abandons a best-effort cache eviction that the server also
    performs independently -- so this call is given a bounded deadline. Without it the finalizer
    can block forever if the release response is never delivered, which (on the foreachBatch
    Connect path) stalls the streaming query indefinitely.

    Note on ``release_ml_cache``: targeted and session-wide ML cache cleanup use one
    non-reattachable ExecutePlan call. Its deadline bounds best-effort cleanup from model
    finalizers or client shutdown without starting another retry or reattachment interval.
    """

    reattachable_execute_plan: Optional[float] = 10 * 60  # 10 min
    reattach_execute: Optional[float] = 10 * 60  # 10 min
    analyze_plan: Optional[float] = 60 * 60  # 1 hour
    add_artifacts: Optional[float] = 60 * 60  # 1 hour
    config: Optional[float] = 10 * 60  # 10 min
    interrupt: Optional[float] = 10 * 60  # 10 min
    release_session: Optional[float] = 10 * 60  # 10 min
    artifact_status: Optional[float] = 10 * 60  # 10 min
    clone_session: Optional[float] = 10 * 60  # 10 min
    get_status: Optional[float] = 10 * 60  # 10 min
    fetch_error_details: Optional[float] = 10 * 60  # 10 min
    release_relation: Optional[float] = 60  # 1 min; short: per-batch finalizer
    release_ml_cache: Optional[float] = 60  # 1 min; best-effort cleanup

    def __post_init__(self) -> None:
        for field in fields(self):
            value = getattr(self, field.name)
            if value is not None and value <= 0:
                raise PySparkValueError(
                    message=(
                        f"RpcDeadlines.{field.name} must be a positive number or None, "
                        f"got {value!r}"
                    ),
                )

    @classmethod
    def disabled(cls) -> "RpcDeadlines":
        """Create an :class:`RpcDeadlines` with all per-RPC timeouts disabled.

        Use this when you want to rely solely on server-side or network-layer timeouts.
        """
        return cls(
            reattachable_execute_plan=None,
            reattach_execute=None,
            analyze_plan=None,
            add_artifacts=None,
            config=None,
            interrupt=None,
            release_session=None,
            artifact_status=None,
            clone_session=None,
            get_status=None,
            fetch_error_details=None,
            release_relation=None,
            release_ml_cache=None,
        )


def _import_zstandard_if_available() -> Optional[Any]:
    """
    Import zstandard if available, otherwise return None.
    This is used to handle the case when zstandard is not installed.
    """
    try:
        import zstandard

        return zstandard
    except ImportError:
        return None


class ChannelBuilder:
    """
    This is a helper class that is used to create a GRPC channel based on the given
    connection string per the documentation of Spark Connect.

    The standard implementation is in :class:`DefaultChannelBuilder`.
    """

    PARAM_USE_SSL = "use_ssl"
    PARAM_TOKEN = "token"
    PARAM_USER_ID = "user_id"
    PARAM_USER_AGENT = "user_agent"
    PARAM_SESSION_ID = "session_id"
    PARAM_GRPC_KEEPALIVE_ENABLED = "grpc_keepalive_enabled"
    PARAM_GRPC_KEEPALIVE_TIME_MS = "grpc_keepalive_time_ms"
    PARAM_GRPC_KEEPALIVE_TIMEOUT_MS = "grpc_keepalive_timeout_ms"
    PARAM_GRPC_KEEPALIVE_WITHOUT_CALLS = "grpc_keepalive_without_calls"

    GRPC_MAX_MESSAGE_LENGTH_DEFAULT = 128 * 1024 * 1024

    # Detects a silently-dead connection (e.g. a NAT gateway/load balancer dropping an idle
    # connection mapping without sending a TCP RST/FIN) via gRPC/HTTP2 keepalive PINGs, so a
    # blocked RPC (such as streaming query awaitTermination()) surfaces as UNAVAILABLE instead
    # of hanging forever. Mirrors the JVM client's defaults (SparkConnectClient.scala). See
    # SPARK-58094.
    GRPC_DEFAULT_KEEPALIVE_ENABLED = True
    GRPC_DEFAULT_KEEPALIVE_TIME_MS = 60 * 1000
    GRPC_DEFAULT_KEEPALIVE_TIMEOUT_MS = 20 * 1000
    GRPC_DEFAULT_KEEPALIVE_WITHOUT_CALLS = True

    GRPC_DEFAULT_OPTIONS = [
        ("grpc.max_send_message_length", GRPC_MAX_MESSAGE_LENGTH_DEFAULT),
        ("grpc.max_receive_message_length", GRPC_MAX_MESSAGE_LENGTH_DEFAULT),
    ]

    def __init__(
        self,
        channelOptions: Optional[List[Tuple[str, Any]]] = None,
        params: Optional[Dict[str, str]] = None,
    ):
        self._interceptors: List[grpc.UnaryStreamClientInterceptor] = []
        self._params: Dict[str, str] = params or dict()
        self._channel_options: List[Tuple[str, Any]] = ChannelBuilder.GRPC_DEFAULT_OPTIONS.copy()

        if channelOptions is not None:
            for key, value in channelOptions:
                self.setChannelOption(key, value)

    def get(self, key: str) -> Any:
        """
        Parameters
        ----------
        key : str
            Parameter key name.
        Returns
        -------
        The parameter value if present, raises exception otherwise.
        """
        return self._params[key]

    def getDefault(self, key: str, default: Any) -> Any:
        return self._params.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self._params[key] = value

    def setChannelOption(self, key: str, value: Any) -> None:
        # overwrite option if it exists already else append it
        for i, option in enumerate(self._channel_options):
            if option[0] == key:
                self._channel_options[i] = (key, value)
                return
        self._channel_options.append((key, value))

    def add_interceptor(self, interceptor: grpc.UnaryStreamClientInterceptor) -> None:
        self._interceptors.append(interceptor)

    def toChannel(self) -> grpc.Channel:
        """
        The actual channel builder implementations should implement this function
        to return grpc Channel.
        This function should generally use self._insecure_channel or
        self._secure_channel so that configuration options are applied
        appropriately.
        """
        raise PySparkNotImplementedError

    @property
    def host(self) -> str:
        """
        The hostname where this client intends to connect.
        This is used for end-user display purpose in REPL
        """
        raise PySparkNotImplementedError

    def _insecure_channel(self, target: Any, **kwargs: Any) -> grpc.Channel:
        channel = grpc.insecure_channel(target, options=self._effective_channel_options(), **kwargs)

        if len(self._interceptors) > 0:
            logger.debug(f"Applying interceptors ({self._interceptors})")
            channel = grpc.intercept_channel(channel, *self._interceptors)
        return channel

    def _secure_channel(self, target: Any, credentials: Any, **kwargs: Any) -> grpc.Channel:
        channel = grpc.secure_channel(
            target, credentials, options=self._effective_channel_options(), **kwargs
        )

        if len(self._interceptors) > 0:
            logger.debug(f"Applying interceptors ({self._interceptors})")
            channel = grpc.intercept_channel(channel, *self._interceptors)
        return channel

    @property
    def userId(self) -> Optional[str]:
        """
        Returns
        -------
        The user_id (extracted from connection string or configured by other means).
        """
        return self._params.get(ChannelBuilder.PARAM_USER_ID, None)

    @property
    def token(self) -> Optional[str]:
        return self._params.get(
            ChannelBuilder.PARAM_TOKEN, os.environ.get("SPARK_CONNECT_AUTHENTICATE_TOKEN")
        )

    @property
    def keepalive_enabled(self) -> bool:
        """
        Whether the client sends gRPC/HTTP2 keepalive PINGs to detect a silently-dead
        connection. Enabled by default; can be turned off as an escape hatch, e.g. if it
        interacts badly with a particular network path, or a client environment is prone to
        stalls long enough to trip false-positive disconnects.
        """
        return (
            self.getDefault(
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_ENABLED,
                str(ChannelBuilder.GRPC_DEFAULT_KEEPALIVE_ENABLED),
            ).lower()
            == "true"
        )

    @property
    def keepalive_time_ms(self) -> int:
        """Idle time (in milliseconds) before sending a gRPC/HTTP2 keepalive PING."""
        return int(
            self.getDefault(
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_TIME_MS,
                ChannelBuilder.GRPC_DEFAULT_KEEPALIVE_TIME_MS,
            )
        )

    @property
    def keepalive_timeout_ms(self) -> int:
        """Time (in milliseconds) to wait for a keepalive PING ack before failing."""
        return int(
            self.getDefault(
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_TIMEOUT_MS,
                ChannelBuilder.GRPC_DEFAULT_KEEPALIVE_TIMEOUT_MS,
            )
        )

    @property
    def keepalive_without_calls(self) -> bool:
        """Whether to keep sending keepalive PINGs when there are no in-flight RPCs."""
        return (
            self.getDefault(
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_WITHOUT_CALLS,
                str(ChannelBuilder.GRPC_DEFAULT_KEEPALIVE_WITHOUT_CALLS),
            ).lower()
            == "true"
        )

    def _effective_channel_options(self) -> List[Tuple[str, Any]]:
        """
        Returns ``self._channel_options`` with the keepalive options
        (:attr:`keepalive_enabled`/:attr:`keepalive_time_ms`/:attr:`keepalive_timeout_ms`/
        :attr:`keepalive_without_calls`) applied, unless a caller already set one of those
        specific keys explicitly via ``channelOptions``/:meth:`setChannelOption`, in which case
        the explicit value wins.
        """
        options = list(self._channel_options)
        if not self.keepalive_enabled:
            return options
        existing_keys = {k for k, _ in options}
        for key, value in (
            ("grpc.keepalive_time_ms", self.keepalive_time_ms),
            ("grpc.keepalive_timeout_ms", self.keepalive_timeout_ms),
            ("grpc.keepalive_permit_without_calls", 1 if self.keepalive_without_calls else 0),
        ):
            if key not in existing_keys:
                options.append((key, value))
        return options

    def metadata(self) -> Iterable[Tuple[str, str]]:
        """
        Builds the GRPC specific metadata list to be injected into the request. All
        parameters will be converted to metadata except ones that are explicitly used
        by the channel.
        Returns
        -------
        A list of tuples (key, value)
        """
        return [
            (k, self._params[k])
            for k in self._params
            if k
            not in [
                ChannelBuilder.PARAM_TOKEN,
                ChannelBuilder.PARAM_USE_SSL,
                ChannelBuilder.PARAM_USER_ID,
                ChannelBuilder.PARAM_USER_AGENT,
                ChannelBuilder.PARAM_SESSION_ID,
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_ENABLED,
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_TIME_MS,
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_TIMEOUT_MS,
                ChannelBuilder.PARAM_GRPC_KEEPALIVE_WITHOUT_CALLS,
            ]
        ]

    @property
    def session_id(self) -> Optional[str]:
        """
        Returns
        -------
        The session_id extracted from the parameters of the connection string or `None` if not
        specified.
        """
        session_id = self._params.get(ChannelBuilder.PARAM_SESSION_ID, None)
        if session_id is not None:
            try:
                uuid.UUID(session_id, version=4)
            except ValueError as ve:
                raise PySparkValueError(
                    errorClass="INVALID_SESSION_UUID_ID",
                    messageParameters={"arg_name": "session_id", "origin": str(ve)},
                )
        return session_id

    @property
    def userAgent(self) -> str:
        """
        Returns
        -------
        user_agent : str
            The user_agent parameter specified in the connection string,
            or "_SPARK_CONNECT_PYTHON" when not specified.
            The returned value will be percent encoded.
        """
        user_agent = self._params.get(
            ChannelBuilder.PARAM_USER_AGENT,
            os.getenv("SPARK_CONNECT_USER_AGENT", "_SPARK_CONNECT_PYTHON"),
        )

        ua_len = len(urllib.parse.quote(user_agent))
        if ua_len > 2048:
            raise SparkConnectException(
                f"'user_agent' parameter should not exceed 2048 characters after URL "
                f"escaping, found {ua_len} characters."
            )
        return " ".join(
            [
                user_agent,
                f"spark/{__version__}",
                f"os/{platform.uname().system.lower()}",
                f"python/{platform.python_version()}",
            ]
        )


class DefaultChannelBuilder(ChannelBuilder):
    """
    This is a helper class that is used to create a GRPC channel based on the given
    connection string per the documentation of Spark Connect.

    .. versionadded:: 3.4.0

    Examples
    --------
    >>> cb =  DefaultChannelBuilder("sc://localhost")
    ... cb.endpoint
    "localhost:15002"

    >>> cb = DefaultChannelBuilder("sc://localhost/;use_ssl=true;token=aaa")
    ... cb.secure
    True

    >>> cb = DefaultChannelBuilder("sc://localhost/;grpc_keepalive_time_ms=30000")
    ... cb.keepalive_time_ms
    30000
    """

    @staticmethod
    def default_port() -> int:
        if "SPARK_TESTING" in os.environ and not is_remote_only():
            from pyspark.sql.session import SparkSession as PySparkSession

            # In the case when Spark Connect uses the local mode, it starts the regular Spark
            # session that starts Spark Connect server that sets `SparkSession._instantiatedSession`
            # via SparkSession.__init__.
            #
            # We are getting the actual server port from the Spark session via Py4J to address
            # the case when the server port is set to 0 (in which allocates an ephemeral port).
            #
            # This is only used in the test/development mode.
            session = PySparkSession._instantiatedSession

            if session is not None:
                jvm = session._jvm
                return getattr(
                    getattr(
                        jvm,
                        "org.apache.spark.sql.connect.service.SparkConnectService$",
                    ),
                    "MODULE$",
                ).localPort()
        return 15002

    def __init__(self, url: str, channelOptions: Optional[List[Tuple[str, Any]]] = None) -> None:
        """
        Constructs a new channel builder. This is used to create the proper GRPC channel from
        the connection string.

        Parameters
        ----------
        url : str
            Spark Connect connection string
        channelOptions: list of tuple, optional
            Additional options that can be passed to the GRPC channel construction.
        """

        super().__init__(channelOptions=channelOptions)

        # Explicitly check the scheme of the URL.
        if url[:5] != "sc://":
            raise PySparkValueError(
                errorClass="INVALID_CONNECT_URL",
                messageParameters={
                    "detail": "The URL must start with 'sc://'. Please update the URL to "
                    "follow the correct format, e.g., 'sc://hostname:port'.",
                },
            )
        # Rewrite the URL to use http as the scheme so that we can leverage
        # Python's built-in parser.
        tmp_url = "http" + url[2:]
        self.url = urllib.parse.urlparse(tmp_url)
        if len(self.url.path) > 0 and self.url.path != "/":
            raise PySparkValueError(
                errorClass="INVALID_CONNECT_URL",
                messageParameters={
                    "detail": f"The path component '{self.url.path}' must be empty. Please update "
                    f"the URL to follow the correct format, e.g., 'sc://hostname:port'.",
                },
            )
        self._extract_attributes()

    def _extract_attributes(self) -> None:
        if len(self.url.params) > 0:
            parts = self.url.params.split(";")
            for p in parts:
                kv = p.split("=")
                if len(kv) != 2:
                    raise PySparkValueError(
                        errorClass="INVALID_CONNECT_URL",
                        messageParameters={
                            "detail": f"Parameter '{p}' should be provided as a "
                            f"key-value pair separated by an equal sign (=). Please update "
                            f"the parameter to follow the correct format, e.g., 'key=value'.",
                        },
                    )
                self.set(kv[0], urllib.parse.unquote(kv[1]))

        if not self.url.hostname:
            raise PySparkValueError(
                errorClass="INVALID_CONNECT_URL",
                messageParameters={
                    "detail": f"Hostname is missing in the URL: '{self.url.geturl()}'. "
                    "Please update the URL to follow the correct format, "
                    "e.g., 'sc://hostname:port'.",
                },
            )
        self._host = f"[{self.url.hostname}]" if ":" in self.url.hostname else self.url.hostname
        self._port = (
            self.url.port if self.url.port is not None else DefaultChannelBuilder.default_port()
        )

    @property
    def secure(self) -> bool:
        return self.use_ssl or self.token is not None

    @property
    def use_ssl(self) -> bool:
        return self.getDefault(ChannelBuilder.PARAM_USE_SSL, "").lower() == "true"

    @property
    def host(self) -> str:
        """
        The hostname where this client intends to connect.
        """
        return self._host

    @property
    def endpoint(self) -> str:
        return f"{self._host}:{self._port}"

    def toChannel(self) -> grpc.Channel:
        """
        Applies the parameters of the connection string and creates a new
        GRPC channel according to the configuration. Passes optional channel options to
        construct the channel.

        Returns
        -------
        GRPC Channel instance.
        """

        if not self.secure:
            return self._insecure_channel(self.endpoint)
        elif not self.use_ssl and self._host == "localhost":
            creds = grpc.local_channel_credentials()

            if self.token is not None:
                creds = grpc.composite_channel_credentials(
                    creds, grpc.access_token_call_credentials(self.token)
                )
            return self._secure_channel(self.endpoint, creds)
        else:
            creds = grpc.ssl_channel_credentials()

            if self.token is not None:
                creds = grpc.composite_channel_credentials(
                    creds, grpc.access_token_call_credentials(self.token)
                )

            return self._secure_channel(self.endpoint, creds)


class PlanObservedMetrics(ObservedMetrics):
    def __init__(self, name: str, metrics: List[pb2.Expression.Literal], keys: List[str]):
        self._name = name
        self._metrics = metrics
        self._keys = keys if keys else [f"observed_metric_{i}" for i in range(len(self.metrics))]

    def __repr__(self) -> str:
        return f"Plan observed({self._name}={self._metrics})"

    @property
    def name(self) -> str:
        return self._name

    @property
    def metrics(self) -> List[pb2.Expression.Literal]:
        return self._metrics

    @property
    def pairs(self) -> dict[str, Any]:
        result = {}
        for x in range(len(self._metrics)):
            result[self.keys[x]] = LiteralExpression._to_value(self.metrics[x])
        return result

    @property
    def keys(self) -> List[str]:
        return self._keys

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable dictionary representation of this observed metrics.

        Returns
        -------
        dict
            A dictionary with keys 'name', 'keys', and 'pairs'.
        """
        return {
            "name": self._name,
            "keys": self._keys,
            "pairs": self.pairs,
        }


_ExecutePlanResponseItem = Union[
    "pa.RecordBatch",
    StructType,
    PlanMetrics,
    PlanObservedMetrics,
    Dict[str, Any],
    any_pb2.Any,
]


class AnalyzeResult:
    def __init__(
        self,
        schema: Optional[DataType],
        explain_string: Optional[str],
        tree_string: Optional[str],
        is_local: Optional[bool],
        is_streaming: Optional[bool],
        input_files: Optional[List[str]],
        spark_version: Optional[str],
        parsed: Optional[DataType],
        is_same_semantics: Optional[bool],
        semantic_hash: Optional[int],
        storage_level: Optional[StorageLevel],
        ddl_string: Optional[str],
    ):
        self.schema = schema
        self.explain_string = explain_string
        self.tree_string = tree_string
        self.is_local = is_local
        self.is_streaming = is_streaming
        self.input_files = input_files
        self.spark_version = spark_version
        self.parsed = parsed
        self.is_same_semantics = is_same_semantics
        self.semantic_hash = semantic_hash
        self.storage_level = storage_level
        self.ddl_string = ddl_string

    @classmethod
    def fromProto(cls, pb: Any) -> "AnalyzeResult":
        schema: Optional[DataType] = None
        explain_string: Optional[str] = None
        tree_string: Optional[str] = None
        is_local: Optional[bool] = None
        is_streaming: Optional[bool] = None
        input_files: Optional[List[str]] = None
        spark_version: Optional[str] = None
        parsed: Optional[DataType] = None
        is_same_semantics: Optional[bool] = None
        semantic_hash: Optional[int] = None
        storage_level: Optional[StorageLevel] = None
        ddl_string: Optional[str] = None

        if pb.HasField("schema"):
            schema = types.proto_schema_to_pyspark_data_type(pb.schema.schema)
        elif pb.HasField("explain"):
            explain_string = pb.explain.explain_string
        elif pb.HasField("tree_string"):
            tree_string = pb.tree_string.tree_string
        elif pb.HasField("is_local"):
            is_local = pb.is_local.is_local
        elif pb.HasField("is_streaming"):
            is_streaming = pb.is_streaming.is_streaming
        elif pb.HasField("input_files"):
            input_files = pb.input_files.files
        elif pb.HasField("spark_version"):
            spark_version = pb.spark_version.version
        elif pb.HasField("ddl_parse"):
            parsed = types.proto_schema_to_pyspark_data_type(pb.ddl_parse.parsed)
        elif pb.HasField("same_semantics"):
            is_same_semantics = pb.same_semantics.result
        elif pb.HasField("semantic_hash"):
            semantic_hash = pb.semantic_hash.result
        elif pb.HasField("persist"):
            pass
        elif pb.HasField("unpersist"):
            pass
        elif pb.HasField("get_storage_level"):
            storage_level = proto_to_storage_level(pb.get_storage_level.storage_level)
        elif pb.HasField("json_to_ddl"):
            ddl_string = pb.json_to_ddl.ddl_string
        else:
            raise SparkConnectException("No analyze result found!")

        return AnalyzeResult(
            schema,
            explain_string,
            tree_string,
            is_local,
            is_streaming,
            input_files,
            spark_version,
            parsed,
            is_same_semantics,
            semantic_hash,
            storage_level,
            ddl_string,
        )


class ConfigResult:
    def __init__(self, pairs: List[Tuple[str, Optional[str]]], warnings: List[str]):
        self.pairs = pairs
        self.warnings = warnings

    @classmethod
    def fromProto(cls, pb: pb2.ConfigResponse) -> "ConfigResult":
        return ConfigResult(
            pairs=[(pair.key, pair.value if pair.HasField("value") else None) for pair in pb.pairs],
            warnings=list(pb.warnings),
        )


def _is_pyspark_source(filename: str) -> bool:
    """Check if the given filename is from the pyspark package."""
    return filename.startswith(PYSPARK_ROOT)


# Packages that call into PySpark on behalf of user code when a notebook displays a cell
# result. Some IPython versions wrap their display formatters with the `decorator` package.
_NOTEBOOK_DISPLAY_MODULES = ("IPython", "ipykernel", "decorator")

# Code that runs under a synthetic filename instead of a path, and that is never a line the user
# wrote: decorator releases before 5.0 compile each wrapper as `<decorator-gen-N>`, and CPython
# 3.11+ runs frozen standard library modules (runpy, os, codecs, the importlib bootstrap) as
# `<frozen NAME>`, e.g. when a process starts with `python -m`.
_SYNTHETIC_NON_USER_PREFIXES = ("<decorator-gen-", "<frozen ")

# Names of the third-party package directories that may sit inside the standard library
# directory, as in conda, pyenv or Docker images without a venv.
_SITE_PACKAGES_DIR_NAMES = ("site-packages", "dist-packages")


def _normalize_dir(path: str) -> str:
    # `normcase` makes the comparisons case-insensitive where the filesystem is (Windows).
    return os.path.join(os.path.normcase(path), "")


@functools.lru_cache(maxsize=None)
def _python_install_dirs() -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    """
    Return the standard library directories and the third-party package directories of this
    interpreter, normalized and with a trailing separator.

    Frames carry the path that modules were loaded from, which may differ from the configured
    one when it goes through a symlink, so both are listed. They are computed on first use
    because only the opt-in AnalyzePlan INFO record needs them.
    """
    import sysconfig

    stdlib_dirs = {
        _normalize_dir(os.path.dirname(os.__file__)),
        _normalize_dir(sysconfig.get_path("stdlib")),
    }
    package_dirs = {_normalize_dir(sysconfig.get_path(name)) for name in ("purelib", "platlib")}
    return tuple(stdlib_dirs), tuple(package_dirs)


def _is_non_user_source(filename: str) -> bool:
    """
    Check if the given filename belongs to the Python standard library or to the notebook
    display machinery, i.e. code that may call into PySpark but is not user application code.

    Standard library code is recognized by its directory, except for frozen standard library
    modules, which carry a synthetic `<frozen ...>` filename instead of a path and are treated
    as standard library code too.
    """
    if filename.startswith(_SYNTHETIC_NON_USER_PREFIXES):
        return True
    path = os.path.normcase(filename)
    stdlib_dirs, package_dirs = _python_install_dirs()
    for stdlib_dir in stdlib_dirs:
        if path.startswith(stdlib_dir):
            # Third-party packages may be installed under the standard library directory, as in
            # conda, pyenv or Docker images without a venv. Those are checked below.
            top_level = path[len(stdlib_dir) :].split(os.sep, 1)[0]
            if top_level not in _SITE_PACKAGES_DIR_NAMES and not path.startswith(package_dirs):
                return True
            break
    for name in _NOTEBOOK_DISPLAY_MODULES:
        module_file = getattr(sys.modules.get(name), "__file__", None)
        if module_file is None:
            continue
        module_file = os.path.normcase(module_file)
        if os.path.basename(module_file) == "__init__.py":
            # A package: match every file under its directory.
            if path.startswith(os.path.dirname(module_file) + os.sep):
                return True
        elif path == module_file:
            return True
    return False


class SparkConnectClient(object):
    """
    Conceptually the remote spark session that communicates with the server
    """

    # Thread id currently executing a best-effort ML-cache RPC (clean_cache / delete), or None.
    # Used to detect re-entrant ML-cache RPCs on the same thread: a CPython finalizer
    # (RemoteModelRef.__del__ -> del_remote_cache -> _delete_ml_cache) can fire while the GIL is
    # released inside a blocking ML-cache RPC, issuing a second blocking RPC on the same thread
    # that deadlocks the gRPC channel and hangs until the test/process timeout. See the guards in
    # _cleanup_ml_cache / _delete_ml_cache.
    _ml_cache_rpc_thread: Optional[int] = None

    def __init__(
        self,
        connection: Union[str, ChannelBuilder],
        user_id: Optional[str] = None,
        channel_options: Optional[List[Tuple[str, Any]]] = None,
        retry_policy: Optional[Dict[str, Any]] = None,
        use_reattachable_execute: bool = True,
        session_hooks: Optional[list["SparkSession.Hook"]] = None,
        allow_arrow_batch_chunking: bool = True,
        preferred_arrow_chunk_size: Optional[int] = None,
        rpc_deadlines: Optional[RpcDeadlines] = None,
        max_retry_exception_elapsed_time: Optional[float] = None,
    ):
        """
        Creates a new SparkSession for the Spark Connect interface.

        Parameters
        ----------
        connection : str or :class:`ChannelBuilder`
            Connection string that is used to extract the connection parameters and configure
            the GRPC connection. Or instance of ChannelBuilder that creates GRPC connection.
            Defaults to `sc://localhost`.
        user_id : str, optional
            Optional unique user ID that is used to differentiate multiple users and
            isolate their Spark Sessions. If the `user_id` is not set, will default to
            the $USER environment. Defining the user ID as part of the connection string
            takes precedence.
        channel_options: list of tuple, optional
            Additional options that can be passed to the GRPC channel construction.
        retry_policy: dict of str and any, optional
            Additional configuration for retrying. There are four configurations as below
                * ``max_retries``
                    Maximum number of tries default 15
                * ``backoff_multiplier``
                    Backoff multiplier for the policy. Default: 4(ms)
                * ``initial_backoff``
                    Backoff to wait before the first retry. Default: 50(ms)
                * ``max_backoff``
                    Maximum backoff controls the maximum amount of time to wait before retrying
                    a failed request. Default: 60000(ms).
        use_reattachable_execute: bool
            Enable reattachable execution.
        session_hooks: list[SparkSession.Hook], optional
            List of session hooks to call.
        allow_arrow_batch_chunking: bool
            Whether to allow the server to split large Arrow batches into smaller chunks.
            Although Arrow results are split into batches with a size limit according to estimation,
            the size of the batches is not guaranteed to be less than the limit, especially when a
            single row is larger than the limit, in which case the server will fail to split it
            further into smaller batches. As a result, the client may encounter a gRPC error stating
            "Received message larger than max" when a batch is too large.
            If true, the server will split large Arrow batches into smaller chunks, and the client
            is expected to handle the chunked Arrow batches.
            If false, the server will not chunk large Arrow batches.
        preferred_arrow_chunk_size: Optional[int]
            Optional preferred Arrow batch size in bytes for the server to use when sending Arrow
            results.
            The server will attempt to use this size if it is set and within the valid range
            ([1KB, max batch size on server]). Otherwise, the server's maximum batch size is used.
        rpc_deadlines : RpcDeadlines, optional
            Per-RPC gRPC call timeouts in seconds (10 min for most RPCs,
            1 hour for analyze/addArtifacts, none for non-reattachable execute).
            Use :meth:`RpcDeadlines.disabled` to turn off all deadlines.
        max_retry_exception_elapsed_time : float, optional
            Maximum cumulative elapsed time in seconds the client will keep retrying a
            RetryException (raised internally when a reattach attempt keeps hitting
            DEADLINE_EXCEEDED, or when the initial ExecutePlan never reached the server) before
            giving up and raising the underlying error. Defaults to
            :data:`~pyspark.sql.connect.client.retries.DEFAULT_MAX_RETRY_EXCEPTION_ELAPSED_TIME`
            (1 hour).
        """
        self.thread_local = threading.local()

        # Parse the connection string.
        self._builder = (
            connection
            if isinstance(connection, ChannelBuilder)
            else DefaultChannelBuilder(connection, channel_options)
        )
        metadata = list(self._builder.metadata())
        if any(key.lower() == _OPERATION_ID_METADATA_KEY for key, _ in metadata):
            logger.warning(
                "Connection option %s is ignored because Spark Connect sets it for each "
                "ExecutePlan request.",
                _OPERATION_ID_METADATA_KEY,
            )
        artifact_manager_metadata = [
            (key, value) for key, value in metadata if key.lower() != _OPERATION_ID_METADATA_KEY
        ]
        self._user_id = None
        self._retry_policies: List[RetryPolicy] = []

        retry_policy_args = retry_policy or dict()
        default_policy = DefaultPolicy(**retry_policy_args)
        self.set_retry_policies([default_policy])

        self._max_retry_exception_elapsed_time = (
            max_retry_exception_elapsed_time
            if max_retry_exception_elapsed_time is not None
            else DEFAULT_MAX_RETRY_EXCEPTION_ELAPSED_TIME
        )

        if self._builder.session_id is None:
            # Generate a unique session ID for this client. This UUID must be unique to allow
            # concurrent Spark sessions of the same user. If the channel is closed, creating
            # a new client will create a new session ID.
            self._session_id = str(uuid.uuid4())
        else:
            # Use the pre-defined session ID.
            self._session_id = str(self._builder.session_id)

        if self._builder.userId is not None:
            self._user_id = self._builder.userId
        elif user_id is not None:
            self._user_id = user_id
        else:
            self._user_id = os.getenv("SPARK_USER", os.getenv("USER", None))

        self._channel = self._builder.toChannel()
        self._closed = False
        self._internal_stub = grpc_lib.SparkConnectServiceStub(self._channel)
        self._rpc_deadlines: RpcDeadlines = (
            rpc_deadlines if rpc_deadlines is not None else RpcDeadlines()
        )
        logger.info("Spark Connect RPC deadlines: %s", self._rpc_deadlines)
        self._artifact_manager = ArtifactManager(
            self._user_id,
            self._session_id,
            self._channel,
            artifact_manager_metadata,
            add_artifacts_timeout=self._rpc_deadlines.add_artifacts,
            artifact_status_timeout=self._rpc_deadlines.artifact_status,
        )
        self._use_reattachable_execute = use_reattachable_execute
        self._allow_arrow_batch_chunking = allow_arrow_batch_chunking
        self._preferred_arrow_chunk_size = preferred_arrow_chunk_size
        self._session_hooks = session_hooks or []
        # Configure logging for the SparkConnect client.

        # Capture the server-side session ID and set it to None initially. It will
        # be updated on the first response received.
        self._server_session_id: Optional[str] = None

        self._profiler_collector = ConnectProfilerCollector()

        self._progress_handlers: List[ProgressHandler] = []

        self._zstd_module = _import_zstandard_if_available()
        self._plan_compression_threshold: Optional[int] = None  # Will be fetched lazily
        self._plan_compression_algorithm: Optional[str] = None  # Will be fetched lazily

        self._release_futures: weakref.WeakSet[concurrent.futures.Future] = weakref.WeakSet()

        self._release_session_on_exit = os.getenv(
            "SPARK_CONNECT_RELEASE_SESSION_ON_EXIT", "false"
        ).lower() in ("true", "1")
        # cleanup if possible
        atexit.register(self._on_exit)

        self.global_user_context_extensions: List[Tuple[str, any_pb2.Any]] = []
        self.global_user_context_extensions_lock = threading.Lock()

    @property
    def _stub(self) -> grpc_lib.SparkConnectServiceStub:
        if self.is_closed:
            raise SparkConnectException(
                errorClass="NO_ACTIVE_SESSION", messageParameters=dict()
            ) from None
        return self._internal_stub

    # For testing only.
    @_stub.setter
    def _stub(self, value: grpc_lib.SparkConnectServiceStub) -> None:
        self._internal_stub = value

    def register_progress_handler(self, handler: ProgressHandler) -> None:
        """
        Register a progress handler to be called when a progress message is received.

        Parameters
        ----------
        handler : ProgressHandler
          The callable that will be called with the progress information.

        """
        if handler in self._progress_handlers:
            return
        self._progress_handlers.append(handler)

    def clear_progress_handlers(self) -> None:
        self._progress_handlers.clear()

    def remove_progress_handler(self, handler: ProgressHandler) -> None:
        """
        Remove a progress handler from the list of registered handlers.

        Parameters
        ----------
        handler : ProgressHandler
          The callable to remove from the list of progress handlers.

        """
        self._progress_handlers.remove(handler)

    def _retrying(self) -> "Retrying":
        return Retrying(
            self._retry_policies,
            max_retry_exception_elapsed_time=self._max_retry_exception_elapsed_time,
        )

    def disable_reattachable_execute(self) -> "SparkConnectClient":
        self._use_reattachable_execute = False
        return self

    def enable_reattachable_execute(self) -> "SparkConnectClient":
        self._use_reattachable_execute = True
        return self

    def set_retry_policies(self, policies: Iterable[RetryPolicy]) -> None:
        """
        Sets list of policies to be used for retries.
        I.e. set_retry_policies([DefaultPolicy(), CustomPolicy()]).

        """
        self._retry_policies = list(policies)

    def get_retry_policies(self) -> List[RetryPolicy]:
        """
        Return list of currently used policies
        """
        return list(self._retry_policies)

    @classmethod
    def _retrieve_stack_frames(cls) -> List[CallSite]:
        """
        Return a list of CallSites representing the relevant stack frames in the callstack.
        """
        frames = traceback.extract_stack()

        filtered_stack_frames = []
        for i, frame in enumerate(frames):
            filename, lineno, func, _ = frame
            if _is_pyspark_source(filename):
                # Do not include PySpark internal frames as they are not user application code
                break
            if i + 1 < len(frames):
                _, _, func, _ = frames[i + 1]
            filtered_stack_frames.append(CallSite(function=func, file=filename, linenum=lineno))

        return filtered_stack_frames

    @classmethod
    def _build_call_stack_trace(cls) -> Optional[any_pb2.Any]:
        """
        Build a call stack trace for the current Spark Connect action
        Returns
        -------
        FetchErrorDetailsResponse.Error: An Error object containing list of stack frames
        of the user code packed as Any protobuf
        """
        if os.getenv("SPARK_CONNECT_DEBUG_CLIENT_CALL_STACK", "false").lower() in ("true", "1"):
            stack_frames = cls._retrieve_stack_frames()
            call_stack = FetchErrorDetailsResponse.Error()
            for call_site in stack_frames:
                stack_trace_element = pb2.FetchErrorDetailsResponse.StackTraceElement()
                stack_trace_element.declaring_class = ""  # unknown information
                stack_trace_element.method_name = call_site.function
                stack_trace_element.file_name = call_site.file
                stack_trace_element.line_number = call_site.linenum
                call_stack.stack_trace.append(stack_trace_element)
            if len(call_stack.stack_trace) > 0:
                call_stack_details = any_pb2.Any()
                call_stack_details.Pack(call_stack)
                return call_stack_details
        return None

    def register_udf(
        self,
        function: Any,
        return_type: "DataTypeOrString",
        name: Optional[str] = None,
        eval_type: int = PythonEvalType.SQL_BATCHED_UDF,
        deterministic: bool = True,
        buffer_type: Optional["DataType"] = None,
    ) -> str:
        """
        Create a temporary UDF in the session catalog on the other side. We generate a
        temporary name for it.
        """

        if name is None:
            name = f"fun_{uuid.uuid4().hex}"

        # construct a PythonUDF
        py_udf = PythonUDF(
            output_type=return_type,
            eval_type=eval_type,
            func=function,
            python_ver="%d.%d" % sys.version_info[:2],
            # Set for the incremental aggregator (see pyspark.sql.aggregator).
            buffer_type=buffer_type,
        )

        # construct a CommonInlineUserDefinedFunction
        fun = CommonInlineUserDefinedFunction(
            function_name=name,
            arguments=[],
            function=py_udf,
            deterministic=deterministic,
        ).to_plan_udf(self)

        # construct the request
        req = self._execute_plan_request_with_metadata()
        req.plan.command.register_function.CopyFrom(fun)

        self._execute(req)
        return name

    def register_udtf(
        self,
        function: Any,
        return_type: Optional["DataTypeOrString"],
        name: str,
        eval_type: int = PythonEvalType.SQL_TABLE_UDF,
        deterministic: bool = True,
    ) -> str:
        """
        Register a user-defined table function (UDTF) in the session catalog
        as a temporary function. The return type, if specified, must be a
        struct type and it's validated when building the proto message
        for the PythonUDTF.
        """
        udtf = PythonUDTF(
            func=function,
            return_type=return_type,
            eval_type=eval_type,
            python_ver=get_python_ver(),
        )

        func = CommonInlineUserDefinedTableFunction(
            function_name=name,
            function=udtf,
            deterministic=deterministic,
            arguments=[],
        ).udtf_plan(self)

        req = self._execute_plan_request_with_metadata()
        req.plan.command.register_table_function.CopyFrom(func)

        self._execute(req)
        return name

    def register_data_source(self, dataSource: Type["DataSource"]) -> None:
        """
        Register a data source in the session catalog.
        """
        data_source = PythonDataSource(
            data_source=dataSource,
            python_ver=get_python_ver(),
        )
        proto = CommonInlineUserDefinedDataSource(
            name=dataSource.name(),
            data_source=data_source,
        ).to_data_source_proto(self)

        req = self._execute_plan_request_with_metadata()
        req.plan.command.register_data_source.CopyFrom(proto)
        self._execute(req)

    def register_java(
        self,
        name: str,
        javaClassName: str,
        return_type: Optional["DataTypeOrString"] = None,
        aggregate: bool = False,
    ) -> None:
        # construct a JavaUDF
        if return_type is None:
            java_udf = JavaUDF(class_name=javaClassName, aggregate=aggregate)
        else:
            java_udf = JavaUDF(class_name=javaClassName, output_type=return_type)
        fun = CommonInlineUserDefinedFunction(
            function_name=name,
            function=java_udf,
        ).to_plan_judf(self)
        # construct the request
        req = self._execute_plan_request_with_metadata()
        req.plan.command.register_function.CopyFrom(fun)

        self._execute(req)

    def _build_metrics(self, metrics: "pb2.ExecutePlanResponse.Metrics") -> Iterator[PlanMetrics]:
        return (
            PlanMetrics(
                x.name,
                x.plan_id,
                x.parent,
                [MetricValue(k, v.value, v.metric_type) for k, v in x.execution_metrics.items()],
            )
            for x in metrics.metrics
        )

    def _resources(self) -> Dict[str, ResourceInformation]:
        logger.debug("Fetching the resources")
        cmd = pb2.Command()
        cmd.get_resources_command.SetInParent()
        _, properties, _ = self.execute_command(cmd)
        resources = properties["get_resources_command_result"]
        return resources

    def to_table_as_iterator(
        self, plan: pb2.Plan, observations: Dict[str, Observation]
    ) -> Iterator[Union[StructType, "pa.Table"]]:
        """
        Return given plan as a PyArrow Table iterator.
        """
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(f"Executing plan {self._proto_to_string(plan, True)}")
        req = self._execute_plan_request_with_metadata()
        req.plan.CopyFrom(plan)
        with Progress(handlers=self._progress_handlers, operation_id=req.operation_id) as progress:
            for response in self._execute_and_fetch_as_iterator(req, observations, progress):
                if isinstance(response, StructType):
                    yield response
                elif isinstance(response, pa.RecordBatch):
                    yield pa.Table.from_batches([response])

    def to_table(
        self, plan: pb2.Plan, observations: Dict[str, Observation]
    ) -> Tuple["pa.Table", Optional[StructType], ExecutionInfo]:
        """
        Return given plan as a PyArrow Table.
        """
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(f"Executing plan {self._proto_to_string(plan, True)}")
        req = self._execute_plan_request_with_metadata()
        req.plan.CopyFrom(plan)
        table, schema, metrics, observed_metrics, _ = self._execute_and_fetch(req, observations)

        # Create a query execution object.
        ei = ExecutionInfo(metrics, observed_metrics, req.operation_id)
        assert table is not None
        return table, schema, ei

    def to_pandas(
        self, plan: pb2.Plan, observations: Dict[str, Observation], **kwargs: Any
    ) -> Tuple["pd.DataFrame", "ExecutionInfo"]:
        """
        Return given plan as a pandas DataFrame.
        """
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(f"Executing plan {self._proto_to_string(plan, True)}")
        req = self._execute_plan_request_with_metadata()
        req.plan.CopyFrom(plan)

        # Get all related configs in a batch
        (
            timezone,
            structHandlingMode,
            selfDestruct,
        ) = self.get_configs(
            "spark.sql.session.timeZone",
            "spark.sql.execution.pandas.structHandlingMode",
            "spark.sql.execution.arrow.pyspark.selfDestruct.enabled",
        )

        # if pandasStructHandlingMode is explicitly set, override the runtime config
        if "pandasStructHandlingMode" in kwargs:
            structHandlingMode = str(kwargs["pandasStructHandlingMode"])

        table, schema, metrics, observed_metrics, _ = self._execute_and_fetch(
            req, observations, selfDestruct == "true"
        )
        assert table is not None
        ei = ExecutionInfo(metrics, observed_metrics, req.operation_id)

        schema = schema or from_arrow_schema(table.schema, prefer_timestamp_ntz=True)
        assert schema is not None and isinstance(schema, StructType)

        pdf = _convert_arrow_table_to_pandas(
            arrow_table=table,
            schema=schema,
            timezone=timezone,
            struct_handling_mode=structHandlingMode,
            date_as_object=False,
            self_destruct=selfDestruct == "true",
        )

        if len(metrics) > 0:
            pdf.attrs["metrics"] = metrics
        if len(observed_metrics) > 0:
            pdf.attrs["observed_metrics"] = observed_metrics
        return pdf, ei

    def _proto_to_string(self, p: google.protobuf.message.Message, truncate: bool = False) -> str:
        """
        Helper method to generate a one line string representation of the plan.

        Parameters
        ----------
        p : google.protobuf.message.Message
            Generic Message type
        truncate: bool
            Indicates whether to truncate the message

        Returns
        -------
        Single line string of the serialized proto message.
        """
        try:
            max_level = 8 if truncate else sys.maxsize
            p2 = self._truncate(p, max_level) if truncate else p
            return text_format.MessageToString(p2, as_one_line=True)
        except RecursionError:
            return "<Truncated message due to recursion error>"
        except Exception:
            return "<Truncated message due to truncation error>"

    def _truncate(
        self, p: google.protobuf.message.Message, allowed_recursion_depth: int
    ) -> google.protobuf.message.Message:
        """
        Helper method to truncate the protobuf message.
        Refer to 'org.apache.spark.sql.connect.common.Abbreviator' in the server side.
        """

        def truncate_str(s: str) -> str:
            if len(s) > 1024:
                return s[:1024] + "[truncated]"
            return s

        def truncate_bytes(b: bytes) -> bytes:
            if len(b) > 8:
                return b[:8] + b"[truncated]"
            return b

        p2 = copy.deepcopy(p)

        for descriptor, value in p.ListFields():
            if value is not None:
                field_name = descriptor.name

                if descriptor.type == descriptor.TYPE_MESSAGE:
                    if allowed_recursion_depth == 0:
                        p2.ClearField(field_name)
                    elif descriptor.is_repeated:
                        p2.ClearField(field_name)
                        getattr(p2, field_name).extend(
                            [self._truncate(v, allowed_recursion_depth - 1) for v in value]
                        )
                    else:
                        getattr(p2, field_name).CopyFrom(
                            self._truncate(value, allowed_recursion_depth - 1)
                        )

                elif descriptor.type == descriptor.TYPE_STRING:
                    if descriptor.is_repeated:
                        p2.ClearField(field_name)
                        getattr(p2, field_name).extend([truncate_str(v) for v in value])
                    else:
                        setattr(p2, field_name, truncate_str(value))

                elif descriptor.type == descriptor.TYPE_BYTES:
                    if descriptor.is_repeated:
                        p2.ClearField(field_name)
                        getattr(p2, field_name).extend([truncate_bytes(v) for v in value])
                    else:
                        setattr(p2, field_name, truncate_bytes(value))

        return p2

    def schema(self, plan: pb2.Plan) -> StructType:
        """
        Return schema for given plan.
        """
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(f"Schema for plan: {self._proto_to_string(plan, True)}")
        schema = self._analyze(method="schema", plan=plan).schema
        assert schema is not None
        # Server side should populate the struct field which is the schema.
        assert isinstance(schema, StructType)
        return schema

    def explain_string(self, plan: pb2.Plan, explain_mode: str = "extended") -> str:
        """
        Return explain string for given plan.
        """
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(
                f"Explain (mode={explain_mode}) for plan {self._proto_to_string(plan, True)}"
            )
        result = self._analyze(
            method="explain", plan=plan, explain_mode=explain_mode
        ).explain_string
        assert result is not None
        return result

    def execute_command(
        self, command: pb2.Command, observations: Optional[Dict[str, Observation]] = None
    ) -> Tuple[Optional[pd.DataFrame], Dict[str, Any], ExecutionInfo]:
        """
        Execute given command.
        """
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(f"Execute command for command {self._proto_to_string(command, True)}")
        req = self._execute_plan_request_with_metadata()
        self._set_command_in_plan(req.plan, command)
        data, _, metrics, observed_metrics, properties = self._execute_and_fetch(
            req, observations or {}
        )
        # Create a query execution object.
        ei = ExecutionInfo(metrics, observed_metrics, req.operation_id)
        if data is not None:
            return (data.to_pandas(), properties, ei)
        else:
            return (None, properties, ei)

    def execute_command_as_iterator(
        self, command: pb2.Command, observations: Optional[Dict[str, Observation]] = None
    ) -> Iterator[_ExecutePlanResponseItem]:
        """
        Execute given command, yielding each decoded response as it arrives.

        Callers are responsible for handling the response types relevant to their command.
        """
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(
                f"Execute command as iterator for command {self._proto_to_string(command, True)}"
            )
        req = self._execute_plan_request_with_metadata()
        self._set_command_in_plan(req.plan, command)
        yield from self._execute_and_fetch_as_iterator(req, observations or {})

    def same_semantics(self, plan: pb2.Plan, other: pb2.Plan) -> bool:
        """
        return if two plans have the same semantics.
        """
        result = self._analyze(method="same_semantics", plan=plan, other=other).is_same_semantics
        assert result is not None
        return result

    def semantic_hash(self, plan: pb2.Plan) -> int:
        """
        returns a `hashCode` of the logical query plan.
        """
        result = self._analyze(method="semantic_hash", plan=plan).semantic_hash
        assert result is not None
        return result

    def close(self) -> None:
        """
        Close the channel.
        """
        concurrent.futures.wait(self._release_futures, timeout=10)
        ExecutePlanResponseReattachableIterator.shutdown_threadpool_if_idle()
        self._channel.close()
        self._closed = True

    @property
    def is_closed(self) -> bool:
        """
        Returns if the channel was closed previously using close() method
        """
        return self._closed

    @property
    def host(self) -> str:
        """
        The hostname where this client intends to connect.
        """
        return self._builder.host

    @property
    def token(self) -> Optional[str]:
        """
        The authentication bearer token during connection.
        If authentication is not using a bearer token, None will be returned.
        """
        return self._builder.token

    def _update_request_with_user_context_extensions(
        self,
        req: Union[
            pb2.AnalyzePlanRequest,
            pb2.ConfigRequest,
            pb2.ExecutePlanRequest,
            pb2.FetchErrorDetailsRequest,
            pb2.InterruptRequest,
        ],
    ) -> None:
        with self.global_user_context_extensions_lock:
            for _, extension in self.global_user_context_extensions:
                req.user_context.extensions.append(extension)
        if not hasattr(self.thread_local, "user_context_extensions"):
            return
        for _, extension in self.thread_local.user_context_extensions:
            req.user_context.extensions.append(extension)

    def _execute_plan_request_with_metadata(
        self, operation_id: Optional[str] = None
    ) -> pb2.ExecutePlanRequest:
        req = pb2.ExecutePlanRequest(
            session_id=self._session_id,
            client_type=self._builder.userAgent,
            tags=list(self.get_tags()),
        )
        if self._server_session_id is not None:
            req.client_observed_server_side_session_id = self._server_session_id
        if self._user_id:
            req.user_context.user_id = self._user_id
        # Add request option to allow result chunking.
        req.request_options.append(
            pb2.ExecutePlanRequest.RequestOption(
                result_chunking_options=pb2.ResultChunkingOptions(
                    allow_arrow_batch_chunking=self._allow_arrow_batch_chunking,
                    preferred_arrow_chunk_size=self._preferred_arrow_chunk_size,
                )
            )
        )
        if operation_id is None:
            operation_id = str(uuid.uuid4())
        else:
            try:
                uuid.UUID(operation_id, version=4)
            except ValueError as ve:
                raise PySparkValueError(
                    errorClass="INVALID_OPERATION_UUID_ID",
                    messageParameters={"arg_name": "operation_id", "origin": str(ve)},
                )
        req.operation_id = operation_id
        self._update_request_with_user_context_extensions(req)

        if call_stack_trace := self.__class__._build_call_stack_trace():
            req.user_context.extensions.append(call_stack_trace)
        return req

    def _analyze_plan_request_with_metadata(self) -> pb2.AnalyzePlanRequest:
        req = pb2.AnalyzePlanRequest()
        req.session_id = self._session_id
        if self._server_session_id is not None:
            req.client_observed_server_side_session_id = self._server_session_id
        req.client_type = self._builder.userAgent
        if self._user_id:
            req.user_context.user_id = self._user_id
        self._update_request_with_user_context_extensions(req)
        if call_stack_trace := self.__class__._build_call_stack_trace():
            req.user_context.extensions.append(call_stack_trace)
        return req

    def _analyze(self, method: str, **kwargs: Any) -> AnalyzeResult:
        """
        Call the analyze RPC of Spark Connect.

        Returns
        -------
        The result of the analyze call.
        """
        req = self._analyze_plan_request_with_metadata()
        if method == "schema":
            req.schema.plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
        elif method == "explain":
            req.explain.plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
            explain_mode = kwargs.get("explain_mode")
            allowed_explain_modes = ["simple", "extended", "codegen", "cost", "formatted"]
            if explain_mode not in allowed_explain_modes:
                raise PySparkValueError(
                    errorClass="VALUE_NOT_ALLOWED",
                    messageParameters={
                        "arg_name": "explain_mode",
                        "allowed_values": str(allowed_explain_modes),
                    },
                )
            if explain_mode == "simple":
                req.explain.explain_mode = (
                    pb2.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_SIMPLE
                )
            elif explain_mode == "extended":
                req.explain.explain_mode = (
                    pb2.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_EXTENDED
                )
            elif explain_mode == "cost":
                req.explain.explain_mode = (
                    pb2.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_COST
                )
            elif explain_mode == "codegen":
                req.explain.explain_mode = (
                    pb2.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_CODEGEN
                )
            else:  # formatted
                req.explain.explain_mode = (
                    pb2.AnalyzePlanRequest.Explain.ExplainMode.EXPLAIN_MODE_FORMATTED
                )
        elif method == "tree_string":
            req.tree_string.plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
            level = kwargs.get("level")
            if level and isinstance(level, int):
                req.tree_string.level = level
        elif method == "is_local":
            req.is_local.plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
        elif method == "is_streaming":
            req.is_streaming.plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
        elif method == "input_files":
            req.input_files.plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
        elif method == "spark_version":
            req.spark_version.SetInParent()
        elif method == "ddl_parse":
            req.ddl_parse.ddl_string = cast(str, kwargs.get("ddl_string"))
        elif method == "same_semantics":
            req.same_semantics.target_plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
            req.same_semantics.other_plan.CopyFrom(cast(pb2.Plan, kwargs.get("other")))
        elif method == "semantic_hash":
            req.semantic_hash.plan.CopyFrom(cast(pb2.Plan, kwargs.get("plan")))
        elif method == "persist":
            req.persist.relation.CopyFrom(cast(pb2.Relation, kwargs.get("relation")))
            if kwargs.get("storage_level", None) is not None:
                storage_level = cast(StorageLevel, kwargs.get("storage_level"))
                req.persist.storage_level.CopyFrom(storage_level_to_proto(storage_level))
        elif method == "unpersist":
            req.unpersist.relation.CopyFrom(cast(pb2.Relation, kwargs.get("relation")))
            if kwargs.get("blocking", None) is not None:
                req.unpersist.blocking = cast(bool, kwargs.get("blocking"))
        elif method == "get_storage_level":
            req.get_storage_level.relation.CopyFrom(cast(pb2.Relation, kwargs.get("relation")))
        elif method == "json_to_ddl":
            req.json_to_ddl.json_string = cast(str, kwargs.get("json_string"))
        else:
            raise PySparkValueError(
                errorClass="UNSUPPORTED_OPERATION",
                messageParameters={
                    "operation": method,
                },
            )

        # Analyze RPCs are issued eagerly (e.g. by `DataFrame.schema` or `DataFrame.columns`)
        # and each one is a round trip to the server, so log the duration and the user code
        # that triggered it to help find and remove unnecessary analysis.
        start_time = time.monotonic() if logger.isEnabledFor(logging.INFO) else None
        try:
            for attempt in self._retrying():
                with attempt:
                    resp = self._stub.AnalyzePlan(
                        req,
                        metadata=self._builder_metadata(),
                        timeout=self._rpc_deadlines.analyze_plan,
                    )
                    self._verify_response_integrity(resp)
                    return AnalyzeResult.fromProto(resp)
            raise SparkConnectException("Invalid state during retry exception handling.")
        except Exception as error:
            self._handle_error(error)
        finally:
            if start_time is not None:
                try:
                    self._log_analyze_call(method, time.monotonic() - start_time)
                except Exception:
                    # The record is diagnostic only: never let it replace the result or the
                    # error of the AnalyzePlan call.
                    logger.debug("Failed to log the AnalyzePlan call", exc_info=True)

    @classmethod
    def _log_analyze_call(cls, method: str, duration_s: float) -> None:
        """
        Log an AnalyzePlan RPC together with its duration and the user code that triggered it.
        """
        stack_frames = cls._retrieve_stack_frames()
        # The `function` of the last frame is the PySpark API that was called (e.g. `columns`).
        # The last frame itself is not always user code: `functools.cached_property` APIs
        # (e.g. `isStreaming`) are reached through functools.py, a notebook displaying a
        # DataFrame calls in through IPython, ipykernel or the decorator package, and the
        # client's own threads start in threading.py. So take the file and line from the
        # nearest frame that is not standard-library or notebook display code, and fall back
        # to `unknown call site` when there is none.
        user_frame = next(
            (f for f in reversed(stack_frames) if not _is_non_user_source(f.file)), None
        )
        if user_frame is not None:
            api = stack_frames[-1].function
            trigger = f"{api} at {user_frame.file}:{user_frame.linenum}"
        else:
            trigger = "unknown call site"
        logger.info(
            "AnalyzePlan(%s) took %.0f ms, triggered by %s", method, duration_s * 1000, trigger
        )

    def _execute(self, req: pb2.ExecutePlanRequest) -> None:
        """
        Execute the passed request `req` and drop all results.

        Parameters
        ----------
        req : pb2.ExecutePlanRequest
            Proto representation of the plan.

        """
        logger.debug("Execute")

        operation_id = req.operation_id
        for hook in self._session_hooks:
            req = hook.on_execute_plan(req)
            req.operation_id = operation_id

        def handle_response(b: pb2.ExecutePlanResponse) -> None:
            self._verify_response_integrity(b)

        try:
            if self._use_reattachable_execute:
                # Don't use retryHandler - own retry handling is inside.
                generator = ExecutePlanResponseReattachableIterator(
                    req,
                    self._stub,
                    self._retrying,
                    self._execute_plan_metadata(req.operation_id),
                    reattachable_execute_plan_timeout=self._rpc_deadlines.reattachable_execute_plan,
                    reattach_execute_timeout=self._rpc_deadlines.reattach_execute,
                )
                try:
                    for b in generator:
                        handle_response(b)
                finally:
                    generator.close()
                    self._release_futures.update(generator.release_futures)
            else:
                for attempt in self._retrying():
                    with attempt:
                        with disable_gc():
                            for b in self._stub.ExecutePlan(
                                req, metadata=self._execute_plan_metadata(req.operation_id)
                            ):
                                handle_response(b)
        except Exception as error:
            self._handle_error(error, req.operation_id)

    def _execute_without_retry(
        self, req: pb2.ExecutePlanRequest, timeout: Optional[float], *, use_unary_rpc: bool = True
    ) -> Union[pb2.ExecutePlanResponse, Iterator[pb2.ExecutePlanResponse]]:
        if not use_unary_rpc:
            return self._stub.ExecutePlan(
                req, metadata=self._execute_plan_metadata(req.operation_id), timeout=timeout
            )

        # !!HACK ALERT!!
        # unary_stream does not work on Python's exit for an unknown reasons
        # Therefore, here we open unary_unary channel instead.
        # See also :class:`SparkConnectServiceStub`.
        request_serializer = pb2.ExecutePlanRequest.SerializeToString
        response_deserializer = pb2.ExecutePlanResponse.FromString
        channel = self._channel.unary_unary(
            "/spark.connect.SparkConnectService/ExecutePlan",
            request_serializer=request_serializer,
            response_deserializer=response_deserializer,
        )
        metadata = self._execute_plan_metadata(req.operation_id)
        return channel(req, metadata=metadata, timeout=timeout)  # type: ignore[arg-type]

    def _builder_metadata(self) -> List[Tuple[str, str]]:
        return [
            (key, value)
            for key, value in self._builder.metadata()
            if key.lower() != _OPERATION_ID_METADATA_KEY
        ]

    def _execute_plan_metadata(self, operation_id: str) -> List[Tuple[str, str]]:
        metadata = self._builder_metadata()
        metadata.append((_OPERATION_ID_METADATA_KEY, operation_id))
        return metadata

    def _execute_and_fetch_as_iterator(
        self,
        req: pb2.ExecutePlanRequest,
        observations: Dict[str, Observation],
        progress: Optional["Progress"] = None,
    ) -> Iterator[_ExecutePlanResponseItem]:
        if logger.isEnabledFor(logging.DEBUG):
            # inside an if statement to not incur a performance cost converting proto to string
            # when not at debug log level.
            logger.debug(f"ExecuteAndFetchAsIterator. Request: {self._proto_to_string(req)}")

        operation_id = req.operation_id
        for hook in self._session_hooks:
            req = hook.on_execute_plan(req)
            req.operation_id = operation_id
        num_records = 0
        arrow_batch_chunks_to_assemble: List[bytes] = []

        def handle_response(
            b: pb2.ExecutePlanResponse,
        ) -> Iterator[_ExecutePlanResponseItem]:
            nonlocal num_records
            # The session ID is the local session ID and should match what we expect.
            self._verify_response_integrity(b)
            if logger.isEnabledFor(logging.DEBUG):
                # inside an if statement to not incur a performance cost converting proto to string
                # when not at debug log level.
                logger.debug(
                    f"ExecuteAndFetchAsIterator. Response received: {self._proto_to_string(b)}"
                )

            if b.HasField("metrics"):
                logger.debug("Received metric batch.")
                yield from self._build_metrics(b.metrics)
            if b.observed_metrics:
                logger.debug("Received observed metric batch.")
                for x in b.observed_metrics:
                    observed_metrics = PlanObservedMetrics(
                        x.name, [v for v in x.values], list(x.keys)
                    )
                    if x.HasField("root_error_idx"):
                        if x.name in observations:
                            converted = convert_observation_errors(x.root_error_idx, list(x.errors))
                            observations[x.name]._set_error(converted)
                    else:
                        if observed_metrics.name == "__python_accumulator__":
                            for metric in observed_metrics.metrics:
                                try:
                                    aid, update = specialAccumulatorSer.loads(
                                        LiteralExpression._to_value(metric)
                                    )
                                except pickle.UnpicklingError as e:
                                    # We found unexpected class/function in the accumulator metric.
                                    # We will ignore this metric and continue.
                                    logger.warning(f"Error unpickling accumulator metric: {e}")
                                    continue
                                if aid == SpecialAccumulatorIds.SQL_UDF_PROFIER_V2:
                                    self._profiler_collector._update(update)
                        elif observed_metrics.name in observations:
                            observation_result = observations[observed_metrics.name]._result
                            assert observation_result is not None
                            observation_result.update(
                                {
                                    key: LiteralExpression._to_value(metric)
                                    for key, metric in zip(
                                        observed_metrics.keys,
                                        observed_metrics.metrics,
                                    )
                                }
                            )
                    yield observed_metrics
            if b.HasField("schema"):
                logger.debug("Received the schema.")
                dt = types.proto_schema_to_pyspark_data_type(b.schema)
                assert isinstance(dt, StructType)
                yield dt
            if b.HasField("sql_command_result"):
                logger.debug("Received the SQL command result.")
                yield {"sql_command_result": b.sql_command_result.relation}
            if b.HasField("write_stream_operation_start_result"):
                field = "write_stream_operation_start_result"
                yield {field: b.write_stream_operation_start_result}
            if b.HasField("streaming_query_command_result"):
                yield {"streaming_query_command_result": b.streaming_query_command_result}
            if b.HasField("streaming_query_manager_command_result"):
                cmd_result = b.streaming_query_manager_command_result
                yield {"streaming_query_manager_command_result": cmd_result}
            if b.HasField("streaming_query_listener_events_result"):
                event_result = b.streaming_query_listener_events_result
                yield {"streaming_query_listener_events_result": event_result}
            if b.HasField("pipeline_command_result"):
                yield {"pipeline_command_result": b.pipeline_command_result}
            if b.HasField("pipeline_event_result"):
                yield {"pipeline_event_result": b.pipeline_event_result}
            if b.HasField("get_resources_command_result"):
                resources = {}
                for key, resource in b.get_resources_command_result.resources.items():
                    name = resource.name
                    addresses = [address for address in resource.addresses]
                    resources[key] = ResourceInformation(name, addresses)
                yield {"get_resources_command_result": resources}
            if b.HasField("extension"):
                yield b.extension
            if b.HasField("execution_progress"):
                if progress:
                    p = from_proto(b.execution_progress)
                    progress.update_ticks(*p, operation_id=b.operation_id)
            if b.HasField("arrow_batch"):
                logger.debug(
                    f"Received arrow batch rows={b.arrow_batch.row_count} "
                    f"Number of chunks in batch={b.arrow_batch.num_chunks_in_batch} "
                    f"Chunk index={b.arrow_batch.chunk_index} "
                    f"size={len(b.arrow_batch.data)}"
                )

                if arrow_batch_chunks_to_assemble:
                    # Expect next chunk of the same batch
                    if b.arrow_batch.chunk_index != len(arrow_batch_chunks_to_assemble):
                        raise SparkConnectException(
                            f"Expected chunk index {len(arrow_batch_chunks_to_assemble)} of the "
                            f"arrow batch but got {b.arrow_batch.chunk_index}."
                        )
                else:
                    # Expect next batch
                    if (
                        b.arrow_batch.HasField("start_offset")
                        and num_records != b.arrow_batch.start_offset
                    ):
                        # Expect next batch
                        raise SparkConnectException(
                            f"Expected arrow batch to start at row offset {num_records} in "
                            + "results, but received arrow batch starting at offset "
                            + f"{b.arrow_batch.start_offset}."
                        )
                    if b.arrow_batch.chunk_index != 0:
                        raise SparkConnectException(
                            f"Expected chunk index 0 of the next arrow batch "
                            f"but got {b.arrow_batch.chunk_index}."
                        )

                arrow_batch_chunks_to_assemble.append(b.arrow_batch.data)
                # Assemble the chunks to an arrow batch to process if
                # (a) chunking is not enabled (num_chunks_in_batch is not set or is 0,
                #  in this case, it is the single chunk in the batch)
                # (b) or the client has received all chunks of the batch.
                if (
                    not b.arrow_batch.HasField("num_chunks_in_batch")
                    or b.arrow_batch.num_chunks_in_batch == 0
                    or len(arrow_batch_chunks_to_assemble) == b.arrow_batch.num_chunks_in_batch
                ):
                    arrow_batch_data = b"".join(arrow_batch_chunks_to_assemble)
                    arrow_batch_chunks_to_assemble.clear()
                    logger.debug(
                        f"Assembling arrow batch of size {len(arrow_batch_data)} from "
                        f"{b.arrow_batch.num_chunks_in_batch} chunks."
                    )

                    num_records_in_batch = 0
                    with pa.ipc.open_stream(arrow_batch_data) as reader:
                        for batch in reader:
                            assert isinstance(batch, pa.RecordBatch)
                            num_records_in_batch += batch.num_rows
                            if num_records_in_batch != b.arrow_batch.row_count:
                                raise SparkConnectException(
                                    f"Expected {b.arrow_batch.row_count} rows in arrow batch but "
                                    + f"got {num_records_in_batch}."
                                )
                            num_records += num_records_in_batch
                            yield batch
            if b.HasField("create_resource_profile_command_result"):
                profile_id = b.create_resource_profile_command_result.profile_id
                yield {"create_resource_profile_command_result": profile_id}
            if b.HasField("checkpoint_command_result"):
                yield {
                    "checkpoint_command_result": (b.checkpoint_command_result.relation.relation_id)
                }
            if b.HasField("ml_command_result"):
                yield {"ml_command_result": b.ml_command_result}

        try:
            if self._use_reattachable_execute:
                # Don't use retryHandler - own retry handling is inside.
                generator = ExecutePlanResponseReattachableIterator(
                    req,
                    self._stub,
                    self._retrying,
                    self._execute_plan_metadata(req.operation_id),
                    reattachable_execute_plan_timeout=self._rpc_deadlines.reattachable_execute_plan,
                    reattach_execute_timeout=self._rpc_deadlines.reattach_execute,
                )
                try:
                    for b in generator:
                        yield from handle_response(b)
                finally:
                    generator.close()
                    self._release_futures.update(generator.release_futures)
            else:
                for attempt in self._retrying():
                    with attempt:
                        with disable_gc():
                            it = iter(
                                self._stub.ExecutePlan(
                                    req, metadata=self._execute_plan_metadata(req.operation_id)
                                )
                            )
                        while True:
                            try:
                                with disable_gc():
                                    b = next(it)
                                yield from handle_response(b)
                            except StopIteration:
                                break
        except KeyboardInterrupt as kb:
            logger.debug(f"Interrupt request received for operation={req.operation_id}")
            if progress is not None:
                progress.finish()
            self.interrupt_operation(req.operation_id)
            raise kb
        except Exception as error:
            self._handle_error(error, req.operation_id)

    def _execute_and_fetch(
        self,
        req: pb2.ExecutePlanRequest,
        observations: Dict[str, Observation],
        self_destruct: bool = False,
    ) -> Tuple[
        Optional["pa.Table"],
        Optional[StructType],
        List[PlanMetrics],
        List[PlanObservedMetrics],
        Dict[str, Any],
    ]:
        logger.debug("ExecuteAndFetch")

        observed_metrics: List[PlanObservedMetrics] = []
        metrics: List[PlanMetrics] = []
        batches: List[pa.RecordBatch] = []
        schema: Optional[StructType] = None
        properties: Dict[str, Any] = {}

        with Progress(handlers=self._progress_handlers, operation_id=req.operation_id) as progress:
            for response in self._execute_and_fetch_as_iterator(
                req, observations, progress=progress
            ):
                if isinstance(response, StructType):
                    schema = response
                elif isinstance(response, pa.RecordBatch):
                    batches.append(response)
                elif isinstance(response, PlanMetrics):
                    metrics.append(response)
                elif isinstance(response, PlanObservedMetrics):
                    observed_metrics.append(response)
                elif isinstance(response, dict):
                    properties.update(**response)
                else:
                    raise PySparkValueError(
                        errorClass="UNKNOWN_RESPONSE",
                        messageParameters={
                            "response": str(response),
                        },
                    )

        if len(batches) > 0:
            if self_destruct:
                results = []
                for batch in batches:
                    # self_destruct frees memory column-wise, but Arrow record batches are
                    # oriented row-wise, so copies each column into its own allocation
                    batch = pa.RecordBatch.from_arrays(
                        [
                            # This call actually reallocates the array
                            pa.concat_arrays([array])
                            for array in batch
                        ],
                        schema=batch.schema,
                    )
                    results.append(batch)
                table = pa.Table.from_batches(batches=results)
                # Ensure only the table has a reference to the batches, so that
                # self_destruct (if enabled) is effective
                del results
                del batches
            else:
                table = pa.Table.from_batches(batches=batches)
            return table, schema, metrics, observed_metrics, properties
        else:
            return None, schema, metrics, observed_metrics, properties

    def _config_request_with_metadata(self) -> pb2.ConfigRequest:
        req = pb2.ConfigRequest()
        req.session_id = self._session_id
        if self._server_session_id is not None:
            req.client_observed_server_side_session_id = self._server_session_id
        req.client_type = self._builder.userAgent
        if self._user_id:
            req.user_context.user_id = self._user_id
        self._update_request_with_user_context_extensions(req)
        if call_stack_trace := self.__class__._build_call_stack_trace():
            req.user_context.extensions.append(call_stack_trace)
        return req

    def get_configs(self, *keys: str) -> Tuple[Optional[str], ...]:
        op = pb2.ConfigRequest.Operation(get=pb2.ConfigRequest.Get(keys=keys))
        configs = dict(self.config(op).pairs)
        return tuple(configs.get(key) for key in keys)

    def get_config_dict(self, *keys: str) -> Mapping[str, Optional[str]]:
        op = pb2.ConfigRequest.Operation(get=pb2.ConfigRequest.Get(keys=keys))
        return dict(self.config(op).pairs)

    def get_config_with_defaults(
        self, *pairs: Tuple[str, Optional[str]]
    ) -> Tuple[Optional[str], ...]:
        op = pb2.ConfigRequest.Operation(
            get_with_default=pb2.ConfigRequest.GetWithDefault(
                pairs=[pb2.KeyValue(key=key, value=default) for key, default in pairs]
            )
        )
        configs = dict(self.config(op).pairs)
        return tuple(configs.get(key) for key, _ in pairs)

    def config(self, operation: pb2.ConfigRequest.Operation) -> ConfigResult:
        """
        Call the config RPC of Spark Connect.

        Parameters
        ----------
        operation : str
           Operation kind

        Returns
        -------
        The result of the config call.
        """
        req = self._config_request_with_metadata()
        if self._server_session_id is not None:
            req.client_observed_server_side_session_id = self._server_session_id
        req.operation.CopyFrom(operation)
        try:
            for attempt in self._retrying():
                with attempt:
                    with disable_gc():
                        resp = self._stub.Config(
                            req,
                            metadata=self._builder_metadata(),
                            timeout=self._rpc_deadlines.config,
                        )
                    self._verify_response_integrity(resp)
                    return ConfigResult.fromProto(resp)
            raise SparkConnectException("Invalid state during retry exception handling.")
        except Exception as error:
            self._handle_error(error)

    def _interrupt_request(
        self, interrupt_type: str, id_or_tag: Optional[str] = None
    ) -> pb2.InterruptRequest:
        req = pb2.InterruptRequest()
        req.session_id = self._session_id
        if self._server_session_id is not None:
            req.client_observed_server_side_session_id = self._server_session_id
        req.client_type = self._builder.userAgent
        if interrupt_type == "all":
            req.interrupt_type = pb2.InterruptRequest.InterruptType.INTERRUPT_TYPE_ALL
        elif interrupt_type == "tag":
            assert id_or_tag is not None
            req.interrupt_type = pb2.InterruptRequest.InterruptType.INTERRUPT_TYPE_TAG
            req.operation_tag = id_or_tag
        elif interrupt_type == "operation":
            assert id_or_tag is not None
            req.interrupt_type = pb2.InterruptRequest.InterruptType.INTERRUPT_TYPE_OPERATION_ID
            req.operation_id = id_or_tag
        else:
            raise PySparkValueError(
                errorClass="UNKNOWN_INTERRUPT_TYPE",
                messageParameters={
                    "interrupt_type": str(interrupt_type),
                },
            )
        if self._user_id:
            req.user_context.user_id = self._user_id
        self._update_request_with_user_context_extensions(req)
        return req

    def interrupt_all(self) -> Optional[List[str]]:
        req = self._interrupt_request("all")
        try:
            for attempt in self._retrying():
                with attempt:
                    resp = self._stub.Interrupt(
                        req,
                        metadata=self._builder_metadata(),
                        timeout=self._rpc_deadlines.interrupt,
                    )
                    self._verify_response_integrity(resp)
                    return list(resp.interrupted_ids)
            raise SparkConnectException("Invalid state during retry exception handling.")
        except Exception as error:
            self._handle_error(error)

    def interrupt_tag(self, tag: str) -> Optional[List[str]]:
        req = self._interrupt_request("tag", tag)
        try:
            for attempt in self._retrying():
                with attempt:
                    resp = self._stub.Interrupt(
                        req,
                        metadata=self._builder_metadata(),
                        timeout=self._rpc_deadlines.interrupt,
                    )
                    self._verify_response_integrity(resp)
                    return list(resp.interrupted_ids)
            raise SparkConnectException("Invalid state during retry exception handling.")
        except Exception as error:
            self._handle_error(error)

    def interrupt_operation(self, op_id: str) -> Optional[List[str]]:
        req = self._interrupt_request("operation", op_id)
        try:
            for attempt in self._retrying():
                with attempt:
                    resp = self._stub.Interrupt(
                        req,
                        metadata=self._builder_metadata(),
                        timeout=self._rpc_deadlines.interrupt,
                    )
                    self._verify_response_integrity(resp)
                    return list(resp.interrupted_ids)
            raise SparkConnectException("Invalid state during retry exception handling.")
        except Exception as error:
            self._handle_error(error)

    def release_session(self) -> None:
        req = pb2.ReleaseSessionRequest()
        req.session_id = self._session_id
        req.client_type = self._builder.userAgent
        if self._user_id:
            req.user_context.user_id = self._user_id
        try:
            for attempt in self._retrying():
                with attempt:
                    resp = self._stub.ReleaseSession(
                        req,
                        metadata=self._builder_metadata(),
                        timeout=self._rpc_deadlines.release_session,
                    )
                    self._verify_response_integrity(resp)
                    return
            raise SparkConnectException("Invalid state during retry exception handling.")
        except Exception as error:
            self._handle_error(error)

    def _get_operation_statuses(
        self,
        operation_ids: Optional[List[str]] = None,
        operation_extensions: Optional[List[any_pb2.Any]] = None,
        request_extensions: Optional[List[any_pb2.Any]] = None,
    ) -> "pb2.GetStatusResponse":
        """
        Get status of operations in the session.

        Parameters
        ----------
        operation_ids : list of str, optional
            List of operation IDs to get status for.
            If None or empty, returns status of all operations in the session.
        operation_extensions : list of google.protobuf.any_pb2.Any, optional
            Per-operation extension messages to include in the OperationStatusRequest to request
            additional per-operation information.
        request_extensions : list of google.protobuf.any_pb2.Any, optional
            Request-level extension messages to include in the GetStatusRequest.

        Returns
        -------
        pb2.GetStatusResponse
            The full GetStatusResponse, including operation_statuses and any extensions.
        """
        req = pb2.GetStatusRequest()
        req.session_id = self._session_id
        req.client_type = self._builder.userAgent
        if self._user_id:
            req.user_context.user_id = self._user_id
        if self._server_session_id:
            req.client_observed_server_side_session_id = self._server_session_id

        req.operation_status.SetInParent()

        if operation_ids:
            req.operation_status.operation_ids.extend(operation_ids)
        if operation_extensions:
            req.operation_status.extensions.extend(operation_extensions)
        if request_extensions:
            req.extensions.extend(request_extensions)

        try:
            for attempt in self._retrying():
                with attempt:
                    resp = self._stub.GetStatus(
                        req,
                        metadata=self._builder_metadata(),
                        timeout=self._rpc_deadlines.get_status,
                    )
                    self._verify_response_integrity(resp)
                    return resp
            raise SparkConnectException("Invalid state during retry exception handling.")
        except Exception as error:
            self._handle_error(error)

    def add_tag(self, tag: str) -> None:
        self._throw_if_invalid_tag(tag)
        if not hasattr(self.thread_local, "tags"):
            self.thread_local.tags = set()
        self.thread_local.tags.add(tag)

    def remove_tag(self, tag: str) -> None:
        self._throw_if_invalid_tag(tag)
        if not hasattr(self.thread_local, "tags"):
            self.thread_local.tags = set()
        # Use discard, not remove: removing an absent tag is a documented no-op
        # (see SparkSession.removeTag), matching the Classic behavior.
        self.thread_local.tags.discard(tag)

    def get_tags(self) -> Set[str]:
        if not hasattr(self.thread_local, "tags"):
            self.thread_local.tags = set()
        return self.thread_local.tags

    def clear_tags(self) -> None:
        self.thread_local.tags = set()

    def _throw_if_invalid_tag(self, tag: str) -> None:
        """
        Validate if a tag for ExecutePlanRequest.tags is valid. Throw ``ValueError`` if
        not.
        """
        spark_job_tags_sep = ","
        if tag is None:
            raise PySparkValueError(
                errorClass="CANNOT_BE_NONE", messageParameters={"arg_name": "Spark Connect tag"}
            )
        if spark_job_tags_sep in tag:
            raise PySparkValueError(
                errorClass="VALUE_ALLOWED",
                messageParameters={
                    "arg_name": "Spark Connect tag",
                    "disallowed_value": spark_job_tags_sep,
                },
            )
        if len(tag) == 0:
            raise PySparkValueError(
                errorClass="VALUE_NOT_NON_EMPTY_STR",
                messageParameters={"arg_name": "Spark Connect tag", "arg_value": tag},
            )

    def add_threadlocal_user_context_extension(self, extension: any_pb2.Any) -> str:
        if not hasattr(self.thread_local, "user_context_extensions"):
            self.thread_local.user_context_extensions = list()
        extension_id = "threadlocal_" + str(uuid.uuid4())
        self.thread_local.user_context_extensions.append((extension_id, extension))
        return extension_id

    def add_global_user_context_extension(self, extension: any_pb2.Any) -> str:
        extension_id = "global_" + str(uuid.uuid4())
        with self.global_user_context_extensions_lock:
            self.global_user_context_extensions.append((extension_id, extension))
        return extension_id

    def remove_user_context_extension(self, extension_id: str) -> None:
        if extension_id.find("threadlocal_") == 0:
            if not hasattr(self.thread_local, "user_context_extensions"):
                return
            self.thread_local.user_context_extensions = list(
                filter(lambda ex: ex[0] != extension_id, self.thread_local.user_context_extensions)
            )
        elif extension_id.find("global_") == 0:
            with self.global_user_context_extensions_lock:
                self.global_user_context_extensions = list(
                    filter(lambda ex: ex[0] != extension_id, self.global_user_context_extensions)
                )

    def clear_user_context_extensions(self) -> None:
        if hasattr(self.thread_local, "user_context_extensions"):
            self.thread_local.user_context_extensions = list()
        with self.global_user_context_extensions_lock:
            self.global_user_context_extensions = list()

    def _handle_error(self, error: Exception, operation_id: Optional[str] = None) -> NoReturn:
        """
        Handle errors that occur during RPC calls.

        Parameters
        ----------
        error : Exception
            An exception thrown during RPC calls.

        Returns
        -------
        Throws the appropriate internal Python exception.
        """

        if getattr(self.thread_local, "inside_error_handling", False):
            # We are already inside error handling routine,
            # avoid recursive error processing (with potentially infinite recursion)
            raise error

        try:
            self.thread_local.inside_error_handling = True
            try:
                if isinstance(error, grpc.RpcError):
                    self._handle_rpc_error(error)
                raise error
            except BaseException as handled_error:
                if operation_id:
                    handled_error._operation_id = operation_id  # type: ignore[attr-defined]
                raise
        finally:
            self.thread_local.inside_error_handling = False

    def _fetch_enriched_error(self, info: "ErrorInfo") -> Optional[pb2.FetchErrorDetailsResponse]:
        if "errorId" not in info.metadata:
            return None

        req = pb2.FetchErrorDetailsRequest(
            session_id=self._session_id,
            client_type=self._builder.userAgent,
            error_id=info.metadata["errorId"],
        )
        if self._server_session_id is not None:
            req.client_observed_server_side_session_id = self._server_session_id
        if self._user_id:
            req.user_context.user_id = self._user_id
        self._update_request_with_user_context_extensions(req)
        try:
            return self._stub.FetchErrorDetails(
                req,
                metadata=self._builder_metadata(),
                timeout=self._rpc_deadlines.fetch_error_details,
            )
        except grpc.RpcError:
            return None

    def _display_server_stack_trace(self) -> bool:
        from pyspark.sql.connect.conf import RuntimeConf

        conf = RuntimeConf(self)
        try:
            if conf.get("spark.sql.connect.serverStacktrace.enabled") == "true":
                return True
            return conf.get("spark.sql.pyspark.jvmStacktrace.enabled") == "true"
        except Exception as e:  # noqa: F841
            # Falls back to true if an exception occurs during reading the config.
            # Otherwise, it will recursively try to get the conf when it consistently
            # fails, ending up with `RecursionError`.
            return True

    def _handle_rpc_error(self, rpc_error: grpc.RpcError) -> NoReturn:
        """
        Error handling helper for dealing with GRPC Errors. On the server side, certain
        exceptions are enriched with additional RPC Status information. These are
        unpacked in this function and put into the exception.

        To avoid overloading the user with GRPC errors, this message explicitly
        swallows the error context from the call. This GRPC Error is logged however,
        and can be enabled.

        Parameters
        ----------
        rpc_error : grpc.RpcError
           RPC Error containing the details of the exception.

        Returns
        -------
        Throws the appropriate internal Python exception.
        """
        logger.exception("GRPC Error received")
        # We have to cast the value here because, a RpcError is a Call as well.
        # https://grpc.github.io/grpc/python/grpc.html#grpc.UnaryUnaryMultiCallable.__call__
        error: grpc.Call = cast(grpc.Call, rpc_error)
        status_code: grpc.StatusCode = error.code()
        if status_code == grpc.StatusCode.DEADLINE_EXCEEDED:
            raise SparkConnectGrpcException(
                message=(
                    f"{error}: RPC deadline exceeded. "
                    "The client applies per-RPC timeouts to prevent silent hangs "
                    "on broken connections. Deadlines can be configured via the "
                    "rpc_deadlines parameter of SparkConnectClient. To disable all "
                    "deadlines: SparkConnectClient(url, rpc_deadlines=RpcDeadlines.disabled())."
                ),
                grpc_status_code=status_code,
            ) from None
        status: Optional[Status] = rpc_status.from_call(error)
        if status:
            for d in status.details:
                if d.Is(error_details_pb2.ErrorInfo.DESCRIPTOR):
                    info = error_details_pb2.ErrorInfo()
                    d.Unpack(info)
                    logger.debug(f"Received ErrorInfo: {info}")

                    if info.metadata.get("errorClass") == "INVALID_HANDLE.SESSION_CHANGED":
                        self._closed = True

                    if info.metadata.get("errorClass") == "CONNECT_INVALID_PLAN.CANNOT_PARSE":
                        # Disable plan compression if the server fails to interpret the plan.
                        logger.info(
                            "Disabling plan compression for the session due to "
                            "CONNECT_INVALID_PLAN.CANNOT_PARSE error."
                        )
                        self._plan_compression_threshold, self._plan_compression_algorithm = (
                            -1,
                            "NONE",
                        )

                    raise convert_exception(
                        info,
                        status.message,
                        self._fetch_enriched_error(info),
                        self._display_server_stack_trace(),
                        status_code,
                    ) from None

            raise SparkConnectGrpcException(
                message=status.message,
                grpc_status_code=status_code,
            ) from None
        else:
            raise SparkConnectGrpcException(
                message=str(error),
                grpc_status_code=status_code,
            ) from None

    def add_artifacts(self, *paths: str, pyfile: bool, archive: bool, file: bool) -> None:
        try:
            for path in paths:
                for attempt in self._retrying():
                    with attempt:
                        self._artifact_manager.add_artifacts(
                            path, pyfile=pyfile, archive=archive, file=file
                        )
        except Exception as error:
            self._handle_error(error)

    def copy_from_local_to_fs(self, local_path: str, dest_path: str) -> None:
        for attempt in self._retrying():
            with attempt:
                self._artifact_manager._add_forward_to_fs_artifacts(local_path, dest_path)

    def cache_artifact(self, blob: bytes) -> str:
        for attempt in self._retrying():
            with attempt:
                return self._artifact_manager.cache_artifact(blob)
        raise SparkConnectException("Invalid state during retry exception handling.")

    def cache_artifacts(self, blobs: list[bytes]) -> list[str]:
        for attempt in self._retrying():
            with attempt:
                return self._artifact_manager.cache_artifacts(blobs)
        raise SparkConnectException("Invalid state during retry exception handling.")

    def _verify_response_integrity(
        self,
        response: Union[
            pb2.ConfigResponse,
            pb2.ExecutePlanResponse,
            pb2.InterruptResponse,
            pb2.ReleaseExecuteResponse,
            pb2.AddArtifactsResponse,
            pb2.AnalyzePlanResponse,
            pb2.FetchErrorDetailsResponse,
            pb2.ReleaseSessionResponse,
            pb2.GetStatusResponse,
        ],
    ) -> None:
        """
        Verifies the integrity of the response. This method checks if the session ID and the
        server-side session ID match. If not, it throws an exception.
        Parameters
        ----------
        response - One of the different response types handled by the Spark Connect service
        """
        if self._session_id != response.session_id:
            raise PySparkAssertionError(
                "Received incorrect session identifier for request:"
                f"{response.session_id} != {self._session_id}"
            )
        if self._server_session_id is not None:
            if (
                response.server_side_session_id
                and response.server_side_session_id != self._server_session_id
            ):
                self._closed = True
                raise PySparkAssertionError(
                    "Received incorrect server side session identifier for request. "
                    "Please create a new Spark Session to reconnect. ("
                    f"{response.server_side_session_id} != {self._server_session_id})"
                )
        else:
            # Update the server side session ID.
            self._server_session_id = response.server_side_session_id

    def _create_profile(self, profile: pb2.ResourceProfile) -> int:
        """Create the ResourceProfile on the server side and return the profile ID"""
        logger.debug("Creating the ResourceProfile")
        cmd = pb2.Command()
        cmd.create_resource_profile_command.profile.CopyFrom(profile)
        _, properties, _ = self.execute_command(cmd)
        profile_id = properties["create_resource_profile_command_result"]
        return profile_id

    def _delete_ml_cache(self, cache_ids: List[str], evict_only: bool = False) -> List[str]:
        # try best to delete the cache
        try:
            if len(cache_ids) > 0:
                # Re-entrancy guard: this is reachable from a RemoteModelRef finalizer
                # (__del__ -> del_remote_cache), which CPython may run on this thread while the
                # GIL is released inside another in-flight ML-cache RPC (e.g. _cleanup_ml_cache's
                # blocking call). Issuing a second blocking RPC re-entrantly can deadlock the gRPC
                # channel and hang until the test/process timeout. The nested delete is redundant
                # (the in-flight cleanup/delete is already releasing server-side state, and the
                # server evicts on session end), so skip it and log so a recurrence in scheduled
                # jobs is visible instead of a silent multi-minute hang.
                if self._ml_cache_rpc_thread == threading.get_ident():
                    logger.warning(
                        "Skipping re-entrant ML cache delete of %s object ref(s) while another "
                        "ML-cache RPC is in flight on this thread (avoids a re-entrant gRPC hang).",
                        len(cache_ids),
                    )
                    return []
                command = pb2.Command()
                command.ml_command.delete.obj_refs.extend(
                    [pb2.ObjectRef(id=cache_id) for cache_id in cache_ids]
                )
                command.ml_command.delete.evict_only = evict_only
                self._ml_cache_rpc_thread = threading.get_ident()
                try:
                    ml_command_result = self._execute_ml_cache_command(command)
                finally:
                    self._ml_cache_rpc_thread = None

                if ml_command_result is not None:
                    return ml_command_result.operator_info.obj_ref.id.split(",")
            return []
        except Exception:
            return []

    def _on_exit(self) -> None:
        # If the client has already been explicitly closed, skip all cleanup RPCs.
        # The server-side resources were released by close(); reissuing them here
        # is wasted work and, if the server has since become unreachable, can
        # block process exit on the gRPC call.
        if self._closed:
            return

        self._cleanup_ml_cache()
        if self._release_session_on_exit:
            try:
                self.release_session()
            except Exception:
                pass
            try:
                self.close()
            except Exception:
                pass

    def _cleanup_ml_cache(self) -> None:
        try:
            # See _delete_ml_cache for the re-entrancy rationale. If a finalizer-driven ML-cache
            # RPC is already in flight on this thread, skip this nested cleanup rather than risk a
            # re-entrant gRPC hang; the in-flight RPC plus server-side session eviction cover it.
            if self._ml_cache_rpc_thread == threading.get_ident():
                logger.warning(
                    "Skipping re-entrant ML cache cleanup while another ML-cache RPC is in flight "
                    "on this thread (avoids a re-entrant gRPC hang)."
                )
                return
            command = pb2.Command()
            command.ml_command.clean_cache.SetInParent()
            self._ml_cache_rpc_thread = threading.get_ident()
            try:
                self._execute_ml_cache_command(command)
            finally:
                self._ml_cache_rpc_thread = None
        except Exception:
            pass

    def _execute_ml_cache_command(self, command: pb2.Command) -> Optional[pb2.MlCommandResult]:
        req = self._execute_plan_request_with_metadata()
        # Cleanup commands are small. Avoid fetching compression settings with another RPC.
        req.plan.command.CopyFrom(command)

        operation_id = req.operation_id
        for hook in self._session_hooks:
            req = hook.on_execute_plan(req)
            req.operation_id = operation_id

        with disable_gc():
            responses = iter(
                cast(
                    Iterator[pb2.ExecutePlanResponse],
                    self._execute_without_retry(
                        req, self._rpc_deadlines.release_ml_cache, use_unary_rpc=False
                    ),
                )
            )

        ml_command_result = None
        while True:
            try:
                with disable_gc():
                    response = next(responses)
            except StopIteration:
                return ml_command_result
            self._verify_response_integrity(response)
            if response.HasField("ml_command_result"):
                ml_command_result = response.ml_command_result

    def _get_ml_cache_info(self) -> List[str]:
        command = pb2.Command()
        command.ml_command.get_cache_info.SetInParent()
        _, properties, _ = self.execute_command(command)

        assert properties is not None

        if properties is not None and "ml_command_result" in properties:
            ml_command_result = properties["ml_command_result"]
            return [item.string for item in ml_command_result.param.array.elements]

        return []

    def _query_model_size(self, model_ref_id: str) -> int:
        command = pb2.Command()
        command.ml_command.get_model_size.CopyFrom(
            pb2.MlCommand.GetModelSize(model_ref=pb2.ObjectRef(id=model_ref_id))
        )
        _, properties, _ = self.execute_command(command)

        assert properties is not None

        ml_command_result = properties["ml_command_result"]
        return ml_command_result.param.long

    def _set_relation_in_plan(self, plan: pb2.Plan, relation: pb2.Relation) -> None:
        """Sets the relation in the plan, attempting compression if configured."""
        self._try_compress_and_set_plan(
            plan=plan,
            message=relation,
            op_type=pb2.Plan.CompressedOperation.OpType.OP_TYPE_RELATION,
        )

    def _set_command_in_plan(self, plan: pb2.Plan, command: pb2.Command) -> None:
        """Sets the command in the plan, attempting compression if configured."""
        self._try_compress_and_set_plan(
            plan=plan,
            message=command,
            op_type=pb2.Plan.CompressedOperation.OpType.OP_TYPE_COMMAND,
        )

    def _try_compress_and_set_plan(
        self,
        plan: pb2.Plan,
        message: google.protobuf.message.Message,
        op_type: pb2.Plan.CompressedOperation.OpType.ValueType,
    ) -> None:
        """
        Tries to compress a protobuf message and sets it on the plan.
        If compression is not enabled, not effective, or not available,
        it falls back to the original message.
        """
        (
            plan_compression_threshold,
            plan_compression_algorithm,
        ) = self._get_plan_compression_threshold_and_algorithm()
        plan_compression_enabled = (
            plan_compression_threshold is not None
            and plan_compression_threshold >= 0
            and plan_compression_algorithm is not None
            and plan_compression_algorithm != "NONE"
        )
        if plan_compression_enabled:
            serialized_msg = message.SerializeToString()
            original_size = len(serialized_msg)
            if (
                original_size > plan_compression_threshold
                and plan_compression_algorithm == "ZSTD"
                and self._zstd_module
            ):
                start_time = time.time()
                compressed_operation = pb2.Plan.CompressedOperation(
                    data=self._zstd_module.compress(serialized_msg),
                    op_type=op_type,
                    compression_codec=pb2.CompressionCodec.COMPRESSION_CODEC_ZSTD,
                )
                duration = time.time() - start_time
                compressed_size = len(compressed_operation.data)
                logger.debug(
                    f"Plan compression: original_size={original_size}, "
                    f"compressed_size={compressed_size}, "
                    f"saving_ratio={1 - compressed_size / original_size:.2f}, "
                    f"duration_s={duration:.1f}"
                )
                if compressed_size < original_size:
                    plan.compressed_operation.CopyFrom(compressed_operation)
                    return
                else:
                    logger.debug("Plan compression not effective. Using original plan.")

        if op_type == pb2.Plan.CompressedOperation.OpType.OP_TYPE_RELATION:
            plan.root.CopyFrom(message)  # type: ignore[arg-type]
        else:
            plan.command.CopyFrom(message)  # type: ignore[arg-type]

    def _get_plan_compression_threshold_and_algorithm(self) -> Tuple[int, str]:
        if self._plan_compression_threshold is None or self._plan_compression_algorithm is None:
            try:
                (
                    plan_compression_threshold_str,
                    self._plan_compression_algorithm,
                ) = self.get_configs(
                    "spark.connect.session.planCompression.threshold",
                    "spark.connect.session.planCompression.defaultAlgorithm",
                )
                self._plan_compression_threshold = (
                    int(plan_compression_threshold_str) if plan_compression_threshold_str else -1
                )
                logger.debug(
                    f"Plan compression threshold: {self._plan_compression_threshold}, "
                    f"algorithm: {self._plan_compression_algorithm}"
                )
            except Exception as e:
                self._plan_compression_threshold = -1
                self._plan_compression_algorithm = "NONE"
                logger.debug(
                    "Plan compression is disabled because the server does not support it.", e
                )
        return (
            self._plan_compression_threshold,
            self._plan_compression_algorithm,
        )  # type: ignore[return-value]

    def clone(self, new_session_id: Optional[str] = None) -> "SparkConnectClient":
        """
        Clone this client session on the server side. The server-side session is cloned with
        all its current state (SQL configurations, temporary views, registered functions,
        catalog state) copied over to a new independent session. The returned client with the
        cloned session is isolated from this client's session - any subsequent changes to
        either session's server-side state will not be reflected in the other.

        Parameters
        ----------
        new_session_id : str, optional
            Custom session ID to use for the cloned session (must be a valid UUID).
            If not provided, a new UUID will be generated.

        Returns
        -------
        SparkConnectClient
            A new SparkConnectClient instance with the cloned session.

        Notes
        -----
        This creates a new server-side session with the specified or generated session ID
        while preserving the current session's configuration and state.

        .. note::
            This is a developer API.
        """
        from pyspark.sql.connect.proto import base_pb2 as pb2

        request = pb2.CloneSessionRequest(
            session_id=self._session_id,
            client_type="python",
        )
        if self._user_id is not None:
            request.user_context.user_id = self._user_id

        if new_session_id is not None:
            request.new_session_id = new_session_id

        for attempt in self._retrying():
            with attempt:
                response: pb2.CloneSessionResponse = self._stub.CloneSession(
                    request,
                    metadata=self._builder_metadata(),
                    timeout=self._rpc_deadlines.clone_session,
                )

        # Assert that the returned session ID matches the requested ID if one was provided
        if new_session_id is not None:
            assert response.new_session_id == new_session_id, (
                f"Returned session ID '{response.new_session_id}' does not match "
                f"requested ID '{new_session_id}'"
            )

        # Create a new client with the cloned session ID
        new_connection = copy.deepcopy(self._builder)
        new_connection.set(ChannelBuilder.PARAM_SESSION_ID, response.new_session_id)

        # Create new client and explicitly set the session ID
        new_client = SparkConnectClient(
            connection=new_connection,
            user_id=self._user_id,
            use_reattachable_execute=self._use_reattachable_execute,
            session_hooks=self._session_hooks,
            rpc_deadlines=self._rpc_deadlines,
        )
        # Ensure the session ID is correctly set from the response
        new_client._session_id = response.new_session_id
        return new_client

    def newSession(self) -> "SparkConnectClient":
        """
        Create a new client against the same endpoint with a fresh, independent server-side
        session that does NOT inherit any state from this client's session. Unlike
        :meth:`clone`, no state (SQL configurations, temporary views, registered functions,
        catalog state) is copied over, and no server round-trip is made: the new client is
        built from a copy of this client's connection configuration with the session ID
        cleared, so a fresh session ID is generated and the server lazily creates an empty
        isolated session for it.

        Returns
        -------
        SparkConnectClient
            A new SparkConnectClient instance bound to a fresh, empty session.
        """
        # Reuse the same connection configuration (endpoint, channel options, metadata,
        # user) but drop the session ID so the constructor generates a fresh UUID.
        new_connection = copy.deepcopy(self._builder)
        new_connection._params.pop(ChannelBuilder.PARAM_SESSION_ID, None)
        # Only server-side session state is left behind: client-side behavior such as
        # registered session hooks and RPC deadlines carries over, as in clone().
        return SparkConnectClient(
            connection=new_connection,
            user_id=self._user_id,
            use_reattachable_execute=self._use_reattachable_execute,
            session_hooks=self._session_hooks,
            rpc_deadlines=self._rpc_deadlines,
        )
