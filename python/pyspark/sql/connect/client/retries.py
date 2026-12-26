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

import random
import time
import typing
import warnings
from types import TracebackType
from typing import Callable, Generator, List, Optional, Type, cast

import grpc
from google.rpc import error_details_pb2
from grpc_status import rpc_status

from pyspark.errors import PySparkRuntimeError
from pyspark.sql.connect.logging import logger

"""
This module contains retry system. The system is designed to be
significantly customizable.

A key aspect of retries is RetryPolicy class, describing a single policy.
There can be more than one policy defined at the same time. Each policy
determines which error types it can retry and how exactly.

For instance, networking errors should likely be retried differently that
remote resource being unavailable.

Given a sequence of policies, retry logic applies all of them in sequential
order, keeping track of different policies budgets.
"""


class RetryPolicy:
    """
    Describes key aspects of RetryPolicy.

    It's advised that different policies are implemented as different subclasses.

    Parameters
    ----------
    max_retries: int, optional
        Maximum number of retries.
    initial_backoff: int
        Start value of the exponential backoff.
    max_backoff: int, optional
        Maximal value of the exponential backoff.
    backoff_multiplier: float
        Multiplicative base of the exponential backoff.
    jitter: int
        Sample a random value uniformly from the range [0, jitter] and add it to the backoff.
    min_jitter_threshold: int
        Minimal value of the backoff to add random jitter.
    recognize_server_retry_delay: bool
        Per gRPC standard, the server can send error messages that contain `RetryInfo` message
        with `retry_delay` field indicating that the client should wait for at least `retry_delay`
        amount of time before retrying again, see:
        https://github.com/googleapis/googleapis/blob/master/google/rpc/error_details.proto#L91

        If this flag is set to true, RetryPolicy will use `RetryInfo.retry_delay` field
        in the backoff computation. Server's `retry_delay` can override client's `max_backoff`.

        This flag does not change which errors are retried, only how the backoff is computed.
        `DefaultPolicy` additionally has a rule for retrying any error that contains `RetryInfo`.
    max_server_retry_delay: int, optional
        Limit for the server-provided `retry_delay`.
    """

    def __init__(
        self,
        max_retries: Optional[int] = None,
        initial_backoff: int = 1000,
        max_backoff: Optional[int] = None,
        backoff_multiplier: float = 1.0,
        jitter: int = 0,
        min_jitter_threshold: int = 0,
        recognize_server_retry_delay: bool = False,
        max_server_retry_delay: Optional[int] = None,
    ):
        self.max_retries = max_retries
        self.initial_backoff = initial_backoff
        self.max_backoff = max_backoff
        self.backoff_multiplier = backoff_multiplier
        self.jitter = jitter
        self.min_jitter_threshold = min_jitter_threshold
        self.recognize_server_retry_delay = recognize_server_retry_delay
        self.max_server_retry_delay = max_server_retry_delay
        self._name = self.__class__.__name__

    @property
    def name(self) -> str:
        return self._name

    def can_retry(self, exception: BaseException) -> bool:
        return False

    def to_state(self) -> "RetryPolicyState":
        return RetryPolicyState(self)


class RetryPolicyState:
    """
    This class represents stateful part of the specific policy.
    """

    def __init__(self, policy: RetryPolicy):
        self._policy = policy

        # Will allow attempts [0, self._policy.max_retries)
        self._attempt = 0
        self._next_wait: float = self._policy.initial_backoff

    @property
    def policy(self) -> RetryPolicy:
        return self._policy

    @property
    def name(self) -> str:
        return self.policy.name

    def can_retry(self, exception: BaseException) -> bool:
        return self.policy.can_retry(exception)

    def next_attempt(self, exception: Optional[BaseException] = None) -> Optional[int]:
        """
        Returns
        -------
            Randomized time (in milliseconds) to wait until this attempt
            or None if this policy doesn't allow more retries.
        """

        if self.policy.max_retries is not None and self._attempt >= self.policy.max_retries:
            # No more retries under this policy
            return None

        self._attempt += 1
        wait_time = self._next_wait

        # Calculate future backoff
        if self.policy.max_backoff is not None:
            self._next_wait = min(
                float(self.policy.max_backoff), wait_time * self.policy.backoff_multiplier
            )

        if exception is not None and self.policy.recognize_server_retry_delay:
            retry_delay = extract_retry_delay(exception)
            if retry_delay is not None:
                logger.debug(f"The server has sent a retry delay of {retry_delay} ms.")
                if self.policy.max_server_retry_delay is not None:
                    retry_delay = min(retry_delay, self.policy.max_server_retry_delay)
                wait_time = max(wait_time, retry_delay)

        # Jitter current backoff, after the future backoff was computed
        if wait_time >= self.policy.min_jitter_threshold:
            wait_time += random.uniform(0, self.policy.jitter)

        # Round to whole number of milliseconds
        return int(wait_time)


class AttemptManager:
    """
    Simple ContextManager that is used to capture the exception thrown inside the context.
    """

    def __init__(self, retrying: "Retrying") -> None:
        self._retrying = retrying

    def __enter__(self) -> None:
        pass

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exception: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> Optional[bool]:
        if isinstance(exception, BaseException):
            # Swallow the exception.
            if self._retrying.accept_exception(exception):
                return True
            # Bubble up the exception.
            return False
        else:
            self._retrying.accept_succeeded()
            return None


# Default cumulative elapsed-time bound (in seconds) for RetryException-driven retries. Please
# synchronize changes here with the Scala side's GrpcRetryHandler.maxRetryExceptionElapsedTime
# default in org.apache.spark.sql.connect.client.GrpcRetryHandler.
DEFAULT_MAX_RETRY_EXCEPTION_ELAPSED_TIME = 60 * 60  # 1 hour


class Retrying:
    """
    This class is a point of entry into the retry logic.
    The class accepts a list of retry policies and applies them in given order.
    The first policy accepting an exception will be used.
    If the error was matched by one policy, the other policies will be skipped.

    The usage of the class should be as follows:
    for attempt in Retrying(...):
        with attempt:
            Do something that can throw exception

    In case error is considered retriable, it would be retried based on policies, and
    it will be raised if the retries limit would exceed.

    Exceptions not considered retriable will be passed through transparently.

    RetryException is a special case: it bypasses policies entirely and is always retried
    immediately, but only up to a cumulative elapsed-time bound (max_retry_exception_elapsed_time,
    measured from the first RetryException seen by this instance) rather than being retried
    unconditionally forever.
    """

    def __init__(
        self,
        policies: typing.Union[RetryPolicy, typing.Iterable[RetryPolicy]],
        sleep: Callable[[float], None] = time.sleep,
        max_retry_exception_elapsed_time: float = DEFAULT_MAX_RETRY_EXCEPTION_ELAPSED_TIME,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        if isinstance(policies, RetryPolicy):
            policies = [policies]
        self._policies: List[RetryPolicyState] = [policy.to_state() for policy in policies]
        self._sleep = sleep
        self._max_retry_exception_elapsed_time = max_retry_exception_elapsed_time
        self._now = now

        self._exception: Optional[BaseException] = None
        self._done = False
        # Set to self._now() when the first RetryException is observed; used to bound the
        # total time spent in RetryException-driven retries (see _wait below).
        self._retry_exception_start_time: Optional[float] = None

    def can_retry(self, exception: BaseException) -> bool:
        if isinstance(exception, RetryException):
            return True

        return any(policy.can_retry(exception) for policy in self._policies)

    def accept_exception(self, exception: BaseException) -> bool:
        if self.can_retry(exception):
            self._exception = exception
            return True
        return False

    def accept_succeeded(self) -> None:
        self._done = True

    def _last_exception(self) -> BaseException:
        if self._exception is None:
            raise PySparkRuntimeError(
                errorClass="NO_ACTIVE_EXCEPTION",
                messageParameters={},
            )
        return self._exception

    def _wait(self) -> None:
        exception = self._last_exception()

        if isinstance(exception, RetryException):
            if self._retry_exception_start_time is None:
                self._retry_exception_start_time = self._now()
            elapsed = self._now() - self._retry_exception_start_time
            if elapsed >= self._max_retry_exception_elapsed_time:
                logger.debug(f"Given up on retrying. error: {repr(exception)}")
                warnings.warn("[RETRIES_EXCEEDED] The maximum number of retries has been exceeded.")
                # Unwrap the underlying cause (both raise sites in
                # ExecutePlanResponseReattachableIterator use `from e`) so the caller sees a
                # real, actionable error instead of the bare RetryException marker.
                cause = exception.__cause__ if exception.__cause__ is not None else exception
                raise cause
            # Considered immediately retriable, as long as the cumulative elapsed time above
            # has not been exceeded.
            logger.debug(f"Got error: {repr(exception)}. Retrying.")
            return

        # Attempt to find a policy to wait with
        matched_policy = None
        for policy in self._policies:
            if policy.can_retry(exception):
                matched_policy = policy
                break
        if matched_policy is not None:
            wait_time = matched_policy.next_attempt(exception)
            if wait_time is not None:
                logger.debug(
                    f"Got error: {repr(exception)}. "
                    + f"Will retry after {wait_time} ms (policy: {matched_policy.name})"
                )
                self._sleep(wait_time / 1000)
                return

        # Exceeded retries
        logger.debug(f"Given up on retrying. error: {repr(exception)}")
        warnings.warn("[RETRIES_EXCEEDED] The maximum number of retries has been exceeded.")
        raise exception

    def no_progress_backoff(self) -> "NoProgressBackoff":
        """A backoff, by these policies, of a kind of retry that makes no progress."""
        return NoProgressBackoff([state.policy for state in self._policies])

    def sleep(self, seconds: float) -> None:
        """Sleeps as before a retry: Ctrl-C ends the sleep, as it ends that of a retry."""
        self._sleep(seconds)

    def __iter__(self) -> Generator[AttemptManager, None, None]:
        """
        Generator function to wrap the exception producing code block.

        Returns
        -------
        A generator that yields the current attempt.
        """

        # First attempt is free, no need to do waiting.
        yield AttemptManager(self)

        while not self._done:
            self._wait()
            yield AttemptManager(self)


class RetryException(Exception):
    """
    An exception that can be thrown upstream when inside retry and which is always retryable
    even without policies, bounded by Retrying's max_retry_exception_elapsed_time.
    """


class DefaultPolicy(RetryPolicy):
    # Please synchronize changes here with Scala side in
    # org.apache.spark.sql.connect.client.RetryPolicy
    #
    # Note: the number of retries is selected so that the maximum tolerated wait
    # is guaranteed to be at least 10 minutes

    def __init__(
        self,
        max_retries: Optional[int] = 15,
        backoff_multiplier: float = 4.0,
        initial_backoff: int = 50,
        max_backoff: Optional[int] = 60000,
        jitter: int = 500,
        min_jitter_threshold: int = 2000,
        recognize_server_retry_delay: bool = True,
        max_server_retry_delay: Optional[int] = 10 * 60 * 1000,  # 10 minutes
    ):
        super().__init__(
            max_retries=max_retries,
            backoff_multiplier=backoff_multiplier,
            initial_backoff=initial_backoff,
            max_backoff=max_backoff,
            jitter=jitter,
            min_jitter_threshold=min_jitter_threshold,
            recognize_server_retry_delay=recognize_server_retry_delay,
            max_server_retry_delay=max_server_retry_delay,
        )

    def can_retry(self, e: BaseException) -> bool:
        """
        Helper function that is used to identify if an exception thrown by the server
        can be retried or not.

        Parameters
        ----------
        e : Exception
            The GRPC error as received from the server. Typed as Exception, because other exception
            thrown during client processing can be passed here as well.

        Returns
        -------
        True if the exception can be retried, False otherwise.

        """

        if not isinstance(e, grpc.RpcError):
            return False

        if e.code() in [grpc.StatusCode.INTERNAL]:
            msg = str(e)

            # This error happens if another RPC preempts this RPC.
            if "INVALID_CURSOR.DISCONNECTED" in msg:
                return True

        if e.code() == grpc.StatusCode.UNAVAILABLE:
            return True

        if extract_retry_info(e) is not None:
            # All errors messages containing `RetryInfo` should be retried.
            return True

        # DEADLINE_EXCEEDED on the reattachable execute path is handled directly in
        # ExecutePlanResponseReattachableIterator, which converts it to RetryException so the
        # server-side operation continues and a fresh ReattachExecute is issued. We do not retry
        # other RPCs on deadline: those are non-idempotent or the deadline signals a genuine
        # timeout that retrying won't fix. Keep this in sync with RetryPolicy.scala.
        return False


class NoProgressBackoff:
    """
    The backoff of a kind of retry that makes no progress, such as the reattach after a stream
    that the server ended before ResultComplete with no response.

    The first retry since the last progress is made at once, as after progress. Each one after
    it waits the next backoff of the policy, with its growth and jitter but without its bound on
    the attempts, less the time since the failed request was sent. So a server that fails at
    once is retried at the pace of the backoff, while the time that one holds a request open
    counts towards the wait. A request held open for at least the next backoff is retried at
    once and leaves the backoff as it is: a server that holds each request open, as the server
    holds a stream with no results for its `senderMaxStreamDuration`, is retried as soon as it
    ends one, however long that duration is. A policy with no cap on its backoff, whose own
    waits do not grow, gets the default policy's cap here, so that its waits grow by its
    multiplier up to that cap.

    The policy is the first `DefaultPolicy` of `policies`, else the first of them, else the
    default policy. A new backoff starts after progress.
    """

    def __init__(self, policies: List[RetryPolicy]) -> None:
        policy: Optional[RetryPolicy] = next(
            (p for p in policies if isinstance(p, DefaultPolicy)), None
        )
        if policy is None:
            policy = policies[0] if policies else DefaultPolicy()
        max_backoff = policy.max_backoff
        if max_backoff is None:
            max_backoff = DefaultPolicy().max_backoff
        self._policy = RetryPolicy(
            max_retries=None,
            initial_backoff=policy.initial_backoff,
            max_backoff=max_backoff,
            backoff_multiplier=policy.backoff_multiplier,
            jitter=policy.jitter,
            min_jitter_threshold=policy.min_jitter_threshold,
        )
        self._state: Optional[RetryPolicyState] = None

    def next_wait(self, since_request: float) -> float:
        """
        The time, in seconds, to wait before the next retry, whose failed request was sent
        `since_request` seconds ago.
        """
        if self._state is None:
            self._state = self._policy.to_state()
            return 0.0
        if since_request * 1000 >= self._state._next_wait:
            # Held open for the whole backoff: no wait is left, and the backoff does not grow,
            # else a server whose streams last less than the cap would be waited on longer and
            # longer, by up to the cap less that duration.
            return 0.0
        wait_ms = self._state.next_attempt()
        # With no bound on the attempts, there is always a next one.
        assert wait_ms is not None
        return max(0.0, wait_ms / 1000 - since_request)


def extract_retry_info(exception: BaseException) -> Optional[error_details_pb2.RetryInfo]:
    """Extract and return RetryInfo from the grpc.RpcError"""
    if isinstance(exception, grpc.RpcError):
        status = rpc_status.from_call(cast(grpc.Call, exception))
        if status:
            for d in status.details:
                if d.Is(error_details_pb2.RetryInfo.DESCRIPTOR):
                    info = error_details_pb2.RetryInfo()
                    d.Unpack(info)
                    return info
    return None


def extract_retry_delay(exception: BaseException) -> Optional[int]:
    """Extract and return RetryInfo.retry_delay in milliseconds from grpc.RpcError if present."""
    retry_info = extract_retry_info(exception)
    if retry_info is not None:
        return retry_info.retry_delay.ToMilliseconds()
    return None
