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
import os
import socket
import struct
import sys
import time
import unittest
from unittest.mock import patch

from pyspark.accumulators import (
    INT_ACCUMULATOR_PARAM,
    Accumulator,
    _accumulatorRegistry,
    _start_update_server,
)
from pyspark.serializers import CPickleSerializer


class UpdateServerTests(unittest.TestCase):
    token = "0123456789abcdef" * 4
    aid = 1000

    def setUp(self):
        patcher = patch.dict(os.environ, {"SPARK_AUTH_SOCKET_TIMEOUT": "1"})
        patcher.start()
        self.addCleanup(patcher.stop)

        self.accum = Accumulator(self.aid, 0, INT_ACCUMULATOR_PARAM)
        self.addCleanup(_accumulatorRegistry.pop, self.aid, None)

        self.server = _start_update_server(self.token)
        self.addCleanup(self.server.shutdown)
        self.server_errors = []
        self.server.handle_error = lambda request, address: self.server_errors.append(
            sys.exc_info()[1]
        )
        # Cleanups run in reverse order, so these sockets close before the server shuts down.
        self.sockets = []
        self.addCleanup(lambda: [sock.close() for sock in self.sockets])

    def connect(self):
        sock = socket.create_connection(self.server.server_address, timeout=10)
        self.sockets.append(sock)
        return sock

    def updates_message(self, value):
        payload = CPickleSerializer().dumps((self.aid, value))
        return struct.pack("!i", 1) + struct.pack("!i", len(payload)) + payload

    def check_update_after_earlier_connection(self, data):
        earlier = self.connect()
        earlier.sendall(data)

        client = self.connect()
        client.sendall(self.token.encode("utf-8") + self.updates_message(7))
        self.assertEqual(client.recv(1), b"\x01")
        self.assertEqual(len(self.server_errors), 1)
        self.assertIsInstance(self.server_errors[0], (TimeoutError, socket.timeout))
        self.assertEqual(self.accum.value, 7)
        self.assertEqual(earlier.recv(1), b"")

    def test_update_after_short_read(self):
        self.check_update_after_earlier_connection(self.token[:10].encode("utf-8"))

    def test_update_when_earlier_connection_sends_nothing(self):
        self.check_update_after_earlier_connection(b"")

    def test_later_updates_on_same_connection(self):
        client = self.connect()
        client.sendall(self.token.encode("utf-8") + self.updates_message(1))
        self.assertEqual(client.recv(1), b"\x01")

        message = self.updates_message(2)
        client.sendall(message[:4])
        # Pause mid-message for longer than SPARK_AUTH_SOCKET_TIMEOUT to show that the
        # timeout was cleared after the handshake.
        time.sleep(1.5)
        client.sendall(message[4:])
        self.assertEqual(client.recv(1), b"\x01")
        self.assertEqual(self.accum.value, 3)
        self.assertEqual(self.server_errors, [])


if __name__ == "__main__":
    from pyspark.tests.test_accumulators import *  # noqa: F401

    try:
        import xmlrunner

        testRunner = xmlrunner.XMLTestRunner(output="target/test-reports", verbosity=2)
    except ImportError:
        testRunner = None
    unittest.main(testRunner=testRunner, verbosity=2)
