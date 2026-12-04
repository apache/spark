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

import unittest

from pyspark import StorageLevel
from pyspark.errors import PySparkValueError
from pyspark.testing.utils import PySparkErrorTestUtils


class StorageLevelTests(unittest.TestCase, PySparkErrorTestUtils):
    expected_levels = {
        "NONE": (False, False, False, False, 1),
        "DISK_ONLY": (True, False, False, False, 1),
        "DISK_ONLY_2": (True, False, False, False, 2),
        "DISK_ONLY_3": (True, False, False, False, 3),
        "MEMORY_ONLY": (False, True, False, True, 1),
        "MEMORY_ONLY_2": (False, True, False, True, 2),
        "MEMORY_ONLY_SER": (False, True, False, False, 1),
        "MEMORY_ONLY_SER_2": (False, True, False, False, 2),
        "MEMORY_AND_DISK": (True, True, False, True, 1),
        "MEMORY_AND_DISK_2": (True, True, False, True, 2),
        "MEMORY_AND_DISK_SER": (True, True, False, False, 1),
        "MEMORY_AND_DISK_SER_2": (True, True, False, False, 2),
        "OFF_HEAP": (True, True, True, False, 1),
    }

    def test_hash(self):
        level = StorageLevel(True, False, False, False)
        self.assertEqual(hash(level), hash(StorageLevel.DISK_ONLY))
        self.assertEqual({StorageLevel.DISK_ONLY: "disk"}[level], "disk")

    def test_from_string(self):
        for name, flags in self.expected_levels.items():
            with self.subTest(name=name):
                level = StorageLevel.fromString(name)
                self.assertEqual(
                    (
                        level.useDisk,
                        level.useMemory,
                        level.useOffHeap,
                        level.deserialized,
                        level.replication,
                    ),
                    flags,
                )

    def test_invalid_name(self):
        for name in ["UNKNOWN", "", "disk_only", "MEMORY_AND_DISK_DESER"]:
            with self.subTest(name=name):
                with self.assertRaises(PySparkValueError) as error:
                    StorageLevel.fromString(name)
                self.check_error(
                    exception=error.exception,
                    errorClass="VALUE_NOT_ALLOWED",
                    messageParameters={
                        "arg_name": "name",
                        "allowed_values": str(list(self.expected_levels)),
                    },
                )

    def test_returns_independent_instances(self):
        constants = [
            value for value in vars(StorageLevel).values() if isinstance(value, StorageLevel)
        ]
        for name, flags in self.expected_levels.items():
            with self.subTest(name=name):
                level = StorageLevel.fromString(name)
                other = StorageLevel.fromString(name)
                self.assertIsNot(level, other)
                for constant in constants:
                    self.assertIsNot(level, constant)
                level.useDisk = not level.useDisk
                level.useMemory = not level.useMemory
                level.useOffHeap = not level.useOffHeap
                level.deserialized = not level.deserialized
                level.replication += 1
                self.assertEqual(other, StorageLevel(*flags))
                self.assertEqual(StorageLevel.fromString(name), other)


if __name__ == "__main__":
    from pyspark.testing import main

    main()
