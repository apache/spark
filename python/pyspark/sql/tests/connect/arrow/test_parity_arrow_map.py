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

from pyspark.sql.tests.arrow.test_arrow_map import MapInArrowTestsMixin
from pyspark.testing.connectutils import ReusedConnectTestCase


class ArrowMapParityTests(MapInArrowTestsMixin, ReusedConnectTestCase):
    @unittest.skip("SPARK-63466: Spark Connect does not support the OBJECT type yet.")
    def test_return_object_input_as_struct(self):
        super().test_return_object_input_as_struct()


if __name__ == "__main__":
    from pyspark.testing import main

    main()
