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

from pyspark.sql.tests.test_py_builtin_functions import ColumnPyBuiltinFunctionsTestsMixin
from pyspark.testing.sqlutils import ReusedSQLTestCase


class DataFrameAttributeColumnPyBuiltinFunctionsTestsMixin(ColumnPyBuiltinFunctionsTestsMixin):
    def setUp(self):
        super().setUp()
        self.df = self.spark.range(3).withColumnRenamed("id", "value")
        self.column = self.df.value

    def test_pow(self):
        super().test_pow()
        result = self.df.select(pow(self.column, 2), pow(2, self.column)).collect()
        self.assertEqual(sorted(tuple(row) for row in result), [(0.0, 1.0), (1.0, 2.0), (4.0, 4.0)])

    def test_comparison_expression(self):
        super().test_comparison_expression()
        result = self.df.select(self.column == 1).collect()
        self.assertEqual(sorted(row[0] for row in result), [False, False, True])


class DataFrameAttributeColumnPyBuiltinFunctionsTests(
    DataFrameAttributeColumnPyBuiltinFunctionsTestsMixin, ReusedSQLTestCase
):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
