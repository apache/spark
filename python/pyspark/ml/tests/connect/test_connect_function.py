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
import unittest

from pyspark.ml import functions as SF
from pyspark.ml.linalg import DenseVector, VectorUDT
from pyspark.sql import Row
from pyspark.testing.connectutils import (
    PlanOnlyTestFixture,
    ReusedMixedTestCase,
    should_test_connect,
)
from pyspark.testing.pandasutils import PandasOnSparkTestUtils
from pyspark.util import is_remote_only

if should_test_connect:
    from pyspark.ml.connect import functions as CF


@unittest.skipIf(not should_test_connect, "Requires Spark Connect dependencies")
class ArrayToVectorPlanTests(PlanOnlyTestFixture):
    def test_wraps_dense_vector_struct(self):
        plan = CF.array_to_vector("arr").to_plan(self.connect)
        function = plan.unresolved_function
        self.assertEqual(function.function_name, "wrap_udt")
        conversion = function.arguments[0].unresolved_function
        self.assertEqual(conversion.function_name, "array_to_vector")
        self.assertEqual(len(conversion.arguments), 1)
        udt = json.loads(function.arguments[1].literal.string)
        self.assertEqual(udt["class"], "org.apache.spark.ml.linalg.VectorUDT")


@unittest.skipIf(is_remote_only(), "Requires JVM access")
class SparkConnectMLFunctionTests(ReusedMixedTestCase, PandasOnSparkTestUtils):
    """These test cases exercise the interface to the proto plan
    generation but do not call Spark."""

    def test_array_vector_conversion(self):
        query = """
            SELECT * FROM VALUES
            (1, 4, ARRAY(1.0, 2.0, 3.0)),
            (1, 2, ARRAY(-1.0, -2.0, -3.0))
            AS tab(a, b, c)
            """

        cdf = self.connect.sql(query)
        sdf = self.spark.sql(query)

        self.compare_by_show(
            cdf.select(cdf.b, CF.array_to_vector(cdf.c)),
            sdf.select(sdf.b, SF.array_to_vector(sdf.c)),
        )

        cdf1 = cdf.select("a", CF.array_to_vector(cdf.c).alias("d"))
        sdf1 = sdf.select("a", SF.array_to_vector(sdf.c).alias("d"))

        self.compare_by_show(
            cdf1.select(CF.vector_to_array(cdf1.d)),
            sdf1.select(SF.vector_to_array(sdf1.d)),
        )
        self.compare_by_show(
            cdf1.select(CF.vector_to_array(cdf1.d, "float32")),
            sdf1.select(SF.vector_to_array(sdf1.d, "float32")),
        )
        self.compare_by_show(
            cdf1.select(CF.vector_to_array(cdf1.d, "float64")),
            sdf1.select(SF.vector_to_array(sdf1.d, "float64")),
        )

    def test_array_to_vector_null_array(self):
        query = """
            SELECT * FROM VALUES
            (ARRAY(1.0D, 2.0D)), (CAST(NULL AS ARRAY<DOUBLE>)) AS tab(arr)
            """
        for session, functions in [(self.connect, CF), (self.spark, SF)]:
            df = session.sql(query).select(functions.array_to_vector("arr").alias("vec"))
            self.assertIsInstance(df.schema["vec"].dataType, VectorUDT)
            self.assertTrue(df.schema["vec"].nullable)
            self.assertEqual(df.collect(), [Row(vec=DenseVector([1.0, 2.0])), Row(vec=None)])


if __name__ == "__main__":
    from pyspark.testing import main

    main()
