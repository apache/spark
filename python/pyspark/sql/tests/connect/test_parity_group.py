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

from pyspark.errors import AnalysisException
from pyspark.sql.tests.test_group import GroupTestsMixin
from pyspark.testing import assertDataFrameEqual
from pyspark.testing.connectutils import ReusedConnectTestCase


class GroupParityTests(GroupTestsMixin, ReusedConnectTestCase):
    def _numeric_agg_source(self):
        # Built with SQL so that the DataFrame carries no cached schema and reading the schema
        # sends an analysis request, as it does for a table read inside a pipeline.
        return self.spark.sql(
            "SELECT * FROM VALUES ('a', 1, 2.0, 'x', named_struct('c', 1)), "
            "('a', 3, 4.0, 'y', named_struct('c', 2)), ('b', 5, 6.0, 'z', named_struct('c', 3)) "
            "AS t(k, i, d, s, b)"
        )

    def _pipeline_query_function(self):
        from pyspark.pipelines.add_pipeline_analysis_context import add_pipeline_analysis_context

        return add_pipeline_analysis_context(self.spark, "graph", "flow")

    # SPARK-62599: grouped sum, avg, mean, min and max work inside a pipeline query function.
    def test_numeric_agg_inside_pipeline_query_function(self):
        groupings = {
            "groupBy": lambda df: df.groupBy("k"),
            "rollup": lambda df: df.rollup("k"),
            "cube": lambda df: df.cube("k"),
            "groupingSets": lambda df: df.groupingSets([["k"], []], "k"),
        }
        with self._pipeline_query_function():
            with self.assertRaisesRegex(
                AnalysisException, "ATTEMPT_ANALYSIS_IN_PIPELINE_QUERY_FUNCTION"
            ):
                self._numeric_agg_source().schema

        for grouping, group in groupings.items():
            for function in ["sum", "avg", "mean", "min", "max"]:
                for cols in [(), ("i",), ("i", "d"), ("b.c",)]:
                    with self.subTest(grouping=grouping, function=function, cols=cols):
                        expected = getattr(group(self._numeric_agg_source()), function)(*cols)
                        # A new DataFrame each time, since reading the schema caches it.
                        with self._pipeline_query_function():
                            actual = getattr(group(self._numeric_agg_source()), function)(*cols)
                        self.assertEqual(actual.columns, expected.columns)
                        assertDataFrameEqual(actual, expected)

    # SPARK-62599: a pivot still needs the schema of its input, so it is still refused.
    def test_pivot_inside_pipeline_query_function_is_refused(self):
        with self._pipeline_query_function():
            with self.assertRaisesRegex(
                AnalysisException, "ATTEMPT_ANALYSIS_IN_PIPELINE_QUERY_FUNCTION"
            ):
                self._numeric_agg_source().groupBy("k").pivot("s", ["x"]).sum("i")

    # SPARK-62599: a non-numeric column fails when the plan is analyzed.
    def test_numeric_agg_on_non_numeric_column_inside_pipeline_query_function(self):
        df = self._numeric_agg_source()
        with self._pipeline_query_function():
            actual = df.groupBy("k").sum("i", "s")

        with self.assertRaises(AnalysisException) as pe:
            actual.collect()
        self.check_error(
            exception=pe.exception,
            errorClass="_LEGACY_ERROR_TEMP_1323",
            messageParameters={"colName": "s"},
        )


if __name__ == "__main__":
    from pyspark.testing import main

    main()
