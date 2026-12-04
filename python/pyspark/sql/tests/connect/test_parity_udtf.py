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
import os
import tempfile
import unittest

from pyspark.sql.functions import lit, udtf
from pyspark.sql.tests.test_udtf import (
    BaseUDTFTestsMixin,
    LegacyUDTFArrowTestsMixin,
    UDTFArrowTestsMixin,
)
from pyspark.testing.connectutils import ReusedConnectTestCase, should_test_connect
from pyspark.util import PythonEvalType

if should_test_connect:
    from pyspark.errors.exceptions.connect import (
        InvalidPlanInput,
        PickleException,
        PythonException,
    )


class UDTFParityTests(BaseUDTFTestsMixin, ReusedConnectTestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.spark.conf.set("spark.sql.execution.pythonUDTF.arrow.enabled", "false")

    @classmethod
    def tearDownClass(cls):
        try:
            cls.spark.conf.unset("spark.sql.execution.pythonUDTF.arrow.enabled")
        finally:
            super().tearDownClass()

    def test_struct_output_type_casting_row(self):
        self.check_struct_output_type_casting_row(PickleException)

    def test_udtf_with_invalid_return_type(self):
        @udtf(returnType="int")
        class TestUDTF:
            def eval(self, a: int):
                yield (a + 1,)

        with self.assertRaisesRegex(InvalidPlanInput, "Invalid.*type"):
            TestUDTF(lit(1)).collect()

    @unittest.skip("Spark Connect does not support broadcast but the test depends on it.")
    def test_udtf_with_analyze_using_broadcast(self):
        super().test_udtf_with_analyze_using_broadcast()

    @unittest.skip("Spark Connect does not support accumulator but the test depends on it.")
    def test_udtf_with_analyze_using_accumulator(self):
        super().test_udtf_with_analyze_using_accumulator()

    def test_udtf_with_analyze_using_archive(self):
        super().check_udtf_with_analyze_using_archive(".")

    def test_udtf_with_analyze_using_file(self):
        super().check_udtf_with_analyze_using_file(".")

    @unittest.skip("pyspark-connect can serialize SparkSession, but fails on executor")
    def test_udtf_access_spark_session(self):
        super().test_udtf_access_spark_session()

    def _add_pyfile(self, path):
        self.spark.addArtifacts(path, pyfile=True)

    def _add_archive(self, path):
        self.spark.addArtifacts(path, archive=True)

    def _add_file(self, path):
        self.spark.addArtifacts(path, file=True)


class LegacyArrowUDTFParityTests(LegacyUDTFArrowTestsMixin, UDTFParityTests):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.spark.conf.set("spark.sql.execution.pythonUDTF.arrow.enabled", "true")
        cls.spark.conf.set(
            "spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled", "true"
        )

    @classmethod
    def tearDownClass(cls):
        try:
            cls.spark.conf.unset("spark.sql.execution.pythonUDTF.arrow.enabled")
            cls.spark.conf.unset("spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled")
        finally:
            super().tearDownClass()

    def test_udtf_access_spark_session_connect(self):
        df = self.spark.range(10)

        @udtf(returnType="x: int")
        class TestUDTF:
            def eval(self):
                df.collect()
                yield (1,)

        with self.assertRaisesRegex(PythonException, "NO_ACTIVE_SESSION"):
            TestUDTF().collect()


@unittest.skipIf(
    os.environ.get("SPARK_SKIP_CONNECT_COMPAT_TESTS") == "1",
    "Python UDTF with Arrow is still under development.",
)
class ArrowUDTFParityTests(UDTFArrowTestsMixin, UDTFParityTests):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.spark.conf.set("spark.sql.execution.pythonUDTF.arrow.enabled", "true")
        cls.spark.conf.set(
            "spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled", "false"
        )

    @classmethod
    def tearDownClass(cls):
        try:
            cls.spark.conf.unset("spark.sql.execution.pythonUDTF.arrow.enabled")
            cls.spark.conf.unset("spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled")
        finally:
            super().tearDownClass()

    def test_udtf_access_spark_session_connect(self):
        df = self.spark.range(10)

        @udtf(returnType="x: int")
        class TestUDTF:
            def eval(self):
                df.collect()
                yield (1,)

        with self.assertRaisesRegex(PythonException, "NO_ACTIVE_SESSION"):
            TestUDTF().collect()


class ArrowUDTFServerFallbackTests(ReusedConnectTestCase):
    """
    The client checks its own Python before it creates an Arrow-optimized Python UDTF, so these
    hide a package from the Python that runs the UDTF on the server only.
    """

    @contextlib.contextmanager
    def _not_installed_on_server(self, module):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, f"{module}.py"), "w") as f:
                f.write(f'raise ModuleNotFoundError("No module named {module!r}", name={module!r})')
            with self.sql_conf({"spark.pythonWorkerEnv.PYTHONPATH": d}):
                yield

    def _count(self):
        @udtf(returnType="i: int")
        class Count:
            def eval(self, n: int):
                for i in range(n):
                    yield (i,)

        self.assertEqual(Count.evalType, PythonEvalType.SQL_ARROW_TABLE_UDF)
        return Count

    def test_falls_back_without_pyarrow(self):
        with self._not_installed_on_server("pyarrow"):
            df = self._count()(lit(3))
            self.assertEqual([row.i for row in df.collect()], [0, 1, 2])
            self.assertIn("BatchEvalPythonUDTF", df._explain_string())

    def test_registered_udtf_falls_back_without_pyarrow(self):
        with self._not_installed_on_server("pyarrow"):
            self.spark.udtf.register("count_udtf", self._count())
            try:
                df = self.spark.sql("SELECT * FROM count_udtf(3)")
                self.assertEqual([row.i for row in df.collect()], [0, 1, 2])
                self.assertIn("BatchEvalPythonUDTF", df._explain_string())
            finally:
                self.spark.sql("DROP TEMPORARY FUNCTION IF EXISTS count_udtf")

    def test_stays_arrow_optimized_without_pandas(self):
        with self._not_installed_on_server("pandas"):
            df = self._count()(lit(3))
            self.assertEqual([row.i for row in df.collect()], [0, 1, 2])
            self.assertIn("ArrowEvalPythonUDTF", df._explain_string())

    def test_falls_back_without_pandas_in_legacy_mode(self):
        with (
            self._not_installed_on_server("pandas"),
            self.sql_conf(
                {"spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled": "true"}
            ),
        ):
            df = self._count()(lit(3))
            self.assertEqual([row.i for row in df.collect()], [0, 1, 2])
            self.assertIn("BatchEvalPythonUDTF", df._explain_string())


if __name__ == "__main__":
    from pyspark.testing import main

    main()
