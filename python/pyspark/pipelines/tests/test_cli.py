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

import io
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
import warnings
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import Mock, patch

from pyspark.errors import PySparkException
from pyspark.testing.connectutils import (
    ReusedConnectTestCase,
    connect_requirement_message,
    should_test_connect,
)
from pyspark.testing.utils import have_yaml, yaml_requirement_message

if should_test_connect and have_yaml:
    from pyspark.pipelines.cli import (
        LibrariesGlob,
        PipelineSpec,
        apply_configuration_to_remote_session,
        change_dir,
        find_pipeline_spec,
        load_pipeline_spec,
        register_definitions,
        run,
        run_in_session,
        unpack_pipeline_spec,
        warn_if_tables_are_not_kept,
    )
    from pyspark.pipelines.tests.local_graph_element_registry import LocalGraphElementRegistry


@unittest.skipIf(
    not should_test_connect or not have_yaml,
    connect_requirement_message or yaml_requirement_message,
)
class CLIUtilityTests(ReusedConnectTestCase):
    @classmethod
    def conf(cls):
        # The catalog tests read the server's static catalog setting, so it is pinned here rather
        # than left to the default.
        conf = super().conf()
        conf.set("spark.sql.catalogImplementation", "in-memory")
        return conf

    def test_load_pipeline_spec(self):
        with tempfile.NamedTemporaryFile(mode="w") as tmpfile:
            tmpfile.write("""
                {
                    "name": "test_pipeline",
                    "catalog": "test_catalog",
                    "database": "test_database",
                    "configuration": {
                        "key1": "value1",
                        "key2": "value2"
                    },
                    "libraries": [
                        {"glob": {"include": "test_include"}}
                    ],
                    "storage": "storage_path",
                }
                """)
            tmpfile.flush()
            spec = load_pipeline_spec(Path(tmpfile.name))
            assert spec.name == "test_pipeline"
            assert spec.catalog == "test_catalog"
            assert spec.database == "test_database"
            assert spec.configuration == {"key1": "value1", "key2": "value2"}
            assert len(spec.libraries) == 1
            assert spec.libraries[0].include == "test_include"
            assert spec.storage == "storage_path"

    def test_load_pipeline_spec_name_is_required(self):
        with tempfile.NamedTemporaryFile(mode="w") as tmpfile:
            tmpfile.write("""
                {
                    "catalog": "test_catalog",
                    "database": "test_database",
                    "configuration": {
                        "key1": "value1",
                        "key2": "value2"
                    },
                    "libraries": [
                        {"glob": {"include": "test_include"}}
                    ],
                    "storage": "storage_path",
                }
                """)
            tmpfile.flush()
            with self.assertRaises(PySparkException) as context:
                load_pipeline_spec(Path(tmpfile.name))
            self.assertEqual(
                context.exception.getCondition(), "PIPELINE_SPEC_MISSING_REQUIRED_FIELD"
            )
            self.assertEqual(context.exception.getMessageParameters(), {"field_name": "name"})

    def test_load_pipeline_spec_schema_fallback(self):
        with tempfile.NamedTemporaryFile(mode="w") as tmpfile:
            tmpfile.write("""
                {
                    "name": "test_pipeline",
                    "catalog": "test_catalog",
                    "schema": "test_database",
                    "configuration": {
                        "key1": "value1",
                        "key2": "value2"
                    },
                    "libraries": [
                        {"glob": {"include": "test_include"}}
                    ],
                    "storage": "storage_path",
                }
                """)
            tmpfile.flush()
            spec = load_pipeline_spec(Path(tmpfile.name))
            assert spec.catalog == "test_catalog"
            assert spec.database == "test_database"
            assert spec.configuration == {"key1": "value1", "key2": "value2"}
            assert len(spec.libraries) == 1
            assert spec.libraries[0].include == "test_include"

    def test_load_pipeline_spec_invalid(self):
        with tempfile.NamedTemporaryFile(mode="w") as tmpfile:
            tmpfile.write("""
                {
                    "catalogtypo": "test_catalog",
                    "configuration": {
                        "key1": "value1",
                        "key2": "value2"
                    },
                    "libraries": [
                        {"glob": {"include": "test_include"}}
                    ]
                }
                """)
            tmpfile.flush()
            with self.assertRaises(PySparkException) as context:
                load_pipeline_spec(Path(tmpfile.name))
            self.assertEqual(context.exception.getCondition(), "PIPELINE_SPEC_UNEXPECTED_FIELD")
            self.assertEqual(
                context.exception.getMessageParameters(), {"field_name": "catalogtypo"}
            )

    def test_unpack_empty_pipeline_spec(self):
        empty_spec = PipelineSpec(
            name="test_pipeline",
            storage="storage_path",
            catalog=None,
            database=None,
            configuration={},
            libraries=[],
        )
        self.assertEqual(
            unpack_pipeline_spec({"name": "test_pipeline", "storage": "storage_path"}), empty_spec
        )

    def test_unpack_pipeline_spec_bad_configuration(self):
        with self.assertRaises(TypeError) as context:
            unpack_pipeline_spec(
                {"name": "test_pipeline", "storage": "storage_path", "configuration": "not_a_dict"}
            )
        self.assertIn("should be a dict", str(context.exception))

        with self.assertRaises(TypeError) as context:
            unpack_pipeline_spec(
                {"name": "test_pipeline", "storage": "storage_path", "configuration": {"key": {}}}
            )
        self.assertIn("key", str(context.exception))

        with self.assertRaises(TypeError) as context:
            unpack_pipeline_spec(
                {
                    "name": "test_pipeline",
                    "storage": "storage_path",
                    "configuration": {1: "something"},
                }
            )
        self.assertIn("int", str(context.exception))

    def test_find_pipeline_spec_in_current_directory(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            spec_path = Path(temp_dir) / "spark-pipeline.yaml"
            with spec_path.open("w") as f:
                f.write("""
                    {
                        "catalog": "test_catalog",
                        "configuration": {},
                        "libraries": []
                    }
                    """)

            found_spec = find_pipeline_spec(Path(temp_dir))
            self.assertEqual(found_spec, spec_path)

    def test_find_pipeline_spec_in_current_directory_yml(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            spec_path = Path(temp_dir) / "spark-pipeline.yml"
            with spec_path.open("w") as f:
                f.write("""
                    {
                        "catalog": "test_catalog",
                        "configuration": {},
                        "libraries": []
                    }
                    """)

            found_spec = find_pipeline_spec(Path(temp_dir))
            self.assertEqual(found_spec, spec_path)

    def test_find_pipeline_spec_in_current_directory_yml_and_yaml(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with (Path(temp_dir) / "spark-pipeline.yml").open("w") as f:
                f.write("")

            with (Path(temp_dir) / "spark-pipeline.yaml").open("w") as f:
                f.write("")

            with self.assertRaises(PySparkException) as context:
                find_pipeline_spec(Path(temp_dir))
            self.assertEqual(context.exception.getCondition(), "MULTIPLE_PIPELINE_SPEC_FILES_FOUND")
            self.assertEqual(context.exception.getMessageParameters(), {"dir_path": temp_dir})

    def test_find_pipeline_spec_in_parent_directory(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            parent_dir = Path(temp_dir)
            child_dir = Path(temp_dir) / "child"
            child_dir.mkdir()
            spec_path = parent_dir / "spark-pipeline.yaml"
            with spec_path.open("w") as f:
                f.write("""
                    {
                        "catalog": "test_catalog",
                        "configuration": {},
                        "libraries": []
                    }
                    """)

            found_spec = find_pipeline_spec(Path(child_dir))
            self.assertEqual(found_spec, spec_path)

    def test_register_definitions(self):
        spec = PipelineSpec(
            name="test_pipeline",
            catalog=None,
            database=None,
            storage="storage_path",
            configuration={},
            libraries=[LibrariesGlob(include="subdir1/**")],
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            outer_dir = Path(temp_dir)
            subdir1 = outer_dir / "subdir1"
            subdir1.mkdir()
            subdir2 = outer_dir / "subdir2"
            subdir2.mkdir()
            with (subdir1 / "libraries.py").open("w") as f:
                f.write(
                    textwrap.dedent("""
                        from pyspark import pipelines as dp
                        @dp.materialized_view
                        def mv1():
                            raise NotImplementedError()
                    """)
                )

            with (subdir2 / "libraries.py").open("w") as f:
                f.write(
                    textwrap.dedent("""
                        from pyspark import pipelines as dp
                        def mv2():
                            raise NotImplementedError()
                    """)
                )

            registry = LocalGraphElementRegistry()
            register_definitions(
                outer_dir / "spark-pipeline.yaml", registry, spec, self.spark, "test_graph_id"
            )
            self.assertEqual(len(registry.outputs), 1)
            self.assertEqual(registry.outputs[0].name, "mv1")

    def test_register_definitions_file_raises_error(self):
        """Errors raised while executing definitions code should make it to the outer context."""
        spec = PipelineSpec(
            name="test_pipeline",
            storage="storage_path",
            catalog=None,
            database=None,
            configuration={},
            libraries=[LibrariesGlob(include="./**")],
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            outer_dir = Path(temp_dir)
            with (outer_dir / "definitions.py").open("w") as f:
                f.write("raise RuntimeError('This is a test exception')")

            registry = LocalGraphElementRegistry()
            with self.assertRaises(RuntimeError) as context:
                register_definitions(
                    outer_dir / "spark-pipeline.yml", registry, spec, self.spark, "test_graph_id"
                )
            self.assertIn("This is a test exception", str(context.exception))

    def test_register_definitions_unsupported_file_extension_matches_glob(self):
        spec = PipelineSpec(
            name="test_pipeline",
            storage="storage_path",
            catalog=None,
            database=None,
            configuration={},
            libraries=[LibrariesGlob(include="./**")],
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            outer_dir = Path(temp_dir)
            with (outer_dir / "definitions.java").open("w") as f:
                f.write("")

            registry = LocalGraphElementRegistry()
            with self.assertRaises(PySparkException) as context:
                register_definitions(outer_dir, registry, spec, self.spark, "test_graph_id")
            self.assertEqual(
                context.exception.getCondition(), "PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION"
            )

    def test_python_import_current_directory(self):
        """Tests that the Python system path is resolved relative to the dir containing the pipeline
        spec file."""
        with tempfile.TemporaryDirectory() as temp_dir:
            outer_dir = Path(temp_dir)
            inner_dir1 = outer_dir / "inner1"
            inner_dir1.mkdir()
            inner_dir2 = outer_dir / "inner2"
            inner_dir2.mkdir()

            with (inner_dir1 / "defs.py").open("w") as f:
                f.write(
                    textwrap.dedent("""
                        import sys
                        sys.path.append(".")
                        import mypackage.my_module
                        """)
                )

            inner_dir1_mypackage = inner_dir1 / "mypackage"
            inner_dir1_mypackage.mkdir()

            with (inner_dir1_mypackage / "__init__.py").open("w") as f:
                f.write("")

            with (inner_dir1_mypackage / "my_module.py").open("w") as f:
                f.write("")

            registry = LocalGraphElementRegistry()
            with change_dir(inner_dir2):
                register_definitions(
                    inner_dir1 / "spark-pipeline.yaml",
                    registry,
                    PipelineSpec(
                        name="test_pipeline",
                        storage="storage_path",
                        catalog=None,
                        database=None,
                        configuration={},
                        libraries=[LibrariesGlob(include="defs.py")],
                    ),
                    self.spark,
                    "test_graph_id",
                )

    def test_full_refresh_all_conflicts_with_full_refresh(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            # Create a minimal pipeline spec
            spec_path = Path(temp_dir) / "spark-pipeline.yaml"
            with spec_path.open("w") as f:
                f.write('{"name": "test_pipeline"}')

            # Test that providing both --full-refresh-all and --full-refresh raises an exception
            with self.assertRaises(PySparkException) as context:
                run(
                    spec_path=spec_path,
                    full_refresh=["table1", "table2"],
                    full_refresh_all=True,
                    refresh=[],
                    dry=False,
                )

            self.assertEqual(
                context.exception.getCondition(), "CONFLICTING_PIPELINE_REFRESH_OPTIONS"
            )
            self.assertEqual(
                context.exception.getMessageParameters(), {"conflicting_option": "--full-refresh"}
            )

    def test_full_refresh_all_conflicts_with_refresh(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            # Create a minimal pipeline spec
            spec_path = Path(temp_dir) / "spark-pipeline.yaml"
            with spec_path.open("w") as f:
                f.write('{"name": "test_pipeline"}')

            # Test that providing both --full-refresh-all and --refresh raises an exception
            with self.assertRaises(PySparkException) as context:
                run(
                    spec_path=spec_path,
                    full_refresh=[],
                    full_refresh_all=True,
                    refresh=["table1", "table2"],
                    dry=False,
                )

            self.assertEqual(
                context.exception.getCondition(), "CONFLICTING_PIPELINE_REFRESH_OPTIONS"
            )
            self.assertEqual(
                context.exception.getMessageParameters(),
                {"conflicting_option": "--refresh"},
            )

    def test_full_refresh_all_conflicts_with_both(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            # Create a minimal pipeline spec
            spec_path = Path(temp_dir) / "spark-pipeline.yaml"
            with spec_path.open("w") as f:
                f.write('{"name": "test_pipeline"}')

            # Test that providing --full-refresh-all with both other options raises an exception
            # (it should catch the first conflict - full_refresh)
            with self.assertRaises(PySparkException) as context:
                run(
                    spec_path=spec_path,
                    full_refresh=["table1"],
                    full_refresh_all=True,
                    refresh=["table2"],
                    dry=False,
                )

            self.assertEqual(
                context.exception.getCondition(), "CONFLICTING_PIPELINE_REFRESH_OPTIONS"
            )

    @unittest.skipIf("SPARK_HOME" not in os.environ, "SPARK_HOME is not set")
    def test_run_without_spark_connect_server_is_refused(self):
        self.check_refused_without_spark_connect_server("run")

    @unittest.skipIf("SPARK_HOME" not in os.environ, "SPARK_HOME is not set")
    def test_dry_run_without_spark_connect_server_is_refused(self):
        self.check_refused_without_spark_connect_server("dry-run")

    def check_refused_without_spark_connect_server(self, command):
        # SPARK-61826: the launcher refuses the command before the Python process starts, so the
        # project is left as it was. It refuses the command when --remote is missing, even if
        # SPARK_REMOTE is set.
        with tempfile.TemporaryDirectory() as temp_dir:
            project = Path(temp_dir)
            storage = project / "pipeline-storage"
            (project / "spark-pipeline.yml").write_text(
                textwrap.dedent(
                    f"""
                    name: refused
                    storage: file://{storage}
                    libraries:
                      - glob:
                          include: transformations/**
                    """
                )
            )
            (project / "transformations").mkdir()
            (project / "transformations" / "one_row.sql").write_text(
                "CREATE MATERIALIZED VIEW one_row AS SELECT 1 AS id"
            )
            files = sorted(project.rglob("*"))

            result = subprocess.run(
                [os.path.join(os.environ["SPARK_HOME"], "bin", "spark-pipelines"), command],
                cwd=project,
                env={
                    **os.environ,
                    "PYSPARK_PYTHON": sys.executable,
                    "SPARK_REMOTE": "sc://localhost:15002",
                },
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )

            self.assertNotEqual(result.returncode, 0, result.stdout)
            # The launcher logs the refusal; under SPARK_TESTING its JVM logs to
            # target/unit-tests.log in the current directory instead of the console.
            test_log_file = project / "target" / "unit-tests.log"
            output = result.stdout
            if test_log_file.exists():
                output += test_log_file.read_text()
            self.assertIn(
                "A pipeline run needs a Spark Connect server, and only --remote chooses it", output
            )
            self.assertIn("sbin/start-connect-server.sh", output)
            self.assertIn("--remote sc://host:port", output)
            self.assertFalse(storage.exists())
            # That log file is the one file the command leaves.
            test_log = {project / "target", test_log_file}
            written = [path for path in sorted(project.rglob("*")) if path not in test_log]
            self.assertEqual(written, files)

    def test_spec_spark_remote_is_ignored(self):
        # SPARK-61826: --remote wins over spark.remote in the spec. The spec's value is not passed
        # to the session builder, and one line says it is ignored, whatever the value is.
        with tempfile.TemporaryDirectory() as temp_dir:
            spec_path = Path(temp_dir) / "spark-pipeline.yaml"
            for spec_remote in ["local", "sc://a:15002"]:
                spec_path.write_text(
                    f'{{"name": "test_pipeline", "storage": "storage_path", '
                    f'"configuration": {{"spark.remote": "{spec_remote}"}}}}'
                )
                stderr = io.StringIO()
                # SparkSession is patched so the builder's options can be read without connecting
                # to the two servers, which do not exist.
                with (
                    patch.dict(os.environ, {"SPARK_REMOTE": "sc://b:15002"}),
                    patch("pyspark.pipelines.cli.SparkSession") as session,
                    patch("pyspark.pipelines.cli.run_in_session") as run_in_session_mock,
                    redirect_stderr(stderr),
                ):
                    run(
                        spec_path=spec_path,
                        full_refresh=[],
                        full_refresh_all=False,
                        refresh=[],
                        dry=False,
                    )
                for _, args, kwargs in session.mock_calls:
                    self.assertNotIn("spark.remote", args)
                    self.assertNotIn("spark.remote", kwargs.get("map", {}))
                run_in_session_mock.assert_called_once()
                ignored = (
                    "The pipeline spec sets spark.remote, which is ignored; the run uses the Spark "
                    "Connect server given with --remote."
                )
                self.assertEqual(stderr.getvalue().count(ignored), 1, stderr.getvalue())

    IN_MEMORY_CATALOG_MESSAGE = "spark.sql.catalogImplementation is in-memory"
    SERVER_ADVICE = "kept only while this Spark Connect server runs"

    def test_in_memory_session_catalog_gets_message_once(self):
        # SPARK-61826: the in-memory session catalog keeps tables only while the Spark Connect
        # server runs, so a run that writes to it says so once, whether the spec names the catalog
        # or not, and advises starting the server with a catalog that keeps metadata.
        spark = self.session_with(
            catalog_implementation="in-memory", current_catalog="spark_catalog"
        )
        # Spark resolves catalog names regardless of case.
        mixed_case = self.session_with(
            catalog_implementation="in-memory", current_catalog="Spark_Catalog"
        )
        cases = [
            (spark, None),
            (spark, "spark_catalog"),
            (spark, "SPARK_CATALOG"),
            (mixed_case, None),
        ]
        for session, catalog in cases:
            output = self.catalog_message(session, catalog)
            self.assertEqual(output.count(self.IN_MEMORY_CATALOG_MESSAGE), 1, output)
            self.assertIn(self.SERVER_ADVICE, output)
            self.assertIn("--conf spark.sql.catalogImplementation=hive", output)
            self.assertIn("spark.sql.catalog.<name>", output)
            self.assertIn("--conf spark.sql.defaultCatalog=<name>", output)

    def test_in_memory_session_catalog_is_read_through_the_session(self):
        # SPARK-61826: both values come from the server through the session. The suite's server
        # is started with spark.sql.catalogImplementation set to in-memory; see conf().
        self.assertEqual(self.spark.conf.get("spark.sql.catalogImplementation"), "in-memory")
        self.assertEqual(self.spark.catalog.currentCatalog(), "spark_catalog")
        output = self.catalog_message(self.spark, None)
        self.assertEqual(output.count(self.IN_MEMORY_CATALOG_MESSAGE), 1, output)
        self.assertIn(self.SERVER_ADVICE, output)

    def test_hive_session_catalog_gets_no_message(self):
        # SPARK-61826: a Hive metastore keeps the session catalog's metadata across server restarts.
        spark = self.session_with(catalog_implementation="hive", current_catalog="spark_catalog")
        self.assertEqual(self.catalog_message(spark, None), "")
        self.assertEqual(self.catalog_message(spark, "spark_catalog"), "")

    def test_connector_catalog_gets_no_message(self):
        # SPARK-61826: a connector catalog named in the spec, or current in the session, keeps its
        # own metadata, so the session catalog's setting does not matter.
        spark = self.session_with(
            catalog_implementation="in-memory", current_catalog="spark_catalog"
        )
        self.assertEqual(self.catalog_message(spark, "lakehouse"), "")
        spark = self.session_with(catalog_implementation="in-memory", current_catalog="lakehouse")
        self.assertEqual(self.catalog_message(spark, None), "")

    def session_with(self, catalog_implementation, current_catalog):
        # Stands in for a Spark Connect session so a test can choose the server's catalog settings,
        # which are static and cannot be changed on the running test server.
        spark = Mock()
        spark.conf.get.return_value = catalog_implementation
        spark.catalog.currentCatalog.return_value = current_catalog
        return spark

    def catalog_message(self, spark, catalog):
        stderr = io.StringIO()
        with redirect_stderr(stderr):
            warn_if_tables_are_not_kept(spark, catalog)
        return stderr.getvalue()

    STATIC_SETTING_MESSAGE = "cannot be applied to a running Spark Connect server"

    def test_remote_server_keeps_its_static_settings(self):
        # SPARK-61826: a server that is already running refuses a static setting from the spec. The
        # run reports that once, in its own words rather than through the session builder's generic
        # warning, applies the other settings and goes on.
        configuration = {
            "spark.remote": "sc://localhost:15002",
            "spark.sql.catalogImplementation": "hive",
            "spark.sql.warehouse.dir": "/tmp/spark warehouse",
            "spark.sql.shuffle.partitions": "7",
            "spark.sql.catalog.lakehouse": "org.example.LakehouseCatalog",
        }
        stderr = io.StringIO()
        with warnings.catch_warnings(record=True) as caught, redirect_stderr(stderr):
            warnings.simplefilter("always")
            try:
                applied = apply_configuration_to_remote_session(self.spark, configuration)
                self.assertEqual(
                    applied,
                    {
                        "spark.sql.shuffle.partitions": "7",
                        "spark.sql.catalog.lakehouse": "org.example.LakehouseCatalog",
                    },
                )
                self.assertEqual(self.spark.conf.get("spark.sql.shuffle.partitions"), "7")
                self.assertEqual(
                    self.spark.conf.get("spark.sql.catalog.lakehouse"),
                    "org.example.LakehouseCatalog",
                )
                self.assertEqual(
                    self.spark.conf.get("spark.sql.catalogImplementation"), "in-memory"
                )
            finally:
                self.spark.conf.unset("spark.sql.shuffle.partitions")
                self.spark.conf.unset("spark.sql.catalog.lakehouse")
        self.assertEqual([str(w.message) for w in caught], [])
        output = stderr.getvalue()
        self.assertEqual(output.count(self.STATIC_SETTING_MESSAGE), 1, output)
        self.assertIn("spark.sql.catalogImplementation: hive", output)
        self.assertIn("spark.sql.warehouse.dir: /tmp/spark warehouse", output)
        # One server start command lists every refused setting, each quoted for the shell.
        self.assertIn(
            "  sbin/start-connect-server.sh --conf spark.sql.catalogImplementation=hive "
            "--conf 'spark.sql.warehouse.dir=/tmp/spark warehouse'\n",
            output,
        )
        self.assertNotIn("spark.sql.shuffle.partitions", output)
        self.assertNotIn("spark.sql.catalog.lakehouse", output)

    def test_remote_server_rejects_other_settings_as_errors(self):
        # SPARK-61826: only a setting the server owns is reported and skipped; any other refusal,
        # such as a value the server does not accept, fails the run with the server's error.
        with self.assertRaises(PySparkException) as context:
            apply_configuration_to_remote_session(
                self.spark, {"spark.sql.shuffle.partitions": "not a number"}
            )
        self.assertEqual(context.exception.getCondition(), "INVALID_CONF_VALUE.TYPE_MISMATCH")

    def test_flows_run_without_the_settings_the_server_refuses(self):
        # SPARK-61826: a setting the server refuses is left out of the graph's SQL configuration,
        # which every flow sets again, so the flows run instead of failing with
        # CANNOT_MODIFY_STATIC_CONFIG.
        with tempfile.TemporaryDirectory() as temp_dir:
            project = Path(temp_dir)
            spec_path = project / "spark-pipeline.yml"
            spec_path.write_text(
                textwrap.dedent(
                    f"""
                    name: static_setting
                    storage: file://{project / "pipeline-storage"}
                    configuration:
                      spark.sql.catalogImplementation: hive
                      spark.sql.shuffle.partitions: "7"
                    libraries:
                      - glob:
                          include: transformations/**
                    """
                )
            )
            (project / "transformations").mkdir()
            (project / "transformations" / "one_row.sql").write_text(
                "CREATE MATERIALIZED VIEW static_setting_one_row AS SELECT 1 AS id"
            )
            stderr = io.StringIO()
            # run() builds its own session through the builder, so the steps of `run` after the
            # session is created are driven on the suite's session.
            try:
                with redirect_stderr(stderr):
                    run_in_session(
                        self.spark,
                        spec_path,
                        load_pipeline_spec(spec_path),
                        full_refresh=[],
                        full_refresh_all=False,
                        refresh=[],
                        dry=False,
                    )
                rows = self.spark.table("static_setting_one_row").collect()
                self.assertEqual([row.id for row in rows], [1])
            finally:
                self.spark.sql("DROP TABLE IF EXISTS static_setting_one_row")
                self.spark.conf.unset("spark.sql.shuffle.partitions")
        output = stderr.getvalue()
        self.assertEqual(output.count(self.STATIC_SETTING_MESSAGE), 1, output)
        self.assertIn("spark.sql.catalogImplementation: hive", output)

    def test_parse_table_list_single_table(self):
        """Test parsing a single table name."""
        from pyspark.pipelines.cli import parse_table_list

        result = parse_table_list("table1")
        self.assertEqual(result, ["table1"])

    def test_parse_table_list_multiple_tables(self):
        """Test parsing multiple table names."""
        from pyspark.pipelines.cli import parse_table_list

        result = parse_table_list("table1,table2,table3")
        self.assertEqual(result, ["table1", "table2", "table3"])

    def test_parse_table_list_with_spaces(self):
        """Test parsing table names with spaces."""
        from pyspark.pipelines.cli import parse_table_list

        result = parse_table_list("table1, table2 , table3")
        self.assertEqual(result, ["table1", "table2", "table3"])

    def test_valid_glob_patterns(self):
        """Test that valid glob patterns are accepted."""
        from pyspark.pipelines.cli import validate_patch_glob_pattern

        cases = {
            # Simple file paths
            "src/main.py": "src/main.py",
            "data/file.sql": "data/file.sql",
            # Folder paths ending with /** (normalized)
            "src/**": "src/**/*",
            "transformations/**": "transformations/**/*",
            "notebooks/production/**": "notebooks/production/**/*",
        }

        for pattern, expected in cases.items():
            with self.subTest(pattern=pattern):
                self.assertEqual(validate_patch_glob_pattern(pattern), expected)

    def test_invalid_glob_patterns(self):
        """Test that invalid glob patterns are rejected."""
        from pyspark.pipelines.cli import validate_patch_glob_pattern

        invalid_patterns = [
            "transformations/**/*.py",
            "src/**/utils/*.py",
            "*/main.py",
            "src/*/test/*.py",
            "**/*.py",
            "data/*/file.sql",
        ]

        for pattern in invalid_patterns:
            with self.subTest(pattern=pattern):
                with self.assertRaises(PySparkException) as context:
                    validate_patch_glob_pattern(pattern)
                self.assertEqual(
                    context.exception.getCondition(), "PIPELINE_SPEC_INVALID_GLOB_PATTERN"
                )
                self.assertEqual(
                    context.exception.getMessageParameters(), {"glob_pattern": pattern}
                )

    def test_pipeline_spec_with_invalid_glob_pattern(self):
        """Test that pipeline spec with invalid glob pattern is rejected."""
        with tempfile.NamedTemporaryFile(mode="w") as tmpfile:
            tmpfile.write("""
                {
                    "name": "test_pipeline",
                    "storage": "storage_path",
                    "libraries": [
                        {"glob": {"include": "transformations/**/*.py"}}
                    ]
                }
                """)
            tmpfile.flush()
            with self.assertRaises(PySparkException) as context:
                load_pipeline_spec(Path(tmpfile.name))
            self.assertEqual(context.exception.getCondition(), "PIPELINE_SPEC_INVALID_GLOB_PATTERN")
            self.assertEqual(
                context.exception.getMessageParameters(),
                {"glob_pattern": "transformations/**/*.py"},
            )


if __name__ == "__main__":
    from pyspark.testing import main

    main()
