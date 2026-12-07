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
import hashlib
import os
import shutil
import tempfile
import unittest
import uuid
import zipfile
import zlib

from pyspark.sql import SparkSession
from pyspark.sql.functions import assert_true, lit, udf
from pyspark.testing.connectutils import ReusedConnectTestCase, should_test_connect
from pyspark.util import is_remote_only

if should_test_connect:
    from pyspark.errors import SparkRuntimeException
    from pyspark.sql.connect.client import DefaultChannelBuilder
    from pyspark.sql.connect.client.artifact import ArtifactManager


class ArtifactViaSparkContextCheckMixin:
    """Helpers for ``SparkContext.addPyFile`` / ``addFile`` / ``addArchive`` artifact tests."""

    def check_add_pyfile_via_spark_context(self, spark_session):
        """Same semantics as ``check_add_pyfile`` via :meth:`SparkSession.sparkContext.addPyFile`."""

        with tempfile.TemporaryDirectory(prefix="check_add_pyfile_sc") as d:
            # Unique module basename so repeated adds on one Connect backend do not collide
            # on pyfiles/<name>.py (see ``ArtifactTestsMixin`` fixed-path checks).
            mod_name = f"my_pyfile_{uuid.uuid4().hex}"
            pyfile_path = os.path.join(d, f"{mod_name}.py")
            with open(pyfile_path, "w") as f:
                f.write("my_func = lambda: 10")

            @udf("int")
            def func(x):
                mod = __import__(mod_name)
                return mod.my_func()

            spark_session.sparkContext.addPyFile(pyfile_path)
            spark_session.range(1).select(assert_true(func("id") == lit(10))).show()

    def check_add_zipped_package_via_spark_context(self, spark_session):
        """Same semantics as ``check_add_zipped_package`` via ``sparkContext.addPyFile``."""

        with tempfile.TemporaryDirectory(prefix="check_add_zipped_package_sc") as d:
            # Unique top-level name so repeated addPyFile on the same SparkContext
            # (e.g. default session + newSession()) does not collide on my_zipfile.zip.
            pkg_dir = f"my_zipfile_{uuid.uuid4().hex}"
            package_path = os.path.join(d, pkg_dir)
            os.mkdir(package_path)
            pyfile_path = os.path.join(package_path, "__init__.py")
            with open(pyfile_path, "w") as f:
                _ = f.write("my_func = lambda: 5")
            shutil.make_archive(package_path, "zip", d, pkg_dir)

            @udf("long")
            def func(x):
                mod = __import__(pkg_dir)
                return mod.my_func()

            spark_session.sparkContext.addPyFile(f"{package_path}.zip")
            spark_session.range(1).select(assert_true(func("id") == lit(5))).show()

    def check_add_archive_via_spark_context(self, spark_session):
        """Same semantics as ``check_add_archive`` via :meth:`SparkSession.sparkContext.addArchive`."""

        with tempfile.TemporaryDirectory(prefix="check_add_archive_sc") as d:
            archive_dir = f"my_archive_{uuid.uuid4().hex}"
            archive_path = os.path.join(d, archive_dir)
            os.mkdir(archive_path)
            pyfile_path = os.path.join(archive_path, "my_file.txt")
            with open(pyfile_path, "w") as f:
                _ = f.write("hello world!")
            shutil.make_archive(archive_path, "zip", d, archive_dir)

            archive_fragment = f"my_files_{uuid.uuid4().hex}"
            spark_session.sparkContext.addArchive(f"{archive_path}.zip#{archive_fragment}")

            root = self.root()

            @udf("string")
            def func(x):
                with open(
                    os.path.join(root, archive_fragment, archive_dir, "my_file.txt"),
                    "r",
                ) as my_file:
                    return my_file.read().strip()

            spark_session.range(1).select(assert_true(func("id") == lit("hello world!"))).show()

    def check_add_file_via_spark_context(self, spark_session):
        """Same semantics as ``check_add_file`` via :meth:`SparkSession.sparkContext.addFile`."""

        with tempfile.TemporaryDirectory(prefix="check_add_file_sc") as d:
            fname = f"my_file_{uuid.uuid4().hex}.txt"
            file_path = os.path.join(d, fname)
            with open(file_path, "w") as f:
                f.write("Hello world!!")

            spark_session.sparkContext.addFile(file_path)

            root = self.root()

            @udf("string")
            def func(x):
                with open(os.path.join(root, fname), "r") as my_file:
                    return my_file.read().strip()

            spark_session.range(1).select(assert_true(func("id") == lit("Hello world!!"))).show()


class ArtifactTestsMixin(ArtifactViaSparkContextCheckMixin):
    def check_add_pyfile(self, spark_session):
        with tempfile.TemporaryDirectory(prefix="check_add_pyfile") as d:
            pyfile_path = os.path.join(d, "my_pyfile.py")
            with open(pyfile_path, "w") as f:
                f.write("my_func = lambda: 10")

            @udf("int")
            def func(x):
                import my_pyfile

                return my_pyfile.my_func()

            spark_session.addArtifacts(pyfile_path, pyfile=True)
            spark_session.range(1).select(assert_true(func("id") == lit(10))).show()

    def test_add_pyfile(self):
        self.check_add_pyfile(self.spark)

        # Test multi sessions. Should be able to add the same
        # file from different session.
        self.check_add_pyfile(
            SparkSession.builder.remote(
                f"sc://localhost:{DefaultChannelBuilder.default_port()}"
            ).create()
        )

    def test_artifacts_cannot_be_overwritten(self):
        with tempfile.TemporaryDirectory(prefix="test_artifacts_cannot_be_overwritten") as d:
            pyfile_path = os.path.join(d, "my_pyfile.py")
            with open(pyfile_path, "w+") as f:
                f.write("my_func = lambda: 10")

            self.spark.addArtifacts(pyfile_path, pyfile=True)

            # Writing the same file twice is fine, and should not throw.
            self.spark.addArtifacts(pyfile_path, pyfile=True)

            with open(pyfile_path, "w+") as f:
                f.write("my_func = lambda: 11")

            with self.assertRaises(SparkRuntimeException) as pe:
                self.spark.addArtifacts(pyfile_path, pyfile=True)

            self.check_error(
                exception=pe.exception,
                errorClass="ARTIFACT_ALREADY_EXISTS",
                messageParameters={"normalizedRemoteRelativePath": "pyfiles/my_pyfile.py"},
            )

    def check_add_zipped_package(self, spark_session):
        with tempfile.TemporaryDirectory(prefix="check_add_zipped_package") as d:
            package_path = os.path.join(d, "my_zipfile")
            os.mkdir(package_path)
            pyfile_path = os.path.join(package_path, "__init__.py")
            with open(pyfile_path, "w") as f:
                _ = f.write("my_func = lambda: 5")
            shutil.make_archive(package_path, "zip", d, "my_zipfile")

            @udf("long")
            def func(x):
                import my_zipfile

                return my_zipfile.my_func()

            spark_session.addArtifacts(f"{package_path}.zip", pyfile=True)
            spark_session.range(1).select(assert_true(func("id") == lit(5))).show()

    def test_add_zipped_package(self):
        self.check_add_zipped_package(self.spark)

        # Test multi sessions. Should be able to add the same
        # file from different session.
        self.check_add_zipped_package(
            SparkSession.builder.remote(
                f"sc://localhost:{DefaultChannelBuilder.default_port()}"
            ).create()
        )

    def check_add_archive(self, spark_session):
        with tempfile.TemporaryDirectory(prefix="check_add_archive") as d:
            archive_path = os.path.join(d, "my_archive")
            os.mkdir(archive_path)
            pyfile_path = os.path.join(archive_path, "my_file.txt")
            with open(pyfile_path, "w") as f:
                _ = f.write("hello world!")
            shutil.make_archive(archive_path, "zip", d, "my_archive")

            # Should addArtifact first to make sure state is set,
            # and 'root' can be found properly.
            spark_session.addArtifacts(f"{archive_path}.zip#my_files", archive=True)

            root = self.root()

            @udf("string")
            def func(x):
                with open(
                    os.path.join(root, "my_files", "my_archive", "my_file.txt"),
                    "r",
                ) as my_file:
                    return my_file.read().strip()

            spark_session.range(1).select(assert_true(func("id") == lit("hello world!"))).show()

    def test_add_archive(self):
        self.check_add_archive(self.spark)

        # Test multi sessions. Should be able to add the same
        # file from different session.
        self.check_add_archive(
            SparkSession.builder.remote(
                f"sc://localhost:{DefaultChannelBuilder.default_port()}"
            ).create()
        )

    def check_add_file(self, spark_session):
        with tempfile.TemporaryDirectory(prefix="check_add_file") as d:
            file_path = os.path.join(d, "my_file.txt")
            with open(file_path, "w") as f:
                f.write("Hello world!!")

            # Should addArtifact first to make sure state is set,
            # and 'root' can be found properly.
            spark_session.addArtifacts(file_path, file=True)

            root = self.root()

            @udf("string")
            def func(x):
                with open(os.path.join(root, "my_file.txt"), "r") as my_file:
                    return my_file.read().strip()

            spark_session.range(1).select(assert_true(func("id") == lit("Hello world!!"))).show()

    def test_add_file(self):
        self.check_add_file(self.spark)

        # Test multi sessions. Should be able to add the same
        # file from different session.
        self.check_add_file(
            SparkSession.builder.remote(
                f"sc://localhost:{DefaultChannelBuilder.default_port()}"
            ).create()
        )

    def check_list_files_and_archives(self, spark_session):
        with tempfile.TemporaryDirectory(prefix="check_list_files_and_archives") as d:
            file_path = os.path.join(d, "my_listed_file.txt")
            with open(file_path, "w") as f:
                f.write("listed")
            pyfile_path = os.path.join(d, "my_listed_pyfile.py")
            with open(pyfile_path, "w") as f:
                f.write("my_func = lambda: 1")
            archive_dir = os.path.join(d, "my_listed_archive")
            os.mkdir(archive_dir)
            with open(os.path.join(archive_dir, "my_file.txt"), "w") as f:
                f.write("listed")
            archive_path = shutil.make_archive(archive_dir, "zip", d, "my_listed_archive")

            spark_session.addArtifacts(file_path, file=True)
            spark_session.addArtifacts(pyfile_path, pyfile=True)
            spark_session.addArtifacts(f"{archive_path}#my_listed_files", archive=True)
            # Adding a file again does not list it twice.
            spark_session.addArtifacts(file_path, file=True)

            files = spark_session.listFiles()
            archives = spark_session.listArchives()
            # Python files are files, and archives are not.
            self.assertEqual(
                sorted(os.path.basename(p) for p in files if "my_listed_" in p),
                ["my_listed_file.txt", "my_listed_pyfile.py"],
            )
            listed_archives = [p for p in archives if "my_listed_" in p]
            self.assertEqual(len(listed_archives), 1)
            # The fragment that names the directory of the unpacked archive is kept.
            self.assertTrue(
                listed_archives[0].endswith("/my_listed_archive.zip#my_listed_files"),
                listed_archives[0],
            )

    def test_list_files_and_archives(self):
        self.check_list_files_and_archives(self.spark)

        # A session does not list the files and archives of the other sessions, and can add the
        # same ones.
        other_session = SparkSession.builder.remote(
            f"sc://localhost:{DefaultChannelBuilder.default_port()}"
        ).create()
        self.assertFalse(any("my_listed_" in p for p in other_session.listFiles()))
        self.assertFalse(any("my_listed_" in p for p in other_session.listArchives()))
        # With the legacy flag, as before Spark 4.5, it lists those of every session.
        other_session.conf.set("spark.sql.legacy.listAllSessionsResources", "true")
        try:
            self.assertTrue(any("my_listed_file" in p for p in other_session.listFiles()))
            self.assertTrue(any("my_listed_archive" in p for p in other_session.listArchives()))
        finally:
            other_session.conf.unset("spark.sql.legacy.listAllSessionsResources")
        self.check_list_files_and_archives(other_session)

    def test_list_files_and_archives_added_with_sql(self):
        spark_session = SparkSession.builder.remote(
            f"sc://localhost:{DefaultChannelBuilder.default_port()}"
        ).create()
        with tempfile.TemporaryDirectory(prefix="test_list_files_added_with_sql") as d:
            file_path = os.path.join(d, "my_sql_file.txt")
            with open(file_path, "w") as f:
                f.write("listed")
            archive_dir = os.path.join(d, "my_sql_archive")
            os.mkdir(archive_dir)
            with open(os.path.join(archive_dir, "my_file.txt"), "w") as f:
                f.write("listed")
            archive_path = shutil.make_archive(archive_dir, "zip", d, "my_sql_archive")

            spark_session.sql(f"ADD FILE '{file_path}'")
            spark_session.sql(f"ADD ARCHIVE '{archive_path}'")

            self.assertEqual(
                [os.path.basename(p) for p in spark_session.listFiles() if "my_sql_" in p],
                ["my_sql_file.txt"],
            )
            self.assertEqual(
                [os.path.basename(p) for p in spark_session.listArchives() if "my_sql_" in p],
                ["my_sql_archive.zip"],
            )
            self.assertFalse(any("my_sql_" in p for p in self.spark.listFiles()))
            self.assertFalse(any("my_sql_" in p for p in self.spark.listArchives()))


# A server that the tests do not start, as with a remote-only client, lacks these files.
requires_global_py_files = unittest.skipIf(
    is_remote_only(), "Requires a server started with the test's spark.submit.pyFiles"
)


class GlobalPyFilesSetupMixin:
    """
    Starts the application with Python files (spark.submit.pyFiles, as with --py-files).
    """

    @classmethod
    def with_global_py_files(cls, conf):
        cls.global_py_files_dir = tempfile.mkdtemp(prefix="global_py_files")
        paths = []
        for name, value in [
            ("global_py_files_module.py", "global module"),
            ("global_py_files_clash.py", "global clash"),
        ]:
            path = os.path.join(cls.global_py_files_dir, name)
            with open(path, "w") as f:
                f.write(f"value = {value!r}")
            paths.append(path)
        package = os.path.join(cls.global_py_files_dir, "global_py_files_pkg.zip")
        with zipfile.ZipFile(package, "w") as zf:
            zf.writestr("global_py_files_pkg/__init__.py", "value = 'global package'")
        paths.append(package)
        # As spark-submit does with --py-files outside YARN.
        return conf.set("spark.files", ",".join(paths)).set("spark.submit.pyFiles", ",".join(paths))

    @classmethod
    def tearDownClass(cls):
        try:
            super().tearDownClass()
        finally:
            try:
                cls.clear_global_py_files_properties()
            finally:
                shutil.rmtree(cls.global_py_files_dir, ignore_errors=True)

    @classmethod
    def clear_global_py_files_properties(cls):
        # If this class started the JVM, spark-submit made its conf system properties of the
        # JVM, which the later Spark contexts in it would read. spark-submit rewrites the
        # values, so match them by this class's directory.
        if is_remote_only():
            return
        from pyspark.core.context import SparkContext

        if SparkContext._jvm is None:
            return
        system = SparkContext._jvm.java.lang.System
        for key in ["spark.files", "spark.submit.pyFiles"]:
            value = system.getProperty(key)
            if value is not None and cls.global_py_files_dir in value:
                system.clearProperty(key)

    @staticmethod
    def global_py_files_udf():
        @udf("string")
        def func(x):
            import global_py_files_clash
            import global_py_files_module

            return f"{global_py_files_module.value}, {global_py_files_clash.value}"

        return func


class GlobalPyFilesTestsMixin(GlobalPyFilesSetupMixin):
    """
    The Python files that the application was started with stay importable in Python UDFs.
    """

    @requires_global_py_files
    def test_global_py_files_batch_udf(self):
        func = self.global_py_files_udf()
        rows = self.spark.range(1).select(func("id")).collect()
        self.assertEqual([r[0] for r in rows], ["global module, global clash"])

    @requires_global_py_files
    def test_global_py_files_batch_udf_package(self):
        # A package is imported from its archive, also on executors in their own JVMs.
        @udf("string")
        def func(x):
            import global_py_files_pkg

            return global_py_files_pkg.value

        rows = self.spark.range(1).select(func("id")).collect()
        self.assertEqual([r[0] for r in rows], ["global package"])

    @requires_global_py_files
    def test_global_py_files_streaming_udf(self):
        func = self.global_py_files_udf()
        with tempfile.TemporaryDirectory(prefix="test_global_py_files_streaming_udf") as d:
            with open(os.path.join(d, "input.json"), "w") as f:
                f.write('{"id": 0}\n')
            query_name = f"global_py_files_{uuid.uuid4().hex}"
            q = (
                self.spark.readStream.schema("id BIGINT")
                .json(d)
                .select(func("id"))
                .writeStream.format("memory")
                .queryName(query_name)
                .trigger(availableNow=True)
                .start()
            )
            try:
                q.awaitTermination()
            finally:
                q.stop()
            rows = self.spark.table(query_name).collect()
            self.assertEqual([r[0] for r in rows], ["global module, global clash"])


class GlobalPyFilesPrecedenceTestsMixin:
    """With artifact isolation, the Python files of the session come first."""

    @requires_global_py_files
    def test_global_py_files_session_precedence(self):
        session = SparkSession.builder.remote(
            f"sc://localhost:{DefaultChannelBuilder.default_port()}"
        ).create()
        with tempfile.TemporaryDirectory(prefix="test_global_py_files_precedence") as d:
            path = os.path.join(d, "global_py_files_clash.py")
            with open(path, "w") as f:
                f.write("value = 'session clash'")
            session.addArtifacts(path, pyfile=True)
            func = self.global_py_files_udf()
            rows = session.range(1).select(func("id")).collect()
            self.assertEqual([r[0] for r in rows], ["global module, session clash"])

    @requires_global_py_files
    def test_global_py_files_session_archive_precedence(self):
        # A session's archive is added in front of the application's files.
        session = SparkSession.builder.remote(
            f"sc://localhost:{DefaultChannelBuilder.default_port()}"
        ).create()
        with tempfile.TemporaryDirectory(prefix="test_global_py_files_archive_precedence") as d:
            path = os.path.join(d, "session_clash.zip")
            with zipfile.ZipFile(path, "w") as zf:
                zf.writestr("global_py_files_clash.py", "value = 'session zip clash'")
            session.addArtifacts(path, pyfile=True)
            func = self.global_py_files_udf()
            rows = session.range(1).select(func("id")).collect()
            self.assertEqual([r[0] for r in rows], ["global module, session zip clash"])


@unittest.skipIf(is_remote_only(), "Requires JVM access")
class GlobalPyFilesTests(
    GlobalPyFilesTestsMixin, GlobalPyFilesPrecedenceTestsMixin, ReusedConnectTestCase
):
    @classmethod
    def conf(cls):
        return cls.with_global_py_files(super().conf())


@unittest.skipIf(is_remote_only(), "Requires JVM access")
class ArtifactTests(ArtifactTestsMixin, ReusedConnectTestCase):
    @classmethod
    def root(cls):
        from pyspark.core.files import SparkFiles

        # In local mode, the file location is the same as Driver
        # The executors are running in a thread.
        jvm = SparkSession._instantiatedSession._jvm
        current_uuid = (
            getattr(
                getattr(
                    jvm.org.apache.spark,  # type: ignore[union-attr]
                    "JobArtifactSet$",
                ),
                "MODULE$",
            )
            .lastSeenState()
            .get()
            .uuid()
        )
        return os.path.join(SparkFiles.getRootDirectory(), current_uuid)

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.artifact_manager: ArtifactManager = cls.spark._client._artifact_manager
        cls.artifact_file_path = tempfile.mkdtemp(prefix="artifact_tests_")

        # Generate test artifacts as ZIP files with .jar extension.
        # These are not valid JAR files (no MANIFEST.MF), but the tests only verify
        # byte-level transfer protocol (chunking, CRC), so the .jar extension alone
        # is sufficient to trigger the correct artifact routing (jars/ prefix).

        # Generate smallJar.jar
        small_jar_path = os.path.join(cls.artifact_file_path, "smallJar.jar")
        with zipfile.ZipFile(small_jar_path, "w") as zf:
            zf.writestr("dummy.txt", "hello")

        # Generate largeJar.jar (>32KB for multi-chunk tests)
        large_jar_path = os.path.join(cls.artifact_file_path, "largeJar.jar")
        with zipfile.ZipFile(large_jar_path, "w", zipfile.ZIP_STORED) as zf:
            for i in range(50):
                zf.writestr(f"entry_{i}.txt", f"data_{i}" * 1000)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.artifact_file_path, ignore_errors=True)
        super().tearDownClass()

    @staticmethod
    def _compute_crc(data):
        """Compute per-chunk CRC32 values matching Java's CRC32."""
        chunk_size = ArtifactManager.CHUNK_SIZE
        crcs = []
        for i in range(0, len(data), chunk_size):
            crcs.append(zlib.crc32(data[i : i + chunk_size]) & 0xFFFFFFFF)
        return crcs

    @classmethod
    def conf(cls):
        conf = super().conf()
        conf.set("spark.sql.artifact.copyFromLocalToFs.allowDestLocal", "true")
        return conf

    def test_basic_requests(self):
        file_name = "smallJar"
        small_jar_path = os.path.join(self.artifact_file_path, f"{file_name}.jar")
        response = self.artifact_manager._retrieve_responses(
            self.artifact_manager._create_requests(
                small_jar_path, pyfile=False, archive=False, file=False
            )
        )
        self.assertTrue(response.artifacts[0].name.endswith(f"{file_name}.jar"))

    def test_single_chunk_artifact(self):
        file_name = "smallJar"
        small_jar_path = os.path.join(self.artifact_file_path, f"{file_name}.jar")

        requests = list(
            self.artifact_manager._create_requests(
                small_jar_path, pyfile=False, archive=False, file=False
            )
        )
        self.assertEqual(len(requests), 1)

        request = requests[0]
        self.assertIsNotNone(request.batch)

        batch = request.batch
        self.assertEqual(len(batch.artifacts), 1)

        single_artifact = batch.artifacts[0]
        self.assertTrue(single_artifact.name.endswith(".jar"))

        self.assertEqual(os.path.join("jars", f"{file_name}.jar"), single_artifact.name)
        with open(small_jar_path, "rb") as f:
            data = f.read()
            expected_crc = self._compute_crc(data)[0]
            self.assertEqual(single_artifact.data.crc, expected_crc)
            self.assertEqual(single_artifact.data.data, data)

    def test_chunked_artifacts(self):
        file_name = "largeJar"
        large_jar_path = os.path.join(self.artifact_file_path, f"{file_name}.jar")

        requests = list(
            self.artifact_manager._create_requests(
                large_jar_path, pyfile=False, archive=False, file=False
            )
        )
        large_jar_size = os.path.getsize(large_jar_path)
        expected_chunks = int(
            (large_jar_size + (ArtifactManager.CHUNK_SIZE - 1)) / ArtifactManager.CHUNK_SIZE
        )
        self.assertEqual(len(requests), expected_chunks)
        request = requests[0]
        self.assertIsNotNone(request.begin_chunk)
        begin_chunk = request.begin_chunk
        self.assertEqual(begin_chunk.name, os.path.join("jars", f"{file_name}.jar"))
        self.assertEqual(begin_chunk.total_bytes, large_jar_size)
        self.assertEqual(begin_chunk.num_chunks, expected_chunks)
        other_requests = requests[1:]
        data_chunks = [begin_chunk.initial_chunk] + [req.chunk for req in other_requests]

        with open(large_jar_path, "rb") as f:
            data = f.read()
            expected_cscs = self._compute_crc(data)
            cscs = [chunk.crc for chunk in data_chunks]
            self.assertEqual(cscs, expected_cscs)

            binaries = [chunk.data for chunk in data_chunks]
            expected_binaries = [
                data[i : i + ArtifactManager.CHUNK_SIZE]
                for i in range(0, len(data), ArtifactManager.CHUNK_SIZE)
            ]
            self.assertEqual(binaries, expected_binaries)

    def test_batched_artifacts(self):
        file_name = "smallJar"
        small_jar_path = os.path.join(self.artifact_file_path, f"{file_name}.jar")

        requests = list(
            self.artifact_manager._create_requests(
                small_jar_path, small_jar_path, pyfile=False, archive=False, file=False
            )
        )
        # Single request containing 2 artifacts.
        self.assertEqual(len(requests), 1)

        request = requests[0]
        self.assertIsNotNone(request.batch)

        batch = request.batch
        self.assertEqual(len(batch.artifacts), 2)

        artifact1 = batch.artifacts[0]
        self.assertTrue(artifact1.name.endswith(".jar"))
        artifact2 = batch.artifacts[1]
        self.assertTrue(artifact2.name.endswith(".jar"))

        self.assertEqual(os.path.join("jars", f"{file_name}.jar"), artifact1.name)
        with open(small_jar_path, "rb") as f:
            data = f.read()
            crc = self._compute_crc(data)[0]
            self.assertEqual(artifact1.data.crc, crc)
            self.assertEqual(artifact1.data.data, data)
            self.assertEqual(artifact2.data.crc, crc)
            self.assertEqual(artifact2.data.data, data)

    def test_single_chunked_and_chunked_artifact(self):
        file_name1 = "smallJar"
        file_name2 = "largeJar"
        small_jar_path = os.path.join(self.artifact_file_path, f"{file_name1}.jar")
        large_jar_path = os.path.join(self.artifact_file_path, f"{file_name2}.jar")
        large_jar_size = os.path.getsize(large_jar_path)
        expected_chunks = int(
            (large_jar_size + (ArtifactManager.CHUNK_SIZE - 1)) / ArtifactManager.CHUNK_SIZE
        )

        requests = list(
            self.artifact_manager._create_requests(
                small_jar_path,
                large_jar_path,
                small_jar_path,
                small_jar_path,
                pyfile=False,
                archive=False,
                file=False,
            )
        )
        # 1st request: batch with smallJar.jar
        # Next expected_chunks requests: chunked transfer of largeJar.jar
        # Last request: batch with two smallJar.jar
        self.assertEqual(len(requests), 1 + expected_chunks + 1)

        first_req_batch = requests[0].batch.artifacts
        self.assertEqual(len(first_req_batch), 1)
        self.assertEqual(first_req_batch[0].name, os.path.join("jars", f"{file_name1}.jar"))
        with open(small_jar_path, "rb") as f:
            small_data = f.read()
            small_crc = self._compute_crc(small_data)[0]
            self.assertEqual(first_req_batch[0].data.crc, small_crc)
            self.assertEqual(first_req_batch[0].data.data, small_data)

        second_req_batch = requests[1]
        self.assertIsNotNone(second_req_batch.begin_chunk)
        begin_chunk = second_req_batch.begin_chunk
        self.assertEqual(begin_chunk.name, os.path.join("jars", f"{file_name2}.jar"))
        self.assertEqual(begin_chunk.total_bytes, large_jar_size)
        self.assertEqual(begin_chunk.num_chunks, expected_chunks)
        other_requests = requests[2:-1]
        data_chunks = [begin_chunk.initial_chunk] + [req.chunk for req in other_requests]

        with open(large_jar_path, "rb") as f:
            large_data = f.read()
            expected_cscs = self._compute_crc(large_data)
            cscs = [chunk.crc for chunk in data_chunks]
            self.assertEqual(cscs, expected_cscs)

            binaries = [chunk.data for chunk in data_chunks]
            expected_binaries = [
                large_data[i : i + ArtifactManager.CHUNK_SIZE]
                for i in range(0, len(large_data), ArtifactManager.CHUNK_SIZE)
            ]
            self.assertEqual(binaries, expected_binaries)

        last_request = requests[-1]
        self.assertIsNotNone(last_request.batch)

        batch = last_request.batch
        self.assertEqual(len(batch.artifacts), 2)

        artifact1 = batch.artifacts[0]
        self.assertTrue(artifact1.name.endswith(".jar"))
        artifact2 = batch.artifacts[1]
        self.assertTrue(artifact2.name.endswith(".jar"))

        self.assertEqual(os.path.join("jars", f"{file_name1}.jar"), artifact1.name)
        self.assertEqual(artifact1.data.crc, small_crc)
        self.assertEqual(artifact1.data.data, small_data)
        self.assertEqual(artifact2.data.crc, small_crc)
        self.assertEqual(artifact2.data.data, small_data)

    def test_copy_from_local_to_fs(self):
        with tempfile.TemporaryDirectory(prefix="test_copy_from_local_to_fs1") as d:
            with tempfile.TemporaryDirectory(prefix="test_copy_from_local_to_fs2") as d2:
                file_path = os.path.join(d, "file1")
                dest_path = os.path.join(d2, "file1_dest")
                file_content = "test_copy_from_local_to_FS"

                with open(file_path, "w") as f:
                    f.write(file_content)

                self.spark.copyFromLocalToFs(file_path, dest_path)

                with open(dest_path, "r") as f:
                    self.assertEqual(f.read(), file_content)

    def test_cache_artifact(self):
        s = "Hello, World!"
        blob = bytearray(s, "utf-8")
        expected_hash = hashlib.sha256(blob).hexdigest()
        self.assertEqual(self.artifact_manager.is_cached_artifact(expected_hash), False)
        actualHash = self.artifact_manager.cache_artifact(blob)
        self.assertEqual(actualHash, expected_hash)
        self.assertEqual(self.artifact_manager.is_cached_artifact(expected_hash), True)

    def test_native_data_source_package(self):
        with tempfile.TemporaryDirectory(prefix="test_native_data_source_package") as d:
            package_path = os.path.join(d, "my_source.sparkpkg")
            with open(package_path, "wb") as f:
                f.write(b"package")
            requests = list(
                self.artifact_manager._create_requests(
                    package_path, pyfile=False, archive=False, file=False
                )
            )
            self.assertEqual(len(requests), 1)
            artifacts = requests[0].batch.artifacts
            self.assertEqual(len(artifacts), 1)
            self.assertEqual(artifacts[0].name, os.path.join("files", "my_source.sparkpkg"))

    def test_add_not_existing_artifact(self):
        with tempfile.TemporaryDirectory(prefix="test_add_not_existing_artifact") as d:
            with self.assertRaises(FileNotFoundError):
                self.artifact_manager.add_artifacts(
                    os.path.join(d, "not_existing"), file=True, pyfile=False, archive=False
                )


if __name__ == "__main__":
    from pyspark.testing import main

    main()
