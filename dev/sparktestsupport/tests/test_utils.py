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
import unittest
from argparse import ArgumentTypeError
from unittest import mock

from sparktestsupport import modules
from sparktestsupport.utils import (
    determine_dangling_python_tests,
    determine_modules_for_files,
    determine_modules_to_test,
    determine_shell_script_test_goals,
    identify_changed_files_from_git_commits,
    parse_test_modules,
    parse_test_shard,
)


class DetermineModulesForFilesTests(unittest.TestCase):
    def test_lint_workflows_module_selection(self):
        cases = {
            ".github/workflows/stale.yml": {modules.lint_workflows},
            ".github/workflows/build_and_test.yml": {modules.build, modules.lint_workflows},
            ".github/workflows/build_main.yml": {modules.build, modules.lint_workflows},
            ".github/actions/setup-build-env/action.yml": {modules.build, modules.lint_workflows},
            "dev/lint-workflows": {modules.lint_workflows},
            ".github/workflows/images/workflow-enable-button.png": set(),
        }
        with mock.patch.dict(os.environ, {}, clear=True):
            for filename, expected in cases.items():
                with self.subTest(filename=filename):
                    self.assertEqual(determine_modules_for_files([filename]), expected)

    def test_lint_js_module_selection(self):
        cases = {
            "docs/js/main.js": {modules.docs, modules.lint_js},
            "dev/lint-js": {modules.lint_js},
            "dev/spark-test-image/lint/Dockerfile": {
                modules.lint_js,
                modules.lint_python,
                modules.lint_r,
                modules.lint_java,
                modules.lint_workflows,
                modules.lint_agent_docs,
            },
            "ui-test/tests/utils.test.js": {modules.lint_js, modules.ui_test},
            "ui-test/tests/__snapshots__/utils.test.js.snap": {modules.ui_test},
        }
        for filename, expected in cases.items():
            with self.subTest(filename=filename):
                self.assertEqual(determine_modules_for_files([filename]), expected)
        self.assertNotIn(
            modules.lint_js,
            determine_modules_for_files(["python/docs/source/_static/copybutton.js"]),
        )

    def test_lint_r_module_selection(self):
        self.assertIn(
            modules.ShellScriptTestGoal("dev/lint-r"),
            determine_shell_script_test_goals([modules.root], modules.TestStage.PRE_BUILD),
        )
        cases = {
            "R/pkg/R/DataFrame.R": {modules.sparkr, modules.lint_r},
            "R/pkg/.lintr": {modules.sparkr, modules.lint_r},
            "dev/lint-r": {modules.lint_r},
            "dev/lint-r.R": {modules.lint_r},
            "examples/src/main/r/dataframe.R": {modules.examples},
        }
        for filename, expected in cases.items():
            with self.subTest(filename=filename):
                self.assertEqual(determine_modules_for_files([filename]), expected)

    def test_lint_python_module_selection(self):
        self.assertIn(
            modules.ShellScriptTestGoal("dev/lint-python"),
            determine_shell_script_test_goals([modules.root], modules.TestStage.PRE_BUILD),
        )
        cases = {
            "python/pyspark/core/context.py": {
                modules.lint_python,
                modules.pyspark_core,
                modules.pyspark_periodic,
            },
            "python/pyspark/_typing.pyi": {
                modules.lint_python,
                modules.pyspark_core,
                modules.pyspark_periodic,
            },
            "python/pyspark/tests/typing/test_core.yml": {
                modules.lint_python,
                modules.pyspark_core,
                modules.pyspark_periodic,
            },
            "pyproject.toml": {modules.lint_python, modules.pyspark_base},
            "python/mypy.ini": {
                modules.lint_python,
                modules.pyspark_core,
                modules.pyspark_periodic,
            },
            "dev/lint-python": {modules.lint_python},
            "dev/check_pyspark_custom_errors.py": {modules.lint_python},
            # Ignored Python files still select lint-python via match_ignored_files=True,
            # while non-Python files in the same ignored directories select nothing.
            "dev/merge_spark_pr.py": {modules.lint_python},
            "dev/create-release/releaseutils.py": {modules.lint_python},
            "dev/create-release/contributors.txt": set(),
            # Test infrastructure Python files select build (which escalates to root).
            "dev/run-tests.py": {modules.build, modules.lint_python},
            "dev/is-changed.py": {modules.build, modules.lint_python},
            "dev/sparktestsupport/modules.py": {modules.build, modules.lint_python},
            # These unit tests run in every `precondition` job, so they stay ignored and
            # select only lint-python (non-Python fixtures select nothing).
            "dev/sparktestsupport/tests/test_modules.py": {modules.lint_python},
            "dev/sparktestsupport/tests/fixture.txt": set(),
            # Python files without an owning module keep selecting root.
            "dev/pip-sanity-check.py": {modules.lint_python, modules.root},
            "sql/gen-sql-api-docs.py": {modules.lint_python, modules.root},
            "sql/gen-sql-config-docs.py": {modules.lint_python, modules.root},
            "sql/gen-sql-functions-docs.py": {modules.lint_python, modules.root},
        }
        for filename, expected in cases.items():
            with self.subTest(filename=filename):
                self.assertEqual(determine_modules_for_files([filename]), expected)

        scala_changed = determine_modules_for_files(
            ["sql/core/src/main/scala/org/apache/spark/sql/classic/Dataset.scala"]
        )
        scala_to_test = determine_modules_to_test(scala_changed)
        self.assertNotIn(modules.lint_python, scala_changed)
        self.assertNotIn(modules.lint_python, scala_to_test)
        self.assertNotIn(modules.root, scala_to_test)

    def test_lint_java_module_selection(self):
        cases = {
            "core/src/main/java/org/apache/spark/JobExecutionStatus.java": {
                modules.core,
                modules.lint_java,
            },
            "common/tags/src/main/scala/org/apache/spark/annotation/package-info.java": {
                modules.tags,
                modules.lint_java,
            },
            "core/src/main/scala/org/apache/spark/SparkContext.scala": {
                modules.core,
                modules.ui_test,
            },
            "sql/core/src/test/resources/log4j2.properties": {modules.sql, modules.lint_java},
            "project/build.properties": {modules.build, modules.lint_java},
            "dev/checkstyle.xml": {modules.lint_java},
            "dev/lint-java": {modules.lint_java},
            "pom.xml": {modules.build, modules.lint_java},
        }
        for filename, expected in cases.items():
            with self.subTest(filename=filename):
                self.assertEqual(determine_modules_for_files([filename]), expected)

    def test_lint_agent_docs_module_selection(self):
        self.assertIn(
            modules.ShellScriptTestGoal("dev/lint-agent-docs"),
            determine_shell_script_test_goals([modules.root], modules.TestStage.PRE_BUILD),
        )
        cases = {
            # Agent docs and the lint select only this module. A nested doc does not also select
            # the module that owns its directory.
            "AGENTS.md": {modules.lint_agent_docs},
            "python/pyspark/ml/connect/CLAUDE.md": {modules.lint_agent_docs},
            "sql/core/.agents/x.md": {modules.lint_agent_docs},
            "dev/lint-agent-docs": {modules.lint_agent_docs},
            "dev/lint/agent_docs/agent_docs_lint.py": {
                modules.lint_agent_docs,
                modules.lint_python,
            },
            # Similar non-agent-doc paths do not select this module.
            "docs/NOT_AGENTS.md": {modules.docs},
            "sql/core/.agents/skills/foo/SKILL.md": {modules.sql},
            # Other ignored files still select nothing, even inside a module's directory.
            "sql/core/README.md": set(),
        }
        for filename, expected in cases.items():
            with self.subTest(filename=filename):
                self.assertEqual(determine_modules_for_files([filename]), expected)

    def test_ui_test_module_selection(self):
        cases = {
            "ui-test/package.json": {modules.ui_test},
            "core/src/main/resources/org/apache/spark/ui/static/utils.js": {
                modules.core,
                modules.lint_js,
                modules.ui_test,
            },
            "project/SparkBuild.scala": {modules.build, modules.ui_test},
            "docs/css/custom.css": {modules.docs, modules.ui_test},
            # csp-compliance.test.js scans every Scala file outside `src/test/`.
            "core/src/main/scala/org/apache/spark/ui/UIUtils.scala": {
                modules.core,
                modules.ui_test,
            },
            "sql/core/src/main/scala/org/apache/spark/sql/execution/ui/ExecutionPage.scala": {
                modules.sql,
                modules.ui_test,
            },
            "mysrc/test/A.scala": {modules.ui_test},
            "src/testing/A.scala": {modules.ui_test},
        }
        for filename, expected in cases.items():
            with self.subTest(filename=filename):
                self.assertEqual(determine_modules_for_files([filename]), expected)
        for filename in (
            "python/pyspark/sql/dataframe.py",
            # csp-compliance.test.js does not scan Scala files under `src/test/`.
            "sql/core/src/test/scala/org/apache/spark/sql/SQLQuerySuite.scala",
            "src/test/A.scala",
        ):
            with self.subTest(filename=filename):
                self.assertNotIn(modules.ui_test, determine_modules_for_files([filename]))

    def test_build_module_selection(self):
        for filename in (
            "build/mvn",
            "project/SparkBuild.scala",
            ".sbtopts",
            "dev/test-dependencies.sh",
            "sql/core/pom.xml",
        ):
            with self.subTest(filename=filename):
                self.assertIn(modules.build, determine_modules_for_files([filename]))

    def test_rust_sdk_module_selection(self):
        self.assertIn(
            modules.ShellScriptTestGoal("dev/test-rust-sdk"),
            determine_shell_script_test_goals([modules.root], modules.TestStage.PRE_BUILD),
        )
        self.assertEqual(
            (modules.ShellScriptTestGoal("dev/test-rust-sdk"),),
            determine_shell_script_test_goals([modules.rust_sdk], modules.TestStage.PRE_BUILD),
        )
        self.assertEqual(determine_modules_for_files(["dev/test-rust-sdk"]), {modules.rust_sdk})


class IdentifyChangedFilesFromGitHistoryTests(unittest.TestCase):
    def changed_modules(self, patch_sha, target_ref):
        changed_files = identify_changed_files_from_git_commits(patch_sha, target_ref=target_ref)
        return determine_modules_for_files(changed_files)

    def test_graphx_commit_selects_graphx_module(self):
        self.assertEqual(
            self.changed_modules("fc0a1475ef", "5da21f07"),
            {modules.graphx, modules.ui_test},
        )

    def test_unmatched_commit_selects_root_module(self):
        self.assertIn(modules.root, self.changed_modules("50a0496a43", "6765ef9"))

    def test_renamed_file_lists_both_paths(self):
        # 65bd338c62b moves getGpusResources.sh from resources/ to scripts/ with no other changes.
        changed_files = identify_changed_files_from_git_commits(
            "65bd338c62b", target_ref="c647f9011c2"
        )
        self.assertCountEqual(
            changed_files,
            [
                "examples/src/main/resources/getGpusResources.sh",
                "examples/src/main/scripts/getGpusResources.sh",
            ],
        )


class DetermineModulesToTestTests(unittest.TestCase):
    def test_root_short_circuits_dependents(self):
        for module in (modules.root, modules.build, modules.core, modules.launcher):
            with self.subTest(module=module.name):
                self.assertEqual(determine_modules_to_test([module]), [modules.root])

    def test_sql_dependents(self):
        expected = {
            "avro",
            "connect",
            "docker-integration-tests",
            "examples",
            "graph",
            "hive",
            "hive-thriftserver",
            "mllib",
            "pipelines",
            "protobuf",
            "pyspark-connect",
            "pyspark-ml",
            "pyspark-ml-connect",
            "pyspark-mllib",
            "pyspark-pandas",
            "pyspark-pandas-connect",
            "pyspark-pandas-slow",
            "pyspark-pandas-slow-connect",
            "pyspark-pipelines",
            "pyspark-sql",
            "pyspark-structured-streaming",
            "pyspark-structured-streaming-connect",
            "pyspark-testing",
            "repl",
            "sparkr",
            "sql",
            "sql-kafka-0-10",
        }
        for changed, deduplicated in (
            ([modules.sql], True),
            ([modules.sparkr, modules.sql], False),
        ):
            with self.subTest(changed=changed, deduplicated=deduplicated):
                result = determine_modules_to_test(changed, deduplicated=deduplicated)
                self.assertCountEqual([module.name for module in result], expected)

    def test_core_and_sql_without_deduplication(self):
        expected = {
            "avro",
            "catalyst",
            "connect",
            "core",
            "credential-aws",
            "docker-integration-tests",
            "examples",
            "graph",
            "graphx",
            "hive",
            "hive-thriftserver",
            "mllib",
            "mllib-local",
            "pipelines",
            "protobuf",
            "pyspark-connect",
            "pyspark-core",
            "pyspark-errors",
            "pyspark-ml",
            "pyspark-ml-connect",
            "pyspark-mllib",
            "pyspark-pandas",
            "pyspark-pandas-connect",
            "pyspark-pandas-slow",
            "pyspark-pandas-slow-connect",
            "pyspark-pipelines",
            "pyspark-resource",
            "pyspark-sql",
            "pyspark-streaming",
            "pyspark-structured-streaming",
            "pyspark-structured-streaming-connect",
            "pyspark-testing",
            "repl",
            "root",
            "sparkr",
            "sql",
            "sql-kafka-0-10",
            "streaming",
            "streaming-kafka-0-10",
            "streaming-kinesis-asl",
        }
        result = determine_modules_to_test([modules.sql, modules.core], deduplicated=False)
        self.assertCountEqual([module.name for module in result], expected)

    def test_empty_input_returns_empty_list(self):
        self.assertEqual(determine_modules_to_test([]), [])

    def test_topological_order_and_tie_breaking(self):
        # Construct an isolated graph to verify topological ordering and alphabetical tie-breaking.
        with mock.patch.object(modules, "all_modules", []):
            base = modules.Module("base", [], [])
            mid_b = modules.Module("mid-b", [base], [])
            mid_a = modules.Module("mid-a", [base], [])
            leaf = modules.Module("leaf", [mid_b, mid_a], [])
            self.assertEqual(
                determine_modules_to_test([base]),
                [base, mid_a, mid_b, leaf],
            )

        sql_order = determine_modules_to_test([modules.sql])
        positions = {module: index for index, module in enumerate(sql_order)}
        for module in sql_order:
            for dependency in module.dependencies:
                if dependency in positions:
                    self.assertLess(
                        positions[dependency],
                        positions[module],
                        f"{dependency.name} should appear before {module.name}",
                    )


class ParseTestModulesTests(unittest.TestCase):
    def test_resolves_known_names_in_input_order(self):
        self.assertEqual(
            parse_test_modules("graphx,core,graphx"),
            [modules.graphx, modules.core],
        )

    def test_unknown_names_keep_input_order(self):
        with self.assertRaises(ArgumentTypeError) as error:
            parse_test_modules("core,does-not-exist,also-missing,does-not-exist")
        message = str(error.exception)
        self.assertIn("unrecognized module(s): 'does-not-exist', 'also-missing'", message)
        supported = message.split("Supported modules: ", 1)[1]
        self.assertEqual(
            supported.split(", "),
            sorted(module.name for module in modules.all_modules),
        )

    def test_blank_value_fails(self):
        with self.assertRaises(ArgumentTypeError) as error:
            parse_test_modules(" , ")
        self.assertEqual(str(error.exception), "no module names were provided")


class ParseTestShardTests(unittest.TestCase):
    def test_valid_shards(self):
        self.assertEqual(parse_test_shard("1/1"), "1/1")
        self.assertEqual(parse_test_shard("1/5"), "1/5")
        self.assertEqual(parse_test_shard(" 5/5 "), "5/5")
        self.assertEqual(parse_test_shard("10/12"), "10/12")
        self.assertEqual(parse_test_shard("1/100"), "1/100")
        self.assertEqual(parse_test_shard("100/100"), "100/100")

    def test_invalid_shards_fail(self):
        for bad in [
            "",
            " ",
            "0/5",
            "6/5",
            "1/0",
            "-1/5",
            "01/5",
            "1/05",
            "1/101",
            "1/2147483648",
            f"1/{'9' * 5000}",
            "1/2/3",
            "abc",
            "1 / 5",
        ]:
            with self.subTest(bad=bad):
                with self.assertRaises(ArgumentTypeError) as error:
                    parse_test_shard(bad)
                self.assertIn("100", str(error.exception))


class DetermineShellScriptTestGoalsTests(unittest.TestCase):
    def test_preserves_order_and_deduplicates_goals(self):
        a, b, c = (modules.ShellScriptTestGoal(f"dev/{name}") for name in "abc")
        with mock.patch.object(modules, "all_modules", []):
            first = modules.Module("first", [], [], shell_script_test_goals=[b, a])
            duplicate_b = modules.ShellScriptTestGoal("./dev//b")
            second = modules.Module("second", [], [], shell_script_test_goals=[c, duplicate_b])
            self.assertEqual(
                determine_shell_script_test_goals([first, second], modules.TestStage.PRE_BUILD),
                (b, a, c),
            )

    def test_root_includes_test_dependencies(self):
        self.assertIn(
            modules.ShellScriptTestGoal("dev/test-dependencies.sh"),
            determine_shell_script_test_goals([modules.root], modules.TestStage.PRE_BUILD),
        )


class DetermineDanglingPythonTestsTests(unittest.TestCase):
    def setUp(self):
        # Pretend every changed file exists so results do not depend on the working directory.
        self.enterContext(mock.patch("os.path.exists", return_value=True))

    def test_unregistered_pyspark_test_is_dangling(self):
        filename = "python/pyspark/sql/tests/test_unregistered.py"
        self.assertEqual(determine_dangling_python_tests([filename]), {filename})

    def test_test_outside_python_is_not_dangling(self):
        filename = "dev/sparktestsupport/tests/test_utils.py"
        self.assertEqual(determine_dangling_python_tests([filename]), set())
