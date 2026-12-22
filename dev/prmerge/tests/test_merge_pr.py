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

"""
Tests of merge_pr: the squash merge into the target branch and its push.
"""

import io
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

import merge_spark_pr


class MergePrPushTests(unittest.TestCase):
    def _merge(self, push):
        """Run merge_pr for PR #9 into master with git stubbed; return (exit, output, clean_up)."""

        def git_run(cmd):
            if cmd[:2] == ["git", "log"]:  # the PR's commits, for the authors
                return "[SPARK-1][SQL] Fix\n\nBody\0\n"
            if str(cmd) == "git config --get user.name":
                return "M\n"
            if str(cmd) == "git config --get user.email":
                return "m@e.org\n"
            if cmd[:3] == ["git", "rev-list", "--count"]:
                return "1\n"
            return "abc\n"

        # A Mock, so the failed-push test can check that the failed push still cleans up.
        clean_up = Mock()
        out = io.StringIO()
        exit_code = None
        with (
            patch.object(merge_spark_pr.git, "run", side_effect=git_run),
            patch.object(merge_spark_pr.git, "push", side_effect=push),
            patch.multiple(
                merge_spark_pr,
                # Confirms the "Push to <remote>?" prompt, which the empty input below would
                # decline, exiting through fail("Okay, exiting") before the push.
                continue_maybe=Mock(),
                clean_up=clean_up,
                get_json_pages=Mock(return_value=[]),  # the PR has no labels
            ),
            # Answers the primary-author prompt with an empty line, so the PR author is used.
            patch("builtins.input", return_value=""),
            redirect_stdout(out),
        ):
            try:
                merge_spark_pr.merge_pr(
                    9, "master", "[SPARK-1][SQL] Fix", "Body", "x/h", "X <x@x>", []
                )
            except SystemExit as e:
                exit_code = e.code
        return exit_code, out.getvalue(), clean_up

    def test_a_landed_push_reports_the_merge(self):
        exit_code, out, _ = self._merge(push=None)
        self.assertIsNone(exit_code)
        self.assertIn("Pull request #9 merged!", out)

    def test_a_failed_push_stops_without_reporting_a_merge(self):
        rejected = subprocess.CalledProcessError(1, "git push", output="rejected: fetch first")
        exit_code, out, clean_up = self._merge(push=rejected)
        self.assertEqual(exit_code, -1)
        self.assertIn("Exception while pushing", out)
        self.assertNotIn("merged!", out)
        clean_up.assert_called()


if __name__ == "__main__":
    unittest.main()
