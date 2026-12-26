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
Tests for `check_script_up_to_date`, which compares the script and `dev/prmerge/` to master.
"""

import io
import json
import subprocess
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

import merge_spark_pr as script


class CheckScriptUpToDateTests(unittest.TestCase):
    def check(self, latest_by_path, local_history):
        """Run the check against canned GitHub answers and a set of commits in local history.

        GitHub and git are mocked so that no network or repository is needed: ``urlopen`` answers
        with the latest master commit of each path in ``latest_by_path`` (or raises if the value
        is an exception), and the ``git merge-base --is-ancestor`` check succeeds for the shas in
        ``local_history``. Returns ``(errors, queried, output, git_calls)``.
        """
        requests_seen = []
        git_calls = []

        def urlopen(request):
            params = parse_qs(urlparse(request.full_url).query)
            requests_seen.append(params)
            path = params["path"][0]
            answer = latest_by_path[path]
            if isinstance(answer, Exception):
                raise answer
            return io.BytesIO(json.dumps([{"sha": answer}]).encode())

        def merge_base(cmd, **kwargs):
            git_calls.append(cmd)
            if cmd[-2] not in local_history:
                raise subprocess.CalledProcessError(1, cmd)

        fail = Mock(side_effect=SystemExit)
        output = io.StringIO()
        with (
            redirect_stdout(output),
            patch.dict(
                script.check_script_up_to_date.__globals__,
                urlopen=urlopen,
                fail=fail,
                SKIP_VERSION_CHECK="",
                GITHUB_OAUTH_KEY="",
            ),
            patch.object(subprocess, "check_call", side_effect=merge_base),
        ):
            try:
                script.check_script_up_to_date()
            except SystemExit:
                pass

        # Assert request and git arguments outside the mocks so production `except Exception`
        # cannot swallow a failed assertion as a network error.
        for params in requests_seen:
            self.assertEqual(params.get("sha"), ["master"])
            self.assertEqual(params.get("per_page"), ["1"])
        for cmd in git_calls:
            self.assertEqual(cmd[:3], ["git", "merge-base", "--is-ancestor"])
            self.assertEqual(len(cmd), 5)
            self.assertEqual(cmd[4], "HEAD")

        queried = [params["path"][0] for params in requests_seen]
        return [c.args[0] for c in fail.call_args_list], queried, output.getvalue(), git_calls

    def test_checks_the_script_and_the_library(self):
        errors, queried, _, _ = self.check(
            {"dev/merge_spark_pr.py": "a" * 40, "dev/prmerge": "b" * 40},
            local_history={"a" * 40, "b" * 40},
        )
        self.assertEqual(errors, [])
        self.assertEqual(queried, ["dev/merge_spark_pr.py", "dev/prmerge"])

    def test_a_newer_commit_to_either_path_is_stale(self):
        latest = {"dev/merge_spark_pr.py": "a" * 40, "dev/prmerge": "b" * 40}
        for stale_path, local_history, expected_sha in (
            ("dev/merge_spark_pr.py", {"b" * 40}, "aaaaaaaaaaaa"),
            ("dev/prmerge", {"a" * 40}, "bbbbbbbbbbbb"),
        ):
            with self.subTest(stale_path=stale_path):
                errors, _, _, _ = self.check(latest, local_history=local_history)
                self.assertEqual(len(errors), 1)
                self.assertIn(f"Your local {stale_path} is out of date", errors[0])
                self.assertIn(expected_sha, errors[0])

    def test_network_error_warns_and_stops_checking(self):
        errors, queried, output, git_calls = self.check(
            {"dev/merge_spark_pr.py": OSError("network down"), "dev/prmerge": "b" * 40},
            local_history=set(),
        )
        self.assertEqual(errors, [])
        self.assertEqual(queried, ["dev/merge_spark_pr.py"])
        self.assertEqual(git_calls, [])
        self.assertIn("dev/merge_spark_pr.py", output)
        self.assertIn("network down", output)


if __name__ == "__main__":
    unittest.main()
