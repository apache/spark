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

import merge_spark_pr as script


class CheckScriptUpToDateTests(unittest.TestCase):
    def check(self, latest_by_path, local_history):
        """Run the check against canned GitHub answers and a set of commits in local history.

        GitHub and git are mocked so that no network or repository is needed: ``urlopen`` answers
        with the latest master commit of each path in ``latest_by_path``, and the
        ``git merge-base --is-ancestor`` check succeeds for the shas in ``local_history``.
        Returns the messages passed to ``fail`` (the first one stops the check) and the paths
        that were queried.
        """
        queried = []

        def urlopen(request):
            path = request.full_url.split("path=")[1].split("&")[0]
            queried.append(path)
            return io.BytesIO(json.dumps([{"sha": latest_by_path[path]}]).encode())

        def merge_base(cmd, **kwargs):
            if cmd[-2] not in local_history:
                raise subprocess.CalledProcessError(1, cmd)

        fail = Mock(side_effect=SystemExit)
        with (
            redirect_stdout(io.StringIO()),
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
        return [c.args[0] for c in fail.call_args_list], queried

    def test_checks_the_script_and_the_library(self):
        errors, queried = self.check(
            {"dev/merge_spark_pr.py": "a" * 40, "dev/prmerge": "b" * 40},
            local_history={"a" * 40, "b" * 40},
        )
        self.assertEqual(errors, [])
        self.assertEqual(queried, ["dev/merge_spark_pr.py", "dev/prmerge"])

    def test_a_newer_commit_to_the_library_alone_is_stale(self):
        errors, _ = self.check(
            {"dev/merge_spark_pr.py": "a" * 40, "dev/prmerge": "b" * 40},
            local_history={"a" * 40},
        )
        self.assertEqual(len(errors), 1)
        self.assertIn("Your local dev/prmerge is out of date", errors[0])
        self.assertIn("bbbbbbbbbbbb", errors[0])
        self.assertIn("-- dev/merge_spark_pr.py dev/prmerge", errors[0])


if __name__ == "__main__":
    unittest.main()
