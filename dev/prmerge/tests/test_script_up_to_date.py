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
Tests for `check_script_up_to_date` and its checkout-update recovery hint.
"""

import io
import json
import os
import re
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

import merge_spark_pr as script


def _clean_git_env():
    """Return an env isolated from global/system git config, hooks, and inherited GIT_* vars."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_CONFIG_GLOBAL"] = os.devnull
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    return env


def _git(cwd, *args):
    res = subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        cwd=cwd,
        env=_clean_git_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise AssertionError(f"git {' '.join(args)} failed ({res.returncode}):\n{res.stderr}")
    return res.stdout.strip()


class CheckScriptUpToDateRecoveryTests(unittest.TestCase):
    def _make_stale_checkout(self):
        """Create a bare `apache` remote one commit ahead of a local checkout."""
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        remote = tmp / "remote.git"
        seed = tmp / "seed"
        local = tmp / "local"

        _git(tmp, "init", "--bare", str(remote))
        _git(remote, "symbolic-ref", "HEAD", "refs/heads/master")
        _git(tmp, "clone", str(remote), str(seed))
        (seed / "dev" / "prmerge").mkdir(parents=True)
        (seed / "dev" / "merge_spark_pr.py").write_text("v1\n")
        (seed / "dev" / "prmerge" / "__init__.py").write_text("")
        _git(seed, "add", "dev/merge_spark_pr.py", "dev/prmerge/__init__.py")
        _git(seed, "commit", "-m", "v1")
        _git(seed, "push", "origin", "HEAD:master")
        v1_sha = _git(seed, "rev-parse", "HEAD")

        _git(tmp, "clone", "--origin", "apache", str(remote), str(local))

        (seed / "dev" / "merge_spark_pr.py").write_text("v2\n")
        _git(seed, "add", "dev/merge_spark_pr.py")
        _git(seed, "commit", "-m", "v2")
        _git(seed, "push", "origin", "HEAD:master")
        v2_sha = _git(seed, "rev-parse", "HEAD")
        return local, v1_sha, v2_sha

    def _run_check(self, cwd, latest_sha):
        fail = Mock(side_effect=SystemExit)
        response = json.dumps([{"sha": latest_sha}]).encode()
        prev_cwd = os.getcwd()
        os.chdir(cwd)
        try:
            with (
                redirect_stdout(io.StringIO()),
                # Isolate `check_script_up_to_date()`'s `git merge-base` subprocess from inherited
                # GIT_* env vars (e.g. GIT_DIR from a git alias/hook in a linked worktree).
                patch.dict(os.environ, _clean_git_env(), clear=True),
                patch.dict(
                    script.check_script_up_to_date.__globals__,
                    urlopen=lambda req: io.BytesIO(response),
                    fail=fail,
                    SKIP_VERSION_CHECK="",
                    GITHUB_OAUTH_KEY="",
                    PUSH_REMOTE_NAME="apache",
                ),
            ):
                try:
                    script.check_script_up_to_date()
                except SystemExit:
                    pass
        finally:
            os.chdir(prev_cwd)
        return [c.args[0] for c in fail.call_args_list]

    def test_recovery_hint_satisfies_check_from_dev_without_moving_branch(self):
        local, v1_sha, v2_sha = self._make_stale_checkout()
        workdir = local / "dev"

        errors = self._run_check(workdir, v2_sha)
        self.assertEqual(len(errors), 1)
        self.assertIn("git pull --ff-only apache master", errors[0])
        match = re.search(r"^\s+(git fetch .+)$", errors[0], re.MULTILINE)
        self.assertIsNotNone(match)

        res = subprocess.run(
            match.group(1),
            shell=True,
            cwd=workdir,
            env=_clean_git_env(),
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(_git(local, "status", "--porcelain"), "")
        self.assertEqual(_git(local, "rev-parse", "--abbrev-ref", "HEAD"), "HEAD")
        self.assertEqual(_git(local, "rev-parse", "refs/heads/master"), v1_sha)
        self.assertEqual((local / "dev" / "merge_spark_pr.py").read_text(), "v2\n")
        self.assertEqual(self._run_check(workdir, v2_sha), [])


if __name__ == "__main__":
    unittest.main()
