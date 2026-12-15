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
End-to-end tests of a merge or backport run, with GitHub, git, and JIRA stubbed out.
"""

import io
import sys
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock, patch

import merge_spark_pr

_FOOTER = "\n\nBody\n\nCloses #1 from x/h.\n\nAuthored-by: X <x@x>"


def _pr(title, merged, *, base="master", head="h"):
    return {
        "url": "u",
        "title": title,
        "draft": False,
        "body": "b",
        "base": {"ref": base},
        "user": {"login": "x"},
        "head": {"ref": head},
        "state": "closed" if merged else "open",
        "mergeable": True,
    }


class MainLedgersTests(unittest.TestCase):
    _ORIGINAL_FOOTER = "\n\nFix\n\nCloses #7 from x/h.\n\nAuthored-by: X <x@x>"

    def _run(self, *, base="master", head="h", first="Fix", message=None, interrupt=False):
        pr = _pr("[SPARK-1][SQL] Fix", message is not None, base=base, head=head)

        def get_json(url):
            if url.endswith("/branches"):
                names = ("master", "branch-4.x", "branch-4.2", "branch-4.1")
                return [{"name": b} for b in names]
            if url.endswith("/pulls/1"):
                return pr
            if url.endswith("/pulls/1/commits"):
                # The first commit is the cherry-pick on a backport PR.
                return [
                    {
                        "author": {"login": login},
                        "commit": {
                            "message": text,
                            "author": {"name": name, "email": email},
                        },
                    }
                    for login, name, email, text in (
                        ("x", "X", "x@x", first),
                        ("f", "F", "f@f", "Fixup"),
                    )
                ]
            if url.endswith("/users/x"):
                return {"name": "X", "email": "x@x", "id": 1}
            return []

        answers = iter(["y", "n"])

        def ask(prompt, *args, **kwargs):
            return next(answers) if "into another branch" in prompt else "n"

        # The ledger is mutated in place, so snapshot what each pick receives.
        picked = []

        def pick(*args, already_picked, pending, record, **kwargs):
            picked.append((already_picked, sorted(pending)))
            record(("branch-4.x", "https://x/pull/10"))

        def fork_backports(pr_num, names):
            if interrupt:
                raise KeyboardInterrupt
            return {"branch-4.1": "v"} if pr_num == 7 else {}

        default = Mock(return_value="branch-4.x")
        update, merge, gh, comment = Mock(), Mock(return_value="abc"), Mock(), Mock()
        found = (None, None) if message is None else ("abc", message)
        exit_code = None
        interrupted = False
        with (
            patch.object(sys, "argv", ["merge_spark_pr.py", "1"]),
            patch("os.chdir"),
            patch.dict(
                merge_spark_pr.main.__globals__,
                DRY_RUN_ENV=False,
                check_script_up_to_date=Mock(),
                initialize_jira=Mock(),
                asf_jira=Mock(),
                jira_disabled=False,
                clean_up=Mock(),
                get_current_ref=Mock(return_value="master"),
                get_json=get_json,
                get_json_pages=get_json,
                find_merge_commit=Mock(return_value=found),
                git=Mock(),
                github=gh,
                check_linked_jira_issues=Mock(),
                continue_maybe=Mock(),
                get_input=ask,
                merge_pr=merge,
                post_merge_comment=comment,
                prompt_for_components=Mock(return_value=["SQL"]),
                branches_with_merge_footer=lambda pr_num, names: (
                    ["branch-4.2"] if pr_num == 7 else []
                ),
                pending_fork_backports=fork_backports,
                jira_title_for_backport=lambda subject, title: subject,
                default_pick_branch=default,
                cherry_pick=pick,
                update_jira_for_pr=update,
                print=Mock(),
            ),
        ):
            try:
                merge_spark_pr.main()
            except SystemExit as exc:
                exit_code = exc.code
            except KeyboardInterrupt:
                interrupted = True
        return SimpleNamespace(
            closed_pr=gh.close_pr.called,
            co_authors=merge.call_args.args[-1] if merge.called else None,
            comment_commits=[call.args[1] for call in comment.call_args_list],
            exit_code=exit_code,
            interrupted=interrupted,
            jira_branches=update.call_args.args[2],
            picks=picked,
            posted=[(call.args[0], call.kwargs.get("via")) for call in comment.call_args_list],
            seen=[sorted(call.args[1]) for call in default.call_args_list],
        )

    def test_merge_seeds_target_and_keeps_pending_pick_out_of_landed(self):
        res = self._run()
        self.assertIsNone(res.exit_code)
        self.assertFalse(res.interrupted)
        self.assertEqual(res.co_authors, ["F <f@f>"])
        self.assertEqual(res.seen, [["master"]])
        self.assertEqual(res.picks, [(("master",), [])])
        self.assertEqual(res.jira_branches, ["master"])
        self.assertEqual(res.posted, [("1", None)])
        self.assertEqual(
            res.comment_commits,
            [[("master", "abc"), ("branch-4.x", "https://x/pull/10")]],
        )

    def test_backport_pr_merge_starts_from_original_branches_and_comments_on_both(self):
        res = self._run(
            base="branch-4.2",
            head="backport-pr7-branch-4.2",
            first="[SPARK-1][SQL] Fix" + self._ORIGINAL_FOOTER,
        )
        self.assertIsNone(res.exit_code)
        self.assertFalse(res.interrupted)
        self.assertEqual(res.co_authors, ["X <x@x>", "F <f@f>"])
        self.assertEqual(res.seen, [["branch-4.1", "branch-4.2"]])
        self.assertEqual(res.picks, [(("branch-4.2",), ["branch-4.1"])])
        self.assertEqual(res.jira_branches, ["branch-4.2"])
        self.assertEqual(res.posted, [("1", None), (7, "1")])
        expected = [("branch-4.2", "abc"), ("branch-4.x", "https://x/pull/10")]
        self.assertEqual(res.comment_commits, [expected, expected])

    def test_later_backport_of_merged_backport_pr_starts_from_original_branches(self):
        res = self._run(
            base="branch-4.2",
            message="[SPARK-1][SQL] Fix" + self._ORIGINAL_FOOTER + "\nBackport-PR: #1",
        )
        self.assertEqual(res.exit_code, 0)
        self.assertFalse(res.interrupted)
        self.assertIsNone(res.co_authors)
        self.assertEqual(
            res.seen,
            [
                ["branch-4.1", "branch-4.2"],
                ["branch-4.1", "branch-4.2", "branch-4.x"],
            ],
        )
        self.assertEqual(
            res.picks,
            [
                (("branch-4.2",), ["branch-4.1"]),
                (("branch-4.2",), ["branch-4.1", "branch-4.x"]),
            ],
        )
        self.assertEqual(res.jira_branches, ["branch-4.2"])
        self.assertEqual(res.posted, [("1", None), (7, "1")])
        expected = [("branch-4.x", "https://x/pull/10")] * 2
        self.assertEqual(res.comment_commits, [expected, expected])

    def test_interrupt_while_seeding_backport_pr_still_closes_comments_and_updates_jira(self):
        res = self._run(
            base="branch-4.2",
            head="backport-pr7-branch-4.2",
            first="[SPARK-1][SQL] Fix" + self._ORIGINAL_FOOTER,
            interrupt=True,
        )
        self.assertTrue(res.interrupted)
        self.assertTrue(res.closed_pr)
        self.assertEqual(res.seen, [])
        self.assertEqual(res.picks, [])
        self.assertEqual(res.jira_branches, ["branch-4.2"])
        self.assertEqual(res.posted, [("1", None), (7, "1")])
        expected = [("branch-4.2", "abc")]
        self.assertEqual(res.comment_commits, [expected, expected])


class MainRecordsTests(unittest.TestCase):
    def _run(self, calls, message=None):
        pr = _pr("[SPARK-1][SQL] Fix", message is not None)

        def get_json(url):
            if url.endswith("/branches"):
                return [{"name": b} for b in ("master", "branch-4.x", "branch-4.2")]
            if url.endswith("/pulls/1"):
                return pr
            if url.endswith("/users/x"):
                return {"name": "X", "email": "x@x", "id": 1}
            return []

        remaining = list(calls)

        def ask(prompt, *args, **kwargs):
            return "y" if remaining and "into another branch" in prompt else "n"

        def pick(*args, record, **kwargs):
            for pair in remaining.pop(0):
                if pair is None:
                    sys.exit(-1)
                record(pair)

        found = (None, None) if message is None else ("abc", message)
        comment, update = Mock(), Mock()
        with (
            patch.object(sys, "argv", ["merge_spark_pr.py", "1"]),
            patch("os.chdir"),
            patch.dict(
                merge_spark_pr.main.__globals__,
                DRY_RUN_ENV=False,
                check_script_up_to_date=Mock(),
                initialize_jira=Mock(),
                asf_jira=Mock(),
                jira_disabled=False,
                clean_up=Mock(),
                get_current_ref=Mock(return_value="master"),
                get_json=get_json,
                get_json_pages=get_json,
                find_merge_commit=Mock(return_value=found),
                git=Mock(),
                github=Mock(),
                check_linked_jira_issues=Mock(),
                continue_maybe=Mock(),
                get_input=ask,
                merge_pr=Mock(return_value="abc"),
                post_merge_comment=comment,
                prompt_for_components=Mock(return_value=["CORE"]),
                branches_with_merge_footer=Mock(return_value=[]),
                pending_fork_backports=Mock(return_value={}),
                default_pick_branch=Mock(return_value="branch-4.x"),
                cherry_pick=pick,
                update_jira_for_pr=update,
                print=Mock(),
            ),
        ):
            code = None
            try:
                merge_spark_pr.main()
            except SystemExit as exc:
                code = exc.code
        reported = comment.call_args.args[1] if comment.called else None
        return reported, update.call_args.args[2], code

    def test_merge_records_the_target_then_each_pick(self):
        self.assertEqual(
            self._run([[("branch-4.x", "d")], [("branch-4.2", "e")]]),
            (
                [("master", "abc"), ("branch-4.x", "d"), ("branch-4.2", "e")],
                ["master", "branch-4.x", "branch-4.2"],
                None,
            ),
        )

    def test_a_pick_recorded_before_a_later_one_ends_the_run_is_kept(self):
        self.assertEqual(
            self._run([[("branch-4.x", "d")], [None]]),
            ([("master", "abc"), ("branch-4.x", "d")], ["master", "branch-4.x"], -1),
        )
        self.assertEqual(self._run([]), ([("master", "abc")], ["master"], None))

    def test_backport_comment_holds_only_the_picks(self):
        message = "[SPARK-1][SQL] Fix" + _FOOTER
        self.assertEqual(
            self._run([[("branch-4.x", "d")], [("branch-4.2", "e")]], message),
            (
                [("branch-4.x", "d"), ("branch-4.2", "e")],
                ["master", "branch-4.x", "branch-4.2"],
                0,
            ),
        )
        self.assertEqual(
            self._run([[("branch-4.x", "d")], [None]], message),
            ([("branch-4.x", "d")], ["master", "branch-4.x"], -1),
        )


class MainTitlesTests(unittest.TestCase):
    """
    Which title each run commits and checks against JIRA, and which one the JIRA update reads.

    `_run` returns the title that update_jira_for_pr() receives, the title committed and
    checked against JIRA (None on a backport), whether a component was asked for, the exit
    code, and the lines the run printed: the confirmations asked; the line that says what the
    JIRA update will do (see jira_update_summary), with the tab after `jira` shown as `: `;
    the first line of each warning; and the markers that the fakes print: `picked` or `pick
    aborted` from the cherry-pick, and `JIRA update` from an enabled update. main()'s other
    prints are not kept. `components` is
    what the committer enters at the component prompt, `picks` is whether a release branch is
    left to pick into, `abort` makes the cherry-pick raise SystemExit(-1), as fail() does,
    `marker` is what the pick records (a commit hash for a direct push, a PR URL for a pick that
    only opens a backport PR), and `disabled` disables JIRA for the run, with the real
    update_jira_for_pr(), which then only prints.
    """

    def _run(
        self,
        pr_title,
        message=None,
        answer="n",
        components=("CORE",),
        picks=True,
        abort=False,
        marker="d",
        disabled=False,
    ):
        pr = _pr(pr_title, message is not None)
        requested = []

        def get_json(url):
            requested.append(url)
            if url.endswith("/branches"):
                return [{"name": "master"}, {"name": "branch-4.x"}]
            if url.endswith("/pulls/1"):
                return pr
            if url.endswith("/users/x"):
                return {"name": "X", "email": "x@x", "id": 1}
            return []

        def ask(prompt, *args, **kwargs):
            if prompt.startswith("Update JIRA from the current PR title"):
                print("asked: use the current PR title?")
                return answer
            if "into another branch" in prompt and message is not None:
                print("asked: pick another?")
            return "n"

        prompt = Mock(return_value=list(components))
        # With JIRA disabled, the real update only prints a message.
        update = Mock(
            side_effect=merge_spark_pr.update_jira_for_pr
            if disabled
            else lambda *args: print("JIRA update")
        )
        merge, check = Mock(return_value="abc"), Mock()

        def picked(*args, **kwargs):
            if abort:
                print("pick aborted")
                raise SystemExit(-1)
            print("picked")
            # The pick records its marker: a commit hash (a direct push) lands, so the JIRA
            # update is told about its branch, while a PR URL only leaves it pending.
            kwargs["record"](("branch-4.x", marker))

        pick = Mock(side_effect=picked)
        found = (None, None) if message is None else ("abc", message)
        pick_default = Mock(return_value="branch-4.x" if picks else None)
        output = io.StringIO()

        def shown(*args, **kwargs):
            if args and str(args[0]).startswith(("jira\t", "JIRA after the backport:")):
                print(args[0].replace("\t", ": "))

        def confirm(msg, *args, **kwargs):
            print("asked: " + msg.splitlines()[-1])

        def report(msg):
            print(msg.splitlines()[0])

        with (
            patch.object(sys, "argv", ["merge_spark_pr.py", "1"]),
            patch("os.chdir"),
            patch.dict(
                merge_spark_pr.main.__globals__,
                DRY_RUN_ENV=False,
                check_script_up_to_date=Mock(),
                initialize_jira=Mock(),
                asf_jira=Mock(),
                jira_disabled=disabled,
                clean_up=Mock(),
                get_current_ref=Mock(return_value="master"),
                get_json=get_json,
                get_json_pages=get_json,
                find_merge_commit=Mock(return_value=found),
                git=Mock(),
                github=Mock(),
                check_linked_jira_issues=check,
                continue_maybe=confirm,
                get_input=ask,
                merge_pr=merge,
                post_merge_comment=Mock(),
                prompt_for_components=prompt,
                branches_with_merge_footer=Mock(return_value=[]),
                pending_fork_backports=Mock(return_value={}),
                default_pick_branch=pick_default,
                cherry_pick=pick,
                update_jira_for_pr=update,
                print=shown,
                print_error=report,
            ),
            redirect_stdout(output),
        ):
            code = None
            try:
                merge_spark_pr.main()
            except SystemExit as exc:
                code = exc.code
        committed = merge.call_args.args[2] if merge.called else None
        checked = check.call_args.args[1] if check.called else None
        self.assertEqual(committed, checked)
        self.assertTrue(all(call.args[0] == ["branch-4.x"] for call in pick_default.call_args_list))
        unused = ("/issues/1/events",) if message is None else ("/pulls/1/commits", "/users/x")
        self.assertFalse([url for url in requested if url.endswith(unused)], requested)
        lines = [line for line in output.getvalue().splitlines() if line]
        return update.call_args.args[1], committed, prompt.called, code, lines

    _PROCEED = "asked: Proceed with merging pull request #1?"
    _CAVEAT = "a ticket resolved other than as Fixed is left as is"
    _RESOLVE_1 = "resolve SPARK-1, or offer to add fix versions to it"
    _REVERT_PROMPT = (
        "offer to remove the unreleased fix versions of the revert's branches from a ticket "
        "entered at the prompt, and to reopen it if resolved"
    )
    # The summary line of a backport whose current PR title would resolve SPARK-2 instead.
    _ASKS_FOR_SPARK_2 = (
        "JIRA after the backport: resolve SPARK-1, or offer to add fix versions to it; before "
        "the JIRA update, you will be asked whether to update JIRA from the current PR title "
        "instead, which would resolve SPARK-2, or offer to add fix versions to it; a ticket "
        "resolved other than as Fixed is left as is"
    )
    _NOTICE = "The merge commit subject and the current PR title would update JIRA differently:"
    _DISABLED_BACKPORT = (
        "JIRA after the backport: JIRA is disabled for this run; at the end of the run, after "
        "the cherry-picks, reconcile manually what the JIRA update would do: resolve SPARK-1, "
        "or offer to add fix versions to it; a ticket resolved other than as Fixed would be "
        "left as is"
    )

    def test_merge_uses_the_prepared_title(self):
        self.assertEqual(
            self._run("[SPARK-1] Fix"),
            (
                "[SPARK-1][CORE] Fix",
                "[SPARK-1][CORE] Fix",
                True,
                None,
                [f"jira: {self._RESOLVE_1}; {self._CAVEAT}", self._PROCEED, "JIRA update"],
            ),
        )

    def test_merge_summary_reads_the_prepared_title(self):
        # A tag entered at the component prompt counts.
        title = "[SPARK-2][CORE][FOLLOWUP] Fix"
        self.assertEqual(
            self._run("[SPARK-2] Fix", components=("CORE", "FOLLOWUP")),
            (
                title,
                title,
                True,
                None,
                ["jira: skip JIRA ([FOLLOWUP])", self._PROCEED, "JIRA update"],
            ),
        )

    def test_merge_runs_the_wrapper_check(self):
        title = 'Revert "Revert to using X"'
        self.assertEqual(
            self._run(title),
            (
                title,
                title,
                False,
                None,
                [
                    'The innermost title of Revert "Revert to using X" still starts with '
                    "Revert or Reapply.",
                    "asked: Merge with this title?",
                    f"jira: {self._REVERT_PROMPT}; {self._CAVEAT}",
                    self._PROCEED,
                    "JIRA update",
                ],
            ),
        )

    def test_backport_of_our_merge_keeps_the_committed_subject(self):
        cases = (
            ("[SPARK-1][SQL] Fix", "[SPARK-1][SQL] Fix" + _FOOTER, "[SPARK-1][SQL] Fix"),
            (
                "[SPARK-1][CORE][TESTS] Fix",
                "[SPARK-1][CORE][TEST] Fix" + _FOOTER,
                "[SPARK-1][CORE][TEST] Fix",
            ),
            (
                "[SPARK-1][TESTS] Fix",
                "[SPARK-1][CORE][TEST] Fix" + _FOOTER,
                "[SPARK-1][CORE][TEST] Fix",
            ),
        )
        lines = [
            f"JIRA after the backport: {self._RESOLVE_1}; {self._CAVEAT}",
            "picked",
            "asked: pick another?",
            "JIRA update",
        ]
        for pr_title, message, subject in cases:
            with self.subTest(pr_title=pr_title):
                self.assertEqual(
                    self._run(pr_title, message),
                    (subject, None, False, 0, lines),
                )

    def test_backport_can_take_the_current_pr_title_after_the_picks(self):
        # The summary line before the cherry-picks says that the question will come, and the
        # notice and the question come right before the JIRA update.
        message = "[SPARK-1][SQL] Fix" + _FOOTER
        lines = [
            self._ASKS_FOR_SPARK_2,
            "picked",
            "asked: pick another?",
            self._NOTICE,
            "asked: use the current PR title?",
            "JIRA update",
        ]
        self.assertEqual(
            self._run("[SPARK-2][SQL] Fix", message),
            ("[SPARK-1][SQL] Fix", None, False, 0, lines),
        )
        self.assertEqual(
            self._run("[SPARK-2][SQL] Fix", message, answer="y"),
            ("[SPARK-2][SQL] Fix", None, False, 0, lines),
        )

    def test_backport_asks_about_the_current_pr_title_after_an_abort_or_no_pick(self):
        # The question comes even when a cherry-pick aborts the run or there is nothing left
        # to pick, and the summary line says so.
        message = "[SPARK-1][SQL] Fix" + _FOOTER
        tail = [self._NOTICE, "asked: use the current PR title?", "JIRA update"]
        self.assertEqual(
            self._run("[SPARK-2][SQL] Fix", message, abort=True),
            (
                "[SPARK-1][SQL] Fix",
                None,
                False,
                -1,
                [self._ASKS_FOR_SPARK_2, "pick aborted"] + tail,
            ),
        )
        self.assertEqual(
            self._run("[SPARK-2][SQL] Fix", message, picks=False),
            ("[SPARK-1][SQL] Fix", None, False, 0, [self._ASKS_FOR_SPARK_2] + tail),
        )

    def test_backport_does_not_run_the_wrapper_check(self):
        # Even when it prepares the current PR title for a commit without the PR's merge
        # footer: the check is for titles about to be committed.
        wrapped = 'Revert "Revert to using comma-delimited split"'
        lines = [
            f"JIRA after the backport: {self._REVERT_PROMPT}; {self._CAVEAT}",
            "picked",
            "asked: pick another?",
            "JIRA update",
        ]
        self.assertEqual(
            self._run(wrapped, wrapped + _FOOTER),
            (wrapped, None, False, 0, lines),
        )
        other = "[SPARK-3][SQL] Other" + _FOOTER.replace("#1", "#3")
        self.assertEqual(self._run(wrapped, other), (wrapped, None, False, 0, lines))

    def test_backport_without_our_footer_prepares_the_current_title(self):
        message = "[SPARK-3][SQL] Other" + _FOOTER.replace("#1", "#3")
        self.assertEqual(
            self._run("[SPARK-2] Fix", message),
            (
                "[SPARK-2][CORE] Fix",
                None,
                True,
                0,
                [
                    "JIRA after the backport: resolve SPARK-2, or offer to add fix versions to "
                    f"it; {self._CAVEAT}",
                    "picked",
                    "asked: pick another?",
                    "JIRA update",
                ],
            ),
        )
        # Such a backport is never asked about the current PR title, so the line does not
        # mention it, even when a tag entered at the component prompt makes the two differ.
        self.assertEqual(
            self._run("[SPARK-2] Fix", message, components=("CORE", "FOLLOWUP")),
            (
                "[SPARK-2][CORE][FOLLOWUP] Fix",
                None,
                True,
                0,
                [
                    "JIRA after the backport: skip JIRA ([FOLLOWUP])",
                    "picked",
                    "asked: pick another?",
                    "JIRA update",
                ],
            ),
        )

    def test_disabled_jira_says_what_to_reconcile_before_and_after_the_push(self):
        # The line before the push says which tickets to reconcile manually, and in which
        # direction, and the message after it says to reconcile them.
        self.assertEqual(
            self._run("[SPARK-1] Fix", disabled=True),
            (
                "[SPARK-1][CORE] Fix",
                "[SPARK-1][CORE] Fix",
                True,
                None,
                [
                    "jira: JIRA is disabled for this run; at the end of the run, once the "
                    "change is pushed, reconcile manually what the JIRA update would do: "
                    "resolve SPARK-1, or offer to add fix versions to it; a ticket resolved "
                    "other than as Fixed would be left as is",
                    self._PROCEED,
                    "JIRA is disabled; skipping JIRA update for PR #1. The change landed on "
                    "master. Reconcile manually what the JIRA update would have done: resolve "
                    "SPARK-1, or offer to add fix versions to it. A ticket resolved other than "
                    "as Fixed would be left as is.",
                ],
            ),
        )

    def test_disabled_backport_shows_both_titles_without_a_question(self):
        # On a backport whose current PR title would update JIRA differently, both titles
        # are shown at the end, without a question, and the message refers to them, here
        # although the merge commit subject has a skip tag.
        message = "[SPARK-1][SQL][FOLLOWUP] Fix" + _FOOTER
        self.assertEqual(
            self._run("[SPARK-1][SQL] Fix", message, disabled=True),
            (
                "[SPARK-1][SQL][FOLLOWUP] Fix",
                None,
                False,
                0,
                [
                    "JIRA after the backport: JIRA is disabled for this run; at the end of the "
                    "run, the merge commit subject and the current PR title will be shown with "
                    "what each would do, without a question; then reconcile JIRA manually for "
                    "the one that applies",
                    "picked",
                    "asked: pick another?",
                    self._NOTICE,
                    "JIRA is disabled; skipping JIRA update for PR #1. Landed on: master "
                    "and branch-4.x. Reconcile JIRA manually for the title that applies, shown "
                    "above.",
                ],
            ),
        )

    def test_disabled_backport_without_our_footer_is_about_the_prepared_title(self):
        # A backport of a commit without the PR's merge footer shows no notice, so the
        # message is about the prepared title alone, even when a tag entered at the
        # component prompt makes it differ from the current PR title.
        message = "[SPARK-3][SQL] Other" + _FOOTER.replace("#1", "#3")
        self.assertEqual(
            self._run("[SPARK-2] Fix", message, components=("CORE", "FOLLOWUP"), disabled=True),
            (
                "[SPARK-2][CORE][FOLLOWUP] Fix",
                None,
                True,
                0,
                [
                    "JIRA after the backport: skip JIRA ([FOLLOWUP]); JIRA is also disabled for "
                    "this run",
                    "picked",
                    "asked: pick another?",
                    "JIRA is disabled; skipping JIRA update for PR #1. JIRA would be skipped "
                    "anyway, as the title [SPARK-2][CORE][FOLLOWUP] Fix has [FOLLOWUP].",
                ],
            ),
        )

    def test_disabled_backport_says_to_reconcile_after_the_cherry_picks(self):
        # The change is already on the target branch, and the message comes at the end of the
        # run however the picks end: pushed, aborted, or only a backport PR opened, which the
        # message does not name as landed.
        message = "[SPARK-1][SQL] Fix" + _FOOTER
        after = (
            "JIRA is disabled; skipping JIRA update for PR #1. The change landed on %s. "
            "Reconcile manually what the JIRA update would have done: resolve SPARK-1, or offer "
            "to add fix versions to it. A ticket resolved other than as Fixed would be left as "
            "is."
        )
        cases = (
            (
                {},
                0,
                ["picked", "asked: pick another?", after % "master and branch-4.x"],
            ),
            ({"abort": True}, -1, ["pick aborted", after % "master"]),
            ({"picks": False}, 0, [after % "master"]),
            (
                {"marker": "https://github.com/apache/spark/pull/10"},
                0,
                ["picked", "asked: pick another?", after % "master"],
            ),
        )
        for kwargs, code, lines in cases:
            with self.subTest(**kwargs):
                self.assertEqual(
                    self._run("[SPARK-1][SQL] Fix", message, disabled=True, **kwargs),
                    ("[SPARK-1][SQL] Fix", None, False, code, [self._DISABLED_BACKPORT] + lines),
                )

    def test_backport_of_a_merged_backport_pr_compares_its_current_title(self):
        # The commit of a merged backport PR carries the original's footer and a Backport-PR
        # trailer naming this PR, so its subject is still compared with the current PR title.
        # The PR's base is master here, unlike a real backport PR: only the titles matter.
        message = "[SPARK-1][SQL] Fix" + _FOOTER.replace("#1", "#7") + "\nBackport-PR: #1"
        self.assertEqual(
            self._run("[SPARK-2][SQL] Fix", message),
            (
                "[SPARK-1][SQL] Fix",
                None,
                False,
                0,
                [
                    self._ASKS_FOR_SPARK_2,
                    "picked",
                    "asked: pick another?",
                    self._NOTICE,
                    "asked: use the current PR title?",
                    "JIRA update",
                ],
            ),
        )
        # With JIRA disabled, both titles are shown, and the message names neither direction
        # nor what landed.
        self.assertEqual(
            self._run("[SPARK-2][SQL] Fix", message, disabled=True),
            (
                "[SPARK-1][SQL] Fix",
                None,
                False,
                0,
                [
                    "JIRA after the backport: JIRA is disabled for this run; at the end of the "
                    "run, the merge commit subject and the current PR title will be shown with "
                    "what each would do, without a question; then reconcile JIRA manually for "
                    "the one that applies",
                    "picked",
                    "asked: pick another?",
                    self._NOTICE,
                    "JIRA is disabled; skipping JIRA update for PR #1. Landed on: master and "
                    "branch-4.x. Reconcile JIRA manually for the title that applies, shown "
                    "above.",
                ],
            ),
        )
