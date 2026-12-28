# Build status sync

Fork PR builds run in the contributor's fork (`build_main.yml`). A scheduled workflow on `apache/spark` (`update_build_status.yml` / `update_build_status.js`) mirrors each open PR's fork build onto a `Build` check on the PR head SHA. Each pass reads current state and restores the invariants below for every open PR it covers.

## Invariants

These are the spec. A pass may be late, or skip a PR whose head is in flux, but it must not leave a check that violates them. PRs that share a head SHA share one `Build` check, set from the most recently updated PR whose head is not in flux.

"The latest `Build` check" means the most recently created check run named `Build` on the PR head SHA in `apache/spark` from GitHub Actions (app ID `15368`, the app the sync writes as).

1. **Every open PR gets a `Build` check** on its current head SHA, within the freshness bounds below. The exceptions are while the head is in flux (the fork repository or branch is gone, or its tip does not match the PR head SHA) and during a 5-minute grace wait after the last PR update when a non-`master` PR has no `build_main.yml` run yet. Checks on older SHAs are left alone.
2. **Non-`master` branch with a usable run:** the latest `Build` check links to the latest usable run and shows that run's status, using the mapping below.
3. **Otherwise, guidance:** the latest `Build` check is setup guidance (`failure`, tagged `{"guidance":true}` in `output.text`). This covers a PR from fork `master` (even if a build ran), Actions disabled on the fork, a skipped run, and a commit that never started a run. Guidance uses `failure` rather than `action_required` so GitHub does not render a broken approval banner (see Pitfalls below). Guidance for fork `master` and skipped runs is written immediately (no grace wait), and the message is tailored to the cause (fork `master`, skipped run, or missing run / Actions disabled).
4. **Usable run:** a `build_main.yml` run in the fork, on the PR's branch, at the PR head SHA, not concluded `skipped`. A run of the same SHA on another branch (for example a skipped `master` run) does not count. With several runs on the same SHA and branch, the latest one by run ID wins.
5. **Only the latest `Build` check has to be right.** Leftover checks from older passes or older tools may stay stale because GitHub's PR rollup follows the newest check of each name in the suite. Completed `Build` checks are treated as immutable: any change after completion (a fork re-attempt, a newer run, or switching to/from guidance) creates a new `Build` check instead of patching in place.

## Status mapping

The latest `Build` check shows the latest usable run as:

- **in progress** if the run is `in_progress`, or if it is still `queued` while at least one job in its matrix is actively `in_progress` (GitHub can leave a matrix workflow run `queued` until every job has been dispatched). Completed jobs alone do not count as running, so a rerun waiting for a runner starts as `queued`; however, an aligned check that is already `in_progress` is never downgraded back to `queued` during gaps between pipeline stages;
- **queued** for any other non-completed run (`waiting`, `requested`, `pending`, or `queued` with no running jobs);
- **succeeded / failed / cancelled / timed out** when the run completed with that conclusion;
- **failed** when the run completed with any other conclusion (for example `startup_failure` or `neutral`, which the check-runs API rejects or treats as non-failure).

Anything else is guidance (invariant 3).

## Lookups

On the common path, one batched GraphQL query reads 25 open PRs per page, including up to 10 GitHub Actions check suites on each side and each fork suite's count of actively running jobs (`status: IN_PROGRESS`).

- **On the fork:** PR SHA + branch -> `build_main.yml` runs -> latest usable run -> its suite (which always reflects the latest attempt's status and jobs). If the fork GraphQL page is truncated (`hasNextPage`, non-`master` only), fall back to one REST call: `GET /repos/{fork}/actions/workflows/build_main.yml/runs?head_sha=&branch=&per_page=100` (and `listJobsForWorkflowRun?filter=latest` only if that run is `queued`).
- **On `apache/spark`:** PR SHA -> GitHub Actions suites -> latest `Build` check per suite -> newest by ID -> update in place if non-completed and aligned to the same run, otherwise create a new `Build` check. If the head GraphQL page is truncated (`hasNextPage`), fall back to one REST call: `GET /repos/apache/spark/commits/{sha}/check-runs?check_name=Build&filter=latest&app_id=15368&per_page=100`.

A workflow run has one run ID and one check suite shared across all re-attempts ("Re-run all jobs" adds an attempt and replaces the job checks inside that same suite). The sync's `Build` checks are written through the Checks API with `GITHUB_TOKEN`, which cannot choose a suite; GitHub places them in the Actions suite it already has for that SHA. Re-attempts add `Build` checks to that suite only when a completed check needs a new state.

## Constraints

- **Schedule only.** No `pull_request_target` and no maintainer approval. `GITHUB_TOKEN` reads forks and writes only `Build` checks on `apache/spark`. Concurrency prevents overlapping passes from racing to create duplicate checks.
- **Freshness.** Quick sync runs every 10 minutes for open PRs updated in the last 3 days. Full sync runs every 4 hours for all open PRs. A fork re-attempt does not change the PR's `updatedAt`, so reruns on PRs idle for more than 3 days wait for the next full sync (up to ~4 hours, or ~8 if GitHub drops a scheduled run or a delayed quick sync causes the next quick sync to displace the pending full sync in the concurrency group).
- **Complete data before deciding.** Never decide which run is latest, or that no run exists, from a truncated listing. If the REST fallback fails or is still truncated, write nothing for that PR, report it, and retry next pass. Listing size must not depend on how many `Build` checks or unrelated Actions suites a commit has accumulated.
- **One failure does not stop the pass.** Per-PR errors are collected and the step fails at the end naming the PRs it could not sync.
- **`Build` does not gate merges.** `apache/spark` has no branch protections or required checks; `.asf.yaml` is what applies.

## Tests

Run locally with:

```bash
node --test .github/workflows/update_build_status/update_build_status.test.js
```

CI runs it through `dev/lint-workflows` (the `lint-workflows` test module) when files under `.github/workflows/` change.

<details>
<summary>Background and GitHub API quirks</summary>

### GitHub objects

A **check run** is one named result on one SHA (such as a workflow job or a `Build` check); a **check suite** groups one GitHub App's check runs on a SHA ([Checks API guide](https://docs.github.com/en/rest/guides/using-the-rest-api-to-interact-with-checks), [Workflow run logs](https://docs.github.com/en/actions/monitoring-and-troubleshooting-workflows/using-workflow-run-logs), [community discussion #24616](https://github.com/orgs/community/discussions/24616)).

### Measured findings

- Re-running a fork workflow reuses the same run ID and check suite, replacing the suite's jobs with the latest attempt.
- A single commit SHA can have `build_main.yml` runs on different branches (so branch filtering is required), or multiple runs on the same branch in separate suites (so picking the latest run by ID is required).
- A fork workflow run can still report `QUEUED` while matrix jobs in its suite are already executing (#59862, #61210).
- On a commit with 11 `Build` checks in one Actions suite (#60293), `GET commits/{sha}/check-runs?check_name=Build&filter=latest&app_id=15368` returns `total_count: 1`.

### Pitfalls already hit

- The check-runs API accepts fewer conclusions than workflow runs report; sending `startup_failure` fails with HTTP 422 and once stalled every later PR (#56177, #58579).
- Writing `action_required` with `GITHUB_TOKEN` sets the enclosing `github-actions` check suite to `action_required` even with no workflow run attached, causing GitHub's PR UI to show a broken "Some checks are waiting for approval" / "Approve workflows to run" banner (seen on #60228). Using `failure` with a `{"guidance":true}` marker in `output.text` avoids the phantom approval prompt while keeping guidance distinct from a failed fork run.
- A `PATCH` on a completed check can return 200 while leaving the state unchanged. Treating completed checks as immutable avoids this path.
- A `PATCH` without `output` clears `output.text`. #60098 dropped `output` from its updates, so every updated check lost its run link, and the next pass created another `Build` check for the same run. That is how commits piled up the 11 `Build` checks that overflowed the old query (#60965, #61404, #61467 in December 2026). Updates always resend `output`.
- GraphQL `checkSuites(filterBy: {checkName: "Build"})` repeats the same suite once per historical `Build` check and sets `hasNextPage` once a commit exceeds 10 `Build` checks (#60293). Filtering suites by `appId` only and `checkRuns` by `checkName` + `checkType: LATEST` avoids the join, and the REST fallback handles commits with >10 unrelated Actions suites.
- Stored check `output.text` may not be JSON from this script; reading it must not throw (#56213).
- Right after a push, the fork run may not be registered yet, the branch tip can differ from the PR head, or the branch can be gone (#60098).

### Query cost

Each 25-PR GraphQL page (`first: 10` suites, `first: 1` checkRuns + `runningJobs`) costs 6 points, vs. 26 points for `first: 100` suites with `first: 10` checkRuns, which is why we keep `first: 10` and fall back to REST on truncation. At ~1,000 open PRs (40 pages per full pass, ~12 per quick pass), 6 quick syncs/hour and 6 full syncs/day use ~500 points/hour, well under both the 1,000-point standard limit and the 15,000-point `apache` org limit.

</details>
