/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

'use strict';

// Mirrors each open PR's fork build_main.yml run onto a Build check.
// Spec and design notes: .github/workflows/update_build_status.md.

const GITHUB_ACTIONS_APP_ID = 15368
const PR_PAGE_SIZE = 25
const SUITE_PAGE_SIZE = 10
const BUILD_CHECK_NAME = 'Build'
const BUILD_WORKFLOW_FILE = 'build_main.yml'
const BUILD_WORKFLOW = '.github/workflows/' + BUILD_WORKFLOW_FILE
const QUICK_SYNC_LOOKBACK_DAYS = 3
const NEW_RUN_GRACE_MINUTES = 5
const MAX_PR_PAGES = 100
const MAX_JOB_PAGES = 20

// Conclusions the check-runs API accepts and that mean a finished test run.
// startup_failure and anything else become failure. A skipped run is not
// usable, so it never reaches this set.
const RUN_CONCLUSIONS = new Set(['success', 'failure', 'cancelled', 'timed_out'])
// Guidance uses `failure` rather than `action_required`: a check written with
// GITHUB_TOKEN lands in a github-actions suite, and GitHub's PR UI misreads an
// action_required Actions suite as a workflow waiting for maintainer approval.
const GUIDANCE = {status: 'completed', conclusion: 'failure'}
const ACTIONS_SETTINGS_DOCS_URL = 'https://docs.github.com/en/repositories/'
  + 'managing-your-repositorys-settings-and-features/'
  + 'enabling-features-for-your-repository/'
  + 'managing-github-actions-settings-for-a-repository'
const ENABLE_WORKFLOWS_IMAGE_URL = 'https://raw.githubusercontent.com/apache/spark/master/'
  + '.github/workflows/images/workflow-enable-button.png'

const prPageQuery = `
  query($owner: String!, $repo: String!, $size: Int!, $cursor: String, $appId: Int!) {
    repository(owner: $owner, name: $repo) {
      pullRequests(states: OPEN, first: $size, after: $cursor,
          orderBy: {field: UPDATED_AT, direction: DESC}) {
        pageInfo { hasNextPage endCursor }
        nodes {
          number
          updatedAt
          headRefOid
          statusCheckRollup {
            commit {
              oid
              checkSuites(first: ${SUITE_PAGE_SIZE}, filterBy: {appId: $appId}) {
                pageInfo { hasNextPage }
                nodes {
                  checkRuns(first: 1, filterBy: {
                    checkName: "${BUILD_CHECK_NAME}", checkType: LATEST
                  }) {
                    nodes { databaseId status conclusion text }
                  }
                }
              }
            }
          }
          headRef {
            name
            repository { name owner { login } }
            target {
              oid
              ... on Commit {
                checkSuites(first: ${SUITE_PAGE_SIZE}, filterBy: {appId: $appId}) {
                  pageInfo { hasNextPage }
                  nodes {
                    status
                    conclusion
                    branch { name }
                    workflowRun { databaseId file { path } }
                    runningJobs: checkRuns(first: 1, filterBy: {
                      checkType: LATEST, status: IN_PROGRESS
                    }) {
                      totalCount
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
  }`

function lower(value) {
  return value?.toLowerCase()
}

function label(state) {
  return state.status == 'completed' ? state.conclusion : state.status
}

function sameState(a, b) {
  return a.status == b.status
    && (a.status != 'completed' || a.conclusion == b.conclusion)
}

function latestById(items) {
  return items.reduce((best, item) =>
    !best || Number(item.id) > Number(best.id) ? item : best, undefined)
}

// Pick the latest non-skipped build_main run on this branch, and whether any
// build_main run exists on the branch (including skipped ones, which end the
// grace wait). Fork master never has a usable run: a fork master build is not
// a PR build. Run id order is creation order, so the greatest id wins even
// when a SHA was pushed twice.
function selectForkRun(runs, branch) {
  if (branch == 'master') {
    return {run: undefined, hasBranchRun: false}
  }
  const branchRuns = runs.filter(
    run => run.workflow == BUILD_WORKFLOW && run.branch == branch
  )
  return {
    run: latestById(branchRuns.filter(run => run.conclusion != 'skipped')),
    hasBranchRun: branchRuns.length > 0
  }
}

function parseCheckText(check) {
  try {
    const parsed = JSON.parse(check.text)
    return parsed && typeof parsed == 'object' ? parsed : undefined
  } catch {
    return undefined
  }
}

function linkedRunId(check) {
  const id = parseCheckText(check)?.run_id
  return id == null ? undefined : String(id)
}

function isGuidance(check) {
  return parseCheckText(check)?.guidance === true
}

// Status mapping. A queued run with an actively running matrix job is
// in progress: GitHub can leave the run queued until every job is dispatched.
// Completed jobs alone do not count as running (for example on a rerun whose
// failed job is still waiting for a runner).
function mirrorStatus(run) {
  if (run.status != 'completed') {
    const running = run.status == 'in_progress'
      || (run.status == 'queued' && Boolean(run.jobRunning))
    return {status: running ? 'in_progress' : 'queued'}
  }
  return {
    status: 'completed',
    conclusion: RUN_CONCLUSIONS.has(run.conclusion) ? run.conclusion : 'failure'
  }
}

// Decide what to do to the latest Build check. Older checks are left alone.
// Completed checks are treated as immutable: any change after completion
// (re-attempt, newer run, guidance) creates a new Build check instead of
// patching in place. An aligned in_progress check is never downgraded back
// to queued during gaps between pipeline stages. The grace wait applies only
// when no build_main run exists yet on a non-master branch.
function planBuildCheck({branch, run, hasBranchRun, checks, withinGrace}) {
  if (!run && branch != 'master' && !hasBranchRun && withinGrace) {
    return {action: 'skip'}
  }
  const state = run ? mirrorStatus(run) : GUIDANCE
  const latest = latestById(checks)
  const aligned = latest != null
    && (run ? linkedRunId(latest) == String(run.id) : isGuidance(latest))
  if (aligned && (sameState(latest, state)
      || (latest.status == 'in_progress' && state.status == 'queued'))) {
    return {action: 'unchanged'}
  }
  if (aligned && latest.status != 'completed') {
    return {action: 'update', state, run, check: latest}
  }
  return {action: 'create', state, run}
}

function runsFromSuites(suites) {
  return suites.filter(suite => suite.workflowRun).map(suite => ({
    id: suite.workflowRun.databaseId,
    status: lower(suite.status),
    conclusion: lower(suite.conclusion),
    workflow: suite.workflowRun.file?.path,
    branch: suite.branch?.name,
    jobRunning: (suite.runningJobs?.totalCount ?? 0) > 0
  }))
}

function checksFromSuites(suites) {
  return suites.flatMap(suite => suite.checkRuns?.nodes ?? []).map(cr => ({
    id: cr.databaseId,
    status: lower(cr.status),
    conclusion: lower(cr.conclusion),
    text: cr.text
  }))
}

function runUrl(source, run) {
  return 'https://github.com/' + source.forkOwner + '/' + source.forkRepo
    + '/actions/runs/' + run.id
}

function guidanceOutput(source) {
  const fork = source.forkOwner + '/' + source.forkRepo
  const actionsUrl = 'https://github.com/' + fork + '/actions'
  const text = JSON.stringify({guidance: true})
  if (source.branch == 'master') {
    return {
      title: 'PR build setup requires attention',
      summary: 'PRs from your fork\'s `master` branch are not built. '
        + 'Push your changes to another branch in `' + fork + '` '
        + 'and open a PR from that branch.',
      text
    }
  }
  if (source.hasBranchRun) {
    return {
      title: 'PR build setup requires attention',
      summary: 'The `Build` workflow run for this commit in `' + fork + '` was skipped '
        + '(see [Actions](' + actionsUrl + ')).\n\n'
        + 'Push a new commit without skipping CI to start the build.',
      text
    }
  }
  return {
    title: 'PR build setup requires attention',
    summary: 'No `Build` workflow run was found for this commit in `' + fork + '`.\n\n'
      + 'Check your fork\'s [Actions tab](' + actionsUrl + ') and enable or re-enable '
      + 'GitHub Actions workflows (GitHub may disable workflows on forks automatically). '
      + 'See [Managing GitHub Actions settings for a repository]('
      + ACTIONS_SETTINGS_DOCS_URL + ') for details.\n\n'
      + 'After enabling workflows, push a new commit to your PR branch to start the build.',
    text,
    images: [
      {
        alt: 'enabling workflows button',
        image_url: ENABLE_WORKFLOWS_IMAGE_URL
      }
    ]
  }
}

function runOutput(source, run) {
  const actionsUrl = runUrl(source, run)
  return {
    title: 'Test results',
    summary: '[See test results](' + actionsUrl + ')\n\n'
      + 'If the tests fail for reasons unrelated to this pull request, '
      + 'please rerun the workflow in your forked repository.\n'
      + 'If the failures are related to this pull request, '
      + 'please investigate them and push follow-up changes.',
    text: JSON.stringify({
      owner: source.forkOwner,
      repo: source.forkRepo,
      run_id: run.id
    })
  }
}

function pause(ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function headInFlux(node) {
  const target = node.headRef?.target
  const commit = node.statusCheckRollup?.commit
  if (!node.headRef?.repository || !target || target.oid != node.headRefOid) {
    return true
  }
  return commit != null && commit.oid != node.headRefOid
}

// On the common path the GraphQL page already holds all Actions suites.
// If truncated (e.g. a busy branch head with >10 suites), ask REST directly
// for the latest Actions Build check instead of paging unrelated suites.
async function loadHeadChecks(github, context, node) {
  const suites = node.statusCheckRollup?.commit?.checkSuites
  if (!suites?.pageInfo?.hasNextPage) {
    return checksFromSuites(suites?.nodes ?? [])
  }
  const {data} = await github.rest.checks.listForRef({
    ...context.repo,
    ref: node.headRefOid,
    check_name: BUILD_CHECK_NAME,
    filter: 'latest',
    app_id: GITHUB_ACTIONS_APP_ID,
    per_page: 100
  })
  const checks = data.check_runs ?? []
  if ((data.total_count ?? checks.length) > checks.length) {
    throw new Error('Build check listing is still truncated')
  }
  return checks.map(cr => ({
    id: cr.id,
    status: lower(cr.status),
    conclusion: lower(cr.conclusion),
    text: cr.output?.text ?? null
  }))
}

// Use the GraphQL page unless truncated, in which case ask REST directly for
// build_main.yml runs on this SHA and branch. Any REST error (including 404,
// which can happen when the fork's default branch lacks build_main.yml or the
// fork disappeared mid-pass) throws so the PR is retried rather than stamped
// with false guidance.
async function loadForkRuns(github, forkRepo, sha, branch, suites) {
  const partialRuns = runsFromSuites(suites?.nodes ?? [])
  if (!suites?.pageInfo?.hasNextPage) {
    return partialRuns
  }
  const {data} = await github.rest.actions.listWorkflowRuns({
    ...forkRepo,
    workflow_id: BUILD_WORKFLOW_FILE,
    head_sha: sha,
    branch,
    per_page: 100
  })
  const runs = data.workflow_runs ?? []
  if ((data.total_count ?? runs.length) > runs.length) {
    throw new Error('fork workflow run listing is still truncated')
  }
  if (runs.length == 0 && selectForkRun(partialRuns, branch).hasBranchRun) {
    throw new Error('fork workflow run listing returned empty despite GraphQL suite')
  }
  return runs.map(run => ({
    id: run.id,
    status: lower(run.status),
    conclusion: lower(run.conclusion),
    workflow: BUILD_WORKFLOW,
    branch: run.head_branch ?? branch
  }))
}

// Only called when a queued run came from the REST fallback (the GraphQL
// query already includes runningJobs).
async function anyMatrixJobRunning(github, forkRepo, run) {
  for (let page = 1; page <= MAX_JOB_PAGES; page++) {
    const {data} = await github.rest.actions.listJobsForWorkflowRun({
      ...forkRepo,
      run_id: run.id,
      filter: 'latest',
      per_page: 100,
      page
    })
    const jobs = data.jobs ?? []
    if (jobs.some(job => job.status == 'in_progress')) {
      return true
    }
    if (jobs.length < 100) {
      return false
    }
  }
  throw new Error('workflow job listing is still truncated')
}

async function* listOpenPRs(github, context, updatedSince) {
  let cursor = null
  for (let page = 0; page < MAX_PR_PAGES; page++) {
    const started = Date.now()
    const data = await github.graphql(prPageQuery, {
      ...context.repo,
      size: PR_PAGE_SIZE,
      cursor,
      appId: GITHUB_ACTIONS_APP_ID
    })
    const took = Date.now() - started
    const pulls = data.repository.pullRequests
    const recent = pulls.nodes.filter(node => Date.parse(node.updatedAt) >= updatedSince)
    yield recent
    if (recent.length < pulls.nodes.length || !pulls.pageInfo.hasNextPage) {
      return
    }
    cursor = pulls.pageInfo.endCursor
    await pause(took)
  }
  throw new Error('open PR listing did not end')
}

async function loadSource(github, context, node) {
  const forkRepo = {
    owner: node.headRef.repository.owner.login,
    repo: node.headRef.repository.name
  }
  const branch = node.headRef.name
  const sha = node.headRefOid
  const [checks, runs] = await Promise.all([
    loadHeadChecks(github, context, node),
    branch == 'master'
      ? []
      : loadForkRuns(github, forkRepo, sha, branch, node.headRef.target.checkSuites)
  ])
  let {run, hasBranchRun} = selectForkRun(runs, branch)
  if (run && run.status == 'queued' && run.jobRunning === undefined) {
    run = {...run, jobRunning: await anyMatrixJobRunning(github, forkRepo, run)}
  }
  return {
    number: node.number,
    updatedAt: node.updatedAt,
    sha,
    forkOwner: forkRepo.owner,
    forkRepo: forkRepo.repo,
    branch,
    checks,
    run,
    hasBranchRun
  }
}

async function createCheck(github, context, sha, state, output, detailsUrl) {
  await github.rest.checks.create({
    ...context.repo,
    name: BUILD_CHECK_NAME,
    head_sha: sha,
    ...state,
    output,
    details_url: detailsUrl
  })
}

// Returns 'applied' when the check reached the requested state, or 'mismatch'
// if GitHub left it in another state (for example if the check completed
// concurrently), so the caller can create a replacement. Always resend `output`:
// a PATCH without it clears `output.text`, which unlinks the check from its run.
async function updateCheck(github, context, check, state, output) {
  const {data: updated} = await github.rest.checks.update({
    ...context.repo,
    check_run_id: check.id,
    ...state,
    output
  })
  const got = {status: lower(updated.status), conclusion: lower(updated.conclusion)}
  return sameState(got, state) ? 'applied' : 'mismatch'
}

async function syncOne(github, context, log, ref, source, withinGrace) {
  const plan = planBuildCheck({
    branch: source.branch,
    run: source.run,
    hasBranchRun: source.hasBranchRun,
    checks: source.checks,
    withinGrace
  })
  if (plan.action == 'skip') {
    return 'skipped'
  }
  if (plan.action == 'unchanged') {
    return 'unchanged'
  }
  const output = plan.run ? runOutput(source, plan.run) : guidanceOutput(source)
  const detailsUrl = plan.run ? runUrl(source, plan.run) : undefined
  if (plan.action == 'update') {
    const change = label(plan.check) + ' -> ' + label(plan.state)
    // Let a PATCH error throw instead of falling through to createCheck: the
    // PATCH may have landed, and creating would add a duplicate Build check.
    const result = await updateCheck(github, context, plan.check, plan.state, output)
    if (result == 'applied') {
      log.log(ref + ': ' + change)
      return 'updated'
    }
  }
  const change = 'none -> ' + label(plan.state)
  await createCheck(github, context, source.sha, plan.state, output, detailsUrl)
  log.log(ref + ': ' + change)
  return 'created'
}

async function main({github, context, core, env = process.env, log = console}) {
  const fullSync = env.FULL_SYNC == 'true'
  const updatedSince = fullSync ? 0
    : Date.now() - QUICK_SYNC_LOOKBACK_DAYS * 24 * 60 * 60 * 1000
  const graceSince = Date.now() - NEW_RUN_GRACE_MINUTES * 60 * 1000
  const failed = new Set()
  const seenShas = new Set()
  const count = {prs: 0, skipped: 0, updated: 0, created: 0, unchanged: 0}
  const prUrl = 'https://github.com/' + context.repo.owner + '/' + context.repo.repo + '/pull/'
  let pageError

  log.log(fullSync ? 'Full sync: all open PRs'
    : 'Quick sync: open PRs updated in the last ' + QUICK_SYNC_LOOKBACK_DAYS + ' days')

  try {
    for await (const nodes of listOpenPRs(github, context, updatedSince)) {
      for (const node of nodes) {
        count.prs++
        const ref = prUrl + node.number + ' ' + String(node.headRefOid ?? '').slice(0, 7)
        if (headInFlux(node) || seenShas.has(node.headRefOid)) {
          count.skipped++
          continue
        }
        seenShas.add(node.headRefOid)
        try {
          const source = await loadSource(github, context, node)
          const withinGrace = Date.parse(source.updatedAt) > graceSince
          count[await syncOne(github, context, log, ref, source, withinGrace)]++
        } catch (error) {
          log.error(ref + ': ' + error.message)
          failed.add(node.number)
        }
      }
    }
  } catch (error) {
    pageError = error.message
    log.error(pageError)
  }

  log.log(count.prs + ' PRs checked, ' + count.skipped + ' skipped. '
    + 'Build checks: ' + count.updated + ' updated, ' + count.created + ' created, '
    + count.unchanged + ' unchanged.')

  const problems = []
  if (pageError) {
    problems.push('PR listing stopped: ' + pageError)
  }
  if (failed.size > 0) {
    problems.push('Failed to sync ' + failed.size + ' PR(s), will retry next pass: #'
      + [...failed].join(', #'))
  }
  if (problems.length > 0) {
    core.setFailed(problems.join(' '))
  }
}

module.exports = main
