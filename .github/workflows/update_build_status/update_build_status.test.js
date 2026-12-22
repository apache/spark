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

// Run with: node --test .github/workflows/update_build_status/update_build_status.test.js
// Covers the invariants and edge cases documented in README.md.

const assert = require('node:assert/strict')
const test = require('node:test')
const sync = require('./update_build_status.js')

const SHA = 'a'.repeat(40)
const OLD = '2020-01-01T00:00:00Z'
const BUILD = '.github/workflows/build_main.yml'

function forkRun({id, status = 'COMPLETED', conclusion = 'SUCCESS', branch = 'feature',
    workflow = BUILD, runningJobs = 0}) {
  return {
    status,
    conclusion,
    branch: {name: branch},
    workflowRun: {databaseId: id, file: {path: workflow}},
    runningJobs: {totalCount: runningJobs}
  }
}

function buildCheck({id, status = 'QUEUED', conclusion = null, runId, guidance = false, text}) {
  return {
    databaseId: id,
    status,
    conclusion,
    text: text !== undefined ? text
      : runId !== undefined ? JSON.stringify({owner: 'f', repo: 'spark', run_id: runId})
      : guidance ? JSON.stringify({guidance: true})
      : null
  }
}

function suites(nodes, {truncated = false} = {}) {
  return {
    pageInfo: {hasNextPage: truncated},
    nodes
  }
}

function prNode({number = 1, branch = 'feature', updatedAt = OLD, checks = [],
    checksTruncated = false, runs = [], runsTruncated = false, headOid,
    branchSha, headRef = true, headRepo = true, rollup = true}) {
  const sha = headOid ?? (number == 1 ? SHA : String(number).padStart(40, '0'))
  const tipSha = branchSha ?? sha
  const checkNodes = checks.length
    ? [{checkRuns: {nodes: checks}}]
    : []
  return {
    number,
    updatedAt,
    headRefOid: sha,
    statusCheckRollup: rollup ? {
      commit: {oid: sha, checkSuites: suites(checkNodes, {truncated: checksTruncated})}
    } : null,
    headRef: headRef ? {
      name: branch,
      repository: headRepo ? {name: 'spark', owner: {login: 'f'}} : null,
      target: {oid: tipSha, checkSuites: suites(runs, {truncated: runsTruncated})}
    } : null
  }
}

async function runScript(pages, opts = {}) {
  const out = {
    creates: [],
    updates: [],
    failed: [],
    jobsCalls: [],
    listForRefCalls: [],
    listWorkflowRunsCalls: [],
    graphql: []
  }
  let page = 0
  const github = {
    graphql: async (query) => {
      out.graphql.push(query)
      if (opts.graphqlErrorAt === page) {
        throw new Error('graphql down')
      }
      const nodes = pages[page] || []
      const hasNextPage = page < pages.length - 1
      page++
      return {repository: {pullRequests: {
        pageInfo: {hasNextPage, endCursor: 'c' + page},
        nodes
      }}}
    },
    rest: {
      checks: {
        listForRef: async (args) => {
          out.listForRefCalls.push(args)
          if (opts.listForRef) {
            return opts.listForRef(args)
          }
          return {data: {total_count: 0, check_runs: []}}
        },
        update: async (args) => {
          out.updates.push(args)
          if (opts.updateImpl) {
            return opts.updateImpl(args)
          }
          return {data: {status: args.status, conclusion: args.conclusion ?? null}}
        },
        create: async (args) => {
          out.creates.push(args)
          return {data: {}}
        }
      },
      actions: {
        listWorkflowRuns: async (args) => {
          out.listWorkflowRunsCalls.push(args)
          if (opts.listWorkflowRuns) {
            return opts.listWorkflowRuns(args)
          }
          return {data: {total_count: 0, workflow_runs: []}}
        },
        listJobsForWorkflowRun: async (args) => {
          out.jobsCalls.push(args)
          const jobs = opts.jobs ? opts.jobs(args) : []
          return {data: {jobs}}
        }
      }
    }
  }
  await sync({
    github,
    context: {repo: {owner: 'apache', repo: 'spark'}},
    core: {setFailed: (message) => out.failed.push(message)},
    env: opts.env ?? {FULL_SYNC: 'true'},
    log: {log: () => {}, error: () => {}}
  })
  return out
}

function runIdOf(check) {
  return check.output?.text ? JSON.parse(check.output.text).run_id : undefined
}

function isGuidance(check) {
  return check.status == 'completed'
    && check.conclusion == 'failure'
    && JSON.parse(check.output?.text ?? '{}').guidance === true
}

function checkCase(name, pages, expect, opts) {
  test(name, async () => {
    expect(await runScript(pages, opts))
  })
}

checkCase('waiting, requested, pending, and idle queued runs map to queued', [[
  prNode({number: 1, runs: [forkRun({id: 10, status: 'WAITING', conclusion: null})]}),
  prNode({number: 2, runs: [forkRun({id: 11, status: 'REQUESTED', conclusion: null})]}),
  prNode({number: 3, runs: [forkRun({id: 12, status: 'PENDING', conclusion: null})]}),
  prNode({number: 4, runs: [forkRun({id: 13, status: 'QUEUED', conclusion: null, runningJobs: 0})]})
]], (out) => {
  assert.deepEqual(
    out.creates.map(check => check.status),
    ['queued', 'queued', 'queued', 'queued']
  )
  assert.equal(out.jobsCalls.length, 0)
})

checkCase('queued run with a running matrix job is in progress via GraphQL', [[
  prNode({runs: [forkRun({id: 10, status: 'QUEUED', conclusion: null, runningJobs: 3})]})
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(out.creates[0].status, 'in_progress')
  assert.equal(out.jobsCalls.length, 0)
})

checkCase('an aligned queued check updates in place to in progress', [[
  prNode({
    number: 1,
    checks: [buildCheck({id: 1, runId: 10, status: 'QUEUED'})],
    runs: [forkRun({id: 10, status: 'IN_PROGRESS', conclusion: null})]
  }),
  prNode({
    number: 2,
    checks: [buildCheck({id: 2, runId: 11, status: 'QUEUED'})],
    runs: [forkRun({id: 11, status: 'QUEUED', conclusion: null, runningJobs: 1})]
  })
]], (out) => {
  assert.equal(out.creates.length, 0)
  assert.equal(out.updates.length, 2)
  assert.deepEqual(out.updates.map(u => [u.check_run_id, u.status, runIdOf(u)]), [
    [1, 'in_progress', 10],
    [2, 'in_progress', 11]
  ])
})

checkCase('an in-progress check is not downgraded to queued between stages', [[
  prNode({
    checks: [buildCheck({id: 1, runId: 10, status: 'IN_PROGRESS'})],
    runs: [forkRun({id: 10, status: 'QUEUED', conclusion: null, runningJobs: 0})]
  })
]], (out) => {
  assert.equal(out.updates.length, 0)
  assert.equal(out.creates.length, 0)
})

checkCase('completed conclusions map to accepted check-run conclusions', [[
  prNode({number: 1, runs: [forkRun({id: 10, conclusion: 'CANCELLED'})]}),
  prNode({number: 2, runs: [forkRun({id: 11, conclusion: 'TIMED_OUT'})]}),
  prNode({number: 3, runs: [forkRun({id: 12, conclusion: 'STARTUP_FAILURE'})]}),
  prNode({number: 4, runs: [forkRun({id: 13, conclusion: 'NEUTRAL'})]})
]], (out) => {
  assert.deepEqual(
    out.creates.map(check => check.conclusion),
    ['cancelled', 'timed_out', 'failure', 'failure']
  )
  assert.equal(JSON.stringify(out.creates[2]).includes('startup_failure'), false)
})

checkCase('a finished run is created finished, not queued', [[
  prNode({runs: [forkRun({id: 10})]})
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(out.creates[0].status, 'completed')
  assert.equal(out.creates[0].conclusion, 'success')
  assert.equal(runIdOf(out.creates[0]), 10)
  assert.match(out.creates[0].details_url, /\/f\/spark\/actions\/runs\/10$/)
})

checkCase('a new PR whose head has no checks yet gets its first check', [[
  prNode({rollup: false, runs: [forkRun({id: 10, status: 'IN_PROGRESS', conclusion: null})]})
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(out.creates[0].status, 'in_progress')
  assert.equal(runIdOf(out.creates[0]), 10)
  assert.equal(out.listForRefCalls.length, 0)
})

checkCase('re-attempt after the latest check completed creates a new check', [[
  prNode({
    checks: [buildCheck({id: 1, runId: 10, status: 'COMPLETED', conclusion: 'FAILURE'})],
    runs: [forkRun({id: 10, status: 'IN_PROGRESS', conclusion: null})]
  })
]], (out) => {
  assert.equal(out.updates.length, 0)
  assert.equal(out.creates.length, 1)
  assert.equal(out.creates[0].status, 'in_progress')
  assert.equal(runIdOf(out.creates[0]), 10)
})

checkCase('a newer run on the same SHA and branch wins and gets a new check', [[
  prNode({
    checks: [buildCheck({id: 1, runId: 9, status: 'COMPLETED', conclusion: 'FAILURE'})],
    runs: [forkRun({id: 10}), forkRun({id: 9, conclusion: 'FAILURE'})]
  })
]], (out) => {
  assert.equal(out.updates.length, 0)
  assert.equal(out.creates.length, 1)
  assert.equal(runIdOf(out.creates[0]), 10)
  assert.equal(out.creates[0].conclusion, 'success')
})

checkCase('only the latest of two checks for the same run is updated', [[
  prNode({
    checks: [
      buildCheck({id: 1, runId: 10, status: 'QUEUED'}),
      buildCheck({id: 2, runId: 10, status: 'IN_PROGRESS'})
    ],
    runs: [forkRun({id: 10})]
  })
]], (out) => {
  assert.equal(out.creates.length, 0)
  assert.equal(out.updates.length, 1)
  assert.equal(out.updates[0].check_run_id, 2)
  assert.equal(out.updates[0].conclusion, 'success')
  assert.equal(runIdOf(out.updates[0]), 10)
})

checkCase('an older check is left stale when the latest one is already right', [[
  prNode({
    checks: [
      buildCheck({id: 1, runId: 9, status: 'COMPLETED', conclusion: 'FAILURE'}),
      buildCheck({id: 2, runId: 10, status: 'COMPLETED', conclusion: 'SUCCESS'})
    ],
    runs: [forkRun({id: 9, conclusion: 'FAILURE'}), forkRun({id: 10})]
  })
]], (out) => {
  assert.equal(out.creates.length, 0)
  assert.equal(out.updates.length, 0)
})

checkCase('fork master gets guidance immediately even within grace and with truncated fork', [[
  prNode({
    branch: 'master',
    updatedAt: new Date().toISOString(),
    runs: [forkRun({id: 10, branch: 'master', status: 'QUEUED', conclusion: null})],
    runsTruncated: true
  })
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(isGuidance(out.creates[0]), true)
  assert.equal(out.creates[0].output.summary.includes('push a new commit'), false)
  assert.equal(out.listWorkflowRunsCalls.length, 0)
})

checkCase('fork master whose latest check is run-linked gets a new guidance check', [[
  prNode({
    branch: 'master',
    checks: [buildCheck({id: 4, runId: 10, status: 'COMPLETED', conclusion: 'SUCCESS'})],
    runs: [forkRun({id: 10, branch: 'master'})]
  })
]], (out) => {
  assert.equal(out.updates.length, 0)
  assert.equal(out.creates.length, 1)
  assert.equal(isGuidance(out.creates[0]), true)
  assert.equal(out.creates[0].details_url, undefined)
})

checkCase('a non-master guidance check links to fork Actions and tells the author to push', [[
  prNode({runs: []})
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(isGuidance(out.creates[0]), true)
  assert.match(out.creates[0].output.summary, /https:\/\/github\.com\/f\/spark\/actions/)
  assert.equal(out.creates[0].output.summary.includes('push a new commit'), true)
})

checkCase('guidance already on the SHA is left in place', [[
  prNode({
    checks: [buildCheck({id: 1, status: 'COMPLETED', conclusion: 'FAILURE', guidance: true})]
  })
]], (out) => {
  assert.equal(out.creates.length, 0)
  assert.equal(out.updates.length, 0)
  assert.equal(out.failed.length, 0)
})

checkCase('legacy action_required guidance is replaced with failure guidance', [[
  prNode({checks: [buildCheck({id: 1, status: 'COMPLETED', conclusion: 'ACTION_REQUIRED'})]})
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(isGuidance(out.creates[0]), true)
  assert.equal(out.updates.length, 0)
})

checkCase('guidance is replaced by a check for a run that appears', [[
  prNode({
    number: 1,
    checks: [buildCheck({id: 1, status: 'COMPLETED', conclusion: 'FAILURE', guidance: true})],
    runs: [forkRun({id: 10})]
  }),
  prNode({
    number: 2,
    checks: [buildCheck({id: 2, status: 'COMPLETED', conclusion: 'FAILURE', guidance: true})],
    runs: [forkRun({id: 11, conclusion: 'FAILURE'})]
  })
]], (out) => {
  assert.equal(out.creates.length, 2)
  assert.equal(runIdOf(out.creates[0]), 10)
  assert.equal(runIdOf(out.creates[1]), 11)
})

checkCase('a check whose text is not JSON does not abort the pass', [[
  prNode({
    checks: [buildCheck({id: 1, text: 'not-json', status: 'COMPLETED', conclusion: 'SUCCESS'})],
    runs: [forkRun({id: 10})]
  })
]], (out) => {
  assert.equal(out.failed.length, 0)
  assert.equal(out.creates.length, 1)
  assert.equal(runIdOf(out.creates[0]), 10)
})

checkCase('a skipped run becomes guidance immediately even within grace', [[
  prNode({
    updatedAt: new Date().toISOString(),
    runs: [forkRun({id: 10, conclusion: 'SKIPPED'})]
  })
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(isGuidance(out.creates[0]), true)
  assert.match(out.creates[0].output.summary, /skipped/)
  assert.match(out.creates[0].output.summary, /https:\/\/github\.com\/f\/spark\/actions/)
})

checkCase('other-branch and other-workflow runs are ignored', [[
  prNode({
    number: 1,
    runs: [
      forkRun({id: 10}),
      forkRun({id: 11, workflow: '.github/workflows/other.yml'}),
      forkRun({id: 12, branch: 'other'})
    ]
  }),
  prNode({
    number: 2,
    updatedAt: new Date(Date.now() - 60 * 1000).toISOString(),
    runs: [forkRun({id: 9, branch: 'master', conclusion: 'SKIPPED'})]
  })
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(out.creates[0].head_sha, SHA)
  assert.equal(runIdOf(out.creates[0]), 10)
})

checkCase('a linked check whose run later skipped gets a new guidance check', [[
  prNode({
    checks: [buildCheck({id: 1, runId: 10, status: 'IN_PROGRESS'})],
    runs: [forkRun({id: 10, conclusion: 'SKIPPED'})]
  })
]], (out) => {
  assert.equal(out.updates.length, 0)
  assert.equal(out.creates.length, 1)
  assert.equal(isGuidance(out.creates[0]), true)
  assert.equal(out.creates[0].details_url, undefined)
})

checkCase('grace window skips for 5 minutes after the last update, then writes guidance', [[
  prNode({number: 1, updatedAt: new Date(Date.now() - 4 * 60 * 1000).toISOString()}),
  prNode({number: 2, updatedAt: new Date(Date.now() - 6 * 60 * 1000).toISOString()})
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(out.creates[0].head_sha, '2'.padStart(40, '0'))
  assert.equal(isGuidance(out.creates[0]), true)
  assert.equal(out.updates.length, 0)
  assert.equal(out.failed.length, 0)
})

checkCase('in-flux heads (moved branch, deleted branch or repo) write nothing', [[
  prNode({number: 1, branchSha: 'b'.repeat(40), runs: [forkRun({id: 10})]}),
  prNode({number: 2, headRef: false}),
  prNode({number: 3, headRepo: false})
]], (out) => {
  assert.equal(out.creates.length, 0)
  assert.equal(out.updates.length, 0)
  assert.equal(out.failed.length, 0)
})

checkCase('a truncated fork page uses REST workflow runs and paginates queued jobs', [[
  prNode({
    runs: [forkRun({id: 9, conclusion: 'FAILURE'})],
    runsTruncated: true
  })
]], (out) => {
  assert.equal(out.failed.length, 0)
  assert.equal(out.listWorkflowRunsCalls.length, 1)
  assert.equal(out.listWorkflowRunsCalls[0].owner, 'f')
  assert.equal(out.listWorkflowRunsCalls[0].repo, 'spark')
  assert.equal(out.listWorkflowRunsCalls[0].workflow_id, 'build_main.yml')
  assert.equal(out.listWorkflowRunsCalls[0].head_sha, SHA)
  assert.equal(out.listWorkflowRunsCalls[0].branch, 'feature')
  assert.equal(out.jobsCalls.length, 2)
  assert.equal(out.jobsCalls[0].owner, 'f')
  assert.equal(out.jobsCalls[0].repo, 'spark')
  assert.equal(out.jobsCalls[0].filter, 'latest')
  assert.equal(out.jobsCalls[0].per_page, 100)
  assert.equal(out.jobsCalls[0].page, 1)
  assert.equal(out.jobsCalls[1].page, 2)
  assert.equal(runIdOf(out.creates[0]), 12)
  assert.equal(out.creates[0].status, 'in_progress')
}, {
  listWorkflowRuns: () => ({data: {total_count: 1, workflow_runs: [{
    id: 12, status: 'queued', conclusion: null, path: 'other', head_branch: 'feature'
  }]}}),
  jobs: ({page}) => page == 1
    ? Array.from({length: 100}, () => ({status: 'queued'}))
    : [{status: 'in_progress'}]
})

checkCase('a truncated fork page with only completed jobs stays queued', [[
  prNode({runsTruncated: true})
]], (out) => {
  assert.equal(out.failed.length, 0)
  assert.equal(out.jobsCalls.length, 1)
  assert.equal(out.creates[0].status, 'queued')
}, {
  listWorkflowRuns: () => ({data: {total_count: 1, workflow_runs: [{
    id: 12, status: 'queued', conclusion: null, head_branch: 'feature'
  }]}}),
  jobs: () => [{status: 'completed'}, {status: 'queued'}]
})

checkCase('a truncated fork page whose REST search contradicts GraphQL fails', [[
  prNode({
    runs: [forkRun({id: 9, conclusion: 'FAILURE'})],
    runsTruncated: true
  })
]], (out) => {
  assert.equal(out.creates.length, 0)
  assert.equal(out.updates.length, 0)
  assert.equal(out.failed.length, 1)
}, {
  listWorkflowRuns: () => ({data: {total_count: 0, workflow_runs: []}})
})

checkCase('a truncated Build-check page uses REST check-runs before deciding', [[
  prNode({
    checks: [buildCheck({id: 1, runId: 10, status: 'COMPLETED', conclusion: 'FAILURE'})],
    checksTruncated: true,
    runs: [forkRun({id: 10})]
  })
]], (out) => {
  assert.equal(out.failed.length, 0)
  assert.equal(out.listForRefCalls.length, 1)
  assert.equal(out.listForRefCalls[0].owner, 'apache')
  assert.equal(out.listForRefCalls[0].repo, 'spark')
  assert.equal(out.listForRefCalls[0].check_name, 'Build')
  assert.equal(out.listForRefCalls[0].filter, 'latest')
  assert.equal(out.listForRefCalls[0].app_id, 15368)
  assert.equal(out.updates.length, 0)
  assert.equal(out.creates.length, 0)
}, {
  listForRef: () => ({data: {total_count: 1, check_runs: [{
    id: 8,
    status: 'completed',
    conclusion: 'success',
    output: {text: JSON.stringify({owner: 'f', repo: 'spark', run_id: 10})}
  }]}})
})

checkCase('failed or still-truncated REST fallbacks write nothing and fail', [[
  prNode({number: 1, runsTruncated: true}),
  prNode({number: 2, runsTruncated: true}),
  prNode({number: 3, checksTruncated: true, runs: [forkRun({id: 10})]}),
  prNode({number: 4, checksTruncated: true, runs: [forkRun({id: 10})]})
]], (out) => {
  assert.equal(out.creates.length, 0)
  assert.equal(out.updates.length, 0)
  assert.equal(out.failed.length, 1)
  assert.match(out.failed[0], /#1, #2, #3, #4/)
}, {
  listWorkflowRuns: ({head_sha}) => {
    if (head_sha == SHA) {
      const err = new Error('Not Found')
      err.status = 404
      throw err
    }
    return {data: {total_count: 2, workflow_runs: [{
      id: 12, status: 'completed', conclusion: 'success', head_branch: 'feature'
    }]}}
  },
  listForRef: ({ref}) => {
    if (ref == String(3).padStart(40, '0')) {
      throw new Error('unavailable')
    }
    return {data: {total_count: 2, check_runs: [{
      id: 8, status: 'completed', conclusion: 'success', output: {text: null}
    }]}}
  }
})

checkCase('a non-completed update GitHub does not apply is replaced by a new check', [[
  prNode({
    checks: [buildCheck({id: 1, runId: 10, status: 'IN_PROGRESS'})],
    runs: [forkRun({id: 10})]
  })
]], (out) => {
  assert.equal(out.updates.length, 1)
  assert.equal(out.creates.length, 1)
  assert.equal(out.creates[0].conclusion, 'success')
  assert.equal(out.failed.length, 0)
}, {updateImpl: () => ({data: {status: 'completed', conclusion: 'failure'}})})

checkCase('a write error on one PR does not stop the next', [[
  prNode({number: 1, checks: [buildCheck({id: 1, runId: 10})], runs: [forkRun({id: 10})]}),
  prNode({number: 2, runs: [forkRun({id: 20})]})
]], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(runIdOf(out.creates[0]), 20)
  assert.equal(out.failed.length, 1)
  assert.match(out.failed[0], /#1\b/)
  assert.equal(/#2\b/.test(out.failed[0]), false)
}, {updateImpl: () => { throw new Error('boom') }})

checkCase('quick sync stops at the lookback and does not read the next page', [
  [
    prNode({number: 1, updatedAt: new Date(Date.now() - 6e5).toISOString(),
      runs: [forkRun({id: 10})]}),
    prNode({number: 2, runs: [forkRun({id: 20})]})
  ],
  [prNode({number: 3, runs: [forkRun({id: 30})]})]
], (out) => {
  assert.equal(out.graphql.length, 1)
  assert.equal(out.creates.length, 1)
  assert.equal(runIdOf(out.creates[0]), 10)
}, {env: {FULL_SYNC: 'false'}})

checkCase('full sync reads every page', [
  [prNode({number: 1, runs: [forkRun({id: 10})]})],
  [prNode({number: 2, runs: [forkRun({id: 20})]})]
], (out) => {
  assert.equal(out.graphql.length, 2)
  assert.equal(out.creates.length, 2)
})

checkCase('duplicate PRs or shared head SHAs only sync once per pass', [
  [
    prNode({number: 1, headOid: SHA, runs: [forkRun({id: 10})]}),
    prNode({number: 2, headOid: SHA, runs: [forkRun({id: 10})]})
  ],
  [prNode({number: 1, headOid: SHA, runs: [forkRun({id: 10})]})]
], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(out.failed.length, 0)
})

checkCase('a GraphQL page error reports PR listing stopped after syncing earlier pages', [
  [prNode({number: 1, runs: [forkRun({id: 10})]})],
  [prNode({number: 2, runs: [forkRun({id: 20})]})]
], (out) => {
  assert.equal(out.creates.length, 1)
  assert.equal(runIdOf(out.creates[0]), 10)
  assert.equal(out.failed.length, 1)
  assert.match(out.failed[0], /PR listing stopped: graphql down/)
}, {graphqlErrorAt: 1})

checkCase('GraphQL query filters suites by appId only and checkRuns by latest Build', [[
  prNode({runs: [forkRun({id: 10})]})
]], (out) => {
  const query = out.graphql[0]
  const suiteFilters = [...query.matchAll(/checkSuites\([^)]*\)/g)].map(m => m[0])
  assert.equal(suiteFilters.length, 2)
  for (const filter of suiteFilters) {
    assert.match(filter, /filterBy:\s*\{appId:\s*\$appId\}/)
    assert.equal(filter.includes('checkName'), false)
  }
  const compact = query.replace(/\s+/g, ' ')
  assert.equal(
    compact.includes('checkRuns(first: 1, filterBy: { checkName: "Build", checkType: LATEST })'),
    true
  )
  assert.equal(
    compact.includes(
      'runningJobs: checkRuns(first: 1, filterBy: { checkType: LATEST, status: IN_PROGRESS })'
    ),
    true
  )
})
