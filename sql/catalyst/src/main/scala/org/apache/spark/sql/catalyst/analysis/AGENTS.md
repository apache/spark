# Catalyst Analysis

The Spark SQL analyzer changes the unresolved logical plan from the parser into a resolved,
type-checked plan for the optimizer. This package has two analyzers: the fixed-point analyzer (the
rules in this directory) and the single-pass resolver in `resolver/`. For work in `resolver/`, also
read `resolver/AGENTS.md`.

## Rules for all work in this package

Verification:

- After the root pre-flight checks, verify a failing test, CI failure or runtime error before you
  analyze it. Run the repro. For a CI failure, follow the root CI-failure runbook. Source
  inspection is not verification. Write no analysis before the verification.
- The repro output, or for a CI failure the annotations and failed-step logs, must be in the
  conversation before you read source, analyze the bug, or propose a fix.
- Start a bug-fix plan with `## Repro`: the exact command and the observed output. A plan without
  a repro is invalid. Say so and ask.
- Cite `Evidence: <file:line | tool output | log URL>` before a root cause or a plan. Label other
  claims `UNVERIFIED - speculation`. Hedges (*likely*, *probably*, *the issue is*, *this means
  that*, *presumably*, *seems to*) need that evidence.
- Report a partial sweep as partial ("checked 4 of 17").
- A *regression* worked before. A *correctness issue* is wrong against the specification or the
  documented behavior. Verify that the prior behavior was correct before you call a failure a
  regression.
- Bisect only a verified regression. Do not bisect a day-zero correctness issue.

Behavior and design:

- Match legacy behavior. Do not match legacy bugs. If a fixed-point rejection looks like an
  artifact, tell the user. If you are not sure, ask. To copy a legacy bug is worse than to ask.
- Include single-pass resolver support for a new analyzer feature or fix in the same PR. A
  fallback or a guard rejection is not support.
- Do not add or broaden a production use of `ExplicitlyUnsupportedResolverFeature` without the
  explicit approval of the user. See `resolver/AGENTS.md`.
- Reject a syntax constraint in the parser when the parser can find it. Do not defer it to
  analysis.
- An analyzer rule that replaces a plan node must copy its tags with `copyTagsFrom` or
  `mergeTagsFrom`.
- In single-pass code, use `IdentifierMap` for a keyed or repeated name lookup. Fixed-point code
  and shared helpers also run with `spark.sql.caseSensitive=true`, so they match names with
  `conf.resolver`. Never compare lowercased strings.
- Do not use inline comments, inline imports, or abbreviated identifiers in new and changed Scala
  code here.
- Fix the component that owns the broken contract. Do not add an analyzer workaround for a
  consumer bug.
- Put feature policy, rewrites and state in feature-owned files. Generic dispatch, registries and
  contexts keep routing only.
- Put a new guard or validation above the dispatch, so that it covers each arm. A new computed
  fact must reach each consumer.
- Do not add repeated scans, copies, or unused eager work to a hot path. Size the work for about
  10,000 output columns.
- Handle an `Option` with an explicit `Some`/`None` match. Do not use `map`, `fold`, `foreach`, or
  `toSeq` on it.
- A fixed-point rule must converge. Do not make a new `Alias` or `ExprId` for the same fragment
  on each iteration.
- Each mechanism in a fix needs its own failing case. Remove code that no case needs.
- A killswitch must gate every code path.

Tests:

- Prefer golden file tests to Scala suites.
- A major analyzer change must have SQL golden tests and Python DataFrame API golden tests.
- A new feature that the DataFrame API can build must have classic DataFrame coverage and Spark
  Connect DataFrame coverage. A golden SQL test is not classic DataFrame coverage.
- Regenerate the Python DataFrame golden outputs (`.py.out`) one module at a time. Never edit them
  by hand.
- An assertion on emitted text must compare the full string. Never use `contains`, `startsWith`,
  `endsWith`, regex, or substring checks.
- A new test helper must explain why the existing helpers are not sufficient.
- A test input must fail when you revert the fix.

Review:

- In a PR review, report only defects that the diff introduces. Anchor each finding to a changed
  line. Merge findings that have the same cause and fix.

## Read before acting

- Architecture and the flow of each analyzer: `.agents/architecture.md`.
- Scala changes here (comments, names, `IdentifierMap`, ownership, cost, fixes and flags):
  `.agents/coding-conventions.md`.
- Tests (policy, classic and Spark Connect coverage, assertions): `.agents/testing.md`.
- Debugging (fixed-point or parser issues, Spark Connect plan IDs, bisect,
  `HYBRID_ANALYZER_EXCEPTION`): `.agents/debugging.md`.
