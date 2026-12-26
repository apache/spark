# Testing

## Test modes

Tests exercise the single-pass resolver in two modes.

### Tentative mode: the default in tests

- `ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY` defaults to `Utils.isTesting`. Thus a test
  runs a plan that `ResolverGuard` accepts before and after preprocessing through single-pass.
- Tentative mode has precedence over dual-run. Dual-run takes effect only when
  `spark.sql.analyzer.singlePassResolver.enabled` and
  `spark.sql.analyzer.singlePassResolver.enabledTentatively` are both `false`.
- When single-pass succeeds, the single-pass plan is the result. There is no comparison with
  fixed-point.
- After a single-pass failure, which includes an `ExplicitlyUnsupportedResolverFeature`,
  fixed-point runs, and its result is the result. Thus a green tentative-mode run does not prove
  parity.
- `ANALYZER_SINGLE_PASS_RESOLVER_EXPOSE_RESOLVER_GUARD_FAILURE` also defaults to
  `Utils.isTesting`. Thus an exception in the guard fails the query, and it is not an ordinary
  guard rejection.

### Dual-run mode: the parity check

- Set `spark.sql.analyzer.singlePassResolver.enabledTentatively=false` and
  `spark.sql.analyzer.singlePassResolver.dualRunWithLegacy=true`.
- A plan that `ResolverGuard` accepts before and after preprocessing enters dual-run.
  `HybridAnalyzer` runs fixed-point and single-pass, compares their output schemas and logical
  plans, and returns the fixed-point result.
- `ANALYZER_DUAL_RUN_SAMPLE_RATE` is `1.0` in tests, so each accepted plan enters dual-run.
- A mismatch or an asymmetric failure raises `HYBRID_ANALYZER_EXCEPTION`.
- Exception: for an `ExplicitlyUnsupportedResolverFeature`, dual-run returns the fixed-point
  result.

When a change can affect a plan that `ResolverGuard` accepts, run the same focused feature
tests in both modes. Verification is complete when both runs pass. A green tentative-mode run
never replaces a dual-run failure.

## What to Test When Adding Features

These rules apply to the tests of a single-pass change in this package, also when the test file
is in a different module.

| Behavior needing coverage | Test location |
|---|---|
| SQL semantics, analyzed plans, or analysis errors | Existing `SQLQueryTestSuite` golden family; an analyzer-pinned file or section only as a last resort (see [Analyzer-pinned golden files](#analyzer-pinned-golden-files)) |
| API-constructed DataFrame plans | Existing DataFrame golden family in `python/pyspark/sql/tests/df_golden/`; use native DataFrame APIs |
| Guard acceptance or rejection | Relevant existing guard suite, such as `ResolverGuardSuite` |
| Fallback, including explicitly unsupported features | `HybridAnalyzerSuite` or `ExplicitlyUnsupportedResolverFeatureSuite` |
| Integration behavior neither golden framework exercises | Existing integration suite |
| Internal state or routing machinery unobservable through goldens | Existing owning suite |

1. **Use existing coverage first.** Add a test only for distinct behavior that has no coverage. A
   changed resolver or feature flag does not make a new test necessary. Most feature coverage
   belongs in goldens. Cover the distinct SQL paths and DataFrame paths, but do not duplicate
   full matrices. When existing coverage proves the contract, run it in both test modes and add
   no case.
2. **Do not create feature-specific suites.** Put guard cases and fallback cases only in their
   owning suites in the table. An ordinary invalid-SQL error stays golden coverage. Do not create
   these:
   - A feature resolver suite (`<Feature>ResolverSuite` or an equivalent with a different name).
   - An analyzer-mode subclass.
   - A duplicate feature case in an existing resolver suite.
   - A per-feature dual-run test.
3. **An ordinary feature test inherits the analyzer configuration.** Do not override analyzer
   selection, feature, guard, fallback, or exposure flags. This applies to direct overrides and
   to overrides through helpers, fixture wrappers, subclasses, or golden directives.
   - A dedicated infrastructure test can configure the machinery that it tests.
   - An analyzer-pinned golden file or section selects its analyzer with the lines that
     "Analyzer-pinned golden files" gives. Those are the only analyzer directives in a golden
     file.

For assertions on emitted text and for new test helpers, obey "Assertions" in
`../../.agents/testing.md`.

## Analyzer-pinned golden files

By default, one shared `.sql` input covers both analyzers. A golden file, or a section of one,
can pin one analyzer. A pin makes the two analyzers permanently take different paths for those
queries. It is a last resort.

### When a pin is permitted

Do these steps in sequence:

1. Try to fix the difference on the single-pass side. Single-pass must give the same output as
   fixed-point, but it can use its own strategy.
2. Sometimes the fixed-point plan is different only because of the fixed-point iteration order:
   a cast settles, or an alias materializes. If the plans are semantically equivalent, do not
   change single-pass to copy that artifact. Do not add logic that depends on incidental
   properties, such as the presence of a `Cast` or a specific alias name.
3. Show the mismatch to the user. Recommend a fix of the fixed-point analyzer, so that both
   analyzers have one golden.
4. Add a pin only if the user declines that fix and approves the pin. The difference must be
   proven harmless: identical results, and no failure on either side.

Never use a pin to hide a difference that can change a result or raise an error. That is a bug.
Fix it on the single-pass side. The only exception is an intended divergence: the user decided
that single-pass does not copy a fixed-point bug (see "Match legacy behavior" in
`../../AGENTS.md`). Then the pin records the two behaviors, and its comment says so.

A fallback is never the answer to a plan mismatch. See "Coverage" in
[coding-conventions.md](coding-conventions.md).

### How to pin

To run a full file with the fixed-point analyzer only, start it with a comment and two `--SET`
lines:

```sql
-- <What differs, and why the difference is harmless or intended.>
--SET spark.sql.analyzer.singlePassResolver.enabledTentatively=false
--SET spark.sql.analyzer.singlePassResolver.dualRunWithLegacy=false
```

- To pin a section of a file, put the same two confs in `SET` statements before the section and
  in `RESET` statements after it. Put the comment before the `SET` statements.
- Move only the queries that differ into the pinned file or section. Keep the other queries
  unpinned.
- The comment explains the artifact and why the difference stays. Include the evidence:
  identical results and the same success or error behavior.
- Regenerate the outputs of each changed file and review each diff.

## Debugging Dual-Run Divergences

When `HYBRID_ANALYZER_EXCEPTION` occurs, do this procedure. The verification rules and evidence
rules in `../../AGENTS.md` ("Rules for all work in this package") apply to each step.

**1. Identify the sub-class.** The error class tells you where the bug is:

| Sub-class | Meaning | What to read |
|---|---|---|
| `SINGLE_PASS_FAILED_FIXED_POINT_SUCCEEDED` | Single-pass threw, legacy succeeded | The wrapped `cause` chain |
| `FIXED_POINT_FAILED_SINGLE_PASS_SUCCEEDED` | Legacy threw, single-pass succeeded (over-acceptance) | The single-pass plan |
| `OUTPUT_SCHEMA_COMPARISON_MISMATCH` | Schemas differ | Both schemas |
| `LOGICAL_PLAN_COMPARISON_MISMATCH` | Plan structure differs | Both plan strings |

**2. Get a minimal repro.**

- At runtime, the `ExtendedAnalysisException` carries the single-pass exception on its
  `.getCause` chain. This is the "wrapped cause" in the table.
- Serialization loses the cause. A golden keeps only `messageParameters`, and
  `SQLQueryTestSuite` formats its expected-and-actual diff with the same serializer. Thus the
  cause is not visible in the test log.
- For a temporary diagnosis, write a programmatic `QueryTest with SharedSparkSession` repro.
  Catch the live exception in dual-run mode, and walk `.getCause` to print each wrapped
  throwable. Remove the repro after the debug session.
- For a single-pass unit-level repro without SQL, use the `testDualRun` helper of
  `HybridAnalyzerSuite`.

**3. Enable the rule logs temporarily.** In dual-run mode both analyzers run. Set these three
confs in a diagnostic repro, and remove the overrides after that:

```scala
withSQLConf(
  SQLConf.PLAN_CHANGE_LOG_LEVEL.key -> "ERROR",            // operator-level rule deltas
  SQLConf.EXPRESSION_TREE_CHANGE_LOG_LEVEL.key -> "ERROR", // expression tree changes
  SQLConf.NAME_RESOLUTION_LOG_LEVEL.key -> "ERROR"         // name resolution events
) { ... }
```

- Both analyzers emit `PLAN_CHANGE_LOG_LEVEL`: the `PlanChangeLogger` of legacy and the
  `PlanLogger` of single-pass. You can compare the two streams directly.
- Only the single-pass `PlanLogger` emits `EXPRESSION_TREE_CHANGE_LOG_LEVEL` and
  `NAME_RESOLUTION_LOG_LEVEL`. They show what single-pass did at the divergence.
- Select the log that fits the divergence: the name-resolution log for `UNRESOLVED_COLUMN`, the
  expression-tree log for type-coercion or alias differences, the plan-change log for
  operator-shape differences.
- Compare the two plan-change streams side by side. Read the single-pass expression-tree stream
  and name-resolution stream. This is much more exact than a comparison of plan strings
  by eye.

**4. Fix on the single-pass side only.** Compare the single-pass cause with what legacy did at
that point. Single-pass must match the output of legacy, but it can select its own strategy.
Design a preprocess step if the issue is the resolution order. Do not fix a divergence with a
fallback, a guard rejection, or a disabled flag. If the difference is only a harmless
fixed-point artifact, obey [Analyzer-pinned golden files](#analyzer-pinned-golden-files).
