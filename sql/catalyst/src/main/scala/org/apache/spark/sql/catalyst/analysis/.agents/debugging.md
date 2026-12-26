# Debugging

The sequence is always the same:

1. Reproduce the failure.
2. Bisect, but only for a regression.
3. Find the root cause.

## Debugging a fixed-point analyzer issue

The common bug classes and their sources:

- **Expression ID issues.** IDs are assigned incorrectly or duplicated. This is frequent in the
  fixed-point model. Single-pass (`ExpressionIdAssigner`) removes this class.
- **Rule-order regressions.** A change of the rule order causes regressions.
- **Nested views and large plans.** The `ResolveRelations` rule runs the analyzer recursively for
  each view body. The long-term fix is the single-pass resolver.
- **DataFrame plans differ by client.** Spark Connect sends unresolved plans and resolves columns
  by plan ID. Classic Spark analyzes each DataFrame eagerly, so its plans carry expression IDs
  that an earlier analysis assigned.
- **ANSI mode.** ANSI mode is on by default (`spark.sql.ansi.enabled`). A query can fail with ANSI
  mode and pass without it because of stricter casts.

To see the rule transformations of the fixed-point analyzer, enable plan-change logging in a
temporary repro, and remove the override before you commit:

```scala
withSQLConf(SQLConf.PLAN_CHANGE_LOG_LEVEL.key -> "ERROR") { ... } // operator-level rule deltas
```

- The fixed-point analyzer emits only `PLAN_CHANGE_LOG_LEVEL`, through its `PlanChangeLogger`.
- Only the `PlanLogger` of the single-pass resolver emits the expression-tree log
  (`EXPRESSION_TREE_CHANGE_LOG_LEVEL`) and the name-resolution log (`NAME_RESOLUTION_LOG_LEVEL`).
  `PlanLogger` also emits its own plan-change stream.
- To compare the two analyzers, set all three confs in a temporary dual-run repro, and remove the
  overrides before you commit. See "Dual-run divergence" below.

## Debugging a parser issue

ANTLR generates the parser from
`sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBase{Lexer,Parser}.g4`.
`AstBuilder.scala` and `SparkSqlParser.scala` convert the parse tree to an unresolved plan. The
error classes are `PARSE_SYNTAX_ERROR` (grammar mismatch), `PARSE_EMPTY_STATEMENT`, and
`UNSUPPORTED_FEATURE.*` and `INVALID_SQL_SYNTAX.*` (the grammar parsed, but `AstBuilder` rejected
the statement). There are three categories:

- **Grammar mistakes (`.g4`).** The generated code reports `PARSE_SYNTAX_ERROR`. Trace the rule
  hierarchy from `statement` down. Check the token order and missing alternatives.
- **AstBuilder problems.** A `visit*` method throws `UNSUPPORTED_FEATURE.*` or
  `INVALID_SQL_SYNTAX.*`. The grammar parsed, but `AstBuilder` rejects the combination.
- **An error that is in the analyzer.** Validation moved between the parser and the analyzer
  across versions, so an analyzer error can look like a parser regression. The signs: the error
  class does not start with `PARSE_*`, or the stack includes `Analyzer` or `CheckAnalysis`.

Parser test suites: `ErrorParserSuite`, `ExpressionParserSuite`, `PlanParserSuite`,
`DDLParserSuite` (catalyst), `QueryParsingErrorsSuite`, `SparkSqlParserSuite` (core). Validate a
syntax constraint in the parser when the parser can find it. Do not defer to the analyzer what
the parser can reject.

## Spark Connect plan IDs

- In Spark Connect, `SparkConnectPlanner` sets a `PLAN_ID_TAG` (`Long`) on each plan node. An
  `UnresolvedAttribute` carries the plan ID of its node, and the analyzer uses these IDs to
  resolve columns.
- If a rule replaces a node and does not copy the tag, a later reference to a column of that
  DataFrame can fail to resolve.
- When a rule replaces a node, copy the tags with `copyTagsFrom` or `mergeTagsFrom`.
- For an issue that only Spark Connect shows, write the regression test in
  `ClientE2ETestSuite`.
- Key files: `LogicalPlan.scala` (`PLAN_ID_TAG`), `SparkConnectPlanner.scala`, `TreeNode.scala`,
  `Analyzer.scala`.

## Bisecting a regression

Bisect only a regression: behavior that worked before and is broken now. A day-0 bug has no good
commit to bisect against. For a regression in a maintenance release, bisect on its `branch-X.Y`.
Before `git bisect`, decrease the candidates to the commits that touch the relevant files:

```bash
git log --oneline --format="%h %cd %s" --date=iso <good>..<bad> -- \
  sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/ \
  sql/api/src/main/antlr4/ sql/connect/
```

Then run `git bisect start`, `bisect new <failing>`, `bisect old <working>`, and
`bisect run bash -c '<test command>'`.

## Dual-run divergence (`HYBRID_ANALYZER_EXCEPTION`)

When dual-run reports a divergence, obey "Debugging Dual-Run Divergences" in
`../resolver/.agents/testing.md`. That section owns the full procedure: the sub-class, the
`.getCause` minimal repro, the three rule logs, and the fix on the single-pass side.
