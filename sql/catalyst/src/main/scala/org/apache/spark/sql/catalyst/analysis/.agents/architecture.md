# Architecture

## Fixed-point analyzer (legacy)

`Analyzer.scala` defines an ordered list of rule `Batch`es (`Substitution`, `Resolution`,
`Post-Hoc Resolution`, `Cleanup` and others). Each batch runs its rules to a fixed point
(`fixedPoint`) or one time (`Once`). A rule matches a plan fragment and rewrites it. The loop
repeats until the plan stops changing. Validation is post-hoc: `CheckAnalysis.scala` runs after
resolution converges.

This model is simple, but it is slow and fragile:

- The rule order matters.
- Expression IDs can be assigned incorrectly or duplicated.
- Nested views cause recursive analyzer invocations. The `ResolveRelations` rule runs the analyzer
  again for each view body, through `ViewResolution.resolve`.

The key state is in `ThreadLocal[AnalysisContext]` (`object AnalysisContext`).

The main areas of this package:

| Area | Files |
|---|---|
| Rule driver + context | `Analyzer.scala`, `CheckAnalysis.scala`, `package.scala` |
| Relations / catalog / metadata | `RelationResolution.scala`, `ResolveCatalogs.scala`, `DeduplicateRelations.scala`, `ViewResolution.scala`, `view.scala` |
| Functions | `FunctionRegistry.scala`, `FunctionResolution.scala`, `higherOrderFunctions.scala`, `LambdaBinder.scala` |
| References / columns | `ColumnResolutionHelper.scala`, `ResolveReferencesIn*.scala`, `ResolveLateralColumnAliasReference.scala`, `VariableResolution.scala` |
| Type coercion | `TypeCoercion*.scala`, `AnsiTypeCoercion.scala`, `*TypeCoercion.scala`, `DecimalPrecision*.scala`, `CollationTypeCoercion.scala` |
| CTE / identifiers / parameters | `CTESubstitution.scala`, `ResolveWithCTE.scala`, `ResolveIdentifierClause.scala`, `parameters.scala`, `ResolveSetVariable.scala` |
| Plan-shape transforms | `PivotTransformer.scala`, `UnpivotTransformer.scala`, `GroupingAnalyticsTransformer.scala`, `TimeWindowResolution.scala`, `WindowResolution.scala`, `ResolveUnion.scala` |
| DML / commands | `Rewrite*.scala`, `ResolveRowLevelCommand*.scala`, `TableOutputResolver.scala` |
| Validation / streaming | `ValidateSubqueryExpression.scala`, `UnsupportedOperationChecker.scala`, `Streaming*.scala` |
| Unresolved nodes | `unresolved.scala`, `v2ResolutionPlans.scala` |
| Single-pass resolver | `resolver/` (see `resolver/AGENTS.md`) |

## Single-pass resolver

The single-pass resolver is in `resolver/`. It must produce the same resolved logical plan as the
fixed-point analyzer: a different strategy, identical output. It resolves the plan bottom-up in
one pass. An upper node depends on lower nodes that are fully resolved and validated. Thus most
validation runs inline, and there is no `CheckAnalysis` step. The single-pass resolver keeps
state structures (`NameScope`, `ExpressionIdAssigner`, context stacks) for O(1) lookups. After
the main pass, a plan rewriter and, unless internal confs disable them, a validator and post-hoc
checks traverse the resolved plan.

`HybridAnalyzer` selects the analyzer from the configuration and the plan. `ResolverGuard`
decides if single-pass can resolve a plan. An unsupported plan goes to the fixed-point analyzer.
For the modes and the full flow, see `resolver/.agents/architecture.md`.
