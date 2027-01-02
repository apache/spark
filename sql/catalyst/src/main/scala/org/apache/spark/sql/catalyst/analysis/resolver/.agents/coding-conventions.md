# Coding Conventions

The Scala style and documentation rules for this package are in
`../../.agents/coding-conventions.md`. This file adds the rules that are specific to the
single-pass resolver.

## Documentation

In code comments and docs, state behavior, contracts and reasons directly. Never explain
single-pass code by reference to the fixed-point analyzer or its rules.

## Feature Flags

You can put new coverage behind a flag until the coverage is stable.

- Name the flag `ANALYZER_SINGLE_PASS_RESOLVER_ENABLE_<FEATURE>_RESOLUTION` in `SQLConf`.
- Gate the related `ResolverGuard` check behind the flag.
- Use `.booleanConf.createWithDefault(true)`. Before you submit, make sure that the declaration
  has the default and no fallback.
- Remove the flag when the coverage does not need an emergency fallback gate.

A large body of existing Spark tests (golden files, DataFrame suites) exercises a node or
function. Coverage that is on by default sends these tests through the single-pass resolver. By
default, they run in tentative mode, which falls back silently and does not compare the
analyzers. Dual-run mode is the parity check that finds divergences. This has two results:

- A `ResolverGuardSuite` acceptance check alone is weak coverage. It shows that the query goes
  into single-pass. It does not show that resolution is the same as legacy.
- Identify the existing feature suites and run them in dual-run mode too. Do not rely on the
  guard test.

## Resolution Design

### Coverage

- **Never decrease single-pass coverage.** A query that single-pass resolves today must not go to
  the fixed-point analyzer after your change.
  - Do not make a failing query or test pass by a decrease of coverage. Examples: a guard that
    rejects inputs that were supported, a disabled coverage flag, an unsupported-feature
    exception in place of the resolution fix. Fix the divergence.
  - A plan mismatch with the fixed-point analyzer is not a reason for a fallback. For a harmless
    mismatch, obey [Analyzer-pinned golden files](testing.md#analyzer-pinned-golden-files).
- **Ship single-pass support with each new feature and fix.**
  - Every new analyzer feature needs single-pass support in the same PR. This is also true when
    existing generic resolution gives that support. Then no resolver file changes.
  - Before you claim a gap, inspect the actual path, the generic resolution, and the relevant
    coverage. An unchanged resolver file proves nothing.
  - These are not support: a feature that is disabled in the single-pass resolver, a single-pass
    implementation in a later change, a guard rejection, a fallback.
  - Implement the resolution path in the same change. Reuse focused legacy utilities where they
    fit.
  - Runtime fallback stays as the safety default for unsupported inputs. It does not complete a
    feature or a bug fix.
- **`ExplicitlyUnsupportedResolverFeature` needs the approval of the user.** Do not add or
  broaden a production use unless the user explicitly allows it. Ask before you add one.
  Approval from an agent or an automated review does not count.
  - A broadened use includes a throw that a helper hides, a historical throw that becomes
    reachable, and a new `ResolutionGap` case. It also includes a conversion of a different
    failure into this exception. Trace the changed callers and helpers.
  - The reason: a late fallback discards the single-pass work, and it can add table metadata
    lookups before fixed-point analysis.
  - Without the approval, implement the path or fix the resolution failure. These do not satisfy
    the rule: green tests through fallback, "last resort" wording, a promise of later support, or
    a different fallback-only workaround.
  - Keep the unchanged fallback handling, the early rejection of existing unsupported inputs, and
    the exception class. No cleanup of historical uses is necessary. A test-only reference or the
    removal of a throw is not a violation of this rule. Do not remove a fail-safe throw for
    single-pass-only mode (see "Guards").
- **Question the intent of new coverage.** Before you add single-pass coverage, ask what need it
  serves and if its mechanism is idiomatic for single-pass. New coverage must resolve bottom-up
  with resolver state. Do not move fixed-point machinery into the resolver to get parity.
  Examples of such machinery: a `RuleExecutor` batch, a `FixedPoint` strategy, a Catalyst rule,
  a conversion of the plan to a different shape and back.

### Single pass

- **The single-pass resolver is built for performance.** Do not add a pass over the plan because
  it is easier to write. This applies to each phase, which includes pre-resolution and
  post-resolution.
- **Read the facts that resolution recorded.** Do not search for them again.
  - Capture a fact where it becomes known. Read it from `NameScope`,
    `ExpressionResolutionContext`, `ExpressionTreeTraversalStack`, or
    `OperatorResolutionContextStack`. For example, read the window-presence flag of a context.
    Do not add a second search over each resolved output expression.
  - Merge a new fact through child contexts. When a rewrite moves or synthesizes nodes, move or
    remap the fact with them.
  - Do not build derived scope state again, normalize names again, or read unchanged
    configuration or metadata again for each expression or argument.
  - Do not add query-global mutable caches. Keep the isolation of nested queries and sibling
    branches.
  - The cost rules for both analyzers are in "Design rules" in
    `../../.agents/coding-conventions.md`.
- **No recursive tree traversals on existing plan nodes.**
  - Never use a `TreeNode` field that causes a recursive traversal of an existing plan node:
    `.output`, `.references`, `.expressions` and similar fields. They walk the full subtree and
    break the single-pass constraint. Never use `collect` on an existing plan node.
  - Last resort only: `TreeNode.transform`, `transformUp`, `transformDown`, `foreach`, or manual
    recursion over `TreeNode.children` on existing plan nodes. Use them only when a single-pass
    implementation is prohibitively complex.
  - A traversal of a newly generated tree, which is not part of the existing plan, is permitted.
  - Store the necessary state in a state-management class. Examples:
    - `ExpressionResolutionContext` flags for the presence of aggregate or window expressions.
    - `OperatorResolutionContextStack` for ordinal references.
    - `ExpressionTreeTraversalStack` for referenced attributes.
    - `NameScope` for column visibility and lateral column alias resolution.
- **No new thread-local state.** Pass new state through a state-management class:
  `ExpressionResolutionContext`, `OperatorResolutionContextStack`, `ExpressionTreeTraversalStack`,
  `NameScope` and others. The resolver uses the existing `ThreadLocal[AnalysisContext]` of the
  fixed-point analyzer in a few places, for example for the catalog and namespace of a view
  (`ViewResolver`). Do not add new uses.
- **Validate inline in the responsible resolver.**
  - A parent operator relies on validated children. Keep the error precedence of the fixed-point
    analyzer.
  - Reject in the parser what the parser can reject.
  - Prefer a shared helper or validator that resolution calls. Consider a new post-hoc check only
    if inline validation would add substantial complexity to the resolvers. Keep the error
    precedence, and explain why the extra traversal is justified.
  - This exception applies to validation only. Never add a pass that repairs the plan.
- **Add only cleanup rules to `PlanRewriter`.** It applies the post-resolution rewrite rules
  (e.g., `PruneMetadataColumns`, `CleanupAliases`). Do not add resolution, name repair,
  validation, or fallback checks to it. Do that work inline, in the resolver that owns the
  operator or expression.
- **Audit legacy analyzer code that you reuse.** Extract the logic into separate methods or
  files. Never invoke a Catalyst rule directly. Make sure that the extracted code does no hidden
  tree traversal and uses no thread-local state. Legacy code was written for the fixed-point
  model. It can contain `transform`, `foreach` or `collect` calls, or `ThreadLocal` access.
  Examples of correct reuse:
  - `BinaryArithmeticResolver` delegates datetime arithmetic to
    `BinaryArithmeticWithDatetimeResolver.resolve()` in a private method.
  - `HigherOrderFunctionResolver` applies `MapZipWithTypeCoercion` as a targeted legacy utility
    call before lambda binding.
- **Resolve a synthesized sub-plan inline.** A sub-plan that you build at operator-build time
  gets no later visit.
  - The fixed-point analyzer fills `timeZoneId` on a `TimeZoneAwareExpression` with the
    `ResolveTimeZone` rule, and it resolves datetime arithmetic in multiple iterations. A
    synthesized sub-plan gets none of that.
  - Give each timezone-aware node that you construct (`Cast`, `TimestampAddInterval` and others)
    the session timezone. Do it at construction:
    `Cast(child = child, dataType = dataType, timeZoneId = Some(conf.sessionLocalTimeZone))`.
    Or give it the timezone with
    `TimezoneAwareExpressionResolver.resolveTimezone(expression, conf.sessionLocalTimeZone)`.
  - A `TimeZoneAwareExpression` with an empty `timeZoneId` reports `resolved = false`. Then
    `ExpressionResolutionValidator` fails ("Timezone expression must have a timezone"), and the
    `Alias.toAttribute` of an enclosing alias gives an `UnresolvedAttribute` that fails in
    `ExpressionIdAssigner`.
- **Resolution reads pre-resolved relation metadata. It does not fetch relation metadata.**
  - `Resolver` dispatch, operator resolvers, expression resolvers, and the feature resolvers that
    they call must not call `RelationMetadataProvider.resolve`, `MetadataResolver` or
    `substituteAndResolveMetadata`.
  - Read the relation metadata (tables and views) that an earlier phase resolved, for example
    with `getRelationWithResolvedMetadata`. `MetadataResolver` gets it before the main pass.
  - Exception: resolution can resolve the metadata of a view body when it enters that body.
    `ViewResolver` does this through `Resolver.lookupMetadataAndResolve`.
  - The rule is about relation metadata only. Function and table-valued function lookups go
    through `FunctionResolution`, and session-variable lookups go through `VariableResolution`,
    during the main pass.
- **No `Try` and no `catch` that hides exceptions in resolution code.**
  - `Try(...).toOption` or `catch { case NonFatal(_) => ... }` can change an internal error into
    `None` or into a fallback before `HybridAnalyzer` sees it.
  - Use an API that does not throw, or an explicit check. If there is none, let the exception
    propagate.
  - `try`/`finally` cleanup and unchanged handlers are permitted. The routing handlers of
    `HybridAnalyzer` are outside this rule.

### Routing and scopes

- **One owner decides a fallback.** Only the orchestration method of `HybridAnalyzer` decides if
  and when fixed-point runs, and how the outcome is exposed in tentative mode or dual-run mode.
  - A helper for one phase returns its outcome. It does not invoke a sibling phase that its
    caller owns. For example, a helper that tries single-pass resolution must not run fixed-point
    to classify a divergence.
  - Keep the differences between the modes. Tentative success returns the single-pass plan.
    Dual-run compares plans and schemas and normally returns the fixed-point plan.
  - In dual-run mode, the explicit unsupported-feature fallback and the other single-pass
    failures have different contracts. Do not merge them into one catch-all fallback.
- **Balance each scope.** A child, subquery, CTE, or multi-child branch must not inherit or keep
  state that its boundary isolates.
  - Push and pop each scope registry at each scope boundary (attribute, window, aggregation, CTE,
    subquery). Trace the entry and the exit, which includes the failure path.
  - An example of the defect: the right child of a join keeps the name scope or the
    expression-ID scope of the left child.
  - Propagate context state with `createChild` and `mergeChild`. Use the scope wrapper that
    restores the parent state on exit.
  - Keep the name precedence: local references, lateral column aliases, aggregate aliases, outer
    references, then variables. Visible output has precedence over hidden output.

### Expression IDs

- **Do not fabricate a bare `AttributeReference` during resolution. The producer owns the ID.**
  The origin of the ID is the `Alias`.
  - Create the producing `Alias` with `AutoGeneratedAliasProvider.newAlias`. It constructs the
    alias and registers it with `expressionIdAssigner.mapExpression(alias)`. A fresh alias ID is
    kept, and no flag is necessary. Then refer to the alias with `alias.toAttribute`.
  - Never write a raw `Alias(...)` and then a separate `expressionIdAssigner.mapExpression(alias)`
    call. `newAlias` is the single tool for auto-generated aliases in the resolver
    (`PivotResolver`, `GroupingAnalyticsResolver`, `SetOperationLikeResolver` and others use it).
    When construction and registration are separate, it is easy to lose the registration step.
  - For an outer-query alias that is mapped later in the outer context, use `newOuterAlias`. It
    builds the `Alias` and intentionally skips the registration.
  - When the producer is an operator output without an alias (e.g. an `Expand` output attribute),
    register it with `mapExpression(attribute, allowUpdatesForAttributeReferences = true)`.
    `GroupingAnalyticsResolver.handleExpandBelowAggregate` uses this idiom. It keeps a unique ID
    and assigns a new ID only on a collision. It records the old-to-new mapping so that consumers
    follow.
  - Do not use `alwaysMaintainAttributeReferences`. Its Scaladoc says that the analyzer does not
    need it: it keeps the intermediate results of `Partial`/`PartialMerge` aggregates unchanged.
  - If you skip the registration, resolution throws
    `INTERNAL_ERROR: Encountered a dangling attribute reference`. A `NameScope` update solves
    only name lookup. It does not update the `ExprId` registry.
- **Deferred materialization is not a reason to fabricate.**
  - Sometimes the producer is built later than the references that use its ID. That is a
    deferred sub-plan.
  - Build the producing `Alias` early with `newAlias`, which reserves its ID. Then put that same
    alias in the plan at build time.
  - Do not fabricate a bare attribute and force its ID with the flag because the surrounding
    operator is not built yet. Use the bare attribute with the flag only for operator outputs
    that have no alias (such as `Expand`).
  - For a fresh ID, `mapExpression(alias)` and
    `mapExpression(attribute, allowUpdatesForAttributeReferences = true)` have the same effect
    on `currentMapping` and `globalExpressionIds`. The choice decides which node becomes the
    producer in the plan. It does not change the ID mechanics.
- **Read the full Scaladoc of `ExpressionIdAssigner` before you change ID assignment.**
  `ExpressionIdAssigner` is not trivial. The behavior of `mapExpression` for each case is subtle:
  `Alias` and `AttributeReference`, the `alwaysUpdateAlias`, `allowUpdatesForAttributeReferences`,
  `alwaysUpdateAttributeReferences` and `alwaysMaintainAttributeReferences` flags, and the scope
  timeline of `mappingStack`. Analogy gives wrong answers here. Read the source. Do not work from
  memory.
- **Do not bypass `ExpressionIdAssigner`.** When you change an `ExprId` with `withExprId`,
  `newInstance()`, or `NamedExpression.newExprId`, record the change in the mapping of the
  assigner.

### Guards

- **Allowlist the supported features. Do not blocklist.** `ResolverGuard` lists what single-pass
  supports. An operator or expression that it does not recognize fails the guard and goes to the
  fixed-point analyzer. New unsupported surface area must fail safe by default.
- **A guard keeps the full qualified identity.** A guard must not drop the catalog or database
  qualifier when it identifies a function. A guard that checks only `funcName` for `db.explode`
  handles a user-defined function as the builtin `explode`.
- **Core resolution does not read `ResolverGuard` data.** Operator resolvers, expression
  resolvers and preprocessors must not refer to guard-only sets, such as supported-feature lists
  and builtin-function-name sets. Put shared data on a domain-neutral owner, and let the guard
  depend on that owner.
- **A `*Resolver` file does not repeat a `ResolverGuard` check.** In dual-run mode and in
  tentative mode, a plan that the guard rejects goes to fixed-point before resolution. Thus a
  resolver can assume input that the guard accepted. Do not check the rejected shape or its
  coverage flag again there. `ViewResolver` runs the guard on view bodies.
  - Single-pass-only mode (`spark.sql.analyzer.singlePassResolver.enabled`) runs no guard on the
    main query. Keep an existing fail-safe that rejects an unsupported shape, such as the `Some`
    branch of `FunctionResolver.checkSupportedFunctionType`.

### Reuse and structure

- **Reuse before you invent.** Before you write a new helper or resolution pattern, search the
  resolver package.
- **Decompose.** The `resolve()` method of an operator resolver reads as a sequence of calls with
  clear names. The usual sequence: resolve the child, resolve the expressions, build the
  operator, update the scope.
  Put the details into private methods or sibling helper classes. Keep the helpers for one domain
  in one file. Split files only when the domains are different.
