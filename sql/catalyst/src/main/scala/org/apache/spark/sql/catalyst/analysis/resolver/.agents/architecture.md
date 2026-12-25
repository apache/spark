# Architecture Overview

The single-pass resolver must produce the same resolved logical plan as the fixed-point analyzer:
a different strategy, identical output. It resolves the plan bottom-up in one pass.

## Resolution flow

```
1. ROUTING (HybridAnalyzer), in this order:
   - Restricted execution mode: fixed-point analyzer only.
   - spark.sql.analyzer.singlePassResolver.enabled: single-pass only. This conf is for
     development.
   - Tentative (spark.sql.analyzer.singlePassResolver.enabledTentatively): runs single-pass
     for a plan that ResolverGuard accepts before and after PlanPreprocessor, and falls back
     to fixed-point on failure.
   - Dual-run (spark.sql.analyzer.singlePassResolver.dualRunWithLegacy): runs both analyzers
     for a plan that ResolverGuard accepts before and after PlanPreprocessor, and compares the
     plans.
   - Otherwise: fixed-point analyzer only.
   An unsupported plan goes to the fixed-point analyzer.

2. PRE-RESOLUTION
   PlanPreprocessor      preprocesses the plan (substitutes IDENTIFIERs and CTEs)
   MetadataResolver      resolves relation metadata (tables, views, schemas)

3. RESOLUTION: one bottom-up pass that holds all main logic
   Resolver.resolve()    dispatches to operator resolvers (Project, Filter, Join, ...).
                         Each operator resolver calls ExpressionResolver for its expressions and
                         manages NameScope, ExpressionIdAssigner, and the context stacks.

4. POST-RESOLUTION (ResolverRunner.runResolution)
   PlanRewriter          applies PruneMetadataColumns, CleanupAliases, PullOutNondeterministic
                         and the session's singlePassPostHocResolutionRules
   ResolutionValidator   validates the resolved plan when
                         spark.sql.analyzer.singlePassResolver.validationEnabled is true
                         (the default)
   ResolutionCheckRunner runs singlePassExtendedResolutionChecks, also on subqueries, when
                         spark.sql.analyzer.singlePassResolver.runExtendedResolutionChecks
                         is true (the default)
```

In dual-run mode, `spark.sql.analyzer.singlePassResolver.relationBridging.enabled` (default `true`)
gives single-pass the relation metadata that fixed-point resolved. This prevents a second catalog
read and keeps both analyzers on the same metadata.

## Key Components

### Guards

- **ResolverGuard** is a structural check on operators and expressions. Feature config flags gate
  some of its checks. It does not resolve relation metadata. In tentative mode and in dual-run
  mode, it runs before single-pass resolution. Single-pass-only mode does not run it on the main
  query.
- **ExplicitlyUnsupportedResolverFeature** is the runtime fallback for known coverage gaps that
  the guard cannot see in the unresolved plan. Resolution finds these gaps after single-pass work
  started. A fallback at that time can add table metadata lookups and CPU/RAM work before
  fixed-point analysis (see `HybridAnalyzer`). A new or broadened production use needs the
  explicit approval of the user. See "Resolution Design" in
  [coding-conventions.md](coding-conventions.md).

### Dispatchers

Dispatchers send resolution to specific resolvers:

- **Resolver** matches on the `LogicalPlan` type and delegates to operator resolvers (e.g.,
  `ProjectResolver`, `JoinResolver`).
- **ExpressionResolver** matches on the `Expression` type. It delegates to expression resolvers,
  or it falls back to generic resolution with type coercion.

### Resolvers

- **Operator resolvers.** Examples: `ProjectResolver` resolves SELECT projections. It builds an
  Aggregate from context flags. `FilterResolver` resolves WHERE conditions with hidden output
  support.
- **Expression resolvers.** Examples: `FunctionResolver` resolves function calls and dispatches
  to `HigherOrderFunctionResolver` for lambdas. `BinaryArithmeticResolver` handles datetime
  arithmetic and type coercion with subtree boundaries.

### State management

These are the key classes. The list is not complete.

- **ExpressionIdAssigner** assigns globally unique `ExprId`s. It is a state machine with a
  `mappingStack`. It pushes scopes top-down before each multi-child branch, collects mappings
  bottom-up after resolution, and remaps IDs through `mapExpression()`. Invariants:
  - The children of a multi-child operator have no conflicting `ExprId`s.
  - Duplicate DataFrame subtrees get right-branch remapping.
  - The first CTE reference keeps its IDs. Each subsequent reference gets new IDs.
- **NameScope / NameScopeStack** hold the column visibility for each operator level. The
  resolution priority is: local references, LCA, aggregate aliases, outer references, variables.
- **ExpressionResolutionContext** tracks flags (`hasAggregateExpressionsOutsideWindow`,
  `hasWindowExpressions`, etc.).
  - `createChild()` propagates resolution state down the expression tree (e.g.,
    `resolvingGroupingExpressions`, `lambdaVariableMap`).
  - `mergeChild()` propagates accumulated flags back up (e.g., `hasWindowExpressions`,
    `hasLateralColumnAlias`).
  - Expression resolution uses the flags (e.g., `resolvingWindowExpression`,
    `lambdaVariableMap`). Parent operators also use them to select a resolution strategy. For
    example, `ProjectResolver` checks `hasAggregateExpressionsOutsideWindow` to decide if it
    builds an Aggregate.
- **CteScope / CteRegistry** hold the lifecycle and the visibility of CTE definitions.
- **ExpressionTreeTraversalStack** is a stack of contexts, one for each expression tree. It
  propagates information in the expression tree during resolution.
  - A new frame is pushed for each expression tree. That is usually one frame for each operator,
    but nested subqueries add more frames.
  - `withNewTraversal()` propagates some parameters on push (e.g., `defaultCollation` for views).
  - Examples of use: `sessionLocalTimeZone`, the timezone that resolution gives to
    timezone-aware expressions. `referencedAttributes`, which `tryAddReferencedAttribute()`
    collects and `getLastReferencedAttributes()` reads after resolution. This prevents a second
    traversal to find the attributes that a filter or sort refers to.
- **OperatorResolutionContextStack** is a stack of contexts, one for each operator. It propagates
  information up and down the operator tree during resolution.
  - `push()` propagates some parameters on push (e.g., `isResolvingTreeUnderHaving`).
  - Some state propagates from the child to the parent on pop (e.g., `hasGroupingAnalytics`).
  - Examples of the state of each context (`OperatorResolutionContext`):
    `ordinalReplacementExpressions`, which `AggregateResolver` sets before it resolves
    expressions and `OrdinalResolver` reads, so that `GROUP BY 1` resolves to the correct SELECT
    expression. `baseOperator`, which keeps the original operator (for example an Aggregate) when
    a Project goes on top of it, to validate the original operator. A child subquery adds its
    aggregate expressions to the context of the outer operator
    (`addSubqueryAggregateExpression`), so that they go to the nearest outer Aggregate.
