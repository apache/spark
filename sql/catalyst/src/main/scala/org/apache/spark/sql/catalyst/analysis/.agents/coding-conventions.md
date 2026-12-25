# Coding Conventions

These rules apply to new and changed Scala in this package, which includes `resolver/`. The
legacy code is older than the rules. Do not rewrite it in bulk. Obey the rules in the code that
you change.

## Comments and documentation

- **No inline comments.** Document the logic in the Scaladoc of the method. If a block needs an
  explanation, extract it into a private method that has its own Scaladoc.
- **One line by default.** A doc comment states what the item is. Add more only for an invariant
  that is not obvious, a hidden constraint, or surprising behavior. If a doc has more than three
  lines, each extra line must be necessary.
- **Keep history and narration out of doc comments.** Put these items in the commit message and
  the PR description:
  - Parity notes.
  - Mappings from error code to message.
  - Step-by-step narration of the data flow, or of the time when a field gets its value.
- **Describe the component.** A type, field, or method doc describes what the item is: its
  structure, contracts and invariants. Mention a consumer only as a concrete example ("e.g., used
  by `AggregateResolver`"). The doc must stay correct if all consumers go away. Do not write
  these shapes:
  - A variant doc that describes consumer behavior.
  - A module doc of the form "a side channel for X to do Y".
  - A method doc that explains how downstream code handles the result.
- **A resolution component has a concrete example.** The class or object Scaladoc of a resolver,
  transformer, or state-management class includes one short SQL snippet and the logical plan
  shape that it produces. This is the one place where a multi-line doc is expected. Keep the
  example minimal. It replaces prose narration.

## Names and structure

- **No abbreviations in identifiers.** Write `expression`, `aggregate` and `resolved`. Do not
  write `expr`, `aggr` and `res`. Do not add two-letter names. Catalyst has many (`rr`, `ar`).
- **Named arguments.** Use them for a call with more than two parameters, and when the meaning of
  a parameter is not clear from the context.
- **Top-level imports.** Never import inside a method body.
- **Top-down method order in a class.** Public methods come first, and a caller comes before its
  callees. The order from top to bottom is the call sequence.
- **Reuse before you invent.** Search this package before you write a new helper or resolution
  pattern. Do not add a name that is easy to confuse with an existing helper.
- **Decompose.** The `resolve()` method of a resolver reads as a sequence of calls with clear
  names. Put the details into private methods or sibling helper classes.

## Name lookup

The fixed-point analyzer supports `spark.sql.caseSensitive=true`. The single-pass resolver does
not: `ResolverGuard.detectUnsupportedConf` rejects case-sensitive analysis. Match names as
follows:

- Single-pass code uses `IdentifierMap` for each keyed or repeated lookup. It gives O(1)
  matching, and it is always case-insensitive. A scan of a collection with `conf.resolver` costs
  O(N) for each lookup.
- A comparison of two names one time uses `conf.resolver`.
- Fixed-point code and shared helpers use `conf.resolver`, or a map whose key is lowercased only
  when `conf.caseSensitiveAnalysis` is false (e.g. `SuppliedVariableRegistry.variableNameKey`).
  Do not use `IdentifierMap` there.
- Never compare lowercased strings.
- For scoped columns, use the existing scope lookup API (`NameScope`). It keeps visibility,
  qualification, ambiguity checks, and output order. A membership map does not replace it.
- Do not replace an existing identifier index with a sequence and a comparator. A helper with a
  generic comparator parameter can hide the same scan. For N lookups in M names, a scan can cost
  N * M comparisons.
- When the consumer needs the order, keep an ordered collection together with the index.
- Never make the lifetime of an index wider than one query or one scope.

## Design rules

These rules apply to both analyzers.

### Ownership

- **Fix the component that owns the broken contract.**
  - Trace a failure from the producer through its consumers to the broken contract and to the
    component that owns it. Check the actual identity, equality, hash, representation, and
    output-schema contracts.
  - Do not add invariants, normalization, aliases, state, or bookkeeping to the analyzer only to
    compensate for a consumer that breaks a valid contract. A feature-owned helper for the same
    workaround does not fix the ownership.
  - If the analyzer breaks its own contract, repair the analyzer.
- **Feature code lives in feature-owned files.** Generic analyzer code owns dispatch, the scope
  lifecycle, and the resolution sequence. Feature policy, rewrites, representation handling, and
  feature state belong in separate files in a dedicated feature directory.
  - This applies to registries, contexts, preprocessors, and operator and expression resolvers. A
    private helper in a generic file still puts the implementation there.
  - Core can hold a state object that the feature owns, and call its narrow interface at the
    necessary phase.
  - One warning sign is a feature-specific callback that goes through a generic resolver, view,
    or metadata API. A second one is a generic return type that changes only to carry the state
    of one feature.
  - Existing intermixing is not a reason to add a new responsibility to a generic layer. It also
    does not make an unrelated extraction necessary in a local fix.
  - Do not add applicability metadata or shared lookup plumbing whose only consumer is a
    feature-flag check. Use a narrower check that the feature owns.
- **A guard or a computed fact covers each arm and each consumer.** Put a new rejection or
  validation above the dispatch, so that each `match` arm and each routing path gets it. A fact
  that you compute to fix one site must reach each downstream consumer that relied on the old
  invariant.

### Cost

- **Do not add avoidable work to a hot path.** Analyzer work scales with the plan depth, the
  expression count, the schema width, the references, and the fixed-point iterations. Size the
  work for a query with about 10,000 output columns. Trace the work from the caller through the
  helpers.
  - Do not replace a keyed lookup, a cached result, or a batched operation with a scan or a call
    for each item. Nested `find`, `exists`, or `contains` calls change N lookups into N * M
    comparisons.
  - Do not build an index again, sort, normalize, or derive the same scope facts on each access.
    Compute the result one time for an input state, or update the derived state when its inputs
    change.
  - Do not copy a growing collection, expression, schema, or plan string on each step.
  - Do an expensive walk, conversion, parse, or debug rendering only after the feature check or
    log check that needs it. The path without the feature pays nothing.
  - Do not duplicate analysis, metadata fetches, or other expensive work for the same input.
  - Keep the results, the ambiguity checks, the order, the error timing, and the scope boundaries
    the same. Do not skip validation, disable single-pass coverage, or make a cache lifetime
    wider to hide a cost.
  - Report a measured latency only with a measurement.

### Code shape

- **Handle an `Option` with an explicit `Some`/`None` match.** Do not use collection-style
  operations such as `map`, `fold`, `foreach`, or `toSeq` on an `Option` in analyzer code. An
  explicit match shows the behavior for a value and for no value.

### Fixed-point rules

- **A fixed-point rule must converge.** `Analyzer.scala` runs each batch until the plan stops
  changing.
  - A rule recognizes the fragment that needs its transformation, produces the resolved form one
    time, and leaves that form stable in later iterations.
  - Do not create a new `Alias` or a new expression ID for a fragment that the rule processed
    before. Do not wrap it again.
  - When you change the rule order, make sure that each rule still gets the resolved input that
    its implementation needs.
  - A rule that needs multiple iterations is permitted.

### Fixes and flags

- **Each mechanism in a fix needs its own failing case.** A combined patch that passes does not
  prove that each part is necessary.
  - For each mechanism, show a focused repro that fails without it, or revert only that mechanism
    and show the failure.
  - Remove a mechanism that no case needs. Remove dead code and plumbing without value. A
    possible future use is not a reason to keep code.
- **A killswitch gates every code path.** A killswitch config must gate all paths consistently:
  the analyzer, streaming, and Spark Connect. A partial gate reverts only a part of the change.

## Single-pass resolver design rules

The design rules for the single-pass resolver are in `../resolver/.agents/coding-conventions.md`.
