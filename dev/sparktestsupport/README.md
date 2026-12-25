# Test Support

`sparktestsupport` defines what tests to run based on what paths are modified in a given diff. These rules are grouped by test domain in a _test module_, and test modules depend on one another, creating a dependency graph.

Using `sparktestsupport` enables us to run tests selectively, cutting feedback time on pull requests and reducing our CI runner usage.

## Defining a Test Module

When creating or modifying a test module, follow these design principles:

1. **Pick a coherent test domain**: A test module captures a well-defined domain within the Spark project to test in some way. Do not mix unrelated parts of the project that do not share a testing goal, or base modules on execution schedules or some other concern.

2. **Cover all of Spark**: Though the testing infrastructure here is written in Python, it's used to test all of Spark. Among other things, there are test modules for Java, Scala, various linters, and the documentation. If you want some part of the project to be tested regularly, it needs a test module here.

3. **Assign paths to all the relevant modules**: Multiple test modules can own the same path. When that path is modified, every module that owns that path, plus any dependent modules, will run. Do not rely on module dependencies to trigger tests for a path indirectly; if a path is part of a module's test domain, then it belongs in that module.

4. **Don't rely on the `root` fallback**: Ignored paths are skipped first and trigger nothing unless a module opts in via `match_ignored_files=True`. If a path is neither ignored nor owned by any module, it falls through to the `root` module and triggers all tests to run. Don't rely on this behavior to test something you care about: It can silently break when a module newly claims that path explicitly but doesn't run the tests you expect. Instead, assign the path to the correct modules and make sure they run the tests you want.

   If a path really should trigger a full run of all test modules, _only then_ should you add it to the `root` module or to a module that `root` depends on, like `build`.

### Test Graph Example

Consider the following example test modules:

- module: `core`
  - path owned: `core/`
  - test goal: `sbt` `core/test`
- module: `catalyst`
  - depends on: `core`
  - path owned: `sql/catalyst/`
  - test goal: `sbt` `catalyst/test`
- module: `lint-scala`
  - path owned: `**/*.scala`
  - test goal: `dev/lint-scala` shell script

A change to `core/some/file.scala` would trigger the `core` and `lint-scala` modules directly, and trigger `catalyst` via its dependency on `core`.

```mermaid
flowchart LR
    file(["modified: <code>core/some/file.scala</code>"])
    core["<code>core</code>"]
    catalyst["<code>catalyst</code>"]
    lint["<code>lint-scala</code>"]

    file -- "matches <code>core/</code>" --> core
    file -- "matches <code>**/*.scala</code>" --> lint
    core -- "triggers" --> catalyst
```

All three test modules would then run their test goals.

## Testing `sparktestsupport`

The tests under `tests/` test `sparktestsupport` itself. Tests for other dev tooling should not go in there and belong elsewhere under `dev/`.

Unit tests and doctests for `sparktestsupport` run automatically in CI and as part of `dev/run-tests`.

To run them directly:

```sh
python3 -m unittest discover -s dev/sparktestsupport/tests -t dev
```

Keep short usage examples as doctests. Put regression cases, module-graph invariants, and tests requiring setup or mocks in the test files.
