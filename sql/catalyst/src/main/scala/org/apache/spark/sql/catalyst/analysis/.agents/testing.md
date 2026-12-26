# Testing

## Test policy

1. **Prefer golden file tests to Scala suites.**
   - For an analyzer change, a golden file exercises the full pipeline end-to-end: parse, analyze,
     and optionally optimize and execute.
   - A unit or Scala suite of analyzer internals fixes implementation details, makes refactors
     hard, and does not exercise the production code path. Use a Scala suite only when SQL cannot
     exercise a specific helper.

2. **A major analyzer change must also have Python golden file tests.**
   - The DataFrame API golden framework is in `python/pyspark/sql/tests/df_golden/`. It is the
     Python and Spark Connect counterpart of `SQLQueryTestSuite`. It exercises resolution through
     the Connect plan path, which the SQL goldens do not reach (see item 3).
   - Write these tests with the DataFrame API directly (`spark.range(...).select(...)`). Do not
     wrap SQL in `spark.sql(...)`. A SQL-string test runs the parser path that the `.sql` goldens
     cover. It skips the API-constructed Connect plan nodes that this framework exists to
     exercise.
   - A test module is in `inputs/`, and its golden output is in `results/<module>.py.out`.
     Regenerate the output of one module: set `SPARK_GENERATE_GOLDEN_FILES=1` and run
     `python/run-tests --testnames pyspark.sql.tests.df_golden.inputs.test_<topic>`.
     `regenerate.sh` regenerates every module. Never edit the output by hand. `df_golden.py`
     explains how to add a module.

3. **A new feature that the DataFrame API can build needs classic DataFrame coverage and Spark
   Connect DataFrame coverage.** The same DataFrame program can pass in classic Spark and fail
   through Spark Connect, and the reverse. Connect serializes the plan and tags nodes with
   `PLAN_ID_TAG`. This exercises a different resolution path. Cover both:
   - **Classic**: a `sql/core` DataFrame suite (e.g. `DataFrameSuite`) that builds the plan with
     the DataFrame API in-process through `SharedSparkSession`. A golden SQL test covers the SQL
     path. It is not classic DataFrame coverage: it builds its plan with the parser, and the
     DataFrame golden framework runs over Spark Connect only.
   - **Spark Connect (E2E)**: a test that starts a real Connect server. These locations are valid:
     - **Scala**: `ClientE2ETestSuite`, or a focused Connect suite in
       `sql/connect/client/jvm/src/test/scala/org/apache/spark/sql/connect/` (e.g. the Connect
       `DataFrameSuite`). These suites mix `RemoteSparkSession` into `QueryTest`. When you
       translate a PySpark repro to Scala:
       - Reproduce the full DataFrame chain. A preceding `select`, `withColumnRenamed`, `filter`
         or `unionByName` can be necessary for the repro.
       - Verify with `checkAnswer`.
     - **Python (PySpark)**: a Connect test in `python/pyspark/sql/tests/connect/`. This is often
       the most accurate repro when the original code is PySpark.
     - **Python golden file (preferred for analyzer changes)**: add a case to the DataFrame API
       golden framework in `python/pyspark/sql/tests/df_golden/`. This is the Connect-path
       counterpart of a golden SQL test, and it is the standard place to record analyzer behavior
       on the Connect plan path.

## Single-pass resolver changes

By default, a test runs the single-pass resolver in tentative mode. Tentative mode falls back to
the fixed-point analyzer silently, so it does not compare the two analyzers. Dual-run mode is the
parity check. `../resolver/.agents/testing.md` owns the test modes, the suites that are specific
to single-pass, and the policy for analyzer-pinned golden files. Read "Test modes", "What to Test
When Adding Features" and "Analyzer-pinned golden files" there. Do not rely on a summary here.

## Assertions

An assertion on emitted text must compare the full string with the expected value. Emitted text
includes errors, plan strings, generated code, and logs. Do not use `contains`,
`startsWith`, `endsWith`, regex, or substring checks. Those checks hide regressions when the
output changes. For an exception, prefer `checkError`. It checks the complete error class and
the message parameters.

Use the existing test helpers of the suite before you add a new helper. If you need a new helper,
explain why the existing helpers are not sufficient. Put the explanation in the PR description,
the commit message, or a comment on the helper. This is most important when the existing helper
is an exact match and the new helper is looser.

## Test inputs

A test input must be able to fail. Before you accept a test as coverage, ask this question: if
you revert the fix, does this input fail? An input that passes with and without the fix is not
coverage. One example is a literal DEFAULT where only a non-literal exercises resolution. A
second example is a list with one element where the bug needs two or more.

## Golden file regeneration

Regenerate goldens one file at a time and review each diff. Never regenerate all goldens at once.
